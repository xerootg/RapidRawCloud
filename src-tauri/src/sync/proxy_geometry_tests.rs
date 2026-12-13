//! §4.4 smart-preview geometry through upstream's GPU retouch path.
//!
//! Masks, crops and AI patches are stored in ORIGINAL pixel space. Since
//! upstream's 2026-12-06 retouch rebuild, AI patches are no longer composited
//! onto the base on the CPU (where the fork used to scale them by
//! `proxy_scale`, `decode::image_loader::proxy_patch_tests`); they render on
//! the GPU from `RenderSource::retouched(scale, ..)`, positioned in the same
//! mask/geometry scale. So a smart-preview proxy gets correct placement only
//! when every render path that starts from the loaded image passes a scale
//! that includes the proxy's own downscale: `prepare_preview_source`'s
//! `base_scale` (editor, preset and size-estimate previews), the uncropped
//! preview's `scale_for_gpu`, generative fill's `retouched_base`, and the
//! anchor resolver's image size (`sync::hooks::loaded_original_dims`).
//!
//! These pin the property the fork relies on — upstream's live patch path
//! honours the scale it is given — at the old compositor's exact numbers:
//! an original 1000x1000, a 500x500 proxy (scale 0.5), and a cropped fill
//! patch at original [600,800)x[600,800) that must land at proxy
//! [300,400)x[300,400). Before the scale was applied, the original-space
//! offset 600 fell past the 500 px proxy edge and the patch vanished.
//!
//! GPU-backed: skipped when no adapter is available.

use base64::{Engine as _, engine::general_purpose};
use image::{DynamicImage, GrayImage, Rgb, RgbImage};
use serde_json::{Value, json};

use crate::render::gpu::compute::upload_image;
use crate::render::gpu::processor::read_texture_rows;
use crate::render::source::{RenderSource, SourceTransform};
use crate::sync::hooks::original_dims_for;

fn png_b64(image: DynamicImage) -> String {
    let mut buf = std::io::Cursor::new(Vec::new());
    image.write_to(&mut buf, image::ImageFormat::Png).unwrap();
    general_purpose::STANDARD.encode(buf.into_inner())
}

/// A fully opaque solid-red generative-fill patch at ORIGINAL offset
/// `(ox, oy)` of size `(pw, ph)`, in the working primaries so red is taken
/// verbatim.
fn red_fill_patch(ox: u32, oy: u32, pw: u32, ph: u32) -> Value {
    json!({
        "aiPatches": [{
            "id": "fill-1",
            "visible": true,
            "patchData": {
                "offsetX": ox,
                "offsetY": oy,
                "width": pw,
                "height": ph,
                "primaries": "rec2020",
                "color": png_b64(DynamicImage::ImageRgb8(RgbImage::from_pixel(pw, ph, Rgb([255, 0, 0])))),
                "mask": png_b64(DynamicImage::ImageLuma8(GrayImage::from_pixel(pw, ph, image::Luma([255])))),
            }
        }]
    })
}

/// Renders `base` with `adjustments`' live patches at mask scale `scale` and
/// returns the RGB output (linear f32).
fn render_retouched(base: &DynamicImage, adjustments: &Value, scale: f32) -> Option<Vec<[f32; 3]>> {
    let context = match crate::sync::headless_gpu::init_gpu_context_headless() {
        Ok(context) => context,
        Err(e) => {
            eprintln!("SKIP: no GPU adapter ({e})");
            return None;
        }
    };
    let source = RenderSource::new(base, 0x5eed, adjustments, SourceTransform::default())
        .retouched(scale, (0.0, 0.0), false);
    assert!(source.retouch.is_some(), "the fill patch must render");
    let slot = upload_image(&context, base);
    let out = source.render(&context, &slot).expect("render");
    let (width, height) = out.size;
    read_texture_rows(
        &context.device,
        &context.queue,
        &out.texture,
        wgpu::Origin3d::ZERO,
        wgpu::Extent3d {
            width,
            height,
            depth_or_array_layers: 1,
        },
        8,
        |mapped, stride| {
            let mut pixels = Vec::with_capacity((width * height) as usize);
            for row in mapped.chunks(stride).take(height as usize) {
                let texels: &[half::f16] = bytemuck::cast_slice(&row[..width as usize * 8]);
                for texel in texels.as_chunks::<4>().0 {
                    pixels.push([texel[0].to_f32(), texel[1].to_f32(), texel[2].to_f32()]);
                }
            }
            pixels
        },
    )
    .ok()
}

fn black(side: u32) -> DynamicImage {
    DynamicImage::ImageRgb32F(image::ImageBuffer::from_pixel(
        side,
        side,
        Rgb([0.0, 0.0, 0.0]),
    ))
}

fn at(pixels: &[[f32; 3]], side: u32, x: u32, y: u32) -> [f32; 3] {
    pixels[(y * side + x) as usize]
}

fn is_red(p: [f32; 3]) -> bool {
    p[0] > 0.8 && p[1] < 0.1 && p[2] < 0.1
}

fn is_black(p: [f32; 3]) -> bool {
    p[0] < 0.1 && p[1] < 0.1 && p[2] < 0.1
}

#[test]
fn a_cropped_patch_lands_in_proxy_space_at_the_proxy_scale() {
    let adjustments = red_fill_patch(600, 600, 200, 200);
    let Some(out) = render_retouched(&black(500), &adjustments, 0.5) else {
        return;
    };
    assert!(
        is_red(at(&out, 500, 350, 350)),
        "patch centre: {:?}",
        at(&out, 500, 350, 350)
    );
    assert!(is_red(at(&out, 500, 310, 310)));
    assert!(is_red(at(&out, 500, 390, 390)));
    assert!(is_black(at(&out, 500, 50, 50)));
    assert!(
        is_black(at(&out, 500, 450, 450)),
        "beyond the scaled patch stays untouched: {:?}",
        at(&out, 500, 450, 450)
    );
}

#[test]
fn at_scale_one_the_patch_sits_at_its_original_coordinates() {
    let adjustments = red_fill_patch(600, 600, 200, 200);
    let Some(out) = render_retouched(&black(1000), &adjustments, 1.0) else {
        return;
    };
    assert!(is_red(at(&out, 1000, 700, 700)));
    assert!(is_black(at(&out, 1000, 300, 300)));
}

#[test]
fn a_registered_proxy_reports_the_originals_exact_dims() {
    use crate::sync::hooks::{
        is_proxy_image, loaded_original_dims, proxy_cache_key_for_image, proxy_scale_for_image,
        register_proxy_base,
    };
    // 6000x4000 -> 2560x1707: dividing back gives 4001, the journal says 4000.
    let scale = 2560.0 / 6000.0;
    assert_eq!(original_dims_for((2560, 1707), scale), (6000, 4001));
    let proxy = std::sync::Arc::new(black(8));
    register_proxy_base(&proxy, (6000, 4000), scale);
    let original = black(16);
    assert_eq!(loaded_original_dims(&original), (16, 16));
    assert!(!is_proxy_image(&original));

    #[cfg(feature = "sync")]
    {
        assert_eq!(loaded_original_dims(&proxy), (6000, 4000));
        assert!((proxy_scale_for_image(&proxy) - scale).abs() < f32::EPSILON);

        // Concurrent proxy Arcs retain independent scales, dims, and cache keys.
        let same_scale_proxy = std::sync::Arc::new(black(8));
        register_proxy_base(&same_scale_proxy, (6000, 4000), scale);
        assert_ne!(
            proxy_cache_key_for_image(&proxy, 0x1234),
            proxy_cache_key_for_image(&same_scale_proxy, 0x1234),
            "distinct proxy allocations at the same scale must get distinct cache keys"
        );

        let second_proxy = std::sync::Arc::new(black(8));
        register_proxy_base(&second_proxy, (4000, 3000), 0.5);
        assert_eq!(loaded_original_dims(&proxy), (6000, 4000));
        assert_eq!(loaded_original_dims(&second_proxy), (4000, 3000));
        assert!((proxy_scale_for_image(&second_proxy) - 0.5).abs() < f32::EPSILON);

        // <= 2560px RAW proxies have scale == 1.0 but still carry 16-bit
        // LinearRaw quantization + 2x highlight clamp: export and stage caches
        // must still distinguish them from full-resolution originals.
        let small_proxy = std::sync::Arc::new(black(16));
        register_proxy_base(&small_proxy, (2000, 1500), 1.0);
        assert!(is_proxy_image(&small_proxy));
        assert_ne!(
            proxy_cache_key_for_image(&small_proxy, 0x1234),
            proxy_cache_key_for_image(&original, 0x1234),
        );
    }

    #[cfg(not(feature = "sync"))]
    {
        // Under --no-default-features every proxy shim is inert (upstream parity).
        assert_eq!(loaded_original_dims(&proxy), (8, 8));
        assert!(!is_proxy_image(&proxy));
        assert_eq!(proxy_scale_for_image(&proxy), 1.0);
        assert_eq!(proxy_cache_key_for_image(&proxy, 0x1234), 0x1234);
    }

    // Once the proxy is gone, nothing stale can match.
    drop(proxy);
    let fresh = black(8);
    assert_eq!(loaded_original_dims(&fresh), (8, 8));
}

#[test]
fn original_dims_fallback_inverts_the_downscale() {
    assert_eq!(original_dims_for((3000, 2000), 0.5), (6000, 4000));
    assert_eq!(original_dims_for((6000, 4000), 1.0), (6000, 4000));
    assert_eq!(
        original_dims_for((640, 480), 0.0),
        (640, 480),
        "a bad scale is ignored"
    );
}
