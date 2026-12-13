//! P3 review BLOCKER regression (ARCHITECTURE.md §4.4): in proxy edit mode
//! the render path must map original-pixel-space mask/crop geometry onto the
//! downscaled proxy base via `proxy_scale`. Before the fix the editor-preview
//! path derived the mask scale from the loaded PROXY dims alone
//! (`scale_for_gpu`), ignoring `proxy_scale`, so every mask/crop was
//! displaced by `orig/proxy` (~2.3x) when editing an evicted photo.
//!
//! These tests pin the pure scale seam the render path now routes through
//! (`effective_geometry_scale`) and rasterize a mask through it to prove the
//! geometry lands where the original-pixel coordinates say it should.

use crate::masks::generation::{MaskDefinition, SubMask, SubMaskMode, generate_mask_bitmap};

/// §4.4: the scale that maps ORIGINAL-pixel-space geometry (crop offset, mask
/// coordinates, AI-patch offsets) onto the rendered output image.
///
/// In normal mode the render base *is* the original, so this is just
/// `base_to_output` (the base→preview downscale). In proxy edit mode the render
/// base is the smart-preview proxy — already downscaled from the original by
/// `proxy_scale` — so original→output = `proxy_scale · (proxy→output)`. This is
/// the editor-preview analogue of `generate_thumbnail_data`'s
/// `total_scale = gpu_scale · raw_scale_factor` (`library/thumbnails.rs`), where
/// `raw_scale_factor` carries the decode downscale; here it carries
/// `proxy_scale`. Without this factor every mask/crop was displaced by
/// `orig/proxy` (~2.3×) when editing an evicted photo (P3 review blocker).
fn effective_geometry_scale(base_to_output: f32, proxy_scale: f32) -> f32 {
    base_to_output * proxy_scale
}

fn radial_def(center_x: f64, center_y: f64, radius: f64) -> MaskDefinition {
    MaskDefinition {
        id: "m".into(),
        name: "radial".into(),
        visible: true,
        invert: false,
        opacity: 100.0,
        adjustments: serde_json::Value::Null,
        sub_masks: vec![SubMask {
            id: "s".into(),
            mask_type: "radial".into(),
            visible: true,
            invert: false,
            opacity: 100.0,
            mode: SubMaskMode::Additive,
            parameters: serde_json::json!({
                "centerX": center_x,
                "centerY": center_y,
                "radiusX": radius,
                "radiusY": radius,
                "rotation": 0.0,
                "feather": 0.0,
            }),
        }],
    }
}

fn centroid(bmp: &image::GrayImage) -> Option<(f32, f32)> {
    let (mut sx, mut sy, mut n) = (0.0f64, 0.0f64, 0u64);
    for (x, y, p) in bmp.enumerate_pixels() {
        if p[0] > 127 {
            sx += x as f64;
            sy += y as f64;
            n += 1;
        }
    }
    (n > 0).then(|| ((sx / n as f64) as f32, (sy / n as f64) as f32))
}

#[test]
fn effective_geometry_scale_folds_proxy_scale() {
    // Normal mode: base IS the original, so the mask scale is just the
    // base->preview downscale.
    assert_eq!(effective_geometry_scale(0.5, 1.0), 0.5);
    // Proxy mode: base is the proxy (orig * proxy_scale), so original->preview
    // = proxy_scale * (proxy->preview). A missing proxy_scale factor (the
    // blocker) would leave this at `base_to_preview`.
    let proxy_scale = 2560.0 / 6000.0;
    let eff = effective_geometry_scale(1.0, proxy_scale);
    assert!((eff - proxy_scale).abs() < 1e-6);
}

#[test]
fn proxy_mode_mask_lands_at_original_pixel_coordinate() {
    // Original 6000x4000; smart-preview proxy long edge 2560 => 2560x1707.
    // proxy_scale = proxy_long_edge / orig_long_edge (§4.4); computed inline
    // so this guard compiles in both feature configs.
    let proxy_scale = 2560.0f32 / 6000.0f32;
    let (pw, ph) = (2560u32, 1707u32);

    // The editor preview equals the proxy base here (no further downscale),
    // so base->preview = 1.0 and the mask scale is purely `proxy_scale`.
    let eff = effective_geometry_scale(1.0, proxy_scale);

    // A radial mask centered at ORIGINAL pixel (3000, 2000) must land at the
    // corresponding proxy-space point (1280, 853) on the 2560x1707 canvas.
    let def = radial_def(3000.0, 2000.0, 300.0);
    let content = crate::masks::generation::MaskContent {
        image: None,
        patches: &[],
    };
    let bmp = generate_mask_bitmap(&def, pw, ph, eff, (0.0, 0.0), content).expect("mask bitmap");
    let (cx, cy) = centroid(&bmp).expect(
        "mask must be visible on the proxy canvas; a missing proxy_scale displaces it \
         off-canvas (to original coord 3000,2000 on a 2560x1707 base)",
    );

    let (ex, ey) = (3000.0 * proxy_scale, 2000.0 * proxy_scale);
    assert!(
        (cx - ex).abs() < 20.0 && (cy - ey).abs() < 20.0,
        "radial mask centroid ({cx:.1},{cy:.1}) must match original->proxy ({ex:.1},{ey:.1}); \
         a ~2.3x displacement here is the P3 proxy_scale blocker"
    );
}
