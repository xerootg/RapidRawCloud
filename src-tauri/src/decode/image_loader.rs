use crate::adjustments::capture_sharpening::Capture;
use crate::app::settings::{AppSettings, load_settings};
use crate::app::state::{AppState, LoadedImage};
use crate::decode::avif::ContainerColor;
use crate::decode::baseline_exposure::BaselineOptions;
use crate::decode::formats::{is_raw_file, is_video_file};
use crate::decode::hdr_source::{self, GainMap, HdrTransfer};
use crate::decode::white_balance::WhiteBalance;

use crate::library::file_ops::read_file_mapped;
use crate::library::sidecars::parse_virtual_path;
use crate::masks::generation::{MaskDefinition, SubMask, generate_mask_bitmap};
use crate::metadata::sidecar::ImageMetadata;
use crate::metadata::{exif_processing, sidecar};
use crate::render::adjustment_utils::effective_baseline_exposure;
use crate::render::cache_utils::{DecodeFingerprint, FlightRole, clear_source_caches};
use crate::render::color_space::{
    OutputColorSpace, fit_gamut, srgb_decode, srgb_encode, srgb_to_working, srgb_transfer,
    working_profile,
};
use crate::render::geometry::{apply_orientation, inverse_transform_mask};
use crate::render::hdr::Headroom;
use crate::render::image_processing::apply_working_display_to_srgb;
use anyhow::{Context, Result, anyhow};
use base64::{Engine as _, engine::general_purpose};
use exif::{Reader as ExifReader, Tag};
use glam::{DMat3, Mat3, Vec3};
use image::{
    DynamicImage, GenericImageView, ImageBuffer, ImageDecoder, ImageReader, Luma, Rgb32FImage,
    imageops,
};
use moxcms::{
    CicpColorPrimaries, CmsError, ColorProfile, DataColorSpace, Layout, RenderingIntent,
    ToneReprCurve, TransformF32Executor, TransformOptions,
};
use rawler::Orientation;
use rayon::prelude::*;
use serde::Deserialize;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Cursor;
use std::panic;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicUsize, Ordering},
};
use tauri::Manager;

#[derive(serde::Serialize)]
pub struct LoadImageResult {
    pub width: u32,
    pub height: u32,
    pub metadata: ImageMetadata,
    pub exif: HashMap<String, String>,
    pub is_raw: bool,
    pub as_shot_white_balance: WhiteBalance,
    pub is_embedded_preview: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PatchMaskInfo {
    id: String,
    name: String,
    #[serde(default)]
    invert: bool,
    #[serde(default)]
    sub_masks: Vec<SubMask>,
}

pub const PATCH_PRIMARIES: &str = "rec2020";

fn srgb_to_linear_lut() -> &'static [f32; 256] {
    static LUT: OnceLock<[f32; 256]> = OnceLock::new();
    LUT.get_or_init(|| std::array::from_fn(|i| srgb_decode(i as f32 / 255.0)))
}

pub fn load_and_composite(
    bytes: &[u8],
    path: &str,
    adjustments: &Value,
    use_fast_raw_dev: bool,
    settings: &AppSettings,
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Result<(DynamicImage, f32)> {
    let base_image = if is_video_file(path) {
        crate::video::poster_frame(Path::new(path), adjustments["video"]["thumbnail"].as_f64())
            .map_err(|e| anyhow!(e))?
    } else {
        load_base_image_from_bytes(bytes, path, use_fast_raw_dev, settings, cancel_token)?
    };
    let (base_w, base_h) = base_image.dimensions();
    let decode_scale = if use_fast_raw_dev && is_raw_file(path) {
        crate::decode::raw_processing::get_fast_demosaic_scale_factor(bytes, base_w, base_h)
    } else {
        1.0
    };
    let full_dims = (
        (base_w as f32 / decode_scale).round() as u32,
        (base_h as f32 / decode_scale).round() as u32,
    );
    let prepared = match prepare_reduced_base_image(&base_image, full_dims, path, adjustments)? {
        Cow::Owned(img) => Some(img),
        Cow::Borrowed(_) => None,
    };
    let scale = prepared.as_ref().map_or(1.0, |img| {
        crate::ai::upscale::scale_between(&base_image, img)
    });
    Ok((prepared.unwrap_or(base_image), scale * decode_scale))
}

pub fn prepare_base_image<'a>(
    base_image: &'a DynamicImage,
    path: &str,
    adjustments: &Value,
) -> Result<Cow<'a, DynamicImage>> {
    prepare_reduced_base_image(base_image, base_image.dimensions(), path, adjustments)
}

// pub(crate): `sync::hooks::prepare_loaded_base` passes a smart-preview proxy's original dims (§4.4).
pub(crate) fn prepare_reduced_base_image<'a>(
    base_image: &'a DynamicImage,
    full_dims: (u32, u32),
    path: &str,
    adjustments: &Value,
) -> Result<Cow<'a, DynamicImage>> {
    let upscaled = if is_video_file(path) {
        Cow::Borrowed(base_image)
    } else {
        let denoised = crate::ai::denoise::apply_ai_denoise(base_image, path, adjustments);
        crate::ai::upscale::apply_ai_upscale(base_image, denoised, path, adjustments)
    };
    let sharpened = crate::adjustments::capture_sharpening::apply(upscaled, path, adjustments);
    let prepared = crate::adjustments::negative_conversion::apply_negative_conversion(
        sharpened,
        is_raw_file(path),
        adjustments,
    );
    composite_patches_cow(prepared, full_dims, path, adjustments)
}

pub fn load_base_image_from_bytes(
    bytes: &[u8],
    path_for_ext_check: &str,
    use_fast_raw_dev: bool,
    settings: &AppSettings,
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Result<DynamicImage> {
    let (image, capture) = decode_base_image(
        bytes,
        path_for_ext_check,
        use_fast_raw_dev,
        settings,
        cancel_token,
    )?;
    if !use_fast_raw_dev {
        crate::adjustments::capture_sharpening::remember(
            path_for_ext_check,
            image.dimensions(),
            capture,
            settings,
        );
    }
    Ok(image)
}

fn decode_base_image(
    bytes: &[u8],
    path_for_ext_check: &str,
    use_fast_raw_dev: bool,
    settings: &AppSettings,
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Result<(DynamicImage, Option<Capture>)> {
    let highlight_compression = settings.raw_highlight_compression.unwrap_or(2.5);
    let color_nr_amount = settings
        .raw_preprocessing_color_nr
        .unwrap_or(0.5)
        .clamp(0.0, 1.0);
    let apply_to_non_raws = settings.apply_preprocessing_to_non_raws.unwrap_or(false);
    let remove_hot_pixels = settings.remove_hot_pixels.unwrap_or(true);

    if is_video_file(path_for_ext_check) {
        return crate::video::poster_frame(Path::new(path_for_ext_check), None)
            .map(|image| (image, None))
            .map_err(|e| anyhow!(e));
    }

    crate::metadata::sidecar::persist_exif_if_missing(
        Path::new(path_for_ext_check),
        path_for_ext_check,
        bytes,
    );

    let record_embedded_preview = |used: bool| {
        if !use_fast_raw_dev {
            set_embedded_preview(path_for_ext_check, used);
        }
    };

    if is_raw_file(path_for_ext_check)
        && !use_fast_raw_dev
        && settings.use_apple_raw9.unwrap_or(false)
    {
        if let Some((tracker, generation)) = &cancel_token
            && tracker.load(Ordering::SeqCst) != *generation
        {
            return Err(anyhow!("Load cancelled"));
        }

        match crate::decode::apple_raw::develop_raw9(bytes, path_for_ext_check) {
            Ok(image) => {
                record_embedded_preview(false);
                return Ok((image, None));
            }
            Err(e) => log::warn!(
                "Apple RAW 9 unavailable for '{}', falling back to rawler: {}",
                path_for_ext_check,
                e
            ),
        }
    }

    if is_raw_file(path_for_ext_check) {
        match panic::catch_unwind(move || {
            crate::decode::raw_processing::develop_raw_image(
                bytes,
                use_fast_raw_dev,
                highlight_compression,
                color_nr_amount,
                remove_hot_pixels,
                cancel_token,
            )
        }) {
            Ok(Ok((image, capture))) => {
                record_embedded_preview(false);
                Ok((image, Some(capture)))
            }
            Ok(Err(e)) => {
                let classified = classify_raw_develop_error(path_for_ext_check, e);

                if classified.to_string().contains("Load cancelled") {
                    return Err(classified);
                }

                log::warn!(
                    "Error developing RAW file '{}': {}",
                    path_for_ext_check,
                    classified
                );
                embedded_preview_instead(bytes, path_for_ext_check)
                    .inspect(|_| record_embedded_preview(true))
                    .map(|image| (image, None))
                    .ok_or(classified)
            }
            Err(_) => {
                log::error!("Panic while processing RAW file: {}", path_for_ext_check);
                embedded_preview_instead(bytes, path_for_ext_check)
                    .inspect(|_| record_embedded_preview(true))
                    .map(|image| (image, None))
                    .ok_or_else(|| anyhow!("Failed to process RAW file: {}", path_for_ext_check))
            }
        }
    } else {
        let (image, linear_peak) = load_image_with_orientation(bytes, cancel_token)?;
        if let Some(peak) = linear_peak {
            crate::decode::as_shot::record_source_peak(path_for_ext_check, peak);
        }
        let image = if apply_to_non_raws && !use_fast_raw_dev {
            crate::decode::develop::enhance(image, color_nr_amount)
        } else {
            image
        };
        Ok((image, None))
    }
}

/// §4.4 (w,h) provenance invariant: proxy-mode load reports the **original**
/// (journal) dimensions, never the decoded proxy's reduced size. The reduced
/// size feeds only `proxy_scale`. A pure helper so the invariant is directly
/// unit-testable — "journal dims == proxy-mode reported dims" — and so the
/// loader branch cannot drift from it.
pub fn proxy_reported_dimensions(
    journal_dims: (u32, u32),
    _proxy_decoded_dims: (u32, u32),
) -> (u32, u32) {
    journal_dims
}

/// §4.4 proxy edit mode load. Decodes the smart preview DNG through
/// [`load_base_image_from_bytes`] (hitting the LinearRaw branch with the
/// §4.1 clamp fix and the pinned `(apply_ungamma=false, apply_calibration=true)`),
/// stores `proxy_scale = proxy_long_edge / orig_long_edge` in `AppState`, sets
/// `original_image`, and returns a [`LoadImageResult`] reporting the ORIGINAL
/// (journal) dimensions via [`proxy_reported_dimensions`].
///
/// Reached when `SyncManager::proxy_handle` returns a handle — i.e. the original
/// is an evicted stub with a present `.pxy.dng` proxy and journaled `(w,h)`.
/// Otherwise `load_image` falls through to the §3.5 hydrate path. The stored
/// `proxy_scale` (§4.4) is consumed by the render paths
/// (`generate_transformed_preview` / `generate_thumbnail_data`) so
/// original-pixel-space mask/crop geometry maps onto the proxy base.
#[cfg(feature = "sync")]
#[allow(clippy::needless_pass_by_value)]
async fn load_image_from_proxy(
    path: String,
    handle: crate::sync::hooks::ProxyHandle,
    metadata: ImageMetadata,
    settings: AppSettings,
    state: tauri::State<'_, AppState>,
    my_generation: usize,
) -> Result<LoadImageResult, String> {
    let generation_tracker = state.load_image_generation.clone();
    let cancel_token = Some((generation_tracker.clone(), my_generation));

    // §4.4: proxy_scale = proxy_long_edge / orig_long_edge. Both share the
    // §4.2-step-3 develop provenance, so this cannot misplace masks.
    let orig_long = handle.orig_width.max(handle.orig_height);
    let proxy_scale = rrcloud_core::proxy::proxy_scale(orig_long, handle.proxy_long_edge);

    // §4.1/§4.4: disable the loader's own color-NR so we can re-apply it
    // scaled by `proxy_scale` (E2) rather than at the full-resolution amount.
    // (The `linear_raw_mode` pin this path used to carry went with upstream's
    // setting in the 2026-11-30 merge: LinearRaw data now develops one way.
    // Upstream's capture sharpening is keyed on the original's develop dims,
    // so it skips a proxy base on its own.)
    let orig_color_nr = settings.raw_preprocessing_color_nr.unwrap_or(0.5);
    let mut decode_settings = settings.clone();
    decode_settings.raw_preprocessing_color_nr = Some(0.0);

    // E2: the full-resolution enhance amounts, scaled to the proxy resolution.
    let color_nr_amount = orig_color_nr.clamp(0.0, 1.0) * proxy_scale;

    let dng_path = handle.dng_path.clone();
    let dng_path_str = dng_path.to_string_lossy().to_string();

    let decoded = tokio::task::spawn_blocking(
        move || -> Result<(DynamicImage, HashMap<String, String>, crate::decode::as_shot::AsShot), String> {
            if generation_tracker.load(Ordering::SeqCst) != my_generation {
                return Err("Load cancelled".to_string());
            }
            let bytes = match read_file_mapped(dng_path.as_path()) {
                Ok(mmap) => mmap.to_vec(),
                Err(_) => fs::read(&dng_path).map_err(|e| {
                    format!("Failed to read smart preview {}: {}", dng_path.display(), e)
                })?,
            };
            if generation_tracker.load(Ordering::SeqCst) != my_generation {
                return Err("Load cancelled".to_string());
            }
            let img = load_base_image_from_bytes(
                &bytes,
                &dng_path_str,
                false,
                &decode_settings,
                cancel_token.clone(),
            )
            .map_err(|e| e.to_string())?;
            let img = crate::decode::develop::enhance(img, color_nr_amount);
            let exif = crate::metadata::sidecar::read_exif_data(&dng_path_str, &bytes);
            // As-shot white balance and exposure are properties of the
            // ORIGINAL raw; the proxy stands in for both (WB from the
            // original's AsShotNeutral + matrices, exposure — incl. maker-note
            // highlight preservation — from its as-shot record).
            let as_shot = crate::sync::hooks::proxy_as_shot(&bytes)
                .unwrap_or_else(crate::decode::as_shot::AsShot::reference);
            Ok((img, exif, as_shot))
        },
    )
    .await
    .map_err(|e| e.to_string())??;

    let (proxy_img, exif_data, as_shot) = decoded;

    if state.load_image_generation.load(Ordering::SeqCst) != my_generation {
        return Err("Load cancelled".to_string());
    }

    // §4.4 (w,h) provenance: report the ORIGINAL (journal) dimensions, never
    // the decoded proxy's reduced size — the latter only feeds `proxy_scale`.
    let (reported_width, reported_height) = proxy_reported_dimensions(
        (handle.orig_width, handle.orig_height),
        proxy_img.dimensions(),
    );

    *state.proxy_scale.lock().unwrap_or_else(|e| e.into_inner()) = Some(proxy_scale);

    *state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(crate::app::state::LoadedImage {
        path,
        image: Arc::new(proxy_img),
        is_raw: true,
        as_shot,
        // A smart preview carries no gain map and is never footage; the lens
        // profile is looked up by the original's path.
        has_gain_map: false,
        source_time: None,
        footage: false,
        lens_source: None,
    });

    Ok(LoadImageResult {
        width: reported_width,
        height: reported_height,
        metadata,
        exif: exif_data,
        is_raw: true,
        as_shot_white_balance: as_shot.white_balance,
        is_embedded_preview: false,
    })
}

fn classify_raw_develop_error(path: &str, err: anyhow::Error) -> anyhow::Error {
    let error_text = err.to_string();
    let lowered = error_text.to_ascii_lowercase();
    let unsupported_compression =
        lowered.contains("nef compression") && lowered.contains("not supported");

    if unsupported_compression {
        return anyhow!(
            "Unsupported RAW compression format for '{}'. Original error: {}",
            path,
            error_text
        );
    }

    err
}

fn largest_tiff_jpeg_preview(buf: &[u8]) -> Option<DynamicImage> {
    let le = match buf.get(..4)? {
        [0x49, 0x49, 0x2A, 0x00] => true,
        [0x4D, 0x4D, 0x00, 0x2A] => false,
        _ => return None,
    };
    let rd16 = |o: usize| -> Option<u64> {
        let b: [u8; 2] = buf.get(o..o + 2)?.try_into().ok()?;
        Some(if le {
            u16::from_le_bytes(b)
        } else {
            u16::from_be_bytes(b)
        } as u64)
    };
    let rd32 = |o: usize| -> Option<u64> {
        let b: [u8; 4] = buf.get(o..o + 4)?.try_into().ok()?;
        Some(if le {
            u32::from_le_bytes(b)
        } else {
            u32::from_be_bytes(b)
        } as u64)
    };

    let mut candidates: Vec<(u64, u64)> = Vec::new();
    let mut queue: Vec<u64> = vec![rd32(4)?];
    let mut seen = HashMap::new();

    while let Some(ifd) = queue.pop() {
        if seen.insert(ifd, ()).is_some() || seen.len() > 64 {
            continue;
        }
        let Some(n) = rd16(ifd as usize) else {
            continue;
        };

        let mut compression: u64 = 0;
        let mut strip: Option<(u64, u64)> = None;
        let mut old_jpeg: Option<(u64, u64)> = None;

        for i in 0..n {
            let e = ifd as usize + 2 + (i as usize) * 12;
            let (Some(tag), Some(count), Some(val)) = (rd16(e), rd32(e + 4), rd32(e + 8)) else {
                continue;
            };
            match tag {
                259 => compression = val,
                273 if count == 1 => strip = Some((val, strip.map_or(0, |s| s.1))),
                279 if count == 1 => strip = strip.map(|s| (s.0, val)).or(Some((0, val))),
                513 => old_jpeg = Some((val, old_jpeg.map_or(0, |s| s.1))),
                514 => old_jpeg = old_jpeg.map(|s| (s.0, val)).or(Some((0, val))),
                330 => {
                    if count == 1 {
                        queue.push(val);
                    } else {
                        for j in 0..count.min(8) {
                            if let Some(p) = rd32(val as usize + (j as usize) * 4) {
                                queue.push(p);
                            }
                        }
                    }
                }
                _ => {}
            }
        }

        if matches!(compression, 6 | 7)
            && let Some(s) = strip
        {
            candidates.push(s);
        }
        if let Some(oj) = old_jpeg {
            candidates.push(oj);
        }
        if let Some(next) = rd32(ifd as usize + 2 + (n as usize) * 12)
            && next != 0
        {
            queue.push(next);
        }
    }

    candidates.sort_by_key(|&(_, len)| std::cmp::Reverse(len));

    for (off, len) in candidates {
        if let Some(bytes) = buf.get(off as usize..(off + len) as usize)
            && let Ok(img) = image::load_from_memory_with_format(bytes, image::ImageFormat::Jpeg)
        {
            return Some(img);
        }
    }

    None
}

pub fn tiff_embedded_preview(bytes: &[u8]) -> Option<DynamicImage> {
    let img = largest_tiff_jpeg_preview(bytes)?;

    Some(
        match exif_orientation(exif_processing::read_exif(bytes).as_ref()) {
            Some(orientation) => apply_orientation(img, orientation),
            None => img,
        },
    )
}

fn embedded_preview_fallback(bytes: &[u8]) -> Option<DynamicImage> {
    tiff_embedded_preview(bytes)
        .or_else(|| crate::decode::raw_processing::extract_embedded_preview(bytes))
}

pub fn safe_embedded_preview_fallback(bytes: &[u8], path: &str) -> Option<DynamicImage> {
    match panic::catch_unwind(panic::AssertUnwindSafe(|| embedded_preview_fallback(bytes))) {
        Ok(preview) => preview,
        Err(_) => {
            log::warn!("Embedded RAW preview extraction panicked for '{}'", path);
            None
        }
    }
}

fn embedded_preview_paths() -> &'static Mutex<HashSet<String>> {
    static PATHS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    PATHS.get_or_init(|| Mutex::new(HashSet::new()))
}

fn set_embedded_preview(path: &str, used: bool) {
    let mut paths = embedded_preview_paths()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if used {
        paths.insert(path.to_string());
    } else {
        paths.remove(path);
    }
}

pub fn is_embedded_preview(path: &str) -> bool {
    embedded_preview_paths()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(path)
}

fn embedded_preview_instead(bytes: &[u8], path: &str) -> Option<DynamicImage> {
    let preview = safe_embedded_preview_fallback(bytes, path)?;
    log::warn!(
        "Using embedded preview fallback for '{}' ({}x{})",
        path,
        preview.width(),
        preview.height()
    );
    Some(linearize_embedded_preview(preview))
}

fn linearize_embedded_preview(preview: DynamicImage) -> DynamicImage {
    const PREVIEW_GAIN: f32 = 0.4;
    let mut linear_preview = preview.to_rgb32f();
    let matrix = srgb_to_working() * PREVIEW_GAIN;
    for pixel in linear_preview.pixels_mut() {
        pixel.0 = (matrix * Vec3::from_array(pixel.0.map(|c| srgb_decode(c.max(0.0))))).to_array();
    }
    DynamicImage::ImageRgb32F(linear_preview)
}

enum HdrSource {
    Transfer {
        transfer: HdrTransfer,
        to_working: Mat3,
    },
    Linear {
        to_working: Mat3,
    },
}

struct Decoded {
    rgb: Rgb32FImage,
    profile: Option<ProfileToWorking>,
    hdr: Option<HdrSource>,
}

fn hdr_to_working(profile: &ColorProfile) -> Mat3 {
    match profile.cicp.as_ref().map(|cicp| cicp.color_primaries) {
        Some(CicpColorPrimaries::Bt709) => srgb_to_working(),
        Some(CicpColorPrimaries::Smpte432) => {
            OutputColorSpace::DisplayP3.working_matrix().inverse()
        }
        Some(CicpColorPrimaries::Bt2020) => OutputColorSpace::Rec2020.working_matrix().inverse(),
        _ if profile.is_matrix_shaper() => {
            (colorants(&working_profile()).inverse() * colorants(profile)).as_mat3()
        }
        _ => OutputColorSpace::Rec2020.working_matrix().inverse(),
    }
}

fn primaries_profile(primaries: zenavif::ColorPrimaries) -> Option<ColorProfile> {
    match primaries {
        zenavif::ColorPrimaries::SMPTE432 => Some(ColorProfile::new_display_p3()),
        zenavif::ColorPrimaries::BT2020 => Some(ColorProfile::new_bt2020()),
        _ => None,
    }
}

pub(crate) fn primaries_to_working(primaries: zenavif::ColorPrimaries) -> Mat3 {
    match primaries {
        zenavif::ColorPrimaries::SMPTE432 => OutputColorSpace::DisplayP3.working_matrix().inverse(),
        zenavif::ColorPrimaries::BT2020 => OutputColorSpace::Rec2020.working_matrix().inverse(),
        _ => srgb_to_working(),
    }
}

fn decode_container(rgb: Rgb32FImage, color: ContainerColor) -> Decoded {
    let (profile, transfer) = match color {
        ContainerColor::Icc {
            icc,
            transfer: container_transfer,
        } => {
            let profile = ColorProfile::new_from_slice(&icc).ok();
            let transfer = profile
                .as_ref()
                .and_then(hdr_source::hdr_transfer)
                .or(container_transfer);
            let to_working = profile.as_ref().map(hdr_to_working);
            (
                profile.as_ref().and_then(ProfileToWorking::new),
                transfer.zip(to_working),
            )
        }
        ContainerColor::Cicp {
            primaries,
            transfer,
        } => (
            primaries_profile(primaries)
                .as_ref()
                .and_then(ProfileToWorking::new),
            transfer.map(|transfer| (transfer, primaries_to_working(primaries))),
        ),
    };
    match transfer {
        Some((transfer, to_working)) => Decoded {
            rgb,
            profile: None,
            hdr: Some(HdrSource::Transfer {
                transfer,
                to_working,
            }),
        },
        None => Decoded {
            rgb,
            profile,
            hdr: None,
        },
    }
}

fn exif_orientation(exif: Option<&exif::Exif>) -> Option<Orientation> {
    exif.and_then(|exif| {
        exif.get_field(Tag::Orientation, exif::In::PRIMARY)?
            .value
            .get_uint(0)
    })
    .and_then(|orientation| Orientation::from_u16(orientation as u16))
}

pub fn still_dimensions(source_path: &Path, settings: &AppSettings) -> Option<(u32, u32)> {
    if crate::library::file_ops::is_cloud_placeholder(source_path) {
        return None;
    }
    let bytes = read_file_mapped(source_path).ok()?;
    if is_raw_file(source_path) {
        if settings.use_apple_raw9.unwrap_or(false) {
            return None;
        }
        return panic::catch_unwind(|| crate::decode::raw_processing::developed_dimensions(&bytes))
            .ok()
            .flatten();
    }
    if crate::decode::avif::is_avif(&bytes) || crate::decode::heic::is_heif(&bytes) {
        return None;
    }
    let mut reader = ImageReader::new(Cursor::new(&bytes[..]))
        .with_guessed_format()
        .ok()?;
    reader.no_limits();
    let (width, height) = reader.into_dimensions().ok()?;
    let exif = ExifReader::new()
        .read_from_container(&mut Cursor::new(&bytes[..]))
        .ok();
    Some(match exif_orientation(exif.as_ref()) {
        Some(orientation) if crate::decode::develop::swaps_axes(orientation) => (height, width),
        _ => (width, height),
    })
}

fn source_profile(icc: Option<Vec<u8>>, exif: Option<&exif::Exif>) -> Option<ColorProfile> {
    match icc {
        Some(icc) => ColorProfile::new_from_slice(&icc).ok(),
        None => exif
            .is_some_and(is_exif_adobe_rgb)
            .then(ColorProfile::new_adobe_rgb),
    }
}

fn decode_with_orientation(
    bytes: &[u8],
    cancel_token: &Option<(Arc<AtomicUsize>, usize)>,
) -> Result<Decoded> {
    let check_cancel = || -> Result<()> {
        if let Some((tracker, generation)) = cancel_token
            && tracker.load(Ordering::SeqCst) != *generation
        {
            return Err(anyhow!("Load cancelled"));
        }
        Ok(())
    };

    if crate::decode::avif::is_avif(bytes) {
        check_cancel()?;
        let avif = crate::decode::avif::decode(bytes)?;
        check_cancel()?;
        return Ok(decode_container(avif.rgb, avif.color));
    }

    if crate::decode::heic::is_heif(bytes) {
        check_cancel()?;
        let heif = crate::decode::heic::decode(bytes)?;
        check_cancel()?;
        return Ok(decode_container(heif.rgb, heif.color));
    }

    let cursor = Cursor::new(bytes);
    let mut reader = ImageReader::new(cursor.clone())
        .with_guessed_format()
        .context("Failed to guess image format")?;

    // Never decode without limits: the decoder allocates the full output
    // buffer from the header-declared dimensions before validating any pixel
    // data, so a tiny hostile file claiming 100000x100000 would request 40 GB
    // and abort the process. 65536 px per side and 4 GiB of decoded pixels are
    // far beyond any camera file (a 150 MP RGBA8 decode is ~600 MB) while
    // still refusing absurd headers up front.
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(65_536);
    limits.max_image_height = Some(65_536);
    limits.max_alloc = Some(4 * 1024 * 1024 * 1024);
    reader.limits(limits.clone());

    check_cancel()?;

    let mut decoder = reader.into_decoder().context("Failed to decode image")?;
    // `into_decoder` applies only the dimension limits; `decode()` used to
    // reserve the output buffer against `max_alloc` too, so do that here
    // before `from_decoder` allocates it.
    limits
        .reserve(decoder.total_bytes())
        .map_err(|e| anyhow!("Image dimensions or decoded size exceed supported limits: {e}"))?;
    let icc_profile = decoder.icc_profile().ok().flatten();
    let source_color = decoder.color_type();
    let image = DynamicImage::from_decoder(decoder).map_err(|e| match e {
        image::ImageError::Limits(limit_err) => {
            anyhow!("Image dimensions or decoded size exceed supported limits: {limit_err}")
        }
        other => anyhow::Error::new(other).context("Failed to decode image"),
    })?;
    check_cancel()?;

    let exif = ExifReader::new()
        .read_from_container(&mut cursor.clone())
        .ok();
    let oriented_image = match exif_orientation(exif.as_ref()) {
        Some(orientation) => apply_orientation(image, orientation),
        None => image,
    };

    let rgb = oriented_image.to_rgb32f();
    let source_profile = source_profile(icc_profile, exif.as_ref());
    check_cancel()?;

    let transfer = source_profile.as_ref().and_then(hdr_source::hdr_transfer);
    let hdr = if let (Some(transfer), Some(profile)) = (transfer, &source_profile) {
        Some(HdrSource::Transfer {
            transfer,
            to_working: hdr_to_working(profile),
        })
    } else if hdr_source::is_linear_float(source_color, source_profile.as_ref()) {
        Some(HdrSource::Linear {
            to_working: source_profile
                .as_ref()
                .map_or_else(srgb_to_working, hdr_to_working),
        })
    } else {
        None
    };
    let profile = match hdr {
        Some(_) => None,
        None => source_profile.as_ref().and_then(ProfileToWorking::new),
    };

    Ok(Decoded { rgb, profile, hdr })
}

fn convert_hdr_to_working(image: &mut Rgb32FImage, hdr: &HdrSource) {
    let row_len = image.width() as usize * 3;
    if row_len == 0 {
        return;
    }
    let transfer = srgb_transfer();
    let (HdrSource::Transfer { to_working, .. } | HdrSource::Linear { to_working }) = hdr;

    image.par_chunks_mut(row_len).for_each_init(
        || vec![0.0f32; row_len],
        |linear, row| {
            match hdr {
                HdrSource::Transfer { transfer, .. } => {
                    for (linear, encoded) in linear
                        .as_chunks_mut::<3>()
                        .0
                        .iter_mut()
                        .zip(row.as_chunks::<3>().0)
                    {
                        *linear = transfer.to_relative(*encoded);
                    }
                }
                HdrSource::Linear { .. } => {
                    for (linear, value) in linear.iter_mut().zip(row.iter()) {
                        *linear = if value.is_finite() {
                            value.max(0.0)
                        } else {
                            0.0
                        };
                    }
                }
            }
            for (out, rgb) in row
                .as_chunks_mut::<3>()
                .0
                .iter_mut()
                .zip(linear.as_chunks::<3>().0)
            {
                let working = (*to_working * Vec3::from_array(*rgb)).to_array();
                *out = fit_gamut(working, &[None; 3]).map(|c| transfer.encode(c.max(0.0)));
            }
        },
    );
}

fn working_image(
    Decoded {
        mut rgb,
        profile,
        hdr,
    }: Decoded,
) -> (DynamicImage, Option<f32>) {
    let linear_peak = matches!(hdr, Some(HdrSource::Linear { .. }))
        .then(|| hdr_source::linear_peak(rgb.as_raw()));
    match &hdr {
        Some(hdr) => convert_hdr_to_working(&mut rgb, hdr),
        None => convert_to_working(&mut rgb, profile.as_ref()),
    }
    (DynamicImage::ImageRgb32F(rgb), linear_peak)
}

pub fn container_image_to_working(rgb: Rgb32FImage, color: ContainerColor) -> DynamicImage {
    working_image(decode_container(rgb, color)).0
}

pub fn load_image_with_orientation(
    bytes: &[u8],
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Result<(DynamicImage, Option<f32>)> {
    Ok(working_image(decode_with_orientation(
        bytes,
        &cancel_token,
    )?))
}

pub fn decode_alpha(bytes: &[u8]) -> Option<ImageBuffer<Luma<f32>, Vec<f32>>> {
    let mut reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .ok()?;
    reader.no_limits();
    let decoder = reader.into_decoder().ok()?;
    if !decoder.color_type().has_alpha() {
        return None;
    }
    let image = DynamicImage::from_decoder(decoder).ok()?;
    let exif = ExifReader::new()
        .read_from_container(&mut Cursor::new(bytes))
        .ok();
    let image = match exif_orientation(exif.as_ref()) {
        Some(orientation) => apply_orientation(image, orientation),
        None => image,
    };
    let (width, height) = image.dimensions();
    let mut alpha = vec![0.0f32; width as usize * height as usize];
    alpha
        .par_chunks_exact_mut(width.max(1) as usize)
        .enumerate()
        .for_each(|(y, line)| {
            let row = image.crop_imm(0, y as u32, width, 1).to_luma_alpha32f();
            for (value, pixel) in line.iter_mut().zip(row.pixels()) {
                *value = pixel[1].clamp(0.0, 1.0);
            }
        });
    if alpha.iter().all(|value| *value >= 1.0) {
        return None;
    }
    ImageBuffer::from_raw(width, height, alpha)
}

pub struct GainLayer {
    gain_map: GainMap,
    to_working: Mat3,
}

impl GainLayer {
    pub fn weight(&self, headroom: Headroom) -> f32 {
        self.gain_map.weight(headroom.ratio())
    }

    pub fn apply(&self, image: &DynamicImage, weight: f32) -> Option<DynamicImage> {
        if weight <= 0.0 {
            return None;
        }
        if !self.gain_map.fits(image.dimensions()) {
            log::warn!("Ignoring a gain map whose shape does not match the image");
            return None;
        }
        let mut rgb = image.to_rgb32f();
        let (width, height) = rgb.dimensions();
        let row_len = width as usize * 3;
        let transfer = srgb_transfer();
        let from_working = self.to_working.inverse();
        let apply_gain = self.gain_map.row_applier(width, height, weight);
        rgb.par_chunks_mut(row_len.max(1))
            .enumerate()
            .for_each_init(
                || vec![0.0f32; row_len],
                |linear, (y, row)| {
                    for (linear, encoded) in linear
                        .as_chunks_mut::<3>()
                        .0
                        .iter_mut()
                        .zip(row.as_chunks::<3>().0)
                    {
                        let decoded = encoded.map(|c| transfer.decode(c.max(0.0)));
                        *linear = (from_working * Vec3::from_array(decoded)).to_array();
                    }
                    apply_gain(y as u32, linear);
                    for (out, linear) in row
                        .as_chunks_mut::<3>()
                        .0
                        .iter_mut()
                        .zip(linear.as_chunks::<3>().0)
                    {
                        let working = (self.to_working * Vec3::from_array(*linear)).to_array();
                        *out = fit_gamut(working, &[None; 3]).map(|c| transfer.encode(c.max(0.0)));
                    }
                },
            );
        Some(DynamicImage::ImageRgb32F(rgb))
    }
}

fn profile_to_working(profile: Option<&ColorProfile>) -> Mat3 {
    profile
        .and_then(ProfileToWorking::new)
        .map_or_else(srgb_to_working, |profile| profile.matrix)
}

fn container_to_working(color: &ContainerColor) -> Mat3 {
    match color {
        ContainerColor::Icc { icc, .. } => {
            profile_to_working(ColorProfile::new_from_slice(icc).ok().as_ref())
        }
        ContainerColor::Cicp { primaries, .. } => {
            profile_to_working(primaries_profile(*primaries).as_ref())
        }
    }
}

fn read_gain_layer(bytes: &[u8]) -> Option<GainLayer> {
    let (gain_map, to_working) = if crate::decode::avif::is_avif(bytes) {
        let (gain_map, color) = crate::decode::avif::gain_map(bytes)?;
        (gain_map, container_to_working(&color))
    } else if crate::decode::heic::is_heif(bytes) {
        let (gain_map, color) = crate::decode::heic::gain_map(bytes)?;
        (gain_map, container_to_working(&color))
    } else if bytes.starts_with(&[0xFF, 0xD8]) {
        let mut decoder = ImageReader::with_format(Cursor::new(bytes), image::ImageFormat::Jpeg)
            .into_decoder()
            .ok()?;
        let base_size = decoder.dimensions();
        let icc = decoder.icc_profile().ok().flatten();
        let exif = ExifReader::new()
            .read_from_container(&mut Cursor::new(bytes))
            .ok();
        let profile = source_profile(icc, exif.as_ref());
        if profile
            .as_ref()
            .and_then(hdr_source::hdr_transfer)
            .is_some()
        {
            return None;
        }
        let gain_map =
            hdr_source::read_gain_map(bytes, base_size)?.oriented(exif_orientation(exif.as_ref()));
        (gain_map, profile_to_working(profile.as_ref()))
    } else {
        return None;
    };
    Some(GainLayer {
        gain_map,
        to_working,
    })
}

fn gain_layer(source_path: &Path) -> Option<Arc<GainLayer>> {
    type Key = (PathBuf, u64, Option<std::time::SystemTime>);
    type Entries = Vec<(Key, Option<Arc<GainLayer>>)>;
    const CAPACITY: usize = 4;
    static CACHE: OnceLock<Mutex<Entries>> = OnceLock::new();
    if is_raw_file(source_path) {
        return None;
    }
    let metadata = fs::metadata(source_path).ok()?;
    let key = (
        source_path.to_path_buf(),
        metadata.len(),
        metadata.modified().ok(),
    );
    let cache = CACHE.get_or_init(|| Mutex::new(Vec::new()));
    if let Some((_, layer)) = cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .find(|(cached, _)| *cached == key)
    {
        return layer.clone();
    }
    let layer = read_file_mapped(source_path)
        .ok()
        .and_then(|bytes| read_gain_layer(&bytes))
        .map(Arc::new);
    let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
    cache.retain(|(cached, _)| cached.0 != key.0);
    cache.push((key, layer.clone()));
    if cache.len() > CAPACITY {
        cache.remove(0);
    }
    layer
}

pub fn gain_layer_for(
    path: &str,
    settings: &AppSettings,
    headroom: Headroom,
) -> Option<(Arc<GainLayer>, f32)> {
    if !settings.use_gain_maps() || !headroom.is_hdr() {
        return None;
    }
    let layer = gain_layer(&parse_virtual_path(path).0)?;
    let weight = layer.weight(headroom);
    (weight > 0.0).then_some((layer, weight))
}

pub fn load_display_image(bytes: &[u8], path: &str) -> Result<DynamicImage> {
    if is_video_file(path) {
        let mut image =
            crate::video::poster_frame(Path::new(path), None).map_err(|e| anyhow!(e))?;
        apply_working_display_to_srgb(&mut image, false);
        return Ok(image);
    }
    crate::metadata::sidecar::persist_exif_if_missing(Path::new(path), path, bytes);
    let Decoded {
        mut rgb,
        profile,
        hdr,
    } = decode_with_orientation(bytes, &None)?;
    let mut image = match &hdr {
        Some(hdr) => {
            let peak = match hdr {
                HdrSource::Linear { .. } => {
                    let peak = hdr_source::linear_peak(rgb.as_raw());
                    crate::decode::as_shot::record_source_peak(path, peak);
                    peak
                }
                _ => hdr_source::source_peak(bytes),
            };
            convert_hdr_to_working(&mut rgb, hdr);
            let mut image = DynamicImage::ImageRgb32F(rgb);
            hdr_source::roll_off_encoded(&mut image, peak);
            image
        }
        None if profile.is_none() => return Ok(DynamicImage::ImageRgb32F(rgb)),
        None => {
            convert_to_working(&mut rgb, profile.as_ref());
            DynamicImage::ImageRgb32F(rgb)
        }
    };
    apply_working_display_to_srgb(&mut image, false);
    Ok(image)
}

fn is_exif_adobe_rgb(exif: &exif::Exif) -> bool {
    let uncalibrated = exif
        .get_field(Tag::ColorSpace, exif::In::PRIMARY)
        .and_then(|f| f.value.get_uint(0))
        == Some(0xFFFF);
    let interop_r03 = exif
        .get_field(Tag::InteroperabilityIndex, exif::In::PRIMARY)
        .is_some_and(|f| f.display_value().to_string().contains("R03"));
    uncalibrated && interop_r03
}

fn with_linear_trc(mut profile: ColorProfile) -> ColorProfile {
    let identity = ToneReprCurve::Lut(Vec::new());
    profile.red_trc = Some(identity.clone());
    profile.green_trc = Some(identity.clone());
    profile.blue_trc = Some(identity);
    profile.cicp = None;
    profile
}

fn colorants(profile: &ColorProfile) -> DMat3 {
    DMat3::from_cols_array_2d(&profile.colorant_matrix().v).transpose()
}

fn srgb_to_linear_working(src: &[f32], dst: &mut [f32]) {
    let transfer = srgb_transfer();
    let matrix = srgb_to_working();
    for (out, rgb) in dst
        .as_chunks_mut::<3>()
        .0
        .iter_mut()
        .zip(src.as_chunks::<3>().0)
    {
        *out = (matrix * Vec3::from_array(rgb.map(|c| transfer.decode(c.max(0.0))))).to_array();
    }
}

struct ProfileToWorking {
    linearize: Arc<TransformF32Executor>,
    matrix: Mat3,
}

impl ProfileToWorking {
    fn new(source: &ColorProfile) -> Option<Self> {
        if source.color_space != DataColorSpace::Rgb {
            return None;
        }
        let working = working_profile();
        let (target, matrix) = if source.is_matrix_shaper() {
            let matrix = (colorants(&working).inverse() * colorants(source)).as_mat3();
            (with_linear_trc(source.clone()), matrix)
        } else {
            (with_linear_trc(working), Mat3::IDENTITY)
        };

        let options = TransformOptions {
            rendering_intent: RenderingIntent::RelativeColorimetric,
            ..TransformOptions::default()
        };
        let Ok(linearize) = source.create_transform_f32(Layout::Rgb, &target, Layout::Rgb, options)
        else {
            log::warn!("Unsupported embedded color profile, assuming sRGB");
            return None;
        };
        let transform = Self { linearize, matrix };

        const STEPS: usize = 16;
        let probe: Vec<f32> = (0..(STEPS + 1).pow(3))
            .flat_map(|i| {
                [
                    i % (STEPS + 1),
                    i / (STEPS + 1) % (STEPS + 1),
                    i / (STEPS + 1).pow(2),
                ]
                .map(|c| c as f32 / STEPS as f32)
            })
            .collect();
        let mut from_profile = vec![0.0f32; probe.len()];
        if transform.apply(&probe, &mut from_profile).is_err() {
            log::warn!("Failed to apply embedded color profile, assuming sRGB");
            return None;
        }
        let mut from_srgb = vec![0.0f32; probe.len()];
        srgb_to_linear_working(&probe, &mut from_srgb);
        let is_srgb = from_profile
            .iter()
            .zip(&from_srgb)
            .all(|(a, b)| (srgb_encode(*a) - srgb_encode(*b)).abs() < 2.0 / 255.0);
        (!is_srgb).then_some(transform)
    }

    fn apply(&self, src: &[f32], dst: &mut [f32]) -> Result<(), CmsError> {
        self.linearize.transform(src, dst)?;
        for rgb in dst.as_chunks_mut::<3>().0 {
            *rgb = (self.matrix * Vec3::from_array(*rgb)).to_array();
        }
        Ok(())
    }
}

fn convert_to_working(image: &mut Rgb32FImage, from_profile: Option<&ProfileToWorking>) {
    let row_len = image.width() as usize * 3;
    if row_len == 0 {
        return;
    }
    let transfer = srgb_transfer();

    image.par_chunks_mut(row_len).for_each_init(
        || vec![0.0f32; row_len],
        |linear, row| {
            let converted =
                from_profile.is_some_and(|transform| transform.apply(row, linear).is_ok());
            if !converted {
                srgb_to_linear_working(row, linear);
            }
            for (out, rgb) in row
                .as_chunks_mut::<3>()
                .0
                .iter_mut()
                .zip(linear.as_chunks::<3>().0)
            {
                let fitted = fit_gamut(*rgb, &[None; 3]);
                let scale = fitted[0].max(fitted[1]).max(fitted[2]).max(1.0);
                *out = fitted.map(|c| transfer.encode(c / scale));
            }
        },
    );
}

fn composite_patches_cow<'a>(
    base_image: Cow<'a, DynamicImage>,
    (canon_w, canon_h): (u32, u32),
    path: &str,
    current_adjustments: &Value,
) -> Result<Cow<'a, DynamicImage>> {
    let patches_val = match current_adjustments.get("aiPatches") {
        Some(val) => val,
        None => return Ok(base_image),
    };

    let patches_arr = match patches_val.as_array() {
        Some(arr) if !arr.is_empty() => arr,
        _ => return Ok(base_image),
    };

    let visible_patches: Vec<&Value> = patches_arr
        .par_iter()
        .filter(|patch_obj| {
            let is_visible = patch_obj
                .get("visible")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if !is_visible {
                return false;
            }
            patch_obj
                .get("patchData")
                .and_then(|data| data.get("color"))
                .and_then(|color| color.as_str())
                .is_some_and(|s| !s.is_empty())
        })
        .collect();

    if visible_patches.is_empty() {
        return Ok(base_image);
    }

    let (base_w, base_h) = base_image.dimensions();
    let scale = base_w as f64 / canon_w.max(1) as f64;
    let scaled = |v: u32| (v as f64 * scale).round() as u32;

    struct DecodedPatch {
        offset_x: Option<u32>,
        offset_y: Option<u32>,
        mask: image::GrayImage,
        color: image::RgbImage,
        is_srgb_encoded: bool,
        is_working_space: bool,
    }

    let decoded_patches: Result<Vec<DecodedPatch>> = visible_patches
        .par_iter()
        .map(|patch_obj| {
            let patch_data = patch_obj.get("patchData").context("Missing patchData")?;
            let offset_x = patch_data
                .get("offsetX")
                .and_then(|v| v.as_u64())
                .map(|v| v as u32);
            let offset_y = patch_data
                .get("offsetY")
                .and_then(|v| v.as_u64())
                .map(|v| v as u32);
            let is_cropped = offset_x.is_some() && offset_y.is_some();

            let is_srgb_encoded = patch_data
                .get("isSrgbEncoded")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let is_working_space =
                patch_data.get("primaries").and_then(|v| v.as_str()) == Some(PATCH_PRIMARIES);

            let mask_bitmap = if let Some(mask_b64) = patch_data
                .get("mask")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                let mask_bytes = general_purpose::STANDARD.decode(mask_b64)?;
                let mask_img = image::load_from_memory(&mask_bytes)?.into_luma8();
                if !is_cropped && (mask_img.width() != canon_w || mask_img.height() != canon_h) {
                    imageops::resize(&mask_img, canon_w, canon_h, imageops::FilterType::Lanczos3)
                } else {
                    mask_img
                }
            } else {
                let patch_info = PatchMaskInfo::deserialize(*patch_obj)
                    .context("Failed to deserialize patch info for mask generation")?;

                let mask_def = MaskDefinition {
                    id: patch_info.id,
                    name: patch_info.name,
                    visible: true,
                    invert: patch_info.invert,
                    opacity: 100.0,
                    adjustments: Value::Null,
                    sub_masks: patch_info.sub_masks,
                };

                let orientation_steps = current_adjustments
                    .get("orientationSteps")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as u8;
                let (trans_w, trans_h) = if orientation_steps % 2 == 1 {
                    (canon_h, canon_w)
                } else {
                    (canon_w, canon_h)
                };

                let mut gen_mask =
                    generate_mask_bitmap(&mask_def, trans_w, trans_h, 1.0, (0.0, 0.0), None)
                        .context("Failed to generate mask from sub_masks for compositing")?;

                gen_mask = inverse_transform_mask(gen_mask, path, current_adjustments);

                if let (Some(ox), Some(oy)) = (offset_x, offset_y) {
                    let w = patch_data
                        .get("width")
                        .and_then(|v| v.as_u64())
                        .map(|v| v as u32)
                        .unwrap_or(canon_w);
                    let h = patch_data
                        .get("height")
                        .and_then(|v| v.as_u64())
                        .map(|v| v as u32)
                        .unwrap_or(canon_h);
                    let crop_w = w.min(canon_w.saturating_sub(ox));
                    let crop_h = h.min(canon_h.saturating_sub(oy));
                    gen_mask = imageops::crop_imm(&gen_mask, ox, oy, crop_w, crop_h).to_image();
                }
                gen_mask
            };

            let color_b64 = patch_data
                .get("color")
                .and_then(|v| v.as_str())
                .context("Missing color data")?;
            let color_bytes = general_purpose::STANDARD.decode(color_b64)?;
            let color_image_u8 = image::load_from_memory(&color_bytes)?.into_rgb8();

            let (patch_w, patch_h) = color_image_u8.dimensions();
            let final_color = if !is_cropped && (canon_w != patch_w || canon_h != patch_h) {
                imageops::resize(
                    &color_image_u8,
                    canon_w,
                    canon_h,
                    imageops::FilterType::Lanczos3,
                )
            } else {
                color_image_u8
            };

            let (mask_bitmap, final_color) = if scale == 1.0 {
                (mask_bitmap, final_color)
            } else {
                let (w, h) = mask_bitmap.dimensions();
                let (sw, sh) = (scaled(w).max(1), scaled(h).max(1));
                (
                    imageops::resize(&mask_bitmap, sw, sh, imageops::FilterType::Triangle),
                    imageops::resize(&final_color, sw, sh, imageops::FilterType::CatmullRom),
                )
            };

            Ok(DecodedPatch {
                offset_x: offset_x.map(scaled),
                offset_y: offset_y.map(scaled),
                mask: mask_bitmap,
                color: final_color,
                is_srgb_encoded,
                is_working_space,
            })
        })
        .collect();

    let decoded_patches = decoded_patches?;

    let mut composited_image = base_image.into_owned();
    let lut = srgb_to_linear_lut();

    let from_srgb = srgb_to_working();

    let get_color = |patch: &DecodedPatch, r: u8, g: u8, b: u8| -> (f32, f32, f32) {
        let linear = || Vec3::new(lut[r as usize], lut[g as usize], lut[b as usize]);
        match (patch.is_working_space, patch.is_srgb_encoded) {
            (true, true) => linear().into(),
            (true, false) => (r as f32 / 255.0, g as f32 / 255.0, b as f32 / 255.0),
            (false, true) => (from_srgb * linear()).into(),
            (false, false) => (from_srgb * linear()).map(srgb_encode).into(),
        }
    };

    match &mut composited_image {
        DynamicImage::ImageRgb32F(img_buf) => {
            for patch in decoded_patches {
                let mask_raw = patch.mask.as_raw();
                let color_raw = patch.color.as_raw();
                let patch_w = patch.mask.width() as usize;

                if let (Some(ox), Some(oy)) = (patch.offset_x, patch.offset_y) {
                    let max_x = (ox + patch.mask.width()).min(base_w);
                    let max_y = (oy + patch.mask.height()).min(base_h);

                    let crop_w = max_x.saturating_sub(ox) as usize;
                    let crop_h = max_y.saturating_sub(oy) as usize;

                    if crop_w == 0 || crop_h == 0 {
                        continue;
                    }

                    let base_w_usize = base_w as usize;
                    let ox_usize = ox as usize;
                    let oy_usize = oy as usize;

                    img_buf
                        .par_chunks_mut(base_w_usize * 3)
                        .enumerate()
                        .skip(oy_usize)
                        .take(crop_h)
                        .for_each(|(y, row)| {
                            let py = y - oy_usize;
                            let patch_row_start = py * patch_w;

                            for x in ox_usize..(ox_usize + crop_w) {
                                let px = x - ox_usize;
                                let mask_idx = patch_row_start + px;
                                let mask_value = mask_raw[mask_idx];

                                if mask_value > 0 {
                                    let color_idx = mask_idx * 3;
                                    let pr_u8 = color_raw[color_idx];
                                    let pg_u8 = color_raw[color_idx + 1];
                                    let pb_u8 = color_raw[color_idx + 2];

                                    let (pr, pg, pb) = get_color(&patch, pr_u8, pg_u8, pb_u8);

                                    let alpha = mask_value as f32 / 255.0;
                                    let one_minus_alpha = 1.0 - alpha;

                                    let base_idx = x * 3;
                                    row[base_idx] = pr * alpha + row[base_idx] * one_minus_alpha;
                                    row[base_idx + 1] =
                                        pg * alpha + row[base_idx + 1] * one_minus_alpha;
                                    row[base_idx + 2] =
                                        pb * alpha + row[base_idx + 2] * one_minus_alpha;
                                }
                            }
                        });
                } else {
                    img_buf
                        .par_chunks_mut((base_w * 3) as usize)
                        .enumerate()
                        .for_each(|(y, row)| {
                            let patch_row_start = y * patch_w;
                            for x in 0..base_w as usize {
                                let mask_idx = patch_row_start + x;
                                let mask_value = mask_raw[mask_idx];
                                if mask_value > 0 {
                                    let color_idx = mask_idx * 3;
                                    let pr_u8 = color_raw[color_idx];
                                    let pg_u8 = color_raw[color_idx + 1];
                                    let pb_u8 = color_raw[color_idx + 2];

                                    let (pr, pg, pb) = get_color(&patch, pr_u8, pg_u8, pb_u8);

                                    let alpha = mask_value as f32 / 255.0;
                                    let one_minus_alpha = 1.0 - alpha;

                                    row[x * 3] = pr * alpha + row[x * 3] * one_minus_alpha;
                                    row[x * 3 + 1] = pg * alpha + row[x * 3 + 1] * one_minus_alpha;
                                    row[x * 3 + 2] = pb * alpha + row[x * 3 + 2] * one_minus_alpha;
                                }
                            }
                        });
                }
            }
        }
        DynamicImage::ImageRgba32F(img_buf) => {
            for patch in decoded_patches {
                let mask_raw = patch.mask.as_raw();
                let color_raw = patch.color.as_raw();
                let patch_w = patch.mask.width() as usize;

                if let (Some(ox), Some(oy)) = (patch.offset_x, patch.offset_y) {
                    let max_x = (ox + patch.mask.width()).min(base_w);
                    let max_y = (oy + patch.mask.height()).min(base_h);

                    let crop_w = max_x.saturating_sub(ox) as usize;
                    let crop_h = max_y.saturating_sub(oy) as usize;

                    if crop_w == 0 || crop_h == 0 {
                        continue;
                    }

                    let base_w_usize = base_w as usize;
                    let ox_usize = ox as usize;
                    let oy_usize = oy as usize;

                    img_buf
                        .par_chunks_mut(base_w_usize * 4)
                        .enumerate()
                        .skip(oy_usize)
                        .take(crop_h)
                        .for_each(|(y, row)| {
                            let py = y - oy_usize;
                            let patch_row_start = py * patch_w;

                            for x in ox_usize..(ox_usize + crop_w) {
                                let px = x - ox_usize;
                                let mask_idx = patch_row_start + px;
                                let mask_value = mask_raw[mask_idx];

                                if mask_value > 0 {
                                    let color_idx = mask_idx * 3;
                                    let pr_u8 = color_raw[color_idx];
                                    let pg_u8 = color_raw[color_idx + 1];
                                    let pb_u8 = color_raw[color_idx + 2];

                                    let (pr, pg, pb) = get_color(&patch, pr_u8, pg_u8, pb_u8);
                                    let alpha = mask_value as f32 / 255.0;
                                    let one_minus_alpha = 1.0 - alpha;

                                    let base_idx = x * 4;
                                    row[base_idx] = pr * alpha + row[base_idx] * one_minus_alpha;
                                    row[base_idx + 1] =
                                        pg * alpha + row[base_idx + 1] * one_minus_alpha;
                                    row[base_idx + 2] =
                                        pb * alpha + row[base_idx + 2] * one_minus_alpha;
                                }
                            }
                        });
                } else {
                    img_buf
                        .par_chunks_mut((base_w * 4) as usize)
                        .enumerate()
                        .for_each(|(y, row)| {
                            let patch_row_start = y * patch_w;
                            for x in 0..base_w as usize {
                                let mask_idx = patch_row_start + x;
                                let mask_value = mask_raw[mask_idx];
                                if mask_value > 0 {
                                    let color_idx = mask_idx * 3;
                                    let pr_u8 = color_raw[color_idx];
                                    let pg_u8 = color_raw[color_idx + 1];
                                    let pb_u8 = color_raw[color_idx + 2];

                                    let (pr, pg, pb) = get_color(&patch, pr_u8, pg_u8, pb_u8);

                                    let alpha = mask_value as f32 / 255.0;
                                    let one_minus_alpha = 1.0 - alpha;

                                    row[x * 4] = pr * alpha + row[x * 4] * one_minus_alpha;
                                    row[x * 4 + 1] = pg * alpha + row[x * 4 + 1] * one_minus_alpha;
                                    row[x * 4 + 2] = pb * alpha + row[x * 4 + 2] * one_minus_alpha;
                                }
                            }
                        });
                }
            }
        }
        _ => {
            let mut rgba32_img = composited_image.to_rgba32f();
            for patch in decoded_patches {
                let mask_raw = patch.mask.as_raw();
                let color_raw = patch.color.as_raw();
                let patch_w = patch.mask.width() as usize;

                if let (Some(ox), Some(oy)) = (patch.offset_x, patch.offset_y) {
                    let max_x = (ox + patch.mask.width()).min(base_w);
                    let max_y = (oy + patch.mask.height()).min(base_h);

                    let crop_w = max_x.saturating_sub(ox) as usize;
                    let crop_h = max_y.saturating_sub(oy) as usize;

                    if crop_w == 0 || crop_h == 0 {
                        continue;
                    }

                    let base_w_usize = base_w as usize;
                    let ox_usize = ox as usize;
                    let oy_usize = oy as usize;

                    rgba32_img
                        .par_chunks_mut(base_w_usize * 4)
                        .enumerate()
                        .skip(oy_usize)
                        .take(crop_h)
                        .for_each(|(y, row)| {
                            let py = y - oy_usize;
                            let patch_row_start = py * patch_w;

                            for x in ox_usize..(ox_usize + crop_w) {
                                let px = x - ox_usize;
                                let mask_idx = patch_row_start + px;
                                let mask_value = mask_raw[mask_idx];

                                if mask_value > 0 {
                                    let color_idx = mask_idx * 3;
                                    let pr_u8 = color_raw[color_idx];
                                    let pg_u8 = color_raw[color_idx + 1];
                                    let pb_u8 = color_raw[color_idx + 2];

                                    let (pr, pg, pb) = get_color(&patch, pr_u8, pg_u8, pb_u8);
                                    let alpha = mask_value as f32 / 255.0;
                                    let one_minus_alpha = 1.0 - alpha;

                                    let base_idx = x * 4;
                                    row[base_idx] = pr * alpha + row[base_idx] * one_minus_alpha;
                                    row[base_idx + 1] =
                                        pg * alpha + row[base_idx + 1] * one_minus_alpha;
                                    row[base_idx + 2] =
                                        pb * alpha + row[base_idx + 2] * one_minus_alpha;
                                }
                            }
                        });
                } else {
                    rgba32_img
                        .par_chunks_mut((base_w * 4) as usize)
                        .enumerate()
                        .for_each(|(y, row)| {
                            let patch_row_start = y * patch_w;
                            for x in 0..base_w as usize {
                                let mask_idx = patch_row_start + x;
                                let mask_value = mask_raw[mask_idx];
                                if mask_value > 0 {
                                    let color_idx = mask_idx * 3;
                                    let pr_u8 = color_raw[color_idx];
                                    let pg_u8 = color_raw[color_idx + 1];
                                    let pb_u8 = color_raw[color_idx + 2];

                                    let (pr, pg, pb) = get_color(&patch, pr_u8, pg_u8, pb_u8);
                                    let alpha = mask_value as f32 / 255.0;
                                    let one_minus_alpha = 1.0 - alpha;

                                    row[x * 4] = pr * alpha + row[x * 4] * one_minus_alpha;
                                    row[x * 4 + 1] = pg * alpha + row[x * 4 + 1] * one_minus_alpha;
                                    row[x * 4 + 2] = pb * alpha + row[x * 4 + 2] * one_minus_alpha;
                                }
                            }
                        });
                }
            }
            composited_image = DynamicImage::ImageRgba32F(rgba32_img);
        }
    }

    Ok(Cow::Owned(composited_image))
}

fn is_cancelled(cancel_token: &Option<(Arc<AtomicUsize>, usize)>) -> bool {
    cancel_token
        .as_ref()
        .is_some_and(|(tracker, generation)| tracker.load(Ordering::SeqCst) != *generation)
}

pub fn decode_pristine(
    source_path: &Path,
    path_str: &str,
    settings: &AppSettings,
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Result<(DynamicImage, HashMap<String, String>), String> {
    if crate::library::file_ops::is_cloud_placeholder(source_path) {
        return Err(format!(
            "'{}' is stored in iCloud and hasn't been downloaded yet. Download it in Finder, then try again.",
            path_str
        ));
    }
    if is_video_file(source_path) {
        return crate::video::decode_pristine(source_path);
    }
    let decode = |bytes: &[u8]| -> Result<(DynamicImage, HashMap<String, String>), String> {
        if is_cancelled(&cancel_token) {
            return Err("Load cancelled".to_string());
        }
        let image =
            load_base_image_from_bytes(bytes, path_str, false, settings, cancel_token.clone())
                .map_err(|e| e.to_string())?;
        crate::decode::as_shot::as_shot_from_bytes(path_str, bytes);
        Ok((image, sidecar::read_exif_data(path_str, bytes)))
    };
    match read_file_mapped(source_path) {
        Ok(mmap) => decode(&mmap),
        Err(e) => {
            log::warn!(
                "Failed to memory-map file '{}': {}. Falling back to standard read.",
                path_str,
                e
            );
            let bytes = fs::read(source_path)
                .map_err(|io_err| format!("Fallback read failed for {}: {}", path_str, io_err))?;
            decode(&bytes)
        }
    }
}

pub fn cache_pristine(
    state: &AppState,
    path_str: String,
    fingerprint: Option<DecodeFingerprint>,
    image: DynamicImage,
    exif: HashMap<String, String>,
) -> (Arc<DynamicImage>, HashMap<String, String>) {
    let image = Arc::new(image);
    if let Some(fp) = fingerprint {
        state.decoded_image_cache.lock().unwrap().insert(
            path_str,
            fp,
            Arc::clone(&image),
            exif.clone(),
        );
    }
    (image, exif)
}

pub fn get_or_decode_pristine(
    state: &AppState,
    source_path: &Path,
    settings: &AppSettings,
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Result<(Arc<DynamicImage>, HashMap<String, String>), String> {
    let path_str = source_path.to_string_lossy().to_string();
    // §3.5 guard: every pristine decode (editor, video stills, culling) reads
    // the original's bytes; a cloud stub is hydrated in place first.
    crate::sync::hooks::ensure_local(source_path, "decode_pristine").map_err(|e| e.to_string())?;
    let fingerprint = DecodeFingerprint::for_file(source_path, settings);
    let cached = || {
        fingerprint
            .as_ref()
            .and_then(|fp| state.decoded_image_cache.lock().unwrap().get(&path_str, fp))
    };
    loop {
        if let Some(hit) = cached() {
            return Ok(hit);
        }
        if is_cancelled(&cancel_token) {
            return Err("Load cancelled".to_string());
        }
        let _flight = match state.decode_flights.begin(&path_str) {
            FlightRole::Follower(flight) => {
                flight.wait();
                continue;
            }
            FlightRole::Leader(guard) => guard,
        };
        if let Some(hit) = cached() {
            return Ok(hit);
        }

        let (image, exif) = decode_pristine(source_path, &path_str, settings, cancel_token)?;
        return Ok(cache_pristine(state, path_str, fingerprint, image, exif));
    }
}

#[tauri::command]
pub fn is_image_cached(
    path: String,
    state: tauri::State<'_, AppState>,
    app_handle: tauri::AppHandle,
) -> bool {
    let (source_path, _) = parse_virtual_path(&path);
    let settings = load_settings(app_handle).unwrap_or_default();
    let Some(fingerprint) = DecodeFingerprint::for_file(&source_path, &settings) else {
        return false;
    };
    state
        .decoded_image_cache
        .lock()
        .unwrap()
        .contains(&source_path.to_string_lossy(), &fingerprint)
}

fn file_has_gain_map(source_path: &Path) -> bool {
    read_file_mapped(source_path).is_ok_and(|bytes| hdr_source::has_gain_map(&bytes))
}

#[tauri::command]
pub async fn load_image(
    path: String,
    state: tauri::State<'_, AppState>,
    app_handle: tauri::AppHandle,
) -> Result<LoadImageResult, String> {
    let (source_path, sidecar_path) = parse_virtual_path(&path);
    let source_path_str = source_path.to_string_lossy().to_string();
    let _preload_guard = state.image_preloader.begin_load(&source_path_str);

    state.image_load_epoch.fetch_add(1, Ordering::SeqCst);
    let my_generation = state.load_image_generation.fetch_add(1, Ordering::SeqCst) + 1;
    let cancel_token = Some((state.load_image_generation.clone(), my_generation));

    {
        *state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        // §4.4: clear any prior proxy scale; set again only on the proxy path.
        *state.proxy_scale.lock().unwrap_or_else(|e| e.into_inner()) = None;
        clear_source_caches(&state);
        state
            .patch_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    crate::integrations::immich::ensure_local(&app_handle, &source_path).await?;

    let metadata: ImageMetadata = crate::metadata::sidecar::load_sidecar(&sidecar_path);

    let settings = load_settings(app_handle.clone()).unwrap_or_default();
    let baseline_options = BaselineOptions::from_settings(&settings);

    state
        .decoded_image_cache
        .lock()
        .unwrap()
        .promote(&source_path_str);

    // A 0-byte file under a configured sync is a placeholder whatever the
    // stub mirror says: the mirror can lag the durable state (issue #37), and
    // the alternative is handing an empty file to the RAW decoder, which
    // surfaces as "No decoder found". §3.5 guard: a RapidRawCloud sync stub is
    // hydrated in place and the load proceeds on the real bytes; a non-stub
    // placeholder (macOS iCloud) keeps upstream's error in `decode_pristine`.
    if crate::sync::hooks::is_stub(&source_path)
        || crate::sync::hooks::is_empty_placeholder(&source_path)
    {
        // P3 proxy edit mode (§4.4): if a smart preview is present locally,
        // decode the PROXY instead of hydrating, but report the ORIGINAL
        // (journal) dimensions. `proxy_handle` is `None` when sync is off or no
        // proxy is present, so this is inert on the upstream/hydrate path.
        #[cfg(feature = "sync")]
        if let Some(handle) = crate::sync::hooks::proxy_handle(&source_path) {
            drop(_preload_guard);
            return load_image_from_proxy(
                path,
                handle,
                metadata,
                settings.clone(),
                state,
                my_generation,
            )
            .await;
        }
        crate::sync::hooks::ensure_local(&source_path, "load_image").map_err(|e| e.to_string())?;
    }

    let (pristine_arc, exif_data) = {
        let app_handle = app_handle.clone();
        let source_path = source_path.clone();
        tokio::task::spawn_blocking(move || {
            let state = app_handle.state::<AppState>();
            get_or_decode_pristine(&state, &source_path, &settings, cancel_token)
        })
        .await
        .map_err(|e| e.to_string())??
    };

    if state.load_image_generation.load(Ordering::SeqCst) != my_generation {
        return Err("Load cancelled".to_string());
    }

    let is_raw = is_raw_file(&source_path_str);

    if state.load_image_generation.load(Ordering::SeqCst) != my_generation {
        return Err("Load cancelled".to_string());
    }

    let (orig_width, orig_height) = pristine_arc.dimensions();
    let as_shot = crate::decode::as_shot::as_shot(&source_path_str);
    if is_raw {
        log::info!(
            "Baseline exposure for '{}': {:+.2} EV (DNG baseline {:+.2} EV, highlight preservation {:+.2} EV)",
            source_path_str,
            effective_baseline_exposure(&metadata.adjustments, as_shot, baseline_options),
            as_shot.exposure.dng_baseline.unwrap_or(0.0),
            as_shot.exposure.highlight_preservation
        );
    }

    *state.original_image.lock().unwrap() = Some(LoadedImage {
        path: path.clone(),
        image: pristine_arc,
        is_raw,
        as_shot,
        has_gain_map: !is_raw && file_has_gain_map(&source_path),
        source_time: None,
        footage: false,
        lens_source: None,
    });

    crate::ai::jobs::prioritize(&app_handle, &path);

    Ok(LoadImageResult {
        width: orig_width,
        height: orig_height,
        metadata,
        exif: exif_data,
        is_raw,
        as_shot_white_balance: as_shot.white_balance,
        is_embedded_preview: is_embedded_preview(&source_path_str),
    })
}

#[cfg(test)]
mod proxy_patch_tests {
    //! §4.4 regression: an offset-cropped AI patch stores its offset/size and
    //! its mask/color bitmaps in ORIGINAL pixel space. When `composite_patches_
    //! cow` runs over a smart-preview PROXY base it must scale that geometry
    //! and those bitmaps by `base / canonical`. Upstream now carries this
    //! scaling itself (its reduced fast-demosaic decode has the same problem),
    //! so the fork only feeds the ORIGINAL dims as the canonical dims
    //! (`sync::hooks::prepare_loaded_base`); these tests pin the proxy case
    //! against upstream's implementation. Equal dims must stay a no-op.

    use super::*;
    use image::{DynamicImage, GrayImage, Rgb, RgbImage};

    fn png_b64_rgb(w: u32, h: u32, px: [u8; 3]) -> String {
        let img = RgbImage::from_pixel(w, h, Rgb(px));
        let mut buf = std::io::Cursor::new(Vec::new());
        DynamicImage::ImageRgb8(img)
            .write_to(&mut buf, image::ImageFormat::Png)
            .unwrap();
        general_purpose::STANDARD.encode(buf.into_inner())
    }

    fn png_b64_mask(w: u32, h: u32, v: u8) -> String {
        let img = GrayImage::from_pixel(w, h, image::Luma([v]));
        let mut buf = std::io::Cursor::new(Vec::new());
        DynamicImage::ImageLuma8(img)
            .write_to(&mut buf, image::ImageFormat::Png)
            .unwrap();
        general_purpose::STANDARD.encode(buf.into_inner())
    }

    /// A fully-opaque solid-red cropped patch at ORIGINAL offset (ox, oy) of
    /// size (pw, ph). Working-space primaries + `isSrgbEncoded=false` so red
    /// is taken verbatim as linear (1,0,0) (upstream converts sRGB patches
    /// into the working space otherwise).
    fn cropped_red_patch(ox: u32, oy: u32, pw: u32, ph: u32) -> Value {
        serde_json::json!({
            "aiPatches": [{
                "visible": true,
                "patchData": {
                    "offsetX": ox,
                    "offsetY": oy,
                    "width": pw,
                    "height": ph,
                    "primaries": PATCH_PRIMARIES,
                    "isSrgbEncoded": false,
                    "color": png_b64_rgb(pw, ph, [255, 0, 0]),
                    "mask": png_b64_mask(pw, ph, 255),
                }
            }]
        })
    }

    fn black_base(w: u32, h: u32) -> DynamicImage {
        DynamicImage::ImageRgb32F(image::ImageBuffer::from_pixel(w, h, Rgb([0.0, 0.0, 0.0])))
    }

    fn is_red(p: &Rgb<f32>) -> bool {
        p[0] > 0.9 && p[1] < 0.1 && p[2] < 0.1
    }
    fn is_black(p: &Rgb<f32>) -> bool {
        p[0] < 0.1 && p[1] < 0.1 && p[2] < 0.1
    }

    #[test]
    fn cropped_patch_is_scaled_into_proxy_space() {
        // Original 1000x1000, proxy 500x500 => proxy_scale 0.5. The patch lives
        // at original [600,800)x[600,800); scaled it must land at proxy
        // [300,400)x[300,400).
        let proxy = black_base(500, 500);
        let adj = cropped_red_patch(600, 600, 200, 200);
        let out = composite_patches_cow(Cow::Borrowed(&proxy), (1000, 1000), "", &adj)
            .unwrap()
            .into_owned();
        let rgb = out.to_rgb32f();

        // Center of the scaled patch must be red (before the fix the verbatim
        // offset 600 > 500 saturated crop width to 0 and this stayed black).
        assert!(
            is_red(rgb.get_pixel(350, 350)),
            "scaled patch center must be red; got {:?}",
            rgb.get_pixel(350, 350)
        );
        // Just inside the scaled patch edges.
        assert!(is_red(rgb.get_pixel(305, 305)));
        assert!(is_red(rgb.get_pixel(395, 395)));
        // Outside the scaled patch stays untouched.
        assert!(is_black(rgb.get_pixel(50, 50)));
        assert!(
            is_black(rgb.get_pixel(450, 450)),
            "pixel beyond the scaled patch must stay black"
        );
        // The UNSCALED (buggy) location is off the 500px proxy canvas entirely,
        // so there is nothing to check there — the whole point of the bug.
    }

    #[test]
    fn cropped_patch_unscaled_base_is_unchanged() {
        // proxy_scale == 1.0: the base IS the original, so the offset/bitmaps are
        // used verbatim (export / hydrate / load-from-original parity).
        let base = black_base(1000, 1000);
        let adj = cropped_red_patch(600, 600, 200, 200);
        let out = composite_patches_cow(Cow::Borrowed(&base), base.dimensions(), "", &adj)
            .unwrap()
            .into_owned();
        let rgb = out.to_rgb32f();
        assert!(
            is_red(rgb.get_pixel(700, 700)),
            "at scale 1.0 the patch must sit at its original coords"
        );
        assert!(is_black(rgb.get_pixel(300, 300)));
    }
}
