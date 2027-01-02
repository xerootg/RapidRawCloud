//! §4.4 smart-preview ("proxy edit mode") editor load, moved out of
//! upstream's `decode/image_loader.rs` so that file carries only the
//! `proxy_handle` branch in `load_image` (docs/UPSTREAM_TOUCHES.md).
//! Always compiled: with `sync` off `sync::hooks::proxy_handle` is always
//! `None`, so this is never reached.

use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use image::{DynamicImage, GenericImageView};

use crate::app::settings::AppSettings;
use crate::app::state::AppState;
use crate::decode::image_loader::LoadImageResult;
use crate::library::file_ops::read_file_mapped;
use crate::metadata::sidecar::ImageMetadata;

fn proxy_max_long_edge() -> u32 {
    #[cfg(feature = "sync")]
    {
        rrcloud_core::proxy::PROXY_LONG_EDGE
    }
    #[cfg(not(feature = "sync"))]
    {
        2560
    }
}

/// Strict smart-preview DNG decoder: develops `bytes` exclusively through
/// `rawler` (`develop_raw_image`), skipping Apple RAW 9, sidecar EXIF writes
/// next to the cache file, and `load_base_image_from_bytes`'s embedded-JPEG
/// preview fallback (which could otherwise decode an unbounded embedded image
/// if LinearRaw strip decoding failed and report it as a normal proxy).
fn decode_proxy_dng_strict(
    bytes: &[u8],
    settings: &AppSettings,
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Result<DynamicImage, String> {
    let highlight_compression = settings.raw_highlight_compression.unwrap_or(2.5);
    let remove_hot_pixels = settings.remove_hot_pixels.unwrap_or(true);
    let developed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        crate::decode::raw_processing::develop_raw_image(
            bytes,
            false,
            highlight_compression,
            0.0,
            remove_hot_pixels,
            cancel_token,
        )
    }));
    let (image, _capture) = match developed {
        Ok(Ok(res)) => res,
        Ok(Err(e)) => return Err(e.to_string()),
        Err(_) => return Err("Panic while decoding smart preview".to_string()),
    };
    let (w, h) = image.dimensions();
    let max_edge = proxy_max_long_edge();
    if w == 0 || h == 0 || w.max(h) > max_edge {
        return Err(format!(
            "Decoded smart preview dimensions {w}x{h} exceed {max_edge}px limit"
        ));
    }
    Ok(image)
}

/// `rrcloud_core::proxy::proxy_scale` (§4.4: `proxy_long_edge /
/// orig_long_edge`, `1.0` for a zero original), reached through the engine
/// when it is linked.
fn proxy_scale(orig_long_edge: u32, proxy_long_edge: u32) -> f32 {
    #[cfg(feature = "sync")]
    {
        rrcloud_core::proxy::proxy_scale(orig_long_edge, proxy_long_edge)
    }
    #[cfg(not(feature = "sync"))]
    {
        if orig_long_edge == 0 {
            return 1.0;
        }
        proxy_long_edge as f32 / orig_long_edge as f32
    }
}

/// §4.4 `proxy_scale` for a decoded smart preview: the ratio of the DECODED
/// proxy's long edge to the journaled original's long edge.
///
/// The scale must come from the pixels the render paths actually get, not
/// from the nominal `min(orig_long_edge, PROXY_LONG_EDGE)`: §4.3 lets a
/// generator build a smaller preview (`ProxyParams::long_edge`), and
/// `validate_proxy_dng` accepts any long edge up to `PROXY_LONG_EDGE`. With
/// the nominal value, a valid 1280px preview of a 6000px original registered
/// `2560 / 6000` while the base was `1280 / 6000` of the original, so every
/// original-pixel-space crop, mask and AI patch landed at twice its
/// coordinates. The long edge is orientation-independent, so a decode that
/// applies the orientation tag gives the same answer.
pub fn decoded_proxy_scale(journal_dims: (u32, u32), proxy_decoded_dims: (u32, u32)) -> f32 {
    proxy_scale(
        journal_dims.0.max(journal_dims.1),
        proxy_decoded_dims.0.max(proxy_decoded_dims.1),
    )
}

/// §4.4 (w,h) provenance invariant: proxy-mode load reports the **original**
/// (journal) dimensions, never the decoded proxy's reduced size. The reduced
/// size feeds only `proxy_scale` ([`decoded_proxy_scale`]). A pure helper so the invariant is directly
/// unit-testable — "journal dims == proxy-mode reported dims" — and so the
/// loader branch cannot drift from it.
pub fn proxy_reported_dimensions(
    journal_dims: (u32, u32),
    _proxy_decoded_dims: (u32, u32),
) -> (u32, u32) {
    journal_dims
}

/// Outcome of a failed [`load_image_from_proxy`] attempt, distinguishing
/// superseded cancellations, transient file-read errors (retryable), and
/// confirmed invalid smart-preview payloads (throttled via `.noproxy`).
#[derive(Debug)]
pub enum ProxyLoadError {
    Cancelled,
    ReadIo(String),
    InvalidData(String),
}

impl std::fmt::Display for ProxyLoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => f.write_str("Load cancelled"),
            Self::ReadIo(msg) | Self::InvalidData(msg) => f.write_str(msg),
        }
    }
}

fn read_proxy_bytes(
    open_file: Option<&std::fs::File>,
    dng_path: &std::path::Path,
) -> Result<Vec<u8>, String> {
    if let Some(file) = open_file {
        if let Ok(mmap) = unsafe { memmap2::Mmap::map(file) } {
            return Ok(mmap.to_vec());
        }
        if let Ok(mut dup) = file.try_clone() {
            use std::io::{Read, Seek, SeekFrom};
            let mut buf = Vec::new();
            if dup.seek(SeekFrom::Start(0)).is_ok() && dup.read_to_end(&mut buf).is_ok() {
                return Ok(buf);
            }
        }
    }
    match read_file_mapped(dng_path) {
        Ok(mmap) => Ok(mmap.to_vec()),
        Err(_) => fs::read(dng_path)
            .map_err(|e| format!("Failed to read smart preview {}: {}", dng_path.display(), e)),
    }
}

/// §4.4 proxy edit mode load. Decodes the smart preview DNG strictly through
/// [`decode_proxy_dng_strict`], registers `(orig_dims, proxy_scale)` on the
/// decoded `Arc` via [`crate::sync::hooks::register_proxy_base`] — the scale
/// measured from the decoded pixels by [`decoded_proxy_scale`], never the
/// handle's nominal `proxy_long_edge` — sets `original_image`, and returns a
/// [`LoadImageResult`] reporting the ORIGINAL (journal) dimensions via
/// [`proxy_reported_dimensions`].
#[allow(clippy::needless_pass_by_value)]
pub async fn load_image_from_proxy(
    path: String,
    handle: crate::sync::hooks::ProxyHandle,
    metadata: ImageMetadata,
    settings: AppSettings,
    state: &AppState,
    session_id: Option<u64>,
    my_generation: usize,
) -> Result<LoadImageResult, ProxyLoadError> {
    let generation_tracker = state.load_image_generation.clone();
    let cancel_token = Some((generation_tracker.clone(), my_generation));

    let orig_color_nr = settings.raw_preprocessing_color_nr.unwrap_or(0.5);
    let mut decode_settings = settings.clone();
    decode_settings.raw_preprocessing_color_nr = Some(0.0);
    let journal_dims = (handle.orig_width, handle.orig_height);

    let dng_path = handle.dng_path.clone();
    let dng_path_str = dng_path.to_string_lossy().to_string();
    let read_lease = handle.clone();

    let decoded = tokio::task::spawn_blocking(
        move || -> Result<(DynamicImage, f32, HashMap<String, String>, crate::decode::as_shot::AsShot), ProxyLoadError> {
            let keep_handle = read_lease;
            if generation_tracker.load(Ordering::SeqCst) != my_generation {
                return Err(ProxyLoadError::Cancelled);
            }
            let bytes = read_proxy_bytes(keep_handle._open_file.as_deref(), dng_path.as_path())
                .map_err(ProxyLoadError::ReadIo)?;
            drop(keep_handle);
            if generation_tracker.load(Ordering::SeqCst) != my_generation {
                return Err(ProxyLoadError::Cancelled);
            }
            #[cfg(feature = "sync")]
            {
                rrcloud_core::proxy::validate_proxy_dng(&bytes).map_err(|e| {
                    ProxyLoadError::InvalidData(format!(
                        "Invalid smart preview {}: {e}",
                        dng_path.display()
                    ))
                })?;
                if rrcloud_core::proxy::read_as_shot_exposure(&bytes).is_none() {
                    return Err(ProxyLoadError::InvalidData(format!(
                        "Smart preview {} lacks an as-shot exposure record",
                        dng_path.display()
                    )));
                }
            }
            let img = decode_proxy_dng_strict(&bytes, &decode_settings, cancel_token.clone())
                .map_err(|e| {
                    if e == "Load cancelled" || e.contains("Load cancelled") {
                        ProxyLoadError::Cancelled
                    } else {
                        ProxyLoadError::InvalidData(e)
                    }
                })?;
            let proxy_scale = decoded_proxy_scale(journal_dims, img.dimensions());
            let color_nr_amount = orig_color_nr.clamp(0.0, 1.0) * proxy_scale;
            let img = crate::decode::develop::enhance(img, color_nr_amount);
            let exif = crate::metadata::sidecar::read_exif_data(&dng_path_str, &bytes);
            let as_shot = crate::sync::hooks::proxy_as_shot(&bytes)
                .unwrap_or_else(crate::decode::as_shot::AsShot::reference);
            Ok((img, proxy_scale, exif, as_shot))
        },
    )
    .await
    .map_err(|e| ProxyLoadError::ReadIo(e.to_string()))??;

    let (proxy_img, proxy_scale, exif_data, as_shot) = decoded;

    if state.load_image_generation.load(Ordering::SeqCst) != my_generation {
        return Err(ProxyLoadError::Cancelled);
    }

    let (reported_width, reported_height) =
        proxy_reported_dimensions(journal_dims, proxy_img.dimensions());

    let image = Arc::new(proxy_img);
    crate::sync::hooks::register_proxy_base(&image, journal_dims, proxy_scale);

    crate::sync::hooks::publish_loaded_image(
        state,
        session_id,
        my_generation,
        crate::app::state::LoadedImage {
            path,
            image,
            is_raw: true,
            as_shot,
            has_gain_map: false,
            source_time: None,
            footage: false,
            lens_source: None,
        },
    )
    .map_err(|_| ProxyLoadError::Cancelled)?;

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

#[cfg(test)]
mod tests {
    use super::{decode_proxy_dng_strict, decoded_proxy_scale, proxy_reported_dimensions};
    use crate::app::settings::AppSettings;

    /// The registered scale follows the decoded proxy, so a valid preview
    /// smaller than the nominal 2560px long edge still maps original-space
    /// geometry onto its own pixels (PR 68 review).
    #[test]
    fn scale_is_measured_from_the_decoded_proxy_not_the_nominal_long_edge() {
        // Nominal case: unchanged.
        assert_eq!(
            decoded_proxy_scale((6000, 4000), (2560, 1707)),
            2560.0 / 6000.0
        );
        // A smaller `ProxyParams::long_edge`: half the nominal scale.
        assert_eq!(
            decoded_proxy_scale((6000, 4000), (1280, 853)),
            1280.0 / 6000.0
        );
        // Orientation applied by the decode does not change the long edge.
        assert_eq!(
            decoded_proxy_scale((4000, 6000), (853, 1280)),
            1280.0 / 6000.0
        );
        assert_eq!(
            decoded_proxy_scale((6000, 4000), (853, 1280)),
            1280.0 / 6000.0
        );
        // An original no larger than the proxy is edited at full scale.
        assert_eq!(decoded_proxy_scale((1600, 1200), (1600, 1200)), 1.0);
        // Unknown original dimensions never divide by zero.
        assert_eq!(decoded_proxy_scale((0, 0), (1280, 853)), 1.0);
        // The reported dimensions stay the journaled original's.
        assert_eq!(
            proxy_reported_dimensions((6000, 4000), (1280, 853)),
            (6000, 4000)
        );
    }

    #[cfg(feature = "sync")]
    #[test]
    fn strict_proxy_decoder_decodes_valid_proxy_and_refuses_corrupt_strips_without_fallback() {
        let valid = rrcloud_core::proxy::synthetic_proxy_dng_with_dims(
            32,
            24,
            &rrcloud_core::as_shot::AsShotExposure {
                scene_referred: true,
                dng_baseline: None,
                highlight_preservation: 0.5,
            },
        );
        let decoded = decode_proxy_dng_strict(&valid, &AppSettings::default(), None)
            .expect("valid synthetic proxy decodes cleanly");
        assert_eq!((decoded.width(), decoded.height()), (32, 24));

        // Truncate the strip payload so rawler fails after header parsing; the
        // strict decoder must fail cleanly rather than falling back to any
        // embedded JPEG preview.
        let truncated = &valid[..valid.len() / 2];
        assert!(decode_proxy_dng_strict(truncated, &AppSettings::default(), None).is_err());
    }

    #[test]
    fn read_proxy_bytes_succeeds_from_open_file_after_path_is_unlinked() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("smart_preview.dng");
        let payload = b"synthetic-proxy-inode-payload";
        std::fs::write(&path, payload).unwrap();
        let open = std::fs::File::open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(!path.exists());

        let read = super::read_proxy_bytes(Some(&open), &path)
            .expect("open file handle keeps unlinked smart preview readable");
        assert_eq!(read, payload);
    }
}
