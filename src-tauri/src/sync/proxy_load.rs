//! §4.4 smart-preview ("proxy edit mode") editor load, moved out of
//! upstream's `decode/image_loader.rs` so that file carries only the
//! `proxy_handle` branch in `load_image` (docs/UPSTREAM_TOUCHES.md).
//! Always compiled: with `sync` off `sync::hooks::proxy_handle` is always
//! `None`, so this is never reached.

use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use image::{DynamicImage, GenericImageView};

use crate::app::settings::AppSettings;
use crate::app::state::AppState;
use crate::decode::image_loader::{LoadImageResult, load_base_image_from_bytes};
use crate::library::file_ops::read_file_mapped;
use crate::metadata::sidecar::ImageMetadata;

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

/// §4.4 proxy edit mode load. Decodes the smart preview DNG through
/// [`crate::decode::image_loader::load_base_image_from_bytes`] (hitting the LinearRaw branch with the
/// §4.1 clamp fix), registers `(orig_dims, proxy_scale)` on the decoded `Arc`
/// via [`crate::sync::hooks::register_proxy_base`] — the scale measured from
/// the decoded pixels by [`decoded_proxy_scale`], never the handle's nominal
/// `proxy_long_edge` — sets
/// `original_image`, and returns a [`LoadImageResult`] reporting the ORIGINAL
/// (journal) dimensions via [`proxy_reported_dimensions`].
///
/// Reached when `SyncManager::proxy_handle` returns a handle — i.e. the original
/// is an evicted stub with a present `.pxy.dng` proxy and journaled `(w,h)`.
/// Otherwise `load_image` falls through to the §3.5 hydrate path. The stored
/// `proxy_scale` (§4.4) is consumed by the render paths
/// (`generate_transformed_preview` / `generate_thumbnail_data`) so
/// original-pixel-space mask/crop geometry maps onto the proxy base.
#[allow(clippy::needless_pass_by_value)]
pub async fn load_image_from_proxy(
    path: String,
    handle: crate::sync::hooks::ProxyHandle,
    metadata: ImageMetadata,
    settings: AppSettings,
    state: &AppState,
    session_id: Option<u64>,
    my_generation: usize,
) -> Result<LoadImageResult, String> {
    let generation_tracker = state.load_image_generation.clone();
    let cancel_token = Some((generation_tracker.clone(), my_generation));

    // §4.1/§4.4: disable the loader's own color-NR so we can re-apply it
    // scaled by `proxy_scale` (E2) rather than at the full-resolution amount.
    // (The `linear_raw_mode` pin this path used to carry went with upstream's
    // setting in the 2026-11-30 merge: LinearRaw data now develops one way.
    // Upstream's capture sharpening is keyed on the original's develop dims,
    // so it skips a proxy base on its own.)
    let orig_color_nr = settings.raw_preprocessing_color_nr.unwrap_or(0.5);
    let mut decode_settings = settings.clone();
    decode_settings.raw_preprocessing_color_nr = Some(0.0);
    let journal_dims = (handle.orig_width, handle.orig_height);

    let dng_path = handle.dng_path.clone();
    let dng_path_str = dng_path.to_string_lossy().to_string();

    let decoded = tokio::task::spawn_blocking(
        move || -> Result<(DynamicImage, f32, HashMap<String, String>, crate::decode::as_shot::AsShot), String> {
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
            #[cfg(feature = "sync")]
            rrcloud_core::proxy::validate_proxy_dng(&bytes)
                .map_err(|e| format!("Invalid smart preview {}: {e}", dng_path.display()))?;
            let img = load_base_image_from_bytes(
                &bytes,
                &dng_path_str,
                false,
                &decode_settings,
                cancel_token.clone(),
            )
            .map_err(|e| e.to_string())?;
            // §4.4: proxy_scale = proxy_long_edge / orig_long_edge, with the
            // proxy long edge read off the decoded base. Both share the
            // §4.2-step-3 develop provenance, so this cannot misplace masks.
            let proxy_scale = decoded_proxy_scale(journal_dims, img.dimensions());
            // E2: the full-resolution enhance amount, scaled to the proxy
            // resolution by the same measured scale the geometry uses.
            let color_nr_amount = orig_color_nr.clamp(0.0, 1.0) * proxy_scale;
            let img = crate::decode::develop::enhance(img, color_nr_amount);
            let exif = crate::metadata::sidecar::read_exif_data(&dng_path_str, &bytes);
            // As-shot white balance and exposure are properties of the
            // ORIGINAL raw; the proxy stands in for both (WB from the
            // original's AsShotNeutral + matrices, exposure — incl. maker-note
            // highlight preservation — from its as-shot record).
            let as_shot = crate::sync::hooks::proxy_as_shot(&bytes)
                .unwrap_or_else(crate::decode::as_shot::AsShot::reference);
            Ok((img, proxy_scale, exif, as_shot))
        },
    )
    .await
    .map_err(|e| e.to_string())??;

    let (proxy_img, proxy_scale, exif_data, as_shot) = decoded;

    if state.load_image_generation.load(Ordering::SeqCst) != my_generation {
        return Err("Load cancelled".to_string());
    }

    // §4.4 (w,h) provenance: report the ORIGINAL (journal) dimensions, never
    // the decoded proxy's reduced size — the latter only feeds `proxy_scale`.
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
            // A smart preview carries no gain map and is never footage; the lens
            // profile is looked up by the original's path.
            has_gain_map: false,
            source_time: None,
            footage: false,
            lens_source: None,
        },
    )?;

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
    use super::{decoded_proxy_scale, proxy_reported_dimensions};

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
}
