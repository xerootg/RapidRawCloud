use serde_json::json;
use std::collections::HashSet;
use std::path::Path;
use std::sync::{LazyLock, Mutex};
use tauri::{AppHandle, Emitter};
use tokio::sync::Semaphore;

use super::{is_placeholder, registry, session};

const SMALL: u32 = 480;
const MEDIUM: u32 = 1280;
const MAX_DOWNLOADS: usize = 6;

pub fn placeholder_thumbnail(
    app_handle: &AppHandle,
    path_str: &str,
    thumb_cache_dir: &Path,
) -> Option<Option<(String, String, Option<u64>)>> {
    let (source, _) = crate::library::sidecars::parse_virtual_path(path_str);
    if !is_placeholder(&source) {
        return None;
    }
    let asset_id = registry::get(&source)?.listed_asset_id;
    let small = thumb_cache_dir.join(format!("immich_{asset_id}_small.jpg"));
    let medium = thumb_cache_dir.join(format!("immich_{asset_id}_medium.jpg"));
    let as_strings = |small: &Path, medium: &Path| {
        (
            small.to_string_lossy().into_owned(),
            medium.to_string_lossy().into_owned(),
        )
    };
    if small.exists() && medium.exists() {
        let (hit, generation) = crate::sync::hooks::note_thumbnail_cache_hit(&source, &medium);
        if hit {
            crate::app::storage::mark_used(&small);
            crate::app::storage::mark_used(&medium);
            let (small_str, medium_str) = as_strings(&small, &medium);
            return Some(Some((small_str, medium_str, generation)));
        }
    }

    static IN_FLIGHT: LazyLock<Mutex<HashSet<String>>> =
        LazyLock::new(|| Mutex::new(HashSet::new()));
    if !IN_FLIGHT.lock().unwrap().insert(asset_id.clone()) {
        return Some(None);
    }

    let app_handle = app_handle.clone();
    let path_str = path_str.to_string();
    tauri::async_runtime::spawn(async move {
        let result = fetch(&app_handle, &asset_id, &small, &medium).await;
        IN_FLIGHT.lock().unwrap().remove(&asset_id);
        match result {
            Ok(preview_generation) => {
                let (small, medium) = as_strings(&small, &medium);
                let settings =
                    crate::app::settings::load_settings(app_handle.clone()).unwrap_or_default();
                let (rating, is_edited) =
                    crate::library::listing::rating_and_edited(&path_str, &settings);
                let _ = app_handle.emit(
                    "thumbnail-generated",
                    json!({
                        "path": path_str,
                        "thumbnailPath": small,
                        "previewPath": medium,
                        "previewGeneration": preview_generation,
                        "rating": rating,
                        "is_edited": is_edited,
                    }),
                );
            }
            Err(e) => log::warn!("Immich thumbnail for {asset_id} failed: {e}"),
        }
    });
    Some(None)
}

async fn fetch(
    app_handle: &AppHandle,
    asset_id: &str,
    small: &Path,
    medium: &Path,
) -> Result<Option<u64>, String> {
    static DOWNLOADS: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(MAX_DOWNLOADS));
    let _permit = DOWNLOADS.acquire().await.map_err(|e| e.to_string())?;
    let session = session(app_handle)?;
    let bytes = session.client.thumbnail(asset_id, "preview").await?;
    let small = small.to_path_buf();
    let medium = medium.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let image = image::load_from_memory(&bytes).map_err(|e| e.to_string())?;
        let mut preview_generation = None;
        for (target, size, is_medium) in [(&small, SMALL, false), (&medium, MEDIUM, true)] {
            let resized = if image.width().max(image.height()) > size {
                image.thumbnail(size, size)
            } else {
                image.clone()
            };
            let mut encoded = Vec::new();
            image::codecs::jpeg::JpegEncoder::new_with_quality(&mut encoded, 85)
                .encode_image(&resized.to_rgb8())
                .map_err(|e| e.to_string())?;
            if is_medium {
                preview_generation =
                    crate::sync::hooks::write_local_medium_thumbnail(target, &encoded)
                        .map_err(|e| e.to_string())?;
            } else {
                crate::library::file_ops::write_file_atomic(target, &encoded)
                    .map_err(|e| e.to_string())?;
            }
            crate::app::storage::record_thumbnail_write(encoded.len() as u64);
        }
        Ok::<Option<u64>, String>(preview_generation)
    })
    .await
    .map_err(|e| e.to_string())?
}
