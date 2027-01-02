//! Always-compiled hook shims (ARCHITECTURE.md §7 "single hook style").
//!
//! Every function here has an unconditional public signature and two
//! bodies: a real one under `cfg(feature = "sync")` and a no-op under
//! `cfg(not(feature = "sync"))`. The upstream call sites call these
//! unconditionally — never `#[cfg]`-gated — so `--no-default-features`
//! yields a build that is functionally identical to upstream while the
//! default build drives the engine.

use std::path::{Path, PathBuf};

use crate::metadata::sidecar::ImageMetadata;
use crate::sync::WriteOrigin;

/// A sidecar was atomically written and its semantic hash changed
/// (ARCHITECTURE.md §3.4 step 5). Enqueues the §3.7 debounced upload.
/// No-op when the semantic hash is unchanged (the churn gate lives in the
/// [`crate::metadata::sidecar::save_sidecar`] chokepoint, which only calls
/// this when the hash actually moved).
pub fn notify_sidecar_saved(sidecar_path: &Path, meta: &ImageMetadata, origin: WriteOrigin) {
    #[cfg(feature = "sync")]
    {
        imp::notify_sidecar_saved(sidecar_path, meta, origin);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (sidecar_path, meta, origin);
    }
}

/// Wraps upstream's one low-level sidecar write (`exif_processing::
/// write_sidecar_json`, which every `update_sidecar` / auto-heal / EXIF-cache
/// write funnels through) with the §2.5 churn gate: `write` performs
/// upstream's atomic temp+rename of `bytes`; when the semantic hash of the
/// document moved, the engine is notified (§3.4 step 5). An EXIF-cache or
/// auto-heal rewrite with an unchanged semantic hash never enqueues an upload.
/// With sync off this is exactly `write(bytes)`.
pub fn write_sidecar_bytes(
    sidecar_path: &Path,
    bytes: &[u8],
    write: impl FnOnce(&[u8]) -> std::io::Result<()>,
) -> std::io::Result<()> {
    #[cfg(feature = "sync")]
    {
        imp::write_sidecar_bytes(sidecar_path, bytes, write)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = sidecar_path;
        write(bytes)
    }
}

/// Upstream's sidecar reader just quarantined an unparseable (or 0-byte)
/// sidecar and is about to continue from defaults (§3.4 step 2). When sync
/// is configured that defaults-based document would out-version the real edit
/// on every device (the A4 trap), so this returns an error that aborts the
/// read-modify-write and surfaces `sync-error`; the next cycle's drift repair
/// pulls the real head back down. With sync off/unconfigured it returns
/// `Ok(())` and upstream's proceed-from-defaults behavior stands.
pub fn corrupt_sidecar_quarantined(sidecar_path: &Path) -> std::io::Result<()> {
    #[cfg(feature = "sync")]
    {
        imp::corrupt_sidecar_quarantined(sidecar_path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = sidecar_path;
        Ok(())
    }
}

/// Whether upstream's "a primary sidecar back at defaults is deleted" tidy-up
/// must be skipped. Under a configured sync a reset is an edit like any other:
/// deleting the file would leave the engine nothing to hash and upload, so
/// other devices would keep the stale edit. The default document is written
/// instead. `false` (upstream behavior) when sync is off or unconfigured.
pub fn keep_default_sidecar() -> bool {
    #[cfg(feature = "sync")]
    {
        imp::sync_configured()
    }
    #[cfg(not(feature = "sync"))]
    {
        false
    }
}

/// A new original (import / derived output / duplicate / copy) landed and
/// should be enqueued for upload (§3.4 "new-original hooks").
pub fn notify_new_original(path: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::notify_new_original(path);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
    }
}

/// `import_files` finished its batch, `imported` of which landed (§3.3).
/// On Android, kicks a prompt `SyncCycleWorker` run so the just-imported
/// originals upload soon instead of waiting for the periodic ~1h worker: the
/// per-file [`notify_new_original`] calls already marked them dirty and lit
/// the pending-upload badge, but only WorkManager pushes the bytes while the
/// app may be backgrounded. Desktop drives its cycle foreground
/// (`sync_run_cycle`), so this is a no-op there, and everywhere with `sync`
/// off. Best-effort: a failure is logged, never surfaced to the import.
pub fn imports_finished(imported: usize) {
    #[cfg(all(feature = "sync", target_os = "android"))]
    if imported > 0
        && let Err(e) = crate::sync::android_jni::android_enqueue_expedited_sync()
    {
        log::warn!("import: failed to enqueue expedited sync: {e}");
    }
    let _ = imported;
}

/// Android startup hook at the top of upstream's `initialize_android` JNI
/// closure. With `sync` on, runs the fork's process-wide `ndk_context` /
/// ClassLoader / rustls init ([`crate::sync::android_jni::platform_init`],
/// shared guards with the same-process WorkManager bridge) and returns
/// `true` so upstream's own init is skipped; with `sync` off returns `false`
/// and upstream's init runs unchanged.
#[cfg(target_os = "android")]
pub fn android_platform_init(
    env: &mut jni::JNIEnv<'_>,
    context: &jni::objects::JObject<'_>,
) -> bool {
    #[cfg(feature = "sync")]
    {
        crate::sync::android_jni::platform_init(env, context);
        true
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (env, context);
        false
    }
}

/// The local `albums.json` was saved (§2.9): relativize its in-root image
/// paths to `rr://` and sync it as the `.rrcloud/v1/meta/albums.json`
/// whole-document meta object. No-op when sync is off, so `--no-default-
/// features` keeps album save as plain local JSON (no `rr://` rewrite, no
/// engine call), functionally identical to upstream.
pub fn notify_albums_saved(albums_json_path: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::notify_meta_saved(crate::sync::MetaKind::Albums, albums_json_path);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = albums_json_path;
    }
}

/// The local `presets.json` was saved (§2.9): relativize its `lutPath`
/// references and sync it as the `.rrcloud/v1/meta/presets.json` whole-
/// document meta object. No-op when sync is off (parity with upstream,
/// same contract as [`notify_albums_saved`]).
pub fn notify_presets_saved(presets_json_path: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::notify_meta_saved(crate::sync::MetaKind::Presets, presets_json_path);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = presets_json_path;
    }
}

/// An item was deleted locally → soft delete + tombstone (§2.7). Deferred:
/// the real body currently only logs (no durable tombstone yet) and has no
/// upstream call site.
pub fn notify_deleted(path: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::notify_deleted(path);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
    }
}

/// An item was moved/renamed → remote move (§2.7). Deferred: the real body
/// currently only logs (no durable move recorded yet) and has no upstream
/// call site.
pub fn notify_moved(from: &Path, to: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::notify_moved(from, to);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (from, to);
    }
}

/// Whether `path` is a cloud stub (0-byte placeholder for a not-yet-
/// hydrated original). Backs `file_management::is_cloud_placeholder`
/// (§3.5). Always `false` when sync is off.
pub fn is_stub(path: &Path) -> bool {
    #[cfg(feature = "sync")]
    {
        imp::is_stub(path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
        false
    }
}

/// Whether `path` is a 0-byte file while sync is configured: the on-disk
/// shape of a placeholder even when the in-memory stub mirror does not list
/// it (a reseed between the journal apply and the §3.5 policy pass, issue
/// #37). Readers treat it like a stub and hydrate through `ensure_local`,
/// which consults the durable record, instead of decoding an empty file.
/// Always `false` when sync is off or unconfigured.
pub fn is_empty_placeholder(path: &Path) -> bool {
    #[cfg(feature = "sync")]
    {
        imp::is_empty_placeholder(path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
        false
    }
}

/// A locally present smart preview for a sync stub (ARCHITECTURE.md §4.4).
/// Carries the proxy DNG path and the **original** (journal) dimensions the
/// proxy-mode load must report, plus the proxy's own long edge so the loader
/// can compute `proxy_scale`, and an optional RAII read lease keeping preview
/// store eviction from unlinking `dng_path` before the decoder reads it.
/// Always compiled so the loader branch is unconditional; `proxy_handle`
/// returns `None` when sync is off or no proxy is present, leaving the
/// upstream hydrate/decode path untouched.
#[derive(Clone, Debug)]
pub struct ProxyHandle {
    /// Path to the local `.pxy.dng` smart preview.
    pub dng_path: PathBuf,
    /// Original displayed width from the journal/manifest (§2.2 provenance).
    pub orig_width: u32,
    /// Original displayed height from the journal/manifest.
    pub orig_height: u32,
    /// The proxy DNG's long edge (`<= 2560`), for `proxy_scale`.
    pub proxy_long_edge: u32,
    /// Optional RAII read lease protecting `dng_path` against concurrent
    /// preview-store eviction while the editor opens and reads the file.
    pub(crate) _read_lease: Option<std::sync::Arc<dyn std::any::Any + Send + Sync>>,
    /// Open file handle acquired while the engine + read lease were held, so
    /// the decoder can still read the validated proxy bytes even if an Android
    /// background handoff unlinks `dng_path` before decoding begins.
    pub(crate) _open_file: Option<std::sync::Arc<std::fs::File>>,
}

impl PartialEq for ProxyHandle {
    fn eq(&self, other: &Self) -> bool {
        self.dng_path == other.dng_path
            && self.orig_width == other.orig_width
            && self.orig_height == other.orig_height
            && self.proxy_long_edge == other.proxy_long_edge
    }
}

/// Returns a [`ProxyHandle`] when `path` is a sync stub whose smart preview
/// is present locally (§4.4). `None` when sync is off, `path` is not a stub,
/// or no proxy has been downloaded — in which case the loader falls through
/// to the normal hydrate-then-decode path.
pub fn proxy_handle(path: &Path) -> Option<ProxyHandle> {
    #[cfg(feature = "sync")]
    {
        imp::proxy_handle(path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
        None
    }
}

/// Resolves the smart-preview [`ProxyHandle`] to open `path` with in the
/// editor (§4.3 / §4.4):
/// - For a cloud stub: uses the local `.pxy.dng` if cached, otherwise fetches
///   `.rrcloud/v1/previews/<content_id>.pxy.dng` from S3 on demand off the
///   async executor (`spawn_blocking`) so opening a synced photo edits the
///   2560 px proxy instead of hydrating the full RAW.
/// - For a resident (`Hydrated`/`Synced`) RAW original: also prefers its local
///   or remote `.pxy.dng` when Low-RAM mode is active or when the full RAW's
///   GPU develop peak would exceed available system memory.
///
/// The lookup is tied to the `load_image` call that `load` identifies
/// (PR 68 review). Switching photos bumps `load_image_generation`, but the
/// loader only looks at it again once this lookup has returned. Without the
/// token every cache miss ran its S3 GET to the end, so stepping quickly
/// through uncached photos left one obsolete request per photo buffering and
/// validating up to 64 MiB (`MAX_STUB_PREVIEW_BYTES`) at once — on the
/// Low-RAM devices the smart preview exists to protect. With it:
/// - a superseded lookup stops the request in flight
///   (`rrcloud_core::transfer::fetch_stub_preview_cancellable`) and installs
///   nothing;
/// - at most `EDITOR_PREVIEW_FETCH_PERMITS` editor preview GETs run at a
///   time, and a lookup that is superseded while it waits for a permit gives
///   up without sending a request.
///
/// The token is required, and it must carry the generation the load was
/// ADMITTED with (`begin_editor_load`), not the counter's value when the hook
/// is reached: the loader awaits other work between admission and this call,
/// and a load superseded in that gap would otherwise adopt its successor's
/// generation, pass for current, take one of the fetch permits and make the
/// photo actually on screen wait behind it.
///
/// A superseded lookup returns `None`; the loader's own generation check
/// right after the hook turns that into "Load cancelled". Always `None` with
/// `sync` off (upstream parity).
pub async fn editor_proxy_handle(path: &Path, load: EditorLoadToken) -> Option<ProxyHandle> {
    #[cfg(feature = "sync")]
    {
        let owned = path.to_path_buf();
        tokio::task::spawn_blocking(move || imp::editor_proxy_handle(&owned, Some(&load)))
            .await
            .ok()
            .flatten()
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (path, load);
        None
    }
}

/// One `load_image` call's claim on the editor: the shared
/// `AppState::load_image_generation` counter plus the generation the call was
/// admitted with (`begin_editor_load`). The load is superseded as soon as the
/// counter moves on — a newer `load_image`, a video open, or a Low-RAM leave.
/// Always compiled so the loader can build one with `sync` off.
#[derive(Clone, Debug)]
pub struct EditorLoadToken {
    generation: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    admitted: usize,
}

impl EditorLoadToken {
    /// A token for the load admitted as `admitted` on `generation`.
    pub fn new(
        generation: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        admitted: usize,
    ) -> Self {
        Self {
            generation,
            admitted,
        }
    }

    /// `true` once the editor has moved on from this load.
    pub fn is_superseded(&self) -> bool {
        self.generation.load(std::sync::atomic::Ordering::SeqCst) != self.admitted
    }
}

/// Admits a new `load_image` call, resets the editor and preloader for it, and
/// returns its `(generation, preload_guard)` pair. Stale or already-closed
/// editor session IDs are rejected before anything shared (including
/// `image_preloader`) is touched. With `sync` on, admission, editor reset, and
/// `image_preloader.begin_load` run together under the editor session lock
/// (`low_memory::begin_editor_load`), so an older invocation cannot clobber a
/// newer session's image, caches, or preloader tracking.
pub fn begin_editor_load<'a>(
    state: &'a crate::app::state::AppState,
    source_path_str: &str,
    session_id: Option<u64>,
) -> Result<(usize, crate::decode::image_preload::LoadGuard<'a>), String> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::begin_editor_load(state, source_path_str, session_id)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = session_id;
        Ok(reset_editor_for_load(state, source_path_str))
    }
}

/// Upstream's opening of `load_image`, moved here verbatim so the `sync` build
/// can run it under the editor session lock: claim the preloader's active load
/// guard for `source_path_str`, bump `load_image_generation` (cancels every
/// older load) and `image_load_epoch` (cancels every in-flight video frame
/// install), then drop the previous image, the per-source render caches and
/// the patch cache. Returns `(new_generation, preload_guard)`. If upstream adds
/// a reset step to `load_image`, it belongs in here.
pub(crate) fn reset_editor_for_load<'a>(
    state: &'a crate::app::state::AppState,
    source_path_str: &str,
) -> (usize, crate::decode::image_preload::LoadGuard<'a>) {
    use std::sync::atomic::Ordering;
    let preload_guard = state.image_preloader.begin_load(source_path_str);
    let generation = state.load_image_generation.fetch_add(1, Ordering::SeqCst) + 1;
    state.image_load_epoch.fetch_add(1, Ordering::SeqCst);
    *state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;
    crate::render::cache_utils::clear_source_caches(state);
    state
        .patch_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    (generation, preload_guard)
}

/// Scopes synchronous still decodes performed during `video_install_frame`'s
/// blocking `render_still` pass to `load_epoch` (`AppState::image_load_epoch`),
/// so closing the video project or switching sessions cancels any nested
/// `get_or_decode_pristine(..., None)` call and prevents it from refilling
/// `decoded_image_cache` after Low-RAM teardown.
#[cfg(feature = "sync")]
pub fn video_frame_decode_scope(
    app: &tauri::AppHandle,
    load_epoch: usize,
) -> crate::sync::low_memory::VideoFrameDecodeScope {
    crate::sync::low_memory::video_frame_decode_scope(app, load_epoch)
}

#[cfg(not(feature = "sync"))]
pub fn video_frame_decode_scope(app: &tauri::AppHandle, load_epoch: usize) {
    let _ = (app, load_epoch);
}

/// Resolves the effective decode cancellation token for `get_or_decode_pristine`:
/// keeps an explicit caller `cancel_token` (`load_image`), or falls back to an
/// active [`video_frame_decode_scope`] epoch token when `sync` is on.
pub fn effective_decode_cancel_token(
    state: &crate::app::state::AppState,
    cancel_token: Option<(std::sync::Arc<std::sync::atomic::AtomicUsize>, usize)>,
) -> Option<(std::sync::Arc<std::sync::atomic::AtomicUsize>, usize)> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::effective_decode_cancel_token(state, cancel_token)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = state;
        cancel_token
    }
}

/// Admits a `video_seek` / `video_install_frame` call for the editor session
/// that owns it and returns the `image_load_epoch` token its frame install
/// must still match. With `sync` on the session is checked under the editor
/// session lock (`low_memory::begin_video_frame`), so a call for a session a
/// Low-RAM leave already closed fails here, before it decodes anything. With
/// `sync` off this is upstream's `current_load_epoch`.
pub fn begin_video_frame(app: &tauri::AppHandle, session_id: Option<u64>) -> Result<usize, String> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::begin_video_frame(app, session_id)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = session_id;
        Ok(crate::video::commands::current_load_epoch(app))
    }
}

/// Installs a decoded video frame as the editor image from the preview
/// worker. With `sync` on, upstream's epoch check and the publication run
/// under the editor session lock (`low_memory::install_video_frame`), the same
/// lock a Low-RAM teardown invalidates the epoch under, so a frame that
/// finishes decoding after the project was closed is dropped instead of being
/// left resident in the Library. With `sync` off this is upstream's
/// `video::install_frame`.
pub fn install_video_frame(
    state: &crate::app::state::AppState,
    frame: crate::app::state::LoadedImage,
    load_epoch: usize,
) -> bool {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::install_video_frame(state, frame, load_epoch)
    }
    #[cfg(not(feature = "sync"))]
    {
        crate::video::install_frame(state, frame, load_epoch)
    }
}

/// Publishes `loaded` into `state.original_image` under the editor session
/// lock so an unawaited Low-RAM `leave_editor` and an in-flight `load_image`
/// cannot race.
pub fn publish_loaded_image(
    state: &crate::app::state::AppState,
    session_id: Option<u64>,
    my_generation: usize,
    loaded: crate::app::state::LoadedImage,
) -> Result<(), String> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::publish_loaded_image(state, session_id, my_generation, loaded)
    }
    #[cfg(not(feature = "sync"))]
    {
        use std::sync::atomic::Ordering;
        let _ = session_id;
        if state.load_image_generation.load(Ordering::SeqCst) != my_generation {
            return Err("Load cancelled".to_string());
        }
        *state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(loaded);
        Ok(())
    }
}

/// Validates an incoming `apply_adjustments` request against the active editor
/// session and loaded image path under the editor session lock, returning the
/// `load_image_generation` captured atomically under that lock.
pub fn admit_editor_preview_job(
    state: &crate::app::state::AppState,
    expected_path: Option<&str>,
    session_id: Option<u64>,
) -> Result<usize, String> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::admit_editor_preview_job(state, expected_path, session_id)
    }
    #[cfg(not(feature = "sync"))]
    {
        use std::sync::atomic::Ordering;
        let _ = session_id;
        let loaded_guard = state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(loaded) = loaded_guard.as_ref() else {
            return Err("No original image loaded".to_string());
        };
        if expected_path.is_some_and(|p| p != loaded.path) {
            return Err("Superseded or worker failed".to_string());
        }
        Ok(state.load_image_generation.load(Ordering::SeqCst))
    }
}

/// Atomically snapshots `(original_image, load_image_generation)` under the
/// editor session lock for `generate_uncropped_preview` while checking that
/// `session_id` owns the published image and `expected_path` matches.
pub fn snapshot_editor_image(
    state: &crate::app::state::AppState,
    expected_path: Option<&str>,
    session_id: Option<u64>,
) -> Result<(crate::app::state::LoadedImage, usize), String> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::snapshot_editor_image(state, expected_path, session_id)
    }
    #[cfg(not(feature = "sync"))]
    {
        use std::sync::atomic::Ordering;
        let _ = session_id;
        let loaded = state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| "No original image loaded".to_string())?;
        if expected_path.is_some_and(|p| p != loaded.path) {
            return Err("Load cancelled".to_string());
        }
        let generation = state.load_image_generation.load(Ordering::SeqCst);
        Ok((loaded, generation))
    }
}

/// Atomically snapshots `(original_image, load_image_generation)` for a queued
/// preview worker job under the editor session lock.
pub fn snapshot_preview_job_image(
    state: &crate::app::state::AppState,
    expected_generation: Option<usize>,
    expected_path: Option<&str>,
    expected_session_id: Option<u64>,
) -> Result<(crate::app::state::LoadedImage, usize), String> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::snapshot_preview_job_image(
            state,
            expected_generation,
            expected_path,
            expected_session_id,
        )
    }
    #[cfg(not(feature = "sync"))]
    {
        use std::sync::atomic::Ordering;
        let _ = expected_session_id;
        let loaded_guard = state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let generation = state.load_image_generation.load(Ordering::SeqCst);
        if expected_generation.is_some_and(|g| g != generation) {
            return Err("Superseded or worker failed".to_string());
        }
        let loaded = loaded_guard
            .as_ref()
            .ok_or("No original image loaded")?
            .clone();
        drop(loaded_guard);
        if expected_path.is_some_and(|p| p != loaded.path) {
            return Err("Superseded or worker failed".to_string());
        }
        Ok((loaded, generation))
    }
}

/// Atomically snapshots `(original_image.path, load_image_generation)` under
/// the editor session lock for `pending_viewer_render`.
pub fn snapshot_loaded_path_and_generation(
    state: &crate::app::state::AppState,
) -> Option<(String, usize)> {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::snapshot_loaded_path_and_generation(state)
    }
    #[cfg(not(feature = "sync"))]
    {
        use std::sync::atomic::Ordering;
        let loaded_guard = state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let path = loaded_guard.as_ref().map(|loaded| loaded.path.clone())?;
        let generation = state.load_image_generation.load(Ordering::SeqCst);
        Some((path, generation))
    }
}

/// Returns `true` when an in-flight editor preview / uncropped render is still
/// allowed to publish for `(expected_generation, session_id)`.
pub fn can_publish_editor_render(
    state: &crate::app::state::AppState,
    expected_generation: Option<usize>,
    session_id: Option<u64>,
) -> bool {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::can_publish_editor_render(state, expected_generation, session_id)
    }
    #[cfg(not(feature = "sync"))]
    {
        use std::sync::atomic::Ordering;
        let _ = session_id;
        expected_generation.is_none_or(|g| state.load_image_generation.load(Ordering::SeqCst) == g)
    }
}

/// Removes an unusable cached `.pxy.dng` file so a failed proxy read/decode is
/// treated as a cache miss and falls back to the original load path.
pub fn invalidate_proxy_handle(handle: &ProxyHandle) {
    invalidate_proxy_handle_with(handle, false);
}

/// Removes an unusable cached `.pxy.dng` file and, when `confirmed_invalid` is
/// `true` (confirmed pixel/header decode failure, not a transient file-read
/// error), records its `.noproxy` negative-cache marker so editor opens and
/// background prefetch do not immediately re-download the broken preview.
pub fn invalidate_proxy_handle_with(handle: &ProxyHandle, confirmed_invalid: bool) {
    #[cfg(feature = "sync")]
    {
        let (_, reclaimed) = rrcloud_core::transfer::invalidate_cached_stub_preview_reclaimed(
            &handle.dng_path,
            handle._open_file.as_deref(),
            confirmed_invalid,
        );
        if reclaimed > 0
            && let Some(mgr) = super::global_manager()
        {
            mgr.note_cached_preview_removed(reclaimed);
        }
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (handle, confirmed_invalid);
    }
}

/// Re-applies the Low-RAM runtime profile after `AppSettings` is saved (and at
/// startup before background workers spawn). No-op when `sync` is off.
pub fn on_settings_saved(app: &tauri::AppHandle, settings: &crate::app::settings::AppSettings) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::apply_profile(app, settings);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (app, settings);
    }
}

/// Applies the Low-RAM WebKit cache model to the `"main"` webview window right
/// after `setup()` builds it (Wry creates a dedicated `WebContext` for the
/// window rather than sharing `WebContext::default()`). No-op when `sync` is off.
pub fn on_main_window_built(app: &tauri::AppHandle, settings: &crate::app::settings::AppSettings) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::apply_main_window_profile(app, settings);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (app, settings);
    }
}

/// Releases resident editor CPU/GPU buffers when leaving the editor for the
/// library under Low-RAM mode, guarded by `editor_session_id`. No-op otherwise
/// and when `sync` is off.
pub fn leave_editor(app: &tauri::AppHandle, editor_session_id: Option<u64>) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::release_editor_memory(app, editor_session_id);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (app, editor_session_id);
    }
}

/// Effective byte cap for `DecodedImageCache` (`default_bytes` unchanged when
/// Low-RAM mode or `sync` is off).
pub fn decoded_cache_budget_bytes(default_bytes: usize) -> usize {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::decoded_cache_budget_bytes(default_bytes)
    }
    #[cfg(not(feature = "sync"))]
    {
        default_bytes
    }
}

/// Hard-enforces the Low-RAM `DecodedImageCache` entry and byte limits after
/// upstream's `evict` pass, which never drops the newest or the `current`
/// entry (see `low_memory::enforce_decoded_cache_limits`). The one entry kept
/// regardless is the frame the editor itself holds, recognised by `image_ptr`
/// (the entry's `Arc::as_ptr`, `0` when compacted). Generic over the
/// entry type because upstream's `DecodedEntry` is private. No-op when
/// Low-RAM mode or `sync` is off.
pub fn enforce_decoded_cache_limits<T>(
    capacity: usize,
    default_budget_bytes: usize,
    items: &mut Vec<T>,
    byte_size: impl Fn(&T) -> usize,
    image_ptr: impl Fn(&T) -> usize,
) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::enforce_decoded_cache_limits(
            capacity,
            default_budget_bytes,
            items,
            byte_size,
            image_ptr,
        );
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (items, capacity, default_budget_bytes, byte_size, image_ptr);
    }
}

/// Caches a finished pristine decode for `get_or_decode_pristine`. Under
/// Low-RAM mode a decode whose `cancel_token` was invalidated (editor teardown
/// or a newer load) is returned but **not** cached, checked under the cache
/// lock (see `low_memory::cache_pristine`). Otherwise, and with `sync` off,
/// this is upstream's `cache_pristine`.
pub fn cache_pristine(
    state: &crate::app::state::AppState,
    path_str: String,
    fingerprint: Option<crate::render::cache_utils::DecodeFingerprint>,
    image: image::DynamicImage,
    exif: std::collections::HashMap<String, String>,
    cancel_token: &Option<(std::sync::Arc<std::sync::atomic::AtomicUsize>, usize)>,
    is_editor_load: bool,
) -> (
    std::sync::Arc<image::DynamicImage>,
    std::collections::HashMap<String, String>,
) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::cache_pristine(
            state,
            path_str,
            fingerprint,
            image,
            exif,
            cancel_token,
            is_editor_load,
        )
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (cancel_token, is_editor_load);
        crate::decode::image_loader::cache_pristine(state, path_str, fingerprint, image, exif)
    }
}

/// Called on the preview worker thread after each editor / viewer preview
/// job: under Low-RAM mode, re-clears the render buffers a job that outlived
/// the editor teardown wrote back (see
/// `low_memory::sweep_after_preview_job`). No-op otherwise and when `sync` is
/// off.
pub fn after_preview_job(state: &crate::app::state::AppState) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::sweep_after_preview_job(state);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = state;
    }
}

/// Effective editor preview target resolution (`configured` unchanged when
/// Low-RAM mode or `sync` is off).
pub fn effective_preview_resolution(configured: u32) -> u32 {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::effective_preview_resolution(configured)
    }
    #[cfg(not(feature = "sync"))]
    {
        configured
    }
}

/// Effective thumbnail worker thread count (`configured` unchanged when
/// Low-RAM mode or `sync` is off).
pub fn effective_thumbnail_threads(configured: usize) -> usize {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::effective_thumbnail_threads(configured)
    }
    #[cfg(not(feature = "sync"))]
    {
        configured
    }
}

/// Whether thumbnail worker `worker_index` (`0..configured`) is active under
/// the current memory profile (`worker 0` is always active; extra workers park
/// on the queue condvar while Low-RAM mode is active and wake when toggled off).
pub fn thumbnail_worker_enabled(worker_index: usize, configured: usize) -> bool {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::thumbnail_worker_enabled(worker_index, configured)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (worker_index, configured);
        true
    }
}

/// Effective `(max_entries, max_bytes)` for `thumbnail_source_cache`.
pub fn thumbnail_source_cache_limits(defaults: (usize, usize)) -> (usize, usize) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::thumbnail_source_cache_limits(defaults)
    }
    #[cfg(not(feature = "sync"))]
    {
        defaults
    }
}

/// Whether `thumbnail_source_cache` should admit a working image of
/// `entry_bytes`. Under Low-RAM mode a single oversized working image
/// (`entry_bytes > max_bytes`) is rejected outright; with Low-RAM Off (and when
/// `sync` is off) upstream's single-entry admission policy stands (`max_entries
/// > 0`), evicting older entries while still caching the active working image.
pub fn admit_thumbnail_source(entry_bytes: usize, max_entries: usize, max_bytes: usize) -> bool {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::admit_thumbnail_source(entry_bytes, max_entries, max_bytes)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (entry_bytes, max_bytes);
        max_entries > 0
    }
}

/// Effective `(lut_bytes, swatch_lut_bytes)` budgets for `LutCache`.
pub fn lut_cache_budgets(defaults: (usize, usize)) -> (usize, usize) {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::lut_cache_budgets(defaults)
    }
    #[cfg(not(feature = "sync"))]
    {
        defaults
    }
}

/// Effective fraction of total RAM reserved by `MemoryBudget`.
pub fn memory_budget_fraction(default_fraction: f64) -> f64 {
    #[cfg(feature = "sync")]
    {
        crate::sync::low_memory::memory_budget_fraction(default_fraction)
    }
    #[cfg(not(feature = "sync"))]
    {
        default_fraction
    }
}

/// The as-shot white balance and exposure for the cloud stub at `path`
/// (§4.4): `Some` for a stub — its local smart preview's values (see
/// [`proxy_as_shot`]), or the reference when it has no proxy — and `None`
/// when `path` is not a stub or sync is off, so upstream's `as_shot` reads
/// the original as usual. Backs the stub branch of `as_shot::as_shot`; the
/// result is never put in upstream's per-path cache, so the real values are
/// read once the original is hydrated.
pub fn stub_as_shot(path: &Path) -> Option<crate::decode::as_shot::AsShot> {
    #[cfg(feature = "sync")]
    {
        imp::stub_as_shot(path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
        None
    }
}

/// The white balance a tagged smart-preview proxy should be finished with,
/// in the slot upstream fills from `cfa_white_balance` for CFA data (§4.1).
/// A proxy is camera-space linear RGB downscaled from a CFA develop, so it
/// must take the same `finish_rgb` path as CFA data — upstream's highlight
/// reconstruction (`develop::cpu::Highlights`), gamut fit and clamp — not
/// the generic LinearRaw path meant for foreign linear/float DNGs, whose
/// legacy `recover_clipped_pixel` engages from half of nominal white and
/// desaturates every bright tone the original never touches. Measured on
/// the golden corpus after the 2026-11-30 upstream merge: proxy-vs-original
/// ΔE00 in the 0.6–0.9 band went from ~0.3 to ~5 without this. `None` for
/// anything that is not a `RapidRawCloud/pxy1` 3-channel LinearRaw file,
/// and always `None` with sync off (upstream parity).
pub fn proxy_linear_balance(file_bytes: &[u8], raw_image: &rawler::RawImage) -> Option<[f32; 3]> {
    #[cfg(feature = "sync")]
    {
        imp::proxy_linear_balance(file_bytes, raw_image)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (file_bytes, raw_image);
        None
    }
}

/// The as-shot inputs a smart preview stands in for (§4.4): upstream's own
/// reader on the proxy bytes (white balance from the original's
/// `AsShotNeutral` and color matrices, which the proxy carries), with the
/// exposure replaced by the original's from the proxy's as-shot record
/// (`rrcloud_core::as_shot`) — the maker-note highlight preservation the
/// proxy's own tags cannot carry. A proxy generated before the record
/// existed keeps what it yields itself (no highlight preservation). `None`
/// when sync is off.
pub fn proxy_as_shot(proxy_bytes: &[u8]) -> Option<crate::decode::as_shot::AsShot> {
    #[cfg(feature = "sync")]
    {
        Some(imp::proxy_as_shot(proxy_bytes))
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = proxy_bytes;
        None
    }
}

/// The grid thumbnails for the cloud stub at `image_path`, surfaced into the
/// webview thumbnail cache under the exact key the generator looks up
/// (§3.5 thumb seeding): `Some((small, medium, generation))` cache paths when the
/// bucket's worker-generated `_small`/`_medium` JPEGs are (or could just
/// now be) fetched for it, `None` when sync is off, the path is not a stub,
/// the stub's content identity is unknown, or the preview worker has not
/// published its thumbs yet. May block on two small S3 GETs — it is called
/// from the thumbnail worker threads, which exist to do exactly this kind
/// of per-image work off the UI thread.
pub fn stub_thumbnails(
    image_path: &Path,
    cache_thumbnails_dir: &Path,
    force_regenerate: bool,
) -> Option<(PathBuf, PathBuf, Option<u64>)> {
    #[cfg(feature = "sync")]
    {
        imp::stub_thumbnails(image_path, cache_thumbnails_dir, force_regenerate)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (image_path, cache_thumbnails_dir, force_regenerate);
        None
    }
}

/// Refreshes the durable `_medium.jpg` thumbnail's LRU mtime when `image_path`
/// is a cloud stub served through the thumbnail worker's disk-cache hit path
/// (`library/thumbnails.rs`). Fast no-op for non-stubs and when `sync` is off.
/// Returns `true` for transient decode cancellations that must not be persisted
/// in the video engine's `failed_stills` failure cache.
pub fn is_transient_still_decode_error(error: &str) -> bool {
    #[cfg(feature = "sync")]
    {
        error.eq_ignore_ascii_case("load cancelled") || error.contains("Load cancelled")
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = error;
        false
    }
}

/// Validates a thumbnail worker disk-cache hit on `medium_path` under the
/// per-alias lock, refreshes any durable stub medium thumbnail mtime for
/// `image_path`, and returns `(true, generation)` captured while holding the
/// lock (or `(false, None)` if `medium_path` was unlinked concurrently).
pub fn note_thumbnail_cache_hit(image_path: &Path, medium_path: &Path) -> (bool, Option<u64>) {
    #[cfg(feature = "sync")]
    {
        imp::touch_stub_medium_thumb(image_path);
        let generation = rrcloud_core::transfer::ensure_medium_alias_generation_value(medium_path);
        (generation.is_some(), generation)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (image_path, medium_path);
        (true, None)
    }
}

/// Batch collector for `app::storage::prune_thumbnails` so normal disk-cache
/// pruning retires each unlinked `*_medium.jpg` generation and seeded-alias
/// record under its per-alias lock while emitting at most ONE batched
/// `sync-medium-thumbnails-evicted` event to the webview per prune pass.
#[derive(Default)]
pub struct ThumbnailPruneBatch {
    #[cfg(feature = "sync")]
    evicted: Vec<rrcloud_core::transfer::EvictedMediumAlias>,
}

impl ThumbnailPruneBatch {
    pub fn remove_file(&mut self, path: &Path) -> bool {
        #[cfg(feature = "sync")]
        {
            let (removed, evicted) = imp::remove_cached_thumbnail_file_collect(path);
            if let Some(ev) = evicted {
                self.evicted.push(ev);
            }
            removed
        }
        #[cfg(not(feature = "sync"))]
        {
            std::fs::remove_file(path).is_ok()
        }
    }

    pub fn finish(self) {
        #[cfg(feature = "sync")]
        {
            imp::emit_collected_evicted_thumbnails(self.evicted);
        }
    }
}

/// Unlinks a single file from `$APPCACHE/thumbnails`, retiring its
/// medium-thumbnail generation and any seeded-alias record under the per-alias
/// lock when `path` is a `*_medium.jpg` entry.
pub fn remove_cached_thumbnail_file(path: &Path) -> bool {
    let mut batch = ThumbnailPruneBatch::default();
    let removed = batch.remove_file(path);
    batch.finish();
    removed
}

/// Drops all in-memory medium-thumbnail generation and alias entries under
/// `thumb_cache_dir` when the user clears the entire thumbnail disk cache.
pub fn on_thumbnail_cache_cleared(thumb_cache_dir: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::on_thumbnail_cache_cleared(thumb_cache_dir);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = thumb_cache_dir;
    }
}

pub fn touch_stub_medium_thumb(image_path: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::touch_stub_medium_thumb(image_path);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = image_path;
    }
}

/// Atomically writes a locally rendered `$APPCACHE/thumbnails/<hash>_medium.jpg`
/// via temp-sibling + rename under the per-alias lock so writing a
/// hydrated/local medium thumbnail never truncates an old hardlink in place or
/// races an eviction pass, clears any old stub-alias ownership record, and
/// mints a generation token only after the atomic replacement succeeds.
pub fn write_local_medium_thumbnail(
    medium_path: &Path,
    medium_data: &[u8],
) -> std::io::Result<Option<u64>> {
    #[cfg(feature = "sync")]
    {
        imp::write_local_medium_thumbnail(medium_path, medium_data).map(Some)
    }
    #[cfg(not(feature = "sync"))]
    {
        write_medium_thumbnail_atomic(medium_path, medium_data).map(|()| None)
    }
}

fn write_medium_thumbnail_atomic(medium_path: &Path, medium_data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    let parent = medium_path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let name = medium_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "medium.jpg".to_owned());
    let pid = std::process::id();
    let (tmp, mut file) = loop {
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".rr.thumb-{name}-{pid}-{seq}.tmp"));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(f) => break (candidate, f),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };
    if let Err(e) = file.write_all(medium_data).and_then(|()| file.flush()) {
        drop(file);
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    drop(file);
    if let Err(e) = std::fs::rename(&tmp, medium_path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(())
}

/// The raw `_medium.jpg` thumbnail bytes for the cloud stub at `image_path`
/// (§3.5), fetched on demand if not yet in the durable thumb store. Used by
/// Quick Cull so inspecting a cloud stub never waits behind the grid's 500-item
/// thumbnail queue and immediately distinguishes "no cloud preview published"
/// from "still loading". Returns `None` when sync is off, the path is not a
/// stub, or no cloud thumbnail has been published yet.
pub fn stub_medium_thumb_bytes(image_path: &Path) -> Option<Vec<u8>> {
    #[cfg(feature = "sync")]
    {
        imp::stub_medium_thumb_bytes(image_path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = image_path;
        None
    }
}

/// Ensures the original at `path` is present locally, hydrating a stub if
/// needed (§3.5). When sync is off this is an identity pass: the real file
/// is always present upstream, so it returns `path` unchanged.
pub fn ensure_local(path: &Path, reason: &str) -> std::io::Result<PathBuf> {
    #[cfg(feature = "sync")]
    {
        imp::ensure_local(path, reason)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = reason;
        Ok(path.to_path_buf())
    }
}

/// "Pair with cloud" return on desktop (docs/CLOUD_SETUP.md §6). On Linux and
/// Windows the OS hands the `rapidraw://auth-callback?...` redirect to the
/// app by launching it again with the URL as an argument. The
/// single-instance plugin forwards that argument list to the running
/// instance, whose launch-request parser would take the URL for a file to
/// open ("1 file could not be opened") while the pairing screen waits
/// forever, because `on_open_url` only sees the arguments of the process it
/// was registered in.
///
/// Called from the single-instance callback in `lib.rs` with the forwarded
/// arguments: every callback URL is emitted to the webview as
/// `rrcloud-pair-callback` (the same event the deep-link plugin's
/// `on_open_url` forwarding uses, so the Sync settings screen finishes the
/// pairing either way) and removed from the list that goes on to the
/// launch-request parser. Forward-only, like the `setup()` hook: the URL is
/// untrusted input and `sync_pair_complete` validates its `state`.
///
/// Without the `sync` feature the arguments pass through unchanged.
pub fn take_pair_callbacks(app: &tauri::AppHandle, args: &[String]) -> Vec<String> {
    #[cfg(feature = "sync")]
    {
        use tauri::Emitter;
        let (callbacks, rest) = crate::sync::pairing::split_pair_callbacks(args);
        for url in callbacks {
            let _ = app.emit("rrcloud-pair-callback", url);
        }
        rest
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = app;
        args.to_vec()
    }
}

/// The frontend's debounced-save flush points hint that `path` can leave
/// the §3.7 editor hold and be admitted for upload. No-op when sync is
/// off.
pub fn sync_flush_path(path: &Path) {
    #[cfg(feature = "sync")]
    {
        imp::sync_flush_path(path);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
    }
}

/// The `RunEvent::ExitRequested` bounded exit-flush hook (§3.3): drains
/// queued small sidecar uploads for up to ~2 s, then returns. No-op when
/// sync is off.
pub fn sync_exit_flush(app: &tauri::AppHandle) {
    #[cfg(feature = "sync")]
    {
        imp::sync_exit_flush(app);
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = app;
    }
}

/// Every WGSL source the app hands to `create_shader_module` passes through
/// here: functions taking a texture parameter are specialised per global
/// texture (`sync::wgsl_textures`), the mechanical form of the Mali split
/// the fork used to hand-edit into upstream's shaders (upstream
/// CyberTimon/RapidRAW#1954). Same math on every platform, so a desktop
/// build and upstream's `shaders_compile_on_gpu_backends` test exercise
/// exactly what ships on Android. Not gated on the `sync` feature: the
/// hand-split shaders were not either. A rewrite failure (a shader pattern
/// the scanner does not understand) logs and falls back to the unmodified
/// source, which `wgsl_textures::validation_tests` turns into a CI failure
/// before it can reach a phone.
pub fn wgsl(source: &str) -> String {
    match crate::sync::wgsl_textures::specialize_texture_params(source) {
        Ok(rewritten) => rewritten.into_owned(),
        Err(e) => {
            log::error!(
                "[wgsl] texture-parameter rewrite failed, using the shader as written: {e}"
            );
            source.to_string()
        }
    }
}

/// Smart-preview proxies currently live in process memory (§4.4), each paired
/// with its ORIGINAL journal dimensions (§2.2) and `proxy_scale =
/// proxy_long_edge / orig_long_edge`.
///
/// Keyed by `Weak<DynamicImage>` allocation identity rather than a single
/// `AppState.proxy_scale` slot or file path:
/// - `upgrade()` + `Arc::as_ptr` guarantees pointer-reuse (ABA) safety while
///   any `Arc` clone of a proxy image is alive;
/// - retaining all live `Weak`s preserves independent scales for concurrent
///   background thumbnail/preview tasks holding an earlier proxy `Arc`;
/// - membership distinguishes `<= 2560px` 16-bit LinearRaw proxies (`scale ==
///   1.0`, §4.1 2× highlight clamp) from full-resolution originals so export
///   and stage caches never confuse them;
/// - an older proxy `Arc` retained by a background thread or stage cache can
///   never collide with or poison a newly hydrated full-resolution original.
#[cfg(feature = "sync")]
#[derive(Clone, Copy)]
struct ProxyBaseInfo {
    original_dims: (u32, u32),
    scale: f32,
}

#[cfg(feature = "sync")]
struct RegisteredProxyBase {
    image: std::sync::Weak<image::DynamicImage>,
    info: ProxyBaseInfo,
}

#[cfg(feature = "sync")]
static PROXY_BASES: std::sync::Mutex<Vec<RegisteredProxyBase>> = std::sync::Mutex::new(Vec::new());

#[cfg(feature = "sync")]
fn find_proxy_base(image: &image::DynamicImage) -> Option<ProxyBaseInfo> {
    let entries = PROXY_BASES.lock().unwrap_or_else(|e| e.into_inner());
    for entry in entries.iter() {
        if let Some(arc) = entry.image.upgrade()
            && std::ptr::eq(std::sync::Arc::as_ptr(&arc), image)
        {
            return Some(entry.info);
        }
    }
    None
}

/// Associates `image` (a smart-preview proxy) with its original journal
/// dimensions `original_dims` and `proxy_scale` (§4.4) for as long as any
/// `Arc` clone of `image` remains alive. No-op when `sync` is off.
pub fn register_proxy_base(
    image: &std::sync::Arc<image::DynamicImage>,
    original_dims: (u32, u32),
    scale: f32,
) {
    #[cfg(feature = "sync")]
    {
        let target_ptr = std::sync::Arc::as_ptr(image);
        let mut entries = PROXY_BASES.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|entry| {
            entry.image.strong_count() > 0 && !std::ptr::eq(entry.image.as_ptr(), target_ptr)
        });
        entries.push(RegisteredProxyBase {
            image: std::sync::Arc::downgrade(image),
            info: ProxyBaseInfo {
                original_dims,
                scale,
            },
        });
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = (image, original_dims, scale);
    }
}

/// Returns the §4.4 `proxy_scale` (`proxy_long_edge / orig_long_edge`) when
/// `image` is a registered smart-preview proxy, or `1.0` for any
/// full-resolution image (and when `sync` is off).
pub fn proxy_scale_for_image(image: &image::DynamicImage) -> f32 {
    #[cfg(feature = "sync")]
    {
        find_proxy_base(image).map_or(1.0, |info| info.scale)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = image;
        1.0
    }
}

/// True when `image` is a registered smart-preview proxy (even when
/// `orig_long <= 2560` makes `proxy_scale == 1.0`, since the proxy still
/// carries 16-bit LinearRaw quantization and the §4.1 2× highlight clamp).
/// Always `false` when `sync` is off.
pub fn is_proxy_image(image: &image::DynamicImage) -> bool {
    #[cfg(feature = "sync")]
    {
        find_proxy_base(image).is_some()
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = image;
        false
    }
}

/// Folds proxy allocation identity and `proxy_scale` into a stage-cache key
/// when `image` is a registered smart-preview proxy, or returns `key`
/// unchanged for any full-resolution image (and when `sync` is off).
pub fn proxy_cache_key_for_image(image: &image::DynamicImage, key: u64) -> u64 {
    #[cfg(feature = "sync")]
    {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let Some(info) = find_proxy_base(image) else {
            return key;
        };
        let mut hasher = DefaultHasher::new();
        (
            key,
            b"rrcloud-proxy",
            image as *const image::DynamicImage as usize,
            info.scale.to_bits(),
        )
            .hash(&mut hasher);
        hasher.finish()
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = image;
        key
    }
}

/// The smart-preview downscale of the image currently loaded in `state` (§4.4):
/// `proxy_long_edge / orig_long_edge` while a stub is edited through its proxy,
/// `1.0` for a full-resolution original or with `sync` off.
pub fn current_proxy_scale(state: &crate::AppState) -> f32 {
    #[cfg(feature = "sync")]
    {
        state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map_or(1.0, |loaded| proxy_scale_for_image(&loaded.image))
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = state;
        1.0
    }
}

/// The smart-preview downscale of the image loaded in the editor (§4.4), read
/// through the process-wide app handle for upstream call sites (such as
/// generative fill's `retouched_base`) that operate on a derived `base` image
/// without `AppState` in scope; `1.0` before setup (tests) or with `sync` off.
pub fn loaded_proxy_scale() -> f32 {
    #[cfg(feature = "sync")]
    {
        use tauri::Manager;
        crate::render::gpu::context::app_handle()
            .map_or(1.0, |app| current_proxy_scale(&app.state()))
    }
    #[cfg(not(feature = "sync"))]
    {
        1.0
    }
}

/// The ORIGINAL pixel size of `image`: `image`'s own size, or for a registered
/// smart-preview proxy (§4.4) the original's exact journal dimensions.
/// Unregistered images (and all images when `sync` is off) report their own
/// dimensions without taking any lock.
pub fn loaded_original_dims(image: &image::DynamicImage) -> (u32, u32) {
    #[cfg(feature = "sync")]
    {
        find_proxy_base(image).map_or_else(
            || image::GenericImageView::dimensions(image),
            |info| info.original_dims,
        )
    }
    #[cfg(not(feature = "sync"))]
    {
        image::GenericImageView::dimensions(image)
    }
}

/// `dims / proxy_scale`, rounded (the inverse of the proxy downscale, exact
/// to within a pixel); identity at `1.0`.
pub fn original_dims_for((width, height): (u32, u32), proxy_scale: f32) -> (u32, u32) {
    if (proxy_scale - 1.0).abs() <= f32::EPSILON || proxy_scale <= 0.0 {
        return (width, height);
    }
    (
        (width as f32 / proxy_scale).round() as u32,
        (height as f32 / proxy_scale).round() as u32,
    )
}

/// Whether the background image preloader may decode `path` right now.
/// Upstream's preloader sizes its cache check from the *current* image,
/// so a 100 MP neighbour of a 24 MP photo passes the check and its GPU
/// develop (measured ~52 bytes per pixel transient on Mali) is what
/// Android's low-memory killer reaps the foreground app for. When sync is
/// off this is upstream's behaviour: always `true`.
#[cfg(feature = "sync")]
pub(crate) fn imp_resident_raw_exceeds_ram(path: &Path) -> bool {
    imp::resident_raw_exceeds_available_ram(path)
}

#[cfg(feature = "sync")]
pub(crate) fn imp_probe_header_pixels(path: &Path) -> Option<u64> {
    imp::probe_header_pixel_count(path)
}

#[cfg(feature = "sync")]
pub(crate) fn imp_available_memory_with(sys: Option<&mut sysinfo::System>) -> Option<u64> {
    imp::available_memory_with(sys)
}

#[cfg(feature = "sync")]
#[doc(hidden)]
pub fn set_available_memory_override_for_tests(bytes: Option<u64>) {
    imp::set_available_memory_override(bytes);
}

/// Checks before hydrating a cloud stub in `load_image` (after any smart
/// preview attempt missed or failed) whether the stub's known journal
/// dimensions would exceed available system memory to develop as a full RAW,
/// returning a retryable error instead of downloading and OOM-terminating.
/// Always `Ok(())` when `sync` is off.
pub fn check_editor_stub_headroom(path: &Path) -> Result<(), String> {
    #[cfg(feature = "sync")]
    {
        imp::check_editor_stub_headroom(path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
        Ok(())
    }
}

/// Checks before developing an uncached RAW in the editor (`get_or_decode_pristine`
/// when `is_editor_load` is `true`, after any smart preview attempt missed or
/// failed) whether its estimated GPU RAW develop peak fits in available system
/// memory, returning a retryable error when it does not. Always `Ok(())` when
/// `sync` is off.
pub fn check_editor_decode_headroom(path: &Path) -> Result<(), String> {
    #[cfg(feature = "sync")]
    {
        imp::check_editor_decode_headroom(path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
        Ok(())
    }
}

pub fn preload_fits(path: &Path) -> bool {
    #[cfg(feature = "sync")]
    {
        imp::preload_fits(path)
    }
    #[cfg(not(feature = "sync"))]
    {
        let _ = path;
        true
    }
}

#[cfg(feature = "sync")]
mod imp {
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    /// Peak transient process memory per source pixel while upstream's GPU
    /// raw develop runs (`Mosaic::develop` + `finish_rgb`: camera buffer,
    /// denoise/sharpen planes, banded readback and the f32 RGB result).
    /// Measured on a Pixel 10a (Mali-G715, Vulkan): a 6048x4032 NEF took
    /// RSS from 756 MB to 2016 MB, about 52 bytes per pixel; rounded up.
    const GPU_DEVELOP_BYTES_PER_PIXEL: u64 = 56;

    static AVAILABLE_MEMORY_OVERRIDE_BYTES: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(u64::MAX);

    pub(crate) fn set_available_memory_override(bytes: Option<u64>) {
        AVAILABLE_MEMORY_OVERRIDE_BYTES.store(
            bytes.unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::SeqCst,
        );
    }

    pub(crate) fn available_memory_with(sys: Option<&mut sysinfo::System>) -> Option<u64> {
        let ovr = AVAILABLE_MEMORY_OVERRIDE_BYTES.load(std::sync::atomic::Ordering::SeqCst);
        if ovr != u64::MAX {
            return Some(ovr);
        }
        if let Some(sys) = sys {
            sys.refresh_memory();
            return Some(sys.available_memory());
        }
        let mut owned = sysinfo::System::new().ok()?;
        owned.refresh_memory();
        Some(owned.available_memory())
    }

    fn available_memory_bytes() -> Option<u64> {
        available_memory_with(None)
    }

    fn format_headroom_error(path: &Path, pixels: u64, available_bytes: u64) -> String {
        let needed_mb = pixels.saturating_mul(GPU_DEVELOP_BYTES_PER_PIXEL) / (1024 * 1024);
        let avail_mb = available_bytes / (1024 * 1024);
        let mp = (pixels as f64) / 1_000_000.0;
        format!(
            "Not enough available memory to develop full RAW '{}' ({mp:.1} MP needs ~{needed_mb} MB, {avail_mb} MB available). Wait for its smart preview or free memory and try again.",
            path.display()
        )
    }

    /// Pure budget rule behind [`preload_fits`]: a background develop may
    /// start only when its measured peak fits in the memory the OS reports
    /// as available right now. The foreground image is already resident,
    /// so a preload that would not fit is simply skipped — it is a
    /// latency optimisation, never a correctness requirement.
    pub(crate) fn develop_fits(pixels: u64, available_bytes: u64) -> bool {
        pixels.saturating_mul(GPU_DEVELOP_BYTES_PER_PIXEL) <= available_bytes
    }

    /// Source pixel count from the file header only. Raws are parsed from
    /// a *lazy* mapping (`RawSource::new_lazy`: no populate, no `WillNeed`)
    /// so only the pages rawler's metadata parse touches are faulted in.
    /// The other constructors pull in the whole file — `new_from_slice`
    /// copies it into a `Vec`, `new` maps it with `populate()` + `WillNeed`
    /// — hundreds of MB for the very files this guard exists to reject. The
    /// dry-run `raw_image` parses metadata without decoding pixels.
    fn header_pixel_count(path: &Path) -> Option<u64> {
        if crate::decode::formats::is_raw_file(path) {
            let source = rawler::rawsource::RawSource::new_lazy(path).ok()?;
            let decoder = rawler::get_decoder(&source).ok()?;
            let raw = decoder
                .raw_image(&source, &rawler::decoders::RawDecodeParams::default(), true)
                .ok()?;
            return Some(raw.width as u64 * raw.height as u64);
        }
        let (width, height) = image::image_dimensions(path).ok()?;
        Some(width as u64 * height as u64)
    }

    pub(crate) fn probe_header_pixel_count(path: &Path) -> Option<u64> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| header_pixel_count(path)))
            .ok()
            .flatten()
    }

    pub fn preload_fits(path: &Path) -> bool {
        if crate::sync::low_memory::is_active() {
            return false;
        }
        // A cloud placeholder (iCloud dataless file, Immich placeholder,
        // sync stub) must not be touched here: reading it could hydrate it
        // and block the preload worker. Let upstream's own
        // `is_cloud_placeholder` guard in `decode_pristine` reject it.
        if crate::library::file_ops::is_cloud_placeholder(path) {
            return true;
        }
        // Unknown dimensions (an unreadable header, an exotic format) fall
        // through to upstream's own checks rather than blocking the preload
        // on a guess.
        // rawler asserts on some malformed headers even in a dry run; a
        // panic here would take the single preloader thread with it (the
        // real decode runs under upstream's own `catch_unwind`).
        let Some(pixels) = probe_header_pixel_count(path) else {
            return true;
        };
        let Some(available) = available_memory_bytes() else {
            return true;
        };
        let fits = develop_fits(pixels, available);
        if !fits {
            log::info!(
                "preload: skipping '{}' ({} MP) — would not fit in {} MB available",
                path.display(),
                pixels / 1_000_000,
                available / (1024 * 1024)
            );
        }
        fits
    }

    use crate::metadata::sidecar::ImageMetadata;
    use crate::sync::{WriteOrigin, global_manager};

    /// The §3.3 exit-flush budget: bounded so the process never stalls on
    /// shutdown (ARCHITECTURE.md §3.3).
    const EXIT_FLUSH_BUDGET: Duration = Duration::from_secs(2);

    pub fn notify_sidecar_saved(sidecar_path: &Path, _meta: &ImageMetadata, origin: WriteOrigin) {
        // Route into the process-global manager (installed in `setup()` and
        // by the integration tests). When none is installed, or sync is
        // unconfigured, this is a cheap no-op (§3.3). The manager re-reads
        // the just-persisted bytes so the engine hashes exactly what landed
        // on disk.
        if let Some(mgr) = global_manager() {
            mgr.note_local_sidecar(sidecar_path, origin);
        }
    }

    pub fn sync_configured() -> bool {
        global_manager().is_some_and(|m| m.is_configured())
    }

    pub fn write_sidecar_bytes(
        sidecar_path: &Path,
        bytes: &[u8],
        write: impl FnOnce(&[u8]) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let changed = match std::fs::read(sidecar_path) {
            Ok(prior) if !prior.is_empty() => match (
                rrcloud_core::semhash::sem_hash(&prior),
                rrcloud_core::semhash::sem_hash(bytes),
            ) {
                (Ok(prior_sem), Ok(new_sem)) => prior_sem != new_sem,
                _ => true,
            },
            _ => true,
        };
        write(bytes)?;
        if changed && let Some(mgr) = global_manager() {
            // `origin` is reserved for §2.6 per-field provenance; the intake
            // keys purely on the semantic hash of the bytes now on disk.
            mgr.note_local_sidecar(sidecar_path, WriteOrigin::User);
        }
        Ok(())
    }

    pub fn corrupt_sidecar_quarantined(sidecar_path: &Path) -> std::io::Result<()> {
        let Some(mgr) = global_manager().filter(|m| m.is_configured()) else {
            return Ok(());
        };
        mgr.emit_error(
            Some(sidecar_path.to_string_lossy().as_ref()),
            "sidecar restored — please retry",
        );
        Err(std::io::Error::other(format!(
            "corrupt sidecar quarantined, write aborted: {}",
            sidecar_path.display()
        )))
    }

    pub fn notify_new_original(path: &Path) {
        // A new original (import / derived output / duplicate / copy) is
        // enqueued for upload through the same §2.5 intake, keyed by its own
        // relkey (§3.4 new-original hooks). Best-effort: any failure is
        // logged, never propagated to the upstream call site.
        if let Some(mgr) = global_manager() {
            mgr.note_new_original(path);
        }
    }

    pub fn notify_meta_saved(kind: crate::sync::MetaKind, meta_json_path: &Path) {
        // §2.9 albums/presets meta sync: hand the just-saved local document
        // to the process-global manager, which relativizes it and marks the
        // meta kind dirty for the next cycle. Best-effort: a missing manager
        // or an unconfigured engine is a cheap no-op, and any failure is
        // logged, never propagated to the upstream save site.
        if let Some(mgr) = global_manager() {
            mgr.note_local_meta(kind, meta_json_path);
        }
    }

    pub fn notify_deleted(path: &Path) {
        // §2.7 soft delete + tombstone — DEFERRED. `EngineConsumer` applies
        // only Put/Del inbound in P1; local delete→tombstone propagation is
        // documented v1 debt. For now `note_deleted` only logs the event —
        // nothing durable is recorded and no tombstone is produced. The hook
        // is also not yet wired at any upstream call site. Best-effort,
        // never panics.
        if let Some(mgr) = global_manager() {
            mgr.note_deleted(path);
        }
    }

    pub fn notify_moved(from: &Path, to: &Path) {
        // §2.7 remote move — DEFERRED, same status as `notify_deleted`:
        // `note_moved` only logs; nothing durable is recorded and the hook
        // has no upstream call site yet.
        if let Some(mgr) = global_manager() {
            mgr.note_moved(from, to);
        }
    }

    pub fn is_stub(path: &Path) -> bool {
        // Route through the process-global manager's in-memory stub mirror
        // (§3.5). No configured manager, or a path that is not a stub, both
        // answer `false` — exactly upstream behavior.
        global_manager()
            .map(|mgr| mgr.is_stub(path))
            .unwrap_or(false)
    }

    pub fn is_empty_placeholder(path: &Path) -> bool {
        global_manager().is_some_and(|mgr| mgr.is_configured())
            && std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() == 0)
    }

    pub fn proxy_handle(path: &Path) -> Option<super::ProxyHandle> {
        // §4.4 proxy edit mode: a stub with a locally present smart preview
        // routes the editor load through the proxy DNG. No configured manager
        // or no proxy ⇒ `None`, so the loader falls through to hydrate.
        global_manager().and_then(|mgr| mgr.proxy_handle(path))
    }

    /// True when `path` is a resident file whose full-resolution GPU RAW
    /// develop peak would exceed currently available system memory.
    pub(crate) fn resident_raw_exceeds_available_ram(path: &Path) -> bool {
        if !crate::decode::formats::is_raw_file(path)
            || crate::library::file_ops::is_cloud_placeholder(path)
        {
            return false;
        }
        let Some(pixels) = probe_header_pixel_count(path) else {
            return false;
        };
        let Some(available) = available_memory_bytes() else {
            return false;
        };
        !develop_fits(pixels, available)
    }

    pub fn check_editor_stub_headroom(path: &Path) -> Result<(), String> {
        if !crate::decode::formats::is_raw_file(path) {
            return Ok(());
        }
        let Some(mgr) = global_manager() else {
            return Ok(());
        };
        let Some((w, h)) = mgr.stub_recorded_dimensions(path) else {
            return Ok(());
        };
        let Some(available) = available_memory_bytes() else {
            return Ok(());
        };
        let pixels = (w as u64).saturating_mul(h as u64);
        if !develop_fits(pixels, available) {
            return Err(format_headroom_error(path, pixels, available));
        }
        Ok(())
    }

    pub fn check_editor_decode_headroom(path: &Path) -> Result<(), String> {
        if !crate::decode::formats::is_raw_file(path)
            || crate::library::file_ops::is_cloud_placeholder(path)
        {
            return Ok(());
        }
        let Some(pixels) = probe_header_pixel_count(path) else {
            return Ok(());
        };
        let Some(available) = available_memory_bytes() else {
            return Ok(());
        };
        if !develop_fits(pixels, available) {
            return Err(format_headroom_error(path, pixels, available));
        }
        Ok(())
    }

    pub fn editor_proxy_handle(
        path: &Path,
        load: Option<&super::EditorLoadToken>,
    ) -> Option<super::ProxyHandle> {
        let mgr = global_manager()?;
        mgr.editor_proxy_handle_auto(path, load)
    }

    pub fn stub_as_shot(path: &Path) -> Option<crate::decode::as_shot::AsShot> {
        // §4.4: a stub has no readable original, so its as-shot inputs come
        // from its smart preview. No proxy (editing it hydrates first): the
        // reference, which is what upstream yields for an unreadable raw.
        if !is_stub(path) {
            return None;
        }
        let proxy_bytes = proxy_handle(path).and_then(|h| std::fs::read(&h.dng_path).ok());
        Some(match proxy_bytes {
            Some(bytes) => proxy_as_shot(&bytes),
            None => crate::decode::as_shot::AsShot::reference(),
        })
    }

    pub fn proxy_linear_balance(
        file_bytes: &[u8],
        raw_image: &rawler::RawImage,
    ) -> Option<[f32; 3]> {
        use rawler::rawimage::RawPhotometricInterpretation;
        if !matches!(
            raw_image.photometric,
            RawPhotometricInterpretation::LinearRaw
        ) || raw_image.cpp != 3
        {
            return None;
        }
        let wb = raw_image.wb_coeffs;
        if wb[..3].iter().any(|c| !c.is_finite() || *c <= 0.0) {
            return None;
        }
        (rrcloud_core::proxy::read_software_tag(file_bytes).as_deref()
            == Some(rrcloud_core::proxy::PROXY_SOFTWARE_TAG))
        .then_some([wb[0], wb[1], wb[2]])
    }

    pub fn proxy_as_shot(proxy_bytes: &[u8]) -> crate::decode::as_shot::AsShot {
        let mut as_shot = crate::decode::raw_processing::read_as_shot(proxy_bytes)
            .unwrap_or_else(crate::decode::as_shot::AsShot::reference);
        if let Some(e) = rrcloud_core::proxy::read_as_shot_exposure(proxy_bytes) {
            as_shot.exposure = crate::decode::baseline_exposure::RawExposure {
                scene_referred: e.scene_referred,
                dng_baseline: e.dng_baseline,
                highlight_preservation: e.highlight_preservation,
            };
        }
        as_shot
    }

    pub fn stub_thumbnails(
        image_path: &Path,
        cache_thumbnails_dir: &Path,
        force_regenerate: bool,
    ) -> Option<(PathBuf, PathBuf, Option<u64>)> {
        // §3.5 thumb seeding for cloud stubs: link (fetching on demand) the
        // bucket's thumbs into the webview cache. No configured manager ⇒
        // `None`, so the generator's placeholder path is unchanged.
        global_manager().and_then(|mgr| {
            mgr.stub_thumbnails_with(image_path, cache_thumbnails_dir, force_regenerate)
        })
    }

    pub fn touch_stub_medium_thumb(image_path: &Path) {
        if let Some(mgr) = global_manager() {
            mgr.touch_stub_medium_thumb(image_path);
        }
    }

    pub fn write_local_medium_thumbnail(
        medium_path: &Path,
        medium_data: &[u8],
    ) -> std::io::Result<u64> {
        rrcloud_core::transfer::with_medium_alias_lock(medium_path, || {
            super::write_medium_thumbnail_atomic(medium_path, medium_data)?;
            if let Some(mgr) = global_manager() {
                mgr.clear_seeded_medium_alias_locked(medium_path);
            } else {
                rrcloud_core::transfer::clear_seeded_medium_alias_locked(None, medium_path);
            }
            Ok(rrcloud_core::transfer::bump_medium_alias_generation_locked(
                medium_path,
            ))
        })
    }

    pub fn remove_cached_thumbnail_file_collect(
        path: &Path,
    ) -> (bool, Option<rrcloud_core::transfer::EvictedMediumAlias>) {
        let is_medium = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.ends_with("_medium.jpg"));
        if !is_medium {
            return (std::fs::remove_file(path).is_ok(), None);
        }
        rrcloud_core::transfer::with_medium_alias_lock(path, || {
            let removed = match std::fs::remove_file(path) {
                Ok(()) => true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                Err(_) => return (false, None),
            };
            let generation = rrcloud_core::transfer::retire_medium_alias_generation_locked(path);
            let image_path = if let Some(mgr) = global_manager() {
                mgr.take_seeded_medium_alias_locked(path)
            } else {
                rrcloud_core::transfer::clear_seeded_medium_alias_locked(None, path);
                None
            };
            let evicted = removed.then(|| rrcloud_core::transfer::EvictedMediumAlias {
                alias_path: path.to_path_buf(),
                image_path,
                generation,
            });
            (removed, evicted)
        })
    }

    pub fn emit_collected_evicted_thumbnails(
        evicted: Vec<rrcloud_core::transfer::EvictedMediumAlias>,
    ) {
        if !evicted.is_empty()
            && let Some(mgr) = global_manager()
        {
            mgr.emit_evicted_medium_aliases(evicted);
        }
    }

    pub fn on_thumbnail_cache_cleared(thumb_cache_dir: &Path) {
        rrcloud_core::transfer::clear_medium_alias_registry_under(thumb_cache_dir);
        if let Some(mgr) = global_manager() {
            mgr.clear_seeded_medium_aliases_under(thumb_cache_dir);
        }
    }

    pub fn stub_medium_thumb_bytes(image_path: &Path) -> Option<Vec<u8>> {
        global_manager().and_then(|mgr| mgr.stub_medium_thumb_bytes(image_path))
    }

    pub fn ensure_local(path: &Path, reason: &str) -> std::io::Result<PathBuf> {
        // §3.5 guard-site hook: hydrate a stub before any reader touches it.
        // No configured manager ⇒ identity pass (the real original is
        // already present). A hydration failure is surfaced as an io error
        // so the guarded call site reports it rather than decoding a 0-byte
        // stub.
        match global_manager() {
            Some(mgr) => mgr
                .ensure_local(path, reason)
                .map_err(|e| std::io::Error::other(e.to_string())),
            None => Ok(path.to_path_buf()),
        }
    }

    pub fn sync_flush_path(path: &Path) {
        // §3.7 editor-hold release hint. The P1 admission policy quiesces
        // every dirty item (`admit_pending(|_, _| true)`), so there is no
        // per-path hold to release yet; record the hint for the manager.
        if let Some(mgr) = global_manager() {
            mgr.note_flush_hint(path);
        }
    }

    pub fn sync_exit_flush(app: &tauri::AppHandle) {
        // Bounded (<=2s) opportunistic drain of queued small sidecar uploads
        // on `RunEvent::ExitRequested` (§3.3). The `AppHandle` is accepted
        // for call-site symmetry only; the drain routes through the
        // process-global manager.
        let _ = app;
        run_exit_flush(EXIT_FLUSH_BUDGET);

        // §5.1 point 3 / §3.3: on Android, also enqueue the expedited
        // one-shot `SyncCycleWorker` run when the queue is still non-empty
        // after the bounded drain above — the in-process engine is about to
        // go away (app backgrounding), so the only thing that can finish
        // the drain from here is WorkManager. Best-effort: a failure here
        // is logged and otherwise harmless (the periodic worker still runs
        // within the hour).
        #[cfg(target_os = "android")]
        {
            if let Some(mgr) = global_manager()
                && mgr.dirty_count() > 0
                && let Err(e) = crate::sync::android_jni::android_enqueue_expedited_sync()
            {
                log::warn!("exit flush: could not enqueue expedited Android sync: {e}");
            }
        }
    }

    /// Drives the bounded exit flush to completion from a *synchronous*
    /// caller, hard-bounded so shutdown can never hang.
    ///
    /// The async drain is always run on a dedicated thread that owns a fresh
    /// current-thread runtime, rather than a `block_on` on the calling
    /// thread. Today the Tauri `RunEvent::ExitRequested` callback is not
    /// inside a tokio runtime, so a direct `block_on` would be fine; but once
    /// the P2 `configure` command lands this may be invoked from within the
    /// app's runtime, where a nested `block_on` panics with "Cannot start a
    /// runtime from within a runtime" (P1-U7 latent finding). Running on a
    /// separate thread removes that ambient runtime entirely, so it is safe
    /// from either context. The join is bounded because `exit_flush` itself
    /// times out at `budget`.
    pub(crate) fn run_exit_flush(budget: Duration) {
        let Some(mgr) = global_manager() else {
            return;
        };
        if !mgr.is_configured() {
            return;
        }
        let worker = std::thread::spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    log::warn!("exit flush: could not build runtime: {e}");
                    return;
                }
            };
            runtime.block_on(async {
                if let Err(e) = mgr.exit_flush(budget).await {
                    log::warn!("exit flush: {e}");
                }
            });
        });
        // Bounded by `exit_flush`'s own timeout; a join error (worker panic)
        // must not propagate onto the shutdown path.
        if worker.join().is_err() {
            log::warn!("exit flush: worker thread panicked");
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::{Mutex, OnceLock};
        use std::time::{Duration, Instant};

        use crate::sync::{Credentials, SyncManager, SyncSettings};

        /// Serializes the tests that install the process-global manager.
        fn serial() -> std::sync::MutexGuard<'static, ()> {
            static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
            LOCK.get_or_init(|| Mutex::new(()))
                .lock()
                .unwrap_or_else(|e| e.into_inner())
        }

        /// The measured Pixel 10a case: with ~2 GB reported available, the
        /// 24 MP foreground NEF fits but the 100 MP 3FR neighbour (whose GPU
        /// develop peaked past 4 GB RSS and got the app killed) does not.
        #[test]
        fn develop_fits_uses_measured_bytes_per_pixel() {
            let available = 1_992_764u64 * 1024;
            assert!(super::develop_fits(6048 * 4032, available));
            assert!(!super::develop_fits(11656 * 8742, available));
            assert!(!super::develop_fits(u64::MAX, available), "no overflow");
        }

        /// A manager configured against an unreachable endpoint with nothing
        /// queued: `exit_flush` returns quickly (empty drain) and, even if it
        /// touched the network, is hard-bounded by its own timeout.
        fn configured() -> std::sync::Arc<SyncManager> {
            let root = tempfile::tempdir().expect("root");
            let state = tempfile::tempdir().expect("state");
            // Keep the state dir on disk for the lifetime of the test; the
            // manager opens a redb file under it.
            let root = root.keep();
            let state = state.keep();
            let mgr = SyncManager::new_inert();
            mgr.configure(
                SyncSettings {
                    enabled: true,
                    endpoint: "http://127.0.0.1:1".to_string(),
                    bucket: "exitflush-unit".to_string(),
                    region: "garage".to_string(),
                    ..SyncSettings::default()
                },
                Credentials {
                    access_key: "AKIATEST".to_string(),
                    secret_key: "secrettest".to_string(),
                },
                root,
                state,
            )
            .expect("configure");
            mgr
        }

        #[test]
        fn run_exit_flush_from_sync_context_returns_bounded() {
            let _g = serial();
            crate::sync::install_global_manager(configured());
            let start = Instant::now();
            super::run_exit_flush(Duration::from_millis(200));
            assert!(
                start.elapsed() < Duration::from_secs(8),
                "the exit-flush wrapper must return within its bound, got {:?}",
                start.elapsed()
            );
        }

        #[tokio::test]
        async fn run_exit_flush_within_a_tokio_runtime_does_not_panic() {
            let _g = serial();
            crate::sync::install_global_manager(configured());
            // Regression for the P1-U7 latent finding: invoking the exit-flush
            // wrapper from *inside* a tokio runtime must not panic with
            // "Cannot start a runtime from within a runtime".
            super::run_exit_flush(Duration::from_millis(200));
        }
    }
}
