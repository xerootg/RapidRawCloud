//! Low-RAM / Chromebook runtime profile.
//!
//! Keeps RapidRawCloud responsive within a couple of gigabytes of total system
//! memory (bare-metal Linux Chromebooks, ChromeOS Crostini containers, and
//! tight-memory devices):
//!
//! 1. **Proxy-first editing (§4.4):** editor loads prefer `<= 2560 px` linear-DNG
//!    smart previews (`.pxy.dng`, fetched on open from S3 if not already cached
//!    locally), even when the full-resolution RAW happens to be hydrated on
//!    disk. Export still renders from the full-resolution original
//!    (`!sync::hooks::is_proxy_image`).
//! 2. **Single-image decoded cache & no neighbor preloading:** `DecodedImageCache`
//!    capacity clamps to `1` with a `192 MiB` byte cap, and `preload_fits`
//!    returns `false` so the background RAW preloader never decodes neighbors
//!    or spawns its Rayon thread pool.
//! 3. **Smaller GPU & CPU working sets:** editor preview resolution caps at
//!    `1280 px` (halving the five full-frame float textures per `GpuImageEntry`
//!    compared to `1920 px`), thumbnail workers cap at `2` threads, the
//!    `ThumbnailSource` cache caps at `1` entry / `32 MiB`, LUT caches shrink
//!    from `320 MiB` to `48 MiB`, and `MemoryBudget` reserves `35%` of total
//!    RAM instead of `60%`.
//! 4. **Eager editor teardown on return to Library:** leaving the editor drops
//!    `original_image`, `decoded_image_cache`, `gpu_image_cache`,
//!    `gpu_processor`, stage caches, and WebKit preview blobs immediately.
//! 5. **WebKit2GTK `CacheModel::DocumentViewer` (Linux):** disables WebKit's
//!    dead decoded-image bitmap cache and multi-page back/forward cache so
//!    scrolling a large thumbnail grid does not hoard hundreds of megabytes in
//!    `WebKitWebProcess`.

#![cfg(feature = "sync")]

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};

use tauri::Manager;

use crate::adjustments::lut_processing::{
    LUT_CACHE_BUDGET_BYTES, LutCache, SWATCH_LUT_CACHE_BUDGET_BYTES,
};
use crate::app::settings::AppSettings;
use crate::app::state::{AppState, LoadedImage};

/// Auto-enable Low-RAM mode on any system with `<= 6 GiB` total RAM (covers
/// 2 GB / 4 GB machines and typical 8 GB ChromeOS Crostini guests whose VM gets
/// ~6 GiB).
pub const LOW_MEM_AUTO_MAX_RAM_BYTES: u64 = 6 * 1024 * 1024 * 1024;

/// On detected Chromebook / Crostini hardware, auto-enable up to `8 GiB` total
/// RAM because the iGPU, Wayland compositor, and host OS share system memory.
pub const CHROMEBOOK_AUTO_MAX_RAM_BYTES: u64 = 8 * 1024 * 1024 * 1024;

pub const LOW_MEM_IMAGE_CACHE_CAPACITY: usize = 1;
pub const LOW_MEM_DECODED_CACHE_BUDGET_BYTES: usize = 192 * 1024 * 1024;
pub const LOW_MEM_PREVIEW_RESOLUTION: u32 = 1280;
pub const LOW_MEM_THUMBNAIL_THREADS: usize = 2;
pub const LOW_MEM_THUMBNAIL_SOURCE_ENTRIES: usize = 1;
pub const LOW_MEM_THUMBNAIL_SOURCE_BYTES: usize = 32 << 20;
pub const LOW_MEM_LUT_CACHE_BYTES: usize = 32 * 1024 * 1024;
pub const LOW_MEM_SWATCH_LUT_BYTES: usize = 16 * 1024 * 1024;
pub const LOW_MEM_BUDGET_FRACTION: f64 = 0.35;

/// Tri-state process cache: `0 = Uninitialized` (falls back to hardware
/// auto-detection), `1 = Off`, `2 = On`.
const STATE_UNINIT: u8 = 0;
const STATE_OFF: u8 = 1;
const STATE_ON: u8 = 2;

static ACTIVE_STATE: AtomicU8 = AtomicU8::new(STATE_UNINIT);
static APPLIED_LUT_STATE: AtomicU8 = AtomicU8::new(STATE_UNINIT);

#[derive(Clone, Copy, Debug, Default)]
struct EditorSessionGate {
    active: u64,
    closed_through: u64,
}

impl EditorSessionGate {
    fn try_enter(&mut self, session_id: Option<u64>) -> bool {
        if let Some(sid) = session_id {
            if sid <= self.closed_through || sid < self.active {
                return false;
            }
            self.active = sid;
        }
        true
    }

    fn can_publish(&self, session_id: Option<u64>) -> bool {
        match session_id {
            Some(sid) => sid > self.closed_through && sid >= self.active,
            None => true,
        }
    }

    /// Records a leave for `session_id` and returns `true` when editor buffers
    /// should be torn down (`false` when a newer session `> session_id` is
    /// already active).
    fn note_leave(&mut self, session_id: Option<u64>) -> bool {
        if let Some(sid) = session_id {
            self.closed_through = self.closed_through.max(sid);
            if self.active > sid {
                return false;
            }
        }
        true
    }
}

/// Serializes `load_image` entry, `original_image` publication, and Low-RAM
/// `leave_editor` teardown so:
/// 1. an unawaited `leave_editor` from session `N` cannot clear a newly opened
///    session `N + 1`; and
/// 2. leaving session `N` cancels any in-flight `load_image` for `<= N` and
///    prevents it from restoring buffers after teardown.
static EDITOR_SESSION_GATE: Mutex<EditorSessionGate> = Mutex::new(EditorSessionGate {
    active: 0,
    closed_through: 0,
});

#[derive(Clone, Copy, Debug)]
struct SystemMemoryFacts {
    total_ram_bytes: u64,
    is_chromebook_or_crostini: bool,
}

/// Pure Chromebook / ChromeOS Crostini classifier from probed Linux markers.
pub fn detect_chromebook_or_crostini_from(
    cros_milestone_exists: bool,
    sommelier_env: bool,
    product_name: Option<&str>,
    sys_vendor: Option<&str>,
    board_vendor: Option<&str>,
) -> bool {
    if cros_milestone_exists || sommelier_env {
        return true;
    }
    let eq_ci = |opt: Option<&str>, expected: &str| {
        opt.map(str::trim)
            .is_some_and(|s| s.eq_ignore_ascii_case(expected))
    };
    eq_ci(product_name, "crosvm") || eq_ci(sys_vendor, "google") || eq_ci(board_vendor, "google")
}

/// Pure auto-enable rule from probed system RAM and Chromebook markers.
pub fn should_auto_enable(total_ram_bytes: u64, is_chromebook_or_crostini: bool) -> bool {
    if total_ram_bytes == 0 {
        return false;
    }
    total_ram_bytes <= LOW_MEM_AUTO_MAX_RAM_BYTES
        || (is_chromebook_or_crostini && total_ram_bytes <= CHROMEBOOK_AUTO_MAX_RAM_BYTES)
}

fn probe_system_facts() -> SystemMemoryFacts {
    let total_ram_bytes = match sysinfo::System::new() {
        Ok(mut sys) => {
            sys.refresh_memory();
            sys.total_memory()
        }
        Err(_) => 0,
    };

    #[cfg(target_os = "linux")]
    let is_chromebook_or_crostini = {
        let read_dmi = |name: &str| -> Option<String> {
            std::fs::read_to_string(std::path::Path::new("/sys/class/dmi/id").join(name)).ok()
        };
        let product = read_dmi("product_name");
        let sys_vendor = read_dmi("sys_vendor");
        let board_vendor = read_dmi("board_vendor");
        detect_chromebook_or_crostini_from(
            std::path::Path::new("/dev/.cros_milestone").exists(),
            std::env::var_os("SOMMELIER_VERSION").is_some(),
            product.as_deref(),
            sys_vendor.as_deref(),
            board_vendor.as_deref(),
        )
    };

    #[cfg(not(target_os = "linux"))]
    let is_chromebook_or_crostini = false;

    SystemMemoryFacts {
        total_ram_bytes,
        is_chromebook_or_crostini,
    }
}

/// Whether hardware auto-detection selects Low-RAM mode on this device.
pub fn auto_detected() -> bool {
    static FACTS: OnceLock<SystemMemoryFacts> = OnceLock::new();
    let facts = FACTS.get_or_init(probe_system_facts);
    should_auto_enable(facts.total_ram_bytes, facts.is_chromebook_or_crostini)
}

/// Resolves an explicit user setting (`Some(true)` / `Some(false)`) or `None`
/// (automatic detection).
pub fn effective_for_setting(setting: Option<bool>) -> bool {
    setting.unwrap_or_else(auto_detected)
}

/// Whether Low-RAM mode is currently active in this process.
pub fn is_active() -> bool {
    match ACTIVE_STATE.load(Ordering::Relaxed) {
        STATE_ON => true,
        STATE_OFF => false,
        _ => auto_detected(),
    }
}

/// Overrides the active flag directly (used by [`apply_profile`] and tests).
pub fn set_active(active: bool) {
    ACTIVE_STATE.store(if active { STATE_ON } else { STATE_OFF }, Ordering::Relaxed);
}

pub fn decoded_cache_budget_bytes(default_bytes: usize) -> usize {
    if is_active() {
        default_bytes.min(LOW_MEM_DECODED_CACHE_BUDGET_BYTES)
    } else {
        default_bytes
    }
}

pub fn effective_preview_resolution(configured: u32) -> u32 {
    if is_active() {
        configured.min(LOW_MEM_PREVIEW_RESOLUTION)
    } else {
        configured
    }
}

pub fn effective_thumbnail_threads(configured: usize) -> usize {
    if is_active() {
        configured.clamp(1, LOW_MEM_THUMBNAIL_THREADS)
    } else {
        configured
    }
}

pub fn thumbnail_worker_enabled(worker_index: usize, configured: usize) -> bool {
    worker_index == 0 || worker_index < effective_thumbnail_threads(configured)
}

pub fn thumbnail_source_cache_limits(defaults: (usize, usize)) -> (usize, usize) {
    if is_active() {
        (
            defaults.0.min(LOW_MEM_THUMBNAIL_SOURCE_ENTRIES),
            defaults.1.min(LOW_MEM_THUMBNAIL_SOURCE_BYTES),
        )
    } else {
        defaults
    }
}

pub fn lut_cache_budgets(defaults: (usize, usize)) -> (usize, usize) {
    if is_active() {
        (
            defaults.0.min(LOW_MEM_LUT_CACHE_BYTES),
            defaults.1.min(LOW_MEM_SWATCH_LUT_BYTES),
        )
    } else {
        defaults
    }
}

pub fn memory_budget_fraction(default_fraction: f64) -> f64 {
    if is_active() {
        default_fraction.min(LOW_MEM_BUDGET_FRACTION)
    } else {
        default_fraction
    }
}

/// Applies the Low-RAM profile from `settings` onto live [`AppState`] caches
/// and (on Linux) WebKit2GTK's `CacheModel`. Safe to call at startup and on
/// every `save_settings`.
pub fn apply_profile(app: &tauri::AppHandle, settings: &AppSettings) {
    let active = effective_for_setting(settings.sync.low_memory_mode);
    set_active(active);

    if let Some(state) = app.try_state::<AppState>() {
        state
            .memory_budget
            .set_fraction_of_total_ram(memory_budget_fraction(0.6));

        let desired_cap = if active {
            LOW_MEM_IMAGE_CACHE_CAPACITY
        } else {
            settings.image_cache_size.unwrap_or(5) as usize
        };
        state
            .decoded_image_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_capacity(desired_cap);

        let target_lut_state = if active { STATE_ON } else { STATE_OFF };
        if APPLIED_LUT_STATE.swap(target_lut_state, Ordering::Relaxed) != target_lut_state {
            let (lut_budget, swatch_budget) =
                lut_cache_budgets((LUT_CACHE_BUDGET_BYTES, SWATCH_LUT_CACHE_BUDGET_BYTES));
            *state.lut_cache.lock().unwrap_or_else(|e| e.into_inner()) = LutCache::new(lut_budget);
            *state
                .swatch_lut_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = LutCache::new(swatch_budget);
        }

        if active {
            let (max_entries, _) = thumbnail_source_cache_limits((usize::MAX, usize::MAX));
            let mut thumb_cache = state
                .thumbnail_source_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            while thumb_cache.len() > max_entries {
                let Some(key) = thumb_cache.keys().next().cloned() else {
                    break;
                };
                thumb_cache.remove(&key);
            }
        }

        // Wake parked thumbnail workers when Low-RAM mode is toggled off (or
        // re-evaluate concurrency when toggled on).
        state.thumbnail_manager.cvar.notify_all();
    }

    #[cfg(target_os = "linux")]
    apply_webkit_cache_model(app, active);
}

#[cfg(target_os = "linux")]
fn apply_webkit_cache_model(app: &tauri::AppHandle, low_memory: bool) {
    use webkit2gtk::{CacheModel, WebContext, WebContextExt, WebViewExt};

    let model = if low_memory {
        CacheModel::DocumentViewer
    } else {
        CacheModel::DocumentBrowser
    };
    if gtk::is_initialized_main_thread()
        && let Some(ctx) = WebContext::default()
    {
        ctx.set_cache_model(model);
    }
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.with_webview(move |wv| {
            if let Some(ctx) = wv.inner().context() {
                ctx.set_cache_model(model);
            }
        });
    }
}

/// Admits a new `load_image` invocation under `EDITOR_SESSION_GATE` and returns
/// its generation token, or rejects immediately if `session_id` was already
/// superseded or closed by [`release_editor_memory`].
pub fn begin_editor_load(state: &AppState, session_id: Option<u64>) -> Result<usize, String> {
    let mut gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.try_enter(session_id) {
        return Err("Load cancelled".to_string());
    }
    Ok(state.load_image_generation.fetch_add(1, Ordering::SeqCst) + 1)
}

/// Publishes `loaded` into `state.original_image` under `EDITOR_SESSION_GATE`,
/// verifying that neither `load_image_generation` nor `session_id` has been
/// invalidated by a newer load or [`release_editor_memory`].
pub fn publish_loaded_image(
    state: &AppState,
    session_id: Option<u64>,
    my_generation: usize,
    loaded: LoadedImage,
) -> Result<(), String> {
    let gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.can_publish(session_id)
        || state.load_image_generation.load(Ordering::SeqCst) != my_generation
    {
        if is_active() {
            state
                .decoded_image_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        }
        return Err("Load cancelled".to_string());
    }
    *state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(loaded);
    Ok(())
}

fn clear_editor_buffers_locked(state: &AppState) {
    // Cancel any in-flight `load_image` / `load_image_from_proxy` so it cannot
    // repopulate caches after teardown.
    state.load_image_generation.fetch_add(1, Ordering::SeqCst);
    *state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;
    state
        .decoded_image_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    crate::render::cache_utils::clear_source_caches(state);
    *state
        .gpu_processor
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;
    state
        .patch_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    state
        .thumbnail_source_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();

    if let Some(context) = state
        .gpu_context
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        && let Some(display) = context
            .display
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
    {
        display.drop_pending_frame();
        display.original_texture = None;
        display.edited_view = None;
        display.frame = None;
        display.current_bind_group = None;
        display.content_key = None;
        display.rect_key = None;
        display.pending_rect = None;
    }
}

/// Drops resident editor CPU float images, GPU float textures, compute
/// ping-pong processor buffers, stage caches, and WgpuDisplay texture views
/// when returning from the Editor to the Library under Low-RAM mode, guarded by
/// `editor_session_id` so a delayed leave cannot wipe a newer editor open.
pub fn release_editor_memory(app: &tauri::AppHandle, editor_session_id: Option<u64>) {
    let mut gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.note_leave(editor_session_id) {
        return;
    }
    if !is_active() {
        return;
    }
    if let Some(state) = app.try_state::<AppState>() {
        clear_editor_buffers_locked(&state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1024 * 1024 * 1024;

    #[test]
    fn auto_enable_triggers_on_low_ram_and_chromebook_hardware() {
        assert!(!should_auto_enable(0, false));
        assert!(should_auto_enable(2 * GIB, false));
        assert!(should_auto_enable(4 * GIB, false));
        assert!(should_auto_enable(6 * GIB, false));
        assert!(!should_auto_enable(8 * GIB, false));
        assert!(should_auto_enable(8 * GIB, true));
        assert!(!should_auto_enable(16 * GIB, true));
    }

    #[test]
    fn chromebook_markers_cover_crostini_and_coreboot() {
        assert!(detect_chromebook_or_crostini_from(
            true, false, None, None, None
        ));
        assert!(detect_chromebook_or_crostini_from(
            false, true, None, None, None
        ));
        assert!(detect_chromebook_or_crostini_from(
            false,
            false,
            Some("crosvm\n"),
            None,
            None
        ));
        assert!(detect_chromebook_or_crostini_from(
            false,
            false,
            Some("Eve"),
            Some("Google\n"),
            None
        ));
        assert!(!detect_chromebook_or_crostini_from(
            false,
            false,
            Some("Laptop 13"),
            Some("Framework"),
            Some("Framework")
        ));
    }

    #[test]
    fn profile_clamps_budgets_only_when_active() {
        let prev = ACTIVE_STATE.load(Ordering::Relaxed);
        set_active(true);
        assert_eq!(effective_preview_resolution(1920), 1280);
        assert_eq!(effective_preview_resolution(1024), 1024);
        assert_eq!(effective_thumbnail_threads(4), 2);
        assert_eq!(
            decoded_cache_budget_bytes(2 * 1024 * 1024 * 1024),
            LOW_MEM_DECODED_CACHE_BUDGET_BYTES
        );
        assert_eq!(
            thumbnail_source_cache_limits((8, 256 << 20)),
            (
                LOW_MEM_THUMBNAIL_SOURCE_ENTRIES,
                LOW_MEM_THUMBNAIL_SOURCE_BYTES
            )
        );

        set_active(false);
        assert_eq!(effective_preview_resolution(1920), 1920);
        assert_eq!(effective_thumbnail_threads(4), 4);
        assert!(thumbnail_worker_enabled(3, 4));
        assert_eq!(
            decoded_cache_budget_bytes(2 * 1024 * 1024 * 1024),
            2 * 1024 * 1024 * 1024
        );

        set_active(true);
        assert!(thumbnail_worker_enabled(0, 4));
        assert!(thumbnail_worker_enabled(1, 4));
        assert!(!thumbnail_worker_enabled(2, 4));
        assert!(!thumbnail_worker_enabled(3, 4));
        ACTIVE_STATE.store(prev, Ordering::Relaxed);
    }

    #[test]
    fn editor_session_gate_prevents_stale_leave_and_blocks_closed_in_flight_loads() {
        let mut gate = EditorSessionGate::default();
        // Session 1 enters and starts loading.
        assert!(gate.try_enter(Some(1)));
        assert!(gate.can_publish(Some(1)));

        // Leaving session 1 tears down buffers and invalidates any in-flight publish for session 1.
        assert!(gate.note_leave(Some(1)));
        assert!(!gate.can_publish(Some(1)));
        assert!(!gate.try_enter(Some(1)));

        // Fast reopen: session 3 enters BEFORE session 2's unawaited leave IPC arrives!
        assert!(gate.try_enter(Some(3)));
        assert!(
            !gate.note_leave(Some(2)),
            "delayed leave from session 2 must not tear down session 3"
        );
        assert!(gate.can_publish(Some(3)));
        assert!(!gate.can_publish(Some(2)));
    }
}
