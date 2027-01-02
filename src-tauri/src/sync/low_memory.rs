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

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use image::DynamicImage;

use tauri::Manager;

use crate::adjustments::lut_processing::{
    LUT_CACHE_BUDGET_BYTES, LutCache, SWATCH_LUT_CACHE_BUDGET_BYTES,
};
use crate::app::settings::AppSettings;
use crate::app::state::{AppState, LoadedImage};
use crate::render::cache_utils::{DecodeFingerprint, DecodedImageCache};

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

/// `load_image_generation` value left behind by the most recent Low-RAM editor
/// teardown ([`clear_editor_buffers_locked`]), or `0` when none has run yet
/// (the counter starts at `0` and every teardown bumps it first, so a real
/// teardown generation is never `0`). While the live counter still equals this
/// value no `load_image` has started since the teardown, which is what lets
/// [`sweep_after_preview_job`] tell "the editor is torn down" apart from "a
/// newer load is in progress". Written and compared under
/// `EDITOR_SESSION_GATE`.
static TEARDOWN_GENERATION: AtomicUsize = AtomicUsize::new(0);

/// Address of the decoded frame the editor itself holds (`Arc::as_ptr` of
/// `LoadedImage::image`), or `0` when there is none. It is what lets the
/// strict `DecodedImageCache` trim ([`enforce_decoded_cache_limits`]) tell the
/// one entry that costs no memory, because the editor shares its `Arc`, from
/// every other entry. Lifecycle: cleared when a load is admitted
/// ([`begin_editor_load`]; the previous image is dropped there), set to the
/// frame an editor load is about to cache ([`insert_decoded_unless_cancelled`],
/// before the insert so the trim inside it already sees it), set again to
/// whatever is published ([`publish_loaded_image`]; a smart preview is not in
/// the cache, so nothing matches), and cleared by the teardown. A stale value
/// can only keep an entry upstream would have kept anyway.
static OPEN_IMAGE_PTR: AtomicUsize = AtomicUsize::new(0);

/// How often, and for how long at most, a teardown waits for renders that
/// still hold the closed image before its final sweep (see
/// [`sweep_when_stragglers_finish`]).
const STRAGGLER_POLL: Duration = Duration::from_millis(50);
const STRAGGLER_WAIT_MAX: Duration = Duration::from_secs(30);

/// Session IDs sent by the webview are encoded as
/// `webview_epoch * SESSION_EPOCH_STRIDE + local_seq`. Each webview boot/reload
/// negotiates a fresh `webview_epoch` via [`next_editor_session_epoch`], which
/// raises `closed_through` and `active` to `epoch * SESSION_EPOCH_STRIDE` so
/// stray requests from a pre-reload webview are rejected while the reloaded
/// webview's fresh `local_seq = 1..` IDs are admitted immediately.
pub const SESSION_EPOCH_STRIDE: u64 = 1 << 20;

#[derive(Clone, Copy, Debug, Default)]
struct EditorSessionGate {
    epoch: u64,
    active: u64,
    closed_through: u64,
    active_session: Option<u64>,
    published_session: Option<u64>,
}

impl EditorSessionGate {
    fn next_epoch(&mut self) -> u64 {
        let min_next = (self.active.max(self.closed_through) / SESSION_EPOCH_STRIDE) + 1;
        self.epoch = self.epoch.saturating_add(1).max(min_next);
        let floor = self.epoch.saturating_mul(SESSION_EPOCH_STRIDE);
        self.closed_through = self.closed_through.max(floor);
        self.active = self.active.max(floor);
        self.active_session = None;
        self.published_session = None;
        self.epoch
    }

    fn try_enter(&mut self, session_id: Option<u64>) -> bool {
        if let Some(sid) = session_id {
            if sid <= self.closed_through || sid < self.active {
                return false;
            }
            self.active = sid;
        }
        self.active_session = session_id;
        true
    }

    fn can_publish(&self, session_id: Option<u64>) -> bool {
        match session_id {
            Some(sid) => sid > self.closed_through && sid >= self.active,
            None => true,
        }
    }

    fn owns_published_image(&self, session_id: Option<u64>) -> bool {
        match session_id {
            Some(sid) => self.can_publish(Some(sid)) && self.published_session == Some(sid),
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
        self.published_session = None;
        true
    }
}

/// Serializes `load_image` entry (admission **and** its reset of the shared
/// image and caches), video frame admission, `original_image` publication
/// (image loads and video frames alike), and Low-RAM `leave_editor` teardown
/// so:
/// 1. an unawaited `leave_editor` from session `N` cannot clear a newly opened
///    session `N + 1`;
/// 2. leaving session `N` cancels any in-flight `load_image`, `video_seek` or
///    `video_install_frame` for `<= N` and prevents it from restoring buffers
///    after teardown; and
/// 3. an older `load_image` invocation cannot reset what a newer one already
///    published.
static EDITOR_SESSION_GATE: Mutex<EditorSessionGate> = Mutex::new(EditorSessionGate {
    epoch: 0,
    active: 0,
    closed_through: 0,
    active_session: None,
    published_session: None,
});

/// Allocates a fresh webview session epoch when the frontend boots or reloads,
/// closing every session ID below `epoch * SESSION_EPOCH_STRIDE` and bumping
/// `load_image_generation` + `image_load_epoch` so in-flight work from the
/// previous webview instance cannot publish into the new one.
pub fn next_editor_session_epoch(state: &AppState) -> u64 {
    let mut gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let epoch = gate.next_epoch();
    state.load_image_generation.fetch_add(1, Ordering::SeqCst);
    state.image_load_epoch.fetch_add(1, Ordering::SeqCst);
    epoch
}

/// Reads the active webview session epoch without advancing it (used if a
/// secondary non-`"main"` window ever queries the command).
pub fn current_editor_session_epoch() -> u64 {
    EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .epoch
}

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

pub fn admit_thumbnail_source(entry_bytes: usize, max_entries: usize, max_bytes: usize) -> bool {
    if is_active() {
        max_entries > 0 && entry_bytes <= max_bytes
    } else {
        max_entries > 0
    }
}

/// Drops the oldest entries of an oldest-first cache until it holds at most
/// `max_entries` entries and at most `max_bytes` bytes in total. Unlike
/// upstream's `DecodedImageCache::evict`, neither "newest" nor the `current`
/// path is exempt: an entry that is over `max_bytes` by itself is dropped too.
///
/// The only entry kept regardless is the first one `shared` reports as held
/// elsewhere (the frame the editor has open). Dropping it would free nothing,
/// because the other holder keeps the buffer alive, and would make every
/// later lookup of the open image decode a second full frame next to it. It
/// counts against `max_entries` (so with the Low-RAM cap of one entry nothing
/// else is cached beside it) but not against `max_bytes`, and ends up newest.
fn trim_oldest_to_limits<T>(
    items: &mut Vec<T>,
    max_entries: usize,
    max_bytes: usize,
    byte_size: impl Fn(&T) -> usize,
    shared: impl Fn(&T) -> bool,
) {
    let kept = items.iter().position(shared).map(|pos| items.remove(pos));
    let max_entries = max_entries.saturating_sub(usize::from(kept.is_some()));
    let excess = items.len().saturating_sub(max_entries);
    items.drain(..excess);
    let mut total: usize = items.iter().map(&byte_size).sum();
    while total > max_bytes && !items.is_empty() {
        total -= byte_size(&items.remove(0));
    }
    items.extend(kept);
}

/// Whether a cache entry's frame (`entry_ptr`, `0` for a compacted entry) is
/// the one the editor holds (`open_ptr`, `0` for none).
fn shares_open_image(open_ptr: usize, entry_ptr: usize) -> bool {
    open_ptr != 0 && entry_ptr == open_ptr
}

/// Hard-enforces the Low-RAM `DecodedImageCache` limits (`1` entry,
/// `192 MiB`) after upstream's own eviction pass. Upstream never evicts the
/// newest entry nor the `current` (editor) path, which is right for a
/// multi-gigabyte budget but lets one oversized decoded RAW (a 24 MP
/// `Rgb32F` frame is ~290 MiB), or the protected current entry plus a newer
/// one, stay resident past the cap. Under Low-RAM mode neither exemption
/// holds. What is kept instead is decided by identity, not by path: the entry
/// whose frame is the one the editor holds ([`OPEN_IMAGE_PTR`], compared with
/// `image_ptr`, the entry's `Arc::as_ptr` or `0` for a compacted entry). That
/// entry shares its `Arc` with `AppState::original_image`, so it is free to
/// keep, and dropping it made the AI job's `decode_source` and every
/// `get_or_decode_pristine` caller decode the open image a second time. A
/// `current` entry the editor does not hold (a full decode cached while a
/// smart preview is open, or one left by a load that never published) is
/// trimmed like any other. Runs on every admission, on `promote` and on
/// `set_capacity` (so also when [`apply_profile`] turns the mode on). No-op
/// when Low-RAM mode is off.
pub fn enforce_decoded_cache_limits<T>(
    capacity: usize,
    default_budget_bytes: usize,
    items: &mut Vec<T>,
    byte_size: impl Fn(&T) -> usize,
    image_ptr: impl Fn(&T) -> usize,
) {
    if is_active() {
        let open = OPEN_IMAGE_PTR.load(Ordering::SeqCst);
        trim_oldest_to_limits(
            items,
            capacity.min(LOW_MEM_IMAGE_CACHE_CAPACITY),
            default_budget_bytes.min(LOW_MEM_DECODED_CACHE_BUDGET_BYTES),
            byte_size,
            |entry| shares_open_image(open, image_ptr(entry)),
        );
    }
}

/// Brings an existing `thumbnail_source_cache` under `(max_entries,
/// max_bytes)`: first drops every entry that is over `max_bytes` by itself
/// (the insert path in `library/thumbnails.rs` would never have admitted it
/// under these limits, and a cache hit never re-checks size, so it would
/// otherwise be served indefinitely), then drops arbitrary entries until both
/// the entry count and the byte total fit — the same rule the insert path
/// applies.
fn trim_thumbnail_sources<V>(
    cache: &mut HashMap<String, V>,
    max_entries: usize,
    max_bytes: usize,
    byte_size: impl Fn(&V) -> usize,
) {
    cache.retain(|_, entry| byte_size(entry) <= max_bytes);
    let mut total: usize = cache.values().map(&byte_size).sum();
    while cache.len() > max_entries || total > max_bytes {
        let Some(key) = cache.keys().next().cloned() else {
            break;
        };
        total -= cache.remove(&key).map_or(0, |entry| byte_size(&entry));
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

        if active {
            state.image_preloader.cancel_preloads(false);
        }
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
            let (max_entries, max_bytes) = thumbnail_source_cache_limits((usize::MAX, usize::MAX));
            let mut thumb_cache = state
                .thumbnail_source_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            trim_thumbnail_sources(&mut thumb_cache, max_entries, max_bytes, |entry| {
                entry.image.as_bytes().len()
            });
        }

        // Wake parked thumbnail workers when Low-RAM mode is toggled off (or
        // re-evaluate concurrency when toggled on). Hold the queue mutex so the
        // notification cannot land between a worker's enabled check and wait.
        {
            let _queue = state
                .thumbnail_manager
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            state.thumbnail_manager.cvar.notify_all();
        }
    }

    #[cfg(target_os = "linux")]
    apply_webkit_cache_model(app, active);
}

/// Applies the Low-RAM WebKit cache model to the `"main"` window once it
/// exists (Wry creates a separate `WebContext` per webview on Linux, so the
/// early pre-worker `apply_profile` call only updates `WebContext::default()`).
pub fn apply_main_window_profile(app: &tauri::AppHandle, settings: &AppSettings) {
    let active = effective_for_setting(settings.sync.low_memory_mode);
    set_active(active);
    #[cfg(target_os = "linux")]
    apply_webkit_cache_model(app, active);
    #[cfg(not(target_os = "linux"))]
    let _ = app;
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

/// Enters `session_id` on `gate` and, only if it is admitted, runs `reset`
/// **while still holding the gate**, returning the generation `reset` hands
/// back. Admission and reset have to be one step: when the gate was released
/// in between, load A could be admitted, pause, let a newer load B be
/// admitted, reset and publish on another executor thread, and then resume
/// and erase B's image and render caches before noticing (at its next
/// generation check) that it had been superseded. Under the gate the resets
/// happen in admission order, and a publication
/// ([`publish_loaded_image`], [`install_video_frame`]) can only follow the
/// newest one.
fn admit_load<T>(
    gate: &Mutex<EditorSessionGate>,
    session_id: Option<u64>,
    reset: impl FnOnce() -> T,
) -> Result<T, String> {
    let mut gate = gate.lock().unwrap_or_else(|e| e.into_inner());
    if !gate.try_enter(session_id) {
        return Err("Load cancelled".to_string());
    }
    gate.published_session = None;
    Ok(reset())
}

fn clear_open_image_ptr_and_trim_cache(cache: &Mutex<DecodedImageCache>, strict: bool) {
    let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
    OPEN_IMAGE_PTR.store(0, Ordering::SeqCst);
    if strict {
        cache.set_capacity(LOW_MEM_IMAGE_CACHE_CAPACITY);
    }
}

/// Admits a new `load_image` invocation under `EDITOR_SESSION_GATE`, claims the
/// `image_preloader` active load guard and resets the editor for it (generation
/// and epoch bump, previous image, render and patch caches:
/// `sync::hooks::reset_editor_for_load`) under that same lock, and returns its
/// `(generation, preload_guard)` pair. Rejects immediately, before touching
/// `image_preloader` or any editor buffer, if `session_id` was already
/// superseded or closed by [`release_editor_memory`].
pub fn begin_editor_load<'a>(
    state: &'a AppState,
    source_path_str: &str,
    session_id: Option<u64>,
) -> Result<(usize, crate::decode::image_preload::LoadGuard<'a>), String> {
    admit_load(&EDITOR_SESSION_GATE, session_id, || {
        let out = crate::sync::hooks::reset_editor_for_load(state, source_path_str);
        // Advance `load_image_generation` FIRST (inside `reset_editor_for_load`),
        // then clear `OPEN_IMAGE_PTR` and trim `decoded_image_cache` while
        // holding the cache insertion lock so an older decode that passed
        // `token_cancelled` before the bump cannot leave its abandoned frame
        // protected in `OPEN_IMAGE_PTR`.
        clear_open_image_ptr_and_trim_cache(&state.decoded_image_cache, is_active());
        out
    })
}

std::thread_local! {
    static VIDEO_INSTALL_DECODE_TOKEN: std::cell::RefCell<Option<(Arc<AtomicUsize>, usize)>> =
        const { std::cell::RefCell::new(None) };
}

/// RAII thread-local scope binding nested `get_or_decode_pristine(..., None)`
/// still decodes during `video_install_frame`'s synchronous `render_still` pass
/// to `AppState::image_load_epoch == load_epoch`.
pub struct VideoFrameDecodeScope {
    prev: Option<(Arc<AtomicUsize>, usize)>,
}

impl Drop for VideoFrameDecodeScope {
    fn drop(&mut self) {
        let prev = self.prev.take();
        VIDEO_INSTALL_DECODE_TOKEN.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

pub fn video_frame_decode_scope(
    app: &tauri::AppHandle,
    load_epoch: usize,
) -> VideoFrameDecodeScope {
    let token = app
        .try_state::<AppState>()
        .map(|state| (Arc::clone(&state.image_load_epoch), load_epoch));
    let prev = VIDEO_INSTALL_DECODE_TOKEN.with(|slot| slot.borrow_mut().replace_or(token));
    VideoFrameDecodeScope { prev }
}

trait ReplaceOr<T> {
    fn replace_or(&mut self, next: Option<T>) -> Option<T>;
}

impl<T> ReplaceOr<T> for Option<T> {
    fn replace_or(&mut self, next: Option<T>) -> Option<T> {
        std::mem::replace(self, next)
    }
}

pub fn effective_decode_cancel_token(
    _state: &AppState,
    cancel_token: Option<(Arc<AtomicUsize>, usize)>,
) -> Option<(Arc<AtomicUsize>, usize)> {
    cancel_token.or_else(|| VIDEO_INSTALL_DECODE_TOKEN.with(|slot| slot.borrow().clone()))
}

/// Enters `session_id` on `gate` for a video frame command, or returns an
/// error when the session was already closed or superseded. The caller then
/// reads `epoch`, still under the gate, as the token the frame's install must
/// match ([`begin_video_frame`]).
///
/// That token is what carries the session to the install. Every event that can
/// invalidate a session after this point also bumps `epoch`, under the gate:
/// a Low-RAM leave that tears down ([`clear_editor_buffers_locked`]), a newer
/// `load_image` ([`begin_editor_load`]), and a newer session's first video
/// command (the bump below, taken when this call moves `active` forward).
/// "The epoch is unchanged" therefore implies "the session may still
/// publish", and [`install_video_frame`] checks the epoch under the same
/// gate. Commands of the session that is already active do not bump: as
/// upstream, successive seeks of one clip do not cancel each other.
fn admit_video_frame(
    gate: &mut EditorSessionGate,
    epoch: &AtomicUsize,
    photo_generation: &AtomicUsize,
    session_id: Option<u64>,
) -> Result<bool, String> {
    let previous = gate.active;
    let prev_session = gate.active_session;
    if !gate.try_enter(session_id) {
        return Err("Frame install cancelled".to_string());
    }
    let switched_session = gate.active != previous || prev_session != session_id;
    if switched_session {
        gate.published_session = None;
    }
    if gate.active != previous {
        epoch.fetch_add(1, Ordering::SeqCst);
        // Cancel any in-flight photo download/develop from the previous session
        // immediately rather than letting it run until this video frame installs.
        photo_generation.fetch_add(1, Ordering::SeqCst);
        return Ok(true);
    }
    Ok(false)
}

/// Whether a video frame admitted at `token` may still be installed. Only
/// meaningful while holding the gate `token` was issued under.
fn video_frame_current(epoch: &AtomicUsize, token: usize) -> bool {
    epoch.load(Ordering::SeqCst) == token
}

/// Admits a `video_seek` / `video_install_frame` command for its owning
/// editor session under `EDITOR_SESSION_GATE` (see [`admit_video_frame`]) and
/// returns the `image_load_epoch` token for [`install_video_frame`], read
/// with upstream's `current_load_epoch` before the gate is released. Without
/// a session (`None`) nothing is rejected here and only the epoch protects
/// the install, which still covers a frame that was in flight when the
/// project was closed, but not a command that starts after the leave.
pub fn begin_video_frame(app: &tauri::AppHandle, session_id: Option<u64>) -> Result<usize, String> {
    let mut gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let state = app.state::<AppState>();
    let bumped_photo_gen = admit_video_frame(
        &mut gate,
        &state.image_load_epoch,
        &state.load_image_generation,
        session_id,
    )?;
    if bumped_photo_gen {
        clear_open_image_ptr_and_trim_cache(&state.decoded_image_cache, is_active());
    }
    Ok(crate::video::commands::current_load_epoch(app))
}

/// Publishes a decoded video frame as the editor image under
/// `EDITOR_SESSION_GATE`. Upstream's `video::install_frame` compares the
/// epoch and then clears the render caches and writes `original_image`
/// without any lock shared with the teardown, and the teardown used to leave
/// `image_load_epoch` alone. A `video_seek` / `video_install_frame` that was
/// still decoding when a Low-RAM leave closed the project therefore put a
/// full float frame back into `original_image` after the teardown, and its
/// own generation bump hid that from [`sweep_after_preview_job`]. Holding the
/// gate across check and write, with the teardown bumping the epoch under the
/// same gate, closes that window; it also stops a frame admitted before a
/// newer `load_image` from clearing that load's caches. Returns whether the
/// frame was installed.
pub fn install_video_frame(state: &AppState, frame: LoadedImage, load_epoch: usize) -> bool {
    let mut gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !video_frame_current(&state.image_load_epoch, load_epoch) {
        return false;
    }
    let frame_ptr = Arc::as_ptr(&frame.image) as usize;
    let installed = crate::video::install_frame(state, frame, load_epoch);
    if installed {
        gate.published_session = gate.active_session;
        // The frame replaces whatever the editor held; it is not in
        // `decoded_image_cache`, so no entry is shared with the editor.
        OPEN_IMAGE_PTR.store(frame_ptr, Ordering::SeqCst);
    }
    installed
}

/// Publishes `loaded` into `state.original_image` under `EDITOR_SESSION_GATE`,
/// verifying that neither `load_image_generation` nor `session_id` has been
/// invalidated by a newer load or [`release_editor_memory`].
///
/// A cancelled publish leaves `decoded_image_cache` alone. Whatever is in it
/// by now is not this load's to remove: a teardown has already cleared it
/// (and [`insert_decoded_unless_cancelled`] refuses every insert from a load
/// it cancelled), and a newer load bumped the generation at admission, so the
/// only entries added since are that newer load's own. Clearing here threw
/// away the newer session's only cached decode and cost it a second full RAW
/// decode on its next lookup. An entry this load cached while it was still
/// live stays within the one-entry / 192 MiB cap: the newer load's `promote`
/// and insert run the strict trim, with [`OPEN_IMAGE_PTR`] no longer pointing
/// at it.
pub fn publish_loaded_image(
    state: &AppState,
    session_id: Option<u64>,
    my_generation: usize,
    loaded: LoadedImage,
) -> Result<(), String> {
    let mut gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.can_publish(session_id)
        || state.load_image_generation.load(Ordering::SeqCst) != my_generation
    {
        return Err("Load cancelled".to_string());
    }
    gate.published_session = session_id;
    OPEN_IMAGE_PTR.store(Arc::as_ptr(&loaded.image) as usize, Ordering::SeqCst);
    *state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(loaded);
    Ok(())
}

/// Validates under `EDITOR_SESSION_GATE` that `session_id` owns the currently
/// published `original_image` and `expected_path` (when supplied) matches it,
/// returning the `load_image_generation` captured atomically under that gate.
pub fn admit_editor_preview_job(
    state: &AppState,
    expected_path: Option<&str>,
    session_id: Option<u64>,
) -> Result<usize, String> {
    let gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.owns_published_image(session_id) {
        return Err("Superseded or worker failed".to_string());
    }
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

/// Atomically snapshots `(original_image, load_image_generation)` under
/// `EDITOR_SESSION_GATE` while verifying `session_id` owns the published image
/// and `expected_path` matches, so neither a closed session nor an unloaded
/// frontend cache-hit session can render another photo's buffer.
pub fn snapshot_editor_image(
    state: &AppState,
    expected_path: Option<&str>,
    session_id: Option<u64>,
) -> Result<(LoadedImage, usize), String> {
    let gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.owns_published_image(session_id) {
        return Err("Load cancelled".to_string());
    }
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

/// Atomically snapshots `(original_image, load_image_generation)` for a queued
/// preview worker job under `EDITOR_SESSION_GATE`, verifying `expected_session_id`,
/// `expected_generation`, and `expected_path`.
pub fn snapshot_preview_job_image(
    state: &AppState,
    expected_generation: Option<usize>,
    expected_path: Option<&str>,
    expected_session_id: Option<u64>,
) -> Result<(LoadedImage, usize), String> {
    let gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.owns_published_image(expected_session_id) {
        return Err("Superseded or worker failed".to_string());
    }
    let generation = state.load_image_generation.load(Ordering::SeqCst);
    if expected_generation.is_some_and(|g| g != generation) {
        return Err("Superseded or worker failed".to_string());
    }
    let loaded = state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .ok_or_else(|| "No original image loaded".to_string())?;
    if expected_path.is_some_and(|p| p != loaded.path) {
        return Err("Superseded or worker failed".to_string());
    }
    Ok((loaded, generation))
}

/// Atomically snapshots `(original_image.path, load_image_generation)` under
/// `EDITOR_SESSION_GATE` for secondary Viewer renders so a Viewer job never
/// captures an old photo's path paired with a newer load's generation.
pub fn snapshot_loaded_path_and_generation(state: &AppState) -> Option<(String, usize)> {
    let _gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let path = state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|loaded| loaded.path.clone())?;
    let generation = state.load_image_generation.load(Ordering::SeqCst);
    Some((path, generation))
}

/// Returns `true` while both `expected_generation` and `session_id` remain
/// live under `EDITOR_SESSION_GATE`. Must only be called when no render cache
/// or GPU display mutex is held (lock order: `EDITOR_SESSION_GATE` outermost).
pub fn can_publish_editor_render(
    state: &AppState,
    expected_generation: Option<usize>,
    session_id: Option<u64>,
) -> bool {
    if expected_generation.is_some_and(|g| state.load_image_generation.load(Ordering::SeqCst) != g)
    {
        return false;
    }
    let gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !gate.owns_published_image(session_id) {
        return false;
    }
    expected_generation.is_none_or(|g| state.load_image_generation.load(Ordering::SeqCst) == g)
}

/// Whether the cancel token a decode was started with (the shared
/// `load_image_generation` counter plus the generation the load was admitted
/// at) has been invalidated by a newer load or a Low-RAM teardown.
fn token_cancelled(cancel_token: &Option<(Arc<AtomicUsize>, usize)>) -> bool {
    cancel_token
        .as_ref()
        .is_some_and(|(tracker, generation)| tracker.load(Ordering::SeqCst) != *generation)
}

/// Inserts a finished decode into `cache` unless `strict` (Low-RAM mode) is
/// set and `cancel_token` was invalidated. The token is checked **while
/// holding the cache lock**: [`clear_editor_buffers_locked`] bumps both
/// `load_image_generation` and `image_load_epoch` before it takes this lock to
/// clear the cache, so an insert that still saw the old counter is always
/// followed by that clear, and an insert that lost the race sees the new
/// counter and is skipped. Only a live direct editor load (`is_editor_load`)
/// records its frame in [`OPEN_IMAGE_PTR`] first (ambient video-still tokens
/// cancel caching on epoch change without claiming `OPEN_IMAGE_PTR`). Returns
/// whether the entry was inserted.
#[allow(clippy::too_many_arguments)]
fn insert_decoded_unless_cancelled(
    cache: &Mutex<DecodedImageCache>,
    strict: bool,
    cancel_token: &Option<(Arc<AtomicUsize>, usize)>,
    is_editor_load: bool,
    path: String,
    fingerprint: DecodeFingerprint,
    image: Arc<DynamicImage>,
    exif: HashMap<String, String>,
) -> bool {
    let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
    if strict {
        if token_cancelled(cancel_token) {
            return false;
        }
        if is_editor_load && cancel_token.is_some() {
            OPEN_IMAGE_PTR.store(Arc::as_ptr(&image) as usize, Ordering::SeqCst);
        }
    }
    cache.insert(path, fingerprint, image, exif);
    true
}

/// Low-RAM replacement for upstream's `cache_pristine` at the end of
/// `get_or_decode_pristine`. A decode that finishes on the blocking pool after
/// [`release_editor_memory`] cleared `decoded_image_cache` (or after a newer
/// load / video session superseded it) must not put its buffer back:
/// `load_image` and `video_install_frame` abort when their counter changes, so
/// the full decoded frame would otherwise stay resident in the Library. The
/// decoded image is still returned to the caller, which drops it. With Low-RAM
/// mode off the insert is unconditional, as upstream.
pub fn cache_pristine(
    state: &AppState,
    path_str: String,
    fingerprint: Option<DecodeFingerprint>,
    image: DynamicImage,
    exif: HashMap<String, String>,
    cancel_token: &Option<(Arc<AtomicUsize>, usize)>,
    is_editor_load: bool,
) -> (Arc<DynamicImage>, HashMap<String, String>) {
    if !is_active() {
        return crate::decode::image_loader::cache_pristine(
            state,
            path_str,
            fingerprint,
            image,
            exif,
        );
    }
    let image = Arc::new(image);
    if let Some(fingerprint) = fingerprint {
        insert_decoded_unless_cancelled(
            &state.decoded_image_cache,
            true,
            cancel_token,
            is_editor_load,
            path_str,
            fingerprint,
            Arc::clone(&image),
            exif.clone(),
        );
    }
    (image, exif)
}

/// Tears the editor down and returns a weak handle to the frame it held, so
/// the caller can tell when the last render that captured it has finished
/// ([`sweep_when_stragglers_finish`]).
fn clear_editor_buffers_locked(state: &AppState) -> (Option<Weak<DynamicImage>>, bool) {
    // Cancel any in-flight `load_image` / `load_image_from_proxy` so it cannot
    // repopulate caches after teardown, and remember the generation so a
    // preview render that outlives the teardown can be swept afterwards.
    let teardown_generation = state.load_image_generation.fetch_add(1, Ordering::SeqCst) + 1;
    // Same for an in-flight `video_seek` / `video_install_frame`: its install
    // compares this epoch under the gate the caller holds
    // ([`install_video_frame`]), so a frame that finishes decoding after this
    // point is dropped instead of becoming `original_image` again.
    state.image_load_epoch.fetch_add(1, Ordering::SeqCst);
    TEARDOWN_GENERATION.store(teardown_generation, Ordering::SeqCst);
    state.image_preloader.cancel_preloads(true);
    let closed = state
        .original_image
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .map(|loaded| Arc::downgrade(&loaded.image));
    {
        let mut decoded_cache = state
            .decoded_image_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        OPEN_IMAGE_PTR.store(0, Ordering::SeqCst);
        decoded_cache.clear();
    }
    state
        .thumbnail_source_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    let cleared_viewer = clear_render_buffers(state);
    (closed, cleared_viewer)
}

fn clear_wgpu_display_frame(display: &mut crate::render::gpu::display::WgpuDisplay) {
    display.drop_pending_frame();
    display.original_texture = None;
    display.edited_view = None;
    display.frame = None;
    display.current_bind_group = None;
    display.content_key = None;
    display.rect_key = None;
    display.pending_rect = None;
}

fn reset_viewer_session_for_teardown(session: &mut crate::app::state::ViewerSession) {
    session.frame = None;
    session.shown = None;
    session.source = None;
}

fn notify_software_viewer_cleared(app: &tauri::AppHandle) {
    use tauri::Emitter;
    if app
        .get_webview_window(crate::platform::viewer_window::VIEWER_LABEL)
        .is_some()
    {
        let _ = app.emit_to(
            crate::platform::viewer_window::VIEWER_LABEL,
            "viewer-updated",
            (),
        );
    }
}

/// Drops everything a preview render writes: the per-target `CachedPreview` /
/// `GpuImageCache` slots, mask and stage caches, the compute processor, the
/// patch cache, both main and secondary Viewer `WgpuDisplay` textures, and the
/// secondary Viewer's last-shown frame state so reopening the same photo
/// requests a fresh Viewer frame. Returns `true` when the software Viewer held
/// a frame/shown state that was cleared so the caller can emit
/// `"viewer-updated"` after releasing locks. Shared by the teardown and by
/// [`sweep_after_preview_job`].
fn clear_render_buffers(state: &AppState) -> bool {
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

    if let Some(context) = state
        .gpu_context
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    {
        if let Some(display) = context
            .display
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            clear_wgpu_display_frame(display);
        }
        if let Some(viewer_display) = context
            .viewer_display
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            viewer_display.clear_video(&context.device, &context.queue);
            clear_wgpu_display_frame(viewer_display);
            viewer_display.flush(&context.device, &context.queue);
        }
    }
    let mut viewer = state.viewer.lock().unwrap_or_else(|e| e.into_inner());
    let had_viewer_frame = viewer.session.frame.is_some() || viewer.session.shown.is_some();
    reset_viewer_session_for_teardown(&mut viewer.session);
    had_viewer_frame
}

/// Whether the editor is still in the torn-down state left by the most recent
/// Low-RAM teardown: a teardown has run (`teardown_generation != 0`), no load
/// has started since (`current_generation` unchanged), and nothing has been
/// published into `original_image`.
fn post_teardown_sweep_needed(
    teardown_generation: usize,
    current_generation: usize,
    has_original: bool,
) -> bool {
    teardown_generation != 0 && teardown_generation == current_generation && !has_original
}

/// Runs on the preview worker thread after every editor / viewer preview job.
/// `process_preview_job` clones `original_image`, releases its lock, and only
/// later writes `cached_preview_for(target)`, the GPU image cache, the stage
/// caches, the compute processor and the display frame — none of those writes
/// re-checks the generation. A render that captured the image just before
/// [`release_editor_memory`] therefore recreates those buffers after the
/// teardown cleared them and leaves a stale preview resident in the Library.
/// Sweeping here, once the job has returned, covers every one of those writes
/// with a single upstream hook: if the editor is still torn down (see
/// [`post_teardown_sweep_needed`]) the render buffers are cleared again. All
/// preview jobs run on this one thread, and a job that starts after the
/// teardown fails at "No original image loaded" before writing anything, so
/// one sweep after the straggler is enough. Taken under `EDITOR_SESSION_GATE`
/// so a `load_image` cannot be admitted between the check and the clear.
/// No-op when Low-RAM mode is off.
pub fn sweep_after_preview_job(state: &AppState) {
    if !is_active() {
        return;
    }
    let cleared_viewer = {
        let _gate = EDITOR_SESSION_GATE
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let has_original = state
            .original_image
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        if post_teardown_sweep_needed(
            TEARDOWN_GENERATION.load(Ordering::SeqCst),
            state.load_image_generation.load(Ordering::SeqCst),
            has_original,
        ) {
            clear_render_buffers(state)
        } else {
            false
        }
    };
    if cleared_viewer && let Some(app) = crate::render::gpu::context::app_handle() {
        notify_software_viewer_cleared(app);
    }
}

/// Waits until nothing holds the image behind `closed` any more, polling every
/// `poll` for at most `max_wait`. Returns `true` when the last holder let go
/// and `false` on timeout.
fn wait_for_stragglers(closed: &Weak<DynamicImage>, poll: Duration, max_wait: Duration) -> bool {
    let deadline = Instant::now() + max_wait;
    while closed.strong_count() > 0 {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(poll);
    }
    true
}

/// Covers the renders [`sweep_after_preview_job`] cannot see. The preview
/// worker is not the only code that clones `original_image`, releases the
/// lock and writes render state later without re-checking the generation:
/// `generate_uncropped_preview` fills `uncropped_source_cache` and, through
/// `process_and_get_dynamic_image`, recreates `gpu_processor` and the Editor
/// `gpu_image_cache` slot from a `spawn_blocking` task, and the fullscreen,
/// mask, retouch and AI commands follow the same pattern. Hooking each of
/// those upstream call sites does not scale, but all of them hold their
/// `LoadedImage` clone (and so its `Arc`) until they return. The teardown has
/// just dropped the other two owners (`original_image` and
/// `decoded_image_cache`), so while the frame is still alive a straggler is
/// still running, and once it is gone none can write again. This waits for
/// that moment off the calling thread, then runs the same guarded sweep.
///
/// The wait is capped: a holder that keeps the frame for longer than
/// [`STRAGGLER_WAIT_MAX`] gets one sweep at the cap. If a newer load has been
/// admitted by then the sweep is a no-op (it must not clear that load's
/// buffers); the straggler's writes are then either replaced by that load or
/// cleared by the leave that closes it, which always tears down.
fn sweep_when_stragglers_finish(app: &tauri::AppHandle, closed: Option<Weak<DynamicImage>>) {
    let Some(closed) = closed.filter(|weak| weak.strong_count() > 0) else {
        return;
    };
    let app = app.clone();
    let spawned = std::thread::Builder::new()
        .name("rrcloud-lowmem-sweep".into())
        .spawn(move || {
            wait_for_stragglers(&closed, STRAGGLER_POLL, STRAGGLER_WAIT_MAX);
            if let Some(state) = app.try_state::<AppState>() {
                sweep_after_preview_job(&state);
            }
        });
    if let Err(e) = spawned {
        log::warn!("low-memory: could not start the post-teardown sweep: {e}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeaveAction {
    Ignore,
    CancelInFlightOnly,
    TearDownBuffers,
}

/// Records an explicit session leave on `gate` and classifies what the backend
/// must do. Under Low-RAM mode (`active == true`) a valid leave both closes the
/// session and purges resident editor/decode/render buffers. With Low-RAM mode
/// off (`active == false`), untokened leaves are ignored (normal-mode photo
/// Back retains its photo and keeps its session open, sending no leave token),
/// while explicit session closes (`session_id.is_some()`, such as closing a
/// video project) record the close on `gate` and cancel in-flight loads/video
/// frames without purging caches.
fn classify_leave(
    gate: &mut EditorSessionGate,
    active: bool,
    session_id: Option<u64>,
) -> LeaveAction {
    if active {
        if gate.note_leave(session_id) {
            LeaveAction::TearDownBuffers
        } else {
            LeaveAction::Ignore
        }
    } else if session_id.is_some() && gate.note_leave(session_id) {
        LeaveAction::CancelInFlightOnly
    } else {
        LeaveAction::Ignore
    }
}

/// Drops resident editor CPU float images, GPU float textures, compute
/// ping-pong processor buffers, stage caches, and WgpuDisplay texture views
/// when returning from the Editor to the Library under Low-RAM mode, and
/// cancels in-flight session loads / video seeks on explicit session closes in
/// both modes, guarded by `editor_session_id` so a delayed leave cannot wipe a
/// newer editor open.
pub fn release_editor_memory(app: &tauri::AppHandle, editor_session_id: Option<u64>) {
    let mut gate = EDITOR_SESSION_GATE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    match classify_leave(&mut gate, is_active(), editor_session_id) {
        LeaveAction::Ignore => {}
        LeaveAction::CancelInFlightOnly => {
            if let Some(state) = app.try_state::<AppState>() {
                state.load_image_generation.fetch_add(1, Ordering::SeqCst);
                state.image_load_epoch.fetch_add(1, Ordering::SeqCst);
                clear_open_image_ptr_and_trim_cache(&state.decoded_image_cache, is_active());
                state.image_preloader.cancel_preloads(true);
            }
        }
        LeaveAction::TearDownBuffers => {
            let (closed, cleared_viewer) = app
                .try_state::<AppState>()
                .map(|state| clear_editor_buffers_locked(&state))
                .unwrap_or((None, false));
            drop(gate);
            if cleared_viewer {
                notify_software_viewer_cleared(app);
            }
            sweep_when_stragglers_finish(app, closed);
        }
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

    fn global_state_test_guard() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::OnceLock<Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    #[test]
    fn profile_clamps_budgets_only_when_active() {
        let _g = global_state_test_guard();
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
        assert!(admit_thumbnail_source(16 << 20, 1, 32 << 20));
        assert!(!admit_thumbnail_source(64 << 20, 1, 32 << 20));
        assert!(thumbnail_worker_enabled(0, 4));
        assert!(thumbnail_worker_enabled(1, 4));
        assert!(!thumbnail_worker_enabled(2, 4));
        assert!(!thumbnail_worker_enabled(3, 4));

        // Compacted `Half` entry under 192 MiB that expands above 192 MiB on
        // `DecodedImageCache::get()` must be returned to the caller without
        // staying retained in the cache when Low-RAM mode is active.
        set_active(false);
        assert!(
            admit_thumbnail_source(300 << 20, 8, 256 << 20),
            "Low-RAM Off retains upstream single-entry admission"
        );
        let fp = {
            let tmp = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(tmp.path(), b"raw").unwrap();
            DecodeFingerprint::for_file(tmp.path(), &AppSettings::default()).unwrap()
        };
        let mut decoded_cache = DecodedImageCache::new(2);
        let full_img = Arc::new(DynamicImage::ImageRgb32F(image::Rgb32FImage::new(
            6000, 3200,
        )));
        assert!(full_img.as_bytes().len() > LOW_MEM_DECODED_CACHE_BUDGET_BYTES);
        let half = crate::render::cache_utils::HalfImage::from_image(&full_img).unwrap();
        decoded_cache.insert(
            "compacted.nef".into(),
            fp.clone(),
            Arc::clone(&full_img),
            HashMap::new(),
        );
        drop(full_img);
        let source = decoded_cache.take_for_compaction("compacted.nef").unwrap();
        decoded_cache.store_compacted("compacted.nef", &source, half);
        drop(source);

        set_active(true);
        OPEN_IMAGE_PTR.store(0, Ordering::SeqCst);
        decoded_cache.set_capacity(1);
        assert!(
            decoded_cache.contains("compacted.nef", &fp),
            "115 MiB compacted Half entry initially fits under 192 MiB"
        );
        let expanded = decoded_cache.get("compacted.nef", &fp);
        assert!(expanded.is_some(), "get() still returns the expanded image");
        assert!(
            !decoded_cache.contains("compacted.nef", &fp),
            "230 MiB expanded Full buffer must not stay cached above the 192 MiB Low-RAM cap"
        );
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

    #[test]
    fn load_reset_runs_under_the_gate_and_only_for_admitted_sessions() {
        let gate = Mutex::new(EditorSessionGate::default());

        // The reset runs while the gate is held: a newer admission (and any
        // publication) has to wait for it, so it can never land between an
        // older load's admission and that load's reset.
        let generation = admit_load(&gate, Some(2), || {
            assert!(
                gate.try_lock().is_err(),
                "the reset must run inside the gated admission"
            );
            41
        });
        assert_eq!(generation, Ok(41));

        // A superseded invocation is rejected before it resets anything.
        let mut reset_ran = false;
        let stale = admit_load(&gate, Some(1), || {
            reset_ran = true;
            42
        });
        assert_eq!(stale, Err("Load cancelled".to_string()));
        assert!(!reset_ran, "a rejected load must not reset the editor");
    }

    #[test]
    fn video_frame_token_dies_with_its_session() {
        // Stands in for `AppState::{image_load_epoch, load_image_generation}`;
        // `teardown` is what `clear_editor_buffers_locked` does to them.
        let epoch = AtomicUsize::new(0);
        let photo_gen = AtomicUsize::new(10);
        let teardown = |gate: &mut EditorSessionGate, sid: u64| {
            if classify_leave(gate, true, Some(sid)) != LeaveAction::Ignore {
                epoch.fetch_add(1, Ordering::SeqCst);
                photo_gen.fetch_add(1, Ordering::SeqCst);
            }
        };
        let mut gate = EditorSessionGate::default();
        // What `begin_video_frame` does: admit, then read the token.
        let admit = |gate: &mut EditorSessionGate, sid: Option<u64>| {
            admit_video_frame(gate, &epoch, &photo_gen, sid).map(|_| epoch.load(Ordering::SeqCst))
        };

        // Two seeks of one session are both installable: commands of the
        // active session do not cancel each other (and bump `photo_gen` only
        // once, when session 1 takes over).
        let first = admit(&mut gate, Some(1)).unwrap();
        assert_eq!(photo_gen.load(Ordering::SeqCst), 11);
        let second = admit(&mut gate, Some(1)).unwrap();
        assert_eq!(photo_gen.load(Ordering::SeqCst), 11);
        assert!(video_frame_current(&epoch, first));
        assert!(video_frame_current(&epoch, second));

        // Closing the project while a frame is still decoding: the install
        // is refused, and a command that only starts after the leave is
        // rejected before it decodes.
        teardown(&mut gate, 1);
        assert!(!video_frame_current(&epoch, first));
        assert!(!video_frame_current(&epoch, second));
        assert!(admit(&mut gate, Some(1)).is_err());

        // A newer session's first video command invalidates an older
        // session's in-flight frame even though no leave has arrived yet...
        let old = admit(&mut gate, Some(2)).unwrap();
        let new = admit(&mut gate, Some(3)).unwrap();
        assert!(!video_frame_current(&epoch, old));
        assert!(video_frame_current(&epoch, new));
        // ...and the older session's delayed leave does not take the newer
        // session's frame with it.
        teardown(&mut gate, 2);
        assert!(video_frame_current(&epoch, new));
        assert!(admit(&mut gate, Some(2)).is_err());

        // Without a session only the epoch guards the install: an in-flight
        // frame still dies with the teardown.
        let anonymous = admit(&mut gate, None).unwrap();
        teardown(&mut gate, 3);
        assert!(!video_frame_current(&epoch, anonymous));
    }

    #[test]
    fn explicit_leave_cancels_session_in_both_modes_and_purges_only_in_low_ram() {
        let mut gate = EditorSessionGate::default();
        assert!(gate.try_enter(Some(1)));

        // Normal mode without a session token is ignored so an untokened leave
        // never closes a retained photo session.
        assert_eq!(classify_leave(&mut gate, false, None), LeaveAction::Ignore);
        assert!(gate.can_publish(Some(1)));

        // Normal mode WITH an explicit session token (e.g. closing a video
        // project) records the session close and cancels its in-flight frames
        // without purging caches.
        assert_eq!(
            classify_leave(&mut gate, false, Some(1)),
            LeaveAction::CancelInFlightOnly
        );
        assert!(!gate.can_publish(Some(1)));
        assert!(!gate.try_enter(Some(1)));

        // Low-RAM mode: a valid leave closes the session AND tears down buffers.
        assert!(gate.try_enter(Some(2)));
        assert_eq!(
            classify_leave(&mut gate, true, Some(2)),
            LeaveAction::TearDownBuffers
        );
        assert!(!gate.can_publish(Some(2)));
        assert!(!gate.try_enter(Some(2)));
    }

    #[test]
    fn strict_trim_drops_oversized_newest_and_protected_extra_entries() {
        let size = |e: &(&str, usize)| e.1;
        let none = |_: &(&str, usize)| false;

        // A single entry over the byte cap is dropped (upstream keeps it as
        // "newest").
        let mut items = vec![("big", 300)];
        trim_oldest_to_limits(&mut items, 1, 192, size, none);
        assert!(items.is_empty());

        // Protected `current` (older) plus a newer entry: only the newest
        // survives a one-entry cap.
        let mut items = vec![("current", 50), ("newest", 60)];
        trim_oldest_to_limits(&mut items, 1, 192, size, none);
        assert_eq!(items, vec![("newest", 60)]);

        // Within both limits nothing is touched.
        let mut items = vec![("a", 50), ("b", 60)];
        trim_oldest_to_limits(&mut items, 2, 192, size, none);
        assert_eq!(items.len(), 2);

        // Byte cap alone evicts oldest-first.
        let mut items = vec![("a", 100), ("b", 100), ("c", 90)];
        trim_oldest_to_limits(&mut items, 5, 192, size, none);
        assert_eq!(items, vec![("b", 100), ("c", 90)]);
    }

    #[test]
    fn strict_trim_keeps_only_the_frame_the_editor_shares() {
        let size = |e: &(&str, usize)| e.1;
        let open = |e: &(&str, usize)| e.0 == "open";

        // The open image's entry stays even over the byte cap: the editor
        // holds the same buffer, so dropping it frees nothing and forces a
        // second full decode on the next lookup.
        let mut items = vec![("open", 300)];
        trim_oldest_to_limits(&mut items, 1, 192, size, open);
        assert_eq!(items, vec![("open", 300)]);

        // It uses up the one-entry cap, so nothing else is cached beside it,
        // newer or older.
        let mut items = vec![("old", 10), ("open", 300), ("newest", 60)];
        trim_oldest_to_limits(&mut items, 1, 192, size, open);
        assert_eq!(items, vec![("open", 300)]);

        // Identity is the frame's address: an entry matches only the frame
        // the editor holds, and a compacted entry (`0`) never matches an
        // unset pointer.
        assert!(shares_open_image(0x1000, 0x1000));
        assert!(!shares_open_image(0x1000, 0x2000));
        assert!(!shares_open_image(0, 0));
    }

    #[test]
    fn straggler_wait_ends_when_the_last_holder_drops_the_closed_image() {
        let poll = Duration::from_millis(5);

        // A render still holding the closed frame: the wait ends when it
        // returns, well before the cap.
        let image = Arc::new(DynamicImage::new_rgb8(1, 1));
        let closed = Arc::downgrade(&image);
        let straggler = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(40));
            drop(image);
        });
        assert!(wait_for_stragglers(&closed, poll, Duration::from_secs(10)));
        assert_eq!(closed.strong_count(), 0);
        straggler.join().unwrap();

        // A holder that never lets go: the wait gives up at the cap.
        let held = Arc::new(DynamicImage::new_rgb8(1, 1));
        assert!(!wait_for_stragglers(
            &Arc::downgrade(&held),
            poll,
            Duration::from_millis(30)
        ));

        // Nothing held: returns at once.
        assert!(wait_for_stragglers(&Weak::new(), poll, Duration::ZERO));
    }

    #[test]
    fn thumbnail_source_trim_drops_oversized_existing_entries() {
        let size = |v: &usize| *v;

        // The lone surviving entry is over the byte cap: it must go, not be
        // served from cache forever.
        let mut cache = HashMap::from([("big".to_string(), 64usize << 20)]);
        trim_thumbnail_sources(&mut cache, 1, 32 << 20, size);
        assert!(cache.is_empty());

        // Oversized entries go first, so the small one is the one kept.
        let mut cache = HashMap::from([
            ("big".to_string(), 64usize << 20),
            ("small".to_string(), 8usize << 20),
        ]);
        trim_thumbnail_sources(&mut cache, 1, 32 << 20, size);
        assert_eq!(cache.len(), 1);
        assert!(cache.contains_key("small"));

        // Count and total-bytes limits both hold afterwards.
        let mut cache = HashMap::from([
            ("a".to_string(), 20usize << 20),
            ("b".to_string(), 20usize << 20),
            ("c".to_string(), 20usize << 20),
        ]);
        trim_thumbnail_sources(&mut cache, 3, 32 << 20, size);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn cancelled_decode_is_not_cached_in_low_ram_mode() {
        let _g = global_state_test_guard();
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        let fingerprint = DecodeFingerprint::for_file(&manifest, &AppSettings::default())
            .expect("Cargo.toml metadata");
        let image = || Arc::new(DynamicImage::new_rgb8(1, 1));
        let generation = Arc::new(AtomicUsize::new(7));
        let token = Some((Arc::clone(&generation), 7));
        let cache = Mutex::new(DecodedImageCache::new(1));
        let cached = |cache: &Mutex<DecodedImageCache>| {
            cache.lock().unwrap().contains("photo.raw", &fingerprint)
        };

        // Live token: inserted.
        assert!(insert_decoded_unless_cancelled(
            &cache,
            true,
            &token,
            true,
            "photo.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert!(cached(&cache));

        // Teardown: generation bumped, cache cleared. A decode finishing now
        // must not refill it.
        generation.fetch_add(1, Ordering::SeqCst);
        cache.lock().unwrap().clear();
        assert!(!insert_decoded_unless_cancelled(
            &cache,
            true,
            &token,
            true,
            "photo.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert!(!cached(&cache));

        // A newer load (generation 8) caches its frame; the superseded load's
        // decode finishing afterwards is skipped and leaves that entry in
        // place. This is why a cancelled `publish_loaded_image` has nothing
        // of its own to clear and must not clear the shared cache.
        let newer = Some((Arc::clone(&generation), 8));
        assert!(insert_decoded_unless_cancelled(
            &cache,
            true,
            &newer,
            true,
            "newer.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert!(!insert_decoded_unless_cancelled(
            &cache,
            true,
            &token,
            true,
            "photo.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert!(cache.lock().unwrap().contains("newer.raw", &fingerprint));
        assert!(!cached(&cache));

        // Ambient video-install epoch token: skipped once `image_load_epoch`
        // advances (project closed or superseded), and never overwrites
        // `OPEN_IMAGE_PTR` when live.
        OPEN_IMAGE_PTR.store(0xBEEF, Ordering::SeqCst);
        let epoch = Arc::new(AtomicUsize::new(12));
        let video_tok = Some((Arc::clone(&epoch), 12));
        assert!(insert_decoded_unless_cancelled(
            &cache,
            true,
            &video_tok,
            false,
            "timeline-still.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert_eq!(
            OPEN_IMAGE_PTR.load(Ordering::SeqCst),
            0xBEEF,
            "ambient video-still decode must not claim OPEN_IMAGE_PTR"
        );
        epoch.fetch_add(1, Ordering::SeqCst);
        cache.lock().unwrap().clear();
        assert!(!insert_decoded_unless_cancelled(
            &cache,
            true,
            &video_tok,
            false,
            "timeline-still.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert!(
            !cache
                .lock()
                .unwrap()
                .contains("timeline-still.raw", &fingerprint)
        );
        OPEN_IMAGE_PTR.store(0, Ordering::SeqCst);

        // Normal mode keeps upstream's unconditional insert.
        assert!(insert_decoded_unless_cancelled(
            &cache,
            false,
            &token,
            true,
            "photo.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert!(cached(&cache));

        // A running neighbor preload carries `cancel_token = Some((cancel, 0))`
        // with `is_editor_load = false`; setting `cancel = 1` before clearing
        // the cache prevents a finishing preload from putting its buffer back.
        cache.lock().unwrap().clear();
        let preload_cancel = Arc::new(AtomicUsize::new(0));
        let preload_tok = Some((Arc::clone(&preload_cancel), 0));
        preload_cancel.store(1, Ordering::SeqCst);
        assert!(!insert_decoded_unless_cancelled(
            &cache,
            true,
            &preload_tok,
            false,
            "neighbor.raw".to_string(),
            fingerprint.clone(),
            image(),
            HashMap::new(),
        ));
        assert!(!cache.lock().unwrap().contains("neighbor.raw", &fingerprint));
    }

    #[test]
    fn post_teardown_sweep_only_while_editor_is_still_torn_down() {
        // No teardown has ever run.
        assert!(!post_teardown_sweep_needed(0, 0, false));
        // Torn down, nothing loaded since: sweep the straggler's writes.
        assert!(post_teardown_sweep_needed(5, 5, false));
        // A newer load was admitted after the teardown: leave its caches alone.
        assert!(!post_teardown_sweep_needed(5, 6, false));
        // An image is published: the editor is live.
        assert!(!post_teardown_sweep_needed(5, 5, true));
    }

    #[test]
    fn webview_epoch_advances_floor_and_rejects_pre_reload_sessions() {
        let mut gate = EditorSessionGate::default();
        let ep1 = gate.next_epoch();
        assert_eq!(ep1, 1);
        let s1 = ep1 * SESSION_EPOCH_STRIDE + 42;
        assert!(gate.try_enter(Some(s1)));
        assert!(gate.can_publish(Some(s1)));

        // Simulate webview reload: local JS counter restarts at 1 under `ep2`.
        let ep2 = gate.next_epoch();
        assert_eq!(ep2, 2);
        assert!(
            !gate.can_publish(Some(s1)) && !gate.try_enter(Some(s1 + 1)),
            "requests from the pre-reload webview epoch must be rejected"
        );
        let reloaded_first = ep2 * SESSION_EPOCH_STRIDE + 1;
        assert!(
            gate.try_enter(Some(reloaded_first)) && gate.can_publish(Some(reloaded_first)),
            "first session after reload must be admitted immediately"
        );
    }

    #[test]
    fn teardown_resets_viewer_last_shown_frame_while_preserving_window_target() {
        use crate::app::settings::AppSettings;
        use crate::app::state::{
            FrameContent, ShownFrame, ViewerImage, ViewerSession, ViewerSource,
        };
        use crate::render::options::resolve_render_options;

        let content = FrameContent {
            job_hash: 7,
            patch_hash: 42,
            render: resolve_render_options(&AppSettings::default(), true),
        };
        let mut session = ViewerSession {
            frame: Some(vec![1, 2, 3, 4]),
            shown: Some(ShownFrame {
                content,
                resolution: 1280,
            }),
            source: Some(ViewerSource {
                path: "/lib/photo.nef".to_string(),
                adjustments: serde_json::json!({}),
                content,
                interactive: false,
            }),
            image: Some(ViewerImage {
                path: "/lib/photo.nef".to_string(),
                width: 6000,
                height: 4000,
            }),
            target_resolution: Some(2560),
        };

        reset_viewer_session_for_teardown(&mut session);
        assert!(session.frame.is_none(), "fallback JPEG bytes must drop");
        assert!(
            session.shown.is_none(),
            "clearing `shown` ensures reopening the same photo accepts a fresh frame"
        );
        assert!(session.source.is_none());
        assert_eq!(session.target_resolution, Some(2560));
        assert_eq!(
            session.image.as_ref().map(|i| i.path.as_str()),
            Some("/lib/photo.nef")
        );
    }

    #[test]
    fn closed_session_cannot_publish_after_same_photo_reopens() {
        let mut gate = EditorSessionGate::default();
        let ep = gate.next_epoch();
        let s1 = ep * SESSION_EPOCH_STRIDE + 1;
        let s2 = ep * SESSION_EPOCH_STRIDE + 2;

        assert!(gate.try_enter(Some(s1)));
        assert!(gate.can_publish(Some(s1)));

        // Session 1 closes and Session 2 reopens the same photo.
        assert!(gate.note_leave(Some(s1)));
        assert!(!gate.can_publish(Some(s1)));
        assert!(gate.try_enter(Some(s2)));
        assert!(
            !gate.owns_published_image(Some(s2)),
            "unloaded session s2 must not read s1's previously published image"
        );
        gate.published_session = Some(s2);
        assert!(
            !gate.can_publish(Some(s1)) && !gate.owns_published_image(Some(s1)),
            "delayed adjustment/uncropped render from s1 must be rejected after s2 reopens"
        );
        assert!(gate.can_publish(Some(s2)) && gate.owns_published_image(Some(s2)));
    }

    #[test]
    fn bumping_generation_before_clearing_open_ptr_under_cache_lock_prevents_stale_exemption() {
        let _g = global_state_test_guard();
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        let fingerprint = DecodeFingerprint::for_file(&manifest, &AppSettings::default())
            .expect("Cargo.toml metadata");
        let generation = Arc::new(AtomicUsize::new(20));
        let stale_tok = Some((Arc::clone(&generation), 20));
        let cache = Mutex::new(DecodedImageCache::new(1));
        let frame = Arc::new(DynamicImage::new_rgb8(1, 1));
        let frame_ptr = Arc::as_ptr(&frame) as usize;

        // Older load finishes under generation 20 and claims `OPEN_IMAGE_PTR`.
        assert!(insert_decoded_unless_cancelled(
            &cache,
            true,
            &stale_tok,
            true,
            "abandoned.raw".to_string(),
            fingerprint.clone(),
            frame,
            HashMap::new(),
        ));
        assert_eq!(OPEN_IMAGE_PTR.load(Ordering::SeqCst), frame_ptr);

        // Newer `begin_editor_load` advances `generation` FIRST, then clears
        // `OPEN_IMAGE_PTR` and trims under the `decoded_image_cache` lock:
        // `OPEN_IMAGE_PTR` is guaranteed `0` afterwards, and any late insert
        // from generation 20 is rejected under the same lock.
        generation.fetch_add(1, Ordering::SeqCst);
        clear_open_image_ptr_and_trim_cache(&cache, true);
        assert_eq!(OPEN_IMAGE_PTR.load(Ordering::SeqCst), 0);
        assert!(!insert_decoded_unless_cancelled(
            &cache,
            true,
            &stale_tok,
            true,
            "abandoned-late.raw".to_string(),
            fingerprint,
            Arc::new(DynamicImage::new_rgb8(1, 1)),
            HashMap::new(),
        ));
        assert_eq!(OPEN_IMAGE_PTR.load(Ordering::SeqCst), 0);
    }
}
