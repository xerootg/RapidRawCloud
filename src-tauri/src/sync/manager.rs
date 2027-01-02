//! [`SyncManager`]: the per-process sync lifecycle object (ARCHITECTURE.md
//! §3.3), held as `Arc<SyncManager>` in `AppState`.
//!
//! It exposes a plain-Rust API — [`SyncManager::configure`],
//! [`SyncManager::run_once`], [`SyncManager::status`],
//! [`SyncManager::exit_flush`] — that the integration tests drive
//! directly, so the Tauri command/IPC surface can stay in the next unit
//! (§3.3). When the `sync` feature is off the manager is an inert shell:
//! `new_inert` constructs it, `is_configured` is always `false`, and the
//! engine methods report [`SyncError::FeatureDisabled`].

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
#[cfg(feature = "sync")]
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::app::settings::SyncSettings;
use crate::sync::WriteOrigin;
use crate::sync::credentials::Credentials;

/// High-level sync state surfaced to the UI (§3.8).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncState {
    #[default]
    Idle,
    Syncing,
    Offline,
    Error,
}

/// A snapshot of the manager's progress, returned by
/// [`SyncManager::status`] and [`SyncManager::run_once`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncStatus {
    pub configured: bool,
    pub state: SyncState,
    /// Items dirty-and-admitted, awaiting upload.
    pub pending_up: usize,
    /// Items with a known remote head not yet downloaded.
    pub pending_down: usize,
    /// Objects uploaded during the last `run_once`.
    pub uploaded: usize,
    /// Objects downloaded during the last `run_once`.
    pub downloaded: usize,
    /// Dirty items not yet backed up remotely (§3.3 exit-flush accounting).
    pub dirty_unbacked: usize,
}

/// Which cached-thumbnail size class is being seeded (§3.5 thumb seeding).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThumbVariant {
    /// The grid thumbnail (`<hash>_small.jpg`).
    Small,
    /// The filmstrip / detail thumbnail (`<hash>_medium.jpg`).
    Medium,
}

impl ThumbVariant {
    /// The `_small` / `_medium` suffix used in both the durable app-data
    /// store and the hard-linked webview cache key (§3.5).
    pub fn suffix(self) -> &'static str {
        match self {
            ThumbVariant::Small => "small",
            ThumbVariant::Medium => "medium",
        }
    }
}

/// What one evictor pass did (§3.5 LRU eviction gate), returned by
/// [`SyncManager::run_evictor`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EvictionReport {
    /// Originals demoted back to 0-byte stubs this pass, LRU order.
    pub evicted: Vec<PathBuf>,
    /// Originals kept because they are pinned (never evicted, §3.5).
    pub kept_pinned: Vec<PathBuf>,
    /// Originals kept because their remote copy is not content-verified
    /// (no attest entry and read-back disabled/failed) — the "never evict
    /// unverified bytes" invariant (§3.5).
    pub kept_unverified: Vec<PathBuf>,
    /// Originals whose remote bytes were found wrong on the eviction
    /// read-back: routed to `corrupt_remote`, never evicted, never served.
    pub corrupt: Vec<PathBuf>,
    /// Total bytes still resident in hydrated originals after the pass.
    pub resident_bytes: u64,
}

/// A device in the shared registry (§2.10 / §3.8 device-management panel),
/// surfaced to the settings UI's "list/retire devices" view by
/// [`SyncManager::peer_devices`]. Serialized straight to the webview, so it
/// carries no secret material.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerDevice {
    /// The registry device id.
    pub device_id: String,
    /// This device's own id matches `device_id` (so the UI can mark "this
    /// device" and refuse to retire it out from under itself).
    pub is_self: bool,
    /// Last registry heartbeat, unix seconds (0 when unknown).
    pub last_seen_unix: i64,
    /// Whether the device has already been retired (§2.10 GC).
    pub retired: bool,
}

/// A soft-deleted item surfaced in the settings "Recently Deleted" view
/// (§3.8), returned by [`SyncManager::recently_deleted`] and restorable with
/// [`SyncManager::restore`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecentlyDeleted {
    /// Absolute local path the item would be restored to.
    pub path: String,
    /// The library-relative key (stable across devices).
    pub relkey: String,
    /// Tombstone time, unix seconds (0 when unknown).
    pub deleted_unix: i64,
}

/// Which side of a conflict to keep when resolving one from the UI (§3.8
/// `sync-conflict`): the winning (version-vector) document, or the local
/// loser preserved as a copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConflictKeep {
    /// Keep the version-vector winner; discard the local loser.
    Winner,
    /// Keep the local loser as a `-conflict` copy alongside the winner.
    Copy,
}

/// What one [`SyncManager::verify_library`] reconcile pass found (§3.5
/// wholeness reconcile), surfaced by the settings "Verify library" action.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifyReport {
    /// Items whose local/remote facts were checked.
    pub checked: usize,
    /// Items whose missing originals/sidecars were re-queued for download.
    pub repaired: usize,
    /// Items the remote no longer holds (reported, not deleted locally).
    pub missing: usize,
    /// Items whose remote bytes failed a read-back hash (`corrupt_remote`).
    pub corrupt: usize,
}

/// Errors from the manager's plain-Rust API.
#[derive(Debug)]
pub enum SyncError {
    /// The `sync` cargo feature is not compiled in.
    FeatureDisabled,
    /// A method needing configuration ran before [`SyncManager::configure`].
    NotConfigured,
    /// Any other failure, carrying a message.
    Message(String),
}

impl SyncError {
    /// Convenience constructor for a message error.
    pub fn msg(s: impl Into<String>) -> Self {
        SyncError::Message(s.into())
    }
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncError::FeatureDisabled => write!(f, "sync feature is disabled"),
            SyncError::NotConfigured => write!(f, "sync manager is not configured"),
            SyncError::Message(m) => write!(f, "{m}"),
        }
    }
}

impl std::error::Error for SyncError {}

impl From<String> for SyncError {
    fn from(s: String) -> Self {
        SyncError::Message(s)
    }
}

/// How the engine was pointed at a bucket + local roots for a run.
///
/// `sync_root` is the library directory (keys are relative to it);
/// `state_dir` holds the redb state store and credential file
/// (`app_data_dir/rrcloud` on desktop).
#[derive(Clone, Debug)]
pub struct SyncConfig {
    pub settings: SyncSettings,
    pub sync_root: PathBuf,
    pub state_dir: PathBuf,
}

/// Synchronized lifecycle state for the active [`imp::Configured`] engine.
/// Keeping the handle, in-flight weak ref, background-parked flag, epoch,
/// foreground cancellation flag, and cached config under one mutex eliminates
/// TOCTOU races between [`SyncManager::release_for_background`],
/// [`SyncManager::reacquire_after_foreground`], [`SyncManager::configured`],
/// and [`SyncManager::spawn_foreground_cycle`].
#[cfg(feature = "sync")]
struct EngineSlot {
    inner: Option<Arc<imp::Configured>>,
    /// Weak reference to the handle dropped by [`SyncManager::release_for_background`].
    /// If an in-flight foreground cycle was still holding an `Arc<Configured>`
    /// clone when the app backgrounded and the user returns before it finishes,
    /// reacquire upgrades this weak handle atomically instead of calling
    /// `SyncDb::open` against our own open redb lock.
    released_in_flight: Weak<imp::Configured>,
    /// `true` between [`SyncManager::release_for_background`] and
    /// [`SyncManager::reacquire_after_foreground`] / [`SyncManager::configure`].
    /// While `true`, foreground commands stay parked rather than stealing
    /// `state.redb` back from WorkManager (§5.1).
    parked: bool,
    /// Monotonic generation bumped on every [`SyncManager::release_for_background`]
    /// and [`SyncManager::configure`]. Checked after an unlocked `SyncDb::open`
    /// so a racing background transition or reconfigure never has its decision
    /// overwritten by an in-flight reopen.
    epoch: u64,
    /// Cancellation flag for the currently running foreground cycle, tripped
    /// by [`SyncManager::release_for_background`] so a backgrounded app stops
    /// holding `state.redb` promptly instead of starving WorkManager.
    fg_cancel: rrcloud_core::transfer::CancelFlag,
    /// The parameters of the last successful [`SyncManager::configure`] call
    /// (P5 review round-1 major: the §5.1 foreground/background handoff), or
    /// the pending parameters from a cold-start / deferred configure that hit
    /// `AlreadyLocked` while WorkManager held `state.redb`.
    last_config: Option<(SyncSettings, Credentials, PathBuf, PathBuf)>,
    /// Whether `last_config`'s credentials have been persisted to the
    /// file-backed store yet (`true` after `Configured::open(..., true)`
    /// succeeds; `false` when a cold-start configure deferred on
    /// `AlreadyLocked` so the first successful reacquire persists them once).
    creds_persisted: bool,
}

/// The sync lifecycle object (§3.3).
pub struct SyncManager {
    configured: AtomicBool,
    /// In-memory mirror of the redb `Stub`-state item set (§3.5): the set
    /// of absolute original paths that are currently 0-byte cloud stubs.
    /// Always compiled (so [`SyncManager::is_stub`] answers even in an
    /// inert build), populated only by the stub-creation / hydration paths
    /// under the `sync` feature. Empty ⇒ every `is_stub` query is `false`,
    /// which is exactly upstream behavior.
    stub_set: Mutex<HashSet<PathBuf>>,
    /// The app handle to emit `sync-*` live-status events through (§3.8), set
    /// once in [`start_in_setup`]. `None` in tests / headless and before
    /// setup, in which case [`Self::publish_sync_events`] is a silent no-op.
    app: std::sync::Mutex<Option<tauri::AppHandle>>,
    /// The last `path -> ui-state` map emitted, so each
    /// [`Self::publish_sync_events`] call emits only the items that actually
    /// changed since the previous one (§3.8 batched item-state updates).
    #[cfg(feature = "sync")]
    last_item_states: std::sync::Mutex<std::collections::HashMap<String, String>>,
    /// Guards [`Self::spawn_foreground_cycle`] so the webview's resume /
    /// interval / post-import pokes never stack up more than one in-process
    /// cycle at a time.
    fg_cycle_running: AtomicBool,
    /// Shared slot pointing at `AppState::memory_budget` (installed in
    /// [`start_in_setup`], or explicitly in tests via
    /// [`Self::set_memory_budget`]) so opportunistic local proxy backfill
    /// reserves memory before developing full-resolution RAWs.
    memory_budget: Arc<std::sync::Mutex<Option<Arc<crate::app::memory_budget::MemoryBudget>>>>,
    #[cfg(feature = "sync")]
    engine: std::sync::Mutex<EngineSlot>,
    /// Serializes `SyncDb::open` across concurrent foreground reacquire /
    /// configure attempts so two foreground calls after a contended `onResume`
    /// never race each other into a self-inflicted `AlreadyLocked`. Never
    /// acquired by [`Self::release_for_background`], so `onStop` never blocks
    /// behind an in-flight open. Lock order: `reopen_lock` -> `engine`.
    #[cfg(feature = "sync")]
    reopen_lock: std::sync::Mutex<()>,
}

/// A regular file of length zero: the on-disk shape of a cloud placeholder.
/// Missing or unreadable paths answer `false` (nothing to hydrate over).
fn is_empty_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() == 0)
}

/// A regular file holding at least one byte of local content.
fn has_nonempty_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() > 0)
}

impl SyncManager {
    /// Constructs an inert manager (the `AppState` initial value). It
    /// becomes live only after [`SyncManager::configure`].
    pub fn new_inert() -> Arc<Self> {
        Arc::new(SyncManager {
            configured: AtomicBool::new(false),
            stub_set: Mutex::new(HashSet::new()),
            app: std::sync::Mutex::new(None),
            #[cfg(feature = "sync")]
            last_item_states: std::sync::Mutex::new(std::collections::HashMap::new()),
            fg_cycle_running: AtomicBool::new(false),
            memory_budget: Arc::new(std::sync::Mutex::new(None)),
            #[cfg(feature = "sync")]
            engine: std::sync::Mutex::new(EngineSlot {
                inner: None,
                released_in_flight: Weak::new(),
                parked: false,
                epoch: 0,
                fg_cancel: rrcloud_core::transfer::CancelFlag::new(),
                last_config: None,
                creds_persisted: false,
            }),
            #[cfg(feature = "sync")]
            reopen_lock: std::sync::Mutex::new(()),
        })
    }

    /// Whether [`configure`](Self::configure) has run.
    pub fn is_configured(&self) -> bool {
        self.configured.load(Ordering::SeqCst)
    }

    /// Whether a [`Self::configure`] config is on record (either live, parked
    /// by [`Self::release_for_background`], or stashed after a cold-start
    /// `AlreadyLocked` contention so foreground calls self-heal once the
    /// background cycle drops `state.redb`). `false` means no configure has
    /// been attempted with usable settings yet in this process.
    pub fn has_configured_once(&self) -> bool {
        #[cfg(feature = "sync")]
        {
            self.engine.lock().is_ok_and(|s| s.last_config.is_some())
        }
        #[cfg(not(feature = "sync"))]
        {
            false
        }
    }

    /// Attaches (or replaces) the process [`MemoryBudget`] consulted before
    /// opportunistic local smart-preview generation develops full-resolution
    /// RAWs during a foreground sync cycle.
    pub(crate) fn set_memory_budget(
        &self,
        budget: Option<Arc<crate::app::memory_budget::MemoryBudget>>,
    ) {
        *self.memory_budget.lock().unwrap_or_else(|e| e.into_inner()) = budget;
    }

    /// Sets a standalone [`MemoryBudget`] byte ceiling on this manager (test
    /// seam so integration tests can exercise memory-gated proxy backfill
    /// without reaching into private app-state modules).
    pub fn set_memory_budget_limit(&self, limit_bytes: Option<u64>) {
        self.set_memory_budget(limit_bytes.map(crate::app::memory_budget::MemoryBudget::new));
    }

    /// Emits `sync-error {path?, message}` through the app handle stored in
    /// [`start_in_setup`]; a silent no-op in tests / headless (no handle).
    pub fn emit_error(&self, path: Option<&str>, message: &str) {
        if let Some(app) = self.app.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
            crate::sync::events::emit_error(app, path, message);
        }
    }

    /// Points the engine at a bucket and local roots: opens the redb state
    /// store under `state_dir`, builds the S3 client from `settings` +
    /// `creds`, and arms the supervisor. Inert (no network) — a bad
    /// endpoint surfaces at [`run_once`](Self::run_once), not here.
    ///
    /// **Reconfigure-while-running hazard (for the next unit's command
    /// layer):** this opens a *fresh* [`imp::Configured`] (a new redb
    /// `Database` on `state_dir/state.redb`) and only then swaps it into
    /// `inner`. [`run_once`](Self::run_once) / [`status`](Self::status) clone
    /// the current `Arc<Configured>` out of the lock and hold it across their
    /// `.await`s, so a `configure()` call made *while a cycle is still in
    /// flight* would try to open a second redb handle on the same file before
    /// the in-flight `Arc` releases the first — redb's advisory file lock
    /// then makes this return `Err` rather than cleanly rebinding. P1 drives
    /// these sequentially with no supervisor, so it is not reachable yet; the
    /// P2 command layer must stop/await any running cycle (or tear down the
    /// prior `Configured`) before calling `configure` again.
    /// Maximum time a foreground worker thread waits for a preempted
    /// in-process WorkManager bridge cycle to drop `state.redb` before
    /// returning `AlreadyLocked` to the caller.
    #[cfg(feature = "sync")]
    const BG_PREEMPT_WAIT: Duration = Duration::from_secs(3);

    /// Opens [`imp::Configured`], and when `wait_for_preempt` is `true` and
    /// `state.redb` is locked by an in-process background bridge cycle, signals
    /// that cycle to yield and retries once as soon as it drops its lock.
    /// Zero wait when no in-process background cycle is running.
    #[cfg(feature = "sync")]
    fn open_with_bg_preempt(
        &self,
        settings: SyncSettings,
        creds: Credentials,
        sync_root: PathBuf,
        state_dir: PathBuf,
        persist_creds: bool,
        wait_for_preempt: bool,
    ) -> Result<imp::Configured, imp::OpenError> {
        let gen_before = rrcloud_core::cycle::background_completed_generation();
        let res = match imp::Configured::open(
            settings.clone(),
            creds.clone(),
            sync_root.clone(),
            state_dir.clone(),
            persist_creds,
        ) {
            Err(imp::OpenError::AlreadyLocked(err)) => {
                let yielded = if wait_for_preempt {
                    rrcloud_core::cycle::preempt_and_wait_background_cycle(Self::BG_PREEMPT_WAIT)
                } else {
                    rrcloud_core::cycle::preempt_background_cycle();
                    false
                };
                let bg_just_exited =
                    rrcloud_core::cycle::background_completed_generation() != gen_before;
                if yielded || bg_just_exited {
                    imp::Configured::open(settings, creds, sync_root, state_dir, persist_creds)
                } else {
                    Err(imp::OpenError::AlreadyLocked(err))
                }
            }
            other => other,
        };
        res.map(|mut cfg| {
            cfg.attach_memory_budget_slot(Arc::clone(&self.memory_budget));
            cfg
        })
    }

    pub fn configure(
        &self,
        settings: SyncSettings,
        creds: Credentials,
        sync_root: PathBuf,
        state_dir: PathBuf,
    ) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            let _reopen = self
                .reopen_lock
                .lock()
                .map_err(|_| SyncError::msg("sync manager reopen lock poisoned"))?;
            let cached = (
                settings.clone(),
                creds.clone(),
                sync_root.clone(),
                state_dir.clone(),
            );
            // Fast path for policy-only updates on an already-open engine
            // (`preview_budget_gb`, `preview_prefetch_months`, `cache_size_gb`,
            // `enabled`, `low_memory_mode`) where `(sync_root, state_dir,
            // endpoint, region, bucket, creds)` all match the live binding:
            // update `Configured.settings` in place without reopening
            // `state.redb` or swapping the `S3Client` underneath a running
            // cycle. When the remote binding or local root changes, cancel and
            // drain the old cycle so it releases `state.redb` before opening
            // the new engine on its own immutable `S3Client` and backend
            // profile.
            let (observed_epoch, existing_matching, prev_to_release, force_reprobe) = {
                let mut slot = self
                    .engine
                    .lock()
                    .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                let observed = slot.epoch;
                let remote_changed_vs_last =
                    slot.last_config
                        .as_ref()
                        .is_some_and(|(prev_s, _, _, prev_state)| {
                            prev_state == &state_dir
                                && (prev_s.endpoint != settings.endpoint
                                    || prev_s.region != settings.region
                                    || prev_s.bucket != settings.bucket)
                        });
                let live_candidate = slot
                    .inner
                    .clone()
                    .or_else(|| slot.released_in_flight.upgrade());
                if let Some(live) = live_candidate {
                    if live.matches_live_binding(&settings, &creds, &sync_root, &state_dir) {
                        (observed, Some(live), None, false)
                    } else {
                        let remote_changed =
                            live.remote_changed(&settings) || remote_changed_vs_last;
                        slot.fg_cancel.cancel();
                        let prev = slot.inner.take();
                        let in_flight =
                            std::mem::replace(&mut slot.released_in_flight, Weak::new());
                        let weak = prev.as_ref().map(Arc::downgrade).unwrap_or(in_flight);
                        (observed, None, Some((prev, weak)), remote_changed)
                    }
                } else {
                    (observed, None, None, remote_changed_vs_last)
                }
            };
            if let Some(live) = existing_matching {
                live.update_policy_settings_in_place(settings);
                let reconcile_target = {
                    let mut slot = self
                        .engine
                        .lock()
                        .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                    slot.last_config = Some(cached);
                    slot.creds_persisted = true;
                    self.configured.store(true, Ordering::SeqCst);
                    if !slot.parked && slot.inner.is_none() {
                        slot.inner = Some(Arc::clone(&live));
                        slot.released_in_flight = Weak::new();
                    }
                    (!slot.parked).then_some(live)
                };
                if let Some(live) = reconcile_target {
                    self.reseed_stub_mirror(&live);
                    imp::Configured::spawn_background_preview_reconcile(&live);
                }
                return Ok(());
            }
            if let Some((prev, weak)) = prev_to_release {
                drop(prev);
                let deadline = std::time::Instant::now() + Self::BG_PREEMPT_WAIT;
                while weak.strong_count() > 0 && std::time::Instant::now() < deadline {
                    std::thread::sleep(rrcloud_core::transfer::CANCEL_POLL_INTERVAL);
                }
                if let Some(still_running) = weak.upgrade() {
                    let mut slot = self
                        .engine
                        .lock()
                        .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                    if slot.inner.is_none() {
                        if slot.parked {
                            slot.released_in_flight = Arc::downgrade(&still_running);
                        } else {
                            slot.inner = Some(still_running);
                        }
                    }
                    return Err(SyncError::msg(
                        "previous sync operation is still draining; retry in a moment",
                    ));
                }
            }
            let configured = match self
                .open_with_bg_preempt(settings, creds, sync_root, state_dir, true, true)
            {
                Ok(c) => {
                    if force_reprobe {
                        c.mark_backend_reprobe_needed();
                    }
                    c
                }
                Err(imp::OpenError::AlreadyLocked(err)) => {
                    // Cold-start / deferred configure contention (Pixel 10a,
                    // 2026-12-31): if no engine is open yet, remember the
                    // pending config so subsequent foreground operations
                    // (`ensure_local`, `status`, `is_empty_placeholder`)
                    // self-heal once the background opener drops `state.redb`
                    // instead of stranding the app in `"sync manager is not
                    // configured"`. Never overwrite an already-live engine,
                    // and never clear `parked` if `release_for_background`
                    // raced in while we waited (§5.1).
                    let mut slot = self
                        .engine
                        .lock()
                        .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                    if slot.inner.is_none() {
                        slot.last_config = Some(cached);
                        slot.creds_persisted = false;
                        if slot.epoch == observed_epoch {
                            slot.parked = false;
                        }
                        slot.epoch = slot.epoch.wrapping_add(1);
                        self.configured.store(true, Ordering::SeqCst);
                    }
                    return Err(err);
                }
                Err(imp::OpenError::Other(err)) => return Err(err),
            };
            // Rebuild the in-memory stub mirror from the durable redb records
            // this `Configured` just reopened (§3.5): the mirror is written
            // only in-process by create_stub/ensure_local/run_evictor, so
            // without this seeding every stub persisted by a previous process
            // would read as a non-stub after restart and every guard site
            // would touch the 0-byte placeholder as content.
            let stubs = configured.stub_paths()?;
            let installed_cfg = {
                let mut slot = self
                    .engine
                    .lock()
                    .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                slot.last_config = Some(cached);
                slot.creds_persisted = true;
                self.configured.store(true, Ordering::SeqCst);
                if slot.parked && slot.epoch != observed_epoch {
                    // `release_for_background` ran while we were opening: keep
                    // the manager parked and drop the freshly-opened redb
                    // handle immediately so WorkManager can use `state.redb`.
                    None
                } else {
                    let arc = Arc::new(configured);
                    slot.inner = Some(Arc::clone(&arc));
                    slot.released_in_flight = Weak::new();
                    slot.parked = false;
                    slot.epoch = slot.epoch.wrapping_add(1);
                    Some(arc)
                }
            };
            let Some(installed_cfg) = installed_cfg else {
                return Ok(());
            };
            imp::Configured::spawn_background_preview_reconcile(&installed_cfg);
            {
                let mut set = self
                    .stub_set
                    .lock()
                    .map_err(|_| SyncError::msg("sync manager stub_set lock poisoned"))?;
                // This `configure` binds a fresh engine on `state_dir`, so the
                // mirror must reflect exactly that redb — start clean.
                set.clear();
                set.extend(stubs);
            }
            Ok(())
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (settings, creds, sync_root, state_dir);
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Returns the currently-open engine handle without triggering a reopen or
    /// preempting an in-process background cycle.
    #[cfg(feature = "sync")]
    fn live_configured(&self) -> Option<Arc<imp::Configured>> {
        self.engine.lock().ok()?.inner.clone()
    }

    /// The configured inner handle, cloned out so async work does not hold
    /// the lock across `.await`.
    ///
    /// Self-healing on foreground contention: if `onResume`'s
    /// [`Self::reacquire_after_foreground`] or a cold-start
    /// [`Self::configure`] failed because a background WorkManager cycle still
    /// held `state.redb` at that instant, `inner` stayed `None` while `parked`
    /// is `false` and `last_config` is `Some`. Re-trying reacquire via
    /// [`Self::reacquire_if_foreground`] means the foreground app preempts an
    /// in-process worker and recovers automatically the moment `state.redb` is
    /// free (without needing another background/foreground transition) and
    /// surfaces the real lock-busy error rather than a misleading `"sync
    /// manager is not configured"`. While `parked` is `true`, this never
    /// clears `parked` or steals the lock back (§5.1).
    #[cfg(feature = "sync")]
    fn configured(&self) -> Result<Arc<imp::Configured>, SyncError> {
        {
            let slot = self
                .engine
                .lock()
                .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
            if let Some(cfg) = slot.inner.as_ref() {
                return Ok(Arc::clone(cfg));
            }
            if slot.parked || slot.last_config.is_none() {
                return Err(SyncError::NotConfigured);
            }
        }
        self.reacquire_if_foreground(true)
    }

    /// Serialized foreground reacquire helper shared by [`Self::configured`]
    /// and [`Self::reacquire_after_foreground`]. Never clears `slot.parked`:
    /// if the app is backgrounded (before or during `SyncDb::open`), this
    /// drops any freshly-opened handle immediately and returns
    /// [`SyncError::NotConfigured`].
    #[cfg(feature = "sync")]
    fn reacquire_if_foreground(
        &self,
        wait_for_preempt: bool,
    ) -> Result<Arc<imp::Configured>, SyncError> {
        let _reopen = if wait_for_preempt {
            self.reopen_lock
                .lock()
                .map_err(|_| SyncError::msg("sync manager reopen lock poisoned"))?
        } else {
            // Non-blocking path (`onResume` on Android's UI main thread): if a
            // background worker thread already holds `reopen_lock` (e.g.
            // waiting on `BG_PREEMPT_WAIT`), do not stall the UI thread — that
            // thread is already reopening `state.redb`.
            match self.reopen_lock.try_lock() {
                Ok(guard) => guard,
                Err(std::sync::TryLockError::WouldBlock) => return Err(SyncError::NotConfigured),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err(SyncError::msg("sync manager reopen lock poisoned"));
                }
            }
        };
        loop {
            let (cached, observed_epoch, persist_creds) = {
                let mut slot = self
                    .engine
                    .lock()
                    .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                if slot.parked {
                    return Err(SyncError::NotConfigured);
                }
                if let Some(cfg) = slot.inner.as_ref() {
                    return Ok(Arc::clone(cfg));
                }
                // If an in-flight foreground cycle from BEFORE
                // `release_for_background` is still holding our previous
                // `Arc<Configured>` clone (and thus the redb lock), re-attach
                // that exact live handle atomically under the same lock
                // instead of calling `SyncDb::open` against our own handle.
                if let Some(live) = slot.released_in_flight.upgrade() {
                    slot.released_in_flight = Weak::new();
                    slot.inner = Some(Arc::clone(&live));
                    drop(slot);
                    self.reseed_stub_mirror(&live);
                    return Ok(live);
                }
                let Some(cached) = slot.last_config.clone() else {
                    return Err(SyncError::NotConfigured);
                };
                (cached, slot.epoch, !slot.creds_persisted)
            };

            let (settings, creds, sync_root, state_dir) = cached;
            let fresh = Arc::new(
                self.open_with_bg_preempt(
                    settings,
                    creds,
                    sync_root,
                    state_dir,
                    persist_creds,
                    wait_for_preempt,
                )
                .map_err(imp::OpenError::into_sync_error)?,
            );

            {
                let mut slot = self
                    .engine
                    .lock()
                    .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                if slot.parked {
                    drop(slot);
                    drop(fresh);
                    return Err(SyncError::NotConfigured);
                }
                if let Some(existing) = slot.inner.as_ref() {
                    let existing = Arc::clone(existing);
                    drop(slot);
                    drop(fresh);
                    return Ok(existing);
                }
                if slot.epoch != observed_epoch {
                    // Lifecycle transitioned while `SyncDb::open` ran; drop
                    // the stale handle before re-checking current state.
                    drop(slot);
                    drop(fresh);
                    continue;
                }
                slot.inner = Some(Arc::clone(&fresh));
                slot.released_in_flight = Weak::new();
                if persist_creds {
                    slot.creds_persisted = true;
                }
            }

            self.reseed_stub_mirror(&fresh);
            imp::Configured::spawn_background_preview_reconcile(&fresh);
            return Ok(fresh);
        }
    }

    /// The §5.1 Android foreground→background handoff (P5 review round-1
    /// major). Drops the open `Arc<imp::Configured>` — and with it, once
    /// every other clone (e.g. an in-flight [`run_once`](Self::run_once))
    /// has also dropped, the redb `Database` handle and the OS file lock it
    /// holds on `state_dir/state.redb`.
    ///
    /// Why this exists: ARCHITECTURE.md §5.1 says redb's file lock plus an
    /// in-process `Mutex` "make app-process and worker-process cycles
    /// mutually exclusive", which is meant to bound a single *in-flight
    /// cycle* — not the app's entire time in the background. Before this
    /// method, [`Self::configure`] opened its `Configured` once and nothing
    /// ever closed it short of process death, so `rrcloud_core::android::
    /// bridge`'s independent redb open (run from `SyncCycleWorker`/
    /// `DcimScanWorker`, possibly in the very same OS process under
    /// WorkManager's default in-process executor) saw the lock held —
    /// and backed off with `RetryLockHeld` — for as long as the app
    /// process merely stayed alive in the background, which on stock
    /// Android can be indefinitely. The Kotlin side calls this from
    /// `RrcloudPlugin.onStop()` (`tauri-plugin-rrcloud`'s JNI
    /// `releaseStateLock`/`reacquireStateLock` pair, `android_integration.
    /// rs`) so a backgrounded-but-alive app actually yields the lock to
    /// WorkManager between foreground sessions.
    ///
    /// Leaves [`Self::is_configured`] `true`: the manager is conceptually
    /// still configured, merely parked. Any call that needs the engine
    /// while parked sees [`SyncError::NotConfigured`] (exactly the same
    /// error an unconfigured manager would give) until
    /// [`Self::reacquire_after_foreground`] runs — acceptable because the
    /// only caller is the Android lifecycle hook, which always pairs a
    /// `release` with a later `reacquire` before the foregrounded webview
    /// could issue a sync command.
    ///
    /// Idempotent: a no-op `Ok(())` when never configured or already
    /// released (some OEM skins can fire the lifecycle callback more than
    /// once in a row).
    pub fn release_for_background(&self) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            let prev = {
                let mut slot = self
                    .engine
                    .lock()
                    .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                slot.parked = true;
                slot.epoch = slot.epoch.wrapping_add(1);
                slot.fg_cancel.cancel();
                let prev = slot.inner.take();
                if let Some(ref cfg) = prev {
                    slot.released_in_flight = Arc::downgrade(cfg);
                }
                prev
            };
            // Dropping `prev` outside the lock frees the redb lock immediately
            // when no in-flight foreground cycle holds a clone; if one does,
            // its `fg_cancel` flag was just tripped and `released_in_flight`
            // lets a quick return to foreground re-attach it cleanly.
            drop(prev);
            Ok(())
        }
        #[cfg(not(feature = "sync"))]
        {
            Ok(())
        }
    }

    /// The other half of [`Self::release_for_background`]: marks the manager
    /// as foreground again and restores the engine from either an in-flight
    /// foreground cycle's live `Arc<Configured>` (atomic re-attach, avoiding
    /// self-lockout on our own redb handle) or the parameters cached by the
    /// last successful [`Self::configure`] call.
    ///
    /// Idempotent in both directions it needs to be: `Ok(())` without
    /// reopening anything when `inner` is already `Some` (cold start calls
    /// this from `onResume` too, before any `configure` has ever run, or a
    /// stray double-fire of the lifecycle callback), and `Ok(())` without
    /// error when nothing has ever been configured (`last_config` is
    /// `None`) — there is nothing to reacquire yet, and that is not a
    /// failure.
    ///
    /// If another opener (such as a WorkManager background cycle) still holds
    /// `state.redb` at the instant `onResume` runs, this returns that lock
    /// error while leaving the manager unparked so subsequent foreground calls
    /// self-heal automatically via [`Self::configured`] as soon as the worker
    /// releases the lock.
    pub fn reacquire_after_foreground(&self) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            // Signal any in-process WorkManager bridge cycle to yield
            // `state.redb` right away (non-blocking — this runs on Android's
            // `onResume` UI thread). Even on a cold start before `configure()`
            // runs, preempting here lets the worker unwind before the webview
            // even finishes booting.
            rrcloud_core::cycle::preempt_background_cycle();
            {
                let mut slot = self
                    .engine
                    .lock()
                    .map_err(|_| SyncError::msg("sync manager lock poisoned"))?;
                slot.parked = false;
                if slot.inner.is_some() || slot.last_config.is_none() {
                    return Ok(());
                }
            }
            match self.reacquire_if_foreground(false) {
                Ok(_) => Ok(()),
                // If `release_for_background` raced in right after we cleared
                // `parked`, staying parked without holding redb is correct.
                Err(SyncError::NotConfigured) => Ok(()),
                Err(e) => Err(e),
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            Ok(())
        }
    }

    /// Runs one full sync cycle to quiescence: admit quiesced-dirty items,
    /// pump the upload queue, publish the staged journal, poll the inbound
    /// journal and apply it, then pump the download queue (§3.3, driven by
    /// the rrcloud-core engine pure functions). Returns the resulting
    /// [`SyncStatus`].
    pub async fn run_once(&self) -> Result<SyncStatus, SyncError> {
        #[cfg(feature = "sync")]
        {
            self.run_once_with_cancel(&rrcloud_core::transfer::CancelFlag::new())
                .await
        }
        #[cfg(not(feature = "sync"))]
        {
            Err(SyncError::FeatureDisabled)
        }
    }

    #[cfg(feature = "sync")]
    async fn run_once_with_cancel(
        &self,
        cancel: &rrcloud_core::transfer::CancelFlag,
    ) -> Result<SyncStatus, SyncError> {
        if cancel.is_cancelled() {
            return Ok(SyncStatus::default());
        }
        let cfg = self.configured()?;
        // The mirror/event/thumb refresh below runs even when the cycle
        // reports a per-item failure: every lane still ran (see
        // `drain_uploads`), so stubs it created must read as stubs.
        let status = cfg.run_cycle_with_cancel(cancel).await;
        // §3.5: reseed the in-memory stub mirror from the durable records so
        // the cloud stubs this cycle just materialized read as stubs (the
        // guard sites hydrate them on open/edit; the grid shows placeholders).
        // Authoritative: stub_paths is exactly the placeholder-state items
        // (Stub, PendingDown, Downloading), so an item hydrated this cycle
        // correctly drops out.
        self.reseed_stub_mirror(&cfg);
        // §3.8: push the post-cycle status + per-item deltas to the webview
        // so the badge and grid icons settle without a poll.
        self.publish_sync_events();
        // §3.5: the stub thumbs this cycle fetched light up their grid
        // tiles now, not on the next scroll.
        self.surface_seeded_thumbs(&cfg);
        status
    }

    /// Rebuilds the in-memory stub mirror from the durable `Stub` records
    /// (§3.5). Called after every cycle — including one another engine ran
    /// (see [`Self::spawn_foreground_cycle`]) — so `is_stub` answers for
    /// stubs created outside this manager's own code paths.
    #[cfg(feature = "sync")]
    fn reseed_stub_mirror(&self, cfg: &imp::Configured) {
        if let Ok(stubs) = cfg.stub_paths()
            && let Ok(mut set) = self.stub_set.lock()
        {
            set.clear();
            set.extend(stubs);
        }
    }

    /// Links the stub thumbs the last cycle fetched into the webview cache
    /// and emits `thumbnail-generated` for each, so a received photo's tile
    /// fills in while the user is looking at the grid (§3.5). A no-op
    /// without an app handle (tests / headless).
    #[cfg(feature = "sync")]
    fn surface_seeded_thumbs(&self, cfg: &imp::Configured) {
        let seeded = cfg.take_seeded_thumb_paths();
        if seeded.is_empty() {
            return;
        }
        let Some(app) = self.app.lock().unwrap_or_else(|e| e.into_inner()).clone() else {
            return;
        };
        let cache_dir = match crate::library::thumbnails::resolve_thumbnail_cache_dir(&app) {
            Ok(dir) => dir,
            Err(e) => {
                log::warn!("stub thumbs: thumbnail cache dir: {e}");
                return;
            }
        };
        for path in seeded {
            if let Some((small, medium, generation)) =
                cfg.link_stub_thumbs_into_cache_with(&path, &cache_dir, false)
            {
                crate::library::thumbnails::emit_thumbnail_seeded(
                    &app,
                    &path.to_string_lossy(),
                    &small.to_string_lossy(),
                    &medium.to_string_lossy(),
                    generation,
                );
            }
        }
    }

    /// Kicks one in-process sync cycle on a dedicated thread and returns
    /// immediately (§3.3 foreground driver, backing the `sync_run_cycle`
    /// command). The cycle runs through [`Self::run_once`], which emits the
    /// live §3.8 `sync-status` / `sync-item-state` events as it progresses — so
    /// the webview badges animate through pending → synced while the user
    /// watches, and the inbound poll bootstraps the bucket's photos into the
    /// library. A no-op when sync is off / unconfigured, or when a foreground
    /// cycle is already running (the `fg_cycle_running` guard). The cycle's
    /// future is `!Send` (the transfer lanes), so it is created and polled
    /// entirely on the spawned thread's own current-thread runtime; only the
    /// `Send` `Arc<Self>` crosses the thread boundary.
    pub fn spawn_foreground_cycle(self: &Arc<Self>) {
        #[cfg(feature = "sync")]
        {
            let cancel = {
                let Ok(mut slot) = self.engine.lock() else {
                    return;
                };
                if !self.is_configured() || slot.parked {
                    return;
                }
                if self.fg_cycle_running.swap(true, Ordering::SeqCst) {
                    return; // a foreground cycle is already in flight
                }
                let cancel = rrcloud_core::transfer::CancelFlag::new();
                slot.fg_cancel = cancel.clone();
                cancel
            };
            let me = Arc::clone(self);
            std::thread::spawn(move || {
                // Process-wide single cycle (§5.1, `rrcloud_core::cycle`): on
                // Android the bridge's WorkManager cycle shares this lock, and
                // it works the same redb and library root. If it is mid-cycle,
                // do not run a second one alongside it (that overlap is how a
                // Stub record ended up over a fully downloaded original) —
                // just refresh what the webview sees from the durable state
                // and let the next tick run a full cycle.
                let Some(_cycle) = rrcloud_core::cycle::try_lock_cycle() else {
                    // Another in-process cycle holds CYCLE_LOCK; refresh from
                    // an already-open handle without triggering preemption or
                    // reopening `state.redb` on this backoff path.
                    if let Some(cfg) = me.live_configured() {
                        me.reseed_stub_mirror(&cfg);
                        me.publish_sync_events();
                    }
                    me.fg_cycle_running.store(false, Ordering::SeqCst);
                    return;
                };
                let outcome = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| SyncError::msg(format!("foreground cycle runtime: {e}")))
                    .and_then(|rt| rt.block_on(me.run_once_with_cancel(&cancel)).map(|_| ()));
                if let Err(e) = outcome {
                    log::warn!("foreground sync cycle failed: {e}");
                }
                me.fg_cycle_running.store(false, Ordering::SeqCst);
            });
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = self;
        }
    }

    /// A status snapshot without running a cycle.
    pub fn status(&self) -> SyncStatus {
        #[cfg(feature = "sync")]
        {
            match self.configured() {
                Ok(cfg) => cfg.status_snapshot(0, 0),
                Err(_) => SyncStatus::default(),
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            SyncStatus::default()
        }
    }

    /// Emits the §3.8 live-status events — `sync-status` (always) plus the
    /// batched `sync-item-state` deltas since the previous call — through the
    /// app handle set in [`start_in_setup`]. A silent no-op when no app handle
    /// is set (tests / headless) or sync is off / unconfigured. Called at the
    /// end of each cycle, right after a local change marks an item dirty, and
    /// after a hydration, so the header badge and the per-photo grid icons
    /// track state live without the webview polling `sync_status`.
    pub fn publish_sync_events(&self) {
        let app = match self.app.lock().unwrap_or_else(|e| e.into_inner()).clone() {
            Some(app) => app,
            None => return,
        };
        #[cfg(feature = "sync")]
        {
            let Ok(cfg) = self.configured() else {
                return;
            };
            let status = cfg.status_snapshot(0, 0);
            let state = match status.state {
                SyncState::Idle => "idle",
                SyncState::Syncing => "syncing",
                SyncState::Offline => "offline",
                SyncState::Error => "error",
            };
            crate::sync::events::emit_status(
                &app,
                &crate::sync::events::SyncStatusEvent {
                    state: state.to_string(),
                    pending_up: status.pending_up,
                    pending_down: status.pending_down,
                    // Byte accounting is not tracked yet (object counts only).
                    bytes_up: 0,
                    bytes_down: 0,
                    dirty_unbacked: status.dirty_unbacked,
                },
            );

            let now = cfg.item_state_map();
            let mut last = self
                .last_item_states
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let changed = crate::sync::events::diff_item_states(&last, &now);
            if !changed.is_empty() {
                crate::sync::events::emit_item_states(&app, &changed);
                *last = now;
            }
            cfg.flush_evicted_medium_alias_events(Some(&app));
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = app;
        }
    }

    /// Number of dirty (not-yet-backed-up) items in the state store — the
    /// churn-gate observable for the chokepoint tests and §3.3 exit-flush
    /// accounting.
    pub fn dirty_count(&self) -> usize {
        #[cfg(feature = "sync")]
        {
            match self.configured() {
                Ok(cfg) => cfg.dirty_count(),
                Err(_) => 0,
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            0
        }
    }

    /// The §3.4 step-5 entry point the chokepoint reaches through the
    /// global-manager hook: record that `sidecar_path` was saved with a
    /// changed semantic hash, mapping it to a relkey relative to
    /// `sync_root` and marking the item dirty for the next cycle.
    pub fn note_local_sidecar(&self, sidecar_path: &std::path::Path, origin: WriteOrigin) {
        #[cfg(feature = "sync")]
        {
            if let Ok(cfg) = self.configured() {
                cfg.note_local_sidecar(sidecar_path, origin);
                // §3.8: a user edit just marked this item dirty — flip its grid
                // icon to the upload indicator now, not at the next cycle.
                self.publish_sync_events();
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (sidecar_path, origin);
        }
    }

    /// §2.9 save-site intake: the local `albums.json` / `presets.json` at
    /// `local_path` was just written. Relativize its in-root image / LUT
    /// paths to `rr://`, store the device-local path so the apply loop can
    /// write a converged document back here, and mark the meta kind dirty
    /// for the next cycle. Best-effort (never panics at the upstream save
    /// site). Only compiled under the `sync` feature — its sole caller, the
    /// feature-gated `hooks::imp` shim, carries the parity guarantee for
    /// `--no-default-features` (album/preset save stays plain local JSON).
    #[cfg(feature = "sync")]
    pub fn note_local_meta(&self, kind: crate::sync::MetaKind, local_path: &std::path::Path) {
        if let Ok(cfg) = self.configured() {
            cfg.note_local_meta(kind, local_path);
        }
    }

    /// A new original landed locally (import / derived output / duplicate /
    /// copy): records it through the §2.5 intake, keyed by its own relkey,
    /// so the next cycle uploads it (§3.4 new-original hooks). Best-effort.
    pub fn note_new_original(&self, path: &std::path::Path) {
        #[cfg(feature = "sync")]
        {
            if let Ok(cfg) = self.configured() {
                cfg.note_new_original(path);
                // §3.8: a freshly imported/derived original is now pending
                // upload — surface its grid icon immediately.
                self.publish_sync_events();
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = path;
        }
    }

    /// A local item was deleted (§2.7 soft delete). DEFERRED: currently only
    /// logs — nothing durable is recorded and no remote tombstone is produced
    /// yet (v1 debt; `EngineConsumer` applies only Put/Del inbound in P1).
    pub fn note_deleted(&self, path: &std::path::Path) {
        #[cfg(feature = "sync")]
        {
            if let Ok(cfg) = self.configured() {
                cfg.note_deleted(path);
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = path;
        }
    }

    /// A local item was moved/renamed (§2.7). DEFERRED: currently only logs —
    /// nothing durable is recorded and no remote move is produced yet (same
    /// status as `note_deleted`).
    pub fn note_moved(&self, from: &std::path::Path, to: &std::path::Path) {
        #[cfg(feature = "sync")]
        {
            if let Ok(cfg) = self.configured() {
                cfg.note_moved(from, to);
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (from, to);
        }
    }

    /// The §3.7 editor-hold flush hint for `path`. The P1 admission policy
    /// quiesces every dirty item, so this is advisory for now.
    pub fn note_flush_hint(&self, path: &std::path::Path) {
        #[cfg(feature = "sync")]
        {
            let _ = (self.configured(), path);
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = path;
        }
    }

    /// How many times the chokepoint has notified this manager of a
    /// semantically-changed sidecar save — the §2.5 churn-gate observable
    /// the chokepoint tests assert on (a churn rewrite must not bump it).
    pub fn notify_count(&self) -> usize {
        #[cfg(feature = "sync")]
        {
            match self.configured() {
                Ok(cfg) => cfg.notify_count(),
                Err(_) => 0,
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            0
        }
    }

    // ---- §3.5 stubs / hydration / pinning / eviction / thumb seeding ----

    /// Whether `path` is currently a 0-byte cloud stub (§3.5). Reads the
    /// in-memory [`Self::stub_set`] mirror, so it is cheap and answers even
    /// in an inert / sync-off build (always `false` there). Backs
    /// [`crate::sync::hooks::is_stub`] and, through it,
    /// `file_management::is_cloud_placeholder`.
    pub fn is_stub(&self, path: &Path) -> bool {
        let in_mirror = match self.stub_set.lock() {
            Ok(set) => set.contains(path),
            Err(poisoned) => poisoned.into_inner().contains(path),
        };
        in_mirror && !has_nonempty_file(path)
    }

    /// A locally present smart preview for the stub at `path` (§4.4), or
    /// `None` when sync is off, `path` is not a stub, or no proxy DNG has been
    /// downloaded. Backs [`crate::sync::hooks::proxy_handle`]; the proxy-mode
    /// loader branch uses it to decode the preview while reporting the
    /// original (journal) dimensions. Consults the durable preview store
    /// (`previews/<content_id>.pxy.dng`) and the item's journaled `(w, h)`
    /// (§4.4).
    pub fn proxy_handle(&self, path: &Path) -> Option<super::hooks::ProxyHandle> {
        #[cfg(feature = "sync")]
        {
            self.configured()
                .ok()
                .and_then(|cfg| cfg.proxy_handle(path))
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = path;
            None
        }
    }

    /// §4.3 / §4.4 editor smart-preview lookup with on-demand S3 fetch:
    /// resolves a local `.pxy.dng` or downloads `.rrcloud/v1/previews/<cid>.pxy.dng`
    /// for cloud stubs (and, when `prefer_for_resident` is set, also for
    /// tracked resident RAW originals under Low-RAM mode or tight memory).
    /// `load` ties an on-demand fetch to the editor load it serves: once that
    /// load is superseded the fetch is cancelled, or never started if it was
    /// still waiting for one of the bounded fetch permits. `None` is a lookup
    /// nothing can supersede.
    pub fn editor_proxy_handle(
        &self,
        path: &Path,
        prefer_for_resident: bool,
        load: Option<&super::hooks::EditorLoadToken>,
    ) -> Option<super::hooks::ProxyHandle> {
        #[cfg(feature = "sync")]
        {
            self.configured()
                .ok()
                .and_then(|cfg| cfg.editor_proxy_handle_where(path, || prefer_for_resident, load))
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (path, prefer_for_resident, load);
            None
        }
    }

    /// Like [`Self::editor_proxy_handle`], evaluating the resident-RAW RAM
    /// probe lazily only after confirming this manager is configured and `path`
    /// is a tracked resident RAW inside `sync_root`.
    pub fn editor_proxy_handle_auto(
        &self,
        path: &Path,
        load: Option<&super::hooks::EditorLoadToken>,
    ) -> Option<super::hooks::ProxyHandle> {
        #[cfg(feature = "sync")]
        {
            self.configured().ok().and_then(|cfg| {
                cfg.editor_proxy_handle_where(
                    path,
                    || {
                        crate::sync::low_memory::is_active()
                            || crate::sync::hooks::imp_resident_raw_exceeds_ram(path)
                    },
                    load,
                )
            })
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (path, load);
            None
        }
    }

    /// §4.3 importing-client generation entry point: build and durably store
    /// the smart preview + thumbs for the local original at `path` (callable by
    /// the P4 headless-worker backfill as well). A no-op when sync is off; a
    /// best-effort no-op when `path` is not a decodable, fully-synced original.
    pub fn generate_proxy_for(&self, path: &Path) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            match self.configured() {
                Ok(cfg) => cfg.generate_and_store_proxy(path),
                Err(_) => Ok(()),
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = path;
            Ok(())
        }
    }

    /// Records `path` as a stub in the in-memory mirror. The durable
    /// `ItemState::Stub` record and the 0-byte file are written by
    /// [`Self::create_stub`]; this keeps the fast-path set in sync.
    #[cfg(feature = "sync")]
    fn mark_stub(&self, path: &Path, is_stub: bool) {
        let mut set = match self.stub_set.lock() {
            Ok(set) => set,
            Err(poisoned) => poisoned.into_inner(),
        };
        if is_stub {
            set.insert(path.to_path_buf());
        } else {
            set.remove(path);
        }
    }

    /// Creates a 0-byte cloud stub for a remote-only original at
    /// `image_path` (§3.5): writes the empty file, sets its mtime to the
    /// remote original's `remote_mtime_unix` via std `FileTimes` (so
    /// `compute_thumbnail_cache_hash` stays stable across a later
    /// hydration), and records an `ItemState::Stub` item carrying the
    /// remote `blake3_hex`/`size` so hydration and the eviction gate have
    /// the verified-remote facts.
    ///
    /// This is the API the engine apply / reconcile path drives when it
    /// learns of an original it does not hold locally (§3.5); the P2 tests
    /// drive it directly to stand in for that apply step.
    ///
    /// Contract: the caller MUST prove the original is absent / remote-only
    /// before invoking this. As a defensive backstop against a reconcile race
    /// or mis-decision, `create_stub` refuses (returns an error, writing
    /// nothing) when `image_path` already exists with real bytes and is not
    /// already a known stub, rather than truncating content it cannot recover.
    pub fn create_stub(
        &self,
        image_path: &Path,
        blake3_hex: &str,
        size: u64,
        remote_mtime_unix: i64,
    ) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured()?;
            cfg.create_stub(image_path, blake3_hex, size, remote_mtime_unix)?;
            self.mark_stub(image_path, true);
            Ok(())
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (image_path, blake3_hex, size, remote_mtime_unix);
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Ensures the original at `path` is present locally, hydrating a stub
    /// if needed (§3.5): resumable ranged GET through the transfer engine,
    /// blake3 verify, atomic rename over the stub, restore mtime, mark the
    /// item `Hydrated`, emit an `attest` journal entry, bump LRU last
    /// access, and emit `sync-hydrate-progress` / `sync-hydrated`.
    /// Idempotent: a no-op that returns `path` when the item is already
    /// local. Synchronous (the guard sites call it inline); the ranged
    /// download runs on a bounded worker runtime internally.
    pub fn ensure_local(&self, path: &Path, reason: &str) -> Result<PathBuf, SyncError> {
        #[cfg(feature = "sync")]
        {
            // Fast path: not a stub ⇒ the real bytes are already present
            // (idempotent hydration, the common guard-site case). A 0-byte
            // file is never "present": if the mirror is behind the durable
            // state (a reseed between the journal apply and the policy pass,
            // issue #37), hydrate from the record anyway rather than let the
            // caller read the placeholder as content.
            if !self.is_stub(path) && !is_empty_file(path) {
                return Ok(path.to_path_buf());
            }
            let cfg = self.configured()?;
            let hydrated = cfg.hydrate(path, reason)?;
            self.mark_stub(path, false);
            // §3.8: the stub is now the real original — emit `sync-hydrated`
            // and refresh the grid icon (stub → synced) for this path.
            if let Some(app) = self.app.lock().unwrap_or_else(|e| e.into_inner()).clone() {
                crate::sync::events::emit_hydrated(
                    &app,
                    &crate::sync::events::SyncHydratedEvent {
                        path: path.to_string_lossy().into_owned(),
                    },
                );
            }
            self.publish_sync_events();
            Ok(hydrated)
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = reason;
            Ok(path.to_path_buf())
        }
    }

    /// Pins (or unpins) the originals at `image_paths` so the evictor never
    /// reclaims them (§3.5). A directory path fans out to every item under
    /// it ("pin this folder offline"). Returns the number of items whose
    /// pin flag changed.
    pub fn pin_paths(&self, image_paths: &[PathBuf], pinned: bool) -> Result<usize, SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured()?;
            cfg.pin_paths(image_paths, pinned)
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (image_paths, pinned);
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Runs one LRU eviction pass (§3.5): keeps the sum of hydrated-original
    /// sizes `≤ settings.sync.cache_size_gb` by demoting the
    /// least-recently-accessed, **non-pinned**, `Synced`-state originals
    /// back to 0-byte stubs (restoring the remote mtime so thumbnail keys
    /// survive) — and **only** originals whose remote copy is
    /// content-verified: `verified_remote == true` and (an `attest` journal
    /// entry exists for the blake3 **or** a one-time full ranged-GET
    /// re-hash confirms the remote bytes). A hash mismatch routes the item
    /// to `corrupt_remote` and never evicts it (the "never evict unverified
    /// bytes" invariant).
    pub async fn run_evictor(&self) -> Result<EvictionReport, SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured()?;
            // The mirror is updated per item as the pass commits each stub
            // (see `Configured::evict_to_stub`), not only on a clean `Ok`, so a
            // mid-pass error cannot desync it from redb/disk.
            let mut on_evicted = |p: &Path| self.mark_stub(p, true);
            cfg.run_evictor(&mut on_evicted).await
        }
        #[cfg(not(feature = "sync"))]
        {
            Err(SyncError::FeatureDisabled)
        }
    }

    /// [`Self::run_evictor`] with an explicit byte budget instead of
    /// `settings.sync.cache_size_gb` — the test seam that exercises the LRU
    /// order and the verification gate at byte granularity (the public
    /// setting is whole gigabytes).
    pub async fn run_evictor_with_budget(
        &self,
        max_resident_bytes: u64,
    ) -> Result<EvictionReport, SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured()?;
            // The mirror is updated per item as the pass commits each stub
            // (see `Configured::evict_to_stub`), not only on a clean `Ok`, so a
            // mid-pass error cannot desync it from redb/disk.
            let mut on_evicted = |p: &Path| self.mark_stub(p, true);
            cfg.run_evictor_with_budget(max_resident_bytes, &mut on_evicted)
                .await
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = max_resident_bytes;
            Err(SyncError::FeatureDisabled)
        }
    }

    /// The current per-item sync-lane state for `image_path`, as the
    /// snake_case string the §3.8 `sync-item-state` event and the
    /// `ImageFile.sync_state` badge use (e.g. `"stub"`, `"hydrated"`,
    /// `"synced"`, `"corrupt_remote"`). `None` when the path has no item
    /// record (or sync is off). A read-only query, not part of the §3.5
    /// mutation surface.
    pub fn item_sync_state(&self, image_path: &Path) -> Option<String> {
        #[cfg(feature = "sync")]
        {
            self.configured()
                .ok()
                .and_then(|cfg| cfg.item_sync_state(image_path))
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = image_path;
            None
        }
    }

    /// Seeds a downloaded/engine-provided JPEG thumbnail (§3.5): stores it
    /// durably under `app_data_dir/rrcloud/thumbs/<content_id>_<variant>.jpg`
    /// and surfaces it to the webview by hard-linking (copy fallback) into
    /// `cache_thumbnails_dir/<hash>_<variant>.jpg`, where `<hash>` is the
    /// exact thumbnail cache key `generate_single_thumbnail_and_cache` looks
    /// up (path + mtime + current adjustments) — so the existing
    /// asset-protocol scope (`$APPCACHE/thumbnails/*`) and `tauri.conf.json`
    /// stay untouched. Returns the cache path that was linked. It does **not**
    /// emit `thumbnail-generated`: the §3.5 apply loop that fires that event
    /// after seeding is wired in the next unit (this fn takes no `AppHandle`).
    pub fn seed_thumbnail(
        &self,
        image_path: &Path,
        variant: ThumbVariant,
        jpeg_bytes: &[u8],
        cache_thumbnails_dir: &Path,
    ) -> Result<PathBuf, SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured()?;
            cfg.seed_thumbnail(image_path, variant, jpeg_bytes, cache_thumbnails_dir)
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (image_path, variant, jpeg_bytes, cache_thumbnails_dir);
            Err(SyncError::FeatureDisabled)
        }
    }

    /// The grid thumbnails for the cloud stub at `image_path` (§3.5 thumb
    /// seeding), linked into `cache_thumbnails_dir` under the generator's
    /// exact cache key: `Some((small, medium))` when the bucket's
    /// worker-generated thumbs are present in the durable store or could be
    /// fetched right now (two small GETs on a dedicated runtime — this is
    /// the thumbnail worker threads' on-demand path for stubs on screen);
    /// `None` when sync is off, the path is not a stub, or the preview worker
    /// has not published its thumbs yet (a negative-cache marker keeps the
    /// grid from re-asking the bucket on every repaint). Backs
    /// [`crate::sync::hooks::stub_thumbnails`].
    pub fn stub_thumbnails(
        &self,
        image_path: &Path,
        cache_thumbnails_dir: &Path,
    ) -> Option<(PathBuf, PathBuf)> {
        self.stub_thumbnails_with(image_path, cache_thumbnails_dir, false)
            .map(|(small, medium, _)| (small, medium))
    }

    pub fn stub_thumbnails_with(
        &self,
        image_path: &Path,
        cache_thumbnails_dir: &Path,
        force_regenerate: bool,
    ) -> Option<(PathBuf, PathBuf, Option<u64>)> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured().ok()?;
            if let Some(linked) = cfg.link_stub_thumbs_into_cache_with(
                image_path,
                cache_thumbnails_dir,
                force_regenerate,
            ) {
                return Some(linked);
            }
            use rrcloud_core::transfer::ThumbFetch;
            match cfg.fetch_stub_thumbs_blocking(image_path) {
                Ok(ThumbFetch::Fetched | ThumbFetch::Present) => cfg
                    .link_stub_thumbs_into_cache_with(
                        image_path,
                        cache_thumbnails_dir,
                        force_regenerate,
                    ),
                Ok(ThumbFetch::NotPublished | ThumbFetch::Throttled) => cfg
                    .link_stub_thumbs_into_cache_with(
                        image_path,
                        cache_thumbnails_dir,
                        force_regenerate,
                    ),
                Err(e) => {
                    log::debug!("stub thumbs: {}: {e}", image_path.display());
                    cfg.link_stub_thumbs_into_cache_with(
                        image_path,
                        cache_thumbnails_dir,
                        force_regenerate,
                    )
                }
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (image_path, cache_thumbnails_dir, force_regenerate);
            None
        }
    }

    pub fn touch_stub_medium_thumb(&self, image_path: &Path) {
        #[cfg(feature = "sync")]
        {
            if !self.is_stub(image_path) && !is_empty_file(image_path) {
                return;
            }
            if let Ok(cfg) = self.configured() {
                cfg.touch_stub_medium_thumb(image_path);
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = image_path;
        }
    }

    pub fn clear_seeded_medium_alias_locked(&self, alias_path: &Path) {
        let _ = self.take_seeded_medium_alias_locked(alias_path);
    }

    pub fn take_seeded_medium_alias_locked(&self, alias_path: &Path) -> Option<PathBuf> {
        #[cfg(feature = "sync")]
        {
            if let Some(cfg) = self.live_configured() {
                cfg.take_seeded_medium_alias_locked(alias_path)
            } else {
                rrcloud_core::transfer::clear_seeded_medium_alias_locked(None, alias_path);
                None
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = alias_path;
            None
        }
    }

    pub fn clear_seeded_medium_aliases_under(&self, cache_dir: &Path) {
        #[cfg(feature = "sync")]
        {
            if let Some(cfg) = self.live_configured() {
                cfg.clear_seeded_medium_aliases_under(cache_dir);
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = cache_dir;
        }
    }

    #[cfg(feature = "sync")]
    pub fn emit_evicted_medium_aliases(
        &self,
        evicted: Vec<rrcloud_core::transfer::EvictedMediumAlias>,
    ) {
        let app = self.app.lock().unwrap_or_else(|e| e.into_inner()).clone();
        imp::Configured::emit_evicted_medium_aliases_payload(evicted, app.as_ref());
    }

    pub fn note_cached_preview_removed(&self, removed_bytes: u64) {
        #[cfg(feature = "sync")]
        {
            if removed_bytes > 0
                && let Some(cfg) = self.live_configured()
            {
                cfg.note_preview_bytes_delta(0, removed_bytes);
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = removed_bytes;
        }
    }

    /// Raw `_medium.jpg` thumbnail bytes for the cloud stub at `image_path`
    /// (§3.5), fetched on demand if not already in the durable thumb store.
    /// Backs [`crate::sync::hooks::stub_medium_thumb_bytes`] for Quick Cull.
    pub fn stub_medium_thumb_bytes(&self, image_path: &Path) -> Option<Vec<u8>> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured().ok()?;
            cfg.stub_medium_thumb_bytes(image_path)
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = image_path;
            None
        }
    }

    /// Recorded `(width, height)` for a live `Stub` original when present in
    /// `SyncDb`, so `load_image` can check full-RAW RAM headroom before
    /// hydrating a stub whose smart preview is missing or undecodable.
    #[cfg(feature = "sync")]
    pub(crate) fn stub_recorded_dimensions(&self, image_path: &Path) -> Option<(u32, u32)> {
        self.configured()
            .ok()
            .and_then(|cfg| cfg.stub_recorded_dimensions(image_path))
    }

    // ---- §3.8 control surface (U8 command layer) --------------------------
    //
    // These back the Tauri command handlers in `sync::commands`. They are
    // genuine gaps over the existing engine primitives (which already ship in
    // rrcloud-core: `device_id`, `active_devices`, `recently_deleted`,
    // `restore_item`, the conflict relkey helpers, `retire_device`,
    // `reconcile_wholeness`). The bodies land in U8 green; U8 red leaves them
    // `todo!()` under the feature and inert (never-panicking) when sync is off,
    // so both cargo configs compile and the command tests fail on the gap.

    /// This device's registry id (§2.10), or `None` when sync is off or
    /// unconfigured. Backs `sync_status().device_id`.
    pub fn device_id(&self) -> Option<String> {
        #[cfg(feature = "sync")]
        {
            self.configured().ok().map(|cfg| cfg.device_id())
        }
        #[cfg(not(feature = "sync"))]
        {
            None
        }
    }

    /// The shared device registry (§2.10) for the settings device panel.
    /// Empty when sync is off or unconfigured. Backs
    /// `sync_status().peer_devices`.
    pub fn peer_devices(&self) -> Vec<PeerDevice> {
        #[cfg(feature = "sync")]
        {
            self.configured()
                .ok()
                .map(|cfg| cfg.peer_devices())
                .unwrap_or_default()
        }
        #[cfg(not(feature = "sync"))]
        {
            Vec::new()
        }
    }

    /// Soft-deleted items (§2.7) for the "Recently Deleted" view (§3.8).
    pub fn recently_deleted(&self) -> Result<Vec<RecentlyDeleted>, SyncError> {
        #[cfg(feature = "sync")]
        {
            self.configured()?.recently_deleted()
        }
        #[cfg(not(feature = "sync"))]
        {
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Restores a soft-deleted item (§2.7), re-queuing its download. Returns
    /// the paths restored (an item plus any associated sidecar).
    pub fn restore(&self, image_path: &Path) -> Result<Vec<PathBuf>, SyncError> {
        #[cfg(feature = "sync")]
        {
            self.configured()?.restore(image_path)
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = image_path;
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Resolves a §2.6 conflict on `image_path` from the UI (§3.8): keep the
    /// version-vector winner, or preserve the local loser as a copy.
    pub fn resolve_conflict(&self, image_path: &Path, keep: ConflictKeep) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            self.configured()?.resolve_conflict(image_path, keep)
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = (image_path, keep);
            Err(SyncError::FeatureDisabled)
        }
    }

    /// "Free up space" for specific paths (§3.5): evict the named hydrated
    /// originals back to 0-byte stubs (honoring the same verified-remote gate
    /// as [`Self::run_evictor`], never evicting unverified bytes), regardless
    /// of the LRU budget. Returns the number actually demoted.
    pub fn evict_paths(&self, image_paths: &[PathBuf]) -> Result<usize, SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured()?;
            // Mark the in-memory stub mirror as each stub commits (before the
            // fallible truncate inside `evict_to_stub`), mirroring
            // `run_evictor`'s per-item update so a mid-pass failure can never
            // leave redb/disk ahead of the mirror.
            let mut on_evicted = |p: &Path| self.mark_stub(p, true);
            cfg.evict_paths(image_paths, &mut on_evicted)
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = image_paths;
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Retires a device from the shared registry (§2.10) from the settings
    /// device panel.
    pub async fn retire_device(&self, device_id: &str) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = self.configured()?;
            cfg.retire_device(device_id).await
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = device_id;
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Kicks the §3.5 "Verify library" reconcile: re-advertises any
    /// wholeness-violating tombstoned items and `HEAD`s every backed original
    /// against the remote, so the report's `missing` / `corrupt` reflect real
    /// local-vs-remote facts (not a hardcoded clean bill). Backs the settings
    /// "Verify library" action.
    pub async fn verify_library(&self) -> Result<VerifyReport, SyncError> {
        #[cfg(feature = "sync")]
        {
            self.configured()?.verify_library().await
        }
        #[cfg(not(feature = "sync"))]
        {
            Err(SyncError::FeatureDisabled)
        }
    }

    /// Bounded opportunistic flush of queued small sidecar uploads on exit
    /// (§3.3): drains within `budget`, or returns cleanly on timeout —
    /// never hangs.
    pub async fn exit_flush(&self, budget: Duration) -> Result<(), SyncError> {
        #[cfg(feature = "sync")]
        {
            let cfg = match self.configured() {
                Ok(cfg) => cfg,
                // Nothing to flush when unconfigured — a clean, immediate
                // return (never an error on the shutdown path).
                Err(_) => return Ok(()),
            };
            // Hard-bound the drain so shutdown can never hang: on timeout we
            // return cleanly, leaving queued work durable for the next run.
            match tokio::time::timeout(budget, cfg.flush_uploads()).await {
                Ok(result) => result,
                Err(_) => {
                    log::warn!("exit flush timed out after {budget:?}; queued work left durable");
                    Ok(())
                }
            }
        }
        #[cfg(not(feature = "sync"))]
        {
            let _ = budget;
            Ok(())
        }
    }
}

/// Wires the manager into `setup()` next to `start_thumbnail_workers`
/// (§3.3): installs it as the process-global manager the hooks route
/// through. This unit installs the manager only — it is left unconfigured,
/// so sync is inert until the P2 command layer lands. The §3.3 supervisor
/// task and the credential/settings load are part of that P2 work (command
/// registration / `configure`, per UPSTREAM_TOUCHES.md), not this unit.
pub fn start_in_setup(app: &tauri::AppHandle, manager: &Arc<SyncManager>) {
    // Retain the app handle so the engine can emit `sync-*` live-status events
    // (§3.8) from its cycle / local-change / hydrate paths.
    use tauri::Manager;
    *manager.app.lock().unwrap_or_else(|e| e.into_inner()) = Some(app.clone());
    if let Some(state) = app.try_state::<crate::app::state::AppState>() {
        manager.set_memory_budget(Some(Arc::clone(&state.memory_budget)));
    }
    crate::sync::install_global_manager(manager.clone());
    #[cfg(feature = "sync")]
    {
        let settings = crate::app::settings::load_settings(app.clone()).unwrap_or_default();
        crate::sync::low_memory::apply_profile(app, &settings);
    }
}

#[cfg(feature = "sync")]
mod imp {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rrcloud_core::clock::{
        Candidate, DeviceId, VersionVector, compare, identity_order_wins_remote,
    };
    use rrcloud_core::engine::{
        ChangeOutcome, EngineConsumer, LocalScan, admit_pending, item_local_path,
        notify_local_change, recently_deleted as engine_recently_deleted, reconcile_wholeness,
        restore_item,
    };
    use rrcloud_core::journal::{JournalEntry, Kind, Op};
    use rrcloud_core::keys::{RelKey, ThumbSize, relkey};
    use rrcloud_core::manifest::poll_and_catch_up_with_cancel;
    use rrcloud_core::meta::{self, MetaDecision, MetaHead};
    use rrcloud_core::publisher::{enqueue_entry, publish_pending};
    use rrcloud_core::s3::{PutObjectOptions, S3Client, S3Config};
    use rrcloud_core::semhash::{Blake3Hex, ContentId};
    use rrcloud_core::state::{ItemRecord, ItemState, StateError, SyncDb};
    use rrcloud_core::transfer::{
        BackendProfile, CANCEL_POLL_INTERVAL, CancelFlag, ExpectedDownload, PreviewFetch,
        PreviewLeaseSet, ThumbFetch, TransferConfig, TransferError, admit_local_proxy,
        bucket_key_for, download_item, enforce_preview_store_budget_reporting_with_leases,
        fetch_stub_medium_thumb, fetch_stub_preview, fetch_stub_preview_cancellable,
        fetch_stub_small_thumb, fetch_stub_thumbs, install_cached_stub_preview, local_target_path,
        preview_store_usage_bytes, probe_backend, pump_downloads,
        pump_stub_previews_budgeted_with_leases, pump_stub_thumbs_budgeted, pump_uploads,
        repair_stub_state_drift, stored_backend_profile, stub_preview_path, stub_preview_present,
        stub_small_thumb_present, stub_thumb_path,
    };

    use super::{
        ConflictKeep, EvictionReport, PeerDevice, RecentlyDeleted, SyncError, SyncState,
        SyncStatus, ThumbVariant, VerifyReport,
    };
    use crate::app::settings::SyncSettings;
    use crate::sync::credentials::Credentials;
    use crate::sync::{MetaKind, WriteOrigin};

    /// Transfer concurrency per lane (§2.4 / §3.3). Small and fixed: the
    /// desktop app is not the bulk worker.
    const TRANSFER_CONCURRENCY: usize = 2;

    /// Bucket thumbs fetched for cloud stubs per foreground cycle (§3.5).
    /// Two small GETs each. The foreground cycle runs on focus and every
    /// minute, so a library of a few thousand received photos fills in over
    /// the first session; whatever is on screen sooner is fetched on demand
    /// by the thumbnail generator itself.
    const STUB_THUMBS_PER_CYCLE: usize = 96;

    /// Smart previews generated per `run_cycle` (§4.3). Small: generation is a
    /// full raw decode + demosaic, scheduled on the thumbnail worker priority
    /// tier in the architecture; the desktop cycle only nibbles the backlog.
    const PROXY_BACKFILL_PER_CYCLE: usize = 2;

    /// Remote `.pxy.dng` smart previews prefetched per foreground cycle (§4.3).
    const STUB_PREVIEWS_PER_CYCLE: usize = 4;
    const STUB_PREVIEWS_PER_CYCLE_LOW_MEM: usize = 2;

    /// On-demand editor smart-preview GETs allowed at once, process-wide
    /// (PR 68 review). Each one buffers and validates up to
    /// `MAX_STUB_PREVIEW_BYTES` (64 MiB) on its own thread and runtime, and
    /// only the newest editor load wants its result, so the bound is small
    /// and fixed: one for the current photo, one so that photo does not wait
    /// the poll interval a just-superseded fetch takes to notice and let go.
    const EDITOR_PREVIEW_FETCH_PERMITS: usize = 2;

    /// The process-wide gate every editor preview fetch passes
    /// ([`Configured::editor_proxy_handle`]).
    static EDITOR_PREVIEW_FETCHES: FetchGate = FetchGate::new(EDITOR_PREVIEW_FETCH_PERMITS);

    /// A counting gate for blocking callers whose wait can be abandoned.
    /// `tokio::sync::Semaphore` does not fit: the editor lookup runs on a
    /// `spawn_blocking` thread, outside any runtime, and a waiter has to
    /// notice that its load was superseded, which no wake-up announces — so
    /// the wait is a condvar with the engine's `CANCEL_POLL_INTERVAL` as its
    /// timeout. Not fair, and it need not be: every waiter but the newest
    /// load is superseded and leaves on its own.
    pub(super) struct FetchGate {
        free: std::sync::Mutex<usize>,
        released: std::sync::Condvar,
    }

    /// One held permit of a [`FetchGate`]; dropping it returns the permit and
    /// wakes a waiter.
    pub(super) struct FetchPermit<'a>(&'a FetchGate);

    impl FetchGate {
        pub(super) const fn new(permits: usize) -> Self {
            Self {
                free: std::sync::Mutex::new(permits),
                released: std::sync::Condvar::new(),
            }
        }

        /// Blocks until a permit is free and takes it, or returns `None` as
        /// soon as `superseded` answers `true` — checked before the first
        /// attempt too, so a caller that is already stale never takes a
        /// permit from a live one.
        pub(super) fn acquire(&self, superseded: &dyn Fn() -> bool) -> Option<FetchPermit<'_>> {
            let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if superseded() {
                    return None;
                }
                if *free > 0 {
                    *free -= 1;
                    return Some(FetchPermit(self));
                }
                free = self
                    .released
                    .wait_timeout(free, CANCEL_POLL_INTERVAL)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }
    }

    impl Drop for FetchPermit<'_> {
        fn drop(&mut self) {
            *self.0.free.lock().unwrap_or_else(|e| e.into_inner()) += 1;
            self.0.released.notify_one();
        }
    }

    /// The content identity `record`'s smart preview and thumbs are keyed by
    /// (§1.2), or `None` when the record does not name one it can be trusted
    /// with: an explicit `content_id` that is not the record's `blake3`
    /// (a new or newer version whose id was not refreshed with its hash).
    /// Opening `previews/<content_id>.pxy.dng` for such a record would show a
    /// different photo and save crop and mask geometry against it, so the
    /// caller falls back to the original itself (PR 68 review). The rule
    /// lives in `rrcloud_core::transfer::stub_content_id`, which the engine's
    /// thumb and preview pumps use too: what the background cycle downloads
    /// and what the lookups in this module read are always the same id.
    fn tracked_content_id(record: &ItemRecord) -> Option<ContentId> {
        rrcloud_core::transfer::stub_content_id(record)
    }

    /// The write half of [`Configured::resolve_record_dims`], run inside the
    /// item's write transaction: fills the missing `(w, h)` and `content_id`
    /// of `stored` with the facts resolved for `seen`, the record the lookup
    /// read in an earlier transaction. `update_item` only pins the state, and
    /// sync can replace the item with another version in that same state
    /// between the two transactions; the dimensions (and, for a record that
    /// had only a `blake3`, the derived id) belong to the version that was
    /// read, so they are written only while `stored` still names that
    /// content. Returns `false`, leaving `stored` alone, when it does not —
    /// the lookup is then abandoned (PR 68 review).
    fn fill_preview_facts(
        stored: &mut ItemRecord,
        seen: &ItemRecord,
        content_id: &ContentId,
        (w, h): (u32, u32),
    ) -> bool {
        if stored.content_id != seen.content_id || stored.blake3 != seen.blake3 {
            return false;
        }
        if stored.w.is_none() {
            stored.w = Some(w);
        }
        if stored.h.is_none() {
            stored.h = Some(h);
        }
        if stored.content_id.is_none() {
            stored.content_id = Some(content_id.clone());
        }
        true
    }

    /// Write `bytes` to `path` via an exclusively created sibling temp file +
    /// rename, so concurrent writers never collide on a shared temp path and a
    /// crash mid-write never leaves a torn smart preview in the durable store.
    fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), SyncError> {
        use std::io::Write;
        use std::sync::atomic::AtomicU64;

        static SEQ: AtomicU64 = AtomicU64::new(0);

        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "out".to_owned());
        let pid = std::process::id();

        let (tmp, mut file) = loop {
            let seq = SEQ.fetch_add(1, Ordering::Relaxed);
            let candidate = parent.join(format!(".rr.tmp-{name}-{pid}-{seq}"));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&candidate)
            {
                Ok(f) => break (candidate, f),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(se(e)),
            }
        };
        if let Err(e) = file.write_all(bytes).and_then(|()| file.flush()) {
            drop(file);
            let _ = std::fs::remove_file(&tmp);
            return Err(se(e));
        }
        drop(file);
        if let Err(e) = std::fs::rename(&tmp, path) {
            let _ = std::fs::remove_file(&tmp);
            return Err(se(e));
        }
        Ok(())
    }

    /// How long a hydration that loses the single-driver race will wait for
    /// the in-flight transfer owning the item to finish before giving up and
    /// driving the download itself (§3.5). Generous: a guard-site hydration of
    /// a multi-tens-of-MB original over flaky mobile can legitimately take a
    /// while, and the winning downloader has no shorter bound either.
    const HYDRATE_INFLIGHT_WAIT: std::time::Duration = std::time::Duration::from_secs(600);

    /// The result of one `download_item` attempt inside [`Configured::hydrate`].
    enum HydrateOutcome {
        /// This call installed the verified bytes; its path.
        Installed(PathBuf),
        /// Another driver owns the live transfer (`download_item` refused with
        /// `StaleState{found: Downloading}`); the caller must wait, not fail.
        InFlight,
    }

    /// The result of [`Configured::wait_for_hydrated`].
    enum WaitOutcome {
        /// The in-flight transfer finished; the bytes are installed.
        Hydrated,
        /// The in-flight transfer condemned the remote as corrupt.
        Corrupt,
        /// The owner released the item to a retryable state (or the wait
        /// deadline passed); the caller should drive the download itself.
        Released,
    }

    /// Maps any displayable engine error into a [`SyncError`].
    fn se<E: std::fmt::Display>(e: E) -> SyncError {
        SyncError::Message(e.to_string())
    }

    /// Collapses the fine-grained per-item [`ItemState`] into the coarse UI
    /// vocabulary the library badge (`SyncItemBadge.tsx`) and the P2 listing's
    /// `ImageFile.sync_state` understand (§3.8). The four upload-lane states
    /// all read as `pending_up` (one up-arrow); the two download-lane states
    /// as `pending_down`. Keeping this the single source of the vocabulary is
    /// what makes the static listing badge and the live `sync-item-state`
    /// event agree — before this the raw `dirty`/`queued`/`uploading` strings
    /// matched no badge case, so uploading items showed no icon at all.
    pub(super) fn item_state_ui(state: ItemState) -> &'static str {
        match state {
            ItemState::Dirty | ItemState::Queued | ItemState::Uploading | ItemState::Verifying => {
                "pending_up"
            }
            ItemState::PendingDown | ItemState::Downloading => "pending_down",
            ItemState::Stub => "stub",
            ItemState::CorruptRemote => "corrupt_remote",
            ItemState::Conflict => "conflict",
            ItemState::Synced => "synced",
            ItemState::Hydrated => "hydrated",
        }
    }

    /// The file's mtime in unix nanoseconds, or 0 when unavailable.
    fn mtime_unix_ns(path: &Path) -> i64 {
        std::fs::metadata(path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0)
    }

    /// Wall-clock unix seconds (attest `ts`, §2.2).
    fn now_unix() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0)
    }

    /// A strictly-monotonic access stamp for the LRU order
    /// (`last_access_unix`, §3.5). Seeded from wall-clock **nanoseconds** so
    /// the ordering survives a process restart (newer bytes keep a larger
    /// stamp), but forced strictly increasing within the process via a
    /// process-global floor so two accesses in the same wall-clock
    /// nanosecond — two guard-site hydrations microseconds apart — still
    /// order deterministically (the eviction tests pin which of two
    /// back-to-back hydrations is the LRU victim). The field is documented
    /// as unix seconds but is only ever compared, never read as a clock, so
    /// a finer unit is safe.
    fn access_stamp() -> u64 {
        use std::sync::atomic::AtomicU64;
        static LAST: AtomicU64 = AtomicU64::new(0);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        loop {
            let prev = LAST.load(Ordering::Relaxed);
            let next = now.max(prev.saturating_add(1));
            if LAST
                .compare_exchange(prev, next, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                return next;
            }
        }
    }

    /// Drives one `async` body to completion from a **synchronous** caller
    /// that may itself be inside a tokio runtime (the §3.5 `ensure_local`
    /// guard sites run on the app's runtime). A nested `block_on` on the
    /// calling thread would panic with "Cannot start a runtime from within a
    /// runtime"; running on a dedicated thread that owns a fresh
    /// current-thread runtime removes the ambient runtime entirely, exactly
    /// as the §3.3 exit-flush wrapper does.
    fn run_blocking<T, F>(fut: F) -> Result<T, SyncError>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, SyncError>> + Send + 'static,
    {
        let handle = std::thread::spawn(move || -> Result<T, SyncError> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| se(format!("blocking runtime: {e}")))?;
            runtime.block_on(fut)
        });
        match handle.join() {
            Ok(result) => result,
            Err(_) => Err(se("blocking worker thread panicked")),
        }
    }

    /// Resolves the §2.4 backend profile without the `self.backend` cache
    /// (the cached path is [`Configured::ensure_backend`]): the persisted
    /// value if present, else a one-shot digest probe that persists itself.
    /// Used from the dedicated-thread hydrate runtime, which holds only
    /// owned clones.
    async fn resolve_backend(
        db: &SyncDb,
        s3: &S3Client,
        bucket: &str,
        force_reprobe: bool,
    ) -> Result<BackendProfile, SyncError> {
        if force_reprobe {
            return probe_backend(db, s3, bucket).await.map_err(se);
        }
        match stored_backend_profile(db).map_err(se)? {
            Some(b) => Ok(b),
            None => probe_backend(db, s3, bucket).await.map_err(se),
        }
    }

    /// The result of one [`Configured::act_meta_once`] pass — what the
    /// caller's resolve-and-verify retry loop should check next.
    enum MetaActOutcome {
        /// §2.6 case 1: the live state already satisfies our local edit
        /// (equal content, possibly under a *concurrent* vv — two devices
        /// independently producing the same bytes). Nothing is written to
        /// the shared key, so there is nothing to verify with a follow-up
        /// `HeadObject` — but the carried head (vv elementwise-maxed,
        /// exactly like the `AdoptRemote`/`Conflict` arms) must still be
        /// adopted into the cache, or a LATER genuinely concurrent edit
        /// would be resolved against a stale local vv.
        Converged(MetaHead),
        /// The defensive "no remote published yet, and no local edit of our
        /// own either" case: nothing to do and nothing to adopt. Unreached
        /// in practice — the caller already short-circuits before ever
        /// resolving when there is neither a remote nor a pending local
        /// edit — but kept distinct from `Converged` since there is no head
        /// to merge here.
        Noop,
        /// The decision was made against a remote read that a fresh
        /// recheck, taken immediately before committing the shared key's
        /// overwrite, found already stale — some other write landed in the
        /// gap. Nothing was written (the stale decision is abandoned whole,
        /// not partially acted on); the caller must re-fetch the now-actual
        /// remote and re-resolve against it, in the same cycle — the same
        /// resolve-and-verify shape the architecture already applies
        /// *after* a write (the first-publish race), applied *before* this
        /// one instead, since a post-write verify here could never tell
        /// "we landed cleanly" apart from "we silently clobbered a
        /// competitor" — both read back as our own just-written head.
        Stale,
        /// A write (publish, conflict resolution) or an adopt happened; the
        /// carried head is what the caller believes is now live, to confirm
        /// with a follow-up `HeadObject`.
        Acted(MetaHead),
    }

    /// The outcome of a §3.5 eviction read-back re-hash.
    enum Readback {
        /// Remote bytes blake3-match the journal head — safe to evict.
        Confirmed,
        /// The remote object could not be read (deleted / unreachable) — the
        /// "never evict unverified bytes" invariant keeps the local copy.
        Unverifiable,
        /// Remote bytes exist but hash wrong — route to `corrupt_remote`.
        Mismatch,
    }

    enum ProxyExposureCheck {
        Fresh,
        ConfirmedStale,
        UnverifiedIo,
    }

    /// The live engine handle populated by `configure`: the redb state
    /// store, the hand-rolled S3 client, the resolved sync root/bucket, the
    /// lazily-probed backend profile, and the §2.5 notification counter the
    /// chokepoint tests observe.
    pub struct Configured {
        /// Live policy settings (`preview_budget_gb`, `preview_prefetch_months`,
        /// `cache_size_gb`, `enabled`, `low_memory_mode`), updated in place on
        /// `SyncManager::configure` only when the remote binding (`endpoint`,
        /// `region`, `bucket`, `creds`) and local paths are unchanged.
        settings: std::sync::RwLock<SyncSettings>,
        sync_root: PathBuf,
        bucket: String,
        db: Arc<SyncDb>,
        s3: Arc<S3Client>,
        backend: std::sync::Mutex<Option<BackendProfile>>,
        force_reprobe_backend: std::sync::atomic::AtomicBool,
        notify_count: AtomicUsize,
        /// §2.9 meta kinds with a local edit not yet uploaded this cycle.
        /// The save-site intake ([`Configured::note_local_meta`]) inserts;
        /// the cycle's meta upload drains. Empty ⇒ no meta upload work.
        meta_dirty: std::sync::Mutex<std::collections::HashSet<MetaKind>>,
        /// §2.9 device-local path of each meta document (where the save site
        /// wrote it). Learned from [`Configured::note_local_meta`]; the apply
        /// loop derives the same location independently via
        /// [`Configured::meta_local_path`] so a device that never saved
        /// locally (no entry here) still knows where to materialize a
        /// converged document.
        meta_local_paths: std::sync::Mutex<std::collections::HashMap<MetaKind, PathBuf>>,
        /// §2.9 last-known head (version vector, content hash, `(ts,
        /// device)`) of each meta document this process has produced or
        /// adopted — the "local" side [`meta::decide_meta`] compares the
        /// next remote head against. Absent ⇒ this device has never
        /// published or adopted that kind (an empty-vv default is used,
        /// which always loses to any remote vv, i.e. a fresh `AdoptRemote`).
        meta_heads: std::sync::Mutex<std::collections::HashMap<MetaKind, MetaHead>>,
        /// §2.9 relativized bytes of the most recent local edit per kind,
        /// staged by [`Configured::note_local_meta`] and consumed by the next
        /// upload (or dropped if a dominating/concurrent remote arrives
        /// first). Only ever holds an entry while the matching kind is in
        /// [`Configured::meta_dirty`].
        meta_pending: std::sync::Mutex<std::collections::HashMap<MetaKind, Vec<u8>>>,
        /// §3.5 stub thumbs the last `run_cycle` fetched into the durable
        /// store, as absolute image paths; drained by
        /// [`Configured::take_seeded_thumb_paths`] so the outer `run_once`
        /// can link them into the webview cache and emit
        /// `thumbnail-generated` while the user is looking at the grid.
        seeded_thumbs: std::sync::Mutex<Vec<PathBuf>>,
        /// Active reader leases held by live [`ProxyHandle`]s, synchronized
        /// under one mutex with both [`Configured::enforce_preview_budget`] and
        /// [`pump_stub_previews_budgeted_with_leases`] file unlinks.
        preview_leases: PreviewLeaseSet,
        /// Seeded `$APPCACHE/thumbnails/<hash>_medium.jpg` aliases keyed by
        /// cache `alias_path` -> `(current_owner_cid, image_path)` so each
        /// cache path has one current owner, unlinked and reported to the
        /// webview when [`Configured::enforce_preview_budget`] evicts that
        /// owner's durable `_medium.jpg`.
        seeded_medium_aliases:
            std::sync::Mutex<std::collections::HashMap<PathBuf, (ContentId, PathBuf)>>,
        /// Cached resident byte total of `previews/*.pxy.dng`,
        /// `previews/*_medium.jpg`, and `thumbs/*_medium.jpg`, updated as files
        /// change so interactive cache misses check `preview_budget_gb` in
        /// `O(1)` without rescanning directories or reading saved alias files.
        preview_usage_bytes: std::sync::Mutex<Option<u64>>,
        /// Shared process [`MemoryBudget`] slot from [`super::SyncManager`].
        memory_budget: Arc<std::sync::Mutex<Option<Arc<crate::app::memory_budget::MemoryBudget>>>>,
    }

    /// Typed outcome for [`Configured::open`] so [`super::SyncManager`] can
    /// distinguish redb lock contention (`AlreadyLocked`) from other open
    /// errors without matching error strings.
    pub enum OpenError {
        AlreadyLocked(SyncError),
        Other(SyncError),
    }

    impl OpenError {
        pub fn into_sync_error(self) -> SyncError {
            match self {
                Self::AlreadyLocked(e) | Self::Other(e) => e,
            }
        }
    }

    impl From<SyncError> for OpenError {
        fn from(e: SyncError) -> Self {
            Self::Other(e)
        }
    }

    impl Configured {
        /// Opens the redb state store under `state_dir`, optionally persists
        /// the credentials to the file-backed store (`persist_creds = true` on
        /// initial `configure`, `false` on foreground reacquire), and builds
        /// the S3 client. Opens `state.redb` before touching `credentials.json`
        /// so a lock-busy failure never rewrites credentials on disk.
        /// No network: a bad endpoint surfaces at the first `run_cycle`.
        pub fn open(
            settings: SyncSettings,
            creds: Credentials,
            sync_root: PathBuf,
            state_dir: PathBuf,
            persist_creds: bool,
        ) -> Result<Self, OpenError> {
            std::fs::create_dir_all(&state_dir).map_err(se)?;

            let map_state_err = |e: StateError| match e {
                e @ StateError::AlreadyLocked { .. } => OpenError::AlreadyLocked(se(e)),
                e => OpenError::Other(se(e)),
            };

            let redb_path = state_dir.join("state.redb");
            // Fresh databases need a device id minted; an existing one keeps
            // its stored identity. Try without first, then mint on demand.
            let db = match SyncDb::open(&redb_path, None) {
                Ok(db) => db,
                Err(StateError::DeviceIdRequired) => {
                    let id = DeviceId::new(uuid::Uuid::new_v4().to_string())
                        .map_err(|e| SyncError::msg(format!("mint device id: {e}")))?;
                    SyncDb::open(&redb_path, Some(id)).map_err(map_state_err)?
                }
                Err(e) => return Err(map_state_err(e)),
            };

            // Credentials live only in the file-backed store (§3.6), never
            // in settings.json / the webview. Written only after `SyncDb::open`
            // succeeds and skipped on foreground reacquire so contended retries
            // never churn `credentials.json`.
            if persist_creds && creds.is_complete() {
                let store = crate::sync::credentials::FileCredentialStore::new(&state_dir);
                crate::sync::credentials::CredentialStore::store(&store, &creds).map_err(se)?;
            }

            // Timeouts are all `None` here (no reqwest network bound).
            // `exit_flush` time-boxes shutdown by wrapping `flush_uploads` in
            // `tokio::time::timeout`, so shutdown is safe; but `run_cycle` /
            // `run_once` and the backend probe have no outer bound. This is
            // unreachable in P1 — the manager is installed-but-unconfigured in
            // setup(), there is no supervisor, and the tests drive cycles
            // under their own harness bounds — so it is not a live defect for
            // this unit. It becomes relevant at the P2 command layer, where a
            // `sync_run_once` command against an unreachable endpoint could
            // hang indefinitely; close it there with a sensible default
            // `request_timeout` (and/or an outer bound on `run_once`) rather
            // than leaving the per-call network unbounded (P1-U7 round-3
            // minor).
            let s3 = S3Client::new(S3Config {
                endpoint: settings.endpoint.clone(),
                region: settings.region.clone(),
                access_key_id: creds.access_key.clone(),
                secret_access_key: creds.secret_key.clone(),
                connect_timeout: None,
                read_timeout: None,
                request_timeout: None,
            })
            .map_err(se)?;

            // Reseed the in-memory meta-head cache from redb (§2.9): the
            // durable half of each kind's "last head this device authored or
            // adopted", mirroring exactly how the §3.5 stub-set mirror is
            // reseeded a few lines above in `SyncManager::configure`. Without
            // this, a device that restarts right after losing a §2.9
            // first-publisher race (its in-memory vv is otherwise gone)
            // would adopt a concurrent peer's version unconditionally on its
            // next appearance — silently discarding its own edit with no
            // conflict record — instead of correctly detecting the
            // concurrency and resolving it.
            let mut meta_heads = std::collections::HashMap::new();
            for kind in [MetaKind::Albums, MetaKind::Presets] {
                if let Some(head) = db.synced_meta_head(kind.meta_key()).map_err(se)? {
                    meta_heads.insert(kind, head);
                }
            }

            // Reseed the pending-publish lane from redb (§2.9): a local edit
            // admitted by `note_local_meta` durably stages its relativized
            // bytes (`pending_meta_bytes`) in the same call that bumps the
            // head above, and only clears them once a cycle confirms
            // delivery. Without this, a device that restarts between
            // admitting an edit and that confirmation would reseed
            // `meta_heads` already-bumped (so `decide_meta` sees its own
            // state as dominant) but `meta_dirty` empty — and silently never
            // republish, since nothing here marks the edit as still owed.
            // See `SyncDb::pending_meta_bytes`'s doc for the full failure
            // mode this closes.
            let mut meta_dirty = std::collections::HashSet::new();
            let mut meta_pending = std::collections::HashMap::new();
            for kind in [MetaKind::Albums, MetaKind::Presets] {
                if let Some(bytes) = db.pending_meta_bytes(kind.meta_key()).map_err(se)? {
                    meta_dirty.insert(kind);
                    meta_pending.insert(kind, bytes);
                }
            }

            Ok(Configured {
                bucket: settings.bucket.clone(),
                settings: std::sync::RwLock::new(settings),
                sync_root,
                db: Arc::new(db),
                s3: Arc::new(s3),
                backend: std::sync::Mutex::new(None),
                force_reprobe_backend: std::sync::atomic::AtomicBool::new(false),
                notify_count: AtomicUsize::new(0),
                meta_dirty: std::sync::Mutex::new(meta_dirty),
                meta_local_paths: std::sync::Mutex::new(std::collections::HashMap::new()),
                meta_heads: std::sync::Mutex::new(meta_heads),
                meta_pending: std::sync::Mutex::new(meta_pending),
                seeded_thumbs: std::sync::Mutex::new(Vec::new()),
                preview_leases: PreviewLeaseSet::new(),
                seeded_medium_aliases: std::sync::Mutex::new(std::collections::HashMap::new()),
                preview_usage_bytes: std::sync::Mutex::new(None),
                memory_budget: Arc::new(std::sync::Mutex::new(None)),
            })
        }

        pub fn attach_memory_budget_slot(
            &mut self,
            slot: Arc<std::sync::Mutex<Option<Arc<crate::app::memory_budget::MemoryBudget>>>>,
        ) {
            self.memory_budget = slot;
        }

        /// Runs initial preview-store usage measurement and full orphaned
        /// medium-alias reconciliation on a background thread holding only a
        /// `Weak<Configured>` so neither engine open nor interactive cache
        /// misses block on alias scans, and `release_for_background` never
        /// waits on this thread to drop `state.redb`.
        pub fn spawn_background_preview_reconcile(this: &Arc<Self>) {
            let thumbs_dir = this.thumb_store_dir();
            let previews_dir = this.preview_store_dir();
            let weak = Arc::downgrade(this);
            std::thread::spawn(move || {
                let measured = preview_store_usage_bytes(&previews_dir, &thumbs_dir).ok();
                let _ = rrcloud_core::transfer::prune_orphaned_medium_aliases(
                    &thumbs_dir,
                    &previews_dir,
                );
                if let Some(cfg) = weak.upgrade() {
                    if let Some(bytes) = measured {
                        cfg.seed_preview_usage_if_unset(bytes);
                    }
                    cfg.enforce_preview_budget(None);
                    cfg.flush_evicted_medium_alias_events(None);
                }
            });
        }

        fn seed_preview_usage_if_unset(&self, measured: u64) {
            let mut slot = self
                .preview_usage_bytes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if slot.is_none() {
                *slot = Some(measured);
            }
        }

        pub fn note_preview_bytes_delta(&self, added: u64, removed: u64) {
            if added == 0 && removed == 0 {
                return;
            }
            let mut slot = self
                .preview_usage_bytes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(ref mut used) = *slot {
                *used = used.saturating_add(added).saturating_sub(removed);
            }
        }

        fn cached_or_measure_preview_usage(
            &self,
            previews_dir: &Path,
            thumbs_dir: &Path,
        ) -> Option<u64> {
            {
                let slot = self
                    .preview_usage_bytes
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(used) = *slot {
                    return Some(used);
                }
            }
            let measured = preview_store_usage_bytes(previews_dir, thumbs_dir).ok()?;
            self.seed_preview_usage_if_unset(measured);
            Some(
                self.preview_usage_bytes
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .unwrap_or(measured),
            )
        }

        fn acquire_preview_lease(
            &self,
            content_id: &ContentId,
        ) -> Arc<rrcloud_core::transfer::PreviewLeaseGuard> {
            self.preview_leases.acquire(content_id)
        }

        pub fn notify_count(&self) -> usize {
            self.notify_count.load(Ordering::SeqCst)
        }

        /// The §2.5 local-change intake for a just-written sidecar: maps the
        /// path to a relkey relative to the sync root and records the change
        /// (the churn gate lives in [`notify_local_change`]). Bumps the
        /// notification counter only when a semantic change was recorded.
        pub fn note_local_sidecar(&self, sidecar_path: &Path, origin: WriteOrigin) {
            // `origin` is reserved for §2.6 per-field provenance; the P1
            // intake keys purely on the semantic hash.
            let _ = origin;
            let bytes = match std::fs::read(sidecar_path) {
                Ok(b) => b,
                Err(e) => {
                    log::warn!("sync intake: read {}: {e}", sidecar_path.display());
                    return;
                }
            };
            let rk = match relkey(sidecar_path, &self.sync_root) {
                Ok(r) => r,
                Err(e) => {
                    log::warn!("sync intake: relkey {}: {e}", sidecar_path.display());
                    return;
                }
            };
            let scan = LocalScan {
                size: bytes.len() as u64,
                mtime_unix_ns: mtime_unix_ns(sidecar_path),
                bytes: &bytes,
            };
            match notify_local_change(&self.db, &rk, Kind::Sidecar, &scan) {
                Ok(ChangeOutcome::Unchanged) => {}
                Ok(_) => {
                    self.notify_count.fetch_add(1, Ordering::SeqCst);
                }
                Err(e) => log::warn!("sync intake: {}: {e}", sidecar_path.display()),
            }
        }

        /// §2.5 intake for a new original, keyed by its own relkey.
        pub fn note_new_original(&self, path: &Path) {
            let bytes = match std::fs::read(path) {
                Ok(b) => b,
                Err(e) => {
                    log::warn!("sync intake (original): read {}: {e}", path.display());
                    return;
                }
            };
            let rk = match relkey(path, &self.sync_root) {
                Ok(r) => r,
                Err(e) => {
                    log::warn!("sync intake (original): relkey {}: {e}", path.display());
                    return;
                }
            };
            let scan = LocalScan {
                size: bytes.len() as u64,
                mtime_unix_ns: mtime_unix_ns(path),
                bytes: &bytes,
            };
            if let Err(e) = notify_local_change(&self.db, &rk, Kind::Original, &scan) {
                log::warn!("sync intake (original): {}: {e}", path.display());
            }
        }

        /// §2.9 save-site intake for a just-written meta document. Reads the
        /// local bytes, records the device-local path, relativizes in-root
        /// image / LUT paths to `rr://` (dropping out-of-root entries from
        /// the copy the engine will advertise), and records the kind as a
        /// dirty whole-document version for the next cycle — reusing the
        /// §2.6 version mint exactly as a sidecar edit does. Best-effort:
        /// an unreadable or unmappable document is logged, never propagated.
        pub fn note_local_meta(&self, kind: MetaKind, local_path: &Path) {
            if let Ok(mut paths) = self.meta_local_paths.lock() {
                paths.insert(kind, local_path.to_path_buf());
            }
            let bytes = match std::fs::read(local_path) {
                Ok(b) => b,
                Err(e) => {
                    log::warn!("sync intake (meta): read {}: {e}", local_path.display());
                    return;
                }
            };
            let relativized = match meta::relativize(kind, &bytes, &self.sync_root) {
                Ok(r) => r,
                Err(e) => {
                    log::warn!(
                        "sync intake (meta): relativize {}: {e}",
                        local_path.display()
                    );
                    return;
                }
            };
            let blake3 = Blake3Hex::from_bytes(&relativized);
            let device = self.db.device_id().clone();
            let ts = now_unix();
            let mut heads = match self.meta_heads.lock() {
                Ok(h) => h,
                Err(e) => {
                    log::warn!("sync intake (meta): heads lock poisoned: {e}");
                    return;
                }
            };
            // One admitted local edit = one version bump (§2.6), the same
            // rule `VersionVector::bump` encodes for every other kind —
            // reused verbatim, never reimplemented.
            let mut vv = heads.get(&kind).map(|h| h.vv.clone()).unwrap_or_default();
            vv.bump(&device);
            let new_head = MetaHead {
                vv,
                blake3,
                ts,
                device,
            };
            heads.insert(kind, new_head.clone());
            drop(heads);
            // Persisted immediately, not only once a cycle later confirms
            // delivery (§2.9): a crash between this save-site intake and the
            // next cycle must not lose the version bump itself. The
            // relativized pending bytes are persisted atomically alongside
            // it (`set_meta_head_and_pending_bytes`, ONE commit) — not
            // reconstructed from the head alone, and not as two separate
            // commits — because the head by itself cannot later be told
            // apart from "this version already reached the bucket" (see
            // `SyncDb::pending_meta_bytes`'s doc): a crash between two
            // separate commits would persist the bumped head without its
            // bytes, which a restart before the next cycle confirms
            // delivery would reseed `meta_heads` already-bumped (dominant)
            // and `meta_dirty` false (no staged bytes), never republishing —
            // silently and permanently losing the edit from every other
            // device's point of view. One atomic commit makes that
            // intermediate state unreachable.
            if let Err(e) =
                self.db
                    .set_meta_head_and_pending_bytes(kind.meta_key(), &new_head, &relativized)
            {
                log::warn!("sync intake (meta): persist head + pending bytes: {e}");
            }
            if let Ok(mut pending) = self.meta_pending.lock() {
                pending.insert(kind, relativized);
            }
            if let Ok(mut dirty) = self.meta_dirty.lock() {
                dirty.insert(kind);
            }
        }

        /// The device-local path of meta document `kind`:
        /// `<app_data_dir>/<stem>/<stem>.json`, where `app_data_dir` is the
        /// parent of the redb state dir (§3.3) — exactly where
        /// `file_management::get_albums_path` / `get_presets_path` write. The
        /// §2.9 apply loop writes a converged document back here even on a
        /// device that never saved locally (it has no `note_local_meta`
        /// record), so the location must be derivable, not only remembered.
        fn meta_local_path(&self, kind: MetaKind) -> PathBuf {
            let (dir, file) = match kind {
                MetaKind::Albums => ("albums", "albums.json"),
                MetaKind::Presets => ("presets", "presets.json"),
            };
            // `db.path()` is `<app_data_dir>/rrcloud/state.redb` (§3.3): one
            // `parent()` reaches the `rrcloud` state dir (where
            // `preview_store_dir`/the thumbs store live alongside it), a
            // second reaches `app_data_dir` itself — the same directory
            // `file_management::get_albums_path`/`get_presets_path` resolve
            // via `app_handle.path().app_data_dir()` and join `albums/` /
            // `presets/` onto.
            let app_data_dir = self
                .db
                .path()
                .parent()
                .and_then(Path::parent)
                .map(Path::to_path_buf)
                .unwrap_or_else(|| self.sync_root.clone());
            app_data_dir.join(dir).join(file)
        }

        /// The path to use for `kind`'s device-local file right now: the
        /// exact path the save site handed [`Configured::note_local_meta`]
        /// when this device has saved that kind itself (so a
        /// caller-supplied non-standard location is honored, not silently
        /// redirected), else the derived [`Configured::meta_local_path`] for
        /// a device that has only ever adopted the kind from a peer.
        fn resolved_meta_local_path(&self, kind: MetaKind) -> PathBuf {
            self.meta_local_paths
                .lock()
                .ok()
                .and_then(|m| m.get(&kind).cloned())
                .unwrap_or_else(|| self.meta_local_path(kind))
        }

        /// The empty-vv head a kind this device has never published or
        /// adopted compares as (§2.9): always `Less` than any remote head
        /// that carries a real version, so a never-touched kind's first
        /// cycle is a plain [`MetaDecision`]... AdoptRemote — exactly "this
        /// device learns the document for the first time". `ts`/`device`
        /// are never read off this value (they matter only in the
        /// concurrent case, unreachable from an empty vv).
        fn default_meta_head(&self) -> MetaHead {
            MetaHead {
                vv: VersionVector::new(),
                blake3: Blake3Hex::from_bytes(b""),
                ts: 0,
                device: self.db.device_id().clone(),
            }
        }

        /// Encodes a [`MetaHead`] as the `x-amz-meta-rr-*` headers carried
        /// alongside the meta document's bytes (§2.9 wire representation):
        /// the document body stays exactly the relativized JSON the test
        /// suite parses directly, so the version-vector/identity facts ride
        /// as S3 user metadata instead of a sibling object.
        fn meta_head_to_metadata(
            head: &MetaHead,
        ) -> Result<std::collections::BTreeMap<String, String>, SyncError> {
            let mut m = std::collections::BTreeMap::new();
            m.insert(
                "rr-vv".to_string(),
                serde_json::to_string(&head.vv).map_err(se)?,
            );
            m.insert("rr-blake3".to_string(), head.blake3.as_str().to_string());
            m.insert("rr-ts".to_string(), head.ts.to_string());
            m.insert("rr-device".to_string(), head.device.to_string());
            Ok(m)
        }

        /// The reverse of [`Configured::meta_head_to_metadata`]. A missing or
        /// unparsable field is a hard error (the object is one this engine
        /// itself wrote; a malformed head indicates real corruption, not a
        /// foreign writer to tolerate).
        fn metadata_to_meta_head(
            meta: &std::collections::BTreeMap<String, String>,
        ) -> Result<MetaHead, SyncError> {
            let missing = |field: &str| se(format!("meta head missing {field}"));
            let vv_json = meta.get("rr-vv").ok_or_else(|| missing("rr-vv"))?;
            let vv: VersionVector = serde_json::from_str(vv_json).map_err(se)?;
            let blake3 = Blake3Hex::parse(
                meta.get("rr-blake3")
                    .ok_or_else(|| missing("rr-blake3"))?
                    .clone(),
            )
            .map_err(se)?;
            let ts: i64 = meta
                .get("rr-ts")
                .ok_or_else(|| missing("rr-ts"))?
                .parse()
                .map_err(|e| se(format!("meta head rr-ts: {e}")))?;
            let device = DeviceId::new(
                meta.get("rr-device")
                    .ok_or_else(|| missing("rr-device"))?
                    .clone(),
            )
            .map_err(se)?;
            Ok(MetaHead {
                vv,
                blake3,
                ts,
                device,
            })
        }

        pub fn current_settings(&self) -> SyncSettings {
            self.settings
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        }

        pub fn s3_client(&self) -> Arc<S3Client> {
            Arc::clone(&self.s3)
        }

        pub fn matches_live_binding(
            &self,
            settings: &SyncSettings,
            creds: &Credentials,
            sync_root: &Path,
            state_dir: &Path,
        ) -> bool {
            let cur_cfg = self.s3.config();
            self.sync_root == sync_root
                && self.bucket == settings.bucket
                && self.db.path() == state_dir.join("state.redb")
                && cur_cfg.endpoint == settings.endpoint
                && cur_cfg.region == settings.region
                && cur_cfg.access_key_id == creds.access_key
                && cur_cfg.secret_access_key == creds.secret_key
        }

        pub fn remote_changed(&self, settings: &SyncSettings) -> bool {
            let cur_cfg = self.s3.config();
            self.bucket != settings.bucket
                || cur_cfg.endpoint != settings.endpoint
                || cur_cfg.region != settings.region
        }

        pub fn mark_backend_reprobe_needed(&self) {
            self.force_reprobe_backend.store(true, Ordering::SeqCst);
        }

        pub fn update_policy_settings_in_place(&self, settings: SyncSettings) {
            *self.settings.write().unwrap_or_else(|e| e.into_inner()) = settings;
        }

        /// The remote head of `kind`, or `None` when nothing has been
        /// published yet (§2.9). A cheap `HeadObject` — no document bytes
        /// move unless the comparison actually needs them.
        async fn fetch_remote_meta_head(
            &self,
            kind: MetaKind,
        ) -> Result<Option<MetaHead>, SyncError> {
            let s3 = self.s3_client();
            match s3.head_object(&self.bucket, kind.meta_key()).await {
                Ok(head) => Ok(Some(Self::metadata_to_meta_head(&head.metadata)?)),
                Err(e) if e.is_no_such_key() => Ok(None),
                Err(e) => Err(se(e)),
            }
        }

        /// Downloads the current remote document bytes for `kind` (the
        /// relativized form, as uploaded — not yet localized).
        async fn fetch_remote_meta_bytes(&self, kind: MetaKind) -> Result<Vec<u8>, SyncError> {
            let s3 = self.s3_client();
            let out = s3
                .get_object(&self.bucket, kind.meta_key(), None)
                .await
                .map_err(se)?;
            Ok(out.body.collect().await.map_err(se)?.to_vec())
        }

        /// Publishes `bytes` (already relativized) as `kind`'s live meta
        /// document, carrying `head` as the `x-amz-meta-rr-*` metadata.
        async fn put_meta_document(
            &self,
            kind: MetaKind,
            bytes: Vec<u8>,
            head: &MetaHead,
        ) -> Result<(), SyncError> {
            let opts = PutObjectOptions {
                content_type: Some("application/json".to_string()),
                metadata: Self::meta_head_to_metadata(head)?,
                ..PutObjectOptions::default()
            };
            // `.into()` infers the S3 client's `bytes::Bytes` body type from
            // `put_object`'s signature without this crate naming that type
            // (not a direct dependency here — the same inference trick
            // `Default::default()` uses elsewhere in this file).
            let s3 = self.s3_client();
            s3.put_object(&self.bucket, kind.meta_key(), bytes.into(), &opts)
                .await
                .map_err(se)?;
            Ok(())
        }

        /// [`Self::put_meta_document`], guarded by a fresh `HeadObject`
        /// recheck against `expected_remote` immediately before committing
        /// the write.
        ///
        /// `new_head`/`bytes` were decided from a `HeadObject`+`GET` pair
        /// read earlier (`expected_remote`) and can go stale while that
        /// decision is acted on (relativizing, localizing, writing the
        /// local file, materializing the conflict loser) — this key is
        /// shared across every device, unlike every other key this engine
        /// writes, so a competitor's publish landing in that gap is
        /// reachable. Unlike the first-publish race (an accepted, documented
        /// exception — no prior content exists there for a blind overwrite
        /// to destroy), overwriting a key that already holds someone else's
        /// un-accounted-for edit would silently destroy it: the usual
        /// after-the-write resolve-and-verify ([`Configured::sync_one_meta_document`])
        /// cannot tell "we landed cleanly" apart from "we just clobbered a
        /// competitor" — both read back as exactly the head we ourselves
        /// just wrote. Checking immediately before the write instead
        /// *narrows* that blind spot rather than closing it outright:
        /// Garage has no compare-and-swap primitive (§2.9), so two guards
        /// can still both observe the same stale remote in the same instant
        /// and one write can still silently clobber the other at the
        /// storage layer. A mismatch caught here means the decision is
        /// already void, so nothing is written at all and
        /// [`MetaActOutcome::Stale`] tells the caller to re-fetch and
        /// re-resolve — but the real guarantee against permanent data loss
        /// is further out: `synced_meta_head` is persisted on every
        /// successful write, and every cycle re-diffs the device's own last
        /// head against live remote regardless of dirty state, so a
        /// clobbered side self-heals into a detected `Conflict` on its very
        /// next poll rather than staying silently lost.
        async fn put_meta_document_guarded(
            &self,
            kind: MetaKind,
            bytes: Vec<u8>,
            new_head: &MetaHead,
            expected_remote: &MetaHead,
        ) -> Result<MetaActOutcome, SyncError> {
            let fresh = self.fetch_remote_meta_head(kind).await?;
            if fresh.as_ref() != Some(expected_remote) {
                return Ok(MetaActOutcome::Stale);
            }
            self.put_meta_document(kind, bytes, new_head).await?;
            Ok(MetaActOutcome::Acted(new_head.clone()))
        }

        /// The "first publisher" PUT for `kind`: like [`Self::put_meta_document`]
        /// but with `fail_if_exists` (`If-None-Match: *`), so a second device
        /// racing the same empty key cannot silently last-write-wins over us
        /// with zero conflict record (§2.9). Unlike every other object this
        /// engine writes, `kind.meta_key()` is a single key **shared across
        /// every device**, with no per-device namespacing to make an
        /// unconditional PUT safe (contrast the per-device journal segment
        /// keys, where no two devices ever address the same key).
        ///
        /// Returns `Ok(true)` when this PUT created the object (we were
        /// first); `Ok(false)` on `412 PreconditionFailed` — a concurrent
        /// publisher's object is now live and the caller must resolve against
        /// it (via [`Self::resolve_with_remote`]) instead of assuming its own
        /// write landed.
        async fn put_meta_document_if_absent(
            &self,
            kind: MetaKind,
            bytes: Vec<u8>,
            head: &MetaHead,
        ) -> Result<bool, SyncError> {
            let opts = PutObjectOptions {
                content_type: Some("application/json".to_string()),
                metadata: Self::meta_head_to_metadata(head)?,
                fail_if_exists: true,
                ..PutObjectOptions::default()
            };
            let s3 = self.s3_client();
            match s3
                .put_object(&self.bucket, kind.meta_key(), bytes.into(), &opts)
                .await
            {
                Ok(_) => Ok(true),
                Err(e) if e.is_precondition_failed() => Ok(false),
                Err(e) => Err(se(e)),
            }
        }

        /// Materializes the deterministic §2.6 conflict loser for `kind`:
        /// canonicalizes `loser_relativized` ([`meta::canonical`]) and PUTs
        /// it at [`MetaKind::conflict_key`]. Idempotent — every device that
        /// resolves the same conflict computes and uploads the same bytes at
        /// the same key, so a redundant PUT from a second device is a no-op
        /// overwrite with identical content.
        async fn put_meta_conflict_loser(
            &self,
            kind: MetaKind,
            loser_relativized: &[u8],
        ) -> Result<(), SyncError> {
            let canonical_loser = meta::canonical(loser_relativized).map_err(se)?;
            let key = kind.conflict_key(&canonical_loser);
            let s3 = self.s3_client();
            s3.put_object(
                &self.bucket,
                &key,
                canonical_loser.into(),
                &PutObjectOptions {
                    content_type: Some("application/json".to_string()),
                    ..PutObjectOptions::default()
                },
            )
            .await
            .map_err(se)?;
            Ok(())
        }

        /// Writes `bytes` to this kind's device-local file (§2.9 apply):
        /// atomic temp-file + rename, parent directory created on demand.
        fn write_local_meta(&self, kind: MetaKind, bytes: &[u8]) -> Result<(), SyncError> {
            let path = self.resolved_meta_local_path(kind);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(se)?;
            }
            write_atomic(&path, bytes)
        }

        /// Merges this device's own out-of-root membership (§2.9: dropped
        /// from the uploaded copy, "kept locally") into `localized` before it
        /// overwrites the local file ([`meta::merge_out_of_root`]). Must run
        /// on every site that replaces the local file with an adopted/won
        /// remote document (`AdoptRemote`, and the remote-wins half of
        /// `Conflict`) — otherwise a later apply round-trips away membership
        /// the shared document was never able to carry in the first place. A
        /// device with no prior local copy (`old` read fails) has nothing to
        /// merge, by construction.
        fn merge_local_out_of_root(
            &self,
            kind: MetaKind,
            localized: &[u8],
        ) -> Result<Vec<u8>, SyncError> {
            let old = std::fs::read(self.resolved_meta_local_path(kind)).ok();
            meta::merge_out_of_root(kind, old.as_deref(), localized, &self.sync_root).map_err(se)
        }

        /// The §2.9 meta lane of one cycle: for each [`MetaKind`], compare
        /// this device's head (a fresh local edit staged by
        /// [`Configured::note_local_meta`], or the last head this process
        /// produced/adopted) against the remote head and act on the §2.6
        /// unified decision ([`meta::decide_meta`], which in turn reuses
        /// [`rrcloud_core::clock::compare`] / `pick_winner` — never a
        /// bespoke rule):
        ///
        /// - No remote yet: publish our pending edit, if any.
        /// - `AdoptRemote`: download, `localize` onto this device's sync
        ///   root, atomically replace the local file, adopt the remote head.
        /// - `KeepLocal`: publish our pending edit (it already dominates).
        /// - `Converged`: nothing to do.
        /// - `Conflict`: the loser's relativized bytes are canonicalized and
        ///   preserved at [`MetaKind::conflict_key`]; the winner's bytes
        ///   become (or stay) the live document; the stored head's vv
        ///   becomes the elementwise max of both sides, so the same pair can
        ///   never reopen the conflict (§2.9).
        ///
        /// Runs every cycle regardless of local dirty state — a device that
        /// never touched albums/presets still needs to *adopt* a peer's
        /// published document, so the lane cannot gate on local work alone.
        async fn sync_meta_documents(&self, cfg: &TransferConfig) -> Result<(), SyncError> {
            let _ = cfg; // the meta lane talks to S3 directly, not the transfer queue
            for kind in [MetaKind::Albums, MetaKind::Presets] {
                self.sync_one_meta_document(kind).await?;
            }
            Ok(())
        }

        /// Bound on [`Configured::sync_one_meta_document`]'s resolve-and-verify
        /// retry loop. The shared meta key (unlike every per-device key this
        /// engine otherwise writes) can race across devices, and the backend
        /// is not depended on for a conditional-PUT guarantee (architecture:
        /// "no reliance on conditional PUT" — verified empirically: Garage
        /// v2.2.0 answers 2xx to a PUT with `If-None-Match: *` regardless of
        /// whether the key already has an object). So convergence is driven
        /// by local retry against the *actually observed* remote instead: a
        /// competitor's write landing in our gap is caught by the
        /// post-action verify and re-resolved against, in the same cycle.
        /// Each round is two small requests (a HEAD plus a PUT); a handful is
        /// far more than two real devices racing a single key ever need —
        /// this is a hard backstop against a pathological loop, not a tuned
        /// budget.
        const MAX_META_RESOLVE_ATTEMPTS: u32 = 8;

        async fn sync_one_meta_document(&self, kind: MetaKind) -> Result<(), SyncError> {
            let dirty = self
                .meta_dirty
                .lock()
                .map(|s| s.contains(&kind))
                .unwrap_or(false);
            let local = if dirty {
                self.meta_heads
                    .lock()
                    .ok()
                    .and_then(|h| h.get(&kind).cloned())
                    .ok_or_else(|| se("meta: dirty kind has no staged head"))?
            } else {
                self.meta_heads
                    .lock()
                    .ok()
                    .and_then(|h| h.get(&kind).cloned())
                    .unwrap_or_else(|| self.default_meta_head())
            };

            let mut remote = self.fetch_remote_meta_head(kind).await?;
            if !dirty && remote.is_none() {
                // No pending edit of our own and nothing published yet:
                // nothing to adopt, nothing to write. No race is reachable
                // on this path (we never write the shared key here), so no
                // retry loop is needed.
                return Ok(());
            }

            for attempt in 0..Self::MAX_META_RESOLVE_ATTEMPTS {
                let outcome = self
                    .act_meta_once(kind, dirty, &local, remote.clone())
                    .await?;
                let intended = match outcome {
                    MetaActOutcome::Noop => {
                        // No remote, no local edit — nothing was written and
                        // nothing to adopt.
                        self.clear_meta_dirty(kind);
                        return Ok(());
                    }
                    MetaActOutcome::Converged(adopted) => {
                        // The live state (whatever it is) already satisfies
                        // our local edit — nothing was written to the shared
                        // key, so there is nothing to verify with a
                        // follow-up `HeadObject`. Still persist the
                        // vv-elementwise-max adoption (§2.6 case 1), exactly
                        // like the `AdoptRemote`/`Conflict` arms below do,
                        // so a LATER genuinely concurrent edit is resolved
                        // against the merged vv rather than a stale one.
                        if let Err(e) = self.db.set_synced_meta_head(kind.meta_key(), &adopted) {
                            log::warn!("sync: meta {kind:?} persist head: {e}");
                        }
                        if let Ok(mut heads) = self.meta_heads.lock() {
                            heads.insert(kind, adopted);
                        }
                        self.clear_meta_dirty(kind);
                        return Ok(());
                    }
                    MetaActOutcome::Stale => {
                        // A pre-write recheck caught a competitor's write
                        // already live before we committed anything —
                        // nothing was written this attempt. Re-fetch (our
                        // `remote` is now known-stale) and re-resolve
                        // against the now-actual remote.
                        remote = self.fetch_remote_meta_head(kind).await?;
                        if attempt + 1 == Self::MAX_META_RESOLVE_ATTEMPTS {
                            log::warn!(
                                "sync: meta {kind:?} did not converge after {} attempts this \
                                 cycle (persistent racing writer?); leaving dirty for the next \
                                 cycle",
                                Self::MAX_META_RESOLVE_ATTEMPTS
                            );
                        }
                        continue;
                    }
                    MetaActOutcome::Acted(intended) => intended,
                };
                let observed = self.fetch_remote_meta_head(kind).await?;
                if observed.as_ref() == Some(&intended) {
                    // Durable half of the cache (§2.9): persisted before
                    // clearing dirty, so a crash immediately after this
                    // point still has the authored/adopted head on disk —
                    // see `synced_meta_head`'s doc for why this matters for
                    // the first-publisher race specifically.
                    if let Err(e) = self.db.set_synced_meta_head(kind.meta_key(), &intended) {
                        log::warn!("sync: meta {kind:?} persist head: {e}");
                    }
                    if let Ok(mut heads) = self.meta_heads.lock() {
                        heads.insert(kind, intended);
                    }
                    self.clear_meta_dirty(kind);
                    return Ok(());
                }
                // A competitor's write landed in our gap (between deciding
                // and verifying, or — for the "nothing published yet"
                // branch — between our HeadObject-miss and our PUT). Loop,
                // re-resolving against what is now actually live, instead of
                // silently treating our own write as delivered.
                remote = observed;
                if attempt + 1 == Self::MAX_META_RESOLVE_ATTEMPTS {
                    log::warn!(
                        "sync: meta {kind:?} did not converge after {} attempts this cycle \
                         (persistent racing writer?); leaving dirty for the next cycle",
                        Self::MAX_META_RESOLVE_ATTEMPTS
                    );
                }
            }
            Ok(())
        }

        /// One resolve-and-act pass of the §2.6/§2.9 unified decision
        /// ([`meta::decide_meta`], which in turn reuses
        /// [`rrcloud_core::clock::compare`] / `pick_winner` — never a
        /// bespoke rule), given `remote_before` (a fresh `HeadObject`
        /// snapshot, `None` meaning nothing is published yet):
        ///
        /// - No remote yet: publish our pending edit, if any (opportunistic
        ///   `fail_if_exists` — see [`Self::put_meta_document_if_absent`]).
        /// - `AdoptRemote`: download, `localize` onto this device's sync
        ///   root, merge back this device's own out-of-root membership
        ///   ([`Self::merge_local_out_of_root`]), atomically replace the
        ///   local file. No write to the shared key.
        /// - `KeepLocal`: publish our pending edit (it already dominates).
        /// - `Converged`: nothing to do.
        /// - `Conflict`: the loser's relativized bytes are canonicalized and
        ///   preserved at [`MetaKind::conflict_key`]; the winner's bytes
        ///   become (or stay) the live document; the stored head's vv
        ///   becomes the elementwise max of both sides, so the same pair can
        ///   never reopen the conflict (§2.9).
        ///
        /// Returns the head this call believes is now live as a *result* of
        /// (or because of) its action, for the caller to verify with a
        /// follow-up `HeadObject` — [`MetaActOutcome::Converged`] and
        /// [`MetaActOutcome::Noop`] are the no-op cases, where there is
        /// nothing to verify (but `Converged` still carries a head to
        /// adopt into the cache).
        async fn act_meta_once(
            &self,
            kind: MetaKind,
            dirty: bool,
            local: &MetaHead,
            remote_before: Option<MetaHead>,
        ) -> Result<MetaActOutcome, SyncError> {
            let Some(remote) = remote_before else {
                if !dirty {
                    return Ok(MetaActOutcome::Noop);
                }
                let bytes = self
                    .meta_pending
                    .lock()
                    .ok()
                    .and_then(|p| p.get(&kind).cloned())
                    .ok_or_else(|| se("meta: dirty kind has no staged bytes"))?;
                // `Ok(false)` means our conditional PUT did NOT land (a
                // competitor published first) — gate the outcome on that
                // directly rather than optimistically claiming `Acted` and
                // relying on the caller's separate post-write re-verify to
                // catch the mismatch on an extra, otherwise-unnecessary round
                // trip.
                return Ok(
                    if self.put_meta_document_if_absent(kind, bytes, local).await? {
                        MetaActOutcome::Acted(local.clone())
                    } else {
                        MetaActOutcome::Stale
                    },
                );
            };

            match meta::decide_meta(local, &remote) {
                MetaDecision::Converged => {
                    // §2.6 case 1 fires on equal content regardless of vv
                    // order — including a *concurrent* vv (two devices
                    // independently producing the same bytes). The doc
                    // comment's "adopt metadata" means the vv itself: merge
                    // to the elementwise max so a LATER, genuinely
                    // divergent edit is compared against the full causal
                    // history, not just whichever side happened to cache
                    // it last (exactly the `r.vv.merge(&entry.vv)` the
                    // sidecar engine's `converge` already does for its own
                    // Converged case).
                    let mut merged_vv = local.vv.clone();
                    merged_vv.merge(&remote.vv);
                    // The (blake3, ts, device) identity to carry forward:
                    // calls the exact same shared [`identity_order_wins_remote`]
                    // rule as the sidecar engine's `converged_identity_is_remote`,
                    // so this can never disagree with a device that instead
                    // saw this exact pair as an actual `Conflict` (the
                    // tiebreak must be the same deterministic rule either
                    // way, and sharing the one `pub fn` in clock.rs — rather
                    // than two independently-maintained copies of this
                    // match — makes that guaranteed instead of merely
                    // currently-true). A dominant side's identity is kept
                    // outright; a concurrent pair (content-equal, so the
                    // identity choice has no observable effect beyond
                    // `ts`/`device` bookkeeping for a future tiebreak)
                    // breaks the tie with the same `pick_winner` a real
                    // conflict would use.
                    let remote_identity_wins = identity_order_wins_remote(
                        compare(&remote.vv, &local.vv),
                        Candidate {
                            ts: remote.ts,
                            device: &remote.device,
                        },
                        Candidate {
                            ts: local.ts,
                            device: &local.device,
                        },
                    );
                    let adopted = if remote_identity_wins {
                        MetaHead {
                            vv: merged_vv,
                            blake3: remote.blake3.clone(),
                            ts: remote.ts,
                            device: remote.device.clone(),
                        }
                    } else {
                        MetaHead {
                            vv: merged_vv,
                            blake3: local.blake3.clone(),
                            ts: local.ts,
                            device: local.device.clone(),
                        }
                    };
                    Ok(MetaActOutcome::Converged(adopted))
                }
                MetaDecision::AdoptRemote => {
                    let remote_bytes = self.fetch_remote_meta_bytes(kind).await?;
                    let localized =
                        meta::localize(kind, &remote_bytes, &self.sync_root).map_err(se)?;
                    let merged = self.merge_local_out_of_root(kind, &localized)?;
                    self.write_local_meta(kind, &merged)?;
                    Ok(MetaActOutcome::Acted(remote))
                }
                MetaDecision::KeepLocal => {
                    if dirty {
                        let bytes = self
                            .meta_pending
                            .lock()
                            .ok()
                            .and_then(|p| p.get(&kind).cloned())
                            .ok_or_else(|| se("meta: dirty kind has no staged bytes"))?;
                        self.put_meta_document_guarded(kind, bytes, local, &remote)
                            .await
                    } else {
                        // Not dirty — our recorded head already dominates the
                        // (unchanged) remote; nothing to do or verify, and
                        // merging would be a no-op (local's vv already ⊇
                        // remote's).
                        Ok(MetaActOutcome::Noop)
                    }
                }
                MetaDecision::Conflict { remote_wins } => {
                    // The relativized bytes on our side: the fresh pending
                    // edit when dirty, else a fresh relativization of
                    // whatever is on disk right now (the general case; the
                    // Garage suite only exercises the dirty path).
                    let local_relativized = if dirty {
                        self.meta_pending
                            .lock()
                            .ok()
                            .and_then(|p| p.get(&kind).cloned())
                            .ok_or_else(|| se("meta: dirty kind has no staged bytes"))?
                    } else {
                        let path = self.resolved_meta_local_path(kind);
                        let on_disk = std::fs::read(&path).map_err(se)?;
                        meta::relativize(kind, &on_disk, &self.sync_root).map_err(se)?
                    };
                    let remote_bytes = self.fetch_remote_meta_bytes(kind).await?;

                    let mut merged_vv = local.vv.clone();
                    merged_vv.merge(&remote.vv);

                    // Both arms below write the SHARED key through the
                    // guarded helper (§2.6/§2.9): a mismatch there means a
                    // competitor's write landed since `remote` was read, so
                    // this resolution is abandoned (`Stale`) rather than
                    // overwriting whatever that competitor just published.
                    //
                    // In BOTH arms the conflict-loser is durably staged
                    // FIRST, unconditionally, before the write that could
                    // destroy its only remaining copy (`write_local_meta`
                    // overwrites this device's only on-disk copy of its own
                    // edit in the `remote_wins` arm; the guarded PUT
                    // overwrites the shared key — the only remaining copy of
                    // the peer's edit — in the other). A crash, or simply a
                    // network/IO failure, between the two can then never
                    // destroy data: either the destructive write never ran
                    // (the loser is already safe, the original is untouched
                    // where it was), or it ran successfully (the losing side
                    // was always going to be superseded, and is already
                    // preserved). Staging unconditionally — not only when
                    // the destructive write goes on to succeed — matches
                    // this codebase's own established pattern for the
                    // identical hazard: `engine.rs::resolve_concurrent`
                    // materializes a sidecar's loser before `adopt_remote`
                    // overwrites the primary file. The loser PUT is a
                    // content-addressed, idempotent fact about THIS
                    // historical pair, so re-staging it on a stale retry (or
                    // redundantly from a second device) is a harmless no-op
                    // overwrite with identical bytes.
                    if remote_wins {
                        self.put_meta_conflict_loser(kind, &local_relativized)
                            .await?;
                        let localized =
                            meta::localize(kind, &remote_bytes, &self.sync_root).map_err(se)?;
                        let merged = self.merge_local_out_of_root(kind, &localized)?;
                        self.write_local_meta(kind, &merged)?;
                        let new_head = MetaHead {
                            vv: merged_vv,
                            blake3: remote.blake3.clone(),
                            ts: remote.ts,
                            device: remote.device.clone(),
                        };
                        // Re-publishes the remote's own (unchanged) bytes —
                        // only the vv advances, to the elementwise max, so
                        // this exact concurrent pair can never reopen the
                        // conflict (§2.6: "the next edit on either device
                        // dominates both branches").
                        self.put_meta_document_guarded(kind, remote_bytes, &new_head, &remote)
                            .await
                    } else {
                        self.put_meta_conflict_loser(kind, &remote_bytes).await?;
                        let new_head = MetaHead {
                            vv: merged_vv,
                            blake3: Blake3Hex::from_bytes(&local_relativized),
                            ts: local.ts,
                            device: local.device.clone(),
                        };
                        self.put_meta_document_guarded(kind, local_relativized, &new_head, &remote)
                            .await
                    }
                }
            }
        }

        fn clear_meta_dirty(&self, kind: MetaKind) {
            if let Ok(mut dirty) = self.meta_dirty.lock() {
                dirty.remove(&kind);
            }
            if let Ok(mut pending) = self.meta_pending.lock() {
                pending.remove(&kind);
            }
            // Clears the durable half too (`SyncDb::pending_meta_bytes`) —
            // the edit is now confirmed delivered (or there was nothing left
            // to deliver), so a restart from here on must NOT reseed this
            // kind as still outstanding.
            if let Err(e) = self.db.clear_pending_meta_bytes(kind.meta_key()) {
                log::warn!("sync: meta {kind:?} clear pending bytes: {e}");
            }
        }

        /// §2.7 soft delete — intent only in this unit. The async remote
        /// tombstone (`engine::delete_item`) rides a later pass; recording
        /// it here synchronously would require network, which the hook must
        /// not perform. Logged so the gap is visible.
        pub fn note_deleted(&self, path: &Path) {
            log::debug!(
                "sync: local delete noted for {} (remote tombstone deferred)",
                path.display()
            );
        }

        /// §2.7 remote move — intent only in this unit (see `note_deleted`).
        pub fn note_moved(&self, from: &Path, to: &Path) {
            log::debug!(
                "sync: local move noted {} -> {} (remote move deferred)",
                from.display(),
                to.display()
            );
        }

        /// The durable smart-preview store directory
        /// (`app_data_dir/rrcloud/previews`, alongside the redb and the
        /// `thumbs` store — §3.5/§4.3). Proxies are content-keyed:
        /// `previews/<content_id>.pxy.dng`.
        fn preview_store_dir(&self) -> PathBuf {
            self.db
                .path()
                .parent()
                .unwrap_or(self.sync_root.as_path())
                .join("previews")
        }

        /// Resolves `(w, h)` for `record` from either the item record itself or
        /// `SyncDb::get_preview_dims(&content_id)` (persisting any reconciled
        /// dimensions back onto the item record). `None` as well when the
        /// item stopped naming `record`'s content before the write-back
        /// ([`fill_preview_facts`]): the caller's lookup is for a version
        /// that is gone.
        fn resolve_record_dims(
            &self,
            rk: &RelKey,
            record: &ItemRecord,
            content_id: &ContentId,
        ) -> Option<(u32, u32)> {
            if let (Some(w), Some(h)) = (record.w, record.h)
                && w > 0
                && h > 0
            {
                return Some((w, h));
            }
            let (w, h) = self.db.get_preview_dims(content_id).ok().flatten()?;
            if w == 0 || h == 0 {
                return None;
            }
            let mut same_content = false;
            match self.db.update_item(rk, record.state, |r| {
                same_content = fill_preview_facts(r, record, content_id, (w, h));
            }) {
                Ok(_) => same_content.then_some((w, h)),
                // Not written (the item left `record.state`, or the store
                // failed). The dimensions are keyed by content, so they still
                // hold for this lookup if the item names the content that
                // was read; a later lookup persists them.
                Err(_) => {
                    let current = self.db.get_item(rk).ok().flatten()?;
                    (!current.deleted
                        && current.content_id == record.content_id
                        && current.blake3 == record.blake3)
                        .then_some((w, h))
                }
            }
        }

        /// §4.4 proxy edit-mode lookup: `Some(ProxyHandle)` when `path` is a
        /// `Stub` original whose content id is known, whose durable
        /// `previews/<content_id>.pxy.dng` is present locally, and which
        /// carries journaled `(w, h)`; otherwise `None`, so the loader falls
        /// through to the §3.5 hydrate path.
        pub fn proxy_handle(&self, path: &Path) -> Option<super::super::hooks::ProxyHandle> {
            let rk = relkey(path, &self.sync_root).ok()?;
            let record = self.db.get_item(&rk).ok().flatten()?;
            if record.deleted
                || !Self::has_placeholder_disk_shape(
                    record.state,
                    record.size,
                    Self::local_file_len(path),
                )
                || record.kind != Kind::Original
            {
                return None;
            }
            let content_id = tracked_content_id(&record)?;
            let (w, h) = self.resolve_record_dims(&rk, &record, &content_id)?;
            let previews = self.preview_store_dir();
            let lease = self.acquire_preview_lease(&content_id);
            let dng_path = stub_preview_path(&previews, &content_id);
            let file = std::fs::File::open(&dng_path).ok()?;
            match rrcloud_core::proxy::read_as_shot_exposure_from_path(&dng_path) {
                Ok(Some(_)) => {}
                Ok(None) => {
                    let (_, reclaimed) =
                        rrcloud_core::transfer::invalidate_cached_stub_preview_reclaimed(
                            &dng_path,
                            Some(&file),
                            true,
                        );
                    if reclaimed > 0 {
                        self.note_preview_bytes_delta(0, reclaimed);
                    }
                    return None;
                }
                Err(_) => return None,
            }
            let _ = rrcloud_core::mtime::set_mtime(&dng_path, std::time::SystemTime::now());
            let orig_long = w.max(h);
            let proxy_long_edge = orig_long.min(rrcloud_core::proxy::PROXY_LONG_EDGE);
            Some(super::super::hooks::ProxyHandle {
                dng_path,
                orig_width: w,
                orig_height: h,
                proxy_long_edge,
                _read_lease: Some(lease),
                _open_file: Some(Arc::new(file)),
            })
        }

        /// §4.3 / §4.4 editor smart-preview lookup with on-demand remote
        /// `.pxy.dng` download. Covers cloud placeholders (`Stub` /
        /// `PendingDown` / `Downloading`) unconditionally and, when
        /// `prefer_for_resident` is true (Low-RAM mode or an oversized RAW
        /// whose full develop would exceed available RAM), also covers
        /// resident `Hydrated`/`Synced` RAW originals — but only while the
        /// file at `path` still holds the tracked content
        /// ([`Self::resident_matches_record`]); otherwise `None`, so the
        /// loader opens the current local file.
        ///
        /// A cache miss costs an S3 GET of up to `MAX_STUB_PREVIEW_BYTES`,
        /// so it is tied to `load`, the editor load asking (PR 68 review):
        /// the fetch waits for one of `EDITOR_PREVIEW_FETCH_PERMITS`
        /// process-wide permits, gives up without a request if the load is
        /// superseded while it waits, and is cancelled in flight
        /// (`fetch_stub_preview_cancellable`) if the load is superseded
        /// after. A superseded lookup returns `None` and leaves no marker
        /// and no partial file behind.
        pub fn editor_proxy_handle_where(
            &self,
            path: &Path,
            prefer_for_resident: impl FnOnce() -> bool,
            load: Option<&super::super::hooks::EditorLoadToken>,
        ) -> Option<super::super::hooks::ProxyHandle> {
            if load.is_some_and(|l| l.is_superseded()) {
                return None;
            }
            let rk = relkey(path, &self.sync_root).ok()?;
            let record = self.db.get_item(&rk).ok().flatten()?;
            if record.deleted || record.kind != Kind::Original {
                return None;
            }
            let eligible_state = Self::placeholder_state(record.state)
                || matches!(record.state, ItemState::Hydrated | ItemState::Synced);
            if !eligible_state {
                return None;
            }
            let mut prefer_fn = Some(prefer_for_resident);
            let mut prefer_cached: Option<bool> = None;
            let mut wants_resident_proxy = || -> bool {
                *prefer_cached.get_or_insert_with(|| {
                    crate::decode::formats::is_raw_file(path)
                        && prefer_fn.take().is_some_and(|f| f())
                })
            };
            let local_len = Self::local_file_len(path);
            if local_len.is_some_and(|len| len > 0) {
                if !wants_resident_proxy()
                    || !Self::resident_preflight_matches_record(path, &record, load)
                {
                    return None;
                }
            } else if !Self::has_placeholder_disk_shape(record.state, record.size, local_len) {
                return None;
            }
            let content_id = tracked_content_id(&record)?;
            let (w, h) = self.resolve_record_dims(&rk, &record, &content_id)?;
            let previews = self.preview_store_dir();
            let dng_path = stub_preview_path(&previews, &content_id);
            let lease = self.acquire_preview_lease(&content_id);
            if !stub_preview_present(&previews, &content_id) {
                if rrcloud_core::transfer::stub_preview_is_throttled(&previews, &content_id) {
                    return None;
                }
                let fetched = {
                    let superseded = || load.is_some_and(|l| l.is_superseded());
                    let Some(_permit) = EDITOR_PREVIEW_FETCHES.acquire(&superseded) else {
                        log::debug!(
                            "smart preview fetch {}: load superseded before it started",
                            path.display()
                        );
                        return None;
                    };
                    // Re-stat under the fetch permit so an out-of-band file
                    // write or superseded open while waiting skips the S3 GET
                    // without hashing a 50–100 MB RAW ahead of the download
                    // (full blake3 verification runs once after the preview is
                    // present below).
                    let pre_fetch_len = Self::local_file_len(path);
                    if pre_fetch_len.is_some_and(|len| len > 0) {
                        if !wants_resident_proxy()
                            || !Self::resident_preflight_matches_record(path, &record, load)
                        {
                            log::debug!(
                                "smart preview not used for {}: local file size differs from tracked content or load superseded",
                                path.display()
                            );
                            return None;
                        }
                    } else if !Self::has_placeholder_disk_shape(
                        record.state,
                        record.size,
                        pre_fetch_len,
                    ) {
                        return None;
                    }
                    let mut s3_config = self.s3_client().config().clone();
                    s3_config.connect_timeout = Some(std::time::Duration::from_secs(10));
                    s3_config.request_timeout = Some(std::time::Duration::from_secs(60));
                    let bucket = self.bucket.clone();
                    let cid_dl = content_id.clone();
                    let previews_dl = previews.clone();
                    let load_dl = load.cloned();
                    // `Ok(None)` is a fetch the superseded load cancelled.
                    // The permit is held until the fetch thread has ended,
                    // so the bound covers the buffered body, not the wait.
                    run_blocking(async move {
                        let s3 = S3Client::new(s3_config).map_err(se)?;
                        let cancel = match load_dl {
                            Some(load) => CancelFlag::with_predicate(move || load.is_superseded()),
                            None => CancelFlag::new(),
                        };
                        match fetch_stub_preview_cancellable(
                            &s3,
                            &bucket,
                            &previews_dl,
                            &cid_dl,
                            &cancel,
                        )
                        .await
                        {
                            Ok(outcome) => Ok(Some(outcome)),
                            Err(TransferError::Cancelled) => Ok(None),
                            Err(e) => Err(se(e)),
                        }
                    })
                };
                match fetched {
                    Ok(Some(PreviewFetch::Fetched)) => {
                        let added = std::fs::metadata(&dng_path).map(|m| m.len()).unwrap_or(0);
                        self.note_preview_bytes_delta(added, 0);
                        if load.is_some_and(|l| l.is_superseded()) {
                            self.enforce_preview_budget(None);
                            return None;
                        }
                        self.enforce_preview_budget_on_open(&content_id);
                    }
                    Ok(Some(PreviewFetch::Present)) => {
                        if load.is_some_and(|l| l.is_superseded()) {
                            return None;
                        }
                        self.enforce_preview_budget_on_open(&content_id);
                    }
                    Ok(Some(PreviewFetch::NotPublished | PreviewFetch::Throttled)) => return None,
                    Ok(None) => {
                        log::debug!(
                            "smart preview fetch {}: cancelled, load superseded",
                            path.display()
                        );
                        return None;
                    }
                    Err(e) => {
                        log::debug!("smart preview fetch {}: {e}", path.display());
                        return None;
                    }
                }
            } else {
                let _ = rrcloud_core::mtime::set_mtime(&dng_path, std::time::SystemTime::now());
            }
            // Open the file descriptor while `self` (`Configured`) and `lease`
            // are still held, so an Android background handoff + WorkManager
            // unlink before decoding starts still reads the complete inode.
            let file = std::fs::File::open(&dng_path).ok()?;
            // Re-read the live record after any in-flight S3 fetch: a concurrent
            // sync cycle can delete or replace the item at `rk` (or an out-of-band
            // write can replace the resident file) without bumping the editor
            // generation counter.
            let current = self.db.get_item(&rk).ok().flatten()?;
            if current.deleted
                || current.kind != Kind::Original
                || tracked_content_id(&current).as_ref() != Some(&content_id)
            {
                return None;
            }
            let current_eligible_state = Self::placeholder_state(current.state)
                || matches!(current.state, ItemState::Hydrated | ItemState::Synced);
            if !current_eligible_state {
                return None;
            }
            let post_len = Self::local_file_len(path);
            let still_eligible = if post_len.is_some_and(|len| len > 0) {
                wants_resident_proxy()
                    && Self::resident_matches_record_cancellable(path, &current, &content_id, load)
                    && match Self::check_proxy_exposure(&dng_path, path) {
                        ProxyExposureCheck::Fresh => true,
                        ProxyExposureCheck::ConfirmedStale => {
                            let (_, reclaimed) =
                                rrcloud_core::transfer::invalidate_cached_stub_preview_reclaimed(
                                    &dng_path,
                                    Some(&file),
                                    true,
                                );
                            if reclaimed > 0 {
                                self.note_preview_bytes_delta(0, reclaimed);
                            }
                            false
                        }
                        ProxyExposureCheck::UnverifiedIo => false,
                    }
            } else {
                // `load_image_from_proxy` checks `read_as_shot_exposure` on the
                // single open-file buffer it decodes (avoiding a duplicate full
                // read on the Low-RAM path), and `fetch_stub_preview` rejects
                // remote payloads without a record before writing to disk.
                Self::has_placeholder_disk_shape(current.state, current.size, post_len)
            };
            if !still_eligible {
                return None;
            }
            let orig_long = w.max(h);
            let proxy_long_edge = orig_long.min(rrcloud_core::proxy::PROXY_LONG_EDGE);
            Some(super::super::hooks::ProxyHandle {
                dng_path,
                orig_width: w,
                orig_height: h,
                proxy_long_edge,
                _read_lease: Some(lease),
                _open_file: Some(Arc::new(file)),
            })
        }

        /// `true` when the resident file at `path` still holds the bytes
        /// `record` tracks, so its content-keyed smart preview
        /// (`previews/<content_id>.pxy.dng`) is a picture of THIS file.
        ///
        /// A `Hydrated`/`Synced` record only says what the file held when the
        /// engine last looked. Between an out-of-band overwrite and the §2.5
        /// intake that marks the item `Dirty`, the record still names the old
        /// content: reusing its proxy would show the old photo and save crop
        /// and mask coordinates against it, while export (which reads `path`)
        /// renders the replacement.
        ///
        /// A different length rejects in one `stat`. Every same-size file is
        /// verified by a streamed blake3 hash against the record's content hash
        /// (never buffered into a `Vec`, so this is safe in Low-RAM mode):
        /// `cp -p` or an archive restore can replace a resident RAW with a
        /// different same-size file while preserving its exact nanosecond
        /// timestamp, and the §2.2 earliest-mtime rule can lower a `Synced`
        /// record's mtime without re-stamping the user's file
        /// (`rrcloud_core::mtime::restamp_local_file`). An unreadable file does
        /// not match.
        fn resident_matches_record(
            path: &Path,
            record: &ItemRecord,
            content_id: &ContentId,
        ) -> bool {
            Self::resident_matches_record_cancellable(path, record, content_id, None)
        }

        fn resident_matches_record_cancellable(
            path: &Path,
            record: &ItemRecord,
            content_id: &ContentId,
            load: Option<&super::super::hooks::EditorLoadToken>,
        ) -> bool {
            use std::io::Read;

            if load.is_some_and(|l| l.is_superseded()) {
                return false;
            }
            let Ok(meta) = std::fs::metadata(path) else {
                return false;
            };
            if !meta.is_file() || meta.len() != record.size {
                return false;
            }
            // The journal `blake3` is the hash of the published bytes; the
            // content id is the same value for an original (§1.2) and stands
            // in when the record predates it.
            let expected = record
                .blake3
                .as_ref()
                .map(ContentId::from_blake3)
                .unwrap_or_else(|| content_id.clone());
            let Ok(mut file) = std::fs::File::open(path) else {
                return false;
            };
            let mut hasher = blake3::Hasher::new();
            let mut buf = [0u8; 64 * 1024];
            loop {
                if load.is_some_and(|l| l.is_superseded()) {
                    return false;
                }
                match file.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        hasher.update(&buf[..n]);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => return false,
                }
            }
            hasher.finalize().to_hex().as_str() == expected.as_str()
        }

        fn resident_preflight_matches_record(
            path: &Path,
            record: &ItemRecord,
            load: Option<&super::super::hooks::EditorLoadToken>,
        ) -> bool {
            if load.is_some_and(|l| l.is_superseded()) {
                return false;
            }
            let Ok(meta) = std::fs::metadata(path) else {
                return false;
            };
            meta.is_file() && meta.len() == record.size
        }

        fn preview_budget_bytes(&self) -> u64 {
            let gb = self
                .settings
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .preview_budget_gb;
            (gb as u64).saturating_mul(1024 * 1024 * 1024)
        }

        fn note_seeded_medium_alias_locked(
            &self,
            cid: &ContentId,
            alias_path: &Path,
            image_path: &Path,
            replaced_file: bool,
        ) -> u64 {
            if let Ok(mut map) = self.seeded_medium_aliases.lock() {
                map.insert(
                    alias_path.to_path_buf(),
                    (cid.clone(), image_path.to_path_buf()),
                );
            }
            rrcloud_core::transfer::record_seeded_medium_alias_with_gen_locked(
                &self.thumb_store_dir(),
                cid,
                alias_path,
                Some(image_path),
                replaced_file,
            )
        }

        pub fn take_seeded_medium_alias_locked(&self, alias_path: &Path) -> Option<PathBuf> {
            let prev = self
                .seeded_medium_aliases
                .lock()
                .ok()
                .and_then(|mut map| map.remove(alias_path))
                .map(|(_, img)| img);
            rrcloud_core::transfer::clear_seeded_medium_alias_locked(
                Some(&self.thumb_store_dir()),
                alias_path,
            );
            prev
        }

        pub fn clear_seeded_medium_aliases_under(&self, cache_dir: &Path) {
            let removed: Vec<PathBuf> = match self.seeded_medium_aliases.lock() {
                Ok(mut map) => {
                    let keys: Vec<PathBuf> = map
                        .keys()
                        .filter(|p| p.starts_with(cache_dir))
                        .cloned()
                        .collect();
                    for k in &keys {
                        map.remove(k);
                    }
                    keys
                }
                Err(_) => Vec::new(),
            };
            let thumbs_dir = self.thumb_store_dir();
            for alias in removed {
                rrcloud_core::transfer::clear_seeded_medium_alias_locked(Some(&thumbs_dir), &alias);
            }
        }

        pub fn flush_evicted_medium_alias_events(&self, app_override: Option<&tauri::AppHandle>) {
            let drained =
                rrcloud_core::transfer::drain_evicted_medium_aliases(&self.thumb_store_dir());
            if drained.is_empty() {
                return;
            }
            Self::emit_evicted_medium_aliases_payload(drained, app_override);
        }

        pub(super) fn emit_evicted_medium_aliases_payload(
            evicted: Vec<rrcloud_core::transfer::EvictedMediumAlias>,
            app_override: Option<&tauri::AppHandle>,
        ) {
            use tauri::Emitter;
            if evicted.is_empty() {
                return;
            }
            let app = app_override.cloned().or_else(|| {
                crate::sync::global_manager()
                    .and_then(|m| m.app.lock().unwrap_or_else(|e| e.into_inner()).clone())
            });
            let Some(app) = app else {
                return;
            };
            let mut alias_paths = Vec::with_capacity(evicted.len());
            let mut evicted_entries = Vec::with_capacity(evicted.len());
            let mut image_paths = Vec::new();
            for item in evicted {
                let alias_str = item.alias_path.to_string_lossy().into_owned();
                evicted_entries.push(serde_json::json!({
                    "aliasPath": alias_str,
                    "generation": item.generation,
                }));
                alias_paths.push(alias_str);
                if let Some(img) = item.image_path {
                    image_paths.push(img.to_string_lossy().into_owned());
                }
            }
            let _ = app.emit(
                "sync-medium-thumbnails-evicted",
                serde_json::json!({
                    "evicted": evicted_entries,
                    "aliasPaths": alias_paths,
                    "imagePaths": image_paths,
                }),
            );
        }

        fn durable_medium_present(thumbs_dir: &Path, previews_dir: &Path, stem: &str) -> bool {
            thumbs_dir.join(format!("{stem}_medium.jpg")).is_file()
                || previews_dir.join(format!("{stem}_medium.jpg")).is_file()
        }

        #[cfg(unix)]
        fn snapshot_medium_inodes(
            thumbs_dir: &Path,
            previews_dir: &Path,
        ) -> std::collections::HashMap<(u64, u64), String> {
            use std::os::unix::fs::MetadataExt;
            let mut inodes = std::collections::HashMap::new();
            for dir in [thumbs_dir, previews_dir] {
                let Ok(entries) = std::fs::read_dir(dir) else {
                    continue;
                };
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let Some(name_str) = name.to_str() else {
                        continue;
                    };
                    let Some(stem) = name_str.strip_suffix("_medium.jpg") else {
                        continue;
                    };
                    if let Ok(meta) = entry.metadata()
                        && meta.is_file()
                    {
                        inodes.insert((meta.dev(), meta.ino()), stem.to_owned());
                    }
                }
            }
            inodes
        }

        fn prune_in_memory_aliases_for_stems(
            &self,
            thumbs_dir: &Path,
            previews_dir: &Path,
            evicted_stems: &[String],
        ) -> Vec<rrcloud_core::transfer::EvictedMediumAlias> {
            if evicted_stems.is_empty() {
                return Vec::new();
            }
            let stem_set: std::collections::HashSet<&str> =
                evicted_stems.iter().map(String::as_str).collect();
            let candidates: Vec<PathBuf> = self
                .seeded_medium_aliases
                .lock()
                .map(|m| {
                    m.iter()
                        .filter(|(_, (cid, _))| stem_set.contains(cid.as_str()))
                        .map(|(alias_path, _)| alias_path.clone())
                        .collect()
                })
                .unwrap_or_default();

            let mut extra_evicted = Vec::new();
            for alias_path in candidates {
                if let Some(item) =
                    rrcloud_core::transfer::with_medium_alias_lock(&alias_path, || {
                        let current = self
                            .seeded_medium_aliases
                            .lock()
                            .ok()
                            .and_then(|m| m.get(&alias_path).cloned())?;
                        let (owner_cid, image_path) = current;
                        if Self::durable_medium_present(
                            thumbs_dir,
                            previews_dir,
                            owner_cid.as_str(),
                        ) {
                            if !alias_path.is_file()
                                && let Ok(mut map) = self.seeded_medium_aliases.lock()
                            {
                                map.remove(&alias_path);
                            }
                            return None;
                        }
                        let unlinked = match std::fs::remove_file(&alias_path) {
                            Ok(()) => true,
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                            Err(_) => return None,
                        };
                        if let Ok(mut map) = self.seeded_medium_aliases.lock() {
                            map.remove(&alias_path);
                        }
                        rrcloud_core::transfer::clear_seeded_medium_alias_locked(
                            Some(thumbs_dir),
                            &alias_path,
                        );
                        let generation =
                            rrcloud_core::transfer::retire_medium_alias_generation_locked(
                                &alias_path,
                            );
                        unlinked.then(|| rrcloud_core::transfer::EvictedMediumAlias {
                            alias_path: alias_path.clone(),
                            image_path: Some(image_path),
                            generation,
                        })
                    })
                {
                    extra_evicted.push(item);
                }
            }
            extra_evicted
        }

        fn prune_evicted_medium_aliases(
            &self,
            thumbs_dir: &Path,
            previews_dir: &Path,
            #[cfg(unix)] pre_inodes: &std::collections::HashMap<(u64, u64), String>,
        ) {
            let _ = rrcloud_core::transfer::prune_orphaned_medium_aliases(thumbs_dir, previews_dir);
            let mut extra_evicted: Vec<rrcloud_core::transfer::EvictedMediumAlias> = Vec::new();
            let candidates: Vec<PathBuf> = self
                .seeded_medium_aliases
                .lock()
                .map(|m| m.keys().cloned().collect())
                .unwrap_or_default();
            for alias_path in candidates {
                if let Some(item) =
                    rrcloud_core::transfer::with_medium_alias_lock(&alias_path, || {
                        let current = self
                            .seeded_medium_aliases
                            .lock()
                            .ok()
                            .and_then(|m| m.get(&alias_path).cloned())?;
                        let (owner_cid, image_path) = current;
                        if Self::durable_medium_present(
                            thumbs_dir,
                            previews_dir,
                            owner_cid.as_str(),
                        ) {
                            if !alias_path.is_file()
                                && let Ok(mut map) = self.seeded_medium_aliases.lock()
                            {
                                map.remove(&alias_path);
                            }
                            return None;
                        }
                        let unlinked = match std::fs::remove_file(&alias_path) {
                            Ok(()) => true,
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                            Err(_) => return None,
                        };
                        if let Ok(mut map) = self.seeded_medium_aliases.lock() {
                            map.remove(&alias_path);
                        }
                        rrcloud_core::transfer::clear_seeded_medium_alias_locked(
                            Some(thumbs_dir),
                            &alias_path,
                        );
                        let generation =
                            rrcloud_core::transfer::retire_medium_alias_generation_locked(
                                &alias_path,
                            );
                        unlinked.then(|| rrcloud_core::transfer::EvictedMediumAlias {
                            alias_path: alias_path.clone(),
                            image_path: Some(image_path),
                            generation,
                        })
                    })
                {
                    extra_evicted.push(item);
                }
            }

            #[cfg(unix)]
            if !pre_inodes.is_empty()
                && let Some(cache_dir) = crate::sync::global_manager()
                    .and_then(|m| m.app.lock().unwrap_or_else(|e| e.into_inner()).clone())
                    .and_then(|app| {
                        crate::library::thumbnails::resolve_thumbnail_cache_dir(&app).ok()
                    })
                && let Ok(entries) = std::fs::read_dir(cache_dir)
            {
                use std::os::unix::fs::MetadataExt;
                for entry in entries.flatten() {
                    let path = entry.path();
                    if !path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.ends_with("_medium.jpg"))
                    {
                        continue;
                    }
                    if let Some(item) =
                        rrcloud_core::transfer::with_medium_alias_lock(&path, || {
                            let live_owner = self
                                .seeded_medium_aliases
                                .lock()
                                .ok()
                                .and_then(|m| m.get(&path).cloned());
                            if let Some((ref owner_cid, _)) = live_owner
                                && Self::durable_medium_present(
                                    thumbs_dir,
                                    previews_dir,
                                    owner_cid.as_str(),
                                )
                            {
                                return None;
                            }
                            if let Ok(meta) = path.metadata()
                                && let Some(stem) = pre_inodes.get(&(meta.dev(), meta.ino()))
                                && !Self::durable_medium_present(thumbs_dir, previews_dir, stem)
                                && std::fs::remove_file(&path).is_ok()
                            {
                                if let Ok(mut map) = self.seeded_medium_aliases.lock() {
                                    map.remove(&path);
                                }
                                rrcloud_core::transfer::clear_seeded_medium_alias_locked(
                                    Some(thumbs_dir),
                                    &path,
                                );
                                let generation =
                                    rrcloud_core::transfer::retire_medium_alias_generation_locked(
                                        &path,
                                    );
                                return Some(rrcloud_core::transfer::EvictedMediumAlias {
                                    alias_path: path.clone(),
                                    image_path: live_owner.map(|(_, img)| img),
                                    generation,
                                });
                            }
                            None
                        })
                    {
                        extra_evicted.push(item);
                    }
                }
            }

            let mut all_evicted = rrcloud_core::transfer::drain_evicted_medium_aliases(thumbs_dir);
            for item in extra_evicted {
                if !all_evicted.iter().any(|e| e.alias_path == item.alias_path) {
                    all_evicted.push(item);
                }
            }
            Self::emit_evicted_medium_aliases_payload(all_evicted, None);
        }

        /// Fast interactive budget check for on-demand smart-preview and Quick
        /// Cull medium-thumbnail cache misses: checks cached `preview_usage_bytes`
        /// in `O(1)` without scanning directories or saved alias records when
        /// within budget, and when over budget cleans up only aliases belonging
        /// to `_medium.jpg` files actually evicted.
        fn enforce_preview_budget_on_open(&self, protected_cid: &ContentId) {
            let budget_bytes = self.preview_budget_bytes();
            let previews_dir = self.preview_store_dir();
            let thumbs_dir = self.thumb_store_dir();
            if self
                .cached_or_measure_preview_usage(&previews_dir, &thumbs_dir)
                .is_some_and(|used| used <= budget_bytes)
            {
                return;
            }
            let mut protected = std::collections::HashSet::new();
            protected.insert(protected_cid.clone());
            match enforce_preview_store_budget_reporting_with_leases(
                &self.db,
                &previews_dir,
                &thumbs_dir,
                budget_bytes,
                &protected,
                Some(&self.preview_leases),
            ) {
                Ok(report) => {
                    *self
                        .preview_usage_bytes
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some(report.used_bytes_after);
                    if !report.evicted_medium_stems.is_empty() {
                        let extra = self.prune_in_memory_aliases_for_stems(
                            &thumbs_dir,
                            &previews_dir,
                            &report.evicted_medium_stems,
                        );
                        let mut evicted =
                            rrcloud_core::transfer::drain_evicted_medium_aliases(&thumbs_dir);
                        for item in extra {
                            if !evicted.iter().any(|e| e.alias_path == item.alias_path) {
                                evicted.push(item);
                            }
                        }
                        Self::emit_evicted_medium_aliases_payload(evicted, None);
                    }
                }
                Err(e) => {
                    log::warn!("preview store eviction on open: {e}");
                }
            }
        }

        /// Background cycle budget enforcement + full alias reconciliation over
        /// `previews/*.pxy.dng`, `previews/*_medium.jpg`, and
        /// `thumbs/*_medium.jpg` (§3.5 / §4.3), protecting pinned items, active
        /// [`ProxyHandle`] read leases, and `extra_protected`.
        pub fn enforce_preview_budget(&self, extra_protected: Option<&ContentId>) {
            let budget_bytes = self.preview_budget_bytes();
            let previews_dir = self.preview_store_dir();
            let thumbs_dir = self.thumb_store_dir();
            #[cfg(unix)]
            let pre_inodes = if self
                .cached_or_measure_preview_usage(&previews_dir, &thumbs_dir)
                .is_some_and(|used| used > budget_bytes)
            {
                Self::snapshot_medium_inodes(&thumbs_dir, &previews_dir)
            } else {
                std::collections::HashMap::new()
            };
            let mut protected = std::collections::HashSet::new();
            if let Some(cid) = extra_protected {
                protected.insert(cid.clone());
            }
            match enforce_preview_store_budget_reporting_with_leases(
                &self.db,
                &previews_dir,
                &thumbs_dir,
                budget_bytes,
                &protected,
                Some(&self.preview_leases),
            ) {
                Ok(report) => {
                    *self
                        .preview_usage_bytes
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some(report.used_bytes_after);
                    if report.reclaimed_bytes > 0 {
                        self.prune_evicted_medium_aliases(
                            &thumbs_dir,
                            &previews_dir,
                            #[cfg(unix)]
                            &pre_inodes,
                        );
                    } else {
                        let _ = rrcloud_core::transfer::prune_orphaned_medium_aliases(
                            &thumbs_dir,
                            &previews_dir,
                        );
                        self.flush_evicted_medium_alias_events(None);
                    }
                }
                Err(e) => {
                    log::warn!("preview store eviction: {e}");
                }
            }
        }

        fn check_proxy_exposure(dng_path: &Path, image_path: &Path) -> ProxyExposureCheck {
            let Ok(existing_exposure) =
                rrcloud_core::proxy::read_as_shot_exposure_from_path(dng_path)
            else {
                return ProxyExposureCheck::UnverifiedIo;
            };
            let is_dng = image_path
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("dng"));
            if !is_dng {
                return if rrcloud_core::as_shot::record_is_stale(existing_exposure, || None) {
                    ProxyExposureCheck::ConfirmedStale
                } else {
                    ProxyExposureCheck::Fresh
                };
            }
            let Some(exposure) = existing_exposure else {
                return ProxyExposureCheck::ConfirmedStale;
            };
            if !exposure.is_ambiguous_legacy() {
                return ProxyExposureCheck::Fresh;
            }
            if rrcloud_core::as_shot::record_is_stale(Some(exposure), || {
                rrcloud_core::as_shot::AsShotExposure::from_original_path(image_path)
            }) {
                ProxyExposureCheck::ConfirmedStale
            } else {
                ProxyExposureCheck::Fresh
            }
        }

        fn try_fetch_fresh_remote_proxy_for_eviction(
            &self,
            previews_dir: &Path,
            dng_path: &Path,
            image_path: &Path,
            content_id: &ContentId,
        ) {
            let mut s3_config = self.s3_client().config().clone();
            s3_config.connect_timeout = Some(std::time::Duration::from_secs(10));
            s3_config.request_timeout = Some(std::time::Duration::from_secs(30));
            let bucket = self.bucket.clone();
            let dir_dl = previews_dir.to_path_buf();
            let cid_dl = content_id.clone();
            let fetched = run_blocking(async move {
                let s3 = S3Client::new(s3_config).map_err(se)?;
                fetch_stub_preview(&s3, &bucket, &dir_dl, &cid_dl)
                    .await
                    .map_err(se)
            });
            if matches!(fetched, Ok(PreviewFetch::Fetched)) {
                let added = std::fs::metadata(dng_path).map(|m| m.len()).unwrap_or(0);
                self.note_preview_bytes_delta(added, 0);
                if matches!(
                    Self::check_proxy_exposure(dng_path, image_path),
                    ProxyExposureCheck::ConfirmedStale
                ) {
                    let (_, reclaimed) =
                        rrcloud_core::transfer::invalidate_cached_stub_preview_reclaimed(
                            dng_path, None, true,
                        );
                    if reclaimed > 0 {
                        self.note_preview_bytes_delta(0, reclaimed);
                    }
                } else {
                    self.enforce_preview_budget_on_open(content_id);
                }
            }
        }

        /// §4.3 importing-client generation: decode the local original at
        /// `image_path`, build the linear-DNG smart preview + JPEG thumbs
        /// (`rrcloud_core::proxy`), write them content-keyed into the durable
        /// preview store, and record the measured original `(w, h)` + content
        /// id on the item so [`Self::proxy_handle`] fires once the original is
        /// later evicted to a stub. Best-effort and side-effect-free on
        /// failure: a non-original, a stub (no local bytes), an undecodable
        /// file, or a missing content identity all return `Ok(())` without
        /// touching the store or the record. The P4 worker reuses the same
        /// `proxy` module for backfill + the S3/journal upload of previews.
        pub fn generate_and_store_proxy(&self, image_path: &Path) -> Result<(), SyncError> {
            let _ = self.store_proxy(image_path, false)?;
            Ok(())
        }

        /// §4.4: regenerate the original's existing smart preview if it
        /// predates the as-shot exposure record (`rrcloud_core::as_shot`), so
        /// the stub an eviction leaves behind renders with the original's
        /// maker-note highlight preservation. Returns `Ok(false)` when an
        /// existing preview is stale and cannot be refreshed within the active
        /// memory budget (so the caller defers eviction instead of truncating
        /// the original behind a stale preview).
        fn refresh_stale_proxy(&self, image_path: &Path) -> Result<bool, SyncError> {
            self.store_proxy(image_path, true).map(|(ok, _, _)| ok)
        }

        /// [`Self::generate_and_store_proxy`]'s body. `refresh_stale` turns it
        /// into [`Self::refresh_stale_proxy`]: act only on an existing proxy
        /// whose as-shot record is missing or stale, replace it in place, and
        /// return `Ok((false, 0, 0))` if a stale preview could not be refreshed.
        /// Also returns `(added_bytes, replaced_bytes)` in the budgeted preview
        /// store so [`Self::generate_pending_proxies`] updates remaining budget
        /// without rescanning directories.
        fn store_proxy(
            &self,
            image_path: &Path,
            refresh_stale: bool,
        ) -> Result<(bool, u64, u64), SyncError> {
            let rk = relkey(image_path, &self.sync_root).map_err(se)?;
            let Some(record) = self.db.get_item(&rk).map_err(se)? else {
                return Ok((true, 0, 0));
            };
            if record.deleted || record.kind != Kind::Original || record.state == ItemState::Stub {
                return Ok((true, 0, 0));
            }
            let Some(content_id) = tracked_content_id(&record) else {
                return Ok((true, 0, 0));
            };
            let dir = self.preview_store_dir();
            let dng_path = dir.join(format!(
                "{}{}",
                content_id.as_str(),
                rrcloud_core::proxy::PROXY_FILE_SUFFIX
            ));
            let mut _refresh_mem_reservation = None;
            if dng_path.is_file() {
                if !refresh_stale {
                    return Ok((true, 0, 0));
                }
                match Self::check_proxy_exposure(&dng_path, image_path) {
                    ProxyExposureCheck::Fresh => return Ok((true, 0, 0)),
                    ProxyExposureCheck::UnverifiedIo => return Ok((false, 0, 0)),
                    ProxyExposureCheck::ConfirmedStale => {}
                }
                // The cached preview predates the current exposure record:
                // check Low-RAM, available-RAM, and MemoryBudget admission
                // BEFORE reading or decoding the full original RAW. When local
                // regeneration cannot run (e.g. Low-RAM mode permanently leaves
                // proxy derivation to the worker), discard the confirmed-stale
                // local preview, pull any fresh worker preview from S3, and let
                // verified original eviction proceed under the same policy as
                // an original without a cached preview.
                match self.try_reserve_proxy_generation_ram(image_path, &record, None) {
                    Some(res) => {
                        _refresh_mem_reservation = res;
                    }
                    None => {
                        let (_, reclaimed) =
                            rrcloud_core::transfer::invalidate_cached_stub_preview_reclaimed(
                                &dng_path, None, false,
                            );
                        if reclaimed > 0 {
                            self.note_preview_bytes_delta(0, reclaimed);
                        }
                        self.try_fetch_fresh_remote_proxy_for_eviction(
                            &dir,
                            &dng_path,
                            image_path,
                            &content_id,
                        );
                        return Ok((true, 0, reclaimed));
                    }
                }
            } else if refresh_stale {
                return Ok((true, 0, 0));
            }
            if !Self::resident_matches_record(image_path, &record, &content_id) {
                log::debug!(
                    "proxy generation skipped for {}: local file differs from tracked content",
                    image_path.display()
                );
                return Ok((!refresh_stale, 0, 0));
            }
            let bytes = match std::fs::read(image_path) {
                Ok(b) if !b.is_empty() => b,
                _ => return Ok((!refresh_stale, 0, 0)),
            };
            // Verify the exact buffered bytes passed into the generator match
            // `content_id` so an out-of-band overwrite between stat and read can
            // never store a replacement photo's preview under the old content ID.
            let actual_cid = ContentId::from_blake3(&Blake3Hex::from_bytes(&bytes));
            if actual_cid != content_id {
                log::debug!(
                    "proxy generation skipped for {}: buffered bytes changed from tracked content",
                    image_path.display()
                );
                return Ok((!refresh_stale, 0, 0));
            }
            let out = match rrcloud_core::proxy::generate_proxy(&bytes) {
                Ok(o) => o,
                Err(e) => {
                    log::warn!("proxy generation skipped for {}: {e}", image_path.display());
                    return Ok((!refresh_stale, 0, 0));
                }
            };
            std::fs::create_dir_all(&dir).map_err(se)?;
            let prev_pxy_len = std::fs::metadata(stub_preview_path(&dir, &content_id))
                .map(|m| m.len())
                .unwrap_or(0);
            let med_out_path = dir.join(format!("{}_medium.jpg", content_id.as_str()));
            let prev_med_len = std::fs::metadata(&med_out_path)
                .map(|m| m.len())
                .unwrap_or(0);
            let added_bytes = (out.dng.len() as u64).saturating_add(out.medium_jpeg.len() as u64);
            let replaced_bytes = prev_pxy_len.saturating_add(prev_med_len);
            install_cached_stub_preview(&dir, &content_id, &out.dng).map_err(se)?;
            write_atomic(
                &dir.join(format!("{}_small.jpg", content_id.as_str())),
                &out.small_jpeg,
            )?;
            write_atomic(&med_out_path, &out.medium_jpeg)?;
            self.note_preview_bytes_delta(added_bytes, replaced_bytes);
            // Record the measured (never-EXIF) original dims + content id only
            // if the live record at `rk` still names `content_id` (§2.2/§4.4).
            let _ = self.db.update_item(&rk, record.state, |r| {
                if !r.deleted && tracked_content_id(r).as_ref() == Some(&content_id) {
                    r.w = Some(out.orig_width);
                    r.h = Some(out.orig_height);
                    if r.content_id.is_none() {
                        r.content_id = Some(content_id.clone());
                    }
                }
            });
            Ok((true, added_bytes, replaced_bytes))
        }

        /// Estimated peak CPU working-set bytes per source pixel for
        /// `rrcloud_core::proxy::generate_proxy` (decoded raw planes, float RGB
        /// develop buffer, resize, and encoded DNG output).
        const PROXY_BACKFILL_BYTES_PER_PIXEL: u64 = 36;

        fn estimate_proxy_backfill_bytes(path: &Path, record: &ItemRecord) -> Option<u64> {
            let pixels = match (record.w, record.h) {
                (Some(w), Some(h)) if w > 0 && h > 0 => Some(u64::from(w) * u64::from(h)),
                _ => crate::sync::hooks::imp_probe_header_pixels(path),
            }?;
            if pixels == 0 {
                return None;
            }
            Some(
                pixels
                    .saturating_mul(Self::PROXY_BACKFILL_BYTES_PER_PIXEL)
                    .saturating_add(record.size),
            )
        }

        fn try_reserve_proxy_generation_ram(
            &self,
            path: &Path,
            record: &ItemRecord,
            sys: Option<&mut sysinfo::System>,
        ) -> Option<Option<crate::app::memory_budget::MemoryReservation>> {
            if crate::sync::low_memory::is_active() {
                return None;
            }
            let estimated_ram = Self::estimate_proxy_backfill_bytes(path, record)?;
            if let Some(avail) = crate::sync::hooks::imp_available_memory_with(sys)
                && estimated_ram > avail
            {
                log::debug!(
                    "proxy generation {}: skipping ({} MiB est > {} MiB available)",
                    path.display(),
                    estimated_ram >> 20,
                    avail >> 20
                );
                return None;
            }
            let mem_budget = self
                .memory_budget
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            match mem_budget {
                Some(mb) => match mb.try_reserve_exact(estimated_ram) {
                    Some(res) => Some(Some(res)),
                    None => {
                        log::debug!(
                            "proxy generation {}: deferring ({} MiB exceeds current MemoryBudget headroom)",
                            path.display(),
                            estimated_ram >> 20
                        );
                        None
                    }
                },
                None => Some(None),
            }
        }

        /// §4.3 opportunistic generation pass: build smart previews for up to
        /// `budget` `Synced` originals that do not yet have one. Runs after the
        /// upload lane drains (so only fully-backed-up originals are
        /// considered) and is wholly best-effort — undecodable or
        /// content-id-less items are silently skipped.
        ///
        /// Generation is admitted against `preview_budget_gb` first
        /// (`rrcloud_core::transfer::admit_local_proxy`, §3.5 / §4.3), the
        /// same policy the remote prefetch pump applies. The cycle ends with
        /// [`Self::enforce_preview_budget`], which evicts unpinned proxies
        /// over the budget; without admission a missing cache file read as
        /// "needs its first proxy", so with a zero or full budget every cycle
        /// fully developed the same RAWs and deleted the result again. The
        /// eviction leaves a size record, which is what tells an evicted
        /// entry (regenerated only once its recorded size fits the headroom)
        /// from an original that never had a proxy (generated while there is
        /// any headroom). Pinned originals are always admitted. `budget`
        /// counts originals actually handed to the generator, so ones that
        /// already have a proxy, or are held back, do not use it up.
        pub fn generate_pending_proxies(&self, budget: usize) {
            if budget == 0 || crate::sync::low_memory::is_active() {
                // Under Low-RAM mode, already-synced originals leave proxy
                // derivation to the headless worker rather than developing
                // full-resolution RAWs in the client background sync thread.
                return;
            }
            let items = match self.db.iter_items() {
                Ok(i) => i,
                Err(e) => {
                    log::warn!("proxy backfill: iter_items: {e}");
                    return;
                }
            };
            let mut sys = sysinfo::System::new().ok();
            let previews_dir = self.preview_store_dir();
            let thumbs_dir = self.thumb_store_dir();
            let budget_bytes = self.preview_budget_bytes();
            let mut used_bytes = match preview_store_usage_bytes(&previews_dir, &thumbs_dir) {
                Ok(measured) => {
                    *self
                        .preview_usage_bytes
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some(measured);
                    measured
                }
                Err(_) => 0,
            };
            let mut remaining = budget_bytes.saturating_sub(used_bytes);
            let mut made = 0usize;
            for (rk, record) in items {
                if made >= budget {
                    break;
                }
                if record.deleted
                    || record.kind != Kind::Original
                    || record.state != ItemState::Synced
                {
                    continue;
                }
                // The key `store_proxy` writes under; no identity, no proxy.
                let Some(content_id) = tracked_content_id(&record) else {
                    continue;
                };
                if !admit_local_proxy(
                    &previews_dir,
                    &thumbs_dir,
                    &content_id,
                    record.pinned,
                    remaining,
                )
                .admits()
                {
                    continue;
                }
                let path = local_target_path(&self.sync_root, &rk, record.kind);
                let Some(_mem_reservation) =
                    self.try_reserve_proxy_generation_ram(&path, &record, sys.as_mut())
                else {
                    continue;
                };
                match self.store_proxy(&path, false) {
                    Ok((_, added_bytes, replaced_bytes)) => {
                        made += 1;
                        used_bytes = used_bytes
                            .saturating_add(added_bytes)
                            .saturating_sub(replaced_bytes);
                        remaining = budget_bytes.saturating_sub(used_bytes);
                    }
                    Err(e) => log::warn!("proxy backfill {}: {e}", path.display()),
                }
            }
        }

        /// §3.5 stub creation — writes the 0-byte placeholder at
        /// `image_path`, sets its mtime to `remote_mtime_unix` via
        /// std `FileTimes`, and records an `ItemState::Stub` item carrying the
        /// remote `blake3_hex`/`size`/`verified_remote` facts.
        pub fn create_stub(
            &self,
            image_path: &Path,
            blake3_hex: &str,
            size: u64,
            remote_mtime_unix: i64,
        ) -> Result<(), SyncError> {
            let rk = relkey(image_path, &self.sync_root).map_err(se)?;
            let blake3 = Blake3Hex::parse(blake3_hex)
                .map_err(|e| se(format!("create_stub: bad remote blake3: {e}")))?;

            // Verify-before-truncate (§3.5): the apply/reconcile caller must
            // prove the original is absent / remote-only before driving this,
            // but a reconcile race or mis-decision could still target a relkey
            // whose local file actually holds real bytes — and the
            // `File::create` below would truncate it to a 0-byte stub,
            // destroying the content with no recovery. Refuse that: bail when
            // the target exists with `size > 0` and redb does not already
            // track it as a `Stub`. Re-adopting an existing stub (its file is
            // 0 bytes) still passes, so idempotent re-stubbing is unaffected.
            if let Ok(meta) = std::fs::metadata(image_path)
                && meta.len() > 0
            {
                let known_stub = self
                    .db
                    .get_item(&rk)
                    .map_err(se)?
                    .is_some_and(|r| matches!(r.state, ItemState::Stub));
                if !known_stub {
                    return Err(se(format!(
                        "create_stub: refusing to truncate existing {}-byte file at {} \
                         that is not a known stub (caller must prove the original is \
                         remote-only before stubbing, §3.5)",
                        meta.len(),
                        image_path.display()
                    )));
                }
            }

            // The 0-byte placeholder at the real path, with the remote
            // original's mtime replayed so `compute_thumbnail_cache_hash`
            // (blake3 of abs path + mtime + adjustments) is identical before
            // and after a later hydration (§3.5).
            if let Some(parent) = image_path.parent() {
                std::fs::create_dir_all(parent).map_err(se)?;
            }
            std::fs::File::create(image_path).map_err(se)?;
            rrcloud_core::mtime::set_mtime_unix(image_path, remote_mtime_unix).map_err(se)?;

            // The durable `ItemState::Stub` record carrying the verified
            // remote facts the hydration + eviction gate read. A remote-only
            // original the engine learned of from a journal/manifest head is
            // content-verified upstream (§2.4), so `verified_remote` holds;
            // `attested` stays false until this device itself hydrates and
            // verifies the bytes. `replay_put_item` is the §2.4 ingest path
            // for materializing an adopted record in an entry state.
            let record = ItemRecord {
                kind: Kind::Original,
                state: ItemState::Stub,
                size,
                mtime_unix_ns: remote_mtime_unix.saturating_mul(1_000_000_000),
                blake3: Some(blake3),
                sem_hash: None,
                vv: VersionVector::new(),
                content_id: None,
                w: None,
                h: None,
                pinned: false,
                last_access_unix: 0,
                verified_remote: true,
                attested: false,
                base_unknown: false,
                rating: None,
                color_label: None,
                device: None,
                head_ts: None,
                admitted_vv: None,
                admitted_ts: None,
                deleted: false,
            };
            self.db.replay_put_item(&rk, &record).map_err(se)?;
            Ok(())
        }

        /// §3.5 hydration — the resumable ranged download of a stub's real
        /// bytes, blake3 verify, atomic install over the stub, mtime
        /// restore, `Hydrated` transition, `attest` entry, LRU bump, and
        /// `sync-hydrate-progress` / `sync-hydrated` emits. Synchronous
        /// wrapper over the async transfer-engine download (runs on a
        /// bounded worker runtime, like the exit-flush path). Scaffold:
        /// unimplemented until the P2 green pass.
        pub fn hydrate(&self, image_path: &Path, reason: &str) -> Result<PathBuf, SyncError> {
            let _ = reason; // threaded for the command-layer event emit (next unit)
            let rk = relkey(image_path, &self.sync_root).map_err(se)?;
            let record = self
                .db
                .get_item(&rk)
                .map_err(se)?
                .ok_or_else(|| se("hydrate: no item record for stub"))?;

            // Idempotent when the file on disk actually holds local bytes.
            // A drifted zero-byte file under `Hydrated` (or `Synced` with a
            // remote hash) is demoted back to `Stub` so on-demand hydration can
            // recover it; a non-empty local file over a `Stub` record is
            // promoted in place only when its bytes match `record` and never
            // overwritten when they differ.
            let disk_len = Self::local_file_len(image_path);
            if matches!(record.state, ItemState::Hydrated | ItemState::Synced) {
                if disk_len == Some(0) && record.size > 0 && record.blake3.is_some() {
                    let _ = self
                        .db
                        .transition(&rk, record.state, ItemState::Stub, |_| {});
                } else {
                    return Ok(image_path.to_path_buf());
                }
            } else if disk_len.is_some_and(|len| len > 0) {
                if let Some(cid) = tracked_content_id(&record)
                    && Self::resident_matches_record(image_path, &record, &cid)
                {
                    if record.state == ItemState::Stub {
                        let _ = self.db.with_txn_err::<(), StateError>(|t| {
                            t.transition(&rk, ItemState::Stub, ItemState::Downloading, |_| {})?;
                            t.transition(&rk, ItemState::Downloading, ItemState::Hydrated, |r| {
                                r.verified_remote = true;
                            })?;
                            Ok(())
                        });
                    }
                    return Ok(image_path.to_path_buf());
                }
                return Err(se(format!(
                    "hydrate: refusing to overwrite modified non-empty local file at {}",
                    image_path.display()
                )));
            }

            let blake3 = record
                .blake3
                .clone()
                .ok_or_else(|| se("hydrate: stub has no remote blake3"))?;
            let expected = ExpectedDownload {
                blake3,
                size: record.size,
                mtime_unix: record.mtime_unix_ns.div_euclid(1_000_000_000),
            };

            // Single-flight per relkey (§3.5 / `download_item`'s single-driver
            // contract): the transfer engine refuses an item already
            // `Downloading` with a typed `StaleState` so a second writer never
            // races onto the live `.rr.part` partial. A guard site that loses
            // that race — a concurrent `ensure_local` for the same stub, or
            // the background download pump that already owns the transfer —
            // must treat it as "already in flight: WAIT", not surface it as a
            // hard failure to the guarded command (the module docs spell this
            // out). So on `StaleState{found: Downloading}` we wait for the
            // in-flight transfer to reach a terminal state and adopt its
            // installed bytes, rather than erroring.
            let final_path = local_target_path(&self.sync_root, &rk, record.kind);
            let deadline = std::time::Instant::now() + HYDRATE_INFLIGHT_WAIT;
            let (installed, we_installed) = loop {
                // Another driver may have finished since the initial read;
                // adopt a terminal result without re-downloading.
                let cur = self
                    .db
                    .get_item(&rk)
                    .map_err(se)?
                    .ok_or_else(|| se("hydrate: item record vanished"))?;
                if matches!(cur.state, ItemState::Hydrated | ItemState::Synced) {
                    break (final_path.clone(), false);
                }

                // The resumable ranged GET + blake3 verify + atomic install +
                // mtime restore + `Stub → Downloading → Hydrated` terminal
                // commit is the transfer engine's `download_item` (§3.5). Run
                // it on a dedicated-thread runtime so a guard site already
                // inside the app's runtime does not panic on a nested
                // `block_on`. An `InFlight` outcome means another driver owns
                // the live transfer.
                let db = self.db.clone();
                // Build the S3 client INSIDE the dedicated-thread runtime rather
                // than sharing `self.s3`: a reqwest client reuses pooled
                // connections whose background driver task lives on the runtime
                // that first opened them (the cycle's runtime). Driving such a
                // pooled connection from this separate current-thread runtime
                // deadlocks — the GET future never resolves because its
                // connection is never polled. A fresh client opens its own
                // connections on THIS runtime, so the ranged hydrate GET makes
                // progress. (The stub tests use a mock S3, so this only bit once
                // real hydration against a live bucket was exercised.)
                let s3_config = self.s3_client().config().clone();
                let bucket = self.bucket.clone();
                let root = self.sync_root.clone();
                let rk_dl = rk.clone();
                let expected_dl = expected.clone();
                let force_reprobe = self.force_reprobe_backend.load(Ordering::SeqCst);
                let outcome = run_blocking(async move {
                    let s3 = S3Client::new(s3_config).map_err(se)?;
                    let backend = resolve_backend(&db, &s3, &bucket, force_reprobe).await?;
                    let cfg = TransferConfig::new(bucket, root.clone(), backend);
                    match download_item(&db, &s3, &cfg, &rk_dl, &root, &expected_dl).await {
                        Ok(o) => Ok::<HydrateOutcome, SyncError>(HydrateOutcome::Installed(o.path)),
                        Err(TransferError::State(StateError::StaleState {
                            found: Some(ItemState::Downloading),
                            ..
                        })) => Ok(HydrateOutcome::InFlight),
                        Err(e) => Err(se(e)),
                    }
                })?;
                if force_reprobe {
                    self.force_reprobe_backend.store(false, Ordering::SeqCst);
                }

                match outcome {
                    HydrateOutcome::Installed(path) => break (path, true),
                    HydrateOutcome::InFlight => {
                        // Wait for the owning transfer to finish, then adopt.
                        match self.wait_for_hydrated(&rk, deadline)? {
                            WaitOutcome::Hydrated => break (final_path.clone(), false),
                            WaitOutcome::Corrupt => {
                                return Err(se(
                                    "hydrate: the in-flight transfer marked the remote corrupt",
                                ));
                            }
                            // The owner released the item to a retryable state
                            // (transport blip); we take over and drive it —
                            // unless we are out of time.
                            WaitOutcome::Released => {
                                if std::time::Instant::now() >= deadline {
                                    return Err(se(
                                        "hydrate: timed out waiting for an in-flight hydration",
                                    ));
                                }
                            }
                        }
                    }
                }
            };

            if we_installed {
                // Hydration verified the bytes against the journal head, so
                // this device can attest the current version and gate its own
                // future eviction without a read-back (§3.5). Bump the LRU
                // stamp.
                let attested_record = self
                    .db
                    .update_item(&rk, ItemState::Hydrated, |r| {
                        r.verified_remote = true;
                        r.attested = true;
                        r.last_access_unix = access_stamp();
                    })
                    .map_err(se)?;

                // Emit the `attest` journal entry (§2.2/§3.5). Best-effort: a
                // staging failure must not fail a successful hydration — the
                // durable `attested` flag above is the eviction gate; the
                // journal entry additionally advertises the attestation.
                if let Err(e) = self.stage_attest(&rk, &attested_record) {
                    log::warn!("hydrate: stage attest for {}: {e}", image_path.display());
                }
            } else {
                // Adopted another driver's freshly-installed bytes. That driver
                // runs its own attest; we only bump our LRU access stamp so a
                // later eviction treats this guard-site touch as a recent use.
                // Best-effort: a concurrent transition must not fail hydration.
                let cur = self.db.get_item(&rk).map_err(se)?;
                if let Some(cur) = cur {
                    let _ = self.db.update_item(&rk, cur.state, |r| {
                        r.last_access_unix = access_stamp();
                    });
                }
            }

            Ok(installed)
        }

        /// Blocks until the in-flight transfer for `rk` reaches a terminal
        /// state, the owner releases it back to a retryable state, or
        /// `deadline` passes (§3.5 single-flight wait). Polls the durable
        /// record; the transfer engine commits each state edge, so a reader
        /// observes the transition without holding any transfer lock.
        fn wait_for_hydrated(
            &self,
            rk: &RelKey,
            deadline: std::time::Instant,
        ) -> Result<WaitOutcome, SyncError> {
            loop {
                match self.db.get_item(rk).map_err(se)?.map(|r| r.state) {
                    Some(ItemState::Hydrated | ItemState::Synced) => {
                        return Ok(WaitOutcome::Hydrated);
                    }
                    Some(ItemState::CorruptRemote) => return Ok(WaitOutcome::Corrupt),
                    // Still owned by the live transfer: keep waiting (bounded).
                    Some(ItemState::Downloading) => {
                        if std::time::Instant::now() >= deadline {
                            return Ok(WaitOutcome::Released);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(25));
                    }
                    // Any other (Stub / PendingDown / …): the owner released
                    // it without finishing — we take over and drive it.
                    _ => return Ok(WaitOutcome::Released),
                }
            }
        }

        /// Stages an `attest` journal entry for the current head of `rk`
        /// (§2.2 full v1 envelope; `vv` snapshots the verified version). The
        /// next publish cycle freezes and uploads it.
        fn stage_attest(&self, rk: &RelKey, record: &ItemRecord) -> Result<(), SyncError> {
            let key = bucket_key_for(rk, Kind::Original).map_err(se)?;
            let blake3 = record
                .blake3
                .clone()
                .ok_or_else(|| se("stage_attest: record has no blake3"))?;
            let entry = JournalEntry {
                v: rrcloud_core::journal::JOURNAL_VERSION,
                seq: 0, // allocated at freeze time (publisher contract)
                ts: now_unix(),
                device: self.db.device_id().clone(),
                op: Op::Attest,
                kind: Kind::Original,
                key,
                vv: record.vv.clone(),
                size: Some(record.size),
                blake3: Some(blake3),
                sem_hash: None,
                rating: None,
                color_label: None,
                content_id: record.content_id.clone(),
                w: None,
                h: None,
                mtime: Some(record.mtime_unix_ns.div_euclid(1_000_000_000)),
                from_key: None,
            };
            enqueue_entry(&self.db, &entry).map_err(se)?;
            Ok(())
        }

        /// §3.5 pin/unpin — sets the `pinned` flag on each named original,
        /// fanning a directory out to every item under it. Scaffold:
        /// unimplemented until the P2 green pass.
        pub fn pin_paths(&self, image_paths: &[PathBuf], pinned: bool) -> Result<usize, SyncError> {
            // Resolve each argument to the set of item relkeys it covers: a
            // file maps to its own relkey; a directory fans out to every
            // item whose local path is under it ("pin this folder offline",
            // §3.5). Dedupe so an overlapping file + folder argument counts
            // one item once.
            let mut targets: std::collections::HashSet<RelKey> = std::collections::HashSet::new();
            for arg in image_paths {
                if arg.is_dir() {
                    for (rk, record) in self.db.iter_items().map_err(se)? {
                        if record.deleted {
                            continue;
                        }
                        let local = local_target_path(&self.sync_root, &rk, record.kind);
                        if local.starts_with(arg) {
                            targets.insert(rk);
                        }
                    }
                } else if let Ok(rk) = relkey(arg, &self.sync_root)
                    && self.db.get_item(&rk).map_err(se)?.is_some()
                {
                    targets.insert(rk);
                }
            }

            let mut changed = 0usize;
            for rk in targets {
                let Some(record) = self.db.get_item(&rk).map_err(se)? else {
                    continue;
                };
                if record.pinned == pinned {
                    continue;
                }
                // State-preserving durable write (§3.5): CAS against the
                // observed state so a concurrent legal transition is not
                // stomped. A `StaleState` race just skips this item.
                if self
                    .db
                    .update_item(&rk, record.state, |r| r.pinned = pinned)
                    .is_ok()
                {
                    changed += 1;
                }
            }
            Ok(changed)
        }

        /// §3.5 LRU eviction pass using `settings.sync.cache_size_gb` as the
        /// resident-bytes budget. Scaffold: unimplemented until the P2 green
        /// pass.
        pub async fn run_evictor(
            &self,
            on_evicted: &mut dyn FnMut(&Path),
        ) -> Result<EvictionReport, SyncError> {
            let cache_gb = self
                .settings
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .cache_size_gb;
            let budget = (cache_gb as u64) << 30;
            self.run_evictor_with_budget(budget, on_evicted).await
        }

        /// §3.5 LRU eviction pass with an explicit `max_resident_bytes`
        /// budget — the attestation/read-back-gated demotion of
        /// least-recently-accessed non-pinned verified originals back to
        /// stubs. Scaffold: unimplemented until the P2 green pass.
        pub async fn run_evictor_with_budget(
            &self,
            max_resident_bytes: u64,
            on_evicted: &mut dyn FnMut(&Path),
        ) -> Result<EvictionReport, SyncError> {
            // Resident originals: items holding local bytes (`Hydrated`, or a
            // `Synced` original this device uploaded) — never stubs. Sidecars
            // are never stubbed (§3.5), so they never enter the budget.
            let mut candidates: Vec<(RelKey, ItemRecord, PathBuf)> = self
                .db
                .iter_items()
                .map_err(se)?
                .into_iter()
                .filter(|(_, r)| {
                    !r.deleted
                        && r.kind == Kind::Original
                        && matches!(r.state, ItemState::Hydrated | ItemState::Synced)
                })
                .map(|(rk, r)| {
                    let path = local_target_path(&self.sync_root, &rk, r.kind);
                    (rk, r, path)
                })
                .collect();

            // Least-recently-accessed first (eviction order, §3.5).
            candidates.sort_by_key(|(_, r, _)| r.last_access_unix);

            let mut report = EvictionReport::default();
            let mut resident: u64 = candidates.iter().map(|(_, r, _)| r.size).sum();

            for (rk, record, path) in candidates {
                if resident <= max_resident_bytes {
                    break;
                }
                // Pinned originals are never evicted (§3.5).
                if record.pinned {
                    report.kept_pinned.push(path);
                    continue;
                }
                // Upload-side integrity must hold before anything else (§2.4).
                if !record.verified_remote {
                    report.kept_unverified.push(path);
                    continue;
                }
                // The content-verified gate: an `attest` entry covers the
                // version, OR a one-time read-back re-hash confirms the
                // remote bytes. A mismatch is `corrupt_remote`; an
                // unreadable remote keeps the local copy — the "never evict
                // unverified bytes" invariant (§3.5).
                if !record.attested {
                    match self.readback_verify(&rk, &record).await? {
                        Readback::Confirmed => {}
                        Readback::Unverifiable => {
                            report.kept_unverified.push(path);
                            continue;
                        }
                        Readback::Mismatch => {
                            let _ = self.db.transition(
                                &rk,
                                record.state,
                                ItemState::CorruptRemote,
                                |_| {},
                            );
                            report.corrupt.push(path);
                            continue;
                        }
                    }
                }
                // Demote to a 0-byte stub: terminal transition, truncate the
                // file, restore the remote mtime so the thumbnail cache key
                // survives (§3.5).
                if self.evict_to_stub(&rk, &record, &path, on_evicted)? {
                    resident = resident.saturating_sub(record.size);
                    report.evicted.push(path);
                }
            }

            report.resident_bytes = resident;
            Ok(report)
        }

        /// Reads the remote original back in full and blake3-compares it
        /// against the journal head (§3.5 eviction read-back gate).
        async fn readback_verify(
            &self,
            rk: &RelKey,
            record: &ItemRecord,
        ) -> Result<Readback, SyncError> {
            let key = bucket_key_for(rk, Kind::Original).map_err(se)?;
            let s3 = self.s3_client();
            let output = match s3.get_object(&self.bucket, &key, None).await {
                Ok(o) => o,
                // A deleted / unreachable remote cannot be confirmed: keep
                // the only good copy (the local bytes).
                Err(_) => return Ok(Readback::Unverifiable),
            };
            let bytes = match output.body.collect().await {
                Ok(b) => b,
                Err(_) => return Ok(Readback::Unverifiable),
            };
            let actual = Blake3Hex::from_bytes(&bytes);
            match &record.blake3 {
                Some(expected) if &actual == expected => Ok(Readback::Confirmed),
                Some(_) => Ok(Readback::Mismatch),
                None => Ok(Readback::Unverifiable),
            }
        }

        /// Demotes one verified resident original back to a 0-byte stub:
        /// `Hydrated`/`Synced → Stub`, truncate the file, restore the remote
        /// mtime (§3.5 — keeps the thumbnail cache key stable). Returns
        /// `Ok(false)` when eviction is deferred because an existing cached
        /// smart preview predates the original's as-shot exposure record and
        /// cannot be refreshed within the active memory budget.
        fn evict_to_stub(
            &self,
            rk: &RelKey,
            record: &ItemRecord,
            path: &Path,
            on_evicted: &mut dyn FnMut(&Path),
        ) -> Result<bool, SyncError> {
            // §4.4: the stub keeps editing through its smart preview; bring an
            // older one up to the as-shot record while the original is still
            // here to compute it from, or defer eviction if refresh cannot run.
            match self.refresh_stale_proxy(path) {
                Ok(true) => {}
                Ok(false) => {
                    log::debug!(
                        "deferring eviction of {}: stale smart preview cannot be refreshed within memory budget",
                        path.display()
                    );
                    return Ok(false);
                }
                Err(e) => {
                    log::warn!(
                        "deferring eviction of {}: smart preview refresh failed: {e}",
                        path.display()
                    );
                    return Ok(false);
                }
            }
            self.db
                .transition(rk, record.state, ItemState::Stub, |_| {})
                .map_err(se)?;
            // The redb transition is the authoritative commit: the item is now
            // durably a `Stub`. Notify the caller's in-memory stub mirror here,
            // BEFORE the fallible truncate/mtime steps below, so a later failure
            // in this pass (e.g. a vanished local file) cannot leave redb/disk
            // ahead of the mirror. Otherwise already-demoted 0-byte stubs would
            // answer `is_stub()`/`is_cloud_placeholder()` false until restart and
            // every §3.5 guard site would read the placeholder as content.
            on_evicted(path);
            // Truncate in place (never a remove+recreate: the directory entry
            // and inode stay put under any concurrent reader).
            std::fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(path)
                .map_err(se)?;
            rrcloud_core::mtime::set_mtime_unix(
                path,
                record.mtime_unix_ns.div_euclid(1_000_000_000),
            )
            .map_err(se)?;
            Ok(true)
        }

        /// §3.5 thumb seeding — durable app-data store + hard-link into the
        /// webview thumbnail cache under the stub-path cache key. Scaffold:
        /// unimplemented until the P2 green pass.
        pub fn seed_thumbnail(
            &self,
            image_path: &Path,
            variant: ThumbVariant,
            jpeg_bytes: &[u8],
            cache_thumbnails_dir: &Path,
        ) -> Result<PathBuf, SyncError> {
            let suffix = variant.suffix();

            // 1. Durable app-data store: `app_data_dir/rrcloud/thumbs/` is
            //    the redb's own directory (`state_dir`, §3.6). The canonical
            //    name keys on the content identity when known — the `<content_id>`
            //    scheme of §1.2, used verbatim (it is already hex `blake3(file
            //    bytes)`, so it must NOT be re-hashed) so a move/rename reuses
            //    the content-keyed thumb — else on the stub's relkey (no
            //    content_id yet). This store is *not* the OS-clearable cache
            //    (§3.5 D1 fix).
            let store_dir = self.thumb_store_dir();
            std::fs::create_dir_all(&store_dir).map_err(se)?;
            let content_key = match relkey(image_path, &self.sync_root) {
                Ok(rk) => match self
                    .db
                    .get_item(&rk)
                    .map_err(se)?
                    .and_then(|r| r.content_id)
                {
                    // §1.2: the thumb store key IS the content_id (already a
                    // hex blake3 of the original bytes), not a re-hash of it.
                    Some(cid) => cid.as_str().to_string(),
                    None => Blake3Hex::from_bytes(rk.as_str().as_bytes())
                        .as_str()
                        .to_string(),
                },
                Err(_) => Blake3Hex::from_bytes(image_path.to_string_lossy().as_bytes())
                    .as_str()
                    .to_string(),
            };
            let durable = store_dir.join(format!("{content_key}_{suffix}.jpg"));
            let prev_med_len = if matches!(variant, ThumbVariant::Medium) {
                std::fs::metadata(&durable).map(|m| m.len()).unwrap_or(0)
            } else {
                0
            };
            std::fs::write(&durable, jpeg_bytes).map_err(se)?;
            if matches!(variant, ThumbVariant::Medium) {
                self.note_preview_bytes_delta(jpeg_bytes.len() as u64, prev_med_len);
            }

            // 2. Surface it to the webview under the grid's cache key.
            let linked = if matches!(variant, ThumbVariant::Medium) {
                let target =
                    self.compute_stub_thumb_cache_path(image_path, suffix, cache_thumbnails_dir)?;
                let parsed_cid = Blake3Hex::parse(content_key)
                    .map(|b| ContentId::from_blake3(&b))
                    .ok();
                rrcloud_core::transfer::with_medium_alias_lock(&target, || {
                    let p =
                        self.link_thumb_into_cache_at(&durable, &target, cache_thumbnails_dir)?;
                    if let Some(ref cid) = parsed_cid {
                        self.note_seeded_medium_alias_locked(cid, &p, image_path, true);
                    }
                    Ok::<PathBuf, SyncError>(p)
                })?
            } else {
                self.link_thumb_into_cache(&durable, image_path, suffix, cache_thumbnails_dir)?
            };
            Ok(linked)
        }

        /// The durable thumb store: `<state_dir>/thumbs`, next to the redb —
        /// the same directory the rrcloud-core cycles (the Android bridge's
        /// `pump_stub_thumbs`) fetch bucket thumbs into, keyed
        /// `<content_id>_<small|medium>.jpg`, so one store serves both.
        fn thumb_store_dir(&self) -> PathBuf {
            self.db
                .path()
                .parent()
                .unwrap_or(self.sync_root.as_path())
                .join("thumbs")
        }

        /// Hard-links (copy fallback) a durable thumb into
        /// `$APPCACHE/thumbnails/<hash>_<suffix>.jpg`, where `<hash>` is the
        /// exact cache key `generate_single_thumbnail_and_cache` looks up for
        /// `image_path`: path + mtime + the **current adjustments** (§3.5).
        /// Sidecars are never stubbed, so an edited cloud image has its real
        /// sidecar on disk; keying with empty adjustments would land the
        /// thumb under a key the grid never looks up (orphaned thumb,
        /// permanent cache miss). The asset-protocol scope and
        /// `tauri.conf.json` stay untouched. Returns the cache path.
        fn compute_stub_thumb_cache_path(
            &self,
            image_path: &Path,
            suffix: &str,
            cache_thumbnails_dir: &Path,
        ) -> Result<PathBuf, SyncError> {
            let path_str = image_path.to_string_lossy();
            let adjustments =
                crate::library::thumbnails::thumbnail_adjustments_key_bytes(&path_str);
            // The key also folds in the render settings (upstream's thumbnail
            // cache keys on them), so read the app's current settings; headless
            // / tests (no app handle) key on the defaults.
            let settings = crate::sync::global_manager()
                .and_then(|m| m.app.lock().unwrap_or_else(|e| e.into_inner()).clone())
                .and_then(|app| crate::app::settings::load_settings(app).ok())
                .unwrap_or_default();
            let hash = crate::library::thumbnails::compute_thumbnail_cache_hash(
                &path_str,
                &adjustments,
                &settings,
            )
            .ok_or_else(|| se("seed_thumbnail: cannot compute thumbnail cache key"))?;
            Ok(cache_thumbnails_dir.join(format!("{hash}_{suffix}.jpg")))
        }

        fn link_thumb_into_cache(
            &self,
            durable: &Path,
            image_path: &Path,
            suffix: &str,
            cache_thumbnails_dir: &Path,
        ) -> Result<PathBuf, SyncError> {
            let linked =
                self.compute_stub_thumb_cache_path(image_path, suffix, cache_thumbnails_dir)?;
            self.link_thumb_into_cache_at(durable, &linked, cache_thumbnails_dir)
        }

        fn link_thumb_into_cache_at(
            &self,
            durable: &Path,
            linked: &Path,
            cache_thumbnails_dir: &Path,
        ) -> Result<PathBuf, SyncError> {
            std::fs::create_dir_all(cache_thumbnails_dir).map_err(se)?;
            // Replace any stale link/file at the key first.
            let _ = std::fs::remove_file(linked);
            #[cfg(target_os = "android")]
            {
                // Android SELinux denies `hard_link` on `app_data_file`
                // (`avc: denied { link }`); copy directly to avoid kernel audit
                // denials on every stub thumbnail.
                std::fs::copy(durable, linked).map_err(se)?;
            }
            #[cfg(not(target_os = "android"))]
            {
                if std::fs::hard_link(durable, linked).is_err() {
                    // Cross-filesystem (desktop) — copy fallback (§3.5).
                    std::fs::copy(durable, linked).map_err(se)?;
                }
            }
            if let Ok(meta) = std::fs::metadata(linked) {
                crate::app::storage::record_thumbnail_write(meta.len());
            }
            Ok(linked.to_path_buf())
        }

        /// The stub record for `image_path`, if it is a live `Stub`
        /// original, with the content identity its bucket thumbs are keyed
        /// by. `None` for anything else (not tracked, deleted, hydrated,
        /// no known content identity).
        fn stub_content_id_for(&self, image_path: &Path) -> Option<ContentId> {
            let rk = relkey(image_path, &self.sync_root).ok()?;
            let record = self.db.get_item(&rk).ok().flatten()?;
            if record.deleted || record.state != ItemState::Stub || record.kind != Kind::Original {
                return None;
            }
            tracked_content_id(&record)
        }

        pub(crate) fn stub_recorded_dimensions(&self, image_path: &Path) -> Option<(u32, u32)> {
            let rk = relkey(image_path, &self.sync_root).ok()?;
            let record = self.db.get_item(&rk).ok().flatten()?;
            if record.deleted
                || !Self::has_placeholder_disk_shape(
                    record.state,
                    record.size,
                    Self::local_file_len(image_path),
                )
                || record.kind != Kind::Original
            {
                return None;
            }
            if let Some(dims) = record.w.zip(record.h).filter(|&(w, h)| w > 0 && h > 0) {
                return Some(dims);
            }
            let cid = tracked_content_id(&record)?;
            self.resolve_record_dims(&rk, &record, &cid)
        }

        pub fn touch_stub_medium_thumb(&self, image_path: &Path) {
            let Some(cid) = self.stub_content_id_for(image_path) else {
                return;
            };
            let thumbs = self.thumb_store_dir();
            let previews = self.preview_store_dir();
            for durable in [
                stub_thumb_path(&thumbs, &cid, ThumbSize::Medium),
                stub_thumb_path(&previews, &cid, ThumbSize::Medium),
            ] {
                if durable.is_file() {
                    let _ = rrcloud_core::mtime::set_mtime(&durable, std::time::SystemTime::now());
                    break;
                }
            }
        }

        /// Links the durable `_small` (and, when resident, `_medium`) thumbs of
        /// the stub at `image_path` into the webview cache (§3.5). Small grid
        /// thumbnails seed independently of `_medium.jpg` so a full or zero
        /// `preview_budget_gb` never blanks grid tiles or triggers repeated
        /// medium-thumbnail downloads.
        pub fn link_stub_thumbs_into_cache_with(
            &self,
            image_path: &Path,
            cache_thumbnails_dir: &Path,
            force_regenerate: bool,
        ) -> Option<(PathBuf, PathBuf, Option<u64>)> {
            let cid = self.stub_content_id_for(image_path)?;
            let thumbs = self.thumb_store_dir();
            let previews = self.preview_store_dir();
            let durable_small = [
                stub_thumb_path(&thumbs, &cid, ThumbSize::Small),
                stub_thumb_path(&previews, &cid, ThumbSize::Small),
            ]
            .into_iter()
            .find(|p| p.is_file())?;

            let small_target = self
                .compute_stub_thumb_cache_path(
                    image_path,
                    ThumbVariant::Small.suffix(),
                    cache_thumbnails_dir,
                )
                .ok()?;
            let small_linked = if !force_regenerate && small_target.is_file() {
                crate::app::storage::mark_used(&small_target);
                small_target
            } else {
                match self.link_thumb_into_cache(
                    &durable_small,
                    image_path,
                    ThumbVariant::Small.suffix(),
                    cache_thumbnails_dir,
                ) {
                    Ok(p) => p,
                    Err(e) => {
                        log::warn!("stub thumbs: link {}: {e}", durable_small.display());
                        return None;
                    }
                }
            };

            let durable_medium = [
                stub_thumb_path(&thumbs, &cid, ThumbSize::Medium),
                stub_thumb_path(&previews, &cid, ThumbSize::Medium),
            ]
            .into_iter()
            .find(|p| p.is_file());

            let (medium_linked, medium_generation) = match durable_medium {
                Some(med) => {
                    let _ = rrcloud_core::mtime::set_mtime(&med, std::time::SystemTime::now());
                    match self.compute_stub_thumb_cache_path(
                        image_path,
                        ThumbVariant::Medium.suffix(),
                        cache_thumbnails_dir,
                    ) {
                        Ok(target) => {
                            rrcloud_core::transfer::with_medium_alias_lock(&target, || {
                                if !force_regenerate && target.is_file() {
                                    crate::app::storage::mark_used(&target);
                                    let generation = self.note_seeded_medium_alias_locked(
                                        &cid, &target, image_path, false,
                                    );
                                    (target.clone(), Some(generation))
                                } else {
                                    match self.link_thumb_into_cache_at(
                                        &med,
                                        &target,
                                        cache_thumbnails_dir,
                                    ) {
                                        Ok(p) => {
                                            let generation = self.note_seeded_medium_alias_locked(
                                                &cid, &p, image_path, true,
                                            );
                                            (p, Some(generation))
                                        }
                                        Err(e) => {
                                            log::warn!("stub thumbs: link {}: {e}", med.display());
                                            (small_linked.clone(), None)
                                        }
                                    }
                                }
                            })
                        }
                        Err(e) => {
                            log::warn!("stub thumbs: key {}: {e}", med.display());
                            (small_linked.clone(), None)
                        }
                    }
                }
                None => (small_linked.clone(), None),
            };

            Some((small_linked, medium_linked, medium_generation))
        }

        /// Fetches the bucket thumbs for the stub at `image_path` into the
        /// durable store right now (§3.5 on-demand path, called from the
        /// thumbnail worker threads for stubs on screen). An unpinned stub
        /// gets only its `_small.jpg` grid tile here: that tile is outside
        /// `preview_budget_gb`, so a grid miss needs no budget decision — and
        /// therefore no scan of the two preview directories, which scrolling
        /// a large library would otherwise repeat for every miss. Its
        /// `_medium.jpg` counts toward the budget and is left to the paths
        /// that admit against it: the cycle's `pump_stub_thumbs_budgeted`
        /// and Quick Cull's [`Self::stub_medium_thumb_bytes`]. A pinned stub
        /// is always admitted (its thumbs are never evicted), so it fetches
        /// both.
        pub fn fetch_stub_thumbs_blocking(
            &self,
            image_path: &Path,
        ) -> Result<ThumbFetch, SyncError> {
            let rk = relkey(image_path, &self.sync_root).map_err(se)?;
            let Some(record) = self.db.get_item(&rk).map_err(se)? else {
                return Err(se("fetch_stub_thumbs: not a tracked stub"));
            };
            if record.deleted || record.state != ItemState::Stub || record.kind != Kind::Original {
                return Err(se("fetch_stub_thumbs: not a stub original"));
            }
            let Some(cid) = tracked_content_id(&record) else {
                return Err(se("fetch_stub_thumbs: not a stub with a known content id"));
            };
            let store = self.thumb_store_dir();
            // The importing client leaves its own medium tile under
            // `previews/` (one `is_file`, not a directory scan). The engine
            // fetch only looks in `thumbs/`, so without this check a pinned
            // stub whose small tile was missing downloaded a second medium
            // copy there, and being pinned neither copy was ever evicted
            // (PR 68 review; the cycle's pump checks both directories too).
            let allow_medium = record.pinned
                && !stub_thumb_path(&self.preview_store_dir(), &cid, ThumbSize::Medium).is_file();
            if !allow_medium && stub_small_thumb_present(&store, &cid) {
                return Ok(ThumbFetch::Present);
            }
            let store_med = stub_thumb_path(&store, &cid, ThumbSize::Medium);
            let had_medium = allow_medium && store_med.is_file();
            // Bounded, unlike the cycle client: this runs on a thumbnail
            // worker thread while the grid is on screen, and an unreachable
            // endpoint must cost a visible tile seconds, not a hung worker.
            let mut s3_config = self.s3_client().config().clone();
            s3_config.connect_timeout = Some(std::time::Duration::from_secs(10));
            s3_config.request_timeout = Some(std::time::Duration::from_secs(30));
            let bucket = self.bucket.clone();
            let store_dl = store.clone();
            let cid_dl = cid.clone();
            let res = run_blocking(async move {
                let s3 = S3Client::new(s3_config).map_err(se)?;
                if allow_medium {
                    fetch_stub_thumbs(&s3, &bucket, &store_dl, &cid_dl)
                        .await
                        .map_err(se)
                } else {
                    fetch_stub_small_thumb(&s3, &bucket, &store_dl, &cid_dl)
                        .await
                        .map_err(se)
                }
            });
            if allow_medium
                && !had_medium
                && let Ok(meta) = std::fs::metadata(&store_med)
                && meta.is_file()
            {
                self.note_preview_bytes_delta(meta.len(), 0);
                self.enforce_preview_budget_on_open(&cid);
            }
            res
        }

        /// Reads the durable `_medium.jpg` thumbnail for the stub at
        /// `image_path` (fetching it on demand from S3 if absent). Returns
        /// `None` when not a stub or when no bucket thumbnail is published.
        ///
        /// A read from either store directory stamps the file's mtime with
        /// now, as [`Self::proxy_handle`] does for a smart preview:
        /// `evict_preview_store` orders medium thumbs by mtime, so without
        /// the stamp a tile viewed over and over in Quick Cull kept its
        /// download time, was evicted ahead of newer tiles nobody had
        /// opened, and cost another GET on the next visit (PR 68 review).
        pub fn stub_medium_thumb_bytes(&self, image_path: &Path) -> Option<Vec<u8>> {
            let cid = self.stub_content_id_for(image_path)?;
            let store = self.thumb_store_dir();
            let medium = stub_thumb_path(&store, &cid, ThumbSize::Medium);
            let preview_med = stub_thumb_path(&self.preview_store_dir(), &cid, ThumbSize::Medium);
            for durable in [&medium, &preview_med] {
                if let Ok(bytes) = std::fs::read(durable)
                    && !bytes.is_empty()
                {
                    let _ = rrcloud_core::mtime::set_mtime(durable, std::time::SystemTime::now());
                    return Some(bytes);
                }
            }
            let mut s3_config = self.s3_client().config().clone();
            s3_config.connect_timeout = Some(std::time::Duration::from_secs(10));
            s3_config.request_timeout = Some(std::time::Duration::from_secs(30));
            let bucket = self.bucket.clone();
            let store_dl = store.clone();
            let cid_dl = cid.clone();
            match run_blocking(async move {
                let s3 = S3Client::new(s3_config).map_err(se)?;
                fetch_stub_medium_thumb(&s3, &bucket, &store_dl, &cid_dl)
                    .await
                    .map_err(se)
            }) {
                Ok(ThumbFetch::Fetched) => {
                    let bytes = std::fs::read(&medium).ok().filter(|b| !b.is_empty());
                    if let Some(ref b) = bytes {
                        self.note_preview_bytes_delta(b.len() as u64, 0);
                    }
                    self.enforce_preview_budget_on_open(&cid);
                    bytes
                }
                Ok(ThumbFetch::Present) => {
                    self.enforce_preview_budget_on_open(&cid);
                    std::fs::read(&medium).ok().filter(|b| !b.is_empty())
                }
                Ok(ThumbFetch::NotPublished | ThumbFetch::Throttled) => None,
                Err(e) => {
                    log::debug!("stub thumbs: {}: {e}", image_path.display());
                    None
                }
            }
        }

        /// The absolute local paths of every durable `ItemState::Stub`
        /// original record (§3.5). `configure`/`open` call this to rebuild the
        /// manager's in-memory `stub_set` mirror on process start, so a stub
        /// persisted by a previous run is recognized again. Without it,
        /// `is_stub`/`is_cloud_placeholder` answer `false` for every persisted
        /// stub after a restart and every §3.5 guard site reads (or copies)
        /// the 0-byte stub as content — the "mirror of redb" the doc promises
        /// is only ever written in-process, never read back on load.
        /// The record states whose local target is not the real bytes: a
        /// 0-byte placeholder, or nothing yet. `Stub` is the evicted or
        /// never-fetched original; `PendingDown` / `Downloading` are journal-
        /// applied originals the §3.5 policy has not settled or whose
        /// transfer is in flight. All three must read as cloud placeholders
        /// at the guard sites, or a load between the journal apply and the
        /// policy pass hands an empty file to the RAW decoder ("No decoder
        /// found", seen on the tablet 2026-10-18, issue #37).
        pub(super) fn placeholder_state(state: ItemState) -> bool {
            matches!(
                state,
                ItemState::Stub | ItemState::PendingDown | ItemState::Downloading
            )
        }

        pub(super) fn local_file_len(path: &Path) -> Option<u64> {
            std::fs::metadata(path)
                .ok()
                .filter(|m| m.is_file())
                .map(|m| m.len())
        }

        pub(super) fn has_placeholder_disk_shape(
            state: ItemState,
            record_size: u64,
            local_len: Option<u64>,
        ) -> bool {
            match local_len {
                Some(0) => {
                    Self::placeholder_state(state)
                        || (record_size > 0
                            && matches!(state, ItemState::Hydrated | ItemState::Synced))
                }
                None => Self::placeholder_state(state),
                Some(_) => false,
            }
        }

        pub fn stub_paths(&self) -> Result<Vec<PathBuf>, SyncError> {
            let mut out = Vec::new();
            for (rk, record) in self.db.iter_items().map_err(se)? {
                if record.deleted || record.kind != Kind::Original {
                    continue;
                }
                let path = local_target_path(&self.sync_root, &rk, record.kind);
                if Self::has_placeholder_disk_shape(
                    record.state,
                    record.size,
                    Self::local_file_len(&path),
                ) {
                    out.push(path);
                }
            }
            Ok(out)
        }

        /// The §3.5 client download POLICY (unpinned `PendingDown` originals
        /// become 0-byte cloud stubs that hydrate on demand), run AFTER poll
        /// and BEFORE `pump_downloads` in the cycle. The policy itself — the
        /// candidate rules, the CAS commit, the never-truncate guard — is
        /// `rrcloud_core::transfer::stub_pending_originals`, shared with the
        /// Android bridge cycle so both clients stub identically; this is only
        /// the desktop call site.
        pub fn stub_pending_originals(&self, cancel: &CancelFlag) -> Result<usize, SyncError> {
            // Delegates to the shared core policy so the desktop app cycle and
            // the Android `rrcloud_core::android` bridge cycle stub received
            // originals identically (single source of truth, §3.5).
            rrcloud_core::transfer::stub_pending_originals_bounded(
                &self.db,
                &self.sync_root,
                cancel,
            )
            .map_err(se)
        }

        /// Read-only query of an item's current state as a snake_case string
        /// (§3.8 badge / test observability). Not part of the §3.5 mutation
        /// surface, so it is implemented rather than scaffolded.
        pub fn item_sync_state(&self, image_path: &Path) -> Option<String> {
            let rk = relkey(image_path, &self.sync_root).ok()?;
            let record = self.db.get_item(&rk).ok().flatten()?;
            if record.deleted {
                return None;
            }
            Some(item_state_ui(record.state).to_string())
        }

        /// The full `absolute-path -> ui-state` map for every live (non-deleted)
        /// item this device knows about — the snapshot the §3.8 live
        /// `sync-item-state` batch is diffed from (see
        /// [`super::SyncManager::publish_sync_events`]). Keyed by absolute path
        /// (what the grid's per-item badge looks up), valued in the same UI
        /// vocabulary as [`item_state_ui`] / [`Self::item_sync_state`].
        pub fn item_state_map(&self) -> std::collections::HashMap<String, String> {
            let mut out = std::collections::HashMap::new();
            let items = match self.db.iter_items() {
                Ok(items) => items,
                Err(e) => {
                    log::warn!("sync: iter_items for item_state_map: {e}");
                    return out;
                }
            };
            for (rk, record) in items {
                if record.deleted {
                    continue;
                }
                let path = item_local_path(&self.sync_root, &rk);
                out.insert(
                    path.to_string_lossy().into_owned(),
                    item_state_ui(record.state).to_string(),
                );
            }
            out
        }

        // ---- §3.8 control-surface helpers (U8 command layer) ------------

        /// This device's registry id (§2.10), as a string.
        pub fn device_id(&self) -> String {
            self.db.device_id().to_string()
        }

        /// A cheap, local view of the device fleet for the settings panel:
        /// this device plus every peer this device has applied a journal
        /// from (the redb cursor table, §2.3), ascending by id. No network —
        /// the status path never blocks on a registry round-trip, so the
        /// remote `last_seen` / `retired` facts are left at their defaults
        /// (a richer view is a future async panel refresh, not the snapshot).
        pub fn peer_devices(&self) -> Vec<PeerDevice> {
            let own = self.db.device_id().to_string();
            let mut ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
            ids.insert(own.clone());
            if let Ok(cursors) = self.db.iter_cursors() {
                for (device, _) in cursors {
                    ids.insert(device.to_string());
                }
            }
            ids.into_iter()
                .map(|id| PeerDevice {
                    is_self: id == own,
                    device_id: id,
                    last_seen_unix: 0,
                    retired: false,
                })
                .collect()
        }

        /// §2.7 "Recently Deleted": the tombstoned item records, projected
        /// to the webview DTO (ascending by relkey, as the engine lists them).
        pub fn recently_deleted(&self) -> Result<Vec<RecentlyDeleted>, SyncError> {
            let mut out = Vec::new();
            for (rk, record) in engine_recently_deleted(&self.db).map_err(se)? {
                out.push(RecentlyDeleted {
                    path: item_local_path(&self.sync_root, &rk)
                        .to_string_lossy()
                        .into_owned(),
                    relkey: rk.as_str().to_string(),
                    deleted_unix: record.head_ts.unwrap_or(0),
                });
            }
            Ok(out)
        }

        /// §2.7 restore: un-hides every tombstoned item of `image` and
        /// re-queues it, returning the local paths restored.
        pub fn restore(&self, image_path: &Path) -> Result<Vec<PathBuf>, SyncError> {
            let image = relkey(image_path, &self.sync_root).map_err(se)?;
            let restored = restore_item(&self.db, &image).map_err(se)?;
            Ok(restored
                .iter()
                .map(|rk| item_local_path(&self.sync_root, rk))
                .collect())
        }

        /// §2.6 conflict resolution from the UI. P1 `converge` resolves
        /// concurrent versions automatically — the version-vector winner
        /// stays live and the loser materializes as a `-conflict` copy — so
        /// an item is normally never parked in `Conflict`. This drives the
        /// local pick only when a record *is* in `Conflict` (keep the winner
        /// → fetch it; keep the local loser → re-admit it as a fresh
        /// version); a path with no parked conflict is a clean no-op.
        pub fn resolve_conflict(
            &self,
            image_path: &Path,
            keep: ConflictKeep,
        ) -> Result<(), SyncError> {
            let rk = relkey(image_path, &self.sync_root).map_err(se)?;
            let Some(record) = self.db.get_item(&rk).map_err(se)? else {
                return Ok(());
            };
            if record.state != ItemState::Conflict {
                return Ok(());
            }
            let target = match keep {
                ConflictKeep::Winner => ItemState::PendingDown,
                ConflictKeep::Copy => ItemState::Dirty,
            };
            self.db
                .transition(&rk, ItemState::Conflict, target, |_| {})
                .map_err(se)?;
            Ok(())
        }

        /// "Free up space" for the named paths (§3.5): evict each resolved,
        /// verified, non-pinned resident original back to a 0-byte stub,
        /// ignoring the LRU budget. Honors the same "never evict unverified
        /// bytes" gate as [`Self::run_evictor_with_budget`] (`verified_remote`
        /// plus an `attest` or a one-time read-back re-hash; a mismatch routes
        /// to `CorruptRemote` and is never evicted). `on_evicted` fires as
        /// each stub commits so the caller's mirror never trails redb/disk.
        /// Returns the number demoted.
        pub fn evict_paths(
            &self,
            image_paths: &[PathBuf],
            on_evicted: &mut dyn FnMut(&Path),
        ) -> Result<usize, SyncError> {
            // Resolve args to target relkeys (file → own; directory → fan-out),
            // exactly as `pin_paths` does.
            let mut targets: std::collections::HashSet<RelKey> = std::collections::HashSet::new();
            for arg in image_paths {
                if arg.is_dir() {
                    for (rk, record) in self.db.iter_items().map_err(se)? {
                        if record.deleted {
                            continue;
                        }
                        let local = local_target_path(&self.sync_root, &rk, record.kind);
                        if local.starts_with(arg) {
                            targets.insert(rk);
                        }
                    }
                } else if let Ok(rk) = relkey(arg, &self.sync_root)
                    && self.db.get_item(&rk).map_err(se)?.is_some()
                {
                    targets.insert(rk);
                }
            }

            let mut demoted = 0usize;
            for rk in targets {
                let Some(record) = self.db.get_item(&rk).map_err(se)? else {
                    continue;
                };
                // Only resident originals can be freed (sidecars are never
                // stubbed, §3.5); a stub / in-flight item is skipped.
                if record.deleted
                    || record.kind != Kind::Original
                    || !matches!(record.state, ItemState::Hydrated | ItemState::Synced)
                {
                    continue;
                }
                // Pinned originals are never evicted (§3.5).
                if record.pinned {
                    continue;
                }
                // Upload-side integrity must hold first (§2.4).
                if !record.verified_remote {
                    continue;
                }
                // Content-verified gate: an `attest` covers the version, else
                // a one-time ranged read-back re-hash confirms the remote
                // bytes. A mismatch is `corrupt_remote`; an unreadable remote
                // keeps the local copy (the "never evict unverified bytes"
                // invariant, §3.5).
                if !record.attested {
                    match self.readback_verify_blocking(&rk, &record)? {
                        Readback::Confirmed => {}
                        Readback::Unverifiable => continue,
                        Readback::Mismatch => {
                            let _ = self.db.transition(
                                &rk,
                                record.state,
                                ItemState::CorruptRemote,
                                |_| {},
                            );
                            continue;
                        }
                    }
                }
                let path = local_target_path(&self.sync_root, &rk, record.kind);
                if self.evict_to_stub(&rk, &record, &path, on_evicted)? {
                    demoted += 1;
                }
            }
            Ok(demoted)
        }

        /// Synchronous wrapper over the async eviction read-back (§3.5): runs
        /// a full GET + blake3 re-hash on a dedicated-thread runtime, so
        /// the synchronous "free up space" path need not itself be `async`
        /// (mirroring how [`Configured::hydrate`] drives its download).
        fn readback_verify_blocking(
            &self,
            rk: &RelKey,
            record: &ItemRecord,
        ) -> Result<Readback, SyncError> {
            let s3 = self.s3_client();
            let bucket = self.bucket.clone();
            let rk = rk.clone();
            let expected = record.blake3.clone();
            run_blocking(async move {
                let key = bucket_key_for(&rk, Kind::Original).map_err(se)?;
                let output = match s3.get_object(&bucket, &key, None).await {
                    Ok(o) => o,
                    Err(_) => return Ok(Readback::Unverifiable),
                };
                let bytes = match output.body.collect().await {
                    Ok(b) => b,
                    Err(_) => return Ok(Readback::Unverifiable),
                };
                let actual = Blake3Hex::from_bytes(&bytes);
                Ok(match expected {
                    Some(e) if actual == e => Readback::Confirmed,
                    Some(_) => Readback::Mismatch,
                    None => Readback::Unverifiable,
                })
            })
        }

        /// §2.10 retire a device from the shared registry — the settings
        /// device panel's action. The panel hands ids straight from the
        /// registry, which are canonical UUIDv4s (the typed
        /// [`compact::retire_device`](rrcloud_core::compact::retire_device)
        /// path). Retirement is a single idempotent PUT of the device's
        /// `.retired` marker, so an id that is not a canonical device id (a
        /// stale or hand-entered value) still marks retirement via a direct
        /// PUT at its marker key rather than hard-failing the action.
        pub async fn retire_device(&self, device_id: &str) -> Result<(), SyncError> {
            let s3 = self.s3_client();
            match DeviceId::new(device_id.to_string()) {
                Ok(did) => rrcloud_core::compact::retire_device(s3.as_ref(), &self.bucket, &did)
                    .await
                    .map_err(se),
                Err(_) => {
                    let key = format!(
                        "{}devices/{device_id}.retired",
                        rrcloud_core::keys::CONTROL_PREFIX
                    );
                    // Empty marker body. `Default::default()` yields an empty
                    // `bytes::Bytes` (a dev-only dependency here, so it is not
                    // named) inferred from `put_object`'s signature.
                    s3.put_object(
                        &self.bucket,
                        &key,
                        Default::default(),
                        &rrcloud_core::s3::PutObjectOptions::default(),
                    )
                    .await
                    .map(|_| ())
                    .map_err(se)
                }
            }
        }

        /// §3.5 "Verify library" reconcile: re-advertises any
        /// wholeness-violating tombstoned items (the `repaired` tally) **and**
        /// re-checks local-vs-remote facts for every live original the engine
        /// believes is backed, so the report is not a fabricated clean bill.
        ///
        /// For each such original it `HEAD`s the remote blob:
        /// - a `NoSuchKey` (the remote no longer holds it) counts as `missing`;
        /// - a present blob whose byte length disagrees with the verified size
        ///   counts as `corrupt` (a read-back discrepancy the §2.4 verify gate
        ///   would flag);
        /// - an original already parked in the `corrupt_remote` lane counts as
        ///   `corrupt` without a round-trip.
        ///
        /// The reconcile re-queues locally and re-advertised versions upload on
        /// the next cycle; the HEAD pass is read-only (it reports, it does not
        /// mutate state here).
        pub async fn verify_library(&self) -> Result<VerifyReport, SyncError> {
            // Local wholeness reconcile first (re-advertise half-deleted shapes).
            let repaired = reconcile_wholeness(&self.db, &mut ()).map_err(se)?.len();

            let mut checked = 0usize;
            let mut missing = 0usize;
            let mut corrupt = 0usize;
            for (rel, rec) in self.db.iter_items().map_err(se)? {
                if rec.kind != Kind::Original || rec.deleted {
                    continue;
                }
                checked += 1;
                // An original already flagged corrupt_remote (§2.4) is corrupt
                // without a round-trip.
                if rec.state == ItemState::CorruptRemote {
                    corrupt += 1;
                    continue;
                }
                // Only originals the engine treats as remotely backed are
                // checkable; a purely-local Dirty/Queued original has no remote
                // fact to verify yet.
                let backed = rec.verified_remote
                    || matches!(
                        rec.state,
                        ItemState::Synced
                            | ItemState::Hydrated
                            | ItemState::Stub
                            | ItemState::PendingDown
                    );
                if !backed {
                    continue;
                }
                let key = bucket_key_for(&rel, Kind::Original).map_err(se)?;
                let s3 = self.s3_client();
                match s3.head_object(&self.bucket, &key).await {
                    Ok(head) => {
                        // A present blob whose length no longer matches the
                        // verified size is a read-back discrepancy.
                        if rec.size > 0 && head.content_length != rec.size {
                            corrupt += 1;
                        }
                    }
                    Err(e) if e.is_no_such_key() => missing += 1,
                    Err(e) => return Err(se(e)),
                }
            }
            Ok(VerifyReport {
                checked,
                repaired,
                missing,
                corrupt,
            })
        }

        /// Lazily resolves the §2.4 backend profile: the persisted value if
        /// present, else a one-shot digest probe (persisted by the probe).
        async fn ensure_backend(&self) -> Result<BackendProfile, SyncError> {
            let force_reprobe = self.force_reprobe_backend.load(Ordering::SeqCst);
            if !force_reprobe
                && let Some(b) = *self
                    .backend
                    .lock()
                    .map_err(|_| se("backend lock poisoned"))?
            {
                return Ok(b);
            }
            let s3 = self.s3_client();
            let profile = if force_reprobe {
                probe_backend(&self.db, s3.as_ref(), &self.bucket)
                    .await
                    .map_err(se)?
            } else {
                match stored_backend_profile(&self.db).map_err(se)? {
                    Some(b) => b,
                    None => probe_backend(&self.db, s3.as_ref(), &self.bucket)
                        .await
                        .map_err(se)?,
                }
            };
            self.force_reprobe_backend.store(false, Ordering::SeqCst);
            *self
                .backend
                .lock()
                .map_err(|_| se("backend lock poisoned"))? = Some(profile);
            Ok(profile)
        }

        fn transfer_cfg(&self, backend: BackendProfile) -> TransferConfig {
            TransferConfig::new(self.bucket.clone(), self.sync_root.clone(), backend)
        }

        /// The upload half of a cycle (§3.3): admit quiesced-dirty items,
        /// pump the upload queue, then publish the staged journal.
        /// Upload lane: admit, pump, then publish whatever got staged.
        /// Returns the number uploaded and the first per-item failure, if
        /// any. A per-item failure (one flaky PUT, or a queued original whose
        /// file is gone from disk) no longer aborts before `publish_pending`:
        /// the items that DID upload are still advertised, and the caller
        /// keeps going. Before this, one such item made every cycle fail
        /// here, so the inbound poll never ran again and photos other devices
        /// synced never got a record on this device (seen on a Pixel,
        /// 2026-12-02: a vanished `take7_pos.dng` stranded `_DSC0011.NEF`).
        /// This is the bridge's bounded cycle's existing behaviour
        /// (`rrcloud_core::android::bridge`, P5 review round 0).
        async fn drain_uploads(
            &self,
            cfg: &TransferConfig,
            cancel: &CancelFlag,
        ) -> Result<(usize, Option<String>), SyncError> {
            // P1 admission policy: quiesce every dirty item (§3.7 debounce
            // lives in the frontend flush hints, not modeled here yet).
            admit_pending(&self.db, |_, _| true).map_err(se)?;
            let s3 = self.s3_client();
            let summary = pump_uploads(&self.db, s3.as_ref(), cfg, TRANSFER_CONCURRENCY, cancel)
                .await
                .map_err(se)?;
            for (relkey, err) in &summary.failed {
                log::warn!("upload failed for {relkey}: {err}");
            }
            let first_failure = summary
                .failed
                .into_iter()
                .next()
                .map(|(relkey, err)| format!("upload failed for {relkey}: {err}"));
            publish_pending(&self.db, s3.as_ref(), &self.bucket)
                .await
                .map_err(se)?;
            Ok((summary.completed.len(), first_failure))
        }

        /// One full sync cycle to quiescence (§3.3): upload lane, inbound
        /// journal poll and apply, then download queue. Checks `cancel`
        /// between lanes/items so [`super::SyncManager::release_for_background`]
        /// can yield `state.redb` promptly when the app moves to background.
        pub async fn run_cycle_with_cancel(
            &self,
            cancel: &CancelFlag,
        ) -> Result<SyncStatus, SyncError> {
            // Enforce local `preview_budget_gb` ahead of any network step so a
            // reduced budget reclaims local disk space even when offline or
            // when `ensure_backend` cannot reach the remote.
            self.enforce_preview_budget(None);
            let backend = self.ensure_backend().await?;
            if cancel.is_cancelled() {
                return Ok(self.status_snapshot(0, 0));
            }
            let cfg = self.transfer_cfg(backend);

            // A per-item upload failure is held until the end of the cycle
            // (see `drain_uploads`): every later lane still runs.
            let (uploaded, mut first_error) = self.drain_uploads(&cfg, cancel).await?;
            if cancel.is_cancelled() {
                return match first_error {
                    Some(e) => Err(SyncError::msg(e)),
                    None => Ok(self.status_snapshot(uploaded, 0)),
                };
            }

            // §4.3 importing-client generation: once the upload lane has
            // drained (so the considered originals are fully backed up), build
            // smart previews for a bounded number of `Synced` originals that do
            // not have one yet. Best-effort: never fails the cycle.
            self.generate_pending_proxies(PROXY_BACKFILL_PER_CYCLE);
            if cancel.is_cancelled() {
                return match first_error {
                    Some(e) => Err(SyncError::msg(e)),
                    None => Ok(self.status_snapshot(uploaded, 0)),
                };
            }

            // Inbound journal + §2.3 manifest catch-up: poll through a fresh
            // EngineConsumer applying under the §2.6 unified rule, merging any
            // gapped peer's manifest and re-polling once so compacted peer
            // journals never strand a client (no byte transfers — the pump
            // below moves bytes).
            let catch_up = {
                let mut events = ();
                let mut consumer =
                    EngineConsumer::new(&self.db, self.sync_root.clone(), &mut events)
                        .map_err(se)?;
                let s3 = self.s3_client();
                poll_and_catch_up_with_cancel(
                    &self.db,
                    s3.as_ref(),
                    &self.bucket,
                    &mut consumer,
                    cancel,
                )
                .await
                .map_err(se)?
            };
            if let Some(err) = catch_up.log_outcomes() {
                first_error.get_or_insert(err);
            }
            if cancel.is_cancelled() {
                return match first_error {
                    Some(e) => Err(SyncError::msg(e)),
                    None => Ok(self.status_snapshot(uploaded, 0)),
                };
            }

            // §3.5 download policy: turn the remote-only originals the poll just
            // learned about into browsable cloud stubs (0-byte placeholders that
            // hydrate on demand) instead of eagerly downloading them. Runs before
            // pump_downloads, which is then left only sidecars + pinned items.
            // If the stub pass errors (real redb failure) or is cancelled
            // mid-pass, exit BEFORE pump_downloads so remaining PendingDown
            // originals are never eagerly downloaded in full.
            if let Err(e) = self.stub_pending_originals(cancel) {
                log::warn!("stub_pending_originals: {e}");
                let err = first_error.unwrap_or_else(|| format!("stub pass failed: {e}"));
                return Err(SyncError::msg(err));
            }
            if cancel.is_cancelled() {
                return match first_error {
                    Some(e) => Err(SyncError::msg(e)),
                    None => Ok(self.status_snapshot(uploaded, 0)),
                };
            }

            // Self-heal record/disk drift (a Stub record over the full
            // verified bytes, or a Hydrated record over an empty file) left by
            // cycles that overlapped before the shared cycle lock existed.
            self.repair_stub_state_drift(cancel);
            if cancel.is_cancelled() {
                return match first_error {
                    Some(e) => Err(SyncError::msg(e)),
                    None => Ok(self.status_snapshot(uploaded, 0)),
                };
            }

            // One-time §2.2 earliest-mtime backfill: originals this device
            // converged before that rule existed take the earliest mtime the
            // bucket's puts carry for the same bytes, and their stubs/files
            // are re-stamped so the library sorts by the real date.
            self.backfill_earliest_mtimes().await;
            if cancel.is_cancelled() {
                return match first_error {
                    Some(e) => Err(SyncError::msg(e)),
                    None => Ok(self.status_snapshot(uploaded, 0)),
                };
            }

            // §2.9 albums/presets meta lane: upload dirty meta documents and
            // apply any converged remote meta head. A no-op when no meta work
            // is pending, so cycles on devices that never touched
            // albums/presets are unaffected.
            self.sync_meta_documents(&cfg).await?;
            if cancel.is_cancelled() {
                return match first_error {
                    Some(e) => Err(SyncError::msg(e)),
                    None => Ok(self.status_snapshot(uploaded, 0)),
                };
            }

            let s3 = self.s3_client();
            let down = pump_downloads(&self.db, s3.as_ref(), &cfg, TRANSFER_CONCURRENCY, cancel)
                .await
                .map_err(se)?;
            if let Some((relkey, err)) = down.failed.into_iter().next() {
                first_error.get_or_insert(format!("download failed for {relkey}: {err}"));
            }

            // §3.5 stub thumbnails: fetch the worker-generated `_small` /
            // `_medium` JPEGs for a bounded number of stubs into the durable
            // thumb store, so received photos get their picture (under the
            // cloud badge) without being opened. Best-effort: a failure here
            // never fails the cycle — the next one retries, and the thumbnail
            // generator fetches on demand for whatever is on screen.
            let previews_dir = self.preview_store_dir();
            let thumbs_dir = self.thumb_store_dir();
            let budget_bytes = self.preview_budget_bytes();
            let prefetch_months = self.current_settings().preview_prefetch_months;

            #[cfg(unix)]
            let pre_pump_inodes = Self::snapshot_medium_inodes(&thumbs_dir, &previews_dir);
            let mut pump_evicted_mediums = false;

            // §4.3: an unpinned stub's budgeted `_medium.jpg` is fetched only
            // inside the `preview_prefetch_months` recency window, the same
            // rule the smart-preview pump below applies (zero means pinned
            // only). Without it the thumb pump, which runs first, spent the
            // shared budget on medium tiles from the whole library. Small
            // grid tiles are never windowed.
            if !cancel.is_cancelled() {
                let s3 = self.s3_client();
                match pump_stub_thumbs_budgeted(
                    &self.db,
                    s3.as_ref(),
                    &self.bucket,
                    &thumbs_dir,
                    Some((&previews_dir, budget_bytes)),
                    Some((prefetch_months, now_unix())),
                    cancel,
                    STUB_THUMBS_PER_CYCLE,
                )
                .await
                {
                    Ok(summary) => {
                        pump_evicted_mediums |= !summary.evicted_medium_stems.is_empty();
                        if !summary.fetched.is_empty() || summary.not_published > 0 {
                            log::info!(
                                "stub thumbs: fetched {} set(s), {} not published yet",
                                summary.fetched.len(),
                                summary.not_published
                            );
                        }
                        for (relkey, err) in &summary.failed {
                            log::warn!("stub thumbs: {relkey}: {err}");
                        }
                        let mut seeded =
                            self.seeded_thumbs.lock().unwrap_or_else(|e| e.into_inner());
                        seeded.extend(
                            summary
                                .fetched
                                .iter()
                                .map(|rk| local_target_path(&self.sync_root, rk, Kind::Original)),
                        );
                    }
                    Err(e) => log::warn!("stub thumbs: {e}"),
                }
            }

            // §4.3 smart-preview recency prefetch + `preview_budget_gb` LRU:
            // pull a small batch of recent/pinned `.pxy.dng` proxies so opening
            // recent photos in the editor hits local disk immediately, while
            // keeping `previews/` + `_medium.jpg` thumbs within budget.
            if !cancel.is_cancelled() {
                let now = now_unix();
                let per_cycle = if crate::sync::low_memory::is_active() {
                    STUB_PREVIEWS_PER_CYCLE_LOW_MEM
                } else {
                    STUB_PREVIEWS_PER_CYCLE
                };
                let s3 = self.s3_client();
                let budget_bytes = self.preview_budget_bytes();
                let prefetch_months = self.current_settings().preview_prefetch_months;
                match pump_stub_previews_budgeted_with_leases(
                    &self.db,
                    s3.as_ref(),
                    &self.bucket,
                    &previews_dir,
                    Some((&thumbs_dir, budget_bytes)),
                    Some(&self.preview_leases),
                    prefetch_months,
                    now,
                    cancel,
                    per_cycle,
                )
                .await
                {
                    Ok(summary) => {
                        pump_evicted_mediums |= !summary.evicted_medium_stems.is_empty();
                        if !summary.fetched.is_empty() || summary.not_published > 0 {
                            log::info!(
                                "stub previews: prefetched {} proxy(s), {} not published yet",
                                summary.fetched.len(),
                                summary.not_published
                            );
                        }
                        for (relkey, err) in &summary.failed {
                            log::warn!("stub previews: {relkey}: {err}");
                        }
                    }
                    Err(e) => log::warn!("stub previews: {e}"),
                }
                if pump_evicted_mediums {
                    self.prune_evicted_medium_aliases(
                        &thumbs_dir,
                        &previews_dir,
                        #[cfg(unix)]
                        &pre_pump_inodes,
                    );
                }
                self.enforce_preview_budget(None);
            }

            if let Some(e) = first_error {
                return Err(SyncError::msg(e));
            }
            Ok(self.status_snapshot(uploaded, down.completed.len()))
        }

        /// The one-time §2.2 earliest-mtime backfill (see
        /// `rrcloud_core::mtime::backfill_earliest_mtimes`). Best-effort: a
        /// no-op once done, logged, never fails the cycle; a pass that fails
        /// runs again next cycle.
        async fn backfill_earliest_mtimes(&self) {
            let s3 = self.s3_client();
            match rrcloud_core::mtime::backfill_earliest_mtimes(
                &self.db,
                s3.as_ref(),
                &self.bucket,
                Some(self.sync_root.as_path()),
            )
            .await
            {
                Ok(r) if !r.corrected.is_empty() => {
                    log::info!("mtime backfill: {} original(s) re-dated", r.corrected.len())
                }
                Ok(_) => {}
                Err(e) => log::warn!("mtime backfill: {e}"),
            }
        }

        /// The §3.5 record/disk drift repair (see
        /// `rrcloud_core::transfer::repair_stub_state_drift`), run right after
        /// the stub pass. Best-effort: logged, never fails the cycle.
        fn repair_stub_state_drift(&self, cancel: &CancelFlag) {
            match repair_stub_state_drift(&self.db, &self.sync_root, cancel) {
                Ok(s) if s.changed() => log::info!(
                    "stub repair: {} promoted to hydrated, {} demoted to stub",
                    s.promoted.len(),
                    s.demoted.len()
                ),
                Ok(_) => {}
                Err(e) => log::warn!("stub repair: {e}"),
            }
        }

        /// Drains the image paths whose stub thumbs the last cycle fetched.
        pub fn take_seeded_thumb_paths(&self) -> Vec<PathBuf> {
            std::mem::take(&mut *self.seeded_thumbs.lock().unwrap_or_else(|e| e.into_inner()))
        }

        /// The bounded exit-flush body (§3.3): drain the upload lane only
        /// (queued small sidecars), leaving inbound work for the next run.
        pub async fn flush_uploads(&self) -> Result<(), SyncError> {
            let backend = self.ensure_backend().await?;
            let cfg = self.transfer_cfg(backend);
            match self.drain_uploads(&cfg, &CancelFlag::new()).await? {
                (_, Some(e)) => Err(SyncError::msg(e)),
                (_, None) => Ok(()),
            }
        }

        /// Items in an upload-lane state (dirty-and-not-yet-backed-up).
        pub fn dirty_count(&self) -> usize {
            self.count_states(&[
                ItemState::Dirty,
                ItemState::Queued,
                ItemState::Uploading,
                ItemState::Verifying,
            ])
        }

        fn count_states(&self, states: &[ItemState]) -> usize {
            match self.db.iter_items() {
                Ok(items) => items
                    .into_iter()
                    .filter(|(_, r)| !r.deleted && states.contains(&r.state))
                    .count(),
                Err(e) => {
                    log::warn!("sync: iter_items for status: {e}");
                    0
                }
            }
        }

        /// Projects the current item states into a [`SyncStatus`], carrying
        /// the last cycle's `uploaded`/`downloaded` counts.
        pub fn status_snapshot(&self, uploaded: usize, downloaded: usize) -> SyncStatus {
            let pending_up = self.dirty_count();
            let pending_down = self.count_states(&[ItemState::PendingDown, ItemState::Downloading]);
            let state = if pending_up > 0 || pending_down > 0 {
                SyncState::Syncing
            } else {
                SyncState::Idle
            };
            SyncStatus {
                configured: true,
                state,
                pending_up,
                pending_down,
                uploaded,
                downloaded,
                dirty_unbacked: pending_up,
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use std::cell::Cell;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use rrcloud_core::semhash::{Blake3Hex, ContentId};

        use super::super::is_empty_file;
        use super::{
            Configured, FetchGate, ItemRecord, ItemState, fill_preview_facts, item_state_ui,
            tracked_content_id,
        };

        /// §1.2 (PR 68 review): an explicit content id that is not the
        /// record's blake3 names another photo's preview and is rejected;
        /// a record with only one of the two keeps its identity.
        #[test]
        fn conflicting_content_id_and_blake3_name_no_identity() {
            let b3 = Blake3Hex::from_bytes(b"the bytes this record tracks");
            let own = ContentId::from_blake3(&b3);
            let other = ContentId::from_blake3(&Blake3Hex::from_bytes(b"another photo"));

            assert_eq!(
                tracked_content_id(&stub_record(Some(&own), &b3)),
                Some(own.clone())
            );
            assert_eq!(
                tracked_content_id(&stub_record(Some(&other), &b3)),
                None,
                "an id that disagrees with the hash must not select a preview"
            );
            let mut hash_only = stub_record(None, &b3);
            assert_eq!(
                tracked_content_id(&hash_only),
                Some(own),
                "the hash fallback for records with no explicit id is kept"
            );
            hash_only.blake3 = None;
            assert_eq!(tracked_content_id(&hash_only), None);
            let mut id_only = stub_record(Some(&other), &b3);
            id_only.blake3 = None;
            assert_eq!(tracked_content_id(&id_only), Some(other));
        }

        fn stub_record(content_id: Option<&ContentId>, blake3: &Blake3Hex) -> ItemRecord {
            let mut record: ItemRecord = serde_json::from_value(serde_json::json!({
                "kind": "original",
                "state": "stub",
                "size": 1,
                "mtime_unix_ns": 0,
                "blake3": null,
                "sem_hash": null,
                "vv": rrcloud_core::clock::VersionVector::new(),
                "content_id": null,
                "w": null,
                "h": null,
                "pinned": false,
                "last_access_unix": 0,
                "verified_remote": true,
                "attested": true,
                "base_unknown": false,
                "deleted": false,
            }))
            .expect("item record");
            record.blake3 = Some(blake3.clone());
            record.content_id = content_id.cloned();
            record
        }

        /// PR 68 review: the dims write-back runs in a later transaction than
        /// the read. A version that replaced the item in the same state must
        /// not inherit the old photo's dimensions or derived content id.
        #[test]
        fn preview_facts_are_not_written_onto_a_replaced_version() {
            let old_b3 = Blake3Hex::from_bytes(b"old version");
            let old_cid = ContentId::from_blake3(&old_b3);
            let new_b3 = Blake3Hex::from_bytes(b"new version");
            let seen = stub_record(None, &old_b3);

            // Same version still stored: filled, including the derived id.
            let mut stored = seen.clone();
            assert!(fill_preview_facts(
                &mut stored,
                &seen,
                &old_cid,
                (8256, 5504)
            ));
            assert_eq!((stored.w, stored.h), (Some(8256), Some(5504)));
            assert_eq!(stored.content_id, Some(old_cid.clone()));

            // Replaced by a blake3-only version in the same state: untouched.
            let mut replaced = stub_record(None, &new_b3);
            assert!(!fill_preview_facts(
                &mut replaced,
                &seen,
                &old_cid,
                (8256, 5504)
            ));
            assert_eq!((replaced.w, replaced.h), (None, None));
            assert_eq!(replaced.content_id, None, "the old id is not grafted on");

            // Replaced by a version that differs only in its explicit id.
            let new_cid = ContentId::from_blake3(&new_b3);
            let mut relabelled = stub_record(Some(&new_cid), &old_b3);
            assert!(!fill_preview_facts(
                &mut relabelled,
                &seen,
                &old_cid,
                (8256, 5504)
            ));
            assert_eq!((relabelled.w, relabelled.h), (None, None));
        }

        /// PR 68 review: the editor preview gate never hands out more than
        /// its permits, a superseded waiter leaves without one, and a
        /// released permit goes to a waiter that is still current.
        #[test]
        fn fetch_gate_bounds_holders_and_releases_superseded_waiters() {
            static GATE: FetchGate = FetchGate::new(2);
            let never = || false;
            let first = GATE.acquire(&never).expect("first permit");
            let second = GATE.acquire(&never).expect("second permit");

            // Already superseded: refused even though it never had to wait.
            assert!(GATE.acquire(&|| true).is_none());

            // Full gate: a waiter superseded while waiting gives up, and its
            // `superseded` check is what ended the wait.
            let polls = Cell::new(0_u32);
            let gave_up = GATE.acquire(&|| {
                polls.set(polls.get() + 1);
                polls.get() > 2
            });
            assert!(gave_up.is_none(), "a superseded waiter takes no permit");
            assert!(polls.get() > 2);

            // Full gate: a current waiter blocks until a holder lets go.
            static ACQUIRED: AtomicBool = AtomicBool::new(false);
            static HELD: AtomicUsize = AtomicUsize::new(2);
            let waiter = std::thread::spawn(|| {
                let permit = GATE.acquire(&|| false).expect("permit after release");
                assert!(
                    HELD.load(Ordering::SeqCst) < 2,
                    "admitted while both permits were still held"
                );
                ACQUIRED.store(true, Ordering::SeqCst);
                drop(permit);
            });
            std::thread::sleep(std::time::Duration::from_millis(150));
            assert!(
                !ACQUIRED.load(Ordering::SeqCst),
                "a third fetch must wait while two are in flight"
            );
            HELD.store(1, Ordering::SeqCst);
            drop(first);
            waiter.join().expect("waiter");
            assert!(ACQUIRED.load(Ordering::SeqCst));
            drop(second);

            // Every permit is back.
            let a = GATE.acquire(&never).expect("permit");
            let b = GATE.acquire(&never).expect("permit");
            drop((a, b));
        }

        #[test]
        fn placeholder_states_cover_every_not_yet_local_original() {
            let placeholder_state = Configured::placeholder_state;
            for s in [
                ItemState::Stub,
                ItemState::PendingDown,
                ItemState::Downloading,
            ] {
                assert!(placeholder_state(s), "{s:?} has no real bytes locally");
            }
            for s in [ItemState::Hydrated, ItemState::Synced, ItemState::Dirty] {
                assert!(!placeholder_state(s), "{s:?} is local content");
            }
        }

        #[test]
        fn empty_file_is_the_placeholder_shape() {
            let dir = tempfile::tempdir().unwrap();
            let empty = dir.path().join("stub.NEF");
            std::fs::write(&empty, b"").unwrap();
            let full = dir.path().join("real.NEF");
            std::fs::write(&full, b"II*\0").unwrap();
            assert!(is_empty_file(&empty));
            assert!(!is_empty_file(&full));
            assert!(!is_empty_file(dir.path()));
            assert!(!is_empty_file(&dir.path().join("missing.NEF")));
        }

        #[test]
        fn item_state_ui_collapses_lanes_to_the_badge_vocabulary() {
            // The four upload-lane states all read as one up-arrow.
            for s in [
                ItemState::Dirty,
                ItemState::Queued,
                ItemState::Uploading,
                ItemState::Verifying,
            ] {
                assert_eq!(
                    item_state_ui(s),
                    "pending_up",
                    "{s:?} is an upload-lane state"
                );
            }
            // Both download-lane states read as one down-arrow.
            assert_eq!(item_state_ui(ItemState::PendingDown), "pending_down");
            assert_eq!(item_state_ui(ItemState::Downloading), "pending_down");
            // The rest map one-to-one onto the vocabulary the frontend badge
            // (SyncItemBadge.tsx) switches on.
            assert_eq!(item_state_ui(ItemState::Stub), "stub");
            assert_eq!(item_state_ui(ItemState::CorruptRemote), "corrupt_remote");
            assert_eq!(item_state_ui(ItemState::Conflict), "conflict");
            assert_eq!(item_state_ui(ItemState::Synced), "synced");
            assert_eq!(item_state_ui(ItemState::Hydrated), "hydrated");
        }

        #[test]
        fn reconfigure_updates_live_engine_in_place_without_reopening_redb() {
            let root = tempfile::tempdir().unwrap();
            let state = tempfile::tempdir().unwrap();
            let mgr = super::super::SyncManager::new_inert();
            let creds1 = crate::sync::Credentials {
                access_key: "AKIAONE".to_string(),
                secret_key: "secret-one".to_string(),
            };
            let settings1 = crate::app::settings::SyncSettings {
                enabled: true,
                endpoint: "http://127.0.0.1:1".to_string(),
                bucket: "reconfig-bucket".to_string(),
                region: "garage".to_string(),
                cache_size_gb: 10,
                preview_budget_gb: 2,
                preview_prefetch_months: 12,
                ..Default::default()
            };
            mgr.configure(
                settings1,
                creds1,
                root.path().to_path_buf(),
                state.path().to_path_buf(),
            )
            .expect("initial configure");

            // Hold a live `Arc<Configured>` clone to simulate an in-flight
            // foreground sync cycle holding `state.redb`. Policy-only updates
            // (`preview_budget_gb`, `preview_prefetch_months`, `cache_size_gb`)
            // apply in place on the same `Arc<Configured>` without reopening
            // `state.redb` or swapping the `S3Client`.
            let in_flight = mgr.configured().expect("configured handle");
            assert_eq!(in_flight.current_settings().preview_budget_gb, 2);
            assert_eq!(in_flight.current_settings().preview_prefetch_months, 12);

            let policy_update = crate::app::settings::SyncSettings {
                enabled: true,
                endpoint: "http://127.0.0.1:1".to_string(),
                bucket: "reconfig-bucket".to_string(),
                region: "garage".to_string(),
                cache_size_gb: 4,
                preview_budget_gb: 1,
                preview_prefetch_months: 0,
                ..Default::default()
            };
            mgr.configure(
                policy_update,
                crate::sync::Credentials {
                    access_key: "AKIAONE".to_string(),
                    secret_key: "secret-one".to_string(),
                },
                root.path().to_path_buf(),
                state.path().to_path_buf(),
            )
            .expect("policy-only reconfigure while cycle handle is held must succeed");

            let after_policy = mgr.configured().expect("configured handle after update");
            assert!(
                std::sync::Arc::ptr_eq(&in_flight, &after_policy),
                "unchanged remote binding must update policy settings in place"
            );
            assert_eq!(in_flight.current_settings().preview_budget_gb, 1);
            assert_eq!(in_flight.current_settings().preview_prefetch_months, 0);
            assert_eq!(in_flight.current_settings().cache_size_gb, 4);
            assert_eq!(
                in_flight.s3_client().config().endpoint,
                "http://127.0.0.1:1",
                "S3Client on an in-flight cycle handle is immutable"
            );
            drop(in_flight);
            drop(after_policy);

            // Changing the endpoint (even with the same bucket name!) releases
            // the old engine first, opens a fresh `Configured` with its own
            // immutable `S3Client`, and marks the backend profile for reprobe.
            let endpoint_rebind = crate::app::settings::SyncSettings {
                enabled: true,
                endpoint: "http://127.0.0.1:2".to_string(),
                bucket: "reconfig-bucket".to_string(),
                region: "garage".to_string(),
                preview_budget_gb: 3,
                ..Default::default()
            };
            mgr.configure(
                endpoint_rebind,
                crate::sync::Credentials {
                    access_key: "AKIATWO".to_string(),
                    secret_key: "secret-two".to_string(),
                },
                root.path().to_path_buf(),
                state.path().to_path_buf(),
            )
            .expect("endpoint rebind after cycle finishes must reopen cleanly");
            let rebound = mgr.configured().expect("rebound handle");
            assert_eq!(rebound.s3_client().config().endpoint, "http://127.0.0.1:2");
            assert_eq!(rebound.s3_client().config().access_key_id, "AKIATWO");
            assert!(
                rebound.force_reprobe_backend.load(Ordering::SeqCst),
                "endpoint change on same state.redb must force a fresh backend probe"
            );
            drop(rebound);

            // Switching to a different bucket likewise releases the old handle
            // first and opens cleanly on the same `state.redb`.
            let settings3 = crate::app::settings::SyncSettings {
                enabled: true,
                endpoint: "http://127.0.0.1:2".to_string(),
                bucket: "different-bucket".to_string(),
                region: "garage".to_string(),
                preview_budget_gb: 3,
                ..Default::default()
            };
            mgr.configure(
                settings3,
                crate::sync::Credentials {
                    access_key: "AKIATWO".to_string(),
                    secret_key: "secret-two".to_string(),
                },
                root.path().to_path_buf(),
                state.path().to_path_buf(),
            )
            .expect("switching bucket must release old handle before reopening state.redb");
            assert_eq!(
                mgr.configured().unwrap().current_settings().bucket,
                "different-bucket"
            );
        }

        #[test]
        fn disk_cache_thumbnail_removal_hook_retires_medium_generation() {
            let dir = tempfile::tempdir().unwrap();
            let med = dir.path().join("hash123_medium.jpg");
            let generation = crate::sync::hooks::write_local_medium_thumbnail(&med, b"jpeg-bytes")
                .expect("write medium")
                .expect("minted generation");
            assert!(generation > 0);
            assert!(rrcloud_core::transfer::has_tracked_medium_alias_generation(
                &med
            ));

            assert!(crate::sync::hooks::remove_cached_thumbnail_file(&med));
            assert!(!med.exists());
            assert!(
                !rrcloud_core::transfer::has_tracked_medium_alias_generation(&med),
                "disk-cache removal hook must retire the tracked medium-thumbnail generation"
            );
        }
    }
}
