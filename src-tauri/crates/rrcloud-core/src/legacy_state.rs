//! One-time merge of the pre-fix Android worker database into the shared one
//! (ARCHITECTURE.md §3 "single file `app_data_dir/rrcloud/state.redb`", §5.1).
//!
//! **The bug this cleans up.** The design has one state store per device,
//! shared by the app process and the WorkManager jobs (which run in the same
//! process and hand the redb lock back and forth, §5.1). The app opens it at
//! Tauri's Android `app_data_dir`, which is `Context.getDataDir()`
//! (`/data/user/0/<pkg>/rrcloud/state.redb`). The JNI bridge
//! (`crate::android::bridge`) resolved its state directory through
//! `Context.getFilesDir()` instead — `/data/user/0/<pkg>/files/rrcloud/` —
//! the same `dataDir`-vs-`filesDir` slip `SyncSettingsReader.kt` documents
//! and fixed for `settings.json`. So the background cycles ran a second,
//! independent engine on the same library root, with its own device id:
//! - photos other devices synced were stubbed on disk by the worker but had
//!   no record in the app's store, so opening one failed with
//!   "hydrate: no item record for stub" (Pixel 10a, 2026-12-02);
//! - the camera-roll dedupe cache (`dcim_seen`) lived only in the worker's
//!   store.
//!
//! The bridge now opens the shared store. This module carries over what
//! exists ONLY in the old worker store; everything the worker already
//! published comes back through the ordinary journal poll (it is just
//! another device's journal to the shared store, and the engine adopts an
//! existing empty placeholder as a stub and re-verifies an existing full
//! file, `crate::transfer::stub_pending_originals`):
//! - every `dcim_seen` row the shared store lacks, so already-imported
//!   camera photos are not imported a second time;
//! - every original the worker imported but had not yet backed up (Dirty /
//!   Queued / Uploading / Verifying) that the shared store does not know,
//!   re-registered through [`crate::engine::notify_local_change`] so it is
//!   uploaded under the shared device id.
//!
//! The old directory is then renamed (never deleted) to
//! `rrcloud.merged-<unix seconds>`, so the merge runs once and the data stays
//! on hand for inspection.

use std::path::{Path, PathBuf};

use crate::engine::{notify_local_change, LocalScan};
use crate::journal::Kind;
use crate::state::{ItemState, StateError, SyncDb};
use crate::transfer::local_target_path;

/// What [`merge_legacy_worker_state`] carried over.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LegacyMergeSummary {
    /// `dcim_seen` rows copied into the shared store.
    pub dcim_seen_copied: usize,
    /// Not-yet-backed-up originals re-registered in the shared store.
    pub unbacked_requeued: usize,
    /// Not-yet-backed-up originals whose file is gone or empty: nothing to
    /// upload, left out.
    pub unbacked_missing: usize,
}

/// Result of [`migrate_legacy_worker_dir`].
#[derive(Debug)]
pub enum LegacyMigration {
    /// No old worker store at the given directory: nothing to do.
    NotPresent,
    /// The old store is open elsewhere; try again on a later open.
    Locked,
    /// Merged, and the old directory renamed to `renamed_to`.
    Merged {
        summary: LegacyMergeSummary,
        renamed_to: PathBuf,
    },
    /// Something failed; the old directory is left in place so the next
    /// open retries. Never fatal to the caller.
    Failed(String),
}

fn unbacked(state: ItemState) -> bool {
    matches!(
        state,
        ItemState::Dirty | ItemState::Queued | ItemState::Uploading | ItemState::Verifying
    )
}

/// Carries the old worker store's unique state into `shared` (module docs).
/// Idempotent: rows and items the shared store already has are skipped.
pub fn merge_legacy_worker_state(
    legacy: &SyncDb,
    shared: &SyncDb,
    sync_root: &Path,
) -> Result<LegacyMergeSummary, StateError> {
    let mut summary = LegacyMergeSummary::default();

    for (path, size, mtime_unix, content_id) in legacy.iter_dcim_seen()? {
        if shared.dcim_seen_for_path(&path)?.is_none() {
            shared.set_dcim_seen(&path, size, mtime_unix, &content_id)?;
            summary.dcim_seen_copied += 1;
        }
    }

    for (rk, record) in legacy.iter_items()? {
        if record.deleted || record.kind != Kind::Original || !unbacked(record.state) {
            continue;
        }
        if shared.get_item(&rk)?.is_some() {
            continue;
        }
        let path = local_target_path(sync_root, &rk, record.kind);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) if !bytes.is_empty() => bytes,
            _ => {
                summary.unbacked_missing += 1;
                continue;
            }
        };
        let mtime_unix_ns = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(record.mtime_unix_ns, |d| d.as_nanos() as i64);
        let scan = LocalScan {
            size: bytes.len() as u64,
            mtime_unix_ns,
            bytes: &bytes,
        };
        match notify_local_change(shared, &rk, Kind::Original, &scan) {
            Ok(_) => summary.unbacked_requeued += 1,
            Err(e) => log::warn!("legacy worker merge: {rk}: {e}"),
        }
    }
    Ok(summary)
}

/// Merges the old worker store at `legacy_dir` (`<dataDir>/files/rrcloud`)
/// into `shared` once, then renames the directory aside (module docs).
/// Cheap when there is nothing to do (one `stat`), so every open of the
/// shared store may call it.
pub fn migrate_legacy_worker_dir(
    shared: &SyncDb,
    legacy_dir: &Path,
    sync_root: &Path,
) -> LegacyMigration {
    let redb_path = legacy_dir.join("state.redb");
    if !redb_path.is_file() {
        return LegacyMigration::NotPresent;
    }
    let summary = match SyncDb::open(&redb_path, None) {
        Ok(legacy) => match merge_legacy_worker_state(&legacy, shared, sync_root) {
            Ok(summary) => summary,
            Err(e) => return LegacyMigration::Failed(format!("merge: {e}")),
        },
        Err(StateError::AlreadyLocked { .. }) => return LegacyMigration::Locked,
        // Never initialized (no device id was ever minted): nothing in it.
        Err(StateError::DeviceIdRequired) => LegacyMergeSummary::default(),
        Err(e) => return LegacyMigration::Failed(format!("open: {e}")),
    };
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let renamed_to = legacy_dir.with_file_name(format!("rrcloud.merged-{stamp}"));
    match std::fs::rename(legacy_dir, &renamed_to) {
        Ok(()) => LegacyMigration::Merged {
            summary,
            renamed_to,
        },
        Err(e) => LegacyMigration::Failed(format!("rename {}: {e}", legacy_dir.display())),
    }
}
