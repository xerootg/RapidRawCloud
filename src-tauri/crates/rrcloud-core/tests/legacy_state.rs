//! The one-time merge of the pre-fix Android worker store into the shared
//! store (`rrcloud_core::legacy_state`). Regression for the Pixel 10a report
//! (2026-12-02): the WorkManager bridge kept its own state store under
//! `filesDir/rrcloud` while the app used `dataDir/rrcloud`, so camera-roll
//! dedupe rows and not-yet-uploaded imports existed only in the worker's.

mod common;

use std::path::Path;

use common::sync::{dev, open_db, rel, DEV_A, DEV_B};
use rrcloud_core::engine::{notify_local_change, LocalScan};
use rrcloud_core::journal::Kind;
use rrcloud_core::legacy_state::{
    merge_legacy_worker_state, migrate_legacy_worker_dir, LegacyMergeSummary, LegacyMigration,
};
use rrcloud_core::semhash::{Blake3Hex, ContentId};
use rrcloud_core::state::{ItemState, SyncDb};

fn import(db: &SyncDb, root: &Path, name: &str, bytes: &[u8]) {
    std::fs::write(root.join(name), bytes).unwrap();
    let scan = LocalScan {
        size: bytes.len() as u64,
        mtime_unix_ns: 1_700_000_000_000_000_000,
        bytes,
    };
    notify_local_change(db, &rel(name), Kind::Original, &scan).unwrap();
}

fn cid(bytes: &[u8]) -> ContentId {
    ContentId::from_blake3(&Blake3Hex::from_bytes(bytes))
}

#[test]
fn carries_dcim_seen_and_unbacked_imports_only_once() {
    let root = tempfile::tempdir().unwrap();
    let (_l, _lp, legacy) = open_db(&dev(DEV_B));
    let (_s, _sp, shared) = open_db(&dev(DEV_A));

    // The worker saw two camera files and imported one of them, not uploaded.
    legacy
        .set_dcim_seen("/DCIM/Camera/a.dng", 3, 10, &cid(b"aaa"))
        .unwrap();
    legacy
        .set_dcim_seen("/DCIM/Camera/b.dng", 3, 11, &cid(b"bbb"))
        .unwrap();
    import(&legacy, root.path(), "a.dng", b"aaa");
    // An import whose file has since vanished: nothing to upload.
    import(&legacy, root.path(), "gone.dng", b"zzz");
    std::fs::remove_file(root.path().join("gone.dng")).unwrap();
    // The shared store already knows b's row and some other item.
    shared
        .set_dcim_seen("/DCIM/Camera/b.dng", 3, 11, &cid(b"bbb"))
        .unwrap();

    let summary = merge_legacy_worker_state(&legacy, &shared, root.path()).unwrap();
    assert_eq!(
        summary,
        LegacyMergeSummary {
            dcim_seen_copied: 1,
            unbacked_requeued: 1,
            unbacked_missing: 1,
        }
    );
    assert!(shared
        .dcim_seen_for_path("/DCIM/Camera/a.dng")
        .unwrap()
        .is_some());
    let a = shared
        .get_item(&rel("a.dng"))
        .unwrap()
        .expect("a.dng re-registered");
    assert_eq!(
        a.state,
        ItemState::Dirty,
        "queued for upload under the shared id"
    );
    assert_eq!(a.content_id, Some(cid(b"aaa")));
    assert!(shared.get_item(&rel("gone.dng")).unwrap().is_none());

    // Idempotent: a second pass finds nothing new.
    let again = merge_legacy_worker_state(&legacy, &shared, root.path()).unwrap();
    assert_eq!(
        again,
        LegacyMergeSummary {
            unbacked_missing: 1,
            ..Default::default()
        }
    );
}

#[test]
fn backed_up_and_stub_records_are_left_to_the_journal() {
    let root = tempfile::tempdir().unwrap();
    let (_l, _lp, legacy) = open_db(&dev(DEV_B));
    let (_s, _sp, shared) = open_db(&dev(DEV_A));
    import(&legacy, root.path(), "synced.dng", b"sss");
    let mut rec = legacy.get_item(&rel("synced.dng")).unwrap().unwrap();
    rec.state = ItemState::Synced;
    legacy.replay_put_item(&rel("synced.dng"), &rec).unwrap();
    rec.state = ItemState::Stub;
    legacy.replay_put_item(&rel("stub.nef"), &rec).unwrap();

    let summary = merge_legacy_worker_state(&legacy, &shared, root.path()).unwrap();
    assert_eq!(summary, LegacyMergeSummary::default());
    assert!(shared.get_item(&rel("synced.dng")).unwrap().is_none());
    assert!(shared.get_item(&rel("stub.nef")).unwrap().is_none());
}

#[test]
fn migrate_renames_the_old_directory_and_runs_once() {
    let root = tempfile::tempdir().unwrap();
    let data = tempfile::tempdir().unwrap();
    let legacy_dir = data.path().join("files").join("rrcloud");
    std::fs::create_dir_all(&legacy_dir).unwrap();
    {
        let legacy = SyncDb::open(legacy_dir.join("state.redb"), Some(dev(DEV_B))).unwrap();
        legacy
            .set_dcim_seen("/DCIM/Camera/a.dng", 3, 10, &cid(b"aaa"))
            .unwrap();
    }
    let (_s, _sp, shared) = open_db(&dev(DEV_A));

    match migrate_legacy_worker_dir(&shared, &legacy_dir, root.path()) {
        LegacyMigration::Merged {
            summary,
            renamed_to,
        } => {
            assert_eq!(summary.dcim_seen_copied, 1);
            assert!(renamed_to.join("state.redb").is_file(), "kept, not deleted");
            assert!(renamed_to
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("rrcloud.merged-"));
        }
        other => panic!("expected a merge, got {other:?}"),
    }
    assert!(!legacy_dir.exists());
    assert!(matches!(
        migrate_legacy_worker_dir(&shared, &legacy_dir, root.path()),
        LegacyMigration::NotPresent
    ));
}

#[test]
fn a_locked_old_store_is_retried_later() {
    let root = tempfile::tempdir().unwrap();
    let data = tempfile::tempdir().unwrap();
    let legacy_dir = data.path().join("rrcloud");
    std::fs::create_dir_all(&legacy_dir).unwrap();
    let _held = SyncDb::open(legacy_dir.join("state.redb"), Some(dev(DEV_B))).unwrap();
    let (_s, _sp, shared) = open_db(&dev(DEV_A));
    assert!(matches!(
        migrate_legacy_worker_dir(&shared, &legacy_dir, root.path()),
        LegacyMigration::Locked
    ));
    assert!(legacy_dir.join("state.redb").is_file());
}
