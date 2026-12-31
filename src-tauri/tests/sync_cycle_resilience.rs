//! A per-item upload failure must not stop the rest of the foreground cycle.
//!
//! Regression for the Pixel 10a report (2026-12-02): a queued original whose
//! file had vanished from the library (`take7_pos.dng`) made every
//! `SyncManager` cycle fail inside the upload lane, before the inbound poll.
//! The device therefore never recorded photos other devices synced, so a
//! cloud placeholder for one of them (`_DSC0011.NEF`) failed to open with
//! "hydrate: no item record for stub". The cycle now runs every lane and
//! reports the first per-item failure at the end, like the Android bridge's
//! bounded cycle.
//!
//! Garage-backed: set `GARAGE_BIN` to run (skips loudly otherwise).

#![cfg(feature = "sync")]

mod common;

use std::sync::OnceLock;

use common::garage;
use rapidraw_lib::sync::{Credentials, SyncManager, SyncSettings};
use rrcloud_core::keys::journal_segment_key;
use rrcloud_core::manifest::{build_manifest, put_manifest};
use rrcloud_core::state::SyncDb;
use tokio::sync::{Mutex, MutexGuard};

async fn global_guard() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(())).lock().await
}

#[tokio::test]
async fn a_vanished_queued_original_does_not_block_the_inbound_poll() {
    let _g = global_guard().await;
    let Some(garage) = garage::shared() else {
        eprintln!("SKIP: no Garage binary; set GARAGE_BIN to run");
        return;
    };
    let bucket = garage.create_unique_bucket("cycle-resilience");
    let settings = SyncSettings {
        enabled: true,
        endpoint: garage.endpoint(),
        bucket: bucket.clone(),
        region: garage.region().to_string(),
        force_path_style: true,
        ..SyncSettings::default()
    };
    let creds = Credentials {
        access_key: garage.access_key_id.clone(),
        secret_key: garage.secret_access_key.clone(),
    };

    // Device A publishes a photo.
    let root_a = tempfile::tempdir().expect("root a");
    let state_a = tempfile::tempdir().expect("state a");
    let mgr_a = SyncManager::new_inert();
    mgr_a
        .configure(
            settings.clone(),
            creds.clone(),
            root_a.path().to_path_buf(),
            state_a.path().to_path_buf(),
        )
        .expect("configure A");
    let photo = root_a.path().join("_DSC0011.NEF");
    std::fs::write(&photo, vec![7u8; 4096]).expect("write photo");
    mgr_a.note_new_original(&photo);
    mgr_a.run_once().await.expect("device A upload cycle");

    // Device B queued an import whose file then disappeared.
    let root_b = tempfile::tempdir().expect("root b");
    let state_b = tempfile::tempdir().expect("state b");
    let mgr_b = SyncManager::new_inert();
    mgr_b
        .configure(
            settings,
            creds,
            root_b.path().to_path_buf(),
            state_b.path().to_path_buf(),
        )
        .expect("configure B");
    let vanished = root_b.path().join("take7_pos.dng");
    std::fs::write(&vanished, b"queued, then deleted").expect("write import");
    mgr_b.note_new_original(&vanished);
    std::fs::remove_file(&vanished).expect("delete import");

    // The cycle still reports the failed upload...
    let outcome = mgr_b.run_once().await;
    let err = outcome.expect_err("the vanished import's upload failure is still reported");
    assert!(
        err.to_string().contains("take7_pos.dng"),
        "reported failure names the item: {err}"
    );
    // ...but the inbound poll ran: A's photo is a cloud placeholder on B,
    // and it is a stub B knows about (it hydrates instead of failing).
    let stub = root_b.path().join("_DSC0011.NEF");
    assert!(
        std::fs::metadata(&stub).is_ok_and(|m| m.len() == 0),
        "device B received the placeholder despite the failed upload"
    );
    assert!(mgr_b.is_stub(&stub), "and has a record for it");
    let hydrated = mgr_b
        .ensure_local(&stub, "test")
        .expect("the placeholder hydrates");
    assert_eq!(std::fs::read(hydrated).expect("read"), vec![7u8; 4096]);
}

/// Regression for the Galaxy Tab S11 report (2026-12-30): a peer's older
/// journal segments were compacted into its manifest (`manifests/<id>.json.gz`),
/// while the client already held an orphaned 0-byte stub on disk (left from the
/// pre-merge split-DB layout) with no `state.redb` record. Previously
/// `SyncManager::run_cycle` discarded `poll()`'s `GapDetected` report without
/// merging the manifest, so opening the stub failed locally with
/// `"hydrate: no item record for stub"`.
#[tokio::test]
async fn compacted_peer_journal_catches_up_from_manifest_and_hydrates_orphaned_stub() {
    let _g = global_guard().await;
    let Some(garage) = garage::shared() else {
        eprintln!("SKIP: no Garage binary; set GARAGE_BIN to run");
        return;
    };
    let bucket = garage.create_unique_bucket("manifest-catchup");
    let client = garage.client();
    let settings = SyncSettings {
        enabled: true,
        endpoint: garage.endpoint(),
        bucket: bucket.clone(),
        region: garage.region().to_string(),
        force_path_style: true,
        ..SyncSettings::default()
    };
    let creds = Credentials {
        access_key: garage.access_key_id.clone(),
        secret_key: garage.secret_access_key.clone(),
    };

    // Device A publishes photo 1 (seq 1) and photo 2 (seq 2).
    let root_a = tempfile::tempdir().expect("root a");
    let state_a = tempfile::tempdir().expect("state a");
    let mgr_a = SyncManager::new_inert();
    mgr_a
        .configure(
            settings.clone(),
            creds.clone(),
            root_a.path().to_path_buf(),
            state_a.path().to_path_buf(),
        )
        .expect("configure A");

    let bytes_1 = vec![0x11u8; 4096];
    let bytes_2 = vec![0x22u8; 4096];
    let bytes_3 = vec![0x33u8; 4096];
    let photo_1 = root_a.path().join("_DSC0001.NEF");
    std::fs::write(&photo_1, &bytes_1).expect("write photo 1");
    mgr_a.note_new_original(&photo_1);
    mgr_a.run_once().await.expect("device A upload 1");

    let photo_2 = root_a.path().join("_DSC0002.NEF");
    std::fs::write(&photo_2, &bytes_2).expect("write photo 2");
    mgr_a.note_new_original(&photo_2);
    mgr_a.run_once().await.expect("device A upload 2");

    // Close A briefly to snapshot its manifest and simulate §2.10 compaction
    // deleting A's seq-1 segment (leaving seq 2 as the lowest segment).
    drop(mgr_a);
    let device_a = {
        let db_a = SyncDb::open(state_a.path().join("state.redb"), None).expect("open A db");
        let dev_a = db_a.device_id().clone();
        let manifest = build_manifest(&db_a, 1_769_950_000).expect("build A manifest");
        put_manifest(&client, &bucket, &dev_a, &manifest)
            .await
            .expect("put A manifest");
        client
            .delete_object(&bucket, &journal_segment_key(&dev_a, 1))
            .await
            .expect("compact A seq 1");
        dev_a
    };

    // Reopen A and publish photo 3 (seq 3) after compaction.
    let mgr_a = SyncManager::new_inert();
    mgr_a
        .configure(
            settings.clone(),
            creds.clone(),
            root_a.path().to_path_buf(),
            state_a.path().to_path_buf(),
        )
        .expect("reconfigure A");
    let photo_3 = root_a.path().join("_DSC0003.NEF");
    std::fs::write(&photo_3, &bytes_3).expect("write photo 3");
    mgr_a.note_new_original(&photo_3);
    mgr_a.run_once().await.expect("device A upload 3");
    let _ = device_a;

    // Device B starts with an orphaned 0-byte stub on disk for photo 1 and no
    // record in its state DB — before sync, hydration fails with
    // "hydrate: no item record for stub".
    let root_b = tempfile::tempdir().expect("root b");
    let state_b = tempfile::tempdir().expect("state b");
    let orphan_1 = root_b.path().join("_DSC0001.NEF");
    std::fs::write(&orphan_1, b"").expect("create orphaned 0-byte stub");

    let mgr_b = SyncManager::new_inert();
    mgr_b
        .configure(
            settings,
            creds,
            root_b.path().to_path_buf(),
            state_b.path().to_path_buf(),
        )
        .expect("configure B");
    let pre_err = mgr_b
        .ensure_local(&orphan_1, "before-sync")
        .expect_err("orphaned stub has no record before catch-up");
    assert!(
        pre_err.to_string().contains("no item record for stub"),
        "unexpected pre-sync error: {pre_err}"
    );

    // One sync cycle catches up A's compacted manifest AND re-polls seq 3.
    mgr_b.run_once().await.expect("device B catch-up cycle");

    // The pre-existing orphaned stub (from compacted seq 1) is now tracked and
    // hydrates cleanly to A's bytes, as do photo 2 (manifest) and photo 3
    // (post-compaction journal).
    for (name, expected) in [
        ("_DSC0001.NEF", &bytes_1),
        ("_DSC0002.NEF", &bytes_2),
        ("_DSC0003.NEF", &bytes_3),
    ] {
        let path = root_b.path().join(name);
        assert!(
            std::fs::metadata(&path).is_ok_and(|m| m.len() == 0),
            "{name} should be a 0-byte stub after catch-up"
        );
        assert!(mgr_b.is_stub(&path), "{name} should be tracked as a stub");
        let hydrated = mgr_b
            .ensure_local(&path, "after-catch-up")
            .unwrap_or_else(|e| panic!("{name} should hydrate after catch-up: {e}"));
        assert_eq!(
            std::fs::read(hydrated).expect("read hydrated"),
            *expected,
            "{name} bytes must match device A"
        );
    }
}
