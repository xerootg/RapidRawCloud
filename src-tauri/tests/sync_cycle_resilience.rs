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
