//! §4.3 / §4.4 remote smart-preview download-on-open + Low-RAM proxy-first
//! integration test (Garage-backed, corpus-free).
//!
//! Proves the two Chromebook / Low-RAM editor paths end-to-end through
//! `SyncManager` and `sync::hooks::editor_proxy_handle`:
//!   1. **Remote smart preview for a dock/peer stub:** a peer device (such as
//!      the ESP32-P4 dock) publishes a `Kind::Original` journal `put` carrying
//!      only `blake3` (no `content_id`, no `w`/`h`), and the headless worker
//!      publishes `.rrcloud/v1/previews/<cid>.pxy.dng` plus a `Kind::Preview`
//!      `put` with measured `(w, h)`. On a fresh consuming client with
//!      `preview_prefetch_months = 0` (so the sync cycle stubs the original
//!      without prefetching the proxy), `sync::hooks::editor_proxy_handle`
//!      fetches the `.pxy.dng` on demand from Garage and reports the ORIGINAL
//!      dimensions `(8256, 5504)` and `proxy_long_edge = 2560` without
//!      hydrating the 0-byte stub.
//!   2. **Low-RAM proxy-first for resident RAWs:** once the original is
//!      hydrated locally, normal desktop mode (`low_memory::set_active(false)`)
//!      returns `None` from `editor_proxy_handle` (opening the resident RAW),
//!      whereas Low-RAM mode (`low_memory::set_active(true)`) returns the
//!      2560 px `ProxyHandle` so the Chromebook still edits in ~50 MB of float
//!      RAM while exports continue to read the hydrated original.

#![cfg(feature = "sync")]

mod common;

use std::sync::OnceLock;

use bytes::Bytes;
use common::garage;
use rapidraw_lib::rrcloud_core::as_shot::AsShotExposure;
use rapidraw_lib::rrcloud_core::clock::{DeviceId, VersionVector};
use rapidraw_lib::rrcloud_core::journal::{JOURNAL_VERSION, JournalEntry, Kind, Op};
use rapidraw_lib::rrcloud_core::keys::{RelKey, ThumbSize, library_key, preview_key, thumb_key};
use rapidraw_lib::rrcloud_core::proxy::synthetic_proxy_dng;
use rapidraw_lib::rrcloud_core::publisher::{
    DeviceProfile, enqueue_entry, publish_pending, put_device_entry,
};
use rapidraw_lib::rrcloud_core::s3::PutObjectOptions;
use rapidraw_lib::rrcloud_core::semhash::{Blake3Hex, ContentId};
use rapidraw_lib::rrcloud_core::state::SyncDb;
use rapidraw_lib::sync::{self, Credentials, SyncManager, SyncSettings};
use tokio::sync::{Mutex, MutexGuard};

async fn global_guard() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(())).lock().await
}

#[tokio::test]
async fn editor_proxy_handle_fetches_remote_smart_preview_and_honors_low_memory_mode() {
    let Some(garage) = garage::shared() else {
        if std::env::var_os("CI").is_some() {
            panic!("CI=1 set, but Garage binary not found");
        }
        eprintln!("SKIP: no Garage binary; set GARAGE_BIN to run");
        return;
    };
    let _g = global_guard().await;

    let bucket = garage.create_unique_bucket("chromebook-remote-proxy");
    let s3 = garage.client();
    let opts = PutObjectOptions::default();

    // Simulate a dock/peer device + worker publishing an original (blake3-only,
    // no w/h on put_original) and a smart preview (`Kind::Preview` carrying w/h).
    let peer_state = tempfile::tempdir().expect("peer state");
    let peer_id = DeviceId::new("11111111-1111-4111-8111-111111111111").expect("device id");
    let peer_db = SyncDb::open(peer_state.path().join("peer.redb"), Some(peer_id.clone()))
        .expect("open peer db");
    put_device_entry(
        &peer_db,
        &s3,
        &bucket,
        &DeviceProfile {
            name: "dock".into(),
            platform: "esp32".into(),
            created: 1_760_000_000,
        },
    )
    .await
    .expect("register peer");

    let rk = RelKey::new("DCIM/100NZ7_2/_DSC4242.NEF").expect("relkey");
    let orig_bytes: Vec<u8> = (0..65_536).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    let orig_b3 = Blake3Hex::from_bytes(&orig_bytes);
    let cid = ContentId::from_blake3(&orig_b3);

    let proxy_bytes = synthetic_proxy_dng(&AsShotExposure {
        scene_referred: true,
        dng_baseline: None,
        highlight_preservation: 0.66,
    });
    let proxy_b3 = Blake3Hex::from_bytes(&proxy_bytes);

    s3.put_object(
        &bucket,
        &library_key(&rk),
        Bytes::from(orig_bytes.clone()),
        &opts,
    )
    .await
    .expect("put original");
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from(proxy_bytes.clone()),
        &opts,
    )
    .await
    .expect("put remote proxy");
    s3.put_object(
        &bucket,
        &thumb_key(&cid, ThumbSize::Small),
        Bytes::from_static(b"small-thumb-bytes"),
        &opts,
    )
    .await
    .expect("put small thumb");
    s3.put_object(
        &bucket,
        &thumb_key(&cid, ThumbSize::Medium),
        Bytes::from_static(b"medium-thumb-bytes"),
        &opts,
    )
    .await
    .expect("put medium thumb");

    let mut vv = VersionVector::new();
    vv.bump(&peer_id);

    enqueue_entry(
        &peer_db,
        &JournalEntry {
            v: JOURNAL_VERSION,
            seq: 0,
            ts: 1_760_000_010,
            device: peer_id.clone(),
            op: Op::Put,
            kind: Kind::Original,
            key: library_key(&rk),
            vv: vv.clone(),
            size: Some(orig_bytes.len() as u64),
            blake3: Some(orig_b3),
            sem_hash: None,
            rating: None,
            color_label: None,
            content_id: None,
            w: None,
            h: None,
            mtime: Some(1_760_000_010),
            from_key: None,
        },
    )
    .expect("enqueue original put");

    enqueue_entry(
        &peer_db,
        &JournalEntry {
            v: JOURNAL_VERSION,
            seq: 0,
            ts: 1_760_000_020,
            device: peer_id.clone(),
            op: Op::Put,
            kind: Kind::Preview,
            key: preview_key(&cid),
            vv,
            size: Some(proxy_bytes.len() as u64),
            blake3: Some(proxy_b3),
            sem_hash: None,
            rating: None,
            color_label: None,
            content_id: Some(cid.clone()),
            w: Some(8256),
            h: Some(5504),
            mtime: None,
            from_key: None,
        },
    )
    .expect("enqueue preview put");

    publish_pending(&peer_db, &s3, &bucket)
        .await
        .expect("publish peer journal");

    // Consuming Chromebook client: `preview_prefetch_months = 0` so the cycle
    // creates only the 0-byte stub and exercises on-demand fetch at editor open.
    let client_root = tempfile::tempdir().expect("client root");
    let client_state = tempfile::tempdir().expect("client state");
    let mgr = SyncManager::new_inert();
    mgr.configure(
        SyncSettings {
            enabled: true,
            endpoint: garage.endpoint(),
            bucket: bucket.clone(),
            region: garage.region().to_string(),
            force_path_style: true,
            preview_budget_gb: 0,
            preview_prefetch_months: 12,
            low_memory_mode: Some(false),
            ..SyncSettings::default()
        },
        Credentials {
            access_key: garage.access_key_id.clone(),
            secret_key: garage.secret_access_key.clone(),
        },
        client_root.path().to_path_buf(),
        client_state.path().to_path_buf(),
    )
    .expect("configure client");
    sync::install_global_manager(mgr.clone());

    mgr.run_once().await.expect("client sync cycle");

    let local_nef = client_root.path().join("DCIM/100NZ7_2/_DSC4242.NEF");
    assert!(
        sync::hooks::is_stub(&local_nef),
        "received item is a 0-byte stub"
    );
    assert_eq!(
        std::fs::metadata(&local_nef).expect("stub meta").len(),
        0,
        "stub occupies 0 bytes before open"
    );
    assert!(
        sync::hooks::proxy_handle(&local_nef).is_none(),
        "no unpinned proxy is prefetched in the background when preview_budget_gb = 0"
    );
    let thumb_cache = tempfile::tempdir().expect("thumb cache");
    let (small_cached, medium_fallback) = mgr
        .stub_thumbnails(&local_nef, thumb_cache.path())
        .expect("small grid thumbnail still seeds even at preview_budget_gb = 0");
    assert_eq!(small_cached, medium_fallback);
    assert_eq!(
        std::fs::read(&small_cached).expect("read seeded small thumb"),
        b"small-thumb-bytes"
    );

    // Raise preview budget for on-demand open so the downloaded proxy stays cached.
    mgr.release_for_background()
        .expect("release redb lock before reconfiguring");
    mgr.configure(
        SyncSettings {
            enabled: true,
            endpoint: garage.endpoint(),
            bucket: bucket.clone(),
            region: garage.region().to_string(),
            force_path_style: true,
            preview_budget_gb: 1,
            preview_prefetch_months: 0,
            low_memory_mode: Some(false),
            ..SyncSettings::default()
        },
        Credentials {
            access_key: garage.access_key_id.clone(),
            secret_key: garage.secret_access_key.clone(),
        },
        client_root.path().to_path_buf(),
        client_state.path().to_path_buf(),
    )
    .expect("reconfigure client budget");

    // 1. Editor open fetches `.pxy.dng` on demand without hydrating the 0-byte stub!
    let handle = sync::hooks::editor_proxy_handle(&local_nef)
        .await
        .expect("editor_proxy_handle fetches remote smart preview");
    assert_eq!(handle.orig_width, 8256);
    assert_eq!(handle.orig_height, 5504);
    assert_eq!(handle.proxy_long_edge, 2560);
    assert_eq!(
        std::fs::read(&handle.dng_path).expect("installed proxy"),
        proxy_bytes
    );
    assert_eq!(
        std::fs::metadata(&local_nef)
            .expect("stub still 0 bytes")
            .len(),
        0,
        "opening through smart preview never downloads the full RAW"
    );

    // 2. Hydrate the original, then compare normal desktop mode vs Low-RAM mode.
    sync::hooks::ensure_local(&local_nef, "test hydrate").expect("hydrate original");
    assert!(!sync::hooks::is_stub(&local_nef));

    sync::low_memory::set_active(false);
    assert!(
        sync::hooks::editor_proxy_handle(&local_nef).await.is_none(),
        "with Low-RAM mode off, a small resident original decodes directly"
    );

    sync::low_memory::set_active(true);
    let low_mem_handle = sync::hooks::editor_proxy_handle(&local_nef)
        .await
        .expect("with Low-RAM mode on, even a resident RAW edits through its 2560px smart preview");
    assert_eq!(low_mem_handle.orig_width, 8256);
    assert_eq!(low_mem_handle.orig_height, 5504);
    assert_eq!(low_mem_handle.proxy_long_edge, 2560);

    // Invalidating an unusable cached proxy removes the file cleanly.
    sync::hooks::invalidate_proxy_handle(&low_mem_handle);
    assert!(!low_mem_handle.dng_path.exists());
    sync::low_memory::set_active(false);
}
