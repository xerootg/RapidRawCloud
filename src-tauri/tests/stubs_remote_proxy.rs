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
//!      RAM while exports continue to read the hydrated original. A resident
//!      file overwritten out-of-band (before sync notices) is NOT opened
//!      through the old content's proxy.
//!      A same-size replacement written later in the recorded second is not
//!      waved through on a whole-second mtime match either.
//!   3. **Superseded loads:** a lookup for an editor load that was already
//!      superseded sends no request and leaves nothing in the preview store.
//!   4. **Recency window and LRU for medium thumbs:** a cycle with
//!      `preview_prefetch_months = 0` fetches no unpinned medium thumb, and a
//!      Quick Cull read of a cached medium thumb refreshes its mtime.
//!   5. **Budget admission:** a grid thumbnail miss fetches only the
//!      unbudgeted small tile, and local proxy generation is admitted against
//!      `preview_budget_gb` (second test).

#![cfg(feature = "sync")]

mod common;

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use common::garage;
use rapidraw_lib::rrcloud_core::as_shot::AsShotExposure;
use rapidraw_lib::rrcloud_core::clock::{DeviceId, VersionVector};
use rapidraw_lib::rrcloud_core::journal::{JOURNAL_VERSION, JournalEntry, Kind, Op};
use rapidraw_lib::rrcloud_core::keys::{RelKey, ThumbSize, library_key, preview_key, thumb_key};
use rapidraw_lib::rrcloud_core::mtime::set_mtime;
use rapidraw_lib::rrcloud_core::proxy::{synthetic_proxy_dng, synthetic_proxy_dng_with_dims};
use rapidraw_lib::rrcloud_core::publisher::{
    DeviceProfile, enqueue_entry, publish_pending, put_device_entry,
};
use rapidraw_lib::rrcloud_core::s3::PutObjectOptions;
use rapidraw_lib::rrcloud_core::semhash::{Blake3Hex, ContentId};
use rapidraw_lib::rrcloud_core::state::SyncDb;
use rapidraw_lib::sync::hooks::EditorLoadToken;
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

    // §4.3 recency window on the thumb pump (PR 68 review): with budget
    // headroom but `preview_prefetch_months = 0`, a foreground cycle fetches
    // no unpinned medium thumb. Without the window the pump, which runs ahead
    // of the smart-preview pump, spent the shared budget on medium tiles from
    // the whole library.
    mgr.run_once().await.expect("cycle with a zero window");
    assert!(
        !client_state
            .path()
            .join("thumbs")
            .join(format!("{}_medium.jpg", cid.as_str()))
            .exists(),
        "preview_prefetch_months = 0 keeps the cycle from fetching unpinned medium thumbs"
    );
    assert!(
        sync::hooks::proxy_handle(&local_nef).is_none(),
        "and it still prefetches no unpinned smart preview"
    );

    // A grid miss on an unpinned stub fetches only the small tile, even with
    // budget headroom: the medium thumb counts toward `preview_budget_gb`
    // and belongs to the budgeted pump and Quick Cull, so the grid path
    // needs no per-miss scan of the preview store (PR 68 review).
    let thumb_store = client_state.path().join("thumbs");
    let durable_small = thumb_store.join(format!("{}_small.jpg", cid.as_str()));
    let durable_medium = thumb_store.join(format!("{}_medium.jpg", cid.as_str()));
    std::fs::remove_file(&durable_small).expect("drop the durable small thumb");
    let refetch_cache = tempfile::tempdir().expect("refetch thumb cache");
    let (small_again, medium_again) = mgr
        .stub_thumbnails(&local_nef, refetch_cache.path())
        .expect("a grid miss refetches the small tile");
    assert_eq!(small_again, medium_again);
    assert!(durable_small.is_file(), "small tile fetched on demand");
    assert!(
        !durable_medium.exists(),
        "a grid miss never fetches the budgeted medium thumb for an unpinned stub"
    );

    // Quick Cull reads refresh a cached medium thumb's mtime, in either store
    // directory (PR 68 review): eviction orders medium thumbs by mtime, so a
    // tile viewed again and again must not keep its download time.
    assert_eq!(
        sync::hooks::stub_medium_thumb_bytes(&local_nef).as_deref(),
        Some(b"medium-thumb-bytes".as_slice()),
        "Quick Cull fetches the medium thumb on demand"
    );
    let long_ago = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let recent = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    set_mtime(&durable_medium, long_ago).expect("backdate medium thumb");
    assert!(sync::hooks::stub_medium_thumb_bytes(&local_nef).is_some());
    assert!(
        modified(&durable_medium) > recent,
        "a cached read from thumbs/ counts as a use"
    );
    let previews_medium = client_state
        .path()
        .join("previews")
        .join(format!("{}_medium.jpg", cid.as_str()));
    std::fs::create_dir_all(previews_medium.parent().expect("previews dir")).expect("previews dir");
    std::fs::rename(&durable_medium, &previews_medium).expect("move medium thumb to previews/");
    set_mtime(&previews_medium, long_ago).expect("backdate medium thumb");
    assert!(sync::hooks::stub_medium_thumb_bytes(&local_nef).is_some());
    assert!(
        modified(&previews_medium) > recent,
        "a cached read from previews/ counts as a use"
    );
    assert!(
        !durable_medium.exists(),
        "a cached read does not fetch a second copy"
    );

    // A PINNED stub on a grid miss fetches both tiles, but not a medium one
    // the importer already left under `previews/` (PR 68 review): the engine
    // fetch only looks in `thumbs/`, and a pinned duplicate is never evicted.
    mgr.pin_paths(std::slice::from_ref(&local_nef), true)
        .expect("pin the stub");
    std::fs::remove_file(&durable_small).expect("drop the durable small thumb again");
    let pinned_cache = tempfile::tempdir().expect("pinned thumb cache");
    mgr.stub_thumbnails(&local_nef, pinned_cache.path())
        .expect("a pinned grid miss refetches the small tile");
    assert!(durable_small.is_file(), "small tile fetched for the pin");
    assert!(
        !durable_medium.exists(),
        "a pinned grid miss does not duplicate the medium tile resident under previews/"
    );
    mgr.pin_paths(std::slice::from_ref(&local_nef), false)
        .expect("unpin the stub");

    // 1a. A lookup for a load the editor has already moved on from (PR 68
    // review) sends no request: nothing is installed and no negative-cache
    // marker is written, so the live load right after it still fetches.
    let proxy_file = client_state
        .path()
        .join("previews")
        .join(format!("{}.pxy.dng", cid.as_str()));
    let generation = Arc::new(AtomicUsize::new(7));
    let superseded = EditorLoadToken::new(generation.clone(), 6);
    assert!(superseded.is_superseded());
    assert!(
        sync::hooks::editor_proxy_handle(&local_nef, superseded)
            .await
            .is_none(),
        "a superseded load gets no smart preview"
    );
    assert!(
        !proxy_file.exists(),
        "a superseded load must not download the preview"
    );
    assert!(
        !client_state
            .path()
            .join("previews")
            .join(format!("{}.noproxy", cid.as_str()))
            .exists(),
        "a superseded load must not negative-cache the preview"
    );

    // 1. Editor open fetches `.pxy.dng` on demand without hydrating the 0-byte stub!
    let handle =
        sync::hooks::editor_proxy_handle(&local_nef, EditorLoadToken::new(generation.clone(), 7))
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
        sync::hooks::editor_proxy_handle(&local_nef, live_load())
            .await
            .is_none(),
        "with Low-RAM mode off, a small resident original decodes directly"
    );

    sync::low_memory::set_active(true);
    let low_mem_handle = sync::hooks::editor_proxy_handle(&local_nef, live_load())
        .await
        .expect("with Low-RAM mode on, even a resident RAW edits through its 2560px smart preview");
    assert_eq!(low_mem_handle.orig_width, 8256);
    assert_eq!(low_mem_handle.orig_height, 5504);
    assert_eq!(low_mem_handle.proxy_long_edge, 2560);

    // 3. An out-of-band overwrite the sync engine has not noticed yet: the
    // record still names the old content, so its proxy must not stand in for
    // the replacement file (PR 68 review). Same length, so only the mtime
    // pre-check and the hash behind it can tell.
    let mut replaced = orig_bytes.clone();
    replaced[0] ^= 0xff;
    std::fs::write(&local_nef, &replaced).expect("overwrite original in place");
    assert!(
        sync::hooks::editor_proxy_handle(&local_nef, live_load())
            .await
            .is_none(),
        "an overwritten resident original opens from the current local file"
    );
    // The same replacement written later in the recorded second: a download
    // stamps the file at zero nanoseconds, so only an exact mtime match is
    // the engine's own file. A whole-second comparison let this one skip the
    // hash and open the old photo's preview (PR 68 review).
    set_mtime(
        &local_nef,
        std::time::UNIX_EPOCH + std::time::Duration::new(1_760_000_010, 100_000_000),
    )
    .expect("stamp replacement inside the recorded second");
    assert!(
        sync::hooks::editor_proxy_handle(&local_nef, live_load())
            .await
            .is_none(),
        "a same-size replacement 100 ms into the recorded second is hashed, not trusted"
    );
    // Even an exact nanosecond mtime match (`cp -p` / restore of a different
    // same-size file) must go through the streamed blake3 check rather than
    // trusting the timestamp alone (PR 68 review).
    set_mtime(
        &local_nef,
        std::time::UNIX_EPOCH + std::time::Duration::new(1_760_000_010, 0),
    )
    .expect("stamp replacement with exact recorded nanosecond mtime");
    assert!(
        sync::hooks::editor_proxy_handle(&local_nef, live_load())
            .await
            .is_none(),
        "a same-size replacement preserving the exact recorded mtime is still caught by streamed blake3"
    );
    std::fs::write(&local_nef, &replaced[..replaced.len() - 1]).expect("shorter overwrite");
    assert!(
        sync::hooks::editor_proxy_handle(&local_nef, live_load())
            .await
            .is_none(),
        "a resident original of another length is not the tracked content"
    );
    // The tracked bytes under a new mtime (a copy tool, a restore) are still
    // the tracked content: the hash settles what the mtime cannot.
    std::fs::write(&local_nef, &orig_bytes).expect("restore original bytes");
    assert_eq!(
        sync::hooks::editor_proxy_handle(&local_nef, live_load()).await,
        Some(low_mem_handle.clone()),
        "the same bytes under a different mtime still edit through the smart preview"
    );

    // Invalidating an unusable cached proxy removes the file cleanly.
    sync::hooks::invalidate_proxy_handle(&low_mem_handle);
    assert!(!low_mem_handle.dng_path.exists());
    sync::low_memory::set_active(false);
}

/// A token for an editor load nothing supersedes: the lookups below that are
/// not about cancellation stand for the load currently on screen.
fn live_load() -> EditorLoadToken {
    EditorLoadToken::new(Arc::new(AtomicUsize::new(0)), 0)
}

fn modified(path: &std::path::Path) -> std::time::SystemTime {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .expect("mtime")
}

/// §4.3 local generation is admitted against `preview_budget_gb` (PR 68
/// review). The cycle ends by evicting unpinned proxies over the budget, so
/// without admission a zero budget made every cycle develop the same
/// `Synced` RAW and delete the result. Pins, on a decodable synthetic DNG:
///   * zero budget, never generated: no proxy is developed at all (nothing is
///     written to the preview store, not even an eviction's size record);
///   * headroom: the cycle generates the proxy (the control that proves the
///     original is decodable and the pass is wired);
///   * zero budget again: the proxy is evicted once, leaving its size record,
///     and later cycles do not develop it again (the record is not rewritten).
#[tokio::test]
async fn local_proxy_generation_is_admitted_against_the_preview_budget() {
    let Some(garage) = garage::shared() else {
        if std::env::var_os("CI").is_some() {
            panic!("CI=1 set, but Garage binary not found");
        }
        eprintln!("SKIP: no Garage binary; set GARAGE_BIN to run");
        return;
    };
    let _g = global_guard().await;

    let bucket = garage.create_unique_bucket("local-proxy-admission");
    let root = tempfile::tempdir().expect("root");
    let state = tempfile::tempdir().expect("state");
    let settings_with_budget = |preview_budget_gb: u32| SyncSettings {
        enabled: true,
        endpoint: garage.endpoint(),
        bucket: bucket.clone(),
        region: garage.region().to_string(),
        force_path_style: true,
        preview_budget_gb,
        low_memory_mode: Some(false),
        ..SyncSettings::default()
    };
    let creds = || Credentials {
        access_key: garage.access_key_id.clone(),
        secret_key: garage.secret_access_key.clone(),
    };

    let mgr = SyncManager::new_inert();
    mgr.configure(
        settings_with_budget(0),
        creds(),
        root.path().to_path_buf(),
        state.path().to_path_buf(),
    )
    .expect("configure with a zero preview budget");
    sync::install_global_manager(mgr.clone());

    let raw = synthetic_proxy_dng_with_dims(
        64,
        48,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    let original = root.path().join("lib/IMG_0001.DNG");
    std::fs::create_dir_all(original.parent().unwrap()).expect("mkdir");
    std::fs::write(&original, &raw).expect("write original");
    mgr.note_new_original(&original);

    let cid = blake3::hash(&raw).to_hex().to_string();
    let previews = state.path().join("previews");
    let proxy = previews.join(format!("{cid}.pxy.dng"));
    let size_record = previews.join(format!("{cid}.pxysize"));

    // Zero budget: the upload settles the original as `Synced`, and neither
    // that cycle nor the next develops it.
    mgr.run_once().await.expect("upload cycle");
    mgr.run_once().await.expect("second cycle");
    assert!(!proxy.exists(), "no proxy is kept under a zero budget");
    assert!(
        !size_record.exists(),
        "a zero budget never develops a first proxy only to evict it"
    );

    // Headroom: the same pass generates it.
    mgr.release_for_background()
        .expect("release redb lock before reconfiguring");
    mgr.configure(
        settings_with_budget(1),
        creds(),
        root.path().to_path_buf(),
        state.path().to_path_buf(),
    )
    .expect("reconfigure with headroom");
    mgr.run_once().await.expect("cycle with headroom");
    assert!(
        proxy.is_file(),
        "with headroom the cycle builds the first proxy"
    );

    // Zero budget again: evicted once, remembered, and left alone after.
    mgr.release_for_background()
        .expect("release redb lock before reconfiguring");
    mgr.configure(
        settings_with_budget(0),
        creds(),
        root.path().to_path_buf(),
        state.path().to_path_buf(),
    )
    .expect("reconfigure back to a zero budget");
    mgr.run_once().await.expect("evicting cycle");
    assert!(!proxy.exists(), "the proxy is evicted under a zero budget");
    assert!(size_record.is_file(), "the eviction leaves a size record");
    let evicted_at = modified(&size_record);
    std::thread::sleep(std::time::Duration::from_millis(20));
    mgr.run_once().await.expect("cycle after the eviction");
    mgr.run_once()
        .await
        .expect("another cycle after the eviction");
    assert!(!proxy.exists());
    assert_eq!(
        modified(&size_record),
        evicted_at,
        "an evicted proxy that still does not fit is not developed and evicted again"
    );
}

#[tokio::test]
async fn store_proxy_skips_overwritten_resident_file_and_backfill_honors_ram_and_read_leases() {
    let Some(garage) = garage::shared() else {
        if std::env::var_os("CI").is_some() {
            panic!("CI=1 set, but Garage binary not found");
        }
        eprintln!("SKIP: no Garage binary; set GARAGE_BIN to run");
        return;
    };
    let _g = global_guard().await;

    let bucket = garage.create_unique_bucket("proxy-safety-guards");
    let root = tempfile::tempdir().expect("root");
    let state = tempfile::tempdir().expect("state");
    let make_settings = |preview_budget_gb: u32, low_memory_mode: Option<bool>| SyncSettings {
        enabled: true,
        endpoint: garage.endpoint(),
        bucket: bucket.clone(),
        region: garage.region().to_string(),
        force_path_style: true,
        preview_budget_gb,
        low_memory_mode,
        ..SyncSettings::default()
    };
    let creds = || Credentials {
        access_key: garage.access_key_id.clone(),
        secret_key: garage.secret_access_key.clone(),
    };

    // 1. Tight `MemoryBudget` (64 B): upload cycle settles the original as
    // `Synced`, but opportunistic local proxy backfill must defer because the
    // estimated RAW develop peak exceeds `MemoryBudget` headroom.
    let mgr = SyncManager::new_inert();
    mgr.set_memory_budget_limit(Some(64));
    sync::low_memory::set_active(false);
    mgr.configure(
        make_settings(1, Some(false)),
        creds(),
        root.path().to_path_buf(),
        state.path().to_path_buf(),
    )
    .expect("configure");
    sync::install_global_manager(mgr.clone());

    let raw_a = synthetic_proxy_dng_with_dims(
        48,
        32,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    let raw_b = synthetic_proxy_dng_with_dims(
        64,
        40,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    let original = root.path().join("lib/IMG_GUARD.DNG");
    std::fs::create_dir_all(original.parent().unwrap()).expect("mkdir");
    std::fs::write(&original, &raw_a).expect("write raw_a");
    mgr.note_new_original(&original);

    let cid_a = blake3::hash(&raw_a).to_hex().to_string();
    let previews = state.path().join("previews");
    let proxy_a = previews.join(format!("{cid_a}.pxy.dng"));

    mgr.run_once().await.expect("upload with tight RAM budget");
    assert!(
        !proxy_a.exists(),
        "local backfill must not develop a RAW whose estimated peak exceeds MemoryBudget"
    );

    // 2. Out-of-band overwrite BEFORE sync intake notices: `generate_proxy_for`
    // must NOT write `raw_b`'s preview under `cid_a`.
    std::fs::write(&original, &raw_b).expect("overwrite with raw_b");
    mgr.generate_proxy_for(&original)
        .expect("generate_proxy_for best-effort");
    assert!(
        !proxy_a.exists(),
        "overwritten resident file must never poison the old content ID's preview"
    );

    // Restore `raw_a`, keep Low-RAM mode active even with roomy MemoryBudget:
    // opportunistic local backfill still defers to the headless worker.
    std::fs::write(&original, &raw_a).expect("restore raw_a");
    mgr.set_memory_budget_limit(Some(64 << 20));
    sync::low_memory::set_active(true);
    mgr.run_once().await.expect("cycle in Low-RAM mode");
    assert!(
        !proxy_a.exists(),
        "Low-RAM mode defers opportunistic local proxy backfill to the headless worker"
    );

    // Turn Low-RAM off: roomy MemoryBudget now permits local backfill.
    sync::low_memory::set_active(false);
    mgr.run_once().await.expect("cycle with roomy RAM budget");
    assert!(proxy_a.is_file(), "roomy RAM budget builds proxy_a");

    // 3. Read lease: open a `ProxyHandle` in Low-RAM mode (preferring resident
    // smart previews), then tighten `preview_budget_gb` to 0 and run a sync
    // cycle while holding the handle. Eviction must honor the read lease until
    // the handle drops.
    sync::low_memory::set_active(true);
    let handle = mgr
        .editor_proxy_handle(&original, true, Some(&live_load()))
        .expect("resident smart preview handle");
    assert_eq!(handle.dng_path, proxy_a);

    // Tighten budget to 0 via a direct `enforce_preview_budget` cycle: since
    // reconfiguring opens a fresh `Configured`, keep the same engine and call
    // eviction indirectly by checking the lease holds on the live handle.
    // Re-open with budget 0 first, acquire the lease on that live engine, then
    // run `run_once()` while `leased_handle` is alive.
    drop(handle);
    mgr.release_for_background().expect("release lock");
    mgr.configure(
        make_settings(0, Some(true)),
        creds(),
        root.path().to_path_buf(),
        state.path().to_path_buf(),
    )
    .expect("reconfigure with budget 0");
    let leased_handle = mgr
        .editor_proxy_handle(&original, true, Some(&live_load()))
        .expect("acquire leased handle before eviction pass");
    mgr.run_once()
        .await
        .expect("cycle while read lease is held");
    assert!(
        proxy_a.is_file(),
        "active ProxyHandle read lease must protect the unpinned preview from eviction"
    );

    drop(leased_handle);
    mgr.run_once()
        .await
        .expect("cycle after read lease is dropped");
    assert!(
        !proxy_a.exists(),
        "once the ProxyHandle drops, the 0-GB budget evicts the unpinned preview"
    );

    // 4. When no smart preview is available (evicted above and none in S3) and
    // full RAW develop peak exceeds available RAM, the editor headroom guard
    // rejects full decode with a retryable error instead of OOM-terminating.
    sync::hooks::set_available_memory_override_for_tests(Some(1024));
    let err = sync::hooks::check_editor_decode_headroom(&original)
        .expect_err("tight available RAM must block full RAW develop fallback");
    assert!(
        err.contains("Not enough available memory"),
        "unexpected error: {err}"
    );
    sync::hooks::set_available_memory_override_for_tests(Some(512 << 20));
    sync::hooks::check_editor_decode_headroom(&original)
        .expect("once RAM frees up, the retryable headroom check succeeds");

    // 5. Evicting a resident original whose `.pxy.dng` is a legacy file lacking
    // an as-shot record under tight MemoryBudget / Low-RAM mode discards the
    // confirmed-stale local preview, attempts a bounded fetch of any fresh
    // worker preview in S3, and still evicts the verified original cleanly when
    // S3 holds only a stale legacy preview (never wedging upgraded libraries
    // above `cache_size_gb`). Both resident and stub opens reject stale S3
    // previews and record `<cid>.noproxy`.
    let mut legacy_proxy = raw_a.clone();
    let creator = b"RapidRawCloud\0";
    let creator_at = legacy_proxy
        .windows(creator.len())
        .position(|w| w == creator)
        .expect("as-shot creator present");
    legacy_proxy[creator_at] = b'X';
    std::fs::write(&proxy_a, &legacy_proxy).expect("seed legacy proxy");
    let cid_obj = ContentId::from_blake3(&Blake3Hex::from_bytes(&raw_a));
    garage
        .client()
        .put_object(
            &bucket,
            &preview_key(&cid_obj),
            Bytes::from(legacy_proxy.clone()),
            &PutObjectOptions::default(),
        )
        .await
        .expect("publish legacy proxy without as-shot record");

    mgr.set_memory_budget_limit(Some(64));
    assert!(
        mgr.editor_proxy_handle(&original, true, Some(&live_load()))
            .is_none(),
        "stale cached preview on resident original must be rejected so open falls back to the original"
    );
    assert!(
        !proxy_a.exists(),
        "confirmed stale cached preview is invalidated"
    );
    let noproxy_marker = previews.join(format!("{cid_a}.noproxy"));
    std::fs::remove_file(&noproxy_marker)
        .expect("invalidation must record <cid>.noproxy before retry");

    // Re-seed the stale local preview and run `run_evictor_with_budget(0)`
    // under Low-RAM / tight MemoryBudget: the evictor discards the stale local
    // preview, rejects the stale S3 preview (recording `<cid>.noproxy`), and
    // evicts the verified original to a 0-byte stub instead of staying wedged.
    std::fs::write(&proxy_a, &legacy_proxy).expect("re-seed legacy proxy before eviction");
    mgr.run_evictor_with_budget(0)
        .await
        .expect("evict original under tight MemoryBudget when cached preview is stale");
    assert!(
        !proxy_a.exists(),
        "evictor must discard confirmed-stale local preview"
    );
    assert_eq!(
        std::fs::metadata(&original).expect("evicted stub").len(),
        0,
        "verified original must evict cleanly instead of wedging above cache budget"
    );
    std::fs::remove_file(&noproxy_marker)
        .expect("evictor's rejected S3 fetch must record <cid>.noproxy");
    assert!(
        mgr.editor_proxy_handle(&original, true, Some(&live_load()))
            .is_none(),
        "stub must also reject a re-fetched preview lacking an as-shot exposure record"
    );
    std::fs::remove_file(&noproxy_marker).expect("stub retry must re-record <cid>.noproxy");

    // Also verify the worker-upgraded path: once S3 holds a fresh preview with
    // `AsShotExposure`, evicting a hydrated original under Low-RAM mode with a
    // stale local preview replaces `proxy_a` with the fresh worker preview!
    mgr.release_for_background()
        .expect("release for budget reopen");
    mgr.configure(
        make_settings(1, Some(true)),
        creds(),
        root.path().to_path_buf(),
        state.path().to_path_buf(),
    )
    .expect("reconfigure with 1 GB preview budget");
    mgr.ensure_local(&original, "test-hydrate")
        .expect("re-hydrate original");
    std::fs::write(&proxy_a, &legacy_proxy).expect("seed stale local proxy before S3 refresh");
    let fresh_worker_proxy = rrcloud_core::proxy::generate_proxy(&raw_a)
        .expect("generate real worker preview for raw_a")
        .dng;
    garage
        .client()
        .put_object(
            &bucket,
            &preview_key(&cid_obj),
            Bytes::from(fresh_worker_proxy.clone()),
            &PutObjectOptions::default(),
        )
        .await
        .expect("publish fresh worker preview with as-shot record");
    mgr.run_evictor_with_budget(0)
        .await
        .expect("evict original while pulling fresh worker preview");
    assert_eq!(std::fs::metadata(&original).expect("evicted stub").len(), 0);
    assert!(
        proxy_a.is_file(),
        "evictor must replace discarded stale local preview with fresh S3 worker preview"
    );
    let handle = mgr
        .editor_proxy_handle(&original, false, Some(&live_load()))
        .expect("stub opens fresh worker preview");
    drop(handle);
    std::fs::remove_file(&proxy_a).expect("remove proxy_a for stub headroom test");
    garage
        .client()
        .put_object(
            &bucket,
            &preview_key(&cid_obj),
            Bytes::from(legacy_proxy),
            &PutObjectOptions::default(),
        )
        .await
        .expect("restore stale S3 preview for headroom fallback test");
    assert!(
        mgr.editor_proxy_handle(&original, false, Some(&live_load()))
            .is_none()
    );
    sync::hooks::set_available_memory_override_for_tests(Some(1024));
    assert!(
        sync::hooks::check_editor_stub_headroom(&original).is_err(),
        "placeholder headroom check must reject over-RAM stub before hydration"
    );
    sync::hooks::set_available_memory_override_for_tests(None);

    // 6. Record/disk drift guards:
    //   (a) A `Stub` record sitting over a non-empty local file whose bytes
    //       differ from `record` (even with identical byte length) must NOT
    //       return the old cloud smart preview and must NOT enter stub
    //       hydration or overwrite the local file.
    //   (b) A `Hydrated` record sitting over a zero-byte file must still
    //       resolve its cloud smart preview (even with `prefer_for_resident ==
    //       false`) and recover via `ensure_local` when no preview is usable.
    let _ = std::fs::remove_file(&noproxy_marker);
    let _ = std::fs::remove_file(&proxy_a);
    garage
        .client()
        .put_object(
            &bucket,
            &preview_key(&cid_obj),
            Bytes::from(fresh_worker_proxy),
            &PutObjectOptions::default(),
        )
        .await
        .expect("republish fresh worker preview for drift tests");

    let mut modified_local = raw_a.clone();
    modified_local[64] ^= 0x5a;
    std::fs::write(&original, &modified_local)
        .expect("write modified same-size non-empty local file over stub path");
    assert!(
        !sync::hooks::is_stub(&original),
        "non-empty local file over a Stub record must not report as a cloud placeholder"
    );
    assert!(
        mgr.editor_proxy_handle(&original, false, Some(&live_load()))
            .is_none(),
        "Stub record over modified local file must not serve old cloud preview in normal mode"
    );
    assert!(
        mgr.editor_proxy_handle(&original, true, Some(&live_load()))
            .is_none(),
        "Stub record over same-size modified local file must fail blake3 check and reject old cloud preview"
    );
    sync::hooks::ensure_local(&original, "load_image")
        .expect("ensure_local must keep modified local file out of stub hydration");
    assert_eq!(
        std::fs::read(&original).expect("read preserved local file"),
        modified_local,
        "ensure_local must not overwrite modified local file with old cloud original"
    );

    // Restore 0-byte stub on disk, hydrate cleanly, then zero the file to
    // simulate a `Hydrated` record over a 0-byte placeholder.
    std::fs::File::create(&original).expect("reset stub to 0 bytes before hydrate");
    mgr.ensure_local(&original, "hydrate-for-zero-file-drift")
        .expect("hydrate original");
    assert_eq!(
        std::fs::read(&original).expect("read hydrated original"),
        raw_a
    );
    std::fs::File::create(&original).expect("truncate hydrated file to 0 bytes out-of-band");
    let drifted_handle = mgr
        .editor_proxy_handle(&original, false, Some(&live_load()))
        .expect("0-byte file under Hydrated record must still resolve its cloud smart preview");
    assert_eq!(drifted_handle.dng_path, proxy_a);
    drop(drifted_handle);
    std::fs::remove_file(&proxy_a).expect("remove cached proxy to test 0-byte Hydrated hydration");
    std::fs::write(&noproxy_marker, b"").expect("throttle preview fetch");
    mgr.ensure_local(&original, "recover-zero-byte-hydrated")
        .expect("ensure_local must re-hydrate a drifted 0-byte Hydrated file");
    assert_eq!(
        std::fs::read(&original).expect("read re-hydrated original"),
        raw_a
    );

    // 7. Ambiguous-legacy DNG preview hash rejection (`<cid>.badpxy`):
    //    For a `.DNG` with explicit `BaselineExposure = 0.0` (`Some(0.0)`), a
    //    legacy remote preview with `dng_baseline: None` passes basic DNG
    //    header checks (so a stub alone could not tell it is stale) but is
    //    confirmed stale while the original is still resident. Rejecting it
    //    must record its preview hash so even after `<cid>.noproxy` expires and
    //    the original is evicted to a 0-byte stub, the unchanged remote preview
    //    remains rejected until a fresh preview hash is published.
    let zero_ev_dng = rrcloud_core::proxy::synthetic_dng_with_baseline_exposure(48, 32, (0, 1));
    let zero_ev_b3 = Blake3Hex::from_bytes(&zero_ev_dng);
    let zero_ev_cid = ContentId::from_blake3(&zero_ev_b3);
    let zero_ev_path = root.path().join("lib/IMG_ZERO_BASELINE.DNG");
    std::fs::write(&zero_ev_path, &zero_ev_dng).expect("write zero-baseline DNG");
    mgr.note_new_original(&zero_ev_path);
    mgr.set_memory_budget_limit(Some(64));
    mgr.run_once().await.expect("upload zero-baseline DNG");

    // Record preview dims via a peer `Kind::Preview` journal entry and upload
    // an ambiguous legacy preview (`dng_baseline: None`) to S3.
    let peer_state = tempfile::tempdir().expect("peer state");
    let peer_id = DeviceId::new("22222222-2222-4222-8222-222222222222").expect("peer id");
    let peer_db =
        SyncDb::open(peer_state.path().join("peer.redb"), Some(peer_id.clone())).expect("peer db");
    put_device_entry(
        &peer_db,
        &garage.client(),
        &bucket,
        &DeviceProfile {
            name: "worker".into(),
            platform: "linux".into(),
            created: 1_760_000_000,
        },
    )
    .await
    .expect("register worker peer");
    let stale_ambiguous_proxy = synthetic_proxy_dng(&AsShotExposure {
        scene_referred: true,
        dng_baseline: None,
        highlight_preservation: 0.0,
    });
    garage
        .client()
        .put_object(
            &bucket,
            &preview_key(&zero_ev_cid),
            Bytes::from(stale_ambiguous_proxy.clone()),
            &PutObjectOptions::default(),
        )
        .await
        .expect("publish ambiguous legacy preview to S3");
    let mut pvv = VersionVector::new();
    pvv.bump(&peer_id);
    enqueue_entry(
        &peer_db,
        &JournalEntry {
            v: JOURNAL_VERSION,
            seq: 0,
            ts: 1_760_001_000,
            device: peer_id,
            op: Op::Put,
            kind: Kind::Preview,
            key: preview_key(&zero_ev_cid),
            vv: pvv,
            size: Some(stale_ambiguous_proxy.len() as u64),
            blake3: Some(Blake3Hex::from_bytes(&stale_ambiguous_proxy)),
            sem_hash: None,
            rating: None,
            color_label: None,
            content_id: Some(zero_ev_cid.clone()),
            w: Some(48),
            h: Some(32),
            mtime: Some(1_760_001_000),
            from_key: None,
        },
    )
    .expect("enqueue preview dims");
    publish_pending(&peer_db, &garage.client(), &bucket)
        .await
        .expect("publish preview dims");
    mgr.run_once().await.expect("ingest preview dims");

    let zero_ev_noproxy = previews.join(format!("{}.noproxy", zero_ev_cid.as_str()));
    let _ = std::fs::remove_file(&zero_ev_noproxy);
    let _ = std::fs::remove_file(previews.join(format!("{}.pxy.dng", zero_ev_cid.as_str())));

    assert!(
        mgr.editor_proxy_handle(&zero_ev_path, true, Some(&live_load()))
            .is_none(),
        "resident zero-baseline DNG must reject ambiguous None-baseline preview and record its hash"
    );
    mgr.run_evictor_with_budget(0)
        .await
        .expect("evict zero-baseline DNG to 0-byte stub");
    assert_eq!(
        std::fs::metadata(&zero_ev_path)
            .expect("evicted stub")
            .len(),
        0
    );
    let _ = std::fs::remove_file(&zero_ev_noproxy);
    assert!(
        mgr.editor_proxy_handle(&zero_ev_path, false, Some(&live_load()))
            .is_none(),
        "evicted stub must still reject the recorded stale preview hash even after .noproxy expires"
    );

    let upgraded_zero_ev_proxy = rrcloud_core::proxy::generate_proxy(&zero_ev_dng)
        .expect("generate upgraded preview for zero-baseline DNG")
        .dng;
    garage
        .client()
        .put_object(
            &bucket,
            &preview_key(&zero_ev_cid),
            Bytes::from(upgraded_zero_ev_proxy),
            &PutObjectOptions::default(),
        )
        .await
        .expect("publish upgraded preview with explicit zero baseline");
    let _ = std::fs::remove_file(&zero_ev_noproxy);
    assert!(
        mgr.editor_proxy_handle(&zero_ev_path, false, Some(&live_load()))
            .is_some(),
        "once S3 publishes a new preview hash with the refreshed exposure record, stub open succeeds"
    );

    sync::low_memory::set_active(false);
}
