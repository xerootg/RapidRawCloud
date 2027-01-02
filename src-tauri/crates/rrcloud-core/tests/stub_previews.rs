//! §4.3 / §4.4 remote smart-preview (`.pxy.dng`) download, recency prefetch,
//! `preview_budget_gb` LRU store eviction, and `(w, h)` backfill for
//! dock/phone originals whose smart preview was generated later by the worker.

mod common;

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use common::garage;
use common::sync::{dev, open_db, rel, DEV_A, DEV_B};
use common::transfer as h;
use futures::StreamExt as _;
use rrcloud_core::as_shot::AsShotExposure;
use rrcloud_core::clock::VersionVector;
use rrcloud_core::engine::EngineConsumer;
use rrcloud_core::journal::{JournalEntry, Kind, Op, JOURNAL_VERSION};
use rrcloud_core::keys::{library_key, preview_key, thumb_key, ThumbSize};
use rrcloud_core::proxy::{
    synthetic_proxy_dng, synthetic_proxy_dng_with_dims, validate_proxy_dng, PROXY_LONG_EDGE,
};
use rrcloud_core::publisher::{enqueue_entry, publish_pending, put_device_entry, DeviceProfile};
use rrcloud_core::reader::{self, JournalConsumer};
use rrcloud_core::s3::{ByteStream, PutObjectOptions, S3Api, S3Error};
use rrcloud_core::semhash::{Blake3Hex, ContentId};
use rrcloud_core::state::ItemState;
use rrcloud_core::transfer::{
    admit_local_proxy, enforce_preview_store_budget, enforce_preview_store_budget_with_leases,
    evict_preview_store, fetch_stub_preview, fetch_stub_preview_cancellable,
    fetch_stub_preview_with, invalidate_cached_stub_preview, preview_budget_remaining,
    pump_stub_previews, pump_stub_previews_budgeted, pump_stub_previews_budgeted_with_leases,
    pump_stub_thumbs_budgeted, stub_content_id, stub_preview_path, stub_preview_present,
    stub_small_thumb_present, stub_thumb_path, CancelFlag, LocalProxyAdmission, PreviewFetch,
    PreviewLeaseSet, TransferError, MAX_STUB_PREVIEW_BYTES, MAX_STUB_THUMB_BYTES,
};
use rrcloud_core::worker::{self, CycleOptions, Worker, WorkerConfig};

fn valid_proxy_bytes() -> Vec<u8> {
    synthetic_proxy_dng(&AsShotExposure {
        scene_referred: true,
        dng_baseline: None,
        highlight_preservation: 0.66,
    })
}

fn cid_of(seed: &[u8]) -> (Blake3Hex, ContentId) {
    let b3 = Blake3Hex::from_bytes(seed);
    let cid = ContentId::from_blake3(&b3);
    (b3, cid)
}

#[tokio::test]
async fn fetch_stub_preview_validates_tag_throttles_misses_and_skips_present() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-preview-fetch");
    let s3 = g.client();
    let previews = tempfile::tempdir().expect("previews dir");
    let opts = PutObjectOptions::default();

    let (_, cid_ok) = cid_of(b"orig-ok");
    let (_, cid_miss) = cid_of(b"orig-miss");
    let (_, cid_bad) = cid_of(b"orig-bad");

    let proxy_bytes = valid_proxy_bytes();
    s3.put_object(
        &bucket,
        &preview_key(&cid_ok),
        Bytes::from(proxy_bytes.clone()),
        &opts,
    )
    .await
    .expect("put valid proxy");

    // Hostile / mislabeled object at the preview key (not a RapidRawCloud/pxy1 DNG).
    s3.put_object(
        &bucket,
        &preview_key(&cid_bad),
        Bytes::from_static(b"not a valid proxy dng"),
        &opts,
    )
    .await
    .expect("put invalid proxy");

    // 1. Valid proxy installs atomically and subsequent calls return Present.
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid_ok)
            .await
            .expect("fetch valid"),
        PreviewFetch::Fetched
    );
    assert!(stub_preview_present(previews.path(), &cid_ok));
    assert_eq!(
        std::fs::read(stub_preview_path(previews.path(), &cid_ok)).expect("read proxy"),
        proxy_bytes
    );
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid_ok)
            .await
            .expect("present"),
        PreviewFetch::Present
    );

    // 2. Invalid bytes and oversized (> PROXY_LONG_EDGE) tagged DNGs are rejected
    // and never written to the durable store.
    let err = fetch_stub_preview(&s3, &bucket, previews.path(), &cid_bad)
        .await
        .expect_err("corrupt preview must fail");
    assert!(
        matches!(err, TransferError::PreviewInvalid { .. }),
        "expected PreviewInvalid, got {err:?}"
    );
    assert!(!stub_preview_present(previews.path(), &cid_bad));

    let oversized_proxy = synthetic_proxy_dng_with_dims(
        (PROXY_LONG_EDGE as usize) + 64,
        16,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.66,
        },
    );
    assert!(
        validate_proxy_dng(&oversized_proxy).is_err(),
        "oversized tagged DNG must fail dimension validation"
    );
    let (_, cid_oversized) = cid_of(b"orig-oversized");
    s3.put_object(
        &bucket,
        &preview_key(&cid_oversized),
        Bytes::from(oversized_proxy),
        &opts,
    )
    .await
    .expect("put oversized proxy");
    let err_over = fetch_stub_preview(&s3, &bucket, previews.path(), &cid_oversized)
        .await
        .expect_err("oversized tagged preview must fail");
    assert!(matches!(err_over, TransferError::PreviewInvalid { .. }));
    assert!(!stub_preview_present(previews.path(), &cid_oversized));

    // 3. Unpublished preview writes negative-cache marker and throttles until expiry.
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid_miss)
            .await
            .expect("not published"),
        PreviewFetch::NotPublished
    );
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid_miss)
            .await
            .expect("throttled"),
        PreviewFetch::Throttled
    );

    // Once published, an expired throttle window fetches it cleanly.
    s3.put_object(
        &bucket,
        &preview_key(&cid_miss),
        Bytes::from(proxy_bytes),
        &opts,
    )
    .await
    .expect("put late proxy");
    assert_eq!(
        fetch_stub_preview_with(&s3, &bucket, previews.path(), &cid_miss, Duration::ZERO)
            .await
            .expect("fetch after publish"),
        PreviewFetch::Fetched
    );
    assert!(stub_preview_present(previews.path(), &cid_miss));
}

#[tokio::test]
async fn pump_stub_previews_honors_recency_window_pinning_and_newest_first_order() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-preview-pump");
    let s3 = g.client();
    let previews = tempfile::tempdir().expect("previews dir");
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let proxy = Bytes::from(valid_proxy_bytes());

    let now_unix = 1_800_000_000i64;
    let day = 86_400i64;

    // Seed 4 stubs:
    // - old_pinned (400 days old, pinned) -> eligible, highest priority
    // - newest_recent (5 days old) -> eligible, second
    // - older_recent (30 days old) -> eligible, third
    // - too_old_unpinned (400 days old, unpinned) -> skipped outside 3-month window
    // - no_dims (2 days old, w/h = None) -> skipped (cannot enter proxy mode without dims)
    let cases = [
        ("2025/old_pinned.NEF", now_unix - 400 * day, true, true),
        ("2026/newest.NEF", now_unix - 5 * day, false, true),
        ("2026/older.NEF", now_unix - 30 * day, false, true),
        ("2025/too_old.NEF", now_unix - 400 * day, false, true),
        ("2026/no_dims.NEF", now_unix - 2 * day, false, false),
    ];

    for (path, mtime, pinned, has_dims) in cases {
        let rk = rel(path);
        let (b3, cid) = cid_of(path.as_bytes());
        s3.put_object(&bucket, &preview_key(&cid), proxy.clone(), &opts)
            .await
            .expect("put proxy");
        let mut rec = h::item_record(
            Kind::Original,
            ItemState::Stub,
            10_000_000,
            mtime * 1_000_000_000,
            db.device_id(),
        );
        rec.blake3 = Some(b3);
        rec.pinned = pinned;
        if has_dims {
            rec.w = Some(6048);
            rec.h = Some(4032);
        }
        assert!(db.insert_item(&rk, &rec).expect("insert stub"));
    }

    // Budget of 2 fetches on a 3-month window must pull pinned first, then newest.
    let s1 = pump_stub_previews(
        &db,
        &s3,
        &bucket,
        previews.path(),
        3,
        now_unix,
        &CancelFlag::new(),
        2,
    )
    .await
    .expect("pump 1");
    assert_eq!(
        s1.fetched,
        vec![rel("2025/old_pinned.NEF"), rel("2026/newest.NEF")]
    );

    // Next pass pulls the remaining in-window stub and leaves out-of-window / dim-less stubs alone.
    let s2 = pump_stub_previews(
        &db,
        &s3,
        &bucket,
        previews.path(),
        3,
        now_unix,
        &CancelFlag::new(),
        10,
    )
    .await
    .expect("pump 2");
    assert_eq!(s2.fetched, vec![rel("2026/older.NEF")]);
    assert!(!stub_preview_present(
        previews.path(),
        &cid_of(b"2025/too_old.NEF").1
    ));
    assert!(!stub_preview_present(
        previews.path(),
        &cid_of(b"2026/no_dims.NEF").1
    ));
}

#[test]
fn evict_preview_store_reclaims_oldest_proxies_and_medium_thumbs_preserving_small_and_protected() {
    let previews = tempfile::tempdir().expect("previews");
    let thumbs = tempfile::tempdir().expect("thumbs");

    let (_, cid_oldest) = cid_of(b"oldest");
    let (_, cid_protected) = cid_of(b"protected");
    let (_, cid_newest) = cid_of(b"newest");

    let p_oldest = stub_preview_path(previews.path(), &cid_oldest);
    let p_protected = stub_preview_path(previews.path(), &cid_protected);
    let p_newest = stub_preview_path(previews.path(), &cid_newest);
    let m_oldest = stub_thumb_path(thumbs.path(), &cid_oldest, ThumbSize::Medium);
    let m_preview_dir = stub_thumb_path(previews.path(), &cid_oldest, ThumbSize::Medium);
    let s_oldest = stub_thumb_path(thumbs.path(), &cid_oldest, ThumbSize::Small);

    std::fs::write(&p_oldest, vec![1u8; 4000]).unwrap();
    std::fs::write(&m_oldest, vec![2u8; 1000]).unwrap();
    std::fs::write(&m_preview_dir, vec![6u8; 500]).unwrap(); // medium JPEG in previews_dir (store_proxy)
    std::fs::write(&s_oldest, vec![3u8; 5000]).unwrap(); // small thumb: excluded from eviction
    std::fs::write(&p_protected, vec![4u8; 4000]).unwrap();
    std::fs::write(&p_newest, vec![5u8; 4000]).unwrap();

    let t = |secs: u64| UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs);
    rrcloud_core::mtime::set_mtime(&p_protected, t(10)).unwrap(); // oldest of all, but protected!
    rrcloud_core::mtime::set_mtime(&m_preview_dir, t(15)).unwrap();
    rrcloud_core::mtime::set_mtime(&m_oldest, t(20)).unwrap();
    rrcloud_core::mtime::set_mtime(&p_oldest, t(30)).unwrap();
    rrcloud_core::mtime::set_mtime(&p_newest, SystemTime::now()).unwrap();

    let mut protected = HashSet::new();
    protected.insert(cid_protected.clone());

    // Total counted = 4000 + 1000 + 500 + 4000 + 4000 = 13500 bytes (small thumb 5000 excluded).
    // Budget = 8000 bytes -> must evict m_preview_dir (500) + m_oldest (1000) + p_oldest (4000)
    // = 5500 reclaimed, leaving p_protected (4000) + p_newest (4000) = 8000, plus s_oldest untouched!
    let reclaimed =
        evict_preview_store(previews.path(), thumbs.path(), 8000, &protected).expect("evict");
    assert_eq!(reclaimed, 5500);
    assert!(
        !m_preview_dir.exists(),
        "medium thumb in previews_dir evicted"
    );
    assert!(!m_oldest.exists(), "oldest medium thumb evicted");
    assert!(!p_oldest.exists(), "oldest proxy evicted");
    assert!(
        p_protected.exists(),
        "protected proxy kept despite oldest mtime"
    );
    assert!(p_newest.exists(), "newest proxy kept");
    assert!(
        s_oldest.exists(),
        "small grid thumb never evicted by preview budget"
    );
}

#[test]
fn preview_put_and_equal_vv_manifest_backfill_dimensions_onto_dock_original_stub() {
    let root = tempfile::tempdir().expect("sync root");
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let dock = dev(DEV_B);

    let rk = rel("DCIM/100NZ7_2/_DSC0001.NEF");
    let (b3, cid) = cid_of(b"nef-bytes-from-dock");
    let mut vv = VersionVector::new();
    vv.bump(&dock);

    // 1. Dock journals `Op::Put` for `Kind::Original` with `blake3` only (no `content_id`, no `w`/`h`).
    let orig_put = JournalEntry {
        v: JOURNAL_VERSION,
        seq: 1,
        ts: 1_750_000_000,
        device: dock.clone(),
        op: Op::Put,
        kind: Kind::Original,
        key: library_key(&rk),
        vv: vv.clone(),
        size: Some(48_000_000),
        blake3: Some(b3.clone()),
        sem_hash: None,
        rating: None,
        color_label: None,
        content_id: None,
        w: None,
        h: None,
        mtime: Some(1_750_000_000),
        from_key: None,
    };

    let mut sink = ();
    let mut consumer = EngineConsumer::new(&db, root.path(), &mut sink).expect("consumer");
    db.with_txn_err::<(), Box<dyn std::error::Error + Send + Sync>>(|txn| {
        consumer.apply(txn, &orig_put)
    })
    .expect("apply dock put");

    let rec = db.get_item(&rk).unwrap().expect("record created");
    assert_eq!(rec.w, None);
    assert_eq!(rec.h, None);

    // 2. Worker backfills smart preview and publishes `Kind::Preview` with measured `(w, h)`.
    let preview_put = JournalEntry {
        v: JOURNAL_VERSION,
        seq: 2,
        ts: 1_750_000_100,
        device: dock.clone(),
        op: Op::Put,
        kind: Kind::Preview,
        key: preview_key(&cid),
        vv: vv.clone(),
        size: Some(8_000_000),
        blake3: Some(Blake3Hex::from_bytes(b"proxy-bytes")),
        sem_hash: None,
        rating: None,
        color_label: None,
        content_id: Some(cid.clone()),
        w: Some(8256),
        h: Some(5504),
        mtime: None,
        from_key: None,
    };

    db.with_txn_err::<(), Box<dyn std::error::Error + Send + Sync>>(|txn| {
        consumer.apply(txn, &preview_put)
    })
    .expect("apply preview put");

    let rec = db.get_item(&rk).unwrap().expect("record updated");
    assert_eq!(rec.w, Some(8256));
    assert_eq!(rec.h, Some(5504));
    assert_eq!(rec.content_id, Some(cid.clone()));

    // 3. Also verify the equal-vv manifest merge path (when a client learned
    // the dock's `w: None` row first and then merged the worker's `Kind::Original`
    // manifest row at the identical `vv` carrying `w`/`h`).
    let rk2 = rel("DCIM/100NZ7_2/_DSC0002.NEF");
    let (b3_2, cid_2) = cid_of(b"second-nef-from-dock");
    let mut orig2 = orig_put.clone();
    orig2.seq = 3;
    orig2.key = library_key(&rk2);
    orig2.blake3 = Some(b3_2.clone());
    db.with_txn_err::<(), Box<dyn std::error::Error + Send + Sync>>(|txn| {
        consumer.apply(txn, &orig2)
    })
    .expect("apply second dock put");

    let mut worker_manifest_put = orig2.clone();
    worker_manifest_put.seq = 0; // synthetic manifest merge entry
    worker_manifest_put.content_id = Some(cid_2.clone());
    worker_manifest_put.w = Some(6048);
    worker_manifest_put.h = Some(4032);
    db.with_txn_err::<(), Box<dyn std::error::Error + Send + Sync>>(|txn| {
        consumer.apply(txn, &worker_manifest_put)
    })
    .expect("apply equal-vv worker manifest put");

    let rec2 = db.get_item(&rk2).unwrap().expect("second record updated");
    assert_eq!(rec2.w, Some(6048));
    assert_eq!(rec2.h, Some(4032));
    assert_eq!(rec2.content_id, Some(cid_2));
}

#[tokio::test]
async fn concurrent_fetch_stub_preview_writers_never_collide_on_temp_files() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-preview-concurrent");
    let s3 = g.client();
    let previews = tempfile::tempdir().expect("previews dir");
    let (_, cid) = cid_of(b"concurrent-orig");
    let proxy_bytes = valid_proxy_bytes();
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from(proxy_bytes.clone()),
        &PutObjectOptions::default(),
    )
    .await
    .expect("put valid proxy");

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let client = g.client();
        let b = bucket.clone();
        let dir = previews.path().to_path_buf();
        let c = cid.clone();
        tasks.push(tokio::spawn(async move {
            fetch_stub_preview(&client, &b, &dir, &c).await
        }));
    }
    for task in tasks {
        let res = task.await.expect("join").expect("fetch must not fail");
        assert!(matches!(res, PreviewFetch::Fetched | PreviewFetch::Present));
    }
    assert_eq!(
        std::fs::read(stub_preview_path(previews.path(), &cid)).expect("installed bytes"),
        proxy_bytes
    );
}

#[tokio::test]
async fn preview_dimensions_converge_across_separate_writers_in_both_poll_orders() {
    let Some(g) = garage::shared() else {
        return;
    };
    let opts = PutObjectOptions::default();

    // Order A: worker's device ID sorts BEFORE dock's device ID, so a fresh
    // client's `reader::poll` consumes `Kind::Preview` BEFORE `Kind::Original`.
    // Order B: dock's device ID sorts BEFORE worker's device ID, so a fresh
    // client consumes `Kind::Original` BEFORE `Kind::Preview`.
    let pairs = [
        (
            "preview-before-orig",
            "11111111-1111-4111-8111-111111111111", // worker first
            "99999999-9999-4999-8999-999999999999", // dock second
        ),
        (
            "orig-before-preview",
            "99999999-9999-4999-8999-999999999999", // worker second
            "11111111-1111-4111-8111-111111111111", // dock first
        ),
    ];

    for (tag, worker_uuid, dock_uuid) in pairs {
        let bucket = g.create_unique_bucket(tag);
        let s3 = g.client();
        let worker_dev = rrcloud_core::clock::DeviceId::new(worker_uuid).unwrap();
        let dock_dev = rrcloud_core::clock::DeviceId::new(dock_uuid).unwrap();

        let (_wd, _wp, worker_db) = open_db(&worker_dev);
        let (_dd, _dp, dock_db) = open_db(&dock_dev);
        for (db, name) in [(&worker_db, "worker"), (&dock_db, "dock")] {
            put_device_entry(
                db,
                &s3,
                &bucket,
                &DeviceProfile {
                    name: name.into(),
                    platform: "linux".into(),
                    created: 1_760_000_000,
                },
            )
            .await
            .unwrap();
        }

        let rk = rel("DCIM/100NZ7_2/_DSC0777.NEF");
        let (b3, cid) = cid_of(tag.as_bytes());
        let mut vv = VersionVector::new();
        vv.bump(&dock_dev);

        enqueue_entry(
            &dock_db,
            &JournalEntry {
                v: JOURNAL_VERSION,
                seq: 0,
                ts: 1_760_000_010,
                device: dock_dev.clone(),
                op: Op::Put,
                kind: Kind::Original,
                key: library_key(&rk),
                vv: vv.clone(),
                size: Some(42_000_000),
                blake3: Some(b3),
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
        .unwrap();
        publish_pending(&dock_db, &s3, &bucket).await.unwrap();

        let proxy = valid_proxy_bytes();
        s3.put_object(
            &bucket,
            &preview_key(&cid),
            Bytes::from(proxy.clone()),
            &opts,
        )
        .await
        .unwrap();
        enqueue_entry(
            &worker_db,
            &JournalEntry {
                v: JOURNAL_VERSION,
                seq: 0,
                ts: 1_760_000_020,
                device: worker_dev.clone(),
                op: Op::Put,
                kind: Kind::Preview,
                key: preview_key(&cid),
                vv,
                size: Some(proxy.len() as u64),
                blake3: Some(Blake3Hex::from_bytes(&proxy)),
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
        .unwrap();
        publish_pending(&worker_db, &s3, &bucket).await.unwrap();

        // Fresh consuming client polls both writers in one pass.
        let client_dev =
            rrcloud_core::clock::DeviceId::new("55555555-5555-4555-8555-555555555555").unwrap();
        let (_cd, _cp, client_db) = open_db(&client_dev);
        let client_root = tempfile::tempdir().unwrap();
        let mut sink = ();
        let mut consumer = EngineConsumer::new(&client_db, client_root.path(), &mut sink).unwrap();
        reader::poll(&client_db, &s3, &bucket, &mut consumer)
            .await
            .expect("poll both writers");

        let rec = client_db
            .get_item(&rk)
            .unwrap()
            .expect("original record created");
        assert_eq!(rec.w, Some(8256), "order {tag}: width populated");
        assert_eq!(rec.h, Some(5504), "order {tag}: height populated");
        assert_eq!(rec.content_id, Some(cid), "order {tag}: content_id derived");
    }
}

#[tokio::test]
async fn worker_backfills_blake3_only_dock_original_and_reconciles_existing_preview_dims_once() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("worker-dock-dims");
    let s3 = g.client();
    let opts = PutObjectOptions::default();

    let dock_dev = dev(DEV_A);
    let (_dd, _dp, dock_db) = open_db(&dock_dev);
    put_device_entry(
        &dock_db,
        &s3,
        &bucket,
        &DeviceProfile {
            name: "dock".into(),
            platform: "esp32".into(),
            created: 1_760_000_000,
        },
    )
    .await
    .unwrap();

    // Two decodable originals uploaded by a blake3-only dock (`content_id: None`, `w/h: None`):
    // - `rk_fresh`: no preview in bucket yet -> worker must derive `content_id` from `blake3`,
    //   generate `.pxy.dng` + thumbs, and publish `Kind::Preview` with `(16, 12)`.
    // - `rk_upgraded`: `.pxy.dng` ALREADY exists in S3 from a pre-upgrade worker (with no
    //   dimension-bearing `Kind::Preview` after the client's cursor) -> worker must measure
    //   and advertise `(20, 14)` once WITHOUT regenerating or overwriting `.pxy.dng`!
    let orig_fresh = synthetic_proxy_dng_with_dims(
        16,
        12,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    let orig_upgraded = synthetic_proxy_dng_with_dims(
        20,
        14,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    let rk_fresh = rel("DCIM/100DOCK/DSC_0001.DNG");
    let rk_upgraded = rel("DCIM/100DOCK/DSC_0002.DNG");

    for (rk, bytes, pre_seed_preview) in [
        (&rk_fresh, &orig_fresh, false),
        (&rk_upgraded, &orig_upgraded, true),
    ] {
        let b3 = Blake3Hex::from_bytes(bytes);
        let cid = ContentId::from_blake3(&b3);
        s3.put_object(&bucket, &library_key(rk), Bytes::from(bytes.clone()), &opts)
            .await
            .unwrap();
        if pre_seed_preview {
            // Plant a sentinel valid `.pxy.dng` (8x6, matching `orig_upgraded`'s
            // exposure) already in S3 so we can assert the worker does NOT
            // regenerate or overwrite it when reconciling dimensions.
            let pre_existing = synthetic_proxy_dng(
                &AsShotExposure::from_original_bytes(bytes).expect("exposure from orig_upgraded"),
            );
            s3.put_object(
                &bucket,
                &preview_key(&cid),
                Bytes::from(pre_existing),
                &opts,
            )
            .await
            .unwrap();
        }
        let mut vv = VersionVector::new();
        vv.bump(&dock_dev);
        enqueue_entry(
            &dock_db,
            &JournalEntry {
                v: JOURNAL_VERSION,
                seq: 0,
                ts: 1_760_000_100,
                device: dock_dev.clone(),
                op: Op::Put,
                kind: Kind::Original,
                key: library_key(rk),
                vv,
                size: Some(bytes.len() as u64),
                blake3: Some(b3),
                sem_hash: None,
                rating: None,
                color_label: None,
                content_id: None,
                w: None,
                h: None,
                mtime: Some(1_760_000_100),
                from_key: None,
            },
        )
        .unwrap();
    }
    publish_pending(&dock_db, &s3, &bucket).await.unwrap();

    // Client polls BEFORE the worker runs (so `rk_upgraded` is a dimensionless stub on the client).
    let client_dev = dev(DEV_B);
    let (_cd, _cp, client_db) = open_db(&client_dev);
    let client_root = tempfile::tempdir().unwrap();
    {
        let mut sink = ();
        let mut consumer = EngineConsumer::new(&client_db, client_root.path(), &mut sink).unwrap();
        reader::poll(&client_db, &s3, &bucket, &mut consumer)
            .await
            .unwrap();
    }
    assert_eq!(client_db.get_item(&rk_fresh).unwrap().unwrap().w, None);
    assert_eq!(client_db.get_item(&rk_upgraded).unwrap().unwrap().w, None);

    // Run real `worker::run_cycle`!
    let worker_state = tempfile::tempdir().unwrap();
    let s3_cfg = g.s3_config();
    let wcfg = WorkerConfig {
        state_dir: Some(worker_state.path().to_path_buf()),
        endpoint: s3_cfg.endpoint,
        bucket: bucket.clone(),
        region: s3_cfg.region,
        access_key_id: s3_cfg.access_key_id,
        secret_access_key: s3_cfg.secret_access_key,
    };
    let worker = Worker::open(&wcfg).expect("open worker");
    let report1 = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("worker cycle 1");
    assert_eq!(
        report1.previews_backfilled,
        vec![rk_fresh.clone()],
        "blake3-only dock original must be backfilled, while existing preview is not regenerated"
    );
    assert_eq!(report1.previews_put, 1);

    // Confirm the pre-seeded `.pxy.dng` for `rk_upgraded` was NOT overwritten.
    let cid_upgraded = ContentId::from_blake3(&Blake3Hex::from_bytes(&orig_upgraded));
    let stored_upgraded_pxy = s3
        .get_object(&bucket, &preview_key(&cid_upgraded), None)
        .await
        .unwrap()
        .body
        .collect_capped(1024 * 1024)
        .await
        .unwrap();
    assert_eq!(
        stored_upgraded_pxy.as_ref(),
        synthetic_proxy_dng(
            &AsShotExposure::from_original_bytes(&orig_upgraded)
                .expect("exposure from orig_upgraded")
        )
        .as_slice()
    );

    // Client polls again -> BOTH stubs now carry measured `(w, h)` and derived `content_id`!
    {
        let mut sink = ();
        let mut consumer = EngineConsumer::new(&client_db, client_root.path(), &mut sink).unwrap();
        reader::poll(&client_db, &s3, &bucket, &mut consumer)
            .await
            .unwrap();
    }
    let rec_fresh = client_db.get_item(&rk_fresh).unwrap().unwrap();
    assert_eq!((rec_fresh.w, rec_fresh.h), (Some(16), Some(12)));
    let rec_upgraded = client_db.get_item(&rk_upgraded).unwrap().unwrap();
    assert_eq!((rec_upgraded.w, rec_upgraded.h), (Some(20), Some(14)));
    assert_eq!(rec_upgraded.content_id, Some(cid_upgraded));

    // Second worker cycle is completely idle (no duplicate re-advertisement).
    let report2 = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("worker cycle 2");
    assert!(report2.previews_backfilled.is_empty());
    assert_eq!(report2.journal_entries_published, 0);
}

#[tokio::test]
async fn budgeted_pumps_prioritize_small_thumbs_and_avoid_unpinned_thrash_at_full_budget() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-budget-aware");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();

    let now_unix = 1_800_000_000i64;
    let proxy = Bytes::from(valid_proxy_bytes());

    // Pre-fill `previews` with an existing resident file exceeding a 100-byte budget.
    let (_, cid_resident) = cid_of(b"already-resident");
    std::fs::write(
        stub_preview_path(previews.path(), &cid_resident),
        vec![9u8; 500],
    )
    .unwrap();

    // Two stubs: one unpinned, one pinned.
    for (name, pinned) in [("2026/unpinned.NEF", false), ("2026/pinned.NEF", true)] {
        let rk = rel(name);
        let (b3, cid) = cid_of(name.as_bytes());
        s3.put_object(&bucket, &preview_key(&cid), proxy.clone(), &opts)
            .await
            .unwrap();
        s3.put_object(
            &bucket,
            &thumb_key(&cid, ThumbSize::Small),
            Bytes::from_static(b"small-jpeg"),
            &opts,
        )
        .await
        .unwrap();
        s3.put_object(
            &bucket,
            &thumb_key(&cid, ThumbSize::Medium),
            Bytes::from_static(b"medium-jpeg-payload"),
            &opts,
        )
        .await
        .unwrap();
        let mut rec = h::item_record(
            Kind::Original,
            ItemState::Stub,
            10_000_000,
            now_unix * 1_000_000_000,
            db.device_id(),
        );
        rec.blake3 = Some(b3);
        rec.pinned = pinned;
        rec.w = Some(6000);
        rec.h = Some(4000);
        assert!(db.insert_item(&rk, &rec).unwrap());
    }

    let (_, cid_unpinned) = cid_of(b"2026/unpinned.NEF");
    let (_, cid_pinned) = cid_of(b"2026/pinned.NEF");

    // 1. At a full budget (100 bytes < 500 resident), `pump_stub_thumbs_budgeted` STILL
    // fetches `_small.jpg` for BOTH stubs so grid tiles light up, fetches `_medium.jpg`
    // ONLY for the pinned stub, and skips unpinned `_medium.jpg`!
    let ts = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 100)),
        None,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(ts.fetched.len(), 2);
    assert!(stub_small_thumb_present(thumbs.path(), &cid_unpinned));
    assert!(stub_small_thumb_present(thumbs.path(), &cid_pinned));
    assert!(
        !stub_thumb_path(thumbs.path(), &cid_unpinned, ThumbSize::Medium).exists(),
        "unpinned medium thumb not downloaded into an already-full budget"
    );
    assert!(
        stub_thumb_path(thumbs.path(), &cid_pinned, ThumbSize::Medium).exists(),
        "pinned medium thumb bypasses full budget"
    );

    // 2. Likewise `pump_stub_previews_budgeted` fetches ONLY the pinned `.pxy.dng`
    // and refuses to churn the unpinned `.pxy.dng` at a full budget.
    let ps = pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), 100)),
        12,
        now_unix,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(ps.fetched, vec![rel("2026/pinned.NEF")]);
    assert!(stub_preview_present(previews.path(), &cid_pinned));
    assert!(!stub_preview_present(previews.path(), &cid_unpinned));
}

/// PR 68 review, finding 1. `content_id` and `blake3` are separate journal
/// fields and content equality matches on `blake3`, so a content-equal
/// replay can advertise ANOTHER original's `content_id`. Filling that id
/// onto the record would make the editor open the other photo's smart
/// preview. And the reverse gap: preview metadata that arrived first must
/// still give a later original its `content_id` even when that original's
/// put already carries both dimensions (§2.10 compaction and the §4.4
/// editor key the preview by the explicit id).
#[test]
fn content_equal_replay_never_persists_a_conflicting_content_id_and_preview_first_fills_the_id() {
    let root = tempfile::tempdir().expect("sync root");
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let dock = dev(DEV_B);
    let mut vv = VersionVector::new();
    vv.bump(&dock);
    let mut sink = ();
    let mut consumer = EngineConsumer::new(&db, root.path(), &mut sink).expect("consumer");
    let mut apply = |entry: &JournalEntry| {
        db.with_txn_err::<(), Box<dyn std::error::Error + Send + Sync>>(|txn| {
            consumer.apply(txn, entry)
        })
        .expect("apply");
    };

    // 1. An original known by blake3 with BOTH dimensions but no content id.
    let rk = rel("DCIM/100NZ7_2/_DSC0100.NEF");
    let (b3, cid) = cid_of(b"the-real-bytes");
    let (_, victim) = cid_of(b"another-photo-entirely");
    let orig_put = JournalEntry {
        v: JOURNAL_VERSION,
        seq: 1,
        ts: 1_750_000_000,
        device: dock.clone(),
        op: Op::Put,
        kind: Kind::Original,
        key: library_key(&rk),
        vv: vv.clone(),
        size: Some(48_000_000),
        blake3: Some(b3.clone()),
        sem_hash: None,
        rating: None,
        color_label: None,
        content_id: None,
        w: Some(8256),
        h: Some(5504),
        mtime: Some(1_750_000_000),
        from_key: None,
    };
    apply(&orig_put);
    assert_eq!(db.get_item(&rk).unwrap().unwrap().content_id, None);

    // The equal-vv, same-blake3 replay advertising the victim's id.
    let mut spoof = orig_put.clone();
    spoof.seq = 0;
    spoof.content_id = Some(victim.clone());
    apply(&spoof);
    let rec = db.get_item(&rk).unwrap().unwrap();
    assert_ne!(
        rec.content_id,
        Some(victim.clone()),
        "a content id that is not the matched blake3 must never be filled"
    );
    assert_eq!(rec.content_id, None);
    assert_eq!((rec.w, rec.h), (Some(8256), Some(5504)));

    // A consistent replay still fills the id.
    let mut honest = orig_put.clone();
    honest.seq = 0;
    honest.content_id = Some(cid.clone());
    apply(&honest);
    assert_eq!(db.get_item(&rk).unwrap().unwrap().content_id, Some(cid));

    // 2. Preview metadata first, then an original put that already carries
    // both dimensions but no content id.
    let rk2 = rel("DCIM/100NZ7_2/_DSC0101.NEF");
    let (b3_2, cid_2) = cid_of(b"preview-arrives-first");
    let mut preview_put = orig_put.clone();
    preview_put.seq = 2;
    preview_put.kind = Kind::Preview;
    preview_put.key = preview_key(&cid_2);
    preview_put.blake3 = Some(Blake3Hex::from_bytes(b"proxy-bytes"));
    preview_put.content_id = Some(cid_2.clone());
    preview_put.w = Some(6048);
    preview_put.h = Some(4032);
    preview_put.mtime = None;
    apply(&preview_put);

    let mut orig2 = orig_put.clone();
    orig2.seq = 3;
    orig2.key = library_key(&rk2);
    orig2.blake3 = Some(b3_2);
    orig2.w = Some(6048);
    orig2.h = Some(4032);
    apply(&orig2);
    let rec2 = db.get_item(&rk2).unwrap().unwrap();
    assert_eq!(
        rec2.content_id,
        Some(cid_2),
        "both dimensions present must not skip the content-id lookup"
    );
    assert_eq!((rec2.w, rec2.h), (Some(6048), Some(4032)));
}

/// A tagged proxy DNG of a chosen pixel size (so tests get previews of
/// clearly different byte lengths).
fn proxy_bytes_with_dims(w: usize, h: usize) -> Vec<u8> {
    synthetic_proxy_dng_with_dims(
        w,
        h,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.66,
        },
    )
}

/// PR 68 review, finding 4. A preview (or medium thumb) larger than the
/// remaining budget must be refused on its declared size — not downloaded
/// and discarded — must leave the headroom for smaller items in the same
/// pass, and must be remembered so later passes do not spend their request
/// slots on it again.
#[tokio::test]
async fn budgeted_pumps_skip_oversized_items_keep_headroom_and_remember_the_size() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-budget-fit");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;

    let small_proxy = valid_proxy_bytes();
    let big_proxy = proxy_bytes_with_dims(1024, 768);
    validate_proxy_dng(&big_proxy).expect("big proxy is a valid pxy1 DNG");
    let small_len = small_proxy.len() as u64;
    let big_len = big_proxy.len() as u64;
    let medium_small = b"medium-jpeg".to_vec();
    let medium_big = vec![7u8; 4096];
    // Room for two small proxies and two small medium thumbs, never the big ones.
    let budget = 2 * small_len + 2 * medium_small.len() as u64 + 16;
    assert!(
        big_len > budget,
        "fixture: big proxy {big_len} must exceed {budget}"
    );

    // Newest first: big, then small-a, then small-b (added later).
    let add_stub = |name: &'static str, age_secs: i64| {
        let rk = rel(name);
        let (b3, cid) = cid_of(name.as_bytes());
        let mut rec = h::item_record(
            Kind::Original,
            ItemState::Stub,
            10_000_000,
            (now_unix - age_secs) * 1_000_000_000,
            db.device_id(),
        );
        rec.blake3 = Some(b3);
        rec.w = Some(6000);
        rec.h = Some(4000);
        assert!(db.insert_item(&rk, &rec).unwrap());
        cid
    };
    let cid_big = add_stub("2026/big.NEF", 0);
    let cid_a = add_stub("2026/small-a.NEF", 100);
    for (cid, proxy, medium) in [
        (&cid_big, &big_proxy, &medium_big),
        (&cid_a, &small_proxy, &medium_small),
    ] {
        s3.put_object(
            &bucket,
            &preview_key(cid),
            Bytes::from(proxy.clone()),
            &opts,
        )
        .await
        .unwrap();
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Small),
            Bytes::from_static(b"small-jpeg"),
            &opts,
        )
        .await
        .unwrap();
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Medium),
            Bytes::from(medium.clone()),
            &opts,
        )
        .await
        .unwrap();
    }

    // --- medium thumbs: budget below the big medium, above the small one.
    let thumb_budget = medium_small.len() as u64 + 8;
    let ts = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), thumb_budget)),
        None,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts.failed.is_empty(), "{:?}", ts.failed);
    assert!(
        !stub_thumb_path(thumbs.path(), &cid_big, ThumbSize::Medium).exists(),
        "the medium thumb that does not fit is not installed"
    );
    assert!(
        stub_thumb_path(thumbs.path(), &cid_a, ThumbSize::Medium).exists(),
        "a rejected larger thumb must not zero the headroom for a smaller one"
    );
    let med_hint = thumbs.path().join(format!("{}.medsize", cid_big.as_str()));
    assert_eq!(
        std::fs::read_to_string(&med_hint).unwrap(),
        medium_big.len().to_string(),
        "the rejected size is remembered"
    );

    // --- smart previews. Budget is measured over previews + medium thumbs;
    // the small medium installed above is part of it.
    let ps = pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), budget)),
        12,
        now_unix,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ps.failed.is_empty(), "{:?}", ps.failed);
    assert_eq!(
        ps.fetched,
        vec![rel("2026/small-a.NEF")],
        "the newer oversized preview is refused, the older one that fits is still fetched"
    );
    assert!(!stub_preview_present(previews.path(), &cid_big));
    let pxy_hint = previews
        .path()
        .join(format!("{}.pxysize", cid_big.as_str()));
    assert_eq!(
        std::fs::read_to_string(&pxy_hint).unwrap(),
        big_len.to_string()
    );

    // Next cycle: ONE request slot, a new small stub older than the big one.
    // The remembered size keeps the big preview from spending the slot.
    let cid_b = add_stub("2026/small-b.NEF", 200);
    s3.put_object(
        &bucket,
        &preview_key(&cid_b),
        Bytes::from(small_proxy.clone()),
        &opts,
    )
    .await
    .unwrap();
    let ps = pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), budget)),
        12,
        now_unix,
        &CancelFlag::new(),
        1,
    )
    .await
    .unwrap();
    assert_eq!(
        ps.fetched,
        vec![rel("2026/small-b.NEF")],
        "a preview known not to fit must not use up the pass's request slot"
    );

    // Once there is room, the big preview is fetched and its record cleared.
    let roomy = budget + big_len + medium_big.len() as u64;
    let ps = pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), roomy)),
        12,
        now_unix,
        &CancelFlag::new(),
        1,
    )
    .await
    .unwrap();
    assert_eq!(ps.fetched, vec![rel("2026/big.NEF")]);
    assert!(
        !pxy_hint.exists(),
        "installing the preview clears its size record"
    );
    let ts = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), roomy)),
        None,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts.failed.is_empty(), "{:?}", ts.failed);
    assert!(stub_thumb_path(thumbs.path(), &cid_big, ThumbSize::Medium).exists());
    assert!(!med_hint.exists());
}

/// PR 68 review, finding 14. Local smart-preview generation must be
/// admitted against `preview_budget_gb` too, and must tell a proxy the
/// budget evicted apart from an original that never had one — otherwise a
/// zero or full budget develops the same RAWs every cycle only for the LRU
/// pass to delete the result.
#[test]
fn local_proxy_admission_distinguishes_evicted_entries_from_first_proxies() {
    let previews = tempfile::tempdir().expect("previews");
    let thumbs = tempfile::tempdir().expect("thumbs");
    let (_, cid) = cid_of(b"locally-imported");
    let (_, cid_new) = cid_of(b"never-had-a-proxy");
    let admit = |cid, pinned, remaining| {
        admit_local_proxy(previews.path(), thumbs.path(), cid, pinned, remaining)
    };

    // First proxy: any headroom admits, none does not — and a pinned
    // original is always admitted.
    assert_eq!(admit(&cid, false, 0), LocalProxyAdmission::NoHeadroom);
    assert_eq!(admit(&cid, false, 1), LocalProxyAdmission::Admit);
    assert_eq!(admit(&cid, true, 0), LocalProxyAdmission::Admit);
    assert!(admit(&cid, true, 0).admits());
    assert!(!admit(&cid, false, 0).admits());

    // The app's `store_proxy` layout: dng + medium + small in `previews`.
    let dng = stub_preview_path(previews.path(), &cid);
    let medium = stub_thumb_path(previews.path(), &cid, ThumbSize::Medium);
    let small = stub_thumb_path(previews.path(), &cid, ThumbSize::Small);
    std::fs::write(&dng, vec![1u8; 4000]).unwrap();
    std::fs::write(&medium, vec![2u8; 1000]).unwrap();
    std::fs::write(&small, vec![3u8; 100]).unwrap();
    assert_eq!(admit(&cid, false, 0), LocalProxyAdmission::Present);
    assert_eq!(
        preview_budget_remaining(previews.path(), thumbs.path(), 6000),
        1000,
        "dng + medium count, the small grid thumb does not"
    );
    assert_eq!(
        preview_budget_remaining(previews.path(), thumbs.path(), 10),
        0
    );

    // A zero budget evicts it. From here on it is an EVICTED entry.
    let reclaimed =
        evict_preview_store(previews.path(), thumbs.path(), 0, &HashSet::new()).expect("evict");
    assert_eq!(reclaimed, 5000);
    assert!(!dng.exists() && !medium.exists() && small.exists());
    assert_eq!(
        admit(&cid, false, 0),
        LocalProxyAdmission::EvictedOverBudget,
        "zero budget: never redevelop what was just evicted"
    );
    assert_eq!(
        admit(&cid, false, 4999),
        LocalProxyAdmission::EvictedOverBudget,
        "headroom smaller than the evicted dng + medium: still no"
    );
    assert_eq!(admit(&cid, false, 5000), LocalProxyAdmission::Admit);
    assert_eq!(admit(&cid, true, 0), LocalProxyAdmission::Admit);
    // ...while an original that never had a proxy needs only some headroom.
    assert_eq!(admit(&cid_new, false, 4999), LocalProxyAdmission::Admit);
    assert_eq!(admit(&cid_new, false, 0), LocalProxyAdmission::NoHeadroom);

    // Regenerated (as `store_proxy` would): present again, and the size
    // records never count against the budget.
    std::fs::write(&dng, vec![1u8; 4000]).unwrap();
    assert_eq!(admit(&cid, false, 0), LocalProxyAdmission::Present);
    assert_eq!(
        preview_budget_remaining(previews.path(), thumbs.path(), 4000),
        0
    );
}

// ---------------------------------------------------------------------------
// Third review round: medium-thumb admission (duplicate copies, pinned
// debit, §4.3 recency window), the negative cache for rejected objects, and
// cancellation of the editor's direct preview fetch.
// ---------------------------------------------------------------------------

/// Seeds one `Stub` original (with dims) and returns its content id.
fn seed_stub(
    db: &rrcloud_core::state::SyncDb,
    name: &str,
    mtime_unix: i64,
    pinned: bool,
) -> ContentId {
    let (b3, cid) = cid_of(name.as_bytes());
    let mut rec = h::item_record(
        Kind::Original,
        ItemState::Stub,
        10_000_000,
        mtime_unix * 1_000_000_000,
        db.device_id(),
    );
    rec.blake3 = Some(b3);
    rec.pinned = pinned;
    rec.w = Some(6000);
    rec.h = Some(4000);
    assert!(db.insert_item(&rel(name), &rec).expect("insert stub"));
    cid
}

fn gets_for(s3: &h::CountingS3, key: &str) -> usize {
    s3.get_requests().iter().filter(|(k, _)| k == key).count()
}

/// Finding 5: a stub whose `_small.jpg` is fetched in pass 1 must not be
/// queued for a `_medium.jpg` the importer already stored under `previews/`.
#[tokio::test]
async fn thumb_pump_does_not_refetch_a_medium_tile_resident_under_previews() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("thumb-medium-dup");
    let s3 = h::CountingS3::new(g.client());
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;

    let cid = seed_stub(&db, "2026/imported.NEF", now_unix, false);
    for (size, body) in [
        (ThumbSize::Small, &b"small-jpeg"[..]),
        (ThumbSize::Medium, &b"medium-jpeg-from-bucket"[..]),
    ] {
        g.client()
            .put_object(
                &bucket,
                &thumb_key(&cid, size),
                Bytes::copy_from_slice(body),
                &opts,
            )
            .await
            .unwrap();
    }
    // The importer's own medium tile, in `previews/` (no small tile yet).
    let resident = stub_thumb_path(previews.path(), &cid, ThumbSize::Medium);
    std::fs::write(&resident, b"medium-local").unwrap();

    let ts = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 1 << 20)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts.failed.is_empty(), "{:?}", ts.failed);
    assert!(stub_small_thumb_present(thumbs.path(), &cid));
    assert_eq!(
        gets_for(&s3, &thumb_key(&cid, ThumbSize::Medium)),
        0,
        "the medium tile is already in previews/: no second copy is requested"
    );
    assert!(!stub_thumb_path(thumbs.path(), &cid, ThumbSize::Medium).exists());
    assert_eq!(std::fs::read(&resident).unwrap(), b"medium-local");
}

/// Finding 6: a pinned medium thumb is admitted whatever the headroom, but
/// the bytes it writes come off the headroom unpinned thumbs are held to.
#[tokio::test]
async fn thumb_pump_debits_pinned_medium_thumbs_from_the_shared_budget() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("thumb-pinned-debit");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;

    let cid_pinned = seed_stub(&db, "2026/pinned.NEF", now_unix, true);
    let cid_unpinned = seed_stub(&db, "2026/unpinned.NEF", now_unix, false);
    for cid in [&cid_pinned, &cid_unpinned] {
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Small),
            Bytes::from_static(b"small-jpeg"),
            &opts,
        )
        .await
        .unwrap();
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Medium),
            Bytes::from(vec![7u8; 300]),
            &opts,
        )
        .await
        .unwrap();
    }

    // Room for ONE 300-byte medium thumb. The pinned one goes first and
    // takes it; the unpinned one no longer fits.
    let ts = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 400)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts.failed.is_empty(), "{:?}", ts.failed);
    assert!(stub_thumb_path(thumbs.path(), &cid_pinned, ThumbSize::Medium).exists());
    assert!(
        !stub_thumb_path(thumbs.path(), &cid_unpinned, ThumbSize::Medium).exists(),
        "the pinned thumb's bytes must count against the unpinned one's headroom"
    );
    assert!(stub_small_thumb_present(thumbs.path(), &cid_unpinned));
    assert_eq!(
        preview_budget_remaining(previews.path(), thumbs.path(), 400),
        100,
        "the store stays under budget without an eviction pass"
    );
}

/// Finding 12: the §4.3 recency window gates UNPINNED medium thumbs in the
/// background pump; small grid tiles and pinned stubs ignore it.
#[tokio::test]
async fn thumb_pump_applies_the_recency_window_to_unpinned_medium_thumbs_only() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("thumb-recency");
    let s3 = g.client();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;
    let day = 86_400i64;

    let cid_recent = seed_stub(&db, "2026/recent.NEF", now_unix - 5 * day, false);
    let cid_old = seed_stub(&db, "2025/old.NEF", now_unix - 400 * day, false);
    let cid_old_pinned = seed_stub(&db, "2025/old_pinned.NEF", now_unix - 400 * day, true);
    let all = [&cid_recent, &cid_old, &cid_old_pinned];
    for cid in all {
        for size in [ThumbSize::Small, ThumbSize::Medium] {
            s3.put_object(
                &bucket,
                &thumb_key(cid, size),
                Bytes::from_static(b"jpeg"),
                &opts,
            )
            .await
            .unwrap();
        }
    }

    // (window, which stubs get a medium tile)
    type Window = Option<(u32, i64)>;
    let cases: [(Window, [bool; 3]); 3] = [
        (Some((3, now_unix)), [true, false, true]),
        (Some((0, now_unix)), [false, false, true]),
        (None, [true, true, true]),
    ];
    for (window, want_medium) in cases {
        let previews = tempfile::tempdir().unwrap();
        let thumbs = tempfile::tempdir().unwrap();
        // Two passes: the window must hold on the pass that finds the small
        // tiles already present, too.
        for _ in 0..2 {
            let ts = pump_stub_thumbs_budgeted(
                &db,
                &s3,
                &bucket,
                thumbs.path(),
                Some((previews.path(), 1 << 20)),
                window,
                &CancelFlag::new(),
                10,
            )
            .await
            .unwrap();
            assert!(ts.failed.is_empty(), "{:?}", ts.failed);
        }
        for (cid, want) in all.into_iter().zip(want_medium) {
            assert!(
                stub_small_thumb_present(thumbs.path(), cid),
                "small grid tiles are never windowed ({window:?})"
            );
            assert_eq!(
                stub_thumb_path(thumbs.path(), cid, ThumbSize::Medium).exists(),
                want,
                "medium tile for {cid:?} under window {window:?}"
            );
        }
    }
}

/// Finding 7: a preview the client rejects (invalid, or over the lane's
/// cap) is remembered behind the timed marker, so neither an editor open
/// nor the prefetch pump downloads it again inside the delay — and the
/// pump's slots reach the older valid previews.
#[tokio::test]
async fn rejected_previews_are_throttled_and_do_not_starve_the_prefetch_pump() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("preview-rejected");
    let s3 = h::CountingS3::new(g.client());
    let previews = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;
    let day = 86_400i64;

    // Newest two are rejected objects, the third (older) is valid.
    let cid_bad = seed_stub(&db, "2026/bad.NEF", now_unix - day, false);
    let cid_huge = seed_stub(&db, "2026/huge.NEF", now_unix - 2 * day, false);
    let cid_good = seed_stub(&db, "2026/good.NEF", now_unix - 30 * day, false);
    g.client()
        .put_object(
            &bucket,
            &preview_key(&cid_bad),
            Bytes::from_static(b"not a valid proxy dng"),
            &opts,
        )
        .await
        .unwrap();
    g.client()
        .put_object(
            &bucket,
            &preview_key(&cid_huge),
            Bytes::from(vec![0u8; MAX_STUB_PREVIEW_BYTES + 1]),
            &opts,
        )
        .await
        .unwrap();
    g.client()
        .put_object(
            &bucket,
            &preview_key(&cid_good),
            Bytes::from(valid_proxy_bytes()),
            &opts,
        )
        .await
        .unwrap();

    // Pass 1: both slots go to the two newest, both are rejected.
    let p1 = pump_stub_previews(
        &db,
        &s3,
        &bucket,
        previews.path(),
        12,
        now_unix,
        &CancelFlag::new(),
        2,
    )
    .await
    .unwrap();
    assert!(p1.fetched.is_empty());
    assert_eq!(p1.failed.len(), 2, "{:?}", p1.failed);
    assert!(p1
        .failed
        .iter()
        .any(|(_, e)| matches!(e, TransferError::PreviewInvalid { .. })));
    assert!(p1
        .failed
        .iter()
        .any(|(_, e)| matches!(e, TransferError::S3(S3Error::BodyCapExceeded { .. }))));

    // Pass 2: the rejected ones sit out the delay; the slots reach the
    // older valid preview without another request for the rejected two.
    let p2 = pump_stub_previews(
        &db,
        &s3,
        &bucket,
        previews.path(),
        12,
        now_unix,
        &CancelFlag::new(),
        2,
    )
    .await
    .unwrap();
    assert!(p2.failed.is_empty(), "{:?}", p2.failed);
    assert_eq!(p2.fetched, vec![rel("2026/good.NEF")]);

    // The direct (editor-open) fetch honors the same marker...
    for cid in [&cid_bad, &cid_huge] {
        assert_eq!(
            fetch_stub_preview(&s3, &bucket, previews.path(), cid)
                .await
                .expect("throttled, not an error"),
            PreviewFetch::Throttled
        );
        assert_eq!(gets_for(&s3, &preview_key(cid)), 1, "asked exactly once");
        assert!(!stub_preview_present(previews.path(), cid));
    }
    // ...and writes it itself: a fresh store, two editor opens, one GET.
    let editor_store = tempfile::tempdir().unwrap();
    let err = fetch_stub_preview(&s3, &bucket, editor_store.path(), &cid_bad)
        .await
        .expect_err("invalid preview");
    assert!(matches!(err, TransferError::PreviewInvalid { .. }));
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, editor_store.path(), &cid_bad)
            .await
            .unwrap(),
        PreviewFetch::Throttled
    );
    assert_eq!(gets_for(&s3, &preview_key(&cid_bad)), 2);
    // Once the delay has passed the bucket is asked again.
    let err = fetch_stub_preview_with(&s3, &bucket, editor_store.path(), &cid_bad, Duration::ZERO)
        .await
        .expect_err("still invalid");
    assert!(matches!(err, TransferError::PreviewInvalid { .. }));
}

/// Finding 7, thumbnail sibling: a thumb over `MAX_STUB_THUMB_BYTES` is
/// rejected on its declared size and throttled like an unpublished one.
#[tokio::test]
async fn oversized_thumbs_are_throttled_instead_of_refetched_every_pass() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("thumb-oversized");
    let s3 = h::CountingS3::new(g.client());
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let cid = seed_stub(&db, "2026/hostile.NEF", 1_800_000_000, false);
    g.client()
        .put_object(
            &bucket,
            &thumb_key(&cid, ThumbSize::Small),
            Bytes::from(vec![0u8; MAX_STUB_THUMB_BYTES + 1]),
            &PutObjectOptions::default(),
        )
        .await
        .unwrap();

    for pass in 0..2 {
        let ts = pump_stub_thumbs_budgeted(
            &db,
            &s3,
            &bucket,
            thumbs.path(),
            None,
            None,
            &CancelFlag::new(),
            10,
        )
        .await
        .unwrap();
        assert_eq!(ts.failed.len(), usize::from(pass == 0), "pass {pass}");
    }
    assert_eq!(gets_for(&s3, &thumb_key(&cid, ThumbSize::Small)), 1);
    assert!(!stub_small_thumb_present(thumbs.path(), &cid));
}

/// Delegates to the real client, but a `get_object` either never answers
/// (`stall_headers`) or answers with a body that yields its first chunk and
/// then never another — the two waits a superseded editor fetch can be
/// parked in.
struct StallingS3 {
    inner: rrcloud_core::s3::S3Client,
    stall_headers: bool,
    gets: AtomicU64,
}

impl S3Api for StallingS3 {
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        body: Bytes,
        opts: &PutObjectOptions,
    ) -> Result<rrcloud_core::s3::PutObjectOutput, S3Error> {
        self.inner.put_object(bucket, key, body, opts).await
    }

    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        range: Option<rrcloud_core::s3::ByteRange>,
    ) -> Result<rrcloud_core::s3::GetObjectOutput, S3Error> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        if self.stall_headers {
            return futures::future::pending().await;
        }
        let mut out = self.inner.get_object(bucket, key, range).await?;
        let body = out.body;
        out.body = ByteStream::new(body.take(1).chain(futures::stream::pending()).boxed());
        Ok(out)
    }

    async fn head_object(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<rrcloud_core::s3::HeadObjectOutput, S3Error> {
        self.inner.head_object(bucket, key).await
    }

    async fn list_objects_v2(
        &self,
        bucket: &str,
        request: &rrcloud_core::s3::ListObjectsV2Request,
    ) -> Result<rrcloud_core::s3::ListObjectsV2Output, S3Error> {
        self.inner.list_objects_v2(bucket, request).await
    }
}

/// Finding 8: raising the flag ends a direct preview fetch that is waiting
/// on response headers or on the next body chunk, installs nothing, and
/// leaves no marker behind.
#[tokio::test]
async fn cancellable_preview_fetch_stops_while_waiting_on_the_bucket() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("preview-cancel");
    let previews = tempfile::tempdir().unwrap();
    let (_, cid) = cid_of(b"orig-cancel");
    g.client()
        .put_object(
            &bucket,
            &preview_key(&cid),
            Bytes::from(valid_proxy_bytes()),
            &PutObjectOptions::default(),
        )
        .await
        .unwrap();

    for stall_headers in [true, false] {
        let s3 = StallingS3 {
            inner: g.client(),
            stall_headers,
            gets: AtomicU64::new(0),
        };
        let cancel = CancelFlag::new();
        let fetch = fetch_stub_preview_cancellable(&s3, &bucket, previews.path(), &cid, &cancel);
        let supersede = async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            cancel.cancel();
        };
        let (res, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(fetch, supersede)
        })
        .await
        .expect("a cancelled fetch must not wait for the stalled bucket");
        assert!(
            matches!(res, Err(TransferError::Cancelled)),
            "stall_headers={stall_headers}: {res:?}"
        );
        assert_eq!(s3.gets.load(Ordering::SeqCst), 1);
        assert!(!stub_preview_present(previews.path(), &cid));

        // Already superseded before it starts: no request at all.
        let res =
            fetch_stub_preview_cancellable(&s3, &bucket, previews.path(), &cid, &cancel).await;
        assert!(matches!(res, Err(TransferError::Cancelled)), "{res:?}");
        assert_eq!(s3.gets.load(Ordering::SeqCst), 1);
    }

    // No marker was written by the cancelled attempts: the next selection of
    // this photo fetches it straight away.
    assert_eq!(
        fetch_stub_preview_cancellable(
            &g.client(),
            &bucket,
            previews.path(),
            &cid,
            &CancelFlag::new()
        )
        .await
        .expect("fetch after cancel"),
        PreviewFetch::Fetched
    );
}

/// Finding 4 (§1.2): a record whose explicit `content_id` is not its
/// `blake3` names no identity. The pumps must not download another photo's
/// thumbs and smart preview under the conflicting id (dead weight against
/// the shared budget that every lookup then refuses to read); a record with
/// only one of the two fields keeps its identity.
#[tokio::test]
async fn pumps_skip_a_record_whose_content_id_disagrees_with_its_blake3() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("cid-conflict");
    let s3 = h::CountingS3::new(g.client());
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;

    let (b3, own) = cid_of(b"the bytes this record tracks");
    let (_, other) = cid_of(b"another photo");
    // Pinned, so neither the recency window nor the budget could be what
    // keeps the pumps away from it.
    let mut rec = h::item_record(
        Kind::Original,
        ItemState::Stub,
        10_000_000,
        now_unix * 1_000_000_000,
        db.device_id(),
    );
    rec.blake3 = Some(b3.clone());
    rec.content_id = Some(other.clone());
    rec.pinned = true;
    rec.w = Some(6000);
    rec.h = Some(4000);
    assert!(db
        .insert_item(&rel("2026/conflict.NEF"), &rec)
        .expect("insert stub"));

    assert_eq!(
        stub_content_id(&rec),
        None,
        "a conflicting pair names nothing"
    );
    let mut hash_only = rec.clone();
    hash_only.content_id = None;
    assert_eq!(stub_content_id(&hash_only), Some(own.clone()));
    let mut agreeing = rec.clone();
    agreeing.content_id = Some(own);
    assert_eq!(stub_content_id(&agreeing), agreeing.content_id);
    let mut id_only = rec.clone();
    id_only.blake3 = None;
    assert_eq!(stub_content_id(&id_only), Some(other.clone()));

    // The other photo's objects exist, so a pump that trusted the explicit
    // id would find and install them.
    for (key, body) in [
        (thumb_key(&other, ThumbSize::Small), b"small".to_vec()),
        (thumb_key(&other, ThumbSize::Medium), b"medium".to_vec()),
        (preview_key(&other), valid_proxy_bytes()),
    ] {
        g.client()
            .put_object(&bucket, &key, Bytes::from(body), &opts)
            .await
            .unwrap();
    }

    let ts = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 1 << 30)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    let ps = pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), 1 << 30)),
        12,
        now_unix,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts.failed.is_empty(), "{:?}", ts.failed);
    assert!(ps.failed.is_empty(), "{:?}", ps.failed);
    assert!(ps.fetched.is_empty(), "{:?}", ps.fetched);
    assert!(
        s3.get_requests().is_empty(),
        "no object is requested for a record with no identity: {:?}",
        s3.get_requests()
    );
    assert!(!stub_small_thumb_present(thumbs.path(), &other));
    assert!(!stub_preview_present(previews.path(), &other));
}

#[tokio::test]
async fn budgeted_preview_pump_refreshes_a_full_cache_when_recency_window_moves() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-preview-window-refresh");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();

    let proxy = valid_proxy_bytes();
    let proxy_len = proxy.len() as u64;
    // Exact room for two smart previews, none for a third without evicting an older one.
    let budget = proxy_len * 2;

    let t_jan = 1_800_000_000i64;
    let month_secs = 31 * 24 * 3600i64;
    let t_may = t_jan + 4 * month_secs;

    let add_stub = |name: &'static str, mtime_unix: i64, pinned: bool| {
        let rk = rel(name);
        let (b3, cid) = cid_of(name.as_bytes());
        let mut rec = h::item_record(
            Kind::Original,
            ItemState::Stub,
            10_000_000,
            mtime_unix * 1_000_000_000,
            db.device_id(),
        );
        rec.blake3 = Some(b3);
        rec.pinned = pinned;
        rec.w = Some(6000);
        rec.h = Some(4000);
        assert!(db.insert_item(&rk, &rec).unwrap());
        cid
    };

    let cid_pin = add_stub("2026/01-pinned.NEF", t_jan - 100, true);
    let cid_old = add_stub("2026/01-unpinned.NEF", t_jan, false);
    for cid in [&cid_pin, &cid_old] {
        s3.put_object(
            &bucket,
            &preview_key(cid),
            Bytes::from(proxy.clone()),
            &opts,
        )
        .await
        .unwrap();
    }

    // Cycle 1 in January (1-month recency window): fills the 2-preview budget
    // with one pinned and one unpinned January preview.
    let ps1 = pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), budget)),
        1,
        t_jan + 60,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(ps1.fetched.len(), 2);
    assert!(stub_preview_present(previews.path(), &cid_pin));
    assert!(stub_preview_present(previews.path(), &cid_old));
    assert_eq!(
        preview_budget_remaining(previews.path(), thumbs.path(), budget),
        0
    );

    // Cycle 2 in May: `01-unpinned.NEF` is outside the 1-month window, and a
    // new May stub arrives. Even though free headroom is 0, the pump admits
    // the new preview and evicts the aged-out unpinned one while keeping the
    // pinned preview resident and staying within `budget`.
    let cid_new = add_stub("2026/05-recent.NEF", t_may, false);
    s3.put_object(
        &bucket,
        &preview_key(&cid_new),
        Bytes::from(proxy.clone()),
        &opts,
    )
    .await
    .unwrap();

    let ps2 = pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), budget)),
        1,
        t_may + 60,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(ps2.fetched, vec![rel("2026/05-recent.NEF")]);
    assert!(stub_preview_present(previews.path(), &cid_pin));
    assert!(stub_preview_present(previews.path(), &cid_new));
    assert!(
        !stub_preview_present(previews.path(), &cid_old),
        "expired unpinned resident preview is replaced so the cache tracks the live window"
    );
    assert!(
        previews
            .path()
            .join(format!("{}.pxysize", cid_old.as_str()))
            .is_file(),
        "evicted preview leaves its size hint behind"
    );
}

#[test]
fn enforce_preview_store_budget_trims_unpinned_files_and_protects_pinned_records() {
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));

    let (b3_pin, cid_pin) = cid_of(b"pinned-item");
    let (b3_unpin, cid_unpin) = cid_of(b"unpinned-item");
    for (name, b3, pinned) in [
        ("2026/pin.NEF", b3_pin, true),
        ("2026/unpin.NEF", b3_unpin, false),
    ] {
        let mut rec = h::item_record(
            Kind::Original,
            ItemState::Stub,
            1000,
            1_000_000_000,
            db.device_id(),
        );
        rec.blake3 = Some(b3);
        rec.pinned = pinned;
        assert!(db.insert_item(&rel(name), &rec).unwrap());
    }

    std::fs::write(stub_preview_path(previews.path(), &cid_pin), vec![1u8; 400]).unwrap();
    std::fs::write(
        stub_thumb_path(thumbs.path(), &cid_unpin, ThumbSize::Medium),
        vec![2u8; 400],
    )
    .unwrap();
    std::fs::write(
        stub_thumb_path(thumbs.path(), &cid_unpin, ThumbSize::Small),
        vec![3u8; 200],
    )
    .unwrap();

    // Budget tightened to 450 B (below 800 B resident): background pin-aware
    // enforcement evicts the unpinned medium thumb, preserves the pinned proxy
    // and small grid thumb.
    let reclaimed =
        enforce_preview_store_budget(&db, previews.path(), thumbs.path(), 450, &HashSet::new())
            .unwrap();
    assert_eq!(reclaimed, 400);
    assert!(stub_preview_present(previews.path(), &cid_pin));
    assert!(!stub_thumb_path(thumbs.path(), &cid_unpin, ThumbSize::Medium).exists());
    assert!(stub_small_thumb_present(thumbs.path(), &cid_unpin));
}

#[tokio::test]
async fn worker_reconciliation_regenerates_corrupt_existing_preview_from_verified_original() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("worker-reconcile-corrupt-preview");
    let s3 = g.client();
    let opts = PutObjectOptions::default();

    let dock_dev = dev(DEV_A);
    let (_dd, _dp, dock_db) = open_db(&dock_dev);
    put_device_entry(
        &dock_db,
        &s3,
        &bucket,
        &DeviceProfile {
            name: "dock".into(),
            platform: "esp32p4".into(),
            created: 1_760_000_000,
        },
    )
    .await
    .unwrap();

    let orig = synthetic_proxy_dng_with_dims(
        24,
        16,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    let rk = rel("DCIM/100DOCK/CORRUPT_PREVIEW.DNG");
    let b3 = Blake3Hex::from_bytes(&orig);
    let cid = ContentId::from_blake3(&b3);

    s3.put_object(&bucket, &library_key(&rk), Bytes::from(orig.clone()), &opts)
        .await
        .unwrap();
    // Pre-seed a corrupt/untagged object at `.rrcloud/v1/previews/<cid>.pxy.dng`.
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from_static(b"corrupt-or-untagged-dng-bytes"),
        &opts,
    )
    .await
    .unwrap();

    let mut vv = VersionVector::new();
    vv.bump(&dock_dev);
    enqueue_entry(
        &dock_db,
        &JournalEntry {
            v: JOURNAL_VERSION,
            seq: 0,
            ts: 1_760_000_100,
            device: dock_dev.clone(),
            op: Op::Put,
            kind: Kind::Original,
            key: library_key(&rk),
            vv,
            size: Some(orig.len() as u64),
            blake3: Some(b3),
            sem_hash: None,
            rating: None,
            color_label: None,
            content_id: None,
            w: None,
            h: None,
            mtime: Some(1_760_000_100),
            from_key: None,
        },
    )
    .unwrap();
    publish_pending(&dock_db, &s3, &bucket).await.unwrap();

    let worker_state = tempfile::tempdir().unwrap();
    let s3_cfg = g.s3_config();
    let worker = Worker::open(&WorkerConfig {
        state_dir: Some(worker_state.path().to_path_buf()),
        endpoint: s3_cfg.endpoint,
        bucket: bucket.clone(),
        region: s3_cfg.region,
        access_key_id: s3_cfg.access_key_id,
        secret_access_key: s3_cfg.secret_access_key,
    })
    .unwrap();

    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(
        report.previews_backfilled,
        vec![rk.clone()],
        "corrupt existing preview must not be marked reconciled; worker must regenerate it"
    );
    assert_eq!(report.previews_put, 1);

    let repaired = s3
        .get_object(&bucket, &preview_key(&cid), None)
        .await
        .unwrap()
        .body
        .collect_capped(1024 * 1024)
        .await
        .unwrap();
    assert!(
        validate_proxy_dng(&repaired).is_ok(),
        "regenerated preview in S3 must pass proxy DNG validation"
    );
}

#[tokio::test]
async fn prefetch_includes_pinned_hydrated_raws_and_honors_locked_read_leases() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-preview-pinned-hydrated-leases");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();

    let proxy = valid_proxy_bytes();
    let proxy_len = proxy.len() as u64;
    let now_unix = 1_800_000_000i64;

    // 1. Pinned hydrated RAW (`ItemState::Hydrated`) + pinned hydrated JPEG:
    // prefetch downloads `.pxy.dng` for the pinned hydrated RAW so offline
    // Low-RAM editing avoids full RAW decode, while skipping the non-RAW JPEG.
    let (b3_raw, cid_raw) = cid_of(b"pinned-hydrated-raw");
    let mut rec_raw = h::item_record(
        Kind::Original,
        ItemState::Hydrated,
        25_000_000,
        (now_unix - 86_400 * 400) * 1_000_000_000,
        db.device_id(),
    );
    rec_raw.blake3 = Some(b3_raw);
    rec_raw.pinned = true;
    rec_raw.w = Some(6000);
    rec_raw.h = Some(4000);
    assert!(db.insert_item(&rel("2025/pinned.NEF"), &rec_raw).unwrap());
    s3.put_object(
        &bucket,
        &preview_key(&cid_raw),
        Bytes::from(proxy.clone()),
        &opts,
    )
    .await
    .unwrap();

    let (b3_jpg, _) = cid_of(b"pinned-hydrated-jpeg");
    let mut rec_jpg = h::item_record(
        Kind::Original,
        ItemState::Hydrated,
        5_000_000,
        now_unix * 1_000_000_000,
        db.device_id(),
    );
    rec_jpg.blake3 = Some(b3_jpg);
    rec_jpg.pinned = true;
    rec_jpg.w = Some(4000);
    rec_jpg.h = Some(3000);
    assert!(db.insert_item(&rel("2026/pinned.JPG"), &rec_jpg).unwrap());

    // 2. Old unpinned stub whose `.pxy.dng` is already resident and currently
    // holds a live `PreviewLeaseSet` reader lease, plus a newer unpinned stub:
    // under a 2-preview budget (`cid_raw` + `cid_leased` fill the budget), the
    // live lease prevents BOTH `pump_stub_previews_budgeted_with_leases` and
    // `enforce_preview_store_budget_with_leases` from unlinking `cid_leased`.
    let (b3_leased, cid_leased) = cid_of(b"old-unpinned-leased");
    let mut rec_leased = h::item_record(
        Kind::Original,
        ItemState::Stub,
        20_000_000,
        (now_unix - 10_000) * 1_000_000_000,
        db.device_id(),
    );
    rec_leased.blake3 = Some(b3_leased);
    rec_leased.w = Some(6000);
    rec_leased.h = Some(4000);
    assert!(db
        .insert_item(&rel("2026/leased.NEF"), &rec_leased)
        .unwrap());
    std::fs::write(stub_preview_path(previews.path(), &cid_leased), &proxy).unwrap();

    let (b3_newer, cid_newer) = cid_of(b"newer-unpinned");
    let mut rec_newer = h::item_record(
        Kind::Original,
        ItemState::Stub,
        20_000_000,
        now_unix * 1_000_000_000,
        db.device_id(),
    );
    rec_newer.blake3 = Some(b3_newer);
    rec_newer.w = Some(6000);
    rec_newer.h = Some(4000);
    assert!(db.insert_item(&rel("2026/newer.NEF"), &rec_newer).unwrap());
    s3.put_object(
        &bucket,
        &preview_key(&cid_newer),
        Bytes::from(proxy.clone()),
        &opts,
    )
    .await
    .unwrap();

    let leases = PreviewLeaseSet::new();
    let guard = leases.acquire(&cid_leased);
    let budget = proxy_len * 2;

    let ps = pump_stub_previews_budgeted_with_leases(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), budget)),
        Some(&leases),
        12,
        now_unix + 60,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(
        ps.fetched,
        vec![rel("2025/pinned.NEF")],
        "pinned hydrated RAW prefetches its proxy while leased unpinned entry is not evicted for newer unpinned stub"
    );
    assert!(stub_preview_present(previews.path(), &cid_raw));
    assert!(stub_preview_present(previews.path(), &cid_leased));
    assert!(!stub_preview_present(previews.path(), &cid_newer));

    // Even a 0-byte budget enforcement cannot unlink `cid_leased` while `guard` lives.
    let reclaimed = enforce_preview_store_budget_with_leases(
        &db,
        previews.path(),
        thumbs.path(),
        0,
        &HashSet::new(),
        Some(&leases),
    )
    .unwrap();
    assert_eq!(reclaimed, 0);
    assert!(stub_preview_present(previews.path(), &cid_leased));

    // Once `guard` drops, `cid_leased` is unlinked and `newer.NEF` can replace it.
    drop(guard);
    let ps_after = pump_stub_previews_budgeted_with_leases(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), budget)),
        Some(&leases),
        12,
        now_unix + 60,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(ps_after.fetched, vec![rel("2026/newer.NEF")]);
    assert!(!stub_preview_present(previews.path(), &cid_leased));
    assert!(stub_preview_present(previews.path(), &cid_newer));
}

#[tokio::test]
async fn thumb_pump_recognizes_small_tile_in_previews_and_pass2_fetches_only_medium() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-thumbs-previews-small");
    let s3 = h::CountingS3::new(g.client());
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();

    let now_unix = 1_800_000_000i64;
    let (b3, cid) = cid_of(b"locally-imported-then-stubbed");
    let mut rec = h::item_record(
        Kind::Original,
        ItemState::Stub,
        20_000_000,
        now_unix * 1_000_000_000,
        db.device_id(),
    );
    rec.blake3 = Some(b3);
    rec.w = Some(6000);
    rec.h = Some(4000);
    assert!(db.insert_item(&rel("2026/imported.NEF"), &rec).unwrap());

    // Importer already placed `_small.jpg` in `previews_dir`, while `_medium.jpg`
    // was evicted and exists in S3.
    std::fs::write(
        stub_thumb_path(previews.path(), &cid, ThumbSize::Small),
        b"importer-small-jpeg",
    )
    .unwrap();
    s3.put_object(
        &bucket,
        &thumb_key(&cid, ThumbSize::Small),
        Bytes::from_static(b"remote-small-jpeg"),
        &opts,
    )
    .await
    .unwrap();
    s3.put_object(
        &bucket,
        &thumb_key(&cid, ThumbSize::Medium),
        Bytes::from_static(b"remote-medium-jpeg"),
        &opts,
    )
    .await
    .unwrap();

    let ts = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 1 << 20)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(ts.fetched, vec![rel("2026/imported.NEF")]);
    assert!(
        !stub_small_thumb_present(thumbs.path(), &cid),
        "duplicate _small.jpg must not be downloaded into thumbs_dir when previews_dir already has it"
    );
    assert!(stub_thumb_path(thumbs.path(), &cid, ThumbSize::Medium).is_file());
    assert_eq!(
        s3.get_requests(),
        vec![(thumb_key(&cid, ThumbSize::Medium), None)],
        "only _medium.jpg should be requested from S3"
    );
}

#[tokio::test]
async fn invalidate_cached_stub_preview_throttles_confirmed_invalid_only() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-preview-invalidate-throttle");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let opts = PutObjectOptions::default();

    let (_, cid) = cid_of(b"decode-broken-proxy");
    let proxy = valid_proxy_bytes();
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from(proxy.clone()),
        &opts,
    )
    .await
    .unwrap();

    let path = stub_preview_path(previews.path(), &cid);
    std::fs::write(&path, &proxy).unwrap();

    // Transient read failure (`confirmed_invalid = false`): removes the file
    // without `.noproxy`, so the next open refetches cleanly.
    invalidate_cached_stub_preview(&path, false);
    assert!(!path.exists());
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid)
            .await
            .unwrap(),
        PreviewFetch::Fetched
    );

    // Confirmed pixel-decode failure (`confirmed_invalid = true`): removes the
    // file AND writes `.noproxy`, throttling immediate re-downloads.
    invalidate_cached_stub_preview(&path, true);
    assert!(!path.exists());
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid)
            .await
            .unwrap(),
        PreviewFetch::Throttled
    );
}

#[tokio::test]
async fn oversized_or_missing_medium_thumb_never_throttles_small_grid_tile() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("per-size-nothumb");
    let s3 = h::CountingS3::new(g.client());
    let (_tmp, _db_path, db) = open_db(&dev(DEV_B));
    let thumbs = tempfile::tempdir().unwrap();
    let opts = PutObjectOptions::default();

    // Case 1: `_medium.jpg` is missing (`NoSuchKey`), while `_small.jpg` is published.
    let (b3_missing_med, cid_missing_med) = cid_of(b"small-only-photo");
    let mut rec1 = h::item_record(
        Kind::Original,
        ItemState::Stub,
        20_000_000,
        1_700_000_000i64 * 1_000_000_000,
        db.device_id(),
    );
    rec1.blake3 = Some(b3_missing_med);
    rec1.content_id = Some(cid_missing_med.clone());
    assert!(db.insert_item(&rel("2026/small-only.NEF"), &rec1).unwrap());
    s3.put_object(
        &bucket,
        &thumb_key(&cid_missing_med, ThumbSize::Small),
        Bytes::from_static(b"valid-small-1"),
        &opts,
    )
    .await
    .unwrap();

    assert_eq!(
        rrcloud_core::transfer::fetch_stub_medium_thumb(
            &s3,
            &bucket,
            thumbs.path(),
            &cid_missing_med
        )
        .await
        .unwrap(),
        rrcloud_core::transfer::ThumbFetch::NotPublished
    );
    assert_eq!(
        rrcloud_core::transfer::fetch_stub_small_thumb(
            &s3,
            &bucket,
            thumbs.path(),
            &cid_missing_med
        )
        .await
        .unwrap(),
        rrcloud_core::transfer::ThumbFetch::Fetched,
        "a fresh _medium.nothumb marker must not block on-demand small grid tile download"
    );
    assert!(stub_small_thumb_present(thumbs.path(), &cid_missing_med));

    // Case 2: `_medium.jpg` exceeds MAX_STUB_THUMB_BYTES, while `_small.jpg` is published
    // and not yet cached; both on-demand small fetch and the prefetch pump still fetch `_small.jpg`.
    let (b3_oversized_med, cid_oversized_med) = cid_of(b"oversized-medium-photo");
    let mut rec2 = h::item_record(
        Kind::Original,
        ItemState::Stub,
        20_000_000,
        1_700_000_100i64 * 1_000_000_000,
        db.device_id(),
    );
    rec2.blake3 = Some(b3_oversized_med);
    rec2.content_id = Some(cid_oversized_med.clone());
    assert!(db
        .insert_item(&rel("2026/oversized-med.NEF"), &rec2)
        .unwrap());
    s3.put_object(
        &bucket,
        &thumb_key(&cid_oversized_med, ThumbSize::Small),
        Bytes::from_static(b"valid-small-2"),
        &opts,
    )
    .await
    .unwrap();
    s3.put_object(
        &bucket,
        &thumb_key(&cid_oversized_med, ThumbSize::Medium),
        Bytes::from(vec![0xFF; rrcloud_core::transfer::MAX_STUB_THUMB_BYTES + 1]),
        &opts,
    )
    .await
    .unwrap();

    assert!(rrcloud_core::transfer::fetch_stub_medium_thumb(
        &s3,
        &bucket,
        thumbs.path(),
        &cid_oversized_med
    )
    .await
    .is_err());
    let summary = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        None,
        None,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(summary.fetched, vec![rel("2026/oversized-med.NEF")]);
    assert!(
        summary.failed.is_empty(),
        "throttled oversized medium must not be refetched"
    );
    assert!(stub_small_thumb_present(thumbs.path(), &cid_oversized_med));
}

#[tokio::test]
async fn invalidate_cached_stub_preview_version_preserves_concurrent_replacement() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("stub-preview-version-invalidate");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let opts = PutObjectOptions::default();

    let (_, cid) = cid_of(b"versioned-proxy");
    let bad_bytes = b"corrupt-old-proxy-bytes";
    let good_bytes = valid_proxy_bytes();
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from(good_bytes.clone()),
        &opts,
    )
    .await
    .unwrap();

    let path = stub_preview_path(previews.path(), &cid);
    std::fs::write(&path, bad_bytes).unwrap();
    let old_open = std::fs::File::open(&path).unwrap();

    // Concurrent refresh replaces `path` atomically with a valid preview while
    // the decoder still holds `old_open`.
    rrcloud_core::transfer::install_cached_stub_preview(previews.path(), &cid, &good_bytes)
        .unwrap();

    assert!(
        !rrcloud_core::transfer::invalidate_cached_stub_preview_version(
            &path,
            Some(&old_open),
            true,
        ),
        "invalidation of old open file must not delete a newer replacement"
    );
    assert_eq!(std::fs::read(&path).unwrap(), good_bytes);
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid)
            .await
            .unwrap(),
        PreviewFetch::Present
    );

    // When `path` still refers to the open file that failed decoding, it IS
    // removed and `.noproxy` is recorded.
    let current_open = std::fs::File::open(&path).unwrap();
    assert!(
        rrcloud_core::transfer::invalidate_cached_stub_preview_version(
            &path,
            Some(&current_open),
            true,
        )
    );
    assert!(!path.exists());
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid)
            .await
            .unwrap(),
        PreviewFetch::Throttled
    );
}

#[tokio::test]
async fn replacing_local_original_clears_old_dimensions_and_worker_regenerates_strip_corrupt_preview(
) {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("replace-dims-and-strip-corrupt");
    let s3 = g.client();
    let root = tempfile::tempdir().unwrap();
    let dev_a = dev(DEV_A);
    let (_tmp_a, _path_a, db_a) = open_db(&dev_a);
    let worker_state = tempfile::tempdir().unwrap();

    // 1. Replace an original that had recorded dimensions (8256x5504) with new
    // bytes of different dimensions (64x48 synthetic DNG): `notify_local_change`
    // must clear `w` and `h` so upload does not republish 8256x5504 under the
    // new hash.
    let rk = rel("2026/replaced.dng");
    let local_path = rrcloud_core::transfer::local_target_path(root.path(), &rk, Kind::Original);
    std::fs::create_dir_all(local_path.parent().unwrap()).unwrap();
    let new_raw = synthetic_proxy_dng_with_dims(
        64,
        48,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    std::fs::write(&local_path, &new_raw).unwrap();

    let (old_b3, old_cid) = cid_of(b"previous-8256x5504-raw");
    let mut initial = h::item_record(
        Kind::Original,
        ItemState::Synced,
        123_456,
        1_750_000_000_000_000_000,
        db_a.device_id(),
    );
    initial.blake3 = Some(old_b3);
    initial.content_id = Some(old_cid);
    initial.w = Some(8256);
    initial.h = Some(5504);
    assert!(db_a.insert_item(&rk, &initial).unwrap());

    rrcloud_core::engine::notify_local_change(
        &db_a,
        &rk,
        Kind::Original,
        &rrcloud_core::engine::LocalScan {
            size: new_raw.len() as u64,
            mtime_unix_ns: 1_750_000_100_000_000_000,
            bytes: &new_raw,
        },
    )
    .unwrap();
    let after_change = db_a.get_item(&rk).unwrap().unwrap();
    assert_eq!(after_change.state, ItemState::Dirty);
    assert_eq!(
        (after_change.w, after_change.h),
        (None, None),
        "changing an original's bytes must clear stale dimensions"
    );

    // Upload the replacement and seed a header-valid, strip-corrupted `.pxy.dng`
    // in S3 (`validate_proxy_dng` passes, `validate_proxy_dng_decodable` fails).
    rrcloud_core::engine::admit_pending(&db_a, |_, _| true).unwrap();
    let cfg = rrcloud_core::transfer::TransferConfig::new(
        bucket.clone(),
        root.path().to_path_buf(),
        rrcloud_core::transfer::BackendProfile {
            digest_rejection_works: true,
        },
    );
    let up = rrcloud_core::transfer::pump_uploads(&db_a, &s3, &cfg, 1, &CancelFlag::new())
        .await
        .unwrap();
    assert_eq!(up.completed, vec![rk.clone()]);
    publish_pending(&db_a, &s3, &bucket).await.unwrap();
    put_device_entry(
        &db_a,
        &s3,
        &bucket,
        &DeviceProfile {
            name: "dev-a".into(),
            platform: "linux".into(),
            created: 1_750_000_000,
        },
    )
    .await
    .unwrap();

    let (_, new_cid) = cid_of(&new_raw);
    let mut strip_corrupt_proxy = valid_proxy_bytes();
    let sof3_pos = strip_corrupt_proxy
        .windows(2)
        .position(|w| w == [0xFF, 0xC3])
        .expect("lossless JPEG SOF3 marker inside proxy DNG");
    let sos_rel = strip_corrupt_proxy[sof3_pos..]
        .windows(2)
        .position(|w| w == [0xFF, 0xDA])
        .expect("lossless JPEG SOS marker after SOF3");
    let sos_pos = sof3_pos + sos_rel;
    strip_corrupt_proxy[sos_pos..sos_pos + 4].fill(0x00);
    assert!(
        validate_proxy_dng(&strip_corrupt_proxy).is_ok(),
        "header-only validation still passes when trailing strip bytes are truncated"
    );
    assert!(
        rrcloud_core::proxy::validate_proxy_dng_decodable(&strip_corrupt_proxy).is_err(),
        "full pixel validation must catch truncated strip data"
    );
    s3.put_object(
        &bucket,
        &preview_key(&new_cid),
        Bytes::from(strip_corrupt_proxy),
        &PutObjectOptions::default(),
    )
    .await
    .unwrap();

    // 2. Run the headless worker: it must detect that the existing `.pxy.dng`'s
    // pixels fail to decode, regenerate a decodable `.pxy.dng` from the
    // verified 64x48 original, and record `(64, 48)` instead of `(8256, 5504)`.
    let s3_cfg = g.s3_config();
    let worker = Worker::open(&WorkerConfig {
        state_dir: Some(worker_state.path().to_path_buf()),
        endpoint: s3_cfg.endpoint,
        bucket: bucket.clone(),
        region: s3_cfg.region,
        access_key_id: s3_cfg.access_key_id,
        secret_access_key: s3_cfg.secret_access_key,
    })
    .unwrap();
    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(report.previews_backfilled, vec![rk.clone()]);
    assert_eq!(report.previews_put, 1);

    let out = s3
        .get_object(&bucket, &preview_key(&new_cid), None)
        .await
        .unwrap();
    let repaired = out
        .body
        .collect_capped(MAX_STUB_PREVIEW_BYTES)
        .await
        .unwrap();
    assert!(
        rrcloud_core::proxy::validate_proxy_dng_decodable(&repaired).is_ok(),
        "worker must replace strip-corrupt preview with a decodable preview"
    );
}

#[tokio::test]
async fn validate_proxy_dng_rejects_oversized_embedded_jpeg_subifd() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("proxy-oversized-embedded-jpeg");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();

    let src = synthetic_proxy_dng_with_dims(
        32,
        24,
        &AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    let mut proxy = rrcloud_core::proxy::generate_proxy(&src).unwrap().dng;
    assert!(validate_proxy_dng(&proxy).is_ok());

    // Patch the embedded baseline preview JPEG (`SOF0` = `FF C0`) to advertise
    // 10000x10000 (> PROXY_LONG_EDGE) while leaving the LinearRaw `SOF3` strip
    // at 32x24.
    let sof0_pos = proxy
        .windows(2)
        .position(|w| w == [0xFF, 0xC0])
        .expect("embedded baseline preview JPEG SOF0 marker");
    let oversized = 10_000u16.to_be_bytes();
    proxy[sof0_pos + 5..sof0_pos + 7].copy_from_slice(&oversized);
    proxy[sof0_pos + 7..sof0_pos + 9].copy_from_slice(&oversized);

    assert!(
        validate_proxy_dng(&proxy).is_err(),
        "oversized embedded JPEG inside proxy DNG must be rejected"
    );

    let (_, cid) = cid_of(b"hostile-embedded-jpeg");
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from(proxy),
        &PutObjectOptions::default(),
    )
    .await
    .unwrap();
    assert!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid)
            .await
            .is_err(),
        "fetch_stub_preview must refuse to install a proxy with an oversized embedded JPEG"
    );
    assert!(!stub_preview_present(previews.path(), &cid));
    assert_eq!(
        fetch_stub_preview(&s3, &bucket, previews.path(), &cid)
            .await
            .unwrap(),
        PreviewFetch::Throttled
    );
}

#[tokio::test]
async fn converge_dirty_recovers_preview_dimensions_when_preview_arrived_first() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("converge-dirty-preview-dims");
    let s3 = g.client();
    let opts = PutObjectOptions::default();

    let dev_a = dev(DEV_A);
    let dev_b = dev(DEV_B);
    let (_da, _pa, db_a) = open_db(&dev_a);
    let (_db, _pb, db_b) = open_db(&dev_b);
    let root_a = tempfile::tempdir().unwrap();

    for (db, name) in [(&db_a, "dev-a"), (&db_b, "dev-b")] {
        put_device_entry(
            db,
            &s3,
            &bucket,
            &DeviceProfile {
                name: name.into(),
                platform: "linux".into(),
                created: 1_760_000_000,
            },
        )
        .await
        .unwrap();
    }

    let rk = rel("2026/converge-replaced.NEF");
    let local_path = rrcloud_core::transfer::local_target_path(root_a.path(), &rk, Kind::Original);
    std::fs::create_dir_all(local_path.parent().unwrap()).unwrap();

    let (old_b3, old_cid) = cid_of(b"old-8256x5504-raw");
    let mut base_vv = VersionVector::new();
    base_vv.bump(&dev_a);
    let mut initial = h::item_record(
        Kind::Original,
        ItemState::Synced,
        10_000,
        1_760_000_000_000_000_000,
        &dev_a,
    );
    initial.vv = base_vv.clone();
    initial.blake3 = Some(old_b3);
    initial.content_id = Some(old_cid);
    initial.w = Some(8256);
    initial.h = Some(5504);
    assert!(db_a.insert_item(&rk, &initial).unwrap());

    // Device A replaces the file locally with `new_bytes` (Dirty, w/h cleared).
    let new_bytes = b"replacement-4032x3024-raw-bytes";
    std::fs::write(&local_path, new_bytes).unwrap();
    let (new_b3, new_cid) = cid_of(new_bytes);
    rrcloud_core::engine::notify_local_change(
        &db_a,
        &rk,
        Kind::Original,
        &rrcloud_core::engine::LocalScan {
            size: new_bytes.len() as u64,
            mtime_unix_ns: 1_760_000_050_000_000_000,
            bytes: new_bytes,
        },
    )
    .unwrap();
    assert_eq!(db_a.get_item(&rk).unwrap().unwrap().w, None);

    // Device B first publishes `Kind::Preview` for `new_cid` carrying `(4032, 3024)`.
    let mut next_vv = base_vv.clone();
    next_vv.bump(&dev_b);
    let proxy = valid_proxy_bytes();
    s3.put_object(
        &bucket,
        &preview_key(&new_cid),
        Bytes::from(proxy.clone()),
        &opts,
    )
    .await
    .unwrap();
    enqueue_entry(
        &db_b,
        &JournalEntry {
            v: JOURNAL_VERSION,
            seq: 0,
            ts: 1_760_000_060,
            device: dev_b.clone(),
            op: Op::Put,
            kind: Kind::Preview,
            key: preview_key(&new_cid),
            vv: next_vv.clone(),
            size: Some(proxy.len() as u64),
            blake3: Some(Blake3Hex::from_bytes(&proxy)),
            sem_hash: None,
            rating: None,
            color_label: None,
            content_id: Some(new_cid.clone()),
            w: Some(4032),
            h: Some(3024),
            mtime: None,
            from_key: None,
        },
    )
    .unwrap();
    publish_pending(&db_b, &s3, &bucket).await.unwrap();

    let mut sink = ();
    let mut consumer = EngineConsumer::new(&db_a, root_a.path(), &mut sink).unwrap();
    reader::poll(&db_a, &s3, &bucket, &mut consumer)
        .await
        .unwrap();
    // Still Dirty (blake3 != content_id), so backfill was deferred.
    assert_eq!(db_a.get_item(&rk).unwrap().unwrap().state, ItemState::Dirty);
    assert_eq!(db_a.get_item(&rk).unwrap().unwrap().w, None);

    // Now Device B publishes the matching `Kind::Original` Put (without inline w/h).
    enqueue_entry(
        &db_b,
        &JournalEntry {
            v: JOURNAL_VERSION,
            seq: 0,
            ts: 1_760_000_061,
            device: dev_b.clone(),
            op: Op::Put,
            kind: Kind::Original,
            key: library_key(&rk),
            vv: next_vv,
            size: Some(new_bytes.len() as u64),
            blake3: Some(new_b3),
            sem_hash: None,
            rating: None,
            color_label: None,
            content_id: None,
            w: None,
            h: None,
            mtime: Some(1_760_000_050),
            from_key: None,
        },
    )
    .unwrap();
    publish_pending(&db_b, &s3, &bucket).await.unwrap();
    reader::poll(&db_a, &s3, &bucket, &mut consumer)
        .await
        .unwrap();

    let converged = db_a.get_item(&rk).unwrap().unwrap();
    assert_eq!(converged.state, ItemState::Hydrated);
    assert_eq!(converged.content_id, Some(new_cid));
    assert_eq!(
        (converged.w, converged.h),
        (Some(4032), Some(3024)),
        "converge_dirty must recover dimensions recorded when Kind::Preview arrived first"
    );
}

#[tokio::test]
async fn preview_pump_prefetches_eligible_item_via_preview_dims_table_when_record_dims_missing() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("pump-preview-dims-fallback");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();

    let dev_a = dev(DEV_A);
    let (_da, _pa, db) = open_db(&dev_a);

    let raw = proxy_bytes_with_dims(32, 24);
    let b3 = Blake3Hex::from_bytes(&raw);
    let cid = ContentId::from_blake3(&b3);
    let proxy = rrcloud_core::proxy::generate_proxy(&raw).unwrap().dng;
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from(proxy),
        &PutObjectOptions::default(),
    )
    .await
    .unwrap();

    // Simulate a record whose `(w, h)` on `ItemRecord` remained `None` (e.g.
    // `Kind::Preview` arrived while upload was in progress) while the
    // content-keyed `preview_dims` table already holds `(32, 24)`.
    let rk = rel("2026/in_progress_dims.nef");
    let mut rec = h::item_record(
        Kind::Original,
        ItemState::Stub,
        raw.len() as u64,
        1_760_000_000 * 1_000_000_000,
        db.device_id(),
    );
    rec.content_id = Some(cid.clone());
    rec.blake3 = Some(b3);
    assert!(db.insert_item(&rk, &rec).unwrap());
    db.set_preview_dims(&cid, (32, 24)).unwrap();

    let summary = rrcloud_core::transfer::pump_stub_previews_budgeted(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), 64 << 20)),
        12,
        1_760_000_100,
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert_eq!(summary.fetched, vec![rk]);
    assert!(stub_preview_present(previews.path(), &cid));
}

#[tokio::test]
async fn worker_reconciliation_regenerates_legacy_preview_without_as_shot_record_and_prunes_medium_aliases(
) {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("reconcile-legacy-as-shot");
    let s3 = g.client();
    let root = tempfile::tempdir().unwrap();
    let worker_state = tempfile::tempdir().unwrap();
    let dev_a = dev(DEV_A);
    let (_da, _pa, db_a) = open_db(&dev_a);

    let raw = proxy_bytes_with_dims(40, 30);
    let (b3, cid) = cid_of(&raw);
    let rk = rel("2026/legacy_exposure.dng");
    let local_path = root.path().join("2026/legacy_exposure.dng");
    std::fs::create_dir_all(local_path.parent().unwrap()).unwrap();
    std::fs::write(&local_path, &raw).unwrap();
    let mut rec = h::item_record(
        Kind::Original,
        ItemState::Dirty,
        raw.len() as u64,
        1_760_000_000 * 1_000_000_000,
        db_a.device_id(),
    );
    rec.content_id = Some(cid.clone());
    rec.blake3 = Some(b3);
    assert!(db_a.insert_item(&rk, &rec).unwrap());
    rrcloud_core::engine::admit_pending(&db_a, |_, _| true).unwrap();
    let cfg = rrcloud_core::transfer::TransferConfig::new(
        bucket.clone(),
        root.path().to_path_buf(),
        rrcloud_core::transfer::BackendProfile {
            digest_rejection_works: true,
        },
    );
    let up = rrcloud_core::transfer::pump_uploads(&db_a, &s3, &cfg, 1, &CancelFlag::new())
        .await
        .unwrap();
    assert_eq!(up.completed, vec![rk.clone()]);
    publish_pending(&db_a, &s3, &bucket).await.unwrap();
    put_device_entry(
        &db_a,
        &s3,
        &bucket,
        &DeviceProfile {
            name: "dev-a".into(),
            platform: "linux".into(),
            created: 1_750_000_000,
        },
    )
    .await
    .unwrap();

    // Seed a tagged, pixel-decodable legacy `.pxy.dng` whose `AsShotExposure`
    // record is missing.
    let mut legacy = rrcloud_core::proxy::generate_proxy(&raw).unwrap().dng;
    let creator = b"RapidRawCloud\0";
    let pos = legacy
        .windows(creator.len())
        .position(|w| w == creator)
        .unwrap();
    legacy[pos] = b'X';
    assert!(rrcloud_core::proxy::validate_proxy_dng_decodable(&legacy).is_ok());
    assert!(rrcloud_core::proxy::read_as_shot_exposure(&legacy).is_none());
    s3.put_object(
        &bucket,
        &preview_key(&cid),
        Bytes::from(legacy),
        &PutObjectOptions::default(),
    )
    .await
    .unwrap();

    let s3_cfg = g.s3_config();
    let worker = Worker::open(&WorkerConfig {
        state_dir: Some(worker_state.path().to_path_buf()),
        endpoint: s3_cfg.endpoint,
        bucket: bucket.clone(),
        region: s3_cfg.region,
        access_key_id: s3_cfg.access_key_id,
        secret_access_key: s3_cfg.secret_access_key,
    })
    .unwrap();
    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(report.previews_backfilled, vec![rk]);
    assert_eq!(report.previews_put, 1);

    let out = s3
        .get_object(&bucket, &preview_key(&cid), None)
        .await
        .unwrap();
    let repaired = out
        .body
        .collect_capped(MAX_STUB_PREVIEW_BYTES)
        .await
        .unwrap();
    assert!(
        rrcloud_core::proxy::read_as_shot_exposure(&repaired).is_some(),
        "worker reconciliation must regenerate decodable legacy previews lacking as-shot exposure"
    );

    // Also verify durable seeded medium alias cleanup across eviction and
    // below-budget reconciliation (Android background handoff + pump eviction).
    let thumbs_dir = tempfile::tempdir().unwrap();
    let previews_dir = tempfile::tempdir().unwrap();
    let webview_cache = tempfile::tempdir().unwrap();
    let durable_med = thumbs_dir
        .path()
        .join(format!("{}_medium.jpg", cid.as_str()));
    let alias_med = webview_cache.path().join("abc123_medium.jpg");
    std::fs::write(&durable_med, vec![7u8; 2048]).unwrap();
    std::fs::write(&alias_med, vec![7u8; 2048]).unwrap();
    rrcloud_core::transfer::record_seeded_medium_alias(thumbs_dir.path(), &cid, &alias_med);
    assert!(alias_med.is_file());

    // Single-owner verification: if a file is replaced at the same timestamp so
    // its new content ID (`cid_b`) reuses the same `alias_med` cache path,
    // evicting the old `cid` must NOT delete `cid_b`'s live replacement.
    let (_, cid_b) = cid_of(&proxy_bytes_with_dims(28, 20));
    let durable_med_b = thumbs_dir
        .path()
        .join(format!("{}_medium.jpg", cid_b.as_str()));
    std::fs::write(&durable_med_b, vec![9u8; 2048]).unwrap();
    rrcloud_core::transfer::record_seeded_medium_alias(thumbs_dir.path(), &cid_b, &alias_med);
    std::fs::remove_file(&durable_med).unwrap();
    rrcloud_core::transfer::enforce_preview_store_budget(
        &db_a,
        previews_dir.path(),
        thumbs_dir.path(),
        64 << 20,
        &std::collections::HashSet::new(),
    )
    .unwrap();
    assert!(
        alias_med.is_file(),
        "evicting the old content ID must not delete an alias now owned by cid_b"
    );

    // Once the current owner `durable_med_b` is evicted, below-budget
    // reconciliation unlinks `alias_med` and logs the eviction notification.
    std::fs::remove_file(&durable_med_b).unwrap();
    rrcloud_core::transfer::enforce_preview_store_budget(
        &db_a,
        previews_dir.path(),
        thumbs_dir.path(),
        64 << 20,
        &std::collections::HashSet::new(),
    )
    .unwrap();
    assert!(
        !alias_med.exists(),
        "below-budget reconciliation must unlink orphaned webview medium aliases"
    );
    let drained = rrcloud_core::transfer::drain_evicted_medium_aliases(thumbs_dir.path());
    assert!(
        drained.iter().any(|e| e.alias_path == alias_med),
        "eviction notification log must record the unlinked alias"
    );

    // Verify ambiguous legacy zero-baseline DNG exposure reconciliation even
    // when `(w, h)` were already recorded on the journaled original, plus
    // targeted `prune_medium_aliases_for_stems` under `with_medium_alias_lock`.
    let zero_baseline_dng =
        rrcloud_core::proxy::synthetic_dng_with_baseline_exposure(36, 24, (0, 1));
    assert_eq!(
        AsShotExposure::from_original_bytes(&zero_baseline_dng),
        Some(AsShotExposure {
            scene_referred: true,
            dng_baseline: Some(0.0),
            highlight_preservation: 0.0,
        })
    );
    let (zb_b3, zb_cid) = cid_of(&zero_baseline_dng);
    let zb_rk = rel("2026/explicit_zero_baseline.dng");
    let zb_local = root.path().join("2026/explicit_zero_baseline.dng");
    std::fs::write(&zb_local, &zero_baseline_dng).unwrap();
    let mut zb_rec = h::item_record(
        Kind::Original,
        ItemState::Dirty,
        zero_baseline_dng.len() as u64,
        1_760_000_200 * 1_000_000_000,
        db_a.device_id(),
    );
    zb_rec.content_id = Some(zb_cid.clone());
    zb_rec.blake3 = Some(zb_b3);
    zb_rec.w = Some(36);
    zb_rec.h = Some(24);
    assert!(db_a.insert_item(&zb_rk, &zb_rec).unwrap());
    rrcloud_core::engine::admit_pending(&db_a, |_, _| true).unwrap();
    let up2 = rrcloud_core::transfer::pump_uploads(&db_a, &s3, &cfg, 1, &CancelFlag::new())
        .await
        .unwrap();
    assert_eq!(up2.completed, vec![zb_rk.clone()]);
    publish_pending(&db_a, &s3, &bucket).await.unwrap();

    // Seed an existing `.pxy.dng` carrying the ambiguous legacy record
    // (`dng_baseline: None`, written before `FLAG_ZERO_BASELINE` existed).
    let ambiguous_legacy_proxy = synthetic_proxy_dng(&AsShotExposure {
        scene_referred: true,
        dng_baseline: None,
        highlight_preservation: 0.0,
    });
    assert!(
        rrcloud_core::proxy::read_as_shot_exposure(&ambiguous_legacy_proxy)
            .unwrap()
            .is_ambiguous_legacy()
    );
    s3.put_object(
        &bucket,
        &preview_key(&zb_cid),
        Bytes::from(ambiguous_legacy_proxy),
        &PutObjectOptions::default(),
    )
    .await
    .unwrap();

    let report2 = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .unwrap();
    assert_eq!(
        report2.previews_backfilled,
        vec![zb_rk],
        "worker must regenerate legacy previews whose ambiguous exposure mismatches explicit 0 EV DNG baseline"
    );
    assert_eq!(report2.previews_put, 1);
    let repaired_zb = s3
        .get_object(&bucket, &preview_key(&zb_cid), None)
        .await
        .unwrap()
        .body
        .collect_capped(MAX_STUB_PREVIEW_BYTES)
        .await
        .unwrap();
    assert_eq!(
        rrcloud_core::proxy::read_as_shot_exposure(&repaired_zb).map(|e| e.dng_baseline),
        Some(Some(0.0)),
        "regenerated preview must carry FLAG_ZERO_BASELINE (Some(0.0))"
    );

    // Targeted stem pruning only touches aliases of the evicted stem and
    // respects `with_medium_alias_lock` if a replacement is installed first.
    let alias_keep = webview_cache.path().join("keep_medium.jpg");
    let alias_evict = webview_cache.path().join("evict_medium.jpg");
    let durable_zb = thumbs_dir
        .path()
        .join(format!("{}_medium.jpg", zb_cid.as_str()));
    std::fs::write(&durable_zb, vec![5u8; 1024]).unwrap();
    std::fs::write(&alias_keep, vec![5u8; 1024]).unwrap();
    std::fs::write(&alias_evict, vec![6u8; 1024]).unwrap();
    rrcloud_core::transfer::record_seeded_medium_alias(thumbs_dir.path(), &zb_cid, &alias_keep);
    rrcloud_core::transfer::record_seeded_medium_alias(thumbs_dir.path(), &cid, &alias_evict);

    let targeted = rrcloud_core::transfer::prune_medium_aliases_for_stems(
        thumbs_dir.path(),
        previews_dir.path(),
        &[cid.as_str().to_owned()],
    );
    assert_eq!(targeted.len(), 1);
    assert_eq!(targeted[0].alias_path, alias_evict);
    assert!(!alias_evict.exists());
    assert!(
        alias_keep.is_file(),
        "targeted stem pruning must leave unrelated aliases untouched"
    );
    assert!(
        targeted[0].generation > 0,
        "evicted alias notification must carry a non-zero generation"
    );
    let evicted_gen = targeted[0].generation;
    std::fs::write(&alias_evict, vec![6u8; 1024]).unwrap();
    rrcloud_core::transfer::record_seeded_medium_alias(thumbs_dir.path(), &zb_cid, &alias_evict);
    let recreated_gen =
        rrcloud_core::transfer::current_medium_alias_generation(&alias_evict).expect("gen");
    assert!(
        recreated_gen > evicted_gen,
        "recreated alias generation ({recreated_gen}) must exceed evicted generation ({evicted_gen})"
    );
    let _ = rrcloud_core::transfer::drain_evicted_medium_aliases(thumbs_dir.path());

    // `invalidate_cached_stub_preview_reclaimed` returns `(false, 0)` on a
    // deletion failure (e.g. non-removable directory at `dng_path`) rather than
    // claiming bytes were unlinked.
    let unremovable_dng = previews_dir
        .path()
        .join(format!("{}_dir.pxy.dng", cid.as_str()));
    std::fs::create_dir_all(&unremovable_dng).unwrap();
    assert_eq!(
        rrcloud_core::transfer::invalidate_cached_stub_preview_reclaimed(
            &unremovable_dng,
            None,
            true,
        ),
        (false, 0),
        "failed remove_file must not report invalidation or subtract bytes"
    );
    std::fs::remove_dir(&unremovable_dng).unwrap();
}

#[tokio::test]
async fn thumb_pump_replaces_older_unpinned_mediums_and_remote_size_hints_expire_after_shrink() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("thumb-replace-and-hint-expiry");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;

    // 1. Seed an older unpinned stub whose 300-byte `_medium.jpg` fills a
    // 350-byte budget, then add a newer unpinned stub with a 300-byte
    // `_medium.jpg`: `pump_stub_thumbs_budgeted` must fetch the newer medium
    // thumbnail and evict the older unpinned one to stay within budget.
    let cid_old = seed_stub(&db, "2026/older.NEF", now_unix - 3_600, false);
    for (cid, med_len) in [(&cid_old, 300usize)] {
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Small),
            Bytes::from_static(b"small"),
            &opts,
        )
        .await
        .unwrap();
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Medium),
            Bytes::from(vec![1u8; med_len]),
            &opts,
        )
        .await
        .unwrap();
    }
    let ts1 = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 350)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts1.failed.is_empty());
    assert!(stub_thumb_path(thumbs.path(), &cid_old, ThumbSize::Medium).is_file());

    let cid_new = seed_stub(&db, "2026/newer.NEF", now_unix, false);
    s3.put_object(
        &bucket,
        &thumb_key(&cid_new, ThumbSize::Small),
        Bytes::from_static(b"small"),
        &opts,
    )
    .await
    .unwrap();
    // First publish an oversized 600-byte medium thumb so `.medsize` is written.
    s3.put_object(
        &bucket,
        &thumb_key(&cid_new, ThumbSize::Medium),
        Bytes::from(vec![2u8; 600]),
        &opts,
    )
    .await
    .unwrap();
    let ts_over = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 350)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts_over.failed.is_empty());
    let new_med_hint = thumbs.path().join(format!("{}.medsize", cid_new.as_str()));
    assert!(new_med_hint.is_file(), "oversized medium writes .medsize");
    assert!(!stub_thumb_path(thumbs.path(), &cid_new, ThumbSize::Medium).exists());

    // Worker replaces `cid_new`'s medium thumb with a smaller 300-byte version,
    // and `.medsize` ages past `STUB_THUMB_RETRY_AFTER`: remote prefetch must
    // revalidate, install `cid_new`'s medium thumb, and evict `cid_old`!
    s3.put_object(
        &bucket,
        &thumb_key(&cid_new, ThumbSize::Medium),
        Bytes::from(vec![3u8; 300]),
        &opts,
    )
    .await
    .unwrap();
    rrcloud_core::mtime::set_mtime(
        &new_med_hint,
        std::time::SystemTime::now()
            - rrcloud_core::transfer::STUB_THUMB_RETRY_AFTER
            - Duration::from_secs(5),
    )
    .unwrap();
    let ts2 = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 350)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        10,
    )
    .await
    .unwrap();
    assert!(ts2.failed.is_empty());
    assert!(
        stub_thumb_path(thumbs.path(), &cid_new, ThumbSize::Medium).is_file(),
        "expired .medsize must let a shrunken newer medium thumb replace an older unpinned entry"
    );
    assert!(
        !stub_thumb_path(thumbs.path(), &cid_old, ThumbSize::Medium).exists(),
        "older unpinned medium thumb must be evicted to keep the store within budget"
    );
    assert_eq!(ts2.evicted_medium_stems, vec![cid_old.as_str().to_owned()]);

    // 2. Local backfill (`admit_local_proxy`) keeps honoring an aged `.pxysize`
    // hint without expiring so local RAW decodes are never repeated.
    let aged_pxy_hint = previews
        .path()
        .join(format!("{}.pxysize", cid_old.as_str()));
    std::fs::write(&aged_pxy_hint, "50000").unwrap();
    rrcloud_core::mtime::set_mtime(
        &aged_pxy_hint,
        std::time::SystemTime::now() - Duration::from_secs(86_400),
    )
    .unwrap();
    assert_eq!(
        rrcloud_core::transfer::admit_local_proxy(
            previews.path(),
            thumbs.path(),
            &cid_old,
            false,
            1024,
        ),
        rrcloud_core::transfer::LocalProxyAdmission::EvictedOverBudget,
        "local backfill hint must remain persistent across hint expiry windows"
    );
}

#[tokio::test]
async fn cancel_predicate_aborts_preview_commit_and_marker_writes_synchronously() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("preview-sync-cancel");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let opts = PutObjectOptions::default();

    // 1. Valid preview whose `CancelFlag::with_predicate` trips right as the
    // body finishes downloading (before validation / disk install): must return
    // `Cancelled` without writing `.pxy.dng` or `.noproxy`.
    let proxy_bytes = valid_proxy_bytes();
    let (_, cid_valid) = cid_of(b"valid-proxy-cancelled-before-commit");
    s3.put_object(
        &bucket,
        &preview_key(&cid_valid),
        Bytes::from(proxy_bytes),
        &opts,
    )
    .await
    .unwrap();

    // Poll sequence inside `fetch_stub_preview_admitted`:
    // 1: initial check before create_dir_all
    // 2: `until_cancelled` poll before `get_object`
    // 3: `until_cancelled` poll before first `body.try_next()`
    // 4: `until_cancelled` poll before EOF `body.try_next()`
    // 5: synchronous check after `collect_capped_cancellable` / before install!
    let checks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let checks_cl = std::sync::Arc::clone(&checks);
    let cancel_after_body = CancelFlag::with_predicate(move || {
        checks_cl.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 4
    });
    let res = rrcloud_core::transfer::fetch_stub_preview_cancellable(
        &s3,
        &bucket,
        previews.path(),
        &cid_valid,
        &cancel_after_body,
    )
    .await;
    assert!(
        matches!(res, Err(rrcloud_core::transfer::TransferError::Cancelled)),
        "expected Cancelled, got {res:?}"
    );
    assert!(!stub_preview_path(previews.path(), &cid_valid).exists());
    assert!(!rrcloud_core::transfer::stub_preview_is_throttled(
        previews.path(),
        &cid_valid
    ));

    // 2. Missing remote preview cancelled before `touch_marker(&marker)`: must
    // return `Cancelled` without writing `.noproxy`.
    let (_, cid_missing) = cid_of(b"missing-remote-preview");
    let checks_missing = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let checks_missing_cl = std::sync::Arc::clone(&checks_missing);
    let cancel_on_404 = CancelFlag::with_predicate(move || {
        checks_missing_cl.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 2
    });
    let res_404 = rrcloud_core::transfer::fetch_stub_preview_cancellable(
        &s3,
        &bucket,
        previews.path(),
        &cid_missing,
        &cancel_on_404,
    )
    .await;
    assert!(matches!(
        res_404,
        Err(rrcloud_core::transfer::TransferError::Cancelled)
    ));
    assert!(!rrcloud_core::transfer::stub_preview_is_throttled(
        previews.path(),
        &cid_missing
    ));
}

#[test]
fn medium_alias_generations_retire_on_disk_cache_unlink_and_clear() {
    let cache = tempfile::tempdir().unwrap();
    let alias_a = cache.path().join("aaa_medium.jpg");
    let alias_b = cache.path().join("bbb_medium.jpg");
    std::fs::write(&alias_a, b"jpg-a").unwrap();
    std::fs::write(&alias_b, b"jpg-b").unwrap();

    let gen_a =
        rrcloud_core::transfer::ensure_medium_alias_generation_value(&alias_a).expect("gen a");
    let gen_b =
        rrcloud_core::transfer::ensure_medium_alias_generation_value(&alias_b).expect("gen b");
    assert!(gen_a > 0 && gen_b > gen_a);
    assert!(rrcloud_core::transfer::has_tracked_medium_alias_generation(
        &alias_a
    ));
    assert!(rrcloud_core::transfer::has_tracked_medium_alias_generation(
        &alias_b
    ));

    let retired_a = rrcloud_core::transfer::with_medium_alias_lock(&alias_a, || {
        std::fs::remove_file(&alias_a).unwrap();
        rrcloud_core::transfer::retire_medium_alias_generation_locked(&alias_a)
    });
    assert!(retired_a > gen_a);
    assert!(
        !rrcloud_core::transfer::has_tracked_medium_alias_generation(&alias_a),
        "retiring a deleted disk-cache file must drop its map entry"
    );
    assert!(rrcloud_core::transfer::has_tracked_medium_alias_generation(
        &alias_b
    ));

    let alias_recreated = cache.path().join("ccc_medium.jpg");
    std::fs::write(&alias_recreated, b"jpg-c").unwrap();
    let gen_c = rrcloud_core::transfer::ensure_medium_alias_generation_value(&alias_recreated)
        .expect("gen c");
    assert!(gen_c > gen_b);

    // Simulate `clear_thumbnail_cache`: directory is removed and recreated, and
    // a concurrent thumbnail writer recreates `alias_recreated` before
    // `clear_medium_alias_registry_under` runs.
    std::fs::remove_dir_all(cache.path()).unwrap();
    std::fs::create_dir_all(cache.path()).unwrap();
    std::fs::write(&alias_recreated, b"jpg-c-recreated").unwrap();

    rrcloud_core::transfer::clear_medium_alias_registry_under(cache.path());
    assert!(
        !rrcloud_core::transfer::has_tracked_medium_alias_generation(&alias_b),
        "clearing the cache directory must drop absent tracked entries under it"
    );
    assert!(
        rrcloud_core::transfer::has_tracked_medium_alias_generation(&alias_recreated),
        "a medium thumbnail recreated before the clear hook runs must retain its tracking record"
    );
}

#[tokio::test]
async fn duplicate_copies_share_one_fetch_slot_in_thumb_and_preview_pumps() {
    let Some(g) = garage::shared() else {
        return;
    };
    let bucket = g.create_unique_bucket("dedup-cid-pumps");
    let s3 = g.client();
    let previews = tempfile::tempdir().unwrap();
    let thumbs = tempfile::tempdir().unwrap();
    let (_dbdir, _dbpath, db) = open_db(&dev(DEV_A));
    let opts = PutObjectOptions::default();
    let now_unix = 1_800_000_000i64;

    // Three copies of photo A share `cid_a` (one copy is recent, two are older),
    // plus one distinct recent photo B (`cid_b`). With `max_fetches = 2`, a
    // non-deduplicating pump would spend both slots on copies of A and never
    // reach B!
    let (b3_a, cid_a) = cid_of(b"shared-photo-a");
    for (name, mtime) in [
        ("2020/a_old1.NEF", now_unix - 5 * 365 * 86_400),
        ("2021/a_old2.NEF", now_unix - 4 * 365 * 86_400),
        ("2026/a_recent.NEF", now_unix - 86_400),
    ] {
        let mut rec = h::item_record(
            Kind::Original,
            ItemState::Stub,
            10_000_000,
            mtime * 1_000_000_000,
            db.device_id(),
        );
        rec.blake3 = Some(b3_a.clone());
        rec.w = Some(6000);
        rec.h = Some(4000);
        assert!(db.insert_item(&rel(name), &rec).unwrap());
    }
    let cid_b = seed_stub(&db, "2026/b_distinct.NEF", now_unix - 2 * 86_400, false);

    let proxy_bytes = valid_proxy_bytes();
    for cid in [&cid_a, &cid_b] {
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Small),
            Bytes::from_static(b"small-jpg"),
            &opts,
        )
        .await
        .unwrap();
        s3.put_object(
            &bucket,
            &thumb_key(cid, ThumbSize::Medium),
            Bytes::from_static(b"medium-jpg"),
            &opts,
        )
        .await
        .unwrap();
        s3.put_object(
            &bucket,
            &preview_key(cid),
            Bytes::from(proxy_bytes.clone()),
            &opts,
        )
        .await
        .unwrap();
    }

    // `max_fetches = 2` for thumbs: Pass 1 fetches small for `cid_a` (1 slot,
    // seeding all 3 copy relkeys and preserving `wants_medium` from the recent
    // copy) AND small for `cid_b` (2nd slot)!
    let ts1 = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 10 * 1024 * 1024)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        2,
    )
    .await
    .unwrap();
    assert!(stub_small_thumb_present(thumbs.path(), &cid_a));
    assert!(
        stub_small_thumb_present(thumbs.path(), &cid_b),
        "deduplicating cid_a copies must leave the second slot for cid_b"
    );
    assert_eq!(
        ts1.fetched.len(),
        4,
        "all 3 sharing relkeys of cid_a plus cid_b must be reported fetched"
    );

    // Next thumb pass with `max_fetches = 2` fetches medium for both `cid_a`
    // and `cid_b`!
    let ts2 = pump_stub_thumbs_budgeted(
        &db,
        &s3,
        &bucket,
        thumbs.path(),
        Some((previews.path(), 10 * 1024 * 1024)),
        Some((12, now_unix)),
        &CancelFlag::new(),
        2,
    )
    .await
    .unwrap();
    assert!(ts2.failed.is_empty());
    assert!(stub_thumb_path(thumbs.path(), &cid_a, ThumbSize::Medium).is_file());
    assert!(stub_thumb_path(thumbs.path(), &cid_b, ThumbSize::Medium).is_file());

    // Preview pump with `max_fetches = 2` must fetch smart previews for BOTH
    // `cid_a` and `cid_b` rather than spending multiple slots on `cid_a`!
    let ps = pump_stub_previews_budgeted_with_leases(
        &db,
        &s3,
        &bucket,
        previews.path(),
        Some((thumbs.path(), 10 * 1024 * 1024)),
        None,
        12,
        now_unix,
        &CancelFlag::new(),
        2,
    )
    .await
    .unwrap();
    assert!(ps.failed.is_empty());
    assert!(stub_preview_present(previews.path(), &cid_a));
    assert!(
        stub_preview_present(previews.path(), &cid_b),
        "deduplicating preview candidates by ContentId must allow cid_b to prefetch in the 2nd slot"
    );
}
