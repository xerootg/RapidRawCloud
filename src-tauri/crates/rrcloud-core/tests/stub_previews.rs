//! §4.3 / §4.4 remote smart-preview (`.pxy.dng`) download, recency prefetch,
//! `preview_budget_gb` LRU store eviction, and `(w, h)` backfill for
//! dock/phone originals whose smart preview was generated later by the worker.

mod common;

use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use common::garage;
use common::sync::{dev, open_db, rel, DEV_A, DEV_B};
use common::transfer as h;
use rrcloud_core::as_shot::AsShotExposure;
use rrcloud_core::clock::VersionVector;
use rrcloud_core::engine::EngineConsumer;
use rrcloud_core::journal::{JournalEntry, Kind, Op, JOURNAL_VERSION};
use rrcloud_core::keys::{library_key, preview_key, ThumbSize};
use rrcloud_core::proxy::synthetic_proxy_dng;
use rrcloud_core::reader::JournalConsumer;
use rrcloud_core::s3::PutObjectOptions;
use rrcloud_core::semhash::{Blake3Hex, ContentId};
use rrcloud_core::state::ItemState;
use rrcloud_core::transfer::{
    evict_preview_store, fetch_stub_preview, fetch_stub_preview_with, pump_stub_previews,
    stub_preview_path, stub_preview_present, stub_thumb_path, CancelFlag, PreviewFetch,
    TransferError,
};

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

    // 2. Invalid bytes are rejected and never written to the durable store.
    let err = fetch_stub_preview(&s3, &bucket, previews.path(), &cid_bad)
        .await
        .expect_err("corrupt preview must fail");
    assert!(
        matches!(err, TransferError::PreviewInvalid { .. }),
        "expected PreviewInvalid, got {err:?}"
    );
    assert!(!stub_preview_present(previews.path(), &cid_bad));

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
    let s_oldest = stub_thumb_path(thumbs.path(), &cid_oldest, ThumbSize::Small);

    std::fs::write(&p_oldest, vec![1u8; 4000]).unwrap();
    std::fs::write(&m_oldest, vec![2u8; 1000]).unwrap();
    std::fs::write(&s_oldest, vec![3u8; 5000]).unwrap(); // small thumb: excluded from eviction
    std::fs::write(&p_protected, vec![4u8; 4000]).unwrap();
    std::fs::write(&p_newest, vec![5u8; 4000]).unwrap();

    let t = |secs: u64| UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs);
    rrcloud_core::mtime::set_mtime(&p_protected, t(10)).unwrap(); // oldest of all, but protected!
    rrcloud_core::mtime::set_mtime(&m_oldest, t(20)).unwrap();
    rrcloud_core::mtime::set_mtime(&p_oldest, t(30)).unwrap();
    rrcloud_core::mtime::set_mtime(&p_newest, SystemTime::now()).unwrap();

    let mut protected = HashSet::new();
    protected.insert(cid_protected.clone());

    // Total counted = 4000 + 1000 + 4000 + 4000 = 13000 bytes (small thumb 5000 excluded).
    // Budget = 8000 bytes -> must evict m_oldest (1000) and p_oldest (4000) = 5000 reclaimed,
    // leaving p_protected (4000) + p_newest (4000) = 8000, plus s_oldest untouched!
    let reclaimed =
        evict_preview_store(previews.path(), thumbs.path(), 8000, &protected).expect("evict");
    assert_eq!(reclaimed, 5000);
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
