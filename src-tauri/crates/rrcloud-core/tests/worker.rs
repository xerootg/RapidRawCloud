//! Failing tests for the headless worker (`rrcloud_core::worker`,
//! ARCHITECTURE.md §6, with §2.1/§2.3/§2.10 as the surrounding contract).
//! Garage-backed, with the foreign-ingest E2E additionally corpus-gated.
//!
//! The suite drives `worker::run_cycle` **directly** (the bin's `main` is a
//! thin shell), so every §6 duty is pinned as a decision, not a smoke
//! signal:
//!
//! - **DURABLE-STATE-MANDATORY** — a worker opened without a persistent
//!   state dir refuses to journal (typed hard error, before any journal
//!   write); with one it journals under a stable device id whose seq never
//!   regresses across two `run_cycle` invocations in separate instances.
//! - **FOREIGN-INGEST E2E** — a real corpus RAW dropped into `library/`
//!   with no journal entry is adopted (attest + put), a `.pxy.dng` preview
//!   and `_small`/`_medium` thumbs are generated and PUT under `content_id`
//!   keys, and a second "phone" (`EngineConsumer`) converges to a cloud
//!   placeholder for the original and can seed the thumb — camera → bucket
//!   → phone with no bucket notifications.
//! - **IDEMPOTENCE** — a second cycle with nothing new adopts nothing,
//!   makes no duplicate proxies, and publishes no new journal entries.
//! - **GC / COMPACTION through the worker** — a tombstone past grace is
//!   destroyed (its data keys + the tombstone object) and folded into the
//!   worker's deleted set; covered, aged own segments are compacted away.
//! - **STATELESS REFUSAL** — the journaling role without a state dir is a
//!   typed hard error reached before any S3/journal contact.
//!
//! Server-time thresholds are exercised by planting history relative to a
//! fixed `NOW` and passing `CycleOptions { clock: Some(ServerClock::pinned
//! (..)), .. }`, never by sleeping (the `compact.rs` pattern).

mod common;

use std::path::PathBuf;

use bytes::Bytes;
use common::engine as eh;
use common::garage;
use common::sync::{dev, entry as journal_entry, open_db, rel, DEV_A, DEV_B};
use common::transfer as th;
use common::transfer::CountingS3;

use rrcloud_core::clock::{DeviceId, VersionVector};
use rrcloud_core::compact::{CompactConfig, ServerClock};
use rrcloud_core::engine::{item_local_path, sidecar_item_relkey};
use rrcloud_core::journal::{Kind, Op, Tombstone};
use rrcloud_core::keys::{
    journal_segment_key, library_key, preview_key, sidecar_key, thumb_key, tombstone_key, RelKey,
    ThumbSize,
};
use rrcloud_core::manifest::{build_manifest, get_manifest, put_manifest};
use rrcloud_core::proxy::PROXY_GENERATOR_EPOCH;
use rrcloud_core::publisher::{enqueue_entry, publish_pending};
use rrcloud_core::s3::{PutObjectOptions, S3Client};
use rrcloud_core::semhash::{Blake3Hex, ContentId};
use rrcloud_core::state::{
    DeletedRecord, DerivationFailure, DerivationKey, ItemRecord, ItemState, SyncDb,
};
use rrcloud_core::worker::{self, CycleOptions, Worker, WorkerConfig, WorkerError};

// A fixed "server now" so every planted history is deterministic relative
// to it (same convention as `tests/compact.rs`).
const NOW: i64 = 1_769_904_000;

const DAY: i64 = 86_400;

/// The real wall clock in unix seconds — the shared Garage runs on this host,
/// so it is (to within a second) what the bucket stamps on a freshly PUT
/// object's `LastModified`.
fn real_now() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs(),
    )
    .expect("fits i64")
}

/// The pinned "server now" for the tombstone-GC test: 31 days after the real
/// write instant, because GC ages a tombstone by the server-asserted
/// `LastModified` of its object as well as its body's `server_ts` (`min` of
/// the two) — same convention as `tests/compact.rs`'s `gc_now`.
fn gc_now() -> i64 {
    real_now() + 31 * DAY
}

// ---------------------------------------------------------------------------
// Config / small helpers
// ---------------------------------------------------------------------------

/// A [`WorkerConfig`] pointed at the shared Garage instance and `bucket`,
/// with `state_dir` as given (`None` is the stateless case the worker
/// refuses to journal in). Built directly rather than through `from_env`
/// so parallel tests never race on the process environment.
fn worker_cfg(g: &garage::Garage, bucket: &str, state_dir: Option<PathBuf>) -> WorkerConfig {
    let s3 = g.s3_config();
    WorkerConfig {
        state_dir,
        endpoint: s3.endpoint,
        bucket: bucket.to_string(),
        region: s3.region,
        access_key_id: s3.access_key_id,
        secret_access_key: s3.secret_access_key,
    }
}

fn vv(pairs: &[(&DeviceId, u32)]) -> VersionVector {
    pairs.iter().map(|(d, c)| ((*d).clone(), *c)).collect()
}

async fn put_raw(client: &S3Client, bucket: &str, key: &str, body: &[u8]) {
    client
        .put_object(
            bucket,
            key,
            Bytes::copy_from_slice(body),
            &PutObjectOptions::default(),
        )
        .await
        .unwrap_or_else(|e| panic!("put {key}: {e}"));
}

async fn exists(client: &S3Client, bucket: &str, key: &str) -> bool {
    client.head_object(bucket, key).await.is_ok()
}

/// A soft-deleted original item record carrying `content`/`blake3` — the
/// runner's local view of an item whose tombstone the worker will GC.
fn deleted_original_record(content: &ContentId, vv_: VersionVector) -> ItemRecord {
    ItemRecord {
        kind: Kind::Original,
        state: ItemState::Synced,
        size: 1024,
        mtime_unix_ns: 0,
        blake3: Some(Blake3Hex::from_bytes(b"gc-original")),
        sem_hash: None,
        vv: vv_,
        content_id: Some(content.clone()),
        w: Some(100),
        h: Some(100),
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
        deleted: true,
    }
}

/// Publishes `n` single-entry own sidecar segments under `db`'s prefix
/// (seqs 1..=n), stamping each with a planted publish instant so the §2.10
/// 14-day cap is exercised deterministically. Returns the first-seqs.
async fn publish_own_segments(
    db: &SyncDb,
    client: &S3Client,
    bucket: &str,
    n: usize,
    seg_server_ts: i64,
) -> Vec<u64> {
    let mut segs = Vec::new();
    for i in 0..n {
        let e = common::sync::entry(
            db.device_id(),
            Op::Put,
            Kind::Sidecar,
            sidecar_key(&rel(&format!("img/i{i:04}.NEF"))),
        );
        enqueue_entry(db, &e).expect("enqueue");
        let report = publish_pending(db, client, bucket).await.expect("publish");
        for first in report.segments {
            db.set_segment_published_server_ts(first, seg_server_ts)
                .expect("stamp seg ts");
            segs.push(first);
        }
    }
    segs
}

// ---------------------------------------------------------------------------
// Corpus gating (mirrors tests/proxy.rs)
// ---------------------------------------------------------------------------

/// The corpus directory, or `None` → skip. `RRCLOUD_RAW_CORPUS` overrides
/// the default `/tmp/claude-0/raws`.
fn corpus_dir() -> Option<PathBuf> {
    let p = std::env::var("RRCLOUD_RAW_CORPUS")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "/tmp/claude-0/raws".to_string());
    let pb = PathBuf::from(p);
    pb.is_dir().then_some(pb)
}

/// The smallest decodable RAW in the corpus (fastest proxy generation), as
/// `(filename, bytes)`. Restricts to the extensions the golden corpus uses.
fn smallest_raw(dir: &std::path::Path) -> Option<(String, Vec<u8>)> {
    let exts = ["dng", "cr3", "nef", "arw", "raf"];
    let mut best: Option<(u64, PathBuf)> = None;
    for entry in std::fs::read_dir(dir).ok()? {
        let path = entry.ok()?.path();
        let is_raw = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| exts.contains(&e.to_ascii_lowercase().as_str()))
            .unwrap_or(false);
        if !is_raw {
            continue;
        }
        let len = std::fs::metadata(&path).ok()?.len();
        if best.as_ref().map(|(b, _)| len < *b).unwrap_or(true) {
            best = Some((len, path));
        }
    }
    let (_, path) = best?;
    let name = path.file_name()?.to_str()?.to_string();
    Some((name, std::fs::read(&path).ok()?))
}

/// The relkey a corpus file is dropped under in `library/ingest/`,
/// preserving its real extension (so `classify_key` sees an Original).
fn ingest_relkey(filename: &str) -> RelKey {
    let ext = std::path::Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("dng");
    rel(&format!("ingest/photo.{ext}"))
}

macro_rules! skip_without_corpus {
    ($name:literal) => {
        match corpus_dir().and_then(|d| smallest_raw(&d)) {
            Some(raw) => raw,
            None => {
                eprintln!(
                    "SKIP {}: no RAW corpus (set RRCLOUD_RAW_CORPUS or drop files in \
                     /tmp/claude-0/raws)",
                    $name
                );
                return;
            }
        }
    };
}

// ===========================================================================
// STATELESS REFUSAL / DURABLE-STATE-MANDATORY
// ===========================================================================

/// The journaling role without a state dir is a typed hard error, returned
/// before any S3 or journal contact — proven by a bogus endpoint the
/// refusal never reaches.
#[test]
fn stateless_refusal_is_typed_before_touching_s3() {
    let cfg = WorkerConfig {
        state_dir: None,
        endpoint: "http://127.0.0.1:1".to_string(),
        bucket: "nonexistent".to_string(),
        region: "garage".to_string(),
        access_key_id: "k".to_string(),
        secret_access_key: "s".to_string(),
    };
    let res = Worker::open(&cfg);
    assert!(
        matches!(res, Err(WorkerError::StatelessRefusal)),
        "a stateless worker must refuse the journaling role with a typed hard error \
         before any S3/journal contact"
    );
}

/// With no state dir the worker refuses to open for journaling, and nothing
/// is written to the journal prefix.
#[tokio::test]
async fn worker_without_state_dir_refuses_and_writes_no_journal() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-nostate");
    let client = g.client();

    let cfg = worker_cfg(g, &bucket, None);
    let res = Worker::open(&cfg);
    assert!(
        matches!(res, Err(WorkerError::StatelessRefusal)),
        "DURABLE-STATE-MANDATORY: no persistent state dir must refuse to journal"
    );

    let journal = eh::keys_under(&client, &bucket, ".rrcloud/v1/journal/").await;
    assert!(
        journal.is_empty(),
        "the refusal must precede any journal write, found: {journal:?}"
    );
}

/// With a persistent state dir the worker journals under one stable device
/// identity whose seq never regresses across two `run_cycle` invocations in
/// separate instances (two SyncDb opens over the same state dir).
#[tokio::test]
async fn durable_state_stable_identity_and_monotonic_seq_across_runs() {
    let (filename, raw) = skip_without_corpus!("durable_state_stable_identity");
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-durable");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));

    let item = ingest_relkey(&filename);
    put_raw(&client, &bucket, &library_key(&item), &raw).await;

    // Instance 1: mints the identity, adopts the foreign original, journals.
    let (dev1, seq1) = {
        let worker = Worker::open(&cfg).expect("open instance 1");
        assert!(
            worker.db().minted_identity(),
            "first open mints the identity"
        );
        let report = worker::run_cycle(&worker, &CycleOptions::default())
            .await
            .expect("cycle 1");
        assert!(
            !report.adopted.is_empty(),
            "the foreign original is adopted"
        );
        let seq = worker.db().last_allocated_seq().expect("seq");
        assert!(seq > 0, "instance 1 journaled under a real seq");
        (worker.device_id().clone(), seq)
    }; // drop releases the redb lock

    // Instance 2: reopens the SAME state dir — same identity, no re-mint,
    // seq never regresses.
    {
        let worker = Worker::open(&cfg).expect("open instance 2");
        assert!(
            !worker.db().minted_identity(),
            "reopen must not re-mint (no phantom device)"
        );
        assert_eq!(
            worker.device_id(),
            &dev1,
            "one stable worker identity across runs"
        );
        worker::run_cycle(&worker, &CycleOptions::default())
            .await
            .expect("cycle 2");
        let seq2 = worker.db().last_allocated_seq().expect("seq");
        assert!(
            seq2 >= seq1,
            "monotonic seq across runs: {seq2} must not regress below {seq1}"
        );
    }
}

// ===========================================================================
// FOREIGN-INGEST E2E (the headline)
// ===========================================================================

/// A real corpus RAW dropped into `library/` with no journal entry
/// (SFTPGo/rclone/camera/desktop) is adopted whole: the original is
/// attested + journaled with a `content_id`, a `.pxy.dng` preview and
/// `_small`/`_medium` thumbs are generated and PUT under `content_id` keys,
/// and journal `put` entries for the original + preview + thumb are
/// published. THEN a distinct "phone" (`EngineConsumer`, its own device id +
/// temp root + the SAME bucket) polls and converges to a cloud placeholder
/// for the original and can seed the `_small` thumb — proving camera →
/// bucket → phone with no bucket notifications.
#[tokio::test]
async fn foreign_ingest_e2e_camera_to_bucket_to_phone() {
    let (filename, raw) = skip_without_corpus!("foreign_ingest_e2e");
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-ingest");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    // External drop: the original lands at library/<path> with NO journal.
    let item = ingest_relkey(&filename);
    put_raw(&client, &bucket, &library_key(&item), &raw).await;

    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("run_cycle");

    // (1) Adoption + generation reported.
    assert_eq!(
        report.adopted,
        vec![item.clone()],
        "exactly the dropped original adopted"
    );
    assert!(
        report.proxies_generated >= 1,
        "a smart preview was generated"
    );
    assert!(report.previews_put >= 1, "the preview object was PUT");
    assert!(
        report.thumbs_put >= 2,
        "both _small and _medium thumbs were PUT"
    );

    // (2) The worker's journal carries the attest + put original/preview/thumb.
    let w_entries = eh::journal_entries_of(&client, &bucket, worker.device_id()).await;
    assert!(
        w_entries.iter().any(|e| e.op == Op::Attest),
        "the adopted original is attested (§3.5 eviction gate / §6)"
    );
    let orig_put = w_entries
        .iter()
        .find(|e| e.op == Op::Put && e.kind == Kind::Original)
        .expect("a put-original entry");
    assert_eq!(
        orig_put.key,
        library_key(&item),
        "original put keyed at its library key"
    );
    let content_id = orig_put
        .content_id
        .clone()
        .expect("the put-original carries a content_id");
    assert!(
        orig_put.blake3.is_some(),
        "put-original carries the blake3 of the GET bytes"
    );
    assert!(
        w_entries
            .iter()
            .any(|e| e.op == Op::Put && e.kind == Kind::Preview),
        "a put-preview entry"
    );
    assert!(
        w_entries
            .iter()
            .any(|e| e.op == Op::Put && e.kind == Kind::Thumb),
        "a put-thumb entry"
    );

    // (3) The objects exist in the bucket under content_id keys; the
    //     original is left in place.
    assert!(
        exists(&client, &bucket, &library_key(&item)).await,
        "original left in place"
    );
    assert!(
        exists(&client, &bucket, &preview_key(&content_id)).await,
        "preview object present"
    );
    for size in [ThumbSize::Small, ThumbSize::Medium] {
        assert!(
            exists(&client, &bucket, &thumb_key(&content_id, size)).await,
            "thumb object present ({size:?})"
        );
    }

    // (4) The phone converges: its own device id, temp root, same bucket.
    let phone_client = g.client();
    let (_pdbdir, _ppath, phone_db) = open_db(&dev(DEV_A));
    let phone_root = tempfile::tempdir().expect("phone root");
    let phone_s3 = CountingS3::new(g.client());
    let phone_cfg = th::test_cfg(&bucket, phone_root.path());
    let mut phone_events = eh::RecordedEvents::default();
    eh::poll_apply(&phone_db, &phone_s3, &phone_cfg, &mut phone_events).await;

    // The phone learned the original as a cloud placeholder (no local bytes),
    // carrying the worker's content_id / blake3 / dims — without downloading
    // the full original.
    let phone_rec = phone_db
        .get_item(&item)
        .expect("get_item")
        .expect("phone learned the original");
    assert_eq!(
        phone_rec.content_id.as_ref(),
        Some(&content_id),
        "phone converged on the worker's content_id"
    );
    assert_eq!(
        phone_rec.blake3, orig_put.blake3,
        "phone learned the original's blake3"
    );
    assert!(
        matches!(phone_rec.state, ItemState::PendingDown | ItemState::Stub),
        "phone holds a cloud placeholder, not a downloaded original (state {:?})",
        phone_rec.state
    );
    let orig_path = item_local_path(phone_root.path(), &item);
    assert!(
        !orig_path.exists(),
        "the full original was NOT downloaded onto the phone"
    );

    // Materialize the 0-byte stub (the phone's §3.5 placeholder policy) and
    // confirm it reads as a cloud placeholder.
    th::write_file(&orig_path, b"");
    let mut stub = phone_rec.clone();
    stub.state = ItemState::Stub;
    phone_db
        .replay_put_item(&item, &stub)
        .expect("materialize stub");
    assert_eq!(
        std::fs::metadata(&orig_path).expect("stub").len(),
        0,
        "the stub is a 0-byte placeholder"
    );
    assert_eq!(
        phone_db.get_item(&item).unwrap().unwrap().state,
        ItemState::Stub,
        "is_cloud_placeholder: the original is a stub on the phone"
    );

    // The phone can seed the thumb: fetch the _small thumb keyed by the
    // learned content_id and confirm it is a JPEG.
    let small = th::get_bytes(
        &phone_client,
        &bucket,
        &thumb_key(&content_id, ThumbSize::Small),
    )
    .await;
    assert!(
        small.len() > 2 && small[0] == 0xFF && small[1] == 0xD8,
        "the seeded _small thumb is a JPEG the phone can fetch"
    );
}

// ===========================================================================
// IDEMPOTENCE
// ===========================================================================

/// A second cycle with nothing new adopts nothing, makes no duplicate
/// proxies, and publishes no new journal entries — a near-noop.
#[tokio::test]
async fn second_cycle_is_an_idempotent_near_noop() {
    let (filename, raw) = skip_without_corpus!("second_cycle_idempotent");
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-idem");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let item = ingest_relkey(&filename);
    put_raw(&client, &bucket, &library_key(&item), &raw).await;

    let first = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("cycle 1");
    assert!(
        !first.adopted.is_empty(),
        "cycle 1 adopts the dropped original"
    );
    let n1 = eh::journal_entries_of(&client, &bucket, worker.device_id())
        .await
        .len();

    let second = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("cycle 2");
    assert!(second.adopted.is_empty(), "cycle 2 adopts nothing new");
    assert_eq!(second.proxies_generated, 0, "no duplicate proxy generation");
    assert_eq!(second.previews_put, 0, "no duplicate preview PUT");
    assert_eq!(second.thumbs_put, 0, "no duplicate thumb PUT");
    assert_eq!(
        second.journal_entries_published, 0,
        "cycle 2 publishes no new journal entries"
    );

    let n2 = eh::journal_entries_of(&client, &bucket, worker.device_id())
        .await
        .len();
    assert_eq!(
        n1, n2,
        "no new journal entries landed on the idempotent re-run"
    );
}

// ===========================================================================
// GC / COMPACTION through the worker
// ===========================================================================

/// A tombstone past the 30-day grace (hence past the 14-day cap) is
/// destroyed through the worker: its data keys + the tombstone object are
/// deleted and the deletion is folded into the worker's retained deleted
/// set (so bootstrappers still learn it, §2.3/A3).
#[tokio::test]
async fn worker_cycle_gc_destroys_tombstone_past_grace_and_folds_deleted_set() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-gc");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let now = gc_now();

    let image = rel("gc/old.NEF");
    let content = ContentId::from_bytes(b"gc-old-image-bytes");
    let del_vv = vv(&[(worker.device_id(), 5)]);
    let server_ts = now - 31 * DAY; // past grace (and the cap)

    put_raw(&client, &bucket, &library_key(&image), b"orig").await;
    put_raw(&client, &bucket, &sidecar_key(&image), b"{}").await;
    put_raw(&client, &bucket, &preview_key(&content), b"preview").await;
    put_raw(
        &client,
        &bucket,
        &thumb_key(&content, ThumbSize::Small),
        b"thumb",
    )
    .await;
    let tomb = Tombstone {
        relkey: image.clone(),
        vv: del_vv.clone(),
        device: worker.device_id().clone(),
        server_ts,
        kinds: vec![Kind::Original, Kind::Sidecar],
    };
    put_raw(
        &client,
        &bucket,
        &tombstone_key(&image),
        &serde_json::to_vec(&tomb).unwrap(),
    )
    .await;

    // The worker's local view: a soft-deleted item + its deleted-set row.
    worker
        .db()
        .replay_put_item(&image, &deleted_original_record(&content, del_vv.clone()))
        .expect("deleted item");
    worker
        .db()
        .record_deleted(
            &image,
            &DeletedRecord {
                vv: del_vv,
                server_ts,
            },
        )
        .expect("deleted row");

    let opts = CycleOptions {
        clock: Some(ServerClock::pinned(now)),
        ..Default::default()
    };
    let report = worker::run_cycle(&worker, &opts).await.expect("cycle");

    assert!(
        report.gc.destroyed.iter().any(|d| d.relkey == image),
        "the tombstone was GC'd through the worker"
    );
    assert!(
        !exists(&client, &bucket, &library_key(&image)).await,
        "original destroyed"
    );
    assert!(
        !exists(&client, &bucket, &sidecar_key(&image)).await,
        "sidecar destroyed"
    );
    assert!(
        !exists(&client, &bucket, &preview_key(&content)).await,
        "preview destroyed"
    );
    assert!(
        !exists(&client, &bucket, &thumb_key(&content, ThumbSize::Small)).await,
        "thumb destroyed"
    );
    assert!(
        !exists(&client, &bucket, &tombstone_key(&image)).await,
        "tombstone object destroyed"
    );

    let manifest = get_manifest(&client, &bucket, worker.device_id())
        .await
        .expect("worker manifest");
    assert!(
        manifest.deleted.iter().any(|d| d.del == image),
        "the deletion is retained in the worker's deleted set for bootstrappers"
    );
}

/// Covered, aged own segments are compacted away through the worker: the
/// first cycle advances manifest coverage (nothing deleted — reconfirm
/// window open), the second cycle 25 h later deletes them (manifest aged
/// past 24 h, segments past the 14-day cap).
#[tokio::test]
async fn worker_cycle_compacts_covered_aged_own_segments() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-compact");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    // Three own segments, stamped old enough for the 14-day cap.
    let segs = publish_own_segments(worker.db(), &client, &bucket, 3, NOW - 20 * DAY).await;
    assert_eq!(segs.len(), 3, "three own segments published");
    let seg_keys: Vec<String> = segs
        .iter()
        .map(|s| journal_segment_key(worker.device_id(), *s))
        .collect();

    // Cycle 1 at NOW: builds/advances coverage; deletes nothing (age 0).
    let pass1 = worker::run_cycle(
        &worker,
        &CycleOptions {
            clock: Some(ServerClock::pinned(NOW)),
            ..Default::default()
        },
    )
    .await
    .expect("cycle 1");
    assert!(
        pass1.compaction.deleted_seqs.is_empty(),
        "reconfirm window still open on the first pass"
    );
    for key in &seg_keys {
        assert!(
            exists(&client, &bucket, key).await,
            "segment still present after pass 1"
        );
    }

    // Cycle 2 at NOW + 25 h: manifest aged past reconfirm, cap holds → delete.
    let pass2 = worker::run_cycle(
        &worker,
        &CycleOptions {
            clock: Some(ServerClock::pinned(NOW + 25 * 3600)),
            ..Default::default()
        },
    )
    .await
    .expect("cycle 2");
    assert!(
        !pass2.compaction.deleted_seqs.is_empty(),
        "covered, aged own segments are compacted on the second pass"
    );
    for key in &seg_keys {
        assert!(
            !exists(&client, &bucket, key).await,
            "segment object compacted away"
        );
    }
}

// ===========================================================================
// §2.3 MANIFEST MERGE (review blocker: re-adopts / resurrects compacted peers)
// ===========================================================================

/// A live-original item record a peer holds and advertises in its manifest.
fn peer_original_record(dev_: &DeviceId, raw: &[u8]) -> ItemRecord {
    ItemRecord {
        kind: Kind::Original,
        state: ItemState::Synced,
        size: raw.len() as u64,
        mtime_unix_ns: 0,
        blake3: Some(Blake3Hex::from_bytes(raw)),
        sem_hash: None,
        vv: vv(&[(dev_, 1)]),
        content_id: Some(ContentId::from_bytes(raw)),
        w: Some(640),
        h: Some(480),
        pinned: false,
        last_access_unix: 0,
        verified_remote: true,
        attested: true,
        base_unknown: false,
        rating: None,
        color_label: None,
        device: Some(dev_.clone()),
        head_ts: Some(NOW),
        admitted_vv: None,
        admitted_ts: None,
        deleted: false,
    }
}

/// §2.3: an original advertised **only** in a peer's manifest — its journal
/// segment was §2.10-compacted, so a fresh worker's poll hits a bootstrap
/// gap on that peer — must NOT be re-adopted. `run_cycle` must route the gap
/// to a manifest merge, learn the peer's version, and skip adoption (no
/// spurious `{worker:1}` version concurrent with the peer's, no duplicate
/// proxy). Corpus-gated so adoption (the pre-fix behavior) would otherwise
/// succeed on a real RAW — making the "not re-adopted" assertion the clean
/// regression signal.
#[tokio::test]
async fn gap_routes_to_manifest_merge_so_a_compacted_peer_original_is_not_readopted() {
    let (filename, raw) = skip_without_corpus!("gap_routes_to_manifest_merge");
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-merge");
    let client = g.client();

    let item = ingest_relkey(&filename);
    // The original bytes sit in the bucket (no journal entry of our own).
    put_raw(&client, &bucket, &library_key(&item), &raw).await;

    // Peer D holds the original as a live record, journals it as seq 1 and a
    // filler as seq 2, publishes a manifest advertising it, then its seq-1
    // segment is COMPACTED (deleted) — leaving the manifest as the only
    // carrier of the original and a bootstrap gap at seq 2.
    let d = dev(DEV_B);
    let (_ddir, _dpath, d_db) = open_db(&d);
    let cid = ContentId::from_bytes(&raw);
    let b3 = Blake3Hex::from_bytes(&raw);
    d_db.replay_put_item(&item, &peer_original_record(&d, &raw))
        .expect("peer record");

    let mut orig_put = journal_entry(&d, Op::Put, Kind::Original, library_key(&item));
    orig_put.vv = vv(&[(&d, 1)]);
    orig_put.content_id = Some(cid.clone());
    orig_put.blake3 = Some(b3.clone());
    orig_put.size = Some(raw.len() as u64);
    orig_put.w = Some(640);
    orig_put.h = Some(480);
    enqueue_entry(&d_db, &orig_put).expect("enqueue orig");
    publish_pending(&d_db, &client, &bucket)
        .await
        .expect("publish seg1");
    let filler = journal_entry(
        &d,
        Op::Put,
        Kind::Sidecar,
        sidecar_key(&rel("ingest/filler.NEF")),
    );
    enqueue_entry(&d_db, &filler).expect("enqueue filler");
    publish_pending(&d_db, &client, &bucket)
        .await
        .expect("publish seg2");

    let manifest = build_manifest(&d_db, NOW).expect("build manifest");
    assert!(
        manifest.rows.iter().any(|r| r.key == item),
        "peer manifest advertises the original as a live row"
    );
    put_manifest(&client, &bucket, &d, &manifest)
        .await
        .expect("put manifest");

    // §2.10 compaction removes the seq-1 segment (the original's journal).
    client
        .delete_object(&bucket, &journal_segment_key(&d, 1))
        .await
        .expect("compact seg1");

    // The worker runs a cycle.
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let report = worker::run_cycle(
        &worker,
        &CycleOptions {
            clock: Some(ServerClock::pinned(NOW)),
            ..Default::default()
        },
    )
    .await
    .expect("cycle");

    assert!(
        !report.adopted.contains(&item),
        "a manifest-only peer original must NOT be re-adopted (adopted={:?})",
        report.adopted
    );
    let w_entries = eh::journal_entries_of(&client, &bucket, worker.device_id()).await;
    assert!(
        !w_entries
            .iter()
            .any(|e| e.op == Op::Put && e.kind == Kind::Original && e.key == library_key(&item)),
        "no spurious worker put-original for a manifest-advertised peer original"
    );
    let learned = worker
        .db()
        .get_item(&item)
        .expect("get_item")
        .expect("the worker learned the peer's original via the §2.3 manifest merge");
    assert_eq!(
        learned.content_id.as_ref(),
        Some(&cid),
        "the worker converged on the peer's content_id, not a re-adopted duplicate"
    );
}

// ===========================================================================
// §2.7/§6 WHOLE-ITEM BACKSTOP (review blocker: reconcile_wholeness uncalled)
// ===========================================================================

/// §2.7/§6: the GC worker must run `engine::reconcile_wholeness` as its
/// unconditional whole-item backstop. In a worker-only homelab (phones
/// offline) a delete-vs-edit race can leave the worker holding a tombstoned
/// original beside a LIVE sidecar with no peer resurrection published; the
/// author-only inline lanes never fire for the worker. `run_cycle` must
/// re-advertise the original so §2.10 GC can never destroy a RAW a live
/// sidecar still references.
#[tokio::test]
async fn run_cycle_reconciles_wholeness_resurrecting_a_live_sidecars_tombstoned_original() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-whole");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let image = rel("race/IMG_0007.NEF");
    let sidecar_rel = sidecar_item_relkey(&image).expect("sidecar item");
    let raw = b"the-raw-original-bytes-still-in-grace";
    let cid = ContentId::from_bytes(raw);
    let b3 = Blake3Hex::from_bytes(raw);
    // Bytes still in the bucket (grace window).
    put_raw(&client, &bucket, &library_key(&image), raw).await;

    // Worker's converged local view: original TOMBSTONED, base sidecar LIVE
    // — the forbidden half-deleted shape. The worker HOLDS the original
    // (blake3), so reconcile_wholeness can re-advertise it.
    let del_vv = vv(&[(worker.device_id(), 3)]);
    let mut orig = deleted_original_record(&cid, del_vv.clone());
    orig.blake3 = Some(b3.clone());
    worker
        .db()
        .replay_put_item(&image, &orig)
        .expect("tombstoned original");
    worker
        .db()
        .record_deleted(
            &image,
            &DeletedRecord {
                vv: del_vv.clone(),
                server_ts: NOW - DAY,
            },
        )
        .expect("deleted row");
    let sidecar = ItemRecord {
        kind: Kind::Sidecar,
        state: ItemState::Synced,
        size: 128,
        mtime_unix_ns: 0,
        blake3: Some(Blake3Hex::from_bytes(b"sidecar-edits")),
        sem_hash: None,
        vv: vv(&[(worker.device_id(), 2)]),
        content_id: None,
        w: None,
        h: None,
        pinned: false,
        last_access_unix: 0,
        verified_remote: true,
        attested: false,
        base_unknown: false,
        rating: Some(4),
        color_label: Some("green".to_string()),
        device: Some(worker.device_id().clone()),
        head_ts: Some(NOW - DAY),
        admitted_vv: None,
        admitted_ts: None,
        deleted: false,
    };
    worker
        .db()
        .replay_put_item(&sidecar_rel, &sidecar)
        .expect("live sidecar");

    let report = worker::run_cycle(
        &worker,
        &CycleOptions {
            clock: Some(ServerClock::pinned(NOW)),
            ..Default::default()
        },
    )
    .await
    .expect("cycle");

    assert!(
        report.resurrected.contains(&image),
        "run_cycle re-advertised the tombstoned original (resurrected={:?})",
        report.resurrected
    );
    assert!(
        !worker
            .db()
            .get_item(&image)
            .expect("get")
            .expect("rec")
            .deleted,
        "the original is live again after the cycle — no orphan for §2.10 GC"
    );
    assert_eq!(
        worker.db().get_deleted(&image).expect("row"),
        None,
        "the original's deleted-set row is superseded by the resurrection"
    );
    let w_entries = eh::journal_entries_of(&client, &bucket, worker.device_id()).await;
    assert!(
        w_entries
            .iter()
            .any(|e| e.op == Op::Put && e.kind == Kind::Original && e.key == library_key(&image)),
        "the resurrection put is published under the worker's prefix so phones learn the whole item"
    );
    assert!(
        exists(&client, &bucket, &library_key(&image)).await,
        "the held RAW is still in the bucket (destruction is §2.10 GC's)"
    );
}

// ===========================================================================
// PER-ITEM ISOLATION (review major: one poison original aborts the cycle)
// ===========================================================================

/// §6 forward progress: a non-RAW/undecodable foreign original (a valid §1.2
/// original the proxy pipeline cannot represent) must NOT abort the cycle. A
/// bogus non-RAW object dropped beside a real RAW: the RAW is adopted with a
/// proxy + thumbs, the non-RAW is adopted WITHOUT a proxy (its decode failure
/// isolated), the cycle completes (so hygiene + §2.10 GC run), and a second
/// cycle re-attempts neither (no re-poison).
#[tokio::test]
async fn one_undecodable_foreign_original_does_not_abort_the_cycle() {
    let (filename, raw) = skip_without_corpus!("per_item_isolation");
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-isolate");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    // A real RAW (decodable → proxy) and a non-RAW original (undecodable by
    // proxy.rs), both dropped externally under library/. The uppercase-ext
    // non-RAW sorts BEFORE the RAW, so a non-isolated cycle hits it first and
    // aborts before adopting the RAW.
    let raw_item = ingest_relkey(&filename);
    put_raw(&client, &bucket, &library_key(&raw_item), &raw).await;
    let poison = rel("ingest/photo.JPG");
    put_raw(
        &client,
        &bucket,
        &library_key(&poison),
        b"not a decodable raw or jpeg body - proxy.rs will fail to decode this",
    )
    .await;

    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("a poison item must not abort the cycle");

    assert!(
        report.adopted.contains(&raw_item),
        "the decodable RAW is adopted (adopted={:?})",
        report.adopted
    );
    assert!(
        report.proxies_generated >= 1,
        "a proxy was generated for the RAW"
    );
    assert!(
        report.adopted_without_proxy.contains(&poison),
        "the undecodable original is adopted WITHOUT a proxy, not crashed on \
         (adopted_without_proxy={:?})",
        report.adopted_without_proxy
    );
    assert!(
        worker.db().get_item(&raw_item).unwrap().is_some()
            && worker.db().get_item(&poison).unwrap().is_some(),
        "both originals are journal-known after the cycle"
    );

    // Forward progress: the second cycle re-adopts nothing and re-attempts
    // the poison item not at all (it is journal-known now).
    let second = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("second cycle");
    assert!(second.adopted.is_empty(), "nothing re-adopted on cycle 2");
    assert!(
        second.adopted_without_proxy.is_empty(),
        "the poison item is not re-attempted on cycle 2"
    );
}

// ===========================================================================
// PER-ITEM ISOLATION #2 — oversized/over-cap drop (review major: the GET is
// not per-item isolated, so a poison object permanently wedges the cycle)
// ===========================================================================

/// §6 forward progress: a foreign original past the adoption buffer cap (an
/// oversized/corrupt drop whose GET returns `BodyCapExceeded` every cycle)
/// must be SKIPPED, not abort the cycle — otherwise it permanently wedges
/// adoption of every other original, the resurrection backstop, hygiene, and
/// §2.10 GC. A tiny `max_adopt_original_bytes` pins the condition
/// deterministically (no 2 GiB object needed). The over-cap object sorts
/// FIRST, so a non-isolated GET aborts before the valid object is reached.
#[tokio::test]
async fn an_over_cap_foreign_original_is_skipped_without_wedging_the_cycle() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-overcap");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    // Over-cap poison (sorts first) + a small valid original (under cap).
    let poison = rel("ingest/aaa.JPG");
    put_raw(
        &client,
        &bucket,
        &library_key(&poison),
        &vec![0u8; 4096], // > the 16-byte cap below → BodyCapExceeded on GET
    )
    .await;
    let valid = rel("ingest/zzz.JPG");
    put_raw(&client, &bucket, &library_key(&valid), b"tiny").await; // 4 bytes < cap

    let opts = CycleOptions {
        max_adopt_original_bytes: Some(16),
        ..Default::default()
    };
    let report = worker::run_cycle(&worker, &opts)
        .await
        .expect("an over-cap poison object must NOT abort the cycle");

    assert!(
        report.adopted.contains(&valid),
        "the valid original after the poison is still adopted (forward progress) \
         (adopted={:?})",
        report.adopted
    );
    assert!(
        !report.adopted.contains(&poison),
        "the over-cap poison object is skipped, not adopted (adopted={:?})",
        report.adopted
    );
    assert!(
        worker.db().get_item(&poison).unwrap().is_none(),
        "the poison object is never recorded (so it is retried, never wedges)"
    );
    assert!(
        worker.db().get_item(&valid).unwrap().is_some(),
        "the valid original is journal-known after the cycle"
    );

    // A second cycle still makes forward progress: the poison is re-skipped,
    // the valid one is not re-adopted.
    let second = worker::run_cycle(&worker, &opts)
        .await
        .expect("second cycle");
    assert!(
        second.adopted.is_empty(),
        "cycle 2 adopts nothing new (poison re-skipped, valid already known)"
    );
}

// ===========================================================================
// ADOPTED MTIME (review major: ISO-8601 LastModified parsed as RFC-1123 →
// every adopted original is epoch-0)
// ===========================================================================

/// §2.2/§3.5: an adopted foreign original carries the object's REAL server
/// mtime (from the `ListObjectsV2` ISO-8601 `LastModified`), not epoch-0, so
/// phones materialize the stub at the real time, not 1970. Corpus-independent
/// (a non-RAW original still carries the listing mtime; the proxy is skipped).
#[tokio::test]
async fn adopted_original_carries_real_mtime_not_epoch_0() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-mtime");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let item = rel("ingest/when.JPG");
    put_raw(&client, &bucket, &library_key(&item), b"not-a-real-raw").await;

    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("cycle");
    assert!(report.adopted.contains(&item), "the original is adopted");

    let rec = worker
        .db()
        .get_item(&item)
        .expect("get_item")
        .expect("adopted record");
    assert!(
        rec.mtime_unix_ns > 0,
        "the adopted original carries the real server mtime, not epoch-0 \
         (mtime_unix_ns={})",
        rec.mtime_unix_ns
    );

    let w_entries = eh::journal_entries_of(&client, &bucket, worker.device_id()).await;
    let orig_put = w_entries
        .iter()
        .find(|e| e.op == Op::Put && e.kind == Kind::Original && e.key == library_key(&item))
        .expect("a put-original entry");
    assert!(
        orig_put.mtime.is_some_and(|m| m > 0),
        "the put-original journal entry carries a real mtime, not None/0 (mtime={:?})",
        orig_put.mtime
    );
}

// ===========================================================================
// ATOMIC ADOPTION (review blocker: stage-before-record → a mid-adopt crash
// double-publishes on the next cycle)
// ===========================================================================

/// §6 "idempotent and crash-safe": adoption stages its journal entries and
/// records the item in ONE transaction, so a crash (SIGKILL/OOM/eviction)
/// after staging but before recording leaves NEITHER — a re-run re-adopts the
/// original exactly once, never double-publishing a leftover plus a fresh
/// copy. The fault is injected via a per-call `CycleOptions.fault` (no
/// process-global env var — cannot race sibling tests). Corpus-independent.
#[tokio::test]
async fn adoption_is_atomic_across_a_mid_adopt_crash() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-atomic");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let item = rel("ingest/crash.JPG");
    put_raw(&client, &bucket, &library_key(&item), b"foreign-original").await;

    // Cycle 1: crash AFTER staging the adoption entries, BEFORE recording.
    let crashed = worker::run_cycle(
        &worker,
        &CycleOptions {
            fault: Some("after_stage_before_record"),
            ..Default::default()
        },
    )
    .await;
    assert!(
        matches!(crashed, Err(WorkerError::InjectedFault(_))),
        "the injected mid-adopt fault surfaces as a typed error, got {crashed:?}"
    );
    assert!(
        worker.db().get_item(&item).unwrap().is_none(),
        "the atomic stage+record left NO item record after the mid-adopt crash"
    );
    assert!(
        eh::journal_entries_of(&client, &bucket, worker.device_id())
            .await
            .is_empty(),
        "nothing was published under the worker prefix after the crash \
         (the aborted transaction staged nothing)"
    );

    // Cycle 2 (clean): the original is adopted EXACTLY ONCE — no leftover
    // staged copy double-published alongside a fresh one.
    let ok = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("clean re-run");
    assert_eq!(
        ok.adopted,
        vec![item.clone()],
        "the original is adopted on the clean re-run"
    );
    let orig_puts = eh::journal_entries_of(&client, &bucket, worker.device_id())
        .await
        .into_iter()
        .filter(|e| e.op == Op::Put && e.kind == Kind::Original && e.key == library_key(&item))
        .count();
    assert_eq!(
        orig_puts, 1,
        "the original is published EXACTLY ONCE across the crash + re-run \
         (no duplicate put-original from a stage-before-record leftover)"
    );
}

// ===========================================================================
// STATELESS READ-ONLY REPORTING (review minor: field counted all originals;
// the mode must count only genuinely-foreign ones, and must be journal-silent)
// ===========================================================================

/// `Worker::open_readonly` + `run_cycle` reports only — it counts the
/// `library/` originals with NO journal-known state (the genuinely foreign
/// drops) and writes nothing to the journal prefix. A foreign drop beside a
/// peer-advertised original must count the foreign one only.
#[tokio::test]
async fn readonly_reporting_counts_only_foreign_and_journals_nothing() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-report");
    let client = g.client();

    // A peer advertises one original (journal-known); a second original is a
    // genuinely foreign drop (no journal state anywhere).
    let known = rel("ingest/known.JPG");
    let foreign = rel("ingest/foreign.JPG");
    let kraw = b"peer-known-original";
    put_raw(&client, &bucket, &library_key(&known), kraw).await;
    put_raw(&client, &bucket, &library_key(&foreign), b"foreign-drop").await;

    let d = dev(DEV_B);
    let (_ddir, _dpath, d_db) = open_db(&d);
    let mut put = journal_entry(&d, Op::Put, Kind::Original, library_key(&known));
    put.vv = vv(&[(&d, 1)]);
    put.content_id = Some(ContentId::from_bytes(kraw));
    put.blake3 = Some(Blake3Hex::from_bytes(kraw));
    put.size = Some(kraw.len() as u64);
    enqueue_entry(&d_db, &put).expect("enqueue known");
    publish_pending(&d_db, &client, &bucket)
        .await
        .expect("publish known");

    // Stateless: no state dir. open_readonly must still report.
    let cfg = worker_cfg(g, &bucket, None);
    let worker = Worker::open_readonly(&cfg).expect("open_readonly");
    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("readonly cycle");

    assert_eq!(
        report.foreign_originals_seen, 1,
        "exactly the one genuinely-foreign original is counted (the peer-known \
         original is excluded), got {}",
        report.foreign_originals_seen
    );
    assert!(
        report.adopted.is_empty() && report.journal_entries_published == 0,
        "the read-only reporting mode adopts nothing and publishes nothing"
    );
    let w_journal = eh::journal_entries_of(&client, &bucket, worker.device_id()).await;
    assert!(
        w_journal.is_empty(),
        "the ephemeral reporting identity writes no journal, found: {w_journal:?}"
    );
}

/// `Worker::open_readonly` mints a throwaway redb state dir under the system
/// temp dir for its ephemeral reporting identity. Dropping the worker must
/// REMOVE that directory — otherwise a recurring `--report` cron leaks a redb
/// dir per invocation into `/tmp` without bound (P4 review round 2). The
/// journaling `Worker::open` path, whose state dir is operator-owned and
/// persistent, must NOT be touched by the same cleanup.
#[tokio::test]
async fn open_readonly_cleans_up_its_ephemeral_state_dir_on_drop() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-ro-cleanup");

    // The ephemeral dir lives beside the redb file the worker opened.
    let cfg = worker_cfg(g, &bucket, None);
    let dir = {
        let worker = Worker::open_readonly(&cfg).expect("open_readonly");
        let dir = worker
            .db()
            .path()
            .parent()
            .expect("ephemeral redb has a parent dir")
            .to_path_buf();
        assert!(
            dir.exists(),
            "the ephemeral reporting dir exists while the worker is live: {}",
            dir.display()
        );
        assert!(
            dir.starts_with(std::env::temp_dir()),
            "the ephemeral reporting dir lives under the system temp dir, got {}",
            dir.display()
        );
        dir
    }; // worker dropped here

    assert!(
        !dir.exists(),
        "dropping the read-only worker must remove its ephemeral state dir \
         (no /tmp leak on a recurring --report), still present: {}",
        dir.display()
    );
}

/// A persistent (journaling) worker's operator-owned state dir must SURVIVE
/// the worker being dropped — the ephemeral cleanup is scoped to the
/// read-only path only and must never delete real state.
#[tokio::test]
async fn open_journaling_does_not_delete_its_persistent_state_dir_on_drop() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-persist-nodrop");
    let state = tempfile::tempdir().expect("state dir");
    let dir = state.path().to_path_buf();
    let cfg = worker_cfg(g, &bucket, Some(dir.clone()));
    {
        let worker = Worker::open(&cfg).expect("open journaling worker");
        assert_eq!(worker.db().path().parent().unwrap(), dir);
    } // worker dropped here
    assert!(
        dir.exists(),
        "the persistent journaling state dir must survive drop: {}",
        dir.display()
    );
}

// A `CompactConfig` field is referenced so the import is load-bearing even
// while every §2.10 default is exercised through `CycleOptions::default`.
const _: fn() -> CompactConfig = CompactConfig::default;

// ---------------------------------------------------------------------------
// §4.3 PREVIEW BACKFILL for journal-known originals (second worker duty)
// ---------------------------------------------------------------------------

/// §4.3 names two worker generation duties: foreign ingests AND "clients
/// that skipped generation". A phone that uploads an original and journals
/// the put (content_id present) but never publishes preview/thumb objects —
/// today's app behavior — must get its smart preview backfilled by the
/// worker: `.pxy.dng` + `_small`/`_medium` thumbs PUT under `content_id`
/// keys and journaled as put entries, WITHOUT re-adopting the original (no
/// new original version, no spurious conflict with the phone's head). A
/// second cycle backfills nothing again (the preview listing now contains
/// the content id).
#[tokio::test]
async fn backfills_previews_for_journal_known_originals_without_them() {
    let (filename, raw) = skip_without_corpus!("preview_backfill");
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-backfill");
    let client = g.client();

    // "Phone" P: uploads the original and journals the put with a
    // content_id but no w/h and no preview/thumb entries — exactly the
    // segment shape the real app publishes today.
    let item = ingest_relkey(&filename);
    put_raw(&client, &bucket, &library_key(&item), &raw).await;
    let p = dev(DEV_A);
    let (_pdir, _ppath, p_db) = open_db(&p);
    let cid = ContentId::from_bytes(&raw);
    p_db.replay_put_item(&item, &peer_original_record(&p, &raw))
        .expect("phone record");
    let mut orig_put = journal_entry(&p, Op::Put, Kind::Original, library_key(&item));
    orig_put.vv = vv(&[(&p, 1)]);
    orig_put.content_id = Some(cid.clone());
    orig_put.blake3 = Some(Blake3Hex::from_bytes(&raw));
    orig_put.size = Some(raw.len() as u64);
    enqueue_entry(&p_db, &orig_put).expect("enqueue orig");
    publish_pending(&p_db, &client, &bucket)
        .await
        .expect("publish phone segment");

    // The worker runs a cycle.
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let report = worker::run_cycle(&worker, &CycleOptions::default())
        .await
        .expect("cycle 1");

    // Not adopted (journal-known), but backfilled.
    assert!(
        report.adopted.is_empty(),
        "a journal-known original must not be re-adopted (adopted={:?})",
        report.adopted
    );
    assert_eq!(
        report.previews_backfilled,
        vec![item.clone()],
        "exactly the phone's original is preview-backfilled"
    );
    assert!(report.proxies_generated >= 1, "a proxy was generated");
    assert!(report.previews_put >= 1, "the preview object was PUT");
    assert!(report.thumbs_put >= 2, "both thumbs were PUT");
    assert!(
        exists(&client, &bucket, &preview_key(&cid)).await,
        "preview object exists under the content_id key"
    );
    assert!(
        exists(&client, &bucket, &thumb_key(&cid, ThumbSize::Small)).await,
        "_small thumb exists"
    );
    assert!(
        exists(&client, &bucket, &thumb_key(&cid, ThumbSize::Medium)).await,
        "_medium thumb exists"
    );

    // The worker journaled the preview + thumb puts (so peers/manifests/GC
    // learn them) — and did NOT publish any new original version.
    let w_entries = eh::journal_entries_of(&client, &bucket, worker.device_id()).await;
    assert!(
        w_entries
            .iter()
            .any(|e| e.op == Op::Put && e.kind == Kind::Preview),
        "a put-preview entry was published"
    );
    assert!(
        w_entries
            .iter()
            .any(|e| e.op == Op::Put && e.kind == Kind::Thumb),
        "a put-thumb entry was published"
    );
    assert!(
        !w_entries
            .iter()
            .any(|e| e.op == Op::Put && e.kind == Kind::Original),
        "no re-advertised original version (the phone's head stays sole)"
    );

    // Idempotence: a second worker instance over the same bucket backfills
    // nothing new.
    let state2 = tempfile::tempdir().expect("state dir 2");
    let cfg2 = worker_cfg(g, &bucket, Some(state2.path().to_path_buf()));
    let worker2 = Worker::open(&cfg2).expect("open worker 2");
    let second = worker::run_cycle(&worker2, &CycleOptions::default())
        .await
        .expect("cycle 2");
    assert!(
        second.previews_backfilled.is_empty(),
        "cycle 2 backfills nothing (preview already present)"
    );
    assert_eq!(second.previews_put, 0, "no duplicate preview PUT");
}

// ---------------------------------------------------------------------------
// §6 DERIVATION LEDGER + BUDGET (no download per cycle for what cannot be
// previewed; bounded cycles that publish as they go)
// ---------------------------------------------------------------------------

/// A "phone" journals originals with a `content_id` and no preview — the
/// shape the backfill lane picks up — uploading the bytes of those marked.
async fn journal_phone_originals(
    client: &S3Client,
    bucket: &str,
    items: &[(&RelKey, &[u8], bool)],
) {
    let p = dev(DEV_A);
    let (_pdir, _ppath, p_db) = open_db(&p);
    for (item, body, upload) in items {
        if *upload {
            put_raw(client, bucket, &library_key(item), body).await;
        }
        p_db.replay_put_item(item, &peer_original_record(&p, body))
            .expect("phone record");
        let mut orig_put = journal_entry(&p, Op::Put, Kind::Original, library_key(item));
        orig_put.vv = vv(&[(&p, 1)]);
        orig_put.content_id = Some(ContentId::from_bytes(body));
        orig_put.blake3 = Some(Blake3Hex::from_bytes(body));
        orig_put.size = Some(body.len() as u64);
        enqueue_entry(&p_db, &orig_put).expect("enqueue orig");
    }
    publish_pending(&p_db, client, bucket)
        .await
        .expect("publish phone segment");
}

async fn journal_phone_original(
    client: &S3Client,
    bucket: &str,
    item: &RelKey,
    body: &[u8],
    upload: bool,
) {
    journal_phone_originals(client, bucket, &[(item, body, upload)]).await;
}

fn pinned(now: i64) -> CycleOptions {
    CycleOptions {
        clock: Some(ServerClock::pinned(now)),
        ..CycleOptions::default()
    }
}

/// A journal-known original the generator cannot preview (a camera JPEG, a
/// corrupt file) used to be downloaded and re-failed EVERY cycle, forever —
/// thousands of them made each cycle hours long. The derivation ledger
/// records the verdict once; later cycles skip it without a fetch, until
/// `PROXY_GENERATOR_EPOCH` changes, when it gets exactly one fresh attempt.
#[tokio::test]
async fn an_unpreviewable_original_is_fetched_once_per_generator_epoch() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-ledger-unsup");
    let client = g.client();
    let item = rel("Camera Import/fp/SDIM0001.JPG");
    let body = b"camera jpeg the RAW proxy generator has no decoder for".repeat(16);
    journal_phone_original(&client, &bucket, &item, &body, true).await;
    let cid = DerivationKey::Content(ContentId::from_bytes(&body));

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let first = worker::run_cycle(&worker, &pinned(NOW))
        .await
        .expect("cycle 1");
    assert_eq!(first.previews_unsupported, vec![item.clone()]);
    assert!(first.previews_backfilled.is_empty());
    let row = worker
        .db()
        .get_derivation_outcome(&cid)
        .unwrap()
        .expect("verdict recorded");
    assert_eq!(row.failure, DerivationFailure::Unsupported);
    assert_eq!(row.epoch, PROXY_GENERATOR_EPOCH);

    // Same generator: skipped without a fetch, every later cycle.
    for n in 2..=3 {
        let again = worker::run_cycle(&worker, &pinned(NOW + n * DAY))
            .await
            .expect("later cycle");
        assert!(
            again.previews_unsupported.is_empty(),
            "cycle {n} re-attempted it"
        );
        assert_eq!(again.previews_deferred, 1, "cycle {n} defers it");
        assert_eq!(again.proxies_generated, 0);
    }

    // A verdict from an older generator does not hold: one fresh attempt,
    // re-recorded under the current epoch.
    let mut stale = row.clone();
    stale.epoch = PROXY_GENERATOR_EPOCH - 1;
    worker.db().put_derivation_outcome(&cid, &stale).unwrap();
    let retried = worker::run_cycle(&worker, &pinned(NOW + 4 * DAY))
        .await
        .expect("cycle after a generator change");
    assert_eq!(retried.previews_unsupported, vec![item.clone()]);
    assert_eq!(retried.previews_deferred, 0);
    let row = worker.db().get_derivation_outcome(&cid).unwrap().unwrap();
    assert_eq!(row.epoch, PROXY_GENERATOR_EPOCH);
    assert_eq!(row.attempts, 2);
}

/// A transient backfill failure (here: the journaled object is not in the
/// bucket) backs off exponentially in server time instead of being retried
/// every cycle, and is retried once the window passes.
#[tokio::test]
async fn a_transient_backfill_failure_backs_off_instead_of_retrying_every_cycle() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-ledger-transient");
    let client = g.client();
    let item = rel("Camera Import/Z f/_DSC0001.NEF");
    let body = b"bytes the phone journaled but never uploaded".repeat(8);
    journal_phone_original(&client, &bucket, &item, &body, false).await;
    let cid = DerivationKey::Source(item.clone());

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    worker::run_cycle(&worker, &pinned(NOW))
        .await
        .expect("cycle 1");
    let row = worker
        .db()
        .get_derivation_outcome(&cid)
        .unwrap()
        .expect("row");
    assert_eq!(row.failure, DerivationFailure::Transient);
    assert_eq!(row.attempts, 1);
    assert_eq!(row.not_before, NOW + 3600, "first retry after one hour");

    let inside = worker::run_cycle(&worker, &pinned(NOW + 600))
        .await
        .expect("cycle inside the window");
    assert_eq!(inside.previews_deferred, 1, "not retried inside the window");
    assert_eq!(
        worker
            .db()
            .get_derivation_outcome(&cid)
            .unwrap()
            .unwrap()
            .attempts,
        1
    );

    worker::run_cycle(&worker, &pinned(NOW + 3600))
        .await
        .expect("cycle past the window");
    let row = worker.db().get_derivation_outcome(&cid).unwrap().unwrap();
    assert_eq!(row.attempts, 2, "retried once the window passed");
    assert_eq!(row.not_before, NOW + 3600 + 7200, "the delay doubled");

    // Once the bytes arrive, the next attempt clears the row. (They are not
    // a decodable RAW, so the row turns into an Unsupported verdict rather
    // than disappearing — either way the transient lane is done.)
    put_raw(&client, &bucket, &library_key(&item), &body).await;
    let done = worker::run_cycle(&worker, &pinned(NOW + 3 * DAY))
        .await
        .expect("cycle after upload");
    assert_eq!(done.previews_unsupported, vec![item]);
    assert!(
        worker.db().get_derivation_outcome(&cid).unwrap().is_none(),
        "the source fault is cleared"
    );
    let verdict = DerivationKey::Content(ContentId::from_bytes(&body));
    let row = worker
        .db()
        .get_derivation_outcome(&verdict)
        .unwrap()
        .unwrap();
    assert_eq!(row.failure, DerivationFailure::Unsupported);
}

/// A transient fault belongs to one source object: a broken first copy
/// (journaled, never uploaded) must not hold back a healthy duplicate of the
/// same bytes at another path, now or after its backoff renews.
#[tokio::test]
async fn a_broken_copy_does_not_hold_back_a_healthy_duplicate() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-ledger-dup");
    let client = g.client();
    let broken = rel("a/IMG_0001.JPG");
    let healthy = rel("b/IMG_0001.JPG");
    let body = b"same bytes at two paths, only the second uploaded".repeat(8);
    journal_phone_originals(
        &client,
        &bucket,
        &[(&broken, &body, false), (&healthy, &body, true)],
    )
    .await;

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let first = worker::run_cycle(&worker, &pinned(NOW))
        .await
        .expect("cycle 1");
    assert_eq!(
        first.previews_unsupported,
        vec![healthy.clone()],
        "the healthy copy was attempted in the same cycle the broken one failed"
    );
    let fault = worker
        .db()
        .get_derivation_outcome(&DerivationKey::Source(broken.clone()))
        .unwrap()
        .expect("broken copy backs off");
    assert_eq!(fault.failure, DerivationFailure::Transient);
    assert!(worker
        .db()
        .get_derivation_outcome(&DerivationKey::Source(healthy.clone()))
        .unwrap()
        .is_none());
}

/// `content_id` and `blake3` are separate journal fields. A head whose
/// content id is not its own blake3 (here: undecodable bytes advertising a
/// healthy original's id) must not be derived from, so it can never plant a
/// content-wide "cannot be previewed" verdict on someone else's bytes.
#[tokio::test]
async fn a_head_advertising_another_originals_content_id_is_not_derived_from() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-ledger-spoof");
    let client = g.client();
    let item = rel("ingest/spoof.JPG");
    let body = b"undecodable bytes claiming someone else's identity".repeat(8);
    let victim = ContentId::from_bytes(b"a healthy original elsewhere");
    put_raw(&client, &bucket, &library_key(&item), &body).await;

    let p = dev(DEV_A);
    let (_pdir, _ppath, p_db) = open_db(&p);
    let mut record = peer_original_record(&p, &body);
    record.content_id = Some(victim.clone());
    p_db.replay_put_item(&item, &record).expect("phone record");
    let mut orig_put = journal_entry(&p, Op::Put, Kind::Original, library_key(&item));
    orig_put.vv = vv(&[(&p, 1)]);
    orig_put.content_id = Some(victim.clone());
    orig_put.blake3 = Some(Blake3Hex::from_bytes(&body));
    orig_put.size = Some(body.len() as u64);
    enqueue_entry(&p_db, &orig_put).expect("enqueue orig");
    publish_pending(&p_db, &client, &bucket)
        .await
        .expect("publish phone segment");

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let report = worker::run_cycle(&worker, &pinned(NOW))
        .await
        .expect("cycle");

    assert!(
        report.previews_unsupported.is_empty(),
        "the inconsistent head was not attempted"
    );
    assert!(report.previews_backfilled.is_empty());
    assert!(
        worker
            .db()
            .get_derivation_outcome(&DerivationKey::Content(victim))
            .unwrap()
            .is_none(),
        "no verdict planted on the victim's content id"
    );
}

/// Journals originals the way an importing client that measured them does:
/// `content_id` + `w`/`h` on the put, bytes not needed by the test.
async fn journal_measured_originals(client: &S3Client, bucket: &str, items: &[(&RelKey, &[u8])]) {
    let p = dev(DEV_A);
    let (_pdir, _ppath, p_db) = open_db(&p);
    for (item, body) in items {
        let mut record = peer_original_record(&p, body);
        record.w = Some(6000);
        record.h = Some(4000);
        p_db.replay_put_item(item, &record).expect("phone record");
        let mut orig_put = journal_entry(&p, Op::Put, Kind::Original, library_key(item));
        orig_put.vv = vv(&[(&p, 1)]);
        orig_put.content_id = Some(ContentId::from_bytes(body));
        orig_put.blake3 = Some(Blake3Hex::from_bytes(body));
        orig_put.size = Some(body.len() as u64);
        orig_put.w = Some(6000);
        orig_put.h = Some(4000);
        enqueue_entry(&p_db, &orig_put).expect("enqueue orig");
    }
    publish_pending(&p_db, client, bucket)
        .await
        .expect("publish phone segment");
}

/// Upgrade reconciliation (an existing preview object with no
/// dimension-bearing `Kind::Preview` entry) downloads and hashes the preview
/// for every such original. That is network work even when the original's
/// dimensions are already on its record, so it is admitted against the
/// derivation budget: a large upgrade is worked through in budgeted cycles
/// that publish as they go (PR 68 review, finding 5). Before the fix only
/// the missing-dimensions branch checked the budget and one cycle
/// reconciled everything.
#[tokio::test]
async fn preview_dimension_reconciliation_is_admitted_against_the_derivation_budget() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-budget-reconcile");
    let client = g.client();
    let items = [rel("2026/a.NEF"), rel("2026/b.NEF"), rel("2026/c.NEF")];
    let bodies: Vec<Vec<u8>> = (0..items.len())
        .map(|i| format!("original {i} whose dimensions the importer measured").into_bytes())
        .collect();
    let pairs: Vec<(&RelKey, &[u8])> = items
        .iter()
        .zip(&bodies)
        .map(|(rk, b)| (rk, b.as_slice()))
        .collect();
    journal_measured_originals(&client, &bucket, &pairs).await;
    // The valid previews an older worker build left behind.
    let existing_proxy =
        rrcloud_core::proxy::synthetic_proxy_dng(&rrcloud_core::as_shot::AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        });
    for body in &bodies {
        put_raw(
            &client,
            &bucket,
            &preview_key(&ContentId::from_bytes(body)),
            &existing_proxy,
        )
        .await;
    }

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let opts = CycleOptions {
        derive_budget: Some(std::time::Duration::ZERO),
        ..CycleOptions::default()
    };
    let reconciled = |w: &Worker| {
        bodies
            .iter()
            .filter(|b| {
                w.db()
                    .get_preview_dims(&ContentId::from_bytes(b))
                    .unwrap()
                    .is_some()
            })
            .count()
    };

    for n in 1..=3 {
        let report = worker::run_cycle(&worker, &opts).await.expect("cycle");
        assert_eq!(
            reconciled(&worker),
            n,
            "cycle {n} reconciles exactly one preview under a zero budget"
        );
        assert_eq!(report.backlog, n < 3, "cycle {n} backlog flag");
        let published = eh::journal_entries_of(&client, &bucket, worker.device_id())
            .await
            .into_iter()
            .filter(|e| e.op == Op::Put && e.kind == Kind::Preview)
            .count();
        assert_eq!(published, n, "cycle {n} published its reconciliation");
    }
    let idle = worker::run_cycle(&worker, &opts).await.expect("idle cycle");
    assert!(!idle.backlog);
    assert_eq!(idle.journal_entries_published, 0);
}

/// A failed read of the EXISTING preview during upgrade reconciliation is
/// recorded in the per-source backoff ledger (PR 68 review, finding 6).
/// Without the row, every cycle fetched and measured the same
/// dimension-less original again before hitting the same preview error.
#[tokio::test]
async fn a_failed_existing_preview_read_backs_off_instead_of_refetching_the_original() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-ledger-preview-read");
    let client = g.client();
    let item = rel("DCIM/100DOCK/DSC_0009.DNG");
    // A decodable original with no dimensions on its journal entry.
    let body = rrcloud_core::proxy::synthetic_proxy_dng_with_dims(
        16,
        12,
        &rrcloud_core::as_shot::AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    journal_phone_original(&client, &bucket, &item, &body, true).await;
    let pkey = preview_key(&ContentId::from_bytes(&body));
    let valid_preview =
        rrcloud_core::proxy::synthetic_proxy_dng(&rrcloud_core::as_shot::AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        });
    put_raw(&client, &bucket, &pkey, &valid_preview).await;

    // Loopback TCP forwarder to Garage that injects a mid-body transport drop
    // specifically on `GET` of `pkey`, forwarding all other S3 calls intact.
    let upstream_addr = g
        .s3_config()
        .endpoint
        .trim_start_matches("http://")
        .to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fault proxy");
    let proxy_addr = listener.local_addr().expect("proxy addr");
    let drop_target = format!("/{bucket}/{pkey}");
    let proxy_task = tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let upstream_addr = upstream_addr.clone();
            let drop_target = drop_target.clone();
            tokio::spawn(async move {
                let mut head = Vec::with_capacity(1024);
                let mut buf = [0u8; 512];
                loop {
                    let Ok(n) = inbound.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    head.extend_from_slice(&buf[..n]);
                    if head.windows(4).any(|w| w == b"\r\n\r\n") || head.len() >= 8192 {
                        break;
                    }
                }
                let first_line_end = head.iter().position(|&b| b == b'\n').unwrap_or(head.len());
                let first_line = String::from_utf8_lossy(&head[..first_line_end]);
                if first_line.starts_with("GET ") && first_line.contains(&drop_target) {
                    // Truncated HTTP body -> reqwest body stream fails mid-read.
                    let _ = inbound
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\nConnection: close\r\n\r\ntruncated")
                        .await;
                    let _ = inbound.shutdown().await;
                    return;
                }
                // Force one HTTP transaction per TCP socket (`Connection` is
                // not in SigV4 `SignedHeaders`) so reqwest never pipelines a
                // later `GET <pkey>` over an uninspected keep-alive stream.
                let mut forwarded = Vec::with_capacity(head.len() + 20);
                forwarded.extend_from_slice(&head[..=first_line_end]);
                forwarded.extend_from_slice(b"Connection: close\r\n");
                forwarded.extend_from_slice(&head[first_line_end + 1..]);
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(&upstream_addr).await {
                    if outbound.write_all(&forwarded).await.is_ok() {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                }
            });
        }
    });

    let source = DerivationKey::Source(item.clone());
    let state = tempfile::tempdir().expect("state dir");
    let mut cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    cfg.endpoint = format!("http://{proxy_addr}");
    let worker = Worker::open(&cfg).expect("open worker");

    worker::run_cycle(&worker, &pinned(NOW))
        .await
        .expect("cycle 1");
    let row = worker
        .db()
        .get_derivation_outcome(&source)
        .unwrap()
        .expect("the preview read failure is recorded against the source");
    assert_eq!(row.failure, DerivationFailure::Transient);
    assert_eq!(row.attempts, 1);
    assert_eq!(row.not_before, NOW + 3600, "first retry after one hour");
    assert!(row.reason.contains("existing preview"), "{}", row.reason);

    let inside = worker::run_cycle(&worker, &pinned(NOW + 600))
        .await
        .expect("cycle inside the window");
    assert_eq!(
        inside.previews_deferred, 1,
        "deferred without fetching the original again"
    );
    assert_eq!(
        worker
            .db()
            .get_derivation_outcome(&source)
            .unwrap()
            .unwrap()
            .attempts,
        1
    );

    worker::run_cycle(&worker, &pinned(NOW + 3600))
        .await
        .expect("cycle past the window");
    let row = worker
        .db()
        .get_derivation_outcome(&source)
        .unwrap()
        .unwrap();
    assert_eq!(row.attempts, 2, "retried once the window passed");
    proxy_task.abort();
}

#[tokio::test]
async fn an_oversized_existing_preview_is_regenerated_from_the_verified_original() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-reconcile-overcap");
    let client = g.client();
    let item = rel("DCIM/100DOCK/DSC_0010.DNG");
    let body = rrcloud_core::proxy::synthetic_proxy_dng_with_dims(
        20,
        14,
        &rrcloud_core::as_shot::AsShotExposure {
            scene_referred: true,
            dng_baseline: None,
            highlight_preservation: 0.5,
        },
    );
    journal_phone_original(&client, &bucket, &item, &body, true).await;
    let cid = ContentId::from_bytes(&body);
    let pkey = preview_key(&cid);
    let oversized = vec![0u8; rrcloud_core::transfer::MAX_STUB_PREVIEW_BYTES + 1];
    put_raw(&client, &bucket, &pkey, &oversized).await;
    drop(oversized);

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let report = worker::run_cycle(&worker, &pinned(NOW))
        .await
        .expect("cycle regenerates oversized preview");
    assert_eq!(report.previews_backfilled, vec![item.clone()]);
    assert_eq!(report.previews_put, 1);
    assert!(
        worker
            .db()
            .get_derivation_outcome(&DerivationKey::Source(item))
            .unwrap()
            .is_none(),
        "oversized preview must regenerate rather than recording a transient retry row"
    );
    let repaired = client
        .get_object(&bucket, &pkey, None)
        .await
        .unwrap()
        .body
        .collect_capped(1024 * 1024)
        .await
        .unwrap();
    assert!(rrcloud_core::proxy::validate_proxy_dng(&repaired).is_ok());
}

/// The uploader-tag HEAD for young dock uploads is bounded by the derivation
/// budget too: once the budget is spent, the cycle stops instead of probing
/// every remaining object, and reports a backlog.
#[tokio::test]
async fn uploader_tag_probes_stop_at_the_derivation_budget() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-budget-probe");
    let client = g.client();
    let first = rel("ingest/aaa.JPG");
    let tagged = rel("ingest/zzz.NEF");
    put_raw(&client, &bucket, &library_key(&first), b"foreign drop").await;
    put_tagged(
        &client,
        &bucket,
        &library_key(&tagged),
        b"dock upload",
        &dev(DEV_B),
    )
    .await;

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let opts = CycleOptions {
        derive_budget: Some(std::time::Duration::ZERO),
        ..CycleOptions::default()
    };

    let report = worker::run_cycle(&worker, &opts).await.expect("cycle 1");
    assert_eq!(report.adopted, vec![first]);
    assert!(
        report.deferred_to_uploader.is_empty(),
        "no uploader probe after the budget was spent"
    );
    assert!(report.backlog);

    let next = worker::run_cycle(&worker, &opts).await.expect("cycle 2");
    assert_eq!(
        next.deferred_to_uploader,
        vec![tagged],
        "probed on the next cycle"
    );
    assert!(!next.backlog);
}

/// An adoption whose fetch keeps failing (here: over the size cap) backs off
/// per object, so under a tight budget it cannot sit at the front of every
/// cycle and starve the originals listed after it.
#[tokio::test]
async fn a_failing_adoption_does_not_starve_later_originals_under_a_budget() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-budget-starve");
    let client = g.client();
    let big = rel("ingest/aaa.JPG");
    let small = rel("ingest/zzz.JPG");
    put_raw(&client, &bucket, &library_key(&big), &[7u8; 4096]).await;
    put_raw(
        &client,
        &bucket,
        &library_key(&small),
        b"small foreign drop",
    )
    .await;

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let opts = |now| CycleOptions {
        clock: Some(ServerClock::pinned(now)),
        derive_budget: Some(std::time::Duration::ZERO),
        max_adopt_original_bytes: Some(1024),
        ..CycleOptions::default()
    };

    let first = worker::run_cycle(&worker, &opts(NOW))
        .await
        .expect("cycle 1");
    assert!(
        first.adopted.is_empty(),
        "the over-cap object is not adopted"
    );
    assert!(first.backlog, "zzz is left for the next cycle");

    let second = worker::run_cycle(&worker, &opts(NOW + 60))
        .await
        .expect("cycle 2");
    assert_eq!(second.adoptions_deferred, 1, "aaa backs off");
    assert_eq!(second.adopted, vec![small], "zzz is reached");
    assert!(!second.backlog);
}

/// A large foreign drop is worked through in budgeted cycles: each cycle
/// stops starting new items once its derivation budget is spent, PUBLISHES
/// what it adopted (so phones see the import arrive in steps) and reports a
/// backlog; the next cycle carries on. A zero budget still adopts one item
/// per cycle (forward progress).
#[tokio::test]
async fn a_large_foreign_drop_is_adopted_in_budgeted_cycles_that_publish_as_they_go() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-budget");
    let client = g.client();
    let items = [
        rel("Lightbox/a.ORF"),
        rel("Lightbox/b.ORF"),
        rel("Lightbox/c.ORF"),
    ];
    for (i, item) in items.iter().enumerate() {
        put_raw(
            &client,
            &bucket,
            &library_key(item),
            format!("foreign drop {i} - not decodable").as_bytes(),
        )
        .await;
    }

    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");
    let opts = CycleOptions {
        derive_budget: Some(std::time::Duration::ZERO),
        ..CycleOptions::default()
    };

    let mut adopted = Vec::new();
    for n in 1..=3 {
        let report = worker::run_cycle(&worker, &opts).await.expect("cycle");
        assert_eq!(report.adopted.len(), 1, "cycle {n} adopts exactly one");
        assert_eq!(report.backlog, n < 3, "cycle {n} backlog flag");
        adopted.extend(report.adopted);
        let published = eh::journal_entries_of(&client, &bucket, worker.device_id())
            .await
            .into_iter()
            .filter(|e| e.op == Op::Put && e.kind == Kind::Original)
            .count();
        assert_eq!(
            published, n,
            "cycle {n} published its adoption before ending"
        );
    }
    adopted.sort();
    assert_eq!(adopted, items.to_vec());

    let idle = worker::run_cycle(&worker, &opts).await.expect("idle cycle");
    assert!(idle.adopted.is_empty() && !idle.backlog);
}

// ===========================================================================
// UPLOADER DEFERRAL (a participant's tagged upload is not a foreign drop)
// ===========================================================================

/// PUTs `body` at `key` tagged the way the ingest dock tags its uploads:
/// `x-amz-meta-rrc-device: <uploader>`.
async fn put_tagged(client: &S3Client, bucket: &str, key: &str, body: &[u8], uploader: &DeviceId) {
    let opts = PutObjectOptions {
        metadata: [(
            worker::UPLOADER_META_KEY.to_string(),
            uploader.as_str().to_string(),
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    client
        .put_object(bucket, key, Bytes::copy_from_slice(body), &opts)
        .await
        .unwrap_or_else(|e| panic!("put {key}: {e}"));
}

/// §6: an original another participant tagged with `UPLOADER_META_KEY` is
/// that participant's to journal, not a foreign drop. While it is younger
/// than the grace the worker leaves it alone (no `{worker:1}` version stamped
/// with the upload time); when the uploader's entry lands the worker learns
/// the item from the journal without ever adopting it; an untagged drop
/// beside it is adopted as before; and a tagged object whose uploader never
/// journals it is adopted once the grace has passed, so it cannot stay
/// invisible.
#[tokio::test]
async fn a_tagged_participant_upload_is_left_to_its_uploaders_journal_until_the_grace_passes() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-uploader");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let dock = dev(DEV_B);
    let journaled = rel("Camera Import/Z 7_2/2026/08/29/_DSC0001.JPG");
    let orphaned = rel("Camera Import/Z 7_2/2026/08/29/_DSC0002.JPG");
    let dropped = rel("ingest/drop.JPG");
    put_tagged(
        &client,
        &bucket,
        &library_key(&journaled),
        b"dock-one",
        &dock,
    )
    .await;
    put_tagged(
        &client,
        &bucket,
        &library_key(&orphaned),
        b"dock-two",
        &dock,
    )
    .await;
    put_raw(&client, &bucket, &library_key(&dropped), b"rclone-drop").await;

    let fresh = CycleOptions {
        clock: Some(ServerClock::pinned(real_now())),
        ..Default::default()
    };
    let first = worker::run_cycle(&worker, &fresh).await.expect("cycle 1");
    assert_eq!(
        first.deferred_to_uploader,
        vec![journaled.clone(), orphaned.clone()],
        "both young tagged uploads are left to the dock"
    );
    assert_eq!(
        first.adopted,
        vec![dropped.clone()],
        "the untagged drop is adopted"
    );
    assert!(worker.db().get_item(&journaled).unwrap().is_none());
    assert!(worker.db().get_item(&orphaned).unwrap().is_none());

    // The dock's run ends and its entry for one of them lands.
    let (_dock_dir, _dock_path, dock_db) = open_db(&dock);
    let mut put = journal_entry(&dock, Op::Put, Kind::Original, library_key(&journaled));
    put.size = Some(8);
    put.blake3 = Some(Blake3Hex::from_bytes(b"dock-one"));
    put.content_id = Some(ContentId::from_bytes(b"dock-one"));
    put.mtime = Some(1_787_996_925);
    enqueue_entry(&dock_db, &put).expect("enqueue dock put");
    publish_pending(&dock_db, &client, &bucket)
        .await
        .expect("dock publish");

    let second = worker::run_cycle(&worker, &fresh).await.expect("cycle 2");
    assert_eq!(second.deferred_to_uploader, vec![orphaned.clone()]);
    assert!(
        second.adopted.is_empty(),
        "nothing adopted: {:?}",
        second.adopted
    );
    let known = worker
        .db()
        .get_item(&journaled)
        .unwrap()
        .expect("learned from the dock");
    assert_eq!(known.vv, vv(&[(&dock, 1)]), "no worker version was minted");
    assert_eq!(known.mtime_unix_ns, 1_787_996_925 * 1_000_000_000);

    // A day later the orphan's uploader has still not journaled it.
    let late = CycleOptions {
        clock: Some(ServerClock::pinned(
            real_now() + worker::UPLOADER_JOURNAL_GRACE_SECS + 60,
        )),
        ..Default::default()
    };
    let third = worker::run_cycle(&worker, &late).await.expect("cycle 3");
    assert!(third.deferred_to_uploader.is_empty());
    assert_eq!(
        third.adopted,
        vec![orphaned.clone()],
        "adopted after the grace"
    );
}

/// The tag must name a valid device other than the worker itself: a tag
/// carrying garbage, or the worker's own id, does not defer adoption.
#[tokio::test]
async fn an_invalid_or_own_uploader_tag_does_not_defer_adoption() {
    let Some(g) = garage::shared() else { return };
    let bucket = g.create_unique_bucket("wk-badtag");
    let client = g.client();
    let state = tempfile::tempdir().expect("state dir");
    let cfg = worker_cfg(g, &bucket, Some(state.path().to_path_buf()));
    let worker = Worker::open(&cfg).expect("open worker");

    let garbage = rel("ingest/garbage-tag.JPG");
    let opts = PutObjectOptions {
        metadata: [(
            worker::UPLOADER_META_KEY.to_string(),
            "not-a-uuid".to_string(),
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    client
        .put_object(
            &bucket,
            &library_key(&garbage),
            Bytes::from_static(b"x"),
            &opts,
        )
        .await
        .expect("put garbage-tagged");
    let own = rel("ingest/own-tag.JPG");
    put_tagged(
        &client,
        &bucket,
        &library_key(&own),
        b"y",
        worker.device_id(),
    )
    .await;

    let report = worker::run_cycle(
        &worker,
        &CycleOptions {
            clock: Some(ServerClock::pinned(real_now())),
            ..Default::default()
        },
    )
    .await
    .expect("cycle");
    assert!(report.deferred_to_uploader.is_empty());
    assert!(report.adopted.contains(&garbage) && report.adopted.contains(&own));
}
