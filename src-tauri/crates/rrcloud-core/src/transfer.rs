//! The per-item transfer engine (architecture §2.4 upload state machine,
//! §3.5 download/hydration mechanics, §2.1.5 durability order), plus the
//! bounded-concurrency queue pump.
//!
//! Scope boundary: this module is the machinery **one item** goes through
//! — probe, upload, verify, journal-enqueue, download, verify, install —
//! and the pump that runs N of them concurrently. The SyncManager
//! supervisor loop, debounce/quiescence admission (§3.7), conflict
//! resolution (§2.6), and LRU eviction (§3.5) are later units.
//!
//! # Upload (§2.4, driven through the state-machine CAS)
//!
//! `queued → uploading`: under [`TransferConfig::multipart_threshold`]
//! bytes the object goes up as a **single buffered PUT with `Content-MD5`**
//! (signed payload), and the returned ETag must equal the body's hex MD5.
//! At or above the threshold, `CreateMultipartUpload` runs first and
//! `{upload_id, part_size}` is persisted ([`crate::state::SyncDb::set_upload`])
//! **before the first part is sent**; each part is read through the
//! [`ChunkSource`] seam with a **concurrent running blake3 over exactly
//! the bytes that are sent** plus a per-part MD5 (sent as `Content-MD5`,
//! the §2.4 integrity backbone), and `{part_no, etag, md5}` is persisted
//! **after** each part completes. `CompleteMultipartUpload` uses the
//! recorded list.
//!
//! **Resume**: on re-entry with a persisted `upload_id`, `ListParts` is
//! called opportunistically to reconcile, and only parts lacking a durable
//! record are re-uploaded. Because the journal `blake3` must hash exactly
//! the sent bytes, resume **re-hashes the already-sent byte ranges from
//! the source** — legal only if the file is unchanged. Three guards pin
//! that, in order of strength: (1) size + mtime are compared against the
//! facts **captured when the upload was created**
//! ([`crate::state::MultipartUploadState::size`]/`mtime_unix_ns` — not the
//! item record's, which per the §2.6 coordination note keep naming the
//! last *published* version); (2) every already-sent range that is
//! re-read is **MD5-compared against the part's persisted `md5_b64`**, so
//! a rewrite that preserves size and mtime (coarse-mtime filesystems,
//! mtime-restoring tools) still cannot smuggle a journal hash that
//! matches no stored object; (3) the §2.4 completion recheck below. If
//! the source changed mid-resume, the upload is **aborted on the
//! backend** and the item re-marked `dirty`
//! ([`TransferError::AbortedSourceChanged`]). Note the deliberate
//! distinction from §2.4's "complete the old version, then queue the new":
//! that rule applies when the change is detected **at completion** (the
//! already-streamed bytes are a complete, correctly-hashed old version);
//! a change detected **mid-resume** means the old version's bytes are no
//! longer obtainable for the un-sent parts, so the only honest outcome is
//! abort + restart.
//!
//! **Completion recheck (§2.4)**: after the verify-commit lands, the
//! source's size/mtime are re-checked against what the transfer captured
//! at start. A change means the file was rewritten *mid-upload*: the old
//! version was completed, verified and journaled honestly (streamed-hash
//! truth), and the item is immediately re-marked `dirty`
//! ([`UploadOutcome::source_changed_at_completion`]) so the new version
//! uploads next — §2.4's "complete the old version, journal it, queue the
//! new". The dirty→queued admission itself (with its §3.7 vv bump) is the
//! SyncManager's, a later unit.
//!
//! **Upload gone (`NoSuchUpload`)**: a persisted upload id the backend no
//! longer knows (swept elsewhere, or completed just before a crash) never
//! wedges the item. `Complete` failing `NoSuchUpload` on a resume that
//! re-uploaded nothing is the crash-after-complete signature: the stored
//! object is HEAD-checked and adopted **only when it is provably our
//! completed upload** — `content_length` must equal the re-read source
//! size *and* the stored ETag must equal the multipart ETag derivable
//! from the recorded part MD5s (`hex(md5(concat(part md5 bytes)))-<n>`,
//! the S3 multipart ETag convention the §8 harness validates on
//! Garage/MinIO). Size alone is not proof: relkeys map to *shared*
//! bucket keys (§1.2), so after our id was swept a sibling device may
//! have stored a same-size different-content version at the key —
//! adopting it would journal a blake3 no stored object has and poison
//! every downloader (§2.1.5). On any mismatch the record is cleared and
//! the next pass restarts cleanly, like every other `NoSuchUpload`
//! (mid-part, mismatched HEAD, abort of an already-gone upload).
//!
//! `uploading → verifying`: HEAD, size check; single-part ETag == our MD5;
//! multipart parts were server-verified at receipt. When the backend
//! **failed the setup probe** ([`BackendProfile::digest_rejection_works`]
//! `== false`, i.e. `requires_readback_verify`), verification additionally
//! performs a **full-object GET re-hash**. `verifying → synced` sets
//! `verified_remote`, stages the journal `put` entry, and clears the
//! multipart bookkeeping, all **in the same state transaction as the
//! transition** (§2.1.5; see [`commit_verified`]). The bookkeeping living
//! until that commit is what makes a *transient* verify failure (one
//! dropped HEAD) cheap: the demoted-to-`queued` item retries as a resume
//! that re-proves the recorded parts and **adopts** the already-completed
//! object (`NoSuchUpload` at Complete, below) instead of re-transferring.
//! A verify mismatch transitions to `corrupt_remote`, never `synced`,
//! stages nothing, and clears the bookkeeping (the completed upload id is
//! spent).
//!
//! # Download (§3.5)
//!
//! Downloads stream to `<dir>/.rr.part-<name>` ([`partial_path`]). A
//! surviving partial is resumed: the existing bytes are **re-hashed from
//! disk** and the transfer continues with a ranged GET (`bytes=N-`) from
//! exactly the partial's length. A resume requires the response to
//! actually be partial (`Content-Range` starting at the resume offset); a
//! backend or intermediary that ignored the `Range` header and returned
//! the full object makes the engine **discard the partial and take the
//! full body from offset 0** instead of splicing garbage. The final
//! blake3 must equal the expected hash — but a mismatch after a *resumed*
//! attempt first **discards the partial and retries once from scratch**,
//! because a surviving partial may belong to a superseded object version
//! (journal head advanced between attempts) and must not condemn an
//! intact remote. Only a from-scratch mismatch is the typed
//! [`TransferError::IntegrityMismatch`]: the partial is deleted and the
//! item moves to the `corrupt_remote` lane. The body may never run
//! **past the advertised size**: the stream is abandoned the moment
//! `resumed_from + bytes_fetched` would exceed `expected.size` (before
//! the overflowing chunk is written), as [`TransferError::CorruptRemote`]
//! — the hash cannot be the backstop here, since a hostile peer can
//! advertise the true hash of the oversized body it serves. A sidecar is
//! additionally **parse-validated** (through the §2.5 semantic parser)
//! and is *never installed* when invalid; because that validation reads
//! the sidecar into memory, a sidecar record advertising more than
//! [`MAX_SIDECAR_DOWNLOAD_BYTES`] is refused before anything is fetched.
//! Install is an atomic rename over the destination, a parent-directory
//! fsync (so a power loss cannot durably record the terminal state while
//! losing the rename's directory entry — see `finalize_install`), then an
//! mtime restore (std `FileTimes`) to the provided remote mtime. A crash
//! *after* the rename but before the
//! terminal commit does not cost a re-fetch: a destination file of the
//! expected size whose re-hash matches the expected blake3 is **adopted
//! in place** (mtime healed) on the next attempt. The engine does **not**
//! hard-depend on conditional
//! requests to detect a mid-download remote replacement: the final-hash
//! check is the backstop (a replaced object can never install). File
//! *data* I/O on this path goes through `tokio::fs` (reads/writes land on
//! tokio's blocking pool in bounded chunks), so one item's bulk disk work
//! never stalls the pump's other in-flight transfers. Two classes of
//! small, bounded calls remain synchronous on the caller's task and are a
//! deliberate trade-off, not an oversight: the post-install mtime restore
//! (one `utimensat`-class syscall via std `FileTimes`) and every state-machine
//! commit (a synchronous redb fsync — one per part / transition). Both
//! are micro-scale next to a multi-MiB part transfer; batching or
//! off-loading them would need a tokio runtime feature this crate
//! deliberately does not depend on.
//!
//! # Pump
//!
//! [`pump_uploads`]/[`pump_downloads`] pop the durable queues by priority
//! class and run up to `concurrency` items at once (§2.4 names 2 on
//! Android, 4 on desktop; the number is a parameter here). The cap is
//! structural: the pump admits into a [`FuturesUnordered`] on the
//! caller's task and never lets its length exceed `concurrency`, so no
//! semaphore (and no task spawning) is needed. One item's failure is
//! recorded in the summary — with its state left resumable — and never
//! stops the pump. A [`CancelFlag`] stops *admission* deterministically
//! and waits for in-flight items to finish. A failing **state store**
//! stops admission the same way: even a pass that returns `Err` has
//! awaited every in-flight transfer first (each ran its own failure
//! demote), so the pump never strands items at `uploading`/`downloading`
//! by dropping live futures.
//!
//! # Crash recovery ([`recover_interrupted`]) and single-driver entry
//!
//! A crash can strand an item in a pipeline-interior state whose durable
//! queue row is already gone: `uploading` (with or without a multipart
//! record), `verifying` (object stored, nothing journaled), or
//! `downloading` (queue row popped before the crash).
//! [`recover_interrupted`] is the startup sweep that re-drives them: it
//! demotes each stranded item along its legal §2.4 edge back to its
//! queueable state (`uploading`/`verifying` → `queued`, `downloading` →
//! `pending_down` — a surviving multipart record or `.rr.part` partial
//! is what makes the next attempt a *resume*, not the state) and
//! re-pushes it onto its queue. The supervisor (§3.3, a later unit) must
//! run it once before its first pump pass; it assumes the
//! single-supervisor exclusion (§5.1).
//!
//! A crash can also strand an item in a **queueable** state with *no*
//! queue row: the pump pops the row in one transaction and CASes
//! `queued → uploading` in a later one, and a failure demote back to
//! `queued`/`pending_down` commits immediately while the pump's
//! end-of-pass requeue runs only after the whole pass. Item state — not
//! queue membership — is the §3.2 source of truth, so the sweep's second
//! half re-pushes a missing row for every `queued`/`pending_down` item
//! (skipping deliberately *parked* ones: hashless `pending_down` records
//! and untransferable kinds). [`recover_interrupted_with`] takes a
//! per-item class so the §3.5 priority lanes survive the rebuild.
//!
//! **`stub` is deliberately outside both recovery halves**: the sweep
//! cannot tell "stub awaiting hydration" from the library's thousands of
//! at-rest stubs, and the pump's end-of-pass requeue likewise ignores
//! it. A queued hydration request is therefore only crash-durable when
//! its enqueuer CASes `stub → pending_down` ("hydration requested",
//! the legal §3.5 edge) **before** pushing the queue row — a raw `stub`
//! row dropped between the pop commit and the entry CAS is silently
//! lost until re-requested. [`download_item`]'s `stub` entry state
//! exists for *synchronous* drivers (the `ensure_local` guard sites)
//! that re-request on failure, not for queued work.
//!
//! The matching **no-crash** hole is closed by the pump itself: when its
//! popped row loses the entry CAS to a live external driver (the §3.5
//! `ensure_local` race) the end-of-pass requeue keeps the row while the
//! item sits in the lane's pipeline-interior states, so an external
//! transfer that later fails — demoting the item queueable without
//! pushing a row — stays pump-visible without waiting for the next
//! startup sweep (see [`pump_uploads`]; review finding, round 3).
//!
//! Because recovery normalizes every stranded state, the engine entry
//! points accept **only** the queueable states and admit via transition
//! CAS: [`upload_item`] requires `queued`, [`download_item`] requires
//! `pending_down` or `stub`. A record already sitting at
//! `uploading`/`downloading` therefore means exactly one thing — a
//! *live* concurrent transfer owns the item right now — and the second
//! caller gets a typed [`StateError::StaleState`] instead of silently
//! double-driving the same multipart bookkeeping or `.rr.part` partial
//! (which could install a file the live writer keeps appending to).
//! Callers that can legitimately race on one item (the §3.5
//! `ensure_local` guard sites vs. the background pump) must treat that
//! error as "already in flight" — wait for the live transfer or
//! single-flight per relkey — never as a retry-now signal.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use base64::Engine as _;
use bytes::Bytes;
use futures::stream::{BoxStream, FuturesUnordered};
use futures::{StreamExt as _, TryStreamExt as _};
use md5::{Digest as _, Md5};

use crate::clock::VersionVector;
use crate::journal::{JournalEntry, Kind, Op, JOURNAL_VERSION};
use crate::keys::{library_key, preview_key, sidecar_key, thumb_key, RelKey, ThumbSize};
use crate::proxy::PROXY_FILE_SUFFIX;
use crate::publisher::{enqueue_entry_in, PublisherError};
use crate::s3::{
    ByteRange, CompletedPart, ListMultipartUploadsRequest, ListPartsRequest, PartBody,
    PutObjectOptions, S3Api, S3Error, S3ErrorCode, S3TransferApi,
};
use crate::semhash::{sem_hash, sidecar_badges, Blake3Hex, ContentId, SemHash, SemHashError};
use crate::state::{
    ItemRecord, ItemState, MultipartUploadState, Queue, StateError, SyncDb, UploadPart,
};

/// Default part size for multipart uploads: 16 MiB (§2.4; ≥ the 5 MiB
/// S3 minimum, a 60 MB RAW is 4 parts).
pub const DEFAULT_PART_SIZE: u64 = 16 * 1024 * 1024;

/// Default single-PUT/multipart threshold: 16 MiB (§2.4 "<16 MiB single
/// PUT with `Content-MD5` ... ≥16 MiB multipart").
pub const DEFAULT_MULTIPART_THRESHOLD: u64 = 16 * 1024 * 1024;

/// The smallest part size the engine will accept (the S3 minimum for
/// non-final parts). [`TransferConfig`]s below this are rejected at use.
pub const MIN_PART_SIZE: u64 = 5 * 1024 * 1024;

/// §2.4 stale-upload hygiene age: our own `upload_id`s older than this
/// are aborted (7 days, in seconds).
pub const DEFAULT_STALE_UPLOAD_MAX_AGE_SECS: i64 = 7 * 24 * 60 * 60;

/// Bucket key of the small throwaway object the §2.4 setup probe PUTs
/// with a deliberately wrong `Content-MD5`. Lives under the control
/// prefix so a FUSE-mounted library never sees it; deleted by the probe
/// on either outcome.
pub const PROBE_KEY: &str = ".rrcloud/v1/probe/digest-check";

/// Hard ceiling on a sidecar download's **advertised** size (§3.5
/// hostile-input hardening). A sidecar is parse-validated from memory
/// before it is installed, so its `expected.size` — a peer-supplied
/// number — bounds an in-memory read; a record advertising more than this
/// is refused as `corrupt_remote` before anything is fetched. Sidecars
/// embed base64 mask/patch bitmaps, so the ceiling is generous (it matches
/// [`crate::manifest::MANIFEST_MAX_DECODED_BYTES`]). Originals are bounded
/// by `expected.size` alone (the body may never run past it).
pub const MAX_SIDECAR_DOWNLOAD_BYTES: u64 = 256 * 1024 * 1024;

/// Errors from the transfer engine. Every failure that leaves an item
/// mid-pipeline also leaves its durable state **resumable** (the §2.4
/// tables say which state each edge lands in); variants below note the
/// state they leave behind where it is load-bearing.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransferError {
    /// An S3 operation failed (transport or API). Upload: the item is
    /// re-queued (`uploading → queued`) with its multipart record and
    /// part records intact. Download: the partial is kept and the item
    /// returns to `pending_down`.
    #[error("S3 operation failed: {0}")]
    S3(#[from] S3Error),

    /// The durable state store refused an operation (including the
    /// transition CAS losing to a concurrent writer).
    #[error("state store: {0}")]
    State(#[from] StateError),

    /// Staging the journal entry failed (the whole verify-commit
    /// transaction rolls back; the item stays `verifying`-resumable —
    /// in practice re-queued by the caller).
    #[error("journal staging: {0}")]
    Publisher(#[from] PublisherError),

    /// Local file I/O failed.
    #[error("I/O error on {path}: {source}")]
    Io {
        /// The path the operation was on.
        path: PathBuf,
        /// The underlying error.
        source: std::io::Error,
    },

    /// No item record exists for the relkey.
    #[error("no item record for {relkey}")]
    MissingItem {
        /// The item.
        relkey: RelKey,
    },

    /// The item's kind has no transfer mapping in this unit (previews,
    /// thumbs, and meta documents ride other lanes).
    #[error("kind {kind:?} is not transferable by this engine ({relkey})")]
    UnsupportedKind {
        /// The item.
        relkey: RelKey,
        /// Its kind.
        kind: Kind,
    },

    /// The server rejected a part's `Content-MD5` twice (one retry per
    /// §2.4). The upload record and all completed-part records are kept:
    /// the item is re-queued and the next attempt resumes.
    #[error("part {part_number} of {relkey} was digest-rejected twice")]
    DigestRejected {
        /// The item.
        relkey: RelKey,
        /// The 1-based part that kept failing.
        part_number: u32,
    },

    /// The source file changed while a multipart upload was being resumed
    /// — caught by the size/mtime recheck against the facts captured at
    /// upload creation, **or** by an already-sent range re-reading with an
    /// MD5 that no longer matches the part's persisted `md5_b64` (the
    /// same-size/same-mtime rewrite case). The backend upload was aborted,
    /// the multipart record cleared, and the item re-marked `dirty` with
    /// **nothing journaled** (see the module docs for why mid-resume
    /// differs from §2.4's detected-at-completion rule).
    #[error("source for {relkey} changed mid-resume; upload aborted and item re-marked dirty")]
    AbortedSourceChanged {
        /// The item.
        relkey: RelKey,
    },

    /// The item was §2.7 soft-deleted while its upload was in flight:
    /// the verify-commit REFUSES to stage the journal entry (review
    /// round 0 — the delete withdrew the admitted intent, so the
    /// fallback would stage a put at the record's del-bumped vv,
    /// colliding one vv across two distinct events and resurrecting
    /// deleted state on the wire). Nothing is journaled; the whole
    /// commit transaction rolls back and the hidden item is left for
    /// restore/GC to settle.
    #[error("item {relkey} was deleted while its upload was in flight; nothing journaled")]
    DeletedMidUpload {
        /// The item.
        relkey: RelKey,
    },

    /// A single PUT's returned ETag did not equal the body's hex MD5
    /// (upload verify, §2.4). The item is re-queued.
    #[error("ETag mismatch on {relkey}: expected {expected}, got {actual}")]
    EtagMismatch {
        /// The item.
        relkey: RelKey,
        /// Our hex MD5 of the sent bytes.
        expected: String,
        /// The server's ETag.
        actual: String,
    },

    /// The stored object disagrees with what the journal says about it.
    ///
    /// - **Upload**: verification failed against the stored object (HEAD
    ///   size mismatch, or the `requires_readback_verify` re-hash
    ///   disagreed with the streamed hash): the item transitioned to
    ///   `corrupt_remote` and **no journal entry was staged**.
    /// - **Download** (§3.5): the GET body ran past the advertised
    ///   `size` (the blake3 backstop cannot catch this — a hostile peer
    ///   advertises the true hash of the oversized body it serves), or a
    ///   sidecar record advertised more than
    ///   [`MAX_SIDECAR_DOWNLOAD_BYTES`]. The stream was abandoned at
    ///   once (the partial never exceeds the advertised size on disk),
    ///   the partial was deleted, nothing was installed, and the item
    ///   transitioned to `corrupt_remote`.
    #[error("remote object for {relkey} is corrupt: {detail}")]
    CorruptRemote {
        /// The item.
        relkey: RelKey,
        /// What disagreed.
        detail: String,
    },

    /// A downloaded object's final blake3 did not equal the expected
    /// hash (§3.5): the partial was deleted, nothing was installed, and
    /// the item transitioned to `corrupt_remote`.
    #[error("download integrity mismatch for {relkey}: expected {expected}, got {actual}")]
    IntegrityMismatch {
        /// The item.
        relkey: RelKey,
        /// The expected content hash.
        expected: Blake3Hex,
        /// The hash of what actually arrived.
        actual: Blake3Hex,
    },

    /// A sidecar failed parse-validation (§2.5 semantic parser). Two
    /// sites, two contracts:
    ///
    /// - **Download** (§3.5): the invalid object was **not** installed,
    ///   the destination (including any pre-existing file) is untouched,
    ///   the partial was deleted, and the item transitioned to
    ///   `corrupt_remote`.
    /// - **Upload**: the sidecar is validated **before** it is stored —
    ///   below the multipart threshold nothing is PUT at all; at or above
    ///   it the already-created multipart upload is aborted before
    ///   `Complete`, so no unjournaled garbage object lands in the
    ///   bucket. The item is parked `dirty` (not re-queued — retrying an
    ///   unchanged invalid sidecar can never succeed; the next local
    ///   change re-admits it) with nothing journaled.
    #[error("sidecar for {relkey} failed parse-validation: {source}")]
    SidecarInvalid {
        /// The item.
        relkey: RelKey,
        /// The parse failure.
        source: SemHashError,
    },

    /// A pump-admitted download whose item record carries no `blake3`:
    /// nothing could ever verify the fetched bytes, so the engine refuses
    /// to install them (§3.5 — the hash is the backstop for *every*
    /// failure mode, so an unverifiable download is never attempted).
    /// Because the engine can never supply the missing hash itself, the
    /// pump **parks** such an item off the queue (state left
    /// `pending_down`, row not re-pushed) — see [`pump_downloads`].
    #[error("item record for {relkey} has no blake3; refusing an unverifiable download")]
    MissingExpectedHash {
        /// The item.
        relkey: RelKey,
    },

    /// The [`TransferConfig`] is unusable (e.g. `part_size` below
    /// [`MIN_PART_SIZE`]).
    #[error("invalid transfer config: {0}")]
    InvalidConfig(String),

    /// A fetched smart preview failed format validation (§4.2 `Software =
    /// RapidRawCloud/pxy1` tag check): the object was not installed into the
    /// durable preview store.
    #[error("smart preview for content {content_id} is not a valid RapidRawCloud proxy DNG")]
    PreviewInvalid {
        /// The content identity requested.
        content_id: ContentId,
    },

    /// The caller's [`CancelFlag`] was raised while a cancellable fetch
    /// ([`fetch_stub_preview_cancellable`]) was waiting on the bucket or
    /// reading the body. Nothing was installed and no negative-cache marker
    /// was written: the object was never judged, so the next request for it
    /// asks the bucket again.
    #[error("cancelled")]
    Cancelled,
}

/// What the §2.4 setup probe learned about the backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackendProfile {
    /// `true`: the backend rejected a deliberately wrong `Content-MD5`
    /// (`BadDigest`/`InvalidDigest` — [`S3Error::is_digest_rejection`]),
    /// so per-part `Content-MD5` is a real integrity backbone. `false`:
    /// the backend accepted it, so every upload verification must
    /// perform a full-object GET re-hash (`requires_readback_verify`;
    /// the §3.5 evictor's read-back is the ranged one).
    pub digest_rejection_works: bool,
}

impl BackendProfile {
    /// §2.4 `requires_readback_verify`: the inverse of
    /// [`BackendProfile::digest_rejection_works`].
    pub fn requires_readback_verify(&self) -> bool {
        !self.digest_rejection_works
    }
}

/// Configuration for one transfer engine instance.
#[derive(Debug, Clone)]
pub struct TransferConfig {
    /// Bucket all transfers target.
    pub bucket: String,
    /// The local sync root ([`crate::keys::local_path`] base). The pump
    /// derives each item's source/destination path from it.
    pub sync_root: PathBuf,
    /// Multipart part size in bytes ([`DEFAULT_PART_SIZE`]; must be ≥
    /// [`MIN_PART_SIZE`]).
    pub part_size: u64,
    /// Objects of at least this many bytes go multipart
    /// ([`DEFAULT_MULTIPART_THRESHOLD`]).
    pub multipart_threshold: u64,
    /// The probed backend profile (persist/load via [`probe_backend`] /
    /// [`stored_backend_profile`]).
    pub backend: BackendProfile,
}

impl TransferConfig {
    /// A config with the §2.4 defaults (16 MiB parts and threshold).
    pub fn new(
        bucket: impl Into<String>,
        sync_root: impl Into<PathBuf>,
        backend: BackendProfile,
    ) -> Self {
        TransferConfig {
            bucket: bucket.into(),
            sync_root: sync_root.into(),
            part_size: DEFAULT_PART_SIZE,
            multipart_threshold: DEFAULT_MULTIPART_THRESHOLD,
            backend,
        }
    }
}

/// Runs the §2.4 setup probe: PUT a small object at [`PROBE_KEY`] with a
/// deliberately wrong `Content-MD5`.
///
/// - Digest rejection observed ([`S3Error::is_digest_rejection`]) →
///   `digest_rejection_works: true`.
/// - Accepted (2xx) → `digest_rejection_works: false`
///   (`requires_readback_verify`), and the accepted probe object is
///   deleted.
///
/// Any *other* failure (transport, auth, missing bucket) is an error —
/// never silently classified as either outcome. The outcome is persisted
/// in the state store's meta table
/// ([`crate::state::SyncDb::set_backend_digest_rejection`]) before
/// returning, and the probe object does not survive the call on either
/// path.
pub async fn probe_backend(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    bucket: &str,
) -> Result<BackendProfile, TransferError> {
    const PROBE_BODY: &[u8] = b"rrcloud digest probe";
    // A well-formed base64 MD5 of *different* bytes: syntactically valid,
    // so a verifying backend must answer a digest rejection, not a
    // malformed-header error.
    let wrong_md5 = b64(Md5::digest(b"deliberately not the probe body"));
    let opts = PutObjectOptions {
        content_md5: Some(wrong_md5),
        ..PutObjectOptions::default()
    };
    let digest_rejection_works = match s3
        .put_object(bucket, PROBE_KEY, Bytes::from_static(PROBE_BODY), &opts)
        .await
    {
        Err(e) if e.is_digest_rejection() => true,
        Ok(_) => {
            // The backend stored an object whose digest never verified:
            // clean it up before reporting `requires_readback_verify`.
            s3.delete_object(bucket, PROBE_KEY).await?;
            false
        }
        // Transport/auth/bucket failures are errors, never a probe outcome.
        Err(e) => return Err(e.into()),
    };
    db.set_backend_digest_rejection(digest_rejection_works)?;
    Ok(BackendProfile {
        digest_rejection_works,
    })
}

/// The persisted probe outcome, when one exists
/// ([`crate::state::SyncDb::backend_digest_rejection`]).
pub fn stored_backend_profile(db: &SyncDb) -> Result<Option<BackendProfile>, TransferError> {
    Ok(db
        .backend_digest_rejection()?
        .map(|digest_rejection_works| BackendProfile {
            digest_rejection_works,
        }))
}

/// A chunk stream over source-file bytes.
pub type SourceStream = BoxStream<'static, Result<Bytes, std::io::Error>>;

/// The seam between the upload engine and the bytes it sends — the §2.4
/// "hash of what was actually sent" requirement is *by construction*:
/// the engine computes its running blake3 and the per-part MD5s over the
/// chunks this source yields, and sends exactly those chunks. Production
/// code uses [`FsChunkSource`]; tests interpose wrappers that yield bytes
/// differing from the file to pin that the journal records the sent
/// bytes, not the file.
#[allow(async_fn_in_trait)] // engine-internal seam; no dyn dispatch, same contract as S3Api
pub trait ChunkSource {
    /// Opens `path` positioned at `offset` bytes, yielding the remainder
    /// as a chunk stream. Resume re-hashing opens at 0 and reads the
    /// already-sent ranges through the same seam.
    async fn open(&self, path: &Path, offset: u64) -> Result<SourceStream, std::io::Error>;
}

/// The production [`ChunkSource`]: reads the file at `path` from
/// `offset` via `tokio::fs`.
#[derive(Debug, Clone, Copy, Default)]
pub struct FsChunkSource;

impl ChunkSource for FsChunkSource {
    async fn open(&self, path: &Path, offset: u64) -> Result<SourceStream, std::io::Error> {
        use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
        let mut file = tokio::fs::File::open(path).await?;
        if offset > 0 {
            file.seek(std::io::SeekFrom::Start(offset)).await?;
        }
        let stream = futures::stream::unfold(Some(file), |file| async move {
            let mut file = file?;
            let mut buf = vec![0u8; 64 * 1024];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((Ok(Bytes::from(buf)), Some(file)))
                }
                Err(e) => Some((Err(e), None)),
            }
        });
        Ok(stream.boxed())
    }
}

/// What a successful [`upload_item`] did.
#[derive(Debug, Clone)]
pub struct UploadOutcome {
    /// The item.
    pub relkey: RelKey,
    /// blake3 of exactly the bytes that were sent (== the staged journal
    /// entry's `blake3`).
    pub blake3: Blake3Hex,
    /// Total bytes sent.
    pub size: u64,
    /// The stored object's ETag (single PUT: hex MD5; multipart:
    /// `<md5-of-md5s>-<n>`).
    pub e_tag: String,
    /// Whether the upload went multipart.
    pub multipart: bool,
    /// Staging id of the journal `put` entry committed with the
    /// `verifying → synced` transition.
    pub outbound_id: u64,
    /// The §2.4 completion recheck found the source rewritten while the
    /// upload was in flight: the *old* version was completed, verified
    /// and journaled honestly, and the item was re-marked `dirty` so the
    /// new version uploads next (module docs, "Completion recheck").
    pub source_changed_at_completion: bool,
}

/// Uploads one item per §2.4, reading the source file through
/// [`FsChunkSource`]. See [`upload_item_from`] for the full contract.
pub async fn upload_item(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    relkey: &RelKey,
    source: &Path,
) -> Result<UploadOutcome, TransferError> {
    upload_item_from(db, s3, cfg, relkey, source, &FsChunkSource).await
}

/// Uploads one item per §2.4 (see the module docs for the full state
/// walk), reading bytes through `chunks`.
///
/// Entry state: `queued`, admitted via the `queued → uploading`
/// transition CAS — the single-driver gate (module docs, "Crash recovery
/// and single-driver entry"). A crash-stranded `uploading` item is
/// re-admitted by [`recover_interrupted`] demoting it back to `queued`
/// first (its surviving multipart record is what makes the next pass a
/// resume); a record *still* at `uploading` here means a live concurrent
/// transfer owns the item, and this caller gets the CAS's typed
/// [`StateError::StaleState`] via [`TransferError::State`] without
/// touching the shared bookkeeping.
///
/// On success the item is `synced` with `verified_remote` set, its
/// multipart bookkeeping is cleared, and the journal `put` entry is
/// staged (same transaction as the final transition — [`commit_verified`]).
/// The entry carries `blake3`/`size` of the sent bytes and, per kind:
/// `sem_hash` for sidecars (parsed from the sent bytes), `content_id` +
/// `mtime` for originals (`content_id` == the sent bytes' blake3, §1.2).
pub async fn upload_item_from(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    relkey: &RelKey,
    source: &Path,
    chunks: &impl ChunkSource,
) -> Result<UploadOutcome, TransferError> {
    if cfg.part_size < MIN_PART_SIZE {
        return Err(TransferError::InvalidConfig(format!(
            "part_size {} is below the {MIN_PART_SIZE}-byte S3 minimum for non-final parts",
            cfg.part_size
        )));
    }
    let record = db
        .get_item(relkey)?
        .ok_or_else(|| TransferError::MissingItem {
            relkey: relkey.clone(),
        })?;
    let key = bucket_key_for(relkey, record.kind)?;
    let resume = db.get_upload(relkey)?;

    // Entry: the `queued → uploading` CAS is the single-driver gate.
    // `uploading` is NOT accepted here: recover_interrupted demotes every
    // crash-stranded `uploading` item back to `queued` (keeping its
    // multipart record for the resume), so a record still at `uploading`
    // means a live concurrent transfer owns this item — the CAS fails
    // typed (StaleState) before any shared bookkeeping is touched.
    db.transition(relkey, ItemState::Queued, ItemState::Uploading, |_| {})?;

    // ---- uploading: send the bytes (single PUT or multipart) ----
    let sent = match transfer_object(db, s3, cfg, relkey, &record, &key, source, chunks, resume)
        .await
    {
        Ok(sent) => sent,
        // `AbortedSourceChanged` and the upload-side `SidecarInvalid`
        // already parked the item dirty; every other failure re-queues
        // (`uploading → queued`) with the multipart bookkeeping
        // intact, so the next attempt resumes.
        Err(
            e @ (TransferError::AbortedSourceChanged { .. } | TransferError::SidecarInvalid { .. }),
        ) => return Err(e),
        Err(e) => {
            // The transfer failure stays primary (demote doc).
            let _ = demote(db, relkey, ItemState::Uploading, ItemState::Queued);
            return Err(e);
        }
    };

    // ---- uploading → verifying. The completed upload's bookkeeping is
    // deliberately NOT cleared here but in the verify COMMIT below: a
    // *transient* verify failure (a dropped HEAD) then re-queues with the
    // part records intact, and the retry re-proves the recorded ranges
    // and ADOPTS the completed object (`NoSuchUpload` at Complete, the
    // crash-after-Complete machinery) instead of re-transferring a
    // multi-GB original from scratch. ----
    db.transition(relkey, ItemState::Uploading, ItemState::Verifying, |_| {})?;

    // ---- verifying: HEAD (+ read-back re-hash when the backend failed
    // the digest probe) ----
    if let Err(e) = verify_remote(s3, cfg, relkey, &key, &sent).await {
        return Err(match e {
            corrupt @ TransferError::CorruptRemote { .. } => {
                // The verify outcome stays primary (demote doc). The
                // terminal outcome also clears the bookkeeping: Complete
                // consumed the upload id, so nothing on the backend can
                // ever resume it (best effort — a leftover row is swept
                // by the §2.4 hygiene).
                let _ = demote(db, relkey, ItemState::Verifying, ItemState::CorruptRemote);
                let _ = db.with_txn(|t| t.clear_upload(relkey));
                corrupt
            }
            other => {
                // Transient: re-queued with the multipart bookkeeping
                // intact (see the uploading → verifying comment) so the
                // retry is O(re-hash), never a re-transfer.
                let _ = demote(db, relkey, ItemState::Verifying, ItemState::Queued);
                other
            }
        });
    }

    // ---- verifying → synced + journal staging, one transaction ----
    let fallback_ts = server_ts_estimate(db)?;
    let (sem, badges) = match sent.sidecar {
        Some((sem, badges)) => (Some(sem), badges),
        None => (None, crate::semhash::SidecarBadges::default()),
    };
    let kind = record.kind;
    let blake3 = sent.blake3.clone();
    let size = sent.size;
    let content_id = (kind == Kind::Original).then(|| ContentId::from_blake3(&blake3));
    let mtime = (kind == Kind::Original).then_some(sent.mtime_unix);
    let device = db.device_id().clone();
    // §2.6 "one admitted upload = one version" promotion seam (engine
    // unit): when queue admission snapshotted an intent
    // (`admitted_vv`/`head_ts`), the staged entry advertises EXACTLY that
    // admitted `(vv, ts)` — never the record's possibly conflict-merged
    // vv, which can carry components this version does not descend from —
    // and the same commit promotes the record: `vv` ← elementwise max of
    // record vv and the snapshot, snapshot cleared. The snapshot crosses
    // from `mutate` to `build_entry` through a cell because `build_entry`
    // sees the already-promoted record. Records without an intent (the
    // landed pre-admission lanes) keep the landed behavior: entry vv =
    // record vv, entry ts = the server-time estimate.
    let admitted_snapshot: std::cell::RefCell<(Option<VersionVector>, Option<i64>)> =
        std::cell::RefCell::new((None, None));
    let outbound_id = match commit_verified(
        db,
        relkey,
        |r| {
            let admitted = r.admitted_vv.take();
            if let Some(vv) = &admitted {
                r.vv.merge(vv);
            }
            // The entry's ts is the ADMISSION freeze (`admitted_ts`),
            // not the record's head_ts: a converged twin applied
            // mid-flight legitimately moves head_ts to the resolved
            // identity, and publishing that foreign ts would break "one
            // admitted upload = one (vv, ts) identity" (review round 0).
            // Records without the field (pre-field rows) fall back to
            // head_ts, the pre-field behavior.
            let frozen_ts = r.admitted_ts.take().or(r.head_ts);
            *admitted_snapshot.borrow_mut() = (admitted, frozen_ts);
            // If the uploaded original's byte identity changed from a PREVIOUS
            // identity `r` tracked (e.g. a mid-upload rewrite that bypassed a
            // fresh `notify_local_change`), drop stale dimensions before
            // installing the new hash and content_id. A fresh first-time upload
            // (`r.content_id == None && r.blake3 == None`) keeps any dimensions
            // the import path already measured on `r`.
            let had_different_identity = match (&r.content_id, &r.blake3) {
                (Some(prev_cid), _) => Some(prev_cid) != content_id.as_ref(),
                (None, Some(prev_b3)) => prev_b3 != &blake3,
                (None, None) => false,
            };
            if kind == Kind::Original && had_different_identity {
                r.w = None;
                r.h = None;
            }
            r.blake3 = Some(blake3.clone());
            r.size = size;
            if sem.is_some() {
                r.sem_hash = sem.clone();
                // The §2.2 badges follow the PUBLISHED document exactly
                // (parsed from the sent bytes): an edit-then-revert
                // leaves the intake's badge refresh describing the
                // detour, and the commit is where the record starts
                // naming this version (review round 0, found by the
                // in-flight-window scenario's state-equivalence check).
                r.rating = badges.rating;
                r.color_label = badges.color_label.clone();
            }
            if content_id.is_some() {
                r.content_id = content_id.clone();
            }
        },
        |r| {
            // §2.7 refusal (review round 0): a record soft-deleted while
            // this upload was in flight must journal NOTHING — its
            // intent was withdrawn, and the vv fallback below would
            // stage a put at the del-bumped record vv.
            if r.deleted {
                return Err(TransferError::DeletedMidUpload {
                    relkey: relkey.clone(),
                });
            }
            let (admitted, frozen_ts) = std::mem::take(&mut *admitted_snapshot.borrow_mut());
            Ok(JournalEntry {
                v: JOURNAL_VERSION,
                seq: 0,
                ts: frozen_ts.unwrap_or(fallback_ts),
                device: device.clone(),
                op: Op::Put,
                kind,
                key: key.clone(),
                vv: admitted.unwrap_or_else(|| r.vv.clone()),
                size: Some(size),
                blake3: Some(blake3.clone()),
                sem_hash: sem.clone(),
                // §2.2: sidecar entries carry the badge fields so the
                // grid can render before the sidecar bytes download
                // (§3.5) — extracted from exactly the sent bytes.
                rating: badges.rating,
                color_label: badges.color_label.clone(),
                content_id: content_id.clone(),
                // Measured dimensions travel on original entries when
                // the import unit has recorded them (§2.2).
                w: (kind == Kind::Original).then_some(r.w).flatten(),
                h: (kind == Kind::Original).then_some(r.h).flatten(),
                mtime,
                from_key: None,
            })
        },
    ) {
        Ok(id) => id,
        Err(e) => {
            // The whole commit rolled back: the item is still
            // `verifying`; re-queue it so the next pass retries. The
            // commit failure stays primary (demote doc).
            let _ = demote(db, relkey, ItemState::Verifying, ItemState::Queued);
            return Err(e);
        }
    };

    // ---- §2.4 completion recheck (module docs): a source rewritten
    // mid-upload means the *old* version was just journaled honestly and
    // the new one is un-backed-up — re-mark dirty so it uploads next. A
    // stat failure reads as "cannot prove unchanged" and also re-marks
    // (the upload path will surface a real I/O problem loudly). Best
    // effort CAS: a concurrent writer that already moved the item off
    // `synced` owns its state now.
    let source_changed_at_completion = match tokio::fs::metadata(source).await {
        Ok(meta) => meta.len() != sent.size || file_mtime_unix_ns(&meta) != sent.mtime_unix_ns,
        Err(_) => true,
    };
    if source_changed_at_completion {
        // No primary error exists on this success path, so a real state
        // store failure here (anything but the tolerated CAS loss) must
        // surface rather than silently leave the rewritten item `synced`.
        demote(db, relkey, ItemState::Synced, ItemState::Dirty)?;
    }

    Ok(UploadOutcome {
        relkey: relkey.clone(),
        blake3,
        size,
        e_tag: sent.e_tag,
        multipart: sent.multipart,
        outbound_id,
        source_changed_at_completion,
    })
}

/// What the `uploading` phase produced (the §2.4 facts the verify and
/// commit phases run on).
struct SentObject {
    /// Running blake3 over exactly the bytes that were sent.
    blake3: Blake3Hex,
    /// Total bytes sent.
    size: u64,
    /// The stored object's ETag.
    e_tag: String,
    /// Whether the object went multipart.
    multipart: bool,
    /// Hex MD5 of a single-PUT body (`verifying` compares it to the HEAD
    /// ETag on a digest-verifying backend); `None` for multipart.
    md5_hex: Option<String>,
    /// Sidecars only: the journal `sem_hash` and §2.2 badge fields,
    /// parse-validated from exactly the sent bytes **before** the object
    /// was stored (see [`TransferError::SidecarInvalid`]).
    sidecar: Option<(SemHash, crate::semhash::SidecarBadges)>,
    /// Source mtime (unix seconds) captured when the transfer began.
    mtime_unix: i64,
    /// Source mtime (unix nanoseconds) captured when the transfer began —
    /// the §2.4 completion-recheck baseline.
    mtime_unix_ns: i64,
}

/// The `uploading` phase: single buffered PUT below the threshold,
/// multipart (fresh or resumed) otherwise. State edges are the caller's
/// job except the §2.4 mid-resume source-change abort, which re-marks the
/// item `dirty` itself (its terminal state differs from every other
/// failure).
#[allow(clippy::too_many_arguments)] // internal seam of one state walk
async fn transfer_object(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    relkey: &RelKey,
    record: &ItemRecord,
    key: &str,
    source: &Path,
    chunks: &impl ChunkSource,
    resume: Option<MultipartUploadState>,
) -> Result<SentObject, TransferError> {
    let meta = tokio::fs::metadata(source)
        .await
        .map_err(|e| io_err(source, e))?;
    let size = meta.len();
    let mtime_unix_ns = file_mtime_unix_ns(&meta);
    let mtime_unix = mtime_unix_ns.div_euclid(1_000_000_000);
    let keep_bytes = record.kind == Kind::Sidecar;

    if resume.is_none() && size < cfg.multipart_threshold {
        // --- single buffered PUT with Content-MD5 (signed payload) ---
        let body = read_range(chunks, source, 0, size).await?;
        // A sidecar is parse-validated BEFORE anything is stored: an
        // invalid one is never uploaded at all (see the variant doc).
        let sidecar = if keep_bytes {
            match parse_sidecar(&body) {
                Ok(sidecar) => Some(sidecar),
                Err(source) => return Err(park_sidecar_invalid(db, relkey, source)?),
            }
        } else {
            None
        };
        let digest = Md5::digest(&body);
        let md5_hex = hex::encode(digest);
        let blake3 = Blake3Hex::from_bytes(&body);
        let opts = PutObjectOptions {
            content_md5: Some(b64(digest)),
            ..PutObjectOptions::default()
        };
        let bytes = Bytes::from(body);
        let out = s3
            .put_object(&cfg.bucket, key, bytes.clone(), &opts)
            .await?;
        // ETag == md5hex (§2.4). NOTE the gate is a proxy: the digest
        // probe tests Content-MD5 *rejection* only, never the ETag shape
        // — digest verification and MD5-shaped ETags are independent
        // backend properties. The convention is proven by the §8 harness
        // on Garage/MinIO and *assumed* elsewhere; a verifying backend
        // with non-MD5 ETags (SSE-KMS/SSE-C, some gateways) fails here
        // typed and re-queues — a visible fail-safe livelock, never
        // corruption. A non-verifying backend skips this and is caught
        // by the read-back re-hash instead.
        if cfg.backend.digest_rejection_works && out.e_tag != md5_hex {
            return Err(TransferError::EtagMismatch {
                relkey: relkey.clone(),
                expected: md5_hex,
                actual: out.e_tag,
            });
        }
        return Ok(SentObject {
            blake3,
            size,
            e_tag: out.e_tag,
            multipart: false,
            md5_hex: Some(md5_hex),
            sidecar,
            mtime_unix,
            mtime_unix_ns,
        });
    }

    // --- multipart ---
    let resuming = resume.is_some();
    // The 10,000-part S3 cap is a static property of (size, part_size):
    // checked BEFORE CreateMultipartUpload so an oversized object errors
    // without creating a backend upload or a durable record — it can
    // never heal by retrying, and the pump parks `InvalidConfig` rather
    // than re-queueing it (review finding, round 4).
    {
        let planned_part_size = resume
            .as_ref()
            .map(|u| u.part_size)
            .unwrap_or(cfg.part_size)
            .max(1);
        let planned_parts = size.div_ceil(planned_part_size).max(1);
        if planned_parts > 10_000 {
            return Err(TransferError::InvalidConfig(format!(
                "{size}-byte object needs {planned_parts} parts of {planned_part_size}; \
                 S3 allows at most 10000"
            )));
        }
    }
    let upload = match resume {
        Some(up) => {
            // §2.4 mid-resume source-change recheck: size + mtime against
            // the facts captured when the upload was CREATED (never the
            // item record's `size`/`mtime_unix_ns`, which per the §2.6
            // coordination note keep naming the last *published* version
            // while a newer one is in flight). A change here means the
            // un-sent parts of the *old* version are no longer obtainable:
            // abort + re-mark dirty (see the module docs for why this
            // differs from the detected-at-completion rule).
            if size != up.size || mtime_unix_ns != up.mtime_unix_ns {
                return Err(abort_source_changed(db, s3, cfg, relkey, key, &up.upload_id).await?);
            }
            up
        }
        None => {
            let created = s3
                .create_multipart_upload(&cfg.bucket, key, &PutObjectOptions::default())
                .await?;
            let up = MultipartUploadState {
                upload_id: created.upload_id,
                part_size: cfg.part_size,
                started_unix: now_unix(),
                // The resume source-change baseline (see above).
                size,
                mtime_unix_ns,
            };
            // Persisted BEFORE the first part (§2.4): whatever survives a
            // crash from here on is resumable.
            db.set_upload(relkey, &up)?;
            up
        }
    };

    let part_size = upload.part_size.max(1);
    let part_count = size.div_ceil(part_size).max(1);
    let recorded: BTreeMap<u32, UploadPart> = db.upload_parts(relkey)?.into_iter().collect();
    // ListParts, opportunistically (resume only): a part is trusted as
    // done only when its durable record exists AND the backend lists it
    // with the recorded ETag. A failed listing falls back to the records
    // (a NoSuchUpload here is NOT proof the upload is gone — transport
    // failures land here too; the Complete/part paths below handle a
    // genuinely gone upload typed).
    let listed: Option<BTreeMap<u32, String>> = if resuming {
        list_all_parts(s3, &cfg.bucket, key, &upload.upload_id)
            .await
            .ok()
    } else {
        None
    };

    let mut hasher = blake3::Hasher::new();
    let mut sidecar_bytes: Option<Vec<u8>> = keep_bytes.then(Vec::new);
    let mut completed: Vec<CompletedPart> = Vec::with_capacity(part_count as usize);
    let mut uploaded_this_pass = 0u32;
    for part_no in 1..=part_count as u32 {
        let offset = u64::from(part_no - 1) * part_size;
        let len = part_size.min(size - offset);
        let done = recorded.get(&part_no).filter(|rec| match &listed {
            Some(parts) => parts.get(&part_no).is_some_and(|etag| *etag == rec.etag),
            None => true,
        });
        // The journal blake3 hashes exactly the sent bytes, in order —
        // already-sent ranges are re-read from the (unchanged) source
        // through the same chunk seam, un-sent ranges are read once and
        // sent as exactly the hashed bytes.
        let buf = read_range(chunks, source, offset, len).await?;
        if let Some(rec) = done {
            // The re-read range must still be the bytes the backend holds:
            // its MD5 is compared against the part's persisted `md5_b64`.
            // This is what catches a rewrite that preserved size AND mtime
            // (coarse-mtime filesystems, mtime-restoring tools) — without
            // it, the journal would advertise a blake3 matching no stored
            // object anywhere (§2.4 "hash of what was actually sent").
            if b64(Md5::digest(&buf)) != rec.md5_b64 {
                return Err(
                    abort_source_changed(db, s3, cfg, relkey, key, &upload.upload_id).await?,
                );
            }
            hasher.update(&buf);
            if let Some(acc) = sidecar_bytes.as_mut() {
                acc.extend_from_slice(&buf);
            }
            completed.push(CompletedPart {
                part_number: part_no,
                e_tag: rec.etag.clone(),
            });
            continue;
        }
        hasher.update(&buf);
        if let Some(acc) = sidecar_bytes.as_mut() {
            acc.extend_from_slice(&buf);
        }
        let digest = Md5::digest(&buf);
        let md5_b64 = b64(digest);
        let body = Bytes::from(buf);
        let out = match s3
            .upload_part(
                &cfg.bucket,
                key,
                &upload.upload_id,
                part_no,
                PartBody::from(body.clone()),
                Some(&md5_b64),
            )
            .await
        {
            Ok(out) => out,
            Err(first) if first.is_digest_rejection() => {
                // §2.4: the rejected part is retried exactly once (same
                // buffered bytes, same MD5 — the hash is NOT re-fed).
                match s3
                    .upload_part(
                        &cfg.bucket,
                        key,
                        &upload.upload_id,
                        part_no,
                        PartBody::from(body.clone()),
                        Some(&md5_b64),
                    )
                    .await
                {
                    Ok(out) => out,
                    Err(second) if second.is_digest_rejection() => {
                        return Err(TransferError::DigestRejected {
                            relkey: relkey.clone(),
                            part_number: part_no,
                        });
                    }
                    Err(second) => return Err(second.into()),
                }
            }
            Err(first) if is_no_such_upload(&first) => {
                // The backend no longer knows this upload id (swept by
                // another party): retrying it next pass can never succeed.
                // Clear the record so the requeued item restarts cleanly.
                db.with_txn(|t| t.clear_upload(relkey))?;
                return Err(first.into());
            }
            Err(first) => return Err(first.into()),
        };
        uploaded_this_pass += 1;
        // {part_no, etag, md5} persisted AFTER the part completed and
        // BEFORE the next part starts (§2.4; the crash suite SIGKILLs
        // between exactly these points).
        db.record_upload_part(
            relkey,
            part_no,
            &UploadPart {
                etag: out.e_tag.clone(),
                md5_b64,
            },
        )?;
        completed.push(CompletedPart {
            part_number: part_no,
            e_tag: out.e_tag,
        });
    }
    // A multipart sidecar is parse-validated BEFORE Complete: an invalid
    // one aborts the upload, so no unjournaled garbage object ever lands
    // (the parts alone are not an object until Complete).
    let sidecar = match sidecar_bytes {
        Some(bytes) => match parse_sidecar(&bytes) {
            Ok(sidecar) => Some(sidecar),
            Err(source) => {
                abort_upload_tolerant(s3, cfg, key, &upload.upload_id).await?;
                db.with_txn(|t| t.clear_upload(relkey))?;
                return Err(park_sidecar_invalid(db, relkey, source)?);
            }
        },
        None => None,
    };
    let blake3 = Blake3Hex::from_hash(&hasher.finalize());
    let e_tag = match s3
        .complete_multipart_upload(&cfg.bucket, key, &upload.upload_id, &completed)
        .await
    {
        Ok(done) => done.e_tag,
        Err(e) if is_no_such_upload(&e) => {
            // The upload id is definitively dead. Two cases:
            //
            // The crash-after-Complete signature — a resume in which every
            // part was already recorded (nothing re-uploaded this pass) —
            // means a previous run *may* have completed the upload and
            // died before clearing the bookkeeping. The stored object is
            // adopted only when it is provably OUR completed upload:
            // HEAD's `content_length` must equal the size whose ranges
            // were just re-read and MD5-verified against the recorded
            // parts (so `hasher` honestly names its bytes), AND the
            // stored ETag must equal the multipart ETag derivable from
            // exactly those recorded part MD5s. Size alone is not proof —
            // relkeys map to shared bucket keys (§1.2), so after our id
            // was swept (the §2.4 hygiene is cross-device by design) a
            // sibling may have stored a same-size different-content
            // version at this key, and adopting it would journal a blake3
            // no stored object has (§2.1.5 violation; every downloader
            // would condemn the intact remote as corrupt).
            //
            // Anything else (the id was swept out from under us — some
            // backends accept the parts and only fail at Complete; or the
            // stored object is not ours): the upload is unfinishable, so
            // the record is cleared and the requeued item restarts
            // cleanly instead of retrying a dead id forever.
            if resuming && uploaded_this_pass == 0 {
                if let Ok(head) = s3.head_object(&cfg.bucket, key).await {
                    let ours = head.content_length == size
                        && multipart_etag_from_parts(&recorded, part_count as u32)
                            .is_some_and(|etag| etag == head.e_tag);
                    if ours {
                        return Ok(SentObject {
                            blake3,
                            size,
                            e_tag: head.e_tag,
                            multipart: true,
                            md5_hex: None,
                            sidecar,
                            mtime_unix,
                            mtime_unix_ns,
                        });
                    }
                }
            }
            db.with_txn(|t| t.clear_upload(relkey))?;
            return Err(e.into());
        }
        Err(e) => return Err(e.into()),
    };
    Ok(SentObject {
        blake3,
        size,
        e_tag,
        multipart: true,
        md5_hex: None,
        sidecar,
        mtime_unix,
        mtime_unix_ns,
    })
}

/// Parse-validates sidecar bytes (§2.5 parser), returning the journal
/// facts they carry.
fn parse_sidecar(bytes: &[u8]) -> Result<(SemHash, crate::semhash::SidecarBadges), SemHashError> {
    Ok((sem_hash(bytes)?, sidecar_badges(bytes)?))
}

/// The upload-side invalid-sidecar exit: park the item
/// `uploading → dirty` (retrying an unchanged invalid sidecar can never
/// succeed; the next local change re-admits it) and hand back the typed
/// [`TransferError::SidecarInvalid`].
fn park_sidecar_invalid(
    db: &SyncDb,
    relkey: &RelKey,
    source: SemHashError,
) -> Result<TransferError, TransferError> {
    park_dirty_withdrawing_intent(db, relkey, ItemState::Uploading)?;
    Ok(TransferError::SidecarInvalid {
        relkey: relkey.clone(),
        source,
    })
}

/// The single demotion lane into `dirty` (§2.4 "upload abandoned"),
/// shared by every `uploading → dirty` site: the admission intent
/// (`admitted_vv`/`admitted_ts`) is **withdrawn in the same transition**
/// (review round 0). A Dirty record carrying a stale intent read as a
/// committed head to the §2.6 apply rule, so a losing concurrent remote
/// merged into `record.vv` and the NEXT admission minted a false
/// descendant of a version this device never saw — publishing which
/// destroys the other branch fleet-wide with no loser copy. (The engine's
/// apply gate now also treats `Dirty` as uncommitted regardless of a
/// leftover intent — defense in depth; the withdrawn, never-published
/// vv component is simply re-minted by the next admission.)
fn park_dirty_withdrawing_intent(
    db: &SyncDb,
    relkey: &RelKey,
    from: ItemState,
) -> Result<(), TransferError> {
    db.with_txn(|t| {
        t.transition(relkey, from, ItemState::Dirty, |r| {
            r.admitted_vv = None;
            r.admitted_ts = None;
        })?;
        Ok(())
    })?;
    Ok(())
}

/// The S3 multipart ETag the backend must report for an object completed
/// from exactly these recorded parts: `hex(md5(concat(part md5 bytes)))-
/// <n>` (the AWS/Garage/MinIO convention the §8 harness validates, like
/// the single-PUT `ETag == md5hex` convention). `None` when any of parts
/// `1..=part_count` lacks a record or its persisted `md5_b64` does not
/// decode — the caller must then treat the stored object as not provably
/// ours.
fn multipart_etag_from_parts(
    recorded: &BTreeMap<u32, UploadPart>,
    part_count: u32,
) -> Option<String> {
    let mut concat = Vec::with_capacity(16 * part_count as usize);
    for part_no in 1..=part_count {
        let md5_b64 = &recorded.get(&part_no)?.md5_b64;
        let digest = base64::engine::general_purpose::STANDARD
            .decode(md5_b64)
            .ok()?;
        if digest.len() != 16 {
            return None;
        }
        concat.extend_from_slice(&digest);
    }
    Some(format!(
        "{}-{part_count}",
        hex::encode(Md5::digest(&concat))
    ))
}

/// `true` when `e` is the backend saying the multipart upload id no
/// longer exists (`NoSuchUpload`).
fn is_no_such_upload(e: &S3Error) -> bool {
    e.code() == Some(&S3ErrorCode::NoSuchUpload)
}

/// Aborts `upload_id`, treating a backend that no longer knows it
/// (already aborted/completed elsewhere) as success.
async fn abort_upload_tolerant(
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    key: &str,
    upload_id: &str,
) -> Result<(), TransferError> {
    match s3.abort_multipart_upload(&cfg.bucket, key, upload_id).await {
        Ok(()) => Ok(()),
        Err(e) if is_no_such_upload(&e) || e.is_no_such_key() => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// The mid-resume source-change exit: abort the backend upload
/// (tolerating one already gone), clear the multipart bookkeeping and
/// re-mark the item `dirty` in one transaction, and hand back the typed
/// [`TransferError::AbortedSourceChanged`].
async fn abort_source_changed(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    relkey: &RelKey,
    key: &str,
    upload_id: &str,
) -> Result<TransferError, TransferError> {
    abort_upload_tolerant(s3, cfg, key, upload_id).await?;
    db.with_txn(|t| {
        t.clear_upload(relkey)?;
        t.transition(relkey, ItemState::Uploading, ItemState::Dirty, |r| {
            // Withdraw the admission intent with the demotion (review
            // round 0; see park_dirty_withdrawing_intent).
            r.admitted_vv = None;
            r.admitted_ts = None;
        })?;
        Ok(())
    })?;
    Ok(TransferError::AbortedSourceChanged {
        relkey: relkey.clone(),
    })
}

/// The `verifying` step (§2.4): HEAD + size check; single-PUT ETag == MD5
/// on a digest-verifying backend; full GET re-hash when the backend
/// failed the probe (`requires_readback_verify`). A content disagreement
/// is [`TransferError::CorruptRemote`]; a transport failure is the
/// underlying error (retryable).
async fn verify_remote(
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    relkey: &RelKey,
    key: &str,
    sent: &SentObject,
) -> Result<(), TransferError> {
    let head = s3.head_object(&cfg.bucket, key).await?;
    if head.content_length != sent.size {
        return Err(TransferError::CorruptRemote {
            relkey: relkey.clone(),
            detail: format!(
                "stored size {} != sent size {}",
                head.content_length, sent.size
            ),
        });
    }
    if cfg.backend.digest_rejection_works {
        // Parts (multipart) were server-MD5-verified at receipt; a single
        // PUT's stored ETag must still equal our MD5, and a multipart
        // object's stored ETag must still equal what Complete returned —
        // a different ETag means the key no longer holds the object we
        // verified part-by-part (e.g. a sibling device replaced the
        // shared key between Complete and here), and journaling our
        // blake3 against it would poison every downloader (§2.1.5).
        if let Some(md5_hex) = &sent.md5_hex {
            if head.e_tag != *md5_hex {
                return Err(TransferError::CorruptRemote {
                    relkey: relkey.clone(),
                    detail: format!("stored ETag {} != sent MD5 {md5_hex}", head.e_tag),
                });
            }
        } else if head.e_tag != sent.e_tag {
            // Known false-positive window (review finding, round 3): the
            // §2.4 corrupt_remote repair has a sibling device re-upload
            // byte-identical content ("same vv, same blake3 target ...
            // idempotent"), and such a re-PUT — a single PUT, or a
            // multipart with a different part size — stores the SAME
            // bytes under a different ETag shape. Landing between our
            // Complete and this HEAD, it flips this item to
            // corrupt_remote although local and remote agree bit for
            // bit. Tolerated deliberately: it is recoverable via the
            // CorruptRemote → Queued repair edge and never loses data,
            // while trusting "different ETag, same size" here would wave
            // through exactly the shape of a genuine mid-window
            // replacement (a §2.1.5-poisoning different-content PUT)
            // this check exists to catch. A follow-up may demote the
            // same-size case to `queued` and let resume/adoption or the
            // read-back decide instead.
            return Err(TransferError::CorruptRemote {
                relkey: relkey.clone(),
                detail: format!(
                    "stored ETag {} != completed upload ETag {}",
                    head.e_tag, sent.e_tag
                ),
            });
        }
    } else {
        // requires_readback_verify: full GET re-hash against the streamed
        // hash of what was sent.
        let out = s3.get_object(&cfg.bucket, key, None).await?;
        let mut hasher = blake3::Hasher::new();
        let mut body = out.body;
        while let Some(chunk) = body.try_next().await? {
            hasher.update(&chunk);
        }
        let actual = Blake3Hex::from_hash(&hasher.finalize());
        if actual != sent.blake3 {
            return Err(TransferError::CorruptRemote {
                relkey: relkey.clone(),
                detail: format!("read-back blake3 {actual} != sent blake3 {}", sent.blake3),
            });
        }
    }
    Ok(())
}

/// Every part of `upload_id`, across all `ListParts` pages.
async fn list_all_parts(
    s3: &impl S3TransferApi,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<BTreeMap<u32, String>, S3Error> {
    let mut out = BTreeMap::new();
    let mut request = ListPartsRequest::default();
    loop {
        let page = s3.list_parts(bucket, key, upload_id, &request).await?;
        for part in page.parts {
            out.insert(part.part_number, part.e_tag);
        }
        if !page.is_truncated || page.next_part_number_marker.is_none() {
            break;
        }
        request.part_number_marker = page.next_part_number_marker;
    }
    Ok(out)
}

/// The atomic tail of the §2.4 upload: in **one** committed state
/// transaction, CAS the item `verifying → synced` (setting
/// `verified_remote`, then applying `mutate` — e.g. recording the sent
/// `blake3`/`size` on the record), build the journal entry from the
/// about-to-be-committed record, stage it via
/// [`crate::publisher::enqueue_entry_in`], and clear the upload's
/// multipart bookkeeping (kept alive until here so a transient verify
/// failure resumes by adoption instead of re-transferring). Returns the
/// staging id.
///
/// Atomicity contract (§2.1.5 "verify → journal entry → local commit",
/// pinned by the panic/error-injection tests): if `build_entry` returns
/// `Err` **or panics**, or staging fails (foreign device, oversized
/// entry), the transaction aborts and *neither* the transition nor the
/// staged entry survives — a crash between verify and journal-enqueue
/// can never produce a `synced` item whose entry was lost.
pub fn commit_verified(
    db: &SyncDb,
    relkey: &RelKey,
    mutate: impl FnOnce(&mut ItemRecord),
    build_entry: impl FnOnce(&ItemRecord) -> Result<JournalEntry, TransferError>,
) -> Result<u64, TransferError> {
    db.with_txn_err::<u64, TransferError>(|t| {
        let record = t.transition(relkey, ItemState::Verifying, ItemState::Synced, |r| {
            r.verified_remote = true;
            // `attested` means "an attest entry covers the CURRENT
            // version" (§3.5 eviction gate). This commit records a new
            // version's blake3, so any flag set for the superseded
            // version is stale here — cleared before `mutate`, which may
            // legitimately re-set it if the caller attests in-line.
            r.attested = false;
            mutate(r);
        })?;
        t.clear_upload(relkey)?;
        let entry = build_entry(&record)?;
        Ok(enqueue_entry_in(t, db.device_id(), &entry)?)
    })
}

/// What [`abort_stale_uploads`] cleaned up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StaleUploadReport {
    /// Our own multipart records older than `max_age` that were aborted
    /// on the backend and cleared locally: `(relkey, upload_id)`.
    pub aborted_own: Vec<(RelKey, String)>,
    /// Backend-listed uploads targeting a key **we hold a multipart
    /// record for**, under a *different* `upload_id`, whose `Initiated`
    /// timestamp proves them older than `max_age` (abandoned orphans of a
    /// restart that re-created the upload): `(bucket_key, upload_id)`.
    pub aborted_orphans: Vec<(String, String)>,
    /// Aged-out `uploads`-table rows whose item record no longer exists:
    /// the backend upload was aborted best-effort under both candidate
    /// bucket keys and the local row cleared, so neither the row nor the
    /// backend upload leaks forever: `(relkey, upload_id)`.
    pub cleared_recordless: Vec<(RelKey, String)>,
    /// Backend failures the sweep tolerated and continued past:
    /// `(context, rendered error)`, where context is the own row's
    /// relkey (items 1), the orphan's bucket key (item 2), or the bucket
    /// name (a failed `ListMultipartUploads` page, which ends the orphan
    /// scan early). Everything the failure touched is left intact for a
    /// later sweep — one dropped request no longer discards the whole
    /// report. Only state-store failures abort the sweep with `Err`.
    pub errors: Vec<(String, String)>,
}

/// §2.4 stale-upload hygiene.
///
/// 1. Every `uploads`-table record with `started_unix + max_age_secs <=
///    now_unix` is aborted on the backend (`AbortMultipartUpload`), its
///    local record and part records cleared, and — when the item sits in
///    `uploading` — the item re-marked `dirty` (`uploading → dirty`, the
///    §2.4 "upload abandoned" edge). A record still fresh is untouched.
///    An aged row whose **item record is missing** (a legitimate delete
///    raced the upload, or corruption recovery removed the item) cannot
///    derive its one bucket key, so the abort is issued best-effort under
///    both candidate keys (library/sidecar; abort is addressed by
///    `(key, upload_id)`, so a wrong-key attempt is a tolerated
///    `NoSuchUpload`, never someone else's upload) and the row cleared —
///    reported in [`StaleUploadReport::cleared_recordless`].
/// 2. `ListMultipartUploads` (paged) is scanned for **own-key orphans**:
///    uploads whose key corresponds to one of our `uploads`-table relkeys
///    but whose `upload_id` differs from the recorded one. An orphan is
///    aborted only when its `Initiated` timestamp proves it older than
///    `max_age_secs` — age-gated exactly like the own-record path,
///    because "a different id on our key" does **not** mean abandoned:
///    relkeys map to *shared* bucket keys (§1.2), so a sibling device may
///    be live-uploading the same key right now (duplicate import, the
///    §2.4 corrupt-remote repair), and this engine's own pump may have
///    re-created the upload between the table snapshot and this page. An
///    orphan whose age cannot be proven (missing/unparseable
///    `Initiated`) is left alone. Uploads on keys we hold no record for
///    are another device's business and are also left alone; the
///    cross-device sweep is the worker's job (later unit).
///
/// Like [`recover_interrupted`], this sweep assumes the §5.1
/// single-supervisor exclusion and **must not race a live pump** over the
/// same store: `started_unix` is the upload's *creation* time and
/// survives resumes, so item 1 would reap a sufficiently old upload out
/// from under a live in-flight driver (which then fails `NoSuchUpload`,
/// clears, and restarts — safe but wasteful), and the `uploading → dirty`
/// demote could race that driver's own transitions. Run it between pump
/// passes.
///
/// Partial failure: a backend request that fails mid-sweep is recorded in
/// [`StaleUploadReport::errors`] (leaving what it was about to touch
/// intact for a later sweep) and the sweep continues, so the report of
/// everything already cleaned is never discarded. Only state-store
/// failures return `Err`.
pub async fn abort_stale_uploads(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    max_age_secs: i64,
    now_unix: i64,
) -> Result<StaleUploadReport, TransferError> {
    let aged = |start: i64| start.saturating_add(max_age_secs) <= now_unix;
    let mut report = StaleUploadReport::default();
    // Our uploads table is the orphan-matching key set regardless of age
    // (the age gate below is per-orphan, on the backend's Initiated).
    let mut own_keys: BTreeMap<String, String> = BTreeMap::new();
    for (relkey, upload) in db.iter_uploads()? {
        let Some(record) = db.get_item(&relkey)? else {
            // No item record: the one true bucket key is underivable. An
            // aged row is still cleaned up (doc item 1); a fresh one is
            // left for the item/delete machinery to settle first.
            if aged(upload.started_unix) {
                let mut failed = false;
                for key in [library_key(&relkey), sidecar_key(&relkey)] {
                    if let Err(e) = abort_upload_tolerant(s3, cfg, &key, &upload.upload_id).await {
                        report
                            .errors
                            .push((relkey.as_str().to_string(), e.to_string()));
                        failed = true;
                        break;
                    }
                }
                if failed {
                    continue; // row left intact for a later sweep
                }
                db.with_txn(|t| t.clear_upload(&relkey))?;
                report.cleared_recordless.push((relkey, upload.upload_id));
            }
            continue;
        };
        let key = bucket_key_for(&relkey, record.kind)?;
        own_keys.insert(key.clone(), upload.upload_id.clone());
        if !aged(upload.started_unix) {
            continue; // still fresh
        }
        // Aged out: abort on the backend, clear locally, and — when the
        // item still sits in `uploading` — re-mark it dirty (§2.4 "upload
        // abandoned"). A backend that no longer knows the upload id
        // (already aborted/completed elsewhere) is treated as done. A
        // *failing* abort leaves the row (and item) fully intact for a
        // later sweep and is reported, never propagated (doc, "Partial
        // failure").
        if let Err(e) = abort_upload_tolerant(s3, cfg, &key, &upload.upload_id).await {
            report
                .errors
                .push((relkey.as_str().to_string(), e.to_string()));
            continue;
        }
        db.with_txn(|t| {
            t.clear_upload(&relkey)?;
            Ok(())
        })?;
        if record.state == ItemState::Uploading {
            // Tolerate a lost CAS like `demote` (a live driver owns it).
            match park_dirty_withdrawing_intent(db, &relkey, ItemState::Uploading) {
                Ok(()) | Err(TransferError::State(StateError::StaleState { .. })) => {}
                Err(e) => return Err(e),
            }
        }
        report.aborted_own.push((relkey, upload.upload_id));
    }

    // Backend scan for own-key orphans (paged), age-gated on Initiated
    // (doc item 2). Uploads on keys we hold no record for are another
    // device's business (§1.2) and are left alone.
    let mut request = ListMultipartUploadsRequest::default();
    loop {
        let page = match s3.list_multipart_uploads(&cfg.bucket, &request).await {
            Ok(page) => page,
            Err(e) => {
                // A failed listing ends the orphan scan early but never
                // discards what items 1-2 already cleaned (doc, "Partial
                // failure").
                report.errors.push((cfg.bucket.clone(), e.to_string()));
                break;
            }
        };
        for upload in page.uploads {
            let orphan = own_keys
                .get(&upload.key)
                .is_some_and(|ours| *ours != upload.upload_id);
            let provably_aged = upload
                .initiated
                .as_deref()
                .and_then(initiated_unix)
                .is_some_and(aged);
            if orphan && provably_aged {
                match abort_upload_tolerant(s3, cfg, &upload.key, &upload.upload_id).await {
                    Ok(()) => report.aborted_orphans.push((upload.key, upload.upload_id)),
                    Err(e) => report.errors.push((upload.key, e.to_string())),
                }
            }
        }
        if !page.is_truncated || page.next_key_marker.is_none() {
            break;
        }
        request.key_marker = page.next_key_marker;
        request.upload_id_marker = page.next_upload_id_marker;
    }
    Ok(report)
}

/// Parses a `ListMultipartUploads` `Initiated` timestamp (RFC 3339) to
/// unix seconds. `None` when absent/unparseable — the caller treats that
/// as "age unprovable" and leaves the upload alone.
fn initiated_unix(initiated: &str) -> Option<i64> {
    time::OffsetDateTime::parse(initiated, &time::format_description::well_known::Rfc3339)
        .ok()
        .map(|t| t.unix_timestamp())
}

/// What [`recover_interrupted`] re-drove.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Items found stranded in `uploading`/`verifying`, demoted back to
    /// `queued` and pushed onto the upload queue. A surviving multipart
    /// record is kept — it (not the state) is what makes the next
    /// [`upload_item`] pass a resume.
    pub requeued_uploads: Vec<RelKey>,
    /// Items found stranded in `downloading`, demoted to `pending_down`
    /// and pushed back onto the download queue (their partial survives
    /// for a ranged resume).
    pub requeued_downloads: Vec<RelKey>,
    /// Items found already in `queued` whose upload-queue row was
    /// missing (popped, or failure-demoted, with the crash landing
    /// before the pump's end-of-pass requeue) and was re-pushed.
    pub readmitted_uploads: Vec<RelKey>,
    /// Items found already in `pending_down` whose download-queue row
    /// was missing and was re-pushed. Deliberately *parked* items — a
    /// record with no `blake3`, or an untransferable kind — are left off
    /// the queue (see [`recover_interrupted_with`]).
    pub readmitted_downloads: Vec<RelKey>,
}

/// The crash-recovery startup sweep (module docs, "Crash recovery"), with
/// every recovered queue row pushed at the single priority `class`. This
/// flattens the §3.5 lanes for the recovered items; a supervisor that
/// wants the lane ordering to survive a crash uses
/// [`recover_interrupted_with`] and derives each item's class itself.
pub fn recover_interrupted(db: &SyncDb, class: u8) -> Result<RecoveryReport, TransferError> {
    recover_interrupted_with(db, |_, _| class)
}

/// The crash-recovery startup sweep (module docs, "Crash recovery"), in
/// two halves:
///
/// 1. Every item a crash stranded in a **pipeline-interior** state whose
///    queue row is already popped — `uploading`, `verifying`,
///    `downloading` — is demoted along its legal §2.4 edge and pushed
///    back onto its queue.
/// 2. Every item sitting in a **queueable** state — `queued`,
///    `pending_down` — whose queue row is missing gets the row re-pushed.
///    This is the `{state committed, row not (re)pushed}` crash window:
///    the pump pops a row in one transaction and CASes the state in a
///    later one, and a failure demote commits immediately while the
///    end-of-pass requeue runs much later — item state, not queue
///    membership, is the §3.2 source of truth
///    ([`crate::state::SyncDb::queue_clear`] docs), and the pumps pop
///    rows, so without this half such an item would be invisible
///    forever. Deliberately *parked* items are left off the queue: a
///    `pending_down` record with no `blake3`
///    ([`TransferError::MissingExpectedHash`]) and queueable items of a
///    kind this engine cannot transfer
///    ([`TransferError::UnsupportedKind`]) — re-pushing either would
///    only re-fail it once per startup. `stub` items are NOT scanned
///    either — recovery cannot distinguish a stub awaiting hydration
///    from the library's at-rest stubs — so a queued hydration request
///    survives a crash only if its enqueuer CASed `stub → pending_down`
///    before pushing the row (see the module docs).
///
/// `classify` names the priority class for each recovered row (e.g. the
/// §3.5 lane by kind), so lane ordering survives a crash. Idempotent
/// (`queue_push` is membership-checked). Run once at startup, before the
/// first pump pass, under the §5.1 single-instance exclusion; it is a
/// check-then-act scan and must not race a live pump.
pub fn recover_interrupted_with(
    db: &SyncDb,
    classify: impl Fn(&RelKey, &ItemRecord) -> u8,
) -> Result<RecoveryReport, TransferError> {
    let mut report = RecoveryReport::default();
    // Crash between upload-complete bookkeeping and the verify-commit:
    // the object may be stored but nothing was journaled — re-run the
    // upload (the surviving multipart record makes it an adoption/resume;
    // a re-PUT of identical bytes re-verifies otherwise).
    for (relkey, record) in db.items_in_state(ItemState::Verifying)? {
        let class = classify(&relkey, &record);
        db.with_txn(|t| {
            t.transition(&relkey, ItemState::Verifying, ItemState::Queued, |_| {})?;
            t.queue_push(Queue::Up, &relkey, class)?;
            Ok(())
        })?;
        report.requeued_uploads.push(relkey);
    }
    // Crash mid-upload: demoted back to `queued` so re-admission is the
    // ordinary queued → uploading CAS (the single-driver gate — a record
    // still at `uploading` when upload_item runs means a LIVE transfer,
    // never a crash leftover). A surviving multipart record is kept: it,
    // not the state, is what makes the next pass a resume; without one
    // (mid-single-PUT, or before `set_upload`) the pass restarts.
    for (relkey, record) in db.items_in_state(ItemState::Uploading)? {
        let class = classify(&relkey, &record);
        db.with_txn(|t| {
            t.transition(&relkey, ItemState::Uploading, ItemState::Queued, |_| {})?;
            t.queue_push(Queue::Up, &relkey, class)?;
            Ok(())
        })?;
        report.requeued_uploads.push(relkey);
    }
    // Crash mid-download: the queue row was popped before the crash.
    for (relkey, record) in db.items_in_state(ItemState::Downloading)? {
        let class = classify(&relkey, &record);
        db.with_txn(|t| {
            t.transition(
                &relkey,
                ItemState::Downloading,
                ItemState::PendingDown,
                |_| {},
            )?;
            t.queue_push(Queue::Down, &relkey, class)?;
            Ok(())
        })?;
        report.requeued_downloads.push(relkey);
    }
    // Half 2: rebuild missing queue rows from the queueable states
    // (doc item 2 above). Runs after the demotions so their just-pushed
    // rows read as present (queue_push returns false) and are not
    // double-reported.
    for (relkey, record) in db.items_in_state(ItemState::Queued)? {
        if bucket_key_for(&relkey, record.kind).is_err() {
            continue; // parked: this engine can never transfer the kind
        }
        if db.queue_push(Queue::Up, &relkey, classify(&relkey, &record))? {
            report.readmitted_uploads.push(relkey);
        }
    }
    for (relkey, record) in db.items_in_state(ItemState::PendingDown)? {
        if record.blake3.is_none() || bucket_key_for(&relkey, record.kind).is_err() {
            continue; // parked: hashless (unverifiable) or untransferable
        }
        if db.queue_push(Queue::Down, &relkey, classify(&relkey, &record))? {
            report.readmitted_downloads.push(relkey);
        }
    }
    Ok(report)
}

/// What the caller knows the remote object must contain (from the
/// journal/manifest head) — the download's acceptance criteria.
#[derive(Debug, Clone)]
pub struct ExpectedDownload {
    /// Required blake3 of the full object bytes. The backstop for every
    /// failure mode including mid-download remote replacement.
    pub blake3: Blake3Hex,
    /// Required object size in bytes.
    pub size: u64,
    /// Remote mtime (unix seconds) restored onto the installed file
    /// (§3.5 — keeps the thumbnail cache hash stable across hydration).
    pub mtime_unix: i64,
}

/// What a successful [`download_item`] did.
#[derive(Debug, Clone)]
pub struct DownloadOutcome {
    /// The item.
    pub relkey: RelKey,
    /// Where the verified file was installed.
    pub path: PathBuf,
    /// Byte offset the transfer resumed from (0 for a fresh download).
    pub resumed_from: u64,
    /// Bytes fetched over the network by this call.
    pub bytes_fetched: u64,
}

/// The local file a download of `relkey`/`kind` installs under
/// `dest_root`: [`crate::keys::local_path`] for originals and `.xmp`
/// projections, plus the `.rrdata` suffix for a primary sidecar addressed
/// by its **image** relkey (mirroring [`crate::keys::sidecar_key`]).
///
/// Suffix-aware (the engine's file-relkey convention,
/// [`crate::engine`] module docs): a `Kind::Sidecar` relkey that already
/// ends in `.rrdata` — the engine keys sidecar and virtual-copy items by
/// the sidecar **file's own** relkey — maps to its plain
/// [`crate::keys::local_path`] instead of having a second suffix
/// appended; base relkeys keep the landed behavior.
pub fn local_target_path(dest_root: &Path, relkey: &RelKey, kind: Kind) -> PathBuf {
    let base = crate::keys::local_path(relkey, dest_root);
    match kind {
        Kind::Sidecar if !relkey.as_str().ends_with(SIDECAR_SUFFIX) => {
            let mut s = base.into_os_string();
            s.push(SIDECAR_SUFFIX);
            PathBuf::from(s)
        }
        _ => base,
    }
}

/// The `.rrdata` suffix that marks a relkey as already being a sidecar
/// **file** path (the engine's item-keying convention) rather than an
/// image path awaiting the suffix.
const SIDECAR_SUFFIX: &str = ".rrdata";

/// Number of newly-created 0-byte placeholders committed per redb write
/// transaction in [`stub_pending_originals_bounded`].
///
/// Each redb write transaction `fsync`s (`Durability::Immediate`); committing
/// one item per transaction turns a 40,000-photo first sync or manifest
/// catch-up into 40,000 `fsync`s (~20 minutes on mobile flash), holding the
/// single redb handle and starving foreground/background handoff. Batching
/// preserves the exact per-item CAS semantics while cutting `fsync`s by ~256×
/// and flushing immediately on cancellation.
const STUB_COMMIT_BATCH: usize = 256;

/// Commits a batch of newly-created 0-byte placeholders in one redb write
/// transaction with per-item CAS checks, cleaning up any empty placeholder
/// whose record moved on concurrently. Real state-store commit errors
/// propagate to the caller so [`stub_pending_originals_bounded`] aborts
/// before [`pump_downloads`] can eagerly fetch unstubbed originals.
fn flush_stub_batch(db: &SyncDb, batch: &mut Vec<(RelKey, PathBuf)>) -> Result<usize, StateError> {
    if batch.is_empty() {
        return Ok(0);
    }
    let committed = db.with_txn_err::<(usize, Vec<(RelKey, PathBuf)>), StateError>(|t| {
        let mut count = 0usize;
        let mut lost = Vec::new();
        for (rk, path) in batch.iter() {
            let Some(current) = t.get_item(rk)? else {
                lost.push((rk.clone(), path.clone()));
                continue;
            };
            if current.state != ItemState::PendingDown
                || current.deleted
                || current.pinned
                || current.kind != Kind::Original
            {
                // If another path already made this record a live Stub, keep
                // its 0-byte placeholder on disk instead of removing it.
                if current.state != ItemState::Stub || current.deleted {
                    lost.push((rk.clone(), path.clone()));
                }
                continue;
            }
            let mut stub_rec = current;
            stub_rec.state = ItemState::Stub;
            stub_rec.verified_remote = true;
            t.replay_put_item_cas(rk, ItemState::PendingDown, &stub_rec)?;
            t.queue_remove(Queue::Down, rk)?;
            count += 1;
        }
        Ok((count, lost))
    });
    let batch_len = batch.len();
    batch.clear();
    match committed {
        Ok((count, lost)) => {
            for (rk, path) in lost {
                // Lost the race: the record moved on since the scan. The
                // placeholder we just wrote belongs to no state now — drop it
                // unless something has already put real bytes there.
                if std::fs::metadata(&path)
                    .map(|m| m.len() == 0)
                    .unwrap_or(false)
                {
                    let _ = std::fs::remove_file(&path);
                }
                log::debug!("stub_pending_originals: {rk} changed state during the pass; skipped");
            }
            Ok(count)
        }
        Err(e) => {
            log::warn!("stub_pending_originals: commit batch ({batch_len} items): {e}");
            Err(e)
        }
    }
}

/// The §3.5 client download POLICY: turn every unpinned `PendingDown`
/// ORIGINAL the poll just learned about into a browsable 0-byte cloud STUB
/// that hydrates on demand (`ensure_local` at the open/edit/export guard
/// sites), instead of letting [`pump_downloads`] fetch its full bytes. This
/// is the per-user "single shared library of all S3 images" model: a photo
/// another device uploaded shows up as a placeholder, and its bytes land only
/// when the user opens it.
///
/// Call this AFTER the inbound poll and BEFORE [`pump_downloads`] in a client
/// cycle (the Android [`crate::android`] bridge cycle and the desktop
/// `sync::manager` cycle both do). Headless roles that must hold full bytes
/// (the preview worker) simply do not call it. Sidecars/xmp (small, §3.5
/// "never stubbed") and *pinned* originals are left in the Down queue and
/// fetched eagerly.
///
/// For each candidate it writes the 0-byte file (mtime replayed from the
/// record so the thumbnail cache key is stable), then — inside a batched
/// transaction (`STUB_COMMIT_BATCH`) that **re-reads each record and
/// compare-and-swaps on `PendingDown`**
/// ([`crate::state::StateTxn::replay_put_item_cas`]) — flips it to `Stub` and
/// `queue_remove`s it from the Down queue so the pump skips it. The CAS
/// matters because the candidate list is a snapshot: an `ensure_local`
/// hydrate or a later poll may have moved the record on between the scan and
/// the commit, and blindly re-putting the stale clone would resurrect the old
/// state. A CAS loss removes the empty file again (if it is still empty and
/// the record is not already a live `Stub`) and counts as "not stubbed".
///
/// Per-item filesystem errors are isolated + best-effort (logged via
/// `log::warn!` and skipped); a path that already holds real bytes is never
/// truncated; real redb commit errors propagate so the caller skips
/// [`pump_downloads`]. `cancel` is checked between items so a bounded cycle
/// (the Android `CycleBudget`) can stop a long first pass cleanly; what is
/// left stays `PendingDown` for the next cycle. Returns the number of items
/// turned into stubs. `ensure_local`'s hydrate uses [`download_item`]
/// directly (not this queue), so on-demand download is unaffected.
pub fn stub_pending_originals_bounded(
    db: &SyncDb,
    dest_root: &Path,
    cancel: &CancelFlag,
) -> Result<usize, StateError> {
    let mut stubbed = 0usize;
    let mut pending_batch: Vec<(RelKey, PathBuf)> = Vec::with_capacity(STUB_COMMIT_BATCH);
    // `items_in_state` is the indexed scan: one pass over the items table,
    // but only PendingDown records come back (the review's full
    // `iter_items` scan materialized every record on every cycle).
    for (rk, record) in db.items_in_state(ItemState::PendingDown)? {
        if cancel.is_cancelled() {
            break;
        }
        if record.deleted || record.kind != Kind::Original || record.pinned {
            continue;
        }
        let path = local_target_path(dest_root, &rk, record.kind);
        // A PendingDown item has no file yet; never truncate real bytes.
        if std::fs::metadata(&path)
            .map(|m| m.len() > 0)
            .unwrap_or(false)
        {
            continue;
        }
        if let Some(parent) = path.parent() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                log::warn!("stub_pending_originals: mkdir {}: {e}", parent.display());
                continue;
            }
        }
        // `create_new` never truncates. The length check above and this
        // create are two steps: if a download pump installed the real bytes
        // in between (the two Android cycle engines used to be able to
        // overlap; the on-demand hydrate still can), `File::create` would
        // zero a verified original and the lost CAS below would then delete
        // it. An existing EMPTY file — a placeholder a previous, interrupted
        // pass left behind — is adopted as-is.
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let still_empty = std::fs::metadata(&path)
                    .map(|m| m.len() == 0)
                    .unwrap_or(false);
                if !still_empty {
                    continue;
                }
            }
            Err(e) => {
                log::warn!("stub_pending_originals: create {}: {e}", path.display());
                continue;
            }
        }
        let mtime = record.mtime_unix_ns / 1_000_000_000;
        let _ = crate::mtime::set_mtime_unix(&path, mtime);

        pending_batch.push((rk, path));
        if pending_batch.len() >= STUB_COMMIT_BATCH {
            stubbed += flush_stub_batch(db, &mut pending_batch)?;
        }
    }
    stubbed += flush_stub_batch(db, &mut pending_batch)?;
    Ok(stubbed)
}

/// [`stub_pending_originals_bounded`] without a cancellation flag: runs the
/// whole pass (the desktop cycle, which has no per-cycle budget).
pub fn stub_pending_originals(db: &SyncDb, dest_root: &Path) -> Result<usize, StateError> {
    stub_pending_originals_bounded(db, dest_root, &CancelFlag::new())
}

/// What one [`repair_stub_state_drift`] pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StubRepairSummary {
    /// `Stub` records whose path held the full, blake3-verified bytes —
    /// promoted to `Hydrated`.
    pub promoted: Vec<RelKey>,
    /// `Hydrated` records whose path held an empty file — demoted to `Stub`.
    pub demoted: Vec<RelKey>,
    /// Bytes-present stubs left alone because the bytes did not verify
    /// against the record (wrong size or wrong blake3): logged, untouched.
    pub unverified: usize,
}

impl StubRepairSummary {
    /// `true` when the pass changed at least one record.
    pub fn changed(&self) -> bool {
        !self.promoted.is_empty() || !self.demoted.is_empty()
    }
}

/// Reconciles the §3.5 stub records with what is actually on disk — the
/// self-heal for the two ways a record and its file can drift apart:
///
/// - a `Stub` record over a file that holds bytes. Two cycle engines used to
///   be able to overlap in one process (see [`crate::cycle`]): the download
///   pump could install the full verified original while the other engine's
///   stub pass committed `Stub`, leaving a fully-local photo rendered as a
///   cloud placeholder with no thumbnail. When the bytes match the record's
///   `size` **and** `blake3` the record is promoted to `Hydrated` — that is
///   what a completed download would have committed — with `verified_remote`
///   kept true. Bytes that do not verify are left exactly as found (never
///   truncated, never trusted) and counted in `unverified`.
/// - a `Hydrated` record over an empty file (a stub pass that truncated a
///   just-installed original before the `create_new` guard existed, or any
///   other zeroing). An original is never legitimately 0 bytes, so the
///   record is demoted back to `Stub`: the placeholder hydrates on demand
///   again instead of every reader decoding 0 bytes. A *missing* file is not
///   touched — that is the local scan's business (it may be a deletion).
///
/// Cheap: one indexed scan per state plus a `stat` per item; a file is only
/// hashed when its length already matches the record. `cancel` is checked
/// between items. Call it right after the stub pass in a cycle.
pub fn repair_stub_state_drift(
    db: &SyncDb,
    dest_root: &Path,
    cancel: &CancelFlag,
) -> Result<StubRepairSummary, StateError> {
    let mut summary = StubRepairSummary::default();

    for (rk, record) in db.items_in_state(ItemState::Stub)? {
        if cancel.is_cancelled() {
            return Ok(summary);
        }
        if record.deleted || record.kind != Kind::Original {
            continue;
        }
        let path = local_target_path(dest_root, &rk, record.kind);
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        if meta.len() == 0 {
            continue; // a proper stub
        }
        let Some(expected) = record.blake3.clone() else {
            // Cannot verify without the remote truth; leave it for the next
            // journal apply to fill in.
            summary.unverified += 1;
            continue;
        };
        if meta.len() != record.size {
            log::warn!(
                "stub repair: {rk} is a Stub record over {} bytes (record says {}); left alone",
                meta.len(),
                record.size
            );
            summary.unverified += 1;
            continue;
        }
        match blake3_of_file(&path) {
            Ok(actual) if actual == expected => {
                // `Stub → Hydrated` is not a legal edge on its own (a stub only
                // leaves through a download); walk the download's own two hops
                // inside ONE transaction so no reader ever observes the
                // intermediate `Downloading`.
                let committed = db.with_txn_err::<(), StateError>(|t| {
                    t.transition(&rk, ItemState::Stub, ItemState::Downloading, |_| {})?;
                    t.transition(&rk, ItemState::Downloading, ItemState::Hydrated, |r| {
                        r.verified_remote = true;
                    })?;
                    Ok(())
                });
                match committed {
                    Ok(()) => {
                        log::info!("stub repair: {rk} holds its verified bytes; now Hydrated");
                        summary.promoted.push(rk);
                    }
                    // Moved on concurrently (a hydrate finished first): fine.
                    Err(StateError::StaleState { .. }) => {}
                    Err(e) => return Err(e),
                }
            }
            Ok(_) => {
                log::warn!(
                    "stub repair: {rk} holds bytes that do not match the record; left alone"
                );
                summary.unverified += 1;
            }
            Err(e) => {
                log::warn!("stub repair: hashing {}: {e}", path.display());
                summary.unverified += 1;
            }
        }
    }

    for (rk, record) in db.items_in_state(ItemState::Hydrated)? {
        if cancel.is_cancelled() {
            return Ok(summary);
        }
        if record.deleted || record.kind != Kind::Original || record.size == 0 {
            continue;
        }
        let path = local_target_path(dest_root, &rk, record.kind);
        let Ok(meta) = std::fs::metadata(&path) else {
            continue; // missing: the local scan's call, not ours
        };
        if meta.len() != 0 {
            continue;
        }
        match db.transition(&rk, ItemState::Hydrated, ItemState::Stub, |_| {}) {
            Ok(_) => {
                log::warn!("stub repair: {rk} was Hydrated over an empty file; back to Stub");
                summary.demoted.push(rk);
            }
            Err(StateError::StaleState { .. }) => {}
            Err(e) => return Err(e),
        }
    }

    Ok(summary)
}

/// Synchronous whole-file blake3 (the repair pass only hashes the rare
/// drifted item, so the async chunked path is not worth threading here).
fn blake3_of_file(path: &Path) -> std::io::Result<Blake3Hex> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    std::io::copy(&mut file, &mut hasher)?;
    Ok(Blake3Hex::from_hash(&hasher.finalize()))
}

// ---------------------------------------------------------------------------
// §3.5 stub thumbnails: the bucket's worker-generated `_small`/`_medium`
// JPEGs, fetched for cloud stubs so the grid shows the photo, not a blank
// tile.
// ---------------------------------------------------------------------------

/// Cap on one thumb object. A 1280px q75 JPEG is a few hundred KiB; this
/// only bounds a hostile or mislabeled object.
pub const MAX_STUB_THUMB_BYTES: usize = 8 * 1024 * 1024;

/// How long a "not published yet" answer (the preview worker has not
/// produced this original's thumbs) is remembered before the bucket is
/// asked again.
pub const STUB_THUMB_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// The local file a stub's fetched thumb lives at:
/// `<thumbs_dir>/<content_id>_small.jpg` / `_medium.jpg` — the same
/// `<content_id>_<variant>.jpg` scheme the host app's durable thumb store
/// (`app_data_dir/rrcloud/thumbs/`) uses, so the two are one store.
pub fn stub_thumb_path(thumbs_dir: &Path, content_id: &ContentId, size: ThumbSize) -> PathBuf {
    let suffix = match size {
        ThumbSize::Small => "small",
        ThumbSize::Medium => "medium",
    };
    thumbs_dir.join(format!("{}_{suffix}.jpg", content_id.as_str()))
}

/// The content identity a stub's bucket thumbs and smart preview are keyed
/// by (§1.2): the journaled `content_id`, else the same value derived from
/// the record's `blake3` (both are the hex blake3 of the original's bytes).
///
/// The two travel as separate journal fields, so a record can carry an
/// explicit `content_id` next to a `blake3` it does not equal. The bytes in
/// the bucket and on disk are the ones `blake3` names (hydration verifies
/// against it), so `thumbs/<content_id>_*.jpg` and
/// `previews/<content_id>.pxy.dng` for such a record belong to another
/// photo. A conflicting pair therefore names no identity at all (`None`):
/// the pumps skip the record instead of downloading another photo's tiles
/// and preview against the shared budget, and the host app, which resolves
/// identities through this same function, never opens them (PR 68 review).
/// A record with only one of the two keeps working: the explicit id alone,
/// or the id derived from the hash.
pub fn stub_content_id(record: &ItemRecord) -> Option<ContentId> {
    match (&record.content_id, &record.blake3) {
        (Some(cid), Some(b3)) => (*cid == ContentId::from_blake3(b3)).then(|| cid.clone()),
        (Some(cid), None) => Some(cid.clone()),
        (None, Some(b3)) => Some(ContentId::from_blake3(b3)),
        (None, None) => None,
    }
}

/// `true` when the `_small` grid thumbnail for `content_id` is present in
/// `thumbs_dir`.
pub fn stub_small_thumb_present(thumbs_dir: &Path, content_id: &ContentId) -> bool {
    stub_thumb_path(thumbs_dir, content_id, ThumbSize::Small).is_file()
}

/// `true` when both thumbs for `content_id` are present in `thumbs_dir`.
pub fn stub_thumbs_present(thumbs_dir: &Path, content_id: &ContentId) -> bool {
    stub_small_thumb_present(thumbs_dir, content_id)
        && stub_thumb_path(thumbs_dir, content_id, ThumbSize::Medium).is_file()
}

/// The per-size negative-cache marker written when the bucket has no
/// `size` thumb for `content_id` yet (or the stored object exceeds
/// [`MAX_STUB_THUMB_BYTES`]); its mtime is when we last asked. Keyed by
/// [`ThumbSize`] so a missing or oversized `_medium.jpg` never throttles
/// `_small.jpg` grid tile downloads (and vice versa).
pub fn stub_thumb_missing_marker(
    thumbs_dir: &Path,
    content_id: &ContentId,
    size: ThumbSize,
) -> PathBuf {
    let suffix = match size {
        ThumbSize::Small => "small",
        ThumbSize::Medium => "medium",
    };
    thumbs_dir.join(format!("{}_{suffix}.nothumb", content_id.as_str()))
}

/// The size hint for a `.pxy.dng` smart preview that is NOT resident in
/// `previews_dir`: `<previews_dir>/<content_id>.pxysize`, holding the
/// preview's byte length in decimal. Written when the §3.5 / §4.3
/// `preview_budget_gb` policy keeps the preview out of the store — either
/// [`evict_preview_store`] removed it, or a budgeted pump saw from the
/// response's `Content-Length` that it does not fit the remaining headroom.
///
/// It is what lets later cycles decide WITHOUT a request (and without
/// developing a RAW again, see [`admit_local_proxy`]) that this preview
/// still does not fit, and it is what tells "this cache entry was evicted
/// under the budget" apart from "this original never had a proxy". The hint
/// is advisory and never expires: previews are content-addressed, so the
/// size of one content's preview only moves when the generator changes, and
/// a stale hint costs at most a deferred prefetch (an editor open always
/// fetches through [`fetch_stub_preview`], which ignores hints). Installing
/// the preview removes it.
fn preview_size_hint_path(previews_dir: &Path, content_id: &ContentId) -> PathBuf {
    previews_dir.join(format!("{}.pxysize", content_id.as_str()))
}

/// The `_medium.jpg` counterpart of [`preview_size_hint_path`]:
/// `<thumbs_dir>/<content_id>.medsize`. Always kept in `thumbs_dir` (the
/// directory [`pump_stub_thumbs_budgeted`] installs into), also for a medium
/// thumb that was evicted out of `previews_dir`.
fn medium_size_hint_path(thumbs_dir: &Path, content_id: &ContentId) -> PathBuf {
    thumbs_dir.join(format!("{}.medsize", content_id.as_str()))
}

/// Reads a size hint without expiry (used by [`admit_local_proxy`] so local
/// RAW backfill never repeatedly develops an original whose smart preview was
/// evicted under the budget); `None` when absent or not a decimal byte count.
fn read_size_hint(hint: &Path) -> Option<u64> {
    // A hint is a decimal `u64`: at most 20 digits. Anything longer is not
    // one of ours, so do not read it into memory.
    let meta = std::fs::metadata(hint).ok()?;
    if !meta.is_file() || meta.len() > 32 {
        return None;
    }
    std::fs::read_to_string(hint).ok()?.trim().parse().ok()
}

/// Reads a size hint for remote prefetch, expiring after `max_age` so a smaller
/// replacement preview or medium thumbnail uploaded by the worker is re-checked
/// on its declared `Content-Length` instead of skipped forever.
fn read_fresh_size_hint(hint: &Path, max_age: std::time::Duration) -> Option<u64> {
    if !marker_is_fresh(hint, max_age) {
        return None;
    }
    read_size_hint(hint)
}

/// Best-effort write of a size hint (a lost hint only costs one request),
/// stamping `now` as its mtime for [`read_fresh_size_hint`].
fn write_size_hint(hint: &Path, len: u64) {
    if let Err(e) = write_atomic(hint, len.to_string().as_bytes()) {
        log::debug!("size hint {}: {e}", hint.display());
        return;
    }
    let _ = crate::mtime::set_mtime(hint, std::time::SystemTime::now());
}

/// Stamps a negative-cache marker (`.nothumb` / `.noproxy`) with "asked just
/// now". Best effort: a marker that cannot be written only costs one more
/// request on the next pass.
fn touch_marker(marker: &Path) {
    let _ = std::fs::write(marker, b"");
    let _ = crate::mtime::set_mtime(marker, std::time::SystemTime::now());
}

/// `true` for the one S3 failure that is a property of the STORED OBJECT and
/// not of this attempt: the body (or its declared length) is over the lane's
/// cap ([`S3Error::BodyCapExceeded`]). Asking again returns the same object,
/// so the thumb and preview fetches remember it behind the same timed marker
/// as "not published" instead of re-downloading it on every pass.
fn is_body_cap_exceeded(e: &S3Error) -> bool {
    matches!(e, S3Error::BodyCapExceeded { .. })
}

fn marker_is_fresh(marker: &Path, retry_after: std::time::Duration) -> bool {
    std::fs::metadata(marker)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|age| age < retry_after)
}

/// The outcome of one [`fetch_stub_thumbs`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThumbFetch {
    /// Both thumbs were already present locally; nothing was fetched.
    Present,
    /// At least one thumb was fetched; both are present now.
    Fetched,
    /// The bucket has no thumb for this content yet (the preview worker
    /// has not run over it). A marker throttles the next attempt.
    NotPublished,
    /// A recent `NotPublished` answer, or a recent rejection of an object
    /// over [`MAX_STUB_THUMB_BYTES`], is still fresh; the bucket was not
    /// asked.
    Throttled,
}

/// Fetches the `_small` and `_medium` bucket thumbs for `content_id` into
/// `thumbs_dir` (atomic temp+rename per file), skipping any already present.
/// `NoSuchKey` on either means the preview worker has not published them yet:
/// a `.nothumb` marker is touched and [`ThumbFetch::NotPublished`] returned;
/// while that marker is younger than [`STUB_THUMB_RETRY_AFTER`] the call
/// returns [`ThumbFetch::Throttled`] without touching the network. Other
/// S3/I/O failures are returned (the caller's pump records them per item).
pub async fn fetch_stub_thumbs(
    s3: &impl S3Api,
    bucket: &str,
    thumbs_dir: &Path,
    content_id: &ContentId,
) -> Result<ThumbFetch, TransferError> {
    fetch_stub_thumbs_with(s3, bucket, thumbs_dir, content_id, STUB_THUMB_RETRY_AFTER).await
}

/// [`fetch_stub_thumbs`] with an explicit negative-cache lifetime.
pub async fn fetch_stub_thumbs_with(
    s3: &impl S3Api,
    bucket: &str,
    thumbs_dir: &Path,
    content_id: &ContentId,
    retry_after: std::time::Duration,
) -> Result<ThumbFetch, TransferError> {
    fetch_stub_thumbs_selected(
        s3,
        bucket,
        thumbs_dir,
        content_id,
        true,
        true,
        retry_after,
        &mut None,
    )
    .await
}

/// Fetches selected thumbnail tiers (`include_small`, `include_medium`; the
/// latter subject to `medium_budget_remaining` when `Some`) for `content_id`
/// into `thumbs_dir`.
#[allow(clippy::too_many_arguments)]
async fn fetch_stub_thumbs_selected(
    s3: &impl S3Api,
    bucket: &str,
    thumbs_dir: &Path,
    content_id: &ContentId,
    include_small: bool,
    include_medium: bool,
    retry_after: std::time::Duration,
    medium_budget_remaining: &mut Option<u64>,
) -> Result<ThumbFetch, TransferError> {
    let want_small = include_small && !stub_small_thumb_present(thumbs_dir, content_id);
    let want_medium = include_medium
        && !stub_thumb_path(thumbs_dir, content_id, ThumbSize::Medium).is_file()
        && medium_budget_remaining.is_none_or(|rem| rem > 0);
    if !want_small && !want_medium {
        return Ok(ThumbFetch::Present);
    }
    let do_small = want_small
        && !marker_is_fresh(
            &stub_thumb_missing_marker(thumbs_dir, content_id, ThumbSize::Small),
            retry_after,
        );
    let do_medium = want_medium
        && !marker_is_fresh(
            &stub_thumb_missing_marker(thumbs_dir, content_id, ThumbSize::Medium),
            retry_after,
        );
    if !do_small && !do_medium {
        return Ok(ThumbFetch::Throttled);
    }
    std::fs::create_dir_all(thumbs_dir).map_err(|e| io_err(thumbs_dir, e))?;

    let mut fetched_any = false;
    let mut saw_not_published = false;
    let sizes: &[ThumbSize] = match (do_small, do_medium) {
        (true, true) => &[ThumbSize::Small, ThumbSize::Medium],
        (true, false) => &[ThumbSize::Small],
        (false, true) => &[ThumbSize::Medium],
        (false, false) => &[],
    };
    for &size in sizes {
        let dest = stub_thumb_path(thumbs_dir, content_id, size);
        if dest.is_file() {
            continue;
        }
        if size == ThumbSize::Medium {
            if let Some(rem) = *medium_budget_remaining {
                if rem == 0 {
                    continue;
                }
            }
        }
        let marker = stub_thumb_missing_marker(thumbs_dir, content_id, size);
        let key = thumb_key(content_id, size);
        match s3.get_object(bucket, &key, None).await {
            Ok(output) => {
                // Budget admission happens on the declared size, BEFORE the
                // body is read: a medium thumb that does not fit is never
                // downloaded just to be discarded. The rejection leaves the
                // remaining headroom untouched (a smaller thumb later in the
                // pass may still fit) and records the size, so the pump skips
                // this thumb without a request until there is room for it.
                let budgeted = size == ThumbSize::Medium && medium_budget_remaining.is_some();
                let declared = output.content_length;
                // An object over the lane's cap is rejected on its declared
                // size, before any of it is buffered, and remembered behind
                // this tier's `.nothumb` marker: the bucket would hand back the
                // same oversized object on every pass, each time taking one of
                // the pump's request slots from a thumb that can be installed.
                if declared > MAX_STUB_THUMB_BYTES as u64 {
                    touch_marker(&marker);
                    return Err(S3Error::BodyCapExceeded {
                        cap: MAX_STUB_THUMB_BYTES,
                    }
                    .into());
                }
                if budgeted && medium_budget_remaining.is_some_and(|rem| declared > rem) {
                    write_size_hint(&medium_size_hint_path(thumbs_dir, content_id), declared);
                    continue;
                }
                let bytes = match output.body.collect_capped(MAX_STUB_THUMB_BYTES).await {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        // A body longer than its declared length: the same
                        // persistent rejection as above.
                        if is_body_cap_exceeded(&e) {
                            touch_marker(&marker);
                        }
                        return Err(e.into());
                    }
                };
                if budgeted {
                    if let Some(rem) = medium_budget_remaining.as_mut() {
                        // The body is the authority on what lands on disk.
                        let len = bytes.len() as u64;
                        if len > *rem {
                            write_size_hint(&medium_size_hint_path(thumbs_dir, content_id), len);
                            continue;
                        }
                        *rem -= len;
                    }
                }
                if size == ThumbSize::Medium {
                    let _ = write_budgeted_medium_jpeg(thumbs_dir, &dest, &bytes)
                        .map_err(|e| io_err(&dest, e))?;
                    let _ = std::fs::remove_file(medium_size_hint_path(thumbs_dir, content_id));
                } else {
                    write_atomic(&dest, &bytes)?;
                }
                let _ = std::fs::remove_file(&marker);
                fetched_any = true;
            }
            Err(e) if e.is_no_such_key() => {
                // Remember the miss for this tier only; keep trying any other
                // requested tier and keep whatever already landed.
                touch_marker(&marker);
                saw_not_published = true;
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(if fetched_any {
        ThumbFetch::Fetched
    } else if saw_not_published {
        ThumbFetch::NotPublished
    } else {
        ThumbFetch::Present
    })
}

/// Fetches only the `_small.jpg` grid thumbnail for `content_id` into
/// `thumbs_dir` (independent of `preview_budget_gb` and `_medium.nothumb` so
/// grid browsing never re-fetches evicted `_medium.jpg` thumbs or stalls on a
/// missing/oversized medium tile).
pub async fn fetch_stub_small_thumb(
    s3: &impl S3Api,
    bucket: &str,
    thumbs_dir: &Path,
    content_id: &ContentId,
) -> Result<ThumbFetch, TransferError> {
    fetch_stub_thumbs_selected(
        s3,
        bucket,
        thumbs_dir,
        content_id,
        true,
        false,
        STUB_THUMB_RETRY_AFTER,
        &mut None,
    )
    .await
}

/// Fetches only the `_medium.jpg` thumbnail for `content_id` into `thumbs_dir`,
/// consulting and updating only its own `_medium.nothumb` marker so a missing
/// or oversized medium thumb never throttles `_small.jpg` grid tiles.
pub async fn fetch_stub_medium_thumb(
    s3: &impl S3Api,
    bucket: &str,
    thumbs_dir: &Path,
    content_id: &ContentId,
) -> Result<ThumbFetch, TransferError> {
    fetch_stub_thumbs_selected(
        s3,
        bucket,
        thumbs_dir,
        content_id,
        false,
        true,
        STUB_THUMB_RETRY_AFTER,
        &mut None,
    )
    .await
}

/// Writes `bytes` to an exclusively created sibling temp file next to `dest`
/// and returns its path, ready to be atomically renamed over `dest`.
fn write_temp_sibling(dest: &Path, bytes: &[u8]) -> Result<PathBuf, TransferError> {
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    let parent = dest.parent().unwrap_or_else(|| Path::new("."));
    let name = dest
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
            Err(e) => return Err(io_err(&candidate, e)),
        }
    };

    if let Err(e) = file.write_all(bytes).and_then(|()| file.flush()) {
        drop(file);
        let _ = std::fs::remove_file(&tmp);
        return Err(io_err(&tmp, e));
    }
    Ok(tmp)
}

/// Writes `bytes` to `dest` through an exclusively created sibling temp file +
/// rename, so concurrent readers and concurrent writers for the same `dest`
/// never collide on a shared temporary path or observe a partial write.
fn write_atomic(dest: &Path, bytes: &[u8]) -> Result<(), TransferError> {
    let tmp = write_temp_sibling(dest, bytes)?;
    if let Err(e) = std::fs::rename(&tmp, dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(io_err(dest, e));
    }
    Ok(())
}

/// Coordinates budgeted preview-store (`*.pxy.dng` and `*_medium.jpg`) atomic
/// installs, unlinks, failed-decode invalidations, and directory-usage scans so
/// cached resident byte totals stay synchronized with on-disk files.
#[derive(Default)]
struct PreviewCacheAccounting {
    totals: std::collections::HashMap<(PathBuf, PathBuf), u64>,
}

impl PreviewCacheAccounting {
    fn note_dir_delta(&mut self, dir: &Path, added: u64, removed: u64) {
        if added == 0 && removed == 0 {
            return;
        }
        for ((previews_dir, thumbs_dir), used) in &mut self.totals {
            if previews_dir == dir || thumbs_dir == dir {
                *used = used.saturating_add(added).saturating_sub(removed);
            }
        }
    }

    fn set_total(&mut self, previews_dir: &Path, thumbs_dir: &Path, total: u64) {
        self.totals.insert(
            (previews_dir.to_path_buf(), thumbs_dir.to_path_buf()),
            total,
        );
    }

    fn get_total(&self, previews_dir: &Path, thumbs_dir: &Path) -> Option<u64> {
        self.totals
            .get(&(previews_dir.to_path_buf(), thumbs_dir.to_path_buf()))
            .copied()
    }

    fn clear_total(&mut self, previews_dir: &Path, thumbs_dir: &Path) {
        self.totals
            .remove(&(previews_dir.to_path_buf(), thumbs_dir.to_path_buf()));
    }
}

static PREVIEW_CACHE_ACCOUNTING: std::sync::OnceLock<std::sync::Mutex<PreviewCacheAccounting>> =
    std::sync::OnceLock::new();

fn lock_preview_cache_accounting() -> std::sync::MutexGuard<'static, PreviewCacheAccounting> {
    PREVIEW_CACHE_ACCOUNTING
        .get_or_init(|| std::sync::Mutex::new(PreviewCacheAccounting::default()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

/// Atomically writes `bytes` to `dest` inside budgeted `store_dir` (`thumbs_dir`
/// or `previews_dir`) and updates any cached preview-store byte totals under
/// the accounting lock, returning the previous file size replaced (`0` if new).
pub fn write_budgeted_medium_jpeg(
    store_dir: &Path,
    dest: &Path,
    bytes: &[u8],
) -> std::io::Result<u64> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = write_temp_sibling(dest, bytes).map_err(|e| match e {
        TransferError::Io { source, .. } => source,
        other => std::io::Error::other(other.to_string()),
    })?;
    let mut acct = lock_preview_cache_accounting();
    let prev_len = std::fs::metadata(dest)
        .ok()
        .filter(|m| m.is_file())
        .map_or(0, |m| m.len());
    if let Err(e) = std::fs::rename(&tmp, dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    acct.note_dir_delta(store_dir, bytes.len() as u64, prev_len);
    Ok(prev_len)
}

/// Measures `preview_store_usage_bytes` and records the exact total under the
/// preview-store accounting lock so concurrent installs or removals cannot lose
/// or double-count byte deltas.
pub fn measure_preview_store_usage_synchronized(
    previews_dir: &Path,
    thumbs_dir: &Path,
) -> std::io::Result<u64> {
    let mut acct = lock_preview_cache_accounting();
    let total = preview_store_usage_bytes(previews_dir, thumbs_dir)?;
    acct.set_total(previews_dir, thumbs_dir, total);
    Ok(total)
}

/// Returns the synchronized cached byte total for `(previews_dir, thumbs_dir)`,
/// measuring and caching it under the accounting lock on first access.
pub fn cached_or_measure_preview_store_usage(
    previews_dir: &Path,
    thumbs_dir: &Path,
) -> std::io::Result<u64> {
    let mut acct = lock_preview_cache_accounting();
    if let Some(total) = acct.get_total(previews_dir, thumbs_dir) {
        return Ok(total);
    }
    let total = preview_store_usage_bytes(previews_dir, thumbs_dir)?;
    acct.set_total(previews_dir, thumbs_dir, total);
    Ok(total)
}

/// Clears any cached byte total entry for `(previews_dir, thumbs_dir)`.
pub fn clear_cached_preview_store_usage(previews_dir: &Path, thumbs_dir: &Path) {
    lock_preview_cache_accounting().clear_total(previews_dir, thumbs_dir);
}

fn rejected_preview_hashes_path(previews_dir: &Path, content_id: &ContentId) -> PathBuf {
    previews_dir.join(format!("{}.badpxy", content_id.as_str()))
}

fn is_rejected_preview_hash(
    previews_dir: &Path,
    content_id: &ContentId,
    candidate: &Blake3Hex,
) -> bool {
    std::fs::read_to_string(rejected_preview_hashes_path(previews_dir, content_id))
        .ok()
        .is_some_and(|raw| raw.lines().any(|line| line.trim() == candidate.as_str()))
}

fn record_rejected_preview_hash_locked(dir: &Path, stem: &str, hash: &Blake3Hex) {
    const MAX_REJECTED_HASHES: usize = 8;
    let marker_path = dir.join(format!("{stem}.badpxy"));
    let mut hashes: Vec<String> = std::fs::read_to_string(&marker_path)
        .ok()
        .map(|raw| {
            raw.lines()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != hash.as_str())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    hashes.push(hash.as_str().to_owned());
    if hashes.len() > MAX_REJECTED_HASHES {
        let drop_count = hashes.len() - MAX_REJECTED_HASHES;
        hashes.drain(..drop_count);
    }
    let mut payload = hashes.join("\n");
    payload.push('\n');
    let _ = write_atomic(&marker_path, payload.as_bytes());
}

/// Atomically installs `bytes` at `<previews_dir>/<content_id>.pxy.dng` and
/// clears its `.noproxy` and `.pxysize` markers under the preview-cache
/// accounting lock shared with [`invalidate_cached_stub_preview_version`].
pub fn install_cached_stub_preview(
    previews_dir: &Path,
    content_id: &ContentId,
    bytes: &[u8],
) -> Result<(), TransferError> {
    install_cached_stub_preview_inner(previews_dir, content_id, bytes, None)
}

fn install_cached_stub_preview_inner(
    previews_dir: &Path,
    content_id: &ContentId,
    bytes: &[u8],
    cancel: Option<&CancelFlag>,
) -> Result<(), TransferError> {
    if cancel.is_some_and(CancelFlag::is_cancelled) {
        return Err(TransferError::Cancelled);
    }
    std::fs::create_dir_all(previews_dir).map_err(|e| io_err(previews_dir, e))?;
    let dest = stub_preview_path(previews_dir, content_id);
    let tmp = write_temp_sibling(&dest, bytes)?;
    let mut acct = lock_preview_cache_accounting();
    if cancel.is_some_and(CancelFlag::is_cancelled) {
        let _ = std::fs::remove_file(&tmp);
        return Err(TransferError::Cancelled);
    }
    let prev_len = std::fs::metadata(&dest)
        .ok()
        .filter(|m| m.is_file())
        .map_or(0, |m| m.len());
    if let Err(e) = std::fs::rename(&tmp, &dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(io_err(&dest, e));
    }
    acct.note_dir_delta(previews_dir, bytes.len() as u64, prev_len);
    let _ = std::fs::remove_file(stub_preview_missing_marker(previews_dir, content_id));
    let _ = std::fs::remove_file(preview_size_hint_path(previews_dir, content_id));
    Ok(())
}

/// What one [`pump_stub_thumbs`] pass did.
#[derive(Debug, Default)]
pub struct StubThumbSummary {
    /// Stubs whose thumbs were fetched this pass (both now present).
    pub fetched: Vec<RelKey>,
    /// Stubs the bucket has no thumbs for yet (marker written).
    pub not_published: usize,
    /// Stubs whose fetch failed with a transport/I/O error; retried next
    /// pass.
    pub failed: Vec<(RelKey, TransferError)>,
    /// Durable `_medium.jpg` content stems evicted to admit newer medium tiles.
    pub evicted_medium_stems: Vec<String>,
    /// `true` when the pass stopped early on the [`CancelFlag`].
    pub cancelled: bool,
}

/// Fetches bucket thumbs for every `Stub` original that does not have them
/// locally yet, at most `max_fetches` bucket round-trips per pass (stubs
/// already present or inside their `.nothumb` throttle window cost nothing
/// and do not count). Checks `cancel` between items. A client cycle runs it
/// after the stub pass so a received photo gets its picture within a cycle
/// or two; the host app's thumbnail generator fetches on demand for whatever
/// is on screen before the pump gets there.
pub async fn pump_stub_thumbs(
    db: &SyncDb,
    s3: &impl S3Api,
    bucket: &str,
    thumbs_dir: &Path,
    cancel: &CancelFlag,
    max_fetches: usize,
) -> Result<StubThumbSummary, TransferError> {
    pump_stub_thumbs_budgeted(db, s3, bucket, thumbs_dir, None, None, cancel, max_fetches).await
}

/// The §4.3 recency rule shared by the medium-thumb and smart-preview
/// background pumps: a `pinned` stub is always eligible; an unpinned one only
/// when its capture time (`mtime_unix`) is within the `prefetch_months` most
/// recent months before `now_unix`. `prefetch_months == 0` therefore means
/// "pinned only" — everything else is fetched on first open.
fn within_prefetch_window(
    pinned: bool,
    mtime_unix: i64,
    prefetch_months: u32,
    now_unix: i64,
) -> bool {
    if pinned {
        return true;
    }
    let cutoff_unix =
        now_unix.saturating_sub((prefetch_months as i64).saturating_mul(PREFETCH_MONTH_SECS));
    prefetch_months > 0 && mtime_unix >= cutoff_unix
}

/// One stub the thumb pump may fetch for (deduplicated per `ContentId` after
/// sorting so multiple copies of the same photo consume at most one fetch slot
/// per pass while preserving medium eligibility and all sharing `relkey`s).
struct ThumbCandidate {
    pinned: bool,
    mtime_unix: i64,
    relkey: RelKey,
    extra_relkeys: Vec<RelKey>,
    content_id: ContentId,
    /// `true` when this pass may fetch the stub's `_medium.jpg`: it is in
    /// neither store directory, and the stub is pinned or inside the §4.3
    /// recency window. Decided once, at the candidate scan, and carried
    /// through pass 1 — a stub whose `_small.jpg` is fetched there must not
    /// be queued for a medium tile the importer already stored under
    /// `previews/`, nor for one outside the window.
    wants_medium: bool,
}

/// Pinned first, then newest first, with a deterministic relkey tiebreak.
fn sort_thumb_candidates(list: &mut [ThumbCandidate]) {
    list.sort_by(|a, b| {
        b.pinned
            .cmp(&a.pinned)
            .then_with(|| b.mtime_unix.cmp(&a.mtime_unix))
            .then_with(|| a.relkey.cmp(&b.relkey))
    });
}

/// Keeps only the highest-priority candidate per `ContentId` in an
/// already-sorted candidate list, merging `wants_medium` (when
/// `merge_wants_medium` is set) and accumulating duplicate `relkey`s so every
/// sharing stub path is recorded in `summary.fetched` on a single fetch.
fn dedup_thumb_candidates(list: &mut Vec<ThumbCandidate>, merge_wants_medium: bool) {
    let mut by_cid: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut deduped: Vec<ThumbCandidate> = Vec::with_capacity(list.len());
    for cand in list.drain(..) {
        if let Some(&idx) = by_cid.get(cand.content_id.as_str()) {
            let winner = &mut deduped[idx];
            if merge_wants_medium {
                winner.wants_medium |= cand.wants_medium;
            }
            winner.extra_relkeys.push(cand.relkey);
            winner.extra_relkeys.extend(cand.extra_relkeys);
        } else {
            let idx = deduped.len();
            by_cid.insert(cand.content_id.as_str().to_owned(), idx);
            deduped.push(cand);
        }
    }
    *list = deduped;
}

/// Budget-aware [`pump_stub_thumbs`]:
/// 1. Prioritizes missing `_small.jpg` grid thumbnails first (never gated by
///    `preview_budget_gb` or by the recency window, so the library grid stays
///    browsable even at a full or zero preview budget).
/// 2. Uses any remaining `max_fetches` slots for missing `_medium.jpg`
///    thumbnails, ordered pinned-first then newest-first, admitting unpinned
///    `_medium.jpg` fetches only while `(previews_dir, budget_bytes)` has
///    headroom so eviction-trimmed medium thumbs are never re-downloaded in a
///    loop. Admission is by the response's declared size before the body is
///    read; a thumb that does not fit leaves the headroom for smaller ones
///    and is remembered (`<content_id>.medsize`), so it costs no request
///    slot in later passes until it fits. A pinned medium thumb is admitted
///    regardless of headroom, but the bytes it writes are still taken off
///    the headroom the unpinned ones after it are admitted against.
///
/// `medium_recency` is the §4.3 download policy for medium thumbs,
/// `Some((prefetch_months, now_unix))`: an UNPINNED stub's `_medium.jpg` is
/// fetched in the background only when the stub is within the
/// `prefetch_months` most recent months (`0` = pinned only), exactly the
/// window [`pump_stub_previews_budgeted`] applies to smart previews. Medium
/// thumbs share `preview_budget_gb` with the previews and this pump runs
/// first, so without the window the whole library's medium tiles would take
/// the space meant for recent previews. Older medium thumbs are fetched on
/// demand ([`fetch_stub_thumbs`]). `None` applies no window.
#[allow(clippy::too_many_arguments)]
pub async fn pump_stub_thumbs_budgeted(
    db: &SyncDb,
    s3: &impl S3Api,
    bucket: &str,
    thumbs_dir: &Path,
    preview_budget: Option<(&Path, u64)>,
    medium_recency: Option<(u32, i64)>,
    cancel: &CancelFlag,
    max_fetches: usize,
) -> Result<StubThumbSummary, TransferError> {
    let mut summary = StubThumbSummary::default();
    if cancel.is_cancelled() {
        summary.cancelled = true;
        return Ok(summary);
    }
    if max_fetches == 0 {
        return Ok(summary);
    }

    let mut pinned_stems: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut newest_live_mtime: std::collections::HashMap<String, i64> =
        std::collections::HashMap::new();
    let mut missing_small: Vec<ThumbCandidate> = Vec::new();
    let mut missing_medium_only: Vec<ThumbCandidate> = Vec::new();

    for (rk, record) in db.iter_items()? {
        if record.deleted || record.kind != Kind::Original {
            continue;
        }
        let Some(cid) = stub_content_id(&record) else {
            continue;
        };
        let mtime_unix = record.mtime_unix_ns.div_euclid(1_000_000_000);
        if record.pinned {
            pinned_stems.insert(cid.as_str().to_owned());
        }
        newest_live_mtime
            .entry(cid.as_str().to_owned())
            .and_modify(|prev| *prev = (*prev).max(mtime_unix))
            .or_insert(mtime_unix);

        if record.state != ItemState::Stub {
            continue;
        }
        let has_small = stub_small_thumb_present(thumbs_dir, &cid)
            || preview_budget
                .is_some_and(|(previews_dir, _)| stub_small_thumb_present(previews_dir, &cid));
        let has_medium = stub_thumb_path(thumbs_dir, &cid, ThumbSize::Medium).is_file()
            || preview_budget.is_some_and(|(previews_dir, _)| {
                stub_thumb_path(previews_dir, &cid, ThumbSize::Medium).is_file()
            });
        let small_throttled = !has_small
            && marker_is_fresh(
                &stub_thumb_missing_marker(thumbs_dir, &cid, ThumbSize::Small),
                STUB_THUMB_RETRY_AFTER,
            );
        let medium_throttled = !has_medium
            && marker_is_fresh(
                &stub_thumb_missing_marker(thumbs_dir, &cid, ThumbSize::Medium),
                STUB_THUMB_RETRY_AFTER,
            );
        let in_window = medium_recency.is_none_or(|(months, now_unix)| {
            within_prefetch_window(record.pinned, mtime_unix, months, now_unix)
        });
        let wants_small = !has_small && !small_throttled;
        let wants_medium = !has_medium && !medium_throttled && in_window;
        if !wants_small && !wants_medium {
            continue;
        }
        let candidate = ThumbCandidate {
            pinned: record.pinned,
            mtime_unix,
            relkey: rk,
            extra_relkeys: Vec::new(),
            content_id: cid,
            wants_medium,
        };
        if wants_small {
            missing_small.push(candidate);
        } else if candidate.wants_medium {
            missing_medium_only.push(candidate);
        }
    }

    sort_thumb_candidates(&mut missing_small);
    dedup_thumb_candidates(&mut missing_small, true);

    let mut fetches = 0usize;
    let mut fetched_set: std::collections::HashSet<RelKey> = std::collections::HashSet::new();

    // Pass 1: fetch `_small.jpg` for every stub lacking its grid tile first,
    // so missing `_medium.jpg` thumbs never starve grid tiles.
    for candidate in missing_small {
        if cancel.is_cancelled() {
            summary.cancelled = true;
            return Ok(summary);
        }
        if fetches >= max_fetches {
            break;
        }
        fetches += 1;
        match fetch_stub_small_thumb(s3, bucket, thumbs_dir, &candidate.content_id).await {
            Ok(ThumbFetch::Fetched) => {
                if fetched_set.insert(candidate.relkey.clone()) {
                    summary.fetched.push(candidate.relkey.clone());
                }
                for extra in &candidate.extra_relkeys {
                    if fetched_set.insert(extra.clone()) {
                        summary.fetched.push(extra.clone());
                    }
                }
                // Only a stub whose medium tile is really missing (and in
                // the window) goes on to pass 2: queueing every stub here
                // would download a second copy of a medium tile that lives
                // in `previews/` and count it against the shared budget.
                if candidate.wants_medium {
                    missing_medium_only.push(candidate);
                }
            }
            Ok(ThumbFetch::NotPublished) => summary.not_published += 1,
            Ok(ThumbFetch::Present) => {
                if candidate.wants_medium {
                    missing_medium_only.push(candidate);
                }
            }
            Ok(ThumbFetch::Throttled) => {}
            Err(e) => {
                log::warn!("stub thumbs (small): {}: {e}", candidate.relkey);
                summary.failed.push((candidate.relkey, e));
            }
        }
    }

    if fetches >= max_fetches || missing_medium_only.is_empty() {
        return Ok(summary);
    }

    // Pass 2: fill `_medium.jpg` with remaining slots, keeping the pinned
    // exception and allowing newer unpinned medium thumbnails to replace older
    // or out-of-window unpinned `_medium.jpg` entries when the store is full
    // (never evicting `.pxy.dng` smart previews from the thumb pump).
    sort_thumb_candidates(&mut missing_medium_only);
    dedup_thumb_candidates(&mut missing_medium_only, false);
    let empty_leases: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut fetched_medium_this_pass: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    let mut budget_tracker: Option<(&Path, u64, Vec<PreviewStoreFile>, BudgetIndex)> =
        match preview_budget {
            Some((previews_dir, budget_bytes)) => {
                let files =
                    collect_preview_store_files(previews_dir, thumbs_dir).unwrap_or_default();
                let index = BudgetIndex::build_with_window(
                    &files,
                    false,
                    &pinned_stems,
                    &empty_leases,
                    &fetched_medium_this_pass,
                    &newest_live_mtime,
                    medium_recency,
                );
                Some((previews_dir, budget_bytes, files, index))
            }
            None => None,
        };

    for candidate in missing_medium_only {
        let ThumbCandidate {
            pinned,
            mtime_unix: cand_mtime,
            relkey: rk,
            extra_relkeys,
            content_id: cid,
            ..
        } = candidate;
        if cancel.is_cancelled() {
            summary.cancelled = true;
            break;
        }
        if fetches >= max_fetches {
            break;
        }
        let mut admit_cap: Option<u64> = if pinned {
            None
        } else if let Some((_, budget_bytes, _, ref index)) = budget_tracker {
            if budget_bytes == 0 {
                continue;
            }
            let reclaimable = index.reclaimable_for(cand_mtime);
            let non_evictable_used = index.used_bytes.saturating_sub(reclaimable);
            let available = budget_bytes.saturating_sub(non_evictable_used);
            if available == 0 {
                // Candidates are sorted newest-first (`cand_mtime` descending)
                // after all pinned items, so no older unpinned candidate can
                // reclaim more medium-thumbnail bytes than `cand_mtime` could.
                break;
            }
            if read_fresh_size_hint(
                &medium_size_hint_path(thumbs_dir, &cid),
                STUB_THUMB_RETRY_AFTER,
            )
            .is_some_and(|len| len > available)
            {
                continue;
            }
            Some(available)
        } else {
            None
        };
        fetches += 1;
        let medium_path = stub_thumb_path(thumbs_dir, &cid, ThumbSize::Medium);
        let res = fetch_stub_thumbs_selected(
            s3,
            bucket,
            thumbs_dir,
            &cid,
            false,
            true,
            STUB_THUMB_RETRY_AFTER,
            &mut admit_cap,
        )
        .await;
        match res {
            Ok(ThumbFetch::Fetched) => {
                fetched_medium_this_pass.insert(cid.as_str().to_owned());
                if pinned {
                    pinned_stems.insert(cid.as_str().to_owned());
                }
                if let Some((previews_dir, budget_bytes, ref mut files, ref mut index)) =
                    budget_tracker
                {
                    let had_reclaimable_for_cid = index.reclaimable_stems.remove(cid.as_str());
                    let mut used_bytes = index.used_bytes;
                    if let Ok(meta) = std::fs::metadata(&medium_path) {
                        let len = meta.len();
                        used_bytes = used_bytes.saturating_add(len);
                        files.push(PreviewStoreFile {
                            path: medium_path,
                            stem: cid.as_str().to_owned(),
                            len,
                            is_proxy: false,
                            modified: meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
                        });
                    }
                    let mut evicted_any = false;
                    if used_bytes > budget_bytes {
                        let evict_threshold = if pinned { i64::MAX } else { cand_mtime };
                        let in_recency = |res_mtime: i64| -> bool {
                            medium_recency.is_none_or(|(months, now_unix)| {
                                within_prefetch_window(false, res_mtime, months, now_unix)
                            })
                        };
                        let mut evict_indices: Vec<usize> = files
                            .iter()
                            .enumerate()
                            .filter(|(_, e)| {
                                if e.is_proxy
                                    || pinned_stems.contains(&e.stem)
                                    || fetched_medium_this_pass.contains(&e.stem)
                                {
                                    return false;
                                }
                                match newest_live_mtime.get(&e.stem) {
                                    None => true,
                                    Some(&res_mtime) => {
                                        !in_recency(res_mtime) || res_mtime < evict_threshold
                                    }
                                }
                            })
                            .map(|(idx, _)| idx)
                            .collect();
                        evict_indices.sort_by(|&ia, &ib| {
                            let rank = |e: &PreviewStoreFile| -> (u8, i64) {
                                match newest_live_mtime.get(&e.stem) {
                                    None => (0, i64::MIN),
                                    Some(&t) if !in_recency(t) => (1, t),
                                    Some(&t) => (2, t),
                                }
                            };
                            let ea = &files[ia];
                            let eb = &files[ib];
                            rank(ea)
                                .cmp(&rank(eb))
                                .then_with(|| ea.modified.cmp(&eb.modified))
                                .then_with(|| ea.path.cmp(&eb.path))
                        });
                        let mut removed_paths: std::collections::HashSet<PathBuf> =
                            std::collections::HashSet::new();
                        let mut evicted_this_step: Vec<String> = Vec::new();
                        for idx in evict_indices {
                            if used_bytes <= budget_bytes {
                                break;
                            }
                            let entry = &files[idx];
                            match unlink_preview_store_file_accounted(
                                None,
                                &entry.stem,
                                &entry.path,
                            ) {
                                Ok(UnlinkOutcome::Removed) => {
                                    used_bytes = used_bytes.saturating_sub(entry.len);
                                    write_size_hint(
                                        &thumbs_dir.join(format!("{}.medsize", entry.stem)),
                                        entry.len,
                                    );
                                    evicted_this_step.push(entry.stem.clone());
                                    summary.evicted_medium_stems.push(entry.stem.clone());
                                    removed_paths.insert(entry.path.clone());
                                }
                                Ok(UnlinkOutcome::NotFound) => {
                                    used_bytes = used_bytes.saturating_sub(entry.len);
                                    evicted_this_step.push(entry.stem.clone());
                                    summary.evicted_medium_stems.push(entry.stem.clone());
                                    removed_paths.insert(entry.path.clone());
                                }
                                Ok(UnlinkOutcome::Leased) | Err(_) => {}
                            }
                        }
                        if !removed_paths.is_empty() {
                            evicted_any = true;
                            files.retain(|e| !removed_paths.contains(&e.path));
                            if !evicted_this_step.is_empty() {
                                let _ = prune_medium_aliases_for_stems(
                                    thumbs_dir,
                                    previews_dir,
                                    &evicted_this_step,
                                );
                            }
                        }
                    }
                    if evicted_any || had_reclaimable_for_cid {
                        *index = BudgetIndex::build_with_window(
                            files,
                            false,
                            &pinned_stems,
                            &empty_leases,
                            &fetched_medium_this_pass,
                            &newest_live_mtime,
                            medium_recency,
                        );
                    } else {
                        index.used_bytes = used_bytes;
                    }
                }
                if fetched_set.insert(rk.clone()) {
                    summary.fetched.push(rk);
                }
                for extra in extra_relkeys {
                    if fetched_set.insert(extra.clone()) {
                        summary.fetched.push(extra);
                    }
                }
            }
            Ok(ThumbFetch::NotPublished) => summary.not_published += 1,
            Ok(ThumbFetch::Present | ThumbFetch::Throttled) => {}
            Err(e) => {
                log::warn!("stub thumbs (medium): {rk}: {e}");
                summary.failed.push((rk, e));
            }
        }
    }

    Ok(summary)
}

// ---------------------------------------------------------------------------
// §4.3 / §4.4 smart-preview (`.pxy.dng`) download, recency prefetch, and
// `preview_budget_gb` LRU store eviction.
// ---------------------------------------------------------------------------

/// Cap on one smart-preview `.pxy.dng` object. A 2560 px 16-bit 3-channel
/// lossless-JPEG DNG is typically 6–15 MiB (and at most ~38 MiB even
/// uncompressed); 64 MiB bounds a hostile or mislabeled bucket object before
/// reading it into memory (`tests/download_size_cap.rs` threat model).
pub const MAX_STUB_PREVIEW_BYTES: usize = 64 * 1024 * 1024;

/// Seconds per prefetch "month" in `preview_prefetch_months` (§4.3).
const PREFETCH_MONTH_SECS: i64 = 30 * 24 * 60 * 60;

/// The local file a stub's fetched smart preview lives at (§4.3):
/// `<previews_dir>/<content_id>.pxy.dng`.
pub fn stub_preview_path(previews_dir: &Path, content_id: &ContentId) -> PathBuf {
    previews_dir.join(format!("{}{PROXY_FILE_SUFFIX}", content_id.as_str()))
}

/// `true` when the `.pxy.dng` smart preview for `content_id` is present and
/// non-empty in `previews_dir`.
pub fn stub_preview_present(previews_dir: &Path, content_id: &ContentId) -> bool {
    std::fs::metadata(stub_preview_path(previews_dir, content_id))
        .is_ok_and(|m| m.is_file() && m.len() > 0)
}

/// Negative-cache marker written when the bucket has no `.pxy.dng` for
/// `content_id` yet; its mtime is when we last asked.
fn stub_preview_missing_marker(previews_dir: &Path, content_id: &ContentId) -> PathBuf {
    previews_dir.join(format!("{}.noproxy", content_id.as_str()))
}

/// `true` when a recent `.noproxy` negative-cache marker for `content_id` is
/// still within [`STUB_THUMB_RETRY_AFTER`], so an on-demand fetch will return
/// [`PreviewFetch::Throttled`] without hitting the network.
pub fn stub_preview_is_throttled(previews_dir: &Path, content_id: &ContentId) -> bool {
    marker_is_fresh(
        &stub_preview_missing_marker(previews_dir, content_id),
        STUB_THUMB_RETRY_AFTER,
    )
}

/// The outcome of one [`fetch_stub_preview`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreviewFetch {
    /// The `.pxy.dng` was already present locally (its mtime was bumped for LRU).
    Present,
    /// The `.pxy.dng` was downloaded, tag-validated, and atomically installed.
    Fetched,
    /// The bucket has no `.pxy.dng` for this content yet. A `.noproxy` marker
    /// throttles repeat requests.
    NotPublished,
    /// A recent `.noproxy` marker is still fresh; the bucket was not asked.
    /// The marker records either a `NotPublished` answer or a REJECTED
    /// object (one that failed §4.2 validation or is over
    /// [`MAX_STUB_PREVIEW_BYTES`]): the bucket would return the same bytes
    /// again, so neither an editor open nor the prefetch pump downloads them
    /// a second time until the delay expires.
    Throttled,
}

/// Fetches `.rrcloud/v1/previews/<content_id>.pxy.dng` into `previews_dir`
/// (§4.3 on-open fetch and recency prefetch), validating the §4.2
/// `RapidRawCloud/pxy1` DNG `Software` tag before atomic installation.
///
/// An object that fails validation, or whose body is over
/// [`MAX_STUB_PREVIEW_BYTES`], is reported as the error it is
/// ([`TransferError::PreviewInvalid`] / [`S3Error::BodyCapExceeded`]) AND
/// remembered behind the `.noproxy` marker, so calls inside
/// [`STUB_THUMB_RETRY_AFTER`] return [`PreviewFetch::Throttled`] without a
/// request.
pub async fn fetch_stub_preview(
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    content_id: &ContentId,
) -> Result<PreviewFetch, TransferError> {
    fetch_stub_preview_with(s3, bucket, previews_dir, content_id, STUB_THUMB_RETRY_AFTER).await
}

/// [`fetch_stub_preview`] with an explicit negative-cache lifetime.
pub async fn fetch_stub_preview_with(
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    content_id: &ContentId,
    retry_after: std::time::Duration,
) -> Result<PreviewFetch, TransferError> {
    fetch_stub_preview_cancellable_with(
        s3,
        bucket,
        previews_dir,
        content_id,
        retry_after,
        &CancelFlag::new(),
    )
    .await
}

/// [`fetch_stub_preview`] for a caller whose interest in the preview can end
/// before the fetch does — the editor's on-open fetch (§4.3), where the user
/// selecting another photo supersedes this one.
///
/// Raising `cancel` ends the call with [`TransferError::Cancelled`] at the
/// next of: before the request is sent, while waiting for the response
/// headers, between (and while waiting for) body chunks, before validation,
/// and before installation. The waits are raced against the flag (polled
/// every [`CANCEL_POLL_INTERVAL`]), so a stalled connection does not hold a
/// superseded fetch — and its buffer of up to [`MAX_STUB_PREVIEW_BYTES`] —
/// until the request times out. A cancelled fetch installs nothing and
/// writes no marker. Bounding how many of these run at once is the caller's
/// job (the crate's async paths never spawn).
pub async fn fetch_stub_preview_cancellable(
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    content_id: &ContentId,
    cancel: &CancelFlag,
) -> Result<PreviewFetch, TransferError> {
    fetch_stub_preview_cancellable_with(
        s3,
        bucket,
        previews_dir,
        content_id,
        STUB_THUMB_RETRY_AFTER,
        cancel,
    )
    .await
}

/// [`fetch_stub_preview_cancellable`] with an explicit negative-cache
/// lifetime.
pub async fn fetch_stub_preview_cancellable_with(
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    content_id: &ContentId,
    retry_after: std::time::Duration,
    cancel: &CancelFlag,
) -> Result<PreviewFetch, TransferError> {
    match fetch_stub_preview_admitted(
        s3,
        bucket,
        previews_dir,
        content_id,
        retry_after,
        cancel,
        None,
    )
    .await?
    {
        PreviewAttempt::Done(outcome) => Ok(outcome),
        // Unreachable without a budget; read as "nothing installed".
        PreviewAttempt::OverBudget => Ok(PreviewFetch::Throttled),
    }
}

fn same_cached_file_meta(
    open_file: &std::fs::File,
    dng_path: &Path,
    path_meta: &std::fs::Metadata,
) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = dng_path;
        let Ok(open_meta) = open_file.metadata() else {
            return false;
        };
        open_meta.dev() == path_meta.dev() && open_meta.ino() == path_meta.ino()
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let Ok(open_meta) = open_file.metadata() else {
            return false;
        };
        if !path_meta.is_file() || open_meta.len() != path_meta.len() {
            return false;
        }
        let mut hasher = blake3::Hasher::new();
        let mut offset = 0u64;
        let mut buf = [0u8; 64 * 1024];
        loop {
            match open_file.seek_read(&mut buf, offset) {
                Ok(0) => break,
                Ok(n) => {
                    hasher.update(&buf[..n]);
                    offset += n as u64;
                }
                Err(_) => return false,
            }
        }
        let open_b3 = Blake3Hex::from_hash(&hasher.finalize());
        blake3_of_file(dng_path).is_ok_and(|path_b3| path_b3 == open_b3)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = dng_path;
        open_file.metadata().is_ok_and(|m| {
            m.len() == path_meta.len() && m.modified().ok() == path_meta.modified().ok()
        })
    }
}

/// Same as [`invalidate_cached_stub_preview_version`], also returning the exact
/// number of resident bytes actually unlinked during this call (`0` when the
/// file was already gone, replaced by a newer version, or could not be removed).
pub fn invalidate_cached_stub_preview_reclaimed(
    dng_path: &Path,
    failed_file: Option<&std::fs::File>,
    confirmed_invalid: bool,
) -> (bool, u64) {
    invalidate_or_reject_cached_stub_preview_inner(dng_path, failed_file, confirmed_invalid, false)
}

/// Removes a cached `.pxy.dng` confirmed to carry a stale exposure record for
/// its content ID, durably recording that rejected `.pxy.dng`'s `Blake3Hex` in
/// `<content_id>.badpxy` (and optionally touching `<content_id>.noproxy`) so
/// subsequent fetches keep rejecting that exact preview version even after
/// `.noproxy` expires or the original is evicted to a stub.
pub fn reject_cached_stub_preview_reclaimed(
    dng_path: &Path,
    failed_file: Option<&std::fs::File>,
    touch_retry_marker: bool,
) -> (bool, u64) {
    invalidate_or_reject_cached_stub_preview_inner(dng_path, failed_file, touch_retry_marker, true)
}

fn invalidate_or_reject_cached_stub_preview_inner(
    dng_path: &Path,
    failed_file: Option<&std::fs::File>,
    touch_retry_marker: bool,
    record_rejected_hash: bool,
) -> (bool, u64) {
    let mut acct = lock_preview_cache_accounting();
    let mut rejected_hash: Option<Blake3Hex> = None;
    let reclaimed = match std::fs::metadata(dng_path) {
        Ok(path_meta) => {
            if let Some(open_file) = failed_file {
                if !same_cached_file_meta(open_file, dng_path, &path_meta) {
                    return (false, 0);
                }
            }
            if record_rejected_hash {
                rejected_hash = blake3_of_file(dng_path).ok();
            }
            match std::fs::remove_file(dng_path) {
                Ok(()) => path_meta.len(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if !touch_retry_marker && !record_rejected_hash {
                        return (false, 0);
                    }
                    0
                }
                Err(_) => return (false, 0),
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if !touch_retry_marker && !record_rejected_hash {
                return (false, 0);
            }
            0
        }
        Err(_) => return (false, 0),
    };
    if reclaimed > 0 {
        if let Some(dir) = dng_path.parent() {
            acct.note_dir_delta(dir, 0, reclaimed);
        }
    }
    if touch_retry_marker || rejected_hash.is_some() {
        if let (Some(dir), Some(name)) = (
            dng_path.parent(),
            dng_path.file_name().and_then(|n| n.to_str()),
        ) {
            if let Some(stem) = name.strip_suffix(PROXY_FILE_SUFFIX) {
                if let Some(ref h) = rejected_hash {
                    record_rejected_preview_hash_locked(dir, stem, h);
                }
                if touch_retry_marker {
                    touch_marker(&dir.join(format!("{stem}.noproxy")));
                }
            }
        }
    }
    (true, reclaimed)
}

/// Removes a cached `.pxy.dng` file at `dng_path` when it still matches the
/// open `failed_file` version that failed decoding (`None` matches whatever is
/// currently at `dng_path`) and, when `confirmed_invalid` is `true`, records
/// its sibling `<content_id>.noproxy` negative-cache marker under the same lock
/// as [`install_cached_stub_preview`]. Returns `true` if the target version was
/// invalidated and `false` if a newer replacement file was preserved or if
/// deleting the cached file failed.
pub fn invalidate_cached_stub_preview_version(
    dng_path: &Path,
    failed_file: Option<&std::fs::File>,
    confirmed_invalid: bool,
) -> bool {
    invalidate_cached_stub_preview_reclaimed(dng_path, failed_file, confirmed_invalid).0
}

/// Unconditional path-based wrapper around
/// [`invalidate_cached_stub_preview_version`] (`failed_file = None`).
pub fn invalidate_cached_stub_preview(dng_path: &Path, confirmed_invalid: bool) {
    let _ = invalidate_cached_stub_preview_version(dng_path, None, confirmed_invalid);
}

/// How often a cancellable fetch looks at its [`CancelFlag`] while it waits
/// on the network. The flag is a plain atomic with no waker (see
/// [`CancelFlag`]), so a wait is raced against this poll.
pub const CANCEL_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(25);

/// Resolves once `cancel` is raised (never, for a flag nobody raises).
async fn until_cancelled(cancel: &CancelFlag) {
    while !cancel.is_cancelled() {
        tokio::time::sleep(CANCEL_POLL_INTERVAL).await;
    }
}

/// [`ByteStream::collect_capped`] that gives up when `cancel` is raised:
/// `Ok(None)` on cancellation, dropping what was buffered so far (and, with
/// the stream, the connection's unread remainder).
async fn collect_capped_cancellable(
    mut body: crate::s3::ByteStream,
    max_bytes: usize,
    cancel: &CancelFlag,
) -> Result<Option<bytes::Bytes>, S3Error> {
    use futures::TryStreamExt;

    let mut buf = bytes::BytesMut::new();
    loop {
        let chunk = tokio::select! {
            biased;
            () = until_cancelled(cancel) => return Ok(None),
            chunk = body.try_next() => chunk?,
        };
        let Some(chunk) = chunk else {
            return Ok(Some(buf.freeze()));
        };
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(S3Error::BodyCapExceeded { cap: max_bytes });
        }
        buf.extend_from_slice(&chunk);
    }
}

/// What [`fetch_stub_preview_admitted`] did.
enum PreviewAttempt {
    /// The fetch ran to one of the public outcomes.
    Done(PreviewFetch),
    /// The preview is larger than the caller's remaining `preview_budget_gb`
    /// headroom: not installed, its size remembered (`.pxysize`).
    OverBudget,
}

/// The one implementation of the smart-preview fetch, behind both the direct
/// fetch ([`fetch_stub_preview`] and friends, `remaining = None`) and the
/// budgeted prefetch pump (`remaining = Some(headroom)`), so the two cannot
/// drift apart on validation, the negative cache, or cancellation.
///
/// With `remaining`, the preview is admitted on the response's declared size
/// BEFORE the body is read (and again on the body, the authority on what
/// lands on disk): a preview that does not fit is neither downloaded nor
/// installed, the headroom is left untouched, and the size is written to
/// `<content_id>.pxysize`. An installed preview's bytes are taken off
/// `remaining`.
async fn fetch_stub_preview_admitted(
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    content_id: &ContentId,
    retry_after: std::time::Duration,
    cancel: &CancelFlag,
    remaining: Option<&mut u64>,
) -> Result<PreviewAttempt, TransferError> {
    let dest = stub_preview_path(previews_dir, content_id);
    if stub_preview_present(previews_dir, content_id) {
        let _ = crate::mtime::set_mtime(&dest, std::time::SystemTime::now());
        return Ok(PreviewAttempt::Done(PreviewFetch::Present));
    }
    let marker = stub_preview_missing_marker(previews_dir, content_id);
    if marker_is_fresh(&marker, retry_after) {
        return Ok(PreviewAttempt::Done(PreviewFetch::Throttled));
    }
    if cancel.is_cancelled() {
        return Err(TransferError::Cancelled);
    }
    std::fs::create_dir_all(previews_dir).map_err(|e| io_err(previews_dir, e))?;

    let key = preview_key(content_id);
    let got = tokio::select! {
        biased;
        () = until_cancelled(cancel) => return Err(TransferError::Cancelled),
        got = s3.get_object(bucket, &key, None) => got,
    };
    let output = match got {
        Ok(output) => output,
        Err(e) if e.is_no_such_key() => {
            if cancel.is_cancelled() {
                return Err(TransferError::Cancelled);
            }
            touch_marker(&marker);
            return Ok(PreviewAttempt::Done(PreviewFetch::NotPublished));
        }
        Err(e) => return Err(e.into()),
    };

    if cancel.is_cancelled() {
        return Err(TransferError::Cancelled);
    }

    // Rejections that are a property of the stored object — over the lane's
    // cap, or not a valid proxy DNG — are remembered behind the `.noproxy`
    // marker. Without it the newest few bad objects are re-downloaded (up to
    // 64 MiB each) by every editor open and take every prefetch slot of
    // every cycle, so the older valid previews behind them are never reached.
    let declared = output.content_length;
    if declared > MAX_STUB_PREVIEW_BYTES as u64 {
        if cancel.is_cancelled() {
            return Err(TransferError::Cancelled);
        }
        touch_marker(&marker);
        return Err(S3Error::BodyCapExceeded {
            cap: MAX_STUB_PREVIEW_BYTES,
        }
        .into());
    }
    if remaining.as_deref().is_some_and(|rem| declared > *rem) {
        if cancel.is_cancelled() {
            return Err(TransferError::Cancelled);
        }
        write_size_hint(&preview_size_hint_path(previews_dir, content_id), declared);
        return Ok(PreviewAttempt::OverBudget);
    }
    let bytes = match collect_capped_cancellable(output.body, MAX_STUB_PREVIEW_BYTES, cancel).await
    {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Err(TransferError::Cancelled),
        Err(e) => {
            if cancel.is_cancelled() {
                return Err(TransferError::Cancelled);
            }
            if is_body_cap_exceeded(&e) {
                touch_marker(&marker);
            }
            return Err(e.into());
        }
    };
    if cancel.is_cancelled() {
        return Err(TransferError::Cancelled);
    }
    let body_hash = Blake3Hex::from_bytes(&bytes);
    if crate::proxy::validate_proxy_dng(&bytes).is_err()
        || crate::proxy::read_as_shot_exposure(&bytes).is_none()
        || is_rejected_preview_hash(previews_dir, content_id, &body_hash)
    {
        if cancel.is_cancelled() {
            return Err(TransferError::Cancelled);
        }
        touch_marker(&marker);
        return Err(TransferError::PreviewInvalid {
            content_id: content_id.clone(),
        });
    }
    if cancel.is_cancelled() {
        return Err(TransferError::Cancelled);
    }
    // The body is the authority on what lands on disk.
    let len = bytes.len() as u64;
    if remaining.as_deref().is_some_and(|rem| len > *rem) {
        write_size_hint(&preview_size_hint_path(previews_dir, content_id), len);
        return Ok(PreviewAttempt::OverBudget);
    }
    install_cached_stub_preview_inner(previews_dir, content_id, &bytes, Some(cancel))?;
    if let Some(rem) = remaining {
        *rem -= len;
    }
    Ok(PreviewAttempt::Done(PreviewFetch::Fetched))
}

/// What one [`pump_stub_previews`] pass did.
#[derive(Debug, Default)]
pub struct StubPreviewSummary {
    /// Stubs whose `.pxy.dng` smart preview was fetched this pass.
    pub fetched: Vec<RelKey>,
    /// Stubs the bucket has no smart preview for yet (marker written).
    pub not_published: usize,
    /// Stubs whose fetch failed with a transport/I/O/validation error.
    pub failed: Vec<(RelKey, TransferError)>,
    /// Durable `_medium.jpg` content stems evicted during budget admission.
    pub evicted_medium_stems: Vec<String>,
    /// `true` when the pass stopped early on the [`CancelFlag`].
    pub cancelled: bool,
}

/// Prefetches smart previews (`.pxy.dng`) for `Stub` originals within the
/// §4.3 recency window (`prefetch_months`, plus any `pinned` stubs regardless
/// of age), newest first, bounded to `max_fetches` network round-trips per
/// pass. When `prefetch_months == 0`, only `pinned` stubs are prefetched in
/// the background (unpinned stubs still fetch on first editor open).
#[allow(clippy::too_many_arguments)]
pub async fn pump_stub_previews(
    db: &SyncDb,
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    prefetch_months: u32,
    now_unix: i64,
    cancel: &CancelFlag,
    max_fetches: usize,
) -> Result<StubPreviewSummary, TransferError> {
    pump_stub_previews_budgeted(
        db,
        s3,
        bucket,
        previews_dir,
        None,
        prefetch_months,
        now_unix,
        cancel,
        max_fetches,
    )
    .await
}

/// RAW file extensions whose `pinned` resident (`Hydrated`/`Synced`) originals
/// should still have their `.pxy.dng` smart preview prefetched so Low-RAM
/// devices can edit pinned photos offline without decoding the full RAW.
const PREFETCHABLE_RAW_EXTENSIONS: &[&str] = &[
    "dng", "pro", "ari", "crw", "cr2", "cr3", "bay", "raw", "erf", "raf", "3fr", "fff", "iiq",
    "kdc", "k25", "dcs", "dcr", "mos", "rwl", "mef", "mrw", "nef", "nrw", "orf", "rw2", "pef",
    "ptx", "srw", "x3f", "arw", "srf", "sr2",
];

fn is_raw_relkey(rk: &RelKey) -> bool {
    Path::new(rk.as_str())
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| {
            PREFETCHABLE_RAW_EXTENSIONS
                .iter()
                .any(|cand| ext.eq_ignore_ascii_case(cand))
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnlinkOutcome {
    Removed,
    NotFound,
    Leased,
}

/// Registry of active smart-preview reader leases, synchronizing lease
/// acquisition against preview-store unlinks under one mutex so neither
/// [`pump_stub_previews_budgeted_with_leases`] nor
/// [`enforce_preview_store_budget_with_leases`] can unlink a `.pxy.dng`
/// between editor handle lookup and decoder read.
#[derive(Clone, Debug, Default)]
pub struct PreviewLeaseSet {
    inner: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
}

/// RAII reader lease acquired from [`PreviewLeaseSet::acquire`].
#[derive(Debug)]
pub struct PreviewLeaseGuard {
    set: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    stem: String,
}

impl Drop for PreviewLeaseGuard {
    fn drop(&mut self) {
        let mut map = self.set.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = map.get_mut(&self.stem) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                map.remove(&self.stem);
            }
        }
    }
}

impl PreviewLeaseSet {
    /// Creates an empty lease registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquires a reader lease for `content_id`.
    pub fn acquire(&self, content_id: &ContentId) -> std::sync::Arc<PreviewLeaseGuard> {
        let stem = content_id.as_str().to_owned();
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        *map.entry(stem.clone()).or_insert(0) += 1;
        drop(map);
        std::sync::Arc::new(PreviewLeaseGuard {
            set: std::sync::Arc::clone(&self.inner),
            stem,
        })
    }

    /// Snapshot of currently leased content-ID stems (for admission planning).
    pub fn snapshot_stems(&self) -> std::collections::HashSet<String> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    fn remove_file_if_unleased(&self, stem: &str, path: &Path) -> std::io::Result<UnlinkOutcome> {
        let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if map.get(stem).copied().unwrap_or(0) > 0 {
            return Ok(UnlinkOutcome::Leased);
        }
        match std::fs::remove_file(path) {
            Ok(()) => Ok(UnlinkOutcome::Removed),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(UnlinkOutcome::NotFound),
            Err(e) => Err(e),
        }
    }
}

fn unlink_preview_store_file(
    leases: Option<&PreviewLeaseSet>,
    stem: &str,
    path: &Path,
) -> std::io::Result<UnlinkOutcome> {
    match leases {
        Some(l) => l.remove_file_if_unleased(stem, path),
        None => match std::fs::remove_file(path) {
            Ok(()) => Ok(UnlinkOutcome::Removed),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(UnlinkOutcome::NotFound),
            Err(e) => Err(e),
        },
    }
}

fn unlink_preview_store_file_accounted(
    leases: Option<&PreviewLeaseSet>,
    stem: &str,
    path: &Path,
) -> std::io::Result<UnlinkOutcome> {
    let mut acct = lock_preview_cache_accounting();
    let prev_len = std::fs::metadata(path)
        .ok()
        .filter(|m| m.is_file())
        .map_or(0, |m| m.len());
    let out = unlink_preview_store_file(leases, stem, path)?;
    if matches!(out, UnlinkOutcome::Removed) {
        if let Some(dir) = path.parent() {
            acct.note_dir_delta(dir, 0, prev_len);
        }
    }
    Ok(out)
}

struct BudgetIndex {
    used_bytes: u64,
    always_reclaimable_bytes: u64,
    /// Resident in-window unpinned entries sorted ascending by photo `mtime`,
    /// paired with cumulative byte prefix sums for `O(log M)` range queries.
    window_prefix: Vec<(i64, u64)>,
    /// Content stems currently counted as reclaimable in this index.
    reclaimable_stems: std::collections::HashSet<String>,
}

impl BudgetIndex {
    fn build(
        files: &[PreviewStoreFile],
        pinned_stems: &std::collections::HashSet<String>,
        leased_stems: &std::collections::HashSet<String>,
        fetched_this_pass: &std::collections::HashSet<String>,
        newest_live_mtime: &std::collections::HashMap<String, i64>,
        prefetch_months: u32,
        now_unix: i64,
    ) -> Self {
        Self::build_with_window(
            files,
            true,
            pinned_stems,
            leased_stems,
            fetched_this_pass,
            newest_live_mtime,
            Some((prefetch_months, now_unix)),
        )
    }

    fn build_with_window(
        files: &[PreviewStoreFile],
        allow_proxy_eviction: bool,
        pinned_stems: &std::collections::HashSet<String>,
        leased_stems: &std::collections::HashSet<String>,
        fetched_this_pass: &std::collections::HashSet<String>,
        newest_live_mtime: &std::collections::HashMap<String, i64>,
        recency: Option<(u32, i64)>,
    ) -> Self {
        let mut used_bytes = 0u64;
        let mut always_reclaimable_bytes = 0u64;
        let mut in_window: Vec<(i64, u64)> = Vec::new();
        let mut reclaimable_stems: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        for e in files {
            used_bytes = used_bytes.saturating_add(e.len);
            if (!allow_proxy_eviction && e.is_proxy)
                || pinned_stems.contains(&e.stem)
                || leased_stems.contains(&e.stem)
                || fetched_this_pass.contains(&e.stem)
            {
                continue;
            }
            reclaimable_stems.insert(e.stem.clone());
            match newest_live_mtime.get(&e.stem) {
                None => {
                    always_reclaimable_bytes = always_reclaimable_bytes.saturating_add(e.len);
                }
                Some(&t)
                    if recency.is_some_and(|(months, now_unix)| {
                        !within_prefetch_window(false, t, months, now_unix)
                    }) =>
                {
                    always_reclaimable_bytes = always_reclaimable_bytes.saturating_add(e.len);
                }
                Some(&t) => {
                    in_window.push((t, e.len));
                }
            }
        }
        in_window.sort_unstable_by_key(|&(t, _)| t);
        let mut acc = 0u64;
        let window_prefix = in_window
            .into_iter()
            .map(|(t, len)| {
                acc = acc.saturating_add(len);
                (t, acc)
            })
            .collect();
        Self {
            used_bytes,
            always_reclaimable_bytes,
            window_prefix,
            reclaimable_stems,
        }
    }

    fn reclaimable_for(&self, cand_mtime: i64) -> u64 {
        let older_count = self
            .window_prefix
            .partition_point(|&(res_mtime, _)| res_mtime < cand_mtime);
        let older_in_window = if older_count == 0 {
            0
        } else {
            self.window_prefix[older_count - 1].1
        };
        self.always_reclaimable_bytes
            .saturating_add(older_in_window)
    }
}

/// Budget-aware [`pump_stub_previews`]: when `preview_budget`
/// (`Some((thumbs_dir, budget_bytes))`) is supplied, `pinned` items (both
/// `Stub`s and hydrated/synced RAWs so Low-RAM devices can edit pinned photos
/// offline without decoding full RAWs) always prefetch regardless of budget,
/// while unpinned recency prefetches are admitted when they fit within
/// remaining budget headroom **or** within `budget_bytes` after evicting older
/// / out-of-window unpinned resident entries.
#[allow(clippy::too_many_arguments)]
pub async fn pump_stub_previews_budgeted(
    db: &SyncDb,
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    preview_budget: Option<(&Path, u64)>,
    prefetch_months: u32,
    now_unix: i64,
    cancel: &CancelFlag,
    max_fetches: usize,
) -> Result<StubPreviewSummary, TransferError> {
    pump_stub_previews_budgeted_with_leases(
        db,
        s3,
        bucket,
        previews_dir,
        preview_budget,
        None,
        prefetch_months,
        now_unix,
        cancel,
        max_fetches,
    )
    .await
}

/// Lease-synchronized [`pump_stub_previews_budgeted`]: protects any preview
/// holding a live [`PreviewLeaseSet`] reader lease during both candidate
/// admission and post-install eviction unlinks (checked under the lease mutex).
#[allow(clippy::too_many_arguments)]
pub async fn pump_stub_previews_budgeted_with_leases(
    db: &SyncDb,
    s3: &impl S3Api,
    bucket: &str,
    previews_dir: &Path,
    preview_budget: Option<(&Path, u64)>,
    leases: Option<&PreviewLeaseSet>,
    prefetch_months: u32,
    now_unix: i64,
    cancel: &CancelFlag,
    max_fetches: usize,
) -> Result<StubPreviewSummary, TransferError> {
    let mut summary = StubPreviewSummary::default();
    if cancel.is_cancelled() {
        summary.cancelled = true;
        return Ok(summary);
    }
    if max_fetches == 0 {
        return Ok(summary);
    }

    let mut pinned_stems: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut newest_live_mtime: std::collections::HashMap<String, i64> =
        std::collections::HashMap::new();
    let mut candidates: Vec<(bool, i64, RelKey, ContentId)> = Vec::new();

    for (rk, record) in db.iter_items()? {
        if record.deleted || record.kind != Kind::Original {
            continue;
        }
        let mtime_unix = record.mtime_unix_ns.div_euclid(1_000_000_000);
        if let Some(cid) = stub_content_id(&record) {
            if record.pinned {
                pinned_stems.insert(cid.as_str().to_owned());
            }
            newest_live_mtime
                .entry(cid.as_str().to_owned())
                .and_modify(|prev| *prev = (*prev).max(mtime_unix))
                .or_insert(mtime_unix);

            let eligible_state = record.state == ItemState::Stub
                || (record.pinned
                    && matches!(record.state, ItemState::Hydrated | ItemState::Synced)
                    && is_raw_relkey(&rk));
            if !eligible_state {
                continue;
            }
            if !within_prefetch_window(record.pinned, mtime_unix, prefetch_months, now_unix) {
                continue;
            }
            if !record.pinned && matches!(preview_budget, Some((_, 0))) {
                continue;
            }
            if stub_preview_present(previews_dir, &cid)
                || marker_is_fresh(
                    &stub_preview_missing_marker(previews_dir, &cid),
                    STUB_THUMB_RETRY_AFTER,
                )
            {
                continue;
            }
            let has_dims = record
                .w
                .zip(record.h)
                .filter(|&(w, h)| w > 0 && h > 0)
                .or_else(|| {
                    db.get_preview_dims(&cid)
                        .ok()
                        .flatten()
                        .filter(|&(w, h)| w > 0 && h > 0)
                })
                .is_some();
            if !has_dims {
                continue;
            }
            candidates.push((record.pinned, mtime_unix, rk, cid));
        }
    }

    // Pinned items first, then most recent photos first, deterministic relkey
    // tiebreak; deduplicate by `ContentId` after sorting so multiple copies of
    // the same RAW are represented by their pinned or newest copy and consume
    // at most one fetch slot per distinct preview object.
    candidates.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let mut seen_preview_cids: std::collections::HashSet<String> = std::collections::HashSet::new();
    candidates.retain(|(_, _, _, cid)| seen_preview_cids.insert(cid.as_str().to_owned()));

    let mut fetched_this_pass: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut leased_snapshot: std::collections::HashSet<String> = leases.map_or_else(
        std::collections::HashSet::new,
        PreviewLeaseSet::snapshot_stems,
    );
    let mut budget_tracker: Option<(&Path, u64, Vec<PreviewStoreFile>, BudgetIndex)> =
        match preview_budget {
            Some((thumbs_dir, budget_bytes)) => {
                let files =
                    collect_preview_store_files(previews_dir, thumbs_dir).unwrap_or_default();
                let index = BudgetIndex::build(
                    &files,
                    &pinned_stems,
                    &leased_snapshot,
                    &fetched_this_pass,
                    &newest_live_mtime,
                    prefetch_months,
                    now_unix,
                );
                Some((thumbs_dir, budget_bytes, files, index))
            }
            None => None,
        };

    let mut fetches = 0usize;
    for (pinned, cand_mtime, rk, cid) in candidates {
        if fetches >= max_fetches {
            break;
        }
        if cancel.is_cancelled() {
            summary.cancelled = true;
            break;
        }
        let mut admit_cap: Option<u64> = if pinned {
            None
        } else if let Some((_, budget_bytes, _, ref index)) = budget_tracker {
            let reclaimable = index.reclaimable_for(cand_mtime);
            let non_evictable_used = index.used_bytes.saturating_sub(reclaimable);
            let available = budget_bytes.saturating_sub(non_evictable_used);
            if available == 0 {
                // Candidates are sorted newest-first (`cand_mtime` descending)
                // after all pinned items, so no older unpinned candidate can
                // reclaim more bytes than `cand_mtime` could.
                break;
            }
            if preview_hint_exceeds(previews_dir, &cid, Some(available)) {
                continue;
            }
            Some(available)
        } else {
            None
        };

        fetches += 1;
        match fetch_stub_preview_admitted(
            s3,
            bucket,
            previews_dir,
            &cid,
            STUB_THUMB_RETRY_AFTER,
            cancel,
            admit_cap.as_mut(),
        )
        .await
        {
            Ok(PreviewAttempt::Done(PreviewFetch::Fetched)) => {
                fetched_this_pass.insert(cid.as_str().to_owned());
                if pinned {
                    pinned_stems.insert(cid.as_str().to_owned());
                }
                if let Some((thumbs_dir, budget_bytes, ref mut files, ref mut index)) =
                    budget_tracker
                {
                    let had_reclaimable_for_cid = index.reclaimable_stems.remove(cid.as_str());
                    let installed_path = stub_preview_path(previews_dir, &cid);
                    let mut used_bytes = index.used_bytes;
                    if let Ok(meta) = std::fs::metadata(&installed_path) {
                        let len = meta.len();
                        used_bytes = used_bytes.saturating_add(len);
                        files.push(PreviewStoreFile {
                            path: installed_path,
                            stem: cid.as_str().to_owned(),
                            len,
                            is_proxy: true,
                            modified: meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
                        });
                    }
                    let next_leased = leases.map_or_else(
                        std::collections::HashSet::new,
                        PreviewLeaseSet::snapshot_stems,
                    );
                    let leases_changed = next_leased != leased_snapshot;
                    leased_snapshot = next_leased;
                    let mut evicted_any = false;
                    if used_bytes > budget_bytes {
                        let evict_threshold = if pinned { i64::MAX } else { cand_mtime };
                        let mut evict_indices: Vec<usize> = files
                            .iter()
                            .enumerate()
                            .filter(|(_, e)| {
                                if pinned_stems.contains(&e.stem)
                                    || leased_snapshot.contains(&e.stem)
                                    || fetched_this_pass.contains(&e.stem)
                                {
                                    return false;
                                }
                                match newest_live_mtime.get(&e.stem) {
                                    None => true,
                                    Some(&res_mtime) => {
                                        !within_prefetch_window(
                                            false,
                                            res_mtime,
                                            prefetch_months,
                                            now_unix,
                                        ) || res_mtime < evict_threshold
                                    }
                                }
                            })
                            .map(|(idx, _)| idx)
                            .collect();
                        evict_indices.sort_by(|&ia, &ib| {
                            let rank = |e: &PreviewStoreFile| -> (u8, i64) {
                                match newest_live_mtime.get(&e.stem) {
                                    None => (0, i64::MIN),
                                    Some(&t)
                                        if !within_prefetch_window(
                                            false,
                                            t,
                                            prefetch_months,
                                            now_unix,
                                        ) =>
                                    {
                                        (1, t)
                                    }
                                    Some(&t) => (2, t),
                                }
                            };
                            let ea = &files[ia];
                            let eb = &files[ib];
                            rank(ea)
                                .cmp(&rank(eb))
                                .then_with(|| ea.modified.cmp(&eb.modified))
                                .then_with(|| ea.path.cmp(&eb.path))
                        });
                        let mut removed_paths: std::collections::HashSet<PathBuf> =
                            std::collections::HashSet::new();
                        let mut evicted_this_step: Vec<String> = Vec::new();
                        for idx in evict_indices {
                            if used_bytes <= budget_bytes {
                                break;
                            }
                            let entry = &files[idx];
                            match unlink_preview_store_file_accounted(
                                leases,
                                &entry.stem,
                                &entry.path,
                            ) {
                                Ok(UnlinkOutcome::Removed) => {
                                    used_bytes = used_bytes.saturating_sub(entry.len);
                                    let hint = if entry.is_proxy {
                                        previews_dir.join(format!("{}.pxysize", entry.stem))
                                    } else {
                                        evicted_this_step.push(entry.stem.clone());
                                        summary.evicted_medium_stems.push(entry.stem.clone());
                                        thumbs_dir.join(format!("{}.medsize", entry.stem))
                                    };
                                    write_size_hint(&hint, entry.len);
                                    removed_paths.insert(entry.path.clone());
                                }
                                Ok(UnlinkOutcome::NotFound) => {
                                    if !entry.is_proxy {
                                        evicted_this_step.push(entry.stem.clone());
                                        summary.evicted_medium_stems.push(entry.stem.clone());
                                    }
                                    used_bytes = used_bytes.saturating_sub(entry.len);
                                    removed_paths.insert(entry.path.clone());
                                }
                                Ok(UnlinkOutcome::Leased) => {
                                    leased_snapshot.insert(entry.stem.clone());
                                }
                                Err(_) => {}
                            }
                        }
                        if !removed_paths.is_empty() {
                            evicted_any = true;
                            files.retain(|e| !removed_paths.contains(&e.path));
                            if !evicted_this_step.is_empty() {
                                let _ = prune_medium_aliases_for_stems(
                                    thumbs_dir,
                                    previews_dir,
                                    &evicted_this_step,
                                );
                            }
                        }
                    }
                    if evicted_any || had_reclaimable_for_cid || leases_changed {
                        *index = BudgetIndex::build(
                            files,
                            &pinned_stems,
                            &leased_snapshot,
                            &fetched_this_pass,
                            &newest_live_mtime,
                            prefetch_months,
                            now_unix,
                        );
                    } else {
                        index.used_bytes = used_bytes;
                    }
                }
                summary.fetched.push(rk);
            }
            Ok(PreviewAttempt::Done(PreviewFetch::NotPublished)) => summary.not_published += 1,
            Ok(
                PreviewAttempt::Done(PreviewFetch::Present | PreviewFetch::Throttled)
                | PreviewAttempt::OverBudget,
            ) => {}
            Err(TransferError::Cancelled) => {
                summary.cancelled = true;
                break;
            }
            Err(e) => {
                log::warn!("stub previews: {rk}: {e}");
                summary.failed.push((rk, e));
            }
        }
    }
    Ok(summary)
}

/// `true` when a fresh remembered size for `content_id`'s remote preview is
/// larger than the finite `remaining` headroom (no hint, expired hint, or no
/// budget: `false`).
fn preview_hint_exceeds(
    previews_dir: &Path,
    content_id: &ContentId,
    remaining: Option<u64>,
) -> bool {
    remaining.is_some_and(|rem| {
        read_fresh_size_hint(
            &preview_size_hint_path(previews_dir, content_id),
            STUB_THUMB_RETRY_AFTER,
        )
        .is_some_and(|len| len > rem)
    })
}

/// Bytes of `budget_bytes` (`preview_budget_gb`) not yet taken by the
/// resident preview store ([`preview_store_usage_bytes`]); `0` when the
/// store is at or over budget. An unreadable store reads as empty, matching
/// the budgeted pumps.
pub fn preview_budget_remaining(previews_dir: &Path, thumbs_dir: &Path, budget_bytes: u64) -> u64 {
    budget_bytes.saturating_sub(preview_store_usage_bytes(previews_dir, thumbs_dir).unwrap_or(0))
}

/// What [`admit_local_proxy`] decided for one original.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalProxyAdmission {
    /// The `.pxy.dng` is already in the store: nothing to generate.
    Present,
    /// Generate it now (pinned, a first proxy with headroom, or an evicted
    /// proxy whose remembered size fits again).
    Admit,
    /// The proxy existed and [`evict_preview_store`] removed it under the
    /// budget; its remembered size still does not fit the headroom.
    /// Developing the original again would only be evicted again.
    EvictedOverBudget,
    /// The original never had a proxy here, and the store has no headroom
    /// at all (a zero or full budget).
    NoHeadroom,
}

impl LocalProxyAdmission {
    /// `true` only for [`LocalProxyAdmission::Admit`].
    pub fn admits(self) -> bool {
        self == LocalProxyAdmission::Admit
    }
}

/// §4.3 budget-aware admission for LOCAL smart-preview generation (the
/// importing client developing its own original), the counterpart of the
/// remote prefetch admission in [`pump_stub_previews_budgeted`]. Developing
/// a RAW is the expensive step and its output size is unknown beforehand,
/// so without this a zero or full `preview_budget_gb` makes every cycle
/// develop the same originals and [`evict_preview_store`] delete the result.
///
/// `remaining_bytes` is the current headroom
/// ([`preview_budget_remaining`]; recompute it after each generated proxy).
/// The rule:
///
/// - already present → [`LocalProxyAdmission::Present`];
/// - `pinned` → always admitted (pinned proxies are never evicted);
/// - evicted before (the eviction left a size record next to the store) →
///   admitted only when the recorded `.pxy.dng` + `_medium.jpg` bytes fit
///   `remaining_bytes`, else [`LocalProxyAdmission::EvictedOverBudget`];
/// - never generated → admitted while there is any headroom, else
///   [`LocalProxyAdmission::NoHeadroom`]. A first proxy that overshoots a
///   nearly-full store evicts the least-recently-used entries once; those
///   then carry a size record and are not regenerated until they fit, so
///   each original is developed at most once per time it fits.
///
/// Pure filesystem reads; never touches the network or the state db.
pub fn admit_local_proxy(
    previews_dir: &Path,
    thumbs_dir: &Path,
    content_id: &ContentId,
    pinned: bool,
    remaining_bytes: u64,
) -> LocalProxyAdmission {
    if stub_preview_present(previews_dir, content_id) {
        return LocalProxyAdmission::Present;
    }
    if pinned {
        return LocalProxyAdmission::Admit;
    }
    match read_size_hint(&preview_size_hint_path(previews_dir, content_id)) {
        Some(proxy_len) => {
            let medium_len =
                read_size_hint(&medium_size_hint_path(thumbs_dir, content_id)).unwrap_or(0);
            if proxy_len.saturating_add(medium_len) <= remaining_bytes {
                LocalProxyAdmission::Admit
            } else {
                LocalProxyAdmission::EvictedOverBudget
            }
        }
        None if remaining_bytes > 0 => LocalProxyAdmission::Admit,
        None => LocalProxyAdmission::NoHeadroom,
    }
}

struct PreviewStoreFile {
    path: PathBuf,
    stem: String,
    len: u64,
    /// `true` for a `.pxy.dng`, `false` for a `_medium.jpg`.
    is_proxy: bool,
    modified: std::time::SystemTime,
}

fn collect_preview_store_files(
    previews_dir: &Path,
    thumbs_dir: &Path,
) -> std::io::Result<Vec<PreviewStoreFile>> {
    let mut entries: Vec<PreviewStoreFile> = Vec::new();
    let mut collect = |dir: &Path, suffixes: &[&str]| -> std::io::Result<()> {
        let rd = match std::fs::read_dir(dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        for item in rd {
            let item = item?;
            let path = item.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some((stem, is_proxy)) = suffixes.iter().find_map(|sfx| {
                name.strip_suffix(sfx)
                    .map(|stem| (stem.to_owned(), *sfx == PROXY_FILE_SUFFIX))
            }) else {
                continue;
            };
            let Ok(meta) = item.metadata() else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            entries.push(PreviewStoreFile {
                path,
                stem,
                len: meta.len(),
                is_proxy,
                modified: meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
            });
        }
        Ok(())
    };

    collect(previews_dir, &[PROXY_FILE_SUFFIX, "_medium.jpg"])?;
    if thumbs_dir != previews_dir {
        collect(thumbs_dir, &["_medium.jpg"])?;
    }
    Ok(entries)
}

/// Total resident bytes currently counted against `preview_budget_gb`:
/// `previews_dir/*.pxy.dng`, `previews_dir/*_medium.jpg`, and
/// `thumbs_dir/*_medium.jpg` (`*_small.jpg` grid thumbnails are excluded).
pub fn preview_store_usage_bytes(previews_dir: &Path, thumbs_dir: &Path) -> std::io::Result<u64> {
    Ok(collect_preview_store_files(previews_dir, thumbs_dir)?
        .iter()
        .map(|e| e.len)
        .sum())
}

/// Enforces the §3.5 / §4.3 `preview_budget_gb` LRU cap over durable smart
/// previews (`previews_dir/*.pxy.dng`) and medium thumbnails
/// (`previews_dir/*_medium.jpg` and `thumbs_dir/*_medium.jpg`). Small
/// thumbnails (`*_small.jpg`) are deliberately excluded so the whole-library
/// grid stays browsable (§3.5). Files whose `<content_id>` is in `protected`
/// (e.g. pinned items or the preview currently being opened) are counted
/// toward the resident total but never evicted. Returns the number of bytes
/// reclaimed.
///
/// Every evicted file leaves its byte length behind as a size record
/// (`<previews_dir>/<content_id>.pxysize` for a proxy,
/// `<thumbs_dir>/<content_id>.medsize` for a medium thumb). That record is
/// how the budgeted pumps and [`admit_local_proxy`] know the entry was
/// evicted under the budget (rather than never made) and whether it fits
/// again, without a request or a RAW development.
pub fn evict_preview_store(
    previews_dir: &Path,
    thumbs_dir: &Path,
    budget_bytes: u64,
    protected: &std::collections::HashSet<ContentId>,
) -> std::io::Result<u64> {
    evict_preview_store_with_leases(previews_dir, thumbs_dir, budget_bytes, protected, None)
}

/// Lease-synchronized [`evict_preview_store`]: re-checks live reader leases in
/// `leases` under the lease mutex right across `remove_file` so a newly
/// acquired editor lease can never lose its `.pxy.dng` mid-open.
#[derive(Default)]
struct MediumAliasRegistry {
    by_alias: std::collections::HashMap<PathBuf, (String, Option<PathBuf>, u64)>,
    by_cid: std::collections::HashMap<String, std::collections::HashSet<PathBuf>>,
    generations: std::collections::HashMap<PathBuf, u64>,
}

const MEDIUM_ALIAS_DIR: &str = ".medium_aliases";
const MEDIUM_BY_CID_DIR: &str = ".medium_by_cid";
const EVICTED_MEDIUM_ALIASES_LOG: &str = ".evicted_medium_aliases.jsonl";
const MEDIUM_ALIAS_LOCK_STRIPES: usize = 64;

static MEDIUM_ALIAS_CACHE: std::sync::OnceLock<std::sync::Mutex<MediumAliasRegistry>> =
    std::sync::OnceLock::new();
static MEDIUM_ALIAS_LOCKS: std::sync::OnceLock<[std::sync::Mutex<()>; MEDIUM_ALIAS_LOCK_STRIPES]> =
    std::sync::OnceLock::new();
static MEDIUM_ALIAS_GENERATION_SEQ: std::sync::OnceLock<std::sync::atomic::AtomicU64> =
    std::sync::OnceLock::new();
static MEDIUM_ALIAS_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static EVICTED_LOG_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn next_medium_alias_generation() -> u64 {
    let counter = MEDIUM_ALIAS_GENERATION_SEQ.get_or_init(|| {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        // ~1.8e15 in 2027: well within JS `Number.MAX_SAFE_INTEGER` (9.007e15)
        // while monotonic across process restarts for drained eviction logs.
        std::sync::atomic::AtomicU64::new(now_secs.saturating_mul(1_000_000))
    });
    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
}

/// One evicted webview `$APPCACHE/thumbnails/<hash>_medium.jpg` alias removed
/// because its current owning durable `<cid>_medium.jpg` was evicted.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EvictedMediumAlias {
    pub alias_path: PathBuf,
    pub image_path: Option<PathBuf>,
    #[serde(default)]
    pub generation: u64,
}

/// Summary returned by [`evict_preview_store_reporting_with_leases`] and
/// [`enforce_preview_store_budget_reporting_with_leases`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PreviewEvictionReport {
    /// Total resident bytes remaining in `previews_dir` + `thumbs_dir` after
    /// the pass.
    pub used_bytes_after: u64,
    /// Bytes reclaimed by unlinking unpinned, unleased files.
    pub reclaimed_bytes: u64,
    /// Content-ID stems of `_medium.jpg` files removed during this pass.
    pub evicted_medium_stems: Vec<String>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct MediumAliasRecord {
    cid: String,
    alias_path: PathBuf,
    image_path: Option<PathBuf>,
    #[serde(default)]
    generation: u64,
}

fn medium_alias_cache() -> &'static std::sync::Mutex<MediumAliasRegistry> {
    MEDIUM_ALIAS_CACHE.get_or_init(|| std::sync::Mutex::new(MediumAliasRegistry::default()))
}

fn medium_alias_lock(alias_path: &Path) -> &'static std::sync::Mutex<()> {
    use std::hash::{Hash, Hasher};
    let locks =
        MEDIUM_ALIAS_LOCKS.get_or_init(|| std::array::from_fn(|_| std::sync::Mutex::new(())));
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    alias_path.hash(&mut hasher);
    &locks[(hasher.finish() as usize) % MEDIUM_ALIAS_LOCK_STRIPES]
}

/// Serializes alias installation, local-thumbnail replacement, and eviction
/// pruning for `alias_path` under a striped per-path mutex so an eviction pass
/// can never unlink a replacement installed concurrently by a thumbnail worker.
pub fn with_medium_alias_lock<R>(alias_path: &Path, f: impl FnOnce() -> R) -> R {
    let _guard = medium_alias_lock(alias_path)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    f()
}

fn medium_alias_record_key(alias_path: &Path) -> String {
    let bytes = alias_path.to_string_lossy();
    blake3::hash(bytes.as_bytes()).to_hex().to_string()
}

fn durable_medium_file_present(thumbs_dir: &Path, previews_dir: &Path, stem: &str) -> bool {
    thumbs_dir.join(format!("{stem}_medium.jpg")).is_file()
        || previews_dir.join(format!("{stem}_medium.jpg")).is_file()
}

fn remove_cid_reverse_marker(thumbs_dir: &Path, stem: &str, key: &str) {
    let cid_dir = thumbs_dir.join(MEDIUM_BY_CID_DIR).join(stem);
    let _ = std::fs::remove_file(cid_dir.join(key));
    let _ = std::fs::remove_dir(&cid_dir);
}

fn write_cid_reverse_marker(thumbs_dir: &Path, stem: &str, key: &str) {
    let cid_dir = thumbs_dir.join(MEDIUM_BY_CID_DIR).join(stem);
    if std::fs::create_dir_all(&cid_dir).is_ok() {
        let _ = std::fs::write(cid_dir.join(key), b"");
    }
}

fn remove_alias_from_registry(reg: &mut MediumAliasRegistry, alias_path: &Path) -> Option<String> {
    let prev = reg.by_alias.remove(alias_path);
    if let Some((ref prev_cid, _, _)) = prev {
        let mut empty = false;
        if let Some(set) = reg.by_cid.get_mut(prev_cid) {
            set.remove(alias_path);
            empty = set.is_empty();
        }
        if empty {
            reg.by_cid.remove(prev_cid);
        }
    }
    prev.map(|(cid, _, _)| cid)
}

/// Advances and records the live generation for `alias_path` when a fresh local
/// medium thumbnail is written while holding [`with_medium_alias_lock`].
pub fn bump_medium_alias_generation_locked(alias_path: &Path) -> u64 {
    let gen = next_medium_alias_generation();
    let mut reg = medium_alias_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    reg.generations.insert(alias_path.to_path_buf(), gen);
    gen
}

/// Retires the live generation of `alias_path` right as it is unlinked while
/// holding [`with_medium_alias_lock`], returning an eviction generation strictly
/// greater than any generation emitted before the unlink and strictly less than
/// any recreation minted after the lock is released.
pub fn retire_medium_alias_generation_locked(alias_path: &Path) -> u64 {
    let mut reg = medium_alias_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _ = reg.generations.remove(alias_path);
    next_medium_alias_generation()
}

/// Verifies under [`with_medium_alias_lock`] that `alias_path` is still a live
/// file on disk and returns its tracked generation (initializing one if not yet
/// tracked), or `None` if an eviction unlinked `alias_path` concurrently.
pub fn ensure_medium_alias_generation_value(alias_path: &Path) -> Option<u64> {
    with_medium_alias_lock(alias_path, || {
        if !alias_path.is_file() {
            let mut reg = medium_alias_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            reg.generations.remove(alias_path);
            return None;
        }
        let mut reg = medium_alias_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(&gen) = reg.generations.get(alias_path) {
            return Some(gen);
        }
        let gen = next_medium_alias_generation();
        reg.generations.insert(alias_path.to_path_buf(), gen);
        Some(gen)
    })
}

/// Verifies under [`with_medium_alias_lock`] that `alias_path` is still a live
/// file on disk and initializes its generation if not yet tracked (returning
/// `false` if an eviction unlinked `alias_path` concurrently).
pub fn ensure_medium_alias_generation(alias_path: &Path) -> bool {
    ensure_medium_alias_generation_value(alias_path).is_some()
}

/// Whether `alias_path` currently has a live entry in the in-memory medium
/// thumbnail generation registry.
pub fn has_tracked_medium_alias_generation(alias_path: &Path) -> bool {
    medium_alias_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .generations
        .contains_key(alias_path)
}

/// Removes in-memory generation and seeded-alias records whose alias path lies
/// under `cache_dir` and is still absent on disk while holding its per-alias
/// lock (preserving any entry recreated concurrently after a cache clear).
pub fn clear_medium_alias_registry_under(cache_dir: &Path) {
    let candidates: Vec<PathBuf> = {
        let reg = medium_alias_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut set: std::collections::HashSet<PathBuf> = reg
            .generations
            .keys()
            .filter(|p| p.starts_with(cache_dir))
            .cloned()
            .collect();
        for p in reg.by_alias.keys().filter(|p| p.starts_with(cache_dir)) {
            set.insert(p.clone());
        }
        set.into_iter().collect()
    };
    for alias in candidates {
        with_medium_alias_lock(&alias, || {
            if alias.is_file() {
                return;
            }
            let mut reg = medium_alias_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            reg.generations.remove(&alias);
            let _ = remove_alias_from_registry(&mut reg, &alias);
        });
    }
}

/// Returns the generation for `alias_path` to attach to `thumbnail-generated`.
pub fn current_medium_alias_generation(alias_path: &Path) -> Option<u64> {
    {
        let reg = medium_alias_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(&gen) = reg.generations.get(alias_path) {
            return Some(gen);
        }
    }
    with_medium_alias_lock(alias_path, || {
        if !alias_path.is_file() {
            return None;
        }
        let mut reg = medium_alias_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(&gen) = reg.generations.get(alias_path) {
            return Some(gen);
        }
        let gen = next_medium_alias_generation();
        reg.generations.insert(alias_path.to_path_buf(), gen);
        Some(gen)
    })
}

/// Records the single current owning `ContentId` for a seeded webview
/// `$APPCACHE/thumbnails/<hash>_medium.jpg` alias while the caller already
/// holds [`with_medium_alias_lock`] for `alias_path`.
pub fn record_seeded_medium_alias_locked(
    thumbs_dir: &Path,
    cid: &ContentId,
    alias_path: &Path,
    image_path: Option<&Path>,
) -> u64 {
    record_seeded_medium_alias_with_gen_locked(thumbs_dir, cid, alias_path, image_path, true)
}

/// Same as [`record_seeded_medium_alias_locked`], bumping the file generation
/// when `replaced_file` is `true` (a newly linked/copied file) and preserving an
/// existing tracked generation when `replaced_file` is `false` (cache hit).
pub fn record_seeded_medium_alias_with_gen_locked(
    thumbs_dir: &Path,
    cid: &ContentId,
    alias_path: &Path,
    image_path: Option<&Path>,
    replaced_file: bool,
) -> u64 {
    let img_owned = image_path.map(Path::to_path_buf);
    let key = medium_alias_record_key(alias_path);
    let dir = thumbs_dir.join(MEDIUM_ALIAS_DIR);
    let record_path = dir.join(format!("{key}.json"));
    let marker_path = thumbs_dir
        .join(MEDIUM_BY_CID_DIR)
        .join(cid.as_str())
        .join(&key);

    let mut prev_cids_to_clean: Vec<String> = Vec::new();
    let generation = {
        let mut reg = medium_alias_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !replaced_file {
            if let Some((existing_cid, existing_img, existing_gen)) = reg.by_alias.get(alias_path) {
                if existing_cid == cid.as_str()
                    && *existing_gen > 0
                    && (img_owned.is_none() || *existing_img == img_owned)
                    && record_path.is_file()
                    && marker_path.is_file()
                {
                    let g = *existing_gen;
                    reg.generations.insert(alias_path.to_path_buf(), g);
                    return g;
                }
            }
        }
        let gen = if replaced_file {
            next_medium_alias_generation()
        } else {
            reg.generations
                .get(alias_path)
                .copied()
                .filter(|&g| g > 0)
                .unwrap_or_else(next_medium_alias_generation)
        };
        reg.generations.insert(alias_path.to_path_buf(), gen);
        if let Some(prev_cid) = remove_alias_from_registry(&mut reg, alias_path) {
            if prev_cid != cid.as_str() {
                prev_cids_to_clean.push(prev_cid);
            }
        }
        reg.by_alias.insert(
            alias_path.to_path_buf(),
            (cid.as_str().to_owned(), img_owned.clone(), gen),
        );
        reg.by_cid
            .entry(cid.as_str().to_owned())
            .or_default()
            .insert(alias_path.to_path_buf());
        gen
    };

    if let Ok(old_raw) = std::fs::read(&record_path) {
        if let Ok(old_rec) = serde_json::from_slice::<MediumAliasRecord>(&old_raw) {
            if old_rec.cid != cid.as_str() && !prev_cids_to_clean.contains(&old_rec.cid) {
                prev_cids_to_clean.push(old_rec.cid);
            }
        }
    }
    for prev_cid in prev_cids_to_clean {
        remove_cid_reverse_marker(thumbs_dir, &prev_cid, &key);
    }

    if std::fs::create_dir_all(&dir).is_err() {
        return generation;
    }
    let rec = MediumAliasRecord {
        cid: cid.as_str().to_owned(),
        alias_path: alias_path.to_path_buf(),
        image_path: img_owned,
        generation,
    };
    let Ok(bytes) = serde_json::to_vec(&rec) else {
        return generation;
    };
    let seq = MEDIUM_ALIAS_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = dir.join(format!("{key}.{}.{seq}.tmp", std::process::id()));
    if std::fs::write(&tmp, &bytes).is_ok() && std::fs::rename(&tmp, &record_path).is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_cid_reverse_marker(thumbs_dir, cid.as_str(), &key);
    generation
}

/// Clears any stub-alias ownership record for `alias_path` while the caller
/// already holds [`with_medium_alias_lock`] (called when a thumbnail worker
/// renders a fresh local medium thumbnail at `alias_path` from a resident
/// original).
pub fn clear_seeded_medium_alias_locked(thumbs_dir: Option<&Path>, alias_path: &Path) {
    let prev_mem_cid = {
        let mut reg = medium_alias_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        remove_alias_from_registry(&mut reg, alias_path)
    };
    if let Some(thumbs_dir) = thumbs_dir {
        let key = medium_alias_record_key(alias_path);
        let record_path = thumbs_dir
            .join(MEDIUM_ALIAS_DIR)
            .join(format!("{key}.json"));
        if let Ok(old_raw) = std::fs::read(&record_path) {
            if let Ok(old_rec) = serde_json::from_slice::<MediumAliasRecord>(&old_raw) {
                remove_cid_reverse_marker(thumbs_dir, &old_rec.cid, &key);
            }
        }
        let _ = std::fs::remove_file(&record_path);
        if let Some(prev_cid) = prev_mem_cid {
            remove_cid_reverse_marker(thumbs_dir, &prev_cid, &key);
        }
    }
}

/// Records the single current owning `ContentId` for a seeded webview
/// `$APPCACHE/thumbnails/<hash>_medium.jpg` alias as an individual `O(1)` record
/// under `<thumbs_dir>/.medium_aliases/<hash>.json` and reverse index
/// `<thumbs_dir>/.medium_by_cid/<cid>/<hash>`.
pub fn record_seeded_medium_alias(thumbs_dir: &Path, cid: &ContentId, alias_path: &Path) {
    record_seeded_medium_alias_for_image(thumbs_dir, cid, alias_path, None);
}

/// Same as [`record_seeded_medium_alias`], also recording the library
/// `image_path` so webview `mediumThumbnails[image_path]` state can drop the
/// stale URL immediately when `alias_path` is unlinked.
pub fn record_seeded_medium_alias_for_image(
    thumbs_dir: &Path,
    cid: &ContentId,
    alias_path: &Path,
    image_path: Option<&Path>,
) {
    with_medium_alias_lock(alias_path, || {
        let _ = record_seeded_medium_alias_locked(thumbs_dir, cid, alias_path, image_path);
    });
}

fn append_evicted_medium_aliases(thumbs_dir: &Path, evicted: &[EvictedMediumAlias]) {
    use std::io::Write;
    if evicted.is_empty() {
        return;
    }
    let _guard = EVICTED_LOG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if std::fs::create_dir_all(thumbs_dir).is_err() {
        return;
    }
    let log_path = thumbs_dir.join(EVICTED_MEDIUM_ALIASES_LOG);
    let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
    else {
        return;
    };
    for item in evicted {
        if let Ok(line) = serde_json::to_string(item) {
            let _ = writeln!(f, "{line}");
        }
    }
}

/// Atomically drains all [`EvictedMediumAlias`] notifications recorded in
/// `thumbs_dir` (including evictions performed by an Android background worker
/// while the foreground UI was parked).
pub fn drain_evicted_medium_aliases(thumbs_dir: &Path) -> Vec<EvictedMediumAlias> {
    let _guard = EVICTED_LOG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let log_path = thumbs_dir.join(EVICTED_MEDIUM_ALIASES_LOG);
    let Ok(raw) = std::fs::read_to_string(&log_path) else {
        return Vec::new();
    };
    let _ = std::fs::remove_file(&log_path);
    raw.lines()
        .filter_map(|line| serde_json::from_str::<EvictedMediumAlias>(line).ok())
        .collect()
}

fn prune_alias_candidate(
    thumbs_dir: &Path,
    previews_dir: &Path,
    key: &str,
    known_alias_path: Option<PathBuf>,
    hinted_stem: Option<&str>,
) -> Option<EvictedMediumAlias> {
    let rec_path = thumbs_dir
        .join(MEDIUM_ALIAS_DIR)
        .join(format!("{key}.json"));
    let target_alias = match known_alias_path {
        Some(p) => p,
        None => match std::fs::read(&rec_path) {
            Ok(raw) => match serde_json::from_slice::<MediumAliasRecord>(&raw) {
                Ok(rec) => rec.alias_path,
                Err(_) => {
                    let _ = std::fs::remove_file(&rec_path);
                    if let Some(stem) = hinted_stem {
                        remove_cid_reverse_marker(thumbs_dir, stem, key);
                    }
                    return None;
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if let Some(stem) = hinted_stem {
                    remove_cid_reverse_marker(thumbs_dir, stem, key);
                }
                return None;
            }
            Err(_) => return None,
        },
    };

    with_medium_alias_lock(&target_alias, || {
        // Re-read both the in-memory registry and on-disk record INSIDE the
        // per-alias lock so any replacement installed (or local thumbnail
        // cleared) while we waited for the lock is observed atomically with the
        // unlink below.
        let disk_rec = match std::fs::read(&rec_path) {
            Ok(raw) => match serde_json::from_slice::<MediumAliasRecord>(&raw) {
                Ok(rec) => Some(rec),
                Err(_) => {
                    let _ = std::fs::remove_file(&rec_path);
                    None
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => return None,
        };

        let mem_owner = {
            let reg = medium_alias_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            reg.by_alias.get(&target_alias).cloned()
        };

        let (owner_cid, owner_img, owner_gen) = match (mem_owner, &disk_rec) {
            (Some((cid, img, gen)), _) => (cid, img, gen),
            (None, Some(rec)) => (rec.cid.clone(), rec.image_path.clone(), rec.generation),
            (None, None) => {
                if let Some(stem) = hinted_stem {
                    remove_cid_reverse_marker(thumbs_dir, stem, key);
                }
                return None;
            }
        };

        if let Some(stem) = hinted_stem {
            if stem != owner_cid {
                remove_cid_reverse_marker(thumbs_dir, stem, key);
            }
        }
        if let Some(ref rec) = disk_rec {
            if rec.cid != owner_cid {
                remove_cid_reverse_marker(thumbs_dir, &rec.cid, key);
            }
        }

        if durable_medium_file_present(thumbs_dir, previews_dir, &owner_cid) {
            if !target_alias.is_file() {
                {
                    let mut reg = medium_alias_cache()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let _ = remove_alias_from_registry(&mut reg, &target_alias);
                    reg.generations.remove(&target_alias);
                }
                let _ = std::fs::remove_file(&rec_path);
                remove_cid_reverse_marker(thumbs_dir, &owner_cid, key);
            } else {
                {
                    let mut reg = medium_alias_cache()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let gen = if owner_gen > 0 {
                        owner_gen
                    } else {
                        reg.generations
                            .get(&target_alias)
                            .copied()
                            .unwrap_or_else(next_medium_alias_generation)
                    };
                    reg.generations.insert(target_alias.clone(), gen);
                    if !reg.by_alias.contains_key(&target_alias) {
                        reg.by_alias.insert(
                            target_alias.clone(),
                            (owner_cid.clone(), owner_img.clone(), gen),
                        );
                        reg.by_cid
                            .entry(owner_cid.clone())
                            .or_default()
                            .insert(target_alias.clone());
                    }
                }
                write_cid_reverse_marker(thumbs_dir, &owner_cid, key);
            }
            return None;
        }

        let unlinked = match std::fs::remove_file(&target_alias) {
            Ok(()) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(_) => return None,
        };
        let _ = std::fs::remove_file(&rec_path);
        remove_cid_reverse_marker(thumbs_dir, &owner_cid, key);
        if let Some(stem) = hinted_stem {
            if stem != owner_cid {
                remove_cid_reverse_marker(thumbs_dir, stem, key);
            }
        }
        let evicted_gen = {
            let mut reg = medium_alias_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _ = remove_alias_from_registry(&mut reg, &target_alias);
            let _ = reg.generations.remove(&target_alias);
            next_medium_alias_generation().max(owner_gen)
        };
        if unlinked {
            Some(EvictedMediumAlias {
                alias_path: target_alias.clone(),
                image_path: owner_img,
                generation: evicted_gen,
            })
        } else {
            None
        }
    })
}

/// Unlinks recorded webview `$APPCACHE/thumbnails/<hash>_medium.jpg` aliases
/// owned specifically by `evicted_stems` in `O(affected aliases)` via the
/// per-content-ID reverse index, without scanning all saved alias records.
pub fn prune_medium_aliases_for_stems(
    thumbs_dir: &Path,
    previews_dir: &Path,
    evicted_stems: &[String],
) -> Vec<EvictedMediumAlias> {
    if evicted_stems.is_empty() {
        return Vec::new();
    }
    let mut candidates: Vec<(String, Option<PathBuf>, String)> = Vec::new();
    let mut seen_keys: std::collections::HashSet<String> = std::collections::HashSet::new();

    for stem in evicted_stems {
        let mem_paths: Vec<PathBuf> = {
            let reg = medium_alias_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            reg.by_cid
                .get(stem)
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default()
        };
        for alias_path in mem_paths {
            let key = medium_alias_record_key(&alias_path);
            if seen_keys.insert(key.clone()) {
                candidates.push((key, Some(alias_path), stem.clone()));
            }
        }
        let cid_dir = thumbs_dir.join(MEDIUM_BY_CID_DIR).join(stem);
        if let Ok(entries) = std::fs::read_dir(&cid_dir) {
            for entry in entries.flatten() {
                if let Some(key) = entry.file_name().to_str().map(str::to_owned) {
                    if seen_keys.insert(key.clone()) {
                        candidates.push((key, None, stem.clone()));
                    }
                }
            }
        }
    }

    let mut removed = Vec::new();
    for (key, known_path, stem) in candidates {
        if let Some(evicted) =
            prune_alias_candidate(thumbs_dir, previews_dir, &key, known_path, Some(&stem))
        {
            removed.push(evicted);
        }
    }
    if !removed.is_empty() {
        append_evicted_medium_aliases(thumbs_dir, &removed);
    }
    removed
}

/// Full background reconciliation pass: inspects `<thumbs_dir>/.medium_aliases`
/// and unlinks any recorded webview `$APPCACHE/thumbnails/<hash>_medium.jpg`
/// alias whose current owning durable `<cid>_medium.jpg` is no longer present in
/// `thumbs_dir` or `previews_dir` (and backfills `.medium_by_cid` reverse
/// markers for surviving records).
pub fn prune_orphaned_medium_aliases(
    thumbs_dir: &Path,
    previews_dir: &Path,
) -> Vec<EvictedMediumAlias> {
    let dir = thumbs_dir.join(MEDIUM_ALIAS_DIR);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for entry in entries.flatten() {
        let rec_path = entry.path();
        if rec_path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Some(key) = rec_path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if let Some(evicted) = prune_alias_candidate(thumbs_dir, previews_dir, key, None, None) {
            removed.push(evicted);
        }
    }
    if !removed.is_empty() {
        append_evicted_medium_aliases(thumbs_dir, &removed);
    }
    removed
}

fn evict_collected_preview_store_files_unpruned(
    mut entries: Vec<PreviewStoreFile>,
    previews_dir: &Path,
    thumbs_dir: &Path,
    budget_bytes: u64,
    protected: &std::collections::HashSet<ContentId>,
    leases: Option<&PreviewLeaseSet>,
) -> std::io::Result<PreviewEvictionReport> {
    let mut total: u64 = entries.iter().map(|e| e.len).sum();
    if total <= budget_bytes {
        return Ok(PreviewEvictionReport {
            used_bytes_after: total,
            reclaimed_bytes: 0,
            evicted_medium_stems: Vec::new(),
        });
    }

    let leased_snapshot = leases.map_or_else(
        std::collections::HashSet::new,
        PreviewLeaseSet::snapshot_stems,
    );
    let protected_ids: std::collections::HashSet<&str> =
        protected.iter().map(ContentId::as_str).collect();
    entries.retain(|e| {
        !protected_ids.contains(e.stem.as_str()) && !leased_snapshot.contains(e.stem.as_str())
    });
    entries.sort_by(|a, b| {
        a.modified
            .cmp(&b.modified)
            .then_with(|| a.path.cmp(&b.path))
    });

    let mut reclaimed = 0u64;
    let mut evicted_medium_stems = Vec::new();
    for entry in entries {
        if total <= budget_bytes {
            break;
        }
        match unlink_preview_store_file(leases, &entry.stem, &entry.path)? {
            UnlinkOutcome::Removed => {
                total = total.saturating_sub(entry.len);
                reclaimed = reclaimed.saturating_add(entry.len);
                let hint = if entry.is_proxy {
                    previews_dir.join(format!("{}.pxysize", entry.stem))
                } else {
                    evicted_medium_stems.push(entry.stem.clone());
                    thumbs_dir.join(format!("{}.medsize", entry.stem))
                };
                write_size_hint(&hint, entry.len);
            }
            UnlinkOutcome::NotFound => {
                if !entry.is_proxy {
                    evicted_medium_stems.push(entry.stem);
                }
                total = total.saturating_sub(entry.len);
            }
            UnlinkOutcome::Leased => {}
        }
    }
    Ok(PreviewEvictionReport {
        used_bytes_after: total,
        reclaimed_bytes: reclaimed,
        evicted_medium_stems,
    })
}

/// Evicts unpinned, unleased preview-store files down to `budget_bytes` and
/// cleans up **only** webview medium aliases belonging to `_medium.jpg` stems
/// actually evicted during this call (no full `.medium_aliases` directory scan).
pub fn evict_preview_store_reporting_with_leases(
    previews_dir: &Path,
    thumbs_dir: &Path,
    budget_bytes: u64,
    protected: &std::collections::HashSet<ContentId>,
    leases: Option<&PreviewLeaseSet>,
) -> std::io::Result<PreviewEvictionReport> {
    let report = {
        let mut acct = lock_preview_cache_accounting();
        let entries = collect_preview_store_files(previews_dir, thumbs_dir)?;
        let report = evict_collected_preview_store_files_unpruned(
            entries,
            previews_dir,
            thumbs_dir,
            budget_bytes,
            protected,
            leases,
        )?;
        acct.set_total(previews_dir, thumbs_dir, report.used_bytes_after);
        report
    };
    if !report.evicted_medium_stems.is_empty() {
        let _ =
            prune_medium_aliases_for_stems(thumbs_dir, previews_dir, &report.evicted_medium_stems);
    }
    Ok(report)
}

pub fn evict_preview_store_with_leases(
    previews_dir: &Path,
    thumbs_dir: &Path,
    budget_bytes: u64,
    protected: &std::collections::HashSet<ContentId>,
    leases: Option<&PreviewLeaseSet>,
) -> std::io::Result<u64> {
    let report = evict_preview_store_reporting_with_leases(
        previews_dir,
        thumbs_dir,
        budget_bytes,
        protected,
        leases,
    )?;
    let _ = prune_orphaned_medium_aliases(thumbs_dir, previews_dir);
    Ok(report.reclaimed_bytes)
}

/// Pin-aware [`evict_preview_store`] driven directly from `db` (shared by the
/// desktop [`SyncManager`] foreground cycle and the Android background JNI
/// cycle): collects the content identity of every live, `pinned` original in
/// `db`, merges `extra_protected`, and trims unpinned entries in `previews_dir`
/// and `thumbs_dir` down to `budget_bytes`.
pub fn enforce_preview_store_budget(
    db: &SyncDb,
    previews_dir: &Path,
    thumbs_dir: &Path,
    budget_bytes: u64,
    extra_protected: &std::collections::HashSet<ContentId>,
) -> Result<u64, TransferError> {
    enforce_preview_store_budget_with_leases(
        db,
        previews_dir,
        thumbs_dir,
        budget_bytes,
        extra_protected,
        None,
    )
}

/// Interactive/targeted budget enforcement: scans `previews_dir` + `thumbs_dir`
/// once, evicts down to `budget_bytes` when over budget, and prunes only
/// medium aliases belonging to `_medium.jpg` files actually evicted.
pub fn enforce_preview_store_budget_reporting_with_leases(
    db: &SyncDb,
    previews_dir: &Path,
    thumbs_dir: &Path,
    budget_bytes: u64,
    extra_protected: &std::collections::HashSet<ContentId>,
    leases: Option<&PreviewLeaseSet>,
) -> Result<PreviewEvictionReport, TransferError> {
    let report = {
        let mut acct = lock_preview_cache_accounting();
        let entries = collect_preview_store_files(previews_dir, thumbs_dir).map_err(|source| {
            TransferError::Io {
                path: previews_dir.to_path_buf(),
                source,
            }
        })?;
        let used: u64 = entries.iter().map(|e| e.len).sum();
        if used <= budget_bytes {
            acct.set_total(previews_dir, thumbs_dir, used);
            return Ok(PreviewEvictionReport {
                used_bytes_after: used,
                reclaimed_bytes: 0,
                evicted_medium_stems: Vec::new(),
            });
        }
        let mut protected = extra_protected.clone();
        for (_, record) in db.iter_items()? {
            if !record.deleted && record.pinned && record.kind == Kind::Original {
                if let Some(cid) = stub_content_id(&record) {
                    protected.insert(cid);
                }
            }
        }
        let report = evict_collected_preview_store_files_unpruned(
            entries,
            previews_dir,
            thumbs_dir,
            budget_bytes,
            &protected,
            leases,
        )
        .map_err(|source| TransferError::Io {
            path: previews_dir.to_path_buf(),
            source,
        })?;
        acct.set_total(previews_dir, thumbs_dir, report.used_bytes_after);
        report
    };
    if !report.evicted_medium_stems.is_empty() {
        let _ =
            prune_medium_aliases_for_stems(thumbs_dir, previews_dir, &report.evicted_medium_stems);
    }
    Ok(report)
}

/// Lease-synchronized [`enforce_preview_store_budget`] for background sync
/// cycles (also reconciles any orphaned webview medium aliases).
pub fn enforce_preview_store_budget_with_leases(
    db: &SyncDb,
    previews_dir: &Path,
    thumbs_dir: &Path,
    budget_bytes: u64,
    extra_protected: &std::collections::HashSet<ContentId>,
    leases: Option<&PreviewLeaseSet>,
) -> Result<u64, TransferError> {
    let report = enforce_preview_store_budget_reporting_with_leases(
        db,
        previews_dir,
        thumbs_dir,
        budget_bytes,
        extra_protected,
        leases,
    )?;
    let _ = prune_orphaned_medium_aliases(thumbs_dir, previews_dir);
    Ok(report.reclaimed_bytes)
}

/// The §3.5 temp file a download streams into: `.rr.part-<name>` next to
/// the final path (same directory, so the final rename is atomic).
///
/// The name lives in the engine's reserved temp namespace
/// ([`crate::keys::ENGINE_TEMP_PREFIX`]): [`RelKey`] validation rejects
/// any `.rr.`-prefixed segment, so no relkey's *final* path can ever
/// equal another relkey's *partial* path (review finding, round 3 — the
/// collision would make one item's download adopt, and on the scratch
/// retry delete, a sibling's installed verified file). The `.rr.part-`
/// prefix below must stay inside that reserved namespace.
pub fn partial_path(final_path: &Path) -> PathBuf {
    let name = final_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    final_path.with_file_name(format!(".rr.part-{name}"))
}

/// Downloads one item per §3.5 (see the module docs): temp file, ranged
/// resume with partial re-hash, blake3 verify against `expected`,
/// sidecar parse-validation, atomic rename, mtime restore.
///
/// Entry states: `pending_down` or `stub`, admitted via the transition
/// CAS — the single-driver gate (module docs, "Crash recovery and
/// single-driver entry"). `downloading` is **not** an entry state: a
/// crash-stranded `downloading` item is demoted to `pending_down` by
/// [`recover_interrupted`] before any pump pass (its surviving `.rr.part`
/// partial is what makes the next attempt a resume), so a record already
/// at `downloading` means a live concurrent transfer owns the item and
/// this caller gets a typed [`StateError::StaleState`] — never a second
/// writer appending to the live transfer's partial. Callers that can
/// legitimately race (the §3.5 `ensure_local` guard sites vs. the pump)
/// must treat that error as "already in flight" (wait / single-flight
/// per relkey), not retry immediately.
///
/// Terminal states: originals land `hydrated`, everything else `synced`;
/// integrity/size/parse failures land `corrupt_remote` (partial deleted,
/// destination untouched). A transport failure keeps the partial and
/// returns the item to `pending_down` (resumable).
pub async fn download_item(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    relkey: &RelKey,
    dest_root: &Path,
    expected: &ExpectedDownload,
) -> Result<DownloadOutcome, TransferError> {
    let record = db
        .get_item(relkey)?
        .ok_or_else(|| TransferError::MissingItem {
            relkey: relkey.clone(),
        })?;
    let kind = record.kind;
    let key = bucket_key_for(relkey, kind)?;
    let final_path = local_target_path(dest_root, relkey, kind);
    let partial = partial_path(&final_path);

    // Entry: `pending_down`/`stub` → `downloading` via the transition CAS
    // — the single-driver gate. `downloading` is NOT accepted:
    // recover_interrupted demotes crash-stranded items before the first
    // pump pass, so a record already at `downloading` means a live
    // concurrent transfer owns this item (and its partial). Refuse typed
    // instead of racing a second writer onto the shared `.rr.part`.
    if record.state == ItemState::Downloading {
        return Err(StateError::StaleState {
            relkey: relkey.clone(),
            expected: ItemState::PendingDown,
            found: Some(ItemState::Downloading),
        }
        .into());
    }
    db.transition(relkey, record.state, ItemState::Downloading, |_| {})?;

    let had_partial = tokio::fs::metadata(&partial)
        .await
        .map(|m| m.len() > 0)
        .unwrap_or(false);
    let mut result = run_download(
        db,
        s3,
        cfg,
        relkey,
        kind,
        &key,
        &final_path,
        &partial,
        expected,
    )
    .await;
    // A hash mismatch after a RESUMED attempt does not prove the remote
    // wrong: the surviving partial may belong to a superseded object
    // version (the journal head advanced between attempts), and splicing
    // old-prefix + new-tail can never verify even over an intact object.
    // Discard the partial and retry once from scratch (module docs); only
    // a from-scratch mismatch condemns the remote below.
    if had_partial && matches!(result, Err(TransferError::IntegrityMismatch { .. })) {
        let _ = tokio::fs::remove_file(&partial).await;
        result = run_download(
            db,
            s3,
            cfg,
            relkey,
            kind,
            &key,
            &final_path,
            &partial,
            expected,
        )
        .await;
    }
    match result {
        Ok(outcome) => Ok(outcome),
        // Integrity/size/parse failures are properties of the remote
        // object: the partial is deleted (it can never verify — an
        // over-long body will not get shorter on retry) and the item
        // moves to the corrupt_remote lane.
        Err(
            e @ (TransferError::IntegrityMismatch { .. }
            | TransferError::SidecarInvalid { .. }
            | TransferError::CorruptRemote { .. }),
        ) => {
            let _ = tokio::fs::remove_file(&partial).await;
            // The integrity/size/parse failure stays primary (demote doc).
            let _ = demote(db, relkey, ItemState::Downloading, ItemState::CorruptRemote);
            Err(e)
        }
        // Everything else (transport, local I/O) keeps the partial for a
        // ranged resume and returns the item to `pending_down`.
        Err(e) => {
            let _ = demote(db, relkey, ItemState::Downloading, ItemState::PendingDown);
            Err(e)
        }
    }
}

/// The streaming middle of [`download_item`]: partial re-hash, (ranged)
/// GET, append, final verify, parse-validate, atomic install, mtime
/// restore, terminal transition. Failure state edges live in the caller.
#[allow(clippy::too_many_arguments)] // internal seam of one state walk
async fn run_download(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    relkey: &RelKey,
    kind: Kind,
    key: &str,
    final_path: &Path,
    partial: &Path,
    expected: &ExpectedDownload,
) -> Result<DownloadOutcome, TransferError> {
    if let Some(parent) = final_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| io_err(parent, e))?;
    }

    // §3.5 hostile-input hardening: a sidecar is parse-validated from
    // memory (the adoption re-read below and the post-stream `sem_hash`
    // read), so its peer-supplied advertised size bounds an in-memory
    // read. Refuse an implausible record before fetching anything; like
    // every other disagreement with the stored object this is a property
    // of the remote and lands `corrupt_remote` (classified by the caller).
    if kind == Kind::Sidecar && expected.size > MAX_SIDECAR_DOWNLOAD_BYTES {
        return Err(TransferError::CorruptRemote {
            relkey: relkey.clone(),
            detail: format!(
                "sidecar advertised size {} bytes exceeds the {MAX_SIDECAR_DOWNLOAD_BYTES}-byte sidecar cap",
                expected.size
            ),
        });
    }

    // Installed-destination adoption: a crash after the install rename
    // but before the terminal commit leaves the item demoted to
    // `pending_down` with NO partial while the fully-verified file
    // already sits at the destination (possibly with a wrong mtime, if
    // the crash also beat the restore). Before fetching anything, a
    // destination file of exactly the expected size is re-hashed; a
    // blake3 match is the same proof the partial path runs, so the file
    // is adopted in place — mtime healed, terminal transition committed
    // — instead of streaming the whole object again. Any probe failure
    // or mismatch (a stale same-size local file) falls through to the
    // ordinary verified download, which installs over it.
    if tokio::fs::metadata(partial).await.is_err() {
        if let Ok(meta) = tokio::fs::metadata(final_path).await {
            if meta.len() == expected.size {
                let mut probe = blake3::Hasher::new();
                if hash_file_into(final_path, &mut probe).await.is_ok()
                    && Blake3Hex::from_hash(&probe.finalize()) == expected.blake3
                {
                    // An adopted sidecar still passes parse-validation
                    // before the terminal commit (§3.5): hash-matching
                    // bytes that do not parse are the same remote defect
                    // a fresh download would land `corrupt_remote` on.
                    if kind == Kind::Sidecar {
                        let bytes = tokio::fs::read(final_path)
                            .await
                            .map_err(|e| io_err(final_path, e))?;
                        if let Err(source) = sem_hash(&bytes) {
                            return Err(TransferError::SidecarInvalid {
                                relkey: relkey.clone(),
                                source,
                            });
                        }
                    }
                    finalize_install(db, relkey, kind, final_path, expected).await?;
                    return Ok(DownloadOutcome {
                        relkey: relkey.clone(),
                        path: final_path.to_path_buf(),
                        resumed_from: 0,
                        bytes_fetched: 0,
                    });
                }
            }
        }
    }

    let mut hasher = blake3::Hasher::new();
    let mut resumed_from = 0u64;
    match tokio::fs::metadata(partial).await {
        Ok(meta) if meta.len() > expected.size => {
            // An over-long partial can never verify: start fresh.
            tokio::fs::remove_file(partial)
                .await
                .map_err(|e| io_err(partial, e))?;
        }
        Ok(meta) => {
            // §3.5 resume: re-hash the surviving bytes from disk, then
            // continue with a ranged GET from exactly this offset.
            resumed_from = meta.len();
            hash_file_into(partial, &mut hasher).await?;
        }
        Err(_) => {}
    }

    // The partial exists from here on even when nothing needs fetching (a
    // zero-byte object downloads as create + verify-empty + rename).
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(partial)
        .await
        .map_err(|e| io_err(partial, e))?;
    let mut bytes_fetched = 0u64;
    if resumed_from < expected.size {
        use tokio::io::AsyncWriteExt as _;
        let range = (resumed_from > 0).then_some(ByteRange::From(resumed_from));
        let out = s3.get_object(&cfg.bucket, key, range).await?;
        // A resume is only a resume when the response is actually partial
        // and starts at our offset. A backend/intermediary that ignored
        // the Range header returned the FULL object — appending it after
        // the partial would splice garbage and mis-file an intact remote
        // as corrupt. Discard the partial and take the full body from 0.
        if resumed_from > 0
            && out
                .content_range
                .as_deref()
                .and_then(content_range_start)
                .is_none_or(|start| start != resumed_from)
        {
            file.set_len(0).await.map_err(|e| io_err(partial, e))?;
            hasher.reset();
            resumed_from = 0;
        }
        let mut body = out.body;
        loop {
            match body.next().await {
                Some(Ok(chunk)) => {
                    // §3.5 size cap: the body may never run past the
                    // advertised size. The blake3 backstop cannot catch
                    // this (a hostile peer advertises the true hash of
                    // the oversized body it intends to serve), so the
                    // check is explicit and runs BEFORE the chunk is
                    // written: the partial never exceeds `expected.size`
                    // on disk and the stream is abandoned at once instead
                    // of filling the disk. A retry cannot make the remote
                    // shorter than the journal says, so this is the
                    // terminal `CorruptRemote` (partial deleted by the
                    // caller), not a resumable transport failure.
                    let total = resumed_from + bytes_fetched + chunk.len() as u64;
                    if total > expected.size {
                        return Err(TransferError::CorruptRemote {
                            relkey: relkey.clone(),
                            detail: format!(
                                "body exceeds the advertised size of {} bytes (received at least {total})",
                                expected.size
                            ),
                        });
                    }
                    file.write_all(&chunk)
                        .await
                        .map_err(|e| io_err(partial, e))?;
                    hasher.update(&chunk);
                    bytes_fetched += chunk.len() as u64;
                }
                Some(Err(e)) => {
                    // Every received byte is already appended: the partial
                    // survives for the next ranged resume.
                    let _ = file.sync_all().await;
                    return Err(e.into());
                }
                None => break,
            }
        }
        file.sync_all().await.map_err(|e| io_err(partial, e))?;
    }
    drop(file);

    // The §3.5 backstop for every failure mode, including a mid-download
    // remote replacement: nothing installs unless the full content hashes
    // to exactly what the journal advertised.
    let actual = Blake3Hex::from_hash(&hasher.finalize());
    if actual != expected.blake3 {
        return Err(TransferError::IntegrityMismatch {
            relkey: relkey.clone(),
            expected: expected.blake3.clone(),
            actual,
        });
    }

    // Sidecars are additionally parse-validated (§2.5 semantic parser):
    // an invalid sidecar is never installed, whatever its hash says.
    if kind == Kind::Sidecar {
        let bytes = tokio::fs::read(partial)
            .await
            .map_err(|e| io_err(partial, e))?;
        if let Err(source) = sem_hash(&bytes) {
            return Err(TransferError::SidecarInvalid {
                relkey: relkey.clone(),
                source,
            });
        }
    }

    // Atomic install (same directory), then mtime restore + terminal
    // commit (§3.5) via [`finalize_install`].
    tokio::fs::rename(partial, final_path)
        .await
        .map_err(|e| io_err(final_path, e))?;
    finalize_install(db, relkey, kind, final_path, expected).await?;
    Ok(DownloadOutcome {
        relkey: relkey.clone(),
        path: final_path.to_path_buf(),
        resumed_from,
        bytes_fetched,
    })
}

/// The install tail shared by the rename and adoption paths: make the
/// directory entry durable, restore the remote mtime (§3.5: keeps the
/// thumbnail cache hash stable across hydration), and commit the
/// `downloading → hydrated/synced` terminal transition.
///
/// The parent-directory fsync closes the §2.1.5-style power-loss
/// asymmetry: the partial's *data* was fsynced before the rename, and
/// redb's terminal commit is durable at commit — without syncing the
/// directory, a power loss could durably record `hydrated` while the
/// rename's directory entry was lost, leaving a path that reads as
/// missing although the store says the bytes are local. (The §3.2 crash
/// model is immediate process exit, which the rename alone survives;
/// this guards the stronger power-loss case for one extra syscall.) On
/// non-Unix targets directories cannot be opened for fsync and the step
/// is skipped.
async fn finalize_install(
    db: &SyncDb,
    relkey: &RelKey,
    kind: Kind,
    final_path: &Path,
    expected: &ExpectedDownload,
) -> Result<(), TransferError> {
    #[cfg(unix)]
    if let Some(parent) = final_path.parent() {
        let dir = tokio::fs::File::open(parent)
            .await
            .map_err(|e| io_err(parent, e))?;
        dir.sync_all().await.map_err(|e| io_err(parent, e))?;
    }
    crate::mtime::set_mtime_unix(final_path, expected.mtime_unix)
        .map_err(|e| io_err(final_path, e))?;
    let terminal = if kind == Kind::Original {
        ItemState::Hydrated
    } else {
        ItemState::Synced
    };
    db.transition(relkey, ItemState::Downloading, terminal, |r| {
        r.blake3 = Some(expected.blake3.clone());
        r.size = expected.size;
        r.mtime_unix_ns = expected.mtime_unix.saturating_mul(1_000_000_000);
    })?;
    Ok(())
}

/// Cooperative cancellation for the pump and on-demand editor fetches, with no
/// new dependency (`Arc<AtomicBool>` plus an optional synchronous predicate;
/// `tokio_util`'s CancellationToken deliberately not pulled in). Cloning shares
/// both the flag and any attached predicate.
#[derive(Clone, Default)]
pub struct CancelFlag {
    flag: Arc<AtomicBool>,
    predicate: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl std::fmt::Debug for CancelFlag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelFlag")
            .field("cancelled", &self.is_cancelled())
            .field("has_predicate", &self.predicate.is_some())
            .finish()
    }
}

impl CancelFlag {
    /// A fresh, uncancelled flag.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a cancellation flag that also evaluates `predicate` synchronously
    /// on every [`Self::is_cancelled`] check (e.g. checking an editor load
    /// generation counter directly before validating or committing a preview or
    /// writing a marker on the same thread).
    pub fn with_predicate(predicate: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
            predicate: Some(Arc::new(predicate)),
        }
    }

    /// Requests cancellation: the pump stops admitting new items, and
    /// items already admitted run to completion (a popped item is in
    /// flight immediately — **in-process** there is no
    /// popped-but-not-started window; a *crash* between the pop commit
    /// and the item's state CAS is the queue-row-rebuild case
    /// [`recover_interrupted`] covers).
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::SeqCst);
    }

    /// Whether cancellation was requested (either explicitly via [`Self::cancel`]
    /// or via an attached synchronous predicate).
    pub fn is_cancelled(&self) -> bool {
        if self.flag.load(Ordering::SeqCst) {
            return true;
        }
        if let Some(ref pred) = self.predicate {
            if pred() {
                self.flag.store(true, Ordering::SeqCst);
                return true;
            }
        }
        false
    }
}

/// What one pump pass did.
#[derive(Debug, Default)]
pub struct PumpSummary {
    /// Items that completed their transfer, in completion order.
    pub completed: Vec<RelKey>,
    /// Items whose transfer failed, with the **typed** failure — each was
    /// left in a resumable state (and re-queued where the state machine
    /// re-queues), and **did not stop the pump**. The type is preserved
    /// (not rendered) because the §3.3 SyncManager's retry policy turns
    /// on the failure class: transport failures back off and retry,
    /// terminal outcomes ([`TransferError::CorruptRemote`],
    /// [`TransferError::AbortedSourceChanged`], ...) do not.
    pub failed: Vec<(RelKey, TransferError)>,
    /// `true` when the pass stopped early because the [`CancelFlag`]
    /// fired (queued items remain queued for a later pass).
    pub cancelled: bool,
}

/// Drains the upload queue: pops by priority class (lowest class first,
/// FIFO within a class — [`crate::state::SyncDb::queue_pop`] order), runs
/// up to `concurrency` [`upload_item`]s at once, sourcing each item's
/// bytes from its path under `cfg.sync_root`.
///
/// Contract (pinned by tests): admission strictly follows queue order; at
/// most `concurrency` transfers are in flight at any moment; a failing
/// item is recorded in the summary (state resumable, re-queued per the
/// state machine) without stopping the others; one pass pops each queued
/// item at most once (a failure re-queues for a *later* pass, never a
/// retry loop within this one); `cancel` stops admission — in-flight
/// items are awaited, never abandoned mid-transition, and nothing new
/// starts after the flag is observed. A pop that loses the entry CAS to
/// a live external driver keeps its row (re-pushed while the item sits
/// anywhere in the upload lane — `queued`/`uploading`/`verifying`), so
/// the item stays pump-visible if that external transfer later fails
/// (see [`pump`]'s doc; review finding, round 3).
pub async fn pump_uploads(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    concurrency: usize,
    cancel: &CancelFlag,
) -> Result<PumpSummary, TransferError> {
    pump(
        db,
        Queue::Up,
        &[
            ItemState::Queued,
            ItemState::Uploading,
            ItemState::Verifying,
        ],
        concurrency,
        cancel,
        |relkey| {
            Box::pin(async move {
                let record = db
                    .get_item(&relkey)?
                    .ok_or_else(|| TransferError::MissingItem {
                        relkey: relkey.clone(),
                    })?;
                let source = local_target_path(&cfg.sync_root, &relkey, record.kind);
                upload_item(db, s3, cfg, &relkey, &source).await.map(|_| ())
            })
        },
    )
    .await
}

/// Drains the download queue with the same admission/concurrency/
/// failure-isolation/cancel contract as [`pump_uploads`]; each item's
/// [`ExpectedDownload`] comes from its own record (`blake3`, `size`,
/// `mtime_unix_ns / 1e9`) and its destination from `cfg.sync_root`. An
/// item whose record lacks a `blake3` cannot be verified and is recorded
/// as failed (never installed unverified) — and because nothing inside
/// the engine can ever supply the missing hash, it is **parked off the
/// queue** (state left `pending_down`, queue row not re-pushed) instead
/// of being re-popped and re-failed on every pass forever. Whatever
/// later supplies the hash (a journal apply advancing the head) re-queues
/// it through its own admission.
pub async fn pump_downloads(
    db: &SyncDb,
    s3: &impl S3TransferApi,
    cfg: &TransferConfig,
    concurrency: usize,
    cancel: &CancelFlag,
) -> Result<PumpSummary, TransferError> {
    pump(
        db,
        Queue::Down,
        &[ItemState::PendingDown, ItemState::Downloading],
        concurrency,
        cancel,
        |relkey| {
            Box::pin(async move {
                let record = db
                    .get_item(&relkey)?
                    .ok_or_else(|| TransferError::MissingItem {
                        relkey: relkey.clone(),
                    })?;
                let Some(blake3) = record.blake3.clone() else {
                    return Err(TransferError::MissingExpectedHash {
                        relkey: relkey.clone(),
                    });
                };
                let expected = ExpectedDownload {
                    blake3,
                    size: record.size,
                    mtime_unix: record.mtime_unix_ns.div_euclid(1_000_000_000),
                };
                download_item(db, s3, cfg, &relkey, &cfg.sync_root, &expected)
                    .await
                    .map(|_| ())
            })
        },
    )
    .await
}

/// One transfer future as the pump holds it: boxed so an empty pass needs
/// no type inference, `!Send` is fine (the pump never spawns — N futures
/// are polled concurrently on the caller's task).
type PumpFuture<'a> = Pin<Box<dyn Future<Output = Result<(), TransferError>> + 'a>>;

/// A [`PumpFuture`] tagged with the queue row it came from, as the pump's
/// in-flight set holds it.
type TaggedPumpFuture<'a> =
    Pin<Box<dyn Future<Output = (RelKey, u8, Result<(), TransferError>)> + 'a>>;

/// The shared pump loop: pops `queue` strictly in (class, arrival) order,
/// keeps up to `concurrency` transfer futures in flight at once (the
/// [`FuturesUnordered`] length *is* the §2.4 concurrency cap), records
/// each item's outcome without stopping the others, and re-queues a
/// failed item for a **later** pass — only when its state still says the
/// queue's lane owns it (`requeue_states`: the queueable state plus the
/// lane's pipeline-interior states), so a terminal failure
/// (`corrupt_remote`, re-marked `dirty`) never loops, and never when the
/// failure can never heal inside the engine
/// ([`TransferError::MissingExpectedHash`],
/// [`TransferError::UnsupportedKind`],
/// [`TransferError::InvalidConfig`] — such an item is parked off the
/// queue in its queueable state). A fired [`CancelFlag`] stops
/// admission; in-flight items are always awaited.
///
/// The pipeline-interior states are in `requeue_states` for the lost-CAS
/// race (review finding, round 3): when this pump popped the row but a
/// live external driver (the §3.5 `ensure_local` race) won the entry CAS,
/// the item reads `uploading`/`verifying`/`downloading` at end of pass.
/// Dropping the row then would strand the item if that external transfer
/// later *failed* — its demote lands the item queueable without pushing a
/// row ([`upload_item`]/[`download_item`] never push rows), and the
/// startup sweep's row rebuild only runs at startup. Re-pushing is cheap
/// and self-correcting: if the external transfer is still live or has
/// succeeded, the next pass's pop just loses the entry CAS again (or
/// finds a terminal state) and the row is dropped then.
///
/// A failing **state store** stops admission like a cancel: every
/// in-flight transfer is still awaited (so each runs its own failure
/// demote — no item is left in a pipeline-interior state *by the pump*),
/// the end-of-pass requeue runs best-effort, and only then does the pass
/// return `Err` with the first store failure. Rows the pass could not
/// re-push are the startup row rebuild's case, like any other
/// `{state committed, row not pushed}` hole.
async fn pump<'a, F>(
    db: &SyncDb,
    queue: Queue,
    requeue_states: &[ItemState],
    concurrency: usize,
    cancel: &CancelFlag,
    run: F,
) -> Result<PumpSummary, TransferError>
where
    F: Fn(RelKey) -> PumpFuture<'a>,
{
    let concurrency = concurrency.max(1);
    let mut summary = PumpSummary::default();
    let mut requeue: Vec<(RelKey, u8)> = Vec::new();
    let mut in_flight: FuturesUnordered<TaggedPumpFuture<'a>> = FuturesUnordered::new();
    // The first state-store failure: it stops admission (like a cancel)
    // but the pass still drains `in_flight` and runs the requeue loop
    // before returning it — dropping live transfer futures would skip
    // their failure demotes and leave items wedged at
    // `uploading`/`downloading` (states the docs promise mean "a live
    // transfer owns this item") until the next startup recovery sweep.
    let mut store_failure: Option<TransferError> = None;
    loop {
        // Admission: strictly queue order, never past the concurrency cap,
        // and nothing new once the cancel flag (or a store failure) is
        // observed.
        while in_flight.len() < concurrency && store_failure.is_none() {
            if cancel.is_cancelled() {
                summary.cancelled = true;
                break;
            }
            match db.queue_pop(queue) {
                Ok(Some((relkey, class))) => {
                    let fut = run(relkey.clone());
                    in_flight.push(Box::pin(async move {
                        let result = fut.await;
                        (relkey, class, result)
                    }));
                }
                Ok(None) => break,
                Err(e) => store_failure = Some(e.into()),
            }
        }
        let Some((relkey, class, result)) = in_flight.next().await else {
            break;
        };
        match result {
            Ok(()) => summary.completed.push(relkey),
            Err(e) => {
                // A failure the engine can never heal on its own — a
                // record with no expected hash stays hashless however
                // often it is popped, a kind with no transfer mapping
                // never grows one, and an `InvalidConfig` (part_size
                // below the S3 floor, an object over the 10,000-part
                // cap) is a static property of file + config that fails
                // identically every pass — is parked: recorded in the
                // summary, left in its queueable state, but NOT
                // re-pushed (whatever supplies the hash / fixes the
                // enqueue or config later re-queues it). Every other
                // failure goes back for a later pass.
                let never_heals = matches!(
                    e,
                    TransferError::MissingExpectedHash { .. }
                        | TransferError::UnsupportedKind { .. }
                        | TransferError::InvalidConfig(_)
                );
                if !never_heals {
                    requeue.push((relkey.clone(), class));
                }
                summary.failed.push((relkey, e));
            }
        }
    }
    // Failed items go back for a later pass (never re-popped in this one),
    // keeping their class — unless their state left the queue's lane
    // (`requeue_states`; see the doc above for why the lane includes the
    // pipeline-interior states). Best-effort once a store failure is
    // pending: the first failure stays primary.
    for (relkey, class) in requeue {
        let lane_owned = match db.get_item(&relkey) {
            Ok(record) => matches!(record, Some(r) if requeue_states.contains(&r.state)),
            Err(e) => {
                store_failure.get_or_insert(e.into());
                continue;
            }
        };
        if lane_owned {
            if let Err(e) = db.queue_push(queue, &relkey, class) {
                store_failure.get_or_insert(e.into());
            }
        }
    }
    match store_failure {
        Some(e) => Err(e),
        None => Ok(summary),
    }
}

/// The bucket key an item of `kind` at `relkey` transfers to/from:
/// [`library_key`] for originals and `.xmp` projections (both are plain
/// library files), [`sidecar_key`] for a primary sidecar addressed by its
/// **image** relkey. Other kinds ride other lanes
/// ([`TransferError::UnsupportedKind`]).
///
/// Suffix-aware like [`local_target_path`]: a `Kind::Sidecar` relkey that
/// already ends in `.rrdata` (an engine-keyed sidecar or virtual-copy
/// **file** relkey) maps through plain [`library_key`] — appending a
/// second suffix would aim the transfer at a key no journal entry ever
/// advertises. Base relkeys keep the landed behavior.
pub fn bucket_key_for(relkey: &RelKey, kind: Kind) -> Result<String, TransferError> {
    match kind {
        Kind::Original | Kind::Xmp => Ok(library_key(relkey)),
        Kind::Sidecar if relkey.as_str().ends_with(SIDECAR_SUFFIX) => Ok(library_key(relkey)),
        Kind::Sidecar => Ok(sidecar_key(relkey)),
        other => Err(TransferError::UnsupportedKind {
            relkey: relkey.clone(),
            kind: other,
        }),
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Standard base64 of an MD5 digest — the `Content-MD5` wire form.
fn b64(digest: impl AsRef<[u8]>) -> String {
    base64::engine::general_purpose::STANDARD.encode(digest)
}

fn io_err(path: &Path, source: std::io::Error) -> TransferError {
    TransferError::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Best-effort state demotion. A CAS loss ([`StateError::StaleState`]) is
/// tolerated as `Ok` — it means a concurrent writer already moved the
/// item, whose state is *its* responsibility now. Any **other** state
/// error (redb I/O, corruption) is returned: call sites with no primary
/// error in hand propagate it, while failure-path call sites keep their
/// primary error primary and discard this result explicitly (`let _ =`)
/// — the item is then stranded in a pipeline-interior state that the
/// next [`recover_interrupted`] sweep re-drives, which is the only
/// recovery a failing state store allows anyway.
fn demote(db: &SyncDb, relkey: &RelKey, from: ItemState, to: ItemState) -> Result<(), StateError> {
    match db.transition(relkey, from, to, |_| {}) {
        Ok(_) | Err(StateError::StaleState { .. }) => Ok(()),
        Err(e) => Err(e),
    }
}

/// Local wall clock, unix seconds (saturating; library paths never panic
/// on a badly set clock).
fn now_unix() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        Err(e) => i64::try_from(e.duration().as_secs())
            .map(i64::wrapping_neg)
            .unwrap_or(i64::MIN),
    }
}

/// Best server-time estimate in unix seconds (§2.10): the persisted
/// heartbeat offset applied to the local clock, or the raw local clock
/// before any measurement exists. Crate-visible: the engine's admission
/// freeze (§3.7) and the §2.7 delete/restore stamps must read the same
/// clock as the upload lane, or the §2.6 case-4 tiebreak would compare
/// timestamps of different provenance.
pub(crate) fn server_ts_estimate(db: &SyncDb) -> Result<i64, TransferError> {
    let offset_ms = db.server_time_offset_ms()?.unwrap_or(0);
    Ok(now_unix().saturating_add(offset_ms.div_euclid(1000)))
}

/// A file's mtime as unix nanoseconds (negative before the epoch).
fn file_mtime_unix_ns(meta: &std::fs::Metadata) -> i64 {
    let Ok(mtime) = meta.modified() else {
        return 0; // platform without mtime support
    };
    match mtime.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => i64::try_from(e.duration().as_nanos())
            .map(i64::wrapping_neg)
            .unwrap_or(i64::MIN),
    }
}

/// Reads exactly `len` bytes of `path` starting at `offset` through the
/// chunk seam, buffering them (one part at a time — bounded by the part
/// size / single-PUT threshold, never the whole object). A source that
/// ends early is an I/O error (the §2.4 size recheck makes it a race).
async fn read_range(
    chunks: &impl ChunkSource,
    path: &Path,
    offset: u64,
    len: u64,
) -> Result<Vec<u8>, TransferError> {
    let mut stream = chunks
        .open(path, offset)
        .await
        .map_err(|e| io_err(path, e))?;
    let mut buf: Vec<u8> = Vec::with_capacity(usize::try_from(len).unwrap_or(0));
    while (buf.len() as u64) < len {
        match stream.next().await {
            Some(Ok(chunk)) => {
                let need = len - buf.len() as u64;
                let take = usize::try_from(need)
                    .map(|n| n.min(chunk.len()))
                    .unwrap_or(chunk.len());
                buf.extend_from_slice(&chunk[..take]);
            }
            Some(Err(e)) => return Err(io_err(path, e)),
            None => {
                return Err(io_err(
                    path,
                    std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "source ended after {} of {len} bytes at offset {offset}",
                            buf.len()
                        ),
                    ),
                ));
            }
        }
    }
    Ok(buf)
}

/// Streams `path` into `hasher` (the §3.5 partial re-hash; never buffers
/// the whole file). Reads go through `tokio::fs` in bounded chunks, so a
/// multi-gigabyte partial's re-hash yields between chunks instead of
/// pinning the executor thread for the whole file.
async fn hash_file_into(path: &Path, hasher: &mut blake3::Hasher) -> Result<(), TransferError> {
    use tokio::io::AsyncReadExt as _;
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| io_err(path, e))?;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf).await.map_err(|e| io_err(path, e))?;
        if n == 0 {
            return Ok(());
        }
        hasher.update(&buf[..n]);
    }
}

/// Parses the start offset out of a `Content-Range` header
/// (`bytes <start>-<end>/<total>`); `None` when it does not parse.
fn content_range_start(content_range: &str) -> Option<u64> {
    content_range
        .trim()
        .strip_prefix("bytes")?
        .trim_start()
        .split('-')
        .next()?
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{DeviceId, VersionVector};
    use crate::state::ItemRecord;

    fn sample_record(state: ItemState, deleted: bool, pinned: bool) -> ItemRecord {
        ItemRecord {
            kind: Kind::Original,
            state,
            size: 4096,
            mtime_unix_ns: 1_700_000_000_000_000_000,
            blake3: Some(Blake3Hex::from_bytes(b"remote-raw")),
            sem_hash: None,
            vv: VersionVector::new(),
            content_id: None,
            w: None,
            h: None,
            pinned,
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
            deleted,
        }
    }

    #[test]
    fn flush_stub_batch_cleans_up_lost_empty_placeholders_and_preserves_real_or_stub_files() {
        let state_dir = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let db = SyncDb::open(
            state_dir.path().join("state.redb"),
            Some(DeviceId::new("00000000-0000-4000-8000-000000000001").unwrap()),
        )
        .unwrap();

        let pending_rk = RelKey::new("2026/12/pending.NEF").unwrap();
        let pinned_rk = RelKey::new("2026/12/pinned.NEF").unwrap();
        let deleted_rk = RelKey::new("2026/12/deleted.NEF").unwrap();
        let hydrated_rk = RelKey::new("2026/12/hydrated.NEF").unwrap();
        let already_stub_rk = RelKey::new("2026/12/already_stub.NEF").unwrap();
        let vanished_rk = RelKey::new("2026/12/vanished.NEF").unwrap();

        db.insert_item(
            &pending_rk,
            &sample_record(ItemState::PendingDown, false, false),
        )
        .unwrap();
        db.queue_push(Queue::Down, &pending_rk, 0).unwrap();
        db.insert_item(
            &pinned_rk,
            &sample_record(ItemState::PendingDown, false, true),
        )
        .unwrap();
        db.insert_item(
            &deleted_rk,
            &sample_record(ItemState::PendingDown, true, false),
        )
        .unwrap();
        db.insert_item(
            &hydrated_rk,
            &sample_record(ItemState::Hydrated, false, false),
        )
        .unwrap();
        db.insert_item(
            &already_stub_rk,
            &sample_record(ItemState::Stub, false, false),
        )
        .unwrap();

        let p = |rk: &RelKey| local_target_path(root.path(), rk, Kind::Original);
        std::fs::create_dir_all(p(&pending_rk).parent().unwrap()).unwrap();
        std::fs::write(p(&pending_rk), b"").unwrap();
        std::fs::write(p(&pinned_rk), b"").unwrap();
        std::fs::write(p(&deleted_rk), b"").unwrap();
        std::fs::write(p(&hydrated_rk), b"verified hydrated bytes").unwrap();
        std::fs::write(p(&already_stub_rk), b"").unwrap();
        std::fs::write(p(&vanished_rk), b"").unwrap();

        let mut batch = vec![
            (pending_rk.clone(), p(&pending_rk)),
            (pinned_rk.clone(), p(&pinned_rk)),
            (deleted_rk.clone(), p(&deleted_rk)),
            (hydrated_rk.clone(), p(&hydrated_rk)),
            (already_stub_rk.clone(), p(&already_stub_rk)),
            (vanished_rk.clone(), p(&vanished_rk)),
        ];

        let committed = flush_stub_batch(&db, &mut batch).unwrap();
        assert_eq!(committed, 1, "only pending_rk should commit to Stub");
        assert!(batch.is_empty(), "batch must be cleared after flush");

        assert_eq!(
            db.get_item(&pending_rk).unwrap().unwrap().state,
            ItemState::Stub
        );
        assert_eq!(db.queue_len(Queue::Down).unwrap(), 0);
        assert!(p(&pending_rk).exists(), "committed stub file remains");

        // Lost races with empty placeholders (pinned, deleted, missing record)
        // must have their orphaned 0-byte placeholders removed.
        assert!(
            !p(&pinned_rk).exists(),
            "pinned item's empty placeholder removed"
        );
        assert!(
            !p(&deleted_rk).exists(),
            "deleted item's empty placeholder removed"
        );
        assert!(
            !p(&vanished_rk).exists(),
            "vanished record's empty placeholder removed"
        );

        // Real bytes (hydrated) and live already-Stub placeholders must never
        // be removed.
        assert_eq!(
            std::fs::read(p(&hydrated_rk)).unwrap(),
            b"verified hydrated bytes"
        );
        assert!(
            p(&already_stub_rk).exists(),
            "live already-Stub placeholder preserved"
        );
    }
}
