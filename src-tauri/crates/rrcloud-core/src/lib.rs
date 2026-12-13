//! # rrcloud-core
//!
//! Core sync engine for RapidRawCloud (see `docs/ARCHITECTURE.md`).
//!
//! This crate is deliberately free of any Tauri dependency so it can be shared
//! between the desktop app, the Android plugin's Rust side, and the headless
//! worker binary.
//!
//! Present modules:
//!
//! - [`s3`]: hand-rolled SigV4 S3 client (architecture §3.9).
//! - [`keys`]: relkey mapping and the bucket key schema (§1.1–§1.2).
//! - [`semhash`]: semantic sidecar hashing and content hashing (§2.5).
//! - [`clock`]: device identity, version vectors, conflict winner (§2.6).
//! - [`journal`]: journal entry/segment schema and tombstones (§2.2, §2.7).
//! - [`state`]: the redb-backed durable state store (§3.2, §2.1.5, §2.4).
//! - [`publisher`]: the outbound journal lane + device-registry heartbeat
//!   (§2.1.5, §2.2, §1.2).
//! - [`reader`]: the inbound journal lane — poll, fail-closed apply,
//!   cursors (§2.2).
//! - [`manifest`]: per-writer manifests — build/encode/transfer/merge
//!   (§2.3).
//! - [`meta`]: albums & presets as synced whole-document meta objects —
//!   `rr://` relativization and the §2.6 whole-document resolution reused
//!   for them (§2.9).
//! - [`transfer`]: the per-item transfer engine — resumable
//!   uploads/downloads, Content-MD5, streamed blake3, temp+verify+rename,
//!   the backend digest probe, and the concurrency pump (§2.4, §3.5,
//!   §2.1.5).
//! - [`engine`]: the sync engine for one device — §2.5 churn-gated
//!   change intake, §3.7 quiescence admission (the §2.6 version mint),
//!   the §2.6 unified apply rule as a `JournalConsumer`, §2.7 soft
//!   delete/restore/resurrection, §2.8 original-overwrite conflicts.
//! - [`mtime`]: the §2.2 earliest-mtime rule for content-equal original
//!   versions and its one-time backfill for already-converged records.
//! - [`compact`]: §2.10 compaction, horizons, GC, device lifecycle, and
//!   the §2.3 pre-upload quarantine decision — the pure server-time
//!   decisions and their S3 effects, driven by explicit entry points.
//! - [`worker`]: the headless worker (§6) — the idempotent, crash-safe
//!   reconcile / foreign-adoption / proxy-backfill / §2.10-GC cycle, as
//!   pure orchestration over the modules above. Backs the
//!   `rrcloud-worker` bin (`src/bin/rrcloud-worker.rs`), which depends on
//!   this crate **only** (a documented refinement of §6 — no
//!   `rapidraw_lib`/tauri linkage; color parity comes from [`proxy`]).
//! - [`as_shot`]: the original's as-shot exposure (maker-note highlight
//!   preservation, DNG baseline) that a smart preview carries for proxy
//!   edit mode, computed with upstream's own reader (§4.2, §4.4).
//! - [`android`]: the §5 Android platform integration — the
//!   `tauri-plugin-rrcloud` JNI bridge entry points (target-gated, needs a
//!   JVM) plus the host-testable pure decision logic those entry points
//!   call into (bounded-cycle deadline, JNI result-code mapping, DCIM
//!   dedupe, scan-window arithmetic).

pub mod android;
pub mod as_shot;
pub mod clock;
pub mod compact;
pub mod cycle;
pub mod engine;
pub mod fleet;
pub mod journal;
pub mod keys;
pub mod legacy_state;
pub mod manifest;
pub mod meta;
pub mod mtime;
pub mod proxy;
pub mod publisher;
pub mod reader;
pub mod s3;
pub mod semhash;
pub mod state;
pub mod tls;
pub mod transfer;
pub mod worker;

/// Field-only stand-in for the app's `AppSettings`, for upstream's
/// `baseline_exposure.rs`, which [`as_shot`] compiles verbatim: that file
/// imports `crate::app::settings::AppSettings` for
/// `BaselineOptions::from_settings`, which this crate never calls.
#[allow(dead_code)]
mod app {
    pub mod settings {
        pub struct AppSettings {
            pub enable_baseline_exposure: bool,
            pub baseline_exposure: f32,
            pub compensate_highlight_preservation: bool,
        }
    }
}

/// Crate-private helpers shared across modules.
pub(crate) mod hexutil {
    /// `true` when `s` is exactly `len` lowercase hex characters.
    ///
    /// The single spelling of this predicate for the whole crate — key
    /// classification (`keys`), hash validation (`semhash`), and segment
    /// filename parsing (`journal`) must never drift apart on what counts
    /// as hex (e.g. one of them accepting uppercase would silently widen
    /// `classify_key`'s Foreign boundary). It is the generated SDK's, so
    /// the firmware and every other implementation share it too.
    pub(crate) use rrcloud_proto::is_lower_hex;
}
