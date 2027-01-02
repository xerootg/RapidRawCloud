//! P5 review round-1 major regression: ARCHITECTURE.md §5.1 says redb's
//! file lock plus an in-process `Mutex` "make app-process and
//! worker-process cycles mutually exclusive" — meant to bound a single
//! in-flight cycle, not the app's entire time in the background. Before
//! `SyncManager::release_for_background`/`reacquire_after_foreground`
//! existed, `configure()` opened its `Configured` (and the redb handle
//! inside it) once and nothing short of process death ever closed it, so
//! a WorkManager-triggered bridge cycle — which opens its own independent
//! redb handle on the same `state.redb`, possibly in the very same OS
//! process under WorkManager's default in-process executor — saw the lock
//! held (and backed off) for as long as the app merely stayed alive in
//! the background, starving every background sync window.
//!
//! These tests stand a second `SyncManager` in for the WorkManager bridge's
//! independent open (the same "two processes, one state dir" shape
//! `tests/stubs_restart.rs` already uses to simulate a restart) — pure
//! local redb lock contention, no Garage/network needed, so these always
//! run under `--features sync`.

#![cfg(feature = "sync")]

use rapidraw_lib::sync::{Credentials, SyncManager, SyncSettings};

/// Serializes tests in this binary that acquire the process-global
/// `rrcloud_core::cycle` lock (`spawn_foreground_cycle` / `begin_background_cycle`)
/// so parallel `cargo test` execution cannot race across tests.
static CYCLE_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn settings() -> SyncSettings {
    SyncSettings {
        enabled: true,
        // Never contacted: configure/release/reacquire do no network I/O.
        endpoint: "http://127.0.0.1:1".to_string(),
        bucket: "p5-bg-handoff".to_string(),
        region: "garage".to_string(),
        force_path_style: true,
        ..SyncSettings::default()
    }
}

fn creds() -> Credentials {
    Credentials {
        access_key: "AKIATEST".to_string(),
        secret_key: "secrettest".to_string(),
    }
}

/// The main regression: release actually frees the OS lock for a second
/// opener, and a later reacquire (once that second opener lets go) resumes
/// the original manager without needing settings/credentials resupplied.
#[test]
fn release_for_background_frees_the_lock_and_reacquire_resumes_cleanly() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let mgr1 = SyncManager::new_inert();
    mgr1.configure(settings(), creds(), root.clone(), state.clone())
        .expect("configure mgr1 (the foreground app)");
    assert!(mgr1.is_configured());

    // Baseline: while mgr1 is foreground-configured, a second independent
    // opener on the SAME state dir (standing in for the WorkManager
    // bridge's own redb open) must see the lock genuinely held — otherwise
    // this whole regression test would be vacuous.
    let mgr2 = SyncManager::new_inert();
    mgr2.configure(settings(), creds(), root.clone(), state.clone())
        .expect_err(
            "a second opener must see the redb lock held while mgr1 is foreground-configured",
        );

    // The fix: releasing for background actually drops mgr1's handle, so
    // the second opener can now acquire it — exactly what a
    // WorkManager-triggered bridge cycle needs while the app is merely
    // backgrounded (not killed).
    mgr1.release_for_background()
        .expect("release_for_background");
    // Still conceptually configured — merely parked — per the documented
    // contract (not literally torn down / NotConfigured forever).
    assert!(
        mgr1.is_configured(),
        "release_for_background must not flip is_configured() false"
    );

    mgr2.configure(settings(), creds(), root.clone(), state.clone())
        .expect("a second opener must succeed once mgr1 has released for background");

    // mgr1 cannot reacquire yet: mgr2 still holds the lock (the documented
    // best-effort caveat — this is not expected to block/retry on its
    // own).
    mgr1.reacquire_after_foreground()
        .expect_err("reacquire must fail while another opener still holds the redb lock");

    // Once mgr2 lets go (its own background release, or process exit), the
    // original manager can resume exactly where it left off, without the
    // caller resupplying settings or credentials.
    drop(mgr2);
    mgr1.reacquire_after_foreground()
        .expect("reacquire_after_foreground once the lock is free again");
    assert!(mgr1.is_configured());

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// Idempotent in the "already open" direction: calling reacquire while
/// still fully configured (never released) must be a harmless no-op —
/// e.g. a cold start calling `onResume` before any `release` ever ran, or
/// a stray double-fire of the Android lifecycle callback.
#[test]
fn reacquire_after_foreground_is_a_noop_when_still_configured() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let mgr = SyncManager::new_inert();
    mgr.configure(settings(), creds(), root.clone(), state.clone())
        .expect("configure");

    mgr.reacquire_after_foreground()
        .expect("reacquire_after_foreground must be a no-op Ok when already configured");
    assert!(mgr.is_configured());

    // And still genuinely usable (not torn down by the no-op call): a
    // second independent opener on the same dir must still see the lock
    // held.
    let mgr2 = SyncManager::new_inert();
    mgr2.configure(settings(), creds(), root.clone(), state.clone())
        .expect_err("the no-op reacquire must not have released the lock");

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// Idempotent in the "never configured" direction: both halves must be
/// safe, error-free no-ops on a brand-new inert manager — the Android
/// lifecycle callbacks fire unconditionally (e.g. `onStop`/`onResume` on
/// the very first cold start, before any `configure()` call), and must
/// never panic or surface an error with nothing to release/reacquire.
#[test]
fn release_and_reacquire_without_ever_configuring_are_safe_noops() {
    let mgr = SyncManager::new_inert();
    assert!(!mgr.is_configured());

    mgr.release_for_background()
        .expect("release_for_background on a never-configured manager must be a safe no-op");
    mgr.reacquire_after_foreground()
        .expect("reacquire_after_foreground on a never-configured manager must be a safe no-op");

    assert!(
        !mgr.is_configured(),
        "neither call may spuriously flip is_configured() on a manager that was never configured"
    );
}

/// Regression (Fairphone 6, 2026-12-31): `onResume` calls
/// `reacquire_after_foreground()` once. If a WorkManager cycle still holds
/// `state.redb` at that instant, `reacquire_after_foreground()` fails with
/// `AlreadyLocked`. Previously nothing ever retried reacquire once WorkManager
/// finished, leaving the foreground app permanently stuck reporting
/// `"sync manager is not configured"` on every image open and sync tick until
/// the user manually backgrounded and foregrounded the app again.
#[test]
fn foreground_operations_self_heal_after_contended_reacquire_and_report_busy_not_unconfigured() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let mgr1 = SyncManager::new_inert();
    mgr1.configure(settings(), creds(), root.clone(), state.clone())
        .expect("configure mgr1");

    // A 0-byte placeholder on disk so `ensure_local` enters the hydration path.
    let stub = root.join("photo.NEF");
    std::fs::write(&stub, b"").expect("write 0-byte placeholder");

    // App goes to background; WorkManager opens state.redb.
    mgr1.release_for_background()
        .expect("release_for_background");
    let worker = SyncManager::new_inert();
    worker
        .configure(settings(), creds(), root.clone(), state.clone())
        .expect("worker acquires lock while app is backgrounded");

    // App returns to foreground while worker still holds state.redb.
    mgr1.reacquire_after_foreground()
        .expect_err("reacquire fails while worker holds redb lock");

    // While the worker still holds the lock, tapping a stub must NOT report
    // the misleading "sync manager is not configured" error — it is busy with
    // another opener, not unconfigured.
    let busy_err = mgr1
        .ensure_local(&stub, "tap-while-worker-busy")
        .expect_err("cannot hydrate while worker holds lock");
    assert!(
        !busy_err.to_string().contains("not configured"),
        "must not misreport a busy redb lock as unconfigured: {busy_err}"
    );

    // Worker finishes and releases state.redb — NO second `onResume` /
    // `reacquire_after_foreground()` fires! Foreground operations must
    // self-heal automatically.
    drop(worker);
    let status = mgr1.status();
    assert!(
        status.configured,
        "status() must self-heal once the worker releases state.redb"
    );
    mgr1.pin_paths(std::slice::from_ref(&stub), true)
        .expect("foreground sync commands must work without a second onResume");

    // Confirm mgr1 genuinely holds the redb lock again.
    let worker2 = SyncManager::new_inert();
    worker2
        .configure(settings(), creds(), root.clone(), state.clone())
        .expect_err("mgr1 must hold the redb lock after self-healing");

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// While genuinely parked for background (between `release_for_background` and
/// `reacquire_after_foreground`), a stray webview timer calling `status()` or
/// `pin_paths()` must NOT steal the redb lock back from WorkManager (§5.1).
#[test]
fn parked_background_manager_does_not_reacquire_before_foreground_resume() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let mgr1 = SyncManager::new_inert();
    mgr1.configure(settings(), creds(), root.clone(), state.clone())
        .expect("configure mgr1");
    mgr1.release_for_background()
        .expect("release_for_background");

    // Stray calls while backgrounded must stay parked and leave the lock free.
    assert!(!mgr1.status().configured);
    let _ = mgr1.pin_paths(&[root.join("any.NEF")], true);

    let worker = SyncManager::new_inert();
    worker
        .configure(settings(), creds(), root.clone(), state.clone())
        .expect("worker must still acquire state.redb while app is parked in background");

    drop(worker);
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// Regression (Fairphone 6, 2026-12-31): if the user backgrounds the app while
/// an in-process foreground `run_once()` cycle is still in flight (holding its
/// `Arc<Configured>` clone and thus the redb lock) and then returns before that
/// cycle finishes, `reacquire_after_foreground()` previously tried to open a
/// second redb handle against our OWN in-flight handle, failed with
/// `AlreadyLocked`, and stranded the manager in `"sync manager is not
/// configured"`.
#[tokio::test]
async fn reacquire_reattaches_live_in_flight_handle_without_self_lockout() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    // A loopback listener that accepts the cycle's first S3 connection and
    // holds it open until we drop it, keeping `run_once()` deterministically
    // mid-flight holding `Arc<Configured>`.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let mut cfg = settings();
    cfg.endpoint = format!("http://{addr}");

    let mgr = SyncManager::new_inert();
    mgr.configure(cfg, creds(), root.clone(), state.clone())
        .expect("configure");

    let mgr_bg = std::sync::Arc::clone(&mgr);
    // `run_once()`'s future is `!Send`, matching `spawn_foreground_cycle`:
    // drive it on a dedicated thread's current-thread runtime.
    let cycle_thread = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread rt");
        let _ = rt.block_on(mgr_bg.run_once());
    });

    // Wait until `run_once()` has cloned `Arc<Configured>` and opened TCP.
    let (conn, _) = tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
        .await
        .expect("run_once should connect to stub endpoint")
        .expect("accept");

    // App backgrounds then immediately foregrounds while `run_once()` is still
    // holding its `Arc<Configured>` clone.
    mgr.release_for_background()
        .expect("release_for_background");
    mgr.reacquire_after_foreground()
        .expect("reacquire must re-attach our own live handle instead of self-locking");

    // Foreground commands keep working immediately.
    assert!(mgr.status().configured);
    mgr.pin_paths(&[root.join("any.NEF")], true)
        .expect("pin_paths works immediately after re-attaching");

    // Unblock the stalled HTTP request so the spawned thread exits cleanly.
    drop(conn);
    drop(listener);
    cycle_thread.join().expect("cycle thread join");

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// Concurrent foreground calls after a contended `onResume` must serialize
/// behind the reopen lock so they never stampede `SyncDb::open` into a
/// self-inflicted `AlreadyLocked` — and neither failed nor successful
/// reacquire may rewrite `credentials.json`.
#[test]
fn concurrent_foreground_calls_serialize_reacquire_without_stampede() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let mgr = SyncManager::new_inert();
    mgr.configure(settings(), creds(), root.clone(), state.clone())
        .expect("configure");

    // Background -> worker takes lock -> backdate credentials.json -> onResume
    // fails while busy -> worker exits.
    mgr.release_for_background()
        .expect("release_for_background");
    let worker = SyncManager::new_inert();
    worker
        .configure(settings(), creds(), root.clone(), state.clone())
        .expect("worker acquires lock");

    let cred_path = state.join("credentials.json");
    assert!(cred_path.exists(), "configure writes credentials.json");
    let old_mtime = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    std::fs::File::options()
        .write(true)
        .open(&cred_path)
        .expect("open credentials.json")
        .set_modified(old_mtime)
        .expect("backdate credentials.json");

    mgr.reacquire_after_foreground()
        .expect_err("reacquire fails while worker holds lock");
    assert_eq!(
        std::fs::metadata(&cred_path)
            .expect("stat creds")
            .modified()
            .expect("mtime"),
        old_mtime,
        "failed reacquire must not rewrite credentials.json"
    );
    drop(worker);

    // Release 8 foreground callers simultaneously; every single one must see a
    // valid configured handle without racing `SyncDb::open`.
    const THREADS: usize = 8;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
    let mut handles = Vec::with_capacity(THREADS);
    for i in 0..THREADS {
        let mgr = std::sync::Arc::clone(&mgr);
        let barrier = std::sync::Arc::clone(&barrier);
        let path = root.join(format!("p_{i}.NEF"));
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            mgr.pin_paths(std::slice::from_ref(&path), true)
                .expect("serialized foreground reacquire must succeed for every caller");
            assert!(mgr.status().configured);
        }));
    }
    for h in handles {
        h.join().expect("thread join");
    }

    assert_eq!(
        std::fs::metadata(&cred_path)
            .expect("stat creds after reacquire")
            .modified()
            .expect("mtime"),
        old_mtime,
        "reacquire must not rewrite credentials.json"
    );

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// `release_for_background()` must cancel a cycle spawned via
/// `spawn_foreground_cycle()`, keep the manager parked against stray
/// foreground queries even while the in-flight handle is still alive (§5.1),
/// and yield `state.redb` to WorkManager once the cancelled cycle unwinds.
#[tokio::test]
async fn release_for_background_cancels_spawned_foreground_cycle_and_stays_parked() {
    let _cycle_test = CYCLE_TEST_LOCK.lock().await;
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let mut cfg = settings();
    cfg.endpoint = format!("http://{addr}");

    let mgr = SyncManager::new_inert();
    mgr.configure(cfg, creds(), root.clone(), state.clone())
        .expect("configure");

    mgr.spawn_foreground_cycle();

    // Wait for the spawned foreground cycle to hold `Arc<Configured>` and
    // connect to our stub S3 endpoint.
    let (conn, _) = tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
        .await
        .expect("spawned foreground cycle should connect")
        .expect("accept");

    // Background the app while the cycle is in flight.
    mgr.release_for_background()
        .expect("release_for_background");

    // §5.1 invariant: while parked, stray queries must NOT re-attach the
    // still-live `released_in_flight` handle or clear `parked`.
    assert!(
        !mgr.status().configured,
        "status() while parked must not re-attach released_in_flight"
    );
    assert!(
        mgr.pin_paths(&[root.join("stray.NEF")], true).is_err(),
        "foreground commands while parked must stay NotConfigured"
    );

    // Unblock the HTTP request so the cancelled cycle exits promptly and drops
    // its `Arc<Configured>`, freeing `state.redb` for WorkManager.
    drop(conn);
    drop(listener);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let worker = loop {
        let candidate = SyncManager::new_inert();
        if candidate
            .configure(settings(), creds(), root.clone(), state.clone())
            .is_ok()
        {
            break candidate;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "worker should acquire state.redb promptly once the cancelled foreground cycle exits"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    };

    // Once the worker exits, `reacquire_after_foreground` resumes cleanly.
    drop(worker);
    mgr.reacquire_after_foreground()
        .expect("reacquire_after_foreground after worker finishes");
    assert!(mgr.status().configured);

    // Ensure the spawned foreground cycle thread has fully released CYCLE_LOCK
    // before releasing `CYCLE_TEST_LOCK`.
    let lock_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while rrcloud_core::cycle::try_lock_cycle().is_none() {
        assert!(
            std::time::Instant::now() < lock_deadline,
            "spawned foreground cycle should release CYCLE_LOCK promptly"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// Regression (Pixel 10a, 2026-12-31): if WorkManager starts before the UI on
/// cold launch and holds `state.redb` when `sync_ensure_configured` /
/// `configure()` runs for the very first time, `configure()` returns
/// `AlreadyLocked`. Previously `last_config` stayed `None` and `is_configured()`
/// stayed `false`, so every image open reported `"sync manager is not
/// configured"` even after WorkManager finished. With pending-config stashing,
/// taps report lock-busy while the worker runs and self-heal automatically as
/// soon as the worker releases `state.redb` (persisting credentials once).
#[test]
fn cold_start_configure_contended_by_worker_self_heals_without_not_configured() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    // Background worker opens `state.redb` first (before the foreground app).
    let worker = SyncManager::new_inert();
    worker
        .configure(settings(), creds(), root.clone(), state.clone())
        .expect("worker acquires lock first");

    let stub = root.join("cold_start.NEF");
    std::fs::write(&stub, b"").expect("write 0-byte placeholder");

    // Foreground app's cold-start `configure()` loses the redb lock race.
    let mgr = SyncManager::new_inert();
    mgr.configure(settings(), creds(), root.clone(), state.clone())
        .expect_err("cold-start configure sees worker's redb lock");
    assert!(
        mgr.is_configured(),
        "deferred cold-start configure must mark manager configured so 0-byte placeholders are not decoded as raw"
    );
    assert!(mgr.has_configured_once());

    // While the worker still holds `state.redb`, tapping a stub must surface
    // lock contention, NOT `"sync manager is not configured"`.
    let busy_err = mgr
        .ensure_local(&stub, "cold-start-tap-while-worker-busy")
        .expect_err("cannot hydrate while worker holds lock");
    assert!(
        !busy_err.to_string().contains("not configured"),
        "cold-start lock contention must not misreport as unconfigured: {busy_err}"
    );

    // Worker finishes and drops `state.redb` — foreground self-heals on the
    // very next call with no second `configure()` or `onResume`.
    drop(worker);
    assert!(
        mgr.status().configured,
        "status() must self-heal once the worker drops state.redb"
    );
    mgr.pin_paths(std::slice::from_ref(&stub), true)
        .expect("foreground sync commands self-heal after cold-start contention");
    assert!(
        state.join("credentials.json").exists(),
        "deferred cold-start credentials must persist on first successful open"
    );

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// Regression (Pixel 10a, 2026-12-31): when an in-process WorkManager bridge
/// cycle holds `state.redb` (registered via `rrcloud_core::cycle::
/// begin_background_cycle`), foreground `configure()` must preempt that
/// background cycle and acquire `state.redb` on the very first attempt once
/// the worker drops its handle — instead of locking the user out for minutes.
#[test]
fn configure_preempts_in_process_background_cycle_and_succeeds_immediately() {
    let _cycle_test = CYCLE_TEST_LOCK.blocking_lock();
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
    let ready_bg = std::sync::Arc::clone(&ready);
    let state_bg = state.clone();

    // Simulated in-process WorkManager thread holding `state.redb` until
    // foreground preemption trips `cancel`, then dropping `db` before `bg_guard`.
    let worker_thread = std::thread::spawn(move || {
        let (bg_guard, cancel) = rrcloud_core::cycle::begin_background_cycle()
            .expect("simulated WorkManager bridge acquires cycle lock");
        let worker_db = rrcloud_core::state::SyncDb::open(
            state_bg.join("state.redb"),
            Some(
                rrcloud_core::clock::DeviceId::new("00000000-0000-4000-8000-000000000099")
                    .expect("device id"),
            ),
        )
        .expect("simulated WorkManager bridge opens state.redb");
        ready_bg.wait();
        while !cancel.is_cancelled() {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        drop(worker_db);
        drop(bg_guard);
    });

    ready.wait();
    let mgr = SyncManager::new_inert();
    mgr.configure(settings(), creds(), root.clone(), state.clone())
        .expect("configure must preempt in-process WorkManager and succeed on first try");
    assert!(mgr.status().configured);

    worker_thread.join().expect("worker thread join");

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}

/// Regression (Fairphone 6 Quick Cull, 2026-12-31): `stub_medium_thumb_bytes`
/// returns the durable `_medium.jpg` directly for a stub that has one and
/// `None` for a stub without one (e.g. a non-RAW JPEG stub), so Quick Cull
/// displays stubs without waiting on the grid thumbnail queue and never stalls
/// on `"loading…"` when no cloud preview exists.
#[test]
fn stub_medium_thumb_bytes_serves_present_thumb_and_returns_none_when_absent() {
    let root = tempfile::tempdir().expect("root").keep();
    let state = tempfile::tempdir().expect("state").keep();

    let mgr = SyncManager::new_inert();
    mgr.configure(settings(), creds(), root.clone(), state.clone())
        .expect("configure");

    let nef = root.join("_DSC1648.NEF");
    let jpg = root.join("_DSC1648.JPG");
    let nef_b3 = rrcloud_core::semhash::Blake3Hex::from_bytes(b"nef-bytes");
    let jpg_b3 = rrcloud_core::semhash::Blake3Hex::from_bytes(b"jpg-bytes");
    mgr.create_stub(&nef, nef_b3.as_str(), 4096, 1_700_000_000)
        .expect("create nef stub");
    mgr.create_stub(&jpg, jpg_b3.as_str(), 2048, 1_700_000_000)
        .expect("create jpg stub");

    // Seed durable `_medium.jpg` for the NEF stub, and a fresh `.nothumb`
    // negative-cache marker for the JPG stub (simulating worker NotPublished).
    let thumbs_dir = state.join("thumbs");
    std::fs::create_dir_all(&thumbs_dir).expect("mkdir thumbs");
    let nef_cid = rrcloud_core::semhash::ContentId::from_blake3(&nef_b3);
    let jpg_cid = rrcloud_core::semhash::ContentId::from_blake3(&jpg_b3);
    let expected_jpeg = b"\xff\xd8\xff\xe0stub-medium-jpeg";
    std::fs::write(
        rrcloud_core::transfer::stub_thumb_path(
            &thumbs_dir,
            &nef_cid,
            rrcloud_core::keys::ThumbSize::Medium,
        ),
        expected_jpeg,
    )
    .expect("write durable medium thumb");
    std::fs::write(
        rrcloud_core::transfer::stub_thumb_missing_marker(
            &thumbs_dir,
            &jpg_cid,
            rrcloud_core::keys::ThumbSize::Medium,
        ),
        b"",
    )
    .expect("write nothumb marker");

    assert_eq!(
        mgr.stub_medium_thumb_bytes(&nef).as_deref(),
        Some(expected_jpeg.as_slice()),
        "stub with durable medium thumb must return its bytes directly"
    );
    assert_eq!(
        mgr.stub_medium_thumb_bytes(&jpg),
        None,
        "stub with no published thumb must return None immediately"
    );

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&state);
}
