//! The process-wide "one sync cycle at a time" lock (ARCHITECTURE.md §5.1,
//! in-process half).
//!
//! Two cycle engines can run inside one app process: the host app's own
//! `SyncManager` cycle (the webview-driven foreground driver) and, on
//! Android, this crate's bridge cycle (`android::bridge::runSyncCycle`,
//! driven by WorkManager, which may execute its `Worker` in-process). They
//! share one redb, whose write transactions are serialized — but a cycle is
//! many transactions plus filesystem writes, and the §3.5 stub pass of one
//! cycle can interleave with the download pump of the other into a record
//! that says `Stub` over a file holding the full verified bytes (observed on
//! a device as a fully-local photo wearing the cloud-off badge). Both
//! engines take this lock for the whole cycle, so within a process at most
//! one cycle is ever in flight. A contender backs off immediately rather
//! than blocking: WorkManager already owns the retry/backoff policy, and the
//! foreground driver simply tries again on its next tick.
//!
//! Cross-process exclusion is redb's own file lock
//! ([`crate::state::StateError::AlreadyLocked`]); this lock is the
//! same-process complement. The on-demand hydrate path (`ensure_local` at
//! the open/edit guard sites) deliberately does NOT take it — it is
//! user-driven and already serialized per item by `download_item`'s
//! transition CAS.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

use crate::transfer::CancelFlag;

static CYCLE_LOCK: Mutex<()> = Mutex::new(());

/// Monotonic counter incremented each time an in-process background bridge
/// cycle finishes and releases `state.redb` + `CYCLE_LOCK`. Lets a foreground
/// opener detect a worker that exited in the window between `SyncDb::open`
/// returning `AlreadyLocked` and calling `preempt_and_wait_background_cycle`.
static BG_COMPLETED_GEN: AtomicU64 = AtomicU64::new(0);

struct ActiveBackgroundCycle {
    cancel: CancelFlag,
    preempted: Arc<AtomicBool>,
}

/// Active background bridge cycle cancellation state (paired with a condvar so
/// a foreground thread that preempts an in-process WorkManager cycle wakes up
/// the microsecond the background cycle drops `state.redb` and `CYCLE_LOCK`).
///
/// Lock order: `CYCLE_LOCK` -> `BG_CYCLE_STATE.0`. Callers that only signal or
/// observe background preemption (`preempt_*`, `is_background_cycle_running`)
/// touch `BG_CYCLE_STATE` alone and never lock `CYCLE_LOCK`.
static BG_CYCLE_STATE: (Mutex<Option<ActiveBackgroundCycle>>, Condvar) =
    (Mutex::new(None), Condvar::new());

/// Held by the one running sync cycle in this process; dropping it releases
/// the lock.
#[must_use = "the cycle lock is released as soon as the guard is dropped"]
pub struct CycleGuard(#[allow(dead_code)] MutexGuard<'static, ()>);

impl std::fmt::Debug for CycleGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CycleGuard")
    }
}

/// Held by an in-process background bridge cycle (`android::bridge::runSyncCycle`).
/// Dropping it releases `CYCLE_LOCK` first, then clears the active background
/// cancel slot, bumps [`background_completed_generation`], and wakes any
/// foreground thread waiting in [`preempt_and_wait_background_cycle`]. Callers
/// MUST drop their `SyncDb` handle before dropping this guard so waiting
/// foreground threads observe both `state.redb` and `CYCLE_LOCK` free.
#[must_use = "the background cycle guard is released as soon as it is dropped"]
pub struct BackgroundCycleGuard {
    cycle: Option<CycleGuard>,
    preempted: Arc<AtomicBool>,
}

impl BackgroundCycleGuard {
    /// `true` iff foreground preemption ([`preempt_background_cycle`] or
    /// [`preempt_and_wait_background_cycle`]) cancelled this background cycle,
    /// independent of wall-clock budget expiry.
    pub fn was_preempted(&self) -> bool {
        self.preempted.load(Ordering::SeqCst)
    }
}

impl std::fmt::Debug for BackgroundCycleGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BackgroundCycleGuard")
    }
}

impl Drop for BackgroundCycleGuard {
    fn drop(&mut self) {
        // Release CYCLE_LOCK before waking waiting foreground threads so a
        // woken foreground cycle can immediately acquire both state.redb and
        // CYCLE_LOCK without a transient race. Only clear BG_CYCLE_STATE if it
        // still points to THIS guard (a successor background cycle may have
        // acquired CYCLE_LOCK and installed itself in the brief window after
        // `self.cycle.take()`).
        self.cycle.take();
        let mut slot = BG_CYCLE_STATE
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot
            .as_ref()
            .is_some_and(|a| Arc::ptr_eq(&a.preempted, &self.preempted))
        {
            *slot = None;
        }
        BG_COMPLETED_GEN.fetch_add(1, Ordering::SeqCst);
        BG_CYCLE_STATE.1.notify_all();
    }
}

/// Returns the monotonic generation of completed in-process background bridge
/// cycles.
pub fn background_completed_generation() -> u64 {
    BG_COMPLETED_GEN.load(Ordering::SeqCst)
}

/// Tries to become the one running sync cycle in this process. `None` when
/// another cycle currently holds the lock (the caller should back off and
/// retry later, not block).
///
/// A poisoned lock (a cycle panicked while holding it) is recovered: the
/// mutex guards no data of its own, only the "a cycle is running" fact, and
/// that cycle is certainly not running any more.
pub fn try_lock_cycle() -> Option<CycleGuard> {
    match CYCLE_LOCK.try_lock() {
        Ok(guard) => Some(CycleGuard(guard)),
        Err(TryLockError::WouldBlock) => None,
        Err(TryLockError::Poisoned(poisoned)) => Some(CycleGuard(poisoned.into_inner())),
    }
}

/// Acquires the process-wide cycle lock for an in-process background bridge
/// cycle and registers a [`CancelFlag`] that [`preempt_background_cycle`] trips
/// when the foreground app resumes or opens a photo.
pub fn begin_background_cycle() -> Option<(BackgroundCycleGuard, CancelFlag)> {
    let cycle = try_lock_cycle()?;
    let cancel = CancelFlag::new();
    let preempted = Arc::new(AtomicBool::new(false));
    let mut slot = BG_CYCLE_STATE
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *slot = Some(ActiveBackgroundCycle {
        cancel: cancel.clone(),
        preempted: Arc::clone(&preempted),
    });
    drop(slot);
    Some((
        BackgroundCycleGuard {
            cycle: Some(cycle),
            preempted,
        },
        cancel,
    ))
}

/// Signals any currently-running in-process background bridge cycle to yield
/// `state.redb` to the foreground app immediately. Non-blocking (safe to call
/// from Android's `onResume` UI thread). Returns `true` if a background cycle
/// was active when called.
pub fn preempt_background_cycle() -> bool {
    let slot = BG_CYCLE_STATE
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(active) = slot.as_ref() {
        active.preempted.store(true, Ordering::SeqCst);
        active.cancel.cancel();
        true
    } else {
        false
    }
}

/// Signals an active in-process background bridge cycle to yield and waits up
/// to `timeout` for its [`BackgroundCycleGuard`] (and therefore its `SyncDb`
/// and `CYCLE_LOCK`) to drop. Returns `false` immediately with zero wait when
/// no in-process background cycle is running; returns `true` when an active
/// background cycle was preempted and exited within `timeout`.
pub fn preempt_and_wait_background_cycle(timeout: Duration) -> bool {
    let mut slot = BG_CYCLE_STATE
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(active) = slot.as_ref() else {
        return false;
    };
    let target = Arc::clone(&active.preempted);
    active.preempted.store(true, Ordering::SeqCst);
    active.cancel.cancel();
    let deadline = Instant::now() + timeout;
    while slot
        .as_ref()
        .is_some_and(|a| Arc::ptr_eq(&a.preempted, &target))
    {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return false;
        };
        if remaining.is_zero() {
            return false;
        }
        let (guard, wait_res) = BG_CYCLE_STATE
            .1
            .wait_timeout(slot, remaining)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        slot = guard;
        if wait_res.timed_out()
            && slot
                .as_ref()
                .is_some_and(|a| Arc::ptr_eq(&a.preempted, &target))
        {
            return false;
        }
    }
    true
}

/// Whether an in-process background bridge cycle currently holds the cycle lock.
pub fn is_background_cycle_running() -> bool {
    BG_CYCLE_STATE
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .is_some()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        background_completed_generation, begin_background_cycle, is_background_cycle_running,
        preempt_and_wait_background_cycle, preempt_background_cycle, try_lock_cycle,
    };

    // One test, run as sequential phases: the lock is process-global, so two
    // `#[test]`s touching it would race each other on the test harness's
    // threads.
    #[test]
    fn one_cycle_at_a_time_released_on_drop_and_recovered_from_poison() {
        let first = try_lock_cycle().expect("free lock");
        assert!(
            try_lock_cycle().is_none(),
            "a second cycle must not start while one is running"
        );
        assert!(
            begin_background_cycle().is_none(),
            "a background cycle must not start while a foreground cycle holds the lock"
        );
        drop(first);
        let again = try_lock_cycle().expect("released on drop");
        drop(again);

        let result = std::panic::catch_unwind(|| {
            let _guard = try_lock_cycle().expect("free lock");
            panic!("cycle blew up while holding the lock");
        });
        assert!(result.is_err());
        assert!(
            try_lock_cycle().is_some(),
            "poison is recovered: the next cycle can run"
        );

        // Background preemption phase: no active background cycle -> false with zero wait.
        assert!(!is_background_cycle_running());
        assert!(!preempt_background_cycle());
        assert!(!preempt_and_wait_background_cycle(Duration::from_secs(5)));

        // Active background cycle -> preempt trips its cancel flag, sets
        // `was_preempted()`, bumps generation, and frees CYCLE_LOCK before waking.
        let gen_before = background_completed_generation();
        let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
        let ready_bg = std::sync::Arc::clone(&ready);
        let bg_thread = std::thread::spawn(move || {
            let (bg_guard, cancel) =
                begin_background_cycle().expect("background cycle acquires lock");
            assert!(is_background_cycle_running());
            assert!(!cancel.is_cancelled());
            assert!(!bg_guard.was_preempted());
            assert!(try_lock_cycle().is_none());
            ready_bg.wait();
            while !cancel.is_cancelled() {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(bg_guard.was_preempted());
            drop(bg_guard);
        });
        ready.wait();
        assert!(
            preempt_and_wait_background_cycle(Duration::from_secs(2)),
            "foreground preemption must wake promptly once the background cycle yields"
        );
        // Both CYCLE_LOCK and completion generation must already reflect exit.
        assert!(try_lock_cycle().is_some());
        assert!(background_completed_generation() > gen_before);
        bg_thread.join().expect("background thread join");
        assert!(!is_background_cycle_running());
        assert!(!preempt_background_cycle());
    }
}
