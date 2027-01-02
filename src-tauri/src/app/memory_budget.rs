use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::library::file_ops::read_file_mapped;

struct BudgetState {
    total: u64,
    in_use: u64,
}

pub struct MemoryBudget {
    state: Mutex<BudgetState>,
    released: Condvar,
    waiting: AtomicUsize,
}

pub struct MemoryReservation {
    budget: Arc<MemoryBudget>,
    bytes: u64,
}

struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn enter(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn total_ram_budget_bytes(fraction: f64) -> u64 {
    let mut sys = match sysinfo::System::new() {
        Ok(sys) => sys,
        Err(_) => sysinfo::System::new_with_specifics(sysinfo::RefreshKind::nothing())
            .expect("sysinfo must support this platform"),
    };
    sys.refresh_memory();
    (sys.total_memory() as f64 * fraction) as u64
}

impl MemoryBudget {
    pub fn new(total: u64) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(BudgetState { total, in_use: 0 }),
            released: Condvar::new(),
            waiting: AtomicUsize::new(0),
        })
    }

    pub fn from_total_ram(fraction: f64) -> Arc<Self> {
        Self::new(total_ram_budget_bytes(fraction))
    }

    #[cfg(test)]
    pub fn total(&self) -> u64 {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).total
    }

    #[cfg(test)]
    pub fn available(&self) -> u64 {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.total.saturating_sub(state.in_use)
    }

    /// Updates the total budget in place while preserving outstanding
    /// reservations (`in_use`), waking blocked waiters so they re-evaluate
    /// against the updated limit.
    pub fn set_total(&self, new_total: u64) {
        let changed = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let changed = state.total != new_total;
            state.total = new_total;
            changed
        };
        if changed {
            self.released.notify_all();
        }
    }

    pub fn set_fraction_of_total_ram(&self, fraction: f64) {
        self.set_total(total_ram_budget_bytes(fraction));
    }

    pub fn reserve(
        self: &Arc<Self>,
        bytes: u64,
        cancellation_token: Option<&AtomicBool>,
    ) -> Option<MemoryReservation> {
        self.take(bytes, cancellation_token, false)
    }

    pub fn reserve_behind_waiters(
        self: &Arc<Self>,
        bytes: u64,
        cancellation_token: &AtomicBool,
    ) -> Option<MemoryReservation> {
        self.take(bytes, Some(cancellation_token), true)
    }

    /// Non-blocking, non-clamping reservation for opportunistic background
    /// work (such as local smart-preview backfill): succeeds only when `bytes`
    /// fits within unused budget capacity right now and no foreground waiter
    /// is queued.
    pub fn try_reserve_exact(self: &Arc<Self>, bytes: u64) -> Option<MemoryReservation> {
        if self.waiting.load(Ordering::SeqCst) > 0 {
            return None;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if self.waiting.load(Ordering::SeqCst) > 0 {
            return None;
        }
        let avail = state.total.saturating_sub(state.in_use);
        if bytes > state.total || avail < bytes {
            return None;
        }
        state.in_use = state.in_use.saturating_add(bytes);
        Some(MemoryReservation {
            budget: Arc::clone(self),
            bytes,
        })
    }

    fn take(
        self: &Arc<Self>,
        bytes: u64,
        cancellation_token: Option<&AtomicBool>,
        yielding: bool,
    ) -> Option<MemoryReservation> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut waiting = None;
        loop {
            let req = bytes.min(state.total);
            let avail = state.total.saturating_sub(state.in_use);
            if avail >= req && (!yielding || self.waiting.load(Ordering::SeqCst) == 0) {
                state.in_use = state.in_use.saturating_add(req);
                return Some(MemoryReservation {
                    budget: Arc::clone(self),
                    bytes: req,
                });
            }
            if cancellation_token.is_some_and(|token| token.load(Ordering::SeqCst)) {
                return None;
            }
            if !yielding {
                waiting.get_or_insert_with(|| Waiting::enter(&self.waiting));
            }
            state = self
                .released
                .wait_timeout(state, Duration::from_millis(200))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock().unwrap_or_else(|e| e.into_inner());
        state.in_use = state.in_use.saturating_sub(self.bytes);
        drop(state);
        self.budget.released.notify_all();
    }
}

pub fn image_pixel_count(path: &Path, is_raw: bool) -> Option<u64> {
    if is_raw {
        return raw_pixel_count(&read_file_mapped(path).ok()?);
    }
    let (width, height) = image::image_dimensions(path).ok()?;
    Some(width as u64 * height as u64)
}

pub fn raw_pixel_count(file_bytes: &[u8]) -> Option<u64> {
    let (width, height) = crate::decode::raw_processing::raw_dimensions(file_bytes)?;
    Some(width as u64 * height as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_total_preserves_outstanding_reservations_across_shrink_and_grow() {
        let budget = MemoryBudget::new(1000);
        assert_eq!(budget.total(), 1000);
        assert_eq!(budget.available(), 1000);

        let r1 = budget.reserve(600, None).expect("reserve 600");
        assert_eq!(budget.available(), 400);

        // Shrink below currently in-use bytes (e.g. toggling Low-RAM On mid-op).
        budget.set_total(500);
        assert_eq!(budget.total(), 500);
        assert_eq!(budget.available(), 0);

        // Dropping the 600-byte reservation restores available to the full new total (500), never 600.
        drop(r1);
        assert_eq!(budget.available(), 500);

        // Grow total back (e.g. toggling Low-RAM Off) while holding a 200-byte reservation.
        let r2 = budget.reserve(200, None).expect("reserve 200");
        assert_eq!(budget.available(), 300);
        budget.set_total(1200);
        assert_eq!(budget.available(), 1000);
        drop(r2);
        assert_eq!(budget.available(), 1200);
    }

    #[test]
    fn try_reserve_exact_never_clamps_or_blocks_when_request_exceeds_headroom() {
        let budget = MemoryBudget::new(1000);
        assert!(
            budget.try_reserve_exact(1001).is_none(),
            "request above total budget must be declined, not clamped"
        );
        let held = budget.try_reserve_exact(700).expect("700 fits in 1000");
        assert_eq!(budget.available(), 300);
        assert!(
            budget.try_reserve_exact(400).is_none(),
            "request above remaining headroom must return None immediately"
        );
        drop(held);
        assert_eq!(budget.available(), 1000);
    }
}
