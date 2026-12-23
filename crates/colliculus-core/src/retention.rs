//! When a sweep that deletes finished work is next due.

use std::sync::Mutex;

/// Finished work that still owes something is looked at again this much later.
/// Without the pause, a row that can't be deleted yet would keep the timer due.
pub(crate) const RECHECK_MS: u64 = 60 * 60 * 1000;

/// The timer keeps its place in memory only, so the first sweep after a start
/// covers everything that is old enough.
pub(crate) struct SweepTimer {
    keep_ms: u64,
    state: Mutex<State>,
}

struct State {
    swept_through_ms: i64,
    recheck_at_ms: Option<u64>,
}

impl SweepTimer {
    pub(crate) fn new(keep_ms: u64) -> Self {
        Self {
            keep_ms,
            state: Mutex::new(State {
                swept_through_ms: -1,
                recheck_at_ms: None,
            }),
        }
    }

    /// Work that ended at or before this has had its sweep. Any of it still
    /// there waits for the recheck.
    pub(crate) fn swept_through_ms(&self) -> i64 {
        self.lock().swept_through_ms
    }

    /// `next_end_ms` is the earliest end after `swept_through_ms`.
    pub(crate) fn due_ms(&self, next_end_ms: Option<u64>) -> Option<u64> {
        next_end_ms
            .map(|end| end.saturating_add(self.keep_ms))
            .into_iter()
            .chain(self.lock().recheck_at_ms)
            .min()
    }

    /// Work that ended at or before this is old enough to delete.
    pub(crate) fn cutoff_ms(&self, now_ms: u64) -> i64 {
        i64::try_from(now_ms.saturating_sub(self.keep_ms)).unwrap_or(i64::MAX)
    }

    pub(crate) fn swept(&self, now_ms: u64, look_again: bool) {
        let mut state = self.lock();
        state.swept_through_ms = self.cutoff_ms(now_ms);
        state.recheck_at_ms = look_again.then(|| now_ms.saturating_add(RECHECK_MS));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
