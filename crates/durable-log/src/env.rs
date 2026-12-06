//! The environment a journal runs in: storage, clock, failure points, salt and a live-thread tracker.

use std::sync::{Arc, Condvar, Mutex};

use crate::clock::{Clock, SystemClock};
use crate::failpoint::FailPoints;
use crate::storage::{RealStorage, Storage};

#[derive(Clone)]
pub(crate) struct Env {
    pub storage: Arc<dyn Storage>,
    pub clock: Arc<dyn Clock>,
    pub failpoints: Arc<FailPoints>,
    /// Fixed in tests so runs replay; `None` picks a random salt for a new journal.
    pub salt: Option<u64>,
    pub threads: Arc<ThreadTracker>,
}

impl Env {
    /// Real storage, the system clock, no failure points armed.
    pub(crate) fn real() -> Env {
        Env {
            storage: Arc::new(RealStorage),
            clock: Arc::new(SystemClock),
            failpoints: FailPoints::new(),
            salt: None,
            threads: Arc::new(ThreadTracker::default()),
        }
    }
}

/// A test environment. Feature `fault-injection` only; not a stable API.
#[cfg(feature = "fault-injection")]
#[derive(Clone)]
pub struct TestEnv {
    pub storage: Arc<dyn Storage>,
    pub clock: Arc<dyn Clock>,
    pub failpoints: Arc<FailPoints>,
    pub salt: Option<u64>,
    pub threads: Arc<ThreadTracker>,
}

#[cfg(feature = "fault-injection")]
impl TestEnv {
    /// Simulated storage and a test clock; the salt is `seed | 1`, so it is never zero and runs replay.
    ///
    /// `storage` is a session of the returned `SimStorage`: after a kill or power loss every call through it fails,
    /// so a dead journal's threads cannot change the files. To reopen after a crash, use [`TestEnv::after_crash`].
    pub fn sim(seed: u64) -> (TestEnv, Arc<crate::storage::SimStorage>, Arc<crate::clock::TestClock>) {
        let storage = crate::storage::SimStorage::new();
        // A fixed, plausible wall time: 2026-01-01T00:00:00Z.
        let clock = crate::clock::TestClock::new(1_767_225_600_000_000_000);
        let env = TestEnv {
            storage: storage.session(),
            clock: clock.clone(),
            failpoints: FailPoints::new(),
            salt: Some(seed | 1),
            threads: Arc::new(ThreadTracker::default()),
        };
        (env, storage, clock)
    }

    /// The same environment with a fresh session of `sim`, for reopening after a kill or power loss. It is
    /// `TestEnv { storage: sim.session(), ..self.clone() }`.
    pub fn after_crash(&self, sim: &Arc<crate::storage::SimStorage>) -> TestEnv {
        TestEnv { storage: sim.session(), ..self.clone() }
    }

    /// Real storage and the system clock, with the given failure points.
    pub fn real(failpoints: Arc<FailPoints>) -> TestEnv {
        TestEnv {
            storage: Arc::new(RealStorage),
            clock: Arc::new(SystemClock),
            failpoints,
            salt: None,
            threads: Arc::new(ThreadTracker::default()),
        }
    }
}

#[cfg(feature = "fault-injection")]
impl From<&TestEnv> for Env {
    fn from(t: &TestEnv) -> Env {
        Env {
            storage: t.storage.clone(),
            clock: t.clock.clone(),
            failpoints: t.failpoints.clone(),
            salt: t.salt,
            threads: t.threads.clone(),
        }
    }
}

/// Counts live journal threads, so tests can wait for them to exit without sleeping.
#[derive(Default)]
pub struct ThreadTracker {
    live: Mutex<usize>,
    changed: Condvar,
}

impl ThreadTracker {
    /// Every journal thread holds the returned guard for its whole life. Dropping it, also when the thread panics,
    /// calls `clock.thread_done()`, so journal threads never call `thread_done` themselves.
    pub fn enter(self: &Arc<Self>, clock: Arc<dyn Clock>) -> ThreadGuard {
        *self.live.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        ThreadGuard { tracker: self.clone(), clock }
    }

    pub fn live(&self) -> usize {
        *self.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Returns once no journal thread is alive.
    pub fn wait_all_exited(&self) {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        while *live > 0 {
            live = self.changed.wait(live).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Dropping it tells the clock the thread is done (a test clock stops waiting for it), then marks the thread exited.
/// Drop it on the thread that entered.
pub struct ThreadGuard {
    tracker: Arc<ThreadTracker>,
    clock: Arc<dyn Clock>,
}

impl Drop for ThreadGuard {
    fn drop(&mut self) {
        self.clock.thread_done();
        let mut live = self.tracker.live.lock().unwrap_or_else(|e| e.into_inner());
        *live -= 1;
        self.tracker.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_counts_and_waits() {
        let tracker = Arc::new(ThreadTracker::default());
        let guard = tracker.enter(Arc::new(SystemClock));
        assert_eq!(tracker.live(), 1);
        let t = tracker.clone();
        let h = std::thread::spawn(move || t.wait_all_exited());
        drop(guard);
        h.join().unwrap();
        assert_eq!(tracker.live(), 0);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn guard_settles_a_thread_that_panics_after_waking() {
        use crate::clock::{Kick, TestClock};
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;
        // Hang guard only: turns a hang into a failure. Never a timing assertion.
        const HANG: Duration = Duration::from_secs(60);

        let clock = TestClock::new(0);
        let tracker = Arc::new(ThreadTracker::default());
        let (c, t) = (clock.clone(), tracker.clone());
        let worker = thread::spawn(move || {
            let _guard = t.enter(c.clone());
            c.sleep_until(Duration::from_millis(100), &Kick::new());
            panic!("a journal thread dies after waking");
        });
        while clock.sleepers() == 0 {
            thread::yield_now();
        }
        // `advance` waits for the woken thread; the guard's drop must settle it.
        let (tx, rx) = mpsc::channel();
        let c = clock.clone();
        thread::spawn(move || {
            c.advance(Duration::from_millis(100));
            let _ = tx.send(());
        });
        rx.recv_timeout(HANG).expect("advance hung on a dead thread");
        assert!(worker.join().is_err());
        tracker.wait_all_exited();
    }
}
