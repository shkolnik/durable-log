//! The environment a journal runs in: storage, clock, failure points, salt and a live-thread tracker.

use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use crate::clock::{Clock, SystemClock};
use crate::failpoint::{FailPoints, hit};
use crate::options::SHORT_SEGMENT;
use crate::storage::{RealStorage, Storage};

#[derive(Clone)]
pub(crate) struct Env {
    pub storage: Arc<dyn Storage>,
    pub clock: Arc<dyn Clock>,
    pub failpoints: Arc<FailPoints>,
    /// Fixed in tests so runs replay; `None` picks a random salt for a new journal.
    pub salt: Option<u64>,
    pub threads: Arc<ThreadTracker>,
    /// The size of a short segment (spec 5.2): `SHORT_SEGMENT`, or smaller in tests. Users take
    /// `min(short_segment, options.segment_size)`.
    pub short_segment: u64,
    /// A clean open runs the full scan of spec step 5d in place of the probe. For measuring only (Q2): false
    /// outside a `TestEnv` that sets it.
    pub full_tail_scan: bool,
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
            short_segment: SHORT_SEGMENT,
            full_tail_scan: false,
        }
    }

    /// Spawns a journal thread named `name`. The thread counts as live from before the spawn: its `ThreadGuard` is
    /// made here and moved into it, so `ThreadTracker::wait_all_exited` never returns while a thread that has not
    /// started yet is still to run. The guard drops on the new thread when `body` returns or panics. Failure point
    /// `thread.start` is the first thing the new thread does.
    pub(crate) fn spawn(&self, name: &str, body: impl FnOnce() + Send + 'static) -> io::Result<JoinHandle<()>> {
        let guard = self.threads.enter(self.clock.clone());
        let failpoints = self.failpoints.clone();
        std::thread::Builder::new().name(name.to_string()).spawn(move || {
            let _guard = guard;
            // Only `Hold` is meant here: it parks a thread that is spawned but has run nothing. An error is ignored.
            let _ = hit(&failpoints, "thread.start");
            body();
        })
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
    /// The size of short segments, so a simulated journal can use short segments below its `segment_size`.
    /// `None` means `SHORT_SEGMENT` (1 MiB). Every user takes `min(short_segment, options.segment_size)`, so a
    /// journal with segments of 1 MiB or less keeps a first segment of its full size.
    pub short_segment: Option<u64>,
    /// A clean open runs the full scan of spec step 5d (every 8-byte offset after E in E's segment and in every
    /// later segment) in place of the 1 MiB probe; a non-zero byte after E in E's segment still makes it a crash
    /// open, as the probe would. For measuring the two against each other (Q2) only. False by default.
    pub full_tail_scan: bool,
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
            short_segment: None,
            full_tail_scan: false,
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
            short_segment: None,
            full_tail_scan: false,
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
            short_segment: t.short_segment.unwrap_or(SHORT_SEGMENT),
            full_tail_scan: t.full_tail_scan,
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
    /// Counts a thread as live until the returned guard drops. Every journal thread holds one for its whole life,
    /// made before the thread is spawned (`Env::spawn`), so a thread that has not started yet already counts.
    /// Dropping it, also when the thread panics, calls `clock.thread_done()`, so journal threads never call
    /// `thread_done` themselves.
    pub fn enter(self: &Arc<Self>, clock: Arc<dyn Clock>) -> ThreadGuard {
        *self.live.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        ThreadGuard { tracker: self.clone(), clock }
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn live(&self) -> usize {
        *self.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Returns once no journal thread is alive.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn wait_all_exited(&self) {
        let mut live = self.live.lock().unwrap_or_else(|e| e.into_inner());
        while *live > 0 {
            live = self.changed.wait(live).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Dropping it tells the clock the thread is done (a test clock stops waiting for it), then marks the thread exited.
/// Drop it on the thread it counts: `thread_done` acts on the thread that drops it.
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

    /// A spawned thread counts as live before it runs anything, so `wait_all_exited` cannot return while it has
    /// still to start (the gate 5 review fixes: a reaper `Checkpoint` landed while the crash driver's inspector
    /// was reading, after `wait_all_exited` had returned before the journal's threads started).
    #[cfg(feature = "fault-injection")]
    #[test]
    fn spawned_thread_counts_before_it_starts() {
        use crate::failpoint::FailAction;
        let env = Env::real();
        env.failpoints.set("thread.start", FailAction::Hold, 0);
        let ran = Arc::new(Mutex::new(false));
        let r = ran.clone();
        let handle = env.spawn("test-thread", move || *r.lock().unwrap() = true).unwrap();
        env.failpoints.wait_until_held("thread.start");
        assert_eq!(env.threads.live(), 1, "a parked, not yet started thread must count as live");
        assert!(!*ran.lock().unwrap());
        env.failpoints.release("thread.start");
        handle.join().unwrap();
        env.threads.wait_all_exited();
        assert!(*ran.lock().unwrap());
        assert_eq!(env.threads.live(), 0);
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
