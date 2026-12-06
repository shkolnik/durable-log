//! Clocks (spec 9): an injectable wall and monotonic clock, kicks, and the journal clock.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub trait Clock: Send + Sync + 'static {
    /// Unix epoch nanoseconds.
    fn wall_nanos(&self) -> i64;
    /// Monotonic, arbitrary origin.
    fn now(&self) -> Duration;
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake;
    /// Called as a journal thread exits, by the thread's `ThreadGuard` drop (also on panic).
    fn thread_done(&self) {}
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Wake {
    Deadline,
    Kicked,
}

/// Locks, ignoring poison: every guarded state here stays valid if a holder panics.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Nanoseconds in `d`, saturating at `i64::MAX`.
fn nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

/// A wake-up signal. A kick before `sleep_until` is not lost.
pub struct Kick {
    state: Mutex<KickState>,
    cv: Condvar,
}

struct KickState {
    kicked: bool,
    /// The test clock a sleeper is parked on, so a kick can wake it.
    #[cfg(feature = "fault-injection")]
    waker: Option<Arc<TestShared>>,
}

impl Kick {
    pub fn new() -> Kick {
        Kick {
            state: Mutex::new(KickState {
                kicked: false,
                #[cfg(feature = "fault-injection")]
                waker: None,
            }),
            cv: Condvar::new(),
        }
    }
    pub fn kick(&self) {
        let mut state = lock(&self.state);
        state.kicked = true;
        #[cfg(feature = "fault-injection")]
        let waker = state.waker.clone();
        drop(state);
        self.cv.notify_all();
        #[cfg(feature = "fault-injection")]
        if let Some(shared) = waker {
            // Taking the lock orders this after a sleeper's flag check: it is either waiting or will see the flag.
            // A thread parked on this kick stops counting as a sleeper now, not when it next gets the lock, so a test
            // that waits for `sleepers()` never mistakes a kicked thread for a parked one.
            //
            // Invariant: a kick takes a thread out of `sleepers` only while the flag that thread will consume is
            // still set, checked under the clock lock (clock lock, then kick lock: the order `sleep_until` uses).
            // Between setting the flag above and this point, another wake-up (a kick on another `Kick`, or a spurious
            // one) may let the sleeper take the flag, return and park again on this kick; removing it then would wake
            // it with no flag, out of `sleepers`, and it would report `Deadline` though time never moved. So a parked
            // thread missing from `sleepers` either has a flag to take or was woken by `advance` (its deadline
            // passed). Kicks never touch `woken`.
            let mut test = lock(&shared.state);
            if lock(&self.state).kicked {
                let me = self as *const Kick as usize;
                let kicked: Vec<_> = test.parked_on.iter().filter(|(_, k)| **k == me).map(|(id, _)| *id).collect();
                for id in kicked {
                    test.parked_on.remove(&id);
                    test.sleepers.remove(&id);
                }
            }
            drop(test);
            shared.wake.notify_all();
        }
    }
}

impl Default for Kick {
    fn default() -> Self {
        Kick::new()
    }
}

pub(crate) struct SystemClock;

/// The process-wide origin of `SystemClock::now`.
fn origin() -> Instant {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    *ORIGIN.get_or_init(Instant::now)
}

impl Clock for SystemClock {
    fn wall_nanos(&self) -> i64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => nanos(d),
            Err(e) => -nanos(e.duration()),
        }
    }
    fn now(&self) -> Duration {
        origin().elapsed()
    }
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake {
        let mut state = lock(&kick.state);
        loop {
            if state.kicked {
                state.kicked = false;
                return Wake::Kicked;
            }
            let now = self.now();
            if now >= deadline {
                return Wake::Deadline;
            }
            state = kick.cv.wait_timeout(state, deadline - now).unwrap_or_else(|e| e.into_inner()).0;
        }
    }
}

#[cfg(feature = "fault-injection")]
struct TestShared {
    state: Mutex<TestState>,
    /// Wakes parked sleepers (advance or kick).
    wake: Condvar,
    /// Wakes `advance` as woken threads settle.
    settled: Condvar,
}

#[cfg(feature = "fault-injection")]
struct TestState {
    wall: i64,
    mono: Duration,
    /// Parked threads and their deadlines.
    sleepers: std::collections::HashMap<std::thread::ThreadId, Duration>,
    /// Threads woken by `advance` that have not yet parked again or called `thread_done`.
    woken: std::collections::HashSet<std::thread::ThreadId>,
    /// The kick (by address) each parked thread waits on, so a kick stops counting that thread as a sleeper at once.
    parked_on: std::collections::HashMap<std::thread::ThreadId, usize>,
}

#[cfg(feature = "fault-injection")]
impl Kick {
    /// Consumes a pending kick, or registers `shared` so a later kick wakes the sleeper.
    fn take_or_register(&self, shared: &Arc<TestShared>) -> bool {
        let mut state = lock(&self.state);
        state.waker = Some(shared.clone());
        std::mem::take(&mut state.kicked)
    }
}

/// A clock tests move by hand. Feature `fault-injection` only.
///
/// Idle-wait rule: a thread woken by `advance` must get back to parking in `sleep_until`, or exit (its
/// `ThreadGuard` calls `thread_done`), without first blocking on anything that waits for time. `advance` returns
/// only when every thread it woke has parked again or is done, so a test sees the effects of each tick (several ticks
/// if the step covers them) before it goes on. Waiting for work or for a reply already on its way is fine.
///
/// `advance` waits only for threads it woke. A thread already running (for example after a kick) is not waited for,
/// so tests wait for `sleepers()` to reach the expected count first, and never call `advance` while another thread
/// kicks in a loop.
#[cfg(feature = "fault-injection")]
pub struct TestClock {
    shared: Arc<TestShared>,
}

#[cfg(feature = "fault-injection")]
impl TestClock {
    pub fn new(wall_nanos: i64) -> Arc<TestClock> {
        Arc::new(TestClock {
            shared: Arc::new(TestShared {
                state: Mutex::new(TestState {
                    wall: wall_nanos,
                    mono: Duration::ZERO,
                    sleepers: Default::default(),
                    woken: Default::default(),
                    parked_on: Default::default(),
                }),
                wake: Condvar::new(),
                settled: Condvar::new(),
            }),
        })
    }
    /// Wakes sleepers whose deadline passed and returns only when each woken thread has parked in `sleep_until`
    /// again or called `thread_done`. Calls that return at once (a passed deadline or a pending kick) do not count.
    pub fn advance(&self, d: Duration) {
        let shared = &self.shared;
        let mut state = lock(&shared.state);
        state.mono += d;
        state.wall = state.wall.saturating_add(nanos(d));
        let mono = state.mono;
        let due: Vec<_> = state.sleepers.iter().filter(|(_, deadline)| **deadline <= mono).map(|(id, _)| *id).collect();
        for id in due {
            state.sleepers.remove(&id);
            state.woken.insert(id);
        }
        shared.wake.notify_all();
        while !state.woken.is_empty() {
            state = shared.settled.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }
    pub fn set_wall(&self, wall_nanos: i64) {
        lock(&self.shared.state).wall = wall_nanos;
    }
    pub fn sleepers(&self) -> usize {
        lock(&self.shared.state).sleepers.len()
    }
}

#[cfg(feature = "fault-injection")]
impl Clock for TestClock {
    fn wall_nanos(&self) -> i64 {
        lock(&self.shared.state).wall
    }
    fn now(&self) -> Duration {
        lock(&self.shared.state).mono
    }
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake {
        let shared = &self.shared;
        let me = std::thread::current().id();
        let mut state = lock(&shared.state);
        // A thread `advance` woke stays in `woken` through calls that return at once (a pending kick or a passed
        // deadline): it is still running that tick. It settles only when it parks or calls `thread_done`.
        if kick.take_or_register(shared) {
            return Wake::Kicked;
        }
        if state.mono >= deadline {
            return Wake::Deadline;
        }
        if state.woken.remove(&me) {
            shared.settled.notify_all();
        }
        state.sleepers.insert(me, deadline);
        state.parked_on.insert(me, kick as *const Kick as usize);
        loop {
            state = shared.wake.wait(state).unwrap_or_else(|e| e.into_inner());
            // A kick sets its flag before it removes this thread from `sleepers`, so this sees it first.
            if kick.take_or_register(shared) {
                // If `advance` woke it too, it stays in `woken` until it sleeps again.
                state.sleepers.remove(&me);
                state.parked_on.remove(&me);
                return Wake::Kicked;
            }
            if !state.sleepers.contains_key(&me) {
                state.parked_on.remove(&me);
                return Wake::Deadline;
            }
        }
    }
    fn thread_done(&self) {
        let me = std::thread::current().id();
        let mut state = lock(&self.shared.state);
        state.sleepers.remove(&me);
        state.parked_on.remove(&me);
        if state.woken.remove(&me) {
            self.shared.settled.notify_all();
        }
    }
}

/// Journal time: `max(system clock, last reading + monotonic time since that reading)`. Never goes back, never
/// freezes.
pub(crate) struct JournalClock {
    clock: Arc<dyn Clock>,
    /// The last reading and the monotonic time it was taken at. Every reading moves it, so a clock that steps
    /// back after a reading cannot pull journal time back.
    base: Mutex<Base>,
}

struct Base {
    wall: i64,
    mono: Duration,
}

impl JournalClock {
    pub(crate) fn new(clock: Arc<dyn Clock>, last_reading: i64) -> JournalClock {
        let mono = clock.now();
        JournalClock { clock, base: Mutex::new(Base { wall: last_reading, mono }) }
    }
    pub(crate) fn now_wall(&self) -> i64 {
        self.reading().1
    }
    /// The system clock is behind journal time.
    #[cfg(all(test, feature = "fault-injection"))]
    pub(crate) fn behind(&self) -> bool {
        let (system, journal) = self.reading();
        system < journal
    }
    /// One system clock reading and the journal time computed from it.
    fn reading(&self) -> (i64, i64) {
        let mut base = lock(&self.base);
        let system = self.clock.wall_nanos();
        let mono = self.clock.now();
        let running = base.wall.saturating_add(nanos(mono.saturating_sub(base.mono)));
        let journal = system.max(running);
        *base = Base { wall: journal, mono };
        (system, journal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;

    /// Hang guard only: turns a hang into a failure. Never a timing assertion.
    const HANG: Duration = Duration::from_secs(60);

    fn run_bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(f());
        });
        rx.recv_timeout(HANG).expect("hung")
    }

    #[test]
    fn kick_before_sleep_wakes() {
        let wake = run_bounded(|| {
            let clock = SystemClock;
            let kick = Kick::new();
            kick.kick();
            let far = clock.now() + Duration::from_secs(3600);
            clock.sleep_until(far, &kick)
        });
        assert_eq!(wake, Wake::Kicked);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn kick_before_sleep_wakes_test_clock() {
        let wake = run_bounded(|| {
            let clock = TestClock::new(0);
            let kick = Kick::new();
            kick.kick();
            clock.sleep_until(Duration::from_secs(3600), &kick)
        });
        assert_eq!(wake, Wake::Kicked);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn kick_wakes_parked_test_clock_sleeper() {
        let clock = TestClock::new(0);
        let kick = Arc::new(Kick::new());
        let (c, k) = (clock.clone(), kick.clone());
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(c.sleep_until(Duration::from_secs(3600), &k));
        });
        while clock.sleepers() == 0 {
            thread::yield_now();
        }
        kick.kick();
        assert_eq!(rx.recv_timeout(HANG).expect("hung"), Wake::Kicked);
        assert_eq!(clock.sleepers(), 0);
    }

    /// A kicked thread stops counting as a sleeper when `kick` returns, not when it next runs. Otherwise a test that
    /// waits for `sleepers()` can take a kicked, running thread for a parked one (seen as a spare fill landing inside
    /// a "parked" window).
    #[cfg(feature = "fault-injection")]
    #[test]
    fn kicked_thread_leaves_sleepers_at_once() {
        let clock = TestClock::new(0);
        let kick = Arc::new(Kick::new());
        let (c, k) = (clock.clone(), kick.clone());
        let (tx, rx) = mpsc::channel();
        let (again_tx, again_rx) = mpsc::channel::<()>();
        thread::spawn(move || {
            for _ in 0..100 {
                let _ = tx.send(c.sleep_until(Duration::from_secs(3600), &k));
                if again_rx.recv().is_err() {
                    return;
                }
            }
        });
        for _ in 0..100 {
            while clock.sleepers() == 0 {
                thread::yield_now();
            }
            kick.kick();
            assert_eq!(clock.sleepers(), 0, "a kicked thread still counts as parked");
            assert_eq!(rx.recv_timeout(HANG).expect("hung"), Wake::Kicked);
            again_tx.send(()).unwrap();
        }
    }

    /// Gate 2 re-review MJ2: a thread that took its kick through another kick's wake-up and parked again on the same
    /// kick must not be pulled out of `sleepers` by the first kick's late removal. It would wake with no flag and
    /// report `Deadline` though the clock never moved.
    #[cfg(feature = "fault-injection")]
    #[test]
    fn late_kick_removal_never_reports_a_deadline() {
        use std::sync::atomic::{AtomicBool, Ordering};
        const WAKES: usize = 20_000;
        let clock = TestClock::new(0);
        let (k1, k2) = (Arc::new(Kick::new()), Arc::new(Kick::new()));
        // Registers the clock on `k2`, so its kicks wake the clock's sleepers too.
        k2.kick();
        assert_eq!(clock.sleep_until(Duration::from_secs(3600), &k2), Wake::Kicked);
        let stop = Arc::new(AtomicBool::new(false));
        let kicker = |k: &Arc<Kick>| {
            let (k, s) = (k.clone(), stop.clone());
            thread::spawn(move || {
                while !s.load(Ordering::SeqCst) {
                    k.kick();
                }
            })
        };
        let kickers = [kicker(&k1), kicker(&k2)];
        let (c, k, s) = (clock.clone(), k1.clone(), stop.clone());
        let sleeper = thread::spawn(move || {
            let mut deadline_after = None;
            for i in 0..WAKES {
                if c.sleep_until(Duration::from_secs(3600), &k) == Wake::Deadline {
                    deadline_after = Some(i);
                    break;
                }
            }
            s.store(true, Ordering::SeqCst);
            deadline_after
        });
        let deadline_after = run_bounded(move || sleeper.join().unwrap());
        for k in kickers {
            k.join().unwrap();
        }
        assert_eq!(deadline_after, None, "Deadline though the clock never moved");
        assert_eq!(clock.now(), Duration::ZERO);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn test_clock_advance_settles() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        let interval = Duration::from_millis(100);
        let clock = TestClock::new(0);
        let wakes = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let kick = Arc::new(Kick::new());
        let (c, w, s, k) = (clock.clone(), wakes.clone(), stop.clone(), kick.clone());
        let worker = thread::spawn(move || {
            let mut next = c.now() + interval;
            while !s.load(Ordering::SeqCst) {
                if c.sleep_until(next, &k) == Wake::Deadline {
                    w.fetch_add(1, Ordering::SeqCst);
                    next += interval;
                }
            }
            c.thread_done();
        });
        while clock.sleepers() == 0 {
            thread::yield_now();
        }
        for round in 1..=20u64 {
            clock.advance(interval);
            assert_eq!(wakes.load(Ordering::SeqCst), round);
            assert_eq!(clock.sleepers(), 1);
        }
        stop.store(true, Ordering::SeqCst);
        kick.kick();
        let joined = run_bounded(move || worker.join().is_ok());
        assert!(joined);
        assert_eq!(clock.sleepers(), 0);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn test_clock_moves_only_by_hand() {
        let clock = TestClock::new(1_000);
        assert_eq!(clock.wall_nanos(), 1_000);
        assert_eq!(clock.now(), Duration::ZERO);
        clock.advance(Duration::from_nanos(500));
        assert_eq!(clock.wall_nanos(), 1_500);
        assert_eq!(clock.now(), Duration::from_nanos(500));
        clock.set_wall(10);
        assert_eq!(clock.wall_nanos(), 10);
        assert_eq!(clock.now(), Duration::from_nanos(500));
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn journal_clock_never_goes_back() {
        let clock = TestClock::new(1_000_000);
        let jc = JournalClock::new(clock.clone(), 5_000_000);
        // The last reading is ahead of the system clock.
        assert_eq!(jc.now_wall(), 5_000_000);
        assert!(jc.behind());
        let mut prev = jc.now_wall();
        clock.advance(Duration::from_nanos(1_000));
        let t = jc.now_wall();
        assert!(t > prev, "journal time froze: {t} after {prev}");
        prev = t;
        // The system clock catches up, then steps back.
        clock.set_wall(9_000_000);
        let t = jc.now_wall();
        assert!(t >= 9_000_000 && t >= prev);
        assert!(!jc.behind());
        prev = t;
        clock.set_wall(2_000_000);
        let t = jc.now_wall();
        assert!(t >= prev, "journal time went back: {t} after {prev}");
        assert!(jc.behind());
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn journal_clock_runs_after_forward_jump_corrected() {
        let clock = TestClock::new(1_000_000_000);
        let jc = JournalClock::new(clock.clone(), 0);
        assert_eq!(jc.now_wall(), 1_000_000_000);
        // A jump far forward, read once, then corrected.
        clock.set_wall(100_000_000_000);
        assert_eq!(jc.now_wall(), 100_000_000_000);
        clock.set_wall(1_000_000_000);
        assert_eq!(jc.now_wall(), 100_000_000_000);
        // Journal time keeps running at the real rate from the high reading.
        clock.advance(Duration::from_secs(1));
        assert_eq!(jc.now_wall(), 101_000_000_000);
        clock.advance(Duration::from_secs(2));
        assert_eq!(jc.now_wall(), 103_000_000_000);
        assert!(jc.behind());
    }

    /// A 100 ms ticker that counts wakes and yields a while before each count, so a test thread released too early
    /// would see a stale count.
    #[cfg(feature = "fault-injection")]
    fn spawn_ticker(
        clock: &Arc<TestClock>,
        interval: Duration,
    ) -> (Arc<std::sync::atomic::AtomicU64>, Arc<std::sync::atomic::AtomicBool>, Arc<Kick>, thread::JoinHandle<()>)
    {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        let wakes = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let kick = Arc::new(Kick::new());
        let (c, w, s, k) = (clock.clone(), wakes.clone(), stop.clone(), kick.clone());
        let worker = thread::spawn(move || {
            let mut next = c.now() + interval;
            while !s.load(Ordering::SeqCst) {
                if c.sleep_until(next, &k) == Wake::Deadline {
                    for _ in 0..100 {
                        thread::yield_now();
                    }
                    w.fetch_add(1, Ordering::SeqCst);
                    next += interval;
                }
            }
            c.thread_done();
        });
        while clock.sleepers() == 0 {
            thread::yield_now();
        }
        (wakes, stop, kick, worker)
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn advance_settles_across_multiple_ticks() {
        use std::sync::atomic::Ordering;
        let interval = Duration::from_millis(100);
        let clock = TestClock::new(0);
        let (wakes, stop, kick, worker) = spawn_ticker(&clock, interval);
        // 250 ms covers two ticks: the second deadline has passed when the thread asks for it, so that call returns
        // at once. `advance` must wait until the thread parks for the third.
        clock.advance(Duration::from_millis(250));
        assert_eq!(wakes.load(Ordering::SeqCst), 2);
        assert_eq!(clock.sleepers(), 1);
        clock.advance(Duration::from_millis(250));
        assert_eq!(wakes.load(Ordering::SeqCst), 5);
        assert_eq!(clock.sleepers(), 1);
        stop.store(true, Ordering::SeqCst);
        kick.kick();
        assert!(run_bounded(move || worker.join().is_ok()));
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn immediate_return_stays_woken() {
        let clock = TestClock::new(0);
        let me = thread::current().id();
        let kick = Kick::new();
        lock(&clock.shared.state).mono = Duration::from_secs(1);
        // Deadline already passed.
        lock(&clock.shared.state).woken.insert(me);
        assert_eq!(clock.sleep_until(Duration::from_millis(500), &kick), Wake::Deadline);
        assert!(lock(&clock.shared.state).woken.contains(&me), "left the woken set without parking");
        // A pending kick.
        kick.kick();
        assert_eq!(clock.sleep_until(Duration::from_secs(5), &kick), Wake::Kicked);
        assert!(lock(&clock.shared.state).woken.contains(&me), "left the woken set without parking");
        // thread_done settles it.
        clock.thread_done();
        assert!(lock(&clock.shared.state).woken.is_empty());
    }
}
