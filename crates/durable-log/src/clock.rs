//! Clocks (spec 9): an injectable wall and monotonic clock, kicks, and the journal clock.

use std::sync::Arc;
use std::time::Duration;

pub trait Clock: Send + Sync + 'static {
    /// Unix epoch nanoseconds.
    fn wall_nanos(&self) -> i64;
    /// Monotonic, arbitrary origin.
    fn now(&self) -> Duration;
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake;
    /// Called by a journal thread as it exits.
    fn thread_done(&self) {}
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Wake {
    Deadline,
    Kicked,
}

/// A wake-up signal. A kick before `sleep_until` is not lost.
pub struct Kick {
    _state: (),
}

impl Kick {
    pub fn new() -> Kick {
        todo!("G1 unit D")
    }
    pub fn kick(&self) {
        todo!("G1 unit D")
    }
}

impl Default for Kick {
    fn default() -> Self {
        Kick::new()
    }
}

pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn wall_nanos(&self) -> i64 {
        todo!("G1 unit D")
    }
    fn now(&self) -> Duration {
        todo!("G1 unit D")
    }
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake {
        let _ = (deadline, kick);
        todo!("G1 unit D")
    }
}

/// A clock tests move by hand. Feature `fault-injection` only.
#[cfg(feature = "fault-injection")]
pub struct TestClock {
    _state: (),
}

#[cfg(feature = "fault-injection")]
impl TestClock {
    pub fn new(wall_nanos: i64) -> Arc<TestClock> {
        let _ = wall_nanos;
        todo!("G1 unit D")
    }
    /// Wakes sleepers whose deadline passed and returns only when each woken thread has called `sleep_until` again
    /// or `thread_done`.
    pub fn advance(&self, d: Duration) {
        let _ = d;
        todo!("G1 unit D")
    }
    pub fn set_wall(&self, wall_nanos: i64) {
        let _ = wall_nanos;
        todo!("G1 unit D")
    }
    pub fn sleepers(&self) -> usize {
        todo!("G1 unit D")
    }
}

#[cfg(feature = "fault-injection")]
impl Clock for TestClock {
    fn wall_nanos(&self) -> i64 {
        todo!("G1 unit D")
    }
    fn now(&self) -> Duration {
        todo!("G1 unit D")
    }
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake {
        let _ = (deadline, kick);
        todo!("G1 unit D")
    }
    fn thread_done(&self) {
        todo!("G1 unit D")
    }
}

/// Journal time: `max(system clock, last reading + monotonic time since that reading)`. Never goes back, never
/// freezes.
pub(crate) struct JournalClock {
    clock: Arc<dyn Clock>,
    base_wall: i64,
    base_mono: Duration,
}

impl JournalClock {
    pub(crate) fn new(clock: Arc<dyn Clock>, last_reading: i64) -> JournalClock {
        let _ = (clock, last_reading);
        todo!("G1 unit D")
    }
    pub(crate) fn now_wall(&self) -> i64 {
        todo!("G1 unit D")
    }
    /// The system clock is behind journal time.
    pub(crate) fn behind(&self) -> bool {
        todo!("G1 unit D")
    }
}
