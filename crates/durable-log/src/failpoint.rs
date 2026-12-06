//! Named failure points. With feature `fault-injection` off, [`hit`] does nothing and compiles away.

use std::io;
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FailAction {
    Error(io::ErrorKind),
    Panic,
    Abort,
    /// Park the thread until `release`.
    Hold,
}

pub struct FailPoints {
    _state: (),
}

impl FailPoints {
    pub fn new() -> Arc<FailPoints> {
        todo!("G1 unit D")
    }
    /// Fires on hit `after_hits + 1`.
    pub fn set(&self, name: &'static str, action: FailAction, after_hits: u64) {
        let _ = (name, action, after_hits);
        todo!("G1 unit D")
    }
    /// Blocks until a thread is parked at a `Hold` point of this name.
    pub fn wait_until_held(&self, name: &str) {
        let _ = name;
        todo!("G1 unit D")
    }
    /// Lets the parked thread continue; the point is disarmed.
    pub fn release(&self, name: &str) {
        let _ = name;
        todo!("G1 unit D")
    }
    /// Parses `site:error|panic|abort|hold:N,...`.
    pub fn from_env(var: &str) -> Arc<FailPoints> {
        let _ = var;
        todo!("G1 unit D")
    }
    pub fn hits(&self, name: &str) -> u64 {
        let _ = name;
        todo!("G1 unit D")
    }
}

/// `Ok(())` unless an armed point fires. Feature off: always `Ok(())`, nothing counted.
pub(crate) fn hit(fp: &FailPoints, name: &'static str) -> io::Result<()> {
    let _ = (fp, name);
    todo!("G1 unit D")
}
