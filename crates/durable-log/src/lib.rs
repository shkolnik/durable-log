//! An embedded, single-process append-only journal.
//!
//! Records are visible to readers as soon as they reach OS buffers. A background thread syncs them and publishes a
//! "durable up to" position; a per-record barrier waits for it. Reapable records are deleted on a timer. Crash
//! recovery returns a consistent prefix and fails loud on corruption below what was certified durable.
//!
//! The full contract is written in gate 6. The design is `docs/superpowers/specs/2026-12-05-durable-log-design.md`.

// Removed in G6: most crate-internal items have no non-test caller until later gates wire them together.
#![allow(dead_code)]

mod clock;
mod env;
mod error;
mod failpoint;
mod format;
mod options;
mod position;
mod storage;

mod follow;
mod inspect;
mod journal;
mod open;
mod preparer;
mod read;
mod reap;
mod recovery;
mod state;
mod sync;
mod writer;

#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub mod testing;

pub use error::{CorruptDetail, Error, FailCause, Result};
pub use follow::Follower;
pub use inspect::{InspectReport, SegmentReport, inspect};
pub use journal::{Class, Info, Journal};
pub use options::Options;
pub use position::{Generation, Position};
pub use read::{Batch, Limits, Record, Start};

#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub use {
    clock::{Clock, Kick, TestClock, Wake},
    env::{TestEnv, ThreadGuard, ThreadTracker},
    failpoint::{FailAction, FailPoints},
    inspect::inspect_with,
    storage::{Crash, LockGuard, OpenMode, SimOp, SimStorage, Storage, StorageFile},
};
