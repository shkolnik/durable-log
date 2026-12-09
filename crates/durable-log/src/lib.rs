// The crate documentation is the README, so its example runs as a doc test and the contract has one source.
#![doc = include_str!("../README.md")]

mod clock;
mod env;
mod error;
mod failpoint;
mod format;
mod fsclass;
mod options;
mod position;
mod storage;

mod follow;
mod inspect;
mod journal;
mod open;
mod open_clean;
mod preparer;
mod read;
mod reap;
mod recovery;
mod state;
mod sync;
mod trim;
mod visible;
mod writer;

#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub mod testing;

pub use error::{CorruptDetail, Error, FailCause, Result};
pub use follow::Follower;
pub use fsclass::FsClass;
pub use inspect::{InspectReport, SegmentReport, inspect};
pub use journal::{Class, Info, Journal};
pub use options::{Options, Prefill};
pub use position::{Generation, Position};
pub use read::{Batch, Limits, Record, Start};
pub use trim::TrimReport;

#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub use {
    clock::{Clock, Kick, TestClock, Wake},
    env::{TestEnv, ThreadGuard, ThreadTracker},
    failpoint::{FailAction, FailPoints},
    inspect::inspect_with,
    storage::{Crash, LockGuard, OpenMode, SimOp, SimStorage, Storage, StorageFile, UnlinkLoss},
};
