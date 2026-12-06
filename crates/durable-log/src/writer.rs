//! The writer thread (spec 6.2 and 6.3): admission order, seq assignment, observers, one positional write per file,
//! visible publish, replies, rollover and the internal slots.

use std::path::PathBuf;
use std::sync::Arc;

use crate::clock::JournalClock;
use crate::env::Env;
use crate::format::frame::CheckpointState;
use crate::preparer::{Preparer, Spare};
use crate::state::{Shared, WriterInbox};

/// What the writer starts with. Open builds it after writing `GenerationStart` into the active segment.
pub(crate) struct WriterSetup {
    /// The receiving half of the journal's `WriterHandle`.
    pub inbox: WriterInbox,
    /// The main preparer; the writer takes spares from it on rollover.
    pub main_preparer: Arc<Preparer>,
    /// The admission semaphore; the writer releases each request's `permit_bytes` after its write.
    pub admission: Arc<tokio::sync::Semaphore>,
    /// Clock readings for `Checkpoint` frames and activation headers.
    pub journal_clock: Arc<JournalClock>,
    /// The main directory, for error paths.
    pub main_dir: PathBuf,
    pub salt: u64,
    pub generation: u64,
    /// The seq the next accepted record gets.
    pub next_seq: u64,
    /// The activated segment the writer appends to.
    pub active: Spare,
    /// The byte offset just past the last frame in `active`.
    pub end_offset: u64,
    /// The latest certified state, written into the opening `Checkpoint` of each new segment.
    pub certified: CheckpointState,
    pub max_batch_bytes: usize,
    pub sync_trigger_bytes: u64,
}

/// The writer thread's body. The caller's spawn wrapper holds the `ThreadGuard` (which calls `thread_done`), runs
/// this under `catch_unwind` and signals exit. The writer waits only for work (its channel) or for a spare
/// (`Preparer::wait_ready` with the inbox kick), never on the clock, so it follows the idle-wait rule.
pub(crate) fn run_writer(shared: Arc<Shared>, env: Env, setup: WriterSetup) {
    let _ = (shared, env, setup);
    todo!()
}
