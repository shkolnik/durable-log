//! Shared state between the journal handle and its threads (spec 6, 7 and 12): the lifecycle cell, the durable and
//! visible watches, the writer's bookkeeping, the segment catalog and the messages the writer takes.

use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::mpsc::{Receiver, Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::clock::Kick;
use crate::error::{FailCause, Result};
use crate::format::header::SegmentKind;
use crate::journal::Class;
use crate::position::Position;
use crate::preparer::Spare;
use crate::storage::StorageFile;

/// The journal's one state cell (spec 7). `Failed` never clears.
#[derive(Clone, Debug)]
pub(crate) enum Lifecycle {
    Open,
    Closing,
    Closed,
    Failed(Arc<FailCause>),
}

/// What the `durable` watch carries: the certified position, and the sticky failure if any.
#[derive(Clone, Debug, Default)]
pub(crate) struct DurableState {
    pub durable: Option<Position>,
    pub failed: Option<Arc<FailCause>>,
}

/// What the `visible` watch carries: the last visible position and where its frame ends in the main log.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Visible {
    pub last: Option<Position>,
    pub segment_id: u64,
    pub end_offset: u64,
}

/// One main segment as readers see it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct SegMeta {
    pub id: u64,
    pub generation: u64,
    pub first_seq: u64,
    pub size: u64,
}

/// The segments readers can use, oldest first. Replaced, not mutated, on rollover.
#[derive(Clone, Debug, Default)]
pub(crate) struct Catalog {
    pub main: Vec<SegMeta>,
}

/// One file the writer has written to and the sync thread has not yet fully synced.
pub(crate) struct DirtyFile {
    pub kind: SegmentKind,
    pub id: u64,
    pub file: Arc<dyn StorageFile>,
    /// Bytes written so far (writer).
    pub written: u64,
    /// Bytes synced so far (sync thread).
    pub synced: u64,
    /// False once the writer rolled past it; dropped when fully synced.
    pub active: bool,
}

/// The writer's bookkeeping, shared with the sync thread. Held for microseconds, never across I/O.
pub(crate) struct Book {
    pub files: Vec<DirtyFile>,
    pub visible_pos: Option<Position>,
    pub visible_at: FrameAt,
    pub unsynced_bytes: u64,
}

/// Where a frame ends: segment id and the byte offset just past it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Default)]
pub(crate) struct FrameAt {
    pub segment_id: u64,
    pub end_offset: u64,
}

/// The writer's answer to an internal request.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum InternalReply {
    Written(FrameAt),
    /// No room left in the active segment, even in the reserved tail (spec 5.4).
    NoRoom,
}

/// A `Checkpoint` request: the prefix the sync thread captured.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct CheckpointReq {
    pub position: Option<Position>,
    pub at: FrameAt,
}

/// Internal frames bypass admission (spec 6.1).
pub(crate) enum InternalReq {
    /// The writer fills the rest of `CheckpointState` (reaped_through, next_reap_id, clock reading).
    Checkpoint(CheckpointReq, SyncSender<InternalReply>),
    /// `through`, which the writer clamps (spec 9).
    Reaped(u64, SyncSender<InternalReply>),
}

/// The priority slots: at most one pending request of each kind.
#[derive(Default)]
pub(crate) struct InternalSlots {
    pub checkpoint: Option<InternalReq>,
    pub reaped: Option<InternalReq>,
}

/// What the writer's channel carries.
pub(crate) enum WriterMsg {
    Append(Request),
    /// Look at the internal slots and the shutdown flags.
    Wake,
    Stop,
}

/// One accepted append.
pub(crate) struct Request {
    pub bytes: Vec<u8>,
    pub class: Class,
    pub observer: Option<Box<dyn FnOnce(Position) + Send>>,
    pub reply: tokio::sync::oneshot::Sender<Result<Position>>,
    /// Admission permits the writer releases after the write.
    pub permit_bytes: u32,
    /// G5: the dedicated segment of a large reap body.
    pub dedicated: Option<Spare>,
}

/// The sending side of the writer: its channel, its internal slots and the kick it waits on for a spare.
#[derive(Clone)]
pub(crate) struct WriterHandle {
    tx: Sender<WriterMsg>,
    slots: Arc<Mutex<InternalSlots>>,
    /// The kick the writer passes to `Preparer::wait_ready`.
    kick: Arc<Kick>,
}

/// The writer's receiving side, the other half of [`WriterHandle::new`].
pub(crate) struct WriterInbox {
    pub rx: Receiver<WriterMsg>,
    pub slots: Arc<Mutex<InternalSlots>>,
    pub kick: Arc<Kick>,
}

impl WriterHandle {
    /// A connected handle and inbox.
    pub fn new() -> (WriterHandle, WriterInbox) {
        let (tx, rx) = std::sync::mpsc::channel();
        let slots = Arc::new(Mutex::new(InternalSlots::default()));
        let kick = Arc::new(Kick::new());
        let handle = WriterHandle { tx, slots: slots.clone(), kick: kick.clone() };
        (handle, WriterInbox { rx, slots, kick })
    }

    /// False if a request of that kind is already pending. Fills the slot, sends `Wake` and kicks `kick`.
    pub fn internal(&self, req: InternalReq) -> bool {
        let _ = req;
        todo!()
    }

    /// False if the writer is gone.
    pub fn send(&self, msg: WriterMsg) -> bool {
        let _ = msg;
        todo!()
    }
}

/// State every journal thread and handle shares.
pub(crate) struct Shared {
    pub lifecycle: Mutex<Lifecycle>,
    pub durable: tokio::sync::watch::Sender<DurableState>,
    pub visible: tokio::sync::watch::Sender<Visible>,
    /// Replaced (not mutated) by the writer on rollover.
    pub catalog: Mutex<Arc<Catalog>>,
    /// Held for microseconds, never across I/O.
    pub book: Mutex<Book>,
    pub sync_kick: Kick,
    /// Std Mutex + Condvar: internal waiters are std threads.
    pub synced: Synced,
    /// Set by the reaper: write a `Checkpoint` even if `durable` is unchanged.
    pub checkpoint_wanted: AtomicBool,
    /// The preparer reported the disk full for main spares; admission refuses with `NoSpace` (spec 6.3).
    pub main_full: AtomicBool,
    /// Close step 2: the writer drained its queue. Set by the writer, then it kicks `sync_kick`.
    pub drained: AtomicBool,
    /// Close step 3: the sync thread's final pass is done. Set by the sync thread, then it sends `Wake`.
    pub sync_done: AtomicBool,
    pub counters: Counters,
}

/// Counters for `Info`.
#[derive(Default, Debug)]
pub(crate) struct Counters {
    pub syncs: AtomicU64,
    pub appends: AtomicU64,
    pub spare_waits: AtomicU64,
    pub skipped_checkpoints: AtomicU64,
}

/// Synced offsets per file, for internal waiters (the reaper) that wait for an offset, not a position.
#[derive(Default)]
pub(crate) struct Synced {
    /// `(kind, id, synced offset)`.
    files: Mutex<Vec<(SegmentKind, u64, u64)>>,
    changed: Condvar,
}

impl Synced {
    /// Records new synced offsets and wakes waiters.
    pub fn publish(&self, files: &[(SegmentKind, u64, u64)]) {
        let _ = files;
        todo!()
    }

    /// Blocks until `at` of `kind` is synced. `Err(Failed)` once the journal fails.
    pub fn wait_covers(&self, kind: SegmentKind, at: &FrameAt, shared: &Shared) -> Result<()> {
        let _ = (kind, at, shared);
        todo!()
    }
}

impl Shared {
    /// First call wins: sets `Lifecycle::Failed` and `durable.failed`. Never cleared.
    pub fn fail(&self, cause: FailCause) {
        let _ = cause;
        todo!()
    }

    /// `Ok` while `Open`; else `Closed` or `Failed`.
    pub fn check_open(&self) -> Result<()> {
        todo!()
    }
}

/// The sync thread's settings.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SyncOpts {
    pub interval: Duration,
    pub trigger_bytes: u64,
}
