//! Shared state between the journal handle and its threads (spec 6, 7 and 12): the lifecycle cell, the durable and
//! visible watches, the writer's bookkeeping, the segment catalog and the messages the writer takes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::mpsc::{Receiver, Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use crate::clock::{JournalClock, Kick};
use crate::error::{Error, FailCause, Result};
use crate::format::header::SegmentKind;
use crate::journal::Class;
use crate::position::{Generation, Position};
use crate::preparer::Dedicated;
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
    /// The header's activated-at, in journal time: what `trim_older_than` compares (spec 10). 0 until gate 3: unit
    /// A's writer sets it when it activates a segment, unit B's recovery reads it from each kept segment's header.
    pub activated_at: i64,
}

/// The segments readers can use, oldest first. Replaced, not mutated, on rollover and on a trim.
#[derive(Clone, Debug, Default)]
pub(crate) struct Catalog {
    /// The kept segments only: none at or below `trimmed_through`.
    pub main: Vec<SegMeta>,
    /// The trim floor: main segments with an id at or below it are dropped (spec 10). 0 = nothing was trimmed.
    pub trimmed_through: u64,
}

impl Catalog {
    /// The lowest position that can still be read: the generation and first seq of the lowest kept segment.
    /// `None` while nothing was trimmed.
    pub fn first_kept(&self) -> Option<Position> {
        if self.trimmed_through == 0 {
            return None;
        }
        let first = self.main.first()?;
        Some(Position::new(Generation::new(first.generation), first.first_seq))
    }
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
    /// Monotonic time of the oldest record write that no certifying capture has covered (spec 6.4, R16). Set by
    /// the writer when empty; taken by a capture that leads to a certify.
    pub oldest_uncertified: Option<Duration>,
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
    /// A `Reaped` request that, once clamped, covers nothing new: no frame was written.
    Unchanged,
    /// The writer has served the close request: nothing more is written (spec 12).
    Closed,
}

/// Reap segment ids and what the writer, the preparer and the reaper know about them (spec 9). Held for
/// microseconds, never across I/O.
#[derive(Default, Debug)]
pub(crate) struct ReapBook {
    /// The next id to allocate: every id below it may exist (`next_reap_id` in `Checkpoint`).
    pub next_id: u64,
    /// Ids allocated by the preparer and not yet ready (a standard spare in preparation), or dedicated segments
    /// in preparation or held by a pending append. A `Reaped` frame never covers one.
    pub pending: BTreeSet<u64>,
    /// Activated segments not yet reaped, with their `expires-at`.
    pub activated: BTreeMap<u64, i64>,
    /// The writer's current standard reap segment.
    pub active: Option<u64>,
    /// Segments with an id at or below this are reaped (the highest `Reaped.through` written).
    pub reaped_through: u64,
}

impl ReapBook {
    /// The highest `through` a `Reaped` frame may name at journal time `now` (spec 9): below the lowest id that is
    /// pending, not yet allocated, or activated and not expired. Activated segments are checked here too, not only
    /// by the reaper: a spare the reaper counted as never activated may have been activated since.
    pub fn reap_limit(&self, now: i64) -> u64 {
        let live = self.activated.iter().find(|&(_, &expires_at)| expires_at > now).map(|(&id, _)| id);
        [Some(self.next_id), self.pending.first().copied(), live]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(0)
            .saturating_sub(1)
    }
}

/// A `Checkpoint` request: the prefix the sync thread captured.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct CheckpointReq {
    pub position: Option<Position>,
    pub at: FrameAt,
    /// The final pass at close: the frame carries `CLOSE_MARK` (spec 9).
    pub close: bool,
}

/// Internal frames bypass admission (spec 6.1).
pub(crate) enum InternalReq {
    /// The writer fills the rest of `CheckpointState` (reaped_through, next_reap_id, clock reading).
    Checkpoint(CheckpointReq, SyncSender<InternalReply>),
    /// `through`, which the writer clamps (spec 9).
    Reaped(u64, SyncSender<InternalReply>),
    /// `through`, which the writer clamps below its active segment and the certified segment (spec 10).
    Trimmed(u64, SyncSender<InternalReply>),
}

/// The priority slots: at most one pending request of each kind.
#[derive(Default)]
pub(crate) struct InternalSlots {
    pub checkpoint: Option<InternalReq>,
    pub reaped: Option<InternalReq>,
    pub trimmed: Option<InternalReq>,
}

/// Picks the slot of one request kind.
type SlotOf = fn(&mut InternalSlots) -> &mut Option<InternalReq>;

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
    /// The dedicated segment of a large reap body (spec 9). Dropping the request deletes it.
    pub dedicated: Option<Dedicated>,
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
    /// If the writer is gone, the request is dropped at once, so its reply channel closes and the requester sees it.
    pub fn internal(&self, req: InternalReq) -> bool {
        let slot_of: SlotOf = match req {
            InternalReq::Checkpoint(..) => |s| &mut s.checkpoint,
            InternalReq::Reaped(..) => |s| &mut s.reaped,
            InternalReq::Trimmed(..) => |s| &mut s.trimmed,
        };
        let mut slots = lock(&self.slots);
        let slot = slot_of(&mut slots);
        if slot.is_some() {
            return false;
        }
        *slot = Some(req);
        drop(slots);
        if !self.send(WriterMsg::Wake) {
            *slot_of(&mut lock(&self.slots)) = None;
            return true;
        }
        self.kick.kick();
        true
    }

    /// A check whether a `Reaped` request waits in its slot (tests of the close rule, spec 12). It holds the slots
    /// only, not the channel, so it never keeps the writer's channel open.
    #[cfg(feature = "fault-injection")]
    pub fn reaped_pending_check(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let slots = self.slots.clone();
        move || lock(&slots).reaped.is_some()
    }

    /// The same check for a `Trimmed` request (tests of the close rule with a trim, spec 12).
    #[cfg(feature = "fault-injection")]
    pub fn trimmed_pending_check(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let slots = self.slots.clone();
        move || lock(&slots).trimmed.is_some()
    }

    /// False if the writer is gone.
    pub fn send(&self, msg: WriterMsg) -> bool {
        self.tx.send(msg).is_ok()
    }

    /// Sends `Wake` and kicks `kick`, so the writer looks at the shared state also while it waits for a spare
    /// (a failure, a stop, or the sync thread gone).
    pub fn wake(&self) {
        self.send(WriterMsg::Wake);
        self.kick.kick();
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
    /// Journal time (spec 9): expiry at append, expiry checks in reads, `expires-at` and clock readings.
    pub journal_clock: Arc<JournalClock>,
    /// Shared with the reap preparer, which allocates ids from it.
    pub reap: Arc<Mutex<ReapBook>>,
    /// The preparer reported the disk full for reap spares; reapable appends are refused with `NoSpace`.
    pub reap_full: AtomicBool,
    /// Wakes the reaper from its idle wait: on close and on failure.
    pub reaper_kick: Kick,
    /// A certify reason is pending: a barrier or the size trigger (spec 5.4). Set it, then kick, through
    /// [`Shared::want_certify`]; the sync thread consumes it as it wakes. A pass woken without it (and without a
    /// timer tick) only syncs.
    pub certify_wanted: AtomicBool,
    /// The highest seq of this generation offered to an observer, stored by the writer before it calls the observer.
    /// The observer may hand the position to a barrier before the record is visible; it is issued, not unknown. If
    /// the observer panics, the value stays: the position is burned by a `Withdrawn` frame (R9, spec 6.2 step 3),
    /// and a barrier on it completes when that frame is durable.
    pub offered: AtomicU64,
    /// The preparer reported the disk full for main spares; admission refuses with `NoSpace` (spec 6.3).
    pub main_full: AtomicBool,
    /// Close step 2: the writer drained its queue. Set by the writer, then it kicks `sync_kick`.
    pub drained: AtomicBool,
    /// Close step 3: the sync thread's final pass is done. Set by the sync thread, then it sends `Wake`. Also set
    /// when the sync thread exits for any other reason (failure or panic), so the writer never waits for it.
    pub sync_done: AtomicBool,
    /// Monotonic nanos of the last `Checkpoint` the writer wrote; 0 = none yet (R13).
    pub last_checkpoint_at: AtomicU64,
    /// Set when the writer has served the close request, whether or not it wrote the close mark (spec 12).
    pub close_served: AtomicBool,
    /// Serializes trims (spec 10): held by a trim from before its `Trimmed` frame to the end of its unlinks.
    /// `close` passes it before it releases `LOCK` (spec 12).
    pub trim_gate: Mutex<()>,
    /// The `through` of the last `Trimmed` frame the writer wrote, as it clamped it (spec 10). Set by the writer
    /// before its reply; a trim reads it once it has the reply. Trims are serialized, so it is that trim's value.
    pub trim_written: AtomicU64,
    /// Set by the writer under the lifecycle lock when it commits to the close mark (`commit_to_close_mark`). From
    /// then on a failure of a thread that writes no main segment (a preparer, the reaper) is not a journal failure
    /// (spec 12): it is kept here, and used only if the close mark then cannot be written because of it.
    closing_mark: AtomicBool,
    late_failure: Mutex<Option<Arc<FailCause>>>,
    pub counters: Counters,
}

/// Counters for `Info`.
#[derive(Default, Debug)]
pub(crate) struct Counters {
    pub syncs: AtomicU64,
    pub appends: AtomicU64,
    pub spare_waits: AtomicU64,
    /// Total time the writer waited for a spare (R8).
    pub spare_wait_nanos: AtomicU64,
    pub skipped_checkpoints: AtomicU64,
    /// Sync pass time (R16), from the capture to the end of the pass's last `sync_data`.
    pub sync_nanos_total: AtomicU64,
    pub sync_nanos_max: AtomicU64,
    /// Certifying passes and their exposure: oldest uncertified write to the publish of `durable` (R16).
    pub certifies: AtomicU64,
    pub exposure_nanos_total: AtomicU64,
    pub exposure_nanos_max: AtomicU64,
}

/// Synced offsets per file, for internal waiters (the reaper) that wait for an offset, not a position.
#[derive(Default)]
pub(crate) struct Synced {
    /// `(kind, id, synced offset)`.
    files: Mutex<Vec<(SegmentKind, u64, u64)>>,
    changed: Condvar,
    /// Tests only: threads asleep in `wait_covers`, so a test can wait until a waiter really sleeps.
    #[cfg(any(test, feature = "fault-injection"))]
    pub parked: std::sync::atomic::AtomicUsize,
    /// Tests only: calls to `publish`, counted under the lock.
    #[cfg(any(test, feature = "fault-injection"))]
    pub publishes: std::sync::atomic::AtomicUsize,
    /// Tests only: the `publishes` count the last waiter saw as it went to sleep, under the lock. Equal to
    /// `publishes` once a waiter sleeps after the last publish, so only a later `wake` can wake it.
    #[cfg(any(test, feature = "fault-injection"))]
    pub parked_after: std::sync::atomic::AtomicUsize,
}

impl Synced {
    /// Records new synced offsets and wakes waiters.
    /// Offsets only grow. Entries are kept for the whole open (one small entry per segment written), so a waiter for
    /// a file the book already dropped still sees it covered.
    pub fn publish(&self, files: &[(SegmentKind, u64, u64)]) {
        let mut known = lock(&self.files);
        for &(kind, id, offset) in files {
            match known.iter_mut().find(|(k, i, _)| *k == kind && *i == id) {
                Some(entry) => entry.2 = entry.2.max(offset),
                None => known.push((kind, id, offset)),
            }
        }
        #[cfg(any(test, feature = "fault-injection"))]
        self.publishes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        drop(known);
        self.changed.notify_all();
    }

    /// Wakes waiters so they look at the shared state again (the sync thread is gone).
    pub fn wake(&self) {
        drop(lock(&self.files));
        self.changed.notify_all();
    }

    /// Blocks until `at` of `kind` is synced. `Err(Failed)` once the journal fails; `Err(Closed)` once it is closed
    /// or the sync thread is gone (after its final pass nothing syncs the frame).
    pub fn wait_covers(&self, kind: SegmentKind, at: &FrameAt, shared: &Shared) -> Result<()> {
        let mut known = lock(&self.files);
        loop {
            // `Shared::fail` sets `durable.failed` before it takes this lock to notify, so no wakeup is lost.
            if let Some(cause) = shared.durable.borrow().failed.clone() {
                return Err(Error::Failed(cause));
            }
            if known.iter().any(|&(k, i, o)| k == kind && i == at.segment_id && o >= at.end_offset) {
                return Ok(());
            }
            if matches!(*lock(&shared.lifecycle), Lifecycle::Closed)
                || shared.sync_done.load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Error::Closed);
            }
            // Counted under the lock: once a test sees the count, `wake` cannot notify before this thread sleeps.
            #[cfg(any(test, feature = "fault-injection"))]
            {
                self.parked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let seen = self.publishes.load(std::sync::atomic::Ordering::SeqCst);
                self.parked_after.store(seen, std::sync::atomic::Ordering::SeqCst);
            }
            known = self.changed.wait(known).unwrap_or_else(|e| e.into_inner());
            #[cfg(any(test, feature = "fault-injection"))]
            self.parked.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

impl Shared {
    /// Shared state for a journal about to start (`Open`, nothing visible or durable); the caller fills the book,
    /// catalog and visible state.
    pub fn new(journal_clock: Arc<JournalClock>, reap: ReapBook) -> Arc<Shared> {
        Arc::new(Shared {
            lifecycle: Mutex::new(Lifecycle::Open),
            durable: tokio::sync::watch::channel(DurableState::default()).0,
            visible: tokio::sync::watch::channel(Visible { last: None, segment_id: 0, end_offset: 0 }).0,
            catalog: Mutex::new(Arc::new(Catalog::default())),
            book: Mutex::new(Book {
                files: Vec::new(),
                visible_pos: None,
                visible_at: FrameAt::default(),
                unsynced_bytes: 0,
                oldest_uncertified: None,
            }),
            sync_kick: Kick::new(),
            synced: Synced::default(),
            checkpoint_wanted: AtomicBool::new(false),
            journal_clock,
            reap: Arc::new(Mutex::new(reap)),
            reap_full: AtomicBool::new(false),
            reaper_kick: Kick::new(),
            certify_wanted: AtomicBool::new(false),
            offered: AtomicU64::new(0),
            main_full: AtomicBool::new(false),
            drained: AtomicBool::new(false),
            sync_done: AtomicBool::new(false),
            last_checkpoint_at: AtomicU64::new(0),
            close_served: AtomicBool::new(false),
            trim_gate: Mutex::new(()),
            trim_written: AtomicU64::new(0),
            closing_mark: AtomicBool::new(false),
            late_failure: Mutex::new(None),
            counters: Counters::default(),
        })
    }

    /// First call wins: sets `Lifecycle::Failed` and `durable.failed`. Never cleared. Wakes internal waiters and the
    /// sync thread, which exits.
    pub fn fail(&self, cause: FailCause) {
        self.fail_with(Arc::new(cause), Who::Journal);
    }

    /// `fail` for a thread that writes no main segment (a preparer, the reaper). After the writer committed to the
    /// close mark, the failure is kept for the writer and the journal does not fail: every record is certified by
    /// then, and the next open removes the temporary files (spec 12).
    pub fn fail_helper(&self, cause: FailCause) {
        self.fail_with(Arc::new(cause), Who::Helper);
    }

    /// `fail` for a step of a trim (spec 10). After the writer committed to the close mark, or once the journal is
    /// `Closed` (a trim finishing its unlinks while `close` waits at the trim gate), the journal does not fail:
    /// every record is certified, and the next open finishes the trim (spec 12, gate 3 decision). Returns the cause,
    /// which the trim returns as its own error either way.
    pub fn fail_trim(&self, cause: FailCause) -> Arc<FailCause> {
        let cause = Arc::new(cause);
        self.fail_with(cause.clone(), Who::Trim);
        cause
    }

    fn fail_with(&self, cause: Arc<FailCause>, who: Who) {
        {
            let mut lifecycle = lock(&self.lifecycle);
            if matches!(*lifecycle, Lifecycle::Failed(_)) {
                return;
            }
            // Read under the lifecycle lock, as `commit_to_close_mark` sets it: either the writer saw this failure
            // and writes no mark, or this sees the flag.
            let committed = self.closing_mark.load(std::sync::atomic::Ordering::SeqCst);
            match who {
                Who::Helper if committed => {
                    lock(&self.late_failure).get_or_insert(cause);
                    return;
                }
                Who::Trim if committed || matches!(*lifecycle, Lifecycle::Closed) => return,
                _ => {}
            }
            *lifecycle = Lifecycle::Failed(cause.clone());
        }
        self.durable.send_modify(|d| {
            if d.failed.is_none() {
                d.failed = Some(cause);
            }
        });
        self.wake_waiters();
        self.sync_kick.kick();
        self.reaper_kick.kick();
    }

    /// The writer commits to the close mark: false if the journal already failed (it then writes no mark). From
    /// here on `fail_helper` does not fail the journal.
    pub fn commit_to_close_mark(&self) -> bool {
        let lifecycle = lock(&self.lifecycle);
        if matches!(*lifecycle, Lifecycle::Failed(_)) {
            return false;
        }
        self.closing_mark.store(true, std::sync::atomic::Ordering::SeqCst);
        true
    }

    /// The writer could not write the close mark because a preparer stopped: fails the journal with the failure
    /// that preparer reported after `commit_to_close_mark`, else with `cause`.
    pub fn fail_after_commit(&self, cause: FailCause) {
        let late = lock(&self.late_failure).take();
        self.fail_with(late.unwrap_or_else(|| Arc::new(cause)), Who::Journal);
    }

    /// Wakes barrier and internal waiters so they re-read the lifecycle (after `Closed` or `Failed` is set).
    pub fn wake_waiters(&self) {
        self.durable.send_modify(|_| {});
        self.visible.send_modify(|_| {});
        drop(lock(&self.synced.files));
        self.synced.changed.notify_all();
    }

    /// Wakes the sync thread for a pass that certifies (capture, sync, `Checkpoint`, publish). The flag is set before
    /// the kick, so a pass that consumes it captures everything visible when this was called.
    pub fn want_certify(&self) {
        self.certify_wanted.store(true, std::sync::atomic::Ordering::SeqCst);
        self.sync_kick.kick();
    }

    /// `Ok` while `Open`; else `Closed` or `Failed`.
    pub fn check_open(&self) -> Result<()> {
        match &*lock(&self.lifecycle) {
            Lifecycle::Open => Ok(()),
            Lifecycle::Closing | Lifecycle::Closed => Err(Error::Closed),
            Lifecycle::Failed(cause) => Err(Error::Failed(cause.clone())),
        }
    }

    /// `Ok` while `Open` or `Closing` (the threads still run); else `Closed` or `Failed`.
    pub fn check_open_or_closing(&self) -> Result<()> {
        match &*lock(&self.lifecycle) {
            Lifecycle::Open | Lifecycle::Closing => Ok(()),
            Lifecycle::Closed => Err(Error::Closed),
            Lifecycle::Failed(cause) => Err(Error::Failed(cause.clone())),
        }
    }

    /// The sticky failure, if any.
    pub(crate) fn failed(&self) -> Option<Arc<FailCause>> {
        match &*lock(&self.lifecycle) {
            Lifecycle::Failed(cause) => Some(cause.clone()),
            _ => None,
        }
    }
}

/// Who reports a failure to `Shared::fail_with`.
#[derive(Clone, Copy)]
enum Who {
    /// The writer, the sync thread, or anything else that fails the journal at once.
    Journal,
    /// A thread that writes no main segment (a preparer, the reaper).
    Helper,
    /// A step of a trim.
    Trim,
}

/// Locks, ignoring poison: a panicking thread already fails the journal through its guard.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The sync thread's settings.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SyncOpts {
    pub interval: Duration,
}
