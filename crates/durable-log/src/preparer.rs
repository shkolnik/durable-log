//! The spare segment preparer (spec 6.3): keeps `spares` pre-filled, synced, renamed segments ready per kind.
//!
//! One thread per preparer. For each spare it creates `<id>.seg.tmp`, writes the spare header and zeros up to the
//! segment size in 1 MiB chunks with a `sync_data` every 8 MiB, syncs, renames to `<id>.seg` and syncs the
//! directory. Only then is the spare queued.
//!
//! Waits:
//! - The thread's idle waits (queue full, ENOSPC backoff) are `Clock::sleep_until` on its own `work` kick, so they
//!   follow the idle-wait rule. `take`, `try_take` and `stop` kick it.
//! - `take` blocks on the condvar `changed`: a wait for work.
//! - `wait_ready` must also return when the caller's `Kick` fires, and a `Kick` can only be waited on through
//!   `Clock::sleep_until`. So the caller sleeps on its kick (far deadline) and registers it with the preparer,
//!   which kicks it when a spare is ready, the disk is full or the preparer stops. No helper thread, no polling.

use std::collections::VecDeque;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::clock::{Clock, Kick, Wake};
use crate::env::Env;
use crate::error::FailCause;
use crate::failpoint::{FailPoints, hit};
use crate::format::header::{HEADER_LEN, HEADER_VERSION, SegmentHeader, SegmentKind};
use crate::format::names::{segment_name, temp_name};
use crate::journal::Journal;
use crate::options::Prefill;
use crate::state::ReapBook;
use crate::storage::{OpenMode, Storage, StorageFile};

/// A ready segment: header written, zero-filled to `size`, synced, renamed and its directory synced.
pub(crate) struct Spare {
    pub id: u64,
    pub file: Arc<dyn StorageFile>,
    pub size: u64,
}

/// Where a preparer gets segment ids.
pub(crate) enum Ids {
    /// Main segments: consecutive ids from this one.
    Local(u64),
    /// Reap segments: allocated from the journal's reap book, where each stays pending until it is ready (or, for
    /// a dedicated segment, until the writer activates or drops it).
    Reap(Arc<Mutex<ReapBook>>),
}

/// The dedicated segment of one large reap body (spec 9), held by its append until the writer activates it.
/// Dropping it unactivated (a cancelled or refused append) deletes the file.
pub(crate) struct Dedicated {
    spare: Option<Spare>,
    shared: Arc<PrepShared>,
}

impl Dedicated {
    /// The segment, for the writer to activate. Its id stays pending until the writer records the activation.
    pub fn take(mut self) -> Spare {
        self.spare.take().expect("a dedicated segment is taken once")
    }
}

impl Drop for Dedicated {
    fn drop(&mut self) {
        if let Some(spare) = self.spare.take() {
            // Pending first: the reaper may then cover the id and unlink the file itself; either removal is fine.
            self.shared.release(spare.id);
            let path = self.shared.dir.join(segment_name(spare.id));
            drop(spare);
            // Best effort: a file left behind was never activated, so it holds no body and the reaper removes it.
            let _ = self.shared.storage.remove_file(&path);
        }
    }
}

type DedicatedReply = tokio::sync::oneshot::Sender<Result<Dedicated, SpareError>>;

/// One try at making a segment.
enum Attempt {
    Made(Spare),
    Full,
    Exit,
}

/// Why `take` returned no spare.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SpareError {
    DiskFull,
    Stopped,
}

/// The outcome of `wait_ready`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ReadyWait {
    Ready,
    Kicked,
    DiskFull,
    Stopped,
}

/// The preparer thread and its queue of spares.
pub(crate) struct Preparer {
    shared: Arc<PrepShared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// What the caller and the thread share.
struct PrepShared {
    state: Mutex<PrepState>,
    /// Signals a queued spare, the disk-full flag or a stop.
    changed: Condvar,
    /// Wakes the thread from its idle waits.
    work: Kick,
    clock: Arc<dyn Clock>,
    storage: Arc<dyn Storage>,
    dir: PathBuf,
    /// Reap preparers only: the id source.
    reap: Option<Arc<Mutex<ReapBook>>>,
    /// Spares the thread keeps ready.
    spares: usize,
}

/// Guarded by `PrepShared::state`.
struct PrepState {
    ready: VecDeque<Spare>,
    disk_full: bool,
    /// Set by `stop`, and by the thread as it exits for any reason.
    stopped: bool,
    /// The kick of the thread in `wait_ready` (the writer; one at a time), kicked on every change of outcome.
    waiter: Option<Arc<Kick>>,
    /// Dedicated segments asked for: size and where to send it. Dropped on stop.
    requests: VecDeque<(u64, DedicatedReply)>,
}

/// Write size of the fill.
const CHUNK: u64 = 1 << 20;
/// A `sync_data` after this many bytes of fill, so the fill never builds a large dirty backlog.
const SYNC_EVERY: u64 = 8 << 20;
/// ENOSPC backoff: first wait, and the cap it doubles to.
const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// Deadline of a wait that only a kick should end. A wait that reaches it just waits again.
const FAR: Duration = Duration::from_secs(3600);

/// Locks, ignoring poison: the state stays valid if a holder panics.
fn lock(m: &Mutex<PrepState>) -> MutexGuard<'_, PrepState> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn lock_book(m: &Mutex<ReapBook>) -> MutexGuard<'_, ReapBook> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl PrepShared {
    /// The outcome a waiter should see now, if any. A ready spare wins over the flags.
    fn outcome(state: &PrepState) -> Option<ReadyWait> {
        if !state.ready.is_empty() {
            Some(ReadyWait::Ready)
        } else if state.stopped {
            Some(ReadyWait::Stopped)
        } else if state.disk_full {
            Some(ReadyWait::DiskFull)
        } else {
            None
        }
    }

    fn pop(&self, state: &mut PrepState) -> Option<Spare> {
        let spare = state.ready.pop_front()?;
        // Room for another spare.
        self.work.kick();
        Some(spare)
    }

    /// Wakes `take` and the `wait_ready` waiter after a change made under `state`. The waiter is read under the same
    /// lock as the change, so a waiter either saw the new outcome or is registered and gets the kick.
    fn signal(&self, state: MutexGuard<'_, PrepState>) {
        let waiter = state.waiter.clone();
        drop(state);
        self.changed.notify_all();
        if let Some(kick) = waiter {
            kick.kick();
        }
    }

    fn mark_stopped(&self) {
        let mut state = lock(&self.state);
        state.stopped = true;
        // Their appends see the sender gone: `Closed` or `Failed`.
        state.requests.clear();
        self.signal(state);
        self.work.kick();
    }

    /// A new reap id, pending until released.
    fn allocate(&self) -> u64 {
        let mut book = lock_book(self.reap.as_ref().expect("only reap preparers allocate from the reap book"));
        let id = book.next_id;
        book.next_id += 1;
        book.pending.insert(id);
        id
    }

    /// The id is no longer pending.
    fn release(&self, id: u64) {
        if let Some(book) = &self.reap {
            lock_book(book).pending.remove(&id);
        }
    }

    fn stopped(&self) -> bool {
        lock(&self.state).stopped
    }
}

/// Why making a spare stopped.
enum PrepError {
    /// A failed step: what, the path and the error.
    Io(&'static str, PathBuf, io::Error),
    /// `stop` was called during the fill.
    Stopped,
}

fn io_err(what: &'static str, path: &Path) -> impl FnOnce(io::Error) -> PrepError {
    let path = path.to_path_buf();
    move |e| PrepError::Io(what, path, e)
}

fn is_full(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded)
}

/// The thread's fixed inputs.
struct Job {
    shared: Arc<PrepShared>,
    failpoints: Arc<FailPoints>,
    kind: SegmentKind,
    salt: u64,
    size: u64,
    spares: usize,
    on_failure: Arc<dyn Fn(FailCause) + Send + Sync>,
}

impl Job {
    /// The thread body. Returns on stop or on a failure it has reported. Dedicated requests come before spares.
    fn run(&self, mut next_local: u64) {
        let clock = &self.shared.clock;
        let mut backoff = BACKOFF_START;
        // A reap id is allocated once and kept across ENOSPC retries.
        let mut held = None;
        loop {
            let request = {
                let mut state = lock(&self.shared.state);
                if state.stopped {
                    return;
                }
                match state.requests.pop_front() {
                    Some(request) => Some(request),
                    None if state.ready.len() >= self.spares => {
                        drop(state);
                        clock.sleep_until(clock.now() + FAR, &self.shared.work);
                        continue;
                    }
                    None => None,
                }
            };
            if let Some((size, reply)) = request {
                if !self.serve(size, reply) {
                    return;
                }
                continue;
            }
            let id = match self.shared.reap {
                None => next_local,
                Some(_) => *held.get_or_insert_with(|| self.shared.allocate()),
            };
            match self.attempt(id, self.size) {
                Attempt::Made(spare) => {
                    let mut state = lock(&self.shared.state);
                    state.ready.push_back(spare);
                    state.disk_full = false;
                    self.shared.signal(state);
                    // Queued before it stops being pending, so the writer's clamp always sees it one way or the other.
                    self.shared.release(id);
                    held = None;
                    next_local += 1;
                    backoff = BACKOFF_START;
                }
                Attempt::Full => {
                    let mut state = lock(&self.shared.state);
                    state.disk_full = true;
                    self.shared.signal(state);
                    if !self.back_off(backoff) {
                        return;
                    }
                    backoff = (backoff * 2).min(BACKOFF_MAX);
                }
                Attempt::Exit => return,
            }
        }
    }

    /// One try at a segment of `size` bytes: made; disk full (cleaned up, so the id can be retried); or the thread
    /// must exit (stopped, or a failure it reported).
    fn attempt(&self, id: u64, size: u64) -> Attempt {
        let mut created = false;
        let mut renamed = false;
        match self.make(id, size, &mut created, &mut renamed) {
            Ok(spare) => Attempt::Made(spare),
            Err(PrepError::Stopped) => {
                // Best effort: the thread is going away and recovery removes stray temp files.
                let _ = self.shared.storage.remove_file(&self.shared.dir.join(temp_name(id)));
                Attempt::Exit
            }
            Err(PrepError::Io(_, _, e)) if is_full(&e) => match self.clean_up(id, created, renamed) {
                Ok(()) => Attempt::Full,
                Err(cause) => {
                    (self.on_failure)(cause);
                    Attempt::Exit
                }
            },
            Err(PrepError::Io(what, path, e)) => {
                (self.on_failure)(FailCause { what: format!("preparer: {what}"), path: Some(path), source: Some(e) });
                Attempt::Exit
            }
        }
    }

    /// Waits out an ENOSPC backoff; a dedicated request ends it early. False on stop.
    fn back_off(&self, wait: Duration) -> bool {
        let clock = &self.shared.clock;
        let deadline = clock.now() + wait;
        loop {
            {
                let state = lock(&self.shared.state);
                if state.stopped {
                    return false;
                }
                if !state.requests.is_empty() {
                    return true;
                }
            }
            if clock.sleep_until(deadline, &self.shared.work) == Wake::Deadline {
                return true;
            }
        }
    }

    /// Makes a dedicated segment of `size` bytes for one large reap body and hands it to the waiting append (spec
    /// 6.1). False when the thread must exit; the request is then dropped, so the append sees `Closed` or `Failed`.
    fn serve(&self, size: u64, reply: DedicatedReply) -> bool {
        let id = self.shared.allocate();
        match self.attempt(id, size) {
            Attempt::Made(spare) => {
                // The disk has room again: a writer waiting for a spare waits for the retry, not `DiskFull`.
                let mut state = lock(&self.shared.state);
                state.disk_full = false;
                self.shared.signal(state);
                // If the append was cancelled, the send hands the segment back and dropping it deletes it.
                let _ = reply.send(Ok(Dedicated { spare: Some(spare), shared: self.shared.clone() }));
                true
            }
            Attempt::Full => {
                self.shared.release(id);
                let _ = reply.send(Err(SpareError::DiskFull));
                true
            }
            Attempt::Exit => {
                self.shared.release(id);
                false
            }
        }
    }

    /// Removes the half-made spare after ENOSPC, so the retry can use the same id.
    fn clean_up(&self, id: u64, created: bool, renamed: bool) -> Result<(), FailCause> {
        let path = match (created, renamed) {
            (_, true) => self.shared.dir.join(segment_name(id)),
            (true, false) => self.shared.dir.join(temp_name(id)),
            (false, false) => return Ok(()),
        };
        match self.shared.storage.remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => {
                Err(FailCause { what: "preparer: remove after disk full".into(), path: Some(path), source: Some(e) })
            }
        }
    }

    /// Makes one segment of `size` bytes. `created` and `renamed` tell the caller what to clean up.
    fn make(&self, id: u64, size: u64, created: &mut bool, renamed: &mut bool) -> Result<Spare, PrepError> {
        let storage = &self.shared.storage;
        let dir = &self.shared.dir;
        let tmp = dir.join(temp_name(id));
        let seg = dir.join(segment_name(id));
        let file = storage.open(&tmp, OpenMode::CreateNew).map_err(io_err("create", &tmp))?;
        *created = true;
        self.fill(&*file, id, size, &tmp)?;
        hit(&self.failpoints, "preparer.after_fill").map_err(io_err("fill", &tmp))?;
        file.sync_data().map_err(io_err("sync", &tmp))?;
        hit(&self.failpoints, "preparer.after_sync").map_err(io_err("sync", &tmp))?;
        storage.rename(&tmp, &seg).map_err(io_err("rename", &tmp))?;
        *renamed = true;
        hit(&self.failpoints, "preparer.after_rename").map_err(io_err("rename", &seg))?;
        storage.sync_dir(dir).map_err(io_err("directory sync", dir))?;
        Ok(Spare { id, file, size })
    }

    /// Writes the spare header and zeros up to `size`, syncing every `SYNC_EVERY` bytes.
    fn fill(&self, file: &dyn StorageFile, id: u64, size: u64, path: &Path) -> Result<(), PrepError> {
        debug_assert!(size >= HEADER_LEN, "segment smaller than its header");
        let header =
            SegmentHeader { version: HEADER_VERSION, kind: self.kind, id, salt: self.salt, activation: None }.encode();
        let mut buf = vec![0u8; CHUNK.min(size) as usize];
        let head = header.len().min(buf.len());
        buf[..head].copy_from_slice(&header[..head]);
        let mut offset = 0u64;
        let mut unsynced = 0u64;
        while offset < size {
            if self.shared.stopped() {
                return Err(PrepError::Stopped);
            }
            let len = CHUNK.min(size - offset) as usize;
            file.write_all_at(&buf[..len], offset).map_err(io_err("fill", path))?;
            if offset == 0 {
                // Only the first chunk carries the header.
                buf[..head].fill(0);
            }
            offset += len as u64;
            unsynced += len as u64;
            if unsynced >= SYNC_EVERY && offset < size {
                file.sync_data().map_err(io_err("sync", path))?;
                unsynced = 0;
            }
        }
        Ok(())
    }
}

impl Preparer {
    /// Starts the thread. It holds a `ThreadGuard` (which calls `thread_done`). Its ENOSPC backoff waits only in
    /// `Clock::sleep_until` (the idle-wait rule). Errors other than ENOSPC go to `on_failure`. `dir` is the
    /// directory of this kind's segments; `size` the size of its spares.
    ///
    /// A panic in the thread also goes to `on_failure`. On any exit the thread marks the preparer stopped after
    /// calling `on_failure`, so a blocked `take` returns `Stopped` and finds the cause already reported.
    ///
    /// `mode` says when spares are filled; `ready` holds spares a clean open kept, served first. Both are ignored
    /// until gate 2 unit C: the preparer fills as `Background` does, and callers pass an empty list.
    // The arguments mirror the plan's signature; a settings struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        env: &Env,
        dir: &Path,
        kind: SegmentKind,
        salt: u64,
        ids: Ids,
        size: u64,
        spares: usize,
        on_failure: Arc<dyn Fn(FailCause) + Send + Sync>,
        mode: Prefill,
        ready: Vec<Spare>,
    ) -> Preparer {
        let _ = (mode, ready);
        let spares = spares.max(1);
        let (next_id, reap) = match ids {
            Ids::Local(id) => (id, None),
            Ids::Reap(book) => (0, Some(book)),
        };
        let shared = Arc::new(PrepShared {
            state: Mutex::new(PrepState {
                ready: VecDeque::new(),
                disk_full: false,
                stopped: false,
                waiter: None,
                requests: VecDeque::new(),
            }),
            changed: Condvar::new(),
            work: Kick::new(),
            clock: env.clock.clone(),
            storage: env.storage.clone(),
            dir: dir.to_path_buf(),
            reap,
            spares,
        });
        let job =
            Job { shared: shared.clone(), failpoints: env.failpoints.clone(), kind, salt, size, spares, on_failure };
        let handle = env
            .spawn("durable-log-preparer", move || {
                if catch_unwind(AssertUnwindSafe(|| job.run(next_id))).is_err() {
                    (job.on_failure)(FailCause { what: "preparer thread panicked".into(), path: None, source: None });
                }
                job.shared.mark_stopped();
            })
            .expect("spawn the preparer thread");
        Preparer { shared, thread: Mutex::new(Some(handle)) }
    }

    /// Blocks until a spare is ready, or returns `DiskFull` while the flag is set, or `Stopped`.
    pub fn take(&self) -> Result<Spare, SpareError> {
        let mut state = lock(&self.shared.state);
        loop {
            if let Some(spare) = self.shared.pop(&mut state) {
                return Ok(spare);
            }
            if state.stopped {
                return Err(SpareError::Stopped);
            }
            if state.disk_full {
                return Err(SpareError::DiskFull);
            }
            state = self.shared.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// A ready spare, without blocking.
    pub fn try_take(&self) -> Option<Spare> {
        self.shared.pop(&mut lock(&self.shared.state))
    }

    /// Blocks until a spare is ready, `kick` fires, the disk is full, or the preparer stops. A wait for work, so it
    /// is allowed under the idle-wait rule.
    ///
    /// The caller sleeps in `Clock::sleep_until` on `kick` (so on a test clock it counts as a sleeper while it
    /// waits, with a far deadline). The kick is registered with the preparer, which kicks it when a spare is queued,
    /// the disk is full or it stops; no helper thread. One waiter at a time (the writer). A ready spare, a stop or a
    /// full disk is reported even if `kick` also fired. `Kicked` can be spurious: a preparer kick that races the end
    /// of a wait stays pending for the next one.
    pub fn wait_ready(&self, kick: &Arc<Kick>) -> ReadyWait {
        let shared = &*self.shared;
        {
            let mut state = lock(&shared.state);
            if let Some(outcome) = PrepShared::outcome(&state) {
                return outcome;
            }
            state.waiter = Some(kick.clone());
        }
        loop {
            let deadline = shared.clock.now() + FAR;
            if shared.clock.sleep_until(deadline, kick) == Wake::Kicked
                || PrepShared::outcome(&lock(&shared.state)).is_some()
            {
                break;
            }
        }
        let mut state = lock(&shared.state);
        state.waiter = None;
        PrepShared::outcome(&state).unwrap_or(ReadyWait::Kicked)
    }

    /// Set on ENOSPC; cleared when a spare of this kind is queued.
    pub fn disk_full(&self) -> bool {
        lock(&self.shared.state).disk_full
    }

    /// Spares ready now.
    pub fn ready_count(&self) -> usize {
        lock(&self.shared.state).ready.len()
    }

    /// Fills registered and not yet finished: the spares the thread still has to make to keep `spares` ready, or 0
    /// once it stopped.
    #[cfg_attr(
        not(feature = "fault-injection"),
        expect(dead_code, reason = "only testing::pending_main_fills calls it until gate 2 unit C")
    )]
    pub fn pending_fills(&self) -> usize {
        let state = lock(&self.shared.state);
        if state.stopped { 0 } else { self.shared.spares.saturating_sub(state.ready.len()) }
    }

    /// Blocks until `spares` are ready, at once if they are. `DiskFull` when a fill reports it, `Stopped` when the
    /// preparer stops first.
    #[expect(dead_code, reason = "gate 2 unit C writes it")]
    pub fn prepare_now(&self) -> Result<(), SpareError> {
        todo!("gate 2 unit C")
    }

    /// Asks the thread for one short segment with the next main id, ahead of queued fills.
    #[expect(dead_code, reason = "gate 2 unit C writes it")]
    pub fn request_short(&self) -> std::sync::mpsc::Receiver<Result<Spare, SpareError>> {
        todo!("gate 2 unit C")
    }

    /// Removes the spare's file. Best effort: a spare left behind is never activated, so it holds no records.
    pub fn discard(&self, spare: Spare) {
        let path = self.shared.dir.join(segment_name(spare.id));
        drop(spare);
        let _ = self.shared.storage.remove_file(&path);
    }

    /// Asks the thread for a dedicated segment of `size` bytes (reap preparers only; spec 6.1). The receiver gets
    /// it, or `DiskFull`; it sees the sender dropped if the preparer stops first. A dedicated segment the receiver
    /// is gone for is deleted.
    pub fn request_sized(&self, size: u64) -> tokio::sync::oneshot::Receiver<Result<Dedicated, SpareError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut state = lock(&self.shared.state);
        if !state.stopped {
            state.requests.push_back((size, tx));
        }
        drop(state);
        self.shared.work.kick();
        rx
    }

    /// Drops ready spares with an id at or below `through` (a `Reaped` frame covers them; the reaper unlinks the
    /// files). The thread makes new ones with higher ids.
    pub fn drop_ready_through(&self, through: u64) {
        let mut state = lock(&self.shared.state);
        let before = state.ready.len();
        state.ready.retain(|s| s.id > through);
        if state.ready.len() < before {
            self.shared.work.kick();
        }
    }

    /// Idempotent. The thread is joined by `join` or in `Drop`. Queued spares stay on disk for the next open.
    pub fn stop(&self) {
        self.shared.mark_stopped();
    }

    /// Stops the thread and waits for it to exit. Idempotent. Never joins from the preparer thread itself (an
    /// `on_failure` that drops the last handle runs there).
    pub fn join(&self) {
        self.stop();
        let handle = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(handle) = handle {
            // Never join itself (an `on_failure` that drops the last handle would run on this thread).
            if handle.thread().id() != std::thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for Preparer {
    fn drop(&mut self) {
        self.join();
    }
}

/// Makes one short segment on the calling thread (spec 6.3): `<id>.seg.tmp`, the spare header, zeros up to
/// `env.short_segment`, `sync_data`, rename to `<id>.seg`, `sync_dir`. On ENOSPC the temp file is removed and the
/// error is `SpareError::DiskFull`.
#[expect(dead_code, reason = "gate 2 unit C writes it")]
pub(crate) fn make_short(env: &Env, dir: &Path, salt: u64, id: u64) -> Result<Spare, SpareError> {
    let _ = (env, dir, salt, id);
    todo!("gate 2 unit C")
}

impl Journal {
    /// Fills the spare segments now and returns once they are ready (R8). Blocking: tokio callers wrap it in
    /// `spawn_blocking`. With `Prefill::Explicit` this is when the spares are made; in the other modes it returns
    /// at once if they are ready. Returns `NoSpace` if the disk is full, and `Closed` or `Failed` as appends do.
    pub fn prepare(&self) -> crate::error::Result<()> {
        todo!("gate 2 unit C")
    }
}

#[cfg(all(test, feature = "fault-injection"))]
mod tests {
    use super::*;
    use crate::env::TestEnv;
    use crate::failpoint::FailAction;
    use crate::format::header::HeaderParse;
    use crate::storage::{SimOp, SimStorage};
    use std::sync::mpsc;

    /// Hang guard only: turns a hang into a failure. Never a timing assertion.
    const HANG: Duration = Duration::from_secs(60);
    const SIZE: u64 = 64 << 10;
    const SALT: u64 = 0x5a17;

    fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(f());
        });
        rx.recv_timeout(HANG).expect("hung")
    }

    type Failures = Arc<Mutex<Vec<FailCause>>>;

    struct Fixture {
        env: TestEnv,
        sim: Arc<SimStorage>,
        clock: Arc<crate::clock::TestClock>,
        dir: PathBuf,
        failures: Failures,
    }

    fn fixture(seed: u64) -> Fixture {
        let (env, sim, clock) = TestEnv::sim(seed);
        let dir = PathBuf::from("/j/main");
        // A durable directory, so a power loss keeps what the preparer synced.
        env.storage.create_dir(Path::new("/j")).unwrap();
        env.storage.sync_dir(Path::new("/")).unwrap();
        env.storage.create_dir(&dir).unwrap();
        env.storage.sync_dir(Path::new("/j")).unwrap();
        Fixture { env, sim, clock, dir, failures: Arc::new(Mutex::new(Vec::new())) }
    }

    impl Fixture {
        fn start(&self, next_id: u64, size: u64, spares: usize) -> Arc<Preparer> {
            let failures = self.failures.clone();
            let on_failure: Arc<dyn Fn(FailCause) + Send + Sync> = Arc::new(move |c| failures.lock().unwrap().push(c));
            Arc::new(Preparer::start(
                &Env::from(&self.env),
                &self.dir,
                SegmentKind::Main,
                SALT,
                Ids::Local(next_id),
                size,
                spares,
                on_failure,
                Prefill::Background,
                Vec::new(),
            ))
        }
        fn failures(&self) -> usize {
            self.failures.lock().unwrap().len()
        }
        fn wait_sleepers(&self, n: usize) {
            let clock = self.clock.clone();
            bounded(move || {
                while clock.sleepers() != n {
                    std::thread::yield_now();
                }
            });
        }
        fn list(&self) -> Vec<String> {
            self.sim.list(&self.dir).unwrap()
        }
    }

    /// Waits for the thread to exit, then drops spares it queued before it saw the stop. A ready spare wins over
    /// `Stopped`.
    fn stopped_and_drained(f: &Fixture, p: &Preparer) {
        let threads = f.env.threads.clone();
        bounded(move || threads.wait_all_exited());
        while p.try_take().is_some() {}
    }

    fn take(p: &Arc<Preparer>) -> Result<Spare, SpareError> {
        let p = p.clone();
        bounded(move || p.take())
    }

    /// The bytes of a spare: a spare header, then zeros.
    fn assert_spare_bytes(bytes: &[u8], id: u64, size: u64) {
        assert_eq!(bytes.len() as u64, size, "spare {id} length");
        let head: [u8; 64] = bytes[..64].try_into().unwrap();
        let want = SegmentHeader { version: HEADER_VERSION, kind: SegmentKind::Main, id, salt: SALT, activation: None };
        assert_eq!(SegmentHeader::decode(&head), HeaderParse::Valid(want));
        assert!(bytes[64..].iter().all(|&b| b == 0), "spare {id} body is not zero");
    }

    #[test]
    fn keeps_spares_ready() {
        for seed in 1..=8 {
            let f = fixture(seed);
            // Over 8 MiB, so the fill also syncs on the way.
            let size = (9 << 20) + 4096;
            let p = f.start(5, size, 2);
            let a = take(&p).unwrap();
            let b = take(&p).unwrap();
            assert_eq!((a.id, b.id), (5, 6));
            assert_eq!((a.size, b.size), (size, size));
            assert_eq!(a.file.len().unwrap(), size);
            drop((a, b));
            drop(p);
            assert_eq!(f.failures(), 0);
            f.sim.power_loss(seed);
            for id in [5, 6] {
                let bytes = f.sim.read_disk(&f.dir.join(segment_name(id))).expect("spare lost in a power loss");
                assert_spare_bytes(&bytes, id, size);
            }
        }
    }

    #[test]
    fn spare_is_durable_before_take() {
        let f = fixture(2);
        let p = f.start(1, SIZE, 1);
        for id in 1..=3 {
            let spare = take(&p).unwrap();
            assert_eq!(spare.id, id);
            // Checked on the disk view at once: the file, its name and its bytes are already durable.
            let bytes = f.sim.read_disk(&f.dir.join(segment_name(id))).expect("taken spare is not durable");
            assert_spare_bytes(&bytes, id, SIZE);
        }
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn enospc_is_retried_not_fatal() {
        let f = fixture(3);
        f.sim.fail_while(SimOp::Create, "/j/main", io::ErrorKind::StorageFull);
        let p = f.start(1, SIZE, 1);
        assert_eq!(take(&p).err(), Some(SpareError::DiskFull));
        assert!(p.disk_full());
        f.wait_sleepers(1);
        let creates = f.sim.op_count(SimOp::Create);
        // Backoff doubles: a retry after 1 s fails, the next comes 2 s later.
        f.clock.advance(Duration::from_secs(1));
        assert_eq!(f.sim.op_count(SimOp::Create), creates + 1);
        f.clock.advance(Duration::from_secs(1));
        assert_eq!(f.sim.op_count(SimOp::Create), creates + 1);
        assert!(p.disk_full());
        assert_eq!(f.failures(), 0);
        f.sim.clear_faults();
        f.clock.advance(Duration::from_secs(1));
        // `advance` returned only when the thread parked again, so the spare is queued.
        assert!(!p.disk_full());
        assert_eq!(p.try_take().map(|s| s.id), Some(1));
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn temp_removed_after_enospc() {
        let cases = [
            (SimOp::Write, ".seg.tmp"),
            (SimOp::SyncData, ".seg.tmp"),
            (SimOp::Rename, ".seg.tmp"),
            (SimOp::SyncDir, "/j/main"),
        ];
        for (op, path) in cases {
            let f = fixture(4);
            f.sim.fail_while(op, path, io::ErrorKind::StorageFull);
            let p = f.start(1, SIZE, 1);
            assert_eq!(take(&p).err(), Some(SpareError::DiskFull), "{op:?}");
            assert_eq!(f.list(), Vec::<String>::new(), "{op:?}: half-made spare left behind");
            assert_eq!(f.failures(), 0, "{op:?}");
            // The retry reuses the id.
            f.sim.clear_faults();
            f.wait_sleepers(1);
            f.clock.advance(BACKOFF_START);
            assert_eq!(p.try_take().map(|s| s.id), Some(1), "{op:?}");
        }
    }

    #[test]
    fn other_errors_call_on_failure() {
        enum Fault {
            Sim(SimOp),
            Point(&'static str, FailAction),
        }
        let cases = [
            Fault::Sim(SimOp::Write),
            Fault::Sim(SimOp::SyncDir),
            Fault::Point("preparer.after_fill", FailAction::Error(io::ErrorKind::Other)),
            Fault::Point("preparer.after_sync", FailAction::Panic),
            Fault::Point("preparer.after_rename", FailAction::Error(io::ErrorKind::PermissionDenied)),
        ];
        for (i, fault) in cases.into_iter().enumerate() {
            let f = fixture(5);
            match fault {
                Fault::Sim(op) => f.sim.fail_next(op, "/j/main", io::ErrorKind::Other),
                Fault::Point(name, action) => f.env.failpoints.set(name, action, 0),
            }
            let p = f.start(1, SIZE, 1);
            // The cause is reported before the preparer reads as stopped.
            assert_eq!(take(&p).err(), Some(SpareError::Stopped), "case {i}");
            assert_eq!(f.failures(), 1, "case {i}");
            assert!(!p.disk_full(), "case {i}");
            drop(p);
            assert_eq!(f.env.threads.live(), 0, "case {i}");
        }
    }

    #[test]
    fn wait_ready_returns_kicked() {
        let f = fixture(6);
        f.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
        let p = f.start(1, SIZE, 1);
        f.env.failpoints.wait_until_held("preparer.after_fill");
        let kick = Arc::new(Kick::new());
        let (p2, k2) = (p.clone(), kick.clone());
        let waiter = std::thread::spawn(move || p2.wait_ready(&k2));
        f.wait_sleepers(1);
        kick.kick();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(waiter.join().unwrap());
        });
        assert_eq!(rx.recv_timeout(HANG).expect("hung"), ReadyWait::Kicked);
        // Readiness ends the wait too.
        let (p2, k2) = (p.clone(), kick.clone());
        let waiter = std::thread::spawn(move || p2.wait_ready(&k2));
        f.wait_sleepers(1);
        f.env.failpoints.release("preparer.after_fill");
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(waiter.join().unwrap());
        });
        assert_eq!(rx.recv_timeout(HANG).expect("hung"), ReadyWait::Ready);
        assert_eq!(p.try_take().map(|s| s.id), Some(1));
        p.stop();
        stopped_and_drained(&f, &p);
        let (p2, k2) = (p.clone(), kick.clone());
        assert_eq!(bounded(move || p2.wait_ready(&k2)), ReadyWait::Stopped);

        // A full disk ends it.
        let g = fixture(7);
        let kick = Arc::new(Kick::new());
        g.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
        g.sim.fail_while(SimOp::SyncData, ".seg.tmp", io::ErrorKind::StorageFull);
        let p = g.start(1, SIZE, 1);
        g.env.failpoints.wait_until_held("preparer.after_fill");
        let (p2, k2) = (p.clone(), kick.clone());
        let waiter = std::thread::spawn(move || p2.wait_ready(&k2));
        g.wait_sleepers(1);
        g.env.failpoints.release("preparer.after_fill");
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(waiter.join().unwrap());
        });
        assert_eq!(rx.recv_timeout(HANG).expect("hung"), ReadyWait::DiskFull);
        assert_eq!(f.failures() + g.failures(), 0);
    }

    #[test]
    fn stop_is_idempotent_and_joins() {
        let f = fixture(8);
        let p = f.start(1, SIZE, 1);
        assert_eq!(take(&p).unwrap().id, 1);
        p.stop();
        p.stop();
        stopped_and_drained(&f, &p);
        assert_eq!(take(&p).err(), Some(SpareError::Stopped));
        let p = Arc::into_inner(p).unwrap();
        bounded(move || drop(p));
        assert_eq!(f.env.threads.live(), 0);
        assert_eq!(f.clock.sleepers(), 0);
        assert!(f.list().iter().all(|n| !n.ends_with(".tmp")));

        // A stop ends the ENOSPC backoff without moving the clock.
        let g = fixture(9);
        g.sim.fail_while(SimOp::Create, "/j/main", io::ErrorKind::StorageFull);
        let p = g.start(1, SIZE, 1);
        assert_eq!(take(&p).err(), Some(SpareError::DiskFull));
        g.wait_sleepers(1);
        let p = Arc::into_inner(p).unwrap();
        bounded(move || drop(p));
        assert_eq!(g.env.threads.live(), 0);
        assert_eq!(f.failures() + g.failures(), 0);
    }

    #[test]
    fn discard_removes_the_file() {
        let f = fixture(10);
        let p = f.start(1, SIZE, 1);
        let spare = take(&p).unwrap();
        assert!(f.list().contains(&segment_name(1)));
        p.discard(spare);
        assert!(!f.list().contains(&segment_name(1)));
    }
}
