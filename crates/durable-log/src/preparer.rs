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
//! - `prepare_now` blocks on `changed` too, until the spares are ready, a fill reports the disk full, or a stop.
//!
//! Prefill modes (spec 6.3, R8): `Background` and `OnOpen` keep `spares` ready at all times. `Explicit` makes only
//! the fills that `prepare_now`, or a `wait_ready` that found nothing ready, registered.
//!
//! Short segments (spec 6.3): `make_short` makes one on the calling thread (an open); `request_short` asks the
//! preparer thread for one with the next main id (the writer at close). Both take the same steps as a spare and hit
//! `open.short.after_rename` between the rename and the directory fsync, and none of the `preparer.*` points.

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
#[derive(Debug)]
pub(crate) enum SpareError {
    DiskFull,
    Stopped,
    /// `make_short` only: a storage call failed with another error than a full disk. The path of the call and the
    /// error. (A preparer thread reports such an error to its `on_failure` and answers `Stopped`.)
    Io(PathBuf, io::Error),
}

impl PartialEq for SpareError {
    /// `Io` compares the path and the error kind.
    fn eq(&self, other: &SpareError) -> bool {
        match (self, other) {
            (SpareError::DiskFull, SpareError::DiskFull) | (SpareError::Stopped, SpareError::Stopped) => true,
            (SpareError::Io(p, e), SpareError::Io(q, f)) => p == q && e.kind() == f.kind(),
            _ => false,
        }
    }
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
    /// Spares the thread keeps ready, and up to which `prepare_now` fills.
    spares: usize,
    /// `Prefill::Explicit`: fill only what was registered in `PrepState::wanted`.
    explicit: bool,
    /// The environment of the short segments the thread makes, with `short_segment` already at most `size`.
    short_env: Env,
}

type ShortReply = std::sync::mpsc::Sender<Result<Spare, SpareError>>;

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
    /// Short segments asked for (main preparer only), served before any fill. Answered `Stopped` on stop.
    shorts: VecDeque<ShortReply>,
    /// `Explicit` only: fills registered and not yet finished. A fill in progress still counts.
    wanted: usize,
    /// Fills that ended in a full disk so far; `prepare_now` waits for it to move.
    full_count: u64,
    /// Set by `prepare_now`: end an ENOSPC backoff and try again now.
    retry: bool,
}

impl PrepState {
    /// Fills the thread should still make.
    fn need(&self, spares: usize, explicit: bool) -> usize {
        if explicit { self.wanted } else { spares.saturating_sub(self.ready.len()) }
    }

    /// Something ends an ENOSPC backoff early.
    fn urgent(&self) -> bool {
        self.retry || !self.requests.is_empty() || !self.shorts.is_empty()
    }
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
        for reply in state.shorts.drain(..) {
            let _ = reply.send(Err(SpareError::Stopped));
        }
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
    /// The thread body. Returns on stop or on a failure it has reported. Short segments come first, then dedicated
    /// requests, then spares.
    fn run(&self, mut next_local: u64) {
        let clock = &self.shared.clock;
        let mut backoff = BACKOFF_START;
        // A reap id is allocated once and kept across ENOSPC retries.
        let mut held = None;
        loop {
            let (short, request) = {
                let mut state = lock(&self.shared.state);
                if state.stopped {
                    return;
                }
                if let Some(reply) = state.shorts.pop_front() {
                    (Some(reply), None)
                } else {
                    match state.requests.pop_front() {
                        Some(request) => (None, Some(request)),
                        None if state.need(self.spares, self.shared.explicit) == 0 => {
                            drop(state);
                            clock.sleep_until(clock.now() + FAR, &self.shared.work);
                            continue;
                        }
                        None => {
                            // This attempt is the retry `prepare_now` asked for.
                            state.retry = false;
                            (None, None)
                        }
                    }
                }
            };
            if let Some(reply) = short {
                match self.serve_short(next_local, reply) {
                    Some(made) => next_local += u64::from(made),
                    None => return,
                }
                continue;
            }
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
                    if self.shared.explicit {
                        state.wanted = state.wanted.saturating_sub(1);
                    }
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
                    state.full_count += 1;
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
        let mut progress = Progress::default();
        let made = build(
            &Maker {
                storage: &*self.shared.storage,
                failpoints: &self.failpoints,
                dir: &self.shared.dir,
                kind: self.kind,
                salt: self.salt,
                points: SPARE_POINTS,
                stopped: &|| self.shared.stopped(),
            },
            id,
            size,
            &mut progress,
        );
        self.settle(id, made, progress)
    }

    /// Turns the result of `build` into an `Attempt`: cleans up after ENOSPC, reports other errors.
    fn settle(&self, id: u64, made: Result<Spare, PrepError>, progress: Progress) -> Attempt {
        match made {
            Ok(spare) => Attempt::Made(spare),
            Err(PrepError::Stopped) => {
                // Best effort: the thread is going away and recovery removes stray temp files.
                let _ = self.shared.storage.remove_file(&self.shared.dir.join(temp_name(id)));
                Attempt::Exit
            }
            Err(PrepError::Io(_, _, e)) if is_full(&e) => {
                match clean_up(&*self.shared.storage, &self.shared.dir, id, progress) {
                    Ok(()) => Attempt::Full,
                    Err(cause) => {
                        (self.on_failure)(cause);
                        Attempt::Exit
                    }
                }
            }
            Err(PrepError::Io(what, path, e)) => {
                (self.on_failure)(FailCause { what: format!("preparer: {what}"), path: Some(path), source: Some(e) });
                Attempt::Exit
            }
        }
    }

    /// Makes one short segment with id `id` for a `request_short` and sends it. `Some(true)` when it used the id,
    /// `Some(false)` on a full disk (the id stays free; the reply is `DiskFull`), `None` when the thread must exit
    /// (the reply is `Stopped`).
    fn serve_short(&self, id: u64, reply: ShortReply) -> Option<bool> {
        let env = &self.shared.short_env;
        let mut progress = Progress::default();
        let made = build(
            &Maker {
                storage: &*self.shared.storage,
                failpoints: &self.failpoints,
                dir: &self.shared.dir,
                kind: self.kind,
                salt: self.salt,
                points: SHORT_POINTS,
                stopped: &|| false,
            },
            id,
            env.short_segment,
            &mut progress,
        );
        match self.settle(id, made, progress) {
            Attempt::Made(spare) => {
                // The receiver is gone only if its writer is: the file is removed, and the id stays free so the
                // main ids stay consecutive. A file the removal leaves is a spare the next fill renames over.
                if let Err(std::sync::mpsc::SendError(Ok(spare))) = reply.send(Ok(spare)) {
                    let path = self.shared.dir.join(segment_name(spare.id));
                    drop(spare);
                    let _ = self.shared.storage.remove_file(&path);
                    return Some(false);
                }
                Some(true)
            }
            Attempt::Full => {
                let _ = reply.send(Err(SpareError::DiskFull));
                Some(false)
            }
            Attempt::Exit => {
                let _ = reply.send(Err(SpareError::Stopped));
                None
            }
        }
    }

    /// Waits out an ENOSPC backoff; a dedicated or short request, or a `prepare_now`, ends it early. False on stop.
    fn back_off(&self, wait: Duration) -> bool {
        let clock = &self.shared.clock;
        let deadline = clock.now() + wait;
        loop {
            {
                let state = lock(&self.shared.state);
                if state.stopped {
                    return false;
                }
                if state.urgent() {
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
}

/// What `build` has done so far, so the caller knows what to remove after ENOSPC.
#[derive(Default, Clone, Copy)]
struct Progress {
    created: bool,
    renamed: bool,
}

/// The failure points `build` hits, by step. A short segment hits only its own point, so a test that holds the
/// preparer never holds an open's short segment.
struct Points {
    after_fill: Option<&'static str>,
    after_sync: Option<&'static str>,
    after_rename: &'static str,
}

const SPARE_POINTS: Points = Points {
    after_fill: Some("preparer.after_fill"),
    after_sync: Some("preparer.after_sync"),
    after_rename: "preparer.after_rename",
};
const SHORT_POINTS: Points = Points { after_fill: None, after_sync: None, after_rename: "open.short.after_rename" };

/// The fixed inputs of `build`.
struct Maker<'a> {
    storage: &'a dyn Storage,
    failpoints: &'a FailPoints,
    dir: &'a Path,
    kind: SegmentKind,
    salt: u64,
    points: Points,
    /// Checked before each chunk of the fill.
    stopped: &'a dyn Fn() -> bool,
}

fn hit_opt(fp: &FailPoints, point: Option<&'static str>) -> io::Result<()> {
    point.map_or(Ok(()), |name| hit(fp, name))
}

/// Makes one segment of `size` bytes (spec 6.3): `<id>.seg.tmp`, the spare header and zeros, `sync_data`, rename to
/// `<id>.seg`, `sync_dir`. `progress` tells the caller what to clean up.
fn build(m: &Maker<'_>, id: u64, size: u64, progress: &mut Progress) -> Result<Spare, PrepError> {
    let tmp = m.dir.join(temp_name(id));
    let seg = m.dir.join(segment_name(id));
    let file = m.storage.open(&tmp, OpenMode::CreateNew).map_err(io_err("create", &tmp))?;
    progress.created = true;
    fill(m, &*file, id, size, &tmp)?;
    hit_opt(m.failpoints, m.points.after_fill).map_err(io_err("fill", &tmp))?;
    file.sync_data().map_err(io_err("sync", &tmp))?;
    hit_opt(m.failpoints, m.points.after_sync).map_err(io_err("sync", &tmp))?;
    m.storage.rename(&tmp, &seg).map_err(io_err("rename", &tmp))?;
    progress.renamed = true;
    hit(m.failpoints, m.points.after_rename).map_err(io_err("rename", &seg))?;
    m.storage.sync_dir(m.dir).map_err(io_err("directory sync", m.dir))?;
    Ok(Spare { id, file, size })
}

/// Writes the spare header and zeros up to `size`, syncing every `SYNC_EVERY` bytes.
fn fill(m: &Maker<'_>, file: &dyn StorageFile, id: u64, size: u64, path: &Path) -> Result<(), PrepError> {
    debug_assert!(size >= HEADER_LEN, "segment smaller than its header");
    let header = SegmentHeader { version: HEADER_VERSION, kind: m.kind, id, salt: m.salt, activation: None }.encode();
    let mut buf = vec![0u8; CHUNK.min(size) as usize];
    let head = header.len().min(buf.len());
    buf[..head].copy_from_slice(&header[..head]);
    let mut offset = 0u64;
    let mut unsynced = 0u64;
    while offset < size {
        if (m.stopped)() {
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

/// Removes the half-made segment after ENOSPC, so a retry can use the same id.
fn clean_up(storage: &dyn Storage, dir: &Path, id: u64, progress: Progress) -> Result<(), FailCause> {
    let path = match (progress.created, progress.renamed) {
        (_, true) => dir.join(segment_name(id)),
        (true, false) => dir.join(temp_name(id)),
        (false, false) => return Ok(()),
    };
    match storage.remove_file(&path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(FailCause { what: "preparer: remove after disk full".into(), path: Some(path), source: Some(e) }),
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
    /// `mode` says when spares are filled (spec 6.3): `Background` and `OnOpen` keep `spares` ready; `Explicit`
    /// fills only for `prepare_now`, or one spare when `wait_ready` finds none ready. `ready` holds spares a clean
    /// open kept: they are served first and count as ready. `next_id` in `Ids::Local` must be above their ids.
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
        let spares = spares.max(1);
        let (next_id, reap) = match ids {
            Ids::Local(id) => (id, None),
            Ids::Reap(book) => (0, Some(book)),
        };
        debug_assert!(reap.is_some() || ready.iter().all(|s| s.id < next_id), "kept spares must lie below next_id");
        let shared = Arc::new(PrepShared {
            state: Mutex::new(PrepState {
                ready: ready.into(),
                disk_full: false,
                stopped: false,
                waiter: None,
                requests: VecDeque::new(),
                shorts: VecDeque::new(),
                wanted: 0,
                full_count: 0,
                retry: false,
            }),
            changed: Condvar::new(),
            work: Kick::new(),
            clock: env.clock.clone(),
            storage: env.storage.clone(),
            dir: dir.to_path_buf(),
            reap,
            spares,
            explicit: mode == Prefill::Explicit,
            short_env: Env { short_segment: env.short_segment.min(size), ..env.clone() },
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
    #[cfg_attr(
        not(all(test, feature = "fault-injection")),
        allow(dead_code, reason = "since gate 2 the open makes a short segment; only tests take spares")
    )]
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
    ///
    /// With `Prefill::Explicit` and nothing ready, it first registers one fill (unless one is registered already),
    /// so an append that needs a spare gets one (spec 6.3).
    pub fn wait_ready(&self, kick: &Arc<Kick>) -> ReadyWait {
        let shared = &*self.shared;
        {
            let mut state = lock(&shared.state);
            if shared.explicit && state.ready.is_empty() && !state.stopped && state.wanted == 0 {
                state.wanted = 1;
                shared.work.kick();
            }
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

    /// Fills registered and not yet finished, or 0 once it stopped. `Background` and `OnOpen`: the spares the thread
    /// still has to make to keep `spares` ready. `Explicit`: the fills `prepare_now` and `wait_ready` registered.
    #[cfg_attr(
        not(feature = "fault-injection"),
        expect(dead_code, reason = "only testing::pending_main_fills calls it")
    )]
    pub fn pending_fills(&self) -> usize {
        let state = lock(&self.shared.state);
        if state.stopped { 0 } else { state.need(self.shared.spares, self.shared.explicit) }
    }

    /// Blocks until `spares` are ready, at once if they are. `DiskFull` when a fill reports it, `Stopped` when the
    /// preparer stops first. Works in every mode. It ends an ENOSPC backoff, so a full disk is tried again now.
    /// Several callers at once register the same fills: no spare is made twice.
    pub fn prepare_now(&self) -> Result<(), SpareError> {
        let shared = &*self.shared;
        let mut state = lock(&shared.state);
        if state.ready.len() >= shared.spares {
            return Ok(());
        }
        if state.stopped {
            return Err(SpareError::Stopped);
        }
        let fulls = state.full_count;
        state.retry = true;
        shared.work.kick();
        loop {
            if state.ready.len() >= shared.spares {
                return Ok(());
            }
            if state.stopped {
                return Err(SpareError::Stopped);
            }
            if state.full_count != fulls {
                return Err(SpareError::DiskFull);
            }
            if shared.explicit {
                // A fill in progress is still in `wanted` and not yet in `ready`, so it is not asked for twice.
                // Checked on every wake: a spare taken meanwhile is asked for again.
                let missing = shared.spares - state.ready.len();
                if state.wanted < missing {
                    state.wanted = missing;
                    shared.work.kick();
                }
            }
            state = shared.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Asks the thread for one short segment with the next main id, ahead of queued fills (spec 5.2, 12: the close
    /// mark when there is neither room nor a ready spare). Main preparers only. The receiver gets the segment,
    /// `DiskFull`, or `Stopped`.
    pub fn request_short(&self) -> std::sync::mpsc::Receiver<Result<Spare, SpareError>> {
        debug_assert!(self.shared.reap.is_none(), "short segments are main segments");
        let (tx, rx) = std::sync::mpsc::channel();
        let mut state = lock(&self.shared.state);
        if state.stopped {
            let _ = tx.send(Err(SpareError::Stopped));
        } else {
            state.shorts.push_back(tx);
        }
        drop(state);
        self.shared.work.kick();
        rx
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
///
/// The size is `env.short_segment` as given: a caller whose `segment_size` is smaller passes an `Env` with
/// `short_segment` lowered to it. Failure point `open.short.after_rename` is hit after the rename and before the
/// `sync_dir`. Any other error is `SpareError::Io` with the path of the failed call; the temporary or renamed file
/// is then left for the next open's recovery, as a spare the preparer did not finish.
pub(crate) fn make_short(env: &Env, dir: &Path, salt: u64, id: u64) -> Result<Spare, SpareError> {
    let storage = &*env.storage;
    let mut progress = Progress::default();
    let made = build(
        &Maker {
            storage,
            failpoints: &env.failpoints,
            dir,
            kind: SegmentKind::Main,
            salt,
            points: SHORT_POINTS,
            stopped: &|| false,
        },
        id,
        env.short_segment,
        &mut progress,
    );
    match made {
        Ok(spare) => Ok(spare),
        Err(PrepError::Io(_, path, e)) if is_full(&e) => match clean_up(storage, dir, id, progress) {
            Ok(()) => Err(SpareError::DiskFull),
            // The removal failed: that error, at the path it named.
            Err(cause) => {
                let source = cause.source.unwrap_or_else(|| io::Error::other(cause.what));
                Err(SpareError::Io(cause.path.unwrap_or(path), source))
            }
        },
        Err(PrepError::Io(_, path, e)) => Err(SpareError::Io(path, e)),
        // `stopped` never returns true here.
        Err(PrepError::Stopped) => Err(SpareError::Stopped),
    }
}

impl Journal {
    /// Fills the spare segments now and returns once they are ready (R8). Blocking: tokio callers wrap it in
    /// `spawn_blocking`. With `Prefill::Explicit` this is when the spares are made; in the other modes it returns
    /// at once if they are ready. Returns `NoSpace` if the disk is full, and `Closed` or `Failed` as appends do.
    pub fn prepare(&self) -> crate::error::Result<()> {
        let inner = &*self.inner;
        inner.shared.check_open()?;
        // A stopped preparer: the journal failed (its cause is already reported) or is closing.
        let map = |e: SpareError| match e {
            SpareError::DiskFull => crate::error::Error::NoSpace,
            SpareError::Stopped => inner.shared.check_open().err().unwrap_or(crate::error::Error::Closed),
            SpareError::Io(path, source) => crate::error::Error::Io { path, source },
        };
        inner.main_preparer.prepare_now().map_err(map)?;
        if inner.options.reap_ttl.is_some()
            && let Some(reap) = &inner.reap_preparer
        {
            reap.prepare_now().map_err(map)?;
        }
        Ok(())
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
            self.start_with(next_id, size, spares, Prefill::Background, Vec::new())
        }
        fn start_with(
            &self,
            next_id: u64,
            size: u64,
            spares: usize,
            mode: Prefill,
            ready: Vec<Spare>,
        ) -> Arc<Preparer> {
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
                mode,
                ready,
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

    // Gate 2 unit C: short segments, prefill modes and `prepare_now` (spec 6.3, R8).

    /// A short segment size below `SIZE`, so a short segment and a spare differ.
    const SHORT: u64 = 16 << 10;

    /// Runs `f` on its own thread; the receiver gets its result.
    fn call<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> mpsc::Receiver<T> {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(f());
        });
        rx
    }

    /// The steps that made `<dir>/<id>.seg` in `trace`, from its create to the first directory sync after its
    /// rename; consecutive writes as one.
    fn steps(trace: &[String], dir: &str, id: u64) -> Vec<&'static str> {
        let tmp = format!("{dir}/{}", temp_name(id));
        let seg = format!("{dir}/{}", segment_name(id));
        let mut out: Vec<&'static str> = Vec::new();
        for line in trace {
            if out.last() == Some(&"sync_dir") && out.contains(&"rename") {
                break;
            }
            if out.is_empty() && *line != format!("open {tmp} CreateNew") {
                continue;
            }
            let step = if *line == format!("open {tmp} CreateNew") {
                "create"
            } else if line.starts_with(&format!("write {tmp} ")) {
                "write"
            } else if *line == format!("sync_data {tmp}") {
                "sync_data"
            } else if *line == format!("rename {tmp} {seg}") {
                "rename"
            } else if *line == format!("sync_dir {dir}") {
                "sync_dir"
            } else {
                continue;
            };
            if !(step == "write" && out.last() == Some(&"write")) {
                out.push(step);
            }
        }
        out
    }

    /// Segment files created so far: `op_count(Create)` without the fixture's two `create_dir` calls.
    fn creates(f: &Fixture) -> u64 {
        f.sim.op_count(SimOp::Create) - 2
    }

    /// `wait_until_held` under the hang guard.
    fn held(f: &Fixture, name: &'static str) {
        let fp = f.env.failpoints.clone();
        bounded(move || fp.wait_until_held(name));
    }

    /// Waits until a thread sits in `wait_ready` (its kick is registered).
    fn wait_registered(p: &Arc<Preparer>) {
        let p = p.clone();
        bounded(move || {
            while lock(&p.shared.state).waiter.is_none() {
                std::thread::yield_now();
            }
        });
    }

    #[test]
    fn short_segment_is_made_like_a_spare() {
        let mut f = fixture(11);
        f.env.short_segment = Some(SHORT);
        let spare = make_short(&Env::from(&f.env), &f.dir, SALT, 7).unwrap();
        assert_eq!((spare.id, spare.size), (7, SHORT));
        assert_eq!(spare.file.len().unwrap(), SHORT);
        assert_eq!(steps(&f.sim.trace(), "/j/main", 7), ["create", "write", "sync_data", "rename", "sync_dir"]);
        // Durable at once: the name, the header (version 2) and the zeros.
        let bytes = f.sim.read_disk(&f.dir.join(segment_name(7))).expect("short segment is not durable");
        assert_spare_bytes(&bytes, 7, SHORT);
        assert_eq!(HEADER_VERSION, 2);
        // Its own failure point, none of the preparer's.
        assert_eq!(f.env.failpoints.hits("open.short.after_rename"), 1);
        for point in ["preparer.after_fill", "preparer.after_sync", "preparer.after_rename"] {
            assert_eq!(f.env.failpoints.hits(point), 0, "{point}");
        }

        // The default size is `SHORT_SEGMENT`.
        f.env.short_segment = None;
        let spare = make_short(&Env::from(&f.env), &f.dir, SALT, 8).unwrap();
        assert_eq!(spare.size, crate::options::SHORT_SEGMENT);
        let bytes = f.sim.read_disk(&f.dir.join(segment_name(8))).expect("short segment is not durable");
        assert_spare_bytes(&bytes, 8, crate::options::SHORT_SEGMENT);
        assert_eq!(f.list(), [segment_name(7), segment_name(8)]);
    }

    #[test]
    fn make_short_on_a_full_disk_leaves_no_file() {
        let cases = [
            (SimOp::Create, ".seg.tmp"),
            (SimOp::Write, ".seg.tmp"),
            (SimOp::SyncData, ".seg.tmp"),
            (SimOp::Rename, ".seg.tmp"),
            (SimOp::SyncDir, "/j/main"),
        ];
        for (op, path) in cases {
            let mut f = fixture(12);
            f.env.short_segment = Some(SHORT);
            f.sim.fail_next(op, path, io::ErrorKind::StorageFull);
            let made = make_short(&Env::from(&f.env), &f.dir, SALT, 1);
            assert_eq!(made.err(), Some(SpareError::DiskFull), "{op:?}");
            assert_eq!(f.list(), Vec::<String>::new(), "{op:?}: half-made short segment left behind");
            // The id can be used again.
            assert_eq!(make_short(&Env::from(&f.env), &f.dir, SALT, 1).map(|s| s.id).ok(), Some(1), "{op:?}");
        }
        // Any other error is `Io`, with the path of the failed call and the error.
        let mut f = fixture(12);
        f.env.short_segment = Some(SHORT);
        f.sim.fail_next(SimOp::Write, ".seg.tmp", io::ErrorKind::Other);
        let tmp = f.dir.join(temp_name(1));
        let err = make_short(&Env::from(&f.env), &f.dir, SALT, 1).err();
        assert_eq!(err, Some(SpareError::Io(tmp, io::Error::from(io::ErrorKind::Other))));
    }

    #[test]
    fn explicit_mode_fills_only_on_request() {
        let f = fixture(13);
        let p = f.start_with(1, SIZE, 1, Prefill::Explicit, Vec::new());
        f.wait_sleepers(1);
        for _ in 0..3 {
            f.clock.advance(Duration::from_secs(60));
        }
        assert_eq!(f.list(), Vec::<String>::new());
        assert_eq!(creates(&f), 0);
        assert_eq!((p.ready_count(), p.pending_fills()), (0, 0));
        let p2 = p.clone();
        assert_eq!(bounded(move || p2.prepare_now()), Ok(()));
        assert_eq!(f.sim.disk_snapshot().list(&f.dir).unwrap(), [segment_name(1)]);
        assert_eq!((p.ready_count(), p.pending_fills()), (1, 0));
        // Nothing refills a spare that was taken.
        assert_eq!(p.try_take().map(|s| s.id), Some(1));
        f.wait_sleepers(1);
        for _ in 0..3 {
            f.clock.advance(Duration::from_secs(60));
        }
        assert_eq!(creates(&f), 1);
        assert_eq!((p.ready_count(), p.pending_fills()), (0, 0));
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn explicit_wait_ready_registers_a_fill() {
        let f = fixture(14);
        f.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
        let p = f.start_with(1, SIZE, 1, Prefill::Explicit, Vec::new());
        f.wait_sleepers(1);
        assert_eq!(p.pending_fills(), 0);
        let kick = Arc::new(Kick::new());
        let (p2, k2) = (p.clone(), kick.clone());
        let waiter = call(move || p2.wait_ready(&k2));
        wait_registered(&p);
        // Registered before it waits, so this fails at once with the bug; nothing waits for a hang.
        assert_eq!(p.pending_fills(), 1, "wait_ready found nothing ready and registered no fill");
        held(&f, "preparer.after_fill");
        assert_eq!(p.pending_fills(), 1);
        // A second waiter adds no fill.
        kick.kick();
        assert_eq!(waiter.recv_timeout(HANG).expect("hung"), ReadyWait::Kicked);
        let (p2, k2) = (p.clone(), kick.clone());
        let waiter = call(move || p2.wait_ready(&k2));
        wait_registered(&p);
        assert_eq!(p.pending_fills(), 1);
        f.env.failpoints.release("preparer.after_fill");
        assert_eq!(waiter.recv_timeout(HANG).expect("hung"), ReadyWait::Ready);
        assert_eq!(p.pending_fills(), 0);
        assert_eq!(p.try_take().map(|s| s.id), Some(1));
        f.wait_sleepers(1);
        assert_eq!(creates(&f), 1);
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn short_segment_rename_is_cut_before_the_directory_fsync() {
        let (mut renamed, mut lost) = (0, 0);
        for seed in 1..=16 {
            let mut f = fixture(seed);
            f.env.short_segment = Some(SHORT);
            f.env.failpoints.set("open.short.after_rename", FailAction::Hold, 0);
            let env = Env::from(&f.env);
            let dir = f.dir.clone();
            let made = call(move || make_short(&env, &dir, SALT, 1).map(|s| s.id));
            held(&f, "open.short.after_rename");
            let syncs = f.sim.op_count(SimOp::SyncDir);
            // Killed at the point, then a power loss.
            f.sim.power_loss(seed);
            f.env.failpoints.release("open.short.after_rename");
            let made = made.recv_timeout(HANG).expect("hung");
            assert!(matches!(made, Err(SpareError::Io(..))), "{made:?}");
            assert_eq!(f.sim.op_count(SimOp::SyncDir), syncs, "the directory was synced after the point");
            let seg = f.sim.read_disk(&f.dir.join(segment_name(1)));
            let tmp = f.sim.read_disk(&f.dir.join(temp_name(1)));
            assert!(seg.is_none() || tmp.is_none(), "seed {seed}: both names survived");
            // Never a short file under either name: the bytes were synced before the rename.
            for bytes in seg.iter().chain(tmp.iter()) {
                assert_spare_bytes(bytes, 1, SHORT);
            }
            if seg.is_some() { renamed += 1 } else { lost += 1 }
        }
        // The rename was not durable yet at the point: some power losses keep it, some drop it.
        assert!(renamed > 0 && lost > 0, "renamed {renamed}, lost {lost}");
    }

    #[test]
    fn prepare_now_is_idempotent() {
        for mode in [Prefill::Explicit, Prefill::Background, Prefill::OnOpen] {
            let f = fixture(15);
            let p = f.start_with(1, SIZE, 2, mode, Vec::new());
            let p2 = p.clone();
            assert_eq!(bounded(move || p2.prepare_now()), Ok(()), "{mode:?}");
            assert_eq!(p.ready_count(), 2, "{mode:?}");
            f.wait_sleepers(1);
            let before = creates(&f);
            assert_eq!(before, 2, "{mode:?}");
            let p2 = p.clone();
            assert_eq!(bounded(move || p2.prepare_now()), Ok(()), "{mode:?}");
            f.wait_sleepers(1);
            assert_eq!(creates(&f), before, "{mode:?}: the second call made a spare");
            assert_eq!(f.failures(), 0, "{mode:?}");
        }
    }

    #[test]
    fn prepare_now_reports_disk_full() {
        let f = fixture(16);
        f.sim.fail_while(SimOp::Create, "/j/main", io::ErrorKind::StorageFull);
        let p = f.start_with(1, SIZE, 1, Prefill::Explicit, Vec::new());
        let p2 = p.clone();
        assert_eq!(bounded(move || p2.prepare_now()), Err(SpareError::DiskFull));
        assert!(p.disk_full());
        // Called again during the backoff, it tries again now: no clock moves in this test.
        let p2 = p.clone();
        assert_eq!(bounded(move || p2.prepare_now()), Err(SpareError::DiskFull));
        assert_eq!(f.list(), Vec::<String>::new());
        f.sim.clear_faults();
        let p2 = p.clone();
        assert_eq!(bounded(move || p2.prepare_now()), Ok(()));
        assert!(!p.disk_full());
        assert_eq!(p.try_take().map(|s| s.id), Some(1));
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn prepare_now_returns_after_the_directory_fsync() {
        let f = fixture(17);
        f.env.failpoints.set("preparer.after_rename", FailAction::Hold, 0);
        let p = f.start_with(1, SIZE, 1, Prefill::Explicit, Vec::new());
        let p2 = p.clone();
        let done = call(move || p2.prepare_now());
        held(&f, "preparer.after_rename");
        assert_eq!(done.try_recv(), Err(mpsc::TryRecvError::Empty), "prepare_now returned before the directory fsync");
        assert_eq!(p.ready_count(), 0);
        f.env.failpoints.release("preparer.after_rename");
        assert_eq!(done.recv_timeout(HANG).expect("hung"), Ok(()));
        // When it returns, the spare's name is durable.
        let bytes = f.sim.read_disk(&f.dir.join(segment_name(1))).expect("the rename is not durable");
        assert_spare_bytes(&bytes, 1, SIZE);
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn kept_spares_count_as_ready() {
        for mode in [Prefill::Background, Prefill::Explicit] {
            let mut f = fixture(18);
            // Two spares of the full size, as a clean open keeps them.
            f.env.short_segment = Some(SIZE);
            let env = Env::from(&f.env);
            let kept = vec![make_short(&env, &f.dir, SALT, 3).unwrap(), make_short(&env, &f.dir, SALT, 4).unwrap()];
            let before = creates(&f);
            let p = f.start_with(5, SIZE, 2, mode, kept);
            assert_eq!(p.ready_count(), 2, "{mode:?}");
            assert_eq!(p.pending_fills(), 0, "{mode:?}");
            let p2 = p.clone();
            assert_eq!(bounded(move || p2.prepare_now()), Ok(()), "{mode:?}");
            f.wait_sleepers(1);
            assert_eq!(creates(&f), before, "{mode:?}: a spare was made with two kept");
            assert_eq!(p.try_take().map(|s| s.id), Some(3), "{mode:?}");
            assert_eq!(p.try_take().map(|s| s.id), Some(4), "{mode:?}");
            if mode == Prefill::Background {
                // New spares follow the kept ones.
                assert_eq!(take(&p).map(|s| s.id).ok(), Some(5));
            }
            assert_eq!(f.failures(), 0, "{mode:?}");
        }
    }

    #[test]
    fn request_short_is_served_before_a_queued_fill() {
        let mut f = fixture(19);
        f.env.short_segment = Some(SHORT);
        f.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
        let p = f.start(1, SIZE, 2);
        held(&f, "preparer.after_fill");
        // Spare 1 is being filled; spare 2 is queued behind it.
        let short = p.request_short();
        f.env.failpoints.release("preparer.after_fill");
        let short = short.recv_timeout(HANG).expect("hung").expect("short segment");
        assert_eq!((short.id, short.size), (2, SHORT));
        let bytes = f.sim.read_disk(&f.dir.join(segment_name(2))).expect("short segment is not durable");
        assert_spare_bytes(&bytes, 2, SHORT);
        assert_eq!(take(&p).map(|s| (s.id, s.size)).ok(), Some((1, SIZE)));
        assert_eq!(take(&p).map(|s| (s.id, s.size)).ok(), Some((3, SIZE)));
        let trace = f.sim.trace();
        // The creates in order: spare 1 (held), the short segment, then the queued spare. Later ones are refills.
        let made: Vec<_> =
            trace.iter().filter(|l| l.starts_with("open ") && l.ends_with(" CreateNew")).take(3).collect();
        let want: Vec<_> = (1..=3).map(|id| format!("open /j/main/{} CreateNew", temp_name(id))).collect();
        assert_eq!(made, want.iter().collect::<Vec<_>>());
        assert_eq!(steps(&trace, "/j/main", 2), ["create", "write", "sync_data", "rename", "sync_dir"]);
        assert_eq!(f.env.failpoints.hits("open.short.after_rename"), 1);
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn request_short_reports_disk_full_and_stopped() {
        let mut f = fixture(20);
        f.env.short_segment = Some(SHORT);
        // Explicit: no fill runs beside the requests.
        let p = f.start_with(1, SIZE, 1, Prefill::Explicit, Vec::new());
        f.sim.fail_while(SimOp::Create, "/j/main", io::ErrorKind::StorageFull);
        assert_eq!(p.request_short().recv_timeout(HANG).expect("hung").err(), Some(SpareError::DiskFull));
        assert_eq!(f.list(), Vec::<String>::new());
        assert!(!p.disk_full(), "a short segment does not set the spare flag");
        f.sim.clear_faults();
        // The id was not used.
        assert_eq!(p.request_short().recv_timeout(HANG).expect("hung").map(|s| s.id).ok(), Some(1));
        p.stop();
        stopped_and_drained(&f, &p);
        assert_eq!(p.request_short().recv_timeout(HANG).expect("hung").err(), Some(SpareError::Stopped));
        assert_eq!(f.failures(), 0);
    }

    #[test]
    fn concurrent_prepare_now_makes_each_spare_once() {
        for mode in [Prefill::Explicit, Prefill::Background] {
            for seed in 21..=24 {
                let f = fixture(seed);
                f.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
                let p = f.start_with(1, SIZE, 2, mode, Vec::new());
                let (p1, p2, p3) = (p.clone(), p.clone(), p.clone());
                let a = call(move || p1.prepare_now());
                held(&f, "preparer.after_fill");
                let b = call(move || p2.prepare_now());
                let c = call(move || p3.prepare_now());
                f.env.failpoints.release("preparer.after_fill");
                for done in [a, b, c] {
                    assert_eq!(done.recv_timeout(HANG).expect("hung"), Ok(()), "{mode:?} seed {seed}");
                }
                f.wait_sleepers(1);
                assert_eq!(creates(&f), 2, "{mode:?} seed {seed}: a spare was made twice");
                assert_eq!(p.ready_count(), 2, "{mode:?} seed {seed}");
                assert_eq!(f.failures(), 0, "{mode:?} seed {seed}");
            }
        }
    }

    #[test]
    fn prepare_now_racing_stop_returns_stopped() {
        let f = fixture(25);
        f.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
        let p = f.start_with(1, SIZE, 1, Prefill::Explicit, Vec::new());
        let p2 = p.clone();
        let done = call(move || p2.prepare_now());
        held(&f, "preparer.after_fill");
        p.stop();
        // Returns while the fill is still held: the stop alone ends the wait.
        assert_eq!(done.recv_timeout(HANG).expect("hung"), Err(SpareError::Stopped));
        f.env.failpoints.release("preparer.after_fill");
        stopped_and_drained(&f, &p);
        let p2 = p.clone();
        assert_eq!(bounded(move || p2.prepare_now()), Err(SpareError::Stopped));
        assert_eq!(f.failures(), 0);
    }
}
