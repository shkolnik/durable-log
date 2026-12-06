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
//!   `Clock::sleep_until`. So the caller sleeps on its kick (far deadline), and a scoped helper thread waits on
//!   `changed` and kicks the caller's kick when a spare is ready, the disk is full or the preparer stops. The helper
//!   borrows the kick and is joined before `wait_ready` returns. No polling.

use std::collections::VecDeque;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::clock::{Clock, Kick, Wake};
use crate::env::Env;
use crate::error::FailCause;
use crate::failpoint::{FailPoints, hit};
use crate::format::header::{HEADER_LEN, SegmentHeader, SegmentKind};
use crate::format::names::{segment_name, temp_name};
use crate::storage::{OpenMode, Storage, StorageFile};

/// A ready segment: header written, zero-filled to `size`, synced, renamed and its directory synced.
pub(crate) struct Spare {
    pub id: u64,
    pub file: Arc<dyn StorageFile>,
    pub size: u64,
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
}

/// Guarded by `PrepShared::state`.
struct PrepState {
    ready: VecDeque<Spare>,
    disk_full: bool,
    /// Set by `stop`, and by the thread as it exits for any reason.
    stopped: bool,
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

    fn mark_stopped(&self) {
        lock(&self.state).stopped = true;
        self.changed.notify_all();
        self.work.kick();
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
    /// The thread body. Returns on stop or on a failure it has reported.
    fn run(&self, mut next_id: u64) {
        let clock = &self.shared.clock;
        let mut backoff = BACKOFF_START;
        loop {
            {
                let state = lock(&self.shared.state);
                if state.stopped {
                    return;
                }
                if state.ready.len() >= self.spares {
                    drop(state);
                    clock.sleep_until(clock.now() + FAR, &self.shared.work);
                    continue;
                }
            }
            let mut created = false;
            let mut renamed = false;
            match self.make(next_id, &mut created, &mut renamed) {
                Ok(spare) => {
                    let mut state = lock(&self.shared.state);
                    state.ready.push_back(spare);
                    state.disk_full = false;
                    drop(state);
                    self.shared.changed.notify_all();
                    next_id += 1;
                    backoff = BACKOFF_START;
                }
                Err(PrepError::Stopped) => {
                    // Best effort: the thread is going away and recovery removes stray temp files.
                    let _ = self.shared.storage.remove_file(&self.shared.dir.join(temp_name(next_id)));
                    return;
                }
                Err(PrepError::Io(_, _, e)) if is_full(&e) => {
                    if let Err(cause) = self.clean_up(next_id, created, renamed) {
                        (self.on_failure)(cause);
                        return;
                    }
                    lock(&self.shared.state).disk_full = true;
                    self.shared.changed.notify_all();
                    let deadline = clock.now() + backoff;
                    loop {
                        if self.shared.stopped() {
                            return;
                        }
                        if clock.sleep_until(deadline, &self.shared.work) == Wake::Deadline {
                            break;
                        }
                    }
                    backoff = (backoff * 2).min(BACKOFF_MAX);
                }
                Err(PrepError::Io(what, path, e)) => {
                    (self.on_failure)(FailCause {
                        what: format!("preparer: {what}"),
                        path: Some(path),
                        source: Some(e),
                    });
                    return;
                }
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

    /// Makes one spare. `created` and `renamed` tell the caller what to clean up.
    fn make(&self, id: u64, created: &mut bool, renamed: &mut bool) -> Result<Spare, PrepError> {
        let storage = &self.shared.storage;
        let dir = &self.shared.dir;
        let tmp = dir.join(temp_name(id));
        let seg = dir.join(segment_name(id));
        let file = storage.open(&tmp, OpenMode::CreateNew).map_err(io_err("create", &tmp))?;
        *created = true;
        self.fill(&*file, id, &tmp)?;
        hit(&self.failpoints, "preparer.after_fill").map_err(io_err("fill", &tmp))?;
        file.sync_data().map_err(io_err("sync", &tmp))?;
        hit(&self.failpoints, "preparer.after_sync").map_err(io_err("sync", &tmp))?;
        storage.rename(&tmp, &seg).map_err(io_err("rename", &tmp))?;
        *renamed = true;
        hit(&self.failpoints, "preparer.after_rename").map_err(io_err("rename", &seg))?;
        storage.sync_dir(dir).map_err(io_err("directory sync", dir))?;
        Ok(Spare { id, file, size: self.size })
    }

    /// Writes the spare header and zeros up to `size`, syncing every `SYNC_EVERY` bytes.
    fn fill(&self, file: &dyn StorageFile, id: u64, path: &Path) -> Result<(), PrepError> {
        debug_assert!(self.size >= HEADER_LEN, "segment smaller than its header");
        let header = SegmentHeader { kind: self.kind, id, salt: self.salt, activation: None }.encode();
        let mut buf = vec![0u8; CHUNK.min(self.size) as usize];
        let head = header.len().min(buf.len());
        buf[..head].copy_from_slice(&header[..head]);
        let mut offset = 0u64;
        let mut unsynced = 0u64;
        while offset < self.size {
            if self.shared.stopped() {
                return Err(PrepError::Stopped);
            }
            let len = CHUNK.min(self.size - offset) as usize;
            file.write_all_at(&buf[..len], offset).map_err(io_err("fill", path))?;
            if offset == 0 {
                // Only the first chunk carries the header.
                buf[..head].fill(0);
            }
            offset += len as u64;
            unsynced += len as u64;
            if unsynced >= SYNC_EVERY && offset < self.size {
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
    /// directory of this kind's segments.
    ///
    /// A panic in the thread also goes to `on_failure`. On any exit the thread marks the preparer stopped after
    /// calling `on_failure`, so a blocked `take` returns `Stopped` and finds the cause already reported.
    // The arguments mirror the plan's signature; a settings struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        env: &Env,
        dir: &Path,
        kind: SegmentKind,
        salt: u64,
        next_id: u64,
        size: u64,
        spares: usize,
        on_failure: Arc<dyn Fn(FailCause) + Send + Sync>,
    ) -> Preparer {
        let shared = Arc::new(PrepShared {
            state: Mutex::new(PrepState { ready: VecDeque::new(), disk_full: false, stopped: false }),
            changed: Condvar::new(),
            work: Kick::new(),
            clock: env.clock.clone(),
            storage: env.storage.clone(),
            dir: dir.to_path_buf(),
        });
        let job = Job {
            shared: shared.clone(),
            failpoints: env.failpoints.clone(),
            kind,
            salt,
            size,
            spares: spares.max(1),
            on_failure,
        };
        let threads = env.threads.clone();
        let clock = env.clock.clone();
        let handle = std::thread::Builder::new()
            .name("durable-log-preparer".into())
            .spawn(move || {
                let _guard = threads.enter(clock);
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
    /// waits, with a far deadline). A scoped helper thread waits on the preparer's condvar and kicks `kick` when
    /// there is an outcome. A ready spare, a stop or a full disk is reported even if `kick` also fired. `Kicked`
    /// can be spurious: if the helper's kick races a caller kick, one stays pending for the next wait.
    pub fn wait_ready(&self, kick: &Kick) -> ReadyWait {
        let shared = &*self.shared;
        if let Some(outcome) = PrepShared::outcome(&lock(&shared.state)) {
            return outcome;
        }
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut state = lock(&shared.state);
                while PrepShared::outcome(&state).is_none() && !done.load(Ordering::SeqCst) {
                    state = shared.changed.wait(state).unwrap_or_else(|e| e.into_inner());
                }
                if !done.load(Ordering::SeqCst) {
                    kick.kick();
                }
            });
            loop {
                let deadline = shared.clock.now() + FAR;
                if shared.clock.sleep_until(deadline, kick) == Wake::Kicked
                    || PrepShared::outcome(&lock(&shared.state)).is_some()
                {
                    break;
                }
            }
            // Under the lock, so the helper either sees `done` or is already waiting and gets the notify.
            let state = lock(&shared.state);
            done.store(true, Ordering::SeqCst);
            drop(state);
            shared.changed.notify_all();
        });
        PrepShared::outcome(&lock(&shared.state)).unwrap_or(ReadyWait::Kicked)
    }

    /// Set on ENOSPC; cleared when a spare of this kind is queued.
    pub fn disk_full(&self) -> bool {
        lock(&self.shared.state).disk_full
    }

    /// Removes the spare's file (G5: cancelled dedicated segments). Best effort: a spare left behind is never
    /// activated, so it holds no records.
    pub fn discard(&self, spare: Spare) {
        let path = self.shared.dir.join(segment_name(spare.id));
        drop(spare);
        let _ = self.shared.storage.remove_file(&path);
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
                next_id,
                size,
                spares,
                on_failure,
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
        let want = SegmentHeader { kind: SegmentKind::Main, id, salt: SALT, activation: None };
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
