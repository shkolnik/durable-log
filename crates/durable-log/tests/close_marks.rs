#![cfg(feature = "fault-injection")]
//! The close mark (spec 5.2 and 12; plan v0.2 gate 2, unit B): it is the last frame of its run, never the opening
//! frame of a segment, and only a disk too full for a short segment leaves a close without it.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{
    ScannedFrame, ScannedKind, all_synced, reaped_request_check, scan_main, trimmed_request_check,
};
use durable_log::{
    Class, Clock, Error, FailAction, Journal, Kick, Options, Position, SimOp, SimStorage, Storage, TestClock, TestEnv,
    Wake,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const MIB: u64 = 1 << 20;
const KIB: usize = 1 << 10;
const DIR: &str = "/j";
/// Room kept at the end of every main segment for internal frames (spec 5.2).
const RESERVED_TAIL: u64 = 192;
/// A revision 2 `Checkpoint` frame.
const CHECKPOINT: u64 = 96;
const HEADER: u64 = 64;

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + HANG;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

/// Waits until a thread is parked at the `Hold` point `name`; the deadline only turns a hang into a failure.
fn held(env: &TestEnv, name: &'static str) {
    let fp = env.failpoints.clone();
    bounded(move || fp.wait_until_held(name));
}

/// Polls `f` once with a waker that does nothing: `Pending` shows it ran up to a wait and waits there.
fn poll_once<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

fn frame_bytes(payload: usize) -> u64 {
    (28 + payload as u64).div_ceil(8) * 8
}

fn small_segments() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB as usize;
    o
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

/// Opens a new journal; `arm` runs on the test env first.
fn open_armed(seed: u64, options: Options, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (env, sim, clock) = TestEnv::sim(seed);
    arm(&env);
    let journal = Journal::open_with(DIR, options, &env).expect("open");
    Fx { env, sim, clock, rt: rt(), journal: Some(journal) }
}

impl Fx {
    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, bytes: Vec<u8>) -> Position {
        self.block(self.j().append(bytes, Class::Durable)).expect("append")
    }

    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// Fills the data area of the active segment exactly: the last record ends `RESERVED_TAIL` before its end.
    fn fill_data_area(&self) -> Position {
        let frames = self.frames();
        let last = frames.last().unwrap();
        let segment = last.segment;
        let size = self.sim.read_cache(&seg_path(segment)).unwrap().len() as u64;
        let mut rem = size - RESERVED_TAIL - (last.offset + frame_bytes(last.payload.len()));
        while rem > frame_bytes(300 * KIB) + 1024 {
            self.append(vec![1; 300 * KIB]);
            rem -= frame_bytes(300 * KIB);
        }
        let p = self.append(vec![2; (rem - 28) as usize]);
        let frames = self.frames();
        let f = frames.last().unwrap();
        assert_eq!((f.segment, f.offset + frame_bytes(f.payload.len())), (segment, size - RESERVED_TAIL));
        p
    }

    /// Closes the journal and waits for every thread to exit.
    fn close(mut self) -> durable_log::Result<()> {
        let journal = self.journal.take().expect("open");
        let result = self.block(journal.close());
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
        result
    }
}

fn is_mark(f: &ScannedFrame) -> bool {
    f.kind == ScannedKind::Checkpoint && f.seq == 1
}

/// The close mark is the last frame, and every byte of its segment after it is zero.
fn assert_mark_is_last(storage: &SimStorage, what: &str) {
    let frames = scan_main(storage, dir()).unwrap();
    let mark = frames.last().unwrap_or_else(|| panic!("{what}: no frame"));
    assert!(is_mark(mark), "{what}: the last frame is not the close mark: {mark:?}");
    let bytes = storage.read_cache(&seg_path(mark.segment)).unwrap();
    let end = (mark.offset + frame_bytes(mark.payload.len())) as usize;
    assert!(bytes[end..].iter().all(|&b| b == 0), "{what}: a byte after the close mark is not zero");
    let later = storage.list(&dir().join("main")).unwrap();
    for name in later {
        let id: u64 = name.trim_end_matches(".seg").parse().unwrap_or(0);
        if id > mark.segment {
            let bytes = storage.read_cache(&seg_path(id)).unwrap();
            assert!(bytes[32..48].iter().all(|&b| b == 0), "{what}: segment {id} after the mark is activated");
        }
    }
}

/// A clock that parks the reaper thread once, in the first `now` it calls while `armed` is set, until `gate` is
/// cleared. The reaper calls `now` at the top of its pass, after it looked at the lifecycle, so a pass that started
/// while the journal was open can be made to send its request at a chosen moment.
struct GatedClock {
    inner: Arc<TestClock>,
    armed: AtomicBool,
    gate: AtomicBool,
    parked: AtomicUsize,
    lock: Mutex<()>,
    cv: Condvar,
}

impl Clock for GatedClock {
    fn wall_nanos(&self) -> i64 {
        self.inner.wall_nanos()
    }
    fn now(&self) -> Duration {
        if thread::current().name() == Some("durable-log-reaper") && self.armed.swap(false, Ordering::SeqCst) {
            let mut g = self.lock.lock().unwrap();
            self.parked.fetch_add(1, Ordering::SeqCst);
            self.cv.notify_all();
            while self.gate.load(Ordering::SeqCst) {
                g = self.cv.wait(g).unwrap();
            }
        }
        self.inner.now()
    }
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake {
        self.inner.sleep_until(deadline, kick)
    }
    fn thread_done(&self) {
        self.inner.thread_done()
    }
}

impl GatedClock {
    fn open_gate(&self) {
        let _g = self.lock.lock().unwrap();
        self.gate.store(false, Ordering::SeqCst);
        self.cv.notify_all();
    }
}

/// Reap segment ids on disk.
fn reap_files(sim: &SimStorage) -> Vec<String> {
    let mut names = sim.list(&dir().join("reap")).unwrap();
    names.sort();
    names
}

/// A reaper pass that started while the journal was open sends its `Reaped` request while the writer is held at
/// `point` inside the close. Returns the frames after the close and whether reap files were unlinked.
fn reaper_race(seed: u64, point: &'static str) -> (Vec<ScannedFrame>, bool) {
    let mut o = small_segments();
    o.reap_ttl = Some(Duration::from_secs(3600));
    o.reap_interval = Duration::from_secs(1);
    o.reap_segment_size = 256 * KIB as u64;
    let (mut env, sim, clock) = TestEnv::sim(seed);
    let gated = Arc::new(GatedClock {
        inner: clock.clone(),
        armed: AtomicBool::new(false),
        gate: AtomicBool::new(true),
        parked: AtomicUsize::new(0),
        lock: Mutex::new(()),
        cv: Condvar::new(),
    });
    env.clock = gated.clone();
    let journal = Journal::open_with(DIR, o, &env).expect("open");
    let mut fx = Fx { env, sim, clock, rt: rt(), journal: Some(journal) };
    for i in 0..30u8 {
        let class = if i % 3 == 0 { Class::Durable } else { Class::Reapable };
        fx.block(fx.j().append(vec![i; 100], class)).unwrap();
    }
    // Every thread that sleeps on the clock is parked: sync, reaper and the two preparers.
    wait_for("the clock threads to park", || fx.clock.sleepers() == 4);
    // The reaper wakes, starts its pass and parks in the clock; `advance` returns once it parks again.
    gated.armed.store(true, Ordering::SeqCst);
    let clock = fx.clock.clone();
    let advance = thread::spawn(move || clock.advance(Duration::from_secs(4 * 3600)));
    wait_for("the reaper to park in its pass", || gated.parked.load(Ordering::SeqCst) == 1);
    wait_for("the tick's sync", || all_synced(fx.j()) && fx.clock.sleepers() == 3);
    let reap_before = reap_files(&fx.sim);
    fx.env.failpoints.set(point, FailAction::Hold, 0);
    let pending = reaped_request_check(fx.j());
    let j = fx.journal.take().unwrap();
    let closing = fx.rt.spawn(async move { j.close().await });
    held(&fx.env, point);
    // The reaper goes on: its `Reaped` request waits in the slot while the writer is held.
    gated.open_gate();
    wait_for("the reaper's request", &pending);
    fx.env.failpoints.release(point);
    fx.block(closing).unwrap().expect("close");
    let threads = fx.env.threads.clone();
    bounded(move || threads.wait_all_exited());
    bounded(move || advance.join().unwrap());
    let unlinked = reap_files(&fx.sim) != reap_before;
    let frames = fx.frames();
    fx.journal = None;
    (frames, unlinked)
}

/// A trim through segment 1 sends its `Trimmed` request while the writer is held at `point` inside the close.
/// Returns the frames after the close, the trim's result and whether segment 1 is still there.
fn trim_race(
    seed: u64,
    point: &'static str,
) -> (Vec<ScannedFrame>, durable_log::Result<durable_log::TrimReport>, bool) {
    let mut fx = open_armed(seed, small_segments(), |_| {});
    while fx.frames().last().unwrap().segment < 3 {
        fx.append(vec![1; 300 * KIB]);
    }
    let last = fx.append(vec![2; 100]);
    fx.block(fx.j().wait_durable(last)).unwrap();
    let first2 = fx.frames().into_iter().find(|f| f.segment == 2 && f.kind == ScannedKind::Record).unwrap();
    let p = Position::from_parts(first2.generation, first2.seq);
    fx.env.failpoints.set(point, FailAction::Hold, 0);
    let j = fx.journal.take().unwrap();
    let trimmer = j.clone();
    let pending = trimmed_request_check(&j);
    let closing = fx.rt.spawn(async move { j.close().await });
    held(&fx.env, point);
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(trimmer.trim_before(p));
    });
    wait_for("the trim's request", &pending);
    fx.env.failpoints.release(point);
    let trimmed = rx.recv_timeout(HANG).expect("the trim hung");
    fx.block(closing).unwrap().expect("close");
    let threads = fx.env.threads.clone();
    bounded(move || threads.wait_all_exited());
    let kept = fx.sim.exists(&seg_path(1)).unwrap();
    (fx.frames(), trimmed, kept)
}

/// Spec 12: the close mark is the last write of its run. A `Reaped` or `Trimmed` request waiting when the writer
/// serves the close is written before the mark; one that comes after the mark gets `Closed`, unlinks nothing, and
/// the writer exits.
#[test]
fn nothing_is_written_after_the_close_mark() {
    // A plain close: the mark is the last non-zero byte of its segment, in the cache and on the disk model.
    let fx = open_armed(1, small_segments(), |_| {});
    for i in 0..20u8 {
        fx.append(vec![i; 1000]);
    }
    let sim = fx.sim.clone();
    fx.close().unwrap();
    assert_mark_is_last(&sim, "cache");
    assert_mark_is_last(&sim.disk_snapshot(), "disk");

    // Held before the mark: the waiting `Reaped` frame goes first.
    let (frames, unlinked) = reaper_race(2, "close.before_mark");
    let n = frames.len();
    assert!(is_mark(&frames[n - 1]), "the last frame is not the mark: {:?}", frames[n - 1]);
    assert_eq!(frames[n - 2].kind, ScannedKind::Reaped, "the Reaped frame is not in front of the mark");
    assert!(unlinked, "the Reaped frame was written and synced, so its files go");

    // Held after the mark: the pass gets `Closed` and unlinks nothing.
    let (frames, unlinked) = reaper_race(3, "close.after_mark");
    assert!(is_mark(frames.last().unwrap()), "a frame follows the mark: {:?}", frames.last());
    assert!(frames.iter().all(|f| f.kind != ScannedKind::Reaped), "a Reaped frame was written");
    assert!(!unlinked, "the reaper unlinked files after the mark");

    // The trim half. Held before the mark: the waiting `Trimmed` frame goes first, and the trim completes.
    let (frames, trimmed, kept) = trim_race(8, "close.before_mark");
    let n = frames.len();
    assert!(is_mark(&frames[n - 1]), "the last frame is not the mark: {:?}", frames[n - 1]);
    assert_eq!(frames[n - 2].kind, ScannedKind::Trimmed, "the Trimmed frame is not in front of the mark");
    assert_eq!(trimmed.expect("the trim").segments_removed, 1);
    assert!(!kept, "segment 1 is still there");

    // Held after the mark: the trim gets `Closed` and unlinks nothing.
    let (frames, trimmed, kept) = trim_race(9, "close.after_mark");
    assert!(is_mark(frames.last().unwrap()), "a frame follows the mark: {:?}", frames.last());
    assert!(frames.iter().all(|f| f.kind != ScannedKind::Trimmed), "a Trimmed frame was written");
    assert!(matches!(trimmed, Err(Error::Closed)), "{trimmed:?}");
    assert!(kept, "the trim unlinked a segment after the mark");
}

/// Spec 5.2: the close mark is never the opening frame of a segment. With a spare ready it is the second frame of the
/// next segment. Without one, and without room in the reserve, `close` waits for a short segment and the mark is
/// its second frame.
#[test]
fn clean_close_at_a_segment_end_rolls_the_mark() {
    let fx = open_armed(4, small_segments(), |_| {});
    wait_for("spare 2", || fx.sim.exists(&seg_path(2)).unwrap());
    fx.fill_data_area();
    let sim = fx.sim.clone();
    fx.close().unwrap();
    let frames = scan_main(&*sim, dir()).unwrap();
    let seg2: Vec<(u64, ScannedKind, u64)> =
        frames.iter().filter(|f| f.segment == 2).map(|f| (f.offset, f.kind, f.seq)).collect();
    assert_eq!(seg2, vec![(HEADER, ScannedKind::Checkpoint, 0), (HEADER + CHECKPOINT, ScannedKind::Checkpoint, 1)]);
    assert_mark_is_last(&sim, "cache");
    assert_mark_is_last(&sim.disk_snapshot(), "disk");

    // No spare: spare 2's fill fails on a full disk. A barrier's `Checkpoint` takes the reserve's `Checkpoint` part,
    // so the mark needs a short segment (unit C's `request_short`).
    // R8: the open takes no spare from the preparer, so its first fill is spare 2.
    let fx = open_armed(5, small_segments(), |env| env.failpoints.set("preparer.after_fill", FailAction::Hold, 0));
    held(&fx.env, "preparer.after_fill");
    fx.sim.fail_next(SimOp::SyncData, "00000000000000000002.seg.tmp", std::io::ErrorKind::StorageFull);
    fx.env.failpoints.release("preparer.after_fill");
    let last = fx.fill_data_area();
    fx.block(fx.j().wait_durable(last)).unwrap();
    let tail = fx.frames().last().unwrap().clone();
    assert_eq!((tail.segment, tail.offset, tail.kind), (1, MIB - RESERVED_TAIL, ScannedKind::Checkpoint));
    assert!(!fx.sim.exists(&seg_path(2)).unwrap(), "spare 2 was made");
    // R8: the new journal's segment 1 was a short segment too; count the close's alone.
    let shorts = fx.env.failpoints.hits("open.short.after_rename");
    fx.env.failpoints.set("open.short.after_rename", FailAction::Hold, 0);
    let mut fx = fx;
    let j = fx.journal.take().unwrap();
    // Polled once: the close starts (the writer asks for the short segment) and waits for the threads.
    let mut closing = Box::pin(j.close());
    assert!(poll_once(closing.as_mut()).is_pending(), "close returned before its mark's short segment was made");
    held(&fx.env, "open.short.after_rename");
    assert!(poll_once(closing.as_mut()).is_pending(), "close returned before its mark's short segment was made");
    fx.env.failpoints.release("open.short.after_rename");
    fx.block(closing).expect("close");
    let threads = fx.env.threads.clone();
    bounded(move || threads.wait_all_exited());
    assert_eq!(fx.env.failpoints.hits("open.short.after_rename"), shorts + 1);
    let frames = fx.frames();
    let seg2: Vec<(u64, ScannedKind, u64)> =
        frames.iter().filter(|f| f.segment == 2).map(|f| (f.offset, f.kind, f.seq)).collect();
    assert_eq!(seg2, vec![(HEADER, ScannedKind::Checkpoint, 0), (HEADER + CHECKPOINT, ScannedKind::Checkpoint, 1)]);
    assert_mark_is_last(&fx.sim, "cache");
    assert_mark_is_last(&fx.sim.disk_snapshot(), "disk");
}

/// Spec 5.2: a disk too full for a short segment leaves the close without its mark; `close` still returns `Ok`.
#[test]
fn close_on_a_full_disk_without_room_leaves_no_mark() {
    // R8: the open takes no spare from the preparer, so its first fill is spare 2.
    let fx = open_armed(6, small_segments(), |env| env.failpoints.set("preparer.after_fill", FailAction::Hold, 0));
    held(&fx.env, "preparer.after_fill");
    fx.sim.fail_while(SimOp::Rename, "main/", std::io::ErrorKind::StorageFull);
    fx.env.failpoints.release("preparer.after_fill");
    let last = fx.fill_data_area();
    fx.block(fx.j().wait_durable(last)).unwrap();
    let tail = fx.frames().last().unwrap().clone();
    assert_eq!((tail.segment, tail.offset, tail.kind), (1, MIB - RESERVED_TAIL, ScannedKind::Checkpoint));
    let sim = fx.sim.clone();
    fx.close().expect("close on a full disk");
    let frames = scan_main(&*sim, dir()).unwrap();
    assert!(frames.iter().all(|f| !is_mark(f)), "a close mark was written");
    assert_eq!(frames.last().unwrap().offset, tail.offset, "a frame was written after the reserve's Checkpoint");
    sim.clear_faults();
}

/// Spec 12: a journal that failed writes no close mark.
#[test]
fn failed_journal_close_leaves_no_mark() {
    let fx = open_armed(7, Options::default(), |_| {});
    let p = fx.append(vec![1; 100]);
    fx.sim.fail_next(SimOp::SyncData, "00000000000000000001.seg", std::io::ErrorKind::Other);
    assert!(matches!(fx.block(fx.j().wait_durable(p)), Err(Error::Failed(_))));
    let sim = fx.sim.clone();
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
    let frames = scan_main(&*sim, dir()).unwrap();
    assert!(frames.iter().all(|f| !is_mark(f)), "a failed journal wrote a close mark");
}

/// The temporary files in the main directory.
fn main_tmp_files(sim: &SimStorage) -> Vec<String> {
    sim.list(&dir().join("main")).unwrap().into_iter().filter(|n| n.ends_with(".tmp")).collect()
}

/// A power loss, then an open: `(opened_clean, generation)`. The open removes every temporary file.
fn power_loss_and_reopen(sim: &Arc<SimStorage>, env: &TestEnv, seed: u64) -> (bool, u64) {
    sim.power_loss(seed);
    let env = env.after_crash(sim);
    let journal = Journal::open_with(DIR, small_segments(), &env).expect("reopen");
    let info = journal.info();
    // The new run's preparer makes its own spare under the same temporary name: wait until it is renamed.
    wait_for("a ready spare", || journal.info().main_spares_ready >= 1);
    assert!(main_tmp_files(sim).is_empty(), "the open left {:?}", main_tmp_files(sim));
    let rt = rt();
    rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("hung") }).expect("close");
    let threads = env.threads.clone();
    bounded(move || threads.wait_all_exited());
    (info.opened_clean, info.generation.get())
}

/// Spec 12, gate 2 decision: a preparer that fails after the writer committed to the close mark does not fail the
/// journal, because every record is certified by then. `close` returns `Ok`; the next open is clean, keeps the
/// generation and removes the preparer's temporary file.
#[test]
fn preparer_failure_after_the_mark_does_not_fail_the_close() {
    let mut fx = open_armed(40, small_segments(), |env| env.failpoints.set("preparer.after_sync", FailAction::Hold, 0));
    held(&fx.env, "preparer.after_sync");
    fx.append(vec![1; 100]);
    // Spare 2's rename fails when the preparer goes on.
    fx.sim.fail_next(SimOp::Rename, "main/", std::io::ErrorKind::Other);
    let j = fx.journal.take().unwrap();
    let closing = fx.rt.spawn(async move { j.close().await });
    let sim = fx.sim.clone();
    wait_for("the close mark on disk", || scan_main(&*sim.disk_snapshot(), dir()).unwrap().iter().any(is_mark));
    fx.env.failpoints.release("preparer.after_sync");
    fx.block(closing).unwrap().expect("a preparer failure after the mark fails the close");
    let threads = fx.env.threads.clone();
    bounded(move || threads.wait_all_exited());
    assert_eq!(main_tmp_files(&fx.sim).len(), 1, "the failed spare's temporary file stays until the next open");
    assert_mark_is_last(&fx.sim.disk_snapshot(), "disk");
    assert_eq!(power_loss_and_reopen(&fx.sim, &fx.env, 40), (true, 1));
}

/// Spec 12: a preparer failure before the close mark stays the journal's failure. `close` returns it, no mark is
/// written, and the next open is a crash open with a new generation.
#[test]
fn preparer_failure_before_the_mark_fails_the_close() {
    let fx = open_armed(41, small_segments(), |env| env.failpoints.set("preparer.after_sync", FailAction::Hold, 0));
    held(&fx.env, "preparer.after_sync");
    fx.append(vec![1; 100]);
    fx.sim.fail_next(SimOp::Rename, "main/", std::io::ErrorKind::Other);
    fx.env.failpoints.release("preparer.after_sync");
    wait_for("the journal to fail", || fx.block(fx.j().append(vec![2; 8], Class::Durable)).is_err());
    let (sim, env) = (fx.sim.clone(), fx.env.clone());
    let closed = fx.close();
    assert!(matches!(&closed, Err(Error::Failed(c)) if c.what.contains("rename")), "{closed:?}");
    assert!(scan_main(&*sim, dir()).unwrap().iter().all(|f| !is_mark(f)), "a failed journal wrote a close mark");
    assert_eq!(power_loss_and_reopen(&sim, &env, 41), (false, 2));
}
