#![cfg(feature = "fault-injection")]
//! Retention in recovery (plan v0.2 gate 3, unit B; spec 8.3 to 8.5, 8.8, C8, 10 and 14): the walk start, the gap
//! rule, the trim floor from the walked frames only, the trim leftovers unlinked after the open's own sync, and the
//! inspector's report.
//!
//! Two ways to make a trimmed state. Tests named `hand_*`, and the tests that say so, build it by hand on a stopped
//! journal: a `Trimmed` frame written at the end of the valid prefix (`TestFrame::Trimmed`), synced or not, and files
//! unlinked with or without a directory sync. That is exactly what a trim leaves at its crash points, so they check
//! recovery without the trim call. The other tests call `trim_before` or `trim_older_than`.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{
    ScannedFrame, ScannedKind, TestFrame, all_synced, overwrite_main_frame, scan_main, set_trimmed_through,
    trimmed_request_check,
};
use durable_log::{
    Class, Crash, Error, FailAction, Journal, Limits, OpenMode, Options, Position, SimOp, SimStorage, Start, Storage,
    TestClock, TestEnv, TrimReport, UnlinkLoss, inspect_with,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const DIR: &str = "/j";
/// A segment header.
const HEADER: u64 = 64;
/// Three of these fill a 1 MiB segment.
const BIG: usize = 300 * KIB;
const MINUTE: Duration = Duration::from_secs(60);

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn reap_path(id: u64) -> PathBuf {
    dir().join("reap").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn pos(generation: u64, seq: u64) -> Position {
    format!("g{generation}.{seq}").parse().unwrap()
}

fn seq_of(p: Position) -> u64 {
    u64::from_be_bytes(p.encode()[9..17].try_into().unwrap())
}

/// The length of a frame with a `len`-byte payload.
fn frame_len(len: usize) -> u64 {
    (28 + len as u64).next_multiple_of(8)
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// 1 MiB segments, 64 KiB short segments (`create`), records up to 512 KiB.
fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    o
}

fn options_ttl() -> Options {
    let mut o = options();
    o.reap_segment_size = 256 << 10;
    o.reap_ttl = Some(MINUTE);
    o.reap_interval = Duration::from_secs(1);
    o
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + HANG;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

/// One journal directory on simulated storage across opens and crashes.
struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
    options: Options,
}

/// A new journal with 64 KiB short segments. `arm` runs on the test env before the open.
fn create_with(seed: u64, options: Options, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (mut env, sim, clock) = TestEnv::sim(seed);
    env.short_segment = Some(64 * KIB as u64);
    arm(&env);
    let journal = Journal::open_with(DIR, options.clone(), &env).expect("create");
    Fx { env, sim, clock, rt: rt(), journal: Some(journal), options }
}

fn create(seed: u64) -> Fx {
    create_with(seed, options(), |_| {})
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

    fn append_durable(&self, bytes: Vec<u8>) -> Position {
        self.block(self.j().append_durable(bytes, Class::Durable)).expect("append_durable")
    }

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    fn close(&mut self) {
        let journal = self.journal.take().expect("open");
        self.block(journal.close()).expect("close");
        self.wait_threads();
    }

    /// A process kill: the page cache survives, dirty. `release` names held failure points to let go after it.
    fn kill(&mut self, release: &[&str]) {
        self.sim.kill();
        for name in release {
            self.env.failpoints.release(name);
        }
        self.journal = None;
        self.wait_threads();
    }

    fn power_loss(&mut self, seed: u64, release: &[&str]) {
        self.power_loss_with(seed, UnlinkLoss::Prefix, release);
    }

    fn power_loss_with(&mut self, seed: u64, unlinks: UnlinkLoss, release: &[&str]) {
        self.sim.power_loss_with(seed, unlinks);
        for name in release {
            self.env.failpoints.release(name);
        }
        self.journal = None;
        self.wait_threads();
    }

    /// Reopens with a fresh storage session (the old one may have died with a crash).
    fn reopen(&mut self) -> durable_log::Result<()> {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, self.options.clone(), &self.env)?);
        Ok(())
    }

    fn first_kept(&self) -> Option<Position> {
        self.j().info().first_kept
    }

    /// Every valid main frame in the page cache.
    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// The main segment ids that exist.
    fn ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self
            .sim
            .list(&dir().join("main"))
            .unwrap()
            .iter()
            .filter_map(|n| n.strip_suffix(".seg")?.parse().ok())
            .collect();
        ids.sort_unstable();
        ids
    }

    fn exists(&self, id: u64) -> bool {
        self.sim.exists(&seg_path(id)).unwrap()
    }

    /// The highest segment a record frame is in.
    fn record_segment(&self) -> u64 {
        self.frames().iter().filter(|f| f.kind == ScannedKind::Record).map(|f| f.segment).max().unwrap_or(0)
    }

    /// Appends 300 KiB records until one lands in segment `seg`. `durable`: each waits for its barrier, so every
    /// opening frame certifies the end of the segment before it.
    fn fill_to_segment(&self, seg: u64, durable: bool) -> Vec<Position> {
        let mut out = Vec::new();
        while self.record_segment() < seg {
            let bytes = vec![out.len() as u8; BIG];
            out.push(if durable { self.append_durable(bytes) } else { self.append(bytes) });
        }
        assert_eq!(self.record_segment(), seg, "the records went past segment {seg}");
        out
    }

    /// The generation and first seq in segment `id`'s header: the first position it can hold.
    fn first_pos(&self, id: u64) -> Position {
        let b = self.sim.read_cache(&seg_path(id)).expect("the segment exists");
        pos(u64_at(&b, 32), u64_at(&b, 40))
    }

    /// The certified segment the opening frame of segment `id` names: W, if `id` is the last activated one.
    fn opening_cert_segment(&self, id: u64) -> u64 {
        let f = self.frames().into_iter().find(|f| f.segment == id && f.offset == HEADER).expect("an opening frame");
        assert!(matches!(f.kind, ScannedKind::Checkpoint | ScannedKind::GenerationStart), "{f:?}");
        u64_at(&f.payload, 16)
    }

    /// The last valid frame in the page cache: the end of the valid prefix on a stopped journal.
    fn last_frame(&self) -> ScannedFrame {
        self.frames().pop().expect("a frame")
    }

    /// On a stopped journal: writes `Trimmed { through }` at the end of the valid prefix in the page cache, as a
    /// trim's frame that was written; `sync` makes it durable, as a trim's sync does. Returns `(segment, offset)`.
    fn hand_trimmed_frame(&self, through: u64, sync: bool) -> (u64, u64) {
        self.hand_trimmed_frame_after(self.last_frame(), through, sync)
    }

    /// `hand_trimmed_frame`, after the last frame of segment `seg`, which a later segment follows: the frame is
    /// written, then the writer rolled over.
    fn hand_trimmed_frame_in(&self, seg: u64, through: u64, sync: bool) -> (u64, u64) {
        let last = self.frames().into_iter().rfind(|f| f.segment == seg).expect("a frame");
        self.hand_trimmed_frame_after(last, through, sync)
    }

    fn hand_trimmed_frame_after(&self, last: ScannedFrame, through: u64, sync: bool) -> (u64, u64) {
        let at = last.offset + frame_len(last.payload.len());
        let frame = TestFrame::Trimmed { generation: last.generation, through };
        overwrite_main_frame(&*self.sim, dir(), last.segment, at, frame).unwrap();
        if sync {
            self.sim.open(&seg_path(last.segment), OpenMode::ReadWrite).unwrap().sync_data().unwrap();
        }
        (last.segment, at)
    }

    /// On a stopped journal: unlinks main segments `ids`, lowest first, as a trim does; `sync` fsyncs `main/` after.
    fn hand_unlink(&self, ids: impl IntoIterator<Item = u64>, sync: bool) {
        for id in ids {
            self.sim.remove_file(&seg_path(id)).unwrap();
        }
        if sync {
            self.sim.sync_dir(&dir().join("main")).unwrap();
        }
    }

    /// Writes `bytes` at `offset` of `path` in the page cache.
    fn forge(&self, path: &Path, offset: u64, bytes: &[u8]) {
        self.sim.open(path, OpenMode::ReadWrite).unwrap().write_all_at(bytes, offset).unwrap();
    }

    /// Starts `trim_before(p)` on its own thread.
    fn trim_before_bg(&self, p: Position) -> thread::JoinHandle<durable_log::Result<TrimReport>> {
        let j = self.j().clone();
        thread::spawn(move || j.trim_before(p))
    }

    /// Waits until no sync pass has work left: every byte written is synced. Call it before holding
    /// `sync.after_capture` to keep a later frame unsynced. A pass that is past that point when the hold is set (the
    /// writer kicks one after every internal frame, a barrier's `Checkpoint` included) would otherwise sync the
    /// whole file, a frame written after its capture included.
    fn sync_idle(&self) {
        let journal = self.j().clone();
        wait_for("no sync work left", move || all_synced(&journal));
    }

    /// Waits until a thread is parked at the `Hold` point `name`.
    fn held(&self, name: &'static str) {
        let failpoints = self.env.failpoints.clone();
        bounded(move || failpoints.wait_until_held(name));
    }

    /// Every record from `Start::Beginning` on, by position.
    fn read_all(&self) -> Vec<Position> {
        let mut out = Vec::new();
        let mut start = Start::Beginning;
        loop {
            let batch = self.j().read(start, Limits::default()).expect("read");
            let Some(last) = batch.records.last().map(|r| r.position) else { break };
            out.extend(batch.records.iter().map(|r| r.position));
            start = Start::After(last);
        }
        out
    }

    /// Main ids at or below `through` that are missing while no `Trimmed` frame on disk covers them.
    fn uncovered_on_disk(&self, ids: &[u64]) -> Vec<u64> {
        let disk = self.sim.disk_snapshot();
        let floor = scan_main(&*disk, dir())
            .unwrap()
            .iter()
            .filter(|f| f.kind == ScannedKind::Trimmed)
            .map(|f| u64_at(&f.payload, 0))
            .max()
            .unwrap_or(0);
        ids.iter().copied().filter(|&id| !disk.exists(&seg_path(id)).unwrap() && id > floor).collect()
    }
}

fn is_corrupt<T>(r: &durable_log::Result<T>) -> bool {
    matches!(r, Err(Error::Corrupt(_)))
}

/// Segments 1 (short) to 6, with records in 2 to 6; the last one barrier-confirmed, so the certified end offset is
/// in segment 6 and a trim may drop 1 to 5. `durable`: every record waits for its barrier.
fn six_segments(seed: u64, durable: bool) -> (Fx, Vec<Position>) {
    let fx = create(seed);
    let mut acked = fx.fill_to_segment(6, durable);
    acked.push(fx.append_durable(vec![0xEE; 100]));
    (fx, acked)
}

// ---------------------------------------------------------------------------------------------------------------
// Crash points of a trim (spec 10).

/// Killed after the marker was synced, before any unlink: the open unlinks the files, and `first_kept` is right.
#[test]
fn crash_between_marker_and_unlink_is_finished_at_open() {
    let (mut fx, _) = six_segments(1, false);
    let first5 = fx.first_pos(5);
    fx.env.failpoints.set("trim.after_sync", FailAction::Hold, 0);
    let trim = fx.trim_before_bg(first5);
    fx.held("trim.after_sync");
    // The preparer may hold a ready spare (segment 7) as well; it is not part of the trim.
    assert!((1..=6).all(|id| fx.exists(id)), "nothing unlinked before the kill: {:?}", fx.ids());
    fx.kill(&["trim.after_sync"]);
    let _ = trim.join().unwrap();
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), Some(first5));
    assert!(fx.ids().iter().all(|&id| id >= 5), "{:?}", fx.ids());
    fx.close();
}

/// By hand: the marker synced, nothing unlinked, a kill.
#[test]
fn hand_crash_between_marker_and_unlink_is_finished_at_open() {
    let (mut fx, acked) = six_segments(2, false);
    let first5 = fx.first_pos(5);
    fx.kill(&[]);
    fx.hand_trimmed_frame(4, true);
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), Some(first5));
    assert!(fx.ids().iter().all(|&id| id >= 5), "{:?}", fx.ids());
    let read = fx.read_all();
    assert_eq!(read.first().copied(), Some(first5));
    assert!(acked.iter().filter(|&&p| seq_of(p) >= seq_of(first5)).all(|p| read.contains(p)));
    fx.close();
}

/// A power loss before the marker's sync: if the frame is gone, nothing was trimmed and every file is there. If a
/// power loss kept the frame anyway, the open finishes the trim.
#[test]
fn power_loss_before_marker_sync_trims_nothing() {
    let mut lost = 0;
    for seed in 0..12 {
        let (mut fx, _) = six_segments(seed, false);
        let first5 = fx.first_pos(5);
        // The writer kicks the sync thread right after the frame (spec 5.4), so the frame is usually synced before
        // the trim reaches `trim.after_frame`. Hold the sync thread after its capture to keep the frame unsynced,
        // once the pass the barrier's `Checkpoint` kicked is done.
        fx.sync_idle();
        fx.env.failpoints.set("sync.after_capture", FailAction::Hold, 0);
        fx.env.failpoints.set("trim.after_frame", FailAction::Hold, 0);
        let trim = fx.trim_before_bg(first5);
        fx.held("trim.after_frame");
        fx.held("sync.after_capture");
        let on_disk = scan_main(&*fx.sim.disk_snapshot(), dir()).unwrap();
        assert!(on_disk.iter().all(|f| f.kind != ScannedKind::Trimmed), "seed {seed}: the frame is not synced");
        fx.power_loss(seed, &["trim.after_frame", "sync.after_capture"]);
        let _ = trim.join().unwrap();
        let kept = fx.frames().iter().any(|f| f.kind == ScannedKind::Trimmed);
        fx.reopen().unwrap();
        if kept {
            assert_eq!(fx.first_kept(), Some(first5), "seed {seed}");
        } else {
            lost += 1;
            assert_eq!(fx.first_kept(), None, "seed {seed}");
            assert!((1..=5).all(|id| fx.exists(id)), "seed {seed}: {:?}", fx.ids());
        }
        fx.close();
    }
    assert!(lost > 0, "no seed lost the frame");
}

/// By hand: the marker written, not synced, then a power loss.
#[test]
fn hand_power_loss_before_marker_sync_trims_nothing() {
    let mut lost = 0;
    for seed in 0..12 {
        let (mut fx, _) = six_segments(seed, false);
        let first5 = fx.first_pos(5);
        fx.kill(&[]);
        fx.hand_trimmed_frame(4, false);
        fx.power_loss(seed, &[]);
        let kept = fx.frames().iter().any(|f| f.kind == ScannedKind::Trimmed);
        fx.reopen().unwrap();
        if kept {
            assert_eq!(fx.first_kept(), Some(first5), "seed {seed}");
        } else {
            lost += 1;
            assert_eq!(fx.first_kept(), None, "seed {seed}");
            assert!((1..=5).all(|id| fx.exists(id)), "seed {seed}: {:?}", fx.ids());
        }
        fx.close();
    }
    assert!(lost > 0, "no seed lost the frame");
}

/// The open after a kill at `trim.after_frame`, cut by a power loss at each of its storage calls. Every later open
/// succeeds, and each segment is still there or covered by a `Trimmed` frame on disk. `state` makes the crashed
/// state on a new fixture.
fn cut_open_at_every_call(what: &str, state: impl Fn(u64) -> Fx) {
    let mut finished = false;
    for n in 1..2000u64 {
        let mut fx = state(n);
        let first5 = fx.first_pos(5);
        fx.sim.crash_at_op(n, Crash::PowerLoss(n));
        let opened = fx.reopen();
        // If the open got past op `n`, disarm the crash: the checks below count as calls too.
        fx.sim.crash_at_op(u64::MAX, Crash::Kill);
        finished = opened.is_ok();
        assert!(!is_corrupt(&opened), "{what}: op {n}: {opened:?}");
        if finished {
            assert_eq!(fx.first_kept(), Some(first5), "{what}: the open finished the trim");
            // The crash may still fire in a thread the open started (a preparer making a spare) before it was
            // disarmed: a power loss just after the open, which `close` then reports.
            let journal = fx.journal.take().unwrap();
            let closed = fx.block(journal.close());
            fx.wait_threads();
            if let Err(e) = closed {
                assert!(e.to_string().contains("killed"), "{what}: op {n}: close: {e}");
            }
        } else {
            fx.journal = None;
            fx.wait_threads();
        }
        assert_eq!(fx.uncovered_on_disk(&[1, 2, 3, 4]), Vec::<u64>::new(), "{what}: op {n}");
        fx.reopen().unwrap_or_else(|e| panic!("{what}: op {n}: the next open: {e}"));
        let first_kept = fx.first_kept();
        assert!(first_kept.is_none() || first_kept == Some(first5), "{what}: op {n}: {first_kept:?}");
        fx.close();
        if finished {
            break;
        }
    }
    assert!(finished, "{what}: the open never got past the crash points");
}

/// The crash states below put the `Trimmed` frame in segment 5, certified up to just before it, and then roll over:
/// unsynced records follow in segment 6. So the crash open's step 6, which zeroes and syncs E's segment (6), does
/// not make the frame durable; only step 7 does.
#[test]
fn kill_after_trimmed_frame_then_open_cut_by_power_loss_at_every_call() {
    cut_open_at_every_call("trim", |seed| {
        let mut fx = create(seed);
        fx.fill_to_segment(5, false);
        fx.append_durable(vec![1; 100]);
        let first5 = fx.first_pos(5);
        // The writer kicks the sync thread right after the frame (spec 5.4). Hold that pass after its capture, so
        // the frame and the records after it stay in the page cache only. First wait for the pass that the
        // barrier's `Checkpoint` kicked: one already past the hold point would sync the frame with its file.
        fx.sync_idle();
        fx.env.failpoints.set("sync.after_capture", FailAction::Hold, 0);
        fx.env.failpoints.set("trim.after_frame", FailAction::Hold, 0);
        let trim = fx.trim_before_bg(first5);
        fx.held("trim.after_frame");
        fx.fill_to_segment(6, false);
        fx.held("sync.after_capture");
        let on_disk = scan_main(&*fx.sim.disk_snapshot(), dir()).unwrap();
        assert!(on_disk.iter().all(|f| f.kind != ScannedKind::Trimmed), "the frame is not synced");
        fx.kill(&["trim.after_frame", "sync.after_capture"]);
        let _ = trim.join().unwrap();
        let t = fx.frames().into_iter().find(|f| f.kind == ScannedKind::Trimmed).expect("the Trimmed frame");
        assert_eq!(t.segment, 5);
        fx
    });
    // The clean variant, through the API (gate 3 review): the writer held before the close mark, a trim started,
    // and the final sync fails. The `Trimmed` frame and the mark are in the page cache only, so the reopen in the
    // same boot is a clean open, and its C7 sync must come before its C8 unlinks.
    cut_open_at_every_call("clean", |seed| {
        let (mut fx, _) = six_segments(seed, false);
        let first5 = fx.first_pos(5);
        let active = fx.last_frame().segment;
        fx.env.failpoints.set("close.before_mark", FailAction::Hold, 0);
        let journal = fx.journal.take().unwrap();
        let trimmer = journal.clone();
        let pending = trimmed_request_check(&journal);
        let closing = fx.rt.spawn(async move { journal.close().await });
        fx.held("close.before_mark");
        let trim = thread::spawn(move || trimmer.trim_before(first5));
        wait_for("the trim's request", &pending);
        // By name: a file the preparer made keeps its `.tmp` name in the sim's trace and fault matching.
        fx.sim.fail_next(SimOp::SyncData, &format!("{active:020}.seg"), std::io::ErrorKind::Other);
        fx.env.failpoints.release("close.before_mark");
        let trimmed = trim.join().unwrap();
        assert!(matches!(trimmed, Err(Error::Failed(_))), "the trim: {trimmed:?}");
        let closed = fx.block(closing).unwrap();
        assert!(closed.is_err(), "close: {closed:?}");
        fx.wait_threads();
        let on_disk = scan_main(&*fx.sim.disk_snapshot(), dir()).unwrap();
        assert!(on_disk.iter().all(|f| f.kind != ScannedKind::Trimmed), "the frame is not synced");
        assert!(fx.frames().iter().any(|f| f.kind == ScannedKind::Trimmed), "the frame is in the cache");
        let probe = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
        assert_eq!(probe.state, "clean", "{:?}", probe.crash_reason);
        fx
    });
}

/// By hand: the frame written and not synced, then a rollover and a kill. Also the clean variant: a clean close,
/// then a `Trimmed` frame and a copy of the close mark after it, in the page cache only, as a final sync that failed
/// leaves them.
#[test]
fn hand_kill_after_trimmed_frame_then_open_cut_by_power_loss_at_every_call() {
    cut_open_at_every_call("hand", |seed| {
        let mut fx = create(seed);
        fx.fill_to_segment(5, false);
        fx.append_durable(vec![1; 100]);
        fx.fill_to_segment(6, false);
        fx.kill(&[]);
        fx.hand_trimmed_frame_in(5, 4, false);
        assert_eq!(fx.last_frame().segment, 6, "the prefix goes on into segment 6");
        fx
    });
    cut_open_at_every_call("hand clean", |seed| {
        let (mut fx, _) = six_segments(seed, false);
        fx.close();
        let mark = fx.last_frame();
        assert_eq!((mark.kind, mark.seq), (ScannedKind::Checkpoint, 1), "the close mark");
        let mut bytes = vec![0u8; frame_len(mark.payload.len()) as usize];
        let file = fx.sim.open(&seg_path(mark.segment), OpenMode::ReadWrite).unwrap();
        file.read_exact_at(&mut bytes, mark.offset).unwrap();
        let frame = TestFrame::Trimmed { generation: mark.generation, through: 4 };
        let len = overwrite_main_frame(&*fx.sim, dir(), mark.segment, mark.offset, frame).unwrap();
        file.write_all_at(&bytes, mark.offset + len).unwrap();
        drop(file);
        let last = fx.last_frame();
        assert_eq!((last.kind, last.seq, last.offset), (ScannedKind::Checkpoint, 1, mark.offset + len));
        // Still a clean state: the reopen is a clean open.
        let probe = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
        assert_eq!(probe.state, "clean", "{:?}", probe.crash_reason);
        fx
    });
}

// ---------------------------------------------------------------------------------------------------------------
// The walk start (spec 8.4) and the gap rule (8.5c).

/// Segments 1 to 5, certified in 5, trimmed through 4 by hand: the marker synced and the files unlinked durably. The
/// opening frame of segment 5 names a certified state in a segment that is gone.
fn hand_trimmed_through_4(seed: u64) -> (Fx, Position) {
    let mut fx = create(seed);
    fx.fill_to_segment(5, false);
    fx.append_durable(vec![1; 100]);
    let first5 = fx.first_pos(5);
    assert!(fx.opening_cert_segment(5) < 5, "segment 5's opening frame names an earlier segment");
    fx.kill(&[]);
    fx.hand_trimmed_frame(4, true);
    fx.hand_unlink(1..=4, true);
    (fx, first5)
}

/// After every reopen of a journal trimmed through 4 (the segment below the active one): `first_kept` is segment 5's
/// first position and the records read from it.
fn check_trimmed_through_4(fx: &Fx, first5: Position, what: &str) {
    assert_eq!(fx.first_kept(), Some(first5), "{what}");
    assert!(fx.ids().iter().all(|&id| id >= 5), "{what}: {:?}", fx.ids());
    assert_eq!(fx.read_all().first().copied(), Some(first5), "{what}");
}

#[test]
fn reopen_after_trim_through_segment_below_active() {
    // Through the trim call: certified in 5, active 5, so the trim drops 1 to 4.
    let mut fx = create(3);
    fx.fill_to_segment(5, false);
    fx.append_durable(vec![1; 100]);
    let first5 = fx.first_pos(5);
    let report = fx.j().trim_before(first5).unwrap();
    assert_eq!((report.first_kept, report.segments_removed), (Some(first5), 4));
    fx.close();
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "clean reopen");
    fx.kill(&[]);
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "kill");
    fx.power_loss(3, &[]);
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "power loss");
    fx.close();
    step_back_variant(fx, first5);
}

#[test]
fn hand_reopen_after_trim_through_segment_below_active() {
    let (mut fx, first5) = hand_trimmed_through_4(4);
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "first open");
    fx.close();
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "clean reopen");
    fx.kill(&[]);
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "kill");
    fx.power_loss(4, &[]);
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "power loss");
    fx.close();
    step_back_variant(fx, first5);
}

/// The step-back path: a rollover into segment 6 torn at its opening frame. Step 3 steps back to segment 5, whose
/// opening frame names a segment that is gone; the walk starts at 5.
fn step_back_variant(mut fx: Fx, first5: Position) {
    fx.reopen().unwrap();
    fx.fill_to_segment(6, false);
    fx.kill(&[]);
    fx.forge(&seg_path(6), HEADER + 8, &[0xAB; 16]);
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "step back");
    fx.close();
}

/// The walk-start segment removed by hand: without a marker, and with one that names a lower segment. Both are
/// `Corrupt`: nothing explains the gap.
#[test]
fn walk_start_gap_must_be_covered_by_the_floor() {
    for marker in [false, true] {
        let mut fx = create(5);
        fx.fill_to_segment(5, true);
        let w = fx.opening_cert_segment(5);
        assert!((2..5).contains(&w), "W is {w}");
        fx.kill(&[]);
        if marker {
            fx.hand_trimmed_frame(w - 1, true);
            fx.hand_unlink(1..=w, true);
        } else {
            fx.hand_unlink([w], true);
        }
        let opened = fx.reopen();
        assert!(is_corrupt(&opened), "marker {marker}: {opened:?}");
        assert!(fx.exists(5), "nothing changed");
    }
    // W is segment 1 (no record was synced before the rollovers), so no walked frame certifies a position above it.
    // Segments 1 to 3 are removed and the marker names 2: the walk starts at 4, and only the gap rule sees that
    // segment 3, between W and the walk start, is above the floor.
    let mut fx = create(5);
    fx.fill_to_segment(5, false);
    assert_eq!(fx.opening_cert_segment(5), 1);
    fx.kill(&[]);
    fx.hand_trimmed_frame(2, true);
    fx.hand_unlink(1..=3, true);
    let opened = fx.reopen();
    assert!(is_corrupt(&opened), "segment 3 lost: {opened:?}");
}

/// The trim cut after its first unlink: the walk starts in the leftover W, then the open removes it.
#[test]
fn walk_may_start_in_a_trim_leftover() {
    let mut fx = create(6);
    fx.fill_to_segment(5, true);
    fx.append_durable(vec![1; 100]);
    let first5 = fx.first_pos(5);
    assert_eq!(fx.opening_cert_segment(5), 4);
    fx.env.failpoints.set("trim.between_unlinks", FailAction::Hold, 0);
    let trim = fx.trim_before_bg(first5);
    fx.held("trim.between_unlinks");
    fx.kill(&["trim.between_unlinks"]);
    let _ = trim.join().unwrap();
    assert!(!fx.exists(1) && fx.exists(4));
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "after the cut trim");
    fx.close();
}

/// By hand: the marker synced, then only segment 1 unlinked.
#[test]
fn hand_walk_may_start_in_a_trim_leftover() {
    let mut fx = create(7);
    fx.fill_to_segment(5, true);
    fx.append_durable(vec![1; 100]);
    let first5 = fx.first_pos(5);
    assert_eq!(fx.opening_cert_segment(5), 4, "W is a leftover");
    fx.kill(&[]);
    fx.hand_trimmed_frame(4, true);
    fx.hand_unlink([1], true);
    fx.reopen().unwrap();
    check_trimmed_through_4(&fx, first5, "after the cut trim");
    fx.close();
}

/// A power loss keeps an unsynced `Trimmed` frame and drops the body of a `ReapRef` in front of it. Recovery ends
/// the prefix at the `ReapRef`; the frame counts for nothing. Built by hand: the frame and the lost body in the
/// page cache, as that power loss leaves them.
#[test]
fn trimmed_frame_behind_a_reapref_cut_counts_for_nothing() {
    let mut fx = create_with(8, options_ttl(), |_| {});
    fx.fill_to_segment(5, false);
    fx.append_durable(vec![1; 100]);
    let p = fx.block(fx.j().append(vec![7; 1000], Class::Reapable)).unwrap();
    fx.kill(&[]);
    let r = fx.frames().into_iter().find(|f| f.kind == ScannedKind::ReapRef).expect("the ReapRef");
    assert_eq!((r.generation, r.seq), (p.generation().get(), seq_of(p)));
    let (reap_id, body_at) = (u64_at(&r.payload, 0), u64_at(&r.payload, 8));
    fx.hand_trimmed_frame(4, false);
    fx.forge(&reap_path(reap_id), body_at, &[0; 64]);
    let before = fx.ids();
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), None);
    assert!((1..=5).all(|id| fx.exists(id)), "{:?} (was {before:?})", fx.ids());
    assert!(!fx.read_all().contains(&p));
    fx.close();
}

/// Each `trim.*` point, as a kill and as a power loss, then two opens: never `Corrupt`, and every barrier-confirmed
/// record at or above the floor reads back. A power loss keeps a prefix of the unlinks that were not fsynced
/// (`UnlinkLoss::Prefix`, one seed) or any subset of them (`AnySubset`, four seeds), as the crash drivers' do.
#[test]
fn trim_cut_at_every_failure_point() {
    const POINTS: [&str; 7] = [
        "trim.before_frame",
        "trim.after_frame",
        "trim.after_sync",
        "trim.after_catalog",
        "trim.between_unlinks",
        "trim.before_dir_sync",
        "trim.after_dir_sync",
    ];
    let crashes = [(None, 0), (Some(UnlinkLoss::Prefix), 0)]
        .into_iter()
        .chain((0..4).map(|k| (Some(UnlinkLoss::AnySubset), k)));
    let crashes: Vec<(Option<UnlinkLoss>, u64)> = crashes.collect();
    for (i, point) in POINTS.into_iter().enumerate() {
        for &(power_loss, k) in &crashes {
            let seed = 100 + i as u64 + 10 * k;
            let (mut fx, acked) = six_segments(seed, true);
            let first5 = fx.first_pos(5);
            // At `trim.after_frame` the frame is written, not synced. The writer kicks the sync thread right after
            // the frame (spec 5.4), so that pass is held after its capture to keep the frame in the page cache only.
            let mut held = vec![point];
            if point == "trim.after_frame" {
                fx.sync_idle();
                held.push("sync.after_capture");
            }
            for name in &held {
                fx.env.failpoints.set(name, FailAction::Hold, 0);
            }
            let trim = fx.trim_before_bg(first5);
            for name in &held {
                fx.held(name);
            }
            if point == "trim.after_frame" {
                let on_disk = scan_main(&*fx.sim.disk_snapshot(), dir()).unwrap();
                assert!(on_disk.iter().all(|f| f.kind != ScannedKind::Trimmed), "{point}: the frame is not synced");
            }
            match power_loss {
                Some(loss) => fx.power_loss_with(seed, loss, &held),
                None => fx.kill(&held),
            }
            let _ = trim.join().unwrap();
            for open in 0..2 {
                let what = format!("{point} seed {seed} power loss {power_loss:?} open {open}");
                fx.reopen().unwrap_or_else(|e| panic!("{what}: {e}"));
                let floor = fx.first_kept().map_or(0, seq_of);
                let read = fx.read_all();
                for p in acked.iter().filter(|&&p| seq_of(p) >= floor) {
                    assert!(read.contains(p), "{what}: {p} is missing");
                }
                assert!(fx.first_kept().is_none() || fx.first_kept() == Some(first5), "{what}");
                fx.close();
            }
        }
    }
}

/// The leftovers of a trim cut after the marker, any subset of them kept by a power loss (`AnySubset`), whatever
/// their order: the walk starts at the bottom of the unbroken run that ends at the active segment, and the open
/// removes the rest. W is segment 1 here (no record was synced before the rollovers), so a hole lies above W.
fn leftovers_any_subset(what: &str, state: impl Fn(u64) -> Fx) {
    let seeds = std::env::var("DLOG_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(200u64).min(200);
    let mut holes = 0;
    for seed in 0..seeds {
        let mut fx = state(seed);
        let first5 = fx.first_pos(5);
        assert_eq!(fx.opening_cert_segment(5), 1, "{what}: W");
        fx.sim.power_loss_with(seed, UnlinkLoss::AnySubset);
        fx.journal = None;
        fx.wait_threads();
        let left: Vec<u64> = (1..=4).filter(|&id| fx.exists(id)).collect();
        // A hole above W: a leftover that is not part of the run that ends at segment 5.
        if left.iter().any(|&id| (id + 1..5).any(|above| !left.contains(&above))) {
            holes += 1;
        }
        fx.reopen().unwrap_or_else(|e| panic!("{what}: seed {seed}, leftovers {left:?}: {e}"));
        check_trimmed_through_4(&fx, first5, &format!("{what}: seed {seed}, leftovers {left:?}"));
        fx.close();
    }
    assert!(holes > 0, "{what}: no seed left a hole above W");
}

#[test]
fn leftovers_in_any_subset_open() {
    leftovers_any_subset("trim", |seed| {
        let fx = create(seed);
        fx.fill_to_segment(5, false);
        fx.append_durable(vec![1; 100]);
        let first5 = fx.first_pos(5);
        fx.env.failpoints.set("trim.before_dir_sync", FailAction::Hold, 0);
        let trim = fx.trim_before_bg(first5);
        fx.held("trim.before_dir_sync");
        fx.sim.kill();
        fx.env.failpoints.release("trim.before_dir_sync");
        let _ = trim.join().unwrap();
        fx
    });
}

#[test]
fn hand_leftovers_in_any_subset_open() {
    leftovers_any_subset("hand", |seed| {
        let fx = create(seed);
        fx.fill_to_segment(5, false);
        fx.append_durable(vec![1; 100]);
        fx.sim.kill();
        fx.hand_trimmed_frame(4, true);
        fx.hand_unlink(1..=4, false);
        fx
    });
}

/// The `Trimmed` frame is lost with the tail of segment 4 while the opening frame of segment 5, which carries its
/// floor, survives. The walk ends in 4; the floor in the opening frame above E is not used, and nothing is unlinked.
/// Built by hand: the floor set in 5's opening frame, and 4's last frame torn.
#[test]
fn floor_is_not_taken_from_an_opening_frame_above_e() {
    let mut fx = create(9);
    fx.fill_to_segment(5, false);
    fx.kill(&[]);
    set_trimmed_through(&*fx.sim, dir(), 5, HEADER, 3).unwrap();
    let last4 = fx.frames().into_iter().rfind(|f| f.segment == 4).expect("a frame in 4");
    fx.forge(&seg_path(4), last4.offset + 100, &[0xAB; 8]);
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), None);
    assert!((1..=4).all(|id| fx.exists(id)), "{:?}", fx.ids());
    fx.close();
}

/// A missing segment above the floor is `Corrupt`; one at or below it is fine.
#[test]
fn missing_segment_above_the_floor_is_corrupt() {
    let mut fx = create(10);
    fx.fill_to_segment(5, true);
    fx.kill(&[]);
    fx.hand_trimmed_frame(2, true);
    fx.hand_unlink(1..=3, true);
    let opened = fx.reopen();
    assert!(is_corrupt(&opened), "{opened:?}");
}

#[test]
fn missing_segment_below_the_floor_is_fine() {
    let mut fx = create(11);
    fx.fill_to_segment(5, true);
    fx.append_durable(vec![1; 100]);
    let first4 = fx.first_pos(4);
    fx.kill(&[]);
    fx.hand_trimmed_frame(3, true);
    fx.hand_unlink([2], true);
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), Some(first4));
    assert!(fx.ids().iter().all(|&id| id >= 4), "{:?}", fx.ids());
    fx.close();
}

/// No segment has a valid opening frame and segment 1 is missing: nothing proves a trim.
#[test]
fn no_valid_opening_frame_and_no_segment_one_is_corrupt() {
    let mut fx = create(12);
    fx.fill_to_segment(3, false);
    fx.kill(&[]);
    fx.hand_unlink([1], true);
    for id in 2..=3 {
        fx.forge(&seg_path(id), HEADER + 8, &[0xAB; 8]);
    }
    let opened = fx.reopen();
    assert!(is_corrupt(&opened), "{opened:?}");
}

/// An empty `main/` (gate 3 review, minor 2). The crash open's table entry starts above seq 1: it found records, so
/// a segment held them. With every segment gone the next open is `Corrupt`.
#[test]
fn empty_main_dir_after_records_is_corrupt() {
    let mut fx = create(18);
    fx.fill_to_segment(2, false);
    fx.append_durable(vec![1; 100]);
    fx.kill(&[]);
    fx.reopen().unwrap();
    fx.close();
    let ids = fx.ids();
    assert!(!ids.is_empty());
    fx.hand_unlink(ids, true);
    let opened = fx.reopen();
    assert!(is_corrupt(&opened), "{opened:?}");
}

/// A create cut by a kill at each storage call, and the crash open after it cut again at each of its calls: the
/// next open succeeds. Each crash open of a create that never activated a segment adds a table entry at seq 1 and
/// may be cut before its segment, so an empty `main/` under a table of several such entries is no loss.
#[test]
fn create_cut_twice_still_opens() {
    let mut empty_twice = 0;
    'create: for n in 1..80u64 {
        for m in 1..80u64 {
            let (mut env, sim, _clock) = TestEnv::sim(n * 1000 + m);
            env.short_segment = Some(64 * KIB as u64);
            sim.crash_at_op(n, Crash::Kill);
            let first = Journal::open_with(DIR, options(), &env);
            sim.crash_at_op(u64::MAX, Crash::Kill);
            let created = first.is_ok();
            drop(first);
            let threads = env.threads.clone();
            bounded(move || threads.wait_all_exited());
            if created {
                break 'create;
            }
            let env = env.after_crash(&sim);
            let main_empty = |sim: &SimStorage| {
                !sim.exists(&dir().join("main")).unwrap() || sim.list(&dir().join("main")).unwrap().is_empty()
            };
            let empty_after_create = main_empty(&sim) && sim.exists(&dir().join("generations")).unwrap();
            sim.crash_at_op(m, Crash::Kill);
            let second = Journal::open_with(DIR, options(), &env);
            sim.crash_at_op(u64::MAX, Crash::Kill);
            let reopened = second.is_ok();
            drop(second);
            let threads = env.threads.clone();
            bounded(move || threads.wait_all_exited());
            if empty_after_create && main_empty(&sim) {
                empty_twice += 1;
            }
            let env = env.after_crash(&sim);
            let third = Journal::open_with(DIR, options(), &env);
            let third = third.unwrap_or_else(|e| panic!("create cut at {n}, reopen cut at {m}: the next open: {e}"));
            let rt = rt();
            rt.block_on(third.close()).unwrap();
            bounded(move || env.threads.wait_all_exited());
            if reopened {
                break;
            }
        }
    }
    assert!(empty_twice > 0, "no case left main/ empty after both cuts");
}

// ---------------------------------------------------------------------------------------------------------------
// The floor across reopens, header times, reap segments, the inspector.

/// The segment that holds the first `Trimmed` frame is trimmed later, and the walk starts after the second one:
/// after a reopen the floor comes from a `Checkpoint`.
#[test]
fn trim_floor_survives_rollovers_and_reopens() {
    let mut fx = create(13);
    fx.fill_to_segment(5, true);
    fx.append_durable(vec![1; 100]);
    fx.j().trim_before(fx.first_pos(3)).unwrap();
    let first_trimmed = fx.frames().into_iter().find(|f| f.kind == ScannedKind::Trimmed).unwrap().segment;
    fx.fill_to_segment(8, true);
    fx.append_durable(vec![2; 100]);
    let first6 = fx.first_pos(6);
    assert!(first_trimmed <= 5);
    fx.j().trim_before(first6).unwrap();
    assert!(!fx.frames().iter().any(|f| f.segment == first_trimmed), "the first Trimmed frame is trimmed");
    let second = fx.frames().into_iter().find(|f| f.kind == ScannedKind::Trimmed).unwrap().segment;
    fx.fill_to_segment(second + 3, true);
    fx.append_durable(vec![3; 100]);
    let last = fx.record_segment();
    assert!(fx.opening_cert_segment(last) > second, "the walk starts after the last Trimmed frame");
    fx.close();
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), Some(first6), "clean reopen");
    fx.kill(&[]);
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), Some(first6), "kill");
    assert!(fx.ids().iter().all(|&id| id >= 6), "{:?}", fx.ids());
    fx.close();
}

/// `trim_older_than` after a reopen compares the activation times in the segment headers, not 0.
#[test]
fn trim_older_than_after_reopen_uses_the_header_times() {
    for kill in [false, true] {
        let mut fx = create(14);
        // Segment 2 activated at 0 min, 3 at 10, 4 at 20, 5 at 30.
        fx.fill_to_segment(2, false);
        for seg in 3..=5 {
            fx.clock.advance(10 * MINUTE);
            fx.fill_to_segment(seg, false);
        }
        fx.append_durable(vec![1; 100]);
        fx.clock.advance(5 * MINUTE);
        if kill {
            fx.kill(&[]);
        } else {
            fx.close();
        }
        fx.reopen().unwrap();
        // 35 min: segment k goes when k + 1 was activated at or before 23 min, so 1 to 3 go and 4 stays. Segment 4's
        // first position is read before the trim, so a trim that drops too much fails the assertion, not the helper.
        let first4 = fx.first_pos(4);
        let report = fx.j().trim_older_than(12 * MINUTE).unwrap();
        assert_eq!((report.first_kept, report.segments_removed), (Some(first4), 3), "kill {kill}");
        fx.close();
    }
}

/// A reap segment whose only `ReapRef`s lie in trimmed segments stays until it expires, then the reaper removes it.
/// Built by hand.
#[test]
fn reap_segment_named_only_by_trimmed_refs_is_reaped_on_schedule() {
    let mut fx = create_with(15, options_ttl(), |_| {});
    fx.block(fx.j().append(vec![7; 1000], Class::Reapable)).unwrap();
    fx.fill_to_segment(5, true);
    fx.append_durable(vec![1; 100]);
    let r = fx.frames().into_iter().find(|f| f.kind == ScannedKind::ReapRef).expect("the ReapRef");
    assert!(r.segment <= 3);
    let reap_id = u64_at(&r.payload, 0);
    fx.kill(&[]);
    fx.hand_trimmed_frame(3, true);
    fx.hand_unlink(1..=3, true);
    fx.reopen().unwrap();
    assert!(fx.first_kept().is_some());
    assert!(fx.sim.exists(&reap_path(reap_id)).unwrap(), "kept until it expires");
    fx.clock.advance(3 * MINUTE);
    wait_for("the reaper", || !fx.sim.exists(&reap_path(reap_id)).unwrap());
    fx.close();
}

/// A reap segment with a damaged header, named only by `ReapRef`s in trimmed segments: the step 8 walk starts at
/// segment K + 1, finds no `ReapRef` naming it, and the open deletes it. Built by hand.
#[test]
fn damaged_reap_header_named_only_by_trimmed_refs_is_deleted() {
    let mut fx = create_with(16, options_ttl(), |_| {});
    fx.block(fx.j().append(vec![7; 1000], Class::Reapable)).unwrap();
    fx.fill_to_segment(6, true);
    fx.append_durable(vec![1; 100]);
    let r = fx.frames().into_iter().find(|f| f.kind == ScannedKind::ReapRef).expect("the ReapRef");
    assert!(r.segment <= 3);
    let reap_id = u64_at(&r.payload, 0);
    fx.kill(&[]);
    fx.hand_trimmed_frame(3, true);
    fx.hand_unlink(1..=3, true);
    fx.forge(&reap_path(reap_id), 0, &[0xAB; 64]);
    fx.reopen().unwrap();
    assert!(!fx.sim.exists(&reap_path(reap_id)).unwrap());
    fx.close();
}

/// The same with the walk starting in a trim leftover (gate 3 review, minor 5): the walk reads the `ReapRef` in the
/// leftover, but a ref in a trimmed segment is gone with it, so no check applies and it names nothing. Built by
/// hand: no record was certified before segment 5, so W is segment 1, and the marker drops 1 to 4 with every file
/// still there.
#[test]
fn damaged_reap_header_named_only_by_a_ref_in_a_leftover_is_deleted() {
    let mut fx = create_with(19, options_ttl(), |_| {});
    fx.block(fx.j().append(vec![7; 1000], Class::Reapable)).unwrap();
    fx.fill_to_segment(5, false);
    fx.append_durable(vec![1; 100]);
    let first5 = fx.first_pos(5);
    let r = fx.frames().into_iter().find(|f| f.kind == ScannedKind::ReapRef).expect("the ReapRef");
    assert!(r.segment <= 4, "the ReapRef is in a segment the marker drops");
    let reap_id = u64_at(&r.payload, 0);
    assert_eq!(fx.opening_cert_segment(5), 1, "W");
    fx.kill(&[]);
    fx.hand_trimmed_frame(4, true);
    fx.forge(&reap_path(reap_id), 0, &[0xAB; 64]);
    fx.reopen().unwrap();
    assert_eq!(fx.first_kept(), Some(first5));
    assert!(fx.ids().iter().all(|&id| id >= 5), "{:?}", fx.ids());
    assert!(!fx.sim.exists(&reap_path(reap_id)).unwrap());
    fx.close();
}

/// The inspector reports the floor, `first_kept` and the leftovers (state `trimmed`, not a problem).
#[test]
fn inspect_reports_the_floor_and_leftovers() {
    let mut fx = create(17);
    fx.fill_to_segment(5, true);
    fx.append_durable(vec![1; 100]);
    let first4 = fx.first_pos(4);
    fx.kill(&[]);
    fx.hand_trimmed_frame(3, true);
    fx.hand_unlink([1], true);
    let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
    assert_eq!(report.problems, Vec::<String>::new());
    assert_eq!(report.trimmed_through, 3);
    assert_eq!(report.first_kept, Some(first4));
    let main: Vec<(u64, &str)> = report.segments.iter().filter(|s| s.kind == "main").map(|s| (s.id, s.state)).collect();
    assert_eq!(&main[..2], &[(2, "trimmed"), (3, "trimmed")]);
    assert!(main[2..].iter().all(|&(id, state)| id >= 4 && state != "trimmed"), "{main:?}");
}
