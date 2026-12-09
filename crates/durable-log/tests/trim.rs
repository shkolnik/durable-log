#![cfg(feature = "fault-injection")]
//! Retention (R10, spec 10 and 12; plan v0.2 gate 3, unit A): the trim calls, the writer's `Trimmed` marker and the
//! trim gate. 1 MiB segments, 64 KiB short segments.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{
    ScannedFrame, ScannedKind, all_synced, failure_check, scan_main, tracked_main_segments, trimmed_request_check,
};
use durable_log::{
    Class, Error, FailAction, Journal, Options, Position, SimOp, SimStorage, Storage, TestClock, TestEnv, TrimReport,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
const KIB: usize = 1 << 10;
const MIB: u64 = 1 << 20;
const SHORT: u64 = 64 * KIB as u64;
/// The size of most records: a 1 MiB segment holds about 34 of them, the 64 KiB first segment two.
const REC: usize = 30 * KIB;
/// Room kept at the end of every main segment for internal frames (spec 5.2).
const RESERVED_TAIL: u64 = 192;
const MINUTE: Duration = Duration::from_secs(60);

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB as usize;
    o
}

fn reap_options() -> Options {
    let mut o = options();
    o.reap_ttl = Some(Duration::from_secs(3600));
    o.reap_interval = Duration::from_secs(1);
    o.reap_segment_size = 256 * KIB as u64;
    o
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

/// A trim running on its own thread; `join` bounds the wait.
struct Running(std::sync::mpsc::Receiver<durable_log::Result<TrimReport>>);

impl Running {
    fn join(self) -> durable_log::Result<TrimReport> {
        self.0.recv_timeout(HANG).expect("the trim hung")
    }
    fn finished(&self) -> Option<durable_log::Result<TrimReport>> {
        self.0.try_recv().ok()
    }
}

fn spawn_trim(f: impl FnOnce() -> durable_log::Result<TrimReport> + Send + 'static) -> Running {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    Running(rx)
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
    options: Options,
}

/// A new journal; `arm` runs on the test env first.
fn open_armed(seed: u64, options: Options, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (mut env, sim, clock) = TestEnv::sim(seed);
    env.short_segment = Some(SHORT);
    arm(&env);
    let journal = Journal::open_with(DIR, options.clone(), &env).expect("open");
    Fx { env, sim, clock, rt: rt(), journal: Some(journal), options }
}

fn open(seed: u64) -> Fx {
    open_armed(seed, options(), |_| {})
}

impl Fx {
    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append_class(&self, len: usize, class: Class) -> Position {
        self.block(self.j().append(vec![7; len], class)).expect("append")
    }

    fn append(&self, len: usize) -> Position {
        self.append_class(len, Class::Durable)
    }

    /// The writer's active main segment.
    fn active(&self) -> u64 {
        tracked_main_segments(self.j()).iter().find(|(_, active)| *active).expect("an active segment").0
    }

    /// Appends records of `REC` bytes until segment `id` is the active one; returns the last position.
    fn roll_to(&self, id: u64) -> Position {
        let mut last = None;
        while self.active() < id {
            last = Some(self.append(REC));
        }
        assert_eq!(self.active(), id, "rolled past segment {id}");
        last.expect("already there")
    }

    /// Certifies every visible record: the certified end offset is then in the active segment.
    fn certify(&self) {
        let last = self.j().visible().expect("a record");
        self.block(self.j().wait_durable(last)).expect("wait_durable");
    }

    /// The next seq to be issued, as a position of the current generation.
    fn next(&self) -> Position {
        let (g, s) = self.j().visible().expect("a record").parts();
        Position::from_parts(g, s + 1)
    }

    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// The first record position in segment `id`: its header's first position, as the segment holds a record.
    fn first_pos(&self, id: u64) -> Position {
        let f = self
            .frames()
            .into_iter()
            .find(|f| f.segment == id && f.kind == ScannedKind::Record)
            .unwrap_or_else(|| panic!("segment {id} holds no record"));
        Position::from_parts(f.generation, f.seq)
    }

    /// A position strictly inside segment `id`: its second record.
    fn middle_pos(&self, id: u64) -> Position {
        let recs: Vec<ScannedFrame> =
            self.frames().into_iter().filter(|f| f.segment == id && f.kind == ScannedKind::Record).collect();
        assert!(recs.len() >= 3, "segment {id} holds too few records");
        Position::from_parts(recs[1].generation, recs[1].seq)
    }

    fn exists(&self, id: u64) -> bool {
        self.sim.exists(&seg_path(id)).unwrap()
    }

    fn len(&self, id: u64) -> u64 {
        self.sim.read_cache(&seg_path(id)).unwrap().len() as u64
    }

    /// Runs `trim_before` on its own thread, so a hang turns into a failure.
    fn trim_before(&self, p: Position) -> durable_log::Result<TrimReport> {
        let j = self.j().clone();
        bounded(move || j.trim_before(p))
    }

    fn trim_older_than(&self, age: Duration) -> durable_log::Result<TrimReport> {
        let j = self.j().clone();
        bounded(move || j.trim_older_than(age))
    }

    fn spawn_trim_before(&self, p: Position) -> Running {
        let j = self.j().clone();
        spawn_trim(move || j.trim_before(p))
    }

    /// The `through` of every `Trimmed` frame in the page cache.
    fn trimmed_frames(&self) -> Vec<u64> {
        trimmed_in(&self.frames())
    }

    /// Fills the data area of the active segment exactly: the last record ends `RESERVED_TAIL` before its end.
    fn fill_data_area(&self) -> Position {
        let frames = self.frames();
        let last = frames.last().unwrap();
        let segment = last.segment;
        let size = self.len(segment);
        let mut rem = size - RESERVED_TAIL - frame_end(last);
        while rem > frame_bytes(300 * KIB) + 1024 {
            self.append(300 * KIB);
            rem -= frame_bytes(300 * KIB);
        }
        let p = self.append((rem - 28) as usize);
        let frames = self.frames();
        let f = frames.last().unwrap();
        assert_eq!((f.segment, frame_end(f)), (segment, size - RESERVED_TAIL));
        p
    }

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    /// Closes the journal and waits for every thread to exit.
    fn close(&mut self) -> durable_log::Result<()> {
        let journal = self.journal.take().expect("open");
        let result = self.block(journal.close());
        self.wait_threads();
        result
    }

    /// A power loss, then a reopen.
    fn power_loss_and_reopen(&mut self, seed: u64) {
        self.sim.power_loss(seed);
        self.journal = None;
        self.wait_threads();
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, self.options.clone(), &self.env).expect("reopen"));
    }
}

fn frame_bytes(payload: usize) -> u64 {
    (28 + payload as u64).div_ceil(8) * 8
}

fn frame_end(f: &ScannedFrame) -> u64 {
    f.offset + frame_bytes(f.payload.len())
}

fn trimmed_in(frames: &[ScannedFrame]) -> Vec<u64> {
    frames
        .iter()
        .filter(|f| f.kind == ScannedKind::Trimmed)
        .map(|f| u64::from_le_bytes(f.payload[..8].try_into().unwrap()))
        .collect()
}

fn report(first_kept: Option<Position>, segments_removed: u64, bytes_freed: u64) -> (Option<Position>, u64, u64) {
    (first_kept, segments_removed, bytes_freed)
}

fn parts(r: &TrimReport) -> (Option<Position>, u64, u64) {
    (r.first_kept, r.segments_removed, r.bytes_freed)
}

/// Waits until a thread is parked at the `Hold` point `name`.
fn held(env: &TestEnv, name: &'static str) {
    let fp = env.failpoints.clone();
    bounded(move || fp.wait_until_held(name));
}

#[test]
fn trim_drops_whole_segments_only() {
    let mut fx = open(1);
    fx.roll_to(4);
    fx.certify();
    let p = fx.middle_pos(3);
    let first3 = fx.first_pos(3);
    let freed = fx.len(1) + fx.len(2);
    assert_eq!(fx.len(1), SHORT);
    let r = fx.trim_before(p).unwrap();
    assert_eq!(parts(&r), report(Some(first3), 2, freed));
    assert!(!fx.exists(1) && !fx.exists(2), "segments 1 and 2 are still there");
    assert!(fx.exists(3) && fx.exists(4));
    assert_eq!(fx.j().info().first_kept, Some(first3));
    assert_eq!(fx.trimmed_frames(), vec![2]);
    fx.close().unwrap();
}

/// Spec 10: never the active segment, never the segment that holds the certified end offset or one above it.
#[test]
fn trim_keeps_active_and_uncertified_segments() {
    let mut fx = open(2);
    fx.roll_to(2);
    fx.append(REC);
    // Certified in segment 2.
    fx.certify();
    // No sync certifies from here: the test clock stands still and no barrier waits. Segments 3 to 5 are written,
    // not certified.
    fx.roll_to(5);
    let first2 = fx.first_pos(2);
    let r = fx.trim_before(fx.next()).unwrap();
    assert_eq!(parts(&r), report(Some(first2), 1, SHORT), "only segment 1 is below the certified segment");
    assert!(!fx.exists(1));
    assert!((2..=5).all(|id| fx.exists(id)));
    assert_eq!(fx.trimmed_frames(), vec![1]);

    // Everything certified: everything below the active segment goes, the active one stays.
    fx.certify();
    let r = fx.trim_before(fx.next()).unwrap();
    assert_eq!((r.first_kept, r.segments_removed), (Some(fx.first_pos(5)), 3));
    assert!((2..=4).all(|id| !fx.exists(id)));
    assert!(fx.exists(5));
    assert_eq!(fx.active(), 5);
    // Nothing left that may go.
    let r = fx.trim_before(fx.next()).unwrap();
    assert_eq!(parts(&r), report(Some(fx.first_pos(5)), 0, 0));
    assert_eq!(fx.trimmed_frames(), vec![1, 4]);
    fx.close().unwrap();
}

#[test]
fn trim_before_uses_the_next_segments_first_position() {
    for (seed, below) in [(3, false), (4, true)] {
        let mut fx = open(seed);
        fx.roll_to(4);
        fx.certify();
        let first3 = fx.first_pos(3);
        let (g, s) = first3.parts();
        let p = if below { Position::from_parts(g, s - 1) } else { first3 };
        let r = fx.trim_before(p).unwrap();
        if below {
            assert_eq!((r.first_kept, r.segments_removed), (Some(fx.first_pos(2)), 1), "one seq lower");
            assert!(!fx.exists(1) && fx.exists(2));
        } else {
            assert_eq!((r.first_kept, r.segments_removed), (Some(first3), 2), "the first position of segment 3");
            assert!(!fx.exists(2) && fx.exists(3));
        }
        fx.close().unwrap();
    }
}

#[test]
fn trim_older_than_uses_the_next_segments_activation_time() {
    let mut fx = open(5);
    // Segment 1 at test clock 0, then 2, 3 and 4 at 10, 20 and 30 minutes.
    for id in 2..=4 {
        fx.clock.advance(10 * MINUTE);
        fx.roll_to(id);
    }
    fx.clock.advance(5 * MINUTE);
    fx.certify();
    let r = fx.trim_older_than(12 * MINUTE).unwrap();
    assert_eq!((r.first_kept, r.segments_removed), (Some(fx.first_pos(3)), 2));
    assert!(!fx.exists(1) && !fx.exists(2) && fx.exists(3));
    fx.close().unwrap();
}

/// RF 5: neither bound panics; zero drops every segment the rules allow, the maximum drops nothing.
#[test]
fn trim_older_than_zero_and_max() {
    let mut fx = open(6);
    fx.roll_to(4);
    fx.certify();
    let r = fx.trim_older_than(Duration::MAX).unwrap();
    assert_eq!(parts(&r), report(None, 0, 0));
    assert!(fx.trimmed_frames().is_empty(), "a trim that drops nothing wrote a frame");
    let r = fx.trim_older_than(Duration::ZERO).unwrap();
    assert_eq!((r.first_kept, r.segments_removed), (Some(fx.first_pos(4)), 3));
    assert!(fx.exists(4));
    fx.close().unwrap();
}

/// RF 1: `(0, 0)` drops nothing; the maximum is `UnknownPosition`. Neither panics.
#[test]
fn trim_before_extreme_positions() {
    let mut fx = open(7);
    fx.roll_to(3);
    fx.certify();
    let r = fx.trim_before(Position::from_parts(0, 0)).unwrap();
    assert_eq!(parts(&r), report(None, 0, 0));
    let max = Position::from_parts(u64::MAX, u64::MAX);
    assert!(matches!(fx.trim_before(max), Err(Error::UnknownPosition(p)) if p == max));
    assert!(fx.trimmed_frames().is_empty());
    assert!((1..=3).all(|id| fx.exists(id)));
    fx.close().unwrap();
}

/// The `Trimmed` frame is on disk before the first unlink, and a power loss during the unlinks leaves each missing
/// file at or below the marker on disk. A sync that fails after the frame is written unlinks nothing.
#[test]
fn trimmed_frame_is_synced_before_the_first_unlink() {
    // Held after the sync: the frame is on disk, every file still there.
    let fx = open_armed(8, options(), |env| env.failpoints.set("trim.after_sync", FailAction::Hold, 0));
    fx.roll_to(4);
    fx.certify();
    let running = fx.spawn_trim_before(fx.first_pos(3));
    held(&fx.env, "trim.after_sync");
    let disk = fx.sim.disk_snapshot();
    assert_eq!(trimmed_in(&scan_main(&*disk, dir()).unwrap()), vec![2], "the marker is not on disk");
    assert!((1..=4).all(|id| disk.exists(&seg_path(id)).unwrap() && fx.exists(id)));
    fx.env.failpoints.release("trim.after_sync");
    assert_eq!(running.join().unwrap().segments_removed, 2);
    let mut fx = fx;
    fx.close().unwrap();

    // A power loss between the unlinks.
    for seed in 0..8 {
        let fx = open_armed(9 + seed, options(), |env| env.failpoints.set("trim.between_unlinks", FailAction::Hold, 0));
        fx.roll_to(4);
        fx.certify();
        let running = fx.spawn_trim_before(fx.first_pos(3));
        held(&fx.env, "trim.between_unlinks");
        fx.sim.power_loss(seed);
        let marker = trimmed_in(&scan_main(&*fx.sim, dir()).unwrap());
        assert_eq!(marker, vec![2], "seed {seed}: the marker is lost");
        for id in 1..=4 {
            if !fx.exists(id) {
                assert!(id <= marker[0], "seed {seed}: segment {id} is missing above the marker");
            }
        }
        fx.env.failpoints.release("trim.between_unlinks");
        // The dead storage fails the rest of the trim.
        assert!(running.join().is_err());
        let mut fx = fx;
        fx.journal = None;
        fx.wait_threads();
    }

    // The frame's sync fails: the journal fails and no file goes.
    let mut fx = open(30);
    fx.roll_to(4);
    fx.certify();
    fx.sim.fail_next(SimOp::SyncData, "main/", std::io::ErrorKind::Other);
    let r = fx.trim_before(fx.first_pos(3));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    assert!((1..=4).all(|id| fx.exists(id)), "a file was unlinked before its marker was synced");
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}

/// Spec 10, 8.5b: a pass woken only by the `Trimmed` frame's kick syncs the dirty reap segment before the main
/// segment.
#[test]
fn kick_only_pass_syncs_reap_segments_first() {
    let mut fx = open_armed(31, reap_options(), |_| {});
    fx.roll_to(3);
    fx.certify();
    // The barrier's `Checkpoint` frame kicks a pass of its own: let it run, and every clock thread park (sync,
    // reaper and the two preparers), so no pass is pending.
    wait_for("the Checkpoint's pass", || all_synced(fx.j()) && fx.clock.sleepers() == 4);
    // A reap body and its `ReapRef`, neither synced: no tick (the test clock stands still) and no barrier.
    fx.append_class(100, Class::Reapable);
    assert!(!all_synced(fx.j()));
    let p = fx.first_pos(3);
    let from = fx.sim.trace().len();
    let r = fx.trim_before(p).unwrap();
    assert_eq!(r.segments_removed, 2);
    let trace = fx.sim.trace();
    assert!(trace.len() < 10_000, "the trace wrapped");
    let syncs: Vec<&String> = trace[from..].iter().filter(|t| t.starts_with("sync_data ")).collect();
    let reap = syncs.iter().position(|t| t.starts_with("sync_data /j/reap/")).expect("no reap sync");
    let main = syncs.iter().position(|t| t.starts_with("sync_data /j/main/")).expect("no main sync");
    assert!(reap < main, "main synced before reap in the kick-only pass: {syncs:?}");
    fx.close().unwrap();
}

/// A position lost in a crash is taken by its order.
#[test]
fn trim_before_takes_a_lost_position_by_order() {
    let mut fx = open(32);
    fx.roll_to(3);
    fx.append(REC);
    fx.certify();
    // Not synced: no tick, no barrier, no rollover.
    let mut lost = None;
    for _ in 0..3 {
        lost = Some(fx.append(100));
    }
    let lost = lost.unwrap();
    assert_eq!(fx.active(), 3);
    fx.power_loss_and_reopen(32);
    assert!(
        matches!(fx.block(fx.j().wait_durable(lost)), Err(Error::PositionLost { .. })),
        "the power loss kept the record"
    );
    fx.roll_to(5);
    fx.certify();
    // Segment 4 opens in generation 2, above the lost position; segments 2 and 3 open in generation 1, below it.
    assert_eq!(fx.first_pos(4).generation().get(), 2);
    let r = fx.trim_before(lost).unwrap();
    assert_eq!((r.first_kept, r.segments_removed), (Some(fx.first_pos(3)), 2));
    assert!(!fx.exists(2) && fx.exists(3));
    fx.close().unwrap();
}

#[test]
fn trim_before_an_already_trimmed_position_drops_nothing() {
    let mut fx = open(33);
    fx.roll_to(4);
    fx.certify();
    let in1 = fx.first_pos(1);
    let first3 = fx.first_pos(3);
    assert_eq!(fx.trim_before(first3).unwrap().segments_removed, 2);
    let r = fx.trim_before(in1).unwrap();
    assert_eq!(parts(&r), report(Some(first3), 0, 0));
    assert_eq!(fx.trimmed_frames(), vec![2], "a trim that drops nothing wrote a frame");
    fx.close().unwrap();
}

/// The next seq is the usual "last + 1" cursor: it drops everything the rules allow.
#[test]
fn trim_before_the_next_seq_is_accepted() {
    let mut fx = open(34);
    fx.roll_to(4);
    fx.certify();
    let r = fx.trim_before(fx.next()).unwrap();
    assert_eq!((r.first_kept, r.segments_removed), (Some(fx.first_pos(4)), 3));
    fx.close().unwrap();
}

/// A position above the next seq, or in a generation above the table, was never issued: `UnknownPosition`, and no
/// frame is written.
#[test]
fn trim_before_a_position_above_the_next_seq_is_unknown() {
    let mut fx = open(35);
    fx.roll_to(4);
    fx.certify();
    let (g, s) = fx.next().parts();
    for p in [Position::from_parts(g, s + 1), Position::from_parts(g + 1, 1)] {
        assert!(matches!(fx.trim_before(p), Err(Error::UnknownPosition(q)) if q == p), "{p:?}");
    }
    assert!(fx.trimmed_frames().is_empty(), "a refused trim wrote a frame");
    assert!((1..=4).all(|id| fx.exists(id)));
    fx.close().unwrap();
}

/// Segments 1 to 3; segment 3 is active, its data area full, and no spare can be made. A barrier's `Checkpoint`
/// takes the reserve's `Checkpoint` part and certifies segment 3.
fn full_disk(seed: u64) -> Fx {
    // R8: the open takes no spare from the preparer, so its fills are spares 2, 3 and 4. Spare 4's fails.
    let fx = open_armed(seed, options(), |env| env.failpoints.set("preparer.after_fill", FailAction::Hold, 2));
    fx.roll_to(3);
    held(&fx.env, "preparer.after_fill");
    fx.sim.fail_while(SimOp::Rename, "main/", std::io::ErrorKind::StorageFull);
    fx.env.failpoints.release("preparer.after_fill");
    let last = fx.fill_data_area();
    fx.block(fx.j().wait_durable(last)).unwrap();
    let tail = fx.frames().last().unwrap().clone();
    assert_eq!((tail.segment, tail.offset, tail.kind), (3, MIB - RESERVED_TAIL, ScannedKind::Checkpoint));
    assert!(!fx.exists(4), "spare 4 was made");
    fx
}

/// Spec 10: on a full disk the reserve lets one trim through, so trimming can free space.
#[test]
fn trim_on_a_full_disk_uses_the_reserved_room() {
    let mut fx = full_disk(36);
    let r = fx.trim_before(fx.first_pos(2)).unwrap();
    assert_eq!(r.segments_removed, 1);
    let tail = fx.frames().last().unwrap().clone();
    assert_eq!((tail.segment, tail.kind), (3, ScannedKind::Trimmed));
    assert!(tail.offset >= MIB - RESERVED_TAIL, "the frame is not in the reserve: {tail:?}");
    assert!(!fx.exists(1));
    fx.sim.clear_faults();
    fx.close().unwrap();
}

/// The reserve's `Trimmed` part is used and no spare can be made: `NoSpace`, and nothing is dropped.
#[test]
fn trim_without_room_is_nospace() {
    let mut fx = full_disk(37);
    assert_eq!(fx.trim_before(fx.first_pos(2)).unwrap().segments_removed, 1);
    let frames = fx.frames().len();
    assert!(matches!(fx.trim_before(fx.next()), Err(Error::NoSpace)));
    assert_eq!(fx.frames().len(), frames, "a frame was written");
    assert!(fx.exists(2));
    assert!(failure_check(fx.j())().is_none(), "NoSpace failed the journal");
    fx.sim.clear_faults();
    fx.close().unwrap();
}

#[test]
fn trim_on_failed_journal_errors() {
    let mut fx = open(38);
    fx.roll_to(3);
    let last = fx.append(REC);
    fx.sim.fail_next(SimOp::SyncData, "main/", std::io::ErrorKind::Other);
    assert!(matches!(fx.block(fx.j().wait_durable(last)), Err(Error::Failed(_))));
    let frames = fx.frames().len();
    assert!(matches!(fx.trim_before(fx.next()), Err(Error::Failed(_))));
    assert!(matches!(fx.trim_older_than(Duration::ZERO), Err(Error::Failed(_))));
    assert_eq!(fx.frames().len(), frames, "a failed journal wrote a frame");
    assert!((1..=3).all(|id| fx.exists(id)));
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}

#[test]
fn concurrent_trims_are_serialized() {
    let mut fx = open_armed(39, options(), |env| env.failpoints.set("trim.after_frame", FailAction::Hold, 0));
    fx.roll_to(4);
    fx.certify();
    let first = fx.spawn_trim_before(fx.first_pos(2));
    held(&fx.env, "trim.after_frame");
    let second = fx.spawn_trim_before(fx.next());
    // The second waits at the gate: it has not reached its first point, and only one frame is written.
    assert_eq!(fx.env.failpoints.hits("trim.before_frame"), 1);
    assert_eq!(fx.trimmed_frames(), vec![1]);
    assert!(second.finished().is_none());
    fx.env.failpoints.release("trim.after_frame");
    assert_eq!(first.join().unwrap().segments_removed, 1);
    assert_eq!(second.join().unwrap().segments_removed, 2);
    assert_eq!(fx.trimmed_frames(), vec![1, 3]);
    fx.close().unwrap();
}

/// Spec 12, step 5: `close` passes the trim gate before it releases `LOCK`.
#[test]
fn close_waits_for_a_trim_in_progress() {
    let mut fx = open_armed(40, options(), |env| env.failpoints.set("trim.between_unlinks", FailAction::Hold, 0));
    fx.roll_to(4);
    fx.certify();
    let running = fx.spawn_trim_before(fx.first_pos(3));
    held(&fx.env, "trim.between_unlinks");
    let journal = fx.journal.take().unwrap();
    let mut closing = pin!(journal.close());
    assert!(closing.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    // The last thread out is at the gate, `LOCK` still held.
    let fp = fx.env.failpoints.clone();
    wait_for("the last thread at the trim gate", || fp.hits("close.before_trim_gate") >= 1);
    let second = Journal::open_with(DIR, options(), &fx.env);
    assert!(matches!(second, Err(Error::Locked)), "LOCK was released under a trim: {:?}", second.err());
    fx.env.failpoints.release("trim.between_unlinks");
    let r = running.join().unwrap();
    assert_eq!(r.segments_removed, 2);
    fx.block(closing).unwrap();
    fx.wait_threads();
    assert!(!fx.exists(1) && !fx.exists(2));
    let again = Journal::open_with(DIR, options(), &fx.env).expect("reopen");
    fx.block(again.close()).unwrap();
}

/// Spec 12: the close request answered "no room" still counts as served, so a trim that comes after it gets
/// `Closed` and writes no frame. A trim whose frame was written before the close finishes, and `close` waits for it.
#[test]
fn trim_frame_after_a_markless_close_does_not_hang_close() {
    let mut fx = full_disk(41);
    fx.env.failpoints.set("close.after_mark", FailAction::Hold, 0);
    let journal = fx.journal.take().unwrap();
    let trimmer = journal.clone();
    let closing = fx.rt.spawn(async move { journal.close().await });
    held(&fx.env, "close.after_mark");
    let pending = trimmed_request_check(&trimmer);
    let first2 = fx.first_pos(2);
    let t = trimmer.clone();
    let running = spawn_trim(move || t.trim_before(first2));
    wait_for("the trim's request", &pending);
    fx.env.failpoints.release("close.after_mark");
    assert!(matches!(running.join(), Err(Error::Closed)));
    fx.block(closing).unwrap().expect("close");
    drop(trimmer);
    fx.wait_threads();
    let frames = fx.frames();
    assert!(trimmed_in(&frames).is_empty(), "a Trimmed frame was written after the close was served");
    assert!(frames.iter().all(|f| !(f.kind == ScannedKind::Checkpoint && f.seq == 1)), "a close mark was written");
    assert!((1..=3).all(|id| fx.exists(id)));

    // A trim held after its frame, written before the close. The final sync covers the frame; the trim finishes its
    // unlinks while `close` waits at the gate, and `close` returns.
    let mut fx = full_disk(42);
    fx.env.failpoints.set("trim.after_frame", FailAction::Hold, 0);
    let running = fx.spawn_trim_before(fx.first_pos(2));
    held(&fx.env, "trim.after_frame");
    let journal = fx.journal.take().unwrap();
    let closing = fx.rt.spawn(async move { journal.close().await });
    let fp = fx.env.failpoints.clone();
    wait_for("the last thread at the trim gate", || fp.hits("close.before_trim_gate") >= 1);
    assert!(!closing.is_finished());
    fx.env.failpoints.release("trim.after_frame");
    assert_eq!(running.join().unwrap().segments_removed, 1);
    fx.block(closing).unwrap().expect("close");
    fx.wait_threads();
    assert!(!fx.exists(1));
    assert_eq!(trimmed_in(&scan_main(&*fx.sim.disk_snapshot(), dir()).unwrap()), vec![1]);
}

/// Spec 7 and 10 (gate 3 review, minor 1): a sync thread that panics while a trim waits for its frame's sync gives
/// the trim `Failed`, never `Closed`. The exit guard fails the journal before it wakes the waiters, as the writer's
/// does. Before, it woke them first and the spawn wrapper failed the journal later, so a waiter saw `Closed` or
/// `Failed` by timing. The seeds vary the interleaving; every one must give `Failed`.
#[test]
fn sync_thread_panic_while_a_trim_waits_is_failed() {
    for seed in 0..40 {
        let mut fx = open(500 + seed);
        fx.roll_to(4);
        fx.certify();
        // Armed once no pass has work left, so the pass that panics is the one the trim's frame starts.
        wait_for("no sync work left", || all_synced(fx.j()));
        fx.env.failpoints.set("sync.after_capture", FailAction::Panic, 0);
        match fx.spawn_trim_before(fx.first_pos(3)).join() {
            Err(Error::Failed(cause)) => assert!(cause.what.contains("panicked"), "seed {seed}: {cause:?}"),
            other => panic!("seed {seed}: the trim returned {other:?}, not Failed"),
        }
        assert!((1..=4).all(|id| fx.exists(id)), "seed {seed}: unlinked without a synced marker");
        fx.journal = None;
        fx.wait_threads();
    }
}

/// Spec 10 and 12 (gate 3 decision, for the owner to confirm): an unlink that fails while `close` waits at the trim
/// gate fails the trim with that unlink's error, and not the journal. Its marker was certified by the final sync in
/// front of the close mark, so `close` returns `Ok`, and the next open is a clean open that removes the leftovers.
#[test]
fn unlink_failure_while_close_waits_fails_the_trim_not_the_close() {
    let mut fx = open_armed(43, options(), |env| env.failpoints.set("trim.after_frame", FailAction::Hold, 0));
    fx.roll_to(4);
    fx.certify();
    let first3 = fx.first_pos(3);
    let running = fx.spawn_trim_before(first3);
    held(&fx.env, "trim.after_frame");
    let journal = fx.journal.take().unwrap();
    let failed = failure_check(&journal);
    let closing = fx.rt.spawn(async move { journal.close().await });
    let fp = fx.env.failpoints.clone();
    wait_for("the last thread at the trim gate", || fp.hits("close.before_trim_gate") >= 1);
    fx.sim.fail_next(SimOp::Remove, "main/", std::io::ErrorKind::PermissionDenied);
    fx.env.failpoints.release("trim.after_frame");
    match running.join() {
        Err(Error::Failed(cause)) => {
            assert!(cause.what.contains("unlink"), "{cause:?}");
            let kind = cause.source.as_ref().map(std::io::Error::kind);
            assert_eq!(kind, Some(std::io::ErrorKind::PermissionDenied), "{cause:?}");
        }
        other => panic!("the trim returned {other:?}, not its unlink's error"),
    }
    fx.block(closing).unwrap().expect("close");
    assert_eq!(failed(), None, "the trim's unlink failure failed the journal");
    fx.wait_threads();
    assert!(fx.exists(1) && fx.exists(2), "the failed unlink was the first one");
    let journal = Journal::open_with(DIR, options(), &fx.env).expect("reopen");
    assert!(journal.info().opened_clean, "the close mark was written");
    assert_eq!(journal.info().first_kept, Some(first3));
    assert!(!fx.exists(1) && !fx.exists(2), "the open removed the leftovers");
    fx.block(journal.close()).unwrap();
}

/// A trim step that fails while the journal is open fails the journal, and the trim returns that step's error
/// (gate 3 review, minor 4).
#[test]
fn unlink_failure_on_an_open_journal_fails_both() {
    let mut fx = open(44);
    fx.roll_to(4);
    fx.certify();
    let failed = failure_check(fx.j());
    fx.sim.fail_next(SimOp::Remove, "main/", std::io::ErrorKind::PermissionDenied);
    match fx.trim_before(fx.first_pos(3)) {
        Err(Error::Failed(cause)) => {
            assert!(cause.what.contains("unlink"), "{cause:?}");
            let kind = cause.source.as_ref().map(std::io::Error::kind);
            assert_eq!(kind, Some(std::io::ErrorKind::PermissionDenied), "{cause:?}");
        }
        other => panic!("the trim returned {other:?}"),
    }
    assert!(failed().is_some_and(|what| what.contains("unlink")), "{:?}", failed());
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}
