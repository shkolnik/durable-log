#![cfg(feature = "fault-injection")]
//! Readers and positions below the trim floor (R10, spec 10 "Readers and stored positions"; plan v0.2 gate 3, unit
//! C): `At` and `After` below the floor are `Trimmed`, `Beginning` starts at the first kept position, a barrier on a
//! trimmed position is `Ok`, a follower passed by a trim gets `Trimmed` on every call, a batch in progress finishes
//! on its pinned handle, and no cached handle outlives a trim.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedKind, cached_main_handles, scan_main};
use durable_log::{
    Batch, Class, Error, FailAction, Journal, Limits, Options, Position, SimStorage, Start, Storage, TestEnv,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const DIR: &str = "/j";
const ALL: Limits = Limits { max_records: 10_000, max_bytes: 64 << 20 };
/// Three of these fill a 1 MiB segment.
const BIG: usize = 300 * KIB;
/// A segment header.
const HEADER: u64 = 64;
/// A `GenerationStart` frame (revision 2).
const GS_FRAME: u64 = 136;
/// The reserve at the end of every main segment.
const RESERVED_TAIL: u64 = 192;
/// The short segments of the generation test.
const SHORT: u64 = 64 * KIB as u64;
const CACHE_INSERT: &str = "read.before_cache_insert";

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn pos(generation: u64, seq: u64) -> Position {
    Position::from_parts(generation, seq)
}

fn seq(p: Position) -> u64 {
    p.parts().1
}

/// 1 MiB segments; records up to 512 KiB.
fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    o
}

fn bytes(i: u64, len: usize) -> Vec<u8> {
    (0..len).map(|k| (i as u8).wrapping_mul(31).wrapping_add(k as u8)).collect()
}

/// Bytes of a record whose frame is `frame` bytes long (a multiple of 8, at least 32).
fn record_of_frame(frame: u64, fill: u8) -> Vec<u8> {
    vec![fill; frame as usize - 28]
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
    let failpoints = env.failpoints.clone();
    bounded(move || failpoints.wait_until_held(name));
}

fn positions(batch: &Batch) -> Vec<Position> {
    batch.records.iter().map(|r| r.position).collect()
}

fn is_trimmed<T>(r: &durable_log::Result<T>, first_kept: Position) -> bool {
    matches!(r, Err(Error::Trimmed { first_kept: f }) if *f == first_kept)
}

/// A trim through the call under test: `(first_kept, segments_removed)` of its report.
fn trim(j: &Journal, before: Position) -> (Option<Position>, u64) {
    let j = j.clone();
    let report = bounded(move || j.trim_before(before)).unwrap_or_else(|e| panic!("trim_before {before}: {e}"));
    (report.first_kept, report.segments_removed)
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

fn create(seed: u64) -> Fx {
    let (env, sim, _clock) = TestEnv::sim(seed);
    let journal = Journal::open_with(DIR, options(), &env).expect("create");
    Fx { env, sim, rt: rt(), journal: Some(journal) }
}

impl Fx {
    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, b: Vec<u8>) -> Position {
        self.block(self.j().append(b, Class::Durable)).expect("append")
    }

    fn append_durable(&self, b: Vec<u8>) -> Position {
        self.block(self.j().append_durable(b, Class::Durable)).expect("append_durable")
    }

    fn read(&self, start: Start) -> Batch {
        self.j().read(start, ALL).unwrap_or_else(|e| panic!("read {start:?}: {e}"))
    }

    /// The main segment of every record in the page cache.
    fn segment_of(&self) -> BTreeMap<Position, u64> {
        scan_main(&*self.sim, dir())
            .unwrap()
            .into_iter()
            .filter(|f| f.kind == ScannedKind::Record)
            .map(|f| (pos(f.generation, f.seq), f.segment))
            .collect()
    }

    /// The records of segment `id`, in order.
    fn records_in(&self, id: u64) -> Vec<Position> {
        self.segment_of().into_iter().filter(|&(_, s)| s == id).map(|(p, _)| p).collect()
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
}

/// A journal whose records fill main segments 1 to `last - 1`, three 300 KiB records each, and start segment
/// `last`, which is active and holds the certified end. Returns every record's position.
fn filled(seed: u64, last: u64) -> (Fx, Vec<Position>) {
    let fx = create(seed);
    let mut written = Vec::new();
    for i in 0..3 * (last - 1) {
        written.push(fx.append(bytes(i, BIG)));
    }
    written.push(fx.append_durable(bytes(99, BIG)));
    let segments = fx.segment_of();
    assert_eq!(segments[written.last().unwrap()], last, "the last record opens segment {last}");
    for id in 1..last {
        assert_eq!(fx.records_in(id).len(), 3, "segment {id}");
    }
    (fx, written)
}

/// Segments 1 to 4, trimmed through 2: returns the fixture, every record, and the first kept position (the first
/// record of segment 3).
fn trimmed(seed: u64) -> (Fx, Vec<Position>, Position) {
    let (fx, written) = filled(seed, 4);
    let first_kept = fx.records_in(3)[0];
    assert_eq!(fx.j().info().first_kept, None, "nothing trimmed yet");
    assert_eq!(trim(fx.j(), first_kept), (Some(first_kept), 2));
    (fx, written, first_kept)
}

/// `At` on every trimmed position is `Trimmed` with the first kept position; so is `After` on any but the last
/// position below the floor. `At` on the first kept position reads it.
#[test]
fn read_at_trimmed_position_is_trimmed() {
    let (mut fx, written, first_kept) = trimmed(1);
    let below: Vec<Position> = written.iter().copied().filter(|&p| p < first_kept).collect();
    assert_eq!(below.len(), 6);
    for &p in &below {
        let r = fx.j().read(Start::At(p), ALL);
        assert!(is_trimmed(&r, first_kept), "At {p}: {:?}", r.map(|b| positions(&b)));
    }
    for &p in &below[..5] {
        let r = fx.j().read(Start::After(p), ALL);
        assert!(is_trimmed(&r, first_kept), "After {p}: {:?}", r.map(|b| positions(&b)));
    }
    let batch = fx.read(Start::At(first_kept));
    assert_eq!(positions(&batch), written[6..]);
    // The table check comes first: positions never issued stay `UnknownPosition`.
    for p in [pos(1, 0), pos(2, 1), pos(1, 1000)] {
        let r = fx.j().read(Start::At(p), ALL);
        assert!(matches!(r, Err(Error::UnknownPosition(q)) if q == p), "At {p}: {:?}", r.map(|b| positions(&b)));
    }
    fx.close();
}

/// `After` the position just below the floor misses nothing: it reads on from the first kept position.
#[test]
fn after_position_just_below_floor_continues() {
    let (mut fx, written, first_kept) = trimmed(2);
    let just_below = pos(1, seq(first_kept) - 1);
    assert_eq!(written[5], just_below);
    let batch = fx.read(Start::After(just_below));
    assert_eq!(positions(&batch), written[6..]);
    assert_eq!(batch, fx.read(Start::At(first_kept)));
    // A follower from there reads on too.
    let mut follower = fx.j().follow(Start::After(just_below));
    let batch = fx.block(follower.next_batch()).expect("next_batch").expect("a batch");
    assert_eq!(positions(&batch), written[6..]);
    drop(follower);
    fx.close();
}

/// The floor is the first position of generation 2. `After` the last position of generation 1, one seq below the
/// floor, reads on; `After` two seqs below is `Trimmed`. Floor comparisons use seqs, not `Position` order.
#[test]
fn after_last_position_of_a_generation_just_below_the_floor_continues() {
    // Segment 1 is a 64 KiB short segment, filled until less than a `GenerationStart` is left, with no spare ready.
    // The crash open then puts generation 2 into a new short segment 2, whose first position is (2, 3).
    let (mut env, sim, _clock) = TestEnv::sim(3);
    env.short_segment = Some(SHORT);
    env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    let journal = Journal::open_with(DIR, options(), &env).expect("create");
    let mut fx = Fx { env, sim, rt: rt(), journal: Some(journal) };
    let data = SHORT - RESERVED_TAIL - (HEADER + GS_FRAME);
    let a = fx.append(record_of_frame(8 * KIB as u64, 1));
    // Leaves 104 bytes: room for the `Checkpoint` that certifies `b`, then less than a `GenerationStart`.
    let b = fx.append_durable(record_of_frame(data - 8 * KIB as u64 - 104, 2));
    assert_eq!((a, b), (pos(1, 1), pos(1, 2)));
    fx.kill(&["preparer.after_fill"]);
    fx.reopen();
    assert_eq!(fx.j().info().generation.get(), 2);
    // Generation 2: one record in short segment 2, the next one rolls over into segment 3.
    let c = fx.append(bytes(3, 40 * KIB));
    let d = fx.append(bytes(4, 40 * KIB));
    let e = fx.append_durable(bytes(5, 100));
    assert_eq!((c, d, e), (pos(2, 3), pos(2, 4), pos(2, 5)));
    let segments = fx.segment_of();
    assert_eq!((segments[&b], segments[&c], segments[&d]), (1, 2, 3));

    let first_kept = pos(2, 3);
    assert_eq!(trim(fx.j(), first_kept), (Some(first_kept), 1));
    assert_eq!(fx.j().info().first_kept, Some(first_kept));
    // `b` is the last position of generation 1 and seq 2: just below the floor by seq, far below it in `Position`
    // order.
    let batch = fx.read(Start::After(b));
    assert_eq!(positions(&batch), vec![c, d, e]);
    for start in [Start::After(a), Start::At(a), Start::At(b)] {
        let r = fx.j().read(start, ALL);
        assert!(is_trimmed(&r, first_kept), "{start:?}: {:?}", r.map(|b| positions(&b)));
    }
    fx.close();
}

/// `Start::Beginning` starts at the first kept record, for a read and for a follower.
#[test]
fn beginning_starts_at_first_kept() {
    let (mut fx, written, first_kept) = trimmed(4);
    let batch = fx.read(Start::Beginning);
    assert_eq!(batch.records.first().map(|r| r.position), Some(first_kept));
    assert_eq!(positions(&batch), written[6..]);
    let mut follower = fx.j().follow(Start::Beginning);
    let batch = fx.block(follower.next_batch()).expect("next_batch").expect("a batch");
    assert_eq!(positions(&batch), written[6..]);
    drop(follower);
    fx.close();
}

/// A barrier on a trimmed position returns `Ok`: it was certified durable before it could be trimmed.
#[test]
fn barrier_on_trimmed_position_is_ok() {
    let (mut fx, written, first_kept) = trimmed(5);
    for &p in written.iter().filter(|&&p| p < first_kept) {
        fx.block(fx.j().wait_durable(p)).unwrap_or_else(|e| panic!("wait_durable {p}: {e}"));
    }
    fx.close();
}

/// `Info::first_kept` is `None` until a trim, then the first position of the lowest kept segment; a trim that drops
/// nothing more leaves it.
#[test]
fn info_reports_first_kept() {
    let (mut fx, written, first_kept) = trimmed(6);
    assert_eq!(fx.j().info().first_kept, Some(first_kept));
    assert_eq!(trim(fx.j(), written[0]), (Some(first_kept), 0), "a trim below the floor drops nothing");
    assert_eq!(fx.j().info().first_kept, Some(first_kept));
    fx.close();
}

/// A follower whose cursor a trim passed gets `Trimmed` on every call and keeps its cursor; a new follower from
/// `AtOrAfter(first_kept)` reads on.
#[test]
fn follower_passed_by_a_trim_gets_trimmed_every_call() {
    let mut fx = create(7);
    let mut written: Vec<Position> = (0..2).map(|i| fx.append(bytes(i, BIG))).collect();
    let mut follower = fx.j().follow(Start::Beginning);
    let batch = fx.block(follower.next_batch()).expect("next_batch").expect("a batch");
    assert_eq!(positions(&batch), written);
    // The cursor is `After` seq 2. Segments 1 to 3 fill up, and segment 4 holds the certified end.
    written.extend((2..9).map(|i| fx.append(bytes(i, BIG))));
    written.push(fx.append_durable(bytes(99, BIG)));
    let first_kept = fx.records_in(3)[0];
    assert_eq!(seq(first_kept), 7);
    assert_eq!(trim(fx.j(), first_kept), (Some(first_kept), 2));
    for call in 0..3 {
        let r = fx.block(follower.next_batch());
        assert!(is_trimmed(&r, first_kept), "call {call}: {:?}", r.map(|b| b.map(|b| positions(&b))));
    }
    let mut again = fx.j().follow(Start::AtOrAfter(first_kept));
    let batch = fx.block(again.next_batch()).expect("next_batch").expect("a batch");
    assert_eq!(positions(&batch), written[6..]);
    drop((follower, again));
    fx.close();
}

/// A batch that opened segment 1 before a trim dropped segments 1 and 2 finishes with segment 1's records through
/// its pinned handle, then ends at the gap; the next read from its `next` is `Trimmed`.
#[test]
fn batch_in_progress_finishes_on_its_pinned_handle() {
    let (mut fx, written) = filled(8, 4);
    let first_kept = fx.records_in(3)[0];
    fx.env.failpoints.set(CACHE_INSERT, FailAction::Hold, 0);
    let j = fx.j().clone();
    let reader = thread::spawn(move || j.read(Start::Beginning, ALL));
    held(&fx.env, CACHE_INSERT);
    assert_eq!(trim(fx.j(), first_kept), (Some(first_kept), 2));
    assert!(!fx.sim.exists(&seg_path(1)).unwrap(), "segment 1 was not unlinked");
    fx.env.failpoints.release(CACHE_INSERT);
    let batch = bounded(move || reader.join().unwrap()).expect("the batch in progress");
    assert_eq!(positions(&batch), written[..3], "segment 1's records");
    assert_eq!(batch.next, Start::After(written[2]));
    let r = fx.j().read(batch.next, ALL);
    assert!(is_trimmed(&r, first_kept), "{:?}", r.map(|b| positions(&b)));
    fx.close();
}

/// No handle on a main segment at or below the floor stays in the cache after a trim: neither one a read cached
/// before it, nor one a read opened before the trim and inserted after its eviction.
#[test]
fn no_cached_handle_outlives_a_trim() {
    // Cached before the trim.
    let (mut fx, written) = {
        let (fx, written) = filled(9, 4);
        assert_eq!(fx.read(Start::Beginning).records.len(), written.len());
        let mut cached = cached_main_handles(fx.j());
        cached.sort_unstable();
        assert_eq!(cached, vec![1, 2, 3, 4]);
        let first_kept = fx.records_in(3)[0];
        assert_eq!(trim(fx.j(), first_kept), (Some(first_kept), 2));
        (fx, written)
    };
    let cached = cached_main_handles(fx.j());
    assert!(cached.iter().all(|&id| id > 2), "a handle below the floor is cached: {cached:?}");
    assert_eq!(positions(&fx.read(Start::Beginning)), written[6..]);
    fx.close();

    // A read opened segment 1 and holds before the cache insert while the trim raises the floor, unlinks and evicts.
    let (mut fx, _) = filled(10, 4);
    let first_kept = fx.records_in(3)[0];
    fx.env.failpoints.set(CACHE_INSERT, FailAction::Hold, 0);
    let j = fx.j().clone();
    let reader = thread::spawn(move || j.read(Start::Beginning, ALL));
    held(&fx.env, CACHE_INSERT);
    assert_eq!(trim(fx.j(), first_kept), (Some(first_kept), 2));
    fx.env.failpoints.release(CACHE_INSERT);
    bounded(move || reader.join().unwrap()).expect("the read that raced the trim");
    let cached = cached_main_handles(fx.j());
    assert!(cached.iter().all(|&id| id > 2), "a handle below the floor is cached after a race: {cached:?}");
    fx.close();
}

impl Fx {
    /// A process kill: the page cache survives, dirty. `release` names held failure points to let go after it, so
    /// the dead journal's threads can exit.
    fn kill(&mut self, release: &[&str]) {
        self.sim.kill();
        for name in release {
            self.env.failpoints.release(name);
        }
        self.journal = None;
        self.wait_threads();
    }

    fn reopen(&mut self) {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options(), &self.env).expect("reopen"));
    }
}
