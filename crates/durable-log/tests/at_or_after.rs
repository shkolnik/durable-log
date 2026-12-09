#![cfg(feature = "fault-injection")]
//! `Start::AtOrAfter` (plan v0.2 gate 1, unit A; spec 10 and 11): the records at or after a position in journal
//! order, for every kind of position, with no error for one that was lost, skipped or never issued.
//!
//! `DLOG_SEEDS` sets the number of seeds of `at_or_after_equals_filtered_full_read` (default 200); `DLOG_SEED` runs
//! one seed.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedKind, scan_main};
use durable_log::{
    Batch, Class, Error, FailAction, Journal, Limits, OpenMode, Options, Position, SimStorage, Start, Storage,
    TestClock, TestEnv,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

mod support;
use support::seq_of;

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
const KIB: usize = 1 << 10;
const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);
const ALL: Limits = Limits { max_records: 10_000, max_bytes: 64 << 20 };
/// Clock threads parked when the journal is idle: sync, main preparer, reap preparer, reaper.
const IDLE_SLEEPERS: usize = 4;
const AFTER_READ: &str = "follow.after_read";
const END_CHECK: &str = "follow.before_end_check";
const BEFORE_PUBLISH: &str = "writer.before_publish";

fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = 1 << 20;
    o.max_record = 512 * KIB;
    o.reap_segment_size = 256 << 10;
    o.reap_ttl = Some(TTL);
    o.reap_interval = SECOND;
    o
}

/// Seeds `1..=DLOG_SEEDS` (default `default`), or only `DLOG_SEED` when it is set.
fn seeds(default: u64) -> std::ops::RangeInclusive<u64> {
    let var = |name: &str| std::env::var(name).ok().and_then(|s| s.parse::<u64>().ok());
    match var("DLOG_SEED") {
        Some(seed) => seed..=seed,
        None => 1..=var("DLOG_SEEDS").unwrap_or(default),
    }
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn bytes(i: u64, len: usize) -> Vec<u8> {
    (0..len).map(|k| (i as u8).wrapping_mul(31).wrapping_add(k as u8)).collect()
}

fn at(generation: u64, seq: u64) -> Position {
    Position::from_parts(generation, seq)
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

fn positions(batch: &Batch) -> Vec<Position> {
    batch.records.iter().map(|r| r.position).collect()
}

/// What a read returns of a record, without the `durable` flag, which a sync may change between two reads.
fn content(batch: &Batch) -> Vec<(Position, Class, Vec<u8>)> {
    batch.records.iter().map(|r| (r.position, r.class, r.bytes.clone())).collect()
}

fn is_unknown(r: &durable_log::Result<impl Sized>, never: Position) -> bool {
    matches!(r, Err(Error::UnknownPosition(p)) if *p == never)
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

/// Opens a new journal and waits until the first spares are ready and every clock thread is parked.
fn open(seed: u64) -> Fx {
    let (env, sim, clock) = TestEnv::sim(seed);
    let journal = Journal::open_with(DIR, options(), &env).expect("open");
    let fx = Fx { env, sim, clock, rt: rt(), journal: Some(journal) };
    wait_for("the spares", || {
        fx.sim.exists(&Path::new(DIR).join("main").join(format!("{:020}.seg", 2))).unwrap()
            && fx.reap_files().len() == 1
    });
    fx.wait_sleepers();
    fx
}

impl Fx {
    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, b: Vec<u8>, class: Class) -> Position {
        self.block(self.j().append(b, class)).expect("append")
    }

    fn durable(&self, i: u64) -> Position {
        self.append(bytes(i, 100), Class::Durable)
    }

    fn reap(&self, i: u64) -> Position {
        self.append(bytes(i, 50), Class::Reapable)
    }

    /// An append whose observer panics: its position is withdrawn (R9).
    fn withdrawn(&self, i: u64) -> Position {
        match self.block(self.j().append_observed(bytes(i, 70), Class::Durable, |_| panic!("observer"))) {
            Err(Error::ObserverPanicked { position }) => position,
            other => panic!("an append whose observer panicked returned {other:?}"),
        }
    }

    fn wait_sleepers(&self) {
        wait_for("the clock threads to park", || self.clock.sleepers() == IDLE_SLEEPERS);
    }

    /// Moves the clocks by `d` once every clock thread is parked.
    fn step(&self, d: Duration) {
        self.wait_sleepers();
        let clock = self.clock.clone();
        bounded(move || clock.advance(d));
    }

    /// Reap segment ids in the page cache.
    fn reap_files(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self
            .sim
            .list(&Path::new(DIR).join("reap"))
            .unwrap()
            .iter()
            .filter_map(|n| n.strip_suffix(".seg").and_then(|d| d.parse().ok()))
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Steps one second at a time (one reaper pass each) until reap segment `id` is unlinked.
    fn reap_until_gone(&self, id: u64) {
        for _ in 0..600 {
            if !self.reap_files().contains(&id) {
                return;
            }
            self.step(SECOND);
        }
        panic!("reap segment {id} was never unlinked");
    }

    fn read(&self, start: Start, limits: Limits) -> Batch {
        self.j().read(start, limits).unwrap_or_else(|e| panic!("read {start:?}: {e}"))
    }

    /// Every record from `start` on, in batches of `limits`, following `next`.
    fn drain(&self, start: Start, limits: Limits) -> Vec<(Position, Class, Vec<u8>)> {
        let mut out = Vec::new();
        let mut start = start;
        loop {
            let batch = self.read(start, limits);
            if batch.records.is_empty() {
                return out;
            }
            out.extend(content(&batch));
            start = batch.next;
        }
    }

    /// The first batch a new follower from `start` returns.
    fn follow_first(&self, start: Start) -> durable_log::Result<Option<Batch>> {
        let mut fol = self.j().follow(start);
        self.block(fol.next_batch())
    }

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    fn close(mut self) {
        let journal = self.journal.take().expect("open");
        self.block(journal.close()).expect("close");
        self.wait_threads();
    }

    fn kill(&mut self) {
        self.sim.kill();
        self.journal = None;
        self.wait_threads();
    }

    fn power_loss(&mut self, seed: u64) {
        self.sim.power_loss(seed);
        self.journal = None;
        self.wait_threads();
    }

    fn reopen(&mut self) {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options(), &self.env).expect("reopen"));
    }
}

/// Generation 1 holds seqs 1 to 100, certified, then 101 to 105, which a power loss cuts: the frame of 101 is torn
/// whatever the power loss kept, so recovery ends the prefix at 100. Generation 2 starts at 101 and holds one record.
/// Returns the generation 1 survivors and the generation 2 record.
fn lost_tail(seed: u64) -> (Fx, Vec<Position>, Position) {
    let mut fx = open(seed);
    let mut first: Vec<Position> = (1..100).map(|i| fx.durable(i)).collect();
    first.push(fx.block(fx.j().append_durable(bytes(100, 100), Class::Durable)).unwrap());
    let tail: Vec<Position> = (101..=105).map(|i| fx.durable(i)).collect();
    assert_eq!(tail.iter().map(|p| seq_of(*p)).collect::<Vec<_>>(), vec![101, 102, 103, 104, 105]);
    fx.power_loss(seed);
    let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
    if let Some(f) = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == 101) {
        let path = Path::new(DIR).join(format!("main/{:020}.seg", f.segment));
        let h = fx.sim.open(&path, OpenMode::ReadWrite).unwrap();
        h.write_all_at(&[0u8; 8], f.offset + 28 + 100 - 8).unwrap();
        h.sync_data().unwrap();
    }
    fx.reopen();
    let e = fx.durable(200);
    assert_eq!(e, at(2, 101), "generation 2 starts at the first lost seq");
    (fx, first, e)
}

/// A surviving position reads exactly as `At` does: same records, same `next`.
#[test]
fn at_or_after_surviving_position_equals_at() {
    let (fx, first, e) = lost_tail(1);
    for p in [first[0], first[49], first[99], e] {
        for limits in [ALL, Limits { max_records: 3, max_bytes: 64 << 20 }] {
            let want = fx.read(Start::At(p), limits);
            let got = fx.read(Start::AtOrAfter(p), limits);
            assert_eq!(content(&got), content(&want), "{p:?}");
            assert_eq!(got.next, want.next, "{p:?}");
        }
        assert_eq!(
            positions(&fx.follow_first(Start::AtOrAfter(p)).unwrap().expect("a batch")),
            positions(&fx.read(Start::At(p), Limits::default())),
            "follow {p:?}"
        );
    }
    fx.close();
}

/// The usual "last + 1" cursor: an empty batch that keeps the cursor, and a follower that waits for that position
/// and returns it once it is published.
#[test]
fn at_or_after_last_plus_one_waits_then_delivers() {
    let fx = open(2);
    let last = (1..=5).map(|i| fx.durable(i)).last().unwrap();
    let p = at(1, seq_of(last) + 1);
    let batch = fx.read(Start::AtOrAfter(p), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::AtOrAfter(p));

    // The record at p reaches the file, and the writer parks before publishing it.
    fx.env.failpoints.set(BEFORE_PUBLISH, FailAction::Hold, 0);
    let j = fx.j().clone();
    let pending = fx.rt.spawn(async move { j.append(bytes(6, 100), Class::Durable).await });
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held(BEFORE_PUBLISH));
    assert!(fx.read(Start::AtOrAfter(p), ALL).records.is_empty(), "not visible yet");

    // The follower reads once, finds nothing, and parks before its wait.
    let reads_before = fx.env.failpoints.hits(AFTER_READ);
    fx.env.failpoints.set(END_CHECK, FailAction::Hold, 0);
    let mut fol = fx.j().follow(Start::AtOrAfter(p));
    let task = fx.rt.spawn(async move { fol.next_batch().await });
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held(END_CHECK));
    let reads_at_wait = fx.env.failpoints.hits(AFTER_READ) - reads_before;
    let finished = task.is_finished();
    // Released before any assertion, so a failure does not leave a thread parked.
    fx.env.failpoints.release(END_CHECK);
    assert_eq!(reads_at_wait, 1, "one read before the wait");
    assert!(!finished, "the follower returned while the record at p was not visible");

    fx.env.failpoints.release(BEFORE_PUBLISH);
    let written = fx.block(pending).unwrap().unwrap();
    assert_eq!(written, p);
    let got = fx.block(task).unwrap().unwrap().expect("a batch");
    assert_eq!(positions(&got), vec![p]);
    assert_eq!(got.records[0].bytes, bytes(6, 100));
    assert_eq!(got.next, Start::After(p));
    assert_eq!(positions(&fx.read(Start::AtOrAfter(p), ALL)), vec![p]);
    fx.close();
}

/// A position beyond the end is a place, not "the end": three appends later only the third is at or after it.
#[test]
fn at_or_after_beyond_end_is_positional() {
    let fx = open(3);
    let last = (1..=4).map(|i| fx.durable(i)).last().unwrap();
    let p = at(1, seq_of(last) + 3);
    let batch = fx.read(Start::AtOrAfter(p), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::AtOrAfter(p));
    let a = fx.durable(5);
    let b = fx.durable(6);
    for _ in [a, b] {
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert!(batch.records.is_empty(), "{:?}", positions(&batch));
        assert_eq!(batch.next, Start::AtOrAfter(p));
    }
    let c = fx.durable(7);
    assert_eq!(c, p);
    let batch = fx.read(Start::AtOrAfter(p), ALL);
    assert_eq!(positions(&batch), vec![c]);
    assert_eq!(batch.next, Start::After(c));
    assert_eq!(positions(&fx.follow_first(Start::AtOrAfter(p)).unwrap().expect("a batch")), vec![c]);
    fx.close();
}

/// A position in a lost tail starts at the first record of the next generation, with no `PositionLost`.
#[test]
fn at_or_after_lost_tail_starts_in_next_generation() {
    let (fx, first, e) = lost_tail(4);
    for s in [101, 103, 105, 106, 1000, u64::MAX] {
        let p = at(1, s);
        assert!(matches!(fx.j().read(Start::At(p), ALL), Err(Error::PositionLost { .. })), "{p:?}");
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert_eq!(positions(&batch), vec![e], "{p:?}");
        assert_eq!(batch.next, Start::After(e), "{p:?}");
        assert_eq!(positions(&fx.follow_first(Start::AtOrAfter(p)).unwrap().expect("a batch")), vec![e], "{p:?}");
    }
    // The last survivor of generation 1 still comes first when it is the start.
    assert_eq!(positions(&fx.read(Start::AtOrAfter(first[99]), ALL)), vec![first[99], e]);
    fx.close();
}

/// A seq below its generation's first seq starts at that generation's first position, not at the seq.
#[test]
fn at_or_after_below_first_seq() {
    let (fx, first, e) = lost_tail(5);
    for s in [0, 1, 5, 100] {
        let p = at(2, s);
        assert!(is_unknown(&fx.j().read(Start::At(p), ALL), p), "{p:?}");
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert_eq!(positions(&batch), vec![e], "{p:?}");
        assert_eq!(batch.next, Start::After(e), "{p:?}");
    }
    // Generation 1 starts at seq 1: seq 0 reads like the start.
    let all: Vec<Position> = first.iter().copied().chain([e]).collect();
    assert_eq!(positions(&fx.read(Start::AtOrAfter(at(1, 0)), ALL)), all);
    fx.close();
}

/// A generation above the table: an empty batch that keeps the cursor, and a follower that stays pending across
/// appends.
#[test]
fn at_or_after_future_generation() {
    let fx = open(6);
    fx.durable(1);
    let p = at(9, 1);
    let batch = fx.read(Start::AtOrAfter(p), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::AtOrAfter(p));

    fx.env.failpoints.set(END_CHECK, FailAction::Hold, 0);
    let mut fol = fx.j().follow(Start::AtOrAfter(p));
    let task = fx.rt.spawn(async move { fol.next_batch().await });
    for i in 0..3 {
        let fp = fx.env.failpoints.clone();
        bounded(move || fp.wait_until_held(END_CHECK));
        let finished = task.is_finished();
        // Released before any assertion, so a failure does not leave a thread parked.
        fx.env.failpoints.release(END_CHECK);
        assert!(!finished, "the follower returned after {i} appends");
        if i == 2 {
            break;
        }
        // The next park is the follower's wait after it read the new record and found nothing at or after p.
        fx.env.failpoints.set(END_CHECK, FailAction::Hold, 0);
        let reads = fx.env.failpoints.hits(AFTER_READ);
        fx.durable(10 + i);
        wait_for("the follower to read again", || fx.env.failpoints.hits(AFTER_READ) > reads);
    }
    task.abort();
    let batch = fx.read(Start::AtOrAfter(p), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::AtOrAfter(p));
    fx.close();
}

/// A start on an expired or a reaped position returns the first readable record after it.
#[test]
fn at_or_after_in_gap_skips_forward() {
    let fx = open(7);
    let d1 = fx.durable(1);
    let r = [fx.reap(2), fx.reap(3), fx.reap(4)];
    let d2 = fx.durable(5);
    assert_eq!(positions(&fx.read(Start::AtOrAfter(r[1]), ALL)), vec![r[1], r[2], d2]);
    fx.step(TTL);
    assert!(fx.reap_files().contains(&1), "expired, not yet reaped");
    for p in r {
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert_eq!(positions(&batch), vec![d2], "expired {p:?}");
        assert_eq!(batch.next, Start::After(d2), "expired {p:?}");
        let got = fx.follow_first(Start::AtOrAfter(p)).unwrap().expect("a batch");
        assert_eq!(positions(&got), vec![d2], "follow expired {p:?}");
    }
    fx.reap_until_gone(1);
    for p in r {
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert_eq!(positions(&batch), vec![d2], "reaped {p:?}");
        assert_eq!(batch.next, Start::After(d2), "reaped {p:?}");
        let got = fx.follow_first(Start::AtOrAfter(p)).unwrap().expect("a batch");
        assert_eq!(positions(&got), vec![d2], "follow reaped {p:?}");
    }
    assert_eq!(positions(&fx.read(Start::AtOrAfter(d1), ALL)), vec![d1, d2]);
    // A gap with nothing after it: an empty batch whose `next` passes the gap.
    let r4 = fx.reap(6);
    fx.step(TTL);
    let batch = fx.read(Start::AtOrAfter(r4), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(r4));
    // A withdrawn position (R9) is a gap too.
    let w = fx.withdrawn(7);
    let batch = fx.read(Start::AtOrAfter(w), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(w));
    let d3 = fx.durable(8);
    for p in [r4, w] {
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert_eq!(positions(&batch), vec![d3], "withdrawn {p:?}");
        assert_eq!(batch.next, Start::After(d3), "withdrawn {p:?}");
        let got = fx.follow_first(Start::AtOrAfter(p)).unwrap().expect("a batch");
        assert_eq!(positions(&got), vec![d3], "follow withdrawn {p:?}");
    }
    fx.close();
}

/// A trim through the call under test: `(first_kept, segments_removed)` of its report, or the error.
fn trim(j: &Journal, before: Position) -> durable_log::Result<(Option<Position>, u64)> {
    let j = j.clone();
    bounded(move || j.trim_before(before)).map(|r| (r.first_kept, r.segments_removed))
}

/// Gate 3 (R10): a position in the trimmed range starts at the first kept position, for a read and a follower, with
/// no `Trimmed` error. It also guards gate 1's clamp of an `AtOrAfter` target to the first kept segment, which no
/// gate 1 test could reach.
#[test]
fn at_or_after_in_trimmed_range_starts_at_first_kept() {
    let fx = open(31);
    // Three 300 KiB records fill each 1 MiB segment: segments 1 to 3 are full, and segment 4 holds the certified end.
    let mut written: Vec<Position> = (0..9).map(|i| fx.append(bytes(i, 300 * KIB), Class::Durable)).collect();
    written.push(fx.block(fx.j().append_durable(bytes(9, 300 * KIB), Class::Durable)).expect("append_durable"));
    let segment_of = |p: Position| {
        let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
        frames.iter().find(|f| f.kind == ScannedKind::Record && at(f.generation, f.seq) == p).unwrap().segment
    };
    assert_eq!([0, 5, 6, 9].map(|i| segment_of(written[i])), [1, 2, 3, 4]);
    let first_kept = written[6];
    assert_eq!(segment_of(written[5]), 2);
    assert_eq!(trim(fx.j(), first_kept).expect("trim"), (Some(first_kept), 2));

    for limits in [ALL, Limits { max_records: 1, max_bytes: 0 }] {
        let want = fx.read(Start::At(first_kept), limits);
        assert_eq!(want.records[0].position, first_kept);
        for p in written[..6].iter().copied().chain([at(0, 0), at(1, 0), at(1, 1)]) {
            let got = fx.read(Start::AtOrAfter(p), limits);
            assert_eq!(content(&got), content(&want), "{p:?}");
            assert_eq!(got.next, want.next, "{p:?}");
        }
    }
    let want = positions(&fx.read(Start::At(first_kept), Limits::default()));
    assert_eq!(want, written[6..]);
    for p in [written[0], written[5]] {
        assert_eq!(positions(&fx.follow_first(Start::AtOrAfter(p)).unwrap().expect("a batch")), want, "follow {p:?}");
    }
    fx.close();
}

/// Over seeded appends, reapable records, clock steps, kills, power losses and trims: for valid and made-up
/// positions, `AtOrAfter(p)` returns exactly the records of a full read at or after `p`. The trims run after the
/// last reopen (recovery of a trim is gate 3 unit B's), so a full read starts at the first kept record.
#[test]
fn at_or_after_equals_filtered_full_read() {
    let mut tally = [0u64; 4];
    for seed in seeds(200) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0xa70a_f7e2);
        let mut fx = open(seed);
        let mut issued: Vec<Position> = Vec::new();
        let rounds = rng.random_range(1..=3);
        let mut i = 0u64;
        for round in 0..rounds {
            for _ in 0..rng.random_range(5..40) {
                i += 1;
                let class = if rng.random_bool(0.35) { Class::Reapable } else { Class::Durable };
                let len = if rng.random_bool(0.04) { 200 * KIB } else { rng.random_range(0..300) };
                let p = if rng.random_bool(0.05) {
                    fx.block(fx.j().append_durable(bytes(i, len), class)).expect("append_durable")
                } else if rng.random_bool(0.05) {
                    // An observer that panics: a withdrawn position, issued but never read (R9).
                    match fx.block(fx.j().append_observed(bytes(i, len), class, |_| panic!("observer"))) {
                        Err(Error::ObserverPanicked { position }) => position,
                        other => panic!("seed {seed}: {other:?}"),
                    }
                } else {
                    fx.append(bytes(i, len), class)
                };
                issued.push(p);
            }
            if rng.random_bool(0.5) {
                fx.step(Duration::from_secs(rng.random_range(1..=70)));
            }
            if round + 1 < rounds || rng.random_bool(0.3) {
                if rng.random_bool(0.5) {
                    fx.power_loss(seed ^ round);
                } else {
                    fx.kill();
                }
                fx.reopen();
            }
        }
        // Trims: 300 KiB records roll segments over, a barrier certifies the end, then a trim before a seeded
        // position: issued, made up, or the next seq.
        for _ in 0..rng.random_range(0..=2) {
            for _ in 0..rng.random_range(2..8) {
                i += 1;
                issued.push(fx.append(bytes(i, 300 * KIB), Class::Durable));
            }
            i += 1;
            issued.push(fx.block(fx.j().append_durable(bytes(i, 10), Class::Durable)).expect("append_durable"));
            let (g, s) = issued.last().unwrap().parts();
            let p = match rng.random_range(0..3) {
                0 => issued[rng.random_range(0..issued.len())],
                1 => at(rng.random_range(0..=g), rng.random_range(0..=s + 1)),
                _ => at(g, s + 1),
            };
            let (_, removed) = trim(fx.j(), p).unwrap_or_else(|e| panic!("seed {seed}: trim_before {p}: {e}"));
            tally[3] += removed;
        }
        let full = fx.drain(Start::Beginning, ALL);
        tally[0] += u64::from(fx.j().info().generation.get() > 1);
        tally[1] += issued.iter().filter(|p| !full.iter().any(|r| r.0 == **p)).count() as u64;
        tally[2] += full.len() as u64;
        let (top_generation, top_seq) = issued.iter().chain(full.iter().map(|r| &r.0)).max().unwrap().parts();
        for k in 0..50 {
            let p = match k {
                0 => at(0, 0),
                1 => at(u64::MAX, u64::MAX),
                _ if rng.random_bool(0.4) => issued[rng.random_range(0..issued.len())],
                _ => at(rng.random_range(0..=top_generation + 2), rng.random_range(0..=top_seq + 3)),
            };
            let limits = Limits { max_records: rng.random_range(0..6), max_bytes: rng.random_range(0..64 * KIB) };
            let want: Vec<_> = full.iter().filter(|r| r.0 >= p).cloned().collect();
            let got = fx.drain(Start::AtOrAfter(p), limits);
            let show = |v: &[(Position, Class, Vec<u8>)]| v.iter().map(|r| r.0).collect::<Vec<_>>();
            assert!(got == want, "seed {seed}, {p:?}: got {:?}, want {:?}", show(&got), show(&want));
        }
        fx.close();
    }
    // Shows the workload reached what it is for: crash opens, positions lost, skipped or trimmed, and trims.
    eprintln!(
        "at_or_after_equals_filtered_full_read: {} seeds with a crash open, {} issued positions lost, skipped or \
         trimmed, {} records read, {} segments trimmed",
        tally[0], tally[1], tally[2], tally[3]
    );
}

/// RF 1: positions at the extremes of `from_parts` neither panic nor overflow.
#[test]
fn at_or_after_extreme_positions() {
    let low = at(0, 0);
    let high = at(u64::MAX, u64::MAX);
    let fx = open(9);
    // An empty journal.
    for p in [low, high] {
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert!(batch.records.is_empty(), "{p:?}");
        assert_eq!(batch.next, Start::AtOrAfter(p));
    }
    let written: Vec<Position> = (1..=3).map(|i| fx.durable(i)).collect();
    for limits in [ALL, Limits { max_records: 1, max_bytes: 0 }] {
        let want = fx.read(Start::Beginning, limits);
        for p in [low, at(0, u64::MAX)] {
            let got = fx.read(Start::AtOrAfter(p), limits);
            assert_eq!(content(&got), content(&want), "{p:?}");
            assert_eq!(got.next, want.next, "{p:?}");
        }
    }
    assert_eq!(positions(&fx.follow_first(Start::AtOrAfter(low)).unwrap().expect("a batch")), written);
    for p in [high, at(1, u64::MAX), at(u64::MAX, 0)] {
        let batch = fx.read(Start::AtOrAfter(p), ALL);
        assert!(batch.records.is_empty(), "{p:?}");
        assert_eq!(batch.next, Start::AtOrAfter(p));
    }
    for p in [low, high, at(1, u64::MAX)] {
        for start in [Start::At(p), Start::After(p)] {
            assert!(is_unknown(&fx.j().read(start, ALL), p), "{start:?}");
        }
    }
    fx.close();
}
