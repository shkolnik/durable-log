#![cfg(feature = "fault-injection")]
//! Reads at gaps (plan gate 5, unit C; spec 10 and 11): a start inside a run of expired or reaped records skips the
//! run with progress, a lost position is `PositionLost`, a never-issued one is `UnknownPosition`, for reads and
//! followers alike; `latest` skips expired records.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedKind, scan_main};
use durable_log::{
    Batch, Class, Error, FailAction, Journal, Limits, OpenMode, Options, Position, SimOp, SimStorage, Start, Storage,
    TestClock, TestEnv,
};

mod support;
use support::{pos, seq_of};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
const KIB: usize = 1 << 10;
const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);
const ALL: Limits = Limits { max_records: 10_000, max_bytes: 64 << 20 };
const ONE: Limits = Limits { max_records: 1, max_bytes: 64 << 20 };
/// Clock threads parked when the journal is idle: sync, main preparer, reap preparer, reaper.
const IDLE_SLEEPERS: usize = 4;
const AFTER_READ: &str = "follow.after_read";
const END_CHECK: &str = "follow.before_end_check";

fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = 1 << 20;
    o.max_record = 512 * KIB;
    o.reap_segment_size = 256 << 10;
    o.reap_ttl = Some(TTL);
    o.reap_interval = SECOND;
    o
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn bytes(i: u64, len: usize) -> Vec<u8> {
    (0..len).map(|k| (i as u8).wrapping_mul(31).wrapping_add(k as u8)).collect()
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

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

/// Opens a new journal and waits until the first spares are ready and every clock thread is parked.
fn open(seed: u64) -> Fx {
    open_with(seed, options())
}

fn open_with(seed: u64, options: Options) -> Fx {
    let (env, sim, clock) = TestEnv::sim(seed);
    let journal = Journal::open_with(DIR, options, &env).expect("open");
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

    fn reopen(&mut self) {
        self.reopen_with(options());
    }

    fn reopen_with(&mut self, options: Options) {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options, &self.env).expect("reopen"));
    }
}

fn is_lost(r: &durable_log::Result<impl Sized>, lost: Position, ended_at: Position) -> bool {
    matches!(r, Err(Error::PositionLost { position, generation_ended_at })
        if *position == lost && *generation_ended_at == Some(ended_at))
}

fn is_unknown(r: &durable_log::Result<impl Sized>, never: Position) -> bool {
    matches!(r, Err(Error::UnknownPosition(p)) if *p == never)
}

/// RF5. A start at a reaped position skips the gap with progress, a lost position is `PositionLost`, a never-issued
/// one is `UnknownPosition`; the same for followers, whose cursor stays at an error.
#[test]
fn read_inside_reaped_gap_lost_and_unknown() {
    let mut fx = open(1);
    let d1 = fx.durable(1);
    let r = [fx.reap(2), fx.reap(3), fx.reap(4)];
    let d2 = fx.durable(5);
    fx.step(TTL);
    fx.reap_until_gone(1);
    // Reaped: the body's segment is gone, its positions are gaps.
    for at in [Start::At(r[0]), Start::After(d1)] {
        let batch = fx.read(at, ALL);
        assert_eq!(positions(&batch), vec![d2], "{at:?}");
        assert_eq!(batch.next, Start::After(d2), "{at:?}");
    }
    // d3 is certified; x and y are on file only. A kill, then x torn as a power loss could leave it: both are lost.
    let d3 = fx.block(fx.j().append_durable(bytes(6, 100), Class::Durable)).unwrap();
    let x = fx.append(bytes(7, 200), Class::Durable);
    let y = fx.durable(8);
    fx.kill();
    let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
    let xf = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == seq_of(x)).expect("x on file");
    let h = fx.sim.open(&Path::new(DIR).join(format!("main/{:020}.seg", xf.segment)), OpenMode::ReadWrite).unwrap();
    h.write_all_at(&[0u8; 8], xf.offset + 28 + 200 - 8).unwrap();
    h.sync_data().unwrap();
    drop(h);
    fx.reopen();
    let e = fx.durable(9);
    assert_eq!(e.generation().get(), 2);
    assert_eq!(seq_of(e), seq_of(x), "generation 2 reissues the lost seqs");
    assert!(!fx.reap_files().contains(&1));

    // Reaped, in an earlier generation: skipped, and `next` moves past the gap.
    for start in [Start::At(r[0]), Start::At(r[2]), Start::After(r[0]), Start::After(r[2]), Start::After(d1)] {
        let batch = fx.read(start, ALL);
        assert_eq!(positions(&batch), vec![d2, d3, e], "{start:?}");
        assert_eq!(batch.next, Start::After(e), "{start:?}");
        let batch = fx.read(start, ONE);
        assert_eq!(positions(&batch), vec![d2], "{start:?}: the gap is not counted toward max_records");
        assert_eq!(batch.next, Start::After(d2), "{start:?}");
        let got = fx.follow_first(start).unwrap().expect("a batch");
        assert_eq!(positions(&got), vec![d2, d3, e], "follow {start:?}");
    }
    // Lost.
    for lost in [x, y] {
        for start in [Start::At(lost), Start::After(lost)] {
            assert!(is_lost(&fx.j().read(start, ALL), lost, d3), "{start:?}");
            let mut fol = fx.j().follow(start);
            for call in 0..2 {
                let got = fx.block(fol.next_batch());
                assert!(is_lost(&got, lost, d3), "follow {start:?}, call {call}: {:?}", got.map(|_| ()));
            }
        }
    }
    // Never issued: past the end of the current generation, an unknown generation, below generation 1's first seq.
    for never in [pos(2, seq_of(e) + 1), pos(2, seq_of(e) + 10), pos(7, 1), pos(1, 0), pos(2, seq_of(x) - 1)] {
        for start in [Start::At(never), Start::After(never)] {
            assert!(is_unknown(&fx.j().read(start, ALL), never), "{start:?}");
            let mut fol = fx.j().follow(start);
            for call in 0..2 {
                let got = fx.block(fol.next_batch());
                assert!(is_unknown(&got, never), "follow {start:?}, call {call}: {:?}", got.map(|_| ()));
            }
        }
    }
    assert_eq!(fx.j().latest().unwrap().unwrap().position, e);
    fx.close();
}

/// Expired but not yet reaped (its segment is still on disk): skipped like a reaped record.
#[test]
fn start_at_expired_not_yet_reaped() {
    let fx = open(2);
    let d1 = fx.durable(1);
    let r1 = fx.reap(2);
    let r2 = fx.reap(3);
    let d2 = fx.durable(4);
    assert_eq!(positions(&fx.read(Start::At(r1), ALL)), vec![r1, r2, d2]);
    fx.step(TTL);
    assert!(fx.reap_files().contains(&1), "the segment outlives its records by the roll period");
    for start in [Start::At(r1), Start::At(r2), Start::After(r1), Start::After(d1)] {
        let batch = fx.read(start, ONE);
        assert_eq!(positions(&batch), vec![d2], "{start:?}");
        assert_eq!(batch.next, Start::After(d2), "{start:?}");
        let got = fx.follow_first(start).unwrap().expect("a batch");
        assert_eq!(positions(&got), vec![d2], "follow {start:?}");
    }
    // A start at an expired position with nothing after it: empty, `next` past it, and then no progress.
    let batch = fx.read(Start::After(d2), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(d2));
    let r3 = fx.reap(5);
    fx.step(TTL);
    let batch = fx.read(Start::At(r3), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(r3), "a skipped start still moves next");
    assert_eq!(fx.read(batch.next, ALL), Batch { records: Vec::new(), next: Start::After(r3) });
    assert_eq!(fx.j().latest().unwrap().unwrap().position, d2);
    fx.close();
}

/// A run of skipped records longer than a batch's `max_records`, and longer than a follower's default batch: reads
/// pass the whole run in one batch, a reader loop ends, and a follower with only skipped records ahead waits for the
/// next record instead of reading again.
#[test]
fn skipped_run_longer_than_max_records() {
    let fx = open(3);
    let d1 = fx.durable(1);
    let run = Limits::default().max_records as u64 + 100;
    let refs: Vec<Position> = (0..run).map(|i| fx.reap(100 + i)).collect();
    let last_ref = *refs.last().unwrap();
    fx.step(TTL);

    // Everything after d1 is skipped: one empty batch moves `next` to the end of the run.
    let batch = fx.read(Start::After(d1), Limits { max_records: 3, max_bytes: 64 << 20 });
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(last_ref));
    // A reader loop from the start: d1, then one empty batch that passes the run, then no more progress.
    let mut start = Start::Beginning;
    let mut calls = Vec::new();
    for _ in 0..4 {
        let batch = fx.read(start, ONE);
        calls.push((positions(&batch), batch.next));
        start = batch.next;
    }
    let caught_up = (vec![], Start::After(last_ref));
    assert_eq!(calls, vec![(vec![d1], Start::After(d1)), caught_up.clone(), caught_up.clone(), caught_up]);

    // A follower with only skipped records ahead reads once, finds nothing, and waits on the watch.
    let hits = |name| fx.env.failpoints.hits(name);
    let reads_before = hits(AFTER_READ);
    fx.env.failpoints.set(END_CHECK, FailAction::Hold, 0);
    let mut fol = fx.j().follow(Start::After(d1));
    let task = fx.rt.spawn(async move { fol.next_batch().await });
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held(END_CHECK));
    let reads_at_wait = hits(AFTER_READ) - reads_before;
    // Released before any assertion, so a failure does not leave a runtime worker parked.
    fx.env.failpoints.release(END_CHECK);
    assert_eq!(reads_at_wait, 1, "one read before the wait");
    let d2 = fx.durable(2);
    let got = fx.block(task).unwrap().unwrap().expect("a batch");
    assert_eq!(positions(&got), vec![d2]);
    assert_eq!(hits(AFTER_READ) - reads_before, 2, "one read before the wait and one after the append");

    // With a record after the run, every read and follower start reaches it in one batch.
    for start in [Start::Beginning, Start::After(d1), Start::At(refs[0]), Start::After(refs[5])] {
        let want = if start == Start::Beginning { vec![d1, d2] } else { vec![d2] };
        assert_eq!(positions(&fx.read(start, Limits { max_records: 2, max_bytes: 64 << 20 })), want, "{start:?}");
        assert_eq!(positions(&fx.follow_first(start).unwrap().expect("a batch")), want, "follow {start:?}");
    }
    assert_eq!(fx.j().latest().unwrap().unwrap().position, d2);
    fx.close();
}

/// `latest` returns the last visible record a read would return: an expired or reaped record is skipped, and `None`
/// comes only when every visible record is skipped.
#[test]
fn latest_skips_expired_records() {
    let fx = open(4);
    assert!(fx.j().latest().unwrap().is_none(), "empty journal");
    fx.reap(1);
    let r2 = fx.reap(2);
    assert_eq!(fx.j().latest().unwrap().unwrap().position, r2);
    fx.step(TTL);
    assert!(fx.j().latest().unwrap().is_none(), "every visible record expired");
    let d1 = fx.durable(3);
    assert_eq!(fx.j().latest().unwrap().unwrap().position, d1);
    let r3 = fx.reap(4);
    let latest = fx.j().latest().unwrap().unwrap();
    assert_eq!((latest.position, latest.class, latest.bytes), (r3, Class::Reapable, bytes(4, 50)));
    fx.step(TTL);
    assert_eq!(fx.j().latest().unwrap().unwrap().position, d1, "the expired last record is skipped");
    fx.reap_until_gone(2);
    let latest = fx.j().latest().unwrap().unwrap();
    assert_eq!((latest.position, latest.class, latest.bytes), (d1, Class::Durable, bytes(3, 100)));
    fx.close();
}

/// The last record a read would return lies in an earlier segment than the last visible one, which holds only
/// expired records: `latest` walks back to it.
#[test]
fn latest_walks_back_across_segments() {
    let fx = open(5);
    let d1 = fx.append(bytes(1, 500 * KIB), Class::Durable);
    let d2 = fx.append(bytes(2, 500 * KIB), Class::Durable);
    let segment_of = |p: Position| {
        let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
        frames.iter().find(|f| f.seq == seq_of(p) && f.generation == p.generation().get()).expect("on file").segment
    };
    assert_eq!(segment_of(d2), 1);
    let mut refs = Vec::new();
    for i in 0.. {
        assert!(i < 10_000, "the reapable records never reached segment 2");
        let r = fx.reap(10 + i);
        refs.push(r);
        if segment_of(r) == 2 {
            break;
        }
    }
    for i in 0..5 {
        refs.push(fx.reap(20_000 + i));
    }
    let last = *refs.last().unwrap();
    assert_eq!(fx.j().latest().unwrap().unwrap().position, last);
    fx.step(TTL);
    let latest = fx.j().latest().unwrap().unwrap();
    assert_eq!(latest.position, d2);
    assert!(latest.bytes == bytes(2, 500 * KIB));
    let batch = fx.read(Start::After(d1), ALL);
    assert_eq!(positions(&batch), vec![d2]);
    assert_eq!(batch.next, Start::After(last));
    fx.close();
}

/// After a reopen, the expired tail lies in an earlier generation: reads, followers and `latest` skip it there too.
#[test]
fn expired_tail_of_an_earlier_generation() {
    let mut fx = open(6);
    let d1 = fx.durable(1);
    let r1 = fx.reap(2);
    let r2 = fx.reap(3);
    fx.kill();
    fx.reopen();
    fx.wait_sleepers();
    assert_eq!(fx.j().latest().unwrap().unwrap().position, r2);
    fx.step(TTL);
    assert_eq!(fx.j().latest().unwrap().unwrap().position, d1);
    let batch = fx.read(Start::After(d1), ALL);
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(r2));
    assert_eq!(positions(&fx.read(Start::Beginning, ALL)), vec![d1]);
    let d2 = fx.durable(4);
    assert_eq!(d2.generation().get(), 2);
    assert_eq!(positions(&fx.follow_first(Start::At(r1)).unwrap().expect("a batch")), vec![d2]);
    assert_eq!(fx.j().latest().unwrap().unwrap().position, d2);
    fx.close();
}

/// `latest` walking back reads only the body it returns (spec 10). After a reopen with a shorter TTL, many live
/// reapable records lie before an expired one at the end; the walk notes candidates and reads one body at the end.
#[test]
fn latest_walk_back_reads_one_body() {
    const LIVE: u64 = 40;
    let mut long = options();
    long.reap_ttl = Some(Duration::from_secs(3600));
    let mut fx = open_with(7, long);
    let live: Vec<Position> = (0..LIVE).map(|i| fx.reap(10 + i)).collect();
    let journal = fx.journal.take().unwrap();
    fx.block(journal.close()).expect("close");
    fx.wait_threads();
    fx.reopen();
    fx.wait_sleepers();
    let expiring = fx.reap(100);
    assert_eq!(fx.j().latest().unwrap().unwrap().position, expiring);
    fx.step(TTL);
    let reads = fx.sim.op_count(SimOp::Read);
    let latest = fx.j().latest().unwrap().unwrap();
    let used = fx.sim.op_count(SimOp::Read) - reads;
    assert_eq!((latest.position, latest.bytes), (live[LIVE as usize - 1], bytes(10 + LIVE - 1, 50)));
    assert!(used < LIVE, "latest made {used} reads for {LIVE} live records before the expired one");
    fx.close();
}
