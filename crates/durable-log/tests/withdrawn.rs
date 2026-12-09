#![cfg(feature = "fault-injection")]
//! Withdrawn positions (R9, spec 6.2 step 3; plan v0.2 gate 2, unit B): an observer that panics burns its position.
//! A `Withdrawn` frame takes it in place of the record; reads skip it as a gap; it is published, synced and recovered
//! like a record's frame.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedFrame, ScannedKind, queue_free_bytes, reap_bodies, scan_main};
use durable_log::{
    Batch, Class, Error, FailAction, Journal, Limits, OpenMode, Options, Position, SimOp, SimStorage, Start, Storage,
    TestClock, TestEnv,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const KIB: usize = 1 << 10;
const MIB: u64 = 1 << 20;
const DIR: &str = "/j";
const ALL: Limits = Limits { max_records: 10_000, max_bytes: 64 << 20 };
const RESERVED_TAIL: u64 = 192;
const TTL: Duration = Duration::from_secs(3600);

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
    o.reap_ttl = Some(TTL);
    o.reap_segment_size = 256 << 10;
    o
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn frame_bytes(payload: usize) -> u64 {
    (28 + payload as u64).div_ceil(8) * 8
}

fn at(generation: u64, seq: u64) -> Position {
    Position::from_parts(generation, seq)
}

fn positions(batch: &Batch) -> Vec<Position> {
    batch.records.iter().map(|r| r.position).collect()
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

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    #[allow(dead_code)]
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

fn open(seed: u64) -> Fx {
    open_armed(seed, |_| {})
}

fn open_armed(seed: u64, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (env, sim, clock) = TestEnv::sim(seed);
    arm(&env);
    let journal = Journal::open_with(DIR, options(), &env).expect("open");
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

    /// An append whose observer panics; returns the position the error carries, which is the one it was offered.
    fn panicking(&self, bytes: Vec<u8>, class: Class) -> Position {
        let (tx, rx) = std::sync::mpsc::channel();
        let observer = move |p: Position| {
            let _ = tx.send(p);
            panic!("observer");
        };
        let refused = self.block(self.j().append_observed(bytes, class, observer));
        let offered = rx.recv_timeout(HANG).expect("the observer never ran");
        match refused {
            Err(Error::ObserverPanicked { position }) => {
                assert_eq!(position, offered, "the error names another position than the one offered");
                position
            }
            other => panic!("an append whose observer panicked returned {other:?}"),
        }
    }

    fn read(&self, start: Start) -> Batch {
        self.j().read(start, ALL).unwrap_or_else(|e| panic!("read {start:?}: {e}"))
    }

    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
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

fn withdrawn_frames(frames: &[ScannedFrame]) -> Vec<(u64, u64)> {
    frames.iter().filter(|f| f.kind == ScannedKind::Withdrawn).map(|f| (f.generation, f.seq)).collect()
}

/// The error carries `(g, n)`; the next append returns `(g, n + 1)`.
#[test]
fn observer_panic_burns_the_position() {
    let fx = open(1);
    assert_eq!(fx.append(vec![1; 10]), at(1, 1));
    let p = fx.panicking(vec![2; 10], Class::Durable);
    assert_eq!(p, at(1, 2));
    assert_eq!(fx.append(vec![3; 10]), at(1, 3));
    // Two panics in a row burn two positions.
    assert_eq!(fx.panicking(vec![4; 10], Class::Durable), at(1, 4));
    assert_eq!(fx.panicking(vec![5; 10], Class::Durable), at(1, 5));
    assert_eq!(fx.append(vec![6; 10]), at(1, 6));
    assert_eq!(withdrawn_frames(&fx.frames()), vec![(1, 2), (1, 4), (1, 5)]);
    assert_eq!(fx.j().info().appends, 3, "a withdrawn position is not an append");
    fx.close();
}

/// A position an observer stored before it panicked never comes to name a record.
#[test]
fn stored_position_never_names_another_record() {
    let fx = open(2);
    fx.append(vec![1; 10]);
    let p = fx.panicking(vec![2; 10], Class::Durable);
    let later: Vec<Position> = (0..10u8).map(|i| fx.append(vec![i; 20])).collect();
    assert!(later.iter().all(|q| *q > p));
    let batch = fx.read(Start::At(p));
    assert!(batch.records[0].position > p, "read(At(p)) returned {:?}", batch.records[0].position);
    assert_eq!(positions(&batch), later);
    for start in [Start::Beginning, Start::At(p), Start::AtOrAfter(p), Start::After(at(1, 1))] {
        assert!(fx.read(start).records.iter().all(|r| r.position != p), "{start:?} returned a record at {p:?}");
    }
    assert!(fx.frames().iter().all(|f| f.kind != ScannedKind::Record || f.seq != p.parts().1));
    fx.close();
}

/// `At`, `After`, `AtOrAfter`, `latest` and a follower skip a withdrawn position; `Batch::next` moves past it.
#[test]
fn withdrawn_reads_as_a_gap() {
    let fx = open(3);
    let d1 = fx.append(vec![1; 10]);
    let p = fx.panicking(vec![2; 10], Class::Durable);
    // Right after the panic: the newest visible position is the gap.
    assert_eq!(fx.j().visible(), Some(p));
    assert_eq!(fx.block(async { fx.j().latest() }).unwrap().map(|r| r.position), Some(d1));
    let batch = fx.read(Start::At(p));
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(p), "next does not pass the gap");
    let batch = fx.read(Start::After(d1));
    assert!(batch.records.is_empty());
    assert_eq!(batch.next, Start::After(p));
    let mut follower = fx.j().follow(Start::Beginning);
    let first = fx.block(follower.next_batch()).unwrap().expect("a batch");
    assert_eq!(positions(&first), vec![d1]);
    let d3 = fx.append(vec![3; 10]);
    for start in [Start::At(p), Start::After(d1), Start::AtOrAfter(p)] {
        assert_eq!(positions(&fx.read(start)), vec![d3], "{start:?}");
    }
    assert_eq!(positions(&fx.read(Start::Beginning)), vec![d1, d3]);
    let next = fx.block(follower.next_batch()).unwrap().expect("a batch");
    assert_eq!(positions(&next), vec![d3], "the follower");
    let mut from_gap = fx.j().follow(Start::At(p));
    assert_eq!(positions(&fx.block(from_gap.next_batch()).unwrap().expect("a batch")), vec![d3]);
    assert_eq!(fx.j().latest().unwrap().map(|r| r.position), Some(d3));
    // One record per batch: the gap does not count toward the limit.
    let one = fx.j().read(Start::After(d1), Limits { max_records: 1, max_bytes: 1 << 20 }).unwrap();
    assert_eq!(positions(&one), vec![d3]);
    drop((follower, from_gap));
    fx.close();
}

/// A barrier on a withdrawn position waits for its frame's sync, then returns `Ok`.
#[test]
fn barrier_on_withdrawn_position_completes_when_its_frame_is_synced() {
    let fx = open_armed(4, |env| env.failpoints.set("sync.after_capture", FailAction::Hold, 0));
    let p = fx.panicking(vec![1; 10], Class::Durable);
    // Polled once: the barrier asks for a sync and waits. Polled again while that sync is held: it still waits.
    let mut barrier = Box::pin(fx.j().wait_durable(p));
    assert!(poll_once(barrier.as_mut()).is_pending(), "the barrier returned before any sync");
    held(&fx.env, "sync.after_capture");
    assert!(poll_once(barrier.as_mut()).is_pending(), "the barrier returned while the sync was held");
    assert_eq!(fx.j().durable(), None);
    fx.env.failpoints.release("sync.after_capture");
    fx.block(barrier).expect("barrier");
    assert_eq!(fx.j().durable(), Some(p));
    let disk = scan_main(&*fx.sim.disk_snapshot(), dir()).unwrap();
    assert_eq!(withdrawn_frames(&disk), vec![(1, 1)], "the frame is not on disk");
    fx.close();
}

/// A `Withdrawn` frame that survives a kill is a gap forever.
#[test]
fn withdrawn_survives_kill() {
    let mut fx = open(5);
    let d1 = fx.append(vec![1; 10]);
    let p = fx.panicking(vec![2; 10], Class::Durable);
    let d3 = fx.append(vec![3; 10]);
    fx.kill();
    fx.reopen();
    assert_eq!(withdrawn_frames(&fx.frames()), vec![(1, 2)]);
    assert_eq!(positions(&fx.read(Start::Beginning)), vec![d1, d3]);
    assert_eq!(positions(&fx.read(Start::At(p))), vec![d3]);
    fx.block(fx.j().wait_durable(p)).expect("a surviving withdrawn position");
    // The new generation continues after it; nothing is issued at its seq again.
    let next = fx.append(vec![4; 10]);
    assert_eq!(next.parts().1, 4);
    fx.close();
}

/// A `Withdrawn` frame lost with an unsynced tail is a lost position, like a lost record.
#[test]
fn withdrawn_lost_in_power_loss_is_position_lost() {
    let mut fx = open(6);
    let d1 = fx.block(fx.j().append_durable(vec![1; 10], Class::Durable)).unwrap();
    let p = fx.panicking(vec![2; 10], Class::Durable);
    fx.power_loss(6);
    // Whatever the power loss kept of the unsynced frame, tear it, so the test does not depend on the seed.
    if let Some(f) = fx.frames().iter().find(|f| f.kind == ScannedKind::Withdrawn) {
        let h = fx.sim.open(&seg_path(f.segment), OpenMode::ReadWrite).unwrap();
        h.write_all_at(&[0u8; 32], f.offset).unwrap();
        h.sync_data().unwrap();
    }
    fx.reopen();
    assert_eq!(positions(&fx.read(Start::Beginning)), vec![d1]);
    match fx.block(fx.j().wait_durable(p)) {
        Err(Error::PositionLost { position, .. }) => assert_eq!(position, p),
        other => panic!("a lost withdrawn position returned {other:?}"),
    }
    // The new generation issues the seq again, under a new position.
    let again = fx.append(vec![3; 10]);
    assert_eq!(again.parts(), (2, p.parts().1));
    fx.close();
}

/// No reap body is written for a reapable record whose observer panicked.
#[test]
fn observer_panic_on_reapable_writes_no_body() {
    let fx = open(7);
    let p = fx.panicking(vec![2; 100], Class::Reapable);
    assert_eq!(withdrawn_frames(&fx.frames()), vec![(1, p.parts().1)]);
    assert!(fx.frames().iter().all(|f| f.kind != ScannedKind::ReapRef));
    assert!(reap_bodies(&*fx.sim, dir()).unwrap().is_empty(), "a reap body was written");
    fx.close();
}

/// A dedicated reap segment the request held (a body too large for a standard one) is deleted.
#[test]
fn observer_panic_with_dedicated_segment_deletes_it() {
    let fx = open(8);
    let reap_dir = dir().join("reap");
    wait_for("the reap spare", || fx.sim.list(&reap_dir).unwrap() == vec!["00000000000000000001.seg".to_string()]);
    let before = fx.sim.list(&reap_dir).unwrap();
    let creates = fx.sim.op_count(SimOp::Create);
    let p = fx.panicking(vec![2; 300 * KIB], Class::Reapable);
    assert!(fx.sim.op_count(SimOp::Create) > creates, "no dedicated segment was made");
    let mut after = fx.sim.list(&reap_dir).unwrap();
    after.sort();
    let mut before = before;
    before.sort();
    assert_eq!(after, before, "the dedicated segment is still there");
    assert_eq!(withdrawn_frames(&fx.frames()), vec![(1, p.parts().1)]);
    assert!(reap_bodies(&*fx.sim, dir()).unwrap().is_empty());
    fx.close();
}

/// The request's admission bytes are given back.
#[test]
fn observer_panic_returns_its_permits() {
    let fx = open(9);
    let free = queue_free_bytes(fx.j());
    fx.panicking(vec![2; 200 * KIB], Class::Durable);
    assert_eq!(queue_free_bytes(fx.j()), free);
    fx.close();
}

/// The record would end exactly at the data area's last byte: the shorter `Withdrawn` frame takes its place there,
/// in segment 1, with no rollover.
#[test]
fn withdrawn_frame_fits_where_the_record_would() {
    let fx = open(10);
    wait_for("spare 2", || fx.sim.exists(&seg_path(2)).unwrap());
    let frames = fx.frames();
    let last = frames.last().unwrap();
    let mut rem = MIB - RESERVED_TAIL - (last.offset + frame_bytes(last.payload.len()));
    while rem > frame_bytes(300 * KIB) + 1024 {
        fx.append(vec![1; 300 * KIB]);
        rem -= frame_bytes(300 * KIB);
    }
    let len = (rem - 28) as usize;
    let at_offset = MIB - RESERVED_TAIL - rem;
    let p = fx.panicking(vec![2; len], Class::Durable);
    let w = fx.frames().into_iter().find(|f| f.kind == ScannedKind::Withdrawn).unwrap();
    assert_eq!((w.segment, w.offset, w.seq), (1, at_offset, p.parts().1));
    let next = fx.append(vec![3; 10]);
    let f = fx.frames().into_iter().find(|f| f.kind == ScannedKind::Record && f.seq == next.parts().1).unwrap();
    assert_eq!(f.segment, 1, "the next small record fits after the shorter frame");
    fx.close();
}
