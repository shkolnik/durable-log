#![cfg(feature = "fault-injection")]
//! Positions built from their parts are checked where they are used (spec 11; plan v0.2 gate 1, unit B).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedKind, scan_main};
use durable_log::{Class, Error, FailAction, Journal, Limits, Options, Position, SimStorage, Start, TestEnv};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
const LIMITS: Limits = Limits { max_records: 1000, max_bytes: 1 << 20 };

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn record(i: u64) -> Vec<u8> {
    format!("record {i}").into_bytes()
}

fn seq(p: Position) -> u64 {
    p.parts().1
}

/// Polls `f` once with a waker that does nothing.
fn poll_once<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

/// Waits until a thread is parked at `name`; the hang guard turns a thread that never gets there into a failure.
fn wait_held(env: &TestEnv, name: &'static str) {
    let fp = env.failpoints.clone();
    bounded(move || fp.wait_until_held(name));
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

fn create(seed: u64) -> Fx {
    let (env, sim, _clock) = TestEnv::sim(seed);
    let journal = Journal::open_with(DIR, Options::default(), &env).expect("create");
    Fx { env, sim, rt: rt(), journal: Some(journal) }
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

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    fn close(&mut self) {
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
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, Options::default(), &self.env).expect("reopen"));
    }
}

/// Positions made up with `from_parts` get the same answer as stored ones: unknown generation, a seq below a
/// generation's first and a seq not yet issued are `UnknownPosition`; a lost range is `PositionLost`; a surviving
/// range is `Ok` from a barrier and a record from `At`.
#[test]
fn made_up_position_is_classified() {
    let mut fx = create(1);
    for i in 1..=4 {
        fx.append(record(i));
    }
    fx.block(fx.j().append_durable(record(5), Class::Durable)).unwrap();
    for i in 6..=8 {
        fx.append(record(i));
    }
    // A kill, then a torn record 7: generation 1 keeps 1 to 6, and 7 and 8 are lost.
    fx.kill();
    let frames = scan_main(&*fx.sim, dir()).unwrap();
    let seventh = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == 7).unwrap();
    fx.sim.flip_bit(&seg_path(1), seventh.offset + 2, 4);
    fx.reopen();
    assert_eq!(fx.j().info().generation.get(), 2);
    let j = fx.j().clone();

    // Generation not in the table, below every entry, below generation 1's first seq, below generation 2's first
    // seq (7), and in the current generation but not issued yet.
    let unknown = [(5, 1), (0, 1), (1, 0), (2, 3), (2, 7)].map(|(g, s)| Position::from_parts(g, s));
    for p in unknown {
        let r = fx.block(j.wait_durable(p));
        assert!(matches!(r, Err(Error::UnknownPosition(q)) if q == p), "wait_durable {p}: {r:?}");
        let r = j.read(Start::At(p), LIMITS);
        assert!(matches!(r, Err(Error::UnknownPosition(q)) if q == p), "At {p}: {:?}", r.map(|b| b.records.len()));
    }
    // Generation 1 at or above generation 2's first seq.
    let ended = Position::from_parts(1, 6);
    for p in [(1, 7), (1, 8), (1, u64::MAX)].map(|(g, s)| Position::from_parts(g, s)) {
        let r = fx.block(j.wait_durable(p));
        assert!(
            matches!(r, Err(Error::PositionLost { position, generation_ended_at: Some(end) })
                if position == p && end == ended),
            "wait_durable {p}: {r:?}"
        );
        let r = j.read(Start::At(p), LIMITS);
        assert!(matches!(r, Err(Error::PositionLost { .. })), "At {p}: {:?}", r.map(|b| b.records.len()));
    }
    for s in 1..=6 {
        let p = Position::from_parts(1, s);
        fx.block(j.wait_durable(p)).unwrap_or_else(|e| panic!("wait_durable {p}: {e}"));
        let batch = j.read(Start::At(p), Limits { max_records: 1, max_bytes: 1 << 20 }).unwrap();
        assert_eq!(batch.records.len(), 1, "At {p}");
        assert_eq!(batch.records[0].position, p);
        assert_eq!(batch.records[0].bytes, record(s));
    }

    // The trimmed row (gate 3, R10). Generation 2 continues in segment 1, a 1 MiB short segment: two 400 KiB records
    // fit, the third rolls over into segment 2 and is certified there. A trim then drops segment 1.
    let big: Vec<Position> = (0..3).map(|i| fx.append(vec![i; 400 << 10])).collect();
    fx.block(j.wait_durable(big[2])).unwrap();
    assert_eq!(big.iter().map(|&p| seq(p)).collect::<Vec<_>>(), vec![7, 8, 9]);
    let first_kept = big[2];
    let trim = {
        let j = j.clone();
        bounded(move || j.trim_before(first_kept)).expect("trim_before")
    };
    assert_eq!((trim.first_kept, trim.segments_removed), (Some(first_kept), 1));
    // Survived, then trimmed: `At` is `Trimmed`, a barrier `Ok`.
    let trimmed = (1..=6).map(|s| Position::from_parts(1, s)).chain([big[0], big[1]]);
    for p in trimmed {
        fx.block(j.wait_durable(p)).unwrap_or_else(|e| panic!("wait_durable {p}: {e}"));
        let r = j.read(Start::At(p), LIMITS);
        assert!(
            matches!(r, Err(Error::Trimmed { first_kept: f }) if f == first_kept),
            "At {p}: {:?}",
            r.map(|b| b.records.len())
        );
    }
    // The table check comes first: never issued and lost stay what they were, though their seqs are below the floor.
    for p in [(5, 1), (0, 1), (1, 0), (2, 3)].map(|(g, s)| Position::from_parts(g, s)) {
        let r = j.read(Start::At(p), LIMITS);
        assert!(matches!(r, Err(Error::UnknownPosition(q)) if q == p), "At {p}: {:?}", r.map(|b| b.records.len()));
    }
    for p in [(1, 7), (1, 8)].map(|(g, s)| Position::from_parts(g, s)) {
        let r = j.read(Start::At(p), LIMITS);
        assert!(matches!(r, Err(Error::PositionLost { .. })), "At {p}: {:?}", r.map(|b| b.records.len()));
    }
    drop(j);
    fx.close();
}

/// A barrier on a made-up future position returns at once, also while a record that will take a lower seq is in
/// the writer.
#[test]
fn barrier_on_future_position_returns_unknown_at_once() {
    let mut fx = create(2);
    let last = fx.append(record(1));
    fx.env.failpoints.set("writer.before_publish", FailAction::Hold, 0);
    let j = fx.j().clone();
    let held = fx.rt.spawn(async move { j.append(record(2), Class::Durable).await });
    wait_held(&fx.env, "writer.before_publish");
    let future = Position::from_parts(last.parts().0, seq(last) + 2);
    let mut barrier = Box::pin(fx.j().wait_durable(future));
    match poll_once(barrier.as_mut()) {
        Poll::Ready(Err(Error::UnknownPosition(q))) => assert_eq!(q, future),
        other => panic!("a barrier on a future position returned {other:?}"),
    }
    drop(barrier);
    fx.env.failpoints.release("writer.before_publish");
    assert_eq!(fx.block(held).unwrap().unwrap(), Position::from_parts(1, seq(last) + 1));
    fx.close();
}

/// Inside the observer, its own position is issued: a read at it is empty, not `UnknownPosition`, and a barrier
/// started there completes once the record is durable.
#[test]
fn position_offered_to_an_observer_counts_as_issued() {
    let mut fx = create(3);
    fx.append(record(1));
    let (tx, rx) = std::sync::mpsc::channel();
    let j = fx.j().clone();
    let observer = move |p: Position| {
        let read = j.read(Start::At(p), LIMITS).map(|b| (b.records.len(), b.next));
        let mut barrier = Box::pin({
            let j = j.clone();
            async move { j.wait_durable(p).await }
        });
        let first = poll_once(barrier.as_mut());
        let _ = tx.send((p, read, first.is_pending(), barrier));
    };
    let j = fx.j().clone();
    let append = fx.rt.spawn(async move { j.append_observed(record(2), Class::Durable, observer).await });
    let (p, read, pending, barrier) = rx.recv_timeout(HANG).expect("the observer never ran");
    assert_eq!(p, Position::from_parts(1, 2));
    assert_eq!(read.unwrap(), (0, Start::At(p)), "a read at the observer's own position");
    assert!(pending, "a barrier on the observer's own position did not wait");
    assert_eq!(fx.block(append).unwrap().unwrap(), p);
    fx.block(barrier).unwrap();
    assert!(fx.j().durable() >= Some(p));

    // After a panic (R9): the observer's position stays issued. Held after the panic and before the publish of its
    // `Withdrawn` frame, a read at it is empty and a barrier on it waits; the barrier returns once the frame is
    // durable.
    fx.env.failpoints.set("writer.before_publish", FailAction::Hold, 0);
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = move |p: Position| {
        let _ = tx.send(p);
        panic!("observer");
    };
    let j = fx.j().clone();
    let append = fx.rt.spawn(async move { j.append_observed(record(3), Class::Durable, observer).await });
    wait_held(&fx.env, "writer.before_publish");
    let q = rx.recv_timeout(HANG).expect("the observer never ran");
    assert_eq!(q, Position::from_parts(1, 3));
    let read = fx.j().read(Start::At(q), LIMITS).map(|b| (b.records.len(), b.next));
    assert_eq!(read.unwrap(), (0, Start::At(q)), "a read at a position whose observer panicked");
    let mut barrier = Box::pin({
        let j = fx.j().clone();
        async move { j.wait_durable(q).await }
    });
    let first = poll_once(barrier.as_mut());
    assert!(first.is_pending(), "a barrier on a position whose observer panicked returned {first:?}");
    fx.env.failpoints.release("writer.before_publish");
    match fx.block(append).unwrap() {
        Err(Error::ObserverPanicked { position }) => assert_eq!(position, q),
        other => panic!("{other:?}"),
    }
    fx.block(barrier).unwrap();
    assert!(fx.j().durable() >= Some(q));
    fx.close();
}

/// RF 1: the smallest and largest positions are never issued; neither panics nor overflows.
#[test]
fn extreme_positions_are_unknown() {
    let mut fx = create(4);
    fx.append(record(1));
    for p in [Position::from_parts(0, 0), Position::from_parts(u64::MAX, u64::MAX)] {
        let r = fx.block(fx.j().wait_durable(p));
        assert!(matches!(r, Err(Error::UnknownPosition(q)) if q == p), "{p}: {r:?}");
    }
    fx.close();
}
