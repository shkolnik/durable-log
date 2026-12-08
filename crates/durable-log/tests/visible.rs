#![cfg(feature = "fault-injection")]
//! `visible` and `visible_after`: the visible end without I/O (spec 11, R3; plan v0.2 gate 1, unit B).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedKind, scan_main};
use durable_log::{Class, Error, FailAction, Journal, Options, Position, SimOp, SimStorage, TestClock, TestEnv};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
const ALL_OPS: [SimOp; 8] = [
    SimOp::Write,
    SimOp::SyncData,
    SimOp::SyncDir,
    SimOp::Rename,
    SimOp::Remove,
    SimOp::Create,
    SimOp::Read,
    SimOp::Open,
];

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

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + HANG;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

fn create(seed: u64) -> Fx {
    create_armed(seed, |_| {})
}

/// Opens a new journal; `arm` runs on the test env first.
fn create_armed(seed: u64, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (env, sim, clock) = TestEnv::sim(seed);
    arm(&env);
    let journal = Journal::open_with(DIR, Options::default(), &env).expect("create");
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

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    fn close(&mut self) -> durable_log::Result<()> {
        let journal = self.journal.take().expect("open");
        let result = self.block(journal.close());
        self.wait_threads();
        result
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

    /// Spawns an append of `record(i)` that the writer will hold at `writer.before_publish`; returns once it is
    /// held.
    fn held_append(&self, i: u64) -> tokio::task::JoinHandle<durable_log::Result<Position>> {
        self.env.failpoints.set("writer.before_publish", FailAction::Hold, 0);
        let j = self.j().clone();
        let task = self.rt.spawn(async move { j.append(record(i), Class::Durable).await });
        wait_held(&self.env, "writer.before_publish");
        task
    }
}

#[test]
fn visible_is_none_when_empty() {
    let mut fx = create(1);
    assert_eq!(fx.j().visible(), None);
    fx.close().unwrap();
}

#[test]
fn visible_tracks_appends() {
    let mut fx = create(2);
    for i in 1..=20 {
        let p = fx.append(record(i));
        assert_eq!(fx.j().visible(), Some(p), "after append {i}");
    }
    // A record in the writer but not published is not visible yet.
    let before = fx.j().visible();
    let held = fx.held_append(21);
    assert_eq!(fx.j().visible(), before);
    fx.env.failpoints.release("writer.before_publish");
    let p = fx.block(held).unwrap().unwrap();
    assert_eq!(fx.j().visible(), Some(p));
    fx.close().unwrap();
}

/// After a clean close and after a crash with a lost tail, the visible end is the last record that survived.
#[test]
fn visible_after_reopen_is_last_surviving() {
    let mut fx = create(3);
    let mut last = None;
    for i in 1..=5 {
        last = Some(fx.append(record(i)));
    }
    fx.close().unwrap();
    fx.reopen();
    assert_eq!(fx.j().visible(), last);
    // Certify up to 7, append 8 and 9, then tear 8: 8 and 9 are lost.
    fx.append(record(6));
    let kept = fx.block(fx.j().append_durable(record(7), Class::Durable)).unwrap();
    fx.append(record(8));
    fx.append(record(9));
    fx.kill();
    let frames = scan_main(&*fx.sim, dir()).unwrap();
    let eighth = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == seq(kept) + 1).unwrap();
    fx.sim.flip_bit(&seg_path(eighth.segment), eighth.offset + 2, 4);
    fx.reopen();
    assert_eq!(fx.j().visible(), Some(kept));
    fx.close().unwrap();
}

#[test]
fn visible_after_wakes_on_append() {
    let mut fx = create(4);
    let first = fx.append(record(1));
    let held = fx.held_append(2);
    let mut wait = Box::pin(fx.j().visible_after(Some(first)));
    assert!(poll_once(wait.as_mut()).is_pending(), "visible_after returned while the writer held the record");
    fx.env.failpoints.release("writer.before_publish");
    let p = fx.block(held).unwrap().unwrap();
    assert_eq!(fx.block(wait).unwrap(), Some(p));
    // `None` is below every position.
    assert_eq!(fx.block(fx.j().visible_after(None)).unwrap(), Some(p));
    fx.close().unwrap();
}

/// `seen` from an earlier generation is below every position of this one, whatever its seq; `seen` above the
/// visible end waits.
#[test]
fn visible_after_with_stale_or_future_seen() {
    let mut fx = create(5);
    let old = fx.append(record(1));
    fx.kill();
    fx.reopen();
    let p = fx.append(record(2));
    assert!(p.generation() > old.generation());
    let stale = Position::from_parts(old.parts().0, seq(p) + 100);
    match poll_once(Box::pin(fx.j().visible_after(Some(stale))).as_mut()) {
        Poll::Ready(Ok(got)) => assert_eq!(got, Some(p)),
        other => panic!("visible_after a stale position returned {other:?}"),
    }
    let future = Position::from_parts(p.parts().0, seq(p) + 5);
    let mut wait = Box::pin(fx.j().visible_after(Some(future)));
    assert!(poll_once(wait.as_mut()).is_pending());
    fx.append(record(3));
    assert!(poll_once(wait.as_mut()).is_pending(), "visible_after returned below its seen position");
    drop(wait);
    fx.close().unwrap();
}

#[test]
fn visible_after_returns_closed_and_failed() {
    // Closed: a waiter is woken by the close; a later call returns at once.
    let mut fx = create(6);
    let p = fx.append(record(1));
    let j = fx.j().clone();
    let waiter = fx.rt.spawn(async move { j.visible_after(Some(p)).await });
    let j = fx.j().clone();
    fx.close().unwrap();
    let r = fx.block(waiter).unwrap();
    assert!(matches!(r, Err(Error::Closed)), "{r:?}");
    let r = fx.block(j.visible_after(Some(p)));
    assert!(matches!(r, Err(Error::Closed)), "{r:?}");
    // What is visible is still returned.
    assert_eq!(fx.block(j.visible_after(None)).unwrap(), Some(p));
    drop(j);

    // Failed: a failed sync fails the journal; waiters get the cause.
    let mut fx = create(7);
    let p = fx.append(record(1));
    let j = fx.j().clone();
    let waiter = fx.rt.spawn(async move { j.visible_after(Some(p)).await });
    fx.sim.fail_next(SimOp::SyncData, "00000000000000000001.seg", std::io::ErrorKind::Other);
    let barrier = fx.block(fx.j().wait_durable(p));
    assert!(matches!(barrier, Err(Error::Failed(_))), "{barrier:?}");
    let r = fx.block(waiter).unwrap();
    assert!(matches!(&r, Err(Error::Failed(c)) if c.what.contains("fdatasync")), "{r:?}");
    let r = fx.block(fx.j().visible_after(Some(p)));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    assert!(fx.close().is_err());
}

/// The journal closes while the call is between its watch check and its lifecycle read, and a record is published
/// just before: the call returns that record, not `Closed`.
#[test]
fn visible_after_returns_a_position_published_at_close() {
    let mut fx = create_armed(8, |env| env.failpoints.set("visible.before_end_check", FailAction::Hold, 0));
    let first = fx.append(record(1));
    let j = fx.j().clone();
    // Its own thread and runtime: the failure point parks the thread it runs on.
    let call = thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(j.visible_after(Some(first)))
    });
    wait_held(&fx.env, "visible.before_end_check");
    let p = fx.append(record(2));
    fx.close().unwrap();
    fx.env.failpoints.release("visible.before_end_check");
    let r = bounded(move || call.join().unwrap());
    assert_eq!(r.unwrap(), Some(p));
}

/// `visible` and `visible_after` read no file and touch no storage.
#[test]
fn visible_does_no_io() {
    let mut fx = create(9);
    let mut last = None;
    for i in 1..=10 {
        last = Some(fx.append(record(i)));
    }
    fx.block(fx.j().wait_durable(last.unwrap())).unwrap();
    // Once the sync, preparer and reaper threads park on the test clock, nothing else does I/O.
    wait_for("the clock threads to park", || fx.clock.sleepers() == 3);
    let before = ALL_OPS.map(|op| fx.sim.op_count(op));
    for _ in 0..100 {
        assert_eq!(fx.j().visible(), last);
    }
    assert_eq!(fx.block(fx.j().visible_after(None)).unwrap(), last);
    let after = ALL_OPS.map(|op| fx.sim.op_count(op));
    assert_eq!(before, after, "storage ops by {ALL_OPS:?}");
    assert!(fx.clock.sleepers() == 3, "a thread woke during the check");
    fx.close().unwrap();
}
