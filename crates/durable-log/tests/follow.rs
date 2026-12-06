#![cfg(feature = "fault-injection")]
//! Followers on simulated storage: every record once and in order, no lost wake-up, catching up, the end on close,
//! and never keeping the journal alive or blocking close (plan gate 4, unit B).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::{
    Batch, Class, Error, FailAction, Follower, Journal, Limits, Options, Position, SimOp, SimStorage, Start, TestEnv,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const MIB: usize = 1 << 20;
const KIB: usize = 1 << 10;
const DIR: &str = "/j";
const AFTER_READ: &str = "follow.after_read";
/// The first segment, where these tests' records live. A sync fault aimed at `main/` alone could hit the preparer's
/// spare instead.
const ACTIVE_SEG: &str = "main/00000000000000000001.seg";

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap()
}

/// Deterministic record bytes, 1 to 200 bytes long; one in 100 is 100 KiB, so followers cross segments.
fn record(seed: u64, i: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed.wrapping_mul(1_000_003).wrapping_add(i));
    let len = if i % 100 == 99 { 100 * KIB } else { rng.random_range(1..=200) };
    (0..len).map(|_| rng.random()).collect()
}

/// 1 MiB segments, so followers cross rollovers.
fn small_segments() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    o
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Journal,
}

fn open(seed: u64) -> Fx {
    let (env, sim, _clock) = TestEnv::sim(seed);
    let journal = Journal::open_with(DIR, small_segments(), &env).expect("open");
    Fx { env, sim, rt: rt(), journal }
}

impl Fx {
    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, bytes: Vec<u8>) -> Position {
        self.block(self.journal.append(bytes, Class::Durable)).expect("append")
    }

    fn append_many(&self, seed: u64, n: u64) -> Vec<(Position, Vec<u8>)> {
        (0..n)
            .map(|i| {
                let bytes = record(seed, i);
                (self.append(bytes.clone()), bytes)
            })
            .collect()
    }

    /// Closes this handle and waits for every journal thread to exit.
    fn close(self) -> durable_log::Result<()> {
        let Fx { env, rt, journal, .. } = self;
        let result = rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") });
        bounded(move || env.threads.wait_all_exited());
        result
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

fn wait_held(env: &TestEnv, name: &'static str) {
    let fp = env.failpoints.clone();
    bounded(move || fp.wait_until_held(name));
}

fn assert_same(got: &[(Position, Vec<u8>)], want: &[(Position, Vec<u8>)]) {
    assert_eq!(got.len(), want.len(), "record count");
    for (i, (g, w)) in got.iter().zip(want).enumerate() {
        assert_eq!(g, w, "record {i}");
    }
}

fn pairs(batch: &Batch) -> Vec<(Position, Vec<u8>)> {
    batch.records.iter().map(|r| (r.position, r.bytes.clone())).collect()
}

/// Calls `next_batch` until `n` records arrived.
async fn collect(follower: &mut Follower, n: usize) -> (Vec<(Position, Vec<u8>)>, usize) {
    let mut got = Vec::new();
    let mut batches = 0;
    while got.len() < n {
        let batch = follower.next_batch().await.unwrap().expect("the follower ended early");
        assert!(!batch.records.is_empty(), "next_batch returned an empty batch");
        batches += 1;
        got.extend(pairs(&batch));
    }
    (got, batches)
}

#[test]
fn follower_sees_every_record_once() {
    let fx = open(1);
    let mut follower = fx.journal.follow(Start::Beginning);
    let reader = fx.rt.spawn(async move { collect(&mut follower, 5000).await.0 });
    // Two appenders: the follower must see their records in position order.
    let appended: Vec<(Position, Vec<u8>)> = fx.block(async {
        let mut tasks = Vec::new();
        for t in 0..2u64 {
            let j = fx.journal.clone();
            tasks.push(tokio::spawn(async move {
                let mut out = Vec::new();
                for i in 0..2500u64 {
                    let bytes = record(10 + t, i);
                    out.push((j.append(bytes.clone(), Class::Durable).await.unwrap(), bytes));
                }
                out
            }));
        }
        let mut all = Vec::new();
        for t in tasks {
            all.extend(t.await.unwrap());
        }
        all
    });
    let want: Vec<(Position, Vec<u8>)> = appended.into_iter().collect::<BTreeMap<_, _>>().into_iter().collect();
    let got = fx.block(reader).unwrap();
    assert_same(&got, &want);
    fx.close().unwrap();
}

#[test]
fn wakeup_between_read_and_wait_is_not_lost() {
    let fx = open(2);
    let before = fx.append_many(2, 3);
    let mut follower = fx.journal.follow(Start::Beginning);
    let first = fx.block(follower.next_batch()).unwrap().unwrap();
    assert_same(&pairs(&first), &before);
    // Caught up: the next read is empty. Park the follower after that read and before it waits.
    fx.env.failpoints.set(AFTER_READ, FailAction::Hold, 0);
    let task = fx.rt.spawn(async move {
        let batch = follower.next_batch().await;
        (batch, follower)
    });
    wait_held(&fx.env, AFTER_READ);
    let p = fx.append(b"while parked".to_vec());
    fx.env.failpoints.release(AFTER_READ);
    let (batch, _follower) = fx.block(task).unwrap();
    let batch = batch.unwrap().unwrap();
    assert_same(&pairs(&batch), &[(p, b"while parked".to_vec())]);
    fx.close().unwrap();
}

#[test]
fn slow_follower_catches_up() {
    let fx = open(3);
    let mut want = fx.append_many(3, 3500);
    let mut follower = fx.journal.follow(Start::Beginning);
    // Park the follower after its first read while 1,500 more records arrive.
    fx.env.failpoints.set(AFTER_READ, FailAction::Hold, 0);
    let task = fx.rt.spawn(async move {
        let out = collect(&mut follower, 5000).await;
        (out, follower)
    });
    wait_held(&fx.env, AFTER_READ);
    want.extend(fx.append_many(4, 1500));
    fx.env.failpoints.release(AFTER_READ);
    let ((got, batches), mut follower) = fx.block(task).unwrap();
    assert_same(&got, &want);
    assert!(batches >= 5, "{batches} batches: the default limit is 1,000 records");
    // Caught up: the next record arrives through a wait.
    let task = fx.rt.spawn(async move { follower.next_batch().await });
    let p = fx.append(b"tail".to_vec());
    let tail = fx.block(task).unwrap().unwrap().unwrap();
    assert_same(&pairs(&tail), &[(p, b"tail".to_vec())]);
    fx.close().unwrap();
}

#[test]
fn follower_ends_on_close() {
    // Closed while waiting, with another handle still alive.
    let fx = open(4);
    let want = fx.append_many(4, 10);
    let other = fx.journal.clone();
    let mut follower = fx.journal.follow(Start::Beginning);
    let task = fx.rt.spawn(async move {
        let (got, _) = collect(&mut follower, 10).await;
        let end = follower.next_batch().await;
        let again = follower.next_batch().await;
        let changed = follower.changed().await;
        (got, end, again, changed)
    });
    let env = fx.env.clone();
    let rt = {
        let Fx { rt, journal, .. } = fx;
        rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") }).unwrap();
        bounded(move || env.threads.wait_all_exited());
        rt
    };
    let (got, end, again, changed) =
        rt.block_on(async { tokio::time::timeout(HANG, task).await.expect("hung") }).unwrap();
    assert_same(&got, &want);
    assert!(matches!(end, Ok(None)), "{end:?}");
    assert!(matches!(again, Ok(None)), "{again:?}");
    assert!(matches!(changed, Ok(false)), "{changed:?}");
    drop(other);

    // Closed between the follower's empty read and its wait.
    let fx = open(5);
    fx.append_many(5, 2);
    let other = fx.journal.clone();
    let mut follower = fx.journal.follow(Start::After(fx.journal.latest().unwrap().unwrap().position));
    fx.env.failpoints.set(AFTER_READ, FailAction::Hold, 0);
    let task = fx.rt.spawn(async move { follower.next_batch().await });
    wait_held(&fx.env, AFTER_READ);
    let (env, sim) = (fx.env.clone(), fx.sim.clone());
    let Fx { rt, journal, .. } = fx;
    rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") }).unwrap();
    bounded({
        let env = env.clone();
        move || env.threads.wait_all_exited()
    });
    env.failpoints.release(AFTER_READ);
    let end = rt.block_on(async { tokio::time::timeout(HANG, task).await.expect("hung") }).unwrap();
    assert!(matches!(end, Ok(None)), "{end:?}");
    drop((other, sim));
}

#[test]
fn follower_does_not_keep_journal_alive() {
    let fx = open(6);
    let want = fx.append_many(6, 5);
    let mut follower = fx.journal.follow(Start::Beginning);
    let mut idle = fx.journal.follow(Start::Beginning);
    let Fx { env, rt, journal, .. } = fx;
    // Every handle dropped without close: the threads drain and exit on their own, followers or not.
    drop(journal);
    bounded({
        let env = env.clone();
        move || env.threads.wait_all_exited()
    });
    let end = rt.block_on(async { tokio::time::timeout(HANG, follower.next_batch()).await.expect("hung") });
    assert!(matches!(end, Ok(None)), "{end:?}");
    let changed = rt.block_on(async { tokio::time::timeout(HANG, idle.changed()).await.expect("hung") });
    assert!(matches!(changed, Ok(false)), "{changed:?}");
    assert!(matches!(idle.read_batch(Limits::default()), Err(Error::Closed)));
    // The lock is free again: a new open in this directory gets past it.
    let reopen = Journal::open_with(DIR, small_segments(), &env);
    assert!(!matches!(reopen, Err(Error::Locked)), "the journal is still locked");
    drop((reopen, want));
}

#[test]
fn changed_is_false_once_every_handle_is_dropped() {
    // The journal's threads can outlive its last handle, and a record they publish then changes the watch. A
    // follower cannot read once the handles are gone, so `changed` still reports the end.
    let fx = open(14);
    fx.append_many(14, 2);
    let mut idle = fx.journal.follow(Start::After(fx.journal.latest().unwrap().unwrap().position));
    let mut follower = fx.journal.follow(Start::Beginning);
    // The writer parks after it publishes the next record and before it replies.
    fx.env.failpoints.set("writer.before_reply", FailAction::Hold, 0);
    let j = fx.journal.clone();
    let pending = fx.rt.spawn(async move { j.append(b"published".to_vec(), Class::Durable).await });
    wait_held(&fx.env, "writer.before_reply");
    // Drop every handle: the parked append's (by cancelling it) and the test's.
    pending.abort();
    assert!(fx.block(pending).unwrap_err().is_cancelled());
    let Fx { env, rt, journal, .. } = fx;
    drop(journal);
    let changed = rt.block_on(async { tokio::time::timeout(HANG, idle.changed()).await.expect("hung") });
    assert!(matches!(changed, Ok(false)), "{changed:?}");
    let end = rt.block_on(async { tokio::time::timeout(HANG, follower.next_batch()).await.expect("hung") });
    assert!(matches!(end, Ok(None)), "{end:?}");
    env.failpoints.release("writer.before_reply");
    bounded(move || env.threads.wait_all_exited());
}

#[test]
fn follower_does_not_block_close() {
    let fx = open(7);
    let want = fx.append_many(7, 20);
    let mut follower = fx.journal.follow(Start::Beginning);
    // Park the follower inside its read, holding the journal for that read.
    fx.env.failpoints.set(AFTER_READ, FailAction::Hold, 0);
    let task = fx.rt.spawn(async move {
        let first = follower.next_batch().await;
        let end = follower.next_batch().await;
        (first, end)
    });
    wait_held(&fx.env, AFTER_READ);
    let env = fx.env.clone();
    let rt = {
        let Fx { rt, journal, .. } = fx;
        rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") }).unwrap();
        rt
    };
    bounded({
        let env = env.clone();
        move || env.threads.wait_all_exited()
    });
    env.failpoints.release(AFTER_READ);
    let (first, end) = rt.block_on(async { tokio::time::timeout(HANG, task).await.expect("hung") }).unwrap();
    assert_same(&pairs(&first.unwrap().unwrap()), &want);
    assert!(matches!(end, Ok(None)), "{end:?}");
}

#[test]
fn blocking_read_batch_and_changed() {
    let fx = open(8);
    let want = fx.append_many(8, 30);
    let mut follower = fx.journal.follow(Start::At(want[10].0));
    let batch = follower.read_batch(Limits { max_records: 5, max_bytes: MIB }).unwrap();
    assert_same(&pairs(&batch), &want[10..15]);
    let batch = follower.read_batch(Limits::default()).unwrap();
    assert_same(&pairs(&batch), &want[15..]);
    assert!(follower.read_batch(Limits::default()).unwrap().records.is_empty());
    // `changed` waits for the next append; it does no I/O.
    let task = fx.rt.spawn(async move {
        let changed = follower.changed().await;
        (changed, follower)
    });
    let p = fx.append(b"next".to_vec());
    let (changed, mut follower) = fx.block(task).unwrap();
    assert!(changed.unwrap());
    assert_same(&pairs(&follower.read_batch(Limits::default()).unwrap()), &[(p, b"next".to_vec())]);
    fx.close().unwrap();
}

#[test]
fn follower_reports_failure_once_caught_up() {
    let fx = open(9);
    let want = fx.append_many(9, 4);
    let mut follower = fx.journal.follow(Start::Beginning);
    fx.sim.fail_next(SimOp::SyncData, ACTIVE_SEG, std::io::ErrorKind::Other);
    let r = fx.block(fx.journal.wait_durable(want[3].0));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    // Visible records still arrive; then the failure.
    let batch = fx.block(follower.next_batch()).unwrap().unwrap();
    assert_same(&pairs(&batch), &want);
    let end = fx.block(follower.next_batch());
    assert!(matches!(end, Err(Error::Failed(_))), "{end:?}");
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}

#[test]
fn follower_start_errors() {
    let fx = open(10);
    fx.append_many(10, 3);
    let mut follower = fx.journal.follow(Start::At("g1.50".parse().unwrap()));
    let r = fx.block(follower.next_batch());
    assert!(matches!(r, Err(Error::UnknownPosition(_))), "{r:?}");
    // The cursor stays: the error repeats.
    let r = fx.block(follower.next_batch());
    assert!(matches!(r, Err(Error::UnknownPosition(_))), "{r:?}");
    fx.close().unwrap();
}

const END_CHECK: &str = "follow.before_end_check";

type NextResult = durable_log::Result<Option<Batch>>;

/// Parks a caught-up follower in `changed`, after its first watch check and before it reads the lifecycle. The
/// returned task calls `next_batch` twice.
fn park_in_end_check(fx: &Fx, mut follower: Follower) -> tokio::task::JoinHandle<(NextResult, NextResult)> {
    fx.env.failpoints.set(END_CHECK, FailAction::Hold, 0);
    let task = fx.rt.spawn(async move {
        let first = follower.next_batch().await;
        let second = follower.next_batch().await;
        (first, second)
    });
    wait_held(&fx.env, END_CHECK);
    task
}

#[test]
fn record_published_before_close_is_returned() {
    let fx = open(11);
    let before = fx.append_many(11, 3);
    let other = fx.journal.clone();
    let mut follower = fx.journal.follow(Start::Beginning);
    assert_same(&pairs(&fx.block(follower.next_batch()).unwrap().unwrap()), &before);
    let task = park_in_end_check(&fx, follower);
    // While the follower is parked: a record becomes visible, then the journal closes.
    let p = fx.append(b"last".to_vec());
    let env = fx.env.clone();
    let Fx { rt, journal, .. } = fx;
    rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") }).unwrap();
    bounded({
        let env = env.clone();
        move || env.threads.wait_all_exited()
    });
    env.failpoints.release(END_CHECK);
    let (first, second) = rt.block_on(async { tokio::time::timeout(HANG, task).await.expect("hung") }).unwrap();
    let first = first.unwrap().expect("the follower ended with a visible record unread");
    assert_same(&pairs(&first), &[(p, b"last".to_vec())]);
    assert!(matches!(second, Ok(None)), "{second:?}");
    drop(other);
}

#[test]
fn record_published_before_failure_is_returned() {
    let fx = open(12);
    let before = fx.append_many(12, 3);
    let mut follower = fx.journal.follow(Start::Beginning);
    assert_same(&pairs(&fx.block(follower.next_batch()).unwrap().unwrap()), &before);
    let task = park_in_end_check(&fx, follower);
    // While the follower is parked: a record becomes visible, then the journal fails.
    let p = fx.append(b"last".to_vec());
    fx.sim.fail_next(SimOp::SyncData, ACTIVE_SEG, std::io::ErrorKind::Other);
    let r = fx.block(fx.journal.wait_durable(p));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    fx.env.failpoints.release(END_CHECK);
    let (first, second) = fx.block(task).unwrap();
    let first = first.expect("the follower failed with a visible record unread").unwrap();
    assert_same(&pairs(&first), &[(p, b"last".to_vec())]);
    assert!(matches!(second, Err(Error::Failed(_))), "{second:?}");
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}

#[test]
fn batch_published_after_failure_comes_on_a_later_call() {
    let fx = open(13);
    let before = fx.append_many(13, 3);
    let mut follower = fx.journal.follow(Start::Beginning);
    assert_same(&pairs(&fx.block(follower.next_batch()).unwrap().unwrap()), &before);
    // The writer parks with a record in the file but not yet visible.
    fx.env.failpoints.set("writer.before_publish", FailAction::Hold, 0);
    let j = fx.journal.clone();
    let pending = fx.rt.spawn(async move { j.append(b"late".to_vec(), Class::Durable).await });
    wait_held(&fx.env, "writer.before_publish");
    // The journal fails; the follower has nothing unread, so it reports the failure.
    fx.sim.fail_next(SimOp::SyncData, ACTIVE_SEG, std::io::ErrorKind::Other);
    let r = fx.block(fx.journal.wait_durable(before[2].0));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    let end = fx.block(follower.next_batch());
    assert!(matches!(end, Err(Error::Failed(_))), "{end:?}");
    // The writer publishes its batch after the failure: the next call returns it, then the failure again.
    fx.env.failpoints.release("writer.before_publish");
    let _ = fx.block(pending).unwrap();
    let late = fx.journal.latest().unwrap().unwrap();
    assert_eq!(late.bytes, b"late");
    let batch = fx.block(follower.next_batch()).unwrap().unwrap();
    assert_same(&pairs(&batch), &[(late.position, b"late".to_vec())]);
    let end = fx.block(follower.next_batch());
    assert!(matches!(end, Err(Error::Failed(_))), "{end:?}");
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}
