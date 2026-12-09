#![cfg(feature = "fault-injection")]
//! The write path end to end on simulated storage: admission, seq order, observers, the barrier, the size trigger,
//! internal frames, rollover, a full disk, sticky failure and shutdown (plan gate 2, unit C).

use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedFrame, ScannedKind, scan_main};
use durable_log::{
    Class, Error, FailAction, Journal, Options, Position, SimOp, SimStorage, Storage, TestClock, TestEnv,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const MIB: usize = 1 << 20;
const KIB: usize = 1 << 10;
const DIR: &str = "/j";

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap()
}

/// Deterministic record bytes, 1 to 200 bytes long. Gate 3 replaces this with `support::record`.
fn record(seed: u64, i: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed.wrapping_mul(1_000_003).wrapping_add(i));
    let len = rng.random_range(1..=200);
    (0..len).map(|_| rng.random()).collect()
}

/// The seq of a position, from its public encoding.
fn seq(p: Position) -> u64 {
    u64::from_be_bytes(p.encode()[9..17].try_into().unwrap())
}

fn g1(seq: u64) -> Position {
    format!("g1.{seq}").parse().unwrap()
}

/// 1 MiB segments, so tests roll over quickly.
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
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Journal,
}

fn open(seed: u64, options: Options) -> Fx {
    open_armed(seed, options, |_| {})
}

/// Opens a new journal; `arm` runs on the test env first (failure points, faults).
fn open_armed(seed: u64, options: Options, arm: impl FnOnce(&mut TestEnv)) -> Fx {
    let (mut env, sim, clock) = TestEnv::sim(seed);
    arm(&mut env);
    let journal = Journal::open_with(DIR, options, &env).expect("open");
    Fx { env, sim, clock, rt: rt(), journal }
}

impl Fx {
    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, bytes: Vec<u8>) -> durable_log::Result<Position> {
        self.block(self.journal.append(bytes, Class::Durable))
    }

    /// Every valid main frame in the page cache.
    fn cache_frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// Every valid main frame on disk.
    fn disk_frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim.disk_snapshot(), dir()).unwrap()
    }

    /// Waits until the sync, preparer and reaper threads are all parked on the clock.
    fn wait_parked(&self) {
        wait_for("the sync, preparer and reaper threads to park", || self.clock.sleepers() == 3);
    }

    /// Closes, then waits for every journal thread to exit.
    fn close(self) -> durable_log::Result<()> {
        self.close_keep_rt().0
    }

    /// `close`, handing back the runtime, so tasks spawned on it can still be joined: dropping it cancels them.
    fn close_keep_rt(self) -> (durable_log::Result<()>, tokio::runtime::Runtime) {
        let Fx { env, rt, journal, .. } = self;
        let result = rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") });
        bounded(move || env.threads.wait_all_exited());
        (result, rt)
    }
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
    let failpoints = env.failpoints.clone();
    bounded(move || failpoints.wait_until_held(name));
}

fn records(frames: &[ScannedFrame]) -> Vec<&ScannedFrame> {
    frames.iter().filter(|f| f.kind == ScannedKind::Record).collect()
}

/// The certified (generation, seq) a `Checkpoint` frame names.
fn certified(f: &ScannedFrame) -> (u64, u64) {
    assert_eq!(f.kind, ScannedKind::Checkpoint);
    let u = |i: usize| u64::from_le_bytes(f.payload[8 * i..8 * i + 8].try_into().unwrap());
    (u(0), u(1))
}

fn is_failed<T: std::fmt::Debug>(r: &durable_log::Result<T>) -> bool {
    matches!(r, Err(Error::Failed(_)))
}

#[test]
fn append_is_visible_before_durable() {
    let fx = open(1, Options::default());
    let bytes = record(1, 0);
    let p = fx.append(bytes.clone()).unwrap();
    assert_eq!(p, g1(1));
    // No tick, no barrier, no size trigger: nothing synced the record.
    assert_eq!(fx.journal.durable(), None);
    let cached = fx.cache_frames();
    let recs = records(&cached);
    assert_eq!(recs.len(), 1);
    assert_eq!((recs[0].generation, recs[0].seq, &recs[0].payload), (1, 1, &bytes));
    assert!(records(&fx.disk_frames()).is_empty(), "the record reached the disk without a sync");
    assert_eq!(fx.journal.info().appends, 1);
    fx.close().unwrap();
}

#[test]
fn positions_are_dense_and_ordered() {
    let mut options = Options::default();
    options.max_record = 1024;
    let fx = open(2, options);
    let results: Vec<Vec<Position>> = fx.block(async {
        let mut tasks = Vec::new();
        for t in 0..4u64 {
            let j = fx.journal.clone();
            tasks.push(tokio::spawn(async move {
                let mut got = Vec::new();
                for i in 0..200u64 {
                    if t == 1 && i == 50 {
                        // Refused before acceptance: no seq. An observer that panics burns its seq (R9): the
                        // position is withdrawn, never reused.
                        assert!(matches!(j.append(vec![0; 1025], Class::Durable).await, Err(Error::TooLarge { .. })));
                        let refused = j.append_observed(vec![1], Class::Durable, |_| panic!("observer refuses"));
                        match refused.await {
                            Err(Error::ObserverPanicked { position }) => got.push(position),
                            other => panic!("{other:?}"),
                        }
                    }
                    got.push(j.append(record(t, i), Class::Durable).await.unwrap());
                }
                got
            }));
        }
        let mut all = Vec::new();
        for t in tasks {
            all.push(t.await.unwrap());
        }
        all
    });
    for per_task in &results {
        assert!(per_task.windows(2).all(|w| w[0] < w[1]), "a task's positions went backward");
    }
    let mut all: Vec<u64> = results.iter().flatten().map(|p| seq(*p)).collect();
    all.sort_unstable();
    assert_eq!(all, (1..=801).collect::<Vec<_>>());
    assert!(results.iter().flatten().all(|p| p.generation().get() == 1));
    let frames = fx.cache_frames();
    let withdrawn: Vec<u64> = frames.iter().filter(|f| f.kind == ScannedKind::Withdrawn).map(|f| f.seq).collect();
    assert_eq!(withdrawn, vec![seq(results[1][50])]);
    let seqs: Vec<u64> = records(&frames).iter().map(|f| f.seq).collect();
    assert_eq!(seqs, (1..=801).filter(|s| *s != withdrawn[0]).collect::<Vec<_>>());
    fx.close().unwrap();
}

#[test]
fn barrier_waits_for_sync() {
    let fx = open_armed(3, Options::default(), |env| env.failpoints.set("sync.after_capture", FailAction::Hold, 0));
    let p = fx.append(record(3, 0)).unwrap();
    // Polled once: the barrier asks for a sync and waits. Polled again while that sync is held: it still waits.
    let mut barrier = Box::pin(fx.journal.wait_durable(p));
    assert!(poll_once(barrier.as_mut()).is_pending(), "the barrier completed before any sync");
    held(&fx.env, "sync.after_capture");
    assert!(poll_once(barrier.as_mut()).is_pending(), "the barrier completed while the sync was held");
    assert_eq!(fx.journal.durable(), None);
    fx.env.failpoints.release("sync.after_capture");
    fx.block(barrier).unwrap();
    assert!(fx.journal.durable() >= Some(p));
    fx.close().unwrap();
}

#[test]
fn observer_runs_in_order_before_reply() {
    let fx = open(4, Options::default());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let replies: Vec<Position> = fx.block(async {
        let mut handles = Vec::new();
        for i in 0..50u64 {
            let (seen2, j) = (seen.clone(), fx.journal.clone());
            handles.push(tokio::spawn(async move {
                j.append_observed(record(4, i), Class::Durable, move |p| seen2.lock().unwrap().push(p)).await
            }));
        }
        let mut out = Vec::new();
        for h in handles {
            let p = h.await.unwrap().unwrap();
            // The observer ran before the reply.
            assert!(seen.lock().unwrap().contains(&p));
            out.push(p);
        }
        out
    });
    let seen = seen.lock().unwrap().clone();
    // Observers ran on the writer thread in seq order, once each.
    assert_eq!(seen.iter().map(|p| seq(*p)).collect::<Vec<_>>(), (1..=50).collect::<Vec<_>>());
    let mut sorted = replies.clone();
    sorted.sort();
    assert_eq!(sorted, seen);
    fx.close().unwrap();
}

/// R9 (spec 6.2 step 3): an observer that panics burns its seq. A `Withdrawn` frame takes it in place of the record.
#[test]
fn observer_panic_writes_a_withdrawn_frame() {
    let fx = open(5, Options::default());
    assert_eq!(fx.append(record(5, 0)).unwrap(), g1(1));
    let refused = fx.block(fx.journal.append_observed(b"refused".to_vec(), Class::Durable, |_| panic!("no")));
    assert!(matches!(refused, Err(Error::ObserverPanicked { position }) if position == g1(2)), "{refused:?}");
    assert_eq!(fx.append(record(5, 1)).unwrap(), g1(3));
    let frames: Vec<(ScannedKind, u64, Vec<u8>)> = fx
        .cache_frames()
        .iter()
        .filter(|f| matches!(f.kind, ScannedKind::Record | ScannedKind::Withdrawn))
        .map(|f| (f.kind, f.seq, f.payload.clone()))
        .collect();
    assert_eq!(
        frames,
        vec![
            (ScannedKind::Record, 1, record(5, 0)),
            (ScannedKind::Withdrawn, 2, Vec::new()),
            (ScannedKind::Record, 3, record(5, 1))
        ]
    );
    fx.close().unwrap();
}

#[test]
fn size_trigger_syncs_without_tick() {
    let mut options = Options::default();
    options.segment_size = 16 * MIB as u64;
    options.max_record = MIB;
    let fx = open(6, options);
    let mut crossed = None;
    let mut written = 0usize;
    for i in 0..11u64 {
        let p = fx.append(vec![i as u8; MIB]).unwrap();
        written += MIB + 32;
        if crossed.is_none() && written >= 10 * MIB {
            crossed = Some(p);
        }
    }
    let crossed = crossed.unwrap();
    // The clock never moves and no barrier waits: only the size trigger can start this sync.
    wait_for("the size trigger's sync", || fx.journal.durable() >= Some(crossed));
    assert!(fx.journal.info().syncs >= 1);
    fx.close().unwrap();
}

#[test]
fn checkpoint_synced_without_tick() {
    let fx = open(7, Options::default());
    let p = fx.append(record(7, 0)).unwrap();
    fx.block(fx.journal.wait_durable(p)).unwrap();
    // The writer kicked the sync after the `Checkpoint`; once both clock threads park, that sync is done.
    fx.wait_parked();
    let disk = fx.disk_frames();
    let last = disk.last().unwrap();
    assert_eq!(certified(last), (1, 1), "the last frame on disk is not the Checkpoint for g1.1: {last:?}");
    let syncs = fx.sim.op_count(SimOp::SyncData);
    for _ in 0..10 {
        fx.wait_parked();
        fx.clock.advance(Duration::from_millis(100));
    }
    assert_eq!(fx.sim.op_count(SimOp::SyncData), syncs, "an idle journal synced again");
    fx.close().unwrap();
}

/// Gate 2 review M1: a sync woken only by the writer's kick after an internal frame syncs that frame and stops. It
/// asks for no new `Checkpoint`, so passes do not chain while appends keep coming.
#[test]
fn sync_passes_do_not_chain_under_steady_appends() {
    let fx = open(23, Options::default());
    let first = fx.append(record(23, 0)).unwrap();
    let appenders: Vec<_> = (0..4u64)
        .map(|t| {
            let j = fx.journal.clone();
            fx.rt.spawn(async move {
                for i in 0..1000u64 {
                    j.append(record(23, 1 + t * 1000 + i), Class::Durable).await.unwrap();
                }
            })
        })
        .collect();
    // One barrier while the appends run. The clock never moves and the size trigger is far away.
    fx.block(fx.journal.wait_durable(first)).unwrap();
    for a in appenders {
        fx.block(a).unwrap();
    }
    fx.wait_parked();
    // The barrier's pass, then one pass for its `Checkpoint` frame. Nothing else wakes the sync.
    assert_eq!(fx.journal.info().syncs, 2, "sync passes chained");
    assert_eq!(fx.journal.info().skipped_checkpoints, 0);
    fx.close().unwrap();
}

/// R16: exposure runs from the first record write the previous certifying capture did not cover to the publish of
/// `durable`. Two records 30 ms apart; the pass is held before its publish until 200 ms after the first write.
#[test]
fn exposure_runs_from_first_uncaptured_write_to_publish() {
    let fx = open(24, Options::default());
    fx.wait_parked();
    let first = fx.append(record(24, 0)).unwrap();
    // Before the first tick (100 ms after open): nothing wakes.
    fx.clock.advance(Duration::from_millis(30));
    let second = fx.append(record(24, 1)).unwrap();
    assert!(second > first);
    fx.env.failpoints.set("sync.before_publish", FailAction::Hold, 0);
    let j = fx.journal.clone();
    let barrier = fx.rt.spawn(async move { j.wait_durable(second).await });
    held(&fx.env, "sync.before_publish");
    let clock = fx.clock.clone();
    bounded(move || clock.advance(Duration::from_millis(170)));
    fx.env.failpoints.release("sync.before_publish");
    fx.block(barrier).unwrap().unwrap();
    // The `Checkpoint` frame's own sync follows; it certifies nothing new.
    fx.wait_parked();
    let info = fx.journal.info();
    assert_eq!(info.certifies, 1);
    assert_eq!(info.exposure_max, Duration::from_millis(200));
    assert_eq!(info.exposure_total, Duration::from_millis(200));
    fx.close().unwrap();
}

#[test]
fn barrier_not_held_by_spare_fill() {
    // The first fill, spare 2, holds (R8: the open makes a short segment and takes no spare).
    let fx = open_armed(8, small_segments(), |env| env.failpoints.set("preparer.after_fill", FailAction::Hold, 0));
    held(&fx.env, "preparer.after_fill");
    let first = fx.append(record(8, 0)).unwrap();
    // Three 300 KiB records fill segment 1; the fourth needs spare 2.
    for i in 0..3u8 {
        fx.append(vec![i; 300 * KIB]).unwrap();
    }
    // Polled once: the append is admitted and queued for the writer, and it waits for its reply.
    let mut blocked = Box::pin(fx.journal.append(vec![9; 300 * KIB], Class::Durable));
    assert!(poll_once(blocked.as_mut()).is_pending(), "the append returned before the writer had a spare");
    wait_for("the writer to wait for a spare", || fx.journal.info().spare_waits == 1);
    // The writer is waiting for spare 2; it must still serve the sync's Checkpoint request.
    fx.block(fx.journal.wait_durable(first)).unwrap();
    assert!(poll_once(blocked.as_mut()).is_pending(), "the append returned before the writer had a spare");
    fx.env.failpoints.release("preparer.after_fill");
    assert_eq!(fx.block(blocked).unwrap(), g1(5));
    fx.close().unwrap();
}

#[test]
fn sync_failure_fails_waiters_and_new_appends() {
    let fx = open(9, Options::default());
    fx.sim.fail_next(SimOp::SyncData, "00000000000000000001.seg", std::io::ErrorKind::Other);
    let p = fx.append(record(9, 0)).unwrap();
    let barrier = fx.block(fx.journal.wait_durable(p));
    assert!(is_failed(&barrier), "{barrier:?}");
    assert!(is_failed(&fx.append(record(9, 1))));
    assert!(is_failed(&fx.block(fx.journal.wait_durable(p))));
    assert_eq!(fx.journal.durable(), None);
    let closed = fx.close();
    assert!(matches!(&closed, Err(Error::Failed(c)) if c.what.contains("fdatasync")), "{closed:?}");
}

#[test]
fn write_failure_fails_batch() {
    let fx = open(10, Options::default());
    fx.sim.short_write_next("00000000000000000001.seg", 10);
    let results: Vec<durable_log::Result<Position>> = fx.block(async {
        let mut tasks = Vec::new();
        for i in 0..8u64 {
            let j = fx.journal.clone();
            tasks.push(tokio::spawn(async move { j.append(record(10, i), Class::Durable).await }));
        }
        let mut out = Vec::new();
        for t in tasks {
            out.push(t.await.unwrap());
        }
        out
    });
    // The first batch hits the short write; nothing is acknowledged, then or after.
    assert!(results.iter().all(is_failed), "{results:?}");
    assert!(is_failed(&fx.append(record(10, 99))));
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}

#[test]
fn thread_panic_fails_journal() {
    let fx = open_armed(11, Options::default(), |env| env.failpoints.set("sync.after_capture", FailAction::Panic, 0));
    let p = fx.append(record(11, 0)).unwrap();
    let barrier = fx.block(fx.journal.wait_durable(p));
    assert!(matches!(&barrier, Err(Error::Failed(c)) if c.what.contains("panicked")), "{barrier:?}");
    assert!(is_failed(&fx.append(record(11, 1))));
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}

#[test]
fn rollover_activates_spare_and_writes_opening_checkpoint() {
    let fx = open(12, small_segments());
    fx.append(record(12, 0)).unwrap();
    let certified_pos = fx.block(fx.journal.append_durable(record(12, 1), Class::Durable)).unwrap();
    assert_eq!(certified_pos, g1(2));
    let mut last = certified_pos;
    for i in 0..4u8 {
        last = fx.append(vec![i; 300 * KIB]).unwrap();
    }
    assert_eq!(last, g1(6));
    let frames = fx.cache_frames();
    let seg2: Vec<&ScannedFrame> = frames.iter().filter(|f| f.segment == 2).collect();
    assert_eq!(seg2[0].offset, 64);
    // The opening Checkpoint carries the latest certified state.
    assert_eq!(certified(seg2[0]), (1, 2));
    assert_eq!((seg2[1].kind, seg2[1].seq), (ScannedKind::Record, 6));
    let header = fx.sim.read_cache(&seg_path(2)).unwrap();
    let u = |at: usize| u64::from_le_bytes(header[at..at + 8].try_into().unwrap());
    assert_eq!((u(32), u(40)), (1, 6), "activation: generation 1, first seq 6");
    assert!(u(48) > 0, "activated-at is set");
    let header1 = fx.sim.read_cache(&seg_path(1)).unwrap();
    assert_eq!(u64::from_le_bytes(header1[32..40].try_into().unwrap()), 1);
    assert_eq!(u64::from_le_bytes(header1[40..48].try_into().unwrap()), 1);
    fx.close().unwrap();
}

#[test]
fn disk_full_returns_nospace_and_recovers() {
    let fx = open(13, small_segments());
    // Spare 2 is ready (renamed into place); from now on no new spare can be created.
    wait_for("spare 2", || fx.sim.exists(&seg_path(2)).unwrap());
    fx.sim.fail_while(SimOp::Create, "main/", std::io::ErrorKind::StorageFull);
    let big = |i: u64| vec![i as u8; 256 * KIB];
    let mut last_ok = None;
    let mut refused = false;
    for i in 0..10u64 {
        match fx.append(big(i)) {
            Ok(p) => last_ok = Some(p),
            Err(Error::NoSpace) => {
                refused = true;
                break;
            }
            Err(e) => panic!("unexpected {e:?}"),
        }
    }
    assert!(refused, "the disk never filled");
    let last_ok = last_ok.unwrap();
    assert_eq!(last_ok, g1(6), "two segments of three records each");
    // Refused at admission while the flag is set, and the journal stays open.
    let more: Vec<_> = fx.block(async {
        let mut tasks = Vec::new();
        for i in 0..3u64 {
            let j = fx.journal.clone();
            tasks.push(tokio::spawn(async move { j.append(vec![i as u8; 256 * KIB], Class::Durable).await }));
        }
        let mut out = Vec::new();
        for t in tasks {
            out.push(t.await.unwrap());
        }
        out
    });
    assert!(more.iter().all(|r| matches!(r, Err(Error::NoSpace))), "{more:?}");
    assert!(fx.block(fx.journal.wait_durable(last_ok)).is_ok());
    fx.sim.clear_faults();
    fx.wait_parked();
    fx.clock.advance(Duration::from_secs(1));
    // The preparer made spare 3; the next append takes the next seq.
    assert_eq!(fx.append(big(20)).unwrap(), g1(7));
    fx.close().unwrap();
}

#[test]
fn close_drains_and_certifies() {
    let fx = open(14, Options::default());
    let mut last = None;
    for i in 0..20u64 {
        last = Some(fx.append(record(14, i)).unwrap());
    }
    // Racing appends: each is written and certified, or refused with `Closed`. They run on the fixture's runtime,
    // which stays alive until they are joined, so none is cancelled.
    let racers: Vec<_> = (0..8u64)
        .map(|i| {
            let j = fx.journal.clone();
            fx.rt.spawn(async move { j.append(record(14, 100 + i), Class::Durable).await })
        })
        .collect();
    let sim = fx.sim.clone();
    let (closed, rt) = fx.close_keep_rt();
    closed.unwrap();
    for r in racers {
        match rt.block_on(r).unwrap() {
            Ok(p) => last = last.max(Some(p)),
            Err(Error::Closed) => {}
            Err(e) => panic!("unexpected {e:?}"),
        }
    }
    let last = last.unwrap();
    let disk = scan_main(&*sim.disk_snapshot(), dir()).unwrap();
    let final_frame = disk.last().unwrap();
    assert_eq!(certified(final_frame), (1, seq(last)), "the final Checkpoint is not on disk: {final_frame:?}");
    assert_eq!(records(&disk).last().unwrap().seq, seq(last));
}

/// Polls `f` once with a waker that does nothing. A close that returns early is `Ready` on its first poll.
fn poll_once<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

/// Gate 2 review M2: two clones close while the final sync is held. Neither returns, and `LOCK` stays held, until
/// the threads exit. With `cancel_first`, the first close future is dropped after one poll.
fn concurrent_close(seed: u64, cancel_first: bool) {
    let fx = open_armed(seed, Options::default(), |env| env.failpoints.set("sync.after_capture", FailAction::Hold, 0));
    let p = fx.append(record(seed, 0)).unwrap();
    let Fx { env, sim, rt, journal, .. } = fx;
    let second_handle = journal.clone();
    let mut first = Some(Box::pin(journal.close()));
    assert!(poll_once(first.as_mut().unwrap().as_mut()).is_pending(), "close returned before the threads stopped");
    if cancel_first {
        first = None;
    }
    // Nothing synced before close, so the final pass is the first to reach this point.
    held(&env, "sync.after_capture");
    let mut second = Box::pin(second_handle.close());
    assert!(poll_once(second.as_mut()).is_pending(), "a second close returned while the final sync runs");
    let reopen = Journal::open_with(DIR, Options::default(), &env);
    assert!(matches!(reopen, Err(Error::Locked)), "the lock was released early: {:?}", reopen.err());
    env.failpoints.release("sync.after_capture");
    let block = |f: Pin<Box<dyn Future<Output = durable_log::Result<()>>>>| {
        rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("close hung") })
    };
    block(second).unwrap();
    if !cancel_first {
        block(first.take().unwrap()).unwrap();
    }
    let threads = env.threads.clone();
    bounded(move || threads.wait_all_exited());
    let disk = scan_main(&*sim.disk_snapshot(), dir()).unwrap();
    assert_eq!(records(&disk).last().unwrap().seq, seq(p));
    assert_eq!(certified(disk.last().unwrap()), (1, seq(p)));
    // The lock is free: the journal reopens.
    let again = Journal::open_with(DIR, Options::default(), &env).unwrap();
    rt.block_on(again.close()).unwrap();
}

#[test]
fn concurrent_close_waits_for_threads() {
    concurrent_close(24, false);
}

#[test]
fn cancelled_close_does_not_release_early() {
    concurrent_close(25, true);
}

#[test]
fn drop_without_close_does_not_block() {
    let fx = open(15, Options::default());
    let p = fx.append(record(15, 0)).unwrap();
    let Fx { env, sim, rt, journal, .. } = fx;
    rt.block_on(async {
        let dropper = tokio::spawn(async move { drop(journal) });
        tokio::time::timeout(HANG, dropper).await.expect("drop blocked").unwrap();
    });
    let threads = env.threads.clone();
    bounded(move || threads.wait_all_exited());
    // The threads drained and certified on their own.
    let disk = scan_main(&*sim.disk_snapshot(), dir()).unwrap();
    assert_eq!(certified(disk.last().unwrap()), (1, seq(p)));
    // And they released the lock.
    let again = Journal::open_with(DIR, Options::default(), &env).unwrap();
    rt.block_on(again.close()).unwrap();
}

#[test]
fn second_open_is_locked() {
    let fx = open(16, Options::default());
    let second = Journal::open_with(DIR, Options::default(), &fx.env);
    assert!(matches!(second, Err(Error::Locked)), "{:?}", second.err());
    fx.close().unwrap();
}

#[test]
fn invalid_options_create_nothing() {
    let (env, sim, _clock) = TestEnv::sim(18);
    let mut options = Options::default();
    options.max_record = options.segment_size as usize;
    assert!(matches!(Journal::open_with(DIR, options, &env), Err(Error::InvalidOptions(_))));
    assert!(!sim.exists(dir()).unwrap());
}

#[test]
fn wait_durable_checks_the_position() {
    let fx = open(19, Options::default());
    let p = fx.append(record(19, 0)).unwrap();
    let never = g1(2);
    assert!(matches!(fx.block(fx.journal.wait_durable(never)), Err(Error::UnknownPosition(q)) if q == never));
    let zero = g1(0);
    assert!(matches!(fx.block(fx.journal.wait_durable(zero)), Err(Error::UnknownPosition(_))));
    let later: Position = "g2.1".parse().unwrap();
    assert!(matches!(fx.block(fx.journal.wait_durable(later)), Err(Error::UnknownPosition(_))));
    let earlier: Position = "g0.1".parse().unwrap();
    assert!(matches!(fx.block(fx.journal.wait_durable(earlier)), Err(Error::UnknownPosition(_))));
    fx.block(fx.journal.wait_durable(p)).unwrap();
    let info = fx.journal.info();
    assert_eq!(info.generation.get(), 1);
    assert_eq!(info.fs_type.as_deref(), Some("sim"));
    fx.close().unwrap();
}

#[test]
fn reapable_needs_a_ttl() {
    let fx = open(20, Options::default());
    assert!(matches!(fx.block(fx.journal.append(vec![1], Class::Reapable)), Err(Error::NoReapTtl)));
    // Nothing was written for it, and the next record takes seq 1.
    assert_eq!(fx.append(vec![2]).unwrap(), g1(1));
    fx.close().unwrap();
    let mut options = Options::default();
    options.reap_ttl = Some(Duration::from_secs(60));
    let (env, _sim, _clock) = TestEnv::sim(20);
    let j = Journal::open_with(DIR, options, &env).unwrap();
    let r = rt().block_on(j.append(vec![1], Class::Reapable)).unwrap();
    let d = rt().block_on(j.append(vec![2], Class::Durable)).unwrap();
    assert!(r < d);
    let read = j.read(durable_log::Start::After(r), durable_log::Limits::default()).unwrap();
    assert_eq!(read.records.iter().map(|x| x.position).collect::<Vec<_>>(), vec![d]);
    rt().block_on(j.close()).unwrap();
    env.threads.wait_all_exited();
}

#[test]
fn zero_and_max_size_records() {
    let options = small_segments();
    let max = options.max_record;
    let fx = open(21, options);
    let big: Vec<u8> = (0..max).map(|i| (i % 251) as u8).collect();
    assert_eq!(fx.append(Vec::new()).unwrap(), g1(1));
    assert_eq!(fx.append(big.clone()).unwrap(), g1(2));
    let too_large = fx.append(vec![7; max + 1]);
    assert!(matches!(too_large, Err(Error::TooLarge { len, max: m }) if len == max + 1 && m == max));
    assert_eq!(fx.append(vec![3]).unwrap(), g1(3), "the refused record took a seq");
    let frames = fx.cache_frames();
    let recs = records(&frames);
    assert_eq!(recs.len(), 3);
    assert!(recs[0].payload.is_empty());
    assert_eq!(recs[1].payload, big);
    assert_eq!(recs[2].payload, vec![3]);
    fx.close().unwrap();
}

#[test]
fn cancelled_appends_keep_order() {
    let fx = open(22, Options::default());
    let mut rng = StdRng::seed_from_u64(22);
    let mut acked: Vec<(Position, u64)> = Vec::new();
    let mut awaited = 0usize;
    fx.block(async {
        for i in 0..1000u64 {
            let append = fx.journal.append(i.to_le_bytes().to_vec(), Class::Durable);
            // 0: cancelled before its first poll; 1-2: cancelled after a few polls, before or after acceptance;
            // 3: awaited to the end.
            let yields = rng.random_range(0..4u32);
            if yields == 3 {
                acked.push((append.await.unwrap(), i));
                awaited += 1;
                continue;
            }
            let cancel = async {
                for _ in 0..yields {
                    tokio::task::yield_now().await;
                }
            };
            tokio::select! {
                biased;
                _ = cancel => {}
                r = append => acked.push((r.unwrap(), i)),
            }
        }
    });
    // Accepted appends finish even when their caller gave up; close waits for them.
    let sim = fx.sim.clone();
    fx.close().unwrap();
    let frames = scan_main(&*sim, dir()).unwrap();
    let recs = records(&frames);
    let seqs: Vec<u64> = recs.iter().map(|f| f.seq).collect();
    assert_eq!(seqs, (1..=recs.len() as u64).collect::<Vec<_>>(), "survivors are not dense");
    // Payloads are the append index: in acceptance order, never twice.
    let ids: Vec<u64> = recs.iter().map(|f| u64::from_le_bytes(f.payload[..].try_into().unwrap())).collect();
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "out of order or duplicated");
    assert!(acked.windows(2).all(|w| w[0].0 < w[1].0), "acknowledgements out of order");
    let present: HashSet<(u64, u64)> = recs.iter().zip(&ids).map(|(f, id)| (f.seq, *id)).collect();
    for (p, id) in &acked {
        assert!(present.contains(&(seq(*p), *id)), "acknowledged {p} (append {id}) is missing");
    }
    assert!(acked.len() >= awaited && awaited > 0 && acked.len() < 1000, "the seed cancelled nothing or everything");
}

/// An observer that parks the writer thread until the returned sender fires: a hold point on the writer that needs
/// no failure point. The first receiver fires once the writer is parked in it.
fn writer_gate() -> (impl FnOnce(Position) + Send + 'static, std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>)
{
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let (go, go_rx) = std::sync::mpsc::channel::<()>();
    let observer = move |_| {
        let _ = entered_tx.send(());
        let _ = go_rx.recv();
    };
    (observer, entered, go)
}

/// Gate 2 review M4: admission holds `queue_bytes`; a waiter cancelled before acceptance leaves no trace; every
/// answered append gives its bytes back.
#[test]
fn admission_bounds_the_queue_and_returns_permits() {
    let mut options = Options::default();
    options.max_record = 1000;
    // Room for two records of 1000 bytes (each takes its length + 64).
    options.queue_bytes = 2 * 1064;
    let fx = open_armed(26, options, |env| env.failpoints.set("writer.before_reply", FailAction::Hold, 0));
    let rec = |b: u8| vec![b; 1000];
    let j = fx.journal.clone();
    let first = fx.rt.spawn(async move { j.append(rec(1), Class::Durable).await });
    // Written, but held before its reply: its bytes stay admitted.
    held(&fx.env, "writer.before_reply");
    let mut second = Box::pin(fx.journal.append(rec(2), Class::Durable));
    assert!(poll_once(second.as_mut()).is_pending());
    assert_eq!(durable_log::testing::queue_free_bytes(&fx.journal), 0, "the second append was not admitted");
    // The third waits for admission; cancelling it there leaves no record and takes no seq.
    let mut third = Box::pin(fx.journal.append(rec(3), Class::Durable));
    assert!(poll_once(third.as_mut()).is_pending(), "the third append got past a full queue");
    drop(third);
    fx.env.failpoints.release("writer.before_reply");
    assert_eq!(fx.block(first).unwrap().unwrap(), g1(1));
    assert_eq!(fx.block(second).unwrap(), g1(2));
    assert_eq!(durable_log::testing::queue_free_bytes(&fx.journal), 2 * 1064, "admission bytes were not returned");
    assert_eq!(fx.append(rec(4)).unwrap(), g1(3));
    let recs: Vec<(u64, u8)> = records(&fx.cache_frames()).iter().map(|f| (f.seq, f.payload[0])).collect();
    assert_eq!(recs, vec![(1, 1), (2, 2), (3, 4)]);
    assert_eq!(durable_log::testing::queue_free_bytes(&fx.journal), 2 * 1064);
    fx.close().unwrap();
}

/// Gate 2 review M4: the writer dies holding every admission byte (they leave with its batch). Appends parked in
/// admission are released with `Failed`, not left waiting for bytes that never come back.
#[test]
fn admission_waiters_fail_when_the_writer_dies() {
    let mut options = Options::default();
    options.max_record = 2000;
    options.queue_bytes = 2064;
    let fx = open(27, options);
    fx.env.failpoints.set("writer.before_reply", FailAction::Panic, 0);
    let (observer, entered, go) = writer_gate();
    let j = fx.journal.clone();
    let first = fx.rt.spawn(async move { j.append_observed(vec![1; 2000], Class::Durable, observer).await });
    entered.recv_timeout(HANG).expect("the writer never ran the observer");
    let mut waiters: Vec<_> = (0..2u8).map(|i| Box::pin(fx.journal.append(vec![i; 10], Class::Durable))).collect();
    for w in &mut waiters {
        assert!(poll_once(w.as_mut()).is_pending(), "admitted past a full queue");
    }
    go.send(()).unwrap();
    let threads = fx.env.threads.clone();
    bounded(move || threads.wait_all_exited());
    // The threads are gone: a waiter still parked now would wait forever.
    for w in &mut waiters {
        match poll_once(w.as_mut()) {
            Poll::Ready(r) => assert!(is_failed(&r), "{r:?}"),
            Poll::Pending => panic!("an admission waiter was left parked after the writer died"),
        }
    }
    assert!(is_failed(&fx.block(first).unwrap()));
    drop(waiters);
    // The writer keeps its batch in itself, so its drop fails the journal with the panic before any reply sender
    // drops: the caller never sees its reply channel lost first.
    let closed = fx.close();
    assert!(matches!(&closed, Err(Error::Failed(c)) if c.what == "writer thread panicked"), "{closed:?}");
}

/// Records the journal's failure cause at the moment it is dropped.
struct DropProbe {
    check: Box<dyn Fn() -> Option<String> + Send>,
    seen: Arc<Mutex<Option<Option<String>>>>,
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        *self.seen.lock().unwrap() = Some((self.check)());
    }
}

/// Gate 2 re-review minor 2: the writer panics with requests of its batch still in hand (here during a rollover).
/// It fails the journal with the panic before any of them is dropped, so no caller can see its reply channel lost
/// while the journal still looks open.
#[test]
fn writer_panic_fails_the_journal_before_its_batch_drops() {
    let fx = open(31, small_segments());
    wait_for("spare 2", || fx.sim.exists(&seg_path(2)).unwrap());
    let big = |i: u64| vec![i as u8; 256 * KIB];
    // Three per segment: the next big record needs a rollover.
    for i in 0..3u64 {
        assert_eq!(fx.append(big(i)).unwrap(), g1(i + 1));
    }
    fx.env.failpoints.set("writer.activate_header", FailAction::Panic, 0);
    let (gate, entered, go) = writer_gate();
    let j = fx.journal.clone();
    let held = fx.rt.spawn(async move { j.append_observed(vec![7], Class::Durable, gate).await });
    entered.recv_timeout(HANG).expect("the writer never ran the observer");
    // The next batch: one append that needs the rollover, and one behind it whose observer is never run.
    let mut needs_spare = Box::pin(fx.journal.append(big(9), Class::Durable));
    assert!(poll_once(needs_spare.as_mut()).is_pending());
    let seen = Arc::new(Mutex::new(None));
    let probe = DropProbe { check: Box::new(durable_log::testing::failure_check(&fx.journal)), seen: seen.clone() };
    let mut behind = Box::pin(fx.journal.append_observed(vec![8], Class::Durable, move |_| drop(probe)));
    assert!(poll_once(behind.as_mut()).is_pending());
    go.send(()).unwrap();
    assert_eq!(fx.block(held).unwrap().unwrap(), g1(4));
    let threads = fx.env.threads.clone();
    bounded(move || threads.wait_all_exited());
    let panicked = Some("writer thread panicked".to_string());
    assert_eq!(*seen.lock().unwrap(), Some(panicked), "a request was dropped before the journal failed");
    for r in [fx.block(needs_spare), fx.block(behind)] {
        assert!(matches!(&r, Err(Error::Failed(c)) if c.what == "writer thread panicked"), "{r:?}");
    }
    let closed = fx.close();
    assert!(matches!(&closed, Err(Error::Failed(c)) if c.what == "writer thread panicked"), "{closed:?}");
}

/// Gate 2 review M4: with no spare and a full disk, the append that needs a new segment and every append already
/// accepted behind it get `NoSpace`, even one that would still fit.
#[test]
fn nospace_refuses_requests_queued_behind() {
    let mut options = small_segments();
    // One 256 KiB record per batch, so the small one behind it stays queued.
    options.max_batch_bytes = 64 * KIB;
    let fx = open(28, options);
    wait_for("spare 2", || fx.sim.exists(&seg_path(2)).unwrap());
    fx.sim.fail_while(SimOp::Create, "main/", std::io::ErrorKind::StorageFull);
    let big = |i: u64| vec![i as u8; 256 * KIB];
    // Three per segment: segment 2 is then too full for another big record but not for a small one.
    for i in 0..6u64 {
        assert_eq!(fx.append(big(i)).unwrap(), g1(i + 1));
    }
    let (observer, entered, go) = writer_gate();
    let j = fx.journal.clone();
    let held = fx.rt.spawn(async move { j.append_observed(vec![7], Class::Durable, observer).await });
    entered.recv_timeout(HANG).expect("the writer never ran the observer");
    let mut needs_spare = Box::pin(fx.journal.append(big(9), Class::Durable));
    assert!(poll_once(needs_spare.as_mut()).is_pending());
    let mut behind = Box::pin(fx.journal.append(vec![8], Class::Durable));
    assert!(poll_once(behind.as_mut()).is_pending());
    go.send(()).unwrap();
    assert_eq!(fx.block(held).unwrap().unwrap(), g1(7));
    assert!(matches!(fx.block(needs_spare), Err(Error::NoSpace)));
    let behind = fx.block(behind);
    assert!(matches!(behind, Err(Error::NoSpace)), "a request queued behind NoSpace: {behind:?}");
    assert_eq!(records(&fx.cache_frames()).last().unwrap().seq, 7);
    fx.sim.clear_faults();
    fx.close().unwrap();
}

/// Review minor 1: an observer may hand its position to a barrier before the record is visible. That position is
/// issued, not unknown: the barrier waits for it to become visible, then durable.
#[test]
fn wait_durable_accepts_a_position_its_observer_holds() {
    let fx = open(29, Options::default());
    let (pos_tx, pos_rx) = std::sync::mpsc::channel();
    let (go, go_rx) = std::sync::mpsc::channel::<()>();
    let observer = move |p: Position| {
        let _ = pos_tx.send(p);
        let _ = go_rx.recv();
    };
    let j = fx.journal.clone();
    let append = fx.rt.spawn(async move { j.append_observed(record(29, 0), Class::Durable, observer).await });
    let p = pos_rx.recv_timeout(HANG).expect("the observer never ran");
    let mut barrier = Box::pin(fx.journal.wait_durable(p));
    let early = poll_once(barrier.as_mut());
    assert!(early.is_pending(), "a barrier on a position its observer holds returned {early:?}");
    // Past what any observer was offered is still unknown.
    let next = g1(seq(p) + 1);
    assert!(matches!(fx.block(fx.journal.wait_durable(next)), Err(Error::UnknownPosition(q)) if q == next));
    go.send(()).unwrap();
    assert_eq!(fx.block(append).unwrap().unwrap(), p);
    fx.block(barrier).unwrap();
    assert!(fx.journal.durable() >= Some(p));
    fx.close().unwrap();
}

/// R9 replaces gate 2 re-review minor 1 of v1: the position an observer that panicked was offered is issued, and a
/// `Withdrawn` frame holds it. A barrier on it completes once that frame is durable; it is never left to a later
/// record, since no record takes that seq.
#[test]
fn observer_panic_withdraws_the_offered_position() {
    let fx = open(30, Options::default());
    assert_eq!(fx.append(record(30, 0)).unwrap(), g1(1));
    let (pos_tx, pos_rx) = std::sync::mpsc::channel();
    let observer = move |p: Position| {
        let _ = pos_tx.send(p);
        panic!("observer");
    };
    let refused = fx.block(fx.journal.append_observed(record(30, 1), Class::Durable, observer));
    assert!(matches!(refused, Err(Error::ObserverPanicked { .. })), "{refused:?}");
    let p = pos_rx.recv_timeout(HANG).expect("the observer never ran");
    assert_eq!(p, g1(2));
    fx.block(fx.journal.wait_durable(p)).expect("a barrier on a withdrawn position");
    assert!(fx.journal.durable() >= Some(p));
    assert_eq!(fx.append(record(30, 2)).unwrap(), g1(3));
    fx.close().unwrap();
}

/// R16 with R9: a `Withdrawn` frame starts the exposure note like a record. The only write is a panicking observer's
/// append; the pass is held before its publish until 200 ms of test clock after it.
#[test]
fn withdrawn_frame_starts_exposure() {
    let fx = open(31, Options::default());
    fx.wait_parked();
    let refused = fx.block(fx.journal.append_observed(record(31, 0), Class::Durable, |_| panic!("observer")));
    let Err(Error::ObserverPanicked { position: p }) = refused else { panic!("{refused:?}") };
    fx.env.failpoints.set("sync.before_publish", FailAction::Hold, 0);
    let j = fx.journal.clone();
    let barrier = fx.rt.spawn(async move { j.wait_durable(p).await });
    bounded({
        let fp = fx.env.failpoints.clone();
        move || fp.wait_until_held("sync.before_publish")
    });
    let clock = fx.clock.clone();
    bounded(move || clock.advance(Duration::from_millis(200)));
    fx.env.failpoints.release("sync.before_publish");
    fx.block(barrier).unwrap().unwrap();
    fx.wait_parked();
    let info = fx.journal.info();
    assert_eq!(info.certifies, 1);
    assert_eq!(info.exposure_max, Duration::from_millis(200));
    assert_eq!(info.appends, 0);
    fx.close().unwrap();
}

/// A record larger than the data area of a short segment moves on at once; the next segment has the full size
/// (spec 5.2). A new journal starts in a short segment (unit E).
#[test]
fn record_larger_than_short_segment_rolls_at_once() {
    let fx = open_armed(32, small_segments(), |env| env.short_segment = Some(64 * KIB as u64));
    let p = fx.append(vec![7; 100 * KIB]).unwrap();
    assert_eq!(p, g1(1));
    assert_eq!(fx.sim.read_cache(&seg_path(1)).unwrap().len(), 64 * KIB, "the first segment is not short");
    let frames = fx.cache_frames();
    let rec = records(&frames)[0];
    assert_eq!((rec.segment, rec.offset), (2, 64 + 96), "the record is not the first frame after the rollover");
    assert_eq!(fx.sim.read_cache(&seg_path(2)).unwrap().len(), MIB);
    assert!(frames.iter().filter(|f| f.segment == 1).all(|f| f.kind == ScannedKind::GenerationStart));
    fx.close().unwrap();
}

/// The writer leaves a short segment at the first frame that does not fit, for a full-size spare (spec 6.3).
#[test]
fn writer_leaves_a_short_segment_for_a_full_one() {
    let fx = open_armed(33, small_segments(), |env| env.short_segment = Some(64 * KIB as u64));
    assert_eq!(fx.sim.read_cache(&seg_path(1)).unwrap().len(), 64 * KIB, "the first segment is not short");
    let mut last = None;
    for i in 0..40u64 {
        last = Some(fx.append(vec![i as u8; 4 * KIB]).unwrap());
    }
    let frames = fx.cache_frames();
    let seg1: Vec<&ScannedFrame> = frames.iter().filter(|f| f.segment == 1).collect();
    let end1 = seg1.last().map(|f| f.offset + frame_bytes(f.payload.len())).unwrap();
    assert!(end1 + frame_bytes(4 * KIB) > (64 * KIB) as u64 - 192, "segment 1 was left with room for a record");
    let last1 = seg1.iter().rfind(|f| f.kind == ScannedKind::Record).expect("no record in segment 1").seq;
    let first2 = records(&frames).into_iter().find(|f| f.segment == 2).expect("no record in segment 2");
    assert_eq!(first2.seq, last1 + 1);
    assert_eq!(fx.sim.read_cache(&seg_path(2)).unwrap().len(), MIB, "the next segment is not full size");
    assert_eq!(records(&frames).last().unwrap().seq, seq(last.unwrap()));
    fx.close().unwrap();
}

/// Bytes a frame with this payload length takes: a 28-byte head, padded to 8 bytes.
fn frame_bytes(payload: usize) -> u64 {
    (28 + payload as u64).div_ceil(8) * 8
}

/// Review minors 2 and 3: data frames never use a segment's reserved tail, so with no spare ready a full segment
/// still takes a `Checkpoint`. After the rollover, the old segment leaves the writer's bookkeeping once synced.
#[test]
fn full_segment_keeps_its_tail_for_a_checkpoint() {
    // Room for one `Checkpoint` and one `Reaped` frame (spec 5.2).
    const RESERVED_TAIL: u64 = 192;
    let size = MIB as u64;
    // Spare 2's fill (the first one: R8, the open takes no spare) holds, so the writer has no spare to roll to.
    let fx = open_armed(30, small_segments(), |env| env.failpoints.set("preparer.after_fill", FailAction::Hold, 0));
    held(&fx.env, "preparer.after_fill");
    let opening = fx.cache_frames();
    let gen_start = opening.last().unwrap();
    let mut rem = size - RESERVED_TAIL - (gen_start.offset + frame_bytes(gen_start.payload.len()));
    // Fill segment 1 up to the reserved tail exactly.
    for len in [300 * KIB, 300 * KIB] {
        fx.append(vec![1; len]).unwrap();
        rem -= frame_bytes(len);
    }
    let len = (rem - 28) as usize;
    assert_eq!(frame_bytes(len), rem);
    let last = fx.append(vec![2; len]).unwrap();
    // Small appends now need the next segment: the first waits for the held spare. A writer that let data into the
    // tail would take some of them there.
    let mut waiting = None;
    for i in 0..5u8 {
        let j = fx.journal.clone();
        let task = fx.rt.spawn(async move { j.append(vec![i], Class::Durable).await });
        wait_for("the append to land or wait", || fx.journal.info().spare_waits == 1 || task.is_finished());
        if !task.is_finished() {
            waiting = Some(task);
            break;
        }
    }
    let waiting = waiting.expect("every small append was written into the reserved tail");
    // The barrier's `Checkpoint` goes into the tail while the writer waits for the spare.
    fx.block(fx.journal.wait_durable(last)).unwrap();
    assert_eq!(fx.journal.info().skipped_checkpoints, 0, "no room was left for the Checkpoint");
    let frames = fx.cache_frames();
    let seg1: Vec<&ScannedFrame> = frames.iter().filter(|f| f.segment == 1).collect();
    for f in seg1.iter().filter(|f| f.kind == ScannedKind::Record) {
        assert!(f.offset + frame_bytes(f.payload.len()) <= size - RESERVED_TAIL, "a record uses the tail: {f:?}");
    }
    let tail = seg1.last().unwrap();
    assert_eq!(certified(tail), (1, seq(last)));
    assert_eq!(tail.offset, size - RESERVED_TAIL);
    // The spare arrives; the waiting append rolls over to segment 2.
    fx.env.failpoints.release("preparer.after_fill");
    let next = fx.block(waiting).unwrap().unwrap();
    assert_eq!(next, g1(seq(last) + 1));
    fx.block(fx.journal.wait_durable(next)).unwrap();
    assert_eq!(durable_log::testing::tracked_main_segments(&fx.journal), vec![(2, true)]);
    fx.close().unwrap();
}
