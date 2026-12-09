#![cfg(feature = "fault-injection")]
//! `Options::prefill`, `Journal::prepare` and the spare state in `Info` (spec 6.3, R8), on simulated storage (plan
//! v0.2 gate 2, unit E).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::pending_main_fills;
use durable_log::{
    Class, Error, FailAction, Journal, Options, Prefill, SimOp, SimStorage, Storage, TestClock, TestEnv,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const DIR: &str = "/j";
/// The short segments of these tests: segment 1 of a new journal.
const SHORT: u64 = 64 * KIB as u64;

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn options(segment_size: usize, prefill: Prefill) -> Options {
    let mut o = Options::default();
    o.segment_size = segment_size as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    o.prefill = prefill;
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

/// Waits until a thread is parked at the `Hold` point `name`; the deadline only turns a hang into a failure.
fn held(env: &TestEnv, name: &'static str) {
    let failpoints = env.failpoints.clone();
    bounded(move || failpoints.wait_until_held(name));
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
    journal: Journal,
}

/// Opens a new journal with 64 KiB short segments; `arm` runs on the test env first.
fn open(seed: u64, options: Options, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (mut env, sim, clock) = TestEnv::sim(seed);
    env.short_segment = Some(SHORT);
    arm(&env);
    let journal = {
        let env = env.clone();
        bounded(move || Journal::open_with(DIR, options, &env)).expect("open")
    };
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    Fx { env, sim, clock, rt, journal }
}

impl Fx {
    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    /// `prepare` on its own thread, so a hang fails the test.
    fn prepare(&self) -> durable_log::Result<()> {
        let j = self.journal.clone();
        bounded(move || j.prepare())
    }

    fn close(self) {
        let Fx { env, rt, journal, .. } = self;
        rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") }).unwrap();
        bounded(move || env.threads.wait_all_exited());
    }

    /// Names of the main segment files on disk (after the last directory sync).
    fn disk_main_names(&self) -> Vec<String> {
        self.sim.disk_snapshot().list(&dir().join("main")).unwrap()
    }
}

/// The bytes of every segment file (`.seg`, temp files included) in `main/` and `reap/`, in the page cache.
fn segment_bytes(sim: &SimStorage) -> u64 {
    let mut total = 0;
    for sub in ["main", "reap"] {
        let d = dir().join(sub);
        for name in sim.list(&d).unwrap() {
            total += sim.read_cache(&d.join(name)).unwrap().len() as u64;
        }
    }
    total
}

/// R8: a new journal takes one short segment; `prepare()` adds the spares and, with a TTL, one reap spare. That is
/// the formula spec 13 states: `SHORT_SEGMENT + spare_segments x segment_size (+ reap_segment_size with a TTL)`.
#[test]
fn new_journal_disk_use_matches_the_stated_formula() {
    let (env, sim, _clock) = TestEnv::sim(1);
    let mut o = options(4 * MIB, Prefill::Explicit);
    o.spare_segments = 2;
    o.reap_ttl = Some(Duration::from_secs(3600));
    o.reap_segment_size = MIB as u64;
    let journal = Journal::open_with(DIR, o.clone(), &env).unwrap();
    // The default short segment: 1 MiB.
    assert_eq!(segment_bytes(&sim), MIB as u64, "before prepare: the short segment alone");
    let j = journal.clone();
    bounded(move || j.prepare()).unwrap();
    let expected = MIB as u64 + 2 * o.segment_size + o.reap_segment_size;
    assert_eq!(segment_bytes(&sim), expected, "after prepare");
    let info = journal.info();
    assert_eq!((info.main_spares_ready, info.reap_spare_ready), (2, true));
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(journal.close()).unwrap();
    bounded(move || env.threads.wait_all_exited());
}

/// `Background`: `open` returns while the preparer is still filling the spare.
#[test]
fn background_open_does_not_wait_for_the_spare() {
    let fx = open(2, options(MIB, Prefill::Background), |env| {
        env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    });
    held(&fx.env, "preparer.after_fill");
    assert_eq!(fx.journal.info().main_spares_ready, 0);
    assert!(!fx.disk_main_names().iter().any(|n| n == "00000000000000000002.seg"));
    fx.env.failpoints.release("preparer.after_fill");
    wait_for("the spare", || fx.journal.info().main_spares_ready == 1);
    fx.close();
}

/// `OnOpen`: when `open` returns, the spare is on disk under its name (renamed and its directory synced), and so
/// is the reap spare.
#[test]
fn on_open_returns_with_spares_ready() {
    let mut o = options(8 * MIB, Prefill::OnOpen);
    o.reap_ttl = Some(Duration::from_secs(3600));
    let fx = open(3, o, |_| {});
    // Checked first: the preparer may finish later, but not before `open` returned.
    let main = fx.disk_main_names();
    let reap = fx.sim.disk_snapshot().list(&dir().join("reap")).unwrap();
    assert!(main.iter().any(|n| n == "00000000000000000002.seg"), "main spare not on disk: {main:?}");
    assert!(reap.iter().any(|n| n.ends_with(".seg")), "reap spare not on disk: {reap:?}");
    assert_eq!(fx.sim.read_disk(&seg_path(2)).unwrap().len(), 8 * MIB);
    let info = fx.journal.info();
    assert_eq!((info.main_spares_ready, info.reap_spare_ready), (1, true));
    fx.close();
}

/// `OnOpen`: `open` waits for the spares, so a preparer that fails before its spare is ready fails `open` itself.
/// An `open` that returned without waiting would return `Ok` whenever the preparer ran. The journal it opened is
/// closed again, its threads gone and its lock released.
#[test]
fn on_open_waits_for_the_spares_and_reports_their_failure() {
    let (mut env, sim, _clock) = TestEnv::sim(6);
    env.short_segment = Some(SHORT);
    let mut o = options(8 * MIB, Prefill::OnOpen);
    o.reap_ttl = Some(Duration::from_secs(3600));
    // After the rename, before the directory sync: the spare is not ready yet.
    env.failpoints.set("preparer.after_rename", FailAction::Error(std::io::ErrorKind::PermissionDenied), 0);
    let r = {
        let env = env.clone();
        bounded(move || Journal::open_with(DIR, o, &env).map(drop))
    };
    assert!(matches!(r, Err(Error::Failed(_))), "open returned before the spares were ready: {r:?}");
    assert!(env.failpoints.hits("preparer.after_rename") >= 1, "the failure came from a spare's fill");
    // `open` closed the journal: its last thread marked it stopped and released the lock. The thread itself ends
    // just after, so wait for the count instead of reading it once.
    {
        let env = env.clone();
        bounded(move || env.threads.wait_all_exited());
    }
    let journal = Journal::open_with(DIR, options(MIB, Prefill::Background), &env.after_crash(&sim))
        .expect("the lock was released");
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(journal.close()).unwrap();
    bounded(move || env.threads.wait_all_exited());
}

/// `OnOpen` on a disk without room for the spare: `open` returns `NoSpace`, and the journal it opened is closed
/// again, its threads gone and its lock released.
#[test]
fn on_open_without_space_is_nospace_and_closes() {
    let (env, sim, _clock) = TestEnv::sim(4);
    // Segment 1 can be made; the spare, segment 2, cannot.
    sim.fail_while(SimOp::Create, "00000000000000000002.seg", std::io::ErrorKind::StorageFull);
    let r = {
        let env = env.clone();
        bounded(move || Journal::open_with(DIR, options(MIB, Prefill::OnOpen), &env).map(drop))
    };
    assert!(matches!(r, Err(Error::NoSpace)), "{r:?}");
    // `open` closed the journal: its last thread marked it stopped and released the lock. The thread itself ends
    // just after, so wait for the count instead of reading it once.
    {
        let env = env.clone();
        bounded(move || env.threads.wait_all_exited());
    }
    sim.clear_faults();
    let journal = Journal::open_with(DIR, options(MIB, Prefill::Background), &env).expect("the lock was released");
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(journal.close()).unwrap();
    bounded(move || env.threads.wait_all_exited());
}

/// `Explicit`: nothing is filled after open, however long the journal idles, until `prepare()`.
#[test]
fn explicit_fills_nothing_until_prepare() {
    let fx = open(5, options(MIB, Prefill::Explicit), |_| {});
    let creates = fx.sim.op_count(SimOp::Create);
    for _ in 0..3 {
        wait_for("the sync, preparer and reaper threads to park", || fx.clock.sleepers() == 3);
        let clock = fx.clock.clone();
        bounded(move || clock.advance(Duration::from_secs(1)));
    }
    assert_eq!(fx.sim.op_count(SimOp::Create), creates, "a file was created without prepare()");
    assert_eq!(fx.sim.list(&dir().join("main")).unwrap(), vec!["00000000000000000001.seg".to_string()]);
    assert_eq!(fx.journal.info().main_spares_ready, 0);
    fx.prepare().unwrap();
    assert!(fx.disk_main_names().iter().any(|n| n == "00000000000000000002.seg"));
    assert_eq!(fx.journal.info().main_spares_ready, 1);
    fx.close();
}

/// `Explicit`: an append that needs a spare when none is ready registers one fill and waits for it.
#[test]
fn explicit_append_that_needs_a_spare_fills_on_demand() {
    let fx = open(6, options(MIB, Prefill::Explicit), |env| {
        env.failpoints.set("writer.before_spare_wait", FailAction::Hold, 0);
        // A fill counts as pending until its spare is ready, which comes after this point: held here, the fill
        // cannot finish before the count is read.
        env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    });
    // 100 KiB does not fit the 64 KiB short segment.
    let j = fx.journal.clone();
    let task = fx.rt.spawn(async move { j.append(vec![1; 100 * KIB], Class::Durable).await });
    held(&fx.env, "writer.before_spare_wait");
    assert_eq!(pending_main_fills(&fx.journal), 1, "the append registered no fill");
    fx.env.failpoints.release("preparer.after_fill");
    fx.env.failpoints.release("writer.before_spare_wait");
    let p = fx.block(task).unwrap().unwrap();
    assert_eq!(p.generation(), fx.journal.info().generation);
    assert_eq!(fx.journal.info().spare_waits, 1);
    assert!(fx.sim.read_cache(&seg_path(2)).is_some());
    fx.close();
}

/// A second `prepare()` with the spares ready returns at once and makes nothing, in every mode.
#[test]
fn prepare_is_idempotent() {
    for (seed, mode) in [(7, Prefill::Explicit), (8, Prefill::Background), (9, Prefill::OnOpen)] {
        let fx = open(seed, options(MIB, mode), |_| {});
        fx.prepare().unwrap();
        let creates = fx.sim.op_count(SimOp::Create);
        fx.prepare().unwrap();
        assert_eq!(fx.sim.op_count(SimOp::Create), creates, "{mode:?}");
        assert_eq!(fx.journal.info().main_spares_ready, 1, "{mode:?}");
        fx.close();
    }
}

/// `prepare()` on a full disk is `NoSpace`; the journal goes on working.
#[test]
fn prepare_reports_nospace() {
    let fx = open(10, options(MIB, Prefill::Explicit), |_| {});
    fx.sim.fail_while(SimOp::Create, "/main/", std::io::ErrorKind::StorageFull);
    let r = fx.prepare();
    assert!(matches!(r, Err(Error::NoSpace)), "{r:?}");
    let p = fx.block(fx.journal.append_durable(vec![1; 10], Class::Durable)).unwrap();
    assert_eq!(fx.journal.durable(), Some(p));
    fx.sim.clear_faults();
    fx.close();
}

/// `prepare()` on a closed journal is `Closed`, on a failed one `Failed`.
#[test]
fn prepare_on_closed_or_failed_journal_errors() {
    let fx = open(11, options(MIB, Prefill::Explicit), |_| {});
    let other = fx.journal.clone();
    fx.close();
    let r = bounded(move || other.prepare());
    assert!(matches!(r, Err(Error::Closed)), "{r:?}");

    let fx = open(12, options(MIB, Prefill::Explicit), |_| {});
    fx.sim.fail_next(SimOp::SyncData, "00000000000000000001.seg", std::io::ErrorKind::Other);
    let r = fx.block(fx.journal.append_durable(vec![1; 10], Class::Durable));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    let r = fx.prepare();
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    let Fx { env, rt, journal, .. } = fx;
    assert!(rt.block_on(journal.close()).is_err());
    bounded(move || env.threads.wait_all_exited());
}

/// `Info` reports the spares ready, the waits and the time waited: the test clock's advance while the fill was held.
#[test]
fn info_reports_spares_and_wait_time() {
    let fx = open(13, options(MIB, Prefill::Background), |env| {
        env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    });
    held(&fx.env, "preparer.after_fill");
    let info = fx.journal.info();
    assert_eq!((info.main_spares_ready, info.spare_waits, info.spare_wait_time), (0, 0, Duration::ZERO));
    // 100 KiB does not fit the 64 KiB short segment: the writer waits for the held spare.
    let j = fx.journal.clone();
    let task = fx.rt.spawn(async move { j.append(vec![1; 100 * KIB], Class::Durable).await });
    wait_for("the writer to wait for a spare", || fx.journal.info().spare_waits == 1);
    // The writer, the sync thread and the reaper sleep on the clock; the preparer is held.
    wait_for("the clock threads to park", || fx.clock.sleepers() == 3);
    let clock = fx.clock.clone();
    bounded(move || clock.advance(Duration::from_millis(250)));
    fx.env.failpoints.release("preparer.after_fill");
    fx.block(task).unwrap().unwrap();
    let info = fx.journal.info();
    assert_eq!(info.spare_waits, 1);
    assert_eq!(info.spare_wait_time, Duration::from_millis(250));
    wait_for("the next spare", || fx.journal.info().main_spares_ready == 1);
    fx.close();
}
