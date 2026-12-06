#![cfg(feature = "fault-injection")]
//! Crash tests on simulated storage, checked by the witness (spec 16; plan gate 3, unit B).
//!
//! Each seed runs seeded bursts of appends and barriers on 1 MiB segments (so it rolls over), crashes at a seeded
//! storage call (process kill or power loss), reopens and checks the witness. `DLOG_SEEDS` sets the number of seeds
//! (default 300); `DLOG_SEED` runs one seed. On a failure the test prints the seed and the tails of the storage
//! trace.

mod support;

use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedFrame, scan_main};
use durable_log::{Class, Crash, FailAction, Journal, Options, Position, SimOp, SimStorage, TestEnv};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{KIB, MIB, Witness, record};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
/// Records per workload phase.
const RECORDS: u64 = 250;
/// Trace lines printed on a failure, from the crash and from the reopen.
const TRACE_TAIL: usize = 60;

fn dir() -> &'static Path {
    Path::new(DIR)
}

/// Seeds `1..=DLOG_SEEDS` (default `default`), or only `DLOG_SEED` when it is set, to replay one failure.
fn seeds(default: u64) -> std::ops::RangeInclusive<u64> {
    let var = |name: &str| std::env::var(name).ok().and_then(|s| s.parse::<u64>().ok());
    match var("DLOG_SEED") {
        Some(seed) => seed..=seed,
        None => 1..=var("DLOG_SEEDS").unwrap_or(default),
    }
}

/// 1 MiB segments so a phase rolls over; a 256 KiB size trigger so syncs also start without a barrier.
fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    o.sync_trigger_bytes = 256 * KIB as u64;
    o
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap()
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

const OPS: [SimOp; 8] = [
    SimOp::Write,
    SimOp::SyncData,
    SimOp::SyncDir,
    SimOp::Rename,
    SimOp::Remove,
    SimOp::Create,
    SimOp::Read,
    SimOp::Open,
];

fn ops(sim: &SimStorage) -> u64 {
    OPS.iter().map(|op| sim.op_count(*op)).sum()
}

/// Seeded bursts of 1 to 4 concurrent appends of `record(seed, i)` for `i` in `first..first + RECORDS`, with a
/// barrier after about one burst in six. Stops at the first error: the journal has failed or its storage died.
/// Returns the next record index.
fn workload(
    rt: &tokio::runtime::Runtime,
    journal: &Journal,
    w: &mut Witness,
    seed: u64,
    rng: &mut StdRng,
    first: u64,
) -> u64 {
    let end = first + RECORDS;
    let mut i = first;
    rt.block_on(async {
        tokio::time::timeout(HANG, async {
            while i < end {
                let burst = rng.random_range(1..=4u64).min(end - i);
                let tasks: Vec<_> = (i..i + burst)
                    .map(|k| {
                        let j = journal.clone();
                        (k, tokio::spawn(async move { j.append(record(seed, k), Class::Durable).await }))
                    })
                    .collect();
                i += burst;
                let mut failed = false;
                let mut top: Option<Position> = None;
                for (k, task) in tasks {
                    match task.await.expect("append task") {
                        Ok(p) => {
                            w.acked(p, k);
                            top = top.max(Some(p));
                        }
                        Err(_) => {
                            w.inflight(k);
                            failed = true;
                        }
                    }
                }
                if failed {
                    return;
                }
                if let Some(p) = top
                    && rng.random_ratio(1, 6)
                {
                    match journal.wait_durable(p).await {
                        Ok(()) => w.barrier(p),
                        Err(_) => return,
                    }
                }
            }
        })
        .await
        .expect("the workload hung");
    });
    i
}

/// Drops the journal and waits for its threads, so they do not pile up across seeds.
fn stop(journal: Journal, env: &TestEnv) {
    drop(journal);
    let threads = env.threads.clone();
    bounded(move || threads.wait_all_exited());
}

/// Storage calls a full workload phase makes after open, measured once on seed 0. Crash points are drawn up to it.
fn calibrate() -> u64 {
    let (env, sim, _clock) = TestEnv::sim(0);
    let journal = Journal::open_with(DIR, options(), &env).expect("open");
    let before = ops(&sim);
    let rt = rt();
    let mut w = Witness::new();
    workload(&rt, &journal, &mut w, 0, &mut StdRng::seed_from_u64(0), 0);
    let n = ops(&sim) - before;
    rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") }).unwrap();
    bounded(move || env.threads.wait_all_exited());
    assert!(n > RECORDS, "calibration counted only {n} storage calls");
    n
}

/// A seeded crash for one phase: a call number in `1..=calls` and its kind.
fn draw_crash(rng: &mut StdRng, calls: u64, seed: u64, power_loss: bool) -> (u64, Crash) {
    let n = rng.random_range(1..=calls);
    (n, if power_loss { Crash::PowerLoss(seed) } else { Crash::Kill })
}

/// Disarms the crash point; if it did not fire, crashes now. Returns the durable position published before the
/// crash. `durable` never advances after the journal fails, so reading it after a fired crash is exact.
fn finish_crash(sim: &Arc<SimStorage>, env: &TestEnv, journal: &Journal, then: Crash) -> Option<Position> {
    sim.crash_at_op(u64::MAX, Crash::Kill);
    // A call through a dead session is not counted and fails: the crash fired.
    let alive = env.storage.exists(dir()).is_ok();
    let durable = journal.durable();
    if alive {
        match then {
            Crash::Kill => sim.kill(),
            Crash::PowerLoss(seed) => sim.power_loss(seed),
        }
    }
    durable
}

/// Panics with the seed and the tails of the storage trace: up to the crash (`crash_trace`) and now.
fn fail(seed: u64, what: &str, sim: &SimStorage, crash_trace: &[String], msg: &str) -> ! {
    let tail = |t: &[String]| t[t.len().saturating_sub(TRACE_TAIL)..].join("\n");
    panic!(
        "seed {seed} ({what}): {msg}\nreplay: DLOG_SEED={seed}\nstorage calls up to the crash:\n{}\nlatest storage \
         calls:\n{}",
        tail(crash_trace),
        tail(&sim.trace())
    );
}

/// Ends a phase: disarms the crash point (crashing now if it did not fire), stops the threads. Returns the durable
/// position published before the crash and the storage trace up to here.
fn end_phase(sim: &Arc<SimStorage>, env: &TestEnv, journal: Journal, then: Crash) -> (Option<Position>, Vec<String>) {
    let durable = finish_crash(sim, env, &journal, then);
    stop(journal, env);
    (durable, sim.trace())
}

fn disk_frames(sim: &SimStorage) -> Vec<ScannedFrame> {
    scan_main(&*sim.disk_snapshot(), dir()).expect("scan the disk")
}

/// Reopens after a crash and checks the witness against the disk. Everything recovery accepted, and the new
/// `GenerationStart`, is synced before `open` returns, so the check reads the disk, not the cache. Returns the open
/// journal and the frames.
fn reopen_and_check(
    seed: u64,
    what: &str,
    env: &TestEnv,
    sim: &Arc<SimStorage>,
    w: &Witness,
    durable_before: Option<Position>,
    crash_trace: &[String],
) -> (Journal, TestEnv, Vec<ScannedFrame>) {
    let env = env.after_crash(sim);
    let journal = match Journal::open_with(DIR, options(), &env) {
        Ok(j) => j,
        Err(e) => fail(seed, what, sim, crash_trace, &format!("reopen failed: {e}")),
    };
    let after = disk_frames(sim);
    if let Err(msg) = w.check(seed, &after, durable_before, journal.info().generation) {
        fail(seed, what, sim, crash_trace, &msg);
    }
    (journal, env, after)
}

/// A process kill keeps the page cache, so before any reopen a plain scan of the cache must hold every acknowledged
/// record. This checks the drivers and the write path without recovery.
fn check_cache_after_kill(seed: u64, what: &str, sim: &SimStorage, w: &Witness, crash_trace: &[String]) {
    let cache = scan_main(sim, dir()).expect("scan the cache");
    if let Err(msg) = w.check_survivors(seed, &cache, w.max_acked()) {
        fail(seed, what, sim, crash_trace, &format!("before reopen: {msg}"));
    }
}

#[test]
fn power_loss_witness() {
    let calls = calibrate();
    let rt = rt();
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed);
        let power_loss = rng.random_bool(0.5);
        let what = if power_loss { "power loss" } else { "kill" };
        let (env, sim, _clock) = TestEnv::sim(seed);
        let journal = Journal::open_with(DIR, options(), &env).expect("open");
        let (n, then) = draw_crash(&mut rng, calls, seed, power_loss);
        sim.crash_at_op(n, then);
        let mut w = Witness::new();
        workload(&rt, &journal, &mut w, seed, &mut rng, 0);
        let (durable, trace) = end_phase(&sim, &env, journal, then);
        if !power_loss {
            check_cache_after_kill(seed, what, &sim, &w, &trace);
        }
        let (journal, env, _) = reopen_and_check(seed, what, &env, &sim, &w, durable, &trace);
        stop(journal, &env);
    }
}

#[test]
fn kill_then_power_loss_witness() {
    let calls = calibrate();
    let rt = rt();
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x6b69_6c6c);
        let (env, sim, _clock) = TestEnv::sim(seed);
        let journal = Journal::open_with(DIR, options(), &env).expect("open");

        // Phase 1: a kill, usually with a dirty tail.
        let (n, then) = draw_crash(&mut rng, calls, seed, false);
        sim.crash_at_op(n, then);
        let mut w = Witness::new();
        let next = workload(&rt, &journal, &mut w, seed, &mut rng, 0);
        let (durable, trace) = end_phase(&sim, &env, journal, then);
        check_cache_after_kill(seed, "kill", &sim, &w, &trace);
        let (journal, env, after) = reopen_and_check(seed, "kill", &env, &sim, &w, durable, &trace);
        w.settle(seed, &after);

        // Phase 2: append and barrier on the recovered journal, then a power loss.
        let (n, then) = draw_crash(&mut rng, calls, seed, true);
        sim.crash_at_op(n, then);
        workload(&rt, &journal, &mut w, seed, &mut rng, next);
        let (durable, trace) = end_phase(&sim, &env, journal, then);
        let (journal, env, _) = reopen_and_check(seed, "kill, then power loss", &env, &sim, &w, durable, &trace);
        stop(journal, &env);
    }
}

/// Every failure point that exists by gate 3 (spec 16).
const FAILPOINTS: [&str; 9] = [
    "sync.after_capture",
    "sync.between_reap_and_main",
    "sync.before_publish",
    "writer.before_reply",
    "writer.after_internal_frame",
    "writer.activate_header",
    "preparer.after_fill",
    "preparer.after_sync",
    "preparer.after_rename",
];

#[test]
fn failpoint_witness() {
    let rt = rt();
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x6670);
        let point = FAILPOINTS[(seed % FAILPOINTS.len() as u64) as usize];
        let what = format!("failure point {point}");
        let (env, sim, _clock) = TestEnv::sim(seed);
        let journal = Journal::open_with(DIR, options(), &env).expect("open");
        // Armed after open: the first spare's preparation is part of open.
        let after_hits = rng.random_range(0..4);
        env.failpoints.set(point, FailAction::Error(std::io::ErrorKind::Other), after_hits);
        let mut w = Witness::new();
        workload(&rt, &journal, &mut w, seed, &mut rng, 0);
        // Close: success certifies everything acknowledged; a failure returns the cause. Either way the threads
        // stop; then a power loss.
        let handle = journal.clone();
        let closed = rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") });
        let durable = handle.durable();
        stop(handle, &env);
        if closed.is_ok() && durable < w.max_acked() {
            fail(
                seed,
                &what,
                &sim,
                &sim.trace(),
                &format!("close succeeded but durable {durable:?} is below {:?}", w.max_acked()),
            );
        }
        sim.power_loss(seed);
        let trace = sim.trace();
        let (journal, env, _) = reopen_and_check(seed, &what, &env, &sim, &w, durable, &trace);
        stop(journal, &env);
    }
}
