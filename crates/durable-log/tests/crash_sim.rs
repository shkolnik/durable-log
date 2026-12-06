#![cfg(feature = "fault-injection")]
//! Crash tests on simulated storage, checked by the witness (spec 16; plan gate 3, unit B).
//!
//! Each seed runs seeded bursts of appends and barriers on 1 MiB segments (so it rolls over), crashes at a seeded
//! storage call (process kill or power loss), reopens and checks the witness. `DLOG_SEEDS` sets the number of seeds
//! (default 300; 100 for the crash-during-reopen test, which reopens several times per seed); `DLOG_SEED` runs one
//! seed. On a failure the test prints the seed, the crash call numbers it drew and the tails of the storage trace.
//!
//! Replay: `DLOG_SEED=<seed> DLOG_CRASH_AT=<n1>,<n2>,...` reruns the same workload and crashes at the same call
//! numbers (the drawn numbers depend on a calibration run, so the override pins them). The writer, sync and
//! preparer threads interleave their storage calls by timing, so call number n in a replay is not always the same
//! call: a replay reproduces the workload and the crash call numbers, and usually, not always, the failure.
//!
//! `DLOG_REAPABLE=1` (plan gate 5, unit B): about one record in three is reapable, with a 30 s TTL, and the workload
//! moves the test clock a few seconds after about one burst in four, so reap segments expire, are reaped and are
//! cut by crashes too. The witness then allows gaps only for expired or reaped records.

mod support;

use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::testing::ScannedKind;
use durable_log::{
    Clock, Crash, FailAction, Journal, Options, Position, SimOp, SimStorage, TestClock, TestEnv, inspect_with,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{HUGE, KIB, MIB, Scan, Witness, class_of, read_back, reapable_mode, record, ref_fields};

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

/// 1 MiB segments so a phase rolls over; a 256 KiB size trigger so syncs also start without a barrier. With
/// `DLOG_REAPABLE=1`: a 30 s TTL (so a 10 s roll), 256 KiB reap segments (a 300 KiB record gets a dedicated one) and
/// a reaper pass every second.
fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    o.sync_trigger_bytes = 256 * KIB as u64;
    if reapable_mode() {
        o.reap_ttl = Some(Duration::from_secs(30));
        o.reap_segment_size = 256 * KIB as u64;
        o.reap_interval = Duration::from_secs(1);
    }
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
/// barrier after about one burst in six. With `DLOG_REAPABLE=1`, records are appended in `class_of(seed, i)` and the
/// clock moves 1 to 4 s after about one burst in four (no extra draws otherwise). Stops at the first error: the
/// journal has failed or its storage died. Returns the next record index.
fn workload(
    rt: &tokio::runtime::Runtime,
    journal: &Journal,
    clock: &TestClock,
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
                        (k, tokio::spawn(async move { j.append(record(seed, k), class_of(seed, k)).await }))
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
                // Nothing is in flight here. `advance` returns once every thread it woke (sync, reaper, preparers)
                // has parked again or exited.
                if reapable_mode() && rng.random_ratio(1, 4) {
                    clock.advance(Duration::from_secs(rng.random_range(1..=4)));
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

/// Storage calls measured once on seed 0: crash points are drawn up to them.
#[derive(Clone, Copy)]
struct Calls {
    /// A full workload phase after open.
    workload: u64,
    /// A reopen after a kill that left that phase's tail dirty.
    reopen: u64,
}

/// Counts the calls of one workload phase, kills, and counts the calls of the reopen. Writer batching makes the
/// counts timing-dependent, so they only bound the draws; nothing asserts on their size.
fn calibrate() -> Calls {
    let (env, sim, clock) = TestEnv::sim(0);
    let journal = Journal::open_with(DIR, options(), &env).expect("open");
    let before = ops(&sim);
    let rt = rt();
    let mut w = Witness::new();
    workload(&rt, &journal, &clock, &mut w, 0, &mut StdRng::seed_from_u64(0), 0);
    let workload_calls = ops(&sim) - before;
    sim.kill();
    stop(journal, &env);
    let env = env.after_crash(&sim);
    let before = ops(&sim);
    let journal = Journal::open_with(DIR, options(), &env).expect("reopen");
    let reopen_calls = ops(&sim) - before;
    rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") }).unwrap();
    bounded(move || env.threads.wait_all_exited());
    assert!(workload_calls > 0 && reopen_calls > 0, "calibration counted no storage calls");
    Calls { workload: workload_calls, reopen: reopen_calls }
}

/// The crash call numbers of one seed: drawn from its rng, or replaced in order by `DLOG_CRASH_AT` (a comma
/// separated list) to replay a failure. The rng draw is made either way, so the rest of the seed is unchanged.
struct Draws {
    replay: Vec<u64>,
    drawn: Vec<u64>,
}

impl Draws {
    fn new() -> Draws {
        let replay = std::env::var("DLOG_CRASH_AT")
            .map(|s| s.split(',').map(|n| n.trim().parse().expect("DLOG_CRASH_AT: call numbers")).collect())
            .unwrap_or_default();
        Draws { replay, drawn: Vec::new() }
    }

    /// A call number in `1..=calls`.
    fn call(&mut self, rng: &mut StdRng, calls: u64) -> u64 {
        let drawn = rng.random_range(1..=calls);
        let n = self.replay.get(self.drawn.len()).copied().unwrap_or(drawn);
        self.drawn.push(n);
        n
    }

    fn replay_vars(&self, seed: u64) -> String {
        let at: Vec<String> = self.drawn.iter().map(u64::to_string).collect();
        format!("DLOG_SEED={seed} DLOG_CRASH_AT={}", at.join(","))
    }
}

/// A seeded crash for one phase: a call number in `1..=calls` and its kind.
fn draw_crash(rng: &mut StdRng, draws: &mut Draws, calls: u64, seed: u64, power_loss: bool) -> (u64, Crash) {
    let n = draws.call(rng, calls);
    (n, if power_loss { Crash::PowerLoss(seed) } else { Crash::Kill })
}

/// How many phases crashed at their drawn call (inside the workload) and how many ran out of calls first and were
/// crashed at the end. Printed per test (`--nocapture`), so a run shows the crash points still land mid-workload.
#[derive(Default)]
struct Tally {
    fired: u64,
    at_end: u64,
}

impl Tally {
    fn add(&mut self, fired: bool) {
        if fired { self.fired += 1 } else { self.at_end += 1 }
    }

    fn print(&self, test: &str, calls: Calls) {
        println!(
            "{test}: {} phases crashed mid-workload, {} crashed after it (calibrated calls: workload {}, reopen {})",
            self.fired, self.at_end, calls.workload, calls.reopen
        );
    }
}

/// Disarms the crash point; if it did not fire, crashes now. Returns the durable position published before the
/// crash and whether the drawn crash fired. `durable` never advances after the journal fails, so reading it after a
/// fired crash is exact.
fn finish_crash(sim: &Arc<SimStorage>, env: &TestEnv, journal: &Journal, then: Crash) -> (Option<Position>, bool) {
    sim.crash_at_op(u64::MAX, Crash::Kill);
    // A call through a dead session is not counted and fails: the crash fired.
    let alive = env.storage.exists(dir()).is_ok();
    let durable = journal.durable();
    if alive {
        crash_now(sim, then);
    }
    (durable, !alive)
}

fn crash_now(sim: &SimStorage, then: Crash) {
    match then {
        Crash::Kill => sim.kill(),
        Crash::PowerLoss(seed) => sim.power_loss(seed),
    }
}

/// Ends a phase: disarms the crash point (crashing now if it did not fire), stops the threads. Returns the durable
/// position published before the crash and the storage trace up to here.
fn end_phase(
    sim: &Arc<SimStorage>,
    env: &TestEnv,
    journal: Journal,
    then: Crash,
    tally: &mut Tally,
) -> (Option<Position>, Vec<String>) {
    let (durable, fired) = finish_crash(sim, env, &journal, then);
    tally.add(fired);
    stop(journal, env);
    (durable, sim.trace())
}

/// What the checked reopens saw of reapable records, printed per test under `DLOG_REAPABLE=1` (`--nocapture`), so a
/// run shows that reaping, expiry and dedicated segments are exercised. Counts only; nothing asserts on them.
/// Per test thread: `ReapRef`s in the scans that were live, expired with the body still there, reaped (segment
/// covered), and those of 300 KiB bodies, which only fit a dedicated segment.
#[derive(Default, Clone, Copy)]
struct ReapTally {
    live: u64,
    expired: u64,
    reaped: u64,
    dedicated: u64,
}

thread_local! {
    static REAP_TALLY: Cell<ReapTally> = Cell::new(ReapTally::default());
}

impl ReapTally {
    fn note(scan: &Scan, now: i64) {
        let mut t = REAP_TALLY.get();
        let through = scan.reaped_through();
        for f in scan.frames.iter().filter(|f| f.kind == ScannedKind::ReapRef) {
            let r = ref_fields(f);
            match () {
                _ if r.reap_id <= through => t.reaped += 1,
                _ if r.expiry <= now => t.expired += 1,
                _ => t.live += 1,
            }
            if r.len as usize == HUGE {
                t.dedicated += 1;
            }
        }
        REAP_TALLY.set(t);
    }

    fn print(test: &str) {
        let t = REAP_TALLY.take();
        if reapable_mode() {
            println!(
                "{test}: ReapRefs after reopen: {} live, {} expired, {} reaped; {} with a dedicated segment",
                t.live, t.expired, t.reaped, t.dedicated
            );
        }
    }
}

fn disk_scan(sim: &SimStorage) -> Scan {
    Scan::of(&*sim.disk_snapshot(), dir()).expect("scan the disk")
}

/// One seed's simulated storage, clock and crash draws.
struct Case {
    seed: u64,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    draws: Draws,
}

impl Case {
    fn new(seed: u64, sim: &Arc<SimStorage>, clock: &Arc<TestClock>) -> Case {
        Case { seed, sim: sim.clone(), clock: clock.clone(), draws: Draws::new() }
    }

    /// Panics with the seed, the replay variables and the tails of the storage trace: up to the crash
    /// (`crash_trace`) and now.
    fn fail(&self, what: &str, crash_trace: &[String], msg: &str) -> ! {
        let tail = |t: &[String]| t[t.len().saturating_sub(TRACE_TAIL)..].join("\n");
        panic!(
            "seed {} ({what}): {msg}\nreplay: {}\nstorage calls up to the crash:\n{}\nlatest storage calls:\n{}",
            self.seed,
            self.draws.replay_vars(self.seed),
            tail(crash_trace),
            tail(&self.sim.trace())
        );
    }
}

/// Reopens after a crash and checks the witness against the disk. Everything recovery accepted, and the new
/// `GenerationStart`, is synced before `open` returns, so the check reads the disk, not the cache. Returns the open
/// journal and the scan. The clock does not move here, so journal time is the test clock's (no reading is ever
/// ahead of it) and `read_back` knows exactly which records are expired.
fn reopen_and_check(
    case: &Case,
    what: &str,
    env: &TestEnv,
    w: &Witness,
    durable_before: Option<Position>,
    crash_trace: &[String],
) -> (Journal, TestEnv, Scan) {
    let env = env.after_crash(&case.sim);
    let journal = match Journal::open_with(DIR, options(), &env) {
        Ok(j) => j,
        Err(e) => case.fail(what, crash_trace, &format!("reopen failed: {e}")),
    };
    let after = disk_scan(&case.sim);
    ReapTally::note(&after, case.clock.wall_nanos());
    if let Err(msg) = w.check(case.seed, &after, durable_before, journal.info().generation) {
        case.fail(what, crash_trace, &msg);
    }
    if let Err(msg) = read_back(&journal, &after, case.clock.wall_nanos()) {
        case.fail(what, crash_trace, &msg);
    }
    (journal, env, after)
}

/// A process kill keeps the page cache, so before any reopen a plain scan of the cache must hold every acknowledged
/// record. This checks the drivers and the write path without recovery.
fn check_cache_after_kill(case: &Case, what: &str, w: &Witness, crash_trace: &[String]) {
    let cache = Scan::of(&*case.sim, dir()).expect("scan the cache");
    if let Err(msg) = w.check_survivors(case.seed, &cache, w.max_acked()) {
        case.fail(what, crash_trace, &format!("before reopen: {msg}"));
    }
}

#[test]
fn power_loss_witness() {
    let calls = calibrate();
    let rt = rt();
    let mut tally = Tally::default();
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed);
        let power_loss = rng.random_bool(0.5);
        let what = if power_loss { "power loss" } else { "kill" };
        let (env, sim, clock) = TestEnv::sim(seed);
        let mut case = Case::new(seed, &sim, &clock);
        let journal = Journal::open_with(DIR, options(), &env).expect("open");
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, power_loss);
        sim.crash_at_op(n, then);
        let mut w = Witness::new();
        workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, 0);
        let (durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        if !power_loss {
            check_cache_after_kill(&case, what, &w, &trace);
        }
        let (journal, env, _) = reopen_and_check(&case, what, &env, &w, durable, &trace);
        stop(journal, &env);
    }
    tally.print("power_loss_witness", calls);
    ReapTally::print("power_loss_witness");
}

#[test]
fn kill_then_power_loss_witness() {
    let calls = calibrate();
    let rt = rt();
    let mut tally = Tally::default();
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x6b69_6c6c);
        let (env, sim, clock) = TestEnv::sim(seed);
        let mut case = Case::new(seed, &sim, &clock);
        let journal = Journal::open_with(DIR, options(), &env).expect("open");

        // Phase 1: a kill, usually with a dirty tail.
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, false);
        sim.crash_at_op(n, then);
        let mut w = Witness::new();
        let next = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, 0);
        let (durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        check_cache_after_kill(&case, "kill", &w, &trace);
        let (journal, env, after) = reopen_and_check(&case, "kill", &env, &w, durable, &trace);
        w.settle(seed, &after);

        // Phase 2: append and barrier on the recovered journal, then a power loss.
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, true);
        sim.crash_at_op(n, then);
        workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next);
        let (durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        let (journal, env, _) = reopen_and_check(&case, "kill, then power loss", &env, &w, durable, &trace);
        stop(journal, &env);
    }
    tally.print("kill_then_power_loss_witness", calls);
    ReapTally::print("kill_then_power_loss_witness");
}

/// Opens that each reopen of `crash_during_reopen_witness` makes before the final, checked one.
const REOPENS: u64 = 3;

/// A crash at a seeded storage call inside reopen (gate 3 review), several times per seed: a workload phase ends in
/// a kill or a power loss; then each of `REOPENS` reopens crashes at a seeded call (kill or power loss), or, when it
/// finishes first, is crashed right after; then the inspector reads the crash state without writing, a last reopen
/// is checked against the witness, and the inspector finds no problem in the healthy journal.
#[test]
fn crash_during_reopen_witness() {
    let calls = calibrate();
    let rt = rt();
    let mut tally = Tally::default();
    let mut crashed_opens = 0u64;
    let mut finished_opens = 0u64;
    for seed in seeds(100) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x7265);
        let power_loss = rng.random_bool(0.5);
        let (env, sim, clock) = TestEnv::sim(seed);
        let mut case = Case::new(seed, &sim, &clock);
        let journal = Journal::open_with(DIR, options(), &env).expect("open");
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, power_loss);
        sim.crash_at_op(n, then);
        let mut w = Witness::new();
        workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, 0);
        let (durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        let mut env = env;
        for round in 0..REOPENS {
            let what = format!("crash during reopen {round}");
            let power_loss = rng.random_bool(0.5);
            // Up to twice the calibrated count: a reopen after a power loss can do more than one after a kill.
            let (m, then) = draw_crash(&mut rng, &mut case.draws, 2 * calls.reopen, seed * 7 + round, power_loss);
            env = env.after_crash(&sim);
            sim.crash_at_op(m, then);
            let opened = Journal::open_with(DIR, options(), &env);
            sim.crash_at_op(u64::MAX, Crash::Kill);
            let alive = env.storage.exists(dir()).is_ok();
            match opened {
                Ok(journal) => {
                    finished_opens += 1;
                    if alive {
                        crash_now(&sim, then);
                    }
                    stop(journal, &env);
                }
                Err(e) if alive => case.fail(&what, &trace, &format!("reopen failed without a crash: {e}")),
                Err(_) => {
                    crashed_opens += 1;
                    let threads = env.threads.clone();
                    bounded(move || threads.wait_all_exited());
                }
            }
        }
        // The inspector reads a crash state and changes nothing.
        let writes = [SimOp::Write, SimOp::Create, SimOp::Rename, SimOp::Remove, SimOp::SyncData, SimOp::SyncDir];
        let before: Vec<u64> = writes.iter().map(|&op| sim.op_count(op)).collect();
        if let Err(e) = inspect_with(DIR, &env.after_crash(&sim)) {
            case.fail("inspect after crashed reopens", &trace, &format!("inspect failed: {e}"));
        }
        let after: Vec<u64> = writes.iter().map(|&op| sim.op_count(op)).collect();
        if before != after {
            case.fail("inspect after crashed reopens", &trace, "inspect wrote");
        }
        let (journal, env, _) = reopen_and_check(&case, "reopen after crashed reopens", &env, &w, durable, &trace);
        stop(journal, &env);
        match inspect_with(DIR, &env.after_crash(&sim)) {
            Ok(report) if report.problems.is_empty() => {}
            Ok(report) => case.fail("inspect at the end", &trace, &format!("problems: {:?}", report.problems)),
            Err(e) => case.fail("inspect at the end", &trace, &format!("inspect failed: {e}")),
        }
    }
    tally.print("crash_during_reopen_witness", calls);
    ReapTally::print("crash_during_reopen_witness");
    println!("crash_during_reopen_witness: {crashed_opens} reopens crashed inside, {finished_opens} finished first");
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

/// With `DLOG_REAPABLE=1`, the reaper's failure points too (gate 5).
const REAP_FAILPOINTS: [&str; 2] = ["reaper.after_marker", "reaper.before_dir_sync"];

fn failpoints() -> Vec<&'static str> {
    let mut v = FAILPOINTS.to_vec();
    if reapable_mode() {
        v.extend(REAP_FAILPOINTS);
    }
    v
}

#[test]
fn failpoint_witness() {
    let rt = rt();
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x6670);
        let points = failpoints();
        let point = points[(seed % points.len() as u64) as usize];
        let what = format!("failure point {point}");
        let (env, sim, clock) = TestEnv::sim(seed);
        let case = Case::new(seed, &sim, &clock);
        let journal = Journal::open_with(DIR, options(), &env).expect("open");
        // Armed after open: the first spare's preparation is part of open.
        let after_hits = rng.random_range(0..4);
        env.failpoints.set(point, FailAction::Error(std::io::ErrorKind::Other), after_hits);
        let mut w = Witness::new();
        workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, 0);
        // Close: success certifies everything acknowledged; a failure returns the cause. Either way the threads
        // stop; then a power loss.
        let handle = journal.clone();
        let closed = rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") });
        let durable = handle.durable();
        stop(handle, &env);
        if closed.is_ok() && durable < w.max_acked() {
            let msg = format!("close succeeded but durable {durable:?} is below {:?}", w.max_acked());
            case.fail(&what, &sim.trace(), &msg);
        }
        sim.power_loss(seed);
        let trace = sim.trace();
        let (journal, env, _) = reopen_and_check(&case, &what, &env, &w, durable, &trace);
        stop(journal, &env);
    }
    ReapTally::print("failpoint_witness");
}
