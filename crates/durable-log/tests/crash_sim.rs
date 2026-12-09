#![cfg(feature = "fault-injection")]
//! Crash tests on simulated storage, checked by the witness (spec 16; plan gate 3, unit B; v0.2 gate 2, unit F).
//!
//! Each seed runs seeded bursts of appends and barriers on 1 MiB segments (so it rolls over), crashes at a seeded
//! storage call (process kill or power loss), reopens and checks the witness. Between crashes the drivers also close
//! cleanly and reopen at seeded points, and about one append in 40 has an observer that panics, so its position is
//! withdrawn. After every successful open the drivers check the generation rule (a crash open raises it, a clean open
//! keeps it) and the tail invariant on the disk model (`support::tail_is_zero`). `DLOG_SEEDS` sets the number of
//! seeds (default 300; 100 for the tests that open many times per seed); `DLOG_SEED` runs one seed. On a failure the
//! test prints the seed, the crash call numbers it drew and the tails of the storage trace. `failed_sync_witness`
//! also fails seeded syncs, directory syncs included, in the create, in runs and in reopens.
//!
//! Replay: `DLOG_SEED=<seed> DLOG_CRASH_AT=<n1>,<n2>,...` reruns the same workload and crashes at the same call
//! numbers (the drawn numbers depend on a calibration run, so the override pins them). The writer, sync and
//! preparer threads interleave their storage calls by timing, so call number n in a replay is not always the same
//! call: a replay reproduces the workload and the crash call numbers, and usually, not always, the failure.
//!
//! Trims (R10; v0.2 gate 3, unit D): the workload calls `trim_before` and `trim_older_than` after about one burst in
//! eight, so every driver trims, and crashes and failed syncs cut some trims. `failpoint_witness` also fails each
//! `trim.*` point. Every power loss keeps an arbitrary subset of the unlinks that were not fsynced
//! (`UnlinkLoss::AnySubset`). The witness lets a certified record be absent only below a floor that a completed or
//! cut trim call could have set, and after every successful open no main segment is missing above the floor the
//! open reported (`support::main_ids_check`).
//!
//! `DLOG_REAPABLE=1` (plan gate 5, unit B): about one record in three is reapable, with a 30 s TTL, and the workload
//! moves the test clock a few seconds after about one burst in four, so reap segments expire, are reaped and are
//! cut by crashes too. The witness then allows gaps only for expired or reaped records and withdrawn positions.

mod support;

use std::cell::Cell;
use std::path::Path;
use std::sync::{Arc, Once};
use std::thread;
use std::time::Duration;

use durable_log::testing::{
    ScannedFrame, ScannedKind, all_synced, failure_check, tracked_main_segments, trimmed_request_check,
};
use durable_log::{
    Clock, Crash, Error, FailAction, Journal, OpenMode, Options, Position, Prefill, SimOp, SimStorage, Storage,
    TestClock, TestEnv, TrimReport, UnlinkLoss, inspect_with,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{
    HUGE, KIB, MIB, Scan, TrimTarget, Witness, class_of, main_ids_check, read_back, reapable_mode, record, ref_fields,
    tail_is_zero,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
/// Records per workload phase.
const RECORDS: u64 = 250;
/// Trace lines printed on a failure, from the crash and from the reopen.
const TRACE_TAIL: usize = 60;
/// The panic message of a seeded observer panic; the panic hook keeps it off stderr.
const OBSERVER_PANIC: &str = "seeded observer panic";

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

/// Keeps the seeded observer panics off stderr; every other panic is reported as before.
fn quiet_observer_panics() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let payload = info.payload();
            let msg =
                payload.downcast_ref::<&str>().copied().or_else(|| payload.downcast_ref::<String>().map(|s| &**s));
            if msg != Some(OBSERVER_PANIC) {
                previous(info);
            }
        }));
    });
}

/// Whether record `i` of `seed` is appended with an observer that panics: about one in 40. Drawn from its own rng,
/// so the workload's draws do not depend on it.
fn observer_panics(seed: u64, i: u64) -> bool {
    StdRng::seed_from_u64(seed ^ i.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x6f62_7372).random_ratio(1, 40)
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

/// Whether a trim follows the burst that ends before record `i`, and which: about one burst in eight. Drawn from its
/// own rng, so the workload's other draws do not depend on it. A third of the trims are `trim_before` an acknowledged
/// position, a third `trim_before` the next seq ("everything that can go"), and a third `trim_older_than` 0 to 5 s,
/// after the clock moved 0 to 3 s.
fn trim_draw(seed: u64, i: u64, w: &Witness, clock: &TestClock) -> Option<TrimTarget> {
    let mut rng = StdRng::seed_from_u64(seed ^ i.wrapping_mul(0xbf58_476d_1ce4_e5b9) ^ 0x7472_696d);
    if !rng.random_ratio(1, 8) {
        return None;
    }
    match rng.random_range(0..3u32) {
        0 if w.acked_count() > 0 => w.acked_nth(rng.random_range(0..w.acked_count())).map(TrimTarget::Before),
        1 => w.next_to_issue().map(TrimTarget::Before),
        _ => {
            clock.advance(Duration::from_secs(rng.random_range(0..=3)));
            Some(TrimTarget::OlderThan(Duration::from_secs(rng.random_range(0..=5))))
        }
    }
}

/// What the workload's trims did, per test thread, printed per test (`--nocapture`), so a run shows that trims drop
/// segments and that crashes cut some. Counts only; nothing asserts on them.
#[derive(Default, Clone, Copy)]
struct TrimTally {
    /// Calls that returned `Ok` and removed at least one segment.
    dropped: u64,
    /// Calls that returned `Ok` with nothing to drop.
    empty: u64,
    /// Calls that returned an error (cut by a crash, a failure point or a failed sync).
    failed: u64,
    /// Segments removed by calls that returned `Ok`.
    segments: u64,
}

thread_local! {
    static TRIM_TALLY: Cell<TrimTally> = Cell::new(TrimTally::default());
}

impl TrimTally {
    fn note(result: &durable_log::Result<TrimReport>) {
        let mut t = TRIM_TALLY.get();
        match result {
            Ok(r) if r.segments_removed > 0 => {
                t.dropped += 1;
                t.segments += r.segments_removed;
            }
            Ok(_) => t.empty += 1,
            Err(_) => t.failed += 1,
        }
        TRIM_TALLY.set(t);
    }

    fn print(test: &str) {
        let t = TRIM_TALLY.take();
        println!(
            "{test}: trims: {} dropped {} segments, {} dropped nothing, {} returned an error",
            t.dropped, t.segments, t.empty, t.failed
        );
    }
}

/// What a workload phase did.
struct Phase {
    /// The next record index.
    next: u64,
    /// An append or a barrier failed: the journal has failed or its storage died.
    failed: bool,
}

/// Seeded bursts of 1 to 4 concurrent appends of `record(seed, i)` for `i` in `first..first + count`, with a
/// barrier after about one burst in six. Records that `observer_panics` picks are appended with an observer that
/// panics; their position is withdrawn. With `DLOG_REAPABLE=1`, records are appended in `class_of(seed, i)` and the
/// clock moves 1 to 4 s after about one burst in four (no extra draws otherwise). After about one burst in eight
/// (`trim_draw`) it calls a trim, which the witness records (R10). Stops at the first error.
#[allow(clippy::too_many_arguments)]
fn workload(
    rt: &tokio::runtime::Runtime,
    journal: &Journal,
    clock: &TestClock,
    w: &mut Witness,
    seed: u64,
    rng: &mut StdRng,
    first: u64,
    count: u64,
) -> Phase {
    quiet_observer_panics();
    let end = first + count;
    let mut i = first;
    let mut failed = false;
    rt.block_on(async {
        tokio::time::timeout(HANG, async {
            while i < end {
                let burst = rng.random_range(1..=4u64).min(end - i);
                let tasks: Vec<_> = (i..i + burst)
                    .map(|k| {
                        let j = journal.clone();
                        let panics = observer_panics(seed, k);
                        let task = tokio::spawn(async move {
                            let (bytes, class) = (record(seed, k), class_of(seed, k));
                            if panics {
                                j.append_observed(bytes, class, |_| std::panic::panic_any(OBSERVER_PANIC)).await
                            } else {
                                j.append(bytes, class).await
                            }
                        });
                        (k, panics, task)
                    })
                    .collect();
                i += burst;
                let mut top: Option<Position> = None;
                for (k, panics, task) in tasks {
                    match task.await.expect("append task") {
                        Ok(p) => {
                            w.acked(p, k);
                            top = top.max(Some(p));
                        }
                        Err(Error::ObserverPanicked { position, .. }) if panics => w.withdrawn(position, k),
                        Err(_) if panics => {
                            w.inflight_observed(k);
                            failed = true;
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
                        Err(_) => {
                            failed = true;
                            return;
                        }
                    }
                }
                // Nothing is in flight here. `advance` returns once every thread it woke (sync, reaper, preparers)
                // has parked again or exited.
                if reapable_mode() && rng.random_ratio(1, 4) {
                    clock.advance(Duration::from_secs(rng.random_range(1..=4)));
                }
                // A seeded trim, with nothing in flight (R10).
                if let Some(target) = trim_draw(seed, i, w, clock) {
                    let id = w.trim_called(target);
                    let j = journal.clone();
                    let result = tokio::task::spawn_blocking(move || match target {
                        TrimTarget::Before(p) => j.trim_before(p),
                        TrimTarget::OlderThan(age) => j.trim_older_than(age),
                    })
                    .await
                    .expect("trim task");
                    TrimTally::note(&result);
                    match result {
                        Ok(report) => w.trim_returned(id, Ok(report.first_kept)),
                        Err(e) => {
                            w.trim_returned(id, Err(&e));
                            failed = true;
                            return;
                        }
                    }
                }
            }
        })
        .await
        .expect("the workload hung");
    });
    Phase { next: i, failed }
}

/// Drops the journal and waits for its threads, so they do not pile up across seeds.
fn stop(journal: Journal, env: &TestEnv) {
    drop(journal);
    let threads = env.threads.clone();
    bounded(move || threads.wait_all_exited());
}

/// Closes the journal and waits for its threads. Returns `close`'s result and the durable position after it.
fn close(rt: &tokio::runtime::Runtime, journal: Journal, env: &TestEnv) -> (durable_log::Result<()>, Option<Position>) {
    let handle = journal.clone();
    let closed = rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") });
    let durable = handle.durable();
    stop(handle, env);
    (closed, durable)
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
    w.use_clock(clock.clone());
    workload(&rt, &journal, &clock, &mut w, 0, &mut StdRng::seed_from_u64(0), 0, RECORDS);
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
/// crashed at the end; and how many opens were clean and crash opens. Printed per test (`--nocapture`), so a run
/// shows the crash points still land mid-workload and both kinds of open run.
#[derive(Default)]
struct Tally {
    fired: u64,
    at_end: u64,
    clean_opens: u64,
    crash_opens: u64,
}

impl Tally {
    fn add(&mut self, fired: bool) {
        if fired { self.fired += 1 } else { self.at_end += 1 }
    }

    fn print(&self, test: &str, calls: Calls) {
        println!(
            "{test}: {} phases crashed mid-workload, {} crashed after it (calibrated calls: workload {}, reopen {}); \
             checked opens: {} clean, {} crash",
            self.fired, self.at_end, calls.workload, calls.reopen, self.clean_opens, self.crash_opens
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
    } else {
        after_fired(sim, then);
    }
    (durable, !alive)
}

/// Arms a crash at the `n`-th storage call from now. It is armed as a kill: when the crash is a power loss, the
/// caller applies it with `after_fired` once the kill has fired, so the power loss keeps any subset of the unlinks
/// that were not fsynced (`UnlinkLoss::AnySubset`, R10). Every session is dead from the kill on, so nothing changes
/// the cache in between.
fn arm(sim: &SimStorage, n: u64) {
    sim.crash_at_op(n, Crash::Kill);
}

/// After an armed crash fired: the power loss, if the crash is one.
fn after_fired(sim: &SimStorage, then: Crash) {
    if let Crash::PowerLoss(seed) = then {
        power_loss(sim, seed);
    }
}

fn crash_now(sim: &SimStorage, then: Crash) {
    match then {
        Crash::Kill => sim.kill(),
        Crash::PowerLoss(seed) => power_loss(sim, seed),
    }
}

/// Every power loss in these drivers keeps an arbitrary subset of the unlinks that were not fsynced.
fn power_loss(sim: &SimStorage, seed: u64) {
    sim.power_loss_with(seed, UnlinkLoss::AnySubset);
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

    /// On the disk model right after an open returned: the tail invariant, and no main segment missing above the
    /// floor the open reported (R10).
    fn check_opened(&self, what: &str, crash_trace: &[String], journal: &Journal) {
        let disk = self.sim.disk_snapshot();
        if let Err(msg) = tail_is_zero(&*disk, dir()) {
            self.fail(what, crash_trace, &format!("after open, on disk: {msg}"));
        }
        if let Err(msg) = main_ids_check(&*disk, dir(), journal.info().first_kept) {
            self.fail(what, crash_trace, &format!("after open, on disk: {msg}"));
        }
    }
}

/// The kind of open a reopen must be.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Expect {
    /// After an unclean stop: a crash open with a higher generation.
    Crash,
    /// After a close that returned `Ok`: a clean open with the same generation.
    Clean,
    /// After a crash that may have cut a close after its mark, or an open: either, and the witness checks the
    /// generation against the kind the open reports.
    Either,
}

/// The first open of a new journal: a crash open of generation 1 (spec 5.5), with the tail invariant.
fn first_open(case: &Case, env: &TestEnv, w: &mut Witness, options: Options) -> Journal {
    let journal = Journal::open_with(DIR, options, env).expect("open");
    let info = journal.info();
    if info.generation.get() != 1 || info.opened_clean {
        let msg =
            format!("a new journal opened as generation {} (clean: {})", info.generation.get(), info.opened_clean);
        case.fail("first open", &[], &msg);
    }
    case.check_opened("first open", &[], &journal);
    w.opened(info.generation);
    journal
}

/// Reopens after a stop and checks the open's kind against `expect`, the witness against the disk (generation rule
/// included), the tail invariant and a full read back. Everything recovery accepted, and its `GenerationStart` or
/// open mark, is synced before `open` returns, so the check reads the disk, not the cache. Then settles the witness
/// and tells it the open's generation. The clock does not move here, so journal time is the test clock's (no reading
/// is ever ahead of it) and `read_back` knows exactly which records are expired.
#[allow(clippy::too_many_arguments)]
fn reopen_and_check(
    case: &Case,
    what: &str,
    env: &TestEnv,
    w: &mut Witness,
    durable_before: Option<Position>,
    crash_trace: &[String],
    expect: Expect,
    tally: &mut Tally,
    options: Options,
) -> (Journal, TestEnv) {
    let env = env.after_crash(&case.sim);
    let journal = match Journal::open_with(DIR, options, &env) {
        Ok(j) => j,
        Err(e) => case.fail(what, crash_trace, &format!("reopen failed: {e}")),
    };
    let info = journal.info();
    match (expect, info.opened_clean) {
        (Expect::Crash, true) => case.fail(what, crash_trace, "the stop was unclean, but the open was a clean open"),
        (Expect::Clean, false) => case.fail(what, crash_trace, "close returned Ok, but the open was a crash open"),
        _ => {}
    }
    if info.opened_clean {
        tally.clean_opens += 1
    } else {
        tally.crash_opens += 1
    }
    case.check_opened(what, crash_trace, &journal);
    let after = disk_scan(&case.sim);
    ReapTally::note(&after, case.clock.wall_nanos());
    if let Err(msg) = w.check_open(case.seed, &after, durable_before, info.generation, info.opened_clean) {
        case.fail(what, crash_trace, &msg);
    }
    if let Err(msg) = read_back(&journal, &after, case.clock.wall_nanos()) {
        case.fail(what, crash_trace, &msg);
    }
    w.settle(case.seed, &after);
    w.opened(info.generation);
    (journal, env)
}

/// A process kill keeps the page cache, so before any reopen a plain scan of the cache must hold every acknowledged
/// record and every withdrawn position. This checks the drivers and the write path without recovery.
fn check_cache_after_kill(case: &Case, what: &str, w: &Witness, crash_trace: &[String]) {
    let cache = Scan::of(&*case.sim, dir()).expect("scan the cache");
    if let Err(msg) = w.check_survivors(case.seed, &cache, w.max_issued()) {
        case.fail(what, crash_trace, &format!("before reopen: {msg}"));
    }
}

/// 0 to 2 seeded clean restarts between crashes: a short workload, `close` (which must return `Ok` and certify every
/// acknowledged record), sometimes a power loss after it, and a reopen that must be a clean open in the same
/// generation. Returns the open journal and the next record index.
#[allow(clippy::too_many_arguments)]
fn clean_restarts(
    case: &Case,
    rt: &tokio::runtime::Runtime,
    journal: Journal,
    env: TestEnv,
    w: &mut Witness,
    rng: &mut StdRng,
    first: u64,
    tally: &mut Tally,
) -> (Journal, TestEnv, u64) {
    let (mut journal, mut env, mut next) = (journal, env, first);
    for _ in 0..rng.random_range(0..=2u32) {
        let count = rng.random_range(0..=RECORDS / 4);
        let phase = workload(rt, &journal, &case.clock, w, case.seed, rng, next, count);
        next = phase.next;
        if phase.failed {
            case.fail("clean restart", &case.sim.trace(), "an append, barrier or trim failed with no fault armed");
        }
        let (closed, durable) = close(rt, journal, &env);
        if let Err(e) = closed {
            case.fail("clean restart", &case.sim.trace(), &format!("close failed with no fault armed: {e}"));
        }
        if durable < w.max_acked() {
            let msg = format!("close returned Ok but durable {durable:?} is below {:?}", w.max_acked());
            case.fail("clean restart", &case.sim.trace(), &msg);
        }
        let what = if rng.random_ratio(1, 3) {
            power_loss(&case.sim, case.seed ^ next);
            "clean close, power loss, reopen"
        } else {
            "clean close, reopen"
        };
        let trace = case.sim.trace();
        (journal, env) = reopen_and_check(case, what, &env, w, durable, &trace, Expect::Clean, tally, options());
    }
    (journal, env, next)
}

/// The end of a crash phase's workload: about one time in four, `close` while the crash point is armed. A close
/// that returns `Ok` wrote and synced its mark before any crash, so the next open must be clean; one that fails may
/// have been cut after its mark (a kill keeps the cache), so either kind is right. Without a close, or after a failed
/// append, the next open must be a crash open.
fn maybe_close_armed(
    rt: &tokio::runtime::Runtime,
    journal: Journal,
    phase: &Phase,
    rng: &mut StdRng,
) -> (Journal, Expect) {
    if phase.failed || !rng.random_ratio(1, 4) {
        return (journal, Expect::Crash);
    }
    let handle = journal.clone();
    let closed = rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") });
    // The threads have exited, or exit on a dead session; `end_phase` waits for them.
    (handle, if closed.is_ok() { Expect::Clean } else { Expect::Either })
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
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        let journal = first_open(&case, &env, &mut w, options());
        let (journal, env, next) = clean_restarts(&case, &rt, journal, env, &mut w, &mut rng, 0, &mut tally);
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, power_loss);
        arm(&sim, n);
        let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next, RECORDS);
        let (journal, expect) = maybe_close_armed(&rt, journal, &phase, &mut rng);
        let (durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        if !power_loss {
            check_cache_after_kill(&case, what, &w, &trace);
        }
        let (journal, env) =
            reopen_and_check(&case, what, &env, &mut w, durable, &trace, expect, &mut tally, options());
        stop(journal, &env);
    }
    tally.print("power_loss_witness", calls);
    ReapTally::print("power_loss_witness");
    TrimTally::print("power_loss_witness");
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
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        let journal = first_open(&case, &env, &mut w, options());
        let (journal, env, next) = clean_restarts(&case, &rt, journal, env, &mut w, &mut rng, 0, &mut tally);

        // Phase 1: a kill, usually with a dirty tail.
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, false);
        arm(&sim, n);
        let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next, RECORDS);
        let (durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        check_cache_after_kill(&case, "kill", &w, &trace);
        let (journal, env) =
            reopen_and_check(&case, "kill", &env, &mut w, durable, &trace, Expect::Crash, &mut tally, options());
        let (journal, env, next) = clean_restarts(&case, &rt, journal, env, &mut w, &mut rng, phase.next, &mut tally);

        // Phase 2: append and barrier on the recovered journal, then a power loss.
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, true);
        arm(&sim, n);
        let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next, RECORDS);
        let (journal, expect) = maybe_close_armed(&rt, journal, &phase, &mut rng);
        let (durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        let what = "kill, then power loss";
        let (journal, env) =
            reopen_and_check(&case, what, &env, &mut w, durable, &trace, expect, &mut tally, options());
        let (journal, env, _) = clean_restarts(&case, &rt, journal, env, &mut w, &mut rng, phase.next, &mut tally);
        stop(journal, &env);
    }
    tally.print("kill_then_power_loss_witness", calls);
    ReapTally::print("kill_then_power_loss_witness");
    TrimTally::print("kill_then_power_loss_witness");
}

/// Opens that each reopen of `crash_during_reopen_witness` makes before the final, checked one.
const REOPENS: u64 = 3;

/// A crash at a seeded storage call inside reopen (gate 3 review), several times per seed: after 0 to 2 clean
/// restarts, a workload phase ends in a kill or a power loss, sometimes inside a `close`, so the reopens that follow
/// are crash opens or clean opens; then each of `REOPENS` reopens crashes at a seeded call (kill or power loss), or,
/// when it finishes first, is checked and crashed right after; then the inspector reads the state without writing,
/// a last reopen is checked against the witness, a clean restart may follow, and the inspector finds no problem in
/// the healthy journal.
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
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        let journal = first_open(&case, &env, &mut w, options());
        let (journal, env, next) = clean_restarts(&case, &rt, journal, env, &mut w, &mut rng, 0, &mut tally);
        let (n, then) = draw_crash(&mut rng, &mut case.draws, calls.workload, seed, power_loss);
        arm(&sim, n);
        let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next, RECORDS);
        let (journal, mut expect) = maybe_close_armed(&rt, journal, &phase, &mut rng);
        let (mut durable, trace) = end_phase(&sim, &env, journal, then, &mut tally);
        let mut env = env;
        for round in 0..REOPENS {
            let what = format!("crash during reopen {round}");
            let power_loss = rng.random_bool(0.5);
            // Up to twice the calibrated count: a reopen after a power loss can do more than one after a kill.
            let (m, then) = draw_crash(&mut rng, &mut case.draws, 2 * calls.reopen, seed * 7 + round, power_loss);
            env = env.after_crash(&sim);
            arm(&sim, m);
            let opened = Journal::open_with(DIR, options(), &env);
            sim.crash_at_op(u64::MAX, Crash::Kill);
            let alive = env.storage.exists(dir()).is_ok();
            if !alive {
                after_fired(&sim, then);
            }
            match opened {
                Ok(journal) => {
                    finished_opens += 1;
                    // The open returned: what it synced holds, whatever crashes next. A clean state stays clean
                    // until an open writes its open mark, so after a finished open the next one is a crash open.
                    let info = journal.info();
                    if expect == Expect::Crash && info.opened_clean {
                        case.fail(&what, &trace, "the stop was unclean, but the open was a clean open");
                    }
                    case.check_opened(&what, &trace, &journal);
                    let after = disk_scan(&sim);
                    let checked = w.check_open(seed, &after, durable, info.generation, info.opened_clean);
                    if let Err(msg) = checked {
                        case.fail(&what, &trace, &msg);
                    }
                    w.settle(seed, &after);
                    w.opened(info.generation);
                    durable = durable.max(w.max_issued());
                    expect = Expect::Crash;
                    if alive {
                        crash_now(&sim, then);
                    }
                    stop(journal, &env);
                }
                Err(e) if alive => case.fail(&what, &trace, &format!("reopen failed without a crash: {e}")),
                Err(_) => {
                    crashed_opens += 1;
                    // A clean open cut after its open mark may leave a crash state; one cut before it, a clean one.
                    if expect == Expect::Clean {
                        expect = Expect::Either;
                    }
                    let threads = env.threads.clone();
                    bounded(move || threads.wait_all_exited());
                }
            }
        }
        // The inspector reads the state and changes nothing.
        let writes = [SimOp::Write, SimOp::Create, SimOp::Rename, SimOp::Remove, SimOp::SyncData, SimOp::SyncDir];
        let before: Vec<u64> = writes.iter().map(|&op| sim.op_count(op)).collect();
        if let Err(e) = inspect_with(DIR, &env.after_crash(&sim)) {
            case.fail("inspect after crashed reopens", &trace, &format!("inspect failed: {e}"));
        }
        let after: Vec<u64> = writes.iter().map(|&op| sim.op_count(op)).collect();
        if before != after {
            case.fail("inspect after crashed reopens", &trace, "inspect wrote");
        }
        let what = "reopen after crashed reopens";
        let (journal, env) =
            reopen_and_check(&case, what, &env, &mut w, durable, &trace, expect, &mut tally, options());
        let (journal, env, _) = clean_restarts(&case, &rt, journal, env, &mut w, &mut rng, phase.next, &mut tally);
        stop(journal, &env);
        match inspect_with(DIR, &env.after_crash(&sim)) {
            Ok(report) if report.problems.is_empty() => {}
            Ok(report) => case.fail("inspect at the end", &trace, &format!("problems: {:?}", report.problems)),
            Err(e) => case.fail("inspect at the end", &trace, &format!("inspect failed: {e}")),
        }
    }
    tally.print("crash_during_reopen_witness", calls);
    ReapTally::print("crash_during_reopen_witness");
    TrimTally::print("crash_during_reopen_witness");
    println!("crash_during_reopen_witness: {crashed_opens} reopens crashed inside, {finished_opens} finished first");
}

/// Appends records `first..` one at a time, with no barrier, until the active main segment is `rolls` above the one
/// active now (at most `RECORDS` records). Returns the next record index. Every append is acknowledged to the witness.
fn append_until_rolled(
    case: &Case,
    rt: &tokio::runtime::Runtime,
    j: &Journal,
    w: &mut Witness,
    first: u64,
    rolls: u64,
) -> u64 {
    let start = active_segment(j);
    let mut i = first;
    while active_segment(j) < start + rolls && i < first + 4 * RECORDS {
        let (bytes, class) = (record(case.seed, i), class_of(case.seed, i));
        match rt.block_on(async { tokio::time::timeout(HANG, j.append(bytes, class)).await.expect("append hung") }) {
            Ok(p) => w.acked(p, i),
            Err(e) => case.fail("trim cut after its frame", &case.sim.trace(), &format!("append failed: {e}")),
        }
        i += 1;
    }
    i
}

/// A `trim_before` target: the next position to be issued three times in four, else an acknowledged one.
fn trim_target(w: &Witness, rng: &mut StdRng) -> Position {
    let target = match rng.random_range(0..4u32) {
        0 if w.acked_count() > 0 => w.acked_nth(rng.random_range(0..w.acked_count())),
        _ => w.next_to_issue(),
    };
    target.expect("a position")
}

/// `Trimmed` frames in the page cache.
fn trimmed_frames(sim: &SimStorage) -> usize {
    Scan::of(sim, dir()).expect("scan the cache").frames.iter().filter(|f| f.kind == ScannedKind::Trimmed).count()
}

fn active_segment(j: &Journal) -> u64 {
    tracked_main_segments(j).iter().find(|(_, active)| *active).map_or(0, |(id, _)| *id)
}

/// Spec 10: the `through` of a `Trimmed` frame is below the active segment and below the segment that holds the end
/// of the certified prefix. `durable` is the certified position when the frame was written (the sync thread was held
/// since every pass was done, so the writer's certified state and the published `durable` are the same).
fn check_trim_clamp(case: &Case, cache: &Scan, durable: Option<Position>, active: u64) {
    let Some(t) = cache.frames.iter().rfind(|f| f.kind == ScannedKind::Trimmed) else { return };
    let through = u64::from_le_bytes(t.payload[..8].try_into().unwrap());
    let certified_segment = durable.map_or(0, |d| {
        let (g, s) = d.parts();
        let holds = |f: &&ScannedFrame| {
            matches!(f.kind, ScannedKind::Record | ScannedKind::ReapRef | ScannedKind::Withdrawn)
                && (f.generation, f.seq) == (g, s)
        };
        cache.frames.iter().find(holds).map_or(0, |f| f.segment)
    });
    if through >= active || through >= certified_segment {
        let msg = format!(
            "a Trimmed frame through {through} with the active segment {active} and the certified prefix ending in \
             segment {certified_segment} (durable {durable:?})"
        );
        case.fail("trim cut after its frame", &case.sim.trace(), &msg);
    }
}

/// A trim cut after its `Trimmed` frame was written and before it was synced, then an open cut by a power loss
/// (gate 3 review, major 1). Each seed takes one of two ways:
///
/// - crash: the sync thread held after its capture (`sync.after_capture`, once every pass is done), records appended
///   past the certified segment, a trim held at `trim.after_frame`, sometimes more records into a later segment (so
///   the frame is not in the segment the crash open's step 6 syncs), then a kill. The frame's `through` is checked
///   against the writer's clamp on the cache;
/// - clean: the writer held before the close mark (`close.before_mark`), a trim's request served in front of it, and
///   the final sync fails. The frame and the mark are in the page cache only, so the next open is a clean open.
///
/// Then each of `REOPENS` reopens is cut at a seeded storage call by a power loss that keeps any subset of the
/// unlinks that were not fsynced (`UnlinkLoss::AnySubset`), or is checked and crashed when it finishes first; then a
/// last reopen is checked against the witness. An open that unlinks trim leftovers before its own sync (step 7, C7)
/// loses the frame and keeps the unlinks.
#[test]
fn trim_cut_after_its_frame_witness() {
    let calls = calibrate();
    let rt = rt();
    let mut tally = Tally::default();
    let (mut framed, mut clean_cases, mut crashed_opens) = (0u64, 0u64, 0u64);
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x7472_6366);
        let (env, sim, clock) = TestEnv::sim(seed);
        let mut case = Case::new(seed, &sim, &clock);
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        let journal = first_open(&case, &env, &mut w, options());
        let (journal, env, next) = clean_restarts(&case, &rt, journal, env, &mut w, &mut rng, 0, &mut tally);
        let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next, RECORDS / 2);
        if phase.failed {
            case.fail(
                "trim cut after its frame",
                &sim.trace(),
                "an append, barrier or trim failed with no fault armed",
            );
        }
        // Segments to drop: roll over once or twice, then certify everything.
        let next = append_until_rolled(&case, &rt, &journal, &mut w, phase.next, rng.random_range(1..=2));
        if let Some(p) = w.max_acked() {
            match rt.block_on(journal.wait_durable(p)) {
                Ok(()) => w.barrier(p),
                Err(e) => case.fail("trim cut after its frame", &sim.trace(), &format!("barrier failed: {e}")),
            }
        }
        let clean = rng.random_bool(0.5);
        let what = if clean { "trim before a failed close mark" } else { "trim killed after its frame" };
        let (durable, expect) = if clean {
            clean_cases += 1;
            let active = active_segment(&journal);
            let frames_before = trimmed_frames(&sim);
            let target = trim_target(&w, &mut rng);
            env.failpoints.set("close.before_mark", FailAction::Hold, 0);
            let trimmer = journal.clone();
            let pending = trimmed_request_check(&journal);
            let handle = journal.clone();
            let closing = rt.spawn(async move { tokio::time::timeout(HANG, journal.close()).await });
            let fp = env.failpoints.clone();
            bounded(move || fp.wait_until_held("close.before_mark"));
            let id = w.trim_called(TrimTarget::Before(target));
            let trim = thread::spawn(move || trimmer.trim_before(target));
            // The request waits in the writer's slot, or the trim returned first: nothing to drop.
            let trim = bounded(move || {
                while !pending() && !trim.is_finished() {
                    thread::yield_now();
                }
                trim
            });
            // By name: a file the preparer made keeps its `.tmp` name in the sim's fault matching.
            sim.fail_next(SimOp::SyncData, &format!("{active:020}.seg"), std::io::ErrorKind::Other);
            env.failpoints.release("close.before_mark");
            let trimmed = trim.join().expect("trim thread");
            TrimTally::note(&trimmed);
            match &trimmed {
                Ok(report) => w.trim_returned(id, Ok(report.first_kept)),
                Err(e) => w.trim_returned(id, Err(e)),
            }
            let closed = rt.block_on(closing).expect("close task").expect("close hung");
            framed += u64::from(trimmed_frames(&sim) > frames_before);
            let durable = handle.durable();
            stop(handle, &env);
            (durable, if closed.is_ok() { Expect::Clean } else { Expect::Either })
        } else {
            // Once every pass is done, so the pass that holds is one this phase starts: the frame stays unsynced.
            let j = journal.clone();
            bounded(move || {
                while !all_synced(&j) {
                    thread::yield_now();
                }
            });
            env.failpoints.set("sync.after_capture", FailAction::Hold, 0);
            let durable = journal.durable();
            // Records past the certified segment, so a target past them tests the writer's clamp.
            let next = append_until_rolled(&case, &rt, &journal, &mut w, next, rng.random_range(0..=1));
            let target = trim_target(&w, &mut rng);
            env.failpoints.set("trim.after_frame", FailAction::Hold, 0);
            let id = w.trim_called(TrimTarget::Before(target));
            let trimmer = journal.clone();
            let trim = thread::spawn(move || trimmer.trim_before(target));
            let fp = env.failpoints.clone();
            // The trim reaches its frame, or returns first when the writer's clamp leaves nothing new to drop.
            let (reached, trim) = bounded(move || {
                loop {
                    if fp.hits("trim.after_frame") > 0 {
                        return (true, trim);
                    }
                    if trim.is_finished() {
                        return (false, trim);
                    }
                    thread::yield_now();
                }
            });
            let active = active_segment(&journal);
            if reached {
                framed += 1;
                if rng.random_bool(0.5) {
                    append_until_rolled(&case, &rt, &journal, &mut w, next, 1);
                }
            } else {
                let trimmed = trim.join().expect("trim thread");
                TrimTally::note(&trimmed);
                match &trimmed {
                    Ok(report) => w.trim_returned(id, Ok(report.first_kept)),
                    Err(e) => w.trim_returned(id, Err(e)),
                }
            }
            check_trim_clamp(&case, &Scan::of(&*sim, dir()).unwrap(), durable, active);
            sim.kill();
            env.failpoints.release("trim.after_frame");
            env.failpoints.release("sync.after_capture");
            stop(journal, &env);
            check_cache_after_kill(&case, what, &w, &sim.trace());
            (durable, Expect::Crash)
        };
        let trace = sim.trace();
        let (mut durable, mut expect) = (durable, expect);
        let mut env = env;
        for round in 0..REOPENS {
            let what = format!("{what}: cut reopen {round}");
            let (m, then) = draw_crash(&mut rng, &mut case.draws, 2 * calls.reopen, seed * 11 + round, true);
            env = env.after_crash(&sim);
            arm(&sim, m);
            let opened = Journal::open_with(DIR, options(), &env);
            sim.crash_at_op(u64::MAX, Crash::Kill);
            let alive = env.storage.exists(dir()).is_ok();
            if !alive {
                after_fired(&sim, then);
            }
            match opened {
                Ok(journal) => {
                    let info = journal.info();
                    if expect == Expect::Crash && info.opened_clean {
                        case.fail(&what, &trace, "the stop was unclean, but the open was a clean open");
                    }
                    case.check_opened(&what, &trace, &journal);
                    let after = disk_scan(&sim);
                    if let Err(msg) = w.check_open(seed, &after, durable, info.generation, info.opened_clean) {
                        case.fail(&what, &trace, &msg);
                    }
                    w.settle(seed, &after);
                    w.opened(info.generation);
                    durable = durable.max(w.max_issued());
                    expect = Expect::Crash;
                    if alive {
                        crash_now(&sim, then);
                    }
                    stop(journal, &env);
                }
                Err(e) if alive => case.fail(&what, &trace, &format!("reopen failed without a crash: {e}")),
                Err(_) => {
                    crashed_opens += 1;
                    if expect == Expect::Clean {
                        expect = Expect::Either;
                    }
                    let threads = env.threads.clone();
                    bounded(move || threads.wait_all_exited());
                }
            }
        }
        let what = format!("{what}: reopen after cut reopens");
        let (journal, env) =
            reopen_and_check(&case, &what, &env, &mut w, durable, &trace, expect, &mut tally, options());
        stop(journal, &env);
    }
    tally.print("trim_cut_after_its_frame_witness", calls);
    TrimTally::print("trim_cut_after_its_frame_witness");
    println!(
        "trim_cut_after_its_frame_witness: {framed} trims wrote their frame, {clean_cases} clean cases, \
         {crashed_opens} reopens crashed inside"
    );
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

/// The trim's failure points (R10, gate 3), between its steps. A trim that fails at one fails the journal; the
/// open after the power loss finishes the trim or drops it.
const TRIM_FAILPOINTS: [&str; 7] = [
    "trim.before_frame",
    "trim.after_frame",
    "trim.after_sync",
    "trim.after_catalog",
    "trim.between_unlinks",
    "trim.before_dir_sync",
    "trim.after_dir_sync",
];

fn failpoints() -> Vec<&'static str> {
    let mut v = FAILPOINTS.to_vec();
    v.extend(TRIM_FAILPOINTS);
    if reapable_mode() {
        v.extend(REAP_FAILPOINTS);
    }
    v
}

#[test]
fn failpoint_witness() {
    let rt = rt();
    let mut tally = Tally::default();
    let (mut trim_seeds, mut trim_fired) = (0u64, 0u64);
    for seed in seeds(300) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x6670);
        let points = failpoints();
        let point = points[(seed % points.len() as u64) as usize];
        let what = format!("failure point {point}");
        let (env, sim, clock) = TestEnv::sim(seed);
        let case = Case::new(seed, &sim, &clock);
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        let journal = first_open(&case, &env, &mut w, options());
        // Armed after open: the first spare's preparation is part of open. A phase makes only a few trims that
        // reach their frame, so a trim point fires at its first or second hit.
        let is_trim = TRIM_FAILPOINTS.contains(&point);
        let after_hits = rng.random_range(0..if is_trim { 2 } else { 4 });
        env.failpoints.set(point, FailAction::Error(std::io::ErrorKind::Other), after_hits);
        workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, 0, RECORDS);
        if is_trim {
            trim_seeds += 1;
            trim_fired += u64::from(env.failpoints.hits(point) > after_hits);
        }
        // Close: success certifies everything acknowledged; a failure returns the cause. Either way the threads
        // stop; then a power loss. A failed journal writes no close mark, so its next open is a crash open; a close
        // that returned `Ok` synced its mark, so the next open is clean.
        let failed = failure_check(&journal);
        let (closed, durable) = close(&rt, journal, &env);
        if closed.is_ok() && durable < w.max_acked() {
            let msg = format!("close succeeded but durable {durable:?} is below {:?}", w.max_acked());
            case.fail(&what, &sim.trace(), &msg);
        }
        let expect = match (failed().is_some(), closed.is_ok()) {
            (true, true) => case.fail(&what, &sim.trace(), "close returned Ok on a failed journal"),
            (true, false) => Expect::Crash,
            (false, true) => Expect::Clean,
            (false, false) => Expect::Either,
        };
        power_loss(&sim, seed);
        let trace = sim.trace();
        let (journal, env) =
            reopen_and_check(&case, &what, &env, &mut w, durable, &trace, expect, &mut tally, options());
        stop(journal, &env);
    }
    println!(
        "failpoint_witness: checked opens: {} clean, {} crash; a trim point fired in {trim_fired} of {trim_seeds} \
         seeds",
        tally.clean_opens, tally.crash_opens
    );
    ReapTally::print("failpoint_witness");
    TrimTally::print("failpoint_witness");
}

/// How a run of `generation_changes_exactly_at_unclean_stops` ends.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Stop {
    /// `close` returns `Ok`: clean.
    Close,
    /// `close` returns `Ok`, then a power loss: still clean, the mark was synced.
    CloseThenPowerLoss,
    /// A process kill: unclean, also with nothing appended since the open.
    Kill,
    /// A power loss: unclean.
    PowerLoss,
    /// The last handle dropped without `close`, cut by a kill while the writer is held before the close mark:
    /// unclean.
    DropCutShort,
    /// A write fails (`writer.before_reply`), the journal fails, `close` returns the failure: unclean.
    Failure,
}

const STOPS: [Stop; 6] =
    [Stop::Close, Stop::CloseThenPowerLoss, Stop::Kill, Stop::PowerLoss, Stop::DropCutShort, Stop::Failure];

impl Stop {
    fn clean(self) -> bool {
        matches!(self, Stop::Close | Stop::CloseThenPowerLoss)
    }
}

/// Stops per seed in `generation_changes_exactly_at_unclean_stops`.
const STOPS_PER_SEED: u64 = 10;

/// R6 (spec 5.5): a seeded sequence of clean closes, kills, drops without close, failures and power losses, with
/// 64 KiB short segments so that marks, `Withdrawn` frames and other internal frames cross rollovers. Each run
/// appends 0 to 40 records (none about one time in four, so a kill right after an open is common). The generation
/// rises at each unclean stop and only there, `opened_clean` says which, and the witness and the tail invariant hold
/// after every open.
#[test]
fn generation_changes_exactly_at_unclean_stops() {
    let rt = rt();
    let mut counts = [0u64; STOPS.len()];
    for seed in seeds(100) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x6765_6e73);
        let (mut env, sim, clock) = TestEnv::sim(seed);
        env.short_segment = Some(64 * KIB as u64);
        let case = Case::new(seed, &sim, &clock);
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        let mut tally = Tally::default();
        let mut journal = first_open(&case, &env, &mut w, options());
        let mut generation = journal.info().generation;
        let mut next = 0u64;
        for step in 0..STOPS_PER_SEED {
            let count = if rng.random_ratio(1, 4) { 0 } else { rng.random_range(1..=40) };
            let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next, count);
            next = phase.next;
            let stop_kind = STOPS[rng.random_range(0..STOPS.len())];
            counts[STOPS.iter().position(|s| *s == stop_kind).unwrap()] += 1;
            let what = format!("step {step}: {stop_kind:?} after {count} appends");
            if phase.failed {
                case.fail(&what, &sim.trace(), "an append, barrier or trim failed with no fault armed");
            }
            let durable = match stop_kind {
                Stop::Close | Stop::CloseThenPowerLoss => {
                    let (closed, durable) = close(&rt, journal, &env);
                    if let Err(e) = closed {
                        case.fail(&what, &sim.trace(), &format!("close failed with no fault armed: {e}"));
                    }
                    if stop_kind == Stop::CloseThenPowerLoss {
                        power_loss(&sim, seed * 31 + step);
                    }
                    durable
                }
                Stop::Kill | Stop::PowerLoss => {
                    let durable = journal.durable();
                    crash_now(
                        &sim,
                        if stop_kind == Stop::Kill { Crash::Kill } else { Crash::PowerLoss(seed * 31 + step) },
                    );
                    stop(journal, &env);
                    durable
                }
                Stop::DropCutShort => {
                    env.failpoints.set("close.before_mark", FailAction::Hold, 0);
                    let durable = journal.durable();
                    drop(journal);
                    let fp = env.failpoints.clone();
                    bounded(move || fp.wait_until_held("close.before_mark"));
                    sim.kill();
                    env.failpoints.release("close.before_mark");
                    let threads = env.threads.clone();
                    bounded(move || threads.wait_all_exited());
                    durable
                }
                Stop::Failure => {
                    env.failpoints.set("writer.before_reply", FailAction::Error(std::io::ErrorKind::Other), 0);
                    let appended = rt.block_on(async {
                        tokio::time::timeout(HANG, journal.append(record(seed, next), class_of(seed, next)))
                            .await
                            .expect("append hung")
                    });
                    w.inflight(next);
                    next += 1;
                    if appended.is_ok() {
                        case.fail(&what, &sim.trace(), "the append succeeded through an armed writer.before_reply");
                    }
                    let failed = failure_check(&journal);
                    let (closed, durable) = close(&rt, journal, &env);
                    if failed().is_none() || closed.is_ok() {
                        let msg = format!("the journal did not fail (close: {closed:?})");
                        case.fail(&what, &sim.trace(), &msg);
                    }
                    durable
                }
            };
            let expect = if stop_kind.clean() { Expect::Clean } else { Expect::Crash };
            let trace = sim.trace();
            (journal, env) =
                reopen_and_check(&case, &what, &env, &mut w, durable, &trace, expect, &mut tally, options());
            let now = journal.info().generation;
            let ok = if stop_kind.clean() { now == generation } else { now > generation };
            if !ok {
                let msg = format!("generation {} became {} at a {stop_kind:?}", generation.get(), now.get());
                case.fail(&what, &trace, &msg);
            }
            generation = now;
        }
        let (closed, _) = close(&rt, journal, &env);
        if let Err(e) = closed {
            case.fail("final close", &sim.trace(), &format!("close failed: {e}"));
        }
    }
    let by_kind: Vec<String> = STOPS.iter().zip(counts).map(|(s, n)| format!("{s:?} {n}")).collect();
    println!("generation_changes_exactly_at_unclean_stops: stops: {}", by_kind.join(", "));
}

/// The syncs `failed_sync_witness` fails: the next call of the op whose path contains the text. `"/"` is the first
/// directory sync of any kind (at a create, the parent's).
const SYNC_FAULTS: [(SimOp, &str); 6] = [
    (SimOp::SyncDir, "/"),
    (SimOp::SyncDir, "/j"),
    (SimOp::SyncDir, "/j/main"),
    (SimOp::SyncDir, "/j/reap"),
    (SimOp::SyncData, "/j/main/"),
    (SimOp::SyncData, "/j/generations"),
];

/// Arms one seeded failed sync (spec 7: the pages stay clean in the cache and are not on disk) and names it.
fn arm_failed_sync(sim: &SimStorage, rng: &mut StdRng) -> String {
    let (op, path) = SYNC_FAULTS[rng.random_range(0..SYNC_FAULTS.len())];
    sim.fail_next(op, path, std::io::ErrorKind::Other);
    format!("failed {op:?} {path}")
}

/// Stops per seed in `failed_sync_witness`.
const SYNC_STEPS: u64 = 6;

/// Failed syncs, directory syncs included, mixed with kills, power losses and clean closes across many opens (gate 2
/// review). About half the seeds cut the create of the journal with a kill or a failed sync, sometimes followed by a
/// power loss. Then each step may arm a failed sync, runs 0 to 60 appends, and stops with a close, a close and a
/// power loss, a kill or a power loss. About one reopen in three first runs with another failed sync armed: if it
/// fails, it is retried; if it finishes, it is checked and killed. Every checked open holds the witness and the tail
/// invariant; a failed journal's next open is a crash open, a close that returned `Ok` gives a clean one.
#[test]
fn failed_sync_witness() {
    let rt = rt();
    let mut tally = Tally::default();
    let (mut cut_creates, mut failed_reopens) = (0u64, 0u64);
    for seed in seeds(100) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x6673_796e);
        let (mut env, sim, clock) = TestEnv::sim(seed);
        env.short_segment = Some(64 * KIB as u64);
        let case = Case::new(seed, &sim, &clock);
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        if rng.random_bool(0.5) {
            if rng.random_bool(0.5) {
                sim.crash_at_op(rng.random_range(1..=40), Crash::Kill);
            } else {
                arm_failed_sync(&sim, &mut rng);
            }
            let opened = Journal::open_with(DIR, options(), &env);
            sim.crash_at_op(u64::MAX, Crash::Kill);
            sim.clear_faults();
            match opened {
                // The open finished first: nothing was appended, and a kill ends it.
                Ok(journal) => {
                    crash_now(&sim, Crash::Kill);
                    stop(journal, &env);
                }
                Err(_) => {
                    cut_creates += 1;
                    let threads = env.threads.clone();
                    bounded(move || threads.wait_all_exited());
                }
            }
            if rng.random_ratio(1, 3) {
                power_loss(&sim, seed);
            }
            env = env.after_crash(&sim);
        }
        let trace = sim.trace();
        let what = "the first checked open";
        let (mut journal, mut env) =
            reopen_and_check(&case, what, &env, &mut w, None, &trace, Expect::Crash, &mut tally, options());
        let mut next = 0u64;
        for step in 0..SYNC_STEPS {
            let fault = rng.random_bool(0.5).then(|| arm_failed_sync(&sim, &mut rng));
            let count = rng.random_range(0..=60);
            let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, next, count);
            next = phase.next;
            let failed = failure_check(&journal);
            let stop_kind = rng.random_range(0..4u32);
            let what = format!("step {step}: {fault:?}, {count} appends, stop {stop_kind}");
            let (mut expect, mut durable) = match stop_kind {
                0 | 1 => {
                    // Read before the close: a journal that has already failed writes no close mark (spec 12).
                    let failed_before = failed().is_some();
                    let (closed, durable) = close(&rt, journal, &env);
                    if closed.is_ok() && durable < w.max_acked() {
                        let msg = format!("close succeeded but durable {durable:?} is below {:?}", w.max_acked());
                        case.fail(&what, &sim.trace(), &msg);
                    }
                    // A journal that failed before the close writes no mark: a crash open. Otherwise a failed close:
                    // the failed sync may be the close mark's own, after the mark was written. The mark then reads
                    // back from the cache (or a power loss keeps its sector), and the next open is clean and rewrites
                    // it (spec 8, C7). So either kind is right.
                    let expect = match (failed().is_some(), closed.is_ok()) {
                        (true, true) => case.fail(&what, &sim.trace(), "close returned Ok on a failed journal"),
                        (false, true) => Expect::Clean,
                        (_, false) if failed_before => Expect::Crash,
                        (_, false) => Expect::Either,
                    };
                    if stop_kind == 1 {
                        power_loss(&sim, seed * 31 + step);
                    }
                    (expect, durable)
                }
                _ => {
                    let durable = journal.durable();
                    crash_now(&sim, if stop_kind == 2 { Crash::Kill } else { Crash::PowerLoss(seed * 31 + step) });
                    stop(journal, &env);
                    (Expect::Crash, durable)
                }
            };
            sim.clear_faults();
            let trace = sim.trace();
            if rng.random_ratio(1, 3) {
                let fault = arm_failed_sync(&sim, &mut rng);
                env = env.after_crash(&sim);
                let opened = Journal::open_with(DIR, options(), &env);
                sim.clear_faults();
                let what = format!("{what}; reopen with a {fault}");
                match opened {
                    Ok(j) => {
                        // It finished: what it synced holds. Checked, then killed, so the next open is a crash open.
                        let info = j.info();
                        if expect == Expect::Crash && info.opened_clean {
                            case.fail(&what, &trace, "the stop was unclean, but the open was a clean open");
                        }
                        case.check_opened(&what, &trace, &j);
                        let after = disk_scan(&sim);
                        if let Err(msg) = w.check_open(seed, &after, durable, info.generation, info.opened_clean) {
                            case.fail(&what, &trace, &msg);
                        }
                        w.settle(seed, &after);
                        w.opened(info.generation);
                        durable = durable.max(w.max_issued());
                        crash_now(&sim, Crash::Kill);
                        stop(j, &env);
                        expect = Expect::Crash;
                    }
                    Err(_) => {
                        failed_reopens += 1;
                        // A clean open cut after its open mark leaves a crash state.
                        if expect == Expect::Clean {
                            expect = Expect::Either;
                        }
                        let threads = env.threads.clone();
                        bounded(move || threads.wait_all_exited());
                    }
                }
            }
            (journal, env) =
                reopen_and_check(&case, &what, &env, &mut w, durable, &trace, expect, &mut tally, options());
        }
        stop(journal, &env);
    }
    println!(
        "failed_sync_witness: {cut_creates} creates cut, {failed_reopens} reopens failed; checked opens: {} clean, {} \
         crash",
        tally.clean_opens, tally.crash_opens
    );
    ReapTally::print("failed_sync_witness");
    TrimTally::print("failed_sync_witness");
}

/// The tail invariant (spec 16.1). The crash drivers check it after every successful open; this test shows the
/// check itself has teeth: on a disk snapshot taken after a new, a crash and a clean open (spares made at open with
/// `Prefill::OnOpen`), a nonzero byte above the active segment's frontier or after a spare's header is rejected.
#[test]
fn tail_is_zero_on_disk_whenever_open_returns() {
    let rt = rt();
    let mut tally = Tally::default();
    let mut opts = options();
    opts.prefill = Prefill::OnOpen;
    for seed in seeds(300).take(30) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x7461_696c);
        let (env, sim, clock) = TestEnv::sim(seed);
        let case = Case::new(seed, &sim, &clock);
        let mut w = Witness::new();
        w.use_clock(clock.clone());
        let journal = first_open(&case, &env, &mut w, opts.clone());
        let count = rng.random_range(1..=RECORDS);
        let phase = workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, 0, count);
        let durable = journal.durable();
        sim.kill();
        stop(journal, &env);
        let trace = sim.trace();
        let (journal, env) =
            reopen_and_check(&case, "kill", &env, &mut w, durable, &trace, Expect::Crash, &mut tally, opts.clone());
        let more = rng.random_range(0..=20);
        workload(&rt, &journal, &case.clock, &mut w, seed, &mut rng, phase.next, more);
        let (closed, durable) = close(&rt, journal, &env);
        closed.expect("close");
        let (journal, env) =
            reopen_and_check(&case, "clean", &env, &mut w, durable, &trace, Expect::Clean, &mut tally, opts.clone());

        // A byte above the frontier of the active segment, and one in a spare, each on a copy of the disk.
        let snapshot = sim.disk_snapshot();
        tail_is_zero(&*snapshot, dir()).expect("the disk after a clean open");
        let main = dir().join("main");
        let names = snapshot.list(&main).expect("list main");
        let segs: Vec<&String> = names.iter().filter(|n| n.ends_with(".seg")).collect();
        let header = |name: &str| {
            let mut b = [0u8; 64];
            snapshot.open(&main.join(name), OpenMode::Read).unwrap().read_exact_at(&mut b, 0).unwrap();
            b
        };
        let spare = segs.iter().find(|n| header(n)[32..].iter().all(|&b| b == 0));
        let active = segs.iter().rev().find(|n| header(n)[32..].iter().any(|&b| b != 0));
        let (Some(spare), Some(active)) = (spare, active) else {
            panic!("seed {seed}: want a spare and an active segment on disk after OnOpen, have {names:?}");
        };
        for (name, from_end) in [(active, 1u64), (spare, 1)] {
            let copy = sim.disk_snapshot();
            let file = copy.open(&main.join(name), OpenMode::ReadWrite).unwrap();
            let len = file.len().unwrap();
            file.write_all_at(&[0x5a], len - from_end).unwrap();
            file.sync_data().unwrap();
            let err = tail_is_zero(&*copy.disk_snapshot(), dir()).expect_err("a nonzero byte in the tail");
            assert!(err.contains(&format!("offset {}", len - from_end)), "seed {seed}: {err}");
        }
        stop(journal, &env);
    }
}
