#![cfg(feature = "fault-injection")]
//! What the benchmark's `open-stats` build uses (plan gate 4, unit A): `TestEnv::full_tail_scan` (Q2), with which a
//! clean open runs the full scan of spec step 5d in place of the 1 MiB probe, and `testing::CountingStorage`. Both
//! are for measuring only; these tests show the switch really changes what a clean open reads, and that the counts
//! match the storage's own.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use durable_log::testing::CountingStorage;
use durable_log::{Class, Journal, OpenMode, Options, SimOp, SimStorage, Storage, TestEnv};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const MIB: u64 = 1 << 20;
const DIR: &str = "/j";
/// The segment size, and the size of the first segment: well past E plus the 1 MiB probe.
const SIZE: u64 = 4 * MIB;
/// A segment header.
const HEADER: u64 = 64;

fn opts() -> Options {
    let mut o = Options::default();
    o.segment_size = SIZE;
    o.max_record = (SIZE / 2) as usize;
    o.queue_bytes = (4 * MIB) as usize;
    o
}

fn seg_path(id: u64) -> PathBuf {
    Path::new(DIR).join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + HANG;
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

fn wait_threads(env: &TestEnv) {
    let threads = env.threads.clone();
    bounded(move || threads.wait_all_exited());
}

fn close(rt: &tokio::runtime::Runtime, env: &TestEnv, j: Journal) {
    rt.block_on(async { tokio::time::timeout(HANG, j.close()).await.expect("hung") }).expect("close");
    wait_threads(env);
}

/// A journal closed clean: three records in segment 1 (of the full `SIZE`), and spare segment 2 ready.
fn closed_journal(seed: u64) -> (TestEnv, Arc<SimStorage>, tokio::runtime::Runtime) {
    let (mut env, sim, _clock) = TestEnv::sim(seed);
    env.short_segment = Some(SIZE);
    let rt = rt();
    let j = Journal::open_with(DIR, opts(), &env).expect("create");
    for i in 0..3u8 {
        rt.block_on(j.append(vec![i | 1; 100], Class::Durable)).expect("append");
    }
    wait_for("a spare", || j.info().main_spares_ready >= 1);
    close(&rt, &env, j);
    assert!(sim.exists(&seg_path(2)).unwrap(), "no spare segment 2");
    (env, sim, rt)
}

/// Opens again, and returns the journal with the end of the highest byte the open read in each file, from the trace
/// lines `read_exact_at <path> @<offset>+<len>` (and `read_at`). Threads the open started may read after it returned;
/// none reads segment 1 or the kept spare.
fn reopen_reads(env: &TestEnv, sim: &Arc<SimStorage>, full_tail_scan: bool) -> (Journal, BTreeMap<String, u64>) {
    let marker = format!("/marker-{full_tail_scan}");
    let _ = sim.exists(Path::new(&marker));
    let env = TestEnv { full_tail_scan, ..env.after_crash(sim) };
    let j = Journal::open_with(DIR, opts(), &env).expect("reopen");
    let trace = sim.trace();
    let at = trace.iter().rposition(|l| l.starts_with(&format!("exists {marker}"))).expect("marker in the trace");
    let mut ends = BTreeMap::new();
    for line in &trace[at + 1..] {
        let Some(rest) = line.strip_prefix("read_exact_at ").or_else(|| line.strip_prefix("read_at ")) else {
            continue;
        };
        let (path, range) = rest.split_once(" @").unwrap();
        let (off, len) = range.split_once('+').unwrap();
        let end = off.parse::<u64>().unwrap() + len.split(' ').next().unwrap().parse::<u64>().unwrap();
        let e = ends.entry(path.to_string()).or_insert(0);
        *e = (*e).max(end);
    }
    (j, ends)
}

/// The probe reads at most 1 MiB after E and only the header of the spare after it; with `full_tail_scan` the clean
/// open reads E's segment and the spare to their ends. Both opens stay clean.
#[test]
fn full_tail_scan_reads_the_whole_tail_in_place_of_the_probe() {
    let (env, sim, rt) = closed_journal(1);
    let (s1, s2) = (seg_path(1).display().to_string(), seg_path(2).display().to_string());

    let (j, ends) = reopen_reads(&env, &sim, false);
    assert!(j.info().opened_clean, "the probe open was a crash open");
    assert!(ends.contains_key(&s1), "the probe open read nothing of segment 1: {ends:?}");
    assert!(ends[&s1] < SIZE, "the probe open read segment 1 to its end: {ends:?}");
    assert!(ends.get(&s2).copied().unwrap_or(0) <= HEADER, "the probe open read the spare's body: {ends:?}");
    close(&rt, &env, j);

    let (j, ends) = reopen_reads(&env, &sim, true);
    assert!(j.info().opened_clean, "the full scan open was a crash open");
    assert_eq!(ends.get(&s1).copied(), Some(SIZE), "the full scan did not read segment 1 to its end: {ends:?}");
    assert_eq!(ends.get(&s2).copied(), Some(SIZE), "the full scan did not read the spare to its end: {ends:?}");
    close(&rt, &env, j);
}

/// With `full_tail_scan`, a non-zero byte after E in E's segment makes it a crash open, as the probe would, also
/// one past the probe's 1 MiB.
#[test]
fn full_tail_scan_finds_a_non_zero_byte_past_the_probe() {
    let (env, sim, rt) = closed_journal(2);
    sim.open(&seg_path(1), OpenMode::ReadWrite).unwrap().write_all_at(&[1], SIZE - 8).unwrap();
    let (j, _) = reopen_reads(&env, &sim, true);
    let info = j.info();
    assert!(!info.opened_clean, "a non-zero byte after E was called clean");
    assert_eq!(info.generation.get(), 2);
    close(&rt, &env, j);
}

/// `CountingStorage` counts what the storage under it counts: data syncs and directory syncs, over a create, appends
/// with a barrier, a close and a clean reopen; and the bytes of every write.
#[test]
fn counting_storage_counts_writes_and_syncs() {
    let (env, sim, _clock) = TestEnv::sim(3);
    let (storage, counts) = CountingStorage::wrap(env.storage.clone());
    let env = TestEnv { storage, ..env };
    let rt = rt();
    let (data0, dir0) = (sim.op_count(SimOp::SyncData), sim.op_count(SimOp::SyncDir));
    let j = Journal::open_with(DIR, opts(), &env).expect("create");
    rt.block_on(j.append(vec![1; 100], Class::Durable)).expect("append");
    rt.block_on(j.append_durable(vec![2; 100], Class::Durable)).expect("append_durable");
    wait_for("a spare", || j.info().main_spares_ready >= 1);
    close(&rt, &env, j);
    let j = Journal::open_with(DIR, opts(), &env).expect("reopen");
    close(&rt, &env, j);
    let data = counts.data_syncs.load(Ordering::Relaxed);
    let dir = counts.dir_syncs.load(Ordering::Relaxed);
    assert!(data > 0 && dir > 0, "nothing counted: {counts:?}");
    assert_eq!(data, sim.op_count(SimOp::SyncData) - data0, "data syncs");
    assert_eq!(dir, sim.op_count(SimOp::SyncDir) - dir0, "directory syncs");
    // At least the records, the spare's fill and the segment headers went through it.
    assert!(counts.bytes_written.load(Ordering::Relaxed) >= SIZE, "{counts:?}");
}
