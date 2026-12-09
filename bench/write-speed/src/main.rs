//! Write-speed benchmark. See `bench/README.md`.
//!
//! `write-speed run --store S --mode bursty|max|idle --cell LABEL --rep N --dir DIR --out FILE [--secs 30]
//!  [--segment-mib N] [--prefill background|on-open|explicit|explicit-prepared] [--rate-mib N]
//!  [--clock-checkpoint-secs N]`
//! `write-speed open ...` times one `Journal::open` (see `open.rs`).
//! `write-speed report RESULTS_DIR` prints Markdown tables to stdout.

mod clock;
mod open;
mod report;
mod stats;
mod stores;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rand::rngs::SmallRng;
use rand::{Rng, RngCore, SeedableRng};
use serde_json::json;

use clock::now_ns;
use stores::{CrateConfig, Kind, PrefillMode, Store};

pub const SMALL_A: usize = 86;
pub const SMALL_B: usize = 169;
pub const LARGE: usize = 200 * 1024;
/// Every 100th append is large.
const LARGE_EVERY: u64 = 100;
/// For durable-log-barrier: every 50th append waits for durability, offset so it never coincides with a large one.
const BARRIER_EVERY: u64 = 50;
const BARRIER_PHASE: u64 = 24;
const BURST: usize = 12;
const BURST_GAP: Duration = Duration::from_millis(50);
const BURST_CALLERS: usize = 4;
pub const SYNC_INTERVAL: Duration = Duration::from_millis(100);
const WARMUP: Duration = Duration::from_secs(2);
/// Idle mode: reapable records appended before the idle window, and their time to live (none expires in a run).
const IDLE_RECORDS: usize = 100;
const IDLE_TTL: Duration = Duration::from_secs(24 * 3600);
const MIB: u64 = 1 << 20;

#[derive(Clone, Copy)]
pub struct Sample {
    pub start_ns: u64,
    pub end_ns: u64,
    pub class: Class,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Small,
    Large,
    Barrier,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Bursty,
    Max,
    Idle,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Bursty => "bursty",
            Mode::Max => "max",
            Mode::Idle => "idle",
        }
    }
}

struct Args {
    store: Kind,
    mode: Mode,
    cell: String,
    rep: u32,
    dir: PathBuf,
    out: PathBuf,
    secs: u64,
    cfg: CrateConfig,
    /// `max` mode only: appended bytes per second are held at or below this many MiB.
    rate_mib: Option<u64>,
}

pub fn usage() -> ! {
    eprintln!(
        "usage: write-speed run --store S --mode bursty|max|idle --cell LABEL --rep N --dir DIR --out FILE [--secs N]
         [--segment-mib N] [--prefill background|on-open|explicit|explicit-prepared] [--rate-mib N]
         [--clock-checkpoint-secs N]
       write-speed open --state new|clean|crash-kill|crash-long-tail|crash-short-tail [--segment-mib N]
         [--prefill background|on-open|explicit] [--tail-check probe|scan] --cell LABEL --rep N --dir DIR --out FILE
       write-speed open --has-open-stats
       write-speed report RESULTS_DIR"
    );
    std::process::exit(2)
}

fn fail(msg: String) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2)
}

fn parse_run(mut it: impl Iterator<Item = String>) -> Args {
    let (mut store, mut mode, mut cell, mut rep, mut dir, mut out, mut secs) = (None, None, None, 1, None, None, 30);
    let (mut segment_mib, mut prefill, mut rate_mib, mut checkpoint) = (None, None, None, None);
    while let Some(k) = it.next() {
        let v = it.next().unwrap_or_else(|| usage());
        match k.as_str() {
            "--store" => store = Some(Kind::parse(&v).unwrap_or_else(|| usage())),
            "--mode" => mode = Some(v),
            "--cell" => cell = Some(v),
            "--rep" => rep = v.parse().unwrap_or_else(|_| usage()),
            "--dir" => dir = Some(PathBuf::from(v)),
            "--out" => out = Some(PathBuf::from(v)),
            "--secs" => secs = v.parse().unwrap_or_else(|_| usage()),
            "--segment-mib" => segment_mib = Some(v.parse::<u64>().unwrap_or_else(|_| usage())),
            "--prefill" => prefill = Some(PrefillMode::parse(&v).unwrap_or_else(|| usage())),
            "--rate-mib" => rate_mib = Some(v.parse::<u64>().unwrap_or_else(|_| usage())),
            "--clock-checkpoint-secs" => checkpoint = Some(v.parse::<u64>().unwrap_or_else(|_| usage())),
            _ => usage(),
        }
    }
    let mode = match mode.as_deref() {
        Some("bursty") => Mode::Bursty,
        Some("max") => Mode::Max,
        Some("idle") => Mode::Idle,
        _ => usage(),
    };
    let store = store.unwrap_or_else(|| usage());
    // The crate settings would be silently ignored by other stores; refuse them so no result is mislabeled.
    if store != Kind::Crate && (segment_mib.is_some() || prefill.is_some() || checkpoint.is_some()) {
        fail("--segment-mib, --prefill and --clock-checkpoint-secs apply to durable-log-crate only".into());
    }
    if mode == Mode::Idle && store != Kind::Crate {
        fail("mode idle applies to durable-log-crate only".into());
    }
    if checkpoint.is_some() && mode != Mode::Idle {
        fail("--clock-checkpoint-secs applies to mode idle only".into());
    }
    if rate_mib.is_some() && mode != Mode::Max {
        fail("--rate-mib applies to mode max only".into());
    }
    if rate_mib == Some(0) || segment_mib == Some(0) {
        fail("--rate-mib and --segment-mib must be at least 1".into());
    }
    let mut cfg = CrateConfig::default();
    if let Some(s) = segment_mib {
        cfg.segment_mib = s;
    }
    if let Some(p) = prefill {
        cfg.prefill = p;
    }
    if mode == Mode::Idle {
        cfg.reap_ttl = Some(IDLE_TTL);
        cfg.clock_checkpoint = checkpoint.map(Duration::from_secs);
    }
    Args {
        store,
        mode,
        cell: cell.unwrap_or_else(|| usage()),
        rep,
        dir: dir.unwrap_or_else(|| usage()),
        out: out.unwrap_or_else(|| usage()),
        secs,
        cfg,
        rate_mib,
    }
}

fn main() {
    let mut it = std::env::args().skip(1);
    let r = match it.next().as_deref() {
        Some("run") => {
            let a = parse_run(it);
            if a.mode == Mode::Idle { run_idle(a) } else { run(a) }
        }
        Some("open") => open::main(it),
        Some(open::CHILD_COMMAND) => open::child_main(it),
        Some("report") => {
            let dir = PathBuf::from(it.next().unwrap_or_else(|| usage()));
            report::print(&dir)
        }
        _ => usage(),
    };
    if let Err(e) = r {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

/// Incompressible payload bytes; each record is a slice of this buffer.
pub fn payload_pool() -> &'static [u8] {
    let mut v = vec![0u8; 4 << 20];
    SmallRng::seed_from_u64(0x5eed).fill_bytes(&mut v);
    Box::leak(v.into_boxed_slice())
}

/// The `wchar` and `syscw` counters of this process from `/proc/self/io`: bytes passed to write calls (including
/// those the page cache absorbed) and the number of write calls, for every thread.
pub fn proc_io() -> Result<(u64, u64), String> {
    let text = std::fs::read_to_string("/proc/self/io").map_err(|e| format!("read /proc/self/io: {e}"))?;
    let field = |name: &str| -> Result<u64, String> {
        text.lines()
            .find_map(|l| l.strip_prefix(name).and_then(|v| v.trim().parse().ok()))
            .ok_or_else(|| format!("/proc/self/io has no {name}"))
    };
    Ok((field("wchar:")?, field("syscw:")?))
}

pub fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// The `info` object of a run: the change in `Journal::info()` across the measured window. The two maxima and the
/// two `_since_open` fields are not deltas: they are the values at the end, since open (warm-up included), so the
/// wait after an open into a short segment shows in them.
fn info_json(before: &durable_log::Info, after: &durable_log::Info) -> serde_json::Value {
    json!({
        "syncs": after.syncs - before.syncs,
        "sync_time_total_ms": ms(after.sync_time_total - before.sync_time_total),
        "sync_time_max_ms": ms(after.sync_time_max),
        "certifies": after.certifies - before.certifies,
        "exposure_total_ms": ms(after.exposure_total - before.exposure_total),
        "exposure_max_ms": ms(after.exposure_max),
        "spare_waits": after.spare_waits - before.spare_waits,
        "spare_wait_ms": ms(after.spare_wait_time - before.spare_wait_time),
        "spare_waits_since_open": after.spare_waits,
        "spare_wait_ms_since_open": ms(after.spare_wait_time),
    })
}

/// Writes `value` as pretty JSON to `out`.
pub fn write_json(out: &std::path::Path, value: &serde_json::Value) -> Result<(), String> {
    let text = serde_json::to_string_pretty(value).map_err(|e| e.to_string())?;
    std::fs::write(out, text + "\n").map_err(|e| format!("write {}: {e}", out.display()))
}

fn run(a: Args) -> Result<(), String> {
    clock::init();
    if a.dir.exists() {
        return Err(format!("{} already exists; use a fresh directory", a.dir.display()));
    }
    let pool = payload_pool();
    let store = Arc::new(Store::open(a.store, &a.dir, SYNC_INTERVAL, &a.cfg)?);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
    let counter = Arc::new(AtomicU64::new(0));
    // The window starts after the store is open, so slow setup (such as preallocation) never eats the warm-up.
    let warm_ns = now_ns() + WARMUP.as_nanos() as u64;
    let end_ns = warm_ns + Duration::from_secs(a.secs).as_nanos() as u64;
    let bursty = a.mode == Mode::Bursty;
    let callers = if bursty { BURST_CALLERS } else { 1 };
    let barrier_store = a.store.has_barrier();
    // Bytes per second for the max-mode throttle.
    let rate = a.rate_mib.map(|r| r * MIB);

    let (samples, bursts, infos) = rt.block_on(async {
        // For the crate store: read Journal::info() at the start and the end of the measured window.
        let info_task = store.info().map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_nanos(warm_ns.saturating_sub(now_ns()))).await;
                let first = store.info();
                tokio::time::sleep(Duration::from_nanos(end_ns.saturating_sub(now_ns()))).await;
                (first, store.info())
            })
        });
        let mut tasks = Vec::new();
        for id in 0..callers {
            let (store, counter) = (store.clone(), counter.clone());
            tasks.push(tokio::spawn(async move {
                let mut rng = SmallRng::seed_from_u64(id as u64 + 1);
                let mut out = Vec::with_capacity(1 << 16);
                let mut bursts = Vec::new();
                let (paced_from, mut paced_bytes) = (now_ns(), 0u64);
                'outer: loop {
                    let n_burst = if bursty { BURST } else { 1024 };
                    let burst_start = now_ns();
                    for _ in 0..n_burst {
                        if now_ns() >= end_ns {
                            break 'outer;
                        }
                        let n = counter.fetch_add(1, Ordering::Relaxed);
                        let (len, mut class) = if n % LARGE_EVERY == LARGE_EVERY - 1 {
                            (LARGE, Class::Large)
                        } else if rng.random_bool(0.5) {
                            (SMALL_A, Class::Small)
                        } else {
                            (SMALL_B, Class::Small)
                        };
                        let barrier = barrier_store && n % BARRIER_EVERY == BARRIER_PHASE;
                        if barrier {
                            class = Class::Barrier;
                        }
                        let off = rng.random_range(0..pool.len() - len);
                        let start = now_ns();
                        store.append(&pool[off..off + len], barrier).await?;
                        out.push(Sample { start_ns: start, end_ns: now_ns(), class });
                        if let Some(rate) = rate {
                            // Throttle: wait until the bytes appended so far are due at `rate`. Sleeps shorter than
                            // 1 ms are skipped; the next append catches up.
                            paced_bytes += len as u64;
                            let due = paced_from + (paced_bytes as u128 * 1_000_000_000 / rate as u128) as u64;
                            let now = now_ns();
                            if due > now + 1_000_000 {
                                tokio::time::sleep(Duration::from_nanos(due - now)).await;
                            }
                        }
                    }
                    if bursty {
                        // A whole burst stands for one user action: about 12 records written one after another.
                        bursts.push((burst_start, now_ns()));
                        tokio::time::sleep(BURST_GAP).await;
                    }
                }
                Ok::<_, String>((out, bursts))
            }));
        }
        let (mut all, mut bursts) = (Vec::new(), Vec::new());
        for t in tasks {
            let (s, b) = t.await.map_err(|e| e.to_string())??;
            all.extend(s);
            bursts.extend(b);
        }
        let infos = match info_task {
            Some(t) => Some(t.await.map_err(|e| e.to_string())?),
            None => None,
        };
        Ok::<_, String>((all, bursts, infos))
    })?;
    drop(rt);
    let store = Arc::try_unwrap(store).map_err(|_| "store still shared".to_string())?;
    let syncs = store.close()?;
    let disk_bytes = dir_bytes(&a.dir);
    let mut result = stats::summarize(
        &a.cell,
        a.store.name(),
        a.mode.name(),
        a.rep,
        warm_ns,
        end_ns,
        samples,
        bursts,
        syncs,
        disk_bytes,
    );
    let mut info = None;
    if let Some((Some(first), Some(last))) = infos {
        // The bench does not time this store's syncs: sync_duration, exposure and the overlap fields stay empty
        // (n = 0 / 0). The crate's own timing is in the `info` object.
        result.syncs = last.syncs - first.syncs;
        result.syncs_per_s = result.syncs as f64 / result.secs;
        result.worst_append_overlapping_sync_us = 0;
        result.worst_append_not_overlapping_sync_us = 0;
        info = Some(info_json(&first, &last));
    }
    let mut value = serde_json::to_value(&result).map_err(|e| e.to_string())?;
    let obj = value.as_object_mut().ok_or("run result is not an object")?;
    obj.insert("kind".into(), json!("run"));
    if a.store == Kind::Crate {
        obj.insert("segment_mib".into(), json!(a.cfg.segment_mib));
        obj.insert("prefill".into(), json!(a.cfg.prefill.name()));
    }
    obj.insert("rate_mib".into(), json!(a.rate_mib));
    if let Some(info) = info {
        obj.insert("info".into(), info);
    }
    write_json(&a.out, &value)?;
    std::fs::remove_dir_all(&a.dir).map_err(|e| format!("remove {}: {e}", a.dir.display()))?;
    eprintln!(
        "{} {} {} rep{}: {} appends, p50 {} us, p99 {} us, max {} us, {} syncs",
        result.cell,
        result.store,
        result.mode,
        result.rep,
        result.appends,
        result.all.p50_us,
        result.all.p99_us,
        result.all.max_us,
        result.syncs
    );
    Ok(())
}

/// Idle mode (crate store): append `IDLE_RECORDS` reapable records, wait until they are durable and the spares are
/// ready, then append nothing for `secs` and count the sync passes and write calls of the idle window.
fn run_idle(a: Args) -> Result<(), String> {
    if a.dir.exists() {
        return Err(format!("{} already exists; use a fresh directory", a.dir.display()));
    }
    let store = Store::open(a.store, &a.dir, SYNC_INTERVAL, &a.cfg)?;
    let journal = store.journal().ok_or("idle mode needs durable-log-crate")?.clone();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    let pool = payload_pool();
    rt.block_on(async {
        let mut last = None;
        for i in 0..IDLE_RECORDS {
            let rec = pool[i * SMALL_B..(i + 1) * SMALL_B].to_vec();
            last = Some(journal.append(rec, durable_log::Class::Reapable).await.map_err(|e| format!("append: {e}"))?);
        }
        if let Some(p) = last {
            journal.wait_durable(p).await.map_err(|e| format!("wait_durable: {e}"))?;
        }
        Ok::<_, String>(())
    })?;
    // The spare fills write and sync too; the window starts after they are done. A hang guard, not a measurement.
    let mut waited = 0;
    loop {
        let i = journal.info();
        if i.main_spares_ready >= 1 && i.reap_spare_ready {
            break;
        }
        waited += 1;
        if waited > 120_000 {
            return Err("spares not ready after 120 s".into());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let (before, io_before) = (journal.info(), proc_io()?);
    std::thread::sleep(Duration::from_secs(a.secs));
    let (after, io_after) = (journal.info(), proc_io()?);
    drop(journal);
    store.close()?;
    let per_hour = |n: u64| n as f64 * 3600.0 / a.secs as f64;
    let syncs = after.syncs - before.syncs;
    let syscw = io_after.1 - io_before.1;
    let value = json!({
        "kind": "idle",
        "cell": a.cell,
        "store": a.store.name(),
        "mode": "idle",
        "rep": a.rep,
        "secs": a.secs,
        "segment_mib": a.cfg.segment_mib,
        "prefill": a.cfg.prefill.name(),
        // null: the crate default, reap_interval (30 s).
        "clock_checkpoint_secs": a.cfg.clock_checkpoint.map(|d| d.as_secs()),
        "records": IDLE_RECORDS,
        "syncs": syncs,
        "certifies": after.certifies - before.certifies,
        "syscw": syscw,
        "wchar_bytes": io_after.0 - io_before.0,
        "syncs_per_hour": per_hour(syncs),
        "syscw_per_hour": per_hour(syscw),
    });
    write_json(&a.out, &value)?;
    std::fs::remove_dir_all(&a.dir).map_err(|e| format!("remove {}: {e}", a.dir.display()))?;
    eprintln!("{} idle rep{}: {} s, {} syncs, {} write calls", a.cell, a.rep, a.secs, syncs, syscw);
    Ok(())
}

pub fn dir_bytes(p: &std::path::Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let Ok(m) = e.metadata() else { continue };
            total += if m.is_dir() { dir_bytes(&e.path()) } else { m.len() };
        }
    }
    total
}
