//! Phase 0 write-speed benchmark. See `bench/README.md`.
//!
//! `write-speed run --store S --mode bursty|max --cell LABEL --rep N --dir DIR --out FILE [--secs 30]`
//! `write-speed report RESULTS_DIR` prints Markdown tables to stdout.

mod clock;
mod report;
mod stats;
mod stores;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rand::rngs::SmallRng;
use rand::{Rng, RngCore, SeedableRng};

use clock::now_ns;
use stores::{Kind, Store};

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
const SYNC_INTERVAL: Duration = Duration::from_millis(100);
const WARMUP: Duration = Duration::from_secs(2);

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

struct Args {
    store: Kind,
    bursty: bool,
    cell: String,
    rep: u32,
    dir: PathBuf,
    out: PathBuf,
    secs: u64,
}

fn usage() -> ! {
    eprintln!(
        "usage: write-speed run --store S --mode bursty|max --cell LABEL --rep N --dir DIR --out FILE [--secs N]\n       write-speed report RESULTS_DIR"
    );
    std::process::exit(2)
}

fn parse_run(mut it: impl Iterator<Item = String>) -> Args {
    let (mut store, mut mode, mut cell, mut rep, mut dir, mut out, mut secs) = (None, None, None, 1, None, None, 30);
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
            _ => usage(),
        }
    }
    let bursty = match mode.as_deref() {
        Some("bursty") => true,
        Some("max") => false,
        _ => usage(),
    };
    Args {
        store: store.unwrap_or_else(|| usage()),
        bursty,
        cell: cell.unwrap_or_else(|| usage()),
        rep,
        dir: dir.unwrap_or_else(|| usage()),
        out: out.unwrap_or_else(|| usage()),
        secs,
    }
}

fn main() {
    let mut it = std::env::args().skip(1);
    match it.next().as_deref() {
        Some("run") => {
            let a = parse_run(it);
            if let Err(e) = run(a) {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
        Some("report") => {
            let dir = PathBuf::from(it.next().unwrap_or_else(|| usage()));
            if let Err(e) = report::print(&dir) {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
        _ => usage(),
    }
}

/// Incompressible payload bytes; each record is a slice of this buffer.
fn payload_pool() -> &'static [u8] {
    let mut v = vec![0u8; 4 << 20];
    SmallRng::seed_from_u64(0x5eed).fill_bytes(&mut v);
    Box::leak(v.into_boxed_slice())
}

fn run(a: Args) -> Result<(), String> {
    clock::init();
    if a.dir.exists() {
        return Err(format!("{} already exists; use a fresh directory", a.dir.display()));
    }
    let pool = payload_pool();
    let store = Arc::new(Store::open(a.store, &a.dir, SYNC_INTERVAL)?);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
    let counter = Arc::new(AtomicU64::new(0));
    // The window starts after the store is open, so slow setup (such as preallocation) never eats the warm-up.
    let warm_ns = now_ns() + WARMUP.as_nanos() as u64;
    let end_ns = warm_ns + Duration::from_secs(a.secs).as_nanos() as u64;
    let callers = if a.bursty { BURST_CALLERS } else { 1 };
    let barrier_store = a.store.has_barrier();

    let (samples, bursts, sync_counts) = rt.block_on(async {
        // For a store that only counts its syncs: read the count at the start and the end of the measured window.
        let counter_task = store.sync_count().map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_nanos(warm_ns.saturating_sub(now_ns()))).await;
                let first = store.sync_count().unwrap_or(0);
                tokio::time::sleep(Duration::from_nanos(end_ns.saturating_sub(now_ns()))).await;
                (first, store.sync_count().unwrap_or(0))
            })
        });
        let mut tasks = Vec::new();
        for id in 0..callers {
            let (store, counter) = (store.clone(), counter.clone());
            let bursty = a.bursty;
            tasks.push(tokio::spawn(async move {
                let mut rng = SmallRng::seed_from_u64(id as u64 + 1);
                let mut out = Vec::with_capacity(1 << 16);
                let mut bursts = Vec::new();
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
                    }
                    if bursty {
                        // A whole burst stands for one user action: about 12 records written one after another.
                        bursts.push((burst_start, now_ns()));
                    }
                    if bursty {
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
        let sync_counts = match counter_task {
            Some(t) => Some(t.await.map_err(|e| e.to_string())?),
            None => None,
        };
        Ok::<_, String>((all, bursts, sync_counts))
    })?;
    drop(rt);
    let store = Arc::try_unwrap(store).map_err(|_| "store still shared".to_string())?;
    let syncs = store.close()?;
    let disk_bytes = dir_bytes(&a.dir);
    let mut result = stats::summarize(
        &a.cell,
        a.store.name(),
        if a.bursty { "bursty" } else { "max" },
        a.rep,
        warm_ns,
        end_ns,
        samples,
        bursts,
        syncs,
        disk_bytes,
    );
    if let Some((first, last)) = sync_counts {
        // Counted, not timed: sync_duration, exposure and the overlap fields stay empty (n = 0 / 0) for this store.
        result.syncs = last - first;
        result.syncs_per_s = result.syncs as f64 / result.secs;
        result.worst_append_overlapping_sync_us = 0;
        result.worst_append_not_overlapping_sync_us = 0;
    }
    let json = serde_json::to_string_pretty(&result).map_err(|e| e.to_string())?;
    std::fs::write(&a.out, json + "\n").map_err(|e| format!("write {}: {e}", a.out.display()))?;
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

fn dir_bytes(p: &std::path::Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let Ok(m) = e.metadata() else { continue };
            total += if m.is_dir() { dir_bytes(&e.path()) } else { m.len() };
        }
    }
    total
}
