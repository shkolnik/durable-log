//! Per-run summary written as JSON.

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

use crate::stores::SyncEvent;
use crate::{Class, Sample};

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Lat {
    pub n: u64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
    pub max_us: u64,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct RunResult {
    pub cell: String,
    pub store: String,
    pub mode: String,
    pub rep: u32,
    pub secs: f64,
    pub appends: u64,
    pub appends_per_s: f64,
    pub mib_per_s: f64,
    /// Every measured append, including barrier appends.
    pub all: Lat,
    /// Every append except barrier appends (the same as `all` for stores without barriers).
    pub non_barrier: Lat,
    pub small: Lat,
    pub large: Lat,
    pub barrier: Lat,
    /// bursty mode: time for one caller to write a whole burst of 12 records (one user action).
    pub burst: Lat,
    /// Syncs started inside the measured window (for redb-immediate: Immediate commits; for durable-log-crate: the
    /// change in the crate's sync-pass count, with no timing, so `sync_duration` and the overlap fields stay empty).
    pub syncs: u64,
    pub syncs_per_s: f64,
    pub sync_duration: Lat,
    /// Worst latency of a non-barrier append whose time span overlapped a sync, and of one that did not.
    pub worst_append_overlapping_sync_us: u64,
    pub worst_append_not_overlapping_sync_us: u64,
    /// For periodic-sync stores: how long the oldest record covered by each sync had been visible but not durable
    /// when that sync finished (the observed power-loss exposure). An upper bound: a record written after the
    /// prefix was captured but before the sync call is counted toward the next sync.
    pub exposure: Lat,
    pub disk_bytes: u64,
}

fn hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 600_000_000, 3).expect("histogram bounds")
}

fn lat(values_ns: impl Iterator<Item = u64>) -> Lat {
    let mut h = hist();
    let mut max = 0;
    for v in values_ns {
        let us = (v / 1000).max(1);
        max = max.max(us);
        h.saturating_record(us);
    }
    if h.is_empty() {
        return Lat::default();
    }
    // Histogram buckets can round a quantile above the exact maximum; clamp.
    Lat {
        n: h.len(),
        p50_us: h.value_at_quantile(0.50).min(max),
        p99_us: h.value_at_quantile(0.99).min(max),
        p999_us: h.value_at_quantile(0.999).min(max),
        max_us: max,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn summarize(
    cell: &str,
    store: &str,
    mode: &str,
    rep: u32,
    warm_ns: u64,
    end_ns: u64,
    samples: Vec<Sample>,
    bursts: Vec<(u64, u64)>,
    mut syncs: Vec<SyncEvent>,
    disk_bytes: u64,
) -> RunResult {
    let secs = (end_ns - warm_ns) as f64 / 1e9;
    let s: Vec<Sample> = samples.into_iter().filter(|x| x.start_ns >= warm_ns && x.start_ns < end_ns).collect();
    let d = |x: &Sample| x.end_ns - x.start_ns;
    let bytes: u64 = s
        .iter()
        .map(|x| match x.class {
            Class::Large => crate::LARGE as u64,
            // Small appends alternate between two sizes; average them.
            _ => ((crate::SMALL_A + crate::SMALL_B) / 2) as u64,
        })
        .sum();

    syncs.sort_by_key(|e| e.start_ns);
    let in_window: Vec<SyncEvent> =
        syncs.iter().copied().filter(|e| e.start_ns >= warm_ns && e.start_ns < end_ns).collect();

    // Overlap test: an append [a, b] overlaps a sync [s, e] when a < e and b > s.
    let mut worst_over = 0u64;
    let mut worst_clear = 0u64;
    for x in s.iter().filter(|x| x.class != Class::Barrier) {
        // Syncs are sorted by start; only those starting before the append ends can overlap.
        let hi = syncs.partition_point(|e| e.start_ns < x.end_ns);
        let overlaps = syncs[..hi].iter().rev().take(64).any(|e| e.end_ns > x.start_ns);
        let us = d(x) / 1000;
        if overlaps {
            worst_over = worst_over.max(us);
        } else {
            worst_clear = worst_clear.max(us);
        }
    }

    RunResult {
        cell: cell.into(),
        store: store.into(),
        mode: mode.into(),
        rep,
        secs,
        appends: s.len() as u64,
        appends_per_s: s.len() as f64 / secs,
        mib_per_s: bytes as f64 / secs / (1024.0 * 1024.0),
        all: lat(s.iter().map(d)),
        non_barrier: lat(s.iter().filter(|x| x.class != Class::Barrier).map(d)),
        small: lat(s.iter().filter(|x| x.class == Class::Small).map(d)),
        large: lat(s.iter().filter(|x| x.class == Class::Large).map(d)),
        barrier: lat(s.iter().filter(|x| x.class == Class::Barrier).map(d)),
        burst: lat(bursts.iter().filter(|b| b.0 >= warm_ns && b.0 < end_ns).map(|b| b.1 - b.0)),
        syncs: in_window.len() as u64,
        syncs_per_s: in_window.len() as f64 / secs,
        sync_duration: lat(in_window.iter().map(|e| e.end_ns - e.start_ns)),
        worst_append_overlapping_sync_us: worst_over,
        worst_append_not_overlapping_sync_us: worst_clear,
        exposure: lat(in_window.iter().filter(|e| e.exposure_ns > 0).map(|e| e.exposure_ns)),
        disk_bytes,
    }
}
