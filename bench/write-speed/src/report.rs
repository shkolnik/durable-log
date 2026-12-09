//! Aggregate run JSON files into Markdown tables: the median of the runs in each cell, with the range in brackets.
//!
//! A results directory may hold three kinds of JSON: `run` (the latency runs; files without `kind` are runs too),
//! `open` (`write-speed open` and the v1 open binary) and `idle`. Each kind gets its own tables.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::Value;

use crate::stats::{Lat, RunResult};

const STORE_ORDER: [&str; 10] = [
    "redb-immediate",
    "redb-none-periodic",
    "fjall",
    "durable-log-bare",
    "durable-log-barrier",
    "durable-log-nosync",
    "durable-log-prewritten",
    "durable-log-fallocate",
    "durable-log-crate",
    "durable-log-v1",
];
const CELL_ORDER: [&str; 3] = ["quiet", "cpu", "cpu-fsync"];
const STATE_ORDER: [&str; 5] = ["new", "clean", "crash-kill", "crash-long-tail", "crash-short-tail"];
/// The no-sync control store; latency ratios are taken against it.
const CONTROL: &str = "durable-log-nosync";
/// The 100 ms target of the first consumer (D7), read two ways: plain appends, and all appends with barriers.
const TARGET_US: f64 = 100_000.0;

/// Picks one latency summary of a run.
type LatOf = fn(&RunResult) -> &Lat;

/// A latency run with the settings that tell its variants apart.
struct Run {
    r: RunResult,
    segment_mib: Option<u64>,
    prefill: Option<String>,
    rate_mib: Option<u64>,
    info: Option<Value>,
}

impl Run {
    /// The settings column: crate settings and the max-mode throttle, `-` when none apply.
    fn settings(&self) -> String {
        let mut parts = Vec::new();
        if let Some(s) = self.segment_mib {
            parts.push(format!("{s} MiB"));
        }
        if let Some(p) = &self.prefill {
            parts.push(p.clone());
        }
        if let Some(r) = self.rate_mib {
            parts.push(format!("{r} MiB/s"));
        }
        if parts.is_empty() { "-".into() } else { parts.join(", ") }
    }
    fn info_f(&self, k: &str) -> f64 {
        self.info.as_ref().and_then(|i| i.get(k)).and_then(Value::as_f64).unwrap_or(0.0)
    }
}

/// Group key of a run: cell (known cells in their order, then others by name), mode, store, then settings in numeric
/// order (an unthrottled run sorts last).
type RunKey = ((usize, String), String, usize, u64, String, u64);

fn run_key(x: &Run) -> RunKey {
    (
        (CELL_ORDER.iter().position(|c| *c == x.r.cell).unwrap_or(99), x.r.cell.clone()),
        x.r.mode.clone(),
        STORE_ORDER.iter().position(|s| *s == x.r.store).unwrap_or(99),
        x.segment_mib.unwrap_or(0),
        x.prefill.clone().unwrap_or_default(),
        x.rate_mib.unwrap_or(u64::MAX),
    )
}

pub fn print(dir: &Path) -> Result<(), String> {
    let (mut runs, mut opens, mut idles) = (Vec::new(), Vec::new(), Vec::new());
    let mut paths: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| format!("read {}: {e}", dir.display()))?
        .map(|e| e.map(|e| e.path()).map_err(|e| e.to_string()))
        .collect::<Result<_, _>>()?;
    paths.sort();
    for p in paths {
        if p.extension().is_none_or(|x| x != "json") {
            continue;
        }
        let text = std::fs::read_to_string(&p).map_err(|e| format!("{}: {e}", p.display()))?;
        let v: Value = serde_json::from_str(&text).map_err(|e| format!("{}: {e}", p.display()))?;
        match v.get("kind").and_then(Value::as_str).unwrap_or("run") {
            "open" => opens.push(v),
            "idle" => idles.push(v),
            _ => {
                let r: RunResult = serde_json::from_value(v.clone()).map_err(|e| format!("{}: {e}", p.display()))?;
                runs.push(Run {
                    r,
                    segment_mib: v.get("segment_mib").and_then(Value::as_u64),
                    prefill: v.get("prefill").and_then(Value::as_str).map(String::from),
                    rate_mib: v.get("rate_mib").and_then(Value::as_u64),
                    info: v.get("info").cloned(),
                });
            }
        }
    }
    if !runs.is_empty() {
        print_runs(&runs);
        print_latency_kinds(&runs);
        print_sync_timing(&runs);
    }
    if !opens.is_empty() {
        print_opens(&opens);
    }
    if !idles.is_empty() {
        print_idles(&idles);
    }
    Ok(())
}

fn group_runs(runs: &[Run]) -> BTreeMap<RunKey, Vec<&Run>> {
    let mut groups: BTreeMap<RunKey, Vec<&Run>> = BTreeMap::new();
    for x in runs {
        groups.entry(run_key(x)).or_default().push(x);
    }
    groups
}

/// The Phase 0 table: one row per store, settings and cell.
fn print_runs(runs: &[Run]) {
    let mut last: Option<((usize, String), String)> = None;
    for ((c, mode, ..), xs) in &group_runs(runs) {
        let rs: Vec<&RunResult> = xs.iter().map(|x| &x.r).collect();
        if last.as_ref() != Some(&(c.clone(), mode.clone())) {
            let cell = &rs[0].cell;
            println!("\n#### {cell}, {mode}\n");
            println!(
                "| store | settings | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 \
                 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append \
                 during a sync | worst append outside syncs | exposure p99 / max |"
            );
            println!("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
            last = Some((c.clone(), mode.clone()));
        }
        let pick = |f: &dyn Fn(&RunResult) -> f64| -> Vec<f64> { rs.iter().map(|r| f(r)).collect() };
        let lat_f = |g: &dyn Fn(&RunResult) -> &Lat, h: &dyn Fn(&Lat) -> u64| -> String {
            ms_range(&pick(&|r| h(g(r)) as f64))
        };
        let has_barrier = rs.iter().any(|r| r.barrier.n > 0);
        let periodic = rs.iter().any(|r| r.exposure.n > 0);
        let has_syncs = rs.iter().any(|r| r.syncs > 0);
        // durable-log-crate: the bench counts its syncs but does not time them; the crate's own timing is in the
        // sync timing table.
        let timed = rs.iter().any(|r| r.sync_duration.n > 0);
        let untimed_syncs = has_syncs && !timed;
        println!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} / {} | {} | {} | {} | {} | {} / {} | {} | {} | {} |",
            rs[0].store,
            xs[0].settings(),
            rs.len(),
            num_range(&pick(&|r| r.appends_per_s)),
            lat_f(&|r| &r.all, &|l| l.p50_us),
            lat_f(&|r| &r.all, &|l| l.p99_us),
            lat_f(&|r| &r.all, &|l| l.p999_us),
            lat_f(&|r| &r.all, &|l| l.max_us),
            lat_f(&|r| &r.large, &|l| l.p99_us),
            lat_f(&|r| &r.large, &|l| l.max_us),
            if has_barrier {
                format!(
                    "{} / {} / {}",
                    lat_f(&|r| &r.barrier, &|l| l.p50_us),
                    lat_f(&|r| &r.barrier, &|l| l.p99_us),
                    lat_f(&|r| &r.barrier, &|l| l.max_us)
                )
            } else {
                "-".into()
            },
            dash(
                has_barrier,
                format!(
                    "{} / {}",
                    lat_f(&|r| &r.non_barrier, &|l| l.p99_us),
                    lat_f(&|r| &r.non_barrier, &|l| l.max_us)
                ),
            ),
            dash(
                rs.iter().any(|r| r.burst.n > 0),
                format!(
                    "{} / {} / {}",
                    lat_f(&|r| &r.burst, &|l| l.p50_us),
                    lat_f(&|r| &r.burst, &|l| l.p99_us),
                    lat_f(&|r| &r.burst, &|l| l.max_us)
                ),
            ),
            num_range(&pick(&|r| r.syncs_per_s)),
            dash(timed, lat_f(&|r| &r.sync_duration, &|l| l.p99_us)),
            dash(timed, lat_f(&|r| &r.sync_duration, &|l| l.max_us)),
            dash(timed, ms_range(&pick(&|r| r.worst_append_overlapping_sync_us as f64))),
            // redb-immediate: every append contains its own commit, so none lies outside a sync.
            dash(
                rs[0].store != "redb-immediate" && !untimed_syncs,
                ms_range(&pick(&|r| r.worst_append_not_overlapping_sync_us as f64))
            ),
            if periodic {
                format!("{} / {}", lat_f(&|r| &r.exposure, &|l| l.p99_us), lat_f(&|r| &r.exposure, &|l| l.max_us))
            } else {
                "-".into()
            },
        );
    }
    println!("\nValues are the median of the runs, with [min-max] across runs. Latencies in ms.");
}

/// Plain, barrier and all appends as three rows per store, each p99 against the no-sync control of the same run
/// (same cell, mode and rep), and both readings of the 100 ms target.
fn print_latency_kinds(runs: &[Run]) {
    let control: BTreeMap<(String, String, u32), u64> = runs
        .iter()
        .filter(|x| x.r.store == CONTROL)
        .map(|x| ((x.r.cell.clone(), x.r.mode.clone(), x.r.rep), x.r.all.p99_us))
        .collect();
    println!("\n### Latency by append kind\n");
    println!(
        "The p99 ratio is to the p99 of `{CONTROL}` in the same cell, mode and rep (median of the reps). \"Plain \
         reading\" is the target on the plain row; \"barrier-inclusive reading\" is the target on the all row."
    );
    let mut last: Option<((usize, String), String)> = None;
    for ((c, mode, ..), xs) in &group_runs(runs) {
        if xs[0].r.store == CONTROL {
            continue;
        }
        if last.as_ref() != Some(&(c.clone(), mode.clone())) {
            println!("\n#### {}, {mode}\n", xs[0].r.cell);
            println!("| store | settings | appends | runs | p50 | p99 | p99.9 | max | p99 / control | p99 vs 100 ms |");
            println!("|---|---|---|---|---|---|---|---|---|---|");
            last = Some((c.clone(), mode.clone()));
        }
        let has_barrier = xs.iter().any(|x| x.r.barrier.n > 0);
        let rows: [(&str, LatOf); 3] =
            [("plain", |r| &r.non_barrier), ("barrier", |r| &r.barrier), ("all", |r| &r.all)];
        for (label, get) in rows {
            if !has_barrier && label != "all" {
                continue;
            }
            let col = |h: fn(&Lat) -> u64| ms_range(&xs.iter().map(|x| h(get(&x.r)) as f64).collect::<Vec<_>>());
            let ratios: Vec<f64> = xs
                .iter()
                .filter_map(|x| {
                    let c = *control.get(&(x.r.cell.clone(), x.r.mode.clone(), x.r.rep))?;
                    (c > 0).then(|| get(&x.r).p99_us as f64 / c as f64)
                })
                .collect();
            let p99 = median(&xs.iter().map(|x| get(&x.r).p99_us as f64).collect::<Vec<_>>());
            println!(
                "| {} | {} | {label} | {} | {} | {} | {} | {} | {} | {} |",
                xs[0].r.store,
                xs[0].settings(),
                xs.len(),
                col(|l| l.p50_us),
                col(|l| l.p99_us),
                col(|l| l.p999_us),
                col(|l| l.max_us),
                if ratios.is_empty() { "-".into() } else { format!("{:.2}", median(&ratios)) },
                if p99 <= TARGET_US { "under" } else { "over" },
            );
        }
    }
    println!(
        "\nLatencies in ms: median of the runs, with [min-max]. \"p99 vs 100 ms\" compares the median p99 with 100 ms."
    );
}

/// The crate's own sync timing from `Journal::info()` over the measured window, and its spare waits.
fn print_sync_timing(runs: &[Run]) {
    let groups: Vec<(RunKey, Vec<&Run>)> =
        group_runs(runs).into_iter().filter(|(_, xs)| xs.iter().any(|x| x.info.is_some())).collect();
    if groups.is_empty() {
        return;
    }
    println!("\n### Sync timing and spare waits (durable-log-crate, from `Journal::info()`)\n");
    println!(
        "Over the measured window. Pass time runs from the capture to the end of the pass's last `fdatasync`. Exposure \
         is per certifying pass: how long its oldest record was visible but not durable. The maxima, and the spare \
         waits since open, include the warm-up."
    );
    println!(
        "\n| cell | mode | settings | runs | MiB/s | passes/s | pass mean / max | exposure mean / max | spare waits | \
         spare wait | spare waits since open | spare wait since open |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|");
    for (_, xs) in groups {
        let xs: Vec<&Run> = xs.into_iter().filter(|x| x.info.is_some()).collect();
        let per = |f: &dyn Fn(&Run) -> f64| -> Vec<f64> { xs.iter().map(|x| f(x)).collect() };
        let ratio = |num: &str, den: &str| {
            per(&|x| {
                let d = x.info_f(den);
                if d > 0.0 { x.info_f(num) / d } else { 0.0 }
            })
        };
        println!(
            "| {} | {} | {} | {} | {} | {} | {} / {} | {} / {} | {} | {} | {} | {} |",
            xs[0].r.cell,
            xs[0].r.mode,
            xs[0].settings(),
            xs.len(),
            num_range(&per(&|x| x.r.mib_per_s)),
            dec_range(&per(&|x| x.info_f("syncs") / x.r.secs)),
            ms_f_range(&ratio("sync_time_total_ms", "syncs")),
            ms_f_range(&per(&|x| x.info_f("sync_time_max_ms"))),
            ms_f_range(&ratio("exposure_total_ms", "certifies")),
            ms_f_range(&per(&|x| x.info_f("exposure_max_ms"))),
            num_range(&per(&|x| x.info_f("spare_waits"))),
            ms_f_range(&per(&|x| x.info_f("spare_wait_ms"))),
            num_range(&per(&|x| x.info_f("spare_waits_since_open"))),
            ms_f_range(&per(&|x| x.info_f("spare_wait_ms_since_open"))),
        );
    }
    println!("\nTimes in ms: median of the runs, with [min-max].");
}

fn f(v: &Value, k: &str) -> Option<f64> {
    v.get(k).and_then(Value::as_f64)
}

fn s(v: &Value, k: &str) -> String {
    v.get(k).and_then(Value::as_str).unwrap_or("-").to_string()
}

/// `write-speed open` results: one row per store, state, segment size, prefill, tail check and cell.
fn print_opens(opens: &[Value]) {
    type Key = (usize, usize, u64, String, String, usize, String);
    let mut groups: BTreeMap<Key, Vec<&Value>> = BTreeMap::new();
    for v in opens {
        let cell = s(v, "cell");
        let key = (
            STATE_ORDER.iter().position(|x| *x == s(v, "state")).unwrap_or(99),
            CELL_ORDER.iter().position(|x| *x == cell).unwrap_or(99),
            v.get("segment_mib").and_then(Value::as_u64).unwrap_or(0),
            s(v, "prefill"),
            s(v, "tail_check"),
            STORE_ORDER.iter().position(|x| *x == s(v, "store")).unwrap_or(99),
            cell,
        );
        groups.entry(key).or_default().push(v);
    }
    println!("\n### Open time\n");
    println!(
        "`write` is the `wchar` change of the process across `open` (every thread). `first spare` runs from the start \
         of `open`. `fill rate` is the segment size over `prepare` (explicit prefill). Disk use is allocated blocks."
    );
    println!(
        "\n| state | cell | segment | prefill | tail check | store | runs | open | write MiB | data syncs | dir syncs \
         | first spare | prepare | fill rate MiB/s | disk after open MiB | disk after rollover MiB |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
    for ((_, _, seg, prefill, tail, _, cell), vs) in &groups {
        let col = |k: &str| -> Vec<f64> { vs.iter().filter_map(|v| f(v, k)).collect() };
        let mib = |k: &str| -> Vec<f64> { col(k).into_iter().map(|b| b / (1u64 << 20) as f64).collect() };
        let rate: Vec<f64> =
            col("prepare_ms").into_iter().filter(|p| *p > 0.0).map(|p| *seg as f64 / (p / 1e3)).collect();
        println!(
            "| {} | {cell} | {seg} MiB | {prefill} | {tail} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            s(vs[0], "state"),
            s(vs[0], "store"),
            vs.len(),
            ms_f_range(&col("open_ms")),
            dec_range(&mib("wchar_bytes")),
            or_dash(num_range(&col("data_syncs"))),
            or_dash(num_range(&col("dir_syncs"))),
            or_dash(ms_f_range(&col("first_spare_ready_ms"))),
            or_dash(ms_f_range(&col("prepare_ms"))),
            or_dash(num_range(&rate)),
            or_dash(dec_range(&mib("disk_bytes_after_open"))),
            or_dash(dec_range(&mib("disk_bytes_after_rollover"))),
        );
    }
    println!("\nTimes in ms: median of the runs, with [min-max]. `-`: not measured for this store, state or build.");
}

/// Idle runs: sync passes and write calls per hour of an idle journal with unreaped records.
fn print_idles(idles: &[Value]) {
    println!("\n### Idle writes\n");
    println!(
        "| cell | clock checkpoint | rep | secs | sync passes | per hour | write calls | per hour | write bytes |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    for v in idles {
        let checkpoint =
            v.get("clock_checkpoint_secs").and_then(Value::as_u64).map_or("default".into(), |c| format!("{c} s"));
        println!(
            "| {} | {checkpoint} | {} | {} | {} | {:.0} | {} | {:.0} | {} |",
            s(v, "cell"),
            v.get("rep").and_then(Value::as_u64).unwrap_or(0),
            f(v, "secs").unwrap_or(0.0),
            f(v, "syncs").unwrap_or(0.0),
            f(v, "syncs_per_hour").unwrap_or(0.0),
            f(v, "syscw").unwrap_or(0.0),
            f(v, "syscw_per_hour").unwrap_or(0.0),
            f(v, "wchar_bytes").unwrap_or(0.0),
        );
    }
}

fn dash(show: bool, s: String) -> String {
    if show { s } else { "-".into() }
}

fn or_dash(s: String) -> String {
    if s.is_empty() { "-".into() } else { s }
}

fn median(v: &[f64]) -> f64 {
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = s.len();
    if n == 0 {
        0.0
    } else if n % 2 == 1 {
        s[n / 2]
    } else {
        (s[n / 2 - 1] + s[n / 2]) / 2.0
    }
}

fn fmt_ms(us: f64) -> String {
    let ms = us / 1000.0;
    if ms >= 100.0 {
        format!("{ms:.0}")
    } else if ms >= 10.0 {
        format!("{ms:.1}")
    } else if ms >= 1.0 {
        format!("{ms:.2}")
    } else {
        format!("{ms:.3}")
    }
}

/// `v` in microseconds, shown in ms.
fn ms_range(v: &[f64]) -> String {
    range(v, fmt_ms)
}

/// `v` already in ms.
fn ms_f_range(v: &[f64]) -> String {
    range(v, |x| fmt_ms(x * 1000.0))
}

fn num_range(v: &[f64]) -> String {
    range(v, |x| format!("{x:.0}"))
}

fn dec_range(v: &[f64]) -> String {
    range(v, |x| if x >= 10.0 { format!("{x:.1}") } else { format!("{x:.2}") })
}

/// The median of `v` with `[min-max]` when there is more than one value; empty for none.
fn range(v: &[f64], fmt: impl Fn(f64) -> String) -> String {
    if v.len() <= 1 {
        return v.first().map(|x| fmt(*x)).unwrap_or_default();
    }
    let lo = v.iter().cloned().fold(f64::INFINITY, f64::min);
    let hi = v.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    format!("{} [{}-{}]", fmt(median(v)), fmt(lo), fmt(hi))
}
