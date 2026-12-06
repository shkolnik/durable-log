//! Aggregate run JSON files into Markdown tables: the median of the runs in each cell, with the range in brackets.

use std::collections::BTreeMap;
use std::path::Path;

use crate::stats::{Lat, RunResult};

const STORE_ORDER: [&str; 9] = [
    "redb-immediate",
    "redb-none-periodic",
    "fjall",
    "durable-log-bare",
    "durable-log-barrier",
    "durable-log-nosync",
    "durable-log-prewritten",
    "durable-log-fallocate",
    "durable-log-crate",
];
const CELL_ORDER: [&str; 3] = ["quiet", "cpu", "cpu-fsync"];

pub fn print(dir: &Path) -> Result<(), String> {
    let mut runs: Vec<RunResult> = Vec::new();
    for e in std::fs::read_dir(dir).map_err(|e| format!("read {}: {e}", dir.display()))? {
        let p = e.map_err(|e| e.to_string())?.path();
        if p.extension().is_some_and(|x| x == "json") {
            let text = std::fs::read_to_string(&p).map_err(|e| format!("{}: {e}", p.display()))?;
            runs.push(serde_json::from_str(&text).map_err(|e| format!("{}: {e}", p.display()))?);
        }
    }
    let mut groups: BTreeMap<(usize, String, usize), Vec<RunResult>> = BTreeMap::new();
    for r in runs {
        let c = CELL_ORDER.iter().position(|x| *x == r.cell).unwrap_or(99);
        let s = STORE_ORDER.iter().position(|x| *x == r.store).unwrap_or(99);
        groups.entry((c, r.mode.clone(), s)).or_default().push(r);
    }
    let mut last: Option<(usize, String)> = None;
    for ((c, mode, _), rs) in &groups {
        if last.as_ref() != Some(&(*c, mode.clone())) {
            let cell = &rs[0].cell;
            println!("\n#### {cell}, {mode}\n");
            println!(
                "| store | runs | appends/s | p50 | p99 | p99.9 | max | 200 KiB p99 / max | barrier p50 / p99 / max | non-barrier p99 / max | burst of 12 p50 / p99 / max | syncs/s | sync p99 / max | worst append during a sync | worst append outside syncs | exposure p99 / max |"
            );
            println!("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
            last = Some((*c, mode.clone()));
        }
        let pick = |f: &dyn Fn(&RunResult) -> f64| -> Vec<f64> { rs.iter().map(f).collect() };
        let lat_f = |g: &dyn Fn(&RunResult) -> &Lat, h: &dyn Fn(&Lat) -> u64| -> String {
            ms_range(&pick(&|r| h(g(r)) as f64))
        };
        let has_barrier = rs.iter().any(|r| r.barrier.n > 0);
        let periodic = rs.iter().any(|r| r.exposure.n > 0);
        let has_syncs = rs.iter().any(|r| r.syncs > 0);
        // durable-log-crate counts its syncs but does not time them: no durations and no overlap split.
        let timed = rs.iter().any(|r| r.sync_duration.n > 0);
        let untimed_syncs = has_syncs && !timed;
        println!(
            "| {} | {} | {} | {} | {} | {} | {} | {} / {} | {} | {} | {} | {} | {} / {} | {} | {} | {} |",
            rs[0].store,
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
    Ok(())
}

fn dash(show: bool, s: String) -> String {
    if show { s } else { "-".into() }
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

fn ms_range(v: &[f64]) -> String {
    if v.len() <= 1 {
        return v.first().map(|x| fmt_ms(*x)).unwrap_or_default();
    }
    let lo = v.iter().cloned().fold(f64::INFINITY, f64::min);
    let hi = v.iter().cloned().fold(0.0, f64::max);
    format!("{} [{}-{}]", fmt_ms(median(v)), fmt_ms(lo), fmt_ms(hi))
}

fn num_range(v: &[f64]) -> String {
    if v.len() <= 1 {
        return v.first().map(|x| format!("{x:.0}")).unwrap_or_default();
    }
    let lo = v.iter().cloned().fold(f64::INFINITY, f64::min);
    let hi = v.iter().cloned().fold(0.0, f64::max);
    format!("{:.0} [{lo:.0}-{hi:.0}]", median(v))
}
