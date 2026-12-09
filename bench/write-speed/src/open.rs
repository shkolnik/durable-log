//! `write-speed open`: builds a journal state, then times one `Journal::open` (spec 21, items 1, 2, 5 and 9).
//!
//! `write-speed open --state new|clean|crash-kill|crash-long-tail|crash-short-tail [--segment-mib 32]
//!  [--prefill background|on-open|explicit] [--tail-check probe|scan] --cell LABEL --rep N --dir DIR --out FILE`
//! `write-speed open --has-open-stats` prints whether this binary was built with the `open-stats` feature and exits
//! 0 if it was, 1 if not. `--drop-caches` (root only; `qualify/guest-speed.sh` uses it in the guest) runs `sync` and
//! drops the page cache after the state is built and before the timed open, so the open reads from the disk.
//!
//! States: `new` opens a directory that does not exist. `clean` appends 2,000 records, closes, then opens. The crash
//! states re-execute this binary as a child (`CHILD_COMMAND`) that appends without barriers and is killed with
//! SIGKILL through its `Child` handle, so only its exact PID is signaled: `crash-kill` in the middle of a burst,
//! `crash-long-tail` just after the first rollover, out of the first segment (a short one in 0.2) into a full-size
//! one, `crash-short-tail` with less than 1 MiB of that full-size segment left. A rollover is seen in the journal
//! (the ready spare is used, or a new segment file appears), not computed from sizes.
//!
//! JSON fields: `open_ms`; `wchar_bytes` (the `wchar` change of this process across `open`: every thread, so a fill
//! the preparer starts inside `open` counts); `first_spare_ready_ms` (from the start of `open` until
//! `info().main_spares_ready >= 1`); `prepare_ms` (`--prefill explicit` only: one `prepare()` right after open);
//! `disk_bytes_after_open` (allocated blocks of the journal directory once the first spare is ready);
//! `disk_bytes_after_rollover` (`new` only: after appends that leave the first segment and the next spare is
//! ready). `data_syncs` and `dir_syncs` (`open-stats` build only, null otherwise) are the crate's storage counters
//! (`testing::CountingStorage`) as `open` returns: syncs threads the open started count if they ran by then.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::json;

use crate::stores::{CrateConfig, PrefillMode, crate_options};
use crate::{LARGE, MIB, SMALL_A, SMALL_B, SYNC_INTERVAL, ms, payload_pool, proc_io, usage, write_json};

/// The hidden subcommand of the crash child.
pub const CHILD_COMMAND: &str = "open-child";
/// Records appended before a clean close, and before the kill in `crash-kill`.
const STATE_RECORDS: usize = 2_000;
/// Record size used to fill segments fast in the tail states.
const FILL_RECORD: usize = 64 * 1024;
/// Hang guard for the waits on spares: turns a hang into an error, measures nothing.
const SPARE_WAIT_LIMIT: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    New,
    Clean,
    CrashKill,
    CrashLongTail,
    CrashShortTail,
}

impl State {
    fn parse(s: &str) -> Option<State> {
        Some(match s {
            "new" => State::New,
            "clean" => State::Clean,
            "crash-kill" => State::CrashKill,
            "crash-long-tail" => State::CrashLongTail,
            "crash-short-tail" => State::CrashShortTail,
            _ => return None,
        })
    }
    fn name(self) -> &'static str {
        match self {
            State::New => "new",
            State::Clean => "clean",
            State::CrashKill => "crash-kill",
            State::CrashLongTail => "crash-long-tail",
            State::CrashShortTail => "crash-short-tail",
        }
    }
    fn is_crash(self) -> bool {
        matches!(self, State::CrashKill | State::CrashLongTail | State::CrashShortTail)
    }
}

/// How a clean open checks the tail (Q2). `Scan` makes the clean open run the full scan of step 5d in place of the
/// probe; it is for measuring only and needs `TestEnv::full_tail_scan`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TailCheck {
    Probe,
    Scan,
}

impl TailCheck {
    fn name(self) -> &'static str {
        match self {
            TailCheck::Probe => "probe",
            TailCheck::Scan => "scan",
        }
    }
}

struct OpenArgs {
    state: State,
    cfg: CrateConfig,
    tail_check: TailCheck,
    cell: String,
    rep: u32,
    dir: PathBuf,
    out: PathBuf,
    /// `--drop-caches`: a cold-cache open.
    drop_caches: bool,
}

/// Whether this binary was built with the `open-stats` feature (the crate's `fault-injection` feature).
pub const HAS_OPEN_STATS: bool = cfg!(feature = "open-stats");

pub fn main(mut it: impl Iterator<Item = String>) -> Result<(), String> {
    let (mut state, mut segment_mib, mut prefill, mut tail, mut cell, mut rep, mut dir, mut out) =
        (None, 32, PrefillMode::Background, TailCheck::Probe, None, 1, None, None);
    let mut drop_caches = false;
    while let Some(k) = it.next() {
        if k == "--has-open-stats" {
            println!("open-stats: {}", if HAS_OPEN_STATS { "yes" } else { "no" });
            std::process::exit(if HAS_OPEN_STATS { 0 } else { 1 });
        }
        if k == "--drop-caches" {
            drop_caches = true;
            continue;
        }
        let v = it.next().unwrap_or_else(|| usage());
        match k.as_str() {
            "--state" => state = Some(State::parse(&v).unwrap_or_else(|| usage())),
            "--segment-mib" => segment_mib = v.parse().unwrap_or_else(|_| usage()),
            "--prefill" => {
                prefill = match PrefillMode::parse(&v) {
                    Some(p) if p != PrefillMode::ExplicitPrepared => p,
                    _ => usage(),
                }
            }
            "--tail-check" => {
                tail = match v.as_str() {
                    "probe" => TailCheck::Probe,
                    "scan" => TailCheck::Scan,
                    _ => usage(),
                }
            }
            "--cell" => cell = Some(v),
            "--rep" => rep = v.parse().unwrap_or_else(|_| usage()),
            "--dir" => dir = Some(PathBuf::from(v)),
            "--out" => out = Some(PathBuf::from(v)),
            _ => usage(),
        }
    }
    let cfg = CrateConfig { segment_mib, prefill, ..CrateConfig::default() };
    let a = OpenArgs {
        state: state.unwrap_or_else(|| usage()),
        cfg,
        tail_check: tail,
        cell: cell.unwrap_or_else(|| usage()),
        rep,
        dir: dir.unwrap_or_else(|| usage()),
        out: out.unwrap_or_else(|| usage()),
        drop_caches,
    };
    if a.tail_check == TailCheck::Scan && a.state != State::Clean {
        return Err("--tail-check scan applies to --state clean only".into());
    }
    if a.tail_check == TailCheck::Scan {
        // Refuse before the state is built.
        scan_available()?;
    }
    run(a)
}

/// Ok when this build can make a clean open run the full tail scan: the `open-stats` build, whose crate has
/// `TestEnv::full_tail_scan`.
fn scan_available() -> Result<(), String> {
    if !HAS_OPEN_STATS {
        return Err("--tail-check scan needs a build with --features open-stats".into());
    }
    Ok(())
}

/// Reads the crate's storage counters: `(data_syncs, dir_syncs)` since the open began.
type OpenCounts = Box<dyn Fn() -> (u64, u64)>;

/// Opens the journal as the timed open does. The plain build uses `Journal::open` and counts nothing. The
/// `open-stats` build opens every tail check through a `TestEnv` with real storage, the system clock and no failure
/// point armed (what `Journal::open` uses), its storage wrapped in `testing::CountingStorage`, so probe and scan opens
/// differ only in `full_tail_scan`.
fn open_journal(
    dir: &Path,
    options: durable_log::Options,
    tail: TailCheck,
) -> Result<(durable_log::Journal, Option<OpenCounts>), String> {
    #[cfg(feature = "open-stats")]
    {
        use std::sync::atomic::Ordering;
        let base = durable_log::TestEnv::real(durable_log::FailPoints::new());
        let (storage, counts) = durable_log::testing::CountingStorage::wrap(base.storage.clone());
        let env = durable_log::TestEnv { storage, full_tail_scan: tail == TailCheck::Scan, ..base };
        let j = durable_log::Journal::open_with(dir, options, &env).map_err(|e| format!("journal open: {e}"))?;
        let read: OpenCounts =
            Box::new(move || (counts.data_syncs.load(Ordering::Relaxed), counts.dir_syncs.load(Ordering::Relaxed)));
        Ok((j, Some(read)))
    }
    #[cfg(not(feature = "open-stats"))]
    {
        if tail == TailCheck::Scan {
            scan_available()?;
        }
        let j = durable_log::Journal::open(dir, options).map_err(|e| format!("journal open: {e}"))?;
        Ok((j, None))
    }
}

fn run(a: OpenArgs) -> Result<(), String> {
    if a.dir.exists() {
        return Err(format!("{} already exists; use a fresh directory", a.dir.display()));
    }
    std::fs::create_dir_all(&a.dir).map_err(|e| format!("create {}: {e}", a.dir.display()))?;
    let jdir = a.dir.join("journal");
    let options = crate_options(SYNC_INTERVAL, &a.cfg);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;

    // Build the state.
    let mut child_bytes = None;
    match a.state {
        State::New => {}
        State::Clean => {
            // Built with background prefill whatever the measured mode, so the build never waits on `prepare`.
            let build = crate_options(SYNC_INTERVAL, &CrateConfig { prefill: PrefillMode::Background, ..a.cfg });
            let j = durable_log::Journal::open(&jdir, build).map_err(|e| format!("journal open (build): {e}"))?;
            rt.block_on(async {
                append_workload(&j, STATE_RECORDS).await?;
                j.close().await.map_err(|e| format!("journal close (build): {e}"))
            })?;
        }
        State::CrashKill | State::CrashLongTail | State::CrashShortTail => {
            child_bytes = Some(crash_child(&jdir, a.state, a.cfg.segment_mib)?);
        }
    }

    if a.drop_caches {
        // Clean pages only are dropped, so write everything back first.
        let synced = std::process::Command::new("sync").status().map_err(|e| format!("run sync: {e}"))?;
        if !synced.success() {
            return Err(format!("sync: {synced}"));
        }
        std::fs::write("/proc/sys/vm/drop_caches", "3\n").map_err(|e| format!("drop the page cache: {e}"))?;
    }

    // The timed open.
    let io0 = proc_io()?;
    let t0 = Instant::now();
    let (journal, counter) = open_journal(&jdir, options, a.tail_check)?;
    let open_time = t0.elapsed();
    let io1 = proc_io()?;
    // Read as the open returns; threads the open started may add to them later.
    let counts = counter.map(|read| read());

    // After the open: the first spare, the fill rate, disk use.
    let mut prepare_ms = None;
    let first_spare_ready = if a.cfg.prefill == PrefillMode::Explicit {
        let p0 = Instant::now();
        journal.prepare().map_err(|e| format!("prepare: {e}"))?;
        prepare_ms = Some(ms(p0.elapsed()));
        t0.elapsed()
    } else {
        wait_spare(&journal)?;
        t0.elapsed()
    };
    let disk_after_open = alloc_bytes(&jdir);
    let mut disk_after_rollover = None;
    if a.state == State::New {
        // Leave the first segment, then wait for (or make) the next spare.
        rt.block_on(append_until_rollover(&journal, &jdir, rollover_cap(a.cfg.segment_mib)))?;
        if a.cfg.prefill == PrefillMode::Explicit {
            journal.prepare().map_err(|e| format!("prepare: {e}"))?;
        } else {
            wait_spare(&journal)?;
        }
        disk_after_rollover = Some(alloc_bytes(&jdir));
    }
    let info = journal.info();
    rt.block_on(journal.close()).map_err(|e| format!("journal close: {e}"))?;

    let value = json!({
        "kind": "open",
        "store": "durable-log-crate",
        "state": a.state.name(),
        "cell": a.cell,
        "rep": a.rep,
        "segment_mib": a.cfg.segment_mib,
        "prefill": a.cfg.prefill.name(),
        "tail_check": a.tail_check.name(),
        "open_stats": HAS_OPEN_STATS,
        "open_ms": ms(open_time),
        "wchar_bytes": io1.0 - io0.0,
        "data_syncs": counts.map(|c| c.0),
        "dir_syncs": counts.map(|c| c.1),
        "first_spare_ready_ms": ms(first_spare_ready),
        "prepare_ms": prepare_ms,
        "disk_bytes_after_open": disk_after_open,
        "disk_bytes_after_rollover": disk_after_rollover,
        "opened_clean": info.opened_clean,
        "child_bytes": child_bytes,
    });
    write_json(&a.out, &value)?;
    std::fs::remove_dir_all(&a.dir).map_err(|e| format!("remove {}: {e}", a.dir.display()))?;
    eprintln!(
        "{} open {} {} MiB {} {} rep{}: open {:.2} ms, wrote {} bytes, first spare {:.1} ms",
        a.cell,
        a.state.name(),
        a.cfg.segment_mib,
        a.cfg.prefill.name(),
        a.tail_check.name(),
        a.rep,
        ms(open_time),
        io1.0 - io0.0,
        ms(first_spare_ready)
    );
    Ok(())
}

/// Waits until a main spare is ready. Polls every millisecond; the limit is a hang guard.
fn wait_spare(j: &durable_log::Journal) -> Result<(), String> {
    let t = Instant::now();
    while j.info().main_spares_ready == 0 {
        if t.elapsed() > SPARE_WAIT_LIMIT {
            return Err("no spare ready after 300 s".into());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

/// Number of segment files (`*.seg`, spares included) in the journal's `main` directory.
fn seg_count(jdir: &Path) -> usize {
    std::fs::read_dir(jdir.join("main"))
        .map(|rd| rd.flatten().filter(|e| e.file_name().to_string_lossy().ends_with(".seg")).count())
        .unwrap_or(0)
}

/// Waits for a main spare, then appends `FILL_RECORD` records until the writer has rolled over into that spare: the
/// ready spare is gone, or a new segment file appeared (the preparer refilled at once). This holds whether the
/// active segment is a short one or a full-size one. Returns the payload bytes appended, at most `cap`.
async fn append_until_rollover(j: &durable_log::Journal, jdir: &Path, cap: u64) -> Result<u64, String> {
    let pool = payload_pool();
    let t = Instant::now();
    while j.info().main_spares_ready == 0 {
        if t.elapsed() > SPARE_WAIT_LIMIT {
            return Err("no spare ready after 300 s".into());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let before = seg_count(jdir);
    let mut bytes = 0u64;
    let mut i = 0usize;
    while j.info().main_spares_ready > 0 && seg_count(jdir) <= before {
        if bytes >= cap {
            return Err(format!("no rollover after {bytes} bytes"));
        }
        let off = (i * 4099) % (pool.len() - FILL_RECORD);
        j.append(pool[off..off + FILL_RECORD].to_vec(), durable_log::Class::Durable)
            .await
            .map_err(|e| format!("append: {e}"))?;
        bytes += FILL_RECORD as u64;
        i += 1;
    }
    Ok(bytes)
}

/// Allocated bytes (`st_blocks * 512`) of every file under `p`.
fn alloc_bytes(p: &Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let Ok(m) = e.metadata() else { continue };
            total += if m.is_dir() { alloc_bytes(&e.path()) } else { m.blocks() * 512 };
        }
    }
    total
}

/// The bench workload without barriers: 86 B and 169 B records, one 200 KiB record in 100, in bursts of 12.
/// Returns the payload bytes appended.
async fn append_workload(j: &durable_log::Journal, n: usize) -> Result<u64, String> {
    let pool = payload_pool();
    let mut bytes = 0;
    for i in 0..n {
        let len = if i % 100 == 99 {
            LARGE
        } else if i.is_multiple_of(2) {
            SMALL_A
        } else {
            SMALL_B
        };
        let off = (i * 4099) % (pool.len() - len);
        j.append(pool[off..off + len].to_vec(), durable_log::Class::Durable)
            .await
            .map_err(|e| format!("append: {e}"))?;
        bytes += len as u64;
    }
    Ok(bytes)
}

/// Appends `n` records of `FILL_RECORD` bytes.
async fn append_fill(j: &durable_log::Journal, n: usize) -> Result<u64, String> {
    let pool = payload_pool();
    for i in 0..n {
        let off = (i * 4099) % (pool.len() - FILL_RECORD);
        j.append(pool[off..off + FILL_RECORD].to_vec(), durable_log::Class::Durable)
            .await
            .map_err(|e| format!("append: {e}"))?;
    }
    Ok((n * FILL_RECORD) as u64)
}

/// Runs the crash child for `state` on `jdir` and kills it once it reports `ready`. Returns the payload bytes it had
/// appended at that point.
fn crash_child(jdir: &Path, state: State, segment_mib: u64) -> Result<u64, String> {
    let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
    let mut child = Command::new(exe)
        .arg(CHILD_COMMAND)
        .arg(jdir)
        .arg(state.name())
        .arg(segment_mib.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn child: {e}"))?;
    let mut line = String::new();
    let read = BufReader::new(child.stdout.take().ok_or("child has no stdout")?).read_line(&mut line);
    // SIGKILL through the Child handle: only this child's own PID is signaled.
    let _ = child.kill();
    let status = child.wait().map_err(|e| format!("wait child: {e}"))?;
    read.map_err(|e| format!("read child: {e}"))?;
    let bytes = line
        .strip_prefix("ready ")
        .and_then(|b| b.trim().parse().ok())
        .ok_or_else(|| format!("child did not report ready (status {status}, said {line:?})"))?;
    Ok(bytes)
}

/// The crash child: `write-speed open-child JDIR STATE SEGMENT_MIB`. Opens a new journal with background prefill,
/// appends without barriers, prints `ready BYTES` at the kill point and goes on appending until it is killed.
pub fn child_main(mut it: impl Iterator<Item = String>) -> Result<(), String> {
    let jdir = PathBuf::from(it.next().unwrap_or_else(|| usage()));
    let state = State::parse(&it.next().unwrap_or_else(|| usage())).filter(|s| s.is_crash()).unwrap_or_else(|| usage());
    let segment_mib: u64 = it.next().and_then(|v| v.parse().ok()).unwrap_or_else(|| usage());
    let cfg = CrateConfig { segment_mib, ..CrateConfig::default() };
    let j = durable_log::Journal::open(&jdir, crate_options(SYNC_INTERVAL, &cfg))
        .map_err(|e| format!("journal open (child): {e}"))?;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    rt.block_on(child_appends(&j, &jdir, state, segment_mib))
}

/// Most bytes `append_until_rollover` may append: past the largest first segment, with room for frame overheads.
fn rollover_cap(segment_mib: u64) -> u64 {
    (segment_mib << 20) + 2 * MIB
}

async fn child_appends(j: &durable_log::Journal, jdir: &Path, state: State, segment_mib: u64) -> Result<(), String> {
    let pool = payload_pool();
    {
        let bytes = match state {
            // The workload in bursts of 12 with no gap; the kill lands in the middle of a burst.
            State::CrashKill => append_workload(j, STATE_RECORDS + 6).await?,
            // Just past the first rollover (out of the short first segment): the active segment is a full-size
            // one, nearly empty.
            State::CrashLongTail => append_until_rollover(j, jdir, rollover_cap(segment_mib)).await?,
            // Less than 1 MiB left of that full-size segment (frame overheads use a little more).
            State::CrashShortTail => {
                let first = append_until_rollover(j, jdir, rollover_cap(segment_mib)).await?;
                let rest = (segment_mib << 20) - 768 * 1024;
                first + append_fill(j, (rest as usize).div_ceil(FILL_RECORD) - 1).await?
            }
            State::New | State::Clean => unreachable!("not a crash state"),
        };
        let mut out = std::io::stdout().lock();
        writeln!(out, "ready {bytes}").and_then(|_| out.flush()).map_err(|e| format!("child stdout: {e}"))?;
    }
    // Keep appending small records, so unsynced appends are in flight when the kill lands.
    let mut i = 0usize;
    loop {
        let len = if i.is_multiple_of(2) { SMALL_A } else { SMALL_B };
        j.append(pool[i % 4096..i % 4096 + len].to_vec(), durable_log::Class::Durable)
            .await
            .map_err(|e| format!("append: {e}"))?;
        i += 1;
    }
}
