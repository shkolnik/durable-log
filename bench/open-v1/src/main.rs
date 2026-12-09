//! Open time of durable-log v1, for comparison with `write-speed open` (spec 21, item 1). Built and run by
//! `bench/run-open.sh` only; see `bench/README.md`.
//!
//! `open-v1 --state new|clean|crash-kill [--segment-mib 32] --cell LABEL --rep N --dir DIR --out FILE`
//!
//! The states, the workload and the JSON fields `open_ms` and `wchar_bytes` are those of `write-speed open`. v1 has
//! no prefill modes, no tail check and no spare count in `Info`, so the other fields are absent. The JSON is
//! written with `format!`: the only dependencies are v1 and tokio.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const CHILD_COMMAND: &str = "open-child";
const STATE_RECORDS: usize = 2_000;
const SMALL_A: usize = 86;
const SMALL_B: usize = 169;
const LARGE: usize = 200 * 1024;

fn usage() -> ! {
    eprintln!(
        "usage: open-v1 --state new|clean|crash-kill [--segment-mib N] --cell LABEL --rep N --dir DIR --out FILE"
    );
    std::process::exit(2)
}

fn main() {
    let mut it = std::env::args().skip(1).peekable();
    let r = if it.peek().map(String::as_str) == Some(CHILD_COMMAND) {
        it.next();
        child_main(it)
    } else {
        parent_main(it)
    };
    if let Err(e) = r {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn options(segment_mib: u64) -> durable_log::Options {
    let mut o = durable_log::Options::default();
    o.sync_interval = Duration::from_millis(100);
    o.segment_size = segment_mib << 20;
    o.max_record = o.max_record.min((o.segment_size / 2) as usize);
    o
}

/// Incompressible payload bytes (xorshift), so compression cannot help.
fn payload_pool() -> Vec<u8> {
    let mut x: u64 = 0x5eed;
    (0..4 << 20)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// The `wchar` counter of this process from `/proc/self/io`.
fn wchar() -> Result<u64, String> {
    let text = std::fs::read_to_string("/proc/self/io").map_err(|e| format!("read /proc/self/io: {e}"))?;
    text.lines()
        .find_map(|l| l.strip_prefix("wchar:").and_then(|v| v.trim().parse().ok()))
        .ok_or_else(|| "/proc/self/io has no wchar".to_string())
}

/// The bench workload without barriers: 86 B and 169 B records, one 200 KiB record in 100.
async fn append_workload(j: &durable_log::Journal, pool: &[u8], n: usize) -> Result<(), String> {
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
    }
    Ok(())
}

fn runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread().build().map_err(|e| e.to_string())
}

fn parent_main(mut it: impl Iterator<Item = String>) -> Result<(), String> {
    let (mut state, mut segment_mib, mut cell, mut rep, mut dir, mut out) = (None, 32u64, None, 1u32, None, None);
    while let Some(k) = it.next() {
        let v = it.next().unwrap_or_else(|| usage());
        match k.as_str() {
            "--state" => state = Some(v),
            "--segment-mib" => segment_mib = v.parse().unwrap_or_else(|_| usage()),
            "--cell" => cell = Some(v),
            "--rep" => rep = v.parse().unwrap_or_else(|_| usage()),
            "--dir" => dir = Some(PathBuf::from(v)),
            "--out" => out = Some(PathBuf::from(v)),
            _ => usage(),
        }
    }
    let state = state.unwrap_or_else(|| usage());
    let (cell, dir, out) =
        (cell.unwrap_or_else(|| usage()), dir.unwrap_or_else(|| usage()), out.unwrap_or_else(|| usage()));
    if !["new", "clean", "crash-kill"].contains(&state.as_str()) {
        return Err(format!("v1 has no state {state}"));
    }
    if dir.exists() {
        return Err(format!("{} already exists; use a fresh directory", dir.display()));
    }
    std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    let jdir = dir.join("journal");
    let rt = runtime()?;
    match state.as_str() {
        "clean" => {
            let pool = payload_pool();
            let j =
                durable_log::Journal::open(&jdir, options(segment_mib)).map_err(|e| format!("open (build): {e}"))?;
            rt.block_on(async {
                append_workload(&j, &pool, STATE_RECORDS).await?;
                j.close().await.map_err(|e| format!("close (build): {e}"))
            })?;
        }
        "crash-kill" => crash_child(&jdir, segment_mib)?,
        _ => {}
    }
    let w0 = wchar()?;
    let t0 = Instant::now();
    let j = durable_log::Journal::open(&jdir, options(segment_mib)).map_err(|e| format!("journal open: {e}"))?;
    let open_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let wchar_bytes = wchar()? - w0;
    rt.block_on(j.close()).map_err(|e| format!("journal close: {e}"))?;
    let json = format!(
        "{{\n  \"kind\": \"open\",\n  \"store\": \"durable-log-v1\",\n  \"state\": \"{state}\",\n  \
         \"cell\": \"{}\",\n  \"rep\": {rep},\n  \"segment_mib\": {segment_mib},\n  \"prefill\": \"-\",\n  \"tail_check\": \"-\",\n  \
         \"open_ms\": {open_ms},\n  \"wchar_bytes\": {wchar_bytes}\n}}\n",
        cell.replace(['"', '\\'], "_")
    );
    std::fs::write(&out, json).map_err(|e| format!("write {}: {e}", out.display()))?;
    std::fs::remove_dir_all(&dir).map_err(|e| format!("remove {}: {e}", dir.display()))?;
    eprintln!("{cell} open-v1 {state} {segment_mib} MiB rep{rep}: open {open_ms:.2} ms, wrote {wchar_bytes} bytes");
    Ok(())
}

/// Runs the crash child on `jdir` and kills it with SIGKILL through its `Child` handle (its exact PID) once it
/// reports `ready`.
fn crash_child(jdir: &Path, segment_mib: u64) -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
    let mut child = Command::new(exe)
        .arg(CHILD_COMMAND)
        .arg(jdir)
        .arg(segment_mib.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn child: {e}"))?;
    let mut line = String::new();
    let read = BufReader::new(child.stdout.take().ok_or("child has no stdout")?).read_line(&mut line);
    let _ = child.kill();
    let status = child.wait().map_err(|e| format!("wait child: {e}"))?;
    read.map_err(|e| format!("read child: {e}"))?;
    if line.trim() != "ready" {
        return Err(format!("child did not report ready (status {status}, said {line:?})"));
    }
    Ok(())
}

/// `open-v1 open-child JDIR SEGMENT_MIB`: appends the workload with no gap, prints `ready` in the middle of a burst
/// and goes on appending until it is killed.
fn child_main(mut it: impl Iterator<Item = String>) -> Result<(), String> {
    let jdir = PathBuf::from(it.next().unwrap_or_else(|| usage()));
    let segment_mib: u64 = it.next().and_then(|v| v.parse().ok()).unwrap_or_else(|| usage());
    let pool = payload_pool();
    let j = durable_log::Journal::open(&jdir, options(segment_mib)).map_err(|e| format!("open (child): {e}"))?;
    runtime()?.block_on(child_appends(&j, &pool))
}

async fn child_appends(j: &durable_log::Journal, pool: &[u8]) -> Result<(), String> {
    append_workload(j, pool, STATE_RECORDS + 6).await?;
    {
        let mut out = std::io::stdout().lock();
        writeln!(out, "ready").and_then(|_| out.flush()).map_err(|e| format!("child stdout: {e}"))?;
    }
    loop {
        append_workload(j, pool, 12).await?;
    }
}
