//! The guest side of the filesystem qualification (`qualify/README.md`): a crash workload that keeps a witness off
//! the journal's device, the checker that compares a journal with that witness, and an append latency probe.
//!
//! - `workload --dir D --witness W --seed S --records N [--direct] [--mark DM_NAME]` appends `record(S, i)` one at a
//!   time, as `crash_process` does, and writes `ACK`, `BARRIER` and `DURABLE` lines to `W`. `--direct` writes each
//!   line with `O_DIRECT` to a raw block device before the next append, so the line survives a kill of the whole
//!   virtual machine. `--mark` issues a `dm-log-writes` mark after each `BARRIER` and `DURABLE` line, which places it
//!   in the block log; the checker then knows which flush points come after it.
//! - `check --dir D --witness W [--upto-mark M]` opens the journal, checks the witness rules of spec 16 and reads every
//!   record back; then it recovers a second time and checks again. With `--upto-mark M`, only barriers and durable
//!   positions whose mark is at or below `M` must be present (the journal is a replayed flush point). Without it, all
//!   of them must be present (a crash at the end of the witness).
//! - `latency --dir D --seconds S --label L` appends small records with a short pause, plus one 200 KiB record in
//!   100, and prints the append latency distribution.
//!
//! The witness rules are the crash tests' own (`crates/durable-log/tests/support/mod.rs`), included by path.

#[path = "../../../../crates/durable-log/tests/support/mod.rs"]
mod support;

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use durable_log::testing::ScannedKind;
use durable_log::{Class, FailPoints, Journal, Options, Position, TestEnv};
use support::{KIB, MIB, Scan, Witness, class_of, read_back, record};

/// The `crash_process` options: 1 MiB segments so the workload rolls over; with reapable records, an hour's TTL and
/// 256 KiB reap segments.
fn options(reapable: bool) -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    if reapable {
        o.reap_ttl = Some(Duration::from_secs(3600));
        o.reap_segment_size = 256 * KIB as u64;
    }
    o
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a runtime")
}

/// Command-line flags as `--name value` pairs, and `--name` alone for a switch.
struct Flags(Vec<(String, Option<String>)>);

impl Flags {
    fn parse(args: &[String]) -> Flags {
        let mut out = Vec::new();
        let mut i = 0;
        while i < args.len() {
            let name = args[i].trim_start_matches("--").to_string();
            match args.get(i + 1) {
                Some(v) if !v.starts_with("--") => {
                    out.push((name, Some(v.clone())));
                    i += 2;
                }
                _ => {
                    out.push((name, None));
                    i += 1;
                }
            }
        }
        Flags(out)
    }
    fn get(&self, name: &str) -> Option<&str> {
        self.0.iter().find(|(n, _)| n == name).and_then(|(_, v)| v.as_deref())
    }
    fn need(&self, name: &str) -> Result<&str, String> {
        self.get(name).ok_or(format!("--{name} is required"))
    }
    fn num(&self, name: &str, default: u64) -> Result<u64, String> {
        self.get(name).map_or(Ok(default), |v| v.parse().map_err(|_| format!("--{name}: not a number: {v}")))
    }
    fn has(&self, name: &str) -> bool {
        self.0.iter().any(|(n, _)| n == name)
    }
}

/// Where the workload writes its witness lines.
enum WitnessOut {
    /// A regular file outside the journal's device; the run ends cleanly.
    File(File),
    /// A raw block device written with `O_DIRECT`, one block at a time, so each line is on the device (and, for a
    /// virtual disk, in the host's file) when the write returns.
    Direct { dev: File, raw: Vec<u8>, off: usize, block: u64, fill: usize },
}

const DIRECT_BLOCK: usize = 4096;

impl WitnessOut {
    fn open(path: &str, direct: bool) -> Result<WitnessOut, String> {
        if !direct {
            let f = File::create(path).map_err(|e| format!("create {path}: {e}"))?;
            return Ok(WitnessOut::File(f));
        }
        let dev = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(path)
            .map_err(|e| format!("open {path} with O_DIRECT: {e}"))?;
        let raw = vec![0u8; 2 * DIRECT_BLOCK];
        let off = raw.as_ptr().align_offset(DIRECT_BLOCK);
        if off >= DIRECT_BLOCK {
            return Err("cannot align the witness buffer".into());
        }
        Ok(WitnessOut::Direct { dev, raw, off, block: 0, fill: 0 })
    }

    fn line(&mut self, text: &str) -> Result<(), String> {
        let mut bytes = text.as_bytes().to_vec();
        bytes.push(b'\n');
        match self {
            WitnessOut::File(f) => f.write_all(&bytes).map_err(|e| format!("witness write: {e}")),
            WitnessOut::Direct { dev, raw, off, block, fill } => {
                let mut rest = &bytes[..];
                while !rest.is_empty() {
                    let n = rest.len().min(DIRECT_BLOCK - *fill);
                    let buf = &mut raw[*off..*off + DIRECT_BLOCK];
                    buf[*fill..*fill + n].copy_from_slice(&rest[..n]);
                    *fill += n;
                    rest = &rest[n..];
                    dev.write_all_at(buf, *block * DIRECT_BLOCK as u64).map_err(|e| format!("witness write: {e}"))?;
                    if *fill == DIRECT_BLOCK {
                        buf.fill(0);
                        *block += 1;
                        *fill = 0;
                    }
                }
                Ok(())
            }
        }
    }
}

/// Numbers the witness events that carry a mark and, with a device-mapper name, puts each mark in the block log.
struct Marks {
    dm: Option<String>,
    next: u64,
}

impl Marks {
    fn take(&mut self) -> u64 {
        self.next += 1;
        self.next
    }
    fn issue(&self, m: u64) -> Result<(), String> {
        let Some(dm) = &self.dm else { return Ok(()) };
        let status = Command::new("dmsetup")
            .args(["message", dm, "0", "mark", &format!("m{m}")])
            .status()
            .map_err(|e| format!("run dmsetup: {e}"))?;
        if status.success() { Ok(()) } else { Err(format!("dmsetup message mark m{m}: {status}")) }
    }
}

fn workload(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let seed = f.num("seed", 1)?;
    let records = f.num("records", 2_000)?;
    let barrier_every = f.num("barrier-every", 50)?;
    let durable_every = f.num("durable-every", 10)?;
    let reapable = support::reapable_mode();
    let mut out = WitnessOut::open(f.need("witness")?, f.has("direct"))?;
    let mut marks = Marks { dm: f.get("mark").map(str::to_string), next: 0 };
    out.line(&format!("SEED {seed}"))?;
    out.line(&format!("REAPABLE {}", u8::from(reapable)))?;

    let rt = rt();
    let journal = Journal::open(&dir, options(reapable)).map_err(|e| format!("open: {e}"))?;
    let info = journal.info();
    let m = marks.take();
    out.line(&format!("OPENED {m}"))?;
    marks.issue(m)?;
    println!(
        "Q: workload start: seed {seed}, reapable {reapable}, fs_type {}, generation {}",
        info.fs_type.as_deref().unwrap_or("unknown"),
        info.generation.get()
    );
    let _ = std::io::stdout().flush();

    let mut last_durable: Option<Position> = None;
    let mut barriers = 0u64;
    for i in 0..records {
        let p =
            rt.block_on(journal.append(record(seed, i), class_of(seed, i))).map_err(|e| format!("append {i}: {e}"))?;
        out.line(&format!("ACK {p} {i}"))?;
        if i % barrier_every == barrier_every - 1 {
            rt.block_on(journal.wait_durable(p)).map_err(|e| format!("barrier {p}: {e}"))?;
            let m = marks.take();
            out.line(&format!("BARRIER {p} {m}"))?;
            marks.issue(m)?;
            barriers += 1;
        }
        if i % durable_every == 0
            && let Some(d) = journal.durable()
            && Some(d) > last_durable
        {
            last_durable = Some(d);
            let m = marks.take();
            out.line(&format!("DURABLE {d} {m}"))?;
            marks.issue(m)?;
        }
    }
    let syncs = journal.info().syncs;
    rt.block_on(journal.close()).map_err(|e| format!("close: {e}"))?;
    out.line("DONE")?;
    println!("Q: workload done: {records} records, {barriers} barriers, {syncs} syncs, {} marks", marks.next);
    Ok(())
}

/// The witness as the workload wrote it.
#[derive(Default)]
struct Events {
    seed: u64,
    reapable: bool,
    opened: Option<u64>,
    acks: Vec<(Position, u64)>,
    barriers: Vec<(Position, u64)>,
    durable: Vec<(Position, u64)>,
    done: bool,
}

fn read_witness(path: &str) -> Result<Events, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    // A raw device ends the text at the first zero byte.
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    let text = String::from_utf8_lossy(&bytes[..end]);
    let mut ev = Events::default();
    let pos = |s: Option<&str>| -> Result<Position, String> {
        s.ok_or("short line")?.parse().map_err(|e| format!("bad position: {e:?}"))
    };
    let num =
        |s: Option<&str>| -> Result<u64, String> { s.ok_or("short line")?.parse().map_err(|_| "bad number".into()) };
    for line in text.lines() {
        // A line cut by the kill has no newline after it; `lines` still yields it, so parse failures of the last
        // line are ignored.
        let mut w = line.split(' ');
        let r: Result<(), String> = (|| {
            match w.next() {
                Some("SEED") => ev.seed = num(w.next())?,
                Some("REAPABLE") => ev.reapable = num(w.next())? == 1,
                Some("OPENED") => ev.opened = Some(num(w.next())?),
                Some("ACK") => ev.acks.push((pos(w.next())?, num(w.next())?)),
                Some("BARRIER") => ev.barriers.push((pos(w.next())?, num(w.next())?)),
                Some("DURABLE") => ev.durable.push((pos(w.next())?, num(w.next())?)),
                Some("DONE") => ev.done = true,
                _ => return Err(format!("unknown line {line:?}")),
            }
            Ok(())
        })();
        if let Err(e) = r
            && (text.ends_with('\n') || !text.ends_with(line))
        {
            return Err(format!("witness line {line:?}: {e}"));
        }
    }
    Ok(ev)
}

/// The witness at a point: everything acknowledged, and the barriers and durable positions whose mark is at or below
/// `upto`. Before the journal's open was marked, nothing was appended yet.
fn witness_at(ev: &Events, upto: Option<u64>) -> (Witness, Option<Position>, usize) {
    let mut w = Witness::new();
    let reached = |m: u64| upto.is_none_or(|u| m <= u);
    if !ev.opened.is_some_and(reached) {
        return (w, None, 0);
    }
    for &(p, i) in &ev.acks {
        w.acked(p, i);
    }
    let mut required = 0;
    for &(p, m) in &ev.barriers {
        if reached(m) {
            w.barrier(p);
            required += 1;
        }
    }
    if !ev.done {
        // The workload appends one record at a time: the record after the last acknowledged one may be on disk.
        w.inflight(ev.acks.len() as u64);
    }
    let durable = ev.durable.iter().filter(|(_, m)| reached(*m)).map(|(p, _)| *p).max();
    (w, durable, required)
}

fn check(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let ev = read_witness(f.need("witness")?)?;
    // Marks are named `m<number>`; an empty or other mark (none of the workload's yet) means mark 0.
    let upto = match f.get("upto-mark") {
        Some(m) => Some(m.strip_prefix('m').and_then(|n| n.parse::<u64>().ok()).unwrap_or(0)),
        None if f.has("upto-mark") => Some(0),
        None => None,
    };
    let (mut w, durable, required) = witness_at(&ev, upto);
    let acked = w.acked_count();
    let opts = options(ev.reapable);
    let real = TestEnv::real(FailPoints::new());
    let rt = rt();

    let mut generations = Vec::new();
    let mut present = 0;
    for round in 1..=2 {
        let durable_before = if round == 1 { durable } else { None };
        let journal = Journal::open(&dir, opts.clone()).map_err(|e| format!("open (recovery {round}): {e}"))?;
        let generation = journal.info().generation;
        let scan = Scan::of(&*real.storage, &dir).map_err(|e| format!("scan (recovery {round}): {e}"))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
        let checked =
            w.check(ev.seed, &scan, durable_before, generation).and_then(|()| read_back(&journal, &scan, now));
        let closed = rt.block_on(journal.close());
        checked.map_err(|e| format!("recovery {round}: {e}"))?;
        closed.map_err(|e| format!("close (recovery {round}): {e}"))?;
        present = scan.frames.iter().filter(|f| matches!(f.kind, ScannedKind::Record | ScannedKind::ReapRef)).count();
        w.settle(ev.seed, &scan);
        generations.push(generation.get());
    }
    println!(
        "CHECK ok: {} acknowledged, {present} records present, {required} barriers and durable up to {} required, \
         generations {generations:?}",
        acked,
        durable.map_or("none".into(), |p| p.to_string())
    );
    Ok(())
}

fn latency(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let seconds = f.num("seconds", 10)?;
    let label = f.get("label").unwrap_or("run");
    let rt = rt();
    let journal = Journal::open(&dir, Options::default()).map_err(|e| format!("open: {e}"))?;
    let fs_type = journal.info().fs_type.unwrap_or_else(|| "unknown".into());
    let mut lat = Vec::new();
    let start = Instant::now();
    let mut i = 0u64;
    while start.elapsed() < Duration::from_secs(seconds) {
        let len = if i % 100 == 99 {
            200 * KIB
        } else if i.is_multiple_of(2) {
            86
        } else {
            169
        };
        let t = Instant::now();
        rt.block_on(journal.append(vec![(i % 251) as u8; len], Class::Durable)).map_err(|e| format!("append: {e}"))?;
        lat.push(t.elapsed());
        i += 1;
        std::thread::sleep(Duration::from_micros(500));
    }
    let syncs = journal.info().syncs;
    rt.block_on(journal.close()).map_err(|e| format!("close: {e}"))?;
    lat.sort();
    let q = |p: f64| lat[((lat.len() - 1) as f64 * p) as usize].as_micros();
    let over = |ms: u64| lat.iter().filter(|d| **d >= Duration::from_millis(ms)).count();
    println!(
        "LATENCY {label}: fs {fs_type}, {} appends, {syncs} syncs, p50 {} us, p99 {} us, p99.9 {} us, max {} us, \
         >=1 ms {}, >=10 ms {}",
        lat.len(),
        q(0.5),
        q(0.99),
        q(0.999),
        lat.last().map_or(0, |d| d.as_micros()),
        over(1),
        over(10)
    );
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = args.first() else {
        eprintln!("usage: dlog-qualify workload|check|latency [flags]");
        return ExitCode::from(2);
    };
    let flags = Flags::parse(&args[1..]);
    let r = match cmd.as_str() {
        "workload" => workload(&flags),
        "check" => check(&flags),
        "latency" => latency(&flags),
        _ => Err(format!("unknown command {cmd}")),
    };
    match r {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            println!("FAIL: {e}");
            ExitCode::FAILURE
        }
    }
}
