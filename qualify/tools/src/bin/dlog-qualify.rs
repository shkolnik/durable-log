//! The guest side of the filesystem qualification (`qualify/README.md`): crash workloads that keep a witness off
//! the journal's device, the checker that compares a journal with that witness, the btrfs `ENOSPC` probe and an
//! append latency probe.
//!
//! - `workload [--kind K] --dir D --witness W --seed S --records N [--direct] [--mark DM_NAME]` appends
//!   `record(S, i)` one at a time, as `crash_process` does, and writes `OPENED`, `ACK`, `BARRIER` and `DURABLE` lines
//!   to `W`. `--direct` writes each line with `O_DIRECT` to a raw block device before the next append, so the line
//!   survives a kill of the whole virtual machine. `--mark` issues a `dm-log-writes` mark after each `OPENED`,
//!   `BARRIER`, `DURABLE` and `DONE` line, which places it in the block log; the checker then knows which flush points
//!   come after it. The kinds (spec 16.2):
//!   - `v1` (the default): one open, the appends with barriers, a clean close (`CLOSING`, then `DONE`).
//!   - `crash-open`: appends, kill, a crash open, more appends with barriers, kill. Each half runs in a child
//!     process (`phase`) that kills itself with `SIGKILL` after its last append (`KILL`). The second open must be a
//!     crash open with a higher generation.
//!   - `trim-clean`: appends with barriers, a trim, clean close, clean open, more appends with barriers, kill. It
//!     needs `Journal::trim_before` (gate 3) and stops with an error until then.
//! - `check --dir D --witness W [--upto-mark M]` opens the journal, checks the witness rules of spec 16 and the
//!   generation rule, and reads every record back; then it closes, opens again and checks again. With
//!   `--upto-mark M`, only the events whose mark is at or below `M` must be on disk (the journal is a replayed flush
//!   point). Without it, all of them must be (a crash at the end of the witness).
//! - `enospc --dir D --filler F` is the btrfs probe of spec 16.2: with spares ready, fill the filesystem with `F`,
//!   append until the journal fails, check that the failure is `Failed` and sticky, delete `F`, reopen and check.
//! - `latency --dir D --seconds S --label L` appends small records with a short pause, plus one 200 KiB record in
//!   100, and prints the append latency distribution.
//!
//! The generation rule: a clean open keeps the generation of the open before it; a crash open starts a generation
//! higher than every one before it. After the checker's own clean close, the next open must be clean.
//!
//! The witness rules are the crash tests' own (`crates/durable-log/tests/support/mod.rs`), included by path.

#[path = "../../../../crates/durable-log/tests/support/mod.rs"]
mod support;

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use durable_log::testing::ScannedKind;
use durable_log::{Class, Error, FailPoints, Journal, Options, Position, TestEnv};
use support::{KIB, MIB, Scan, Witness, class_of, read_back, record};

/// What the `trim-clean` workload and a `TRIM` witness line answer until gate 3 adds the trim call.
const NEEDS_GATE_3: &str = "needs gate 3: Journal::trim_before and the trim witness rule (the floor a trim call \
                            could have set) are not built yet";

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

    /// A regular file that another process started; lines go at its end.
    fn append(path: &str) -> Result<WitnessOut, String> {
        let f = OpenOptions::new().append(true).open(path).map_err(|e| format!("open {path}: {e}"))?;
        Ok(WitnessOut::File(f))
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
    match f.get("kind").unwrap_or("v1") {
        "v1" => workload_v1(f),
        "crash-open" => workload_crash_open(f),
        "trim-clean" => Err(format!("the trim-clean workload {NEEDS_GATE_3}")),
        k => Err(format!("unknown workload kind {k}")),
    }
}

/// The barrier and durable cadence of the workloads.
struct Cadence {
    barrier_every: u64,
    durable_every: u64,
}

impl Cadence {
    fn of(f: &Flags) -> Result<Cadence, String> {
        Ok(Cadence { barrier_every: f.num("barrier-every", 50)?, durable_every: f.num("durable-every", 10)? })
    }
}

/// Writes the `OPENED` line of a fresh open and puts its mark in the block log.
fn opened(out: &mut WitnessOut, marks: &mut Marks, journal: &Journal) -> Result<(), String> {
    let info = journal.info();
    let m = marks.take();
    let kind = if info.opened_clean { "clean" } else { "crash" };
    out.line(&format!("OPENED {m} {} {kind}", info.generation.get()))?;
    marks.issue(m)
}

/// Where a workload writes: the witness and the block log's marks.
struct Out {
    witness: WitnessOut,
    marks: Marks,
    last_durable: Option<Position>,
}

/// Appends `record(seed, i)` for `i` in `range`, one at a time, with the witness lines. Returns the barriers made.
fn append_range(
    rt: &tokio::runtime::Runtime,
    journal: &Journal,
    out: &mut Out,
    seed: u64,
    range: std::ops::Range<u64>,
    cadence: &Cadence,
) -> Result<u64, String> {
    let mut barriers = 0u64;
    for i in range {
        let p =
            rt.block_on(journal.append(record(seed, i), class_of(seed, i))).map_err(|e| format!("append {i}: {e}"))?;
        out.witness.line(&format!("ACK {p} {i}"))?;
        if i % cadence.barrier_every == cadence.barrier_every - 1 {
            rt.block_on(journal.wait_durable(p)).map_err(|e| format!("barrier {p}: {e}"))?;
            let m = out.marks.take();
            out.witness.line(&format!("BARRIER {p} {m}"))?;
            out.marks.issue(m)?;
            barriers += 1;
        }
        if i % cadence.durable_every == 0 {
            durable_line(journal, out)?;
        }
    }
    Ok(barriers)
}

/// Writes a `DURABLE` line if the journal's published durable position moved.
fn durable_line(journal: &Journal, out: &mut Out) -> Result<(), String> {
    if let Some(d) = journal.durable()
        && Some(d) > out.last_durable
    {
        out.last_durable = Some(d);
        let m = out.marks.take();
        out.witness.line(&format!("DURABLE {d} {m}"))?;
        out.marks.issue(m)?;
    }
    Ok(())
}

fn workload_v1(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let seed = f.num("seed", 1)?;
    let records = f.num("records", 2_000)?;
    let cadence = Cadence::of(f)?;
    let reapable = support::reapable_mode();
    let mut out = Out {
        witness: WitnessOut::open(f.need("witness")?, f.has("direct"))?,
        marks: Marks { dm: f.get("mark").map(str::to_string), next: 0 },
        last_durable: None,
    };
    out.witness.line(&format!("SEED {seed}"))?;
    out.witness.line(&format!("REAPABLE {}", u8::from(reapable)))?;

    let rt = rt();
    let journal = Journal::open(&dir, options(reapable)).map_err(|e| format!("open: {e}"))?;
    opened(&mut out.witness, &mut out.marks, &journal)?;
    let info = journal.info();
    println!(
        "Q: workload start: seed {seed}, reapable {reapable}, fs_type {}, generation {}",
        info.fs_type.as_deref().unwrap_or("unknown"),
        info.generation.get()
    );
    let _ = std::io::stdout().flush();

    let barriers = append_range(&rt, &journal, &mut out, seed, 0..records, &cadence)?;
    let syncs = journal.info().syncs;
    out.witness.line("CLOSING")?;
    rt.block_on(journal.close()).map_err(|e| format!("close: {e}"))?;
    // The close returned, so its close mark is synced: from this mark on, the next open must be clean.
    let m = out.marks.take();
    out.witness.line(&format!("DONE {m}"))?;
    out.marks.issue(m)?;
    println!("Q: workload done: {records} records, {barriers} barriers, {syncs} syncs, {} marks", out.marks.next);
    Ok(())
}

/// `crash-open`: two `phase` children, each killed after its last append. The parent only starts them and reads
/// the witness between them (the mark numbers and the generation go on from there).
fn workload_crash_open(f: &Flags) -> Result<(), String> {
    if f.has("direct") {
        return Err("--direct is for the v1 workload only".into());
    }
    let dir = f.need("dir")?;
    let witness = f.need("witness")?;
    let seed = f.num("seed", 1)?;
    let records = f.num("records", 2_000)?;
    let reapable = support::reapable_mode();
    let mut out = WitnessOut::open(witness, false)?;
    out.line(&format!("SEED {seed}"))?;
    out.line(&format!("REAPABLE {}", u8::from(reapable)))?;
    drop(out);
    let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
    let half = records / 2;
    for (from, to) in [(0, half), (half, records)] {
        let ev = read_witness(witness)?;
        let mut cmd = Command::new(&exe);
        cmd.args(["phase", "--dir", dir, "--witness", witness])
            .args(["--seed", &seed.to_string(), "--from", &from.to_string(), "--to", &to.to_string()])
            .args(["--first-mark", &(ev.max_mark() + 1).to_string()])
            .args(["--barrier-every", &f.num("barrier-every", 50)?.to_string()])
            .args(["--durable-every", &f.num("durable-every", 10)?.to_string()]);
        if let Some(dm) = f.get("mark") {
            cmd.args(["--mark", dm]);
        }
        if let Some(g) = ev.last_generation() {
            cmd.args(["--after-generation", &g.to_string()]);
        }
        let status = cmd.status().map_err(|e| format!("start phase {from}..{to}: {e}"))?;
        if status.signal() != Some(libc::SIGKILL) {
            return Err(format!("phase {from}..{to} ended with {status}, not with its own SIGKILL"));
        }
    }
    let ev = read_witness(witness)?;
    let opens: Vec<String> = ev
        .events
        .iter()
        .filter_map(|e| match e {
            Ev::Opened { generation: Some(g), clean: Some(c), .. } => {
                Some(format!("g{g} {}", if *c { "clean" } else { "crash" }))
            }
            _ => None,
        })
        .collect();
    println!(
        "Q: workload done: crash-open, {records} records, {} barriers, opens [{}], {} marks",
        ev.events.iter().filter(|e| matches!(e, Ev::Barrier(..))).count(),
        opens.join(", "),
        ev.max_mark()
    );
    Ok(())
}

/// One child of `crash-open`: open, check the generation rule, append `from..to`, write `KILL`, kill itself.
fn phase(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let seed = f.num("seed", 1)?;
    let from = f.num("from", 0)?;
    let to = f.num("to", 0)?;
    let cadence = Cadence::of(f)?;
    let reapable = support::reapable_mode();
    let mut out = Out {
        witness: WitnessOut::append(f.need("witness")?)?,
        marks: Marks { dm: f.get("mark").map(str::to_string), next: f.num("first-mark", 1)?.saturating_sub(1) },
        last_durable: None,
    };
    let rt = rt();
    let journal = Journal::open(&dir, options(reapable)).map_err(|e| format!("open: {e}"))?;
    let info = journal.info();
    let generation = info.generation.get();
    let kind = if info.opened_clean { "clean" } else { "crash" };
    if let Some(after) = f.get("after-generation") {
        let after: u64 = after.parse().map_err(|_| format!("--after-generation: not a number: {after}"))?;
        if info.opened_clean || generation <= after {
            return Err(format!(
                "generation rule: the open after a kill was a {kind} open with generation {generation}; a crash \
                 open with a generation above {after} was expected"
            ));
        }
    }
    opened(&mut out.witness, &mut out.marks, &journal)?;
    println!(
        "Q: phase start: records {from}..{to}, seed {seed}, reapable {reapable}, fs_type {}, {kind} open, \
         generation {generation}",
        info.fs_type.as_deref().unwrap_or("unknown"),
    );
    // What the open certified: recovery syncs everything it keeps before open returns.
    durable_line(&journal, &mut out)?;
    let barriers = append_range(&rt, &journal, &mut out, seed, from..to, &cadence)?;
    out.witness.line("KILL")?;
    println!(
        "Q: phase done: {} records, {barriers} barriers, {} syncs; killing itself",
        to - from,
        journal.info().syncs
    );
    let _ = std::io::stdout().flush();
    // A process kill: no close, no destructors; what reached the page cache stays.
    let _ = Command::new("kill").args(["-KILL", &std::process::id().to_string()]).status();
    std::thread::sleep(Duration::from_secs(10));
    Err("the phase was not killed".into())
}

/// One witness line, in file order.
enum Ev {
    /// The journal was opened; `generation` and `clean` are absent in witnesses older than v0.2.
    Opened {
        mark: u64,
        generation: Option<u64>,
        clean: Option<bool>,
    },
    Ack(Position, u64),
    Barrier(Position, u64),
    Durable(Position, u64),
    /// A clean close begins.
    Closing,
    /// The process kills itself after this line.
    Kill,
    /// The clean close returned; its mark (absent in witnesses older than v0.2) follows the synced close mark.
    Done(Option<u64>),
}

/// The witness as the workload wrote it.
#[derive(Default)]
struct Events {
    seed: u64,
    reapable: bool,
    events: Vec<Ev>,
}

impl Events {
    fn max_mark(&self) -> u64 {
        self.events
            .iter()
            .filter_map(|e| match e {
                Ev::Opened { mark, .. } | Ev::Barrier(_, mark) | Ev::Durable(_, mark) | Ev::Done(Some(mark)) => {
                    Some(*mark)
                }
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }
    fn last_generation(&self) -> Option<u64> {
        self.events.iter().rev().find_map(|e| match e {
            Ev::Opened { generation, .. } => *generation,
            _ => None,
        })
    }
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
                Some("OPENED") => {
                    let mark = num(w.next())?;
                    let generation = w.next().map(|g| num(Some(g))).transpose()?;
                    let clean = match w.next() {
                        None => None,
                        Some("clean") => Some(true),
                        Some("crash") => Some(false),
                        Some(k) => return Err(format!("unknown open kind {k}")),
                    };
                    ev.events.push(Ev::Opened { mark, generation, clean });
                }
                Some("ACK") => ev.events.push(Ev::Ack(pos(w.next())?, num(w.next())?)),
                Some("BARRIER") => ev.events.push(Ev::Barrier(pos(w.next())?, num(w.next())?)),
                Some("DURABLE") => ev.events.push(Ev::Durable(pos(w.next())?, num(w.next())?)),
                Some("CLOSING") => ev.events.push(Ev::Closing),
                Some("KILL") => ev.events.push(Ev::Kill),
                Some("DONE") => ev.events.push(Ev::Done(w.next().map(|m| num(Some(m))).transpose()?)),
                Some("TRIM") => return Err(format!("a TRIM line {NEEDS_GATE_3}")),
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

/// The witness at a point, and what the generation rule needs from it.
struct Point {
    witness: Witness,
    /// The highest durable position whose mark is reached.
    durable: Option<Position>,
    /// Barriers whose mark is reached.
    required: usize,
    /// Some open's mark is reached.
    opened: bool,
    /// The generation of the last open whose mark is reached, if the witness says.
    last_generation: Option<u64>,
    /// A clean close began after the last reached open (anywhere later in the witness, reached or not). Only then
    /// may the state on disk be clean: a close mark can be on disk before the line after it is marked.
    may_be_clean: bool,
    /// The mark after the last clean close's return is reached, and no later open's: the state must be clean.
    closed: bool,
}

/// Everything acknowledged up to the first open whose mark is not reached (no append after it can be on disk), and
/// the barriers and durable positions whose mark is at or below `upto`. Before the journal's first open was marked,
/// nothing was appended yet.
fn witness_at(ev: &Events, upto: Option<u64>) -> Point {
    let reached = |m: u64| upto.is_none_or(|u| m <= u);
    let mut point = Point {
        witness: Witness::new(),
        durable: None,
        required: 0,
        opened: false,
        last_generation: None,
        may_be_clean: false,
        closed: false,
    };
    // An append that was started but not acknowledged may be on disk: after an open or an ACK, until the next
    // close, kill or the end of the witness.
    let mut inflight = false;
    let mut next_index = 0u64;
    let mut last_open = None;
    for (k, e) in ev.events.iter().enumerate() {
        match e {
            Ev::Opened { mark, generation, .. } => {
                if !reached(*mark) {
                    break;
                }
                point.opened = true;
                point.closed = false;
                point.last_generation = *generation;
                last_open = Some(k);
                inflight = true;
            }
            Ev::Ack(p, i) => {
                point.witness.acked(*p, *i);
                next_index = i + 1;
                inflight = true;
            }
            Ev::Barrier(p, m) => {
                if reached(*m) {
                    point.witness.barrier(*p);
                    point.required += 1;
                }
            }
            Ev::Durable(p, m) => {
                if reached(*m) {
                    point.durable = point.durable.max(Some(*p));
                }
            }
            Ev::Closing | Ev::Kill => inflight = false,
            Ev::Done(mark) => {
                inflight = false;
                point.closed = mark.is_some_and(reached);
            }
        }
    }
    if let Some(k) = last_open {
        point.may_be_clean = ev.events[k + 1..].iter().any(|e| matches!(e, Ev::Closing | Ev::Done(_)));
    }
    if point.opened && inflight {
        point.witness.inflight(next_index);
    }
    point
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
    let mut point = witness_at(&ev, upto);
    let mut w = std::mem::take(&mut point.witness);
    let acked = w.acked_count();
    let opts = options(ev.reapable);
    let real = TestEnv::real(FailPoints::new());
    let rt = rt();

    let mut opens = Vec::new();
    let mut present = 0;
    let mut previous: Option<u64> = None;
    for round in 1..=2 {
        let durable_before = if round == 1 { point.durable } else { None };
        let journal = Journal::open(&dir, opts.clone()).map_err(|e| format!("open (recovery {round}): {e}"))?;
        let info = journal.info();
        let generation = info.generation;
        let clean = info.opened_clean;
        let mut problems = generation_rule(clean, generation.get(), previous, &point);
        let scan = Scan::of(&*real.storage, &dir).map_err(|e| format!("scan (recovery {round}): {e}"))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
        let survivors = if clean {
            // A clean open writes no `GenerationStart`; no frame may carry a later generation.
            let above = scan.frames.iter().filter(|f| f.generation > generation.get()).count();
            if above > 0 {
                problems
                    .push(format!("{above} frames carry a generation above the kept generation {}", generation.get()));
            }
            w.check_survivors(ev.seed, &scan, durable_before)
        } else {
            w.check(ev.seed, &scan, durable_before, generation)
        };
        if let Err(e) = survivors.and_then(|()| read_back(&journal, &scan, now)) {
            problems.push(e);
        }
        let closed = rt.block_on(journal.close());
        if !problems.is_empty() {
            return Err(format!("recovery {round}: {}", problems.join("; ")));
        }
        closed.map_err(|e| format!("close (recovery {round}): {e}"))?;
        present = scan.frames.iter().filter(|f| matches!(f.kind, ScannedKind::Record | ScannedKind::ReapRef)).count();
        w.settle(ev.seed, &scan);
        opens.push(format!("g{} {}", generation.get(), if clean { "clean" } else { "crash" }));
        previous = Some(generation.get());
    }
    println!(
        "CHECK ok: {acked} acknowledged, {present} records present, {} barriers and durable up to {} required, \
         opens [{}]",
        point.required,
        point.durable.map_or("none".into(), |p| p.to_string()),
        opens.join(", ")
    );
    Ok(())
}

/// The generation rule for one of the checker's opens. The first opens what the workload left at the point; the
/// second (`previous` set) opens what the first closed cleanly, so it must be a clean open that keeps its
/// generation.
fn generation_rule(clean: bool, generation: u64, previous: Option<u64>, point: &Point) -> Vec<String> {
    let kind = if clean { "clean" } else { "crash" };
    let problem = if let Some(prev) = previous {
        (!clean || generation != prev).then(|| {
            format!(
                "the open after the checker's clean close was a {kind} open with generation {generation}; a clean \
                 open keeping generation {prev} was expected"
            )
        })
    } else if !clean && point.closed {
        Some(format!(
            "a crash open (generation {generation}) at a point after a clean close returned; a clean open was \
             expected"
        ))
    } else if clean && !point.opened {
        Some(format!("a clean open (generation {generation}) of a journal the workload had not opened"))
    } else if clean && !point.may_be_clean {
        Some(format!(
            "a clean open (generation {generation}), but no clean close began after the last open the point reached"
        ))
    } else {
        match point.last_generation {
            Some(g) if clean && g != generation => Some(format!(
                "a clean open with generation {generation}; the last open the point reached had generation {g}"
            )),
            Some(g) if !clean && generation <= g => Some(format!(
                "a crash open with generation {generation}, not above generation {g} of the last open the point \
                 reached"
            )),
            _ => None,
        }
    };
    problem.map(|p| format!("generation rule: {p}")).into_iter().collect()
}

/// Fills the filesystem that holds `path` with a new file until `ENOSPC`, in shrinking chunks. Returns its size.
fn fill(path: &Path) -> Result<u64, String> {
    let mut f = File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?;
    let chunk = vec![0xa5u8; MIB];
    let mut total = 0u64;
    for size in [MIB, 64 * KIB, 4 * KIB] {
        loop {
            match f.write(&chunk[..size]) {
                Ok(0) => break,
                Ok(n) => total += n as u64,
                Err(e) if e.raw_os_error() == Some(libc::ENOSPC) => break,
                Err(e) => return Err(format!("fill {}: {e}", path.display())),
            }
        }
    }
    // The sync may itself report ENOSPC; the file is as full as it gets either way.
    let _ = f.sync_all();
    Ok(total)
}

/// The btrfs `ENOSPC` probe (spec 16.2): see the file comment.
fn enospc(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let filler = PathBuf::from(f.need("filler")?);
    let seed = f.num("seed", 21)?;
    let mut opts = options(false);
    // One segment holds every append of the probe, so no rollover asks the preparer for a spare on a full disk.
    opts.segment_size = 8 * MIB as u64;
    let rt = rt();
    let mut w = Witness::new();
    let mut problems = Vec::new();
    // Small records only: `record` makes every 50th index a large one.
    let mut i = 0u64;
    let mut next = || loop {
        i += 1;
        if i % 50 != 49 {
            return i;
        }
    };

    let journal = Journal::open(&dir, opts.clone()).map_err(|e| format!("open: {e}"))?;
    println!(
        "Q: probe: fs_type {}, generation {}",
        journal.info().fs_type.as_deref().unwrap_or("unknown"),
        journal.info().generation.get()
    );
    let start = Instant::now();
    while journal.info().main_spares_ready == 0 {
        if start.elapsed() > Duration::from_secs(120) {
            return Err("no main spare was ready after 120 s".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut last = None;
    for _ in 0..20 {
        let k = next();
        let p = rt.block_on(journal.append(record(seed, k), Class::Durable)).map_err(|e| format!("append {k}: {e}"))?;
        w.acked(p, k);
        last = Some(p);
    }
    if let Some(p) = last {
        rt.block_on(journal.wait_durable(p)).map_err(|e| format!("barrier {p}: {e}"))?;
        w.barrier(p);
    }
    let filled = fill(&filler)?;
    println!("Q: probe: {} spares ready; the filler took {} MiB", journal.info().main_spares_ready, filled >> 20);

    // Overwrite the segment's pre-filled zeros until the journal fails; a barrier every 4 appends brings out an
    // error that only the sync sees.
    let limit = opts.segment_size * 3 / 4;
    let mut bytes = 0u64;
    let mut n = 0u64;
    let mut failure: Option<(String, Error)> = None;
    while bytes < limit {
        let k = next();
        let rec = record(seed, k);
        let len = rec.len() as u64;
        match rt.block_on(journal.append(rec, Class::Durable)) {
            Ok(p) => {
                w.acked(p, k);
                bytes += len;
                n += 1;
                if n.is_multiple_of(4) {
                    match rt.block_on(journal.wait_durable(p)) {
                        Ok(()) => w.barrier(p),
                        Err(e) => {
                            failure = Some((format!("the barrier on {p}"), e));
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                w.inflight(k);
                failure = Some((format!("append {k}"), e));
                break;
            }
        }
    }
    match &failure {
        None => problems.push(format!("no error after {n} appends ({} KiB) on the full filesystem", bytes >> 10)),
        Some((what, e)) => {
            println!("Q: probe: {what} failed after {n} appends ({} KiB) on the full filesystem: {e}", bytes >> 10);
            if !e.is_failed() {
                problems.push(format!("{what} returned {e:?}, not Failed"));
            }
            // Sticky: the next append is refused the same way.
            let k = next();
            match rt.block_on(journal.append(record(seed, k), Class::Durable)) {
                Ok(p) => {
                    w.acked(p, k);
                    problems.push(format!("an append after the failure was accepted at {p}"));
                }
                Err(e) if e.is_failed() => println!("Q: probe: the next append: {e}"),
                Err(e) => problems.push(format!("the next append returned {e:?}, not Failed")),
            }
        }
    }
    let closed = rt.block_on(journal.close());
    println!("Q: probe: close: {}", closed.map_or_else(|e| e.to_string(), |()| "ok".into()));

    std::fs::remove_file(&filler).map_err(|e| format!("remove {}: {e}", filler.display()))?;
    let _ = Command::new("sync").status();
    let real = TestEnv::real(FailPoints::new());
    match Journal::open(&dir, opts) {
        Err(e) => problems.push(format!("reopen after the filler was deleted: {e}")),
        Ok(journal) => {
            let info = journal.info();
            let scan = Scan::of(&*real.storage, &dir).map_err(|e| format!("scan: {e}"))?;
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
            let checked = if info.opened_clean {
                problems.push("the reopen after a failure was a clean open".into());
                w.check_survivors(seed, &scan, None)
            } else {
                w.check(seed, &scan, None, info.generation)
            };
            if let Err(e) = checked.and_then(|()| read_back(&journal, &scan, now)) {
                problems.push(format!("after the reopen: {e}"));
            }
            let k = next();
            if let Err(e) = rt.block_on(journal.append_durable(record(seed, k), Class::Durable)) {
                problems.push(format!("a barrier append after the reopen: {e}"));
            }
            println!(
                "Q: probe: reopened as generation {}, {} acknowledged, {} barriers",
                info.generation.get(),
                w.acked_count(),
                w.barrier_count()
            );
            if let Err(e) = rt.block_on(journal.close()) {
                problems.push(format!("close after the reopen: {e}"));
            }
        }
    }
    if problems.is_empty() {
        println!("PROBE ok: the full filesystem failed the journal, which reopened once space was freed");
        Ok(())
    } else {
        Err(format!("probe: {}", problems.join("; ")))
    }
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
        eprintln!("usage: dlog-qualify workload|check|enospc|latency [flags]");
        return ExitCode::from(2);
    };
    let flags = Flags::parse(&args[1..]);
    let r = match cmd.as_str() {
        "workload" => workload(&flags),
        "phase" => phase(&flags),
        "check" => check(&flags),
        "enospc" => enospc(&flags),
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
