//! The guest side of the filesystem qualification (`qualify/README.md`): crash workloads that keep a witness off
//! the journal's device, the checker that compares a journal with that witness, the btrfs `ENOSPC` probe and an
//! append latency probe.
//!
//! - `workload [--kind K] --dir D --witness W --seed S --records N [--direct] [--mark DM_NAME]` appends
//!   `record(S, i)` one at a time, as `crash_process` does, and writes `OPENING`, `OPENED`, `ACK`, `BARRIER`,
//!   `DURABLE`, `TRIM` and `TRIMMED` lines to `W`. `--direct` writes each line with `O_DIRECT` to a raw block device
//!   before the next append, so the line survives a kill of the whole virtual machine. `--mark` issues a
//!   `dm-log-writes` mark with each line that carries a number, which places it in the block log; the checker then
//!   knows which flush points come after it. `OPENING` and `TRIM` are marked before their call starts, the others
//!   after their call returned. The kinds (spec 16.2):
//!   - `v1` (the default): one open, the appends with barriers, a clean close (`CLOSING`, then `DONE`).
//!   - `crash-open`: appends, kill, a crash open, more appends with barriers, kill. Each half runs in a child
//!     process (`phase`) that kills itself with `SIGKILL` after its last append (`KILL`). The second open must be a
//!     crash open with a higher generation.
//!   - `trim-clean`: appends with barriers, a `trim_before`, clean close, clean open, more appends with barriers,
//!     kill. The first half runs in a child that closes cleanly; the second in a child that must open clean with the
//!     same generation and kills itself after its last append.
//! - `check --dir D --witness W [--upto-mark M]` opens the journal, checks the witness rules of spec 16, the trim
//!   rule and the generation rule, and reads every record back; then it closes, opens again and checks again. With
//!   `--upto-mark M`, only the events whose mark is at or below `M` must be on disk (the journal is a replayed flush
//!   point). Without it, all of them must be (a crash at the end of the witness).
//! - `enospc --dir D --filler F` is the btrfs probe of spec 16.2: with spares ready, fill the filesystem with `F`,
//!   append until the journal fails, check that the failure is `Failed` and sticky, delete `F`, reopen and check.
//! - `latency --dir D --seconds S --label L` appends small records with a short pause, plus one 200 KiB record in
//!   100, and prints the append latency distribution.
//!
//! The generation rule: a clean open keeps the generation of the open before it; a crash open starts a generation
//! higher than every one before it. After the checker's own clean close, the next open must be clean, and so must
//! the first open at a point after a clean close returned, unless a later open had begun (its `OPENING` mark).
//!
//! The trim rule (gate 3): a record, barrier-confirmed or certified, may be absent only below a floor a trim call
//! could have set: below the call's target, issued before the call, and below every record left. A call whose `TRIM`
//! mark the point does not reach wrote nothing yet. A call whose `TRIMMED` mark it reaches completed: its unlinks are
//! durable, and nothing below the `first_kept` it returned may be left. Otherwise the call was cut and may have
//! dropped what its target allows, or nothing. The main segment files must also run without a gap from the floor the
//! open reports (`support::main_ids_check`).
//!
//! The witness rules are the crash tests' own (`crates/durable-log/tests/support/mod.rs`), included by path: the trim
//! rule is `Witness::trim_called` and `Witness::trim_returned`, as `crash_sim` uses them.

#[path = "../../../../crates/durable-log/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use durable_log::testing::ScannedKind;
use durable_log::{Class, Error, FailPoints, Journal, Options, Position, TestEnv};
use support::{KIB, MIB, Scan, TrimTarget, Witness, class_of, main_ids_check, read_back, record};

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
        k @ ("crash-open" | "trim-clean") => workload_phases(f, k),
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

/// Where a workload writes: the witness and the block log's marks.
struct Out {
    witness: WitnessOut,
    marks: Marks,
    last_durable: Option<Position>,
    /// Every position this process acknowledged, by record index.
    acks: BTreeMap<u64, Position>,
}

impl Out {
    fn new(witness: WitnessOut, dm: Option<&str>, first_mark: u64) -> Out {
        let marks = Marks { dm: dm.map(str::to_string), next: first_mark.saturating_sub(1) };
        Out { witness, marks, last_durable: None, acks: BTreeMap::new() }
    }

    /// Writes the line `text(m)` with the next mark number `m`, then puts the mark in the block log.
    fn marked(&mut self, text: impl FnOnce(u64) -> String) -> Result<(), String> {
        let m = self.marks.take();
        self.witness.line(&text(m))?;
        self.marks.issue(m)
    }
}

/// Opens the journal between an `OPENING` mark (before any write of the open) and an `OPENED` line, which the
/// caller writes with `opened` once it has checked the open.
fn open_marked(dir: &Path, reapable: bool, out: &mut Out) -> Result<Journal, String> {
    out.marked(|m| format!("OPENING {m}"))?;
    Journal::open(dir, options(reapable)).map_err(|e| format!("open: {e}"))
}

/// Writes the `OPENED` line of an open, with its generation and kind, and puts its mark in the block log.
fn opened(out: &mut Out, journal: &Journal) -> Result<(), String> {
    let info = journal.info();
    let kind = if info.opened_clean { "clean" } else { "crash" };
    out.marked(|m| format!("OPENED {m} {} {kind}", info.generation.get()))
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
        out.acks.insert(i, p);
        if i % cadence.barrier_every == cadence.barrier_every - 1 {
            rt.block_on(journal.wait_durable(p)).map_err(|e| format!("barrier {p}: {e}"))?;
            out.marked(|m| format!("BARRIER {p} {m}"))?;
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
        out.marked(|m| format!("DURABLE {d} {m}"))?;
    }
    Ok(())
}

/// A clean close: `CLOSING`, the close, then `DONE` with its mark. The close returned, so its close mark is synced:
/// from the `DONE` mark on, the next open must be clean.
fn close_marked(rt: &tokio::runtime::Runtime, journal: Journal, out: &mut Out) -> Result<(), String> {
    out.witness.line("CLOSING")?;
    rt.block_on(journal.close()).map_err(|e| format!("close: {e}"))?;
    out.marked(|m| format!("DONE {m}"))
}

/// `trim_before` the position of record `k`, after a barrier on the last record so the segments below it are
/// certified and can go. Fails if the trim removed no segment: the workload would not test a trim.
fn trim_step(rt: &tokio::runtime::Runtime, journal: &Journal, out: &mut Out, k: u64) -> Result<(), String> {
    let target = *out.acks.get(&k).ok_or(format!("--trim-record {k}: not a record of this phase"))?;
    let (_, &last) = out.acks.last_key_value().expect("the trim record was acknowledged");
    rt.block_on(journal.wait_durable(last)).map_err(|e| format!("barrier {last}: {e}"))?;
    out.marked(|m| format!("BARRIER {last} {m}"))?;
    durable_line(journal, out)?;
    // Marked before the call: a point that does not reach this mark holds no write of the trim.
    out.marked(|m| format!("TRIM {target} {m}"))?;
    let report = journal.trim_before(target).map_err(|e| format!("trim_before({target}): {e}"))?;
    let kept = report.first_kept.map_or("none".to_string(), |p| p.to_string());
    out.marked(|m| format!("TRIMMED {kept} {m}"))?;
    println!(
        "Q: trim before {target} (record {k}): {} segments removed, {} KiB freed, first_kept {kept}",
        report.segments_removed,
        report.bytes_freed >> 10
    );
    if report.segments_removed == 0 {
        return Err(format!("trim_before({target}) removed no segment; the workload does not test a trim"));
    }
    Ok(())
}

fn workload_v1(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let seed = f.num("seed", 1)?;
    let records = f.num("records", 2_000)?;
    let cadence = Cadence::of(f)?;
    let reapable = support::reapable_mode();
    let mut out = Out::new(WitnessOut::open(f.need("witness")?, f.has("direct"))?, f.get("mark"), 1);
    out.witness.line(&format!("SEED {seed}"))?;
    out.witness.line(&format!("REAPABLE {}", u8::from(reapable)))?;

    let rt = rt();
    let journal = open_marked(&dir, reapable, &mut out)?;
    opened(&mut out, &journal)?;
    let info = journal.info();
    println!(
        "Q: workload start: seed {seed}, reapable {reapable}, fs_type {}, generation {}",
        info.fs_type.as_deref().unwrap_or("unknown"),
        info.generation.get()
    );
    let _ = std::io::stdout().flush();

    let barriers = append_range(&rt, &journal, &mut out, seed, 0..records, &cadence)?;
    let syncs = journal.info().syncs;
    close_marked(&rt, journal, &mut out)?;
    println!("Q: workload done: {records} records, {barriers} barriers, {syncs} syncs, {} marks", out.marks.next);
    Ok(())
}

/// How a phase child ends.
#[derive(Clone, Copy, PartialEq)]
enum End {
    /// `KILL`, then `SIGKILL` to itself.
    Kill,
    /// A clean close (`CLOSING`, `DONE`); the child exits 0.
    Close,
}

/// `crash-open` and `trim-clean`: two `phase` children. The parent only starts them and reads the witness between
/// them (the mark numbers and the generation go on from there).
/// - `crash-open`: records `0..N/2`, kill; a crash open, records `N/2..N`, kill.
/// - `trim-clean`: records `0..N/2`, `trim_before` the position of record `3N/8`, clean close; a clean open,
///   records `N/2..N`, kill.
fn workload_phases(f: &Flags, kind: &str) -> Result<(), String> {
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
    let trim = kind == "trim-clean";
    let phases: [(u64, u64, Vec<String>, End); 2] = [
        (
            0,
            half,
            if trim { vec!["--trim-record".into(), (records * 3 / 8).to_string()] } else { vec![] },
            if trim { End::Close } else { End::Kill },
        ),
        (half, records, vec!["--expect".into(), (if trim { "clean" } else { "crash" }).into()], End::Kill),
    ];
    for (from, to, extra, end) in phases {
        let ev = read_witness(witness)?;
        let mut cmd = Command::new(&exe);
        cmd.args(["phase", "--dir", dir, "--witness", witness])
            .args(["--seed", &seed.to_string(), "--from", &from.to_string(), "--to", &to.to_string()])
            .args(["--first-mark", &(ev.max_mark() + 1).to_string()])
            .args(["--barrier-every", &f.num("barrier-every", 50)?.to_string()])
            .args(["--durable-every", &f.num("durable-every", 10)?.to_string()])
            .args(["--end", if end == End::Kill { "kill" } else { "close" }])
            .args(&extra);
        if let Some(dm) = f.get("mark") {
            cmd.args(["--mark", dm]);
        }
        if let Some(g) = ev.last_generation() {
            cmd.args(["--after-generation", &g.to_string()]);
        }
        let status = cmd.status().map_err(|e| format!("start phase {from}..{to}: {e}"))?;
        let ended_as_planned = match end {
            End::Kill => status.signal() == Some(libc::SIGKILL),
            End::Close => status.success(),
        };
        if !ended_as_planned {
            let planned = if end == End::Kill { "its own SIGKILL" } else { "exit 0 after a clean close" };
            return Err(format!("phase {from}..{to} ended with {status}, not with {planned}"));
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
        "Q: workload done: {kind}, {records} records, {} barriers, {} trims, opens [{}], {} marks",
        ev.events.iter().filter(|e| matches!(e, Ev::Barrier(..))).count(),
        ev.events.iter().filter(|e| matches!(e, Ev::Trimmed(..))).count(),
        opens.join(", "),
        ev.max_mark()
    );
    Ok(())
}

/// One child of `workload_phases`: open, check the generation rule against the previous phase (`--expect crash`: a
/// crash open with a higher generation; `--expect clean`: a clean open that keeps it), append `from..to`, trim if
/// `--trim-record` says so, then end as `--end` says: `kill` (write `KILL`, kill itself) or `close`.
fn phase(f: &Flags) -> Result<(), String> {
    let dir = PathBuf::from(f.need("dir")?);
    let seed = f.num("seed", 1)?;
    let from = f.num("from", 0)?;
    let to = f.num("to", 0)?;
    let cadence = Cadence::of(f)?;
    let reapable = support::reapable_mode();
    let end = match f.get("end").unwrap_or("kill") {
        "kill" => End::Kill,
        "close" => End::Close,
        e => return Err(format!("--end: {e} is neither kill nor close")),
    };
    let mut out = Out::new(WitnessOut::append(f.need("witness")?)?, f.get("mark"), f.num("first-mark", 1)?);
    let rt = rt();
    let journal = open_marked(&dir, reapable, &mut out)?;
    let info = journal.info();
    let generation = info.generation.get();
    let kind = if info.opened_clean { "clean" } else { "crash" };
    if let Some(after) = f.get("after-generation") {
        let after: u64 = after.parse().map_err(|_| format!("--after-generation: not a number: {after}"))?;
        let expected = match f.get("expect").unwrap_or("crash") {
            "crash" if info.opened_clean || generation <= after => {
                Some(format!("a crash open with a generation above {after}"))
            }
            "clean" if !info.opened_clean || generation != after => {
                Some(format!("a clean open keeping generation {after}"))
            }
            "crash" | "clean" => None,
            e => return Err(format!("--expect: {e} is neither crash nor clean")),
        };
        if let Some(expected) = expected {
            return Err(format!(
                "generation rule: the open after the previous phase was a {kind} open with generation {generation}; \
                 {expected} was expected"
            ));
        }
    }
    opened(&mut out, &journal)?;
    println!(
        "Q: phase start: records {from}..{to}, seed {seed}, reapable {reapable}, fs_type {}, {kind} open, \
         generation {generation}",
        info.fs_type.as_deref().unwrap_or("unknown"),
    );
    // What the open certified: recovery syncs everything it keeps before open returns.
    durable_line(&journal, &mut out)?;
    let barriers = append_range(&rt, &journal, &mut out, seed, from..to, &cadence)?;
    if let Some(k) = f.get("trim-record") {
        let k = k.parse().map_err(|_| format!("--trim-record: not a number: {k}"))?;
        trim_step(&rt, &journal, &mut out, k)?;
    }
    let syncs = journal.info().syncs;
    if end == End::Close {
        close_marked(&rt, journal, &mut out)?;
        println!("Q: phase done: {} records, {barriers} barriers, {syncs} syncs; closed", to - from);
        return Ok(());
    }
    out.witness.line("KILL")?;
    println!("Q: phase done: {} records, {barriers} barriers, {syncs} syncs; killing itself", to - from);
    let _ = std::io::stdout().flush();
    // A process kill: no close, no destructors; what reached the page cache stays.
    let _ = Command::new("kill").args(["-KILL", &std::process::id().to_string()]).status();
    std::thread::sleep(Duration::from_secs(10));
    Err("the phase was not killed".into())
}

/// One witness line, in file order.
enum Ev {
    /// An open is about to start; its mark comes before any write of the open. Absent in witnesses older than v0.2.
    Opening(u64),
    /// The journal was opened; `generation` and `clean` are absent in witnesses older than v0.2.
    Opened {
        mark: u64,
        generation: Option<u64>,
        clean: Option<bool>,
    },
    Ack(Position, u64),
    Barrier(Position, u64),
    Durable(Position, u64),
    /// `trim_before(target)` is about to start; its mark comes before any write of the trim.
    Trim(Position, u64),
    /// The last trim call returned `Ok` with this `first_kept`.
    Trimmed(Option<Position>, u64),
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
                Ev::Opening(mark)
                | Ev::Opened { mark, .. }
                | Ev::Barrier(_, mark)
                | Ev::Durable(_, mark)
                | Ev::Trim(_, mark)
                | Ev::Trimmed(_, mark)
                | Ev::Done(Some(mark)) => Some(*mark),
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
                Some("OPENING") => ev.events.push(Ev::Opening(num(w.next())?)),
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
                Some("TRIM") => ev.events.push(Ev::Trim(pos(w.next())?, num(w.next())?)),
                Some("TRIMMED") => {
                    let first_kept = match w.next() {
                        Some("none") => None,
                        p => Some(pos(p)?),
                    };
                    ev.events.push(Ev::Trimmed(first_kept, num(w.next())?));
                }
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
    /// The mark after the last clean close's return is reached, and no later open had begun (its `OPENING` mark or,
    /// in older witnesses, its `OPENED` mark): the state must be clean.
    closed: bool,
}

/// Everything acknowledged up to the first open whose mark is not reached (no append after it can be on disk), and
/// the barriers and durable positions whose mark is at or below `upto`. Before the journal's first open was marked,
/// nothing was appended yet. Trim calls go to the witness as `crash_sim` gives them: called once the `TRIM` mark is
/// reached (before it, the call wrote nothing), completed once the `TRIMMED` mark is.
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
    let mut trim = None;
    for (k, e) in ev.events.iter().enumerate() {
        match e {
            Ev::Opening(mark) => {
                if reached(*mark) {
                    point.closed = false;
                }
            }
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
            Ev::Trim(target, m) => {
                trim = reached(*m).then(|| point.witness.trim_called(TrimTarget::Before(*target)));
            }
            Ev::Trimmed(first_kept, m) => {
                if let Some(id) = trim.take()
                    && reached(*m)
                {
                    point.witness.trim_returned(id, Ok(*first_kept));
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
    let upto = match f.get("upto-mark") {
        Some(m) => Some(upto_mark(m)?),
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
        // R10: the open removed every trim leftover, and no main segment above its floor is missing.
        if let Err(e) = main_ids_check(&*real.storage, &dir, info.first_kept) {
            problems.push(e);
        }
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
        let floor = info.first_kept.map_or("none".to_string(), |p| p.to_string());
        opens.push(format!("g{} {} first_kept {floor}", generation.get(), if clean { "clean" } else { "crash" }));
        previous = Some(generation.get());
    }
    let trims = if w.trim_count() == 0 {
        String::new()
    } else {
        format!(", trims {} called {} completed", w.trim_count(), w.trims_completed())
    };
    println!(
        "CHECK ok: {acked} acknowledged, {present} records present, {} barriers and durable up to {} required{trims}, \
         opens [{}]",
        point.required,
        point.durable.map_or("none".into(), |p| p.to_string()),
        opens.join(", ")
    );
    Ok(())
}

/// The number of a `--upto-mark` value. The workload's marks are named `m<number>`. An empty value (no mark seen yet)
/// and `mkfs` (the replay scripts' mark before the workload starts) mean mark 0. Any other value is an error: a
/// point checked against the wrong mark would pass or fail for the wrong reason.
fn upto_mark(m: &str) -> Result<u64, String> {
    if m.is_empty() || m == "mkfs" {
        return Ok(0);
    }
    m.strip_prefix('m').and_then(|n| n.parse().ok()).ok_or(format!("--upto-mark: not a mark of the workload: {m:?}"))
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
            "a crash open (generation {generation}) at a point after a clean close returned and before any later \
             open began; a clean open was expected"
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

/// Self-tests of the checker's trim rule on a real journal in a temporary directory: a trim that completed passes;
/// the same disk checked at a point before the trim's `TRIM` mark (segments gone, no witness of a trim call, as when
/// a trim unlinks before its marker reaches the disk) fails.
#[cfg(test)]
mod tests {
    use super::*;

    const RECORDS: u64 = 1_000;

    /// A fresh directory under the system temporary directory; removed by `Drop`.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> TempDir {
            let path = std::env::temp_dir().join(format!("dlog-qualify-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).expect("create the test directory");
            TempDir(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Runs the first phase of `trim-clean` in this process: records `0..RECORDS`, a trim before record
    /// `3 * RECORDS / 4`, a clean close. Returns the journal directory, the witness path and the `TRIM` mark.
    fn trimmed_journal(tmp: &TempDir) -> (String, String, u64) {
        let dir = tmp.0.join("j");
        let witness = tmp.0.join("witness").to_str().expect("a UTF-8 path").to_string();
        let seed = 7;
        let mut out = Out::new(WitnessOut::open(&witness, false).unwrap(), None, 1);
        out.witness.line(&format!("SEED {seed}")).unwrap();
        out.witness.line("REAPABLE 0").unwrap();
        let rt = rt();
        let journal = open_marked(&dir, false, &mut out).unwrap();
        opened(&mut out, &journal).unwrap();
        let cadence = Cadence { barrier_every: 50, durable_every: 10 };
        append_range(&rt, &journal, &mut out, seed, 0..RECORDS, &cadence).unwrap();
        trim_step(&rt, &journal, &mut out, RECORDS * 3 / 4).unwrap();
        close_marked(&rt, journal, &mut out).unwrap();
        let ev = read_witness(&witness).unwrap();
        let mark = ev.events.iter().find_map(|e| if let Ev::Trim(_, m) = e { Some(*m) } else { None });
        (dir.to_str().expect("a UTF-8 path").to_string(), witness, mark.expect("a TRIM line"))
    }

    fn check_args(dir: &str, witness: &str, upto: Option<u64>) -> Result<(), String> {
        let mut args = vec!["--dir".to_string(), dir.into(), "--witness".into(), witness.into()];
        if let Some(m) = upto {
            args.extend(["--upto-mark".into(), format!("m{m}")]);
        }
        check(&Flags::parse(&args))
    }

    #[test]
    fn upto_mark_parses_only_known_marks() {
        assert_eq!(upto_mark("m12"), Ok(12));
        assert_eq!(upto_mark(""), Ok(0));
        assert_eq!(upto_mark("mkfs"), Ok(0));
        for bad in ["m", "m1x", "12", "logw"] {
            assert!(upto_mark(bad).is_err(), "{bad:?} was accepted");
        }
    }

    #[test]
    fn checker_accepts_a_completed_trim() {
        let tmp = TempDir::new("trim-ok");
        let (dir, witness, _) = trimmed_journal(&tmp);
        check_args(&dir, &witness, None).unwrap();
    }

    #[test]
    fn checker_rejects_segments_gone_before_the_trim_mark() {
        let tmp = TempDir::new("trim-early");
        let (dir, witness, trim_mark) = trimmed_journal(&tmp);
        let r = check_args(&dir, &witness, Some(trim_mark - 1));
        let e = r.expect_err("segments trimmed at a point before the TRIM mark were accepted");
        assert!(e.contains("is missing but was certified durable"), "{e}");
    }
}
