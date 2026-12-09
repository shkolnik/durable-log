#![cfg(feature = "fault-injection")]
//! Process crashes on real storage, checked by the witness (spec 16; plan gate 3, unit B; v0.2 gate 2, unit F).
//!
//! The test binary re-executes itself as a child that appends `record(seed, i)` in a loop and prints `ACK <position>
//! <i>` per append and `BARRIER <position>` after every 50th append's barrier. At seeded points it prints `CLOSING`,
//! closes cleanly and reopens; after each open it prints `OPEN <generation> <clean>`, and the parent checks that every
//! open after the first is clean and keeps the generation (spec 5.5, R6). The parent kills the child through its
//! exact `Child` handle (or the child aborts at a failure point), then reopens the journal and checks the witness: a
//! crash open with a higher generation; then it closes, reopens and checks a clean open in the same generation. A
//! process crash keeps the page cache, so every acknowledged record must survive.
//!
//! `DLOG_REAPABLE=1` (plan gate 5, unit B): about one record in three is reapable. The TTL is an hour, so on the real
//! clock nothing expires during a run and every reapable record must read back.

mod support;

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use durable_log::{FailPoints, Journal, Options, Position, TestEnv};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{KIB, MIB, Scan, Witness, class_of, generation, read_back, reapable_mode, record};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
/// The child stops on its own after this many records, so it can never fill the disk.
const CHILD_MAX_RECORDS: u64 = 5_000;
const ROLE: &str = "DLOG_CRASH_ROLE";
const CHILD_DIR: &str = "DLOG_CRASH_DIR";
const CHILD_SEED: &str = "DLOG_CRASH_SEED";
const FAILPOINT_VAR: &str = "DLOG_FAILPOINT";
/// SIGABRT on Linux.
const SIGABRT: i32 = 6;
/// The child closes and reopens before about one record in `RESTART_ONE_IN`.
const RESTART_ONE_IN: u32 = 100;
/// Salts the child's restart draws, so they differ from the parent's draw of `K`.
const RESTART_SALT: u64 = 0x636c_6f73;

/// 1 MiB segments so the child rolls over. With `DLOG_REAPABLE=1`, an hour's TTL and 256 KiB reap segments (a 300
/// KiB record gets a dedicated one).
fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    if reapable_mode() {
        o.reap_ttl = Some(Duration::from_secs(3600));
        o.reap_segment_size = 256 * KIB as u64;
    }
    o
}

/// The child's body. Returns at once unless this process is a crash child.
#[test]
fn crash_child_entry() {
    if std::env::var(ROLE).as_deref() != Ok("child") {
        return;
    }
    let dir = PathBuf::from(std::env::var(CHILD_DIR).expect("DLOG_CRASH_DIR"));
    let seed: u64 = std::env::var(CHILD_SEED).expect("DLOG_CRASH_SEED").parse().expect("a numeric seed");
    let env = TestEnv::real(FailPoints::from_env(FAILPOINT_VAR));
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let mut out = std::io::stdout().lock();
    let mut restarts = StdRng::seed_from_u64(seed ^ RESTART_SALT);
    rt.block_on(async move {
        let open = |out: &mut std::io::StdoutLock<'_>| {
            let journal = Journal::open_with(&dir, options(), &env).expect("child open");
            let info = journal.info();
            writeln!(out, "OPEN {} {}", info.generation.get(), info.opened_clean).and_then(|()| out.flush()).ok()?;
            Some(journal)
        };
        let Some(mut journal) = open(&mut out) else { return };
        for i in 0..CHILD_MAX_RECORDS {
            // A clean close and reopen at seeded points, before record `i`.
            if i > 0 && restarts.random_ratio(1, RESTART_ONE_IN) {
                if writeln!(out, "CLOSING").and_then(|()| out.flush()).is_err() {
                    return;
                }
                journal.close().await.expect("child close before a restart");
                journal = match open(&mut out) {
                    Some(j) => j,
                    None => return,
                };
            }
            let p = journal.append(record(seed, i), class_of(seed, i)).await.expect("child append");
            // The parent closed the pipe: stop.
            if writeln!(out, "ACK {p} {i}").and_then(|()| out.flush()).is_err() {
                return;
            }
            if i % 50 == 49 {
                journal.wait_durable(p).await.expect("child barrier");
                if writeln!(out, "BARRIER {p}").and_then(|()| out.flush()).is_err() {
                    return;
                }
            }
        }
        journal.close().await.expect("child close");
    });
}

/// One line from the child.
enum Line {
    Ack(Position, u64),
    Barrier(Position),
    /// `OPEN <generation> <clean>`: `info().generation` and `info().opened_clean` after an open.
    Open(u64, bool),
    /// The child starts a clean close before it reopens.
    Closing,
}

/// Parses an `ACK`, `BARRIER`, `OPEN` or `CLOSING` line. The test harness may print other text, also on the same
/// line before ours.
fn parse(line: &str) -> Option<Line> {
    let line = line.trim_end_matches('\n');
    if let Some(at) = line.find("ACK ") {
        let mut parts = line[at + 4..].split(' ');
        let p = parts.next()?.parse().ok()?;
        let i = parts.next()?.parse().ok()?;
        return Some(Line::Ack(p, i));
    }
    if let Some(at) = line.find("BARRIER ") {
        return Some(Line::Barrier(line[at + 8..].parse().ok()?));
    }
    if line.ends_with("CLOSING") {
        return Some(Line::Closing);
    }
    if let Some(at) = line.find("OPEN ") {
        let mut parts = line[at + 5..].split(' ');
        let g = parts.next()?.parse().ok()?;
        let clean = parts.next()?.parse().ok()?;
        return Some(Line::Open(g, clean));
    }
    None
}

/// Starts the child on a journal in `dir`, with `failpoint` (or none) in `DLOG_FAILPOINT`.
fn spawn_child(dir: &Path, seed: u64, failpoint: Option<&str>) -> Child {
    let exe = std::env::current_exe().expect("the test binary");
    let mut cmd = Command::new(exe);
    cmd.args(["crash_child_entry", "--exact", "--nocapture"])
        .env(ROLE, "child")
        .env(CHILD_DIR, dir)
        .env(CHILD_SEED, seed.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    match failpoint {
        Some(spec) => cmd.env(FAILPOINT_VAR, spec),
        None => cmd.env_remove(FAILPOINT_VAR),
    };
    cmd.spawn().expect("spawn the crash child")
}

/// Reads the child's stdout on a thread: each parsed line is sent; the channel closes at end of file. Only complete
/// lines count: a line cut by the kill was never fully printed.
fn read_lines(child: &mut Child) -> Receiver<Line> {
    let stdout = child.stdout.take().expect("piped stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut buf = String::new();
        loop {
            buf.clear();
            match reader.read_line(&mut buf) {
                Ok(0) | Err(_) => return,
                Ok(_) if !buf.ends_with('\n') => return,
                Ok(_) => {
                    if let Some(line) = parse(&buf)
                        && tx.send(line).is_err()
                    {
                        return;
                    }
                }
            }
        }
    });
    rx
}

/// Collects the child's stderr on a thread, for failure messages.
fn read_stderr(child: &mut Child) -> thread::JoinHandle<String> {
    let mut stderr = child.stderr.take().expect("piped stderr");
    thread::spawn(move || {
        let mut s = String::new();
        let _ = stderr.read_to_string(&mut s);
        s
    })
}

/// What the parent learned from one child's lines.
#[derive(Default)]
struct Run {
    w: Witness,
    /// The child's opens: generation and `opened_clean`, in order.
    opens: Vec<(u64, bool)>,
    /// The child printed `CLOSING` and no `OPEN` after it: it died inside a close or the reopen after it.
    closing: bool,
    /// Breaks of the generation rule among the child's own opens.
    problems: Vec<String>,
}

impl Run {
    /// Records a line. The child's first open makes a new journal, generation 1 and not clean; every later open
    /// follows a clean close, so it is a clean open in the same generation (spec 5.5, R6).
    fn note(&mut self, line: Line) {
        match line {
            Line::Ack(p, i) => self.w.acked(p, i),
            Line::Barrier(p) => self.w.barrier(p),
            Line::Closing => self.closing = true,
            Line::Open(g, clean) => {
                let want = match self.opens.last() {
                    None => (1, false),
                    Some(&(prev, _)) => (prev, true),
                };
                if (g, clean) != want {
                    self.problems.push(format!(
                        "child open {} reported generation {g}, clean {clean}; want generation {}, clean {}",
                        self.opens.len() + 1,
                        want.0,
                        want.1
                    ));
                }
                self.opens.push((g, clean));
                self.closing = false;
                self.w.opened(generation(g));
            }
        }
    }

    /// Lines that acknowledge something.
    fn acks(&self) -> usize {
        self.w.acked_count() + self.w.barrier_count()
    }
}

/// Receives every remaining line until the child's stdout closes. Then marks the next record in flight: the child
/// appends one record at a time and prints every acknowledgement in order, so records `0..n` are acknowledged and
/// record `n` may have been written before the child died without its line.
fn drain(rx: &Receiver<Line>, run: &mut Run) {
    loop {
        match rx.recv_timeout(HANG) {
            Ok(line) => run.note(line),
            Err(RecvTimeoutError::Disconnected) => {
                run.w.inflight(run.w.acked_count() as u64);
                return;
            }
            Err(RecvTimeoutError::Timeout) => panic!("the child's stdout stayed open"),
        }
    }
}

/// Checks the journal in `dir` after the child died. A process crash keeps the page cache, so every acknowledged
/// record must be present: first in a plain scan before any reopen, then after a reopen with recovery. That reopen
/// is a crash open with a higher generation than the child's last open, unless the child died inside a clean close
/// (it may have written its mark; then either kind is right, and the witness checks the one reported). Then a clean
/// close and reopen in the parent: a clean open in the same generation, with every record still there.
fn verify(seed: u64, what: &str, dir: &Path, run: Run, status: ExitStatus, stderr: &str) {
    let Run { mut w, opens, closing, problems } = run;
    let ctx = || format!("seed {seed} ({what}), child {status}, {} opens: {opens:?}", opens.len());
    if !problems.is_empty() {
        panic!("{}: {}\nchild stderr:\n{stderr}", ctx(), problems.join("\n"));
    }
    if opens.is_empty() {
        panic!("{}: the child printed no OPEN line\nchild stderr:\n{stderr}", ctx());
    }
    let real = TestEnv::real(FailPoints::new());
    let all_acked = w.max_acked();
    let before = Scan::of(&*real.storage, dir).unwrap_or_else(|e| panic!("{}: scan before reopen: {e}", ctx()));
    if let Err(msg) = w.check_survivors(seed, &before, all_acked) {
        panic!("{}: before reopen: {msg}\nchild stderr:\n{stderr}", ctx());
    }
    // The child inherits `DLOG_REAPABLE`; make sure it took effect.
    let refs = before.frames.iter().filter(|f| f.kind == durable_log::testing::ScannedKind::ReapRef).count();
    if reapable_mode() && w.acked_count() >= 20 && refs == 0 {
        panic!("{}: DLOG_REAPABLE=1 but the child wrote no ReapRef", ctx());
    }
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    // An hour's TTL: no record expires near this time.
    let now = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
    for round in ["after the crash", "after a clean close"] {
        let journal = Journal::open(dir, options()).unwrap_or_else(|e| panic!("{}: reopen {round} failed: {e}", ctx()));
        let info = journal.info();
        let ok = if round == "after a clean close" { info.opened_clean } else { closing || !info.opened_clean };
        if !ok {
            panic!("{}: the reopen {round} was {}a clean open", ctx(), if info.opened_clean { "" } else { "not " });
        }
        let after = Scan::of(&*real.storage, dir).unwrap_or_else(|e| panic!("{}: scan {round}: {e}", ctx()));
        let checked = w
            .check_open(seed, &after, all_acked, info.generation, info.opened_clean)
            .and_then(|()| read_back(&journal, &after, now()));
        rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") })
            .unwrap_or_else(|e| panic!("{}: close {round}: {e}", ctx()));
        if let Err(msg) = checked {
            panic!("{}: reopen {round}: {msg}", ctx());
        }
        w.settle(seed, &after);
        w.opened(info.generation);
    }
}

/// The child appends, and closes and reopens at seeded points, until the parent has read `K` acknowledgement lines
/// (K from the seed); then the parent kills it with SIGKILL through its `Child` handle. 50 iterations.
#[test]
fn sigkill_child_witness() {
    for iteration in 0..50u64 {
        let seed = 1_000 + iteration;
        let k = StdRng::seed_from_u64(seed).random_range(1..=400usize);
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("j");
        let mut child = spawn_child(&dir, seed, None);
        let rx = read_lines(&mut child);
        let stderr = read_stderr(&mut child);
        let mut run = Run::default();
        let mut early_end = false;
        while run.acks() < k {
            match rx.recv_timeout(HANG) {
                Ok(line) => run.note(line),
                Err(RecvTimeoutError::Disconnected) => {
                    early_end = true;
                    break;
                }
                Err(RecvTimeoutError::Timeout) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("seed {seed}: the child printed nothing for a long time");
                }
            }
        }
        // Kill this exact child, never by name or pattern.
        child.kill().expect("kill the child");
        let status = child.wait().expect("wait for the child");
        // Lines the child printed before it died are acknowledgements too.
        drain(&rx, &mut run);
        let stderr = stderr.join().unwrap_or_default();
        assert!(!early_end, "seed {seed}: the child ended before {k} acknowledgement lines ({status}):\n{stderr}");
        assert_eq!(status.signal(), Some(9), "seed {seed}: the child was not killed: {status}\n{stderr}");
        assert!(run.w.acked_count() >= 1, "seed {seed}: no acknowledgements");
        verify(seed, "SIGKILL", &dir, run, status, &stderr);
    }
}

/// The child aborts at a seeded hit of `sync.before_publish`: after a sync and its `Checkpoint`, before the barrier
/// is released.
#[test]
fn abort_at_failpoint_witness() {
    for iteration in 0..10u64 {
        let seed = 2_000 + iteration;
        let k = StdRng::seed_from_u64(seed).random_range(0..=6u64);
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("j");
        let spec = format!("sync.before_publish:abort:{k}");
        let mut child = spawn_child(&dir, seed, Some(&spec));
        let rx = read_lines(&mut child);
        let stderr = read_stderr(&mut child);
        let mut run = Run::default();
        drain(&rx, &mut run);
        let status = child.wait().expect("wait for the child");
        let stderr = stderr.join().unwrap_or_default();
        assert_eq!(status.signal(), Some(SIGABRT), "seed {seed} ({spec}): the child did not abort: {status}\n{stderr}");
        verify(seed, &spec, &dir, run, status, &stderr);
    }
}
