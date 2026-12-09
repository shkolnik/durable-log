//! Writes the v1 fixtures (format revision 1) into the directory given as the only argument.
//!
//! This file is not built by this crate. It is copied into `examples/` of a worktree at the v1 merge commit
//! (`e1162a0`) and run there with `--features fault-injection` (see `README.md`). Each fixture is a journal at `/j`
//! on simulated storage, written by the v1 build, and saved as `<name>.dlogfix` with a list of its records in
//! `<name>.records`.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use durable_log::testing::{ScannedKind, scan_main};
use durable_log::{
    Class, Clock, Crash, FailAction, Journal, Kick, Options, Position, SimOp, SimStorage, Storage, TestClock, TestEnv,
    Wake,
};

const DIR: &str = "/j";
const MIB: u64 = 1 << 20;
const KIB: usize = 1 << 10;
/// v1's reserve at the end of each main segment.
const V1_RESERVED_TAIL: u64 = 136;

/// The bytes of record `index` of fixture `tag`: deterministic, so the reading test can compute them again. A record
/// over 4 KiB is zero except for its first and last 256 bytes, so the fixture files stay small.
fn record(tag: u64, index: u64, len: usize) -> Vec<u8> {
    let mut x = splitmix(tag.wrapping_mul(1_000_003) ^ index);
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        x = splitmix(x);
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    if len > 4096 {
        out[256..len - 256].fill(0);
    }
    out
}

/// The length of record `index` when the fixture does not choose one: 0 to 300 bytes.
fn small_len(tag: u64, index: u64) -> usize {
    (splitmix(tag ^ index.wrapping_mul(0x9e37)) % 301) as usize
}

fn splitmix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// What the reading test may expect of one appended record.
#[derive(Clone, Copy)]
enum Status {
    /// Acknowledged; reads back.
    Visible,
    /// Acknowledged reapable record whose time to live has passed; never reads back.
    Hidden,
    /// The append failed in a crash: the record may or may not be on disk.
    Maybe,
}

struct Rec {
    index: u64,
    len: usize,
    class: Class,
    status: Status,
    position: Option<Position>,
}

/// One fixture being written.
struct Fx {
    tag: u64,
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
    recs: Vec<Rec>,
}

impl Fx {
    fn new(tag: u64) -> Fx {
        let (env, sim, clock) = TestEnv::sim(tag);
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        Fx { tag, env, sim, clock, rt, journal: None, recs: Vec::new() }
    }

    fn open(&mut self, options: Options) {
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options, &self.env).expect("open"));
    }

    fn j(&self) -> &Journal {
        self.journal.as_ref().unwrap()
    }

    fn append_len(&mut self, class: Class, len: usize) -> Option<Position> {
        let index = self.recs.len() as u64;
        let bytes = record(self.tag, index, len);
        let result = self.rt.block_on(self.j().append(bytes, class));
        let (status, position) = match result {
            Ok(p) => (Status::Visible, Some(p)),
            Err(e) => {
                eprintln!("append {index} failed: {e}");
                (Status::Maybe, None)
            }
        };
        self.recs.push(Rec { index, len, class, status, position });
        position
    }

    fn append(&mut self, class: Class) -> Option<Position> {
        let len = small_len(self.tag, self.recs.len() as u64);
        self.append_len(class, len)
    }

    fn barrier(&self, p: Position) {
        self.rt.block_on(self.j().wait_durable(p)).expect("wait_durable");
    }

    fn close(&mut self) {
        let j = self.journal.take().unwrap();
        self.rt.block_on(j.close()).expect("close");
    }

    /// The files as the next process sees them (the page cache), saved with the list of records.
    fn save(&self, out: &Path, name: &str) {
        save_fixture(&self.sim, &out.join(format!("{name}.dlogfix")));
        let mut text = String::new();
        text.push_str(&format!("# v1 fixture {name}: index len class status position\n"));
        text.push_str(&format!("tag {}\n", self.tag));
        for r in &self.recs {
            let class = match r.class {
                Class::Durable => "durable",
                Class::Reapable => "reapable",
            };
            let status = match r.status {
                Status::Visible => "visible",
                Status::Hidden => "hidden",
                Status::Maybe => "maybe",
            };
            let pos = r.position.map_or_else(|| "-".to_string(), |p| p.to_string());
            text.push_str(&format!("{} {} {class} {status} {pos}\n", r.index, r.len));
        }
        std::fs::write(out.join(format!("{name}.records")), text).unwrap();
    }
}

fn small_segments() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB as usize;
    o
}

/// Every file and directory under `/j`, depth first.
fn walk(sim: &SimStorage, dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
    out.insert(dir.to_path_buf(), None);
    for name in sim.list(dir).unwrap() {
        let p = dir.join(&name);
        if sim.is_dir(&p).unwrap() {
            walk(sim, &p, out);
        } else {
            out.insert(p.clone(), Some(sim.read_cache(&p).unwrap()));
        }
    }
}

/// `name_len u16 | name | file_len u64 | extent_count u32 | (offset u64, len u32, bytes)*` per entry; a name ending
/// in `/` is a directory (length 0, no extents). Extents are the non-zero runs, joined across short zero gaps.
fn save_fixture(sim: &SimStorage, path: &Path) {
    let mut entries = BTreeMap::new();
    walk(sim, Path::new(DIR), &mut entries);
    let mut out = Vec::new();
    for (p, bytes) in entries {
        let mut name = p.to_str().unwrap().to_string();
        let bytes = bytes.unwrap_or_else(|| {
            name.push('/');
            Vec::new()
        });
        out.extend_from_slice(&(name.len() as u16).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        let mut extents = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == 0 {
                i += 1;
                continue;
            }
            let start = i;
            let mut end = i;
            while i < bytes.len() && i - end < 64 {
                if bytes[i] != 0 {
                    end = i + 1;
                }
                i += 1;
            }
            extents.push((start, end));
            i = end;
        }
        out.extend_from_slice(&(extents.len() as u32).to_le_bytes());
        for (s, e) in extents {
            out.extend_from_slice(&(s as u64).to_le_bytes());
            out.extend_from_slice(&((e - s) as u32).to_le_bytes());
            out.extend_from_slice(&bytes[s..e]);
        }
    }
    std::fs::File::create(path).unwrap().write_all(&out).unwrap();
}

/// `clean`: three runs (three generations in v1), rollovers across 1 MiB segments, a 200 KiB record per run,
/// barriers and timer syncs; every run closed cleanly.
fn clean(out: &Path) {
    let mut fx = Fx::new(11);
    for run in 0..3 {
        fx.open(small_segments());
        for i in 0..40 {
            let p = fx.append(Class::Durable).unwrap();
            if i % 10 == 9 {
                fx.barrier(p);
            }
        }
        fx.append_len(Class::Durable, 200 * KIB).unwrap();
        for _ in 0..4 {
            fx.append_len(Class::Durable, 300 * KIB).unwrap();
        }
        fx.clock.advance(Duration::from_millis(150));
        if run < 2 {
            fx.append(Class::Durable).unwrap();
        }
        fx.close();
    }
    fx.save(out, "clean");
}

/// `crashed`: records, some made durable by a barrier, more after it, then a kill at the next storage call while
/// appending; the files are the page cache after the kill.
fn crashed(out: &Path) {
    let mut fx = Fx::new(12);
    fx.open(small_segments());
    let mut last = None;
    for _ in 0..60 {
        last = fx.append(Class::Durable);
    }
    fx.append_len(Class::Durable, 200 * KIB).unwrap();
    fx.barrier(last.unwrap());
    for _ in 0..30 {
        fx.append(Class::Durable).unwrap();
    }
    // The writer is idle and the spare is ready: the next counted call is the next append's write.
    fx.sim.crash_at_op(1, Crash::Kill);
    fx.append_len(Class::Durable, 2000);
    drop(fx.journal.take());
    fx.save(out, "crashed");
}

/// `reap`: reapable records with a one-hour time to live. The first ones expired and were reaped (a `Reaped`
/// frame, their reap segments unlinked); the later ones are live. Closed cleanly.
fn reap(out: &Path) {
    let mut fx = Fx::new(13);
    let mut o = small_segments();
    o.reap_ttl = Some(Duration::from_secs(3600));
    o.reap_interval = Duration::from_secs(1);
    o.reap_segment_size = 256 * KIB as u64;
    fx.open(o);
    for i in 0..60 {
        let class = if i % 3 == 0 { Class::Durable } else { Class::Reapable };
        fx.append(class).unwrap();
    }
    for r in fx.recs.iter_mut().filter(|r| matches!(r.class, Class::Reapable)) {
        r.status = Status::Hidden;
    }
    for _ in 0..4 {
        fx.clock.advance(Duration::from_secs(3600));
    }
    for i in 0..60 {
        let class = if i % 3 == 0 { Class::Durable } else { Class::Reapable };
        fx.append(class).unwrap();
    }
    fx.clock.advance(Duration::from_secs(2));
    fx.close();
    let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
    assert!(frames.iter().any(|f| f.kind == ScannedKind::Reaped), "reap: no Reaped frame");
    fx.save(out, "reap");
}

/// `full-segment`: no spare can be made (ENOSPC on the rename of spare 2), the records fill segment 1's data
/// area to exactly `size - 136`, and `close` puts its marked `Checkpoint` (88 bytes) into the reserve, which leaves
/// 48 bytes. No spare file is left.
fn full_segment(out: &Path) {
    let mut fx = Fx::new(14);
    // Segment 1's fill passes; the next spare's fill waits until the fault is in place.
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 1);
    fx.open(small_segments());
    fx.env.failpoints.wait_until_held("preparer.after_fill");
    fx.sim.fail_while(SimOp::Rename, "00000000000000000002.seg", std::io::ErrorKind::StorageFull);
    fx.env.failpoints.release("preparer.after_fill");
    // Segment 1: header 64, `GenerationStart` 120, then records up to the reserve.
    let limit = MIB - V1_RESERVED_TAIL;
    let mut at = 64 + 120;
    for _ in 0..10 {
        let len = small_len(fx.tag, fx.recs.len() as u64);
        fx.append_len(Class::Durable, len).unwrap();
        at += frame_len(len);
    }
    while limit - at > frame_len(300 * KIB) + 1000 {
        fx.append_len(Class::Durable, 300 * KIB).unwrap();
        at += frame_len(300 * KIB);
    }
    // The last record ends exactly at the data area's end.
    let len = (limit - at) as usize - 28;
    assert_eq!(frame_len(len), limit - at);
    fx.append_len(Class::Durable, len).unwrap();
    fx.close();
    fx.sim.clear_faults();
    let seg1 = Path::new(DIR).join("main").join(format!("{:020}.seg", 1));
    let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
    let last = frames.last().unwrap();
    assert_eq!((last.segment, last.offset, last.kind, last.seq), (1, limit, ScannedKind::Checkpoint, 1));
    assert_eq!(fx.sim.read_cache(&seg1).unwrap().len() as u64, MIB);
    assert_eq!(fx.sim.list(&Path::new(DIR).join("main")).unwrap().len(), 1, "no spare");
    fx.save(out, "full-segment");
}

fn frame_len(len: usize) -> u64 {
    (28 + len as u64).next_multiple_of(8)
}

/// `torn-generation-start`: a clean close, then a v1 open killed while it writes its `GenerationStart` after the
/// close mark, so a torn frame follows the mark (and the table holds the new generation).
fn torn_generation_start(out: &Path) {
    for n in 1..200 {
        let mut fx = Fx::new(15);
        fx.open(small_segments());
        for _ in 0..30 {
            fx.append(Class::Durable).unwrap();
        }
        fx.close();
        let before = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
        let mark = before.last().unwrap().clone();
        assert_eq!((mark.kind, mark.seq), (ScannedKind::Checkpoint, 1));
        let mark_end = mark.offset + frame_len(mark.payload.len());
        fx.sim.crash_at_op(n, Crash::Kill);
        fx.env = fx.env.after_crash(&fx.sim);
        if Journal::open_with(DIR, small_segments(), &fx.env).is_ok() {
            panic!("torn-generation-start: the open passed call {n}");
        }
        let seg = Path::new(DIR).join("main").join(format!("{:020}.seg", mark.segment));
        let bytes = fx.sim.read_cache(&seg).unwrap();
        let after = &bytes[mark_end as usize..mark_end as usize + 120];
        let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
        let torn = after.iter().any(|&b| b != 0) && frames.last().map(|f| f.offset) == Some(mark.offset);
        if torn {
            eprintln!("torn-generation-start: killed at call {n}");
            fx.save(out, "torn-generation-start");
            return;
        }
    }
    panic!("torn-generation-start: no call tore the GenerationStart");
}

/// A clock that parks the reaper thread once, in the first `now` it calls while `armed` is set, until `gate` is
/// cleared. The reaper calls `now` at the top of its pass, after it looked at the lifecycle and before it takes any
/// lock, so a pass that has started can be made to send its request at a chosen moment.
struct GatedClock {
    inner: Arc<TestClock>,
    armed: AtomicBool,
    gate: AtomicBool,
    parked: AtomicUsize,
    lock: Mutex<()>,
    cv: Condvar,
}

impl Clock for GatedClock {
    fn wall_nanos(&self) -> i64 {
        self.inner.wall_nanos()
    }
    fn now(&self) -> Duration {
        if std::thread::current().name() == Some("durable-log-reaper") && self.armed.swap(false, Ordering::SeqCst) {
            let mut g = self.lock.lock().unwrap();
            self.parked.fetch_add(1, Ordering::SeqCst);
            self.cv.notify_all();
            while self.gate.load(Ordering::SeqCst) {
                g = self.cv.wait(g).unwrap();
            }
        }
        self.inner.now()
    }
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake {
        self.inner.sleep_until(deadline, kick)
    }
    fn thread_done(&self) {
        self.inner.thread_done()
    }
}

/// `reaped-after-mark`: v1's race (spec 12). A reaper pass that started before `close` sends its `Reaped` request
/// after the close-marked `Checkpoint` is written; the writer serves it, so a `Reaped` frame follows the mark.
fn reaped_after_mark(out: &Path) {
    let mut fx = Fx::new(16);
    let gated = Arc::new(GatedClock {
        inner: fx.clock.clone(),
        armed: AtomicBool::new(false),
        gate: AtomicBool::new(true),
        parked: AtomicUsize::new(0),
        lock: Mutex::new(()),
        cv: Condvar::new(),
    });
    fx.env.clock = gated.clone();
    let mut o = small_segments();
    o.reap_ttl = Some(Duration::from_secs(3600));
    o.reap_interval = Duration::from_secs(1);
    o.reap_segment_size = 256 * KIB as u64;
    fx.open(o);
    for i in 0..30 {
        let class = if i % 3 == 0 { Class::Durable } else { Class::Reapable };
        fx.append(class).unwrap();
    }
    for r in fx.recs.iter_mut().filter(|r| matches!(r.class, Class::Reapable)) {
        r.status = Status::Hidden;
    }
    // Every thread that sleeps on the clock is parked: sync, reaper and the two preparers.
    while fx.clock.sleepers() != 4 {
        std::thread::yield_now();
    }
    // The reaper wakes, starts its pass and parks in the clock; `advance` returns once it parks again.
    gated.armed.store(true, Ordering::SeqCst);
    let clock = fx.clock.clone();
    let advance = std::thread::spawn(move || clock.advance(Duration::from_secs(4 * 3600)));
    {
        let mut g = gated.lock.lock().unwrap();
        while gated.parked.load(Ordering::SeqCst) == 0 {
            g = gated.cv.wait(g).unwrap();
        }
    }
    // Let the sync thread's tick finish, then hold its final pass after the close mark is written.
    let quiet = || durable_log::testing::all_synced(fx.j()) && fx.clock.sleepers() == 3;
    while !quiet() {
        std::thread::yield_now();
    }
    let fp = fx.env.failpoints.clone();
    fp.set("sync.before_publish", FailAction::Hold, 0);
    let j = fx.journal.take().unwrap();
    let closing = fx.rt.spawn(async move { j.close().await });
    fp.wait_until_held("sync.before_publish");
    let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
    let mark = frames.last().unwrap().clone();
    assert_eq!((mark.kind, mark.seq), (ScannedKind::Checkpoint, 1), "the close mark is the last frame");
    // The reaper goes on: its `Reaped` request reaches the writer after the mark.
    {
        let _g = gated.lock.lock().unwrap();
        gated.gate.store(false, Ordering::SeqCst);
        gated.cv.notify_all();
    }
    loop {
        let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
        if frames.last().is_some_and(|f| f.kind == ScannedKind::Reaped && f.offset > mark.offset) {
            break;
        }
        std::thread::yield_now();
    }
    fp.release("sync.before_publish");
    fx.rt.block_on(closing).unwrap().expect("close");
    advance.join().unwrap();
    let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
    let n = frames.len();
    assert_eq!(frames[n - 2].seq, 1, "the mark");
    assert_eq!(frames[n - 1].kind, ScannedKind::Reaped, "a Reaped frame after the mark");
    fx.save(out, "reaped-after-mark");
}

fn main() {
    let out = PathBuf::from(std::env::args().nth(1).expect("usage: generate <out dir>"));
    std::fs::create_dir_all(&out).unwrap();
    clean(&out);
    crashed(&out);
    reap(&out);
    full_segment(&out);
    torn_generation_start(&out);
    reaped_after_mark(&out);
}
