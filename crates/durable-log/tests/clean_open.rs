#![cfg(feature = "fault-injection")]
//! The clean decision and the clean open (spec 8, "Clean or crash", C6 to C9; R5, R6), on simulated storage
//! (plan gate 2, unit D).
//!
//! Some tests need the close rule of unit B (the close mark is never an opening frame; a close without room asks
//! for a short segment; `close.before_mark`) or the short segments of unit C (`make_short`, `Prefill::Explicit`).
//! Each says so in its comment.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedFrame, ScannedKind, load_fixture, scan_main};
use durable_log::{
    Class, Crash, FailAction, Journal, OpenMode, Options, Position, Prefill, SimOp, SimStorage, Storage, TestEnv,
    inspect_with,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;
const DIR: &str = "/j";
/// A segment header.
const HEADER: u64 = 64;
/// A revision 2 `Checkpoint` frame: the close mark and the open mark.
const MARK: u64 = 96;
/// `OPEN_PAD` (spec 8, C7).
const PAD: u64 = 4096;
/// The reserve at the end of every main segment (spec 5.2).
const RESERVE: u64 = 192;
/// The frame size `fill_to` appends while far from its target.
const FILL_FRAME: u64 = 8 * KIB;

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn gen_path() -> PathBuf {
    dir().join("generations")
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn pos(s: &str) -> Position {
    s.parse().unwrap()
}

/// Deterministic, non-empty record bytes.
fn record(seed: u64, i: u64) -> Vec<u8> {
    let len = 1 + ((seed.wrapping_mul(31).wrapping_add(i * 17)) % 300) as usize;
    (0..len).map(|k| (k as u64 ^ seed ^ i).wrapping_mul(0x9e37_79b9) as u8 | 1).collect()
}

/// The length of a frame with a `payload_len`-byte payload.
fn frame_len(payload_len: usize) -> u64 {
    (28 + payload_len as u64).next_multiple_of(8)
}

/// Segments of `size`, with `max_record` at half of it.
fn opts(size: u64) -> Options {
    let mut o = Options::default();
    o.segment_size = size;
    o.max_record = (size / 2) as usize;
    o.queue_bytes = (4 * MIB) as usize;
    o
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + HANG;
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

fn salted(salt: u64, parts: &[&[u8]]) -> u32 {
    parts.iter().fold(crc32c::crc32c(&salt.to_le_bytes()), |crc, p| crc32c::crc32c_append(crc, p))
}

/// A main frame with a valid CRC (spec 5.2), any kind.
fn main_frame(salt: u64, kind: u8, generation: u64, seq: u64, payload: &[u8]) -> Vec<u8> {
    let mut f = vec![0u8; 28];
    f[0..2].copy_from_slice(&0xD1A6u16.to_le_bytes());
    f[2] = kind;
    f[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    f[8..16].copy_from_slice(&generation.to_le_bytes());
    f[16..24].copy_from_slice(&seq.to_le_bytes());
    let crc = salted(salt, &[&f[0..24], payload]);
    f[24..28].copy_from_slice(&crc.to_le_bytes());
    f.extend_from_slice(payload);
    f.resize((28 + payload.len()).next_multiple_of(8), 0);
    f
}

/// A main segment header with a valid CRC, activated for `generation` with first seq 1.
fn activated_header(id: u64, salt: u64, generation: u64) -> [u8; 64] {
    let mut b = [0u8; 64];
    b[0..8].copy_from_slice(b"DLOGSEG\0");
    b[8..10].copy_from_slice(&2u16.to_le_bytes());
    b[10] = 1;
    b[16..24].copy_from_slice(&id.to_le_bytes());
    b[24..32].copy_from_slice(&salt.to_le_bytes());
    b[32..40].copy_from_slice(&generation.to_le_bytes());
    b[40..48].copy_from_slice(&1u64.to_le_bytes());
    let crc = salted(salt, &[&b[0..12], &b[16..64]]);
    b[12..16].copy_from_slice(&crc.to_le_bytes());
    b
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// One journal directory on simulated storage across opens and crashes.
struct Fx {
    seed: u64,
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
    /// Every acknowledged record. All tests close or barrier them before a crash, so none may be lost.
    acked: BTreeMap<Position, Vec<u8>>,
    markers: u64,
}

fn create(seed: u64, options: Options) -> Fx {
    create_env(seed, options, None)
}

fn create_env(seed: u64, options: Options, short_segment: Option<u64>) -> Fx {
    let (mut env, sim, _clock) = TestEnv::sim(seed);
    env.short_segment = short_segment;
    let journal = Journal::open_with(DIR, options, &env).expect("create");
    Fx { seed, env, sim, rt: rt(), journal: Some(journal), acked: BTreeMap::new(), markers: 0 }
}

/// A new journal whose segment 1 has the full `segment_size` (R8: a new journal starts in a short segment, so it is
/// created with the default short size, which `segment_size` caps), and whose later opens make short segments of
/// `short_segment`.
fn create_then_short(seed: u64, options: Options, short_segment: Option<u64>) -> Fx {
    let mut fx = create_env(seed, options, None);
    fx.env.short_segment = short_segment;
    fx
}

/// A fixture's journal, unopened.
fn from_fixture(seed: u64, bytes: &[u8]) -> Fx {
    let (env, _, _clock) = TestEnv::sim(seed);
    let sim = load_fixture(bytes);
    let env = env.after_crash(&sim);
    Fx { seed, env, sim, rt: rt(), journal: None, acked: BTreeMap::new(), markers: 0 }
}

impl Fx {
    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&mut self, bytes: Vec<u8>) -> Position {
        let p = self.block(self.j().append(bytes.clone(), Class::Durable)).expect("append");
        self.acked.insert(p, bytes);
        p
    }

    fn append_durable(&mut self, bytes: Vec<u8>) -> Position {
        let p = self.block(self.j().append_durable(bytes.clone(), Class::Durable)).expect("append_durable");
        self.acked.insert(p, bytes);
        p
    }

    fn appends(&mut self, n: u64) {
        for i in 0..n {
            let b = record(self.seed, self.acked.len() as u64 + i);
            self.append(b);
        }
    }

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    fn close(&mut self) -> durable_log::Result<()> {
        let journal = self.journal.take().expect("open");
        let result = self.block(journal.close());
        self.wait_threads();
        result
    }

    fn kill(&mut self) {
        self.sim.kill();
        self.journal = None;
        self.wait_threads();
    }

    fn power_loss(&mut self, seed: u64) {
        self.sim.power_loss(seed);
        self.journal = None;
        self.wait_threads();
    }

    /// Reopens with a fresh storage session (the old one may have died with a crash).
    fn reopen(&mut self, options: Options) -> durable_log::Result<()> {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options, &self.env)?);
        Ok(())
    }

    /// `reopen`, and the storage calls it made, from the trace (`write <path> @<offset>+<len>`, `sync_data <path>`,
    /// `sync_dir <path>`, ...). Threads the open started may add calls after it returned; callers filter by path.
    fn reopen_traced(&mut self, options: Options) -> (durable_log::Result<()>, Vec<String>) {
        self.markers += 1;
        let marker = format!("/marker-{}", self.markers);
        let _ = self.sim.exists(Path::new(&marker));
        let result = self.reopen(options);
        let trace = self.sim.trace();
        let at = trace.iter().rposition(|l| l.starts_with(&format!("exists {marker}"))).expect("marker in the trace");
        (result, trace[at + 1..].to_vec())
    }

    fn info(&self) -> durable_log::Info {
        self.j().info()
    }

    fn generation(&self) -> u64 {
        self.info().generation.get()
    }

    /// Waits until the main preparer has `n` spares ready.
    fn wait_spares(&self, n: usize) {
        wait_for("spares", || self.info().main_spares_ready >= n);
    }

    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// The end of the last frame in the page cache: `(segment, offset)`.
    fn frontier(&self) -> (u64, u64) {
        let frames = self.frames();
        let f = frames.last().expect("a frame");
        (f.segment, f.offset + frame_len(f.payload.len()))
    }

    /// The close mark ending the page cache's frames: `(segment, its offset)`.
    fn close_mark(&self) -> (u64, u64) {
        let frames = self.frames();
        let f = frames.last().expect("a frame");
        assert_eq!((f.kind, f.seq), (ScannedKind::Checkpoint, 1), "the last frame is the close mark: {f:?}");
        (f.segment, f.offset)
    }

    /// E after a clean close: the end of the close mark.
    fn e(&self) -> (u64, u64) {
        let (seg, at) = self.close_mark();
        (seg, at + MARK)
    }

    /// Appends records until the frontier of the active segment is exactly `target`.
    fn fill_to(&mut self, target: u64) {
        let (seg, mut at) = self.frontier();
        assert!(target >= at + 32, "fill_to {target} from {at}");
        while at < target {
            let left = target - at;
            let f = if left >= FILL_FRAME + 32 { FILL_FRAME } else { left };
            let b = vec![0x5a; (f - 28) as usize];
            self.append(b);
            at += f;
        }
        assert_eq!(self.frontier(), (seg, target), "fill_to");
    }

    fn salt(&self) -> u64 {
        self.seed | 1
    }

    /// Writes `bytes` at `offset` of `path` in the page cache, as an earlier run would have left them.
    fn forge(&self, path: &Path, offset: u64, bytes: &[u8]) {
        self.sim.open(path, OpenMode::ReadWrite).unwrap().write_all_at(bytes, offset).unwrap();
    }

    /// `forge`, then a failed `fdatasync`: the pages read back but are clean in the cache and not on disk, as after a
    /// failed sync (spec 7).
    fn forge_failed_sync(&self, path: &Path, offset: u64, bytes: &[u8]) {
        let file = self.sim.open(path, OpenMode::ReadWrite).unwrap();
        file.write_all_at(bytes, offset).unwrap();
        self.sim.fail_next(SimOp::SyncData, &path.to_string_lossy(), io::ErrorKind::Other);
        assert!(file.sync_data().is_err());
    }

    /// Every acknowledged record is in the page cache with its bytes.
    fn assert_acked(&self, what: &str) {
        let records: BTreeMap<Position, Vec<u8>> = self
            .frames()
            .into_iter()
            .filter(|f| f.kind == ScannedKind::Record)
            .map(|f| (pos(&format!("g{}.{}", f.generation, f.seq)), f.payload))
            .collect();
        for (p, bytes) in &self.acked {
            match records.get(p) {
                Some(b) if b == bytes => {}
                Some(_) => panic!("{what}: {p} has other bytes"),
                None => panic!("{what}: {p} is missing"),
            }
        }
    }

    fn inspect(&self) -> durable_log::InspectReport {
        inspect_with(DIR, &self.env.after_crash(&self.sim)).expect("inspect")
    }

    fn reason(&self) -> Option<&'static str> {
        let report = self.inspect();
        assert_eq!(report.state == "clean", report.crash_reason.is_none());
        report.crash_reason
    }
}

/// The calls of `lines` that are writes to `path`, as `(offset, len)`.
fn writes_to(lines: &[String], path: &Path) -> Vec<(u64, u64)> {
    let prefix = format!("write {} @", path.display());
    lines
        .iter()
        .filter_map(|l| l.strip_prefix(&prefix))
        .map(|rest| {
            let rest = rest.split(' ').next().unwrap();
            let (off, len) = rest.split_once('+').unwrap();
            (off.parse().unwrap(), len.parse().unwrap())
        })
        .collect()
}

fn count(lines: &[String], prefix: &str) -> usize {
    lines.iter().filter(|l| l.starts_with(prefix)).count()
}

/// Spec 8 table, plan: one write of the close mark and the pad, one `fdatasync`, two directory fsyncs, nothing
/// created or removed.
#[test]
fn clean_reopen_writes_one_small_range() {
    let mut fx = create(1, opts(MIB));
    fx.appends(1);
    fx.wait_spares(1);
    fx.close().unwrap();
    let (seg, e) = fx.e();
    let (result, lines) = fx.reopen_traced(opts(MIB));
    result.unwrap();
    assert!(fx.info().opened_clean);
    let writes: Vec<&String> = lines.iter().filter(|l| l.starts_with("write ")).collect();
    assert_eq!(writes.len(), 1, "one write: {lines:#?}");
    assert_eq!(writes_to(&lines, &seg_path(seg)), vec![(e - MARK, MARK + PAD)], "{lines:#?}");
    let syncs: Vec<&String> = lines.iter().filter(|l| l.starts_with("sync_data ")).collect();
    assert_eq!(syncs.len(), 1, "{lines:#?}");
    assert!(syncs[0].starts_with(&format!("sync_data {}", seg_path(seg).display())), "{lines:#?}");
    assert_eq!(count(&lines, "sync_dir "), 2, "{lines:#?}");
    for prefix in ["remove ", "rename ", "create_dir "] {
        assert_eq!(count(&lines, prefix), 0, "{prefix}: {lines:#?}");
    }
    assert!(!lines.iter().any(|l| l.contains("CreateNew")), "{lines:#?}");
    fx.close().unwrap();
}

/// C7 rewrites the bytes from the certified end offset to E: a `Reaped`, a `Trimmed` and three idle `Checkpoint`
/// frames between the last record and the mark, all left clean in the cache and not on disk by a failed final sync,
/// reach the disk. The `Trimmed` frame names no segment (through 0), so C8 has nothing to unlink.
#[test]
fn clean_reopen_rewrites_every_internal_frame_after_the_last_record() {
    let mut fx = create(2, opts(MIB));
    fx.appends(3);
    // The forged frames before the new close mark (384 bytes) end at a sector boundary, so the mark's sector and
    // the sectors after it hold none of them.
    let (_, at) = fx.frontier();
    fx.fill_to((at + 1024).next_multiple_of(512) - 384);
    fx.close().unwrap();
    let (seg, at) = fx.close_mark();
    assert_eq!((at + 384) % 512, 0);
    let mark = fx.frames().pop().unwrap();
    let state = mark.payload.clone();
    let salt = fx.salt();
    let mut reaped = Vec::new();
    reaped.extend_from_slice(&u64_at(&state, 32).to_le_bytes());
    reaped.extend_from_slice(&u64_at(&state, 48).to_le_bytes());
    let mut forged = main_frame(salt, 4, 1, 0, &reaped);
    let mut trimmed = 0u64.to_le_bytes().to_vec();
    trimmed.extend_from_slice(&u64_at(&state, 48).to_le_bytes());
    forged.extend(main_frame(salt, 7, 1, 0, &trimmed));
    for _ in 0..3 {
        forged.extend(main_frame(salt, 3, 1, 0, &state));
    }
    forged.extend(main_frame(salt, 3, 1, 1, &state));
    let end = at + forged.len() as u64;
    fx.forge_failed_sync(&seg_path(seg), at, &forged);
    assert_ne!(fx.sim.read_disk(&seg_path(seg)).unwrap()[at as usize..end as usize], forged[..]);

    fx.reopen(opts(MIB)).unwrap();
    assert!(fx.info().opened_clean, "the forged close mark ends the prefix");
    let disk = fx.sim.read_disk(&seg_path(seg)).unwrap();
    assert_eq!(disk[at as usize..end as usize], forged[..], "the whole range is on disk after the open");
    fx.power_loss(2);
    let kinds: Vec<(ScannedKind, u64)> =
        fx.frames().iter().filter(|f| f.offset >= at).map(|f| (f.kind, f.seq)).collect();
    use ScannedKind::{Checkpoint as C, Reaped as R, Trimmed as T};
    assert_eq!(kinds, vec![(R, 0), (T, 0), (C, 0), (C, 0), (C, 0), (C, 1), (C, 2)]);
    fx.reopen(opts(MIB)).unwrap();
    fx.assert_acked("after the power loss");
    fx.close().unwrap();
}

/// R6: the generation and the sequence run on, and the spare is the same file.
#[test]
fn clean_reopen_keeps_generation_seq_and_spare() {
    let mut fx = create(3, opts(MIB));
    fx.appends(5);
    fx.wait_spares(1);
    fx.close().unwrap();
    let creates = fx.sim.op_count(SimOp::Create);
    fx.reopen(opts(MIB)).unwrap();
    let info = fx.info();
    assert!(info.opened_clean);
    assert_eq!(info.generation.get(), 1);
    assert_eq!(info.main_spares_ready, 1);
    assert_eq!(fx.sim.op_count(SimOp::Create), creates, "no file was created");
    assert_eq!(fx.append(record(3, 99)), pos("g1.6"));
    assert_eq!(fx.j().durable(), Some(pos("g1.5")));
    assert_eq!(fx.sim.op_count(SimOp::Create), creates, "the spare was kept");
    fx.close().unwrap();
    fx.assert_acked("after the clean reopen");
}

/// Clean restarts until the marks crossed two rollovers: with a kept spare (Background), and with `Explicit` and
/// none (each crossing then makes a short segment). The table keeps one entry; every open wrote one range in E's
/// segment. The `Explicit` half waits for unit C (short segments, `Explicit`), both halves for unit B (the close
/// mark is never an opening frame).
#[test]
fn clean_restart_loop_adds_no_table_entry() {
    for explicit in [false, true] {
        let mut options = opts(MIB);
        if explicit {
            options.prefill = Prefill::Explicit;
        }
        let mut fx = create_env(4, options.clone(), Some(64 * KIB));
        let start = fx.frontier().0;
        let mut opens = 0;
        while fx.frontier().0 < start + 2 {
            // Leave a little room in the active segment's data area, so restarts reach its end.
            let (seg, at) = fx.frontier();
            let size = fx.sim.read_cache(&seg_path(seg)).unwrap().len() as u64;
            if at + 2 * KIB < size - RESERVE {
                fx.fill_to(size - RESERVE - KIB);
            }
            if !explicit {
                fx.wait_spares(1);
            }
            fx.close().unwrap();
            let (e_seg, _) = fx.e();
            let (result, lines) = fx.reopen_traced(options.clone());
            result.unwrap_or_else(|e| panic!("explicit {explicit}, open {opens}: {e}"));
            opens += 1;
            assert!(fx.info().opened_clean, "explicit {explicit}, open {opens}");
            assert_eq!(fx.generation(), 1, "explicit {explicit}, open {opens}");
            assert_eq!(writes_to(&lines, &seg_path(e_seg)).len(), 1, "explicit {explicit}, open {opens}: {lines:#?}");
            assert_eq!(writes_to(&lines, &gen_path()).len(), 0, "explicit {explicit}: {lines:#?}");
            assert!(opens < 200, "explicit {explicit}: the marks never crossed two rollovers");
        }
        fx.close().unwrap();
        assert_eq!(fx.inspect().generations.len(), 1, "explicit {explicit}: one table entry");
        fx.reopen(options).unwrap();
        fx.assert_acked(&format!("explicit {explicit}"));
        fx.close().unwrap();
    }
}

/// The reopen half of unit B's `clean_close_at_a_segment_end_rolls_the_mark`. Waits for unit B: v1 put the close
/// mark into the reserve here.
#[test]
fn clean_close_at_a_segment_end_reopens_clean() {
    let mut fx = create(5, opts(MIB));
    fx.fill_to(MIB - RESERVE - 8);
    fx.wait_spares(1);
    fx.close().unwrap();
    let (seg, at) = fx.close_mark();
    assert_eq!((seg, at), (2, HEADER + MARK), "the close mark is the second frame of the next segment");
    fx.reopen(opts(MIB)).unwrap();
    assert!(fx.info().opened_clean);
    assert_eq!(fx.generation(), 1);
    let last = fx.frames().pop().unwrap();
    assert_eq!((last.segment, last.offset, last.kind, last.seq), (2, HEADER + 2 * MARK, ScannedKind::Checkpoint, 2));
    fx.close().unwrap();
    fx.reopen(opts(MIB)).unwrap();
    fx.assert_acked("after two clean reopens");
    fx.close().unwrap();
}

/// A close that leaves less than a mark's room in the data area: the close mark fits, the open mark does not.
fn close_with_8_bytes_left(seed: u64, size: u64, short_segment: Option<u64>, keep_spare: bool) -> Fx {
    let mut fx = create_then_short(seed, opts(size), short_segment);
    // The close mark goes at the frontier and leaves 8 bytes of data area.
    fx.fill_to(size - RESERVE - MARK - 8);
    fx.wait_spares(1);
    fx.close().unwrap();
    assert_eq!(fx.e(), (1, size - RESERVE - 8));
    if !keep_spare {
        fx.sim.remove_file(&seg_path(2)).unwrap();
        fx.sim.sync_dir(&dir().join("main")).unwrap();
    }
    fx
}

/// C7: the open mark never uses the reserve. With a kept spare it is that spare's opening frame; without one it
/// opens a new short segment (waits for unit C). The reserve of E's segment stays zero.
#[test]
fn open_mark_goes_into_a_kept_spare_or_a_short_segment() {
    for keep_spare in [true, false] {
        let mut fx = close_with_8_bytes_left(6, MIB, Some(64 * KIB), keep_spare);
        fx.reopen(opts(MIB)).unwrap();
        assert!(fx.info().opened_clean, "kept spare {keep_spare}");
        let first = fx.frames().into_iter().find(|f| f.segment == 2).expect("segment 2 has a frame");
        assert_eq!((first.offset, first.kind, first.seq), (HEADER, ScannedKind::Checkpoint, 2), "{keep_spare}");
        let size = fx.sim.read_cache(&seg_path(2)).unwrap().len() as u64;
        assert_eq!(size, if keep_spare { MIB } else { 64 * KIB }, "kept spare {keep_spare}");
        for (view, bytes) in
            [("cache", fx.sim.read_cache(&seg_path(1)).unwrap()), ("disk", fx.sim.read_disk(&seg_path(1)).unwrap())]
        {
            assert!(bytes[(MIB - RESERVE - 8) as usize..].iter().all(|&b| b == 0), "{view}: E's tail and reserve");
        }
        assert_eq!(fx.append(record(6, 0)).to_string(), format!("g1.{}", fx.acked.len()));
        fx.close().unwrap();
        fx.reopen(opts(MIB)).unwrap();
        assert_eq!(fx.generation(), 1);
        fx.assert_acked(&format!("kept spare {keep_spare}"));
        fx.close().unwrap();
    }
}

/// A clean open without room for its mark and without space for a short segment fails with `NoSpace`; it never
/// becomes a crash open. Waits for unit C.
#[test]
fn clean_open_without_room_or_space_is_nospace() {
    let mut fx = close_with_8_bytes_left(7, MIB, Some(64 * KIB), false);
    fx.sim.fail_while(SimOp::Create, "/j/main/", io::ErrorKind::StorageFull);
    let err = fx.reopen(opts(MIB)).expect_err("no room for the open mark");
    assert!(matches!(err, durable_log::Error::NoSpace), "{err:?}");
    fx.journal = None;
    fx.wait_threads();
    assert_eq!(fx.inspect().state, "clean");
    fx.sim.clear_faults();
    fx.reopen(opts(MIB)).unwrap();
    assert!(fx.info().opened_clean);
    assert_eq!(fx.generation(), 1);
    fx.close().unwrap();
}

/// The open mark's short segment is never larger than the journal's segments. Options reject segments under
/// 1 MiB, so the test hook sets a short size (2 MiB) above the segment size (1 MiB): the short segment is 1 MiB.
#[test]
fn open_marks_short_segment_is_at_most_segment_size() {
    let size = MIB;
    let mut fx = close_with_8_bytes_left(21, size, Some(2 * MIB), false);
    fx.reopen(opts(size)).unwrap();
    assert!(fx.info().opened_clean);
    assert_eq!(fx.sim.read_cache(&seg_path(2)).unwrap().len() as u64, size);
    let first = fx.frames().into_iter().find(|f| f.segment == 2).expect("segment 2 has a frame");
    assert_eq!((first.offset, first.kind, first.seq), (HEADER, ScannedKind::Checkpoint, 2));
    fx.close().unwrap();
}

/// An I/O error other than ENOSPC while making the open mark's short segment fails the open with that I/O
/// failure, never `NoSpace`.
#[test]
fn clean_open_short_segment_io_error_is_not_nospace() {
    let mut fx = close_with_8_bytes_left(22, MIB, Some(64 * KIB), false);
    fx.sim.fail_while(SimOp::Create, "/j/main/", io::ErrorKind::PermissionDenied);
    let err = fx.reopen(opts(MIB)).expect_err("the short segment cannot be made");
    // The true source and the path of the call that failed.
    match &err {
        durable_log::Error::Io { path, source } => {
            assert_eq!(source.kind(), io::ErrorKind::PermissionDenied, "{err:?}");
            assert!(path.starts_with(dir().join("main")) && path.extension().is_some(), "{err:?}");
        }
        _ => panic!("expected Io: {err:?}"),
    }
    fx.journal = None;
    fx.wait_threads();
    fx.sim.clear_faults();
    fx.reopen(opts(MIB)).unwrap();
    assert!(fx.info().opened_clean);
    fx.close().unwrap();
}

/// A kill between the activation of the open mark's short segment and its sync: the next open is a crash open.
/// Waits for unit C.
#[test]
fn kill_inside_the_open_marks_activation_is_a_crash_open() {
    let mut fx = close_with_8_bytes_left(8, MIB, Some(64 * KIB), false);
    fx.env = fx.env.after_crash(&fx.sim);
    fx.env.failpoints.set("open.short.after_activate", FailAction::Hold, 0);
    let env = fx.env.clone();
    let opening = thread::spawn(move || Journal::open_with(DIR, opts(MIB), &env).map(drop));
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held("open.short.after_activate"));
    fx.sim.kill();
    fx.env.failpoints.release("open.short.after_activate");
    assert!(opening.join().unwrap().is_err(), "the killed open fails");
    fx.wait_threads();
    fx.reopen(opts(MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    assert_eq!(fx.generation(), 2);
    fx.assert_acked("after the crash open");
    fx.close().unwrap();
}

/// A close on a full disk with no room for its mark leaves no mark (spec 5.2), so the next open is a crash open.
/// Waits for units B and C.
#[test]
fn close_on_a_full_disk_without_room_then_open_is_a_crash_open() {
    let mut fx = create_then_short(9, opts(MIB), Some(64 * KIB));
    fx.wait_spares(1);
    // Roll into segment 2; from then on no file can be created, so no spare follows it.
    fx.fill_to(MIB - RESERVE - 64);
    fx.sim.fail_while(SimOp::Create, "/j/main/", io::ErrorKind::StorageFull);
    fx.append(vec![1; 200]);
    assert_eq!(fx.frontier().0, 2);
    // Fill the data area exactly; the barrier's `Checkpoint` then takes the reserve.
    fx.fill_to(MIB - RESERVE - 64);
    fx.append_durable(vec![2; 64 - 28]);
    assert_eq!(
        fx.frontier(),
        (2, MIB - RESERVE + MARK),
        "the data area is full and the barrier's Checkpoint is in the reserve"
    );
    fx.close().unwrap();
    assert!(fx.frames().iter().all(|f| f.seq != 1 || f.kind != ScannedKind::Checkpoint), "no close mark");
    fx.sim.clear_faults();
    fx.reopen(opts(MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    assert_eq!(fx.generation(), 2);
    fx.assert_acked("after the crash open");
    fx.close().unwrap();
}

/// C7: the open mark is on disk before any thread runs.
#[test]
fn open_mark_is_synced_before_any_append() {
    let mut fx = create(10, opts(MIB));
    fx.appends(4);
    fx.close().unwrap();
    let (seg, e) = fx.e();
    fx.env = fx.env.after_crash(&fx.sim);
    fx.env.failpoints.set("open.clean.after_sync", FailAction::Hold, 0);
    let env = fx.env.clone();
    let opening = thread::spawn(move || Journal::open_with(DIR, opts(MIB), &env));
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held("open.clean.after_sync"));
    let disk = fx.sim.disk_snapshot();
    let frames = scan_main(&*disk, dir()).unwrap();
    let last = frames.last().unwrap();
    assert_eq!((last.segment, last.offset, last.kind, last.seq), (seg, e, ScannedKind::Checkpoint, 2));
    fx.env.failpoints.release("open.clean.after_sync");
    fx.journal = Some(opening.join().unwrap().unwrap());
    assert!(fx.info().opened_clean);
    fx.close().unwrap();
}

/// A power loss after a clean open keeps a sector of the new run's records more than 1 MiB after E and drops the
/// ones before it. The open mark on disk ends the prefix, so the next open is a crash open, and the stale sector is
/// never read.
#[test]
fn power_loss_after_clean_open_is_a_crash_open() {
    let options = opts(4 * MIB);
    // Segment 1 has the full 4 MiB (R8: else a new journal starts in a 1 MiB short segment).
    let mut fx = create_env(11, options.clone(), Some(4 * MIB));
    fx.appends(3);
    fx.close().unwrap();
    fx.reopen(options.clone()).unwrap();
    assert!(fx.info().opened_clean);
    let (seg, e2) = fx.frontier();
    for i in 0..7 {
        fx.append(vec![i as u8 + 1; 200 * KIB as usize]);
    }
    // The disk as a power loss leaves it: the synced state, plus one later sector of the new records.
    let later = (e2 + MIB + 2 * PAD).next_multiple_of(512);
    let sector = fx.sim.read_cache(&seg_path(seg)).unwrap()[later as usize..(later + 512) as usize].to_vec();
    assert!(sector.iter().any(|&b| b != 0));
    let disk = fx.sim.disk_snapshot();
    let f = disk.open(&seg_path(seg), OpenMode::ReadWrite).unwrap();
    f.write_all_at(&sector, later).unwrap();
    f.sync_data().unwrap();
    drop(f);
    fx.kill();
    fx.sim = disk;
    // The new run's records were never synced: the power loss took them.
    fx.acked.retain(|p, _| *p <= pos("g1.3"));
    fx.reopen(options).unwrap();
    assert!(!fx.info().opened_clean, "a crash open");
    assert_eq!(fx.generation(), 2);
    let cache = fx.sim.read_cache(&seg_path(seg)).unwrap();
    assert!(cache[later as usize..(later + 512) as usize].iter().all(|&b| b == 0), "the stale sector is gone");
    let records: Vec<ScannedFrame> = fx.frames().into_iter().filter(|f| f.kind == ScannedKind::Record).collect();
    assert_eq!(records.len(), 3, "only the records of the first run");
    fx.assert_acked("after the power loss");
    fx.close().unwrap();
}

/// Every storage call of a clean open, cut by a kill and by a power loss: the next open succeeds, every record is
/// there, and no position is issued twice.
#[test]
fn kill_inside_clean_open_at_every_call() {
    for power_loss in [false, true] {
        let mut finished = false;
        for n in 1..500u64 {
            let mut fx = create(12, opts(MIB));
            fx.appends(3);
            fx.append_durable(record(12, 3));
            fx.wait_spares(1);
            fx.close().unwrap();
            let last = *fx.acked.keys().last().unwrap();
            fx.sim.crash_at_op(n, if power_loss { Crash::PowerLoss(n) } else { Crash::Kill });
            let opened = fx.reopen(opts(MIB));
            finished = opened.is_ok();
            fx.journal = None;
            fx.wait_threads();
            fx.sim.crash_at_op(u64::MAX, Crash::Kill);
            fx.reopen(opts(MIB)).unwrap_or_else(|e| panic!("power loss {power_loss}, call {n}: {e}"));
            fx.assert_acked(&format!("power loss {power_loss}, call {n}"));
            let p = fx.append(record(12, 4));
            assert!(p > last, "power loss {power_loss}, call {n}: {p} after {last}");
            let generation = p.generation().get();
            assert!(generation == 1 || !fx.info().opened_clean, "power loss {power_loss}, call {n}");
            fx.close().unwrap();
            if finished {
                break;
            }
        }
        assert!(finished, "the clean open never got past the crash points");
    }
}

/// Spec 8, case 3: the close mark's own sync failed. The clean open in the same boot rewrites the mark and syncs
/// it, so it is on disk before the open returns.
#[test]
fn failed_close_mark_sync_then_clean_open_rewrites_it() {
    let mut fx = create(13, opts(MIB));
    fx.appends(3);
    // The mark crosses a sector boundary: its first 64 bytes lie in a sector that no write at or after E touches.
    let (_, at) = fx.frontier();
    fx.fill_to((at + 1024).next_multiple_of(512) - 64);
    fx.close().unwrap();
    let (seg, at) = fx.close_mark();
    let mark = fx.sim.read_cache(&seg_path(seg)).unwrap()[at as usize..(at + MARK) as usize].to_vec();
    // As if the mark's sync had failed: the mark reads back but is not on disk.
    fx.forge(&seg_path(seg), at, &[0; MARK as usize]);
    fx.sim.open(&seg_path(seg), OpenMode::ReadWrite).unwrap().sync_data().unwrap();
    fx.forge_failed_sync(&seg_path(seg), at, &mark);
    assert_ne!(fx.sim.read_disk(&seg_path(seg)).unwrap()[at as usize..(at + MARK) as usize], mark[..]);
    fx.reopen(opts(MIB)).unwrap();
    assert!(fx.info().opened_clean);
    assert_eq!(fx.sim.read_disk(&seg_path(seg)).unwrap()[at as usize..(at + MARK) as usize], mark[..]);
    fx.power_loss(13);
    let close_marks = fx.frames().iter().filter(|f| f.kind == ScannedKind::Checkpoint && f.seq == 1).count();
    assert_eq!(close_marks, 1, "the close mark survived the power loss");
    fx.reopen(opts(MIB)).unwrap();
    fx.assert_acked("after the power loss");
    fx.close().unwrap();
}

/// A torn tail without a close mark, whose zeroing sync fails: the next open is a crash open again, and later
/// clean restarts and a power loss lose no barrier record.
#[test]
fn failed_zero_sync_after_ordinary_frames_stays_a_crash_state() {
    let mut fx = create(14, opts(MIB));
    fx.appends(2);
    fx.append_durable(record(14, 2));
    let (seg, at) = fx.frontier();
    fx.appends(3);
    fx.kill();
    // Tear the last record: a non-zero tail after E.
    fx.acked.retain(|p, _| *p <= pos("g1.3"));
    fx.forge(&seg_path(seg), at + 30, &[0xff; 3]);
    fx.sim.fail_next(SimOp::SyncData, "/j/main/", io::ErrorKind::Other);
    assert!(fx.reopen(opts(MIB)).is_err(), "the zeroing sync failed");
    fx.journal = None;
    fx.wait_threads();
    assert!(fx.reason().is_some_and(|r| r.starts_with("a:")), "no close mark ends the prefix");
    fx.reopen(opts(MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    fx.close().unwrap();
    fx.reopen(opts(MIB)).unwrap();
    assert!(fx.info().opened_clean);
    fx.power_loss(14);
    fx.reopen(opts(MIB)).unwrap();
    fx.assert_acked("after the power loss");
    fx.close().unwrap();
}

/// One variant of `failed_zero_sync_after_a_close_mark_leaves_no_stale_byte`: what lies after the close mark.
#[derive(Clone, Copy, Debug)]
enum Stale {
    /// A torn open mark at E.
    OpenMark,
    /// A torn `GenerationStart` at E, without its table entry: the case the pad is for (spec 8, case 1).
    GenerationStart,
    /// Fixture `torn-generation-start` (v1): a torn `GenerationStart` with its table entry.
    FixtureTornGenerationStart,
    /// Fixture `reaped-after-mark` (v1): a `Reaped` frame after the mark.
    FixtureReapedAfterMark,
}

/// Spec 8, case 1. After a close mark, the bytes of a torn frame at E; the crash open's zeroing sync fails; the
/// next open in the same boot reads zeros in the cache. Then the disk is zero above the frontier, and a power loss
/// with another open loses nothing. Each variant also with only the frame's part in its second sector kept.
#[test]
fn failed_zero_sync_after_a_close_mark_leaves_no_stale_byte() {
    use Stale::*;
    for stale in [OpenMark, GenerationStart, FixtureTornGenerationStart, FixtureReapedAfterMark] {
        for second_sector_only in [false, true] {
            let what = format!("{stale:?}, second sector only {second_sector_only}");
            let mut fx = match stale {
                FixtureTornGenerationStart => {
                    from_fixture(15, include_bytes!("fixtures/v1/torn-generation-start.dlogfix"))
                }
                FixtureReapedAfterMark => from_fixture(15, include_bytes!("fixtures/v1/reaped-after-mark.dlogfix")),
                _ => {
                    let mut fx = create(15, opts(MIB));
                    fx.appends(3);
                    // A frame at E crosses a sector boundary. For the `GenerationStart`, the boundary is where an
                    // open mark at E ends, so its last 40 bytes lie in a sector the open mark does not touch: only
                    // the pad covers them (sectors, like pages, reach the disk whole).
                    let before = if matches!(stale, GenerationStart) { MARK } else { 32 };
                    let (_, at) = fx.frontier();
                    fx.fill_to((at + 1024).next_multiple_of(512) - before - MARK);
                    fx.close().unwrap();
                    fx
                }
            };
            let main = scan_main(&*fx.sim, dir()).unwrap();
            let salt = u64::from_le_bytes(fx.sim.read_cache(&gen_path()).unwrap()[10..18].try_into().unwrap());
            // E: the end of the close mark; for the fixture with a `Reaped` frame after it, the end of that frame.
            let mark_at = main.iter().rposition(|f| f.kind == ScannedKind::Checkpoint && f.seq == 1).unwrap();
            let mark = &main[mark_at];
            // A v1 close mark is 88 bytes long.
            let (seg, e) = (mark.segment, mark.offset + frame_len(mark.payload.len()));
            let path = seg_path(seg);
            // The stale frame's length at E. The forged ones are written whole, then torn below.
            let len = match stale {
                FixtureReapedAfterMark => {
                    let r = &main[mark_at + 1];
                    assert_eq!((r.kind, r.offset), (ScannedKind::Reaped, e), "{what}");
                    frame_len(16)
                }
                // v1's `GenerationStart`; the fixture holds a torn prefix of it.
                FixtureTornGenerationStart => frame_len(88),
                OpenMark => {
                    let frame = main_frame(salt, 3, mark.generation, 2, &mark.payload);
                    fx.forge(&path, e, &frame);
                    frame.len() as u64
                }
                GenerationStart => {
                    // Non-zero all through, so every piece of it is a stale byte.
                    let mut payload = vec![0x11u8; 104];
                    payload[0..8].copy_from_slice(&(mark.generation + 1).to_le_bytes());
                    let frame = main_frame(salt, 5, mark.generation + 1, 0, &payload);
                    fx.forge(&path, e, &frame);
                    frame.len() as u64
                }
            };
            // A torn frame: the part in its first sector, or only the part in its second sector.
            let boundary = (e + 1).next_multiple_of(512);
            let crosses = boundary < e + len;
            let tear = matches!(stale, OpenMark | GenerationStart) || second_sector_only;
            if tear && crosses {
                if second_sector_only {
                    fx.forge(&path, e, &vec![0u8; (boundary - e) as usize]);
                } else {
                    fx.forge(&path, boundary, &vec![0u8; (e + len - boundary) as usize]);
                }
            }
            // A torn frame after the mark with no table entry for a new generation leaves a clean state once the
            // cache reads zeros. The v1 open of `torn-generation-start` had appended its entry: condition d.
            let clean_after = match stale {
                OpenMark | GenerationStart => true,
                FixtureReapedAfterMark => second_sector_only && crosses,
                FixtureTornGenerationStart => false,
            };
            fx.sim.open(&path, OpenMode::ReadWrite).unwrap().sync_data().unwrap();
            fx.acked = records_of(&scan_main(&*fx.sim, dir()).unwrap());

            assert!(fx.reason().is_some(), "{what}: the stale bytes make it a crash state");
            fx.sim.fail_next(SimOp::SyncData, "/j/main/", io::ErrorKind::Other);
            assert!(fx.reopen(opts(MIB)).is_err(), "{what}: the zeroing sync fails");
            fx.journal = None;
            fx.wait_threads();
            fx.reopen(opts(MIB)).unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(fx.info().opened_clean, clean_after, "{what}: the cache reads zeros after the close mark");
            let (fseg, frontier) = fx.frontier();
            let disk = fx.sim.read_disk(&seg_path(fseg)).unwrap();
            if let Some(i) = disk[frontier as usize..].iter().position(|&b| b != 0) {
                panic!("{what}: a stale byte on disk at {} above the frontier {frontier}", frontier + i as u64);
            }
            fx.power_loss(15);
            fx.reopen(opts(MIB)).unwrap_or_else(|e| panic!("{what}: after the power loss: {e}"));
            fx.assert_acked(&what);
            fx.close().unwrap();
        }
    }
}

fn records_of(frames: &[ScannedFrame]) -> BTreeMap<Position, Vec<u8>> {
    frames
        .iter()
        .filter(|f| f.kind == ScannedKind::Record)
        .map(|f| (pos(&format!("g{}.{}", f.generation, f.seq)), f.payload.clone()))
        .collect()
}

/// Condition e: a non-zero byte within 1 MiB after the close mark.
#[test]
fn nonzero_probe_makes_it_a_crash_state() {
    let mut fx = create(16, opts(4 * MIB));
    fx.appends(3);
    fx.close().unwrap();
    assert_eq!(fx.inspect().state, "clean");
    let (seg, e) = fx.e();
    fx.forge(&seg_path(seg), e + MIB - 8, &[1]);
    assert!(fx.reason().is_some_and(|r| r.starts_with("e:")), "{:?}", fx.reason());
    fx.reopen(opts(4 * MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    assert_eq!(fx.generation(), 2);
    fx.close().unwrap();
}

/// Condition c: a main segment after E's is activated.
#[test]
fn activated_later_segment_makes_it_a_crash_state() {
    let mut fx = create(17, opts(MIB));
    fx.appends(3);
    fx.wait_spares(1);
    fx.close().unwrap();
    // Activated with first seq 1, so the walk does not enter it: E stays at the close mark.
    fx.forge(&seg_path(2), 0, &activated_header(2, fx.salt(), 1));
    assert!(fx.reason().is_some_and(|r| r.starts_with("c:")), "{:?}", fx.reason());
    fx.reopen(opts(MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    assert_eq!(fx.generation(), 2);
    fx.close().unwrap();
}

/// Condition d: the `generations` table has a torn last entry.
#[test]
fn torn_table_entry_makes_it_a_crash_state() {
    let mut fx = create(18, opts(MIB));
    fx.appends(3);
    fx.close().unwrap();
    let len = fx.sim.read_cache(&gen_path()).unwrap().len() as u64;
    fx.forge(&gen_path(), len, &[0x77; 32]);
    assert!(fx.reason().is_some_and(|r| r.starts_with("d:")), "{:?}", fx.reason());
    fx.reopen(opts(MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    assert_eq!(fx.generation(), 2);
    fx.close().unwrap();
}

/// Condition b: a close mark that does not certify the last position of the walk. Built by hand: a record where the
/// close mark was, then the same close mark after it, so the mark still ends the prefix (a) but certifies the record
/// before. The inspector names b, and the open is a crash open.
#[test]
fn mark_that_does_not_certify_the_last_record_is_a_crash_state() {
    let mut fx = create(24, opts(MIB));
    fx.appends(3);
    fx.close().unwrap();
    assert_eq!(fx.reason(), None, "clean before the forgery");
    let (seg, at) = fx.close_mark();
    let mark = fx.frames().pop().expect("the close mark");
    let salt = fx.salt();
    let mut forged = main_frame(salt, 1, mark.generation, 4, b"after the mark's position");
    forged.extend(main_frame(salt, 3, mark.generation, 1, &mark.payload));
    fx.forge(&seg_path(seg), at, &forged);
    assert_eq!(fx.close_mark(), (seg, at + forged.len() as u64 - MARK), "the mark still ends the prefix");
    assert!(fx.reason().is_some_and(|r| r.starts_with("b:")), "{:?}", fx.reason());
    fx.reopen(opts(MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    assert_eq!(fx.generation(), 2);
    fx.close().unwrap();
    fx.assert_acked("after the crash open");
}

/// Dropping the last handle without `close`, then a process exit before the mark: a crash open. Waits for unit B
/// (`close.before_mark`).
#[test]
fn drop_without_close_then_exit_is_a_crash_open() {
    let mut fx = create(19, opts(MIB));
    fx.append_durable(record(19, 0));
    fx.env.failpoints.set("close.before_mark", FailAction::Hold, 0);
    fx.journal = None;
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held("close.before_mark"));
    fx.sim.kill();
    fx.env.failpoints.release("close.before_mark");
    fx.wait_threads();
    fx.reopen(opts(MIB)).unwrap();
    assert!(!fx.info().opened_clean);
    assert_eq!(fx.generation(), 2);
    fx.assert_acked("after the crash open");
    fx.close().unwrap();
}

/// Spec 8, case 6: the previous run's preparer renamed its spare and stopped before the directory fsync. The clean
/// open keeps the spare and fsyncs `main/` (C7), so a barrier record that rolls into it survives a power loss.
#[test]
fn kept_spare_rename_is_made_durable_by_the_clean_open() {
    for seed in 0..8 {
        let mut fx = create(seed, opts(MIB));
        fx.appends(2);
        fx.wait_spares(1);
        fx.close().unwrap();
        // The spare again, renamed into place without the directory fsync, as a preparer stopped at
        // `preparer.after_rename` leaves it.
        let main = dir().join("main");
        let bytes = fx.sim.read_cache(&seg_path(2)).unwrap();
        fx.sim.remove_file(&seg_path(2)).unwrap();
        fx.sim.sync_dir(&main).unwrap();
        let tmp = main.join(format!("{:020}.seg.tmp", 2));
        let f = fx.sim.open(&tmp, OpenMode::CreateNew).unwrap();
        f.write_all_at(&bytes, 0).unwrap();
        f.sync_data().unwrap();
        drop(f);
        fx.sim.rename(&tmp, &seg_path(2)).unwrap();

        fx.reopen(opts(MIB)).unwrap();
        assert!(fx.info().opened_clean);
        assert_eq!(fx.info().main_spares_ready, 1, "seed {seed}: the spare was kept");
        // The next spare's fill waits, so its directory fsync cannot make the kept spare's name durable.
        fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
        fx.fill_to(MIB - RESERVE - 64);
        let p = fx.append_durable(vec![3; 1000]);
        assert_eq!(fx.frontier().0, 2, "seed {seed}: the barrier record is in the kept spare");
        let fp = fx.env.failpoints.clone();
        bounded(move || fp.wait_until_held("preparer.after_fill"));
        fx.sim.power_loss(seed);
        fx.env.failpoints.release("preparer.after_fill");
        fx.journal = None;
        fx.wait_threads();
        fx.reopen(opts(MIB)).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert!(records_of(&fx.frames()).contains_key(&p), "seed {seed}: the barrier record {p} survived");
        fx.close().unwrap();
    }
}

/// RF 3: a clean reopen with another `segment_size` unlinks the old spare and still writes one small range.
#[test]
fn clean_reopen_with_another_segment_size_drops_the_old_spare() {
    let mut fx = create(20, opts(MIB));
    fx.appends(3);
    fx.wait_spares(1);
    fx.close().unwrap();
    let (seg, e) = fx.e();
    let (result, lines) = fx.reopen_traced(opts(2 * MIB));
    result.unwrap();
    assert!(fx.info().opened_clean);
    assert_eq!(writes_to(&lines, &seg_path(seg)), vec![(e - MARK, MARK + PAD)], "{lines:#?}");
    let removes: Vec<&String> = lines.iter().filter(|l| l.starts_with("remove ")).collect();
    assert_eq!(removes.len(), 1, "{lines:#?}");
    assert!(removes[0].starts_with(&format!("remove {}", seg_path(2).display())), "{lines:#?}");
    // The preparer makes a new spare of the new size under the same id.
    fx.wait_spares(1);
    assert_eq!(fx.sim.read_cache(&seg_path(2)).unwrap().len() as u64, 2 * MIB);
    fx.close().unwrap();
    fx.reopen(opts(2 * MIB)).unwrap();
    fx.assert_acked("after the size change");
    fx.close().unwrap();
}

/// C6 keeps the reap spare, and the reap preparer starts with it: three clean reopens with a TTL make no new reap
/// file (and no new main file).
#[test]
fn clean_reopen_with_a_ttl_reuses_the_reap_spare() {
    let mut options = opts(MIB);
    options.reap_ttl = Some(Duration::from_secs(3600));
    let mut fx = create(23, options.clone());
    fx.appends(3);
    fx.wait_spares(1);
    wait_for("the reap spare", || fx.info().reap_spare_ready);
    fx.close().unwrap();
    let reap_dir = dir().join("reap");
    let reap_files = fx.sim.list(&reap_dir).unwrap();
    assert_eq!(reap_files.len(), 1, "one reap spare: {reap_files:?}");
    let creates = fx.sim.op_count(SimOp::Create);
    for cycle in 0..3 {
        fx.reopen(options.clone()).unwrap();
        assert!(fx.info().opened_clean, "cycle {cycle}");
        fx.wait_spares(1);
        wait_for("the reap spare", || fx.info().reap_spare_ready);
        assert_eq!(fx.sim.list(&reap_dir).unwrap(), reap_files, "cycle {cycle}: the reap spare is the same file");
        assert_eq!(fx.sim.op_count(SimOp::Create), creates, "cycle {cycle}: no file was created");
        fx.close().unwrap();
    }
    fx.reopen(options).unwrap();
    fx.assert_acked("after the clean reopens");
    fx.close().unwrap();
}
