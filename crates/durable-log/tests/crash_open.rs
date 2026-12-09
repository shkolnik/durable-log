#![cfg(feature = "fault-injection")]
//! The crash open without sealing (spec 8, steps 6 and 9, "without R7") and the short first segment of a new journal
//! (spec 6.3, R8), on simulated storage (plan v0.2 gate 2, unit E).

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedFrame, ScannedKind, TestFrame, overwrite_main_frame, scan_main};
use durable_log::{
    Class, Crash, Error, FailAction, Journal, Limits, Options, Position, Prefill, SimOp, SimStorage, Start, Storage,
    TestEnv, inspect_with,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const DIR: &str = "/j";
/// A segment header.
const HEADER: u64 = 64;
/// A `GenerationStart` frame (revision 2).
const GS_FRAME: u64 = 136;
/// The reserve at the end of every main segment.
const RESERVED_TAIL: u64 = 192;
/// The short segments of these tests, below `segment_size`, so a short segment is told apart by its length.
const SHORT: u64 = 64 * KIB as u64;

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn pos(generation: u64, seq: u64) -> Position {
    format!("g{generation}.{seq}").parse().unwrap()
}

/// The length of a frame with a `len`-byte payload.
fn frame_len(len: usize) -> u64 {
    (28 + len as u64).next_multiple_of(8)
}

/// Segments of `segment_size`; records up to 512 KiB.
fn options(segment_size: usize) -> Options {
    let mut o = Options::default();
    o.segment_size = segment_size as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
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

/// Waits until a thread is parked at the `Hold` point `name`; the deadline only turns a hang into a failure.
fn held(env: &TestEnv, name: &'static str) {
    let failpoints = env.failpoints.clone();
    bounded(move || failpoints.wait_until_held(name));
}

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + HANG;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

/// One journal directory on simulated storage across opens and crashes.
struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

/// A new journal whose short segments are `short` bytes (`None`: the default, 1 MiB). `arm` runs on the test env
/// before the open.
fn create(seed: u64, options: Options, short: Option<u64>, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (mut env, sim, _clock) = TestEnv::sim(seed);
    env.short_segment = short;
    arm(&env);
    let journal = Journal::open_with(DIR, options, &env).expect("create");
    Fx { env, sim, rt: rt(), journal: Some(journal) }
}

impl Fx {
    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, bytes: Vec<u8>) -> Position {
        self.block(self.j().append(bytes, Class::Durable)).expect("append")
    }

    fn append_durable(&self, bytes: Vec<u8>) -> Position {
        self.block(self.j().append_durable(bytes, Class::Durable)).expect("append_durable")
    }

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    fn close(&mut self) {
        let journal = self.journal.take().expect("open");
        self.block(journal.close()).expect("close");
        self.wait_threads();
    }

    /// A process kill: the page cache survives, dirty. `release` names held failure points to let go after it, so
    /// the dead journal's threads can exit.
    fn kill(&mut self, release: &[&str]) {
        self.sim.kill();
        for name in release {
            self.env.failpoints.release(name);
        }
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

    fn generation(&self) -> u64 {
        self.j().info().generation.get()
    }

    /// Every valid main frame in the page cache.
    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// Records in the page cache by position.
    fn records(&self) -> BTreeMap<Position, Vec<u8>> {
        self.frames()
            .iter()
            .filter(|f| f.kind == ScannedKind::Record)
            .map(|f| (pos(f.generation, f.seq), f.payload.clone()))
            .collect()
    }

    /// Writes `bytes` at `offset` of `path` in the page cache, as a crash would have left them.
    fn forge(&self, path: &Path, offset: u64, bytes: &[u8]) {
        let file = self.sim.open(path, durable_log::OpenMode::ReadWrite).unwrap();
        file.write_all_at(bytes, offset).unwrap();
    }
}

/// The end of the last valid frame in segment `id`: where the valid prefix ends if the walk stops there.
fn end_of_frames(frames: &[ScannedFrame], id: u64) -> u64 {
    frames.iter().filter(|f| f.segment == id).map(|f| f.offset + frame_len(f.payload.len())).max().unwrap_or(HEADER)
}

/// The generation in a main segment header.
fn header_generation(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[32..40].try_into().unwrap())
}

/// The flags of a `GenerationStart` payload (its last 8 of 104 bytes).
fn gs_flags(f: &ScannedFrame) -> u64 {
    assert_eq!(f.kind, ScannedKind::GenerationStart);
    assert_eq!(f.payload.len(), 104, "a revision 2 GenerationStart");
    u64::from_le_bytes(f.payload[96..104].try_into().unwrap())
}

fn first_nonzero(bytes: &[u8], from: u64) -> Option<u64> {
    bytes[from as usize..].iter().position(|&b| b != 0).map(|i| from + i as u64)
}

/// Bytes of a record whose frame is `frame` bytes long (a multiple of 8, at least 32).
fn record_of_frame(frame: u64, fill: u8) -> Vec<u8> {
    vec![fill; frame as usize - 28]
}

/// The crash state of the "no room" tests: 1 MiB segments and 64 KiB short segments, so segment 1 is short. Its
/// data area is filled until less than a `GenerationStart` is left, with the preparer held so no spare is ever
/// ready (an internal frame that does not fit then goes into the reserve, not into a new segment). Then a kill.
/// Returns the fixture and the two records, the second one barrier-confirmed.
fn no_room_state(seed: u64) -> (Fx, Position, Position) {
    let mut fx = create(seed, options(MIB), Some(SHORT), |env| {
        env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    });
    // Segment 1's records start after its header and `GenerationStart`; its data area ends at the reserve.
    let data = SHORT - RESERVED_TAIL - (HEADER + GS_FRAME);
    let a = fx.append(record_of_frame(8 * KIB as u64, 1));
    // Leaves 104 bytes: room for the `Checkpoint` that certifies `b` (96), then less than a `GenerationStart`.
    let b = fx.append_durable(record_of_frame(data - 8 * KIB as u64 - 104, 2));
    assert_eq!((a, b), (pos(1, 1), pos(1, 2)));
    fx.kill(&["preparer.after_fill"]);
    let frames = fx.frames();
    assert!(frames.iter().all(|f| f.segment == 1), "the writer stayed in segment 1");
    let room = (SHORT - RESERVED_TAIL).saturating_sub(end_of_frames(&frames, 1));
    assert!(room < GS_FRAME, "the state has room for the frame");
    (fx, a, b)
}

/// A kill leaves a 3 MiB tail in a 4 MiB segment with stale frames in it. The crash open zeroes all of it, on disk
/// too, whatever lies beyond the first MiB.
#[test]
fn crash_open_zeroes_the_whole_tail() {
    let segment = 4 * MIB as u64;
    let mut fx = create(1, options(4 * MIB), Some(SHORT), |_| {});
    // Segment 1 is short: the first 300 KiB record rolls into segment 2, a full-size spare.
    let mut acked = BTreeMap::new();
    for i in 0..3u8 {
        let bytes = vec![i; 300 * KIB];
        acked.insert(fx.append(bytes.clone()), bytes);
    }
    let bytes = vec![9; 100];
    acked.insert(fx.append_durable(bytes.clone()), bytes);
    fx.kill(&[]);
    let frames = fx.frames();
    assert!(frames.iter().any(|f| f.segment == 2), "the records rolled into segment 2");
    let e = end_of_frames(&frames, 2);
    assert!(segment - e > 3 * MIB as u64 - 100 * KIB as u64, "a tail of about 3 MiB");

    // Stale bytes above E, as a crash leaves them: a torn frame at E, and whole frames with valid CRCs well past the
    // first MiB of the tail and in the reserve.
    fx.forge(&seg_path(2), e, &[0xAB; 40]);
    let stale = [e + MIB as u64 + 4096, segment - RESERVED_TAIL - 4096, segment - RESERVED_TAIL];
    for (k, &at) in stale.iter().enumerate() {
        let frame = TestFrame::Record { generation: 1, seq: 100 + k as u64, bytes: &[0xCD; 64] };
        overwrite_main_frame(&*fx.sim, dir(), 2, at, frame).unwrap();
    }

    fx.reopen(options(4 * MIB)).unwrap();
    assert_eq!(fx.generation(), 2);
    let gs = fx.frames().into_iter().find(|f| f.kind == ScannedKind::GenerationStart && f.generation == 2).unwrap();
    assert_eq!((gs.segment, gs.offset), (2, e), "case a: the GenerationStart goes at E");
    fx.close();
    let after_gs = e + GS_FRAME;
    let cache = fx.sim.read_cache(&seg_path(2)).unwrap();
    let disk = fx.sim.read_disk(&seg_path(2)).unwrap();
    assert_eq!(disk.len() as u64, segment);
    // The close (and what this run wrote) lies below the stale frames; past the last frame everything is zero.
    let end = end_of_frames(&fx.frames(), 2);
    assert!(end < stale[0], "the run wrote up to {end}");
    for (view, bytes) in [("cache", &cache), ("disk", &disk)] {
        assert!(bytes[e as usize..after_gs as usize].iter().any(|&b| b != 0), "{view}: the GenerationStart");
        assert_eq!(first_nonzero(bytes, end), None, "{view}: a stale byte is left after E");
    }
    // The records before the crash survived the open.
    fx.reopen(options(4 * MIB)).unwrap();
    let records = fx.records();
    for (p, bytes) in &acked {
        assert_eq!(records.get(p), Some(bytes), "{p}");
    }
    fx.close();
}

/// Case b: E's segment has less than a `GenerationStart` of data area left. The frame opens a new short segment,
/// with flags 0, and the run continues there.
#[test]
fn generation_start_without_room_goes_into_a_short_segment_with_flags_0() {
    let (mut fx, a, b) = no_room_state(2);
    fx.reopen(options(MIB)).unwrap();
    assert_eq!(fx.generation(), 2);
    let frames = fx.frames();
    let gs = frames.iter().find(|f| f.kind == ScannedKind::GenerationStart && f.generation == 2).unwrap();
    assert_eq!((gs.segment, gs.offset), (2, HEADER), "the opening frame of segment 2");
    assert_eq!(gs_flags(gs), 0, "a build without sealing writes flags 0");
    let seg2 = fx.sim.read_cache(&seg_path(2)).unwrap();
    assert_eq!(seg2.len() as u64, SHORT, "segment 2 is a short segment");
    assert_eq!(header_generation(&seg2), 2);
    let c = fx.append_durable(vec![3; 1000]);
    assert_eq!(c, pos(2, 3));
    let c_frame = fx.frames().into_iter().find(|f| f.kind == ScannedKind::Record && f.generation == 2).unwrap();
    assert_eq!((c_frame.segment, c_frame.offset), (2, HEADER + GS_FRAME), "the run continues in segment 2");
    fx.close();
    fx.reopen(options(MIB)).unwrap();
    let records = fx.records();
    assert!(records.contains_key(&a) && records.contains_key(&b) && records.contains_key(&c));
    fx.close();
}

/// Case c: no room in E's segment and no room on the disk for a short segment. `open` is `NoSpace`, the inspector
/// still reads the journal, and an open with space then succeeds.
#[test]
fn crash_open_without_room_or_space_is_nospace() {
    let (mut fx, a, b) = no_room_state(3);
    fx.sim.fail_while(SimOp::Create, "/main/", std::io::ErrorKind::StorageFull);
    let r = fx.reopen(options(MIB));
    assert!(matches!(r, Err(Error::NoSpace)), "{:?}", r.err());
    fx.journal = None;
    fx.wait_threads();
    assert!(!fx.sim.exists(&seg_path(2)).unwrap(), "no segment 2");
    let report = inspect_with(DIR, &fx.env).unwrap();
    assert_eq!(report.last, Some(b));
    assert_eq!(report.certified, Some(b));
    fx.sim.clear_faults();
    fx.reopen(options(MIB)).unwrap();
    assert!(fx.generation() > 1);
    let records = fx.records();
    assert!(records.contains_key(&a) && records.contains_key(&b));
    let c = fx.append_durable(vec![4; 10]);
    assert_eq!(c.generation(), fx.j().info().generation);
    fx.close();
}

/// Case b with another I/O error than a full disk: `Io` with the true source and the path of the call that failed,
/// never `NoSpace`.
#[test]
fn crash_open_short_segment_io_error_carries_its_source() {
    let (mut fx, a, b) = no_room_state(4);
    fx.sim.fail_while(SimOp::Create, "/main/", std::io::ErrorKind::PermissionDenied);
    let err = fx.reopen(options(MIB)).expect_err("the short segment cannot be made");
    match &err {
        Error::Io { path, source } => {
            assert_eq!(source.kind(), std::io::ErrorKind::PermissionDenied, "{err:?}");
            assert_eq!(path, &dir().join("main").join(format!("{:020}.seg.tmp", 2)), "{err:?}");
        }
        _ => panic!("expected Io: {err:?}"),
    }
    fx.journal = None;
    fx.wait_threads();
    fx.sim.clear_faults();
    fx.reopen(options(MIB)).unwrap();
    let records = fx.records();
    assert!(records.contains_key(&a) && records.contains_key(&b));
    fx.close();
}

/// Case b never reuses a spare: a kill leaves a prepared spare with stale bytes in its data area; the crash open
/// removes it and makes a new short segment under the same id.
#[test]
fn crash_open_short_segment_is_a_new_file() {
    let (mut fx, a, b) = no_room_state(4);
    // A prepared spare, as the held preparer would have left it after its rename, with stale bytes written into its
    // data area by hand (a stale record frame with a valid CRC, and junk).
    let salt = 4 | 1;
    let mut spare = vec![0u8; MIB];
    spare[..64].copy_from_slice(&spare_header(2, salt));
    fx.sim.open(&seg_path(2), durable_log::OpenMode::CreateNew).unwrap().write_all_at(&spare, 0).unwrap();
    let stale = TestFrame::Record { generation: 1, seq: 3, bytes: &[0xEE; 500] };
    overwrite_main_frame(&*fx.sim, dir(), 2, HEADER, stale).unwrap();
    fx.forge(&seg_path(2), 4096, &[0xEF; 300]);

    let (creates, removes) = (fx.sim.op_count(SimOp::Create), fx.sim.op_count(SimOp::Remove));
    // `Explicit`: no preparer fill, so every create below is the open's.
    let mut opts = options(MIB);
    opts.prefill = Prefill::Explicit;
    fx.reopen(opts.clone()).unwrap();
    assert!(fx.sim.op_count(SimOp::Remove) > removes, "the spare's file was removed");
    assert_eq!(fx.sim.op_count(SimOp::Create), creates + 1, "one new file: the short segment");
    let seg2 = fx.sim.read_cache(&seg_path(2)).unwrap();
    assert_eq!(seg2.len() as u64, SHORT, "segment 2 is the short segment, not the 1 MiB spare");
    assert_eq!(header_generation(&seg2), 2);
    let gs = fx.frames().into_iter().find(|f| f.segment == 2).unwrap();
    assert_eq!((gs.kind, gs.offset), (ScannedKind::GenerationStart, HEADER));
    for (view, bytes) in [("cache", seg2), ("disk", fx.sim.read_disk(&seg_path(2)).unwrap())] {
        assert_eq!(first_nonzero(&bytes, HEADER + GS_FRAME), None, "{view}: stale bytes after the first frame");
    }
    fx.close();
    fx.reopen(opts).unwrap();
    let records = fx.records();
    assert_eq!(records.keys().copied().collect::<Vec<_>>(), vec![a, b]);
    fx.close();
}

/// A spare main segment header (activation fields zero), version 2, with a valid CRC under `salt`.
fn spare_header(id: u64, salt: u64) -> [u8; 64] {
    let mut b = [0u8; 64];
    b[0..8].copy_from_slice(b"DLOGSEG\0");
    b[8..10].copy_from_slice(&2u16.to_le_bytes());
    b[10] = 1;
    b[16..24].copy_from_slice(&id.to_le_bytes());
    b[24..32].copy_from_slice(&salt.to_le_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&salt.to_le_bytes()), &b[0..12]);
    let crc = crc32c::crc32c_append(crc, &b[16..64]);
    b[12..16].copy_from_slice(&crc.to_le_bytes());
    b
}

/// A crash inside a case b open, after the short segment's activation: the segment has a higher generation and no
/// valid `GenerationStart`. The next open's walk ends in the old segment, unlinks the unfinished one and starts a
/// higher generation in a new short segment. Two cuts: before the frame is written (`open.after_activate`), and
/// after it (`open.short.after_activate`) with the frame then torn, as a power loss can leave it.
#[test]
fn segment_made_by_an_open_is_entered_only_through_its_generation_start() {
    for (seed, point) in [(5, "open.after_activate"), (6, "open.short.after_activate")] {
        let (mut fx, a, b) = no_room_state(seed);
        fx.env.failpoints.set(point, FailAction::Hold, 0);
        let env = fx.env.after_crash(&fx.sim);
        let opening = thread::spawn(move || Journal::open_with(DIR, options(MIB), &env).map(drop));
        held(&fx.env, point);
        fx.sim.kill();
        fx.env.failpoints.release(point);
        assert!(opening.join().unwrap().is_err(), "{point}");
        fx.wait_threads();
        fx.env = fx.env.after_crash(&fx.sim);
        let seg2 = fx.sim.read_cache(&seg_path(2)).unwrap();
        assert_eq!(header_generation(&seg2), 2, "{point}: segment 2 is activated for generation 2");
        if point == "open.short.after_activate" {
            assert!(fx.frames().iter().any(|f| f.segment == 2), "{point}: the frame was written");
            // Torn: its payload is cut.
            fx.forge(&seg_path(2), HEADER + 60, &[0; 76]);
        }
        assert!(!fx.frames().iter().any(|f| f.segment == 2), "{point}: no valid GenerationStart in segment 2");
        let report = inspect_with(DIR, &fx.env).unwrap();
        assert_eq!(report.last, Some(b), "{point}");
        let state = report.segments.iter().find(|s| s.kind == "main" && s.id == 2).map(|s| s.state);
        assert_eq!(state, Some("beyond-prefix"), "{point}: the walk did not enter segment 2");

        fx.reopen(options(MIB)).unwrap();
        assert_eq!(fx.generation(), 3, "{point}: above the generation in segment 2's header");
        let seg2 = fx.sim.read_cache(&seg_path(2)).unwrap();
        assert_eq!(header_generation(&seg2), 3, "{point}: segment 2 was unlinked and made again");
        assert_eq!(seg2.len() as u64, SHORT);
        let gs = fx.frames().into_iter().find(|f| f.segment == 2).unwrap();
        assert_eq!((gs.kind, gs.generation, gs.offset), (ScannedKind::GenerationStart, 3, HEADER), "{point}");
        let records = fx.records();
        assert!(records.contains_key(&a) && records.contains_key(&b), "{point}");
        let c = fx.append_durable(vec![7; 10]);
        assert_eq!(c, pos(3, 3), "{point}");
        fx.close();
        let report = inspect_with(DIR, &fx.env).unwrap();
        assert!(report.problems.is_empty(), "{point}: inspector problems: {:?}", report.problems);
        fx.reopen(options(MIB)).unwrap();
        assert!(fx.records().contains_key(&c), "{point}");
        fx.close();
    }
}

/// Every storage call of a case b crash open, cut by a kill and by a power loss; then two more opens, each followed
/// by a barrier record and a power loss or a close. If the open finished, a barrier record goes into its short
/// segment and a power loss follows. Every certified record survives and the generation only rises.
#[test]
fn crash_open_without_r7_cut_at_every_call() {
    // `Explicit`: no preparer fill interleaves with the open's calls.
    let mut opts = options(MIB);
    opts.prefill = Prefill::Explicit;
    for power_loss in [false, true] {
        let mut n = 1u64;
        loop {
            let seed = 1000 + n;
            let (mut fx, a, b) = no_room_state(seed);
            let what = format!("power loss {power_loss}, cut at call {n}");
            let mut certified = vec![a, b];
            let mut generation = 1;
            fx.sim.crash_at_op(n, if power_loss { Crash::PowerLoss(seed) } else { Crash::Kill });
            let r = fx.reopen(opts.clone());
            fx.sim.crash_at_op(u64::MAX, Crash::Kill);
            let alive = fx.env.storage.exists(dir()).is_ok();
            let finished = r.is_ok() && alive;
            if finished {
                // The open finished before call `n`: a barrier record in the short segment, then a power loss.
                generation = fx.generation();
                certified.push(fx.append_durable(vec![5; 100]));
                fx.power_loss(seed);
            } else {
                assert!(!alive, "{what}: the open failed without the crash: {:?}", r.err());
                fx.journal = None;
                fx.wait_threads();
            }
            for k in 0..2 {
                fx.reopen(opts.clone()).unwrap_or_else(|e| panic!("{what}: reopen {k}: {e}"));
                assert!(fx.generation() > generation, "{what}: reopen {k}: the generation did not rise");
                generation = fx.generation();
                let records = fx.records();
                for p in &certified {
                    assert!(records.contains_key(p), "{what}: reopen {k}: certified {p} is missing");
                }
                certified.push(fx.append_durable(vec![6; 100 + k]));
                if k == 0 {
                    fx.power_loss(seed + 7);
                } else {
                    fx.close();
                }
            }
            let report = inspect_with(DIR, &fx.env).unwrap();
            assert!(report.problems.is_empty(), "{what}: inspector problems: {:?}", report.problems);
            assert_eq!(report.last, certified.last().copied(), "{what}");
            if finished {
                break;
            }
            n += 1;
        }
        assert!(n > 10, "power loss {power_loss}: the open finished after only {n} storage calls");
    }
}

/// A new journal starts in a short segment: `main/` holds segment 1 of 1 MiB, activated for generation 1, with the
/// `GenerationStart` as its first frame. Spares have the full size.
#[test]
fn new_journal_starts_in_a_short_segment() {
    let fx = create(7, Options::default(), None, |env| env.failpoints.set("preparer.after_fill", FailAction::Hold, 0));
    assert_eq!(fx.generation(), 1);
    let seg1 = fx.sim.read_disk(&seg_path(1)).expect("segment 1 is on disk");
    assert_eq!(seg1.len(), MIB, "a short segment, not segment_size");
    assert_eq!(header_generation(&seg1), 1);
    let frames = fx.frames();
    assert_eq!(frames.len(), 1);
    assert_eq!((frames[0].kind, frames[0].segment, frames[0].offset), (ScannedKind::GenerationStart, 1, HEADER));
    assert_eq!(gs_flags(&frames[0]), 0);
    assert_eq!(first_nonzero(&seg1, HEADER + GS_FRAME), None);
    let names = fx.sim.list(&dir().join("main")).unwrap();
    assert!(names.iter().all(|n| !n.ends_with(".seg") || n.starts_with("00000000000000000001")), "{names:?}");
    // The spare the preparer makes has the full size.
    fx.env.failpoints.release("preparer.after_fill");
    wait_for("the spare", || fx.j().info().main_spares_ready == 1);
    assert_eq!(fx.sim.read_disk(&seg_path(2)).unwrap().len() as u64, Options::default().segment_size);
    let mut fx = fx;
    let p = fx.append_durable(vec![1; 10]);
    assert_eq!(p, pos(1, 1));
    fx.close();
}

/// A short segment is never longer than `segment_size`: with short segments set above it, the new journal's segment
/// 1 and the segment a case b crash open makes both have `segment_size`.
#[test]
fn short_segment_is_capped_at_segment_size() {
    // The preparer is held, so no spare is ever ready: the frames stay in segment 1 (as in `no_room_state`).
    let mut fx = create(9, options(MIB), Some(2 * MIB as u64), |env| {
        env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    });
    assert_eq!(fx.sim.read_cache(&seg_path(1)).unwrap().len(), MIB, "the new journal's segment 1");
    // Fill segment 1's data area to less than a `GenerationStart`, then a crash open: case b.
    let data = MIB as u64 - RESERVED_TAIL - (HEADER + GS_FRAME);
    fx.append(record_of_frame(512 * KIB as u64, 1));
    let b = fx.append_durable(record_of_frame(data - 512 * KIB as u64 - 104, 2));
    fx.kill(&["preparer.after_fill"]);
    fx.reopen(options(MIB)).unwrap();
    let gs = fx.frames().into_iter().find(|f| f.kind == ScannedKind::GenerationStart && f.generation == 2).unwrap();
    assert_eq!((gs.segment, gs.offset), (2, HEADER), "case b");
    assert_eq!(fx.sim.read_cache(&seg_path(2)).unwrap().len(), MIB, "the crash open's short segment");
    assert!(fx.records().contains_key(&b));
    fx.close();
}

/// Reads, `latest` and positional reads find records on both sides of the step from a short segment into a
/// full-size one, before and after a reopen.
#[test]
fn read_and_index_across_a_short_segment() {
    let mut fx = create(8, options(4 * MIB), Some(SHORT), |_| {});
    let mut acked = Vec::new();
    for i in 0..40u64 {
        let bytes = vec![i as u8; 1000 + 500 * i as usize];
        acked.push((fx.append(bytes.clone()), bytes));
    }
    fx.block(fx.j().wait_durable(acked.last().unwrap().0)).unwrap();
    let segments: Vec<u64> = fx.frames().iter().filter(|f| f.kind == ScannedKind::Record).map(|f| f.segment).collect();
    assert!(segments.contains(&1) && segments.contains(&2), "records on both sides: {segments:?}");
    assert_eq!(fx.sim.read_cache(&seg_path(1)).unwrap().len() as u64, SHORT);
    let check = |fx: &Fx, when: &str| {
        let j = fx.j();
        let all = j.read(Start::Beginning, Limits { max_records: 1000, max_bytes: 64 * MIB }).unwrap();
        let got: Vec<_> = all.records.iter().map(|r| (r.position, r.bytes.clone())).collect();
        assert_eq!(got, acked, "{when}: a full read");
        for (k, (p, bytes)) in acked.iter().enumerate() {
            let one = j.read(Start::At(*p), Limits { max_records: 1, max_bytes: 0 }).unwrap();
            assert_eq!(one.records.len(), 1, "{when}: At({p})");
            assert_eq!((&one.records[0].position, &one.records[0].bytes), (p, bytes), "{when}: At({p})");
            if let Some((next, _)) = acked.get(k + 1) {
                let after = j.read(Start::After(*p), Limits { max_records: 1, max_bytes: 0 }).unwrap();
                assert_eq!(after.records[0].position, *next, "{when}: After({p})");
            }
        }
        let latest = j.latest().unwrap().unwrap();
        assert_eq!(latest.position, acked.last().unwrap().0, "{when}: latest");
    };
    check(&fx, "before the reopen");
    fx.close();
    fx.reopen(options(4 * MIB)).unwrap();
    check(&fx, "after the reopen");
    fx.close();
}

/// How the first open of a new journal is cut before its directory syncs are done.
#[derive(Clone, Copy, Debug)]
enum CreateCut {
    /// A process kill at the n-th storage call.
    Kill(u64),
    /// The sync of the journal's parent directory fails.
    ParentSyncFails,
    /// The sync of the journal directory after the `generations` rename fails.
    DirSyncFails,
}

/// The first open of a new journal is killed, or one of its directory syncs fails. The reopen in the same boot is a
/// crash open; it certifies a barrier record, and a clean close follows. After a power loss the record is still
/// there: the crash open made the create's directory entries durable before it certified anything.
#[test]
fn interrupted_create_is_made_durable_by_the_crash_open() {
    let mut opts = options(MIB);
    opts.max_record = 256 * KIB;
    opts.prefill = Prefill::Explicit;
    let mut cuts: Vec<CreateCut> = (1..60).map(CreateCut::Kill).collect();
    cuts.push(CreateCut::ParentSyncFails);
    cuts.push(CreateCut::DirSyncFails);
    let mut bad = Vec::new();
    let mut cut_inside = 0;
    for cut in cuts {
        for loss in 0..12u64 {
            let (env, sim, _clock) = TestEnv::sim(100 + loss);
            match cut {
                CreateCut::Kill(n) => sim.crash_at_op(n, Crash::Kill),
                CreateCut::ParentSyncFails => sim.fail_next(SimOp::SyncDir, "/", std::io::ErrorKind::Other),
                CreateCut::DirSyncFails => sim.fail_next(SimOp::SyncDir, "/j", std::io::ErrorKind::Other),
            }
            let first = Journal::open_with(DIR, opts.clone(), &env);
            let finished = first.is_ok();
            drop(first);
            let threads = env.threads.clone();
            bounded(move || threads.wait_all_exited());
            sim.crash_at_op(u64::MAX, Crash::Kill);
            sim.clear_faults();
            if finished {
                break;
            }
            cut_inside += 1;
            // Same boot: the reopen is a crash open.
            let mut fx = Fx { env, sim, rt: rt(), journal: None };
            if let Err(e) = fx.reopen(opts.clone()) {
                bad.push(format!("{cut:?}: the reopen failed: {e}"));
                break;
            }
            let p = fx.append_durable(b"must survive".to_vec());
            fx.close();
            fx.power_loss(loss);
            match fx.reopen(opts.clone()) {
                Ok(()) => {
                    if !fx.records().contains_key(&p) {
                        bad.push(format!("{cut:?}, power loss {loss}: the barrier record {p} is gone"));
                    }
                    fx.close();
                }
                Err(e) => bad.push(format!("{cut:?}, power loss {loss}: the open failed: {e}")),
            }
        }
    }
    assert!(bad.is_empty(), "{} failing cases:\n{}", bad.len(), bad.join("\n"));
    assert!(cut_inside > 24, "too few cuts landed inside the create: {cut_inside}");
}

/// The parent's sync is skipped only when its open is refused (gate 2 decision, spec 5.6, 8.9). An injected
/// `PermissionDenied` on the open of the parent is skipped at a create and at a crash open. Another error on that
/// open, or any error from the parent's sync, fails the open and names the parent.
#[test]
fn parent_sync_skips_only_a_refused_open() {
    use std::io::ErrorKind::{Other, PermissionDenied};
    const REFUSED: &str = "open_dir / -> injected fault";
    let parent = Path::new("/");
    let expect_parent_error = |r: durable_log::Result<Journal>, kind: std::io::ErrorKind| match r {
        Err(Error::Io { path, source }) => {
            assert_eq!(path, parent);
            assert_eq!(source.kind(), kind);
        }
        Err(e) => panic!("expected Io on the parent, got {e:?}"),
        Ok(_) => panic!("the open succeeded"),
    };

    // At a create: another error on the open, then an error from the sync, both fail.
    for op in [SimOp::Open, SimOp::SyncDir] {
        let (env, sim, _clock) = TestEnv::sim(11);
        sim.fail_next_at(op, parent, Other);
        expect_parent_error(Journal::open_with(DIR, options(MIB), &env), Other);
    }
    // A refused open is skipped, and the journal directory is still synced after it.
    let (env, sim, _clock) = TestEnv::sim(11);
    sim.fail_next_at(SimOp::Open, parent, PermissionDenied);
    let journal = Journal::open_with(DIR, options(MIB), &env).expect("a create with the parent's open refused");
    let trace = sim.trace();
    let at = trace.iter().position(|l| l == REFUSED).expect("the parent's open was not tried");
    assert!(trace[at + 1..].iter().any(|l| l == "sync_dir /j"), "the journal directory was not synced");
    let mut fx = Fx { env, sim, rt: rt(), journal: Some(journal) };
    let a = fx.append(vec![1; 100]);

    // At a crash open: the same.
    fx.kill(&[]);
    for op in [SimOp::Open, SimOp::SyncDir] {
        fx.sim.fail_next_at(op, parent, Other);
        let r = fx.reopen(options(MIB)).map(|()| fx.journal.take().unwrap());
        expect_parent_error(r, Other);
        fx.wait_threads();
    }
    fx.sim.fail_next_at(SimOp::Open, parent, PermissionDenied);
    fx.reopen(options(MIB)).expect("a crash open with the parent's open refused");
    let trace = fx.sim.trace();
    let at = trace.iter().rposition(|l| l == REFUSED).expect("the parent's open was not tried");
    assert!(trace[at + 1..].iter().any(|l| l == "sync_dir /j"), "the journal directory was not synced");
    assert!(!fx.j().info().opened_clean, "the open was not a crash open");
    assert!(fx.records().contains_key(&a));
    fx.close();
}
