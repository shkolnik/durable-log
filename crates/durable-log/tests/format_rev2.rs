#![cfg(feature = "fault-injection")]
//! Format revision 2 (spec 5.2, R17): what this build writes, what it reads from v1, and what a v1 build refuses
//! (plan gate 2, unit A). The v1 fixtures in `tests/fixtures/v1/` were written by the v1 build (see the README
//! there).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedFrame, ScannedKind, TestFrame, load_fixture, overwrite_main_frame, scan_main};
use durable_log::{
    Class, Error, FailAction, Journal, Limits, Options, Position, SimStorage, Start, Storage, TestEnv, inspect_with,
};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const MIB: u64 = 1 << 20;
const KIB: usize = 1 << 10;
const DIR: &str = "/j";

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn small_segments() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB as usize;
    o
}

/// The options the reap fixtures were written with.
fn reap_options() -> Options {
    let mut o = small_segments();
    o.reap_ttl = Some(Duration::from_secs(3600));
    o.reap_interval = Duration::from_secs(1);
    o.reap_segment_size = 256 * KIB as u64;
    o
}

fn pos(s: &str) -> Position {
    s.parse().unwrap()
}

fn seq(p: Position) -> u64 {
    u64::from_be_bytes(p.encode()[9..17].try_into().unwrap())
}

fn salted(salt: u64, parts: &[&[u8]]) -> u32 {
    parts.iter().fold(crc32c::crc32c(&salt.to_le_bytes()), |crc, p| crc32c::crc32c_append(crc, p))
}

/// A main frame with a valid CRC (spec 5.2), any kind and payload.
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

fn u64s(values: &[u64]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

/// A revision 2 `GenerationStart` payload (104 bytes): it starts `generation` at `first_seq` after `(prev_gen,
/// prev_seq)`, certifies that position at `end` of segment `segment`, and carries `flags`.
fn generation_start(generation: u64, first_seq: u64, prev: (u64, u64), at: (u64, u64), flags: u64) -> Vec<u8> {
    u64s(&[generation, first_seq, prev.0, prev.1, prev.0, prev.1, at.0, at.1, 0, 1, 0, 0, flags])
}

fn frame_end(f: &ScannedFrame) -> u64 {
    f.offset + (28 + f.payload.len() as u64).next_multiple_of(8)
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

/// One journal directory on simulated storage across opens and crashes.
struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

impl Fx {
    fn create(seed: u64, options: Options) -> Fx {
        let (env, sim, _clock) = TestEnv::sim(seed);
        let journal = Journal::open_with(DIR, options, &env).expect("create");
        Fx { env, sim, rt: rt(), journal: Some(journal) }
    }

    /// A journal from a v1 fixture, not open yet.
    fn fixture(name: &str) -> Fx {
        let sim = load_fixture(fixture_bytes(name));
        let env = TestEnv::sim(1).0.after_crash(&sim);
        Fx { env, sim, rt: rt(), journal: None }
    }

    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn salt(&self) -> u64 {
        let mut b = [0u8; 8];
        self.sim
            .open(&dir().join("generations"), durable_log::OpenMode::Read)
            .unwrap()
            .read_exact_at(&mut b, 16)
            .unwrap();
        u64::from_le_bytes(b)
    }

    fn append(&self, bytes: Vec<u8>) -> Position {
        self.rt
            .block_on(async { tokio::time::timeout(HANG, self.j().append(bytes, Class::Durable)).await })
            .expect("hung")
            .expect("append")
    }

    fn append_durable(&self, bytes: Vec<u8>) -> Position {
        self.rt
            .block_on(async { tokio::time::timeout(HANG, self.j().append_durable(bytes, Class::Durable)).await })
            .expect("hung")
            .expect("append_durable")
    }

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        bounded(move || threads.wait_all_exited());
    }

    fn close(&mut self) {
        let journal = self.journal.take().expect("open");
        self.rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await }).expect("hung").expect("close");
        self.wait_threads();
    }

    /// A process kill: the page cache survives, dirty.
    fn kill(&mut self) {
        self.sim.kill();
        self.journal = None;
        self.wait_threads();
    }

    fn reopen(&mut self, options: Options) -> durable_log::Result<()> {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options, &self.env)?);
        Ok(())
    }

    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// Where the frames of the last main segment end, from the scan.
    fn end(&self) -> (u64, u64) {
        let last = self.frames().pop().unwrap();
        (last.segment, frame_end(&last))
    }

    /// Writes `bytes` at `offset` of main segment `id` in the page cache, as a crashed writer would have left them.
    fn forge(&self, id: u64, offset: u64, bytes: &[u8]) {
        self.sim.open(&seg_path(id), durable_log::OpenMode::ReadWrite).unwrap().write_all_at(bytes, offset).unwrap();
    }

    /// Every record readable from the beginning.
    fn read_all(&self) -> Vec<durable_log::Record> {
        let mut out = Vec::new();
        let mut start = Start::Beginning;
        loop {
            let batch = self.j().read(start, Limits::default()).expect("read");
            if batch.records.is_empty() {
                return out;
            }
            out.extend(batch.records);
            start = batch.next;
        }
    }
}

fn fixture_bytes(name: &str) -> &'static [u8] {
    match name {
        "clean" => include_bytes!("fixtures/v1/clean.dlogfix"),
        "crashed" => include_bytes!("fixtures/v1/crashed.dlogfix"),
        "reap" => include_bytes!("fixtures/v1/reap.dlogfix"),
        "full-segment" => include_bytes!("fixtures/v1/full-segment.dlogfix"),
        "torn-generation-start" => include_bytes!("fixtures/v1/torn-generation-start.dlogfix"),
        "reaped-after-mark" => include_bytes!("fixtures/v1/reaped-after-mark.dlogfix"),
        _ => panic!("no fixture {name}"),
    }
}

fn fixture_records(name: &str) -> &'static str {
    match name {
        "clean" => include_str!("fixtures/v1/clean.records"),
        "crashed" => include_str!("fixtures/v1/crashed.records"),
        "reap" => include_str!("fixtures/v1/reap.records"),
        "full-segment" => include_str!("fixtures/v1/full-segment.records"),
        "torn-generation-start" => include_str!("fixtures/v1/torn-generation-start.records"),
        "reaped-after-mark" => include_str!("fixtures/v1/reaped-after-mark.records"),
        _ => panic!("no fixture {name}"),
    }
}

/// A copy of the generator's record function (`fixtures/v1/generate.rs`).
fn fixture_record(tag: u64, index: u64, len: usize) -> Vec<u8> {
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

fn splitmix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// One line of a `.records` file.
struct Listed {
    bytes: Vec<u8>,
    class: Class,
    status: String,
    position: Option<Position>,
}

fn listed(name: &str) -> Vec<Listed> {
    let mut tag = None;
    let mut out = Vec::new();
    for line in fixture_records(name).lines().filter(|l| !l.starts_with('#')) {
        let w: Vec<&str> = line.split_whitespace().collect();
        if w[0] == "tag" {
            tag = Some(w[1].parse::<u64>().unwrap());
            continue;
        }
        let (index, len): (u64, usize) = (w[0].parse().unwrap(), w[1].parse().unwrap());
        out.push(Listed {
            bytes: fixture_record(tag.unwrap(), index, len),
            class: if w[2] == "durable" { Class::Durable } else { Class::Reapable },
            status: w[3].to_string(),
            position: (w[4] != "-").then(|| pos(w[4])),
        });
    }
    out
}

/// Spec 5.2 and 16: every v1 fixture opens with this build, every record v1 acknowledged reads back byte-identical
/// with its class, an expired reapable record stays hidden, and nothing else is read.
#[test]
fn v1_fixture_opens_and_reads() {
    for name in ["clean", "crashed", "reap", "full-segment", "torn-generation-start", "reaped-after-mark"] {
        let mut fx = Fx::fixture(name);
        let options = if name.starts_with("reap") { reap_options() } else { small_segments() };
        fx.reopen(options).unwrap_or_else(|e| panic!("{name}: open: {e}"));
        let read: BTreeMap<Position, durable_log::Record> =
            fx.read_all().into_iter().map(|r| (r.position, r)).collect();
        let list = listed(name);
        let mut expected = 0;
        for l in &list {
            match (l.status.as_str(), l.position) {
                ("visible", Some(p)) => {
                    let r = read.get(&p).unwrap_or_else(|| panic!("{name}: {p} is missing"));
                    assert!(r.bytes == l.bytes && r.class == l.class, "{name}: {p} reads back different");
                    expected += 1;
                }
                ("hidden", Some(p)) => assert!(!read.contains_key(&p), "{name}: expired {p} is visible"),
                ("maybe", None) => {}
                other => panic!("{name}: bad list entry {other:?}"),
            }
        }
        // A record whose append failed in the crash may be there; nothing else may.
        let maybe: Vec<&Listed> = list.iter().filter(|l| l.status == "maybe").collect();
        for (p, r) in &read {
            if !list.iter().any(|l| l.position == Some(*p)) {
                assert!(maybe.iter().any(|l| l.bytes == r.bytes), "{name}: {p} was never written");
                expected += 1;
            }
        }
        assert_eq!(read.len(), expected, "{name}");
        assert!(list.iter().filter(|l| l.status == "visible").count() >= 10, "{name}: a fixture with records");
        if name == "reap" {
            assert!(list.iter().any(|l| l.status == "hidden"), "the reap fixture has expired records");
            assert!(list.iter().any(|l| l.status == "visible" && l.class == Class::Reapable), "and live ones");
        }
        // The journal works on: a record appended now reads back after a reopen.
        let p = fx.append_durable(b"after the upgrade".to_vec());
        fx.close();
        fx.reopen(if name.starts_with("reap") { reap_options() } else { small_segments() }).unwrap();
        assert_eq!(
            fx.read_all().last().map(|r| (r.position, r.bytes.clone())),
            Some((p, b"after the upgrade".to_vec()))
        );
        fx.close();
    }
}

/// Spec 5.2 and 8.4: the `GenerationStart` frames v1 wrote are 88 bytes. This build reads each with flags 0, so
/// none seals anything: the walk goes through every one of them and reads every segment.
#[test]
fn v1_generation_start_reads_as_unsealed() {
    let mut fx = Fx::fixture("clean");
    let starts: Vec<ScannedFrame> =
        fx.frames().into_iter().filter(|f| f.kind == ScannedKind::GenerationStart).collect();
    assert_eq!(starts.len(), 3, "three runs");
    assert!(starts.iter().all(|f| f.payload.len() == 88), "v1 payloads");
    let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert!(report.segments.iter().filter(|s| s.kind == "main").all(|s| matches!(s.state, "activated" | "spare")));
    let records = listed("clean").into_iter().filter(|l| l.status == "visible").count();
    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.read_all().len(), records);
    fx.close();
}

/// v1's table of frame kinds and payload sizes (`decode_payload` at the v1 merge commit): a frame it does not
/// accept is `UnsupportedFormat` there.
fn v1_accepts_frame(kind: u8, len: usize) -> bool {
    matches!((kind, len), (1, _) | (2, 28) | (3, 56) | (4, 16) | (5, 88))
}

/// v1's header check (`SegmentHeader::decode` at the v1 merge commit), after the CRC: only version 1.
fn v1_accepts_header(header: &[u8]) -> bool {
    u16::from_le_bytes([header[8], header[9]]) == 1
}

fn kind_number(kind: ScannedKind) -> u8 {
    match kind {
        ScannedKind::Record => 1,
        ScannedKind::ReapRef => 2,
        ScannedKind::Checkpoint => 3,
        ScannedKind::Reaped => 4,
        ScannedKind::GenerationStart => 5,
        ScannedKind::Withdrawn => 6,
        ScannedKind::Trimmed => 7,
    }
}

/// Spec 5.2 and Global Constraints: a v1 build refuses a journal this build has opened. v1's table rejects the new
/// kinds and both revision 2 sizes, and every segment header and every `Checkpoint` and `GenerationStart` this
/// build writes.
#[test]
fn v1_decoder_table_rejects_revision_2() {
    assert!(!v1_accepts_frame(6, 0), "Withdrawn");
    assert!(!v1_accepts_frame(7, 16), "Trimmed");
    assert!(!v1_accepts_frame(3, 64), "a revision 2 Checkpoint");
    assert!(!v1_accepts_frame(5, 104), "a revision 2 GenerationStart");
    assert!(v1_accepts_frame(3, 56) && v1_accepts_frame(5, 88), "the copy of the table is v1's");

    // A journal this build wrote, across a rollover, a close and a reopen.
    let mut fx = Fx::create(7, small_segments());
    for i in 0..4u8 {
        fx.append(vec![i; 300 * KIB]);
    }
    fx.close();
    fx.reopen(small_segments()).unwrap();
    fx.append(b"x".to_vec());
    fx.close();
    let frames = fx.frames();
    let internal: Vec<&ScannedFrame> =
        frames.iter().filter(|f| matches!(f.kind, ScannedKind::Checkpoint | ScannedKind::GenerationStart)).collect();
    assert!(internal.len() >= 4, "{} internal frames", internal.len());
    for f in internal {
        assert!(!v1_accepts_frame(kind_number(f.kind), f.payload.len()), "{:?} at {}:{}", f.kind, f.segment, f.offset);
    }
    let main = fx.sim.list(&dir().join("main")).unwrap();
    assert!(main.len() >= 2);
    for name in main {
        let header = fx.sim.read_cache(&dir().join("main").join(&name)).unwrap();
        assert!(!v1_accepts_header(&header[..64]), "{name}");
    }
}

/// Kill a journal after three records and write a `GenerationStart` with `flags` at E, with a valid CRC. Then
/// open: the frame is `UnsupportedFormat`, and the open changes nothing (a torn tail would be zeroed).
fn open_with_flags(flags: u64) {
    let mut fx = Fx::create(21, small_segments());
    for i in 0..3u8 {
        fx.append(vec![i; 100]);
    }
    fx.kill();
    let (id, end) = fx.end();
    let payload = generation_start(2, 4, (1, 3), (id, end), flags);
    let frame = main_frame(fx.salt(), 5, 2, 0, &payload);
    fx.forge(id, end, &frame);
    let before = fx.sim.read_cache(&seg_path(id)).unwrap();
    match fx.reopen(small_segments()) {
        Err(Error::UnsupportedFormat { detail, .. }) => assert!(detail.contains(&format!("offset {end}")), "{detail}"),
        other => panic!("flags {flags:#x}: expected UnsupportedFormat, got {:?}", other.map(|_| ())),
    }
    assert_eq!(fx.sim.read_cache(&seg_path(id)).unwrap(), before, "the refused open changed nothing");
    // The same frame without the flag continues the prefix.
    fx.forge(id, end, &main_frame(fx.salt(), 5, 2, 0, &generation_start(2, 4, (1, 3), (id, end), 0)));
    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.read_all().len(), 3);
}

/// Spec 5.2: a set unknown flag bit of a `GenerationStart` with a valid CRC is `UnsupportedFormat`, never a torn
/// tail.
#[test]
fn unknown_flag_is_unsupported_format() {
    open_with_flags(2);
    open_with_flags(1 << 63);
}

/// Spec 5.2 and 8.9: a build without sealing (R7) refuses a `GenerationStart` with `SEALS`.
#[test]
fn seals_flag_is_unsupported_format_without_r7() {
    open_with_flags(1);
}

/// Spec 8.4: a `Withdrawn` frame takes part in the seq rule like a record. A record after it continues the prefix,
/// and a `Withdrawn` frame with the wrong seq ends it.
#[test]
fn walk_accepts_withdrawn_in_the_seq_rule() {
    for (withdrawn_seq, survives) in [(4, true), (5, false)] {
        let mut fx = Fx::create(31, small_segments());
        for i in 0..3u8 {
            fx.append(vec![i; 50]);
        }
        fx.kill();
        let (id, end) = fx.end();
        let w = TestFrame::Withdrawn { generation: 1, seq: withdrawn_seq };
        let len = overwrite_main_frame(&*fx.sim, dir(), id, end, w).unwrap();
        assert_eq!(len, 32);
        let record = TestFrame::Record { generation: 1, seq: withdrawn_seq + 1, bytes: b"after" };
        overwrite_main_frame(&*fx.sim, dir(), id, end + len, record).unwrap();
        fx.reopen(small_segments()).unwrap();
        // The open zeroes everything after the valid prefix; reading across a withdrawn position is unit B's.
        let frames = fx.frames();
        let kept = |kind: ScannedKind, s: u64| frames.iter().any(|f| f.kind == kind && f.generation == 1 && f.seq == s);
        assert_eq!(kept(ScannedKind::Withdrawn, withdrawn_seq), survives, "seq {withdrawn_seq}");
        let record = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == withdrawn_seq + 1);
        assert_eq!(record.map(|f| f.payload.as_slice()), survives.then_some(&b"after"[..]), "seq {withdrawn_seq}");
        let next = fx.append(b"next".to_vec());
        let want = if survives { withdrawn_seq + 2 } else { 4 };
        assert_eq!((next.generation().get(), seq(next)), (2, want), "seq {withdrawn_seq}");
        fx.close();
    }
}

/// Spec 8.4: a segment whose header has a later generation than the walk's was made by an open; the walk enters it
/// only through a valid `GenerationStart` as its first frame. Without one the walk ends in the segment before, and
/// the next open removes the segment.
#[test]
fn walk_does_not_enter_a_segment_of_a_later_generation_without_its_start() {
    // What sits at the start of segment 2, activated for generation 2: zeros, a record of generation 2, a
    // `GenerationStart` of generation 2.
    for first in ["zeros", "record", "generation start"] {
        let mut fx = Fx::create(41, small_segments());
        let a = fx.append(vec![1u8; 524_100]);
        // E lies in the last bytes of segment 1: the next open's `GenerationStart` goes to a new segment. The data
        // area keeps 128 bytes after b, so the sync's `Checkpoint` (96) still fits there; with less, the writer would
        // roll to the spare for it (spec 5.2) and the open would find room in segment 2.
        let b = fx.append_durable(vec![2u8; 523_896]);
        fx.kill();
        fx.env.failpoints.set("open.after_activate", FailAction::Hold, 0);
        let env = fx.env.after_crash(&fx.sim);
        let opening = thread::spawn(move || Journal::open_with(DIR, small_segments(), &env).map(drop));
        let fp = fx.env.failpoints.clone();
        bounded(move || fp.wait_until_held("open.after_activate"));
        fx.sim.kill();
        fx.env.failpoints.release("open.after_activate");
        assert!(opening.join().unwrap().is_err());
        fx.wait_threads();
        let seg2 = fx.sim.read_cache(&seg_path(2)).unwrap();
        assert_eq!(u64::from_le_bytes(seg2[32..40].try_into().unwrap()), 2, "segment 2 is activated for generation 2");
        let (_, e1) = fx.end();
        match first {
            "zeros" => {}
            "record" => {
                let r = TestFrame::Record { generation: 2, seq: seq(b) + 1, bytes: b"stale" };
                overwrite_main_frame(&*fx.sim, dir(), 2, 64, r).unwrap();
            }
            _ => {
                let gs = generation_start(2, seq(b) + 1, (1, seq(b)), (1, e1), 0);
                fx.forge(2, 64, &main_frame(fx.salt(), 5, 2, 0, &gs));
            }
        }
        let entered = first == "generation start";
        let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
        let seg = report.segments.iter().find(|s| s.kind == "main" && s.id == 2).unwrap();
        assert_eq!(seg.state, if entered { "activated" } else { "beyond-prefix" }, "{first}");
        assert_eq!(report.last, Some(b), "{first}");

        fx.reopen(small_segments()).unwrap();
        // Segment 2 starts with the `GenerationStart` the walk entered through, or else with this open's.
        let starts: Vec<u64> = fx
            .frames()
            .iter()
            .filter(|f| f.segment == 2 && f.kind == ScannedKind::GenerationStart)
            .map(|f| f.generation)
            .collect();
        assert_eq!(starts, if entered { vec![2, 3] } else { vec![3] }, "{first}");
        let read = fx.read_all();
        assert_eq!(read.iter().map(|r| r.position).collect::<Vec<_>>(), vec![a, b], "{first}");
        let c = fx.append_durable(b"c".to_vec());
        assert_eq!(seq(c), seq(b) + 1, "{first}");
        fx.close();
        let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
        assert!(report.problems.is_empty(), "{first}: {:?}", report.problems);
    }
}

/// Spec 14, revision 5: the inspector reports each main segment's header version and counts the open marks, close
/// marks, `Withdrawn` and `Trimmed` frames of the valid prefix.
#[test]
fn inspect_reports_header_versions_and_frame_counts() {
    let mut fx = Fx::fixture("clean");
    let close_marks = fx.frames().iter().filter(|f| f.kind == ScannedKind::Checkpoint && f.seq == 1).count() as u64;
    assert!(close_marks >= 2, "the v1 runs closed with marks");
    let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
    assert!(report.header_versions.iter().all(|&(_, v)| v == 1), "{:?}", report.header_versions);
    assert_eq!(report.header_versions.len(), report.segments.iter().filter(|s| s.kind == "main").count());
    // The activated ones stay; the open below unlinks v1's spare.
    let v1_ids: Vec<u64> =
        report.segments.iter().filter(|s| s.kind == "main" && s.state == "activated").map(|s| s.id).collect();
    assert!(v1_ids.len() >= 3);
    assert_eq!((report.open_marks, report.close_marks, report.withdrawn, report.trimmed), (0, close_marks, 0, 0));

    // This build opens it, rolls into segments it prepared, and is killed. Then, by hand at E: a `Withdrawn`
    // frame, an open mark and a `Trimmed` frame.
    fx.reopen(small_segments()).unwrap();
    let generation = fx.j().info().generation.get();
    let mut last = None;
    for i in 0..4u8 {
        last = Some(fx.append(vec![i; 300 * KIB]));
    }
    fx.kill();
    let (id, end) = fx.end();
    let salt = fx.salt();
    let mut frames = main_frame(salt, 6, generation, seq(last.unwrap()) + 1, &[]);
    frames.extend(main_frame(salt, 3, generation, 2, &[0u8; 64]));
    frames.extend(main_frame(salt, 7, generation, 0, &u64s(&[0, 0])));
    fx.forge(id, end, &frames);
    let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
    assert!(report.problems.iter().all(|p| !p.contains("nsupported")), "{:?}", report.problems);
    let versions: BTreeMap<u64, u16> = report.header_versions.iter().copied().collect();
    for v1 in &v1_ids {
        assert_eq!(versions[v1], 1, "segment {v1} keeps its version");
    }
    let new: Vec<u16> = versions.iter().filter(|(id, _)| !v1_ids.contains(id)).map(|(_, &v)| v).collect();
    assert!(!new.is_empty() && new.iter().all(|&v| v == 2), "{versions:?}");
    // Two open marks: this build's clean open of the v1 journal wrote one (R6: a clean open writes an open mark, no
    // `GenerationStart`), and the forged one.
    assert_eq!((report.open_marks, report.close_marks, report.withdrawn, report.trimmed), (2, close_marks, 1, 1));
}
