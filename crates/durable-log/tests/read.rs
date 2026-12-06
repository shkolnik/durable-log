#![cfg(feature = "fault-injection")]
//! Reads on simulated storage: order, cursors, limits, the visible bound, sealed-segment checks, corruption, the
//! handle cache, the sparse index, `latest`, the durable flag and reads after a failure (plan gate 4, unit A).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedFrame, ScannedKind, TestFrame, all_synced, overwrite_main_frame, scan_main};
use durable_log::{
    Batch, Class, Error, FailAction, Journal, Limits, Options, Position, Record, SimOp, SimStorage, Start, TestEnv,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const MIB: usize = 1 << 20;
const KIB: usize = 1 << 10;
const DIR: &str = "/j";
/// The first segment, where these tests' records live. A sync fault aimed at `main/` alone could hit the preparer's
/// spare instead.
const ACTIVE_SEG: &str = "main/00000000000000000001.seg";

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

/// Deterministic record bytes, 1 to 200 bytes long.
fn record(seed: u64, i: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed.wrapping_mul(1_000_003).wrapping_add(i));
    let len = rng.random_range(1..=200);
    (0..len).map(|_| rng.random()).collect()
}

fn g1(seq: u64) -> Position {
    format!("g1.{seq}").parse().unwrap()
}

/// 1 MiB segments, so tests roll over quickly.
fn small_segments() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
    o.max_record = 512 * KIB;
    o.queue_bytes = 4 * MIB;
    o
}

fn limits(max_records: usize, max_bytes: usize) -> Limits {
    Limits { max_records, max_bytes }
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Journal,
}

fn open(seed: u64, options: Options) -> Fx {
    let (env, sim, _clock) = TestEnv::sim(seed);
    let journal = Journal::open_with(DIR, options, &env).expect("open");
    Fx { env, sim, rt: rt(), journal }
}

impl Fx {
    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, bytes: Vec<u8>) -> Position {
        self.block(self.journal.append(bytes, Class::Durable)).expect("append")
    }

    /// Appends `n` records from `record(seed, ..)`; returns positions and bytes.
    fn append_many(&self, seed: u64, n: u64) -> Vec<(Position, Vec<u8>)> {
        (0..n)
            .map(|i| {
                let bytes = record(seed, i);
                (self.append(bytes.clone()), bytes)
            })
            .collect()
    }

    /// Reads from `start` to the visible end, batch by batch; checks each batch's `next`.
    fn read_all(&self, start: Start, lim: Limits) -> Vec<Record> {
        let mut out: Vec<Record> = Vec::new();
        let mut cursor = start;
        loop {
            let batch = self.journal.read(cursor, lim).expect("read");
            if batch.records.is_empty() {
                assert_eq!(batch.next, cursor, "an empty batch moved the cursor");
                return out;
            }
            assert!(batch.records.len() <= lim.max_records.max(1));
            assert_eq!(batch.next, Start::After(batch.records.last().unwrap().position));
            cursor = batch.next;
            out.extend(batch.records);
        }
    }

    fn cache_frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    fn close(self) -> durable_log::Result<()> {
        let Fx { env, rt, journal, .. } = self;
        let result = rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("close hung") });
        bounded(move || env.threads.wait_all_exited());
        result
    }
}

/// Runs `f` on its own thread; the deadline only turns a hang into a failure.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(HANG).expect("hung")
}

fn assert_same(got: &[Record], want: &[(Position, Vec<u8>)]) {
    assert_eq!(got.len(), want.len(), "record count");
    for (r, (p, b)) in got.iter().zip(want) {
        assert_eq!((r.position, &r.bytes, r.class), (*p, b, Class::Durable));
    }
}

/// Zeroes `len` bytes at `offset` in the page cache and on disk, bit by bit.
fn zero_bytes(sim: &SimStorage, path: &Path, offset: u64, len: u64) {
    let bytes = sim.read_cache(path).unwrap();
    for at in offset..offset + len {
        let b = bytes[at as usize];
        for bit in 0..8u8 {
            if b & (1 << bit) != 0 {
                sim.flip_bit(path, at, bit);
            }
        }
    }
}

fn frame_len(payload: usize) -> u64 {
    (28 + payload).next_multiple_of(8) as u64
}

fn is_corrupt_in(r: &durable_log::Result<Batch>, path: &Path) -> bool {
    matches!(r, Err(Error::Corrupt(d)) if d.path == path)
}

/// True once segment `id`'s header carries an activation.
fn activated(sim: &SimStorage, id: u64) -> bool {
    sim.read_cache(&seg_path(id)).is_some_and(|b| b[32..40].iter().any(|&x| x != 0))
}

/// Appends 300 KiB records until segment `id` is active: segments below it are sealed.
fn fill_to_segment(fx: &Fx, id: u64) -> Vec<(Position, Vec<u8>)> {
    let mut out = Vec::new();
    let mut i = 0u8;
    while !activated(&fx.sim, id) {
        let bytes = vec![i; 300 * KIB];
        out.push((fx.append(bytes.clone()), bytes));
        i = i.wrapping_add(1);
    }
    out
}

#[test]
fn read_from_beginning_in_order() {
    let fx = open(1, small_segments());
    // Small records with a large one every 50, so the reads cross several segments.
    let mut want = Vec::new();
    for i in 0..600u64 {
        let bytes = if i % 50 == 49 { vec![i as u8; 200 * KIB] } else { record(1, i) };
        want.push((fx.append(bytes.clone()), bytes));
    }
    assert!(fx.cache_frames().iter().any(|f| f.segment >= 3), "the test must cross segments");
    let got = fx.read_all(Start::Beginning, Limits::default());
    assert_same(&got, &want);
    assert_eq!(got[0].position, g1(1));
    fx.close().unwrap();
}

#[test]
fn read_at_and_after() {
    let fx = open(2, small_segments());
    let want = fx.append_many(2, 100);
    let at = fx.journal.read(Start::At(g1(40)), limits(3, MIB)).unwrap();
    assert_same(&at.records, &want[39..42]);
    assert_eq!(at.next, Start::After(g1(42)));
    let after = fx.journal.read(Start::After(g1(40)), limits(3, MIB)).unwrap();
    assert_same(&after.records, &want[40..43]);
    let first = fx.journal.read(Start::At(g1(1)), limits(1, MIB)).unwrap();
    assert_same(&first.records, &want[..1]);
    // After the last visible record: nothing yet, and the cursor stays.
    let end = fx.journal.read(Start::After(g1(100)), Limits::default()).unwrap();
    assert!(end.records.is_empty());
    assert_eq!(end.next, Start::After(g1(100)));
    // Positions never issued.
    for p in [g1(101), g1(5000), "g2.5".parse().unwrap(), g1(0)] {
        let r = fx.journal.read(Start::At(p), Limits::default());
        assert!(matches!(r, Err(Error::UnknownPosition(q)) if q == p), "{p}: {r:?}");
    }
    let r = fx.journal.read(Start::After(g1(101)), Limits::default());
    assert!(matches!(r, Err(Error::UnknownPosition(_))), "{r:?}");
    // Records appended later continue from the cursor.
    let more = fx.append(b"later".to_vec());
    let next = fx.journal.read(end.next, Limits::default()).unwrap();
    assert_eq!(next.records.len(), 1);
    assert_eq!((next.records[0].position, next.records[0].bytes.as_slice()), (more, &b"later"[..]));
    fx.close().unwrap();
}

#[test]
fn limits_respected_with_progress() {
    let fx = open(3, small_segments());
    let want = fx.append_many(3, 250);
    // Count limit.
    let got = fx.read_all(Start::Beginning, limits(7, MIB));
    assert_same(&got, &want);
    // Byte limit: each batch stays within it, except a single record larger than it.
    for max_bytes in [1, 150, 1000] {
        let mut cursor = Start::Beginning;
        let mut got = Vec::new();
        loop {
            let batch = fx.journal.read(cursor, limits(1000, max_bytes)).unwrap();
            if batch.records.is_empty() {
                break;
            }
            let total: usize = batch.records.iter().map(|r| r.bytes.len()).sum();
            assert!(total <= max_bytes || batch.records.len() == 1, "{max_bytes}: {total}");
            cursor = batch.next;
            got.extend(batch.records);
        }
        assert_same(&got, &want);
    }
    // A zero limit still makes progress: one record.
    let one = fx.journal.read(Start::Beginning, limits(0, 0)).unwrap();
    assert_same(&one.records, &want[..1]);
    fx.close().unwrap();
}

#[test]
fn never_reads_past_visible() {
    let fx = open(4, small_segments());
    let first = fx.append(b"one".to_vec());
    // The next write reaches the file, then the writer parks before publishing it.
    fx.env.failpoints.set("writer.before_publish", FailAction::Hold, 0);
    let j = fx.journal.clone();
    let pending = fx.rt.spawn(async move { j.append(b"two".to_vec(), Class::Durable).await });
    fx.env.failpoints.wait_until_held("writer.before_publish");
    let on_file: Vec<u64> = fx.cache_frames().iter().filter(|f| f.kind == ScannedKind::Record).map(|f| f.seq).collect();
    assert_eq!(on_file, vec![1, 2], "the second record is in the file");
    let batch = fx.journal.read(Start::Beginning, Limits::default()).unwrap();
    assert_eq!(batch.records.len(), 1, "read returned a record that is not visible");
    assert_eq!(batch.records[0].position, first);
    assert_eq!(fx.journal.latest().unwrap().unwrap().position, first);
    assert!(fx.journal.read(Start::After(first), Limits::default()).unwrap().records.is_empty());
    fx.env.failpoints.release("writer.before_publish");
    let second = fx.block(pending).unwrap().unwrap();
    let batch = fx.journal.read(Start::After(first), Limits::default()).unwrap();
    assert_eq!(batch.records.len(), 1);
    assert_eq!((batch.records[0].position, batch.records[0].bytes.as_slice()), (second, &b"two"[..]));
    fx.close().unwrap();
}

#[test]
fn sealed_segment_continuity_checked() {
    // A record cut from the end of a sealed segment: the frames end early, and the next segment's first seq does
    // not continue them.
    let fx = open(5, small_segments());
    let want = fill_to_segment(&fx, 3);
    let frames = fx.cache_frames();
    let last1 = frames.iter().rfind(|f| f.segment == 1 && f.kind == ScannedKind::Record).unwrap().clone();
    zero_bytes(&fx.sim, &seg_path(1), last1.offset, frame_len(last1.payload.len()));
    let lost = want.iter().find(|(p, _)| p.to_string() == format!("g1.{}", last1.seq)).unwrap().0;
    assert!(is_corrupt_in(&fx.journal.read(Start::Beginning, Limits::default()), &seg_path(1)));
    assert!(is_corrupt_in(&fx.journal.read(Start::At(lost), Limits::default()), &seg_path(1)));
    // Reads that start past the damage still work.
    let later = fx.journal.read(Start::After(lost), Limits::default()).unwrap();
    assert_eq!(later.records[0].bytes, want.iter().find(|(p, _)| *p > lost).unwrap().1);
    fx.close().unwrap();

    // Non-zero bytes after the last frame of a sealed segment.
    let fx = open(6, small_segments());
    fill_to_segment(&fx, 3);
    let frames = fx.cache_frames();
    let last1 = frames.iter().rfind(|f| f.segment == 1).unwrap().clone();
    let tail = last1.offset + frame_len(last1.payload.len());
    fx.sim.flip_bit(&seg_path(1), tail + 3, 0);
    assert!(is_corrupt_in(&fx.journal.read(Start::Beginning, Limits::default()), &seg_path(1)));
    fx.close().unwrap();
}

#[test]
fn corrupt_frame_in_old_segment_is_corrupt_on_read() {
    let fx = open(7, small_segments());
    let small = fx.append_many(7, 20);
    let big = fill_to_segment(&fx, 3);
    let victim = fx.cache_frames().into_iter().find(|f| f.kind == ScannedKind::Record && f.seq == 10).unwrap();
    assert_eq!(victim.segment, 1);
    // A payload bit: the frame's CRC fails.
    fx.sim.flip_bit(&seg_path(1), victim.offset + 28, 2);
    for start in [Start::Beginning, Start::At(small[9].0), Start::At(small[5].0)] {
        let r = fx.journal.read(start, Limits::default());
        match &r {
            Err(Error::Corrupt(d)) => {
                assert_eq!((d.path.as_path(), d.offset), (seg_path(1).as_path(), victim.offset), "{start:?}");
                assert!(!d.detail.is_empty());
            }
            other => panic!("{start:?}: expected Corrupt, got {other:?}"),
        }
    }
    // Records before the damage still read when the batch stops before it.
    let before = fx.journal.read(Start::Beginning, limits(9, MIB)).unwrap();
    assert_same(&before.records, &small[..9]);
    // Records in later segments still read.
    let last = big.last().unwrap();
    let tail = fx.journal.read(Start::At(last.0), Limits::default()).unwrap();
    assert_same(&tail.records, std::slice::from_ref(last));
    fx.close().unwrap();
}

#[test]
fn record_out_of_seq_order_is_corrupt() {
    let fx = open(15, small_segments());
    let want = fx.append_many(15, 20);
    let victim = fx.cache_frames().into_iter().find(|f| f.kind == ScannedKind::Record && f.seq == 10).unwrap();
    // A valid frame, checksum and all, with the wrong seq.
    let frame = TestFrame::Record { generation: victim.generation, seq: 30, bytes: &victim.payload };
    let len = overwrite_main_frame(&*fx.sim, dir(), victim.segment, victim.offset, frame).unwrap();
    assert_eq!(len, frame_len(victim.payload.len()));
    for start in [Start::Beginning, Start::At(want[9].0), Start::At(want[4].0), Start::After(want[8].0)] {
        match fx.journal.read(start, Limits::default()) {
            Err(Error::Corrupt(d)) => {
                assert_eq!((d.path.as_path(), d.offset), (seg_path(victim.segment).as_path(), victim.offset));
                assert!(d.detail.contains("expected"), "{start:?}: {}", d.detail);
            }
            other => panic!("{start:?}: expected Corrupt, got {:?}", other.map(|b| b.records.len())),
        }
    }
    // Records before the damage still read when the batch stops before it.
    assert_same(&fx.journal.read(Start::Beginning, limits(9, MIB)).unwrap().records, &want[..9]);
    fx.close().unwrap();
}

#[test]
fn frames_ending_before_the_last_visible_record_are_corrupt() {
    let fx = open(16, small_segments());
    let want = fx.append_many(16, 5);
    let last = fx.append(vec![7; 56]);
    let victim = fx.cache_frames().into_iter().find(|f| f.kind == ScannedKind::Record && f.seq == 6).unwrap();
    // The last visible record's frame becomes a valid `Checkpoint` of the same length: the frames now end one
    // record early, with nothing else wrong.
    let frame = TestFrame::Checkpoint { generation: victim.generation };
    let len = overwrite_main_frame(&*fx.sim, dir(), victim.segment, victim.offset, frame).unwrap();
    assert_eq!(len, frame_len(56));
    for start in [Start::Beginning, Start::At(last), Start::After(want[4].0)] {
        match fx.journal.read(start, Limits::default()) {
            Err(Error::Corrupt(d)) => {
                assert_eq!((d.path.as_path(), d.position), (seg_path(victim.segment).as_path(), Some(last)));
            }
            other => panic!("{start:?}: expected Corrupt, got {:?}", other.map(|b| b.records.len())),
        }
    }
    assert!(matches!(fx.journal.latest(), Err(Error::Corrupt(_))));
    // A batch that stops before the visible end does not reach the check.
    assert_same(&fx.journal.read(Start::Beginning, limits(5, MIB)).unwrap().records, &want);
    fx.close().unwrap();
}

#[test]
fn handle_cache_is_bounded() {
    let mut options = small_segments();
    options.open_files = 4;
    let fx = open(8, options);
    let mut want = fill_to_segment(&fx, 20);
    // A barrier: it returns at the publish, and by then the book and the sync pass let go of the old segments'
    // handles (the pass drops them before it publishes).
    let p = fx.block(fx.journal.append_durable(b"synced".to_vec(), Class::Durable)).unwrap();
    want.push((p, b"synced".to_vec()));
    let baseline = fx.sim.open_handles();
    assert!(baseline <= 4, "the journal's own handles: {baseline}");
    let max_seen = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (sim, max_seen, stop) = (fx.sim.clone(), max_seen.clone(), stop.clone());
        thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                max_seen.fetch_max(sim.open_handles(), Ordering::SeqCst);
                thread::yield_now();
            }
        })
    };
    let check = |what: &str| {
        let now = fx.sim.open_handles();
        max_seen.fetch_max(now, Ordering::SeqCst);
        assert!(now <= 4 + 4 + 2, "{what}: {now} handles open");
    };
    // In order, one record per batch, then all at once, then at random positions.
    let mut cursor = Start::Beginning;
    loop {
        let batch = fx.journal.read(cursor, limits(1, MIB)).unwrap();
        check("in order");
        let Some(r) = batch.records.last() else { break };
        cursor = Start::After(r.position);
    }
    assert_same(&fx.read_all(Start::Beginning, Limits::default()), &want);
    check("all at once");
    let mut rng = StdRng::seed_from_u64(8);
    for _ in 0..100 {
        let (p, bytes) = &want[rng.random_range(0..want.len())];
        let batch = fx.journal.read(Start::At(*p), limits(1, MIB)).unwrap();
        assert_eq!(&batch.records[0].bytes, bytes);
        check("random");
    }
    stop.store(true, Ordering::SeqCst);
    sampler.join().unwrap();
    let max = max_seen.load(Ordering::SeqCst);
    assert!(max <= 4 + 4 + 2, "at most {max} handles were open");
    fx.close().unwrap();
}

#[test]
fn index_bounds_lookup_reads() {
    let fx = open(9, small_segments());
    // About 6,000 small records: segment 1 fills and the writer moves on.
    let want = fx.append_many(9, 9000);
    let frames = fx.cache_frames();
    let in_seg1: Vec<u64> =
        frames.iter().filter(|f| f.segment == 1 && f.kind == ScannedKind::Record).map(|f| f.seq).collect();
    assert!(in_seg1.len() > 4000, "segment 1 holds {} records", in_seg1.len());
    assert!(frames.iter().any(|f| f.segment == 2));
    let last1 = *in_seg1.last().unwrap();
    // The first lookup walks the segment and builds its index.
    let first = fx.journal.read(Start::At(g1(last1)), limits(1, MIB)).unwrap();
    assert_eq!(first.records[0].bytes, want[last1 as usize - 1].1);
    let mut rng = StdRng::seed_from_u64(9);
    for _ in 0..50 {
        let seq = in_seg1[rng.random_range(0..in_seg1.len())];
        let before = fx.sim.op_count(SimOp::Read);
        let batch = fx.journal.read(Start::At(g1(seq)), limits(1, MIB)).unwrap();
        let reads = fx.sim.op_count(SimOp::Read) - before;
        assert_eq!(batch.records[0].bytes, want[seq as usize - 1].1);
        assert!(reads <= 2, "lookup of seq {seq} took {reads} reads");
    }
    fx.close().unwrap();
}

#[test]
fn latest_returns_last_visible() {
    let fx = open(10, small_segments());
    assert!(fx.journal.latest().unwrap().is_none());
    let want = fx.append_many(10, 30);
    let latest = fx.journal.latest().unwrap().unwrap();
    assert_eq!((latest.position, &latest.bytes), (want[29].0, &want[29].1));
    fill_to_segment(&fx, 2);
    let p = fx.append(b"newest".to_vec());
    let latest = fx.journal.latest().unwrap().unwrap();
    assert_eq!((latest.position, latest.bytes.as_slice()), (p, &b"newest"[..]));
    fx.close().unwrap();
}

#[test]
fn durable_flag() {
    let fx = open(11, small_segments());
    fx.append_many(11, 3);
    let barrier = fx.block(fx.journal.append_durable(b"four".to_vec(), Class::Durable)).unwrap();
    assert_eq!(barrier, g1(4));
    fx.append_many(12, 2);
    let durable = fx.journal.durable().unwrap();
    let got = fx.read_all(Start::Beginning, Limits::default());
    assert_eq!(got.len(), 6);
    for r in &got {
        assert_eq!(r.durable, r.position <= durable, "{}", r.position);
    }
    assert!(got[3].durable && !got[5].durable);
    fx.close().unwrap();
}

#[test]
fn reads_after_failed() {
    let fx = open(12, small_segments());
    let mut want = fx.append_many(12, 3);
    let p = fx.block(fx.journal.append_durable(b"four".to_vec(), Class::Durable)).unwrap();
    want.push((p, b"four".to_vec()));
    // The barrier's `Checkpoint` frame kicks one more sync pass. Wait until it is done, or it could sync the next
    // two records before the fault is armed, and then a certify pass with nothing to sync would publish them.
    let journal = fx.journal.clone();
    bounded(move || {
        while !all_synced(&journal) {
            thread::yield_now();
        }
    });
    want.extend(fx.append_many(13, 2));
    fx.sim.fail_next(SimOp::SyncData, ACTIVE_SEG, std::io::ErrorKind::Other);
    let r = fx.block(fx.journal.wait_durable(want[5].0));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    let got = fx.read_all(Start::Beginning, Limits::default());
    assert_same(&got, &want);
    let flags: Vec<bool> = got.iter().map(|r| r.durable).collect();
    assert_eq!(flags, [true, true, true, true, false, false]);
    assert_eq!(fx.journal.latest().unwrap().unwrap().position, want[5].0);
    assert!(matches!(fx.close(), Err(Error::Failed(_))));
}

#[test]
fn zero_and_max_size_read_back() {
    let options = small_segments();
    let max = options.max_record;
    let fx = open(13, options);
    let mut rng = StdRng::seed_from_u64(13);
    let big: Vec<u8> = (0..max).map(|_| rng.random()).collect();
    let want = vec![
        (fx.append(Vec::new()), Vec::new()),
        (fx.append(big.clone()), big.clone()),
        (fx.append(Vec::new()), Vec::new()),
        (fx.append(big.clone()), big),
    ];
    let too_large = fx.block(fx.journal.append(vec![0; max + 1], Class::Durable));
    assert!(matches!(too_large, Err(Error::TooLarge { .. })));
    assert_same(&fx.read_all(Start::Beginning, Limits::default()), &want);
    // A byte limit below every record: one record per batch, the empty ones included.
    assert_same(&fx.read_all(Start::Beginning, limits(1000, 0)), &want);
    fx.close().unwrap();
}

/// The same reads through real files and the system clock.
#[test]
fn reads_on_real_storage() {
    let tmp = tempfile::tempdir().unwrap();
    let journal = Journal::open(tmp.path().join("j"), small_segments()).unwrap();
    let rt = rt();
    let mut want = Vec::new();
    for i in 0..200u64 {
        let bytes = if i % 40 == 39 { vec![i as u8; 300 * KIB] } else { record(14, i) };
        let p = rt.block_on(journal.append(bytes.clone(), Class::Durable)).unwrap();
        want.push((p, bytes));
    }
    let mut got = Vec::new();
    let mut cursor = Start::Beginning;
    loop {
        let batch = journal.read(cursor, limits(64, MIB)).unwrap();
        if batch.records.is_empty() {
            break;
        }
        cursor = batch.next;
        got.extend(batch.records);
    }
    assert_same(&got, &want);
    assert_eq!(journal.latest().unwrap().unwrap().position, want[199].0);
    rt.block_on(journal.close()).unwrap();
}
