#![cfg(feature = "fault-injection")]
//! Reopening an existing journal (spec 8, steps 1-7 and 9), earlier-generation barriers and the inspector, on
//! simulated storage (plan gate 3, unit A).

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedFrame, ScannedKind, scan_main};
use durable_log::{
    Class, Crash, Error, FailAction, Journal, Options, Position, SimOp, SimStorage, Storage, TestClock, TestEnv,
    UnlinkLoss, inspect_with,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const MIB: usize = 1 << 20;
const KIB: usize = 1 << 10;
const DIR: &str = "/j";
/// A 200 KiB record's frame: `align8(28 + 200 KiB)`.
const BIG_FRAME: u64 = 204_832;
/// Where segment 1's records start: header (64) and `GenerationStart` (136).
const SEG1_DATA: u64 = 200;
/// Where a later segment's records start: header (64) and the opening `Checkpoint` (96).
const SEG_DATA: u64 = 160;

fn dir() -> &'static Path {
    Path::new(DIR)
}

fn seg_path(id: u64) -> PathBuf {
    dir().join("main").join(format!("{id:020}.seg"))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

/// Deterministic record bytes, 0 to 300 bytes long.
fn record(seed: u64, i: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed.wrapping_mul(1_000_003).wrapping_add(i));
    let len = rng.random_range(0..=300);
    (0..len).map(|_| rng.random()).collect()
}

/// A 200 KiB record whose bytes depend on `i`.
fn big(i: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(i ^ 0x5eed);
    (0..200 * KIB).map(|_| rng.random()).collect()
}

fn pos(s: &str) -> Position {
    s.parse().unwrap()
}

fn seq(p: Position) -> u64 {
    u64::from_be_bytes(p.encode()[9..17].try_into().unwrap())
}

/// 1 MiB segments, so tests roll over quickly.
fn small_segments() -> Options {
    let mut o = Options::default();
    o.segment_size = MIB as u64;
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

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + HANG;
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

/// One journal directory on simulated storage across opens and crashes.
struct Fx {
    seed: u64,
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

fn create(seed: u64, options: Options) -> Fx {
    let (env, sim, clock) = TestEnv::sim(seed);
    let journal = Journal::open_with(DIR, options, &env).expect("create");
    Fx { seed, env, sim, clock, rt: rt(), journal: Some(journal) }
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

    fn close(&mut self) -> durable_log::Result<()> {
        let journal = self.journal.take().expect("open");
        let result = self.block(journal.close());
        self.wait_threads();
        result
    }

    /// A process kill: the page cache survives, dirty.
    fn kill(&mut self) {
        self.sim.kill();
        self.journal = None;
        self.wait_threads();
    }

    /// A power loss: unsynced data and directory changes survive only in part.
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

    fn frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, dir()).unwrap()
    }

    /// Records in the page cache by position.
    fn records(&self) -> BTreeMap<Position, Vec<u8>> {
        records_of(&self.frames())
    }

    /// Writes `bytes` at `offset` of `path` in the page cache, as a crash would have left them.
    fn forge(&self, path: &Path, offset: u64, bytes: &[u8]) {
        self.sim.open(path, durable_log::OpenMode::ReadWrite).unwrap().write_all_at(bytes, offset).unwrap();
    }

    fn salt(&self) -> u64 {
        self.seed | 1
    }
}

fn records_of(frames: &[ScannedFrame]) -> BTreeMap<Position, Vec<u8>> {
    frames
        .iter()
        .filter(|f| f.kind == ScannedKind::Record)
        .map(|f| (pos(&format!("g{}.{}", f.generation, f.seq)), f.payload.clone()))
        .collect()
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

/// A spare main segment header (activation fields zero) with a valid CRC under `salt`.
fn spare_header(id: u64, salt: u64) -> [u8; 64] {
    seg_header(1, id, salt, 1, 0)
}

/// A segment header with a valid CRC: `kind` 1 (main) or 2 (reap), format `version`, and activated for
/// `generation` (first seq 1) unless it is 0.
fn seg_header(kind: u8, id: u64, salt: u64, version: u16, generation: u64) -> [u8; 64] {
    let mut b = [0u8; 64];
    b[0..8].copy_from_slice(b"DLOGSEG\0");
    b[8..10].copy_from_slice(&version.to_le_bytes());
    b[10] = kind;
    b[16..24].copy_from_slice(&id.to_le_bytes());
    b[24..32].copy_from_slice(&salt.to_le_bytes());
    if generation > 0 {
        b[32..40].copy_from_slice(&generation.to_le_bytes());
        b[40..48].copy_from_slice(&1u64.to_le_bytes());
    }
    let crc = salted(salt, &[&b[0..12], &b[16..64]]);
    b[12..16].copy_from_slice(&crc.to_le_bytes());
    b
}

fn is_corrupt<T>(r: &durable_log::Result<T>) -> bool {
    matches!(r, Err(Error::Corrupt(_)))
}

fn assert_corrupt(r: durable_log::Result<()>) {
    assert!(is_corrupt(&r), "expected Corrupt, got {:?}", r.err());
}

/// Every acknowledged record is present with its bytes.
fn assert_has(records: &BTreeMap<Position, Vec<u8>>, acked: &BTreeMap<Position, Vec<u8>>, what: &str) {
    for (p, bytes) in acked {
        match records.get(p) {
            Some(b) if b == bytes => {}
            Some(_) => panic!("{what}: {p} has different bytes"),
            None => panic!("{what}: {p} is missing"),
        }
    }
}

#[test]
fn clean_close_reopen_continues() {
    let mut fx = create(1, Options::default());
    let mut acked = BTreeMap::new();
    for i in 0..10 {
        let b = record(1, i);
        acked.insert(fx.append(b.clone()), b);
    }
    fx.close().unwrap();
    // R6: a clean open continues the generation and the seq.
    fx.reopen(Options::default()).unwrap();
    assert!(fx.j().info().opened_clean);
    assert_eq!(fx.generation(), 1);
    assert_eq!(fx.j().durable(), Some(pos("g1.10")), "the close certified the old records");
    let p = fx.append_durable(record(1, 10));
    assert_eq!(p, pos("g1.11"));
    for old in acked.keys() {
        fx.block(fx.j().wait_durable(*old)).unwrap();
    }
    assert_has(&fx.records(), &acked, "after reopen");
    fx.close().unwrap();
    fx.reopen(Options::default()).unwrap();
    assert_eq!(fx.generation(), 1);
    assert_eq!(fx.append(record(1, 11)), pos("g1.12"));
    fx.close().unwrap();
}

#[test]
fn kill_reopen_keeps_visible_records() {
    let mut fx = create(2, Options::default());
    let mut acked = BTreeMap::new();
    for i in 0..20 {
        let b = record(2, i);
        acked.insert(fx.append(b.clone()), b);
    }
    fx.kill();
    fx.reopen(Options::default()).unwrap();
    assert_eq!(fx.generation(), 2);
    assert_has(&fx.records(), &acked, "after kill");
    assert_eq!(fx.append(record(2, 20)), pos("g2.21"));
    fx.close().unwrap();
}

/// Appends records of up to 64 KiB until `bytes` were written; returns what was acknowledged.
fn append_tail(fx: &Fx, rng: &mut StdRng, bytes: usize, acked: &mut BTreeMap<Position, Vec<u8>>) {
    let mut written = 0;
    while written < bytes {
        let len = rng.random_range(0..64 * KIB);
        let mut b = vec![0u8; len];
        rng.fill(&mut b[..]);
        written += len + 28;
        acked.insert(fx.append(b.clone()), b);
    }
}

fn seeds(default: u64) -> u64 {
    std::env::var("DLOG_RECOVERY_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}

#[test]
fn kill_then_power_loss_keeps_barrier_records() {
    for seed in 0..seeds(500) {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut fx = create(seed, small_segments());
        let mut acked = BTreeMap::new();
        let n = rng.random_range(0..256 * KIB);
        append_tail(&fx, &mut rng, n, &mut acked);
        let b = record(seed, 0);
        acked.insert(fx.append_durable(b.clone()), b);
        // A dirty tail, often across a rollover; the kill keeps it in the page cache.
        let n = rng.random_range(KIB..1536 * KIB);
        append_tail(&fx, &mut rng, n, &mut acked);
        fx.kill();
        fx.reopen(small_segments()).unwrap_or_else(|e| panic!("seed {seed}: reopen after kill: {e}"));
        assert_has(&fx.records(), &acked, &format!("seed {seed} after kill"));
        let b = record(seed, 1);
        acked.insert(fx.append_durable(b.clone()), b);
        fx.power_loss(seed);
        fx.reopen(small_segments()).unwrap_or_else(|e| panic!("seed {seed}: reopen after power loss: {e}"));
        assert_has(&fx.records(), &acked, &format!("seed {seed} after power loss"));
        assert_eq!(fx.generation(), 3);
        fx.close().unwrap();
    }
}

#[test]
fn failed_sync_then_restart_does_not_certify_lost_pages() {
    for seed in 0..seeds(500) {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut fx = create(seed, small_segments());
        let mut acked = BTreeMap::new();
        let n = rng.random_range(0..256 * KIB);
        append_tail(&fx, &mut rng, n, &mut acked);
        let b = record(seed, 0);
        acked.insert(fx.append_durable(b.clone()), b);
        let n = rng.random_range(KIB..1536 * KIB);
        append_tail(&fx, &mut rng, n, &mut acked);
        // The next sync of the active segment fails: its pages are left clean in the cache but missing on disk.
        // Wait for the preparer to go idle first, so the failure is not spent on a spare.
        let active = fx.frames().iter().map(|f| f.segment).max().unwrap();
        wait_for("the sync, preparer and reaper threads to park", || fx.clock.sleepers() == 3);
        fx.sim.fail_next(SimOp::SyncData, &format!("{active:020}.seg"), std::io::ErrorKind::Other);
        let r = fx.block(fx.j().append_durable(record(seed, 1), Class::Durable));
        assert!(matches!(r, Err(Error::Failed(_))), "seed {seed}: {r:?}");
        assert!(matches!(fx.close(), Err(Error::Failed(_))), "seed {seed}");
        // A supervisor restart, no crash.
        fx.reopen(small_segments()).unwrap_or_else(|e| panic!("seed {seed}: restart: {e}"));
        assert_has(&fx.records(), &acked, &format!("seed {seed} after restart"));
        let b = record(seed, 2);
        acked.insert(fx.append_durable(b.clone()), b);
        fx.power_loss(seed);
        fx.reopen(small_segments()).unwrap_or_else(|e| panic!("seed {seed}: reopen after power loss: {e}"));
        assert_has(&fx.records(), &acked, &format!("seed {seed} after power loss"));
        fx.close().unwrap();
    }
}

#[test]
fn torn_tail_is_zeroed_and_rollover_stays_healthy() {
    let mut fx = create(5, small_segments());
    for i in 0..3 {
        fx.append(big(i));
    }
    let certified = fx.append_durable(big(3));
    assert_eq!(certified, pos("g1.4"));
    // The barrier's Checkpoint ends here.
    let e = SEG1_DATA + 4 * BIG_FRAME + 96;
    // 4 KiB records reaching almost to the end of segment 1, never synced.
    for i in 0..50 {
        fx.append(vec![i as u8 + 1; 4 * KIB]);
    }
    fx.kill();
    // The power loss lost one sector inside the first unsynced frame and kept the later ones.
    let hole = (e / 512 + 1) * 512;
    fx.forge(&seg_path(1), hole, &[0u8; 512]);
    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.generation(), 2);
    let gs_end = e + 136;
    // Two 200 KiB records: the first ends before the stale frames end; the second rolls over.
    assert_eq!(fx.append(big(10)), pos("g2.5"));
    let p = fx.append_durable(big(11));
    assert_eq!(p, pos("g2.6"));
    let seg1 = fx.sim.read_cache(&seg_path(1)).unwrap();
    let last_end = gs_end + BIG_FRAME;
    assert!(last_end < e + 50 * 4128, "the stale frames reach past the writer's end in segment 1");
    assert!(seg1[last_end as usize..].iter().all(|&b| b == 0), "segment 1 is zero after its last frame");
    fx.close().unwrap();
    fx.reopen(small_segments()).unwrap();
    let records = fx.records();
    assert_eq!(records.keys().last(), Some(&pos("g2.6")));
    assert_eq!(records.len(), 6);
    fx.close().unwrap();
}

#[test]
fn stale_spare_is_unlinked_at_open() {
    let mut fx = create(6, small_segments());
    for i in 0..4 {
        fx.append(big(i));
    }
    fx.append_durable(big(4));
    // Segment 2 is activated; three records go far into it.
    for i in 5..8 {
        fx.append(big(i));
    }
    fx.kill();
    // The power loss kept the frames but not the sector holding segment 2's activation and opening Checkpoint.
    let mut sector = vec![0u8; 512];
    sector[..64].copy_from_slice(&spare_header(2, fx.salt()));
    fx.forge(&seg_path(2), 0, &sector);
    // Hold the new preparer before it renames a fresh spare into place.
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    fx.reopen(small_segments()).unwrap();
    assert!(!fx.sim.exists(&seg_path(2)).unwrap(), "the stale spare survived the open");
    assert!(!fx.sim.exists(&seg_path(3)).unwrap());
    fx.env.failpoints.release("preparer.after_fill");
    assert_eq!(fx.append(big(20)), pos("g2.6"));
    fx.append_durable(big(21));
    fx.close().unwrap();
    fx.reopen(small_segments()).unwrap();
    let records = fx.records();
    assert_eq!(records.len(), 7);
    assert_eq!(records.get(&pos("g2.7")), Some(&big(21)));
    fx.close().unwrap();
}

#[test]
fn corruption_below_certified_is_corrupt() {
    let mut fx = create(7, Options::default());
    for i in 0..10 {
        fx.append(record(7, i));
    }
    fx.close().unwrap();
    let frames = fx.frames();
    let fifth = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == 5).unwrap();
    fx.sim.flip_bit(&seg_path(1), fifth.offset + 10, 3);
    let r = fx.reopen(Options::default());
    match &r {
        Err(Error::Corrupt(d)) => {
            assert_eq!(d.path, seg_path(1));
            assert_eq!(d.offset, fifth.offset);
        }
        other => panic!("expected Corrupt, got {:?}", other.as_ref().err()),
    }
    let report = inspect_with(DIR, &fx.env).unwrap();
    assert!(!report.problems.is_empty(), "the inspector reports the damage");
}

#[test]
fn corruption_above_certified_is_torn_tail() {
    let mut fx = create(8, Options::default());
    for i in 0..9 {
        fx.append(record(8, i));
    }
    fx.append_durable(record(8, 9));
    for i in 10..15 {
        fx.append(record(8, i));
    }
    fx.kill();
    let frames = fx.frames();
    let f = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == 13).unwrap();
    fx.sim.flip_bit(&seg_path(1), f.offset + 5, 0);
    fx.reopen(Options::default()).unwrap();
    let records = fx.records();
    assert_eq!(records.keys().last(), Some(&pos("g1.12")));
    assert_eq!(fx.append(record(8, 99)), pos("g2.13"));
    fx.close().unwrap();
}

/// Five 200 KiB records fill segment 1; the sixth rolls over and its barrier's Checkpoint, in segment 2, certifies
/// everything. Ends with a kill.
fn certified_across_rollover(seed: u64) -> Fx {
    let mut fx = create(seed, small_segments());
    for i in 0..5 {
        fx.append(big(i));
    }
    assert_eq!(fx.append_durable(big(5)), pos("g1.6"));
    fx.kill();
    fx
}

#[test]
fn later_checkpoint_above_e_is_corrupt() {
    let fx = certified_across_rollover(9);
    let mut fx = fx;
    // Record 3 (certified, in segment 1) is gone; the Checkpoint certifying it sits later, in segment 2.
    let third = SEG1_DATA + 2 * BIG_FRAME;
    fx.forge(&seg_path(1), third, &vec![0u8; BIG_FRAME as usize]);
    assert_corrupt(fx.reopen(small_segments()));
}

#[test]
fn damaged_trailing_header_with_frames_is_corrupt() {
    let mut fx = certified_across_rollover(10);
    fx.sim.flip_bit(&seg_path(2), 20, 1);
    assert_corrupt(fx.reopen(small_segments()));
}

#[test]
fn spare_between_activated_above_certified_ends_prefix() {
    let mut fx = create(11, small_segments());
    for i in 0..4 {
        fx.append(big(i));
    }
    assert_eq!(fx.append_durable(big(4)), pos("g1.5"));
    // Segment 2 gets records 6-10, segment 3 record 11. Nothing synced.
    for i in 5..11 {
        fx.append(big(i));
    }
    fx.kill();
    // The power loss kept segment 3's activation but lost segment 2's.
    let mut sector = vec![0u8; 512];
    sector[..64].copy_from_slice(&spare_header(2, fx.salt()));
    fx.forge(&seg_path(2), 0, &sector);
    fx.reopen(small_segments()).unwrap();
    let records = fx.records();
    assert_eq!(records.keys().last(), Some(&pos("g1.5")));
    assert_eq!(fx.append(record(11, 0)), pos("g2.6"));
    fx.close().unwrap();
    fx.reopen(small_segments()).unwrap();
    fx.close().unwrap();
}

#[test]
fn missing_middle_segment_below_certified_is_corrupt() {
    let mut fx = create(12, small_segments());
    for i in 0..9 {
        fx.append(big(i));
    }
    // A barrier in segment 2, so segment 3's opening Checkpoint certifies into segment 2.
    assert_eq!(fx.append_durable(big(9)), pos("g1.10"));
    fx.append_durable(big(10));
    fx.close().unwrap();
    fx.sim.remove_file(&seg_path(2)).unwrap();
    assert_corrupt(fx.reopen(small_segments()));
}

#[test]
fn damaged_opening_checkpoint_steps_back() {
    let mut fx = create(13, small_segments());
    for i in 0..4 {
        fx.append(big(i));
    }
    assert_eq!(fx.append_durable(big(4)), pos("g1.5"));
    fx.append(big(5));
    fx.append(big(6));
    fx.kill();
    // Segment 2's opening Checkpoint is damaged; segment 1's `GenerationStart` gives the lower bound.
    fx.sim.flip_bit(&seg_path(2), 64 + 40, 2);
    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.records().keys().last(), Some(&pos("g1.5")));
    assert_eq!(fx.append_durable(record(13, 0)), pos("g2.6"));
    fx.close().unwrap();
    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.records().keys().last(), Some(&pos("g2.6")));
    fx.close().unwrap();
}

#[test]
fn unknown_frame_kind_is_unsupported_format() {
    let mut fx = create(14, Options::default());
    fx.append(record(14, 0));
    fx.close().unwrap();
    let last = fx.frames().last().cloned().unwrap();
    let end = last.offset + (28 + last.payload.len() as u64).next_multiple_of(8);
    fx.forge(&seg_path(1), end, &main_frame(fx.salt(), 9, 1, 0, &[1, 2, 3, 4, 5, 6, 7, 8]));
    let r = fx.reopen(Options::default());
    assert!(matches!(r, Err(Error::UnsupportedFormat { .. })), "{:?}", r.err());
}

#[test]
fn foreign_salt_header_is_corrupt() {
    let mut fx = create(15, Options::default());
    fx.append(record(15, 0));
    // Close stops the preparer, maybe before spare 2 is in place; wait for it.
    wait_for("spare 2", || fx.sim.exists(&seg_path(2)).unwrap());
    fx.close().unwrap();
    // The spare segment 2 now carries another journal's salt.
    fx.forge(&seg_path(2), 0, &spare_header(2, 0xdead_beef));
    assert_corrupt(fx.reopen(Options::default()));
}

#[test]
fn activated_segments_without_generations_is_corrupt() {
    let mut fx = create(16, Options::default());
    fx.append(record(16, 0));
    fx.close().unwrap();
    fx.sim.remove_file(&dir().join("generations")).unwrap();
    assert_corrupt(fx.reopen(Options::default()));
}

#[test]
fn unfinished_create_is_reinitialized() {
    let options = small_segments();
    for power_loss in [false, true] {
        let mut finished = false;
        for n in 1..1000u64 {
            let (env, sim, _clock) = TestEnv::sim(n);
            sim.crash_at_op(n, if power_loss { Crash::PowerLoss(n) } else { Crash::Kill });
            let opened = Journal::open_with(DIR, options.clone(), &env);
            finished = opened.is_ok();
            drop(opened);
            let threads = env.threads.clone();
            bounded(move || threads.wait_all_exited());
            sim.crash_at_op(u64::MAX, Crash::Kill);
            if finished {
                break;
            }
            let created = sim.exists(&dir().join("generations")).unwrap();
            let env = env.after_crash(&sim);
            let journal = Journal::open_with(DIR, options.clone(), &env)
                .unwrap_or_else(|e| panic!("crash at op {n} (power loss {power_loss}): reopen: {e}"));
            let expect = if created { 2 } else { 1 };
            assert_eq!(journal.info().generation.get(), expect, "op {n}");
            let rt = rt();
            let p = rt.block_on(journal.append_durable(record(n, 0), Class::Durable)).unwrap();
            assert_eq!(p, pos(&format!("g{expect}.1")), "op {n}");
            rt.block_on(journal.close()).unwrap();
            let threads = env.threads.clone();
            bounded(move || threads.wait_all_exited());
            let again = Journal::open_with(DIR, options.clone(), &env).unwrap();
            // R6: a clean close and reopen keep the generation.
            assert_eq!(again.info().generation.get(), expect);
            rt.block_on(again.close()).unwrap();
        }
        assert!(finished, "open never got past the crash points");
    }
}

/// A new-journal open, then one barrier append and a close, cut at every storage call by a power loss that keeps
/// each un-fsynced mkdir on its own (`UnlinkLoss::AnySubsetAndMkdirs`, several seeds). POSIX gives no order between
/// unsynced namespace operations: btrfs kept `generations` without `main/` and `reap/`, and every later open failed.
/// The next open must succeed, as a new journal or the created one, and keep the record if its barrier returned.
#[test]
fn create_cut_by_power_loss_with_lost_mkdirs_reopens() {
    const SEEDS: u64 = 6;
    let options = small_segments();
    let rt = rt();
    let block = |f| rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") });
    let mut finished = false;
    for n in 1..1000u64 {
        for seed in 0..SEEDS {
            let (env, sim, _clock) = TestEnv::sim(n);
            sim.crash_at_op(n, Crash::Kill);
            let mut acked = None;
            if let Ok(journal) = Journal::open_with(DIR, options.clone(), &env) {
                acked = rt
                    .block_on(async {
                        tokio::time::timeout(HANG, journal.append_durable(record(n, 0), Class::Durable)).await
                    })
                    .expect("hung")
                    .ok();
                let closed = block(journal.close());
                finished |= acked.is_some() && closed.is_ok();
            }
            let threads = env.threads.clone();
            bounded(move || threads.wait_all_exited());
            sim.crash_at_op(u64::MAX, Crash::Kill);
            sim.power_loss_with(n * SEEDS + seed, UnlinkLoss::AnySubsetAndMkdirs);
            let created = sim.exists(&dir().join("generations")).unwrap();
            let env = env.after_crash(&sim);
            let journal = Journal::open_with(DIR, options.clone(), &env)
                .unwrap_or_else(|e| panic!("crash at op {n}, seed {seed}: reopen: {e}"));
            // A new journal is generation 1. The created one is 2 after a crash, or still 1 if its close got its
            // clean mark to disk (R6).
            let generation = journal.info().generation.get();
            assert!(generation == 1 || (created && generation == 2), "op {n}, seed {seed}: generation {generation}");
            if let Some(p) = acked {
                let records = records_of(&scan_main(&*sim, dir()).unwrap());
                assert_eq!(records.get(&p), Some(&record(n, 0)), "op {n}, seed {seed}: barrier record {p} lost");
            }
            block(journal.close()).unwrap();
            let threads = env.threads.clone();
            bounded(move || threads.wait_all_exited());
        }
        if finished {
            break;
        }
    }
    assert!(finished, "the run never got past the crash points");
}

/// A new-journal open cut by a kill at each storage call, then a second open cut by a kill at each of its calls,
/// then a power loss that keeps each un-fsynced mkdir on its own (`UnlinkLoss::AnySubsetAndMkdirs`). Only the
/// first kills that leave empty `main/` and `reap/` and no `generations` or `generations.tmp` are run on: there the
/// second open is a create with nothing to clean up, which finds the directories and skips the mkdirs. Its directory
/// sync before the `generations` rename must still run, or the rename can survive without the directories. The next
/// open must succeed.
#[test]
fn create_after_killed_create_syncs_existing_dirs() {
    const SEEDS: u64 = 8;
    let options = small_segments();
    // Opens a new journal in a fresh simulator with a kill at op `n`. Returns whether the open finished.
    let first = |n: u64| {
        let (env, sim, _clock) = TestEnv::sim(n);
        sim.crash_at_op(n, Crash::Kill);
        let finished = Journal::open_with(DIR, options.clone(), &env).is_ok();
        let threads = env.threads.clone();
        bounded(move || threads.wait_all_exited());
        sim.crash_at_op(u64::MAX, Crash::Kill);
        (env, sim, finished)
    };
    let mut first_finished = false;
    let mut cases = 0;
    for n in 1..1000u64 {
        let (_, sim, finished) = first(n);
        if finished {
            first_finished = true;
            break;
        }
        // Empty `main/` and `reap/` and no `generations` or `generations.tmp`: the next open is a create with nothing
        // to clean up, so no cleanup sync makes the directories durable for it.
        let empty = |sub: &str| sim.list(&dir().join(sub)).is_ok_and(|names| names.is_empty());
        let names = sim.list(dir()).unwrap_or_default();
        let leftover = names.iter().any(|name| name == "generations" || name == "generations.tmp");
        if !empty("main") || !empty("reap") || leftover {
            continue;
        }
        cases += 1;
        let mut second_finished = false;
        for m in 1..1000u64 {
            for seed in 0..SEEDS {
                let (env, sim, _) = first(n);
                let env = env.after_crash(&sim);
                sim.crash_at_op(m, Crash::Kill);
                second_finished = Journal::open_with(DIR, options.clone(), &env).is_ok();
                let threads = env.threads.clone();
                bounded(move || threads.wait_all_exited());
                sim.crash_at_op(u64::MAX, Crash::Kill);
                sim.power_loss_with((n * 1000 + m) * SEEDS + seed, UnlinkLoss::AnySubsetAndMkdirs);
                let env = env.after_crash(&sim);
                let journal = Journal::open_with(DIR, options.clone(), &env).unwrap_or_else(|e| {
                    panic!("first create killed at op {n}, second at op {m}, seed {seed}: reopen: {e}")
                });
                drop(journal);
                let threads = env.threads.clone();
                bounded(move || threads.wait_all_exited());
            }
            if second_finished {
                break;
            }
        }
        assert!(second_finished, "op {n}: the second open never got past the crash points");
    }
    assert!(first_finished, "the first open never got past the crash points");
    assert!(cases > 0, "no first kill left the directories without generations");
}

/// Writes `bytes` to a new file at `path` in the simulated cache and on disk.
fn put_file(sim: &SimStorage, path: &Path, bytes: &[u8]) {
    let f = sim.open(path, durable_log::OpenMode::CreateNew).unwrap();
    f.write_all_at(bytes, 0).unwrap();
    f.sync_data().unwrap();
}

/// A segment file of `len` bytes that starts with `header`.
fn seg_file(header: &[u8], len: usize) -> Vec<u8> {
    let mut b = vec![0u8; len];
    b[..header.len()].copy_from_slice(header);
    b
}

/// Without a `generations` file, only valid spares and temp files are leftovers of an unfinished create. Any other
/// segment file (damaged or newer-format header, an activated reap segment) is a double fault: `Corrupt`, and
/// nothing is removed.
#[test]
fn unfinished_create_never_removes_unknown_segments() {
    let salt = 0x51;
    let cases: [(&str, &str, Vec<u8>); 5] = [
        ("damaged main header", "main", seg_file(&[0xAB; 64], 4096)),
        ("newer main format", "main", seg_file(&seg_header(1, 1, salt, 3, 0), 4096)),
        ("short main file", "main", vec![0u8; 10]),
        ("damaged reap header", "reap", seg_file(&[0xCD; 64], 4096)),
        ("activated reap segment", "reap", seg_file(&seg_header(2, 1, salt, 1, 1), 4096)),
    ];
    for (what, sub, bytes) in cases {
        let (env, sim, _clock) = TestEnv::sim(28);
        for d in [DIR.to_string(), format!("{DIR}/main"), format!("{DIR}/reap")] {
            sim.create_dir(Path::new(&d)).unwrap();
        }
        let path = dir().join(sub).join(format!("{:020}.seg", 1));
        put_file(&sim, &path, &bytes);
        put_file(&sim, &dir().join("generations.tmp"), b"half a table");
        let r = Journal::open_with(DIR, small_segments(), &env);
        assert!(is_corrupt(&r), "{what}: expected Corrupt, got {:?}", r.err());
        assert_eq!(sim.read_cache(&path).as_deref(), Some(&bytes[..]), "{what}: the segment was changed");
        assert!(sim.exists(&dir().join("generations.tmp")).unwrap(), "{what}: generations.tmp was removed");
        assert!(!sim.exists(&dir().join("generations")).unwrap(), "{what}");
    }

    // Valid spares and a temp spare are leftovers: removed, and the journal is created.
    let (env, sim, _clock) = TestEnv::sim(29);
    for d in [DIR.to_string(), format!("{DIR}/main"), format!("{DIR}/reap")] {
        sim.create_dir(Path::new(&d)).unwrap();
    }
    put_file(&sim, &seg_path(1), &seg_file(&spare_header(1, salt), 4096));
    put_file(&sim, &dir().join("main").join(format!("{:020}.seg.tmp", 2)), &[0xEE; 100]);
    put_file(&sim, &dir().join("reap").join(format!("{:020}.seg", 1)), &seg_file(&seg_header(2, 1, salt, 1, 0), 4096));
    let journal = Journal::open_with(DIR, small_segments(), &env).expect("open over leftovers");
    assert_eq!(journal.info().generation.get(), 1);
    assert!(!sim.exists(&dir().join("reap").join(format!("{:020}.seg", 1))).unwrap());
    let rt = rt();
    rt.block_on(journal.close()).unwrap();
}

/// A non-empty directory that is not a journal: `UnsupportedFormat`, and no `LOCK` file is left in it.
#[test]
fn foreign_directory_gets_no_lock_file() {
    let (env, sim, _clock) = TestEnv::sim(30);
    sim.create_dir(dir()).unwrap();
    put_file(&sim, &dir().join("notes.txt"), b"not a journal");
    let r = Journal::open_with(DIR, Options::default(), &env);
    assert!(matches!(r, Err(Error::UnsupportedFormat { .. })), "{:?}", r.err());
    assert_eq!(sim.list(dir()).unwrap(), vec!["notes.txt".to_string()]);
}

#[test]
fn generations_failed_sync_then_reopen() {
    let mut fx = create(17, small_segments());
    // R6: a clean reopen keeps the generation, so each new one comes from a kill.
    fx.kill();
    // Generations 1-14: the next entry is the last one in the file's first sector, the one after starts the next.
    for g in 2..=14 {
        fx.reopen(small_segments()).unwrap();
        assert_eq!(fx.generation(), g);
        fx.kill();
    }
    // Open 15 fails syncing its table entry: the sector is left clean in the cache but old on disk.
    fx.env.failpoints.set("recovery.after_sync", FailAction::Hold, 0);
    let env = fx.env.after_crash(&fx.sim);
    let opening = thread::spawn({
        let env = env.clone();
        move || Journal::open_with(DIR, small_segments(), &env).map(drop)
    });
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held("recovery.after_sync"));
    fx.sim.fail_next(SimOp::SyncData, "generations", std::io::ErrorKind::Other);
    fx.env.failpoints.release("recovery.after_sync");
    let r = opening.join().unwrap();
    assert!(matches!(r, Err(Error::Io { .. })), "{r:?}");
    fx.wait_threads();
    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.generation(), 16);
    // R6: a power loss, not a close, so the next open is a crash open.
    fx.power_loss(17);
    // What is on disk now holds every entry.
    let snapshot = fx.sim.disk_snapshot();
    let on_disk = inspect_with(DIR, &fx.env.after_crash(&snapshot)).unwrap();
    let gens: Vec<u64> = on_disk.generations.iter().map(|(g, _)| g.get()).collect();
    assert_eq!(gens, (1..=16).collect::<Vec<_>>());
    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.generation(), 17);
    fx.close().unwrap();
}

#[test]
fn crash_during_recovery_then_recover() {
    for (i, point) in
        ["recovery.after_validate", "recovery.after_repair", "recovery.after_sync"].into_iter().enumerate()
    {
        let seed = 18 + i as u64;
        let mut fx = create(seed, small_segments());
        for i in 0..4 {
            fx.append(big(i));
        }
        fx.append_durable(big(4));
        // Records 6-10 across a rollover, unsynced; the kill keeps them; one sector of record 9 is lost.
        for i in 5..10 {
            fx.append(big(i));
        }
        fx.kill();
        let ninth = SEG_DATA + 3 * BIG_FRAME;
        fx.forge(&seg_path(2), ninth + 4096, &[0u8; 512]);
        fx.env.failpoints.set(point, FailAction::Error(std::io::ErrorKind::Other), 0);
        let r = fx.reopen(small_segments());
        assert!(r.is_err(), "{point}: the first reopen fails");
        fx.journal = None;
        fx.wait_threads();
        fx.reopen(small_segments()).unwrap_or_else(|e| panic!("{point}: {e}"));
        let records = fx.records();
        let expect: Vec<Position> = (1..=8).map(|s| pos(&format!("g1.{s}"))).collect();
        assert_eq!(records.keys().copied().collect::<Vec<_>>(), expect, "{point}");
        for (s, bytes) in (0..8).map(|i| (i + 1, big(i))) {
            assert_eq!(records[&pos(&format!("g1.{s}"))], bytes, "{point}");
        }
        assert_eq!(fx.append(record(seed, 0)), pos("g2.9"), "{point}: the failed open used no generation");
        fx.close().unwrap();
    }
}

#[test]
fn generation_never_reused() {
    let mut fx = create(21, Options::default());
    fx.append(record(21, 0));
    // R6: a kill, so the reopen is a crash open that writes a table entry.
    fx.kill();
    // Crash after the table entry, before `GenerationStart`: its write fails.
    fx.env.failpoints.set("recovery.after_sync", FailAction::Hold, 0);
    let env = fx.env.after_crash(&fx.sim);
    let opening = thread::spawn(move || Journal::open_with(DIR, Options::default(), &env).map(drop));
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held("recovery.after_sync"));
    fx.sim.fail_next(SimOp::Write, "00000000000000000001.seg", std::io::ErrorKind::Other);
    fx.env.failpoints.release("recovery.after_sync");
    assert!(opening.join().unwrap().is_err());
    fx.wait_threads();
    let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
    assert_eq!(report.generations.last().unwrap().0.get(), 2, "the table entry is there");
    fx.reopen(Options::default()).unwrap();
    assert_eq!(fx.generation(), 3);
    assert_eq!(fx.append(record(21, 1)), pos("g3.2"));
    fx.close().unwrap();
}

/// Generation 2 is known only from frames after E: its table entry is damaged (read as a torn last entry) and its
/// damaged `GenerationStart` ends the valid prefix, so only the step 5 scan sees its records. The next generation
/// must still be 3 (spec 5.5).
#[test]
fn generation_seen_only_after_e_is_not_reused() {
    let mut fx = create(27, Options::default());
    for i in 0..3 {
        fx.append(record(27, i));
    }
    // R6: a kill, so the reopen starts generation 2.
    fx.kill();
    fx.reopen(Options::default()).unwrap();
    assert_eq!(fx.generation(), 2);
    // No barrier, no tick, no size trigger: no Checkpoint follows the `GenerationStart`.
    for i in 3..6 {
        fx.append(record(27, i));
    }
    fx.kill();
    let gs = fx.frames().into_iter().find(|f| f.kind == ScannedKind::GenerationStart && f.generation == 2).unwrap();
    fx.sim.flip_bit(&seg_path(1), gs.offset + 40, 0);
    // Entry 1 (generation 2) of the table: header 32 bytes, entries 32 bytes each.
    fx.sim.flip_bit(&dir().join("generations"), 64 + 3, 0);
    let before = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).unwrap();
    assert_eq!(before.generations.iter().map(|(g, _)| g.get()).collect::<Vec<_>>(), vec![1]);
    assert_eq!(before.last, Some(pos("g1.3")));
    fx.reopen(Options::default()).unwrap();
    assert_eq!(fx.generation(), 3, "generation 2 was issued again");
    assert_eq!(fx.append(record(27, 9)), pos("g3.4"));
    fx.close().unwrap();
}

#[test]
fn barrier_on_earlier_generation() {
    let mut fx = create(22, Options::default());
    for i in 0..4 {
        fx.append(record(22, i));
    }
    fx.append_durable(record(22, 4));
    for i in 5..8 {
        fx.append(record(22, i));
    }
    fx.kill();
    let frames = fx.frames();
    let seventh = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == 7).unwrap();
    fx.sim.flip_bit(&seg_path(1), seventh.offset + 2, 4);
    fx.reopen(Options::default()).unwrap();
    let j = fx.j().clone();
    fx.block(j.wait_durable(pos("g1.3"))).unwrap();
    fx.block(j.wait_durable(pos("g1.6"))).unwrap();
    for lost in ["g1.7", "g1.9"] {
        let r = fx.block(j.wait_durable(pos(lost)));
        assert!(
            matches!(r, Err(Error::PositionLost { position, generation_ended_at: Some(end) })
                if position == pos(lost) && end == pos("g1.6")),
            "{lost}: {r:?}"
        );
    }
    assert!(matches!(fx.block(j.wait_durable(pos("g3.1"))), Err(Error::UnknownPosition(_))));
    assert!(matches!(fx.block(j.wait_durable(pos("g2.7"))), Err(Error::UnknownPosition(_))));
    assert!(matches!(fx.block(j.wait_durable(pos("g1.0"))), Err(Error::UnknownPosition(_))));
    let p = fx.append(record(22, 99));
    assert_eq!(p, pos("g2.7"));
    fx.block(j.wait_durable(p)).unwrap();
    drop(j);
    fx.close().unwrap();
}

#[test]
fn reopen_reads_bounded() {
    let mut fx = create(23, small_segments());
    let mut i = 0;
    while !fx.sim.exists(&seg_path(101)).unwrap() {
        // Each record certified, as timer ticks would, so the last opening Checkpoint is recent.
        fx.append_durable(vec![(i % 251) as u8; 200 * KIB]);
        i += 1;
    }
    fx.close().unwrap();
    let before = fx.sim.op_count(SimOp::Read);
    fx.reopen(small_segments()).unwrap();
    let reads = fx.sim.op_count(SimOp::Read) - before;
    assert!(reads <= 100 + 64, "{reads} reads to reopen");
    assert_eq!(seq(fx.append(record(23, 0))), i + 1);
    fx.close().unwrap();
}

#[test]
fn open_on_full_disk_is_nospace() {
    // No spare: spare 2's fill (the first one: R8, the open takes no spare) fails on a full disk. With one ready, the
    // close mark would go behind its opening `Checkpoint` instead of into the reserve (spec 5.2), and the reopen
    // would not need a new segment.
    let (env, sim, clock) = TestEnv::sim(24);
    env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    let journal = Journal::open_with(DIR, small_segments(), &env).expect("create");
    let mut fx = Fx { seed: 24, env, sim, clock, rt: rt(), journal: Some(journal) };
    let fp = fx.env.failpoints.clone();
    bounded(move || fp.wait_until_held("preparer.after_fill"));
    fx.sim.fail_next(SimOp::SyncData, "00000000000000000002.seg.tmp", std::io::ErrorKind::StorageFull);
    fx.env.failpoints.release("preparer.after_fill");
    // Fill segment 1's data area exactly: nothing but the reserved tail is left.
    for i in 0..15u8 {
        fx.append(vec![i; 65_536 - 28]);
    }
    let last = fx.append(vec![99; 65_144 - 28]);
    assert_eq!(last, pos("g1.16"));
    fx.close().unwrap();
    assert_eq!(fx.frames().last().unwrap().offset, MIB as u64 - 192, "close wrote its Checkpoint in the tail");
    fx.sim.fail_while(SimOp::Create, "/main/", std::io::ErrorKind::StorageFull);
    let r = fx.reopen(small_segments());
    assert!(matches!(r, Err(Error::NoSpace)), "{:?}", r.err());
    fx.wait_threads();
    let report = inspect_with(DIR, &fx.env).unwrap();
    assert_eq!(report.last, Some(last));
    assert_eq!(report.certified, Some(last));
    fx.sim.clear_faults();
    fx.reopen(small_segments()).unwrap();
    // R6: the failed open was a clean one (C7: NoSpace) and wrote no table entry; this one continues generation 1.
    assert!(fx.j().info().opened_clean);
    assert_eq!(fx.append(record(24, 0)), pos("g1.17"));
    fx.close().unwrap();
}

#[test]
fn reopen_with_new_segment_size() {
    let mut fx = create(25, small_segments());
    for i in 0..3 {
        fx.append(big(i));
    }
    fx.close().unwrap();
    let mut bigger = small_segments();
    bigger.segment_size = 2 * MIB as u64;
    fx.reopen(bigger.clone()).unwrap();
    for i in 3..10 {
        fx.append(big(i));
    }
    assert_eq!(fx.sim.read_cache(&seg_path(1)).unwrap().len(), MIB, "segment 1 keeps its size");
    assert_eq!(fx.sim.read_cache(&seg_path(2)).unwrap().len(), 2 * MIB, "new segments use the new size");
    fx.close().unwrap();
    fx.reopen(small_segments()).unwrap();
    let records = fx.records();
    assert_eq!(records.len(), 10);
    for (i, bytes) in records.values().enumerate() {
        assert_eq!(*bytes, big(i as u64));
    }
    fx.close().unwrap();
}

#[test]
fn inspect_never_writes() {
    let mut fx = create(26, small_segments());
    for i in 0..6 {
        fx.append(big(i));
    }
    fx.append_durable(record(26, 0));
    for i in 0..3 {
        fx.append(record(26, i + 1));
    }
    fx.kill();
    let ops = [SimOp::Write, SimOp::Create, SimOp::Rename, SimOp::Remove, SimOp::SyncData, SimOp::SyncDir];
    let before: Vec<u64> = ops.iter().map(|&op| fx.sim.op_count(op)).collect();
    let env = fx.env.after_crash(&fx.sim);
    let report = inspect_with(DIR, &env).unwrap();
    let after: Vec<u64> = ops.iter().map(|&op| fx.sim.op_count(op)).collect();
    assert_eq!(before, after, "inspect wrote");
    assert_eq!(report.certified, Some(pos("g1.7")));
    assert_eq!(report.last, Some(pos("g1.10")));
    assert_eq!(report.generations.iter().map(|(g, s)| (g.get(), *s)).collect::<Vec<_>>(), vec![(1, 1)]);
    assert!(report.segments.iter().any(|s| s.kind == "main" && s.id == 2 && s.frames > 0));
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    // The journal still opens afterwards.
    fx.reopen(small_segments()).unwrap();
    fx.close().unwrap();
}

/// With the `generations` file damaged or missing, open refuses the journal but the inspector still reports what
/// the segments hold (salt from the segment headers), with the table problem first.
#[test]
fn inspect_reports_without_a_usable_generations_file() {
    let mut fx = create(31, small_segments());
    for i in 0..5 {
        fx.append(big(i));
    }
    // The sixth rolls over into segment 2.
    let last = fx.append_durable(big(5));
    fx.close().unwrap();
    let gen_path = dir().join("generations");
    // A damaged header (the salt field), then no file at all.
    fx.sim.flip_bit(&gen_path, 20, 0);
    assert_corrupt(fx.reopen(small_segments()));
    fx.wait_threads();
    let damaged = inspect_with(DIR, &fx.env).unwrap();
    fx.sim.remove_file(&gen_path).unwrap();
    assert_corrupt(fx.reopen(small_segments()));
    fx.wait_threads();
    let missing = inspect_with(DIR, &fx.env).unwrap();
    for (what, report) in [("damaged", damaged), ("missing", missing)] {
        assert!(report.problems[0].contains("generations"), "{what}: {:?}", report.problems);
        assert!(report.generations.is_empty(), "{what}");
        assert_eq!(report.last, Some(last), "{what}");
        assert_eq!(report.certified, Some(last), "{what}");
        assert!(report.segments.iter().any(|s| s.kind == "main" && s.id == 2 && s.frames > 0), "{what}");
    }
    // A directory with neither `generations` nor segments is still not a journal.
    let (env, sim, _clock) = TestEnv::sim(32);
    sim.create_dir(dir()).unwrap();
    assert!(matches!(inspect_with(DIR, &env), Err(Error::UnsupportedFormat { .. })));
}

#[test]
fn real_storage_reopen_and_inspect() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("journal");
    let rt = rt();
    let mut options = Options::default();
    options.segment_size = MIB as u64;
    options.max_record = 256 * KIB;
    let j = Journal::open(&dir, options.clone()).unwrap();
    let p = rt.block_on(j.append_durable(b"one".to_vec(), Class::Durable)).unwrap();
    rt.block_on(j.close()).unwrap();
    // R6: the clean reopen keeps generation 1 and adds no table entry.
    let j = Journal::open(&dir, options.clone()).unwrap();
    assert!(j.info().opened_clean);
    assert_eq!(j.info().generation.get(), 1);
    rt.block_on(j.wait_durable(p)).unwrap();
    let q = rt.block_on(j.append_durable(b"two".to_vec(), Class::Durable)).unwrap();
    assert_eq!(q, pos("g1.2"));
    rt.block_on(j.close()).unwrap();
    let report = durable_log::inspect(&dir).unwrap();
    assert_eq!(report.last, Some(q));
    assert_eq!(report.certified, Some(q));
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert_eq!(report.generations.len(), 1);
}

/// Gate 3 review M1. A torn tail is on disk; the first open's sync of the zeroed tail fails, so the zeros are clean
/// in the cache but missing on disk. The second open must still write and sync the zeros: otherwise a power loss
/// after the new generation rolled over and certified a barrier brings the stale tail back, and the next open reads
/// it as lost certified data (`Corrupt`).
#[test]
fn failed_tail_zeroing_sync_then_power_loss_opens() {
    for seed in 0..20u64 {
        let mut fx = create(950 + seed, small_segments());
        fx.append_durable(record(1, 0));
        fx.append(vec![7u8; 480 * KIB]);
        fx.append(vec![8u8; 480 * KIB]);
        fx.kill();
        // As a power loss could leave the disk: everything written reached it except one sector of record 2.
        let x1 = fx.frames().iter().find(|f| f.kind == ScannedKind::Record && f.seq == 2).unwrap().offset;
        let h = fx.sim.open(&seg_path(1), durable_log::OpenMode::ReadWrite).unwrap();
        h.write_all_at(&[0u8; 512], (x1 / 512 + 2) * 512).unwrap();
        h.sync_data().unwrap();
        drop(h);
        fx.sim.fail_next(SimOp::SyncData, "00000000000000000001.seg", std::io::ErrorKind::Other);
        let r = fx.reopen(small_segments());
        assert!(matches!(r, Err(Error::Io { .. })), "seed {seed}: {:?}", r.err());
        fx.journal = None;
        fx.wait_threads();
        fx.reopen(small_segments()).unwrap();
        fx.append(vec![9u8; 480 * KIB]);
        fx.append(vec![10u8; 200 * KIB]);
        fx.append(vec![11u8; 480 * KIB]);
        let p = fx.append_durable(record(1, 1));
        fx.power_loss(seed);
        fx.reopen(small_segments()).unwrap_or_else(|e| panic!("seed {seed}: reopen after power loss: {e}"));
        assert!(fx.records().contains_key(&p), "seed {seed}: barrier record lost");
        fx.close().unwrap();
    }
}

/// Gate 3 review M2, held at the exact point: an open activates a new spare for generation 2 and is killed before
/// it writes its `GenerationStart`. The next open resumes that segment and writes generation 3 there. The journal
/// opens again, and the inspector, which enters segment 2 from segment 1, finds no problem.
#[test]
fn generation_start_lost_after_spare_activation() {
    let mut fx = create(901, small_segments());
    let a = fx.append(vec![1u8; 524_100]);
    // E lies in the last bytes of segment 1: the next `GenerationStart` must go to a new spare. The data area keeps
    // 128 bytes after b, so the sync's `Checkpoint` (96) still fits there (spec 5.2).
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
    assert!(seg2[64..64 + 28].iter().all(|&x| x == 0), "no GenerationStart yet");

    fx.reopen(small_segments()).unwrap();
    assert_eq!(fx.generation(), 3);
    let gs = fx.frames().into_iter().find(|f| f.kind == ScannedKind::GenerationStart && f.generation == 3).unwrap();
    assert_eq!((gs.segment, gs.offset), (2, 64), "generation 3 starts in the segment activated for generation 2");
    let records = fx.records();
    assert!(records.contains_key(&a) && records.contains_key(&b));
    let c = fx.append_durable(record(901, 0));
    fx.close().unwrap();
    let report = inspect_with(DIR, &fx.env).unwrap();
    assert!(report.problems.is_empty(), "inspector problems: {:?}", report.problems);
    assert_eq!(report.last, Some(c));
    fx.reopen(small_segments()).unwrap();
    assert!(fx.records().contains_key(&c));
    fx.close().unwrap();
}

/// Gate 3 review M2, every call. E lies in the last bytes of segment 1, so `GenerationStart` goes to a new spare.
/// Crash that reopen at each of its storage calls (kill or power loss), reopen again, use the journal and inspect
/// it: the certified records survive and the inspector finds no problem. A crash can leave the spare's activation
/// (with the lost generation) on disk without its `GenerationStart`; the next open writes a higher one there. The
/// preparer's calls interleave by timing, so a run can miss that exact state (its bug fails most runs, not all);
/// `generation_start_lost_after_spare_activation` holds it exactly.
#[test]
fn generation_start_in_new_spare_crash_sweep() {
    for power_loss in [false, true] {
        let mut n = 1u64;
        loop {
            let mut fx = create(900, small_segments());
            let a = fx.append(vec![1u8; 524_100]);
            let b = fx.append_durable(vec![2u8; 523_896]);
            fx.kill();
            fx.sim.crash_at_op(n, if power_loss { Crash::PowerLoss(n) } else { Crash::Kill });
            let r = fx.reopen(small_segments());
            fx.sim.crash_at_op(u64::MAX, Crash::Kill);
            if r.is_ok() {
                // The reopen finished before call `n`: every call was covered.
                fx.kill();
                break;
            }
            let alive = fx.env.storage.exists(dir()).is_ok();
            assert!(!alive, "op {n}: reopen failed without the crash: {:?}", r.err());
            fx.journal = None;
            fx.wait_threads();
            let what = format!("power loss {power_loss}, crash at op {n}");
            fx.reopen(small_segments()).unwrap_or_else(|e| panic!("{what}: second reopen: {e}"));
            let records = fx.records();
            assert!(records.contains_key(&a) && records.contains_key(&b), "{what}: certified records lost");
            let c = fx.append_durable(record(900, n));
            fx.close().unwrap();
            let report = inspect_with(DIR, &fx.env).unwrap();
            assert!(report.problems.is_empty(), "{what}: inspector problems: {:?}", report.problems);
            fx.reopen(small_segments()).unwrap_or_else(|e| panic!("{what}: third reopen: {e}"));
            assert!(fx.records().contains_key(&c), "{what}");
            fx.close().unwrap();
            n += 1;
        }
        assert!(n > 10, "power loss {power_loss}: the reopen finished after only {n} storage calls");
    }
}

/// Gate 3 re-review: the torn frame is the last one in the segment before E's. Open 1 zeroes it in the cache and
/// its sync fails. Open 2 reads zeros there, so its walk continues into the next segment and E moves there. Step 7
/// must still write the predecessor's zeros to disk; otherwise a later power loss brings the torn frame back and the
/// next open reads a `Checkpoint` in the next segment as lost certified data (`Corrupt`).
#[test]
fn failed_zeroing_sync_in_predecessor_then_power_loss_opens() {
    for seed in 0..20u64 {
        let mut fx = create(977 + seed, small_segments());
        fx.append(vec![7u8; 480 * KIB]);
        fx.append(vec![8u8; 480 * KIB]);
        fx.append_durable(vec![3u8; 60_000]);
        wait_for("checkpoint", || {
            fx.frames().iter().filter(|f| f.segment == 1 && f.kind == ScannedKind::Checkpoint).count() >= 1
        });
        fx.append(vec![4u8; 100 * KIB]);
        fx.kill();
        let frames = fx.frames();
        let c = frames.iter().rfind(|f| f.segment == 1).unwrap();
        assert_eq!(c.kind, ScannedKind::Checkpoint, "segment 1 must end with the barrier's Checkpoint");
        let c_off = c.offset;
        assert!(frames.iter().any(|f| f.segment == 2 && f.kind == ScannedKind::Record));
        // The disk after the power loss: everything is there except the last 8 bytes of that Checkpoint.
        let h = fx.sim.open(&seg_path(1), durable_log::OpenMode::ReadWrite).unwrap();
        h.write_all_at(&[0u8; 8], c_off + 80).unwrap();
        h.sync_data().unwrap();
        let h2 = fx.sim.open(&seg_path(2), durable_log::OpenMode::ReadWrite).unwrap();
        h2.sync_data().unwrap();
        drop((h, h2));
        fx.sim.fail_next(SimOp::SyncData, "00000000000000000001.seg", std::io::ErrorKind::Other);
        let res = fx.reopen(small_segments());
        assert!(matches!(res, Err(Error::Io { .. })), "{:?}", res.err());
        fx.journal = None;
        fx.wait_threads();
        fx.reopen(small_segments()).unwrap();
        let q = fx.append_durable(record(1, 1));
        fx.power_loss(seed);
        fx.reopen(small_segments()).unwrap_or_else(|e| panic!("seed {seed}: reopen after power loss: {e}"));
        assert!(fx.records().contains_key(&q), "seed {seed}: barrier record lost");
        fx.close().unwrap();
    }
}
