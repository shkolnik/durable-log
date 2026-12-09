#![cfg(feature = "fault-injection")]
//! Reap rules in recovery (plan gate 5, unit B; spec 8.4, 8.5, 8.7, 8.8 and 9): `Reaped` frames in the walk,
//! `ReapRef` checks after it, reap headers and bodies in the recovery sync, reap cleanup at open, the next reap id,
//! and no reap segment resumed across an open.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedFrame, ScannedKind, TestFrame, overwrite_main_frame, reap_bodies, scan_main};
use durable_log::{
    Class, Clock, Error, FailAction, Journal, Limits, OpenMode, Options, Position, Prefill, Record, SimOp, SimStorage,
    Start, Storage, TestClock, TestEnv, inspect_with,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

mod support;

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
const KIB: usize = 1 << 10;
const TTL: Duration = Duration::from_secs(60);
/// `reap_ttl / 16`, clamped up to 10 s.
const ROLL: Duration = Duration::from_secs(10);
const INTERVAL: Duration = Duration::from_secs(1);
const SECOND: Duration = Duration::from_secs(1);
/// Larger than a standard reap segment can hold, so it gets a dedicated segment.
const LARGE: usize = 300 * KIB;
/// Clock threads parked when the journal is idle: sync, main preparer, reap preparer, reaper.
const IDLE_SLEEPERS: usize = 4;
/// Every frame head is 28 bytes; a reap body frame is its head plus the body, padded to 8 bytes.
const FRAME_HEAD: u64 = 28;
/// The segment header.
const HEADER_LEN: usize = 64;

fn options() -> Options {
    options_ttl(TTL)
}

fn options_ttl(ttl: Duration) -> Options {
    let mut o = Options::default();
    o.segment_size = 1 << 20;
    o.max_record = 512 * KIB;
    o.reap_segment_size = 256 << 10;
    o.reap_ttl = Some(ttl);
    o.reap_interval = INTERVAL;
    o
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn nanos(d: Duration) -> i64 {
    d.as_nanos() as i64
}

fn reap_path(id: u64) -> PathBuf {
    Path::new(DIR).join("reap").join(format!("{id:020}.seg"))
}

fn bytes(i: u64, len: usize) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(i.wrapping_mul(0x9e37_79b9).wrapping_add(17));
    (0..len).map(|_| rng.random()).collect()
}

fn seq_of(p: Position) -> u64 {
    u64::from_be_bytes(p.encode()[9..17].try_into().unwrap())
}

/// Spins until `cond` holds; the deadline only turns a hang into a failure.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + HANG;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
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

/// `(reap id, offset, len, expiry)` of a `ReapRef` frame.
fn reap_ref(f: &ScannedFrame) -> (u64, u64, u32, i64) {
    assert_eq!(f.kind, ScannedKind::ReapRef);
    let u = |at: usize| u64::from_le_bytes(f.payload[at..at + 8].try_into().unwrap());
    (u(0), u(8), u32::from_le_bytes(f.payload[16..20].try_into().unwrap()), u(20) as i64)
}

/// The `ReapRef` for `p` among `frames`.
fn ref_of(frames: &[ScannedFrame], p: Position) -> (u64, u64, u32, i64) {
    let f = frames
        .iter()
        .find(|f| f.kind == ScannedKind::ReapRef && f.generation == p.generation().get() && f.seq == seq_of(p))
        .unwrap_or_else(|| panic!("no ReapRef for {p}"));
    reap_ref(f)
}

/// The highest `Reaped.through` among `frames`.
fn max_reaped(frames: &[ScannedFrame]) -> Option<u64> {
    frames
        .iter()
        .filter(|f| f.kind == ScannedKind::Reaped)
        .map(|f| u64::from_le_bytes(f.payload[0..8].try_into().unwrap()))
        .max()
}

/// `reaped_through` in the last `GenerationStart` among `frames`.
fn last_start_reaped_through(frames: &[ScannedFrame]) -> u64 {
    let f = frames.iter().rev().find(|f| f.kind == ScannedKind::GenerationStart).expect("a GenerationStart");
    u64::from_le_bytes(f.payload[64..72].try_into().unwrap())
}

/// Every file under the journal directory, with its bytes, as `storage` holds them.
fn all_files(storage: &dyn Storage) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut dirs = vec![PathBuf::from(DIR)];
    while let Some(d) = dirs.pop() {
        for name in storage.list(&d).unwrap() {
            let p = d.join(name);
            if storage.is_dir(&p).unwrap() {
                dirs.push(p);
            } else {
                let f = storage.open(&p, OpenMode::Read).unwrap();
                let mut buf = vec![0u8; f.len().unwrap() as usize];
                f.read_exact_at(&mut buf, 0).unwrap();
                out.insert(p, buf);
            }
        }
    }
    out
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// Files under the journal directory, in `storage`, that hold `needle`.
fn holding(storage: &dyn Storage, needle: &[u8]) -> Vec<PathBuf> {
    all_files(storage).into_iter().filter(|(_, b)| contains(b, needle)).map(|(p, _)| p).collect()
}

/// Overwrites `bytes` at `offset` of `path` in the page cache (test damage, or a crash state built by hand).
fn write_cache(sim: &SimStorage, path: &Path, offset: u64, bytes: &[u8]) {
    sim.open(path, OpenMode::ReadWrite).unwrap().write_all_at(bytes, offset).unwrap();
}

/// A record with a marker in the middle, to find in raw file bytes.
fn secret(marker: &[u8]) -> Vec<u8> {
    let mut b = bytes(1, 300);
    b.extend_from_slice(marker);
    b.extend_from_slice(&bytes(2, 300));
    b
}

fn corrupt_detail(r: Result<Journal, Error>) -> String {
    match r {
        Err(Error::Corrupt(d)) => format!("{}: {}", d.path.display(), d.detail),
        Err(e) => panic!("want Corrupt, got {e}"),
        Ok(_) => panic!("want Corrupt, the open succeeded"),
    }
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    clock: Arc<TestClock>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
    t0: i64,
}

fn open(seed: u64) -> Fx {
    open_armed(seed, |_| {})
}

/// Opens a new journal; `arm` runs on the test env first. Waits until the first spares are ready and every clock
/// thread is parked, so tests start from a quiet journal.
fn open_armed(seed: u64, arm: impl FnOnce(&TestEnv)) -> Fx {
    open_full(seed, options(), arm)
}

fn open_with(seed: u64, options: Options) -> Fx {
    open_full(seed, options, |_| {})
}

fn open_full(seed: u64, options: Options, arm: impl FnOnce(&TestEnv)) -> Fx {
    let (env, sim, clock) = TestEnv::sim(seed);
    arm(&env);
    let journal = Journal::open_with(DIR, options, &env).expect("open");
    let t0 = clock.wall_nanos();
    let fx = Fx { env, sim, clock, rt: rt(), journal: Some(journal), t0 };
    wait_for("the spares", || {
        fx.sim.exists(&Path::new(DIR).join("main").join(format!("{:020}.seg", 2))).unwrap()
            && fx.reap_files().len() == 1
    });
    fx.wait_sleepers(IDLE_SLEEPERS);
    fx
}

impl Fx {
    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, b: Vec<u8>, class: Class) -> Position {
        self.block(self.j().append(b, class)).expect("append")
    }

    fn durable(&self, b: Vec<u8>) -> Position {
        self.block(self.j().append_durable(b, Class::Durable)).expect("append_durable")
    }

    fn reap(&self, b: Vec<u8>) -> Position {
        self.append(b, Class::Reapable)
    }

    fn reap_durable(&self, b: Vec<u8>) -> Position {
        self.block(self.j().append_durable(b, Class::Reapable)).expect("append_durable")
    }

    fn wait_sleepers(&self, n: usize) {
        wait_for("the clock threads to park", || self.clock.sleepers() == n);
    }

    /// Moves the clocks by `d` once every clock thread is parked.
    fn step(&self, d: Duration) {
        self.wait_sleepers(IDLE_SLEEPERS);
        let clock = self.clock.clone();
        bounded(move || clock.advance(d));
    }

    /// `count` steps of one second each: one reaper pass per step.
    fn seconds(&self, count: u64) {
        for _ in 0..count {
            self.step(SECOND);
        }
    }

    /// Reap segment ids in the page cache.
    fn reap_files(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self
            .sim
            .list(&Path::new(DIR).join("reap"))
            .unwrap()
            .iter()
            .filter_map(|n| n.strip_suffix(".seg").and_then(|d| d.parse().ok()))
            .collect();
        ids.sort_unstable();
        ids
    }

    fn cache_frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim, Path::new(DIR)).unwrap()
    }

    fn disk_frames(&self) -> Vec<ScannedFrame> {
        scan_main(&*self.sim.disk_snapshot(), Path::new(DIR)).unwrap()
    }

    /// `expires-at` from a reap segment's header in the page cache.
    fn expires_at(&self, id: u64) -> i64 {
        let b = self.sim.read_cache(&reap_path(id)).expect("reap segment");
        i64::from_le_bytes(b[56..64].try_into().unwrap())
    }

    /// Every record from `Beginning`.
    fn read_all(&self) -> Vec<Record> {
        let mut out = Vec::new();
        let mut start = Start::Beginning;
        loop {
            let batch = self.j().read(start, Limits { max_records: 3, max_bytes: 64 << 20 }).expect("read");
            if batch.records.is_empty() {
                return out;
            }
            start = batch.next;
            out.extend(batch.records);
        }
    }

    fn positions(&self) -> Vec<Position> {
        self.read_all().iter().map(|r| r.position).collect()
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

    fn kill(&mut self) {
        self.sim.kill();
        self.journal = None;
        self.wait_threads();
    }

    /// Stops a journal whose threads may be held or failing: drops it and waits for its threads.
    fn drop_journal(&mut self) {
        self.journal = None;
        self.wait_threads();
    }

    fn try_reopen(&mut self, options: Options) -> Result<Journal, Error> {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        Journal::open_with(DIR, options, &self.env)
    }

    /// Reopens and waits until every clock thread is parked.
    fn reopen_with(&mut self, options: Options) {
        let journal = self.try_reopen(options).expect("reopen");
        self.journal = Some(journal);
        self.wait_sleepers(IDLE_SLEEPERS);
    }

    fn reopen(&mut self) {
        self.reopen_with(options());
    }
}

/// The reaper writes `Reaped` while the journal is idle and unlinks; then a kill. The `ReapRef` is certified and its
/// segment gone, and only the `Reaped` frame (no `Checkpoint` follows an idle one) says why: reopen succeeds and the
/// reaped record reads as a gap.
#[test]
fn idle_reap_then_kill_reopens() {
    let mut fx = open(1);
    let d1 = fx.durable(bytes(1, 64));
    let r = fx.reap_durable(bytes(2, 64));
    let d2 = fx.durable(bytes(3, 64));
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert!(!fx.reap_files().contains(&1));
    assert_eq!(max_reaped(&fx.cache_frames()), Some(1));
    // The last frame before the kill is the idle `Reaped` frame.
    let frames = fx.cache_frames();
    assert_eq!(frames.last().unwrap().kind, ScannedKind::Reaped);
    fx.kill();
    fx.reopen();
    assert_eq!(fx.positions(), vec![d1, d2]);
    let at = fx.j().read(Start::At(r), Limits { max_records: 10, max_bytes: 1 << 20 }).expect("read at the gap");
    assert_eq!(at.records.iter().map(|x| x.position).collect::<Vec<_>>(), vec![d2]);
    // The reaped state carries into the new generation.
    assert_eq!(last_start_reaped_through(&fx.cache_frames()), 1);
    fx.close();
}

/// A `ReapRef` above the certified position whose body is not on disk ends the valid prefix there: it and everything
/// after it are a lost tail.
#[test]
fn reapref_without_body_above_certified_ends_prefix() {
    for missing in ["zeroed body", "missing segment"] {
        let mut fx = open(2);
        let d1 = fx.durable(bytes(1, 64));
        let r = fx.reap(bytes(2, 200));
        let d2 = fx.append(bytes(3, 64), Class::Durable);
        let (id, offset, len, _) = ref_of(&fx.cache_frames(), r);
        fx.kill();
        match missing {
            "zeroed body" => {
                let zeros = vec![0u8; (FRAME_HEAD + u64::from(len)) as usize];
                write_cache(&fx.sim, &reap_path(id), offset, &zeros);
            }
            _ => fx.sim.remove_file(&reap_path(id)).unwrap(),
        }
        fx.reopen();
        assert_eq!(fx.positions(), vec![d1], "{missing}");
        let frames = fx.cache_frames();
        assert!(frames.iter().all(|f| f.generation != 1 || f.seq < seq_of(r)), "{missing}: {r} or {d2} survived");
        // The new generation continues at the lost seq.
        let d3 = fx.append(bytes(4, 64), Class::Durable);
        assert_eq!(seq_of(d3), seq_of(r), "{missing}");
        fx.close();
    }
}

/// A `ReapRef` at or below the certified position whose body is not on disk is `Corrupt`; the inspector reports it
/// and changes nothing.
#[test]
fn reapref_without_body_below_certified_is_corrupt() {
    for damage in ["zeroed body", "missing segment", "bit flip"] {
        let mut fx = open(3);
        let r = fx.reap_durable(bytes(1, 200));
        fx.durable(bytes(2, 64));
        let (id, offset, len, _) = ref_of(&fx.cache_frames(), r);
        fx.kill();
        match damage {
            "zeroed body" => {
                let zeros = vec![0u8; (FRAME_HEAD + u64::from(len)) as usize];
                write_cache(&fx.sim, &reap_path(id), offset, &zeros);
            }
            "missing segment" => fx.sim.remove_file(&reap_path(id)).unwrap(),
            _ => fx.sim.flip_bit(&reap_path(id), offset + FRAME_HEAD + 7, 3),
        }
        let detail = corrupt_detail(fx.try_reopen(options()));
        assert!(detail.contains("ReapRef at or below certified"), "{damage}: {detail}");
        assert!(detail.contains(&format!("{id:020}.seg")), "{damage}: {detail}");

        let writes = [SimOp::Write, SimOp::Create, SimOp::Rename, SimOp::Remove, SimOp::SyncData, SimOp::SyncDir];
        let before: Vec<u64> = writes.iter().map(|&op| fx.sim.op_count(op)).collect();
        let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).expect("inspect");
        let after: Vec<u64> = writes.iter().map(|&op| fx.sim.op_count(op)).collect();
        assert_eq!(before, after, "{damage}: the inspector wrote");
        assert!(
            report.problems.iter().any(|p| p.contains("ReapRef at or below certified")),
            "{damage}: {:?}",
            report.problems
        );
        // Open refuses again: nothing was repaired.
        assert!(matches!(fx.try_reopen(options()), Err(Error::Corrupt(_))), "{damage}");
        fx.wait_threads();
    }
}

/// A crash keeps a reap body but not its activation header: the segment reads as a spare (or as a torn header).
/// Above the certified position the prefix ends before the `ReapRef`, and step 8 deletes the segment, so the stale
/// body is gone from the disk and the cache. The crash state is built by hand after a kill: the header bytes are put
/// back as the spare's (or damaged), as a power loss that kept the body's sector but not the header's would leave
/// them.
#[test]
fn reap_header_torn_to_spare_is_deleted() {
    let marker = b"STALE-BODY-MARKER-0c4e8d2a91b7".to_vec();
    for header in ["spare", "torn"] {
        let mut fx = open(4);
        let spare_header = fx.sim.read_cache(&reap_path(1)).unwrap()[..HEADER_LEN].to_vec();
        let d = fx.durable(bytes(1, 64));
        let r = fx.reap(secret(&marker));
        assert_eq!(ref_of(&fx.cache_frames(), r).0, 1);
        fx.kill();
        match header {
            "spare" => write_cache(&fx.sim, &reap_path(1), 0, &spare_header),
            // Only part of the activation reached the header.
            _ => write_cache(&fx.sim, &reap_path(1), 32, &[0u8; 16]),
        }
        assert_eq!(holding(&*fx.sim, &marker), vec![reap_path(1)]);
        fx.reopen();
        assert_eq!(fx.positions(), vec![d], "{header}");
        assert!(fx.sim.read_disk(&reap_path(1)).is_none(), "{header}: the segment is still on disk");
        assert!(!fx.reap_files().contains(&1), "{header}");
        assert_eq!(holding(&*fx.sim.disk_snapshot(), &marker), Vec::<PathBuf>::new(), "{header}");
        assert_eq!(holding(&*fx.sim, &marker), Vec::<PathBuf>::new(), "{header}");
        fx.close();
    }
}

/// The reaper unlinked a covered segment but the directory sync did not happen before a power loss: the file comes
/// back. Open deletes it (spec 8.8) before it returns.
#[test]
fn resurrected_reaped_file_is_deleted() {
    let mut resurrected = 0;
    for seed in 0..16u64 {
        let mut fx = open_armed(seed, |env| env.failpoints.set("reaper.before_dir_sync", FailAction::Hold, 0));
        let r = fx.reap_durable(bytes(1, 64));
        let d = fx.durable(bytes(2, 64));
        fx.seconds((TTL + ROLL).as_secs() - 1);
        // The pass that reaps holds before its directory sync and does not park, so this step runs on its own
        // thread.
        fx.wait_sleepers(IDLE_SLEEPERS);
        let clock = fx.clock.clone();
        let stepper = thread::spawn(move || clock.advance(SECOND));
        fx.env.failpoints.wait_until_held("reaper.before_dir_sync");
        assert!(!fx.reap_files().contains(&1));
        fx.sim.power_loss(seed);
        fx.env.failpoints.release("reaper.before_dir_sync");
        stepper.join().unwrap();
        fx.drop_journal();
        // The `Reaped` frame was synced before the unlink.
        assert_eq!(max_reaped(&fx.disk_frames()), Some(1), "seed {seed}");
        if fx.sim.read_disk(&reap_path(1)).is_none() {
            continue;
        }
        resurrected += 1;
        // The inspector shows it as reaped and leaves it.
        let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).expect("inspect");
        let seg = report.segments.iter().find(|s| s.kind == "reap" && s.id == 1).expect("reap segment 1");
        assert_eq!(seg.state, "reaped", "seed {seed}");
        assert!(fx.sim.read_disk(&reap_path(1)).is_some());
        fx.reopen();
        assert!(fx.sim.read_disk(&reap_path(1)).is_none(), "seed {seed}: the reaped file is still on disk");
        assert!(!fx.reap_files().contains(&1), "seed {seed}");
        assert_eq!(fx.positions(), vec![d], "seed {seed}");
        assert!(fx.read_all().iter().all(|x| x.position != r));
        fx.close();
    }
    assert!(resurrected > 0, "no seed brought the reaped file back");
}

/// `reaped_through` comes from the certified state too, not only from `Reaped` frames the walk meets: after the
/// `Reaped` frame lies in a main segment before the certified one and several idle reopens, it still holds, and a
/// reaped file that comes back is still deleted at open.
#[test]
fn reaped_through_survives_long_idle_history() {
    let mut fx = open(6);
    fx.reap_durable(bytes(1, 64));
    let copy = fx.sim.read_cache(&reap_path(1)).unwrap();
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert_eq!(max_reaped(&fx.cache_frames()), Some(1));
    let reaped_in = fx.cache_frames().iter().find(|f| f.kind == ScannedKind::Reaped).unwrap().segment;
    // Durable records over three more main segments, certified as they go (a barrier every fourth), so each new
    // segment's opening `Checkpoint` names a recent certified position.
    for i in 0..56 {
        if i % 4 == 3 {
            fx.durable(bytes(10 + i, 64 * KIB));
        } else {
            fx.append(bytes(10 + i, 64 * KIB), Class::Durable);
        }
    }
    // R6: kills, not closes, so each reopen is a crash open that writes a `GenerationStart`.
    fx.kill();
    for _ in 0..3 {
        fx.reopen();
        fx.kill();
    }
    let frames = fx.cache_frames();
    // Recovery's walk starts at the segment the last segment's opening `Checkpoint` certifies into: past the
    // `Reaped` frame.
    let last_seg = frames.last().unwrap().segment;
    let opening = frames.iter().find(|f| f.segment == last_seg && f.kind == ScannedKind::Checkpoint).unwrap();
    let walk_from = u64::from_le_bytes(opening.payload[16..24].try_into().unwrap());
    assert!(walk_from > reaped_in, "the Reaped frame is in segment {reaped_in}, the walk starts at {walk_from}");
    assert_eq!(last_start_reaped_through(&frames), 1);
    // The reaped file comes back.
    let f = fx.sim.open(&reap_path(1), OpenMode::CreateNew).unwrap();
    f.write_all_at(&copy, 0).unwrap();
    f.sync_data().unwrap();
    fx.sim.sync_dir(&Path::new(DIR).join("reap")).unwrap();
    drop(f);
    fx.reopen();
    assert_eq!(last_start_reaped_through(&fx.cache_frames()), 1);
    assert!(fx.sim.read_disk(&reap_path(1)).is_none(), "the reaped file was not deleted at open");
    fx.close();
}

/// Reap ids are never used twice, across opens: not when every reap file was reaped, nor for a spare (never
/// activated, deleted at open), nor for a dedicated segment.
#[test]
fn reap_ids_never_reused() {
    let mut fx = open(7);
    let mut seen = BTreeSet::new();
    let note = |fx: &Fx, seen: &mut BTreeSet<u64>| seen.extend(fx.reap_files());
    let r1 = fx.reap_durable(bytes(1, 64));
    wait_for("reap spare 2", || fx.reap_files() == vec![1, 2]);
    let r2 = fx.reap_durable(bytes(2, LARGE));
    note(&fx, &mut seen);
    let frames = fx.cache_frames();
    seen.extend([ref_of(&frames, r1).0, ref_of(&frames, r2).0]);
    // Everything expires and is reaped; the preparer makes a spare above the covered ids.
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    note(&fx, &mut seen);
    let through = max_reaped(&fx.cache_frames()).expect("a Reaped frame");
    assert!(through >= 3, "Reaped through {through}");
    fx.kill();
    note(&fx, &mut seen);
    let top = *seen.last().unwrap();
    fx.reopen();
    // The spare left at the kill was deleted at open; its id is not handed out again.
    let r3 = fx.reap(bytes(3, 64));
    let r4 = fx.reap(bytes(4, LARGE));
    let frames = fx.cache_frames();
    for (p, what) in [(r3, "standard"), (r4, "dedicated")] {
        let id = ref_of(&frames, p).0;
        assert!(id > top, "the new {what} segment got id {id}; ids up to {top} were used before ({seen:?})");
    }
    assert!(fx.reap_files().iter().all(|&id| id > top), "{:?} after {seen:?}", fx.reap_files());
    fx.close();
}

/// A reap segment is never resumed across an open: the first reapable append of a new generation activates a new
/// segment, and the old one keeps its header.
#[test]
fn reap_segment_not_resumed() {
    for crash in [false, true] {
        let mut fx = open(8);
        let r1 = fx.reap_durable(bytes(1, 64));
        let old = ref_of(&fx.cache_frames(), r1).0;
        let header = fx.sim.read_cache(&reap_path(old)).unwrap()[..HEADER_LEN].to_vec();
        if crash {
            fx.kill();
        } else {
            fx.close();
        }
        fx.reopen();
        let r2 = fx.reap(bytes(2, 64));
        let new = ref_of(&fx.cache_frames(), r2).0;
        assert!(new > old, "crash {crash}: the body went into segment {new}, activated before the open");
        assert_eq!(fx.sim.read_cache(&reap_path(old)).unwrap()[..HEADER_LEN], header[..], "crash {crash}");
        assert_eq!(fx.positions(), vec![r1, r2], "crash {crash}");
        fx.close();
    }
}

/// RF4: a reopen with a longer TTL does not change an old segment's `expires-at`; it is reaped on its own schedule,
/// and new bodies go into a new segment with the new TTL.
#[test]
fn reopen_with_new_ttl_keeps_old_expires_at() {
    let mut fx = open(9);
    let r1 = fx.reap_durable(bytes(1, 64));
    let old_expires = fx.expires_at(1);
    assert_eq!(old_expires, fx.t0 + nanos(TTL + ROLL));
    fx.close();
    let long = Duration::from_secs(1600);
    // 1600 s / 16 = 100 s.
    let long_roll = Duration::from_secs(100);
    fx.reopen_with(options_ttl(long));
    let opened_at = fx.clock.wall_nanos();
    let r2 = fx.reap(bytes(2, 64));
    let new = ref_of(&fx.cache_frames(), r2).0;
    assert!(new > 1);
    assert_eq!(fx.expires_at(1), old_expires, "the old segment's expires-at changed");
    assert_eq!(fx.expires_at(new), opened_at + nanos(long + long_roll));
    assert_eq!(ref_of(&fx.cache_frames(), r2).3, opened_at + nanos(long));
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert!(!fx.reap_files().contains(&1), "the old segment was not reaped on its own schedule");
    assert!(fx.reap_files().contains(&new));
    assert_eq!(fx.positions(), vec![r2]);
    assert!(fx.read_all().iter().all(|x| x.position != r1));
    fx.close();
}

/// A reap spare being prepared at a crash is left as a temp file: open deletes it, and its id is not used again.
#[test]
fn reap_temp_file_deleted_and_id_not_reused() {
    let mut fx = open(10);
    // The next fill is reap spare 2's, made when the first reapable append takes spare 1.
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    let r1 = fx.reap(bytes(1, 64));
    fx.env.failpoints.wait_until_held("preparer.after_fill");
    let tmp = Path::new(DIR).join("reap").join(format!("{:020}.seg.tmp", 2));
    assert!(fx.sim.exists(&tmp).unwrap());
    fx.sim.kill();
    fx.env.failpoints.release("preparer.after_fill");
    fx.drop_journal();
    fx.reopen();
    assert!(!fx.sim.exists(&tmp).unwrap(), "the temp file is still there");
    assert!(fx.sim.read_disk(&tmp).is_none(), "the temp file is still on disk");
    let r2 = fx.reap(bytes(2, 64));
    let id = ref_of(&fx.cache_frames(), r2).0;
    assert!(id > 2, "the new segment got id {id}, the temp file's id or lower");
    assert_eq!(fx.positions(), vec![r1, r2]);
    fx.close();
}

/// A reap segment with another journal's salt is `Corrupt` (as a main one is). A damaged header is `Corrupt` too
/// when a `ReapRef` in the valid prefix names it (spec 8.8): here each one was allocated before the walk's starting
/// checkpoint, and a `ReapRef` names it, in the walk or before it. The inspector reports every case.
#[test]
fn bad_reap_header_is_corrupt() {
    let damages = [
        "foreign salt",
        "damaged header",
        "old damaged header",
        "damaged header below a newer segment",
        "newest damaged header named before the walk",
        "newest damaged header, history before the walk damaged",
    ];
    for damage in damages {
        let mut fx = open(11);
        let r1 = fx.reap_durable(bytes(1, 64));
        assert_eq!(ref_of(&fx.cache_frames(), r1).0, 1);
        fx.close();
        match damage {
            "foreign salt" => {
                // A spare of another journal, with another salt, put in under a free id.
                let other = TestEnv { salt: Some(0x5a17), ..fx.env.after_crash(&fx.sim) };
                let k = Journal::open_with("/k", options(), &other).expect("open the other journal");
                wait_for("its reap spare", || fx.sim.exists(Path::new("/k/reap/00000000000000000001.seg")).unwrap());
                fx.block(k.close()).unwrap();
                bounded(move || other.threads.wait_all_exited());
                let copy = fx.sim.read_cache(Path::new("/k/reap/00000000000000000001.seg")).unwrap();
                let f = fx.sim.open(&reap_path(9), OpenMode::CreateNew).unwrap();
                f.write_all_at(&copy, 0).unwrap();
            }
            "damaged header" => {
                // Segment 1 is named by a certified `ReapRef`, and the next reapable body goes to segment 2.
                fx.reopen();
                let r2 = fx.reap_durable(bytes(2, 64));
                assert!(ref_of(&fx.cache_frames(), r2).0 > 1);
                fx.close();
                fx.sim.flip_bit(&reap_path(1), 20, 0);
            }
            "old damaged header" => {
                // Segment 1's `ReapRef` lies before the segment recovery's walk starts in, so no walked ref names
                // segment 1; a walked ref names a later one. Only step 8's id rule tells the damage from a torn
                // activation.
                fx.reopen();
                for i in 0..56 {
                    if i % 4 == 3 {
                        fx.durable(bytes(10 + i, 64 * KIB));
                    } else {
                        fx.append(bytes(10 + i, 64 * KIB), Class::Durable);
                    }
                }
                fx.close();
                fx.reopen();
                let r2 = fx.reap_durable(bytes(2, 64));
                assert!(ref_of(&fx.cache_frames(), r2).0 > 1);
                fx.close();
                let frames = fx.cache_frames();
                let last_seg = frames.last().unwrap().segment;
                let opening = frames.iter().find(|f| f.segment == last_seg && f.kind == ScannedKind::Checkpoint);
                let walk_from = u64::from_le_bytes(opening.unwrap().payload[16..24].try_into().unwrap());
                let r1_in = frames.iter().find(|f| f.kind == ScannedKind::ReapRef).unwrap().segment;
                assert!(walk_from > r1_in, "segment 1's ReapRef is in segment {r1_in}, the walk starts at {walk_from}");
                fx.sim.flip_bit(&reap_path(1), 20, 0);
            }
            "damaged header below a newer segment" => {
                // Every `ReapRef` lies before the segment recovery's walk starts in, so the walk names no reap id.
                // Segment 1 was allocated before the walk's starting checkpoint, a newer activated segment sits above
                // it, and the read of the older history finds its `ReapRef`: damage, not a header to delete.
                fx.reopen();
                let r2 = fx.reap_durable(bytes(2, 64));
                assert!(ref_of(&fx.cache_frames(), r2).0 > 1);
                for i in 0..56 {
                    if i % 4 == 3 {
                        fx.durable(bytes(10 + i, 64 * KIB));
                    } else {
                        fx.append(bytes(10 + i, 64 * KIB), Class::Durable);
                    }
                }
                fx.close();
                fx.reopen();
                fx.close();
                let frames = fx.cache_frames();
                let last_seg = frames.last().unwrap().segment;
                let opening = frames.iter().find(|f| f.segment == last_seg && f.offset == HEADER_LEN as u64).unwrap();
                // A `GenerationStart` holds its state after four u64 fields.
                let at = if opening.kind == ScannedKind::GenerationStart { 32 } else { 0 };
                let walk_from = u64::from_le_bytes(opening.payload[at + 16..at + 24].try_into().unwrap());
                let last_ref = frames.iter().filter(|f| f.kind == ScannedKind::ReapRef).map(|f| f.segment).max();
                assert!(
                    walk_from > last_ref.unwrap(),
                    "a ReapRef is in segment {last_ref:?}; the walk starts at {walk_from}"
                );
                fx.sim.flip_bit(&reap_path(1), 20, 0);
            }
            d if d.starts_with("newest damaged header") => {
                // Segment 1 is the newest reap segment and no walked `ReapRef` names any id, but its `ReapRef` lies
                // before the walk start. Only the read of the older main segments finds it (gate 5 re-review N3).
                // With that history damaged, the read cannot reach the walk start, so nothing can be ruled out.
                fx.reopen();
                for i in 0..56 {
                    if i % 4 == 3 {
                        fx.durable(bytes(10 + i, 64 * KIB));
                    } else {
                        fx.append(bytes(10 + i, 64 * KIB), Class::Durable);
                    }
                }
                fx.close();
                fx.reopen();
                fx.close();
                let frames = fx.cache_frames();
                let last_seg = frames.last().unwrap().segment;
                let opening = frames.iter().find(|f| f.segment == last_seg && f.offset == HEADER_LEN as u64).unwrap();
                let at = if opening.kind == ScannedKind::GenerationStart { 32 } else { 0 };
                let walk_from = u64::from_le_bytes(opening.payload[at + 16..at + 24].try_into().unwrap());
                let refs: Vec<u64> =
                    frames.iter().filter(|f| f.kind == ScannedKind::ReapRef).map(|f| reap_ref(f).0).collect();
                assert_eq!(refs, vec![1]);
                let last_ref = frames.iter().filter(|f| f.kind == ScannedKind::ReapRef).map(|f| f.segment).max();
                assert!(
                    walk_from > last_ref.unwrap(),
                    "a ReapRef is in segment {last_ref:?}; the walk starts at {walk_from}"
                );
                fx.sim.flip_bit(&reap_path(1), 20, 0);
                if d.ends_with("damaged") {
                    // Inside segment 1's `GenerationStart`, before the `ReapRef`.
                    fx.sim.flip_bit(
                        &Path::new(DIR).join("main").join(format!("{:020}.seg", 1)),
                        HEADER_LEN as u64 + 40,
                        0,
                    );
                }
            }
            _ => unreachable!(),
        }
        let detail = corrupt_detail(fx.try_reopen(options()));
        let want = if damage == "foreign salt" { "salt" } else { "damaged" };
        assert!(detail.contains(want), "{damage}: {detail}");
        let report = inspect_with(DIR, &fx.env.after_crash(&fx.sim)).expect("inspect");
        assert!(report.problems.iter().any(|p| p.contains(want)), "{damage}: {:?}", report.problems);
        fx.wait_threads();
    }
}

/// Step 7 rewrites and syncs the reap bodies that uncertified `ReapRef`s name, before the new generation certifies
/// them: a power loss right after the open keeps every accepted reapable record readable.
#[test]
fn recovery_syncs_reap_bodies() {
    for seed in 0..12u64 {
        let mut fx = open(100 + seed);
        let d = fx.durable(bytes(1, 64));
        let mut rs = Vec::new();
        for i in 0..6 {
            rs.push(fx.reap(bytes(10 + i, 700)));
        }
        fx.kill();
        fx.reopen();
        let mut want = vec![d];
        want.extend(&rs);
        assert_eq!(fx.positions(), want, "seed {seed}");
        fx.sim.power_loss(seed);
        fx.drop_journal();
        fx.reopen();
        assert_eq!(fx.positions(), want, "seed {seed}: after a power loss right after the open");
        let bodies = reap_bodies(&*fx.sim, Path::new(DIR)).unwrap();
        assert_eq!(bodies.len(), rs.len(), "seed {seed}");
        fx.close();
    }
}

/// A torn activation of a reap spare made before the walk's starting checkpoint (spec 8.8): the spare's id is below
/// that checkpoint's `next_reap_id`, but no `ReapRef` in the valid prefix names it, so it is deleted, not
/// `Corrupt`. Spare 1 is made at open; a main rollover writes an opening `Checkpoint` that counts it;
/// then a reapable append activates it and the crash keeps only part of that header write.
#[test]
fn torn_activation_of_spare_made_before_checkpoint_is_deleted() {
    let mut fx = open(12);
    let mut want = Vec::new();
    for i in 0..17 {
        want.push(fx.append(bytes(10 + i, 64 * KIB), Class::Durable));
    }
    let frames = fx.cache_frames();
    let last_seg = frames.last().unwrap().segment;
    assert_eq!(last_seg, 2, "the durable records did not roll to main segment 2");
    let opening = frames.iter().find(|f| f.segment == 2 && f.kind == ScannedKind::Checkpoint).unwrap();
    assert_eq!(u64::from_le_bytes(opening.payload[40..48].try_into().unwrap()), 2, "next_reap_id in the checkpoint");
    let r = fx.reap(bytes(1, 64));
    assert_eq!(ref_of(&fx.cache_frames(), r).0, 1);
    fx.kill();
    // Only part of the activation reached the header.
    write_cache(&fx.sim, &reap_path(1), 32, &[0u8; 16]);
    fx.reopen();
    assert_eq!(fx.positions(), want);
    assert!(!fx.reap_files().contains(&1));
    assert!(fx.sim.read_disk(&reap_path(1)).is_none(), "the torn segment is still on disk");
    fx.close();
}

/// Spec 9: a kill after a record expired, then a system clock an hour behind at the next open. Each reaper pass
/// persisted a clock reading while the reap segment was unreaped, so journal time restarts past the expiry.
#[test]
fn kill_then_clock_behind_at_reopen_keeps_expired_hidden() {
    kill_then_clock_behind(13, options());
}

/// The same with `clock_checkpoint_interval` 90 s: no idle reading is written in the 65 s, so only the bump by 90 s
/// at the crash open keeps the record hidden.
#[test]
fn kill_then_clock_behind_with_long_clock_interval_keeps_expired_hidden() {
    let mut o = options();
    o.clock_checkpoint_interval = Some(Duration::from_secs(90));
    kill_then_clock_behind(16, o);
}

/// R13: at a crash open with the system clock below the newest reading R and an unreaped reap segment, journal time
/// starts at exactly `R + clock_checkpoint_interval`, not `R + reap_interval`.
#[test]
fn crash_bump_uses_the_clock_interval() {
    let mut o = options();
    o.reap_interval = Duration::from_secs(30);
    o.clock_checkpoint_interval = Some(Duration::from_secs(90));
    let mut fx = open_with(17, o.clone());
    fx.reap_durable(bytes(1, 64));
    fx.seconds(7);
    // This barrier's `Checkpoint` is the newest reading: R = t0 + 7 s. No idle reading is due before the kill.
    fx.durable(bytes(2, 64));
    fx.kill();
    fx.clock.set_wall(fx.t0 - nanos(Duration::from_secs(3600)));
    fx.reopen_with(o);
    // The test clock does not move during the open, so the expiry shows where journal time started.
    let p = fx.reap(bytes(3, 64));
    let expiry = ref_of(&fx.cache_frames(), p).3;
    assert_eq!(expiry - nanos(TTL), fx.t0 + nanos(Duration::from_secs(7 + 90)), "journal time did not start at R + C");
    fx.close();
}

fn kill_then_clock_behind(seed: u64, options: Options) {
    let mut fx = open_with(seed, options.clone());
    let r = fx.reap_durable(bytes(1, 64));
    let d = fx.append(bytes(2, 64), Class::Durable);
    fx.seconds(TTL.as_secs() + 5);
    assert_eq!(fx.positions(), vec![d], "expired while running");
    assert!(fx.reap_files().contains(&1));
    fx.kill();
    fx.clock.set_wall(fx.t0 - nanos(Duration::from_secs(3600)));
    fx.reopen_with(options);
    assert_eq!(fx.positions(), vec![d], "an expired record came back after a kill and a clock behind at reopen");
    assert!(fx.read_all().iter().all(|x| x.position != r));
    fx.close();
}

/// Spec 9: the system clock is behind while the journal runs, with a 30 s `reap_interval` (and so a 30 s clock
/// checkpoint interval). The record expires between two idle readings and the kill comes before the next one, so the
/// newest reading is older than the expiry. Open starts journal time at that reading plus 30 s, past the expiry.
#[test]
fn behind_clock_kill_between_passes_keeps_expired_hidden() {
    let mut o = options();
    o.reap_interval = Duration::from_secs(30);
    let mut fx = open_with(14, o.clone());
    fx.step(Duration::from_secs(5));
    // Expiry t0 + 65 s.
    let r = fx.reap_durable(bytes(1, 64));
    let d = fx.append(bytes(2, 64), Class::Durable);
    fx.clock.set_wall(fx.t0 - nanos(Duration::from_secs(86_400)));
    // Readings: the barrier's at t0 + 5 s, the tick that certifies `d` at t0 + 6 s, then idle ones 30 s apart at
    // t0 + 36 s and t0 + 66 s. Journal time runs on to t0 + 65.5 s, past the expiry and before the next reading.
    fx.seconds(60);
    fx.step(Duration::from_millis(500));
    assert_eq!(fx.positions(), vec![d], "expired while running");
    fx.kill();
    fx.reopen_with(o);
    assert_eq!(fx.positions(), vec![d], "an expired record came back after a kill between reaper passes");
    assert!(fx.read_all().iter().all(|x| x.position != r));
    fx.close();
}

/// Spec 9 bound: `Reaped.through` is a prefix, so after a reopen with a shorter TTL a new segment waits for an older
/// segment with a later `expires-at`. It goes within `reap_interval` after the older one's `expires-at`, not within
/// the new TTL's `reap_ttl + reap_roll + reap_interval`.
#[test]
fn shorter_ttl_after_reopen_waits_for_older_segment() {
    let mut fx = open_with(15, options_ttl(Duration::from_secs(3600)));
    let r1 = fx.reap_durable(bytes(1, 64));
    // 3600 s / 16 = 225 s of roll.
    let old_expires = fx.expires_at(1);
    assert_eq!(old_expires, fx.t0 + nanos(Duration::from_secs(3600 + 225)));
    fx.close();
    fx.reopen();
    let r2 = fx.reap_durable(bytes(2, 64));
    let id = ref_of(&fx.cache_frames(), r2).0;
    assert!(id > 1);
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert_eq!(fx.positions(), vec![r1]);
    assert_eq!(max_reaped(&fx.cache_frames()), None);
    assert!(fx.reap_files().contains(&id), "segment {id} did not wait for segment 1");
    // To two seconds before segment 1's expires-at, then past it by more than `reap_interval`.
    fx.step(Duration::from_nanos((old_expires - fx.clock.wall_nanos()) as u64) - 2 * SECOND);
    assert!(fx.reap_files().contains(&1) && fx.reap_files().contains(&id), "{:?}", fx.reap_files());
    fx.seconds(2 + INTERVAL.as_secs() + 1);
    assert!(max_reaped(&fx.cache_frames()) >= Some(id));
    assert!(!fx.reap_files().contains(&1) && !fx.reap_files().contains(&id), "{:?}", fx.reap_files());
    fx.close();
}

/// Spec 8.5: a `ReapRef` whose expiry is past its segment's `expires-at` breaks the append-path invariant. At or
/// below the certified position it is `Corrupt`; above it, it ends the valid prefix.
#[test]
fn reapref_expiring_after_its_segment() {
    for certified in [true, false] {
        let mut fx = open(16);
        let d1 = fx.durable(bytes(1, 64));
        let r = if certified { fx.reap_durable(bytes(2, 64)) } else { fx.reap(bytes(2, 64)) };
        fx.append(bytes(3, 64), Class::Durable);
        let frames = fx.cache_frames();
        let f = frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(r)).unwrap();
        let (id, offset, len, expiry) = reap_ref(f);
        assert!(expiry <= fx.expires_at(id));
        let (segment, at) = (f.segment, f.offset);
        fx.kill();
        let bad = TestFrame::ReapRef {
            generation: 1,
            seq: seq_of(r),
            reap_id: id,
            offset,
            len,
            expiry: fx.expires_at(id) + 1,
        };
        overwrite_main_frame(&*fx.sim, Path::new(DIR), segment, at, bad).unwrap();
        if certified {
            let detail = corrupt_detail(fx.try_reopen(options()));
            assert!(detail.contains("expires after its segment"), "{detail}");
            fx.wait_threads();
        } else {
            fx.reopen();
            assert_eq!(fx.positions(), vec![d1]);
            fx.close();
        }
    }
}

/// Spec 9: a kept reap segment's activation time counts as a clock reading at open. After a long idle period with
/// no reading in the log, a reapable append activates a segment and a kill comes before any newer reading. With the
/// clock behind at the next open, journal time restarts after that activation, not at the old reading, so the
/// record expires one TTL of running time after its append.
#[test]
fn reopen_clock_starts_after_reap_activation() {
    let mut fx = open(17);
    fx.step(Duration::from_secs(1000));
    let r = fx.reap(bytes(1, 64));
    assert_eq!(ref_of(&fx.cache_frames(), r).3, fx.t0 + nanos(Duration::from_secs(1000) + TTL));
    fx.kill();
    fx.clock.set_wall(fx.t0 - nanos(Duration::from_secs(3600)));
    fx.reopen();
    assert_eq!(fx.positions(), vec![r]);
    fx.step(TTL);
    assert_eq!(fx.positions(), Vec::<Position>::new(), "journal time restarted below the reap segment's activation");
    fx.close();
}

/// Spec 9 (gate 5 re-review N1): a clean close ends with a close-marked `Checkpoint` whose reading is the time of the
/// close, so the next open starts journal time at `max(system clock, R)`, with no `reap_interval` bump. TTL 60 s,
/// interval 30 s, and the clock stepped back 1 s while the journal is stopped. Three clean close and reopen cycles
/// with no running time keep the record; before the fix each open moved journal time 30 s ahead and the record
/// was gone. It still expires one TTL after its append.
#[test]
fn clean_close_with_clock_behind_does_not_expire_early() {
    let mut o = options();
    o.reap_interval = Duration::from_secs(30);
    let mut fx = open_with(19, o.clone());
    let r = fx.reap_durable(bytes(1, 64));
    assert_eq!(ref_of(&fx.cache_frames(), r).3, fx.t0 + nanos(TTL));
    fx.close();
    fx.clock.set_wall(fx.clock.wall_nanos() - nanos(SECOND));
    for cycle in 0..3 {
        fx.reopen_with(o.clone());
        assert_eq!(fx.positions(), vec![r], "cycle {cycle}: a clean reopen expired the record early");
        fx.close();
        let last = fx.cache_frames().pop().unwrap();
        assert_eq!((last.kind, last.seq), (ScannedKind::Checkpoint, 1), "cycle {cycle}: no close mark at the end");
    }
    fx.reopen_with(o);
    fx.step(TTL);
    assert_eq!(fx.positions(), Vec::<Position>::new(), "the record outlived its TTL");
    fx.close();
}

/// Spec 8.8 (gate 5 re-review N3): a large reapable append holds dedicated id 2 while standard segment 3 is
/// activated; main rolls, so the walk's starting checkpoint counts id 3; the large append completes; a kill tears
/// id 2's activation. Its `ReapRef` lies above the certified position and ends the prefix, so no `ReapRef` in the
/// valid prefix names id 2: the open succeeds and the torn file is deleted, though id 2 is below the starting
/// checkpoint's `next_reap_id` and below the newest activated segment.
#[test]
fn torn_dedicated_activation_below_newer_segment_is_deleted() {
    let mut fx = open(20);
    let j = fx.j().clone();
    let mut large = Box::pin(async move { j.append(bytes(9, LARGE), Class::Reapable).await });
    // One poll sends the dedicated request. The preparer holds after the fill, so the segment cannot be ready during
    // that poll and the append cannot get past it; once released, the segment waits for a poll that never comes.
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    fx.rt.block_on(async {
        tokio::select! {
            biased;
            _ = &mut large => panic!("the large append finished on its first poll"),
            _ = std::future::ready(()) => {}
        }
    });
    fx.env.failpoints.wait_until_held("preparer.after_fill");
    fx.env.failpoints.release("preparer.after_fill");
    wait_for("dedicated segment 2", || fx.reap_files() == vec![1, 2]);
    // Fill segment 1 so the next bodies roll to standard segment 3, above the dedicated id.
    let mut want: Vec<Position> = (0..6).map(|i| fx.reap(bytes(i, 60 * KIB))).collect();
    let frames = fx.cache_frames();
    assert_eq!((ref_of(&frames, want[0]).0, ref_of(&frames, want[5]).0), (1, 3));
    // Main rolls; the opening checkpoint of its new segment counts id 3, and the barrier certifies it.
    for i in 0..17 {
        want.push(fx.append(bytes(20 + i, 64 * KIB), Class::Durable));
    }
    want.push(fx.durable(bytes(40, 64)));
    let frames = fx.cache_frames();
    let last_seg = frames.last().unwrap().segment;
    assert!(last_seg >= 2, "main did not roll");
    let opening = frames.iter().find(|f| f.segment == last_seg && f.offset == HEADER_LEN as u64).unwrap();
    assert_eq!(opening.kind, ScannedKind::Checkpoint);
    assert!(u64::from_le_bytes(opening.payload[40..48].try_into().unwrap()) > 3, "next_reap_id in the checkpoint");
    let p = fx.block(&mut large).expect("the large append");
    assert_eq!(ref_of(&fx.cache_frames(), p).0, 2);
    fx.kill();
    // Only part of the activation reached the header.
    write_cache(&fx.sim, &reap_path(2), 32, &[0u8; 16]);
    fx.reopen();
    assert_eq!(fx.positions(), want);
    assert!(!fx.reap_files().contains(&2));
    assert!(fx.sim.read_disk(&reap_path(2)).is_none(), "the torn segment is still on disk");
    fx.close();
}

/// Review probe: a clean close, a reopen, then a kill. The prefix no longer ends with the close mark, so the open
/// after the kill must bump as for any crash.
#[test]
fn stale_close_mark_then_kill_still_bumps() {
    let mut o = options();
    o.reap_interval = Duration::from_secs(30);
    let mut fx = open_with(21, o.clone());
    fx.close();
    fx.reopen_with(o.clone());
    fx.step(Duration::from_secs(5));
    let r = fx.reap_durable(bytes(1, 64));
    let d = fx.append(bytes(2, 64), Class::Durable);
    fx.clock.set_wall(fx.t0 - nanos(Duration::from_secs(86_400)));
    fx.seconds(65);
    assert_eq!(fx.positions(), vec![d], "expired while running");
    fx.kill();
    fx.reopen_with(o);
    assert_eq!(fx.positions(), vec![d], "an expired record came back: a stale close mark was read as a clean close");
    assert!(fx.read_all().iter().all(|x| x.position != r));
    fx.close();
}

/// The crash driver's seed 19250 (a race in which storage call the kill hit): a kill cut a reapable append after
/// the activation of its reap segment and its body were written, before its `ReapRef` was. Nothing had synced that
/// segment, and nothing would: the crash open kept it, activated in the page cache only, and the next run neither
/// wrote to it nor synced it. A clean close and a power loss then kept a body sector and lost the header's, so the
/// segment read as a spare with a stale body in it, and the clean open kept it as its reap spare (C6). Spec 8.8: the
/// crash open deletes a reap segment activated above the certified position that no accepted `ReapRef` names.
/// Here a failed main write stands in for the kill at that call, so every run reaches the same state, and the power
/// loss is built by hand: the first sector of each reap segment goes back to its bytes on disk, and the rest of the
/// page cache reaches the disk.
#[test]
fn orphan_reap_activation_is_deleted_at_crash_open() {
    let marker = b"ORPHAN-BODY-MARKER-5d1f3a77c2e0".to_vec();
    // The marker lies past the first sector of the segment, so the power loss below keeps it.
    let body = [bytes(1, 600), marker.clone(), bytes(2, 300)].concat();
    let mut fx = open(22);
    let d = fx.durable(bytes(1, 64));
    // A sync pass woken by the writer holds after its capture, so nothing syncs the segment before the kill.
    fx.env.failpoints.set("sync.after_capture", FailAction::Hold, 0);
    // The activation of spare 1 and the body reach the page cache; the write of the `ReapRef` fails.
    fx.sim.fail_next(SimOp::Write, "/j/main/", std::io::ErrorKind::Other);
    assert!(fx.block(fx.j().append(body, Class::Reapable)).is_err(), "the main write did not fail");
    fx.sim.kill();
    fx.env.failpoints.release("sync.after_capture");
    // Scan only once the threads are stopped: a preparer can rename a temporary file between the list and the open.
    fx.drop_journal();
    assert_eq!(holding(&*fx.sim, &marker), vec![reap_path(1)]);
    assert_eq!(holding(&*fx.sim.disk_snapshot(), &marker), Vec::<PathBuf>::new(), "the body was synced");
    // No reap spare is ready at the close, as in the driver's run, where the close stopped the preparer mid-fill:
    // the clean open then has no other spare to keep.
    let mut explicit = options();
    explicit.prefill = Prefill::Explicit;
    fx.reopen_with(explicit.clone());
    assert_eq!(fx.positions(), vec![d]);
    let d2 = fx.durable(bytes(2, 64));
    fx.close();
    // A power loss after the clean close: each reap segment's first sector as on disk, the rest as in the cache.
    fx.sim.kill();
    for id in fx.reap_files() {
        let path = reap_path(id);
        let disk = fx.sim.read_disk(&path).unwrap_or_default();
        let sector = disk.len().min(512);
        write_cache(&fx.sim, &path, 0, &disk[..sector]);
        fx.sim.open(&path, OpenMode::ReadWrite).unwrap().sync_data().unwrap();
    }
    fx.reopen_with(explicit);
    assert!(fx.j().info().opened_clean, "the close returned Ok, so the open is clean");
    assert_eq!(fx.positions(), vec![d, d2]);
    if let Err(msg) = support::tail_is_zero(&*fx.sim.disk_snapshot(), Path::new(DIR)) {
        panic!("after the clean open, on disk: {msg}");
    }
    assert_eq!(holding(&*fx.sim, &marker), Vec::<PathBuf>::new(), "the orphan body is still in a file");
    fx.close();
}
