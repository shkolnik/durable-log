#![cfg(feature = "fault-injection")]
//! Reapable records and the reaper (plan gate 5, unit A; spec 5.3, 6.1, 9 and 10): reap side segments, dedicated
//! segments for large bodies, logical expiry in reads, physical deletion by the reaper, and the journal clock.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use durable_log::testing::{ScannedFrame, ScannedKind, all_synced, cached_reap_handles, reap_bodies, scan_main};
use durable_log::{
    Class, Clock, Error, FailAction, Journal, Limits, Options, Position, Record, SimOp, SimStorage, Start, Storage,
    TestClock, TestEnv,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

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
const ALL: Limits = Limits { max_records: 10_000, max_bytes: 64 << 20 };
/// Clock threads parked when the journal is idle: sync, main preparer, reap preparer, reaper.
const IDLE_SLEEPERS: usize = 4;

fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = 1 << 20;
    o.max_record = 512 * KIB;
    o.reap_segment_size = 256 << 10;
    o.reap_ttl = Some(TTL);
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

/// Polls `f` once with a waker that does nothing: `Pending` shows it ran up to a wait and waits there.
fn poll_once<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

/// `(reap id, offset, len, expiry)` of a `ReapRef` frame.
fn reap_ref(f: &ScannedFrame) -> (u64, u64, u32, i64) {
    assert_eq!(f.kind, ScannedKind::ReapRef);
    let u = |at: usize| u64::from_le_bytes(f.payload[at..at + 8].try_into().unwrap());
    (u(0), u(8), u32::from_le_bytes(f.payload[16..20].try_into().unwrap()), u(20) as i64)
}

/// `through` of a `Reaped` frame.
fn reaped_through(f: &ScannedFrame) -> u64 {
    assert_eq!(f.kind, ScannedKind::Reaped);
    u64::from_le_bytes(f.payload[0..8].try_into().unwrap())
}

/// The highest `Reaped.through` among `frames`.
fn max_reaped(frames: &[ScannedFrame]) -> Option<u64> {
    frames.iter().filter(|f| f.kind == ScannedKind::Reaped).map(reaped_through).max()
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
                let f = storage.open(&p, durable_log::OpenMode::Read).unwrap();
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
    fx.quiet();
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

    fn reap(&self, b: Vec<u8>) -> Position {
        self.append(b, Class::Reapable)
    }

    fn reap_durable(&self, b: Vec<u8>) -> Position {
        self.block(self.j().append_durable(b, Class::Reapable)).expect("append_durable")
    }

    /// Spare main segment 2 and the first reap spare are ready, and every clock thread is parked.
    fn quiet(&self) {
        wait_for("the spares", || {
            self.sim.exists(&Path::new(DIR).join("main").join(format!("{:020}.seg", 2))).unwrap()
                && self.reap_files().len() == 1
        });
        self.wait_sleepers(IDLE_SLEEPERS);
    }

    fn wait_sleepers(&self, n: usize) {
        wait_for("the clock threads to park", || self.clock.sleepers() == n);
    }

    /// Moves the clocks by `d` once `n` clock threads are parked.
    fn step_with(&self, n: usize, d: Duration) {
        self.wait_sleepers(n);
        let clock = self.clock.clone();
        bounded(move || clock.advance(d));
    }

    fn step(&self, d: Duration) {
        self.step_with(IDLE_SLEEPERS, d);
    }

    /// `count` steps of one second each: one reaper pass per step.
    fn seconds(&self, count: u64) {
        for _ in 0..count {
            self.step(SECOND);
        }
    }

    /// The journal's wall time since open, from the test clock.
    fn elapsed(&self) -> Duration {
        Duration::from_nanos((self.clock.wall_nanos() - self.t0) as u64)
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

    fn close(mut self) {
        let journal = self.journal.take().expect("open");
        self.block(journal.close()).expect("close");
        self.wait_threads();
    }

    fn kill(&mut self) {
        self.sim.kill();
        self.journal = None;
        self.wait_threads();
    }

    fn reopen(&mut self) {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options(), &self.env).expect("reopen"));
    }
}

#[test]
fn reapable_round_trip_until_expiry() {
    let fx = open(1);
    let d1 = fx.append(bytes(1, 100), Class::Durable);
    let r1 = fx.reap(bytes(2, 200));
    let d2 = fx.append(bytes(3, 0), Class::Durable);
    let r2 = fx.reap(bytes(4, 100 * KIB));
    let all = fx.read_all();
    let got: Vec<_> = all.iter().map(|r| (r.position, r.class, r.bytes.clone())).collect();
    assert_eq!(
        got,
        vec![
            (d1, Class::Durable, bytes(1, 100)),
            (r1, Class::Reapable, bytes(2, 200)),
            (d2, Class::Durable, bytes(3, 0)),
            (r2, Class::Reapable, bytes(4, 100 * KIB)),
        ]
    );
    // The body is in the reap segment, not in the main log.
    let main = fx.cache_frames();
    assert!(!main.iter().any(|f| contains(&f.payload, &bytes(2, 200))));
    let refs: Vec<_> = main.iter().filter(|f| f.kind == ScannedKind::ReapRef).collect();
    assert_eq!(refs.len(), 2);
    let bodies = reap_bodies(&*fx.sim, Path::new(DIR)).unwrap();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0].3, bytes(2, 200));

    let mut early = fx.j().follow(Start::Beginning);
    let first = fx.block(early.next_batch()).unwrap().unwrap();
    assert_eq!(first.records.len(), 4);

    fx.step(TTL);
    // Expired: gone from every read, its position a gap.
    assert_eq!(fx.positions(), vec![d1, d2]);
    let at = fx.j().read(Start::At(r1), ALL).unwrap();
    assert_eq!(at.records.iter().map(|r| r.position).collect::<Vec<_>>(), vec![d2]);
    assert_eq!(at.next, Start::After(r2), "next moves past the skipped records");
    // A batch with only skipped records is empty but still moves `next`.
    let tail = fx.j().read(Start::After(d2), ALL).unwrap();
    assert!(tail.records.is_empty());
    assert_eq!(tail.next, Start::After(r2));

    // A follower past a run of expired records waits for the next record, then returns it.
    let mut late = fx.j().follow(Start::After(d2));
    let j = fx.j().clone();
    let d3 = fx.block(async move {
        let wait = tokio::spawn(async move { late.next_batch().await });
        tokio::task::yield_now().await;
        let d3 = j.append(bytes(5, 10), Class::Durable).await.unwrap();
        let batch = wait.await.unwrap().unwrap().unwrap();
        assert_eq!(batch.records.iter().map(|r| r.position).collect::<Vec<_>>(), vec![d3]);
        d3
    });
    // The early follower returns only the new record.
    let next = fx.block(early.next_batch()).unwrap().unwrap();
    assert_eq!(next.records.iter().map(|r| r.position).collect::<Vec<_>>(), vec![d3]);
    // A fresh reapable record reads back.
    let r3 = fx.reap(bytes(6, 50));
    assert_eq!(fx.positions(), vec![d1, d2, d3, r3]);
    fx.close();
}

/// Spec 5.3: the sync syncs reap segments before main segments. Power loss after the reap sync and before the main
/// sync: every `ReapRef` that reached the disk has its body there.
#[test]
fn body_synced_before_ref() {
    let mut refs_checked = 0;
    for seed in 0..300u64 {
        let fx = open_armed(seed, |env| env.failpoints.set("sync.between_reap_and_main", FailAction::Hold, 0));
        let mut rng = StdRng::seed_from_u64(seed);
        let mut acked = BTreeMap::new();
        let mut last = None;
        for i in 0..rng.random_range(1..12u64) {
            let len = if rng.random_range(0..10) == 0 { LARGE } else { rng.random_range(0..3000) };
            let class = if rng.random_range(0..3) == 0 { Class::Durable } else { Class::Reapable };
            let b = bytes(seed * 1000 + i, len);
            let p = fx.append(b.clone(), class);
            acked.insert((p.generation().get(), seq_of(p)), b);
            last = Some(p);
        }
        let j = fx.j().clone();
        let p = last.unwrap();
        let barrier = fx.rt.spawn(async move { j.wait_durable(p).await });
        fx.env.failpoints.wait_until_held("sync.between_reap_and_main");
        fx.sim.power_loss(seed);
        let disk = fx.sim.disk_snapshot();
        let frames = scan_main(&*disk, Path::new(DIR)).unwrap();
        let bodies = reap_bodies(&*disk, Path::new(DIR)).unwrap();
        for f in frames.iter().filter(|f| f.kind == ScannedKind::ReapRef) {
            let (id, _, len, _) = reap_ref(f);
            let want = &acked[&(f.generation, f.seq)];
            assert_eq!(len as usize, want.len());
            let found =
                bodies.iter().any(|(bid, g, s, b)| *bid == id && *g == f.generation && *s == f.seq && b == want);
            assert!(
                found,
                "seed {seed}: ReapRef g{}.{} on disk without its body in reap segment {id}",
                f.generation, f.seq
            );
            refs_checked += 1;
        }
        fx.env.failpoints.release("sync.between_reap_and_main");
        let _ = fx.block(barrier);
        let Fx { env, journal, .. } = fx;
        drop(journal);
        bounded(move || env.threads.wait_all_exited());
    }
    assert!(refs_checked > 0, "no ReapRef ever reached the disk");
}

fn seq_of(p: Position) -> u64 {
    u64::from_be_bytes(p.encode()[9..17].try_into().unwrap())
}

#[test]
fn expired_hidden_within_ttl() {
    let fx = open(3);
    let r = fx.reap(bytes(1, 64));
    let d = fx.append(bytes(2, 64), Class::Durable);
    let frames = fx.cache_frames();
    let rf = frames.iter().find(|f| f.kind == ScannedKind::ReapRef).unwrap();
    assert_eq!(reap_ref(rf).3, fx.t0 + nanos(TTL), "expiry is append time plus the TTL");
    fx.step(TTL - Duration::from_nanos(1));
    assert_eq!(fx.positions(), vec![r, d]);
    fx.step(Duration::from_nanos(1));
    assert_eq!(fx.positions(), vec![d]);
    assert!(fx.j().read(Start::At(r), ALL).unwrap().records.iter().all(|x| x.position != r));
    fx.close();
}

#[test]
fn segment_unlinked_after_bound() {
    let fx = open(4);
    fx.reap_durable(bytes(1, 64));
    assert_eq!(fx.expires_at(1), fx.t0 + nanos(TTL + ROLL), "expires-at = activation + roll + ttl");
    // Still there one second before its expires-at.
    fx.seconds((TTL + ROLL).as_secs() - 1);
    assert!(fx.reap_files().contains(&1));
    // Unlinked within ttl + roll + interval, in the cache and on disk.
    fx.seconds(1 + INTERVAL.as_secs());
    assert!(fx.elapsed() <= TTL + ROLL + INTERVAL);
    assert!(!fx.reap_files().contains(&1));
    assert!(fx.sim.read_disk(&reap_path(1)).is_none(), "the unlink is not durable");
    assert!(max_reaped(&fx.disk_frames()) >= Some(1));
    fx.close();
}

/// The `Reaped` frame is on disk before any reap file is unlinked (spec 9, step 2 then 3).
#[test]
fn reaped_marker_synced_before_unlink() {
    let fx = open_armed(5, |env| env.failpoints.set("reaper.after_marker", FailAction::Hold, 0));
    fx.reap_durable(bytes(1, 64));
    // The active segment and the spare.
    let before = vec![1, 2];
    wait_for("reap spare 2", || fx.reap_files() == before);
    fx.seconds((TTL + ROLL).as_secs() - 1);
    // The pass that reaps holds at the failure point and does not park, so this step runs on its own thread.
    fx.wait_sleepers(IDLE_SLEEPERS);
    let clock = fx.clock.clone();
    let stepper = thread::spawn(move || clock.advance(SECOND));
    fx.env.failpoints.wait_until_held("reaper.after_marker");
    let files = fx.reap_files();
    assert!(before.iter().all(|id| files.contains(id)), "a reap file was unlinked before the marker was synced");
    let through = max_reaped(&fx.disk_frames()).expect("the Reaped frame is not on disk");
    assert!(through >= 1);
    fx.sim.power_loss(5);
    assert!(max_reaped(&fx.disk_frames()) >= Some(1));
    for id in before {
        assert!(fx.sim.read_disk(&reap_path(id)).is_some(), "reap segment {id} is gone from disk");
    }
    fx.env.failpoints.release("reaper.after_marker");
    stepper.join().unwrap();
    let Fx { env, journal, .. } = fx;
    drop(journal);
    bounded(move || env.threads.wait_all_exited());

    // The sync of the `Reaped` frame fails: the reaper never unlinks.
    let fx = open(25);
    fx.reap_durable(bytes(1, 64));
    wait_for("reap spare 2", || fx.reap_files() == vec![1, 2]);
    wait_for("everything synced", || all_synced(fx.j()));
    fx.seconds((TTL + ROLL).as_secs() - 1);
    // Each pass asked for a `Checkpoint` (a clock reading, spec 9); once it is synced and every thread is parked,
    // nothing is dirty, so the next main sync is the one for the `Reaped` frame (the pass asks for its `Checkpoint`
    // after the reap).
    wait_for("the last pass's Checkpoint to be synced", || all_synced(fx.j()) && fx.clock.sleepers() == IDLE_SLEEPERS);
    fx.sim.fail_next(SimOp::SyncData, "main/", std::io::ErrorKind::Other);
    fx.wait_sleepers(IDLE_SLEEPERS);
    let clock = fx.clock.clone();
    let stepper = thread::spawn(move || clock.advance(SECOND));
    wait_for("the threads to exit", || fx.env.threads.live() == 0);
    stepper.join().unwrap();
    let r = fx.block(fx.j().append(bytes(2, 64), Class::Durable));
    assert!(matches!(r, Err(Error::Failed(_))), "{r:?}");
    assert_eq!(fx.reap_files(), vec![1, 2], "a reap file was unlinked though the Reaped frame's sync failed");
    assert_eq!(max_reaped(&fx.disk_frames()), None);
    let Fx { env, journal, .. } = fx;
    drop(journal);
    bounded(move || env.threads.wait_all_exited());
}

/// A standard spare id still in preparation is never covered by a `Reaped` frame, even when an expired segment above
/// it asks the reaper to cover it (spec 9: the writer clamps `through`). Here spare 2 keeps its id across an ENOSPC
/// retry while dedicated segment 3 is made, activated and expires.
#[test]
fn pending_spare_id_not_reaped() {
    let fx = open(6);
    // Spare 2's first create fails; its second fill (the first is dedicated segment 3's) holds.
    fx.sim.fail_next(SimOp::Create, "reap/", std::io::ErrorKind::StorageFull);
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 1);
    fx.reap(bytes(1, 64));
    // The reap preparer parks in its ENOSPC backoff, holding id 2.
    fx.wait_sleepers(IDLE_SLEEPERS);
    assert_eq!(fx.reap_files(), vec![1]);
    let large = fx.append(bytes(2, LARGE), Class::Reapable);
    let frames = fx.cache_frames();
    let dedicated = reap_ref(frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(large)).unwrap());
    assert_eq!(dedicated.0, 3);
    fx.env.failpoints.wait_until_held("preparer.after_fill");
    // The reap preparer is held, so one fewer clock thread parks.
    for _ in 0..(TTL + ROLL + INTERVAL).as_secs() {
        fx.step_with(IDLE_SLEEPERS - 1, SECOND);
    }
    assert!(!fx.reap_files().contains(&1), "the expired segment was not reaped");
    assert_eq!(max_reaped(&fx.cache_frames()), Some(1), "Reaped covers reap id 2, still in preparation");
    fx.env.failpoints.release("preparer.after_fill");
    // Spare 2 was made before segment 3 was activated: it is dropped, and the next body goes to a newer spare.
    let r = fx.reap(bytes(3, 64));
    let frames = fx.cache_frames();
    let active = reap_ref(frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(r)).unwrap()).0;
    assert!(active > 3, "body in reap segment {active}");
    assert_eq!(fx.positions(), vec![r]);
    fx.close();
}

/// A dedicated segment's id is allocated when its large append starts, so a standard segment activated while that
/// append is pending has a higher id (spec 9). Here the large append's future is polled once and then left alone:
/// dedicated segment 2 is made but not activated. Segment 1 fills and the writer rolls to spare 3. Once 1 and 3
/// expire, `Reaped` covers only 1: the writer clamps below pending id 2, so segment 3 waits, and its bound grows by
/// the time the large append stays pending. The large append then completes and reads back, and segments 2 and 3
/// go once 2 expires.
#[test]
fn pending_dedicated_segment_not_reaped() {
    let fx = open(18);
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
    // Fill segment 1 so the next bodies roll to a new spare, above the dedicated id.
    let small: Vec<Position> = (0..6).map(|i| fx.reap(bytes(i, 60 * KIB))).collect();
    let frames = fx.cache_frames();
    let id_of =
        |p: Position| reap_ref(frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(p)).unwrap()).0;
    assert_eq!((id_of(small[0]), id_of(small[5])), (1, 3));
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert_eq!(fx.positions(), Vec::<Position>::new());
    assert_eq!(max_reaped(&fx.cache_frames()), Some(1), "Reaped covers pending dedicated id 2");
    assert_eq!(fx.reap_files(), vec![2, 3, 4], "segment 3 does not wait for pending id 2");
    let p = fx.block(&mut large).expect("the large append");
    let got = fx.read_all();
    assert_eq!(got.iter().map(|r| r.position).collect::<Vec<_>>(), vec![p]);
    assert!(got[0].bytes == bytes(9, LARGE));
    let frames = fx.cache_frames();
    assert_eq!(reap_ref(frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(p)).unwrap()).0, 2);
    fx.seconds(TTL.as_secs() - 1);
    assert!(fx.reap_files().contains(&3), "segment 3 went before segment 2 expired");
    fx.seconds(1 + INTERVAL.as_secs());
    assert!(max_reaped(&fx.cache_frames()) >= Some(3));
    assert!(!fx.reap_files().contains(&2) && !fx.reap_files().contains(&3), "{:?}", fx.reap_files());
    fx.close();
}

/// The reaper asks for a fresh clock reading on every pass only while an unreaped reap segment exists (spec 9).
/// Once everything is reaped, an idle journal writes and syncs nothing.
#[test]
fn idle_journal_stops_checkpointing_after_reaping() {
    let fx = open(19);
    fx.reap_durable(bytes(1, 64));
    let before = fx.cache_frames().len();
    fx.seconds(5);
    // `advance` waits only for the threads it woke. The reaper's kick can wake the sync thread again after it
    // parked, so the last step may return before that pass writes its `Checkpoint`. A kicked thread stops counting
    // as a sleeper at once, and it writes the frame before it parks again.
    fx.wait_sleepers(IDLE_SLEEPERS);
    assert!(fx.cache_frames().len() >= before + 5, "no clock reading per pass while segment 1 is unreaped");
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert!(!fx.reap_files().contains(&1));
    wait_for("everything synced", || all_synced(fx.j()));
    fx.wait_sleepers(IDLE_SLEEPERS);
    let frames = fx.cache_frames().len();
    let syncs = fx.sim.op_count(SimOp::SyncData);
    fx.seconds(30);
    assert_eq!(fx.cache_frames().len(), frames, "an idle journal with nothing to reap wrote frames");
    assert_eq!(fx.sim.op_count(SimOp::SyncData), syncs, "an idle journal with nothing to reap synced");
    fx.close();
}

/// Options for the idle clock checkpoint tests: a TTL long enough that nothing is reaped or rolled in the test,
/// `reap_interval` and `clock_checkpoint_interval` as given.
fn checkpoint_options(reap_interval: Duration, clock: Option<Duration>) -> Options {
    let mut o = options();
    o.reap_ttl = Some(Duration::from_secs(3600));
    o.reap_interval = reap_interval;
    o.clock_checkpoint_interval = clock;
    o
}

fn checkpoints(frames: &[ScannedFrame]) -> usize {
    frames.iter().filter(|f| f.kind == ScannedKind::Checkpoint).count()
}

/// Opens with `options`, writes one reapable record with a barrier (its `Checkpoint` is the last reading), then
/// moves the clock 120 s in one-second steps. Returns the `Checkpoint` frames written during those 120 s.
fn idle_checkpoints(seed: u64, options: Options) -> usize {
    let fx = open_with(seed, options);
    fx.reap_durable(bytes(1, 64));
    wait_for("everything synced", || all_synced(fx.j()));
    fx.wait_sleepers(IDLE_SLEEPERS);
    let before = checkpoints(&fx.cache_frames());
    fx.seconds(120);
    // A kicked thread stops counting as a sleeper at once, and the last frame is written before it parks again.
    fx.wait_sleepers(IDLE_SLEEPERS);
    let n = checkpoints(&fx.cache_frames()) - before;
    assert!(fx.reap_files().contains(&1), "segment 1 was reaped during the test");
    fx.close();
    n
}

/// R13: while a reap segment is unreaped, an idle journal writes one `Checkpoint` per `clock_checkpoint_interval`,
/// whatever `reap_interval` is.
#[test]
fn idle_clock_checkpoint_follows_its_interval() {
    let thirty = Duration::from_secs(30);
    assert_eq!(idle_checkpoints(41, checkpoint_options(thirty, Some(Duration::from_secs(10)))), 12);
    assert_eq!(idle_checkpoints(42, checkpoint_options(thirty, Some(Duration::from_secs(60)))), 2);
}

/// What an idle journal writes in one hour of test clock with one unreaped reap segment: `Checkpoint` frames,
/// storage writes and data syncs. The reapable record's `ReapRef` and its barrier come first and are not counted.
fn idle_hour(seed: u64, clock_checkpoint: Duration) -> (usize, u64, u64) {
    const HOUR: u64 = 3600;
    const STEP: Duration = Duration::from_secs(10);
    let mut o = checkpoint_options(Duration::from_secs(30), Some(clock_checkpoint));
    // Far past the hour, so segment 1 stays unreaped.
    o.reap_ttl = Some(Duration::from_secs(4 * HOUR));
    let fx = open_with(seed, o);
    fx.reap_durable(bytes(1, 64));
    wait_for("everything synced", || all_synced(fx.j()));
    fx.wait_sleepers(IDLE_SLEEPERS);
    let (frames, writes, syncs) =
        (checkpoints(&fx.cache_frames()), fx.sim.op_count(SimOp::Write), fx.sim.op_count(SimOp::SyncData));
    for _ in 0..HOUR / STEP.as_secs() {
        fx.step(STEP);
    }
    // A kicked thread stops counting as a sleeper at once, and the last frame is written and synced before it parks.
    fx.wait_sleepers(IDLE_SLEEPERS);
    wait_for("everything synced", || all_synced(fx.j()));
    let out = (
        checkpoints(&fx.cache_frames()) - frames,
        fx.sim.op_count(SimOp::Write) - writes,
        fx.sim.op_count(SimOp::SyncData) - syncs,
    );
    assert!(fx.reap_files().contains(&1), "segment 1 was reaped during the hour");
    fx.close();
    out
}

/// Spec 21 item 6 (plan gate 4, unit A): the writes and syncs of one idle hour with one unreaped reap segment, at
/// `clock_checkpoint_interval` 30 s and 5 min. One `Checkpoint` per interval, each its own write and its own sync.
#[test]
fn idle_writes_per_hour() {
    for (seed, secs, want) in [(47, 30, 120), (48, 300, 12)] {
        let (frames, writes, syncs) = idle_hour(seed, Duration::from_secs(secs));
        println!("idle hour, C = {secs} s: {frames} Checkpoint frames, {writes} writes, {syncs} data syncs");
        assert_eq!((frames, writes, syncs), (want, want as u64, want as u64), "C = {secs} s");
    }
}

/// R13: a `Checkpoint` written for another reason (here a barrier) counts. Written 5 s before the idle reading is
/// due, it moves the next idle `Checkpoint` to `clock_checkpoint_interval` after it.
#[test]
fn recent_checkpoint_suppresses_the_idle_one() {
    let c = Duration::from_secs(10);
    let fx = open_with(43, checkpoint_options(Duration::from_secs(30), Some(c)));
    fx.reap_durable(bytes(1, 64));
    wait_for("everything synced", || all_synced(fx.j()));
    let count = || {
        fx.wait_sleepers(IDLE_SLEEPERS);
        checkpoints(&fx.cache_frames())
    };
    let start = count();
    fx.seconds(5);
    assert_eq!(count(), start, "an idle Checkpoint before its interval");
    fx.block(fx.j().append_durable(bytes(2, 64), Class::Durable)).expect("append_durable");
    assert_eq!(count(), start + 1, "the barrier's Checkpoint");
    // The idle reading was due 10 s after open; the barrier's reading moved it to 15 s.
    fx.seconds(9);
    assert_eq!(count(), start + 1, "an idle Checkpoint though one was written 9 s ago");
    fx.seconds(1);
    assert_eq!(count(), start + 2, "no idle Checkpoint 10 s after the last one");
    fx.close();
}

/// R13: `clock_checkpoint_interval` is at least 1 s; unset, it is `reap_interval`.
#[test]
fn clock_checkpoint_interval_is_validated() {
    let (env, _, _) = TestEnv::sim(44);
    let mut o = options();
    o.clock_checkpoint_interval = Some(Duration::from_millis(500));
    let r = Journal::open_with(DIR, o, &env);
    assert!(matches!(r, Err(Error::InvalidOptions(_))), "{:?}", r.err());
    assert!(!env.storage.exists(Path::new(DIR)).unwrap(), "a refused open created the directory");
    // Unset, the idle reading follows `reap_interval`: 10 s gives 12 in 120 s, as an explicit 10 s does.
    let ten = Duration::from_secs(10);
    assert_eq!(idle_checkpoints(45, checkpoint_options(ten, None)), 12);
    assert_eq!(idle_checkpoints(46, checkpoint_options(ten, Some(ten))), 12);
}

/// A reader that opened a reap segment before the reaper unlinked it never leaves that handle in the cache (spec
/// 10): the read holds between its open and the cache insert while the segment expires and is reaped.
#[test]
fn reader_never_caches_a_reaped_segment() {
    let fx = open(20);
    let r = fx.reap_durable(bytes(1, 64));
    fx.seconds(TTL.as_secs() - 1);
    // Hit 1 is main segment 1, which holds the `ReapRef`; hit 2 is the reap segment.
    fx.env.failpoints.set("read.before_cache_insert", FailAction::Hold, 1);
    let j = fx.j().clone();
    let reader = thread::spawn(move || j.read(Start::Beginning, ALL));
    fx.env.failpoints.wait_until_held("read.before_cache_insert");
    fx.seconds((ROLL + INTERVAL).as_secs() + 1);
    assert!(!fx.reap_files().contains(&1), "segment 1 was not reaped");
    fx.env.failpoints.release("read.before_cache_insert");
    let batch = bounded(move || reader.join().unwrap()).expect("read");
    // Its batch started before the expiry: the body was read through the handle opened before the unlink.
    assert_eq!(batch.records.iter().map(|x| x.position).collect::<Vec<_>>(), vec![r]);
    assert_eq!(cached_reap_handles(fx.j()), Vec::<u64>::new(), "a handle on unlinked segment 1 stays cached");
    fx.close();
}

/// An idle journal's `Reaped` frame is synced (the reaper waits for its offset, not for a new durable position),
/// so the reaper gets to unlink.
#[test]
fn idle_reaped_frame_is_synced() {
    let fx = open(7);
    fx.reap_durable(bytes(1, 64));
    wait_for("everything synced", || all_synced(fx.j()));
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert!(!fx.reap_files().contains(&1));
    assert!(fx.sim.read_disk(&reap_path(1)).is_none());
    assert!(max_reaped(&fx.disk_frames()) >= Some(1), "the Reaped frame is not on disk");
    fx.close();
}

/// A body goes into the active reap segment only if its expiry is at or before the segment's `expires-at`.
#[test]
fn expires_at_enforced_on_append() {
    let fx = open(8);
    let r1 = fx.reap(bytes(1, 64));
    fx.step(Duration::from_secs(15));
    // Expiry t0 + 75 s is past segment 1's expires-at (t0 + 70 s), though the body would fit.
    let r2 = fx.reap(bytes(2, 64));
    let r3 = fx.reap(bytes(3, 64));
    let bodies: Vec<(u64, u64)> = reap_bodies(&*fx.sim, Path::new(DIR)).unwrap().iter().map(|b| (b.0, b.2)).collect();
    assert_eq!(bodies, vec![(1, seq_of(r1)), (2, seq_of(r2)), (2, seq_of(r3))]);
    assert_eq!(fx.expires_at(1), fx.t0 + nanos(TTL + ROLL));
    assert_eq!(fx.expires_at(2), fx.t0 + nanos(Duration::from_secs(15) + TTL + ROLL));
    for f in fx.cache_frames().iter().filter(|f| f.kind == ScannedKind::ReapRef) {
        let (id, _, _, expiry) = reap_ref(f);
        assert!(expiry <= fx.expires_at(id));
    }
    fx.close();
}

#[test]
fn large_body_gets_dedicated_segment() {
    let fx = open(9);
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    // Polled once: the append is admitted and queued for the writer, and it waits for its reply.
    let mut large = Box::pin(fx.j().append(bytes(1, LARGE), Class::Reapable));
    assert!(poll_once(large.as_mut()).is_pending(), "the large append returned before its segment was filled");
    fx.env.failpoints.wait_until_held("preparer.after_fill");
    // Other appends do not wait for the dedicated segment's fill.
    let small = fx.reap(bytes(2, 64));
    let durable = fx.append(bytes(3, 64), Class::Durable);
    assert!(poll_once(large.as_mut()).is_pending(), "the large append returned before its segment was filled");
    fx.env.failpoints.release("preparer.after_fill");
    let p = fx.block(large).expect("the large append");
    assert!(p > durable);
    let got = fx.read_all();
    let got: Vec<_> = got.iter().map(|r| (r.position, r.class, r.bytes.len())).collect();
    assert_eq!(got, vec![(small, Class::Reapable, 64), (durable, Class::Durable, 64), (p, Class::Reapable, LARGE)]);
    // Its own segment, sized to fit and rounded up to 64 KiB; expires-at is the body's expiry.
    let frames = fx.cache_frames();
    let rf = frames.iter().filter(|f| f.kind == ScannedKind::ReapRef).find(|f| f.seq == seq_of(p)).unwrap();
    let (id, offset, len, expiry) = reap_ref(rf);
    assert_eq!((id, offset, len as usize), (2, 64, LARGE));
    let file = fx.sim.read_cache(&reap_path(2)).unwrap();
    assert_eq!(file.len() as u64, (64 + 28 + LARGE as u64).next_multiple_of(8).next_multiple_of(64 << 10));
    assert_eq!(fx.expires_at(2), expiry);
    fx.close();
}

#[test]
fn large_append_on_full_disk_is_nospace() {
    let fx = open(10);
    fx.sim.fail_while(SimOp::Create, "reap/", std::io::ErrorKind::StorageFull);
    let r = fx.block(fx.j().append(bytes(1, LARGE), Class::Reapable));
    assert!(matches!(r, Err(Error::NoSpace)), "{r:?}");
    // The ready spare still takes small bodies, and no position was consumed.
    let small = fx.reap(bytes(2, 64));
    assert_eq!(seq_of(small), 1);
    fx.sim.clear_faults();
    let p = fx.block(fx.j().append(bytes(3, LARGE), Class::Reapable)).expect("large append after the disk frees");
    assert_eq!(seq_of(p), 2);
    assert_eq!(fx.read_all().last().unwrap().bytes, bytes(3, LARGE));
    fx.close();
}

#[test]
fn cancelled_large_append_does_not_block_reaping() {
    let fx = open(11);
    fx.reap(bytes(1, 64));
    wait_for("reap spare 2", || fx.reap_files() == vec![1, 2]);
    fx.wait_sleepers(IDLE_SLEEPERS);
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    let j = fx.j().clone();
    let large = fx.rt.spawn(async move { j.append(bytes(2, LARGE), Class::Reapable).await });
    fx.env.failpoints.wait_until_held("preparer.after_fill");
    large.abort();
    assert!(fx.block(large).unwrap_err().is_cancelled());
    fx.env.failpoints.release("preparer.after_fill");
    // The cancelled append's dedicated segment 3 is deleted.
    wait_for("the dedicated segment to be deleted", || {
        !fx.sim.list(&Path::new(DIR).join("reap")).unwrap().iter().any(|n| n.starts_with(&format!("{:020}", 3)))
    });
    // Two roll-overs on expiry: to spare 2, then to segment 4, above the cancelled id.
    fx.step(Duration::from_secs(15));
    fx.reap(bytes(3, 64));
    wait_for("reap spare 4", || fx.reap_files() == vec![1, 2, 4]);
    fx.step(Duration::from_secs(15));
    let p4 = fx.reap(bytes(4, 64));
    let frames = fx.cache_frames();
    let active = reap_ref(frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(p4)).unwrap()).0;
    assert_eq!(active, 4);
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert!(max_reaped(&fx.cache_frames()) >= Some(4), "the cancelled id blocks reaping");
    assert!(!fx.reap_files().contains(&active));
    fx.close();
}

/// A spare that was never activated holds no body: it does not stop a later expired segment from being reaped.
#[test]
fn idle_spare_does_not_block_reaping() {
    let fx = open(12);
    assert_eq!(fx.reap_files(), vec![1]);
    // Segment 2, dedicated; spare 1 stays idle.
    let p = fx.append(bytes(1, LARGE), Class::Reapable);
    assert_eq!(fx.reap_files(), vec![1, 2]);
    fx.seconds(TTL.as_secs() + INTERVAL.as_secs());
    assert_eq!(fx.positions(), Vec::<Position>::new());
    assert!(!fx.reap_files().contains(&2), "the expired dedicated segment was not reaped");
    assert!(!fx.reap_files().contains(&1), "the idle spare was not reaped");
    assert_eq!(max_reaped(&fx.cache_frames()), Some(2));
    // A new spare takes the next reapable body.
    let r = fx.reap(bytes(2, 64));
    assert!(r > p);
    assert_eq!(fx.positions(), vec![r]);
    fx.close();
}

#[test]
fn clock_back_never_resurrects() {
    let fx = open(13);
    let r = fx.reap(bytes(1, 64));
    let d = fx.append(bytes(2, 64), Class::Durable);
    fx.step(TTL);
    assert_eq!(fx.positions(), vec![d]);
    fx.clock.set_wall(fx.t0);
    assert_eq!(fx.positions(), vec![d], "a clock step back made an expired record readable");
    fx.clock.set_wall(fx.t0 - nanos(Duration::from_secs(86_400)));
    assert_eq!(fx.positions(), vec![d]);
    assert!(fx.read_all().iter().all(|x| x.position != r));
    fx.close();
}

/// While an unreaped reap segment exists, each reaper pass persists a fresh clock reading (spec 9), so a kill after
/// a long idle period with the clock behind cannot restart journal time from an old reading.
#[test]
fn clock_back_then_idle_then_kill_never_resurrects() {
    let mut fx = open(14);
    let r = fx.reap_durable(bytes(1, 64));
    let d = fx.append(bytes(2, 64), Class::Durable);
    fx.clock.set_wall(fx.t0 - nanos(Duration::from_secs(86_400)));
    // Past the record's expiry, before its segment's expires-at.
    fx.seconds(TTL.as_secs() + 5);
    assert_eq!(fx.positions(), vec![d]);
    assert!(fx.reap_files().contains(&1));
    fx.kill();
    fx.reopen();
    assert_eq!(fx.positions(), vec![d], "an expired record came back after a kill");
    assert!(fx.read_all().iter().all(|x| x.position != r));
    fx.close();
}

/// A clock that jumps far forward and is then corrected neither freezes expiry nor stops reaping.
#[test]
fn clock_forward_jump_corrected_keeps_expiring() {
    let fx = open(15);
    let a = fx.reap(bytes(1, 64));
    fx.clock.set_wall(fx.t0 + nanos(Duration::from_secs(365 * 86_400)));
    fx.step(SECOND);
    // Appended before the jump: expires early, which cannot be undone.
    assert!(fx.positions().iter().all(|p| *p != a));
    // Corrected.
    fx.clock.set_wall(fx.t0 + nanos(Duration::from_secs(2)));
    let b = fx.reap(bytes(2, 64));
    let frames = fx.cache_frames();
    let active = reap_ref(frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(b)).unwrap()).0;
    fx.seconds(TTL.as_secs() - 1);
    assert_eq!(fx.positions(), vec![b]);
    fx.seconds(1);
    assert_eq!(fx.positions(), Vec::<Position>::new(), "expiry froze after the correction");
    fx.seconds((ROLL + INTERVAL).as_secs());
    assert!(!fx.reap_files().contains(&active), "reaping stopped after the correction");
    fx.close();
}

#[test]
fn failed_journal_stops_reaping_and_reopen_reaps() {
    let mut fx = open(16);
    let r = fx.reap_durable(bytes(1, 64));
    // The barrier's `Checkpoint` frame gets a sync pass of its own; let it finish so the failure below is spent on
    // the next record's sync, not on that pass.
    wait_for("everything synced", || all_synced(fx.j()));
    fx.wait_sleepers(IDLE_SLEEPERS);
    fx.sim.fail_next(SimOp::SyncData, "main/00000000000000000001.seg", std::io::ErrorKind::Other);
    let d = fx.append(bytes(2, 64), Class::Durable);
    let failed = fx.block(fx.j().wait_durable(d));
    assert!(matches!(failed, Err(Error::Failed(_))), "{failed:?}");
    // Every thread stops on failure; nothing reaps.
    wait_for("the threads to exit", || fx.env.threads.live() == 0);
    fx.clock.advance(TTL + ROLL + INTERVAL + SECOND);
    assert!(fx.reap_files().contains(&1));
    // Reads still apply logical expiry.
    assert!(fx.positions().iter().all(|p| *p != r));
    let journal = fx.journal.take().unwrap();
    assert!(matches!(fx.block(journal.close()), Err(Error::Failed(_))));
    fx.wait_threads();
    fx.reopen();
    // The reaper runs a pass at open.
    wait_for("the reap at open", || !fx.reap_files().contains(&1));
    assert!(max_reaped(&fx.cache_frames()) >= Some(1));
    assert!(fx.positions().iter().all(|p| *p != r));
    fx.close();
}

/// Requirement 31: before the bound the secret is in exactly one file on disk; after it, in none.
#[test]
fn secret_bytes_gone_from_all_files_after_reap() {
    let fx = open(17);
    let marker = b"SECRET-MARKER-5f3a9c0e71d24b86".to_vec();
    let mut record = bytes(1, 500);
    record.extend_from_slice(&marker);
    record.extend_from_slice(&bytes(2, 500));
    fx.reap_durable(record);
    fx.block(fx.j().append_durable(bytes(3, 64), Class::Durable)).expect("append_durable");
    wait_for("everything synced", || all_synced(fx.j()));
    let holding = |storage: &dyn Storage| -> Vec<PathBuf> {
        all_files(storage).into_iter().filter(|(_, b)| contains(b, &marker)).map(|(p, _)| p).collect()
    };
    assert_eq!(holding(&*fx.sim.disk_snapshot()), vec![reap_path(1)]);
    assert_eq!(holding(&*fx.sim), vec![reap_path(1)]);
    fx.seconds((TTL + ROLL + INTERVAL).as_secs());
    assert_eq!(holding(&*fx.sim.disk_snapshot()), Vec::<PathBuf>::new(), "the secret is still on disk");
    assert_eq!(holding(&*fx.sim), Vec::<PathBuf>::new());
    fx.close();
}

/// Internal frames served while the writer waits for a reap spare use main segment room the writer had already
/// counted for the record (spec 6.2 step 1, 6.3). Here main segment 1 has room for exactly one `ReapRef` frame before
/// its reserved tail, and the next reapable body needs reap spare 2, whose fill holds. A `Checkpoint` frame lands in
/// segment 1 during the wait, through the reserve's `Checkpoint` part; later ones get `NoRoom` (format revision 2,
/// spec 5.2). The `ReapRef` must then go to a new main segment, and no segment file may grow past `segment_size`
/// (that would be a size-changing write on the append path).
#[test]
fn internal_frames_during_reap_wait_do_not_overfill_main() {
    const FRAME_HEAD: u64 = 28;
    const RESERVED_TAIL: u64 = 192;
    const REAP_REF_LEN: u64 = 28;
    let frame_len = |payload: u64| (FRAME_HEAD + payload).next_multiple_of(8);
    let size = options().segment_size;
    let fx = open(31);
    // Reap spare 1 is ready; the reap preparer's next fill (spare 2) holds.
    fx.env.failpoints.set("preparer.after_fill", FailAction::Hold, 0);
    // Four 60 KiB bodies fill most of reap segment 1; a fifth does not fit.
    let bodies: Vec<Position> = (0..4).map(|i| fx.reap(bytes(i, 60 * KIB))).collect();
    fx.env.failpoints.wait_until_held("preparer.after_fill");
    let frames = fx.cache_frames();
    for p in &bodies {
        let r = frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(*p)).unwrap();
        assert_eq!(reap_ref(r).0, 1);
    }
    // Fill main segment 1 so exactly one `ReapRef` frame fits before the reserved tail.
    let main_end = |frames: &[ScannedFrame]| {
        let last = frames.last().unwrap();
        assert_eq!(last.segment, 1, "main segment 1 rolled over during setup");
        last.offset + frame_len(last.payload.len() as u64)
    };
    let target = size - RESERVED_TAIL - frame_len(REAP_REF_LEN);
    let mut i = 100;
    loop {
        let left = target - main_end(&fx.cache_frames());
        if left == 0 {
            break;
        }
        let frame = if left > 512 * KIB as u64 { 256 * KIB as u64 } else { left };
        assert!(frame >= frame_len(0));
        fx.append(bytes(i, (frame - FRAME_HEAD) as usize), Class::Durable);
        i += 1;
    }
    let checkpoints =
        |frames: &[ScannedFrame]| frames.iter().filter(|f| f.segment == 1 && f.kind == ScannedKind::Checkpoint).count();
    let before = checkpoints(&fx.cache_frames());
    // The main room check passes; the body needs reap spare 2, so the writer waits for it.
    let body = bytes(999, 60 * KIB);
    let expected = body.clone();
    // Polled once: the append is admitted and queued for the writer, and it waits for its reply.
    let mut task = Box::pin(fx.j().append(body, Class::Reapable));
    assert!(poll_once(task.as_mut()).is_pending(), "the reapable append returned before its reap spare");
    wait_for("the writer to wait for a reap spare", || fx.j().info().spare_waits == 1);
    // Clock steps make the sync and the reaper ask for `Checkpoint` frames, which the waiting writer writes into
    // main segment 1. The reap preparer is held, and the writer, waiting for its spare, parks on the clock instead.
    for _ in 0..10 {
        if checkpoints(&fx.cache_frames()) > before {
            break;
        }
        fx.step_with(IDLE_SLEEPERS, SECOND);
    }
    let during = fx.cache_frames().into_iter().rfind(|f| f.segment == 1 && f.kind == ScannedKind::Checkpoint);
    assert_eq!(during.map(|f| f.offset), Some(target), "no Checkpoint frame in the room counted for the ReapRef");
    // The reserve's `Checkpoint` part is used: later requests get `NoRoom`, and nothing more is written.
    for _ in 0..3 {
        fx.step_with(IDLE_SLEEPERS, SECOND);
    }
    assert_eq!(checkpoints(&fx.cache_frames()), before + 1, "a second Checkpoint frame during the wait");
    assert!(poll_once(task.as_mut()).is_pending(), "the reapable append returned before its reap spare");
    fx.env.failpoints.release("preparer.after_fill");
    let p = fx.block(task).expect("the reapable append");
    // The preparers finish their new spares and park, so no temporary file is renamed while the files are listed.
    fx.wait_sleepers(IDLE_SLEEPERS);
    let main = Path::new(DIR).join("main");
    for name in fx.sim.list(&main).unwrap() {
        let len = fx.sim.open(&main.join(&name), durable_log::OpenMode::Read).unwrap().len().unwrap();
        assert!(len <= size, "main segment {name} grew to {len} bytes, past segment_size {size}");
    }
    let frames = fx.cache_frames();
    let r = frames.iter().find(|f| f.kind == ScannedKind::ReapRef && f.seq == seq_of(p)).unwrap();
    assert_eq!((r.segment, r.offset), (2, 64 + 96), "the ReapRef follows the opening Checkpoint of segment 2");
    let got = fx.read_all();
    assert_eq!(got.last().map(|r| r.position), Some(p));
    assert!(got.last().unwrap().bytes == expected);
    fx.close();
}
