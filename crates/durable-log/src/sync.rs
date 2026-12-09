//! The sync thread (spec 6.4): fixed-rate ticks, capture under the book lock, `sync_data` reap then main files,
//! a `Checkpoint` through the writer, then publish `durable`.

use std::sync::atomic::Ordering;
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::clock::Wake;
use crate::env::Env;
use crate::error::FailCause;
use crate::failpoint::hit;
use crate::format::header::SegmentKind;
use crate::position::Position;
use crate::state::{CheckpointReq, InternalReply, InternalReq, Shared, SyncOpts, WriterHandle, WriterMsg};
use crate::storage::StorageFile;

/// The sync thread's body. The caller's spawn wrapper holds the `ThreadGuard` (which calls `thread_done`), runs this
/// under `catch_unwind` and signals exit. Idle waits are `Clock::sleep_until(next, &shared.sync_kick)` only; a
/// woken tick never blocks on anything that waits for time (the idle-wait rule).
///
/// A pass certifies (capture, sync, `Checkpoint`, publish) only for a certify reason: a timer tick (any wake at or
/// past the deadline, even one a pending kick returned), a barrier or the size trigger (`Shared::certify_wanted`),
/// the reaper's `checkpoint_wanted`, or the final pass. A pass woken only by the writer's kick after an internal
/// frame syncs that frame and stops, so passes do not chain (spec 5.4).
///
/// It exits after its final pass once the writer set `drained`, or at once when the journal failed. On every exit,
/// panics included, it sets `sync_done` and sends `Wake`.
pub(crate) fn run_sync(shared: Arc<Shared>, env: Env, opts: SyncOpts, writer: WriterHandle) {
    let _exit = ExitSignal { shared: &shared, writer: &writer };
    let clock = env.clock.clone();
    let mut next = clock.now() + opts.interval;
    // `None` until the first wake; then whether that wake carried a certify reason.
    let mut certify = None;
    loop {
        if shared.failed().is_some() {
            return;
        }
        if shared.drained.load(Ordering::SeqCst) {
            // Sync, the close-marked `Checkpoint` (written even with nothing new, so the next open knows the close
            // was clean, spec 9), then sync again so it is on disk.
            if pass(&shared, &env, &writer, true, true) {
                pass(&shared, &env, &writer, false, false);
            }
            return;
        }
        if let Some(certify) = certify
            && !pass(&shared, &env, &writer, certify, false)
        {
            return;
        }
        let wake = clock.sleep_until(next, &shared.sync_kick);
        // Consumed after the wake and before the capture. A reason set later also kicked, so the next wake sees it.
        let wanted = shared.certify_wanted.swap(false, Ordering::SeqCst);
        // A passed deadline is a tick whatever the wake: a kick pending when a long pass ends must not hide it.
        let now = clock.now();
        certify = Some(wake == Wake::Deadline || now >= next || wanted);
        // Fixed rate: a kick does not move the schedule, and ticks missed during a slow sync are skipped.
        while next <= now {
            next += opts.interval;
        }
    }
}

/// Sets `sync_done` and wakes the writer as the thread leaves, also on unwind.
struct ExitSignal<'a> {
    shared: &'a Shared,
    writer: &'a WriterHandle,
}

impl Drop for ExitSignal<'_> {
    fn drop(&mut self) {
        // A panic fails the journal before anyone is woken, as `Writer::drop` does: a waiter woken below must see
        // `Failed`, not a journal that looks open with its sync thread gone (`Closed`). The spawn wrapper's own
        // `fail` comes later and changes nothing (the first failure wins).
        if std::thread::panicking() {
            self.shared.fail(FailCause { what: "durable-log-sync thread panicked".into(), path: None, source: None });
        }
        self.shared.sync_done.store(true, Ordering::SeqCst);
        // The reaper may wait in `Synced::wait_covers` for a frame this thread will never sync.
        self.shared.synced.wake();
        self.writer.send(WriterMsg::Wake);
    }
}

/// One dirty file as captured: its written offset at capture time.
struct Captured {
    kind: SegmentKind,
    id: u64,
    file: Arc<dyn StorageFile>,
    written: u64,
}

/// One sync pass. Without `certify` (and without `checkpoint_wanted`) it only syncs what is dirty. With `close` (the
/// final pass) it always asks for a `Checkpoint`, marked as the close. False when the journal failed and the thread
/// must exit.
fn pass(shared: &Shared, env: &Env, writer: &WriterHandle, certify: bool, close: bool) -> bool {
    // Consumed before the capture, so the capture knows whether it leads to a certify. A request set later also
    // kicked, so the next wake sees it.
    let wanted = shared.checkpoint_wanted.swap(false, Ordering::SeqCst);
    // Only this thread publishes `durable`, so it cannot move between here and the publish below.
    let durable = shared.durable.borrow().durable;
    let (position, at, files, started, note) = {
        let mut book = lock(&shared.book);
        let files: Vec<Captured> = book
            .files
            .iter()
            .filter(|f| f.written > f.synced)
            .map(|f| Captured { kind: f.kind, id: f.id, file: f.file.clone(), written: f.written })
            .collect();
        let position = book.visible_pos;
        // Spec 6.4 (R16): only a capture that leads to a certify takes the exposure note. A kick-only pass, or one
        // with nothing new to certify, leaves it for the next certifying capture.
        let note = if (certify || wanted) && position > durable { book.oldest_uncertified.take() } else { None };
        (position, book.visible_at, files, env.clock.now(), note)
    };

    if !files.is_empty() {
        if let Err(e) = hit(&env.failpoints, "sync.after_capture") {
            return fail(shared, "sync failed after capture".into(), e);
        }
        // Reap segments first in every pass, a kick-only one included (spec 8.5b, 10): a `ReapRef` that reaches the
        // disk finds its body there.
        if !sync_kind(shared, &files, SegmentKind::Reap) {
            return false;
        }
        if let Err(e) = hit(&env.failpoints, "sync.between_reap_and_main") {
            return fail(shared, "sync failed between reap and main".into(), e);
        }
        if !sync_kind(shared, &files, SegmentKind::Main) {
            return false;
        }
        // Pass time: from the capture to the end of the last `sync_data` (spec 6.4, D8).
        let c = &shared.counters;
        let took = nanos(env.clock.now().saturating_sub(started));
        c.syncs.fetch_add(1, Ordering::Relaxed);
        c.sync_nanos_total.fetch_add(took, Ordering::Relaxed);
        c.sync_nanos_max.fetch_max(took, Ordering::Relaxed);
        record_synced(shared, &files);
        // The pass is done with the files. Let go of their handles before anything is published, so a barrier
        // that returns knows this pass holds no handle on a segment the book has dropped.
        drop(files);
    }

    if !certify && !wanted {
        // Woken only to sync an internal frame: no new `Checkpoint`, no publish (spec 5.4).
        return true;
    }
    if position <= durable && !wanted && !close {
        return true;
    }
    if !checkpoint(shared, writer, CheckpointReq { position, at, close }) {
        return false;
    }
    if let Err(e) = hit(&env.failpoints, "sync.before_publish") {
        return fail(shared, "sync failed before publish".into(), e);
    }
    publish(shared, position, || {
        // A certify: its exposure runs from the oldest record write its capture covered to this publish (R16).
        let c = &shared.counters;
        c.certifies.fetch_add(1, Ordering::Relaxed);
        if let Some(note) = note {
            let exposure = nanos(env.clock.now().saturating_sub(note));
            c.exposure_nanos_total.fetch_add(exposure, Ordering::Relaxed);
            c.exposure_nanos_max.fetch_max(exposure, Ordering::Relaxed);
        }
    });
    true
}

/// Nanoseconds in `d`, saturating.
fn nanos(d: std::time::Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// `sync_data` every captured file of `kind`. False on failure (the journal is then failed).
fn sync_kind(shared: &Shared, files: &[Captured], kind: SegmentKind) -> bool {
    for f in files.iter().filter(|f| f.kind == kind) {
        if let Err(e) = f.file.sync_data() {
            return fail(shared, format!("fdatasync of {:?} segment {} failed", f.kind, f.id), e);
        }
    }
    true
}

/// Records the captured offsets as synced in the book and in `Synced`.
fn record_synced(shared: &Shared, files: &[Captured]) {
    {
        let mut book = lock(&shared.book);
        for c in files {
            if let Some(f) = book.files.iter_mut().find(|f| f.kind == c.kind && f.id == c.id) {
                f.synced = f.synced.max(c.written);
            }
        }
        book.files.retain(|f| f.active || f.written > f.synced);
        book.unsynced_bytes = book.files.iter().map(|f| f.written.saturating_sub(f.synced)).sum();
    }
    let offsets: Vec<_> = files.iter().map(|c| (c.kind, c.id, c.written)).collect();
    shared.synced.publish(&offsets);
}

/// Asks the writer for a `Checkpoint` of the captured prefix and waits for its reply. The reply is already on its
/// way (the writer serves internal slots before anything else), so this wait is allowed under the idle-wait rule.
fn checkpoint(shared: &Shared, writer: &WriterHandle, req: CheckpointReq) -> bool {
    let (tx, rx) = sync_channel(1);
    if !writer.internal(InternalReq::Checkpoint(req, tx)) {
        // Only this thread sends `Checkpoint` requests, and it waits for each reply.
        return fail_msg(shared, "a Checkpoint request was already pending");
    }
    match rx.recv() {
        Ok(InternalReply::Written(_)) => true,
        Ok(InternalReply::NoRoom | InternalReply::Unchanged) => {
            shared.counters.skipped_checkpoints.fetch_add(1, Ordering::Relaxed);
            true
        }
        // After the close mark the writer writes nothing more (spec 12); nothing was skipped.
        Ok(InternalReply::Closed) => true,
        Err(_) => fail_msg(shared, "the writer dropped a Checkpoint request"),
    }
}

/// Publishes `durable`. Never after a failure, and never backward.
///
/// `Shared::fail` sets the lifecycle first and `durable.failed` after, so both are checked. The lifecycle is read
/// inside the watch's write lock (`fail` never holds the lifecycle lock while it takes that one): a failure either
/// comes after this publish, or this publish sees it. `on_publish` runs inside that lock when `durable` moves, so
/// whoever sees the new `durable` also sees what it records. True if `durable` moved.
fn publish(shared: &Shared, position: Option<Position>, on_publish: impl FnOnce()) -> bool {
    shared.durable.send_if_modified(|d| {
        if d.failed.is_none() && shared.failed().is_none() && position > d.durable {
            d.durable = position;
            on_publish();
            true
        } else {
            false
        }
    })
}

fn fail(shared: &Shared, what: String, source: std::io::Error) -> bool {
    shared.fail(FailCause { what, path: None, source: Some(source) });
    false
}

fn fail_msg(shared: &Shared, what: &str) -> bool {
    shared.fail(FailCause { what: what.into(), path: None, source: None });
    false
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(all(test, feature = "fault-injection"))]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::atomic::AtomicU64;
    use std::sync::mpsc::{Receiver, Sender, SyncSender, channel};
    use std::thread::{self, JoinHandle};
    use std::time::{Duration, Instant};

    use crate::clock::{Clock, JournalClock, Kick, SystemClock, TestClock, Wake};
    use crate::env::TestEnv;
    use crate::error::Error;
    use crate::failpoint::{FailAction, FailPoints};
    use crate::position::Generation;
    use crate::state::{DirtyFile, FrameAt, Lifecycle, ReapBook, Visible, WriterInbox};
    use crate::storage::{OpenMode, SimOp, SimStorage};

    const HANG: Duration = Duration::from_secs(60);
    const INTERVAL: Duration = Duration::from_millis(100);
    const MAIN: &str = "/j/main/1.seg";
    const REAP: &str = "/j/reap/1.seg";

    fn pos(seq: u64) -> Option<Position> {
        Some(Position::new(Generation::new(1), seq))
    }

    /// What the test sees, in order: checkpoint requests, wakes after `sync_done`, and the sync thread's exit.
    #[derive(Debug)]
    enum Event {
        Checkpoint(CheckpointReq, Option<SyncSender<InternalReply>>),
        WakeAfterDone,
        Exited,
    }

    /// How the writer stub answers a `Checkpoint`.
    #[derive(Clone, Copy)]
    enum Answer {
        /// Reply at once; with `frame > 0`, first write that many bytes to the main file and kick the sync after the
        /// reply, as the writer does with a `Checkpoint` frame.
        Auto { reply: InternalReply, frame: u64 },
        /// Hand the reply sender to the test.
        Manual,
    }

    /// Counts deadline wakes, so a test sees how many ticks ran.
    struct CountingClock {
        inner: Arc<TestClock>,
        deadlines: AtomicU64,
    }

    impl Clock for CountingClock {
        fn wall_nanos(&self) -> i64 {
            self.inner.wall_nanos()
        }
        fn now(&self) -> Duration {
            self.inner.now()
        }
        fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake {
            let wake = self.inner.sleep_until(deadline, kick);
            if wake == Wake::Deadline {
                self.deadlines.fetch_add(1, Ordering::SeqCst);
            }
            wake
        }
        fn thread_done(&self) {
            self.inner.thread_done();
        }
    }

    struct Rig {
        sim: Arc<SimStorage>,
        clock: Arc<TestClock>,
        counting: Arc<CountingClock>,
        env: Env,
        shared: Arc<Shared>,
        writer: WriterHandle,
        events: Receiver<Event>,
        sync: Option<JoinHandle<()>>,
        stub: Option<JoinHandle<()>>,
    }

    fn new_shared() -> Arc<Shared> {
        let clock = Arc::new(JournalClock::new(Arc::new(SystemClock), 0));
        let shared = Shared::new(clock, ReapBook::default());
        shared.visible.send_replace(Visible { last: None, segment_id: 1, end_offset: 0 });
        shared
    }

    impl Rig {
        fn start(answer: Answer) -> Rig {
            Rig::start_with(answer, |_| {})
        }

        /// An empty main and reap file in the book (main listed first), a writer stub and a running sync thread.
        /// `arm` sets failure points before the sync thread starts.
        fn start_with(answer: Answer, arm: impl FnOnce(&FailPoints)) -> Rig {
            let (test_env, sim, clock) = TestEnv::sim(7);
            let counting = Arc::new(CountingClock { inner: clock.clone(), deadlines: AtomicU64::new(0) });
            let mut env = Env::from(&test_env);
            env.clock = counting.clone();
            arm(&env.failpoints);
            for dir in ["/j", "/j/main", "/j/reap"] {
                env.storage.create_dir(Path::new(dir)).unwrap();
            }
            let shared = new_shared();
            {
                let mut book = lock(&shared.book);
                for (kind, path) in [(SegmentKind::Main, MAIN), (SegmentKind::Reap, REAP)] {
                    let file = env.storage.open(Path::new(path), OpenMode::CreateNew).unwrap();
                    book.files.push(DirtyFile { kind, id: 1, file, written: 0, synced: 0, active: true });
                }
            }
            for dir in ["/", "/j", "/j/main", "/j/reap"] {
                env.storage.sync_dir(Path::new(dir)).unwrap();
            }
            let (writer, inbox) = WriterHandle::new();
            let (events_tx, events) = channel();
            let stub = spawn_stub(shared.clone(), inbox, answer, events_tx.clone());
            let sync = spawn_sync(shared.clone(), env.clone(), writer.clone(), events_tx);
            Rig { sim, clock, counting, env, shared, writer, events, sync: Some(sync), stub: Some(stub) }
        }

        /// With `seq`, a record write: it sets the exposure note if it is empty, as the writer does.
        fn append(&self, kind: SegmentKind, len: u64, seq: Option<u64>) {
            if seq.is_some() {
                lock(&self.shared.book).oldest_uncertified.get_or_insert(self.clock.now());
            }
            append_bytes(&self.shared, kind, len, seq);
        }

        fn counter(&self, c: impl Fn(&crate::state::Counters) -> &AtomicU64) -> u64 {
            c(&self.shared.counters).load(Ordering::SeqCst)
        }

        fn nanos(&self, c: impl Fn(&crate::state::Counters) -> &AtomicU64) -> Duration {
            Duration::from_nanos(self.counter(c))
        }

        /// Wakes the sync with a certify reason, as a barrier does.
        fn kick(&self) {
            self.shared.want_certify();
        }

        fn durable(&self) -> Option<Position> {
            self.shared.durable.borrow().durable
        }

        fn sync_count(&self) -> u64 {
            self.sim.op_count(SimOp::SyncData)
        }

        /// Waits until the sync thread is parked in `sleep_until`, then advances; `advance` settles.
        fn tick(&self, d: Duration) {
            wait_for("the sync thread to park", || self.clock.sleepers() == 1);
            self.clock.advance(d);
        }

        fn next_event(&self) -> Event {
            self.events.recv_timeout(HANG).expect("no event")
        }

        fn next_checkpoint(&self) -> (CheckpointReq, Option<SyncSender<InternalReply>>) {
            match self.next_event() {
                Event::Checkpoint(req, reply) => (req, reply),
                other => panic!("expected a checkpoint request, got {other:?}"),
            }
        }

        fn no_events(&self) {
            if let Ok(e) = self.events.try_recv() {
                panic!("unexpected event {e:?}");
            }
        }

        /// Ends the sync thread through the close handshake, then the stub. Returns the events seen on the way. A
        /// manual `Checkpoint` request (the final pass always asks for the close-marked one) is answered `Written`.
        fn finish(mut self) -> Vec<Event> {
            self.shared.drained.store(true, Ordering::SeqCst);
            self.kick();
            let mut seen = Vec::new();
            loop {
                match self.next_event() {
                    Event::Exited => break,
                    Event::Checkpoint(req, Some(reply)) => {
                        reply.send(InternalReply::Written(FrameAt::default())).unwrap();
                        seen.push(Event::Checkpoint(req, None));
                    }
                    e => seen.push(e),
                }
            }
            self.join();
            // The stub may see the exit `Wake` after the thread reported its exit.
            seen.extend(self.events.try_iter());
            seen
        }

        fn join(&mut self) {
            join_bounded(self.sync.take().expect("sync thread"));
            self.writer.send(WriterMsg::Stop);
            join_bounded(self.stub.take().expect("stub thread"));
            self.env.threads.wait_all_exited();
        }
    }

    /// Writes `len` bytes to the active file of `kind` and records them in the book, as the writer does. With `seq`,
    /// the visible position moves to it.
    fn append_bytes(shared: &Shared, kind: SegmentKind, len: u64, seq: Option<u64>) {
        let (file, at) = {
            let book = lock(&shared.book);
            let f = book.files.iter().find(|f| f.kind == kind && f.active).expect("file");
            (f.file.clone(), f.written)
        };
        file.write_all_at(&vec![0xab; len as usize], at).unwrap();
        let mut book = lock(&shared.book);
        let f = book.files.iter_mut().find(|f| f.kind == kind && f.active).expect("file");
        f.written += len;
        book.unsynced_bytes += len;
        if let Some(seq) = seq {
            book.visible_pos = pos(seq);
            book.visible_at = FrameAt { segment_id: 1, end_offset: at + len };
        }
    }

    fn spawn_sync(shared: Arc<Shared>, env: Env, writer: WriterHandle, events: Sender<Event>) -> JoinHandle<()> {
        thread::spawn(move || {
            {
                // As the spawn wrapper does: the guard calls `thread_done` as it drops.
                let _guard = env.threads.enter(env.clock.clone());
                run_sync(shared, env, SyncOpts { interval: INTERVAL }, writer);
            }
            let _ = events.send(Event::Exited);
        })
    }

    /// The writer side: answers `Checkpoint` requests from the internal slot.
    fn spawn_stub(shared: Arc<Shared>, inbox: WriterInbox, answer: Answer, events: Sender<Event>) -> JoinHandle<()> {
        thread::spawn(move || {
            while let Ok(msg) = inbox.rx.recv() {
                match msg {
                    WriterMsg::Stop => return,
                    WriterMsg::Append(_) => panic!("no appends in these tests"),
                    WriterMsg::Wake => {}
                }
                let taken = lock(&inbox.slots).checkpoint.take();
                let Some(InternalReq::Checkpoint(req, reply)) = taken else {
                    if shared.sync_done.load(Ordering::SeqCst) {
                        let _ = events.send(Event::WakeAfterDone);
                    }
                    continue;
                };
                match answer {
                    Answer::Auto { reply: r, frame } => {
                        if frame > 0 {
                            append_bytes(&shared, SegmentKind::Main, frame, None);
                        }
                        let _ = events.send(Event::Checkpoint(req, None));
                        reply.send(r).unwrap();
                        if frame > 0 {
                            shared.sync_kick.kick();
                        }
                    }
                    Answer::Manual => {
                        let _ = events.send(Event::Checkpoint(req, Some(reply)));
                    }
                }
            }
        })
    }

    /// The deadline only turns a hang into a failure.
    fn join_bounded(h: JoinHandle<()>) {
        let deadline = Instant::now() + HANG;
        while !h.is_finished() {
            assert!(Instant::now() < deadline, "thread did not exit");
            thread::yield_now();
        }
        h.join().unwrap();
    }

    /// Spins until `cond` holds; the deadline only turns a hang into a failure.
    fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
        let deadline = Instant::now() + HANG;
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::yield_now();
        }
    }

    /// The final pass found nothing new to certify: it still asks for the close-marked `Checkpoint` (spec 9), then
    /// only the exit `Wake` follows.
    fn only_close_checkpoint(events: Vec<Event>) {
        assert!(matches!(&events[..], [Event::Checkpoint(req, _), Event::WakeAfterDone] if req.close), "{events:?}");
    }

    fn written() -> Answer {
        Answer::Auto { reply: InternalReply::Written(FrameAt::default()), frame: 0 }
    }

    #[test]
    fn publishes_only_captured_prefix() {
        let rig = Rig::start_with(written(), |fp| fp.set("sync.after_capture", FailAction::Hold, 0));
        rig.append(SegmentKind::Main, 100, Some(5));
        rig.kick();
        rig.env.failpoints.wait_until_held("sync.after_capture");
        // The writer goes on while the sync runs: these bytes are past the capture.
        rig.append(SegmentKind::Main, 100, Some(9));
        rig.env.failpoints.release("sync.after_capture");
        let (req, _) = rig.next_checkpoint();
        assert_eq!(req.position, pos(5));
        assert!(!req.close, "only the final pass marks its Checkpoint");
        assert_eq!(req.at, FrameAt { segment_id: 1, end_offset: 100 });
        wait_for("durable g1.5", || rig.durable() == pos(5));
        {
            let book = lock(&rig.shared.book);
            assert_eq!((book.files[0].written, book.files[0].synced), (200, 100));
            assert_eq!(book.unsynced_bytes, 100);
        }
        let main_at = FrameAt { segment_id: 1, end_offset: 100 };
        rig.shared.synced.wait_covers(SegmentKind::Main, &main_at, &rig.shared).unwrap();
        // The next pass certifies the rest.
        rig.kick();
        assert_eq!(rig.next_checkpoint().0.position, pos(9));
        wait_for("durable g1.9", || rig.durable() == pos(9));
        only_close_checkpoint(rig.finish());
    }

    #[test]
    fn durable_unchanged_while_sync_held() {
        let rig = Rig::start_with(written(), |fp| {
            fp.set("sync.after_capture", FailAction::Hold, 0);
            fp.set("sync.between_reap_and_main", FailAction::Hold, 0);
        });
        rig.append(SegmentKind::Main, 50, Some(3));
        rig.kick();
        let fp = &rig.env.failpoints;
        fp.wait_until_held("sync.after_capture");
        assert_eq!(rig.durable(), None);
        assert_eq!(rig.sync_count(), 0);
        fp.release("sync.after_capture");
        // The main file is not synced yet here either.
        fp.wait_until_held("sync.between_reap_and_main");
        assert_eq!(rig.durable(), None);
        assert_eq!(rig.sync_count(), 0);
        fp.release("sync.between_reap_and_main");
        wait_for("durable g1.3", || rig.durable() == pos(3));
        assert_eq!(rig.sync_count(), 1);
        rig.finish();
    }

    #[test]
    fn syncs_reap_before_main() {
        let rig = Rig::start(written());
        rig.append(SegmentKind::Reap, 300, None);
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.kick();
        wait_for("durable g1.1", || rig.durable() == pos(1));
        let trace = rig.sim.trace();
        let at = |what: &str| trace.iter().position(|t| t == what).unwrap_or_else(|| panic!("{what} not in trace"));
        let reap = at(&format!("sync_data {REAP}"));
        let main = at(&format!("sync_data {MAIN}"));
        assert!(reap < main, "main synced before reap: {trace:?}");
        rig.finish();
    }

    #[test]
    fn failed_sync_is_sticky() {
        let mut rig = Rig::start(written());
        rig.sim.fail_next(SimOp::SyncData, "main/1", std::io::ErrorKind::Other);
        rig.append(SegmentKind::Main, 40, Some(2));
        rig.kick();
        wait_for("the failure", || rig.shared.durable.borrow().failed.is_some());
        rig.shared.fail(FailCause { what: "a later failure".into(), path: None, source: None });
        let cause = rig.shared.failed().expect("failed");
        assert!(cause.what.contains("fdatasync"), "first failure wins: {cause}");
        assert!(matches!(rig.shared.check_open(), Err(Error::Failed(_))));
        assert_eq!(rig.durable(), None);
        // A later sync would succeed; the journal must stay failed and certify nothing.
        rig.append(SegmentKind::Main, 40, Some(4));
        rig.kick();
        loop {
            match rig.next_event() {
                Event::Exited => break,
                Event::WakeAfterDone => {}
                other => panic!("the sync thread went on after a failed sync: {other:?}"),
            }
        }
        assert!(rig.shared.sync_done.load(Ordering::SeqCst));
        assert_eq!(rig.durable(), None);
        assert!(rig.shared.durable.borrow().failed.is_some());
        assert!(matches!(*lock(&rig.shared.lifecycle), Lifecycle::Failed(_)));
        assert!(matches!(rig.shared.check_open(), Err(Error::Failed(_))));
        let at = FrameAt { segment_id: 1, end_offset: 80 };
        assert!(matches!(rig.shared.synced.wait_covers(SegmentKind::Main, &at, &rig.shared), Err(Error::Failed(_))));
        rig.join();
        // At most the exit `Wake`; never a checkpoint.
        let rest: Vec<Event> = rig.events.try_iter().collect();
        assert!(rest.iter().all(|e| matches!(e, Event::WakeAfterDone)), "{rest:?}");
    }

    #[test]
    fn idle_does_not_sync() {
        let rig = Rig::start(written());
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.tick(INTERVAL);
        assert_eq!(rig.durable(), pos(1));
        assert!(matches!(rig.next_event(), Event::Checkpoint(..)));
        assert_eq!(rig.sync_count(), 1);
        // Nothing dirty now: ten ticks, each settled by `advance`, sync nothing.
        for _ in 0..10 {
            rig.tick(INTERVAL);
        }
        assert_eq!(rig.sync_count(), 1);
        assert_eq!(rig.shared.counters.syncs.load(Ordering::SeqCst), 1);
        rig.no_events();
        rig.finish();
    }

    #[test]
    fn kick_syncs_without_tick() {
        let rig = Rig::start(written());
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.kick();
        wait_for("durable g1.1", || rig.durable() == pos(1));
        assert_eq!(rig.sync_count(), 1);
        assert_eq!(rig.counting.deadlines.load(Ordering::SeqCst), 0);
        rig.finish();
    }

    /// Gate 2 review M1: the writer's kick after an internal frame, alone, syncs but certifies nothing.
    #[test]
    fn internal_frame_kick_only_syncs() {
        let rig = Rig::start(written());
        rig.append(SegmentKind::Main, 40, Some(1));
        // As the writer kicks after a `Checkpoint` frame: no certify reason.
        rig.shared.sync_kick.kick();
        wait_for("the sync", || rig.sync_count() == 1);
        wait_for("the sync thread to park", || rig.clock.sleepers() == 1);
        rig.no_events();
        assert_eq!(rig.durable(), None);
        // A barrier then certifies.
        rig.kick();
        assert_eq!(rig.next_checkpoint().0.position, pos(1));
        wait_for("durable g1.1", || rig.durable() == pos(1));
        rig.finish();
    }

    /// Review minor 4: `Shared::fail` sets the lifecycle before `durable.failed`. A publish in between must not
    /// advance `durable`. This sets that in-between state directly.
    #[test]
    fn publish_refuses_once_lifecycle_failed() {
        let shared = new_shared();
        assert!(publish(&shared, pos(1), || {}));
        assert_eq!(shared.durable.borrow().durable, pos(1));
        let cause = Arc::new(FailCause { what: "in flight".into(), path: None, source: None });
        *lock(&shared.lifecycle) = Lifecycle::Failed(cause);
        assert!(shared.durable.borrow().failed.is_none());
        assert!(!publish(&shared, pos(3), || {}));
        assert_eq!(shared.durable.borrow().durable, pos(1), "durable advanced after the journal failed");
    }

    #[test]
    fn missed_ticks_skipped() {
        let rig = Rig::start(written());
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.tick(INTERVAL * 10);
        assert_eq!(rig.counting.deadlines.load(Ordering::SeqCst), 1);
        assert_eq!(rig.sync_count(), 1);
        assert_eq!(rig.durable(), pos(1));
        // The schedule stays on the grid: the next tick is one interval later.
        rig.append(SegmentKind::Main, 40, Some(2));
        rig.tick(INTERVAL);
        assert_eq!(rig.counting.deadlines.load(Ordering::SeqCst), 2);
        assert_eq!(rig.durable(), pos(2));
        rig.finish();
    }

    /// Gate 2 re-review MJ1: a pass outlasts an interval and the writer's kick is pending when it ends. The deadline
    /// has passed, so the next wake is a tick and certifies, whatever woke it.
    #[test]
    fn pending_kick_does_not_swallow_a_tick() {
        let rig = Rig::start(Answer::Manual);
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.kick();
        // The pass waits for this reply: held without a `Hold` point, so `advance` is allowed.
        let (req, reply) = rig.next_checkpoint();
        assert_eq!(req.position, pos(1));
        assert_eq!(rig.clock.sleepers(), 0);
        rig.clock.advance(INTERVAL);
        rig.append(SegmentKind::Main, 40, Some(2));
        // As the writer kicks after a `Checkpoint` frame: no certify reason of its own.
        rig.shared.sync_kick.kick();
        reply.expect("reply").send(InternalReply::Written(FrameAt::default())).unwrap();
        // The next pass either asks for a `Checkpoint` (answered here) or parks without one.
        let mut asked = Vec::new();
        let deadline = Instant::now() + HANG;
        while rig.clock.sleepers() == 0 {
            assert!(Instant::now() < deadline, "the sync thread never parked");
            if let Ok(Event::Checkpoint(req, Some(reply))) = rig.events.try_recv() {
                asked.push(req.position);
                reply.send(InternalReply::Written(FrameAt::default())).unwrap();
            }
            thread::yield_now();
        }
        assert_eq!(asked, vec![pos(2)], "the tick that passed during the pass did not certify");
        assert_eq!(rig.durable(), pos(2));
        rig.finish();
    }

    #[test]
    fn publish_waits_for_checkpoint_reply() {
        let rig = Rig::start(Answer::Manual);
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.kick();
        let (req, reply) = rig.next_checkpoint();
        assert_eq!(req.position, pos(1));
        // Synced, but not published until the writer answers.
        assert_eq!(rig.sync_count(), 1);
        assert_eq!(rig.durable(), None);
        reply.expect("reply").send(InternalReply::Written(FrameAt { segment_id: 1, end_offset: 90 })).unwrap();
        wait_for("durable g1.1", || rig.durable() == pos(1));
        only_close_checkpoint(rig.finish());
    }

    #[test]
    fn noroom_reply_still_publishes() {
        let rig = Rig::start(Answer::Auto { reply: InternalReply::NoRoom, frame: 0 });
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.kick();
        wait_for("durable g1.1", || rig.durable() == pos(1));
        assert_eq!(rig.shared.counters.skipped_checkpoints.load(Ordering::SeqCst), 1);
        rig.finish();
    }

    #[test]
    fn checkpoint_wanted_forces_checkpoint() {
        let rig = Rig::start(written());
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.kick();
        assert_eq!(rig.next_checkpoint().0.position, pos(1));
        wait_for("durable g1.1", || rig.durable() == pos(1));
        let syncs = rig.sync_count();
        // No new data; the reaper asks for a checkpoint.
        rig.shared.checkpoint_wanted.store(true, Ordering::SeqCst);
        rig.kick();
        assert_eq!(rig.next_checkpoint().0.position, pos(1));
        assert!(!rig.shared.checkpoint_wanted.load(Ordering::SeqCst));
        // Once it parks again, a settled tick shows nothing more is asked for.
        rig.tick(INTERVAL);
        rig.no_events();
        assert_eq!(rig.sync_count(), syncs);
        assert_eq!(rig.durable(), pos(1));
        rig.finish();
    }

    /// R16: a pass runs from its capture to the end of its last `sync_data`. Woken by a barrier 40 ms after a tick,
    /// held after the capture while the clock moves 250 ms: the pass took 250 ms, not 290.
    #[test]
    fn sync_time_equals_held_time() {
        let rig = Rig::start(written());
        rig.tick(INTERVAL);
        rig.tick(Duration::from_millis(40));
        let fp = &rig.env.failpoints;
        fp.set("sync.after_capture", FailAction::Hold, 0);
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.kick();
        fp.wait_until_held("sync.after_capture");
        let sleepers = rig.clock.sleepers();
        // No sleeper is due: `advance` wakes nothing.
        rig.clock.advance(Duration::from_millis(250));
        assert_eq!(rig.clock.sleepers(), sleepers);
        fp.release("sync.after_capture");
        wait_for("durable g1.1", || rig.durable() == pos(1));
        wait_for("the sync thread to park", || rig.clock.sleepers() == 1);
        assert_eq!(rig.counter(|c| &c.syncs), 1);
        assert_eq!(rig.nanos(|c| &c.sync_nanos_max), Duration::from_millis(250));
        assert_eq!(rig.nanos(|c| &c.sync_nanos_total), Duration::from_millis(250));
        rig.finish();
    }

    /// R16: `syncs` counts passes that synced at least one file. Ticks and a certify with nothing dirty count none.
    #[test]
    fn syncs_counts_only_passes_that_synced_a_file() {
        let rig = Rig::start(written());
        for _ in 0..5 {
            rig.tick(INTERVAL);
        }
        rig.shared.checkpoint_wanted.store(true, Ordering::SeqCst);
        rig.kick();
        assert_eq!(rig.next_checkpoint().0.position, None);
        wait_for("the sync thread to park", || rig.clock.sleepers() == 1);
        assert_eq!(rig.counter(|c| &c.syncs), 0);
        assert_eq!(rig.nanos(|c| &c.sync_nanos_total), Duration::ZERO);
        assert_eq!(rig.counter(|c| &c.certifies), 0, "nothing new was certified");
        rig.append(SegmentKind::Main, 40, Some(1));
        rig.tick(INTERVAL);
        assert_eq!(rig.durable(), pos(1));
        assert_eq!(rig.counter(|c| &c.syncs), 1);
        assert_eq!(rig.counter(|c| &c.certifies), 1);
        rig.finish();
    }

    /// R16: a pass woken only by the writer's kick after an internal frame syncs, but its capture does not take the
    /// exposure note. The certifying pass 60 ms later counts the exposure from the record's write.
    #[test]
    fn kick_only_pass_does_not_restart_exposure() {
        let rig = Rig::start(written());
        rig.append(SegmentKind::Main, 40, Some(1));
        // As the writer kicks after an internal frame: no certify reason.
        rig.shared.sync_kick.kick();
        wait_for("the sync", || rig.sync_count() == 1);
        wait_for("the sync thread to park", || rig.clock.sleepers() == 1);
        rig.no_events();
        assert_eq!(rig.durable(), None);
        // Before the next tick (100 ms).
        rig.tick(Duration::from_millis(60));
        rig.kick();
        assert_eq!(rig.next_checkpoint().0.position, pos(1));
        wait_for("durable g1.1", || rig.durable() == pos(1));
        assert_eq!(rig.counter(|c| &c.certifies), 1);
        assert_eq!(rig.nanos(|c| &c.exposure_nanos_max), Duration::from_millis(60));
        assert_eq!(rig.nanos(|c| &c.exposure_nanos_total), Duration::from_millis(60));
        rig.finish();
    }

    #[test]
    fn final_pass_on_drained() {
        // The stub writes a 30-byte frame for each `Checkpoint`, as the writer does.
        let rig = Rig::start(Answer::Auto { reply: InternalReply::Written(FrameAt::default()), frame: 30 });
        rig.append(SegmentKind::Main, 40, Some(3));
        let (shared, sim) = (rig.shared.clone(), rig.sim.clone());
        let events = rig.finish();
        assert!(matches!(&events[0], Event::Checkpoint(req, _) if req.position == pos(3) && req.close), "{events:?}");
        assert!(matches!(&events[1..], [Event::WakeAfterDone]), "{events:?}");
        assert!(shared.sync_done.load(Ordering::SeqCst));
        assert_eq!(shared.durable.borrow().durable, pos(3));
        // The second sync put the `Checkpoint` frame on disk.
        assert_eq!(sim.op_count(SimOp::SyncData), 2);
        assert_eq!(sim.read_disk(Path::new(MAIN)).map(|d| d.len()), Some(70));
        let book = lock(&shared.book);
        assert_eq!((book.files[0].written, book.files[0].synced), (70, 70));
        assert_eq!(book.unsynced_bytes, 0);
    }

    /// Spec 10 and 12, a guard on v1 code: a thread that is not the reaper waits in `wait_covers` for an offset no
    /// pass will sync, as a trim waits for its `Trimmed` frame. When the sync thread exits, its exit guard wakes the
    /// waiter, which returns `Closed`. The test makes no lifecycle change.
    #[test]
    fn synced_waiter_is_released_when_the_sync_thread_exits() {
        let mut rig = Rig::start(Answer::Manual);
        rig.append(SegmentKind::Main, 40, Some(1));
        let shared = rig.shared.clone();
        let waiter = thread::spawn(move || {
            let never = FrameAt { segment_id: 1, end_offset: 1 << 20 };
            shared.synced.wait_covers(SegmentKind::Main, &never, &shared)
        });
        // The waiter must be asleep before the exit guard runs: a waiter that looks later sees `sync_done` and returns
        // without a wake, and the test would pass with the wake dropped.
        let deadline = Instant::now() + HANG;
        while rig.shared.synced.parked.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the waiter never parked");
            assert!(!waiter.is_finished(), "the waiter returned before the sync thread exited");
            thread::yield_now();
        }
        // The final pass syncs what is written and asks for the close-marked `Checkpoint`; the reply lets it finish.
        rig.shared.drained.store(true, Ordering::SeqCst);
        rig.kick();
        let (req, reply) = rig.next_checkpoint();
        assert!(req.close);
        // The pass published its synced offsets before it asked for the `Checkpoint`, and that publish woke the
        // waiter. Wait until the waiter is asleep again after it: else it may look only after the exit guard set
        // `sync_done`, and the test would pass with the wake dropped. No publish follows: the stub writes no frame.
        let synced = &rig.shared.synced;
        let published = synced.publishes.load(Ordering::SeqCst);
        assert!(published > 0, "the final pass published nothing");
        let deadline = Instant::now() + HANG;
        while synced.parked_after.load(Ordering::SeqCst) != published {
            assert!(Instant::now() < deadline, "the waiter never parked again after the last publish");
            assert!(!waiter.is_finished(), "the waiter returned while the sync thread runs");
            thread::yield_now();
        }
        assert!(!waiter.is_finished(), "the waiter returned while the sync thread runs");
        reply.expect("a manual reply").send(InternalReply::Written(FrameAt::default())).unwrap();
        loop {
            match rig.next_event() {
                Event::Exited => break,
                Event::WakeAfterDone => {}
                other => panic!("unexpected {other:?}"),
            }
        }
        let deadline = Instant::now() + HANG;
        while !waiter.is_finished() {
            assert!(Instant::now() < deadline, "the waiter was not released when the sync thread exited");
            thread::yield_now();
        }
        assert!(matches!(waiter.join().unwrap(), Err(Error::Closed)));
        assert!(matches!(*lock(&rig.shared.lifecycle), Lifecycle::Open), "the lifecycle changed");
        rig.join();
    }
}
