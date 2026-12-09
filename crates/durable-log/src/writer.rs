//! The writer thread (spec 6.2 and 6.3): admission order, seq assignment, observers, one positional write per file,
//! visible publish, replies, rollover and the internal slots.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::clock::Kick;
use crate::env::Env;
use crate::error::{Error, FailCause, Result};
use crate::failpoint::hit;
use crate::format::frame::{
    CLOSE_MARK, CheckpointState, MainFrame, Payload, RESERVED_TAIL, ReapRef, Reaped, encode_main, encode_reap_body,
    frame_len,
};
use crate::format::header::{Activation, HEADER_LEN, HEADER_VERSION, SegmentHeader, SegmentKind};
use crate::format::names::segment_name;
use crate::journal::Class;
use crate::position::{Generation, Position};
use crate::preparer::{Dedicated, Preparer, ReadyWait, Spare};
use crate::state::{
    DirtyFile, FrameAt, InternalReply, InternalReq, InternalSlots, Request, SegMeta, Shared, Visible, WriterInbox,
    WriterMsg,
};

/// The payload length of a `ReapRef` frame.
const REAP_REF_LEN: usize = 28;

/// What the writer starts with. Open builds it after writing `GenerationStart` into the active segment.
pub(crate) struct WriterSetup {
    /// The receiving half of the journal's `WriterHandle`.
    pub inbox: WriterInbox,
    /// The main preparer; the writer takes spares from it on rollover.
    pub main_preparer: Arc<Preparer>,
    /// The admission semaphore; the writer releases each request's `permit_bytes` after its write.
    pub admission: Arc<tokio::sync::Semaphore>,
    /// The reap preparer, when a TTL is set (no reapable record is accepted without one).
    pub reap_preparer: Option<Arc<Preparer>>,
    /// The main directory, for error paths.
    pub main_dir: PathBuf,
    /// The reap directory, for error paths.
    pub reap_dir: PathBuf,
    /// `reap_ttl` and the effective `reap_roll` (spec 9); zero without a TTL.
    pub reap_ttl: Duration,
    pub reap_roll: Duration,
    pub salt: u64,
    pub generation: u64,
    /// The seq the next accepted record gets.
    pub next_seq: u64,
    /// The activated segment the writer appends to.
    pub active: Spare,
    /// The byte offset just past the last frame in `active`.
    pub end_offset: u64,
    /// The latest certified state, written into the opening `Checkpoint` of each new segment.
    pub certified: CheckpointState,
    pub max_batch_bytes: usize,
    pub sync_trigger_bytes: u64,
}

/// The writer thread's body. The caller's spawn wrapper holds the `ThreadGuard` (which calls `thread_done`), runs
/// this under `catch_unwind` and signals exit. The writer waits only for work (its channel) or for a spare
/// (`Preparer::wait_ready` with the inbox kick), never on the clock, so it follows the idle-wait rule.
///
/// It returns when the journal failed, or after `Stop` once it drained its queue and the sync thread finished its
/// final pass. On every exit, panics included, it answers what is left in its queue, closes admission, drops pending
/// internal requests (so their requesters see it gone) and stops the main preparer.
pub(crate) fn run_writer(shared: Arc<Shared>, env: Env, setup: WriterSetup) {
    Writer::new(shared, env, setup).run();
}

/// Why a rollover found no spare.
enum Roll {
    DiskFull,
    Failed,
}

/// The writer's current standard reap segment.
struct ActiveReap {
    id: u64,
    file: Arc<dyn crate::storage::StorageFile>,
    size: u64,
    /// The byte offset just past the last body written.
    end: u64,
    expires_at: i64,
}

fn nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

pub(crate) struct Writer {
    shared: Arc<Shared>,
    env: Env,
    /// `None` once the writer is shutting down.
    rx: Option<Receiver<WriterMsg>>,
    slots: Arc<Mutex<InternalSlots>>,
    kick: Arc<Kick>,
    preparer: Arc<Preparer>,
    reap_preparer: Option<Arc<Preparer>>,
    admission: Arc<tokio::sync::Semaphore>,
    main_dir: PathBuf,
    reap_dir: PathBuf,
    reap_ttl: i64,
    reap_roll: i64,
    /// Activated lazily, by the first reapable append that needs one (spec 9).
    reap: Option<ActiveReap>,
    /// Bodies encoded for `reap` and not yet written; written before the main frames of the same batch.
    reap_buf: Vec<u8>,
    salt: u64,
    generation: u64,
    next_seq: u64,
    active: Spare,
    end: u64,
    certified: CheckpointState,
    max_batch_bytes: usize,
    sync_trigger_bytes: u64,
    /// `Stop` received.
    stopping: bool,
    /// The queue was drained after `Stop` and `Shared::drained` set; later appends are refused with `Closed`.
    drained: bool,
    /// In `wait_for_spare`: internal frames do not take a spare of their own.
    waiting_for_spare: bool,
    /// The batch in hand: requests not yet encoded. Kept here, not on the stack, so that on a panic `Drop` fails the
    /// journal before they are answered or dropped.
    batch: VecDeque<Request>,
    /// Requests encoded into the pending write and not yet answered, with their positions.
    done: VecDeque<(Request, Position)>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Writer {
    pub(crate) fn new(shared: Arc<Shared>, env: Env, setup: WriterSetup) -> Writer {
        let WriterInbox { rx, slots, kick } = setup.inbox;
        Writer {
            shared,
            env,
            rx: Some(rx),
            slots,
            kick,
            preparer: setup.main_preparer,
            reap_preparer: setup.reap_preparer,
            admission: setup.admission,
            main_dir: setup.main_dir,
            reap_dir: setup.reap_dir,
            reap_ttl: nanos(setup.reap_ttl),
            reap_roll: nanos(setup.reap_roll),
            reap: None,
            reap_buf: Vec::new(),
            salt: setup.salt,
            generation: setup.generation,
            next_seq: setup.next_seq,
            active: setup.active,
            end: setup.end_offset,
            certified: setup.certified,
            max_batch_bytes: setup.max_batch_bytes,
            sync_trigger_bytes: setup.sync_trigger_bytes,
            stopping: false,
            drained: false,
            waiting_for_spare: false,
            batch: VecDeque::new(),
            done: VecDeque::new(),
        }
    }

    fn run(&mut self) {
        loop {
            if self.shared.failed().is_some() {
                return;
            }
            self.serve_internal();
            if self.drained && self.shared.sync_done.load(Ordering::SeqCst) && self.slots_empty() {
                return;
            }
            let Some(msg) = self.rx.as_ref().and_then(|rx| rx.recv().ok()) else {
                return;
            };
            self.handle(msg);
            if self.stopping && !self.drained {
                self.drain();
            }
        }
    }

    fn slots_empty(&self) -> bool {
        let slots = lock(&self.slots);
        slots.checkpoint.is_none() && slots.reaped.is_none()
    }

    fn handle(&mut self, msg: WriterMsg) {
        match msg {
            WriterMsg::Wake => {}
            WriterMsg::Stop => self.stopping = true,
            WriterMsg::Append(req) if self.drained => self.finish(req, Err(Error::Closed)),
            WriterMsg::Append(req) => {
                self.collect(req);
                self.process_batch();
            }
        }
    }

    /// Close step 2: write out everything queued, then tell the sync thread to run its final pass.
    fn drain(&mut self) {
        while let Some(msg) = self.rx.as_ref().and_then(|rx| rx.try_recv().ok()) {
            self.serve_internal();
            self.handle(msg);
        }
        self.drained = true;
        self.shared.drained.store(true, Ordering::SeqCst);
        self.shared.sync_kick.kick();
    }

    /// Fills `batch` with the first request plus whatever is queued behind it, up to `max_batch_bytes`.
    fn collect(&mut self, first: Request) {
        let mut bytes = first.bytes.len();
        self.batch.push_back(first);
        while bytes < self.max_batch_bytes {
            match self.rx.as_ref().and_then(|rx| rx.try_recv().ok()) {
                Some(WriterMsg::Append(req)) => {
                    bytes += req.bytes.len();
                    self.batch.push_back(req);
                }
                Some(WriterMsg::Stop) => self.stopping = true,
                Some(WriterMsg::Wake) => {}
                None => break,
            }
        }
    }

    /// Gives the request's admission bytes back, then replies, so a caller that has its reply sees the bytes free.
    fn finish(&self, req: Request, result: Result<Position>) {
        self.admission.add_permits(req.permit_bytes as usize);
        let _ = req.reply.send(result);
    }

    fn failed_error(&self) -> Error {
        match self.shared.failed() {
            Some(cause) => Error::Failed(cause),
            None => Error::Closed,
        }
    }

    /// Fails the journal (first cause wins) and returns the error every waiter gets.
    fn fail_io(&self, what: &str, path: PathBuf, source: std::io::Error) -> Error {
        self.shared.fail(FailCause { what: format!("writer: {what}"), path: Some(path), source: Some(source) });
        self.failed_error()
    }

    fn active_path(&self) -> PathBuf {
        self.main_dir.join(segment_name(self.active.id))
    }

    /// Writes out `batch`. Each request stays in `batch` until its frame is encoded, then in `done` until it is
    /// answered, so a panic on the way leaves every one of them to `Drop`, which fails the journal first.
    fn process_batch(&mut self) {
        if self.shared.failed().is_some() {
            self.refuse_batch(Writer::failed_error);
            return;
        }
        let mut buf = Vec::new();
        while let Some(req) = self.batch.front() {
            let (body_len, reapable, dedicated) =
                (req.bytes.len(), req.class == Class::Reapable, req.dedicated.is_some());
            let len = frame_len(if reapable { REAP_REF_LEN } else { body_len }) as u64;
            if self.end + buf.len() as u64 + len > self.active.size - RESERVED_TAIL {
                // Write out the batch so far before waiting for a spare (spec 6.2 step 1).
                let rolled = if self.flush(&mut buf) { self.rollover() } else { Err(Roll::Failed) };
                if let Err(why) = rolled {
                    self.refuse_after_roll(why, SegmentKind::Main);
                    return;
                }
                debug_assert!(self.end + len <= self.active.size - RESERVED_TAIL, "max_record <= segment_size / 2");
            }
            // Expiry is fixed at append, in journal time (spec 9).
            let expiry = reapable.then(|| self.shared.journal_clock.now_wall().saturating_add(self.reap_ttl));
            if let Some(expiry) = expiry
                && !dedicated
                && !self.reap_fits(frame_len(body_len) as u64, expiry)
            {
                let rolled = if self.flush(&mut buf) { self.reap_rollover() } else { Err(Roll::Failed) };
                if let Err(why) = rolled {
                    self.refuse_after_roll(why, SegmentKind::Reap);
                    return;
                }
                // The wait served internal frames into the main segment, so the room checked above may be gone:
                // check this request again from the top.
                continue;
            }
            let position = Position::new(Generation::new(self.generation), self.next_seq);
            if let Some(observer) = self.batch.front_mut().and_then(|req| req.observer.take()) {
                // Before the call: the observer may hand its position to a barrier at once.
                // Only this thread stores `offered`, so the old value can be put back as is.
                let before = self.shared.offered.fetch_max(position.seq(), Ordering::SeqCst);
                if catch_unwind(AssertUnwindSafe(|| observer(position))).is_err() {
                    // Nothing is written yet: refuse it and keep the seq for the next request. The position is not
                    // issued, so a barrier on it must see it unknown, not wait for the next record to take the seq.
                    self.shared.offered.store(before, Ordering::SeqCst);
                    if let Some(req) = self.batch.pop_front() {
                        self.finish(req, Err(Error::ObserverPanicked { position }));
                    }
                    continue;
                }
            }
            self.next_seq += 1;
            let Some(mut req) = self.batch.pop_front() else { break };
            let payload = match expiry {
                None => Payload::Record(&req.bytes),
                Some(expiry) => {
                    let body = match req.dedicated.take() {
                        Some(d) => self.write_dedicated(d, &req.bytes, position, expiry),
                        None => Ok(self.encode_body(&req.bytes, position)),
                    };
                    let Ok((reap_id, offset)) = body else {
                        self.done.push_back((req, position));
                        self.refuse_done();
                        self.refuse_batch(Writer::failed_error);
                        return;
                    };
                    Payload::ReapRef(ReapRef { reap_id, offset, len: body_len as u32, expiry })
                }
            };
            let frame = MainFrame { generation: self.generation, seq: position.seq(), payload };
            encode_main(self.salt, &frame, &mut buf);
            self.done.push_back((req, position));
        }
        self.flush(&mut buf);
    }

    /// After a failed rollover of `kind`: a full disk sets that kind's flag and refuses this request and every one
    /// accepted behind it with `NoSpace` (spec 6.2 step 1); a failure refuses the batch with the cause.
    fn refuse_after_roll(&mut self, why: Roll, kind: SegmentKind) {
        match why {
            Roll::DiskFull => {
                let full = if kind == SegmentKind::Main { &self.shared.main_full } else { &self.shared.reap_full };
                full.store(true, Ordering::SeqCst);
                self.refuse_batch(|_| Error::NoSpace);
                self.refuse_queued_nospace();
            }
            Roll::Failed => self.refuse_batch(Writer::failed_error),
        }
    }

    /// The active reap segment takes a body frame of `len` bytes with this expiry (spec 9).
    fn reap_fits(&self, len: u64, expiry: i64) -> bool {
        self.reap.as_ref().is_some_and(|r| r.end + self.reap_buf.len() as u64 + len <= r.size && expiry <= r.expires_at)
    }

    /// Encodes a body into `reap_buf`; returns its reap id and offset. The caller made sure it fits.
    fn encode_body(&mut self, body: &[u8], position: Position) -> (u64, u64) {
        let reap = self.reap.as_ref().expect("reap_fits holds");
        let at = (reap.id, reap.end + self.reap_buf.len() as u64);
        encode_reap_body(self.salt, self.generation, position.seq(), body, &mut self.reap_buf);
        at
    }

    /// Activates a dedicated segment with its one body and retires it at once (spec 9). `expires-at` is the
    /// body's expiry. Written before the batch's main frames, so the body precedes its `ReapRef`.
    fn write_dedicated(
        &mut self,
        dedicated: Dedicated,
        body: &[u8],
        position: Position,
        expiry: i64,
    ) -> std::result::Result<(u64, u64), ()> {
        let spare = dedicated.take();
        let header = self.reap_header(spare.id, position.seq(), expiry);
        let mut out = header.to_vec();
        encode_reap_body(self.salt, self.generation, position.seq(), body, &mut out);
        if let Err(e) = spare.file.write_all_at(&out, 0) {
            self.fail_io("write dedicated reap segment", self.reap_dir.join(segment_name(spare.id)), e);
            return Err(());
        }
        {
            let mut book = lock(&self.shared.book);
            book.files.push(DirtyFile {
                kind: SegmentKind::Reap,
                id: spare.id,
                file: spare.file,
                written: out.len() as u64,
                synced: 0,
                active: false,
            });
            book.unsynced_bytes += out.len() as u64;
        }
        let mut reap = lock(&self.shared.reap);
        reap.activated.insert(spare.id, expiry);
        reap.pending.remove(&spare.id);
        Ok((spare.id, HEADER_LEN))
    }

    /// An activated reap segment header.
    fn reap_header(&self, id: u64, first_seq: u64, expires_at: i64) -> [u8; HEADER_LEN as usize] {
        let activation = Activation {
            generation: self.generation,
            first_seq,
            activated_at: self.shared.journal_clock.now_wall(),
            expires_at,
        };
        SegmentHeader {
            version: HEADER_VERSION,
            kind: SegmentKind::Reap,
            id,
            salt: self.salt,
            activation: Some(activation),
        }
        .encode()
    }

    /// Retires the active reap segment and activates the next spare, waiting for one if none is ready.
    fn reap_rollover(&mut self) -> std::result::Result<(), Roll> {
        self.retire_reap();
        let preparer = self.reap_preparer.clone().expect("a reapable append needs a TTL, so the reap preparer runs");
        let spare = loop {
            let spare = match preparer.try_take() {
                Some(spare) => spare,
                None => self.wait_for_spare(&preparer)?,
            };
            // Standard spares are activated in increasing id order, so `Reaped.through` never waits for a spare
            // activated after a later segment expired. A spare made before a dedicated segment with a higher id is
            // dropped instead (it holds no body). A dedicated segment itself can be activated after higher ids;
            // segments above it then wait for it (spec 9).
            let newest = {
                let reap = lock(&self.shared.reap);
                reap.activated.keys().next_back().copied().unwrap_or(0).max(reap.reaped_through)
            };
            if spare.id > newest {
                break spare;
            }
            preparer.discard(spare);
        };
        let now = self.shared.journal_clock.now_wall();
        let expires_at = now.saturating_add(self.reap_roll).saturating_add(self.reap_ttl);
        let header = self.reap_header(spare.id, self.next_seq, expires_at);
        if let Err(e) = spare.file.write_all_at(&header, 0) {
            self.fail_io("activate reap segment header", self.reap_dir.join(segment_name(spare.id)), e);
            return Err(Roll::Failed);
        }
        {
            let mut book = lock(&self.shared.book);
            book.files.push(DirtyFile {
                kind: SegmentKind::Reap,
                id: spare.id,
                file: spare.file.clone(),
                written: HEADER_LEN,
                synced: 0,
                active: true,
            });
            book.unsynced_bytes += HEADER_LEN;
        }
        {
            let mut reap = lock(&self.shared.reap);
            reap.activated.insert(spare.id, expires_at);
            reap.active = Some(spare.id);
        }
        self.reap = Some(ActiveReap { id: spare.id, file: spare.file, size: spare.size, end: HEADER_LEN, expires_at });
        Ok(())
    }

    /// No more bodies go into the active reap segment.
    fn retire_reap(&mut self) {
        let Some(reap) = self.reap.take() else { return };
        if let Some(f) =
            lock(&self.shared.book).files.iter_mut().find(|f| f.kind == SegmentKind::Reap && f.id == reap.id)
        {
            f.active = false;
        }
        lock(&self.shared.reap).active = None;
    }

    /// Answers every request of the batch, written or not, with the error `refusal` gives.
    fn refuse_batch(&mut self, refusal: fn(&Writer) -> Error) {
        while let Some((req, _)) = self.done.pop_front() {
            self.finish(req, Err(refusal(self)));
        }
        while let Some(req) = self.batch.pop_front() {
            self.finish(req, Err(refusal(self)));
        }
    }

    /// Every request already accepted behind a `NoSpace` gets `NoSpace` too (spec 6.2 step 1).
    fn refuse_queued_nospace(&mut self) {
        while let Some(msg) = self.rx.as_ref().and_then(|rx| rx.try_recv().ok()) {
            match msg {
                WriterMsg::Append(req) => self.finish(req, Err(Error::NoSpace)),
                WriterMsg::Stop => self.stopping = true,
                WriterMsg::Wake => {}
            }
        }
    }

    /// One positional write per file for the encoded frames, reap bodies before main frames, then the visible
    /// publish and the replies (spec 6.2 steps 5-6). False if the journal failed; every request in `done` then got
    /// the error.
    fn flush(&mut self, buf: &mut Vec<u8>) -> bool {
        let Some(&(_, last)) = self.done.back() else {
            return true;
        };
        let reap_written = self.reap_buf.len() as u64;
        if reap_written > 0 {
            // Bodies are encoded only for the active reap segment, and it changes only after a flush.
            let reap = self.reap.as_mut().expect("an active reap segment");
            if let Err(e) = reap.file.write_all_at(&self.reap_buf, reap.end) {
                let path = self.reap_dir.join(segment_name(reap.id));
                self.fail_io("write reap bodies", path, e);
                self.refuse_done();
                buf.clear();
                return false;
            }
            reap.end += reap_written;
            self.reap_buf.clear();
        }
        if let Err(e) = self.active.file.write_all_at(buf, self.end) {
            self.fail_io("write", self.active_path(), e);
            self.refuse_done();
            buf.clear();
            return false;
        }
        self.end += buf.len() as u64;
        // The frames are in the file but not yet visible: readers must not return them (gate 4 tests).
        if let Err(e) = hit(&self.env.failpoints, "writer.before_publish") {
            self.fail_io("before publish", self.active_path(), e);
            self.refuse_done();
            buf.clear();
            return false;
        }
        let at = FrameAt { segment_id: self.active.id, end_offset: self.end };
        let trigger = {
            let mut book = lock(&self.shared.book);
            self.record_written(&mut book.files);
            book.unsynced_bytes += buf.len() as u64 + reap_written;
            // The exposure note (spec 6.4, R16): the oldest record write no certifying capture has covered yet.
            if book.oldest_uncertified.is_none() {
                book.oldest_uncertified = Some(self.env.clock.now());
            }
            book.visible_pos = Some(last);
            book.visible_at = at;
            book.unsynced_bytes >= self.sync_trigger_bytes
        };
        buf.clear();
        if trigger {
            self.shared.want_certify();
        }
        self.shared.visible.send_replace(Visible {
            last: Some(last),
            segment_id: at.segment_id,
            end_offset: at.end_offset,
        });
        self.shared.counters.appends.fetch_add(self.done.len() as u64, Ordering::Relaxed);
        if let Err(e) = hit(&self.env.failpoints, "writer.before_reply") {
            self.fail_io("before reply", self.active_path(), e);
            self.refuse_done();
            return false;
        }
        while let Some((req, position)) = self.done.pop_front() {
            self.finish(req, Ok(position));
        }
        true
    }

    /// After a failed write: every request in `done` gets the journal's failure.
    fn refuse_done(&mut self) {
        self.reap_buf.clear();
        while let Some((req, _)) = self.done.pop_front() {
            self.finish(req, Err(self.failed_error()));
        }
    }

    /// Sets the active main and reap files' written offsets in the book.
    fn record_written(&self, files: &mut [DirtyFile]) {
        if let Some(f) = files.iter_mut().find(|f| f.kind == SegmentKind::Main && f.id == self.active.id) {
            f.written = self.end;
        }
        if let Some(reap) = &self.reap
            && let Some(f) = files.iter_mut().find(|f| f.kind == SegmentKind::Reap && f.id == reap.id)
        {
            f.written = f.written.max(reap.end);
        }
    }

    /// Serves the priority slots (spec 6.1): at most one `Checkpoint` and one `Reaped` request.
    pub(crate) fn serve_internal(&mut self) {
        let (checkpoint, reaped) = {
            let mut slots = lock(&self.slots);
            (slots.checkpoint.take(), slots.reaped.take())
        };
        if let Some(InternalReq::Checkpoint(req, tx)) = checkpoint {
            let state = CheckpointState {
                certified_generation: req.position.map_or(0, |p| p.generation().get()),
                certified_seq: req.position.map_or(0, |p| p.seq()),
                segment_id: req.at.segment_id,
                end_offset: req.at.end_offset,
                clock_reading: self.shared.journal_clock.now_wall(),
                ..self.reap_state(self.certified)
            };
            // The close mark tells the next open the close was clean (spec 9). If this `Checkpoint` becomes the opening
            // frame of a new segment, it carries no mark, and the next open treats the stop as a crash.
            let seq = if req.close { CLOSE_MARK } else { 0 };
            // `None`: the journal failed; dropping `tx` tells the requester.
            if let Some(reply) = self.write_internal(Payload::Checkpoint(state), Some(state), seq) {
                let _ = tx.send(reply);
            }
        }
        if let Some(InternalReq::Reaped(through, tx)) = reaped {
            // Spec 9: never cover a segment a body may still go into.
            let now = self.shared.journal_clock.now_wall();
            let (through, current) = {
                let reap = lock(&self.shared.reap);
                (through.min(reap.reap_limit(now)), reap.reaped_through)
            };
            if through <= current {
                let _ = tx.send(InternalReply::Unchanged);
            } else if let Some(reply) =
                self.write_internal(Payload::Reaped(Reaped { through, clock_reading: now }), None, 0)
            {
                if matches!(reply, InternalReply::Written(_)) {
                    self.reaped(through);
                }
                let _ = tx.send(reply);
            }
        }
    }

    /// `state` with the reap book's `reaped_through` and `next_reap_id`.
    fn reap_state(&self, state: CheckpointState) -> CheckpointState {
        let reap = lock(&self.shared.reap);
        CheckpointState { reaped_through: reap.reaped_through, next_reap_id: reap.next_id, ..state }
    }

    /// A `Reaped` frame covering `through` is written: readers skip those segments, the active one is retired if
    /// covered, and so are ready spares (spec 9). The reaper unlinks the files once the frame is synced.
    fn reaped(&mut self, through: u64) {
        lock(&self.shared.reap).reaped_through = through;
        if self.reap.as_ref().is_some_and(|r| r.id <= through) {
            self.retire_reap();
        }
        if let Some(preparer) = &self.reap_preparer {
            preparer.drop_ready_through(through);
        }
    }

    /// Writes an internal frame; it may use the reserved tail. With no room left: a ready spare is activated (a
    /// `Checkpoint` then becomes its opening frame), else `NoRoom` (spec 5.4). `None` if the journal failed. `seq`
    /// is 0, or `CLOSE_MARK` for the final `Checkpoint` of a close.
    fn write_internal(
        &mut self,
        payload: Payload<'_>,
        checkpoint: Option<CheckpointState>,
        seq: u64,
    ) -> Option<InternalReply> {
        if self.shared.failed().is_some() {
            return None;
        }
        let mut buf = Vec::new();
        encode_main(self.salt, &MainFrame { generation: self.generation, seq, payload }, &mut buf);
        if self.end + buf.len() as u64 > self.active.size {
            let spare = if self.waiting_for_spare { None } else { self.preparer.try_take() };
            let Some(spare) = spare else {
                return Some(InternalReply::NoRoom);
            };
            if let Some(state) = checkpoint {
                self.certified = state;
            }
            if self.activate(spare).is_err() {
                return None;
            }
            if checkpoint.is_some() {
                // The opening `Checkpoint` of the new segment is this one.
                return self.after_internal_frame();
            }
        }
        if let Err(e) = self.active.file.write_all_at(&buf, self.end) {
            self.fail_io("write internal frame", self.active_path(), e);
            return None;
        }
        self.end += buf.len() as u64;
        {
            let mut book = lock(&self.shared.book);
            self.record_written(&mut book.files);
            book.unsynced_bytes += buf.len() as u64;
        }
        if let Some(state) = checkpoint {
            self.certified = state;
            self.checkpoint_written();
        }
        self.after_internal_frame()
    }

    /// A `Checkpoint` frame, with its clock reading, is written: the reaper's idle reading is due `C` after it
    /// (spec 9, R13).
    fn checkpoint_written(&self) {
        let now = u64::try_from(self.env.clock.now().as_nanos()).unwrap_or(u64::MAX);
        self.shared.last_checkpoint_at.store(now, Ordering::SeqCst);
    }

    /// Kicks the sync so the frame is synced at once, not at the next tick (spec 5.4). The kick comes before the
    /// reply, so the requester (the sync thread) finds it pending and runs that sync before it parks again.
    fn after_internal_frame(&mut self) -> Option<InternalReply> {
        if let Err(e) = hit(&self.env.failpoints, "writer.after_internal_frame") {
            self.fail_io("after internal frame", self.active_path(), e);
            return None;
        }
        self.shared.sync_kick.kick();
        Some(InternalReply::Written(FrameAt { segment_id: self.active.id, end_offset: self.end }))
    }

    /// Moves to the next spare (spec 6.3), waiting for one if none is ready.
    fn rollover(&mut self) -> std::result::Result<(), Roll> {
        let spare = match self.preparer.try_take() {
            Some(spare) => spare,
            None => self.wait_for_spare(&self.preparer.clone())?,
        };
        self.activate(spare).map_err(|()| Roll::Failed)
    }

    /// Waits for a spare from `preparer`, serving the internal slots meanwhile, so barriers on records already
    /// synced are not held up by a spare's fill (spec 6.2 step 1).
    fn wait_for_spare(&mut self, preparer: &Preparer) -> std::result::Result<Spare, Roll> {
        self.shared.counters.spare_waits.fetch_add(1, Ordering::Relaxed);
        self.waiting_for_spare = true;
        let result = loop {
            match preparer.wait_ready(&self.kick) {
                ReadyWait::Ready => {
                    if let Some(spare) = preparer.try_take() {
                        break Ok(spare);
                    }
                }
                ReadyWait::Kicked => {
                    self.serve_internal();
                    if self.shared.failed().is_some() {
                        break Err(Roll::Failed);
                    }
                }
                ReadyWait::DiskFull => break Err(Roll::DiskFull),
                ReadyWait::Stopped => {
                    // The preparer reported its failure before stopping; this only covers a stop with none.
                    self.shared.fail(FailCause { what: "a preparer stopped".into(), path: None, source: None });
                    break Err(Roll::Failed);
                }
            }
        };
        self.waiting_for_spare = false;
        result
    }

    /// Writes the activation header and the opening `Checkpoint`, marks the old file inactive and publishes the new
    /// catalog. On error the journal is failed.
    fn activate(&mut self, spare: Spare) -> std::result::Result<(), ()> {
        let path = self.main_dir.join(segment_name(spare.id));
        let now = self.shared.journal_clock.now_wall();
        let header = SegmentHeader {
            version: HEADER_VERSION,
            kind: SegmentKind::Main,
            id: spare.id,
            salt: self.salt,
            activation: Some(Activation {
                generation: self.generation,
                first_seq: self.next_seq,
                activated_at: now,
                expires_at: 0,
            }),
        };
        let header_write = hit(&self.env.failpoints, "writer.activate_header")
            .and_then(|()| spare.file.write_all_at(&header.encode(), 0));
        if let Err(e) = header_write {
            self.fail_io("activate segment header", path, e);
            return Err(());
        }
        let opening = CheckpointState { clock_reading: now, ..self.reap_state(self.certified) };
        let mut buf = Vec::new();
        encode_main(
            self.salt,
            &MainFrame { generation: self.generation, seq: 0, payload: Payload::Checkpoint(opening) },
            &mut buf,
        );
        if let Err(e) = spare.file.write_all_at(&buf, HEADER_LEN) {
            self.fail_io("write opening checkpoint", path, e);
            return Err(());
        }
        self.checkpoint_written();
        let end = HEADER_LEN + buf.len() as u64;
        {
            let mut book = lock(&self.shared.book);
            for f in book.files.iter_mut().filter(|f| f.kind == SegmentKind::Main) {
                f.active = false;
            }
            book.files.push(DirtyFile {
                kind: SegmentKind::Main,
                id: spare.id,
                file: spare.file.clone(),
                written: end,
                synced: 0,
                active: true,
            });
            book.unsynced_bytes += end;
        }
        {
            let mut catalog = lock(&self.shared.catalog);
            let mut next = (**catalog).clone();
            next.main.push(SegMeta {
                id: spare.id,
                generation: self.generation,
                first_seq: self.next_seq,
                size: spare.size,
            });
            *catalog = Arc::new(next);
        }
        self.active = spare;
        self.end = end;
        Ok(())
    }
}

impl Drop for Writer {
    /// Runs on every exit, panics included.
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.shared.fail(FailCause { what: "writer thread panicked".into(), path: None, source: None });
        }
        // A batch left in hand by a panic: answered after the failure above, so its callers see the panic as the
        // cause, never a lost reply channel on a journal that still looks open.
        self.refuse_batch(Writer::failed_error);
        if let Some(rx) = self.rx.take() {
            while let Ok(msg) = rx.try_recv() {
                if let WriterMsg::Append(req) = msg {
                    self.finish(req, Err(self.failed_error()));
                }
            }
            // Admission waiters wake and see the journal closed or failed.
            self.admission.close();
            // After this, `WriterHandle::internal` sees the writer gone and drops its own request.
        }
        // Requests that got into a slot before: dropping them closes their reply channels.
        let pending = {
            let mut slots = lock(&self.slots);
            (slots.checkpoint.take(), slots.reaped.take())
        };
        drop(pending);
        self.preparer.join();
        if let Some(preparer) = &self.reap_preparer {
            // Dedicated requests still waiting are dropped: their appends see `Closed` or `Failed`.
            preparer.join();
        }
    }
}

#[cfg(all(test, feature = "fault-injection"))]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::mpsc::sync_channel;

    use crate::clock::JournalClock;
    use crate::env::TestEnv;
    use crate::preparer::Ids;
    use crate::state::{CheckpointReq, ReapBook, WriterHandle};
    use crate::storage::{OpenMode, SimOp};

    const SIZE: u64 = 1 << 20;

    fn new_shared(env: &Env) -> Arc<Shared> {
        let shared = Shared::new(Arc::new(JournalClock::new(env.clock.clone(), 0)), ReapBook::default());
        shared.visible.send_replace(Visible { last: None, segment_id: 1, end_offset: 0 });
        shared
    }

    #[test]
    fn writer_replies_noroom_when_tail_used() {
        let (test_env, sim, _clock) = TestEnv::sim(3);
        let env = Env::from(&test_env);
        let main = Path::new("/j/main");
        env.storage.create_dir(Path::new("/j")).unwrap();
        env.storage.create_dir(main).unwrap();
        // The active segment: every byte before the reserved tail holds data.
        let file = env.storage.open(&main.join(segment_name(1)), OpenMode::CreateNew).unwrap();
        file.write_all_at(&vec![0; SIZE as usize], 0).unwrap();
        let end = SIZE - RESERVED_TAIL;
        // No spare can be made.
        sim.fail_while(SimOp::Create, "main/", std::io::ErrorKind::StorageFull);
        let shared = new_shared(&env);
        lock(&shared.book).files.push(DirtyFile {
            kind: SegmentKind::Main,
            id: 1,
            file: file.clone(),
            written: end,
            synced: end,
            active: true,
        });
        let on_failure: Arc<dyn Fn(FailCause) + Send + Sync> = Arc::new(|c| panic!("preparer failed: {c}"));
        let preparer = Arc::new(Preparer::start(
            &env,
            main,
            SegmentKind::Main,
            7,
            Ids::Local(2),
            SIZE,
            1,
            on_failure,
            crate::options::Prefill::Background,
            Vec::new(),
        ));
        let (handle, inbox) = WriterHandle::new();
        let setup = WriterSetup {
            inbox,
            main_preparer: preparer,
            admission: Arc::new(tokio::sync::Semaphore::new(1 << 20)),
            reap_preparer: None,
            main_dir: main.to_path_buf(),
            reap_dir: Path::new("/j/reap").to_path_buf(),
            reap_ttl: Duration::ZERO,
            reap_roll: Duration::ZERO,
            salt: 7,
            generation: 1,
            next_seq: 10,
            active: Spare { id: 1, file, size: SIZE },
            end_offset: end,
            certified: CheckpointState::default(),
            max_batch_bytes: 1 << 20,
            sync_trigger_bytes: 10 << 20,
        };
        let mut writer = Writer::new(shared.clone(), env.clone(), setup);
        let position = Some(Position::new(Generation::new(1), 9));
        let at = FrameAt { segment_id: 1, end_offset: end };
        let mut ask = || {
            let (tx, rx) = sync_channel(1);
            assert!(handle.internal(InternalReq::Checkpoint(CheckpointReq { position, at, close: false }, tx)));
            writer.serve_internal();
            rx.try_recv().expect("a reply")
        };
        // A revision 2 `Checkpoint` is 96 bytes. The reserve (192) is still shared by every internal frame here,
        // so two fit; gate 2 unit B keeps a part of it per kind.
        assert_eq!(ask(), InternalReply::Written(FrameAt { segment_id: 1, end_offset: end + 96 }));
        assert_eq!(ask(), InternalReply::Written(FrameAt { segment_id: 1, end_offset: end + 192 }));
        assert_eq!(ask(), InternalReply::NoRoom);
        assert!(shared.failed().is_none());
        assert_eq!(lock(&shared.book).files[0].written, end + 192);
        drop(writer);
        test_env.threads.wait_all_exited();
    }
}
