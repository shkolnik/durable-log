//! The writer thread (spec 6.2 and 6.3): admission order, seq assignment, observers, one positional write per file,
//! visible publish, replies, rollover and the internal slots.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::clock::Kick;
use crate::env::Env;
use crate::error::{Error, FailCause, Result};
use crate::failpoint::hit;
use crate::format::frame::{
    CHECKPOINT_LEN, CLOSE_MARK, CheckpointState, MainFrame, Payload, RESERVED_TAIL, ReapRef, Reaped, Trimmed,
    V1_RESERVED_TAIL, encode_main, encode_reap_body, frame_len,
};
use crate::format::header::{Activation, HEADER_LEN, HEADER_VERSION, SegmentHeader, SegmentKind};
use crate::format::names::segment_name;
use crate::journal::Class;
use crate::position::{Generation, Position};
use crate::preparer::{Dedicated, Preparer, ReadyWait, Spare, SpareError};
use crate::state::{
    CheckpointReq, DirtyFile, FrameAt, InternalReply, InternalReq, InternalSlots, Request, SegMeta, Shared, Visible,
    WriterInbox, WriterMsg,
};

/// The payload length of a `ReapRef` frame.
const REAP_REF_LEN: usize = 28;

/// The part of the reserve kept for each internal kind (spec 5.2): a `Checkpoint`, a `Reaped` and a `Trimmed`
/// frame.
const RESERVE_CHECKPOINT: u64 = frame_len(CHECKPOINT_LEN) as u64;
const RESERVE_REAPED: u64 = frame_len(16) as u64;
const RESERVE_TRIMMED: u64 = frame_len(16) as u64;
const _: () = assert!(RESERVE_CHECKPOINT + RESERVE_REAPED + RESERVE_TRIMMED == RESERVED_TAIL);
// Spec 5.2: in a segment v1 filled to its own limit, the 136 bytes left still hold a revision 2 `Checkpoint`.
const _: () = assert!(RESERVE_CHECKPOINT <= V1_RESERVED_TAIL);

/// The internal kinds that have a part of the reserve.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Part {
    Checkpoint,
    Reaped,
    Trimmed,
}

/// Which parts of the active segment's reserve are used. Reset on activation.
#[derive(Clone, Copy, Default, Debug)]
struct ReserveUse {
    checkpoint: bool,
    reaped: bool,
    trimmed: bool,
}

impl ReserveUse {
    fn slot(&mut self, part: Part) -> &mut bool {
        match part {
            Part::Checkpoint => &mut self.checkpoint,
            Part::Reaped => &mut self.reaped,
            Part::Trimmed => &mut self.trimmed,
        }
    }
}

/// A request whose frame is encoded into the pending write, with its position. `withdrawn`: its observer panicked,
/// so its frame is a `Withdrawn` frame and its reply is `ObserverPanicked` (spec 6.2 step 3).
struct Done {
    req: Request,
    position: Position,
    withdrawn: bool,
}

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
    /// The reserve parts of the active segment that internal frames used.
    reserve: ReserveUse,
    /// The close request was served, with or without its mark: later internal requests get `Closed` (spec 12).
    close_served: bool,
    /// The highest `through` of a `Trimmed` frame written, or the recovered floor (spec 10). Every `Checkpoint` and
    /// opening frame carries it.
    trimmed_through: u64,
    /// The batch in hand: requests not yet encoded. Kept here, not on the stack, so that on a panic `Drop` fails the
    /// journal before they are answered or dropped.
    batch: VecDeque<Request>,
    /// Requests encoded into the pending write and not yet answered.
    done: VecDeque<Done>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Writer {
    pub(crate) fn new(shared: Arc<Shared>, env: Env, setup: WriterSetup) -> Writer {
        let WriterInbox { rx, slots, kick } = setup.inbox;
        // An open leaves its frame in the data area, so the reserve is free. A segment whose frames already run past
        // the data area (v1 kept a smaller reserve) is treated as having none left: an internal frame then goes into
        // the next segment, or there is no room (spec 5.2).
        let reserve = if setup.end_offset > setup.active.size.saturating_sub(RESERVED_TAIL) {
            ReserveUse { checkpoint: true, reaped: true, trimmed: true }
        } else {
            ReserveUse::default()
        };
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
            reserve,
            close_served: false,
            trimmed_through: setup.certified.trimmed_through,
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
        slots.checkpoint.is_none() && slots.reaped.is_none() && slots.trimmed.is_none()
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
                // Before the call: the observer may hand its position to a barrier at once. It stays issued even if
                // the observer panics.
                self.shared.offered.fetch_max(position.seq(), Ordering::SeqCst);
                if catch_unwind(AssertUnwindSafe(|| observer(position))).is_err() {
                    // R9 (spec 6.2 step 3): the position is burned. A `Withdrawn` frame takes it in place of the
                    // record, and the next request gets the next seq. No reap body is written; a dedicated segment
                    // is deleted as it drops. The frame fits: room was made for the record's frame, which is at
                    // least as long.
                    self.next_seq += 1;
                    let Some(mut req) = self.batch.pop_front() else { break };
                    drop(req.dedicated.take());
                    let frame =
                        MainFrame { generation: self.generation, seq: position.seq(), payload: Payload::Withdrawn };
                    encode_main(self.salt, &frame, &mut buf);
                    self.done.push_back(Done { req, position, withdrawn: true });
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
                        self.done.push_back(Done { req, position, withdrawn: false });
                        self.refuse_done();
                        self.refuse_batch(Writer::failed_error);
                        return;
                    };
                    Payload::ReapRef(ReapRef { reap_id, offset, len: body_len as u32, expiry })
                }
            };
            let frame = MainFrame { generation: self.generation, seq: position.seq(), payload };
            encode_main(self.salt, &frame, &mut buf);
            self.done.push_back(Done { req, position, withdrawn: false });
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
        while let Some(Done { req, .. }) = self.done.pop_front() {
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
        // The last frame that took a position: a `Withdrawn` frame is published like a record (spec 6.2 step 3).
        let Some(last) = self.done.back().map(|d| d.position) else {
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
        let appended = self.done.iter().filter(|d| !d.withdrawn).count() as u64;
        self.shared.counters.appends.fetch_add(appended, Ordering::Relaxed);
        if let Err(e) = hit(&self.env.failpoints, "writer.before_reply") {
            self.fail_io("before reply", self.active_path(), e);
            self.refuse_done();
            return false;
        }
        while let Some(Done { req, position, withdrawn }) = self.done.pop_front() {
            let result = if withdrawn { Err(Error::ObserverPanicked { position }) } else { Ok(position) };
            self.finish(req, result);
        }
        true
    }

    /// After a failed write: every request in `done` gets the journal's failure.
    fn refuse_done(&mut self) {
        self.reap_buf.clear();
        while let Some(Done { req, .. }) = self.done.pop_front() {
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

    /// Serves the priority slots (spec 6.1): at most one `Checkpoint`, one `Reaped` and one `Trimmed` request. In the
    /// call that serves the close request, the waiting `Reaped` and `Trimmed` requests are served first and the close
    /// mark is written last (spec 12). From then on every internal request is answered `Closed` and nothing is
    /// written.
    pub(crate) fn serve_internal(&mut self) {
        let checkpoint = lock(&self.slots).checkpoint.take();
        if self.close_served {
            for req in [checkpoint, self.take_reaped(), self.take_trimmed()].into_iter().flatten() {
                let (InternalReq::Checkpoint(_, tx) | InternalReq::Reaped(_, tx) | InternalReq::Trimmed(_, tx)) = req;
                let _ = tx.send(InternalReply::Closed);
            }
            return;
        }
        let Some(InternalReq::Checkpoint(req, tx)) = checkpoint else {
            self.serve_retention();
            return;
        };
        if req.close {
            self.serve_close(req, tx);
            return;
        }
        let state = self.checkpoint_state(req);
        // `None`: the journal failed; dropping `tx` tells the requester.
        if let Some(reply) = self.write_internal(Part::Checkpoint, Payload::Checkpoint(state), Some(state), 0) {
            let _ = tx.send(reply);
        }
        self.serve_retention();
    }

    /// Serves a waiting `Reaped` request, then a waiting `Trimmed` request.
    fn serve_retention(&mut self) {
        if let Some(InternalReq::Reaped(through, tx)) = self.take_reaped() {
            self.serve_reaped(through, tx);
        }
        if let Some(InternalReq::Trimmed(through, tx)) = self.take_trimmed() {
            self.serve_trimmed(through, tx);
        }
    }

    fn take_reaped(&self) -> Option<InternalReq> {
        lock(&self.slots).reaped.take()
    }

    fn take_trimmed(&self) -> Option<InternalReq> {
        lock(&self.slots).trimmed.take()
    }

    /// Spec 10: `through` is clamped below the active segment and below the segment that holds the certified end
    /// offset, so nothing that is not certified durable is dropped. A request that covers nothing new once clamped
    /// gets `Unchanged`. The trim reads the clamped value from `Shared::trim_written` once it has the reply. That is
    /// safe because the trim gate serializes trims: no other trim's request can store a value in between. Carrying
    /// the value in `InternalReply::Written` instead would change the variant the reaper shares (gate 3 review,
    /// left as is).
    fn serve_trimmed(&mut self, through: u64, tx: SyncSender<InternalReply>) {
        let limit = self.active.id.min(self.certified.segment_id).saturating_sub(1);
        let through = through.min(limit);
        if through <= self.trimmed_through {
            let _ = tx.send(InternalReply::Unchanged);
            return;
        }
        let payload = Payload::Trimmed(Trimmed { through, clock_reading: self.shared.journal_clock.now_wall() });
        // `None`: the journal failed; dropping `tx` tells the requester.
        let Some(reply) = self.write_internal(Part::Trimmed, payload, None, 0) else { return };
        if matches!(reply, InternalReply::Written(_)) {
            // After the write: an opening frame written by a rollover inside it still carries the old floor.
            self.trimmed_through = through;
            self.shared.trim_written.store(through, Ordering::SeqCst);
        }
        let _ = tx.send(reply);
    }

    /// The `Checkpoint` state for a request: its captured prefix, the reap book and the journal clock.
    fn checkpoint_state(&self, req: CheckpointReq) -> CheckpointState {
        CheckpointState {
            certified_generation: req.position.map_or(0, |p| p.generation().get()),
            certified_seq: req.position.map_or(0, |p| p.seq()),
            segment_id: req.at.segment_id,
            end_offset: req.at.end_offset,
            clock_reading: self.shared.journal_clock.now_wall(),
            ..self.reap_state(self.certified)
        }
    }

    fn serve_reaped(&mut self, through: u64, tx: SyncSender<InternalReply>) {
        // Spec 9: never cover a segment a body may still go into.
        let now = self.shared.journal_clock.now_wall();
        let (through, current) = {
            let reap = lock(&self.shared.reap);
            (through.min(reap.reap_limit(now)), reap.reaped_through)
        };
        if through <= current {
            let _ = tx.send(InternalReply::Unchanged);
        } else if let Some(reply) =
            self.write_internal(Part::Reaped, Payload::Reaped(Reaped { through, clock_reading: now }), None, 0)
        {
            if matches!(reply, InternalReply::Written(_)) {
                self.reaped(through);
            }
            let _ = tx.send(reply);
        }
    }

    /// The close request (spec 12): the final sync's `Checkpoint`, marked as the close. Waiting `Reaped` and
    /// `Trimmed` requests go first; the mark is the last frame this run writes. With neither room nor a ready spare,
    /// the writer waits for a short segment (spec 5.2); a full disk leaves the close without its mark. Either way the
    /// close request counts as served.
    fn serve_close(&mut self, req: CheckpointReq, tx: SyncSender<InternalReply>) {
        self.close_served = true;
        let answered = self.write_close(req, tx);
        self.shared.close_served.store(true, Ordering::SeqCst);
        if answered && let Err(e) = hit(&self.env.failpoints, "close.after_mark") {
            self.fail_io("after the close mark", self.active_path(), e);
        }
    }

    /// The body of `serve_close`. False if the journal failed and `tx` was dropped unanswered.
    fn write_close(&mut self, req: CheckpointReq, tx: SyncSender<InternalReply>) -> bool {
        if let Err(e) = hit(&self.env.failpoints, "close.before_mark") {
            self.fail_io("before the close mark", self.active_path(), e);
            return false;
        }
        self.serve_retention();
        // From here a preparer or reaper failure no longer fails the journal (spec 12); one that came before stops
        // the mark.
        if !self.shared.commit_to_close_mark() {
            return false;
        }
        let state = self.checkpoint_state(req);
        let Some(reply) = self.write_close_mark(state) else { return false };
        let _ = tx.send(reply);
        true
    }

    /// Writes the close mark: in the placement order of every internal frame, then, with no room, into a short
    /// segment made for it. `NoRoom` when the disk has no room for one; `None` if the journal failed.
    fn write_close_mark(&mut self, state: CheckpointState) -> Option<InternalReply> {
        let payload = Payload::Checkpoint(state);
        match self.write_internal(Part::Checkpoint, payload, Some(state), CLOSE_MARK)? {
            InternalReply::NoRoom => {}
            reply => return Some(reply),
        }
        // `close` is not on the append path, so it can wait for the fill of a short segment. The sync thread waits
        // for this reply and the waiting `Reaped` and `Trimmed` requests were served above; one that comes now gets
        // `Closed` after the mark.
        let short = match self.preparer.request_short().recv() {
            Ok(Ok(short)) => short,
            Ok(Err(SpareError::DiskFull)) => return Some(InternalReply::NoRoom),
            // `Io` comes only from `make_short`, never from the preparer thread.
            Ok(Err(SpareError::Stopped | SpareError::Io(..))) | Err(_) => {
                // The preparer reported its failure before stopping, after the commit to the mark: that failure is
                // the cause. The fallback only covers a stop with none.
                self.shared.fail_after_commit(FailCause {
                    what: "a preparer stopped".into(),
                    path: None,
                    source: None,
                });
                return None;
            }
        };
        // A full spare may have become ready during the wait, with a lower id than the short segment. The lower id
        // is activated: a spare left below an activated segment would end the next open's walk before it. The other
        // file stays as a valid spare after the active segment. A full spare taken here with a higher id is dropped
        // from memory only: the close mark is the last frame of the run, so nothing could use it, and its file stays
        // on disk for the next clean open, which keeps it (C6) when its id follows E's segment and unlinks it
        // otherwise. Dropping it is what leaving it in the preparer's queue would do at close.
        let next = match self.preparer.try_take() {
            Some(full) if full.id < short.id => full,
            _ => short,
        };
        self.certified = state;
        self.activate(next).ok()?;
        // The new segment's data area holds the mark, behind its opening `Checkpoint`.
        self.write_internal(Part::Checkpoint, payload, Some(state), CLOSE_MARK)
    }

    /// `state` with the reap book's `reaped_through` and `next_reap_id`, and the trim floor (spec 10).
    fn reap_state(&self, state: CheckpointState) -> CheckpointState {
        let reap = lock(&self.shared.reap);
        CheckpointState {
            reaped_through: reap.reaped_through,
            next_reap_id: reap.next_id,
            trimmed_through: self.trimmed_through,
            ..state
        }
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

    /// Writes an internal frame where spec 5.2 puts it, in this order: the data area of the active segment; else
    /// the next segment if a spare is ready (the writer rolls over, the new segment gets its opening `Checkpoint`,
    /// and this frame follows it); else the reserve part kept for its kind, if it is free and the frame fits before
    /// the end of the file; else `NoRoom` (spec 5.4). The writer keeps `RESERVED_TAIL` free of data in every segment,
    /// whatever its header version. `None` if the journal failed. `seq` is 0, or `CLOSE_MARK` for the close mark.
    fn write_internal(
        &mut self,
        part: Part,
        payload: Payload<'_>,
        checkpoint: Option<CheckpointState>,
        seq: u64,
    ) -> Option<InternalReply> {
        if self.shared.failed().is_some() {
            return None;
        }
        let mut buf = Vec::new();
        encode_main(self.salt, &MainFrame { generation: self.generation, seq, payload }, &mut buf);
        let len = buf.len() as u64;
        if self.end + len > self.active.size.saturating_sub(RESERVED_TAIL) {
            let spare = if self.waiting_for_spare { None } else { self.preparer.try_take() };
            if let Some(spare) = spare {
                if let Some(state) = checkpoint {
                    self.certified = state;
                }
                if self.activate(spare).is_err() {
                    return None;
                }
                debug_assert!(
                    self.end + len <= self.active.size - RESERVED_TAIL,
                    "an internal frame fits a new segment"
                );
            } else if !*self.reserve.slot(part) && self.end + len <= self.active.size {
                *self.reserve.slot(part) = true;
            } else {
                return Some(InternalReply::NoRoom);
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
    ///
    /// The first `wait_ready` returns at once (the kick is set before it), so the preparer sees the need before the
    /// writer blocks: with `Prefill::Explicit` that call registers a fill. `writer.before_spare_wait` is hit after
    /// it found nothing ready, before the first blocking wait. The time waited goes to `spare_wait_nanos`.
    fn wait_for_spare(&mut self, preparer: &Preparer) -> std::result::Result<Spare, Roll> {
        self.shared.counters.spare_waits.fetch_add(1, Ordering::Relaxed);
        let started = self.env.clock.now();
        self.waiting_for_spare = true;
        self.kick.kick();
        let mut first = true;
        let result = loop {
            match preparer.wait_ready(&self.kick) {
                ReadyWait::Ready => {
                    if let Some(spare) = preparer.try_take() {
                        break Ok(spare);
                    }
                }
                ReadyWait::Kicked => {
                    if std::mem::take(&mut first)
                        && let Err(e) = hit(&self.env.failpoints, "writer.before_spare_wait")
                    {
                        self.fail_io("before the spare wait", self.active_path(), e);
                        break Err(Roll::Failed);
                    }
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
        let waited = u64::try_from(self.env.clock.now().saturating_sub(started).as_nanos()).unwrap_or(u64::MAX);
        self.shared.counters.spare_wait_nanos.fetch_add(waited, Ordering::Relaxed);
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
                // The header's activated-at: what `trim_older_than` compares (spec 10).
                activated_at: now,
            });
            *catalog = Arc::new(next);
        }
        self.active = spare;
        self.end = end;
        self.reserve = ReserveUse::default();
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
            (slots.checkpoint.take(), slots.reaped.take(), slots.trimmed.take())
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
    use std::time::Instant;

    use crate::clock::JournalClock;
    use crate::env::TestEnv;
    use crate::preparer::Ids;
    use crate::state::{CheckpointReq, ReapBook, WriterHandle};
    use crate::storage::{OpenMode, SimOp, SimStorage};
    use crate::testing::{ScannedFrame, ScannedKind, scan_main};

    const SIZE: u64 = 1 << 20;
    const SALT: u64 = 7;
    const HANG: Duration = Duration::from_secs(60);
    /// Frame lengths of revision 2.
    const CHECKPOINT: u64 = 96;
    const REAPED: u64 = 48;
    const TRIMMED: u64 = 48;

    fn new_shared(env: &Env) -> Arc<Shared> {
        let shared = Shared::new(Arc::new(JournalClock::new(env.clock.clone(), 0)), ReapBook::default());
        shared.visible.send_replace(Visible { last: None, segment_id: 1, end_offset: 0 });
        // Reap ids up to 4 may be covered by a `Reaped` frame.
        lock(&shared.reap).next_id = 5;
        shared
    }

    /// A writer on segment 1 of `/j`, written up to `end`, with a main preparer for 1 MiB spares.
    struct Rig {
        test_env: TestEnv,
        sim: Arc<SimStorage>,
        shared: Arc<Shared>,
        handle: WriterHandle,
        preparer: Arc<Preparer>,
        writer: Option<Writer>,
    }

    /// Segment 1 holds an activated header and one `Record` frame that ends at `end`. With `spare`, the preparer
    /// has a spare ready before this returns; without, the disk has no room for one.
    fn rig(seed: u64, end: u64, spare: bool) -> Rig {
        rig_at(seed, 1, end, spare)
    }

    /// `rig` with segment `id` as the active segment.
    fn rig_at(seed: u64, id: u64, end: u64, spare: bool) -> Rig {
        let (test_env, sim, _clock) = TestEnv::sim(seed);
        let env = Env::from(&test_env);
        let main = Path::new("/j/main");
        env.storage.create_dir(Path::new("/j")).unwrap();
        env.storage.create_dir(main).unwrap();
        // `scan_main` reads the salt at offset 16 of `generations`.
        let mut generations = vec![0u8; 64];
        generations[16..24].copy_from_slice(&SALT.to_le_bytes());
        env.storage
            .open(Path::new("/j/generations"), OpenMode::CreateNew)
            .unwrap()
            .write_all_at(&generations, 0)
            .unwrap();
        let file = env.storage.open(&main.join(segment_name(id)), OpenMode::CreateNew).unwrap();
        let mut bytes = vec![0u8; SIZE as usize];
        let activation = Activation { generation: 1, first_seq: 1, activated_at: 0, expires_at: 0 };
        let header = SegmentHeader {
            version: HEADER_VERSION,
            kind: SegmentKind::Main,
            id,
            salt: SALT,
            activation: Some(activation),
        };
        bytes[..HEADER_LEN as usize].copy_from_slice(&header.encode());
        let record = vec![1u8; (end - HEADER_LEN) as usize - 28];
        let mut frame = Vec::new();
        encode_main(SALT, &MainFrame { generation: 1, seq: 9, payload: Payload::Record(&record) }, &mut frame);
        assert_eq!(HEADER_LEN + frame.len() as u64, end);
        bytes[HEADER_LEN as usize..end as usize].copy_from_slice(&frame);
        file.write_all_at(&bytes, 0).unwrap();
        rig_on(test_env, sim, SALT, Spare { id, file, size: SIZE }, end, spare)
    }

    /// A writer on `active`, whose frames end at `end`, on a disk that holds `/j` already.
    fn rig_on(test_env: TestEnv, sim: Arc<SimStorage>, salt: u64, active: Spare, end: u64, spare: bool) -> Rig {
        let env = Env::from(&test_env);
        let main = Path::new("/j/main");
        if !spare {
            sim.fail_while(SimOp::Create, "main/", std::io::ErrorKind::StorageFull);
        }
        let shared = new_shared(&env);
        lock(&shared.book).files.push(DirtyFile {
            kind: SegmentKind::Main,
            id: active.id,
            file: active.file.clone(),
            written: end,
            synced: end,
            active: true,
        });
        let on_failure: Arc<dyn Fn(FailCause) + Send + Sync> = Arc::new(|c| panic!("preparer failed: {c}"));
        let preparer = Arc::new(Preparer::start(
            &env,
            main,
            SegmentKind::Main,
            salt,
            Ids::Local(active.id + 1),
            SIZE,
            1,
            on_failure,
            crate::options::Prefill::Background,
            Vec::new(),
        ));
        let deadline = Instant::now() + HANG;
        while preparer.ready_count() == 0 && spare {
            assert!(Instant::now() < deadline, "the spare never got ready");
            std::thread::yield_now();
        }
        let (handle, inbox) = WriterHandle::new();
        let setup = WriterSetup {
            inbox,
            main_preparer: preparer.clone(),
            admission: Arc::new(tokio::sync::Semaphore::new(1 << 20)),
            reap_preparer: None,
            main_dir: main.to_path_buf(),
            reap_dir: Path::new("/j/reap").to_path_buf(),
            reap_ttl: Duration::ZERO,
            reap_roll: Duration::ZERO,
            salt,
            generation: 1,
            next_seq: 10,
            active,
            end_offset: end,
            certified: CheckpointState::default(),
            max_batch_bytes: 1 << 20,
            sync_trigger_bytes: 10 << 20,
        };
        let writer = Writer::new(shared.clone(), env, setup);
        Rig { test_env, sim, shared, handle, preparer, writer: Some(writer) }
    }

    impl Rig {
        fn serve(&mut self, req: InternalReq, rx: std::sync::mpsc::Receiver<InternalReply>) -> InternalReply {
            assert!(self.handle.internal(req));
            self.writer.as_mut().unwrap().serve_internal();
            rx.try_recv().expect("a reply")
        }

        fn checkpoint(&mut self, close: bool) -> InternalReply {
            let position = Some(Position::new(Generation::new(1), 9));
            let at = FrameAt { segment_id: 1, end_offset: 0 };
            let (tx, rx) = sync_channel(1);
            self.serve(InternalReq::Checkpoint(CheckpointReq { position, at, close }, tx), rx)
        }

        fn reaped(&mut self, through: u64) -> InternalReply {
            let (tx, rx) = sync_channel(1);
            self.serve(InternalReq::Reaped(through, tx), rx)
        }

        fn trimmed(&mut self, through: u64) -> InternalReply {
            let (tx, rx) = sync_channel(1);
            self.serve(InternalReq::Trimmed(through, tx), rx)
        }

        fn frames(&self) -> Vec<ScannedFrame> {
            scan_main(&*self.sim, Path::new("/j")).unwrap()
        }

        fn written(&self) -> u64 {
            lock(&self.shared.book).files.iter().find(|f| f.active).map(|f| f.written).unwrap()
        }

        fn finish(mut self) {
            assert!(self.shared.failed().is_none(), "{:?}", self.shared.failed());
            drop(self.writer.take());
            self.test_env.threads.wait_all_exited();
        }
    }

    fn written(segment_id: u64, end_offset: u64) -> InternalReply {
        InternalReply::Written(FrameAt { segment_id, end_offset })
    }

    /// Each internal kind has its own part of the reserve (spec 5.2): one `Checkpoint` and one `Reaped` fit after a
    /// full data area, a second of either kind does not.
    #[test]
    fn writer_replies_noroom_when_tail_used() {
        let end = SIZE - RESERVED_TAIL;
        let mut rig = rig(3, end, false);
        assert_eq!(rig.checkpoint(false), written(1, end + CHECKPOINT));
        assert_eq!(rig.checkpoint(false), InternalReply::NoRoom, "the Checkpoint part is used");
        assert_eq!(rig.reaped(3), written(1, end + CHECKPOINT + REAPED));
        assert_eq!(rig.reaped(4), InternalReply::NoRoom, "the Reaped part is used");
        assert_eq!(rig.written(), end + CHECKPOINT + REAPED);
        // The `Trimmed` part (gate 3) is still free.
        assert_eq!(SIZE - rig.written(), 48);
        rig.finish();
    }

    /// Spec 5.2: data area; else the next segment behind its opening `Checkpoint`; else the reserve; else `NoRoom`.
    #[test]
    fn internal_frames_follow_the_placement_order() {
        let data_end = SIZE - RESERVED_TAIL;
        // Room in the data area: there, even with a spare ready.
        let mut rig1 = rig(4, data_end - CHECKPOINT, true);
        assert_eq!(rig1.checkpoint(false), written(1, data_end));
        assert_eq!(rig1.preparer.ready_count(), 1, "the spare was taken");
        rig1.finish();

        // The data area is full and a spare is ready: the next segment, behind its opening `Checkpoint`. The reserve
        // of segment 1 stays zero.
        let mut rig2 = rig(5, data_end - 8, true);
        assert_eq!(rig2.checkpoint(false), written(2, HEADER_LEN + 2 * CHECKPOINT));
        let seg2: Vec<(u64, ScannedKind, u64)> =
            rig2.frames().iter().filter(|f| f.segment == 2).map(|f| (f.offset, f.kind, f.seq)).collect();
        assert_eq!(
            seg2,
            vec![(HEADER_LEN, ScannedKind::Checkpoint, 0), (HEADER_LEN + CHECKPOINT, ScannedKind::Checkpoint, 0)]
        );
        let seg1 = rig2.sim.read_cache(&Path::new("/j/main").join(segment_name(1))).unwrap();
        assert!(seg1[(data_end - 8) as usize..].iter().all(|&b| b == 0), "segment 1 was written after its data");
        rig2.finish();

        // The data area is full and no spare is ready: the reserve. Its `Checkpoint` part used: no room.
        let mut rig3 = rig(6, data_end - 8, false);
        assert_eq!(rig3.checkpoint(false), written(1, data_end - 8 + CHECKPOINT));
        assert_eq!(rig3.checkpoint(false), InternalReply::NoRoom);
        assert!(rig3.frames().iter().all(|f| f.segment == 1));
        rig3.finish();
    }

    /// Fixture `full-segment`: v1 filled segment 1 to its own limit and wrote its close mark into its reserve, 48
    /// bytes before the end. Past the data area, the writer treats the reserve as used: with a spare an internal
    /// frame goes into the next segment, without one there is no room. Nothing is written into segment 1.
    #[test]
    fn v1_full_segment_after_upgrade_defers_internal_frames() {
        let fixture: &[u8] = include_bytes!("../tests/fixtures/v1/full-segment.dlogfix");
        let seg1 = Path::new("/j/main").join(segment_name(1));
        let end = SIZE - 48;
        let setup = |seed: u64| {
            let sim = crate::testing::load_fixture(fixture);
            let (env, _, _) = TestEnv::sim(seed);
            let test_env = TestEnv { storage: sim.session(), ..env };
            // The fixture's salt is the one `scan_main` reads from its `generations` file.
            let frames = scan_main(&*sim, Path::new("/j")).unwrap();
            let last = frames.last().unwrap();
            assert_eq!(
                (last.segment, last.offset, last.kind, last.seq),
                (1, SIZE - V1_RESERVED_TAIL, ScannedKind::Checkpoint, 1)
            );
            assert_eq!(last.offset + 88, end);
            let file = test_env.storage.open(&seg1, OpenMode::ReadWrite).unwrap();
            let salt =
                u64::from_le_bytes(sim.read_cache(Path::new("/j/generations")).unwrap()[16..24].try_into().unwrap());
            (test_env, sim, Spare { id: 1, file, size: SIZE }, salt)
        };

        // A spare is ready: the `Reaped` frame lands in segment 2, behind its opening `Checkpoint`.
        let (test_env, sim, active, salt) = setup(7);
        let before = sim.read_cache(&seg1).unwrap();
        let mut rig = rig_on(test_env, sim, salt, active, end, true);
        assert_eq!(rig.reaped(3), written(2, HEADER_LEN + CHECKPOINT + REAPED));
        let seg2: Vec<(u64, ScannedKind)> =
            rig.frames().iter().filter(|f| f.segment == 2).map(|f| (f.offset, f.kind)).collect();
        assert_eq!(seg2, vec![(HEADER_LEN, ScannedKind::Checkpoint), (HEADER_LEN + CHECKPOINT, ScannedKind::Reaped)]);
        assert_eq!(rig.sim.read_cache(&seg1).unwrap(), before, "segment 1 changed");
        assert_frames_in_bounds(&rig.frames());
        rig.finish();

        // No spare: the `Checkpoint` and the `Reaped` frame get `NoRoom` (the sync thread counts a skipped
        // `Checkpoint`, the reaper tries again at its next pass).
        let (test_env, sim, active, salt) = setup(8);
        let mut rig = rig_on(test_env, sim, salt, active, end, false);
        assert_eq!(rig.checkpoint(false), InternalReply::NoRoom);
        assert_eq!(rig.reaped(3), InternalReply::NoRoom);
        assert_eq!(rig.reaped(3), InternalReply::NoRoom, "the reaper's retry");
        assert_eq!(rig.sim.read_cache(&seg1).unwrap(), before, "segment 1 changed");
        // The close finds no room and no short segment can be made: no mark (needs `request_short`, unit C).
        assert_eq!(rig.checkpoint(true), InternalReply::NoRoom);
        assert_eq!(rig.reaped(3), InternalReply::Closed);
        assert_eq!(rig.sim.read_cache(&seg1).unwrap(), before, "segment 1 changed");
        assert!(rig.frames().iter().all(|f| f.segment == 1), "a segment was made");
        rig.finish();

        // The trim part (gate 3). Segment 2 is filled as v1 filled segment 1 above, and holds the certified end
        // offset, so segment 1 may be trimmed. With a spare the `Trimmed` frame lands in segment 3, behind its
        // opening `Checkpoint`, which still carries the old floor.
        let seg2 = Path::new("/j/main").join(segment_name(2));
        let mut rig = rig_at(9, 2, end, true);
        rig.writer.as_mut().unwrap().certified.segment_id = 2;
        let before = rig.sim.read_cache(&seg2).unwrap();
        assert_eq!(rig.trimmed(1), written(3, HEADER_LEN + CHECKPOINT + TRIMMED));
        let seg3: Vec<(u64, ScannedKind)> =
            rig.frames().iter().filter(|f| f.segment == 3).map(|f| (f.offset, f.kind)).collect();
        assert_eq!(seg3, vec![(HEADER_LEN, ScannedKind::Checkpoint), (HEADER_LEN + CHECKPOINT, ScannedKind::Trimmed)]);
        let opening = &rig.frames().into_iter().find(|f| f.segment == 3).unwrap().payload;
        assert_eq!(u64::from_le_bytes(opening[56..64].try_into().unwrap()), 0, "trimmed_through in the opening frame");
        assert_eq!(rig.sim.read_cache(&seg2).unwrap(), before, "segment 2 changed");
        assert_eq!(rig.shared.trim_written.load(Ordering::SeqCst), 1);
        // Every later `Checkpoint` carries the floor.
        assert_eq!(rig.checkpoint(false), written(3, HEADER_LEN + 2 * CHECKPOINT + TRIMMED));
        let last = rig.frames().pop().unwrap();
        assert_eq!(u64::from_le_bytes(last.payload[56..64].try_into().unwrap()), 1, "trimmed_through");
        rig.finish();

        // No spare: no room, and the trim is `NoSpace`.
        let mut rig = rig_at(10, 2, end, false);
        rig.writer.as_mut().unwrap().certified.segment_id = 2;
        let before = rig.sim.read_cache(&seg2).unwrap();
        assert_eq!(rig.trimmed(1), InternalReply::NoRoom);
        assert_eq!(rig.sim.read_cache(&seg2).unwrap(), before, "segment 2 changed");
        assert_eq!(rig.shared.trim_written.load(Ordering::SeqCst), 0);
        rig.finish();
    }

    /// Spec 10: the writer clamps `through` below the active segment and below the segment that holds the certified
    /// end offset; a request that covers nothing new is `Unchanged` and writes nothing.
    #[test]
    fn writer_clamps_trimmed_through() {
        let mut rig = rig_at(11, 5, 4096, false);
        rig.writer.as_mut().unwrap().certified.segment_id = 3;
        assert_eq!(rig.trimmed(9), written(5, 4096 + TRIMMED));
        assert_eq!(rig.shared.trim_written.load(Ordering::SeqCst), 2, "clamped below the certified segment");
        assert_eq!(rig.trimmed(2), InternalReply::Unchanged);
        rig.writer.as_mut().unwrap().certified.segment_id = 5;
        assert_eq!(rig.trimmed(9), written(5, 4096 + 2 * TRIMMED));
        assert_eq!(rig.shared.trim_written.load(Ordering::SeqCst), 4, "clamped below the active segment");
        assert_eq!(rig.trimmed(9), InternalReply::Unchanged);
        assert_eq!(rig.written(), 4096 + 2 * TRIMMED);
        rig.finish();
    }

    /// Frames of this build lie inside their segment's data area or reserve, never across the end of the file.
    fn assert_frames_in_bounds(frames: &[ScannedFrame]) {
        for f in frames.iter().filter(|f| f.segment > 1) {
            assert!(f.offset + frame_len(f.payload.len()) as u64 <= SIZE - RESERVED_TAIL, "{f:?}");
        }
    }
}
