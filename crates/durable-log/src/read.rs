//! Reads (spec 10): batches from a position onward, the handle cache and the sparse index.
//!
//! A read loads the visible state first, then the catalog, so the catalog covers everything visible. Segments below
//! the visible segment are sealed: their frames run to a zero head, and the next segment's first seq continues
//! them. In the visible segment a read never parses past the visible end offset, so a frame being written cannot
//! look like corruption, and a record on file but not yet visible is never returned.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::error::{CorruptDetail, Error, Result};
use crate::failpoint::hit;
use crate::format::frame::{
    FRAME_HEAD, FrameKind, HeadParse, Payload, PayloadParse, ReapRef, check_frame, decode_payload, parse_head,
};
use crate::format::generations::PosClass;
use crate::format::header::{HEADER_LEN, SegmentKind};
use crate::format::names::{MAIN_DIR, REAP_DIR, segment_name};
use crate::journal::{Class, Inner, Journal};
use crate::options::Options;
use crate::position::{Generation, Position};
use crate::state::SegMeta;
use crate::storage::{OpenMode, StorageFile};

/// Where a read starts.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[non_exhaustive]
pub enum Start {
    /// The oldest record in the journal: after a trim, the first kept one.
    Beginning,
    /// The record at this position, then the ones after it. An error if the position was lost, trimmed or never
    /// issued.
    At(Position),
    /// The records after this position. An error like `At`, except that the position just below the trim floor
    /// reads on.
    After(Position),
    /// The first record at or after this position in journal order; a position that was lost, trimmed or never
    /// issued is not an error (spec 10).
    ///
    /// The cursor for "continue from here" when the consumer does not need to notice loss: store the last position
    /// handled, and resume with the position after it (`Position::from_parts(g, s + 1)`). A position beyond the end
    /// gives an empty batch, and a follower waits there. A consumer that must notice a lost or trimmed position uses
    /// `At` or `After`, or compares the generation of the first record it gets with the one it stored.
    AtOrAfter(Position),
}

/// Caps on one batch. A batch holds at least one record when any is visible past its start, even if that record
/// alone is larger than `max_bytes`; a `max_records` of 0 counts as 1.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Limits {
    /// The number of records.
    pub max_records: usize,
    /// The sum of the records' byte lengths.
    pub max_bytes: usize,
}

impl Default for Limits {
    /// 1,000 records, 4 MiB.
    fn default() -> Self {
        Limits { max_records: 1000, max_bytes: 4 << 20 }
    }
}

/// Records read, oldest first, and where to continue.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Batch {
    /// The records, in position order.
    pub records: Vec<Record>,
    /// `After` the last record the batch passed, returned or skipped (an expired or reaped reapable record, or a
    /// position an observer panic burned); the start itself when it passed none.
    pub next: Start,
}

/// One record as read.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Record {
    /// Where the record sits in the journal.
    pub position: Position,
    /// The class it was appended with.
    pub class: Class,
    /// The record as appended.
    pub bytes: Vec<u8>,
    /// Whether the record was certified durable when it was read.
    pub durable: bool,
}

impl Journal {
    /// Reads the visible records from `start` onward, up to `limits`.
    ///
    /// Blocking: it reads files (`pread`). Tokio callers wrap it in `tokio::task::spawn_blocking`, or use
    /// [`Journal::follow`]. It works also after the journal failed or closed: records already visible stay readable.
    ///
    /// Errors: `UnknownPosition` for a position this journal never issued; `PositionLost` for one lost in a crash;
    /// `Trimmed` when `At(p)` or `After(p)` would start below the trim floor (`After` the position just below the
    /// first kept one reads on); `Corrupt` when the read meets damaged data (never a short or empty result instead);
    /// `Io`. `Start::AtOrAfter` gives no position error: it starts at the first record at or after its position, or
    /// at the first kept one, and a position beyond the end gives an empty batch whose `next` is the same start.
    /// `Start::Beginning` starts at the first kept record. A batch that a trim overtakes returns what it read
    /// through the handles it holds.
    pub fn read(&self, start: Start, limits: Limits) -> Result<Batch> {
        read_batch(&self.inner, &start, &limits)
    }

    /// The last visible record a read would return, if any. Blocking, like [`Journal::read`].
    ///
    /// An expired or reaped reapable record is skipped, as in every read: when the last visible record is one, this
    /// returns the last record before it that is not. `None` means no visible record is left to read. When the
    /// newest records are skipped, it walks back one segment at a time from the end, so its cost grows with that
    /// run of skipped records.
    pub fn latest(&self) -> Result<Option<Record>> {
        let Some(last) = self.inner.shared.visible.borrow().last else {
            return Ok(None);
        };
        let batch = read_batch(&self.inner, &Start::At(last), &Limits { max_records: 1, max_bytes: 0 })?;
        if let Some(record) = batch.records.into_iter().next() {
            return Ok(Some(record));
        }
        latest_unskipped(&self.inner)
    }
}

/// The last visible record that is not skipped: each segment from the visible one back to the first is walked
/// whole, keeping only its last record, until one holds a record that is not skipped.
fn latest_unskipped(inner: &Inner) -> Result<Option<Record>> {
    let shared = &inner.shared;
    let visible = *shared.visible.borrow();
    let catalog = lock(&shared.catalog).clone();
    let Some(last) = visible.last else {
        return Ok(None);
    };
    let segments = &catalog.main[..catalog.main.partition_point(|s| s.id <= visible.segment_id)];
    let mut walk = Walk {
        inner,
        records: Vec::new(),
        bytes: 0,
        target: 0,
        expect_at: None,
        max_records: usize::MAX,
        max_bytes: usize::MAX,
        keep_last: true,
        candidate: None,
        durable: shared.durable.borrow().durable,
        done: false,
        last_seen: None,
        now: shared.journal_clock.now_wall(),
    };
    for (i, &seg) in segments.iter().enumerate().rev() {
        let sealed = seg.id < visible.segment_id;
        let limit = if sealed { seg.size } else { visible.end_offset };
        loop {
            walk.candidate = None;
            let end = match walk.segment(seg, sealed, limit, HEADER_LEN, seg.first_seq, Some(seg.generation)) {
                Ok(end) => end,
                // A trim removed this segment after the snapshot: nothing kept below the segments walked so far.
                Err(Error::Trimmed { .. }) => return Ok(None),
                Err(e) => return Err(e),
            };
            check_segment_end(inner, segments, i, sealed, &end, last)?;
            let Some(candidate) = walk.candidate.take() else { break };
            if let Some(record) = walk.read_candidate(seg, candidate)? {
                return Ok(Some(record));
            }
            // Its segment was reaped after the walk noted it: walk again, which now skips it.
            walk.now = shared.journal_clock.now_wall();
        }
    }
    Ok(None)
}

/// Checks where a walk left segment `i`: at the visible end, just after the last visible record; at the end of a
/// sealed segment, where the next segment's first seq continues its frames. Anything else is `Corrupt` (spec 10).
fn check_segment_end(
    inner: &Inner,
    segments: &[SegMeta],
    i: usize,
    sealed: bool,
    end: &SegEnd,
    last: Position,
) -> Result<()> {
    let seg = segments[i];
    if !sealed {
        if end.next_seq != last.seq() + 1 {
            let detail = format!("the frames end before seq {}, but the last visible record is {last}", end.next_seq);
            return Err(corrupt(&seg_path(inner, seg.id), end.offset, Some(last), detail));
        }
        return Ok(());
    }
    match segments.get(i + 1).copied() {
        Some(n) if n.id == seg.id + 1 && n.first_seq == end.next_seq => Ok(()),
        next => {
            let detail = match next {
                Some(n) => format!(
                    "sealed segment {} ends before seq {}, but segment {} starts at seq {}",
                    seg.id, end.next_seq, n.id, n.first_seq
                ),
                None => format!("sealed segment {} has no successor", seg.id),
            };
            Err(corrupt(&seg_path(inner, seg.id), end.offset, None, detail))
        }
    }
}

/// Bytes read per chunk; also the sparse index's spacing.
const CHUNK: u64 = 64 << 10;

/// One batch (spec 10). Shared by [`Journal::read`] and followers.
pub(crate) fn read_batch(inner: &Inner, start: &Start, limits: &Limits) -> Result<Batch> {
    loop {
        match read_batch_once(inner, start, limits)? {
            Some(batch) => return Ok(batch),
            // A trim dropped a segment of this read's catalog before the read passed anything: read again from a
            // new snapshot, which has the new floor. Each retry follows a trim, so this ends.
            None => continue,
        }
    }
}

/// One batch, or `None` when a trim removed its first segment under it before it passed anything.
fn read_batch_once(inner: &Inner, start: &Start, limits: &Limits) -> Result<Option<Batch>> {
    let shared = &inner.shared;
    // Visible first, then the catalog: the catalog then covers every visible segment.
    let visible = *shared.visible.borrow();
    let catalog = lock(&shared.catalog).clone();
    let durable = shared.durable.borrow().durable;
    let empty = Batch { records: Vec::new(), next: *start };
    let floor = catalog.first_kept();

    // The table check comes first; then the floor (spec 10, R10).
    let target = match start {
        Start::Beginning => None,
        Start::At(p) => {
            check_position(inner, *p)?;
            check_floor(*p, floor, 0)?;
            Some(p.seq())
        }
        Start::After(p) => {
            check_position(inner, *p)?;
            check_floor(*p, floor, 1)?;
            Some(p.seq() + 1)
        }
        // Never an error (spec 10). A generation above the table may appear after a later crash open: nothing yet.
        Start::AtOrAfter(p) => match inner.generations.at_or_after_target(*p) {
            Some(target) => Some(target),
            None => return Ok(Some(empty)),
        },
    };
    let Some(last) = visible.last else {
        return Ok(Some(empty));
    };
    // Ids increase along the catalog, and first seqs never decrease.
    let segments = &catalog.main[..catalog.main.partition_point(|s| s.id <= visible.segment_id)];
    let Some(first) = segments.first() else {
        return Ok(Some(empty));
    };
    let target = match (start, target) {
        // A target below the first kept segment (the trim floor) moves up to it (spec 10).
        (Start::AtOrAfter(_), Some(target)) => target.max(first.first_seq),
        (_, target) => target.unwrap_or(first.first_seq),
    };
    if target > last.seq() {
        return Ok(Some(empty));
    }
    // The last segment whose first seq is at or below the target holds it.
    let Some(mut i) = segments.partition_point(|s| s.first_seq <= target).checked_sub(1) else {
        return Err(Error::UnknownPosition(Position::new(Generation::new(first.generation), target)));
    };

    let max_records = limits.max_records.max(1);
    let mut walk = Walk {
        inner,
        records: Vec::new(),
        bytes: 0,
        target,
        expect_at: match start {
            Start::At(p) => Some(*p),
            _ => None,
        },
        max_records,
        max_bytes: limits.max_bytes,
        keep_last: false,
        candidate: None,
        durable,
        done: false,
        last_seen: None,
        // One reading per batch: expiry is checked against journal time (spec 9).
        now: shared.journal_clock.now_wall(),
    };
    let (mut offset, mut expected, mut generation) = inner.read.index_lookup(segments[i], target);
    loop {
        let seg = segments[i];
        let sealed = seg.id < visible.segment_id;
        let limit = if sealed { seg.size } else { visible.end_offset };
        let end = match walk.segment(seg, sealed, limit, offset, expected, generation) {
            Ok(end) => end,
            // A trim removed this segment after the snapshot. The batch keeps what it read through its pinned
            // handles; one that read nothing starts again (spec 10).
            Err(Error::Trimmed { .. }) if walk.records.is_empty() => return Ok(None),
            Err(Error::Trimmed { .. }) => break,
            Err(e) => return Err(e),
        };
        if walk.done {
            break;
        }
        // At the visible end, or the end of a sealed segment, which the next one must continue.
        check_segment_end(inner, segments, i, sealed, &end, last)?;
        if !sealed {
            break;
        }
        i += 1;
        offset = HEADER_LEN;
        expected = end.next_seq;
        generation = Some(segments[i].generation);
    }
    let next = match walk.last_seen {
        Some(at) => Start::After(at),
        None => *start,
    };
    Ok(Some(Batch { records: walk.records, next }))
}

/// `Trimmed` for a surviving position whose read would start below the trim floor (spec 10, R10): `At(p)` when the
/// seq of `p` is below the floor's, `After(p)` (`step` 1) unless it is one below. Seqs, not `Position` order:
/// surviving positions have dense seqs across generations, so the last position of a generation can be just below
/// the first position of the next.
fn check_floor(p: Position, floor: Option<Position>, step: u64) -> Result<()> {
    match floor {
        Some(first_kept) if p.seq().saturating_add(step) < first_kept.seq() => Err(Error::Trimmed { first_kept }),
        _ => Ok(()),
    }
}

/// `UnknownPosition` or `PositionLost` for a position that was never issued or did not survive (spec 11).
fn check_position(inner: &Inner, position: Position) -> Result<()> {
    match crate::visible::classify_position(inner, position) {
        PosClass::Survived => Ok(()),
        PosClass::Unknown => Err(Error::UnknownPosition(position)),
        PosClass::Lost { ended_at } => Err(Error::PositionLost { position, generation_ended_at: ended_at }),
    }
}

/// Where a segment's walk stopped.
struct SegEnd {
    offset: u64,
    next_seq: u64,
}

/// For `latest`: the last record a read would return in a segment, noted without its body. Its frame passed the
/// walk's checks.
#[derive(Clone, Copy)]
enum Candidate {
    /// A `Record`; its bytes are `len` bytes at `offset` in the segment.
    Record { at: Position, offset: u64, len: u32 },
    /// A `ReapRef` that was neither expired nor reaped when the walk passed it.
    Reap { at: Position, r: ReapRef },
}

/// One batch's walk over frames.
struct Walk<'a> {
    inner: &'a Inner,
    records: Vec<Record>,
    bytes: usize,
    /// Records below this seq are skipped.
    target: u64,
    /// For `Start::At`: the record at the target seq must have this position.
    expect_at: Option<Position>,
    max_records: usize,
    max_bytes: usize,
    /// For `latest`: note only the last record a read would return, in `candidate`, without its body and with no
    /// limits.
    keep_last: bool,
    candidate: Option<Candidate>,
    durable: Option<Position>,
    /// The limits are reached.
    done: bool,
    /// The last record passed, returned or skipped.
    last_seen: Option<Position>,
    /// Journal time for expiry checks.
    now: i64,
}

impl Walk<'_> {
    /// Walks one segment from `offset`, where the next record has seq `expected`, to `limit`, or until the batch is
    /// full. `generation` is the current generation, or `None` when the walk resumes at an index entry (the record
    /// there sets it).
    fn segment(
        &mut self,
        seg: SegMeta,
        sealed: bool,
        limit: u64,
        mut offset: u64,
        mut expected: u64,
        mut generation: Option<u64>,
    ) -> Result<SegEnd> {
        let inner = self.inner;
        let path = seg_path(inner, seg.id);
        // Pinned for this segment's walk; it stays open after an eviction until the walk moves on.
        let file = match inner.read.handle(inner, SegmentKind::Main, seg.id, &path) {
            Ok(file) => file,
            // Gone after the snapshot: a trim raises the floor before it unlinks, so the floor covers it by now.
            Err(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
                let catalog = lock(&inner.shared.catalog).clone();
                return Err(match catalog.first_kept() {
                    Some(first_kept) if seg.id <= catalog.trimmed_through => Error::Trimmed { first_kept },
                    _ => Error::Io { path, source },
                });
            }
            Err(e) => return Err(e),
        };
        let mut reader = ChunkReader { file: &*file, path: &path, limit, buf: Vec::new(), at: 0 };
        let salt = inner.generations.salt;
        let mut notes = Notes::new(offset, inner.read.index_tail(seg.id));
        let result = loop {
            if offset + FRAME_HEAD as u64 > limit {
                if sealed || offset == limit {
                    break Ok(SegEnd { offset, next_seq: expected });
                }
                break Err(corrupt(&path, offset, None, "a frame crosses the visible end".into()));
            }
            let head: [u8; FRAME_HEAD] = reader.bytes(offset, FRAME_HEAD as u64)?.try_into().unwrap();
            let (kind, codec, len, frame_gen, seq) = match parse_head(&head, false) {
                HeadParse::Frame { kind, codec, len, generation, seq } => (kind, codec, len, generation, seq),
                // The end of a sealed segment's frames.
                HeadParse::Zero if sealed => break Ok(SegEnd { offset, next_seq: expected }),
                HeadParse::Zero => break Err(corrupt(&path, offset, None, "zeros before the visible end".into())),
                HeadParse::Invalid => break Err(corrupt(&path, offset, None, "not a frame".into())),
            };
            let at = Position::new(Generation::new(frame_gen), seq);
            let flen = (FRAME_HEAD as u64 + u64::from(len)).next_multiple_of(8);
            // Checked against the bytes left before anything is allocated.
            if u64::from(len) > limit - offset - FRAME_HEAD as u64 {
                break Err(corrupt(&path, offset, Some(at), format!("frame length {len} runs past the end")));
            }
            let frame = reader.bytes(offset, FRAME_HEAD as u64 + u64::from(len))?;
            let payload = &frame[FRAME_HEAD..];
            if !check_frame(salt, &head, payload) {
                break Err(corrupt(&path, offset, Some(at), "bad frame checksum".into()));
            }
            if codec != 0 {
                break Err(unsupported(&path, format!("frame codec {codec} at offset {offset}")));
            }
            let PayloadParse::Ok(decoded) = decode_payload(kind, payload) else {
                if kind > FrameKind::Trimmed as u8 || kind == 0 {
                    break Err(unsupported(&path, format!("frame kind {kind} at offset {offset}")));
                }
                break Err(corrupt(&path, offset, Some(at), format!("frame kind {kind} with a bad payload size")));
            };
            match decoded {
                // A `Withdrawn` frame holds an issued position (R9): it takes part in the seq rule like a record and
                // is skipped as a gap, like an expired record.
                Payload::Record(_) | Payload::ReapRef(_) | Payload::Withdrawn => {
                    match generation {
                        Some(g) if g != frame_gen => {
                            break Err(corrupt(
                                &path,
                                offset,
                                Some(at),
                                format!("record of generation {frame_gen} in generation {g}"),
                            ));
                        }
                        _ => generation = Some(frame_gen),
                    }
                    if seq != expected {
                        break Err(corrupt(
                            &path,
                            offset,
                            Some(at),
                            format!("seq {seq} where {expected} was expected"),
                        ));
                    }
                    notes.see(seq, offset);
                    if seq >= self.target {
                        if seq == self.target
                            && let Some(want) = self.expect_at
                            && want != at
                        {
                            break Err(corrupt(
                                &path,
                                offset,
                                Some(at),
                                format!("the record at seq {seq} is not {want}"),
                            ));
                        }
                        let record = match decoded {
                            // `latest`: note the frame; only the last one's body is read, at the end.
                            _ if self.keep_last => {
                                match decoded {
                                    Payload::Record(_) => {
                                        let offset = offset + FRAME_HEAD as u64;
                                        self.candidate = Some(Candidate::Record { at, offset, len });
                                    }
                                    Payload::ReapRef(r) if !self.skipped(&r) => {
                                        self.candidate = Some(Candidate::Reap { at, r });
                                    }
                                    _ => {}
                                }
                                None
                            }
                            Payload::Record(bytes) => Some((Class::Durable, bytes.to_vec())),
                            Payload::ReapRef(r) => match self.reap_body(&r, at) {
                                Ok(body) => body.map(|b| (Class::Reapable, b)),
                                Err(e) => break Err(e),
                            },
                            Payload::Withdrawn => None,
                            _ => unreachable!("matched above"),
                        };
                        match record {
                            // Expired, reaped or withdrawn (spec 10): skipped, not counted toward the limits.
                            None => self.last_seen = Some(at),
                            Some((class, bytes)) => {
                                if !self.records.is_empty() && self.bytes + bytes.len() > self.max_bytes {
                                    self.done = true;
                                    break Ok(SegEnd { offset, next_seq: expected });
                                }
                                self.bytes += bytes.len();
                                self.records.push(Record {
                                    position: at,
                                    class,
                                    bytes,
                                    durable: Some(at) <= self.durable,
                                });
                                self.last_seen = Some(at);
                                if self.records.len() >= self.max_records {
                                    self.done = true;
                                    break Ok(SegEnd { offset: offset + flen, next_seq: expected + 1 });
                                }
                            }
                        }
                    }
                    expected += 1;
                }
                // Internal frames hold no position; a read skips them.
                Payload::Checkpoint(_) | Payload::Reaped(_) | Payload::Trimmed(_) => {}
                Payload::GenerationStart(start) => {
                    if generation.is_some_and(|g| frame_gen < g) || start.first_seq != expected {
                        break Err(corrupt(&path, offset, None, "a GenerationStart out of order".into()));
                    }
                    generation = Some(frame_gen);
                }
            }
            offset += flen;
        };
        inner.read.index_note(seg.id, &notes);
        result
    }

    /// A reapable record a read skips: expired, or its segment is reaped (spec 10).
    fn skipped(&self, r: &ReapRef) -> bool {
        r.expiry <= self.now || r.reap_id <= lock(&self.inner.shared.reap).reaped_through
    }

    /// The record `latest` noted in segment `seg`, now with its body; `None` if its reap segment was reaped since.
    fn read_candidate(&self, seg: SegMeta, candidate: Candidate) -> Result<Option<Record>> {
        let (at, class, bytes) = match candidate {
            Candidate::Record { at, offset, len } => {
                let inner = self.inner;
                let path = seg_path(inner, seg.id);
                let file = inner.read.handle(inner, SegmentKind::Main, seg.id, &path)?;
                let mut bytes = vec![0u8; len as usize];
                file.read_exact_at(&mut bytes, offset).map_err(|source| Error::Io { path, source })?;
                (at, Class::Durable, bytes)
            }
            Candidate::Reap { at, r } => match self.reap_body(&r, at)? {
                Some(bytes) => (at, Class::Reapable, bytes),
                None => return Ok(None),
            },
        };
        Ok(Some(Record { position: at, class, bytes, durable: Some(at) <= self.durable }))
    }

    /// The body of a reapable record, or `None` when it is expired or its segment is reaped (spec 10). A missing or
    /// bad body is `Corrupt` unless a `Reaped` frame covers its segment by the time it is found.
    fn reap_body(&self, r: &ReapRef, at: Position) -> Result<Option<Vec<u8>>> {
        let inner = self.inner;
        let covered = || r.reap_id <= lock(&inner.shared.reap).reaped_through;
        if self.skipped(r) {
            return Ok(None);
        }
        let path = inner.dir.join(REAP_DIR).join(segment_name(r.reap_id));
        let bad = |detail: String| {
            if covered() { Ok(None) } else { Err(corrupt(&path, r.offset, Some(at), detail)) }
        };
        let file = match inner.read.handle(inner, SegmentKind::Reap, r.reap_id, &path) {
            Ok(file) => file,
            Err(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
                return bad("the reap segment is missing".into());
            }
            Err(e) => return Err(e),
        };
        let read = |buf: &mut [u8], offset: u64| match file.read_exact_at(buf, offset) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
            Err(source) => Err(Error::Io { path: path.clone(), source }),
        };
        let mut head = [0u8; FRAME_HEAD];
        if !read(&mut head, r.offset)? {
            return bad("the reap body is past the end of its segment".into());
        }
        match parse_head(&head, true) {
            HeadParse::Frame { len, generation, seq, .. }
                if len == r.len && generation == at.generation().get() && seq == at.seq() => {}
            _ => return bad("the reap body head does not match its ReapRef".into()),
        }
        // Bounded by the file before anything is allocated (spec 5.2).
        let file_len = file.len().map_err(|source| Error::Io { path: path.clone(), source })?;
        if r.offset + FRAME_HEAD as u64 + u64::from(r.len) > file_len {
            return bad("the reap body is past the end of its segment".into());
        }
        let mut body = vec![0u8; r.len as usize];
        if !read(&mut body, r.offset + FRAME_HEAD as u64)? {
            return bad("the reap body is past the end of its segment".into());
        }
        if !check_frame(inner.generations.salt, &head, &body) {
            return bad("bad reap body checksum".into());
        }
        Ok(Some(body))
    }
}

/// Positional reads of one segment in chunks of [`CHUNK`] bytes, never past `limit`.
struct ChunkReader<'a> {
    file: &'a dyn StorageFile,
    path: &'a Path,
    limit: u64,
    buf: Vec<u8>,
    /// The file offset of `buf[0]`.
    at: u64,
}

impl ChunkReader<'_> {
    /// `len` bytes at `offset`; the caller keeps `offset + len <= limit`. One read when they are not buffered.
    fn bytes(&mut self, offset: u64, len: u64) -> Result<&[u8]> {
        let end = offset + len;
        if offset < self.at || end > self.at + self.buf.len() as u64 {
            let want = len.max(CHUNK).min(self.limit - offset);
            self.buf.resize(want as usize, 0);
            self.file
                .read_exact_at(&mut self.buf, offset)
                .map_err(|source| Error::Io { path: self.path.to_path_buf(), source })?;
            self.at = offset;
        }
        let from = (offset - self.at) as usize;
        Ok(&self.buf[from..from + len as usize])
    }
}

fn seg_path(inner: &Inner, id: u64) -> PathBuf {
    inner.dir.join(MAIN_DIR).join(segment_name(id))
}

fn corrupt(path: &Path, offset: u64, position: Option<Position>, detail: String) -> Error {
    Error::Corrupt(Box::new(CorruptDetail { path: path.to_path_buf(), offset, position, detail }))
}

fn unsupported(path: &Path, detail: String) -> Error {
    Error::UnsupportedFormat { path: path.to_path_buf(), detail }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Reader state kept in the journal's `Inner`: the handle cache and the sparse index.
pub(crate) struct ReadState {
    handles: Mutex<HandleCache>,
    index: Mutex<SparseIndex>,
}

impl ReadState {
    pub(crate) fn new(options: &Options) -> ReadState {
        ReadState {
            handles: Mutex::new(HandleCache { cap: options.open_files, files: Vec::new() }),
            index: Mutex::new(SparseIndex { cap: options.index_cache_segments, segments: Vec::new() }),
        }
    }

    /// Drops the cached handle on a segment the reaper is about to remove. A reader holding it keeps it.
    pub(crate) fn evict(&self, kind: SegmentKind, id: u64) {
        lock(&self.handles).files.retain(|(k, _)| *k != (kind, id));
    }

    /// A read handle on segment `id` of `kind`, from the cache or newly opened (outside the lock).
    fn handle(&self, inner: &Inner, kind: SegmentKind, id: u64, path: &Path) -> Result<Arc<dyn StorageFile>> {
        let id = (kind, id);
        if let Some(file) = lock(&self.handles).get(id) {
            return Ok(file);
        }
        let file = inner
            .env
            .storage
            .open(path, OpenMode::Read)
            .map_err(|source| Error::Io { path: path.to_path_buf(), source })?;
        hit(&inner.env.failpoints, "read.before_cache_insert")
            .map_err(|source| Error::Io { path: path.to_path_buf(), source })?;
        // The reaper raises `reaped_through`, and a trim the floor, before it unlinks, then evicts. A segment
        // covered by now may be gone already, after its eviction: its handle is used for this batch only, never
        // cached (spec 10). Lock order: the cache, then the reap state or the catalog.
        let mut handles = lock(&self.handles);
        let gone = match kind {
            SegmentKind::Reap => id.1 <= lock(&inner.shared.reap).reaped_through,
            SegmentKind::Main => id.1 <= lock(&inner.shared.catalog).trimmed_through,
        };
        if gone {
            return Ok(file);
        }
        Ok(handles.insert(id, file))
    }

    /// The ids of `kind` whose handles the cache holds.
    #[cfg(feature = "fault-injection")]
    pub(crate) fn cached(&self, kind: SegmentKind) -> Vec<u64> {
        lock(&self.handles).files.iter().filter(|(k, _)| k.0 == kind).map(|(k, _)| k.1).collect()
    }

    /// Where to start looking for `target` in `seg`: `(offset, seq of the record there, generation)`. The segment
    /// start (with the segment's generation) when no index entry is at or below the target.
    fn index_lookup(&self, seg: SegMeta, target: u64) -> (u64, u64, Option<u64>) {
        match lock(&self.index).lookup(seg.id, target) {
            Some((seq, offset)) => (offset, seq, None),
            None => (HEADER_LEN, seg.first_seq, Some(seg.generation)),
        }
    }

    /// The offset of the last index entry for segment `id`, if it has any.
    fn index_tail(&self, id: u64) -> Option<u64> {
        lock(&self.index).segments.iter().find(|(k, _)| *k == id).and_then(|(_, e)| e.last()).map(|e| e.1)
    }

    /// Record frames one walk noted.
    fn index_note(&self, id: u64, notes: &Notes) {
        if !notes.seen.is_empty() {
            lock(&self.index).note(id, notes.start, &notes.seen);
        }
    }
}

/// Record frames one walk passed, `(seq, offset)`, at least [`CHUNK`] apart and past the index's last entry for the
/// segment when the walk began. So a walk from `start` to `limit` holds at most `(limit - start) / CHUNK + 1` of
/// them, however small its records.
struct Notes {
    /// Where the walk began: the segment start or an index entry.
    start: u64,
    last: Option<u64>,
    seen: Vec<(u64, u64)>,
}

impl Notes {
    fn new(start: u64, index_tail: Option<u64>) -> Notes {
        Notes { start, last: index_tail, seen: Vec::new() }
    }

    fn see(&mut self, seq: u64, offset: u64) {
        if self.last.is_none_or(|last| offset >= last + CHUNK) {
            self.seen.push((seq, offset));
            self.last = Some(offset);
        }
    }
}

/// Read handles on main and reap segments, least recently used first, at most `cap` (spec 10: `open_files`). A
/// reader pins the handle it uses, so an evicted handle closes when its last reader lets go.
pub(crate) struct HandleCache {
    cap: usize,
    files: Vec<(HandleId, Arc<dyn StorageFile>)>,
}

type HandleId = (SegmentKind, u64);

impl HandleCache {
    fn get(&mut self, id: HandleId) -> Option<Arc<dyn StorageFile>> {
        let i = self.files.iter().position(|(k, _)| *k == id)?;
        let entry = self.files.remove(i);
        let file = entry.1.clone();
        self.files.push(entry);
        Some(file)
    }

    /// Inserts `file` unless another reader got there first; returns the cached handle.
    fn insert(&mut self, id: HandleId, file: Arc<dyn StorageFile>) -> Arc<dyn StorageFile> {
        if let Some(existing) = self.get(id) {
            return existing;
        }
        self.files.push((id, file.clone()));
        while self.files.len() > self.cap {
            self.files.remove(0);
        }
        file
    }
}

/// Per main segment, the start of a record frame about every 64 KiB, `(seq, offset)`, built as reads walk the
/// segment. Entries are at least 64 KiB apart, so a segment has at most `segment_size / 64 KiB + 1` of them (16
/// bytes each; 513 for a 32 MiB segment, about 8 KiB). Its `Vec` may hold up to twice that capacity. Kept for the
/// `cap` most recently used segments (`index_cache_segments`), so the index holds at most
/// `cap * (segment_size / 64 KiB + 1)` entries.
///
/// A segment's entries start at the segment start and cover it without holes: only a walk that began at the segment
/// start starts a list, and only a walk that began at or before the list's last entry extends it. If a list is
/// evicted and rebuilt during a walk, two entries can end up more than 64 KiB apart; a lookup then reads a little
/// more, and results stay correct.
///
/// With a segment's index evicted, or `index_cache_segments = 0`, a read in it walks from the segment start again,
/// on every batch.
pub(crate) struct SparseIndex {
    cap: usize,
    segments: Vec<(u64, Vec<(u64, u64)>)>,
}

impl SparseIndex {
    /// The last entry at or below `target`.
    fn lookup(&mut self, id: u64, target: u64) -> Option<(u64, u64)> {
        let i = self.segments.iter().position(|(k, _)| *k == id)?;
        let entry = self.segments.remove(i);
        let found = entry.1.iter().rev().find(|(seq, _)| *seq <= target).copied();
        self.segments.push(entry);
        found
    }

    /// Adds entries past the last one, at least [`CHUNK`] apart, from a walk that began at `start`. Every walk starts
    /// at the segment start or at an entry, so each record frame it passed is a valid place to resume.
    ///
    /// A walk can begin at an entry of a list that was evicted since. Its frames are added only when the list it
    /// would join has no gap before them: a new list needs a walk from the segment start, and an existing list a
    /// walk that began at or before its last entry.
    fn note(&mut self, id: u64, start: u64, seen: &[(u64, u64)]) {
        if self.cap == 0 {
            return;
        }
        let i = match self.segments.iter().position(|(k, _)| *k == id) {
            Some(i) if self.segments[i].1.last().is_some_and(|&(_, last)| start > last) => return,
            Some(i) => i,
            None if start != HEADER_LEN => return,
            None => {
                self.segments.push((id, Vec::new()));
                self.segments.len() - 1
            }
        };
        let mut entry = self.segments.remove(i);
        for &(seq, offset) in seen {
            match entry.1.last() {
                Some(&(_, last)) if offset < last + CHUNK => {}
                _ => entry.1.push((seq, offset)),
            }
        }
        self.segments.push(entry);
        while self.segments.len() > self.cap {
            self.segments.remove(0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_index_spacing_and_lru() {
        let mut index = SparseIndex { cap: 2, segments: Vec::new() };
        let seen: Vec<(u64, u64)> = (0..2000).map(|i| (i + 1, 64 + i * 128)).collect();
        index.note(1, HEADER_LEN, &seen);
        let entries = &index.segments[0].1;
        assert_eq!(entries[0], (1, 64));
        assert!(entries.windows(2).all(|w| w[1].1 - w[0].1 >= CHUNK && w[1].1 - w[0].1 < CHUNK + 128));
        // A later walk over the same frames adds nothing.
        let before = entries.clone();
        index.note(1, seen[100].1, &seen[100..]);
        assert_eq!(index.segments[0].1, before);
        assert_eq!(index.lookup(1, 1), Some((1, 64)));
        let (seq, offset) = index.lookup(1, 1500).unwrap();
        assert!(seq <= 1500 && 64 + (1500 - 1) * 128 - offset < CHUNK);
        assert_eq!(index.lookup(1, 0), None);
        index.note(2, HEADER_LEN, &seen[..1]);
        index.note(3, HEADER_LEN, &seen[..1]);
        assert_eq!(index.lookup(1, 5), None, "the least recently used segment was dropped");
        assert!(index.lookup(3, 5).is_some());
        let mut off = SparseIndex { cap: 0, segments: Vec::new() };
        off.note(1, HEADER_LEN, &seen);
        assert!(off.segments.is_empty());
    }

    #[test]
    fn walk_notes_stay_within_the_index_spacing() {
        // A cold walk over a full 32 MiB segment of the smallest frames (32 bytes): about a million frames.
        let limit = 32u64 << 20;
        let frames = (HEADER_LEN..limit).step_by(32).zip(1u64..);
        let mut notes = Notes::new(HEADER_LEN, None);
        for (offset, seq) in frames.clone() {
            notes.see(seq, offset);
        }
        let bound = (limit - HEADER_LEN) / CHUNK + 1;
        assert!(notes.seen.len() as u64 <= bound, "{} notes, bound {bound}", notes.seen.len());
        assert_eq!(notes.seen[0], (1, HEADER_LEN));
        assert!(notes.seen.windows(2).all(|w| w[1].1 - w[0].1 == CHUNK));
        // Past an index entry already in place: nothing within 64 KiB of it.
        let tail = HEADER_LEN + 10 * CHUNK;
        let mut notes = Notes::new(HEADER_LEN, Some(tail));
        for (offset, seq) in frames {
            notes.see(seq, offset);
        }
        assert_eq!(notes.seen[0].1, tail + CHUNK);
        assert!(notes.seen.len() as u64 <= bound - 10);
    }

    #[test]
    fn index_lists_have_no_holes() {
        let mut index = SparseIndex { cap: 4, segments: Vec::new() };
        let seen: Vec<(u64, u64)> = (0..4000).map(|i| (i + 1, HEADER_LEN + i * 128)).collect();
        // A walk that resumed at an entry of an evicted list: it does not start a new list.
        let mid = 2000;
        index.note(1, seen[mid].1, &seen[mid..]);
        assert_eq!(index.lookup(1, 4000), None, "a list started mid-segment");
        // A walk from the segment start covers part of the segment.
        index.note(1, HEADER_LEN, &seen[..1000]);
        let last = *index.segments.last().unwrap().1.last().unwrap();
        assert!(last.1 < seen[mid].1);
        // A walk that began past the last entry does not extend the list.
        index.note(1, seen[mid].1, &seen[mid..]);
        assert_eq!(index.lookup(1, 4000), Some(last), "frames added after a hole");
        // A walk from the last entry does.
        let from = seen.iter().position(|&s| s == last).unwrap();
        index.note(1, last.1, &seen[from..]);
        let entries = &index.segments.last().unwrap().1;
        assert_eq!(entries[0], (1, HEADER_LEN));
        assert!(entries.windows(2).all(|w| w[1].1 - w[0].1 < CHUNK + 128));
        assert!(entries.last().unwrap().1 + CHUNK + 128 > seen[3999].1);
    }
}
