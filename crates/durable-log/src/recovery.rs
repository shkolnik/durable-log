//! Recovery (spec 8, steps 2-7 and step 8's plan; step 1 is the caller's lock, steps 8 and 9 are in `open.rs`).
//!
//! In `Mode::Repair` nothing changes before step 6 except the table rewrite of step 2. In `Mode::Inspect` nothing
//! changes at all, and every problem is collected instead of returned.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::env::Env;
use crate::error::{CorruptDetail, Error, Result};
use crate::failpoint::hit;
use crate::format::frame::{
    CLOSE_MARK, CheckpointState, FRAME_HEAD, FrameKind, HeadParse, OPEN_MARK, Payload, PayloadParse, ReapRef,
    check_frame, decode_payload, frame_len, parse_head,
};
use crate::format::generations::Generations;
use crate::format::header::{Activation, HEADER_LEN, HeaderParse, SegmentHeader, SegmentKind};
use crate::format::names::{GENERATIONS, MAIN_DIR, REAP_DIR, SegName, parse_segment_name, segment_name};
use crate::position::{Generation, Position};
use crate::state::{Catalog, FrameAt, SegMeta};
use crate::storage::{OpenMode, StorageFile};

/// Reads go through a window of this size, so reopening reads each segment in a few large reads.
const CHUNK: usize = 1 << 20;

/// The clean probe (spec 8, condition e) reads this many bytes after E, or up to the end of E's segment.
const PROBE: u64 = 1 << 20;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Mode {
    Repair,
    Inspect,
}

/// What recovery found (and, in `Repair` mode, made durable).
pub(crate) struct Recovered {
    pub salt: u64,
    pub generations: Generations,
    /// The kept main segments, above the trim floor up to E's segment, as readers see them.
    pub catalog: Catalog,
    /// The highest certified state found: position and frame end (step 3's opening frame is a lower bound), plus
    /// the maximum `next_reap_id`, and the maxima of `reaped_through`, `trimmed_through` and the clock reading among
    /// the frames the walk accepted, at or below the final E (spec 8.5b).
    pub certified: CheckpointState,
    /// The last position of the valid prefix: a record, or a position withdrawn after an observer panic.
    pub last: Option<Position>,
    /// E, the end of the valid prefix. `{0, 0}` when no segment survives.
    pub end: FrameAt,
    pub next_main_id: u64,
    /// Above every reap id the journal could have used (spec 8.8): the highest id on disk (temp files included,
    /// counted before step 6 and step 8 delete any) and the highest id a `ReapRef` in the valid prefix names, plus
    /// one. Open also takes `next_reap_id` and `reaped_through + 1` from `certified`.
    pub reap_next_id: u64,
    /// The activated reap segments that survive step 8 (ids above `reaped_through`), with their `expires-at`.
    pub reap_activated: BTreeMap<u64, i64>,
    /// The highest `activated_at` among `reap_activated`, or 0: a journal clock reading too (spec 9).
    pub reap_clock: i64,
    /// Step 8's plan: `(id, path)` of the reap segments to unlink (covered by `reaped_through`, never activated, or
    /// with a torn activation). Recovery only decides; `open::reap_leftovers` unlinks them after the recovery sync.
    pub reap_delete: Vec<(u64, PathBuf)>,
    /// `(id, size)` of the valid, never activated reap spares above `reaped_through`. All of them are in
    /// `reap_delete`; a clean open may keep one (C6, C8).
    pub reap_spares: Vec<(u64, u64)>,
    /// Whether the previous run stopped cleanly, and if not, why (spec 8, "Clean or crash"). In repair mode a clean
    /// state changed nothing on disk: steps 6 and 7 belong to the crash open, and the clean open writes C7 instead.
    pub tail: TailState,
    /// The generation of the valid prefix's last frame: the run that closed, for a clean open to continue.
    pub generation: u64,
    /// `(id, size)` of the valid spares after E's segment, in id order, for a clean open to keep. Filled only in a
    /// clean state.
    pub later_spares: Vec<(u64, u64)>,
    /// K, the trim floor: the highest `Trimmed.through` or `trimmed_through` among the frames the walk accepted, at
    /// or below the final E (spec 8.5b); never from an opening frame step 3 read. Also `catalog.trimmed_through`.
    pub trimmed_through: u64,
    /// Main segment ids at or below `trimmed_through` that still exist (spec 8.5c), lowest first. Step 8 and C8
    /// unlink them with [`unlink_trim_leftovers`], after the recovery sync and never before it.
    pub trim_leftovers: Vec<u64>,
    /// Inspect mode only.
    pub problems: Vec<String>,
    /// Marks, `Withdrawn` and `Trimmed` frames in the valid prefix. Complete in inspect mode, where the walk starts
    /// at the lowest segment that exists.
    pub counts: FrameCounts,
    /// The seq the next record gets.
    pub next_seq: u64,
    /// The highest generation in any frame or segment header read (spec 5.5).
    pub max_generation: u64,
    /// Inspect mode only: one entry per segment file.
    pub segments: Vec<SegInfo>,
}

impl Recovered {
    /// Whether the previous run stopped cleanly (spec 8, "Clean or crash"). Then the valid prefix ends with the
    /// close mark, whose clock reading is the time the previous run stopped (spec 9).
    pub fn was_clean(&self) -> bool {
        self.tail == TailState::Clean
    }
}

/// Why an open is a crash open: conditions a to e of spec 8, "Clean or crash".
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum CrashReason {
    /// a: the last frame the walk accepted is not the close mark, or E is not its end.
    NoCloseMark,
    /// b: the close mark does not certify the last position of the walk.
    MarkDoesNotCertifyLast,
    /// c: E's segment is not the last activated one, or a later main segment is not a valid spare.
    LaterSegmentNotSpare,
    /// d: the `generations` table has a torn last entry, or its last generation is not the walk's.
    TableTornOrBehind,
    /// e: the clean probe found a non-zero byte after E.
    ProbeNotZero,
}

impl CrashReason {
    /// The inspector's name for the reason.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            CrashReason::NoCloseMark => "a: the valid prefix does not end with a close mark",
            CrashReason::MarkDoesNotCertifyLast => "b: the close mark does not certify the last position",
            CrashReason::LaterSegmentNotSpare => "c: a segment after the close mark is activated or not a valid spare",
            CrashReason::TableTornOrBehind => "d: the generations table is torn or not at the walk's generation",
            CrashReason::ProbeNotZero => "e: non-zero bytes after the close mark",
        }
    }
}

/// How the previous run stopped.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum TailState {
    Clean,
    Crash(CrashReason),
}

/// One segment as the inspector reports it.
pub(crate) struct SegInfo {
    pub path: PathBuf,
    pub id: u64,
    pub state: &'static str,
    pub frames: u64,
    pub first: Option<Position>,
    pub last: Option<Position>,
    /// The header's format version, if the header is valid.
    pub version: Option<u16>,
}

/// Frames of the valid prefix the inspector counts (spec 14).
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(crate) struct FrameCounts {
    pub open_marks: u64,
    pub close_marks: u64,
    pub withdrawn: u64,
    pub trimmed: u64,
}

/// A main segment's header as read in step 3.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Head {
    Active(Activation),
    Spare,
    /// Bad CRC, all zero, too short, or a wrong kind or id. Not a legal power-loss state.
    Damaged,
}

struct Seg {
    id: u64,
    path: PathBuf,
    file: Arc<dyn StorageFile>,
    size: u64,
    head: Head,
    /// The header's format version, if it is valid.
    version: Option<u16>,
}

/// A reap segment's header as read before the walk. Judged after it, against the final `reaped_through`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ReapHead {
    Active(Activation),
    Spare,
    /// Bad CRC, all zero, too short, a wrong kind or id, or another journal's salt. Not a legal crash state: the
    /// preparer syncs a valid spare header before it renames the file into place, and activation is a single-sector
    /// overwrite.
    Damaged(&'static str),
}

struct ReapSeg {
    path: PathBuf,
    file: Arc<dyn StorageFile>,
    size: u64,
    head: ReapHead,
}

/// What the reap directory holds before anything is deleted.
struct ReapDir {
    dir: PathBuf,
    segs: BTreeMap<u64, ReapSeg>,
    /// The highest id of any `.seg` or `.seg.tmp` file, or 0.
    max_id: u64,
}

/// A `ReapRef` met in the walk.
#[derive(Clone, Copy)]
struct RefAt {
    /// Where its frame starts and ends.
    start: FrameAt,
    end: FrameAt,
    position: Position,
    r: ReapRef,
}

/// A read window over one file: a few large reads instead of one per frame.
struct Window<'a> {
    file: &'a dyn StorageFile,
    size: u64,
    start: u64,
    buf: Vec<u8>,
}

impl<'a> Window<'a> {
    fn new(file: &'a dyn StorageFile, size: u64) -> Window<'a> {
        Window { file, size, start: 0, buf: Vec::new() }
    }

    /// `len` bytes at `off`; the caller keeps `off + len <= size`.
    fn get(&mut self, off: u64, len: usize) -> io::Result<&[u8]> {
        let end = off + len as u64;
        if off < self.start || end > self.start + self.buf.len() as u64 {
            let want = (len.max(CHUNK) as u64).min(self.size - off) as usize;
            self.buf.resize(want, 0);
            self.file.read_exact_at(&mut self.buf, off)?;
            self.start = off;
        }
        let at = (off - self.start) as usize;
        Ok(&self.buf[at..at + len])
    }
}

/// Collects problems in inspect mode; returns them as errors in repair mode.
struct Ctx {
    mode: Mode,
    problems: Vec<String>,
}

impl Ctx {
    fn corrupt(&mut self, path: &Path, offset: u64, position: Option<Position>, detail: String) -> Result<()> {
        let d = CorruptDetail { path: path.to_path_buf(), offset, position, detail };
        match self.mode {
            Mode::Repair => Err(Error::Corrupt(Box::new(d))),
            Mode::Inspect => {
                self.note(Error::Corrupt(Box::new(d)).to_string());
                Ok(())
            }
        }
    }

    fn unsupported(&mut self, path: &Path, detail: String) -> Result<()> {
        let e = Error::UnsupportedFormat { path: path.to_path_buf(), detail };
        match self.mode {
            Mode::Repair => Err(e),
            Mode::Inspect => {
                self.note(e.to_string());
                Ok(())
            }
        }
    }

    /// A rerun of the walk (after a failed `ReapRef` check) meets the same problems again: each is kept once.
    fn note(&mut self, problem: String) {
        if !self.problems.contains(&problem) {
            self.problems.push(problem);
        }
    }
}

fn io_err(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |source| Error::Io { path: path.to_path_buf(), source }
}

fn position(generation: u64, seq: u64) -> Option<Position> {
    (generation > 0).then(|| Position::new(Generation::new(generation), seq))
}

fn cert_pos(s: &CheckpointState) -> Option<Position> {
    position(s.certified_generation, s.certified_seq)
}

fn cert_at(s: &CheckpointState) -> FrameAt {
    FrameAt { segment_id: s.segment_id, end_offset: s.end_offset }
}

/// Raises `cert` by a `Checkpoint` or `GenerationStart` state (spec 8.4).
fn raise(cert: &mut CheckpointState, s: &CheckpointState) {
    if cert_at(s) > cert_at(cert) {
        cert.certified_generation = s.certified_generation;
        cert.certified_seq = s.certified_seq;
        cert.segment_id = s.segment_id;
        cert.end_offset = s.end_offset;
    }
    cert.reaped_through = cert.reaped_through.max(s.reaped_through);
    cert.next_reap_id = cert.next_reap_id.max(s.next_reap_id);
    cert.clock_reading = cert.clock_reading.max(s.clock_reading);
    cert.trimmed_through = cert.trimmed_through.max(s.trimmed_through);
}

/// "Nothing certified": position (0, 0), where segment 1's frames begin.
fn nothing_certified() -> CheckpointState {
    CheckpointState { segment_id: 1, end_offset: HEADER_LEN, next_reap_id: 1, ..CheckpointState::default() }
}

/// Spec 8, steps 2-7, on a journal directory whose `generations` file exists. The caller holds the lock in repair
/// mode.
pub(crate) fn recover(env: &Env, dir: &Path, mode: Mode) -> Result<Recovered> {
    let storage = &*env.storage;
    let mut ctx = Ctx { mode, problems: Vec::new() };
    // Step 2.
    let gen_path = dir.join(GENERATIONS);
    let generations = match Generations::load(storage, &gen_path) {
        Ok(g) => g,
        // The inspector reports what it can: the segment headers give the salt, and the table is empty.
        Err(e) if mode == Mode::Inspect => match salt_from_headers(env, &dir.join(MAIN_DIR))? {
            Some(salt) => {
                ctx.problems.push(format!("{} is unusable: {e}", gen_path.display()));
                Generations { salt, entries: Vec::new(), torn_tail: false }
            }
            None => return Err(e),
        },
        Err(e) => return Err(e),
    };
    // Repair mode rewrites the table in step 6, a crash open's first change; a clean open leaves it as it is.
    if mode == Mode::Inspect && generations.torn_tail {
        ctx.problems.push(format!("{}: torn last entry (overwritten at the next open)", gen_path.display()));
    }
    let salt = generations.salt;

    // Step 3: every main header.
    let main_dir = dir.join(MAIN_DIR);
    let segs = read_headers(env, &main_dir, salt, mode, &mut ctx)?;
    let mut max_generation = generations.entries.last().map_or(0, |e| e.generation);
    for s in segs.values() {
        if let Head::Active(a) = s.head {
            max_generation = max_generation.max(a.generation);
        }
    }

    // The lower bound: the opening frame of the last activated segment, stepping back past damaged ones.
    let mut cert = nothing_certified();
    let mut opening_found = false;
    for s in segs.values().rev() {
        if !matches!(s.head, Head::Active(_)) {
            continue;
        }
        if let Some(state) = opening_state(s, salt, &mut ctx)? {
            raise(&mut cert, &state);
            opening_found = true;
            break;
        }
    }
    let lower_bound = cert;
    // Spec 8.3 and 8.5b: the opening frame gives only a lower bound on the certified position. The trim floor,
    // `reaped_through` and the clock reading come from the frames the walk accepts, at or below the final E: one
    // taken from an opening frame beyond E could name a `Trimmed` (or `Reaped`) frame lost with the tail before it,
    // and step 8 would then unlink without a durable marker.
    let walk_base = CheckpointState { trimmed_through: 0, reaped_through: 0, clock_reading: 0, ..lower_bound };

    // The reap directory, read before anything in it changes: spec 8.8 counts its ids before steps 6 and 8.
    let reap = read_reap_dir(env, &dir.join(REAP_DIR), salt, mode, &mut ctx)?;

    // Step 4: where the walk starts. W is the segment that holds the certified position step 3 found. If a file is
    // missing between W and the last activated segment, the walk starts at the bottom of the unbroken run of
    // existing segments that ends at the last activated one: a trim may have removed W (spec 10). Step 5c checks
    // that a durable trim explains the gap. The inspector starts at the bottom of that run, so it reads all the
    // history that is left without crossing a hole.
    let w = lower_bound.segment_id;
    let last_active = segs.values().rev().find(|s| matches!(s.head, Head::Active(_))).map(|s| s.id);
    let start = match last_active {
        Some(la) => {
            let mut bottom = la;
            while bottom > 1 && segs.contains_key(&(bottom - 1)) {
                bottom -= 1;
            }
            if mode == Mode::Inspect || w < bottom { bottom } else { w }
        }
        None => w,
    };
    let start_ok = matches!(segs.get(&start), Some(s) if matches!(s.head, Head::Active(_)));
    if segs.is_empty()
        && let Some(e) = generations.entries.iter().find(|e| e.first_seq > 1)
    {
        // A crash open writes an entry above seq 1 only when it found records, so a segment held them: every one
        // is gone (gate 3 decision, for the owner to confirm). Entries at seq 1 alone prove nothing: a create cut
        // before its first segment, and each crash open after it cut the same way, add such an entry.
        let path = main_dir.join(segment_name(1));
        let (g, s) = (e.generation, e.first_seq);
        ctx.corrupt(&path, 0, None, format!("main/ holds no segment, but generation {g} starts at seq {s}"))?;
    } else if !opening_found && !segs.contains_key(&1) && !segs.is_empty() {
        // Spec 8.5c: segment 1 is gone and no opening frame names a trim floor. Nothing proves a trim.
        let path = main_dir.join(segment_name(1));
        ctx.corrupt(&path, 0, None, "segment 1 is missing and no segment has a valid opening frame".into())?;
    } else if !start_ok && (cert_pos(&lower_bound).is_some() || start != 1) {
        let path = main_dir.join(segment_name(start));
        ctx.corrupt(&path, 0, cert_pos(&lower_bound), "the certified segment is missing or not activated".into())?;
    }
    // Step 5's `ReapRef` checks come after the walk, against its final `reaped_through`. A failed check above the
    // certified position ends the valid prefix at that `ReapRef`, so the walk runs again up to it: frames after it,
    // a `Reaped` or `Trimmed` frame included, no longer count. Each rerun ends earlier, so this stops.
    let mut limit = None;
    let (walk, end) = loop {
        let mut walk = Walk::new(salt, walk_base, limit);
        let end = if start_ok { Some(walk.run(&segs, start, &mut ctx)?) } else { None };
        match check_refs(&reap, &walk, salt, &mut ctx)? {
            Some(cut) => limit = Some(cut),
            None => break (walk, end),
        }
    };
    max_generation = max_generation.max(walk.max_gen);
    let cert = walk.cert;
    let last = walk.last.or_else(|| cert_pos(&cert));

    // Step 5c. K, the final trim floor, is that of the frames the walk accepted, at or below the final E (5b). A
    // main segment may be missing only at or below K.
    let k = cert.trimmed_through;
    if let Some(e) = end
        && k >= e.segment_id
    {
        let path = main_dir.join(segment_name(e.segment_id));
        ctx.corrupt(&path, 0, cert_pos(&cert), format!("the trim floor {k} covers the end of the valid prefix"))?;
    }
    if start_ok && start > w && start - 1 > k {
        // The walk started above W: every id from W to the one below the walk start must be covered by the floor,
        // missing or not. Otherwise a segment was lost.
        let id = w.max(k + 1);
        ctx.corrupt(
            &main_dir.join(segment_name(id)),
            0,
            cert_pos(&lower_bound),
            format!("segment {id} is missing or cut off below the walk start {start}, above the trim floor {k}"),
        )?;
    }
    if cert_pos(&cert).is_some() {
        // Every segment above the floor up to the certified one must exist with an activated header.
        for id in k + 1..=cert.segment_id {
            match segs.get(&id) {
                Some(s) if matches!(s.head, Head::Active(_)) => {}
                Some(s) => ctx.corrupt(
                    &s.path,
                    0,
                    cert_pos(&cert),
                    "damaged or spare header at or below the certified position".into(),
                )?,
                None => ctx.corrupt(
                    &main_dir.join(segment_name(id)),
                    0,
                    cert_pos(&cert),
                    "missing segment at or below the certified position".into(),
                )?,
            }
        }
    }
    let e_at = end.unwrap_or(FrameAt { segment_id: 0, end_offset: 0 });
    if end.is_some() && e_at < cert_at(&cert) {
        let path = main_dir.join(segment_name(e_at.segment_id));
        ctx.corrupt(
            &path,
            e_at.end_offset,
            last,
            format!(
                "the valid prefix ends below the certified position {}",
                cert_pos(&cert).map_or("none".into(), |p| p.to_string())
            ),
        )?;
    }
    // Step 5d: conditions a to d from what the walk read, then the probe. A clean state skips the full scan,
    // except in inspect mode, which always runs it. `full_tail_scan` (a test environment's, for measuring Q2 only)
    // runs the full scan in place of the probe: a non-zero byte after E in E's segment is then condition e's crash.
    let probe = !env.full_tail_scan;
    let mut tail = match end {
        Some(_) => tail_state(&segs, &generations, &walk, e_at, last, probe)?,
        None => TailState::Crash(CrashReason::NoCloseMark),
    };
    let scan_for_e = tail == TailState::Clean && !probe;
    if tail != TailState::Clean || mode == Mode::Inspect || scan_for_e {
        let scan = scan_after(&segs, e_at, salt, last, mode == Mode::Inspect || scan_for_e, &mut ctx)?;
        max_generation = max_generation.max(scan.max_gen);
        if scan_for_e && scan.torn_tail {
            tail = TailState::Crash(CrashReason::ProbeNotZero);
        }
        if mode == Mode::Inspect
            && let Some(e) = end
            && scan.torn_tail
        {
            ctx.problems.push(format!(
                "{}: torn tail after offset {} (zeroed at the next open)",
                main_dir.join(segment_name(e.segment_id)).display(),
                e.end_offset
            ));
        }
    }
    let later_spares = match tail {
        TailState::Clean => {
            segs.values().filter(|s| s.id > e_at.segment_id && s.head == Head::Spare).map(|s| (s.id, s.size)).collect()
        }
        TailState::Crash(_) => Vec::new(),
    };

    if mode == Mode::Inspect {
        for (g, first) in &walk.gs_seen {
            if !generations.entries.iter().any(|e| e.generation == *g && e.first_seq == *first) {
                ctx.problems.push(format!("GenerationStart g{g} (first seq {first}) has no matching table entry"));
            }
        }
    }

    // The kept segments: above the floor, up to E's. Each `activated_at` comes from its header (spec 10).
    let catalog = Catalog {
        main: segs
            .values()
            .filter(|s| s.id > k && s.id <= e_at.segment_id)
            .filter_map(|s| match s.head {
                Head::Active(a) => Some(SegMeta {
                    id: s.id,
                    generation: a.generation,
                    first_seq: a.first_seq,
                    size: s.size,
                    activated_at: a.activated_at,
                }),
                _ => None,
            })
            .collect(),
        trimmed_through: k,
    };
    // Spec 8.5c: the leftovers of a trim cut between its marker and its unlinks, in any subset.
    let trim_leftovers: Vec<u64> = segs.keys().copied().filter(|&id| id <= k).collect();
    // Step 8's plan: which reap segments go, and which stay in the reap book.
    let named = walk.refs.iter().map(|r| r.r.reap_id).max().unwrap_or(0);
    let reap_next_id = reap.max_id.max(named) + 1;
    let mut reap_delete = Vec::new();
    let mut reap_spares = Vec::new();
    let mut reap_activated = BTreeMap::new();
    let mut reap_clock = 0;
    // The reap ids `ReapRef`s before the walk start name, read only if a damaged header needs it.
    let mut before: Option<Option<BTreeSet<u64>>> = None;
    for (&id, s) in &reap.segs {
        match s.head {
            // Intentionally deleted: whatever the file holds, it goes.
            _ if id <= cert.reaped_through => reap_delete.push(id),
            // Activated after everything certified and named by no accepted `ReapRef`: it holds only orphan bodies,
            // and its activation may exist in the page cache alone, written by a process that died before any sync
            // of it. Kept, a later power loss could turn it back into a spare with a stale body in it, which a clean
            // open would keep (C6). So it goes. A segment activated at or below the certified position has its
            // header on disk: the sync that certified a seq at or above its first seq synced the header as well.
            ReapHead::Active(a)
                if (a.generation, a.first_seq) > (cert.certified_generation, cert.certified_seq)
                    && !walk.refs.iter().any(|r| r.r.reap_id == id) =>
            {
                reap_delete.push(id);
            }
            ReapHead::Active(a) => {
                reap_activated.insert(id, a.expires_at);
                reap_clock = reap_clock.max(a.activated_at);
            }
            // No accepted `ReapRef` names it (the checks above end the prefix before one that does), and a stale
            // body in it is a secret to delete. A clean open may keep one (C6).
            ReapHead::Spare => {
                reap_delete.push(id);
                reap_spares.push((id, s.size));
            }
            ReapHead::Damaged(why) if why == FOREIGN_SALT => {
                ctx.corrupt(&s.path, 0, None, format!("reap segment: {why}"))?;
            }
            // Spec 8.8: deleted only when no `ReapRef` in the valid prefix names it, so deleting it loses nothing.
            ReapHead::Damaged(why) => {
                let unnamed = if walk.kept_refs().any(|r| r.r.reap_id == id) {
                    false
                } else if id >= lower_bound.next_reap_id {
                    // Allocated after the walk's starting checkpoint: no `ReapRef` before the walk can name it.
                    true
                } else {
                    let named = match &before {
                        Some(named) => named,
                        None => before.insert(refs_before(&segs, k + 1, start, salt, &mut ctx)?),
                    };
                    named.as_ref().is_some_and(|named| !named.contains(&id))
                };
                if unnamed {
                    if mode == Mode::Inspect {
                        ctx.problems.push(format!("{}: {why} (deleted at the next open)", s.path.display()));
                    }
                    reap_delete.push(id);
                } else {
                    ctx.corrupt(&s.path, 0, None, format!("reap segment: {why}"))?;
                }
            }
        }
    }
    let segments = if mode == Mode::Inspect { seg_infos(&segs, &walk, e_at, k) } else { Vec::new() };
    let next_seq = walk.next_seq.unwrap_or(1);

    if mode == Mode::Repair {
        if let Err(e) = hit(&env.failpoints, "recovery.after_validate") {
            return Err(Error::Io { path: dir.to_path_buf(), source: e });
        }
        // Steps 6 and 7 are the crash open's. A clean state changes nothing here: the clean open's C7 rewrites
        // what the walk read after the certified end offset, and its C6 removes the temporary files.
        let crash = tail != TailState::Clean;
        if crash {
            generations.rewrite(&*env.storage, &gen_path)?;
            repair(env, dir, &segs, e_at)?;
        }
        if let Err(e) = hit(&env.failpoints, "recovery.after_repair") {
            return Err(Error::Io { path: dir.to_path_buf(), source: e });
        }
        if crash && end.is_some() {
            recovery_sync(env, dir, &segs, &reap, &walk.refs, &cert, start, e_at)?;
        }
        if let Err(e) = hit(&env.failpoints, "recovery.after_sync") {
            return Err(Error::Io { path: dir.to_path_buf(), source: e });
        }
    }
    // Step 8 runs in open (`unlink_trim_leftovers`, then `reap_leftovers`), after this sync and never before it.
    let reap_delete = reap_delete.into_iter().map(|id| (id, reap.segs[&id].path.clone())).collect();

    Ok(Recovered {
        salt,
        generations,
        catalog,
        certified: cert,
        last,
        end: e_at,
        next_main_id: e_at.segment_id + 1,
        reap_next_id,
        reap_activated,
        reap_clock,
        reap_delete,
        reap_spares,
        tail,
        generation: walk.cur_gen,
        later_spares,
        trimmed_through: k,
        trim_leftovers,
        problems: ctx.problems,
        counts: walk.frame_counts,
        next_seq,
        max_generation,
        segments,
    })
}

/// Inspect mode without a usable `generations` file: the salt of the lowest-id main segment whose header is valid
/// (a header's CRC is salted with the salt it carries). `None` if there is no such segment.
fn salt_from_headers(env: &Env, main_dir: &Path) -> Result<Option<u64>> {
    let storage = &*env.storage;
    if !storage.exists(main_dir).map_err(io_err(main_dir))? {
        return Ok(None);
    }
    let mut ids: Vec<u64> = storage
        .list(main_dir)
        .map_err(io_err(main_dir))?
        .iter()
        .filter_map(|name| match parse_segment_name(name) {
            Some(SegName::Segment(id)) => Some(id),
            _ => None,
        })
        .collect();
    ids.sort_unstable();
    for id in ids {
        let path = main_dir.join(segment_name(id));
        let file = storage.open(&path, OpenMode::Read).map_err(io_err(&path))?;
        if file.len().map_err(io_err(&path))? < HEADER_LEN {
            continue;
        }
        let mut b = [0u8; HEADER_LEN as usize];
        file.read_exact_at(&mut b, 0).map_err(io_err(&path))?;
        if let HeaderParse::Valid(h) = SegmentHeader::decode(&b) {
            return Ok(Some(h.salt));
        }
    }
    Ok(None)
}

/// Step 3: lists `main/` and reads every header. A foreign salt is `Corrupt` and an unknown version
/// `UnsupportedFormat` wherever they are; other damage is judged against the certified position later.
fn read_headers(env: &Env, main_dir: &Path, salt: u64, mode: Mode, ctx: &mut Ctx) -> Result<BTreeMap<u64, Seg>> {
    let storage = &*env.storage;
    let open_mode = if mode == Mode::Repair { OpenMode::ReadWrite } else { OpenMode::Read };
    let mut segs = BTreeMap::new();
    for name in storage.list(main_dir).map_err(io_err(main_dir))? {
        let Some(SegName::Segment(id)) = parse_segment_name(&name) else {
            continue;
        };
        let path = main_dir.join(&name);
        let file = storage.open(&path, open_mode).map_err(io_err(&path))?;
        let size = file.len().map_err(io_err(&path))?;
        let mut head = Head::Damaged;
        let mut version = None;
        if size >= HEADER_LEN {
            let mut b = [0u8; HEADER_LEN as usize];
            file.read_exact_at(&mut b, 0).map_err(io_err(&path))?;
            match SegmentHeader::decode(&b) {
                HeaderParse::Valid(h) if h.salt != salt => {
                    ctx.corrupt(&path, 0, None, format!("segment header salt {:#x} is not this journal's", h.salt))?;
                }
                HeaderParse::Valid(h) if h.kind == SegmentKind::Main && h.id == id => {
                    head = h.activation.map_or(Head::Spare, Head::Active);
                    version = Some(h.version);
                }
                HeaderParse::UnsupportedVersion(v) => ctx.unsupported(&path, format!("segment format version {v}"))?,
                _ => {}
            }
        }
        segs.insert(id, Seg { id, path, file, size, head, version });
    }
    Ok(segs)
}

/// `ReapHead::Damaged` for a valid header with another journal's salt: `Corrupt` wherever it is, like a main one.
const FOREIGN_SALT: &str = "the header salt is not this journal's";

/// Lists `reap/` and reads every segment header. An unknown version is `UnsupportedFormat`; everything else is
/// judged after the walk, against the final `reaped_through`.
fn read_reap_dir(env: &Env, reap_dir: &Path, salt: u64, mode: Mode, ctx: &mut Ctx) -> Result<ReapDir> {
    let storage = &*env.storage;
    let open_mode = if mode == Mode::Repair { OpenMode::ReadWrite } else { OpenMode::Read };
    let mut out = ReapDir { dir: reap_dir.to_path_buf(), segs: BTreeMap::new(), max_id: 0 };
    if !storage.exists(reap_dir).map_err(io_err(reap_dir))? {
        return Ok(out);
    }
    for name in storage.list(reap_dir).map_err(io_err(reap_dir))? {
        let id = match parse_segment_name(&name) {
            Some(SegName::Segment(id)) => id,
            Some(SegName::Temp(id)) => {
                out.max_id = out.max_id.max(id);
                continue;
            }
            None => continue,
        };
        out.max_id = out.max_id.max(id);
        let path = reap_dir.join(&name);
        let file = storage.open(&path, open_mode).map_err(io_err(&path))?;
        let size = file.len().map_err(io_err(&path))?;
        let mut head = ReapHead::Damaged("the header is short");
        if size >= HEADER_LEN {
            let mut b = [0u8; HEADER_LEN as usize];
            file.read_exact_at(&mut b, 0).map_err(io_err(&path))?;
            head = match SegmentHeader::decode(&b) {
                HeaderParse::Valid(h) if h.salt != salt => ReapHead::Damaged(FOREIGN_SALT),
                HeaderParse::Valid(h) if h.kind == SegmentKind::Reap && h.id == id => {
                    h.activation.map_or(ReapHead::Spare, ReapHead::Active)
                }
                HeaderParse::Valid(_) => ReapHead::Damaged("the header names another kind or id"),
                HeaderParse::UnsupportedVersion(v) => {
                    ctx.unsupported(&path, format!("segment format version {v}"))?;
                    ReapHead::Damaged("unsupported format version")
                }
                HeaderParse::AllZero | HeaderParse::Damaged => ReapHead::Damaged("the header is damaged"),
            };
        }
        out.segs.insert(id, ReapSeg { path, file, size, head });
    }
    Ok(out)
}

/// Step 5's `ReapRef` checks, after the walk. Each `ReapRef` in the valid prefix must name a reap segment covered by
/// the final `reaped_through`, or one with a valid, activated header (with `expires-at`) holding a body frame whose
/// position and length match. A failure at or below the certified position is `Corrupt`. Above it, the first
/// failure ends the valid prefix: its frame start is returned, and the walk reruns up to it.
fn check_refs(reap: &ReapDir, walk: &Walk, salt: u64, ctx: &mut Ctx) -> Result<Option<FrameAt>> {
    for at in walk.kept_refs() {
        if at.r.reap_id <= walk.cert.reaped_through {
            continue;
        }
        let Some(detail) = check_ref(reap, at, salt)? else { continue };
        if at.end <= cert_at(&walk.cert) {
            let path = reap.dir.join(segment_name(at.r.reap_id));
            ctx.corrupt(&path, at.r.offset, Some(at.position), format!("{detail} (ReapRef at or below certified)"))?;
        } else {
            return Ok(Some(at.start));
        }
    }
    Ok(None)
}

/// Why `at`'s body is not where its `ReapRef` says, or its expiry is past its segment's `expires-at` (the writer
/// never puts a body there, spec 9), or `None` if neither.
fn check_ref(reap: &ReapDir, at: &RefAt, salt: u64) -> Result<Option<String>> {
    let r = &at.r;
    let Some(seg) = reap.segs.get(&r.reap_id) else {
        return Ok(Some(format!("reap segment {} is missing", r.reap_id)));
    };
    match seg.head {
        ReapHead::Active(a) if a.expires_at != 0 && r.expiry > a.expires_at => {
            return Ok(Some(format!(
                "the ReapRef expires after its segment (expiry {}, expires-at {})",
                r.expiry, a.expires_at
            )));
        }
        ReapHead::Active(a) if a.expires_at != 0 => {}
        ReapHead::Active(_) => return Ok(Some("the reap header has no expires-at".into())),
        ReapHead::Spare => return Ok(Some("the reap header was never activated".into())),
        ReapHead::Damaged(why) => return Ok(Some(format!("reap header: {why}"))),
    }
    let body_end = r.offset + FRAME_HEAD as u64 + u64::from(r.len);
    if r.offset < HEADER_LEN || body_end > seg.size {
        return Ok(Some("the reap body is past the end of its segment".into()));
    }
    // Bounded by the file size above, before anything is allocated.
    let mut buf = vec![0u8; FRAME_HEAD + r.len as usize];
    seg.file.read_exact_at(&mut buf, r.offset).map_err(io_err(&seg.path))?;
    let head: [u8; FRAME_HEAD] = buf[..FRAME_HEAD].try_into().unwrap();
    let matches = match parse_head(&head, true) {
        HeadParse::Frame { len, generation, seq, .. } => {
            len == r.len && generation == at.position.generation().get() && seq == at.position.seq()
        }
        _ => false,
    };
    if !matches {
        return Ok(Some("no reap body frame for this position at the ReapRef's offset".into()));
    }
    if !check_frame(salt, &head, &buf[FRAME_HEAD..]) {
        return Ok(Some("bad reap body checksum".into()));
    }
    Ok(None)
}

/// Step 8: the reap ids that `ReapRef`s in the main segments from `from` to before `start`, the segment the walk
/// starts in, name (spec 8.8). `from` is K + 1, the lowest segment above the trim floor: the leftovers at or below
/// it go in step 8 and are never read, and a `ReapRef` in a trimmed segment is gone with it. Read only for a damaged
/// reap header that the walk and the starting checkpoint cannot clear, so its cost (a read of that history) is paid
/// rarely. It walks with the walk's rules and stops at the start of `start`. `None` if it does not get there (damage
/// or a gap in that history): no id can then be ruled out.
fn refs_before(
    segs: &BTreeMap<u64, Seg>,
    from: u64,
    start: u64,
    salt: u64,
    ctx: &mut Ctx,
) -> Result<Option<BTreeSet<u64>>> {
    if start <= from {
        return Ok(Some(BTreeSet::new()));
    }
    if !matches!(segs.get(&from), Some(s) if matches!(s.head, Head::Active(_))) {
        return Ok(None);
    }
    let stop = FrameAt { segment_id: start, end_offset: HEADER_LEN };
    let mut walk = Walk::new(salt, nothing_certified(), Some(stop));
    let end = walk.run(segs, from, ctx)?;
    Ok((end == stop).then(|| walk.refs.iter().map(|r| r.r.reap_id).collect()))
}

/// The state in a segment's opening frame (a `Checkpoint` or `GenerationStart`), if it is valid.
fn opening_state(s: &Seg, salt: u64, ctx: &mut Ctx) -> Result<Option<CheckpointState>> {
    let off = HEADER_LEN;
    if off + FRAME_HEAD as u64 > s.size {
        return Ok(None);
    }
    let mut w = Window::new(&*s.file, s.size);
    let head: [u8; FRAME_HEAD] = w.get(off, FRAME_HEAD).map_err(io_err(&s.path))?.try_into().unwrap();
    let HeadParse::Frame { kind, codec, len, .. } = parse_head(&head, false) else {
        return Ok(None);
    };
    if u64::from(len) > s.size - off - FRAME_HEAD as u64 {
        return Ok(None);
    }
    let payload = w.get(off + FRAME_HEAD as u64, len as usize).map_err(io_err(&s.path))?;
    if !check_frame(salt, &head, payload) {
        return Ok(None);
    }
    if codec != 0 {
        ctx.unsupported(&s.path, format!("frame codec {codec} at offset {off}"))?;
        return Ok(None);
    }
    match decode_payload(kind, payload) {
        PayloadParse::Ok(Payload::Checkpoint(state)) => Ok(Some(state)),
        PayloadParse::Ok(Payload::GenerationStart(g)) => Ok(Some(g.state)),
        PayloadParse::Ok(_) => Ok(None),
        PayloadParse::Unsupported(why) => {
            ctx.unsupported(&s.path, format!("frame kind {kind} with {len} payload bytes at offset {off}: {why}"))?;
            Ok(None)
        }
    }
}

/// Per-segment counts for the inspector.
#[derive(Default, Clone, Copy)]
struct Counts {
    frames: u64,
    first: Option<Position>,
    last: Option<Position>,
}

/// The forward walk of step 4.
struct Walk {
    salt: u64,
    cert: CheckpointState,
    cur_gen: u64,
    next_seq: Option<u64>,
    last: Option<Position>,
    max_gen: u64,
    refs: Vec<RefAt>,
    /// Where a failed `ReapRef` check ended the valid prefix: the walk stops at this frame start.
    limit: Option<FrameAt>,
    /// `(generation, first seq)` of every `GenerationStart` met.
    gs_seen: Vec<(u64, u64)>,
    counts: BTreeMap<u64, Counts>,
    /// Set while the last frame accepted is a `Checkpoint` with `CLOSE_MARK`: its end and its state.
    close_mark: Option<(FrameAt, CheckpointState)>,
    /// Marks, `Withdrawn` and `Trimmed` frames accepted, for the inspector.
    frame_counts: FrameCounts,
}

/// How a segment's frames ended.
enum SegEnd {
    /// Zeros, or no room for another frame head: the prefix may continue in the next segment.
    Clean(u64),
    /// Something that is not a valid continuing frame.
    Stop(u64),
}

impl Walk {
    fn new(salt: u64, cert: CheckpointState, limit: Option<FrameAt>) -> Walk {
        Walk {
            salt,
            cert,
            cur_gen: 0,
            next_seq: None,
            last: None,
            max_gen: 0,
            refs: Vec::new(),
            limit,
            gs_seen: Vec::new(),
            counts: BTreeMap::new(),
            close_mark: None,
            frame_counts: FrameCounts::default(),
        }
    }

    /// The `ReapRef`s in segments above the walk's trim floor. A walk that starts in a trim leftover reads refs at or
    /// below it, and those are gone with their segment (spec 10): no check applies to them, and they name nothing.
    fn kept_refs(&self) -> impl Iterator<Item = &RefAt> {
        let floor = self.cert.trimmed_through;
        self.refs.iter().filter(move |r| r.start.segment_id > floor)
    }

    /// Walks from the start of segment `start` (activated) through the later activated segments. Returns E.
    fn run(&mut self, segs: &BTreeMap<u64, Seg>, start: u64, ctx: &mut Ctx) -> Result<FrameAt> {
        let mut id = start;
        let Head::Active(a) = segs[&start].head else { unreachable!("the caller checked") };
        self.cur_gen = a.generation;
        self.next_seq = Some(a.first_seq);
        // The start segment may open with a `GenerationStart` of its own header's generation.
        let mut need_gs: Option<u64> = None;
        let mut first_of_walk = true;
        // Where the segment before ended, while the walk tries to enter one an open made.
        let mut before = None;
        loop {
            let seg = &segs[&id];
            let ended = self.segment(seg, &mut need_gs, &mut first_of_walk, ctx)?;
            if need_gs.is_some()
                && let Some(prev) = before
            {
                // Spec 8.4: a segment of a later generation was made by an open, and the walk enters it only
                // through a valid `GenerationStart` as its first frame. Without one (the open crashed before it
                // was written), the walk ends in the segment before. Nothing of this segment was accepted.
                return Ok(prev);
            }
            let (off, clean) = match ended {
                SegEnd::Clean(off) => (off, true),
                SegEnd::Stop(off) => (off, false),
            };
            if clean && let Some(next) = segs.get(&(id + 1)) {
                // Zeros continue the prefix only if the next segment starts with the next seq (spec 8.4) and the
                // rest of this one is zero.
                if let Head::Active(a) = next.head
                    && Some(a.first_seq) == self.next_seq
                    && a.generation >= self.cur_gen
                    && rest_is_zero(seg, off)?
                {
                    if a.generation > self.cur_gen {
                        need_gs = Some(a.generation);
                        before = Some(FrameAt { segment_id: id, end_offset: off });
                    }
                    id += 1;
                    continue;
                }
            }
            return Ok(FrameAt { segment_id: id, end_offset: off });
        }
    }

    /// One segment's frames from just after its header.
    fn segment(
        &mut self,
        seg: &Seg,
        need_gs: &mut Option<u64>,
        first_of_walk: &mut bool,
        ctx: &mut Ctx,
    ) -> Result<SegEnd> {
        let mut w = Window::new(&*seg.file, seg.size);
        let mut off = HEADER_LEN;
        loop {
            if self.limit == Some(FrameAt { segment_id: seg.id, end_offset: off }) {
                return Ok(SegEnd::Stop(off));
            }
            if off + FRAME_HEAD as u64 > seg.size {
                return Ok(SegEnd::Clean(off));
            }
            let head: [u8; FRAME_HEAD] = w.get(off, FRAME_HEAD).map_err(io_err(&seg.path))?.try_into().unwrap();
            let (kind, codec, len, generation, seq) = match parse_head(&head, false) {
                HeadParse::Zero => return Ok(SegEnd::Clean(off)),
                HeadParse::Invalid => return Ok(SegEnd::Stop(off)),
                HeadParse::Frame { kind, codec, len, generation, seq } => (kind, codec, len, generation, seq),
            };
            // Bounded by the bytes left in the segment, not by `max_record`.
            if u64::from(len) > seg.size - off - FRAME_HEAD as u64 {
                return Ok(SegEnd::Stop(off));
            }
            let payload = w.get(off + FRAME_HEAD as u64, len as usize).map_err(io_err(&seg.path))?;
            if !check_frame(self.salt, &head, payload) {
                return Ok(SegEnd::Stop(off));
            }
            // A valid CRC with an unknown codec, kind or size is a newer format, never a torn tail.
            if codec != 0 {
                ctx.unsupported(&seg.path, format!("frame codec {codec} at offset {off}"))?;
                return Ok(SegEnd::Stop(off));
            }
            let payload = match decode_payload(kind, payload) {
                PayloadParse::Ok(payload) => payload,
                PayloadParse::Unsupported(why) => {
                    let detail = format!("frame kind {kind} with {len} payload bytes at offset {off}: {why}");
                    ctx.unsupported(&seg.path, detail)?;
                    return Ok(SegEnd::Stop(off));
                }
            };
            self.max_gen = self.max_gen.max(generation);
            let end = off + frame_len(len as usize) as u64;
            let at = FrameAt { segment_id: seg.id, end_offset: end };
            // The generation and seq rules.
            let next_seq = self.next_seq.unwrap_or(1);
            let ok = match payload {
                Payload::GenerationStart(g) => {
                    let higher = g.generation > self.cur_gen || (*first_of_walk && g.generation == self.cur_gen);
                    generation == g.generation
                        && g.first_seq == next_seq
                        && higher
                        // At least the generation in this segment's header (spec 8.4).
                        && need_gs.is_none_or(|want| want <= g.generation)
                }
                _ if need_gs.is_some() => false,
                // `Withdrawn` holds an issued position: it takes part in the seq rule like a record.
                Payload::Record(_) | Payload::ReapRef(_) | Payload::Withdrawn => {
                    generation == self.cur_gen && seq == next_seq
                }
                _ => generation == self.cur_gen,
            };
            if !ok {
                return Ok(SegEnd::Stop(off));
            }
            *first_of_walk = false;
            self.close_mark = match payload {
                Payload::Checkpoint(s) if seq == CLOSE_MARK => Some((at, s)),
                _ => None,
            };
            let fc = &mut self.frame_counts;
            match payload {
                Payload::Checkpoint(_) if seq == CLOSE_MARK => fc.close_marks += 1,
                Payload::Checkpoint(_) if seq == OPEN_MARK => fc.open_marks += 1,
                Payload::Withdrawn => fc.withdrawn += 1,
                Payload::Trimmed(_) => fc.trimmed += 1,
                _ => {}
            }
            let counts = self.counts.entry(seg.id).or_default();
            counts.frames += 1;
            match payload {
                Payload::Record(_) | Payload::ReapRef(_) => {
                    let p = Position::new(Generation::new(generation), seq);
                    counts.first.get_or_insert(p);
                    counts.last = Some(p);
                    self.last = Some(p);
                    self.next_seq = Some(seq + 1);
                    if let Payload::ReapRef(r) = payload {
                        let start = FrameAt { segment_id: seg.id, end_offset: off };
                        self.refs.push(RefAt { start, end: at, position: p, r });
                    }
                }
                Payload::Checkpoint(s) => raise(&mut self.cert, &s),
                Payload::Reaped(r) => {
                    self.cert.reaped_through = self.cert.reaped_through.max(r.through);
                    self.cert.clock_reading = self.cert.clock_reading.max(r.clock_reading);
                }
                Payload::GenerationStart(g) => {
                    raise(&mut self.cert, &g.state);
                    self.cur_gen = g.generation;
                    *need_gs = None;
                    self.gs_seen.push((g.generation, g.first_seq));
                }
                // No record has the position, but it was issued: the next seq follows it, and it counts as the
                // last position of the prefix.
                Payload::Withdrawn => {
                    self.last = Some(Position::new(Generation::new(generation), seq));
                    self.next_seq = Some(seq + 1);
                }
                Payload::Trimmed(t) => {
                    self.cert.trimmed_through = self.cert.trimmed_through.max(t.through);
                }
            }
            off = end;
        }
    }
}

/// Spec 8, "Clean or crash": the state is clean only if conditions a to e hold. Conditions a to d use only what the
/// walk read; the probe (e) is read only when they hold. `e` is where the walk ended, `last` the last position of
/// the valid prefix. With `probe` false (`TestEnv::full_tail_scan`) condition e is left to the full scan.
fn tail_state(
    segs: &BTreeMap<u64, Seg>,
    generations: &Generations,
    walk: &Walk,
    e: FrameAt,
    last: Option<Position>,
    probe: bool,
) -> Result<TailState> {
    // a: the last frame accepted is the close mark, and E is its end.
    let Some((_, mark)) = walk.close_mark.filter(|(at, _)| *at == e) else {
        return Ok(TailState::Crash(CrashReason::NoCloseMark));
    };
    // b: the mark certifies the last position of the walk. Its end offset may lie in an earlier segment.
    if cert_pos(&mark) != last {
        return Ok(TailState::Crash(CrashReason::MarkDoesNotCertifyLast));
    }
    // c: E's segment is the last activated one, and every later main segment is a valid spare of this journal (a
    // foreign salt is `Corrupt` already).
    if segs.range(e.segment_id + 1..).any(|(_, s)| s.head != Head::Spare) {
        return Ok(TailState::Crash(CrashReason::LaterSegmentNotSpare));
    }
    // d: no torn last table entry, and the table is at the walk's generation.
    if generations.torn_tail || generations.entries.last().map(|g| g.generation) != Some(walk.cur_gen) {
        return Ok(TailState::Crash(CrashReason::TableTornOrBehind));
    }
    // e: the probe, from E to `min(E + 1 MiB, end of the segment)`.
    let seg = &segs[&e.segment_id];
    let to = e.end_offset.saturating_add(PROBE).min(seg.size);
    if probe && e.end_offset < to {
        let mut buf = vec![0u8; (to - e.end_offset) as usize];
        seg.file.read_exact_at(&mut buf, e.end_offset).map_err(io_err(&seg.path))?;
        if buf.iter().any(|&b| b != 0) {
            return Ok(TailState::Crash(CrashReason::ProbeNotZero));
        }
    }
    Ok(TailState::Clean)
}

/// Whether every byte of `seg` from `off` on is zero.
fn rest_is_zero(seg: &Seg, off: u64) -> Result<bool> {
    let mut w = Window::new(&*seg.file, seg.size);
    let mut at = off;
    while at < seg.size {
        let n = (seg.size - at).min(CHUNK as u64) as usize;
        if w.get(at, n).map_err(io_err(&seg.path))?.iter().any(|&b| b != 0) {
            return Ok(false);
        }
        at += n as u64;
    }
    Ok(true)
}

/// What the step 5 scan found after E.
struct Scan {
    max_gen: u64,
    /// A non-zero byte after E in E's segment, looked for only when the caller asks (`check_torn`). The inspector's
    /// report uses it, and a clean open that runs this scan in place of the probe (`TestEnv::full_tail_scan`).
    /// Otherwise repair zeroes that range on every crash open whatever it reads (step 6).
    torn_tail: bool,
}

/// Step 5: every 8-byte offset after E in E's segment and in every later segment, whatever its header: a valid
/// `Checkpoint` (or `GenerationStart`) naming a position above E means certified records were lost.
fn scan_after(
    segs: &BTreeMap<u64, Seg>,
    e: FrameAt,
    salt: u64,
    last: Option<Position>,
    check_torn: bool,
    ctx: &mut Ctx,
) -> Result<Scan> {
    let mut scan = Scan { max_gen: 0, torn_tail: false };
    for seg in segs.values().filter(|s| s.id >= e.segment_id) {
        let from = if seg.id == e.segment_id { e.end_offset.max(HEADER_LEN) } else { HEADER_LEN };
        let mut w = Window::new(&*seg.file, seg.size);
        if seg.id == e.segment_id && check_torn {
            let mut at = from;
            while at < seg.size && !scan.torn_tail {
                let n = (seg.size - at).min(CHUNK as u64) as usize;
                scan.torn_tail = w.get(at, n).map_err(io_err(&seg.path))?.iter().any(|&b| b != 0);
                at += n as u64;
            }
        }
        let mut off = from.next_multiple_of(8);
        while off + FRAME_HEAD as u64 <= seg.size {
            let at = off;
            off += 8;
            let head: [u8; FRAME_HEAD] = w.get(at, FRAME_HEAD).map_err(io_err(&seg.path))?.try_into().unwrap();
            let HeadParse::Frame { kind, len, generation, .. } = parse_head(&head, false) else {
                continue;
            };
            if u64::from(len) > seg.size - at - FRAME_HEAD as u64 {
                continue;
            }
            let payload = w.get(at + FRAME_HEAD as u64, len as usize).map_err(io_err(&seg.path))?;
            if !check_frame(salt, &head, payload) {
                continue;
            }
            scan.max_gen = scan.max_gen.max(generation);
            // Only a `Checkpoint` or `GenerationStart` can show lost certified records, so other kinds are skipped.
            // An unknown kind (or size) is skipped too, not `UnsupportedFormat`: a newer writer's frame that
            // continued the prefix would have stopped the walk at E, and the walk reports it there. One found after
            // E lies in the lost tail, which step 6 zeroes; refusing to open over it would refuse a legal crash state.
            let state = match decode_payload(kind, payload) {
                PayloadParse::Ok(Payload::Checkpoint(s)) => s,
                PayloadParse::Ok(Payload::GenerationStart(g)) if kind == FrameKind::GenerationStart as u8 => g.state,
                _ => continue,
            };
            if cert_pos(&state) > last {
                // Reported where the valid prefix ends: the damage lies there or before.
                let (path, offset) = match segs.get(&e.segment_id) {
                    Some(s) => (s.path.as_path(), e.end_offset),
                    None => (seg.path.as_path(), at),
                };
                let detail = format!(
                    "the valid prefix ends here but a Checkpoint in {} at offset {at} certifies {}",
                    seg.path.display(),
                    cert_pos(&state).map_or("nothing".into(), |p| p.to_string())
                );
                ctx.corrupt(path, offset, last, detail)?;
            }
        }
    }
    Ok(scan)
}

/// Step 6: zero everything after E in E's segment, unlink every later main segment (spares included) from the
/// highest id down, remove leftover temp files and stale `generations.tmp`, then sync the directories.
///
/// `main/` is synced after each of those unlinks but the last, so a power loss leaves the later segments that are
/// still there as one run on top of E's. Unlinks that were not fsynced may persist in any order: a lower one kept
/// and a higher one lost would leave a hole below an activated segment, which the next open must read as a lost
/// segment (step 5c). This is a crash open's cost only, one directory sync per extra segment.
///
/// The zeros are written whatever the page cache shows. After a failed sync of an earlier open's zeros, the cache
/// reads zeros that are not on disk (spec 7); skipping "already zero" bytes would leave the stale tail on disk.
fn repair(env: &Env, dir: &Path, segs: &BTreeMap<u64, Seg>, e: FrameAt) -> Result<()> {
    let storage = &*env.storage;
    if let Some(seg) = segs.get(&e.segment_id) {
        let zeros = vec![0u8; CHUNK];
        let mut at = e.end_offset.max(HEADER_LEN);
        while at < seg.size {
            let n = (seg.size - at).min(CHUNK as u64) as usize;
            seg.file.write_all_at(&zeros[..n], at).map_err(io_err(&seg.path))?;
            at += n as u64;
        }
        seg.file.sync_data().map_err(io_err(&seg.path))?;
    }
    let main_dir = dir.join(MAIN_DIR);
    let mut later = segs.values().rev().filter(|s| s.id > e.segment_id).peekable();
    while let Some(seg) = later.next() {
        storage.remove_file(&seg.path).map_err(io_err(&seg.path))?;
        if later.peek().is_some() {
            storage.sync_dir(&main_dir).map_err(io_err(&main_dir))?;
        }
    }
    for sub in [MAIN_DIR, REAP_DIR] {
        let d = dir.join(sub);
        for name in storage.list(&d).map_err(io_err(&d))? {
            if let Some(SegName::Temp(_)) = parse_segment_name(&name) {
                let p = d.join(&name);
                storage.remove_file(&p).map_err(io_err(&p))?;
            }
        }
    }
    let tmp = dir.join(crate::open::GENERATIONS_TMP);
    if storage.exists(&tmp).map_err(io_err(&tmp))? {
        storage.remove_file(&tmp).map_err(io_err(&tmp))?;
        storage.sync_dir(dir).map_err(io_err(dir))?;
    }
    storage.sync_dir(&main_dir).map_err(io_err(&main_dir))?;
    let reap_dir = dir.join(REAP_DIR);
    storage.sync_dir(&reap_dir).map_err(io_err(&reap_dir))
}

/// Step 7: rewrite every byte range accepted above the certified position (frames, and the headers of segments in
/// that range; a segment before E's is rewritten to its end, zeros included), then sync each main segment from the
/// certified one to E's, and both directories. After a kill the dead process's pages may still be dirty; after a
/// failed sync they may be clean but missing on disk. Only the rewrite makes the latter dirty again. The zeros after
/// a predecessor's last frame can be such pages: an earlier open zeroed a torn frame there and its sync failed, so
/// this open's walk read zeros and went on to the next segment (gate 3 re-review).
///
/// Reap side first (spec 8.7, in the order of 5.3): the header and body frame of every reap segment a `ReapRef`
/// above the certified position names (unless `reaped_through` covers it), rewritten and synced before the main
/// segments, so a crash in between never leaves a synced `ReapRef` without its body.
///
/// `start` is the segment the walk started in. When a trim removed the certified segment, the walk started above it
/// (spec 8.4) and the main side begins at `start`, from its header: below it lie only trim leftovers, which the walk
/// did not read.
#[expect(clippy::too_many_arguments, reason = "one call site, the parts of one recovery")]
fn recovery_sync(
    env: &Env,
    dir: &Path,
    segs: &BTreeMap<u64, Seg>,
    reap: &ReapDir,
    refs: &[RefAt],
    cert: &CheckpointState,
    start: u64,
    e: FrameAt,
) -> Result<()> {
    let storage = &*env.storage;
    let mut touched = BTreeMap::new();
    // Refs in trim leftovers are skipped as `check_refs` skips them (`Walk::kept_refs`).
    let kept = |at: &&RefAt| at.start.segment_id > cert.trimmed_through;
    for at in refs.iter().filter(kept).filter(|at| at.end > cert_at(cert) && at.r.reap_id > cert.reaped_through) {
        // `check_refs` accepted it, so the segment exists and the body lies inside it.
        let seg = &reap.segs[&at.r.reap_id];
        if touched.insert(at.r.reap_id, seg).is_none() {
            rewrite(&*seg.file, &seg.path, 0, HEADER_LEN)?;
        }
        let end = (at.r.offset + frame_len(at.r.len as usize) as u64).min(seg.size);
        rewrite(&*seg.file, &seg.path, at.r.offset, end)?;
    }
    for seg in touched.values() {
        seg.file.sync_data().map_err(io_err(&seg.path))?;
    }
    for seg in segs.values().filter(|s| s.id >= cert.segment_id.max(start) && s.id <= e.segment_id) {
        let end = if seg.id == e.segment_id { e.end_offset } else { seg.size };
        let from = if seg.id == cert.segment_id { cert.end_offset.min(end) } else { 0 };
        if seg.id != cert.segment_id {
            rewrite(&*seg.file, &seg.path, 0, HEADER_LEN)?;
        }
        rewrite(&*seg.file, &seg.path, from.max(HEADER_LEN), end)?;
        seg.file.sync_data().map_err(io_err(&seg.path))?;
    }
    for sub in [MAIN_DIR, REAP_DIR] {
        let d = dir.join(sub);
        storage.sync_dir(&d).map_err(io_err(&d))?;
    }
    Ok(())
}

/// Step 8 and C8, the trim leftovers: unlink the main segments `ids` in `main_dir`, lowest id first, then fsync
/// `main_dir`. The caller runs it after the recovery sync (step 7) or C7's sync, never before: that sync is what
/// makes the `Trimmed` frame naming them durable (spec 8.8). Nothing to unlink: no call at all.
pub(crate) fn unlink_trim_leftovers(env: &Env, main_dir: &Path, ids: &[u64]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let storage = &*env.storage;
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    for id in ids {
        let path = main_dir.join(segment_name(id));
        hit(&env.failpoints, "open.trim_leftovers.before_unlink").map_err(io_err(&path))?;
        storage.remove_file(&path).map_err(io_err(&path))?;
    }
    hit(&env.failpoints, "open.trim_leftovers.before_dir_sync").map_err(io_err(main_dir))?;
    storage.sync_dir(main_dir).map_err(io_err(main_dir))
}

/// Reads `a..b` and writes the same bytes back, in chunks.
fn rewrite(file: &dyn StorageFile, path: &Path, a: u64, b: u64) -> Result<()> {
    let mut at = a;
    let mut buf = Vec::new();
    while at < b {
        let n = (b - at).min(CHUNK as u64) as usize;
        buf.resize(n, 0);
        file.read_exact_at(&mut buf, at).map_err(io_err(path))?;
        file.write_all_at(&buf, at).map_err(io_err(path))?;
        at += n as u64;
    }
    Ok(())
}

/// The inspector's view of each main segment. Those at or below the trim floor `k` are trim leftovers.
fn seg_infos(segs: &BTreeMap<u64, Seg>, walk: &Walk, e: FrameAt, k: u64) -> Vec<SegInfo> {
    segs.values()
        .map(|s| {
            let c = walk.counts.get(&s.id).copied().unwrap_or_default();
            let state = match s.head {
                _ if s.id <= k => "trimmed",
                Head::Active(_) if s.id <= e.segment_id => "activated",
                Head::Active(_) => "beyond-prefix",
                Head::Spare => "spare",
                Head::Damaged => "damaged",
            };
            let (frames, first, last, version) = (c.frames, c.first, c.last, s.version);
            SegInfo { path: s.path.clone(), id: s.id, state, frames, first, last, version }
        })
        .collect()
}

#[cfg(all(test, feature = "fault-injection"))]
mod tests {
    use super::*;
    use crate::env::TestEnv;
    use crate::failpoint::FailAction;
    use crate::storage::{SimOp, Storage};

    #[test]
    fn unlink_trim_leftovers_goes_lowest_first_then_syncs_the_directory() {
        let (test_env, sim, _clock) = TestEnv::sim(3);
        let env = Env::from(&test_env);
        let main = Path::new("/j").join(MAIN_DIR);
        sim.create_dir(Path::new("/j")).unwrap();
        sim.create_dir(&main).unwrap();
        for id in 1..=4 {
            let f = sim.open(&main.join(segment_name(id)), OpenMode::CreateNew).unwrap();
            f.write_all_at(&[1; 64], 0).unwrap();
            f.sync_data().unwrap();
        }
        for d in [Path::new("/"), Path::new("/j"), &main] {
            sim.sync_dir(d).unwrap();
        }
        let exists = |id| sim.exists(&main.join(segment_name(id))).unwrap();
        let fail = FailAction::Error(io::ErrorKind::Other);

        // Nothing to unlink: no call at all.
        let dir_syncs = sim.op_count(SimOp::SyncDir);
        unlink_trim_leftovers(&env, &main, &[]).unwrap();
        assert_eq!(sim.op_count(SimOp::SyncDir), dir_syncs);
        assert_eq!(env.failpoints.hits("open.trim_leftovers.before_unlink"), 0);

        // Given out of order, segment 1 goes first: the second unlink fails and only 1 is gone.
        env.failpoints.set("open.trim_leftovers.before_unlink", fail, 1);
        assert!(matches!(unlink_trim_leftovers(&env, &main, &[3, 1, 2]), Err(Error::Io { .. })));
        assert_eq!((exists(1), exists(2), exists(3)), (false, true, true));
        assert_eq!(sim.op_count(SimOp::SyncDir), dir_syncs, "a directory sync after a failed unlink");

        // A failure before the directory sync: the unlinks are made, the sync is not.
        env.failpoints.set("open.trim_leftovers.before_dir_sync", fail, 0);
        assert!(matches!(unlink_trim_leftovers(&env, &main, &[2]), Err(Error::Io { .. })));
        assert!(!exists(2));
        assert_eq!(sim.op_count(SimOp::SyncDir), dir_syncs);

        // Then one directory sync after the last unlink; after a power loss every unlink stays done.
        unlink_trim_leftovers(&env, &main, &[3]).unwrap();
        assert_eq!(sim.op_count(SimOp::SyncDir), dir_syncs + 1);
        let trace = sim.trace();
        assert!(trace[trace.len() - 2].starts_with("remove ") && trace[trace.len() - 2].ends_with(&segment_name(3)));
        assert!(trace[trace.len() - 1].starts_with("sync_dir ") && trace[trace.len() - 1].ends_with(MAIN_DIR));
        sim.power_loss(9);
        assert_eq!((1..=4).filter(|&id| exists(id)).collect::<Vec<u64>>(), vec![4]);
    }
}
