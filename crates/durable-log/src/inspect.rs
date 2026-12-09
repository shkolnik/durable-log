//! The read-only inspector (spec 14): no lock, read-only opens, every problem collected, never a write.

use std::path::{Path, PathBuf};

use crate::env::Env;
use crate::error::{Error, Result};
use crate::format::frame::{FRAME_HEAD, HeadParse, check_frame, frame_len, parse_head};
use crate::format::header::{HEADER_LEN, HeaderParse, SegmentHeader, SegmentKind};
use crate::format::names::{GENERATIONS, MAIN_DIR, REAP_DIR, SegName, parse_segment_name};
use crate::position::{Generation, Position};
use crate::recovery::{Mode, TailState, recover};
use crate::storage::OpenMode;

/// What the inspector found in a journal directory.
#[derive(Clone, Debug)]
pub struct InspectReport {
    /// Every main and reap segment file, main first, in id order.
    pub segments: Vec<SegmentReport>,
    /// The generations table: each generation and its first seq.
    pub generations: Vec<(Generation, u64)>,
    /// The highest position certified durable on disk.
    pub certified: Option<Position>,
    /// The last record of the valid prefix.
    pub last: Option<Position>,
    /// Damage, leftovers and inconsistencies, one line each, with path and byte offset.
    pub problems: Vec<String>,
    /// `(id, version)` of every main segment with a valid header: the format version of the build that prepared
    /// the file (1 for v1, 2 for this revision).
    pub header_versions: Vec<(u64, u16)>,
    /// Open marks (`Checkpoint` frames with seq 2) in the valid prefix.
    pub open_marks: u64,
    /// Close marks (`Checkpoint` frames with seq 1) in the valid prefix.
    pub close_marks: u64,
    /// `Withdrawn` frames in the valid prefix: positions given to an observer that panicked.
    pub withdrawn: u64,
    /// `Trimmed` frames in the valid prefix.
    pub trimmed: u64,
    /// The trim floor (R10): main segments with an id at or below it were dropped on purpose. 0 if nothing was
    /// trimmed. Leftovers at or below it (a crash came between the marker and the unlink) have the state
    /// `"trimmed"`; the next open removes them.
    pub trimmed_through: u64,
    /// The lowest position that can still be read: the first position of the lowest kept segment. `None` if
    /// nothing was trimmed.
    pub first_kept: Option<Position>,
    /// How the last run stopped, as the next open would decide (spec 8, "Clean or crash"): `"clean"` (the next
    /// open continues the generation) or `"crash"` (it starts a new one).
    pub state: &'static str,
    /// For `"crash"`, the first of the conditions a to e that does not hold, named by its letter and a few words.
    pub crash_reason: Option<&'static str>,
}

/// One segment file.
#[derive(Clone, Debug)]
pub struct SegmentReport {
    pub path: PathBuf,
    /// `"main"` or `"reap"`.
    pub kind: &'static str,
    pub id: u64,
    /// `"activated"`, `"beyond-prefix"` (activated, after the end of the valid prefix), `"spare"` or `"damaged"`;
    /// for a main segment also `"trimmed"` (a trim leftover at or below `trimmed_through`; the next open deletes it);
    /// for a reap segment also `"reaped"` (a `Reaped` frame covers it; the next open deletes it). Reap problems
    /// (a `ReapRef` without its body, a damaged header) are in `problems`.
    pub state: &'static str,
    /// Valid frames (main: in the valid prefix; reap: from the start of the segment).
    pub frames: u64,
    pub first: Option<Position>,
    pub last: Option<Position>,
}

/// Reads the journal in `dir` without taking its lock or changing anything, and reports what it holds. It reads
/// every segment, so it finds damage in old history that `open` does not read. Never prints record bytes.
///
/// Blocking: tokio callers wrap it in `spawn_blocking`.
pub fn inspect(dir: impl AsRef<Path>) -> Result<InspectReport> {
    inspect_env(dir.as_ref(), &Env::real())
}

/// `inspect` with a test environment. Feature `fault-injection` only; not a stable API.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub fn inspect_with(dir: impl AsRef<Path>, env: &crate::env::TestEnv) -> Result<InspectReport> {
    inspect_env(dir.as_ref(), &Env::from(env))
}

fn inspect_env(dir: &Path, env: &Env) -> Result<InspectReport> {
    let storage = &*env.storage;
    let exists = |path: &Path| storage.exists(path).map_err(|source| Error::Io { path: path.to_path_buf(), source });
    // Without `generations` but with segments, recovery reports what the segments hold (salt from their headers).
    if !exists(&dir.join(GENERATIONS))? && !exists(&dir.join(MAIN_DIR))? {
        return Err(Error::UnsupportedFormat { path: dir.to_path_buf(), detail: "no generations file".into() });
    }
    let rec = recover(env, dir, Mode::Inspect)?;
    let (state, crash_reason) = match rec.tail {
        TailState::Clean => ("clean", None),
        TailState::Crash(reason) => ("crash", Some(reason.as_str())),
    };
    let header_versions = rec.segments.iter().filter_map(|s| Some((s.id, s.version?))).collect();
    let mut segments: Vec<SegmentReport> = rec
        .segments
        .into_iter()
        .map(|s| SegmentReport {
            path: s.path,
            kind: "main",
            id: s.id,
            state: s.state,
            frames: s.frames,
            first: s.first,
            last: s.last,
        })
        .collect();
    segments.extend(reap_segments(env, dir, rec.salt, rec.certified.reaped_through)?);
    let certified = (rec.certified.certified_generation > 0)
        .then(|| Position::new(Generation::new(rec.certified.certified_generation), rec.certified.certified_seq));
    Ok(InspectReport {
        segments,
        generations: rec.generations.entries.iter().map(|e| (Generation::new(e.generation), e.first_seq)).collect(),
        certified,
        last: rec.last,
        problems: rec.problems,
        header_versions,
        open_marks: rec.counts.open_marks,
        close_marks: rec.counts.close_marks,
        withdrawn: rec.counts.withdrawn,
        trimmed: rec.counts.trimmed,
        trimmed_through: rec.trimmed_through,
        first_kept: rec.catalog.first_kept(),
        state,
        crash_reason,
    })
}

/// Reap segments: header state and the valid body frames from the start. Recovery checks them against the
/// `ReapRef`s and reports what fails.
fn reap_segments(env: &Env, dir: &Path, salt: u64, reaped_through: u64) -> Result<Vec<SegmentReport>> {
    let storage = &*env.storage;
    let reap_dir = dir.join(REAP_DIR);
    let io = |path: &Path| {
        let path = path.to_path_buf();
        move |source| Error::Io { path, source }
    };
    if !storage.exists(&reap_dir).map_err(io(&reap_dir))? {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for name in storage.list(&reap_dir).map_err(io(&reap_dir))? {
        let Some(SegName::Segment(id)) = parse_segment_name(&name) else {
            continue;
        };
        let path = reap_dir.join(&name);
        let file = storage.open(&path, OpenMode::Read).map_err(io(&path))?;
        let size = file.len().map_err(io(&path))?;
        let mut report = SegmentReport {
            path: path.clone(),
            kind: "reap",
            id,
            state: "damaged",
            frames: 0,
            first: None,
            last: None,
        };
        if size >= HEADER_LEN {
            let mut b = [0u8; HEADER_LEN as usize];
            file.read_exact_at(&mut b, 0).map_err(io(&path))?;
            if let HeaderParse::Valid(h) = SegmentHeader::decode(&b)
                && h.kind == SegmentKind::Reap
                && h.salt == salt
            {
                report.state = if h.activation.is_some() { "activated" } else { "spare" };
            }
        }
        if id <= reaped_through {
            report.state = "reaped";
        }
        let mut off = HEADER_LEN;
        while off + FRAME_HEAD as u64 <= size {
            let mut head = [0u8; FRAME_HEAD];
            file.read_exact_at(&mut head, off).map_err(io(&path))?;
            let HeadParse::Frame { len, generation, seq, .. } = parse_head(&head, true) else {
                break;
            };
            if u64::from(len) > size - off - FRAME_HEAD as u64 {
                break;
            }
            let mut body = vec![0u8; len as usize];
            file.read_exact_at(&mut body, off + FRAME_HEAD as u64).map_err(io(&path))?;
            if !check_frame(salt, &head, &body) {
                break;
            }
            let p = Position::new(Generation::new(generation), seq);
            report.frames += 1;
            report.first.get_or_insert(p);
            report.last = Some(p);
            off += frame_len(len as usize) as u64;
        }
        out.push(report);
    }
    Ok(out)
}
