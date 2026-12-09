//! Retention: dropping whole old main segments behind a durable `Trimmed` marker (R10, spec 10).

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::error::{Error, FailCause, Result};
use crate::failpoint::hit;
use crate::format::header::SegmentKind;
use crate::format::names::{MAIN_DIR, segment_name};
use crate::journal::{Inner, Journal};
use crate::position::{Generation, Position};
use crate::state::{Catalog, InternalReply, InternalReq, SegMeta};

/// What a trim call dropped.
#[non_exhaustive]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TrimReport {
    /// The lowest position that can still be read after the call, `None` if nothing was ever trimmed. It may name a
    /// gap; pass it to `Start::AtOrAfter`.
    pub first_kept: Option<Position>,
    /// Main segments this call removed. 0 when the call could drop nothing.
    pub segments_removed: u64,
    /// The lengths of the files this call removed.
    pub bytes_freed: u64,
}

// The failure points of a trim, in the order the call hits them.
/// Under the gate, before the `Trimmed` request goes to the writer.
pub(crate) const BEFORE_FRAME: &str = "trim.before_frame";
/// The `Trimmed` frame is written, not yet synced.
pub(crate) const AFTER_FRAME: &str = "trim.after_frame";
/// The frame is synced; nothing is unlinked and the catalog is unchanged.
pub(crate) const AFTER_SYNC: &str = "trim.after_sync";
/// The catalog without the segments is published; nothing is unlinked.
pub(crate) const AFTER_CATALOG: &str = "trim.after_catalog";
/// After each unlink, before the next one or the directory sync.
pub(crate) const BETWEEN_UNLINKS: &str = "trim.between_unlinks";
pub(crate) const BEFORE_DIR_SYNC: &str = "trim.before_dir_sync";
pub(crate) const AFTER_DIR_SYNC: &str = "trim.after_dir_sync";

impl Journal {
    /// Drops the oldest whole main segments whose every position is below `position` (spec 10). Blocking: tokio
    /// callers wrap it in `spawn_blocking`.
    ///
    /// `position` is taken by its order only, so a lost, unknown-generation or already trimmed position is accepted.
    /// A position above the next seq to be issued in the current generation, or in a generation above the table's
    /// last, is `UnknownPosition` and nothing is trimmed. The next seq itself is accepted: it drops everything that
    /// can be dropped. The active segment and the segment that holds the end of the certified prefix are never
    /// dropped. Returns `NoSpace` when there is no room for the `Trimmed` marker, and `Closed` or `Failed` as appends
    /// do. An I/O error returns `Failed` with that cause. It fails the journal too, unless a `close` had already
    /// committed: then only the trim fails, and the next open removes what is left.
    ///
    /// The grain is a whole segment: a call that can drop nothing returns a report with `segments_removed` 0. The
    /// marker is synced before the first file is removed, so a crash leaves the old history or the trimmed one,
    /// and the next open finishes the trim. Afterwards reads below the new floor return `Trimmed`, and
    /// [`TrimReport::first_kept`] is the position to read on from with `Start::AtOrAfter`.
    pub fn trim_before(&self, position: Position) -> Result<TrimReport> {
        trim(&self.inner, Target::Before(position))
    }

    /// Drops the oldest whole main segments whose every record is at least `age` old in journal time (spec 10): a
    /// segment goes when the segment after it was activated at least `age` ago. Blocking: tokio callers wrap it in
    /// `spawn_blocking`. The other rules and errors are those of [`Journal::trim_before`].
    ///
    /// A record is kept for at least `age`, and at most `age` plus the time its segment and the next took to fill.
    /// Journal time never goes back but follows the system clock forward: a forward step of the system clock makes
    /// every later call drop early, by the size of the step. A consumer that must not lose a record to a clock step
    /// uses [`Journal::trim_before`]. `Duration::ZERO` drops every segment the rules allow; `Duration::MAX` drops
    /// nothing.
    pub fn trim_older_than(&self, age: Duration) -> Result<TrimReport> {
        trim(&self.inner, Target::OlderThan(age))
    }
}

#[derive(Clone, Copy, Debug)]
enum Target {
    Before(Position),
    OlderThan(Duration),
}

/// One trim, in the order of spec 10. The gate is held from before the request to the end of the unlinks.
fn trim(inner: &Inner, target: Target) -> Result<TrimReport> {
    let shared = &inner.shared;
    let _gate = lock(&shared.trim_gate);
    // A trim needs a durable marker first: nothing is asked of a failed or closed journal. While `Closing`, the
    // writer still serves the request in front of the close mark, or answers `Closed` after it (spec 12).
    shared.check_open_or_closing()?;
    if let Target::Before(p) = target
        && is_unknown(inner, p)
    {
        return Err(Error::UnknownPosition(p));
    }
    let catalog = lock(&shared.catalog).clone();
    let Some(through) = target_through(&catalog, target, shared.journal_clock.now_wall()) else {
        return Ok(nothing(&catalog));
    };
    let main_dir = inner.dir.join(MAIN_DIR);
    hit(&inner.env.failpoints, BEFORE_FRAME).map_err(|e| fail(inner, "trim before its frame", &main_dir, e))?;

    // Step 1: the `Trimmed` frame through the priority slot, then its sync.
    let (tx, rx) = sync_channel(1);
    // Only trims use this slot and the gate serializes them, so it is free. A writer that is gone drops the request,
    // and the reply channel tells.
    inner.writer.internal(InternalReq::Trimmed(through, tx));
    let at = match rx.recv() {
        Ok(InternalReply::Written(at)) => at,
        Ok(InternalReply::NoRoom) => return Err(Error::NoSpace),
        Ok(InternalReply::Closed) => return Err(Error::Closed),
        // The writer's clamp left nothing new to drop.
        Ok(InternalReply::Unchanged) => return Ok(nothing(&lock(&shared.catalog).clone())),
        Err(_) => return Err(refusal(inner)),
    };
    // The writer clamped `through`; this is what the frame covers.
    let through = shared.trim_written.load(Ordering::SeqCst);
    hit(&inner.env.failpoints, AFTER_FRAME).map_err(|e| fail(inner, "trim after its frame", &main_dir, e))?;
    // `Closed` when the sync thread exits first: the frame may never be synced, so nothing is unlinked. The next
    // open finishes or drops this trim.
    shared.synced.wait_covers(SegmentKind::Main, &at, shared)?;
    hit(&inner.env.failpoints, AFTER_SYNC).map_err(|e| fail(inner, "trim after its sync", &main_dir, e))?;

    // Step 2: new reads treat the segments as gone.
    let dropped: Vec<SegMeta> = {
        let mut current = lock(&shared.catalog);
        let mut next = (**current).clone();
        let dropped = next.main.iter().filter(|s| s.id <= through).copied().collect();
        next.main.retain(|s| s.id > through);
        next.trimmed_through = next.trimmed_through.max(through);
        *current = Arc::new(next);
        dropped
    };
    hit(&inner.env.failpoints, AFTER_CATALOG).map_err(|e| fail(inner, "trim after its catalog", &main_dir, e))?;

    // Step 3: unlink lowest id first, then sync the directory. A reader that opened a file before its eviction keeps
    // its handle until its batch ends.
    let storage = &inner.env.storage;
    for seg in &dropped {
        let path = main_dir.join(segment_name(seg.id));
        storage.remove_file(&path).map_err(|e| fail(inner, "unlink a trimmed segment", &path, e))?;
        inner.read.evict(SegmentKind::Main, seg.id);
        hit(&inner.env.failpoints, BETWEEN_UNLINKS).map_err(|e| fail(inner, "trim between unlinks", &path, e))?;
    }
    hit(&inner.env.failpoints, BEFORE_DIR_SYNC).map_err(|e| fail(inner, "trim before the dir sync", &main_dir, e))?;
    if !dropped.is_empty() {
        storage.sync_dir(&main_dir).map_err(|e| fail(inner, "sync the main directory after a trim", &main_dir, e))?;
    }
    hit(&inner.env.failpoints, AFTER_DIR_SYNC).map_err(|e| fail(inner, "trim after the dir sync", &main_dir, e))?;
    Ok(TrimReport {
        first_kept: lock(&shared.catalog).first_kept(),
        segments_removed: dropped.len() as u64,
        bytes_freed: dropped.iter().map(|s| s.size).sum(),
    })
}

/// Spec 10: a position above the next seq to be issued in the current generation, or in a generation above the
/// table's last, was never issued. Every other position is taken by its order.
fn is_unknown(inner: &Inner, p: Position) -> bool {
    let last = inner.generations.entries.last().map_or(inner.generation.get(), |e| e.generation);
    let g = p.generation().get();
    g > last || (p.generation() == inner.generation && p.seq() > crate::visible::next_seq_to_issue(inner))
}

/// The highest kept id the rule for `target` allows, before the writer's clamp: the end of the longest run of
/// segments from the oldest kept one where the segment after each one meets the rule. `None` if the oldest kept
/// segment cannot go. The last segment in the catalog (the active one) is never a candidate.
fn target_through(catalog: &Catalog, target: Target, now: i64) -> Option<u64> {
    let goes = |next: &SegMeta| match target {
        Target::Before(p) => Position::new(Generation::new(next.generation), next.first_seq) <= p,
        // Saturating: `Duration::MAX` drops nothing, `Duration::ZERO` everything the other rules allow.
        Target::OlderThan(age) => {
            next.activated_at <= now.saturating_sub(i64::try_from(age.as_nanos()).unwrap_or(i64::MAX))
        }
    };
    catalog.main.windows(2).take_while(|pair| goes(&pair[1])).last().map(|pair| pair[0].id)
}

fn nothing(catalog: &Catalog) -> TrimReport {
    TrimReport { first_kept: catalog.first_kept(), segments_removed: 0, bytes_freed: 0 }
}

/// Fails the journal (spec 10: any I/O error in the steps of a trim) and returns this error to the caller, whatever
/// the lifecycle says. Once the writer committed to the close mark, or the journal is closed, the journal does not
/// fail (spec 12, gate 3 decision): every record is certified, and the next open finishes the trim.
fn fail(inner: &Inner, what: &str, path: &std::path::Path, source: std::io::Error) -> Error {
    let path: PathBuf = path.to_path_buf();
    Error::Failed(inner.shared.fail_trim(FailCause { what: what.into(), path: Some(path), source: Some(source) }))
}

/// `Failed` or `Closed`, whichever the lifecycle says (`Closed` while it still reads `Open` or `Closing`).
fn refusal(inner: &Inner) -> Error {
    match inner.shared.failed() {
        Some(cause) => Error::Failed(cause),
        None => Error::Closed,
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}
