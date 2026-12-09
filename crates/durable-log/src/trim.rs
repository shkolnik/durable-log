//! Retention: dropping whole old main segments behind a durable `Trimmed` marker (R10, spec 10).

use std::time::Duration;

use crate::error::Result;
use crate::journal::Journal;
use crate::position::Position;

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

// The failure points of a trim, in the order the call hits them (gate 3 unit A places them).
#[expect(dead_code, reason = "gate 3 unit A hits it")]
pub(crate) const BEFORE_FRAME: &str = "trim.before_frame";
/// The `Trimmed` frame is written, not yet synced.
#[expect(dead_code, reason = "gate 3 unit A hits it")]
pub(crate) const AFTER_FRAME: &str = "trim.after_frame";
#[expect(dead_code, reason = "gate 3 unit A hits it")]
pub(crate) const AFTER_SYNC: &str = "trim.after_sync";
#[expect(dead_code, reason = "gate 3 unit A hits it")]
pub(crate) const AFTER_CATALOG: &str = "trim.after_catalog";
#[expect(dead_code, reason = "gate 3 unit A hits it")]
pub(crate) const BETWEEN_UNLINKS: &str = "trim.between_unlinks";
#[expect(dead_code, reason = "gate 3 unit A hits it")]
pub(crate) const BEFORE_DIR_SYNC: &str = "trim.before_dir_sync";
#[expect(dead_code, reason = "gate 3 unit A hits it")]
pub(crate) const AFTER_DIR_SYNC: &str = "trim.after_dir_sync";

impl Journal {
    /// Drops the oldest whole main segments whose every position is below `position` (spec 10). Blocking: tokio
    /// callers wrap it in `spawn_blocking`.
    ///
    /// `position` is taken by its order only, so a lost, unknown-generation or already trimmed position is accepted.
    /// A position above the next seq to be issued in the current generation, or in a generation above the table's
    /// last, is `UnknownPosition` and nothing is trimmed. The active segment and the segment that holds the end of
    /// the certified prefix are never dropped. Returns `NoSpace` when there is no room for the `Trimmed` marker, and
    /// `Closed` or `Failed` as appends do.
    pub fn trim_before(&self, position: Position) -> Result<TrimReport> {
        let _ = position;
        todo!("gate 3 unit A")
    }

    /// Drops the oldest whole main segments whose every record is older than `age` in journal time (spec 10): a
    /// segment goes when the segment after it was activated at least `age` ago. Blocking: tokio callers wrap it in
    /// `spawn_blocking`. The other rules and errors are those of [`Journal::trim_before`].
    pub fn trim_older_than(&self, age: Duration) -> Result<TrimReport> {
        let _ = age;
        todo!("gate 3 unit A")
    }
}
