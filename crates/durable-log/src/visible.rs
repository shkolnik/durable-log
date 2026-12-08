//! The visible end (spec 11, R3) and the classification of a position against it, shared by reads and barriers.

use std::sync::atomic::Ordering;

use crate::error::Result;
use crate::format::generations::PosClass;
use crate::journal::{Inner, Journal};
use crate::position::Position;

impl Journal {
    /// The last visible position: the newest record a read would reach, or `None` while the journal holds none.
    /// Reads no file.
    pub fn visible(&self) -> Option<Position> {
        todo!("gate 1 unit B")
    }

    /// Returns once the visible end is above `seen` (`None` is below every position), with that end. Returns
    /// `Closed` or `Failed` once the journal has ended and nothing above `seen` became visible.
    pub async fn visible_after(&self, seen: Option<Position>) -> Result<Option<Position>> {
        let _ = seen;
        todo!("gate 1 unit B")
    }
}

/// The seq this open issues next: one past the visible end in this generation, or one past a position an
/// observer holds that is not visible yet.
pub(crate) fn next_seq_to_issue(inner: &Inner) -> u64 {
    let visible_next = match inner.shared.visible.borrow().last {
        Some(last) if last.generation() == inner.generation => last.seq() + 1,
        _ => inner.generations.entries.last().map_or(1, |e| e.first_seq),
    };
    // A position an observer holds is issued even before it is visible.
    let offered = inner.shared.offered.load(Ordering::SeqCst);
    if offered > 0 { visible_next.max(offered + 1) } else { visible_next }
}

/// Whether `p` survived, was lost, or was never issued by this journal.
pub(crate) fn classify_position(inner: &Inner, p: Position) -> PosClass {
    inner.generations.classify(p, next_seq_to_issue(inner))
}
