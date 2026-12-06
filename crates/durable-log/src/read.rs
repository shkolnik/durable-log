//! Reads, the handle cache and the sparse index. Filled in by gate 4.

use crate::options::Options;

/// Reader state kept in the journal's `Inner`. Gate 4 adds its fields.
pub(crate) struct ReadState;

impl ReadState {
    pub(crate) fn new(options: &Options) -> ReadState {
        let _ = options;
        ReadState
    }
}
