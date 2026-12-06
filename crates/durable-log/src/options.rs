//! Journal options (spec section 13).

use std::time::Duration;

use crate::error::Result;

/// Options for opening a journal. `Options::default()` gives the documented defaults.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Options {
    pub sync_interval: Duration,
    pub sync_trigger_bytes: u64,
    pub segment_size: u64,
    pub reap_segment_size: u64,
    pub max_record: usize,
    pub queue_bytes: usize,
    pub max_batch_bytes: usize,
    pub reap_ttl: Option<Duration>,
    pub reap_roll: Option<Duration>,
    pub reap_interval: Duration,
    pub spare_segments: usize,
    pub open_files: usize,
    pub index_cache_segments: usize,
}

impl Default for Options {
    fn default() -> Self {
        todo!("G1 unit A")
    }
}

impl Options {
    /// Checks every rule; the error names the field.
    pub fn validate(&self) -> Result<()> {
        todo!("G1 unit A")
    }

    /// `reap_roll`, or `reap_ttl / 16` clamped to 10 s ..= 10 min. `None` when no TTL is set.
    pub(crate) fn effective_reap_roll(&self) -> Option<Duration> {
        todo!("G1 unit A")
    }
}
