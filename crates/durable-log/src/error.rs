//! Errors (spec section 13).

use std::path::PathBuf;
use std::sync::Arc;

use crate::position::Position;

/// Every error the journal returns.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Another handle, in this process or another, holds the journal's lock.
    Locked,
    /// The journal is closing or closed.
    Closed,
    /// The journal failed; the cause is sticky and the journal must be reopened.
    Failed(Arc<FailCause>),
    /// The disk is full; the journal stays open and accepts appends again when space returns.
    NoSpace,
    /// The record is larger than `Options::max_record`.
    TooLarge { len: usize, max: usize },
    /// A reapable record was appended but no `Options::reap_ttl` is set.
    NoReapTtl,
    /// The caller's observer panicked; the record was not appended.
    ObserverPanicked,
    /// The position was issued but lost in a crash before it became durable.
    PositionLost { position: Position, generation_ended_at: Option<Position> },
    /// The position was never issued by this journal.
    UnknownPosition(Position),
    /// Data at or below the certified position is damaged.
    Corrupt(Box<CorruptDetail>),
    /// The files use a format version or frame kind this build does not know.
    UnsupportedFormat { path: PathBuf, detail: String },
    /// An option is out of range.
    InvalidOptions(String),
    /// Bytes or text that do not decode as a position.
    InvalidPosition(String),
    /// An I/O error, with the path it concerns.
    Io { path: PathBuf, source: std::io::Error },
}

/// Where and what the corruption is.
#[derive(Debug)]
pub struct CorruptDetail {
    pub path: PathBuf,
    pub offset: u64,
    pub position: Option<Position>,
    pub detail: String,
}

/// Why the journal failed.
#[derive(Debug)]
pub struct FailCause {
    pub what: String,
    pub path: Option<PathBuf>,
    pub source: Option<std::io::Error>,
}

/// The crate's result type.
pub type Result<T> = std::result::Result<T, Error>;

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = f;
        todo!("G1 unit A")
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        todo!("G1 unit A")
    }
}

impl std::fmt::Display for FailCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = f;
        todo!("G1 unit A")
    }
}
