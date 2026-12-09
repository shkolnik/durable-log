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
    /// The caller's observer panicked; the record was not appended. `position` is the position the observer was
    /// given. It is burned: a `Withdrawn` frame holds it, reads skip it as a gap, and no record ever takes it.
    ObserverPanicked { position: Position },
    /// The position was issued but lost in a crash before it became durable.
    PositionLost { position: Position, generation_ended_at: Option<Position> },
    /// The position was never issued by this journal.
    UnknownPosition(Position),
    /// The position is below the trim floor: a trim dropped its segment (R10). `first_kept` is the lowest position
    /// that can still be read; pass it to `Start::AtOrAfter`.
    Trimmed { first_kept: Position },
    /// Data at or below the certified position is damaged.
    Corrupt(Box<CorruptDetail>),
    /// The files use a format version or frame kind this build does not know.
    UnsupportedFormat { path: PathBuf, detail: String },
    /// The journal directory is on a network or host-shared filesystem and `Options::allow_network_fs` is not set.
    UnsupportedFilesystem { path: PathBuf, fs_type: String },
    /// An option is out of range.
    InvalidOptions(String),
    /// Bytes or text that do not decode as a position.
    InvalidPosition(String),
    /// An I/O error, with the path it concerns.
    Io { path: PathBuf, source: std::io::Error },
}

/// Where and what the corruption is.
#[derive(Debug)]
#[non_exhaustive]
pub struct CorruptDetail {
    pub path: PathBuf,
    pub offset: u64,
    pub position: Option<Position>,
    pub detail: String,
}

/// Why the journal failed.
#[derive(Debug)]
#[non_exhaustive]
pub struct FailCause {
    pub what: String,
    pub path: Option<PathBuf>,
    pub source: Option<std::io::Error>,
}

/// The crate's result type.
pub type Result<T> = std::result::Result<T, Error>;

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Locked => f.write_str("the journal is locked by another handle"),
            Error::Closed => f.write_str("the journal is closed"),
            Error::Failed(cause) => write!(f, "the journal failed and must be reopened: {cause}"),
            Error::NoSpace => f.write_str("no space left on the device"),
            Error::TooLarge { len, max } => write!(f, "record of {len} bytes is larger than max_record ({max})"),
            Error::NoReapTtl => f.write_str("reapable record appended but no reap_ttl is set"),
            Error::ObserverPanicked { position } => {
                write!(f, "the observer panicked at position {position}; the record was not appended")
            }
            Error::PositionLost { position, generation_ended_at: Some(end) } => {
                write!(f, "position {position} was lost in a crash; its generation ended at {end}")
            }
            Error::PositionLost { position, generation_ended_at: None } => {
                write!(f, "position {position} was lost in a crash; no record of its generation survived")
            }
            Error::UnknownPosition(position) => write!(f, "position {position} was never issued by this journal"),
            Error::Trimmed { first_kept } => {
                write!(f, "the position was trimmed; the first kept position is {first_kept}")
            }
            Error::Corrupt(d) => {
                write!(f, "corrupt data in {} at offset {}", d.path.display(), d.offset)?;
                if let Some(position) = d.position {
                    write!(f, " (position {position})")?;
                }
                write!(f, ": {}", d.detail)
            }
            Error::UnsupportedFormat { path, detail } => {
                write!(f, "unsupported format in {}: {detail}", path.display())
            }
            Error::UnsupportedFilesystem { path, fs_type } => {
                write!(f, "{} is on a {fs_type} filesystem, which is refused without allow_network_fs", path.display())
            }
            Error::InvalidOptions(msg) => write!(f, "invalid options: {msg}"),
            Error::InvalidPosition(msg) => write!(f, "invalid position: {msg}"),
            Error::Io { path, source } => write!(f, "I/O error on {}: {source}", path.display()),
        }
    }
}

/// For callers that only branch on the kind of error (R14).
impl Error {
    /// True for [`Error::Closed`]: the journal is closing or closed; reopen to go on.
    pub fn is_closed(&self) -> bool {
        matches!(self, Error::Closed)
    }

    /// True for [`Error::Failed`]: the journal failed for good; reopen to go on.
    pub fn is_failed(&self) -> bool {
        matches!(self, Error::Failed(_))
    }

    /// True for [`Error::NoSpace`]: the disk is full; the journal stays open and may be retried.
    pub fn is_no_space(&self) -> bool {
        matches!(self, Error::NoSpace)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io { source, .. } => Some(source),
            Error::Failed(cause) => cause.source.as_ref().map(|e| e as _),
            _ => None,
        }
    }
}

impl std::fmt::Display for FailCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.what)?;
        if let Some(path) = &self.path {
            write!(f, " ({})", path.display())?;
        }
        if let Some(source) = &self.source {
            write!(f, ": {source}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::position::Generation;
    use std::error::Error as _;

    fn io(kind: std::io::ErrorKind) -> std::io::Error {
        std::io::Error::new(kind, "boom")
    }

    #[test]
    fn display_is_one_line_and_names_paths() {
        let p = Position::new(Generation::new(8), 103);
        let all = [
            Error::Locked,
            Error::Closed,
            Error::Failed(Arc::new(FailCause {
                what: "sync failed".into(),
                path: Some("/j/seg-1".into()),
                source: Some(io(std::io::ErrorKind::Other)),
            })),
            Error::NoSpace,
            Error::TooLarge { len: 10, max: 5 },
            Error::NoReapTtl,
            Error::ObserverPanicked { position: p },
            Error::PositionLost { position: p, generation_ended_at: Some(p) },
            Error::PositionLost { position: p, generation_ended_at: None },
            Error::UnknownPosition(p),
            Error::Trimmed { first_kept: p },
            Error::Corrupt(Box::new(CorruptDetail {
                path: "/j/seg-2".into(),
                offset: 4096,
                position: Some(p),
                detail: "bad crc".into(),
            })),
            Error::UnsupportedFormat { path: "/j/seg-3".into(), detail: "version 9".into() },
            Error::InvalidOptions("sync_interval must be between 10 ms and 5 s".into()),
            Error::InvalidPosition("x".into()),
            Error::Io { path: "/j/seg-4".into(), source: io(std::io::ErrorKind::NotFound) },
        ];
        for e in &all {
            let s = e.to_string();
            assert!(!s.is_empty() && !s.contains('\n'), "{e:?}: {s:?}");
        }
        assert!(all[2].to_string().contains("/j/seg-1"));
        assert!(all[2].to_string().contains("sync failed"));
        assert!(all[7].to_string().contains("g8.103"));
        assert!(all[10].to_string().contains("g8.103"));
        assert!(all[11].to_string().contains("/j/seg-2"));
        assert!(all[12].to_string().contains("/j/seg-3"));
        assert!(all[15].to_string().contains("/j/seg-4"));
    }

    #[test]
    fn source_is_the_io_error() {
        let e = Error::Io { path: "/j".into(), source: io(std::io::ErrorKind::NotFound) };
        assert_eq!(e.source().unwrap().to_string(), "boom");
        let with = Error::Failed(Arc::new(FailCause {
            what: "w".into(),
            path: None,
            source: Some(io(std::io::ErrorKind::Other)),
        }));
        assert_eq!(with.source().unwrap().to_string(), "boom");
        let without = Error::Failed(Arc::new(FailCause { what: "w".into(), path: None, source: None }));
        assert!(without.source().is_none());
        assert!(Error::Closed.source().is_none());
    }

    /// One value of every variant, with its name.
    fn every_variant() -> Vec<(&'static str, Error)> {
        let p = Position::from_parts(1, 2);
        let cause = || Arc::new(FailCause { what: "x".into(), path: None, source: None });
        vec![
            ("Locked", Error::Locked),
            ("Closed", Error::Closed),
            ("Failed", Error::Failed(cause())),
            ("NoSpace", Error::NoSpace),
            ("TooLarge", Error::TooLarge { len: 2, max: 1 }),
            ("NoReapTtl", Error::NoReapTtl),
            ("ObserverPanicked", Error::ObserverPanicked { position: p }),
            ("PositionLost", Error::PositionLost { position: p, generation_ended_at: None }),
            ("UnknownPosition", Error::UnknownPosition(p)),
            ("Trimmed", Error::Trimmed { first_kept: p }),
            (
                "Corrupt",
                Error::Corrupt(Box::new(CorruptDetail {
                    path: PathBuf::from("/j"),
                    offset: 0,
                    position: None,
                    detail: "x".into(),
                })),
            ),
            ("UnsupportedFormat", Error::UnsupportedFormat { path: PathBuf::from("/j"), detail: "x".into() }),
            (
                "UnsupportedFilesystem",
                Error::UnsupportedFilesystem { path: PathBuf::from("/j"), fs_type: "nfs".into() },
            ),
            ("InvalidOptions", Error::InvalidOptions("x".into())),
            ("InvalidPosition", Error::InvalidPosition("x".into())),
            ("Io", Error::Io { path: PathBuf::from("/j"), source: std::io::Error::other("x") }),
        ]
    }

    /// The match has no wildcard: a new variant fails to compile here until `every_variant` lists it.
    fn listed(e: &Error) -> bool {
        match e {
            Error::Locked
            | Error::Closed
            | Error::Failed(_)
            | Error::NoSpace
            | Error::TooLarge { .. }
            | Error::NoReapTtl
            | Error::ObserverPanicked { .. }
            | Error::PositionLost { .. }
            | Error::UnknownPosition(_)
            | Error::Trimmed { .. }
            | Error::Corrupt(_)
            | Error::UnsupportedFormat { .. }
            | Error::UnsupportedFilesystem { .. }
            | Error::InvalidOptions(_)
            | Error::InvalidPosition(_)
            | Error::Io { .. } => true,
        }
    }

    #[test]
    fn error_kind_helpers() {
        let all = every_variant();
        assert_eq!(all.len(), 16);
        for (name, e) in &all {
            assert!(listed(e));
            assert_eq!(e.is_closed(), *name == "Closed", "is_closed on {name}");
            assert_eq!(e.is_failed(), *name == "Failed", "is_failed on {name}");
            assert_eq!(e.is_no_space(), *name == "NoSpace", "is_no_space on {name}");
        }
    }
}
