//! The `Journal` handle and its append API (spec 6, 12 and 13).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::env::Env;
use crate::error::Result;
use crate::format::generations::Generations;
use crate::options::Options;
use crate::position::{Generation, Position};
use crate::preparer::Preparer;
use crate::read::ReadState;
use crate::state::{Shared, WriterHandle};
use crate::storage::LockGuard;

/// Which log a record belongs to.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Class {
    /// Kept until the journal is deleted.
    Durable,
    /// Removed once `Options::reap_ttl` has passed.
    Reapable,
}

/// An open journal. Cheap to clone; every clone is the same journal.
#[derive(Clone)]
pub struct Journal {
    pub(crate) inner: Arc<Inner>,
}

/// Counters and facts about an open journal.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Info {
    /// The generation this open started.
    pub generation: Generation,
    /// The filesystem type holding the journal, if known.
    pub fs_type: Option<String>,
    /// Times the writer waited for a spare segment.
    pub spare_waits: u64,
    pub syncs: u64,
    pub appends: u64,
    /// `Checkpoint` frames skipped for lack of room.
    pub skipped_checkpoints: u64,
}

/// What every `Journal` clone shares.
pub(crate) struct Inner {
    pub shared: Arc<Shared>,
    pub writer: WriterHandle,
    pub main_preparer: Arc<Preparer>,
    /// The generations file as loaded or created at open; classifies earlier-generation positions.
    pub generations: Generations,
    /// The generation this open started.
    pub generation: Generation,
    /// Byte admission (spec 6.1): `queue_bytes` permits.
    pub admission: Arc<tokio::sync::Semaphore>,
    pub options: Options,
    pub env: Env,
    pub dir: PathBuf,
    pub fs_type: Option<String>,
    /// One per thread; each sends its outcome as it exits. `close` takes and awaits them.
    pub exits: Mutex<Vec<tokio::sync::oneshot::Receiver<Result<()>>>>,
    /// Held until `close` drops it, or the threads exit after the last handle drops.
    pub lock: Mutex<Option<Box<dyn LockGuard>>>,
    pub read: ReadState,
}

impl Journal {
    /// Opens or creates the journal in `dir`. Blocking: tokio callers wrap it in `spawn_blocking`.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Journal> {
        crate::open::open_journal(dir.as_ref(), options, Env::real())
    }

    /// `open` with a test environment. Feature `fault-injection` only; not a stable API.
    #[cfg(feature = "fault-injection")]
    #[doc(hidden)]
    pub fn open_with(dir: impl AsRef<Path>, options: Options, env: &crate::env::TestEnv) -> Result<Journal> {
        crate::open::open_journal(dir.as_ref(), options, Env::from(env))
    }

    /// Appends a record. Returns once it is visible to readers, not once it is durable.
    pub async fn append(&self, record: Vec<u8>, class: Class) -> Result<Position> {
        let _ = (record, class);
        todo!()
    }

    /// `append`, running `observer` on the writer thread with the assigned position before the reply.
    pub async fn append_observed(
        &self,
        record: Vec<u8>,
        class: Class,
        observer: impl FnOnce(Position) + Send + 'static,
    ) -> Result<Position> {
        let _ = (record, class, observer);
        todo!()
    }

    /// `append`, then `wait_durable` on its position.
    pub async fn append_durable(&self, record: Vec<u8>, class: Class) -> Result<Position> {
        let _ = (record, class);
        todo!()
    }

    /// Returns once `position` is durable, or an error if the journal failed or the position was lost or never
    /// issued.
    pub async fn wait_durable(&self, position: Position) -> Result<()> {
        let _ = position;
        todo!()
    }

    /// The highest position certified durable, if any.
    pub fn durable(&self) -> Option<Position> {
        todo!()
    }

    pub fn info(&self) -> Info {
        todo!()
    }

    /// Drains accepted appends, certifies them on disk, stops the threads and releases the lock (spec 12).
    pub async fn close(self) -> Result<()> {
        todo!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_is_clone_send_sync() {
        fn check<T: Clone + Send + Sync + 'static>() {}
        check::<Journal>();
    }
}
