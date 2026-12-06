//! The spare segment preparer (spec 6.3): keeps `spares` pre-filled, synced, renamed segments ready per kind.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use crate::clock::Kick;
use crate::env::Env;
use crate::error::FailCause;
use crate::format::header::SegmentKind;
use crate::storage::StorageFile;

/// A ready segment: header written, zero-filled to `size`, synced, renamed and its directory synced.
pub(crate) struct Spare {
    pub id: u64,
    pub file: Arc<dyn StorageFile>,
    pub size: u64,
}

/// Why `take` returned no spare.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SpareError {
    DiskFull,
    Stopped,
}

/// The outcome of `wait_ready`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ReadyWait {
    Ready,
    Kicked,
    DiskFull,
    Stopped,
}

/// The preparer thread and its queue of spares.
pub(crate) struct Preparer {
    state: Mutex<PrepState>,
    changed: Condvar,
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Guarded by `Preparer::state`.
struct PrepState {
    ready: VecDeque<Spare>,
    disk_full: bool,
    stopped: bool,
}

impl Preparer {
    /// Starts the thread. It holds a `ThreadGuard` (which calls `thread_done`). Its ENOSPC backoff waits only in
    /// `Clock::sleep_until` (the idle-wait rule). Errors other than ENOSPC go to `on_failure`.
    // The arguments mirror the plan's signature; a settings struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        env: &Env,
        dir: &Path,
        kind: SegmentKind,
        salt: u64,
        next_id: u64,
        size: u64,
        spares: usize,
        on_failure: Arc<dyn Fn(FailCause) + Send + Sync>,
    ) -> Preparer {
        let _ = (env, dir, kind, salt, next_id, size, spares, on_failure);
        todo!()
    }

    /// Blocks until a spare is ready, or returns `DiskFull` while the flag is set, or `Stopped`.
    pub fn take(&self) -> Result<Spare, SpareError> {
        todo!()
    }

    /// A ready spare, without blocking.
    pub fn try_take(&self) -> Option<Spare> {
        todo!()
    }

    /// Blocks until a spare is ready, `kick` fires, the disk is full, or the preparer stops. A wait for work, so it
    /// is allowed under the idle-wait rule.
    pub fn wait_ready(&self, kick: &Kick) -> ReadyWait {
        let _ = kick;
        todo!()
    }

    /// Set on ENOSPC; cleared when a spare of this kind is queued.
    pub fn disk_full(&self) -> bool {
        todo!()
    }

    /// Removes the spare's file (G5: cancelled dedicated segments).
    pub fn discard(&self, spare: Spare) {
        let _ = spare;
        todo!()
    }

    /// Idempotent. The thread is joined in `Drop`.
    pub fn stop(&self) {
        todo!()
    }
}
