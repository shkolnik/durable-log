//! The sync thread (spec 6.4): fixed-rate ticks, capture under the book lock, `sync_data` reap then main files,
//! a `Checkpoint` through the writer, then publish `durable`.

use std::sync::Arc;

use crate::env::Env;
use crate::state::{Shared, SyncOpts, WriterHandle};

/// The sync thread's body. The caller's spawn wrapper holds the `ThreadGuard` (which calls `thread_done`), runs this
/// under `catch_unwind` and signals exit. Idle waits are `Clock::sleep_until(next, &shared.sync_kick)` only; a
/// woken tick never blocks on anything that waits for time (the idle-wait rule).
pub(crate) fn run_sync(shared: Arc<Shared>, env: Env, opts: SyncOpts, writer: WriterHandle) {
    let _ = (shared, env, opts, writer);
    todo!()
}
