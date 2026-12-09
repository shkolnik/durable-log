//! The clean open (spec 8, "Clean open", C6 to C9): the last run closed cleanly, so the open keeps its generation,
//! its next seq and its spares, writes one small range with the open mark, and starts the threads.

use std::path::Path;

use crate::Journal;
use crate::env::Env;
use crate::error::Result;
use crate::open::FsInfo;
use crate::options::Options;
use crate::recovery::Recovered;
use crate::storage::LockGuard;

/// C6 to C9 on a locked `dir` whose recovery found a clean state (`rec.tail` is `TailState::Clean`). Ends in
/// `open::start_threads` with a `Boot` that has `opened_clean` set and the kept spares; C8 is
/// `open::reap_leftovers` with the kept reap spare's id.
#[expect(unused_variables, reason = "gate 2 unit D writes the clean open")]
pub(crate) fn clean_open(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    fs: FsInfo,
    rec: Recovered,
) -> Result<Journal> {
    todo!("gate 2 unit D: the clean open")
}
