//! Open: create a new journal (gate 2); recover an existing one (gate 3).

use std::path::Path;

use crate::env::Env;
use crate::error::Result;
use crate::journal::Journal;
use crate::options::Options;

/// Validates `options`, creates or recovers the journal in `dir`, and starts its threads. Until gate 3, an existing
/// journal returns `UnsupportedFormat`. All I/O errors carry the path.
pub(crate) fn open_journal(dir: &Path, options: Options, env: Env) -> Result<Journal> {
    let _ = (dir, options, env);
    todo!()
}
