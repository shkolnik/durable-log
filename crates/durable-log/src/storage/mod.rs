//! The storage seam: every file operation goes through [`Storage`], so tests can swap in [`SimStorage`].

use std::io;
use std::path::Path;
use std::sync::Arc;

mod real;
#[cfg(feature = "fault-injection")]
mod sim;

pub(crate) use real::RealStorage;
#[cfg(feature = "fault-injection")]
pub use sim::{Crash, SimOp, SimStorage, UnlinkLoss};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OpenMode {
    Read,
    ReadWrite,
    /// Read and write; the file must not exist.
    CreateNew,
}

pub trait Storage: Send + Sync + 'static {
    /// `AlreadyExists` is an error.
    fn create_dir(&self, path: &Path) -> io::Result<()>;
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    /// File names in `dir`, sorted.
    fn list(&self, dir: &Path) -> io::Result<Vec<String>>;
    fn exists(&self, path: &Path) -> io::Result<bool>;
    fn is_dir(&self, path: &Path) -> io::Result<bool>;
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    /// `sync_dir` with its two steps told apart: the outer result is the open of `dir`, the inner one its sync. The
    /// default reports every error as the sync's.
    fn open_and_sync_dir(&self, dir: &Path) -> io::Result<io::Result<()>> {
        Ok(self.sync_dir(dir))
    }
    /// Creates the file if needed; `WouldBlock` if another holder has it.
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>>;
    /// The filesystem type holding `path`; real storage reads the longest mount prefix in `/proc/self/mountinfo`.
    fn fs_type(&self, path: &Path) -> Option<String>;
}

// A segment file is never empty once created, so `is_empty` would only invite misuse.
#[allow(clippy::len_without_is_empty)]
pub trait StorageFile: Send + Sync {
    /// Test seam only: production reads use `read_exact_at`.
    #[cfg(any(test, feature = "fault-injection"))]
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    /// `UnexpectedEof` past the end.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;
    /// A short write is an error.
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn len(&self) -> io::Result<u64>;
}

/// Dropping the guard releases the lock.
pub trait LockGuard: Send {}
