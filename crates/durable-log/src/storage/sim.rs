//! A simulated page cache and disk (spec 16). Feature `fault-injection` only.
//!
//! Writes go to the cache and mark 512-byte sectors dirty. `sync_data` copies a file's dirty sectors to disk. A failed
//! `sync_data` (injected) marks them clean without copying. Namespace changes (create, rename, remove) are durable
//! only after `sync_dir` of the parent. See the implementation plan, gate 1 unit C, for every rule.

use std::io;
use std::path::Path;
use std::sync::Arc;

use super::{LockGuard, OpenMode, Storage, StorageFile};

/// What happens at a crash point.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Crash {
    Kill,
    PowerLoss(u64),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum SimOp {
    Write,
    SyncData,
    SyncDir,
    Rename,
    Remove,
    Create,
    Read,
    Open,
}

pub struct SimStorage {
    _model: (),
}

impl SimStorage {
    pub fn new() -> Arc<SimStorage> {
        todo!("G1 unit C")
    }
    /// Every handle opened so far fails later calls; locks are released; the cache is kept, still dirty.
    pub fn kill(&self) {
        todo!("G1 unit C")
    }
    /// Kill, then keep a seeded subset of unsynced sectors per file and a seeded prefix-closed subset of unsynced
    /// directory operations; the cache becomes the disk.
    pub fn power_loss(&self, seed: u64) {
        let _ = seed;
        todo!("G1 unit C")
    }
    /// At the n-th storage call from now, that call fails and the crash happens.
    pub fn crash_at_op(&self, n: u64, then: Crash) {
        let _ = (n, then);
        todo!("G1 unit C")
    }
    /// One shot.
    pub fn fail_next(&self, op: SimOp, path_contains: &str, kind: io::ErrorKind) {
        let _ = (op, path_contains, kind);
        todo!("G1 unit C")
    }
    /// Until `clear_faults`.
    pub fn fail_while(&self, op: SimOp, path_contains: &str, kind: io::ErrorKind) {
        let _ = (op, path_contains, kind);
        todo!("G1 unit C")
    }
    pub fn clear_faults(&self) {
        todo!("G1 unit C")
    }
    pub fn short_write_next(&self, path_contains: &str, keep: usize) {
        let _ = (path_contains, keep);
        todo!("G1 unit C")
    }
    /// In cache and on disk.
    pub fn flip_bit(&self, path: &Path, offset: u64, bit: u8) {
        let _ = (path, offset, bit);
        todo!("G1 unit C")
    }
    /// The durable bytes.
    pub fn read_disk(&self, path: &Path) -> Option<Vec<u8>> {
        let _ = path;
        todo!("G1 unit C")
    }
    /// A new model whose cache and disk are both this model's disk.
    pub fn disk_snapshot(&self) -> Arc<SimStorage> {
        todo!("G1 unit C")
    }
    pub fn read_cache(&self, path: &Path) -> Option<Vec<u8>> {
        let _ = path;
        todo!("G1 unit C")
    }
    pub fn op_count(&self, op: SimOp) -> u64 {
        let _ = op;
        todo!("G1 unit C")
    }
    /// Live `StorageFile` handles.
    pub fn open_handles(&self) -> usize {
        todo!("G1 unit C")
    }
    /// The last 10,000 calls, for failure dumps.
    pub fn trace(&self) -> Vec<String> {
        todo!("G1 unit C")
    }
}

impl Storage for SimStorage {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        let _ = path;
        todo!("G1 unit C")
    }
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>> {
        let _ = (path, mode);
        todo!("G1 unit C")
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let _ = (from, to);
        todo!("G1 unit C")
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let _ = path;
        todo!("G1 unit C")
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        let _ = dir;
        todo!("G1 unit C")
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        let _ = path;
        todo!("G1 unit C")
    }
    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        let _ = path;
        todo!("G1 unit C")
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let _ = dir;
        todo!("G1 unit C")
    }
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>> {
        let _ = path;
        todo!("G1 unit C")
    }
    fn fs_type(&self, path: &Path) -> Option<String> {
        let _ = path;
        todo!("G1 unit C")
    }
}
