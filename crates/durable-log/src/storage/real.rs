//! Storage backed by std.

use std::io;
use std::path::Path;
use std::sync::Arc;

use super::{LockGuard, OpenMode, Storage, StorageFile};

pub(crate) struct RealStorage;

impl Storage for RealStorage {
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
