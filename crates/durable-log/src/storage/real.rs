//! Storage backed by std.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{LockGuard, OpenMode, Storage, StorageFile};

pub(crate) struct RealStorage;

impl Storage for RealStorage {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        fs::create_dir(path)
    }
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>> {
        let file = match mode {
            OpenMode::Read => File::open(path)?,
            OpenMode::ReadWrite => OpenOptions::new().read(true).write(true).open(path)?,
            OpenMode::CreateNew => OpenOptions::new().read(true).write(true).create_new(true).open(path)?,
        };
        Ok(Arc::new(RealFile(file)))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(dir)? {
            names.push(entry?.file_name().to_string_lossy().into_owned());
        }
        names.sort();
        Ok(names)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        path.try_exists()
    }
    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        match fs::metadata(path) {
            Ok(m) => Ok(m.is_dir()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        File::open(dir)?.sync_all()
    }
    fn open_and_sync_dir(&self, dir: &Path) -> io::Result<io::Result<()>> {
        Ok(File::open(dir)?.sync_all())
    }
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>> {
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
        match file.try_lock() {
            Ok(()) => Ok(Box::new(RealLock { _file: file })),
            Err(TryLockError::WouldBlock) => Err(io::Error::from(io::ErrorKind::WouldBlock)),
            Err(TryLockError::Error(e)) => Err(e),
        }
    }
    fn fs_type(&self, path: &Path) -> Option<String> {
        // Resolve through the nearest existing ancestor, so a path not created yet still answers. Made absolute
        // first: a relative path would pop down to "" and never resolve.
        let mut probe: PathBuf = std::path::absolute(path).ok()?;
        let canonical = loop {
            if let Ok(c) = fs::canonicalize(&probe) {
                break c;
            }
            if !probe.pop() {
                return None;
            }
        };
        let info = fs::read_to_string("/proc/self/mountinfo").ok()?;
        fs_type_in(&info, &canonical)
    }
}

struct RealFile(File);

impl StorageFile for RealFile {
    #[cfg(any(test, feature = "fault-injection"))]
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.0.read_at(buf, offset)
    }
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.0.read_exact_at(buf, offset)
    }
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.0.write_all_at(buf, offset)
    }
    fn sync_data(&self) -> io::Result<()> {
        self.0.sync_data()
    }
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
}

/// Closing the file releases the lock.
struct RealLock {
    _file: File,
}

impl LockGuard for RealLock {}

/// Mount points escape space, tab, newline and backslash as `\ooo`.
fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\\' && i + 3 < b.len() && b[i + 1..i + 4].iter().all(|c| (b'0'..=b'7').contains(c)) {
            out.push((b[i + 1] - b'0') * 64 + (b[i + 2] - b'0') * 8 + (b[i + 3] - b'0'));
            i += 4;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The type of the mount with the longest mount point that holds `path`. A later line wins a tie (it is mounted on
/// top). A shorter mount made later over a longer one hides it, and this still picks the hidden one: rare, and
/// accepted.
fn fs_type_in(mountinfo: &str, path: &Path) -> Option<String> {
    let mut best: Option<(usize, String)> = None;
    for line in mountinfo.lines() {
        let Some((left, right)) = line.split_once(" - ") else { continue };
        let (Some(mount), Some(fs)) = (left.split(' ').nth(4), right.split(' ').next()) else { continue };
        let mount = unescape(mount);
        if path.starts_with(&mount) && best.as_ref().is_none_or(|(len, _)| mount.len() >= *len) {
            best = Some((mount.len(), fs.to_string()));
        }
    }
    best.map(|(_, fs)| fs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn real_lock_is_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("LOCK");
        let a = RealStorage.try_lock(&path).unwrap();
        assert!(path.exists(), "try_lock creates the file");
        let e = RealStorage.try_lock(&path).err().unwrap();
        assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
        drop(a);
        let _b = RealStorage.try_lock(&path).unwrap();
    }

    #[test]
    fn real_fs_type_is_some() {
        let dir = tempfile::tempdir().unwrap();
        let t = RealStorage.fs_type(dir.path()).unwrap();
        assert!(!t.is_empty());
        // A path that does not exist yet resolves through its nearest existing ancestor.
        assert_eq!(RealStorage.fs_type(&dir.path().join("a/b")), Some(t));
    }

    #[test]
    fn real_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let s = RealStorage;
        let sub = dir.path().join("sub");
        s.create_dir(&sub).unwrap();
        assert_eq!(s.create_dir(&sub).unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        assert!(s.is_dir(&sub).unwrap());
        assert!(!s.is_dir(&sub.join("nope")).unwrap());
        let f = s.open(&sub.join("b"), OpenMode::CreateNew).unwrap();
        let again = s.open(&sub.join("b"), OpenMode::CreateNew);
        assert_eq!(again.err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        f.write_all_at(b"hello", 2).unwrap();
        f.sync_data().unwrap();
        assert_eq!(f.len().unwrap(), 7);
        let mut buf = [0u8; 8];
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 7);
        assert_eq!(&buf[..7], b"\0\0hello");
        assert_eq!(f.read_exact_at(&mut buf, 0).unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        s.open(&sub.join("a"), OpenMode::CreateNew).unwrap();
        assert_eq!(s.list(&sub).unwrap(), vec!["a".to_string(), "b".to_string()]);
        s.rename(&sub.join("a"), &sub.join("c")).unwrap();
        s.remove_file(&sub.join("b")).unwrap();
        s.sync_dir(&sub).unwrap();
        assert_eq!(s.list(&sub).unwrap(), vec!["c".to_string()]);
        assert!(s.exists(&sub.join("c")).unwrap());
        assert!(!s.exists(&sub.join("b")).unwrap());
        let r = s.open(&sub.join("c"), OpenMode::Read).unwrap();
        assert!(r.write_all_at(b"x", 0).is_err());
    }

    #[test]
    fn mountinfo_picks_longest_prefix() {
        let info = "22 1 8:1 / / rw - ext4 /dev/sda1 rw\n\
                    30 22 0:5 / /data rw - xfs /dev/sdb1 rw\n\
                    31 22 0:6 / /data\\040x rw - tmpfs tmpfs rw\n\
                    32 30 0:7 / /data/deep rw shared:1 - overlay overlay rw\n";
        assert_eq!(fs_type_in(info, Path::new("/data/deep/j")).as_deref(), Some("overlay"));
        assert_eq!(fs_type_in(info, Path::new("/data/deeper")).as_deref(), Some("xfs"));
        assert_eq!(fs_type_in(info, Path::new("/data x/j")).as_deref(), Some("tmpfs"));
        assert_eq!(fs_type_in(info, Path::new("/home")).as_deref(), Some("ext4"));
    }

    /// Plan review focus 2: mountinfo as real systems write it, and the paths open gives the check.
    #[test]
    fn mountinfo_parsing_handles_escapes_and_nested_mounts() {
        let info = "22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw\n\
                    40 22 8:2 / /mnt/my\\040disk rw,relatime shared:2 - btrfs /dev/sdb1 rw\n\
                    41 22 8:3 / /data rw,relatime shared:3 - xfs /dev/sdc1 rw\n\
                    42 41 0:50 / /data/share rw,relatime shared:4 master:1 - nfs4 host:/export rw,vers=4.2\n\
                    43 22 0:51 / /mnt/a\\134b rw - tmpfs tmpfs rw\n";
        let ty = |p: &str| fs_type_in(info, Path::new(p));
        // An escaped space in the mount point.
        assert_eq!(ty("/mnt/my disk/j").as_deref(), Some("btrfs"));
        assert_eq!(ty("/mnt/my disk").as_deref(), Some("btrfs"));
        assert_eq!(ty("/mnt/my\\040disk/j").as_deref(), Some("ext4"));
        // An escaped backslash.
        assert_eq!(ty("/mnt/a\\b/j").as_deref(), Some("tmpfs"));
        // Nested mounts: the longest mount point that holds the path wins, by whole components.
        assert_eq!(ty("/data/share/j").as_deref(), Some("nfs4"));
        assert_eq!(ty("/data/shared/j").as_deref(), Some("xfs"));
        assert_eq!(ty("/data/j").as_deref(), Some("xfs"));
        assert_eq!(ty("/database").as_deref(), Some("ext4"));
        // A path below a directory that does not exist: the mount that would hold it.
        assert_eq!(ty("/data/share/missing/deeper/j").as_deref(), Some("nfs4"));
        // A mount on top of another at the same point: the later line wins.
        let over = format!("{info}50 41 0:60 / /data rw - overlay overlay rw\n");
        assert_eq!(fs_type_in(&over, Path::new("/data/j")).as_deref(), Some("overlay"));
        assert_eq!(fs_type_in(&over, Path::new("/data/share/j")).as_deref(), Some("nfs4"));
        // Lines without the separator are skipped.
        assert_eq!(fs_type_in("garbage\n", Path::new("/j")), None);
    }

    /// Real storage resolves a symlink to its target's filesystem, and a relative or missing path through the
    /// nearest existing ancestor.
    #[test]
    fn real_fs_type_follows_symlinks_and_relative_paths() {
        // A relative path that does not exist resolves through the current directory.
        let cwd = RealStorage.fs_type(&std::env::current_dir().unwrap());
        assert!(cwd.is_some());
        assert_eq!(RealStorage.fs_type(Path::new("no-such-journal-dir")), cwd);
        assert_eq!(RealStorage.fs_type(Path::new("no-such-journal-dir/a/b")), cwd);
        let info = fs::read_to_string("/proc/self/mountinfo").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let here = RealStorage.fs_type(tmp.path()).unwrap();
        // A mount whose type differs from the temp directory's, with a directory we can link to.
        let other = info.lines().find_map(|line| {
            let (left, right) = line.split_once(" - ")?;
            let mount = PathBuf::from(unescape(left.split(' ').nth(4)?));
            let fs = right.split(' ').next()?;
            let canonical = fs::canonicalize(&mount).ok()?;
            let differs = fs != here && fs_type_in(&info, &canonical).as_deref() == Some(fs);
            (differs && canonical.is_dir()).then(|| (canonical, fs.to_string()))
        });
        let Some((target, target_type)) = other else {
            eprintln!("skipped the symlink case: no mount of another type is visible");
            return;
        };
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert_eq!(RealStorage.fs_type(&link).as_deref(), Some(target_type.as_str()));
        assert_eq!(RealStorage.fs_type(&link.join("missing/j")).as_deref(), Some(target_type.as_str()));
    }
}
