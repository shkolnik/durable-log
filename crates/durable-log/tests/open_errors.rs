//! Open on real storage where the path cannot hold a journal: a clear `Io` error naming the path, and nothing created
//! (plan review focus 3).

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use durable_log::{Error, Journal, Options};

/// Every entry under `dir`, recursively, sorted.
fn tree(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        out.push(path.display().to_string());
        if path.is_dir() {
            out.extend(tree(&path));
        }
    }
    out.sort();
    out
}

fn assert_io_naming(result: durable_log::Result<Journal>, path: &Path) {
    match result {
        Err(Error::Io { path: got, .. }) => {
            assert!(got.starts_with(path), "error names {}, expected a path under {}", got.display(), path.display())
        }
        Err(e) => panic!("expected Io, got {e:?}"),
        Ok(_) => panic!("open succeeded"),
    }
}

#[test]
fn open_on_a_file_is_io_error() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("journal");
    fs::write(&file, b"not a journal").unwrap();
    let before = tree(tmp.path());
    assert_io_naming(Journal::open(&file, Options::default()), &file);
    assert_eq!(tree(tmp.path()), before);
    assert_eq!(fs::read(&file).unwrap(), b"not a journal");
}

#[test]
fn open_with_missing_parent_is_io_error() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("missing").join("journal");
    assert_io_naming(Journal::open(&path, Options::default()), &path);
    assert!(tree(tmp.path()).is_empty());
}

/// Root ignores directory permissions, so this case cannot be set up as root.
fn is_root() -> bool {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let uid_line = status.lines().find(|l| l.starts_with("Uid:")).unwrap();
    // Real, effective, saved, filesystem.
    uid_line.split_whitespace().nth(2) == Some("0")
}

#[test]
fn open_read_only_dir_is_io_error() {
    if is_root() {
        eprintln!("skipped: running as root, which ignores directory permissions");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    // An existing, empty, read-only journal directory.
    let dir = tmp.path().join("journal");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
    assert_io_naming(Journal::open(&dir, Options::default()), &dir);
    assert!(tree(&dir).is_empty());
    // A journal directory that does not exist yet, in a read-only parent.
    let parent = tmp.path().join("ro-parent");
    fs::create_dir(&parent).unwrap();
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o555)).unwrap();
    let inside = parent.join("journal");
    assert_io_naming(Journal::open(&inside, Options::default()), &inside);
    assert!(tree(&parent).is_empty());
    // Let the temp dir clean up.
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
}

/// A non-empty directory that is not a journal: `UnsupportedFormat`, and nothing is created in it (no `LOCK`).
#[test]
fn open_on_a_foreign_directory_leaves_no_lock_file() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("journal");
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("notes.txt"), b"not a journal").unwrap();
    let before = tree(tmp.path());
    let r = Journal::open(&dir, Options::default());
    assert!(matches!(r, Err(Error::UnsupportedFormat { .. })), "{:?}", r.err());
    assert_eq!(tree(tmp.path()), before);
}
