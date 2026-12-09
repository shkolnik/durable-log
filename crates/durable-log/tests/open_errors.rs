//! Open on real storage where the path cannot hold a journal: a clear `Io` error naming the path, and nothing created
//! (plan review focus 3).

use std::fs;
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::Path;

use durable_log::{Class, Error, Journal, Options};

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

/// Gives the directory mode 0700 again when dropped, so the temp dir can clean up after a failed assertion too.
struct RestoreMode<'a>(&'a Path);

impl Drop for RestoreMode<'_> {
    fn drop(&mut self) {
        fs::set_permissions(self.0, fs::Permissions::from_mode(0o700)).unwrap();
    }
}

/// A parent directory that can be written and searched but not read (mode 0300): the parent's sync cannot open it,
/// and is skipped (gate 2 decision, spec 5.6, 8.9). A create in an existing directory and a crash open both succeed.
#[test]
fn unreadable_parent_skips_its_sync() {
    if is_root() {
        eprintln!("skipped: running as root, which ignores directory permissions");
        return;
    }
    let tmp = tempfile::Builder::new().tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let parent = tmp.path().join("parent");
    let dir = parent.join("journal");
    fs::create_dir_all(&dir).unwrap();
    let _restore = RestoreMode(&parent);
    let set = |mode: u32| fs::set_permissions(&parent, fs::Permissions::from_mode(mode)).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let mut options = Options::default();
    options.segment_size = 1 << 20;
    options.max_record = 256 << 10;

    // A create in an existing, empty journal directory.
    set(0o300);
    let journal = Journal::open(&dir, options.clone()).expect("a create under an unreadable parent");
    rt.block_on(journal.append(b"x".to_vec(), Class::Durable)).unwrap();
    rt.block_on(journal.close()).unwrap();

    // A crash state: a nonzero byte in the zeroed tail of segment 1 (spec 8: only a crash leaves one there).
    set(0o700);
    let seg = dir.join("main").join(format!("{:020}.seg", 1));
    fs::OpenOptions::new().write(true).open(&seg).unwrap().write_all_at(&[0xff], 64 << 10).unwrap();
    set(0o300);
    let journal = Journal::open(&dir, options.clone()).expect("a crash open under an unreadable parent");
    assert!(!journal.info().opened_clean, "the open was not a crash open");
    rt.block_on(journal.close()).unwrap();

    // A clean open, which never syncs the parent.
    let journal = Journal::open(&dir, options).expect("a clean open under an unreadable parent");
    assert!(journal.info().opened_clean);
    rt.block_on(journal.close()).unwrap();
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

/// The filesystem class and the network refusal on simulated storage (spec 8.1, 13; R12).
#[cfg(feature = "fault-injection")]
mod filesystem {
    use std::path::Path;
    use std::time::Duration;

    use durable_log::{Error, FsClass, Journal, Options, SimOp, Storage, TestEnv, inspect_with};

    const DIR: &str = "/j";
    /// Hang guard only: turns a hang into a failure. Never a timing assertion.
    const HANG: Duration = Duration::from_secs(60);

    fn close(journal: Journal) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async { tokio::time::timeout(HANG, journal.close()).await.expect("hung") }).unwrap();
    }

    #[test]
    fn network_filesystem_is_refused_before_anything_is_created() {
        let (env, sim, _clock) = TestEnv::sim(1);
        sim.set_fs_type(Some("nfs4"));
        let r = Journal::open_with(DIR, Options::default(), &env);
        match r {
            Err(Error::UnsupportedFilesystem { path, fs_type }) => {
                assert_eq!(path, Path::new(DIR));
                assert_eq!(fs_type, "nfs4");
            }
            Err(e) => panic!("expected UnsupportedFilesystem, got {e:?}"),
            Ok(_) => panic!("open succeeded on nfs4"),
        }
        assert!(!sim.exists(Path::new(DIR)).unwrap(), "the journal directory was created");
        assert_eq!(sim.op_count(SimOp::Create), 0);
        assert_eq!(sim.op_count(SimOp::Open), 0);
        // Every fuse.* type is refused the same way.
        sim.set_fs_type(Some("fuse.sshfs"));
        let r = Journal::open_with(DIR, Options::default(), &env);
        assert!(matches!(r, Err(Error::UnsupportedFilesystem { .. })), "{:?}", r.err());
        assert_eq!(sim.op_count(SimOp::Create), 0);
    }

    #[test]
    fn network_filesystem_opens_with_the_option() {
        let (env, sim, _clock) = TestEnv::sim(2);
        sim.set_fs_type(Some("nfs4"));
        let mut options = Options::default();
        options.allow_network_fs = true;
        let journal = Journal::open_with(DIR, options.clone(), &env).expect("open with allow_network_fs");
        let info = journal.info();
        assert_eq!(info.fs_class, FsClass::Network);
        assert_eq!(info.fs_type.as_deref(), Some("nfs4"));
        close(journal);
        // `inspect` does not check the filesystem.
        inspect_with(DIR, &env).expect("inspect on nfs4");
        // A reopen without the option is refused too, and changes nothing.
        let before = (sim.op_count(SimOp::Create), sim.op_count(SimOp::Open));
        let r = Journal::open_with(DIR, Options::default(), &env);
        assert!(matches!(r, Err(Error::UnsupportedFilesystem { .. })), "{:?}", r.err());
        assert_eq!((sim.op_count(SimOp::Create), sim.op_count(SimOp::Open)), before);
        let journal = Journal::open_with(DIR, options, &env).expect("reopen with allow_network_fs");
        close(journal);
    }

    #[test]
    fn info_reports_the_class() {
        let cases: &[(Option<&str>, FsClass)] = &[
            (Some("overlay"), FsClass::Qualified),
            (Some("btrfs"), FsClass::CopyOnWrite),
            (Some("tmpfs"), FsClass::MemoryOnly),
            (Some("fuseblk"), FsClass::Unknown),
            (None, FsClass::Unknown),
        ];
        for (i, (fs_type, class)) in cases.iter().enumerate() {
            let (env, sim, _clock) = TestEnv::sim(10 + i as u64);
            sim.set_fs_type(*fs_type);
            let journal = Journal::open_with(DIR, Options::default(), &env).expect("open");
            let info = journal.info();
            assert_eq!(info.fs_class, *class, "{fs_type:?}");
            assert_eq!(info.fs_type.as_deref(), *fs_type);
            close(journal);
        }
    }
}
