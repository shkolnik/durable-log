#![cfg(feature = "fault-injection")]
//! The simulated page cache and disk (plan gate 1, unit C).

use std::io;
use std::path::Path;
use std::sync::Arc;

use durable_log::{Crash, OpenMode, SimOp, SimStorage, Storage, StorageFile, UnlinkLoss};

const SECTOR: usize = 512;

/// Seed count for the seeded tests: `DLOG_SEEDS`, default 200, never below 100 so the "some seeds do X" checks hold.
fn seeds() -> u64 {
    std::env::var("DLOG_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(200).max(100)
}

/// A sim with a durable `/j` directory.
fn sim_with_dir() -> Arc<SimStorage> {
    let sim = SimStorage::new();
    sim.create_dir(Path::new("/j")).unwrap();
    sim.sync_dir(Path::new("/")).unwrap();
    sim
}

/// A durable file `/j/f` holding `data`, name and bytes synced.
fn durable_file(sim: &SimStorage, data: &[u8]) -> Arc<dyn StorageFile> {
    let f = sim.open(Path::new("/j/f"), OpenMode::CreateNew).unwrap();
    f.write_all_at(data, 0).unwrap();
    f.sync_data().unwrap();
    sim.sync_dir(Path::new("/j")).unwrap();
    f
}

fn read_all(sim: &SimStorage, path: &str) -> Vec<u8> {
    let f = sim.open(Path::new(path), OpenMode::Read).unwrap();
    let mut buf = vec![0; f.len().unwrap() as usize];
    f.read_exact_at(&mut buf, 0).unwrap();
    buf
}

fn is_killed(e: &io::Error) -> bool {
    e.to_string().contains("killed")
}

#[test]
fn synced_data_survives_power_loss() {
    for seed in 0..seeds().min(50) {
        let sim = sim_with_dir();
        let data: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
        durable_file(&sim, &data);
        sim.power_loss(seed);
        assert_eq!(read_all(&sim, "/j/f"), data, "seed {seed}");
        assert_eq!(sim.read_disk(Path::new("/j/f")).unwrap(), data);
    }
}

#[test]
fn unsynced_data_may_vanish() {
    // Old bytes are 1..=127, new bytes are 128..=254, so every byte names its source; zero is a never-written hole.
    let old_len = 8 * SECTOR;
    let new_len = 12 * SECTOR + 100;
    let old: Vec<u8> = (0..old_len).map(|i| 1 + (i % 127) as u8).collect();
    let new: Vec<u8> = (0..new_len).map(|i| 128 + (i % 127) as u8).collect();
    let (mut some_keep, mut some_lose) = (0, 0);
    for seed in 0..seeds() {
        let sim = sim_with_dir();
        let f = durable_file(&sim, &old);
        f.write_all_at(&new, 0).unwrap();
        sim.power_loss(seed);
        let got = read_all(&sim, "/j/f");
        assert!(got.len() >= old_len && got.len() <= new_len, "seed {seed}: len {}", got.len());
        let (mut kept, mut lost) = (false, false);
        for (i, &b) in got.iter().enumerate() {
            if i < old_len {
                assert!(b == old[i] || b == new[i], "seed {seed}: byte {i} is {b}");
                lost |= b == old[i];
            } else {
                assert!(b == new[i] || b == 0, "seed {seed}: byte {i} is {b}");
                lost |= b == 0;
            }
            kept |= b == new[i];
        }
        lost |= got.len() < new_len;
        // Sectors are kept or lost whole.
        for s in 0..got.len().div_ceil(SECTOR) {
            let chunk = &got[s * SECTOR..((s + 1) * SECTOR).min(got.len())];
            let first_new = chunk[0] == new[s * SECTOR];
            for (j, &b) in chunk.iter().enumerate() {
                assert_eq!(b == new[s * SECTOR + j], first_new, "seed {seed}: torn sector {s}");
            }
        }
        some_keep += kept as u32;
        some_lose += lost as u32;
    }
    assert!(some_keep > 0, "no seed kept unsynced bytes");
    assert!(some_lose > 0, "no seed lost unsynced bytes");
}

#[test]
fn kill_keeps_cache_and_dirtiness() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, b"old!");
    f.write_all_at(b"new!", 0).unwrap();
    sim.kill();
    assert_eq!(read_all(&sim, "/j/f"), b"new!");
    assert_eq!(sim.read_disk(Path::new("/j/f")).unwrap(), b"old!");
    // Still dirty: a sync from a new handle writes it.
    let g = sim.open(Path::new("/j/f"), OpenMode::ReadWrite).unwrap();
    g.sync_data().unwrap();
    assert_eq!(sim.read_disk(Path::new("/j/f")).unwrap(), b"new!");
}

#[test]
fn old_handles_fail_after_kill() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, b"abcd");
    sim.kill();
    let mut buf = [0u8; 4];
    assert!(is_killed(&f.read_at(&mut buf, 0).unwrap_err()));
    assert!(is_killed(&f.read_exact_at(&mut buf, 0).unwrap_err()));
    assert!(is_killed(&f.write_all_at(b"x", 0).unwrap_err()));
    assert!(is_killed(&f.sync_data().unwrap_err()));
    assert!(is_killed(&f.len().unwrap_err()));
    assert_eq!(sim.read_cache(Path::new("/j/f")).unwrap(), b"abcd");
    let g = sim.open(Path::new("/j/f"), OpenMode::ReadWrite).unwrap();
    g.write_all_at(b"z", 0).unwrap();
    assert_eq!(read_all(&sim, "/j/f"), b"zbcd");
    // Power loss kills too.
    sim.power_loss(1);
    assert!(is_killed(&g.len().unwrap_err()));
}

#[test]
fn failed_sync_leaves_clean_unwritten_pages() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, &[1u8; 1024]);
    f.write_all_at(&[2u8; 1024], 0).unwrap();
    sim.fail_next(SimOp::SyncData, "/j/f", io::ErrorKind::Other);
    assert!(f.sync_data().is_err());
    assert_eq!(sim.read_cache(Path::new("/j/f")).unwrap(), vec![2u8; 1024]);
    assert_eq!(sim.read_disk(Path::new("/j/f")).unwrap(), vec![1u8; 1024]);
    // One shot: the next sync succeeds and writes nothing.
    f.sync_data().unwrap();
    assert_eq!(sim.read_disk(Path::new("/j/f")).unwrap(), vec![1u8; 1024]);
    // A failed sync may have written some sectors before it failed: each sector is old or new after power loss.
    sim.power_loss(3);
    let got = read_all(&sim, "/j/f");
    assert_eq!(got.len(), 1024);
    for chunk in got.chunks(SECTOR) {
        assert!(chunk == [1u8; SECTOR] || chunk == [2u8; SECTOR]);
    }
}

#[test]
fn rename_needs_dir_sync() {
    for seed in 0..seeds().min(50) {
        let sim = sim_with_dir();
        durable_file(&sim, b"data");
        sim.rename(Path::new("/j/f"), Path::new("/j/g")).unwrap();
        assert!(!sim.exists(Path::new("/j/f")).unwrap());
        assert!(sim.exists(Path::new("/j/g")).unwrap());
        let disk = sim.disk_snapshot();
        assert!(disk.exists(Path::new("/j/f")).unwrap(), "rename durable before sync_dir");
        assert!(!disk.exists(Path::new("/j/g")).unwrap(), "rename durable before sync_dir");
        assert!(sim.read_disk(Path::new("/j/g")).is_none());
        sim.power_loss(seed);
        // Atomic: exactly one name survives.
        let (f, g) = (sim.exists(Path::new("/j/f")).unwrap(), sim.exists(Path::new("/j/g")).unwrap());
        assert!(f != g, "seed {seed}: f {f} g {g}");

        let sim = sim_with_dir();
        durable_file(&sim, b"data");
        sim.rename(Path::new("/j/f"), Path::new("/j/g")).unwrap();
        sim.sync_dir(Path::new("/j")).unwrap();
        sim.power_loss(seed);
        assert!(!sim.exists(Path::new("/j/f")).unwrap());
        assert_eq!(read_all(&sim, "/j/g"), b"data");
    }
}

#[test]
fn create_needs_dir_sync() {
    let (mut lost, mut kept) = (0, 0);
    for seed in 0..seeds().min(50) {
        let sim = sim_with_dir();
        let f = sim.open(Path::new("/j/f"), OpenMode::CreateNew).unwrap();
        f.write_all_at(b"data", 0).unwrap();
        f.sync_data().unwrap();
        sim.create_dir(Path::new("/j/sub")).unwrap();
        assert!(!sim.disk_snapshot().exists(Path::new("/j/f")).unwrap());
        assert!(!sim.disk_snapshot().exists(Path::new("/j/sub")).unwrap());
        assert!(sim.read_disk(Path::new("/j/f")).is_none());
        sim.power_loss(seed);
        // Prefix-closed: the directory survives only if the file does.
        let (fe, de) = (sim.exists(Path::new("/j/f")).unwrap(), sim.exists(Path::new("/j/sub")).unwrap());
        assert!(fe || !de, "seed {seed}");
        if fe {
            kept += 1;
            assert_eq!(read_all(&sim, "/j/f"), b"data");
        } else {
            lost += 1;
        }

        let sim = sim_with_dir();
        let f = sim.open(Path::new("/j/f"), OpenMode::CreateNew).unwrap();
        f.write_all_at(b"data", 0).unwrap();
        f.sync_data().unwrap();
        sim.sync_dir(Path::new("/j")).unwrap();
        sim.power_loss(seed);
        assert_eq!(read_all(&sim, "/j/f"), b"data");
    }
    assert!(lost > 0 && kept > 0, "lost {lost} kept {kept}");

    // A file in a directory whose own entry is not durable is lost with it.
    let sim = SimStorage::new();
    sim.create_dir(Path::new("/k")).unwrap();
    let f = sim.open(Path::new("/k/f"), OpenMode::CreateNew).unwrap();
    f.write_all_at(b"x", 0).unwrap();
    f.sync_data().unwrap();
    sim.sync_dir(Path::new("/k")).unwrap();
    assert!(!sim.disk_snapshot().exists(Path::new("/k/f")).unwrap());
}

#[test]
fn lock_is_exclusive_and_released_on_kill() {
    let sim = sim_with_dir();
    let lock = Path::new("/j/LOCK");
    let a = sim.try_lock(lock).unwrap();
    assert!(sim.exists(lock).unwrap(), "try_lock creates the file");
    let e = sim.try_lock(lock).err().unwrap();
    assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
    sim.kill();
    let b = sim.try_lock(lock).unwrap();
    // The dead holder's guard must not release the new holder's lock.
    drop(a);
    assert_eq!(sim.try_lock(lock).err().unwrap().kind(), io::ErrorKind::WouldBlock);
    drop(b);
    let _c = sim.try_lock(lock).unwrap();
}

#[test]
fn short_write_writes_prefix() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, b"0123456789");
    sim.short_write_next("/j/f", 3);
    assert!(f.write_all_at(b"abcdefghij", 0).is_err());
    assert_eq!(sim.read_cache(Path::new("/j/f")).unwrap(), b"abc3456789");
    // One shot.
    f.write_all_at(b"ABCDEFGHIJKL", 0).unwrap();
    assert_eq!(sim.read_cache(Path::new("/j/f")).unwrap(), b"ABCDEFGHIJKL");
}

#[test]
fn fail_while_until_cleared() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, b"aaaa");
    let g = sim.open(Path::new("/j/other"), OpenMode::CreateNew).unwrap();
    sim.fail_while(SimOp::Write, "/j/f", io::ErrorKind::StorageFull);
    for _ in 0..3 {
        let e = f.write_all_at(b"b", 0).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::StorageFull);
        assert_eq!(e.raw_os_error(), Some(28), "ENOSPC");
    }
    assert_eq!(sim.read_cache(Path::new("/j/f")).unwrap(), b"aaaa");
    g.write_all_at(b"ok", 0).unwrap();
    sim.clear_faults();
    f.write_all_at(b"b", 0).unwrap();
    assert_eq!(sim.read_cache(Path::new("/j/f")).unwrap(), b"baaa");

    // Namespace operations fail too, and change nothing.
    sim.fail_while(SimOp::Rename, "/j/g", io::ErrorKind::PermissionDenied);
    let e = sim.rename(Path::new("/j/f"), Path::new("/j/g")).unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    assert!(sim.exists(Path::new("/j/f")).unwrap());
    sim.clear_faults();
    sim.rename(Path::new("/j/f"), Path::new("/j/g")).unwrap();
}

#[test]
fn crash_at_op_is_exact() {
    // Seven calls; arm a crash at each of them in turn.
    let calls = 7u64;
    for then in [Crash::Kill, Crash::PowerLoss(9)] {
        for n in 1..=calls {
            let sim = sim_with_dir();
            let f = durable_file(&sim, b"base");
            let s = sim.session();
            sim.crash_at_op(n, then);
            let mut buf = [0u8; 4];
            let results: Vec<io::Result<()>> = vec![
                f.write_all_at(b"one!", 0),
                f.read_exact_at(&mut buf, 0),
                f.sync_data(),
                s.open(Path::new("/j/new"), OpenMode::CreateNew).map(drop),
                s.sync_dir(Path::new("/j")),
                f.len().map(drop),
                s.exists(Path::new("/j/f")).map(drop),
            ];
            assert_eq!(results.len() as u64, calls);
            for (i, r) in results.iter().enumerate() {
                let i = i as u64 + 1;
                if i < n {
                    assert!(r.is_ok(), "{then:?} n {n}: call {i} failed early: {r:?}");
                } else {
                    // The crash call and every later call through the dead session or handle fail.
                    assert!(is_killed(r.as_ref().unwrap_err()), "{then:?} n {n}: call {i}: {r:?}");
                }
            }
            // The root is unchecked, and a new session works on the state after the crash.
            assert!(sim.exists(Path::new("/j/f")).unwrap());
            assert!(sim.session().exists(Path::new("/j/f")).unwrap());
        }
    }
}

#[test]
fn open_handles_counts_drops() {
    let sim = sim_with_dir();
    let a = durable_file(&sim, b"x");
    let b = sim.open(Path::new("/j/f"), OpenMode::Read).unwrap();
    let c = sim.open(Path::new("/j/f"), OpenMode::ReadWrite).unwrap();
    assert_eq!(sim.open_handles(), 3);
    drop(b);
    assert_eq!(sim.open_handles(), 2);
    // Killed handles are live until dropped.
    sim.kill();
    assert_eq!(sim.open_handles(), 2);
    drop(a);
    drop(c);
    assert_eq!(sim.open_handles(), 0);
    assert!(sim.open(Path::new("/j/missing"), OpenMode::Read).is_err());
    assert_eq!(sim.open_handles(), 0);
}

#[test]
fn disk_snapshot_holds_only_synced_bytes() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, b"synced bytes");
    f.write_all_at(b"SYNCED", 0).unwrap();
    let g = sim.open(Path::new("/j/unnamed"), OpenMode::CreateNew).unwrap();
    g.write_all_at(b"x", 0).unwrap();
    g.sync_data().unwrap();
    let disk = sim.disk_snapshot();
    assert_eq!(read_all(&disk, "/j/f"), b"synced bytes");
    assert!(!disk.exists(Path::new("/j/unnamed")).unwrap());
    assert_eq!(disk.list(Path::new("/j")).unwrap(), vec!["f".to_string()]);
    // The snapshot is independent and fully synced.
    assert_eq!(disk.read_disk(Path::new("/j/f")).unwrap(), b"synced bytes");
    disk.power_loss(5);
    assert_eq!(read_all(&disk, "/j/f"), b"synced bytes");
    // The source is unchanged.
    assert_eq!(read_all(&sim, "/j/f"), b"SYNCED bytes");
    assert_eq!(sim.list(Path::new("/j")).unwrap(), vec!["f".to_string(), "unnamed".to_string()]);
}

#[test]
fn counts_trace_and_read_edges() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, b"abc");
    let mut buf = [0u8; 8];
    assert_eq!(f.read_at(&mut buf, 1).unwrap(), 2);
    assert_eq!(f.read_at(&mut buf, 10).unwrap(), 0);
    assert_eq!(f.read_exact_at(&mut buf, 0).unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    f.write_all_at(b"z", 6).unwrap();
    assert_eq!(read_all(&sim, "/j/f"), b"abc\0\0\0z");
    assert_eq!(sim.op_count(SimOp::Write), 2);
    assert_eq!(sim.op_count(SimOp::SyncData), 1);
    assert_eq!(sim.op_count(SimOp::SyncDir), 2);
    assert!(sim.op_count(SimOp::Read) >= 4);
    assert!(sim.trace().iter().any(|t| t.contains("write") && t.contains("/j/f")));
    let e = sim.open(Path::new("/j/f"), OpenMode::CreateNew).err().unwrap();
    assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
    let e = sim.create_dir(Path::new("/j")).unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
    let e = sim.create_dir(Path::new("/none/x")).unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::NotFound);
    assert!(sim.is_dir(Path::new("/j")).unwrap());
    assert!(!sim.is_dir(Path::new("/j/f")).unwrap());
    assert!(!sim.is_dir(Path::new("/nope")).unwrap());
    let r = sim.open(Path::new("/j/f"), OpenMode::Read).unwrap();
    assert!(r.write_all_at(b"q", 0).is_err());
    sim.remove_file(Path::new("/j/f")).unwrap();
    assert!(!sim.exists(Path::new("/j/f")).unwrap());
    // An open handle still reads a removed file; the removal is not durable yet.
    assert_eq!(r.len().unwrap(), 7);
    assert!(sim.disk_snapshot().exists(Path::new("/j/f")).unwrap());
    sim.sync_dir(Path::new("/j")).unwrap();
    assert!(!sim.disk_snapshot().exists(Path::new("/j/f")).unwrap());
    assert_eq!(sim.fs_type(Path::new("/j")).as_deref(), Some("sim"));
}

#[test]
fn flip_bit_changes_cache_and_disk() {
    let sim = sim_with_dir();
    durable_file(&sim, &[0u8; 16]);
    sim.flip_bit(Path::new("/j/f"), 5, 3);
    assert_eq!(sim.read_cache(Path::new("/j/f")).unwrap()[5], 8);
    assert_eq!(sim.read_disk(Path::new("/j/f")).unwrap()[5], 8);
}

#[test]
fn stale_session_cannot_change_namespace() {
    for crash in ["kill", "power_loss"] {
        let sim = sim_with_dir();
        durable_file(&sim, b"data");
        let old = sim.session();
        let held = old.open(Path::new("/j/f"), OpenMode::ReadWrite).unwrap();
        let lock = old.try_lock(Path::new("/j/LOCK")).unwrap();
        if crash == "kill" {
            sim.kill();
        } else {
            sim.power_loss(7);
        }
        let j = Path::new("/j");
        let (f, g) = (Path::new("/j/f"), Path::new("/j/g"));
        assert!(is_killed(&old.rename(f, g).unwrap_err()), "{crash}");
        assert!(is_killed(&old.remove_file(f).unwrap_err()), "{crash}");
        assert!(is_killed(&old.create_dir(Path::new("/j/sub")).unwrap_err()), "{crash}");
        assert!(is_killed(&old.open(Path::new("/j/new"), OpenMode::CreateNew).err().unwrap()), "{crash}");
        assert!(is_killed(&old.open(f, OpenMode::Read).err().unwrap()), "{crash}");
        assert!(is_killed(&old.sync_dir(j).unwrap_err()), "{crash}");
        assert!(is_killed(&old.list(j).unwrap_err()), "{crash}");
        assert!(is_killed(&old.exists(f).unwrap_err()), "{crash}");
        assert!(is_killed(&old.is_dir(j).unwrap_err()), "{crash}");
        assert!(is_killed(&old.try_lock(Path::new("/j/LOCK2")).err().unwrap()), "{crash}");
        assert!(is_killed(&held.write_all_at(b"x", 0).unwrap_err()), "{crash}");
        // Nothing changed.
        assert_eq!(sim.list(j).unwrap(), vec!["LOCK".to_string(), "f".to_string()], "{crash}");
        assert_eq!(read_all(&sim, "/j/f"), b"data");
        // A new session works, and the dead session's lock is free.
        let new = sim.session();
        let _lock = new.try_lock(Path::new("/j/LOCK")).unwrap();
        drop(lock);
        new.rename(f, g).unwrap();
        new.sync_dir(j).unwrap();
        let h = new.open(g, OpenMode::ReadWrite).unwrap();
        h.write_all_at(b"D", 0).unwrap();
        assert_eq!(read_all(&sim, "/j/g"), b"Data");
    }
}

#[test]
fn dead_calls_are_not_counted() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, b"data");
    let old = sim.session();
    sim.kill();
    let (writes, renames, opens) = (sim.op_count(SimOp::Write), sim.op_count(SimOp::Rename), sim.op_count(SimOp::Open));
    sim.crash_at_op(1, Crash::Kill);
    assert!(f.write_all_at(b"x", 0).is_err());
    assert!(old.rename(Path::new("/j/f"), Path::new("/j/g")).is_err());
    assert!(old.open(Path::new("/j/f"), OpenMode::Read).is_err());
    assert_eq!(sim.op_count(SimOp::Write), writes);
    assert_eq!(sim.op_count(SimOp::Rename), renames);
    assert_eq!(sim.op_count(SimOp::Open), opens);
    // The crash point is still armed: the next live call is call 1.
    let new = sim.session();
    assert!(is_killed(&new.exists(Path::new("/j/f")).unwrap_err()));
    assert!(sim.session().exists(Path::new("/j/f")).unwrap());
}

/// Creates `/j/w` (name durable, empty), makes `extra_reads` reads, then crashes on a write of `data` to it.
fn crash_on_write(sim: &Arc<SimStorage>, then: Crash, data: &[u8], extra_reads: usize) {
    let s = sim.session();
    let f = s.open(Path::new("/j/w"), OpenMode::CreateNew).unwrap();
    s.sync_dir(Path::new("/j")).unwrap();
    let mut buf = [0u8; 1];
    for _ in 0..extra_reads {
        let _ = f.read_at(&mut buf, 0).unwrap();
    }
    sim.crash_at_op(1, then);
    assert!(is_killed(&f.write_all_at(data, 0).unwrap_err()));
}

#[test]
fn crash_mid_write_can_tear() {
    let data: Vec<u8> = (0..200 * 1024).map(|i| 1 + (i % 251) as u8).collect();
    // Power loss: what survives is a prefix of the torn write, kept or lost by whole sectors; zeros are holes.
    let (mut strict, mut none, mut all) = (0, 0, 0);
    for seed in 0..seeds() {
        let sim = sim_with_dir();
        crash_on_write(&sim, Crash::PowerLoss(seed), &data, 0);
        let got = read_all(&sim, "/j/w");
        assert!(got.len() <= data.len(), "seed {seed}");
        for (i, &b) in got.iter().enumerate() {
            assert!(b == data[i] || b == 0, "seed {seed}: byte {i} is {b}");
        }
        let written = got.iter().filter(|&&b| b != 0).count();
        match written {
            0 => none += 1,
            n if n == data.len() => all += 1,
            _ if got.len() < data.len() && got.iter().all(|&b| b != 0) => strict += 1,
            _ => {}
        }
    }
    assert!(strict > 0, "no seed kept a strict non-empty prefix");
    assert!(none > 0, "no seed lost the whole write");
    assert!(all > 0, "no seed kept the whole write");

    // Kill: the torn prefix stays in the cache.
    let (mut strict, mut none, mut all) = (0, 0, 0);
    for extra in 0..64 {
        let sim = sim_with_dir();
        crash_on_write(&sim, Crash::Kill, &data, extra);
        let got = sim.read_cache(Path::new("/j/w")).unwrap();
        assert_eq!(got, data[..got.len()], "extra {extra}");
        match got.len() {
            0 => none += 1,
            n if n == data.len() => all += 1,
            _ => strict += 1,
        }
    }
    assert!(strict > 0 && none > 0 && all > 0, "kill tears: strict {strict} none {none} all {all}");
}

#[test]
fn failed_sync_dirty_sectors_may_survive_power_loss() {
    let (mut kept, mut lost) = (0, 0);
    for seed in 0..seeds() {
        let sim = sim_with_dir();
        let f = durable_file(&sim, &[1u8; 4 * SECTOR]);
        f.write_all_at(&[2u8; 4 * SECTOR], 0).unwrap();
        sim.fail_next(SimOp::SyncData, "/j/f", io::ErrorKind::Other);
        assert!(f.sync_data().is_err());
        f.sync_data().unwrap();
        assert_eq!(sim.read_disk(Path::new("/j/f")).unwrap(), vec![1u8; 4 * SECTOR], "seed {seed}");
        sim.power_loss(seed);
        let got = read_all(&sim, "/j/f");
        assert_eq!(got.len(), 4 * SECTOR);
        for chunk in got.chunks(SECTOR) {
            assert!(chunk.iter().all(|&b| b == chunk[0]) && (chunk[0] == 1 || chunk[0] == 2), "seed {seed}");
        }
        if got.contains(&2) {
            kept += 1;
        } else {
            lost += 1;
        }
    }
    assert!(kept > 0, "no seed kept a sector a failed sync left");
    assert!(lost > 0, "no seed lost them all");
}

#[test]
fn failed_sync_sector_rewritten_and_synced_stays() {
    let sim = sim_with_dir();
    let f = durable_file(&sim, &[1u8; SECTOR]);
    f.write_all_at(&[2u8; SECTOR], 0).unwrap();
    sim.fail_next(SimOp::SyncData, "/j/f", io::ErrorKind::Other);
    assert!(f.sync_data().is_err());
    f.write_all_at(&[3u8; SECTOR], 0).unwrap();
    f.sync_data().unwrap();
    for seed in 0..20 {
        let snap = sim.disk_snapshot();
        snap.power_loss(seed);
        assert_eq!(read_all(&snap, "/j/f"), vec![3u8; SECTOR], "seed {seed}");
    }
    sim.power_loss(1);
    assert_eq!(read_all(&sim, "/j/f"), vec![3u8; SECTOR]);
}

#[test]
fn power_loss_can_extend_with_zeros() {
    let (mut extended, mut short) = (0, 0);
    for seed in 0..seeds() {
        let sim = sim_with_dir();
        let f = durable_file(&sim, &[1u8; SECTOR]);
        f.write_all_at(&[2u8; 4 * SECTOR], SECTOR as u64).unwrap();
        sim.power_loss(seed);
        let got = read_all(&sim, "/j/f");
        assert!(got.len() >= SECTOR && got.len() <= 5 * SECTOR, "seed {seed}");
        assert!(got[..SECTOR].iter().all(|&b| b == 1), "seed {seed}");
        for chunk in got[SECTOR..].chunks(SECTOR) {
            assert!(chunk.iter().all(|&b| b == chunk[0]) && (chunk[0] == 0 || chunk[0] == 2), "seed {seed}");
        }
        // Extended to the cached length although its last sector was not kept.
        if got.len() == 5 * SECTOR && got[4 * SECTOR..].iter().all(|&b| b == 0) {
            extended += 1;
        }
        if got.len() < 5 * SECTOR {
            short += 1;
        }
    }
    assert!(extended > 0, "no seed extended the file with zeros");
    assert!(short > 0, "no seed kept the old length");
}

/// Spec 8.5c: a power loss may keep any subset of the unlinks a directory sync did not cover, in any order.
/// `AnySubset` gives that: over the seeds, some keep a later unlink and drop an earlier one. `Prefix`, like every
/// other directory operation, never does.
#[test]
fn power_loss_any_subset_of_unlinks() {
    const FILES: u64 = 6;
    let name = |i: u64| format!("/j/{i:02}");
    let state = || {
        let sim = sim_with_dir();
        for i in 1..=FILES {
            sim.open(Path::new(&name(i)), OpenMode::CreateNew).unwrap().sync_data().unwrap();
        }
        sim.sync_dir(Path::new("/j")).unwrap();
        // Lowest first, as a trim unlinks; no directory sync after them.
        for i in 1..=FILES {
            sim.remove_file(Path::new(&name(i))).unwrap();
        }
        sim
    };
    let gone =
        |sim: &SimStorage| (1..=FILES).filter(|&i| !sim.exists(Path::new(&name(i))).unwrap()).collect::<Vec<_>>();
    // A later unlink kept while an earlier one was lost: the files gone are not 1..=n.
    let out_of_order = |g: &[u64]| g.iter().enumerate().any(|(k, &i)| i != k as u64 + 1);
    let mut any_out_of_order = 0;
    for seed in 0..seeds() {
        let sim = state();
        sim.power_loss_with(seed, UnlinkLoss::AnySubset);
        let g = gone(&sim);
        let again = state();
        again.power_loss_with(seed, UnlinkLoss::AnySubset);
        assert_eq!(gone(&again), g, "seed {seed}: not deterministic");
        any_out_of_order += usize::from(out_of_order(&g));

        let sim = state();
        sim.power_loss_with(seed, UnlinkLoss::Prefix);
        assert!(!out_of_order(&gone(&sim)), "seed {seed}: Prefix kept {:?}", gone(&sim));
    }
    assert!(any_out_of_order > 0, "no seed kept a later unlink and dropped an earlier one");
}
