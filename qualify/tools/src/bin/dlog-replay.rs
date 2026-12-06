//! Replays a `dm-log-writes` log onto a device and runs a hook at every flush point.
//!
//! Format source: the Linux kernel's `drivers/md/dm-log-writes.c` (v6.12) and xfstests'
//! `src/log-writes/log-writes.{c,h}`, both read for this tool; no code is copied from them. The log device holds:
//!
//! - at byte 0, one block with the super: `magic: u64`, `version: u64`, `nr_entries: u64`, `sectorsize: u32`, all
//!   little-endian (magic `0x6a736677736872`, version 1). `sectorsize` is the data device's logical block size, and
//!   every sector number and count below is in units of it;
//! - from byte `sectorsize`, `nr_entries` entries. Each entry is one block that starts with `sector: u64`,
//!   `nr_sectors: u64`, `flags: u64`, `data_len: u64`, followed by `nr_sectors` blocks of written data. A mark keeps
//!   its name inline after the 32-byte header (`data_len` bytes) and has no data blocks; a discard has no data
//!   blocks either. Flags: 1 flush, 2 FUA, 4 discard, 8 mark, 16 metadata.
//!
//! The kernel logs a write only once a flush or FUA covers it, so the log up to a flush or FUA entry is exactly the
//! state the device guaranteed at that point. The super's `nr_entries` is rewritten after each FUA and mark entry and
//! when the target is removed, so read the log after `dmsetup remove`.
//!
//! Usage: `dlog-replay --log DEV --replay DEV [--from-mark NAME] [--each-flush CMD] [--verify DEV]`.
//!
//! Entries are written to the replay device in log order. At each entry with the flush or FUA flag, after the mark
//! named by `--from-mark` (or from the start), the replay device is synced and `sh -c CMD` runs with
//! `DLOG_ENTRY` (entry index), `DLOG_POINT` (flush point count), `DLOG_LAST_MARK` (the last mark seen, or empty) and
//! `DLOG_FLAGS`. A hook that exits non-zero is counted as a failed point; replay goes on. `--verify DEV` compares the
//! replay device with `DEV` after the whole log, which checks this reader against the real data device.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::process::{Command, ExitCode};

const MAGIC: u64 = 0x6a_7366_7773_6872;
const VERSION: u64 = 1;
const FLUSH: u64 = 1;
const FUA: u64 = 2;
const DISCARD: u64 = 4;
const MARK: u64 = 8;
const KNOWN_FLAGS: u64 = 0x1f;

struct Args {
    log: String,
    replay: String,
    from_mark: Option<String>,
    each_flush: Option<String>,
    verify: Option<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut log = None;
    let mut replay = None;
    let mut from_mark = None;
    let mut each_flush = None;
    let mut verify = None;
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        let mut val = || it.next().ok_or(format!("{a} needs a value"));
        match a.as_str() {
            "--log" => log = Some(val()?),
            "--replay" => replay = Some(val()?),
            "--from-mark" => from_mark = Some(val()?),
            "--each-flush" => each_flush = Some(val()?),
            "--verify" => verify = Some(val()?),
            _ => return Err(format!("unknown argument {a}")),
        }
    }
    Ok(Args {
        log: log.ok_or("--log is required")?,
        replay: replay.ok_or("--replay is required")?,
        from_mark,
        each_flush,
        verify,
    })
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn flags_text(flags: u64) -> String {
    let names = [(FLUSH, "flush"), (FUA, "fua"), (DISCARD, "discard"), (MARK, "mark"), (16, "metadata")];
    let parts: Vec<&str> = names.iter().filter(|(f, _)| flags & f != 0).map(|(_, n)| *n).collect();
    if parts.is_empty() { "write".to_string() } else { parts.join("+") }
}

#[derive(Default)]
struct Totals {
    writes: u64,
    bytes: u64,
    flush_entries: u64,
    marks: u64,
    discards: u64,
    points: u64,
    failed: u64,
}

fn run(a: &Args) -> Result<Totals, String> {
    let log = File::open(&a.log).map_err(|e| format!("open {}: {e}", a.log))?;
    let replay =
        OpenOptions::new().read(true).write(true).open(&a.replay).map_err(|e| format!("open {}: {e}", a.replay))?;
    let mut sup = [0u8; 28];
    log.read_exact_at(&mut sup, 0).map_err(|e| format!("read the super: {e}"))?;
    let (magic, version, nr_entries) = (u64_at(&sup, 0), u64_at(&sup, 8), u64_at(&sup, 16));
    let ss = u32::from_le_bytes(sup[24..28].try_into().unwrap()) as u64;
    if magic != MAGIC || version != VERSION {
        return Err(format!("not a dm-log-writes log: magic {magic:#x} version {version}"));
    }
    if !(512..=65536).contains(&ss) || !ss.is_power_of_two() {
        return Err(format!("bad sector size {ss}"));
    }
    println!("replay: log {} has {nr_entries} entries, sector size {ss}", a.log);

    let mut t = Totals::default();
    let mut started = a.from_mark.is_none();
    let mut last_mark = String::new();
    let mut header = vec![0u8; ss as usize];
    let mut at = ss;
    for entry in 0..nr_entries {
        log.read_exact_at(&mut header, at).map_err(|e| format!("entry {entry} at byte {at}: {e}"))?;
        at += ss;
        let (sector, nr_sectors, flags, data_len) =
            (u64_at(&header, 0), u64_at(&header, 8), u64_at(&header, 16), u64_at(&header, 24));
        if flags & !KNOWN_FLAGS != 0 {
            return Err(format!("entry {entry}: unknown flags {flags:#x}"));
        }
        if flags & MARK != 0 {
            let len = (data_len as usize).min(ss as usize - 32);
            last_mark = String::from_utf8_lossy(&header[32..32 + len]).into_owned();
            t.marks += 1;
            if a.from_mark.as_deref() == Some(last_mark.as_str()) {
                started = true;
            }
            continue;
        }
        let offset = sector * ss;
        let len = nr_sectors * ss;
        if flags & DISCARD != 0 {
            // Replayed as zeros; the scripts make filesystems with discard off, so none is expected.
            t.discards += 1;
            let zeros = vec![0u8; 1 << 20];
            let mut done = 0;
            while done < len {
                let n = (len - done).min(zeros.len() as u64) as usize;
                replay.write_all_at(&zeros[..n], offset + done).map_err(|e| format!("discard {entry}: {e}"))?;
                done += n as u64;
            }
        } else if len > 0 {
            let mut data = vec![0u8; len as usize];
            log.read_exact_at(&mut data, at).map_err(|e| format!("data of entry {entry}: {e}"))?;
            at += len;
            replay.write_all_at(&data, offset).map_err(|e| format!("write entry {entry}: {e}"))?;
            t.writes += 1;
            t.bytes += len;
        }
        if flags & (FLUSH | FUA) != 0 {
            t.flush_entries += 1;
            if started && let Some(cmd) = &a.each_flush {
                replay.sync_all().map_err(|e| format!("sync the replay device: {e}"))?;
                t.points += 1;
                let status = Command::new("sh")
                    .args(["-c", cmd])
                    .env("DLOG_ENTRY", entry.to_string())
                    .env("DLOG_POINT", t.points.to_string())
                    .env("DLOG_LAST_MARK", &last_mark)
                    .env("DLOG_FLAGS", flags_text(flags))
                    .status()
                    .map_err(|e| format!("run the hook: {e}"))?;
                if !status.success() {
                    t.failed += 1;
                    println!("replay: FAILED point {} (entry {entry}, last mark {last_mark:?}): {status}", t.points);
                }
            }
        }
    }
    replay.sync_all().map_err(|e| format!("sync the replay device: {e}"))?;
    if !started {
        return Err(format!("the mark {:?} is not in the log", a.from_mark));
    }
    if let Some(verify) = &a.verify {
        compare(&replay, verify)?;
    }
    Ok(t)
}

/// Compares the replay device with `other` byte for byte.
fn compare(replay: &File, other: &str) -> Result<(), String> {
    let other_file = File::open(other).map_err(|e| format!("open {other}: {e}"))?;
    let size = |f: &File| -> Result<u64, String> {
        use std::io::{Seek, SeekFrom};
        let mut f = f.try_clone().map_err(|e| e.to_string())?;
        f.seek(SeekFrom::End(0)).map_err(|e| e.to_string())
    };
    let n = size(replay)?.min(size(&other_file)?);
    let mut a = vec![0u8; 1 << 20];
    let mut b = vec![0u8; 1 << 20];
    let mut off = 0u64;
    while off < n {
        let len = (n - off).min(a.len() as u64) as usize;
        replay.read_exact_at(&mut a[..len], off).map_err(|e| e.to_string())?;
        other_file.read_exact_at(&mut b[..len], off).map_err(|e| e.to_string())?;
        if a[..len] != b[..len] {
            let i = a[..len].iter().zip(&b[..len]).position(|(x, y)| x != y).unwrap_or(0);
            return Err(format!("the full replay differs from {other} at byte {}", off + i as u64));
        }
        off += len as u64;
    }
    println!("replay: the full replay matches {other} over {n} bytes");
    Ok(())
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("dlog-replay: {e}");
            return ExitCode::from(2);
        }
    };
    match run(&args) {
        Ok(t) => {
            println!(
                "replay: {} writes ({} bytes), {} flush or FUA entries, {} marks, {} discards; {} flush points \
                 checked, {} failed",
                t.writes, t.bytes, t.flush_entries, t.marks, t.discards, t.points, t.failed
            );
            if t.failed == 0 { ExitCode::SUCCESS } else { ExitCode::FAILURE }
        }
        Err(e) => {
            eprintln!("dlog-replay: {e}");
            ExitCode::FAILURE
        }
    }
}
