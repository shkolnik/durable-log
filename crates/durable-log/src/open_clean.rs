//! The clean open (spec 8, "Clean open", C6 to C9): the last run closed cleanly, so the open keeps its generation,
//! its next seq and its spares, writes one small range with the open mark, and starts the threads.

use std::io;
use std::path::Path;
use std::sync::Arc;

use crate::Journal;
use crate::clock::JournalClock;
use crate::env::Env;
use crate::error::{Error, Result};
use crate::failpoint::hit;
use crate::format::frame::{
    CHECKPOINT_LEN, CheckpointState, MainFrame, OPEN_MARK, OPEN_PAD, Payload, RESERVED_TAIL, encode_main, frame_len,
};
use crate::format::header::{Activation, HEADER_LEN, HEADER_VERSION, SegmentHeader, SegmentKind};
use crate::format::names::{MAIN_DIR, REAP_DIR, SegName, parse_segment_name, segment_name};
use crate::open::{Boot, FsInfo, GENERATIONS_TMP, reap_book, reap_leftovers, start_reading, start_threads};
use crate::options::Options;
use crate::preparer::{Spare, SpareError, make_short};
use crate::recovery::{Recovered, unlink_trim_leftovers};
use crate::state::{SegMeta, Shared};
use crate::storage::{LockGuard, OpenMode, StorageFile};

/// The open mark's frame: a revision 2 `Checkpoint`.
const MARK_LEN: u64 = frame_len(CHECKPOINT_LEN) as u64;

/// Reads go in pieces of this size when C7 rewrites the rest of a segment before E's.
const CHUNK: u64 = 1 << 20;

fn io_err(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |source| Error::Io { path: path.to_path_buf(), source }
}

/// C6 to C9 on a locked `dir` whose recovery found a clean state (`rec.tail` is `TailState::Clean`). Recovery
/// changed nothing on disk. Ends in `open::start_threads` with a `Boot` that has `opened_clean` set and the kept
/// spares; C8 is `open::reap_leftovers` with the kept reap spare's id.
pub(crate) fn clean_open(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    fs: FsInfo,
    rec: Recovered,
) -> Result<Journal> {
    let storage = &*env.storage;
    let (kept, kept_reap) = keep_spares(&env, dir, &options, &rec)?;

    // Journal time starts at `max(system clock, R)`; after a clean close R is the close mark's reading (spec 9).
    let journal_clock = Arc::new(JournalClock::new(env.clock.clone(), start_reading(&env, &options, &rec)));
    let book = reap_book(&rec.certified, rec.reap_next_id, &rec.reap_activated);
    // The open mark carries the close mark's state with a fresh clock reading. The reap ids come from the reap book,
    // as a crash open's `GenerationStart` takes them: never below the close mark's.
    let certified =
        CheckpointState { next_reap_id: book.next_id, clock_reading: journal_clock.now_wall(), ..rec.certified };
    let shared = Shared::new(journal_clock, book);

    let placed = write_open_mark(&env, &dir.join(MAIN_DIR), &rec, certified, kept, options.segment_size)?;
    // C7 ends with both directories, before any thread starts: a kept spare's rename, or the short segment's, is
    // durable before a record can go into it.
    for sub in [MAIN_DIR, REAP_DIR] {
        let d = dir.join(sub);
        storage.sync_dir(&d).map_err(io_err(&d))?;
    }

    // C8, after C7's sync and never before it: C7 is what makes durable a `Trimmed` frame that a failed final sync
    // left in the page cache only (spec 8, case 3). Trim leftovers first, then the reap side.
    unlink_trim_leftovers(&env, &dir.join(MAIN_DIR), &rec.trim_leftovers)?;
    reap_leftovers(&env, dir, &rec, kept_reap)?;
    // The kept reap spare goes to the reap preparer as ready, so it is used, not filled again.
    let kept_reap_spare = match kept_reap {
        Some(id) => {
            let path = dir.join(REAP_DIR).join(segment_name(id));
            let file = storage.open(&path, OpenMode::ReadWrite).map_err(io_err(&path))?;
            Some(Spare { id, file, size: options.reap_segment_size })
        }
        None => None,
    };

    // C9: the generation and the next seq of the run that closed. No table entry, no `GenerationStart`.
    let mut catalog = rec.catalog.main;
    catalog.extend(placed.new_segment);
    let boot = Boot {
        shared,
        generations: rec.generations,
        generation: rec.generation,
        next_seq: rec.next_seq,
        last: rec.last,
        catalog,
        active: placed.active,
        end_offset: placed.end_offset,
        certified,
        main_preparer: None,
        opened_clean: true,
        kept_spares: placed.kept,
        kept_reap_spare,
    };
    start_threads(dir, options, env, lock_guard, fs, boot)
}

/// C6: deletes temporary files; keeps the main spares with consecutive ids after E's segment and the size the
/// options ask for, at most `spare_segments`, and unlinks the other main spares; fsyncs a directory only if
/// something in it was removed. Returns the kept main spares, open for writing, and the id of the reap spare to
/// keep (one of the right size, with a TTL). The other reap spares are in `rec.reap_delete`: C8 unlinks them.
fn keep_spares(env: &Env, dir: &Path, options: &Options, rec: &Recovered) -> Result<(Vec<Spare>, Option<u64>)> {
    let storage = &*env.storage;
    let main_dir = dir.join(MAIN_DIR);
    let mut removed = [false, false];
    for (i, sub) in [MAIN_DIR, REAP_DIR].into_iter().enumerate() {
        let d = dir.join(sub);
        for name in storage.list(&d).map_err(io_err(&d))? {
            if let Some(SegName::Temp(_)) = parse_segment_name(&name) {
                let p = d.join(&name);
                storage.remove_file(&p).map_err(io_err(&p))?;
                removed[i] = true;
            }
        }
    }
    let tmp = dir.join(GENERATIONS_TMP);
    if storage.exists(&tmp).map_err(io_err(&tmp))? {
        storage.remove_file(&tmp).map_err(io_err(&tmp))?;
        storage.sync_dir(dir).map_err(io_err(dir))?;
    }
    let mut kept = Vec::new();
    for &(id, size) in &rec.later_spares {
        let path = main_dir.join(segment_name(id));
        let next = rec.end.segment_id + 1 + kept.len() as u64;
        if id == next && size == options.segment_size && kept.len() < options.spare_segments {
            let file = storage.open(&path, OpenMode::ReadWrite).map_err(io_err(&path))?;
            kept.push(Spare { id, file, size });
        } else {
            storage.remove_file(&path).map_err(io_err(&path))?;
            removed[0] = true;
        }
    }
    for (i, sub) in [MAIN_DIR, REAP_DIR].into_iter().enumerate() {
        if removed[i] {
            let d = dir.join(sub);
            storage.sync_dir(&d).map_err(io_err(&d))?;
        }
    }
    let kept_reap = options.reap_ttl.and_then(|_| {
        rec.reap_spares.iter().filter(|&&(_, size)| size == options.reap_segment_size).map(|&(id, _)| id).max()
    });
    Ok((kept, kept_reap))
}

/// Where C7 left the writer.
struct Placed {
    /// The segment holding the open mark.
    active: Spare,
    /// The end of the open mark.
    end_offset: u64,
    /// The segment the open activated for the mark, if it did.
    new_segment: Option<SegMeta>,
    /// The kept spares the mark did not use.
    kept: Vec<Spare>,
}

/// C7: rewrites the bytes from the certified end offset to E as the walk read them (the internal frames since the
/// last record, the close mark last), puts the open mark at E if it fits the data area, and zeros up to
/// `min(E + OPEN_PAD, end of the segment)`; one write and one `fdatasync` per segment. A mark that does not fit
/// goes into the first kept spare, else into a new short segment, activated with this generation and the next seq,
/// as its opening frame, with one more `fdatasync`.
fn write_open_mark(
    env: &Env,
    main_dir: &Path,
    rec: &Recovered,
    state: CheckpointState,
    mut kept: Vec<Spare>,
    segment_size: u64,
) -> Result<Placed> {
    let storage = &*env.storage;
    let e = rec.end;
    let mut mark = Vec::new();
    let frame = MainFrame { generation: rec.generation, seq: OPEN_MARK, payload: Payload::Checkpoint(state) };
    encode_main(rec.salt, &frame, &mut mark);
    debug_assert_eq!(mark.len() as u64, MARK_LEN);
    let size_of = |id: u64| rec.catalog.main.iter().find(|m| m.id == id).map_or(0, |m| m.size);
    let open = |id: u64| {
        let path = main_dir.join(segment_name(id));
        storage.open(&path, OpenMode::ReadWrite).map(|f| (f, path.clone())).map_err(io_err(&path))
    };
    let fp = |name: &'static str, path: &Path| hit(&env.failpoints, name).map_err(io_err(path));

    let e_path = main_dir.join(segment_name(e.segment_id));
    fp("open.clean.before_mark", &e_path)?;
    let (from_id, from_off) = (rec.certified.segment_id, rec.certified.end_offset.max(HEADER_LEN));
    // A range that crosses a rollover (an internal frame, or the close mark itself, rolled over): each earlier
    // segment from the certified end offset, or from its header, to its end, zeros included (step 7's rule).
    for id in from_id..e.segment_id {
        let (file, path) = open(id)?;
        let start = if id == from_id { from_off } else { 0 };
        rewrite(&*file, &path, start, size_of(id))?;
        file.sync_data().map_err(io_err(&path))?;
    }
    let (file, path) = open(e.segment_id)?;
    let size = size_of(e.segment_id);
    let start = if from_id == e.segment_id { from_off.min(e.end_offset) } else { 0 };
    let mut buf = vec![0u8; (e.end_offset - start) as usize];
    file.read_exact_at(&mut buf, start).map_err(io_err(&path))?;
    // Like v1's `GenerationStart`, the open mark never uses the reserve.
    let at_e = e.end_offset + MARK_LEN <= size.saturating_sub(RESERVED_TAIL);
    if at_e {
        buf.extend_from_slice(&mark);
    }
    // Zeros after the mark, or after E when the mark goes elsewhere: they cover every piece of a torn frame an
    // earlier open may have left above E (spec 8, case 1).
    let pad_end = (e.end_offset + OPEN_PAD).min(size);
    buf.resize((pad_end - start) as usize, 0);
    file.write_all_at(&buf, start).map_err(io_err(&path))?;
    if at_e {
        fp("open.clean.after_mark", &path)?;
        file.sync_data().map_err(io_err(&path))?;
        fp("open.clean.after_sync", &path)?;
        let active = Spare { id: e.segment_id, file, size };
        return Ok(Placed { active, end_offset: e.end_offset + MARK_LEN, new_segment: None, kept });
    }
    file.sync_data().map_err(io_err(&path))?;

    // The mark does not fit the data area of E's segment: the first kept spare, else a short segment. A full disk
    // fails the open; it never turns into a crash open.
    let (spare, short) = if kept.is_empty() {
        // `make_short` takes the size as given: never more than the journal's segments.
        let short_env = Env { short_segment: env.short_segment.min(segment_size), ..env.clone() };
        match make_short(&short_env, main_dir, rec.salt, e.segment_id + 1) {
            Ok(spare) => (spare, true),
            Err(SpareError::DiskFull) => return Err(Error::NoSpace),
            // Any other error of the short segment: an I/O failure of the open, never `NoSpace`.
            Err(SpareError::Io(path, source)) => return Err(Error::Io { path, source }),
            Err(SpareError::Stopped) => {
                let source = io::Error::other("the short segment for the open mark could not be made");
                return Err(Error::Io { path: main_dir.to_path_buf(), source });
            }
        }
    } else {
        (kept.remove(0), false)
    };
    let path = main_dir.join(segment_name(spare.id));
    let header = SegmentHeader {
        version: HEADER_VERSION,
        kind: SegmentKind::Main,
        id: spare.id,
        salt: rec.salt,
        activation: Some(Activation {
            generation: rec.generation,
            first_seq: rec.next_seq,
            activated_at: state.clock_reading,
            expires_at: 0,
        }),
    };
    let mut buf = header.encode().to_vec();
    buf.extend_from_slice(&mark);
    spare.file.write_all_at(&buf, 0).map_err(io_err(&path))?;
    if short {
        fp("open.short.after_activate", &path)?;
    }
    fp("open.clean.after_mark", &path)?;
    spare.file.sync_data().map_err(io_err(&path))?;
    fp("open.clean.after_sync", &path)?;
    let meta = SegMeta {
        id: spare.id,
        generation: rec.generation,
        first_seq: rec.next_seq,
        size: spare.size,
        activated_at: state.clock_reading,
    };
    Ok(Placed { active: spare, end_offset: HEADER_LEN + MARK_LEN, new_segment: Some(meta), kept })
}

/// Reads `a..b` and writes the same bytes back, in pieces: the pages become dirty again, so the next
/// `fdatasync` puts them on disk even if an earlier sync of them failed.
fn rewrite(file: &dyn StorageFile, path: &Path, a: u64, b: u64) -> Result<()> {
    let mut at = a;
    let mut buf = Vec::new();
    while at < b {
        let n = (b - at).min(CHUNK) as usize;
        buf.resize(n, 0);
        file.read_exact_at(&mut buf, at).map_err(io_err(path))?;
        file.write_all_at(&buf, at).map_err(io_err(path))?;
        at += n as u64;
    }
    Ok(())
}
