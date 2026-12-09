//! Open: create a new journal (gate 2); recover an existing one (gate 3, spec 8).

use std::collections::BTreeMap;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::clock::JournalClock;
use crate::env::Env;
use crate::error::{CorruptDetail, Error, FailCause, Result};
use crate::format::frame::{
    CheckpointState, GENERATION_START_LEN, GenerationStart, MainFrame, Payload, RESERVED_TAIL, encode_main, frame_len,
};
use crate::format::generations::{GenEntry, Generations};
use crate::format::header::{Activation, HEADER_LEN, HEADER_VERSION, HeaderParse, SegmentHeader, SegmentKind};
use crate::format::names::{GENERATIONS, LOCK, MAIN_DIR, REAP_DIR, SegName, parse_segment_name, segment_name};
use crate::fsclass::FsClass;
use crate::journal::{Inner, Journal, ThreadExits};
use crate::options::{Options, Prefill};
use crate::position::{Generation, Position};
use crate::preparer::{Ids, Preparer, Spare, SpareError};
use crate::read::ReadState;
use crate::reap::{ReaperOpts, run_reaper};
use crate::recovery::{Mode, recover};
use crate::state::{
    Catalog, DirtyFile, FrameAt, Lifecycle, ReapBook, SegMeta, Shared, SyncOpts, Visible, WriterHandle,
};
use crate::storage::{LockGuard, OpenMode};
use crate::sync::run_sync;
use crate::writer::{WriterSetup, run_writer};

/// The `generations` file is written here first, then renamed, so a crash never leaves a short `generations`.
pub(crate) const GENERATIONS_TMP: &str = "generations.tmp";

/// Validates `options`, creates or recovers the journal in `dir`, and starts its threads. All I/O errors carry the
/// path.
pub(crate) fn open_journal(dir: &Path, options: Options, env: Env) -> Result<Journal> {
    options.validate()?;
    let storage = &*env.storage;
    // Spec 8.1: the filesystem is checked before the directory or `LOCK` is created.
    let fs = crate::fsclass::check(storage, dir, options.allow_network_fs)?;
    if storage.exists(dir).map_err(io_err(dir))? {
        if !storage.is_dir(dir).map_err(io_err(dir))? {
            let source = io::Error::new(io::ErrorKind::NotADirectory, "the journal path is not a directory");
            return Err(Error::Io { path: dir.to_path_buf(), source });
        }
    } else {
        // The parent must exist.
        storage.create_dir(dir).map_err(io_err(dir))?;
        let parent = match dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        storage.sync_dir(parent).map_err(io_err(parent))?;
    }
    // A directory holding something a journal never holds is refused before the lock, so no `LOCK` file is left
    // in it. Only the top-level names are read here: a journal, even one being created by a concurrent opener that
    // holds the lock, never has other names, so this cannot refuse a real journal. Everything else waits for the lock.
    let names = storage.list(dir).map_err(io_err(dir))?;
    if !names.iter().any(|n| n == GENERATIONS) {
        check_journal_names(dir, &names)?;
    }
    // Spec 8.1: the lock comes before anything inside the directory is read or changed.
    let lock_path = dir.join(LOCK);
    let lock = match storage.try_lock(&lock_path) {
        Ok(guard) => guard,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Err(Error::Locked),
        Err(e) => return Err(Error::Io { path: lock_path, source: e }),
    };
    let names = storage.list(dir).map_err(io_err(dir))?;
    if names.iter().any(|n| n == GENERATIONS) {
        return open_existing(dir, options, env, lock, fs);
    }
    clear_unfinished_create(&env, dir, &names)?;
    create_new(dir, options, env, lock, fs)
}

/// Without `generations`, a journal directory holds only `LOCK`, `generations.tmp`, `main/` and `reap/`.
fn check_journal_names(dir: &Path, names: &[String]) -> Result<()> {
    match names.iter().find(|n| ![LOCK, GENERATIONS_TMP, MAIN_DIR, REAP_DIR].contains(&n.as_str())) {
        Some(other) => Err(Error::UnsupportedFormat {
            path: dir.to_path_buf(),
            detail: format!("the directory holds {other:?} and no generations file"),
        }),
        None => Ok(()),
    }
}

/// A directory without `generations` is empty or an unfinished create: `generations` is renamed into place and its
/// directory synced before any segment is made. So it may hold `generations.tmp`, `main/`, `reap/`, temp files and
/// valid spares. Any other segment file (an activated one, a damaged or newer-format header, a short file) cannot
/// come from a crash during create: it is `Corrupt` (spec 5.6) and nothing is removed. Any other name means it is
/// not a journal directory.
fn clear_unfinished_create(env: &Env, dir: &Path, names: &[String]) -> Result<()> {
    let storage = &*env.storage;
    let not_journal = |detail: String| Error::UnsupportedFormat { path: dir.to_path_buf(), detail };
    check_journal_names(dir, names)?;
    let mut remove = Vec::new();
    for (sub, kind) in [(MAIN_DIR, SegmentKind::Main), (REAP_DIR, SegmentKind::Reap)] {
        if !names.iter().any(|n| n == sub) {
            continue;
        }
        let d = dir.join(sub);
        for name in storage.list(&d).map_err(io_err(&d))? {
            let path = d.join(&name);
            match parse_segment_name(&name) {
                Some(SegName::Segment(id)) => {
                    let file = storage.open(&path, OpenMode::Read).map_err(io_err(&path))?;
                    let mut b = [0u8; HEADER_LEN as usize];
                    let header = if file.len().map_err(io_err(&path))? >= HEADER_LEN {
                        file.read_exact_at(&mut b, 0).map_err(io_err(&path))?;
                        SegmentHeader::decode(&b)
                    } else {
                        HeaderParse::Damaged
                    };
                    let detail = match header {
                        HeaderParse::Valid(h) if h.kind == kind && h.id == id && h.activation.is_none() => None,
                        HeaderParse::Valid(h) if h.activation.is_some() => {
                            Some("an activated segment exists but the generations file does not")
                        }
                        _ => Some("a segment that is not a valid spare exists but the generations file does not"),
                    };
                    if let Some(detail) = detail {
                        return Err(Error::Corrupt(Box::new(CorruptDetail {
                            path,
                            offset: 0,
                            position: None,
                            detail: detail.into(),
                        })));
                    }
                }
                Some(SegName::Temp(_)) => {}
                None => return Err(not_journal(format!("{} is not a segment file", path.display()))),
            }
            remove.push(path);
        }
    }
    for path in &remove {
        storage.remove_file(path).map_err(io_err(path))?;
    }
    let tmp = dir.join(GENERATIONS_TMP);
    if names.iter().any(|n| n == GENERATIONS_TMP) {
        storage.remove_file(&tmp).map_err(io_err(&tmp))?;
    }
    if !remove.is_empty() || names.iter().any(|n| n == GENERATIONS_TMP) {
        for sub in [MAIN_DIR, REAP_DIR] {
            if names.iter().any(|n| n == sub) {
                let d = dir.join(sub);
                storage.sync_dir(&d).map_err(io_err(&d))?;
            }
        }
        storage.sync_dir(dir).map_err(io_err(dir))?;
    }
    Ok(())
}

fn io_err(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |source| Error::Io { path: path.to_path_buf(), source }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// A new salt: the wall time and process id hashed with a fresh random key. Never 0.
fn random_salt(env: &Env) -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_i64(env.clock.wall_nanos());
    h.write_u32(std::process::id());
    h.finish().max(1)
}

/// Creates the journal in a locked `dir` holding nothing else (spec 5.5, 5.6), then starts generation 1.
fn create_new(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    fs: (Option<String>, FsClass),
) -> Result<Journal> {
    let storage = &*env.storage;
    for sub in [MAIN_DIR, REAP_DIR] {
        let d = dir.join(sub);
        if !storage.exists(&d).map_err(io_err(&d))? {
            storage.create_dir(&d).map_err(io_err(&d))?;
        }
    }
    let salt = env.salt.unwrap_or_else(|| random_salt(&env));

    // The table under a temporary name, synced, then renamed and the directory synced: a power loss leaves either
    // no `generations` or a complete one.
    let tmp = dir.join(GENERATIONS_TMP);
    let gen_path = dir.join(GENERATIONS);
    let mut generations = Generations::create(storage, &tmp, salt)?;
    generations.append(storage, &tmp, GenEntry { generation: 1, first_seq: 1 })?;
    storage.rename(&tmp, &gen_path).map_err(io_err(&tmp))?;
    storage.sync_dir(dir).map_err(io_err(dir))?;
    let journal_clock = Arc::new(JournalClock::new(env.clock.clone(), 0));
    let start = Start {
        generations,
        generation: 1,
        next_seq: 1,
        last: None,
        catalog: Vec::new(),
        resume: None,
        next_main_id: 1,
        base: CheckpointState { next_reap_id: 1, ..CheckpointState::default() },
        journal_clock,
        reap_next_id: 1,
        reap_activated: BTreeMap::new(),
    };
    start_generation(dir, options, env, lock_guard, start, fs)
}

/// Recovers the journal in a locked `dir` (spec 8, steps 2-7), then starts the next generation (step 9).
fn open_existing(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    fs: (Option<String>, FsClass),
) -> Result<Journal> {
    let storage = &*env.storage;
    let rec = recover(&env, dir, Mode::Repair)?;
    let clock_start = start_reading(&env, &options, &rec);
    let mut generations = rec.generations;
    // Spec 5.5: higher than any generation in the table or on disk; the table entry is synced first.
    let generation = generations.entries.last().map_or(0, |e| e.generation).max(rec.max_generation) + 1;
    generations.append(storage, &dir.join(GENERATIONS), GenEntry { generation, first_seq: rec.next_seq })?;
    let resume = rec.catalog.main.iter().find(|m| m.id == rec.end.segment_id).map(|m| (m.id, m.size, rec.end));
    let start = Start {
        generations,
        generation,
        next_seq: rec.next_seq,
        last: rec.last,
        catalog: rec.catalog.main,
        resume: resume.map(|(id, size, end)| (id, size, end.end_offset)),
        next_main_id: rec.next_main_id,
        base: rec.certified,
        journal_clock: Arc::new(JournalClock::new(env.clock.clone(), clock_start)),
        reap_next_id: rec.reap_next_id,
        reap_activated: rec.reap_activated,
    };
    start_generation(dir, options, env, lock_guard, start, fs)
}

/// Where journal time restarts (spec 9). `R` is the newest clock reading recovery found: in the valid prefix's
/// `Checkpoint`, `GenerationStart` and `Reaped` frames, or as the activation time of a reap segment it kept. While
/// a reap segment is unreaped, the reaper keeps a reading at most `C` old on disk (`clock_checkpoint_interval`, R13),
/// so the crash came at most about `C` after `R`. If the system clock is below `R` and a kept reap segment may hold
/// an unexpired body, journal time starts at `R + C` (this open's `C`): a record that expired before the crash then
/// stays expired, and records may expire up to `C` early instead. Otherwise it starts at `max(system clock, R)`.
/// After a clean close the valid prefix ends with the close-marked `Checkpoint`, whose reading is the time of the
/// stop, so there is no bump: repeated clean restarts never move journal time ahead.
fn start_reading(env: &Env, options: &Options, rec: &crate::recovery::Recovered) -> i64 {
    let reading = rec.certified.clock_reading.max(rec.reap_clock);
    if rec.was_clean() || rec.reap_activated.is_empty() || env.clock.wall_nanos() >= reading {
        return reading;
    }
    let interval = options.effective_clock_checkpoint_interval();
    reading.saturating_add(i64::try_from(interval.as_nanos()).unwrap_or(i64::MAX))
}

/// What a new generation starts from.
struct Start {
    generations: Generations,
    generation: u64,
    next_seq: u64,
    /// The last surviving record, certified (recovery synced everything up to E).
    last: Option<Position>,
    /// The surviving main segments.
    catalog: Vec<SegMeta>,
    /// E's segment `(id, size, E's offset)`, resumed if `GenerationStart` fits in its data area.
    resume: Option<(u64, u64, u64)>,
    next_main_id: u64,
    /// `reaped_through` and `next_reap_id` carried into the new certified state.
    base: CheckpointState,
    journal_clock: Arc<JournalClock>,
    /// Recovery's part of the next reap id (spec 8.8): one past the highest id on disk or named by a `ReapRef` in
    /// the valid prefix.
    reap_next_id: u64,
    /// The activated reap segments recovery kept, with their `expires-at`.
    reap_activated: BTreeMap<u64, i64>,
}

/// The reap book at open (spec 8.8): `next_id` above every reap id the journal could have used, `max(next_reap_id,
/// highest id on disk + 1, reaped_through + 1, highest id named by a walked ReapRef + 1)`, and the activated
/// segments recovery kept. No reap segment is resumed: the writer activates a new one for the next reapable append.
fn reap_book(st: &Start) -> ReapBook {
    let reaped_through = st.base.reaped_through;
    ReapBook {
        next_id: st.base.next_reap_id.max(reaped_through + 1).max(st.reap_next_id).max(1),
        reaped_through,
        activated: st.reap_activated.clone(),
        ..ReapBook::default()
    }
}

/// Writes the generation's `GenerationStart` (in E's segment, or as the first frame of a newly activated spare),
/// syncs it, and starts the threads (spec 5.5, 8.9).
fn start_generation(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    st: Start,
    (fs_type, fs_class): (Option<String>, FsClass),
) -> Result<Journal> {
    let storage = &*env.storage;
    let main_dir = dir.join(MAIN_DIR);
    let salt = st.generations.salt;
    let reap_dir = dir.join(REAP_DIR);
    let reap_book = reap_book(&st);
    let next_reap_id = reap_book.next_id;
    let shared = Shared::new(st.journal_clock.clone(), reap_book);
    let on_failure: Arc<dyn Fn(FailCause) + Send + Sync> = {
        let shared = shared.clone();
        Arc::new(move |cause| shared.fail(cause))
    };
    let now = st.journal_clock.now_wall();
    let mut certified = CheckpointState {
        certified_generation: st.last.map_or(0, |p| p.generation().get()),
        certified_seq: st.last.map_or(0, |p| p.seq()),
        segment_id: 0,
        end_offset: 0,
        reaped_through: st.base.reaped_through,
        next_reap_id,
        clock_reading: now,
        trimmed_through: st.base.trimmed_through,
    };
    let gs_len = frame_len(GENERATION_START_LEN) as u64;
    let start_preparer = |next_id: u64| {
        // On an error from here on, dropping the preparer stops and joins its thread.
        Arc::new(Preparer::start(
            &env,
            &main_dir,
            SegmentKind::Main,
            salt,
            Ids::Local(next_id),
            options.segment_size,
            options.spare_segments,
            on_failure.clone(),
            Prefill::Background,
            Vec::new(),
        ))
    };
    let mut catalog = st.catalog;
    let fits = st.resume.filter(|&(_, size, end)| end + gs_len <= size.saturating_sub(RESERVED_TAIL));
    let (preparer, active, gs_at) = match fits {
        Some((id, size, end)) => {
            let path = main_dir.join(segment_name(id));
            let file = storage.open(&path, OpenMode::ReadWrite).map_err(io_err(&path))?;
            (None, Spare { id, file, size }, end)
        }
        None => {
            let preparer = start_preparer(st.next_main_id.max(1));
            let spare = match preparer.take() {
                Ok(spare) => spare,
                Err(SpareError::DiskFull) => return Err(Error::NoSpace),
                Err(SpareError::Stopped) => return Err(preparer_error(&shared, &main_dir)),
            };
            let path = main_dir.join(segment_name(spare.id));
            let header = SegmentHeader {
                version: HEADER_VERSION,
                kind: SegmentKind::Main,
                id: spare.id,
                salt,
                activation: Some(Activation {
                    generation: st.generation,
                    first_seq: st.next_seq,
                    activated_at: now,
                    expires_at: 0,
                }),
            };
            spare.file.write_all_at(&header.encode(), 0).map_err(io_err(&path))?;
            // Between the activation and the `GenerationStart`: a crash here leaves a segment activated for a
            // generation that never started.
            crate::failpoint::hit(&env.failpoints, "open.after_activate").map_err(io_err(&path))?;
            catalog.push(SegMeta { id: spare.id, generation: st.generation, first_seq: st.next_seq, size: spare.size });
            (Some(preparer), spare, HEADER_LEN)
        }
    };
    // The certified state ends at E; with no surviving segment, where the new segment's frames begin.
    match st.resume {
        Some((id, _, end)) => (certified.segment_id, certified.end_offset) = (id, end),
        None => (certified.segment_id, certified.end_offset) = (active.id, HEADER_LEN),
    }
    let start = GenerationStart {
        generation: st.generation,
        first_seq: st.next_seq,
        prev_generation: certified.certified_generation,
        prev_last_seq: certified.certified_seq,
        state: certified,
        flags: 0,
    };
    let mut buf = Vec::new();
    let frame = MainFrame { generation: st.generation, seq: 0, payload: Payload::GenerationStart(start) };
    encode_main(salt, &frame, &mut buf);
    let seg_path = main_dir.join(segment_name(active.id));
    active.file.write_all_at(&buf, gs_at).map_err(io_err(&seg_path))?;
    active.file.sync_data().map_err(io_err(&seg_path))?;
    let end = gs_at + buf.len() as u64;
    let preparer = match preparer {
        Some(p) => p,
        None => start_preparer(active.id + 1),
    };

    {
        let mut book = lock(&shared.book);
        book.files.push(DirtyFile {
            kind: SegmentKind::Main,
            id: active.id,
            file: active.file.clone(),
            written: end,
            synced: end,
            active: true,
        });
        book.visible_pos = st.last;
        book.visible_at = FrameAt { segment_id: active.id, end_offset: end };
    }
    *lock(&shared.catalog) = Arc::new(Catalog { main: catalog });
    shared.visible.send_replace(Visible { last: st.last, segment_id: active.id, end_offset: end });
    // Recovery synced everything up to E, and `GenerationStart` certifies it.
    shared.durable.send_modify(|d| d.durable = st.last);

    // Reap spares only with a TTL: without one no reapable record is accepted (spec 9).
    let reap_preparer = options.reap_ttl.map(|_| {
        Arc::new(Preparer::start(
            &env,
            &reap_dir,
            SegmentKind::Reap,
            salt,
            Ids::Reap(shared.reap.clone()),
            options.reap_segment_size,
            1,
            on_failure.clone(),
            Prefill::Background,
            Vec::new(),
        ))
    });

    let admission = Arc::new(tokio::sync::Semaphore::new(options.queue_bytes));
    let (writer, inbox) = WriterHandle::new();
    // Three threads: the writer (which joins the preparers as it exits), the sync thread and the reaper.
    let exits = ThreadExits::new(3, shared.clone(), lock_guard);
    let setup = WriterSetup {
        inbox,
        main_preparer: preparer.clone(),
        admission: admission.clone(),
        reap_preparer: reap_preparer.clone(),
        main_dir: main_dir.clone(),
        reap_dir: reap_dir.clone(),
        reap_ttl: options.reap_ttl.unwrap_or_default(),
        reap_roll: options.effective_reap_roll().unwrap_or_default(),
        salt,
        generation: st.generation,
        next_seq: st.next_seq,
        active,
        end_offset: end,
        certified,
        max_batch_bytes: options.max_batch_bytes,
        sync_trigger_bytes: options.sync_trigger_bytes,
    };
    {
        let (shared2, env2) = (shared.clone(), env.clone());
        spawn("durable-log-writer", &env, &shared, &exits, None, move || run_writer(shared2, env2, setup))
            .map_err(io_err(dir))?;
    }
    let sync_opts = SyncOpts { interval: options.sync_interval };
    {
        let (shared2, env2, writer2) = (shared.clone(), env.clone(), writer.clone());
        let spawned = spawn("durable-log-sync", &env, &shared, &exits, Some(writer.clone()), move || {
            run_sync(shared2, env2, sync_opts, writer2)
        });
        if let Err(e) = spawned {
            // The writer is running: fail the journal so it exits. The sync thread never started.
            shared.fail(FailCause { what: "spawn the sync thread".into(), path: None, source: None });
            exits.exited();
            exits.exited();
            writer.wake();
            return Err(Error::Io { path: dir.to_path_buf(), source: e });
        }
    }
    let read = Arc::new(ReadState::new(&options));
    {
        let clock_interval = options.effective_clock_checkpoint_interval();
        let opts = ReaperOpts { interval: options.reap_interval, clock_interval, reap_dir };
        let (shared2, env2, writer2, read2) = (shared.clone(), env.clone(), writer.clone(), read.clone());
        let spawned = spawn("durable-log-reaper", &env, &shared, &exits, Some(writer.clone()), move || {
            run_reaper(shared2, env2, opts, writer2, read2)
        });
        if let Err(e) = spawned {
            // The writer and the sync thread are running: fail the journal so they exit.
            shared.fail(FailCause { what: "spawn the reaper thread".into(), path: None, source: None });
            exits.exited();
            writer.wake();
            return Err(Error::Io { path: dir.to_path_buf(), source: e });
        }
    }

    Ok(Journal {
        inner: Arc::new(Inner {
            shared,
            writer,
            main_preparer: preparer,
            reap_preparer,
            generations: st.generations,
            generation: Generation::new(st.generation),
            admission,
            options,
            env,
            dir: dir.to_path_buf(),
            fs_type,
            fs_class,
            opened_clean: false,
            exits,
            read,
        }),
    })
}

/// The preparer stopped during open: it reported why through `on_failure`.
fn preparer_error(shared: &Shared, main_dir: &Path) -> Error {
    let Some(cause) = shared.failed() else {
        return Error::Io { path: main_dir.to_path_buf(), source: io::Error::other("the preparer stopped") };
    };
    let path: PathBuf = cause.path.clone().unwrap_or_else(|| main_dir.to_path_buf());
    let kind = cause.source.as_ref().map_or(io::ErrorKind::Other, io::Error::kind);
    Error::Io { path, source: io::Error::new(kind, cause.to_string()) }
}

/// Starts a journal thread through `Env::spawn`, which counts it before it starts and drops its `ThreadGuard` (and
/// so calls `thread_done`) after this wrapper returns. The wrapper runs `body` under
/// `catch_unwind`, fails the journal on a panic or on a return while the journal is still open, wakes the writer
/// (when given) so it sees that, then reports its exit to `exits` (the last one out releases the lock).
fn spawn(
    name: &str,
    env: &Env,
    shared: &Arc<Shared>,
    exits: &Arc<ThreadExits>,
    writer: Option<WriterHandle>,
    body: impl FnOnce() + Send + 'static,
) -> io::Result<()> {
    let (shared, exits) = (shared.clone(), exits.clone());
    let label = name.to_string();
    env.spawn(name, move || {
        if catch_unwind(AssertUnwindSafe(body)).is_err() {
            shared.fail(FailCause { what: format!("{label} thread panicked"), path: None, source: None });
        } else if matches!(*lock(&shared.lifecycle), Lifecycle::Open) {
            shared.fail(FailCause { what: format!("{label} thread exited unexpectedly"), path: None, source: None });
        }
        if let Some(writer) = writer {
            writer.wake();
        }
        exits.exited();
    })?;
    Ok(())
}

#[cfg(all(test, feature = "fault-injection"))]
mod tests {
    use super::*;
    use crate::env::TestEnv;
    use crate::storage::{Crash, Storage};

    /// Every storage call of a new-journal open, cut by a kill or a power loss: `generations` is either absent or
    /// complete, in the page cache and on disk.
    #[test]
    fn create_crash_leaves_no_short_generations() {
        let dir = Path::new("/j");
        let gen_path = dir.join(GENERATIONS);
        let options = Options { segment_size: 1 << 20, max_record: 256 << 10, ..Options::default() };
        for power_loss in [false, true] {
            let mut finished = false;
            for n in 1..1000u64 {
                let (env, sim, _clock) = TestEnv::sim(n);
                sim.crash_at_op(n, if power_loss { Crash::PowerLoss(n) } else { Crash::Kill });
                let opened = open_journal(dir, options.clone(), Env::from(&env));
                finished = opened.is_ok();
                drop(opened);
                env.threads.wait_all_exited();
                // If open got past op `n` before the crash fired, disarm it: the checks below count as calls too.
                sim.crash_at_op(u64::MAX, Crash::Kill);
                let check = |storage: &dyn Storage, view: &str| {
                    if storage.exists(&gen_path).unwrap() {
                        let g = Generations::load(storage, &gen_path)
                            .unwrap_or_else(|e| panic!("crash at op {n} ({view}): {e}"));
                        assert_eq!(g.entries, vec![GenEntry { generation: 1, first_seq: 1 }], "op {n} ({view})");
                        assert!(!g.torn_tail, "op {n} ({view})");
                    }
                };
                check(&*sim, "cache");
                check(&*sim.disk_snapshot(), "disk");
                if finished {
                    break;
                }
            }
            assert!(finished, "open never got past the crash points");
        }
    }
}
