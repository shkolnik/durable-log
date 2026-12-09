//! Open: create a new journal (gate 2); recover an existing one (gate 3, spec 8).

use std::collections::BTreeMap;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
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
use crate::open_clean::clean_open;
use crate::options::{Options, Prefill};
use crate::position::{Generation, Position};
use crate::preparer::{Ids, Preparer, Spare, SpareError, make_short};
use crate::read::ReadState;
use crate::reap::{ReaperOpts, run_reaper};
use crate::recovery::{Mode, Recovered, TailState, recover, unlink_trim_leftovers};
use crate::state::{
    Catalog, DirtyFile, FrameAt, Lifecycle, ReapBook, SegMeta, Shared, SyncOpts, Visible, WriterHandle,
};
use crate::storage::{LockGuard, OpenMode, Storage};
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
        // The parent must exist. `create_new` syncs it.
        storage.create_dir(dir).map_err(io_err(dir))?;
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
    let prefill = options.prefill;
    let journal = if names.iter().any(|n| n == GENERATIONS) {
        open_existing(dir, options, env, lock, fs)?
    } else {
        clear_unfinished_create(&env, dir, &names)?;
        create_new(dir, options, env, lock, fs)?
    };
    if prefill == Prefill::OnOpen {
        // R8: `open` returns only once the spares are ready, whichever way it opened. On an error (`NoSpace` when
        // the disk is full) the journal is closed again, its threads gone and its lock released, and the error is
        // returned.
        if let Err(e) = journal.prepare() {
            let _ = block_on(journal.close());
            return Err(e);
        }
    }
    Ok(journal)
}

/// Runs `fut` to completion on this thread. `Journal::close` only waits on a `tokio::sync::watch`, which needs no
/// runtime, so `open` (a blocking call) can close a journal it opened without one.
fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = std::task::Context::from_waker(&waker);
    let mut fut = std::pin::pin!(fut);
    loop {
        if let std::task::Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return out;
        }
        std::thread::park();
    }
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

/// Fsyncs the parent of `dir`, which holds the journal directory's entry, then `dir`, which holds the entries of
/// `generations`, `main/` and `reap/`. A create does this; so does every crash open, before it certifies anything:
/// a create cut by a kill or a failed sync may have left these entries in the page cache only.
///
/// The parent's sync is best effort in one case (gate 2 decision, spec 5.6): if the parent cannot be opened for it
/// with `PermissionDenied` (a parent with write and search but no read permission), it is skipped. The caller owns
/// the parent's entry, as with any directory it made. Any other error, and any error from the sync itself, fails.
fn sync_journal_dirs(storage: &dyn Storage, dir: &Path) -> Result<()> {
    let parent = match dir.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    match storage.open_and_sync_dir(parent) {
        Ok(synced) => synced.map_err(io_err(parent))?,
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
        Err(e) => return Err(io_err(parent)(e)),
    }
    storage.sync_dir(dir).map_err(io_err(dir))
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

/// The filesystem type and class `open_journal` read in step 1, carried into `Info`.
pub(crate) type FsInfo = (Option<String>, FsClass);

/// Creates the journal in a locked `dir` holding nothing else (spec 5.5, 5.6), then starts generation 1.
fn create_new(dir: &Path, options: Options, env: Env, lock_guard: Box<dyn LockGuard>, fs: FsInfo) -> Result<Journal> {
    let storage = &*env.storage;
    for sub in [MAIN_DIR, REAP_DIR] {
        let d = dir.join(sub);
        if !storage.exists(&d).map_err(io_err(&d))? {
            storage.create_dir(&d).map_err(io_err(&d))?;
        }
    }
    // Gate 4 fix: `main/` and `reap/` are made durable before the rename that commits `generations`. POSIX gives no
    // order between unsynced namespace operations, even in one directory: btrfs kept the rename without the mkdirs,
    // and every later open failed. This sync runs even when the mkdirs were skipped: an earlier create, cut by a
    // kill, may have made them without a sync. The parent needs no sync here: if the journal directory's entry is
    // lost, everything in it is lost too, which is a power loss before the create.
    storage.sync_dir(dir).map_err(io_err(dir))?;
    let salt = env.salt.unwrap_or_else(|| random_salt(&env));

    // The table under a temporary name, synced, then renamed and the directory synced: a power loss leaves either
    // no `generations` or a complete one. The parent is synced too, whether or not this open made the directory:
    // an earlier create may have made it and been cut before its sync.
    let tmp = dir.join(GENERATIONS_TMP);
    let gen_path = dir.join(GENERATIONS);
    let mut generations = Generations::create(storage, &tmp, salt)?;
    generations.append(storage, &tmp, GenEntry { generation: 1, first_seq: 1 })?;
    storage.rename(&tmp, &gen_path).map_err(io_err(&tmp))?;
    sync_journal_dirs(storage, dir)?;
    let journal_clock = Arc::new(JournalClock::new(env.clock.clone(), 0));
    let next = NextGeneration {
        generations,
        append_entry: false,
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
    let boot = begin_generation(dir, &options, &env, next)?;
    start_threads(dir, options, env, lock_guard, fs, boot)
}

/// Recovers the journal in a locked `dir` (spec 8, steps 2 to 5, and in v1 also steps 6 and 7), then dispatches on
/// how the last run stopped: a clean state goes to the clean open (C6 to C9), anything else to the crash open.
fn open_existing(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    fs: FsInfo,
) -> Result<Journal> {
    let rec = recover(&env, dir, Mode::Repair)?;
    match rec.tail {
        TailState::Clean => clean_open(dir, options, env, lock_guard, fs, rec),
        TailState::Crash(_) => crash_open(dir, options, env, lock_guard, fs, rec),
    }
}

/// The crash open after recovery: step 8's leftovers, then a new generation (step 9).
fn crash_open(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    fs: FsInfo,
    rec: Recovered,
) -> Result<Journal> {
    // Step 8, after recovery's step 7 sync and never before it: that sync is what makes durable a `Trimmed` frame
    // the walk accepted from the page cache alone (review round 1, B1). Trim leftovers first, then the reap side.
    unlink_trim_leftovers(&env, &dir.join(MAIN_DIR), &rec.trim_leftovers)?;
    reap_leftovers(&env, dir, &rec, None)?;
    // Step 9 begins here, before anything is certified: the create of this journal may have been cut by a kill or a
    // failed directory sync, so the entries of the journal directory, `generations`, `main/` and `reap/` may not be
    // on disk. Steps 6 and 7 synced `main/` and `reap/` themselves.
    sync_journal_dirs(&*env.storage, dir)?;
    let clock_start = start_reading(&env, &options, &rec);
    // Spec 5.5: higher than any generation in the table or on disk; the table entry is synced first.
    let generation = rec.generations.entries.last().map_or(0, |e| e.generation).max(rec.max_generation) + 1;
    let resume = rec.catalog.main.iter().find(|m| m.id == rec.end.segment_id).map(|m| (m.id, m.size, rec.end));
    let next = NextGeneration {
        generations: rec.generations,
        append_entry: true,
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
    let boot = begin_generation(dir, &options, &env, next)?;
    start_threads(dir, options, env, lock_guard, fs, boot)
}

/// Step 8 (spec 8), the reap half: unlink the reap segments recovery planned to delete, except `keep_spare` (the
/// reap spare a clean open keeps, C8), then fsync `reap/` if anything was removed. Runs after the recovery sync
/// (or C7's sync) and never before it. The crash open passes `None`.
pub(crate) fn reap_leftovers(env: &Env, dir: &Path, rec: &Recovered, keep_spare: Option<u64>) -> Result<()> {
    let storage = &*env.storage;
    let mut removed = false;
    for (id, path) in &rec.reap_delete {
        if keep_spare == Some(*id) {
            continue;
        }
        storage.remove_file(path).map_err(io_err(path))?;
        removed = true;
    }
    if removed {
        let reap_dir = dir.join(REAP_DIR);
        storage.sync_dir(&reap_dir).map_err(io_err(&reap_dir))?;
    }
    Ok(())
}

/// Where journal time restarts (spec 9). `R` is the newest clock reading recovery found: in the valid prefix's
/// `Checkpoint`, `GenerationStart` and `Reaped` frames, or as the activation time of a reap segment it kept. While
/// a reap segment is unreaped, the reaper keeps a reading at most `C` old on disk (`clock_checkpoint_interval`, R13),
/// so the crash came at most about `C` after `R`. If the system clock is below `R` and a kept reap segment may hold
/// an unexpired body, journal time starts at `R + C` (this open's `C`): a record that expired before the crash then
/// stays expired, and records may expire up to `C` early instead. Otherwise it starts at `max(system clock, R)`.
/// After a clean close the valid prefix ends with the close-marked `Checkpoint`, whose reading is the time of the
/// stop, so there is no bump: repeated clean restarts never move journal time ahead.
pub(crate) fn start_reading(env: &Env, options: &Options, rec: &Recovered) -> i64 {
    let reading = rec.certified.clock_reading.max(rec.reap_clock);
    if rec.was_clean() || rec.reap_activated.is_empty() || env.clock.wall_nanos() >= reading {
        return reading;
    }
    let interval = options.effective_clock_checkpoint_interval();
    reading.saturating_add(i64::try_from(interval.as_nanos()).unwrap_or(i64::MAX))
}

/// What a new generation starts from: the input of `begin_generation`.
struct NextGeneration {
    generations: Generations,
    /// Append the table entry `(generation, next_seq)` and sync it before anything else. A new journal's table
    /// already holds it.
    append_entry: bool,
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

/// What `start_threads` starts from: the run's state with its opening frame written and synced. The crash open and
/// a new journal get it from `begin_generation`; the clean open builds it itself (C9).
pub(crate) struct Boot {
    /// Holds the journal clock and the reap book (`reap_book`). The main preparer, if started, reports to it.
    pub shared: Arc<Shared>,
    pub generations: Generations,
    pub generation: u64,
    pub next_seq: u64,
    /// The last record; also what is published as durable (the opening frame's sync certified it).
    pub last: Option<Position>,
    /// The main segments readers see, the active one included.
    pub catalog: Vec<SegMeta>,
    /// The active main segment, open for writing.
    pub active: Spare,
    /// The writer's frontier in `active`: the end of the last frame the open wrote, synced.
    pub end_offset: u64,
    /// The writer's certified state. Its `trimmed_through` is the trim floor readers start from.
    pub certified: CheckpointState,
    /// A main preparer the open already started (it took a spare from it), or `None`: `start_threads` then starts
    /// one with `kept_spares` as ready, at the id after `active` and the kept spares.
    pub main_preparer: Option<Arc<Preparer>>,
    /// `Info::opened_clean`.
    pub opened_clean: bool,
    /// Spares a clean open kept (C6), with consecutive ids after `active`. Empty when `main_preparer` is `Some`.
    pub kept_spares: Vec<Spare>,
    /// The reap spare a clean open kept (C6, with a TTL): the reap preparer starts with it ready.
    pub kept_reap_spare: Option<Spare>,
}

/// The reap book at open (spec 8.8): `next_id` above every reap id the journal could have used, `max(next_reap_id,
/// highest id on disk + 1, reaped_through + 1, highest id named by a walked ReapRef + 1)`, and the activated
/// segments recovery kept. No reap segment is resumed: the writer activates a new one for the next reapable append.
pub(crate) fn reap_book(base: &CheckpointState, reap_next_id: u64, reap_activated: &BTreeMap<u64, i64>) -> ReapBook {
    let reaped_through = base.reaped_through;
    ReapBook {
        next_id: base.next_reap_id.max(reaped_through + 1).max(reap_next_id).max(1),
        reaped_through,
        activated: reap_activated.clone(),
        ..ReapBook::default()
    }
}

/// Fails the journal: what the preparers call on an error they cannot handle. After the writer committed to the
/// close mark it does not (spec 12).
fn fail_journal(shared: &Arc<Shared>) -> Arc<dyn Fn(FailCause) + Send + Sync> {
    let shared = shared.clone();
    Arc::new(move |cause| shared.fail_helper(cause))
}

/// Starts the main preparer at `next_id`, with `ready` served first. On an error from here on, dropping the
/// preparer stops and joins its thread.
fn start_main_preparer(
    env: &Env,
    main_dir: &Path,
    options: &Options,
    shared: &Arc<Shared>,
    salt: u64,
    next_id: u64,
    ready: Vec<Spare>,
) -> Arc<Preparer> {
    Arc::new(Preparer::start(
        env,
        main_dir,
        SegmentKind::Main,
        salt,
        Ids::Local(next_id),
        options.segment_size,
        options.spare_segments,
        fail_journal(shared),
        options.prefill,
        ready,
    ))
}

/// Starts a new generation (spec 5.5, 8.9): appends its table entry and syncs it (unless the table already holds
/// it), then writes the `GenerationStart` with flags 0 and syncs it: at E when it fits the data area (case a), else
/// as the first frame of a new short segment (case b; `NoSpace` without room for it, case c). A new journal has no
/// E and always takes a short segment.
fn begin_generation(dir: &Path, options: &Options, env: &Env, st: NextGeneration) -> Result<Boot> {
    let storage = &*env.storage;
    let mut generations = st.generations;
    if st.append_entry {
        let entry = GenEntry { generation: st.generation, first_seq: st.next_seq };
        generations.append(storage, &dir.join(GENERATIONS), entry)?;
    }
    let main_dir = dir.join(MAIN_DIR);
    let salt = generations.salt;
    let reap_book = reap_book(&st.base, st.reap_next_id, &st.reap_activated);
    let next_reap_id = reap_book.next_id;
    let shared = Shared::new(st.journal_clock.clone(), reap_book);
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
    let mut catalog = st.catalog;
    // Case a: the frame fits the data area of E's segment (the reserve does not count).
    let fits = st.resume.filter(|&(_, size, end)| end + gs_len <= size.saturating_sub(RESERVED_TAIL));
    let (short, active, gs_at) = match fits {
        Some((id, size, end)) => {
            let path = main_dir.join(segment_name(id));
            let file = storage.open(&path, OpenMode::ReadWrite).map_err(io_err(&path))?;
            (false, Spare { id, file, size }, end)
        }
        // Case b, and a new journal: a short segment with the next id, made on this thread. Always a new file:
        // step 6 removed every later segment, spares included, so no old spare can be reused. Case c: no room for
        // it is `NoSpace`.
        None => {
            let id = st.next_main_id.max(1);
            let short_env = Env { short_segment: env.short_segment.min(options.segment_size), ..env.clone() };
            let spare = match make_short(&short_env, &main_dir, salt, id) {
                Ok(spare) => spare,
                Err(SpareError::DiskFull) => return Err(Error::NoSpace),
                Err(SpareError::Io(path, source)) => return Err(Error::Io { path, source }),
                Err(SpareError::Stopped) => {
                    let source = io::Error::other("making a short segment failed");
                    return Err(Error::Io { path: main_dir.join(segment_name(id)), source });
                }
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
            catalog.push(SegMeta {
                id: spare.id,
                generation: st.generation,
                first_seq: st.next_seq,
                size: spare.size,
                activated_at: now,
            });
            (true, spare, HEADER_LEN)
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
    if short {
        // The activation and the first frame are written, not synced. A crash here leaves a segment of a higher
        // generation that the next walk enters only if its `GenerationStart` reached the disk whole (spec 8.4).
        crate::failpoint::hit(&env.failpoints, "open.short.after_activate").map_err(io_err(&seg_path))?;
    }
    active.file.sync_data().map_err(io_err(&seg_path))?;
    Ok(Boot {
        shared,
        generations,
        generation: st.generation,
        next_seq: st.next_seq,
        last: st.last,
        catalog,
        end_offset: gs_at + buf.len() as u64,
        active,
        certified,
        main_preparer: None,
        opened_clean: false,
        kept_spares: Vec::new(),
        kept_reap_spare: None,
    })
}

/// Starts a run from `boot`: the main preparer (unless the open started it), the published state, the reap
/// preparer, and the writer, sync and reaper threads.
pub(crate) fn start_threads(
    dir: &Path,
    options: Options,
    env: Env,
    lock_guard: Box<dyn LockGuard>,
    (fs_type, fs_class): FsInfo,
    boot: Boot,
) -> Result<Journal> {
    let Boot {
        shared,
        generations,
        generation,
        next_seq,
        last,
        catalog,
        active,
        end_offset: end,
        certified,
        main_preparer,
        opened_clean,
        kept_spares,
        kept_reap_spare,
    } = boot;
    let main_dir = dir.join(MAIN_DIR);
    let reap_dir = dir.join(REAP_DIR);
    let salt = generations.salt;
    let preparer = match main_preparer {
        Some(p) => {
            debug_assert!(kept_spares.is_empty(), "kept spares go to a preparer start_threads starts");
            p
        }
        None => {
            let next_id = kept_spares.last().map_or(active.id, |s| s.id) + 1;
            start_main_preparer(&env, &main_dir, &options, &shared, salt, next_id, kept_spares)
        }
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
        book.visible_pos = last;
        book.visible_at = FrameAt { segment_id: active.id, end_offset: end };
    }
    *lock(&shared.catalog) = Arc::new(Catalog { main: catalog, trimmed_through: certified.trimmed_through });
    shared.visible.send_replace(Visible { last, segment_id: active.id, end_offset: end });
    // Everything up to E was synced by recovery (or by the clean open), and the opening frame certifies it.
    shared.durable.send_modify(|d| d.durable = last);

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
            fail_journal(&shared),
            options.prefill,
            kept_reap_spare.into_iter().collect(),
        ))
    });

    let admission = Arc::new(tokio::sync::Semaphore::new(options.queue_bytes));
    let (writer, inbox) = WriterHandle::new();
    // Three threads: the writer (which joins the preparers as it exits), the sync thread and the reaper.
    let exits = ThreadExits::new(3, shared.clone(), lock_guard, env.failpoints.clone());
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
        generation,
        next_seq,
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
        let spawned = spawn(REAPER_THREAD, &env, &shared, &exits, Some(writer.clone()), move || {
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
            generations,
            generation: Generation::new(generation),
            admission,
            options,
            env,
            dir: dir.to_path_buf(),
            fs_type,
            fs_class,
            opened_clean,
            exits,
            read,
        }),
    })
}

const REAPER_THREAD: &str = "durable-log-reaper";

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
    // The reaper writes no main segment: after the writer committed to the close mark, its panic does not fail the
    // journal either (spec 12).
    let helper = name == REAPER_THREAD;
    env.spawn(name, move || {
        if catch_unwind(AssertUnwindSafe(body)).is_err() {
            let cause = FailCause { what: format!("{label} thread panicked"), path: None, source: None };
            if helper { shared.fail_helper(cause) } else { shared.fail(cause) }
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
