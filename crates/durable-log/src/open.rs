//! Open: create a new journal (gate 2); recover an existing one (gate 3).

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::clock::{JournalClock, Kick};
use crate::env::Env;
use crate::error::{Error, FailCause, Result};
use crate::format::frame::{CheckpointState, GenerationStart, MainFrame, Payload, encode_main};
use crate::format::generations::{GenEntry, Generations};
use crate::format::header::{Activation, HEADER_LEN, SegmentHeader, SegmentKind};
use crate::format::names::{GENERATIONS, LOCK, MAIN_DIR, REAP_DIR, segment_name};
use crate::journal::{Inner, Journal};
use crate::options::Options;
use crate::position::Generation;
use crate::preparer::{Preparer, SpareError};
use crate::read::ReadState;
use crate::state::{
    Book, Catalog, Counters, DirtyFile, DurableState, FrameAt, Lifecycle, SegMeta, Shared, SyncOpts, Synced, Visible,
    WriterHandle,
};
use crate::storage::LockGuard;
use crate::sync::run_sync;
use crate::writer::{WriterSetup, run_writer};

/// The `generations` file is written here first, then renamed, so a crash never leaves a short `generations`.
const GENERATIONS_TMP: &str = "generations.tmp";

/// Validates `options`, creates or recovers the journal in `dir`, and starts its threads. Until gate 3, an existing
/// journal returns `UnsupportedFormat`. All I/O errors carry the path.
pub(crate) fn open_journal(dir: &Path, options: Options, env: Env) -> Result<Journal> {
    options.validate()?;
    let storage = &*env.storage;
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
    // Spec 8.1: the lock comes before anything is read or changed inside the directory.
    let lock_path = dir.join(LOCK);
    let lock = match storage.try_lock(&lock_path) {
        Ok(guard) => guard,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Err(Error::Locked),
        Err(e) => return Err(Error::Io { path: lock_path, source: e }),
    };
    let names = storage.list(dir).map_err(io_err(dir))?;
    if names.iter().any(|n| n != LOCK) {
        return Err(Error::UnsupportedFormat {
            path: dir.to_path_buf(),
            detail: "the directory is not empty; opening an existing journal (recovery) arrives in gate 3".into(),
        });
    }
    create_new(dir, options, env, lock)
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

/// Creates the journal in an empty, locked `dir` (spec 5.5, 5.6), then starts generation 1.
fn create_new(dir: &Path, options: Options, env: Env, lock_guard: Box<dyn LockGuard>) -> Result<Journal> {
    let storage = &*env.storage;
    let main_dir = dir.join(MAIN_DIR);
    let reap_dir = dir.join(REAP_DIR);
    storage.create_dir(&main_dir).map_err(io_err(&main_dir))?;
    storage.create_dir(&reap_dir).map_err(io_err(&reap_dir))?;
    let salt = env.salt.unwrap_or_else(|| random_salt(&env));

    // The table under a temporary name, synced, then renamed and the directory synced: a power loss leaves either
    // no `generations` or a complete one.
    let tmp = dir.join(GENERATIONS_TMP);
    let gen_path = dir.join(GENERATIONS);
    let mut generations = Generations::create(storage, &tmp, salt)?;
    generations.append(storage, &tmp, GenEntry { generation: 1, first_seq: 1 })?;
    storage.rename(&tmp, &gen_path).map_err(io_err(&tmp))?;
    storage.sync_dir(dir).map_err(io_err(dir))?;
    let fs_type = storage.fs_type(dir);

    let shared = new_shared();
    let on_failure: Arc<dyn Fn(FailCause) + Send + Sync> = {
        let shared = shared.clone();
        Arc::new(move |cause| shared.fail(cause))
    };
    // On an error from here on, dropping the preparer stops and joins its thread.
    let preparer = Arc::new(Preparer::start(
        &env,
        &main_dir,
        SegmentKind::Main,
        salt,
        1,
        options.segment_size,
        options.spare_segments,
        on_failure,
    ));
    let spare = match preparer.take() {
        Ok(spare) => spare,
        Err(SpareError::DiskFull) => return Err(Error::NoSpace),
        Err(SpareError::Stopped) => return Err(preparer_error(&shared, &main_dir)),
    };

    // Activate segment 1 for generation 1 and write `GenerationStart` (spec 5.5).
    let journal_clock = Arc::new(JournalClock::new(env.clock.clone(), 0));
    let now = journal_clock.now_wall();
    let seg_path = main_dir.join(segment_name(spare.id));
    let header = SegmentHeader {
        kind: SegmentKind::Main,
        id: spare.id,
        salt,
        activation: Some(Activation { generation: 1, first_seq: 1, activated_at: now, expires_at: 0 }),
    };
    spare.file.write_all_at(&header.encode(), 0).map_err(io_err(&seg_path))?;
    // Nothing is certified yet: position (0, 0), ending where segment 1's frames begin.
    let certified = CheckpointState {
        certified_generation: 0,
        certified_seq: 0,
        segment_id: spare.id,
        end_offset: HEADER_LEN,
        reaped_through: 0,
        next_reap_id: 1,
        clock_reading: now,
    };
    let start = GenerationStart { generation: 1, first_seq: 1, prev_generation: 0, prev_last_seq: 0, state: certified };
    let mut buf = Vec::new();
    encode_main(salt, &MainFrame { generation: 1, seq: 0, payload: Payload::GenerationStart(start) }, &mut buf);
    spare.file.write_all_at(&buf, HEADER_LEN).map_err(io_err(&seg_path))?;
    spare.file.sync_data().map_err(io_err(&seg_path))?;
    let end = HEADER_LEN + buf.len() as u64;

    {
        let mut book = lock(&shared.book);
        book.files.push(DirtyFile {
            kind: SegmentKind::Main,
            id: spare.id,
            file: spare.file.clone(),
            written: end,
            synced: end,
            active: true,
        });
        book.visible_at = FrameAt { segment_id: spare.id, end_offset: end };
    }
    *lock(&shared.catalog) =
        Arc::new(Catalog { main: vec![SegMeta { id: spare.id, generation: 1, first_seq: 1, size: spare.size }] });
    shared.visible.send_replace(Visible { last: None, segment_id: spare.id, end_offset: end });

    let admission = Arc::new(tokio::sync::Semaphore::new(options.queue_bytes));
    let (writer, inbox) = WriterHandle::new();
    let lock_holder = Arc::new(Mutex::new(Some(lock_guard)));
    let setup = WriterSetup {
        inbox,
        main_preparer: preparer.clone(),
        admission: admission.clone(),
        journal_clock,
        main_dir: main_dir.clone(),
        salt,
        generation: 1,
        next_seq: 1,
        active: spare,
        end_offset: end,
        certified,
        max_batch_bytes: options.max_batch_bytes,
        sync_trigger_bytes: options.sync_trigger_bytes,
    };
    let writer_exit = {
        let (shared2, env2) = (shared.clone(), env.clone());
        spawn("durable-log-writer", &env, &shared, &lock_holder, None, move || run_writer(shared2, env2, setup))
            .map_err(io_err(dir))?
    };
    let sync_opts = SyncOpts { interval: options.sync_interval, trigger_bytes: options.sync_trigger_bytes };
    let sync_exit = {
        let (shared2, env2, writer2) = (shared.clone(), env.clone(), writer.clone());
        let spawned = spawn("durable-log-sync", &env, &shared, &lock_holder, Some(writer.clone()), move || {
            run_sync(shared2, env2, sync_opts, writer2)
        });
        match spawned {
            Ok(exit) => exit,
            Err(e) => {
                // The writer is running: fail the journal so it exits.
                shared.fail(FailCause { what: "spawn the sync thread".into(), path: None, source: None });
                writer.wake();
                return Err(Error::Io { path: dir.to_path_buf(), source: e });
            }
        }
    };

    let read = ReadState::new(&options);
    Ok(Journal {
        inner: Arc::new(Inner {
            shared,
            writer,
            main_preparer: preparer,
            generations,
            generation: Generation::new(1),
            admission,
            options,
            env,
            dir: dir.to_path_buf(),
            fs_type,
            exits: Mutex::new(vec![writer_exit, sync_exit]),
            lock: lock_holder,
            read,
        }),
    })
}

/// Shared state for a journal about to start; the caller fills the book, catalog and visible state.
fn new_shared() -> Arc<Shared> {
    Arc::new(Shared {
        lifecycle: Mutex::new(Lifecycle::Open),
        durable: tokio::sync::watch::channel(DurableState::default()).0,
        visible: tokio::sync::watch::channel(Visible { last: None, segment_id: 0, end_offset: 0 }).0,
        catalog: Mutex::new(Arc::new(Catalog::default())),
        book: Mutex::new(Book {
            files: Vec::new(),
            visible_pos: None,
            visible_at: FrameAt::default(),
            unsynced_bytes: 0,
        }),
        sync_kick: Kick::new(),
        synced: Synced::default(),
        checkpoint_wanted: AtomicBool::new(false),
        certify_wanted: AtomicBool::new(false),
        main_full: AtomicBool::new(false),
        drained: AtomicBool::new(false),
        sync_done: AtomicBool::new(false),
        counters: Counters::default(),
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

/// Starts a journal thread. The wrapper owns the `ThreadGuard` (its drop calls `thread_done`), runs `body` under
/// `catch_unwind`, fails the journal on a panic or on a return while the journal is still open, wakes the writer
/// (when given) so it sees that, sends the thread's outcome on the returned channel, and holds a clone of the lock
/// holder until then.
fn spawn(
    name: &str,
    env: &Env,
    shared: &Arc<Shared>,
    lock_holder: &Arc<Mutex<Option<Box<dyn LockGuard>>>>,
    writer: Option<WriterHandle>,
    body: impl FnOnce() + Send + 'static,
) -> io::Result<tokio::sync::oneshot::Receiver<Result<()>>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (threads, clock) = (env.threads.clone(), env.clock.clone());
    let (shared, lock_holder) = (shared.clone(), lock_holder.clone());
    let label = name.to_string();
    std::thread::Builder::new().name(label.clone()).spawn(move || {
        let guard = threads.enter(clock);
        if catch_unwind(AssertUnwindSafe(body)).is_err() {
            shared.fail(FailCause { what: format!("{label} thread panicked"), path: None, source: None });
        } else if matches!(*lock(&shared.lifecycle), Lifecycle::Open) {
            shared.fail(FailCause { what: format!("{label} thread exited unexpectedly"), path: None, source: None });
        }
        if let Some(writer) = writer {
            writer.wake();
        }
        let outcome = match shared.failed() {
            Some(cause) => Err(Error::Failed(cause)),
            None => Ok(()),
        };
        let _ = tx.send(outcome);
        drop(lock_holder);
        drop(guard);
    })?;
    Ok(rx)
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
