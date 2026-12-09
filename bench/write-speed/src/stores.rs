//! The stores under test. Each store runs its writes on dedicated OS threads; tokio callers only send a request
//! over a channel and await a reply, so no fsync ever runs on a tokio worker.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, watch};

use crate::clock::now_ns;

/// Durable-position value that marks a failed store.
const FAILED: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// redb, one write transaction per append, `Durability::Immediate`.
    RedbImmediate,
    /// redb, `Durability::None` per append plus an empty `Immediate` commit every interval when dirty.
    RedbNonePeriodic,
    /// fjall, default buffered inserts plus `persist(SyncData)` every interval when dirty.
    Fjall,
    /// One writer thread with an `O_APPEND` file, a sync thread that `fdatasync`s a cloned fd.
    LogBare,
    /// As `LogBare`; some appends wait for their durable position (the caller decides which).
    LogBarrier,
    /// Control: as `LogBare` with no sync thread at all (measures the cost of `write()` alone).
    LogNoSync,
    /// As `LogBare`, writing into a file whose blocks were written with zeros and synced before the run, so an
    /// append changes no file size or extent (bursty mode only; the file holds `PREALLOC_BYTES`).
    LogPrewritten,
    /// As `LogBare`, writing into a file reserved with `fallocate` (unwritten extents) before the run.
    LogFallocate,
    /// The durable-log crate itself, with `Options::default()` (32 MiB segments, 100 ms sync interval) unless the
    /// `CrateConfig` changes them. Some appends use its durable barrier (the caller decides which). The bench does not
    /// time its syncs; `Journal::info()` gives the crate's own timing.
    Crate,
}

impl Kind {
    pub fn parse(s: &str) -> Option<Kind> {
        Some(match s {
            "redb-immediate" => Kind::RedbImmediate,
            "redb-none-periodic" => Kind::RedbNonePeriodic,
            "fjall" => Kind::Fjall,
            "durable-log-bare" => Kind::LogBare,
            "durable-log-barrier" => Kind::LogBarrier,
            "durable-log-nosync" => Kind::LogNoSync,
            "durable-log-prewritten" => Kind::LogPrewritten,
            "durable-log-fallocate" => Kind::LogFallocate,
            "durable-log-crate" => Kind::Crate,
            _ => return None,
        })
    }
    pub fn name(self) -> &'static str {
        match self {
            Kind::RedbImmediate => "redb-immediate",
            Kind::RedbNonePeriodic => "redb-none-periodic",
            Kind::Fjall => "fjall",
            Kind::LogBare => "durable-log-bare",
            Kind::LogBarrier => "durable-log-barrier",
            Kind::LogNoSync => "durable-log-nosync",
            Kind::LogPrewritten => "durable-log-prewritten",
            Kind::LogFallocate => "durable-log-fallocate",
            Kind::Crate => "durable-log-crate",
        }
    }
    /// Stores whose caller marks 1 append in 50 as a barrier.
    pub fn has_barrier(self) -> bool {
        matches!(self, Kind::LogBarrier | Kind::Crate)
    }
}

/// One sync (fsync-like call made by a sync or flush thread): when it ran, and how long the oldest record it
/// covered had been visible but not durable when it finished (the power-loss exposure of that record).
#[derive(Clone, Copy, Debug)]
pub struct SyncEvent {
    pub start_ns: u64,
    pub end_ns: u64,
    pub exposure_ns: u64,
}

struct Req {
    data: &'static [u8],
    reply: oneshot::Sender<Result<u64, String>>,
}

/// Visible-but-not-durable bookkeeping shared by a writer and its sync thread.
#[derive(Default)]
struct Dirty {
    written: u64,
    /// Time the oldest not-yet-synced record became visible; 0 when clean.
    first_unsynced_ns: u64,
}

struct Shared {
    dirty: Mutex<Dirty>,
    kick: Condvar,
    kicked: Mutex<bool>,
    stop: AtomicBool,
    syncs: Mutex<Vec<SyncEvent>>,
    durable: watch::Sender<u64>,
}

impl Shared {
    fn new() -> Arc<Shared> {
        Arc::new(Shared {
            dirty: Mutex::new(Dirty::default()),
            kick: Condvar::new(),
            kicked: Mutex::new(false),
            stop: AtomicBool::new(false),
            syncs: Mutex::new(Vec::new()),
            durable: watch::channel(0).0,
        })
    }
    /// Called by a writer after a record is visible. `seq` is 1-based.
    fn mark_written(&self, seq: u64) {
        let mut d = self.dirty.lock().unwrap();
        d.written = seq;
        if d.first_unsynced_ns == 0 {
            d.first_unsynced_ns = now_ns().max(1);
        }
    }
    /// Take the completed prefix to be covered by the next sync. None when clean.
    fn capture(&self) -> Option<(u64, u64)> {
        let mut d = self.dirty.lock().unwrap();
        if d.first_unsynced_ns == 0 {
            return None;
        }
        let t0 = d.first_unsynced_ns;
        d.first_unsynced_ns = 0;
        Some((d.written, t0))
    }
    /// Sleep until the next tick of a fixed-rate schedule (`next`, advanced by `interval`), a barrier kick, or stop.
    /// Fixed rate: a slow sync does not push later ticks back; ticks missed during a long sync are skipped. A kick
    /// does not move the schedule.
    fn wait_tick(&self, next: &mut Instant, interval: Duration) {
        let g = self.kicked.lock().unwrap();
        let timeout = next.saturating_duration_since(Instant::now());
        let (mut g, _) = self.kick.wait_timeout_while(g, timeout, |k| !*k).unwrap();
        *g = false;
        let now = Instant::now();
        while *next <= now {
            *next += interval;
        }
    }
    /// Mark the store failed: every current and future barrier waiter sees `FAILED` and returns an error.
    fn fail(&self) {
        self.durable.send_replace(FAILED);
    }
    fn kick(&self) {
        *self.kicked.lock().unwrap() = true;
        self.kick.notify_one();
    }
}

/// When the crate store pays for its spare fills (`Options::prefill`). `ExplicitPrepared` is `Prefill::Explicit`
/// plus a caller of its own that runs `Journal::prepare()` once after open and again whenever no main spare is ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrefillMode {
    Background,
    OnOpen,
    Explicit,
    ExplicitPrepared,
}

impl PrefillMode {
    pub fn parse(s: &str) -> Option<PrefillMode> {
        Some(match s {
            "background" => PrefillMode::Background,
            "on-open" => PrefillMode::OnOpen,
            "explicit" => PrefillMode::Explicit,
            "explicit-prepared" => PrefillMode::ExplicitPrepared,
            _ => return None,
        })
    }
    pub fn name(self) -> &'static str {
        match self {
            PrefillMode::Background => "background",
            PrefillMode::OnOpen => "on-open",
            PrefillMode::Explicit => "explicit",
            PrefillMode::ExplicitPrepared => "explicit-prepared",
        }
    }
    fn prefill(self) -> durable_log::Prefill {
        match self {
            PrefillMode::Background => durable_log::Prefill::Background,
            PrefillMode::OnOpen => durable_log::Prefill::OnOpen,
            PrefillMode::Explicit | PrefillMode::ExplicitPrepared => durable_log::Prefill::Explicit,
        }
    }
}

/// Settings of the `durable-log-crate` store. Other stores ignore them.
#[derive(Clone, Copy, Debug)]
pub struct CrateConfig {
    pub segment_mib: u64,
    pub prefill: PrefillMode,
    /// Set for the idle mode, which appends reapable records.
    pub reap_ttl: Option<Duration>,
    pub clock_checkpoint: Option<Duration>,
}

impl Default for CrateConfig {
    fn default() -> Self {
        CrateConfig { segment_mib: 32, prefill: PrefillMode::Background, reap_ttl: None, clock_checkpoint: None }
    }
}

/// `Options::default()` with the benchmark's sync interval and `cfg` applied. `max_record` is lowered to half a
/// segment when the segment is smaller than 32 MiB, as `Options::validate` requires.
pub fn crate_options(interval: Duration, cfg: &CrateConfig) -> durable_log::Options {
    let mut options = durable_log::Options::default();
    options.sync_interval = interval;
    options.segment_size = cfg.segment_mib << 20;
    options.max_record = options.max_record.min((options.segment_size / 2) as usize);
    options.prefill = cfg.prefill.prefill();
    options.reap_ttl = cfg.reap_ttl;
    options.clock_checkpoint_interval = cfg.clock_checkpoint;
    options
}

/// The caller of `prepare()` for `PrefillMode::ExplicitPrepared`: a thread that checks every 10 ms and prepares
/// when no main spare is ready, as a consumer would at a quiet moment.
struct PrepareCaller {
    stop: Arc<AtomicBool>,
    thread: JoinHandle<Result<(), String>>,
}

impl PrepareCaller {
    fn start(journal: durable_log::Journal) -> PrepareCaller {
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        let thread = spawn("prepare-caller", move || {
            while !s.load(Ordering::SeqCst) {
                if journal.info().main_spares_ready == 0 {
                    journal.prepare().map_err(|e| format!("prepare: {e}"))?;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        });
        PrepareCaller { stop, thread }
    }
    fn stop(self) -> Result<(), String> {
        self.stop.store(true, Ordering::SeqCst);
        self.thread.join().map_err(|_| "prepare caller panicked".to_string())?
    }
}

pub struct Store {
    pub kind: Kind,
    tx: Option<mpsc::Sender<Req>>,
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<Result<(), String>>>,
    /// Set for `Kind::Crate` only; the crate runs its own threads.
    journal: Option<durable_log::Journal>,
    prepare_caller: Option<PrepareCaller>,
}

impl Store {
    pub fn open(kind: Kind, dir: &Path, interval: Duration, cfg: &CrateConfig) -> Result<Store, String> {
        std::fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
        let (tx, rx) = mpsc::channel::<Req>();
        let shared = Shared::new();
        let mut threads = Vec::new();
        let mut journal = None;
        let mut prepare_caller = None;
        match kind {
            Kind::Crate => {
                // Defaults unless set: 32 MiB segments, so rollovers and the preparer run during a run; a 10 MiB sync
                // trigger; background prefill.
                let options = crate_options(interval, cfg);
                // Blocking open; this runs before the tokio runtime starts.
                let j = durable_log::Journal::open(dir.join("journal"), options)
                    .map_err(|e| format!("journal open: {e}"))?;
                if cfg.prefill == PrefillMode::ExplicitPrepared {
                    j.prepare().map_err(|e| format!("prepare: {e}"))?;
                    prepare_caller = Some(PrepareCaller::start(j.clone()));
                }
                journal = Some(j);
            }
            Kind::RedbImmediate | Kind::RedbNonePeriodic => {
                let db =
                    Arc::new(redb::Database::create(dir.join("db.redb")).map_err(|e| format!("redb create: {e}"))?);
                let none = kind == Kind::RedbNonePeriodic;
                let (d, s) = (db.clone(), shared.clone());
                threads.push(spawn("redb-writer", move || redb_writer(d, s, rx, none)));
                if none {
                    let s = shared.clone();
                    threads.push(spawn("redb-flusher", move || redb_flusher(db, s, interval)));
                }
            }
            Kind::Fjall => {
                let db = fjall::Database::builder(dir.join("fjall")).open().map_err(|e| format!("fjall open: {e}"))?;
                let ks = db
                    .keyspace("records", fjall::KeyspaceCreateOptions::default)
                    .map_err(|e| format!("fjall keyspace: {e}"))?;
                let s = shared.clone();
                threads.push(spawn("fjall-writer", move || fjall_writer(ks, s, rx)));
                let s = shared.clone();
                threads.push(spawn("fjall-persist", move || fjall_persister(db, s, interval)));
            }
            Kind::LogBare | Kind::LogBarrier | Kind::LogNoSync => {
                let file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir.join("journal.log"))
                    .map_err(|e| format!("open log: {e}"))?;
                if kind != Kind::LogNoSync {
                    let clone = file.try_clone().map_err(|e| format!("clone fd: {e}"))?;
                    let s = shared.clone();
                    threads.push(spawn("log-sync", move || log_syncer(clone, s, interval)));
                }
                let s = shared.clone();
                threads.push(spawn("log-writer", move || log_writer(file, s, rx)));
            }
            Kind::LogPrewritten | Kind::LogFallocate => {
                let file = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .read(true)
                    .write(true)
                    .open(dir.join("journal.log"))
                    .map_err(|e| format!("open log: {e}"))?;
                if kind == Kind::LogPrewritten {
                    let zeros = vec![0u8; 1 << 20];
                    let mut w = &file;
                    for _ in 0..(PREALLOC_BYTES >> 20) {
                        w.write_all(&zeros).map_err(|e| format!("prewrite: {e}"))?;
                    }
                } else {
                    use std::os::fd::AsRawFd;
                    #[allow(unsafe_code)] // std has no fallocate; this control store measures it.
                    // SAFETY: plain syscall on a file descriptor we own.
                    let r = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, PREALLOC_BYTES as libc::off_t) };
                    if r != 0 {
                        return Err(format!("fallocate: {}", std::io::Error::last_os_error()));
                    }
                }
                file.sync_all().map_err(|e| format!("prealloc sync: {e}"))?;
                let clone = file.try_clone().map_err(|e| format!("clone fd: {e}"))?;
                let s = shared.clone();
                threads.push(spawn("log-sync", move || log_syncer(clone, s, interval)));
                let s = shared.clone();
                threads.push(spawn("log-writer", move || log_writer_at(file, s, rx)));
            }
        }
        Ok(Store { kind, tx: Some(tx), shared, threads, journal, prepare_caller })
    }

    /// Append one record; returns once it is visible (and, with `barrier`, durable).
    pub async fn append(&self, data: &'static [u8], barrier: bool) -> Result<(), String> {
        if let Some(j) = &self.journal {
            // The crate's async API, called on the tokio worker: it queues the record for the crate's writer thread
            // and awaits the reply; a barrier awaits the published durable position. No fsync runs here.
            let r = if barrier {
                j.append_durable(data.to_vec(), durable_log::Class::Durable).await
            } else {
                j.append(data.to_vec(), durable_log::Class::Durable).await
            };
            return r.map(|_| ()).map_err(|e| format!("journal append: {e}"));
        }
        let (reply, rx) = oneshot::channel();
        self.tx.as_ref().unwrap().send(Req { data, reply }).map_err(|_| "writer gone".to_string())?;
        let pos = rx.await.map_err(|_| "writer dropped reply".to_string())??;
        if barrier {
            debug_assert!(self.kind.has_barrier());
            let mut w = self.shared.durable.subscribe();
            if *w.borrow() < pos {
                self.shared.kick();
                let d = *w.wait_for(|d| *d >= pos).await.map_err(|_| "sync thread gone".to_string())?;
                if d == FAILED {
                    return Err("store failed: sync error".into());
                }
            }
        }
        Ok(())
    }

    /// The crate's `Journal::info()`: its sync-pass count and timing, exposure and spare waits. `None` for other
    /// stores, which record each sync with its timing instead.
    pub fn info(&self) -> Option<durable_log::Info> {
        self.journal.as_ref().map(|j| j.info())
    }

    /// The crate store's journal, for modes that call it directly (idle).
    pub fn journal(&self) -> Option<&durable_log::Journal> {
        self.journal.as_ref()
    }

    /// Stop all threads (no final sync is measured) and return the recorded syncs. The crate store closes its journal
    /// cleanly (drain, final sync, lock released) and returns no sync events: the crate times its syncs itself.
    pub fn close(mut self) -> Result<Vec<SyncEvent>, String> {
        if let Some(p) = self.prepare_caller.take() {
            p.stop()?;
        }
        if let Some(j) = self.journal.take() {
            let rt = tokio::runtime::Builder::new_current_thread().build().map_err(|e| e.to_string())?;
            rt.block_on(j.close()).map_err(|e| format!("journal close: {e}"))?;
            return Ok(Vec::new());
        }
        self.tx.take();
        self.shared.stop.store(true, Ordering::SeqCst);
        self.shared.kick();
        for t in self.threads.drain(..) {
            t.join().map_err(|_| "store thread panicked".to_string())??;
        }
        Ok(std::mem::take(&mut *self.shared.syncs.lock().unwrap()))
    }
}

fn spawn(name: &str, f: impl FnOnce() -> Result<(), String> + Send + 'static) -> JoinHandle<Result<(), String>> {
    std::thread::Builder::new().name(name.into()).spawn(f).expect("spawn thread")
}

/// Shared sync loop: every `interval` (or at once on a barrier kick), if anything is dirty, capture the completed
/// prefix, run `sync`, then publish that prefix as durable.
fn sync_loop(shared: &Shared, interval: Duration, mut sync: impl FnMut() -> Result<(), String>) -> Result<(), String> {
    let mut next = Instant::now() + interval;
    while !shared.stop.load(Ordering::SeqCst) {
        shared.wait_tick(&mut next, interval);
        if shared.stop.load(Ordering::SeqCst) {
            break;
        }
        let Some((covered, t0)) = shared.capture() else { continue };
        let start = now_ns();
        if let Err(e) = sync() {
            shared.fail();
            return Err(e);
        }
        let end = now_ns();
        shared.syncs.lock().unwrap().push(SyncEvent { start_ns: start, end_ns: end, exposure_ns: end - t0 });
        shared.durable.send_replace(covered);
    }
    Ok(())
}

const TABLE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("records");

fn redb_writer(
    db: Arc<redb::Database>,
    shared: Arc<Shared>,
    rx: mpsc::Receiver<Req>,
    none: bool,
) -> Result<(), String> {
    let mut seq = 0u64;
    while let Ok(req) = rx.recv() {
        seq += 1;
        let r = (|| -> Result<(), String> {
            let mut tx = db.begin_write().map_err(|e| e.to_string())?;
            if none {
                tx.set_durability(redb::Durability::None).map_err(|e| e.to_string())?;
            }
            {
                let mut t = tx.open_table(TABLE).map_err(|e| e.to_string())?;
                t.insert(seq, req.data).map_err(|e| e.to_string())?;
            }
            let start = now_ns();
            tx.commit().map_err(|e| e.to_string())?;
            if !none {
                // Every Immediate commit is one sync; record it so fsyncs/s is comparable.
                let end = now_ns();
                shared.syncs.lock().unwrap().push(SyncEvent { start_ns: start, end_ns: end, exposure_ns: 0 });
            }
            Ok(())
        })();
        if none && r.is_ok() {
            shared.mark_written(seq);
        }
        let failed = r.is_err();
        let _ = req.reply.send(r.map(|_| seq));
        if failed {
            return Err("redb append failed".into());
        }
    }
    Ok(())
}

fn redb_flusher(db: Arc<redb::Database>, shared: Arc<Shared>, interval: Duration) -> Result<(), String> {
    let mut next = Instant::now() + interval;
    while !shared.stop.load(Ordering::SeqCst) {
        shared.wait_tick(&mut next, interval);
        if shared.stop.load(Ordering::SeqCst) {
            break;
        }
        if shared.dirty.lock().unwrap().first_unsynced_ns == 0 {
            continue;
        }
        // begin_write waits for the writer's open transaction; after it returns, every earlier None commit is
        // included in this Immediate commit. The sync is timed from here: the commit is what stalls writers.
        let tx = db.begin_write().map_err(|e| e.to_string())?;
        let start = now_ns();
        let Some((_, t0)) = shared.capture() else { continue };
        tx.commit().map_err(|e| e.to_string())?;
        let end = now_ns();
        shared.syncs.lock().unwrap().push(SyncEvent { start_ns: start, end_ns: end, exposure_ns: end - t0 });
    }
    Ok(())
}

fn fjall_writer(ks: fjall::Keyspace, shared: Arc<Shared>, rx: mpsc::Receiver<Req>) -> Result<(), String> {
    let mut seq = 0u64;
    while let Ok(req) = rx.recv() {
        seq += 1;
        let r = ks.insert(seq.to_be_bytes(), req.data).map_err(|e| e.to_string());
        if r.is_ok() {
            shared.mark_written(seq);
        }
        let failed = r.is_err();
        let _ = req.reply.send(r.map(|_| seq));
        if failed {
            return Err("fjall insert failed".into());
        }
    }
    Ok(())
}

fn fjall_persister(db: fjall::Database, shared: Arc<Shared>, interval: Duration) -> Result<(), String> {
    sync_loop(&shared, interval, || db.persist(fjall::PersistMode::SyncData).map_err(|e| e.to_string()))
}

fn log_writer(mut file: File, shared: Arc<Shared>, rx: mpsc::Receiver<Req>) -> Result<(), String> {
    let mut seq = 0u64;
    let mut frame = Vec::with_capacity(1 << 20);
    while let Ok(req) = rx.recv() {
        seq += 1;
        frame.clear();
        frame.extend_from_slice(&(req.data.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32fast::hash(req.data).to_le_bytes());
        frame.extend_from_slice(req.data);
        let r = file.write_all(&frame).map_err(|e| e.to_string());
        if r.is_ok() {
            shared.mark_written(seq);
        }
        let failed = r.is_err();
        let _ = req.reply.send(r.map(|_| seq));
        if failed {
            return Err("log write failed".into());
        }
    }
    Ok(())
}

/// Size of the preallocated file for the prewritten / fallocate variants.
pub const PREALLOC_BYTES: u64 = 512 << 20;

/// As `log_writer`, but writes each frame at the next offset inside a preallocated file (no size change).
fn log_writer_at(file: File, shared: Arc<Shared>, rx: mpsc::Receiver<Req>) -> Result<(), String> {
    use std::os::unix::fs::FileExt;
    let mut seq = 0u64;
    let mut off = 0u64;
    let mut frame = Vec::with_capacity(1 << 20);
    while let Ok(req) = rx.recv() {
        seq += 1;
        frame.clear();
        frame.extend_from_slice(&(req.data.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32fast::hash(req.data).to_le_bytes());
        frame.extend_from_slice(req.data);
        let r = if off + frame.len() as u64 > PREALLOC_BYTES {
            Err("preallocated file full (use bursty mode)".to_string())
        } else {
            file.write_all_at(&frame, off).map_err(|e| e.to_string())
        };
        if r.is_ok() {
            off += frame.len() as u64;
            shared.mark_written(seq);
        }
        let failed = r.is_err();
        let _ = req.reply.send(r.map(|_| seq));
        if failed {
            return Err("log write failed".into());
        }
    }
    Ok(())
}

fn log_syncer(file: File, shared: Arc<Shared>, interval: Duration) -> Result<(), String> {
    sync_loop(&shared, interval, || file.sync_data().map_err(|e| e.to_string()))
}
