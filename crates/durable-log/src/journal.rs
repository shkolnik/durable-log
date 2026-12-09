//! The `Journal` handle and its append API (spec 6, 12 and 13).

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::env::Env;
use crate::error::{Error, FailCause, Result};
use crate::failpoint::{FailPoints, hit};
use crate::format::frame::frame_len;
use crate::format::generations::{Generations, PosClass};
use crate::format::header::HEADER_LEN;
use crate::fsclass::FsClass;
use crate::options::Options;
use crate::position::{Generation, Position};
use crate::preparer::{Preparer, SpareError};
use crate::read::ReadState;
use crate::state::{Lifecycle, Request, Shared, WriterHandle, WriterMsg};
use crate::storage::LockGuard;

/// Which log a record belongs to.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Class {
    /// Kept until the journal is deleted.
    Durable,
    /// Removed once `Options::reap_ttl` has passed.
    Reapable,
}

/// An open journal. Cheap to clone; every clone is the same journal, and [`Journal::close`] on any clone closes it
/// for all of them.
#[derive(Clone)]
pub struct Journal {
    pub(crate) inner: Arc<Inner>,
}

/// Counters and facts about an open journal, from [`Journal::info`]. Counters count since this open.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Info {
    /// The current generation. A crash open and the create of a journal start a new one; a clean open continues the
    /// generation of the run that closed. The same generation after a restart means nothing was lost; a higher one
    /// means an unclean stop since, and a tail may have been lost.
    pub generation: Generation,
    /// Whether this open was a clean open: the last run stopped with its close mark, so this open kept the
    /// generation and the spares and wrote only its open mark (spec 8).
    pub opened_clean: bool,
    /// The trim floor: the lowest position that can still be read, `None` if nothing was ever trimmed (R10). It
    /// may name a gap; pass it to `Start::AtOrAfter`.
    pub first_kept: Option<Position>,
    /// The filesystem type holding the journal, as `/proc/self/mountinfo` names it, if known.
    pub fs_type: Option<String>,
    /// The class of that filesystem.
    pub fs_class: FsClass,
    /// Times the writer waited for a spare segment: a rollover found none ready. Rises when appends outrun the
    /// zero-fill, on bursts larger than the spares, and with `Prefill::Explicit` without `prepare`.
    pub spare_waits: u64,
    /// Total time the writer waited for a spare segment.
    pub spare_wait_time: Duration,
    /// Main spare segments ready now.
    pub main_spares_ready: usize,
    /// Whether a reap spare segment is ready now.
    pub reap_spare_ready: bool,
    /// Sync passes that synced at least one file. A pass with nothing to sync is not counted (v1 counted every pass).
    pub syncs: u64,
    /// Append requests the writer finished since open.
    pub appends: u64,
    /// `Checkpoint` frames skipped for lack of room.
    pub skipped_checkpoints: u64,
    /// Total time of the counted sync passes: each from its capture to the end of its last `fdatasync`.
    pub sync_time_total: Duration,
    /// The longest of those passes.
    pub sync_time_max: Duration,
    /// Passes that certified a new durable position.
    pub certifies: u64,
    /// Total exposure: for each certifying pass, how long its oldest record was visible but not durable, from that
    /// record's write to the publish of `durable`. This is the power-loss window as the journal saw it.
    pub exposure_total: Duration,
    /// The longest exposure of one certifying pass.
    pub exposure_max: Duration,
}

/// What every `Journal` clone shares.
pub(crate) struct Inner {
    pub shared: Arc<Shared>,
    pub writer: WriterHandle,
    pub main_preparer: Arc<Preparer>,
    /// Set when `Options::reap_ttl` is.
    pub reap_preparer: Option<Arc<Preparer>>,
    /// The generations file as loaded or created at open; classifies earlier-generation positions.
    pub generations: Generations,
    /// The current generation: the one this open started, or the one a clean open continued.
    pub generation: Generation,
    /// Byte admission (spec 6.1): `queue_bytes` permits.
    pub admission: Arc<tokio::sync::Semaphore>,
    pub options: Options,
    pub env: Env,
    pub dir: PathBuf,
    pub fs_type: Option<String>,
    pub fs_class: FsClass,
    /// This open was a clean open (spec 8).
    pub opened_clean: bool,
    /// Fed by the threads as they exit; holds `LOCK` until the last one is gone. Every `close` waits on it.
    pub exits: Arc<ThreadExits>,
    /// Shared with the reaper, which evicts handles of segments it removes.
    pub read: Arc<ReadState>,
}

/// The journal threads' exits (spec 12). The last thread out sets `Closed` (unless the journal failed), passes the
/// trim gate, releases `LOCK`, wakes barrier and internal waiters, and only then marks the journal stopped. Every
/// `close`, however many run and whether or not an earlier one was cancelled, waits for that mark.
pub(crate) struct ThreadExits {
    live: Mutex<usize>,
    shared: Arc<Shared>,
    lock: Mutex<Option<Box<dyn LockGuard>>>,
    stopped: tokio::sync::watch::Sender<bool>,
    failpoints: Arc<FailPoints>,
}

impl ThreadExits {
    /// `threads` journal threads are about to start; each calls `exited` once.
    pub fn new(
        threads: usize,
        shared: Arc<Shared>,
        lock: Box<dyn LockGuard>,
        failpoints: Arc<FailPoints>,
    ) -> Arc<ThreadExits> {
        Arc::new(ThreadExits {
            live: Mutex::new(threads),
            shared,
            lock: Mutex::new(Some(lock)),
            stopped: tokio::sync::watch::channel(false).0,
            failpoints,
        })
    }

    /// One thread is gone (or never started). The last call passes the trim gate, releases the lock and marks the
    /// journal stopped.
    pub fn exited(&self) {
        {
            let mut live = lock(&self.live);
            *live = live.saturating_sub(1);
            if *live > 0 {
                return;
            }
        }
        {
            let mut lifecycle = lock(&self.shared.lifecycle);
            if matches!(*lifecycle, Lifecycle::Open | Lifecycle::Closing) {
                *lifecycle = Lifecycle::Closed;
            }
        }
        // A trim waiting for the writer or a sync sees the journal closed and lets go of the gate.
        self.shared.wake_waiters();
        // Close step 5 (spec 12): pass the trim gate before `LOCK` goes, so no unlink of a trim of this process runs
        // after another process took the lock. A trim holding it has its marker synced and finishes its unlinks and
        // the directory sync, a bounded amount of work. The point only counts hits: a test sees this thread here.
        let _ = hit(&self.failpoints, "close.before_trim_gate");
        let gate = lock(&self.shared.trim_gate);
        drop(lock(&self.lock).take());
        drop(gate);
        self.shared.wake_waiters();
        self.stopped.send_replace(true);
    }

    /// Waits until every thread exited and the lock is released. Cancel-safe.
    async fn wait_stopped(&self) {
        let mut rx = self.stopped.subscribe();
        // The sender lives as long as `self`, so this only returns once the mark is set.
        let _ = rx.wait_for(|stopped| *stopped).await;
    }
}

impl Journal {
    /// Opens or creates the journal in `dir`. Blocking: tokio callers wrap it in `spawn_blocking`.
    ///
    /// After a clean stop it continues the generation and writes one small range with one `fdatasync`. After an
    /// unclean stop it recovers, starts a new generation, and zeros the rest of the active segment (up to one
    /// segment). A new journal starts in a 1 MiB segment. With `Prefill::OnOpen` it also fills the spares before it
    /// returns. Errors: `Locked` when another handle holds the journal, `InvalidOptions`, `UnsupportedFilesystem` on
    /// a network filesystem without `Options::allow_network_fs`, `Corrupt` for damage at or below the certified
    /// position, `UnsupportedFormat`, `NoSpace` and `Io`.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Journal> {
        crate::open::open_journal(dir.as_ref(), options, Env::real())
    }

    /// `open` with a test environment. Feature `fault-injection` only; not a stable API.
    #[cfg(feature = "fault-injection")]
    #[doc(hidden)]
    pub fn open_with(dir: impl AsRef<Path>, options: Options, env: &crate::env::TestEnv) -> Result<Journal> {
        crate::open::open_journal(dir.as_ref(), options, Env::from(env))
    }

    /// Appends a record. Returns once it is visible to readers, not once it is durable.
    ///
    /// Cancelling the future while it waits for queue space leaves no trace. Once the record is accepted, the
    /// journal writes it even if the future is dropped.
    pub async fn append(&self, record: Vec<u8>, class: Class) -> Result<Position> {
        self.inner.submit(record, class, None).await
    }

    /// `append`, running `observer` on the writer thread with the assigned position before the reply. The observer
    /// must be quick and must not block. If it panics, the record is not appended and the append returns
    /// `ObserverPanicked` with the position. The position is burned: a `Withdrawn` frame takes it, no record ever
    /// has it, and the next record gets the next one. Reads skip it as a gap, and a barrier on it completes once that
    /// frame is durable, so a position the observer already stored or handed on never names another record. An
    /// observer whose drop panics fails the journal: an append refused after acceptance drops its observer unrun on
    /// the writer thread.
    pub async fn append_observed(
        &self,
        record: Vec<u8>,
        class: Class,
        observer: impl FnOnce(Position) + Send + 'static,
    ) -> Result<Position> {
        self.inner.submit(record, class, Some(Box::new(observer))).await
    }

    /// `append`, then `wait_durable` on its position.
    pub async fn append_durable(&self, record: Vec<u8>, class: Class) -> Result<Position> {
        let position = self.append(record, class).await?;
        self.wait_durable(position).await?;
        Ok(position)
    }

    /// Returns once `position` is durable, or an error if the journal failed or the position was lost or never
    /// issued.
    ///
    /// A position an observer panic burned is durable once its `Withdrawn` frame is. A trimmed position returns
    /// `Ok` at once: it was durable before it could be trimmed. Errors: `UnknownPosition`, `PositionLost`, `Failed`,
    /// and `Closed` when the journal closes before the position is durable.
    pub async fn wait_durable(&self, position: Position) -> Result<()> {
        let inner = &self.inner;
        match crate::visible::classify_position(inner, position) {
            PosClass::Unknown => return Err(Error::UnknownPosition(position)),
            PosClass::Lost { ended_at } => {
                return Err(Error::PositionLost { position, generation_ended_at: ended_at });
            }
            // An earlier generation's surviving records were certified by recovery.
            PosClass::Survived if position.generation() < inner.generation => return Ok(()),
            PosClass::Survived => {}
        }
        // Until the record is visible, a sync cannot capture it, so the barrier's certify request waits for that.
        let mut visible = inner.shared.visible.subscribe();
        loop {
            // Read before the state checks: a failure or close after this read also changes `visible`.
            if visible.borrow_and_update().last >= Some(position) {
                break;
            }
            inner.shared.check_open_or_closing()?;
            if visible.changed().await.is_err() {
                return Err(Error::Closed);
            }
        }
        let mut rx = inner.shared.durable.subscribe();
        let mut kicked = false;
        loop {
            {
                let state = rx.borrow_and_update();
                if let Some(cause) = &state.failed {
                    return Err(Error::Failed(cause.clone()));
                }
                if state.durable >= Some(position) {
                    return Ok(());
                }
            }
            if matches!(*lock(&inner.shared.lifecycle), Lifecycle::Closed) {
                return Err(Error::Closed);
            }
            if !kicked {
                // A waiting barrier wakes the sync early (spec 6.4).
                inner.shared.want_certify();
                kicked = true;
            }
            if rx.changed().await.is_err() {
                return Err(Error::Closed);
            }
        }
    }

    /// The highest position certified durable, if any.
    pub fn durable(&self) -> Option<Position> {
        self.inner.shared.durable.borrow().durable
    }

    /// The generation, the filesystem type, the spares ready now and counters. No I/O.
    pub fn info(&self) -> Info {
        let inner = &self.inner;
        let c = &inner.shared.counters;
        Info {
            generation: inner.generation,
            opened_clean: inner.opened_clean,
            first_kept: lock(&inner.shared.catalog).first_kept(),
            fs_type: inner.fs_type.clone(),
            fs_class: inner.fs_class,
            spare_waits: c.spare_waits.load(Ordering::Relaxed),
            spare_wait_time: Duration::from_nanos(c.spare_wait_nanos.load(Ordering::Relaxed)),
            main_spares_ready: inner.main_preparer.ready_count(),
            reap_spare_ready: inner.reap_preparer.as_ref().is_some_and(|p| p.ready_count() > 0),
            syncs: c.syncs.load(Ordering::Relaxed),
            appends: c.appends.load(Ordering::Relaxed),
            skipped_checkpoints: c.skipped_checkpoints.load(Ordering::Relaxed),
            sync_time_total: Duration::from_nanos(c.sync_nanos_total.load(Ordering::Relaxed)),
            sync_time_max: Duration::from_nanos(c.sync_nanos_max.load(Ordering::Relaxed)),
            certifies: c.certifies.load(Ordering::Relaxed),
            exposure_total: Duration::from_nanos(c.exposure_nanos_total.load(Ordering::Relaxed)),
            exposure_max: Duration::from_nanos(c.exposure_nanos_max.load(Ordering::Relaxed)),
        }
    }

    /// Drains accepted appends, certifies them on disk, stops the threads and releases the lock (spec 12).
    ///
    /// Returns the journal's failure, if it failed. Other clones of this handle get `Closed` from then on. Every
    /// `close` on any clone returns only once the threads have exited and the lock is released, also when an earlier
    /// `close` was cancelled.
    ///
    /// The last write is the close mark, so the next open is a clean one: same generation, no zero-fill. A journal
    /// that failed writes no mark, and neither does a close on a disk too full for it. To close from an API that has
    /// only `&self`, clone the handle:
    ///
    /// ```
    /// # use durable_log::{Journal, Result};
    /// struct Store {
    ///     journal: Journal,
    /// }
    ///
    /// impl Store {
    ///     async fn close(&self) -> Result<()> {
    ///         self.journal.clone().close().await
    ///     }
    /// }
    /// ```
    pub async fn close(self) -> Result<()> {
        let inner = &self.inner;
        inner.begin_close();
        inner.exits.wait_stopped().await;
        match inner.shared.failed() {
            Some(cause) => Err(Error::Failed(cause)),
            None => Ok(()),
        }
    }
}

impl Inner {
    /// Admission and acceptance (spec 6.1).
    async fn submit(
        &self,
        record: Vec<u8>,
        class: Class,
        observer: Option<Box<dyn FnOnce(Position) + Send>>,
    ) -> Result<Position> {
        let max = self.options.max_record;
        if record.len() > max {
            return Err(Error::TooLarge { len: record.len(), max });
        }
        self.shared.check_open()?;
        let mut dedicated = None;
        if class == Class::Reapable {
            let Some(reap) = self.reap_preparer.as_ref().filter(|_| self.options.reap_ttl.is_some()) else {
                return Err(Error::NoReapTtl);
            };
            self.check_reap_space(reap)?;
            // A body too large for a standard reap segment gets a dedicated one, made before acceptance (spec 6.1).
            let body = frame_len(record.len()) as u64;
            if body > self.options.reap_segment_size - HEADER_LEN {
                let size = (HEADER_LEN + body).next_multiple_of(64 * 1024);
                dedicated = match reap.request_sized(size).await {
                    Ok(Ok(d)) => Some(d),
                    Ok(Err(SpareError::DiskFull)) => return Err(Error::NoSpace),
                    Ok(Err(SpareError::Stopped | SpareError::Io(..))) | Err(_) => return Err(self.refusal()),
                };
            }
        }
        self.check_space()?;
        // `max_record + 64 <= queue_bytes <= u32::MAX` (validated), so this fits.
        let permit_bytes = (record.len() + 64) as u32;
        let permit = match self.admission.acquire_many(permit_bytes).await {
            Ok(permit) => permit,
            // The writer closed admission as it exited.
            Err(_) => return Err(self.refusal()),
        };
        // The state may have changed while this waited.
        self.shared.check_open()?;
        self.check_space()?;
        let (reply, rx) = tokio::sync::oneshot::channel();
        let request = Request { bytes: record, class, observer, reply, permit_bytes, dedicated };
        // From here the writer owns the permits and gives them back after the write.
        permit.forget();
        if !self.writer.send(WriterMsg::Append(request)) {
            self.admission.add_permits(permit_bytes as usize);
            return Err(self.refusal());
        }
        match rx.await {
            Ok(result) => result,
            // The writer dropped the request: it exited during shutdown, or the journal failed.
            Err(_) => {
                if matches!(*lock(&self.shared.lifecycle), Lifecycle::Open) {
                    self.shared.fail(FailCause {
                        what: "an append's reply channel was lost".into(),
                        path: None,
                        source: None,
                    });
                }
                Err(self.refusal())
            }
        }
    }

    /// `NoSpace` while the writer's `full` flag is set and the preparer still reports the disk full. A ready spare
    /// clears the flag (spec 6.3).
    fn check_space(&self) -> Result<()> {
        if self.shared.main_full.load(Ordering::SeqCst) {
            if self.main_preparer.disk_full() {
                return Err(Error::NoSpace);
            }
            self.shared.main_full.store(false, Ordering::SeqCst);
        }
        Ok(())
    }

    /// `check_space` for the reap side: the writer found no reap spare and the reap preparer still reports the disk
    /// full.
    fn check_reap_space(&self, reap: &Preparer) -> Result<()> {
        if self.shared.reap_full.load(Ordering::SeqCst) {
            if reap.disk_full() {
                return Err(Error::NoSpace);
            }
            self.shared.reap_full.store(false, Ordering::SeqCst);
        }
        Ok(())
    }

    /// `Failed` or `Closed`, whichever the lifecycle says (`Closed` while it still reads `Open`).
    fn refusal(&self) -> Error {
        match self.shared.check_open() {
            Err(e) => e,
            Ok(()) => Error::Closed,
        }
    }

    /// Close step 1: `Closing`, then `Stop` to the writer.
    fn begin_close(&self) {
        {
            let mut lifecycle = lock(&self.shared.lifecycle);
            if matches!(*lifecycle, Lifecycle::Open) {
                *lifecycle = Lifecycle::Closing;
            }
        }
        self.writer.send(WriterMsg::Stop);
        // A writer waiting for a spare looks at the state again.
        self.writer.wake();
        // The reaper exits at its next look.
        self.shared.reaper_kick.kick();
    }
}

impl Drop for Inner {
    /// The last handle is gone: the threads drain, sync and exit on their own; this never blocks. They hold the
    /// lock until they exit (spec 12).
    fn drop(&mut self) {
        self.begin_close();
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_is_clone_send_sync() {
        fn check<T: Clone + Send + Sync + 'static>() {}
        check::<Journal>();
    }
}
