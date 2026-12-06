//! The `Journal` handle and its append API (spec 6, 12 and 13).

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::env::Env;
use crate::error::{Error, FailCause, Result};
use crate::format::generations::{Generations, PosClass};
use crate::options::Options;
use crate::position::{Generation, Position};
use crate::preparer::Preparer;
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

/// An open journal. Cheap to clone; every clone is the same journal.
#[derive(Clone)]
pub struct Journal {
    pub(crate) inner: Arc<Inner>,
}

/// Counters and facts about an open journal.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Info {
    /// The generation this open started.
    pub generation: Generation,
    /// The filesystem type holding the journal, if known.
    pub fs_type: Option<String>,
    /// Times the writer waited for a spare segment.
    pub spare_waits: u64,
    pub syncs: u64,
    pub appends: u64,
    /// `Checkpoint` frames skipped for lack of room.
    pub skipped_checkpoints: u64,
}

/// What every `Journal` clone shares.
pub(crate) struct Inner {
    pub shared: Arc<Shared>,
    pub writer: WriterHandle,
    pub main_preparer: Arc<Preparer>,
    /// The generations file as loaded or created at open; classifies earlier-generation positions.
    pub generations: Generations,
    /// The generation this open started.
    pub generation: Generation,
    /// Byte admission (spec 6.1): `queue_bytes` permits.
    pub admission: Arc<tokio::sync::Semaphore>,
    pub options: Options,
    pub env: Env,
    pub dir: PathBuf,
    pub fs_type: Option<String>,
    /// One per thread; each sends its outcome as it exits. `close` takes and awaits them.
    pub exits: Mutex<Vec<tokio::sync::oneshot::Receiver<Result<()>>>>,
    /// Held until `close` drops it, or the threads exit after the last handle drops: the writer and sync threads
    /// hold clones of the `Arc`.
    pub lock: Arc<Mutex<Option<Box<dyn LockGuard>>>>,
    pub read: ReadState,
}

impl Journal {
    /// Opens or creates the journal in `dir`. Blocking: tokio callers wrap it in `spawn_blocking`.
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
    /// must be quick and must not block. If it panics, the record is refused with `ObserverPanicked` and takes no
    /// position.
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
    pub async fn wait_durable(&self, position: Position) -> Result<()> {
        let inner = &self.inner;
        let next_seq = match inner.shared.visible.borrow().last {
            Some(last) if last.generation() == inner.generation => last.seq() + 1,
            _ => inner.generations.entries.last().map_or(1, |e| e.first_seq),
        };
        match inner.generations.classify(position, next_seq) {
            PosClass::Unknown => return Err(Error::UnknownPosition(position)),
            PosClass::Lost { ended_at } => {
                return Err(Error::PositionLost { position, generation_ended_at: ended_at });
            }
            // An earlier generation's surviving records were certified by recovery.
            PosClass::Survived if position.generation() < inner.generation => return Ok(()),
            PosClass::Survived => {}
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
                inner.shared.sync_kick.kick();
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

    /// The generation, the filesystem type and counters.
    pub fn info(&self) -> Info {
        let inner = &self.inner;
        let c = &inner.shared.counters;
        Info {
            generation: inner.generation,
            fs_type: inner.fs_type.clone(),
            spare_waits: c.spare_waits.load(Ordering::Relaxed),
            syncs: c.syncs.load(Ordering::Relaxed),
            appends: c.appends.load(Ordering::Relaxed),
            skipped_checkpoints: c.skipped_checkpoints.load(Ordering::Relaxed),
        }
    }

    /// Drains accepted appends, certifies them on disk, stops the threads and releases the lock (spec 12).
    ///
    /// Returns the journal's failure, if it failed. Other clones of this handle get `Closed` from then on.
    pub async fn close(self) -> Result<()> {
        let inner = &self.inner;
        inner.begin_close();
        let exits = std::mem::take(&mut *lock(&inner.exits));
        let mut first = None;
        for exit in exits {
            // A thread that vanished without a word: its guard failed the journal, read below.
            if let Ok(Err(e)) = exit.await {
                first.get_or_insert(e);
            }
        }
        {
            let mut lifecycle = lock(&inner.shared.lifecycle);
            if !matches!(*lifecycle, Lifecycle::Failed(_)) {
                *lifecycle = Lifecycle::Closed;
            }
        }
        // Barrier waiters re-check the lifecycle.
        inner.shared.durable.send_modify(|_| {});
        drop(lock(&inner.lock).take());
        if let Some(cause) = inner.shared.failed() {
            return Err(Error::Failed(cause));
        }
        first.map_or(Ok(()), Err)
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
        if class == Class::Reapable {
            if self.options.reap_ttl.is_none() {
                return Err(Error::NoReapTtl);
            }
            return Err(Error::UnsupportedFormat {
                path: self.dir.clone(),
                detail: "reapable records arrive in gate 5".into(),
            });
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
        let request = Request { bytes: record, class, observer, reply, permit_bytes, dedicated: None };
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
