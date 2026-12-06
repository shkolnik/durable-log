//! Followers (spec 10 and 12): read from a position onward, then wait on the visible-state watch for more.
//!
//! A follower holds a weak reference to the journal, so it never keeps it alive, and it holds nothing strong while
//! it waits, so it never blocks `close`. It marks the watch seen before each read: a record published after that
//! mark changes the watch, so a wait that follows an empty read always wakes for it. A watch keeps only the newest
//! value, so a slow follower misses no wake-up; it reads more next time.

use std::sync::{Arc, Weak};

use crate::error::{Error, Result};
use crate::journal::{Inner, Journal};
use crate::read::{Batch, Limits, Start, read_batch};
use crate::state::{Lifecycle, Visible};

/// Reads a journal from a position onward and waits for new records. Made by [`Journal::follow`].
pub struct Follower {
    inner: Weak<Inner>,
    rx: tokio::sync::watch::Receiver<Visible>,
    cursor: Start,
}

impl Journal {
    /// A follower that starts at `start`. It does not keep the journal alive: once the journal is closed, or every
    /// handle is dropped, it ends.
    pub fn follow(&self, start: Start) -> Follower {
        let rx = self.inner.shared.visible.subscribe();
        Follower { inner: Arc::downgrade(&self.inner), rx, cursor: start }
    }
}

/// Where the journal's lifecycle stands for a follower that has read everything visible.
enum End {
    Running,
    Closed,
    Failed(Error),
}

fn end_of(inner: &Inner) -> End {
    match inner.shared.check_open_or_closing() {
        Ok(()) => End::Running,
        Err(Error::Closed) => End::Closed,
        Err(e) => End::Failed(e),
    }
}

impl Follower {
    /// The next batch of records (default [`Limits`]), waiting while there is none. `Ok(None)` once the journal is
    /// closed or dropped and every visible record was returned. `Err(Failed)` once the journal failed and every
    /// visible record was returned: nothing more will become visible.
    ///
    /// The file reads run under `tokio::task::spawn_blocking`, so a cold read never blocks an async worker. Cancel
    /// safe: a cancelled call loses nothing; the next call reads from the same place.
    #[cfg(feature = "tokio-rt")]
    pub async fn next_batch(&mut self) -> Result<Option<Batch>> {
        loop {
            let Some(inner) = self.inner.upgrade() else {
                return Ok(None);
            };
            // Before the read, so a record published after the read's snapshot still changes the watch.
            self.rx.borrow_and_update();
            // Before the read too: if the journal was already closed or failed, an empty read is the end.
            let end = end_of(&inner);
            let cursor = self.cursor;
            let read = tokio::task::spawn_blocking(move || {
                let batch = read_batch(&inner, &cursor, &Limits::default());
                let hit = crate::failpoint::hit(&inner.env.failpoints, "follow.after_read");
                // The journal is let go here, on the blocking thread, before the follower waits.
                let dir = inner.dir.clone();
                drop(inner);
                hit.map_err(|source| Error::Io { path: dir, source })?;
                batch
            })
            .await;
            let batch = match read {
                Ok(batch) => batch?,
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                // The runtime is shutting down.
                Err(_) => return Err(Error::Closed),
            };
            self.cursor = batch.next;
            if !batch.records.is_empty() {
                return Ok(Some(batch));
            }
            // Nothing changed since the mark, and the journal had already stopped: nothing more will come.
            if !self.rx.has_changed().unwrap_or(false) {
                match end {
                    End::Running => {}
                    End::Closed => return Ok(None),
                    End::Failed(e) => return Err(e),
                }
            }
            if !self.changed().await? {
                return Ok(None);
            }
        }
    }

    /// Waits until the visible state changes after this follower's last read. No I/O. `Ok(true)`: there may be new
    /// records (or the journal stopped; the next read tells). `Ok(false)`: the journal is closed or dropped.
    /// `Err(Failed)`: the journal failed; records already visible stay readable.
    ///
    /// With the default `tokio-rt` feature off, pair it with [`Follower::read_batch`].
    pub async fn changed(&mut self) -> Result<bool> {
        match self.rx.has_changed() {
            Ok(true) => return Ok(true),
            Err(_) => return Ok(false),
            Ok(false) => {}
        }
        {
            // Checked before the wait: `Closed` and `Failed` are set before the watch is nudged, so a change after
            // this check still wakes the wait. Nothing strong is held across it.
            let Some(inner) = self.inner.upgrade() else {
                return Ok(false);
            };
            if let Lifecycle::Closed = *inner.shared.lifecycle.lock().unwrap_or_else(|e| e.into_inner()) {
                return Ok(false);
            }
            if let End::Failed(e) = end_of(&inner) {
                return Err(e);
            }
        }
        Ok(self.rx.changed().await.is_ok())
    }

    /// Reads the next batch from the cursor without waiting, and moves the cursor past it. Blocking, like
    /// [`Journal::read`]. `Err(Closed)` once the journal is dropped.
    pub fn read_batch(&mut self, limits: Limits) -> Result<Batch> {
        let inner = self.inner.upgrade().ok_or(Error::Closed)?;
        self.rx.borrow_and_update();
        let batch = read_batch(&inner, &self.cursor, &limits)?;
        self.cursor = batch.next;
        Ok(batch)
    }
}
