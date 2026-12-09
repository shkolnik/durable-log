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
use crate::state::Visible;

/// Reads a journal from a position onward and waits for new records. Made by [`Journal::follow`].
///
/// How a follower ends:
/// - Closed while another [`Journal`] handle is alive: [`Follower::next_batch`] returns `Ok(None)` only after it
///   returned every record that became visible before the journal closed.
/// - Failed: `Err(Failed)` comes only after every record that was visible when the follower saw the failure was
///   returned. The writer may still publish one batch that was already in the file as the journal failed. Each
///   call reads before it reports the end, so a later `next_batch` returns that batch, then `Err(Failed)` again;
///   after `Err(Failed)`, a further `changed()` returns `Ok(true)` if a batch was published since.
/// - Every [`Journal`] handle dropped, including by `close` on the last handle: `Ok(None)` at once. With the
///   journal gone the follower cannot read, so records it had not read yet are not returned. They are on disk;
///   a follower that must see them all keeps a handle open until it is caught up, or reads them after reopening.
///
/// `Corrupt`, `UnknownPosition` and `PositionLost` leave the cursor where it was, so the next call returns the same
/// error. So does `Trimmed`, which a follower gets on every call once a trim has passed its cursor (spec 10): it
/// missed records, and the consumer decides; `follow(Start::AtOrAfter(first_kept))` reads on from the floor. A
/// follower from [`Start::AtOrAfter`] never gets a position error: with nothing at or after its position yet, it
/// keeps that start and waits, as at the end.
pub struct Follower {
    inner: Weak<Inner>,
    rx: tokio::sync::watch::Receiver<Visible>,
    cursor: Start,
}

impl Journal {
    /// A follower that starts at `start`. It does not keep the journal alive: once every handle is dropped, or `close`
    /// runs on the last one, it ends at once, without the records it has not read yet. See [`Follower`].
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
    /// closed and every visible record was returned (when another handle is alive), or at once when every handle
    /// was dropped. `Err(Failed)` once the
    /// journal failed and every visible record was returned. See [`Follower`] for the exact end rules.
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
    /// records (or the journal stopped; the next read tells). `Ok(false)`: every handle was dropped, or the journal
    /// is closed and nothing was published since the last read. `Err(Failed)`: the journal failed, and nothing was
    /// published since the last read; records already visible stay readable.
    ///
    /// With the default `tokio-rt` feature off, pair it with [`Follower::read_batch`].
    pub async fn changed(&mut self) -> Result<bool> {
        let end = {
            // With every handle dropped this follower cannot read, so that is the end, even if the journal's
            // threads, which outlive the handles, published since.
            let Some(inner) = self.inner.upgrade() else {
                return Ok(false);
            };
            match self.rx.has_changed() {
                Ok(true) => return Ok(true),
                Err(_) => return Ok(false),
                Ok(false) => {}
            }
            // Checked before the wait: `Closed` and `Failed` are set before the watch is nudged, so a change after
            // this check still wakes the wait. Nothing strong is held across it.
            crate::failpoint::hit(&inner.env.failpoints, "follow.before_end_check")
                .map_err(|source| Error::Io { path: inner.dir.clone(), source })?;
            end_of(&inner)
        };
        // The lifecycle first, then the watch again: a record published before the journal closed or failed
        // changed the watch by now, so the caller reads it before it hears of the end.
        match self.rx.has_changed() {
            Ok(true) => return Ok(true),
            Err(_) => return Ok(false),
            Ok(false) => {}
        }
        match end {
            End::Running => Ok(self.rx.changed().await.is_ok()),
            End::Closed => Ok(false),
            End::Failed(e) => Err(e),
        }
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
