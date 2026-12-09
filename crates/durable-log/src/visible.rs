//! The visible end (spec 11, R3) and the classification of a position against it, shared by reads and barriers.

use std::sync::atomic::Ordering;

use crate::error::{Error, Result};
use crate::failpoint::hit;
use crate::format::generations::PosClass;
use crate::journal::{Inner, Journal};
use crate::position::Position;

impl Journal {
    /// The last visible position, or `None` in an empty journal. Reads no file. It is the position of the last frame
    /// that took one, so it can name a gap (an expired or reaped record); [`Journal::latest`] returns a record.
    /// After a reopen it is the last surviving position.
    pub fn visible(&self) -> Option<Position> {
        self.inner.shared.visible.borrow().last
    }

    /// Returns once the visible end is above `seen` (`None` is below every position), with that end. Returns
    /// `Closed` or `Failed` once the journal has ended and nothing above `seen` became visible.
    ///
    /// Positions compare by generation, then seq, so a `seen` from an earlier generation is below every position
    /// of a later one. A record published before the journal ended is returned before the end is reported. Reads
    /// no file. Cancel safe: a dropped call leaves nothing behind.
    pub async fn visible_after(&self, seen: Option<Position>) -> Result<Option<Position>> {
        let inner = &self.inner;
        let mut rx = inner.shared.visible.subscribe();
        loop {
            // Marked seen before the lifecycle read: a publish after this changes the watch and wakes the wait.
            let last = rx.borrow_and_update().last;
            if last > seen {
                return Ok(last);
            }
            hit(&inner.env.failpoints, "visible.before_end_check")
                .map_err(|source| Error::Io { path: inner.dir.clone(), source })?;
            if let Err(end) = inner.shared.check_open_or_closing() {
                // A record published before the journal closed or failed is in the watch by now.
                let last = inner.shared.visible.borrow().last;
                return if last > seen { Ok(last) } else { Err(end) };
            }
            // `Closed` and `Failed` nudge the watch after they are set, so this wait wakes for them too. The
            // sender lives as long as `inner`, which this handle keeps alive.
            if rx.changed().await.is_err() {
                return Err(Error::Closed);
            }
        }
    }
}

/// The seq this open issues next: one past the visible end in this generation, or one past a position an
/// observer holds that is not visible yet.
pub(crate) fn next_seq_to_issue(inner: &Inner) -> u64 {
    let visible_next = match inner.shared.visible.borrow().last {
        Some(last) if last.generation() == inner.generation => last.seq() + 1,
        _ => inner.generations.entries.last().map_or(1, |e| e.first_seq),
    };
    // A position an observer holds is issued even before it is visible.
    let offered = inner.shared.offered.load(Ordering::SeqCst);
    if offered > 0 { visible_next.max(offered + 1) } else { visible_next }
}

/// Whether `p` survived, was lost, or was never issued by this journal.
pub(crate) fn classify_position(inner: &Inner, p: Position) -> PosClass {
    inner.generations.classify(p, next_seq_to_issue(inner))
}

#[cfg(all(test, feature = "fault-injection"))]
mod tests {
    use std::future::Future;
    use std::task::{Context, Waker};

    use crate::env::TestEnv;
    use crate::journal::{Class, Journal};
    use crate::options::Options;

    #[test]
    fn visible_after_cancel_leaves_no_trace() {
        let (env, _sim, _clock) = TestEnv::sim(1);
        let journal = Journal::open_with("/j", Options::default(), &env).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let first = rt.block_on(journal.append(b"one".to_vec(), Class::Durable)).unwrap();
        let receivers = || journal.inner.shared.visible.receiver_count();
        let start = receivers();
        for _ in 0..10 {
            let mut wait = Box::pin(journal.visible_after(Some(first)));
            let polled = wait.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            assert!(polled.is_pending());
            // The call is waiting on the watch now; dropping it cancels the wait.
            assert!(receivers() > start);
            drop(wait);
            assert_eq!(receivers(), start, "a cancelled visible_after left a receiver behind");
        }
        // A cancelled call changes nothing for the next one.
        let p = rt.block_on(journal.append(b"two".to_vec(), Class::Durable)).unwrap();
        assert_eq!(rt.block_on(journal.visible_after(Some(first))).unwrap(), Some(p));
        assert_eq!(receivers(), start);
        rt.block_on(journal.close()).unwrap();
        env.threads.wait_all_exited();
    }
}
