//! The reaper (spec 9): asks the writer for a `Reaped` frame covering expired reap segments, waits until it is
//! synced, then unlinks their files.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::env::Env;
use crate::error::{Error, FailCause};
use crate::failpoint::hit;
use crate::format::header::SegmentKind;
use crate::format::names::{SegName, parse_segment_name};
use crate::read::ReadState;
use crate::state::{InternalReply, InternalReq, Lifecycle, ReapBook, Shared, WriterHandle};

pub(crate) struct ReaperOpts {
    pub interval: Duration,
    pub reap_dir: PathBuf,
}

/// The reaper thread's body. A pass runs at once, then `interval` after the start of the previous one (at once if
/// that pass ran longer), and on `reaper_kick`. Its idle wait is `Clock::sleep_until` on the kick only; the waits
/// inside a pass (the writer's reply, the sync of the `Reaped` frame) are for work already under way (the idle-wait
/// rule). It returns once the journal is no longer open.
pub(crate) fn run_reaper(shared: Arc<Shared>, env: Env, opts: ReaperOpts, writer: WriterHandle, read: Arc<ReadState>) {
    let reaper = Reaper { shared, env, opts, writer, read };
    loop {
        if !matches!(*lock(&reaper.shared.lifecycle), Lifecycle::Open) {
            return;
        }
        let clock = &reaper.env.clock;
        let started = clock.now();
        if !reaper.pass() {
            return;
        }
        clock.sleep_until(started + reaper.opts.interval, &reaper.shared.reaper_kick);
    }
}

struct Reaper {
    shared: Arc<Shared>,
    env: Env,
    opts: ReaperOpts,
    writer: WriterHandle,
    read: Arc<ReadState>,
}

impl Reaper {
    /// One pass. False when the thread must exit (the journal failed or is closing).
    fn pass(&self) -> bool {
        let now = self.shared.journal_clock.now_wall();
        let (target, current) = {
            let reap = lock_book(&self.shared.reap);
            (reap_target(&reap, now), reap.reaped_through)
        };
        if target > current {
            match self.reap(target) {
                Step::Continue => {}
                Step::Exit => return false,
            }
        }
        // Spec 9: while an activated segment is not yet reaped, every pass asks for a `Checkpoint`, so a fresh clock
        // reading reaches the log at least once per pass. After a crash, open starts journal time from the newest
        // reading (plus `reap_interval` if the system clock is behind it), so an expired record stays hidden. With
        // nothing left to reap, an idle journal writes nothing.
        let waiting = {
            let reap = lock_book(&self.shared.reap);
            reap.activated.keys().any(|&id| id > reap.reaped_through)
        };
        if waiting {
            self.shared.checkpoint_wanted.store(true, Ordering::SeqCst);
            self.shared.sync_kick.kick();
        }
        true
    }

    /// Asks for a `Reaped` frame through `target`; once it is synced, unlinks the covered files.
    fn reap(&self, target: u64) -> Step {
        let (tx, rx) = sync_channel(1);
        if !self.writer.internal(InternalReq::Reaped(target, tx)) {
            return Step::Exit;
        }
        let at = match rx.recv() {
            Ok(InternalReply::Written(at)) => at,
            // No room in the active segment, or the writer clamped it to nothing new: try at the next pass.
            Ok(InternalReply::NoRoom | InternalReply::Unchanged) => return Step::Continue,
            Err(_) => return Step::Exit,
        };
        // The writer clamps; the book holds what the frame covers.
        let through = lock_book(&self.shared.reap).reaped_through;
        match self.shared.synced.wait_covers(SegmentKind::Main, &at, &self.shared) {
            Ok(()) => {}
            Err(Error::Failed(_) | Error::Closed) => return Step::Exit,
            Err(e) => return self.fail("waiting for the Reaped frame's sync", e.to_string()),
        }
        if let Err(e) = hit(&self.env.failpoints, "reaper.after_marker") {
            return self.fail_io("reaper after marker", e);
        }
        if let Err(e) = self.unlink_through(through) {
            return self.fail_io("unlink reaped segments", e);
        }
        lock_book(&self.shared.reap).activated.retain(|&id, _| id > through);
        Step::Continue
    }

    /// Removes every reap segment file with an id at or below `through`, then syncs the directory.
    fn unlink_through(&self, through: u64) -> std::io::Result<()> {
        let storage = &self.env.storage;
        let dir = &self.opts.reap_dir;
        let mut removed = false;
        for name in storage.list(dir)? {
            let Some(SegName::Segment(id)) = parse_segment_name(&name) else { continue };
            if id > through {
                continue;
            }
            match storage.remove_file(&dir.join(&name)) {
                Ok(()) => removed = true,
                // A cancelled dedicated segment removes itself.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            // After the unlink: a reader that opened the file before it may have cached its handle since. Later
            // readers see `reaped_through` (raised before this pass unlinks) and never cache one (spec 10).
            self.read.evict(SegmentKind::Reap, id);
        }
        hit(&self.env.failpoints, "reaper.before_dir_sync")?;
        if removed {
            storage.sync_dir(dir)?;
        }
        Ok(())
    }

    fn fail_io(&self, what: &str, source: std::io::Error) -> Step {
        let path = Some(self.opts.reap_dir.clone());
        self.shared.fail(FailCause { what: what.into(), path, source: Some(source) });
        Step::Exit
    }

    fn fail(&self, what: &str, detail: String) -> Step {
        self.shared.fail(FailCause { what: format!("{what}: {detail}"), path: None, source: None });
        Step::Exit
    }
}

enum Step {
    Continue,
    Exit,
}

/// The highest reap id the reaper asks to cover (spec 9): the highest activated segment that has expired with no
/// unexpired one below it, or 0. Ids below it that were never activated are covered too; ids above it are not, so
/// an idle spare alone is never reaped (and remade) on every pass. The writer clamps below ids it may still
/// activate.
fn reap_target(reap: &ReapBook, now: i64) -> u64 {
    let live = reap.activated.iter().find(|&(_, &expires_at)| expires_at > now).map_or(u64::MAX, |(&id, _)| id);
    reap.activated.range(..live).next_back().map_or(0, |(&id, _)| id)
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn lock_book(m: &Mutex<ReapBook>) -> MutexGuard<'_, ReapBook> {
    lock(m)
}
