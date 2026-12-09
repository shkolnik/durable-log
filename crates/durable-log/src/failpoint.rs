//! Named failure points. With feature `fault-injection` off, [`hit`] does nothing and compiles away.

// With the feature off, `hit` ignores every point, so the control half of this module (actions, arming, holds) has
// no caller but the no-op test. It stays compiled so `Env` has one shape in every build.
#![cfg_attr(not(feature = "fault-injection"), allow(dead_code))]

use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FailAction {
    Error(io::ErrorKind),
    Panic,
    Abort,
    /// Park the thread until `release`.
    Hold,
}

pub struct FailPoints {
    state: Mutex<State>,
    /// Signals a thread parking at, or released from, a `Hold` point.
    changed: Condvar,
}

#[derive(Default)]
struct State {
    /// Armed points: the action and the hits left before it fires.
    armed: HashMap<String, (FailAction, u64)>,
    hits: HashMap<String, u64>,
    /// Points where a thread parked since the last release.
    held: HashSet<String>,
    /// Releases per point. A parked thread waits until this moves past the count it saw when it parked, so a
    /// release followed by a re-arm and a new park cannot strand it.
    releases: HashMap<String, u64>,
}

impl FailPoints {
    pub fn new() -> Arc<FailPoints> {
        Arc::new(FailPoints { state: Mutex::new(State::default()), changed: Condvar::new() })
    }
    /// Fires on hit `after_hits + 1`.
    pub fn set(&self, name: &'static str, action: FailAction, after_hits: u64) {
        self.lock().armed.insert(name.to_string(), (action, after_hits));
    }
    /// Blocks until a thread is parked at a `Hold` point of this name.
    pub fn wait_until_held(&self, name: &str) {
        let mut state = self.lock();
        while !state.held.contains(name) {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }
    /// Lets the parked thread continue; the point is disarmed.
    pub fn release(&self, name: &str) {
        let mut state = self.lock();
        self.release_locked(&mut state, name);
    }

    fn release_locked(&self, state: &mut State, name: &str) {
        state.armed.remove(name);
        state.held.remove(name);
        *state.releases.entry(name.to_string()).or_insert(0) += 1;
        self.changed.notify_all();
    }

    /// Marks a thread parked at `name`; returns its ticket for `wait_park`.
    fn begin_park(&self, state: &mut State, name: &str) -> u64 {
        state.held.insert(name.to_string());
        self.changed.notify_all();
        state.releases.get(name).copied().unwrap_or(0)
    }

    /// Waits until the park that returned `ticket` is released.
    fn wait_park<'a>(&'a self, mut state: MutexGuard<'a, State>, name: &str, ticket: u64) {
        while state.releases.get(name).copied().unwrap_or(0) == ticket {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }
    /// Parses `site:error|panic|abort|hold:N,...`.
    pub fn from_env(var: &str) -> Arc<FailPoints> {
        match std::env::var(var) {
            Ok(spec) => FailPoints::parse(&spec),
            Err(_) => FailPoints::new(),
        }
    }
    pub fn hits(&self, name: &str) -> u64 {
        self.lock().hits.get(name).copied().unwrap_or(0)
    }

    /// Parses `site:action:N` entries separated by commas. `error` means `io::ErrorKind::Other`. Panics on a bad
    /// entry: this is test-only input.
    fn parse(spec: &str) -> Arc<FailPoints> {
        let fp = FailPoints::new();
        for entry in spec.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let bad = || -> ! { panic!("bad failpoint spec {entry:?}: want site:error|panic|abort|hold:N") };
            let mut parts = entry.split(':');
            let (Some(site), Some(action), Some(n), None) = (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                bad()
            };
            let action = match action {
                "error" => FailAction::Error(io::ErrorKind::Other),
                "panic" => FailAction::Panic,
                "abort" => FailAction::Abort,
                "hold" => FailAction::Hold,
                _ => bad(),
            };
            let Ok(n) = n.parse::<u64>() else { bad() };
            if site.is_empty() {
                bad();
            }
            fp.lock().armed.insert(site.to_string(), (action, n));
        }
        fp
    }

    /// Armed points sorted by name.
    #[cfg(test)]
    fn armed(&self) -> Vec<(String, FailAction, u64)> {
        let mut v: Vec<_> = self.lock().armed.iter().map(|(k, (a, n))| (k.clone(), *a, *n)).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    /// Locks, ignoring poison: a panic point fires after the lock is released, and the state stays valid anyway.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Counts a hit and fires the point if its turn has come.
    #[cfg(feature = "fault-injection")]
    fn fire(&self, name: &'static str) -> io::Result<()> {
        let mut state = self.lock();
        *state.hits.entry(name.to_string()).or_insert(0) += 1;
        let Some((action, remaining)) = state.armed.get_mut(name) else {
            return Ok(());
        };
        if *remaining > 0 {
            *remaining -= 1;
            return Ok(());
        }
        let action = *action;
        if action != FailAction::Hold {
            state.armed.remove(name);
        }
        match action {
            FailAction::Error(kind) => Err(io::Error::new(kind, format!("failpoint {name}"))),
            FailAction::Panic => {
                drop(state);
                panic!("failpoint {name}");
            }
            FailAction::Abort => std::process::abort(),
            FailAction::Hold => {
                // Stays armed while parked, so `release` both wakes this thread and disarms the point.
                let ticket = self.begin_park(&mut state, name);
                self.wait_park(state, name, ticket);
                Ok(())
            }
        }
    }
}

/// `Ok(())` unless an armed point fires. Feature off: always `Ok(())`, nothing counted.
pub(crate) fn hit(fp: &FailPoints, name: &'static str) -> io::Result<()> {
    #[cfg(feature = "fault-injection")]
    {
        fp.fire(name)
    }
    #[cfg(not(feature = "fault-injection"))]
    {
        let _ = (fp, name);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "fault-injection")]
    use std::{sync::mpsc, thread, time::Duration};

    #[cfg(feature = "fault-injection")]
    #[test]
    fn failpoint_fires_after_n_hits() {
        let fp = FailPoints::new();
        fp.set("sync.after_capture", FailAction::Error(io::ErrorKind::StorageFull), 2);
        assert!(hit(&fp, "sync.after_capture").is_ok());
        assert!(hit(&fp, "sync.after_capture").is_ok());
        let err = hit(&fp, "sync.after_capture").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);
        assert!(err.to_string().contains("sync.after_capture"));
        // Fires once, then disarmed.
        assert!(hit(&fp, "sync.after_capture").is_ok());
        assert_eq!(fp.hits("sync.after_capture"), 4);
        assert!(hit(&fp, "writer.before_reply").is_ok());
        assert_eq!(fp.hits("writer.before_reply"), 1);
        assert_eq!(fp.hits("never.hit"), 0);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn failpoint_panic_fires() {
        let fp = FailPoints::new();
        fp.set("writer.before_reply", FailAction::Panic, 0);
        let fp2 = fp.clone();
        let joined = thread::spawn(move || hit(&fp2, "writer.before_reply")).join();
        assert!(joined.is_err());
        // The panic does not leave the points unusable.
        assert!(hit(&fp, "writer.before_reply").is_ok());
        assert_eq!(fp.hits("writer.before_reply"), 2);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn failpoint_hold_and_release() {
        let fp = FailPoints::new();
        fp.set("writer.before_publish", FailAction::Hold, 1);
        let (tx, rx) = mpsc::channel();
        let fp2 = fp.clone();
        thread::spawn(move || {
            hit(&fp2, "writer.before_publish").unwrap();
            tx.send("first").unwrap();
            hit(&fp2, "writer.before_publish").unwrap();
            tx.send("second").unwrap();
        });
        assert_eq!(rx.recv_timeout(Duration::from_secs(60)).unwrap(), "first");
        fp.wait_until_held("writer.before_publish");
        // Parked: the second message cannot arrive before release.
        assert!(rx.try_recv().is_err());
        fp.release("writer.before_publish");
        assert_eq!(rx.recv_timeout(Duration::from_secs(60)).unwrap(), "second");
        assert!(hit(&fp, "writer.before_publish").is_ok());
        assert_eq!(fp.hits("writer.before_publish"), 3);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn failpoint_release_before_hold_disarms() {
        let fp = FailPoints::new();
        fp.set("follow.after_read", FailAction::Hold, 0);
        fp.release("follow.after_read");
        assert!(hit(&fp, "follow.after_read").is_ok());
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn failpoint_env_parse() {
        // An unset variable gives no armed points. Setting a variable is unsafe in edition 2024, so the rest
        // checks the parser `from_env` uses.
        let var = "DLOG_FAILPOINT_ENV_PARSE_TEST_UNSET";
        assert!(std::env::var(var).is_err());
        let empty = FailPoints::from_env(var);
        assert!(empty.armed().is_empty());
        assert!(hit(&empty, "sync.before_publish").is_ok());

        let fp = FailPoints::parse(
            "sync.before_publish:error:1, writer.before_reply:hold:0,preparer.after_fill:panic:2,\
             reaper.after_marker:abort:3",
        );
        assert_eq!(
            fp.armed(),
            vec![
                ("preparer.after_fill".to_string(), FailAction::Panic, 2),
                ("reaper.after_marker".to_string(), FailAction::Abort, 3),
                ("sync.before_publish".to_string(), FailAction::Error(io::ErrorKind::Other), 1),
                ("writer.before_reply".to_string(), FailAction::Hold, 0),
            ]
        );
        assert!(hit(&fp, "sync.before_publish").is_ok());
        assert_eq!(hit(&fp, "sync.before_publish").unwrap_err().kind(), io::ErrorKind::Other);
        assert!(FailPoints::parse("").armed().is_empty());
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    #[should_panic(expected = "bad failpoint spec")]
    fn failpoint_env_parse_rejects_garbage() {
        FailPoints::parse("sync.before_publish:explode:1");
    }

    #[cfg(not(feature = "fault-injection"))]
    #[test]
    fn failpoint_disabled_is_noop() {
        let fp = FailPoints::new();
        fp.set("writer.before_reply", FailAction::Error(io::ErrorKind::Other), 0);
        fp.set("writer.before_publish", FailAction::Panic, 0);
        assert!(hit(&fp, "writer.before_reply").is_ok());
        assert!(hit(&fp, "writer.before_publish").is_ok());
        assert_eq!(fp.hits("writer.before_reply"), 0);
        assert_eq!(fp.hits("writer.before_publish"), 0);
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn hold_rearm_does_not_strand_first_thread() {
        // Hang guard only: turns a stranded thread into a failure. Never a timing assertion.
        const HANG: Duration = Duration::from_secs(60);
        let name = "writer.before_publish";
        let fp = FailPoints::new();
        fp.set(name, FailAction::Hold, 0);
        let (tx, rx) = mpsc::channel();
        let fp_a = fp.clone();
        let a = thread::spawn(move || {
            hit(&fp_a, name).unwrap();
            tx.send("a released").unwrap();
        });
        fp.wait_until_held(name);
        // Under one lock, so thread A cannot run in between: release A, re-arm, and park a second thread B.
        let ticket = {
            let mut state = fp.lock();
            fp.release_locked(&mut state, name);
            state.armed.insert(name.to_string(), (FailAction::Hold, 0));
            fp.begin_park(&mut state, name)
        };
        // A was released before B parked, so A goes on while B stays parked.
        assert_eq!(rx.recv_timeout(HANG).expect("first thread stranded"), "a released");
        a.join().unwrap();
        let (tx, rx) = mpsc::channel();
        let fp_b = fp.clone();
        thread::spawn(move || {
            let state = fp_b.lock();
            fp_b.wait_park(state, name, ticket);
            tx.send("b released").unwrap();
        });
        fp.wait_until_held(name);
        fp.release(name);
        assert_eq!(rx.recv_timeout(HANG).expect("second thread stranded"), "b released");
    }
}
