#![cfg(feature = "fault-injection")]
//! The test environment builds from the merged gate 1 units, and its thread tracker counts and waits.

use durable_log::{Storage, TestEnv};

#[test]
fn test_env_builds_and_tracks_threads() {
    let (env, sim, _clock) = TestEnv::sim(1);
    assert_eq!(env.salt, Some(1));
    env.storage.create_dir(std::path::Path::new("/j")).unwrap();
    assert!(sim.is_dir(std::path::Path::new("/j")).unwrap());

    let guard = env.threads.enter(env.clock.clone());
    assert_eq!(env.threads.live(), 1);
    let threads = env.threads.clone();
    let waiter = std::thread::spawn(move || threads.wait_all_exited());
    drop(guard);
    waiter.join().unwrap();
    assert_eq!(env.threads.live(), 0);
}
