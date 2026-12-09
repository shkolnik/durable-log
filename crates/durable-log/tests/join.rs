//! Recovery and readers together (plan gate 5, unit 0): reads and followers across generations after reopen.

#![cfg(feature = "fault-injection")]

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use durable_log::testing::{ScannedKind, scan_main};
use durable_log::{Class, Error, Journal, Limits, OpenMode, Options, Position, SimStorage, Start, Storage, TestEnv};

mod support;
use support::{pos, seq_of};

/// Hang guard only: turns a hang into a failure. Never a timing assertion.
const HANG: Duration = Duration::from_secs(60);
const DIR: &str = "/j";
const LIMITS: Limits = Limits { max_records: 1000, max_bytes: 64 << 20 };

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn options() -> Options {
    let mut o = Options::default();
    o.segment_size = 1 << 20;
    o.max_record = 512 << 10;
    o
}

fn bytes(i: u8, len: usize) -> Vec<u8> {
    (0..len).map(|k| i.wrapping_mul(31).wrapping_add(k as u8)).collect()
}

struct Fx {
    env: TestEnv,
    sim: Arc<SimStorage>,
    rt: tokio::runtime::Runtime,
    journal: Option<Journal>,
}

impl Fx {
    fn create(seed: u64) -> Fx {
        let (env, sim, _clock) = TestEnv::sim(seed);
        let journal = Journal::open_with(DIR, options(), &env).expect("create");
        Fx { env, sim, rt: rt(), journal: Some(journal) }
    }

    fn j(&self) -> &Journal {
        self.journal.as_ref().expect("open")
    }

    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(async { tokio::time::timeout(HANG, f).await.expect("hung") })
    }

    fn append(&self, b: Vec<u8>) -> Position {
        self.block(self.j().append(b, Class::Durable)).expect("append")
    }

    fn append_durable(&self, b: Vec<u8>) -> Position {
        self.block(self.j().append_durable(b, Class::Durable)).expect("append_durable")
    }

    fn wait_threads(&self) {
        let threads = self.env.threads.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            threads.wait_all_exited();
            tx.send(())
        });
        rx.recv_timeout(HANG).expect("threads hung");
    }

    fn close(&mut self) {
        let journal = self.journal.take().expect("open");
        self.block(journal.close()).expect("close");
        self.wait_threads();
    }

    fn kill(&mut self) {
        self.sim.kill();
        self.journal = None;
        self.wait_threads();
    }

    fn reopen(&mut self) {
        assert!(self.journal.is_none());
        self.env = self.env.after_crash(&self.sim);
        self.journal = Some(Journal::open_with(DIR, options(), &self.env).expect("reopen"));
    }

    /// Every record from `Beginning`, read in small batches so the walk resumes across generation boundaries.
    fn read_all(&self) -> Vec<(Position, Vec<u8>)> {
        let mut out = Vec::new();
        let mut start = Start::Beginning;
        loop {
            let batch = self.j().read(start, Limits { max_records: 2, max_bytes: 64 << 20 }).expect("read");
            if batch.records.is_empty() {
                return out;
            }
            start = batch.next;
            out.extend(batch.records.into_iter().map(|r| (r.position, r.bytes)));
        }
    }
}

/// Three generations, the first with a lost tail. Reading from `Beginning` returns every surviving record in order
/// across the generation boundaries; a lost position is `PositionLost` naming where its generation ended; a never
/// issued one is `UnknownPosition`.
#[test]
fn read_across_generations_after_reopen() {
    let mut fx = Fx::create(1);
    let a = fx.append(bytes(1, 100));
    let b = fx.append_durable(bytes(2, 300_000));
    let c = fx.append(bytes(3, 200));
    let d = fx.append(bytes(4, 400_000));
    fx.kill();
    // As a power loss could leave the disk: c is torn (its last 8 bytes never arrived) and d is gone with it.
    let frames = scan_main(&*fx.sim, Path::new(DIR)).unwrap();
    let cf = frames.iter().find(|f| f.kind == ScannedKind::Record && f.seq == seq_of(c)).expect("c on disk");
    let h = fx.sim.open(&Path::new(DIR).join(format!("main/{:020}.seg", cf.segment)), OpenMode::ReadWrite).unwrap();
    h.write_all_at(&[0u8; 8], cf.offset + 28 + 200 - 8).unwrap();
    h.sync_data().unwrap();
    drop(h);
    fx.reopen();
    assert_eq!(fx.j().info().generation.get(), 2);
    let e = fx.append(bytes(5, 100));
    let f = fx.append(bytes(6, 450_000));
    // R6: a kill, so the reopen starts generation 3.
    fx.kill();
    fx.reopen();
    assert_eq!(fx.j().info().generation.get(), 3);
    let g = fx.append(bytes(7, 100));
    // Generation 2 reissues the seqs that generation 1 lost.
    assert_eq!(seq_of(e), seq_of(c));
    assert!(a.generation().get() == 1 && e.generation().get() == 2 && g.generation().get() == 3);

    let got = fx.read_all();
    let want = vec![
        (a, bytes(1, 100)),
        (b, bytes(2, 300_000)),
        (e, bytes(5, 100)),
        (f, bytes(6, 450_000)),
        (g, bytes(7, 100)),
    ];
    assert_eq!(got.iter().map(|r| r.0).collect::<Vec<_>>(), want.iter().map(|r| r.0).collect::<Vec<_>>());
    assert!(got == want, "bytes differ");

    for lost in [c, d] {
        match fx.j().read(Start::At(lost), LIMITS) {
            Err(Error::PositionLost { position, generation_ended_at }) => {
                assert_eq!(position, lost);
                assert_eq!(generation_ended_at, Some(b));
            }
            other => panic!("At({lost}): {:?}", other.map(|b| b.records.len())),
        }
        assert!(matches!(fx.j().read(Start::After(lost), LIMITS), Err(Error::PositionLost { .. })));
    }
    let never = pos(g.generation().get(), seq_of(g) + 10);
    assert!(matches!(fx.j().read(Start::At(never), LIMITS), Err(Error::UnknownPosition(p)) if p == never));
    let batch = fx.j().read(Start::After(b), LIMITS).unwrap();
    assert_eq!(batch.records.iter().map(|r| r.position).collect::<Vec<_>>(), vec![e, f, g]);
    let batch = fx.j().read(Start::At(f), LIMITS).unwrap();
    assert_eq!(batch.records.iter().map(|r| r.position).collect::<Vec<_>>(), vec![f, g]);
    assert_eq!(fx.j().latest().unwrap().unwrap().position, g);
    fx.close();
}

/// A follower on the old journal ends when it closes or the process dies; a new follower started after the reopen
/// from the old one's last position continues into the new generation without a gap or a repeat.
#[test]
fn follower_across_reopen() {
    for kill in [false, true] {
        let mut fx = Fx::create(2);
        let a = fx.append(bytes(1, 100));
        let b = fx.append(bytes(2, 500_000));
        let mut fol = fx.j().follow(Start::Beginning);
        let got = fx.block(fol.next_batch()).unwrap().expect("a batch");
        let mut seen: Vec<Position> = got.records.iter().map(|r| r.position).collect();
        while seen.last() != Some(&b) {
            let got = fx.block(fol.next_batch()).unwrap().expect("a batch");
            seen.extend(got.records.iter().map(|r| r.position));
        }
        assert_eq!(seen, vec![a, b]);
        if kill {
            fx.kill();
        } else {
            fx.close();
        }
        assert!(fx.block(fol.next_batch()).unwrap().is_none(), "the old follower ends (kill: {kill})");
        let cursor = *seen.last().unwrap();
        drop(fol);

        fx.reopen();
        let c = fx.append(bytes(3, 510_000));
        let d = fx.append(bytes(4, 100));
        // R6: a clean close and reopen keep the generation; a kill starts the next one.
        assert_eq!(c.generation().get(), if kill { 2 } else { 1 });
        let mut fol = fx.j().follow(Start::After(cursor));
        let mut next: Vec<Position> = Vec::new();
        while next.last() != Some(&d) {
            let got = fx.block(fol.next_batch()).unwrap().expect("a batch");
            next.extend(got.records.iter().map(|r| r.position));
        }
        assert_eq!(next, vec![c, d], "kill: {kill}");
        drop(fol);
        fx.close();
    }
}
