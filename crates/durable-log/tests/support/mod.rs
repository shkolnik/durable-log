//! Shared support for the crash tests: deterministic records and the witness (spec 16; plan gate 3, unit B).
//!
//! The witness records, outside the journal, every acknowledged position, every completed barrier and every record
//! whose append failed after it may have been accepted. After a crash and reopen, `check` compares that record with
//! the frames found on disk.

// Each test binary that includes this module uses only part of it.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use durable_log::testing::{ScannedFrame, ScannedKind};
use durable_log::{Generation, Journal, Limits, Position, Start};
use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};

pub const KIB: usize = 1 << 10;
pub const MIB: usize = 1 << 20;
/// The size of every 50th record.
pub const LARGE: usize = 200 * KIB;

/// Deterministic record bytes for record `i` of a run: 0 to 4 KiB long, except every 50th (`i % 50 == 49`), which
/// is 200 KiB.
pub fn record(seed: u64, i: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(splitmix(seed ^ splitmix(i.wrapping_add(0x5eed))));
    let len = if i % 50 == 49 { LARGE } else { rng.random_range(0..=4 * KIB) };
    let mut out = vec![0u8; len];
    rng.fill_bytes(&mut out);
    out
}

fn splitmix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A position from its parts, through the public text form.
pub fn pos(generation: u64, seq: u64) -> Position {
    format!("g{generation}.{seq}").parse().expect("a valid position")
}

/// The seq of a position, from its public encoding.
pub fn seq_of(p: Position) -> u64 {
    u64::from_be_bytes(p.encode()[9..17].try_into().unwrap())
}

/// A generation, through the public position form.
pub fn generation(g: u64) -> Generation {
    pos(g, 0).generation()
}

fn frame_pos(f: &ScannedFrame) -> Position {
    pos(f.generation, f.seq)
}

/// Kinds that take a seq (spec 5.2).
fn has_seq(kind: ScannedKind) -> bool {
    matches!(kind, ScannedKind::Record | ScannedKind::ReapRef)
}

/// What a test driver saw happen, kept outside the journal.
#[derive(Default, Debug)]
pub struct Witness {
    /// Acknowledged positions and the record index each was acknowledged for.
    acked: BTreeMap<Position, u64>,
    /// Positions whose barrier (`wait_durable`) returned `Ok`.
    barriers: BTreeSet<Position>,
    /// Records whose append failed or was cancelled after it may have been accepted.
    inflight: BTreeSet<u64>,
    /// The highest position that survived an earlier checked reopen. Recovery certified everything up to it.
    survived: Option<Position>,
    /// The same position acknowledged for two different records.
    conflicts: Vec<String>,
}

impl Witness {
    pub fn new() -> Witness {
        Witness::default()
    }

    /// Record `i` was acknowledged at `p`.
    pub fn acked(&mut self, p: Position, i: u64) {
        if let Some(old) = self.acked.insert(p, i)
            && old != i
        {
            self.conflicts.push(format!("{p} was acknowledged for record {old} and again for record {i}"));
        }
    }

    /// A barrier on `p` returned `Ok`.
    pub fn barrier(&mut self, p: Position) {
        self.barriers.insert(p);
    }

    /// Record `i` failed or was cancelled after it may have been accepted: it may be present or absent.
    pub fn inflight(&mut self, i: u64) {
        self.inflight.insert(i);
    }

    pub fn acked_count(&self) -> usize {
        self.acked.len()
    }

    pub fn barrier_count(&self) -> usize {
        self.barriers.len()
    }

    pub fn max_acked(&self) -> Option<Position> {
        self.acked.keys().next_back().copied()
    }

    /// The spec 16 invariants after a reopen that started `new_generation`. `after` is every main frame found after
    /// the reopen (`testing::scan_main`); `durable_before` is the last durable position published before the crash.
    /// Call it before appending in the new generation.
    ///
    /// - every barrier-confirmed position, every position `<= durable_before` and every position that survived an
    ///   earlier checked reopen is present and byte-identical to `record(seed, i)`;
    /// - the acknowledged survivors of each generation are a prefix of its acknowledged positions, and the seq frames
    ///   are dense and in order;
    /// - an unacknowledged record is an in-flight one (each at most once); nothing else appears;
    /// - no acknowledged position names different bytes;
    /// - the new generation is higher than every generation seen before, and its `GenerationStart` is present.
    pub fn check(
        &self,
        seed: u64,
        after: &[ScannedFrame],
        durable_before: Option<Position>,
        new_generation: Generation,
    ) -> Result<(), String> {
        let mut problems = self.survivor_problems(seed, after, durable_before);
        let seen = self
            .acked
            .keys()
            .chain(&self.barriers)
            .chain(durable_before.iter())
            .chain(self.survived.iter())
            .map(|p| p.generation())
            .max();
        if let Some(g) = seen
            && g >= new_generation
        {
            problems.push(format!(
                "the new generation {} is not higher than generation {} seen before the crash",
                new_generation.get(),
                g.get()
            ));
        }
        for f in after.iter().filter(|f| f.generation > new_generation.get()) {
            problems.push(format!(
                "a {:?} frame at segment {} offset {} carries generation {}, above the new generation {}",
                f.kind,
                f.segment,
                f.offset,
                f.generation,
                new_generation.get()
            ));
        }
        if !after.iter().any(|f| f.kind == ScannedKind::GenerationStart && f.generation == new_generation.get()) {
            problems.push(format!("no GenerationStart frame for the new generation {}", new_generation.get()));
        }
        verdict(problems)
    }

    /// The parts of `check` that need no new generation: which records are present and what they hold. Usable on
    /// a scan taken before any reopen, for example after a process kill, which keeps every acknowledged write.
    pub fn check_survivors(
        &self,
        seed: u64,
        after: &[ScannedFrame],
        durable_before: Option<Position>,
    ) -> Result<(), String> {
        verdict(self.survivor_problems(seed, after, durable_before))
    }

    /// After a passing `check`: forget lost positions, turn in-flight records that survived into acknowledged ones,
    /// and remember that everything that survived is now certified (recovery synced it before the open returned).
    pub fn settle(&mut self, seed: u64, after: &[ScannedFrame]) {
        let found = self.classify(seed, after);
        self.acked.retain(|p, _| found.present.contains(p));
        for (p, i) in found.inflight_at {
            self.acked.insert(p, i);
        }
        self.inflight.clear();
        self.barriers.retain(|p| found.present.contains(p));
        self.survived = self.survived.max(self.acked.keys().next_back().copied());
    }

    fn survivor_problems(&self, seed: u64, after: &[ScannedFrame], durable_before: Option<Position>) -> Vec<String> {
        let mut problems = self.conflicts.clone();

        // Seq frames are dense and strictly increasing across segments and generations (spec 5.5: a new generation
        // continues at the last surviving seq + 1).
        let mut prev: Option<Position> = None;
        let mut prev_seq = 0u64;
        for f in after.iter().filter(|f| has_seq(f.kind)) {
            let p = frame_pos(f);
            if f.seq != prev_seq + 1 {
                problems.push(format!("seqs are not dense: {p} follows seq {prev_seq}"));
            }
            if let Some(q) = prev
                && p <= q
            {
                problems.push(format!("positions are not increasing: {p} follows {q}"));
            }
            prev = Some(p);
            prev_seq = f.seq;
        }

        let found = self.classify(seed, after);
        problems.extend(found.problems);

        // Certified records are present.
        let certified = [durable_before, self.barriers.last().copied(), self.survived].into_iter().flatten().max();
        for (&p, &i) in &self.acked {
            if found.present.contains(&p) {
                continue;
            }
            if self.barriers.contains(&p) {
                problems.push(format!("barrier-confirmed {p} (record {i}) is missing"));
            } else if Some(p) <= certified {
                problems.push(format!(
                    "{p} (record {i}) is missing but was certified durable (up to {})",
                    certified.map_or("none".into(), |c| c.to_string())
                ));
            }
        }

        // The acknowledged survivors of each generation are a prefix of its acknowledged positions.
        let mut by_gen: BTreeMap<Generation, Vec<Position>> = BTreeMap::new();
        for &p in self.acked.keys() {
            by_gen.entry(p.generation()).or_default().push(p);
        }
        for positions in by_gen.values() {
            let mut lost: Option<Position> = None;
            for &p in positions {
                if !found.present.contains(&p) {
                    lost.get_or_insert(p);
                } else if let Some(m) = lost {
                    problems.push(format!(
                        "the survivors are not a prefix of the acknowledged order: {p} survived but {m} was lost"
                    ));
                    break;
                }
            }
        }
        problems
    }

    /// Matches every seq frame in `after` with what the witness knows. `ReapRef` frames count as present; their
    /// bodies are checked once reapable records exist (gate 5).
    fn classify(&self, seed: u64, after: &[ScannedFrame]) -> Found {
        let mut found = Found::default();
        let mut used = BTreeSet::new();
        for f in after.iter().filter(|f| has_seq(f.kind)) {
            let p = frame_pos(f);
            found.present.insert(p);
            if f.kind != ScannedKind::Record {
                continue;
            }
            match self.acked.get(&p) {
                Some(&i) => {
                    let want = record(seed, i);
                    if f.payload != want {
                        let at = first_difference(&f.payload, &want);
                        found.problems.push(format!(
                            "{p} was acknowledged for record {i} but holds different bytes ({} bytes, want {}; first \
                             difference at byte {at})",
                            f.payload.len(),
                            want.len()
                        ));
                    }
                }
                None => {
                    let hit =
                        self.inflight.iter().copied().find(|i| !used.contains(i) && record(seed, *i) == f.payload);
                    match hit {
                        Some(i) => {
                            used.insert(i);
                            found.inflight_at.push((p, i));
                        }
                        None => found.problems.push(format!(
                            "{p} holds a record that was neither acknowledged there nor in flight ({} bytes)",
                            f.payload.len()
                        )),
                    }
                }
            }
        }
        found
    }
}

#[derive(Default)]
struct Found {
    present: BTreeSet<Position>,
    /// In-flight records found, with their positions.
    inflight_at: Vec<(Position, u64)>,
    problems: Vec<String>,
}

fn first_difference(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).position(|(x, y)| x != y).unwrap_or(a.len().min(b.len()))
}

fn verdict(problems: Vec<String>) -> Result<(), String> {
    if problems.is_empty() { Ok(()) } else { Err(problems.join("\n")) }
}

/// The witness rejects each kind of bad survivor set and accepts the good ones. These prove its teeth without a
/// journal.
mod witness_tests {
    use super::*;

    const SEED: u64 = 77;

    fn rec(g: u64, seq: u64, payload: Vec<u8>) -> ScannedFrame {
        ScannedFrame { segment: 1, offset: 64 + 8 * seq, kind: ScannedKind::Record, generation: g, seq, payload }
    }

    fn gen_start(g: u64) -> ScannedFrame {
        ScannedFrame {
            segment: 1,
            offset: 0,
            kind: ScannedKind::GenerationStart,
            generation: g,
            seq: 0,
            payload: vec![],
        }
    }

    /// Generation 1 with records `g1.1..=g1.n` acknowledged for indexes `0..n`.
    fn acked_g1(n: u64) -> Witness {
        let mut w = Witness::new();
        for seq in 1..=n {
            w.acked(pos(1, seq), seq - 1);
        }
        w
    }

    /// `GenerationStart` 1, the given generation 1 seqs holding their own records, then `GenerationStart` 2.
    fn frames(seqs: impl IntoIterator<Item = u64>) -> Vec<ScannedFrame> {
        let mut v = vec![gen_start(1)];
        v.extend(seqs.into_iter().map(|s| rec(1, s, record(SEED, s - 1))));
        v.push(gen_start(2));
        v
    }

    fn rejects(result: Result<(), String>, phrase: &str) {
        match result {
            Ok(()) => panic!("accepted; want a rejection mentioning {phrase:?}"),
            Err(msg) => assert!(msg.contains(phrase), "rejected, but not for {phrase:?}:\n{msg}"),
        }
    }

    #[test]
    fn record_is_deterministic_and_sized() {
        for i in 0..200 {
            let r = record(SEED, i);
            assert_eq!(r, record(SEED, i));
            if i % 50 == 49 {
                assert_eq!(r.len(), LARGE);
            } else {
                assert!(r.len() <= 4 * KIB, "record {i} is {} bytes", r.len());
            }
        }
        assert_ne!(record(1, 49), record(2, 49));
        assert_ne!(record(1, 49), record(1, 99));
        // Lengths cover the range, including small ones.
        assert!((0..2000).any(|i| record(SEED, i).len() < 64));
    }

    #[test]
    fn accepts_all_survivors() {
        let mut w = acked_g1(10);
        w.barrier(pos(1, 5));
        w.check(SEED, &frames(1..=10), Some(pos(1, 8)), generation(2)).unwrap();
    }

    #[test]
    fn accepts_a_lost_tail_above_certified() {
        let mut w = acked_g1(10);
        w.barrier(pos(1, 5));
        w.check(SEED, &frames(1..=8), Some(pos(1, 8)), generation(2)).unwrap();
        // With nothing certified, every acknowledged record may be lost.
        acked_g1(10).check(SEED, &frames([]), None, generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_missing_barrier_record() {
        let mut w = acked_g1(10);
        w.barrier(pos(1, 9));
        rejects(w.check(SEED, &frames(1..=8), Some(pos(1, 3)), generation(2)), "barrier-confirmed g1.9");
    }

    #[test]
    fn rejects_a_missing_record_below_durable() {
        let w = acked_g1(10);
        rejects(w.check(SEED, &frames(1..=8), Some(pos(1, 9)), generation(2)), "g1.9 (record 8) is missing");
    }

    #[test]
    fn a_barrier_certifies_every_earlier_position() {
        let mut w = acked_g1(10);
        w.barrier(pos(1, 9));
        // g1.9 survives, g1.8 does not: also a prefix break, but the barrier rule must fire on its own.
        let mut v = frames(1..=7);
        v.insert(8, rec(1, 9, record(SEED, 8)));
        rejects(w.check(SEED, &v, None, generation(2)), "g1.8 (record 7) is missing but was certified");
    }

    #[test]
    fn rejects_a_non_prefix_survivor_set() {
        let w = acked_g1(10);
        let v = frames((1..=4).chain(6..=10));
        let err = w.check(SEED, &v, None, generation(2)).unwrap_err();
        assert!(err.contains("not a prefix"), "{err}");
        assert!(err.contains("seqs are not dense"), "{err}");
    }

    #[test]
    fn rejects_a_changed_byte() {
        let w = acked_g1(10);
        // Pick a record with at least one byte.
        let seq = (1..=10).find(|s| !record(SEED, s - 1).is_empty()).unwrap();
        let mut v = frames(1..=10);
        let f = v.iter_mut().find(|f| f.kind == ScannedKind::Record && f.seq == seq).unwrap();
        let last = f.payload.len() - 1;
        f.payload[last] ^= 0x01;
        rejects(w.check(SEED, &v, None, generation(2)), &format!("g1.{seq} was acknowledged for record"));
    }

    #[test]
    fn rejects_a_changed_length() {
        let w = acked_g1(10);
        let mut v = frames(1..=10);
        v[3].payload.push(0);
        rejects(w.check(SEED, &v, None, generation(2)), "holds different bytes");
    }

    #[test]
    fn rejects_a_generation_that_is_not_higher() {
        let w = acked_g1(3);
        let mut v = frames(1..=3);
        v.push(gen_start(1));
        rejects(w.check(SEED, &v, None, generation(1)), "is not higher than generation 1");
        // A durable position from generation 2 also counts as seen.
        let w = acked_g1(3);
        rejects(w.check(SEED, &frames(1..=3), Some(pos(2, 3)), generation(2)), "is not higher than generation 2");
    }

    #[test]
    fn rejects_a_frame_above_the_new_generation() {
        let w = acked_g1(3);
        let mut v = frames(1..=3);
        v.push(gen_start(3));
        rejects(w.check(SEED, &v, None, generation(2)), "above the new generation 2");
    }

    #[test]
    fn rejects_a_missing_generation_start() {
        let w = acked_g1(3);
        let mut v = frames(1..=3);
        v.pop();
        rejects(w.check(SEED, &v, None, generation(2)), "no GenerationStart frame for the new generation 2");
    }

    #[test]
    fn accepts_inflight_present_and_absent() {
        let mut w = acked_g1(5);
        w.inflight(5);
        w.inflight(6);
        // Absent.
        w.check(SEED, &frames(1..=5), Some(pos(1, 5)), generation(2)).unwrap();
        // One present.
        w.check(SEED, &frames(1..=6), Some(pos(1, 5)), generation(2)).unwrap();
        // Both present, in either order.
        w.check(SEED, &frames(1..=7), Some(pos(1, 5)), generation(2)).unwrap();
        let mut v = frames(1..=5);
        v.insert(6, rec(1, 6, record(SEED, 6)));
        v.insert(7, rec(1, 7, record(SEED, 5)));
        w.check(SEED, &v, Some(pos(1, 5)), generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_record_that_was_never_appended() {
        let mut w = acked_g1(5);
        w.inflight(5);
        let mut v = frames(1..=5);
        v.insert(6, rec(1, 6, b"a stranger".to_vec()));
        rejects(w.check(SEED, &v, None, generation(2)), "g1.6 holds a record that was neither acknowledged");
    }

    #[test]
    fn rejects_an_inflight_record_twice() {
        let mut w = acked_g1(5);
        w.inflight(5);
        let mut v = frames(1..=6);
        v.insert(7, rec(1, 7, record(SEED, 5)));
        rejects(w.check(SEED, &v, None, generation(2)), "g1.7 holds a record that was neither acknowledged");
    }

    #[test]
    fn rejects_a_repeated_position() {
        let w = acked_g1(5);
        let mut v = frames(1..=5);
        v.insert(6, rec(1, 5, record(SEED, 4)));
        rejects(w.check(SEED, &v, None, generation(2)), "positions are not increasing: g1.5 follows g1.5");
    }

    #[test]
    fn rejects_a_position_acknowledged_twice() {
        let mut w = acked_g1(5);
        w.acked(pos(1, 3), 9);
        rejects(w.check(SEED, &frames(1..=5), None, generation(2)), "g1.3 was acknowledged for record 2 and again");
    }

    #[test]
    fn settle_carries_survivors_across_generations() {
        // Generation 1: ten acknowledged, record 10 in flight; g1.9 and g1.10 are lost, the in-flight one too.
        let mut w = acked_g1(10);
        w.inflight(10);
        let after1 = frames(1..=8);
        w.check(SEED, &after1, None, generation(2)).unwrap();
        w.settle(SEED, &after1);
        assert_eq!(w.max_acked(), Some(pos(1, 8)));

        // Generation 2 continues at seq 9; record 23 is in flight and survives at g2.12.
        for (seq, i) in [(9, 20), (10, 21), (11, 22)] {
            w.acked(pos(2, seq), i);
        }
        w.inflight(23);
        let mut after2 = frames(1..=8);
        for (seq, i) in [(9, 20), (10, 21), (11, 22), (12, 23)] {
            after2.push(rec(2, seq, record(SEED, i)));
        }
        after2.push(gen_start(3));
        w.check(SEED, &after2, None, generation(3)).unwrap();

        // Records that survived the first reopen are certified now: losing one later is a failure.
        let mut lost_old = after2.clone();
        lost_old.retain(|f| !(f.generation == 1 && f.seq == 8));
        rejects(w.check(SEED, &lost_old, None, generation(3)), "g1.8 (record 7) is missing but was certified");

        // After settling, the in-flight survivor is acknowledged at its position.
        w.settle(SEED, &after2);
        assert_eq!(w.max_acked(), Some(pos(2, 12)));
        let mut changed = after2.clone();
        let f = changed.iter_mut().find(|f| f.generation == 2 && f.seq == 12).unwrap();
        f.payload = record(SEED, 99);
        rejects(w.check(SEED, &changed, None, generation(3)), "g2.12 was acknowledged for record 23");
    }

    #[test]
    fn helpers_round_trip() {
        assert_eq!(seq_of(pos(3, 41)), 41);
        assert_eq!(pos(3, 41).generation(), generation(3));
        assert_eq!(generation(3).get(), 3);
    }
}

/// Reads every record back through `Journal::read` from `Beginning` and compares it with the `Record` frames of a
/// scan of the same journal (`after`): the same positions, in order, with the same bytes (plan gate 5, unit 0).
pub fn read_back(journal: &Journal, after: &[ScannedFrame]) -> Result<(), String> {
    let expected: Vec<(Position, &[u8])> =
        after.iter().filter(|f| f.kind == ScannedKind::Record).map(|f| (frame_pos(f), f.payload.as_slice())).collect();
    let limits = Limits { max_records: 97, max_bytes: 3 * MIB };
    let mut got = Vec::new();
    let mut start = Start::Beginning;
    loop {
        let batch = journal.read(start, limits).map_err(|e| format!("read back from {start:?}: {e}"))?;
        if batch.records.is_empty() {
            break;
        }
        start = batch.next;
        got.extend(batch.records);
    }
    let mut problems = Vec::new();
    if got.len() != expected.len() {
        problems.push(format!("read back {} records, the scan found {}", got.len(), expected.len()));
    }
    for (r, (p, bytes)) in got.iter().zip(&expected) {
        if r.position != *p {
            problems.push(format!("read back {} where the scan has {p}", r.position));
            break;
        }
        if r.bytes != *bytes {
            problems.push(format!("{p} reads back different bytes from offset {}", first_difference(&r.bytes, bytes)));
        }
    }
    verdict(problems)
}
