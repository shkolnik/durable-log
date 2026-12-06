//! Shared support for the crash tests: deterministic records and the witness (spec 16; plan gate 3, unit B).
//!
//! The witness records, outside the journal, every acknowledged position, every completed barrier and every record
//! whose append failed after it may have been accepted. After a crash and reopen, `check` compares that record with
//! the frames and reap bodies found on disk.
//!
//! `DLOG_REAPABLE=1` makes about one record in three reapable (plan gate 5, unit B); the drivers then set a TTL.

// Each test binary that includes this module uses only part of it.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use durable_log::testing::{ReapBody, ScannedFrame, ScannedKind, reap_bodies, scan_main};
use durable_log::{Class, Generation, Journal, Limits, Position, Start, Storage};
use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};

pub const KIB: usize = 1 << 10;
pub const MIB: usize = 1 << 20;
/// The size of every 50th record.
pub const LARGE: usize = 200 * KIB;
/// The size of every 150th record: more than a 256 KiB reap segment holds, so a reapable one gets a dedicated
/// segment.
pub const HUGE: usize = 300 * KIB;

/// Deterministic record bytes for record `i` of a run: 0 to 4 KiB long, except every 50th (`i % 50 == 49`), which
/// is 200 KiB, or 300 KiB for every 150th (`i % 150 == 149`).
pub fn record(seed: u64, i: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(splitmix(seed ^ splitmix(i.wrapping_add(0x5eed))));
    let len = match i {
        _ if i % 150 == 149 => HUGE,
        _ if i % 50 == 49 => LARGE,
        _ => rng.random_range(0..=4 * KIB),
    };
    let mut out = vec![0u8; len];
    rng.fill_bytes(&mut out);
    out
}

/// `DLOG_REAPABLE=1`: the drivers append some records as reapable.
pub fn reapable_mode() -> bool {
    std::env::var("DLOG_REAPABLE").as_deref() == Ok("1")
}

/// The class of record `i`: reapable for about one record in three under `DLOG_REAPABLE=1`, else durable.
pub fn class_of(seed: u64, i: u64) -> Class {
    if reapable_mode() && splitmix(seed ^ splitmix(i ^ 0x7265_6170)).is_multiple_of(3) {
        Class::Reapable
    } else {
        Class::Durable
    }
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

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// A `ReapRef` frame's payload.
#[derive(Clone, Copy, Debug)]
pub struct RefFields {
    pub reap_id: u64,
    pub len: u32,
    pub expiry: i64,
}

pub fn ref_fields(f: &ScannedFrame) -> RefFields {
    RefFields {
        reap_id: u64_at(&f.payload, 0),
        len: u32::from_le_bytes(f.payload[16..20].try_into().unwrap()),
        expiry: u64_at(&f.payload, 20) as i64,
    }
}

/// What a test reads from a journal directory: every main frame (`testing::scan_main`) and every valid reap body
/// (`testing::reap_bodies`).
#[derive(Clone, Debug, Default)]
pub struct Scan {
    pub frames: Vec<ScannedFrame>,
    pub bodies: Vec<ReapBody>,
}

impl Scan {
    /// Bodies first: a running reaper syncs its `Reaped` frame before it unlinks, so a body found missing here is
    /// covered by a frame the main scan that follows will see.
    pub fn of(storage: &dyn Storage, dir: &Path) -> std::io::Result<Scan> {
        let bodies = reap_bodies(storage, dir)?;
        Ok(Scan { frames: scan_main(storage, dir)?, bodies })
    }

    /// Frames only, no reap bodies.
    pub fn frames(frames: Vec<ScannedFrame>) -> Scan {
        Scan { frames, bodies: Vec::new() }
    }

    /// The highest `reaped_through` any `Reaped`, `Checkpoint` or `GenerationStart` frame names.
    pub fn reaped_through(&self) -> u64 {
        self.frames
            .iter()
            .filter_map(|f| {
                let at = match f.kind {
                    ScannedKind::Reaped => 0,
                    ScannedKind::Checkpoint => 32,
                    ScannedKind::GenerationStart => 64,
                    _ => return None,
                };
                // Hand-made frames in the witness tests may carry no payload.
                f.payload.get(at..at + 8).map(|b| u64::from_le_bytes(b.try_into().unwrap()))
            })
            .max()
            .unwrap_or(0)
    }

    /// The body a `ReapRef` frame names, if its reap segment still holds it.
    pub fn body(&self, f: &ScannedFrame) -> Option<&[u8]> {
        let r = ref_fields(f);
        self.bodies
            .iter()
            .find(|(id, g, s, b)| *id == r.reap_id && *g == f.generation && *s == f.seq && b.len() == r.len as usize)
            .map(|(_, _, _, b)| b.as_slice())
    }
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

    /// The spec 16 invariants after a reopen that started `new_generation`. `after` is what the reopen left on disk
    /// (main frames and reap bodies); `durable_before` is the last durable position published before the crash.
    /// Call it before appending in the new generation.
    ///
    /// - every barrier-confirmed position, every position `<= durable_before` and every position that survived an
    ///   earlier checked reopen is present and byte-identical to `record(seed, i)`;
    /// - the acknowledged survivors of each generation are a prefix of its acknowledged positions, and the seq frames
    ///   are dense and in order;
    /// - an unacknowledged record is an in-flight one (each at most once); nothing else appears;
    /// - no acknowledged position names different bytes; a `ReapRef`'s bytes are its reap body, which must exist
    ///   unless a `Reaped` frame (or the state in a `Checkpoint` or `GenerationStart`) covers its segment;
    /// - the new generation is higher than every generation seen before, and its `GenerationStart` is present.
    pub fn check(
        &self,
        seed: u64,
        after: &Scan,
        durable_before: Option<Position>,
        new_generation: Generation,
    ) -> Result<(), String> {
        let mut problems = self.survivor_problems(seed, after, durable_before);
        let after = &after.frames;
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
    pub fn check_survivors(&self, seed: u64, after: &Scan, durable_before: Option<Position>) -> Result<(), String> {
        verdict(self.survivor_problems(seed, after, durable_before))
    }

    /// After a passing `check`: forget lost positions, turn in-flight records that survived into acknowledged ones,
    /// and remember that everything that survived is now certified (recovery synced it before the open returned).
    pub fn settle(&mut self, seed: u64, after: &Scan) {
        let found = self.classify(seed, after);
        self.acked.retain(|p, _| found.present.contains(p));
        for (p, i) in found.inflight_at {
            self.acked.insert(p, i);
        }
        self.inflight.clear();
        self.barriers.retain(|p| found.present.contains(p));
        self.survived = self.survived.max(self.acked.keys().next_back().copied());
    }

    fn survivor_problems(&self, seed: u64, scan: &Scan, durable_before: Option<Position>) -> Vec<String> {
        let mut problems = self.conflicts.clone();
        let after = &scan.frames;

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

        let found = self.classify(seed, scan);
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

    /// Matches every seq frame in `after` with what the witness knows. A `ReapRef` holds the bytes of the reap body
    /// it names. A body whose segment is reaped is gone: its record counts as present with unknown bytes.
    fn classify(&self, seed: u64, scan: &Scan) -> Found {
        let mut found = Found::default();
        let mut used = BTreeSet::new();
        let reaped_through = scan.reaped_through();
        let mut reaped_unknown = Vec::new();
        for f in scan.frames.iter().filter(|f| has_seq(f.kind)) {
            let p = frame_pos(f);
            found.present.insert(p);
            let payload: &[u8] = match f.kind {
                ScannedKind::ReapRef => match scan.body(f) {
                    Some(body) => body,
                    None if ref_fields(f).reap_id <= reaped_through => {
                        // Reaped: only its presence can be checked. An unacknowledged one is some in-flight record,
                        // matched after every record whose bytes are known.
                        if !self.acked.contains_key(&p) {
                            reaped_unknown.push(p);
                        }
                        continue;
                    }
                    None => {
                        found.problems.push(format!(
                            "{p} is a ReapRef without its body in reap segment {}, which no Reaped frame covers \
                             (reaped through {reaped_through})",
                            ref_fields(f).reap_id
                        ));
                        continue;
                    }
                },
                _ => &f.payload,
            };
            match self.acked.get(&p) {
                Some(&i) => {
                    let want = record(seed, i);
                    if payload != want {
                        let at = first_difference(payload, &want);
                        found.problems.push(format!(
                            "{p} was acknowledged for record {i} but holds different bytes ({} bytes, want {}; first \
                             difference at byte {at})",
                            payload.len(),
                            want.len()
                        ));
                    }
                }
                None => {
                    let hit = self.inflight.iter().copied().find(|i| !used.contains(i) && record(seed, *i) == payload);
                    match hit {
                        Some(i) => {
                            used.insert(i);
                            found.inflight_at.push((p, i));
                        }
                        None => found.problems.push(format!(
                            "{p} holds a record that was neither acknowledged there nor in flight ({} bytes)",
                            payload.len()
                        )),
                    }
                }
            }
        }
        for p in reaped_unknown {
            match self.inflight.iter().copied().find(|i| !used.contains(i)) {
                Some(i) => {
                    used.insert(i);
                    found.inflight_at.push((p, i));
                }
                None => {
                    found.problems.push(format!("{p} is a reaped record that was neither acknowledged nor in flight"))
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

    /// `frames(seqs)` with no reap bodies.
    fn sf(seqs: impl IntoIterator<Item = u64>) -> Scan {
        Scan::frames(frames(seqs))
    }

    fn rejects(result: Result<(), String>, phrase: &str) {
        match result {
            Ok(()) => panic!("accepted; want a rejection mentioning {phrase:?}"),
            Err(msg) => assert!(msg.contains(phrase), "rejected, but not for {phrase:?}:\n{msg}"),
        }
    }

    /// A `ReapRef` for g1.`seq` naming reap segment `reap_id`, with a body of `len` bytes.
    fn reap_ref(seq: u64, reap_id: u64, len: usize) -> ScannedFrame {
        let mut payload = Vec::new();
        payload.extend_from_slice(&reap_id.to_le_bytes());
        payload.extend_from_slice(&64u64.to_le_bytes());
        payload.extend_from_slice(&(len as u32).to_le_bytes());
        payload.extend_from_slice(&i64::MAX.to_le_bytes());
        ScannedFrame { segment: 1, offset: 64 + 8 * seq, kind: ScannedKind::ReapRef, generation: 1, seq, payload }
    }

    fn reaped(through: u64) -> ScannedFrame {
        let mut payload = through.to_le_bytes().to_vec();
        payload.extend_from_slice(&[0u8; 8]);
        ScannedFrame { segment: 1, offset: 0, kind: ScannedKind::Reaped, generation: 1, seq: 0, payload }
    }

    /// Records 1..=5, g1.3 reapable in reap segment 2 with its body (or without it when `body` is false).
    fn reap_scan(body: bool) -> Scan {
        let mut frames = frames(1..=5);
        let want = record(SEED, 2);
        frames[3] = reap_ref(3, 2, want.len());
        let bodies = if body { vec![(2, 1, 3, want)] } else { Vec::new() };
        Scan { frames, bodies }
    }

    #[test]
    fn accepts_a_reapable_record_with_its_body() {
        acked_g1(5).check(SEED, &reap_scan(true), None, generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_reapref_without_its_body() {
        rejects(acked_g1(5).check(SEED, &reap_scan(false), None, generation(2)), "g1.3 is a ReapRef without its body");
    }

    #[test]
    fn rejects_a_changed_reap_body() {
        let mut scan = reap_scan(true);
        let last = scan.bodies[0].3.len() - 1;
        scan.bodies[0].3[last] ^= 1;
        // A body of the wrong length is not the one the `ReapRef` names; a changed byte is different bytes.
        rejects(acked_g1(5).check(SEED, &scan, None, generation(2)), "g1.3 was acknowledged for record 2");
    }

    #[test]
    fn accepts_a_reaped_body_and_rejects_an_unknown_one() {
        let mut scan = reap_scan(false);
        scan.frames.insert(6, reaped(2));
        acked_g1(5).check(SEED, &scan, None, generation(2)).unwrap();
        // Reaped, but never acknowledged or in flight.
        let mut w = acked_g1(5);
        w.acked.remove(&pos(1, 3));
        rejects(w.check(SEED, &scan, None, generation(2)), "g1.3 is a reaped record that was neither acknowledged");
        // In flight: accepted. A later record with known bytes keeps its own in-flight match (record 3 at g1.4),
        // and the reaped one takes another.
        w.acked.remove(&pos(1, 4));
        w.inflight(3);
        w.inflight(5);
        w.check(SEED, &scan, None, generation(2)).unwrap();
    }

    #[test]
    fn record_is_deterministic_and_sized() {
        for i in 0..200 {
            let r = record(SEED, i);
            assert_eq!(r, record(SEED, i));
            if i % 150 == 149 {
                assert_eq!(r.len(), HUGE);
            } else if i % 50 == 49 {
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
        w.check(SEED, &sf(1..=10), Some(pos(1, 8)), generation(2)).unwrap();
    }

    #[test]
    fn accepts_a_lost_tail_above_certified() {
        let mut w = acked_g1(10);
        w.barrier(pos(1, 5));
        w.check(SEED, &sf(1..=8), Some(pos(1, 8)), generation(2)).unwrap();
        // With nothing certified, every acknowledged record may be lost.
        acked_g1(10).check(SEED, &sf([]), None, generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_missing_barrier_record() {
        let mut w = acked_g1(10);
        w.barrier(pos(1, 9));
        rejects(w.check(SEED, &sf(1..=8), Some(pos(1, 3)), generation(2)), "barrier-confirmed g1.9");
    }

    #[test]
    fn rejects_a_missing_record_below_durable() {
        let w = acked_g1(10);
        rejects(w.check(SEED, &sf(1..=8), Some(pos(1, 9)), generation(2)), "g1.9 (record 8) is missing");
    }

    #[test]
    fn a_barrier_certifies_every_earlier_position() {
        let mut w = acked_g1(10);
        w.barrier(pos(1, 9));
        // g1.9 survives, g1.8 does not: also a prefix break, but the barrier rule must fire on its own.
        let mut v = frames(1..=7);
        v.insert(8, rec(1, 9, record(SEED, 8)));
        rejects(
            w.check(SEED, &Scan::frames(v.clone()), None, generation(2)),
            "g1.8 (record 7) is missing but was certified",
        );
    }

    #[test]
    fn rejects_a_non_prefix_survivor_set() {
        let w = acked_g1(10);
        let v = frames((1..=4).chain(6..=10));
        let err = w.check(SEED, &Scan::frames(v.clone()), None, generation(2)).unwrap_err();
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
        rejects(
            w.check(SEED, &Scan::frames(v.clone()), None, generation(2)),
            &format!("g1.{seq} was acknowledged for record"),
        );
    }

    #[test]
    fn rejects_a_changed_length() {
        let w = acked_g1(10);
        let mut v = frames(1..=10);
        v[3].payload.push(0);
        rejects(w.check(SEED, &Scan::frames(v.clone()), None, generation(2)), "holds different bytes");
    }

    #[test]
    fn rejects_a_generation_that_is_not_higher() {
        let w = acked_g1(3);
        let mut v = frames(1..=3);
        v.push(gen_start(1));
        rejects(w.check(SEED, &Scan::frames(v.clone()), None, generation(1)), "is not higher than generation 1");
        // A durable position from generation 2 also counts as seen.
        let w = acked_g1(3);
        rejects(w.check(SEED, &sf(1..=3), Some(pos(2, 3)), generation(2)), "is not higher than generation 2");
    }

    #[test]
    fn rejects_a_frame_above_the_new_generation() {
        let w = acked_g1(3);
        let mut v = frames(1..=3);
        v.push(gen_start(3));
        rejects(w.check(SEED, &Scan::frames(v.clone()), None, generation(2)), "above the new generation 2");
    }

    #[test]
    fn rejects_a_missing_generation_start() {
        let w = acked_g1(3);
        let mut v = frames(1..=3);
        v.pop();
        rejects(
            w.check(SEED, &Scan::frames(v.clone()), None, generation(2)),
            "no GenerationStart frame for the new generation 2",
        );
    }

    #[test]
    fn accepts_inflight_present_and_absent() {
        let mut w = acked_g1(5);
        w.inflight(5);
        w.inflight(6);
        // Absent.
        w.check(SEED, &sf(1..=5), Some(pos(1, 5)), generation(2)).unwrap();
        // One present.
        w.check(SEED, &sf(1..=6), Some(pos(1, 5)), generation(2)).unwrap();
        // Both present, in either order.
        w.check(SEED, &sf(1..=7), Some(pos(1, 5)), generation(2)).unwrap();
        let mut v = frames(1..=5);
        v.insert(6, rec(1, 6, record(SEED, 6)));
        v.insert(7, rec(1, 7, record(SEED, 5)));
        w.check(SEED, &Scan::frames(v.clone()), Some(pos(1, 5)), generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_record_that_was_never_appended() {
        let mut w = acked_g1(5);
        w.inflight(5);
        let mut v = frames(1..=5);
        v.insert(6, rec(1, 6, b"a stranger".to_vec()));
        rejects(
            w.check(SEED, &Scan::frames(v.clone()), None, generation(2)),
            "g1.6 holds a record that was neither acknowledged",
        );
    }

    #[test]
    fn rejects_an_inflight_record_twice() {
        let mut w = acked_g1(5);
        w.inflight(5);
        let mut v = frames(1..=6);
        v.insert(7, rec(1, 7, record(SEED, 5)));
        rejects(
            w.check(SEED, &Scan::frames(v.clone()), None, generation(2)),
            "g1.7 holds a record that was neither acknowledged",
        );
    }

    #[test]
    fn rejects_a_repeated_position() {
        let w = acked_g1(5);
        let mut v = frames(1..=5);
        v.insert(6, rec(1, 5, record(SEED, 4)));
        rejects(
            w.check(SEED, &Scan::frames(v.clone()), None, generation(2)),
            "positions are not increasing: g1.5 follows g1.5",
        );
    }

    #[test]
    fn rejects_a_position_acknowledged_twice() {
        let mut w = acked_g1(5);
        w.acked(pos(1, 3), 9);
        rejects(w.check(SEED, &sf(1..=5), None, generation(2)), "g1.3 was acknowledged for record 2 and again");
    }

    #[test]
    fn settle_carries_survivors_across_generations() {
        // Generation 1: ten acknowledged, record 10 in flight; g1.9 and g1.10 are lost, the in-flight one too.
        let mut w = acked_g1(10);
        w.inflight(10);
        let after1 = frames(1..=8);
        w.check(SEED, &Scan::frames(after1.clone()), None, generation(2)).unwrap();
        w.settle(SEED, &Scan::frames(after1.clone()));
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
        w.check(SEED, &Scan::frames(after2.clone()), None, generation(3)).unwrap();

        // Records that survived the first reopen are certified now: losing one later is a failure.
        let mut lost_old = after2.clone();
        lost_old.retain(|f| !(f.generation == 1 && f.seq == 8));
        rejects(
            w.check(SEED, &Scan::frames(lost_old.clone()), None, generation(3)),
            "g1.8 (record 7) is missing but was certified",
        );

        // After settling, the in-flight survivor is acknowledged at its position.
        w.settle(SEED, &Scan::frames(after2.clone()));
        assert_eq!(w.max_acked(), Some(pos(2, 12)));
        let mut changed = after2.clone();
        let f = changed.iter_mut().find(|f| f.generation == 2 && f.seq == 12).unwrap();
        f.payload = record(SEED, 99);
        rejects(
            w.check(SEED, &Scan::frames(changed.clone()), None, generation(3)),
            "g2.12 was acknowledged for record 23",
        );
    }

    #[test]
    fn helpers_round_trip() {
        assert_eq!(seq_of(pos(3, 41)), 41);
        assert_eq!(pos(3, 41).generation(), generation(3));
        assert_eq!(generation(3).get(), 3);
    }
}

/// Reads every record back through `Journal::read` from `Beginning` and compares it with a scan of the same journal
/// (`after`): the same positions, in order, with the same bytes and class (plan gate 5, units 0 and B). The only
/// gaps are reapable records that are expired at `now` (journal time, which in the drivers is the test clock or far
/// from any expiry) or whose segment is reaped; those must be gaps.
pub fn read_back(journal: &Journal, after: &Scan, now: i64) -> Result<(), String> {
    let mut problems = Vec::new();
    let reaped_through = after.reaped_through();
    let mut expected: Vec<(Position, Class, &[u8])> = Vec::new();
    for f in after.frames.iter().filter(|f| has_seq(f.kind)) {
        let p = frame_pos(f);
        if f.kind == ScannedKind::Record {
            expected.push((p, Class::Durable, &f.payload));
            continue;
        }
        let r = ref_fields(f);
        if r.expiry <= now || r.reap_id <= reaped_through {
            continue;
        }
        match after.body(f) {
            Some(body) => expected.push((p, Class::Reapable, body)),
            None => problems.push(format!("{p} is a live ReapRef without its body in reap segment {}", r.reap_id)),
        }
    }
    let limits = Limits { max_records: 97, max_bytes: 3 * MIB };
    let mut got = Vec::new();
    let mut start = Start::Beginning;
    loop {
        let batch = journal.read(start, limits).map_err(|e| format!("read back from {start:?}: {e}"))?;
        // A batch of skipped records is empty but moves `next`; the end is an empty batch that does not.
        if batch.records.is_empty() && batch.next == start {
            break;
        }
        start = batch.next;
        got.extend(batch.records);
    }
    if got.len() != expected.len() {
        problems.push(format!("read back {} records, the scan found {}", got.len(), expected.len()));
    }
    for (r, (p, class, bytes)) in got.iter().zip(&expected) {
        if r.position != *p {
            problems.push(format!("read back {} where the scan has {p}", r.position));
            break;
        }
        if r.class != *class {
            problems.push(format!("{p} reads back as {:?}, the scan has {class:?}", r.class));
        }
        if r.bytes != *bytes {
            problems.push(format!("{p} reads back different bytes from offset {}", first_difference(&r.bytes, bytes)));
        }
    }
    verdict(problems)
}
