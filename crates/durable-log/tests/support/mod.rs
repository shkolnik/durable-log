//! Shared support for the crash tests: deterministic records and the witness (spec 16; plan gate 3, unit B; v0.2
//! gate 2, unit F).
//!
//! The witness records, outside the journal, every acknowledged position, every withdrawn position, every completed
//! barrier and every record whose append failed after it may have been accepted. After a stop and reopen,
//! `check_open` compares that record with the frames and reap bodies found on disk, and the generation the open
//! reported with the kind of open it was. `tail_is_zero` checks the tail invariant on a disk snapshot.
//!
//! `DLOG_REAPABLE=1` makes about one record in three reapable (plan gate 5, unit B); the drivers then set a TTL.

// Each test binary that includes this module uses only part of it.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use durable_log::testing::{ReapBody, ScannedFrame, ScannedKind, reap_bodies, scan_main};
use durable_log::{Class, Clock, Error, Generation, Journal, Limits, OpenMode, Position, Start, Storage, TestClock};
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

/// Kinds that hold a record (spec 5.2).
fn has_seq(kind: ScannedKind) -> bool {
    matches!(kind, ScannedKind::Record | ScannedKind::ReapRef)
}

/// Kinds that take a seq: the records and the `Withdrawn` frame, which holds a burned position (spec 5.2, R9).
fn takes_seq(kind: ScannedKind) -> bool {
    has_seq(kind) || kind == ScannedKind::Withdrawn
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
    /// In-flight records whose observer was set to panic: each may have left a `Withdrawn` frame instead.
    may_withdraw: BTreeSet<u64>,
    /// Positions refused with `ObserverPanicked` (spec 6.2, R9), with the record index whose observer panicked.
    /// Each is burned: a `Withdrawn` frame holds it and no record may ever take it.
    withdrawn: BTreeMap<Position, u64>,
    /// Positions a checked reopen found lost, with the record index each was issued for. None may be issued again
    /// (spec 5.5): a later acknowledgement there is a conflict.
    lost: BTreeMap<Position, u64>,
    /// The highest position that survived an earlier checked reopen. Recovery certified everything up to it.
    survived: Option<Position>,
    /// The generation of the last open the driver reported (`opened`).
    generation: Option<Generation>,
    /// One position given to two records, in any of the ways `acked` and `withdrawn` detect; and trim answers that
    /// contradict what the witness saw (`trim_returned`).
    conflicts: Vec<String>,
    /// Every trim call, in call order (R10).
    trims: Vec<TrimCall>,
    /// The test clock, if the driver gave it (`use_clock`).
    clock: Option<WallClock>,
    /// With a clock: the test clock's wall time when each record index was acknowledged, withdrawn or found in
    /// flight. The drivers move the clock only with nothing in flight, so it is the time the record was written.
    times: BTreeMap<u64, i64>,
}

/// The test clock, for the witness. A wrapper only so `Witness` stays `Debug`.
#[derive(Clone)]
struct WallClock(Arc<TestClock>);

impl std::fmt::Debug for WallClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WallClock({})", self.0.wall_nanos())
    }
}

/// What a trim call asked for (R10, spec 10).
#[derive(Clone, Copy, Debug)]
pub enum TrimTarget {
    /// `trim_before(p)`: only positions below `p` can go.
    Before(Position),
    /// `trim_older_than(age)`: with the test clock (`Witness::use_clock`), only records written at least `age`
    /// before the call can go; without it, any record issued before the call.
    OlderThan(Duration),
}

/// One trim call the witness saw.
#[derive(Clone, Copy, Debug)]
struct TrimCall {
    target: TrimTarget,
    /// The highest position issued when the call was made. A trim drops only segments below the active one, so no
    /// position issued later can go. The drivers make no append while a trim runs.
    issued: Option<Position>,
    /// For `Before`: whether the target is at or below the next seq to be issued, so `UnknownPosition` is wrong.
    known: bool,
    /// The test clock's wall time when the call was made, if the witness has the clock.
    at: Option<i64>,
    /// `Some(first_kept)` when the call returned `Ok`: it completed, and its unlinks are durable.
    returned: Option<Option<Position>>,
}

impl TrimCall {
    /// Whether this call could have dropped `p`, written at `written` (test clock wall time, if known).
    ///
    /// A call may drop what its target allows: below a `trim_before` target; for `trim_older_than(age)`, segment `k`
    /// goes only when segment `k + 1` was activated at least `age` before the call (spec 10), after every record in
    /// `k` was written. In the drivers journal time is the test clock's wall time (the clock never goes back, so no
    /// reading is ahead of it), so a record written less than `age` before the call stays. A completed call also
    /// left everything from the `first_kept` it returned on: only what lies below it can be gone. A position below
    /// it that this call's target does not allow is covered by the earlier call that dropped it.
    fn may_drop(&self, p: Position, written: Option<i64>) -> bool {
        if let Some(first_kept) = self.returned
            && Some(p) >= first_kept
        {
            return false;
        }
        Some(p) <= self.issued
            && match self.target {
                TrimTarget::Before(t) => p < t,
                TrimTarget::OlderThan(age) => match (self.at, written) {
                    (Some(at), Some(w)) => {
                        w <= at.saturating_sub(i64::try_from(age.as_nanos()).unwrap_or(i64::MAX))
                    }
                    _ => true,
                },
            }
    }
}

/// The index of a trim call, from `Witness::trim_called`.
#[derive(Clone, Copy, Debug)]
pub struct TrimId(usize);

impl Witness {
    pub fn new() -> Witness {
        Witness::default()
    }

    /// Record `i` was acknowledged at `p`.
    pub fn acked(&mut self, p: Position, i: u64) {
        self.note_time(i);
        if let Some(old) = self.acked.insert(p, i)
            && old != i
        {
            self.conflicts.push(format!("{p} was acknowledged for record {old} and again for record {i}"));
        }
        if let Some(&k) = self.withdrawn.get(&p) {
            self.conflicts.push(format!("{p} was withdrawn for record {k} and acknowledged for record {i}"));
        }
        if let Some(&k) = self.lost.get(&p) {
            self.conflicts.push(format!("{p} was lost in a crash (record {k}) and acknowledged again for record {i}"));
        }
    }

    /// The observer of record `i` panicked at `p`: the append returned `ObserverPanicked { position: p }`.
    pub fn withdrawn(&mut self, p: Position, i: u64) {
        self.note_time(i);
        if let Some(old) = self.withdrawn.insert(p, i)
            && old != i
        {
            self.conflicts.push(format!("{p} was withdrawn for record {old} and again for record {i}"));
        }
        if let Some(&k) = self.acked.get(&p) {
            self.conflicts.push(format!("{p} was acknowledged for record {k} and withdrawn for record {i}"));
        }
        if let Some(&k) = self.lost.get(&p) {
            self.conflicts.push(format!("{p} was lost in a crash (record {k}) and withdrawn again for record {i}"));
        }
    }

    /// A barrier on `p` returned `Ok`.
    pub fn barrier(&mut self, p: Position) {
        self.barriers.insert(p);
    }

    /// A trim call was made with `target`. Call it before the call starts, with no append in flight. Records below
    /// the trim floor may then be absent: see `check_open`.
    pub fn trim_called(&mut self, target: TrimTarget) -> TrimId {
        let issued = self.max_issued();
        let known = match target {
            TrimTarget::Before(t) => self.next_to_issue().is_some_and(|next| t <= next),
            TrimTarget::OlderThan(_) => true,
        };
        let at = self.now();
        self.trims.push(TrimCall { target, issued, known, at, returned: None });
        TrimId(self.trims.len() - 1)
    }

    /// The trim call `id` returned: `Ok` with the report's `first_kept`, or the error. A call that never returns
    /// (cut by a crash) or returns an error stays a cut call: it may have set a floor or not. `UnknownPosition` for a
    /// target at or below the next seq, or a `first_kept` below an earlier completed call's, is a problem for the
    /// next check.
    pub fn trim_returned(&mut self, id: TrimId, result: Result<Option<Position>, &Error>) {
        let floor = self.completed_floor();
        let call = &mut self.trims[id.0];
        match result {
            Ok(first_kept) => {
                call.returned = Some(first_kept);
                if first_kept < floor {
                    let show = |p: Option<Position>| p.map_or("none".to_string(), |p| p.to_string());
                    self.conflicts.push(format!(
                        "a trim returned first_kept {}, below {} of an earlier completed trim",
                        show(first_kept),
                        show(floor)
                    ));
                }
            }
            Err(Error::UnknownPosition(p)) if call.known => self.conflicts.push(format!(
                "trim_before({p}) returned UnknownPosition, but {p} is at or below the next seq to be issued"
            )),
            Err(_) => {}
        }
    }

    /// The position the next append would take, as far as the witness knows: the seq after the highest one issued
    /// or certified, in the generation of the last open.
    pub fn next_to_issue(&self) -> Option<Position> {
        let top = self.max_issued().max(self.survived);
        let g = self.generation.max(top.map(|p| p.generation()))?;
        Some(pos(g.get(), top.map_or(0, seq_of) + 1))
    }

    /// The `k`-th acknowledged position, in position order.
    pub fn acked_nth(&self, k: usize) -> Option<Position> {
        self.acked.keys().nth(k).copied()
    }

    pub fn trim_count(&self) -> usize {
        self.trims.len()
    }

    /// Trim calls that returned `Ok`.
    pub fn trims_completed(&self) -> usize {
        self.trims.iter().filter(|c| c.returned.is_some()).count()
    }

    /// The highest `first_kept` a completed trim call returned.
    fn completed_floor(&self) -> Option<Position> {
        self.trims.iter().filter_map(|c| c.returned.flatten()).max()
    }

    /// Whether a completed or cut trim call could have dropped `p`.
    fn trim_may_drop(&self, p: Position) -> bool {
        let i = self.acked.get(&p).or_else(|| self.withdrawn.get(&p));
        let written = i.and_then(|i| self.times.get(i)).copied();
        self.trims.iter().any(|c| c.may_drop(p, written))
    }

    /// Gives the witness the test clock, so it knows when each record was written and bounds what a
    /// `trim_older_than` call may drop by it (R10). Call it before the first append. Without it such a call may
    /// drop any record issued before it.
    pub fn use_clock(&mut self, clock: Arc<TestClock>) {
        self.clock = Some(WallClock(clock));
    }

    /// The test clock's wall time, if the witness has the clock.
    fn now(&self) -> Option<i64> {
        self.clock.as_ref().map(|c| c.0.wall_nanos())
    }

    /// With a clock: notes when record `i` was written (its first sighting: acknowledged, withdrawn or in flight).
    fn note_time(&mut self, i: u64) {
        if let Some(now) = self.now() {
            self.times.entry(i).or_insert(now);
        }
    }

    /// Record `i` failed or was cancelled after it may have been accepted: it may be present or absent.
    pub fn inflight(&mut self, i: u64) {
        self.note_time(i);
        self.inflight.insert(i);
    }

    /// As `inflight`, for a record whose observer was set to panic: it may be present, absent, or a `Withdrawn`
    /// frame.
    pub fn inflight_observed(&mut self, i: u64) {
        self.note_time(i);
        self.inflight.insert(i);
        self.may_withdraw.insert(i);
    }

    /// The driver opened the journal and `info()` reported `generation`. The next `check_open` compares with it.
    pub fn opened(&mut self, generation: Generation) {
        self.generation = Some(generation);
    }

    pub fn acked_count(&self) -> usize {
        self.acked.len()
    }

    pub fn barrier_count(&self) -> usize {
        self.barriers.len()
    }

    pub fn withdrawn_count(&self) -> usize {
        self.withdrawn.len()
    }

    pub fn max_acked(&self) -> Option<Position> {
        self.acked.keys().next_back().copied()
    }

    /// The highest position given out: acknowledged or withdrawn.
    pub fn max_issued(&self) -> Option<Position> {
        self.max_acked().max(self.withdrawn.keys().next_back().copied())
    }

    /// `check_open` for a crash open that started `new_generation`. `after` is what the reopen left on disk (main
    /// frames and reap bodies); `durable_before` is the last durable position published before the crash. Call it
    /// before appending in the new generation.
    pub fn check(
        &self,
        seed: u64,
        after: &Scan,
        durable_before: Option<Position>,
        new_generation: Generation,
    ) -> Result<(), String> {
        self.check_open(seed, after, durable_before, new_generation, false)
    }

    /// The spec 16 invariants after an open that reported `generation` and was a clean open (`opened_clean`) or a
    /// crash open. `after` is what the open left on disk; `durable_before` is the last durable position published
    /// before the stop. Call it before appending after that open.
    ///
    /// - every barrier-confirmed position, every position `<= durable_before` and every position that survived an
    ///   earlier checked reopen is present: a record byte-identical to `record(seed, i)`, or for a withdrawn
    ///   position a `Withdrawn` frame. The one exception is a trimmed position (R10): one that lies below every seq
    ///   frame found and that a trim call, completed or cut, could have dropped (below its `trim_before` target and
    ///   issued before the call);
    /// - no seq frame lies below the `first_kept` of a completed trim call;
    /// - the survivors of each generation, trimmed positions left out, are a prefix of its issued positions, and the
    ///   seq frames (records, `ReapRef`s and `Withdrawn` frames) are dense and in order, starting at seq 1 unless a
    ///   trim was called; so a read sees gaps only at reaped (or expired) records and withdrawn positions;
    /// - an unacknowledged record is an in-flight one (each at most once); a `Withdrawn` frame is at a withdrawn
    ///   position or comes from an in-flight record whose observer was set to panic; nothing else appears;
    /// - no position names two records: not two acknowledged records, not a withdrawn position and a record, not a
    ///   position lost in a crash and a later record; this spans clean restarts within one generation;
    /// - a `ReapRef`'s bytes are its reap body, which must exist unless a `Reaped` frame (or the state in a
    ///   `Checkpoint` or `GenerationStart`) covers its segment;
    /// - no frame carries a generation above `generation`;
    /// - after a crash open, `generation` is higher than every generation seen before (in positions, the durable
    ///   position and the last open reported to `opened`), and its `GenerationStart` is present;
    /// - after a clean open, `generation` is the one of the last open reported to `opened` (or, with none reported,
    ///   the highest generation seen), and every issued position is present: the close drained and certified all.
    pub fn check_open(
        &self,
        seed: u64,
        after: &Scan,
        durable_before: Option<Position>,
        generation: Generation,
        opened_clean: bool,
    ) -> Result<(), String> {
        let durable_before = if opened_clean { durable_before.max(self.max_issued()) } else { durable_before };
        let mut problems = self.survivor_problems(seed, after, durable_before);
        let frames = &after.frames;
        let seen = self
            .acked
            .keys()
            .chain(self.withdrawn.keys())
            .chain(&self.barriers)
            .chain(durable_before.iter())
            .chain(self.survived.iter())
            .map(|p| p.generation())
            .chain(self.generation)
            .max();
        if opened_clean {
            if let Some(g) = self.generation.or(seen)
                && g != generation
            {
                problems.push(format!(
                    "a clean open reported generation {}, not generation {} of the run that closed",
                    generation.get(),
                    g.get()
                ));
            }
        } else {
            if let Some(g) = seen
                && g >= generation
            {
                problems.push(format!(
                    "the new generation {} is not higher than generation {} seen before the crash",
                    generation.get(),
                    g.get()
                ));
            }
            if !frames.iter().any(|f| f.kind == ScannedKind::GenerationStart && f.generation == generation.get()) {
                problems.push(format!("no GenerationStart frame for the new generation {}", generation.get()));
            }
        }
        for f in frames.iter().filter(|f| f.generation > generation.get()) {
            problems.push(format!(
                "a {:?} frame at segment {} offset {} carries generation {}, above the {} generation {}",
                f.kind,
                f.segment,
                f.offset,
                f.generation,
                if opened_clean { "open's" } else { "new" },
                generation.get()
            ));
        }
        verdict(problems)
    }

    /// The parts of `check` that need no new generation: which records are present and what they hold. Usable on
    /// a scan taken before any reopen, for example after a process kill, which keeps every acknowledged write.
    pub fn check_survivors(&self, seed: u64, after: &Scan, durable_before: Option<Position>) -> Result<(), String> {
        verdict(self.survivor_problems(seed, after, durable_before))
    }

    /// After a passing `check_open`: remember lost positions as lost and forget them otherwise, turn in-flight
    /// records that survived into acknowledged or withdrawn ones, and remember that everything that survived is now
    /// certified (the open synced it before it returned).
    pub fn settle(&mut self, seed: u64, after: &Scan) {
        let found = self.classify(seed, after);
        for (p, i) in self.acked.iter().chain(&self.withdrawn) {
            if !found.present.contains(p) {
                self.lost.insert(*p, *i);
            }
        }
        self.acked.retain(|p, _| found.present.contains(p));
        self.withdrawn.retain(|p, _| found.present.contains(p));
        for (p, i) in found.inflight_at {
            self.acked.insert(p, i);
        }
        for (p, i) in found.withdrawn_at {
            self.withdrawn.insert(p, i);
        }
        self.inflight.clear();
        self.may_withdraw.clear();
        self.barriers.retain(|p| found.present.contains(p));
        self.survived = self.survived.max(self.max_issued());
    }

    /// Acknowledged and withdrawn positions, with their record index and a word for messages.
    fn issued(&self) -> impl Iterator<Item = (Position, u64, &'static str)> + '_ {
        let acked = self.acked.iter().map(|(p, i)| (*p, *i, ""));
        acked.chain(self.withdrawn.iter().map(|(p, i)| (*p, *i, "withdrawn ")))
    }

    fn survivor_problems(&self, seed: u64, scan: &Scan, durable_before: Option<Position>) -> Vec<String> {
        let mut problems = self.conflicts.clone();
        let after = &scan.frames;

        // Seq frames are dense and strictly increasing across segments and generations (spec 5.5: a new generation
        // continues at the last surviving seq + 1). A `Withdrawn` frame holds its seq like a record (R9).
        // A trim drops a prefix of the log, so after one the first seq frame may start anywhere; what it dropped is
        // checked record by record below.
        let mut prev: Option<Position> = None;
        let mut prev_seq = 0u64;
        for f in after.iter().filter(|f| takes_seq(f.kind)) {
            let p = frame_pos(f);
            if prev.is_none() && !self.trims.is_empty() {
                prev_seq = f.seq.saturating_sub(1);
            }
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

        // R10: a trim drops whole segments from the bottom, so a trimmed position lies below every seq frame left,
        // and some trim call, completed or cut, could have dropped it.
        let lowest = found.present.first().copied();
        let trimmed = |p: Position| lowest.is_none_or(|l| p < l) && self.trim_may_drop(p);
        let floor = self.completed_floor();
        if let (Some(l), Some(f)) = (lowest, floor)
            && l < f
        {
            problems.push(format!("{l} is present, below first_kept {f} of a completed trim"));
        }

        // Certified positions are present.
        let certified = [durable_before, self.barriers.last().copied(), self.survived].into_iter().flatten().max();
        for (p, i, what) in self.issued() {
            if found.present.contains(&p) || trimmed(p) {
                continue;
            }
            if self.barriers.contains(&p) {
                problems.push(format!("barrier-confirmed {p} (record {i}) is missing"));
            } else if Some(p) <= certified {
                problems.push(format!(
                    "{what}{p} (record {i}) is missing but was certified durable (up to {})",
                    certified.map_or("none".into(), |c| c.to_string())
                ));
            }
        }

        // The surviving issued positions of each generation are a prefix of its issued positions.
        let mut by_gen: BTreeMap<Generation, BTreeSet<Position>> = BTreeMap::new();
        for (p, _, _) in self.issued() {
            by_gen.entry(p.generation()).or_default().insert(p);
        }
        for positions in by_gen.values() {
            let mut lost: Option<Position> = None;
            for &p in positions.iter().filter(|p| !trimmed(**p)) {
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
    /// it names. A body whose segment is reaped is gone: its record counts as present with unknown bytes. A
    /// `Withdrawn` frame matches a withdrawn position, or else an in-flight record whose observer was set to panic.
    fn classify(&self, seed: u64, scan: &Scan) -> Found {
        let mut found = Found::default();
        let mut used = BTreeSet::new();
        let reaped_through = scan.reaped_through();
        let mut reaped_unknown = Vec::new();
        let mut withdrawn_unknown = Vec::new();
        for f in scan.frames.iter().filter(|f| takes_seq(f.kind)) {
            let p = frame_pos(f);
            found.present.insert(p);
            if f.kind == ScannedKind::Withdrawn {
                if let Some(&i) = self.acked.get(&p) {
                    found.problems.push(format!("{p} was acknowledged for record {i} but holds a Withdrawn frame"));
                } else if !self.withdrawn.contains_key(&p) {
                    // Matched after every record whose bytes are known.
                    withdrawn_unknown.push(p);
                }
                continue;
            }
            if let Some(&k) = self.withdrawn.get(&p) {
                found.problems.push(format!(
                    "{p} was withdrawn (the observer of record {k} panicked) but holds a {:?} frame",
                    f.kind
                ));
                continue;
            }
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
        for p in withdrawn_unknown {
            match self.may_withdraw.iter().copied().find(|i| !used.contains(i)) {
                Some(i) => {
                    used.insert(i);
                    found.withdrawn_at.push((p, i));
                }
                None => found.problems.push(format!(
                    "{p} holds a Withdrawn frame, but it was not withdrawn and no in-flight record had a panicking \
                     observer"
                )),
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
    /// In-flight records found as `Withdrawn` frames, with their positions.
    withdrawn_at: Vec<(Position, u64)>,
    problems: Vec<String>,
}

fn first_difference(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).position(|(x, y)| x != y).unwrap_or(a.len().min(b.len()))
}

fn verdict(problems: Vec<String>) -> Result<(), String> {
    if problems.is_empty() { Ok(()) } else { Err(problems.join("\n")) }
}

/// The segment header's length and magic (spec 5.2).
const HEADER_LEN: usize = 64;
const HEADER_MAGIC: &[u8; 8] = b"DLOGSEG\0";

/// The tail invariant (spec 16.1, `tail_is_zero_on_disk_whenever_open_returns`), on `storage`, which the drivers
/// make a disk snapshot of the simulated storage right after a successful open: in the active main segment (the
/// activated one with the highest id) every byte after its last valid frame is zero, and in every spare, main or
/// reap, every byte after the header is zero. Temp files are not looked at.
pub fn tail_is_zero(storage: &dyn Storage, dir: &Path) -> Result<(), String> {
    let mut problems = Vec::new();
    let frames = scan_main(storage, dir).map_err(|e| format!("scan for the tail check: {e}"))?;
    let mut active: Option<(u64, Vec<u8>)> = None;
    for sub in ["main", "reap"] {
        let sub_dir = dir.join(sub);
        let names = match storage.list(&sub_dir) {
            Ok(names) => names,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("list {}: {e}", sub_dir.display())),
        };
        for name in names {
            let Some(id) = name.strip_suffix(".seg").and_then(|d| d.parse::<u64>().ok()) else {
                continue;
            };
            let path = sub_dir.join(&name);
            let bytes = read_all(storage, &path).map_err(|e| format!("read {}: {e}", path.display()))?;
            if bytes.len() < HEADER_LEN || &bytes[..8] != HEADER_MAGIC {
                problems.push(format!("{sub}/{name} has no valid segment header on disk"));
                continue;
            }
            if bytes[32..HEADER_LEN].iter().all(|&b| b == 0) {
                if let Some(at) = bytes[HEADER_LEN..].iter().position(|&b| b != 0) {
                    problems.push(format!("spare {sub}/{name} holds a nonzero byte at offset {}", HEADER_LEN + at));
                }
            } else if sub == "main" && active.as_ref().is_none_or(|(a, _)| *a < id) {
                active = Some((id, bytes));
            }
        }
    }
    if let Some((id, bytes)) = active {
        let frontier = frames
            .iter()
            .filter(|f| f.segment == id)
            .map(|f| f.offset as usize + (28 + f.payload.len()).next_multiple_of(8))
            .max()
            .unwrap_or(HEADER_LEN);
        if let Some(at) = bytes.get(frontier..).and_then(|tail| tail.iter().position(|&b| b != 0)) {
            problems.push(format!(
                "active segment {id} holds a nonzero byte at offset {}, above its frontier {frontier}",
                frontier + at
            ));
        }
    }
    verdict(problems)
}

/// R10, on `storage`, which the drivers make a disk snapshot right after a successful open that reported
/// `first_kept`: no main segment id above the floor is missing. The main segments that exist run without a gap from
/// the lowest one to the highest activated one, each activated; the lowest is segment 1 while nothing was trimmed,
/// and otherwise its header names `first_kept` (its generation and first seq). The open removed every trim
/// leftover before it returned, so nothing lies below.
pub fn main_ids_check(storage: &dyn Storage, dir: &Path, first_kept: Option<Position>) -> Result<(), String> {
    let main = dir.join("main");
    let names = storage.list(&main).map_err(|e| format!("list {}: {e}", main.display()))?;
    let mut headers = BTreeMap::new();
    for name in names {
        let Some(id) = name.strip_suffix(".seg").and_then(|d| d.parse::<u64>().ok()) else {
            continue;
        };
        let path = main.join(&name);
        let file = storage.open(&path, OpenMode::Read).map_err(|e| format!("open {}: {e}", path.display()))?;
        let mut b = [0u8; HEADER_LEN];
        file.read_exact_at(&mut b, 0).map_err(|e| format!("read the header of {}: {e}", path.display()))?;
        headers.insert(id, b);
    }
    let activated = |b: &[u8; HEADER_LEN]| b[32..].iter().any(|&x| x != 0);
    let Some(top) = headers.iter().rev().find(|(_, b)| activated(b)).map(|(id, _)| *id) else {
        return Err("no activated main segment on disk".into());
    };
    let (&lowest, header) = headers.first_key_value().expect("an activated segment exists");
    let mut problems = Vec::new();
    for id in lowest..=top {
        match headers.get(&id) {
            None => problems.push(format!("main segment {id} is missing, above the floor {first_kept:?}")),
            Some(b) if !activated(b) => problems.push(format!("main segment {id} below the active {top} is a spare")),
            Some(_) => {}
        }
    }
    let named = pos(u64_at(header, 32), u64_at(header, 40));
    match first_kept {
        None if lowest != 1 => {
            problems.push(format!("nothing was trimmed, but the lowest main segment is {lowest}, not 1"))
        }
        Some(f) if f != named => {
            problems.push(format!("first_kept is {f}, but the lowest main segment {lowest} starts at {named}"))
        }
        _ => {}
    }
    verdict(problems)
}

fn read_all(storage: &dyn Storage, path: &Path) -> std::io::Result<Vec<u8>> {
    let file = storage.open(path, OpenMode::Read)?;
    let mut bytes = vec![0u8; file.len()? as usize];
    file.read_exact_at(&mut bytes, 0)?;
    Ok(bytes)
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

    fn withdrawn_frame(g: u64, seq: u64) -> ScannedFrame {
        ScannedFrame {
            segment: 1,
            offset: 64 + 8 * seq,
            kind: ScannedKind::Withdrawn,
            generation: g,
            seq,
            payload: vec![],
        }
    }

    /// `GenerationStart` 1 and g1.1 to g1.`n` holding their own records, with no later `GenerationStart`: what a
    /// clean open of generation 1 leaves.
    fn clean_frames(n: u64) -> Vec<ScannedFrame> {
        let mut v = frames(1..=n);
        v.pop();
        v
    }

    #[test]
    fn clean_open_keeps_the_generation() {
        let mut w = acked_g1(5);
        w.opened(generation(1));
        w.check_open(SEED, &Scan::frames(clean_frames(5)), Some(pos(1, 5)), generation(1), true).unwrap();
        // With no open reported, the highest generation seen.
        acked_g1(5).check_open(SEED, &Scan::frames(clean_frames(5)), None, generation(1), true).unwrap();
        // A clean open after an open with no record: the generation is the open's, not a record's.
        let mut w = acked_g1(5);
        w.opened(generation(2));
        let mut v = frames(1..=5);
        w.check_open(SEED, &Scan::frames(v.clone()), None, generation(2), true).unwrap();
        v.push(gen_start(3));
        rejects(w.check_open(SEED, &Scan::frames(v), None, generation(3), true), "not generation 2 of the run");
    }

    #[test]
    fn rejects_a_clean_open_that_changes_the_generation() {
        let mut w = acked_g1(5);
        w.opened(generation(1));
        rejects(
            w.check_open(SEED, &sf(1..=5), Some(pos(1, 5)), generation(2), true),
            "a clean open reported generation 2, not generation 1",
        );
    }

    #[test]
    fn rejects_a_clean_open_that_lost_a_record() {
        // Nothing was published durable, but a clean open certifies every issued position.
        let w = acked_g1(5);
        rejects(
            w.check_open(SEED, &Scan::frames(clean_frames(4)), None, generation(1), true),
            "g1.5 (record 4) is missing but was certified",
        );
    }

    #[test]
    fn crash_open_after_an_open_must_raise_the_generation() {
        // Opened as generation 2, killed before any append: the crash open must not reuse generation 2.
        let mut w = acked_g1(3);
        w.opened(generation(2));
        let mut v = frames(1..=3);
        rejects(w.check(SEED, &Scan::frames(v.clone()), None, generation(2)), "is not higher than generation 2");
        v.push(gen_start(3));
        w.check(SEED, &Scan::frames(v), None, generation(3)).unwrap();
    }

    /// Records 1..=5 with g1.3 withdrawn (record 2's observer panicked) and records 3, 4 at g1.4, g1.5.
    fn withdrawn_case() -> (Witness, Vec<ScannedFrame>) {
        let mut w = Witness::new();
        let mut v = vec![gen_start(1)];
        for (seq, i) in [(1, 0), (2, 1), (4, 3), (5, 4)] {
            w.acked(pos(1, seq), i);
            v.push(rec(1, seq, record(SEED, i)));
        }
        w.withdrawn(pos(1, 3), 2);
        v.insert(3, withdrawn_frame(1, 3));
        v.push(gen_start(2));
        (w, v)
    }

    #[test]
    fn accepts_a_withdrawn_position_as_a_gap() {
        let (w, v) = withdrawn_case();
        w.check(SEED, &Scan::frames(v.clone()), Some(pos(1, 5)), generation(2)).unwrap();
        // Withdrawn above the certified position, lost with the tail.
        let mut v = v;
        v.retain(|f| f.seq < 3 || f.kind == ScannedKind::GenerationStart);
        w.check(SEED, &Scan::frames(v), Some(pos(1, 2)), generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_lost_withdrawn_position_below_certified() {
        let (w, mut v) = withdrawn_case();
        v.retain(|f| f.seq < 3 || f.kind == ScannedKind::GenerationStart);
        rejects(
            w.check(SEED, &Scan::frames(v), Some(pos(1, 3)), generation(2)),
            "withdrawn g1.3 (record 2) is missing",
        );
    }

    #[test]
    fn rejects_a_record_at_a_withdrawn_position() {
        let (w, mut v) = withdrawn_case();
        v[3] = rec(1, 3, record(SEED, 2));
        rejects(w.check(SEED, &Scan::frames(v), None, generation(2)), "g1.3 was withdrawn (the observer of record 2");
    }

    #[test]
    fn rejects_a_withdrawn_frame_at_an_acknowledged_position() {
        let (w, mut v) = withdrawn_case();
        v[4] = withdrawn_frame(1, 4);
        rejects(
            w.check(SEED, &Scan::frames(v), None, generation(2)),
            "g1.4 was acknowledged for record 3 but holds a W",
        );
    }

    #[test]
    fn withdrawn_frame_needs_a_panicking_inflight_record() {
        let mut w = acked_g1(5);
        w.inflight(5);
        let mut v = frames(1..=5);
        v.insert(6, withdrawn_frame(1, 6));
        rejects(w.check(SEED, &Scan::frames(v.clone()), None, generation(2)), "g1.6 holds a Withdrawn frame");
        w.inflight_observed(6);
        w.check(SEED, &Scan::frames(v.clone()), None, generation(2)).unwrap();
        // Settled, the position is withdrawn for good: a record may not take it later.
        w.settle(SEED, &Scan::frames(v));
        assert_eq!(w.withdrawn_count(), 1);
        w.acked(pos(1, 6), 9);
        rejects(w.check_survivors(SEED, &sf(1..=5), None), "g1.6 was withdrawn for record 6 and acknowledged");
    }

    #[test]
    fn rejects_a_position_given_to_a_record_after_it_was_withdrawn() {
        let (mut w, _) = withdrawn_case();
        w.acked(pos(1, 3), 7);
        rejects(
            w.check_survivors(SEED, &sf([]), None),
            "g1.3 was withdrawn for record 2 and acknowledged for record 7",
        );
        let mut w = acked_g1(3);
        w.withdrawn(pos(1, 2), 8);
        rejects(
            w.check_survivors(SEED, &sf([]), None),
            "g1.2 was acknowledged for record 1 and withdrawn for record 8",
        );
    }

    #[test]
    fn rejects_a_lost_position_given_out_again() {
        // g1.4 and g1.5 are lost in a crash; a run that went on in generation 1 would issue them again.
        let mut w = acked_g1(5);
        let after = frames(1..=3);
        w.check(SEED, &Scan::frames(after.clone()), None, generation(2)).unwrap();
        w.settle(SEED, &Scan::frames(after));
        w.acked(pos(1, 4), 20);
        rejects(
            w.check_survivors(SEED, &sf(1..=3), None),
            "g1.4 was lost in a crash (record 3) and acknowledged again",
        );
    }

    #[test]
    fn rejects_a_position_reused_across_a_clean_restart() {
        // Generation 1 closed cleanly after g1.5; the clean open continues at g1.6. Giving g1.5 to a new record is
        // a conflict even though the first one is still on disk.
        let mut w = acked_g1(5);
        w.opened(generation(1));
        let after = clean_frames(5);
        w.check_open(SEED, &Scan::frames(after.clone()), Some(pos(1, 5)), generation(1), true).unwrap();
        w.settle(SEED, &Scan::frames(after));
        w.acked(pos(1, 5), 30);
        rejects(
            w.check_survivors(SEED, &sf(1..=5), None),
            "g1.5 was acknowledged for record 4 and again for record 30",
        );
    }

    /// Ten records, all certified (a barrier on g1.10); the scan keeps `seqs`.
    fn trim_case(seqs: impl IntoIterator<Item = u64>) -> (Witness, Scan) {
        let mut w = acked_g1(10);
        w.opened(generation(1));
        w.barrier(pos(1, 10));
        (w, sf(seqs))
    }

    #[test]
    fn accepts_a_prefix_a_completed_trim_dropped() {
        let (mut w, scan) = trim_case(5..=10);
        let id = w.trim_called(TrimTarget::Before(pos(1, 6)));
        w.trim_returned(id, Ok(Some(pos(1, 5))));
        w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap();
        // Settled, the trimmed positions are gone for good, and the next check still holds.
        w.settle(SEED, &scan);
        w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap();
    }

    #[test]
    fn accepts_a_prefix_a_cut_trim_dropped() {
        // The call never returned (a crash cut it after its marker); the open finished it.
        let (mut w, scan) = trim_case(5..=10);
        w.trim_called(TrimTarget::Before(pos(1, 6)));
        w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap();
        // So did one that returned an error.
        let (mut w, scan) = trim_case(5..=10);
        let id = w.trim_called(TrimTarget::OlderThan(Duration::ZERO));
        w.trim_returned(id, Err(&Error::Closed));
        w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_missing_prefix_without_a_trim() {
        let (w, scan) = trim_case(5..=10);
        let err = w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap_err();
        assert!(err.contains("g1.4 (record 3) is missing but was certified"), "{err}");
        assert!(err.contains("seqs are not dense: g1.5 follows seq 0"), "{err}");
    }

    #[test]
    fn rejects_absence_at_or_above_the_trim_target() {
        // `trim_before(g1.4)` keeps g1.4 and everything after it.
        let (mut w, scan) = trim_case(5..=10);
        w.trim_called(TrimTarget::Before(pos(1, 4)));
        let err = w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap_err();
        assert!(err.contains("g1.4 (record 3) is missing but was certified"), "{err}");
        assert!(!err.contains("g1.3 "), "{err}");
    }

    #[test]
    fn rejects_absence_of_a_record_issued_after_the_trim_call() {
        // The trim ran when four records were issued: the next six cannot be below its floor.
        let mut w = acked_g1(4);
        w.opened(generation(1));
        w.trim_called(TrimTarget::OlderThan(Duration::ZERO));
        for seq in 5..=10 {
            w.acked(pos(1, seq), seq - 1);
        }
        w.barrier(pos(1, 10));
        let err = w.check(SEED, &sf(7..=10), Some(pos(1, 10)), generation(2)).unwrap_err();
        assert!(err.contains("g1.5 (record 4) is missing but was certified"), "{err}");
        assert!(err.contains("g1.6 (record 5) is missing but was certified"), "{err}");
        assert!(!err.contains("g1.4 "), "{err}");
    }

    #[test]
    fn rejects_a_trimmed_hole_above_a_survivor() {
        let (mut w, _) = trim_case([]);
        w.trim_called(TrimTarget::Before(pos(1, 8)));
        let scan = Scan::frames(frames((1..=3).chain(7..=10)));
        rejects(w.check(SEED, &scan, Some(pos(1, 10)), generation(2)), "g1.4 (record 3) is missing but was");
    }

    #[test]
    fn rejects_a_record_below_a_completed_trims_floor() {
        let (mut w, scan) = trim_case(1..=10);
        let id = w.trim_called(TrimTarget::Before(pos(1, 6)));
        w.trim_returned(id, Ok(Some(pos(1, 5))));
        rejects(w.check(SEED, &scan, Some(pos(1, 10)), generation(2)), "g1.1 is present, below first_kept g1.5");
        // A cut call sets no such floor.
        let (mut w, scan) = trim_case(1..=10);
        w.trim_called(TrimTarget::Before(pos(1, 6)));
        w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap();
    }

    #[test]
    fn rejects_a_floor_that_moves_down() {
        let (mut w, scan) = trim_case(5..=10);
        let id = w.trim_called(TrimTarget::Before(pos(1, 6)));
        w.trim_returned(id, Ok(Some(pos(1, 5))));
        let id = w.trim_called(TrimTarget::Before(pos(1, 6)));
        w.trim_returned(id, Ok(Some(pos(1, 3))));
        rejects(
            w.check(SEED, &scan, Some(pos(1, 10)), generation(2)),
            "first_kept g1.3, below g1.5 of an earlier completed",
        );
    }

    #[test]
    fn rejects_absence_from_a_completed_trims_first_kept_on() {
        // `trim_before(g1.8)` returned first_kept g1.5: g1.5 to g1.7 were kept, though the target allowed them.
        let (mut w, scan) = trim_case(7..=10);
        let id = w.trim_called(TrimTarget::Before(pos(1, 8)));
        w.trim_returned(id, Ok(Some(pos(1, 5))));
        rejects(w.check(SEED, &scan, Some(pos(1, 10)), generation(2)), "g1.5 (record 4) is missing but was");
        // The same call cut: the floor may be anywhere below its target.
        let (mut w, scan) = trim_case(7..=10);
        w.trim_called(TrimTarget::Before(pos(1, 8)));
        w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap();
    }

    #[test]
    fn older_than_drops_only_records_old_enough_by_the_test_clock() {
        // g1.1 to g1.4 written at 0 s, g1.5 to g1.10 at 10 s; `trim_older_than(5 s)` cut at 12 s: only what was
        // written at or before 7 s may be gone.
        let case = |survivors: std::ops::RangeInclusive<u64>| {
            let clock = TestClock::new(0);
            let mut w = Witness::new();
            w.use_clock(clock.clone());
            w.opened(generation(1));
            for seq in 1..=10 {
                if seq == 5 {
                    clock.advance(Duration::from_secs(10));
                }
                w.acked(pos(1, seq), seq - 1);
            }
            w.barrier(pos(1, 10));
            clock.advance(Duration::from_secs(2));
            w.trim_called(TrimTarget::OlderThan(Duration::from_secs(5)));
            w.check(SEED, &sf(survivors), Some(pos(1, 10)), generation(2))
        };
        case(5..=10).unwrap();
        rejects(case(6..=10), "g1.5 (record 4) is missing but was");
        // Without the clock the witness cannot tell: any record issued before the call may be gone.
        let mut w = acked_g1(10);
        w.opened(generation(1));
        w.barrier(pos(1, 10));
        w.trim_called(TrimTarget::OlderThan(Duration::from_secs(5)));
        w.check(SEED, &sf(6..=10), Some(pos(1, 10)), generation(2)).unwrap();
    }

    #[test]
    fn unknown_position_is_wrong_only_up_to_the_next_seq() {
        // g1.11 is the next seq: `trim_before` must take it.
        let (mut w, scan) = trim_case(1..=10);
        let id = w.trim_called(TrimTarget::Before(pos(1, 11)));
        w.trim_returned(id, Err(&Error::UnknownPosition(pos(1, 11))));
        rejects(w.check(SEED, &scan, Some(pos(1, 10)), generation(2)), "trim_before(g1.11) returned UnknownPosition");
        // g1.12 was never issued, nor g2.1 while generation 1 is open.
        for p in [pos(1, 12), pos(2, 1)] {
            let (mut w, scan) = trim_case(1..=10);
            let id = w.trim_called(TrimTarget::Before(p));
            w.trim_returned(id, Err(&Error::UnknownPosition(p)));
            w.check(SEED, &scan, Some(pos(1, 10)), generation(2)).unwrap();
        }
        assert_eq!(acked_g1(10).next_to_issue(), Some(pos(1, 11)));
    }

    #[test]
    fn main_ids_check_finds_a_missing_segment_and_a_wrong_floor() {
        use durable_log::SimStorage;
        let sim = SimStorage::new();
        let main = Path::new("/j/main");
        sim.create_dir(Path::new("/j")).unwrap();
        sim.create_dir(main).unwrap();
        let header = |g: u64, first: u64| {
            let mut b = [0u8; HEADER_LEN];
            b[..8].copy_from_slice(HEADER_MAGIC);
            if g > 0 {
                b[32..40].copy_from_slice(&g.to_le_bytes());
                b[40..48].copy_from_slice(&first.to_le_bytes());
                b[48..56].copy_from_slice(&1u64.to_le_bytes());
            }
            b
        };
        let put = |id: u64, b: [u8; HEADER_LEN]| {
            let f = sim.open(&main.join(format!("{id:020}.seg")), OpenMode::CreateNew).unwrap();
            f.write_all_at(&b, 0).unwrap();
        };
        put(3, header(1, 40));
        put(4, header(1, 70));
        put(6, header(2, 90));
        put(7, header(0, 0));
        let dir = Path::new("/j");
        let err = main_ids_check(&*sim, dir, Some(pos(1, 40))).unwrap_err();
        assert!(err.contains("main segment 5 is missing"), "{err}");
        put(5, header(1, 80));
        main_ids_check(&*sim, dir, Some(pos(1, 40))).unwrap();
        rejects(main_ids_check(&*sim, dir, Some(pos(1, 70))), "first_kept is g1.70, but the lowest main segment 3");
        rejects(main_ids_check(&*sim, dir, None), "the lowest main segment is 3, not 1");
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
