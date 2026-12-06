# durable-log v1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

Plan revision 3 (after a plan review and a diff check; see the end).

**Goal:** Build version 1 of the `durable-log` crate: an embedded append-only journal with visible-before-durable
appends, a background sync with a durable barrier, reapable records, crash recovery that fails loud, readers and
followers, as specified.

**Architecture:** One writer, one sync, one preparer per segment kind and one reaper thread per journal, around
pre-filled fixed-size segment files. All file access goes through an internal `Storage` trait so a simulated page
cache and disk can model process kill, power loss and failed syncs. Async callers talk to the threads through
`tokio::sync` primitives; threads talk to each other through std channels.

**Tech Stack:** Rust 1.98.0 (edition 2024), `tokio` (`sync`, `rt`), `crc32c`, optional `serde`; dev: `tokio`
(full), `rand 0.9`, `tempfile`.

**Spec:** `docs/superpowers/specs/2026-12-05-durable-log-design.md` (revision 4). "Spec 8.6" means section 8,
step 6. Executors read the spec sections a unit names before starting it.

## How this plan is organized (owner instruction)

The owner: "Decide the steps based on the review gates, not the implementation instructions ... design units of
work that can execute in parallel where possible." Each **Gate** is one review gate: one branch, one pull request,
one heavy verification cycle. A gate holds **units**. Units marked parallel touch disjoint files and depend only on
signatures already committed (by a unit 0 or an earlier gate), so they can run in separate worktrees at once.

```
G1 Foundation ──► G2 Write path ──┬──► G3 Recovery + crash harness ──┬──► G5 Join + reapable ──► G6 Qualification
   (unit 0, then 4 parallel)      └──► G4 Readers + followers ───────┘                           (3 parallel units)
```

Shared files and who edits them: `src/lib.rs` (each gate appends its own `mod` and `pub use` lines; unit 0 of G1
declares every module), `Cargo.toml` (G1 unit 0 only, except G6 unit A's bench manifest), `src/state.rs` (G2 only,
then G5), `src/journal.rs` (G2; G3 and G4 do not edit it: G3 owns `src/open.rs`, G4 owns `src/read.rs` and
`src/follow.rs`, each with its own `impl Journal` block).

### The gate cycle (every gate)

1. Branch `gN-<name>` from `main` (G3 and G4 both from `main` after G2 merges).
2. Units implemented test-first; each unit commits on its own; parallel units in worktrees, merged into the gate
   branch with merge commits.
3. Gate checks, all green, in this order:
   - `cargo fmt --all -- --check`
   - `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`
   - `cargo check -p durable-log --no-default-features --locked`
   - `cargo test --workspace --locked` (default features: compiles failure points out)
   - `cargo test --workspace --all-features --locked`
   - `cargo test -p durable-log --features fault-injection --locked --target x86_64-unknown-linux-musl`
   - `cargo test -p durable-log --features fault-injection --locked --target aarch64-unknown-linux-musl` (runs
     under the installed qemu)
   - the gate's long-run command.
4. **Teeth:** for every seeded bug the gate lists, reintroduce it in production code, run the named test, record the
   failing output, revert. List the results in the pull request body.
5. **Review:** a fresh reviewer (most capable model) reads the spec sections, the gate's units and the diff. Fix and
   re-review until no blocker or major finding remains.
6. **Independent verification:** a different agent re-runs the gate checks and two teeth demonstrations of its choice
   from a clean checkout.
7. Pull request with the review summary, teeth table and line counts (`bash crates/durable-log/scripts/count-lines.sh`);
   CI green; merge commit. No AI attribution anywhere.

## Global Constraints

- Toolchain `1.98.0` (pinned in `rust-toolchain.toml`); crate edition `2024`; `license = "MIT OR Apache-2.0"`.
- Crate at `crates/durable-log`, package `durable-log`, imported as `durable_log`; a workspace member.
- No `unsafe` (workspace lint `unsafe_code = "deny"`, no exceptions in this crate).
- Dependencies: `tokio` with `sync` (always) and `rt` (default feature `tokio-rt`), `crc32c`, optional `serde`
  (feature `serde`). Anything else needs the owner. Dev-dependencies: `tokio` (full), `rand 0.9`, `tempfile`.
- Feature `fault-injection` (off by default) exposes `SimStorage`, `TestClock`, `FailPoints` actions, `TestEnv`,
  `Journal::open_with`, `inspect_with` and the `testing` module (all `#[doc(hidden)]`); with it off, failure points
  compile to nothing.
- Linux only. Must build and pass on `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`,
  `aarch64-unknown-linux-musl`.
- Tests: no wall-clock timing assertions. Time comes from `TestClock`; ordering comes from held failure points and
  barriers. A hang guard (`tokio::time::timeout` of 60 s, or a bounded join) is allowed only to turn a hang into a
  failure. Flaky tests are root-caused, never retried. Tests that need "a thread has exited" use `TestEnv` hooks,
  not sleeps.
- No Python anywhere the build or CI runs. Shell is fine for scripts.
- Repository text: US English, plain and short; no machine sizes, host names or consumer details.
- Git: merge commits only, never squash, never a bare `git stash`; no AI attribution in commits or PRs.
- Defaults (spec 13): `sync_interval` 100 ms, `sync_trigger_bytes` 10 MiB, `segment_size` 32 MiB,
  `reap_segment_size` 1 MiB, `max_record` 16 MiB, `queue_bytes` 32 MiB, `max_batch_bytes` 1 MiB, `reap_ttl` none,
  `reap_interval` 30 s, `spare_segments` 1, `open_files` 32, `index_cache_segments` 16.

## Review Focus

Inputs the spec implies but no unit's main tests would meet; each has its test in the owning unit (marked RF).

1. A zero-length record, and records of exactly `max_record` and `max_record + 1` bytes: the first two append and
   read back byte-identical; the third is `TooLarge` with no position consumed (G2 unit C, G4 unit A).
2. Many appends cancelled at random points: the survivors appear in acceptance order with dense positions, nothing
   lost or duplicated (G2 unit C).
3. Opening where the path is a file, a missing parent, or a read-only directory: a clear `Io` error naming the path,
   and nothing created (G2 unit C).
4. Reopening with a different `segment_size` or `reap_ttl`: existing segments keep their size and `expires-at`; new
   segments use the new values (G3 unit A for size, G5 unit B for TTL).
5. Starting a reader or follower inside a reaped gap, at a lost position, or at one never issued: gap skipped with
   progress, `PositionLost`, `UnknownPosition` (G5 unit C).

---

## Gate 1: Foundation (format, storage, clock, positions)

Pure, single-threaded building blocks. Review question: is the on-disk format exactly spec 5, and does the storage
model behave like Linux for kill, power loss and failed sync?

### Unit 0 (first, alone): skeleton, signatures and CI

Create `crates/durable-log/Cargo.toml` (package fields per Global Constraints, `[lints] workspace = true`, features
`default = ["tokio-rt"]`, `tokio-rt = ["tokio/rt"]`, `serde = ["dep:serde"]`, `fault-injection = []`), `src/lib.rs`
declaring every module in the file map, and `scripts/count-lines.sh` (non-blank lines: `src/` minus `#[cfg(test)]`
modules = production; those modules plus `tests/` = test). Commit every **signature** in the Produces blocks of
units A-D with `todo!()` bodies, so parallel units compile against each other, with these exceptions written in
full by unit 0: `src/env.rs`; `Generation::{new, get}` and `Position::{new, generation, seq}` plus their derives.
Extend `.github/workflows/ci.yml`: the test matrix runs `cargo test -p durable-log --features fault-injection` on
every target, and the lint job adds `cargo check -p durable-log --no-default-features`. Also in unit 0:
- `lib.rs` carries `#![allow(dead_code)]` with a comment "removed in G6": most `pub(crate)` items have no non-test
  caller until later gates. G6 unit C removes it and fixes what clippy then reports.
- Under `fault-injection`, `lib.rs` re-exports (`#[doc(hidden)]`) every type `TestEnv` and `testing` expose:
  `Storage`, `StorageFile`, `OpenMode`, `SimStorage`, `SimOp`, `Crash`, `Clock`, `Kick`, `Wake`, `TestClock`,
  `FailPoints`, `FailAction`.
- Every integration test file that needs the feature starts with `#![cfg(feature = "fault-injection")]`.
- Dev-dependency `serde_json` (for the serde test) joins `tokio`, `rand` and `tempfile`.
- After units A-D merge, the gate branch adds `tests/env_smoke.rs` (`TestEnv::sim(1)` builds; a thread entered on
  its `ThreadTracker` is counted, then `wait_all_exited` returns once it ends).
Commit `Crate skeleton`.

```rust
// src/env.rs
pub(crate) struct Env { pub storage: Arc<dyn Storage>, pub clock: Arc<dyn Clock>,
                        pub failpoints: Arc<FailPoints>, pub salt: Option<u64>,      // salt: fixed in tests
                        pub threads: Arc<ThreadTracker> }
impl Env { pub fn real() -> Env; }                                                  // RealStorage, SystemClock
#[cfg(feature = "fault-injection")] #[doc(hidden)]
pub struct TestEnv { pub storage: Arc<dyn Storage>, pub clock: Arc<dyn Clock>, pub failpoints: Arc<FailPoints>,
                     pub salt: Option<u64>, pub threads: Arc<ThreadTracker> }
#[cfg(feature = "fault-injection")]
impl TestEnv {
    pub fn sim(seed: u64) -> (TestEnv, Arc<SimStorage>, Arc<TestClock>);   // salt = seed | 1; storage = a session
    pub fn after_crash(&self, sim: &Arc<SimStorage>) -> TestEnv;           // same env, fresh sim.session()
    pub fn real(failpoints: Arc<FailPoints>) -> TestEnv;                    // RealStorage, SystemClock
}
#[doc(hidden)] pub struct ThreadTracker { /* count of live journal threads, Mutex + Condvar */ }
impl ThreadTracker {
    pub fn enter(self: &Arc<Self>, clock: Arc<dyn Clock>) -> ThreadGuard;   // every journal thread holds one
    pub fn live(&self) -> usize;
    pub fn wait_all_exited(&self);                   // condvar, no sleeps
}
#[doc(hidden)] pub struct ThreadGuard { /* Arc<ThreadTracker>, Arc<dyn Clock> */ }
// ThreadGuard's Drop (also on panic) calls clock.thread_done(), then decrements. Journal threads therefore never
// call thread_done themselves. Drop the guard on the thread that entered.
// TestEnv converts into Env (`impl From<&TestEnv> for Env`).
```

**Idle-wait rule (all gates):** a thread woken by `TestClock::advance` (sync ticks, preparer backoff, reaper passes)
must return to `Clock::sleep_until` or exit without blocking on anything that waits for time; `advance` returns
when every thread it woke has done so. Waits for work (the writer's channel, a spare via `Kick`) or for a reply
already on its way are fine. Tests never call `advance` while a `Hold` point is parked or while another thread
kicks in a loop, and wait for `sleepers()` to reach the expected count before `advance` (a thread already running
from a kick is not waited for).

File map (whole crate):

| File | Responsibility | Gate |
|---|---|---|
| `src/lib.rs` | module tree, public re-exports, crate docs | all |
| `src/env.rs` | `Env`, `TestEnv`, `ThreadTracker` | 1 |
| `src/position.rs` | `Position`, `Generation`, encode, decode, Display, FromStr, serde | 1 |
| `src/error.rs` | `Error`, `Result`, `FailCause`, `CorruptDetail` | 1 |
| `src/options.rs` | `Options`, defaults, `validate` | 1 |
| `src/clock.rs` | `Clock`, `SystemClock`, `TestClock`, `Kick`, `JournalClock` | 1 |
| `src/failpoint.rs` | named failure points | 1 |
| `src/storage/mod.rs` | `Storage`, `StorageFile`, `OpenMode`, `LockGuard` | 1 |
| `src/storage/real.rs` | std-backed storage | 1 |
| `src/storage/sim.rs` | simulated cache and disk | 1 |
| `src/format/{crc,header,frame,generations,names}.rs` | on-disk format | 1 |
| `src/testing.rs` | frame scanner for tests (feature `fault-injection`) | 1 |
| `src/state.rs` | lifecycle, watches, bookkeeping, writer messages, catalog | 2, 5 |
| `src/preparer.rs` | spare preparation thread | 2, 5 |
| `src/writer.rs` | writer thread | 2, 5 |
| `src/sync.rs` | sync thread | 2 |
| `src/journal.rs` | `Journal` handle, append API, close, drop | 2 |
| `src/open.rs` | open: create a new journal (G2), recover an existing one (G3) | 2, 3, 5 |
| `src/recovery.rs` | recovery walk, repair, recovery sync | 3, 5 |
| `src/inspect.rs` | read-only inspector | 3 |
| `src/read.rs` | `read`, `latest`, handle cache, sparse index | 4, 5 |
| `src/follow.rs` | `Follower` | 4 |
| `src/reap.rs` | reaper thread | 5 |
| `examples/inspect.rs` | inspector binary | 3 |
| `tests/support/mod.rs` | witness, workload generator | 3 |

### Unit A (parallel): positions, errors, options

**Files:** `src/position.rs`, `src/error.rs`, `src/options.rs` (unit tests in each file).

**Produces:**

```rust
pub struct Generation(u64);                       // derive Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug
pub struct Position { generation: Generation, seq: u64 }   // same derives; fields private
impl Generation { pub fn get(self) -> u64; pub(crate) fn new(g: u64) -> Self; }
impl Position {
    pub fn generation(&self) -> Generation;
    pub(crate) fn new(generation: Generation, seq: u64) -> Self;
    pub(crate) fn seq(&self) -> u64;              // no public seq accessor
    pub fn encode(&self) -> [u8; 17];             // [1u8 version] ++ generation BE ++ seq BE
    pub fn decode(bytes: &[u8]) -> Result<Position>;   // wrong length/version -> Error::InvalidPosition
}
// Display "g{generation}.{seq}"; FromStr parses the same, else Error::InvalidPosition.
// serde (feature): the Display string when is_human_readable(), else the 17 encoded bytes.

pub enum Error {
    Locked, Closed, Failed(Arc<FailCause>), NoSpace, TooLarge { len: usize, max: usize }, NoReapTtl,
    ObserverPanicked, PositionLost { position: Position, generation_ended_at: Option<Position> },
    UnknownPosition(Position), Corrupt(Box<CorruptDetail>), UnsupportedFormat { path: PathBuf, detail: String },
    InvalidOptions(String), InvalidPosition(String), Io { path: PathBuf, source: std::io::Error },
}
pub struct CorruptDetail { pub path: PathBuf, pub offset: u64, pub position: Option<Position>, pub detail: String }
pub struct FailCause { pub what: String, pub path: Option<PathBuf>, pub source: Option<std::io::Error> }
pub type Result<T> = std::result::Result<T, Error>;
// Error: Debug, Display, std::error::Error (source() = the io error where present). FailCause: Debug, Display.

pub struct Options {                              // all fields pub; Default per Global Constraints
    pub sync_interval: Duration, pub sync_trigger_bytes: u64, pub segment_size: u64, pub reap_segment_size: u64,
    pub max_record: usize, pub queue_bytes: usize, pub max_batch_bytes: usize, pub reap_ttl: Option<Duration>,
    pub reap_roll: Option<Duration>, pub reap_interval: Duration, pub spare_segments: usize,
    pub open_files: usize, pub index_cache_segments: usize,
}
impl Options {
    pub fn validate(&self) -> Result<()>;         // Err(InvalidOptions(..)) naming the field
    pub(crate) fn effective_reap_roll(&self) -> Option<Duration>;  // reap_roll or clamp(ttl/16, 10 s, 10 min)
}
```

Validation: `sync_interval` in 10 ms ..= 5 s; `sync_trigger_bytes >= 64 KiB`; `segment_size` a multiple of 64 KiB
and `>= 1 MiB`; `max_record <= segment_size / 2`; `max_record + 64 <= queue_bytes <= u32::MAX`;
`reap_segment_size` a multiple of 64 KiB and `>= 256 KiB`; `max_batch_bytes >= 64 KiB`; `spare_segments >= 1`;
`open_files >= 4`; `reap_interval >= 1 s`.

- [ ] **Tests first:** `encode_sorts_like_ord` (1,000 random pairs plus `g1.u64::MAX` vs `g2.0`:
  `a.cmp(&b) == a.encode().cmp(&b.encode())`); `encode_decode_round_trip`; `decode_rejects_bad_length_and_version`;
  `display_from_str_round_trip` (`"g8.103"`); `from_str_rejects` (`"8.103"`, `"g8"`, `"g-1.2"`, `"g1.2x"`);
  `defaults_validate`; `validate_rejects_each_rule` (one case per rule); `effective_reap_roll_clamps` (ttl 1 min ->
  10 s, 24 h -> 10 min, 1 h -> 225 s); `serde_round_trip` (feature `serde`, JSON string form).
- [ ] Run `cargo test -p durable-log --all-features position options`: FAIL.
- [ ] Implement; PASS. Commit `Position, errors and options`.

### Unit B (parallel): on-disk format and the test scanner

**Files:** `src/format/{crc,header,frame,generations,names}.rs`, `src/testing.rs` (unit tests in each).

**Produces** (`pub(crate)` unless noted; layouts are spec 5.1-5.6 with these byte offsets):

```rust
// crc.rs — CRC-32C over salt.to_le_bytes(), then each part.
pub fn salted(salt: u64, parts: &[&[u8]]) -> u32;

// names.rs
pub const MAIN_DIR: &str = "main"; pub const REAP_DIR: &str = "reap";
pub const GENERATIONS: &str = "generations"; pub const LOCK: &str = "LOCK";
pub fn segment_name(id: u64) -> String;           // "{id:020}.seg"
pub fn temp_name(id: u64) -> String;              // "{id:020}.seg.tmp"
pub enum SegName { Segment(u64), Temp(u64) }
pub fn parse_segment_name(name: &str) -> Option<SegName>;

// header.rs — 64 bytes: magic "DLOGSEG\0" @0 | version u16 @8 (=1) | kind u8 @10 | reserved u8 @11 |
// crc u32 @12 (salted with the header's own salt over bytes 0..12 and 16..64) | id u64 @16 | salt u64 @24 |
// generation u64 @32 | first_seq u64 @40 | activated_at i64 @48 | expires_at i64 @56.
pub const HEADER_LEN: u64 = 64;
pub enum SegmentKind { Main = 1, Reap = 2 }
pub struct Activation { pub generation: u64, pub first_seq: u64, pub activated_at: i64, pub expires_at: i64 }
pub struct SegmentHeader { pub kind: SegmentKind, pub id: u64, pub salt: u64, pub activation: Option<Activation> }
impl SegmentHeader { pub fn encode(&self) -> [u8; 64]; pub fn decode(b: &[u8; 64]) -> HeaderParse; }
pub enum HeaderParse { Valid(SegmentHeader), AllZero, Damaged, UnsupportedVersion(u16) }
// activation None <=> the four activation fields are all zero ("spare").

// frame.rs — 28-byte head shared by main and reap frames; frames start at 8-byte aligned offsets.
// main: magic u16 @0 (0xD1A6) | kind u8 @2 | codec u8 @3 (0) | len u32 @4 | generation u64 @8 | seq u64 @16 |
//       crc u32 @24 (salted over bytes 0..24 and the payload). Seq-less kinds carry seq 0.
// reap body: magic u16 @0 (0xD1A7) | reserved u16 @2 | len u32 @4 | generation @8 | seq @16 | crc @24
pub const FRAME_HEAD: usize = 28;
pub const RESERVED_TAIL: u64 = 136;              // room for one Checkpoint (88) and one Reaped (48) frame
pub fn frame_len(payload_len: usize) -> usize;   // align8(28 + payload_len)
pub enum FrameKind { Record = 1, ReapRef = 2, Checkpoint = 3, Reaped = 4, GenerationStart = 5 }
pub struct ReapRef { pub reap_id: u64, pub offset: u64, pub len: u32, pub expiry: i64 }          // 28 bytes
pub struct CheckpointState { pub certified_generation: u64, pub certified_seq: u64, pub segment_id: u64,
    pub end_offset: u64, pub reaped_through: u64, pub next_reap_id: u64, pub clock_reading: i64 }  // 56 bytes
pub struct GenerationStart { pub generation: u64, pub first_seq: u64, pub prev_generation: u64,
    pub prev_last_seq: u64, pub state: CheckpointState }                                          // 88 bytes
pub struct Reaped { pub through: u64, pub clock_reading: i64 }                                     // 16 bytes
pub enum Payload<'a> { Record(&'a [u8]), ReapRef(ReapRef), Checkpoint(CheckpointState), Reaped(Reaped),
    GenerationStart(GenerationStart) }
pub struct MainFrame<'a> { pub generation: u64, pub seq: u64, pub payload: Payload<'a> }
pub fn encode_main(salt: u64, f: &MainFrame<'_>, out: &mut Vec<u8>);   // appends frame + zero padding
pub fn encode_reap_body(salt: u64, generation: u64, seq: u64, body: &[u8], out: &mut Vec<u8>);
pub enum HeadParse { Frame { kind: u8, len: u32, generation: u64, seq: u64 }, Zero, Invalid }
pub fn parse_head(head: &[u8; 28], expect_reap: bool) -> HeadParse;   // magic only; any kind passes through, so
    // a frame with a valid CRC and an unknown kind can be reported as UnsupportedFormat (spec 8.3 decode order)
pub fn check_frame(salt: u64, head: &[u8; 28], payload: &[u8]) -> bool;
pub fn decode_payload(kind: u8, payload: &[u8]) -> Option<Payload<'_>>; // None: unknown kind or wrong size
// Callers read the head, bound len by the bytes left in the segment (and by max_record on the write side only),
// then read the payload.

// generations.rs — header 32 bytes: magic "DLOGGEN\0" @0 | version u16 @8 | reserved u16 @10 | crc u32 @12
// (salted over 0..12 and 16..32) | salt u64 @16 | reserved u64 @24. Entries 32 bytes from offset 32:
// generation u64 @0 | first_seq u64 @8 | reserved 12 @16 | crc u32 @28 (salted over 0..28).
pub struct GenEntry { pub generation: u64, pub first_seq: u64 }
pub struct Generations { pub salt: u64, pub entries: Vec<GenEntry>, pub torn_tail: bool }
impl Generations {
    pub fn create(storage: &dyn Storage, path: &Path, salt: u64) -> Result<Generations>;   // write, sync_data
    pub fn load(storage: &dyn Storage, path: &Path) -> Result<Generations>;  // bad last entry -> torn_tail
    pub fn rewrite(&self, storage: &dyn Storage, path: &Path) -> Result<()>; // header + entries, sync_data (8.2)
    pub fn append(&mut self, storage: &dyn Storage, path: &Path, e: GenEntry) -> Result<()>;
        // writes at 32 + 32 * entries.len() (over a torn entry), sync_data, clears torn_tail
    pub fn classify(&self, p: Position, current_next_seq: u64) -> PosClass;
}
pub enum PosClass { Survived, Lost { ended_at: Option<Position> }, Unknown }
// classify: Unknown if p's generation has no entry, seq < its first_seq, or (last entry and seq >=
// current_next_seq). Lost if a next entry exists and seq >= next.first_seq; ended_at = (g, next.first_seq - 1),
// None when that is below g's first_seq. Otherwise Survived.

// testing.rs (pub, #[doc(hidden)], feature fault-injection)
pub enum ScannedKind { Record, ReapRef, Checkpoint, Reaped, GenerationStart }
pub struct ScannedFrame { pub segment: u64, pub offset: u64, pub kind: ScannedKind, pub generation: u64,
                          pub seq: u64, pub payload: Vec<u8> }
pub fn scan_main(storage: &dyn Storage, dir: &Path) -> std::io::Result<Vec<ScannedFrame>>;
    // reads the salt from `generations`, walks every main segment's valid frames in id order, stops each segment
    // at the first zero or invalid head; no validation beyond CRC
pub fn reap_bodies(storage: &dyn Storage, dir: &Path) -> std::io::Result<Vec<(u64, u64, u64, Vec<u8>)>>;
    // (reap id, generation, seq, body) for every valid body frame
```

Unit B's tests that need files (`generations_*`, `scan_main_reads_written_frames`) use a minimal in-memory
`Storage` written inside unit B's own test modules (`src/format/generations.rs` `#[cfg(test)] mod mem`), not
`RealStorage` or `SimStorage`, so unit B goes green without unit C. Header decode checks the CRC before the
version.

- [ ] **Tests first:** `crc_depends_on_salt`; `header_round_trip_spare_and_active`; `header_all_zero_is_allzero`;
  `header_one_flipped_bit_is_damaged` (every bit of the 64 bytes); `header_future_version` (valid CRC, version 2);
  `frame_round_trip_each_kind` (incl. zero-length record); `frame_len_aligns` (payload 0 -> 32, 4 -> 32, 5 -> 40);
  `reserved_tail_fits_internal_frames` (`frame_len(56) + frame_len(16) <= RESERVED_TAIL`); `zeros_parse_as_zero`;
  `flipped_bit_fails_crc` (every bit of a frame with a 12-byte payload, 40 bytes with no padding);
  `wrong_salt_fails_crc`; `unknown_kind_decodes_none`;
  `generations_create_load_append`; `generations_torn_last_entry_is_overwritten`;
  `generations_damaged_middle_is_corrupt`; `classify_cases` (survived, lost with ended_at, lost with nothing issued,
  unknown generation, unknown future seq); `scan_main_reads_written_frames` (encode three frames into a file through
  `RealStorage` in a temp dir; `scan_main` returns them).
- [ ] FAIL, implement, PASS. Commit `On-disk format`.

### Unit C (parallel): storage seam, real and simulated

**Files:** `src/storage/{mod,real,sim}.rs`; `tests/sim_storage.rs`.

**Produces:**

```rust
pub trait Storage: Send + Sync + 'static {
    fn create_dir(&self, path: &Path) -> io::Result<()>;              // AlreadyExists is an error
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn list(&self, dir: &Path) -> io::Result<Vec<String>>;            // file names, sorted
    fn exists(&self, path: &Path) -> io::Result<bool>;
    fn is_dir(&self, path: &Path) -> io::Result<bool>;
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>>; // WouldBlock if held; creates the file
    fn fs_type(&self, path: &Path) -> Option<String>;                 // real: longest mount prefix in mountinfo
}
pub enum OpenMode { Read, ReadWrite, CreateNew }                      // CreateNew: read+write, must not exist
pub trait StorageFile: Send + Sync {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;   // UnexpectedEof past end
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;        // short write -> Err
    fn sync_data(&self) -> io::Result<()>;
    fn len(&self) -> io::Result<u64>;
}
pub trait LockGuard: Send {}

pub struct SimStorage { /* Arc<Mutex<Model>> */ }   // feature fault-injection
impl SimStorage {
    pub fn new() -> Arc<SimStorage>;
    pub fn session(self: &Arc<Self>) -> Arc<dyn Storage>;          // dies with the next kill or power loss
    pub fn kill(&self);                    // every handle opened so far fails later calls with io::Error::other(
                                           // "killed"); locks released; cache kept and still dirty
    pub fn power_loss(&self, seed: u64);   // kill, then keep a seeded subset of unsynced 512-byte sectors per file
                                           // and a seeded prefix-closed subset of un-synced directory operations;
                                           // cache := disk
    pub fn crash_at_op(&self, n: u64, then: Crash);   // at the n-th storage call from now: that call fails and the
                                           // crash happens (deterministic crash points for seeded runs)
    pub fn fail_next(&self, op: SimOp, path_contains: &str, kind: io::ErrorKind);  // one shot
    pub fn fail_while(&self, op: SimOp, path_contains: &str, kind: io::ErrorKind); // until clear_faults
    pub fn clear_faults(&self);
    pub fn short_write_next(&self, path_contains: &str, keep: usize);
    pub fn flip_bit(&self, path: &Path, offset: u64, bit: u8);         // in cache and on disk
    pub fn read_disk(&self, path: &Path) -> Option<Vec<u8>>;            // durable bytes
    pub fn disk_snapshot(&self) -> Arc<SimStorage>;                     // a new model whose cache and disk are this
                                                                        // one's disk (for testing::scan_main on disk)
    pub fn read_cache(&self, path: &Path) -> Option<Vec<u8>>;
    pub fn op_count(&self, op: SimOp) -> u64;
    pub fn open_handles(&self) -> usize;                                // live StorageFile handles
    pub fn trace(&self) -> Vec<String>;                                 // last 10,000 calls, for failure dumps
}
pub enum Crash { Kill, PowerLoss(u64) }
pub enum SimOp { Write, SyncData, SyncDir, Rename, Remove, Create, Read, Open }
```

Model rules (spec 16): writes go to the cache and mark sectors dirty. `sync_data` copies the file's dirty sectors to
disk and clears them. A failed `sync_data` (injected) marks the file's dirty sectors clean without copying them: the
cache returns the new bytes, the disk keeps the old ones, and a later `sync_data` writes nothing. `create_dir`,
`CreateNew`, `rename` and `remove_file` change the cached namespace at once and become durable only after `sync_dir`
of the parent. A file whose directory entry is not durable loses its name on power loss even if its data was synced.
`StorageFull` injections behave like `ENOSPC`. Review additions: `session()` gives an `Arc<dyn Storage>` bound to the
current epoch; after a kill or power loss every call through it (namespace calls too) fails with "killed", and calls
through dead sessions or handles are not counted by `op_count` or `crash_at_op`; the root `SimStorage` stays
unchecked for test drivers. A crash point on a write first applies a seeded prefix of it (none, all, or between).
Power loss also draws from the sectors a failed sync left clean, and may keep a file's cached length with zeros
where sectors were not kept.

- [ ] **Tests first** (`tests/sim_storage.rs`, `--features fault-injection`): `synced_data_survives_power_loss`;
  `unsynced_data_may_vanish` (200 seeds: some keep, some lose, never bytes never written);
  `kill_keeps_cache_and_dirtiness`; `old_handles_fail_after_kill`; `failed_sync_leaves_clean_unwritten_pages`;
  `rename_needs_dir_sync`; `create_needs_dir_sync`; `lock_is_exclusive_and_released_on_kill`;
  `short_write_writes_prefix`; `fail_while_until_cleared`; `crash_at_op_is_exact` (the n-th call fails, earlier
  ones succeed); `open_handles_counts_drops`; `disk_snapshot_holds_only_synced_bytes`. Real storage, in-file:
  `real_lock_is_exclusive`, `real_fs_type_is_some`.
- [ ] FAIL, implement, PASS. Commit `Storage seam with a simulated page cache and disk`.

### Unit D (parallel): clock and failure points

**Files:** `src/clock.rs`, `src/failpoint.rs` (unit tests in each).

**Produces:**

```rust
pub trait Clock: Send + Sync + 'static {
    fn wall_nanos(&self) -> i64;                          // unix epoch nanos
    fn now(&self) -> Duration;                            // monotonic, arbitrary origin
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake;
    fn thread_done(&self) {}                              // called by the thread's ThreadGuard drop as it exits
}
pub enum Wake { Deadline, Kicked }
pub struct Kick { /* Mutex<bool> + Condvar */ }
impl Kick { pub fn new() -> Kick; pub fn kick(&self); }   // a kick before sleep_until is not lost
pub struct SystemClock;
pub struct TestClock { /* wall, mono, sleepers */ }        // feature fault-injection
impl TestClock {
    pub fn new(wall_nanos: i64) -> Arc<TestClock>;
    pub fn advance(&self, d: Duration);   // wakes sleepers whose deadline passed, and returns only when each woken
                                          // thread has parked in sleep_until again or called thread_done
                                          // (settled); a call that returns at once (deadline passed, kick
                                          // pending) does not settle
    pub fn set_wall(&self, wall_nanos: i64);
    pub fn sleepers(&self) -> usize;
}
pub(crate) struct JournalClock { clock: Arc<dyn Clock>, base_wall: i64, base_mono: Duration }
impl JournalClock {
    pub fn new(clock: Arc<dyn Clock>, last_reading: i64) -> JournalClock;
    pub fn now_wall(&self) -> i64;        // max(clock.wall, base_wall + (clock.now() - base_mono))
    pub fn behind(&self) -> bool;         // clock.wall < now_wall; test only since the gate 5 review fixes
}

pub struct FailPoints { /* name -> (action, remaining), held set */ }
pub enum FailAction { Error(io::ErrorKind), Panic, Abort, Hold }
impl FailPoints {
    pub fn new() -> Arc<FailPoints>;
    pub fn set(&self, name: &'static str, action: FailAction, after_hits: u64);  // fires on hit after_hits + 1
    pub fn wait_until_held(&self, name: &str);            // blocks until a thread is parked at a Hold point
    pub fn release(&self, name: &str);                    // lets the parked thread continue; the point is disarmed
    pub fn from_env(var: &str) -> Arc<FailPoints>;        // "site:error|panic|abort|hold:N,..."
    pub fn hits(&self, name: &str) -> u64;
}
pub(crate) fn hit(fp: &FailPoints, name: &'static str) -> io::Result<()>;  // feature off: Ok, nothing counted
```

Failure point names (fixed here): `writer.after_reap_write`, `writer.before_publish` (after the batch's writes
returned, before `visible` is published), `writer.before_reply`, `writer.activate_header`,
`writer.after_internal_frame`, `sync.after_capture`, `sync.between_reap_and_main`, `sync.before_publish`,
`preparer.after_fill`, `preparer.after_sync`, `preparer.after_rename`, `reaper.after_marker`,
`reaper.before_dir_sync`, `recovery.after_validate`, `recovery.after_repair`, `recovery.after_sync`,
`recovery.after_reap_cleanup`, `follow.after_read`, `follow.before_end_check` (in `changed`, between its first
watch check and the lifecycle read; added by the gate 4 review fixes), `read.before_cache_insert` (between a
reader's open of a reap segment and its cache insert; added by the gate 5 review fixes), `thread.start` (the first
thing a journal thread does, after it already counts as live; added by the gate 5 review fixes).

- [ ] **Tests first:** `journal_clock_never_goes_back`; `journal_clock_runs_after_forward_jump_corrected`;
  `kick_before_sleep_wakes`; `test_clock_advance_settles` (a thread sleeps in a loop counting wakes; after
  `advance(d)` returns, the count is exactly one more and the thread is asleep again); `failpoint_fires_after_n_hits`;
  `failpoint_hold_and_release`; `failpoint_env_parse`; `failpoint_disabled_is_noop` (`#[cfg(not(feature =
  "fault-injection"))]`; runs in the default-feature gate check).
- [ ] FAIL, implement, PASS. Commit `Clock and failure points`.

### Gate 1 teeth

| Seeded bug | Test that must fail |
|---|---|
| `encode` uses little-endian | `encode_sorts_like_ord` |
| Failed `sync_data` in the model copies pages to disk | `failed_sync_leaves_clean_unwritten_pages` |
| Rename durable without `sync_dir` | `rename_needs_dir_sync` |
| CRC not seeded with salt | `wrong_salt_fails_crc` |
| `JournalClock` returns `clock.wall` only | `journal_clock_never_goes_back` |

The settling bug has a deterministic test, `immediate_return_stays_woken` (src/clock.rs), which fails every time
when a thread leaves the woken set without parking.

Long-run: `DLOG_SEEDS=5000 cargo test -p durable-log --features fault-injection --test sim_storage`.

---

## Gate 2: Write path (new journal, single main log)

Threads, admission, sync and barrier, sticky failure, shutdown. `open` handles an absent or empty directory; an
existing journal returns `UnsupportedFormat { detail: "recovery arrives in gate 3" }` until G3. Review question: can
any append be acknowledged, certified or published out of order, and can any waiter hang?

### Unit 0 (first, alone): shared signatures

Commit, with `todo!()` bodies where behavior is involved: every type in unit B's Produces block (`src/state.rs`)
and `run_sync` (`src/sync.rs`), `Spare`, `SpareError`, `ReadyWait` and the `Preparer` signatures
(`src/preparer.rs`), unit C's public API with `Info`, `Inner` and `Journal::open`/`open_with` delegating to
`open_journal` (`src/journal.rs`, `src/open.rs`), `WriterSetup` and `run_writer` (`src/writer.rs`), and
`src/read.rs` holding only `pub(crate) struct ReadState;` with `ReadState::new(&Options)`. `Inner` gets a field
`read: ReadState`, so G4 fills `read.rs` without touching `journal.rs`. Commit `Write path signatures`.

### Unit A (parallel): preparer

**Files:** `src/preparer.rs` (unit tests with `SimStorage` and `TestClock`).

**Consumes:** G1; `Env`.

**Produces:**

```rust
pub(crate) struct Spare { pub id: u64, pub file: Arc<dyn StorageFile>, pub size: u64 }
pub(crate) enum SpareError { DiskFull, Stopped }
pub(crate) enum ReadyWait { Ready, Kicked, DiskFull, Stopped }
pub(crate) struct Preparer { /* Mutex<State> + Condvar, thread handle */ }
impl Preparer {
    pub fn start(env: &Env, dir: &Path, kind: SegmentKind, salt: u64, next_id: u64, size: u64, spares: usize,
                 on_failure: Arc<dyn Fn(FailCause) + Send + Sync>) -> Preparer;   // allow(too_many_arguments)
    pub fn take(&self) -> Result<Spare, SpareError>;     // blocks until a spare is ready, or DiskFull
    pub fn try_take(&self) -> Option<Spare>;
    pub fn wait_ready(&self, kick: &Arc<Kick>) -> ReadyWait;  // registers the kick; blocks until an outcome below
    pub fn disk_full(&self) -> bool;
    pub fn discard(&self, spare: Spare);                 // remove the file (used by G5 for cancelled segments)
    pub fn stop(&self);                                  // idempotent; join in Drop
}
```

Steps per spare (spec 6.3): `CreateNew` `<id>.seg.tmp`; write the spare header, then zeros to `size` in 1 MiB
chunks with `sync_data` every 8 MiB; `sync_data`; rename to `<id>.seg`; `sync_dir`; queue. Failure points
`preparer.after_fill`, `preparer.after_sync`, `preparer.after_rename`. `StorageFull` on any step: remove the temp
file, set `disk_full`, retry with backoff (1 s doubling to 30 s via `Clock::sleep_until`); a blocked `take` returns
`DiskFull` while the flag is set. `disk_full` clears when a spare of this preparer's kind is queued. Any other error:
`on_failure`. The thread holds a `ThreadGuard`, whose drop calls `clock.thread_done()` on exit.

- [ ] **Tests first:** `keeps_spares_ready` (`take` returns ids n, n+1; after `power_loss`, both files exist with spare
  headers and zero bodies); `spare_is_durable_before_take`; `enospc_is_retried_not_fatal` (`fail_while` StorageFull
  on Create: `disk_full()`, `take` returns `DiskFull`, no `on_failure`; `clear_faults`, `advance(1 s)`: a spare
  arrives, `disk_full()` false); `temp_removed_after_enospc`; `other_errors_call_on_failure`.
- [ ] FAIL, implement, PASS. Commit `Spare segment preparer`.

### Unit B (parallel): shared state and sync thread

**Files:** `src/state.rs`, `src/sync.rs` (unit tests driving `Book` by hand with `SimStorage`).

**Consumes:** G1; `Env`.

**Produces:**

```rust
pub(crate) enum Lifecycle { Open, Closing, Closed, Failed(Arc<FailCause>) }
pub(crate) struct DurableState { pub durable: Option<Position>, pub failed: Option<Arc<FailCause>> }
pub(crate) struct Visible { pub last: Option<Position>, pub segment_id: u64, pub end_offset: u64 }
pub(crate) struct SegMeta { pub id: u64, pub generation: u64, pub first_seq: u64, pub size: u64 }
pub(crate) struct Catalog { pub main: Vec<SegMeta> }
pub(crate) struct DirtyFile { pub kind: SegmentKind, pub id: u64, pub file: Arc<dyn StorageFile>,
                              pub written: u64, pub synced: u64, pub active: bool }
pub(crate) struct Book { pub files: Vec<DirtyFile>, pub visible_pos: Option<Position>, pub visible_at: FrameAt,
                         pub unsynced_bytes: u64 }
pub(crate) struct FrameAt { pub segment_id: u64, pub end_offset: u64 }
pub(crate) enum InternalReply { Written(FrameAt), NoRoom }
pub(crate) struct CheckpointReq { pub position: Option<Position>, pub at: FrameAt }   // the captured prefix
pub(crate) enum InternalReq {
    // the writer fills the rest of CheckpointState (reaped_through, next_reap_id, clock reading)
    Checkpoint(CheckpointReq, std::sync::mpsc::SyncSender<InternalReply>),
    Reaped(u64 /* through; the writer clamps it, spec 9 */, std::sync::mpsc::SyncSender<InternalReply>),
}
pub(crate) struct InternalSlots { pub checkpoint: Option<InternalReq>, pub reaped: Option<InternalReq> }
pub(crate) enum WriterMsg { Append(Request), Wake, Stop }  // Wake: look at the internal slots
pub(crate) struct Request { pub bytes: Vec<u8>, pub class: Class, pub observer: Option<Box<dyn FnOnce(Position)
    + Send>>, pub reply: tokio::sync::oneshot::Sender<Result<Position>>, pub permit_bytes: u32,
    pub dedicated: Option<Spare> }                       // dedicated: G5 large reap bodies
pub(crate) struct WriterHandle { tx: std::sync::mpsc::Sender<WriterMsg>, slots: Arc<Mutex<InternalSlots>>,
                                 kick: Arc<Kick> }       // the Kick the writer passes to Preparer::wait_ready
pub(crate) struct WriterInbox { pub rx: Receiver<WriterMsg>, pub slots: Arc<Mutex<InternalSlots>>,
                                pub kick: Arc<Kick> }   // the writer's half
impl WriterHandle {
    pub fn new() -> (WriterHandle, WriterInbox);         // connected pair; WriterHandle is Clone
    pub fn internal(&self, req: InternalReq) -> bool;    // false if a request of that kind is already pending;
                                                         // fills the slot, sends Wake and kicks `kick`
    pub fn send(&self, msg: WriterMsg) -> bool;          // false if the writer is gone
}
pub(crate) struct Shared {
    pub lifecycle: Mutex<Lifecycle>,
    pub durable: tokio::sync::watch::Sender<DurableState>,
    pub visible: tokio::sync::watch::Sender<Visible>,
    pub catalog: Mutex<Arc<Catalog>>,                    // replaced (not mutated) by the writer on rollover
    pub book: Mutex<Book>,                               // held for microseconds, never across I/O
    pub sync_kick: Kick,
    pub synced: Synced,                                  // std Mutex + Condvar: internal waiters are std threads
    pub checkpoint_wanted: AtomicBool,                   // reaper: "write a Checkpoint even if durable is unchanged"
    pub certify_wanted: AtomicBool,                      // barrier or size trigger; set through want_certify
    pub offered: AtomicU64,                              // highest seq offered to an observer; restored on panic
    pub main_full: AtomicBool,                           // preparer reported disk full; admission -> NoSpace
    pub drained: AtomicBool,                             // close step 2: writer drained; then kicks sync_kick
    pub sync_done: AtomicBool,                           // close step 3: final sync pass done; then sends Wake
    pub counters: Counters,                              // atomics: syncs, appends, spare_waits, skipped_checkpoints
}
pub(crate) struct Synced { /* Mutex<Vec<(SegmentKind, u64, u64)>> (kind, id, synced offset) + Condvar */ }
impl Synced {
    pub fn publish(&self, files: &[(SegmentKind, u64, u64)]);
    pub fn wait_covers(&self, kind: SegmentKind, at: &FrameAt, shared: &Shared) -> Result<()>;  // Failed -> Err
}
impl Shared {
    pub fn fail(&self, cause: FailCause);   // first call wins; sets Lifecycle::Failed and durable.failed; never clears
    pub fn check_open(&self) -> Result<()>;
    pub fn want_certify(&self);             // sets certify_wanted, then kicks sync_kick
}
pub(crate) fn run_sync(shared: Arc<Shared>, env: Env, opts: SyncOpts, writer: WriterHandle);
pub(crate) struct SyncOpts { pub interval: Duration, pub trigger_bytes: u64 }
```

Algorithm (spec 6.4): fixed-rate ticks via `Clock::sleep_until(next, &shared.sync_kick)`, then `next += interval`
skipping missed ticks. On wake: swap `certify_wanted` to false; the pass certifies if the wake is a tick or the flag
was set. A wake at or past `next` is a tick whatever `sleep_until` returned: a kick pending when a long pass ends
must not hide the tick. Lock `book`; if no file has `written > synced`, unlock and skip the sync; else capture
`(visible_pos, visible_at, [(file, written)])`, unlock. Failure point `sync.after_capture`. `sync_data` each
captured reap file, then (`sync.between_reap_and_main`) each main file; on error `shared.fail(..)` and exit. Lock
`book`: `synced = max(synced, captured)`, drop inactive fully synced files, recompute `unsynced_bytes`. Publish
`synced`. Swap `checkpoint_wanted` to false. A pass with neither a certify reason nor `checkpoint_wanted` stops here
(woken only by the writer's kick after an internal frame; so passes do not chain, spec 5.4). Else, if
`visible_pos > durable` or `checkpoint_wanted` was set: `writer.internal(Checkpoint(req, tx))`, block on `rx` (a
reply of `NoRoom` counts a skipped checkpoint), failure point `sync.before_publish`, publish `durable` (never after
a failure, never backward). Once the writer set `drained`: a final certifying pass, a second pass to sync its
`Checkpoint`, then exit; on `Failed`, exit at once. On every exit it sets `sync_done` and sends `Wake`.

- [ ] **Tests first** (the writer side is a test stub thread that answers `InternalReq` with `Written`):
  `publishes_only_captured_prefix`; `durable_unchanged_while_sync_held` (hold `sync.after_capture`: `durable` is
  unchanged; release: it advances); `syncs_reap_before_main` (op order in `trace()`); `failed_sync_is_sticky`;
  `idle_does_not_sync` (no dirty file: after `advance` x10, `op_count(SyncData)` unchanged; `advance` settles, so the
  count is final); `kick_syncs_without_tick`; `missed_ticks_skipped` (advance 10 intervals at once: one sync);
  `publish_waits_for_checkpoint_reply` (the stub holds its reply: `durable` unchanged until it answers);
  `noroom_reply_still_publishes` (the stub replies `NoRoom`: `durable` advances, `skipped_checkpoints == 1`);
  `checkpoint_wanted_forces_checkpoint` (no new data, flag set, kick: one `Checkpoint` request);
  `internal_frame_kick_only_syncs` (a plain `sync_kick`, no certify reason: one sync, no `Checkpoint`, `durable`
  unchanged; a barrier then certifies); `publish_refuses_once_lifecycle_failed` (lifecycle `Failed` but
  `durable.failed` not yet set: `publish` leaves `durable` alone); `pending_kick_does_not_swallow_a_tick` (the stub
  holds a pass's reply; advance one interval, append seq 2, plain kick, reply: the next wake certifies g1.2 before
  the thread parks).
- [ ] In `src/clock.rs` tests: `kicked_thread_leaves_sleepers_at_once` (after `kick` returns, `sleepers()` is 0);
  `late_kick_removal_never_reports_a_deadline` (one sleeper on k1, kickers on k1 and k2, clock never advanced:
  no `Deadline` in 20,000 wakes; a kick removes a sleeper only while its flag is still set).
- [ ] FAIL, implement, PASS. Commit `Shared state and sync thread`.

### Unit C (after A and B): writer, journal handle, open (new), shutdown

**Files:** `src/writer.rs`, `src/journal.rs`, `src/open.rs`; tests `tests/write_path.rs`, `tests/open_errors.rs`.

**Produces (public, spec 13; reads, follow and reap come later):**

```rust
pub enum Class { Durable, Reapable }
pub struct Journal { pub(crate) inner: Arc<Inner> }     // Clone + Send + Sync
impl Journal {
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Journal>;
    #[cfg(feature = "fault-injection")] #[doc(hidden)]
    pub fn open_with(dir: impl AsRef<Path>, options: Options, env: &TestEnv) -> Result<Journal>;
    pub async fn append(&self, record: Vec<u8>, class: Class) -> Result<Position>;
    pub async fn append_observed(&self, record: Vec<u8>, class: Class,
        observer: impl FnOnce(Position) + Send + 'static) -> Result<Position>;
    pub async fn append_durable(&self, record: Vec<u8>, class: Class) -> Result<Position>;
    pub async fn wait_durable(&self, position: Position) -> Result<()>;
    pub fn durable(&self) -> Option<Position>;
    pub fn info(&self) -> Info;
    pub async fn close(self) -> Result<()>;
}
pub struct Info { pub generation: Generation, pub fs_type: Option<String>, pub spare_waits: u64, pub syncs: u64,
                  pub appends: u64, pub skipped_checkpoints: u64 }
pub(crate) struct Inner { shared, writer, main_preparer: Arc<Preparer>, generations, generation, admission:
    Arc<Semaphore>, options, env, dir, fs_type, exits: Arc<ThreadExits>, read: ReadState }
pub(crate) struct ThreadExits { live: Mutex<usize>, shared, lock: Mutex<Option<Box<dyn LockGuard>>>,
    stopped: watch::Sender<bool> }   // the last thread out releases LOCK, then sets the shared stopped watch
pub(crate) struct WriterSetup { inbox: WriterInbox, main_preparer, admission, journal_clock, main_dir, salt,
    generation, next_seq, active: Spare, end_offset, certified: CheckpointState, max_batch_bytes,
    sync_trigger_bytes }                                // in writer.rs
pub(crate) fn run_writer(shared: Arc<Shared>, env: Env, setup: WriterSetup);   // in writer.rs
pub(crate) fn open_journal(dir: &Path, options: Options, env: Env) -> Result<Journal>;   // in open.rs
```

Behavior:
- Admission (spec 6.1): `tokio::sync::Semaphore` with `queue_bytes` permits; `acquire_many(len + 64)`; the writer
  releases them after the write. Refused before acceptance (no seq, no observer): `TooLarge`, `Closed`, `Failed`,
  `NoReapTtl`, `NoSpace` while the main `full` flag is set. Until G5, a `Reapable` append with a TTL set returns
  `UnsupportedFormat { detail: "reapable records arrive in gate 5" }`.
- Writer loop (spec 6.2): serve the internal slots first (write the frame, reply `Written(FrameAt)` or `NoRoom`,
  failure point `writer.after_internal_frame`, kick the sync); blocking `recv`, then `try_recv` up to
  `max_batch_bytes`; per request: fit check (data frames leave `RESERVED_TAIL` free); rollover when it does not fit:
  write out the batch so far, then wait for a spare with `try_take`/`wait_ready(kick)` in a loop that serves the
  internal slots on `Kicked` (internal frames may use the reserved tail); `DiskFull` -> set the main `full` flag,
  complete this request and every accepted request behind it with `NoSpace` (no seq, no observer). Assign seq; run
  the observer under `catch_unwind` (store `offered` first; panic -> `ObserverPanicked`, seq not consumed, `offered`
  restored); encode. The batch in hand lives in `Writer` fields, not on the stack, so on a panic `Drop` fails the
  journal before any of its requests is answered or dropped. One `write_all_at` per file; on error `shared.fail` and
  every request in the batch and queue gets `Failed`. After success: update `book` (`want_certify` when
  `unsynced_bytes >= sync_trigger_bytes`), publish `visible`, failure point `writer.before_reply`, reply.
- Rollover: activation header (failure point `writer.activate_header`), opening `Checkpoint` with the latest
  certified state, old file marked inactive in `book`, new `Catalog` published.
- New journal (`open.rs`): `Options::validate`; `create_dir` the journal dir if absent (parent must exist) else it
  must be empty; `try_lock(LOCK)` -> `Locked`; `create_dir` `main/`, `reap/`; salt = `env.salt` or a random value
  (hash the wall time and process id with a fresh `std::collections::hash_map::RandomState`; never 0);
  `Generations::create` on `generations.tmp` and append `{1, 1}` there (each syncs), rename it to `generations` and
  `sync_dir` the journal dir, so a power loss at create never leaves a short `generations` under its real name; start
  the main preparer; take spare 1; activate generation 1; write `GenerationStart`; `sync_data`; start writer and sync
  threads. All I/O errors carry the path.
- `wait_durable`: an earlier generation goes through `Generations::classify` (Ok, `PositionLost`,
  `UnknownPosition`); the current one subscribes to `durable`: Ok when `durable >= p`, `Err(Failed)` on failure, and
  `UnknownPosition` when `p` is above the last issued seq. Wired here so G3 does not edit `journal.rs`.
- `close` (spec 12), in this order:
  1. Set `Closing` (new appends get `Closed`); `send(Stop)`.
  2. The writer drains the queue, then sets `Shared::drained` and kicks `sync_kick` and
     keeps serving the internal slots.
  3. The sync thread, seeing "drained", runs its final pass: sync, `Checkpoint` request, sync again so the
     `Checkpoint` is on disk, then sets `Shared::sync_done`, sends `Wake` and exits.
  4. The writer, seeing `sync_done` with empty slots, exits.
  5. Each thread reports its exit to one shared completion signal. Every `close` call, from any clone, waits on it;
     `LOCK` is dropped only after all threads exit, so a second or cancelled `close` cannot return early (gate 2
     review M2). The first error is the result.
- `Drop` of the last handle: set `Closing`, `send(Stop)`, return. Threads finish on their own; `ThreadTracker` sees
  them exit.
- Every thread body runs under `catch_unwind`; panic or early return -> `shared.fail`; the thread's `ThreadGuard`
  then calls `thread_done()` as it drops. The spawn wrapper in `open.rs` owns the guard and the `catch_unwind`, and
  reports the exit to `ThreadExits`, so `run_writer` and `run_sync` take no exit sender.

- [ ] **Tests first** (`tests/write_path.rs`, `TestEnv::sim(seed)`; records come from `support::record(seed, i)`
  once G3 adds it; until then a local helper):
  - `append_is_visible_before_durable`.
  - `positions_are_dense_and_ordered` (4 tasks x 200 appends: exactly `g1.1` ..= `g1.800`).
  - `barrier_waits_for_sync` (hold `sync.after_capture`; `wait_durable` stays pending; release; it completes).
  - `observer_runs_in_order_before_reply`; `observer_panic_refuses_without_consuming_seq`.
  - `size_trigger_syncs_without_tick` (clock never advanced; 11 records of 1 MiB; `durable()` reaches at least the
    position whose append crossed 10 MiB).
  - `checkpoint_synced_without_tick` (one append and a barrier; clock never advanced; after the barrier, the
    `Checkpoint` naming that position is on disk (`read_disk` + `testing::scan_main` on a snapshot), and after
    `advance` x10 no further `SyncData` happens).
  - `barrier_not_held_by_spare_fill` (segment 1 MiB; hold `preparer.after_fill`; fill the segment so the writer
    waits for a spare; a barrier on an earlier record completes while the hold is in place).
  - In `src/writer.rs` tests: `writer_replies_noroom_when_tail_used` (segment full of data, no spare, two
    `Checkpoint` requests in turn: the first is `Written` into the reserved tail, the second `NoRoom`).
  - `sync_failure_fails_waiters_and_new_appends`; `write_failure_fails_batch` (short write).
  - `thread_panic_fails_journal` (failure point `Panic` in the sync thread: pending barrier gets `Failed`, appends
    `Failed`).
  - `rollover_activates_spare_and_writes_opening_checkpoint`.
  - `disk_full_returns_nospace_and_recovers` (`fail_while` StorageFull on Create until the active segment fills:
    `NoSpace`; `clear_faults`; `advance(1 s)`; appends succeed with the next seq).
  - `close_drains_and_certifies` (after `close`, `scan_main` shows the last frame is a `Checkpoint` naming the last
    position, and it is in `read_disk`).
  - `drop_without_close_does_not_block` (drop in a tokio task, which completes; `threads.wait_all_exited()`).
  - `second_open_is_locked`.
  - `create_crash_leaves_no_short_generations` (crash at each storage call of a new-journal open, kill and power
    loss: `generations` either is absent or loads with entry `{1, 1}`).
  - RF1 `zero_and_max_size_records`; RF2 `cancelled_appends_keep_order` (1,000 appends in `tokio::select!` against
    seeded cancellation; the acknowledged ones are dense and in acknowledgement order in `scan_main`).
  - `tests/open_errors.rs` (real storage, temp dirs) RF3: `open_on_a_file_is_io_error`,
    `open_with_missing_parent_is_io_error`, `open_read_only_dir_is_io_error` (skipped when euid is 0, checked by
    reading `/proc/self/status`); each asserts `Error::Io { path, .. }` and no new files.
  - Added by the gate 2 reviews: `sync_passes_do_not_chain_under_steady_appends` (4 tasks x 1,000 appends and one
    barrier, clock never moved: exactly two sync passes); `concurrent_close_waits_for_threads` and
    `cancelled_close_does_not_release_early` (final sync held: a second or cancelled close stays pending and reopen
    is `Locked` until the threads exit); `admission_bounds_the_queue_and_returns_permits` (a waiter cancelled in
    admission leaves no record and no seq; every byte is free after the replies);
    `admission_waiters_fail_when_the_writer_dies` (the writer panics holding every byte: parked waiters get
    `Failed`, and the cause is the panic); `nospace_refuses_requests_queued_behind`;
    `wait_durable_accepts_a_position_its_observer_holds`; `full_segment_keeps_its_tail_for_a_checkpoint` (data never
    enters the reserved tail; a barrier's `Checkpoint` does; the old segment leaves the book once synced);
    `observer_panic_withdraws_the_offered_position` (a barrier on the position a panicked observer was offered is
    `UnknownPosition` at once, for a barrier started after the panic; one started before it is satisfied by the next
    record, a documented limit of `append_observed`); `writer_panic_fails_the_journal_before_its_batch_drops` (panic at
    `writer.activate_header` with a request behind it: when that request drops, the journal already failed with
    the panic).
- [ ] FAIL, implement, PASS. Commit `Writer, journal handle and shutdown`.

### Gate 2 teeth

| Seeded bug | Test that must fail |
|---|---|
| Publish `durable` before `sync_data` | `durable_unchanged_while_sync_held` |
| Sync main files before reap files | `syncs_reap_before_main` |
| Clear `Failed` after a later good sync | `failed_sync_is_sticky` |
| Reply before `write_all_at` returns | `write_failure_fails_batch` |
| Preparer skips `sync_dir` after rename | `spare_is_durable_before_take` |
| Observer panic consumes the seq | `observer_panic_refuses_without_consuming_seq` |
| Writer does not kick the sync after an internal frame | `checkpoint_synced_without_tick` |
| Writer ignores the internal slots while waiting for a spare | `barrier_not_held_by_spare_fill` |
| Seq reused after a refused append | `positions_are_dense_and_ordered` (with one refused append in the mix) |
| Passes chain | `sync_passes_do_not_chain_under_steady_appends`, `internal_frame_kick_only_syncs` |
| A pending kick hides a passed tick (only `Deadline` counts) | `pending_kick_does_not_swallow_a_tick` |
| `publish` checks only `durable.failed` | `publish_refuses_once_lifecycle_failed` |
| Only the first `close` waits | `concurrent_close_waits_for_threads`, `cancelled_close_does_not_release_early` |
| `finish` does not return permits | `admission_bounds_the_queue_and_returns_permits` |
| The writer does not close admission as it exits | `admission_waiters_fail_when_the_writer_dies` |
| Requests queued behind a `NoSpace` are written | `nospace_refuses_requests_queued_behind` |
| `wait_durable` ignores `offered` | `wait_durable_accepts_a_position_its_observer_holds` |
| `offered` kept after an observer panic | `observer_panic_withdraws_the_offered_position` |
| Batch on the stack, or answered in `Drop` before the fail | `writer_panic_fails_the_journal_before_its_batch_drops` |
| Data frames may use the reserved tail | `full_segment_keeps_its_tail_for_a_checkpoint` |
| A kicked thread stays in `sleepers()` until it runs | `kicked_thread_leaves_sleepers_at_once` |
| `kick` removes a re-parked sleeper without re-checking its flag | `late_kick_removal_never_reports_a_deadline` |

Long-run: `for i in $(seq 1 50); do cargo test -q -p durable-log --features fault-injection --test write_path ||
break; done`.

---

## Gate 3: Recovery, inspection and the crash harness (parallel with Gate 4)

Reopen an existing journal (spec 8 steps 1-7 and 9; reap parts of steps 5, 7 and 8 come in G5), earlier-generation
barriers, the inspector, and the witness-driven crash tests. Review question: is there a kill, power-loss or
failed-sync sequence that loses a certified record, accepts corruption at or below the certified position, or
refuses a journal that should open?

### Unit A (parallel): recovery and inspection

**Files:** `src/recovery.rs`, `src/inspect.rs`, `src/open.rs`, `examples/inspect.rs`; tests `tests/recovery.rs`.

**Produces:**

```rust
pub(crate) enum Mode { Repair, Inspect }
pub(crate) struct Recovered {
    pub salt: u64, pub generations: Generations, pub catalog: Catalog,
    pub certified: CheckpointState, pub last: Option<Position>, pub end: FrameAt,    // E
    pub next_main_id: u64, pub reap_refs: Vec<ReapRef>,                              // accepted above certified
    pub problems: Vec<String>,                                                        // Inspect only
}
pub(crate) fn recover(env: &Env, dir: &Path, mode: Mode) -> Result<Recovered>;
pub fn inspect(dir: impl AsRef<Path>) -> Result<InspectReport>;
#[cfg(feature = "fault-injection")] #[doc(hidden)]
pub fn inspect_with(dir: impl AsRef<Path>, env: &TestEnv) -> Result<InspectReport>;
pub struct InspectReport { pub segments: Vec<SegmentReport>, pub generations: Vec<(Generation, u64)>,
    pub certified: Option<Position>, pub last: Option<Position>, pub problems: Vec<String> }
pub struct SegmentReport { pub path: PathBuf, pub kind: &'static str, pub id: u64, pub state: &'static str,
    pub frames: u64, pub first: Option<Position>, pub last: Option<Position> }
```

Implement spec 8 steps 1-7 and 9 exactly, in order, with failure points `recovery.after_validate`,
`recovery.after_repair`, `recovery.after_sync`. Choices pinned here:
- Unfinished create: only a journal dir with no `generations` file and no activated segment is an unfinished
  create: remove what is there (a `generations.tmp`, valid spares, temp files) and initialize it fresh; any other
  segment file there is `Corrupt` and nothing is removed. A short `generations` cannot
  come from a crash (it is created by temp file and rename), so it is `Corrupt`. A `generations.tmp` beside a valid
  `generations` is simply removed.
- Step 2: `Generations::load` then `rewrite`; every header salt must match.
- Step 3: read every header; nothing changes before step 6.
- Step 4: frame lengths bounded by the bytes left in the segment; seq-less kinds skip the seq rule.
- Step 5 corruption scan: every 8-byte offset after E in E's segment and in every later segment, whatever its
  header; a head with valid magic and kind `Checkpoint`, a passing `check_frame`, and a certified position above E's
  position -> `Corrupt`.
- Step 6: write zeros over every byte after E in E's segment, whatever the cache shows, `sync_data`; remove every
  later main segment (spares included) from the highest id down; `sync_dir(main/)`.
- Step 7: rewrite (read, then `write_all_at` the same bytes) every accepted range above the certified offset and the
  headers in that range; `sync_data` each file; `sync_dir` both directories.
- Step 9 (5.5): generation = max(table, highest seen) + 1; `append` the entry; write `GenerationStart`; `sync_data`;
  start threads; the writer's catalog starts as `Recovered.catalog` (the join G4 relies on).
- `wait_durable` for an earlier generation: `classify` -> Ok, `PositionLost` or `UnknownPosition`.
- `Mode::Inspect`: no lock, read-only, every problem collected, no writes.
- `examples/inspect.rs`: `inspect <dir>` prints one line per segment and problem, never payload bytes.

- [ ] **Tests first** (`tests/recovery.rs`, `TestEnv::sim(seed)`; reopen after `kill()` or `close().await`, never
  after a bare drop; reopen after a crash with `env.after_crash(&sim)` (the old session is dead); after `kill()`,
  drop the old `Journal` and wait on `ThreadTracker` so threads do not pile up across seeds):
  - `clean_close_reopen_continues` (generation 2; first new record `g2.{n+1}`; old positions `Survived`).
  - `kill_reopen_keeps_visible_records`.
  - `kill_then_power_loss_keeps_barrier_records` (500 seeds: kill with a dirty tail; reopen; append + barrier;
    `power_loss(seed)`; reopen; everything confirmed is present).
  - `failed_sync_then_restart_does_not_certify_lost_pages` (500 seeds: inject a SyncData failure; `close().await`
    returns the cause; reopen; barrier on a new record; power loss; reopen; nothing certified is missing).
  - `torn_tail_is_zeroed_and_rollover_stays_healthy` (power loss tears the tail; reopen; append to rollover; reopen
    again: opens; the sealed segment is zero after its last frame).
  - `stale_spare_is_unlinked_at_open` (activate segment k, write a frame far into it, power loss that keeps that
    sector but not the header; reopen: segment k no longer exists before the new generation writes; append to
    rollover; reopen again: opens).
  - `corruption_below_certified_is_corrupt`; `corruption_above_certified_is_torn_tail`.
  - `later_checkpoint_above_e_is_corrupt` (zero, on disk, a certified record frame that lies before the
    `Checkpoint` certifying it, in an earlier segment: reopen -> `Corrupt`).
  - `damaged_trailing_header_with_frames_is_corrupt`; `spare_between_activated_above_certified_ends_prefix`;
    `missing_middle_segment_below_certified_is_corrupt`.
  - `damaged_opening_checkpoint_steps_back`.
  - `unknown_frame_kind_is_unsupported_format`; `foreign_salt_header_is_corrupt`.
  - `activated_segments_without_generations_is_corrupt`.
  - `unfinished_create_is_reinitialized` (crash a new-journal open at each storage call, power loss; the next open
    succeeds as a new journal with generation 1, or as generation 2 when creation had finished).
  - `generations_failed_sync_then_reopen` (inject a SyncData failure on `generations` during open; reopen;
    power loss; reopen: table intact).
  - `crash_during_recovery_then_recover` (each recovery failure point with `Error`: reopen fails; reopen again
    succeeds with the same records).
  - `generation_never_reused` (crash after the table entry, before `GenerationStart`; next open is higher).
  - `barrier_on_earlier_generation`.
  - `reopen_reads_bounded` (100 sealed 1 MiB segments; reopen issues at most `100 + 64` `Read` ops).
  - `open_on_full_disk_is_nospace` (`fail_while` StorageFull on Create only, active segment full -> `NoSpace`;
    `inspect_with` still works).
  - RF4 `reopen_with_new_segment_size`.
  - `inspect_never_writes` (`op_count` of Write, Create, Rename, Remove, SyncData, SyncDir unchanged).
- [ ] FAIL, implement, PASS. Commit `Recovery and inspection`.

### Unit B (parallel): witness and crash drivers

**Files:** `tests/support/mod.rs`, `tests/crash_sim.rs`, `tests/crash_process.rs`.

**Produces:**

```rust
pub fn record(seed: u64, i: u64) -> Vec<u8>;       // deterministic bytes, length 0..=4 KiB, every 50th 200 KiB
pub struct Witness { /* acked, barriers, inflight */ }
impl Witness {
    pub fn acked(&mut self, p: Position, i: u64);   // record index i
    pub fn barrier(&mut self, p: Position);
    pub fn inflight(&mut self, i: u64);             // failed or cancelled after acceptance
    pub fn check(&self, seed: u64, after: &[ScannedFrame], durable_before: Option<Position>,
                 new_generation: Generation) -> Result<(), String>;
}
```

Invariants (spec 16): every barrier-confirmed position and every position `<= durable_before` is present and
byte-identical to `record(seed, i)`; survivors are a prefix of the acked order (gaps only for reaped records, G5);
in-flight records are present or absent, nothing else appears; the new generation is higher; no acked position
names different bytes.

- `tests/crash_sim.rs`: `power_loss_witness` (`DLOG_SEEDS`, default 300: seeded appends, barriers, rollovers with
  1 MiB segments; `crash_at_op(n, Kill | PowerLoss(seed))` with `n` drawn from the seed; reopen; `check`; on failure
  print the seed and `trace()`); `kill_then_power_loss_witness`; `failpoint_witness` (each failure point in G1
  unit D that exists by now, fired once at a seeded hit).
- `tests/crash_process.rs`: the test binary re-executes itself (`std::env::current_exe()`, args
  `["crash_child_entry", "--exact", "--nocapture"]`, env `DLOG_CRASH_ROLE=child`, `DLOG_CRASH_DIR`,
  `DLOG_CRASH_SEED`); `crash_child_entry` returns at once unless the role is set, else appends `record(seed, i)` in
  a loop with a barrier every 50th, printing `ACK <position> <i>` and `BARRIER <position>`. `sigkill_child_witness`
  reads K lines (K from the seed), kills the child by its exact `Child` handle, reopens with real storage, checks;
  50 iterations. `abort_at_failpoint_witness` sets `DLOG_FAILPOINT=sync.before_publish:abort:K` for the child.
  On the aarch64 target the re-executed child runs under qemu through binfmt, as the parent does.
- [ ] Write against the G2 API and unit A's signatures; FAIL until unit A lands; then PASS. Commit
  `Witness and crash tests`.

### Gate 3 teeth

| Seeded bug | Test that must fail |
|---|---|
| Skip the rewrite before the recovery sync | `failed_sync_then_restart_does_not_certify_lost_pages` |
| Skip the recovery sync | `kill_then_power_loss_keeps_barrier_records` |
| Skip zeroing the torn tail | `torn_tail_is_zeroed_and_rollover_stays_healthy` |
| Keep trailing spares at open | `stale_spare_is_unlinked_at_open` |
| Strict rules above the certified position | `spare_between_activated_above_certified_ends_prefix` |
| Skip the scan above E | `later_checkpoint_above_e_is_corrupt` |
| Step over a damaged trailing header | `damaged_trailing_header_with_frames_is_corrupt` |
| Reuse the table's generation | `generation_never_reused` |
| Skip the generations rewrite at open | `generations_failed_sync_then_reopen` |
| Write the `Checkpoint` before its sync (in `sync.rs`) | `power_loss_witness` |
| Zero only the chunks after E that read non-zero (review M1) | `failed_tail_zeroing_sync_then_power_loss_opens` |
| Step 7 rewrites a predecessor only to its last frame | `failed_zeroing_sync_in_predecessor_then_power_loss_opens` |
| Want exactly the header's generation at a boundary (review M2) | `generation_start_lost_after_spare_activation` |
| Leave the step 5 scan's generation out of the maximum | `generation_seen_only_after_e_is_not_reused` |
| Remove any non-activated segment in an unfinished create | `unfinished_create_never_removes_unknown_segments` |
| Take the lock before the foreign-directory check | `foreign_directory_gets_no_lock_file` |

Long-run: `DLOG_SEEDS=20000 cargo test --release -p durable-log --features fault-injection --test crash_sim` and
`cargo test --release -p durable-log --features fault-injection --test crash_process`.

---

## Gate 4: Readers and followers (parallel with Gate 3)

Review question: can a reader see N+1 without N, read past what is visible, miss a wake-up, or hold unbounded file
handles?

### Unit A: reads, handle cache, index

**Files:** `src/read.rs` (its own `impl Journal` block); tests `tests/read.rs`.

**Consumes:** G2 `Shared.visible`, `Shared.catalog`, `SegMeta`, `Catalog`.

**Produces:**

```rust
pub enum Start { Beginning, At(Position), After(Position) }
pub struct Limits { pub max_records: usize, pub max_bytes: usize }   // Default: 1,000 records, 4 MiB
pub struct Batch { pub records: Vec<Record>, pub next: Start }
pub struct Record { pub position: Position, pub class: Class, pub bytes: Vec<u8>, pub durable: bool }
impl Journal {
    pub fn read(&self, start: Start, limits: Limits) -> Result<Batch>;
    pub fn latest(&self) -> Result<Option<Record>>;
}
pub(crate) fn read_batch(inner: &Inner, start: &Start, limits: &Limits) -> Result<Batch>;  // used by follow.rs
pub(crate) struct HandleCache { /* LRU of Arc<dyn StorageFile>, cap = open_files */ }
pub(crate) struct SparseIndex { /* per segment Vec<(seq, offset)> every 64 KiB; LRU of index_cache_segments */ }
```

Rules (spec 10): load `visible`, then the catalog; never parse past `visible.end_offset` in the active segment; a
sealed segment ends in zeros and the next segment's `first_seq` continues, else `Corrupt`; a batch returns at least
one record when any is visible past `start`, even if it alone exceeds `max_bytes`; `next` is `After(last returned
or skipped)`; a position in another generation than the catalog knows returns `UnknownPosition` (G5 unit 0 wires
`classify` after recovery exists); `durable` is `position <= durable()`. Blocking reads; document `spawn_blocking`.

- [ ] **Tests first:** `read_from_beginning_in_order`; `read_at_and_after`; `limits_respected_with_progress`;
  `never_reads_past_visible` (hold `writer.before_publish` after the write: the record is on disk but not visible; the
  reader does not return it; release; it does); `sealed_segment_continuity_checked`;
  `corrupt_frame_in_old_segment_is_corrupt_on_read`; `handle_cache_is_bounded` (`open_files = 4`, 20 segments, read
  all: `open_handles()` never exceeds 4 + 4 + 2); `index_bounds_lookup_reads` (second lookup in a segment: at most 2
  `Read` ops); `latest_returns_last_visible`; `durable_flag`; `reads_after_failed` (inject a SyncData failure:
  `read` still returns visible records, `durable` false for the unsynced ones); RF1 `zero_and_max_size_read_back`.
  Review fixes: `record_out_of_seq_order_is_corrupt`; `frames_ending_before_the_last_visible_record_are_corrupt`;
  unit tests `walk_notes_stay_within_the_index_spacing` and `index_lists_have_no_holes`.
- [ ] FAIL, implement, PASS. Commit `Reads, handle cache and sparse index`.

### Unit B (after A): followers

**Files:** `src/follow.rs`; tests `tests/follow.rs`.

**Produces:**

```rust
pub struct Follower { /* Weak<Inner>, watch::Receiver<Visible>, cursor: Start */ }
impl Journal { pub fn follow(&self, start: Start) -> Follower; }
impl Follower {
    #[cfg(feature = "tokio-rt")] pub async fn next_batch(&mut self) -> Result<Option<Batch>>;  // None: closed
    pub async fn changed(&mut self) -> Result<bool>;    // false: closed; no I/O
    pub fn read_batch(&mut self, limits: Limits) -> Result<Batch>;   // blocking
}
```

`next_batch`: mark the watch seen, read under `tokio::task::spawn_blocking` (failure point `follow.after_read` after
the read), return if non-empty, else await `changed()` and repeat. Holds a `Weak` (spec 12); `Ok(None)` after close
or drop.

- [ ] **Tests first:** `follower_sees_every_record_once` (5,000 appends; collected equals appended, in order);
  `wakeup_between_read_and_wait_is_not_lost` (follower caught up; hold `follow.after_read` on an empty read; append;
  release; `next_batch` returns the new record); `slow_follower_catches_up`; `follower_ends_on_close`;
  `follower_does_not_keep_journal_alive`; `follower_does_not_block_close`. Review fixes:
  `record_published_before_close_is_returned` and `record_published_before_failure_is_returned` (hold
  `follow.before_end_check`; append, then close or fail; release: the record comes before the end);
  `batch_published_after_failure_comes_on_a_later_call`; `changed_is_false_once_every_handle_is_dropped` (hold
  `writer.before_reply` after a publish, drop every handle: `changed` is `Ok(false)`).
- [ ] FAIL, implement, PASS. Commit `Followers`.

### Gate 4 teeth

| Seeded bug | Test that must fail |
|---|---|
| Read to the segment end instead of `visible.end_offset` | `never_reads_past_visible` |
| Skip the sealed-segment continuity check | `sealed_segment_continuity_checked` |
| Follower marks the watch seen after reading | `wakeup_between_read_and_wait_is_not_lost` |
| Handle cache never evicts | `handle_cache_is_bounded` |
| `changed` ends on `Closed` without checking the watch again | `record_published_before_close_is_returned` |
| `changed` ends on `Failed` without checking the watch again | `record_published_before_failure_is_returned` |
| `changed` checks the watch before it sees every handle is gone | `changed_is_false_once_every_handle_is_dropped` |
| A sync pass keeps its file handles until it returns | `handle_cache_is_bounded` (fails 215 of 960 loaded runs) |
| A walk notes every record frame | `walk_notes_stay_within_the_index_spacing` |
| A walk from an entry starts or extends an index list past a gap | `index_lists_have_no_holes` |
| Skip the seq check inside a segment | `record_out_of_seq_order_is_corrupt` |
| Skip the visible-end seq check | `frames_ending_before_the_last_visible_record_are_corrupt` |

Long-run: `for i in $(seq 1 200); do cargo test -q -p durable-log --features fault-injection --test follow ||
break; done`.

---

## Gate 5: Join and reapable records

Review question: do recovery and readers agree after reopen, and can a secret outlive its bound on disk, an expired
record become readable again, or reaping lose a non-expired record?

### Unit 0 (first): join G3 and G4

**Files:** `src/read.rs`, `tests/support/mod.rs`, `tests/join.rs`.

- [x] Wire `Generations::classify` into `read` and `latest` for earlier generations; the witness reads back through
  `Journal::read` in addition to `scan_main`.
- [ ] **Tests:** `read_across_generations_after_reopen` (three generations, one with a lost tail: reading from
  `Beginning` returns every surviving record in order; `At(lost)` -> `PositionLost`); `follower_across_reopen`
  (a follower on the old journal ends; a new one from its last cursor continues in the new generation).
- [ ] Re-run the G3 long-run command with read-back. Commit `Join recovery and readers`.

### Unit A: write side and reaper

**Files:** `src/reap.rs`, `src/writer.rs`, `src/preparer.rs`, `src/state.rs`, `src/journal.rs`, `src/read.rs`
(expiry filter); tests `tests/reap.rs`.

Behavior (spec 9, 6.1):
- A second `Preparer` for `reap/` (size `reap_segment_size`); lazy activation; `expiry = journal_clock.now_wall() +
  ttl`; a body goes to the active reap segment only if it fits and `expiry <= expires_at`, else retire and activate
  the next; `ReapRef` in main; reap `full` flag separate from main.
- Large bodies (`frame_len(len) > reap_segment_size - HEADER_LEN`): `append` sends a request to the reap preparer
  (`Preparer::request_sized(size) -> tokio::sync::oneshot::Receiver<Result<Spare, SpareError>>`, served by the
  preparer thread with a reap id from the shared counter) and awaits it before admission; `DiskFull` -> `NoSpace`;
  close or failure drops the sender (-> `Closed`/`Failed`); if the append future is dropped, a guard returns the
  spare with `Preparer::discard`. The `Request.dedicated` spare is activated, filled with the one body, retired.
- Reaper (`run_reaper(shared, env, opts, writer)`): at open and every `reap_interval`: retire an active segment whose
  roll period passed; find the highest id N such that every id `<= N` is expired or never activated (spare or
  discarded); `writer.internal(Reaped(N))` and wait for the reply. The writer clamps N below the lowest reap id that
  is in preparation for a dedicated request, held in a queued `Request.dedicated`, or not yet allocated (the shared
  counter), and drops the current reap spare if the clamped N covers it. `NoRoom` -> next pass. Then
  `synced.wait_covers` that offset (failure point `reaper.after_marker`); remove the files; `sync_dir(reap/)`
  (failure point `reaper.before_dir_sync`). When
  an unreaped reap segment exists, set `checkpoint_wanted` and kick the sync thread each pass (a fresh clock reading
  in a `Checkpoint`; every pass since the gate 5 review fixes, before them only while `journal_clock.behind()`). A
  `Failed` journal stops reaping.
- `Checkpoint`, `GenerationStart` and `Reaped` carry `reaped_through`, `next_reap_id` and the clock reading.
- Reads skip a `ReapRef` whose expiry `<= now_wall` or whose segment id `<= reaped_through`.

- [x] **Tests first:** `reapable_round_trip_until_expiry`; `body_synced_before_ref` (300 seeds of power loss: a
  surviving `ReapRef` always has its body); `expired_hidden_within_ttl`; `segment_unlinked_after_bound`;
  `reaped_marker_synced_before_unlink` (hold `reaper.after_marker`, then `power_loss`: the `Reaped` frame is on disk
  and every reap file still exists); `pending_dedicated_segment_not_reaped` (hold `preparer.after_fill` on a
  dedicated request while an older segment expires and a reaper pass runs; release: the large append succeeds and
  reads back);
  `idle_reaped_frame_is_synced`; `expires_at_enforced_on_append`; `large_body_gets_dedicated_segment` (hold
  `preparer.after_fill` for the dedicated fill; a concurrent small append completes; release); 
  `large_append_on_full_disk_is_nospace`; `cancelled_large_append_does_not_block_reaping` (cancel after the
  dedicated request; later segments are still reaped within the bound); `idle_spare_does_not_block_reaping`;
  `clock_back_never_resurrects`; `clock_back_then_idle_then_kill_never_resurrects` (step the clock back, idle past
  several reaper passes, kill, reopen: expired records stay hidden); `clock_forward_jump_corrected_keeps_expiring`;
  `failed_journal_stops_reaping_and_reopen_reaps`; `secret_bytes_gone_from_all_files_after_reap` (requirement 31: the
  marker is in exactly one file before the bound and in no file's `read_disk` bytes after it).
- [x] FAIL, implement, PASS. Commit `Reapable records and the reaper`.
- As built (spec 19, gate 5 unit A): N is the highest *activated* expired id, so an idle spare is not reaped on
  every pass; standard spares are activated in increasing id order. A dedicated segment is not: its id is allocated
  when its large append starts and it is activated when the append is accepted, after standard segments activated
  meanwhile (corrected by the gate 5 review fixes). `pending_spare_id_not_reaped` (first named
  `pending_dedicated_segment_not_reaped`) holds a standard spare's id across an ENOSPC retry below an expired
  dedicated segment. The gate 5 review fixes added `pending_dedicated_segment_not_reaped` as first planned: a large
  append polled once and then left holds dedicated id 2 while standard segments 1 and 3 expire; `Reaped` covers only
  1, and once the append completes and reads back, 2 and 3 go when 2 expires. `request_sized` hands back a
  `Dedicated` guard whose drop deletes the file.

### Unit B (after A): reap rules in recovery

**Files:** `src/recovery.rs`, `src/open.rs`, `tests/support/mod.rs`, `tests/reap_recovery.rs`.

Behavior: spec 8.4 (`Reaped` raises `reaped_through`), 8.5 (`ReapRef` checks after the walk; activated reap header
with `expires-at` required; strict at or below certified, prefix end above), 8.7 (reap headers and bodies in the
rewrite and sync), 8.8 (cleanup, never delete a named segment, next id formula, no resume).

- [x] **Tests first:** `idle_reap_then_kill_reopens` (reaper writes `Reaped` while idle, unlinks, kill: reopen
  succeeds and the reaped records read as gaps); `reapref_without_body_above_certified_ends_prefix`;
  `reapref_without_body_below_certified_is_corrupt`; `reap_header_torn_to_spare_is_deleted` (power loss keeps a
  body sector but not the activation header: above certified, the prefix ends before that `ReapRef`, and 8.8
  deletes the segment, so the stale body is gone from `read_disk`); `resurrected_reaped_file_is_deleted`;
  `reaped_through_survives_long_idle_history`; `reap_ids_never_reused`; `reap_segment_not_resumed`;
  RF4 `reopen_with_new_ttl_keeps_old_expires_at`; the G3 crash drivers gain reapable appends (`DLOG_REAPABLE=1`) and
  allow gaps only for reaped records.
- [x] FAIL, implement, PASS. Commit `Reap rules in recovery`.
- As built (spec 19, gate 5 unit B): extra tests `reap_temp_file_deleted_and_id_not_reused`,
  `bad_reap_header_is_corrupt` (foreign salt, damaged header named by a walked ref, damaged header of an old segment)
  and `recovery_syncs_reap_bodies`. A torn reap header above every named id is deleted; any other is `Corrupt`. The
  crash drivers under `DLOG_REAPABLE=1` print how many `ReapRef`s were live, expired and reaped after each reopen.
  The gate 5 review fixes replaced the torn header rule (spec 8.8): an unnamed damaged header is deleted only when
  its id is at or above the walk start's `next_reap_id`, or it is the newest reap segment above every named id.

### Unit C (after B): reads at gaps

**Files:** `tests/read_gaps.rs` (and fixes in `src/read.rs` if needed).

- [x] RF5 `read_inside_reaped_gap_lost_and_unknown` (start at a reaped position: skipped with progress; at a lost
  position: `PositionLost`; never issued: `UnknownPosition`; the same for `follow`). Commit `Reads at gaps`.
- As built (spec 19, gate 5 unit C): extra tests `start_at_expired_not_yet_reaped`,
  `skipped_run_longer_than_max_records` (a run longer than a follower's default batch; a follower with only skipped
  records ahead reads once and waits), `latest_skips_expired_records`, `latest_walks_back_across_segments` and
  `expired_tail_of_an_earlier_generation`. They found one bug: `latest()` returned `None` when the last visible
  record was expired. It now walks back one segment at a time to the last record a read would return.

### Gate 5 teeth

| Seeded bug | Test that must fail |
|---|---|
| Read walk ignores a `GenerationStart`'s generation (unit 0) | `read_across_generations_after_reopen`, `power_loss_witness` read-back |
| `check_position` accepts any position (unit 0) | `read_across_generations_after_reopen` |
| Unlink before the `Reaped` frame is synced | `reaped_marker_synced_before_unlink` |
| Writer does not clamp `Reaped.through` | `pending_spare_id_not_reaped`, `pending_dedicated_segment_not_reaped` |
| Internal waits by position instead of offset | `idle_reaped_frame_is_synced` |
| Walk ignores `Reaped` frames | `idle_reap_then_kill_reopens` |
| Resume a reap segment across an open | `reap_segment_not_resumed` |
| Skip the `expires_at` check | `expires_at_enforced_on_append` |
| `reaped_through` only from scanned frames | `reaped_through_survives_long_idle_history` |
| Never-activated ids block `Reaped` | `idle_spare_does_not_block_reaping` |
| Expiry uses the system clock directly | `clock_back_never_resurrects` |
| No clock reading while the clock is behind | `clock_back_then_idle_then_kill_never_resurrects` |
| Recovery keeps covered reap files (unit B) | `resurrected_reaped_file_is_deleted` |
| Recovery keeps spare reap files (unit B) | `reap_header_torn_to_spare_is_deleted` |
| Recovery keeps a torn reap header (unit B) | `reap_header_torn_to_spare_is_deleted` |
| No `ReapRef` check at or below certified (unit B) | `reapref_without_body_below_certified_is_corrupt` |
| No prefix end at a failed `ReapRef` above certified (unit B) | `reapref_without_body_above_certified_ends_prefix` |
| Recovery sync skips reap bodies (unit B) | `recovery_syncs_reap_bodies`, `kill_then_power_loss_witness` (reapable) |
| Next reap id ignores files on disk (unit B) | `reap_ids_never_reused`, `reap_temp_file_deleted_and_id_not_reused` |
| Foreign-salt reap header deleted as torn (unit B) | `bad_reap_header_is_corrupt` |
| Any damaged reap header deleted as torn (unit B) | `bad_reap_header_is_corrupt` |
| Recovered `expires-at` map dropped at open (unit B) | `reopen_with_new_ttl_keeps_old_expires_at` |
| `latest` is `None` when the last record is skipped (unit C) | `latest_skips_expired_records`, `latest_walks_back_across_segments` |
| `latest` looks only in the visible segment (unit C) | `latest_walks_back_across_segments` |
| A skipped record does not move `next` (unit C) | `start_at_expired_not_yet_reaped`, `skipped_run_longer_than_max_records` |
| Follower reads again after an empty batch that moved (unit C) | `skipped_run_longer_than_max_records` |
| Clock reading per pass only while behind (review M1) | `kill_then_clock_behind_at_reopen_keeps_expired_hidden` |
| Same bug, seen idle (review M1) | `idle_journal_stops_checkpointing_after_reaping` |
| Open restarts at R, not R + `reap_interval` (review M1) | `behind_clock_kill_between_passes_keeps_expired_hidden` |
| Open ignores reap activation times (review M1) | `reopen_clock_starts_after_reap_activation` |
| Clock reading every pass, even with nothing to reap (review M1) | `idle_journal_stops_checkpointing_after_reaping` |
| Torn header deleted only if id >= `next_reap_id` (m3) | `torn_activation_of_spare_made_before_checkpoint_is_deleted` |
| Unnamed damaged header above every named id deleted (review m3) | `bad_reap_header_is_corrupt` |
| A reader caches a handle on a reaped segment (review m4) | `reader_never_caches_a_reaped_segment` |
| `latest` reads every candidate's body (review m5) | `latest_walk_back_reads_one_body` |
| No check of a `ReapRef`'s expiry against `expires-at` (review m8) | `reapref_expiring_after_its_segment` |
| Thread counted only once it starts (review fixes, crash_sim flake) | `spawned_thread_counts_before_it_starts` |
| Open bumps journal time after a clean close (re-review N1) | `clean_close_with_clock_behind_does_not_expire_early` |
| `close` writes no close mark (re-review N1) | `clean_close_with_clock_behind_does_not_expire_early` |
| Final pass skips its `Checkpoint` when nothing is new (re-review N1) | same; `sync::tests` (2 tests) |
| Unnamed header below `next_reap_id` kept (re-review N3) | `torn_dedicated_activation_below_newer_segment_is_deleted` |
| Read of history before the walk ignores its `ReapRef`s (re-review N3) | `bad_reap_header_is_corrupt` (fifth case) |
| Recovery keeps a close mark seen earlier in the walk | `stale_close_mark_then_kill_still_bumps` |
| The read of older history counts a walk that stopped early | `bad_reap_header_is_corrupt` (damaged history case) |

Long-run: the G3 long-run commands with `DLOG_REAPABLE=1`.

---

## Gate 6: Qualification, benchmark and release readiness

Three parallel units, one review. Review question: is every MUST of `docs/requirements.md` met with evidence, and
does every claim say measured or inferred?

### Unit A (parallel): benchmark store

**Files:** `bench/write-speed/Cargo.toml` (path dependency), `bench/write-speed/src/stores.rs` (store
`durable-log-crate`, barrier on the same schedule as `durable-log-barrier`), `bench/README.md`.

- [ ] Add the store; a 5 s run works.
- [ ] Run `CELLS="quiet cpu-fsync" MODES=bursty STORES="durable-log-crate durable-log-nosync durable-log-prewritten"
  bench/run-phase0.sh target/bench-results/g6 30 3`, then `report`. Acceptance (spec 16): p99 under CPU + fsync load
  within 2x of `durable-log-nosync` from the same run and at or under 100 ms, with 32 MiB segments so rollovers and
  the preparer run during the measurement. If acceptance fails, report it as measured, with the cause if found; no
  tuning that the results do not state.
- [ ] Commit the store and raw results under `docs/results/phase1-data/bench/`.

### Unit B (parallel): filesystem qualification

**Files:** `qualify/overlayfs.sh`, `qualify/xfs-loop.sh`, `qualify/dm-log-writes.sh`, `qualify/README.md`.

- [ ] Owner decision (2026-12-05): these run inside a QEMU system guest (`qemu-system-x86_64`, KVM when available),
  where the test is root; the host needs no root and no Docker. Keep the guest suite to what needs a real kernel
  filesystem under failure; everything else stays on the simulated disk in normal CI.
- [ ] `overlayfs.sh`: in the guest, mounts an overlay filesystem (as Docker does) and runs the crate's real-storage
  tests and `crash_process` on it; prints `fs_type`. Run it; keep the output.
- [ ] `xfs-loop.sh` and `dm-log-writes.sh`: in the guest, `mkfs.xfs` or ext4 on a virtual disk, `crash_process`, and
  stable-pages behavior (spec 16); `dm-log-writes` replays to every flush point and opens the journal at each,
  checking the witness. A guest kill (QEMU process killed) gives a whole-machine crash for random-timing runs.
- [ ] Commit scripts and outputs under `docs/results/phase1-data/qualify/`.

### Unit C (parallel): docs, CI and results

**Files:** `crates/durable-log/README.md`, crate docs in `src/lib.rs` (contract: visibility, durability, best-effort
power-loss window, positions and generations, reapable bound as a target, filesystems, `Locked` after a bare drop),
`.github/workflows/ci.yml` (a release job running `DLOG_SEEDS=2000` of `crash_sim`),
`docs/results/phase1-durable-log.md` (each MUST and SHOULD with the test or measurement that shows it, measured vs
inferred; line counts vs the 1,800-2,600 / 2,800-4,200 estimate; open owner decisions).

- [ ] Remove the crate-level `#![allow(dead_code)]` from `lib.rs` and fix what clippy reports.
- [ ] Write; `RUSTDOCFLAGS=-D warnings cargo doc --no-deps -p durable-log` and `actionlint` pass. Commit.

### Gate 6 review

A whole-branch review of the crate (most capable model) against the spec and requirements, plus the gate review.
Independent verification re-runs the benchmark acceptance cell once and the G3 long-run command. Then stop and hand
the results to the owner.

---

## Plan review log

Review 1 (2026-12-05) found three blockers (integration tests could not reach frames or the inspector; tests named
controls no unit defined; parallel units shared files and types) and seven majors (checkpoint ordering, locating the
crash child, flaky or wrong tests, untested spec items, missing feature and target checks, the large-body path, crash
reproducibility). Revision 2: `testing` module and `inspect_with` (G1 unit B, G3 unit A); `TestEnv` with trait
objects and a salt; `FailAction::Hold`, `fail_while`, `open_handles`, `crash_at_op`, `trace`, settling
`TestClock::advance`, `ThreadTracker`; unit 0 commits signatures; `state.rs` owns the writer messages and the
catalog; `open.rs`, `read.rs` and `follow.rs` own their `impl Journal` blocks; G5 unit 0 joins G3 and G4; internal
priority slot with replies; the crash child re-executes the test binary; the listed tests fixed or added; gate checks
cover default, all, no-default features and both musl targets, and CI is updated in G1; the large-body path is
specified. Spec revision 4 items (stale spares, `Reaped` in the walk, activated reap headers, never-activated ids,
waiters while full, clock readings, generations rewrite) each have a test and, where it guards an invariant, a
teeth row.

Diff check of revision 2 (2026-12-05) found one blocker (reaping could remove a dedicated segment while its append
was pending) and gate 1 gaps. Revision 3: the writer clamps `Reaped.through` (spec 9, G5 test and teeth row);
unit 0 writes `env.rs` and the `Position` constructors in full, adds a crate-level dead-code allow (removed in G6),
the `fault-injection` re-exports, per-file feature gates and `serde_json`; unit B uses an in-test memory storage;
`RESERVED_TAIL` is 136; `SimStorage::disk_snapshot`; failure point `writer.before_publish`; the idle-wait rule for
`TestClock::advance` (its racy teeth row dropped); G2 unit 0 for shared signatures and a `ReadState` slot;
`ReadyWait` and the writer's kick; `CheckpointReq` filled by the writer; `checkpoint_wanted` for the reaper;
`Synced` on a std condvar; `close` written step by step; `wait_durable` uses `classify` from G2; the unreachable
checkpoint test moved into the writer's unit tests; the torn reap header test asserts deletion; minors applied.

G2 unit 0 (2026-12-05) committed the signatures and aligned the plan with them: `Shared` gains `main_full`,
`drained` and `sync_done` (the flags unit C's admission and `close` steps already named); `WriterHandle::new`
returns a `WriterInbox` (the writer's half; `WriterHandle` is `Clone`); `Inner` fields and `run_writer(shared, env,
WriterSetup)` are listed; the spawn wrapper in `open.rs` owns each thread's guard, `catch_unwind` and exit report;
`Preparer::start` keeps its eight arguments under `allow(clippy::too_many_arguments)`.

Gate 2 review fixes (two rounds, 2026-12-05) aligned gate 2 with the code: `Preparer::wait_ready` takes
`&Arc<Kick>`; `Shared` gains `certify_wanted` (with `want_certify`) and `offered`; the sync algorithm certifies
only for a certify reason, and a wake at or past the deadline is a tick; `Inner` holds `ThreadExits`, whose
stopped watch every `close` waits on; the writer keeps its batch in fields; a kick removes a sleeper only while its
flag is set. The new tests are in the gate 2 test lists and teeth table.

Gate 2 final review (2026-12-06), left open on purpose:
- A barrier started on a position before its observer panicked is satisfied by the next record at that seq. The
  limit is documented on `append_observed`; a withdrawal count in `Shared` could close it. Burning the seq
  instead would leave a gap, which is an owner question.
- `sync_passes_do_not_chain_under_steady_appends` fails on its bug most runs, not every run; the deterministic
  guard for that row is `internal_frame_kick_only_syncs`.
- In the writer, one request sits on the stack between `pop_front` and `done.push_back`; a panic in `encode_main`
  there (allocation only) drops its sender before `Drop` fails the journal.

Gate 3 review fixes (2026-12-06): step 6 writes zeros over the rest of E's segment on every open, not only over
chunks that read non-zero (M1; spec 8.6); at a segment boundary the walk accepts a `GenerationStart` at least as
high as the header's generation (M2; spec 8.4); new failure point `open.after_activate`; `crash_sim` calibration
no longer asserts a timing-dependent call count (M3), prints how many phases crashed mid-workload, and replays
crash points with `DLOG_CRASH_AT`; new `crash_during_reopen_witness`; an unfinished create removes only valid
spares and temp files; a foreign directory is refused before `LOCK` is created; the inspector reports what it can
without a usable `generations` file. The new guard tests are in the gate 3 teeth table.

Gate 4 review fixes (2026-12-06): `Follower::changed` reads the lifecycle, then checks the watch again, so a record
published just before close or failure is returned before the end (new failure point `follow.before_end_check`);
`Follower` documents how it ends and that read errors repeat at the same cursor. The long run found
`follower_does_not_keep_journal_alive` flaky (36 of 960 loaded runs, from before these fixes): a thread's captured
state outlives its exit report, so the watch's sender could still be alive and changed. `changed` now returns
`Ok(false)` first when every handle is gone. A sync pass drops its file handles before it publishes, so
`handle_cache_is_bounded` reads a settled baseline. A walk keeps index notes at the index
spacing; index lists start only from the segment start and grow only without gaps; a walk that reaches the visible
end must have passed the last visible record. The new tests are in the gate 4 test lists and teeth table. The long
run also found `reads_after_failed` flaky (2 of 960 loaded runs): the kick-only pass after the barrier's
`Checkpoint` could sync the next records before the fault was armed. The test now waits for `testing::all_synced`
first. A second rare failure there (wait_durable `Ok`) came from `fail_next(SyncData, "main/")` also matching the
preparer's spare sync; the read and follow tests now aim the fault at segment 1's file name, as write_path does.

Gate 4 review, left open (for gates 5 and 6):
- The book holds a handle for every unsynced rolled segment. With tiny segments and a paused clock the journal's
  own handle count is not bounded by `open_files` (a reviewer saw 19).
- Only the current segment's handle is pinned per batch. Revisit with reaping: opening a later segment after its
  unlink gives `Io`.
- `UnknownPosition` for a target below the first segment is built from `(first.generation, target)`; unreachable
  until reaping removes the first segments.
- `check_position` in `read.rs` repeats the next-seq logic in `journal.rs`; share it.

Gate 5 review fixes (2026-12-06): the reaper asks for a clock reading on every pass while a reap segment is
unreaped, and its passes run at a fixed rate; open counts kept reap activation times as readings and, with the
system clock below the newest reading and a reap segment unreaped, starts journal time at that reading plus
`reap_interval` (M1; spec 9 states the window left). The bound in spec 9 is restated for a reopen with a shorter
TTL and for a pending large append (m1, m2). A damaged reap header is deleted only when no walked `ReapRef` names
it and its id is at or above the walk start's `next_reap_id`, or it is the newest reap segment above every named id
(m3; spec 8.8). A reader never caches a handle on a reaped segment, and the reaper evicts after the unlink (m4;
failure point `read.before_cache_insert`). `latest` reads one body per segment walked back (m5). Spec 10 states the
unbounded skipped run (m6). Recovery checks a `ReapRef`'s expiry against its segment's `expires-at` (m8). New
tests: `pending_dedicated_segment_not_reaped`, `idle_journal_stops_checkpointing_after_reaping` and
`reader_never_caches_a_reaped_segment` (reap); `torn_activation_of_spare_made_before_checkpoint_is_deleted`,
`kill_then_clock_behind_at_reopen_keeps_expired_hidden`, `behind_clock_kill_between_passes_keeps_expired_hidden`,
`shorter_ttl_after_reopen_waits_for_older_segment`, `reapref_expiring_after_its_segment`,
`reopen_clock_starts_after_reap_activation` and a fourth case in `bad_reap_header_is_corrupt` (reap_recovery);
`latest_walk_back_reads_one_body` (read_gaps). `reaped_marker_synced_before_unlink` now waits for the last pass's
`Checkpoint` to be synced before it arms its sync fault. The guard tests are in the gate 5 teeth table.
One flake, root-caused: a release `crash_sim` run with `DLOG_REAPABLE=1` failed once in
`crash_during_reopen_witness` ("inspect at the end": a torn tail after the last `GenerationStart`), and its replay
passed. A journal thread entered the live-thread count only once it ran, so `wait_all_exited` could return before
threads that had not started yet; they then wrote a `Checkpoint` while the inspector read. The new per-pass reaper
`Checkpoint` made that visible. `Env::spawn` now counts the thread before the spawn. Seen by a diagnostic copy that
delays each thread's start (journal writes after `stop` returned at seed 1; none with the fix), and guarded by
`spawned_thread_counts_before_it_starts`.

Gate 5 re-review fixes (2026-12-06): the final pass at close always writes a `Checkpoint`, with seq `CLOSE_MARK`
(1). When the valid prefix ends with it, open starts journal time at `max(system clock, R)` with no
`reap_interval` bump, so clean restarts with the clock behind no longer expire records early (N1; spec 5.2, 9). No
format version change: older frames carry seq 0 and get the bump; older readers ignore the seq. Spec 9 states that
the bump uses the new open's `reap_interval` (N2). A damaged reap header is deleted when no `ReapRef` in the valid
prefix names it: the walk's refs, plus, unless its id is at or above the start's `next_reap_id`, a walk of the main
segments before the walk start that reads their `ReapRef`s. Otherwise it is `Corrupt`. This replaces the "newest
segment" case and both limits of spec 8.8 (N3). New tests: `clean_close_with_clock_behind_does_not_expire_early`,
`torn_dedicated_activation_below_newer_segment_is_deleted` and a fifth case in `bad_reap_header_is_corrupt`
(reap_recovery). The guard tests are in the gate 5 teeth table. Two test races, root-caused and fixed:
- The new N3 test, run with the whole file, failed 5 times in 20 runs: the large append took seq 1 in id 2. Its one
  poll got through acceptance when the preparer made the dedicated segment before the poll returned. The poll now
  runs while the preparer holds at `preparer.after_fill`. `pending_dedicated_segment_not_reaped` had the same race
  and gets the same fix.
- `idle_journal_stops_checkpointing_after_reaping` failed once: `advance` waits only for the threads it woke, and
  the reaper's kick can wake the sync thread again after it parked, so the last step could return before that
  pass wrote its `Checkpoint`. The test now waits for the idle sleeper count first.

**Gate 6 review (2026-12-06).** No blocker and no durability defect: the reviewer traced the sync pass, rollover,
recovery, failed-sync restart, close and the reaper against "a barrier returns Ok, then a power loss removes the
record". Fixed:

- A reapable append that waited for a reap spare could be written past the end of its main segment: the wait serves
  internal frames (`Checkpoint`, `Reaped`) that may use the reserved tail, and the record was not checked for room
  again. The writer now checks the request again from the top after the wait. Guard test
  `internal_frames_during_reap_wait_do_not_overfill_main` (reap): with the fix reverted it fails with "main segment
  00000000000000000001.seg grew to 1048616 bytes, past segment_size 1048576"; with the fix it passes.
- Results and README text: stale "pending" passages and counts, an observer runs before its own write can fail,
  overlayfs power loss is inferred, the reap segment exists only with `reap_ttl`, the qualify seeds used.

Accepted: `dlog-replay` checks a FLUSH entry with data after applying that data (still a legal crash state);
`wait_durable` on a surviving earlier-generation position returns `Ok` on a failed journal; the crate store copies
each record in the timed path, which slightly disfavors it.
