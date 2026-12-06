# durable-log v1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build version 1 of the `durable-log` crate: an embedded append-only journal with visible-before-durable
appends, a background sync with a durable barrier, reapable records, crash recovery that fails loud, readers and
followers, as specified.

**Architecture:** One writer thread, one sync thread, one preparer thread and one reaper thread per journal, around
pre-filled fixed-size segment files. All file access goes through an internal `Storage` trait so a simulated page
cache and disk can model process kill, power loss and failed syncs. Async callers talk to the threads through
`tokio::sync` primitives.

**Tech Stack:** Rust 1.98.0 (edition 2024), `tokio` (`sync`, `rt`), `crc32c`, optional `serde`; dev: `tokio`
(full), `rand`, `tempfile`.

**Spec:** `docs/superpowers/specs/2026-12-05-durable-log-design.md` (revision 3). Section numbers below ("spec 8.6")
refer to it. Executors read the spec section a task names before starting it.

## How this plan is organized (owner instruction)

The owner: "Decide the steps based on the review gates, not the implementation instructions ... design units of
work that can execute in parallel where possible." So each **Gate** below is one review gate: one branch, one pull
request, one heavy verification cycle. A gate holds **units** (subtasks with their own instructions). Units marked
parallel share only the interfaces written in this plan and can run at the same time, in separate worktrees, merged
into the gate branch before review.

```
G1 Foundation ──► G2 Write path ──┬──► G3 Recovery + crash harness ──┬──► G5 Reapable records ──► G6 Qualification
   (4 parallel units)             └──► G4 Readers + followers ───────┘                              (3 parallel units)
```

G3 and G4 run in parallel (separate branches off G2). G5 starts when both are merged.

### The gate cycle (every gate)

1. Branch `gN-<name>` from `main` (G3 and G4 both from `main` after G2 merges).
2. Units implemented test-first; each unit commits on its own; parallel units in worktrees, merged into the gate
   branch with merge commits.
3. Gate checks, all green: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --all-features
   --locked -- -D warnings`, `cargo test --workspace --all-features --locked`, the gate's long-run command, and
   `cargo test --workspace --locked --target aarch64-unknown-linux-musl` (runs under the installed qemu).
4. **Teeth:** for every seeded bug the gate lists, the executor reintroduces it in production code, runs the named
   test, records the failing output, reverts, and lists the results in the pull request body.
5. **Review:** a fresh reviewer (most capable model) reads the spec sections, the gate's units and the diff, and
   reports findings. Fix, then re-review until the reviewer has no blocker or major finding.
6. **Independent verification:** a different agent re-runs the gate checks and two teeth demonstrations of its choice
   from a clean checkout, and confirms.
7. Pull request with the review summary, teeth table and line counts (production / test, from
   `bash crates/durable-log/scripts/count-lines.sh`); CI green; merge commit. No AI attribution anywhere.

## Global Constraints

- Toolchain `1.98.0` (pinned in `rust-toolchain.toml`); crate edition `2024`; `license = "MIT OR Apache-2.0"`.
- Crate at `crates/durable-log`, package `durable-log`, imported as `durable_log`; added to the workspace members.
- No `unsafe` (workspace lint `unsafe_code = "deny"`, no exceptions in this crate).
- Dependencies: `tokio` with `sync` (always) and `rt` (default feature `tokio-rt`), `crc32c`, optional `serde`
  (feature `serde`). Anything else needs the owner. Dev-dependencies: `tokio` (full), `rand 0.9`, `tempfile`.
- Feature `fault-injection` (off by default) exposes the simulated storage, the test clock, failure points and
  `Journal::open_with`; with it off they are compiled out.
- Linux only. Must build and pass on `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`,
  `aarch64-unknown-linux-musl`.
- Tests: no wall-clock timing assertions. Time comes from `TestClock`; syncs are forced by barriers or the size
  trigger. A hang guard (`tokio::time::timeout` of 60 s, or a thread join with the same bound) is allowed only to turn
  a hang into a failure, never to assert speed. Flaky tests are root-caused, never retried.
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
2. Many appends cancelled at random points (futures dropped while waiting for admission or after acceptance):
   the survivors appear in acceptance order with dense positions, and no request is lost or duplicated (G2 unit C).
3. Opening where the path is a file, a missing parent, or a read-only directory: a clear `Io` error naming the path,
   and nothing created (G2 unit C).
4. Reopening an existing journal with different `segment_size` or `reap_ttl`: existing segments keep their size and
   `expires-at`; new spares use the new values (G3 unit A for size, G5 for TTL).
5. Starting a reader or follower at a position inside a reaped gap, at a lost position, or at one never issued:
   reaped gaps are skipped with progress, lost gives `PositionLost`, never issued gives `UnknownPosition` (G5).

---

## Gate 1: Foundation (format, storage, clock, positions)

Pure, single-threaded building blocks. Review question: is the on-disk format exactly spec 5, and does the storage
model behave like Linux for kill, power loss and failed sync?

**Unit 0 (coordinator, first, alone): skeleton.** Create `crates/durable-log/Cargo.toml` (package fields per Global
Constraints, `[lints] workspace = true`, features `default = ["tokio-rt"]`, `tokio-rt = ["tokio/rt"]`,
`serde = ["dep:serde"]`, `fault-injection = []`), `src/lib.rs` declaring every module of the file map below (empty
files with a one-line doc comment), `scripts/count-lines.sh` (counts non-blank lines in `src/` vs `tests/` plus
`#[cfg(test)]` modules counted as test), and add the crate to the workspace members. Commit. Units A-D then run in
parallel; each touches only its own files.

File map (whole crate, all gates):

| File | Responsibility | Gate |
|---|---|---|
| `src/lib.rs` | module tree, public re-exports, crate docs | 1, 6 |
| `src/position.rs` | `Position`, `Generation`, encode, decode, Display, FromStr, serde | 1 |
| `src/error.rs` | `Error`, `Result`, `FailCause`, `CorruptDetail` | 1 |
| `src/options.rs` | `Options`, defaults, `validate` | 1 |
| `src/clock.rs` | `Clock`, `SystemClock`, `TestClock`, `Kick`, `JournalClock` | 1 |
| `src/failpoint.rs` | named failure points (no-ops without the feature) | 1 |
| `src/storage/mod.rs` | `Storage`, `StorageFile`, `OpenMode`, `LockGuard` | 1 |
| `src/storage/real.rs` | std-backed storage | 1 |
| `src/storage/sim.rs` | simulated cache and disk (feature `fault-injection`) | 1 |
| `src/format/crc.rs` | salted CRC-32C | 1 |
| `src/format/header.rs` | segment header | 1 |
| `src/format/frame.rs` | frames, kinds, payloads, parse | 1 |
| `src/format/generations.rs` | generations file and lookup | 1 |
| `src/format/names.rs` | file names, directory names | 1 |
| `src/state.rs` | lifecycle cell, watches, bookkeeping | 2 |
| `src/preparer.rs` | spare preparation thread | 2 |
| `src/writer.rs` | writer thread | 2 |
| `src/sync.rs` | sync thread | 2 |
| `src/journal.rs` | `Journal` API, open, close, drop | 2, 3 |
| `src/recovery.rs` | recovery walk, repair, recovery sync | 3 |
| `src/inspect.rs` | read-only inspector | 3 |
| `src/read.rs` | `read`, `latest`, handle cache, sparse index | 4 |
| `src/follow.rs` | `Follower` | 4 |
| `src/reap.rs` | reaper thread, reap segment rules | 5 |
| `examples/inspect.rs` | inspector binary | 3 |
| `tests/support/mod.rs` | shared test helpers, witness | 3 |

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
    pub(crate) fn seq(&self) -> u64;              // crate-internal; no public seq accessor
    pub fn encode(&self) -> [u8; 17];             // [1u8 version] ++ generation BE ++ seq BE
    pub fn decode(bytes: &[u8]) -> Result<Position>;   // wrong length/version -> Error::InvalidPosition
}
// Display "g{generation}.{seq}"; FromStr parses the same, else Error::InvalidPosition.
// serde (feature): serialize as the Display string for human formats, bytes for binary (is_human_readable()).

pub enum Error {
    Locked, Closed, Failed(Arc<FailCause>), NoSpace, TooLarge { len: usize, max: usize }, NoReapTtl, ObserverPanicked,
    PositionLost { position: Position, generation_ended_at: Option<Position> }, UnknownPosition(Position),
    Corrupt(Box<CorruptDetail>), UnsupportedFormat { path: PathBuf, detail: String }, InvalidOptions(String),
    InvalidPosition(String), Io { path: PathBuf, source: std::io::Error },
}
pub struct CorruptDetail { pub path: PathBuf, pub offset: u64, pub position: Option<Position>, pub detail: String }
pub struct FailCause { pub what: String, pub path: Option<PathBuf>, pub source: Option<std::io::Error> }
pub type Result<T> = std::result::Result<T, Error>;
// Error: Debug, Display, std::error::Error (source() returns the io error where present). FailCause: Debug, Display.

pub struct Options {                              // all fields pub, Default per Global Constraints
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

Validation rules: `sync_interval` in 10 ms ..= 5 s; `sync_trigger_bytes >= 64 KiB`; `segment_size` a multiple of
64 KiB and `>= 1 MiB`; `max_record <= segment_size / 2`; `queue_bytes >= max_record + 64`; `reap_segment_size` a
multiple of 64 KiB and `>= 256 KiB`; `max_batch_bytes >= 64 KiB`; `spare_segments >= 1`; `open_files >= 4`.

- [ ] **Tests first** (in-file `#[cfg(test)]`): `encode_sorts_like_ord` (1,000 random pairs: `a.cmp(&b) ==
  a.encode().cmp(&b.encode())`, including `g1.u64::MAX` vs `g2.0`); `encode_decode_round_trip`;
  `decode_rejects_bad_length_and_version`; `display_from_str_round_trip` (`"g8.103"`); `from_str_rejects`
  (`"8.103"`, `"g8"`, `"g-1.2"`, `"g1.2x"`); `defaults_validate`; `validate_rejects_each_rule` (one case per rule);
  `effective_reap_roll_clamps` (ttl 1 min -> 10 s, 24 h -> 10 min, 1 h -> 225 s).
- [ ] Run `cargo test -p durable-log position options` : FAIL (not implemented).
- [ ] Implement; run again: PASS. Commit `Position, errors and options`.

### Unit B (parallel): on-disk format

**Files:** `src/format/{crc,header,frame,generations,names}.rs` (unit tests in each).

**Produces** (all `pub(crate)`; layouts are spec 5.1-5.6 with the byte offsets fixed here):

```rust
// crc.rs — CRC-32C seeded with the salt: crc32c over salt.to_le_bytes() then each part.
pub fn salted(salt: u64, parts: &[&[u8]]) -> u32;

// names.rs
pub const MAIN_DIR: &str = "main"; pub const REAP_DIR: &str = "reap";
pub const GENERATIONS: &str = "generations"; pub const LOCK: &str = "LOCK";
pub fn segment_name(id: u64) -> String;           // "{id:020}.seg"
pub fn temp_name(id: u64) -> String;              // "{id:020}.seg.tmp"
pub fn parse_segment_name(name: &str) -> Option<SegName>;  // SegName::Segment(id) | SegName::Temp(id)

// header.rs — 64 bytes: magic "DLOGSEG\0" @0 | version u16 @8 (=1) | kind u8 @10 | reserved u8 @11 |
// crc u32 @12 (salted over bytes 0..12 and 16..64, salt = the header's own salt field) | id u64 @16 |
// salt u64 @24 | generation u64 @32 | first_seq u64 @40 | activated_at i64 @48 | expires_at i64 @56.
pub const HEADER_LEN: u64 = 64;
pub enum SegmentKind { Main = 1, Reap = 2 }
pub struct Activation { pub generation: u64, pub first_seq: u64, pub activated_at: i64, pub expires_at: i64 }
pub struct SegmentHeader { pub kind: SegmentKind, pub id: u64, pub salt: u64, pub activation: Option<Activation> }
impl SegmentHeader { pub fn encode(&self) -> [u8; 64]; pub fn decode(b: &[u8; 64]) -> HeaderParse; }
pub enum HeaderParse { Valid(SegmentHeader), AllZero, Damaged, UnsupportedVersion(u16) }
// activation None <=> generation, first_seq, activated_at, expires_at all zero ("spare").

// frame.rs — main and reap frames share a 28-byte header; frames start at 8-byte aligned offsets.
// main: magic u16 @0 (0xD1A6) | kind u8 @2 | codec u8 @3 (0) | len u32 @4 | generation u64 @8 | seq u64 @16 |
//       crc u32 @24 (salted over bytes 0..24 and the payload)
// reap body: magic u16 @0 (0xD1A7) | reserved u16 @2 | len u32 @4 | generation @8 | seq @16 | crc @24
pub const FRAME_HEADER: usize = 28;
pub fn frame_len(payload_len: usize) -> usize;   // align8(28 + payload_len)
pub enum FrameKind { Record = 1, ReapRef = 2, Checkpoint = 3, Reaped = 4, GenerationStart = 5 }
pub struct ReapRef { pub reap_id: u64, pub offset: u64, pub len: u32, pub expiry: i64 }          // 28 bytes
pub struct CheckpointState { pub certified_generation: u64, pub certified_seq: u64, pub segment_id: u64,
    pub end_offset: u64, pub reaped_through: u64, pub next_reap_id: u64, pub clock_reading: i64 }  // 56 bytes
pub struct GenerationStart { pub generation: u64, pub first_seq: u64, pub prev_generation: u64,
    pub prev_last_seq: u64, pub state: CheckpointState }                                          // 88 bytes
pub enum Payload<'a> { Record(&'a [u8]), ReapRef(ReapRef), Checkpoint(CheckpointState), Reaped { through: u64 },
    GenerationStart(GenerationStart) }
pub struct MainFrame<'a> { pub generation: u64, pub seq: u64, pub payload: Payload<'a> } // seq 0 for no-seq kinds
pub fn encode_main(salt: u64, f: &MainFrame<'_>, out: &mut Vec<u8>);   // appends frame + zero padding
pub fn encode_reap_body(salt: u64, generation: u64, seq: u64, body: &[u8], out: &mut Vec<u8>);
pub enum HeadParse { Frame { kind: u8, len: u32, generation: u64, seq: u64 }, Zero, Invalid }
pub fn parse_head(salt: u64, head: &[u8; 28], expect_reap: bool) -> HeadParse;  // magic/kind checks only
pub fn check_frame(salt: u64, head: &[u8; 28], payload: &[u8]) -> bool;         // CRC
pub fn decode_payload(kind: u8, payload: &[u8]) -> Option<Payload<'_>>;         // None: unknown kind or bad size
// Callers read the 28-byte head, check len against max_record and bytes left, then read the payload.

// generations.rs — header 32 bytes: magic "DLOGGEN\0" @0 | version u16 @8 | reserved u16 @10 | crc u32 @12
// (salted over 0..12 and 16..32) | salt u64 @16 | reserved u64 @24. Entries 32 bytes each from offset 32:
// generation u64 @0 | first_seq u64 @8 | reserved 12 bytes @16 | crc u32 @28 (salted over 0..28).
pub struct GenEntry { pub generation: u64, pub first_seq: u64 }
pub struct Generations { pub salt: u64, pub entries: Vec<GenEntry>, pub torn_tail: bool }
impl Generations {
    pub fn create(storage: &dyn Storage, path: &Path, salt: u64) -> Result<Generations>; // write, sync
    pub fn load(storage: &dyn Storage, path: &Path) -> Result<Generations>;   // bad last entry -> torn_tail
    pub fn append(&mut self, storage: &dyn Storage, path: &Path, e: GenEntry) -> Result<()>;
        // writes at 32 + 32 * entries.len(), overwriting a torn entry, then sync_data; clears torn_tail
    pub fn classify(&self, p: Position, current_next_seq: u64) -> PosClass;
}
pub enum PosClass { Survived, Lost { ended_at: Option<Position> }, Unknown }
// classify: generation g with entry index i. Unknown if g has no entry, seq < its first_seq, or (g is the last
// entry and seq >= current_next_seq). Lost if a next entry exists and seq >= next.first_seq; ended_at is the last
// surviving position of g (next.first_seq - 1 in g, None if g issued nothing). Otherwise Survived.
```

- [ ] **Tests first:** `crc_depends_on_salt`; `header_round_trip_spare_and_active`; `header_all_zero_is_allzero`;
  `header_one_flipped_bit_is_damaged` (every bit of the 64 bytes); `header_future_version`; `frame_round_trip_each_kind`
  (incl. zero-length record); `frame_len_aligns` (payload 0 -> 32, 4 -> 32, 5 -> 40); `zeros_parse_as_zero`;
  `flipped_bit_fails_crc` (every bit of a 40-byte frame); `wrong_salt_fails_crc`; `unknown_kind_decodes_none`;
  `generations_create_load_append`; `generations_torn_last_entry_is_overwritten` (corrupt last entry's crc, load ->
  `torn_tail`, append -> reload has the new entry last and no torn tail); `generations_damaged_middle_is_corrupt`;
  `classify_cases` (survived, lost with ended_at, lost with nothing issued, unknown generation, unknown future seq).
  Generations tests use `SimStorage` (unit C) or `RealStorage` on a temp dir; start with `RealStorage` if unit C is
  not merged yet.
- [ ] Run `cargo test -p durable-log format`: FAIL. Implement. PASS. Commit `On-disk format`.

### Unit C (parallel): storage seam, real and simulated

**Files:** `src/storage/{mod,real,sim}.rs`; `tests/sim_storage.rs` (feature `fault-injection`).

**Produces:**

```rust
pub trait Storage: Send + Sync + 'static {
    fn create_dir(&self, path: &Path) -> io::Result<()>;              // AlreadyExists is an error
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn list(&self, dir: &Path) -> io::Result<Vec<String>>;            // file names, sorted
    fn exists(&self, path: &Path) -> io::Result<bool>;
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>>; // WouldBlock if held
    fn fs_type(&self, path: &Path) -> Option<String>;                 // real: from /proc/self/mountinfo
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

#[cfg(feature = "fault-injection")]
pub struct SimStorage { /* Arc<Mutex<Model>> */ }
impl SimStorage {
    pub fn new() -> SimStorage;
    pub fn kill(&self);                    // process kill: every handle opened so far fails all later calls with
                                           // io::Error::other("killed"); locks released; cache kept and still dirty
    pub fn power_loss(&self, seed: u64);   // kill, then for each file keep a seeded subset of unsynced 512-byte
                                           // sectors, and a seeded subset of un-synced directory operations
                                           // applied in order (create, rename, remove); cache := disk
    pub fn fail_next(&self, op: SimOp, path_contains: &str, kind: io::ErrorKind); // one-shot injection
    pub fn short_write_next(&self, path_contains: &str, keep: usize);  // writes `keep` bytes, then errors
    pub fn flip_bit(&self, path: &Path, offset: u64, bit: u8);         // in cache and disk
    pub fn read_disk(&self, path: &Path) -> Option<Vec<u8>>;            // durable bytes, for assertions
    pub fn op_count(&self, op: SimOp) -> u64;
}
pub enum SimOp { Write, SyncData, SyncDir, Rename, Remove, Create, Read }
```

Model rules (spec 16): writes go to the cache and mark sectors dirty. `sync_data` copies the file's dirty sectors to
disk and clears them. A **failed** `sync_data` (injected) marks the file's dirty sectors clean but does **not** copy
them: the cache still returns the new bytes, the disk keeps the old ones, and a later `sync_data` writes nothing
(Linux behavior). `create_dir`, `CreateNew`, `rename` and `remove_file` change the cached namespace at once and are
durable only after `sync_dir` of the parent. A file created but not yet durable in its directory loses its name on
power loss even if its data was synced.

- [ ] **Tests first** (`tests/sim_storage.rs`): `synced_data_survives_power_loss`; `unsynced_data_may_vanish`
  (over 200 seeds: some keep, some lose, never bytes that were never written); `kill_keeps_cache_and_dirtiness`
  (write, kill, reopen handle, read new bytes; then `power_loss` may still lose them); `old_handles_fail_after_kill`;
  `failed_sync_leaves_clean_unwritten_pages` (inject SyncData failure; read returns new bytes; next sync succeeds;
  `read_disk` shows old bytes); `rename_needs_dir_sync`; `create_needs_dir_sync`; `lock_is_exclusive_and_released_on_kill`;
  `short_write_writes_prefix`. Real storage, in-file: `real_lock_is_exclusive` (second `try_lock` is WouldBlock),
  `real_fs_type_is_some`.
- [ ] Run `cargo test -p durable-log --features fault-injection --test sim_storage`: FAIL. Implement. PASS. Commit
  `Storage seam with a simulated page cache and disk`.

### Unit D (parallel): clock and failure points

**Files:** `src/clock.rs`, `src/failpoint.rs` (unit tests in each).

**Produces:**

```rust
pub trait Clock: Send + Sync + 'static {
    fn wall_nanos(&self) -> i64;                          // unix epoch nanos
    fn now(&self) -> Duration;                            // monotonic, arbitrary origin
    fn sleep_until(&self, deadline: Duration, kick: &Kick) -> Wake;
}
pub enum Wake { Deadline, Kicked }
pub struct Kick { /* Mutex<bool> + Condvar */ }
impl Kick { pub fn new() -> Kick; pub fn kick(&self); }   // a kick before sleep_until is not lost
pub struct SystemClock;                                  // SystemTime + Instant; sleep via Condvar::wait_timeout
#[cfg(feature = "fault-injection")]
pub struct TestClock { /* wall, mono, sleepers */ }
impl TestClock { pub fn new(wall_nanos: i64) -> Arc<TestClock>; pub fn advance(&self, d: Duration);
                 pub fn set_wall(&self, wall_nanos: i64); }  // advance wakes sleepers whose deadline passed
pub(crate) struct JournalClock { clock: Arc<dyn Clock>, base_wall: i64, base_mono: Duration }
impl JournalClock {
    pub fn new(clock: Arc<dyn Clock>, last_reading: i64) -> JournalClock;
    pub fn now_wall(&self) -> i64;                        // max(clock.wall, base_wall + (clock.now() - base_mono))
}

// failpoint.rs
pub struct FailPoints { /* name -> (action, remaining hits) */ }
pub enum FailAction { Error(io::ErrorKind), Panic, Abort }
impl FailPoints {
    pub fn new() -> Arc<FailPoints>;
    pub fn set(&self, name: &'static str, action: FailAction, after_hits: u64);  // fires on hit after_hits+1
    pub fn from_env(var: &str) -> Arc<FailPoints>;        // "site:error|panic|abort:N,..."
    pub fn hits(&self, name: &str) -> u64;
}
pub(crate) fn hit(fp: &FailPoints, name: &'static str) -> io::Result<()>;  // feature off: always Ok, no counting
```

Failure point names (used by later gates, fixed here): `writer.after_reap_write`, `writer.before_reply`,
`writer.activate_header`, `sync.after_capture`, `sync.between_reap_and_main`, `sync.before_publish`,
`preparer.after_fill`, `preparer.after_sync`, `preparer.after_rename`, `reaper.after_marker`,
`reaper.before_dir_sync`, `recovery.after_validate`, `recovery.after_repair`, `recovery.after_sync`,
`recovery.after_reap_cleanup`.

- [ ] **Tests first:** `journal_clock_never_goes_back` (set_wall backwards; now_wall does not decrease);
  `journal_clock_runs_after_forward_jump_corrected` (last_reading = far future, wall corrected: now_wall advances by
  exactly the TestClock monotonic advance); `kick_before_sleep_wakes`; `test_clock_advance_wakes_deadline`;
  `failpoint_fires_after_n_hits`; `failpoint_env_parse`; `failpoint_disabled_is_noop` (`#[cfg(not(feature))]`).
- [ ] Run, FAIL, implement, PASS. Commit `Clock and failure points`.

### Gate 1 teeth

| Seeded bug | Test that must fail |
|---|---|
| `encode` uses little-endian | `encode_sorts_like_ord` |
| Failed `sync_data` in the model copies pages to disk | `failed_sync_leaves_clean_unwritten_pages` |
| Rename durable without `sync_dir` | `rename_needs_dir_sync` |
| CRC not seeded with salt | `wrong_salt_fails_crc` |
| `JournalClock` returns `clock.wall` only | `journal_clock_never_goes_back` |

Long-run command: `DLOG_SEEDS=5000 cargo test -p durable-log --features fault-injection --test sim_storage`.

---

## Gate 2: Write path (new journal, single main log)

Threads, admission, the sync and barrier, sticky failure, shutdown. Open handles only an empty or absent directory
(an existing journal returns `UnsupportedFormat { detail: "recovery arrives in gate 3" }` until G3). Review
question: can any append be acknowledged, certified or published out of order, and can any waiter hang?

### Unit A (parallel): preparer

**Files:** `src/preparer.rs` (unit tests with `SimStorage`).

**Produces:**

```rust
pub(crate) struct Spare { pub id: u64, pub file: Arc<dyn StorageFile>, pub size: u64 }
pub(crate) enum SpareError { DiskFull, Stopped }
pub(crate) struct Preparer { /* Mutex<State> + Condvar, thread handle */ }
impl Preparer {
    pub fn start(env: &Env, dir: &Path, kind: SegmentKind, salt: u64, next_id: u64, size: u64,
                 spares: usize, existing: Vec<Spare>,                // existing pristine spares found at open
                 on_failure: Arc<dyn Fn(FailCause) + Send + Sync>) -> Preparer;
    pub fn take(&self) -> Result<Spare, SpareError>;                 // blocks until one is ready
    pub fn disk_full(&self) -> bool;
    pub fn prepare_sized(&self, size: u64) -> Result<Spare, SpareError>;  // used by G5 for large reap bodies
    pub fn stop(self);
}
pub(crate) struct Env { pub storage: Arc<dyn Storage>, pub clock: Arc<dyn Clock>, pub failpoints: Arc<FailPoints> }
```

Steps per spare (spec 6.3): `CreateNew` `<id>.seg.tmp`; write the spare header, then zeros to `size` in 1 MiB
chunks with `sync_data` every 8 MiB; `sync_data`; rename to `<id>.seg`; `sync_dir`; queue. `ENOSPC` (or
`io::ErrorKind::StorageFull`) on any step: remove the temp file, set `disk_full`, retry with backoff (1 s doubling to
30 s, via `Clock::sleep_until` so tests advance a `TestClock`); clear `disk_full` when a spare is queued. Any other
error: call `on_failure`. Failure points `preparer.after_fill`, `preparer.after_sync`, `preparer.after_rename`.

- [ ] **Tests first:** `keeps_spares_ready` (take returns ids n, n+1 with spare headers and zero bodies on disk after
  `power_loss`); `spare_is_durable_before_take` (power loss right after `take` returns: the file, its name and its
  zeros are on disk); `enospc_is_retried_not_fatal` (inject StorageFull on Create: `disk_full()` true, no failure
  hook call, after `TestClock::advance` a spare arrives and `disk_full()` is false); `temp_removed_after_enospc`;
  `other_errors_call_failure_hook`.
- [ ] FAIL, implement, PASS. Commit `Spare segment preparer`.

### Unit B (parallel): shared state and sync thread

**Files:** `src/state.rs`, `src/sync.rs` (unit tests with `SimStorage` and hand-driven bookkeeping).

**Produces:**

```rust
pub(crate) enum Lifecycle { Open, Closing, Closed, Failed(Arc<FailCause>) }
pub(crate) struct DurableState { pub durable: Option<Position>, pub failed: Option<Arc<FailCause>> }
pub(crate) struct Visible { pub last: Option<Position>, pub segment_id: u64, pub end_offset: u64 }
pub(crate) struct DirtyFile { pub kind: SegmentKind, pub id: u64, pub file: Arc<dyn StorageFile>,
                              pub written: u64, pub synced: u64, pub active: bool }
pub(crate) struct Book { pub files: Vec<DirtyFile>, pub visible_pos: Option<Position>,
                         pub unsynced_bytes: u64, pub checkpoint_pending: bool }
pub(crate) struct Shared {
    pub lifecycle: Mutex<Lifecycle>,
    pub durable: tokio::sync::watch::Sender<DurableState>,
    pub visible: tokio::sync::watch::Sender<Visible>,
    pub book: Mutex<Book>,          // held for microseconds, never across I/O
    pub sync_kick: Kick,
    pub synced_offsets: tokio::sync::watch::Sender<u64>,   // bumps after every completed sync (internal waiters)
}
impl Shared {
    pub fn fail(&self, cause: FailCause);          // first call wins: Lifecycle::Failed, durable.failed set; later
                                                   // calls ignored; never clears
    pub fn check_open(&self) -> Result<()>;        // Closed / Failed errors
}
pub(crate) fn run_sync(shared: Arc<Shared>, env: Env, opts: SyncOpts, to_writer: WriterHandle);
pub(crate) struct SyncOpts { pub interval: Duration, pub trigger_bytes: u64 }
```

Algorithm (spec 6.4): fixed-rate ticks via `Clock::sleep_until(next, &shared.sync_kick)`, `next += interval` and
skip missed ticks. On wake: lock `book`; if no file has `written > synced`, unlock and continue; else capture
`(visible_pos, [(file, written)])`, unlock; `sync_data` each captured reap file, then each main file (failure points
`sync.after_capture`, `sync.between_reap_and_main`); on any error `shared.fail(..)` and exit; lock `book`, set
`synced = max(synced, captured written)`, drop inactive fully-synced files, recompute `unsynced_bytes`; if
`visible_pos > durable`: send `WriterMsg::Checkpoint(state)` to the writer (only if `!checkpoint_pending`; set it),
failure point `sync.before_publish`, then publish `durable`. Bump `synced_offsets`. Exit when lifecycle is `Closed`
or `Failed` after a final pass.

- [ ] **Tests first:** `publishes_only_captured_prefix` (a write recorded after capture is not covered by the
  published position); `syncs_reap_before_main` (SimStorage op order); `failed_sync_is_sticky` (inject one SyncData
  error; `durable.failed` set; a later dirty file never advances `durable`); `idle_does_not_sync` (no dirty file:
  `op_count(SyncData)` unchanged after many `TestClock::advance`); `kick_syncs_without_tick`; `missed_ticks_skipped`
  (advance 10 intervals at once: one sync, not ten).
- [ ] FAIL, implement, PASS. Commit `Shared state and sync thread`.

### Unit C (after A and B): writer, journal API, shutdown

**Files:** `src/writer.rs`, `src/journal.rs`; tests `tests/write_path.rs` (feature `fault-injection`),
`tests/open_errors.rs`.

**Consumes:** units A, B; G1 everything.

**Produces (public, spec 13; reads, follow and reap arrive later):**

```rust
pub enum Class { Durable, Reapable }
pub struct Journal { inner: Arc<Inner> }          // Clone + Send + Sync
impl Journal {
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Journal>;
    #[cfg(feature = "fault-injection")] #[doc(hidden)]
    pub fn open_with(dir: impl AsRef<Path>, options: Options, env: TestEnv) -> Result<Journal>;
    pub async fn append(&self, record: Vec<u8>, class: Class) -> Result<Position>;
    pub async fn append_observed(&self, record: Vec<u8>, class: Class,
        observer: impl FnOnce(Position) + Send + 'static) -> Result<Position>;
    pub async fn append_durable(&self, record: Vec<u8>, class: Class) -> Result<Position>;
    pub async fn wait_durable(&self, position: Position) -> Result<()>;
    pub fn durable(&self) -> Option<Position>;
    pub fn info(&self) -> Info;
    pub async fn close(self) -> Result<()>;
}
pub struct Info { pub generation: Generation, pub fs_type: Option<String>, pub spare_waits: u64,
                  pub syncs: u64, pub appends: u64 }
#[cfg(feature = "fault-injection")]
pub struct TestEnv { pub storage: Arc<SimStorage>, pub clock: Arc<TestClock>, pub failpoints: Arc<FailPoints> }
pub(crate) enum WriterMsg { Append(Request), Checkpoint(CheckpointState), Reaped(u64), Stop }
pub(crate) struct WriterHandle { tx: std::sync::mpsc::Sender<WriterMsg> }
```

Behavior:
- Admission (spec 6.1): `tokio::sync::Semaphore` with `queue_bytes` permits; acquire `record.len() + 64` before
  sending; the permit is released by the writer after the write. Refusals before acceptance: `TooLarge`, `Closed`,
  `Failed`, `NoReapTtl` (reapable without TTL; in G2 every `Reapable` append is `NoReapTtl` unless a TTL is set, in
  which case `UnsupportedFormat { detail: "reapable records arrive in gate 5" }`), `NoSpace` while
  `preparer.disk_full()` and the writer has set its `full` flag.
- Writer loop (spec 6.2): blocking `recv`, then `try_recv` until `max_batch_bytes`; per request: fit check (main
  frame plus 128 reserved bytes), rollover through `Preparer::take` (write the batch so far first; `DiskFull` ->
  `NoSpace` for this and every accepted request behind it, no seq consumed, set `full`); assign seq; run the observer
  under `catch_unwind` (a panic refuses the append with `Error::ObserverPanicked`, a variant unit A defines), seq not
  consumed on panic; encode. Then one `write_all_at` per file; on error
  `shared.fail`, every request in the batch and queue gets `Failed`. After success: update `book` (written offsets,
  `visible_pos`, `unsynced_bytes`; kick sync if `unsynced_bytes >= sync_trigger_bytes`), publish `visible`, failure
  point `writer.before_reply`, reply.
- Rollover: `take` a spare, write its activation header (failure point `writer.activate_header`), write an opening
  `Checkpoint` frame with the latest certified state, mark the old file inactive in `book`.
- `WriterMsg::Checkpoint(s)`: write a `Checkpoint` frame (may use the reserved tail), update `book`, clear
  `checkpoint_pending`.
- New journal open: `create_dir` the journal dir if absent (parent must exist), `try_lock(LOCK)` -> `Locked`,
  `create_dir` `main/` and `reap/`, a random salt with no extra dependency (hash the clock's wall time and the
  process id with a fresh `std::collections::hash_map::RandomState`; never 0), `Generations::create`,
  append entry `{1, 1}`, `sync_dir` the journal dir, start the preparer, take spare 1, activate with generation 1,
  write `GenerationStart`, sync it, start writer and sync threads.
- `wait_durable`: subscribe to `durable`; return when `durable >= p` (same generation in G2), `Failed` on failure.
- `close` (spec 12): `Closing`; writer drains; final sync; writer appends and syncs a final `Checkpoint`; stop
  threads; release lock. `Drop` of the last handle: set `Closing`, send `Stop`, return without joining.
- Every internal thread body runs inside `catch_unwind`; panic or early return -> `shared.fail`.

- [ ] **Tests first** (`tests/write_path.rs`, all with `TestEnv`):
  - `append_is_visible_before_durable` (append returns; `durable()` is None until a barrier forces a sync).
  - `positions_are_dense_and_ordered` (4 tasks x 200 appends; sorted positions are exactly `g1.1` ..= `g1.800`;
    `GenerationStart` has no seq).
  - `barrier_waits_for_sync` (hold sync with failure-free TestClock; `wait_durable` completes only after a kick;
    `op_count(SyncData)` increased).
  - `observer_runs_in_order_before_reply` and `observer_panic_refuses_without_consuming_seq`.
  - `size_trigger_syncs_without_tick` (never advance the clock; append 11 MiB in 1 MiB records; `durable()` reaches
    the last position under the hang guard).
  - `sync_failure_fails_waiters_and_new_appends` (inject SyncData error; pending barrier gets `Failed`; next append
    `Failed`; `durable()` never advances).
  - `write_failure_fails_batch` (short write; all callers in the batch get `Failed`).
  - `rollover_activates_spare_and_writes_opening_checkpoint` (segment_size 1 MiB; read files via `read_disk`).
  - `disk_full_returns_nospace_and_recovers` (inject StorageFull for every Create; when the active segment fills,
    appends get `NoSpace`; after clearing injection and advancing the clock, appends succeed; no seq gap).
  - `close_drains_and_certifies` (after `close`, `read_disk` of the last segment ends with a `Checkpoint` naming the
    last position).
  - `drop_without_close_does_not_block` (drop inside a tokio task; the task completes; journal threads exit).
  - `second_open_is_locked`.
  - RF1 `zero_and_max_size_records` (zero-length and `max_record` append; `max_record + 1` is `TooLarge`; the next
    append gets the next seq).
  - RF2 `cancelled_appends_keep_order` (1,000 appends wrapped in `tokio::select!` against a random oneshot; the
    accepted ones, read back via `read_disk` frame scan, are dense and in acceptance order).
  - `tests/open_errors.rs` RF3: `open_on_a_file_is_io_error`, `open_with_missing_parent_is_io_error`,
    `open_read_only_dir_is_io_error` (real storage, temp dir, `chmod 0555`; skipped when running as root); each
    asserts `Error::Io { path, .. }` and no new files.
- [ ] FAIL, implement, PASS. Commit `Writer, journal API and shutdown`.

### Gate 2 teeth

| Seeded bug | Test that must fail |
|---|---|
| Publish `durable` before `sync_data` | `publishes_only_captured_prefix` |
| Sync main files before reap files | `syncs_reap_before_main` |
| Clear `Failed` after a later good sync | `failed_sync_is_sticky` |
| Reply before `write_all_at` returns | `write_failure_fails_batch` |
| Preparer skips `sync_dir` after rename | `spare_is_durable_before_take` |
| Observer panic consumes the seq | `observer_panic_refuses_without_consuming_seq` |

Long-run command: `for i in $(seq 1 50); do cargo test -q -p durable-log --features fault-injection --test
write_path || break; done` (50 clean runs; any failure is root-caused, not retried).

---

## Gate 3: Recovery, inspection and the crash harness (parallel with Gate 4)

Reopen an existing journal (spec 8, steps 1-7 and 9; reap rules in step 5 and 8 arrive in G5), earlier-generation
positions for barriers, the inspector, and the witness-driven crash tests. Review question: is there any kill,
power-loss or failed-sync sequence that loses a certified record, accepts corruption at or below the certified
position, or refuses a journal that should open?

### Unit A (parallel): recovery and inspection

**Files:** `src/recovery.rs`, `src/inspect.rs`, `examples/inspect.rs`, `src/journal.rs` (open path); tests
`tests/recovery.rs`.

**Produces:**

```rust
pub(crate) enum Mode { Repair, Inspect }
pub(crate) struct SegMeta { pub id: u64, pub generation: u64, pub first_seq: u64, pub size: u64 }
pub(crate) struct Recovered {
    pub salt: u64, pub generations: Generations, pub catalog: Vec<SegMeta>,      // activated main segments
    pub certified: CheckpointState, pub last: Option<Position>, pub end: (u64, u64), // (segment id, offset) of E
    pub spares: Vec<u64>, pub next_main_id: u64, pub problems: Vec<String>,        // problems: Inspect only
}
pub(crate) fn recover(env: &Env, dir: &Path, opts: &Options, mode: Mode) -> Result<Recovered>;
pub fn inspect(dir: impl AsRef<Path>) -> Result<InspectReport>;
pub struct InspectReport { pub segments: Vec<SegmentReport>, pub generations: Vec<(Generation, u64)>,
    pub certified: Option<Position>, pub last: Option<Position>, pub problems: Vec<String> }
pub struct SegmentReport { pub path: PathBuf, pub kind: &'static str, pub id: u64, pub state: &'static str,
    pub frames: u64, pub first: Option<Position>, pub last: Option<Position> }
```

Implement spec 8 steps 1-7 and 9 exactly, in that order, with the failure points `recovery.after_validate`,
`recovery.after_repair`, `recovery.after_sync`. Notes that pin choices:
- Walk start: the segment named by the highest valid certified state among the last activated segment's opening
  `Checkpoint` and its predecessors (step 3).
- Prefix rule (step 4): generation equal to the current, seq = previous + 1 for `Record`/`ReapRef`, a
  `GenerationStart` must carry a strictly higher generation and `first_seq = previous seq + 1`.
- Corruption scan above E (step 5): every 8-byte offset of E's segment after E and of every later non-pristine
  segment; a frame head with valid magic and kind `Checkpoint`, a payload that passes `check_frame`, and a certified
  position above E's position -> `Corrupt`.
- Repair (step 6): zero non-zero 64 KiB chunks after E in E's segment, `sync_data`; remove later non-pristine
  segments from the highest id down; `sync_dir(main/)`.
- Recovery sync (step 7): rewrite the accepted bytes from the certified offset to E (read them, `write_all_at` the
  same bytes), and the activated headers in that range, then `sync_data` each, then `sync_dir` both directories.
- Generation start (step 9 and 5.5): new generation = max(table, highest seen) + 1; append table entry; write
  `GenerationStart` with `prev_*` and the certified state; sync; then start threads. Existing pristine spares are
  passed to the preparer.
- `wait_durable` for an earlier generation uses `Generations::classify`: `Survived` -> Ok at once,
  `Lost` -> `PositionLost`, `Unknown` -> `UnknownPosition`.
- `Mode::Inspect`: no lock, read-only opens, collect problems instead of returning at the first, no repair, no sync.
- `examples/inspect.rs`: `inspect <dir>` prints the report, one line per segment and problem; never payload bytes.

- [ ] **Tests first** (`tests/recovery.rs`, `TestEnv`):
  - `clean_close_reopen_continues` (close, reopen: generation 2, first new record `g2.{n+1}`, all old positions
    `Survived`).
  - `kill_reopen_keeps_visible_records` (kill after appends without sync; reopen; the records are there, because the
    cache survived).
  - `kill_then_power_loss_keeps_barrier_records` (spec finding 1: kill with dirty tail; reopen; append + barrier;
    `power_loss(seed)`; reopen: everything confirmed before the power loss is present) over 500 seeds.
  - `failed_sync_then_restart_does_not_certify_lost_pages` (spec 7: inject SyncData error; journal fails; drop;
    reopen; barrier on a new record; power loss; reopen: no certified record is missing) over 500 seeds.
  - `torn_tail_is_zeroed_and_rollover_stays_healthy` (builder-check case: power loss tears the tail; reopen; append
    until rollover; reopen again: opens without `Corrupt`; the sealed segment's bytes after its last frame are zero).
  - `corruption_below_certified_is_corrupt` (flip a bit inside a certified frame; reopen -> `Corrupt` naming the
    segment and offset); `corruption_above_certified_is_torn_tail` (flip a bit in an uncertified frame -> opens,
    prefix ends there).
  - `later_checkpoint_above_e_is_corrupt` (zero a certified frame's bytes on disk; reopen -> `Corrupt`).
  - `damaged_trailing_header_with_frames_is_corrupt`; `spare_between_activated_above_certified_ends_prefix`.
  - `crash_during_recovery_then_recover` (failure points `recovery.after_validate`, `after_repair`, `after_sync`
    with `Abort` replaced by `Error` in-process: reopen fails; reopen again succeeds with the same records).
  - `generation_never_reused` (crash between table append and `GenerationStart`; next open uses a higher number).
  - `barrier_on_earlier_generation` (survived -> Ok, lost -> `PositionLost`, unknown -> `UnknownPosition`).
  - RF4 `reopen_with_new_segment_size` (old segments keep size, new spares use the new one).
  - `inspect_never_writes` (SimStorage `op_count` of Write, Create, Rename, Remove, SyncData, SyncDir are unchanged).
- [ ] FAIL, implement, PASS. Commit `Recovery and inspection`.

### Unit B (parallel): witness and crash drivers

**Files:** `tests/support/mod.rs`, `tests/crash_sim.rs`, `tests/crash_process.rs`, `tests/bin/crash_child.rs`
(a `[[test]]` target with `harness = false` that runs a writer loop; declared in `Cargo.toml`).

**Produces:**

```rust
pub struct Witness { /* acked: Vec<(Position, Vec<u8>)>, barriers: Vec<Position>, inflight: Vec<Vec<u8>> */ }
impl Witness {
    pub fn acked(&mut self, p: Position, bytes: Vec<u8>);
    pub fn barrier(&mut self, p: Position);
    pub fn inflight(&mut self, bytes: Vec<u8>);          // append failed or was cancelled after acceptance
    pub fn check(&self, after: &[(Position, Vec<u8>)], durable_before: Option<Position>, new_generation: Generation)
        -> Result<(), String>;                            // the invariants listed below
}
pub fn scan_records(storage: &SimStorage, dir: &Path) -> Vec<(Position, Vec<u8>)>;  // via inspect + read_disk,
                                                                                     // until G4's read exists
```

Invariants checked (spec 16): every barrier-confirmed and every position `<= durable_before` is present and
byte-identical; survivors are a prefix of the acked order (gaps only for reaped records, from G5); an in-flight
record is present or absent, nothing else appears; the new generation is higher; no acked position names different
bytes after the crash.

- `tests/crash_sim.rs`: `power_loss_witness` (seeded loop, `DLOG_SEEDS` env, default 300: random appends, barriers,
  rollovers with 1 MiB segments, then `power_loss(seed)` or `kill()` then `power_loss`, reopen, `check`);
  `failpoint_witness` (for each failure point name from G1 unit D that exists by now: fire it once at a seeded hit
  count, reopen, `check`).
- `tests/crash_process.rs`: `sigkill_child_witness` (spawn `crash_child` with a temp dir and a seed; it appends and
  prints `ACK <position> <len> <crc>` / `BARRIER <position>` lines; the parent reads N lines, sends SIGKILL to the
  child's exact PID via `Child::kill`, reopens with real storage, checks the witness; 50 iterations);
  `abort_at_failpoint_witness` (child started with `DLOG_FAILPOINT=sync.before_publish:abort:K`).
- [ ] Write the drivers against the G2 API plus unit A's signatures; run: they compile and FAIL until unit A lands.
- [ ] After unit A merges into the gate branch: PASS. Commit `Witness and crash tests`.

### Gate 3 teeth

| Seeded bug | Test that must fail |
|---|---|
| Skip the rewrite before the recovery sync | `failed_sync_then_restart_does_not_certify_lost_pages` |
| Skip the recovery sync | `kill_then_power_loss_keeps_barrier_records` |
| Skip zeroing the torn tail | `torn_tail_is_zeroed_and_rollover_stays_healthy` |
| Strict rules above the certified position | `spare_between_activated_above_certified_ends_prefix` |
| Treat zeros at or below certified as end of data | `later_checkpoint_above_e_is_corrupt` |
| Step over a damaged trailing header | `damaged_trailing_header_with_frames_is_corrupt` |
| Reuse the table's generation | `generation_never_reused` |
| Write the `Checkpoint` before its sync (in `sync.rs`) | `power_loss_witness` |

Long-run command: `DLOG_SEEDS=20000 cargo test --release -p durable-log --features fault-injection --test crash_sim`
and `cargo test --release -p durable-log --features fault-injection --test crash_process`.

---

## Gate 4: Readers and followers (parallel with Gate 3)

Review question: can a reader see N+1 without N, read past what is visible, miss a wake-up, or hold unbounded file
handles?

### Unit A: reads, handle cache, index

**Files:** `src/read.rs`, `src/journal.rs` (wire `read`, `latest`); tests `tests/read.rs`.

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
pub(crate) struct Catalog { pub main: Vec<SegMeta> }                      // published by the writer on rollover
pub(crate) struct Snapshot { pub visible: Visible, pub catalog: Arc<Catalog> }
pub(crate) struct HandleCache { /* LRU of Arc<dyn StorageFile>, cap = open_files */ }
pub(crate) struct SparseIndex { /* per segment: Vec<(seq, offset)> every 64 KiB, LRU of index_cache_segments */ }
```

Rules (spec 10): load `visible` then the catalog; never parse past `visible.end_offset` in the active segment; a
sealed segment must end in zeros and the next segment's `first_seq` must continue (else `Corrupt`); a batch always
returns at least one record when any is visible past `start` (even if it alone exceeds `max_bytes`); `next` is
`After(last returned or skipped position)`; positions of an earlier generation are resolved with
`Generations::classify` once G3 is merged (until then: same-generation only, `UnknownPosition` otherwise);
`durable` is `position <= durable()`. Reads are blocking (`pread`); document `spawn_blocking` for tokio callers.

- [ ] **Tests first:** `read_from_beginning_in_order`; `read_at_and_after`; `limits_respected_with_progress`
  (max_bytes smaller than one record still returns that record); `never_reads_past_visible` (a writer blocked at
  `writer.before_reply` has written bytes the reader must not return); `sealed_segment_continuity_checked` (flip the
  next segment's `first_seq` -> `Corrupt`); `handle_cache_is_bounded` (`open_files = 4`, 20 segments, read all:
  SimStorage open-handle count never exceeds 4 + 4 + 2); `latest_returns_last_visible`; `durable_flag`;
  `corrupt_frame_in_old_segment_is_corrupt_on_read` (flip a bit in a certified frame of a sealed segment that
  recovery never scans: `read` returns `Corrupt`, never a short or empty batch; spec 8, last paragraph);
  `index_bounds_lookup_reads` (after the first `read(At(p))` builds a segment's index, a second lookup in the same
  segment issues at most 2 `Read` ops in SimStorage); RF1 `zero_and_max_size_read_back`.
- [ ] FAIL, implement, PASS. Commit `Reads, handle cache and sparse index`.

### Unit B (after A): followers

**Files:** `src/follow.rs`; tests `tests/follow.rs`.

**Produces:**

```rust
pub struct Follower { /* Weak<Inner>, watch::Receiver<Visible>, cursor: Start */ }
impl Journal { pub fn follow(&self, start: Start) -> Follower; }
impl Follower {
    #[cfg(feature = "tokio-rt")] pub async fn next_batch(&mut self) -> Result<Option<Batch>>; // None: closed
    pub async fn changed(&mut self) -> Result<bool>;    // false: journal closed; no I/O
    pub fn read_batch(&mut self, limits: Limits) -> Result<Batch>;   // blocking
}
```

`next_batch` waits on the visible watch when caught up, then reads under `tokio::task::spawn_blocking` (spec 10).
Holds a `Weak` reference (spec 12); returns `Ok(None)` after close or when the journal is dropped.

- [ ] **Tests first:** `follower_sees_every_record_once` (writer 5,000 appends, follower collects; equal and in
  order); `slow_follower_catches_up` (follower sleeps on a held oneshot while 1,000 appends land; then gets them
  all); `follower_ends_on_close`; `follower_does_not_keep_journal_alive` (drop the last `Journal`; threads exit;
  `next_batch` returns `None`); `follower_does_not_block_close`.
- [ ] FAIL, implement, PASS. Commit `Followers`.

### Gate 4 teeth

| Seeded bug | Test that must fail |
|---|---|
| Read up to the segment end instead of `visible.end_offset` | `never_reads_past_visible` |
| Skip the sealed-segment continuity check | `sealed_segment_continuity_checked` |
| Follower subscribes after reading (race window) | `follower_sees_every_record_once` (run 200 times) |
| Handle cache never evicts | `handle_cache_is_bounded` |

Long-run command: `for i in $(seq 1 200); do cargo test -q -p durable-log --features fault-injection --test follow
|| break; done`.

When both G3 and G4 are merged: replace `scan_records` in `tests/support` with `Journal::read` and re-run the G3
long-run command once (recorded in the G5 pull request).

---

## Gate 5: Reapable records

Cross-cutting: writer, preparer, reaper, recovery and reads (spec 5.3, 8 steps 5 and 8, 9, 10). Review question: can
a secret outlive its bound on disk, an expired record become readable again, or reaping lose a non-expired record?

### Unit A: write side and reaper

**Files:** `src/reap.rs`, `src/writer.rs`, `src/preparer.rs` (reap preparer instance), `src/journal.rs`; tests
`tests/reap.rs`.

Behavior (spec 9): second `Preparer` for `reap/` with `reap_segment_size`; lazy activation; per reapable append the
body frame goes to the active reap segment only if it fits and `expiry <= expires_at`, else retire and activate the
next; `expiry = journal_clock.now_wall() + ttl` at append; bodies larger than a standard segment get
`Preparer::prepare_sized` during admission (before acceptance); `ReapRef` in main; the sync order from G2 already
syncs reap before main. Reaper thread (`run_reaper(shared, env, opts, writer)`): every `reap_interval` and once at
open, retire an active reap segment whose roll period passed; find the highest id `N` with all ids `<= N` expired
(`expires_at <= now_wall`, not active); send `WriterMsg::Reaped(N)`; wait on `synced_offsets` until the frame's
offset is synced (failure point `reaper.after_marker`); remove those files; `sync_dir(reap/)` (failure point
`reaper.before_dir_sync`). `Checkpoint` and `GenerationStart` carry `reaped_through`, `next_reap_id` and the journal
clock reading. A `Failed` journal stops reaping.

- [ ] **Tests first:** `reapable_round_trip_until_expiry`; `body_synced_before_ref` (power loss over 300 seeds: a
  surviving `ReapRef` always has its body); `expired_hidden_within_ttl` (advance the TestClock past expiry: reads
  skip it, gap kept, progress continues); `segment_unlinked_after_bound` (advance `ttl + roll + interval`: the reap
  file is gone and `Reaped` is on disk before the unlink); `idle_reaped_frame_is_synced` (no other appends after the
  reapable one; advance time; the `Reaped` frame reaches disk and the unlink happens); `expires_at_enforced_on_append`
  (append just after the roll period without a reaper pass: goes to a new segment); `large_body_gets_dedicated_segment`
  (2 MiB body; a concurrent small append completes before the large one's preparation finishes, using a held
  failure point on `preparer.after_fill`); `clock_back_never_resurrects`; `clock_forward_jump_corrected_keeps_expiring`;
  `failed_journal_stops_reaping_and_reopen_reaps`; RF4 `reopen_with_new_ttl_keeps_old_expires_at`;
  `secret_bytes_gone_from_all_files_after_reap` (requirement 31: append a reapable record holding a unique marker;
  before the bound, the marker is found in exactly one file's bytes; after the bound, `read_disk` of every file in
  the directory, main segments included, does not contain it).
- [ ] FAIL, implement, PASS. Commit `Reapable records and the reaper`.

### Unit B (after A): recovery and read rules

**Files:** `src/recovery.rs`, `src/read.rs`, `tests/support/mod.rs` (witness gaps for reaped records),
`tests/reap_recovery.rs`.

Behavior: spec 8 step 5 `ReapRef` checks (strict at or below certified, prefix end above), step 7 includes
referenced reap segments in the rewrite and sync, step 8 cleanup (delete ids `<= reaped_through`, delete never
activated, never resume, next id = max), reads treat a `ReapRef` covered by `reaped_through` as expired.

- [ ] **Tests first:** `reapref_without_body_above_certified_ends_prefix`;
  `reapref_without_body_below_certified_is_corrupt`; `resurrected_reaped_file_is_deleted` (power loss loses the
  unlink but keeps the durable `Reaped`: reopen deletes the file); `reaped_through_survives_long_idle_history`
  (marker many segments back; reopen finds it through `Checkpoint`); `reap_ids_never_reused`;
  `reap_segment_not_resumed`; RF5 `read_inside_reaped_gap_lost_and_unknown` (start at a reaped position: skipped
  with progress; at a lost position: `PositionLost`; never issued: `UnknownPosition`); the G3 crash drivers gain
  reapable appends and run with gaps allowed only for reaped records.
- [ ] FAIL, implement, PASS. Commit `Reap rules in recovery and reads`.

### Gate 5 teeth

| Seeded bug | Test that must fail |
|---|---|
| Unlink before the `Reaped` frame is durable | `segment_unlinked_after_bound` |
| Track internal waits by position instead of offset | `idle_reaped_frame_is_synced` |
| Resume a reap segment across an open | `reap_segment_not_resumed` |
| Skip the `expires_at` check | `expires_at_enforced_on_append` |
| Look up `reaped_through` only in scanned frames | `reaped_through_survives_long_idle_history` |
| Expiry uses the system clock directly | `clock_back_never_resurrects` |

Long-run command: the G3 long-run commands with reapable appends enabled (`DLOG_REAPABLE=1`).

---

## Gate 6: Qualification, benchmark and release readiness

Three parallel units, one review. Review question: is every MUST of `docs/requirements.md` met with evidence, and
does every claim in the results say measured or inferred?

### Unit A (parallel): benchmark store

**Files:** `bench/write-speed/Cargo.toml` (path dependency on the crate), `bench/write-speed/src/stores.rs` (new
`Kind::DurableLog` store named `durable-log-crate`, barrier on the same schedule as `durable-log-barrier`),
`bench/README.md`.

- [ ] Add the store; `cargo run --release -p write-speed -- run --store durable-log-crate ...` works for 5 s.
- [ ] Run `CELLS="quiet cpu-fsync" MODES=bursty STORES="durable-log-crate durable-log-nosync durable-log-prewritten"
  bench/run-phase0.sh target/bench-results/g6 30 3`, then `report`. Acceptance (spec 16): append p99 under CPU +
  fsync load within 2x of `durable-log-nosync` from the same run and at or under 100 ms; also measure the preparer's
  effect (spec 6.3) with 32 MiB segments, so rollovers happen during the run.
- [ ] Commit the store and the raw results under `docs/results/phase1-data/bench/`.

### Unit B (parallel): filesystem qualification

**Files:** `qualify/overlayfs.sh`, `qualify/xfs-loop.sh`, `qualify/dm-log-writes.sh`, `qualify/README.md`.

- [ ] `overlayfs.sh`: runs the crate's test suite (real-storage tests and `crash_process`) and a 30 s bench run
  inside a Docker container whose working directory is on the container's overlay filesystem; prints the detected
  `fs_type`. Run it and keep the output.
- [ ] `xfs-loop.sh` and `dm-log-writes.sh` (need root): create a loop device, `mkfs.xfs` / ext4, run
  `crash_process` and a bench run; `dm-log-writes` replays the log to every flush point and opens the journal at
  each, checking the witness file. Run them if a root machine is available; otherwise the results say they were not
  run and why.
- [ ] Commit scripts and outputs under `docs/results/phase1-data/qualify/`.

### Unit C (parallel): docs, CI and results

**Files:** `crates/durable-log/README.md`, crate docs in `src/lib.rs` (contract: visibility, durability, power-loss
window best effort, positions and generations, reapable bound as a target, filesystems), `.github/workflows/ci.yml`
(test matrix also runs `--features fault-injection`; a job running `DLOG_SEEDS=2000` of `crash_sim` in release),
`docs/results/phase1-durable-log.md` (requirements table: each MUST and SHOULD with the test or measurement that
shows it, measured vs inferred; line counts vs the 1,800-2,600 / 2,800-4,200 estimate; open owner decisions).

- [ ] Write; `cargo doc --no-deps -p durable-log` with `-D warnings` passes; `actionlint` passes.
- [ ] Commit.

### Gate 6 review

A whole-branch review of the crate (most capable model) against the spec and requirements, plus the gate review.
Independent verification re-runs the benchmark acceptance cell once and the G3 long-run command. Then stop and hand
the results to the owner.
