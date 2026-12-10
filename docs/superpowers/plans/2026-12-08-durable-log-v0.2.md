# durable-log v0.2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

Plan draft 3, 2026-12-08. Reviewed twice; the second round of fixes is in (see the review log at the end).

**Goal:** Build version 0.2 of the `durable-log` crate: spec revision 5 on top of the merged v1. New read and
position API, an open that writes almost nothing after a clean close, consumer control over the zero-fill, burned
positions after an observer panic, retention, and the measurements the owner asked for.

**Architecture:** v1's threads and files stay: one writer, one sync, one preparer per segment kind, one reaper,
around pre-filled segment files behind the `Storage` seam. v0.2 adds format revision 2 (two frame kinds, longer
`Checkpoint` and `GenerationStart`), a close mark and an open mark that let a clean open skip the zeroing, 1 MiB short
segments where an open needs a segment at once, and a `Trimmed` marker that makes dropping old main segments a
recovery-safe operation. Sealing (R7) is the last gate and may be dropped.

**Tech Stack:** Rust 1.98.0 (edition 2024), `tokio` (`sync`, `rt`), `crc32c`, optional `serde`; dev: `tokio`
(full), `rand 0.9`, `tempfile`, `serde_json`. No new dependency.

**Spec:** `docs/superpowers/specs/2026-12-05-durable-log-design.md` (revision 5). "Spec 8.6" means section 8,
step 6; "C7" is the clean-open step of section 8; "R10" is a row of the revision 5 change table; "Q3" is question 3
of spec section 23. Executors read the spec sections a unit names before they start it. Model for this plan:
`docs/superpowers/plans/2026-12-05-durable-log-v1.md`.

## How this plan is organized

The owner's instruction for v1 holds: steps are review gates, as few as give meaningful chunks to review, with
parallel units inside. The gates are the five of spec section 17. Each **Gate** is one branch, one pull request and
one heavy verification cycle. Units marked parallel touch disjoint files and depend only on signatures that a
unit 0 or an earlier gate committed, so they run in separate worktrees at once.

```
G1 API, no format --> G2 Format revision 2, --> G3 Retention      --> G4 Qualification, --> G5 Sealing
   change                clean open, crash       (recovery review)     benchmark, docs,      (optional: the
   unit 0, then          open without R7         unit 0, then          results               owner decides, Q3)
   A to E parallel       unit 0, A and 0b, then  A, B, C parallel,     A, B, C parallel,     unit 0, A (with B),
                         B to F parallel         then D                then D                then C and D
```

| Gate | Units | Parallel |
|---|---|---|
| 1 | 0 signatures; A `AtOrAfter`; B positions, `visible`; C filesystem class; D timing, clock; E tokio | A to E |
| 2 | 0 signatures; 0b open path split; A format; B writer and reads; C preparer; D clean open; E crash open, new journal; F drivers | A with 0b; B to F |
| 3 | 0; A trim call and writer; B recovery; C readers; D drivers | A, B, C |
| 4 | A benchmark; B guest qualification; C documentation; D measurements and results | A, B, C |
| 5 | 0; A recovery and open; B readers; C drivers; D replay, cells, results | A with B; then C with D |

The gates are serial: each changes files the next one builds on (`writer.rs`, `recovery.rs`, `open.rs`). The
parallelism is inside the gates.

### Owner questions this plan depends on

The owner said the open questions of spec 23 are not blockers. This plan takes each lean as decided. Each row names
the first gate that builds on it, so the owner can redirect before that gate starts. A different answer changes the
units named, not the gate order.

| Q | Lean taken | First used | If the owner says otherwise |
|---|---|---|---|
| Q6 | `Position::from_parts` and `parts` exist | G1 units 0, B | Drop two functions and `from_parts_round_trips` |
| Q10 | Network filesystems refused, opt-in option | G1 units 0, C | `fsclass::check` never refuses; class only |
| Q11 | `clock_checkpoint_interval` defaults to `reap_interval` | G1 units 0, D | Change one default and one test value |
| Q12 | Exposure counters in `Info` | G1 units 0, D | Drop the note (D) and three `Info` fields (unit 0) |
| Q14 | Tokio floor is "builds and passes" | G1 unit E | The script's floor becomes the lowest clean release |
| Q1 | New generation only at create and crash opens | G2 units D, F | C9 appends a table entry; R6 tests in D and F flip |
| Q2 | 1 MiB probe at a clean open | G2 unit D | Condition e becomes the full scan; G4 has the numbers |
| Q4 | Barrier on a withdrawn position is `Ok`; error gains a field | G2 units 0, B | A withdrawn set; one test flips |
| Q7 | `Prefill::Background`; a new journal starts short | G2 units 0, C, E | A full first segment; two tests flip |
| Q13 | No way back to v1 | G2 unit A | No change possible without dropping R9 and R10 |
| Q5 | Explicit trim calls only; a never-issued position refused | G3 unit A | An age option is a new unit |
| Q8 | Default `segment_size` stays 32 MiB | G4 unit C | One default, the README tables |
| Q9 | No automatic `+C` on btrfs | G4 units B, C | A cargo feature and an `ioctl`: a new unit, needs `unsafe` |
| Q15 | Both readings of the load target reported (D7) | G4 unit D | Nothing to build; the owner reads the numbers |
| Q3 | Sealing built only if the owner asks after G4 | G5 | G5 is dropped, or runs right after G4 |
| Decision 7 | The guest also runs one cold-cache clean open (spec 21, item 2) | G4 unit B | Drop the cell; warm numbers only |

Q16 (the calls open to correction, D11) is covered by Q1, Q4, Q8, Q9 and Q11.

### The gate cycle (every gate)

Execution is subagent-driven. The coordinator does unit 0 and the merges; it writes no unit code.

1. Branch `v02-gN-<name>` from `main` (the spec and this plan are merged there first). Unit 0, if the gate has one,
   is committed on the gate branch by the coordinator before any unit starts.
2. Each unit runs in its own worktree agent on a branch from the gate branch, test-first, and commits on its own.
   The coordinator merges each unit into the gate branch with `git merge --no-ff`. Units marked "after X" start
   when X is merged; units that are "written against signatures" may start earlier and go green after the merge.
3. Gate checks on the gate branch, all green, in this order:
   - `cargo fmt --all -- --check`
   - `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`
   - `RUSTDOCFLAGS=-D\ warnings cargo doc --workspace --no-deps --all-features --locked`
   - `cargo check -p durable-log --no-default-features --locked`
   - `cargo test --workspace --locked` (default features: failure points compiled out)
   - `cargo test --workspace --all-features --locked`
   - `cargo test -p durable-log --features fault-injection --locked --target x86_64-unknown-linux-musl`
   - `cargo test -p durable-log --features fault-injection --locked --target aarch64-unknown-linux-musl`
   - `bash crates/durable-log/scripts/tokio-floor.sh check` (from gate 1 on)
   - `shellcheck` on every changed script, `actionlint` if the workflow changed
   - the gate's long-run command.
4. **Teeth:** for every row of the gate's teeth table, put the bug into production code, run the named test, keep
   the failing output, revert. Results go into the pull request body. Run each test with
   `--features fault-injection`: many test modules compile only with it, and without it a row passes with 0 tests.
5. **Review:** a fresh reviewer agent on the most capable model reads the spec sections, the gate's units
   and the diff, with the gate's review question. Fix; re-review until no blocker or major finding remains.
6. **Independent verification:** another agent, from a clean clone of the gate branch, re-runs the gate checks and
   two teeth rows of its choice, and any load-bearing measurement the gate reports.
7. Pull request with the review summary, the teeth table with outputs, and line counts
   (`bash crates/durable-log/scripts/count-lines.sh`) against this plan's estimate; CI green; merge commit.
8. The coordinator adds the gate's entry to the review log at the end of this plan.

## Global Constraints

- Toolchain `1.98.0`, pinned in `rust-toolchain.toml` with clippy and rustfmt; crate edition `2024`.
- Must build and pass on `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl` (static) and
  `aarch64-unknown-linux-musl` (static). Linux only.
- No `unsafe` (workspace lint `unsafe_code = "deny"`, no exception in this crate). No new dependency without the
  owner.
- No Python in anything the build or CI runs. Shell is fine for scripts.
- Tests: no wall-clock timing assertions. Time comes from `TestClock`; order comes from held failure points and
  held requests. A hang guard (a 60 s timeout or a bounded join) may only turn a hang into a failure. Flaky tests
  are root-caused, never retried or loosened. The idle-wait rule of the v1 plan holds.
- Tests with teeth: every guard test is shown to fail with its bug put back into production code.
- Load and guest runs stop a process only by its exact PID after reading `/proc/<pid>/cmdline`; never `pkill`,
  `killall` or `pgrep -f`. Load files are deleted after each run.
- Git: merge commits only, never squash, never a bare `git stash`. Commits and pull requests carry no AI
  attribution: no `Co-Authored-By`, no session link, no "Generated with".
- Repository text: US English, plain short sentences, lines of at most 120 columns (`rustfmt.toml` has
  `max_width = 120`; Markdown and shell follow it). No machine sizes, host names or runner counts.
- This repository is public. Nothing about the consuming project goes into it: no names, paths, identifiers,
  people or hosts. Numbers a consumer reported are not this project's measurements (spec 21).
- Crate version `0.2.0`. Distribution is a git dependency (D10); nothing is published to crates.io.
- Format revision 2 (spec 5.2): this build reads everything v1 wrote and always writes revision 2 sizes. A v1 build
  must refuse a journal this build has opened with `UnsupportedFormat`; `v1_decoder_table_rejects_revision_2` pins
  that. The `generations` file keeps version 1.
- Values fixed by the spec: `SHORT_SEGMENT` 1 MiB; `OPEN_PAD` 4 KiB; reserve 192 bytes per main segment (v1: 136);
  `Checkpoint` payload 64 bytes (v1: 56); `GenerationStart` payload 104 bytes (v1: 88); close mark seq 1, open mark
  seq 2; `SEALS` is flag bit 0; the clean probe reads 1 MiB.
- Defaults (spec 13): as v1, plus `prefill` `Background`, `allow_network_fs` false, `clock_checkpoint_interval`
  none (uses `reap_interval`).
- Every claim in results and pull requests is marked measured or inferred. A load-bearing claim is re-run by
  someone other than its author before it is reported as verified.

## Review Focus

Inputs the spec implies but none of its listed tests meets. Each has its test in the owning unit, marked RF.

1. Extreme positions built with `from_parts`: `(0, 0)` and `(u64::MAX, u64::MAX)` given to `At`, `After`,
   `AtOrAfter`, `wait_durable` and `trim_before`. No panic and no overflow in `seq + 1`; `AtOrAfter((0, 0))` reads
   like `Beginning`; the maximum gives an empty batch; the others give `UnknownPosition` (G1 units A and B; G3
   unit A for the trim).
2. `/proc/self/mountinfo` as real systems write it: a mount point with an escaped space (`\040`), nested mounts
   (the longest prefix wins), a journal directory that does not exist yet (nearest existing ancestor), a path
   through a symlink. The class is that of the filesystem that will hold the files (G1 unit C).
3. A clean reopen with another `segment_size`: a kept spare of the old size is unlinked, not used, and the open
   still writes one small range (G2 unit D).
4. `prepare()` called from two clones at once, and `prepare()` racing `close`: every call returns, with `Ok` or
   `Closed`, and no spare is made twice (G2 unit C).
5. `trim_older_than(Duration::ZERO)` and `trim_older_than(Duration::MAX)`: the first drops every segment the rules
   allow, the second drops nothing; neither panics on the time arithmetic (G3 unit A).

## File map (changes against v1)

| File | Change | Gate |
|---|---|---|
| `Cargo.toml` (crate) | version `0.2.0`; tokio floor | 1 |
| `src/position.rs` | `from_parts`, `parts`; format promises in the docs | 1 |
| `src/error.rs` | helpers, `UnsupportedFilesystem`; `ObserverPanicked { position }`; `Trimmed` | 1, 2, 3 |
| `src/options.rs` | `allow_network_fs`, `clock_checkpoint_interval`; `Prefill`, `prefill` | 1, 2 |
| `src/fsclass.rs` (new) | filesystem class table, the refusal | 1 |
| `src/visible.rs` (new) | `visible`, `visible_after`, the shared position classification | 1 |
| `src/read.rs`, `src/follow.rs` | `AtOrAfter`; `Withdrawn` gaps; trim floor; seals | 1, 2, 3, 5 |
| `src/format/generations.rs` | `at_or_after_target` | 1 |
| `src/sync.rs` | pass timing, exposure; reap-first in every pass | 1, 3 |
| `src/reap.rs` | idle clock checkpoints by their own interval | 1 |
| `src/format/{frame,header}.rs` | format revision 2 | 2 |
| `src/testing.rs` | scanner kinds, fixture loader, pending fills, cached main handles, counting storage | 2, 3, 4 |
| `src/writer.rs` | `Withdrawn`; internal-frame order; close rule; short segments; `Trimmed` | 2, 3 |
| `src/preparer.rs` | short segments, prefill modes, `prepare`, kept spares | 2 |
| `src/recovery.rs` | revision 2 walk; clean or crash; gap rule and leftovers; seals | 2, 3, 5 |
| `src/open.rs` | crash open without R7; leftovers; sealing | 2, 3, 5 |
| `src/open_clean.rs` (new) | clean open, C6 to C9 | 2, 3 |
| `src/trim.rs` (new) | `trim_before`, `trim_older_than`, the trim gate | 3 |
| `src/inspect.rs`, `examples/inspect.rs` | revision 5 report fields | 2, 3, 5 |
| `src/storage/sim.rs` | settable filesystem type; subset mode for unlinks; read fence | 1, 3, 5 |
| `tests/fixtures/v1/` (new) | journals written by v1, and their generator | 2 |
| `crates/durable-log/scripts/tokio-floor.sh` (new), `.github/workflows/ci.yml` | the tokio floor and its job | 1 |
| `bench/`, `qualify/` | open-time mode, `Info` timing, replay workloads, btrfs, guest speed | 4, 5 |
| `bench/open-v1/` (new, outside the workspace), root `Cargo.toml` | v1's open time for comparison | 4 |
| `crates/durable-log/README.md`, `CHANGELOG.md` (new) | spec 20, breaking changes | 4 |
| `docs/results/phase2-durable-log.md` (new) | results | 4, 5 |

`src/journal.rs` and `src/state.rs` are edited by unit 0 of each gate, and inside a gate only by the unit named
there. New `impl Journal` blocks live in the file that owns the feature (`visible.rs`, `preparer.rs`, `trim.rs`), as
v1 does for `read.rs` and `follow.rs`.

## Size estimate per gate

Non-blank lines, counted by `crates/durable-log/scripts/count-lines.sh`. From spec 22, with the tests moved
between gates as its "Gates" notes say, and with the work review round 2 added after that table was made: the
marks' rollover, the close flag, the crash open without R7 stated in full (gate 2); leftovers in any subset, the
floor only from walked frames, the accepted next seq (gate 3); the seal of a trimmed segment (gate 5). Two rows
were raised after the plan review: gate 2's tests include about 150 lines of v1 tests rewritten for R6, R8 and R9,
and gate 4's "Other" covers the benchmark modes, the v1 comparison crate and the guest scripts this plan asks for,
about 1.6 times the spec's figure. The numbers carry about 30% either way; v1's history says the error is more
likely upward. Results files and this plan are not counted.

| Gate | Items | Production | Test | Other |
|---|---|---|---|---|
| 1 | R1, R2, R3, R4, R12 (refusal), R13, R14, R16 | 370 | 820 | 60 |
| 2 | R5, R6, R8, R9, R17, crash open without R7; round 2: +120 / +300; v1 tests: +150 | 910 | 2,220 | 0 |
| 3 | R10; tests moved in from R1, R2, R5, R17; round 2: +60 / +200 | 620 | 1,510 | 0 |
| 4 | R11, R15, guest speed, replay workloads, benchmark modes, v1 comparison crate | 40 | 20 | 1,500 |
| 5 | R7; round 2: +20 / +40 | 400 | 840 | 60 |
| | **Total** | **about 2,340** | **about 5,410** | **about 1,620** |

Spec 22 says 2,120 / 4,700 / 1,060; the difference is the round 2 work and the two raised rows. Without gate 5:
about 1,940 / 4,570 / 1,560. Each pull request reports its real counts against its row.

---

## Gate 1: API and options, no format change

R1, R2, R3, R4, R12 (the refusal), R13, R14, R16 and the `#[non_exhaustive]` changes. Nothing on disk changes: a v1
build still opens every journal this gate writes. Review question: does every new call give the answer spec 10, 11
and 13 state for every kind of position, and can a new counter or wait change when an append returns?

Depends on Q6, Q10, Q11, Q12, Q14 (table above).

### Unit 0 (first, alone, coordinator): shared signatures

Files: `Cargo.toml` (version `0.2.0`), `src/lib.rs`, `src/read.rs`, `src/position.rs`, `src/options.rs`,
`src/error.rs`, `src/journal.rs`, `src/state.rs`, `src/fsclass.rs`, `src/visible.rs`, `src/open.rs`,
`src/failpoint.rs` (names only). Commit `v0.2 gate 1 signatures`. Bodies are `todo!()` except where stated. The
crate's own tests stay green on this commit.

```rust
// read.rs
#[non_exhaustive]            // new; it bites matches outside the crate (integration tests, bench), not inside
pub enum Start { Beginning, At(Position), After(Position), AtOrAfter(Position) }
// read_batch's AtOrAfter arm is todo!() until unit A.

// position.rs: both written in full by unit 0 (two lines each); unit A's tests build positions with from_parts
impl Position {
    pub const fn from_parts(generation: u64, seq: u64) -> Position;
    pub const fn parts(&self) -> (u64, u64);       // (generation, seq)
}

// options.rs: new fields, written in full with defaults and validation
pub allow_network_fs: bool,                        // default false
pub clock_checkpoint_interval: Option<Duration>,   // default None; Some(d) needs d >= 1 s
impl Options { pub(crate) fn effective_clock_checkpoint_interval(&self) -> Duration; }   // or reap_interval

// error.rs
Error::UnsupportedFilesystem { path: PathBuf, fs_type: String }
impl Error { pub fn is_closed(&self) -> bool; pub fn is_failed(&self) -> bool; pub fn is_no_space(&self) -> bool; }

// fsclass.rs
#[non_exhaustive] #[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FsClass { Qualified, CopyOnWrite, Network, MemoryOnly, Unknown }
pub(crate) fn classify(fs_type: &str) -> FsClass;
pub(crate) fn check(storage: &dyn Storage, dir: &Path, allow_network: bool) -> Result<(Option<String>, FsClass)>;
// Unit 0's body: Ok((storage.fs_type(dir), FsClass::Unknown)). open_journal calls it as its first step, before
// it creates the directory or LOCK, and keeps the pair for Info.

// visible.rs
impl Journal {
    pub fn visible(&self) -> Option<Position>;
    pub async fn visible_after(&self, seen: Option<Position>) -> Result<Option<Position>>;
}
pub(crate) fn next_seq_to_issue(inner: &Inner) -> u64;        // one past the visible end or the offered seq
pub(crate) fn classify_position(inner: &Inner, p: Position) -> PosClass;
// These two are written in full by unit 0: v1's logic moved here from read.rs (`check_position`) and journal.rs
// (`wait_durable`), which now both call classify_position. A move with no behavior change; v1's tests stay green.
// PosClass is v1's `format::generations::PosClass { Survived, Lost { ended_at: Option<Position> }, Unknown }`,
// unchanged and crate-private: integration tests see it only through the public errors.

// format/generations.rs
impl Generations { pub(crate) fn at_or_after_target(&self, p: Position) -> Option<u64>; }
// The target seq of spec 10's table, before the trim floor and the visible end are applied. None: p's generation
// is above every generation in the table.

// journal.rs: Info gains fields; info() is written in full from the counters
pub fs_class: FsClass,
pub sync_time_total: Duration, pub sync_time_max: Duration,
pub certifies: u64, pub exposure_total: Duration, pub exposure_max: Duration,

// state.rs
Counters { .., sync_nanos_total, sync_nanos_max, certifies, exposure_nanos_total, exposure_nanos_max: AtomicU64 }
Book { .., pub oldest_uncertified: Option<Duration> }   // the note of spec 6.4: monotonic time of the oldest
                                                         // record write no certifying capture has covered
Shared { .., pub last_checkpoint_at: AtomicU64 }        // monotonic nanos of the last Checkpoint write; 0 = none
```

New failure point: `visible.before_end_check` (in `visible_after`, between its watch check and its lifecycle read).

### Unit A (parallel): `Start::AtOrAfter` (R1)

**Files:** `src/read.rs`, `src/follow.rs`, `src/format/generations.rs`; tests `tests/at_or_after.rs`.

**Interfaces.** Consumes: `Start::AtOrAfter`, `Generations::at_or_after_target`, `visible::next_seq_to_issue`.
Produces: `read(Start::AtOrAfter(p), limits)` and `follow(Start::AtOrAfter(p))` per spec 10; `Batch::next` is
`After(last position passed)`, or the same `AtOrAfter(p)` when the batch passed nothing.

`at_or_after_target((g, s))`, with `f(i)` the first seq of generation `i` in the table: `g` in the table and `s`
below `f(g)`: `f(g)`; `g` in the table, a next generation `n` exists and `s >= f(n)`: `f(n)`; `g` in the table
otherwise: `s`; `g` not in the table and a higher generation `h` is the lowest above it: `f(h)`; `g` above every
entry: `None`. The read then starts at the target; a target above the visible end, or `None`, gives an empty batch.
A follower with such a start waits on the visible watch and reads again.

- [ ] **Tests first** (`tests/at_or_after.rs`; simulated storage; crashes by `power_loss`):
  - `at_or_after_surviving_position_equals_at`: `read(AtOrAfter(p)) == read(At(p))` for the first, a middle and the
    last position.
  - `at_or_after_last_plus_one_waits_then_delivers`: with `p = (g, last + 1)` the batch is empty and
    `next == AtOrAfter(p)`; a follower's `next_batch` polled once is pending while the writer is held at
    `writer.before_publish`; after release it returns exactly the record at `p`.
  - `at_or_after_beyond_end_is_positional`: `p = (g, last + 3)`; after three more appends the read returns only the
    third.
  - `at_or_after_lost_tail_starts_in_next_generation`: generation 1 loses seqs 101 to 105; `AtOrAfter((1, 103))`
    returns `(2, 101)` first and no error.
  - `at_or_after_below_first_seq`: `(2, 5)` with `f(2) = 101` starts at `(2, 101)`.
  - `at_or_after_unknown_generation_between` (unit test in `generations.rs`, on a table that holds generations 1
    and 3; a healthy journal has no such hole): `at_or_after_target((2, 7)) == Some(f(3))`.
  - `at_or_after_future_generation`: `(9, 1)` gives an empty batch with `next == AtOrAfter((9, 1))`; a follower stays
    pending across two appends.
  - `at_or_after_in_gap_skips_forward`: `p` on an expired and on a reaped position returns the first readable record
    after it (the withdrawn case is written in gate 2).
  - `at_or_after_equals_filtered_full_read`: 200 seeds of appends, reapable records, reaps and crashes; for 50
    positions per seed, valid and made up from `from_parts`, the records equal `read(Beginning)` filtered by
    `position >= p` (withdrawals join in gate 2, trims in gate 3).
  - RF 1: `at_or_after_extreme_positions`: `(0, 0)` equals `Beginning`; `(u64::MAX, u64::MAX)` is an empty batch;
    `At` and `After` on both are `UnknownPosition`.
- [ ] Run `cargo test -p durable-log --features fault-injection --test at_or_after`: FAIL (`todo!()`).
- [ ] Implement; PASS. Commit `Start::AtOrAfter`.

### Unit B (parallel): positions, `visible`, error helpers (R2, R3, R14)

**Files:** `src/position.rs`, `src/visible.rs`, `src/error.rs`; tests `tests/positions.rs`, `tests/visible.rs`,
unit tests in `position.rs` and `error.rs`.

**Interfaces.** Consumes `next_seq_to_issue`, `classify_position`, `from_parts` and `parts` (unit 0, written in
full there). Produces the tests and the documented contract of `from_parts` and `parts`, the three error helpers,
`visible` and `visible_after`. The rustdoc of `encode`, `decode`, `Display` and `FromStr` states
the stable formats of spec 11, the version byte rule included.
`visible_after`: return the watch's value as soon as it is above `seen` (`None` is below every position);
otherwise read the lifecycle; if the journal ended, look at the watch once more, then return `Closed` or
`Failed(cause)`. It subscribes to `Shared::visible` and reads no file.

- [ ] **Tests first:**
  - `from_parts_round_trips`: `from_parts(g, s).parts() == (g, s)` for 1,000 random pairs; both are `const`.
  - `encode_layout_is_pinned`: `from_parts(8, 103).encode()` equals the 17 golden bytes `01`, `00 00 00 00 00 00 00
    08`, `00 00 00 00 00 00 00 67`.
  - `text_form_is_pinned`: `to_string() == "g8.103"`; `"g08.103"`, `"g8.+103"` and `"g8. 103"` are `InvalidPosition`.
  - `made_up_position_is_classified`: unknown generation and seq below a generation's first: `UnknownPosition`; a
    lost range: `PositionLost`; a surviving range: `Ok` from `wait_durable` and a record from `At` (the trimmed row
    is written in gate 3).
  - `barrier_on_future_position_returns_unknown_at_once`: the writer is held at `writer.before_publish` with one
    append in it; `wait_durable((g, last + 2))` polled once is `Ready(Err(UnknownPosition))`.
  - `position_offered_to_an_observer_counts_as_issued`: inside the observer, `read(Start::At(p), ..)` on its own
    position returns an empty batch, not `UnknownPosition`, and a `wait_durable(p)` future created there completes
    with `Ok` after the append (the panic half is written in gate 2).
  - RF 1: `extreme_positions_are_unknown`: `wait_durable` on `(0, 0)` and on the maximum is `UnknownPosition`.
  - `visible_tracks_appends`; `visible_is_none_when_empty`; `visible_after_reopen_is_last_surviving`.
  - `visible_after_wakes_on_append`: pending while the writer is held, `Ok(Some(p))` after release.
  - `visible_after_with_stale_or_future_seen`: `seen` from an earlier generation returns at once; `seen` above the
    visible end stays pending.
  - `visible_after_returns_closed_and_failed`; `visible_after_cancel_leaves_no_trace` (the watch's receiver count
    is back to its start).
  - `visible_after_returns_a_position_published_at_close`: held at `visible.before_end_check`; an append and a
    `close` run; after release the call returns the new position, not `Closed`.
  - `visible_does_no_io`: `op_count` of every `SimOp` is unchanged across 100 `visible()` calls and one
    `visible_after`.
  - `error_kind_helpers`: each helper is true for its variant and false for every other one.
- [ ] FAIL, implement, PASS. Commit `Position parts, visible and error helpers`.

### Unit C (parallel): filesystem class and the network refusal (R12, class part of R11)

**Files:** `src/fsclass.rs`, `src/storage/sim.rs` (`pub fn set_fs_type(&self, fs_type: Option<&str>)`),
`src/storage/real.rs` (only if RF 2 finds a parsing gap); tests in `fsclass.rs`, `tests/open_errors.rs`.

**Interfaces.** Produces `classify` and `check` as declared. Table (spec 13, 8.1): `ext4`, `xfs`, `overlay`:
`Qualified`; `btrfs`, `zfs`, `bcachefs`: `CopyOnWrite`; `tmpfs`, `ramfs`: `MemoryOnly`; `nfs`, `nfs4`, `cifs`, `smb3`,
`smbfs`, `9p`, `virtiofs`, `ceph`, `afs`, `ncpfs`, `lustre`, `gfs2`, `ocfs2`, `glusterfs`, `fuse` and every name
that starts with `fuse.`: `Network`; `fuseblk` and everything else: `Unknown`. `check` returns
`UnsupportedFilesystem { path, fs_type }` for `Network` unless `allow_network`; an unknown type or no type opens.
`inspect` does not call it.

- [ ] **Tests first:**
  - `filesystem_class_table`: every name above, plus `fuse.sshfs`, `fuseblk`, `ext3` and `""`.
  - `network_filesystem_is_refused_before_anything_is_created`: the simulated type is `nfs4`; `open` on a missing
    directory returns `UnsupportedFilesystem`; afterwards the directory does not exist and `op_count(Create)` is 0.
  - `network_filesystem_opens_with_the_option`: with `allow_network_fs` it opens; `info().fs_class` is `Network`.
  - `info_reports_the_class`: `overlay` gives `Qualified`, `btrfs` gives `CopyOnWrite`, no type gives `Unknown`.
  - RF 2: `mountinfo_parsing_handles_escapes_and_nested_mounts` (pure, on fixture text through `fs_type_in`): a
    mount point `/mnt/my\040disk`; `/data` on `xfs` with `/data/share` on `nfs4`; a path below a missing directory;
    real storage resolves a symlinked directory to its target's type.
- [ ] FAIL, implement, PASS. Commit `Filesystem class and the network refusal`.

### Unit D (parallel): sync timing, exposure, clock checkpoint interval (R16, R13)

**Files:** `src/sync.rs`, `src/writer.rs`, `src/reap.rs`, `src/open.rs` (`start_reading` only); tests in `sync.rs`,
`tests/write_path.rs`, `tests/reap.rs`, `tests/reap_recovery.rs`.

**Interfaces.** Consumes the `Counters`, `Book::oldest_uncertified` and `Shared::last_checkpoint_at` of unit 0.
Produces the `Info` values of spec 13:
- `syncs` counts passes that synced at least one file (v1 counted every completed pass).
- Pass time: `clock.now()` at the capture (step 1 of spec 6.4) to the return of the pass's last `sync_data`.
- Exposure: the writer sets `oldest_uncertified` when it writes a `Record`, `ReapRef` or (gate 2) `Withdrawn` frame
  and the note is empty. Only a capture that leads to a certify takes the note; that pass adds `now - note` when it
  publishes `durable`, and counts in `certifies`. A kick-only pass and an internal frame leave the note alone.
- The reaper sleeps until the earlier of its next pass and `last_checkpoint_at + C`, with
  `C = effective_clock_checkpoint_interval()`. When that is due, an activated reap segment is unreaped and no
  `Checkpoint` was written within `C`, it sets `checkpoint_wanted`. The writer stores `last_checkpoint_at` on every
  `Checkpoint` it writes. The crash-open bump of spec 9 is `R + C`.

- [ ] **Tests first:**
  - `sync_time_equals_held_time` (`sync.rs`): the pass is woken by a barrier 40 ms after a tick and held at
    `sync.after_capture`; the test clock advances 250 ms (no sleeper is due, `sleepers()` is unchanged); after
    release `sync_time_max == 250 ms` and `sync_time_total == 250 ms`.
  - `syncs_counts_only_passes_that_synced_a_file`: ticks with nothing dirty leave `syncs` at 0.
  - `exposure_runs_from_first_uncaptured_write_to_publish`: two records are written 30 ms apart; the pass is held
    at `sync.before_publish` until 200 ms after the first write; `exposure_max == 200 ms`, `certifies == 1`.
  - `kick_only_pass_does_not_restart_exposure`: a record is written; a kick-only pass runs (an internal frame);
    60 ms later a certifying pass publishes; the exposure is counted from the record's write.
  - `idle_clock_checkpoint_follows_its_interval` (`tests/reap.rs`): one unreaped reap segment, idle; with `C` 10 s
    and `reap_interval` 30 s, 120 s of test clock give 12 `Checkpoint` frames; with `C` 60 s they give 2.
  - `recent_checkpoint_suppresses_the_idle_one`: an append with a barrier 5 s before the reading is due moves the
    next idle `Checkpoint` to `C` after that one.
  - `crash_bump_uses_the_clock_interval` (`tests/reap_recovery.rs`): kill, system clock below R, `C` 90 s and
    `reap_interval` 30 s: journal time starts at exactly `R + 90 s`.
  - v1's `kill_then_clock_behind_at_reopen_keeps_expired_hidden`, run again with `C` 90 s.
  - `clock_checkpoint_interval_is_validated`: 500 ms is `InvalidOptions`; `None` equals `reap_interval`.
- [ ] FAIL, implement, PASS. Commit `Sync timing, exposure and the clock checkpoint interval`.

### Unit E (parallel): the tokio floor (R4)

**Files:** `crates/durable-log/scripts/tokio-floor.sh`, `.github/workflows/ci.yml` (job `minimal tokio`, which
runs the script's `check` mode only; added to `ci-green`), `crates/durable-log/Cargo.toml` (the two `tokio`
requirements).

The floor cannot be found inside the workspace: there is one `Cargo.lock`, and other members ask for a newer tokio
(`qualify/tools` wants `1.54`), so `cargo update -p tokio --precise <lower>` fails there (the plan review ran it).
The script therefore works on a copy of the crate outside the workspace, with a lock file of its own. The
workspace's `Cargo.lock` is never touched, and no other member's tokio requirement limits the crate's floor.

- [ ] Write `crates/durable-log/scripts/tokio-floor.sh`. Setup, both modes: copy `crates/durable-log` (without
  `target`) and `rust-toolchain.toml` into a new `mktemp -d` directory; in the copy's `Cargo.toml` add an empty
  `[workspace]` table and replace `[lints] workspace = true` by the root manifest's two lint tables as `[lints.rust]`
  and `[lints.clippy]`; `cargo generate-lockfile` there. The copy is removed on exit. One trial of a version
  `1.N.0`: in the copy, `cargo update -p tokio --precise 1.N.0`, then
  `cargo clippy --all-targets --all-features -- -D warnings` and `cargo test` with default features,
  `--no-default-features` and `--features fault-injection`. `--precise` wants a full version: the script appends
  `.0` to a requirement such as `1.28`.
  `find`: first rewrite both tokio requirements in the copy (`[dependencies]` and `[dev-dependencies]`) to `"1"`;
  with the committed requirement left in, cargo refuses every lower pin. Then walk down one minor at a time from
  the requirement committed in `crates/durable-log/Cargo.toml`, and stop at the first version that fails a trial;
  print the last one that passed. A cheap build (`cargo build --all-targets`) goes first in each trial, so a
  version that does not compile costs seconds. A full trial takes minutes (the `fault-injection` tests alone
  about three), so the walk is not run over every minor and not from the newest release.
  `check`: read the requirement from `crates/durable-log/Cargo.toml`, leave it as it is, and run one trial at it.
  Pinned toolchain only; no nightly flag.
- [ ] Run `bash crates/durable-log/scripts/tokio-floor.sh find`. Expected: 1.28. The plan review ran the approach
  by hand: 1.27.0 does not build (`watch::Receiver::wait_for` is missing), 1.28.0 builds all targets, 1.29.0 and
  1.30.0 passed the parts that were run; the tests were not run at 1.28, so the script's run decides. Spec 13
  says "near 1.27", inferred; the results state the measured floor.
- [ ] In gate 4 the floor is not searched again: `find` then starts at the committed floor, so it is one passing
  trial and one failing build.
- [ ] Check the RustSec database for tokio advisories between the floor and the locked version. Raise the floor
  only for one that touches `sync::{Semaphore, watch, oneshot}` or `task::spawn_blocking` (Q14). Write the floor,
  the advisories looked at and the decision into the pull request, and keep them for the gate 4 results.
- [ ] Set the requirement; `bash crates/durable-log/scripts/tokio-floor.sh check`: PASS. `shellcheck` and
  `actionlint`: PASS.
- [ ] Commit `Tokio floor and its CI job`. The workspace's `Cargo.lock` keeps a current tokio; the other members'
  tokio requirements stay as they are.

### Gate 1 teeth

| Seeded bug | Test that must fail |
|---|---|
| Map `AtOrAfter` by seq alone | `at_or_after_below_first_seq` |
| Clamp a position beyond the end to the end | `at_or_after_beyond_end_is_positional` |
| Return `PositionLost` for a lost `p` in `AtOrAfter` | `at_or_after_lost_tail_starts_in_next_generation` |
| Classify by the table only, without the next seq | `barrier_on_future_position_returns_unknown_at_once` |
| Next seq from the visible end, without the offered seq | `position_offered_to_an_observer_counts_as_issued` |
| `visible_after` reads the lifecycle before its last look | `visible_after_returns_a_position_published_at_close` |
| `encode` writes the seq before the generation | `encode_layout_is_pinned` |
| Check the filesystem after creating the directory | `network_filesystem_is_refused_before_anything_is_created` |
| Treat `fuseblk` as `fuse` | `filesystem_class_table` |
| Bump by `reap_interval` at a crash open | `crash_bump_uses_the_clock_interval` |
| Ask for an idle `Checkpoint` on every reaper pass | `recent_checkpoint_suppresses_the_idle_one` |
| Measure the pass from the tick, not the capture | `sync_time_equals_held_time` |
| Any capture takes the exposure note | `kick_only_pass_does_not_restart_exposure` |

The two classification rows ("without the next seq", "without the offered seq") guard code that unit 0 moved, not
code written test-first in this gate: their tests pass when first written, and the teeth run is what shows they
guard it.

Long-run: `DLOG_SEEDS=5000 cargo test --release -p durable-log --features fault-injection --test at_or_after`, and
the v1 gate 3 command (`DLOG_SEEDS=20000 ... --test crash_sim`), which must be unchanged by this gate.

**Acceptance:** all gate checks; all 13 teeth rows fail as named; a journal written by this branch opens with the
v1 merge commit (run v1's `examples/inspect` on it: no problem reported); the tokio floor is stated with its run.

---

## Gate 2: Format revision 2, the clean open, and the crash open without R7

R17, R9, R5 with R6, R8, the close-mark rule of spec 12, the marks' rollover (spec 5.2, C7) and the crash open
"without R7" (spec 8.6, 8.9). From this gate on a v1 build refuses the journal. Review question: is there a
sequence of clean closes, kills, power losses and failed syncs after which an open calls a crash state clean, reads
a stale byte, reuses a `Position`, or loses a certified record; and does a v1 build refuse every file this build
writes?

Depends on Q1, Q2, Q4, Q7, Q13 (table at the top). Trim halves of this gate's tests wait for gate 3 (spec 16.1,
"Gates"); gate 2 runs those tests with a reaper pass alone.

Order: unit 0 (signatures, the coordinator), then unit A (the format) and unit 0b (the open path refactor) side by
side, then B, C, D, E and F written in parallel against those. Merge order: C, B, D, E, F. What waits for what:
- B calls C's `request_short` in the close rule. B's tests that need a short segment at close
  (`clean_close_at_a_segment_end_rolls_the_mark`, second half, and
  `close_on_a_full_disk_without_room_leaves_no_mark`) go green when C is merged.
- D's tests open through `Journal::open`. Unit 0b wires the dispatch (`open_existing` calls `clean_open` when
  `Recovered::tail` is `Clean`), so D needs nothing from E. The dispatch is dead until D: unit 0 and unit A set
  `tail` to `Crash(NoCloseMark)` always, and `clean_open` is `todo!()` until D writes it. D's own tests go green
  when B and C are merged.
- E goes green when B and C are merged. E's last step (the v1 tests) runs on the branch with D merged.
- F goes green when D and E are merged.

**The red window.** The gate branch is green on the whole suite up to and including the merges of C and B. When D
merges, clean reopens stop making a new generation, so the v1 tests that expect one fail until E's last step
changes them, and the `crash_sim` and `crash_process` witness fails until F. In that window a unit's check is its
own tests plus every test outside those two groups. The branch is green again at F's merge, and only then do the
gate checks, the teeth and the review run.

The failure points of a short segment, and who hits each:
- `open.short.after_rename`: inside `make_short` (unit C), after the rename and before its `sync_dir`. It is hit
  for every short segment, whoever asked: a clean open, a crash open, a new journal, or the writer at close.
- `open.short.after_activate`: by the caller, after it wrote the activation and the first frame into the short
  segment and before that segment's `sync_data`. Unit D hits it in C7 (the open mark's short segment); unit E hits
  it in case b of the crash open and in the new journal.

### Unit 0 (first, alone, coordinator): shared signatures

Files: `src/format/frame.rs`, `src/format/header.rs` (constants and types only), `src/options.rs`, `src/error.rs`,
`src/state.rs`, `src/env.rs`, `src/journal.rs`, `src/preparer.rs`, `src/recovery.rs`, `src/testing.rs`,
`src/failpoint.rs`, `src/lib.rs`; the users of the changed types, for their match arms and literals only:
`src/writer.rs` (builds `ObserverPanicked`, `CheckpointState` and `SegmentHeader` values, matches
`InternalReply`), `src/read.rs` (`decode_payload`, the `Payload` match), `src/sync.rs` and `src/reap.rs`
(`InternalReply::Closed`), `src/open.rs` (struct literals, the two new `Preparer::start` arguments); and
`tests/write_path.rs` (the three `Error::ObserverPanicked` patterns become `Error::ObserverPanicked { .. }`; a
workspace-wide search found no other use outside `src/`). Commit `v0.2 gate 2 signatures`.

**The state of this commit.** It builds, clippy is clean, and every v1 test passes unchanged except those three
patterns. Nothing a v1 test can reach is `todo!()`, and no byte on disk changes:
- The format stays v1's on disk. The constants that change sizes are not touched here: unit A sets
  `RESERVED_TAIL`, `CHECKPOINT_LEN`, `GENERATION_START_LEN` and `HEADER_VERSION` to the values below, in the same
  commit that fixes the v1 tests that pin the old ones. Unit 0 adds the new names (`V1_*`, `OPEN_MARK`, `OPEN_PAD`,
  `GEN_FLAG_SEALS`) and the new fields; the encoder does not write `trimmed_through` or `flags` yet, and the
  decoder sets both to 0.
- New match arms take the nearest v1 behavior: `PayloadParse::Unsupported` is handled as v1 handled `None`;
  `Payload::Withdrawn` and `Payload::Trimmed` are never produced and are skipped like an internal frame;
  `InternalReply::Closed` is never sent, and the sync thread and the reaper treat it as `NoRoom`.
- The writer builds `ObserverPanicked { position }` from the offered position; the rest of its panic path is v1's.
- Written in full: `Preparer::ready_count` and `Preparer::pending_fills` (from the preparer's existing state),
  `Journal::info()`, `testing::pending_main_fills`, `Recovered::was_clean`, `frame_len` as `const fn`.
  `Preparer::start` takes its two new arguments and ignores them (v1 behavior; callers pass `Background` and an
  empty list). `Recovered::tail` is `Crash(NoCloseMark)`, `later_spares` empty.
- `todo!()`, reached by no v1 path: `make_short`, `prepare_now`, `request_short`, `Journal::prepare`.

Green commits in this gate: unit 0, unit 0b and unit A are each green on the whole suite. After that see "The red
window" below.

```rust
// format/frame.rs
pub(crate) const RESERVED_TAIL: u64 = 192;             // Checkpoint 96 + Reaped 48 + Trimmed 48 (set by unit A)
pub(crate) const V1_RESERVED_TAIL: u64 = 136;
pub(crate) const OPEN_MARK: u64 = 2;                   // CLOSE_MARK stays 1
pub(crate) const OPEN_PAD: u64 = 4096;
pub(crate) const CHECKPOINT_LEN: usize = 64;           pub(crate) const V1_CHECKPOINT_LEN: usize = 56;   // unit A
pub(crate) const GENERATION_START_LEN: usize = 104;    pub(crate) const V1_GENERATION_START_LEN: usize = 88;  // A
pub(crate) const GEN_FLAG_SEALS: u64 = 1;
pub(crate) const fn frame_len(payload_len: usize) -> usize;   // v1 has a plain fn; unit 0 makes it const
const _: () = assert!(OPEN_PAD as usize >= frame_len(GENERATION_START_LEN));   // spec C7
pub(crate) enum FrameKind { .., Withdrawn = 6, Trimmed = 7 }
pub(crate) struct CheckpointState { .., pub trimmed_through: u64 }
pub(crate) struct GenerationStart { .., pub flags: u64 }
pub(crate) struct Trimmed { pub through: u64, pub clock_reading: i64 }          // 16 bytes
pub(crate) enum Payload<'a> { .., Withdrawn, Trimmed(Trimmed) }
pub(crate) enum PayloadParse<'a> { Ok(Payload<'a>), Unsupported(&'static str) }
pub(crate) fn decode_payload(kind: u8, payload: &[u8]) -> PayloadParse<'_>;      // v1 returned Option

// format/header.rs
pub(crate) const HEADER_VERSION: u16 = 2;              // unit A; decode accepts 1 and 2; the preparer writes 2
pub(crate) struct SegmentHeader { pub version: u16, .. }

// options.rs
#[non_exhaustive] #[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Prefill { #[default] Background, OnOpen, Explicit }
pub prefill: Prefill,                                  // Options field
pub(crate) const SHORT_SEGMENT: u64 = 1 << 20;

// env.rs: Env gains `pub short_segment: u64` (SHORT_SEGMENT in Env::real); TestEnv gains
// `pub short_segment: Option<u64>` so a simulated journal can use short segments below its segment_size.
// `None` (the default) means SHORT_SEGMENT. Every user takes `min(env.short_segment, options.segment_size)`, so
// a journal with segments of 1 MiB or less (most v1 tests) keeps a first segment of its full size.

// error.rs
Error::ObserverPanicked { position: Position }         // was a unit variant

// state.rs
pub(crate) enum InternalReply { Written(FrameAt), NoRoom, Unchanged, Closed }
Shared { .., pub close_served: AtomicBool }            // set when the writer has served the close request
Counters { .., pub spare_wait_nanos: AtomicU64 }

// journal.rs: Info gains fields; info() written in full
pub opened_clean: bool, pub main_spares_ready: usize, pub reap_spare_ready: bool, pub spare_wait_time: Duration,

// preparer.rs
pub(crate) fn make_short(env: &Env, dir: &Path, salt: u64, id: u64) -> std::result::Result<Spare, SpareError>;
    // on the calling thread: <id>.seg.tmp, header version 2, zeros to env.short_segment, sync_data, rename,
    // sync_dir. ENOSPC: the temp file is removed and the error is SpareError::DiskFull.
impl Preparer {
    // start() gains two arguments: `mode: Prefill` and `ready: Vec<Spare>` (spares a clean open kept).
    pub fn prepare_now(&self) -> std::result::Result<(), SpareError>;   // blocking: fill up to `spares`
    pub fn request_short(&self) -> std::sync::mpsc::Receiver<std::result::Result<Spare, SpareError>>;
    pub fn ready_count(&self) -> usize;
    pub fn pending_fills(&self) -> usize;               // fills registered and not yet finished
}
impl Journal { pub fn prepare(&self) -> Result<()>; }   // in preparer.rs

// testing.rs: written in full by unit 0; it calls Preparer::pending_fills on the main preparer
pub fn pending_main_fills(journal: &crate::Journal) -> usize;

// recovery.rs
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum CrashReason { NoCloseMark, MarkDoesNotCertifyLast, LaterSegmentNotSpare, TableTornOrBehind,
                              ProbeNotZero }             // conditions a to e of spec 8, "Clean or crash"
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum TailState { Clean, Crash(CrashReason) }
Recovered { .., pub tail: TailState,
            pub later_spares: Vec<(u64, u64)>,          // (id, size) of valid spares after E's segment
            pub trimmed_through: u64 }                  // always 0 until gate 3
impl Recovered { pub fn was_clean(&self) -> bool; }     // unit 0: returns v1's `clean_close` field
// v1's `clean_close` (the walk ended on a close mark) overlaps `tail`. Unit 0 keeps the field and makes open.rs
// read it only through was_clean(). Unit D deletes the field and makes was_clean() `tail == TailState::Clean`.
```

New failure points: `open.clean.before_mark`, `open.clean.after_mark`, `open.clean.after_sync`,
`open.short.after_rename`, `open.short.after_activate`, `close.before_mark`, `close.after_mark`,
`writer.before_spare_wait`. v1's `open.after_activate` stays.

### Unit 0b (serial, an agent; beside unit A, before B to F start): the open path refactor

**Files:** `src/open.rs`, `src/open_clean.rs` (new), `src/lib.rs` (the `mod open_clean` line only; unit 0 does
not add it). Disjoint from unit A's files, so it runs in its own worktree while A runs. B to F start when unit
A and unit 0b are both merged.

A refactor with no behavior change: no test file changes, and the whole suite is green on its commit. It is its
own unit because it is too much for a signatures step: it splits v1's `start_generation` and moves code.

```rust
// open.rs: v1's private `Start` becomes `pub(crate) struct
// Boot` with two more fields, `opened_clean: bool` and `kept_spares: Vec<Spare>`; `start_generation` is split:
fn begin_generation(..) -> Result<Boot>;                // table entry, GenerationStart, their syncs
pub(crate) fn start_threads(dir: &Path, options: Options, env: Env, lock_guard: Box<dyn LockGuard>, boot: Boot)
    -> Result<Journal>;
// Two more v1 pieces become pub(crate), bodies unchanged, because clean_open (unit D, another file) needs them:
pub(crate) fn start_reading(env: &Env, options: &Options, rec: &Recovered) -> i64;   // journal time at open
pub(crate) fn reap_leftovers(env: &Env, dir: &Path, rec: &Recovered, keep_spare: Option<u64>) -> Result<()>;
    // step 8, cut out of v1's start_generation; the crash open passes None
// open_existing gets the dispatch: `TailState::Clean` goes to clean_open, anything else to the crash open.

// open_clean.rs
pub(crate) fn clean_open(dir: &Path, options: Options, env: Env, lock_guard: Box<dyn LockGuard>, rec: Recovered)
    -> Result<Journal>;                                 // C6 to C9; ends in start_threads; todo!() until unit D
```

- [ ] Do the split. `cargo test -p durable-log --features fault-injection` and the gate checks: PASS, with
  `git diff --stat` showing no file under `tests/`. The v1 gate 3 long run (`DLOG_SEEDS=20000 ... --test
  crash_sim`): PASS. Commit `Open path split for the clean open`.

### Unit A (after unit 0, beside unit 0b): format revision 2, the walk's decoding, v1 fixtures (R17)

**Files:** `src/format/frame.rs`, `src/format/header.rs`, `src/testing.rs`, `src/recovery.rs` (the walk's frame
handling only), `src/inspect.rs`, `examples/inspect.rs`, `tests/fixtures/v1/`, `tests/format_rev2.rs`.

**Interfaces.** Consumes unit 0. Produces:
- `encode_main` writes revision 2 sizes always. `decode_payload` reads both sizes of `Checkpoint` and
  `GenerationStart` (`trimmed_through` 0, flags 0 for the v1 sizes); any other size, an unknown kind, or a set
  unknown flag bit is `Unsupported`. `GEN_FLAG_SEALS` set is also `Unsupported("SEALS needs a build with sealing")`
  until gate 5.
- The recovery walk: `Withdrawn` takes part in the seq rule like `Record`; `Trimmed` is accepted and raises
  `trimmed_through` (nothing reads it before gate 3); the marks (seq 1, seq 2) are counted. A segment whose header
  has a generation above the walk's is entered only through a valid `GenerationStart` as its first frame; without
  one the walk ends in the segment before (spec 8.4). `Recovered::tail` is `Crash(NoCloseMark)` for now.
- `InspectReport` gains `header_versions: Vec<(u64, u16)>`, `open_marks`, `close_marks`, `withdrawn`, `trimmed`
  (`u64` counts); the example prints them.
- `testing`: `ScannedKind::{Withdrawn, Trimmed}`; `pub fn load_fixture(bytes: &[u8]) -> Arc<SimStorage>` (cache
  and disk both hold the fixture's files).
- Fixtures: `tests/fixtures/v1/{clean,crashed,reap,full-segment,torn-generation-start,reaped-after-mark}.dlogfix`
  and `generate.rs`. The file format is the list of a journal's files, each as name, length and its non-zero
  extents (`name_len u16 | name | file_len u64 | extent_count u32 | (offset u64, len u32, bytes)*`), so a 1 MiB
  segment costs a few KiB in git. `tests/fixtures/v1/README.md` says how they were made: `generate.rs` is copied
  into `examples/` of a worktree at the v1 merge commit (`e1162a0`) and run there with `--features
  fault-injection`; it dumps the simulated disk. Fixtures are made once and never regenerated by the build.

- [ ] **Tests first** (`tests/format_rev2.rs`, unit tests in `frame.rs` and `header.rs`):
  - `revision_2_sizes_are_pinned`: frame lengths `Checkpoint` 96, `GenerationStart` 136, `Reaped` 48, `Trimmed` 48,
    `Withdrawn` 32; `96 + 48 + 48 == RESERVED_TAIL`; a prepared header has version 2.
  - `v1_payload_sizes_still_decode`: a 56-byte `Checkpoint` and an 88-byte `GenerationStart`, encoded by a copy of
    v1's encoder kept in the test, decode with `trimmed_through == 0` and `flags == 0`.
  - `unknown_flag_is_unsupported_format`: flag bit 1 set, valid CRC: `open` returns `UnsupportedFormat`, never a
    torn tail. `seals_flag_is_unsupported_format_without_r7`: the same with bit 0, from a hand-built frame.
  - `v1_decoder_table_rejects_revision_2`: v1's kind and size table, copied into the test, rejects kind 6, kind 7,
    a 64-byte `Checkpoint` and a 104-byte `GenerationStart`; v1's header decoder rejects version 2.
  - `v1_fixture_opens_and_reads`: `clean`, `crashed` and `reap` open; every record the generator listed reads back
    byte-identical; the reap fixture's expired records stay hidden.
  - `v1_generation_start_reads_as_unsealed`: the fixture's 88-byte frame gives flags 0 and no seal.
  - `walk_accepts_withdrawn_in_the_seq_rule`; `walk_does_not_enter_a_segment_of_a_later_generation_without_its_start`
    (hand-built segments through `testing::overwrite_main_frame`).
  - `inspect_reports_header_versions_and_frame_counts`.
- [ ] FAIL, implement, update the v1 tests that pin the old sizes, PASS. Commit `Format revision 2`. The v1 pins
  (opening `Checkpoint` frame 88 becomes 96, reserve 136 becomes 192): `tests/write_path.rs` and `tests/reap.rs`
  (their own `RESERVED_TAIL` constants), `tests/reap.rs` (`64 + 88`), `tests/recovery.rs` (the "later segment's
  records start" constant, `+ 88`, and `MIB - 136`), and the unit tests in `frame.rs`
  (`reserved_tail_fits_internal_frames`, `unknown_kind_decodes_none`). Add `src/testing.rs`'s frame scan if it
  pins a size. These files are unit A's for this step.

### Unit B (parallel, after A): writer and reads: `Withdrawn`, internal-frame order, the close rule (R9, spec 5.2, 12)

**Files:** `src/writer.rs`, `src/read.rs`, `src/follow.rs`; tests `tests/withdrawn.rs`, `tests/close_marks.rs`,
`tests/write_path.rs`, `tests/at_or_after.rs` and `tests/positions.rs` (the rows gate 1 left).

**Interfaces.** Consumes unit 0, unit A's frames, `Preparer::request_short`. Produces:
- Observer panic (spec 6.2 step 3): the writer keeps `offered`, encodes a `Withdrawn` frame with the position,
  writes no reap body, drops a dedicated segment the request held, returns the permits, and answers
  `ObserverPanicked { position }`. The frame is published and synced like a record's. It also starts the exposure
  note of gate 1 unit D: the writer sets `oldest_uncertified` for a `Withdrawn` frame as for a `Record`.
- Reads, `latest` and followers skip a `Withdrawn` frame as a gap and move the cursor past it.
- Internal frames (spec 5.2, in this order): the data area; else the next segment when a spare is ready (roll, the
  opening `Checkpoint`, then the frame); else the reserve part kept for its kind; else `NoRoom`. The writer keeps
  `RESERVED_TAIL` free in every segment, whatever its header version. In a segment v1 filled past that, a frame
  that does not fit takes the next step of the order.
- The close request: the writer serves the waiting `Reaped` request first and writes the close mark last. The mark
  is never an opening frame: after a rollover it is the second frame. With neither room nor a ready spare the
  writer asks `request_short()` and waits for it; `DiskFull` leaves the close without its mark. (As built, the wait
  is a blocking `recv` that serves no slot. That is safe: the sync thread waits for this reply, the reaper's request
  was served first, and a preparer that stops answers `Stopped`, so the wait always ends.) It then sets `close_served`, written or not, and answers every later internal request
  `Closed` without writing. The reaper takes `Closed` as "stop" and unlinks nothing.
- The writer leaves a short segment at the first frame that does not fit, for a full-size spare. It hits
  `writer.before_spare_wait` after `wait_ready` returned "not ready" and before it blocks, and adds the time it
  waited to `spare_wait_nanos`. `close.before_mark` is hit after the final sync's request arrived and before the
  mark is encoded; `close.after_mark` after the close request was answered.

- [ ] **Tests first:**
  - `observer_panic_burns_the_position`: the error carries `(g, n)`; the next append returns `(g, n + 1)`.
  - `stored_position_never_names_another_record`: after 10 more appends, `read(At(p))` returns a first record whose
    position is above `p`, and no read anywhere returns a record at `p`.
  - `withdrawn_reads_as_a_gap`: `At(p)`, `After(p - 1)`, `AtOrAfter(p)`, `latest()` right after the panic and a
    follower all skip it; `Batch::next` moves past it.
  - `barrier_on_withdrawn_position_completes_when_its_frame_is_synced`: pending while the sync is held at
    `sync.after_capture`, `Ok` after release.
  - `withdrawn_survives_kill` (the frame is there after reopen; reads skip it);
    `withdrawn_lost_in_power_loss_is_position_lost`.
  - `observer_panic_on_reapable_writes_no_body` (`testing::reap_bodies` is empty);
    `observer_panic_with_dedicated_segment_deletes_it`; `observer_panic_returns_its_permits`
    (`testing::queue_free_bytes` is back to its start).
  - `withdrawn_frame_fits_where_the_record_would`: the record would end exactly at the data area's last byte.
  - `withdrawn_frame_starts_exposure` (`tests/write_path.rs`): the only write is a panicking observer's append; the
    pass is held at `sync.before_publish` until 200 ms of test clock after it; `exposure_max == 200 ms` and
    `certifies == 1`.
  - Gate 1 rows: `at_or_after_in_gap_skips_forward` gains the withdrawn position;
    `at_or_after_equals_filtered_full_read` gains panicking observers;
    `position_offered_to_an_observer_counts_as_issued` gains the half after the panic.
  - `internal_frames_follow_the_placement_order`: four states of one segment (room; full with a spare; full
    without; reserve used) give data area, next segment behind its opening `Checkpoint`, reserve, `NoRoom`.
  - `v1_full_segment_after_upgrade_defers_internal_frames` (fixture `full-segment`): with a spare the `Reaped` frame
    lands in the next segment; without one the `Checkpoint` is counted as skipped, the reaper retries, and `close`
    leaves no mark. The scan shows no frame that crosses the end of the file. (Not the end of the data area: in the
    v1-full segment v1's frames already run past it. The reserve split bounds the overrun: a frame that starts in
    the data area and does not fit it goes into its reserve part, or elsewhere.)
  - `nothing_is_written_after_the_close_mark`: after `close` the mark is the last non-zero byte of its segment in
    the cache and on the disk model. With the writer held at `close.before_mark` a reaper pass is started: its
    `Reaped` frame lies in front of the mark. Held at `close.after_mark`: the pass gets `Closed`, unlinks nothing,
    and the writer exits.
  - `clean_close_at_a_segment_end_rolls_the_mark`: the mark is the second frame of the next segment. Without a
    ready spare, and the preparer held at `preparer.after_fill`, `close` is pending; after release the mark is the
    second frame of a short segment.
  - `close_on_a_full_disk_without_room_leaves_no_mark` (`close` returns `Ok`);
    `failed_journal_close_leaves_no_mark`.
  - `record_larger_than_short_segment_rolls_at_once`; `writer_leaves_a_short_segment_for_a_full_one`.
- [ ] FAIL, implement, PASS. Commit `Withdrawn positions, internal-frame order and the close rule`.

### Unit C (parallel, after A): preparer: short segments, prefill modes, `prepare` (R8)

**Files:** `src/preparer.rs` (unit tests there).

**Interfaces.** Produces `make_short`, `Preparer::{prepare_now, request_short, ready_count, pending_fills}`, the
two new `start` arguments and `Journal::prepare` as unit 0 declares them. `make_short` hits
`open.short.after_rename` between its rename and its `sync_dir`.
- `Background`: as v1, refill whenever fewer than `spares` are ready. `OnOpen`: as `Background`; the open calls
  `prepare_now`. `Explicit`: fill only for `prepare_now`, or when `wait_ready` finds nothing ready (it registers
  one fill before it returns "not ready").
- `prepare_now` returns when `spares` are ready, at once if they are; `DiskFull` when the fill reports it;
  `Stopped` when the preparer stops first. `Journal::prepare` calls it on the main preparer and, with a TTL, on the
  reap preparer, and maps the errors to `NoSpace`, `Failed` and `Closed`.
- `request_short` makes one short segment with the next main id on the preparer thread, ahead of queued fills.
- Spares given in `ready` are served first and count in `ready_count`.

- [ ] **Tests first** (preparer level, `Preparer::start` on simulated storage, as v1's preparer tests):
  - `short_segment_is_made_like_a_spare`: the trace shows create of `.seg.tmp`, writes, `sync_data`, rename,
    `sync_dir`, in that order; the file is `env.short_segment` long with a version 2 spare header and zeros.
  - `make_short_on_a_full_disk_leaves_no_file`.
  - `explicit_mode_fills_only_on_request`: after `start` and three test clock advances no file exists; after
    `prepare_now` one spare is in the disk snapshot.
  - `explicit_wait_ready_registers_a_fill`: `wait_ready` with nothing ready leaves `pending_fills() == 1`, with
    the preparer held at `preparer.after_fill`.
  - `short_segment_rename_is_cut_before_the_directory_fsync`: killed at `open.short.after_rename`, then a power
    loss: the disk snapshot holds either no file or the whole short segment, never a short file under the final
    name.
  - `prepare_now_is_idempotent` (`op_count(Create)` is unchanged by the second call);
    `prepare_now_reports_disk_full`; `prepare_now_returns_after_the_directory_fsync` (held at
    `preparer.after_rename`: the call is pending).
  - `kept_spares_count_as_ready`; `request_short_is_served_before_a_queued_fill`.
  - RF 4: `concurrent_prepare_now_makes_each_spare_once` (two threads; `op_count(Create)` equals `spares`);
    `prepare_now_racing_stop_returns_stopped`.
- [ ] FAIL, implement, PASS. Commit `Short segments, prefill modes and prepare`.

### Unit D (parallel; green after B and C): the clean decision and the clean open (R5, R6)

**Files:** `src/recovery.rs` (step 5d and "Clean or crash"), `src/open_clean.rs`, `src/inspect.rs` (the state and
its reason); tests `tests/clean_open.rs`.

**Interfaces.** Consumes `Recovered`, `TailState` (unit 0), `Boot`, `start_threads`, `start_reading`,
`reap_leftovers`, the dispatch in `open_existing` (unit 0b), `make_short` (unit C), unit B's close mark. Produces:
- `recover` sets `tail`; the `clean_close` field goes and `was_clean()` reads `tail`. Conditions a to d use only
  what the walk read. If they hold it reads the probe, the bytes
  from E to `min(E + 1 MiB, segment end)`; all zero is `Clean` and the full scan is skipped. Every other case, and
  `Mode::Inspect` always, runs v1's full scan. `later_spares` lists the valid spare headers after E's segment.
- `clean_open`, in this order:
  1. C6: delete temp files; keep the main spares with consecutive ids after E's segment and the size the options
     ask for, at most `spare_segments` (and one reap spare of the right size with a TTL); unlink the others;
     `sync_dir` a directory only if something in it was removed.
  2. C7: one `write_all_at` from the certified end offset to `min(E + OPEN_PAD, segment end)`: the bytes the walk
     read up to E, the open mark (`Checkpoint`, seq `OPEN_MARK`, the close mark's state, a fresh clock reading),
     zeros to the end of the range; then one `sync_data`. A range that crosses a rollover is written per segment
     with step 7's rule, one `sync_data` each. The open mark goes at E if it fits the data area (never the
     reserve); else into the first kept spare (activated with this generation and the next seq, the mark as its
     opening frame, one more `sync_data`); else into a `make_short` segment; `DiskFull` there fails the open with
     `NoSpace`. Then `sync_dir` on `main/` and `reap/`.
  3. C8: `reap_leftovers` with the kept reap spare's id, so that it stays.
  4. C9: `start_threads` with the generation and next seq of the run that closed, `opened_clean = true`,
     `durable` at the last position, journal time `max(system clock, R)`, the kept spares as ready. No table
     entry, no `GenerationStart`.
  Failure points: `open.clean.before_mark` (before the C7 write), `open.clean.after_mark` (after it, before the
  sync), `open.clean.after_sync`; and `open.short.after_activate` when the open mark goes into a short segment
  (after the activation and the mark are written, before that segment's `sync_data`).
- `InspectReport` gains `state: &'static str` (`"clean"` or `"crash"`) and `crash_reason: Option<&'static str>`.

- [ ] **Tests first** (`tests/clean_open.rs`):
  - `clean_reopen_writes_one_small_range`: close right after a record, reopen. From the storage model: one write of
    `96 + 4096` bytes that starts 96 bytes below E, one `sync_data` on a main segment, two `sync_dir`, no create,
    no remove.
  - `clean_reopen_rewrites_every_internal_frame_after_the_last_record`: a `Reaped` and three idle `Checkpoint`
    frames lie between the last record and the mark; the final sync fails; the reopen in the same boot writes the
    whole range; a power loss then keeps all of it.
  - `clean_reopen_keeps_generation_seq_and_spare`: `info().generation` and the next position run on;
    `opened_clean`; the spare file is the same file (no create).
  - `clean_restart_loop_adds_no_table_entry`: 64 KiB short segments, 1 MiB segments; close and reopen until the
    marks crossed two rollovers, once with a kept spare and once with `Explicit` and none: the table has one entry
    and every open wrote one range.
  - `clean_close_at_a_segment_end_reopens_clean` (the reopen half of unit B's test).
  - `open_mark_goes_into_a_kept_spare_or_a_short_segment`: E leaves less than 96 bytes of data area; with a kept
    spare the mark is its opening frame; without one it opens a new short segment; the reserve of E's segment is
    still zero.
  - `clean_open_without_room_or_space_is_nospace`: the same with `StorageFull` on create: `open` is `NoSpace`,
    `inspect` still reports `clean`, and a later open with space is a clean open.
  - `kill_inside_the_open_marks_activation_is_a_crash_open` (killed at `open.short.after_activate`).
  - `close_on_a_full_disk_without_room_then_open_is_a_crash_open`: the generation rises.
  - `open_mark_is_synced_before_any_append`: held at `open.clean.after_sync`, the disk snapshot holds the mark.
  - `power_loss_after_clean_open_is_a_crash_open`: clean close, clean open, appends without a barrier, a power loss
    that keeps a later sector and drops an earlier one: crash path, new generation, no stale frame read.
  - `kill_inside_clean_open_at_every_call`: `crash_at_op(n, ..)` for every `n` of a clean open, as a kill and as a
    power loss; the next open succeeds and the witness holds.
  - `failed_close_mark_sync_then_clean_open_rewrites_it`: after the reopen and a power loss the mark is on disk.
  - `failed_zero_sync_after_ordinary_frames_stays_a_crash_state`: torn tail, the zeroing sync fails, reopen, close,
    reopen, power loss: the journal opens and holds every barrier record.
  - `failed_zero_sync_after_a_close_mark_leaves_no_stale_byte`: four variants (a torn open mark, a torn
    `GenerationStart`, and fixtures `torn-generation-start` and `reaped-after-mark`), each also with the second
    sector kept and the first dropped; the crash open's zeroing sync fails; then the reopen in the same boot.
    It is clean for the forged open mark and the forged `GenerationStart` (no table entry was written for it). A
    torn `GenerationStart` that a real open wrote is never followed by a clean open: that open appended the table
    entry first, so condition d fails (fixture `torn-generation-start`). Fixture `reaped-after-mark` reopens clean
    only when the frame crosses a sector and only its second sector is kept. In every variant the disk model is
    then zero above the frontier, and a power loss with another open loses nothing.
  - `nonzero_probe_makes_it_a_crash_state`; `activated_later_segment_makes_it_a_crash_state`;
    `torn_table_entry_makes_it_a_crash_state`: `inspect` names reason e, c and d.
  - `drop_without_close_then_exit_is_a_crash_open` (a kill while the writer is held at `close.before_mark`).
  - `kept_spare_rename_is_made_durable_by_the_clean_open`: the previous run's preparer stopped at
    `preparer.after_rename`; clean reopen; a barrier record rolls into the kept spare; power loss: the record is
    there.
  - RF 3: `clean_reopen_with_another_segment_size_drops_the_old_spare`.
- [ ] FAIL, implement, PASS after B and C are merged: this unit's own tests. With D in, the v1 tests that expect a
  new generation after a clean reopen fail, and so does the crash drivers' witness; those are E's last step and
  F's work (see "The red window"). List the failing v1 tests in the unit's report for E. Commit `Clean open`.

### Unit E (parallel; green after B and C): crash open without R7, new journal, prefill at open (spec 8.6, 8.9, R8)

**Files:** `src/open.rs`; tests `tests/crash_open.rs`, `tests/prefill.rs`; in the last step also the v1 test
files it names, `bench/write-speed/src/` and `qualify/tools/src/bin/dlog-qualify.rs`.

**Interfaces.** Consumes `Recovered::tail`, the dispatch and `begin_generation` (unit 0b), `make_short`,
`Preparer::start` with its mode,
`testing::pending_main_fills`. Produces:
- Crash open: step 6 as v1 (unlink every later main segment, spares included; zero every byte after E; sync).
  Step 9: the new generation always. Case a: the `GenerationStart` (flags 0) at E when it fits the data area.
  Case b: `make_short` with the next id (always a new file: step 6 removed every spare, so no old spare can be
  reused), its activation, the frame as its first; then it hits `open.short.after_activate`; then `sync_data`.
  Case c: `DiskFull` there is `NoSpace`. No `SEALS` is ever written.
- New journal: the `generations` file, one `make_short` segment as segment 1, a `GenerationStart`, the same point
  before its `sync_data`.
- `Prefill::OnOpen`: after `start_threads`, `prepare_now` on both preparers before `open` returns; `NoSpace` closes
  the journal again and is returned.

- [ ] **Tests first:**
  - `crash_open_zeroes_the_whole_tail`: a kill leaves a 3 MiB tail in a 4 MiB segment with stale frames in it; after
    the open the disk model is zero from E to the segment's end.
  - `generation_start_without_room_goes_into_a_short_segment_with_flags_0`;
    `crash_open_without_room_or_space_is_nospace`.
  - `crash_open_short_segment_is_a_new_file`: a kill leaves a prepared spare with stale bytes written into its
    data area by hand; E's segment has no room. After the open the spare's file is gone (`op_count(Remove)`), the
    short segment was created (`op_count(Create)`), is `short_segment` long, and is zero after its first frame.
  - `segment_made_by_an_open_is_entered_only_through_its_generation_start`: two cuts. Killed at
    `open.after_activate` (activation written, no frame yet); and killed at `open.short.after_activate` (activation
    and frame written), with the frame then torn by hand. A kill there alone cannot tear it: the header and the frame
    share a sector. Either way the next open's walk ends in the old segment, the unfinished short segment is
    unlinked, the witness holds.
  - `crash_open_without_r7_cut_at_every_call`: every storage call of a case b crash open, as a kill and as a power
    loss, then two more opens; the witness holds.
  - `new_journal_starts_in_a_short_segment`; `new_journal_disk_use_matches_the_stated_formula` (1 MiB + spares, +
    the reap spare with a TTL, after `prepare()`).
  - `background_open_does_not_wait_for_the_spare` (the preparer is held at `preparer.after_fill`; `open` returns);
    `on_open_returns_with_spares_ready` (the spare's name is in the disk snapshot when `open` returns);
    `on_open_waits_for_the_spares_and_reports_their_failure` (a preparer failure at `preparer.after_rename` fails
    `open` itself);
    `explicit_fills_nothing_until_prepare`.
  - `explicit_append_that_needs_a_spare_fills_on_demand`: the writer is held at `writer.before_spare_wait`;
    `testing::pending_main_fills` is 1; after release the append completes and `spare_waits == 1`.
  - `prepare_is_idempotent`; `prepare_reports_nospace`; `prepare_on_closed_or_failed_journal_errors`.
  - `info_reports_spares_and_wait_time`: `spare_wait_time` equals the test clock advance while the fill was held.
  - `read_and_index_across_a_short_segment`.
- [ ] FAIL, implement, PASS after B and C are merged. Commit `Crash open without sealing, short first segment`.
- [ ] **The v1 tests, on the branch with D merged.** R6 and the short first segment change what v1's tests may
  expect, and these files are unit E's for this step. Run the whole suite; for each failure decide from the spec
  whether the test's expectation changed, and change only that. Never loosen an assertion to make it pass; a
  failure that the spec does not explain is a bug in this gate.
  - Generation after a clean close and reopen (R6: it stays). Files with assertions on a generation, by count of
    matching lines at the v1 merge: `tests/recovery.rs` (79; for example the `pos("g2…")` checks after a close and
    reopen), `tests/join.rs` (14), `tests/read_gaps.rs` (10), `tests/reap_recovery.rs` (7), `tests/write_path.rs`
    (5), `tests/reap.rs` (4), `tests/read.rs` (2). A test that needs a new generation gets it by a kill, not by a
    close. `tests/crash_sim.rs` and `tests/crash_process.rs` are unit F's.
  - The first segment. With `TestEnv::short_segment: None` a journal with segments of 1 MiB or less is laid out as
    before. Tests with larger segments that pin an offset, a segment id or a file size in segment 1 change:
    look in `tests/recovery.rs`, `tests/write_path.rs`, `tests/reap.rs` and `tests/open_errors.rs`.
  - The benchmark and the qualification tool: build them (`cargo clippy --workspace --all-targets`); fix what the
    new `Info` fields, `Options::prefill` or the error shape break. Files: `bench/write-speed/src/`,
    `qualify/tools/src/bin/dlog-qualify.rs`.
  - List every changed test in the pull request, each with the spec item that changed it. Commit
    `v1 tests follow R6 and the short first segment`.

### Unit F (parallel; green after D and E): witness and crash drivers

**Files:** `tests/support/mod.rs`, `tests/crash_sim.rs`, `tests/crash_process.rs`.

- [ ] `Witness::check` keeps its signature and its meaning (the open was a crash open):
  `qualify/tools/src/bin/dlog-qualify.rs` includes `tests/support/mod.rs` by path and calls it, and that file is
  not in this unit. A new `Witness::check_open(seed, after, durable_before, generation, opened_clean: bool)` holds
  the rules, and `check` calls it with `false`. After a crash open the generation is higher, after a clean open it
  is the same; gaps are allowed for reaped records and for `Withdrawn` frames; no `Position` names two records,
  also across clean restarts in one generation. `cargo clippy --workspace --all-targets -- -D warnings` must pass
  in this unit's worktree (it builds the qualification tool against the changed support module).
- [ ] `power_loss_witness`, `kill_then_power_loss_witness` and `crash_during_reopen_witness` gain clean close and
  reopen steps between crashes and observers that panic at seeded appends.
- [ ] `tail_is_zero_on_disk_whenever_open_returns`: a check the drivers call after every successful open: in the
  disk snapshot, every byte above the frontier of the active segment and after the header of every spare is zero.
- [ ] `generation_changes_exactly_at_unclean_stops`: a seeded sequence of clean closes, kills, drops without close,
  failures and power losses with 64 KiB short segments; the generation rises at each unclean stop and only there.
- [ ] `crash_process`: the child also closes cleanly and reopens at seeded points; the parent checks the generation
  rule from the child's `OPEN <generation> <clean>` lines.
- [ ] PASS after D and E are merged. Commit `Witness and crash drivers for clean opens`.

### Gate 2 teeth

| Seeded bug | Test that must fail |
|---|---|
| Skip the open mark | `power_loss_after_clean_open_is_a_crash_open` |
| Write the open mark without syncing it | `open_mark_is_synced_before_any_append` |
| Treat any `Checkpoint` as the close mark | `generation_changes_exactly_at_unclean_stops` |
| Skip the probe | `nonzero_probe_makes_it_a_crash_state` |
| Keep a spare at a crash open | `stale_spare_is_unlinked_at_open` (v1) |
| Continue the generation at a crash open | `kill_then_power_loss_witness` |
| Serve a `Reaped` request after the mark, as v1 | `nothing_is_written_after_the_close_mark` |
| Skip the mark rewrite in C7 | `failed_close_mark_sync_then_clean_open_rewrites_it` |
| Rewrite only the mark, not the frames before it | `clean_reopen_rewrites_every_internal_frame_after_the_last_record` |
| Skip the pad after the open mark | `failed_zero_sync_after_a_close_mark_leaves_no_stale_byte` |
| Skip the directory fsyncs of C7 | `kept_spare_rename_is_made_durable_by_the_clean_open` |
| Let the close mark be an opening frame | `clean_close_at_a_segment_end_rolls_the_mark` |
| Let the open mark use the reserve | `open_mark_goes_into_a_kept_spare_or_a_short_segment` |
| Turn a clean open without room into a crash open | `clean_open_without_room_or_space_is_nospace` |
| Zero only a tail of at most 1 MiB | `crash_open_zeroes_the_whole_tail` |
| Enter an open-made segment anyway | `segment_made_by_an_open_is_entered_only_through_its_generation_start` |
| Skip the short segment's directory fsync | `crash_open_without_r7_cut_at_every_call` |
| Reuse an old spare as the short segment in case b | `crash_open_short_segment_is_a_new_file` |
| Accept the `SEALS` flag | `seals_flag_is_unsupported_format_without_r7` |
| Read an unknown flag bit as a torn tail | `unknown_flag_is_unsupported_format` |
| Write a frame across the end of the data area | `v1_full_segment_after_upgrade_defers_internal_frames`; the literal bug (a frame that starts in the data area and crosses its end) also fails `writer_replies_noroom_when_tail_used` |
| Do not consume the seq after an observer panic | `observer_panic_burns_the_position` |
| Write the `Withdrawn` frame but reuse the seq | `stored_position_never_names_another_record` |
| Count a `Withdrawn` frame as a record in reads | `withdrawn_reads_as_a_gap` |
| Put `offered` back after a panic, as v1 | `position_offered_to_an_observer_counts_as_issued` |
| `Explicit` never fills on demand | `explicit_append_that_needs_a_spare_fills_on_demand` |
| `OnOpen` returns before the rename | `on_open_waits_for_the_spares_and_reports_their_failure` (deterministic; `on_open_returns_with_spares_ready` caught it only when the fill lost a race) |
| `prepare` returns before the directory fsync | `prepare_now_returns_after_the_directory_fsync` |

Long-run: `DLOG_SEEDS=20000 cargo test --release -p durable-log --features fault-injection --test crash_sim`, the
same with `DLOG_REAPABLE=1`, and `cargo test --release -p durable-log --features fault-injection --test
crash_process`.

**Acceptance:** all gate checks; all 28 teeth rows fail as named; every v1 fixture opens; the byte and call counts
of `clean_reopen_writes_one_small_range` hold; the v1 merge commit's `examples/inspect`, run on a journal this
branch wrote, reports `UnsupportedFormat` and writes nothing.

---

## Gate 3: Retention, reviewed as a recovery change

R10: `trim_before`, `trim_older_than`, the `Trimmed` marker, `Error::Trimmed`, and what recovery, readers and
`close` do with them. Review round 1 found both of its blockers here, so the review covers what a recovery gate
covers. Review question: is there a kill, power loss or failed sync around a trim after which a later open is
`Corrupt`, a main segment is missing without a durable marker that covers it, a segment that is not certified is
dropped, or `close` hangs or releases `LOCK` while an unlink is still to come?

The reviewer's brief names, each with its spec text: the walk start and the gap rule (8.4, 8.5c); the order of
unlinks against the open's own sync (8.8, C8); step 5b (values of frames at or below the final E only); the floor
never taken from step 3; the trim gate at close (10, 12); the crash drivers with trims.

Depends on Q5: explicit calls only, and `trim_before` refuses a position that was never issued. An age option run
by the reaper, or a time-based rollover, would be a new unit; say so before this gate starts.

Order: unit 0, then A, B and C in parallel. Tests of B and C that call a trim go green when A is merged. D after
A, B and C.

### Unit 0 (first, alone, coordinator): shared signatures

Files: `src/trim.rs`, `src/error.rs`, `src/state.rs`, `src/journal.rs`, `src/recovery.rs`, `src/storage/sim.rs`,
`src/testing.rs`, `src/failpoint.rs`, `src/lib.rs`; and, for struct literals only (`SegMeta::activated_at` and
`Catalog::trimmed_through`, both set to 0), `src/writer.rs`, `src/open.rs` and `src/open_clean.rs`. The commit is
green on the whole suite: the two trim calls are `todo!()` and nothing else can reach them. Commit
`v0.2 gate 3 signatures`.

```rust
// trim.rs
#[non_exhaustive] #[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TrimReport { pub first_kept: Option<Position>, pub segments_removed: u64, pub bytes_freed: u64 }
impl Journal {
    pub fn trim_before(&self, position: Position) -> Result<TrimReport>;     // blocking
    pub fn trim_older_than(&self, age: Duration) -> Result<TrimReport>;      // blocking
}

// error.rs
Error::Trimmed { first_kept: Position }

// state.rs
pub(crate) enum InternalReq { .., Trimmed(u64, SyncSender<InternalReply>) }   // through, clamped by the writer
pub(crate) struct InternalSlots { .., pub trimmed: Option<InternalReq> }
pub(crate) struct SegMeta { .., pub activated_at: i64 }                        // the header's activated-at
    // unit 0 sets 0 everywhere; unit A's writer sets it when it activates a segment; unit B's recovery reads it
    // from each surviving segment's header
pub(crate) struct Catalog { pub main: Vec<SegMeta>, pub trimmed_through: u64 }  // main holds kept segments only
impl Catalog { pub fn first_kept(&self) -> Option<Position>; }  // None while trimmed_through == 0; else the
                                                                // generation and first seq of main[0]
Shared { .., pub trim_gate: Mutex<()> }   // held by a trim from before its frame to the end of its unlinks

// journal.rs: Info gains `pub first_kept: Option<Position>`; info() reads it from the catalog.

// recovery.rs
Recovered { .., pub trim_leftovers: Vec<u64> }   // main ids at or below trimmed_through that still exist
pub(crate) fn unlink_trim_leftovers(env: &Env, main_dir: &Path, ids: &[u64]) -> Result<()>;
    // lowest id first, then sync_dir; hits open.trim_leftovers.before_unlink and .before_dir_sync

// storage/sim.rs
pub enum UnlinkLoss { Prefix, AnySubset }
impl SimStorage { pub fn power_loss_with(&self, seed: u64, unlinks: UnlinkLoss); }
    // power_loss(seed) stays and equals power_loss_with(seed, Prefix). AnySubset keeps a seeded arbitrary subset
    // of each directory's un-fsynced unlinks.

// testing.rs: written in full by unit 0, as v1's cached_reap_handles (`read.cached(SegmentKind::Main)`)
pub fn cached_main_handles(journal: &crate::Journal) -> Vec<u64>;
```

New failure points: `trim.before_frame`, `trim.after_frame` (written, not synced), `trim.after_sync`,
`trim.after_catalog`, `trim.between_unlinks`, `trim.before_dir_sync`, `trim.after_dir_sync`,
`open.trim_leftovers.before_unlink`, `open.trim_leftovers.before_dir_sync`.

### Unit A (parallel): the trim call, the writer's marker, the trim gate

**Files:** `src/trim.rs`, `src/writer.rs`, `src/sync.rs`, `src/journal.rs` (`ThreadExits::exited`); tests
`tests/trim.rs`, `tests/close_marks.rs`, `tests/format_rev2.rs` (the trim part of the upgrade test).

**Interfaces.** Consumes unit 0, `visible::next_seq_to_issue`, the placement order of gate 2. Produces:
- Which segments go (spec 10). `K` is the highest id such that every kept segment at or below `K` is below the
  active segment and below the segment that holds the certified end offset, and:
  `trim_before(p)`: the first position of segment `K + 1` (its generation and first seq) is at or below `p` in
  `Position` order; `trim_older_than(age)`: segment `K + 1` has `activated_at <= journal time - age`, with
  saturating arithmetic.
- `trim_before` returns `UnknownPosition` and trims nothing when `p` is in the current generation above
  `next_seq_to_issue`, or in a generation above the table's last. Every other position is taken by its order.
- One trim: take `trim_gate`; `Failed` and `Closed` are returned before anything is written; nothing to drop
  returns a report with `segments_removed == 0`; put `InternalReq::Trimmed(K)` into its slot and wait for the
  reply (`NoRoom` is `NoSpace`; `Closed` is `Closed`; `Unchanged` is the empty report); wait on `Synced` for the
  frame's offset (`Closed` when the sync thread exits first: return `Closed`, unlink nothing); publish a catalog
  without the segments and with the new `trimmed_through`; unlink lowest id first; `sync_dir` on `main/`; evict
  the handles (`ReadState::evict`); return the report. Any I/O error in these steps fails the journal. The failure
  points sit between the steps in the order unit 0 lists them.
- Writer: clamps `through` below its active segment and the certified segment; writes `Trimmed { through, clock
  reading }` by the placement order; from then on every `Checkpoint` and `GenerationStart` carries
  `trimmed_through`. In the close call a waiting `Trimmed` request is served in front of the mark; once
  `close_served` is set the answer is `Closed`.
- Writer, on activation: stores the header's activated-at in the new `SegMeta::activated_at`.
- Sync: every pass, a kick-only one included, syncs the captured reap segments before the main segments.
- `Synced` waiters when the sync thread exits. Nothing new is needed in `state.rs`: v1's `Synced::wait_covers`
  returns `Closed` once the lifecycle is `Closed` or `sync_done` is set, and v1's exit guard in `sync.rs`
  (`ExitSignal`) sets `sync_done` and calls `synced.wake()` on every exit path, unwinding included. A trim waits
  through the same call as the reaper does. Unit A adds a test that pins this for a waiter that is not the reaper;
  it is a guard on v1 code, not written test-first. A failed journal is covered as well (`Shared::fail` notifies).
- `ThreadExits::exited` takes `trim_gate` before it drops the `LockGuard`.

- [ ] **Tests first** (`tests/trim.rs`; 1 MiB segments, 64 KiB short segments):
  - `trim_drops_whole_segments_only`: `p` in the middle of segment 3 drops 1 and 2; `first_kept` is segment 3's
    first position; `bytes_freed` is the two files' lengths.
  - `trim_keeps_active_and_uncertified_segments`: with the sync held, a trim through "everything" stops below the
    segment that holds the certified end offset; the active segment always stays.
  - `trim_before_uses_the_next_segments_first_position`: `p` equal to segment 3's first position drops 1 and 2; one
    seq lower drops only 1.
  - `trim_older_than_uses_the_next_segments_activation_time`: segments activated at test clock 0, 10, 20 and 30 min;
    at 35 min, `trim_older_than(12 min)` drops the first two.
  - `trimmed_frame_is_synced_before_the_first_unlink`: held at `trim.after_sync`, the disk snapshot holds the
    `Trimmed` frame and every file; a power loss at `trim.between_unlinks`: each missing file is at or below the
    marker on disk.
  - `kick_only_pass_syncs_reap_segments_first`: the trace of a pass woken only by the `Trimmed` frame's kick shows
    `sync_data` on the dirty reap segment before the main segment.
  - `trim_before_takes_a_lost_position_by_order`; `trim_before_an_already_trimmed_position_drops_nothing`;
    `trim_before_the_next_seq_is_accepted` (drops everything the rules allow);
    `trim_before_a_position_above_the_next_seq_is_unknown` (next seq + 1, and a generation above the table; no
    frame is written).
  - `trim_on_a_full_disk_uses_the_reserved_room`: the segment is full and no spare can be made; the trim succeeds
    and its frame lies in the reserve. `trim_without_room_is_nospace` (fixture `full-segment`, no spare);
    `trim_on_failed_journal_errors`.
  - `concurrent_trims_are_serialized`: the first is held at `trim.after_frame`; the second has written no frame
    until the first returned.
  - `close_waits_for_a_trim_in_progress`: held at `trim.between_unlinks`, `close` polled once is pending and a
    second `open` is `Locked`; after release the trim returns its report, `close` returns, and the open succeeds.
  - `trim_frame_after_a_markless_close_does_not_hang_close`: the close request is answered "no room"; a trim
    started then gets `Closed` and the frame scan shows no `Trimmed` frame; a trim held at `trim.after_frame` while
    the sync thread exits gets `Closed` and unlinks nothing; `close` returns.
  - `nothing_is_written_after_the_close_mark`, the trim half: at `close.before_mark` the trim's frame lands in
    front of the mark and the trim completes; at `close.after_mark` it gets `Closed`.
  - `v1_full_segment_after_upgrade_defers_internal_frames`, the trim part: with a spare the `Trimmed` frame lands
    in the next segment; without one the trim is `NoSpace`.
  - `synced_waiter_is_released_when_the_sync_thread_exits` (unit test in `sync.rs`, a guard): a thread waits in
    `wait_covers` for an offset that is never synced; the sync thread's exit guard runs; the waiter returns
    `Closed`. No lifecycle change is made in the test.
  - RF 5: `trim_older_than_zero_and_max`. RF 1: `trim_before_extreme_positions` (`(0, 0)` drops nothing; the
    maximum is `UnknownPosition`).
- [ ] FAIL, implement, PASS. Commit `Retention: trim calls, the Trimmed marker and the trim gate`.

### Unit B (parallel): recovery, leftovers and the inspector

**Files:** `src/recovery.rs`, `src/open.rs`, `src/open_clean.rs`, `src/inspect.rs`, `examples/inspect.rs`,
`src/storage/sim.rs`; tests `tests/trim_recovery.rs`, `tests/sim_storage.rs`, `tests/clean_open.rs`.

**Interfaces.** Consumes unit 0 and gate 2's walk. Produces, in spec 8's order:
- Step 3 never reads `trimmed_through` from an opening frame.
- Step 4, the walk start: W is the segment that holds the certified position step 3 found. If a file is missing
  between W and the last activated segment, the walk starts at the bottom of the unbroken run of existing segments
  that ends at the last activated one. The first seq comes from that segment's header.
- Step 5b: the final certified position, `reaped_through`, `trimmed_through` and clock reading are those of the
  frames at or below the final E. Step 5c with K the final `trimmed_through`: when the walk started above W, every
  id from W to the one below the walk start must be at or below K, else `Corrupt`; a missing id above K is
  `Corrupt` at or below the certified position and ends the prefix above it; no valid opening frame anywhere and
  no segment 1 is `Corrupt`. `Recovered::catalog` holds the segments above K; `trim_leftovers` the existing ones
  at or below it. Each `SegMeta::activated_at` is read from its segment's header, at a clean open too.
- Step 8 and C8 call `unlink_trim_leftovers` after step 7's and C7's syncs, never before. The step 8 walk for a
  damaged reap header starts at segment K + 1.
- The inspector walks from the lowest segment that exists, applies the gap rule, and reports `trimmed_through`,
  `first_kept` and leftovers as segments with state `"trimmed"` (not a problem).
- `power_loss_with(seed, AnySubset)`.

- [ ] **Tests first** (`tests/trim_recovery.rs`):
  - `crash_between_marker_and_unlink_is_finished_at_open` (kill at `trim.after_sync`: the open unlinks them and
    `first_kept` is right); `power_loss_before_marker_sync_trims_nothing` (every file is there, the floor is the
    old one).
  - `kill_after_trimmed_frame_then_open_cut_by_power_loss_at_every_call`: a trim killed at `trim.after_frame`; the
    crash open is cut by a power loss at each of its storage calls; every later open succeeds and each segment is
    still there or covered by a `Trimmed` frame in the disk snapshot. The clean variant: the writer held at
    `close.before_mark`, the trim started, the final sync fails; the clean reopen in the same boot is cut the same
    way.
  - `reopen_after_trim_through_segment_below_active`: segments 1 to 5, certified in 5, trim through 4; a clean
    close and reopen, a kill and reopen, a power loss and reopen all succeed with `first_kept` in segment 5. Again
    with a rollover torn at the opening frame of segment 6 (the step-back path).
  - `walk_start_gap_must_be_covered_by_the_floor`: the walk-start segment removed by hand, without a marker and
    with a marker that names a lower segment: `Corrupt` both times.
  - `walk_may_start_in_a_trim_leftover`: the trim is cut after its first unlink; the open walks from the leftover,
    then removes it.
  - `trimmed_frame_behind_a_reapref_cut_counts_for_nothing`: a power loss keeps an unsynced `Trimmed` frame and
    drops the body of a `ReapRef` in front of it; every segment stays and the floor is the old one.
  - `trim_cut_at_every_failure_point`: each `trim.*` point, as a kill and as a power loss, then two opens; never
    `Corrupt`; the witness holds.
  - `leftovers_in_any_subset_open`: a trim cut after the marker, then `power_loss_with(seed, AnySubset)` for 200
    seeds; the walk starts at the bottom of the unbroken run and the open removes the rest.
  - `floor_is_not_taken_from_an_opening_frame_above_e`: the `Trimmed` frame is lost with the tail of segment `n`
    while the opening frame of `n + 1` survives; no segment is unlinked.
  - `missing_segment_above_the_floor_is_corrupt`; `missing_segment_below_the_floor_is_fine`;
    `no_valid_opening_frame_and_no_segment_one_is_corrupt`.
  - `trim_floor_survives_rollovers_and_reopens`: the segment with the `Trimmed` frame is trimmed later; after a
    reopen the floor comes from a `Checkpoint`.
  - `trim_older_than_after_reopen_uses_the_header_times`: segments activated at test clock 0, 10, 20 and 30 min;
    a clean close and reopen, and again a kill and reopen; at 35 min `trim_older_than(12 min)` drops the first two
    both times.
  - `reap_segment_named_only_by_trimmed_refs_is_reaped_on_schedule`;
    `damaged_reap_header_named_only_by_trimmed_refs_is_deleted`.
  - `inspect_reports_the_floor_and_leftovers`.
  - `clean_reopen_rewrites_every_internal_frame_after_the_last_record` gains a `Trimmed` frame in its range.
  - `power_loss_any_subset_of_unlinks` (`tests/sim_storage.rs`): over 200 seeds some keep a later unlink and drop
    an earlier one; `Prefix` never does.
- [ ] FAIL, implement, PASS (the tests that call a trim after A is merged). Commit `Retention in recovery`.

### Unit C (parallel): readers and positions below the floor

**Files:** `src/read.rs`, `src/follow.rs`, `src/visible.rs`; tests `tests/trim_read.rs`, `tests/at_or_after.rs`,
`tests/positions.rs`.

**Interfaces.** Consumes `Catalog::{trimmed_through, first_kept}`. Produces, with F the seq of `first_kept`: the
table check comes first (`UnknownPosition` and `PositionLost` as before); then a surviving `p` with seq below F
gives `Trimmed { first_kept }` for `At(p)`, and for `After(p)` unless its seq is F - 1; `Beginning` starts at
`first_kept`; an `AtOrAfter` target below F moves up to F; a follower whose cursor is below the floor returns
`Trimmed` on every call and keeps its cursor; `wait_durable` on a trimmed position is `Ok`. A reader never caches
a handle on a main segment at or below `trimmed_through`. Floor comparisons use seqs, not `Position` order.

- [ ] **Tests first:**
  - `read_at_trimmed_position_is_trimmed`; `after_position_just_below_floor_continues`;
    `after_last_position_of_a_generation_just_below_the_floor_continues` (the floor is the first position of the
    next generation: `After` one seq below reads on, two below is `Trimmed`).
  - `beginning_starts_at_first_kept`; `barrier_on_trimmed_position_is_ok`; `info_reports_first_kept`.
  - `follower_passed_by_a_trim_gets_trimmed_every_call` (three calls; then `follow(AtOrAfter(first_kept))` reads
    on).
  - `batch_in_progress_finishes_on_its_pinned_handle`: a read held at `read.before_cache_insert` on segment 1; the
    trim unlinks it; after release the batch returns segment 1's records.
  - `no_cached_handle_outlives_a_trim`: `testing::cached_main_handles` (unit 0) holds no id at or below the floor
    after the trim, also when a read raced it.
  - Gate 1 rows: `at_or_after_in_trimmed_range_starts_at_first_kept`; it also guards gate 1's clamp of an `AtOrAfter`
    target to the first kept segment (`read.rs`), which no gate 1 test can reach (gate 1 review); the trimmed row of
    `made_up_position_is_classified`; trims in `at_or_after_equals_filtered_full_read`.
- [ ] FAIL, implement, PASS after A is merged. Commit `Reads and positions below the trim floor`.

### Unit D (after A, B and C): crash drivers with trims

**Files:** `tests/support/mod.rs`, `tests/crash_sim.rs`.

- [ ] The workload calls `trim_before` and `trim_older_than` at seeded points; crashes use
  `power_loss_with(seed, AnySubset)`.
- [ ] `Witness`: a barrier-confirmed record may be absent only below a floor that a completed or cut trim call
  could have set; the witness records each trim call's target and whether it returned, through two new methods
  (`trim_called`, `trim_returned`). `check`, `check_open`, `check_survivors` and `settle` keep their signatures:
  the qualification tool includes this file by path and is not in this unit.
  `cargo clippy --workspace --all-targets -- -D warnings` must pass in this unit's worktree.
- [ ] After every open: no main id above the reported floor is missing.
- [ ] PASS. Commit `Crash drivers with trims`.

### Gate 3 teeth

| Seeded bug | Test that must fail |
|---|---|
| Unlink before the marker is synced | `trimmed_frame_is_synced_before_the_first_unlink` (and, since the gate 4 review split it out, `power_loss_after_the_first_unlink_keeps_the_marker`) |
| Unlink trim leftovers in step 6 or C6 | `kill_after_trimmed_frame_then_open_cut_by_power_loss_at_every_call` (its clean variant catches C6), `hand_kill_after_trimmed_frame_then_open_cut_by_power_loss_at_every_call` |
| Fail when the walk-start segment is missing | `reopen_after_trim_through_segment_below_active` |
| Accept a walk-start gap the floor does not cover | `walk_start_gap_must_be_covered_by_the_floor` |
| Count a `Trimmed` frame above a cut | `trimmed_frame_behind_a_reapref_cut_counts_for_nothing` |
| Take the floor from step 3's opening frame | `floor_is_not_taken_from_an_opening_frame_above_e` |
| Start the walk at the lowest segment above W, across a hole | `leftovers_in_any_subset_open` |
| Refuse the next seq in `trim_before` | `trim_before_the_next_seq_is_accepted` |
| Accept a position above the next seq in `trim_before` | `trim_before_a_position_above_the_next_seq_is_unknown` |
| Sync main before reap in a kick-only pass | `kick_only_pass_syncs_reap_segments_first` |
| Compare the floor by `Position` order | `after_last_position_of_a_generation_just_below_the_floor_continues` |
| Leave `trimmed_through` out of `Checkpoint` | `trim_floor_survives_rollovers_and_reopens` |
| Trim the certified segment | `trim_keeps_active_and_uncertified_segments` |
| Accept a missing segment above the floor (the whole step 5c loop off; the walk-start check alone does not catch it) | `missing_segment_above_the_floor_is_corrupt` |
| Report a missing segment below the floor as `Corrupt` | `missing_segment_below_the_floor_is_fine` |
| Cache a handle below the floor | `no_cached_handle_outlives_a_trim` |
| Release `LOCK` before the trim gate | `close_waits_for_a_trim_in_progress` |
| The writer counts a close as served only when the mark was written (`close_served`; a `NoRoom` close stays unserved) | `trim_frame_after_a_markless_close_does_not_hang_close` |
| Drop `synced.wake()` from the sync thread's exit (a guard on v1 code) | `synced_waiter_is_released_when_the_sync_thread_exits` (a `--lib` test; needs `fault-injection`) |
| Leave `activated_at` at 0 in recovery | `trim_older_than_after_reopen_uses_the_header_times` |
| Drop the `AtOrAfter` clamp to the first kept segment | `at_or_after_in_trimmed_range_starts_at_first_kept` |
| The crash open unlinks trim leftovers before its recovery sync (step 7) | `trim_cut_after_its_frame_witness` (release; first failing seed 2) |
| The clean open unlinks leftovers (C8) before its sync (C7) | `trim_cut_after_its_frame_witness` (release; first failing seed 3) |

Long-run: the gate 2 commands (`crash_sim` with 20,000 seeds, with and without `DLOG_REAPABLE=1`; `crash_process`),
now with trims in the workload. `crash_process` is not long: its 50 tests finish in seconds.

**Acceptance:** all gate checks; all 23 teeth rows fail as named; the long runs pass with trims; the review names
no blocker or major finding on the six points of its brief.

---

## Gate 4: Qualification, benchmark, documentation and results for gates 1 to 3

The replay workloads of spec 16.2, R11, the guest speed numbers, R15, and every measurement of spec 21. Three
parallel units, then the results. Review question: does every number in the results have its command and its
"measured" or "inferred", is every claim of spec 20 either measured here or marked, and do the crash cells give
the owner what Q3 needs?

Depends on Q2 (both ways are measured here), Q8, Q9, Q15. It feeds Q3: the owner decides on gate 5 with this
gate's open-time cells.

### Unit A (parallel): benchmark

**Files:** `bench/write-speed/src/{main,stores,report}.rs`, `bench/write-speed/src/open.rs` (new),
`bench/write-speed/Cargo.toml`, `bench/open-v1/` (new: `Cargo.toml`, `Cargo.lock`, `src/main.rs`), the root
`Cargo.toml` (`exclude`), `bench/run-open.sh`, `bench/run-fill.sh`, `bench/README.md`,
`crates/durable-log/src/testing.rs`, `src/env.rs`, `src/recovery.rs` (one switch), `tests/reap.rs`.

**Interfaces.** Produces:
- Crate, feature `fault-injection` only: `testing::CountingStorage::wrap(inner: Arc<dyn Storage>) -> (Arc<dyn
  Storage>, Arc<StorageCounts>)` with `StorageCounts { bytes_written, data_syncs, dir_syncs: AtomicU64 }`; and
  `TestEnv::full_tail_scan: bool`, which makes a clean open run the full scan of step 5d in place of the probe
  (Q2's option b, for measuring only).
- Bench manifest: feature `open-stats = ["durable-log/fault-injection"]`. No dependency on v1 here: the workspace
  has one lock file, and a second `durable-log` in it would tie the crate's tokio to v1's for good. Latency runs
  use the build without `open-stats`.
- The v1 comparison, open mode only: `bench/open-v1`, a small crate that the root manifest lists under
  `[workspace] exclude`, with a `[workspace]` table and a lock file of its own. It depends on
  `durable-log = { path = "../../target/v1-src/crates/durable-log" }`. `run-open.sh` makes that directory with
  `git worktree add --detach target/v1-src e1162a0` (the v1 merge commit) when `STORES` names `durable-log-v1`,
  builds `bench/open-v1` with `--release`, and removes the worktree on exit with `git worktree remove`. It runs
  `git worktree prune` first, so a `target/v1-src` entry left by a killed run does not block the add. The build
  uses `CARGO_TARGET_DIR=target/open-v1` (under the ignored `/target`), so nothing new appears in `git status`.
  Its binary takes the `open` flags below for the states `new`, `clean` and `crash-kill` and writes the same JSON
  fields `open_ms` and `wchar_bytes`, with `format!` by hand: its only dependencies are v1 and tokio.
  There is no git dependency and no `deny.toml` entry. `cargo deny` and the workspace
  checks do not see this crate; CI does not build it; `run-open.sh` runs `cargo clippy -- -D warnings` on it
  before the first cell.
- Store `durable-log-crate`: reads `Journal::info()` before and after each run and writes an `info` object into
  the run's JSON (`syncs`, `sync_time_total_ms`, `sync_time_max_ms`, `certifies`, `exposure_total_ms`,
  `exposure_max_ms`, `spare_waits`, `spare_wait_ms`). New `run` flags: `--segment-mib N`, `--prefill
  background|on-open|explicit|explicit-prepared`, `--rate-mib N` (a throttle for `max` mode), and mode `idle`
  (no appends after 100 reapable records; `--clock-checkpoint-secs N`; reports `Info::syncs` and the `syscw` delta
  from `/proc/self/io`).
- `report`: per store and cell, three latency rows (plain appends, barrier appends, all appends) with p50, p99,
  p99.9 and max, the ratio of each p99 to the no-sync control of the same run, both readings of the 100 ms target,
  and the sync columns: passes per second, mean and maximum pass time, mean and maximum exposure.
- `write-speed open --state new|clean|crash-kill|crash-long-tail|
  crash-short-tail --segment-mib 32|4 --prefill background|on-open --tail-check probe|scan --cell LABEL --rep N
  --dir DIR --out FILE`. It builds the state, then times one `open`. States: `clean` appends 2,000 records and
  closes; the crash states re-execute the binary as a child that appends without barriers and is killed through
  its `Child` handle (its exact PID): `crash-kill` in the middle of a burst, `crash-long-tail` right after a
  rollover into a full-size segment, `crash-short-tail` with less than 1 MiB of the segment left. JSON: `open_ms`;
  `wchar_bytes` (the `wchar` delta from `/proc/self/io`, both stores); `data_syncs` and `dir_syncs` (crate store,
  `open-stats` build); `first_spare_ready_ms` (until `info().main_spares_ready >= 1`); `prepare_ms` for one
  `prepare()` on an `Explicit` journal (the fill rate R is `segment_size / prepare_ms`); `disk_bytes_after_open`
  and `disk_bytes_after_rollover` (allocated blocks of the journal directory).
- `bench/run-open.sh OUTDIR [REPS]` and `bench/run-fill.sh OUTDIR [REPS]` wrap these with the load scripts, as
  `run-phase0.sh` does: same settle step, same PID-only stop, load files deleted on exit. Each writes `meta.txt`
  and one JSON file per run into `OUTDIR`, and a `tables.md` through `write-speed report`. Settings are
  environment variables, each a space-separated list; unit D's commands use exactly these:

  | Script | Setting | Values | Default |
  |---|---|---|---|
  | both | `CELLS` | `quiet`, `cpu`, `cpu-fsync` | `quiet` |
  | both | `SEGMENT_MIB` | whole numbers | `32` |
  | both | `BIN` | path of the `write-speed` binary all cells use | `target/release/write-speed` |
  | `run-open.sh` | `STORES` | `durable-log-crate`, `durable-log-v1` | `durable-log-crate` |
  | `run-open.sh` | `STATES` | `new`, `clean`, `crash-kill`, `crash-long-tail`, `crash-short-tail` | `new clean crash-kill` |
  | `run-open.sh` | `PREFILL` | `background`, `on-open` | `background` |
  | `run-open.sh` | `TAIL_CHECK` | `probe`, `scan` | `probe` |
  | `run-fill.sh` | `PREFILL` | `background`, `explicit`, `explicit-prepared` | `background` |
  | `run-fill.sh` | `RATES_MIB` | whole numbers, or `max` | `max` |
  | `run-fill.sh` | `SECS` | seconds per run | `30` |

  One invocation uses one binary for all its cells, so two numbers that are compared come from the same build.
  `TAIL_CHECK` with `scan`, and the sync counts, need `BIN` to be an `open-stats` build; `run-open.sh` asks the
  binary (`write-speed open --has-open-stats`) and stops with a message if it is not. `durable-log-v1` cells
  skip the states and settings v1 does not have (`crash-long-tail`, `crash-short-tail`, `on-open`, `scan`) and
  say so in `meta.txt`.
- `tests/reap.rs`: `idle_writes_per_hour` prints and asserts the `Checkpoint` writes and syncs of one idle hour of
  test clock with one unreaped reap segment: 120 at `C` 30 s, 12 at `C` 5 min.

- [ ] Write the above; `cargo test -p durable-log --features fault-injection --test reap idle_writes_per_hour`
  passes; a 5 s run of each new mode and of `open` in each state works, for both stores; `shellcheck` passes;
  `cargo deny check` passes with `deny.toml` unchanged; `bash crates/durable-log/scripts/tokio-floor.sh check`
  still passes; after `run-open.sh` ends, `git worktree list` shows no `target/v1-src`.
- [ ] Commit `Benchmark: open time, sync timing, fill rate`.

### Unit B (parallel; the guest speed script after A is merged): qualification in the guest

**Files:** `qualify/tools/src/bin/dlog-qualify.rs`, `qualify/lib.sh`, `qualify/replay-v02.sh`,
`qualify/guest/replay-v02.sh`, `qualify/btrfs.sh`, `qualify/guest/btrfs.sh`, `qualify/guest-speed.sh`,
`qualify/guest/speed.sh`, `qualify/run-all.sh`, `qualify/README.md`.

Owner decision 7 holds: the guest runs only what needs a real filesystem to fail, plus the guest speed numbers
spec 21 asks for. One cell is neither: the cold-cache clean open in `guest-speed.sh`. Spec 21 item 2 wants a
cold-cache number for Q2 and the guest is the one place where dropping the page cache disturbs nothing else, so
the plan keeps it, as an owner-optional cell: `GUEST_COLD_OPEN=0` drops it (see the table at the top). Guest cells
stay out of CI.

- [ ] `dlog-qualify`: two workloads, each with its witness lines and `dmsetup` marks as the v1 workload.
  `trim-clean`: appends with barriers, a `trim_before`, clean close, clean open, more appends with barriers, kill.
  `crash-open`: appends, kill, a crash open, more appends with barriers, kill. `check` learns the gate 3 witness
  rule (a barrier record may be absent only below a floor a trim call could have set) and the generation rule
  (the same after a clean open, higher after a crash open).
- [ ] `replay-v02.sh`: `dm-log-writes` under ext4, then XFS; each workload replayed to every flush point, the
  journal opened twice at each, the witness checked. Settings `FILESYSTEMS`, `WORKLOADS`, `SEEDS`, `RECORDS`.
- [ ] `lib.sh`: if `/lib/modules/$(uname -r)/kernel/fs/btrfs` exists, add the module, its dependencies,
  `mkfs.btrfs` and `chattr` to the initramfs; if not, the btrfs scripts print "btrfs module not found: cell
  skipped" and exit 0, and the results say so.
- [ ] `btrfs.sh`: the v1 replay workload and `trim-clean` on btrfs as `mkfs.btrfs` makes it, and again with
  `chattr +C` on the empty journal directory. Then the probe: a small, nearly full btrfs with copy-on-write on;
  an overwrite of pre-filled zeros returns `ENOSPC`; the journal must report `Failed` and reopen once space is
  freed.
- [ ] `guest-speed.sh` (a benchmark, not qualification; no pass or fail): the `write-speed` binary in the guest on
  overlayfs with its upper layer on ext4, and on that ext4: bursty append p99, barrier p50 and p99, quiet, and
  under `fsync-load.sh` if it runs in the guest. On btrfs with and without `+C`: `durable-log-prewritten` against
  `durable-log-bare` (a growing file), append p99. And, unless `GUEST_COLD_OPEN=0`, the cold clean open: after
  `echo 3 > /proc/sys/vm/drop_caches`, `write-speed open --state clean --tail-check probe` and `scan`, at 32 MiB
  and 4 MiB. The guest gets one binary, the static musl `open-stats` build of `write-speed` (the script builds it
  with `--features open-stats --target x86_64-unknown-linux-musl` and puts it into the initramfs); the probe and
  the scan numbers both come from it. The guest's latency numbers come from that binary too and are labeled so.
- [ ] `run-all.sh`: add `replay-v02.sh`, `btrfs.sh` and `guest-speed.sh` after the v1 scripts, each with its own
  output directory under `QUALIFY_OUT`. Unit D runs only `run-all.sh`, so no script runs twice.
- [ ] Teeth for the checker, as v1 kept them in `teeth.txt`: with "unlink before the marker is synced" and with
  "skip the open mark's sync" seeded, run `replay-v02.sh`. Record what happens. `dm-log-writes` replays in write
  order, so a bug that needs reordering may pass here; if one does, the results say so and name the simulated test
  that catches it.
- [ ] Outputs under `docs/results/phase2-data/qualify/`. Commit `Qualification of the v0.2 paths`.

### Unit C (parallel): documentation (R15, R14, spec 20)

**Files:** `crates/durable-log/README.md`, `crates/durable-log/CHANGELOG.md` (new), doc comments in
`src/options.rs`, `src/journal.rs`, `src/read.rs`, `src/position.rs`, `src/trim.rs`, `qualify/README.md` is
unit B's.

- [ ] README sections, content as spec 20: "Why segments are filled with zeros" (20.1, with the cost table); "How
  to choose `segment_size`" (20.2, with the two worked examples); "Filesystems" (20.3: qualified ones, btrfs and
  the `chattr +C` advice with its costs, ZFS, network filesystems and `allow_network_fs`, tmpfs); and 20.4: the
  `close(&self)` wrapper as a doc test, the generation as a signal, `AtOrAfter` as the "continue from here"
  cursor, prefill modes with `prepare()` and the `Info` fields, retention and its grain, the tokio lower bound.
- [ ] Update what v1's README says and is no longer true: "every open starts a new generation", "a refused append
  takes no position" for observer panics, the 64 MiB empty journal, the list of non-goals.
- [ ] `CHANGELOG.md`: `0.2.0` with the "Breaking in 0.2" list of spec 13, item by item, and the upgrade note: a v1
  build cannot open a journal that 0.2 has opened.
- [ ] Every time or rate in the README that this project has not measured is marked "inferred". Unit D replaces
  the marks for what gate 4 measured.
- [ ] `RUSTDOCFLAGS=-D\ warnings cargo doc --no-deps -p durable-log --all-features` and
  `cargo test -p durable-log --doc` pass. Commit `Documentation for 0.2`.

### Unit D (after A, B and C): measurements and results

**Files:** `docs/results/phase2-durable-log.md`, `docs/results/phase2-data/{bench,qualify}/`,
`crates/durable-log/README.md` (numbers only), `CLAUDE.md` (section 6: the decisions now open).

The measurement commands, in the order of spec 21. Each cell is 30 s and 3 runs unless stated. Raw JSON and
`meta.txt` are committed.

```sh
cargo build --release -p write-speed && cargo build --release -p write-speed --features open-stats \
  --target-dir target/open-stats
STATS=target/open-stats/release/write-speed

# 1. Open time: new, clean, crash; default and small segments; quiet and loaded; both prefill modes; v1 beside it.
#    Times from the plain binary; then the sync and byte counts, one run per cell, from the open-stats binary.
CELLS="quiet cpu-fsync" SEGMENT_MIB="32 4" PREFILL="background on-open" \
  STATES="new clean crash-kill crash-long-tail crash-short-tail" STORES="durable-log-crate durable-log-v1" \
  bench/run-open.sh target/bench-results/p2-open 3
BIN=$STATS CELLS=quiet SEGMENT_MIB="32 4" PREFILL="background on-open" \
  STATES="new clean crash-kill crash-long-tail crash-short-tail" STORES=durable-log-crate \
  bench/run-open.sh target/bench-results/p2-open-counts 1

# 2. The clean probe against a full scan, both from the open-stats binary: warm cache on the host, cold cache in
#    the guest (item 7, the same build).
BIN=$STATS CELLS=quiet SEGMENT_MIB="32 4" STATES=clean TAIL_CHECK="probe scan" STORES=durable-log-crate \
  bench/run-open.sh target/bench-results/p2-probe 3

# 3 and 4. Sync timing and exposure from Info; plain, barrier and all-appends latency against the no-sync control.
#    run-phase0.sh writes tables.md itself.
CELLS="quiet cpu-fsync" MODES=bursty STORES="durable-log-crate durable-log-nosync durable-log-prewritten" \
  bench/run-phase0.sh target/bench-results/p2-latency 30 3
# The independent verifier re-runs the load cell into a new directory:
CELLS=cpu-fsync MODES=bursty STORES="durable-log-crate durable-log-nosync" \
  bench/run-phase0.sh target/bench-results/p2-latency-rerun 30 3

# 5. Fill rate R, the append rate where spare_waits starts to rise, the burst after an open into a short
#    segment, Explicit with and without prepare().
CELLS="quiet cpu-fsync" SEGMENT_MIB="32 4" RATES_MIB="5 10 20 40 80 max" \
  PREFILL="background explicit explicit-prepared" bench/run-fill.sh target/bench-results/p2-fill 3

# 6. Idle writes: counts from the test clock, and one real-time spot check of 5 minutes.
cargo test -p durable-log --features fault-injection --test reap idle_writes_per_hour -- --nocapture
target/release/write-speed run --store durable-log-crate --mode idle --clock-checkpoint-secs 30 --secs 300 \
  --cell quiet --rep 1 --dir target/bench-data/idle --out target/bench-results/p2-idle.json

# 7. Guest, one command: the v1 scripts again on the 0.2 crate, then replay-v02.sh (ext4, XFS), btrfs.sh (with
#    and without +C, and the ENOSPC probe), guest-speed.sh. Defaults: FILESYSTEMS="ext4 xfs", SEEDS="1 2 3 4 5 6".
QUALIFY_OUT=docs/results/phase2-data/qualify qualify/run-all.sh

# 8. The tokio floor.
bash crates/durable-log/scripts/tokio-floor.sh find && bash crates/durable-log/scripts/tokio-floor.sh check

# 9. Disk use against the formulas: disk_bytes_after_open and disk_bytes_after_rollover in p2-open.
# 10. Size.
bash crates/durable-log/scripts/count-lines.sh

# Raw data into the repository: every run's JSON, meta.txt and tables.md.
mkdir -p docs/results/phase2-data/bench
cp -r target/bench-results/p2-open target/bench-results/p2-open-counts target/bench-results/p2-probe \
  target/bench-results/p2-latency target/bench-results/p2-latency-rerun target/bench-results/p2-fill \
  target/bench-results/p2-idle.json docs/results/phase2-data/bench/
```

`docs/results/phase2-durable-log.md`, in this order:

1. **Answer:** what 0.2 changes for a consumer, in ten lines, with the numbers that matter.
2. **Open time** (items 1, 2, 9): tables per state, segment size, cell and prefill mode: open time, bytes written,
   syncs, time until the first spare is ready, with v1 beside it. A paragraph "what a zeroing crash open costs",
   which is the input to Q3. The probe against the scan, warm and cold.
3. **Sync timing and the power-loss window** (item 3): measured exposure, quiet and loaded. It replaces the
   0.4-0.7 s inferred from the Phase 0 prototype; owner decision 3 is restated against it.
4. **Latency** (item 4): plain, barrier and all appends against the no-sync control; both readings of the 100 ms
   target side by side; the independent re-run. No reading is called the acceptance one (D7).
5. **Fill rate and spare waits** (item 5). **Idle writes** (item 6).
6. **Filesystems** (item 7): the replay results on ext4 and XFS; btrfs; the `ENOSPC` probe; then the tables
   labeled "guest numbers", which compare filesystems in one guest and are not compared with host tables.
7. **Tokio floor** (item 8). **Size** against this plan's estimate, and the teeth rows per gate (item 10).
8. **Gaps and caveats**, plainly: what was not run and why, what is inferred.
9. **Open owner decisions:** Q3 with the measured cost and both views; D7 with both readings; Q2 and Q8 with
   their numbers; Q9 with the btrfs numbers; every proposal of revision 5 the owner has not yet confirmed (Q1,
   Q4, Q5, Q6, Q7, Q10 to Q14).

- [ ] Run the commands; load processes are stopped by the scripts by exact PID; load files are deleted.
- [ ] Write the results; replace the README's "inferred" marks where a number was measured.
- [ ] Commit `Phase 2 results`.

### Gate 4 teeth

Rows from unit B's checker teeth and the gate 4 review's fixes. The replay rows run `qualify/replay-v02.sh` in the
guest (`teeth.txt`); the others are host tests.

| Seeded bug | Test that must fail |
|---|---|
| Skip the open mark's sync (`write_open_mark`) | `replay-v02.sh` with reapable records (generation rule) |
| Unlink before the marker is synced (the `wait_covers` call before the unlinks removed) | `trimmed_frame_is_synced_before_the_first_unlink` and `power_loss_after_the_first_unlink_keeps_the_marker` (the replay passes: write order only) |
| Create: no journal directory sync before the `generations` rename | `create_cut_by_power_loss_with_lost_mkdirs_reopens`, `create_after_killed_create_syncs_existing_dirs` |
| Create: that sync only when a mkdir ran | `create_after_killed_create_syncs_existing_dirs` |
| Checker: count a `TRIM` line whether or not the point reaches its mark | `checker_rejects_segments_gone_before_the_trim_mark` (`dlog-qualify` unit test) |
| Checker: ignore `TRIM` and `TRIMMED` lines | `checker_accepts_a_completed_trim` (`dlog-qualify` unit test) |
| Checker: read an unparseable `--upto-mark` as mark 0 | `upto_mark_parses_only_known_marks` (`dlog-qualify` unit test) |

The trim tests hold every sync pass with a failure point until the trim is seen waiting for its frame's sync
(`testing::synced_offset_waiters`), so no thread timing decides whether the bug shows. Before the review they did
not, and one teeth run passed the power-loss loop with the bug.

Run in the review (measured): every row above fails as named; the two trim tests fail at the same assertion in 6 of
6 runs with the bug, and pass 200 of 200 runs without it. The results (section 7.3) count 8 rows: one per bug and
failing test, the create sync removal once; the replay's pass on the trim bug is a miss, not a row.

### Gate 4 review and acceptance

A whole-branch review of the 0.2 crate against the spec and `docs/requirements.md`, plus the gate review.
Independent verification from a clean clone re-runs: the gate checks; the load cell of item 4; one open-time cell
of its choice; `replay-v02.sh` with one seed on one filesystem.

**Acceptance:** all gate checks; both replay workloads pass at every flush point on ext4 and XFS; the btrfs cells
pass or are reported as skipped with the reason; the `ENOSPC` probe passes; every item of spec 21 except the
sealing cell is in the results with its command and its mark; no speed number is a pass or fail. Then STOP and
hand the results to the owner. Gate 5 starts only on the owner's word.

---

## Gate 5: Sealing (R7), last and droppable

Built only if the owner asks for it after reading gate 4's crash-open cells (Q3; lean c). If the owner says no,
or this gate's review finds a blocker that cannot be fixed, the gate is dropped: gates 1 to 4 ship the crash open
that zeroes the whole tail and refuse a `SEALS` flag, and nothing in them changes. The format does not change
either way. Review question: after sealing, does any walk, read, scan or rewrite depend on a byte at or after a
seal offset; is any byte from before the crash trusted; and does every cut of a sealing open leave a state the
next open recovers?

Order: unit 0, then A; B is written against unit 0 and goes green after A; then C and D, in parallel, after A and B.

### Unit 0 (first, alone, coordinator): shared signatures

Files: `src/state.rs`, `src/format/frame.rs`, `src/recovery.rs`, `src/inspect.rs`, `src/storage/sim.rs`,
`src/failpoint.rs`. Commit `v0.2 gate 5 signatures`.

```rust
pub(crate) struct SegMeta { .., pub seal: Option<u64> }       // the offset where a sealed segment ends
Recovered { .., pub seals: Vec<(u64, u64)> }                  // (segment id, seal offset) applied in the walk
pub struct SealReport { pub segment: u64, pub offset: u64, pub sealed_by: Generation, pub dead_bytes: u64 }
InspectReport { .., pub seals: Vec<SealReport> }
impl SimStorage { pub fn fence_reads(&self, path: &Path, from: u64); pub fn fence_hits(&self) -> u64; }
    // a read that touches a byte at or after `from` fails and is counted
// decode_payload accepts GEN_FLAG_SEALS; every other flag bit stays Unsupported.
```

New failure points: `open.seal.after_frame`, `open.seal.after_sync`.

### Unit A: sealing in recovery and open

**Files:** `src/recovery.rs`, `src/open.rs`, `src/inspect.rs`, `examples/inspect.rs`; tests `tests/seal.rs`.

**Interfaces.** Produces, by spec 8:
- Step 3: the opening `GenerationStart` of segment `n + 1` with `SEALS` seals segment `n` at the offset X it
  names. It must name `n`, and X must be on an 8-byte boundary inside `n`; else `Corrupt`. If `n` is not part of
  the walk (trimmed, or a leftover below the walk start), only the name and the alignment are checked and the
  seal is applied to nothing.
- Step 4: the walk must arrive exactly at X and does not read the bytes there; stopping before X or a frame across
  X is `Corrupt`. It goes on with the sealing `GenerationStart`, which must name the next seq as its first.
- Step 5d never scans a sealed tail. Step 7 never reads or rewrites at or after a seal offset.
- Step 6 with R7, `T = size - E`: `T <= env.short_segment`: zero and sync as before; else leave the tail.
- Step 9: case a when the tail was zeroed and the frame fits. Case b otherwise: `make_short`, activation, the
  `GenerationStart` with `SEALS` when the tail was left (hit `open.seal.after_frame`), `sync_data` (hit
  `open.seal.after_sync`), and only then the threads. Case c, the short segment cannot be made: zero the whole
  tail, sync, case a; if the frame does not fit either, `NoSpace`.
- The catalog carries `seal`. The inspector reports each seal and never parses a dead tail.

- [ ] **Tests first** (`tests/seal.rs`; 1 MiB segments, 64 KiB short segments):
  - `crash_open_with_long_tail_writes_at_most_one_short_segment`: the open's zero writes sum to at most
    `env.short_segment`.
  - `short_tail_is_zeroed_in_place`; `repeated_crash_opens_add_no_segment` (five kills in a row: one sealed
    segment, one short one).
  - `sealed_tail_is_never_read`: `fence_reads` at every seal offset; open, a later crash open and `inspect` pass
    with `fence_hits() == 0`.
  - `stale_reapref_behind_a_seal_stays_dead`: the `ReapRef` that ended the prefix lies behind the seal; its reap
    segment is reaped; no later open or read returns it.
  - `crash_open_cut_at_every_call`: every storage call of a sealing open, as a kill and as a power loss, then two
    more opens; the witness holds and the unfinished short segment is gone.
  - `sealing_segment_without_its_frame_is_not_entered`: killed at `open.seal.after_frame`; the short segment's
    first frame is then zeroed by hand (`testing::overwrite_main_frame`), so the header is activated and the frame
    is missing. The next open's walk ends at E in the old segment, applies no seal, unlinks the short segment, and
    every barrier record reads back.
  - `sealing_open_short_segment_is_a_new_file`: as gate 2's `crash_open_short_segment_is_a_new_file`, with a long
    tail: the stale spare is removed, the short segment is created, and it is zero after its first frame.
  - `sealing_frame_is_synced_before_open_returns`: the test clock is paused, so the sync thread makes no pass;
    when `open` returns, the disk snapshot holds the sealing frame and the short segment's name.
  - `walk_that_stops_below_a_seal_is_corrupt`; `frame_across_a_seal_is_corrupt`;
    `seal_naming_another_segment_is_corrupt`; `seal_of_a_trimmed_segment_is_checked_by_name_only`.
  - `damaged_sealing_frame_is_corrupt_not_a_cut`: a bit flip in the sealing frame with records after it.
  - `recovery_sync_never_rewrites_a_sealed_tail`: no write at or after the seal offset in the trace.
  - `no_room_for_short_segment_falls_back_to_zeroing`; `fallback_without_room_for_the_frame_is_nospace`.
  - `seals_flag_is_unsupported_format_without_r7` is replaced by `seals_flag_is_read`.
  - `inspect_reports_seals`.
- [ ] FAIL, implement, PASS. Commit `Sealing crash open`.

### Unit B (parallel with A; green after A): readers across a seal

**Files:** `src/read.rs`; tests `tests/seal_read.rs`.

- Produces: in a sealed segment, frames must run exactly to `SegMeta::seal`; the bytes after it are not read; the
  next segment's first seq must equal the next seq. The sparse index stops at the seal.
- [ ] **Tests first:** `read_and_index_across_a_sealed_and_a_short_segment` (reads from `Beginning`, `At` in each
  segment, with `index_cache_segments` 0 and 16); `sealed_tail_is_never_read_by_readers` (`read`, `latest`
  walking back, a follower; `fence_hits() == 0`); `read_that_stops_below_a_seal_is_corrupt`.
- [ ] FAIL, implement, PASS after A is merged. Commit `Reads across a sealed segment`.

### Unit C (after A and B; parallel with D): crash drivers and long runs with the seal path on

**Files:** `tests/support/mod.rs`, `tests/crash_sim.rs`.

- [ ] The drivers fence every seal offset the inspector reports and assert `fence_hits() == 0` at the end of each
  seed; `tail_is_zero_on_disk_whenever_open_returns` skips sealed tails and only those.
- [ ] Commit `Crash drivers with sealed segments`.

### Unit D (after A and B; parallel with C): qualification, open-time cells, results

**Files:** `qualify/tools/src/bin/dlog-qualify.rs` (the `crash-open` workload leaves a tail above 1 MiB at its
first kill), `bench/write-speed/src/open.rs` (nothing new: the `crash-long-tail` state now seals),
`docs/results/phase2-durable-log.md`, `docs/results/phase2-data/`, `crates/durable-log/README.md`.

- [ ] `WORKLOADS=crash-open qualify/replay-v02.sh` on ext4 and XFS: every flush point opens and holds the witness.
- [ ] `CELLS="quiet cpu-fsync" SEGMENT_MIB="32 4" STATES="crash-long-tail crash-short-tail" bench/run-open.sh
  target/bench-results/p2-seal 3`.
- [ ] Add a section "Sealing" to the results: the two crash cells before and after, the disk a sealed tail
  strands, the fill after a sealing open. Update the README's cost table row "Open time, after a crash".
- [ ] Commit `Sealing: replay, open-time cells, results`.

### Gate 5 teeth

| Seeded bug | Test that must fail |
|---|---|
| Parse past a seal in the walk | `sealed_tail_is_never_read` |
| Write the frame without `SEALS` | `stale_reapref_behind_a_seal_stays_dead` |
| Enter an open-made segment without its frame | `sealing_segment_without_its_frame_is_not_entered` |
| Rewrite past a seal in step 7 | `recovery_sync_never_rewrites_a_sealed_tail` |
| Reuse an old spare as the short segment | `sealing_open_short_segment_is_a_new_file` |
| Skip the short segment's `fdatasync` | `crash_open_cut_at_every_call` |
| Start the threads before the sealing frame is synced | `sealing_frame_is_synced_before_open_returns` |
| Read past a seal in a reader | `sealed_tail_is_never_read_by_readers` |

Long-run: `DLOG_SEEDS=20000 cargo test --release -p durable-log --features fault-injection --test crash_sim`, and
again with `DLOG_REAPABLE=1`, both with the seal path on; `crash_process`.

**Acceptance:** all gate checks; all 8 teeth rows fail as named; both long runs pass; the replay workload passes
on ext4 and XFS; the results show the sealing cells beside the zeroing ones. If a teeth row cannot be made to fail
by its named test, the row gets a deterministic test before the gate may merge.

---

## Self-review (2026-12-08)

Run against the spec, per the writing-plans skill. Fixed inline; what is worth knowing:

- **Spec coverage.** R1 to R17 each have a unit: R1 G1-A; R2, R3, R14 G1-B; R12 and the class part of R11 G1-C;
  R13, R16 G1-D; R4 G1-E; R17 G2-A; R9 G2-B; R8 G2-C and G2-E; R5, R6 G2-D; the crash open without R7 G2-E; R10
  G3; R11's guest work, R15 and spec 21 G4; R7 G5. Spec 12's close rule is G2-B (reaper) and G3-A (trim, the
  gate). Spec 14's inspector additions are split over G2-A, G2-D, G3-B and G5-A.
- **Tests the spec lists under R7 that need no seal** are placed in gate 2, because gate 2 ships short segments:
  `segment_made_by_an_open_is_entered_only_through_its_generation_start`, `v1_generation_start_reads_as_unsealed`,
  `record_larger_than_short_segment_rolls_at_once`, and a short-segment sibling of the sealed read test.
- **Tests this plan adds to the spec's lists,** each for a rule that had a seeded bug or a new code path and no
  named test: `kept_spare_rename_is_made_durable_by_the_clean_open` (C7's directory fsyncs),
  `crash_open_without_r7_cut_at_every_call`, `internal_frames_follow_the_placement_order`,
  `kick_only_pass_does_not_restart_exposure`, `visible_after_returns_a_position_published_at_close`,
  `prepare_now_returns_after_the_directory_fsync`, `idle_writes_per_hour`, and the five Review Focus tests.
- **Disjoint files.** Inside each gate, the parallel units' source and test files do not overlap; a file two
  units need (`journal.rs`, `state.rs`, `open.rs` in gate 1) is changed by unit 0 or given to one of them.
- **Type consistency.** `classify_position`, `next_seq_to_issue`, `make_short`, `prepare_now`, `request_short`,
  `TailState`, `Boot`, `start_threads`, `clean_open`, `unlink_trim_leftovers`, `Catalog::first_kept`,
  `power_loss_with` and `fence_reads` are each declared once, in a unit 0, and used under that name.
- **Open points an executor must not guess.** The exact fields of v1's private `Start` in `open.rs` (unit 0 of
  gate 2 reads the file and keeps them). The tokio floor (the script decides). Which v1 tests change in gate 2
  (unit E's last step runs the suite and decides each from the spec).
- **Proportion.** This plan is about two thirds of the spec's length and about as long as the v1 plan; code blocks
  hold signatures only.

## Plan review log

Draft 1 (2026-12-08): written from spec revision 5 after its second review. A plan review comes before gate 1
starts; its findings and each gate's review fixes are recorded here, as in the v1 plan.

Draft 2 (2026-12-08): fixes for the review of draft 1, whose verdict was "needs fixes": one blocker, seven major
findings and a list of minor ones. Not yet re-reviewed.

| Finding | Fix |
|---|---|
| B1. The tokio floor cannot be found inside the workspace: one lock file, and another member needs a newer tokio | The script works on a copy of the crate outside the workspace with its own lock (G1 unit E). No v1 dependency enters the workspace (G4 unit A) |
| M1. G1 unit A needs `from_parts`, which unit B wrote | Unit 0 writes `from_parts` and `parts` in full; B keeps their tests and docs |
| M2. G2 order: B needs C's `request_short`; D's tests need the dispatch; the `open.short.*` points had no owner | The order note says who waits for whom; unit 0 wires the dispatch; C hits `after_rename` in `make_short`, D and E hit `after_activate` |
| M3. v1 tests that R6, the short first segment and the new error shape break had no owner | Unit 0 fixes the `ObserverPanicked` patterns; A lists the size pins; E gets a last step with the files; `TestEnv::short_segment: None` is defined |
| M4. Changing `Witness::check` breaks the qualification tool, which includes the file by path | `check` keeps its signature; `check_open` is new (G2 unit F); new methods only in G3 unit D; both run the workspace clippy |
| M5. Test accessors and `PosClass` without an owner | `Preparer::pending_fills` and `testing::pending_main_fills` (G2 unit 0), `testing::cached_main_handles` (G3 unit 0); `PosClass` is v1's, named in G1 unit 0; the observer test uses `read` and `wait_durable` |
| M6. Unit D's settings were never given to unit A; the v1 git dependency | A table of settings with defaults in G4 unit A; the redundant report line is gone; `bench/open-v1` outside the workspace, by path on a git worktree at the v1 merge commit, open mode only |
| M7. Probe and scan came from different builds | Both from the `open-stats` binary, chosen by `BIN`; the guest gets that same build |
| Owner-question table | Q6, Q11, Q12, Q4, Q1, Q7 name their units; a row for the cold-cache guest cell |
| QEMU scope; `run-all.sh`; scripts run twice | The cold-cache cell is owner-optional (`GUEST_COLD_OPEN=0`); `run-all.sh` has a step and is the one guest command |
| Exposure for `Withdrawn` | A line and `withdrawn_frame_starts_exposure` in G2 unit B |
| `SegMeta::activated_at` after a reopen | A's writer sets it, B's recovery reads it from the header; `trim_older_than_after_reopen_uses_the_header_times` and a teeth row |
| Sync waiters get `Closed` | No change needed: v1's exit guard already wakes `Synced`. The plan now says so and adds a guard test and a teeth row; `state.rs` stays out of A's files |
| `frame_len` as `const fn`; `Recovered::clean_close`; private helpers `clean_open` needs | All three in G2 unit 0: `const fn`; `was_clean()`, with the field removed by D; `start_reading` and `reap_leftovers` made `pub(crate)` |
| Teeth | G1's two classification rows are marked as guards; G5's three rows name new deterministic tests; G2 has a row for "reuse an old spare" with `crash_open_short_segment_is_a_new_file` |
| Paths; raw data; the reviewer line | `crates/durable-log/scripts/` everywhere; a copy step into `docs/results/phase2-data/bench/`; "most capable model", no model name |
| Estimates | G2 test +150 for the v1 tests; G4 "Other" 940 to 1,500 |

One correction to the review's text, checked by search: `Error::ObserverPanicked` is used three times outside
`src/`, all in `tests/write_path.rs`; the benchmark and the qualification tool do not name it.

Draft 3 (2026-12-08): fixes for the focused re-review of draft 2. Its verdict: no blocker; the approaches of B1
(the floor on a copy outside the workspace) and M6 (the v1 crate outside the workspace) were run and work.

| Finding | Fix |
|---|---|
| MA1 (run). `find` fails: the copy keeps the committed tokio requirement, so no lower pin resolves; `--precise 1.28` is rejected; the floor is probably 1.28, not near 1.27 | `find` rewrites both requirements in the copy to `"1"`; the script appends `.0`; the expected floor is 1.28 with what the review ran and what it did not (G1 unit E) |
| MA2. G2 unit 0: files under-listed, green state undefined, the reserve constant against the v1 pins, `info()` on `todo!()`, too big for a coordinator step | Files list the users of the changed types; a paragraph states what is real, what is `todo!()` and that the commit is green; unit A sets the four size constants with the pins; `ready_count` and `pending_fills` are real in unit 0; the open path split is a new serial unit 0b |
| Minor 1. G3 unit 0 struct literals | `writer.rs`, `open.rs`, `open_clean.rs` listed; the commit's green state is stated |
| Minor 2. G2 red window | A paragraph "The red window"; D's PASS covers its own tests and names whose the other failures are |
| Minor 3. Cost of `find`; what CI runs | Walk down from the committed floor, stop at the first failure, cheap build first; gate 4 does not search again; the CI job runs `check` |
| Minor 4. `bench/open-v1` leftovers | `CARGO_TARGET_DIR=target/open-v1`; `git worktree prune` at the start |
| Minor 5. `#[non_exhaustive]` comment | Says it bites integration tests and the bench |
| Nits | Gate 5 order is the same in the table, the order line and both unit headers (C with D, after A and B); Q10 names unit 0; the v1 binary writes JSON by hand |

### Gate 1 (2026-12-08)

Built as planned: unit 0, then A to E in parallel worktrees, merged `--no-ff`. All gate checks passed; all 13 teeth
rows failed as named; a two-generation journal written by the gate branch inspects clean with v1 (`e1162a0`).
Tokio floor measured at 1.28.0 (1.27.0 does not build: `watch::Receiver::wait_for`); no advisory touches the parts
the crate uses. Lines against v1: production +330 (plan 370), test +1,545 (plan 820), other +150 (plan 60).

Departures the review accepted: the reaper wakes every `C` with nothing to reap (it writes nothing); `certifies`
counts publishes that moved `durable`; `checkpoint_wanted` is read at the start of a pass; a v1 test moved its kill
time to keep testing the bump; `RealStorage::fs_type` makes a relative path absolute (a missing relative directory
opened as `Unknown` and skipped the refusal); the `minimal tokio` script starts from the workspace lock.

| Review finding (Fable; no blocker, no major) | Fix |
|---|---|
| Minor 1. `visible()` doc says "record a read would reach" | Reworded to spec 10; points to `latest()` |
| Minor 2. `checkpoint_wanted` read at pass start can cost one extra `Checkpoint` | Accepted: at most one per `C`, inside L; clearing it after the write could drop a later request |
| Minor 3. The `AtOrAfter` clamp to the first kept segment has no guard | Gate 3 unit C's test guards it; teeth row added |
| Minor 4. `tokio-floor.sh` resolved every other dependency fresh | The copy starts from the workspace lock |
| Nits 5 to 9 | Mount-order case documented; the rest accepted as they are |

### Gate 2 (2026-12-09)

Built as planned: unit 0, then the units in parallel worktrees, merged `--no-ff` (#12, `9867a7a`). All gate checks
passed on the final head, with `crash_sim` at 20,000 seeds with and without reapable records. All 30 teeth rows
fail as named. A v1 build refuses a revision 2 journal and leaves its files untouched. Lines against gate 1:
production +1,458 (plan 910), test +5,724 (plan 2,220). Both run well over the plan: the review fixes, the crash
drivers with clean opens and the v1 fixtures account for most of the test lines.

Departures the reviews accepted: `OnOpen` is tested with a failpoint at the wait (the plan's test caught the bug only
when the fill lost a race); teeth row 21 names the broad bug (frames limited by the end of the file), and the
literal bug fails `writer_replies_noroom_when_tail_used`; `SpareError` gained an `Io` variant so `make_short` keeps
its error; the clean open hands its kept reap spare to the reap preparer.

| Review finding (Fable, two rounds; then the independent verifier and CI) | Fix |
|---|---|
| Major 1. An interrupted create was never made durable (also in v1): a power loss after a crash reopen could lose the journal | The crash open syncs the journal directory and its parent |
| Re-review Major N1. That fix failed the open when the parent cannot be read (write and search only) | The parent's sync is skipped when its open is refused with a permission error; spec 5.6 marks it for the owner |
| Minor 2. A kept reap spare went unused after a clean open | The clean open hands it to the reap preparer |
| Minor 3. Clean condition b was untested | A test with a hand-built close mark |
| Minor 4. A v1-full segment refused a `Checkpoint` the spec says fits | Spec 5.2 corrected to the code: the whole reserve counts as used |
| Minor 5, N3. Negative waits checked `!is_finished()` on spawned tasks | They poll the future once |
| Minor 6. `write_close_mark` could drop a full spare when the short segment has a lower id | Accepted and documented there: the mark is the last frame, and the file stays for the next clean open |
| Re-review N2. A `crash_sim` arm accepted a clean reopen after a failed journal | It now requires a crash open |
| Decision (b). A preparer or reaper failure after the writer commits to the close failed the close | It does not; spec 12 marks it for the owner |
| Verifier. Seed 19250 with reapable records: an orphan reap segment, activated in the page cache only, became a spare with a stale body after a later power loss | Step 8 deletes a reap segment activated above the certified position that no accepted `ReapRef` names; new test, teeth row 29 |
| Gate 3's crash driver, seed 204. Unsynced unlinks in step 6 could leave a hole | Step 6 syncs `main/` between the unlinks; teeth row 30 |
| CI. Three tests raced the journal's threads (the orphan test, two `OnOpen` tests, the on-demand fill test) | Each holds the thread it raced or waits for it; 0 failures in 1,200 parallel runs each |
| CI. The two suites, run one after the other, passed the test job's 30 minutes | One job per suite, in parallel |

Lesson for the next gates: the local checks ran each test file alone and missed every race CI found. Each gate now
runs its changed test files 200 times under parallel load before its pull request.

### Gate 3 (2026-12-09)

Built as planned: unit 0, then A (trim calls), B (recovery), C (readers) and D (drivers) in parallel worktrees,
merged `--no-ff` (#14, `d85b00b`). All gate checks passed from a clean clone, with `crash_sim` at 20,000 seeds
with and without reapable records. All 23 teeth rows fail as named (21 rows, though the acceptance line said 20,
plus two for the new driver). Lines against gate 2: production +601 (plan 620), test +3,552 (plan 1,510).

Departures the review accepted: recovery takes `reaped_through` and the clock only from accepted frames, so step 3's
frame is a lower bound; a floor at or above E's segment is `Corrupt`; a reader below the floor takes a new snapshot
on `NotFound`; trim leftovers' `ReapRef`s are not checked; an empty `main/` is `Corrupt` only when some table entry
starts above seq 1 (the brief's rule refused a create cut twice). Each spec rule that is new here is marked "gate 3
decision, for the owner to confirm".

| Review finding (Fable; then the verifier, the stress step and CI) | Fix |
|---|---|
| Major 1. The crash drivers did not catch this gate's bugs | A driver phase kills a trim after its frame and cuts each reopen by power loss; it catches the leftover-order bugs (seeds 2 and 3) |
| That driver: unsynced unlinks in step 6 left a hole (seed 204) | Step 6 syncs `main/` between unlinks (also merged into gate 2) |
| Minor 1. A sync thread panic made a waiting trim return `Closed` or `Failed` at random | The thread's exit guard fails the journal first when it panics |
| Minor 2. An empty `main/` opened empty | `Corrupt` when some table entry starts above seq 1 |
| Minor 3. Clock steps and the `<=` bound were not stated | Spec 10 states both; marked for the owner |
| Minor 4. A trim could return `Closed` over an I/O error | A trim always returns `Failed` with its cause; an unlink error after the close commits fails only the trim |
| Minor 5. `ReapRef`s in trim leftovers were checked | Skipped at or below the floor |
| Minor 6. The close's wait at the trim gate was unbounded in the text | Stated: one unlink per dropped segment and one directory sync |
| Teeth. Row 19 failed 7 of 10; a driver test flaked 1 of 17 | The test waits until the waiter parks again (10 of 10); the hold is armed after `sync_idle` |
| Verifier. Plan rows 14, 18 and 19 did not say what fails | Reworded as run |
| Stress and CI. Three trim tests raced a preparer's sync or a kicked sync pass | The failure is armed on the active segment's id; the sync pass holds until the power loss |

Every changed test file ran 200 times under eight parallel copies before the pull request. CI still found one race
the stress step missed (8 in 1,600 at sixteen copies), so the stress step now runs sixteen copies.

### Gate 4 (2026-12-09)

Built as planned: units A2 (test support), B2 (qualification tools), C (docs) in parallel worktrees, then D (the
measurements and `docs/results/phase2-durable-log.md`), merged `--no-ff` (#16, `97d808f`). Every measurement step
ran and passed; the guest replays passed at every flush point on ext4, XFS and btrfs, and the `ENOSPC` probe passed.
All gate checks passed from a clean clone, with the fault-injection tests on both static musl targets. The verifier
re-ran the load cell, one open-time cell and one replay; the readings held except the plain/control ratio (2.86x,
then 0.40x), now reported as noise. Lines against gate 3: production +239 (plan 40), test +387 (plan 20); the
"Other" column (bench, qualify) is not counted by the script.

Departure: the btrfs replay found a create-order bug present since v1 (`generations` durable before `main/` and
`reap/`). Fixed in this gate (`9d6e173`) with a journal directory sync after the mkdirs; spec 5.5, 5.6 and section 8
say so. `SimStorage` gained `UnlinkLoss::AnySubsetAndMkdirs` to test it.

| Review finding (Fable; then the verifier and the stress step) | Fix |
|---|---|
| The "directories already existed" half of the create fix had no guard | `create_after_killed_create_syncs_existing_dirs` |
| `trimmed_frame_is_synced_before_the_first_unlink` passed once with its bug | Held by failure points; the power-loss loop is its own test; 6 of 6 fail with the bug, 200 of 200 pass |
| The checker's trim rule had no teeth | Two checker self-tests; `--upto-mark` refuses unknown marks |
| `run-open.sh` and `run-fill.sh` exited 0 when a cell failed; absolute paths in `meta.txt` | Exit 1 and list the failed runs; paths relative to the repository |
| Results errata: `crash-short-tail` did not isolate a short tail; byte counts; a range | Corrected; the bench fix is a listed gap |
| Verifier: one re-run rep had a 1.4 s spare wait | Reported in results 5.1 (the first rollover after open, inferred) |

Every changed test target ran 200 times under sixteen parallel copies: 0 failures. CI passed on the first run.
Not done, listed in results section 8: `crash_sim` drivers in the mkdir loss mode, and repair of a create cut by a
0.1 build. Gate 5 (R7) waits for the owner.
