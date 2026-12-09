# CLAUDE.md: durable-log, an embedded append-only journal for Rust

> Read this file, then `docs/requirements.md`. Crate and repository name: `durable-log` (imported as `durable_log`).
> License: MIT OR Apache-2.0 (`LICENSE-MIT`, `LICENSE-APACHE`; set `license = "MIT OR Apache-2.0"` in `Cargo.toml`).
> This repository is PUBLIC: never add details of the consuming project (names, paths, internal identifiers,
> people, hosts). If a private background folder was given to you outside this repository, read it for context
> only and never copy its content, names or paths into this repository.

## 1. What this project is

A small, pure-Rust, embedded, single-process append-only log ("journal") with:
- records visible to readers as soon as they are written to OS buffers (no fsync on the append path);
- a background sync that never blocks appenders, and a published "durable up to" position;
- a cheap per-record durable barrier for the few records that must survive a power loss before the caller replies;
- reading from a position onward, in order, plus live followers;
- time-based removal of short-lived records ("reapable"), with a stated physical-deletion bound;
- crash recovery to a consistent prefix, fail-loud on corruption below what was certified durable.

The first consumer is a long-running local service whose current journal (redb, one fsynced commit per record) makes
each user action wait on a chain of serial fsyncs under disk load: per-record commit p50 195 ms / p99 1,085 ms,
about 12 records per action. It will use this crate through Cargo only. The crate must stay general: opaque byte
records, no consumer types.

The owner makes the decisions marked "owner"; a coordinating agent briefs this project and reads its results.

## 2. Phase 0 FIRST: the write-speed decision gate

Building the crate is NOT yet decided. The owner's position: an append-only log should make writes much faster and
cheaper than redb; decide once there is write-speed data. So the first deliverable is a benchmark kept in this repo
(it becomes the crate's own benchmark later).

Stores, same workload each:
1. `redb-immediate`: redb 4.x, one write transaction per append, `Durability::Immediate` (the baseline).
2. `redb-none-periodic`: `Durability::None` per append + an `Immediate` commit every 100 ms when dirty (redb
   maintainer's recommended pattern; note that it loses the unflushed tail on a PROCESS crash).
3. `fjall`: fjall 3.1.x, default buffered inserts + `persist(SyncData)` every 100 ms when dirty. (Known: its persist
   holds the journal writer lock during fsync, upstream issue #347; an unmerged write-pipeline PR #339 does not change
   that.)
4. `durable-log-bare`: one writer thread owning an `O_APPEND` file; callers get a reply after `write_all`; a sync thread
   `fdatasync`s a cloned fd every 100 ms when dirty and publishes the durable position. Length + crc framing.
5. `durable-log-barrier`: as 4, 1 append in 50 waits for its durable position before replying (report separately).

Workload: records of about 86 B and 169 B in equal mix plus one 200 KiB record every 100 appends; 4 concurrent tokio
callers appending bursts of about 12 records back to back with 50 ms between bursts; plus a single-caller
max-throughput run. Never fsync on a tokio worker (`spawn_blocking` or a channel). 30 s per run, 3 runs per cell.

Cells: quiet; CPU load (`bench/load/cpu-hogs.sh`, about 2x the core count, on all cores); CPU + fsync load (add
`bench/load/fsync-load.sh` with 6 writers on the SAME filesystem as the store's files).

Report `docs/results/phase0-write-speed.md`: per store x cell, append latency p50 / p99 / p99.9 / max (all appends;
200 KiB appends and barrier appends separately), throughput, fsyncs per second, worst writer stall during a sync,
compared with the baseline numbers above. Mark measured vs inferred; state caveats. Then STOP and hand back: the
owner decides.

## 3. If the owner says build

Requirements: `docs/requirements.md`. Decided so far:
- **Dense, never-reused positions are negotiable.** Dense + visible-before-durable + never reused after power loss
  cannot all hold (a lost unsynced tail's positions get issued again). Propose a contract, such as a generation number
  or a per-open base, so a consumer can detect a reset; the owner decides with the full picture.
- No migration path from other stores is needed.

Platform: Linux; static musl on x86-64 and aarch64 must build and pass; ext4, XFS and Docker overlayfs must be
qualified (tmpfs is restart-only storage).

## 4. Known hard parts (an independent review of a first design; the design must answer each)

1. Position identity across power loss and fresh starts (section 3).
2. If reapable records live in a separate log: the authoritative commit boundary across both logs, write order,
   orphans, and telling an intentionally reaped file from a lost one. A single log with per-segment encryption keys
   (delete the key to reap) may remove this whole problem: size both.
3. What a durable barrier certifies; capture the completed prefix and file generations before syncing.
4. Rollover without putting a directory fsync on the append path; recovery when a torn tail sits in a predecessor.
5. Sticky failure: partial writes, ENOSPC, failed truncate or directory sync, writer-thread death, every waiter
   released with an error; a later good sync never clears an earlier failure.
6. Reader snapshots across rollover and reaping (positional reads, pinned segments).
7. Index: cold-start rebuild and a stated memory bound.
8. Admission: byte-bounded queue, batch limits, cancellation before vs after acceptance.
9. Clean shutdown state machine (followers that never finish must not block it).
10. Format: version field, size limits before allocation, an inspection mode that never repairs.
11. Fault injection: deterministic failure points, a witness of acknowledged and barrier positions, process kill and
    simulated power loss as separate tests, repeated recovery, plus filesystem qualification.
The review's estimate for the full design: 1,800-2,600 production and 2,800-4,200 test lines. Track real numbers.

**Prior art to study before designing** (read their source; borrowing code requires keeping their license notice):
- `seglog` (crates.io, Apache-2.0; storage layer of the "tephra" event store): CRC-framed segment files, a commit
  marker per batch, crash recovery shared by followers and the writer, named crash points through the write and
  recovery paths, and power-loss replay with Linux `dm-log-writes`. Note the difference: it publishes a batch at
  commit, just before its fsync returns, and the write path syncs; this crate decouples the two.
- `wal-db` (crates.io): pwrite append, group-commit `sync()`, torn-tail truncation; byte positions, no lock file.
- fjall's journal (`src/journal/`): framing and recovery; and its issue #358 (torn large record makes open fail) as
  a case to test against.

## 5. How to work here

- **Verify by running.** A claim counts only when it has been run and seen; a load-bearing claim is re-run by someone
  other than its author before it is reported as verified. Mark measured vs inferred everywhere.
- **Tests with teeth:** for every guard test, reintroduce the bug in production code and show the test fail.
- **No wall-clock timing assertions** in tests; use paused clocks, held requests, deterministic failure points.
  Flaky tests are root-caused, never retried or loosened.
- **Languages:** Rust. Shell is fine for the load scripts. No Python in anything the build or CI runs.
- **Load tests:** stop every load process by its exact PID after reading `/proc/<pid>/cmdline` (the scripts do this);
  never `pkill`, `killall` or `pgrep -f`; delete load files after each run.
- **Git:** merge commits only (no squash); never a bare `git stash`; commits and PR text carry NO AI attribution (no
  Co-Authored-By, no session links, no "Generated with").
- **Writing:** US English; plain, short sentences; no machine sizes, host names or runner counts in repository text.
- **Toolchain:** pin Rust 1.98.0 in `rust-toolchain.toml` (`channel = "1.98.0"`, components clippy and rustfmt), the
  version the first consumer builds with. Static musl targets: `rustup target add x86_64-unknown-linux-musl
  aarch64-unknown-linux-musl`.
- Results go in `docs/results/`, one file per phase, ending with the open owner decisions.

## 6. Open owner decisions

1. After phase 0: build this crate, adopt fjall, or stay on redb (tuned)? Decided 2026-12-05: "Yes to build, but as
   a next step I want you to write a superpowers implementation plan and have that reviewed as well." Steps are
   grouped by review gate, as few as give meaningful chunks to review, with parallel units where possible. Design:
   `docs/superpowers/specs/2026-12-05-durable-log-design.md`.
2. Position contract (section 3). Decided 2026-12-05: "a generation number or other offset jump after restart is
   acceptable."
3. Power-loss window target. Decided 2026-12-05: "100ms power loss window is acceptable (up to 500ms), but
   presumably this should be configurable". Phase 0 measured the real window under heavy fsync load at
   0.4-0.7 s with a 100 ms interval (one fsync can take hundreds of ms), so it is stated as best effort.
4. Physical deletion bound for reapable records as a stated guarantee. Decided 2026-12-05: "Flexible, can relax if
   it becomes an issue".
5. Size-triggered sync. Decided 2026-12-05: "Having parallel triggers for queue size and timer flush is a common
   pattern with log systems. I would propose something like 10M as an initial setting." A sync starts early at
   10 MiB unsynced; appends never wait for it.
6. Pre-filled segments write every byte twice. Decided 2026-12-05: "Yes it's ok".
7. Power-loss and filesystem qualification. Decided 2026-12-05: "I'll install QEMU system for you. I think that path
   makes sense. Let's keep the specs that run within a VM to a minimum, only the things that are really necessary to
   test failure scenarios." Gate 6 runs them in a QEMU guest; everything else stays on the simulated disk.
8. Followers after the last handle closes. Decided 2026-12-06: "On the open question I accept your recommendation."
   A follower ends at once when every handle is gone, including `close` on the last one; records it had not read
   stay on disk for a reader after reopen.
9. Phase 1 hand-off, decided 2026-12-08. Load target reading (plain vs barrier-inclusive p99): "Defer - let's
   revisit with numbers on the next build." Sync timing in `Info`: "Accept - follow up". Zeroing on open: "All
   things being equal, I think the more control a library consumer has over when to "pay the file initialization
   penalty" required to allocate the initial file, the better. This is more or less a "pause the world" moment so it
   will depend app to app what is the best point for that to happen." Distribution: "Distro over git repo for now."
   (a git dependency, not crates.io). Calls open to correction (spec 15): "Discuss after next round of revisions."
   Adoption: "Leaning towards yes, but the lead agent on the project has established specific criteria."
10. First-consumer feedback (2026-12-08) is designed in spec revision 5. The owner said its open questions are not
   blockers: "can you continue now and we discuss later?" The proposals stay marked for the owner to correct.
11. Phase 2 hand-off (gate 4 results, `docs/results/phase2-durable-log.md`), open. Q3, sealing after a crash
   (gate 5): a zeroing crash open measured 65 ms quiet and 0.8 s under load at 32 MiB; the owner's lean, not yet a
   decision: "My intuition is that we can probably deprioritize part 5, but we can defer that decision to be made
   later with all available data. If we decide to deprioritize it, we can always revisit that decision if a
   consuming application runs into an issue that the segment sealing after crash functionality would help." D7,
   the load target reading, with both p99s (plain 8.1 ms, all appends 131 ms). Q2 (probe), Q8 (default
   `segment_size`), Q9 (btrfs `+C`), the unconfirmed revision 5 proposals (Q1, Q4-Q7, Q10-Q14) and D11. Decided
   2026-12-09: tag v0.2.0 after gate 4, "regardless of whether we build Gate 5."
