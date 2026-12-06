# Phase 1: the durable-log crate

Date: 2026-12-06. Status: gates 1-5 merged; gate 6 units A, B and C merged, with the benchmark and filesystem
qualification results filled in. The gate 6 review has not run yet.

"Measured" means a test or a run that was executed and seen to pass. "Inferred" means it follows from the design or
the code, but no test or run shows it directly. Tests named below pass on the commit of this file with
`cargo test --workspace --all-features --locked`, unless the item says otherwise.

## Answer

The crate implements every MUST of `docs/requirements.md`. Of the 20 MUST items, 15 are met with measured evidence
and 5 with measured evidence plus a part that is inferred. Of the 13 SHOULD items, 8 are measured, 1 has an inferred
part, and 4 are partly inferred or inferred. One measured SHOULD is met only in one reading: under CPU + fsync load,
plain appends have p99 13 ms, but with 1 in 50 appends waiting on a barrier the p99 of all appends is 137 ms (owner
decision 8 below). Filesystem qualification passed in a QEMU guest: power loss on ext4 and XFS (replay to 2,377 flush
points, 40 whole-VM kills), process kills on overlayfs. The gaps are listed below.

The contract, in plain words, is the crate's README (`crates/durable-log/README.md`), which is also the rustdoc
front page. Its example runs as a doc test.

## Requirements coverage

Requirement numbers are those of `docs/requirements.md`. Requirements 13 and 28 each hold a MUST and a SHOULD; each
part is counted on its own. The summary comes first; the evidence for each item follows it.

| # | Level | Requirement, short | Status |
|---|---|---|---|
| 1 | MUST | Strictly increasing position; a reset is detectable | Measured |
| 2 | MUST | Visible in position order | Measured |
| 3 | MUST | All records from any k, across gaps | Measured |
| 4 | MUST | Lossy-safe wake-up for followers | Measured |
| 5 | MUST | Observer before visibility; refusals take no position | Measured |
| 6 | MUST | Reap by age without scanning the log | Measured; no-scan part inferred |
| 7 | MUST | Opaque records up to 16 MiB | Measured |
| 9 | MUST | Never visible before it is in OS buffers | Measured |
| 10 | MUST | A consistent prefix after any crash | Measured (simulated power loss, real kill) |
| 11 | MUST | Durable barrier | Measured |
| 13 | MUST | Reopen quickly after an unclean shutdown | Measured (operation counts); time inferred |
| 14 | MUST | Fail loud below the certified position | Measured |
| 15 | MUST | Sync off the append path | Measured in parts; end to end inferred |
| 18 | MUST | Quiet-machine latency in low ms | Measured |
| 21 | MUST | Tokio writers and readers; no fsync on a worker | Measured; no-fsync part inferred |
| 22 | MUST | Refuse a second process | Measured in-process; cross-process inferred |
| 23 | MUST | Cancellation never reorders or orphans | Measured |
| 24 | MUST | Close drains and syncs, not waiting on readers | Measured |
| 25 | MUST | Static musl builds, x86-64 and aarch64 | Measured |
| 28 | MUST | Gone from reads within TTL + GC interval | Measured |
| 8 | SHOULD | Bounded range and latest reads with a cursor | Measured |
| 12 | SHOULD | Bound and state the power-loss window | Stated; measured on the Phase 0 prototype only |
| 13 | SHOULD | Open time does not scale with history | Measured, with a limit |
| 16 | SHOULD | p99 at or under about 100 ms under load | Measured: met for plain appends; not with barriers |
| 17 | SHOULD | At least 100 appends/s under load | Measured |
| 19 | SHOULD | Reader cost proportional to new records | Measured (lookups); followers inferred |
| 20 | SHOULD | Explicit memory bound, small machines | Inferred |
| 26 | SHOULD | Pure Rust, few deps, permissive licenses | Measured |
| 27 | SHOULD | Little binary size | Measured |
| 28 | SHOULD | State a physical-deletion bound | Measured |
| 29 | SHOULD | Portable, versioned format | Partly inferred |
| 30 | SHOULD | Room for encryption | Measured in part; nonce uniqueness inferred |
| 31 | SHOULD | Record bytes inspectable by tests | Measured |

Counts. MUST (20): 15 measured; 5 measured with an inferred part (6, 13, 15, 21, 22); none known unmet. Item 7 at
its 16 MiB default rests on a one-off scratch run. SHOULD (13): 7 measured (8, 13, 17, 26, 27, 28, 31; 27 from a
one-off scratch build); 1 measured and met only for plain appends (16); 1 measured with an inferred part (19); 4
partly inferred or inferred (12, 20, 29, 30).

### Evidence

1. Strictly increasing position, reset detectable. `Position` is (generation, seq), per owner decision 2.
   `positions_are_dense_and_ordered` (with a refused append), `encode_sorts_like_ord`, `generation_never_reused`,
   `generation_seen_only_after_e_is_not_reused`, `read_across_generations_after_reopen`,
   `barrier_on_earlier_generation`, `read_inside_reaped_gap_lost_and_unknown` (`PositionLost`, `UnknownPosition`).
   After every reopen the crash witness checks that no position returned before the crash names another record.
2. Visible in position order. `never_reads_past_visible`, `follower_sees_every_record_once`,
   `record_out_of_seq_order_is_corrupt`, `frames_ending_before_the_last_visible_record_are_corrupt`. The crash
   drivers read every record back through `Journal::read` after each reopen.
3. All records from any k. `read_from_beginning_in_order`, `read_at_and_after`, `start_at_expired_not_yet_reaped`,
   `skipped_run_longer_than_max_records`, `read_inside_reaped_gap_lost_and_unknown`,
   `expired_tail_of_an_earlier_generation`.
4. Lossy-safe wake-up. `wakeup_between_read_and_wait_is_not_lost`, `slow_follower_catches_up`,
   `record_published_before_close_is_returned`, `record_published_before_failure_is_returned`.
5. Observer. `observer_runs_in_order_before_reply`, `observer_panic_refuses_without_consuming_seq`,
   `observer_panic_withdraws_the_offered_position`, `nospace_refuses_requests_queued_behind`. One limit stays open
   (owner decision 1 below).
6. Reap by age. `segment_unlinked_after_bound`, `secret_bytes_gone_from_all_files_after_reap`,
   `reaped_marker_synced_before_unlink`, `idle_spare_does_not_block_reaping`. No scan: the reaper decides from an
   in-memory book of reap segments and lists only `reap/` (code).
7. 16 MiB records. `zero_and_max_size_records` and `zero_and_max_size_read_back` run at a 512 KiB `max_record`;
   `defaults_validate` checks the 16 MiB default. For this report, a scratch program (not a committed test)
   appended a 16 MiB record with default options on real storage, reopened, and read it back byte-identical; a
   record of 16 MiB + 1 was `TooLarge`.
9. Visible only once in OS buffers. `append_is_visible_before_durable`, `write_failure_fails_batch` (its teeth row:
   reply before the write returns), `never_reads_past_visible`, `kill_reopen_keeps_visible_records`,
   `sigkill_child_witness`.
10. Consistent prefix. Seeded witness drivers on the simulated disk: `power_loss_witness`,
    `kill_then_power_loss_witness`, `crash_during_reopen_witness`, `failpoint_witness`; `DLOG_SEEDS=20000` in
    release at gates 3 and 5, with and without reapable records. Real process kills: `sigkill_child_witness`,
    `abort_at_failpoint_witness`. Also `torn_tail_is_zeroed_and_rollover_stays_healthy` and
    `crash_during_recovery_then_recover`. Power loss on ext4 and XFS in a QEMU guest: replay to 2,377 flush
    points and 40 whole-VM kills (see "Filesystem qualification").
11. Barrier. `barrier_waits_for_sync`, `kill_then_power_loss_keeps_barrier_records`, the witness (every
    barrier-confirmed record survives every simulated power loss), `sync_failure_fails_waiters_and_new_appends`,
    `failed_sync_is_sticky`.
13. Reopen. `reopen_reads_bounded`: reopening 100 segments of history takes at most 164 reads. Open reads the data
    unsynced at the crash and one 64-byte header per segment (3,200 headers for 100 GiB in 32 MiB segments: the
    SHOULD's limit), and writes and syncs up to one segment of zeros. Open time on a real disk is not measured.
14. Fail loud. `corruption_below_certified_is_corrupt`, `corruption_above_certified_is_torn_tail`,
    `missing_middle_segment_below_certified_is_corrupt`, `damaged_trailing_header_with_frames_is_corrupt`,
    `later_checkpoint_above_e_is_corrupt`, `corrupt_frame_in_old_segment_is_corrupt_on_read`,
    `sealed_segment_continuity_checked`, `unknown_frame_kind_is_unsupported_format`,
    `reapref_without_body_below_certified_is_corrupt`, `bad_reap_header_is_corrupt`,
    `foreign_salt_header_is_corrupt`. Stated limit (spec 5.4): records are certified on disk one `fdatasync` after
    they become durable; damage confined to them before then reads as a torn tail.
15. Sync off the append path. The writer makes no fsync call (code: no `sync_data` or `sync_dir` in `writer.rs` or
    `journal.rs`). `barrier_not_held_by_spare_fill`; `publishes_only_captured_prefix` (the writer goes on while a
    sync is held, with a stub writer); `sync_passes_do_not_chain_under_steady_appends`. No end-to-end test appends
    while a real sync is held. Phase 0 measured the design on a prototype.
18. Quiet latency. Gate 6 benchmark, quiet cell: plain appends p99 0.29 ms (same as the no-sync control), barrier
    appends p50 1.85 ms, p99 2.89 ms. See "Benchmark".
21. Tokio. `observer_runs_in_order_before_reply` (50 concurrent tasks), `cancelled_appends_keep_order`, the follower
    tests. Async methods await only `tokio::sync` primitives; `Follower::next_batch` reads under `spawn_blocking`;
    every fsync runs on the sync, preparer or reaper thread, or in `open`, which is documented as blocking (code).
22. Second process. `second_open_is_locked`, `real_lock_is_exclusive` (real `flock`, two opens), the concurrent
    close tests (the lock is held until the threads exit), `foreign_directory_gets_no_lock_file`. A second process
    is inferred from `flock` semantics: two opens in one process conflict as two processes do.
23. Cancellation. `cancelled_appends_keep_order` (many appends cancelled at random points),
    `admission_bounds_the_queue_and_returns_permits`, `admission_waiters_fail_when_the_writer_dies`.
24. Close. `close_drains_and_certifies`, `follower_does_not_block_close`, `concurrent_close_waits_for_threads`,
    `cancelled_close_does_not_release_early`, `clean_close_reopen_continues`, `drop_without_close_does_not_block`.
25. musl. CI builds and runs the whole suite, fault injection included, on `x86_64-unknown-linux-musl` and natively
    on `aarch64-unknown-linux-musl` for every pull request. Gates 1-5 also ran both locally.
28. Logical deletion. `expired_hidden_within_ttl` (hidden as soon as the expiry passes, which is stronger),
    `clock_back_never_resurrects`, `kill_then_clock_behind_at_reopen_keeps_expired_hidden`,
    `clean_close_with_clock_behind_does_not_expire_early`. Stated limit (spec 9): across a crash with the clock
    behind at reopen, a record that expired shortly before the crash can be readable again for a short window.
    Physical deletion (the SHOULD) is stated as a target, owner decision 4: with one TTL and no large reapable
    append pending, within `reap_ttl + reap_roll + reap_interval` after the last append into a reap segment, plus
    the time a reader holds it. `segment_unlinked_after_bound`, `shorter_ttl_after_reopen_waits_for_older_segment`,
    `pending_dedicated_segment_not_reaped`, `cancelled_large_append_does_not_block_reaping`.
8. Range and latest. `limits_respected_with_progress`, `latest_returns_last_visible`, `latest_skips_expired_records`,
   `latest_walks_back_across_segments`, `latest_walk_back_reads_one_body`. Accepted for v1: one batch passes an
   unbounded run of skipped records (spec 10).
12. Power-loss window. Stated as best effort in the README (owner decision 3). `size_trigger_syncs_without_tick`,
    `missed_ticks_skipped`. The window was measured only on the Phase 0 prototype: 0.4-0.7 s under heavy fsync
    load. The crate does not report sync durations, so the gate 6 benchmark could not measure its window (see
    "Benchmark"; inferred to match the prototype).
16, 17. Latency and throughput under load. Gate 6 benchmark, CPU + fsync cell: plain appends p99 13.1 ms (no-sync
    control 11.7 ms); all appends, barriers included, p99 137 ms; 518 appends/s. See "Benchmark" and owner decision 8.
19. Reader cost. `index_bounds_lookup_reads` (reads per lookup), `sparse_index_spacing_and_lru`. A follower at the
    tail reads from its cursor and needs no index (code).
20. Memory. The bound is stated in the README and spec 13: about 65 MiB at peak at the defaults with a 16 MiB record
    in flight, a few MiB with small records. `handle_cache_is_bounded`,
    `admission_bounds_the_queue_and_returns_permits`, `walk_notes_stay_within_the_index_spacing`. Resident memory
    was not measured. With tiny segments the journal's own handle count is not yet bounded by `open_files`
    (gate 4, left open).
26. Dependencies. `tokio` (`sync`, `rt`), `crc32c`, optional `serde`. No `unsafe` (workspace lint `deny`).
    `cargo deny` checks licenses and advisories in CI.
27. Binary size. For this report, a scratch build: a stripped static x86-64 musl release binary that opens, appends
    with a barrier, reads, inspects and closes is 1,118,920 bytes; the same program with only the tokio runtime is
    545,440 bytes. The crate adds about 0.55 MiB.
29. Format. Version fields in segment headers and the `generations` file; `header_future_version`,
    `unknown_frame_kind_is_unsupported_format`, `decode_rejects_bad_length_and_version`. Integers on disk are
    little-endian by definition. No test moved files between architectures.
30. Encryption room. A codec byte per frame (`codec_byte_is_exposed`). A nonce from (generation, seq) is unique
    because a `Position` is never reused (inferred from item 1's evidence).
31. Inspectable bytes. Records are plain bytes on disk. `secret_bytes_gone_from_all_files_after_reap` greps every
    raw file; `inspect` and `examples/inspect.rs` (`inspect_never_writes`).

### Gaps, plainly

- Requirement 16 is met for plain appends only; with barriers counted, the p99 under load is 137 ms (owner
  decision 8). The benchmark ran on ext4 only; spec 16 also asks for the pre-fill effect on XFS and overlayfs. XFS
  has only the short guest latency probe, and overlayfs has no latency data.
- The crate's real power-loss window is not measured: it reports no sync durations (owner decision 9).
- Power loss was tested in a QEMU guest (write-order replay to flush points, whole-VM kills), not on real hardware.
  Reordering inside a disk cache is covered only by the simulated disk. Overlayfs power loss is inferred.
- Requirements 7 (at 16 MiB) and 27 rest on one-off scratch runs, not committed tests.
- No end-to-end test appends while a real sync is held (requirement 15). The parts are tested; the whole is inferred.
- The cross-process lock is inferred from `flock` semantics.
- Resident memory was not measured. With tiny segments and a paused clock, the journal holds a handle per unsynced
  rolled segment beyond `open_files` (gate 4, left open).
- Every open writes zeros over the rest of the active segment (up to 32 MiB by default) and syncs it. Its cost on a
  slow disk is not measured.
- Files were never moved between architectures in a test.

## Benchmark

Measured 2026-12-06 with the Phase 0 harness on one machine: `quiet` and `cpu-fsync` cells, bursty mode, 30 s per run,
3 runs per store. Stores run in rotating order within each repetition. Raw JSON, the generated tables and the run
metadata are in `docs/results/phase1-data/bench/`. Commands, from the repository root:

```sh
CELLS="quiet cpu-fsync" MODES=bursty STORES="durable-log-crate durable-log-nosync durable-log-prewritten" \
  bench/run-phase0.sh target/bench-results/g6 30 3
target/release/write-speed report target/bench-results/g6
```

`durable-log-crate` is the real crate with default options (32 MiB segments, 100 ms sync interval, 10 MiB size
trigger) and, like Phase 0's `durable-log-barrier`, 1 append in 50 calls `append_durable`. The two other stores are
the Phase 0 controls: `durable-log-nosync` never syncs, and `durable-log-prewritten` is the Phase 0 prototype with a
pre-filled file. Values are the median of 3 runs, with [min-max]; latencies in ms (measured).

| Cell | Store | appends/s | p99, all appends | p99, non-barrier | non-barrier max | barrier p50 / p99 | sync passes/s |
|---|---|---|---|---|---|---|---|
| quiet | nosync | 923 | 0.289 | 0.289 | 0.497 | - | 0 |
| quiet | prewritten | 926 | 0.301 | 0.301 | 0.483 | - | 10 |
| quiet | crate | 920 | 1.85 [1.77-1.90] | 0.293 [0.287-0.300] | 0.708 | 1.85 / 2.89 | 56 |
| cpu-fsync | nosync | 822 | 11.7 [3.75-20.0] | 11.7 [3.75-20.0] | 167 | - | 0 |
| cpu-fsync | prewritten | 825 | 14.4 [13.1-15.6] | 14.4 [13.1-15.6] | 138 | - | 7 |
| cpu-fsync | crate | 518 [512-747] | 137 [42.6-147] | 13.1 [3.55-18.2] | 87.0 | 137 / 363 | 12 |

**Acceptance (spec 16): append p99 under CPU + fsync load within 2x of the no-sync control and at or under 100 ms.**

- **Plain appends: met (measured).** Non-barrier p99 is 13.1 ms against the control's 11.7 ms in the same run, 1.1x,
  and under 100 ms. The worst plain append (87 ms) is below the control's (167 ms).
- **All appends, barriers included: not met (measured).** The all-appends p99 is 137 ms. Barrier appends are 2% of
  appends, more than the 1% tail, so the p99 falls among them. Each waits for a real `fdatasync`, and under this
  load one takes 100-400 ms (Phase 0 measured the same on the prototype). This is the cost of the barrier, not a
  stall of the append path.
- Which reading the spec means is an owner decision (listed below). The coordinator's reading: the comparison is
  like for like only for plain appends, because the control has no barriers.

**Independent re-run.** A second agent re-ran the cpu-fsync cell (crate and no-sync, 3 runs of 30 s) from a clean
clone. Plain-append p99: crate 8.91 ms [7.38-32.8], no-sync 13.7 ms; all appends p99 182 ms [169-213]; barrier p50 182
ms, p99 456 ms; 465 appends/s against 839. The plain-append result holds; the barrier tail moves with the fsync load
from run to run. It also re-ran the long `crash_sim` runs (20,000 seeds, with and without reapable records: 27 passed,
0 failed each) and a shorter qualification pass (2 seeds, 5 kills per filesystem: 802 flush points, 10 kills, all
passed).

**Other results (measured unless marked).**

- Quiet (requirement 18): plain appends p99 0.29 ms, the same as the no-sync control; barrier appends p50 1.85 ms,
  p99 2.89 ms.
- Throughput under load (requirement 17): 518 appends/s median, at least 100 by a wide margin. It is lower than the
  controls (822) because the workload is closed-loop: each caller waits for its barrier append before it goes on
  (inferred from the barrier latency; the plain-append latency is the same as the controls').
- One run of three was faster (747 appends/s, all-appends p99 42.6 ms), so the fsync load varies between runs.
- Barrier latency under load: p50 137 ms, p99 363 ms, max 466 ms. Compare the consumer's current journal: one
  fsynced commit per record, p50 195 ms, p99 1,085 ms, about 12 per action. With the crate only the records that
  must survive a power loss wait, and one fsync covers all records before them.
- Sync passes per second count passes that synced a file. Each barrier causes about two (the certifying pass, then
  a short pass that syncs its `Checkpoint`), so the count is above the timer's 10/s.
- Not measured for the crate: sync durations and the exposure (the real power-loss window). The crate exposes a
  sync pass count only (`Info::syncs`), so these columns are empty for it. The window stays as Phase 0 measured it on
  the prototype: 0.4-0.7 s under heavy fsync load (inferred to carry over; same sync design).

## Filesystem qualification

Measured 2026-12-06 in a QEMU system guest (owner decision 7; run under KVM, which the outputs do not record). The
guest boots the host's distribution kernel with its modules and a small initramfs; the test is root inside the guest,
and the host needs no root and no Docker. Scripts and how to run them: `qualify/README.md`. The committed outputs
come from `SEEDS="1 2 3 4 5 6" KILLS=20 qualify/run-all.sh` (the dm-log-writes default is 3 seeds). Outputs:
`docs/results/phase1-data/qualify/`.

| Script | What it shows | Result (measured) |
|---|---|---|
| `qualify/overlayfs.sh` | Overlay mounted as Docker's overlay2 does (statfs magic `0x794c7630`, `fs_type` `overlay`). Real-storage tests, `crash_process` plain and reapable, witness-checked workloads; a journal in a lower layer opens through the overlay and is copied up. | All pass |
| `qualify/xfs-loop.sh` | `crash_process` plain and reapable on ext4 and XFS; append latency with the block queue's stable-pages flag off and on. | All pass; stable pages raise p99 about 1.5x and p99.9 about 2x, and add 120-160 ms stalls on XFS |
| `qualify/dm-log-writes.sh` | The journal's filesystem on a dm-log-writes target; a Rust tool replays the block log to every flush or FUA point, opens the journal twice there and checks the witness (barrier and certified-durable records present and identical). | 1,205 flush points on ext4 and 1,172 on XFS, 6 workloads each (half reapable), 0 failures |
| `qualify/guest-kill.sh` | The host kills QEMU at a random time mid-workload (journal disk `cache=none`); a second boot checks the witness under power-loss rules. | 20 of 20 on ext4, 20 of 20 on XFS |

Seeded bugs (`teeth.txt`), each put back by hand and then reverted:

- No `fdatasync` at all, or main segments never synced: caught by the replay and the kill tests on both filesystems.
- The preparer skips its directory fsync after a rename: caught only by the replay on ext4 (12 failed points), not
  on XFS and not by 8 kills. The kill test cannot replace the block-level replay.

Limits:

- The replay follows write order and stops only at flush or FUA points. Reordering inside a disk cache is covered only
  by the simulated disk (gate 3).
- The QEMU kill keeps completed writes in order: it adds random timing and torn in-flight writes, not reordering.
- Overlay power loss is inferred from ext4 and XFS below it; the overlay script checks process kills and copy-up.
- Guest timing is not hardware timing. On ext4, 3-4 stalls of 130-150 ms per 10 s run appear with stable pages off
  and on; the cause was not found (inferred: ext4 journal commits on the throttled virtual disk).
- tmpfs is restart-only storage; copy-on-write filesystems are not qualified.

## Size

`bash crates/durable-log/scripts/count-lines.sh` on this commit (non-blank lines, comments included):

| | Lines | The review's estimate | Ratio |
|---|---|---|---|
| Production (`src/` outside test modules) | 7,597 | 1,800-2,600 | 2.9-4.2x |
| Test (test modules in `src/` plus `tests/`) | 10,037 (2,381 in `src/`, 7,656 in `tests/`) | 2,800-4,200 | 2.4-3.6x |

Why it is larger, honestly:

- The production count includes test machinery that lives in `src/` behind the `fault-injection` feature: the
  simulated page cache and disk (`storage/sim.rs`, 753 lines), the frame scanner (`testing.rs`, 191), failure points
  (`failpoint.rs`, 160), and the test clock and test environment. That is about 1,300 lines.
- 1,079 production lines are comments. The code explains each rule and points to its spec section.
- The estimate came from the first design. Three design reviews, a builder check, a plan review and five gate
  reviews added rules the estimate did not know: the recovery rewrite and sync after a failed fsync, zeroing the
  active segment on every open, the step-back over damaged checkpoints, reap header rules at recovery, the journal
  clock with its close mark, the clamp on `Reaped.through`, follower end rules, and the full-disk paths. Recovery
  alone is 1,025 lines.
- Tests grew with the teeth rule: 99 seeded bugs have each been shown to fail a test (see below). The witness, its
  test support and the crash drivers are about 1,700 lines of their own.

## Gates: reviews and teeth

Every gate ran: units built test-first; fmt, clippy, docs, a no-default-features check; tests with default and all
features and on both musl targets; the gate's long run; teeth (each seeded bug put back in production code, its
test seen failing, then reverted); a fresh review until no blocker or major finding remained; and independent
verification from a clean clone by a different agent. Teeth counts are the rows of each gate's table in the plan.

| Gate | What | Teeth rows |
|---|---|---|
| 1 | Format, storage seam and simulated disk, clock, positions | 5, plus a deterministic settling test |
| 2 | Write path: preparer, sync thread, writer, admission, close | 22 |
| 3 | Recovery, inspector, crash harness | 16 |
| 4 | Readers, handle cache, sparse index, followers | 12 |
| 5 | Join, reapable records, reaper, reap rules in recovery, reads at gaps | 44 |

Reviews:

- Gate 1. Review: no blocker, 3 majors (namespace calls survived a kill; no torn writes; `TestClock::advance` could
  return mid-tick), all fixed. Re-review: merge-ready.
- Gate 2. Review: 4 majors (sync passes chaining; a second `close` returning early; a racy test; untested admission
  accounting). Re-review: 2 majors (a pending kick swallowed a tick; a test clock race). Final review: ready, with
  three items left open on purpose.
- Gate 3. Review: 3 majors (a failed sync while zeroing the torn tail could later refuse a healthy journal; a false
  `Corrupt` from the inspector after a crash inside open; a timing assertion in calibration). Re-review: one more
  case of the first (a torn frame at the end of the previous segment). All fixed.
- Gate 4. Review: 2 majors (a follower could end before returning records published just before close or failure;
  a flaky handle-count test). Re-review: 1 major on the docs (the close guarantee needs a live handle). Three more
  flaky tests were root-caused and fixed.
- Gate 5. Review: 1 major (an expired record could come back after a kill with the clock behind at reopen) and 6
  minors. Re-review: clean restarts moved journal time ahead; a legal crash made open fail. Focused review of the
  last fix: ready. One flake root-caused (threads counted only once they ran).

Total: 99 teeth rows. Long runs on the final gate 5 commit: `DLOG_SEEDS=20000` release `crash_sim`, with and without
`DLOG_REAPABLE=1`, and release `crash_process` in both modes, all passed.

## CI

CI runs on every pull request and every push to main: lint (fmt, clippy, rustdoc, no-default-features check,
shellcheck, actionlint), the test matrix (x86-64 gnu, x86-64 musl, aarch64 musl, each also with fault injection),
`cargo deny`, and, new in this unit, a release job that runs `crash_sim` with `DLOG_SEEDS=2000`, then again with
`DLOG_REAPABLE=1`. Locally the two runs took about 35 s and 40 s after the build (one run, not recorded). A failure
prints its replay command.

## Open owner decisions

Decided (`CLAUDE.md` section 6): 1 build, with a reviewed plan; 2 the position contract; 3 the power-loss window;
4 the physical-deletion bound as flexible; 5 the 10 MiB size trigger; 6 pre-filled segments; 7 QEMU for power-loss
and filesystem tests; 8 followers end when the last handle closes.

Still open:

1. **A barrier on a position whose observer panicked.** If an observer panics, its record is refused and the next
   record takes the same seq; a barrier already waiting on that position is then satisfied by the next record. It
   is documented on `append_observed` (do not hand out the position before `append` returns `Ok`). Options: keep
   the documented limit; add a withdrawal count so such a barrier fails; or burn the seq, which leaves a gap in the
   dense sequence. My lean: keep the documented limit; observers that panic are a bug in the caller.
2. **Calls the design made that are open to correction** (spec 15): a new generation on every open, not only after
   a crash; 32 MiB main and 1 MiB reap segments; expiry fixed at append time; an observer panic refuses the append;
   dropping without `close` does not block (so `LOCK` can stay held briefly); the journal clock rules; copy-on-write
   filesystems not qualified. My lean: confirm all.
3. **An idle journal with unexpired reapable records writes every `reap_interval`.** To keep the clock guarantee,
   each reaper pass writes a `Checkpoint` with a fresh clock reading and syncs it while any reap segment is
   unreaped: with a 24 h TTL and the 30 s default, about 2,900 small writes and fsyncs in the day after the last
   reapable append. The requirements describe the consumer as writing nothing while idle. Options: accept; raise
   the default `reap_interval` (a longer window after a crash with the clock behind, and a later physical
   deletion); or persist a reading only while the system clock is behind (gate 5 showed that this lets an expired
   record come back after a kill). My lean: accept, and let the consumer tune `reap_interval`.
4. **Every open writes up to one segment of zeros.** A gate 3 review fix zeroes the rest of the active segment on
   every open (up to 32 MiB, synced) so that a failed sync can never bring a stale tail back. A service that
   restarts often, or a small machine, pays that each time. Options: accept; or a smaller default `segment_size`.
   My lean: accept. Open time was not measured in gate 6.
5. **One read batch can pass an unbounded run of skipped records** (accepted for v1 by the gate 5 review). Confirm.
6. **How the consumer gets the crate.** The first consumer uses it through Cargo only. Options: publish 0.1.0 on
   crates.io; or a git dependency pinned to a tag. My lean: a git tag until the gate 6 results are in, then
   crates.io.
7. **Adopt in the first consumer** now that the gate 6 benchmark and qualification results are in.
8. **What the load acceptance measures.** Spec 16 asks for append p99 under CPU + fsync load within 2x of the no-sync
   control and at or under 100 ms. Plain appends meet it (13.1 ms against 11.7 ms). All appends together do not
   (137 ms), because the benchmark makes 2% of appends wait on a barrier, and each waits for an `fdatasync` that
   takes 100-400 ms under this load. Options: accept, reading the target as plain appends (the control has no
   barriers); or count barriers in, which no design with real fsyncs meets at this barrier rate. My lean: accept.
9. **Sync timing in `Info`.** The crate reports a count of sync passes, not their durations, so the benchmark cannot
   measure the crate's real power-loss window. Options: add a total and a maximum sync time to `Info` (small, public
   API); or leave it. My lean: add it in a follow-up.

Engineering items left open by the gate reviews, with no owner decision needed: the journal's own handle count with
tiny segments (gate 4); only the current segment's handle is pinned per batch (gate 4); `UnknownPosition` below the
first segment is unreachable until durable history can be deleted (gate 4); `check_position` repeats logic from
`journal.rs` (gate 4); `sync_passes_do_not_chain_under_steady_appends` fails on its bug most runs, not every run, and
`internal_frame_kick_only_syncs` is the deterministic guard (gate 2); one request sits on the writer's stack between
two queue operations, where an allocation panic drops its reply sender before the journal is failed (gate 2).
