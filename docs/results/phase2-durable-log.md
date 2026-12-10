# Phase 2: durable-log 0.2

Date: 2026-12-09. Status: gate 4 of the v0.2 plan. Gates 1 to 3 are merged; gate 4's units A, B and C are merged,
with the create-order fix found by the btrfs run (`9d6e173`). Every benchmark and guest run below used commit `0137b9f`.
The gate 4 review ran; its fixes change tests, tools, scripts and text, and no crate code outside the
`fault-injection` feature, so no number was re-run for them. The independent verifier re-ran the load cell, one
open-time cell and one replay at `061834a` (section 4). Gate 5 (sealing, R7) is not built.

"Measured" means a run that was executed and seen. "Inferred" means it follows from the design, the code or other
numbers, but no run shows it directly. Host numbers come from one machine, on ext4, with the cells of Phase 0:
`quiet`, and `cpu-fsync` (CPU hogs on all cores plus 6 fsync writers on the same filesystem). Values are the median
of 3 runs with [min-max], times in ms, unless a row says otherwise. Guest numbers come from a QEMU guest and are
never compared with host numbers. No speed number here is a pass or a fail: the owner reads them.

Raw data: `docs/results/phase2-data/bench/` (JSON per run, `meta.txt`, `tables.md` per command) and
`docs/results/phase2-data/qualify/`. The commands are those of the plan (gate 4, unit D) and are repeated with each
item. Spec references are to `docs/superpowers/specs/2026-12-05-durable-log-design.md`, revision 5.

## 1. Answer

- Clean open, 32 MiB segments: 7.0 ms quiet, 170 ms under load (v1: 54.6 ms, 751 ms). It writes a few KiB.
- New journal: 17.9 ms quiet, 348 ms under load, 1 MiB written (v1: 52.9 ms, 1,120 ms, 33-40 MiB written).
- Crash open still zeroes the active segment: 64.6 ms quiet, 816 ms loaded, 32-35 MiB written; v1: about the same (Q3).
- Power-loss window, from `Info`: mean 35 ms, max 72 ms quiet; mean 160 ms, max 419 ms loaded (Phase 0: 0.4-0.7 s).
- Loaded latency: plain p99 8.1 ms, re-run 2.9 ms (no-sync control 3.4, 5.5 ms); all appends with 1 in 50
  barriers p99 131 ms, re-run 337 ms (D7). Plain stays under 100 ms; barriers do not.
- Barriers: p50 2.9 ms, p99 5.0 ms quiet; p50 131 ms, p99 324 ms loaded. Quiet plain p99 0.30 ms, as the control.
- Zero fill 290 MiB/s quiet, 27 MiB/s loaded (32 MiB). Background: no spare waits, except at the first rollover.
- Idle journal with unreaped records: 120 `Checkpoint` writes and syncs per hour at `C` = 30 s, 12 at `C` = 5 min.
- Replay: 4,989 flush points on ext4 and XFS, 2,168 on btrfs with and without `+C`, and the `ENOSPC` probe: 0 failed.
- The btrfs run found a create-order bug, fixed (`9d6e173`). Tokio floor 1.28.0. Lines: +2,621 production, +11,122 test.

All measured. The plain-append and barrier-inclusive readings of the 100 ms target are both in section 4 (D7).

## 2. Open time (items 1, 2, 9)

Commands, from the repository root (the `open-stats` build counts syncs through a storage wrapper; its times are
not used):

```sh
cargo build --release -p write-speed && cargo build --release -p write-speed --features open-stats \
  --target-dir target/open-stats
STATS=target/open-stats/release/write-speed
CELLS="quiet cpu-fsync" SEGMENT_MIB="32 4" PREFILL="background on-open" \
  STATES="new clean crash-kill crash-long-tail crash-short-tail" STORES="durable-log-crate durable-log-v1" \
  bench/run-open.sh target/bench-results/p2-open 3
BIN=$STATS CELLS=quiet SEGMENT_MIB="32 4" PREFILL="background on-open" \
  STATES="new clean crash-kill crash-long-tail crash-short-tail" STORES=durable-log-crate \
  bench/run-open.sh target/bench-results/p2-open-counts 1
BIN=$STATS CELLS=quiet SEGMENT_MIB="32 4" STATES=clean TAIL_CHECK="probe scan" STORES=durable-log-crate \
  bench/run-open.sh target/bench-results/p2-probe 3
```

States: `new` (empty directory); `clean` (2,000 records, then `close`); `crash-kill` (a child appends without
barriers and is killed by its PID in the middle of a burst); `crash-long-tail` (killed right after a rollover into a
full-size segment); `crash-short-tail` (killed with less than 1 MiB of the segment left). "Write" is the `wchar`
change of the process across `open`, every thread included, so a fill the preparer starts inside `open` counts.
"First spare" runs from the start of `open` until `info().main_spares_ready >= 1`. v1 is the v1 merge commit
(`e1162a0`), which has no `on-open` prefill and no long or short tail states.

### 2.1 Open time, write volume and first spare (measured)

32 MiB segments (the default):

| State | Cell | Prefill | Open | Write MiB | First spare | v1 open | v1 write MiB |
|---|---|---|---|---|---|---|---|
| new | quiet | background | 17.9 [16.0-32.4] | 1.0 | 69.9 [59.2-79.6] | 52.9 [46.5-62.1] | 33.0 |
| new | quiet | on-open | 69.6 [64.5-85.1] | 33.0 | 69.7 | | |
| new | cpu-fsync | background | 348 [303-488] | 1.0 | 626 [558-1,028] | 1,120 [1,070-1,543] | 40.0 |
| new | cpu-fsync | on-open | 1,140 [490-1,381] | 33.0 | 1,140 | | |
| clean | quiet | background | 7.01 [5.44-10.6] | 0.00 | 51.8 [48.3-71.1] | 54.6 [54.1-89.1] | 27.8 |
| clean | quiet | on-open | 46.8 [39.5-60.3] | 32.0 | 46.8 | | |
| clean | cpu-fsync | background | 170 [103-175] | 3.0 [0.0-5.0] | 641 [349-679] | 751 [717-1,272] | 27.8 |
| clean | cpu-fsync | on-open | 742 [323-825] | 32.0 | 742 | | |
| crash-kill | quiet | background | 64.6 [60.0-68.1] | 33.0 | 103 [97.6-109] | 59.4 [58.0-61.4] | 32.0 |
| crash-kill | quiet | on-open | 101 [100-103] | 65.0 | 101 | | |
| crash-kill | cpu-fsync | background | 816 [328-1,073] | 32.1 [32.1-35.1] | 1,713 [583-1,744] | 728 [586-787] | 32.0 |
| crash-kill | cpu-fsync | on-open | 1,364 [590-1,368] | 64.1 | 1,364 | | |
| crash-long-tail | quiet | background | 61.5 [58.3-62.0] | 33.0 | 97.0 [94.5-103] | | |
| crash-long-tail | cpu-fsync | background | 945 [482-1,431] | 33.0 | 1,563 [723-2,360] | | |
| crash-short-tail | quiet | background | 32.3 [24.4-33.4] | 22.5 [8.2-22.7] | 69.6 [61.0-71.8] | | |
| crash-short-tail | cpu-fsync | background | 745 [391-1,840] | 33.0 | 1,267 [671-2,889] | | |

4 MiB segments:

| State | Cell | Prefill | Open | Write MiB | First spare | v1 open | v1 write MiB |
|---|---|---|---|---|---|---|---|
| new | quiet | background | 21.6 [20.4-24.6] | 1.0 | 29.1 [28.9-33.4] | 19.3 [18.2-21.3] | 6.0 [4.0-7.0] |
| new | cpu-fsync | background | 419 [215-561] | 1.0 | 449 [323-785] | 556 [539-754] | 8.0 |
| clean | quiet | background | 4.74 [4.59-4.81] | 0.00 | 4.75 | 23.0 [22.7-26.5] | 3.79 |
| clean | cpu-fsync | background | 193 [174-308] | 0.00 | 193 | 728 [489-833] | 3.79 |
| crash-kill | quiet | background | 24.1 [22.1-25.7] | 5.0 | 33.6 [30.5-34.1] | 22.0 [19.9-22.2] | 8.0 |
| crash-kill | cpu-fsync | background | 776 [758-1,222] | 4.1 [4.1-5.0] | 939 [800-1,439] | 658 [35-783] | 4.0 [4-8] |
| crash-long-tail | quiet | background | 17.6 [17.5-17.7] | 5.0 | 26.2 | | |
| crash-long-tail | cpu-fsync | background | 815 [809-1,082] | 5.0 | 1,012 [1,001-1,275] | | |
| crash-short-tail | quiet | background | 18.4 [18.3-19.7] | 5.0 | 26.9 | | |
| crash-short-tail | cpu-fsync | background | 953 [949-1,164] | 5.0 | 1,158 [1,004-1,426] | | |

The 4 MiB cells with `on-open`, and every cell's spread, are in `phase2-data/bench/p2-open/tables.md`. Under load
the spread is wide (for example 391-1,840 ms for one cell): the fsync load varies from run to run.

Syncs per open, from the `open-stats` build (one run per cell, quiet, measured):

| State | Background: data syncs / dir syncs | On-open: data syncs / dir syncs (32 MiB) |
|---|---|---|
| new | 4 / 4 | 8 / 5 |
| clean | 1 / 2 | 5 / 3 |
| crash-kill, crash-long-tail, crash-short-tail | 6 / 6 | 10 / 7 |

These match spec 8's table (new: about 4 and 4, after the gate 4 fix; clean: 1 and 2; crash: 4 to 6 and 5 to 7;
on-open: one `fdatasync` per 8 MiB of spare).

### 2.2 What a zeroing crash open costs (measured; parts inferred)

The new-journal open and the crash open do not do the same work. A new journal writes 1 MiB inside `open` (its short
segment) in every run. A crash open at 32 MiB segments wrote 34,603,176 bytes (33.0 MiB) after `crash-long-tail` in
every run, and after `crash-kill` in the three quiet runs. After `crash-kill` under load it wrote 36,850,440,
33,704,712 and 33,704,712 bytes, and 33,704,712 in the quiet `open-stats` run: 32.1 to 35.1 MiB over all
`crash-kill` runs. At 4 MiB segments it wrote 5,243,048 bytes (5.0 MiB), except 4,344,584 (4.1 MiB) in two loaded
`crash-kill` runs. That is about one segment plus 1 MiB. Spec 8 without R7 says what that is: zeros over every byte
after the end of the recovered prefix, up to the end of the active segment, plus the rewrite of the data that was
unsynced at the crash. In the runs that wrote one segment plus 1 MiB, the child was killed before its first sync
certified anything, so the rewrite covers all it wrote, including the 1 MiB first segment (inferred from the child's
write counts in the JSON). In the runs that wrote about 0.9 MiB less, a sync had probably certified part of it
before the kill (inferred). The one loaded run that wrote 3 MiB more is not explained; the count includes every
thread, so a spare fill started inside `open` would show this way (not checked). The crash open also makes 6 data
syncs and 6 directory syncs, against 4 and 4.

So the cost of zeroing is the difference:

| Segment | Cell | New journal | Crash open (kill) | Difference | v1 crash open |
|---|---|---|---|---|---|
| 32 MiB | quiet | 17.9 | 64.6 | +47 ms | 59.4 |
| 32 MiB | cpu-fsync | 348 | 816 | +468 ms | 728 |
| 4 MiB | quiet | 21.6 | 24.1 | +2.5 ms | 22.0 |
| 4 MiB | cpu-fsync | 419 | 776 | +357 ms | 658 |

What this shows:

- Quiet, the zero write is cheap: 47 ms for 32 MiB.
- Under load, a crash open takes 0.8-0.9 s at either segment size, about v1's cost. At 4 MiB the zero write is
  small, so the extra time under load comes mostly from the two more data syncs and two more directory syncs, each
  slow under fsync load (inferred).
- The fill of the first spare comes after the open in both cases: ready at 103 ms quiet and 1.7 s loaded after a
  crash open, 70 ms and 0.6 s after a new open (32 MiB, background). Sealing (R7) would move the zero write of the
  crash open off the open path; the preparer would still fill a full spare after it (spec 8, inferred).
- With R7, a crash open would write at most 1 MiB of zeros. Its time is not measured (gate 5 is not built). The
  new-journal open, which writes 1 MiB and syncs 4 and 4 times, is a fair guide to its lower bound (inferred).
- `crash-short-tail` does not isolate a short tail. Its child wrote a nearly full segment (33,751,040 bytes at
  32 MiB), and its open wrote exactly as many bytes as the `crash-long-tail` open in every cell except quiet at
  32 MiB, both prefill modes (measured). There, with background prefill, it wrote 8.2-22.7 MiB and took 32.3 ms; in
  the one `open-stats` run of that cell it wrote as much as the long tail. So the 32.3 ms reflects how much a sync had
  certified before the kill, not the length of the tail (inferred). It does not show that a short tail costs less.
  Under load it took 745 ms. A bench child that takes a barrier before it reports `ready` would isolate the tail
  (gap, section 8).

### 2.3 The clean probe against the full scan (item 2; measured)

The clean open reads 1 MiB after the close mark (the probe, Q2 a). The scan reads the whole tail and the spares (Q2
b, v1's step 5; a test switch in the `open-stats` build). Host numbers are with a warm page cache. Guest numbers (a
cold cache: `echo 3 > /proc/sys/vm/drop_caches` before each open, ext4 in the guest, from `qualify/guest-speed.sh`)
are guest numbers and not compared with the host's.

| Segment | Host, warm: probe | Host, warm: scan | Guest numbers, cold: probe | Guest numbers, cold: scan |
|---|---|---|---|---|
| 32 MiB | 8.73 [8.40-16.8] | 50.9 [48.5-56.0] | 12.4 [11.2-12.9] | 96.8 [64.4-98.1] |
| 4 MiB | 8.87 [7.22-21.3] | 12.2 [12.2-12.3] | 11.9 [10.7-15.5] | 20.6 [19.7-21.6] |

Both write nothing beyond the open mark and make 1 data sync and 2 directory syncs. The probe's cost does not grow
with the segment size; the scan's does. A cold cache on the host was not measured. Under the scan (`full_tail_scan`),
recovery reads the segment that holds E in two passes, one for a nonzero byte after E and one for frames, which adds
a little CPU (inferred from `recovery.rs`).

### 2.4 Disk use (item 9; measured)

`disk_bytes_after_open` and `disk_bytes_after_rollover` (allocated blocks of the journal directory, no TTL, one
spare, as the defaults):

| Segment | New journal, after the first spare | After the first rollover | Formula (README) |
|---|---|---|---|
| 32 MiB | 33 MiB | 65 MiB | 1 MiB + 1 x 32 MiB; then (1 + 1) x 32 MiB beyond the 1 MiB of history |
| 4 MiB | 5 MiB | 9 MiB | 1 MiB + 1 x 4 MiB; then (1 + 1) x 4 MiB beyond the 1 MiB of history |

They match the formulas. With a TTL (one more 1 MiB reap spare) it was not measured.

## 3. Sync timing and the power-loss window (item 3)

Command (it also gives section 4):

```sh
CELLS="quiet cpu-fsync" MODES=bursty STORES="durable-log-crate durable-log-nosync durable-log-prewritten" \
  bench/run-phase0.sh target/bench-results/p2-latency 30 3
```

From `Journal::info()`, bursty mode, default options (32 MiB segments, 100 ms `sync_interval`, 10 MiB size
trigger, background prefill). Passes per second and the means are over the measured window; the maxima include the
2 s warm-up (as `tables.md` says). Pass time runs from the capture to the end of the pass's last `fdatasync`.
Exposure is per certifying pass: how long its oldest record was visible but not durable. This is the crate's real
power-loss window (measured).

| Cell | Sync passes/s | Pass time mean / max | Exposure mean / max |
|---|---|---|---|
| quiet | 55.2 [54.9-55.4] | 2.49 / 9.39 [8.13-10.6] | 34.6 [34.5-34.7] / 71.8 [70.9-72.0] |
| cpu-fsync | 12.8 [11.8-14.1] | 76.1 [69.8-82.3] / 278 [207-284] | 160 [148-172] / 419 [370-536] |

It replaces the 0.4-0.7 s that Phase 1 inferred from the Phase 0 prototype. Under the same load in `max` mode (one
caller back to back, section 5) the exposure maximum was 451-718 ms (medians per cell) and 1,233 ms in the worst
single run. In the guest under fsync load the maximum was 683 ms on ext4 and 676 ms on overlayfs (guest numbers).

Owner decision 3, restated against it: "100ms power loss window is acceptable (up to 500ms), but presumably this
should be configurable". The interval is 100 ms and configurable. Quiet, a record is exposed for 35 ms on average
and at most 72 ms. Under heavy fsync load it is exposed for 160 ms on average; the worst pass in the bursty runs was
370-536 ms, and over 1 s once in `max` mode. The window stays best effort, as the README states. Barrier records are
not exposed.

## 4. Latency (item 4)

Command: as section 3. `durable-log-crate` makes 1 append in 50 call `append_durable` (a barrier). The no-sync
control (`durable-log-nosync`) never syncs; `durable-log-prewritten` is the Phase 0 prototype. Latencies in ms
(measured).

| Cell | Store | Appends | appends/s | p50 | p99 | p99.9 | max | p99 / control |
|---|---|---|---|---|---|---|---|---|
| quiet | nosync | all | 926 | 0.012 | 0.295 [0.292-0.340] | 0.385 | 0.604 | 1 |
| quiet | prewritten | all | 928 | 0.012 | 0.300 | 0.387 | 0.544 | 1.03 |
| quiet | crate | plain | 915 | 0.014 | 0.303 [0.290-0.304] | 0.394 | 0.697 | 0.98 |
| quiet | crate | barrier | | 2.92 | 5.03 [4.95-5.39] | 8.80 | 8.80 | 17.0 |
| quiet | crate | all | | 0.014 | 2.92 [2.79-2.99] | 3.50 | 8.80 | 9.45 |
| cpu-fsync | nosync | all | 869 | 0.012 | 3.39 [2.17-5.70] | 51.0 | 73.5 | 1 |
| cpu-fsync | prewritten | all | 873 | 0.012 | 3.29 [3.08-4.50] | 54.5 | 82.8 | 0.91 |
| cpu-fsync | crate | plain | 549 [533-568] | 0.009 | 8.13 [7.61-9.71] | 51.3 | 93.8 | 2.86 |
| cpu-fsync | crate | barrier | | 131 | 324 [308-380] | 398 | 398 | 95.4 |
| cpu-fsync | crate | all | | 0.009 | 131 [113-136] | 259 | 398 | 40.1 |

Both readings of the 100 ms target of spec 16 (p99 under CPU + fsync load, within 2x of the no-sync control and at
or under 100 ms), side by side. No reading is called the acceptance one; the owner decides (D7).

| Reading | p99 under load | Against 100 ms | Against the control (3.39 ms) |
|---|---|---|---|
| Plain appends | 8.13 ms | under | 2.86x |
| All appends, barriers included | 131 ms | over | 40x |

What else the numbers say:

- The control's own p99 under load was 3.39 ms this time, against 11.7 ms in Phase 1. The crate's plain p99 fell
  too (13.1 to 8.13 ms), but the ratio rose. Plain p99.9 is the control's (51.3 against 51.0 ms), and the worst
  plain append (93.8 ms) is near the control's worst (73.5 ms).
- Barrier appends wait for a real `fdatasync`; under this load a sync pass takes 76 ms on average and up to
  278 ms (section 3). Barriers are 2% of appends, more than the 1% tail, so the all-appends p99 falls among them.
- Throughput under load is 549 appends/s against 869 for the control: each caller waits for its barrier before it
  goes on (inferred, as in Phase 1).
- Quiet: plain p99 0.30 ms, the control's; barrier p50 2.92 ms, p99 5.03 ms.

**Independent re-run (measured, by the verifier, from a clean clone at `061834a`).** Data:
`docs/results/phase2-data/bench/p2-latency-rerun/`. Command:

```sh
CELLS=cpu-fsync MODES=bursty STORES="durable-log-crate durable-log-nosync" \
  bench/run-phase0.sh target/bench-results/p2-latency-rerun 30 3
```

Median of 3 runs [min-max], ms:

| Reading | First run | Re-run |
|---|---|---|
| crate, plain p99 | 8.13 [7.61-9.71] | 2.93 [1.88-20.2] |
| crate, barrier p50 | 131 [113-136] | 337 [247-478] |
| crate, barrier p99 | 324 [308-380] | 675 [637-1,433] |
| crate, all appends p99 | 131 [113-136] | 337 [247-515] |
| crate, appends/s | 549 | 344 [240-393] |
| no-sync control, p99 | 3.39 [2.17-5.70] | 5.46 [4.73-17.8] |
| no-sync control, p99.9 | 51.0 | 95.1 |
| plain p99 / control p99 | 2.86x | 0.40x |
| all appends p99 / control p99 | 40x | 45x |
| sync pass mean / max | 76.1 / 278 | 183 / 501 |
| exposure mean / max | 160 / 419 | 389 / 782 |

- What holds: the ranking and the order of magnitude. Plain appends stay under 100 ms; all appends and barriers
  stay over it, at about 40-45x the control.
- What differs: the fsync load was heavier in the re-run (a sync pass took 2.4x longer, the control's p99.9 was
  1.9x higher), so barrier and all-appends times are about 2x the first run's.
- What does not reproduce: plain p99 at about 3x the control. The re-run gives 0.40x with a wide spread. The plain
  ratio is within run-to-run noise under this load; only "well under 100 ms" is a stable reading (measured, two runs).
- One re-run rep had a spare wait of 1,397 ms (`spare_waits` = 1). It set that rep's plain max to 1,398 ms and its
  barrier p99 to 1,433 ms. The first run had none. See section 5.1.

The verifier also re-ran one open-time cell (quiet, 32 MiB, background, 3 runs, three times, once with v1 beside it).
Bytes written and disk use matched exactly. Times were 1.5-3x slower than the first run that day, with no dirty
writeback before the runs; the ranking held in the same session: a new open about 2.6x faster than v1's, a crash
open about v1's. A replay of `replay-v02.sh` (ext4, seed 1) checked 150 and 159 flush points, 0 failed, the same
counts as the committed run.

## 5. Fill rate and spare waits (item 5); idle writes (item 6)

### 5.1 Fill rate and spare waits

```sh
CELLS="quiet cpu-fsync" SEGMENT_MIB="32 4" RATES_MIB="5 10 20 40 80 max" \
  PREFILL="background explicit explicit-prepared" bench/run-fill.sh target/bench-results/p2-fill 3
```

The fill rate `R` is `segment_size` over the time of one `prepare()` on a new `Explicit` journal (measured):

| Segment | Quiet: prepare / R | cpu-fsync: prepare / R |
|---|---|---|
| 32 MiB | 110 ms / 290 MiB/s [247-325] | 1,191 ms / 27 MiB/s [26-29] |
| 4 MiB | 39.4 ms / 102 MiB/s [97-179] | 394 ms / 10 MiB/s [10-18] |

Then `max` mode (one caller appending back to back, 1 in 50 with a barrier) at a payload cap of 5, 10, 20, 40, 80
MiB/s and uncapped, 30 s per run after a 2 s warm-up, each run on a new journal. Spare waits from `Info`, in the
measured window and since open (measured):

- Background, quiet: the top rate reached was 24-25 MiB/s. No wait in the window at any rate or size. Since open:
  at 32 MiB, 1 wait (medians 28-37 ms) at caps of 20 MiB/s and above, and in 2 of 3 runs at 10 MiB/s; at 4 MiB,
  none.
- Background, cpu-fsync: under 1 MiB/s (cell medians 153-198 appends/s). No wait, in the window or since open.
- Explicit without `prepare()`, quiet: one wait per rollover. At the top rate, 32 MiB: 23-24 waits, 1.7-1.8 s in
  total; 4 MiB: about 180 waits, about 3 s. Since open, a few more, from the warm-up.
- Explicit without `prepare()`, cpu-fsync: 32 MiB, 1 wait of 1.0-1.4 s; 4 MiB, 3 waits, 1.2-1.4 s in total.
- Explicit with `prepare()`, both cells: rates as background; no wait.

"With `prepare()`" is a bench thread that calls `prepare()` once after open and whenever no spare is ready (checked
every 10 ms), as a consumer would at a quiet moment.

What this shows:

- The append rate at which `spare_waits` starts to rise in background mode was not reached. One caller with
  barriers appends at most about 25 MiB/s quiet, a tenth of `R`; under load it appends under 1 MiB/s, a thirtieth of
  `R`. A faster workload (several callers, no barriers) is needed to find it (gap, section 8).
- After an open into a short segment: the one wait since open in the quiet 32 MiB background runs is the first
  rollover out of the 1 MiB first segment, which comes before the first spare is filled (inferred: one wait per run,
  and its length matches the time until the first spare is ready). In the guest under fsync load the same wait took
  1,081 ms [325-1,232] (guest numbers, from `guest-speed.sh`). At 4 MiB the spare is ready in time.
- A first record after a new open (or a crash open that made a short segment) that is larger than the 1 MiB short
  segment rolls at once into a full-size spare. If the spare is not yet filled, that append waits for it and
  `spare_waits` counts it. This benchmark's largest record is 200 KiB, so that case was not measured; the wait is at
  most the time until the first spare is ready (section 2.1: 70 ms quiet and 0.6 s loaded after a new open, 0.1 s and
  1.7 s after a crash open, 32 MiB; inferred). `Prefill::OnOpen` or `prepare()` before the first append avoids it.
- `Explicit` without `prepare()` makes every rollover wait for one fill, as documented. With `prepare()` no append
  waited.
- In the independent re-run of the load cell (section 4), one of three runs had one background spare wait of
  1,397 ms. The first run of the same cell had none. A new journal starts in its 1 MiB short segment; at this
  rate it fills that in a few seconds, and under heavy fsync load the first 32 MiB spare can take longer than that
  (section 2.1: up to 1.7 s). So the wait is most likely the first rollover after open, as in the other cells that
  waited (inferred: the JSON has the count and length of the wait, not when it happened).

### 5.2 Idle writes

```sh
cargo test -p durable-log --features fault-injection --test reap idle_writes_per_hour -- --nocapture
target/release/write-speed run --store durable-log-crate --mode idle --clock-checkpoint-secs 30 --secs 300 \
  --cell quiet --rep 1 --dir target/bench-data/idle --out target/bench-results/p2-idle.json
```

An idle journal with one unreaped reap segment (measured):

| Source | `clock_checkpoint_interval` | `Checkpoint` frames | Writes | Data syncs |
|---|---|---|---|---|
| Test clock, one hour | 30 s | 120 | 120 | 120 |
| Test clock, one hour | 5 min | 12 | 12 | 12 |
| Real time, 300 s on the host | 30 s | | 10 write calls (120 per hour) | 10 syncs (120 per hour) |

The real-time check wrote 960 bytes in 300 s. The 5 min interval was run only on the test clock.

## 6. Filesystems (item 7)

Command, one run in a QEMU system guest (owner decision 7; the guest boots the host's distribution kernel):

```sh
QUALIFY_OUT=docs/results/phase2-data/qualify qualify/run-all.sh
```

### 6.1 Qualification (measured)

- `replay-v02.sh`: the two 0.2 workloads on `dm-log-writes`, replayed to every flush or FUA point, the journal
  opened twice at each, the witness and the generation rule checked. `trim-clean`: barriers, a trim, clean close,
  clean open, more barriers, kill. `crash-open`: appends, kill, crash open, more barriers, kill. 6 seeds each, half
  with reapable records. **ext4: 2,527 flush points; XFS: 2,462; 0 failed.**
- `dm-log-writes.sh` (v1's): the v1 workload on the 0.2 crate, 3 seeds per filesystem. **ext4: 547 points; XFS:
  540; 0 failed.**
- `guest-kill.sh` (v1's): the host kills QEMU at a random time mid-workload; a second boot checks the witness.
  **ext4 20 of 20; XFS 20 of 20.**
- `overlayfs.sh` (v1's): overlay as Docker's overlay2; the real-storage tests, `crash_process` in both modes,
  witness workloads, and copy-up of a lower-layer journal. **All pass.**
- `xfs-loop.sh` (v1's): `crash_process` on ext4 and XFS, and latency with stable pages off and on. **All pass**;
  latency in the raw output.
- `btrfs.sh`: the v1 workload and `trim-clean` on btrfs as `mkfs.btrfs` makes it, and again with `chattr +C` on the
  empty journal directory (4 of 4 segment files then have `C`); seeds 1 and 2. **Copy-on-write: 1,084 flush points;
  `+C`: 1,084; 0 failed.**
- `btrfs.sh`, the `ENOSPC` probe: a small, nearly full btrfs with copy-on-write on, where an overwrite of
  pre-filled zeros can return `ENOSPC`. **The journal reported `Failed` and reopened once space was freed.**

### 6.2 The bug the btrfs run found, and its fix

The first btrfs run (before the committed outputs) failed. A power-loss replay on btrfs kept `LOCK` and a complete
`generations`, but neither `main/` nor `reap/`, and every later open failed with `main` or `reap` not found. The
cause: `create_new` made `main/` and `reap/`, renamed `generations.tmp` to `generations`, and only then synced the
journal directory. POSIX gives no order between unsynced namespace operations, even in one directory, and btrfs
persisted the rename without the mkdirs. ext4 and XFS never showed it in any replay.

Commit `9d6e173` syncs the journal directory after making `main/` and `reap/` and before the `generations` rename,
also when both already existed (an earlier create cut by a kill may have made them without a sync). A new journal
now makes 4 directory fsyncs (measured above, section 2.1). Spec 5.5 and 5.6 state the create order; spec 8's table
counts the extra sync. The simulated disk gained `UnlinkLoss::AnySubsetAndMkdirs`, which keeps each unsynced mkdir on
its own coin flip, and a recovery test, `create_cut_by_power_loss_with_lost_mkdirs_reopens`, cuts a first open, a
barrier append and a close at every storage call with that mode and requires the next open to succeed with the
barrier record kept. A second test, `create_after_killed_create_syncs_existing_dirs` (gate 4 review), kills a create at
each call, then kills the next open at each of its calls, then applies a power loss in that mode, and requires the
open after it to succeed. That next open finds `main/` and `reap/` already made and skips the mkdirs, so it guards
the sync that runs when both existed (section 7.3). Every output in `phase2-data/qualify/` is from the fixed commit.

### 6.3 Teeth for the replay checker (measured, `qualify/teeth.txt`)

Two bugs put into the crate by hand, run with `FILESYSTEMS="ext4 xfs" WORKLOADS=trim-clean SEEDS="1 2"
RECORDS=1500 qualify/replay-v02.sh`, then reverted:

- "Skip the open mark's sync": the replay fails with reapable records, 5 failed points on ext4 and 5 on XFS, all on
  the generation rule. Without reapable records it passes: the first flush after the open is the main segment's own
  sync, which writes the mark with the first records (inferred from the logs).
- "Unlink before the trim marker is synced": the replay passes (404 points on ext4 and 402 on XFS, 0 failed). In
  every run the frame reached the disk before the unlinks; the bug needs a reordering or a slower sync that a
  write-order replay does not produce (inferred). The simulated test
  `trimmed_frame_is_synced_before_the_first_unlink` failed with it in two runs, at different assertions: its
  power-loss loop depended on thread timing and passed in one of them. The gate 4 review made it deterministic: a
  failure point holds every sync pass until the trim is seen waiting for its frame's sync, so a trim that unlinks
  first does so while no pass can have synced the frame. The loop is now its own test,
  `power_loss_after_the_first_unlink_keeps_the_marker`. Both fail at the same assertion in every run with the bug
  (section 7.3).

### 6.4 Guest numbers

These compare filesystems inside one guest. They are not compared with the host tables. Disks are raw image files on
the host through QEMU virtio with `cache=none`. Bursty mode, 30 s, 3 runs. The fsync load is six `dd` writers with
`conv=fsync` on the guest's ext4.

Overlayfs (upper layer on ext4) against that ext4, `durable-log-crate`, default options:

| Cell | Plain p99 | Barrier p50 / p99 | All appends p99 | appends/s | Exposure mean / max |
|---|---|---|---|---|---|
| ext4, quiet | 0.357 | 2.52 / 4.42 | 2.52 | 911 | 34.2 / 73.1 |
| overlay, quiet | 0.359 | 2.59 / 3.86 | 2.59 | 910 | 34.3 / 84.8 |
| ext4, fsync load | 58.6 | 213 / 515 | 216 | 389 | 268 / 683 |
| overlay, fsync load | 65.8 | 230 / 564 | 231 | 379 | 251 / 676 |

btrfs: the Phase 0 prototype's two files, pre-filled (`durable-log-prewritten`) against growing
(`durable-log-bare`), quiet only:

| Filesystem | Pre-filled p99 / max | Growing p99 / max |
|---|---|---|
| btrfs, copy-on-write | 0.385 / 2.91 | 0.387 / 2.07 |
| btrfs, `+C` | 0.388 / 1.83 | 0.392 / 2.50 |

In this quiet guest, the pre-fill and `+C` made no visible difference on btrfs. The stalls a growing file causes
show under fsync load (Phase 0), and there is no btrfs cell under load.

The cold-cache clean open is in section 2.3.

## 7. Tokio floor (item 8); size and teeth (item 10)

### 7.1 Tokio floor

```sh
bash crates/durable-log/scripts/tokio-floor.sh find && bash crates/durable-log/scripts/tokio-floor.sh check
```

Measured: tokio 1.28.0 builds and passes the crate's tests; 1.27.0 fails to build (as gate 1 found). `check` passed
at 1.28.0. The CI job runs the same `check`; its result on this branch is not in yet (no pull request).

### 7.2 Size

`bash crates/durable-log/scripts/count-lines.sh` on `0137b9f` (non-blank lines, comments included), against v1 (the
Phase 1 count) and the plan's estimate for gates 1 to 4 (it carries about 30% either way):

| | v1 | Now | Change | Plan, gates 1-4 |
|---|---|---|---|---|
| Production | 7,597 | 10,218 | +2,621 | about +1,940 |
| Test | 10,037 | 21,159 (3,731 in `src/`, 17,428 in `tests/`) | +11,122 | about +4,570 |

Per gate, from the gate logs in the plan (production / test; gate 4 is the rest, by subtraction):

| Gate | Measured | Plan |
|---|---|---|
| 1 | +330 / +1,545 | 370 / 820 |
| 2 | +1,458 / +5,724 | 910 / 2,220 |
| 3 | +601 / +3,552 | 620 / 1,510 |
| 4 | +232 / +301 | 40 / 20 |

Production is 1.35x the plan, tests 2.4x. The review fixes, the crash drivers with clean opens and trims, and the v1
fixtures account for most of the test lines (gate logs). Gate 4's production lines include the benchmark's storage
counter and scan switch in `src/` and the create-order fix with its simulator mode. "Other" lines (shell, bench,
qualification, documentation; plan: about 1,560) are not counted by the script.

### 7.3 Teeth rows per gate

Each row is a bug put back into production code and its named test seen failing (rows of each gate's table in the
plan, as run):

| Gate | What | Teeth rows |
|---|---|---|
| 1 | API and options, sync timing, filesystem class | 13 |
| 2 | Format revision 2, clean open, crash open without R7 | 30 (28 planned, 2 added for later fixes) |
| 3 | Retention | 23 |
| 4 | Qualification and the gate 4 review fixes | 8 (below; the replay's miss of the trim bug is not counted) |

Total: 74.

Gate 4's rows. Each was run on the simulated disk or the qualify tools' own tests unless it says replay (measured):

| Bug put back | Test | Result |
|---|---|---|
| Skip the open mark's sync | `replay-v02.sh` | fails with reapable records (section 6.3) |
| Unlink before the trim marker is synced | `replay-v02.sh` | passes: not caught by the replay (section 6.3) |
| The same | `trimmed_frame_is_synced_before_the_first_unlink` | fails in 6 of 6 runs: "the marker is not on disk" (left `[]`, right `[2]`) |
| The same | `power_loss_after_the_first_unlink_keeps_the_marker` | fails in 6 of 6 runs: "seed 0: the marker is lost" (left `[]`, right `[2]`) |
| Create: the journal directory sync before the rename removed | `create_cut_by_power_loss_with_lost_mkdirs_reopens` | fails: "crash at op 18, seed 4: reopen: I/O error on /j/reap: entity not found" |
| Create: that sync run only if a mkdir ran | `create_after_killed_create_syncs_existing_dirs` | fails: "first create killed at op 11, second at op 18, seed 0: reopen: I/O error on /j/main: entity not found"; the test above passes |
| Checker: a `TRIM` line counted whether or not the point reaches its mark | `checker_rejects_segments_gone_before_the_trim_mark` | fails: "segments trimmed at a point before the TRIM mark were accepted" |
| Checker: `TRIM` and `TRIMMED` lines ignored | `checker_accepts_a_completed_trim` | fails: "recovery 1: seqs are not dense: g1.650 follows seq 0" |
| Checker: an unparseable `--upto-mark` read as mark 0 | `upto_mark_parses_only_known_marks` | fails: "\"m\" was accepted" |

With the bug removed (the code as committed), the binary with the two trim tests passed 200 runs of 200, run one
after another. The
create-sync removal also fails the new create test ("first create killed at op 11, second at op 18, seed 0: reopen:
I/O error on /j/main: entity not found").

## 8. Gaps and caveats

- The load cell was run twice (section 4). The plain-append ratio to the control did not reproduce (2.86x, then
  0.40x): under this load it is noise; the 100 ms readings held.
- The sealing cell (R7) was not run: gate 5 is not built. A sealing crash open's time is inferred only.
- A journal whose create was cut by a v1 build, or by a 0.2 build before `9d6e173`, between the `generations` rename
  and the final directory sync can, after a power loss, hold `generations` without `main/` or `reap/`. Every open
  of it then fails. This is not handled. A possible fix: `open_existing` remakes a missing `main/` or `reap/` when
  every entry of the generations table starts at seq 1 (nothing was ever written).
- The `crash_sim` drivers have not run in the new `UnlinkLoss::AnySubsetAndMkdirs` mode; only the two create tests
  use it.
- The append rate at which background spare waits start to rise was not found: the `max` workload (one caller, with
  barriers) cannot append faster than the fill. The burst after an open into a short segment shows only as the one
  wait at the first rollover; no record larger than the short segment was appended after an open.
- In most open-time crash runs the child was killed before its first sync certified anything, so the rewrite
  includes all the child wrote (inferred from the counts; section 2.2 lists the runs that wrote less). A crash later
  in a long run would rewrite only the unsynced data.
- `crash-short-tail` does not isolate a short tail (section 2.2): its open wrote as much as the long tail's in every
  cell but quiet 32 MiB, and there the amount depended on what a sync had certified before the kill. The bench child
  should take a barrier before it reports `ready` and record E, so the open's zero write covers only the tail. Not
  re-run.
- The sync counts come from one run per cell in a separate build; the times come from the plain build.
- A cold page cache was measured only in the guest. Disk use with a TTL was not measured.
- Latency on the host was run on ext4 only. btrfs has no cell under load; its speed numbers are from the Phase 0
  prototype's stores, not the crate.
- The 5 min `clock_checkpoint_interval` was run only on the test clock; the real-time check is 5 minutes at 30 s.
- Power loss was tested by write-order replay to flush points and whole-VM kills in a guest, not on hardware.
  Reordering inside a disk cache is covered only by the simulated disk. Overlayfs power loss is inferred from the
  filesystem below it.
- Guest timing is not hardware timing; host numbers come from one machine.
- The tokio floor's CI job result is not in yet.

## 9. Open owner decisions

Decided (`CLAUDE.md` section 6): items 1 to 10, among them D7 (defer the load reading to these numbers), D8 (sync
timing in `Info`, built and used in section 3), D9 (the consumer chooses when the fill is paid) and D10 (a git
dependency). Also decided on 2026-12-09: tag v0.2.0 after gate 4, whether or not gate 5 is built: "In any case, I
think we should tag a release (v0.2.0?) after gate 4 is completed, so consuming applications can start working with
the updated release regardless of whether we build Gate 5."

Open:

1. **Q3: the open cost after a crash (R7, gate 5).** Measured (section 2.2): a zeroing crash open at 32 MiB takes
   64.6 ms quiet and 816 ms under load and writes 32-35 MiB, against 17.9 ms and 348 ms for a new journal that writes
   1 MiB. At 4 MiB: 24.1 ms and 776 ms. It is about v1's crash-open cost, and only after an unclean stop; clean opens
   take 7.0 ms and 170 ms.
   - The case for sealing (the author's first lean, spec 23): D9, the consumer and not the journal chooses when a
     fill is paid; requirement 13, reopen quickly after an unclean stop; no byte from before the crash is trusted.
   - The case against, for now (the reviewer's, and the current lean, c: build sealing only after measuring the
     zeroing open): the clean open already removed the common cost, so what is left is one zero write per unclean
     stop; sealing strands up to a segment of disk per crash until it is trimmed; the preparer fills a full spare
     right after a sealing open anyway, so the write moves off the open path and does not go away; and it touches
     the rule three reviews had to correct, for about 380 production and 800 test lines.
   - The owner's current lean, not yet a decision: "My intuition is that we can probably deprioritize part 5, but we
     can defer that decision to be made later with all available data. If we decide to deprioritize it, we can always
     revisit that decision if a consuming application runs into an issue that the segment sealing after crash
     functionality would help." The owner's earlier remark: "I think the time delay of zeroing the segment on
     recovery launch after a crash is probably acceptable, even if not ideal. From a user perspective, I think a
     setup delay when launching an app ... is much more tolerable than an arbitrary delay in the middle of
     execution." The numbers above are that setup delay: under 0.1 s quiet, about 0.8-0.9 s under heavy fsync load.
2. **D7: the load target reading.** Plain appends: p99 8.13 ms under load, 2.86x the no-sync control (3.39 ms),
   under 100 ms. All appends with 1 in 50 barriers: p99 131 ms, over 100 ms; barrier p99 324 ms. Options: read the
   target as plain appends (the control has no barriers, so only that is like for like); or count barriers in, which
   no design with real fsyncs meets at this barrier rate under this load. Note the ratio: the control was faster this
   time (3.39 against 11.7 ms in Phase 1) while the crate's plain p99 also fell (13.1 to 8.13 ms). The independent
   re-run under heavier load gave plain p99 2.93 ms (0.40x the control), all appends p99 337 ms, barrier p99 675 ms:
   the ratio is noise, the readings against 100 ms held. Lean: plain appends.
3. **Q2: how a clean open checks the tail.** a, a 1 MiB probe after the close mark (built); b, scan the whole tail
   and the spares. Measured: probe 8.7 ms, scan 50.9 ms at 32 MiB on the host with a warm cache; guest numbers with a
   cold cache 12.4 against 96.8 ms; at 4 MiB the two are close (8.9 / 12.2; cold 11.9 / 20.6). The probe's limit:
   media damage that erases the next run's open mark and a full MiB after it, but not what follows, goes unnoticed.
   Lean: a.
4. **Q8: default `segment_size`.** a, keep 32 MiB with `max_record` 16 MiB; b, a smaller pair such as 8 and 4 MiB,
   with 16 MiB records as an opt-in. Numbers: the clean open does not depend on it (7.0 ms at 32 MiB, 4.7 ms at 4
   MiB, quiet); a crash open does when quiet (64.6 against 24.1 ms) but much less under load (816 against 776 ms); a
   new journal holds 33 MiB against 5 MiB, 65 against 9 after the first rollover. Lean: a.
5. **Q9: btrfs, set `+C` automatically?** a, no: document the advice and report the class in `Info`; setting it needs
   an `ioctl` (`unsafe` or a new dependency), turns off btrfs data checksums for the journal, and works only on an
   empty directory. b, yes, behind a cargo feature. Numbers: replay passed with and without `+C` (1,084 flush points
   each, 0 failed); the `ENOSPC` probe passed with copy-on-write on (the journal fails and reopens once space is
   freed); in a quiet guest, `+C` and the pre-fill made no visible difference to append p99 (0.385-0.392 ms). Not
   measured: btrfs under fsync load. Lean: a.

The proposals of spec revision 5 that the owner has not yet confirmed (text from spec 23; the owner said they are
not blockers, and each is built as proposed):

6. **Q1: a new generation only after an unclean stop (R6).** a, create and crash opens only (built): positions run
   on across clean restarts, and a generation change means there was an unclean stop. b, v1: every open. Lean: a.
7. **Q4: a barrier on a withdrawn position (R9).** a, `Ok` once the `Withdrawn` frame is synced (built): a barrier
   certifies the prefix, gaps included. b, an error, which needs a set of withdrawn positions in memory and would be
   `Ok` after a reopen anyway. Also: `ObserverPanicked` gained a `position` field (a public error variant changed).
   Lean: a, with the field.
8. **Q5: retention (R10).** a, explicit calls only, `trim_before` and `trim_older_than` (built); b, also automatic
   trimming by age; c, also a time-based rollover (`roll_after`). Lean: a now; c is the likely next step for a
   consumer with a strict age limit and little data. Detail open to correction: `trim_before` refuses a position
   never issued (`UnknownPosition`) and takes a lost or trimmed one by its order.
9. **Q6: `Position::from_parts` against D2.** a, add it (built): two numbers in, two out, no single-number form and
   no arithmetic. b, only promise the encodings. Lean: a.
10. **Q7: prefill default and the short first segment (R8).** a, `Background`, and a new journal starts in a 1 MiB
    segment (built): measured 33 MiB on disk and 1 MiB written at first open, against v1's 33-40 MiB written. b,
    keep a full first segment. Lean: a. Section 5.1 shows its one cost: the first rollover can wait for the first
    spare (28-37 ms quiet; about 1 s in the guest under load).
11. **Q10: network filesystems (R12).** a, refuse by default, with `allow_network_fs` (built); b, allow and only
    report the class. Lean: a.
12. **Q11: the idle clock checkpoint interval (R13).** a, default tied to `reap_interval` (30 s), with the option to
    raise it (built): 120 writes and syncs per idle hour, measured. b, a longer default such as 5 min: 12 per hour,
    and up to 5 min longer windows after a crash with the clock behind. Lean: a.
13. **Q12: exposure counters in `Info` (R16).** a, add them (built; section 3 uses them); b, only sync count and
    times. Lean: a.
14. **Q13: no way back to v1 (R17).** A journal that 0.2 has opened cannot be opened by a v1 build
    (`UnsupportedFormat`). Lean: accept, and say it in the README and changelog (done).
15. **Q14: the tokio floor against advisories (R4).** a, "builds and passes" sets the floor (1.28.0, measured); an
    advisory raises it only if it affects an API the crate calls. b, the lowest release with no open advisory at
    all. Lean: a.

Also still open: D11, the calls open to correction of spec 15 ("Discuss after next round of revisions"). Q1, Q4, Q8,
Q9 and Q11 above are the ones revision 5 reopened.

