# Phase 0: write speed

Date: 2026-12-05. Status: measured; the decisive cell was re-run by an independent agent, which confirmed the order
of the stores and both mechanisms (see "Verification"). Absolute numbers depend on how hard the load hits in a
session: compare stores within one run.

## Answer

An append-only log with a background sync makes writes much faster than redb and also beats the two "sync every
100 ms" alternatives, under every load we tried. Under heavy CPU + fsync load from other processes:

- **redb, one fsynced commit per append (today's pattern):** p50 460 ms, p99 859 ms per record. A burst of 12 records
  (one user action) takes 5.5 s at p50. Only 8 appends/s get through.
- **fjall and redb with periodic sync:** p50 under 0.1 ms, but p99 about 180 ms and max 300-500 ms (p99 250-320 ms in the re-run),
  because their periodic fsync blocks every writer while it runs.
- **Bare log:** p99 51 ms, max 84 ms in the main run (104 ms / 144 ms in the harder independent re-run). Its
  remaining stall also comes from the sync.
- **Bare log writing into a file pre-filled with zeros:** p99 1.9 ms (1.5 ms in the re-run), the same as a log that
  never syncs at all. The remaining max (about 110 ms) is the kernel throttling writes under disk load; no store avoids it.

The power-loss window under that load is not 100 ms. A single fsync takes 200-400 ms, so a record waited up to about
0.4-0.7 s to become durable (and up to 2.4 s at maximum throughput).

My recommendation for decision 1: **build the crate.** Details, caveats and open decisions follow.

## What was measured

Stores (see `bench/README.md` for exact behavior):

| Store | Write path | Sync |
|---|---|---|
| `redb-immediate` | redb 4.6, one write transaction per append, `Durability::Immediate` | every commit |
| `redb-none-periodic` | redb 4.6, `Durability::None` per append | empty `Immediate` commit every 100 ms when dirty |
| `fjall` | fjall 3.1.13, default buffered insert | `persist(SyncData)` every 100 ms when dirty |
| `durable-log-bare` | one writer thread, `O_APPEND` file, length + crc32 frames | `fdatasync` of a cloned fd every 100 ms when dirty, on a fixed schedule |
| `durable-log-barrier` | as bare; 1 append in 50 waits until its record is durable (the wait wakes the sync thread at once) | as bare |
| `durable-log-nosync` | control: as bare, no sync at all | none |
| `durable-log-prewritten` | follow-up: as bare, writing into a file filled with zeros and synced before the run | as bare |
| `durable-log-fallocate` | follow-up: as bare, writing into a file reserved with `fallocate` | as bare |

Workload: records of 86 B and 169 B in equal mix, plus one 200 KiB record every 100 appends; random bytes.
`bursty` = 4 tokio callers, each writing 12 records one after another, then pausing 50 ms. `max` = 1 caller with no
pause. Each run: 2 s warm-up, then 30 s measured; 3 runs per cell. Cells: quiet; CPU load (2 busy loops per core on
all cores); CPU + fsync load (the same plus 6 `dd conv=fsync` writers on the store's filesystem). Platform: x86-64
Linux 6.12, ext4, Rust 1.98.0, release build.

Two decisions by the owner shaped this (2026-12-05, his words: "You can record my approval on both of those
choices"): redb at the latest 4.x release (4.6.0, not 4.1.0), and the `durable-log-nosync` control run.

All numbers below are medians of the runs, with the range across runs in brackets where it matters. Full tables:
`docs/results/phase0-data/main/tables.md` and `docs/results/phase0-data/prealloc/tables.md`; one JSON file per run
sits beside them.

## Results

### CPU + fsync load, bursty (the case that matters)

| Store | p50 | p99 | p99.9 | max | burst of 12: p50 / p99 | appends/s | worst append during a sync / outside syncs |
|---|---|---|---|---|---|---|---|
| redb-immediate | 460 ms | 859 ms | 874 ms | 874 ms | 5,513 / 6,172 ms | 8 | every append is a sync |
| redb-none-periodic | 0.05 ms | 180 ms | 338 ms | 474 ms | 97 / 530 ms | 318 | 474 / 125 ms |
| fjall | 0.02 ms | 176 ms | 268 ms | 317 ms | 69 / 384 ms | 336 | 317 / 27 ms |
| durable-log-bare | 0.01 ms | 51 ms | 74 ms | 84 ms | 1.5 / 75 ms | 699 | 84 / 2.6 ms |
| durable-log-nosync (control) | 0.01 ms | 4 ms | 65 ms | 79 ms | 0.7 / 68 ms | 853 | no syncs |

Follow-up run (a separate session; the load hit harder this time, so compare rows within this table only):

| Store | p50 | p99 | p99.9 | max | appends/s | worst append during a sync / outside syncs |
|---|---|---|---|---|---|---|
| durable-log-bare | 0.01 ms | 84 ms | 112 ms | 127 ms | 630 | 127 / 0.4 ms |
| durable-log-fallocate | 0.01 ms | 85 ms | 113 ms | 124 ms | 621 | 124 / 0.05 ms |
| durable-log-prewritten | 0.01 ms | **1.9 ms** | 90 ms | 112 ms | 841 | 112 / 20 ms |
| durable-log-nosync (control) | 0.01 ms | 2.3 ms | 90 ms | 113 ms | 836 | no syncs |

Callers wait for each reply before sending the next record, so a slow store also gets fewer appends/s: the offered
load is about 920 appends/s, and the appends/s column shows how much of it each store kept up with.

### Barrier appends (durable-log-barrier, 1 in 50 appends waits for durability)

| Cell | barrier p50 / p99 / max | other appends p99 / max | syncs/s |
|---|---|---|---|
| quiet | 4.0 / 6.9 / 8.2 ms | 0.3 / 0.8 ms | 28 |
| CPU | 3.6 / 7.4 / 9.3 ms | 0.7 / 4.0 ms | 28 |
| CPU + fsync | 243 / 433 / 479 ms | 53 / 98 ms | 7 |

A barrier costs about one fsync: a few ms on a quiet disk, a few hundred ms under fsync load. Other appends keep
going while it waits.

### Power-loss exposure

For each periodic sync, the time the oldest record it covered had been visible but not durable (an upper bound).

| Store | quiet, bursty p99 | CPU + fsync, bursty p99 / max | CPU + fsync, max p99 / max |
|---|---|---|---|
| redb-none-periodic | 102 ms | 410 / 446 ms | 473 / 517 ms |
| fjall | 102 ms | 325 / 334 ms | 785 / 1,288 ms |
| durable-log-bare | 106 ms | 399 / 412 ms | 2,354 / 2,354 ms |
| durable-log-prewritten (follow-up) | 102 ms | 469 / 478 ms | not run |

The window is "sync interval + time of one fsync". Under fsync load one fsync takes 200-400 ms for a few MB of new
data, and over 1 s when the writer pushes about 100 MB/s (the max mode). The bare log's long window in max mode
comes from writing far more data per interval than the other stores manage to accept.

### Quiet machine and CPU load

All stores are fast enough when the disk is quiet. Bursty p99: redb-immediate 6.3 ms, redb-none-periodic 0.34 ms,
fjall 0.41 ms, bare log 0.32 ms. A burst of 12 takes 22 ms at p50 with redb-immediate and 0.7 ms with the others.
CPU load alone changes little (redb-immediate bursty p99 7.2 ms; bare log 0.78 ms).

Single caller, no pause (max mode), quiet: redb-immediate 1,133 appends/s, redb-none-periodic 40,000, fjall 72,000,
bare log 93,000. Under CPU + fsync load: 9, 5,000, 7,000 and 47,500. Max-mode stalls under fsync load: fjall up to
1.44 s (its persist holds the writer lock through the fsync), redb-none-periodic 462 ms, bare log 123 ms
(no-sync control 134 ms).

### Compared with the baseline in the brief

The brief's baseline (p50 195 ms / p99 1,085 ms per record) came from the full service under a different load
recipe, so only the shape compares. Our `redb-immediate` under CPU + fsync load shows the same shape: hundreds of ms
per record, near a second at p99. Requirement 16 (p99 at or under about 100 ms under that load) is met only by the
log designs: bare 51-84 ms, prewritten 1.9 ms. Requirement 17 (at least 100 appends/s) is met by every store except
`redb-immediate`.

## Verification

- **Sync counts** match the kernel: a short strace run of each store counted the same number of
  `fdatasync` calls as the benchmark's own counters, plus the warm-up (`bench/verify-syncs.sh`,
  `docs/results/phase0-data/verify/`). redb-immediate makes exactly one `fdatasync` per commit. redb with periodic
  flush and fjall make a few extra syncs at open and close.
- **Harness review:** an independent reviewer read the harness before the main run and found eight problems (sync
  schedule drift, a mislabeled column, stale result files, writeback leaking between runs, missing per-burst
  latency, a possible hang on sync failure, timer placement, CPU-load character). All were fixed before the main
  run.
- **Independent re-run** of the decisive cell (CPU + fsync, bursty, 2 runs per store) by a separate agent that did
  not write the harness: the order of the stores and both mechanisms were confirmed. Its load hit harder than in the
  main run (syncs took 340-550 ms at p99, so only 3-6 syncs/s happened), so its absolute numbers are higher. Data:
  `docs/results/phase0-data/independent/`.

  | Store | p50 | p99 | max | burst of 12 p50 | appends/s | worst append during a sync / outside |
  |---|---|---|---|---|---|---|
  | redb-immediate | 786 ms | 1,496 ms | 1,552 ms | 9.6 s | 5 | every append is a sync |
  | redb-none-periodic | 0.06 ms | 323 ms | 636 ms | 171 ms | 204 | 636 / 47 ms |
  | fjall | 0.02 ms | 249 ms | 408 ms | 134 ms | 256 | 408 / 11 ms |
  | durable-log-bare | 0.01 ms | 104 ms | 144 ms | 1.1 ms | 589 | 144 / 2.4 ms |
  | durable-log-prewritten | 0.01 ms | 1.47 ms | 140 ms | 0.66 ms | 841 | 140 / 23 ms |
  | durable-log-nosync | 0.01 ms | 1.54 ms | 141 ms | 0.69 ms | 830 | no syncs |

  Confirmed: redb-immediate is far slower than every other store; redb-none-periodic and fjall stall writers while
  their sync runs; the bare log stays below both but its slow appends also overlap syncs; the prewritten log matches
  the no-sync control (p99 and max); under this load exposure is several hundred ms (p99 480-660 ms). Not
  confirmed as stated: the main run's ranges for fjall / redb-none-periodic p99 (110-210 ms) and bare-log p99
  (40-95 ms). The re-run measured 249 / 323 ms and 104 ms under its heavier load.

## Caveats

- One x86-64 virtual machine, one ext4 filesystem on a virtual disk. XFS, overlayfs and aarch64 were not measured.
  Fsync cost depends heavily on the disk.
- Load varies between sessions: the bare log's p99 under CPU + fsync load was 51 ms in the main run and 84 ms in the
  follow-up. Compare stores within one run.
- Callers wait for each reply (closed loop), so slow stores see less load than fast ones; the appends/s column shows
  the effect.
- `cpu-hogs.sh` spins by running `date` in a loop, so its load is mostly process creation and kernel time, not pure
  computation.
- The log stores are about 100-line prototypes: one file, no rollover, no directory fsync, no index, no recovery.
  The real design adds work on the write path (framing with positions, segment rollover). The prewritten result
  shows the target, not a finished design.
- `redb-none-periodic` loses every record since its last flush on a plain process crash, not only on power loss;
  fjall and the log keep them (they are already in OS buffers).
- redb runs with its default 1 GiB cache, fjall with default settings. No tuning was tried beyond what the brief
  lists.
- Exposure is an upper bound: a record written just after a sync captured its prefix counts toward the next sync.

## What this means for the design (inferred, to be carried into the spec)

1. **Never change file size or allocation on the append path.** A sync of a file that grew needs a filesystem
   journal commit, and appends wait on it (bare and fallocate rows). Write into segments whose blocks were filled
   with zeros and synced ahead of time, in the background. This makes zero-filled tails normal, so the format must
   tell zeros from records without relying on the zeros (the prior-art crates got this wrong).
2. **The sync must never hold a lock writers need.** fjall's max-mode stall (1.44 s) and redb's flush stall show the
   cost.
3. **The power-loss window is "interval + one fsync", and fsync time is unbounded under load.** State it as best
   effort, publish the real durable position, and consider bounding unsynced bytes.
4. **Barriers cost one fsync each.** Fine for a few records per action; not for every record.

## Open owner decisions

1. **Build this crate, adopt fjall, or stay on redb?** My lean: build. Only the log designs meet requirement 16
   under load, and the prewritten variant reaches the no-sync floor. fjall's stall is structural (its persist holds
   the writer lock; the open PR #339 does not change that).
2. **Power-loss window wording.** Decided 2026-12-05: "100ms power loss window is acceptable (up to 500ms), but
   presumably this should be configurable." Measured: under heavy fsync load the real window reached 0.4-0.6 s
   with a 100 ms interval in bursty use, and 2.4 s at maximum write rate. Proposal: interval configurable (default
   100 ms), window stated as best effort, plus an optional cap on unsynced bytes. Is that acceptable?
3. Position contract and the physical-deletion bound: decided 2026-12-05 (see `CLAUDE.md` section 6); no new
   question from Phase 0.
