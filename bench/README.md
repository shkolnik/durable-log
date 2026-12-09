# Write-speed benchmark

Measures append latency and throughput for several stores under the same workload. Phase 0 used it to decide
whether to build this crate (`CLAUDE.md` section 2, `docs/results/phase0-write-speed.md`). Gate 6 of v1 added
`durable-log-crate`, the crate itself, for the acceptance check in spec section 16. Version 0.2 adds the
measurements of spec section 21: open time, the crate's sync timing, fill rate and spare waits, and idle writes
(see "Version 0.2 measurements" below).

## Stores

| Name | What it does |
|---|---|
| `redb-immediate` | redb 4.6, one write transaction per append, `Durability::Immediate` (the baseline). |
| `redb-none-periodic` | redb 4.6, `Durability::None` per append; a flusher thread commits an empty `Immediate` transaction every 100 ms when dirty. |
| `fjall` | fjall 3.1.13, default buffered inserts; a thread calls `persist(SyncData)` every 100 ms when dirty. |
| `durable-log-bare` | One writer thread owns an `O_APPEND` file and writes length + crc32 + body frames; replies after `write_all`. A sync thread `fdatasync`s a cloned fd every 100 ms when dirty, then publishes the durable position it captured before the sync. |
| `durable-log-barrier` | As bare; 1 append in 50 also waits until its position is durable. A waiting barrier wakes the sync thread at once instead of waiting for the next tick. |
| `durable-log-nosync` | Control: as bare with no sync thread. It measures what `write()` alone costs, including page-cache throttling under disk load. |
| `durable-log-prewritten` | Follow-up: as bare, but the file is filled with zeros and synced before the run, and frames are written in place, so an append never changes the file size (bursty mode only; 512 MiB file). |
| `durable-log-fallocate` | Follow-up: as prewritten, but the space is reserved with `fallocate` (unwritten extents) and not written. |
| `durable-log-crate` | Gate 6: the real `durable-log` crate (path dependency), `Options::default()` with `sync_interval` 100 ms: 32 MiB segments with one pre-filled spare, so rollovers and the preparer run during a run; 10 MiB size trigger. Every record is `Class::Durable` via `Journal::append`; 1 append in 50 (as `durable-log-barrier`) uses `append_durable`. Closed with `Journal::close` after the run. |

Every store writes on dedicated OS threads. Tokio callers send a request over a channel and await the reply, so no
fsync runs on a tokio worker. `durable-log-crate` calls the crate's async API straight from the tokio callers: the
crate queues the record for its own writer thread and awaits the reply, and a barrier awaits the published durable
position; its syncs run on its own sync thread.

The bench does not time the syncs of `durable-log-crate`; the crate times them itself. Its `syncs` is the change in
`Info::syncs` across the measured window: sync passes that synced at least one file. A pass may call `fdatasync` on
more than one file, and the count includes the short passes that sync a `Checkpoint` frame after a barrier, so
expect about two passes per barrier on top of the timer ticks. Spare-segment syncs by the preparer are not counted.
For this store the JSON has `sync_duration` and `exposure` with `n = 0` and both overlap fields at 0, and the first
report table prints `-` for them. The crate's own timing is in the run's `info` object (see below).
`strace -f -c -e trace=fsync,fdatasync` (as in `verify-syncs.sh`) gives the kernel's count.

## Workload

- Records: 86 B and 169 B in equal mix, plus one 200 KiB record every 100 appends. Payloads are random bytes, so
  compression cannot help.
- `bursty`: 4 tokio callers. Each appends 12 records back to back (each waits for the previous reply), then sleeps
  50 ms.
- `max`: 1 caller appending back to back with no pause.
- Each run: 2 s warm-up (not counted), then 30 s measured. Each store starts on a fresh directory.

## Measurements (per run, written as JSON)

- Append latency: from just before the request is sent to just after the reply arrives, so it includes queueing behind
  other callers. Reported for all non-barrier appends, 200 KiB appends and barrier appends separately: p50, p99,
  p99.9 and max.
- Throughput: appends/s.
- Syncs/s and sync duration. For `redb-immediate` every commit is one sync.
- Worst append during a sync: the slowest non-barrier append whose time span overlapped a sync, and the slowest that
  did not.
- Exposure: for the periodic stores, how long the oldest record covered by each sync had been visible but not durable
  when that sync finished. This is the observed power-loss window.

## Running

```sh
bench/run-phase0.sh target/bench-results/phase0        # 3 cells x 6 stores x 2 modes x 3 reps, about 70 min
target/release/write-speed report target/bench-results/phase0
bench/verify-syncs.sh target/bench-results/verify      # cross-check sync counts with strace
CELLS=cpu-fsync MODES=bursty STORES="durable-log-bare durable-log-prewritten" bench/run-phase0.sh OUT 30 3   # a subset
# Gate 6 acceptance; run-phase0.sh writes OUT/tables.md with the report at the end.
CELLS="quiet cpu-fsync" MODES=bursty STORES="durable-log-crate durable-log-nosync durable-log-prewritten" \
  bench/run-phase0.sh target/bench-results/g6 30 3
```

Cells: `quiet`; `cpu` (`bench/load/cpu-hogs.sh`, 2 hogs per core on all cores); `cpu-fsync` (the same plus
`bench/load/fsync-load.sh` with 6 writers on the store's filesystem). Store files and load files live under
`BENCH_DATA` (default `target/bench-data`). The load scripts stop only the PIDs they started, after checking each
one's command line.

## Version 0.2 measurements

### `run`: settings of `durable-log-crate`, the throttle and the idle mode

- `--segment-mib N` sets `segment_size` (default 32). Below 32 MiB, `max_record` drops to half a segment.
- `--prefill background|on-open|explicit|explicit-prepared` sets `Options::prefill`. `explicit-prepared` is
  `Prefill::Explicit` plus a thread of the bench that calls `Journal::prepare()` once after open and then whenever
  `info().main_spares_ready` is 0 (checked every 10 ms), as a consumer would at a quiet moment.
- `--rate-mib N` (mode `max` only) holds the appended payload at or below N MiB/s.
- Mode `idle` (`--clock-checkpoint-secs N`, default: the crate's `reap_interval`): appends 100 reapable records with
  a 24 h TTL, waits until they are durable and the spares are ready, then appends nothing for `--secs`. Its JSON has
  `kind: "idle"`, the change in `Info::syncs`, and the `syscw` (write calls) and `wchar` changes from
  `/proc/self/io`, also per hour.

These settings are refused for other stores, so no result is mislabeled. The run JSON of `durable-log-crate` has
`segment_mib`, `prefill`, `rate_mib`, and an `info` object read from `Journal::info()` at the start and the end of
the measured window: `syncs`, `sync_time_total_ms`, `certifies`, `exposure_total_ms`, `spare_waits` and
`spare_wait_ms` are changes across the window; `sync_time_max_ms` and `exposure_max_ms` are the maxima since open;
`spare_waits_since_open` and `spare_wait_ms_since_open` include the warm-up, so they show the wait after an open into
a short segment.

`report` adds three tables to the first one. "Latency by append kind": plain, barrier and all appends as three rows,
p50 / p99 / p99.9 / max, each p99 over the p99 of `durable-log-nosync` in the same cell, mode and rep, and whether the
p99 is under or over 100 ms (a reading, not a pass or fail). The plain row is one reading of the 100 ms target and the all row the other. "Sync timing and
spare waits": from the `info` object, passes per second, mean and maximum pass time, mean and maximum exposure,
spare waits. And the open and idle tables below.

### `open`: open time

```sh
write-speed open --state new|clean|crash-kill|crash-long-tail|crash-short-tail [--segment-mib 32] \
  [--prefill background|on-open|explicit] [--tail-check probe|scan] --cell LABEL --rep N --dir DIR --out FILE
write-speed open --has-open-stats   # prints yes or no; exit 0 when the build has the open-stats feature
```

It builds the state, then times one `Journal::open`. `new`: the directory does not exist. `clean`: 2,000 records of
the workload, `close`, then the timed open. The crash states run the binary again as a child that appends without
barriers and is killed with SIGKILL through its `Child` handle (its own PID only): `crash-kill` in the middle of a
burst after 2,000 records; `crash-long-tail` just after the first rollover, from the first segment into a full-size
one; `crash-short-tail` with less than 1 MiB of that full-size segment left. The rollover is seen in the journal (the
ready spare is used, or a new segment file appears), so the states hold whether the first segment is short or not.

JSON (`kind: "open"`): `open_ms`; `wchar_bytes`, the `wchar` change of the process across `open` (every thread, so a
fill the preparer does inside `open` counts); `first_spare_ready_ms`, from the start of `open` until
`main_spares_ready >= 1`; `prepare_ms`, one `prepare()` right after open with `--prefill explicit` (the fill rate R is
the segment size over it); `disk_bytes_after_open`, allocated blocks of the journal once the first spare is ready;
`disk_bytes_after_rollover` (`new` only), after appends that leave the first segment and the next spare is ready;
`data_syncs` and `dir_syncs`, the crate's counts of file and directory syncs as `open` returns (`open-stats` build
only, null otherwise; syncs of threads the open started count if they ran by then); `opened_clean` and
`child_bytes` as checks.

The feature `open-stats` (`cargo build --release -p write-speed --features open-stats`) turns on the crate's
`fault-injection` feature for the storage counters and the full tail scan. That build opens through a `TestEnv` with
real storage wrapped in `testing::CountingStorage`, for every tail check, so a probe open and a scan open differ only
in `TestEnv::full_tail_scan`. With it, a clean open runs the full scan of spec step 5d (the rest of E's segment and
every later segment) in place of the 1 MiB probe. Latency runs use the build without it.

### The v1 comparison: `bench/open-v1`

A small crate with a workspace and a lock file of its own, listed under `[workspace] exclude` in the root manifest,
so the main lock file never holds v1. It depends on `target/v1-src/crates/durable-log`, a `git worktree` of the v1
merge commit `e1162a0` that `run-open.sh` adds when `STORES` names `durable-log-v1` and removes on exit. Its binary
takes the `open` flags for `new`, `clean` and `crash-kill` and writes `open_ms` and `wchar_bytes`. CI and
`cargo deny` do not see it; `run-open.sh` runs `cargo clippy -- -D warnings` on it before the first cell. The build
goes to `target/open-v1`.

### Scripts

`bench/run-open.sh OUTDIR [REPS]` runs `open` over cells x stores x segment sizes x states x prefill modes x tail
checks. `bench/run-fill.sh OUTDIR [REPS]` runs, per cell x segment size, one `open --state new --prefill explicit`
for the fill rate, then a `max` run per prefill mode x rate. Both use the settle step and the loads of
`run-phase0.sh`, stop loads by PID only, delete the load files, and write `meta.txt`, one JSON per run and
`tables.md`. A run that fails is named on the console and in `meta.txt` (`failed runs:`), and the script then exits
1; so does `run-phase0.sh`. Paths in `meta.txt` are relative to the repository root. Settings are environment variables, each a space-separated list:

| Script | Setting | Values | Default |
|---|---|---|---|
| both | `CELLS` | `quiet`, `cpu`, `cpu-fsync` | `quiet` |
| both | `SEGMENT_MIB` | whole numbers | `32` |
| both | `BIN` | path of the `write-speed` binary all cells use | `target/release/write-speed` (built) |
| `run-open.sh` | `STORES` | `durable-log-crate`, `durable-log-v1` | `durable-log-crate` |
| `run-open.sh` | `STATES` | the five states of `open` | `new clean crash-kill` |
| `run-open.sh` | `PREFILL` | `background`, `on-open` | `background` |
| `run-open.sh` | `TAIL_CHECK` | `probe`, `scan` | `probe` |
| `run-fill.sh` | `PREFILL` | `background`, `explicit`, `explicit-prepared` | `background` |
| `run-fill.sh` | `RATES_MIB` | whole numbers, or `max` | `max` |
| `run-fill.sh` | `SECS` | seconds per run | `30` |

One invocation uses one binary for all its cells. `TAIL_CHECK=scan` needs `BIN` to be an `open-stats` build; the
script asks the binary and stops if it is not. `meta.txt` says whether the binary has the sync counts. `scan` runs
for the `clean` state only. `durable-log-v1` runs only `new`, `clean` and `crash-kill` with `background` and `probe`
(v1 has nothing else); `meta.txt` lists what it skipped.

```sh
CELLS="quiet cpu-fsync" SEGMENT_MIB="32 4" PREFILL="background on-open" \
  STATES="new clean crash-kill crash-long-tail crash-short-tail" STORES="durable-log-crate durable-log-v1" \
  bench/run-open.sh target/bench-results/open 3
CELLS="quiet cpu-fsync" SEGMENT_MIB="32 4" RATES_MIB="5 10 20 40 80 max" \
  PREFILL="background explicit explicit-prepared" bench/run-fill.sh target/bench-results/fill 3
```

### Idle writes from the test clock

Spec 21 item 6 counts from the test clock, not from a timed run: `cargo test -p durable-log --features
fault-injection --test reap idle_writes_per_hour -- --nocapture` prints the `Checkpoint` frames, writes and data
syncs of one idle hour with one unreaped reap segment, at `clock_checkpoint_interval` 30 s and 5 min. `run --mode
idle` is the real-time spot check.
