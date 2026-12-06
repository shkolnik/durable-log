# Phase 0 write-speed benchmark

Measures append latency and throughput for several stores under the same workload, to decide whether to build this
crate. The brief is `CLAUDE.md` section 2; results go to `docs/results/phase0-write-speed.md`. Gate 6 adds
`durable-log-crate`, the crate itself, for the acceptance check in spec section 16.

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

`durable-log-crate` counts its syncs but does not time them. Its `syncs` is the change in `Info::syncs` across the
measured window: sync passes that synced at least one file. A pass may call `fdatasync` on more than one file, and
the count includes the short passes that sync a `Checkpoint` frame after a barrier, so expect about two passes per
barrier on top of the timer ticks. Spare-segment syncs by the preparer are not counted. For this store the JSON has
`sync_duration` and `exposure` with `n = 0` and both overlap fields at 0, and the report prints `-` for them.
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
