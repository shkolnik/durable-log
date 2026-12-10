# durable-log

An embedded, single-process, append-only journal for Rust on Linux. Records are opaque bytes. Appends are fast
because they never wait for an fsync: a background thread syncs, and the few records that must survive a power loss
wait on a cheap per-record barrier.

License: MIT OR Apache-2.0. Distributed as a git dependency; not published on crates.io. Changes between versions,
and what an upgrade from 0.1 has to look at: `CHANGELOG.md`.

## Example

```rust
use durable_log::{Class, Journal, Limits, Options, Start};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut options = Options::default();
    // Small segments keep this example light; the defaults suit a long-running service.
    options.segment_size = 1 << 20;
    options.max_record = 256 << 10;
    // `open` runs crash recovery and blocks. Under tokio, call it from `spawn_blocking`.
    let journal = Journal::open(dir.path(), options)?;

    let rt = tokio::runtime::Runtime::new()?;
    let (first, reply) = rt.block_on(async {
        // Returns once the record is visible to readers. It becomes durable at the next background sync.
        let first = journal.append(b"request".to_vec(), Class::Durable).await?;
        // Returns once this record, and every record before it, is on stable storage.
        let reply = journal.append_durable(b"reply".to_vec(), Class::Durable).await?;
        Ok::<_, durable_log::Error>((first, reply))
    })?;
    assert!(journal.durable() >= Some(reply));

    // `read` blocks on file reads. Under tokio, use `spawn_blocking` or a `Follower`.
    let batch = journal.read(Start::At(first), Limits::default())?;
    assert_eq!(batch.records.len(), 2);
    assert_eq!(batch.records[1].bytes, b"reply");

    // `close` drains, syncs and releases the lock. It is the way to stop.
    rt.block_on(journal.close())?;
    Ok(())
}
```

What it does not do: readers in other processes (one process owns the journal; others may only run the read-only
inspector on a stopped journal); deleting single durable records (whole old segments can be dropped, see Retention);
encryption; replication, compaction or rewriting records; Windows and macOS. Copy-on-write filesystems in their
default mode and network filesystems are not supported targets (see Filesystems). A 0.1 build cannot read a journal
that 0.2 has opened.

## The contract

### Visibility

`append` returns once the record is written to OS buffers. From then on every reader sees it, in position order: no
reader sees a record before the ones appended ahead of it (reaped records excepted). A record that is visible
survives a crash of the writing process. It does not yet survive a power loss.

Cancelling an `append` future while it waits for queue space leaves no trace. Once the record is accepted, the journal
writes it even if the future is dropped. A refused append (too large, closed, journal already failed, disk full, no
`reap_ttl` for a reapable record) takes no position and runs no observer. An append whose own write fails returns
`Error::Failed` after its observer ran with its position: treat a position an observer saw as acknowledged only once
`append` returns `Ok`.

An observer that panics is different: its position was already issued. The record is not appended, and the append
returns `Error::ObserverPanicked { position }`. The position is burned: a `Withdrawn` frame takes it, reads skip it as
a gap, a barrier on it returns once that frame is durable, and no record ever gets it. So a position the observer
stored or handed on never names another record.

### Durability

A background thread syncs the journal every `sync_interval` (default 100 ms) when there is new data, and early once
`sync_trigger_bytes` (default 10 MiB) are unsynced. Appends never wait for it. After each sync it publishes how far the
journal is durable:

- `durable()` returns the highest position certified durable.
- `wait_durable(position)` is the barrier: it returns once that position, and every position before it, is on
  stable storage. `append_durable` is `append` followed by `wait_durable`. A barrier costs about one fsync.
- Each `Record` read carries a `durable` flag.

### The power-loss window is best effort

A record not behind a barrier is durable after about one `sync_interval` plus the time of one fsync. That is the
window a power loss can take. It is best effort, not a bound: under heavy fsync load from other processes one fsync
can take hundreds of milliseconds. With the default 100 ms interval, the 0.2 benchmark measured how long a record
stays visible but not durable: 35 ms on average and at most 72 ms on a quiet machine; 160 ms on average and at most
0.37-0.54 s under heavy CPU and fsync load, and once over 1 s (measured, `docs/results/phase2-durable-log.md`).
Both `sync_interval` (10 ms to 5 s) and `sync_trigger_bytes` are options. Use the barrier for records that must
survive.

`info()` reports the window as the journal sees it. `exposure_total`, `exposure_max` and `certifies`: for each sync
pass that certified new records, how long its oldest record was visible but not durable. `syncs`, `sync_time_total`
and `sync_time_max`: the passes that synced a file, and how long each took. The numbers above come from these fields.

### Positions and generations

A `Position` is a pair (generation, sequence number). Positions sort in append order, also across generations.

- A new, higher generation (`info().generation`) starts when the journal is created and at every open after an
  unclean stop: a process kill, a power loss, a failed journal, a drop cut short by the process exit, or a `close` on
  a disk too full for its close mark. An open after a clean stop continues the generation and the sequence numbers.
- Within a generation, positions are dense and strictly increasing. Each one was issued: a gap a read skips (an
  expired, reaped or withdrawn record) still holds its position.
- A power loss can take an unsynced tail. The next open then continues the sequence numbers after the last record
  that survived, in a new generation. A sequence number can repeat, but a `Position` value is never reused.
- The generation is the signal. The same generation after a restart means nothing was lost: positions run on without
  a break. A higher generation means at least one unclean stop since, and a tail may have been lost.
- A stored position from an earlier generation still works with `read` and `wait_durable` if its record survived. If
  it was lost, they return `Error::PositionLost`, which names the last position that generation kept. A position this
  journal never issued is `Error::UnknownPosition`. A read below the trim floor is `Error::Trimmed` (see Retention).
- Store a position as `encode()` (17 bytes; byte order equals `Ord` order) or the `Display` form (`g8.103`), and read
  it back with `Position::decode` or `FromStr`. Both are stable formats; the `serde` feature uses the same forms. A
  consumer that keeps the two numbers itself uses `parts()` and `Position::from_parts`. There is no single-number
  form and no arithmetic on positions.
- `Start::AtOrAfter(position)` is the cursor for "continue from here" when the consumer does not need to notice loss.
  It reads the first record at or after the position, and never fails because of the position: one that was lost,
  trimmed or never issued starts at the next record that exists. A position beyond the end gives an empty batch, and
  a follower waits there. A consumer that must notice a lost or trimmed position uses `At` or `After`, or compares
  the generation of the first record it gets with the one it stored.
- `visible()` returns the last visible position without any I/O, and `visible_after(seen).await` waits until it is
  above `seen`. It can name a gap; `latest()` returns the last record.

A cursor that survives a restart:

```rust
use durable_log::{Class, Journal, Limits, Options, Position, Start};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut options = Options::default();
    options.segment_size = 1 << 20;
    options.max_record = 256 << 10;
    let rt = tokio::runtime::Runtime::new()?;

    let journal = Journal::open(dir.path(), options.clone())?;
    let handled = rt.block_on(async {
        journal.append(b"one".to_vec(), Class::Durable).await?;
        journal.append(b"two".to_vec(), Class::Durable).await
    })?;
    // The consumer stores the last position it handled, here as two numbers.
    let (g, s) = handled.parts();
    let generation = journal.info().generation;
    rt.block_on(async {
        journal.append(b"three".to_vec(), Class::Durable).await?;
        journal.close().await
    })?;

    let journal = Journal::open(dir.path(), options)?;
    // A clean close keeps the generation: nothing was lost.
    assert_eq!(journal.info().generation, generation);
    // Continue from the position after the last one handled.
    let next = Position::from_parts(g, s.saturating_add(1));
    let batch = journal.read(Start::AtOrAfter(next), Limits::default())?;
    assert_eq!(batch.records[0].bytes, b"three");
    rt.block_on(journal.close())?;
    Ok(())
}
```

### Reapable records

`append(record, Class::Reapable)` needs `Options::reap_ttl`; without it the append is refused with `NoReapTtl`. The
expiry is fixed at append time: append time plus `reap_ttl`.

- Logical deletion: every read skips a reapable record as soon as its expiry passes. Its position stays as a gap, and
  `Batch::next` moves past it.
- Physical deletion is a target, not a guarantee. Bodies live in small side files. A reaper deletes a side file
  every `reap_interval` (default 30 s), and at open, once every body in it, and in every older side file, has
  expired. With one TTL and no large reapable append pending, a body's file is deleted within
  `reap_ttl + reap_roll + reap_interval` after the last append into that file, plus the time a reader holds it open.
  `reap_roll` defaults to `reap_ttl / 16`, clamped to 10 s to 10 min. Two cases stretch the bound: after a reopen with
  a shorter TTL, new files wait for older ones; and a large reapable append that is still waiting holds back files
  made after it started. If the journal was stopped or failed, files are deleted at the next open. Deleting a file
  frees its blocks; it does not overwrite them.
- Clock: expiry uses wall-clock time through a journal clock that never goes back:
  `max(system clock, last reading + monotonic time since then)`. The last reading is stored on disk. While side
  files with unreaped bodies exist, an idle journal writes a fresh reading every `clock_checkpoint_interval`
  (default: `reap_interval`), unless another reading was written within that interval. Call that interval `C`.
  - While the journal runs, a clock stepping back never makes an expired record readable again.
  - Across a clean `close`, no expired record becomes readable again and none expires early.
  - Across a crash, if the system clock at the next open is behind the time of the crash, a record that expired
    shortly before the crash can be readable again: less than about `C` before it, plus the lag of the last clock
    reading (one slow fsync). It is hidden again at most that long after the open. Such an open may also move
    journal time ahead by up to `C`, so records may expire that much early. A longer `C` writes less to an idle
    journal and widens both effects.
  - A clock that jumps far forward and is then corrected does not stop expiry. Records appended before the jump
    expire early.

### Retention

`trim_before(position)` and `trim_older_than(age)` drop old history. Both block; tokio callers wrap them in
`spawn_blocking`. Nothing is dropped on its own: only these calls trim.

- The grain is a whole main segment, always the oldest ones. The active segment and the segment that holds the end
  of the certified prefix are never dropped, so nothing that is not yet durable goes.
- `trim_before(p)` drops a segment when every position in it is below `p`. It takes `p` by its order, so a stored
  position still works after it was lost or trimmed. A position above the next one to be issued is
  `UnknownPosition`, and nothing is dropped: a trim cannot be undone.
- `trim_older_than(age)` drops a segment when the segment after it was started at least `age` ago in journal time, so
  every record in it is at least that old. Journal time follows the system clock forward: a forward step of the clock
  makes a later call drop early by the size of the step. A consumer that must not lose a record to a clock step uses
  `trim_before`.
- A record is kept for at least the age asked for, and at most that plus the time its segment and the next took to
  fill. A journal that writes little into large segments keeps its data a long time; see "How to choose
  `segment_size`".
- A trim first writes and syncs a `Trimmed` marker, then removes the files. A crash at any point leaves either the
  old history or the trimmed one; the next open finishes a trim whose marker is on disk. On a full disk, room kept in
  each segment lets one trim through, so trimming can free space. With no room for the marker the call returns
  `NoSpace`.
- `TrimReport` says what the call removed. `first_kept`, also in `info()`, is the lowest position that can still be
  read. It may name a gap; pass it to `Start::AtOrAfter`.
- Readers: `Start::Beginning` starts at the first kept record. `At(p)` below the floor returns
  `Error::Trimmed { first_kept }`; so does `After(p)`, unless `p` is just below the floor. `AtOrAfter(p)` moves up to
  the floor. `wait_durable` on a trimmed position returns `Ok`: it was durable before it could be trimmed. A follower
  whose cursor a trim passed gets `Trimmed` on every call; `follow(Start::AtOrAfter(first_kept))` reads on. A batch
  in progress finishes with what it read.
- Reapable bodies whose references were trimmed stay in their side files until they are reaped on the usual
  schedule.

### Crash recovery and failing loud

`open` recovers to a consistent prefix of the append order: no holes, no torn records. A torn tail above the last
position certified durable is cut. Damage at or below it is `Error::Corrupt`, never an empty result or a silent cut.
Reads that meet damaged history also return `Corrupt`. `inspect(dir)` reports a journal's state without a lock and
never repairs anything; it is also shipped as `examples/inspect.rs`. It says whether the journal stopped cleanly,
and if not, why.

Every open is one of two kinds:

- A clean open, after a `close` that wrote its close mark (or a drop whose threads finished before the process
  exited). It keeps the generation and the spares, reads at most 1 MiB after the close mark to check that nothing was
  written there, and writes one small range: the open mark and at most 4 KiB of zeros, with one `fdatasync`.
- A crash open, after anything else. It starts a new generation, zeros the rest of the active segment (up to one
  segment), and removes the spares, which the preparer fills again. Its time grows with that segment and with the
  data that was unsynced at the crash, not with history.

### Sticky failure

The first write error, short write, failed fsync or panic of an internal thread fails the journal (a failed
recovery step fails `open` instead):

- Every queued append and every waiting barrier returns `Error::Failed(cause)`; new appends and barriers fail at once.
- `durable()` never advances again, even if a later sync succeeds.
- Reads keep serving what is visible. Physical reaping stops until the next open.
- `close` returns the cause. A failed journal writes no close mark, so the next open is a crash open. Reopen to
  recover; recovery rewrites and syncs what it keeps above the certified position, so a restart after a failed sync
  cannot certify data that never reached the disk.

A full disk is not a failure. Appends that need a new segment get `Error::NoSpace`, and the journal accepts them
again once space returns.

`Error::is_closed()`, `is_failed()` and `is_no_space()` serve callers that only branch on the kind of error.

### Close, drop and the lock

`open` takes an exclusive lock on `<dir>/LOCK`. A second open, in this process or another, gets `Error::Locked`.

`close().await` stops new appends (`Closed`), writes every accepted append, runs a final sync, writes the close mark,
stops the threads, releases the lock and returns the first error, if any. It does not wait for readers or followers.

`Journal` is a cheap clone of one shared journal, and `close` takes its handle by value. A consumer whose own API
closes through `&self` clones and closes. Every other clone gets `Closed` from then on:

```rust
use durable_log::{Class, Journal, Options, Result};

struct Store {
    journal: Journal,
}

impl Store {
    async fn close(&self) -> Result<()> {
        self.journal.clone().close().await
    }
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut options = Options::default();
    options.segment_size = 1 << 20;
    options.max_record = 256 << 10;
    let store = Store { journal: Journal::open(dir.path(), options)? };
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(async {
        store.journal.append(b"record".to_vec(), Class::Durable).await?;
        store.close().await?;
        let late = store.journal.append(b"late".to_vec(), Class::Durable).await;
        assert!(late.is_err_and(|e| e.is_closed()));
        Ok::<_, durable_log::Error>(())
    })?;
    Ok(())
}
```

Dropping the last handle without `close` does not block. The threads then do the same work on their own: drain,
sync, write the close mark, exit. The lock stays held until the last thread exits, so an immediate reopen, even in the
same process, can get `Locked`. A drop reports no error. A process that exits right after it can lose the queued
appends whose callers had already given up, and leaves no close mark, so the next open is a crash open. Use `close`.

### Followers

`follow(start)` returns a `Follower`; `next_batch().await` returns the next records and waits when caught up. A slow
follower never misses a wake-up; it reads more next time. A follower ends with `Ok(None)` after it returned every
record visible before a `close`, while another handle is alive. When every handle is gone, including through `close`
on the last one, a follower ends at once: the records it had not read stay on disk for a reader after reopen.
Followers never keep the journal alive. After a failure, a follower returns every visible record, then
`Err(Failed)`. A follower whose cursor a trim passed gets `Err(Trimmed)`.

### Blocking and async

`open`, `read`, `latest`, `prepare`, `trim_before`, `trim_older_than`, `inspect` and `Follower::read_batch` block on
file I/O; tokio callers wrap them in `spawn_blocking`. `append`, `append_observed`, `append_durable`, `wait_durable`,
`visible_after` and `close` are async and use `tokio::sync` only, so they work under any executor. `durable`,
`visible` and `info` read no file. `Follower::next_batch` runs its reads under `tokio::task::spawn_blocking` (default
feature `tokio-rt`). The crate starts no runtime and never fsyncs on an async worker.

The tokio requirement in `Cargo.toml` (`1.28`) is a lower bound, not a pin. It is the lowest release with which the
crate builds without warnings and passes its tests; `scripts/tokio-floor.sh` found it, and CI checks it on every pull
request. Your lock file decides the tokio in use, and your own audit runs on that lock file. An advisory raises the
floor only if it affects an API the crate calls: `sync::{Semaphore, watch, oneshot}` and, under `tokio-rt`,
`task::spawn_blocking`.

### Filesystems

Linux only. Static musl builds for x86-64 and aarch64 are tested in CI. `info().fs_type` and `info().fs_class` report
the filesystem holding the journal.

- ext4 and XFS: qualified in a QEMU guest for 0.1, and again for 0.2. Replay of a block log to every flush point,
  whole-VM kills and process kills all passed (`docs/results/phase1-durable-log.md`, `qualify/README.md`). The
  replay of the 0.2 paths (clean opens, trims) is `qualify/replay-v02.sh`: every flush point passed on ext4 and XFS
  for 0.2 (`docs/results/phase2-durable-log.md`).
- Docker overlayfs: process kills, the real-storage tests and copy-up passed in a QEMU guest for 0.1. Power loss is
  inferred from the ext4 or XFS below it. In the same guest, append and barrier latency on overlayfs were close to
  the ext4 below it, quiet and under fsync load (measured for 0.2).
- btrfs with copy-on-write on (its default): every overwrite of the zeros allocates new blocks. So the pre-fill buys
  nothing, and appends can stall as with a growing file under load (inferred; in a quiet guest neither the pre-fill
  nor `+C` changed append p99). A nearly full filesystem can return `ENOSPC` to an append, which fails the journal
  until reopen (measured in a guest probe). The power-loss replay passed for 0.2 with and without `+C` (measured).
  Advice: before the first open, create the journal directory and run `chattr +C` on it while it is empty; files
  created in it then overwrite in place. What `+C` costs: btrfs keeps no data checksums for those files (the
  journal's own CRC-32C per frame detects damage but cannot repair it from a mirror), compression is off for them,
  and after each snapshot of the directory every block is copied once when it is next written. The journal does not
  set the flag itself.
- ZFS, bcachefs and other always-copy-on-write filesystems: not qualified. Expect the behavior of a growing file.
- NFS, SMB and other network or host-shared filesystems (9p, virtiofs, FUSE, cluster filesystems; also the shared
  folders of some container and VM setups): `open` refuses them with `Error::UnsupportedFilesystem`.
  `Options::allow_network_fs` opens anyway, without any guarantee. A filesystem the crate does not know opens as
  `FsClass::Unknown`.
- tmpfs: restart-only storage. Records survive a process restart, not a reboot.

### Memory and disk

Memory is about `queue_bytes + 2 * max(max_batch_bytes, max_record)`, plus about 8 KiB per cached segment index
(`index_cache_segments`, at 32 MiB segments), 40 bytes per main segment kept and 16 bytes per generation, plus the
caller's read limits. That is about 65 MiB at the defaults while a 16 MiB record is in flight, and a few MiB with
small records. Lower `max_record` and `queue_bytes` on small machines.

Disk: a new journal holds one 1 MiB short segment, then `spare_segments` full-size spares once they are filled, and
one reap spare when `reap_ttl` is set: 33 MiB at the defaults, 34 MiB with a TTL. After the first rollover it holds
`(1 + spare_segments) x segment_size` beyond its history, plus the reap segments in use. The next section says why.

## Why segments are filled with zeros

An append that makes a file grow, or that changes which blocks the file owns, makes the next sync wait for a
filesystem journal commit, and appends stall behind it. An append into blocks that were already written and synced
does not. Phase 0 measured this under heavy CPU and fsync load (`docs/results/phase0-write-speed.md`): append p99
51-104 ms with a growing file or an `fallocate` reservation, and 1.5-1.9 ms with a pre-filled file, the same as not
syncing at all.

So the journal fills each segment with zeros and syncs it before use, in the background. A tail of zeros in a
segment file is normal. What it costs, and when each cost is paid:

| Cost | Size | Paid when |
|---|---|---|
| Disk, new journal | 1 MiB + `spare_segments x segment_size` (+ `reap_segment_size` with a TTL): 33-34 MiB at the defaults | The short segment at the first open; the spares in the background after it (in `open` with `Prefill::OnOpen`, in `prepare()` with `Explicit`) |
| Disk, steady state | `(1 + spare_segments) x segment_size` beyond the records kept, plus reap segments in use | From the first rollover on |
| Write volume | Every byte is written twice: zeros, then data | The zeros in the background (or where the consumer chose); the data at append |
| Open time, clean | One write of at most a few KiB and one `fdatasync`, after a read of at most 1 MiB | Every open after a clean stop |
| Open time, after a crash | The data that was unsynced at the crash, and zeros over the rest of the active segment: up to one segment | Only the first open after an unclean stop |
| Rollover | Nothing on the append path when a spare is ready; a wait of one fill when it is not | When a segment is full; `Info::spare_waits` counts the waits |

On a copy-on-write filesystem the pre-fill does not help (see Filesystems). Measured open times, 32 MiB
segments, quiet and under heavy CPU and fsync load: a clean open 7 ms and 0.17 s; a new journal 18 ms and 0.35 s; a
crash open 65 ms and 0.8 s, which writes about one segment (`docs/results/phase2-durable-log.md`).

### When the zeros are written: `Options::prefill`

- `Prefill::Background` (the default): a background thread fills spares whenever fewer than `spare_segments` are
  ready, after open and after each rollover. `open` does not wait for it.
- `Prefill::OnOpen`: as `Background`, and `open` returns only once the spares are ready. Use it to pay the fill
  before taking traffic. On a full disk `open` returns `NoSpace`.
- `Prefill::Explicit`: spares are filled only by `Journal::prepare()`, or when an append needs a new segment and none
  is ready; that append then waits for one fill.

`prepare()` fills the spares now and returns once they are ready, in every mode; it returns at once when they are.
It blocks, returns `NoSpace` on a full disk, and `Closed` or `Failed` as appends do.

A new journal starts in a 1 MiB short segment, so its first open writes 1 MiB of zeros, not a whole segment. The
writer moves into a full-size spare once that segment is full. A record larger than the short segment moves on at
once.

`info()` reports, all since this open and without I/O:

| Field | Meaning |
|---|---|
| `generation` | The current generation: the one this open started, or after a clean open the one that continues |
| `opened_clean` | Whether this open was a clean open |
| `fs_type`, `fs_class` | The filesystem type name, and its class: `Qualified`, `CopyOnWrite`, `Network`, `MemoryOnly`, `Unknown` |
| `main_spares_ready`, `reap_spare_ready` | Spares ready now |
| `spare_waits`, `spare_wait_time` | Times the writer waited for a spare, and for how long in total |
| `syncs`, `sync_time_total`, `sync_time_max` | Sync passes that synced a file, and their duration |
| `certifies`, `exposure_total`, `exposure_max` | Passes that certified new records, and how long their oldest record was visible but not durable |
| `appends`, `skipped_checkpoints` | Append requests the writer finished; `Checkpoint` frames skipped for lack of room |
| `first_kept` | The trim floor, `None` if nothing was ever trimmed |

## How to choose `segment_size`

- **Largest record.** `max_record` must be at most half of `segment_size`. The largest record you will ever write sets
  the floor: records up to 2 MiB allow 4 MiB segments. The default pair is 16 MiB and 32 MiB.
- **Disk before the first record:** 1 MiB + `spare_segments x segment_size` (+ the reap spare). Steady state:
  `(1 + spare_segments) x segment_size` beyond the history.
- **Open time** does not depend on `segment_size` after a clean stop. After an unclean stop the open zeros up to one
  segment. With `Prefill::OnOpen`, `open` also fills the spares.
- **Rollover rate:** one per `segment_size` of appended frames. Each rollover makes the preparer write one segment of
  zeros in the background.
- **When an append waits for a spare:** only when it needs a new segment and none is ready. That happens with
  sustained appends faster than the disk fills zeros, with a burst larger than the spares ready, or with
  `Prefill::Explicit` and no `prepare()` call. Raise `spare_segments` for bursts. The fill rate was measured at
  about 290 MiB/s on a quiet disk and 27 MiB/s under heavy fsync load (32 MiB segments; less at 4 MiB). Right after a
  new open, the first rollover out of the 1 MiB short segment can wait for the first spare: tens of ms on a quiet
  disk, about a second in a guest under heavy fsync load (`docs/results/phase2-durable-log.md`).
- **Retention grain:** the trim calls drop whole segments, never the active one. Choose a segment small enough that it
  fills within the retention period you want.
- **History cost:** 40 bytes of memory and one 64-byte header read at open per segment kept.

Two worked examples. Sizes come from the formulas above, which match the measured sizes at one spare and
both segment sizes. The rollover rates depend on the workload and are inferred.

| | A small service that opens the journal at every process start | A high-throughput service that stays up |
|---|---|---|
| Records | a few KiB at most, a few hundred KiB now and then; tens per second in bursts | up to 16 MiB; many MiB per second |
| `segment_size` / `max_record` | 4 MiB / 1 MiB | 32 MiB / 16 MiB (defaults), or larger segments |
| `spare_segments`, `prefill` | 1, `Background` | 2, `Background`; or `OnOpen` to pay the fill before taking traffic |
| Disk, new journal | 5 MiB (6 with a TTL) | 65 MiB (66 with a TTL) |
| Disk beyond history, steady | 8 MiB | 96 MiB |
| Clean open | a few KiB written, one sync | the same |
| Rollover | every 4 MiB of appends: hours or days at this rate (inferred); the fill is 4 MiB in the background | every 32 MiB; a burst of up to 64 MiB beyond the active segment finds a spare ready |
| Retention grain | 4 MiB of history | 32 MiB of history |

## Design

The design, with its review log, is `docs/superpowers/specs/2026-12-05-durable-log-design.md` in the repository.
The measurements for 0.2 (open time, sync timing and the power-loss window, latency, fill rate, idle writes,
filesystems) are in `docs/results/phase2-durable-log.md`, with their commands and raw data.

