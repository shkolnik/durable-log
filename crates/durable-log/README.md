# durable-log

An embedded, single-process, append-only journal for Rust on Linux. Records are opaque bytes. Appends are fast
because they never wait for an fsync: a background thread syncs, and the few records that must survive a power loss
wait on a cheap per-record barrier.

License: MIT OR Apache-2.0.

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

## The contract

### Visibility

`append` returns once the record is written to OS buffers. From then on every reader sees it, in position order: no
reader sees a record before the ones appended ahead of it (reaped records excepted). A record that is visible
survives a crash of the writing process. It does not yet survive a power loss.

Cancelling an `append` future while it waits for queue space leaves no trace. Once the record is accepted, the journal
writes it even if the future is dropped. A refused append (too large, closed, journal already failed, disk full,
observer panic) takes no position and runs no observer. An append whose own write fails returns `Error::Failed`
after its observer ran with its position: treat a position an observer saw as acknowledged only once `append`
returns `Ok`.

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
can take hundreds of milliseconds. Under such load, the Phase 0 benchmark (a prototype of this design) measured a
window of 0.4-0.7 s with a 100 ms interval. Both `sync_interval` (10 ms to 5 s) and `sync_trigger_bytes` are
options. Use the barrier for records that must survive.

### Positions and generations

A `Position` is a pair (generation, sequence number). Positions sort in append order, also across generations.

- Every open starts a new, higher generation (`info().generation`). Within a generation, positions are dense and
  strictly increasing.
- A power loss can take an unsynced tail. The next open then continues the sequence numbers after the last record
  that survived, in its new generation. A sequence number can repeat, but a `Position` value is never reused.
- A consumer detects a reset by the generation: positions it gets after an open carry a higher generation than the
  ones it stored before.
- A stored position from an earlier generation still works with `read` and `wait_durable` if its record survived. If
  it was lost, they return `Error::PositionLost`, which names the last position that generation kept. A position this
  journal never issued is `Error::UnknownPosition`.
- There is no way to build a position from a number. Store `encode()` (17 bytes; byte order equals `Ord` order) or
  the `Display` form (`g8.103`), and read it back with `Position::decode` or `FromStr`. The `serde` feature uses the
  same forms.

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
  `max(system clock, last reading + monotonic time since then)`. The last reading is stored on disk.
  - While the journal runs, a clock stepping back never makes an expired record readable again.
  - Across a clean `close`, no expired record becomes readable again and none expires early.
  - Across a crash, if the system clock at the next open is behind the time of the crash, a record that expired
    shortly before the crash can be readable again: less than about `reap_interval` before it, plus the lag of the
    last clock reading (one slow fsync). It is hidden again at most that long after the open. Such an open may also
    move journal time ahead by up to `reap_interval`, so records may expire that much early.
  - A clock that jumps far forward and is then corrected does not stop expiry. Records appended before the jump
    expire early.

### Crash recovery and failing loud

`open` recovers to a consistent prefix of the append order: no holes, no torn records. A torn tail above the last
position certified durable is cut. Damage at or below it is `Error::Corrupt`, never an empty result or a silent cut.
Reads that meet damaged history also return `Corrupt`. Open time grows with the data that was unsynced at the crash,
not with history. `inspect(dir)` reports a journal's state without a lock and never repairs anything; it is also
shipped as `examples/inspect.rs`.

### Sticky failure

The first write error, short write, failed fsync or panic of an internal thread fails the journal (a failed
recovery step fails `open` instead):

- Every queued append and every waiting barrier returns `Error::Failed(cause)`; new appends and barriers fail at once.
- `durable()` never advances again, even if a later sync succeeds.
- Reads keep serving what is visible. Physical reaping stops until the next open.
- `close` returns the cause. Reopen to recover; recovery rewrites and syncs what it keeps above the certified
  position, so a restart after a failed sync cannot certify data that never reached the disk.

A full disk is not a failure. Appends that need a new segment get `Error::NoSpace`, and the journal accepts them
again once space returns.

### Close, drop and the lock

`open` takes an exclusive lock on `<dir>/LOCK`. A second open, in this process or another, gets `Error::Locked`.

`close().await` stops new appends (`Closed`), writes every accepted append, runs a final sync, stops the threads,
releases the lock and returns the first error, if any. It does not wait for readers or followers.

Dropping the last handle without `close` does not block. The threads then do the same work on their own: drain,
sync, exit. The lock stays held until the last thread exits, so an immediate reopen, even in the same process, can get
`Locked`. A drop reports no error, and a process that exits right after it can lose the queued appends whose callers
had already given up. Use `close`.

### Followers

`follow(start)` returns a `Follower`; `next_batch().await` returns the next records and waits when caught up. A slow
follower never misses a wake-up; it reads more next time. A follower ends with `Ok(None)` after it returned every
record visible before a `close`, while another handle is alive. When every handle is gone, including through `close`
on the last one, a follower ends at once: the records it had not read stay on disk for a reader after reopen.
Followers never keep the journal alive. After a failure, a follower returns every visible record, then
`Err(Failed)`.

### Blocking and async

`open`, `read`, `latest`, `inspect` and `Follower::read_batch` block on file I/O; tokio callers wrap them in
`spawn_blocking`. `append`, `append_observed`, `append_durable`, `wait_durable` and `close` are async and use
`tokio::sync` only, so they work under any executor. `Follower::next_batch` runs its reads under
`tokio::task::spawn_blocking` (default feature `tokio-rt`). The crate starts no runtime and never fsyncs on an async
worker.

### Filesystems

Linux only. Static musl builds for x86-64 and aarch64 are tested in CI.

- ext4 and XFS: qualified in a QEMU guest. Replay of a block log to every flush point, whole-VM kills and process
  kills all passed.
- Docker overlayfs: process kills, the real-storage tests and copy-up passed in a QEMU guest. Power loss is inferred
  from the ext4 or XFS below it. See `docs/results/phase1-durable-log.md` and `qualify/README.md`.
- tmpfs: restart-only storage. Records survive a process restart, not a reboot.
- Copy-on-write or compressing filesystems (btrfs, ZFS): not qualified. They can return `ENOSPC` on the append path,
  which fails the journal.

`info().fs_type` reports the filesystem holding the journal.

### Memory and disk

Memory is about `queue_bytes + 2 * max(max_batch_bytes, max_record)`, plus about 8 KiB per cached segment index
(`index_cache_segments`), 32 bytes per segment and 16 bytes per open ever made, plus the caller's read limits. That is
about 65 MiB at the defaults while a 16 MiB record is in flight, and a few MiB with small records. Lower `max_record`
and `queue_bytes` on small machines. An empty journal uses two 32 MiB main segments on disk, plus one 1 MiB reap segment
when `reap_ttl` is set. Segments are filled with zeros before use, so every byte is written twice.

## Design

The design, with its review log, is `docs/superpowers/specs/2026-12-05-durable-log-design.md` in the repository.
