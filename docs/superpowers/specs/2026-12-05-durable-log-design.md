# durable-log: design

Status: revision 4, after three adversarial reviews, a builder check and a plan review (section 19). Date:
2026-12-05. Inputs: `CLAUDE.md`, `docs/requirements.md`, `docs/results/phase0-write-speed.md`, and a reading of the
source of `seglog` / tephra, `wal-db` and fjall's journal (section 18).

## 1. Intent

An embedded, single-process, append-only journal for Rust. Records become visible to readers as soon as they are in
OS buffers; a background thread syncs them and publishes how far the journal is durable. A few records per user action
must survive power loss before the caller replies; they wait on a cheap per-record barrier. Some records hold secrets
and must disappear after a time-to-live ("reapable"). After any crash the journal reopens quickly to a consistent
prefix, and it fails loud on damage at or below what it had certified durable.

Why: the first consumer's journal makes every record wait for its own fsync. Under disk load that costs hundreds of ms
per record and seconds per user action (Phase 0: redb with one fsync per append, p99 0.9-1.5 s per record under CPU +
fsync load). A log that syncs in the background and writes into pre-filled segments measured p99 1.5-1.9 ms in the
same conditions.

The crate stays general: opaque byte records, no consumer types.

## 2. Goals, non-goals, anti-goals

Goals: every MUST in `docs/requirements.md`, and the SHOULDs except where section 15 says otherwise.

Non-goals (version 1):
- Readers in other processes. One process owns the journal; others may only run the read-only inspector on a stopped
  journal.
- Deleting durable (non-reapable) records by age or size. The format leaves room for it (section 5.7).
- Encryption. The format reserves a codec field per frame (section 5.2).
- Replication, compaction, rewriting records, migration from other stores, Windows and macOS.
- Copy-on-write or compressing filesystems (btrfs, ZFS, compressed f2fs). They work, but the pre-fill gives no benefit
  there and `ENOSPC` can reach the append path (section 6.3).

Anti-goals (a failure even if it works):
- An append that waits on an fsync it did not ask for. The only waits are: the caller's own barrier, the optional
  unsynced-bytes cap (section 6.4, off by default), byte admission (section 6.1) and a preparer that fell behind
  (section 6.3, counted).
- A silent truncation or skip of anything at or below the certified position.
- Certifying as durable anything that no sync of this generation, an earlier one or recovery has synced.
- An inspector or a read that changes files.
- Reusing a `Position` for a different record.

## 3. Decisions already made

| # | Decision | Source |
|---|---|---|
| D1 | Build or not: open. This spec proceeds as if building; implementation waits for the owner. | Owner, 2026-12-05: "please continue through spec review cycles as if we are proceeding with our own library. Just pause before starting to build." |
| D2 | Positions carry a generation number; the type system enforces it. | Owner, 2026-12-05: "a generation number or other offset jump after restart is acceptable." Then, on the two options: "I prefer B2 ... Let the typing system do the work for you." |
| D3 | Sync interval configurable, default 100 ms; window stated as best effort. | Owner, 2026-12-05: "100ms power loss window is acceptable (up to 500ms), but presumably this should be configurable". Phase 0 measured 0.4-0.7 s under heavy fsync load. |
| D4 | Physical-deletion bound for reapable records is a target, not a hard guarantee. | Owner, 2026-12-05: "Flexible, can relax if it becomes an issue". |
| D5 | Reapable bodies live in separate side segments; the main log is the only authority (approach A1). | Owner, 2026-12-05: "I approve decision A1." |
| D6 | Appends never change file size or allocation: they write into segments filled with zeros and synced in advance. | Phase 0: a growing file stalls appends while it syncs (p99 51-104 ms); a pre-filled one does not (p99 1.5-1.9 ms, the no-sync floor). Measured, independently re-run. |

## 4. Approaches considered

### 4.1 Reapable records

- **A1, chosen: authoritative main log + reap side segments.** The main log holds every record or a reference to a
  reapable body stored in a time-bucketed side segment. Bodies are synced before the main-log reference. Before a side
  segment is deleted, the main log durably records that it was reaped. One commit boundary (the main log), plain bytes
  on disk (tests can grep them), no new dependency. Cost: ordered syncs across two kinds of file, orphan bodies,
  pinned side segments for readers. Estimated size (inferred, not measured): about 500-700 production and 800-1,100
  test lines for reap segments, the reaper and their recovery rules.
- A2: one log, reapable records encrypted with expiring keys. One file to recover, a start on encrypt-every-record.
  Cost: a crypto dependency, a key file with its own atomic-update protocol, nonce design, raw-byte greps stop
  working. Estimated size (inferred): about 400-600 production and 700-1,000 test lines, plus the AEAD dependency
  and a key-file crash protocol of its own. Not chosen: similar size, and it gives up plain bytes on disk.
- Rejected: reapable records inline in the main log with no physical deletion. Secrets would stay on disk as long as
  the history.

### 4.2 Positions across crashes

- **B2, chosen: `Position = (generation, seq)`.** Every open starts a new generation. Sequence numbers are dense over
  the records that survive; after a crash that lost an unsynced tail, the new generation reissues those sequence
  numbers, but with a new generation, so no `Position` value is ever reused.
- B1: plain u64 that jumps forward after a crash, with a bound on how far the writer may run ahead of the certified
  position. Not chosen: the owner prefers an explicit generation and type enforcement.

### 4.3 Segment files

- **Chosen: fixed-size segments, filled with zeros and synced by a background preparer** under a temporary name, then
  renamed into place (D6). Costs extra disk writes (zeros, then data) and makes zero-filled tails normal, which the
  frame format must handle (section 5.2).
- Rejected: growing files (`O_APPEND`) and `fallocate` reservations; both stalled appends during syncs in Phase 0.

## 5. On-disk format

### 5.1 Directory layout

```
<dir>/LOCK                    exclusive advisory lock (std File::try_lock), held for the journal's lifetime
<dir>/generations             header (salt) + append-only table of generation starts (section 5.6)
<dir>/main/<id:020>.seg       main segments, id = 1, 2, 3, ... with no gaps
<dir>/reap/<id:020>.seg       reap side segments, ids increasing, never reused
<dir>/{main,reap}/*.seg.tmp   a spare being prepared; deleted at open
```

All integers are little-endian on disk (the encoded `Position`, section 11, is big-endian so it sorts). Checksums are
CRC-32C (Castagnoli), seeded with the journal's salt: a random u64 made when the journal is created, stored in the
`generations` header and in every segment header. A payload that happens to contain frame-shaped bytes therefore
cannot pass as a frame.

### 5.2 Segments and frames

Main segments have a fixed size (`segment_size`, default 32 MiB). Reap segments are small (`reap_segment_size`,
default 1 MiB), except dedicated large-body segments (section 9). Each file starts with a 64-byte header, then frames,
then zeros.

Segment header: `magic "DLOGSEG\0" (8) | format version u16 | kind u8 (1 main, 2 reap) | reserved u8 | segment id u64
| salt u64 | activation: generation u64, first seq u64, activated-at unix nanos i64, expires-at unix nanos i64 (reap
only) | reserved | crc32c u32 over the header`. The preparer writes the header with the activation fields zero
("spare"). The writer fills them when it starts using the segment: an in-place write inside the pre-filled file, not a
size change.

Main frame: `magic u16 (0xD1A6, non-zero) | kind u8 | codec u8 (0 = plain; reserved for encryption) | payload length
u32 | generation u64 | seq u64 | crc32c u32 over header and payload | payload` (28-byte header). Frames start on
8-byte boundaries. Kinds:

| Kind | Payload | Has a seq |
|---|---|---|
| `Record` | the record bytes | yes |
| `ReapRef` | reap segment id u64, offset u64, body length u32, expiry unix nanos i64 | yes |
| `Checkpoint` | certified position (generation, seq), its main segment id and end offset; `reaped_through`; `next_reap_id`; journal clock reading (section 9) | no |
| `Reaped` | reap segments with id <= N are intentionally deleted; journal clock reading | no |
| `GenerationStart` | generation, first seq, last surviving position of the previous generation, plus the same state fields as `Checkpoint` | no |

Reap frame (body): `magic u16 (0xD1A7) | reserved u16 | length u32 | generation u64 | seq u64 | crc32c u32 | body`.
It carries the position, which recovery and reads check against the `ReapRef`. The `ReapRef` carries no checksum of
the body: an unkeyed CRC of a short secret would outlive the secret in the main log.

Rules:
- Zeros never parse as a frame (non-zero magic). Zeros where a frame could start mean "end of written data", and are
  accepted as such only where sections 8 and 10 say. Every byte after the last frame of a segment is zero: the
  preparer fills with zeros, and recovery zeroes whatever a torn tail left behind (section 8, step 6).
- Each main segment keeps room at its end for one `Checkpoint` and one `Reaped` frame that only internal frames may
  use, so the journal can still certify and reap when the segment is full and no spare can be made.
- Lengths are checked before any allocation: against `max_record` and against the bytes left in the segment.
- A frame never spans segments. `max_record <= segment_size / 2` (default 16 MiB, requirement 7). When the current
  segment cannot hold the next frame, the writer moves to the next segment; the rest of the old one stays zero.
- The first frame of every activated main segment is a `Checkpoint` carrying the latest certified state. It bounds
  how far back recovery must look (section 8).
- An unknown format version or frame kind is `UnsupportedFormat`, never a torn tail.
- Seq-less frames carry seq 0, except the `Checkpoint` that `close` writes last: it carries seq 1, the close mark
  (section 9). A reader that does not know the mark sees an ordinary `Checkpoint`, and a journal written without it
  reads as one that crashed, so the mark needs no new format version.

### 5.3 Ordering of writes within a record

- Durable record: one `Record` frame in the main segment.
- Reapable record: the body frame in the current reap segment first, then the `ReapRef` in the main segment. The
  sync thread syncs reap segments before main segments (section 6.4), so a durable `ReapRef` has a durable body. A
  body without a `ReapRef` (crash between the two) is an orphan; nothing references it and it disappears with its
  reap segment.

### 5.4 The certified position

After each sync that made new records durable, the sync thread asks the writer to append a `Checkpoint` recording
what that sync made durable. A `Checkpoint` that exists on disk with a valid CRC tells the truth even if the
`Checkpoint` itself was never synced: it is written only after its sync returned successfully, and a later failed
sync cannot undo that sync (it can only stop later checkpoints, section 7).

The certified position is the highest position named by any valid `Checkpoint` (or `GenerationStart`) recovery finds.
It is what lets recovery tell a torn tail (above it) from corruption (at or below it), which none of the three
prior-art crates can do.

Idle: the sync thread tracks unsynced data by byte offset per file (section 6.4), so a `Checkpoint` or `Reaped`
frame is synced like any other write. After writing an internal frame the writer kicks the sync thread, so it is
synced at once rather than at the next tick. A sync woken only by that kick just runs `fdatasync`: it asks for no new
`Checkpoint` and publishes nothing, even if new records arrived meanwhile. Only a certify reason (a timer tick, a
waiting barrier, the size trigger or the final pass at close) makes a sync capture, ask for a `Checkpoint` and publish,
so syncs do not chain under steady appends. That costs one extra `fdatasync` per certifying sync, and nothing is
written while idle.

The fail-loud limit: records become durable at a sync but are certified on disk only when the `Checkpoint` written
after that sync is itself synced, one `fdatasync` later. Damage confined to those records before then reads as a torn
tail. The writer appends the `Checkpoint` and acknowledges it before barriers are released (section 6.4).

When a main segment is full, internal frames use its reserved room (section 5.2). If even that is used up and no
spare can be made (a full disk): a `Checkpoint` is skipped and `durable` is still published (certification lags and a
counter in `Journal::info()` records it); a `Reaped` frame is deferred to the reaper's next pass; `close` returns
success without its final `Checkpoint`.

### 5.5 Generations

- Every successful open starts generation `g = max(last table entry, highest generation in any frame or segment
  header recovery read) + 1`. The first open makes generation 1.
- At open, after recovery, the journal appends `{generation, first seq, crc}` to `<dir>/generations` and fsyncs it,
  then writes a `GenerationStart` frame and syncs it, before `open` returns. Open may fsync; appends do not.
- A crash between the two leaves a table entry with no `GenerationStart`; the next open simply starts a higher
  generation. A `GenerationStart` with no table entry cannot happen (the table is synced first).
- Sequence numbers continue from the last surviving record + 1. If the crash lost records `seq 101..105` of
  generation 7, generation 8 starts at seq 101. `(7, 103)` is then a lost position; `(8, 103)` is a new record.
- A table entry with a bad CRC is accepted as torn only if it is the last entry; the new entry is written over it
  (entries have a fixed size, so no truncate is needed), so it never stops being last. Any other damage is
  `Corrupt`. The inspector also cross-checks the table against the `GenerationStart` frames it reads; recovery does
  not need to.
- The table costs 32 bytes per open on disk and 16 bytes per open in memory (one open per day for ten years: about
  60 KB). It is loaded at open. A crash loop adds one entry per attempt; that growth is unbounded but small.

### 5.6 The `generations` file

`header: magic "DLOGGEN\0" | version u16 | salt u64 | crc` then entries. Created, with `main/` and `reap/`, the first
time a journal is opened in an empty directory: files written, fsynced, directory fsynced. An existing `main/` with
activated segments and no `generations` file is `Corrupt`.

### 5.7 Room for later

- `codec` per frame for encryption (requirement 30). A nonce derived from `(generation, seq)` is unique because a
  `Position` is never reused.
- Deleting durable history: a future `Truncated{through main segment id}` frame, same pattern as `Reaped`.

## 6. Write path

### 6.1 Admission and cancellation

- `append` is an async function. It first waits for byte admission: a byte-bounded queue (`queue_bytes`, default
  32 MiB, at least `max_record` + 64). Cancelling while waiting for admission leaves no trace.
- Once admitted, the request is accepted: the writer will finish it even if the caller's future is dropped
  (requirement 23). The result is then discarded.
- Refusals before acceptance consume no position and run no observer: record larger than `max_record`, journal
  closed, journal failed, reapable record when no TTL is configured, and `NoSpace` while the journal's `full` flag
  for the kind it needs is set (section 6.3).
- A reapable record too large for a standard reap segment waits, before acceptance, for its dedicated segment to be
  prepared (section 9), so it never holds up the appends queued behind it. That wait ends with `NoSpace` if the
  preparer reports the disk full, and with `Closed` or `Failed` if the journal closes or fails. If the caller cancels
  first, the dedicated segment is deleted.
- Internal frames (`Checkpoint`, `Reaped`) bypass admission: they go to the writer in a priority slot that holds at
  most one pending request of each kind, served before the next batch. The writer replies with the frame's segment
  id and end offset (or "no room", section 5.4), so the requester can wait for exactly that offset to be synced.

### 6.2 Writer thread

One OS thread owns the current main and reap segments. For each batch taken from the queue (up to `max_batch_bytes`,
default 1 MiB, or until the queue is empty), for each request in order:

1. Make sure every frame of the request fits: the body in the current reap segment (for a reapable record, also
   `expiry <= expires-at` of that segment, section 9) and the `Record` or `ReapRef` in the main segment. Any segment
   that cannot hold its frame is replaced by a spare first (section 6.3); before waiting for a spare, the writer
   writes out the batch so far, and while it waits it keeps serving the priority slot (internal frames use the
   reserved room), so barriers on records already synced are not held up by a spare's fill. If the preparer reports
   the disk full, the writer sets the `full` flag for that kind (main or reap) and completes this request and every
   request already accepted behind it with `NoSpace`, with no position consumed and no observer run; new appends
   needing that kind are refused at admission until a spare of that kind is ready. The journal stays open.
2. Assign the next `seq` in the current generation.
3. Run the caller's observer, if any, with the assigned `Position` (requirement 5). It runs on the writer thread, so
   it must be quick and must not block. If it panics, the panic is caught, the request is refused and the seq is not
   consumed (nothing is written yet).
4. Encode the frame(s) into the batch buffers (one per segment file touched).

Then it writes each buffer with one positional write (`pwrite`) per file, reap buffers before the main buffer, and
only after every write in the batch returned in full:

5. Publish the new visible state: last seq, and the main segment and byte offset where the visible frames end.
6. Reply to each caller with its `Position`.

A short write or any write error makes the journal failed (section 7). The observers in that batch have then run for
records that were never acknowledged; some of those frames may still reach disk and reappear after reopen. They are
"in flight": callers were told the append failed, so they treat them as either present or absent. No fsync ever runs
on this thread.

### 6.3 Segment preparation and rollover

- A preparer thread keeps `spare_segments` (default 1) spares ready in each of `main/` and `reap/`. For each: create
  `<id>.seg.tmp`, write the header and zeros up to the segment size in 1 MiB chunks with an `fdatasync` every 8 MiB
  (so the fill never builds a large dirty backlog that throttles the writer), `fdatasync`, rename to `<id>.seg`,
  fsync the directory. Only then is it eligible.
- Rollover: the writer takes the next spare, writes the activation fields into its header, writes the opening
  `Checkpoint` (section 5.2), and continues. No file creation, size change or directory fsync on the append path.
- If no spare is ready, the writer waits for one. This is the one case where an append waits on disk work it did not
  ask for; it is counted in metrics. [Builder: measure the preparer's effect on append latency under the Phase 0
  loads, since Phase 0 pre-filled before the run.]
- `ENOSPC` in the preparer is not a failure: the half-written `.tmp` is deleted and the preparer retries with backoff.
  It reports "disk full" (distinct from "not ready yet") so the writer can set the `full` flag of that kind when it
  needs that spare (step 1 of section 6.2); the flag clears when a spare of the same kind is ready again (a ready
  reap spare never clears a main shortage).
- On a copy-on-write or compressing filesystem, overwriting zeros allocates, so writes into a spare can fail with
  `ENOSPC`; that is a write failure (section 7). Open reports the filesystem type (read from `/proc/self/mountinfo`)
  in `Journal::info()`; the documentation lists the qualified ones.

### 6.4 Sync thread and the barrier

- Ticks on a fixed-rate schedule every `sync_interval` (default 100 ms; allowed 10 ms to 5 s). A slow sync does not
  push later ticks back; missed ticks are skipped. Two things wake it early without moving the schedule: a waiting
  barrier or internal waiter, and unsynced bytes reaching `sync_trigger_bytes` (default 10 MiB, owner decision;
  section 3 of the review log). Appends never wait for either.
- The writer records, per file, the byte offset written so far; the sync thread records the offset synced so far.
  A file is dirty when the first is ahead of the second. On a tick, if any file is dirty:
  1. Capture, under the writer's bookkeeping lock (held for microseconds, never across I/O): the visible position
     `P`, and every dirty file with its written offset.
  2. `fdatasync` every captured reap segment, then every captured main segment, and record the synced offsets.
  3. If `P` is above `durable`: ask the writer to append a `Checkpoint` for it and wait for the writer's reply
     (section 6.1), then publish `durable = P` on a watch channel (barriers waiting for `<= P` complete). Internal
     waiters (the reaper waiting for its `Reaped` frame) wait for a synced offset, not a position.
- Step 3 runs only for a certify reason: a tick, a waiting barrier, the size trigger, the final pass at close, or the
  reaper asking for a fresh clock reading (section 9; that `Checkpoint` is written even when `P` is not above
  `durable`, and so is the close-marked one of the final pass). A wake at or past the tick's deadline counts as the
  tick, even if a pending kick ended the wait. A wake by the writer's kick after an internal frame, alone, runs
  steps 1 and 2 only (section 5.4).
- `wait_durable(position)` (the barrier) returns once `durable >= position`, or an error if the journal failed. A
  position from an earlier generation that survived recovery is already durable; a lost one returns `PositionLost`.
  `append_durable(record)` is `append` then `wait_durable`.
- With the size trigger, a power loss takes at most about one `fdatasync` duration of appends plus
  `sync_trigger_bytes` on a healthy disk; on a disk whose single fsync takes seconds, more (best effort, D3). There
  is no cap that makes appends wait: the owner chose a trigger, as log systems commonly pair a size trigger with a
  timer.

## 7. Failure handling (sticky)

The journal has one state cell: `Open`, `Closing`, `Closed` or `Failed(cause)`. `Failed` is set by the first of: a
failed or short write by the writer, a failed `fdatasync` or directory fsync by the sync thread, the reaper or
recovery, a failed header activation, a failed step of the `Reaped` sequence, a panic or unexpected exit of any
internal thread (each runs under a guard that sets `Failed` on unwind or return), or a reply channel lost inside the
journal.
Preparer `ENOSPC` is not in this list (section 6.3).

When `Failed` is set:
- Every queued request and every waiting barrier completes with `Error::Failed(cause)`. New appends and barriers
  fail at once. No waiter can hang: every wait is on a channel or watch that the guard closes or sets.
- `durable` never advances again, even if a later fsync would succeed (a failed fsync may have dropped pages that a
  retry would wrongly certify).
- Reads keep serving what is visible, so a consumer can still read its history; they never claim it is durable.
  Logical expiry of reapable records still applies to reads. Physical reaping stops (it needs a durable `Reaped`
  frame) and resumes at the next open.
- `close` returns the cause. Recovery requires a reopen, which re-derives everything from disk. After a failed
  `fdatasync`, Linux may leave the unwritten pages clean and readable in the cache, and a later sync reports success
  without writing them. Recovery therefore rewrites what it accepts above the certified position before syncing it
  (section 8, step 7), so a supervisor restart after a sync failure cannot certify data that never reached disk.

## 8. Recovery and open

Open reads the frames written since the last certified position, so its time is proportional to the data unsynced at
the crash (roughly bounded by `sync_trigger_bytes` plus one fsync's worth of appends), not to history
(requirement 13). It also reads every main segment's 64-byte header to build the catalog: 3,200 small reads for
100 GiB of history. Step 6 also writes zeros over the rest of E's segment on every open, so each open writes and
syncs up to one segment (32 MiB by default; less the further E lies into its segment). Step 7 rewrites any segment
before E's in the range to its end, so when E has crossed into a later segment an open writes up to one more.
Step 8 reads the older history once more only when a damaged reap header needs it (rare).

1. Take `LOCK` with `try_lock` (fail `Locked` at once) before reading or changing anything. Keep the handle until
   the journal is fully shut down.
2. Load `generations` (salt, table) and rewrite the whole table in place, then `fdatasync` it (after a failed sync
   the table's pages may be clean in the cache but missing on disk; the table is small). Every segment header read
   later must carry this salt; a different salt is `Corrupt`.
3. List `main/` and read every header (nothing but the table rewrite of step 2 is changed until step 6).
   Find the last activated segment (valid header, non-zero activation); its first frame is a `Checkpoint`. If that
   frame is damaged, step back one segment at a time; the first valid one gives a lower bound on the certified
   position. A header with a bad CRC is not a legal power-loss state (activation is a single-sector overwrite of a
   synced header). Decode order: header CRC first, then version; a frame with a valid CRC and an unknown kind or
   version is `UnsupportedFormat`.
4. Walk frames forward from the start of the segment holding that certified position, through the later activated
   segments. Frame lengths are bounded by the bytes left in the segment, not by the current `max_record` (the option
   may have shrunk since). A frame continues the valid prefix only if its CRC is valid, its generation equals the
   current one (a `GenerationStart` raises it, and must be strictly higher; one that opens a segment must also be at
   least the generation in that segment's header), and, for `Record` and `ReapRef`, its seq
   is the previous seq + 1. Frames without a seq (`Checkpoint`, `Reaped`, `GenerationStart`) carry seq 0 (1 for the
   close mark, 5.2) and do not take part in the seq rule. Every `Checkpoint` and `GenerationStart` met raises the
   certified position, `next_reap_id` and the clock reading; every `Checkpoint`, `GenerationStart` and `Reaped`
   raises `reaped_through`. At the end of a segment, zeros continue the prefix only if the next segment's activation
   `first seq` equals the next seq.
5. Where the walk stops is the end of the valid prefix, E. Then, after the whole walk:
   - If E is below the certified position, it is `Corrupt { segment, offset, position, detail }`.
   - Otherwise scan the remaining bytes of E's segment and of every later segment, whatever its header says, at every
     8-byte boundary, for a valid `Checkpoint` (salted CRC) naming a position above E. If one exists, records below
     its certified position were lost: `Corrupt`.
   - Each `ReapRef` at or below the certified position must point into a reap segment that exists with a valid,
     activated header (with `expires-at` at or above the `ReapRef`'s expiry) and a body frame whose position
     matches, or into one covered by the final `reaped_through`. Otherwise `Corrupt`. Above the certified position,
     a failed check (including a reap header that still reads as spare) ends the valid prefix there.
   - Missing ids, damaged headers, spare headers between activated segments, and non-zero bytes that are not frames
     are `Corrupt` at or below the certified position; above it they end the prefix.
   Apart from the table rewrite of step 2, nothing is changed before this step completes. Inspect mode skips the
   rewrite.
6. Repair (skipped by the inspector): in E's segment, write zeros over every byte after E, whatever the page cache
   shows, and fsync it. Zeros in the cache prove nothing: after a failed fsync of an earlier open's zeros (section
   7) the cache reads zeros that are not on disk, and a power loss would bring the stale tail back under certified
   records of a later generation. The inspector only reports non-zero bytes there as a torn tail. Unlink every later
   main segment, spares
   included, highest id first, then fsync `main/`; the preparer makes new spares. A spare's header says nothing about
   its body (an activated segment whose header page was lost reads as a spare but holds stale frames), so no spare
   survives an open. After this, every byte after the last frame of every segment is zero again (section 5.2), and
   no stale frame survives anywhere.
7. Recovery sync: rewrite in place every byte range recovery accepted above the certified position (frames, main and
   reap segment headers in that range, and the reap body frames those `ReapRef`s point to; a main segment before
   E's is rewritten to its end, zeros included), then `fdatasync` every main segment from the one holding the
   certified position to the one holding E, every reap segment referenced in that range, and both directories. Two cases
   need this. After a process kill, the dead process's writes may still be dirty in the
   page cache, and nothing else will ever sync them. After a failed `fdatasync` (section 7), the pages may be clean in
   the cache but missing on disk, and only a rewrite makes them dirty again. Without this step the new generation
   would certify on top of data that is not on disk. The rewrite is bounded by the unsynced data at the crash.
8. Reap side segments: delete those with id <= `reaped_through` that still exist (a crash came between the marker
   and the unlink, or the unlink was not durable), and those whose header was never activated (no accepted
   `ReapRef` can name one: 8.5 ends the prefix before a `ReapRef` whose reap header reads as spare, and such a stale
   body is a secret to delete), and those whose header does not parse and that no `ReapRef` in the valid prefix
   names; fsync `reap/`. A header that does not parse is deleted when no walked `ReapRef` names its id and either
   its id is at or above the `next_reap_id` of the checkpoint the walk starts from (the id was not allocated when
   that checkpoint was written, so no `ReapRef` before the walk can name it), or a walk of the main segments before
   the walk start, from segment 1 with the rules of step 4 as the inspector walks, reads every `ReapRef` there and
   none names it. Deleting it then loses nothing: no record in the valid prefix has its body there. That walk reads
   the older history once, only for such a header, so its cost is paid rarely. If it cannot reach the walk start
   (damage or a gap in that history), nothing can be ruled out. Any other damaged header, and any header with
   another journal's salt, is `Corrupt`. This covers every torn activation, a dedicated segment activated after a
   higher id (section 9) included: a crash cuts an activation only while the `ReapRef`s to it are above the
   certified position, and the checks of step 5 end the prefix before the first of them. Bit rot in the header of a
   reap segment that no record in the valid prefix references reads the same way and is deleted too; it held no
   body anyone can read, so nothing is lost (the inspector reports it). No reap segment is resumed: the writer
   activates a new one for the next reapable append. The next reap id is `max(next_reap_id,
   highest id on disk + 1, reaped_through + 1, highest id named by any walked ReapRef + 1)`, counted before any
   deletion, `.tmp` files included.
9. Start the new generation (section 5.5), then the threads: preparer, writer, sync, reaper. The reaper runs a pass
   at once (section 9).

Corruption in older history, below the segments recovery read, is found when a read reaches it: the read returns
`Corrupt`, never a short or empty result (requirement 14). The inspector scans everything.

Open on a full disk: steps 1-8 need no new space; step 9 needs room for one table entry and one frame in the active
segment or a spare. Without it, open fails with `NoSpace`; the inspector still reads the journal.

## 9. Reapable records

- `append(record, Class::Reapable)` stores the body in the current reap segment and a `ReapRef` in the main log
  with `expiry = append time + reap_ttl`. The TTL is a journal option; expiry is fixed at append.
- Reap segments are activated lazily, by the first reapable append that needs one, so idle periods use none. At
  activation the header records `expires-at = activation + reap_roll + reap_ttl`. Default `reap_roll` is
  `reap_ttl / 16`, clamped to 10 s .. 10 min.
- The writer enforces the invariant directly: a body goes into the active reap segment only if it fits and its
  `expiry <= expires-at`; otherwise the writer retires that segment and activates the next. The reaper also asks the
  writer to retire an active segment whose roll period has passed, so it can be reaped while the journal is idle. A
  reap segment is never resumed across an open (section 8, step 8), so a later open with different options cannot
  put a body into a segment whose `expires-at` is too early.
- A reapable body larger than `reap_segment_size` minus the header gets its own segment, sized to fit (rounded up to
  64 KiB). The preparer makes it while the append waits for admission (section 6.1), so other appends do not wait.
- Logical deletion: reads skip a `ReapRef` whose expiry has passed, so it is gone from every read within the TTL
  (requirement 28). Its position stays as a gap.
- Physical deletion, by the reaper thread every `reap_interval` (default 30 s) and once at open, also while the
  journal is idle:
  1. A reap segment is expired when its `expires-at` has passed and it is not the active one. A segment that was
     never activated (a spare, or a dedicated segment whose append was cancelled) holds no body and counts as
     expired, except a dedicated segment still in preparation or held by a pending append.
  2. Append a `Reaped { through: id }` frame for the highest activated id such that it and all lower ids are
     expired (section 19, gate 5 unit A), and wait
     until that frame's offset is synced. The writer clamps `through` below the lowest reap id that is in
     preparation, held by a pending append, or not yet allocated, so it never covers a segment a body may still go
     into. If the writer replies "no room" (section 5.4), try again next pass. If the
     id covers the current spare, the writer drops it and the preparer makes a new spare with a higher id.
  3. Unlink those segments, then fsync `reap/`.
  Readers that still hold an unlinked segment open keep its blocks until they release it (section 10).
- Stated bound (target, D4, relaxed as owner decision 4 allows): `Reaped.through` is a prefix, so a reap segment
  is unlinked only once it and every activated segment below it have expired and no lower id is still held by a
  pending large append. While the journal runs, a segment is unlinked within `reap_interval` after the latest
  `expires-at` among itself and the activated segments below it, plus the time a reader pins it. With one TTL and no
  pending large append, that is within `reap_ttl + reap_roll + reap_interval` after the last append into it. Two
  cases stretch it:
  - After a reopen with a shorter TTL, new segments wait for older ones with a later `expires-at`, up to the older
    segments' own bound.
  - A large reapable append holds its dedicated id from the start of its preparation until it is accepted or
    dropped (section 6.1). Standard segments activated meanwhile get higher ids and wait for it: once activated, the
    dedicated segment must expire too. Their bound grows by up to the time the append stayed pending.
  If the journal was stopped or failed, the segment goes at the next open. Unlinking frees blocks; it does not
  overwrite them.
- Clock: expiry uses wall-clock time so it survives restarts, through a journal clock that never goes back and never
  freezes. Journal time is `max(system clock, last reading + monotonic time elapsed since that reading)`; the
  reading is carried in every `Checkpoint`, `GenerationStart` and `Reaped` frame and in each reap segment's
  activation header, and the monotonic part restarts at each open. While an activated reap segment is unreaped,
  every reaper pass asks for a fresh reading (a `Checkpoint`); passes start `reap_interval` apart, or back to back
  when one runs longer. With nothing left to reap, an idle journal writes nothing. At open, let R be the newest
  reading recovery found (in the valid prefix, or as the activation time of a reap segment it kept). If the valid
  prefix ends with the close-marked `Checkpoint` (5.2), the previous run closed cleanly and R is the time it
  stopped: journal time starts at `max(system clock, R)`. Otherwise (a crash, a failure, or a close that found no
  room for its last `Checkpoint`, 5.4: a "crash open"), if the system clock is below R and an unreaped reap segment
  exists, journal time starts at `R + reap_interval` (the bump); otherwise at `max(system clock, R)`. The bump uses
  the new open's `reap_interval`. If the run that crashed used a longer one, R can lag the crash by that longer
  interval, and the windows below grow by the difference. R lags a crash by at most `reap_interval` plus a lag L:
  how much longer than `reap_interval` the last reaper pass ran, plus the time the sync thread took to write its
  `Checkpoint` (one slow fsync under load) and, for a power loss, to sync it. A `Checkpoint` that finds no room (section 5.4) is skipped
  and adds a pass. So:
  - while the journal runs, a clock stepping back never makes an expired record readable again;
  - across a crash, an expired record can be readable again only if the system clock at the next open is behind
    the time of the crash. With the clock below R, only a record that expired less than L before the crash; with
    the clock at or above R, only one that expired after that clock reading, less than `reap_interval` plus L
    before the crash. It is hidden again once journal time passes its expiry, at most that long after the open, and
    the reaper deletes it on its usual bound;
  - only a crash open with the clock below R moves journal time ahead, by up to `reap_interval`, so records may
    expire that much early (the safe direction); repeated crash opens like that add up. A lead over the system
    clock carries into later runs and shrinks by the length of each stop. A clean close and reopen never adds to
    it, so a restart loop of clean stops does not expire records early;
  - across a clean close, no expired record is readable again and none expires early: R is exact;
  - a clock stepping far forward and then corrected neither freezes expiry nor stops it: journal time keeps running
    at the real rate from the high reading (records appended before the jump expire early, which cannot be undone);
  - time the journal spends stopped while the system clock is behind its last reading counts toward expiry for at
    most `reap_interval` per crash open, and not at all after a clean close.
  Sync ticks and timeouts use the monotonic clock. Both clocks come through an injectable `Clock` so tests never wait
  on real time.
- Cost with defaults and a 24 h TTL: `reap_roll` is 10 min, so at most about 150 reap segments of 1 MiB exist at
  once, and at most about 150 MiB of zeros a day are written for them (a reapable append in every roll period).

## 10. Readers

- The journal publishes a snapshot: the visible state (last seq; main segment id and end offset) and the segment
  catalog (metadata: per main segment its id, generation and first seq). Readers load the visible state first, then
  the catalog, so the catalog always covers what is visible. A reader never parses past the visible end offset in the
  active segment, so a frame being written cannot look like corruption.
- File handles live in a cache of at most `open_files` (default 32) handles, plus the writer's and preparer's own.
  A reader pins the handles it uses (an `Arc<File>`) for one batch; a pinned handle stays open after eviction until
  the batch ends. Bound: `open_files` + 4 + 2 per batch in progress.
- Reads use positional reads (`pread`) with per-reader buffers; no shared seek position.
- A segment unlinked by the reaper stays readable through a pinned handle until the batch ends. Reading an expired
  `ReapRef` returns nothing for it; a `ReapRef` whose reap segment is gone and covered by `reaped_through` is treated
  as expired.
- In a sealed segment, the frames must run to a zero tail and the next segment's `first seq` must equal the next seq;
  anything else is `Corrupt`. A read that reaches the visible end must have passed the last visible record;
  otherwise it is `Corrupt`, never a short or empty batch.
- API: `read(start, limits) -> Batch { records, next }`, where `start` is `Start::Beginning`, `Start::At(Position)`
  or `Start::After(Position)`, `limits` caps records and bytes, and `next` is the cursor to continue from (it
  advances past skipped gaps, so a reader always makes progress). Skipped records do not count toward the limits,
  so one batch passes a whole run of them, however long: a batch's time is not bounded by its limits (accepted for
  v1). `latest()` returns the last visible record a read would return: it skips expired and reaped records like any
  read, and is `None` only when no visible record is left (section 19, gate 5 unit C). When the newest records are
  skipped it walks back a segment at a time; in each segment it notes the last candidate frame and reads only that
  record's bytes.
- A reader never caches a handle on a reap segment at or below `reaped_through`: the reaper raises it before the
  unlink and evicts the cached handle after it, so no cached handle outlives an unlink.
- Followers: `follow(start)` returns a `Follower` whose `next_batch().await` returns the next records, waiting on the
  visible-state watch when caught up. A watch keeps only the newest value, so a slow follower never misses a wake-up;
  it reads more next time (requirement 4). The file reads behind `next_batch` run under `tokio::task::spawn_blocking`
  (the crate's default `tokio-rt` feature; it uses the caller's runtime and starts none), so a cold read never blocks
  an async worker. Without the feature, `Follower` offers `changed().await` (no I/O) and a blocking `read_batch()`.
  A follower ends (`None` on close, `Failed` on failure) only after it returned every record visible when it saw
  the end, while a journal handle is alive. It reads the lifecycle before it checks the watch a last time. Each call
  reads before it reports the end, so a batch the writer publishes as the journal fails comes on a later call. When
  every handle is gone (including `close` on the last one) a follower ends at once, since it cannot read; the
  records it had not read are on disk for a reader after reopen. Followers never keep the journal alive (section 12).
- Index and memory bound: the catalog costs 32 bytes per main segment (100 GiB of history in 32 MiB segments is 3,200
  segments, about 100 KB). Finding a position reads within one segment from its start. A per-segment sparse index
  (entries at least 64 KiB apart, so at most `segment_size / 64 KiB + 1` per segment, 16 bytes each, about 8 KiB
  per full segment) is built on first access and kept for `index_cache_segments` (default 16) segments. A walk
  collects entries at the same spacing. With a segment's index evicted, or `index_cache_segments = 0`, each batch
  walks that segment from its start. Followers at the tail need no index.
- A `Record` returned to the caller carries its `Position`, class and bytes, and whether it is durable at read time.

## 11. Position type (D2)

```rust
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Position { generation: Generation, seq: u64 }   // fields private

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Generation(u64);                                 // field private
```

- No `From<u64>`, no `Into<u64>`, no arithmetic, no public constructor. Positions come only from the journal (append,
  read) or from `Position::decode` / `FromStr`.
- Order is `(generation, seq)`, which matches append order across generations.
- `encode(&self) -> [u8; 17]`: a version byte, then generation and seq, both big-endian, so byte order equals `Ord`
  order and consumers can use the encoding as a key in other stores. `decode(&[u8]) -> Result<Position>`.
  `Display` / `FromStr` as `g<generation>.<seq>` (e.g. `g8.103`) for logs and command lines. Optional `serde` feature
  using the same encodings.
- A `Position` from an earlier generation is checked against the generations table: generation `g`'s surviving
  records are those with seq below the next generation's first seq. If it survived, reads and barriers work with it;
  if it was lost, they return `PositionLost { position, generation_ended_at }`. A position the journal never issued
  returns `UnknownPosition`.
- Consumers that store positions elsewhere store the encoded form. The type makes "compare only the seq" a compile
  error.

## 12. Shutdown

`close().await`:
1. Set `Closing`: new appends fail with `Closed`.
2. The writer drains every accepted request.
3. The sync thread runs a final sync; that sync's `Checkpoint` is written by the writer and synced by the sync
   thread (the writer never fsyncs), so everything is certified on disk (unless there is no room, section 5.4). It
   is written even with nothing new to certify, and carries the close mark (5.2, 9). The first error, if any, is
   `close`'s result.
4. Threads stop and are joined; followers' `next_batch` returns end-of-journal; nothing waits for readers.
5. Release `LOCK`.

Dropping the last `Journal` handle without `close` does not block: it sets `Closing`, and the writer drains the queue,
syncs and exits on its own. Followers hold a weak reference, so they never keep the journal alive. A caller still
awaiting an append holds a handle, so when the last handle drops, every request left in the queue belongs to a caller
that already gave up; those are "in flight" by contract (section 6.2), and a process exit may lose them. `LOCK` stays
held until those threads exit, so an immediate reopen in the same process may get `Locked`. `close` is the documented
way to stop.

## 13. Public API summary

```rust
impl Journal {
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Journal>;   // blocking: does recovery I/O
    pub async fn append(&self, record: Vec<u8>, class: Class) -> Result<Position>;
    pub async fn append_observed(&self, record: Vec<u8>, class: Class,
                                 observer: impl FnOnce(Position) + Send + 'static) -> Result<Position>;
    pub async fn append_durable(&self, record: Vec<u8>, class: Class) -> Result<Position>;
    pub async fn wait_durable(&self, position: Position) -> Result<()>;
    pub fn durable(&self) -> Option<Position>;
    pub fn read(&self, start: Start, limits: Limits) -> Result<Batch>;         // blocking pread; small batches
    pub fn latest(&self) -> Result<Option<Record>>;
    pub fn follow(&self, start: Start) -> Follower;
    pub fn info(&self) -> Info;                                                // generation, filesystem, counters
    pub async fn close(self) -> Result<()>;
}
pub fn inspect(dir: impl AsRef<Path>) -> Result<InspectReport>;               // read-only, never repairs
```

`Journal` is `Clone + Send + Sync` (an `Arc` inside). Async methods use `tokio::sync` primitives, which work under
any executor; the crate starts no runtime. Blocking methods document that tokio callers wrap them in
`spawn_blocking`.

Errors: `Locked`, `Closed`, `Failed(cause)` (sticky), `NoSpace`, `TooLarge`, `NoReapTtl`, `ObserverPanicked`,
`PositionLost`, `UnknownPosition`, `Corrupt { .. }`, `UnsupportedFormat { .. }`, `InvalidOptions`,
`InvalidPosition`, `Io`.

Options with defaults: `sync_interval` 100 ms, `sync_trigger_bytes` 10 MiB, `segment_size` 32 MiB,
`reap_segment_size` 1 MiB, `max_record` 16 MiB, `queue_bytes` 32 MiB, `max_batch_bytes` 1 MiB, `reap_ttl` none,
`reap_roll`
derived, `reap_interval` 30 s, `spare_segments` 1, `open_files` 32, `index_cache_segments` 16. `open` validates them
(`max_record <= segment_size / 2`, `max_record + 64 <= queue_bytes <= u32::MAX`, intervals in range) and returns
`InvalidOptions` otherwise.

Memory: about `queue_bytes + 2 * max(max_batch_bytes, max_record) + index_cache_segments * 8 KiB + 32 B per segment
+ 16 B per generation`, plus caller-chosen read batch limits: about 65 MiB at the defaults when a 16 MiB record is in
flight, a few MiB when records are small. Lower `max_record` and `queue_bytes` for small machines (requirement 20).
Disk for an empty journal: two main segments (active and spare, 64 MiB) and one reap spare (1 MiB); reap
segments are activated lazily (section 9).

Dependencies: `tokio` (feature `sync`, plus `rt` for `spawn_blocking` under the default `tokio-rt` feature) and a
CRC-32C implementation (a small crate or a table of about 40
lines); `serde` optional. File locking, positional I/O and `fdatasync` come from `std`; no `unsafe`.

## 14. Inspection

`inspect(dir)` takes no lock, opens files read-only, and reports per segment: header, frames, certified position,
generations, reap references, leftover frames and every problem with segment, byte offset and position. It never
prints payload bytes and never writes. If the `generations` file is damaged or missing, it reports that, takes the
salt from the segment headers and reports the rest (open refuses such a journal). It is used by tests and shipped
as an example binary (`examples/inspect.rs`).

## 15. Open questions for the owner

1. D1, build or not (Phase 0 recommends build).

Answered (owner, 2026-12-05): a size trigger in parallel with the timer, "I would propose something like 10M as an
initial setting" (`sync_trigger_bytes`, section 6.4); pre-fill write amplification "Yes it's ok". The owner asked
whether reusing one buffer file and copying it out would be more efficient: no, a copy-out still writes every byte
twice and adds a read and a second home for each record. The real saving is recycling old segment files without
zeroing (the generation rule makes stale bytes harmless), which becomes possible once durable history can be deleted
(section 5.7). Reap segments must be zeroed anyway, since their old contents are secrets.

My calls, open to correction: a new generation on every open (not only after a crash); 32 MiB main segments and 1 MiB
reap segments; reapable expiry fixed at append time; observer panics refuse the append; dropping without `close` does
not block; the journal clock in section 9; copy-on-write filesystems are not qualified.

## 16. Testing and qualification

Principles from `CLAUDE.md`: no wall-clock assertions (injectable `Clock`, held requests, deterministic failure
points); every guard test is shown to fail with its bug reintroduced in production code; flaky tests are root-caused.

- **Storage seam.** All file operations go through an internal `Storage` trait (create, pwrite, pread, fdatasync,
  fsync directory, rename, unlink, list, lock). The real implementation is thin. The test implementation models the
  page cache and the disk separately:
  - writes go to the cache; `fdatasync` copies a file's dirty pages to the disk model; a directory fsync makes
    creates, renames and unlinks durable;
  - a **process kill** keeps the cache (the next open sees it) and leaves it dirty; a **power loss** drops the cache,
    keeping an arbitrary seeded subset of unsynced pages, including partial pages at 512-byte sectors, and of
    un-fsynced directory changes; tests chain them (kill, reopen, append, barrier, power loss);
  - after a failed `fdatasync`, the pages it covered stay readable in the cache but are marked clean and missing from
    the disk model (as Linux does), so a later sync reports success without writing them;
  - any call can fail with a chosen error or write short; bit flips can be injected below the certified position.
- **Named failure points** (feature `fault-injection`, compiled out otherwise), with per-site hit counters: between
  reap body and `ReapRef` writes, after capture and before sync, between reap and main syncs, after sync and before
  publish, during header activation, between preparer steps (fill, sync, rename, directory fsync), between `Reaped`
  and unlink, at each recovery step.
- **Witness.** Test drivers record every acknowledged position and every completed barrier outside the journal.
  After each crash and reopen: every barrier-confirmed and every published-durable record is present and
  byte-identical; the survivors are a prefix of the append order with gaps only for reaped records; records whose
  append failed or was in flight are either present or absent, and nothing else appears; the new generation is
  higher; no `Position` returned before the crash names a different record after it; after an injected sync failure,
  no barrier succeeds; recovery returns `Corrupt` exactly when injected damage lies at or below the certified
  position.
- **Crash kinds:** process kill as a real child process killed at seeded points; simulated power loss and kill-then-
  power-loss in the storage model (thousands of seeded iterations); crash during recovery, then recover again.
- **Seeded bugs to prove the tests have teeth:** publish durable before the sync; sync main before reap; skip the
  directory fsync in the preparer; skip the recovery sync; write a `Checkpoint` before its sync; never sync the last
  `Checkpoint` when idle; apply the strict rules above the certified position; treat zeros at or below the certified
  position as end of data; ack before the write returns; clear `Failed` after a later good sync; reuse a generation;
  reuse a seq in the same generation; look up `reaped_through` only in the scanned frames; skip the rewrite before the
  recovery sync; skip zeroing the torn tail; step over a damaged trailing header; track dirtiness by position instead
  of offset (an idle `Reaped` never syncs); resume a reap segment across an open; skip the `expires-at` check.
- **Filesystem qualification:** ext4, XFS and Docker overlayfs: the pre-fill effect including the preparer running
  beside the writer (benchmark), and block-level power-loss replay with `dm-log-writes` to every flush point on ext4
  and XFS (needs root; a VM job, not a unit test). `dm-log-writes` replays in write order, so reordering is covered
  only by the storage model. Also: append latency on devices with stable pages, where rewriting a page under
  writeback waits. tmpfs is restart-only storage and is documented as such. The `dm-log-writes` and XFS work needs
  a machine with root (a VM); if none is available when the build reaches it, the results say so plainly.
- **Build:** static musl on x86-64 and aarch64 must build and pass the tests (CI runs aarch64 natively).
- **Benchmark:** the Phase 0 harness gains a store backed by the real crate. Acceptance under CPU + fsync load,
  bursty: append p99 within 2x of the no-sync control from the same run, and at or under 100 ms (requirement 16).

## 17. Builder notes

Left to the builder: internal module layout; batching details; the CRC implementation; exact metric names; the
example binary's output format. Suggested order, each step ending with its tests green: (1) storage seam and model,
format, writer, preparer, sync, barrier and failure state, single main log; (2) recovery, the kill and power-loss
simulations; (3) reap side segments and the reaper; (4) readers, index, followers, shutdown; (5) inspection,
qualification and benchmark. Track production and test line counts against the review's estimate (1,800-2,600
production, 2,800-4,200 test).

## 18. Prior art

From reading the source (seglog 0.3.6 with tephra 0.4.1, wal-db 1.4.1, fjall 3.1.13). License notices must be kept if
code is borrowed (seglog and tephra Apache-2.0; wal-db and fjall MIT OR Apache-2.0).

- wal-db captures the gap-free written prefix before fsync and publishes it as durable after; concurrent syncs share
  one fsync; a failed fsync is sticky; directory fsync after segment creation is deferred to the next background
  sync. It still hands out positions after a failed write. This design copies the capture-then-publish rule and makes
  failure refuse new appends.
- None of the three tells a torn tail from corruption below what was synced: seglog stops silently, wal-db guesses,
  fjall refuses to open (its issue #358: a torn large record in a pre-filled file). Hence the `Checkpoint` frame,
  the salted CRC and the non-zero frame magic.
- seglog / tephra: a shared recovery walk for writer and followers; trailing unfinished segment files are legal and
  removed, middle ones are errors; a 0-byte segment left by `ENOSPC` once made the store refuse to open (hence spares
  prepared under a temporary name). Its crash harness found that a seeded "ack before fsync" bug survived 300 process
  kills and was caught only by injected fsync errors, and that a missing directory fsync never showed on ext4. Hence
  the storage model, injected errors and XFS qualification.
- fjall holds its journal writer lock during fsync (the Phase 0 stalls) and allocates from on-disk lengths without a
  limit; this design does neither.

## 19. Review log

**Review 1 (adversarial, 2026-12-05).** Findings and what changed:

| # | Finding | Change |
|---|---|---|
| 1 | Recovery accepted a dead process's unsynced page-cache tail and certified on top of it. | Recovery sync of every file it accepted (8.7); kill-then-power-loss tests; seeded bug. |
| 2 | Legal power-loss states read as `Corrupt`: a spare between activated segments, a `ReapRef` without its body, a half-prepared spare. | Strict rules only at or below the certified position (8.5); spares prepared as `.tmp` then renamed (6.3). |
| 3 | `reaped_through` and the next reap id were lost once the marker fell outside the scanned segments. | Both carried in every `Checkpoint` and `GenerationStart`; reap ids never reused (8.8). |
| 4 | The last `Checkpoint` of a burst was never synced; the scan was unspecified; payloads could forge frames. | Idle checkpoint sync (5.4); prefix walk plus scan for a later checkpoint (8.4-8.5); salted CRC (5.1); internal frames bypass admission (6.1). |
| 5 | 16 MiB pre-filled reap segments per minute cost about 23 GiB/day of zeros. | 1 MiB reap segments rolling on fill or time, roll derived from the TTL; dedicated segments for large bodies (9). |
| 6 | One open handle per segment: unbounded file descriptors. | Metadata catalog plus a bounded handle cache with per-batch pins (10). |
| 7 | Reap expiry derived from current options; idle reap segments never retired; clock steps. | `expires-at` written at activation; retire on time; reap at open; clock high-water mark (9). |
| 8 | Preparer `ENOSPC` failed the journal; preparer cost unmeasured; copy-on-write filesystems. | `ENOSPC` retryable, `NoSpace` only when a spare is needed (6.2-6.3); chunked fill; builder measurement; CoW as a non-goal (2). |
| 9 | Little-endian encoded positions do not sort; generation reuse after a rotted table entry. | Big-endian encoding (11); generation from table and log, cross-checked (5.5). |
| 10 | Test plan could not catch finding 1; model gaps. | Kill keeps the cache; rename, unlink, post-error pages, bit flips; more seeded bugs (16). |
| 11 | Minor: observer before a failed write; drop lost queued requests; readers needed byte offsets; sealed-segment continuity; scan bound; body CRC leaked secrets; option validation and memory. | Addressed in 6.2, 12, 10, 8.3, 5.2 and 13. Zeroing at recovery replaced by the generation rule (8.6). |

**Builder check (2026-12-05).** One contradiction: revision 2 left stale bytes after a torn tail, but sealed
segments must end in zeros, so an ordinary crash, reopen and rollover would later read as `Corrupt`. Fixed by zeroing
the torn tail and unlinking later non-spare segments at repair (8.6). Also: follower reads now run under
`spawn_blocking` (10); qualification needs a root VM (16); the clock policy (9); owner questions answered (15).

**Review 2 (adversarial, 2026-12-05).** Findings and what changed:

| # | Finding | Change |
|---|---|---|
| 1 | Same stale-bytes contradiction as the builder check. | Zero the tail, unlink later segments (8.6); seeded bug. |
| 2 | After a failed `fdatasync`, pages can be clean in the cache but missing on disk; a restart would certify them. | Rewrite before the recovery sync (8.7, 7); storage model updated; seeded bug. |
| 3 | A damaged trailing header was stepped over silently. | Damaged header followed by valid frames is `Corrupt`; scan all non-spare segments (8.3, 8.5). |
| 4 | An idle `Reaped` frame was never synced. | Dirtiness and internal waits tracked by byte offset (6.4, 5.4). |
| 5 | The clock high-water mark could freeze expiry for years. | Journal clock: last reading plus monotonic time (9). |
| 6 | `expires-at` not enforced; reap segments resumed across opens. | Writer checks `expiry <= expires-at`; no resume; lazy activation (9, 8.8). |
| 7 | Blocking `Drop` could stall a worker or deadlock the writer. | Drop sets `Closing` and returns; followers hold weak references (12). |
| 8 | A dedicated large-body reap segment was prepared while the writer waited. | Prepared before acceptance (6.1, 9). |
| 9 | `NoSpace` details. | `full` flag at admission; reserved room for internal frames; flush before waiting; "disk full" vs "not ready" (5.2, 6.2, 6.3). |
| 10 | Torn table entry must be truncated; crash-loop growth. | Stated (5.5). |
| 11 | `durable` could run ahead of the on-disk `Checkpoint`. | `Checkpoint` appended before barriers release; limit stated (5.4, 6.4). |
| 12 | Loose ends. | Delete only never-activated reap segments (8.8); header reads at open stated (8); `close` writes a final `Checkpoint` (12); impossible failure case removed (7); stable pages (16). |

Cuts taken from review 2: append time in every frame; reap end offsets in `Checkpoint`; the recovery-time cross-check
of `GenerationStart` against the table (the inspector keeps it). Sizes of A1 and A2 added (4.1), as CLAUDE.md
section 4 item 2 asks.

**Review 3 (focused re-read of revision 3, 2026-12-05).** Findings and what changed:

| # | Finding | Change |
|---|---|---|
| B1 | A spare is judged by its header, but an activated segment whose header page was lost reads as a spare while holding stale frames; reusing it led to false `Corrupt` and, in one sequence, silent loss. | Every later main segment, spares included, is unlinked at repair; the scan above E reads every later segment whatever its header (8.5, 8.6). |
| M1 | The walk ignored `Reaped` frames, so an idle reap followed by a kill read as `Corrupt`. | `Reaped` raises `reaped_through`; `ReapRef` checks run after the walk; seq-less frames carry seq 0 (8.4, 8.5). |
| M2 | A referenced reap segment whose header still read as spare could be deleted. | Activated reap header required; reap headers rewritten in 8.7; never delete a segment an accepted `ReapRef` names (8.5, 8.7, 8.8). |
| M3 | A never-activated reap id blocked `Reaped`, so secrets outlived their bound. | Never-activated segments count as expired; cancelled dedicated segments are deleted (9, 6.1). |
| M4 | Waiters could hang: writer waiting for a spare, reserved room used up, large append on a full disk, which spare clears `full`. | Writer serves the priority slot while waiting; defined "no room" outcomes; large append gets `NoSpace`; `full` per kind (5.4, 6.1-6.3). |
| minor | Clock reading lost after idle; next reap id; step ordering; Checkpoint sync wake; lock after Drop; generations table after a failed sync. | Reading in `Reaped` and per reaper pass when needed (9); id formula (8.8); no change before step 6 (8.3); writer kicks the sync (5.4); stated (12); table rewritten at open (8.2). |

**Plan review (2026-12-05), spec items.** `ObserverPanicked` added (13); a torn generations entry is overwritten, not
truncated (5.5); header salt checked (8.2); recovery bounds frame lengths by the bytes left (8.4); internal frames use
a priority slot with replies, and the sync thread waits for the `Checkpoint` reply before publishing (6.1, 6.4);
`close` does every sync on the sync thread (12); `queue_bytes <= u32::MAX` (13).

**Diff check of revision 4 (2026-12-05).** A never-activated dedicated segment counted as expired could be reaped
while its append was pending: the writer now clamps `through` below any reap id in preparation, pending or not yet
allocated (9). The 8.8 exception for named spare-header segments was vacuous and is dropped. Also: the table rewrite
is the one change before step 6; decode order; `InvalidPosition`; per-kind `full` at admission; empty-journal disk.

Not taken: "keep reaping while failed". Reaping needs a durable `Reaped` frame first, which a failed journal cannot
write, so it waits for the next open (section 7).

**Gate 2 review M1 (2026-12-05).** Every sync woken by the writer's kick after a `Checkpoint` asked for another
`Checkpoint` while appends kept coming, so syncs ran back to back. Now only a certify reason (tick, barrier, size
trigger, final pass) certifies; a kick after an internal frame only syncs (5.4, 6.4).

**Gate 3 review M1 (2026-12-06).** Step 6 zeroed only the chunks after E that read non-zero. If the sync of those
zeros failed, the next open read zeros in the cache, skipped them, and certified a new generation on top of a stale
tail still on disk; a power loss then made the journal refuse to open. Step 6 now writes zeros over the rest of E's
segment on every open, at a cost of up to one segment write per open (8, 8.6).

**Gate 3 re-review (2026-12-06).** The M1 fix covered E's segment only. When the torn frame was the last one in
the segment before E's, the failed open zeroed it in the cache, the next open read zeros there and walked on into
the next segment, and step 7 rewrote the predecessor only up to its last frame. The zeros never reached disk and a
later power loss brought the torn frame back. Step 7 now rewrites a segment before E's to its end (8.7).

**Gate 3 review M2 (2026-12-06).** An open can crash after a new spare's activation (generation G) reaches disk but
before its `GenerationStart` does; the next open resumes that segment and writes `GenerationStart` G + 1 there. A
walk entering that segment from its predecessor wanted exactly G and stopped, so the inspector reported `Corrupt`.
At a segment boundary the walk now accepts a `GenerationStart` at least as high as the header's generation (8.4).

**Gate 5 unit A (2026-12-06).** Settled while building the reaper (9):
- `Reaped.through` is the highest *activated* segment that has expired with no unexpired one below it. Never-activated
  ids below it are covered; ids above it are not. Covering every never-activated id would reap the idle spare, and
  the preparer would remake it, on every pass.
- Standard spares are activated in increasing id order: the writer drops a spare whose id is at or below the newest
  activated id (a spare made before a dedicated segment). Otherwise a spare activated late could hold a lower id
  than an expired dedicated segment and delay its unlink past the bound. A dedicated segment is not covered by this:
  its id is allocated when its large append starts, and it is activated when the append is accepted, after any
  standard segment activated meanwhile. The clamp keeps those higher segments unreaped until it has expired, so
  their bound grows by the time the append stays pending (9; corrected by the gate 5 review fixes).
- The writer also clamps `through` below the lowest activated segment that has not expired, so no stale view of the
  reaper's can cover a live segment. A clamped `through` that covers nothing new writes no frame (`Unchanged`).
- An expired active segment needs no separate retire request: no new body fits its `expires-at`, so the reaper
  covers it like any other, and the writer retires it when it writes the `Reaped` frame.
- A dedicated segment's `expires-at` is its body's expiry.
- The reap preparer runs only with a `reap_ttl`; the reaper always runs. A successful dedicated segment clears the
  reap disk-full flag, as a queued spare does.
- `Batch.next` is `After` the last record the batch passed, returned or skipped, so a batch of skipped records still
  makes progress (10).

**Gate 5 unit B (2026-12-06).** Settled while building the reap rules in recovery (8.5, 8.7, 8.8):
- A failed `ReapRef` check above the certified position ends the prefix at that frame, and the walk runs again up to
  there, so a `Reaped` frame after the cut does not raise `reaped_through`.
- A reap header can tear at a crash like any write. A header that does not parse, with an id above every id a walked
  `ReapRef` names, is a torn activation: step 8 deletes it. At or below such an id, or with another journal's salt,
  it is `Corrupt`. Limit: bit rot in the header of an old reap segment whose `ReapRef`s lie before the walk start,
  and whose id is above every walked one, cannot be told from a torn activation and is deleted. (The gate 5 review
  fixes replaced this rule; see there and 8.8.)
- The next reap id counts every reap file on disk, `.tmp` included, before step 8 deletes any, so no id is reused.
- Step 7 rewrites and syncs the reap headers and bodies before the main segments.
- The inspector reports a reap segment covered by `reaped_through` that still exists as state `reaped`, not as a
  problem: a crash between the `Reaped` frame and the unlink leaves it legally.
- Recovery does not check a `ReapRef`'s expiry against its segment's `expires-at`; the append path enforces it.
  (The gate 5 review fixes added the check.)

**Gate 5 unit C (2026-12-06).** Settled while testing reads at gaps (10, 11):
- `latest()` returned `None` when the last visible record was an expired reapable one, though earlier records were
  readable. It now returns the last record a read would return. When the newest records are skipped, it walks back
  one main segment at a time from the end, each segment whole, so its cost grows with that run of skipped records.
  `None` means no visible record is left to read.
- A start at an expired or reaped position, `At` or `After`, skips it like any other; only a lost or never-issued
  position is an error. Skipped records do not count toward `max_records` or `max_bytes`, so one batch passes a
  whole run of them, however long. A batch of only skipped records is empty and moves `next` past the run; a
  follower then waits on the watch instead of reading again.

**Gate 5 review fixes (2026-12-06).** Findings and what changed:

| # | Finding | Change |
|---|---|---|
| M1 | After a kill, a system clock behind at reopen made an expired record readable again: a reading was persisted only while the clock was behind, and open restarted from the last one. | Every reaper pass persists a reading while a reap segment is unreaped; reap activation headers count as readings; with the clock below the newest reading, open starts at it plus `reap_interval`. The window left is stated exactly (9). |
| m1 | The stated bound failed after a reopen with a shorter TTL. | Bound restated: a segment waits for the activated segments below it (9). |
| m2 | "Reap ids are activated in increasing order" is false for dedicated segments. | Texts fixed; a pending large append stretches the bound of later segments (9). |
| m3 | A damaged reap header was deleted when its id was above every walked one, so bit rot in an old header could delete live bodies. | Deleted only when unnamed and at or above the walk start's `next_reap_id`, or the newest reap segment above every named id; else `Corrupt`. Remaining limits stated (8.8). |
| m4 | A reader could cache a handle on a reap segment the reaper had just unlinked. | No cached handle at or below `reaped_through`; evict after the unlink (10). |
| m5 | `latest()` walking back read every live body in the segment. | It notes the last candidate frame and reads one body (10). |
| m6 | A batch's skipped run is unbounded. | Accepted for v1; stated (10). |
| m8 | Recovery did not check a `ReapRef`'s expiry against its segment's `expires-at`. | Checked: `Corrupt` at or below certified, prefix end above (8.5). |

The reviewer's M1 rule (start at the reading plus `reap_interval` only when the clock is below it) is kept as
asked, so a normal restart with a correct clock does not move journal time. The m3 rule adds a second case (the
newest segment, above every named id) to the reviewer's: a spare allocated before the walk's starting checkpoint and
torn while it is activated is a legal crash state in the simulator, and the reviewer's rule alone made it `Corrupt`.

The test harness counted a journal thread as live only once it ran, so waiting for every thread to exit could
return before threads that had not started; their writes then raced a later check. A thread now counts from
before it is spawned.

**Gate 5 re-review fixes (2026-12-06).** Findings and what changed:

- N1 (measured). Every open with the clock below R bumped journal time by `reap_interval`, clean closes included,
  so a restart loop of clean stops expired records early. Change: `close` writes a close-marked final `Checkpoint`
  (seq 1), even with nothing new. When the valid prefix ends with it, open starts at `max(system clock, R)`
  (5.2, 9, 12).
- N2. The bump uses the new open's `reap_interval`; after a longer old interval the window is the old one.
  Change: stated (9).
- N3 (measured). A torn activation of a dedicated segment activated after a higher id, allocated before the walk's
  starting checkpoint, made open fail. Change: a damaged header is deleted when no `ReapRef` in the valid prefix
  names it; the refs before the walk are read by a walk from segment 1, only when needed. Both limits of 8.8 are
  gone.

The close mark uses the seq field, which seq-less frames left at 0, so the format version does not change: frames
from a writer without the mark read as a crash (the safe direction), and a reader without it sees an ordinary
`Checkpoint`. A close whose last `Checkpoint` finds no room, or becomes the opening frame of a new segment, leaves
no mark; the next open treats it as a crash. The N3 rule replaces the m3 rule of the gate 5 review fixes, its
"newest segment" case included.
