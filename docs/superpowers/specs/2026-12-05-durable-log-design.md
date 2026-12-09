# durable-log: design

Status: revision 5, 2026-12-08. Revision 4 is built and merged as v1 (`docs/results/phase1-durable-log.md`). It had
three adversarial reviews, a builder check and a plan review (section 19). Revision 5 changes it after feedback from
the first consumer and the owner decisions of 2026-12-08. Revision 5 is design only: it had one independent review,
whose fixes are in this text (section 19), and none of it is built. Inputs: `CLAUDE.md`, `docs/requirements.md`,
`docs/results/phase0-write-speed.md`, `docs/results/phase1-durable-log.md`, the v1 source, and a reading of
the source of `seglog` / tephra, `wal-db` and fjall's journal (section 18).

## Revision 5 changes

Where the text says "v1", it means the crate as merged (revision 4). "Proposal (owner may correct)" marks a choice
this revision makes that the owner has not decided. Everything in this table is inferred from the design until it is
built and run; section 21 lists what the next results must measure. An independent review of this revision found two
blockers and four major findings; the fixes are in place and listed in section 19 ("Revision 5, review round 1").

| # | Change | Sections | Status |
|---|---|---|---|
| R1 | `Start::AtOrAfter(Position)`: the first surviving record at or after a position, across a lost tail, a later generation, a gap or a trimmed range. | 10, 13 | New API |
| R2 | `Position::from_parts` and `parts`; `encode`, `Display` and `FromStr` stated as stable public formats. | 11 | New API; touches D2 (section 23) |
| R3 | `Journal::visible()` and `Journal::visible_after(seen)`. | 10, 13 | New API |
| R4 | The tokio minimum becomes the lowest version that builds and passes, checked by a CI job on the pinned stable toolchain. | 13, 16 | Method decided here |
| R5 | A clean open fills no segment with zeros: one small write (the open mark and at most 4 KiB of padding) and one `fdatasync`. The close mark and a new open mark make it safe. | 5.2, 8, 12 | Follows D9 |
| R6 | A new generation only at create and after an unclean stop; a clean open continues generation and seq. | 4.2, 5.5, 8, 11 | Proposal (owner may correct) |
| R7 | A crash open writes at most 1 MiB of zeros: it seals the old segment at the valid end and continues in a new short segment. | 5.2, 8, 10 | Optional; the last review gate, built only after measuring (section 23) |
| R8 | `Options::prefill` (`Background`, `OnOpen`, `Explicit`), `Journal::prepare()`, spare state in `Info`; a new journal starts in a short segment. | 6.3, 13 | Follows D9 |
| R9 | An observer panic burns its position with a `Withdrawn` frame; the seq is never given to another record. | 5.2, 6.2, 6.4, 10 | Proposal (owner may correct) |
| R10 | Retention: `trim_before(Position)` and `trim_older_than(Duration)` drop whole old main segments behind a durable `Trimmed` marker; `Error::Trimmed`. | 5.2, 8, 10, 13, 14 | Proposal (owner may correct) |
| R11 | btrfs: expected behavior stated; qualification with and without copy-on-write in the QEMU guest; no automatic `+C`. | 6.3, 16, 20 | Recommendation |
| R12 | Network filesystems are refused at open unless `Options::allow_network_fs`; overlayfs write speed measured in the guest. | 8, 13, 16 | Proposal (owner may correct) |
| R13 | `Options::clock_checkpoint_interval`: how often an idle journal with unreaped records persists its clock reading. | 9, 13 | Proposal (owner may correct) |
| R14 | `Error::is_closed()` and friends; a README example for a `close(&self)` wrapper. | 13, 20 | Minor |
| R15 | Documentation: why segments are zero-filled, what it costs and when, how to choose `segment_size`. | 20 | Docs |
| R16 | Sync timing and exposure in `Info`, so the benchmark can measure the real power-loss window. | 6.4, 13 | Follows D8 |
| R17 | Format revision 2: segment header version 2, frame kinds `Withdrawn` and `Trimmed`, a longer `Checkpoint` and `GenerationStart`. v1 builds refuse it loudly. | 5.2 | Needed by R7, R9, R10 |

v1 text this revision replaces, each updated in place:

- "Every open starts a new generation" (4.2, 5.5, 11, 15): now only create and crash opens (R6).
- "Step 6 writes zeros over the rest of E's segment on every open" and "no spare survives an open" (8): now only a
  crash open drops spares, and it zeroes at most 1 MiB (R5, R7).
- "Every byte after the last frame of a segment is zero" (5.2) and "in a sealed segment, the frames must run to a
  zero tail" (10): a segment sealed by a crash open ends at its seal offset; bytes after it are dead (R7).
- "Main segments have ids 1, 2, 3, ... with no gaps" (5.1) and "missing ids are `Corrupt`" (8.5): ids at or below
  the trim floor may be missing (R10).
- "If the observer panics ... the seq is not consumed" (6.2) and "a refused append ... (observer panic) takes no
  position" (README): the position is burned (R9).
- "No public constructor" for `Position` (11): `from_parts` exists (R2).
- Non-goals "deleting durable records by age" and "copy-on-write filesystems" (2); "room for later: `Truncated`"
  (5.7): replaced by R10 and R11.
- "Every reaper pass asks for a fresh reading" and the `reap_interval` terms of the clock bounds (9): now
  `clock_checkpoint_interval` (R13).
- "An empty journal uses two main segments (64 MiB)" (13): now one short segment and the spares (R8).
- The acceptance reading of the load target (16): deferred by the owner (D7); the next results report both readings.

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

Non-goals:
- Readers in other processes. One process owns the journal; others may only run the read-only inspector on a stopped
  journal.
- Deleting single durable records, or rewriting a segment to drop some of them. Whole old main segments can be
  dropped (retention, section 10).
- Encryption. The format reserves a codec field per frame (section 5.2).
- Replication, compaction, rewriting records, migration from other stores, Windows and macOS.
- Copy-on-write or compressing filesystems in their default mode (btrfs with copy-on-write on, ZFS, compressed
  f2fs). They work, but the pre-fill gives no benefit there and `ENOSPC` can reach the append path (section 6.3).
  btrfs with copy-on-write turned off for the journal directory is to be qualified (section 16).
- Network filesystems (NFS, SMB and the like). Open refuses them unless the consumer opts in (section 8).
- Reading a revision 2 journal with a v1 build (section 5.2).

Anti-goals (a failure even if it works):
- An append that waits on an fsync it did not ask for. The only waits are: the caller's own barrier, the optional
  unsynced-bytes cap (section 6.4, off by default), byte admission (section 6.1) and a spare that is not ready
  (section 6.3, counted).
- A silent truncation or skip of anything at or below the certified position.
- Certifying as durable anything that no sync of this generation, an earlier one or recovery has synced.
- An inspector or a read that changes files.
- Reusing a `Position` for a different record.
- An open that writes more than one short segment (1 MiB) of zeros, unless the consumer asked for it with
  `Prefill::OnOpen` or it is the fallback on a full disk (section 8).
- Deleting a main segment that is active, not certified durable, or above the durable trim marker.

## 3. Decisions already made

| # | Decision | Source |
|---|---|---|
| D1 | Build the crate. Revision 4 is built and merged. | Owner, 2026-12-05: "please continue through spec review cycles as if we are proceeding with our own library. Just pause before starting to build." Then: "Yes to build, but as a next step I want you to write a superpowers implementation plan and have that reviewed as well." |
| D2 | Positions carry a generation number; the type system enforces it. | Owner, 2026-12-05: "a generation number or other offset jump after restart is acceptable." Then, on the two options: "I prefer B2 ... Let the typing system do the work for you." |
| D3 | Sync interval configurable, default 100 ms; window stated as best effort. | Owner, 2026-12-05: "100ms power loss window is acceptable (up to 500ms), but presumably this should be configurable". Phase 0 measured 0.4-0.7 s under heavy fsync load. |
| D4 | Physical-deletion bound for reapable records is a target, not a hard guarantee. | Owner, 2026-12-05: "Flexible, can relax if it becomes an issue". |
| D5 | Reapable bodies live in separate side segments; the main log is the only authority (approach A1). | Owner, 2026-12-05: "I approve decision A1." |
| D6 | Appends never change file size or allocation: they write into segments filled with zeros and synced in advance. | Phase 0: a growing file stalls appends while it syncs (p99 51-104 ms); a pre-filled one does not (p99 1.5-1.9 ms, the no-sync floor). Measured, independently re-run. |
| D7 | Which reading of the load target counts (plain appends, or all appends with barriers) is deferred. The next build's results report plain-append and barrier-inclusive p99 again (section 21). | Owner, 2026-12-08: "Defer - let's revisit with numbers on the next build." |
| D8 | `Info` reports sync timing: a count, a total and a maximum sync-pass duration, so the benchmark can measure the real power-loss window (section 6.4). | Owner, 2026-12-08: "Accept - follow up" |
| D9 | The consumer controls when the zero-fill cost is paid (sections 6.3 and 8). | Owner, 2026-12-08: "All things being equal, I think the more control a library consumer has over when to "pay the file initialization penalty" required to allocate the initial file, the better. This is more or less a "pause the world" moment so it will depend app to app what is the best point for that to happen." |
| D10 | Distribution: a git dependency, not crates.io. | Owner, 2026-12-08: "Distro over git repo for now." |
| D11 | The calls open to correction (section 15) stay open until this revision has been reviewed. | Owner, 2026-12-08: "Discuss after next round of revisions." |

Asked by the owner on 2026-12-08, answered here: what the idle reap checkpoints buy. They bound how stale the
journal-clock reading on disk can be. After a crash, journal time restarts from that reading, so an expired record
cannot become readable again when the system clock is behind at the next open (section 9). R13 makes their interval
an option of its own.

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

- **B2, chosen: `Position = (generation, seq)`.** A new generation starts when a journal is created and at every
  open after an unclean stop (section 5.5). Sequence numbers are dense over the positions that survive; after a crash
  that lost an unsynced tail, the new generation reissues those sequence numbers, but with a new generation, so no
  `Position` value is ever reused. v1 started a generation at every open; revision 5 keeps the generation across a
  clean close (R6, proposal).
- B1: plain u64 that jumps forward after a crash, with a bound on how far the writer may run ahead of the certified
  position. Not chosen: the owner prefers an explicit generation and type enforcement.

### 4.3 Segment files

- **Chosen: fixed-size segments, filled with zeros and synced by a background preparer** under a temporary name, then
  renamed into place (D6). Costs extra disk writes (zeros, then data) and makes zero-filled tails normal, which the
  frame format must handle (section 5.2). Revision 5 adds short segments (1 MiB) for the places where an open needs
  a segment at once, and lets the consumer choose when full segments are filled (section 6.3, D9).
- Rejected: growing files (`O_APPEND`) and `fallocate` reservations; both stalled appends during syncs in Phase 0.
- Rejected in revision 5: trusting a spare that an earlier run prepared, after a crash. Its header says nothing
  about its body (review 3, B1). A crash open makes a new short segment instead (section 8).

## 5. On-disk format

### 5.1 Directory layout

```
<dir>/LOCK                    exclusive advisory lock (std File::try_lock), held for the journal's lifetime
<dir>/generations             header (salt) + append-only table of generation starts (section 5.6)
<dir>/main/<id:020>.seg       main segments, ids increasing with no gaps above the trim floor (section 10)
<dir>/reap/<id:020>.seg       reap side segments, ids increasing, never reused
<dir>/{main,reap}/*.seg.tmp   a spare being prepared; deleted at open
```

All integers are little-endian on disk (the encoded `Position`, section 11, is big-endian so it sorts). Checksums are
CRC-32C (Castagnoli), seeded with the journal's salt: a random u64 made when the journal is created, stored in the
`generations` header and in every segment header. A payload that happens to contain frame-shaped bytes therefore
cannot pass as a frame.

### 5.2 Segments and frames

Main segments have a fixed size (`segment_size`, default 32 MiB), except short segments: the first segment of a new
journal, and a segment that an open has to make, are 1 MiB (`SHORT_SEGMENT`, sections 6.3 and 8). A file's length is
its segment's size; segments of different sizes mix freely (v1 already kept old sizes after an option change). Reap
segments are small (`reap_segment_size`, default 1 MiB), except dedicated large-body segments (section 9). Each file
starts with a 64-byte header, then frames, then zeros.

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
| 1 `Record` | the record bytes | yes |
| 2 `ReapRef` | reap segment id u64, offset u64, body length u32, expiry unix nanos i64 (28 bytes) | yes |
| 3 `Checkpoint` | the state: certified position (generation u64, seq u64), its main segment id u64 and end offset u64; `reaped_through` u64; `next_reap_id` u64; journal clock reading i64 (section 9); `trimmed_through` u64 (revision 2). 64 bytes; v1 wrote the first 56. | no |
| 4 `Reaped` | reap segments with id <= N are intentionally deleted (u64); journal clock reading i64 (16 bytes) | no |
| 5 `GenerationStart` | generation u64, first seq u64, last surviving position of the previous generation (2 x u64), the `Checkpoint` state, flags u64 (revision 2). 104 bytes; v1 wrote 88 (the v1 state, no flags). | no |
| 6 `Withdrawn` (revision 2) | empty. The position in its head was given to an observer that panicked; no record has it (section 6.2). | yes |
| 7 `Trimmed` (revision 2) | main segments with id <= N are intentionally deleted (u64); journal clock reading i64 (16 bytes) (section 10) | no |

`GenerationStart` flags: bit 0, `SEALS`: the segment named by the state (`segment id`) ends at the state's `end
offset`; this frame opens the next segment, and the bytes of the named segment at and after that offset are dead
(section 8). All other bits are zero; a set unknown bit is `UnsupportedFormat`.

Reap frame (body): `magic u16 (0xD1A7) | reserved u16 | length u32 | generation u64 | seq u64 | crc32c u32 | body`.
It carries the position, which recovery and reads check against the `ReapRef`. The `ReapRef` carries no checksum of
the body: an unkeyed CRC of a short secret would outlive the secret in the main log.

Rules:
- Zeros never parse as a frame (non-zero magic). Zeros where a frame could start mean "end of written data", and are
  accepted as such only where sections 8 and 10 say. Every byte after the last frame of a segment is zero: the
  preparer fills with zeros, and a crash open zeroes a short torn tail (section 8, step 6). One exception: a segment
  sealed by a `GenerationStart` with `SEALS` ends at the seal offset, whatever its bytes say after it. Nothing ever
  parses those bytes as frames: not recovery, not a read, not the scan of step 5.
- Each main segment keeps room at its end for one `Checkpoint`, one `Reaped` and one `Trimmed` frame that only
  internal frames may use (192 bytes; v1 kept 136 for the first two), so the journal can still certify, reap and
  trim when the segment is full and no spare can be made. Where an internal frame goes, in this order (the first
  two are v1's behavior, for every internal frame and not only after an upgrade):
  1. into the data area of the active segment, if it fits;
  2. into the next segment, if a spare is ready: the writer rolls over, the new segment gets its opening
     `Checkpoint` as always, and the frame follows it (no record needs to move);
  3. into the reserve of the active segment, if the part kept for its kind is still free;
  4. otherwise there is no room: a `Checkpoint` is skipped and counted, a `Reaped` waits for the reaper's next
     pass, a trim returns `NoSpace`.
  So a rollover can be caused by an internal frame, not only by a record. The two marks follow the same order
  with one addition each, so that a clean stop near the end of a segment stays a clean stop. The close mark is
  never the opening frame of a segment: after a rollover it is the second frame, behind the opening `Checkpoint`
  (in v1 the close `Checkpoint` could become the opening frame and then carried no mark). If the close mark finds
  neither room nor a ready spare, `close` asks the preparer for a short segment (section 6.3) and waits for it;
  `close` is not on the append path. The open mark is written by `open`, before any thread runs; section 8, C7
  says where it goes. Only a disk too full for a 1 MiB segment leaves a close without its mark.
  From the upgrade on, the writer keeps 192 bytes free in every segment, whatever its header version. One segment
  per journal can have less: the one that was active at the upgrade, if v1 had already filled it to v1's limit.
  Its 136 bytes would hold a revision 2 `Checkpoint` (96 bytes) but not a `Reaped` (48) as well, and no
  `Trimmed`. The writer does not use them: when the frames of the active segment already end past `size - 192`, it
  treats every part of the reserve as used, so an internal frame that does not fit the data area goes into the next
  segment, or there is no room (a `Checkpoint` is then skipped, not written into the 136 bytes). That is the safe
  direction every time. The condition ends at the first rollover after the upgrade.
- Lengths are checked before any allocation: against `max_record` and against the bytes left in the segment.
- A frame never spans segments. `max_record <= segment_size / 2` (default 16 MiB, requirement 7). When the current
  segment cannot hold the next frame, the writer moves to the next segment; the rest of the old one stays zero. A
  short segment can be smaller than a record: the writer then moves on at once, and the next segment has the full
  size, so the record fits.
- The first frame of every activated main segment is a `Checkpoint` or a `GenerationStart` carrying the latest
  certified state. It bounds how far back recovery must look (section 8).
- An unknown format version, frame kind, payload size for a known kind or flag is `UnsupportedFormat`, never a torn
  tail.
- Seq-less frames carry seq 0, with two exceptions, both `Checkpoint` frames. The one that `close` writes last
  carries seq 1, the close mark (sections 9 and 12). The one that a clean open writes first carries seq 2, the open
  mark (section 8). A reader that does not know a mark sees an ordinary `Checkpoint`.

Format revision 2 (R17). The preparer of this revision writes header version 2; v1 wrote 1. This revision reads both
and reads every frame v1 wrote: a 56-byte `Checkpoint` has `trimmed_through` 0, an 88-byte `GenerationStart` has
flags 0. It always writes the revision 2 sizes, also into a version 1 segment that is still active after an upgrade:
the header version says which build prepared the file, not which frames it may hold. A v1 build that meets a version
2 header, a kind 6 or 7 frame, or a revision 2 payload size returns `UnsupportedFormat` (v1 checks the CRC, then
the kind and size), so it refuses loudly and never misreads. There is no way back to v1 once this revision has
opened a journal. The `generations` file keeps version 1; its layout does not change.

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
counter in `Journal::info()` records it); a `Reaped` frame is deferred to the reaper's next pass; a `Trimmed` frame
is refused and its trim returns `NoSpace` (section 10); `close` returns success without its final `Checkpoint`, so
the next open is a crash open.

### 5.5 Generations

Proposal (owner may correct), R6: a generation ends only when a run ends uncleanly. v1 started one at every open
(D2 allows either: "a generation number or other offset jump after restart is acceptable").

- A new generation starts when a journal is created (generation 1) and at every crash open (section 8):
  `g = max(last table entry, highest generation in any frame or segment header recovery read) + 1`.
- A create commits generation 1 by renaming a complete, fsynced `generations` into place, after `main/` and `reap/`
  are durable (section 5.6, gate 4 fix). A power loss during create leaves either no `generations`, and the next
  open creates the journal again, or a complete one with both directories, and the next open is a crash open.
- A crash open appends `{generation, first seq, crc}` to `<dir>/generations` and fsyncs it, then writes a
  `GenerationStart` frame and syncs it, before `open` returns. Open may fsync; appends do not.
- A crash between the two leaves a table entry with no `GenerationStart`; the next open is a crash open again and
  starts a higher generation. A `GenerationStart` with no table entry cannot happen (the table is synced first).
- A clean open (the valid prefix ends with the close mark, section 8) continues the generation and the sequence of
  the run that closed: it adds no table entry and writes no `GenerationStart`. It writes an open mark instead, so
  that a later crash is never mistaken for a clean close.
- Why a crash open always needs a new generation, even after a process kill that lost nothing on disk: positions the
  dead run had handed to observers or returned from `append` may not have reached the OS buffers, and the new run
  would issue them again. Why a clean close does not: `close` drains every accepted append and certifies it, so
  every position the run issued is on disk as a `Record`, a `ReapRef` or a `Withdrawn` frame, and the next seq is
  free. A run that failed leaves no close mark, so it ends its generation. A run dropped without `close` drains
  and writes the close mark on its own (section 12), so the next open is clean in the same generation; only a
  drop cut short by a process exit before the mark leaves none and ends the generation. One more case does: a
  `close` on a disk so full that the mark has no room in the segment and no short segment can be made for it
  (section 5.2). That close is complete and loses nothing, but the next open cannot tell it from a crash, so it is
  counted as an unclean stop.
- Sequence numbers continue from the last surviving position + 1. If the crash lost positions `seq 101..105` of
  generation 7, generation 8 starts at seq 101. `(7, 103)` is then a lost position; `(8, 103)` is a new record.
- What a consumer can read from it: a higher generation than the one it stored means the journal went through an
  unclean stop (or several) since, and a tail may have been lost. The same generation means nothing was lost and
  positions run on without a break, also across restarts. `PositionLost` keeps its v1 meaning: the position was
  issued in a generation that ended at a crash, at or after the first seq of the next generation.
- A table entry with a bad CRC is accepted as torn only if it is the last entry; the new entry is written over it
  (entries have a fixed size, so no truncate is needed), so it never stops being last. Any other damage is
  `Corrupt`. The inspector also cross-checks the table against the `GenerationStart` frames it reads; recovery does
  not need to.
- The table costs 32 bytes on disk and 16 bytes in memory per unclean stop (v1: per open). It is loaded at open. A
  crash loop adds one entry per attempt; that growth is unbounded but small. Trimming (section 10) never removes
  entries: they classify old positions.

### 5.6 The `generations` file

`header: magic "DLOGGEN\0" | version u16 | salt u64 | crc` then entries. Created, with `main/` and `reap/`, the first
time a journal is opened in an empty directory, in this order (gate 4 fix):

1. Make `main/` and `reap/` (each only if missing), then fsync the journal directory, also when both existed: an
   earlier create cut by a kill may have made them without a sync.
2. Write the table to `generations.tmp` and `fdatasync` it.
3. Rename it to `generations`. This commits the create.
4. Fsync the journal directory's parent, then the journal directory (the parent also when the directory existed
   before the open).

Anything a committed `generations` depends on is durable before the rename of step 3. POSIX gives no order between
unsynced namespace operations, even in one directory: without the fsync of step 1, a power loss replayed on btrfs
kept `LOCK` and a complete `generations` but neither `main/` nor `reap/`, and every later open failed. The parent
needs no fsync before step 3: if the journal directory's entry is lost, everything in it is lost too, which reads as
a power loss before the create. An unfinished create (no `generations`) is cleared first, before step 1: its valid
spares, temp files and `generations.tmp` are unlinked; if any was, `main/` and `reap/` (those that exist) and the
journal directory are then fsynced. With nothing to unlink, nothing is fsynced there. That is harmless: step 1
fsyncs the journal directory in any case, which makes the entries of an existing `main/` and `reap/` durable, and
their contents did not change. An existing `main/` with activated segments and no `generations` file is
`Corrupt`.

If the parent cannot be opened for its fsync because permission is denied (write and search, no read), that one
fsync is skipped: the caller owns the parent's entry, as with any directory it made; any other error, and any error
from the fsync itself, fails the open (gate 2 decision, for the owner to confirm).

### 5.7 Room for later

- `codec` per frame for encryption (requirement 30). A nonce derived from `(generation, seq)` is unique because a
  `Position` is never reused. That still holds with R6 and R9: a generation continues only when every issued
  position is on disk, and a withdrawn position is never issued again.
- Recycling trimmed segment files as spares without zeroing. Not in this revision: a recycled file would hold stale
  frames with valid checksums, and every rule that reads zeros as "end of data" would need the generation rule
  instead (the builder check of revision 2 found that contradiction once).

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
- Internal frames (`Checkpoint`, `Reaped`, `Trimmed`) bypass admission: they go to the writer in a priority slot
  that holds at most one pending request of each kind, served before the next batch. The writer replies with the
  frame's segment id and end offset, or "no room" (section 5.4), or `Closed` once the close request has been
  served (section 12), so the requester can wait for exactly that offset to be synced.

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
   it must be quick and must not block. If it panics, the panic is caught and the position is burned (R9; proposal,
   owner may correct): in place of the record the writer encodes a `Withdrawn` frame with that position, the caller
   gets `ObserverPanicked { position }`, and the next request gets the next seq. No reap body is written, and a
   dedicated reap segment the request held is deleted. The frame always fits: step 1 made room for the record's own
   frame, which is at least as long. The frame is written, published and synced like a record's, so the position is
   visible as a gap and becomes durable as one. Why: the observer may already have stored the position or handed
   it to another task. v1 refused the append and gave the same seq to the next record, so such a stored position
   came to name a different record; a consumer reproduced that. A burned seq keeps the sequence dense: the position
   exists, as a gap, like an expired record. Crash cases: a `Withdrawn` frame lost with an unsynced tail is like any
   lost position (`PositionLost`, and the new generation issues the seq again under a new `Position`); one that
   survives a kill is a gap forever. A write error on it fails the journal like any write error.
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

- A preparer thread makes spares: up to `spare_segments` (default 1) in `main/` and, with a TTL, one in `reap/`. For
  each: create `<id>.seg.tmp`, write the header and zeros up to the segment size in 1 MiB chunks with an `fdatasync`
  every 8 MiB (so the fill never builds a large dirty backlog that throttles the writer), `fdatasync`, rename to
  `<id>.seg`, fsync the directory. Only then is it eligible.
- Rollover: the writer takes the next spare, writes the activation fields into its header, writes the opening
  `Checkpoint` (section 5.2), and continues. No file creation, size change or directory fsync on the append path.
- If no spare is ready, the writer waits for one. This is the one case where an append waits on disk work it did not
  ask for; `Info` counts the waits and their total time.
- `ENOSPC` in the preparer is not a failure: the half-written `.tmp` is deleted and the preparer retries with backoff.
  It reports "disk full" (distinct from "not ready yet") so the writer can set the `full` flag of that kind when it
  needs that spare (step 1 of section 6.2); the flag clears when a spare of the same kind is ready again (a ready
  reap spare never clears a main shortage).

**Short segments.** Two places need a main segment before `open` can return: a new journal, and a crash open that
cannot continue in the old segment (section 8). Both make a short segment of `SHORT_SEGMENT` = 1 MiB (the smallest
legal `segment_size`) in the opening thread, with the preparer's own steps: temporary name, header, zeros,
`fdatasync`, rename, directory fsync. So no open waits for a full fill. A short segment is an ordinary segment in
every other way. The writer leaves it at the first frame that does not fit, for a full-size spare.

**When the fill is paid (R8, D9).** `Options::prefill`:

| Mode | When spares are filled | What `open` waits for |
|---|---|---|
| `Prefill::Background` (default) | By the preparer, whenever fewer than `spare_segments` are ready: after open and after each rollover. | Nothing beyond a short segment (new journal or crash open). |
| `Prefill::OnOpen` | As `Background`. | `open` returns only when the spares are ready. A consumer that wants its pause at start pays it here. |
| `Prefill::Explicit` | Only when the consumer calls `Journal::prepare()`, or when an append needs a spare and none is ready. | Nothing beyond a short segment. |

`Journal::prepare()` is blocking. It returns once `spare_segments` main spares and, with a TTL, one reap spare are
ready; it returns at once when they already are. Errors: `NoSpace` (the disk is full), `Failed`, `Closed`. It works
in every mode. With `Explicit`, nothing refills a spare after a rollover used it: the consumer calls `prepare()`
again at a moment it chooses, or the next rollover waits. `Info` reports `main_spares_ready`, `reap_spare_ready`,
`spare_waits` and `spare_wait_time`, so a consumer can see the state and what its choice cost.

**When an append waits for a spare.** Exactly then: its frame does not fit the active main segment and no main
spare is ready; or, for a reapable record, its body does not fit the active reap segment (or its expiry is past
that segment's `expires-at`) and no reap spare is ready. Every append queued behind it waits too. A large reapable
record waits for its dedicated segment before it is accepted (section 6.1), so others do not wait for that.

When that starts to happen (inferred; section 21 measures it). Let `S` be `segment_size`, `R` the preparer's fill
throughput in bytes per second and `W` the append rate in frame bytes per second.
- Steady state, `Background`: a fill starts at each rollover and takes `S / R`; the active segment lasts `S / W`.
  Appends wait when `W > R`, whatever the segment size. Every byte is written twice, so `R` is also the ceiling
  for sustained throughput.
- A burst waits when it is larger than the room left in the active segment plus `S` times the spares ready.
  `spare_segments = 2` absorbs a burst of up to `2 S`.
- After an open that made a short segment: appends wait when more than about 1 MiB arrives before the first full
  spare is ready, `S / R` after open. `Prefill::OnOpen` moves that wait into `open`.
- `Explicit` without a `prepare()` call: every rollover waits `S / R`.
- `R` is not measured by this project yet. A consumer measured one 32 MiB fill and sync at 0.05 to 0.6 s on a quiet
  machine (about 50 to 600 MiB/s) and at 1.2 to 3.2 s under heavy CPU and fsync load (about 10 to 27 MiB/s). With
  records of a few hundred bytes and tens of appends per second, `W` is a few KiB/s: such a journal never waits in
  steady state. The Phase 0 max-throughput run pushed about 100 MB/s, which is above `R` under load: there the fill
  rate sets the pace.

**Copy-on-write filesystems (R11).** On a copy-on-write or compressing filesystem, overwriting zeros allocates new
blocks, so the pre-fill buys nothing and a write into a spare can fail with `ENOSPC`; that is a write failure
(section 7). btrfs with copy-on-write turned off for the journal directory (`chattr +C` on the empty directory;
files made in it inherit the flag) overwrites in place, like ext4, until a snapshot shares the blocks; this is
inferred and section 16 qualifies it. The journal does not set the flag itself (section 23). Open reports the
filesystem type (read from `/proc/self/mountinfo`) and its class in `Journal::info()`; the documentation lists the
qualified ones.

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
- What a barrier certifies: that the prefix up to and including the position is on stable storage. The position
  itself may be a gap. A barrier on a withdrawn position (section 6.2) returns `Ok` once its `Withdrawn` frame is
  synced (R9; proposal, owner may correct), like a barrier on a reapable record that expires while it waits. The
  other choice, an error, would need a set of withdrawn positions in memory, would give a different answer after a
  reopen (the position is then an ordinary durable gap), and adds nothing the caller does not already have: its own
  `append_observed` returned `ObserverPanicked` with the position. A barrier on a trimmed position returns `Ok`
  (section 10). A barrier on a position that was never issued returns `UnknownPosition` at once (section 11).
- Sync timing (D8, R16). The sync thread measures every pass with the injectable monotonic clock and adds to
  counters that `Info` reports (section 13). Pass time runs from the capture of step 1 to the end of the last
  `fdatasync` of step 2. Exposure is measured per certifying pass. The writer keeps one note: the time of the
  oldest record write that no certifying capture has covered yet. It sets the note when it writes a record frame
  and the note is empty. Only a capture that leads to a certify takes the note and empties it; that pass adds the
  time from the note to its publish of `durable`. A pass that only runs `fdatasync` for an internal frame (the
  kick of section 5.4) makes no certifying capture and leaves the note alone, and so does a write of an internal frame.
  Otherwise such a pass would restart the measurement and the window would be reported too short. The maximum
  exposure is the longest time any record was visible but not durable: the power-loss window as it really was. The
  cost is one clock read per certifying pass and one per first record write after it, under a lock the writer
  already holds.
- With the size trigger, a power loss takes at most about one `fdatasync` duration of appends plus
  `sync_trigger_bytes` on a healthy disk; on a disk whose single fsync takes seconds, more (best effort, D3). There
  is no cap that makes appends wait: the owner chose a trigger, as log systems commonly pair a size trigger with a
  timer.

## 7. Failure handling (sticky)

The journal has one state cell: `Open`, `Closing`, `Closed` or `Failed(cause)`. `Failed` is set by the first of: a
failed or short write by the writer, a failed `fdatasync` or directory fsync by the sync thread, the reaper or
recovery, a failed header activation, a failed step of the `Reaped` or `Trimmed` sequence, a panic or unexpected
exit of any internal thread (each runs under a guard that sets `Failed` on unwind or return), or a reply channel
lost inside the journal.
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
(requirement 13). It also reads the 64-byte header of every main segment that is left (its activation names the
segment's first position) to build the catalog: 3,200 small reads for 100 GiB of history in 32 MiB segments.

What an open writes depends on how the last run ended (R5, R7, D9):

| Open | Writes | Syncs |
|---|---|---|
| New journal | the `generations` file; one short segment (1 MiB of zeros); a `GenerationStart` | about 4 `fdatasync`, 4 directory fsyncs (one added by the gate 4 fix, section 5.6) |
| Clean open (the last run closed cleanly) | one range: the internal frames since the last record (the close mark is the last), an open mark, and zeros up to 4 KiB after the close mark | 1 `fdatasync`, 2 directory fsyncs with nothing pending |
| Crash open | the table; the rewrite of step 7 (bounded by the data unsynced at the crash); at most 1 MiB of zeros with R7, up to one segment without it; a `GenerationStart` | 4 to 6 `fdatasync`, 5 to 7 directory fsyncs |
| Any, with `Prefill::OnOpen` | also the spares: `spare_segments x segment_size` of zeros, and the reap spare | one `fdatasync` per 8 MiB |

v1 wrote zeros over the rest of the active segment at every open, up to one whole segment, and dropped and remade
the spare. A consumer that opens the journal at every process start measured about 0.6 s for a reopen on a quiet
machine and 1.2-3.2 s for a first open under load, with 32 MiB segments. The counts above are from the design
(inferred); section 21 measures the times.

Steps 1 to 5 read and decide. They change nothing on disk. Then the open is either clean or a crash open.

1. Check the filesystem, then take `LOCK`.
   - Filesystem (R12; proposal, owner may correct): open reads the filesystem type of the journal directory, or of
     its nearest existing ancestor, from `/proc/self/mountinfo`, before it creates anything. A network or
     host-shared type is refused with `UnsupportedFilesystem { path, fs_type }` unless
     `Options::allow_network_fs` is set. The types: `nfs`, `nfs4`, `cifs`, `smb3`, `smbfs`, `9p`, `virtiofs`,
     `ceph`, `afs`, `ncpfs`, `lustre`, `gfs2`, `ocfs2`, `glusterfs`, `fuse` and every `fuse.*` (not `fuseblk`).
     Why: on these, `fsync` may return before the data is on the server's disk, errors can arrive late, the
     advisory lock may not hold across hosts (two hosts could open one journal), and unlinking an open file can
     behave differently. None of it is qualified. With the option set the journal opens and gives no power-loss or
     two-host guarantee. An unknown type, or no readable `mountinfo`, opens as before. The check uses the type name
     because `std` has no `statfs` and the crate has no `unsafe`; for reference, the `statfs` magics of the main
     ones are NFS `0x6969`, SMB2 `0xFE534D42`, CIFS `0xFF534D42`, 9p `0x01021997`, FUSE `0x65735546`, Ceph
     `0x00C36400` (from the Linux headers; to be checked when built). `inspect` does not check.
   - Take `LOCK` with `try_lock` (fail `Locked` at once) before reading or changing anything inside the
     directory. Keep the handle until the journal is fully shut down.
2. Load `generations` (salt, table). Every segment header read later must carry this salt; a different salt is
   `Corrupt`.
3. List `main/` and read every header together with the frame that follows it. Find the last activated segment
   (valid header, non-zero activation); its first frame is a `Checkpoint` or a `GenerationStart`. If that frame is
   damaged, step back one segment at a time; the first valid one gives a lower bound on the certified position.
   Its `trimmed_through` is not used here: the trim floor comes only from the frames of the walk at or below the
   final E (step 5b). A floor taken from an opening frame beyond E could name a `Trimmed` frame that was lost with
   the tail of the segment before, and step 8 would then unlink without a durable marker. A header with a bad CRC is
   not a legal power-loss state (activation is a single-sector overwrite of a synced header). Decode order: header CRC
   first, then version; a frame with a valid CRC and an unknown kind, size or flag is `UnsupportedFormat`. Seals: when
   the opening frame of segment `n + 1` is a valid `GenerationStart` with `SEALS`, segment `n` is sealed at the offset
   X the frame names. The frame must name segment `n`, and X must be on an 8-byte boundary inside it; anything else is
   `Corrupt`. If segment `n` is not part of the walk (it was trimmed, or it is a trim leftover below the walk start),
   its size cannot be checked and need not be: the frame must still name `n` and an 8-byte boundary, the seal is
   applied to nothing, and the `GenerationStart` is read as an ordinary opening frame. If the walk does start in or
   below a leftover `n`, the file exists and the full rule holds. (Gate 5: a build without R7 never gets here; step 9
   says what it does with a `SEALS` flag.)
4. Walk frames forward, through the later activated segments. Where the walk starts: at the start of the segment
   holding that certified position, W; if a file is missing between W and the last activated segment, at the
   bottom of the unbroken run of existing segments that ends at the last activated one (R10). A
   trim can remove that segment legally: the opening frame of the last activated segment carries the certified
   state from before its rollover, which usually lies in the segment before, and a trim may drop every segment
   below the active one once the certified prefix ends in it. The same holds after stepping back in step 3. Step 5c
   checks that a durable trim explains the gap. The walk takes its first seq from the header of the segment it
   starts in, as v1 does. (The inspector starts at the lowest segment that exists.) Frame lengths are bounded by the
   bytes left in the segment, not by the current `max_record` (the option may have shrunk since). A frame continues
   the valid prefix only if its CRC is valid, its generation equals the current one (a `GenerationStart` raises it,
   and must be strictly higher; one that opens a segment must also be at least the generation in that segment's
   header), and, for `Record`, `ReapRef` and `Withdrawn`, its seq is the previous seq + 1. Frames without a seq
   (`Checkpoint`, `Reaped`, `Trimmed`, `GenerationStart`) carry seq 0 (1 and 2 for the marks, 5.2) and do not take
   part in the seq rule. Every `Checkpoint` and `GenerationStart` met raises the certified position,
   `next_reap_id`, `trimmed_through` and the clock reading; every `Checkpoint`, `GenerationStart` and `Reaped`
   raises `reaped_through`; a `Trimmed` raises `trimmed_through`. How the walk leaves a segment:
   - A sealed segment ends at its seal offset X. The walk must arrive exactly at X; it does not look at the bytes
     there. If it stops before X, or a frame crosses X, that is `Corrupt`: the sealing `GenerationStart` certified
     everything below X. The walk goes on with that `GenerationStart`, which must name the next seq as its first.
   - An unsealed segment ends where zeros begin, or where no frame head fits. Zeros continue the prefix into the
     next segment only if the rest of the segment is zero and the next segment's activation `first seq` equals the
     next seq. If the next segment's header has the current generation, it is a rollover. If it has a higher one,
     an open made it, and the walk enters it only through a valid `GenerationStart` as its first frame. Without
     one (a crash inside that open) the walk ends in the old segment.
   The walk notes whether the last frame it accepted is the close mark.
5. Where the walk stops is the end of the valid prefix, E. Then, after the whole walk, in this order:
   - a. If E is below the certified position, it is `Corrupt { segment, offset, position, detail }`.
   - b. A `ReapRef` in a main segment at or below the final `trimmed_through` K is not checked, here or by the
     damaged-header rule of step 8 or the rewrite of step 7: its segment is a trim leftover, gone with its records,
     and its body may be reaped already (gate 3 decision, for the owner to confirm). Each other `ReapRef` at or
     below the certified position must point into a reap segment that exists with a valid,
     activated header (with `expires-at` at or above the `ReapRef`'s expiry) and a body frame whose position
     matches, or into one covered by `reaped_through`. Otherwise `Corrupt`. Above the certified position, a failed
     check (including a reap header that still reads as spare) ends the valid prefix there: E moves down to that
     frame. The walk keeps the values it raised per frame, and the final certified position, `reaped_through`,
     `trimmed_through` and clock reading are those of the frames at or below the final E. A `Trimmed` frame above
     such a cut counts for nothing. That loses no trim: every sync pass, a kick-only one included, syncs reap
     segments before main segments, so a synced `Trimmed` frame has the body of every earlier `ReapRef` on disk and
     no cut can lie in front of it; a `Trimmed` frame that was not synced has unlinked nothing (section 10).
   - c. Missing main segments. With K the final `trimmed_through`: a main segment id may be missing only at or
     below K. If the walk started above the segment step 3 named, every id from that segment to the one below the
     walk start, missing or not, must be at or below K; otherwise a segment was lost and it is `Corrupt`. Segments
     at or below K that still exist are trim leftovers (a crash between the marker and the unlink). Any subset of
     them may be left: a trim unlinks lowest id first, but nothing here relies on a power loss keeping unlinks
     that were not fsynced in that order. The walk start of step 4 is chosen so that the walk never crosses a
     hole; a walk that started in a leftover read intact data and is valid. Above K: missing ids, damaged headers,
     spare headers between activated segments, and non-zero bytes that are not frames are `Corrupt` at or below the
     certified position; above it they end the prefix. If no remaining segment has a valid opening frame and segment 1
     is missing, nothing proves a trim: `Corrupt`. An empty `main/` is `Corrupt` when some `generations` entry
     starts above seq 1: a crash open writes such an entry only when it found records, so a segment held them and
     every one is gone. Entries at seq 1 alone prove nothing: a create cut before its first segment, and each crash
     open after it cut the same way, add such an entry (seq 1 of a new generation), so that state must still open.
     The gate 3 brief asked for `Corrupt` whenever the table has more than its first entry; that rule refuses a
     create cut twice. The rule above leaves one gap: a loss of every segment of a journal whose every generation
     starts at seq 1 still opens, empty (gate 3 decision, for the owner to confirm).
   - d. The tail check. Conditions a to d of "Clean or crash" below use only what the walk has read. If they hold,
     read the clean probe (condition e). If the probe is all zero, the state is clean and the tail check is done.
     In every other case run the full scan: the remaining bytes of E's segment and of every later segment,
     whatever its header says, at every 8-byte boundary, for a valid `Checkpoint` or `GenerationStart` (salted
     CRC) naming a position above E. If one exists, records below its certified position were lost: `Corrupt`.
     The scan never reads a sealed tail: E's segment is never a sealed one.
   Nothing is changed before this step completes. Inspect mode stops here; it always runs the full scan.

**Clean or crash.** The state is clean only if all of these hold. Otherwise it is a crash state. Calling a clean
state a crash is always safe (it costs a crash open and a generation); the conditions exist so that a crash is never
called clean.

- a. The last frame the walk accepted is the close mark, and E is its end.
- b. The mark certifies the last position of the walk. Its certified end offset may lie in an earlier segment than
  E: an internal frame can cause a rollover (section 5.2), and so can the mark itself.
- c. E's segment is the last activated one, and every main segment after it has a valid spare header with this
  journal's salt.
- d. The `generations` table has no torn last entry, and its last generation is the walk's generation.
- e. The clean probe: the bytes from E to `min(E + 1 MiB, end of the segment)` are all zero.

### Clean open (R5, R6)

- C6. Delete temporary files. Keep the spares that are usable: consecutive ids after E's segment, the size the
  options ask for, at most `spare_segments` (and one reap spare of the right size when a TTL is set). Unlink the
  others. Fsync a directory if anything in it was removed. Trim leftovers stay until C8.
- C7. Write in place from the certified end offset to `min(E + OPEN_PAD, end of the segment)`, then `fdatasync`.
  Almost always that is one write and one `fdatasync` in one segment. It holds three things. First, the bytes
  from the certified end offset to E as the walk read them. The certified end offset is the end of the last
  record, so this range holds every internal frame written since: `Checkpoint`, `Reaped` and `Trimmed` frames,
  the marks of earlier clean restarts without a record between them (192 bytes per restart), and the close mark
  as the last. It is small after a busy run and grows by one `Checkpoint` per `clock_checkpoint_interval` while a
  journal with unreaped records sits idle. If the range crosses a rollover, it is written with step 7's rule (the
  earlier segment to its end, the later one from its header) and each segment gets its `fdatasync`. Second, the
  open mark: a `Checkpoint` with seq 2, the close mark's state and a fresh clock reading. Third, zeros from the
  end of the open mark, or from E when the mark goes elsewhere, up to `E + OPEN_PAD`. `OPEN_PAD` is 4 KiB; a
  compile-time check holds it at or above the longest frame an open writes (case 1 below says why).
  Where the open mark goes. At E, if it fits the data area; like v1's `GenerationStart`, it does not use the
  reserve. Otherwise into the first kept spare: `open` activates it (this generation, the next seq) with the open
  mark as its opening frame, and one more `fdatasync`. With no kept spare, `open` makes a short segment for it as
  step 9b does. If that fails because the disk is full, `open` fails with `NoSpace`; the inspector still reads
  the journal. A clean open therefore never turns into a crash open for lack of room, and a loop of clean
  restarts that writes 192 bytes per cycle rolls over like any other writer. A crash inside the activation leaves
  an activated segment without a valid opening frame behind the close mark: condition c then fails, and the next
  open is a crash open. Then fsync `main/` and `reap/`.
- C8. Leftovers, after C7's sync and never before it. Unlink the main segments at or below `trimmed_through` that
  still exist, lowest id first, and fsync `main/` (the reason is in step 8). Then the reap segments: step 8 below,
  except that a kept spare stays.
- C9. Start the threads with the generation and the next seq of the run that closed. No table entry, no
  `GenerationStart`. `durable` is the last position. Journal time starts at `max(system clock, R)` (section 9).
  The preparer gets the kept spares as ready.

Why skipping the zeros is safe. v1 zeroed on every open for one reason (gate 3 review M1): zeros in the page cache
prove nothing. If an earlier open zeroed a torn tail and the sync of those zeros failed, the cache reads zeros that
are not on disk; a run that certifies on top of them loses to a power loss that brings the stale tail back. The
clean open does not read the tail to decide. It rests on an invariant and on the two marks.

- **Tail invariant.** While a journal is open, every byte of the active main segment above the writer's frontier,
  and every byte of a ready spare after its header, is zero on stable storage. It is established by an `fdatasync`
  that returned success before the bytes could be used: the preparer's, for a spare and for a short segment; the
  crash open's, when it zeroes a short tail; the clean open's, for the pad after its open mark. It is kept because
  the writer writes only at its frontier, forward, and moves on only into a spare.
- **The close mark is the last write of its run** (section 12). So at a clean close the frontier is E, and the
  bytes above E are zero on disk.
- **The open mark is the first write of the next run, synced before anything else can be written.** From then on
  the prefix on disk does not end with a close mark, until that run closes cleanly itself. So a close mark at the
  end of the prefix means: no run has written since.

The cases:

1. A failed zeroing sync (the M1 case). Only a crash open zeroes a tail. If the sync of its zeros fails, `open`
   returns the error and no run starts; the cache then shows zeros that are not on disk. The next open in the same
   boot meets one of two states:
   - The prefix does not end with a close mark. It is a crash state again, and the open zeroes and syncs again.
   - The prefix ends with a close mark (review round 1, M1). With zeros in the cache, conditions a to e hold, and
     the open is a clean one, on top of bytes that are not zero on disk. A lemma bounds them: *the bytes on disk
     after a close mark that still ends the prefix are zero, except for pieces of single frames written at E, all
     below `E + 136`.* Proof: when the mark was written, the tail invariant held, so everything above E
     was zero on disk. After a close mark of this revision only an open writes, and an open writes one frame at
     E before anything else can write: an open mark (96 bytes), a `GenerationStart` (136 bytes), or the
     `GenerationStart` of a v1 build (120 bytes). A run of a v1 build is the one exception: it could write one
     `Reaped` frame (48 bytes) at E after its mark and exit without syncing it (section 12). That is also a single
     frame at E, and a v1 run has no request slot for anything more. If such a frame reached the disk whole, the
     mark no longer ends the prefix. If it is torn, its pieces lie below `E + 136`, whichever of these wrote there
     and however often. A later open that zeroes them and fails to sync leaves exactly those pieces. C7
     covers them: its one write puts the open mark and then zeros up to `E + OPEN_PAD` over that range, and its
     `fdatasync` must succeed before the open returns. So after C7 nothing stale is left above the frontier, and
     the tail invariant holds on disk again. Without the pad, up to 40 bytes of a torn `GenerationStart` would stay
     above a 96-byte open mark: never a whole frame, so no record could be lost, but the invariant would be false.
   A close mark is written only by a run whose open succeeded, which means the bytes above its frontier were zero
   on disk when it started.
2. A close mark above stale bytes. Stale bytes above a mark need a run that wrote above the mark's offset. A run
   before the mark's own run cannot have left any: a crash open between them zeroed or sealed its tail, or that run
   closed cleanly below the mark. A run after it wrote and synced its open mark first, so the mark is no longer
   the end of the prefix: a power loss in that run leaves the open mark on disk, and the next open is a crash open.
3. The close mark's own sync failed (the journal failed in its last step). The mark is in the cache, perhaps not
   on disk. An open in the same boot reads it, and C7 writes it again, which makes its pages dirty, and syncs it;
   if that sync fails, the open fails and nothing starts. After a power loss the mark is gone and the state is a
   crash state. The records below the mark do not depend on it: a `Checkpoint` is written only after the sync of
   what it certifies returned (5.4).
4. A crash inside the clean open. Before the open mark is written, nothing changed. After a kill with the mark in
   the cache, the next open is a crash open. After a power loss the mark is on disk, or absent, or torn: a torn one
   is non-zero bytes after E, which condition e turns into a crash state. If the `fdatasync` fails, the open
   fails; the mark stays in the cache and the next open is a crash open, whose step 7 rewrites what it accepts.
5. A kept spare. It was made, synced and renamed by a preparer, and never activated since: an activation moves the
   active segment into it, and then a later close mark sits in it or after it, against condition c. The case that
   made v1 drop every spare (review 3, B1: an activated segment whose header page was lost reads as a spare with
   stale frames) needs a power loss, which leaves no close mark at the end; the crash open still drops every spare.
   A kept reap spare needs one more step (gate 2 race fix). A reap segment activated by a run that was killed, and
   that no sync had reached, keeps its activation in the page cache only; a later clean run never writes to it, so
   its close never syncs it, and a power loss after that close can bring back the spare header over a stale body.
   Step 8 deletes every such segment at the crash open, so each reap segment left activated after any open has its
   header on disk, and a reap header that reads as spare at a clean open is one a preparer made.
6. A directory change that was not made durable. C7 fsyncs both directories before any thread starts, as step 7
   does.

Limit. The clean open reads 1 MiB after E instead of scanning the whole tail and the spares. Media damage that
zeroes the open mark of a later run, and everything for 1 MiB after it, while frames beyond that survive, would let
this open continue at E without an error. v1 has a limit of the same kind: damage confined to the last frames of
the log reads as a torn tail. Scanning the whole tail instead costs a read of up to one segment at every open;
section 23 lists the choice.

### Crash open

6. Repair. Rewrite the whole `generations` table in place and `fdatasync` it (after a failed sync the table's
   pages may be clean in the cache but missing on disk; the table is small). Unlink every main segment after E's,
   spares included, highest id first, with an fsync of `main/` after each unlink but the last (unlinks that were
   not fsynced may persist in any order: a lower one kept and a higher one lost would leave a hole below an
   activated segment, which step 5c reads as a lost segment; found by the gate 3 fix's crash driver, gate 3
   decision, for the owner to confirm); delete temporary files; fsync `main/` and `reap/`. Trim leftovers stay
   until step 8. A spare's header says nothing about its body after a crash, so no spare survives a crash open.
   Then the tail of E's segment, `T = size - E`. Gates 1 to 4 build the first rule only; R7 (gate 5) replaces
   it with the second:
   - Without R7: write zeros over every byte after E, whatever `T` is and whatever the page cache shows, and
     `fdatasync` (the M1 rule, as v1).
   - With R7: if `T <= SHORT_SEGMENT`, zero and sync as above. If `T > SHORT_SEGMENT`, leave the tail as it is;
     step 9 seals the segment at E.
7. Recovery sync: rewrite in place every byte range recovery accepted above the certified position (frames, main and
   reap segment headers in that range, and the reap body frames those `ReapRef`s point to; an unsealed main segment
   before E's is rewritten to its end, zeros included; E's segment up to E), then `fdatasync` every main segment
   from the one holding the certified position to the one holding E, every reap segment referenced in that range,
   and both directories. Nothing at or after a seal offset is ever read or rewritten. Two cases need this step.
   After a process kill, the dead process's writes may still be dirty in the page cache, and nothing else will ever
   sync them. After a failed `fdatasync` (section 7), the pages may be clean in the cache but missing on disk, and
   only a rewrite makes them dirty again. Without this step the new generation would certify on top of data that
   is not on disk. The rewrite is bounded by the unsynced data at the crash.
8. Leftovers, after step 7 and never before it. First the trim leftovers: unlink the main segments at or below
   `trimmed_through` that still exist, lowest id first, and fsync `main/`. The order matters (review round 1, B1). The
   `Trimmed` frame that names them may have been accepted from the page cache alone: a kill came after the frame was
   written and before its sync, so the trim itself had unlinked nothing. Step 7 is what puts that frame on disk. An
   unlink before step 7, made durable by a directory fsync, followed by a power loss, would leave the files gone and
   no marker: every later open `Corrupt`. v1 orders reap cleanup after the recovery sync for the same reason. Then the
   reap side segments: delete those with id <= `reaped_through` that still exist (a crash came between the marker and
   the unlink, or the unlink was not durable), and those whose header was never activated (no accepted `ReapRef` can
   name one: step 5 ends the prefix before a `ReapRef` whose reap header reads as spare, and such a stale body is a
   secret to delete), and those activated above the certified position (the activation's generation and first seq
   are above it) that no `ReapRef` in the valid prefix names, and those whose header does not parse and that no
   `ReapRef` in the valid prefix names; fsync `reap/`. An activated segment of the second kind holds only orphan
   bodies (a `ReapRef` that names it is above the certified position, so it is in the walk or lost), and its
   activation may be in the page cache alone: a kill between the body write and its `ReapRef`, before any sync of
   that segment, leaves exactly that, and step 7 rewrites only the segments that accepted `ReapRef`s name. Kept, a
   power loss in a later run could revert its header to the spare's over a stale body, and a clean open would keep
   it as its reap spare (C6). A segment activated at or below the certified position has its header on disk: the
   writer activates it before it writes the record whose seq is its first seq, so the sync that certified that seq
   synced the header too. A header that does not parse is deleted when no walked `ReapRef` names its id and either
   its id is at or above the `next_reap_id` of the checkpoint the walk starts from (the id was not allocated when
   that checkpoint was written, so no `ReapRef` before the walk can name it), or a walk of the main segments before
   the walk start, from segment K + 1 (K is the final `trimmed_through`; the leftovers are gone by now and are never
   read) with the rules of step 4, reads every `ReapRef` there and none names it. Deleting it then loses nothing: no
   record that is left has its body there (a `ReapRef` in a trimmed segment is gone with its segment). That walk
   reads the older history once, only for such a header, so its cost is paid rarely. If it cannot reach the walk start
   (damage or a gap in that history), nothing can be ruled out. Any other damaged header, and any header with another
   journal's salt, is `Corrupt`. This covers every torn activation, a dedicated segment activated after a higher id
   (section 9) included: a crash cuts an activation only while the `ReapRef`s to it are above the certified position,
   and the checks of step 5 end the prefix before the first of them. Bit rot in the header of a reap segment that
   no record in the valid prefix references reads the same way and is deleted too; it held no body anyone can read,
   so nothing is lost (the inspector reports it). No reap segment is resumed: the writer activates a new one for
   the next reapable append. The next reap id is `max(next_reap_id, highest id on disk + 1, reaped_through + 1,
   highest id named by any walked ReapRef + 1)`, counted before any deletion, `.tmp` files included.
9. Start the new generation. First fsync the journal directory's parent and the journal directory, whatever
   earlier opens did: a create cut by a kill or a failed directory sync may have left the entries of the journal
   directory, `generations`, `main/` and `reap/` in the page cache only, and a power loss after this open certified
   records would then lose the journal (generation 1 issued again, or `Corrupt`). v1 had this gap too. The parent's
   fsync is skipped as in section 5.6 when its open is refused with a permission error (gate 2 decision, for the
   owner to confirm). Then append the table entry and fsync it (section 5.5). Then place the
   `GenerationStart`, which certifies everything up to E, and `fdatasync` it:
   - a. The tail was zeroed and the frame fits the data area of E's segment (the reserve does not count, as in
     v1): write it at E, flags 0. The writer continues in E's segment.
   - b. Otherwise make a short segment with the next id (section 6.3), write its activation (the new generation,
     the next seq) and the `GenerationStart` as its first frame. Without R7 this is the case "the tail was zeroed
     and the frame does not fit": flags 0. (v1 took a new full-size segment here; the short one is R8's.) With R7
     it is also the sealing case: the frame has `SEALS` when the tail was left as it was, and E's segment then
     ends at E for good.
   - c. If the short segment cannot be made because the disk is full: without R7, `open` fails with `NoSpace`
     (the tail is already zero and the frame does not fit). With R7 and an unzeroed tail, fall back first: write
     zeros over the whole tail, `fdatasync`, then case a; if the frame does not fit either, `NoSpace`.
   A build without R7 never writes `SEALS`. If it reads a `GenerationStart` with that flag, it returns
   `UnsupportedFormat`, under the rule for unknown flags (section 5.2): the bit is named in the format, and a
   build accepts it only once it implements the seal. No journal has the flag unless a build with R7 opened it.
   Then start the threads: preparer, writer, sync, reaper. The reaper runs a pass at once (section 9). The preparer
   fills full-size spares as `Options::prefill` says.

How the seal answers the earlier findings (R7):

- **Nothing depends on the bytes after the seal.** v1 had to make the tail zero on disk because later opens and
  reads looked at it: a zero tail meant "end of data". A sealed segment ends at a recorded offset instead. No walk,
  read, scan or rewrite touches the bytes after it, in the page cache or on disk, so the M1 problem (cache and disk
  disagree about the tail) has nothing to act on. One example of what the tail can hold: a `ReapRef` whose body
  check failed at the crash open, so the prefix ended in front of it. After its reap segment is reaped, that
  `ReapRef` would pass the check. v1 erased it; the seal makes it unreachable.
- **No old byte is trusted.** The segment that continues the log is new: made, filled and synced inside this open.
  Review 3 (B1) showed that a spare from before the crash cannot be trusted by its header, so it is not used.
- **A crash before the `GenerationStart` is synced** leaves the crashed state, plus step 7's rewrite of accepted
  bytes, plus perhaps a short segment with an activated header and no valid first frame. The next open finds no
  seal. Its walk does not enter that segment (step 4), ends in the old one, unlinks the short one in step 6 and
  starts over.
- **A crash after it** leaves a sealed segment and a short one. The next open's E lies in the short segment, whose
  tail is at most 1 MiB: step 6 zeroes it in place and case a continues there. A crash loop therefore adds one
  table entry and at most 1 MiB of writes per attempt. It adds a new 1 MiB file only when the short segment has no
  room left for the frame (case b).
- **A torn frame at the end of a predecessor** (gate 3 re-review): a crash during a rollover can leave the last
  frame of segment `n` torn while `n + 1` holds records. The walk ends in `n`; `n + 1` is unlinked; `n` is sealed
  or, with a short tail, zeroed. As in v1, minus the large zero write.
- **The certified position** is what v1's `GenerationStart` certified: the last position of the prefix, at E.
  The seal certifies nothing new; it only says where segment `n` ends.
- **Fail loud.** A later walk that cannot reach the seal offset, or finds a frame across it, is `Corrupt`. If the
  sealing frame itself is damaged later, the walk ends in the old segment, and the scan of step 5 finds the
  `Checkpoint` frames of the segments after it: `Corrupt`, not a silent cut.
- **What stays on disk.** Frames above E that the crash lost stay in the sealed tail until the segment is trimmed
  (section 10). They are `Record` payloads that were never certified, and `ReapRef`s, which hold no body. v1
  overwrote them with zeros. Reapable bodies are not affected: they live in reap segments and are deleted on
  schedule. The inspector reports the size of a sealed tail.
- **What sealing strands.** The sealed tail takes disk space until its segment is trimmed: up to one segment per
  crash. The worst case is a crash inside a rollover, after the new segment got its activation and opening frame
  and before its first record: E lies at the start of a full-size segment, and the crash open seals a segment that
  is almost empty. Also, the preparer fills a full-size spare right after a sealing open. Sealing therefore moves
  the large zero write off the open path; it does not remove it.
- **Risk.** This changes the rule that bit three reviews (zero tails). It is the last review gate, on its own, with
  the seeded bugs of section 16 and the long crash runs, and it is built only if the measured cost of a zeroing
  crash open justifies it (section 23, question 3). Until then, and if that gate finds a blocker, every crash open
  takes the "without R7" rules of steps 6 and 9: zero the whole tail, then case a, or a short segment with flags
  0 when the frame does not fit. The format does not change, since a `GenerationStart` without `SEALS` is what v1
  wrote. The flags field and the short first segment of R8 stay either way.

Corruption in older history, below the segments recovery read, is found when a read reaches it: the read returns
`Corrupt`, never a short or empty result (requirement 14). The inspector scans everything that is left.

Open on a full disk: steps 1 to 8 need no new space. A clean open needs none while its open mark fits the data
area or a kept spare; otherwise it needs a short segment (C7). A crash open needs room for one table entry and one
frame in E's segment, or a short segment, as cases a to c say. Without that room, open fails with `NoSpace`; the
inspector still reads the journal.

Failure points added (feature `fault-injection`). Open: `open.clean.before_mark`, `open.clean.after_mark`,
`open.clean.after_sync`, `open.trim_leftovers.before_unlink`, `open.trim_leftovers.before_dir_sync`,
`open.short.after_rename`, `open.short.after_activate`, `open.seal.after_frame`, `open.seal.after_sync`. Trim
(section 10): `trim.before_frame`, `trim.after_frame` (written, not synced), `trim.after_sync`,
`trim.after_catalog`, `trim.between_unlinks`, `trim.before_dir_sync`, `trim.after_dir_sync`. Close (section 12):
`close.before_mark`, `close.after_mark`. The v1 points at each recovery step stay.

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
  reading is carried in every `Checkpoint`, `GenerationStart`, `Reaped` and `Trimmed` frame and in each reap
  segment's activation header, and the monotonic part restarts at each open.
  Idle clock checkpoints (R13; proposal, owner may correct). What they are for: after a crash, journal time restarts
  from the newest reading on disk. If the system clock is behind at that open, a stale reading would let a record
  that had expired before the crash be read again. So while an activated reap segment is unreaped, the journal keeps
  a reading on disk that is at most `C` old, where `C` is `Options::clock_checkpoint_interval` (default: the value
  of `reap_interval`, 30 s, which is v1's behavior; at least 1 s). The reaper thread wakes at the earlier of its
  next pass and the next reading due. If no `Checkpoint` was written during the last `C`, it asks for one; a
  `Checkpoint` written for any other reason counts (v1 asked on every pass, whatever had been written). With
  nothing left to reap, an idle journal writes nothing. The cost while idle with unreaped records is one small
  write and its sync per `C`: 2,880 a day at 30 s, 288 at 5 min, 24 at 1 h. A longer `C` buys fewer idle
  writes and pays with longer windows below, which matter only after a crash with the system clock behind.
  At open, let R be the newest reading recovery found (in the valid prefix, or as the activation time of a reap
  segment it kept). At a clean open (section 8) the previous run closed cleanly and R is the time it stopped:
  journal time starts at `max(system clock, R)`. At a crash open (a crash, a failure, a close that found no room
  for its last `Checkpoint`, 5.4, or a clean state that section 8 treats as a crash), if the system clock is below
  R and an unreaped reap segment exists, journal time starts at `R + C` (the bump); otherwise at
  `max(system clock, R)`. The bump uses the new open's `C`. If the run that crashed used a longer one, R can lag
  the crash by that longer interval, and the windows below grow by the difference. R lags a crash by at most `C`
  plus a lag L: the time the sync thread took to write the `Checkpoint` (one slow fsync under load) and, for a
  power loss, to sync it. A `Checkpoint` that finds no room (section 5.4) is skipped and adds `C`. So:
  - while the journal runs, a clock stepping back never makes an expired record readable again;
  - across a crash, an expired record can be readable again only if the system clock at the next open is behind
    the time of the crash. With the clock below R, only a record that expired less than L before the crash; with
    the clock at or above R, only one that expired after that clock reading, less than `C` plus L before the
    crash. It is hidden again once journal time passes its expiry, at most that long after the open, and the
    reaper deletes it on its usual bound;
  - only a crash open with the clock below R moves journal time ahead, by up to `C`, so records may expire that
    much early (the safe direction); repeated crash opens like that add up. A lead over the system clock carries
    into later runs and shrinks by the length of each stop. A clean close and reopen never adds to it, so a
    restart loop of clean stops does not expire records early;
  - across a clean close, no expired record is readable again and none expires early: R is exact;
  - a clock stepping far forward and then corrected neither freezes expiry nor stops it: journal time keeps running
    at the real rate from the high reading (records appended before the jump expire early, which cannot be undone);
  - time the journal spends stopped while the system clock is behind its last reading counts toward expiry for at
    most `C` per crash open, and not at all after a clean close.
  Sync ticks and timeouts use the monotonic clock. Both clocks come through an injectable `Clock` so tests never wait
  on real time.
- Cost with defaults and a 24 h TTL: `reap_roll` is 10 min, so at most about 150 reap segments of 1 MiB exist at
  once, and at most about 150 MiB of zeros a day are written for them (a reapable append in every roll period).

## 10. Readers

- The journal publishes a snapshot: the visible state (last position; main segment id and end offset) and the
  segment catalog (metadata: per main segment its id, generation, first seq, size and seal offset). Readers load the
  visible state first, then the catalog, so the catalog always covers what is visible. A reader never parses past
  the visible end offset in the active segment, so a frame being written cannot look like corruption.
- File handles live in a cache of at most `open_files` (default 32) handles, plus the writer's and preparer's own.
  A reader pins the handles it uses (an `Arc<File>`) for one batch; a pinned handle stays open after eviction until
  the batch ends. Bound: `open_files` + 4 + 2 per batch in progress.
- Reads use positional reads (`pread`) with per-reader buffers; no shared seek position.
- A segment unlinked by the reaper stays readable through a pinned handle until the batch ends. Reading an expired
  `ReapRef` returns nothing for it; a `ReapRef` whose reap segment is gone and covered by `reaped_through` is treated
  as expired. A `Withdrawn` frame is skipped the same way: its position is a gap (R9).
- In a segment that is no longer active, the frames must run to a zero tail, or exactly to the seal offset of a
  sealed segment (the bytes after it are not read), and the next segment's `first seq` must equal the next seq;
  anything else is `Corrupt`. A read that reaches the visible end must have passed the last visible position;
  otherwise it is `Corrupt`, never a short or empty batch.
- API: `read(start, limits) -> Batch { records, next }`, where `start` is `Start::Beginning`, `Start::At(Position)`,
  `Start::After(Position)` or `Start::AtOrAfter(Position)` (below), `limits` caps records and bytes, and `next` is
  the cursor to continue from (it advances past skipped gaps, so a reader always makes progress). Skipped records
  do not count toward the limits, so one batch passes a whole run of them, however long: a batch's time is not
  bounded by its limits (accepted for v1). `latest()` returns the last visible record a read would return: it
  skips expired, reaped and withdrawn positions like any read, and is `None` only when no visible record is left
  (section 19, gate 5 unit C). When the newest records are skipped it walks back a segment at a time; in each
  segment it notes the last candidate frame and reads only that record's bytes.
- `visible() -> Option<Position>` (R3) returns the last visible position without any I/O: the value the journal
  already publishes for followers. It is the position of the last frame that took one, so it can name a gap (a
  withdrawn or expired position); `latest()` is the call that returns a record. After a reopen it is the last
  surviving position; in an empty journal it is `None`. `visible_after(seen).await` returns the new value once
  `visible()` is above `seen` (at once if it already is), or `Closed` / `Failed` when the journal ends first. It
  waits on the same watch as followers, reads no file, and leaves no trace when cancelled. A watch keeps only the
  newest value: a caller that is slow sees the latest position, not each one.
- A reader never caches a handle on a reap segment at or below `reaped_through`, nor on a main segment at or below
  the trim floor: the reaper or the trim raises the mark before the unlink and evicts the cached handle after it,
  so no cached handle outlives an unlink.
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
  A follower whose cursor a trim has passed gets `Trimmed` (below); the cursor stays where it was.
- Index and memory bound: the catalog costs 40 bytes per main segment (100 GiB of history in 32 MiB segments is 3,200
  segments, about 130 KB). Finding a position reads within one segment from its start. A per-segment sparse index
  (entries at least 64 KiB apart, so at most `segment_size / 64 KiB + 1` per segment, 16 bytes each, about 8 KiB
  per full segment) is built on first access and kept for `index_cache_segments` (default 16) segments. A walk
  collects entries at the same spacing. With a segment's index evicted, or `index_cache_segments = 0`, each batch
  walks that segment from its start. Followers at the tail need no index.
- A `Record` returned to the caller carries its `Position`, class and bytes, and whether it is durable at read time.

### `Start::AtOrAfter(Position)` (R1)

Need: a consumer that keeps a "next = last + 1" cursor, or positions stored outside the log, wants "everything from
here on" without first asking whether the position still exists. With `At` and `After` it has to try one, handle
`UnknownPosition`, `PositionLost` and `Trimmed`, and fall back to a scan.

Definition: the read returns, in order, the readable records whose position is at or after `p` in `Position` order
(generation first, then seq). It never fails because of what `p` is. It is silent about loss by design; a consumer
that must notice a lost or trimmed position uses `At` or `After`, or compares the generation of the first record
it gets with the one it stored.

How `p = (g, s)` maps to a place to start. Surviving positions have distinct, dense seqs, so the read needs one
target seq. The generations table gives each generation `i` its first seq `f(i)`; its surviving seqs run from
`f(i)` to just below `f(next generation)`, or to the visible end for the current generation. First seqs never
decrease from one generation to the next. A position that was offered to an observer and is not written yet lies
above the visible end; `AtOrAfter` treats it like any position there and waits for it.

| Where `p` falls | Target | Same as |
|---|---|---|
| `g` is in the table and `s` survived | `s` | `At(p)` |
| `g` is in the table, `s` is below `f(g)` | `f(g)` | the first position of `g` |
| `g` is an earlier generation, `s` is at or above the next generation's first seq (a lost tail) | the next generation's first seq | the first record after the loss |
| `g` is the current generation, `s` is above the visible end | `s` | nothing yet: an empty batch with `next = AtOrAfter(p)`; a follower waits until position `p` or a later one is written |
| `g` is not in the table, a higher generation is | that generation's first seq | the first position of the next generation that exists |
| `g` is above every generation in the table | none | an empty batch; a follower waits (a position that high can appear only after a later crash open) |

Then, in every row: a target below the trim floor moves up to it (the first kept position), and the read skips
expired, reaped and withdrawn positions as any read does, so `p` inside a gap starts at the first readable record
after it. `Batch::next` is `After(last position passed)` as for every read, or the same `AtOrAfter(p)` when the
batch passed nothing.

"Beyond the end" is positional on purpose: `AtOrAfter((g, last + 5))` does not return the next four records. The
usual cursor, `last + 1`, behaves as "start at the end and wait". The alternative, clamping to the end, would make
the result depend on when the call runs.

No new file format, no recovery change, no failure point: the mapping is a pure function of the table, the visible
end and the trim floor, all in memory.

### Retention: dropping old main segments (R10)

Proposal (owner may correct). Need: a consumer whose history should not grow forever wants to drop what is older
than a position or an age, and to know what happens to readers and to positions it stored.

```rust
pub fn trim_before(&self, position: Position) -> Result<TrimReport>;   // blocking
pub fn trim_older_than(&self, age: Duration) -> Result<TrimReport>;    // blocking
pub struct TrimReport { pub first_kept: Option<Position>, pub segments_removed: u64, pub bytes_freed: u64 }
```

What is dropped: whole main segments, always the oldest ones, never part of a segment. Segment `k` can go only if
all of these hold:
- every segment below `k` goes too (the kept history has no hole);
- `k` is not the active segment, and `k` is below the segment that holds the end of the certified prefix, so
  nothing that is not yet certified durable is ever dropped. This does not keep the segment where recovery would
  start its walk: the active segment's opening frame names the certified state from before its rollover, usually
  in the segment before, and that segment may go. Section 8, steps 4 and 5c say where the walk starts then and how
  the gap is checked (review round 1, B2). The other choice, never to drop the walk-start segment, would keep one
  more segment than needed until the next rollover and would still need a rule for the step-back path;
- for `trim_before(p)`: every position in `k` is below `p`. That is so when the first position of segment `k + 1`
  (its header's generation and first seq) is at or below `p`;
- for `trim_older_than(age)`: every record in `k` is at least `age` old. That is so when segment `k + 1` was
  activated at or before `now - age` in journal time (its header's `activated-at`; the comparison is `<=`, so a
  segment activated exactly `age` ago counts): every record in `k` was appended before that. Journal time never
  goes back, but it follows the system clock forward (section 9): a forward step of the system clock makes
  every later `trim_older_than` call drop early, by the size of the step. The other choice, monotonic time only,
  would not survive a restart; a consumer that must not lose a record to a clock step uses `trim_before` (gate 3
  decision, for the owner to confirm).
Which `p` `trim_before` takes. It uses `p` by its order only, as `AtOrAfter` does, so a stored position still
works after the journal lost or dropped it: a lost position, one in a generation that is not in the table, one
below its generation's first seq, and one that is already trimmed (nothing to drop) are all accepted. One kind is
refused with `UnknownPosition`, and nothing is trimmed: a position above the next seq to be issued in the current
generation, or in a generation above the table. Such a position is far more likely a consumer bug than a wish, and
a trim cannot be undone. The next seq itself is accepted: it is the usual "last + 1" cursor, and it means "drop
everything written so far that can be dropped".

A call that can drop nothing returns a report with `segments_removed = 0`. The grain is one segment: a record is
kept for at least the age asked for and for at most that plus the time its segment and the next took to fill.
The active segment is never dropped, so a journal that writes little into large segments keeps its data for a long
time; section 20 says how to size segments for a retention target, and section 23 lists a time-based rollover as
an open choice.

Order of a trim through segment `K` (the pattern of the reaper's `Reaped` frame, section 9):
1. Ask the writer for a `Trimmed { through: K }` frame through the priority slot (section 6.1) and wait until
   that frame's offset is synced. The writer clamps `K` below its active segment and the certified segment. The
   pass that syncs the frame syncs every reap segment written since its last sync first, then the main segment;
   that order now also binds a pass woken only by a kick (section 8, step 5b needs it). From then on every
   `Checkpoint` and `GenerationStart` carries `trimmed_through = K`, so the fact survives when the `Trimmed` frame
   itself is trimmed later, or lies before the segments recovery walks.
2. Raise the trim floor in memory and publish a catalog without the segments: new reads treat them as gone.
3. Unlink the files, lowest id first, fsync `main/`, evict their cached handles.
If the writer has no room for the frame (a full segment that v1 filled, and no spare), the call returns `NoSpace`.
On a full disk the reserved room (section 5.2) lets one trim through, so trimming can free space. A failed journal
returns `Failed`: a trim needs a durable marker first. Any I/O error in steps 1 to 3 fails the journal (section 7),
with one exception: an error in step 3 after `close` has committed (it waits at the gate) or after the journal
closed fails only the trim. The trim returns `Failed` with that error as its cause; `close` still returns `Ok`.
The marker is durable, so the next open unlinks what is left (step 8, C8) and nothing is lost; failing the close
for a cleanup the next open redoes would turn a clean close into an error the caller cannot act on (gate 3
decision, for the owner to confirm). A trim always returns the real error: `Failed` with the cause, never a
`Closed` that hides an I/O error. A panic of the sync thread also fails the journal first, so a trim that waits
on a sync gets `Failed`, not `Closed`.

Calls are serialized by a trim gate that a call holds from before step 1 to the end of step 3. `close` passes
through the same gate before it releases `LOCK` (section 12). A trim that already has its marker synced finishes
its unlinks and the directory fsync first, a bounded amount of work (one unlink per dropped segment and one
directory sync; gate 3 decision, for the owner to confirm), so no unlink of this process can run after
another process has taken the lock. A trim that races a `close` follows section 12, which is the one rule: a
`Trimmed` request that waits when the writer serves the close request is written in front of the mark, the final
sync covers it, and the trim finishes its unlinks while `close` waits at the gate. A request that comes later gets
`Closed` and unlinks nothing. So does a trim whose frame was written but can no longer be synced: when the sync
thread exits, every waiter on a sync is woken with `Closed`, as v1 wakes the reaper; the trim returns `Closed`,
lets go of the gate, and the next open finishes or drops that trim by the crash points below. A trim holds a
`Journal` handle for the whole call, so the drop path of section 12 cannot start under it.

Crash points:
- Before the `Trimmed` frame is synced: no file was unlinked. After a kill the frame is in the cache and the next
  open accepts it as part of the valid prefix. That open first makes the frame durable (step 7, or C7 in a clean
  open) and only then unlinks (step 8, C8). A power loss at any point before that sync may drop the frame, and
  then nothing was trimmed and every file is still there.
- After the sync, before or during the unlinks, or before the directory fsync: some or all files are still there.
  The next open reads `trimmed_through` (steps 3 to 5 of section 8) and unlinks what is left at or below it, again
  after its own sync.
- A `Trimmed` frame behind a cut: a power loss can keep an unsynced `Trimmed` frame and drop the body of a
  `ReapRef` in front of it. Recovery ends the prefix at that `ReapRef` and the frame counts for nothing (step 5b).
- Trimmed or lost? A main segment may be missing only at or below `trimmed_through`. A missing segment above it
  is `Corrupt`, as in v1. The marker is durable before the first unlink, so a missing file never comes before its
  marker.

Readers and stored positions:
- A batch in progress holds its segment open and finishes with what it read: the data was durable and stays
  readable through the pinned handle until the batch ends.
- `first_kept` is the lowest position that can still be read: the generation and first seq in the header of the
  lowest kept segment. `Info` reports it. It may name a gap; pass it to `AtOrAfter`.
- `Start::Beginning` starts at the first kept record.
- `Start::At(p)` with `p` below `first_kept` returns `Error::Trimmed { first_kept }`. So does `Start::After(p)`,
  unless `p` is the position just below `first_kept`: then nothing between them is missing and the read goes on.
  "Below" and "just below" compare seqs: surviving positions have dense seqs across generations, so a surviving
  `p` is below the floor when its seq is below `first_kept`'s seq, and just below it when its seq is that seq
  minus 1, also when a generation boundary lies between the two.
  A position that was never issued is still `UnknownPosition`, and a lost one `PositionLost`: the table check
  comes first and the table keeps every generation. v1 could not reach its "below the first segment" branch (a
  note left open at gate 4); with trimming that branch is the `Trimmed` case.
- `Start::AtOrAfter(p)` skips forward to `first_kept`.
- `wait_durable(p)` on a trimmed position returns `Ok`: it was certified durable before it could be trimmed.
- A follower whose cursor is passed by a trim gets `Trimmed` from `next_batch`, and again on every call: it missed
  records, and the consumer must decide. It continues with a new `follow(Start::AtOrAfter(first_kept))`.

Reap segments: a trimmed main segment can hold `ReapRef`s. Their bodies stay in their reap segments until those
expire and are reaped on the usual schedule; a trim neither speeds that up nor delays it. No one can read such a
body any more, since reads reach a body only through its `ReapRef`. `reaped_through` is carried in every
`Checkpoint`, so dropping old `Reaped` frames loses nothing.

A trim unlinks files; it does not overwrite them. Sealed tails and short segments go with their segments; a seal
that names a trimmed segment has nothing left to act on. Section 8, step 3 says what is still checked on it.

Inspect: walks from the lowest segment that exists, applies the gap rule of section 8, step 5c, and reports
`trimmed_through`, `first_kept` and the segments at or below the final floor as trim leftovers (state `trimmed`,
not a problem).

## 11. Position type (D2)

```rust
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Position { generation: Generation, seq: u64 }   // fields private

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Generation(u64);                                 // field private

impl Position {
    pub const fn from_parts(generation: u64, seq: u64) -> Position;   // R2
    pub const fn parts(&self) -> (u64, u64);                          // (generation, seq)
    pub fn generation(&self) -> Generation;
    pub fn encode(&self) -> [u8; 17];
    pub fn decode(bytes: &[u8]) -> Result<Position>;
}
```

- No `From<u64>`, no `Into<u64>`, no arithmetic. Positions come from the journal (append, read), from
  `Position::decode` / `FromStr`, or from `Position::from_parts`.
- `from_parts` and `parts` (R2). Need: a consumer that stores positions outside the log, in its own wire format or
  as two integer columns, should not have to take the 17-byte encoding apart by hand. They are the only way to the
  raw numbers, and they always handle both: there is still no single-number form, so comparing only the seq stays a
  deliberate act (`parts().1`), not an accident. This loosens D2's "no public constructor"; `decode` and `FromStr`
  could already build any position, so no new kind of value becomes possible (section 23).
- Order is `(generation, seq)`, which matches append order across generations.
- Stable public formats. These three are part of the crate's contract and do not change:
  - `encode() -> [u8; 17]`: byte 0 is the version byte, 1; bytes 1..9 are the generation and bytes 9..17 the seq,
    both big-endian. Byte order of the encoding equals `Ord` order, so consumers can use it as a key in other
    stores. `decode` takes exactly 17 bytes with version byte 1 and returns `InvalidPosition` for anything else.
  - The version byte rule: version 1 means this layout for as long as the crate exists. If a position ever needs
    a different layout, it gets a new version byte and a new method; `encode` keeps writing version 1, and `decode`
    keeps reading it. A consumer may rely on byte 0 being 1 and may build or parse the 17 bytes itself.
  - `Display` / `FromStr`: `g<generation>.<seq>`, both in decimal ASCII digits without sign, spaces or leading
    zeros (`g8.103`), so each position has exactly one text form.
  - The optional `serde` feature writes the `Display` form to human-readable formats and the 17 bytes to binary
    ones.
- A position, wherever it came from, is checked when it is used. Reads (`At`, `After`) and `wait_durable` classify
  it against the generations table and the next seq to be issued, in memory. The next seq to be issued is one past
  the visible end or one past the highest position offered to an observer, whichever is higher, as in v1: a
  position counts as issued from the moment the observer is called with it, so a barrier or a read that the
  observer starts on its own position is never answered `UnknownPosition`. With R9 that position stays issued when
  the observer panics.
  - the generation is not in the table, or the seq is below that generation's first seq, or it is in the current
    generation at or above the next seq to be issued: `UnknownPosition`. A barrier on a made-up future position
    returns at once; it never waits for a record that may take that seq later;
  - it is in an earlier generation at or above the next generation's first seq: `PositionLost { position,
    generation_ended_at }`;
  - it survived but its seq is below the seq of `first_kept`: `Trimmed { first_kept }` for reads (section 10 has
    the one exception for `After`); a barrier returns `Ok`;
  - otherwise it names a position that was really issued (survivors are dense), so a made-up value in that range
    is the same as a stored one. It may be a gap (expired, reaped, withdrawn): reads skip it, a barrier waits for
    its frame.
  `AtOrAfter` never returns these errors (section 10).
- Consumers that store positions elsewhere store the encoded form, the text form or the two parts.

## 12. Shutdown

`close().await`:
1. Set `Closing`: new appends fail with `Closed`.
2. The writer drains every accepted request.
3. The sync thread runs a final sync; that sync's `Checkpoint` is written by the writer and synced by the sync
   thread (the writer never fsyncs), so everything is certified on disk (unless there is no room, section 5.4). It
   is written even with nothing new to certify, and carries the close mark (5.2, 9). The first error, if any, is
   `close`'s result. A journal that failed writes no close mark. After the writer commits to serving the close
   request, a failure of a thread that writes no main segment (a preparer, the reaper) is not a journal failure and
   not `close`'s result: everything is certified, and the next open removes the temporary files. It fails the
   close only if the mark then cannot be written because of it (gate 2 decision, for the owner to confirm).
4. Threads stop and are joined; followers' `next_batch` returns end-of-journal; nothing waits for readers.
5. Pass the trim gate (section 10), so that no trim of this process is still unlinking. Then release `LOCK`. The
   wait is bounded: at most one unlink per dropped segment and one directory sync. An error there fails the trim,
   not the close (section 10; gate 3 decision, for the owner to confirm).

The close mark must be the last write of its run to any main segment; the clean open of section 8 depends on it.
v1 does not guarantee that, and revision 5 adds the mechanism (review round 1, M2). In v1 the reaper looks at the
lifecycle only at the top of its loop, the writer serves a waiting `Reaped` request after the `Checkpoint` in the
same call, and it waits for the request slots to be empty before it exits. A `Reaped` frame can therefore land
after the mark. The new rule lives in the writer, the only thread that writes main segments:
- In the call that writes the close mark, the writer serves the waiting internal requests (`Reaped`, `Trimmed`)
  first and writes the mark last.
- When it has served the close request it sets a flag, whether the mark was written or the answer was "no room"
  (section 5.2). From then on it answers every internal request with `Closed` and writes nothing; the reaper and a
  trim take that answer as "stop" and unlink nothing. The slots are answered, not left waiting, so the writer's
  exit never hangs on them. Without the "written or not" part, a `Trimmed` frame could be written after the sync
  thread's last pass; its trim would wait for a sync that never comes, hold the trim gate, and `close` would hang
  at step 5.
- When the sync thread exits, it wakes every waiter on a sync with `Closed`, as v1 does for the reaper. A trim or
  a reaper pass whose frame is written and not synced returns then and unlinks nothing. A sync thread that exits
  by a panic fails the journal before it wakes them, so they return `Failed`, not `Closed`.
- A failure point `close.before_mark` holds the writer between the final sync and the mark, and `close.after_mark`
  holds it after the mark. The race test starts a reaper pass and a trim at each.
If the rule is ever broken, the error is in the safe direction: a frame after the mark makes the next open a crash
open with a new generation, and nothing is lost.

Dropping the last `Journal` handle without `close` does not block: it sets `Closing`, and the writer drains the queue,
syncs and exits on its own. Followers hold a weak reference, so they never keep the journal alive. A caller still
awaiting an append holds a handle, so when the last handle drops, every request left in the queue belongs to a caller
that already gave up; those are "in flight" by contract (section 6.2), and a process exit may lose them. `LOCK` stays
held until those threads exit, so an immediate reopen in the same process may get `Locked`. `close` is the documented
way to stop. A drop that is cut short by a process exit leaves no close mark: the next open is a crash open and
starts a new generation (section 5.5).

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
    pub fn visible(&self) -> Option<Position>;                                 // R3; no I/O
    pub async fn visible_after(&self, seen: Option<Position>) -> Result<Option<Position>>;   // R3; no I/O
    pub fn read(&self, start: Start, limits: Limits) -> Result<Batch>;         // blocking pread; small batches
    pub fn latest(&self) -> Result<Option<Record>>;
    pub fn follow(&self, start: Start) -> Follower;
    pub fn prepare(&self) -> Result<()>;                                       // R8; blocking: fills spares
    pub fn trim_before(&self, position: Position) -> Result<TrimReport>;       // R10; blocking
    pub fn trim_older_than(&self, age: Duration) -> Result<TrimReport>;        // R10; blocking
    pub fn info(&self) -> Info;
    pub async fn close(self) -> Result<()>;
}
#[non_exhaustive]                                                                  // new in 0.2
pub enum Start { Beginning, At(Position), After(Position), AtOrAfter(Position) }   // R1
#[non_exhaustive]
pub enum Prefill { Background, OnOpen, Explicit }                                  // R8
pub fn inspect(dir: impl AsRef<Path>) -> Result<InspectReport>;               // read-only, never repairs
```

`Journal` is `Clone + Send + Sync` (an `Arc` inside). Async methods use `tokio::sync` primitives, which work under
any executor; the crate starts no runtime. Blocking methods document that tokio callers wrap them in
`spawn_blocking`. No tokio type appears in a public signature.

`Info` (all since this open, read without I/O):

| Field | Meaning |
|---|---|
| `generation` | The current generation. v1: "the generation this open started"; after a clean open it is now the generation of an earlier open. |
| `opened_clean` | Whether this open was a clean open (section 8). |
| `fs_type`, `fs_class` | The filesystem type name, and its class: `Qualified` (ext4, XFS, overlay), `CopyOnWrite` (btrfs, ZFS, bcachefs), `Network` (the list of section 8), `MemoryOnly` (tmpfs, ramfs), `Unknown`. |
| `appends`, `skipped_checkpoints` | As in v1. |
| `syncs`, `sync_time_total`, `sync_time_max` | Sync passes that synced a file (v1 counted every completed pass under this name), and their duration: from the capture of step 1 (section 6.4) to the end of the last `fdatasync` of the pass (D8). |
| `certifies`, `exposure_total`, `exposure_max` | Certifying passes, and for each the time from the first record write that the previous certifying pass did not capture to the publish of `durable`: how long the oldest record of the pass was visible but not durable (R16). |
| `main_spares_ready`, `reap_spare_ready` | Spares ready now (R8). |
| `spare_waits`, `spare_wait_time` | Times the writer waited for a spare, and for how long in total. |
| `first_kept` | The trim floor, `None` if nothing was ever trimmed (R10). |

Errors: `Locked`, `Closed`, `Failed(cause)` (sticky), `NoSpace`, `TooLarge`, `NoReapTtl`,
`ObserverPanicked { position }` (R9: the position is burned; v1 had no field), `PositionLost`, `UnknownPosition`,
`Trimmed { first_kept }` (R10), `UnsupportedFilesystem { path, fs_type }` (R12), `Corrupt { .. }`,
`UnsupportedFormat { .. }`, `InvalidOptions`, `InvalidPosition`, `Io`. Helpers (R14): `Error::is_closed()`,
`is_failed()` and `is_no_space()`, each a one-line match, for callers that only branch on the kind.

Breaking in 0.2. The crate version goes from 0.1 to 0.2 with this revision; a consumer has to look at each of
these. `Error`, `Info` and `Options` were already `#[non_exhaustive]` in v1, so new variants and fields there break
nothing. `TrimReport` and `Prefill` are `#[non_exhaustive]` from the start.
- `Start` gains `AtOrAfter`. v1's `Start` is not `#[non_exhaustive]`, so an exhaustive `match` on it stops
  compiling. It becomes `#[non_exhaustive]` now, so that this is the last time.
- `Error::ObserverPanicked` changes from a unit variant to `ObserverPanicked { position }`: code that builds or
  matches the unit form stops compiling.
- An observer panic now consumes its position (R9). v1 gave the same seq to the next record.
- `Info::generation` and `Info::syncs` keep their names and change meaning (table above).
- The generation no longer changes at every open (R6). A consumer that read a generation change as "the process
  restarted" must read it as "there was an unclean stop".
- A read of a position below the first segment that is left returns `Trimmed` (R10), where v1 had an
  `UnknownPosition` branch it could not reach. A barrier on such a position returns `Ok` (section 10).
- `open` refuses network filesystems unless `Options::allow_network_fs` is set (R12). An open that worked on such
  a mount with v1 now fails.
- On disk: a journal that this revision has opened cannot be opened by a v1 build (R17). A new journal starts in a
  1 MiB segment (R8), and each segment keeps 192 bytes in reserve where v1 kept 136.

Options with defaults: `sync_interval` 100 ms, `sync_trigger_bytes` 10 MiB, `segment_size` 32 MiB,
`reap_segment_size` 1 MiB, `max_record` 16 MiB, `queue_bytes` 32 MiB, `max_batch_bytes` 1 MiB, `reap_ttl` none,
`reap_roll` derived, `reap_interval` 30 s, `clock_checkpoint_interval` none (uses `reap_interval`; R13),
`spare_segments` 1, `prefill` `Background` (R8), `allow_network_fs` false (R12), `open_files` 32,
`index_cache_segments` 16. `open` validates them (`max_record <= segment_size / 2`,
`max_record + 64 <= queue_bytes <= u32::MAX`, intervals in range) and returns `InvalidOptions` otherwise.

Memory: about `queue_bytes + 2 * max(max_batch_bytes, max_record) + index_cache_segments * 8 KiB + 40 B per segment
+ 16 B per generation`, plus caller-chosen read batch limits: about 65 MiB at the defaults when a 16 MiB record is in
flight, a few MiB when records are small. Lower `max_record` and `queue_bytes` for small machines (requirement 20).

Disk: a new journal holds one short segment (1 MiB), `spare_segments` full spares once they are filled, and with a
TTL one reap spare: 33 MiB at the defaults, 34 MiB with a TTL (v1: 64 and 65 MiB). After the first rollover it
holds `(1 + spare_segments) x segment_size` beyond its history, plus the reap segments in use (section 9). With
`Prefill::Explicit` the spares exist only after `prepare()`.

Dependencies: `tokio` (feature `sync`, plus `rt` for `spawn_blocking` under the default `tokio-rt` feature) and a
CRC-32C implementation; `serde` optional. File locking, positional I/O and `fdatasync` come from `std`; no `unsafe`.

The tokio minimum (R4). v1 asked for `1.54`, the release it was built with; nothing it calls is that new (inferred).
A consumer then has to move its whole build to that tokio, and a consumer that builds with `-D warnings` gets every
deprecation the newer tokio adds as an error in its own code. The rule: the requirement in `Cargo.toml` is the
lowest 1.x release with which the crate builds without warnings on the pinned toolchain and passes the whole test
suite (default features, no default features, fault injection). Advisories: an open RustSec advisory raises the
floor only if it affects an API this crate calls; then the floor is the lowest patched release. An advisory in a
part of tokio the crate does not use does not raise it. The two rules can pull apart: tokio has an advisory in its
broadcast channel whose fixes start well above 1.27 (suspected from memory, to be checked against the advisory
database when the floor is set), and the crate uses no broadcast channel. "Builds and passes" wins there, because
the requirement is a lower bound, not a pin: the consumer's lock file picks the version, and the consumer's own
audit runs on that lock file. The README says so, and section 23 lists the choice. The crate uses
`sync::{Semaphore, watch, oneshot}` and, under `tokio-rt`, `task::spawn_blocking`; the newest of these calls is
`watch::Receiver::wait_for`, so the floor is expected near 1.27 (inferred from the tokio changelog; the job below
decides). How it is found and kept: a script walks the 1.x minors downward with `cargo update -p tokio --precise
<version>` and the test suite, once, to find the floor; a CI job then pins tokio to the floor the same way (it
reads the requirement from `Cargo.toml`, so the two cannot drift) and runs the suite on every pull request. Both
use the pinned stable toolchain: `cargo update --precise` is stable, so no nightly `-Z minimal-versions` is needed.
The job covers tokio only; `crc32c` and `serde` keep their broad requirements. Features stay minimal: `sync`, and
`rt` only under `tokio-rt`. The committed `Cargo.lock` keeps a current tokio for the main test matrix.

## 14. Inspection

`inspect(dir)` takes no lock, opens files read-only, and reports per segment: header, frames, certified position,
generations, reap references, leftover frames and every problem with segment, byte offset and position. It never
prints payload bytes and never writes. If the `generations` file is damaged or missing, it reports that, takes the
salt from the segment headers and reports the rest (open refuses such a journal). It is used by tests and shipped
as an example binary (`examples/inspect.rs`).

Revision 5 adds to the report: whether the state is clean or a crash state, and which condition of section 8 made
it a crash state; each seal (segment, offset, the generation that sealed it, the size of the dead tail), without
ever parsing the tail; the number of open marks, close marks, `Withdrawn` and `Trimmed` frames; `trimmed_through`,
`first_kept` and trim leftovers; the header version of each segment. It makes no filesystem check and works on a
network filesystem.

## 15. Open questions for the owner

The open questions of revision 5 are at the end of this document, in section 23.

Answered (owner, 2026-12-05): a size trigger in parallel with the timer, "I would propose something like 10M as an
initial setting" (`sync_trigger_bytes`, section 6.4); pre-fill write amplification "Yes it's ok". The owner asked
whether reusing one buffer file and copying it out would be more efficient: no, a copy-out still writes every byte
twice and adds a read and a second home for each record. The real saving is recycling old segment files without
zeroing, which section 5.7 leaves for later. Reap segments must be zeroed anyway, since their old contents are
secrets.

My calls, open to correction (owner, 2026-12-08: "Discuss after next round of revisions."). The list as v1 had it,
with what revision 5 does to each:
- a new generation on every open (not only after a crash): revision 5 proposes the other way (R6);
- 32 MiB main segments and 1 MiB reap segments: kept; a new journal now starts in a 1 MiB short segment, and
  section 20 says how to choose (section 23 lists a smaller default as an option);
- reapable expiry fixed at append time: kept;
- observer panics refuse the append: revision 5 proposes to burn the position (R9);
- dropping without `close` does not block: kept; such a stop now also ends the generation unless the threads
  finish the close mark before the process exits;
- the journal clock in section 9: kept, with its interval as an option (R13);
- copy-on-write filesystems are not qualified: btrfs is to be qualified with and without copy-on-write (R11).

## 16. Testing and qualification

Principles from `CLAUDE.md`: no wall-clock assertions (injectable `Clock`, held requests, deterministic failure
points); every guard test is shown to fail with its bug reintroduced in production code; flaky tests are root-caused.

- **Storage seam.** All file operations go through an internal `Storage` trait (create, pwrite, pread, fdatasync,
  fsync directory, rename, unlink, list, lock). The real implementation is thin. The test implementation models the
  page cache and the disk separately:
  - writes go to the cache; `fdatasync` copies a file's dirty pages to the disk model; a directory fsync makes
    creates, renames and unlinks durable;
  - a **process kill** keeps the cache (the next open sees it) and leaves it dirty; a **power loss** drops the cache,
    keeping an arbitrary seeded subset of unsynced pages, including partial pages at 512-byte sectors, and a
    seeded prefix of each directory's un-fsynced changes (the model as v1 built it); revision 5 adds a mode that
    keeps an arbitrary subset of un-fsynced unlinks, used by the trim tests, since the rules of section 8 do not
    rely on their order; tests chain them (kill, reopen, append, barrier, power loss);
  - after a failed `fdatasync`, the pages it covered stay readable in the cache but are marked clean and missing from
    the disk model (as Linux does), so a later sync reports success without writing them;
  - any call can fail with a chosen error or write short; bit flips can be injected below the certified position.
- **Named failure points** (feature `fault-injection`, compiled out otherwise), with per-site hit counters: between
  reap body and `ReapRef` writes, after capture and before sync, between reap and main syncs, after sync and before
  publish, during header activation, between preparer steps (fill, sync, rename, directory fsync), between `Reaped`
  and unlink, at each recovery step.
- **Witness.** Test drivers record every acknowledged position and every completed barrier outside the journal.
  After each crash and reopen: every barrier-confirmed and every published-durable record is present and
  byte-identical; the survivors are a prefix of the append order with gaps only for reaped records and withdrawn
  positions, and nothing missing except below a trim floor; records whose append failed or was in flight are either
  present or absent, and nothing else appears; after a crash open the generation is higher, after a clean open it
  is the same; no `Position` returned before the crash names a different record after it; after an injected sync
  failure, no barrier succeeds; recovery returns `Corrupt` exactly when injected damage lies at or below the certified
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
  v1 met this for plain appends (13.1 ms against 11.7 ms) and not for all appends with 1 in 50 waiting on a barrier
  (137 ms). Which reading counts is deferred (D7); the next results report both (section 21).

### 16.1 Revision 5: tests

Every test below is deterministic: simulated storage, the test clock, held requests and named failure points. None
asserts on wall-clock time. Timing counters are tested by advancing the test clock while a step is held. Each guard
test is shown to fail with its bug put back (the "seeded bug" lines). In the simulated disk, `SHORT_SEGMENT` is
set through the test environment to a size below the test's `segment_size`, so the seal path runs with small
files.

**R1, `Start::AtOrAfter`.**
- `at_or_after_surviving_position_equals_at`: the same batch as `At(p)`.
- `at_or_after_last_plus_one_waits_then_delivers`: an empty batch with `next = AtOrAfter(p)`; a follower's
  `next_batch` is pending until an append is released, then returns that record.
- `at_or_after_beyond_end_is_positional`: with `p = (g, last + 3)`, the next two records are not returned and the
  third is.
- `at_or_after_lost_tail_starts_in_next_generation`: after a power loss that lost a tail, a lost `p` returns the
  first record of the next generation.
- `at_or_after_below_first_seq`, `at_or_after_unknown_generation_between`, `at_or_after_future_generation`: the
  rows of the table in section 10.
- `at_or_after_in_gap_skips_forward`: `p` on an expired, a reaped and a withdrawn position.
- `at_or_after_in_trimmed_range_starts_at_first_kept`.
- `at_or_after_equals_filtered_full_read`: seeded histories with crashes, reaps, withdrawals and trims; for many
  `p`, valid and made up, the result equals a read from `Beginning` filtered by `position >= p`.
- Seeded bugs: map by seq alone; clamp a position beyond the end to the end; return `PositionLost` for a lost `p`.
- Gates: the rows that need a `Withdrawn` frame or a trim (`at_or_after_in_gap_skips_forward` for a withdrawn
  position, `at_or_after_in_trimmed_range_starts_at_first_kept`, and the withdrawals and trims of
  `at_or_after_equals_filtered_full_read`) are written with R9 and R10, in their gates (section 17).

**R2, positions.**
- `from_parts_round_trips`, `encode_layout_is_pinned` and `text_form_is_pinned` (golden bytes and strings, so a
  change of format fails a test).
- `made_up_position_is_classified`: unknown generation, seq below a generation's first, a lost range, a trimmed
  range and a surviving range each give the result section 11 states.
- `barrier_on_future_position_returns_unknown_at_once`: with the writer held, so nothing can make it true later.
- `position_offered_to_an_observer_counts_as_issued`: inside the observer, a barrier and a read on its own
  position are not `UnknownPosition`; after the observer panics the position classifies as issued (R9).
- Seeded bugs: classify by the table only, without the next seq to be issued (the barrier then waits); use the
  visible end without the offered position.
- Gates: the trimmed-range row of `made_up_position_is_classified` is written with R10 (gate 3), and the
  panic half of `position_offered_to_an_observer_counts_as_issued` with R9 (gate 2).

**R3, `visible`.**
- `visible_tracks_appends`, `visible_is_none_when_empty`, `visible_after_reopen_is_last_surviving`.
- `visible_after_wakes_on_append`: pending while the writer is held, done after release, with the new position.
- `visible_after_returns_closed_and_failed`, `visible_after_cancel_leaves_no_trace`.
- `visible_does_no_io`: the simulated storage counts zero calls.
- Seeded bug: check the lifecycle before the last look at the watch (a position published at close is missed).

**R5 and R6, clean open and generations.**
- `clean_reopen_writes_one_small_range`: the storage model counts the bytes and calls of the open: one write
  from the certified end offset to `E + OPEN_PAD`, one `fdatasync` on a main segment, the two directory fsyncs,
  no create, no unlink. After a close right after a record the write is the close mark, the open mark and the
  pad: 96 bytes below E and 4 KiB from E.
- `clean_reopen_rewrites_every_internal_frame_after_the_last_record`: a `Reaped`, a `Trimmed` and idle
  `Checkpoint` frames lie between the last record and the close mark; the final sync fails; the reopen in the
  same boot writes the whole range and a power loss then keeps all of it.
- `clean_reopen_keeps_generation_seq_and_spare`; `clean_restart_loop_adds_no_table_entry`: the loop runs with
  small segments until the marks have crossed two rollovers, with and without a kept spare; no generation is
  added, and each open still writes one small range.
- `clean_close_at_a_segment_end_rolls_the_mark`: the mark is the second frame of the next segment; without a
  ready spare `close` waits for a short segment (the preparer is held, then released). The reopen is clean.
- `open_mark_goes_into_a_kept_spare_or_a_short_segment`; `clean_open_without_room_or_space_is_nospace`;
  `kill_inside_the_open_marks_activation_is_a_crash_open`.
- `close_on_a_full_disk_without_room_leaves_no_mark`: the one clean stop that ends its generation.
- `nothing_is_written_after_the_close_mark`: after `close`, the mark is the last non-zero byte of the segment, in
  the cache and on the disk model. The race is made with hold points, not timing: with the writer held at
  `close.before_mark`, and again at `close.after_mark`, a reaper pass and a trim are started. Before the mark
  their frames land in front of it; after it both get `Closed` and unlink nothing; the writer exits.
- `close_waits_for_a_trim_in_progress`: a trim is held at `trim.between_unlinks`; `close` stays pending and `LOCK`
  stays held; after release the trim finishes, then `close` returns and a second open gets the lock.
- `tail_is_zero_on_disk_whenever_open_returns`: after every successful open in the crash drivers, the disk model
  (not the cache) is zero above the frontier and in every spare. This is the tail invariant, checked directly.
- `open_mark_is_synced_before_any_append`: a failure point after the open returns proves the mark is in the disk
  model.
- `power_loss_after_clean_open_is_a_crash_open`: clean close, clean open, appends without a barrier, power loss
  that keeps a later page and drops an earlier one: the next open takes the crash path, starts a new generation,
  and no stale frame is ever read.
- `kill_inside_clean_open_at_every_call`: every storage call of a clean open, cut by a kill and by a power loss;
  the next open is clean or a crash open, never wrong, and the witness holds.
- `failed_close_mark_sync_then_clean_open_rewrites_it`: the mark's sync fails; the reopen in the same boot syncs
  it; a power loss then keeps it.
- `failed_zero_sync_after_ordinary_frames_stays_a_crash_state`: the M1 sequence (torn tail after ordinary frames,
  zeroing sync fails, reopen, close, reopen, power loss) ends with a journal that opens and holds every barrier
  record.
- `failed_zero_sync_after_a_close_mark_leaves_no_stale_byte`: clean close; an open leaves one torn frame after
  the mark on disk (four variants: a torn open mark, a torn `GenerationStart`, and from v1 fixtures a torn
  `GenerationStart` and a torn `Reaped` frame that a v1 run wrote after its mark); the crash open's zeroing sync
  fails; the reopen in the same boot is a clean open; then the disk model is zero above the frontier
  (`tail_is_zero_on_disk_whenever_open_returns`), and a power loss followed by another open loses nothing. The torn
  variants keep the second sector of the frame and drop the first, too.
- `nonzero_probe_makes_it_a_crash_state`, `activated_later_segment_makes_it_a_crash_state`,
  `torn_table_entry_makes_it_a_crash_state`.
- `generation_changes_exactly_at_unclean_stops`: a seeded sequence of clean closes, kills, drops without close,
  failures and power losses, with segments small enough that marks and internal frames cross rollovers; the
  generation rises at each unclean stop and only there (the full-disk close has its own test).
- `drop_without_close_then_exit_is_a_crash_open`, `failed_journal_close_leaves_no_mark`.
- The crash drivers (`power_loss_witness`, `kill_then_power_loss_witness`, `crash_during_reopen_witness`) gain
  clean close and reopen steps between crashes; the witness rule "no `Position` names two records" now also spans
  clean restarts within one generation.
- Seeded bugs: skip the open mark; write it without syncing; treat any `Checkpoint` as the close mark; skip the
  probe; keep a spare at a crash open; continue the generation at a crash open; write a frame after the close mark
  (serve a `Reaped` request after the mark, as v1 does); skip the mark rewrite; rewrite only the mark and not the
  internal frames before it; skip the pad after the open mark; release `LOCK` before the trim gate; skip the
  directory fsyncs of C7; let the close mark be an opening frame; set the close flag only when the mark was
  written; let the open mark use the reserve; turn a clean open without room into a crash open.
- Gates: everything above is gate 2 except what needs a trim, which is written with R10 in gate 3: the
  `Trimmed` frame in `clean_reopen_rewrites_every_internal_frame_after_the_last_record`, the trim half of
  `nothing_is_written_after_the_close_mark`, `close_waits_for_a_trim_in_progress`,
  `trim_frame_after_a_markless_close_does_not_hang_close` (the close request answers "no room"; a trim started
  after it gets `Closed`; one whose frame is unsynced when the sync thread exits gets `Closed`; `close` returns),
  and the seeded bugs "release `LOCK` before the trim gate" and "set the close flag only when the mark was
  written". Gate 2 runs the same tests with a reaper pass alone.

**R7, sealing.**
- `crash_open_with_long_tail_writes_at_most_one_short_segment`: byte count from the storage model.
- `short_tail_is_zeroed_in_place`; `repeated_crash_opens_add_no_segment`.
- `sealed_tail_is_never_read`: the storage model fails any read at or after a seal offset; open, reads, `latest`,
  followers, a later crash open and `inspect` all pass.
- `stale_reapref_behind_a_seal_stays_dead`: the example of section 8: the `ReapRef` that ended the prefix is
  followed by a reap of its segment; later opens and reads never return it.
- `crash_open_cut_at_every_call`: every storage call of a sealing crash open, cut by a kill and by a power loss,
  then two more opens; the witness holds, and the unfinished short segment is gone.
- `walk_that_stops_below_a_seal_is_corrupt`, `frame_across_a_seal_is_corrupt`,
  `seal_naming_another_segment_is_corrupt`, `seal_of_a_trimmed_segment_is_checked_by_name_only`.
- `damaged_sealing_frame_is_corrupt_not_a_cut`: bit flips in the sealing `GenerationStart` with records after it.
- `recovery_sync_never_rewrites_a_sealed_tail`: byte count.
- `no_room_for_short_segment_falls_back_to_zeroing`, `fallback_without_room_for_the_frame_is_nospace`.
- Without R7 (gates 1 to 4, written in gate 2): `crash_open_zeroes_the_whole_tail`,
  `generation_start_without_room_goes_into_a_short_segment_with_flags_0`,
  `crash_open_without_room_or_space_is_nospace`, `seals_flag_is_unsupported_format_without_r7` (a fixture frame).
- `segment_made_by_an_open_is_entered_only_through_its_generation_start`.
- `v1_generation_start_reads_as_unsealed`: a fixture written with the v1 payload size.
- `read_and_index_across_a_sealed_and_a_short_segment`; `record_larger_than_short_segment_rolls_at_once`.
- The long crash runs (`DLOG_SEEDS=20000`, with and without reapable records) with the seal path on.
- Seeded bugs: parse past a seal; write the frame without `SEALS`; enter an open-made segment without its frame;
  rewrite past a seal in step 7; reuse an old spare as the short segment; skip the short segment's `fdatasync` or
  directory fsync; start the threads before the sealing frame is synced.

**R8, prefill.**
- `background_open_does_not_wait_for_the_spare` (the preparer is held; open returns);
  `on_open_returns_with_spares_ready`; `explicit_fills_nothing_until_prepare`.
- `explicit_append_that_needs_a_spare_fills_on_demand`: the append completes and `spare_waits` is 1.
- `prepare_is_idempotent`, `prepare_reports_nospace`, `prepare_on_closed_or_failed_journal_errors`.
- `info_reports_spares_and_wait_time`: the wait time equals the test clock advance while the fill was held.
- `new_journal_starts_in_a_short_segment`, `new_journal_disk_use_matches_the_stated_formula`.
- Seeded bugs: `Explicit` never fills on demand; `OnOpen` returns before the rename; `prepare` returns before the
  directory fsync. The first is caught without a timer: the test holds the writer at the point where it needs a
  spare (`writer.before_spare_wait`) and asserts that the preparer has a fill request pending. With the bug the
  assertion fails at once; nothing waits for a hang.

**R9, `Withdrawn`.**
- `observer_panic_burns_the_position`: the next append gets the next seq; the error carries the burned position.
- `stored_position_never_names_another_record`: an observer stores its position and panics; every later read at
  that position returns no record with it.
- `withdrawn_reads_as_a_gap`: `At`, `After`, `AtOrAfter`, `latest` and a follower.
- `barrier_on_withdrawn_position_completes_when_its_frame_is_synced`: pending while the sync is held.
- `withdrawn_survives_kill`, `withdrawn_lost_in_power_loss_is_position_lost`.
- `observer_panic_on_reapable_writes_no_body`, `observer_panic_with_dedicated_segment_deletes_it`,
  `observer_panic_returns_its_permits`.
- `withdrawn_frame_fits_where_the_record_would`: at the last byte of a segment's data area.
- Seeded bugs: do not consume the seq; write the frame but reuse the seq; count a `Withdrawn` as a record in reads.

**R10, retention.**
- `trim_drops_whole_segments_only`, `trim_keeps_active_and_uncertified_segments`,
  `trim_before_uses_the_next_segments_first_position`, `trim_older_than_uses_the_next_segments_activation_time`
  (test clock).
- `trimmed_frame_is_synced_before_the_first_unlink` (failure point between them, then a power loss: files that
  were unlinked had a durable marker).
- `crash_between_marker_and_unlink_is_finished_at_open`; `power_loss_before_marker_sync_trims_nothing`.
- `kill_after_trimmed_frame_then_open_cut_by_power_loss_at_every_call` (review round 1, B1): a trim is killed at
  `trim.after_frame`; the next open, a crash open, is cut by a power loss at each of its storage calls; every
  later open succeeds, and each segment is either still there or covered by a `Trimmed` frame on the disk model.
  Never `Corrupt`. The clean-open variant needs an unsynced `Trimmed` frame in front of a close mark, which has
  one way to happen: the writer is held at `close.before_mark`, the trim is started so that its frame lands in
  the mark's call, and the final sync fails. Frame and mark are then in the cache only; the reopen in the same
  boot is a clean open, and it is cut by a power loss at each call in the same way.
- `reopen_after_trim_through_segment_below_active` (B2): segments 1 to 5, active 5, certified in 5; trim through
  4; then a clean close and reopen, a kill and reopen, and a power loss and reopen. All open, with `first_kept`
  in segment 5. The same with the step-back path: a rollover torn at the opening frame of segment 6 after a trim
  through 4.
- `walk_start_gap_must_be_covered_by_the_floor`: the walk-start segment is removed by hand without a marker, and
  with a marker that names a lower segment: `Corrupt` both times. `walk_may_start_in_a_trim_leftover`: the trim is
  cut after its first unlink; the open walks from the leftover and then removes it.
- `trimmed_frame_behind_a_reapref_cut_counts_for_nothing`: a power loss keeps an unsynced `Trimmed` frame and
  drops the reap body of a `ReapRef` in front of it; the open keeps every segment and reports the old floor.
- `kick_only_pass_syncs_reap_segments_first`: the order of `fdatasync` calls on the storage model.
- `trim_cut_at_every_failure_point`: each `trim.*` point, as a kill and as a power loss, then two opens.
- `trim_before_takes_a_lost_position_by_order`, `trim_before_an_already_trimmed_position_drops_nothing`,
  `trim_before_the_next_seq_is_accepted`, `trim_before_a_position_above_the_next_seq_is_unknown`.
- `leftovers_in_any_subset_open`: a trim cut after the marker, then a power loss that keeps an arbitrary subset of
  its unlinks (the new model mode); the open starts its walk at the bottom of the unbroken run, never crosses a
  hole, and removes the rest. `floor_is_not_taken_from_an_opening_frame_above_e`: a `Trimmed` frame lost with
  the tail of segment `n` while the opening frame of `n + 1` survives; no segment is unlinked.
- `after_last_position_of_a_generation_just_below_the_floor_continues`: the floor is the first position of the
  next generation; `After(p)` with `p` one seq below it reads on, and with `p` two below it is `Trimmed`.
- `missing_segment_above_the_floor_is_corrupt`; `missing_segment_below_the_floor_is_fine`;
  `no_valid_opening_frame_and_no_segment_one_is_corrupt`.
- `trim_floor_survives_rollovers_and_reopens`: the `Trimmed` frame itself is trimmed later; the floor comes from
  a `Checkpoint`.
- `read_at_trimmed_position_is_trimmed`, `after_position_just_below_floor_continues`,
  `beginning_starts_at_first_kept`, `barrier_on_trimmed_position_is_ok`.
- `follower_passed_by_a_trim_gets_trimmed_every_call`; `batch_in_progress_finishes_on_its_pinned_handle`;
  `no_cached_handle_outlives_a_trim`.
- `reap_segment_named_only_by_trimmed_refs_is_reaped_on_schedule`;
  `damaged_reap_header_named_only_by_trimmed_refs_is_deleted`.
- `trim_on_a_full_disk_uses_the_reserved_room`; `trim_without_room_is_nospace`; `trim_on_failed_journal_errors`.
- `concurrent_trims_are_serialized`; `inspect_reports_the_floor_and_leftovers`.
- The crash drivers gain trims; the witness allows a barrier record to be absent only below a floor that a
  completed or cut trim call could have set.
- Seeded bugs: unlink before the marker is synced; unlink trim leftovers in step 6 or in C6, before the open's
  own sync; fail when the walk-start segment is missing; accept a walk-start gap that the floor does not cover;
  count a `Trimmed` frame above a cut; take the floor from step 3's opening frame; start the walk at the lowest
  existing segment above W even across a hole; refuse the next seq in `trim_before`; sync the main segment before the
  reap segments in a kick-only pass; accept a position above the next seq in `trim_before`; compare the floor by
  `Position` order instead of seq; leave `trimmed_through` out of `Checkpoint`; trim the certified segment; accept a
  missing segment above the floor; report one below it as `Corrupt`; cache a handle below the floor.

**R12, R13, R14, R16.**
- `network_filesystem_is_refused_before_anything_is_created` (the directory does not exist afterwards);
  `network_filesystem_opens_with_the_option`; `filesystem_class_table` (type names to classes, `fuse.*`,
  `fuseblk`, unknown names).
- `idle_clock_checkpoint_follows_its_interval`: with `C` above and below `reap_interval`, the count of
  `Checkpoint` frames equals the test clock time divided by `C`; `recent_checkpoint_suppresses_the_idle_one`;
  `crash_bump_uses_the_clock_interval`; v1's `kill_then_clock_behind_at_reopen_keeps_expired_hidden` with `C`
  different from `reap_interval`.
- `error_kind_helpers`.
- `sync_time_equals_held_time`: a sync held at a failure point while the test clock advances 250 ms gives
  `sync_time_max` of exactly 250 ms; `exposure_runs_from_first_uncaptured_write_to_publish`.
- Seeded bugs: check the filesystem after creating the directory; bump by `reap_interval`; measure the pass from
  the tick instead of the capture.

**Format revision 2.** `v1_fixture_opens_and_reads` (a journal written by the v1 tag, kept as a test fixture:
clean, crashed, with reap segments); `revision_2_sizes_are_pinned`; `unknown_flag_is_unsupported_format`;
`v1_decoder_table_rejects_revision_2` (the v1 kind and size table, kept in the test, rejects every new frame).
`v1_full_segment_after_upgrade_defers_internal_frames`: a fixture whose active segment v1 filled to its limit;
with a spare the `Reaped` and `Trimmed` frames land in the next segment; without one the `Checkpoint` is counted
as skipped, the reaper retries, the trim is `NoSpace`, and a close leaves no mark, so the next open is a crash
open. Seeded bug: write the frame across the end of the data area. The trim part of this test is written with
R10, in gate 3.

### 16.2 Revision 5: qualification and CI

- **Power-loss replay of the new paths (owner decision 7: the guest runs only what needs a real filesystem to
  fail).** Revision 5 changes what an open writes and adds a path that unlinks history, and both must hold on a
  real filesystem's write order. Two more `dm-log-writes` workloads, on ext4 and on XFS, each replayed to every
  flush point, then opened and checked against the witness, as the v1 replay does:
  - appends with barriers, a trim, clean close, clean open, more appends with barriers, kill. This covers the close
    mark, the open mark and its pad, the kept spare, and the marker-before-unlink order of a trim;
  - appends, kill, a crash open, more appends with barriers, kill. With R7 built, the first kill leaves a long
    tail so the open seals; without R7 the same workload covers the zeroing crash open.
  Nothing else is added to the guest for ext4, XFS and overlayfs: the simulated disk covers the rest.
- **btrfs (R11).** In the QEMU guest, which boots the host's kernel: the build script checks that
  `/lib/modules/$(uname -r)/kernel/fs/btrfs` exists (it does on the current build host) and adds the module, its
  dependencies and `mkfs.btrfs` to the initramfs; if the module is missing, the results say so plainly and the cell
  is skipped. Qualification is two things only (cut down in review round 1, M3). First, the v1 `dm-log-writes`
  replay and the first workload above, on btrfs as `mkfs.btrfs` makes it (copy-on-write on) and with `chattr +C`
  on the empty journal directory. Second, one probe on a small, nearly full btrfs with copy-on-write on: an
  overwrite of pre-filled zeros that returns `ENOSPC` must fail the journal, and the journal must reopen. The
  real-storage tests, `crash_process`, the whole-VM kills and the snapshot probe are not run on btrfs.
- **Guest speed numbers (R11, R12): a benchmark, not qualification.** The benchmark binary runs in the guest on
  overlayfs (upper layer on ext4) and on the ext4 below it, quiet, and under the fsync load if the load script
  runs in the guest. One more pair on btrfs, with and without `+C`: append p99 into a pre-filled segment against
  a growing file, which is the number behind the advice of section 20.3. The tables are labeled "guest numbers":
  they compare filesystems in the same guest, not with the host tables. No pass or fail hangs on them.
- **Network filesystems.** Not qualified, and no guest cell: open refuses them.
- **CI.** One new job, `minimal tokio`, on the pinned stable toolchain (section 13). The guest cells stay out of
  CI, as in v1.
- **Benchmark.** The crate store reads `Info` before and after each run and reports sync time and exposure. The
  acceptance reading stays open (D7): the results report plain-append p99 and all-appends p99 side by side.

## 17. Builder notes

Left to the builder: internal module layout; batching details; the CRC implementation; exact metric names; the
example binary's output format. The v1 order, each step ending with its tests green: (1) storage seam and model,
format, writer, preparer, sync, barrier and failure state, single main log; (2) recovery, the kill and power-loss
simulations; (3) reap side segments and the reaper; (4) readers, index, followers, shutdown; (5) inspection,
qualification and benchmark. v1 tracked production and test line counts against the first review's estimate
(1,800-2,600 production, 2,800-4,200 test) and came out about three times larger
(`docs/results/phase1-durable-log.md`).

Revision 5, suggested review gates (an implementation plan comes after this revision is reviewed; regrouped in
review round 1). Units inside a gate can be built in parallel:

1. **API and options, no format change:** R2, R3, R12 (the refusal), R13, R14, R16, R4 (the CI job), the
   `#[non_exhaustive]` changes, and R1 with the tests that need no new frame. Tests of R1 and R2 that need a
   `Withdrawn` frame or a trim wait for gates 2 and 3.
2. **Format revision 2 and the clean open:** R17, R9, R5 with R6, R8 (short segments, prefill modes), the close
   mark rule of section 12, the marks' rollover (5.2, C7), and the crash open without R7 (steps 6 and 9). The R1
   and R2 tests on a withdrawn position come here, with R9. Tests of R5 and R17 that need a trim wait for gate 3;
   section 16.1 names each under "Gates".
3. **Retention, reviewed as a recovery change:** R10. Its review covers what a recovery gate covers: the walk
   start and the gap rule, the order of unlinks against the open's sync, steps 5b, 5c and 8, the trim gate at
   close, and the crash drivers with trims. The R1 and R2 tests on trimmed ranges and the trim parts of the R5
   and R17 tests come here.
4. **Qualification, benchmark, documentation, results** for gates 1 to 3: the replay workloads, R11, the guest
   speed numbers, R15, section 21. The open-time cells of section 21 measure what a zeroing crash open costs.
5. **Sealing, last and droppable:** R7, alone, with the long crash runs and its own replay workload. It is built
   only if the owner asks for it after gate 4's numbers (section 23, question 3). Leaving it out touches nothing
   in gates 1 to 4: they ship the crash open "without R7" of section 8, which zeroes the whole tail as v1 does,
   and they refuse a `SEALS` flag as `UnsupportedFormat`.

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

**Revision 5 (2026-12-08).** Not a review: a design revision after the first consumer integrated v1 as a prototype
and reported back, and after the owner decisions D7 to D11 (section 3). What it changed is listed under "Revision 5
changes" at the top. Findings of earlier reviews that this revision leans on or changes:

| Earlier finding | What revision 5 does with it |
|---|---|
| Gate 3 M1: zero the active segment's tail on every open, because zeros in the cache prove nothing. | A clean open decides by the close mark and the open mark, not by reading the tail; a crash open zeroes only a tail of at most 1 MiB and seals a longer one (8). |
| Gate 3 re-review: rewrite a predecessor to its end in step 7. | Kept for unsealed predecessors. A sealed tail is never read or rewritten (8). |
| Gate 3 M2: accept a `GenerationStart` at least as high as the header's generation. | Kept for reading what v1 wrote. New opens no longer resume a segment that an earlier open activated without its frame; the walk does not enter it (8.4). |
| Review 3 B1: no spare survives an open. | Still true for a crash open. A clean open keeps its spares (8). |
| Gate 5 N1: the close mark, so clean restarts do not move journal time. | The same mark now also decides clean or crash open and whether the generation continues (5.5, 8). |
| Gate 4 note: `UnknownPosition` below the first segment is unreachable. | That branch is now `Trimmed` (10). |
| Phase 1 open decision 1: a barrier on a position whose observer panicked. | The position is burned with a `Withdrawn` frame (6.2). |
| Phase 1 open decision 4: every open writes up to one segment of zeros. | Removed (8); D9. |
| Phase 1 open decision 9: sync timing in `Info`. | Added (13); D8. |

**Revision 5, review round 1 (2026-12-08).** An independent review of the revision as first written: two blockers,
four major findings, minor findings and nits. All are fixed in the text; nothing was declined. The first two would
have made a journal unopenable; both were in retention (R10), which is why section 17 now reviews R10 as a recovery
change.

| Finding | Fix |
|---|---|
| B1. A crash open unlinked trim leftovers in step 6, before step 7 had made the `Trimmed` frame durable. Kill after the frame, reopen, power loss before step 7: the segments are gone and no marker is left; every later open is `Corrupt`. | Trim leftovers are unlinked in step 8, after the recovery sync, and in C8, after C7's sync (8, 10). Test `kill_after_trimmed_frame_then_open_cut_by_power_loss_at_every_call`; seeded bug "unlink in step 6 or C6". |
| B2. Recovery's walk starts in the segment named by the active segment's opening frame, usually the one before, and a trim could drop it: `Corrupt` at the next open, also on the step-back path. | The walk starts at the lowest segment that exists at or above that one; step 5c accepts the gap only when the final `trimmed_through` covers it. The same rule for the inspector and for the step 8 pre-walk (8, 10, 14). Test `reopen_after_trim_through_segment_below_active`. |
| M1. Clean-open case 1 had a hole: a torn frame after a close mark, a crash open whose zeroing sync fails, then a clean open in the same boot left up to 40 stale bytes above the open mark. No loss, but the tail invariant was false. | C7 writes zeros up to `E + OPEN_PAD` (4 KiB) in the same write and sync. Case 1 states the lemma "at most one unfinished frame after a close mark" with its proof (8). Test `failed_zero_sync_after_a_close_mark_leaves_no_stale_byte`. |
| M2. "The close mark is the last write" was stated as v1 behavior. It is not: a `Reaped` frame can follow the mark. | Section 12 states the new writer rule (internal requests before the mark, `Closed` after it) and the hold points `close.before_mark` and `close.after_mark`. |
| M3. Qualification missed the power-loss replay of the new paths and spent the guest on btrfs probes. | 16.2: two replay workloads on ext4 and XFS (trim, close, clean open, crash; crash open). btrfs is cut to the replay and the `ENOSPC` probe. The overlayfs and btrfs speed numbers stay as a benchmark. |
| M4. Breaking changes were not listed. | Section 13, "Breaking in 0.2". `Start` becomes `#[non_exhaustive]`. |
| Minor: a segment v1 filled has 136 reserved bytes, too few for a revision 2 `Checkpoint` and a `Reaped`. | 5.2: the frame that does not fit goes to the next segment, or is deferred in the safe direction. Test `v1_full_segment_after_upgrade_defers_internal_frames`. |
| Minor: C7 said only the close mark lies between the certified end offset and E. | C7 names what lies there (every internal frame since the last record) and what it costs; the test is renamed and counts one range (8, 16.1). |
| Minor: classification said "visible end"; v1 counts positions offered to observers as issued. | Section 11 says "next seq to be issued" and defines it; test `position_offered_to_an_observer_counts_as_issued`. |
| Minor: exposure was undercounted, because any capture cleared the note. | 6.4: only a certifying capture takes the note. |
| Minor: a trim on another clone could still unlink after `close` released `LOCK`. | A trim gate that `close` passes before it releases the lock (10, 12). |
| Minor: `trim_before` with a lost or unknown position; "just below `first_kept`" across generations; a `Trimmed` frame behind a `ReapRef` cut. | Section 10 and step 5b define each; a future position is refused (section 23, question 5). |
| Minor: no trim failure points. | Named in section 8, with close and leftover points. |
| Minor: step 5 needed the clean decision that came after it. | Step 5 is ordered a to d; the tail check comes last and picks the probe or the full scan. |
| Minor: "no open RustSec advisory" can conflict with a floor near 1.27. | 13: "builds and passes" wins unless the advisory affects an API the crate calls (section 23, question 14). |
| Minor: the gate order put R1's tests before R9 and R10. | Section 17 is regrouped. |
| Nit: "no new file" in a crash loop. | Corrected: a new short segment when the frame does not fit (8). |
| Nit: a rollover torn at activation makes sealing strand an empty segment. | Stated under "What sealing strands" (8) and in question 3. |
| Nit: the R8 seeded-bug test waited on a timer. | It asserts on the preparer's pending request at a hold point (16.1). |
| Question 3: the reviewer prefers to decide on sealing after measuring. | R7 is the last, droppable gate; question 3 gives both views. |
| Estimate: the reviewer expects about 2,200 production lines. | Section 22 is redone: about 2,100. |

**Revision 5, review round 2 (2026-12-08).** A re-review of round 1's fixes. No blocker; B1, B2, M1 and M2 held.
One major finding, eight minor ones and nits; all fixed, nothing declined.

| Finding | Fix |
|---|---|
| MJ1. The crash open that gates 1 to 4 ship (no R7) was not specified; "case c for every crash open" read literally gave `NoSpace` when the `GenerationStart` did not fit. | Steps 6 and 9 state both procedures. Without R7: zero the whole tail; case a, else a short segment with flags 0; `NoSpace` only if that cannot be made. Such a build answers a `SEALS` flag with `UnsupportedFormat` (8, 17). |
| 1. Trim against close: section 10 said `Closed`, section 12 said the waiting frame is written before the mark. | Section 12's rule is the one; section 10 now refers to it. |
| 2. With "no room" for the close mark the flag was never set; a late `Trimmed` frame could wait for a sync that never comes and hang `close`. | The flag is set when the close request is served, written or not; the sync thread's exit wakes sync waiters with `Closed` (12, 10). |
| 3. Marks and the reserve; internal frames roll into a ready spare in v1, and a close mark near a segment end, or a long loop of clean restarts, ended in a crash open and a new generation. | 5.2 gives the order for every internal frame. The close mark rolls as the second frame of the next segment, and `close` may wait for a short segment. The open mark goes into a kept spare or a short segment (C7); it does not use the reserve. The one exception, a full disk at close, is stated (5.5). The round 1 clause "certified end offset lies in E's segment" is gone. |
| 4. Tests of R2, R5 and R17 that need R9 or a trim sat in earlier gates. | "Gates" notes in 16.1 and section 17 split them, as for R1. |
| 5. Step 3's lower bound on `trimmed_through` could bring B1 back. | Removed: the floor comes only from the walk's frames at or below E. Test `floor_is_not_taken_from_an_opening_frame_above_e`. |
| 6. `trim_before(last + 1)` was refused. | The next seq is accepted; only positions above it are refused (10). |
| 7. "Leftovers form one run" relied on un-fsynced unlinks persisting in order. | The walk starts at the bottom of the unbroken run that ends at the last activated segment; leftovers may be any subset. The simulated disk's text matches what v1 built (a prefix per directory) and gains a subset mode for unlinks (16). |
| 8. A seal that names a trimmed segment could not be checked as written. | Step 3: checked by name and alignment only, applied to nothing (gate 5). |
| Nits. | "No certifying capture" (6.4, 13); the internal reply can be `Closed` (6.1); the lemma covers a v1 `Reaped` frame after the mark, with a fixture variant; the M1 test is renamed `failed_zero_sync_after_ordinary_frames_stays_a_crash_state`; the clean variant of the B1 test states how its state is reached. |

## 20. Documentation to add (R15, R14)

The README (which is also the rustdoc front page) and the `Options` docs get the two sections below when revision 5
is built. A consumer who meets the crate for the first time sees a journal that takes tens of MiB while empty, and
cannot tell why from the public docs. The text here is the content, not the final wording.

### 20.1 Why segments are filled with zeros

- An append that makes a file grow, or that changes which blocks the file owns, makes the next sync wait for a
  filesystem journal commit, and appends stall behind it. An append into blocks that were already written and
  synced does not. Phase 0 measured it under heavy CPU and fsync load
  (`docs/results/phase0-write-speed.md`): append p99 51-104 ms with a growing file or an `fallocate`
  reservation, 1.5-1.9 ms with a pre-filled file, which is the same as not syncing at all.
- So the journal fills each segment with zeros and syncs it before use, in the background, and a tail of zeros in
  a segment file is normal.
- What it costs, and when each cost is paid:

| Cost | Size | Paid when |
|---|---|---|
| Disk, new journal | 1 MiB + `spare_segments x segment_size` (+ `reap_segment_size` with a TTL): 33-34 MiB at the defaults | The short segment at the first open; the spares in the background after it (or in `open` with `Prefill::OnOpen`, or in `prepare()` with `Explicit`) |
| Disk, steady state | `(1 + spare_segments) x segment_size` beyond the records kept, plus reap segments in use | From the first rollover on |
| Write volume | Every byte is written twice: zeros, then data | The zeros in the background (or where the consumer chose); the data at append |
| Open time, clean | One write of a few KiB and one sync | Every open after a clean `close` |
| Open time, after a crash | The data that was unsynced at the crash, and zeros: at most 1 MiB if sealing (R7) is built, up to one segment if not | Only the first open after an unclean stop |
| Rollover | Nothing on the append path when a spare is ready; a wait of one fill when it is not | When a segment is full; `Info::spare_waits` counts the waits |

- On a copy-on-write filesystem the pre-fill does not help (section 20.3).

### 20.2 How to choose `segment_size`

- **Largest record.** `max_record` must be at most half of `segment_size`. The largest record the consumer will
  ever write sets the floor: records up to 2 MiB allow 4 MiB segments. The default pair is 16 MiB and 32 MiB.
- **Disk before the first record:** 1 MiB + `spare_segments x segment_size` (+ the reap spare). Steady state:
  `(1 + spare_segments) x segment_size`.
- **Open time** no longer depends on `segment_size` (v1: up to one segment of zeros per open), except with
  `Prefill::OnOpen`, which fills the spares inside `open`.
- **Rollover rate:** one per `segment_size` of appended frames. Each rollover makes the preparer write one segment
  of zeros in the background.
- **When an append waits for a spare:** only when it needs a new segment and none is ready: sustained appends
  faster than the disk fills zeros (tens of MiB/s; inferred, section 21 measures it), a burst larger than the
  spares ready, or `Prefill::Explicit` without a `prepare()` call. Raise `spare_segments` for bursts.
- **Retention grain:** `trim_before` and `trim_older_than` drop whole segments, never the active one. Choose a
  segment small enough that it fills within the retention period the consumer wants.
- **History cost:** 40 bytes of memory and one 64-byte read at open per segment kept.

Worked examples (sizes from the formulas above; times are inferred until section 21 is measured):

| | A small service that opens the journal at every process start | A high-throughput service that stays up |
|---|---|---|
| Records | a few KiB at most, a few hundred KiB now and then; tens per second in bursts | up to 16 MiB; many MiB per second |
| `segment_size` / `max_record` | 4 MiB / 1 MiB | 32 MiB / 16 MiB (defaults), or larger segments |
| `spare_segments`, `prefill` | 1, `Background` | 2, `Background`; or `OnOpen` to pay the fill before taking traffic |
| Disk, new journal | 5 MiB (6 with a TTL) | 65 MiB (66 with a TTL) |
| Disk beyond history, steady | 8 MiB | 96 MiB |
| Clean open | a few KiB, one sync | the same |
| Rollover | every 4 MiB of appends: hours or days at this rate; the fill is 4 MiB in the background | every 32 MiB; a burst of up to 64 MiB never waits |
| Retention grain | 4 MiB of history | 32 MiB of history |

### 20.3 Filesystems

- Qualified: ext4, XFS, Docker overlayfs (as v1), with guest write-speed numbers for overlayfs once measured.
- btrfs: with copy-on-write on (its default), every overwrite of the zeros allocates new blocks, so the pre-fill
  buys nothing, appends can stall as with a growing file, and a nearly full filesystem can return `ENOSPC` to an
  append, which fails the journal until reopen (all inferred until section 21 measures it). Advice: before the
  first open, create the journal directory and run `chattr +C` on it while it is empty; files created in it then
  overwrite in place. Costs of `+C`: btrfs keeps no data checksums for those files (the journal has its own
  CRC-32C per frame, which detects damage but cannot repair it from a mirror), compression is off, and after each
  snapshot of the directory every block is copied once when it is next written. The journal does not set the flag
  itself.
- ZFS and other always-copy-on-write filesystems: not qualified. Expect the behavior of a growing file.
- NFS, SMB and other network or host-shared filesystems (also the shared folders of some container and VM
  setups): refused at open, with `Options::allow_network_fs` as an opt-in without guarantees.
- tmpfs: restart-only storage, as v1.

### 20.4 Smaller additions

- An example for a consumer whose own API closes through `&self`: `Journal` is a cheap clone of one shared journal,
  and `close` takes its handle by value, so the wrapper clones and closes:
  `async fn close(&self) -> Result<()> { self.journal.clone().close().await }`. Every other clone gets `Closed`
  from then on.
- The generation as a signal: the same generation after a restart means nothing was lost.
- `Start::AtOrAfter` as the cursor to use for "continue from here" when loss does not need to be noticed.
- Prefill modes, `prepare()`, and the `Info` fields.
- The upgrade note: v1 builds cannot open a journal that revision 5 has opened; and the "Breaking in 0.2" list of
  section 13 as a changelog entry.
- The tokio requirement is a lower bound, chosen by what builds and passes; the consumer's lock file and audit
  decide the version in use.

## 21. Measurements for the next results

The next results file (`docs/results/`, one file for the phase) must report these, each marked measured or
inferred, with the commands. Timing claims in this revision are inferred until then. Numbers a consumer reported
are not this project's measurements and are not copied into the results as such.

1. **Open time.** A benchmark mode that opens, reports the time of `open` and the bytes written and syncs made
   (from the storage counters), and closes. Cells: new journal; clean open; crash open after a process kill with
   unsynced appends; crash open with a long tail (sealing) and with a short tail (zeroing). Each at the default
   `segment_size` (32 MiB) and at a small one (4 MiB), quiet and under CPU + fsync load, 3 runs per cell, and each
   again with `Prefill::OnOpen`. For comparison: the v1 tag in the same cells. Sealing (R7) is the last gate, so
   the first results have no sealing cell: their crash cells show what a zeroing crash open costs, and how long
   the preparer's fill takes after it, and the owner decides on R7 with those numbers.
2. **The clean probe against a full scan** (section 23, question 2): clean-open time with a cold page cache at both
   segment sizes, with the probe and with a scan of the whole tail and spare.
3. **Sync timing and exposure** from `Info` (D8): sync passes per second, mean and maximum pass time, mean and
   maximum exposure, quiet and under load, bursty mode. This is the crate's real power-loss window; it replaces
   the number inferred from the Phase 0 prototype (0.4-0.7 s under load).
4. **Plain and barrier-inclusive latency** (D7): append p50 / p99 / p99.9 / max for plain appends, for barrier
   appends and for all appends together, against the no-sync control of the same run, quiet and under load, with
   an independent re-run of the load cell. Both readings of the 100 ms target are reported; the owner decides
   which one counts.
5. **Fill throughput and spare waits:** the preparer's fill rate `R` quiet and under load at 4 MiB and 32 MiB;
   the append rate at which `spare_waits` starts to rise in max-throughput mode; the wait after an open into a
   short segment under a burst; `Explicit` with and without `prepare()`.
6. **Idle writes:** writes and syncs per hour of an idle journal with unreaped records at
   `clock_checkpoint_interval` 30 s and 5 min (counts from the test clock run, plus one real-time spot check).
7. **Guest numbers, labeled as such:** overlayfs against ext4 in the same guest (append p99, barrier p50 / p99);
   btrfs with copy-on-write on and with `+C`: the pre-filled against the growing file. Guest qualification: the
   replay workloads of section 16.2 on ext4, XFS and btrfs, and the btrfs `ENOSPC` probe.
8. **The tokio floor:** the version found, and the CI job's result on it.
9. **Disk use** of a new journal and after the first rollover, at both segment sizes, against the formulas.
10. **Size:** production and test lines against section 22, and the teeth rows per gate.

## 22. Size estimate

Non-blank lines, comments included, counted as v1 counts them. v1's own estimate was low by about three times, so
these are made from v1's measured density (for example: recovery 1,025 lines, the reaper 150). Redone in review
round 1: the first table said about 1,675 production lines; the reviewer expected about 2,200. The fixes added
work (the walk start and gap rule, the pad, the close rule, the trim gate, the upgrade rule for the reserve), and
the first numbers for R5, R8, R10 and R17 were low against v1's density. The numbers still carry about 30% either
way, and v1's history says the error is more likely upward. "Other" is shell, CI and documentation.

| # | Item | Production | Test | Other |
|---|---|---|---|---|
| R1 | `AtOrAfter` | 90 | 260 | |
| R2 | `from_parts`, `parts`, format promises, issued-position rule | 30 | 90 | |
| R3 | `visible`, `visible_after` | 40 | 100 | |
| R4 | tokio floor | 0 | 0 | 60 |
| R5 | Clean open, open mark and pad, kept spares, close-mark rule in the writer | 260 | 620 | |
| R6 | Generation continues after a clean close | 70 | 250 | |
| R7 | Seal, short segment at a crash open, fallback | 380 | 800 | 60 |
| R8 | Prefill modes, `prepare`, short first segment, `Info` | 220 | 400 | |
| R9 | `Withdrawn` | 110 | 280 | |
| R10 | Retention: trim, marker, walk start and gap rule, leftovers, trim gate, readers, inspector | 560 | 1,150 | |
| R11 | btrfs: filesystem class, guest replay and probe | 20 | 20 | 150 |
| R12 | Network refusal; guest speed benchmark | 70 | 120 | 150 |
| R13 | Clock checkpoint interval | 50 | 160 | |
| R14 | Error helpers, close example | 20 | 30 | |
| R15 | Documentation, breaking-changes list | 0 | 0 | 230 |
| R16 | Sync timing and exposure | 70 | 140 | 40 |
| R17 | Format revision 2 (sizes, flags, v1 fixtures, reserve after an upgrade) | 130 | 280 | |
| | Replay workloads for the new paths (16.2) | 0 | 0 | 120 |
| | Open-time benchmark mode (section 21) | 0 | 0 | 250 |
| | **Total** | **about 2,120** | **about 4,700** | **about 1,060** |

For scale: v1 is 7,597 production and 10,037 test lines. Without R7 (gates 1 to 4) the totals are about 1,740
production, 3,900 test and 1,000 other.

## 23. Open questions for the owner

Each has options and a lean. D7 and D11 are the owner's own deferrals and are listed last.

1. **A new generation only after an unclean stop (R6).** v1 starts one at every open.
   - a. As proposed: create and crash opens only. Positions run on across clean restarts; a generation change
     then means "there was an unclean stop". The table grows per crash, not per open.
   - b. Keep v1: every open. Simpler to state; every restart looks like a reset to a consumer.
   - Lean: a. The clean open of R5 needs the open mark either way, so b saves little.
2. **How a clean open checks the tail (R5).**
   - a. A 1 MiB probe after the close mark (proposed). Open cost does not grow with `segment_size`. Limit: media
     damage that erases the next run's open mark and a full MiB after it, but not what follows, goes unnoticed.
   - b. Scan the whole tail and the spares, as v1's step 5 does. Closes that limit; costs a read of up to
     `(1 + spare_segments) x segment_size` per open, cheap when cached, slow on a cold slow disk.
   - Lean: a, and measure both (section 21, item 2) before the build fixes it.
3. **Open cost after a crash (R7).**
   - a. Seal and continue in a new short segment (the design of section 8): no open writes more than 1 MiB of
     zeros.
   - b. Keep zeroing after a crash only: a crash open costs up to one segment, as every v1 open does; clean opens
     are already cheap with R5. No change to the zero-tail rules.
   - c. Build a only after measuring b.
   - Two views. The author's first lean was a, as its own gate right after the clean open: D9 (the consumer, not
     the journal, chooses when a fill is paid), requirement 13 (reopen quickly after an unclean stop), and the
     design trusts no byte from before the crash. The reviewer prefers c: R5 already removes the common cost, so
     what is left is one zero write per unclean stop; sealing strands up to a segment of disk per crash until it
     is trimmed, a whole empty segment when the crash falls inside a rollover; the preparer fills a full-size
     spare right after a sealing open anyway, so the write moves off the open path and does not go away; and it
     touches the rule that three reviews had to correct, for about 380 production and 800 test lines.
   - Lean now: c. The reviewer's points hold, and the plan already allows it at no cost: R7 is the last gate and
     can be dropped (section 17). The first results measure the zeroing crash open at both segment sizes (section
     21, item 1). If the owner wants a now, the order of gates does not change; only gate 5 is no longer optional.
4. **A barrier on a withdrawn position (R9).**
   - a. `Ok` once the `Withdrawn` frame is synced (proposed): a barrier certifies the prefix, gaps included; no
     state to keep; the same answer before and after a restart.
   - b. An error: needs a set of withdrawn positions in memory, and after a reopen the answer would be `Ok` anyway.
   - Also: `ObserverPanicked` gains a `position` field so the caller can clean up what its observer stored. That
     changes a public error variant.
   - Lean: a, and add the field.
5. **Retention (R10).**
   - a. Explicit calls only (proposed): `trim_before`, `trim_older_than`.
   - b. Also an option that trims by age on its own, run by the reaper thread.
   - c. Also a time-based rollover (`roll_after`), so that a journal that writes little still gets segments old
     enough to trim. Each forced rollover costs one segment of zeros.
   - Lean: a now. c is the likely next step for a consumer with a strict age limit and little data; small
     segments cover it until then.
   - A detail open to correction: `trim_before` refuses a position that was never issued (`UnknownPosition`)
     and takes a lost or already trimmed one by its order (section 10). The other choice is to take every
     position by its order, as `AtOrAfter` does; a made-up high value would then drop all history but the last
     segments.
6. **`Position::from_parts` against D2** ("Let the typing system do the work for you").
   - a. Add it (proposed). Two numbers in, two numbers out; still no single-number form and no arithmetic.
   - b. Only promise the encodings; consumers cut the 17 bytes themselves.
   - Lean: a. b gives the same power with more room for mistakes.
7. **Prefill default and the short first segment (R8).**
   - a. `Background`, and a new journal starts in a 1 MiB segment (proposed): a new journal is 33 MiB instead of
     64, and its first open writes 1 MiB instead of 32.
   - b. Keep a full first segment.
   - Lean: a.
8. **Default `segment_size`** (part of D11).
   - a. Keep 32 MiB with `max_record` 16 MiB (requirement 7 asks that 16 MiB records be possible).
   - b. A smaller default pair, such as 8 MiB and 4 MiB, with 16 MiB records as an opt-in.
   - Lean: a for now. With R5 and R8 the size no longer sets the open time; decide with the numbers of section 21.
9. **btrfs: set `+C` automatically (R11)?**
   - a. No (recommended): document the advice, report the filesystem class in `Info`. Setting the flag needs an
     `ioctl`, so `unsafe` code or a new dependency in a crate that has neither; it turns off btrfs data checksums
     for the journal, which is the operator's call; and it only works on an empty directory.
   - b. Yes, behind a cargo feature, when the journal creates its directory.
   - Lean: a; look again once the guest numbers show how much `+C` matters.
10. **Network filesystems (R12).**
    - a. Refuse by default, with an opt-in (proposed). The list includes FUSE and host-shared folders, so some
      development setups will need the opt-in.
    - b. Allow, and only report the class in `Info`.
    - Lean: a. A journal on a share that two hosts can open is the kind of failure that should be loud.
11. **The idle clock checkpoint interval (R13).**
    - a. Default stays tied to `reap_interval` (30 s, v1's behavior), with the new option to raise it.
    - b. A longer default, such as 5 min: a tenth of the idle writes; after a crash with the system clock behind,
      an expired record can be readable for up to 5 min longer, and a crash open can expire records up to 5 min
      early.
    - Lean: a. Revision 5 already drops the idle checkpoint when another `Checkpoint` was written within the
      interval.
12. **Exposure counters in `Info` (R16)**, beyond the sync timing the owner accepted (D8).
    - a. Add them (proposed): the power-loss window measured directly, per certifying pass.
    - b. Only count, total and maximum sync time; the benchmark estimates the window as interval plus sync time.
    - Lean: a.
13. **No way back to v1 (R17).** A journal that revision 5 has opened cannot be opened by a v1 build
    (`UnsupportedFormat`). With one consumer still at the prototype stage and a git dependency (D10), the lean is
    to accept this and say it in the README.
14. **The tokio floor against advisories (R4).** The lowest tokio that builds and passes is expected near 1.27;
    tokio has an advisory in a part the crate does not use, fixed only in later releases (suspected, to be
    checked).
    - a. "Builds and passes" sets the floor; an advisory raises it only if it affects an API the crate calls
      (proposed). The consumer's lock file and audit pick the real version.
    - b. The floor is the lowest release with no open advisory at all. Simpler to defend; it brings back part of
      the problem R4 solves, since the floor then moves with every tokio advisory.
    - Lean: a.
15. **The load target reading (D7).** Deferred by the owner: "Defer - let's revisit with numbers on the next
    build." Section 21, item 4 reports both readings.
16. **The calls open to correction (D11).** Deferred by the owner: "Discuss after next round of revisions."
    Section 15 lists each call and what this revision does to it; questions 1, 4, 8, 9 and 11 above are the ones
    this revision reopens.
