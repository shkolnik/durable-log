# Requirements

Written for the first consumer: a long-running local service that journals every request, response and event
as small opaque records (typically 80-200 bytes, occasionally a few hundred KiB), about 12 records per user action
made one after another, readers following the journal live, and nothing written while idle. MUST / SHOULD as in
RFC 2119. Items marked **(owner)** are open decisions.

## Functional

1. MUST assign each appended record a strictly increasing u64 position. **(owner)** Density and never-reuse across
   power loss conflict with visible-before-durable (see `CLAUDE.md` section 3); the contract must let a consumer
   detect a reset (e.g. a generation number or a per-open base).
2. MUST make records visible to readers in position order: no reader sees N+1 without N (except reaped records).
3. MUST support "all records with position >= k, in order" from any k, tolerating gaps left by reaping.
4. MUST provide a post-visibility wake-up for followers that is lossy-safe (a lagging follower re-reads).
5. MUST run a caller-supplied observer with the assigned position under append serialization, before visibility; a
   refused append runs no observer and consumes no position.
6. MUST delete a chosen class of records (reapable, by age) without scanning the whole log.
7. MUST store opaque bytes up to at least 16 MiB per record; no schema in the store.
8. SHOULD offer bounded range and "latest" reads, with byte limits and a progress cursor.

## Durability

9. MUST NOT expose a record to any reader before it would survive a crash of the writing process (it is in OS
   buffers).
10. MUST, after any crash, recover to a consistent prefix of the append order: no holes, no torn records.
11. MUST provide a durable barrier: wait until a given position has been synced to stable storage.
12. SHOULD bound the power-loss window for records not behind a barrier, and state it. **(owner)** proposed: sync every
    100 ms when dirty, best effort.
13. MUST reopen quickly after an unclean shutdown; open time SHOULD NOT scale with total history.
14. MUST fail loud: I/O, decode or corruption below the certified-durable boundary is an error, never an empty
    result or a silent truncation.

## Performance

15. MUST keep sync off the append path: appenders never wait on another append's fsync.
16. SHOULD keep append-to-visible p99 at or under about 100 ms under heavy CPU + fsync load from other processes on the
    same filesystem (the baseline being replaced: p50 195 ms / p99 1,085 ms per record).
17. SHOULD sustain at least 100 appends/s under that load.
18. MUST keep quiet-machine append latency in the low milliseconds or better.
19. SHOULD keep a reader's cost proportional to new records, not total history.
20. SHOULD bound memory explicitly and stay small enough for single-board ARM computers.

## Concurrency and integration

21. MUST support one writer process with concurrent async (tokio) writers and readers, never blocking tokio worker
    threads on fsync.
22. MUST refuse a second process opening the same journal (exclusive lock held for the store's lifetime).
23. MUST NOT let caller cancellation reorder or orphan an accepted append.
24. MUST offer an explicit close / shutdown that drains accepted appends and syncs, without waiting on readers.

## Operational

25. MUST build statically for `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl`.
26. SHOULD be pure Rust with few, well-known dependencies; permissive licenses only.
27. SHOULD add little binary size.
28. MUST remove reapable records logically within TTL + GC interval; SHOULD state a physical-deletion bound.
   **(owner)** whether that bound becomes a guarantee.
29. SHOULD keep the on-disk format portable across architectures and versioned.
30. SHOULD leave room for a later encrypt-every-record layer (codec / key id per frame; nonce design aware of
    position reuse).
31. SHOULD make record bytes inspectable by tests (a consumer greps raw files to prove a secret is or is not on disk).
