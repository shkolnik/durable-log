# Filesystem qualification

These scripts check the journal on real kernel filesystems under failure: ext4, XFS and Docker-style overlayfs
(`CLAUDE.md` section 3, spec section 16), and btrfs (spec 16.2, R11). They run inside a QEMU system guest, where the
test is root. The host needs no root and no Docker. Everything else stays on the simulated disk in the normal test
suite; the guest suite is kept to what needs a real kernel filesystem under failure (owner decision 7).

tmpfs is restart-only storage: it keeps the journal across a process restart but loses everything at a power loss
or reboot. Nothing here qualifies it, and nothing should rely on it for durability.

## What each script proves

### `overlayfs.sh`

Mounts an overlay the way Docker's overlay2 driver mounts a container: two read-only lower layers, an upper layer
and a work directory on ext4, `index=off`. On it, the guest runs the crate's real-storage tests (`storage::real` unit
tests, `open_errors`, and the real-storage tests of `recovery` and `read`), `crash_process` plain and with reapable
records, and witness-checked workloads. One journal is written into a lower layer first and then opened through the
overlay.

It shows that the journal works on overlayfs: `fs_type` prints the statfs magic `0x794c7630` and the journal reports
`overlay`. Process kills keep every acknowledged record. A journal shipped in an image layer opens through the
overlay; recovery's writes copy its files up, and the witness still holds.

### `xfs-loop.sh`

Runs `crash_process` (plain and reapable) on ext4 and on XFS made with `mkfs.xfs`, on virtual disks. Then it measures
append latency with the block queue's `stable_writes` flag off and on, on ext4 and XFS, on a write-throttled disk,
and runs a witness-checked workload with stable pages on.

It shows process-kill safety on both filesystems, and the stable-pages cost that spec 16 names: with stable pages,
an append into a page under writeback waits for that writeback. The latency is measured, never asserted.

### `dm-log-writes.sh`

Puts the journal's filesystem (ext4, then XFS) on a `dm-log-writes` target that logs every write, flush and FUA to a
second disk. A workload appends with barriers and keeps its witness in guest memory. Then `dlog-replay` replays the
log onto a third disk and stops at every flush or FUA entry. At each one, a copy-on-write snapshot of the replay is
mounted (filesystem recovery runs), the journal is opened twice (two recoveries) and the witness is checked.

It shows block-level power loss at every flush point: every barrier-confirmed record and everything published
durable before that point is present and byte-identical; the survivors are a prefix of the acknowledged order;
nothing appears that was never written; the generation rule holds; open never fails.

### `replay-v02.sh`

The same replay for the paths v0.2 adds (spec 16.2), on ext4 and XFS, with two workloads:

- `crash-open`: appends, kill, a crash open, more appends with barriers, kill. It covers the crash open that zeroes
  the tail (without R7). Each half runs in a child process that kills itself with `SIGKILL` after its last append,
  so nothing is closed and what reached the page cache stays, as in a process kill.
- `trim-clean`: appends with barriers, a trim, clean close, clean open, more appends with barriers, kill. It covers
  the close mark, the open mark and its pad, the kept spare, and the marker-before-unlink order of a trim. The first
  half (records `0..N/2`) runs in a child that certifies its records, calls `trim_before` with the position of record
  `3N/8` and closes; the workload fails if that trim removes no segment. The second half runs in a child that must
  open clean with the same generation and kills itself after its last append.

It shows the same as `dm-log-writes.sh` for these paths, at every flush point, and the trim rule (below).

### `btrfs.sh`

The guest boots the host's kernel, so btrfs is there only if the host has the module
(`/lib/modules/<release>/kernel/fs/btrfs`). Without it, the script prints "btrfs module not found: cell skipped"
and exits 0. With it, `lib.sh` adds the module, `mkfs.btrfs` and `btrfs` (from the btrfs-progs package), and the
host's `chattr` and `lsattr` to the initramfs. The script runs two things only:

- the replay of the v1 workload and of `trim-clean` on btrfs as `mkfs.btrfs` makes it (copy-on-write on), and again
  with `chattr +C` on the empty journal directory (the files made in it inherit the flag; the log shows `lsattr`);
- the `ENOSPC` probe on a small btrfs with copy-on-write on: once the journal's spares are ready, a filler file
  takes all free space; appends then overwrite the pre-filled zeros of the current segment, which needs new blocks.
  The journal must fail with `Failed`, refuse the next append the same way, and reopen with every acknowledged
  record once the filler is deleted.

The real-storage tests, `crash_process`, the whole-VM kills and a snapshot probe do not run on btrfs (spec 16.2).

### `guest-kill.sh`

Runs the workload on ext4 or XFS; the host kills the QEMU process at a random time; a second boot on the same disk
images mounts the filesystem, opens the journal and checks the witness.

It shows a whole-machine crash at a random moment, including in-flight disk writes, under power-loss rules: barrier
and durable records survive, and acknowledged ones may be lost only as a suffix.

### `guest-speed.sh`

A benchmark, not qualification: no number passes or fails; the script fails only when a run fails. Every number
comes from one binary, the static musl build of `write-speed` with `--features open-stats`, which `lib.sh` builds and
puts into the initramfs (`GUEST_WRITE_SPEED=1`). The guest's disks are image files with `cache=none`, so a guest
flush reaches the host's disk. In the guest:

- on ext4, and on an overlay with its upper layer on that ext4: bursty appends of `durable-log-crate` (the plain
  p99, and the barrier p50 and p99 from its 1 append in 50 with `append_durable`); quiet, and with `LOAD=1` again
  under an fsync load. `bench/load/fsync-load.sh` needs bash, which the guest does not have, so `guest/speed.sh`
  runs the same load in busybox sh: six writers, each rewriting its own 256 MiB file with `dd conv=fsync`, stopped by
  exact PID after reading each command line;
- on btrfs (when the host kernel has the module), copy-on-write on and with `chattr +C` on an empty directory:
  `durable-log-prewritten` against `durable-log-bare` (a growing file);
- unless `GUEST_COLD_OPEN=0`: the clean open with a cold page cache, at 32 MiB and 4 MiB segments, with the probe
  and with the full tail scan (Q2). `write-speed open --drop-caches` runs `sync` and drops the page cache between
  building the state and the timed open. The guest is the one place where dropping the cache disturbs nothing else.
  A build of the crate without `TestEnv::full_tail_scan` refuses the scan; the summary says `SKIPPED` for it.

Each run's JSON comes back on the console; the host writes one file per run, `meta.txt` and `tables.md` (from
`write-speed report`) into `guest-speed/`, and the guest's summary lines into `guest-speed.txt`. The cells are named
`guest-ext4`, `guest-overlay`, `guest-ext4-fsync`, `guest-overlay-fsync`, `guest-btrfs`, `guest-btrfs-nocow` and
`guest-ext4-cold`, so no guest number is mistaken for a host one.

### `run-all.sh`

Runs the four v1 scripts on the current crate, then `replay-v02.sh`, `btrfs.sh` and `guest-speed.sh`, in turn. Each
script writes into its own directory under `QUALIFY_OUT` (default `docs/results/phase2-data/qualify`).

### The witness at a flush point

`dlog-qualify workload` appends `record(seed, i)` one at a time (the records and witness rules of
`crates/durable-log/tests/support/mod.rs`, included by path), with a barrier every 50 records. It writes `OPENING`
before each open, `OPENED` (with the generation and whether the open was clean), `ACK`, `BARRIER` and `DURABLE` (the
journal's published durable position) lines, `TRIM` (the target) before a trim call and `TRIMMED` (the `first_kept`
it returned) after it, `CLOSING` before a clean close and `DONE` after it, and `KILL` before a process kills itself.
With each `OPENING`, `OPENED`, `BARRIER`, `DURABLE`, `TRIM`, `TRIMMED` and `DONE` line it puts a numbered mark in
the block log (`dmsetup message ... mark m<n>`). `OPENING` and `TRIM` are marked before their call starts, so a point
before the mark holds no write of that call. The others are marked after their call returned, so the call's flush is
earlier in the log. At a flush point, `dlog-qualify check --upto-mark` requires only the barriers and durable
positions whose mark comes before that point, and counts only the appends made before the first open whose mark
comes after it. Before the journal's first open is marked, nothing was appended yet, and the check expects an empty
journal.

The generation rule: a clean open keeps the generation of the open before it; a crash open starts a higher one. The
checker opens the journal twice. The first open may be clean only if a clean close began after the last open the
point reached, and must be clean once the `DONE` mark is reached and no later `OPENING` mark is (a later open may
already have written its open mark). The checker's own close is clean, so its second open must be clean and keep the
generation of the first.

The trim rule (gate 3), as the crate's `crash_sim` states it through `Witness::trim_called` and `trim_returned`: a
record, barrier-confirmed or certified, may be absent only below a floor a trim call could have set, that is below
the call's target, issued before the call, and below every record left. A call whose `TRIM` mark the point reaches
counts as called; one whose `TRIMMED` mark it reaches counts as completed, so nothing below the `first_kept` it
returned may be left. After each of its opens the checker also requires the main segment files to run without a gap
from the floor the open reports (`support::main_ids_check`).

### The kill test's witness and cache modes

The workload writes each witness line with `O_DIRECT` to a raw virtual disk before its next append, so a line is in
the host's image file once the write returns. The host does not crash, so the line survives the kill. At most the
one record after the last `ACK` line can be on disk unacknowledged; the checker treats it as in flight.

The journal disk uses `cache=none`: QEMU writes with `O_DIRECT`, so every write the guest saw complete is in the
host's file and survives the kill. The guest's page cache and the requests QEMU had not finished are lost. The guest
still sees a volatile write cache and sends flushes. This models a power loss on a disk that keeps its completed
writes in order. The witness disk uses the default writeback mode, which is enough because the host does not crash.

### `dlog-replay` and the log format

`qualify/tools/src/bin/dlog-replay.rs` reads the `dm-log-writes` log format. The source for the format is the Linux
kernel's `drivers/md/dm-log-writes.c` (v6.12) and xfstests' `src/log-writes/log-writes.{c,h}`; the tool copies no
code from them. The format notes are at the top of the file. The kernel logs a write only once a flush or FUA covers
it, so the log up to a flush or FUA entry is exactly what the device guaranteed at that point. Each run ends with
`--verify`: the full replay must equal the data device byte for byte, which checks the reader against the kernel.

## How to run

Needs: `qemu-system-x86_64`, a readable host kernel (`/boot/vmlinuz-$(uname -r)`) with its modules (`virtio_blk`,
`ext4`, `xfs`, `overlay`, `dm-snapshot`, `dm-log-writes` and their dependencies), `mkfs.ext4`, `dmsetup`, `cpio`,
`jq`, `xz`, the Rust toolchain with the `x86_64-unknown-linux-musl` target, and `apt-get download` (busybox-static,
xfsprogs and libinih1 are fetched and unpacked without root; `btrfs.sh` also fetches btrfs-progs and needs the host's
`chattr` and `lsattr`). KVM is used when `/dev/kvm` is usable, directly or through `sg kvm`; otherwise the guest
runs under TCG, much slower.

```sh
qualify/run-all.sh                     # all seven; outputs in docs/results/phase2-data/qualify/<script>/
qualify/overlayfs.sh
qualify/xfs-loop.sh                    # LAT_SECONDS=10 LAT_RUNS=3
qualify/dm-log-writes.sh               # FILESYSTEMS="ext4 xfs" SEEDS="1 2 3" RECORDS=1500
                                       #   (results used SEEDS="1 2 3 4 5 6")
qualify/guest-kill.sh                  # FILESYSTEMS="ext4 xfs" KILLS=20 RECORDS=30000 MAX_DELAY_MS=4000 RANDOM_SEED=1
qualify/replay-v02.sh                  # FILESYSTEMS="ext4 xfs" WORKLOADS="trim-clean crash-open" SEEDS="1 2 3 4 5 6"
                                       #   RECORDS=1500
qualify/btrfs.sh                       # WORKLOADS="v1 trim-clean" SEEDS="1 2" RECORDS=1500 NOCOW="0 1" PROBE=1
qualify/guest-speed.sh                 # SECS=30 REPS=3 LOAD=1 GUEST_COLD_OPEN=1
```

`QUALIFY_WORK` sets the scratch directory (default `$TMPDIR/durable-log-qualify`); disk images are created there and
deleted after each script. `QUALIFY_OUT` sets the output directory. `QUALIFY_KERNEL`, `QUALIFY_MODDIR`,
`QUALIFY_MEM` and `QUALIFY_CPUS` override the guest. `lib.sh` holds the shared builder and launcher. The host kills
QEMU only by its exact PID, after checking `/proc/<pid>/cmdline`.

The guest side is in `qualify/guest/`; the helpers are the `durable-log-qualify` crate in `qualify/tools/` (a
workspace member, not part of the library).

## Limits

- `dm-log-writes` replays in write order, and only to flush and FUA points. It never shows writes reordered by a disk
  cache or a write that reached the disk before its flush. The storage model covers reordering and partial pages.
  The checker's teeth (`docs/results/phase2-data/qualify/teeth.txt`) show one such case: with the trim's unlinks
  seeded before its marker is synced, the marker still reached the disk first in every run, so the replay passed;
  `trimmed_frame_is_synced_before_the_first_unlink` in the simulated suite catches that bug.
- The QEMU kill keeps every write the virtual disk completed, in order. A real disk can lose or reorder writes in
  its volatile cache. The kill test adds random timing and torn in-flight requests, not cache reordering.
- The guest's disks are files on the host, so timing in the guest is not the timing of real hardware. The
  stable-pages latency runs use a throttled virtual disk; their numbers show the effect, not production latency.
- Stable pages are turned on through the queue's `stable_writes` flag, as a device with integrity data or some RAID
  or network block devices sets it. Whether a given real device sets it is not checked here.
- Overlayfs forwards `fsync` to the upper filesystem; its power-loss behavior is that of ext4 or XFS below it, which
  the other scripts cover. The overlay script checks process kills and copy-up, not power loss.
- `open_errors`' read-only directory test skips as root, so it does not run in the guest.
- btrfs is qualified only as far as `btrfs.sh` goes: one device, the default profiles, no snapshots, no compression.
  The `ENOSPC` probe fills the disk with one file; how close to full a real disk must be before an append fails
  depends on the filesystem's own reserves and is not measured here. The guest's busybox `stat` does not name btrfs,
  so the scripts' `fs_type` line shows its statfs magic `0x9123683e`; the journal's own `fs_type` says `btrfs`.
- Only x86-64 guests with the host's kernel. Other kernels and filesystems options (for example ext4 `data=journal`,
  XFS on a real disk with a different sector size) are not covered.
