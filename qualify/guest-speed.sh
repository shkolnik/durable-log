#!/usr/bin/env bash
# guest-speed.sh: speed numbers from the QEMU guest (spec 21). A benchmark, not qualification: no number passes or
# fails. One binary for every number: the static musl open-stats build of write-speed, in the initramfs.
# - ext4, and an overlay with its upper layer on that ext4: bursty appends of durable-log-crate (plain p99, barrier
#   p50 and p99), quiet and (LOAD=1) under the guest's fsync load;
# - btrfs (if the host kernel has the module), copy-on-write on and with `chattr +C`: durable-log-prewritten against
#   durable-log-bare (a growing file);
# - unless GUEST_COLD_OPEN=0: the clean open with a cold page cache (sync and drop_caches between the build and the
#   timed open), with the probe and with the full tail scan, at 32 MiB and 4 MiB segments, on ext4.
# Settings: SECS (default 30), REPS (default 3), LOAD (default 1), GUEST_COLD_OPEN (default 1).
# Output: $QUALIFY_OUT/guest-speed.txt (the guest's summary lines) and $QUALIFY_OUT/guest-speed/ (meta.txt, one JSON
# per run, tables.md from `write-speed report`).
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
OUT=${QUALIFY_OUT:-$REPO/docs/results/phase2-data/qualify}
SECS=${SECS:-30}
REPS=${REPS:-3}
LOAD=${LOAD:-1}
GUEST_COLD_OPEN=${GUEST_COLD_OPEN:-1}
data=$OUT/guest-speed
summary=$OUT/guest-speed.txt
if [ -e "$data" ] && [ -n "$(ls -A "$data")" ]; then die "$data is not empty; use a new QUALIFY_OUT"; fi
mkdir -p "$data"
btrfs=0
if btrfs_available; then
  btrfs=1
  export GUEST_BTRFS=1
fi
export GUEST_WRITE_SPEED=1
build_guest
ws=$REPO/target/$TARGET/release/write-speed

{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kernel: $(uname -r) (host and guest)"
  echo "arch: $(uname -m)"
  echo "binary: write-speed, static musl, features open-stats ($("$ws" open --has-open-stats || true))"
  echo "rustc: $(rustc --version)"
  echo "secs: $SECS reps: $REPS load: $LOAD cold_open: $GUEST_COLD_OPEN"
  echo "disks: raw image files on the host, QEMU virtio, cache=none"
  [ "$btrfs" = 1 ] || echo "btrfs module not found: cell skipped"
} > "$data/meta.txt"

new_disk "$WORK/speed-ext4.img" 8G
disks=("$WORK/speed-ext4.img,cache=none")
if [ "$btrfs" = 1 ]; then
  new_disk "$WORK/speed-btrfs.img" 4G
  disks+=("$WORK/speed-btrfs.img,cache=none")
fi
printf 'SECS=%s\nREPS=%s\nLOAD=%s\nBTRFS=%s\nCOLD_OPEN=%s\n. /qualify/speed.sh\n' \
  "$SECS" "$REPS" "$LOAD" "$btrfs" "$GUEST_COLD_OPEN" > "$WORK/run-speed.sh"
log=$WORK/guest-speed.log
rc=0
run_guest "$log" 14400 "$WORK/run-speed.sh" -- "${disks[@]}" || rc=$?
rm -f "$WORK/speed-ext4.img" "$WORK/speed-btrfs.img" "$WORK/run-speed.sh"
tr -d '\r' < "$log" > "$log.txt"

# One JSON file per run, then the tables.
grep '^JSON ' "$log.txt" | while read -r _ name body; do
  printf '%s\n' "$body" > "$data/$name.json"
done
"$ws" report "$data" > "$data/tables.md" || rc=1
{
  echo "=== guest-speed: guest exit $rc, $(grep -c '^JSON ' "$log.txt" || true) runs"
  [ "$btrfs" = 1 ] || echo "btrfs module not found: cell skipped"
  grep -E '^Q: |^FAIL' "$log.txt" | grep -v '^Q: guest kernel' || true
} > "$summary"
grep -E '^===|SKIPPED|FAILED|not found' "$summary" >&2 || true
say "guest-speed: guest exit $rc; output in $summary and $data/"
exit "$rc"
