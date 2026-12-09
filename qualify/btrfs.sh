#!/usr/bin/env bash
# btrfs.sh: btrfs qualification (spec 16.2, R11). In a QEMU guest: the dm-log-writes replay of the v1 workload and of
# trim-clean, on btrfs as mkfs.btrfs makes it (copy-on-write on) and with `chattr +C` on the empty journal directory;
# then the ENOSPC probe on a small, nearly full btrfs with copy-on-write on. See qualify/README.md.
# The guest boots the host's kernel: without its btrfs module, the script prints "btrfs module not found: cell
# skipped" and exits 0.
# Settings: WORKLOADS (default "v1 trim-clean"), SEEDS (default "1 2"; odd seeds plain, even seeds with reapable
# records), RECORDS (default 1500), NOCOW (default "0 1"; 1 is `chattr +C`), PROBE (default 1; 0 skips the probe).
# Output: $QUALIFY_OUT/btrfs.txt; full logs stay in $WORK.
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
OUT=${QUALIFY_OUT:-$REPO/docs/results/phase2-data/qualify}
WORKLOADS=${WORKLOADS:-v1 trim-clean}
SEEDS=${SEEDS:-1 2}
RECORDS=${RECORDS:-1500}
NOCOW=${NOCOW:-0 1}
PROBE=${PROBE:-1}
mkdir -p "$OUT"
summary=$OUT/btrfs.txt
if ! btrfs_available; then
  echo "btrfs module not found: cell skipped" | tee "$summary" >&2
  exit 0
fi
export GUEST_BTRFS=1
build_guest
: > "$summary"
fail=0
for nocow in $NOCOW; do
  for workload in $WORKLOADS; do
    for seed in $SEEDS; do
      replay_cell "$summary" btrfs "$workload" "$seed" "$RECORDS" "$nocow" || fail=1
    done
  done
done

if [ "$PROBE" = 1 ]; then
  # Small enough to fill in seconds, large enough for mkfs.btrfs and the journal's segments.
  new_disk "$WORK/btrfs-probe.img" 512M
  printf '. /qualify/btrfs.sh\n' > "$WORK/run-btrfs-probe.sh"
  log=$WORK/btrfs-probe.log
  rc=0
  run_guest "$log" 1800 "$WORK/run-btrfs-probe.sh" -- "$WORK/btrfs-probe.img,cache=unsafe" || rc=$?
  rm -f "$WORK/btrfs-probe.img" "$WORK/run-btrfs-probe.sh"
  {
    echo "=== btrfs ENOSPC probe: guest exit $rc"
    tr -d '\r' < "$log" | grep -E '^Q: |^PROBE|^FAIL|^[A-Za-z]+, [A-Za-z0-9/]+: ' | grep -v '^Q: guest kernel' || true
  } >> "$summary"
  [ "$rc" -eq 0 ] || fail=1
fi
grep '^===' "$summary" >&2
say "btrfs: $( [ "$fail" -eq 0 ] && echo pass || echo FAIL ); output in $summary"
exit "$fail"
