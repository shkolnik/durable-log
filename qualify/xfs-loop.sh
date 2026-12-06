#!/usr/bin/env bash
# xfs-loop.sh: in a QEMU guest, runs crash_process on ext4 and on XFS (mkfs.xfs on a virtual disk), and measures
# append latency with stable pages off and on (spec 16). See qualify/README.md.
# Output: $QUALIFY_OUT/xfs-loop.txt. LAT_SECONDS (default 10) and LAT_RUNS (default 3) set the length and number of
# latency runs per configuration.
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
OUT=${QUALIFY_OUT:-$REPO/docs/results/phase1-data/qualify}
LAT_SECONDS=${LAT_SECONDS:-10}
LAT_RUNS=${LAT_RUNS:-3}
mkdir -p "$OUT"
build_guest
new_disk "$WORK/xl-ext4.img" 2G
new_disk "$WORK/xl-xfs.img" 2G
new_disk "$WORK/xl-lat.img" 2G
printf 'LAT_SECONDS=%s\nLAT_RUNS=%s\n. /qualify/xfs-loop.sh\n' "$LAT_SECONDS" "$LAT_RUNS" > "$WORK/run-xfs-loop.sh"
# The latency disk is throttled so that writeback of a page takes a few milliseconds, as on a busy disk.
rc=0
run_guest "$WORK/xfs-loop.log" 3600 "$WORK/run-xfs-loop.sh" -- \
  "$WORK/xl-ext4.img,cache=none" "$WORK/xl-xfs.img,cache=none" \
  "$WORK/xl-lat.img,cache=none,throttling.iops-total=400,throttling.bps-total=52428800" || rc=$?
tr -d '\r' < "$WORK/xfs-loop.log" > "$OUT/xfs-loop.txt"
rm -f "$WORK/xl-ext4.img" "$WORK/xl-xfs.img" "$WORK/xl-lat.img"
say "xfs-loop: guest exit $rc; output in $OUT/xfs-loop.txt"
exit "$rc"
