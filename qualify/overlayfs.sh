#!/usr/bin/env bash
# overlayfs.sh: runs the crate's real-storage tests, crash_process and a witness-checked workload on an overlay
# filesystem mounted as Docker's overlay2 driver mounts a container, inside a QEMU guest. See qualify/README.md.
# Output: $QUALIFY_OUT/overlayfs.txt (default docs/results/phase1-data/qualify).
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
OUT=${QUALIFY_OUT:-$REPO/docs/results/phase1-data/qualify}
mkdir -p "$OUT"
build_guest
new_disk "$WORK/overlay-base.img" 2G
printf '. /qualify/overlayfs.sh\n' > "$WORK/run-overlayfs.sh"
rc=0
run_guest "$WORK/overlayfs.log" 1800 "$WORK/run-overlayfs.sh" -- "$WORK/overlay-base.img,cache=none" || rc=$?
tr -d '\r' < "$WORK/overlayfs.log" > "$OUT/overlayfs.txt"
rm -f "$WORK/overlay-base.img"
say "overlayfs: guest exit $rc; output in $OUT/overlayfs.txt"
exit "$rc"
