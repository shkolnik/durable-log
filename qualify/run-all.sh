#!/usr/bin/env bash
# run-all.sh: runs the qualification scripts in turn and prints one line per script: the four v1 scripts on the
# current crate, then replay-v02.sh and btrfs.sh. Each script writes into its own directory under QUALIFY_OUT
# (default docs/results/phase2-data/qualify). Other settings pass through to each script (see qualify/README.md).
# Exits non-zero if any script failed.
set -u
dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
out=${QUALIFY_OUT:-$dir/../docs/results/phase2-data/qualify}
fail=0
for s in overlayfs xfs-loop dm-log-writes guest-kill replay-v02 btrfs; do
  start=$(date +%s)
  if QUALIFY_OUT="$out/$s" bash "$dir/$s.sh"; then r=pass; else r=FAIL; fail=1; fi
  echo "== $s: $r ($(( $(date +%s) - start )) s)" >&2
done
exit "$fail"
