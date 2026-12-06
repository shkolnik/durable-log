#!/usr/bin/env bash
# run-all.sh: runs the four qualification scripts in turn and prints one line per script. Settings pass through to
# each script (see qualify/README.md). Exits non-zero if any script failed.
set -u
dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
fail=0
for s in overlayfs xfs-loop dm-log-writes guest-kill; do
  start=$(date +%s)
  if bash "$dir/$s.sh"; then r=pass; else r=FAIL; fail=1; fi
  echo "== $s: $r ($(( $(date +%s) - start )) s)" >&2
done
exit "$fail"
