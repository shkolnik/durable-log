#!/usr/bin/env bash
# replay-v02.sh: block-level power-loss replay of the v0.2 paths (spec 16.2). In a QEMU guest, the journal's
# filesystem (ext4, then XFS) sits on a dm-log-writes target; a v0.2 workload runs on it; then the log is replayed to
# every flush and FUA point and the journal is opened twice and checked at each. See qualify/README.md.
# Settings: FILESYSTEMS (default "ext4 xfs"), WORKLOADS (default "trim-clean crash-open"), SEEDS (default
# "1 2 3 4 5 6"; odd seeds plain, even seeds with reapable records), RECORDS (default 1500).
# Output: $QUALIFY_OUT/replay-v02.txt (summaries, failures and a sample of points); full logs stay in $WORK.
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
OUT=${QUALIFY_OUT:-$REPO/docs/results/phase2-data/qualify}
FILESYSTEMS=${FILESYSTEMS:-ext4 xfs}
WORKLOADS=${WORKLOADS:-trim-clean crash-open}
SEEDS=${SEEDS:-1 2 3 4 5 6}
RECORDS=${RECORDS:-1500}
mkdir -p "$OUT"
build_guest
summary=$OUT/replay-v02.txt
: > "$summary"
fail=0
for fs in $FILESYSTEMS; do
  for workload in $WORKLOADS; do
    for seed in $SEEDS; do
      replay_cell "$summary" "$fs" "$workload" "$seed" "$RECORDS" 0 || fail=1
    done
  done
done
grep '^===' "$summary" >&2
say "replay-v02: $( [ "$fail" -eq 0 ] && echo pass || echo FAIL ); output in $summary"
exit "$fail"
