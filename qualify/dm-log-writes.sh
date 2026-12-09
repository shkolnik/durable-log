#!/usr/bin/env bash
# dm-log-writes.sh: block-level power-loss replay (spec 16). In a QEMU guest, the journal's filesystem (ext4, then
# XFS) sits on a dm-log-writes target; a witness-recording workload runs on it; then the log is replayed to every
# flush and FUA point and the journal is opened and checked at each. See qualify/README.md.
# Settings: FILESYSTEMS (default "ext4 xfs"), SEEDS (default "1 2 3"; odd seeds plain, even seeds with reapable
# records), RECORDS (default 1500).
# Output: $QUALIFY_OUT/dm-log-writes.txt (summaries, failures and a sample of points); full logs stay in $WORK.
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
OUT=${QUALIFY_OUT:-$REPO/docs/results/phase1-data/qualify}
FILESYSTEMS=${FILESYSTEMS:-ext4 xfs}
SEEDS=${SEEDS:-1 2 3}
RECORDS=${RECORDS:-1500}
mkdir -p "$OUT"
build_guest
summary=$OUT/dm-log-writes.txt
: > "$summary"
fail=0
for fs in $FILESYSTEMS; do
  for seed in $SEEDS; do
    reapable=$(( (seed + 1) % 2 ))
    new_disk "$WORK/dm-data.img" 1G
    new_disk "$WORK/dm-log.img" 4G
    new_disk "$WORK/dm-replay.img" 1G
    new_disk "$WORK/dm-cow.img" 512M
    printf 'FS=%s\nSEED=%s\nRECORDS=%s\nREAPABLE=%s\n. /qualify/dm-log-writes.sh\n' \
      "$fs" "$seed" "$RECORDS" "$reapable" > "$WORK/run-dm.sh"
    log=$WORK/dm-log-writes-$fs-$seed.log
    rc=0
    # No machine crash happens here: the power loss is modeled by the replay inside the guest, so the host cache
    # mode does not matter and cache=unsafe keeps it fast.
    run_guest "$log" 7200 "$WORK/run-dm.sh" -- "$WORK/dm-data.img,cache=unsafe" "$WORK/dm-log.img,cache=unsafe" \
      "$WORK/dm-replay.img,cache=unsafe" "$WORK/dm-cow.img,cache=unsafe" || rc=$?
    tr -d '\r' < "$log" > "$log.txt"
    points=$(grep -cE '^POINT (ok|FAIL) ' "$log.txt" || true)
    failed=$(grep -c '^POINT FAIL' "$log.txt" || true)
    {
      echo "=== $fs seed $seed (reapable $reapable): guest exit $rc, $points flush points checked, $failed failed"
      grep -E '^Q: |^replay: |^FAIL' "$log.txt" | grep -v '^Q: guest kernel' || true
      grep '^POINT FAIL' "$log.txt" | head -n 20 || true
      # A sample of passing points: the first, every 50th and the last.
      grep '^POINT ok' "$log.txt" | sed -n '1p;0~50p;$p' || true
    } >> "$summary"
    [ "$rc" -eq 0 ] && [ "$failed" -eq 0 ] && [ "$points" -gt 0 ] || fail=1
  done
done
rm -f "$WORK"/dm-data.img "$WORK"/dm-log.img "$WORK"/dm-replay.img "$WORK"/dm-cow.img
grep '^===' "$summary" >&2
say "dm-log-writes: $( [ "$fail" -eq 0 ] && echo pass || echo FAIL ); output in $summary"
exit "$fail"
