#!/usr/bin/env bash
# guest-kill.sh: whole-machine crashes at random times. The guest runs the witness workload on ext4 or XFS; the host
# kills the QEMU process (by its exact PID) at a random moment; a second boot on the same disk images recovers the
# filesystem, opens the journal and checks the witness with power-loss rules. See qualify/README.md.
# Settings: FILESYSTEMS (default "ext4 xfs"), KILLS per filesystem (default 20), RECORDS (default 30000; the
# workload stops on its own after that many), MAX_DELAY_MS (default 4000), RANDOM_SEED (default 1).
# Output: $QUALIFY_OUT/guest-kill.txt.
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
OUT=${QUALIFY_OUT:-$REPO/docs/results/phase1-data/qualify}
FILESYSTEMS=${FILESYSTEMS:-ext4 xfs}
KILLS=${KILLS:-20}
RECORDS=${RECORDS:-30000}
MAX_DELAY_MS=${MAX_DELAY_MS:-4000}
RANDOM=${RANDOM_SEED:-1}
mkdir -p "$OUT"
build_guest
summary=$OUT/guest-kill.txt
: > "$summary"

# Cache modes, chosen on purpose:
# - journal disk: cache=none. QEMU writes with O_DIRECT, so a write the guest saw complete is in the host's file and
#   survives the kill; the guest's page cache and the requests QEMU had not finished are lost. The guest still sees
#   a volatile write cache and sends flushes. This is a power loss on a disk whose completed writes are kept in
#   order; the reordering a real disk cache allows is covered only by the storage model (spec 16).
# - witness disk: the default writeback mode. The guest writes each witness line with O_DIRECT before it goes on;
#   once QEMU has written it to the host file it survives the kill, because the host does not crash.
JOURNAL_DISK_OPTS=cache=none
WITNESS_DISK_OPTS=cache=writeback

fail=0
for fs in $FILESYSTEMS; do
  pass=0; bad=0; early=0
  for i in $(seq 1 "$KILLS"); do
    seed=$((5000 + i))
    reapable=$((i % 2))
    new_disk "$WORK/gk-journal.img" 2G
    new_disk "$WORK/gk-witness.img" 64M
    printf '. /qualify/common.sh\nmkfs_dev %s /dev/vda || exit 1\nmkdir -p /mnt/j\nmount /dev/vda /mnt/j || exit 1\n' \
      "$fs" > "$WORK/run-gk1.sh"
    printf 'DLOG_REAPABLE=%s dlog-qualify workload --dir /mnt/j/journal --witness /dev/vdb --direct --seed %s %s\n' \
      "$reapable" "$seed" "--records $RECORDS" >> "$WORK/run-gk1.sh"
    printf '. /qualify/common.sh\nmkdir -p /mnt/j\nmount /dev/vda /mnt/j || exit 1\nfs_report /mnt/j\n' \
      > "$WORK/run-gk2.sh"
    printf 'dlog-qualify check --dir /mnt/j/journal --witness /dev/vdb\n' >> "$WORK/run-gk2.sh"

    # Boot 1: the workload, killed at a random moment after it starts.
    log1=$WORK/gk-$fs-$i-run.log
    make_initrd "$WORK/gk-initrd" "$WORK/run-gk1.sh"
    start_guest "$log1" "$WORK/gk-initrd" "$WORK/gk-journal.img,$JOURNAL_DISK_OPTS" \
      "$WORK/gk-witness.img,$WITNESS_DISK_OPTS"
    n=0
    until grep -q '^Q: workload start' "$log1" 2>/dev/null; do
      guest_running || break
      [ "$n" -lt 600 ] || { echo "qualify: the workload did not start" >&2; break; }
      sleep 0.1; n=$((n + 1))
    done
    delay_ms=$(( (RANDOM * 32768 + RANDOM) % MAX_DELAY_MS ))
    sleep "$(printf '%d.%03d' $((delay_ms / 1000)) $((delay_ms % 1000)))"
    if guest_running; then
      kill_guest
      how="killed ${delay_ms} ms after the workload started"
    else
      wait "$QEMU_PID" 2>/dev/null || true
      how="not killed: the guest had stopped"
      early=$((early + 1))
    fi
    rm -f "$WORK/gk-initrd"
    acked=$(tr -d '\0' < "$WORK/gk-witness.img" | grep -c '^ACK' || true)
    barriers=$(tr -d '\0' < "$WORK/gk-witness.img" | grep -c '^BARRIER' || true)

    # Boot 2: the same disks; the filesystem recovers at mount, then the journal is opened and checked.
    log2=$WORK/gk-$fs-$i-check.log
    rc=0
    run_guest "$log2" 600 "$WORK/run-gk2.sh" -- "$WORK/gk-journal.img,$JOURNAL_DISK_OPTS" \
      "$WORK/gk-witness.img,$WITNESS_DISK_OPTS" || rc=$?
    result=$(tr -d '\r' < "$log2" | grep -E '^CHECK|^FAIL' | head -n 5)
    [ -n "$result" ] || result="no check output (guest exit $rc)"
    if [ "$rc" -eq 0 ]; then pass=$((pass + 1)); else bad=$((bad + 1)); fail=1; fi
    echo "$fs kill $i (seed $seed, reapable $reapable): $how; witness $acked acked, $barriers barriers;" \
      "check exit $rc: $result" | tee -a "$summary" >&2
    if [ "$rc" -ne 0 ]; then
      { echo "--- workload boot:"; tr -d '\r' < "$log1" | tail -n 20
        echo "--- check boot:"; tr -d '\r' < "$log2" | tail -n 40; } >> "$summary"
    fi
    rm -f "$log1" "$log2"
  done
  echo "=== $fs: $KILLS runs, $pass passed, $bad failed, $early finished before the kill" | tee -a "$summary" >&2
done
rm -f "$WORK/gk-journal.img" "$WORK/gk-witness.img" "$WORK/run-gk1.sh" "$WORK/run-gk2.sh"
say "guest-kill: $( [ "$fail" -eq 0 ] && echo pass || echo FAIL ); output in $summary"
exit "$fail"
