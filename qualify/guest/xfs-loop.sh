# shellcheck shell=sh
# Guest side of qualify/xfs-loop.sh. Disks: /dev/vda (ext4), /dev/vdb (XFS), /dev/vdc (a write-throttled disk for
# the stable-pages runs). LAT_SECONDS and LAT_RUNS are set by the run script.
. /qualify/common.sh
rc=0

q "1. crash_process (process kills and an abort at a failure point) on ext4 and XFS"
for spec in ext4:vda xfs:vdb; do
  fs=${spec%%:*}
  dev=/dev/${spec#*:}
  mkfs_dev "$fs" "$dev" || exit 1
  mkdir -p "/mnt/$fs"
  mount "$dev" "/mnt/$fs" || exit 1
  export TMPDIR="/mnt/$fs/tmp"
  mkdir -p "$TMPDIR"
  fs_report "$TMPDIR"
  run_test crash_process || rc=1
  DLOG_REAPABLE=1 run_test crash_process || rc=1
  umount "/mnt/$fs"
done
unset TMPDIR

# Spec 16: append latency on a device with stable pages, where rewriting a page under writeback waits. The kernel's
# stable_writes queue flag makes the filesystem mounted on the device wait for writeback before a page is changed
# (it is read at mount time). The journal appends into the partly written last page of a segment while the sync
# thread writes that page back, so this is the case the spec names. Measured, not asserted.
q "2. stable pages: append latency with stable_writes off and on (write-throttled disk)"
for fs in ext4 xfs; do
  for sw in 0 1; do
    echo "$sw" > /sys/block/vdc/queue/stable_writes || { q "cannot set stable_writes"; rc=1; continue; }
    mkfs_dev "$fs" /dev/vdc || exit 1
    mkdir -p /mnt/lat
    mount /dev/vdc /mnt/lat || exit 1
    q "$fs: stable_writes=$(cat /sys/block/vdc/queue/stable_writes)"
    for r in $(seq 1 "$LAT_RUNS"); do
      dlog-qualify latency --dir "/mnt/lat/j$r" --seconds "$LAT_SECONDS" --label "$fs stable_writes=$sw run $r" || rc=1
    done
    if [ "$sw" = 1 ]; then
      # Correctness with stable pages on: the witness-checked workload, then a clean check.
      dlog-qualify workload --dir /mnt/lat/w --witness /tmp/w.txt --seed 11 --records 2000 || rc=1
      dlog-qualify check --dir /mnt/lat/w --witness /tmp/w.txt || rc=1
    fi
    umount /mnt/lat
  done
done
echo 0 > /sys/block/vdc/queue/stable_writes
q "xfs-loop: exit $rc"
exit "$rc"
