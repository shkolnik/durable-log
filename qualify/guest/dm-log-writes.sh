# shellcheck shell=sh
# Guest side of qualify/dm-log-writes.sh: one workload, then a replay to every flush point.
# Disks: /dev/vda data, /dev/vdb the write log, /dev/vdc replay target, /dev/vdd copy-on-write store for snapshots.
# FS, SEED, RECORDS and REAPABLE are set by the run script.
. /qualify/common.sh
q "dm-log-writes: $FS, seed $SEED, $RECORDS records, reapable $REAPABLE"
SZ=$(blockdev --getsz /dev/vda)
dmsetup create logw --table "0 $SZ log-writes /dev/vda /dev/vdb" || exit 1
mkfs_dev "$FS" /dev/mapper/logw || exit 1
# Flush points are checked from here on: before it the filesystem does not exist yet.
dmsetup message logw 0 mark mkfs || exit 1
mkdir -p /mnt/j
mount -t "$FS" /dev/mapper/logw /mnt/j || exit 1
fs_report /mnt/j
# The witness stays in the guest's memory, off the logged device. The workload puts a mark in the block log after
# each BARRIER and DURABLE line, so the checker knows which ones a flush point comes after.
DLOG_REAPABLE=$REAPABLE dlog-qualify workload --dir /mnt/j/journal --witness /tmp/witness.txt --seed "$SEED" \
  --records "$RECORDS" --mark logw || exit 1
umount /mnt/j
dmsetup remove logw || exit 1
q "witness: $(grep -c '^ACK' /tmp/witness.txt) acknowledged, $(grep -c '^BARRIER' /tmp/witness.txt) barriers"
# --verify: after the last entry the replay target must equal the data device, which checks the log reader.
export FS
dlog-replay --log /dev/vdb --replay /dev/vdc --from-mark mkfs --verify /dev/vda --each-flush "sh /qualify/dm-point.sh"
