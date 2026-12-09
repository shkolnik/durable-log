# shellcheck shell=sh
# Guest side of qualify/replay-v02.sh and of the replay cells of qualify/btrfs.sh: one workload on a dm-log-writes
# target, then a replay to every flush point, where the journal is opened twice and checked (qualify/guest/dm-point.sh).
# Disks: /dev/vda data, /dev/vdb the write log, /dev/vdc replay target, /dev/vdd copy-on-write store for snapshots.
# Set by the run script: FS (ext4, xfs or btrfs), WORKLOAD (v1, crash-open or trim-clean), SEED, RECORDS, REAPABLE,
# and NOCOW (1: `chattr +C` on the empty journal directory; btrfs only).
. /qualify/common.sh
NOCOW=${NOCOW:-0}
q "replay: $FS, workload $WORKLOAD, seed $SEED, $RECORDS records, reapable $REAPABLE, nocow $NOCOW"

# make_fs FS DEV: mkfs_dev, plus btrfs. Discard stays off: the replay expects no discards.
make_fs() {
  case "$1" in
    btrfs) mkfs.btrfs -q -f -K "$2" > /dev/null ;;
    *) mkfs_dev "$1" "$2" ;;
  esac
}

SZ=$(blockdev --getsz /dev/vda)
dmsetup create logw --table "0 $SZ log-writes /dev/vda /dev/vdb" || exit 1
make_fs "$FS" /dev/mapper/logw || exit 1
# Flush points are checked from here on: before it the filesystem does not exist yet.
dmsetup message logw 0 mark mkfs || exit 1
mkdir -p /mnt/j
mount -t "$FS" /dev/mapper/logw /mnt/j || exit 1
fs_report /mnt/j
if [ "$NOCOW" = 1 ]; then
  # As the README advises: the flag on the empty directory, so every file made in it inherits it.
  mkdir /mnt/j/journal || exit 1
  chattr +C /mnt/j/journal || exit 1
  q "journal directory attributes: $(lsattr -d /mnt/j/journal)"
fi
# The witness stays in the guest's memory, off the logged device. The workload puts a mark in the block log after
# each OPENED, BARRIER and DURABLE line, so the checker knows which ones a flush point comes after.
DLOG_REAPABLE=$REAPABLE dlog-qualify workload --kind "$WORKLOAD" --dir /mnt/j/journal --witness /tmp/witness.txt \
  --seed "$SEED" --records "$RECORDS" --mark logw || exit 1
if [ "$NOCOW" = 1 ]; then
  q "segment attributes: $(lsattr /mnt/j/journal | grep -c '^[^ ]*C') of $(lsattr /mnt/j/journal | wc -l) files have C"
fi
umount /mnt/j
dmsetup remove logw || exit 1
q "witness: $(grep -c '^ACK' /tmp/witness.txt) acknowledged, $(grep -c '^BARRIER' /tmp/witness.txt) barriers," \
  "opens: $(grep '^OPENED' /tmp/witness.txt | cut -d' ' -f3,4 | tr '\n' ' ')"
# --verify: after the last entry the replay target must equal the data device, which checks the log reader.
export FS
dlog-replay --log /dev/vdb --replay /dev/vdc --from-mark mkfs --verify /dev/vda --each-flush "sh /qualify/dm-point.sh"
