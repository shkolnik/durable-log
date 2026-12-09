# shellcheck shell=sh
# Guest side of the ENOSPC probe of qualify/btrfs.sh. Disk: /dev/vda, a small disk for btrfs with copy-on-write on.
# The replay cells of btrfs.sh run qualify/guest/replay-v02.sh instead.
. /qualify/common.sh
q "btrfs ENOSPC probe: copy-on-write on, a $(($(blockdev --getsize64 /dev/vda) >> 20)) MiB disk"
mkfs.btrfs -q -f -K /dev/vda > /dev/null || exit 1
mkdir -p /mnt/b
mount -t btrfs /dev/vda /mnt/b || exit 1
fs_report /mnt/b
# The probe fills the filesystem with /mnt/b/filler once the journal's spares are ready, appends until the journal
# fails, deletes the filler and reopens the journal.
dlog-qualify enospc --dir /mnt/b/journal --filler /mnt/b/filler
rc=$?
btrfs filesystem df /mnt/b
umount /mnt/b
q "btrfs ENOSPC probe: exit $rc"
exit "$rc"
