# shellcheck shell=sh
# Guest side of qualify/overlayfs.sh. Disk: /dev/vda (the host filesystem under the overlay, ext4).
. /qualify/common.sh
rc=0
mkfs_dev ext4 /dev/vda || exit 1
mkdir -p /mnt/base /mnt/merged
mount /dev/vda /mnt/base || exit 1
B=/mnt/base/overlay2
mkdir -p "$B/l1/data" "$B/l2/etc" "$B/diff" "$B/work"
echo "image file" > "$B/l2/etc/marker"

# An image layer that ships a journal: written on the base filesystem, inside what becomes the lowest layer.
q "a journal in the lowest layer, written before the overlay is mounted"
dlog-qualify workload --dir "$B/l1/data/baked" --witness /tmp/baked.txt --seed 7 --records 300 || rc=1

# As Docker's overlay2 driver mounts a container: read-only image layers as lowerdir (topmost first), the container
# layer as upperdir, a work directory on the same filesystem, and index=off.
mount -t overlay overlay -o "lowerdir=$B/l2:$B/l1,upperdir=$B/diff,workdir=$B/work,index=off" /mnt/merged || exit 1
grep ' /mnt/merged ' /proc/mounts
fs_report /mnt/merged

q "1. open the lower layer's journal through the overlay: recovery writes, so its files are copied up"
dlog-qualify check --dir /mnt/merged/data/baked --witness /tmp/baked.txt || rc=1
q "files of the journal in the upper layer after copy-up: $(find "$B/diff/data/baked" -type f | wc -l)"

q "2. a new journal in a directory that only a lower layer has"
dlog-qualify workload --dir /mnt/merged/data/new --witness /tmp/new.txt --seed 8 --records 2000 || rc=1
dlog-qualify check --dir /mnt/merged/data/new --witness /tmp/new.txt || rc=1
DLOG_REAPABLE=1 dlog-qualify workload --dir /mnt/merged/data/new-reap --witness /tmp/new-reap.txt --seed 9 \
  --records 2000 || rc=1
dlog-qualify check --dir /mnt/merged/data/new-reap --witness /tmp/new-reap.txt || rc=1

q "3. the crate's real-storage tests and crash_process with their temporary directories on the overlay"
export TMPDIR=/mnt/merged/data/tmp
mkdir -p "$TMPDIR"
fs_report "$TMPDIR"
run_test durable_log storage::real || rc=1
run_test open_errors || rc=1
run_test recovery real_storage || rc=1
run_test read real_storage || rc=1
run_test crash_process || rc=1
DLOG_REAPABLE=1 run_test crash_process || rc=1
umount /mnt/merged
umount /mnt/base
q "overlayfs: exit $rc"
exit "$rc"
