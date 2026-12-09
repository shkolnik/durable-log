# shellcheck shell=sh
# One flush point of the dm-log-writes replay (run by dlog-replay with DLOG_POINT, DLOG_ENTRY, DLOG_FLAGS and
# DLOG_LAST_MARK set). The replay target stays untouched: the filesystem and the journal recover on a throw-away
# snapshot of it, so the replay can go on to the next point.
SZ=$(blockdev --getsz /dev/vdc)
where="point $DLOG_POINT (entry $DLOG_ENTRY, $DLOG_FLAGS, after mark ${DLOG_LAST_MARK:-none})"
dmsetup create snap --table "0 $SZ snapshot /dev/vdc /dev/vdd N 8" || { echo "POINT FAIL $where: snapshot"; exit 1; }
mkdir -p /mnt/p
if ! mount -t "$FS" /dev/mapper/snap /mnt/p 2> /tmp/mount.err; then
  echo "POINT FAIL $where: mount: $(cat /tmp/mount.err)"
  dmsetup remove snap
  exit 1
fi
out=$(dlog-qualify check --dir /mnt/p/journal --witness /tmp/witness.txt --upto-mark "$DLOG_LAST_MARK" 2>&1)
rc=$?
if [ "$rc" -ne 0 ]; then
  # What the failed point left, after the checker's attempt: names and sizes, for the log only.
  echo "POINT FILES $where: $(find /mnt/p/journal -exec ls -ld {} \; 2>&1 | head -n 40 | tr '\n' '|')"
fi
umount /mnt/p
dmsetup remove snap
if [ "$rc" -eq 0 ]; then
  echo "POINT ok $where: $out"
else
  echo "POINT FAIL $where: $out"
fi
exit "$rc"
