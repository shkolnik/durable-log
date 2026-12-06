# shellcheck shell=sh
# Helpers for the guest run scripts (busybox sh). Source as: . /qualify/common.sh

q() { echo "Q: $*"; }

# mkfs_dev FS DEV: a fresh filesystem with discard off (the dm-log-writes replay expects no discards).
mkfs_dev() {
  case "$1" in
    ext4) mkfs.ext4 -q -F -E nodiscard "$2" > /dev/null ;;
    xfs) mkfs.xfs -q -f -K "$2" ;;
    *) echo "unknown filesystem $1"; return 1 ;;
  esac
}

# fs_report DIR: the statfs magic and name of the filesystem that holds DIR.
fs_report() {
  magic=$(stat -f -c %t "$1")
  case "$magic" in
    794c7630) name=overlayfs ;;
    *) name=$(stat -f -c %T "$1") ;;
  esac
  q "fs_type at $1: statfs magic 0x$magic ($name)"
}

# run_test NAME [ARGS]: runs a crate test binary; prints its summary lines and every failure.
run_test() {
  t=$1
  shift
  q "test binary $t $*"
  /tests/"$t" "$@" > /tmp/test.out 2>&1
  trc=$?
  grep -E "^test result|^test .* FAILED|panicked|^---- |^failures|skipped" /tmp/test.out
  if [ "$trc" -ne 0 ]; then
    tail -n 60 /tmp/test.out
  fi
  q "test binary $t: exit $trc"
  return "$trc"
}
