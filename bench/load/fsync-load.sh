#!/usr/bin/env bash
# fsync-load.sh start N DIR | stop DIR
# N writers, each rewriting its own 256 MiB file in DIR with conv=fsync, forever. DIR must be on the same
# filesystem as the store under test. Stop kills only recorded PIDs after checking their command line, then
# deletes the files.
set -u
case "$1" in
start)
  N=$2; D=$3
  mkdir -p "$D/io"; : > "$D/fsync-load.pids"
  for i in $(seq 1 "$N"); do
    setsid bash -c "while :; do dd if=/dev/zero of=$D/io/f$i bs=1M count=256 conv=fsync status=none; done" \
      </dev/null >/dev/null 2>&1 &
    echo $! >> "$D/fsync-load.pids"
  done ;;
stop)
  D=$2
  while read -r p; do
    [ -r "/proc/$p/cmdline" ] || continue
    cmd=$(tr '\0' ' ' < "/proc/$p/cmdline")
    case "$cmd" in
      "bash -c while :; do dd if=/dev/zero of=$D/io/f"*) kill "$p" ;;
      *) echo "skip $p: $cmd" ;;
    esac
  done < "$D/fsync-load.pids"
  : > "$D/fsync-load.pids"
  rm -f "$D"/io/f[0-9]* ;;
*) echo "usage: $0 start N DIR | stop DIR" >&2; exit 2 ;;
esac
