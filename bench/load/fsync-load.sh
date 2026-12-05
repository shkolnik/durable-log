#!/usr/bin/env bash
# fsync-load.sh start N DIR | stop DIR
# N writers, each rewriting its own 256 MiB file in DIR with conv=fsync, forever. DIR must be on the same
# filesystem as the store under test. Stop kills only recorded PIDs and each one's current dd child, after
# checking their command lines, waits for them to exit, then deletes the files.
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
  killed=""
  while read -r p; do
    [ -r "/proc/$p/cmdline" ] || continue
    cmd=$(tr '\0' ' ' < "/proc/$p/cmdline")
    case "$cmd" in
      "bash -c while :; do dd if=/dev/zero of=$D/io/f"*)
        # Read the loop's current dd child first: killing only the loop leaves that dd writing after stop.
        kids=$(cat "/proc/$p/task/$p/children" 2>/dev/null)
        kill "$p"; killed="$killed $p"
        for k in $kids; do
          kc=$(tr '\0' ' ' < "/proc/$k/cmdline" 2>/dev/null)
          case "$kc" in "dd if=/dev/zero of=$D/io/f"*) kill "$k"; killed="$killed $k" ;; esac
        done ;;
      *) echo "skip $p: $cmd" ;;
    esac
  done < "$D/fsync-load.pids"
  # Wait until every killed process has exited, so no load write outlives the stop.
  for p in $killed; do while [ -e "/proc/$p" ]; do sleep 0.05; done; done
  : > "$D/fsync-load.pids"
  rm -f "$D"/io/f[0-9]* ;;
*) echo "usage: $0 start N DIR | stop DIR" >&2; exit 2 ;;
esac
