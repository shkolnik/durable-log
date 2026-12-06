#!/usr/bin/env bash
# cpu-hogs.sh start N CPUS PIDFILE | stop PIDFILE
# N busy loops pinned to CPUS (taskset list, e.g. 0-3), each spinning 50-1500 ms then sleeping 50-1500 ms.
# Stop kills only the PIDs this script recorded, after checking each one's command line.
set -u
case "$1" in
start)
  N=$2; CPUS=$3; PF=$4; : > "$PF"
  for _ in $(seq 1 "$N"); do
    # shellcheck disable=SC2016  # the single-quoted script is meant to expand inside the inner bash
    setsid taskset -c "$CPUS" bash -c '
      while :; do
        spin=$(( (RANDOM % 1450) + 50 )); idle=$(( (RANDOM % 1450) + 50 ))
        t=$(( $(date +%s%N) + spin*1000000 ))
        while [ $(date +%s%N) -lt $t ]; do :; done
        sleep $(awk -v m=$idle "BEGIN{print m/1000}")
      done # durable-log-bench-hog' </dev/null >/dev/null 2>&1 &
    echo $! >> "$PF"
  done ;;
stop)
  PF=$2
  killed=""
  while read -r p; do
    [ -r "/proc/$p/cmdline" ] || continue
    if tr '\0' ' ' < "/proc/$p/cmdline" | grep -q 'durable-log-bench-hog'; then kill "$p"; killed="$killed $p"; fi
  done < "$PF"
  # Wait until every killed hog has exited, so no load outlives the stop.
  for p in $killed; do while [ -e "/proc/$p" ]; do sleep 0.05; done; done
  : > "$PF" ;;
*) echo "usage: $0 start N CPUS PIDFILE | stop PIDFILE" >&2; exit 2 ;;
esac
