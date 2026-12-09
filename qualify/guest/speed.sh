# shellcheck shell=sh
# Guest side of qualify/guest-speed.sh: the write-speed benchmark in the guest. A benchmark, not qualification:
# no number passes or fails. Every number comes from /bin/write-speed, the static musl open-stats build.
# Disks: /dev/vda ext4 (also the overlay's upper layer and the fsync load); /dev/vdb btrfs (only with BTRFS=1).
# Set by the run script: SECS and REPS (per bursty run), LOAD (1: the ext4 and overlay cells again under the fsync
# load), BTRFS (1: the btrfs cells), COLD_OPEN (1: the cold-cache clean opens).
# Each run's JSON goes to the console as one "JSON <name> <json>" line; the host collects them.
. /qualify/common.sh
SECS=${SECS:-30}
REPS=${REPS:-3}
LOAD=${LOAD:-1}
BTRFS=${BTRFS:-0}
COLD_OPEN=${COLD_OPEN:-1}
rc=0
WS=/bin/write-speed

# emit NAME FILE: the JSON on one console line, then delete it.
emit() {
  echo "JSON $1 $(tr -d '\n' < "$2")"
  rm -f "$2"
}

# bursty CELL STORE DIR REP: one bursty run of STORE in DIR (deleted before and after).
bursty() {
  rm -rf "$3"
  sync
  if "$WS" run --store "$2" --mode bursty --cell "$1" --rep "$4" --secs "$SECS" --dir "$3" --out /tmp/run.json \
    > /tmp/ws.out 2>&1; then
    emit "$1-$2-bursty-$4" /tmp/run.json
  else
    q "FAILED: $1 $2 rep $4: $(tail -n 3 /tmp/ws.out)"
    rc=1
  fi
  rm -rf "$3"
}

# The fsync load of bench/load/fsync-load.sh, as busybox sh: six writers, each rewriting its own 256 MiB file in
# $1 with dd conv=fsync, forever. (The script itself needs bash, which the guest does not have.)
LOAD_PIDS=""
load_start() {
  mkdir -p "$1"
  for i in 1 2 3 4 5 6; do
    sh -c "while :; do dd if=/dev/zero of=$1/f$i bs=1M count=256 conv=fsync 2> /dev/null; done" &
    LOAD_PIDS="$LOAD_PIDS $!"
  done
  sleep 5
}

# Stops each writer and its current dd by exact PID, after reading its command line; waits; deletes the files. The
# writer is stopped first, so it cannot start a new dd between the read of its children and its kill. A child read
# just after its fork, before it ran dd, still shows the writer's command line; it is killed too.
load_stop() {
  killed=""
  for p in $LOAD_PIDS; do
    cmd=$(tr '\0' ' ' < "/proc/$p/cmdline" 2> /dev/null)
    case "$cmd" in
      "sh -c while :; do dd if=/dev/zero of=$1/f"*)
        kill -STOP "$p"
        kids=$(cat "/proc/$p/task/$p/children" 2> /dev/null)
        for k in $kids; do
          kc=$(tr '\0' ' ' < "/proc/$k/cmdline" 2> /dev/null)
          case "$kc" in
            "dd if=/dev/zero of=$1/f"* | "sh -c while :; do dd if=/dev/zero of=$1/f"*) kill "$k"; killed="$killed $k" ;;
          esac
        done
        kill "$p"
        kill -CONT "$p"
        killed="$killed $p"
        ;;
      *) q "load: skip $p: $cmd" ;;
    esac
  done
  for p in $killed; do while [ -e "/proc/$p" ]; do sleep 0.05; done; done
  LOAD_PIDS=""
  rm -f "$1"/f[0-9]*
}

mkfs_dev ext4 /dev/vda || exit 1
mkdir -p /mnt/e /mnt/merged
mount /dev/vda /mnt/e || exit 1
fs_report /mnt/e
# The overlay as qualify/guest/overlayfs.sh mounts it (Docker's overlay2 way), its upper layer on this ext4.
B=/mnt/e/overlay2
mkdir -p "$B/l1" "$B/diff" "$B/work"
mount -t overlay overlay -o "lowerdir=$B/l1,upperdir=$B/diff,workdir=$B/work,index=off" /mnt/merged || exit 1
fs_report /mnt/merged

q "1. bursty appends of the crate (plain p99, barrier p50 and p99) on ext4 and on the overlay"
loads=quiet
[ "$LOAD" = 1 ] && loads="quiet fsync"
for load in $loads; do
  suffix=""
  if [ "$load" = fsync ]; then
    suffix=-fsync
    load_start /mnt/e/load
    q "fsync load: six dd writers with conv=fsync on the ext4"
  fi
  rep=1
  while [ "$rep" -le "$REPS" ]; do
    bursty "guest-ext4$suffix" durable-log-crate /mnt/e/run "$rep"
    bursty "guest-overlay$suffix" durable-log-crate /mnt/merged/run "$rep"
    rep=$((rep + 1))
  done
  [ "$load" = fsync ] && load_stop /mnt/e/load
done
umount /mnt/merged

if [ "$BTRFS" = 1 ]; then
  q "2. btrfs, copy-on-write on and with chattr +C: a pre-written file against a growing one"
  mkfs.btrfs -q -f -K /dev/vdb > /dev/null || exit 1
  mkdir -p /mnt/b
  mount -t btrfs /dev/vdb /mnt/b || exit 1
  fs_report /mnt/b
  # +C on an empty directory: the directories and files made in it inherit the flag.
  mkdir -p /mnt/b/cow /mnt/b/nocow
  chattr +C /mnt/b/nocow || exit 1
  q "attributes: $(lsattr -d /mnt/b/cow) / $(lsattr -d /mnt/b/nocow)"
  rep=1
  while [ "$rep" -le "$REPS" ]; do
    for store in durable-log-prewritten durable-log-bare; do
      bursty guest-btrfs "$store" /mnt/b/cow/run "$rep"
      bursty guest-btrfs-nocow "$store" /mnt/b/nocow/run "$rep"
    done
    rep=$((rep + 1))
  done
  umount /mnt/b
fi

if [ "$COLD_OPEN" = 1 ]; then
  q "3. the clean open with a cold page cache: probe and full scan, 32 MiB and 4 MiB segments, on ext4"
  rep=1
  while [ "$rep" -le "$REPS" ]; do
    for mib in 32 4; do
      for tail in probe scan; do
        name="guest-ext4-cold-open-clean-$mib-$tail-$rep"
        rm -rf /mnt/e/open
        if "$WS" open --state clean --segment-mib "$mib" --tail-check "$tail" --drop-caches --cell guest-ext4-cold \
          --rep "$rep" --dir /mnt/e/open --out /tmp/open.json > /tmp/ws.out 2>&1; then
          emit "$name" /tmp/open.json
          q "$(tail -n 1 /tmp/ws.out)"
        elif grep -q 'not available yet' /tmp/ws.out; then
          q "SKIPPED: $name: $(tail -n 1 /tmp/ws.out)"
        else
          q "FAILED: $name: $(tail -n 3 /tmp/ws.out)"
          rc=1
        fi
        rm -rf /mnt/e/open
      done
    done
    rep=$((rep + 1))
  done
fi
umount /mnt/e
q "guest-speed: exit $rc"
exit "$rc"
