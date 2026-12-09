#!/usr/bin/env bash
# run-phase0.sh OUTDIR [SECS] [REPS]
# Runs every store x mode x rep in three cells (quiet, cpu, cpu-fsync) and writes one JSON per run to OUTDIR.
# Store files and the fsync load live under BENCH_DATA (default target/bench-data), on the same filesystem.
# Loads are started and stopped by the scripts in bench/load, which kill only the PIDs they recorded.
set -u
OUT=$1; SECS=${2:-30}; REPS=${3:-3}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DATA=${BENCH_DATA:-$ROOT/target/bench-data}
BIN=$ROOT/target/release/write-speed
# STORES, MODES and CELLS can be overridden (space-separated) for follow-up experiments.
ALL_STORES="redb-immediate redb-none-periodic fjall durable-log-bare durable-log-barrier durable-log-nosync"
read -r -a STORES <<< "${STORES:-$ALL_STORES}"
read -r -a MODES <<< "${MODES:-bursty max}"
read -r -a CELLS <<< "${CELLS:-quiet cpu cpu-fsync}"
CORES=$(nproc)
HOG_PIDS=$DATA/cpu-hogs.pids

if [ -e "$OUT" ] && [ -n "$(ls -A "$OUT")" ]; then echo "$OUT is not empty; use a new directory" >&2; exit 2; fi
mkdir -p "$OUT" "$DATA"
(cd "$ROOT" && cargo build --release -p write-speed) || exit 1

# Let the kernel finish writing out the previous run's data, so it does not load the next run: sync, then wait
# until dirty page-cache memory is below 64 MiB (at most 60 s). Under the fsync load, dirty memory stays high by
# design, so that cell only syncs and pauses.
settle() {
  sync
  if [ "$1" = cpu-fsync ]; then sleep 2; return 0; fi
  for _ in $(seq 1 600); do
    dirty_kb=$(awk '/^Dirty:/ {print $2}' /proc/meminfo)
    [ "$dirty_kb" -lt 65536 ] && return 0
    sleep 0.1
  done
  echo "warning: dirty memory still ${dirty_kb} kB before next run"
}

stop_loads() {
  [ -f "$HOG_PIDS" ] && "$ROOT/bench/load/cpu-hogs.sh" stop "$HOG_PIDS"
  [ -f "$DATA/fsync-load.pids" ] && "$ROOT/bench/load/fsync-load.sh" stop "$DATA"
  return 0
}
trap 'stop_loads; exit 130' INT TERM
trap stop_loads EXIT

# A run that failed: named on the console now, listed in meta.txt at the end, and the script exits 1.
FAILED=()
failed() { echo "FAILED: $1"; FAILED+=("$1"); }

{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kernel: $(uname -r)"
  echo "arch: $(uname -m)"
  echo "filesystem: $(findmnt -n -o FSTYPE -T "$DATA")"
  echo "rustc: $(rustc --version)"
  echo "secs: $SECS reps: $REPS"
} > "$OUT/meta.txt"

for cell in "${CELLS[@]}"; do
  case $cell in
    cpu) "$ROOT/bench/load/cpu-hogs.sh" start $((CORES * 2)) "0-$((CORES - 1))" "$HOG_PIDS" ;;
    cpu-fsync)
      "$ROOT/bench/load/cpu-hogs.sh" start $((CORES * 2)) "0-$((CORES - 1))" "$HOG_PIDS"
      "$ROOT/bench/load/fsync-load.sh" start 6 "$DATA" ;;
  esac
  [ "$cell" != quiet ] && sleep 10
  for rep in $(seq 1 "$REPS"); do
    # Rotate the store order each rep so no store always runs first after a load starts.
    n=${#STORES[@]}
    for i in $(seq 0 $((n - 1))); do
      store=${STORES[$(( (i + rep - 1) % n ))]}
      for mode in "${MODES[@]}"; do
        dir=$DATA/run-$cell-$store-$mode-$rep
        rm -rf "$dir"
        settle "$cell"
        "$BIN" run --store "$store" --mode "$mode" --cell "$cell" --rep "$rep" --secs "$SECS" \
          --dir "$dir" --out "$OUT/$cell-$store-$mode-$rep.json" || failed "$cell-$store-$mode-$rep"
        rm -rf "$dir"
      done
    done
  done
  stop_loads
done
"$BIN" report "$OUT" > "$OUT/tables.md"
echo "done: $OUT/tables.md"
if [ ${#FAILED[@]} -gt 0 ]; then
  echo "failed runs: ${FAILED[*]}" >> "$OUT/meta.txt"
  echo "FAILED: ${#FAILED[@]} runs: ${FAILED[*]}" >&2
  exit 1
fi
echo "failed runs: none" >> "$OUT/meta.txt"
