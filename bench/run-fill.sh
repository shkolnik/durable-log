#!/usr/bin/env bash
# run-fill.sh OUTDIR [REPS]
# The preparer's fill rate and the spare waits of durable-log-crate (spec 21, item 5), in every cell x segment size
# x rep: one `write-speed open --state new --prefill explicit` (one timed prepare(): the fill rate is the segment
# size over prepare_ms), then a max-mode run per prefill mode x append rate. Writes one JSON per run, meta.txt and
# tables.md to OUTDIR.
# Settings, each a space-separated list (defaults in brackets): CELLS [quiet], SEGMENT_MIB [32],
# BIN [target/release/write-speed], PREFILL [background] (background, explicit, explicit-prepared),
# RATES_MIB [max] (whole MiB/s, or max for no throttle), SECS [30] (seconds per run). See bench/README.md.
# Journal files and the fsync load live under BENCH_DATA (default target/bench-data), on the same filesystem.
# Loads are started and stopped by the scripts in bench/load, which kill only the PIDs they recorded.
set -u
OUT=$1; REPS=${2:-3}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DATA=${BENCH_DATA:-$ROOT/target/bench-data}
BIN=${BIN:-}
SECS=${SECS:-30}
read -r -a CELLS <<< "${CELLS:-quiet}"
read -r -a SEGMENT_MIB <<< "${SEGMENT_MIB:-32}"
read -r -a PREFILL <<< "${PREFILL:-background}"
read -r -a RATES_MIB <<< "${RATES_MIB:-max}"
CORES=$(nproc)
HOG_PIDS=$DATA/cpu-hogs.pids

if [ -e "$OUT" ] && [ -n "$(ls -A "$OUT")" ]; then echo "$OUT is not empty; use a new directory" >&2; exit 2; fi
mkdir -p "$OUT" "$DATA"
if [ -z "$BIN" ]; then
  BIN=$ROOT/target/release/write-speed
  (cd "$ROOT" && cargo build --release -p write-speed) || exit 1
fi
[ -x "$BIN" ] || { echo "BIN $BIN is not an executable" >&2; exit 2; }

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

# A path as meta.txt shows it: relative to the repository root, or only its file name if it is outside.
rel() { case $1 in "$ROOT"/*) echo "${1#"$ROOT"/}" ;; *) echo "(outside the repository) ${1##*/}" ;; esac; }

# A run that failed: named on the console now, listed in meta.txt at the end, and the script exits 1.
FAILED=()
failed() { echo "FAILED: $1"; FAILED+=("$1"); }

{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kernel: $(uname -r)"
  echo "arch: $(uname -m)"
  echo "filesystem: $(findmnt -n -o FSTYPE -T "$DATA")"
  echo "rustc: $(rustc --version)"
  echo "commit: $(git -C "$ROOT" rev-parse --short HEAD)"
  echo "binary: $(rel "$BIN")"
  echo "secs: $SECS reps: $REPS"
  echo "cells: ${CELLS[*]}"
  echo "segment_mib: ${SEGMENT_MIB[*]}"
  echo "prefill: ${PREFILL[*]}"
  echo "rates_mib: ${RATES_MIB[*]}"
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
    for seg in "${SEGMENT_MIB[@]}"; do
      # The fill rate: one prepare() of a full-size spare on a new journal.
      name=$cell-fill-$seg-$rep
      dir=$DATA/$name
      rm -rf "$dir"
      settle "$cell"
      "$BIN" open --state new --segment-mib "$seg" --prefill explicit --cell "$cell" --rep "$rep" --dir "$dir" \
        --out "$OUT/$name.json" || failed "$name"
      rm -rf "$dir"
      # Rotate the prefill order each rep so no mode always runs first after a load starts.
      n=${#PREFILL[@]}
      for i in $(seq 0 $((n - 1))); do
        prefill=${PREFILL[$(( (i + rep - 1) % n ))]}
        for rate in "${RATES_MIB[@]}"; do
          name=$cell-max-$seg-$prefill-$rate-$rep
          dir=$DATA/run-$name
          throttle=()
          [ "$rate" != max ] && throttle=(--rate-mib "$rate")
          rm -rf "$dir"
          settle "$cell"
          "$BIN" run --store durable-log-crate --mode max --segment-mib "$seg" --prefill "$prefill" "${throttle[@]}" \
            --cell "$cell" --rep "$rep" --secs "$SECS" --dir "$dir" --out "$OUT/$name.json" || failed "$name"
          rm -rf "$dir"
        done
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
