#!/usr/bin/env bash
# run-open.sh OUTDIR [REPS]
# Times Journal::open (write-speed open, and open-v1 for durable-log-v1) in every cell x store x segment size x
# state x prefill x tail check x rep, and writes one JSON per run, meta.txt and tables.md to OUTDIR.
# Settings, each a space-separated list (defaults in brackets): CELLS [quiet], SEGMENT_MIB [32],
# BIN [target/release/write-speed], STORES [durable-log-crate], STATES [new clean crash-kill],
# PREFILL [background], TAIL_CHECK [probe]. See bench/README.md.
# Journal files and the fsync load live under BENCH_DATA (default target/bench-data), on the same filesystem.
# Loads are started and stopped by the scripts in bench/load, which kill only the PIDs they recorded.
set -u
OUT=$1; REPS=${2:-3}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DATA=${BENCH_DATA:-$ROOT/target/bench-data}
BIN=${BIN:-}
read -r -a CELLS <<< "${CELLS:-quiet}"
read -r -a SEGMENT_MIB <<< "${SEGMENT_MIB:-32}"
read -r -a STORES <<< "${STORES:-durable-log-crate}"
read -r -a STATES <<< "${STATES:-new clean crash-kill}"
read -r -a PREFILL <<< "${PREFILL:-background}"
read -r -a TAIL_CHECK <<< "${TAIL_CHECK:-probe}"
CORES=$(nproc)
HOG_PIDS=$DATA/cpu-hogs.pids
# The v1 merge commit, checked out for the durable-log-v1 store.
V1_COMMIT=e1162a0
V1_SRC=$ROOT/target/v1-src
V1_BIN=$ROOT/target/open-v1/release/open-v1

if [ -e "$OUT" ] && [ -n "$(ls -A "$OUT")" ]; then echo "$OUT is not empty; use a new directory" >&2; exit 2; fi
mkdir -p "$OUT" "$DATA"
if [ -z "$BIN" ]; then
  BIN=$ROOT/target/release/write-speed
  (cd "$ROOT" && cargo build --release -p write-speed) || exit 1
fi
[ -x "$BIN" ] || { echo "BIN $BIN is not an executable" >&2; exit 2; }

has() { local x=$1; shift; for y in "$@"; do [ "$x" = "$y" ] && return 0; done; return 1; }

# --tail-check scan needs the open-stats build; so do the sync counts (null without it).
if "$BIN" open --has-open-stats > /dev/null; then OPEN_STATS=yes; else OPEN_STATS=no; fi
if has scan "${TAIL_CHECK[@]}" && [ "$OPEN_STATS" = no ]; then
  echo "TAIL_CHECK=scan needs BIN to be an open-stats build (cargo build --release -p write-speed" \
    "--features open-stats); $BIN is not" >&2
  exit 2
fi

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
remove_v1() {
  if git -C "$ROOT" worktree list --porcelain | grep -qx "worktree $V1_SRC"; then
    git -C "$ROOT" worktree remove --force "$V1_SRC" || echo "warning: could not remove the worktree $V1_SRC" >&2
  fi
  return 0
}
cleanup() { stop_loads; remove_v1; }
trap 'cleanup; exit 130' INT TERM
trap cleanup EXIT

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
  echo "open-stats: $OPEN_STATS"
  echo "reps: $REPS"
  echo "cells: ${CELLS[*]}"
  echo "segment_mib: ${SEGMENT_MIB[*]}"
  echo "stores: ${STORES[*]}"
  echo "states: ${STATES[*]}"
  echo "prefill: ${PREFILL[*]}"
  echo "tail_check: ${TAIL_CHECK[*]}"
} > "$OUT/meta.txt"

if has durable-log-v1 "${STORES[@]}"; then
  # A run killed earlier may have left the worktree: drop a stale entry, then a leftover checkout.
  git -C "$ROOT" worktree prune
  remove_v1
  git -C "$ROOT" worktree add --detach "$V1_SRC" "$V1_COMMIT" || exit 1
  (cd "$ROOT/bench/open-v1" && export CARGO_TARGET_DIR="$ROOT/target/open-v1" &&
    cargo clippy --release --locked -- -D warnings && cargo build --release --locked) || exit 1
  echo "v1: commit $V1_COMMIT, binary $(rel "$V1_BIN")" >> "$OUT/meta.txt"
  # v1 has no tail states, no prefill modes and no tail check. It runs once per state, in the background / probe
  # combination, which is what v1 does.
  skipped=()
  for s in "${STATES[@]}"; do has "$s" new clean crash-kill || skipped+=("state $s"); done
  for p in "${PREFILL[@]}"; do [ "$p" = background ] || skipped+=("prefill $p"); done
  for t in "${TAIL_CHECK[@]}"; do [ "$t" = probe ] || skipped+=("tail check $t"); done
  if ! has background "${PREFILL[@]}" || ! has probe "${TAIL_CHECK[@]}"; then
    skipped+=("every cell (needs PREFILL background and TAIL_CHECK probe)")
  fi
  if [ ${#skipped[@]} -gt 0 ]; then
    list=$(printf '%s, ' "${skipped[@]}")
    echo "durable-log-v1 skips (v1 does not have them): ${list%, }" >> "$OUT/meta.txt"
  fi
fi
if has scan "${TAIL_CHECK[@]}"; then
  echo "durable-log-crate: tail check scan runs for state clean only" >> "$OUT/meta.txt"
fi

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
      for seg in "${SEGMENT_MIB[@]}"; do
        for state in "${STATES[@]}"; do
          for prefill in "${PREFILL[@]}"; do
            for tail in "${TAIL_CHECK[@]}"; do
              if [ "$store" = durable-log-v1 ]; then
                if ! has "$state" new clean crash-kill || [ "$prefill" != background ] || [ "$tail" != probe ]; then
                  continue
                fi
              elif [ "$tail" = scan ] && [ "$state" != clean ]; then
                continue
              fi
              name=$cell-$store-$state-$seg-$prefill-$tail-$rep
              dir=$DATA/open-$name
              rm -rf "$dir"
              settle "$cell"
              if [ "$store" = durable-log-v1 ]; then
                "$V1_BIN" --state "$state" --segment-mib "$seg" --cell "$cell" --rep "$rep" --dir "$dir" \
                  --out "$OUT/$name.json" || failed "$name"
              else
                "$BIN" open --state "$state" --segment-mib "$seg" --prefill "$prefill" --tail-check "$tail" \
                  --cell "$cell" --rep "$rep" --dir "$dir" --out "$OUT/$name.json" || failed "$name"
              fi
              rm -rf "$dir"
            done
          done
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
