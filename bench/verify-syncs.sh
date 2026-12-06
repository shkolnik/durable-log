#!/usr/bin/env bash
# verify-syncs.sh OUTDIR [SECS]
# Cross-checks the benchmark's own sync counters against the kernel: runs each store briefly under
# `strace -f -c` and records how many fsync / fdatasync calls the process really made. strace slows every
# syscall, so these runs are for counting only; their latencies are not reported.
set -u
OUT=$1; SECS=${2:-5}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DATA=${BENCH_DATA:-$ROOT/target/bench-data}
BIN=$ROOT/target/release/write-speed
mkdir -p "$OUT" "$DATA"
for store in redb-immediate redb-none-periodic fjall durable-log-bare durable-log-barrier durable-log-nosync; do
  dir=$DATA/verify-$store
  rm -rf "$dir"
  strace -f -c -o "$OUT/$store.strace" -e trace=fsync,fdatasync,sync_file_range,msync \
    "$BIN" run --store "$store" --mode bursty --cell verify --rep 1 --secs "$SECS" --dir "$dir" \
    --out "$OUT/$store.json"
  rm -rf "$dir"
  # The benchmark counts syncs inside the measured window only; the strace total also covers warm-up.
  echo "$store: benchmark syncs=$(grep -o '"syncs": [0-9]*' "$OUT/$store.json" | grep -o '[0-9]*$')"
  grep -E 'fsync|fdatasync|sync_file_range|msync|total' "$OUT/$store.strace" | sed 's/^/  /'
done
