#!/usr/bin/env bash
# retry.sh: run a CI setup command again when it fails, for steps that fetch from the network.
#
#   .github/scripts/retry.sh [--attempts N] -- CMD [ARGS...]
#
# Policy: a red run should mean a real defect. Fetching toolchains and dependencies is not what CI tests, so those
# steps retry. Tests, lints and other gates never go through this script: a retry there would hide non-determinism.
# Each failed attempt prints a warning annotation, so a retry that saved a run stays visible.
set -uo pipefail

attempts=3
while [ $# -gt 0 ]; do
  case "$1" in
    --attempts) attempts="$2"; shift 2 ;;
    --) shift; break ;;
    *) echo "retry.sh: unknown option $1" >&2; exit 2 ;;
  esac
done
[ $# -gt 0 ] || { echo "retry.sh: no command given" >&2; exit 2; }
case "$attempts" in ''|*[!0-9]*|0) echo "retry.sh: --attempts must be a positive integer" >&2; exit 2 ;; esac

status=0
for i in $(seq 1 "$attempts"); do
  "$@"
  status=$?
  [ "$status" -eq 0 ] && exit 0
  if [ "$i" -lt "$attempts" ]; then
    echo "::warning::attempt $i of $attempts failed (exit $status): $*; retrying in $((i * 10)) s"
    sleep $((i * 10))
  fi
done
exit "$status"
