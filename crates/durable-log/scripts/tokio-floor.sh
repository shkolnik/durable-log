#!/usr/bin/env bash
# tokio-floor.sh: find or check the lowest tokio release the durable-log crate builds and passes with (spec 13, R4).
#
#   crates/durable-log/scripts/tokio-floor.sh find    walk down one minor at a time from the committed requirement;
#                                                     print the last version that passed
#   crates/durable-log/scripts/tokio-floor.sh check   run one trial at the committed requirement
#
# The workspace has one Cargo.lock, and other members ask for a newer tokio, so the floor cannot be pinned there.
# The script works on a copy of the crate in a temporary directory, with a lock file of its own. The workspace and
# its Cargo.lock are never touched. The copy is removed on exit.
#
# One trial of a version: pin tokio to it, build all targets (cheap, so a version that does not compile fails fast),
# then clippy with -D warnings and the tests with default features, no default features and fault injection.
# The toolchain is the pinned one from rust-toolchain.toml; no nightly flag.
set -euo pipefail

usage() { echo "usage: $0 find|check" >&2; exit 2; }
[ $# -eq 1 ] || usage
mode="$1"
case "$mode" in find|check) ;; *) usage ;; esac

root="$(cd "$(dirname "$0")/../../.." && pwd)"
crate="$root/crates/durable-log"

# The committed requirement: both tokio lines must agree.
reqs="$(sed -nE 's/^tokio = \{ version = "([^"]*)".*/\1/p' "$crate/Cargo.toml" | sort -u)"
count="$(printf '%s\n' "$reqs" | grep -c . || true)"
[ "$count" -eq 1 ] || { echo "tokio-floor: expected one tokio requirement in both tables, found: $reqs" >&2; exit 1; }
req="$reqs"
case "$req" in
  1.*.*) precise="$req" ;;
  1.*) precise="$req.0" ;;
  *) echo "tokio-floor: cannot read the tokio requirement '$req'" >&2; exit 1 ;;
esac
minor="$(echo "$precise" | cut -d. -f2)"
case "$minor" in ''|*[!0-9]*) echo "tokio-floor: bad minor in '$precise'" >&2; exit 1 ;; esac

work="$(mktemp -d)"
cleanup() { rm -rf -- "$work"; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# The copy: the crate without target, the toolchain file, the root lint tables in place of `workspace = true`,
# and an empty [workspace] table so cargo does not look for the real workspace.
copy="$work/durable-log"
tar -C "$root/crates" --exclude=durable-log/target -cf - durable-log | tar -C "$work" -xf -
cp "$root/rust-toolchain.toml" "$copy/"
manifest="$copy/Cargo.toml"
grep -qxF '[lints]' "$manifest" || { echo "tokio-floor: no [lints] table in the crate manifest" >&2; exit 1; }
awk '
  $0 == "[lints]" { skip = 1; next }
  skip && $0 == "workspace = true" { skip = 0; next }
  { skip = 0; print }' "$manifest" > "$manifest.new"
{
  echo
  awk '/^\[/ { inl = ($0 ~ /^\[workspace\.lints\./) } inl' "$root/Cargo.toml" | sed 's/^\[workspace\.lints\./[lints./'
  echo
  echo '[workspace]'
} >> "$manifest.new"
mv "$manifest.new" "$manifest"
grep -qxF '[lints.rust]' "$manifest" || { echo "tokio-floor: root lint tables not found" >&2; exit 1; }

if [ "$mode" = find ]; then
  # With the committed requirement left in, cargo refuses every lower pin.
  sed -i -E 's/^(tokio = \{ version = ")[^"]*(")/\11\2/' "$manifest"
  [ "$(grep -c '^tokio = { version = "1"' "$manifest")" -eq 2 ] || { echo "tokio-floor: rewrite failed" >&2; exit 1; }
fi

cd "$copy"
unset RUSTUP_TOOLCHAIN
export CARGO_TARGET_DIR="$copy/target"
echo "tokio-floor: $mode, committed requirement $req, toolchain $(rustc --version)"
# Start from the workspace lock, so only tokio moves and a new release of another dependency cannot change the
# result. Cargo drops the entries the copy does not use.
cp "$root/Cargo.lock" "$copy/Cargo.lock"

# In find mode a step's output goes to a log and only its tail is shown on failure; check mode shows everything.
log="$work/step.log"
step() {
  local name="$1"
  shift
  echo "  $name: $*"
  if [ "$mode" = find ]; then
    if ! "$@" > "$log" 2>&1; then
      tail -n 30 "$log" | sed 's/^/    | /'
      failed="$name"
      return 1
    fi
  elif ! "$@"; then
    failed="$name"
    return 1
  fi
}

# trial VERSION: returns 0 when every step passes.
trial() {
  local version="$1" start=$SECONDS
  failed=""
  echo "tokio $version: trial"
  if step update cargo update --quiet -p tokio --precise "$version" &&
    step build cargo build --all-targets &&
    step clippy cargo clippy --all-targets --all-features -- -D warnings &&
    step test-default cargo test &&
    step test-no-default cargo test --no-default-features &&
    step test-fault-injection cargo test --features fault-injection; then
    echo "tokio $version: PASS ($((SECONDS - start)) s)"
    return 0
  fi
  echo "tokio $version: FAIL at $failed ($((SECONDS - start)) s)"
  return 1
}

if [ "$mode" = check ]; then
  trial "$precise" || { echo "tokio-floor: check FAILED at tokio $precise" >&2; exit 1; }
  echo "tokio-floor: check PASS at tokio $precise"
  exit 0
fi

last=""
m="$minor"
while [ "$m" -ge 0 ]; do
  if trial "1.$m.0"; then
    last="1.$m.0"
    m=$((m - 1))
  else
    break
  fi
done
[ -n "$last" ] || { echo "tokio-floor: the committed requirement $req itself fails" >&2; exit 1; }
echo "tokio-floor: floor is $last (the last version that passed)"
