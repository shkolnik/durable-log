#!/usr/bin/env bash
# Shared host-side helpers for the qualification scripts (see qualify/README.md). Source it; do not run it.
#
# build_guest     builds the musl test and tool binaries and the base initramfs (busybox, kernel modules, mkfs.ext4,
#                 mkfs.xfs, dmsetup with their libraries, the binaries and qualify/guest/*).
# start_guest     boots the host kernel in QEMU with that initramfs, a run script and virtual disks; sets QEMU_PID.
# wait_guest      waits for the guest to power off and returns the exit code the run script reported.
# kill_guest      kills the QEMU process by its exact PID after checking its command line.
# replay_cell     one dm-log-writes replay cell (qualify/guest/replay-v02.sh) with a summary.
# btrfs_available true when the host kernel has the btrfs module. With GUEST_BTRFS=1, build_guest adds the module,
#                 mkfs.btrfs, btrfs, chattr and lsattr to the initramfs.
# With GUEST_WRITE_SPEED=1, build_guest also builds the static musl open-stats build of the write-speed benchmark
# and puts it into the initramfs as /bin/write-speed (qualify/guest-speed.sh).
#
# Needs no root and no Docker. Uses KVM when /dev/kvm is usable, directly or through `sg kvm`; otherwise TCG.

set -euo pipefail

QUALIFY_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$QUALIFY_DIR/.." && pwd)
KVER=${QUALIFY_KVER:-$(uname -r)}
KERNEL=${QUALIFY_KERNEL:-/boot/vmlinuz-$KVER}
MODDIR=${QUALIFY_MODDIR:-/lib/modules/$KVER}
WORK=${QUALIFY_WORK:-${TMPDIR:-/tmp}/durable-log-qualify}
TARGET=x86_64-unknown-linux-musl
GUEST_MEM=${QUALIFY_MEM:-3072}
GUEST_CPUS=${QUALIFY_CPUS:-4}
BASE_CPIO=$WORK/base.cpio

say() { echo "== $*" >&2; }
die() { echo "qualify: $*" >&2; exit 1; }

# Modules in load order. Their dependencies come from modules.dep and are loaded first.
GUEST_MODULES=(virtio_blk crc32c_generic crc32c-intel ext4 xfs overlay dm-snapshot dm-log-writes)
GUEST_BTRFS=${GUEST_BTRFS:-0}
GUEST_WRITE_SPEED=${GUEST_WRITE_SPEED:-0}

# The guest boots the host's kernel, so btrfs is there only if the host has its module.
btrfs_available() {
  [ -d "$MODDIR/kernel/fs/btrfs" ]
}

# Prints the module paths (relative to MODDIR) for "$@" with dependencies first, each once.
module_paths() {
  local seen=" " m line path deps d
  for m in "$@"; do
    line=$(grep -E "(^|/)${m}\.ko(\.xz|\.zst|\.gz)?:" "$MODDIR/modules.dep" | head -n1) || true
    [ -n "$line" ] || { [ "$m" = crc32c-intel ] && continue; die "module $m not found in $MODDIR/modules.dep"; }
    path=${line%%:*}
    deps=${line#*:}
    # modules.dep lists dependencies with the deepest last.
    for d in $(echo "$deps" | tr ' ' '\n' | tac); do
      case "$seen" in *" $d "*) ;; *) echo "$d"; seen="$seen$d " ;; esac
    done
    case "$seen" in *" $path "*) ;; *) echo "$path"; seen="$seen$path " ;; esac
  done
}

# Copies a host binary and the shared libraries ldd reports into the root at $1.
copy_with_libs() {
  local root=$1 bin=$2 dest=$3 lib to
  install -D -m 0755 "$bin" "$root/$dest"
  for lib in $(ldd "$bin" | grep -oE '/[^ ]+\.so[^ ]*'); do
    case "$lib" in
      /lib/* | /lib64/* | /usr/lib/*) to=$lib ;;
      # A library unpacked from a package goes where the loader looks.
      *) to=/lib/x86_64-linux-gnu/$(basename "$lib") ;;
    esac
    [ -e "$root$to" ] || install -D -m 0755 "$lib" "$root$to"
  done
}

# Downloads a Debian package into $WORK/debs and unpacks it into $WORK/pkg/<name>. No root needed.
fetch_deb() {
  local name=$1
  [ -d "$WORK/pkg/$name" ] && return 0
  mkdir -p "$WORK/debs" "$WORK/pkg/$name"
  (cd "$WORK/debs" && apt-get download "$name" >/dev/null) || die "apt-get download $name failed"
  dpkg-deb -x "$WORK/debs/${name}"_*.deb "$WORK/pkg/$name"
}

# Builds the binaries and the base initramfs.
build_guest() {
  [ -r "$KERNEL" ] || die "cannot read the kernel $KERNEL (set QUALIFY_KERNEL)"
  [ -r "$MODDIR/modules.dep" ] || die "no modules.dep in $MODDIR (set QUALIFY_MODDIR)"
  mkdir -p "$WORK"
  say "building musl binaries"
  (cd "$REPO" && cargo build --release --locked --target "$TARGET" -p durable-log-qualify >&2)
  if [ "$GUEST_WRITE_SPEED" = 1 ]; then
    (cd "$REPO" && cargo build --release --locked --target "$TARGET" -p write-speed --features open-stats >&2)
  fi
  local json
  json=$(cd "$REPO" && cargo test --locked --target "$TARGET" -p durable-log --features fault-injection \
    --no-run --message-format=json 2>/dev/null)

  say "assembling the initramfs"
  local root=$WORK/root
  rm -rf "$root"
  mkdir -p "$root"/{bin,sbin,dev,proc,sys,tmp,mnt,etc,modules,qualify,tests,lib64}
  fetch_deb busybox-static
  fetch_deb xfsprogs
  fetch_deb libinih1
  install -m 0755 "$WORK/pkg/busybox-static/usr/bin/busybox" "$root/bin/busybox"
  for a in $("$root/bin/busybox" --list); do
    [ -e "$root/bin/$a" ] || ln -s busybox "$root/bin/$a"
  done
  copy_with_libs "$root" /sbin/mkfs.ext4 sbin/mkfs.ext4
  install -m 0644 /etc/mke2fs.conf "$root/etc/mke2fs.conf"
  copy_with_libs "$root" "$(command -v dmsetup || echo /usr/sbin/dmsetup)" sbin/dmsetup
  LD_LIBRARY_PATH=$WORK/pkg/libinih1/usr/lib/x86_64-linux-gnu \
    copy_with_libs "$root" "$WORK/pkg/xfsprogs/usr/sbin/mkfs.xfs" sbin/mkfs.xfs
  # mkfs.xfs reads its default config from here when present.
  if [ -d "$WORK/pkg/xfsprogs/usr/share/xfsprogs" ]; then
    mkdir -p "$root/usr/share" && cp -r "$WORK/pkg/xfsprogs/usr/share/xfsprogs" "$root/usr/share/"
  fi

  local modules=("${GUEST_MODULES[@]}")
  if [ "$GUEST_BTRFS" = 1 ]; then
    btrfs_available || die "btrfs module not found in $MODDIR"
    modules+=(btrfs)
    fetch_deb btrfs-progs
    copy_with_libs "$root" "$WORK/pkg/btrfs-progs/usr/sbin/mkfs.btrfs" sbin/mkfs.btrfs
    copy_with_libs "$root" "$WORK/pkg/btrfs-progs/usr/bin/btrfs" sbin/btrfs
    # busybox's chattr and lsattr may not know the C flag: the host's e2fsprogs tools replace them.
    local tool
    for tool in chattr lsattr; do
      rm -f "$root/bin/$tool"
      copy_with_libs "$root" "$(command -v "$tool" || echo "/usr/bin/$tool")" "bin/$tool"
    done
  fi

  local i=10 p name
  for p in $(module_paths "${modules[@]}"); do
    name=$(basename "$p"); name=${name%%.ko*}
    case "$p" in
      *.xz) xz -dc "$MODDIR/$p" > "$root/modules/$i-$name.ko" ;;
      *.zst) zstd -qdc "$MODDIR/$p" > "$root/modules/$i-$name.ko" ;;
      *.gz) gzip -dc "$MODDIR/$p" > "$root/modules/$i-$name.ko" ;;
      *) cp "$MODDIR/$p" "$root/modules/$i-$name.ko" ;;
    esac
    i=$((i + 1))
  done

  install -m 0755 "$REPO/target/$TARGET/release/dlog-qualify" "$REPO/target/$TARGET/release/dlog-replay" \
    "$root/bin/"
  if [ "$GUEST_WRITE_SPEED" = 1 ]; then
    install -m 0755 "$REPO/target/$TARGET/release/write-speed" "$root/bin/"
  fi
  # The crate's test binaries: the library's unit tests and the integration tests that use real files.
  local t exe
  for t in durable_log crash_process open_errors recovery read; do
    exe=$(echo "$json" | jq -r --arg t "$t" \
      'select(.reason == "compiler-artifact" and .target.name == $t and .profile.test == true) | .executable' |
      grep -v '^null$' | head -n1)
    [ -n "$exe" ] || die "no test binary for $t"
    install -m 0755 "$exe" "$root/tests/$t"
  done
  install -m 0755 "$QUALIFY_DIR/guest/init" "$root/init"
  install -m 0644 "$QUALIFY_DIR"/guest/*.sh "$root/qualify/"
  (cd "$root" && find . | cpio -o -H newc --quiet) > "$BASE_CPIO"
  rm -rf "$root"
  say "initramfs: $(du -h "$BASE_CPIO" | cut -f1)"
}

# Writes an initramfs at $1: the base plus a second archive with /run.sh (from $2) and any further files given as
# src=dest pairs. The kernel unpacks both.
make_initrd() {
  local out=$1 script=$2 extra=$WORK/extra.$$ pair
  shift 2
  rm -rf "$extra"; mkdir -p "$extra"
  install -m 0755 "$script" "$extra/run.sh"
  for pair in "$@"; do install -D -m 0644 "${pair%%=*}" "$extra/${pair#*=}"; done
  { cat "$BASE_CPIO"; (cd "$extra" && find . | cpio -o -H newc --quiet); } > "$out"
  rm -rf "$extra"
}

QEMU_PID=""
QEMU_LOG=""

# start_guest LOG INITRD DISK... : each DISK is "file[,qemu drive options]". Sets QEMU_PID and QEMU_LOG.
start_guest() {
  local log=$1 initrd=$2 d
  shift 2
  local args=(qemu-system-x86_64 -nodefaults -display none -no-reboot -monitor none
    -m "$GUEST_MEM" -smp "$GUEST_CPUS" -kernel "$KERNEL" -initrd "$initrd"
    -append "console=ttyS0 quiet loglevel=3 panic=-1 rdinit=/init"
    -serial "file:$log")
  local file opts
  for d in "$@"; do
    file=${d%%,*}
    opts=""
    [ "$d" = "$file" ] || opts=",${d#*,}"
    args+=(-drive "file=$file,format=raw,if=virtio$opts")
  done
  : > "$log"
  QEMU_LOG=$log
  if [ -w /dev/kvm ]; then
    "${args[@]}" -accel kvm -cpu host &
  elif command -v sg >/dev/null && getent group kvm | grep -qE "[:,]$(id -un)(,|$)"; then
    local cmd
    printf -v cmd '%q ' "${args[@]}" -accel kvm -cpu host
    sg kvm -c "exec $cmd" &
  else
    [ -n "${QUALIFY_TCG_NOTED:-}" ] || say "KVM is not usable: running under TCG (slow)"
    QUALIFY_TCG_NOTED=1
    "${args[@]}" -accel tcg &
  fi
  QEMU_PID=$!
}

# True while QEMU_PID is our QEMU (checked through /proc/<pid>/cmdline, never by name).
guest_running() {
  [ -n "$QEMU_PID" ] && [ -r "/proc/$QEMU_PID/cmdline" ] || return 1
  local cmd
  cmd=$(tr '\0' ' ' < "/proc/$QEMU_PID/cmdline" 2>/dev/null) || return 1
  case "$cmd" in qemu-system-x86_64*"file:$QEMU_LOG"*) return 0 ;; *) return 1 ;; esac
}

# Kills the guest by its exact PID after checking the command line, then reaps it.
kill_guest() {
  if guest_running; then
    kill -KILL "$QEMU_PID"
  fi
  wait "$QEMU_PID" 2>/dev/null || true
}

# wait_guest TIMEOUT_SECONDS: waits for the guest to power off. Prints nothing; returns the code the guest's run
# script reported ("QUALIFY-EXIT n" on the console), or 124 on a timeout (the guest is killed), or 125 when the
# guest stopped without reporting.
wait_guest() {
  local limit=$1 waited=0
  while guest_running; do
    if [ "$waited" -ge $((limit * 10)) ]; then
      echo "qualify: guest timed out after ${limit}s; killing PID $QEMU_PID" >&2
      kill_guest
      return 124
    fi
    sleep 0.1
    waited=$((waited + 1))
  done
  wait "$QEMU_PID" 2>/dev/null || true
  local rc
  rc=$(tr -d '\r' < "$QEMU_LOG" | sed -n 's/^QUALIFY-EXIT \([0-9]*\)$/\1/p' | tail -n1)
  [ -n "$rc" ] || return 125
  return "$rc"
}

# run_guest LOG TIMEOUT SCRIPT [FILES src=dest ...] -- DISK... : one boot that runs SCRIPT; returns its exit code.
run_guest() {
  local log=$1 limit=$2 script=$3 files=() rc=0
  shift 3
  while [ $# -gt 0 ] && [ "$1" != "--" ]; do files+=("$1"); shift; done
  [ "${1:-}" = "--" ] && shift
  local initrd=$WORK/initrd.$$
  make_initrd "$initrd" "$script" ${files[@]+"${files[@]}"}
  start_guest "$log" "$initrd" "$@"
  wait_guest "$limit" || rc=$?
  rm -f "$initrd"
  return "$rc"
}

# new_disk FILE SIZE: a fresh sparse raw image.
new_disk() {
  rm -f "$1"
  truncate -s "$2" "$1"
}

# replay_cell SUMMARY FS WORKLOAD SEED RECORDS NOCOW: one boot that runs a workload on a dm-log-writes target and
# checks the journal at every flush point of the replay (qualify/guest/replay-v02.sh). Odd seeds are plain, even
# seeds add reapable records. Appends the cell's summary to SUMMARY; returns 1 if the cell failed. The full log
# stays in $WORK; the disks are deleted.
replay_cell() {
  local summary=$1 fs=$2 workload=$3 seed=$4 records=$5 nocow=$6
  local reapable=$(( (seed + 1) % 2 )) rc=0 log points failed generation label
  new_disk "$WORK/rp-data.img" 1G
  new_disk "$WORK/rp-log.img" 4G
  new_disk "$WORK/rp-replay.img" 1G
  new_disk "$WORK/rp-cow.img" 512M
  printf 'FS=%s\nWORKLOAD=%s\nSEED=%s\nRECORDS=%s\nREAPABLE=%s\nNOCOW=%s\n. /qualify/replay-v02.sh\n' \
    "$fs" "$workload" "$seed" "$records" "$reapable" "$nocow" > "$WORK/run-replay.sh"
  label="$fs$([ "$nocow" = 1 ] && echo ' +C') $workload seed $seed (reapable $reapable)"
  log=$WORK/replay-$fs-$nocow-$workload-$seed.log
  # No machine crash happens here: the power loss is modeled by the replay inside the guest, so the host cache mode
  # does not matter and cache=unsafe keeps it fast.
  run_guest "$log" 7200 "$WORK/run-replay.sh" -- "$WORK/rp-data.img,cache=unsafe" "$WORK/rp-log.img,cache=unsafe" \
    "$WORK/rp-replay.img,cache=unsafe" "$WORK/rp-cow.img,cache=unsafe" || rc=$?
  rm -f "$WORK/rp-data.img" "$WORK/rp-log.img" "$WORK/rp-replay.img" "$WORK/rp-cow.img" "$WORK/run-replay.sh"
  tr -d '\r' < "$log" > "$log.txt"
  points=$(grep -cE '^POINT (ok|FAIL) ' "$log.txt" || true)
  failed=$(grep -c '^POINT FAIL' "$log.txt" || true)
  generation=$(grep '^POINT FAIL' "$log.txt" | grep -c 'generation rule' || true)
  {
    echo "=== $label: guest exit $rc, $points flush points checked, $failed failed" \
      "($generation of them on the generation rule)"
    grep -E '^Q: |^replay: |^FAIL' "$log.txt" | grep -v '^Q: guest kernel' || true
    grep '^POINT FAIL' "$log.txt" | head -n 20 || true
    # A sample of passing points: the first, every 50th and the last.
    grep '^POINT ok' "$log.txt" | sed -n '1p;0~50p;$p' || true
  } >> "$summary"
  [ "$rc" -eq 0 ] && [ "$failed" -eq 0 ] && [ "$points" -gt 0 ]
}
