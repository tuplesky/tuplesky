#!/usr/bin/env bash
# A filesystem whose every flush takes a fixed time, for a storage-bound run.
#
#   scripts/bench/slow-disk.sh up   MOUNT FLUSH_MS [SIZE]
#   scripts/bench/slow-disk.sh down MOUNT
#
# ext4 with barriers on a device-mapper delay over an image in memory: reads and
# writes cost nothing and a flush FLUSH_MS, so an fdatasync waits that long
# whatever disk the host has. Needs sudo, dmsetup and the dm-delay module.
set -euo pipefail

[ $# -ge 2 ] || { sed -n '2,9p' "${BASH_SOURCE[0]}" >&2; exit 2; }
mount=$2
name=slow-$(printf %s "$mount" | cksum | cut -d' ' -f1)
image=/dev/shm/$name.img

case $1 in
  up)
    delay=${3:?FLUSH_MS} size=${4:-4G}
    sudo modprobe dm-delay
    truncate -s "$size" "$image"
    loop=$(sudo losetup --find --show "$image")
    sectors=$(sudo blockdev --getsz "$loop")
    sudo mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 "$loop"
    echo "0 $sectors delay $loop 0 0 $loop 0 0 $loop 0 $delay" | sudo dmsetup create "$name"
    sudo mkdir -p "$mount"
    sudo mount -o barrier=1 "/dev/mapper/$name" "$mount"
    sudo chown "$(id -u):$(id -g)" "$mount"
    python3 - "$mount/probe" <<'PY'
import os, statistics, sys, time
took = []
with open(sys.argv[1], "wb", buffering=0) as f:
    for _ in range(100):
        f.write(bytes(4096))
        start = time.perf_counter()
        os.fdatasync(f.fileno())
        took.append((time.perf_counter() - start) * 1e3)
os.remove(sys.argv[1])
print(f"slow-disk.sh: fdatasync median {statistics.median(took):.1f} ms, longest {max(took):.1f} ms")
PY
    ;;
  down)
    sudo umount "$mount"
    loop=/dev/$(sudo dmsetup deps -o devname "$name" | sed 's/.*(\(loop[0-9]*\)).*/\1/')
    sudo dmsetup remove "$name"
    sudo losetup -d "$loop"
    rm -f "$image"
    ;;
  *) sed -n '2,9p' "${BASH_SOURCE[0]}" >&2; exit 2 ;;
esac
