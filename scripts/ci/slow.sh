#!/usr/bin/env bash
# GitHub hosted Linux runners only. A new empty image for this job.
set -euo pipefail
: "${GITHUB_ACTIONS:?}" "${RUNNER_TEMP:?}" "${GITHUB_RUN_ID:?}"
delay=${DELAY_MS:-5}
img=$(mktemp "$RUNNER_TEMP/slow-XXXXXX")
mnt="$RUNNER_TEMP/slow"
mkdir "$mnt"
sudo modprobe dm-delay
truncate -s 6G "$img"
loop=$(sudo losetup --find --show "$img")
n=$(sudo blockdev --getsz "$loop")
map="delay-$GITHUB_RUN_ID"
sudo mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 "$loop"
echo "0 $n delay $loop 0 0 $loop 0 0 $loop 0 $delay" | sudo dmsetup create "$map"
sudo dmsetup table "$map"
sudo mount -o barrier /dev/mapper/"$map" "$mnt"
findmnt "$mnt"
for i in 1 2 3 4 5; do sudo mkdir "$mnt/n$i"; done
sudo python3 -Es - "$mnt" <<'PY'
import statistics, time, os, sys
with open(sys.argv[1]+"/probe", "wb", buffering=0) as f:
    times=[]
    for _ in range(200):
        f.write(bytes(4096))
        t=time.perf_counter_ns()
        os.fdatasync(f.fileno())
        times.append((time.perf_counter_ns()-t)/1e6)
print("fdatasync ms (slow) median",statistics.median(times),"p99", sorted(times)[197])
assert statistics.median(times) >= 3
PY
