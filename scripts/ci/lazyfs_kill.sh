#!/usr/bin/env bash
# task-j05 step 6, the power-loss variant: coordd's voters killed
# mid-write, each voter on its own LazyFS mount, whose unsynced writes are
# dropped after every kill (bins/coordd/tests/cli.rs,
# voters_killed_mid_write_on_lazyfs_keep_every_answer_under_*).
#
# Builds LazyFS (github.com/dsrhaslab/lazyfs) at a pinned commit, with a patch
# that lets a process bind a socket on it: coordd's admin socket, through which
# the test activates features, is beside its state. Mounts
# three instances, keeps a reader on each one's completion FIFO, and runs
# the two ignored tests against them. Needs FUSE 3 and sudo for apt and
# /etc/fuse.conf (a GitHub runner has both).
#
# Usage: scripts/ci/lazyfs_kill.sh
#   KILL_SEED, KILL_ROUNDS pass through to the tests.
set -euo pipefail

LAZYFS_REPO=https://github.com/dsrhaslab/lazyfs
LAZYFS_COMMIT=3edad01aa936b81fed9bd64e47e725fc5ef6c977

repo=$(cd "$(dirname "$0")/../.." && pwd)
# A directory of this invocation's own: another run on the same machine
# keeps its mounts and backing files.
# Its path is resolved (pwd -P) and kept free of the characters the
# kernel's mount table escapes, so the table can be read for it below.
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/lazyfs-kill.XXXXXX")
work=$(cd "$work" && pwd -P)
case $work in
  *[[:space:]\\]*)
    echo "refusing a work directory the mount table would escape: $work" >&2
    rmdir "$work"
    exit 1
    ;;
esac
root=$work/mounts
mkdir -p "$root"

# From here on, whatever ends the run, its directory goes with it: the
# logs are printed, this run's processes stopped and reaped, its mounts
# taken down, and only then the directory removed. A mount that will not
# come down keeps the directory, and its path is said.
pids=()
cleanup() {
  local status=$?
  for n in 1 2 3; do
    if [ -f "$work/lazyfs-n$n.log" ]; then
      echo "--- LazyFS n$n log (tail) ---"
      tail -n 20 "$work/lazyfs-n$n.log" || true
    fi
  done
  for n in 1 2 3; do
    fusermount3 -u "$root/n$n" 2>/dev/null || true
  done
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  # Whether a mount remains is read from the kernel's mount table, not
  # from stat: a FUSE mount whose daemon is gone answers stat with
  # ENOTCONN, which `mountpoint` reports as not mounted. Any mount at or
  # under the run's directory keeps it, and so does a table that cannot
  # be read.
  local mounted=0 left
  if left=$(awk -v w="$work" '$5 == w || index($5, w "/") == 1 { print $5 }' /proc/self/mountinfo); then
    if [ -n "$left" ]; then
      echo "still mounted:" >&2
      echo "$left" >&2
      mounted=1
    fi
  else
    echo "could not read the mount table" >&2
    mounted=1
  fi
  if [ "$mounted" -eq 0 ]; then
    rm -rf "$work"
  else
    echo "kept $work: a mount under it did not come down" >&2
  fi
  exit "$status"
}
trap cleanup EXIT

"$repo/scripts/ci/apt_install.sh" fuse3 libfuse3-dev cmake g++ pkg-config

git clone --quiet "$LAZYFS_REPO" "$work/src"
git -C "$work/src" checkout --quiet "$LAZYFS_COMMIT"
git -C "$work/src" apply "$repo/scripts/ci/lazyfs-sockets.patch"
(cd "$work/src/libs/libpcache" && ./build.sh)
(cd "$work/src/lazyfs" && ./build.sh)
lazyfs=$work/src/lazyfs/build/lazyfs
[ -x "$lazyfs" ] || { echo "no LazyFS binary at $lazyfs" >&2; exit 1; }

grep -q '^user_allow_other' /etc/fuse.conf 2>/dev/null ||
  echo user_allow_other | sudo tee -a /etc/fuse.conf >/dev/null

for n in 1 2 3; do
  mkdir -p "$root/n$n" "$work/backing$n"
  mkfifo "$root/n$n.fifo" "$root/n$n.done"
  # LazyFS opens its completion FIFO for writing before it reads any
  # command, and a reader that went away would leave it writing to a
  # closed pipe: one reader per mount, for the whole run.
  cat "$root/n$n.done" >"$root/n$n.done.log" &
  pids+=($!)
  cat >"$work/n$n.toml" <<TOML
[faults]
fifo_path="$root/n$n.fifo"
fifo_path_completed="$root/n$n.done"
[cache]
apply_eviction=false
[cache.simple]
custom_size="1gb"
blocks_per_page=1
[filesystem]
log_all_operations=false
logfile="$work/lazyfs-n$n.log"
TOML
  "$lazyfs" "$root/n$n" --config-path "$work/n$n.toml" \
    -o allow_other -o modules=subdir -o "subdir=$work/backing$n" -f \
    >"$work/lazyfs-n$n.out" 2>&1 &
  pids+=($!)
done

for n in 1 2 3; do
  for _ in $(seq 1 100); do
    mountpoint -q "$root/n$n" && break
    sleep 0.1
  done
  mountpoint -q "$root/n$n" || {
    echo "LazyFS n$n did not mount" >&2
    cat "$work/lazyfs-n$n.out" >&2
    exit 1
  }
done
echo "three LazyFS mounts under $root"

cd "$repo"
# Both profiles must run and pass, with rows in the journals and with facts: a
# filter that matched fewer, or none, would let the job pass on what is left.
# The filter's inventory must be exactly these tests, and the run must pass
# them all. (With --nocapture
# each test's own output splits its "test ... ok" line, so the count is
# read from the summary.)
filter=voters_killed_mid_write_on_lazyfs
expected=(
  voters_killed_mid_write_on_lazyfs_keep_every_answer_by_facts_under_replay
  voters_killed_mid_write_on_lazyfs_keep_every_answer_by_facts_under_strict
  voters_killed_mid_write_on_lazyfs_keep_every_answer_under_replay
  voters_killed_mid_write_on_lazyfs_keep_every_answer_under_strict
)
listed=$(cargo test --locked -q -p coordd --test cli "$filter" -- --ignored --list 2>/dev/null |
  sed -n 's/: test$//p' | sort)
if [ "$listed" != "$(printf '%s\n' "${expected[@]}")" ]; then
  echo "the filter selects, among ignored tests:" >&2
  echo "${listed:-(none)}" >&2
  echo "expected exactly: ${expected[*]}" >&2
  exit 1
fi
log=$work/tests.log
status=0
COORDD_TEST_LAZYFS=$root cargo test --locked -p coordd --test cli \
  "$filter" -- --ignored --test-threads=1 --nocapture \
  2>&1 | tee "$log" || status=$?
[ "$status" -eq 0 ] || exit "$status"
grep -q "^test result: ok\. ${#expected[@]} passed; 0 failed" "$log" || {
  echo "the run did not pass each profile's tests" >&2
  exit 1
}
echo "both profiles passed on LazyFS, by rows and by facts"
