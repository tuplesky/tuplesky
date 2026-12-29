#!/usr/bin/env bash
# Build coordd with a profile of itself under load (TIP-0001).
#
#   scripts/build/pgo.sh OUT_DIR [PROFILE]
#
# With no PROFILE: an instrumented coordd runs scripts/bench/lab.py's loads --
# puts, reads and contended transactions, five voters, with and without Tokio
# workers -- and what it counted is merged into OUT_DIR/coordd.profdata. Then
# coordd is built with that profile into OUT_DIR/coordd. With PROFILE, one made
# earlier by the same compiler from the same sources, only the last step runs;
# the same profile, compiler and sources give the same build.
#
# A profile chooses layout and inlining and never what the code does. The
# training load's numbers are not a reading: the counters cost half the speed.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

[ $# -ge 1 ] || { sed -n '2,15p' "${BASH_SOURCE[0]}" >&2; exit 2; }
mkdir -p "$1"
out=$(cd "$1" && pwd)
profile=${2:-}
host=$(rustc -vV | sed -n 's/^host: //p')
target=${CARGO_TARGET_DIR:-$PWD/target}
flags=${RUSTFLAGS:-}

if [ -z "$profile" ]; then
  rustup component add llvm-tools >/dev/null
  profdata=$(rustc --print sysroot)/lib/rustlib/$host/bin/llvm-profdata
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  mkdir "$work/bin" "$work/raw"
  # With --target the flags reach coordd and not the build scripts.
  RUSTFLAGS="$flags -Cprofile-generate=$work/raw" CARGO_TARGET_DIR=$target/pgo-train \
    cargo build --locked --release --target "$host" -p coordd
  CARGO_TARGET_DIR=$target cargo build --locked --release -p coord-harness -p coord-wan-bench
  cp "$target/pgo-train/$host/release/coordd" "$target"/release/{coord-harness,coord-wan-bench} "$work/bin/"
  # The counters are written at a normal exit, and coordd's end is SIGTERM's
  # default: the training runs exit on it instead.
  "${CC:-cc}" -shared -fPIC -O2 -pthread -o "$work/exit.so" scripts/build/pgo_exit.c
  # A file for each process. In one that all merge into, a voter stopped while
  # it writes loses what the others counted.
  export LLVM_PROFILE_FILE="$work/raw/%p-%m.profraw"
  train() {
    python3 scripts/bench/lab.py --out "$work/run" --state "$work/state" --rounds 1 \
      --side "coordd@LD_PRELOAD=$work/exit.so=$work/bin" \
      --side "coordd@LD_PRELOAD=$work/exit.so,runtime.worker_threads=0=$work/bin" "$@"
  }
  train --callers 60 --ops 8000 --mix put=100
  train --callers 30 --ops 10000
  train --callers 1 --ops 500
  unset LLVM_PROFILE_FILE
  # Fails only where no file is whole; it names the others.
  "$profdata" merge --failure-mode=all -o "$out/coordd.profdata" "$work"/raw/*.profraw
  profile=$out/coordd.profdata
fi

RUSTFLAGS="$flags -Cprofile-use=$(realpath "$profile")" CARGO_TARGET_DIR=$target/pgo \
  cargo build --locked --release --target "$host" -p coordd
cp "$target/pgo/$host/release/coordd" "$out/coordd"
ls -l "$out"
