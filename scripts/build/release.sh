#!/usr/bin/env bash
# Build what a release ships for this machine's architecture (task-d206).
#
#   scripts/build/release.sh OUT_DIR VERSION
#
# OUT_DIR gets tuplesky-VERSION-linux-ARCH.tar.gz with coordd, built with a
# profile of itself under load (pgo.sh), coordctl and the licences, and beside
# it the profile, with which pgo.sh makes the same coordd again. The packed
# coordd then serves a short load as five voters, and the build fails if one
# operation does.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

[ $# -eq 2 ] || { sed -n '2,11p' "${BASH_SOURCE[0]}" >&2; exit 2; }
mkdir -p "$1"
out=$(cd "$1" && pwd)
host=$(rustc -vV | sed -n 's/^host: //p')
case $host in
  x86_64-*) arch=amd64 ;;
  aarch64-*) arch=arm64 ;;
  *) echo "no release for $host" >&2; exit 2 ;;
esac
name=tuplesky-$2-linux-$arch
target=${CARGO_TARGET_DIR:-$PWD/target}
# What Ubuntu 22.04, Debian 12, RHEL 9 and Amazon Linux 2023 have, or more.
newest_glibc=2.34

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/$name"
scripts/build/pgo.sh "$work/pgo"
cargo build --locked --release -p coordctl
cp "$work/pgo/coordd" "$target/release/coordctl" "$work/$name/"
# Function names stay, for a panic's backtrace and a profiler.
strip --strip-debug "$work/$name"/coord*
for program in "$work/$name"/coord*; do
  needs=$(objdump -T "$program" | grep -o 'GLIBC_[0-9.]*' | sort -Vu | tail -n 1)
  echo "$(basename "$program"): $(stat -c %s "$program") bytes, needs $needs"
  if [ "$(printf '%s\n' "${needs#GLIBC_}" "$newest_glibc" | sort -V | tail -n 1)" != "$newest_glibc" ]; then
    echo "$(basename "$program") needs $needs, and a release may need $newest_glibc at most: build on an older system" >&2
    exit 1
  fi
done
cp LICENSE.md "$work/$name/"
cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" "$work/$name/RUST-LIBRARY.html"
scripts/build/notices.py "$host" coordd coordctl > "$work/$name/THIRD-PARTY.txt"

tar -C "$work" --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$(git log -1 --format=%ct)" -cf - "$name" \
  | gzip -n -9 > "$out/$name.tar.gz"
cp "$work/pgo/coordd.profdata" "$out/$name.profdata"

# What was packed, and not what it was packed from.
mkdir "$work/try"
tar -C "$work/try" -xzf "$out/$name.tar.gz"
"$work/try/$name/coordctl" --help > /dev/null
ln -s "$target"/release/{coord-harness,coord-wan-bench} "$work/try/$name/"
python3 scripts/bench/lab.py --out "$work/run" --state "$work/state" --rounds 1 --callers 30 --ops 5000 \
  --side "release=$work/try/$name"
python3 - "$work/run/readings.json" <<'PY'
import json, sys
failed = [r["not_completed"] for r in json.load(open(sys.argv[1]))["readings"]]
sys.exit(0 if failed == [0] else f"operations not completed, by round: {failed}")
PY
ls -l "$out"
