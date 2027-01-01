#!/usr/bin/env bash
# Make a release's container image from its archives (task-d206).
#
#   scripts/build/image.sh ARCHIVES_DIR VERSION COMMIT [BUILDX_ARGUMENT...]
#
# ARCHIVES_DIR holds release.sh's tuplesky-VERSION-linux-ARCH.tar.gz for each
# architecture that the image is for. The arguments say where it goes: --load,
# or --push with a --tag for each name.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

[ $# -ge 3 ] || { sed -n '2,9p' "${BASH_SOURCE[0]}" >&2; exit 2; }
archives=$(cd "$1" && pwd)
version=$2 commit=$3
shift 3

context=$(mktemp -d)
trap 'rm -rf "$context"' EXIT
mkdir "$context/state"
platforms=()
for arch in amd64 arm64; do
  archive=$archives/tuplesky-$version-linux-$arch.tar.gz
  [ -e "$archive" ] || continue
  mkdir -p "$context/$arch/"{bin,doc}
  tar -C "$context/$arch/bin" --strip-components=1 -xzf "$archive"
  mv "$context/$arch/bin/"{LICENSE.md,THIRD-PARTY.txt,RUST-LIBRARY.html} "$context/$arch/doc/"
  platforms+=("linux/$arch")
done
[ ${#platforms[@]} -gt 0 ] || { echo "no archive of $version in $archives" >&2; exit 1; }

label() { printf -- '--label=org.opencontainers.image.%s\n' "$1"; }
mapfile -t labels < <(
  label "title=TupleSky"
  label "source=https://github.com/${GITHUB_REPOSITORY:-tuplesky/tuplesky}"
  label "version=$version"
  label "revision=$commit"
  label "licenses=FSL-1.1-ALv2")
docker buildx build --platform "$(IFS=,; echo "${platforms[*]}")" --provenance=false "${labels[@]}" \
  --file image/Dockerfile "$@" "$context"
