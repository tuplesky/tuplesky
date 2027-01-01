# Releases: what they ship, and how to make one

## What a release ships

For Linux on x86_64 (`amd64`) and aarch64 (`arm64`):

| File | What it holds |
|---|---|
| `tuplesky-TAG-linux-ARCH.tar.gz` | `coordd`, `coordctl`, the licence, and the licences of what is linked into them |
| `tuplesky-TAG-linux-ARCH.profdata` | The profile that `coordd` was built with |
| `SHA256SUMS` | The digest of each of them |
| `ghcr.io/tuplesky/tuplesky:TAG` | A container image of the same programs, for both architectures. The release's notes have its digest |

- **`coordd` is built with a profile of itself under load** (`scripts/build/pgo.sh`).
  That is the build that was measured against etcd
  ([etcd-lab.md](etcd-lab.md)). `cargo build --release` gives a slower one.
- **What they need:** glibc 2.34 or newer, as in Ubuntu 22.04, Debian 12, RHEL 9 and
  Amazon Linux 2023. The release build fails if a program needs more.
- **The profile changes the order and the inlining of code,** and not what it does. Each
  architecture's packed `coordd` has served a short load as five voters before it is shipped.

## Using the archive

```bash
tag=vX.Y.Z arch=amd64
base=https://github.com/tuplesky/tuplesky/releases/download/$tag
curl -fsSLO "$base/tuplesky-$tag-linux-$arch.tar.gz"
curl -fsSL "$base/SHA256SUMS" | sha256sum --check --ignore-missing
tar -xzf "tuplesky-$tag-linux-$arch.tar.gz"
```

## Using the image

It has glibc, libgcc, the CA certificates and the two programs, 21 MB to download. There is no
shell in it, and it runs as user 65532. `coordd` is its entry point:

```bash
docker run --network host \
  --volume /etc/tuplesky:/etc/tuplesky:ro --volume tuplesky:/var/lib/tuplesky \
  ghcr.io/tuplesky/tuplesky:vX.Y.Z --config /etc/tuplesky/coordd.toml
```

A new node needs the same once with `init` at the end.

- **State:** `/var/lib/tuplesky` is the working directory, which a relative
  `state_directory` is under. A new named volume there belongs to the image's user. A
  directory of the host has to be given to it: `chown 65532:65532`.
- **Credentials:** user 65532 has to be able to read the node's key.
- **Network:** voters speak QUIC. The host's network spares them the address translation of
  each packet, and `net.core.rmem_max` and `net.core.wmem_max` are set on the host.
- **Stopping it** kills `coordd` at once, as SIGTERM does outside a container. The voter
  recovers at its next start, as after a crash.
- **`coordctl`:** `docker exec NAME /usr/local/bin/coordctl feature --socket SOCKET status`.

## Making a release

The `release` workflow does all of it, from the Actions tab or through the API
(`.github/workflows/release.yml` has the command and the rules for tags).

1. **Try it.** With `dry_run` and `release: draft` it checks the tag, builds and tries
   everything, and publishes nothing. It takes a commit of any branch, so a change to the
   build can be tried before it is merged. About a quarter of an hour.
2. **Make it.** The same without `dry_run`. The jobs go from what can be done again to what
   can't: the builds, the image, the tag, the release. If one fails, "Re-run failed jobs"
   goes on from there.
3. **Publish it.** Its text is the entries of the [release notes](release-notes.md) that the
   release before did not have. The first job stops if they are more than GitHub takes, before
   anything is built. A `draft` is for you to read and publish. Its image and its tag are public
   by then. `latest` is moved only by a release that is published at once and is no preview.

**Once, after the first image:** GitHub makes a new package private. Make it public in the
organization's package settings.

To make a release's `coordd` again from its commit, with the same compiler and on the same
system (Ubuntu 22.04):

```bash
scripts/build/pgo.sh OUT tuplesky-vX.Y.Z-linux-amd64.profdata
```

The one in the archive has its debug information stripped (`strip --strip-debug`).
