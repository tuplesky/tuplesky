#!/usr/bin/env bash
# The real-host benchmark on its control host (docs/operations/aws-benchmark.md):
#
#     scripts/ci/bench_control.sh BENCH_DIR aws|docker
#
# BENCH_DIR holds what the workflow put there:
#
#   ws/tuplesky       this repository at the commit measured, with coordd,
#                     coord-harness, coord-jepsen, coord-jepsen-executed and
#                     coordctl built in ws/tuplesky/target/release
#   ws/jepsen         tuplesky/jepsen at the jepsen job's jepsen-ref
#   ws/etcd-test      jepsen-io/etcd at the jepsen job's ETCD_TEST_REF
#   temp/cluster      `nodes` (n1..nN, which this host resolves) and
#                     `id_ed25519`, root's key on every node: the cluster
#                     contract jepsen/tuplesky/docker/up.sh writes
#   inputs            the jepsen job's dispatch inputs, NAME=VALUE a line
#   bench.env         BENCH_SHAPE (lan, wan or docker), sourced
#   plan.json, state.json   bench_aws.py's, on AWS
#
# It reads the nodes (bench_hosts.py facts and rtt), samples their CPU for
# the whole time, runs the `jepsen` job's own steps from
# ws/tuplesky/.github/workflows/jepsen.yml with those inputs
# (workflow_steps.py), then writes the qualification manifest
# (bench_manifest.py) and packs BENCH_DIR/out into BENCH_DIR/results.tgz,
# with the stores the job's pack step made. `docker` is the dry run's
# rehearsal: the runner is the control host and the docker cluster its
# nodes. Exits with the steps' status, after writing BENCH_DIR/done.
set -uo pipefail

[ $# = 2 ] || { echo "usage: $0 BENCH_DIR aws|docker" >&2; exit 2; }
B=$(cd "$1" && pwd)
kind=$2
case $kind in aws|docker) ;; *) echo "not a cluster kind: $kind" >&2; exit 2 ;; esac
ws=$B/ws temp=$B/temp out=$B/out
ci=$ws/tuplesky/scripts/ci
cluster=$temp/cluster
mkdir -p "$out"
rm -f "$B/done"
# shellcheck disable=SC1091
[ -f "$B/bench.env" ] && . "$B/bench.env"

# Jepsen logs this host's local time, and the manifest reads it as UTC.
export TZ=UTC
# The jepsen job's Leiningen step names its JDK by the runner's variable;
# on the control host, Debian's.
export JAVA_HOME_21_X64=${JAVA_HOME_21_X64:-/usr/lib/jvm/java-21-openjdk-amd64}
summary=$out/summary.md
: > "$summary"

python3 "$ci/bench_hosts.py" facts --cluster "$cluster" --probe "$ci/disk_probe.py" --out "$out/facts.json" >/dev/null \
  || echo "::warning::the nodes' facts were not all read"
python3 "$ci/bench_hosts.py" rtt --cluster "$cluster" --out "$out/rtt.json" >/dev/null \
  || echo "::warning::the round trips were not measured"
# Across regions etcd is timed for the largest round trip between members,
# as jepsen_etcd.sh times it for a simulated WAN; nothing is shaped.
if [ "${BENCH_SHAPE:-}" = wan ]; then
  ETCD_RTT_MS=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["max_ms"])' "$out/rtt.json")
  export ETCD_RTT_MS
  echo "WAN: the largest round trip between nodes is $ETCD_RTT_MS ms"
fi

python3 "$ci/bench_hosts.py" sample --cluster "$cluster" --out-dir "$out/hosts-cpu" &
sampler=$!

inputs=()
while IFS= read -r line; do
  [ -n "$line" ] && inputs+=(--input "$line")
done < "$B/inputs"

steps=("Choose the scenario's settings")
# The runner's own UDP limits, which a docker cluster shares; a real host
# raised its own at boot (bench_host_init.sh).
if [ "$kind" = docker ]; then steps+=("Raise the UDP buffer limits"); fi
steps+=(
  "Prepare the etcd test beside TupleSky"
  "Install Leiningen and this repository's Jepsen"
  "Fetch the etcd test's dependencies"
  "Deploy a domain on it and put a write through every voter"
  "Run the Jepsen test"
  "Show every voter's execution order around a stop"
  "Fail on a divergence stop"
  "Pack the Jepsen store"
)
step_args=()
for s in "${steps[@]}"; do step_args+=(--step "$s"); done

# The sweep's own label for each run's store, and its baseline, so the
# manifest compares what the sweep's table compares (jepsen_sweep.py).
export JEPSEN_SWEEP_LABELS=$out/sweep-labels.json
rm -f "$JEPSEN_SWEEP_LABELS"

rc=0
python3 "$ci/workflow_steps.py" "$ws/tuplesky/.github/workflows/jepsen.yml" jepsen \
  --workspace "$ws" --temp "$temp" --summary "$summary" --env-out "$out/env.json" \
  ${inputs[@]+"${inputs[@]}"} "${step_args[@]}" || rc=$?

kill "$sampler" 2>/dev/null || true
wait "$sampler" 2>/dev/null || true

manifest=(--workspace "$ws" --env "$out/env.json" --out "$out/manifest.json"
  --facts "$out/facts.json" --rtt "$out/rtt.json" --hosts-cpu "$out/hosts-cpu" --cluster "$kind"
  --labels "$JEPSEN_SWEEP_LABELS")
[ -f "$B/plan.json" ] && manifest+=(--plan "$B/plan.json")
[ -f "$B/state.json" ] && manifest+=(--state "$B/state.json")
GITHUB_STEP_SUMMARY=$summary python3 "$ci/bench_manifest.py" "${manifest[@]}" >/dev/null \
  || { echo "::error::the qualification manifest was not written"; [ "$rc" != 0 ] || rc=1; }

cp "$temp"/jepsen-store*.tgz "$out"/ 2>/dev/null || true
echo "$rc" > "$out/exit"
tar czf "$B/results.tgz" -C "$B" out
echo "$rc" > "$B/done"
exit "$rc"
