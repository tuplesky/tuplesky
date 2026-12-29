#!/usr/bin/env bash
# Run a Jepsen test under a time bound, and say where it hung if it hits it.
#
#     scripts/ci/jepsen_bounded.sh SECONDS NODES_FILE -- lein run test ...
#
# The command runs under `timeout -k 60 SECONDS`. A minute before the bound,
# a watchdog prints every JVM's threads (`jcmd Thread.print`) and each
# node's processes, with their state and wait channel, into a folded log
# group. Jepsen's store is not always reachable from where the log is read,
# and a hung nemesis or client shows in the dump as the thread still waiting,
# with the node-side command it waits on. Exits with the command's status
# (124 when the bound was hit).
#
# With JEPSEN_CPU_SAMPLES set to a path (ending .csv), cpu_sampler.py writes
# where the runner's CPU goes, once a second, to it while the command runs,
# and each coordd's domain loop and tokio workers to the same path with
# -threads before the .csv, for the summary's Runner CPU and leader's loop
# tables, and each coordd's resident set and its high-water mark with
# -memory before the .csv, and each coordd's threads' CPU, run queue and
# timeslices by kind with -wakeups before the .csv, and the node each coordd
# runs on with -nodes before the .csv. With JEPSEN_LEADER_PROFILE set to a path, leader_profile.py
# profiles the TupleSky leader's domain thread with perf once the workload
# is under way, into it, with call graphs by frame pointer when
# JEPSEN_LEADER_CALLGRAPH is set.
set -u

if [ $# -lt 4 ] || [ "$3" != "--" ]; then
  echo "usage: $0 SECONDS NODES_FILE -- COMMAND..." >&2
  exit 2
fi
bound=$1
nodes_file=$2
shift 3

dump() {
  echo "::group::Still running $((bound - 60)) s in: threads and node processes"
  jcmd="${JAVA_HOME:+$JAVA_HOME/bin/}jcmd"
  for pid in $(pgrep -x java); do
    echo "--- jcmd $pid Thread.print"
    "$jcmd" "$pid" Thread.print 2>&1 || true
  done
  while read -r node; do
    [ -n "$node" ] || continue
    echo "--- $node: ps"
    docker exec "$node" ps -eo pid,ppid,stat,wchan:32,etime,args 2>&1 || true
  done < "$nodes_file"
  echo "::endgroup::"
}

# The watchdog's own stderr is dropped, so killing its sleep at the end is
# not reported as "Terminated"; the dump sends everything to stdout.
(exec 2>/dev/null; sleep $((bound - 60)) && dump) &
watchdog=$!

sampler=
if [ -n "${JEPSEN_CPU_SAMPLES:-}" ]; then
  python3 "$(dirname "$0")/cpu_sampler.py" --out "$JEPSEN_CPU_SAMPLES" \
    --threads "${JEPSEN_CPU_SAMPLES%.csv}-threads.csv" \
    --memory "${JEPSEN_CPU_SAMPLES%.csv}-memory.csv" \
    --wakeups "${JEPSEN_CPU_SAMPLES%.csv}-wakeups.csv" \
    --nodes "${JEPSEN_CPU_SAMPLES%.csv}-nodes.csv" \
    --procs "${JEPSEN_CPU_SAMPLES%.csv}-procs.csv" &
  sampler=$!
fi

profiler=
if [ -n "${JEPSEN_LEADER_PROFILE:-}" ]; then
  # With call graphs, every loop is also sampled through the whole test at
  # 49 Hz (--loops-hz), so a stall too short for the watch is still seen.
  callgraph=(); if [ -n "${JEPSEN_LEADER_CALLGRAPH:-}" ]; then callgraph=(--call-graph --loops-hz 49); fi
  python3 "$(dirname "$0")/leader_profile.py" --out "$JEPSEN_LEADER_PROFILE" --watch-pegged 6 ${callgraph[@]+"${callgraph[@]}"} &
  profiler=$!
fi

# With JEPSEN_SERVER_PROFILE (counts or call-graph) and JEPSEN_CPU_SAMPLES,
# server_profile.py counts the servers' system calls, context switches and
# the containers' packets over a window of the workload, into the samples'
# path with -servers.txt for .csv, and with call-graph profiles etcd's
# leader and a follower by call graph beside it.
servers=
if [ -n "${JEPSEN_SERVER_PROFILE:-}" ] && [ -n "${JEPSEN_CPU_SAMPLES:-}" ]; then
  graph=(); if [ "$JEPSEN_SERVER_PROFILE" = call-graph ]; then graph=(--call-graph); fi
  python3 "$(dirname "$0")/server_profile.py" --out "${JEPSEN_CPU_SAMPLES%.csv}-servers.txt" ${graph[@]+"${graph[@]}"} &
  servers=$!
fi

rc=0
stall_pid=""
export JEPSEN_CLOCK_MARKER="${JEPSEN_CPU_SAMPLES}.start"
test ! -e "$JEPSEN_CLOCK_MARKER" || exit 1
if [ "$CELL" = stall ] || [ "$CELL" = long ]; then
  sudo python3 -Es "$(dirname "$0")/stall_trace.py" "$JEPSEN_CLOCK_MARKER" "$GITHUB_RUN_ID" "$TIME_LIMIT" "$RUNNER_TEMP/pause.so" "$CELL" &
  stall_pid=$!
fi
python3 "$(dirname "$0")/isolated_cpu.py" "$JEPSEN_CLOCK_MARKER" "$TIME_LIMIT" "$SIDE" &
observer=$!
# Task affinity is inherited by Leiningen, its JVM and the client subprocesses.
# Docker's node processes are launched separately in the server cpuset.
timeout -k 60 "$bound" taskset -c "$LOAD_CPUS" "$@" >"${JEPSEN_CPU_SAMPLES%/*}/launcher.out" 2>&1 || rc=$?
echo "EXIT $SIDE $rc"
if [ "$rc" != 0 ]; then tail -30 "${JEPSEN_CPU_SAMPLES%/*}/launcher.out"; fi
wait "$observer" || { echo "::error::isolation audit failed"; rc=1; }
if [ -n "$stall_pid" ]; then
  wait "$stall_pid" || { echo "::error::storage replay failed"; rc=1; }
fi

if [ -n "$servers" ]; then
  kill "$servers" 2>/dev/null || true
  wait "$servers" 2>/dev/null || true
fi

if [ -n "$profiler" ]; then
  kill "$profiler" 2>/dev/null || true
  wait "$profiler" 2>/dev/null || true
fi

if [ -n "$sampler" ]; then
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
fi

pkill -P "$watchdog" 2>/dev/null || true
kill "$watchdog" 2>/dev/null || true
wait "$watchdog" 2>/dev/null || true
exit "$rc"
