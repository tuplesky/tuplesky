#!/usr/bin/env bash
# The Jepsen node containers' UDP counters and socket buffer limits, for
# the TupleSky job (TupleSky's QUIC is UDP):
#
#     scripts/ci/jepsen_udp.sh NODES-FILE WHEN STATE-FILE
#
# NODES-FILE names one container a line (docker/up.sh's nodes file). WHEN
# is start or anything else (after the runs). STATE-FILE keeps the start
# reading for the later one.
#
# Each container has its own network namespace, so its /proc/net/snmp
# (and /proc/net/snmp6) counts only its own UDP: a voter's peers and its
# clients, IPv4 and IPv6 summed. The namespace outlives a killed and
# restarted coordd, so a reading after the runs, less the one at start,
# covers every run in the job, the smoke write included. With etcd beside
# in the same job, etcd's traffic is TCP and doesn't count here.
#
# The counters that matter:
#
#   - RcvbufErrors: datagrams the kernel dropped because the socket's
#     receive buffer was full (SO_RCVBUF, capped by net.core.rmem_max).
#     QUIC sees them as loss.
#   - SndbufErrors: sends refused for a full send buffer.
#   - InErrors: every receive error, RcvbufErrors and checksum errors
#     included.
#   - MemErrors: drops for the protocol's memory limit (net.ipv4.udp_mem);
#     not every kernel has it.
#
# At start it writes each container's net.core buffer limits, with the
# runner's own, and keeps the counters in STATE-FILE. After the runs it
# writes each container's counters less the start reading (or as read, if
# there was none), and a warning annotation for each node that dropped any
# datagram at a full buffer or the memory limit. Report-only: it never
# fails the job.
set -uo pipefail

nodes=$1 when=$2 state=$3
summary() { if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then tee -a "$GITHUB_STEP_SUMMARY"; else cat; fi; }

COUNTERS=(InDatagrams OutDatagrams RcvbufErrors SndbufErrors InErrors NoPorts InCsumErrors MemErrors)
DROPS=(RcvbufErrors SndbufErrors MemErrors)
LIMITS=(rmem_default rmem_max wmem_default wmem_max)

# One container's UDP counters as "name value" lines, IPv4 and IPv6 summed.
# /proc/net/snmp has a "Udp:" header line, then a "Udp:" values line;
# /proc/net/snmp6 has one "Udp6Name value" line a counter.
read_udp() {
  docker exec "$1" sh -c 'cat /proc/net/snmp; cat /proc/net/snmp6 2>/dev/null; true' </dev/null 2>/dev/null |
    awk '$1 == "Udp:" {
           if (!seen) { for (i = 2; i <= NF; i++) name[i] = $i; seen = 1 }
           else { for (i = 2; i <= NF; i++) v[name[i]] += $i }
         }
         $1 ~ /^Udp6[A-Za-z]/ { v[substr($1, 5)] += $2 }
         END { for (n in v) print n, v[n] }'
}
limit_inside() { docker exec "$1" cat "/proc/sys/net/core/$2" </dev/null 2>/dev/null || echo '-'; }
limit_host() { cat "/proc/sys/net/core/$1" 2>/dev/null || echo '-'; }

if [ "$when" = start ]; then
  : > "$state"
  {
    echo "**The nodes' UDP buffer limits, $when** (\`net.core\` in each container's own network namespace, and the runner's own, in bytes; TupleSky's QUIC socket gets \`rmem_default\` and \`wmem_default\` unless it asks for more, and never more than \`rmem_max\` and \`wmem_max\`)"
    echo
    header="| Node |" rule="| --- |"
    for l in "${LIMITS[@]}"; do header+=" $l |"; rule+=" --- |"; done
    echo "$header"
    echo "$rule"
    while read -r node; do
      [ -n "$node" ] || continue
      row="| $node |"
      for l in "${LIMITS[@]}"; do row+=" $(limit_inside "$node" "$l") |"; done
      echo "$row"
      read_udp "$node" | sed "s/^/$node /" >> "$state"
    done < "$nodes"
    row="| runner |"
    for l in "${LIMITS[@]}"; do row+=" $(limit_host "$l") |"; done
    echo "$row"
    echo
  } | summary
  exit 0
fi

declare -A base
have_base=false
if [ -s "$state" ]; then
  have_base=true
  while read -r n k v; do base["$n $k"]=$v; done < "$state"
fi

# The table goes through a pipe (summary), so the warnings go through a file.
warnings=$(mktemp)
{
  if $have_base; then
    echo "**The nodes' UDP, $when** (each container's own \`/proc/net/snmp\` and \`snmp6\`, less the reading at start: every run in this job; RcvbufErrors are datagrams dropped at a full receive buffer, which QUIC sees as loss)"
  else
    echo "**The nodes' UDP, $when** (each container's own \`/proc/net/snmp\` and \`snmp6\`, as read: there was no reading at start; RcvbufErrors are datagrams dropped at a full receive buffer, which QUIC sees as loss)"
  fi
  echo
  header="| Node |" rule="| --- |"
  for c in "${COUNTERS[@]}"; do header+=" $c |"; rule+=" --- |"; done
  echo "$header"
  echo "$rule"
  while read -r node; do
    [ -n "$node" ] || continue
    reading=$(read_udp "$node")
    if [ -z "$reading" ]; then
      row="| $node | not readable |"
      for c in "${COUNTERS[@]:1}"; do row+=" - |"; done
      echo "$row"
      continue
    fi
    declare -A now=()
    while read -r k v; do now[$k]=$v; done <<< "$reading"
    row="| $node |"
    dropped=()
    for c in "${COUNTERS[@]}"; do
      if [ -z "${now[$c]:-}" ]; then row+=" - |"; continue; fi
      value=${now[$c]}
      if $have_base && [ -n "${base["$node $c"]:-}" ]; then value=$((value - base["$node $c"])); fi
      row+=" $value |"
      for d in "${DROPS[@]}"; do
        if [ "$c" = "$d" ] && [ "$value" -gt 0 ]; then dropped+=("$c $value"); fi
      done
    done
    unset now
    echo "$row"
    if [ ${#dropped[@]} -gt 0 ]; then
      echo "$node dropped UDP datagrams at a full buffer or the memory limit: $(IFS=,; echo "${dropped[*]}" | sed 's/,/, /g')" >> "$warnings"
    fi
  done < "$nodes"
  echo
} | summary
sed 's/^/::warning::/' "$warnings"
rm -f "$warnings"
exit 0
