"""Print only the summary tables and the trace, without logs from clients."""
import re
import sys

table=False
for raw in sys.stdin:
    line=re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", raw).rstrip().split(" ",1)[-1]
    if line.startswith(('STALL ', 'Loop direct I/O enabled', 'CELL ', 'SLOT ', 'PIN ', 'CPU model:', 'Filesystem under','fdatasync ', 'Write barriers are on',
                        'n1 mounted','n5 mounted','## TupleSky', '## etcd ', '**Verdict', '**Throughput','**Barrier','**Runner CPU',
                        '::error::', '##[error]', 'OSError:', 'RuntimeError:', 'AssertionError:', 'PermissionError:')):
        print(line)
        table=False
    if re.match(r"^\| (Operations \||Latency of .ok.|Count \| Reason|Run \| Threads|Pair \| Run|Voter \| Executed|Run \| Build \| (?:.ok.|Voters. resident|Leader.s fast share|Writes, arrival)|Build, ratio to etcd|Node \| (?:Published|Held commits|Executed \| Journal groups)| \| CPU \(s\))",line):
        table=True
    elif not line.startswith('|') or re.match(r'^\| (?:Run |Pair |Node |Stage |Build |CPU |Mean |Voter |Nodes |Step )',line):
        table=False
    if table and len(line)<2000:
        print(line)
