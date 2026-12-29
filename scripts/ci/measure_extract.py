"""Stream the per-leg results and diagnostics. Preserve the histories in the Jepsen artifacts."""
import re
import sys

lines = ("OBSERVED ", "SLOT ", "AFFINITY ", "WINDOW ", "STALL ", "EXIT ", "ISOLATION ", "CELL ",
         "## TupleSky:", "## etcd ", "**Verdict", "**Throughput:", "**Barrier", "**Runner CPU",
         "::error::", "::warning::", "##[error]", "OSError:", "RuntimeError:", "AssertionError:",
         "PermissionError:", "Traceback ", "FileNotFoundError:", "ValueError:", "taskset:")
tables = re.compile(r"^\| (?:Operations \||Latency of .ok.|Count \| Reason|Run \| Threads|Pair \| Run|Voter \| Executed|\| CPU \(s\)|Run \| Build \| (?:.ok.|Voters. resident|Writes, arrival)|Node \| Executed \| Journal groups)")
table = False
for raw in sys.stdin:
    line = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", raw).rstrip()
    if not line.startswith("|"):
        table = False
        if line.startswith(lines):
            print(line)
    else:
        if tables.match(line):
            table = True
        if table and len(line) < 1500:
            print(line)
