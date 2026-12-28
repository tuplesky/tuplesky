"""Replay the same monotonic trace on one disposable device for a single workload."""
import json
from pathlib import Path
import subprocess
import sys
import time

# Window starts and lengths in ms, repeated on an absolute clock.
CYCLE = [(400, 93), (1100, 459), (2060, 93), (2790, 459), (3950, 93)]

def schedule(seconds):
    assert seconds > 0 and seconds % 5 == 0
    return [(t + offset, length) for t in range(0, seconds*1000, 5000) for offset, length in CYCLE]

def until(ns):
    remaining = ns - time.monotonic_ns()
    if remaining > 0:
        time.sleep(remaining/1e9)

def trace(marker, run, seconds):
    assert run.isdecimal() and Path('/dev/mapper/delay-' + run).exists()
    def dm(*args):
        subprocess.run(['dmsetup', *args, 'delay-' + run], check=True)
    # Jepsen writes its nanoTime immediately before dispatching the first history op.
    limit = time.monotonic()+180
    while time.monotonic() < limit:
        try:
            start = int(marker.read_text().strip())
            if abs(time.monotonic_ns()-start) < 300_000_000:
                break
        except (FileNotFoundError, ValueError):
            pass
        time.sleep(.005)
    else:
        raise RuntimeError("missing or late Jepsen start marker")
    actual = []
    for offset, duration in schedule(seconds):
        until(start + offset*1_000_000)
        begin = time.monotonic_ns()
        try:
            # Block new I/O on this job's private volume. Leave flushes and
            # write barriers enabled. Resume against the absolute deadline.
            dm('suspend', '--nolockfs')
            suspended = time.monotonic_ns()
            until(start + (offset+duration)*1_000_000)
        finally:
            dm('resume')
        end = time.monotonic_ns()
        actual.append([offset, duration, *[round((v-start)/1e6, 3) for v in (begin, suspended, end)]])
    print('STALL ' + json.dumps([marker.parent.name,actual],separators=(',',':')),flush=True)
    assert all(b < off + length and a >= off-1 and e >= off+length-1
               for off,length,a,b,e in actual), "missed a storage stall"

if __name__ == '__main__':
    trace(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]))
