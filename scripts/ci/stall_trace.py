"""Replay the same monotonic trace on one disposable device for a single workload."""
import json
import os
import ctypes
from pathlib import Path
import subprocess
import sys
import time

# Window starts and lengths in ms, repeated on an absolute clock.
CYCLE = [(400, 93), (1100, 459), (2060, 93), (2790, 459), (3950, 93)]

SEVERE = [(200,459), (800,459), (1400,459), (2000,459), (2500,93),
          (2700,459), (3300,459), (3900,459), (4480,93)]

def schedule(seconds, cell):
    assert cell in ('stall', 'severe')
    cycle = CYCLE if cell == 'stall' else SEVERE
    assert seconds > 0 and seconds % 5 == 0
    return [(t + offset, length) for t in range(0, seconds*1000, 5000) for offset, length in cycle]

def until(ns):
    remaining = ns - time.monotonic_ns()
    if remaining > 0:
        time.sleep(remaining/1e9)

def trace(marker, run, seconds, lib, cell):
    assert run.isdecimal() and Path('/dev/mapper/delay-' + run).exists()
    ctrl = os.open("/dev/mapper/control", os.O_RDWR)
    pause = ctypes.CDLL(lib).set_pause
    pause.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int]
    pause.restype = ctypes.c_int
    raw = run.encode('ascii')
    os.nice(-10)
    def dm(on):
        err = pause(ctrl, raw, int(on))
        if err:
            if not on:
                subprocess.run(['dmsetup', 'resume', 'delay-' + run], check=True)
            raise OSError(err, os.strerror(err))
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
    for offset, duration in schedule(seconds, cell):
        until(start + offset*1_000_000)
        begin = time.monotonic_ns()
        try:
            # Block new I/O on this job's private volume. Leave flushes and
            # write barriers enabled. Resume against the absolute deadline.
            dm(True)
            suspended = time.monotonic_ns()
            until(start + (offset+duration)*1_000_000)
        finally:
            dm(False)
        end = time.monotonic_ns()
        actual.append([offset, duration, *[round((v-start)/1e6, 3) for v in (begin, suspended, end)]])
    print('STALL ' + json.dumps([marker.parent.name,actual],separators=(',',':')),flush=True)
    assert all(b < off + length and off-1 <= a <= off+10 and off+length-1 <= e <= off+length+10
               for off,length,a,b,e in actual), "missed a storage stall"

if __name__ == '__main__':
    trace(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5])
