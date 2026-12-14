#!/usr/bin/env python3
"""The disk-full cell's own check of one run's store (--fill-disk):
python3 jepsen_disk_check.py STORE.

A run proves the cell only if its fill exhausted the filesystem and its
cleanup restarted the voter, and if it kept a barrier.txt, so the job's
caught-up check holds the restarted voter with the others (a missing
barrier.txt is otherwise only warned). From the nemesis's completions in
jepsen.log (jepsen.tuplesky.disk): a `:fill-disk` with `:free-after 0`
and no `:refused`, then a `:clear-disk` naming the node. Prints each
failure as ::error:: and exits 1; a voter still running at the cleanup
(the full disk never stopped it within the hold) is a ::warning:: only.
"""

import os
import re
import sys

# A nemesis completion as jepsen.print logs it: `:nemesis	:info	:F	VALUE`.
COMPLETION = re.compile(r":nemesis\t:info\t(:fill-disk|:clear-disk)\t(\{.*\})\s*$")


def check(store: str, label: str = "run") -> tuple[list[str], list[str]]:
    """The errors and the warnings for the run whose store is `store`."""
    errors, warnings = [], []
    done = {}
    try:
        with open(os.path.join(store, "jepsen.log"), errors="replace") as f:
            for line in f:
                if m := COMPLETION.search(line):
                    done[m.group(1)] = m.group(2)
    except FileNotFoundError:
        return [f"{label}: no jepsen.log, so nothing shows the disk-full cell's fill or cleanup"], []
    fill, clear = done.get(":fill-disk"), done.get(":clear-disk")
    if fill is None:
        errors.append(f"{label}: the disk-full cell's fill never completed in jepsen.log")
    elif ":refused" in fill:
        errors.append(f"{label}: the disk-full cell's fill was refused: {fill}")
    elif not re.search(r":free-after 0[,}]", fill):
        errors.append(f"{label}: the disk-full cell's fill left the filesystem with space free, so no write "
                      f"had to fail: {fill}")
    if clear is None or ":node" not in clear:
        errors.append(f"{label}: a disk-full cell's run shows no cleanup and restart in jepsen.log")
    elif ":exited false" in clear:
        warnings.append(f"{label}: the filled voter's coordd was still running at the cleanup; the full disk "
                        f"did not stop it within the hold: {clear}")
    if not os.path.isfile(os.path.join(store, "barrier.txt")):
        errors.append(f"{label}: a disk-full cell's run wrote no barrier.txt, so nothing shows the restarted "
                      f"voter caught up")
    return errors, warnings


def main(argv: list[str]) -> int:
    if len(argv) not in (2, 3):
        print("usage: jepsen_disk_check.py STORE [LABEL]", file=sys.stderr)
        return 2
    errors, warnings = check(argv[1], argv[2] if len(argv) == 3 else "run")
    for w in warnings:
        print(f"::warning::{w}")
    for e in errors:
        print(f"::error::{e}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
