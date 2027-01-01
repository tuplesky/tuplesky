#!/usr/bin/env python3
"""The text of a GitHub release: what docs/operations/release-notes.md says
that it did not say at the release before (task-d206).

    scripts/build/release_notes.py COMMIT TAG

GitHub takes 125,000 characters at most. The release is the last of a run's
jobs, so the first runs this too, and a text that is too long ends the run
before anything is public.
"""
import os
import re
import subprocess
import sys

NOTES = "docs/operations/release-notes.md"
# Leaves room for the line that names the image.
LIMIT = 124_000


def entries(text):
    """The text before the first entry, and each entry by its heading."""
    first, *rest = re.split(r"(?m)^(?=## )", text)
    return first, {e.split("\n", 1)[0]: e for e in rest}


def since(new, old):
    """`new` without the entries that `old` has under the same heading."""
    first, now = entries(new)
    _, before = entries(old)
    return first + "".join(e for heading, e in now.items() if heading not in before)


def absolute(text, base):
    """A release's page is not beside the files that the notes link to."""
    return re.sub(r"\]\((?!https?:|#)", f"]({base}", text)


def git(*args):
    out = subprocess.run(["git", *args], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    return out.stdout if out.returncode == 0 else ""


def main():
    commit, tag = sys.argv[1:]
    text = git("show", f"{commit}:{NOTES}")
    last = git("describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", "--exclude", tag, commit).strip()
    if last:
        text = since(text, git("show", f"{last}:{NOTES}"))
    repository = os.environ.get("GITHUB_REPOSITORY", "tuplesky/tuplesky")
    text = absolute(text, f"https://github.com/{repository}/blob/{tag}/docs/operations/")
    if len(text) > LIMIT:
        raise SystemExit(f"the release's text has {len(text)} characters, and {LIMIT} are the most: shorten what "
                         f"{NOTES} says that is new since {last or 'the start'}")
    sys.stdout.write(text or f"TupleSky {tag}.\n")
    print(f"{len(text)} characters, new since {last or 'the start'}", file=sys.stderr)


if __name__ == "__main__":
    main()
