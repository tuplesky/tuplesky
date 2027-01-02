#!/usr/bin/env python3
"""The text of a GitHub release: what docs/operations/release-notes.md says
that it did not say at the release before (task-d205).

    scripts/build/release_notes.py COMMIT TAG

The release before is, for a preview such as v1.0.0-rc.2, the last of any kind.
For v1.0.0 it is the last one that was no preview. GitHub takes 125,000
characters at most, so of a longer text the newest entries stay, with a link
to the others.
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


def fitting(text, more):
    """The entries from the first on that fit, and `more` if that isn't all."""
    if len(text) <= LIMIT:
        return text
    out, rest = entries(text)
    for entry in rest.values():
        if len(out) + len(entry) + len(more) > LIMIT:
            break
        out += entry
    return out + more


def absolute(text, base):
    """A release's page is not beside the files that the notes link to."""
    return re.sub(r"\]\((?!https?:|#)", f"]({base}", text)


def git(*args):
    out = subprocess.run(["git", *args], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    return out.stdout if out.returncode == 0 else ""


def main():
    commit, tag = sys.argv[1:]
    text = git("show", f"{commit}:{NOTES}")
    previews = [] if "-" in tag else ["--exclude", "*-*"]
    last = git("describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", "--exclude", tag, *previews, commit).strip()
    if last:
        text = since(text, git("show", f"{last}:{NOTES}"))
    repository = os.environ.get("GITHUB_REPOSITORY", "tuplesky/tuplesky")
    base = f"https://github.com/{repository}/blob/{tag}"
    more = f"The older entries are in the [release notes]({base}/{NOTES}).\n"
    text = fitting(absolute(text, f"{base}/docs/operations/"), more)
    sys.stdout.write(text or f"TupleSky {tag}.\n")
    print(f"{len(text)} characters, new since {last or 'the start'}", file=sys.stderr)


if __name__ == "__main__":
    main()
