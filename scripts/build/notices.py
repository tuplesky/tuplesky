#!/usr/bin/env python3
"""The licences of what is linked into a release's programs (task-d206).

    scripts/build/notices.py TARGET PACKAGE... > THIRD-PARTY.txt

Lists every third-party crate that PACKAGE needs at run time on TARGET, with
its licence and its source, and then each licence text that those crates carry,
once, with the crates that it is from. A crate without a text of its own is
named with its licence; the run fails if that licence's text is nowhere else.
"""
import hashlib
import json
import pathlib
import re
import subprocess
import sys

TEXT = re.compile(r"^(licen[cs]e|copying|notice|copyright|unlicense)", re.I)
SOURCE = {".rs", ".c", ".h", ".py", ".go", ".sh", ".toml"}


def linked(metadata, roots):
    """The third-party packages that `roots` link: their normal dependencies,
    and those packages' own. A build script's are left out."""
    packages = {p["id"]: p for p in metadata["packages"]}
    needs = {n["id"]: [d["pkg"] for d in n["deps"] if any(k["kind"] is None for k in d["dep_kinds"])]
             for n in metadata["resolve"]["nodes"]}
    members = {packages[i]["name"]: i for i in metadata["workspace_members"]}
    todo, seen = [members[r] for r in roots], set()
    while todo:
        if (i := todo.pop()) not in seen:
            seen.add(i)
            todo += needs[i]
    return sorted((packages[i] for i in seen if packages[i]["source"]), key=lambda p: (p["name"], p["version"]))


def texts(package):
    """The licence texts in a package, those of the C code that it brings too."""
    root = pathlib.Path(package["manifest_path"]).parent
    for path in sorted(root.rglob("*")):
        if TEXT.match(path.name) and path.suffix.lower() not in SOURCE and path.is_file():
            if text := path.read_text(errors="replace").strip():
                yield text


def notices(packages):
    out = ["Third-party code in this release's programs, with its licences.", ""]
    found, bare = {}, []
    for p in packages:
        name = f"{p['name']} {p['version']}"
        where = p["repository"] or f"https://crates.io/crates/{p['name']}/{p['version']}"
        out.append(f"{name}: {p['license'] or 'see its text'}, {where}")
        own = list(texts(p))
        for text in own:
            # Copies differ in line ends and indentation.
            key = hashlib.sha256(" ".join(text.split()).encode()).digest()
            found.setdefault(key, (text, []))[1].append(name)
        if not own:
            bare.append(p)
    every = "\n".join(text for text, _ in found.values())
    for p in bare:
        # Both texts name themselves so.
        if not ("Apache-2.0" in (p["license"] or "") and re.search(r"Apache License\s+Version 2\.0", every)):
            raise SystemExit(f"{p['name']} {p['version']} ({p['license']}) has no licence text")
    for text, names in found.values():
        out += ["", "=" * 78, *(f"  {n}" for n in dict.fromkeys(names)), "-" * 78, text]
    return "\n".join(out) + "\n"


def main():
    target, *roots = sys.argv[1:]
    metadata = json.loads(subprocess.run(
        ["cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", target],
        check=True, stdout=subprocess.PIPE).stdout)
    sys.stdout.write(notices(linked(metadata, roots)))


if __name__ == "__main__":
    main()
