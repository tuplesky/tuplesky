#!/usr/bin/env python3
"""Check the Verus proofs (proofs/README.md, task-d137).

In order, stopping at nothing and failing if anything failed:

* ``trust``: everything the proofs take on trust, in the sources, is what
  ``proofs/trust.toml`` lists, entry for entry: the text of a public
  function's preconditions, and the digest of the code that holds
  assumptions, so changing one already listed shows too. Verus runs with
  ``--no-cheating``, which refuses an assumption outside an item marked
  ``verus::trusted``; those items are listed here too.
* ``format``: ``verusfmt`` leaves every file with a ``verus!`` region as it
  is (rustfmt leaves those regions alone).
* ``verify``: Verus proves every crate that ``proofs/proofs.toml`` names.
* ``mutants``: each change that ``proofs/proofs.toml`` lists, made to a copy
  of the crate, makes Verus reject the functions the entry names.

``--seeds N`` proves each crate N more times, each with its own Z3 seed, and
``measure`` prints the proof and code lines and the solver's time.

The tools come from tools/manifest.toml (``install_tools.py --proofs``), with
the Rust toolchain its ``verus`` entry names installed by rustup.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
STEPS = ("trust", "format", "verify", "mutants")

# Reading the sources.

LITERALS = re.compile(
    r"""//[^\n]*|/\*|b?r(?P<hashes>\#*)"|b?"(?:\\.|[^"\\])*"|b?'(?:\\.[^'\n]*|[^\\'\n])'""", re.S
)


def code_only(text: str, literals: bool = False) -> str:
    """``text`` with comments and literals (or comments alone, with
    ``literals``) blanked, every line and column kept."""
    out, i = [], 0
    while match := LITERALS.search(text, i):
        out.append(text[i:match.start()])
        end = match.end()
        if match.group() == "/*":
            depth = 1
            while depth:
                step = re.compile(r"/\*|\*/").search(text, end)
                if step is None:
                    end = len(text)
                    break
                depth += 1 if step.group() == "/*" else -1
                end = step.end()
        elif match.group("hashes") is not None:
            close = text.find('"' + match.group("hashes"), end)
            end = len(text) if close < 0 else close + 1 + len(match.group("hashes"))
        if literals and not match.group().startswith("/"):
            out.append(text[match.start():end])
        else:
            out.append(re.sub(r"[^\n]", " ", text[match.start():end]))
        i = end
    out.append(text[i:])
    return "".join(out)


OPEN, CLOSE = "([{", ")]}"


def balanced(code: str, start: int) -> int:
    """The end of the bracketed group that opens at ``start``."""
    depth = 0
    for i in range(start, len(code)):
        depth += (code[i] in OPEN) - (code[i] in CLOSE)
        if depth == 0:
            return i + 1
    return len(code)


def attribute_start(code: str, at: int) -> int | None:
    """Where the attribute that ``at`` is inside opens, or None."""
    depth = 0
    for i in range(at, -1, -1):
        depth += (code[i] in CLOSE) - (code[i] in OPEN)
        if depth < 0:
            if code[i] == "[" and re.search(r"#!?\s*$", code[:i]):
                return i
            depth = 0
    return None


ITEM = re.compile(
    r"\s*(?:pub(?:\s*\([^)]*\))?\s+)?"
    r"(?:(?:default|const|async|unsafe|open|closed|broadcast|uninterp|axiom|proof|spec|exec)(?:\s*\([^)]*\))?\s+)*"
    r"(?P<kind>fn|struct|enum|union|mod|const|static|trait|type|impl)\b\s*(?P<rest>[^{;=]*)"
)


def item_after(code: str, end: int) -> str:
    """The name of the item an attribute that ends at ``end`` is on."""
    while attribute := re.compile(r"\s*#\s*\[").match(code, end):
        end = balanced(code, attribute.end() - 1)
    item = ITEM.match(code, end)
    if item is None:
        return " ".join(code[end:end + 60].split())
    if item.group("kind") == "impl":
        return "impl " + " ".join(item.group("rest").split())
    name = re.match(r"\w+", item.group("rest"))
    return name.group() if name else "?"


CLAUSE = re.compile(r"\b(requires|recommends|ensures|default_ensures|returns|decreases|opens_invariants|no_unwind)\b")


def clause_at(code: str, i: int) -> re.Match | None:
    """The clause keyword at ``i``, or None: after a dot, a path or `r#` the
    same word is a name, as in ``send.requires``."""
    if code[i - 1:i].isalnum() or code[i - 1:i] in ("_", "#") or code[:i].rstrip().endswith((".", "::")):
        return None
    return CLAUSE.match(code, i)


def requires_of(code: str, start: int, end: int) -> tuple[int, int] | None:
    """Where the conditions of the ``requires`` clause between ``start`` and
    ``end`` are, or None without one."""
    depth, clauses, i = 0, [], start
    while i < end:
        depth += (code[i] in OPEN) - (code[i] in CLOSE)
        if depth == 0 and code[i].isalpha() and (clause := clause_at(code, i)):
            clauses.append(clause)
            i = clause.end()
        else:
            i += 1
    for clause, following in zip(clauses, [*clauses[1:], None]):
        if clause.group() == "requires":
            return clause.end(), following.start() if following else end
    return None


def normalized(text: str) -> str:
    return " ".join(text.split())


def digest(text: str) -> str:
    """The digest of code whose comments are blanked, whatever its layout."""
    return hashlib.sha256(normalized(text).encode("utf-8")).hexdigest()


def enclosing_fn(code: str, at: int) -> str:
    names = re.findall(r"\bfn\s+(\w+)", code[:at])
    return names[-1] if names else "?"


# What takes an item out of what Verus checks, in whichever of Verus's
# attributes says it: `verifier::name`, `verifier(name)`,
# `verus_verify(name)` or `verus::trusted`.
UNCHECKED = re.compile(r"\b(external\w*|assume_\w+|exec_allows_no_decreases_clause|trusted)\b")


def unchecked_attributes(code: str) -> list[tuple[str, int, int]]:
    """Each such word of the Verus attributes in ``code``, with where its
    attribute's brackets start and end."""
    found = []
    for match in re.finditer(r"#\s*!?\s*(\[)", code):
        start, end = match.start(1), balanced(code, match.start(1))
        attribute = code[start:end]
        # A contract is not an attribute's word.
        while spec := re.search(r"\bverus_spec\s*(\()", attribute):
            attribute = attribute[: spec.start()] + attribute[balanced(attribute, spec.start(1)):]
        if re.search(r"\bverifier\b|\bverus(?:_verify)?\b", attribute):
            found += [(word, start, end) for word in UNCHECKED.findall(attribute)]
    return found


def function_end(code: str, end: int) -> int | None:
    """Where the function whose attribute ends at ``end`` ends, or None if
    the attribute is on something else."""
    while attribute := re.compile(r"\s*#\s*\[").match(code, end):
        end = balanced(code, attribute.end() - 1)
    item = ITEM.match(code, end)
    if item is None or item.group("kind") != "fn":
        return None
    return balanced(code, code.index("{", item.end()))


def signature_end(code: str, start: int) -> int:
    """Where a signature and its clauses end, inside ``verus! { }``: at a
    ``;``, or at the body, whose brace verusfmt puts on a line of its own
    once there are clauses."""
    depth, clauses = 0, False
    for i in range(start, len(code)):
        if depth == 0:
            clauses = clauses or (code[i].isalpha() and clause_at(code, i) is not None)
            own_line = not code[code.rfind("\n", 0, i) + 1:i].strip()
            if code[i] == ";" or (code[i] == "{" and (own_line or not clauses)):
                return i
        depth += (code[i] in OPEN) - (code[i] in CLOSE)
        if depth < 0:
            return i
    return len(code)


# A source Verus may read more of than a plain build does: everything the
# proofs use is named through one of these.
VERUS = re.compile(r"\bverus(?:!|_|\s*::)|\bvstd\b")


def trusted_in(text: str) -> list[tuple[str, str, str]]:
    """Each (kind, name, stated) a source takes on trust or leaves to its
    callers. ``stated`` is what an entry must repeat of it: a public
    function's preconditions, as text; the digest of a trusted module or
    function, which holds the assumptions and what they mean; otherwise
    nothing."""
    code, written = code_only(text), code_only(text, literals=True)
    found = []

    def precondition(name: str, start: int, end: int) -> None:
        if span := requires_of(code, start, end):
            found.append(("precondition", name, normalized(written[span[0]:span[1]]).rstrip(", ")))

    for kind, start, end in unchecked_attributes(code):
        if re.search(r"#\s*!\s*$", code[:start]):
            found.append((kind, "module", digest(written)))
        else:
            name = item_after(code, end)
            if kind == "external_type_specification":
                # What the struct specifies, not the struct's own name.
                name = re.compile(r"\(\s*(?:pub\s+)?([^)]*?)\s*\)\s*;").search(code, end).group(1)
            stated = ""
            if kind == "trusted" and (body := function_end(code, end)):
                stated = digest(written[start - 1:body])
            found.append((kind, name, stated))
    for match in re.finditer(r"\bassume_specification\b[^\[]*(\[)", code):
        end = balanced(code, match.start(1))
        found.append(("assume_specification", normalized(code[match.end(1):end - 1]), ""))
    for match in re.finditer(r"\baxiom\s+fn\s+(\w+)", code):
        found.append(("axiom", match.group(1), ""))
    for match in re.finditer(r"\buninterp\s+spec\s+fn\s+(\w+)", code):
        found.append(("uninterp", match.group(1), ""))
    for match in re.finditer(r"\b(assume|admit)\s*\(", code):
        found.append((match.group(1), enclosing_fn(code, match.start()), ""))
    # A public function's precondition is its unchecked callers' to keep,
    # whether an attribute states it or, inside `verus! { }`, the signature.
    for match in re.finditer(r"\bverus_spec\s*(\()", code):
        start = attribute_start(code, match.start())
        if start is None:
            continue
        end = balanced(code, start)
        while attribute := re.compile(r"\s*#\s*\[").match(code, end):
            end = balanced(code, attribute.end() - 1)
        if re.match(r"\s*pub\s+(?:const\s+)?fn\b", code[end:]):
            precondition(item_after(code, end), match.end(1), balanced(code, match.start(1)) - 1)
    for region in re.finditer(r"^verus!\s*(\{)", code, re.M):
        for match in re.compile(r"\bpub\s+(?:(?:const|exec|unsafe)\s+)*fn\s+(\w+)").finditer(
            code, region.start(), balanced(code, region.start(1))
        ):
            precondition(match.group(1), match.end(), signature_end(code, match.end()))
    return found


def sources(root: Path) -> list[Path]:
    """Every library and binary source of the workspace's crates."""
    return sorted(p for p in root.glob("crates/*/src/**/*.rs") if p.is_file())


def trust_errors(root: Path) -> list[str]:
    """Where the sources and proofs/trust.toml differ. An entry gives a
    name's preconditions in ``requires``, its digest in ``sha256``, or the
    bare name in ``names`` when there is nothing more to repeat."""
    manifest = tomllib.loads((root / "proofs" / "trust.toml").read_text(encoding="utf-8"))
    errors, listed, stated = [], Counter(), {}
    for entry in manifest.get("trust", []):
        contents = {name: "" for name in entry.get("names", [])}
        contents |= {name: normalized(text) for name, text in entry.get("requires", {}).items()}
        contents |= entry.get("sha256", {})
        if not entry.get("why", "").strip():
            errors.append(f"trust.toml: {entry['file']} {entry['kind']} {sorted(contents)} gives no reason")
        for name, content in contents.items():
            listed[(entry["file"], entry["kind"], name)] += 1
            stated[(entry["file"], entry["kind"], name)] = content
    found = Counter()
    for path in sources(root):
        text = path.read_text(encoding="utf-8")
        if not VERUS.search(text):
            continue
        for kind, name, content in trusted_in(text):
            key = (str(path.relative_to(root)), kind, name)
            found[key] += 1
            if key in stated and content != stated[key]:
                errors.append(
                    f"{key[0]}: {kind} `{name}` is not what proofs/trust.toml says it is; review it, then list it as\n"
                    f"  {content or '(no more than its name)'}\nin place of\n  {stated[key] or '(no more than its name)'}"
                )
    for (file, kind, name), count in sorted((found - listed).items()):
        errors.append(f"{file}: {kind} `{name}` is not in proofs/trust.toml" + (f" ({count} times)" if count > 1 else ""))
    for file, kind, name in sorted((listed - found)):
        errors.append(f"trust.toml: {file} has no {kind} `{name}`")
    return errors


# Running the tools.


def run(argv: list[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(argv, capture_output=True, text=True, check=False, **kwargs)


def format_errors(root: Path) -> list[str]:
    errors = []
    for path in sources(root):
        if not re.search(r"^verus!\s*\{", path.read_text(encoding="utf-8"), re.M):
            continue
        out = run(["verusfmt", "--check", str(path)])
        if out.returncode != 0:
            errors.append(f"{path.relative_to(root)} is not as verusfmt writes it (run `verusfmt` on it):\n{out.stdout}{out.stderr}")
    return errors


class Crate:
    """One crate Verus proves, with its dependencies built for Verus."""

    def __init__(self, root: Path, name: str, toolchain: str):
        self.root, self.name = root, name
        self.dir = root / "crates" / name
        self.flags = self.build(toolchain)

    def build(self, toolchain: str) -> list[str]:
        """Build the crate's dependencies with Verus's Rust toolchain, in a
        target directory of their own, and return the flags that name them.
        Lints are the Rust jobs' to deny, on the workspace's toolchain."""
        target = Path(os.environ.get("CARGO_TARGET_DIR", self.root / "target")) / "verus"
        env = dict(os.environ, RUSTUP_TOOLCHAIN=toolchain, CARGO_TARGET_DIR=str(target), RUSTFLAGS="")
        out = subprocess.run(
            ["cargo", "build", "--locked", "-p", self.name, "--message-format=json"],
            cwd=self.root, env=env, stdout=subprocess.PIPE, text=True, check=False,
        )
        if out.returncode != 0:
            raise SystemExit(f"{self.name}: building its dependencies with Rust {toolchain} failed")
        manifest = tomllib.loads((self.dir / "Cargo.toml").read_text(encoding="utf-8"))
        direct = {name.replace("-", "_") for name in manifest.get("dependencies", {})}
        externs, search = {}, set()
        for line in out.stdout.splitlines():
            message = json.loads(line) if line.startswith("{") else {}
            if message.get("reason") != "compiler-artifact":
                continue
            for file in message["filenames"]:
                search.add(str(Path(file).parent))
                if file.endswith((".rlib", ".so")) and message["target"]["name"].replace("-", "_") in direct:
                    externs[message["target"]["name"].replace("-", "_")] = file
        if missing := direct - externs.keys():
            raise SystemExit(f"{self.name}: no library built for {', '.join(sorted(missing))}")
        flags = [f"--extern={name}={file}" for name, file in sorted(externs.items())]
        return flags + [f"-Ldependency={path}" for path in sorted(search)]

    def verify(self, src: Path | None = None, extra: tuple[str, ...] = ()) -> dict:
        """What Verus says of the crate, or of the copy of it at ``src``."""
        lib = (src or self.dir / "src") / "lib.rs"
        started = time.monotonic()
        out = run(
            ["verus", str(lib), "--crate-type=lib", f"--crate-name={self.name.replace('-', '_')}",
             "--edition=2024", *self.flags, "-Cdebug-assertions=off",
             "--no-cheating", "--output-json", "--time-expanded", *extra],
            cwd=self.root,
        )
        try:
            result = json.loads(out.stdout)
        except json.JSONDecodeError:
            result = {}
        verdict = result.get("verification-results", {})
        functions = [
            f
            for module in result.get("times-ms", {}).get("smt", {}).get("smt-run-module-times", [])
            for f in module.get("function-breakdown", [])
        ]
        return {
            "ok": out.returncode == 0 and verdict.get("success") is True and verdict.get("errors") == 0,
            "verified": verdict.get("verified", 0),
            "rejected": verdict.get("errors", 0),
            # A source Verus could not read is no verdict on its proofs.
            "read": "verified" in verdict and not verdict.get("encountered-vir-error"),
            "failed": sorted({f["def-path"] for f in functions if not f["success"]}),
            "functions": functions,
            "smt_ms": result.get("times-ms", {}).get("smt", {}).get("smt-run", 0),
            "wall_s": time.monotonic() - started,
            "log": out.stderr,
        }


def verdict_line(name: str, result: dict) -> str:
    slowest = max(result["functions"], key=lambda f: f["time-micros"], default=None)
    line = f"{name}: {result['verified']} verified, {result['rejected']} rejected in {result['wall_s']:.1f} s (Z3 {result['smt_ms'] / 1000:.1f} s"
    if slowest:
        line += f", {slowest['def-path']} {slowest['time-micros'] / 1e6:.2f} s of it"
    return line + ")"


def verify_errors(crates: list[Crate], seeds: int) -> list[str]:
    errors = []
    for crate in crates:
        result = crate.verify()
        print(verdict_line(crate.name, result), flush=True)
        if not result["ok"] or not result["verified"]:
            errors.append(f"{crate.name} does not verify:\n{result['log']}")
            continue
        for seed in range(1, seeds + 1):
            result = crate.verify(extra=(f"--smt-option=smt.random_seed={seed}", f"--smt-option=sat.random_seed={seed}"))
            print(verdict_line(f"{crate.name}, seed {seed}", result), flush=True)
            if not result["ok"]:
                errors.append(f"{crate.name} does not verify with Z3 seed {seed}: {', '.join(result['failed'])}\n{result['log']}")
    return errors


def mutate(text: str, mutant: dict) -> str:
    """``text`` with the mutant's ``old`` replaced; it must occur once."""
    count = text.count(mutant["old"])
    if count != 1:
        raise ValueError(f"mutant {mutant['name']}: its text occurs {count} times in {mutant['file']}, not once")
    return text.replace(mutant["old"], mutant["new"])


def mutant_error(crate: Crate, mutant: dict) -> str | None:
    """Why the mutant is not caught as its entry says, or None."""
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "src"
        shutil.copytree(crate.dir / "src", src)
        path = src / mutant["file"]
        try:
            path.write_text(mutate(path.read_text(encoding="utf-8"), mutant), encoding="utf-8")
        except ValueError as error:
            return str(error)
        result = crate.verify(src, ("--num-threads=2",))
    if not result["read"]:
        return f"mutant {mutant['name']}: Verus could not read it, so it says nothing:\n{result['log']}"
    if missed := sorted(set(mutant["fails"]) - set(result["failed"])):
        return f"mutant {mutant['name']} is not caught: {', '.join(missed)} still verifies (rejected: {', '.join(result['failed']) or 'nothing'})"
    print(f"mutant {mutant['name']}: caught, {', '.join(result['failed'])} rejected in {result['wall_s']:.1f} s", flush=True)
    return None


def mutant_errors(crates: list[Crate], mutants: list[dict]) -> list[str]:
    by_name = {crate.name: crate for crate in crates}
    with ThreadPoolExecutor(max(1, (os.cpu_count() or 2) // 2)) as pool:
        results = pool.map(lambda m: mutant_error(by_name[m["crate"]], m), mutants)
        return [error for error in results if error]


# Measuring.


def proof_spans(code: str) -> list[tuple[int, int]]:
    """The parts of a source that only Verus compiles."""
    spans, i = [], 0
    while match := re.compile(r"#\s*(\[)\s*cfg(_attr)?\s*\(\s*verus_keep_ghost\b").search(code, i):
        end = balanced(code, match.start(1))
        if match.group(2) is None:
            while attribute := re.compile(r"\s*#\s*(\[)").match(code, end):
                end = balanced(code, attribute.start(1))
            while end < len(code) and code[end] not in ";,":
                if code[end] in OPEN:
                    brace, end = code[end] == "{", balanced(code, end)
                    if brace:
                        break
                else:
                    end += 1
            else:
                end += 1
        spans.append((match.start(), end))
        i = end
    return spans


def without(code: str, items: list[str]) -> str:
    """``code`` with each named top-level item, and its ``impl`` blocks,
    blanked."""
    for name in items:
        spans = []
        for match in re.finditer(
            rf"^(?:#\[[^\n]*\]\n)*(?:(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:struct|enum|fn|const)\s+{name}\b|impl\b[^{{;]*\b{name}\b)",
            code, re.M,
        ):
            end = min(i for i in (code.find("{", match.end()), code.find(";", match.end()), len(code)) if i >= 0)
            spans.append((match.start(), balanced(code, end) if code[end:end + 1] == "{" else end + 1))
        if not spans:
            raise SystemExit(f"proofs.toml: no top-level item `{name}` to leave out")
        for start, end in spans:
            code = code[:start] + re.sub(r"[^\n]", " ", code[start:end]) + code[end:]
    return code


def lines_of(text: str, unproved: list[str] | None = None) -> tuple[int, int]:
    """A source's (code, proof) lines: blank lines, comments, its test module
    and the items named in ``unproved`` left out."""
    code = without(code_only(text), unproved or [])
    tests = re.search(r"^#\[cfg\(test\)\]\s*\n(?:#\[.*\]\s*\n)*mod\s+\w+\s*\{", code, re.M)
    code = code[: tests.start()] if tests else code
    if re.search(r"^verus!\s*\{", code, re.M) and not re.search(r"cfg\(verus_keep_ghost\)", code):
        return 0, sum(bool(line.strip()) for line in code.splitlines())
    rest = list(code)
    for start, end in proof_spans(code):
        for i in range(start, end):
            if rest[i] != "\n":
                rest[i] = " "
    total = sum(bool(line.strip()) for line in code.splitlines())
    plain = sum(bool(line.strip()) for line in "".join(rest).splitlines())
    return plain, total - plain


def measure(root: Path, config: dict, crates: list[Crate]) -> None:
    """The proof's size against the code it covers, which is the number the
    plan sizes later tasks with. Code in a measured file that no proof
    covers is reported beside it and never counted."""
    code = proof = outside = 0
    for entry in config["measured"]:
        text = (root / entry["file"]).read_text(encoding="utf-8")
        covered, ghost = lines_of(text, entry.get("unproved"))
        rest = lines_of(text)[0] - covered
        print(f"{entry['file']}: {covered} covered code lines, {ghost} proof lines, {rest} code lines not proved")
        code, proof, outside = code + covered, proof + ghost, outside + rest
    print(f"proof to covered code: {proof} to {code}, {proof / max(code, 1):.2f} ({outside} code lines not proved are left out)")
    for crate in crates:
        result = crate.verify()
        print(verdict_line(crate.name, result))
        for f in sorted(result["functions"], key=lambda f: -f["time-micros"])[:10]:
            print(f"  {f['time-micros'] / 1e6:6.2f} s  rlimit {f['rlimit']:>9}  {f['def-path']}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("steps", nargs="*", metavar="step", help=f"{', '.join(STEPS)} (default: these four) or measure")
    parser.add_argument("--seeds", type=int, default=0, help="also verify with Z3 seeds 1 to N")
    parser.add_argument("--only", action="append", help="mutant name(s) to run; default all")
    args = parser.parse_args()
    steps = args.steps or list(STEPS)
    if unknown := set(steps) - {*STEPS, "measure"}:
        parser.error(f"no step {', '.join(sorted(unknown))}")
    config = tomllib.loads((ROOT / "proofs" / "proofs.toml").read_text(encoding="utf-8"))
    mutants = [m for m in config["mutant"] if not args.only or m["name"] in args.only]
    crates = []
    if set(steps) & {"verify", "mutants", "measure"}:
        tools = tomllib.loads((ROOT / "tools" / "manifest.toml").read_text(encoding="utf-8"))
        toolchain = next(t for t in tools["tool"] if t["name"] == "verus")["toolchain"]
        crates = [Crate(ROOT, name, toolchain) for name in config["crates"]]
    errors = []
    for step in steps:
        if step == "trust":
            found = trust_errors(ROOT)
        elif step == "format":
            found = format_errors(ROOT)
        elif step == "verify":
            found = verify_errors(crates, args.seeds)
        elif step == "mutants":
            found = mutant_errors(crates, mutants)
        else:
            measure(ROOT, config, crates)
            continue
        print(f"{step}: {'failed' if found else 'ok'}", flush=True)
        errors += found
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
