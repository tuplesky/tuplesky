#!/usr/bin/env python3
"""Check the Verus proofs (proofs/README.md, task-d137).

In order, stopping at nothing and failing if anything failed:

* ``trust``: everything the proofs take on trust, in the sources, is what
  ``proofs/trust.toml`` lists, entry for entry: the text of a public
  function's preconditions, and the digest of the code that holds
  assumptions, so changing one already listed shows too. Verus runs with
  ``--no-cheating``, which refuses an assumption outside an item marked
  ``verus::trusted``; those items are listed here too.
* ``retired``: every test that ``proofs/retired.toml`` says a proof replaced
  (task-d143) is gone, and what stands in for it is there: the functions that
  prove it, the tests that remain, and a mutant of ``proofs/proofs.toml`` as
  its control.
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
import functools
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
STEPS = ("trust", "retired", "format", "verify", "mutants")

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


VISIBLE = r"\bpub(?:\s*\([^)]*\))?\s+"
ITEM = re.compile(
    rf"\s*(?:{VISIBLE})?"
    r"(?:(?:default|const|async|unsafe|open|closed|broadcast|uninterp|axiom|proof|spec|exec)(?:\s*\([^)]*\))?\s+)*"
    r"(?P<kind>fn|struct|enum|union|mod|const|static|trait|type|impl)\b\s*(?P<rest>[^{;=]*)"
)


def outside_generics(code: str, start: int, stops: str) -> int:
    """Where the first of ``stops`` after ``start`` is that no bracket holds,
    an angle bracket included."""
    angle, i = 0, start
    while i < len(code):
        arrow = code[i] == ">" and code[i - 1] in "-="
        if angle == 0 and code[i] in stops and not arrow:
            return i
        if code[i] in OPEN:
            i = balanced(code, i)
            continue
        angle += (code[i] == "<") - (code[i] == ">" and not arrow)
        i += 1
    raise ValueError(f"no end to what starts with `{' '.join(code[start:start + 60].split())}`")


def item_after(code: str, end: int) -> str:
    """The name of the item an attribute that ends at ``end`` is on."""
    while attribute := re.compile(r"\s*#\s*\[").match(code, end):
        end = balanced(code, attribute.end() - 1)
    item = ITEM.match(code, end)
    if item is None:
        return " ".join(code[end:end + 60].split())
    if item.group("kind") == "impl":
        start = item.start("rest")
        return "impl " + " ".join(code[start:outside_generics(code, start, "{;")].split())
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
# A `verus! { }` block, at the top of a source or inside a module or a macro.
BLOCK = re.compile(r"\bverus!\s*(\{)")


# What a type may have in a build and not under Verus, which no proof uses, and
# under Verus and not in a build, which adds nothing to the code.
BUILD_ATTRIBUTE = re.compile(r"derive\((?:(?:Debug|Serialize|Deserialize)(?:, ?)?)+\)|serde\(.*\)")
VERUS_ATTRIBUTE = re.compile(r"(?:verus::|verifier::|(?:vstd::prelude::)?verus_(?:spec|verify)\b).*|feature\(\w+\)")
# What only Verus reads and no build could miss: proofs, imports, modules,
# ghost fields, and the macros of coord_types::laws.
GHOST_ITEM = re.compile(
    r"(?:proof|proof_decl|verus|(?:\w+::)*verus_(?:serde|debug|partial_eq|eq|ord))!|(?:pub )?(?:use|mod) |(?:pub )?\w+: (?:Ghost|Tracked)<"
)


def arguments(text: str) -> list[str]:
    """``text`` split at its outermost commas."""
    parts, depth = [""], 0
    for char in text:
        depth += (char in OPEN) - (char in CLOSE)
        if char == "," and depth == 0:
            parts.append("")
        else:
            parts[-1] += char
    return [part.strip() for part in parts if part.strip()]


# What Verus sets for its own runs (rust_verify's driver.rs) and no build does.
FLAG = re.compile(r"\bverus_(?:keep_ghost(?:_body)?|only|verify_core|no_vstd)\b")


def enclosing_item(code: str, at: int) -> tuple[str, int, int]:
    """The name of the innermost item whose braces ``at`` is inside, and where
    the item starts and ends: the module, if none are."""
    depth, brace, crossed = 0, None, False
    for i in range(at - 1, -2, -1):
        if i >= 0 and (depth or code[i] not in ";{}"):
            depth += (code[i] in CLOSE) - (code[i] in OPEN)
            depth = max(depth, 0)
            continue
        # Outside every bracket between here and ``at`` or the last brace.
        if brace is not None:
            item = ITEM.match(code, attributes_end(code, i + 1))
            if item and (not crossed or opens(code, item, brace)):
                return item_after(code, i + 1), i + 1, balanced(code, brace)
        if i >= 0 and code[i] == "}":
            # Of an item before this one, or in this one's own header.
            depth, crossed = 1, True
        else:
            brace, crossed = (i if i >= 0 and code[i] == "{" else None), False
    return "module", 0, len(code)


def opens(code: str, item: re.Match, brace: int) -> bool:
    """Whether ``brace`` opens the body of ``item``, whose header may have
    braces too: a constant's, as in ``A<{ N }>``, or a clause's."""
    start = item.start("rest")
    if item.group("kind") == "fn" and signature_end(code, start) == brace:
        return True
    try:
        return outside_generics(code, start, "{;") == brace
    except ValueError:
        return False


def owner_name(item: str) -> str:
    """How a path names an item that holds others: an ``impl`` by its type,
    or as ``<Type as Trait>``."""
    if not item.startswith("impl "):
        return item
    header = item.removeprefix("impl ")
    if header.startswith("<"):
        header = header[outside_generics(header, 1, ">") + 1:]
    header = re.split(r"\bwhere\b", header)[0].strip()
    trait, of, owner = header.partition(" for ")
    return f"<{owner.strip()} as {trait.strip()}>" if of else header


def path_of(code: str, at: int, name: str | None = None) -> str:
    """``name`` after the modules, types and functions ``at`` is inside, or
    those alone, or ``module`` outside them all. Two methods of one name are
    not each other's: neither's contract may pass for the other's."""
    path = [] if name is None else [name]
    while True:
        item, start, end = enclosing_item(code, at)
        if (item, start, end) == ("module", 0, len(code)):
            return "::".join(path) or "module"
        path.insert(0, owner_name(item))
        at = start


def attributes_end(code: str, end: int) -> int:
    """Where the attributes that start at ``end``, if any do, end."""
    while attribute := re.compile(r"\s*#\s*(\[)").match(code, end):
        end = balanced(code, attribute.start(1))
    return end


def differences(code: str, written: str) -> dict[str, str]:
    """The code that Verus and a build do not both read, other than the kinds
    above, as a digest for each function around some of it (or each item
    outside one): what Verus proves is then not quite what ships. For a
    `cfg!`, whose value anything after it may use, for an inner attribute, and
    for a flag that is in neither, such as an argument of another macro, that
    is the whole item it is inside."""
    found: dict[str, str] = {}
    read = []
    for match in re.finditer(r"#\s*(!?)\s*(\[)\s*(cfg|cfg_attr)\s*(\()|\bcfg\s*!\s*([(\[{])", code):
        attribute, kind = match.group(2) is not None, match.group(3)
        condition_at = match.start(4) if attribute else match.start(5)
        closed = balanced(code, condition_at)
        end = balanced(code, match.start(2)) if attribute else closed
        read.append((match.start(), end))
        inside = normalized(code[condition_at + 1:closed - 1])
        if not FLAG.search(inside):
            continue
        if kind == "cfg_attr":
            condition, *attributes = arguments(inside)
            allowed = {"verus_keep_ghost": VERUS_ATTRIBUTE, "not(verus_keep_ghost)": BUILD_ATTRIBUTE}.get(condition)
            if allowed and all(allowed.fullmatch(attribute) for attribute in attributes):
                continue
            stop = end
        elif kind == "cfg" and not match.group(1):
            stop = attributed_end(code, end)
            if inside == "verus_keep_ghost" and GHOST_ITEM.match(normalized(code[end:stop])):
                continue
        if kind is None or match.group(1):
            _, start, stop = enclosing_item(code, match.start())
            name = path_of(code, match.start())
            found[name] = found.get(name, "") + written[start:stop]
            continue
        fn = [f for f in re.finditer(r"\bfn\s+(\w+)", code[: match.start()])]
        body = balanced(code, code.index("{", fn[-1].end())) if fn else 0
        inside_fn = match.start() < body
        name = path_of(code, fn[-1].start() if inside_fn else match.start(), fn[-1].group(1) if inside_fn else item_after(code, end))
        found[name] = found.get(name, "") + written[match.start():stop]
    for flag in FLAG.finditer(code):
        if not any(start <= flag.start() < end for start, end in read):
            _, start, stop = enclosing_item(code, flag.start())
            name = path_of(code, flag.start())
            found[name] = found.get(name, "") + written[start:stop]
    return {name: digest(text) for name, text in found.items()}


def attributed_end(code: str, end: int) -> int:
    """Where what the attribute that ends at ``end`` is on ends: a block, or
    a field, an argument or a statement with its separator."""
    while attribute := re.compile(r"\s*#\s*(\[)").match(code, end):
        end = balanced(code, attribute.start(1))
    while end < len(code) and code[end] not in ";,":
        if code[end] in OPEN:
            brace, end = code[end] == "{", balanced(code, end)
            if brace:
                return end
        else:
            end += 1
    return end + 1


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
            name = path_of(code, start - 1, item_after(code, end))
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
        found.append(("axiom", path_of(code, match.start(), match.group(1)), ""))
    for match in re.finditer(r"\buninterp\s+spec\s+fn\s+(\w+)", code):
        found.append(("uninterp", path_of(code, match.start(), match.group(1)), ""))
    # Not a method or a function of the same name.
    for match in re.finditer(r"(?<!\.)(?<!\bfn )\b(assume|admit)\s*\(", code):
        found.append((match.group(1), path_of(code, match.start()), ""))
    found += [("differs", name, content) for name, content in differences(code, written).items()]
    # The precondition of a function that is not private is its unchecked
    # callers' to keep, whether an attribute states it or, inside
    # `verus! { }`, the signature.
    for match in re.finditer(r"\bverus_spec\s*(\()", code):
        start = attribute_start(code, match.start())
        if start is None:
            continue
        end = balanced(code, start)
        while attribute := re.compile(r"\s*#\s*\[").match(code, end):
            end = balanced(code, attribute.end() - 1)
        if re.match(rf"\s*{VISIBLE}(?:const\s+)?fn\b", code[end:]):
            precondition(path_of(code, start - 1, item_after(code, end)), match.end(1), balanced(code, match.start(1)) - 1)
    for region in BLOCK.finditer(code):
        for match in re.compile(rf"{VISIBLE}(?:(?:const|exec|unsafe)\s+)*fn\s+(\w+)").finditer(
            code, region.start(), balanced(code, region.start(1))
        ):
            precondition(path_of(code, match.start(), match.group(1)), match.end(), signature_end(code, match.end()))
    return found


def sources(root: Path) -> list[Path]:
    """Every library and binary source of the workspace's crates."""
    return sorted(p for p in root.glob("crates/*/src/**/*.rs") if p.is_file())


def trust_errors(root: Path) -> list[str]:
    """Where the sources and proofs/trust.toml differ. An entry gives a
    name's preconditions in ``requires``, its digest in ``sha256``, or the
    bare name in ``names`` when there is nothing more to repeat. A name is a
    path inside its file (:func:`path_of`)."""
    manifest = tomllib.loads((root / "proofs" / "trust.toml").read_text(encoding="utf-8"))
    errors, stated = [], {}
    for entry in manifest.get("trust", []):
        contents = {name: "" for name in entry.get("names", [])}
        contents |= {name: normalized(text) for name, text in entry.get("requires", {}).items()}
        contents |= entry.get("sha256", {})
        if not entry.get("why", "").strip():
            errors.append(f"trust.toml: {entry['file']} {entry['kind']} {sorted(contents)} gives no reason")
        for name, content in contents.items():
            stated.setdefault((entry["file"], entry["kind"], name), []).append(content)
    found = {}
    for path in sources(root):
        text = path.read_text(encoding="utf-8")
        if not VERUS.search(text):
            continue
        for kind, name, content in trusted_in(text):
            key = (str(path.relative_to(root)), kind, name)
            found.setdefault(key, []).append(content)
    for key in sorted(found.keys() | stated.keys()):
        file, kind, name = key
        unlisted = list((Counter(found.get(key, [])) - Counter(stated.get(key, []))).elements())
        unfound = list((Counter(stated.get(key, [])) - Counter(found.get(key, []))).elements())
        for new, old in zip(unlisted, unfound):
            errors.append(
                f"{file}: {kind} `{name}` is not what proofs/trust.toml says it is; review it, then list it as\n"
                f"  {new or '(no more than its name)'}\nin place of\n  {old or '(no more than its name)'}"
            )
        if count := len(unlisted) - len(unfound):
            times = f" ({abs(count)} times)" if abs(count) > 1 else ""
            errors.append(
                f"{file}: {kind} `{name}` is not in proofs/trust.toml{times}"
                if count > 0
                else f"trust.toml: {file} has no {kind} `{name}`{times}"
            )
    return errors


# Running the tools.


def functions_named(code: str, path: str) -> list[re.Match]:
    """The functions of ``code`` that ``path`` names in full, by the modules
    and the type they are in, as in ``tests::name`` or ``Type::name``."""
    name = path.rpartition("::")[2]
    return [f for f in re.finditer(rf"\bfn\s+{name}\b", code) if path_of(code, f.start(), name) == path]


def inner_attributes(code: str, at: int) -> str:
    """The attributes at ``at``, the start of a file or of an item's body,
    that are on what they are in: ``#![...]``."""
    end = at
    while attribute := re.compile(r"\s*#\s*!\s*(\[)").match(code, end):
        end = balanced(code, attribute.start(1))
    return code[at:end]


def runs_as_a_test(code: str, function: re.Match) -> bool:
    """Whether ``function`` is a test that every run of its crate's tests
    runs: nothing ignores it, and no condition but ``cfg(test)`` is on it, on
    a module it is in, or on the file."""
    at = code.index("{", function.end()) + 1
    attributes = inner_attributes(code, 0)
    while True:
        item, start, end = enclosing_item(code, at)
        if (item, start, end) == ("module", 0, len(code)):
            break
        opening = attributes_end(code, start)
        attributes += code[start:opening] + inner_attributes(code, code.index("{", opening) + 1)
        at = start
    conditions = re.sub(r"\bcfg\s*\(\s*test\s*\)", "", attributes)
    return bool(re.search(r"#\s*\[\s*(?:\w+::)*test\b", attributes)) and not re.search(
        r"\b(?:ignore|cfg|cfg_attr)\b", conditions
    )


def retired_errors(root: Path, mutants: list[dict]) -> list[str]:
    """What is wrong with ``proofs/retired.toml``. ``proof`` and ``remains``
    name a function as ``file::path``, the file from the root and the path as
    ``functions_named`` has it."""
    errors, seen = [], set()
    controls = {m["name"]: m["crate"] for m in mutants}

    @functools.cache
    def code_of(file: str) -> str:
        return code_only((root / file).read_text(encoding="utf-8")) if (root / file).is_file() else ""

    def wrong(kind: str, named: str) -> str | None:
        file, _, path = named.partition(".rs::")
        code = code_of(f"{file}.rs")
        found = functions_named(code, path)
        if len(found) != 1:
            return "is not there" if not found else f"names {len(found)} functions"
        if kind == "remains" and not runs_as_a_test(code, found[0]):
            return "is not a test that always runs"
        return None

    for group in tomllib.loads((root / "proofs" / "retired.toml").read_text(encoding="utf-8"))["retired"]:
        file, crate = group["file"], Path(group["file"]).parts[1]
        if not group["proof"] or not group["premises"].strip():
            errors.append(f"retired.toml: {file}: an entry names its proof and its premises")
        for property_ in group["properties"] or ["none"]:
            if not re.fullmatch(r"S[1-9]", property_):
                errors.append(f"retired.toml: {file}: no property {property_} in TIP-0002 (S1 to S9)")
        for kind in ("proof", "remains"):
            errors += [f"retired.toml: {file}: {kind} {name} {said}" for name in group[kind] if (said := wrong(kind, name))]
        for test in group["tests"]:
            name = f"{file}::{test['name']}"
            if name in seen:
                errors.append(f"retired.toml: {name} is listed twice")
            seen.add(name)
            if re.search(rf"\bfn\s+{test['name']}\b", code_of(file)):
                errors.append(f"retired.toml: {name} is listed as retired and is still there")
            if controls.get(test["control"]) != crate:
                errors.append(f"retired.toml: {name}: no mutant {test['control']} of {crate} in proofs.toml")
    return errors


def run(argv: list[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(argv, capture_output=True, text=True, check=False, **kwargs)


def format_errors(root: Path) -> list[str]:
    errors = []
    for path in sources(root):
        if not BLOCK.search(code_only(path.read_text(encoding="utf-8"))):
            continue
        out = run(["verusfmt", "--edition", "2024", "--check", str(path)])
        if out.returncode != 0:
            errors.append(f"{path.relative_to(root)} is not as verusfmt writes it (run `verusfmt --edition 2024` on it):\n{out.stdout}{out.stderr}")
    return errors


class Unproved(Exception):
    """A crate that others rest on does not verify."""


def libraries(root: Path, target: Path, names: list[str], toolchain: str) -> tuple[dict[str, set[str]], set[str]]:
    """Every library the crates ``names`` are built from, by its name, and the
    directories they are in: built with Verus's Rust toolchain, in a target
    directory of their own. One build for all of them, since two would build a
    dependency they share twice where they ask for other features of it, and
    then its types would not be the same. Lints are the Rust jobs' to deny,
    on the workspace's toolchain."""
    env = dict(os.environ, RUSTUP_TOOLCHAIN=toolchain, CARGO_TARGET_DIR=str(target), RUSTFLAGS="")
    out = subprocess.run(
        ["cargo", "build", "--locked", *(f"--package={name}" for name in names), "--message-format=json"],
        cwd=root, env=env, stdout=subprocess.PIPE, text=True, check=False,
    )
    if out.returncode != 0:
        raise SystemExit(f"building {', '.join(names)} with Rust {toolchain} failed")
    built, search = {}, set()
    for line in out.stdout.splitlines():
        message = json.loads(line) if line.startswith("{") else {}
        if message.get("reason") != "compiler-artifact":
            continue
        for file in message["filenames"]:
            search.add(str(Path(file).parent))
            if file.endswith((".rlib", ".so")):
                built.setdefault(message["target"]["name"].replace("-", "_"), set()).add(file)
    return built, search


class Crate:
    """One crate Verus proves, with its dependencies built for Verus: those
    ``proved`` before it by Verus itself, with their contracts, so that this
    crate's proofs rest on theirs."""

    def __init__(self, root: Path, name: str, target: Path, proved: list["Crate"], built: dict[str, set[str]], search: set[str]):
        self.root, self.name, self.target = root, name, target
        self.dir = root / "crates" / name
        self.lib = name.replace("-", "_")
        manifest = tomllib.loads((self.dir / "Cargo.toml").read_text(encoding="utf-8"))
        direct = {dep.replace("-", "_") for dep in manifest.get("dependencies", {})}
        self.proved = [crate for crate in proved if crate.lib in direct]
        if unclear := {lib: sorted(built.get(lib, ())) for lib in direct if len(built.get(lib, ())) != 1}:
            raise SystemExit(f"{name}: not one library each for {unclear}")
        externs = {lib: min(built[lib]) for lib in direct}
        externs |= {crate.lib: str(crate.exported("rlib")) for crate in self.proved}
        self.flags = [
            *(f"--extern={lib}={file}" for lib, file in sorted(externs.items())),
            *(f"--import={crate.lib}={crate.exported('vir')}" for crate in self.proved),
            *(f"-Ldependency={path}" for path in sorted(search | {str(target / "proved")})),
        ]

    @classmethod
    def all(cls, root: Path, names: list[str], toolchain: str) -> list["Crate"]:
        """The crates ``names``, each after those it depends on."""
        target = Path(os.environ.get("CARGO_TARGET_DIR", root / "target")) / "verus"
        built, search = libraries(root, target, names, toolchain)
        crates: list[Crate] = []
        for name in names:
            crates.append(cls(root, name, target, crates, built, search))
        return crates

    def exported(self, kind: str) -> Path:
        """The library Verus made of this crate, or its contracts."""
        return self.target / "proved" / (f"lib{self.lib}.rlib" if kind == "rlib" else f"{self.lib}.vir")

    @functools.cached_property
    def proof(self) -> dict:
        """What Verus says of the crate, whose library and contracts it writes
        for the crates that depend on it. Raises if one this crate depends on
        does not verify: nothing can be said of this one."""
        for crate in self.proved:
            if not crate.proof["ok"]:
                raise Unproved(f"{self.name} is not checked: it depends on {crate.name}, which does not verify")
        library, contracts = self.exported("rlib"), self.exported("vir")
        library.parent.mkdir(parents=True, exist_ok=True)
        library.unlink(missing_ok=True)
        contracts.unlink(missing_ok=True)
        return self.verify(extra=("--compile", f"--out-dir={library.parent}", f"--export={contracts}"))

    def verify(self, src: Path | None = None, extra: tuple[str, ...] = (), cheating: bool = False) -> dict:
        """What Verus says of the crate, or of the copy of it at ``src``.
        ``cheating`` allows assumptions, for a mutant, whose only claim is
        that Verus rejects it, and of which Verus then checks one module."""
        lib = (src or self.dir / "src") / "lib.rs"
        started = time.monotonic()
        out = run(
            ["verus", str(lib), "--crate-type=lib", f"--crate-name={self.lib}",
             "--edition=2024", *self.flags, "-Cdebug-assertions=off",
             *(() if cheating else ("--no-cheating",)), "--output-json", "--time-expanded", *extra],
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
            "read": was_read(verdict),
            "failed": sorted({unlifetimed(f["def-path"]) for f in functions if not f["success"]}),
            "functions": functions,
            "smt_ms": result.get("times-ms", {}).get("smt", {}).get("smt-run", 0),
            "wall_s": time.monotonic() - started,
            "log": out.stderr,
        }


def unlifetimed(path: str) -> str:
    """A function's path without its type's lifetimes: Verus names a method of
    `impl<'a> Orders<'a>` as one of `Orders::<'a>`."""
    return re.sub(r"(?:::)?<'\w+(?:, '\w+)*>", "", path)


def was_read(verdict: dict) -> bool:
    """Whether Verus got as far as the proofs. A source that does not compile
    is an error with no function rejected: no verdict on them."""
    if "verified" not in verdict or verdict.get("encountered-vir-error"):
        return False
    return not verdict.get("encountered-error") or verdict.get("errors", 0) > 0


def verdict_line(name: str, result: dict) -> str:
    slowest = max(result["functions"], key=lambda f: f["time-micros"], default=None)
    line = f"{name}: {result['verified']} verified, {result['rejected']} rejected in {result['wall_s']:.1f} s (Z3 {result['smt_ms'] / 1000:.1f} s"
    if slowest:
        line += f", {slowest['def-path']} {slowest['time-micros'] / 1e6:.2f} s of it"
    return line + ")"


def verify_errors(crates: list[Crate], seeds: int, contracts_only: frozenset[str] = frozenset()) -> list[str]:
    """What does not verify. A crate with nothing to verify is one whose
    proofs were lost, unless ``contracts_only`` names it."""
    errors = []
    for crate in crates:
        try:
            result = crate.proof
        except Unproved as error:
            errors.append(str(error))
            continue
        print(verdict_line(crate.name, result), flush=True)
        if not result["ok"]:
            errors.append(f"{crate.name} does not verify:\n{result['log']}")
            continue
        if bool(result["verified"]) == (crate.name in contracts_only):
            errors.append(f"{crate.name}: {result['verified']} verified, and proofs/proofs.toml says {'none' if result['verified'] else 'some'} (`without_proofs`)")
            continue
        for seed in range(1, seeds + 1):
            result = crate.verify(extra=(f"--smt-option=smt.random_seed={seed}", f"--smt-option=sat.random_seed={seed}"))
            print(verdict_line(f"{crate.name}, seed {seed}", result), flush=True)
            if not result["ok"]:
                errors.append(f"{crate.name} does not verify with Z3 seed {seed}: {', '.join(result['failed'])}\n{result['log']}")
    return errors


def edited(text: str, mutant: dict) -> tuple[int, int]:
    """Where the mutant's ``old`` is in ``text``; it must occur once."""
    count = text.count(mutant["old"])
    if count != 1:
        raise ValueError(f"mutant {mutant['name']}: its text occurs {count} times in {mutant['file']}, not once")
    start = text.index(mutant["old"])
    return start, start + len(mutant["old"])


def mutate(text: str, mutants: list[dict]) -> str:
    """``text`` with the ``old`` of each of ``mutants`` replaced."""
    for (start, end), mutant in sorted(((edited(text, m), m) for m in mutants), key=lambda e: e[0], reverse=True):
        text = text[:start] + mutant["new"] + text[end:]
    return text


def own_body(text: str, mutant: dict) -> tuple[str, int] | None:
    """The function body the mutant changes, by its file and where the
    function starts, if that function is what must fail and nothing outside
    its body changes. A macro's body is of as many functions as the macro
    makes, so it is no one function's."""
    code = code_only(text)
    start, end = edited(text, mutant)
    for macro in re.finditer(r"\bmacro_rules\s*!\s*\w+\s*([(\[{])", code):
        if macro.start() <= start < balanced(code, macro.start(1)):
            return None
    module = "::".join(part for part in Path(mutant["file"]).with_suffix("").parts if part != "lib")
    _, begins, ends = enclosing_item(code, start)
    if mutant["fails"] == [unlifetimed(f"{module}::{path_of(code, start)}").removeprefix("::")] and end < ends:
        return mutant["file"], begins
    return None


def batches(crate: Crate, mutants: list[dict]) -> list[list[dict]]:
    """The crate's mutants, in as few groups as may each go in one copy of it.
    Verus proves a function from its own body and the contracts of the rest,
    so where each of a group changes another body, and the function with that
    body is what must fail, each has the verdict it would have alone. A
    mutant that changes anything else goes by itself."""
    alone, together = [], []
    for mutant in mutants:
        body = own_body((crate.dir / "src" / mutant["file"]).read_text(encoding="utf-8"), mutant)
        if body is None or mutant.get("alone"):
            alone.append([mutant])
            continue
        # Two bodies may have one path, as in two `impl`s of a type, and then
        # what fails does not say which of them did.
        taken = {body, mutant["fails"][0]}
        group = next((g for g in together if not taken & g["taken"]), None)
        if group is None:
            together.append(group := {"taken": set(), "mutants": []})
        group["taken"] |= taken
        group["mutants"].append(mutant)
    return [group["mutants"] for group in together] + alone


def modules_of(src: Path, mutant: dict) -> set[str]:
    """The modules, a file each, of what must fail for the mutant, which may be
    a proof in another file than it changes. Where a path names no file, as
    that of a trait's method, what fails is in the file that it changes."""
    modules = set()
    for path in mutant["fails"]:
        parts = path.split("::")[:-1]
        while parts and not (src / Path(*parts)).with_suffix(".rs").exists():
            parts.pop()
        modules.add("::".join(parts or Path(mutant["file"]).with_suffix("").parts))
    return modules


def batch_errors(crate: Crate, mutants: list[dict]) -> list[str]:
    """Why any of ``mutants``, all in one copy of the crate, is not caught as
    its entry says."""
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "src"
        shutil.copytree(crate.dir / "src", src)
        for file in {m["file"] for m in mutants}:
            path = src / file
            text = mutate(path.read_text(encoding="utf-8"), [m for m in mutants if m["file"] == file])
            path.write_text(text, encoding="utf-8")
        if module := mutants[0].get("alone"):
            # It uses nothing of its crate, so it is read without the rest.
            (src / "lib.rs").write_text(f"#![no_std]\nmod {module};\n", encoding="utf-8")
        # Only these: the rest of the crate is as it was, or has no say.
        modules = sorted({module for m in mutants for module in modules_of(src, m)})
        only = [f"--verify-only-module={module}" for module in modules]
        result = crate.verify(src, ("--num-threads=2", *only), cheating=True)
    if not result["read"]:
        if len(mutants) > 1:
            # Which of them is it?
            return [error for mutant in mutants for error in batch_errors(crate, [mutant])]
        return [f"mutant {mutants[0]['name']}: Verus could not read it, so it says nothing:\n{result['log']}"]
    errors, lines = [], [f"{crate.name}, {len(mutants)} mutant(s) in one copy, {result['wall_s']:.1f} s:"]
    for mutant in mutants:
        if missed := sorted(set(mutant["fails"]) - set(result["failed"])):
            errors.append(f"mutant {mutant['name']} is not caught: {', '.join(missed)} still verifies (rejected: {', '.join(result['failed']) or 'nothing'})")
        else:
            lines.append(f"  mutant {mutant['name']}: caught, {', '.join(mutant['fails'])} rejected")
    print("\n".join(lines), flush=True)
    return errors


def mutant_errors(crates: list[Crate], mutants: list[dict]) -> list[str]:
    by_name = {crate.name: crate for crate in crates}
    try:
        for dependency in {d.name: d for m in mutants for d in by_name[m["crate"]].proved}.values():
            if not dependency.proof["ok"]:
                raise Unproved(f"no mutant is checked: {dependency.name} does not verify")
        groups = [
            (crate, batch)
            for crate in crates
            for batch in batches(crate, [m for m in mutants if m["crate"] == crate.name])
        ]
    except (Unproved, ValueError) as error:
        return [str(error)]
    with ThreadPoolExecutor(max(1, (os.cpu_count() or 2) // 2)) as pool:
        return [error for errors in pool.map(lambda group: batch_errors(*group), groups) for error in errors]


# Measuring.


def proof_spans(code: str) -> list[tuple[int, int]]:
    """The parts of a source that only Verus compiles."""
    spans, i = [], 0
    while match := re.compile(r"#\s*(\[)\s*cfg(_attr)?\s*\(\s*verus_keep_ghost\b").search(code, i):
        end = balanced(code, match.start(1))
        if match.group(2) is None:
            end = attributed_end(code, end)
        spans.append((match.start(), end))
        i = end
    return spans


def without(code: str, items: list[str]) -> str:
    """``code`` with each named top-level item, and its ``impl`` blocks,
    blanked."""
    for name in items:
        spans = []
        for match in re.finditer(
            rf"^(?:#\[[^\n]*\]\n)*(?:(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:struct|enum|trait|fn|const)\s+{name}\b|impl\b[^{{;]*\b{name}\b)",
            code, re.M,
        ):
            end = min(i for i in (code.find("{", match.end()), code.find(";", match.end()), len(code)) if i >= 0)
            spans.append((match.start(), balanced(code, end) if code[end:end + 1] == "{" else end + 1))
        if not spans:
            raise SystemExit(f"proofs.toml: no top-level item `{name}` to leave out")
        for start, end in spans:
            code = code[:start] + re.sub(r"[^\n]", " ", code[start:end]) + code[end:]
    return code


FUNCTION = r"(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?fn\s+\w+"


def checked_only(code: str) -> str:
    """``code`` with every function and `impl` block that Verus does not check
    blanked, inside a macro's rules too: those with neither `verus_verify` nor
    `verus_spec` on them, and in a block that has it, a function whose body
    Verus is told not to read."""

    def blank(start: int, end: int) -> None:
        nonlocal code
        code = code[:start] + re.sub(r"[^\n]", " ", code[start:end]) + code[end:]

    ghost = proof_spans(code) + [(m.start(), balanced(code, m.start(1))) for m in BLOCK.finditer(code)]
    at = 0
    for item in re.finditer(rf"^[ \t]*(?P<item>impl\b|{FUNCTION})", code, re.M):
        start = item.start("item")
        if start < at or any(first <= start < last for first, last in ghost):
            continue
        brace = code.index("{", item.end())
        at = balanced(code, brace)
        above, attributes = attributes_above(code, start)
        if not re.search(r"\bverus_(?:verify|spec)\b", attributes):
            blank(above, at)
            continue
        inside = [start] if item.group("item") != "impl" else [
            m.start("item") for m in re.finditer(rf"^[ \t]*(?P<item>{FUNCTION})", code[:at], re.M) if m.start() > brace
        ]
        for function in inside:
            above, attributes = attributes_above(code, function)
            if re.search(r"\bverifier::external(?:_body)?\b", attributes):
                blank(above, balanced(code, code.index("{", function)))
    return code


def attributes_above(code: str, start: int) -> tuple[int, str]:
    """Where the attributes on the item at ``start`` begin, and their text."""
    first = start
    while (before := code[:first].rstrip()).endswith("]"):
        depth, i = 0, len(before)
        while i > 0:
            i -= 1
            depth += (before[i] in CLOSE) - (before[i] in OPEN)
            if depth == 0:
                break
        if not before[:i].rstrip().endswith("#"):
            break
        first = before[:i].rstrip().rindex("#")
    return first, code[first:start]


def lines_of(text: str, unproved: list[str] | None = None) -> tuple[int, int]:
    """A source's (code, proof) lines: blank lines, comments, its test module,
    the code Verus does not check and the items named in ``unproved`` left
    out. Without ``unproved``, every line of code counts."""
    code = code_only(text)
    if unproved is not None:
        code = checked_only(without(code, unproved))
    tests = re.search(r"^#\[cfg\(test\)\]\s*\n(?:#\[.*\]\s*\n)*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{", code, re.M)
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
        covered, ghost = lines_of(text, entry.get("unproved", []))
        rest = lines_of(text)[0] - covered
        print(f"{entry['file']}: {covered} covered code lines, {ghost} proof lines, {rest} code lines not proved")
        code, proof, outside = code + covered, proof + ghost, outside + rest
    print(f"proof to covered code: {proof} to {code}, {proof / max(code, 1):.2f} ({outside} code lines not proved are left out)")
    for crate in crates:
        result = crate.proof
        print(verdict_line(crate.name, result))
        for f in sorted(result["functions"], key=lambda f: -f["time-micros"])[:10]:
            print(f"  {f['time-micros'] / 1e6:6.2f} s  rlimit {f['rlimit']:>9}  {f['def-path']}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("steps", nargs="*", metavar="step", help=f"{', '.join(STEPS)} (default: these) or measure")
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
        crates = Crate.all(ROOT, config["crates"], toolchain)
    errors = []
    for step in steps:
        if step == "trust":
            found = trust_errors(ROOT)
        elif step == "retired":
            found = retired_errors(ROOT, config["mutant"])
        elif step == "format":
            found = format_errors(ROOT)
        elif step == "verify":
            found = verify_errors(crates, args.seeds, frozenset(config["without_proofs"]))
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
