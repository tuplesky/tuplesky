"""Tests for check_proofs.py: python3 -m unittest test_check_proofs (from scripts/ci)."""

import shutil
import tempfile
import tomllib
import unittest
from pathlib import Path

import check_proofs as cp


class ReadingTests(unittest.TestCase):
    def test_comments_and_literals_are_blanked_and_lines_kept(self):
        text = "a /* x { /* y */ \n } */ b // assume(\nc \"assume(\\\"\" d r#\"admit(\" \"# e '{' f '\\'' <'g>\n"
        code = cp.code_only(text)
        self.assertEqual(len(code), len(text))
        self.assertEqual(code.count("\n"), text.count("\n"))
        self.assertEqual(code.split(), ["a", "b", "c", "d", "e", "f", "<'g>"])
        written = cp.code_only(text, literals=True)
        self.assertEqual(len(written), len(text))
        self.assertNotIn("assume(\n", written)
        self.assertIn("\"assume(\\\"\"", written)

    def test_each_assumption_is_found_by_kind_and_name(self):
        text = """
#![verus::trusted]
verus! {
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSeq(pub ids::Seq);
#[verifier(external_body)]
fn old_spelling() {}
#[cfg_attr(verus_keep_ghost, verus_verify(rlimit(2), external), verus_spec(ensures trusted()))]
fn macro_spelling() {}
#[verus_verify(rlimit(2))]
fn checked() {}
#[verifier::external]
impl Outbox { }
pub broadcast axiom fn axiom_order()
    ensures true,
;
pub uninterp spec fn number(s: Seq) -> nat;
pub assume_specification<T>[ Vec::<T>::new ] () -> (r: Vec<T>)
    ensures r@.len() == 0;
proof fn hidden() { assume(false); }
fn assume_nothing() { /* assume(false) */ }
}
#[cfg_attr(verus_keep_ghost, verus::trusted, verifier::external_body, verus_spec(r => ensures true))]
#[inline]
fn helper() {}
"""
        self.assertEqual(
            sorted((kind, name) for kind, name, _ in cp.trusted_in(text)),
            sorted([
                ("trusted", "module"),
                ("external_type_specification", "ids::Seq"),
                ("external_body", "ExSeq"),
                ("external_body", "old_spelling"),
                ("external", "macro_spelling"),
                ("external", "impl Outbox"),
                ("axiom", "axiom_order"),
                ("uninterp", "number"),
                ("assume_specification", "Vec::<T>::new"),
                ("assume", "hidden"),
                ("trusted", "helper"),
                ("external_body", "helper"),
            ]),
        )

    def test_only_a_public_functions_precondition_is_its_callers(self):
        spec = "#[cfg_attr(verus_keep_ghost, verus_spec(r => {} self.inv(), ensures true))]\n#[must_use]\n{} fn {}(&self) {{}}\n"
        text = "".join(
            spec.replace("{}", clause, 1).replace("{}", vis, 1).replace("{}", name, 1)
            for clause, vis, name in (
                ("requires", "pub", "asks"),
                ("ensures", "pub", "asks_nothing"),
                ("requires", "", "private"),
                ("requires", "pub(super)", "inside"),
            )
        )
        self.assertEqual(cp.trusted_in(text), [("precondition", "asks", "self.inv()")])

    def test_a_precondition_is_read_whole_from_an_attribute_or_a_signature(self):
        attribute = (
            "#[cfg_attr(verus_keep_ghost, verus_spec(r =>\n"
            "    requires\n"
            "        self.inv(), // The invariant.\n"
            "        forall|i: int| 0 <= i < 3 ==> f(i, \"x\"),\n"
            "    ensures ({ let requires_not = 1; r }),\n"
            "))]\npub fn f(&self) {}\n"
        )
        signature = (
            "verus! {\npub exec fn f(a: u64) -> (r: u64)\n    requires\n        a < 3,\n        g(S { a }),\n"
            "{\n    a\n}\npub fn g() { requires(1); }\npub(super) proof fn h() requires false, {}\n}\n"
        )
        self.assertEqual(cp.trusted_in(attribute), [("precondition", "f", 'self.inv(), forall|i: int| 0 <= i < 3 ==> f(i, "x")')])
        self.assertEqual(cp.trusted_in(signature), [("precondition", "f", "a < 3, g(S { a })")])

    def test_a_member_named_like_a_clause_does_not_end_one(self):
        """Astra on #428: `send.requires` ended the clause, so a bound on it
        could be tightened without a change to what was read."""
        for member in ("send.requires", "send\n    .requires", "send. /* The barriers. */ requires", "send.r#requires"):
            for bound in ("2", "1"):
                asked = f"self.inv(), {member}@.len() <= {bound}"
                expected = [("precondition", "f", " ".join(cp.code_only(asked).split()))]
                self.assertEqual(
                    cp.trusted_in(f"#[verus_spec(requires {asked}, ensures true)]\npub fn f() {{}}\n"), expected, member
                )
                self.assertEqual(
                    cp.trusted_in(f"verus! {{\npub fn f()\n    requires\n        {asked},\n    ensures\n        true,\n{{\n}}\n}}\n"),
                    expected, member,
                )

    def test_trusted_codes_digest_changes_with_the_code_alone(self):
        def stated(text: str) -> list[str]:
            return [content for kind, _, content in cp.trusted_in(text) if kind == "trusted"]

        module = "#![verus::trusted]\nverus! {\npub axiom fn one()\n    ensures true,\n;\n}\n"
        self.assertEqual(stated(module), stated("// Why.\n" + module.replace("    ", "\t")))
        self.assertNotEqual(stated(module), stated(module.replace("true", "false")))
        function = '#[verus::trusted]\n#[verifier::external_body]\nfn f() -> u64 {\n    g("a")\n}\nfn g() {}\n'
        self.assertEqual(stated(function), stated(function.replace("fn g() {}", "fn h() {}")))
        for old, new in (("external_body", "external"), ('"a"', '"b"'), ("u64", "u32")):
            self.assertNotEqual(stated(function), stated(function.replace(old, new)), old)
        self.assertEqual(stated("#[verus::trusted]\npub struct S { a: u64 }\nfn f() {}\n"), [""])

    def test_proof_lines_are_told_from_code_lines(self):
        plain, proof = cp.lines_of(
            "use std::fmt;\n"
            "\n"
            "#[cfg(verus_keep_ghost)]\n"
            "use vstd::prelude::*;\n"
            "// A comment.\n"
            "struct S {\n"
            "    a: u64,\n"
            "    #[cfg(verus_keep_ghost)]\n"
            "    seen: Ghost<nat>,\n"
            "}\n"
            "#[cfg_attr(verus_keep_ghost, verus_spec(r =>\n"
            "    ensures true,\n"
            "))]\n"
            "fn f() {\n"
            "    #[cfg(verus_keep_ghost)]\n"
            "    proof! {\n"
            "        lemma();\n"
            "    }\n"
            "    g();\n"
            "}\n"
            "#[cfg(test)]\n"
            "mod tests {\n"
            "    fn h() {}\n"
            "}\n"
        )
        self.assertEqual((plain, proof), (7, 11))
        text = (
            "fn f() {\n}\n#[derive(Debug)]\npub struct T {\n    a: u64,\n}\n"
            "impl T {\n    fn g() {}\n}\nimpl Default for T {\n}\npub const fn u() {}\nstruct Tail;\n"
        )
        self.assertEqual(cp.lines_of(text), (13, 0))
        self.assertEqual(cp.lines_of(text, ["T", "u"]), (3, 0))
        with self.assertRaisesRegex(SystemExit, "no top-level item `gone`"):
            cp.lines_of(text, ["gone"])
        self.assertEqual(cp.lines_of("//! Proofs.\nuse super::*;\nverus! {\nspec fn f() -> bool { true }\n}\n"), (0, 4))


class TrustTests(unittest.TestCase):
    def errors(self, source: str, trust: str) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "crates" / "c" / "src").mkdir(parents=True)
            (root / "proofs").mkdir()
            (root / "crates" / "c" / "src" / "lib.rs").write_text(source, encoding="utf-8")
            (root / "proofs" / "trust.toml").write_text(trust, encoding="utf-8")
            return cp.trust_errors(root)

    SOURCE = "verus! {\npub axiom fn one();\n}\n"
    ENTRY = '[[trust]]\nfile = "crates/c/src/lib.rs"\nkind = "axiom"\nnames = ["one"]\nwhy = "it is"\n'

    def test_a_listed_assumption_passes(self):
        self.assertEqual(self.errors(self.SOURCE, self.ENTRY), [])

    def test_an_unlisted_assumption_fails(self):
        source = self.SOURCE + "verus! {\nproof fn f() { assume(false); }\n}\n"
        self.assertEqual(self.errors(source, self.ENTRY), ["crates/c/src/lib.rs: assume `f` is not in proofs/trust.toml"])

    def test_a_second_assumption_of_one_name_fails(self):
        source = "verus! {\npub axiom fn one();\nmod m { pub axiom fn one(); }\n}\n"
        self.assertEqual(self.errors(source, self.ENTRY), ["crates/c/src/lib.rs: axiom `one` is not in proofs/trust.toml"])

    def test_an_entry_the_sources_do_not_have_fails(self):
        self.assertEqual(self.errors("verus! {\n}\n", self.ENTRY), ["trust.toml: crates/c/src/lib.rs has no axiom `one`"])

    def test_an_entry_without_a_reason_fails(self):
        errors = self.errors(self.SOURCE, self.ENTRY.replace("it is", " "))
        self.assertEqual(errors, ["trust.toml: crates/c/src/lib.rs axiom ['one'] gives no reason"])

    def test_a_source_verus_does_not_read_is_left_alone(self):
        self.assertEqual(self.errors("fn admit_by() { admit(1); }\n", ""), [])

    def test_the_repositorys_trust_is_listed(self):
        self.assertEqual(cp.trust_errors(cp.ROOT), [])

    def repository_with(self, file: str, old: str, new: str) -> list[str]:
        """The trust errors of the repository with one source changed."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "proofs").mkdir()
            shutil.copy(cp.ROOT / "proofs" / "trust.toml", root / "proofs")
            shutil.copytree(cp.ROOT / "crates" / "coord-core" / "src", root / "crates" / "coord-core" / "src")
            path = root / file
            text = path.read_text(encoding="utf-8")
            self.assertEqual(text.count(old), 1)
            path.write_text(text.replace(old, new), encoding="utf-8")
            return cp.trust_errors(root)

    def test_a_listed_precondition_made_stronger_fails(self):
        """Astra on #428: only the function's name was compared, so a second
        condition on `is_durable`, which leaves out the case of a barrier
        that failed and then completed, passed."""
        ensures = "        ensures r == self.seen().contains(*barrier),\n"
        for source in (
            f"        requires self.inv(), self.failures().dom().is_empty(),\n{ensures}",
            f"        requires\n            self.failures().dom().is_empty(),\n            self.inv(),\n{ensures}",
        ):
            errors = self.repository_with(
                "crates/coord-core/src/outbox.rs", f"        requires self.inv(),\n{ensures}", source
            )
            self.assertEqual(len(errors), 1, errors)
            self.assertIn("precondition `is_durable` is not what proofs/trust.toml says it is", errors[0])
            self.assertIn("self.failures().dom().is_empty()", errors[0])

    def test_a_bound_on_a_sends_requires_is_compared(self):
        old = "            old(self).next_order() < u64::MAX,\n"
        seen = []
        for bound in ("2", "1"):
            errors = self.repository_with(
                "crates/coord-core/src/outbox.rs", old, f"{old}            send.requires@.len() <= {bound},\n"
            )
            self.assertEqual(len(errors), 1, errors)
            self.assertIn(f"send.requires@.len() <= {bound}", errors[0])
            seen += errors
        self.assertNotEqual(*seen)

    def test_a_listed_assumption_made_stronger_fails(self):
        for file, old, new, name in (
            ("outbox/trusted.rs", "        number(r) == 0,\n", "        number(r) == 0,\n        false,\n", "module"),
            ("outbox.rs", "        r@.no_duplicates(),\n", "        r@.no_duplicates(),\n        r@.len() == 0,\n", "waiting_on"),
            ("outbox.rs", "        requires: send.requires,\n", "        requires: Vec::new(),\n", "effect"),
        ):
            errors = self.repository_with(f"crates/coord-core/src/{file}", old, new)
            self.assertEqual(len(errors), 1, errors)
            self.assertIn(f"trusted `{name}` is not what proofs/trust.toml says it is", errors[0])


class MutantTests(unittest.TestCase):
    def test_a_mutants_text_must_occur_once(self):
        mutant = {"name": "m", "file": "f.rs", "old": "a", "new": "b"}
        self.assertEqual(cp.mutate("xax", mutant), "xbx")
        for text in ("x", "aa"):
            with self.assertRaisesRegex(ValueError, "not once"):
                cp.mutate(text, mutant)

    def test_the_repositorys_mutants_apply(self):
        config = tomllib.loads((cp.ROOT / "proofs" / "proofs.toml").read_text(encoding="utf-8"))
        names = [m["name"] for m in config["mutant"]]
        self.assertEqual(len(names), len(set(names)))
        for mutant in config["mutant"]:
            self.assertIn(mutant["crate"], config["crates"])
            self.assertTrue(mutant["fails"], mutant["name"])
            source = cp.ROOT / "crates" / mutant["crate"] / "src" / mutant["file"]
            text = source.read_text(encoding="utf-8")
            self.assertNotEqual(cp.mutate(text, mutant), text)

    def result(self, **changes) -> dict:
        return {"read": True, "failed": [], "log": "", "wall_s": 0.0, **changes}

    def verdict(self, result: dict) -> str | None:
        """`mutant_error` for a crate whose verdict is ``result``."""
        with tempfile.TemporaryDirectory() as tmp:
            crate = object.__new__(cp.Crate)
            crate.dir = Path(tmp)
            (crate.dir / "src").mkdir()
            (crate.dir / "src" / "f.rs").write_text("a", encoding="utf-8")
            crate.verify = lambda src, extra: result
            return cp.mutant_error(crate, {"name": "m", "file": "f.rs", "old": "a", "new": "b", "fails": ["f"]})

    def test_a_mutant_that_verifies_or_that_verus_cannot_read_is_not_caught(self):
        self.assertIn("still verifies", self.verdict(self.result()))
        self.assertIn("still verifies", self.verdict(self.result(failed=["g"])))
        self.assertIn("could not read it", self.verdict(self.result(read=False, failed=["f"])))
        self.assertIsNone(self.verdict(self.result(failed=["f", "g"])))


if __name__ == "__main__":
    unittest.main()
