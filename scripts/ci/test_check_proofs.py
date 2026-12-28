"""Tests for check_proofs.py: python3 -m unittest test_check_proofs (from scripts/ci)."""

import shutil
import tempfile
import tomllib
import unittest
import unittest.mock as mock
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
fn admit(w: &mut Window) { w.admit(1); }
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

    def test_a_precondition_is_its_callers_unless_private(self):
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
        self.assertEqual(
            cp.trusted_in(text), [("precondition", "asks", "self.inv()"), ("precondition", "inside", "self.inv()")]
        )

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
            "{\n    a\n}\npub fn g() { requires(1); }\npub(super) proof fn h() requires false, {}\n"
            "pub(crate) exec fn i(x: u64)\n    requires\n        x < 3,\n{\n}\n"
            "pub(in crate::a) fn j(x: u64)\n    requires\n        x < 4,\n{\n}\n"
            "fn k(x: u64)\n    requires\n        x < 5,\n{\n}\n}\n"
        )
        self.assertEqual(cp.trusted_in(attribute), [("precondition", "f", 'self.inv(), forall|i: int| 0 <= i < 3 ==> f(i, "x")')])
        self.assertEqual(
            cp.trusted_in(signature),
            [("precondition", "f", "a < 3, g(S { a })"), ("precondition", "i", "x < 3"), ("precondition", "j", "x < 4")],
        )

    def test_a_precondition_is_read_from_a_block_inside_a_module(self):
        """Astra on #440: only a block that starts its line was read."""
        for bound in ("3", "2"):
            inline = (
                "mod inner {\n    use super::*;\n\n    verus! {\n\n    pub(crate) exec fn i(x: u64)\n        requires\n"
                f"            x < {bound},\n    {{\n    }}\n\n    }} // verus!\n}}\n"
            )
            self.assertEqual(cp.trusted_in(inline), [("precondition", "inner::i", f"x < {bound}")])

    def test_a_block_inside_a_module_is_formatted(self):
        with tempfile.TemporaryDirectory() as name:
            source = Path(name) / "crates" / "c" / "src" / "lib.rs"
            source.parent.mkdir(parents=True)
            for text, asked in (("mod inner {\n    verus! {\n    }\n}\n", 1), ("// verus! {\nmod inner {}\n", 0)):
                source.write_text(text, encoding="utf-8")
                with mock.patch.object(cp, "run", return_value=mock.Mock(returncode=0)) as run:
                    self.assertEqual(cp.format_errors(Path(name)), [])
                self.assertEqual(run.call_count, asked, text)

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

    def test_what_no_proof_reads_is_not_covered(self):
        """Astra on #439: `recovery.rs` counted types that no contract
        names as covered."""
        path = "crates/coord-consensus/src/recovery.rs"
        text = (cp.ROOT / path).read_text(encoding="utf-8")
        with (cp.ROOT / "proofs/proofs.toml").open("rb") as manifest:
            measured = tomllib.load(manifest)["measured"]
        unproved = next(entry["unproved"] for entry in measured if entry["file"] == path)
        covered = cp.lines_of(text, unproved)
        for item in (
            "pub enum RecoveryError {\n",
            "pub(crate) struct SelectionCounts {\n",
            "pub(crate) trait Checks {\n",
        ):
            self.assertEqual(text.count(item), 1, item)
            self.assertEqual(cp.lines_of(text.replace(item, item + "    more,\n"), unproved)[0], covered[0], item)

    def test_code_verus_does_not_check_is_not_covered(self):
        """Astra on #431: `ids.rs` counted the decoders and formatters inside
        its macros as covered code."""
        path = "crates/coord-types/src/ids.rs"
        text = (cp.ROOT / path).read_text(encoding="utf-8")
        covered, every = cp.lines_of(text, []), cp.lines_of(text)
        self.assertLess(covered[0], every[0])
        for unproved, line in (
            ("            pub fn from_be_slice(bytes: &[u8]) -> Result<Self, DecodeError> {\n", "                f();\n"),
            ("            pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {\n", "                f();\n"),
            ("            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {\n", "                f();\n"),
        ):
            self.assertIn(unproved, text)
            longer = text.replace(unproved, unproved + line)
            self.assertEqual(cp.lines_of(longer, []), covered, unproved)
            self.assertGreater(cp.lines_of(longer)[0], every[0])
        proved = "            pub const fn advance(&mut self) -> Result<Self, CounterOverflow> {\n"
        self.assertEqual(cp.lines_of(text.replace(proved, proved + "                f();\n"), [])[0], covered[0] + 1)
        block = (
            "#[cfg_attr(verus_keep_ghost, verus_verify)]\nimpl T {\n"
            "    fn f() {\n    }\n"
            "    /// Not read.\n    #[cfg_attr(\n        verus_keep_ghost,\n        verifier::external\n    )]\n    fn g() {\n        h();\n    }\n"
            "}\n"
        )
        self.assertEqual(cp.lines_of(block, [])[0], 4)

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
        self.assertEqual(cp.lines_of(text, ["T", "u"]), (1, 0))
        with self.assertRaisesRegex(SystemExit, "no top-level item `gone`"):
            cp.lines_of(text, ["gone"])
        self.assertEqual(cp.lines_of("//! Proofs.\nuse super::*;\nverus! {\nspec fn f() -> bool { true }\n}\n"), (0, 4))


class DifferenceTests(unittest.TestCase):
    def named(self, text: str) -> list[str]:
        return sorted(cp.differences(cp.code_only(text), text))

    def test_ghost_code_and_unproved_derives_are_no_difference(self):
        self.assertEqual(self.named("""
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
coord_types::verus_serde!(T);
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Serialize))]
struct T {
    #[cfg(verus_keep_ghost)]
    seen: Ghost<Set<u64>>,
    #[cfg_attr(not(verus_keep_ghost), serde(with = "x::y", skip(z)))]
    held: u64,
}
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec(r => ensures r, f(1, 2)), verus::trusted, verifier::external_body)]
fn f() {
    #[cfg(verus_keep_ghost)]
    proof! { assert(true); }
    #[cfg(test)]
    g();
}
"""), [])

    def test_code_only_one_side_reads_is_a_difference(self):
        for text, name in (
            ("fn f() {\n    #[cfg(not(verus_keep_ghost))]\n    g();\n}\n", "f"),
            ("fn f() {\n    #[cfg(verus_keep_ghost)]\n    return 1;\n}\n", "f"),
            ("fn f() {\n    if cfg!(any(test, verus_keep_ghost)) { return }\n}\n", "f"),
            ("fn f() {}\n#[cfg(not(verus_keep_ghost))]\nfn g() {}\n", "g"),
            ("#[cfg_attr(not(verus_keep_ghost), derive(PartialEq))]\nstruct T;\n", "T"),
            ("#[cfg_attr(verus_keep_ghost, derive(PartialEq))]\nstruct T;\n", "T"),
            ('#[cfg_attr(verus_keep_ghost, path = "other.rs")]\nmod m;\n', "m"),
            ("#[cfg(all(unix, verus_keep_ghost))]\nuse a::b;\nfn g() {}\n", "use a::b;"),
        ):
            self.assertEqual(len(self.named(text)), 1, text)
            if name[0] != "u":
                self.assertEqual(self.named(text), [name])

    def test_a_cfg_condition_is_read_whole(self):
        """Astra on #431: a condition nested before the flag hid it, and what
        came after the flag could change unseen."""

        def of(condition: str, rest: str = "return") -> dict[str, str]:
            text = f"fn f() {{\n    if cfg!({condition}) {{ {rest} }}\n}}\nfn g() {{}}\n"
            return cp.differences(cp.code_only(text), text)

        self.assertEqual(list(of("all(not(test), verus_keep_ghost)")), ["f"])
        self.assertNotEqual(of("any(verus_keep_ghost, test)"), of("any(verus_keep_ghost, unix)"))
        self.assertNotEqual(of("verus_keep_ghost"), of("verus_keep_ghost", "g()"))
        self.assertEqual(of("all(not(test), unix)"), {})

    def test_every_place_the_flag_can_stand_is_read(self):
        """Astra on #431: only `cfg!` with parentheses was read, and no inner
        attribute. The last three are a macro's argument, `cfg_select!` and
        another of the flags Verus sets."""
        inner = "#![cfg(not(verus_keep_ghost))]"
        for text, names in (
            ("fn f() -> bool { cfg![verus_keep_ghost] }\nfn g() {}\n", ["f"]),
            ("fn f() -> bool { cfg! { verus_keep_ghost } }\nfn g() {}\n", ["f"]),
            ("fn f() -> bool { core::cfg ! (verus_keep_ghost) }\nfn g() {}\n", ["f"]),
            (f"fn g() {{}}\nmod m {{ {inner} pub fn f() {{}} }}\n", ["m"]),
            (f"mod m {{\n    fn g() {{}}\n    fn f(a: [u8; 4]) {{\n        {inner}\n        a;\n    }}\n}}\n", ["m::f"]),
            (f"fn f() {{\n    g();\n    {{ {inner} }}\n}}\n", ["f"]),
            (f"#[inline]\nimpl A for B {{\n    {inner}\n}}\n", ["<B as A>"]),
            (f"//! A module.\n{inner}\nfn f() {{}}\n", ["module"]),
            ("#![cfg_attr(not(verus_keep_ghost), allow(dead_code))]\nfn f() {}\n", ["module"]),
            ("fn g() {}\nwhen!(verus_keep_ghost, fn f() {});\n", ["module"]),
            ("fn f() -> u8 { cfg_select! { verus_keep_ghost => 1, _ => 2 } }\n", ["f"]),
            ("fn f() -> bool { cfg!(verus_only) }\n", ["f"]),
        ):
            self.assertEqual(self.named(text), names, text)

    def test_a_function_that_ends_before_the_flag_is_not_the_one_around_it(self):
        """Astra on #431: the last `fn` before a `cfg!` was taken for the one
        around it, and what the build runs could change unseen."""
        for flag in ("cfg!(verus_keep_ghost)", "cfg_select! { verus_keep_ghost => true, _ => false }"):

            def of(result: int) -> dict[str, str]:
                text = f"fn select() -> u8 {{\n    fn production() -> u8 {{ {result} }}\n    if {flag} {{ 0 }} else {{ production() }}\n}}\n"
                return cp.differences(cp.code_only(text), text)

            self.assertEqual(list(of(1)), ["select"])
            self.assertNotEqual(of(1), of(2))

    def test_all_of_a_module_an_inner_attribute_leaves_out_is_compared(self):
        def of(body: str) -> dict[str, str]:
            text = f"mod m {{ #![cfg(not(verus_keep_ghost))] fn f() {{ {body} }} }}\n"
            return cp.differences(cp.code_only(text), text)

        self.assertNotEqual(of("a()"), of("b()"))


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
        self.assertEqual(self.errors(source, self.ENTRY), ["crates/c/src/lib.rs: axiom `m::one` is not in proofs/trust.toml"])

    def test_methods_of_one_name_have_an_entry_each(self):
        def source(of_a: str, of_b: str, generics: str = "", types: str = "") -> str:
            return "".join(
                f"impl{generics} {name}{types} {{\n#[cfg_attr(v, verus_spec(requires {asks}))]\npub fn of(&self) {{}}\n}}\n"
                for name, asks in (("A", of_a), ("B", of_b))
            )

        a, b, c = (
            f'[[trust]]\nfile = "crates/c/src/lib.rs"\nkind = "precondition"\nwhy = "w"\n[trust.requires]\n"{name}" = "{asks}"\n'
            for name, asks in (("A::of", "a()"), ("B::of", "b()"), ("B::of", "c()"))
        )
        self.assertEqual(self.errors(source("a()", "b()"), a + b), [])
        self.assertEqual(self.errors(source("a()", "b()"), b + a), [])
        self.assertEqual(
            self.errors(source("a()", "b()"), a), ["crates/c/src/lib.rs: precondition `B::of` is not in proofs/trust.toml"]
        )
        (error,) = self.errors(source("a()", "b()"), a + c)
        self.assertIn("list it as\n  b()\nin place of\n  c()", error)
        # Astra on #433: the two methods' callers now owe something else.
        errors = self.errors(source("b()", "a()"), a + b)
        self.assertEqual(len(errors), 2, errors)
        for name, error in zip("AB", errors):
            self.assertIn(f"precondition `{name}::of` is not what proofs/trust.toml says it is", error)
        # And with an `=` in the types' bounds, which once cut the types off.
        bound = ("<T: Iterator<Item = u8>>", "<T>")
        a, b = (entry.replace("::of", "<T>::of") for entry in (a, b))
        self.assertEqual(self.errors(source("a()", "b()", *bound), a + b), [])
        errors = self.errors(source("b()", "a()", *bound), a + b)
        self.assertEqual(len(errors), 2, errors)
        for name, error in zip("AB", errors):
            self.assertIn(f"precondition `{name}<T>::of` is not what proofs/trust.toml says it is", error)

    def test_a_name_is_a_path(self):
        code = """
fn free() { f0; }
mod m {
    impl<T: Fn(u8) -> u8, const N: usize> Holder<T> where T: Copy { fn get() { f1; } }
    impl<'a> From<&'a A> for b::B { fn from() { fn inner() { f2; } } }
}
verus! { impl C { proof fn p() { if x { f3; } } } }
impl<F: Fn(Vec<u8>) -> u8, const N: usize = { 1 + 1 }> Tr<{ N }> for D<F, [u8; 2]> where F: Fn() -> u8 { fn w() { f4; } }
verus! {
fn a() {}
fn b() -> (r: u8)
    ensures
        if x { y } else { z },
{ f5; }
}
f6;
"""
        paths = ["free", "m::Holder<T>::get", "m::<b::B as From<&'a A>>::from::inner", "C::p", "<D<F, [u8; 2]> as Tr<{ N }>>::w", "b", "module"]
        for i, path in enumerate(paths):
            self.assertEqual(cp.path_of(code, code.index(f"f{i}")), path)
        with self.assertRaisesRegex(ValueError, "no end to what starts with"):
            cp.item_after("impl<T: A<u8> B<T> { fn of() {} }", 0)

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
            listed = tomllib.loads((root / "proofs" / "trust.toml").read_text(encoding="utf-8"))["trust"]
            for crate in {Path(entry["file"]).parts[1] for entry in listed}:
                shutil.copytree(cp.ROOT / "crates" / crate / "src", root / "crates" / crate / "src")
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
            self.assertIn("precondition `Outbox::is_durable` is not what proofs/trust.toml says it is", errors[0])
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
        order = "        obeys_cmp_concrete_eq::<[u8; N]>(),\n"
        for file, old, new, name in (
            ("coord-types/src/laws/trusted.rs", order, f"{order}        false,\n", "module"),
            ("coord-core/src/outbox.rs", "        r@.no_duplicates(),\n", "        r@.no_duplicates(),\n        r@.len() == 0,\n", "waiting_on"),
            ("coord-core/src/outbox.rs", "        .map(|(_, order)| *order)\n", "        .map(|_| 0)\n", "waiting_on"),
        ):
            errors = self.repository_with(f"crates/{file}", old, new)
            self.assertEqual(len(errors), 1, errors)
            self.assertIn(f"trusted `{name}` is not what proofs/trust.toml says it is", errors[0])

    def test_code_only_a_build_has_is_compared(self):
        """What Verus proves is what ships only if both read the same code."""
        old = "        self.newly_failed = false;\n"
        errors = self.repository_with(
            "crates/coord-core/src/outbox.rs", old, f"        #[cfg(not(verus_keep_ghost))]\n        self.stale_completions = 0;\n{old}"
        )
        self.assertEqual(len(errors), 1, errors)
        self.assertIn("differs `Outbox::release` is not what proofs/trust.toml says it is", errors[0])


class RetiredTests(unittest.TestCase):
    GROUP = """[[retired]]
file = "crates/a/tests/t.rs"
properties = ["S3"]
proof = ["crates/a/src/t/proof.rs::theorem"]
premises = "None."
remains = ["crates/a/src/t.rs::tests::kept"]
tests = [{ name = "gone", checked = "A thing.", control = "m" }]
"""

    KEPT = "#[cfg(test)]\nmod tests {\n    /// Why.\n    #[test]\n    fn kept() {}\n}\n"

    def errors(self, toml: str, tests: str = "fn helper() {}\n", source: str = KEPT) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, text in {
                "proofs/retired.toml": toml,
                "crates/a/tests/t.rs": tests,
                "crates/a/src/t.rs": source,
                "crates/a/src/t/proof.rs": "proof fn theorem<T>(x: T) {}\n// fn remark()\n",
            }.items():
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            return cp.retired_errors(root, [{"name": "m", "crate": "a"}, {"name": "other", "crate": "b"}])

    def test_a_retired_test_with_what_stands_in_for_it_passes(self):
        self.assertEqual(self.errors(self.GROUP), [])

    def test_a_retired_test_that_is_still_there_fails(self):
        self.assertIn("still there", self.errors(self.GROUP, "#[test]\nfn gone() {}\n")[0])
        self.assertEqual(self.errors(self.GROUP, "// fn gone()\n"), [])

    def test_a_retired_test_whose_whole_file_went_passes(self):
        self.assertEqual(self.errors(self.GROUP.replace("tests/t.rs", "tests/no.rs")), [])

    def test_each_missing_stand_in_fails(self):
        for old, new, said in [
            ("::theorem", "::remark", "proof crates/a/src/t/proof.rs::remark is not there"),
            ("proof.rs::theorem", "other.rs::theorem", "is not there"),
            ("::kept", "::lost", "remains crates/a/src/t.rs::tests::lost is not there"),
            ('"m"', '"n"', "no mutant n of a"),
            ('"m"', '"other"', "no mutant other of a"),
            ('"S3"', '"S10"', "no property S10"),
            ('["S3"]', "[]", "no property none"),
            ('"None."', '" "', "its proof and its premises"),
            ('["crates/a/src/t/proof.rs::theorem"]', "[]", "its proof and its premises"),
        ]:
            with self.subTest(new=new, said=said):
                found = self.errors(self.GROUP.replace(old, new))
                self.assertEqual(len(found), 1)
                self.assertIn(said, found[0])

    def test_a_function_is_named_by_the_type_it_is_of(self):
        source = self.KEPT + "impl<T> A<T> {\n    fn new(x: T) {}\n}\nimpl B {\n    fn new() {}\n}\n"
        proof = "crates/a/src/t/proof.rs::theorem"
        for name, said in [("A<T>::new", None), ("B::new", None), ("new", "is not there"), ("C::new", "is not there")]:
            with self.subTest(name=name):
                found = self.errors(self.GROUP.replace(proof, f"crates/a/src/t.rs::{name}"), source=source)
                self.assertEqual([said in e for e in found], [] if said is None else [True])
        twice = source + "impl B {\n    #[cfg(any())]\n    fn new() {}\n}\n"
        found = self.errors(self.GROUP.replace(proof, "crates/a/src/t.rs::B::new"), source=twice)
        self.assertIn("names 2 functions", found[0])

    def test_what_remains_must_be_a_test_that_runs(self):
        for old, new in [
            ("#[test]\n", ""),
            ("#[test]\n", "#[test]\n    #[ignore = \"slow\"]\n"),
            ("#[test]\n", "#[test]\n    #[cfg(any())]\n"),
            ("#[test]\n", '#[cfg_attr(feature = "f", test)]\n'),
            ("#[cfg(test)]\n", '#[cfg(all(test, feature = "f"))]\n'),
            ("#[cfg(test)]\n", '#![cfg(feature = "f")]\nuse a::b;\n#[cfg(test)]\n'),
            ("mod tests {\n", 'mod tests {\n    #![cfg(\n        feature = "f"\n    )]\n    use a::b;\n'),
        ]:
            with self.subTest(new=new):
                self.assertNotEqual(self.KEPT, source := self.KEPT.replace(old, new))
                self.assertIn("not a test that always runs", self.errors(self.GROUP, source=source)[0])
        beside = 'mod other {\n    #![cfg(feature = "f")]\n}\n'
        for source in (self.KEPT.replace("#[test]", "#[tokio::test]"), beside + self.KEPT):
            self.assertEqual(self.errors(self.GROUP, source=source), [])

    def test_a_test_listed_twice_fails(self):
        self.assertIn("listed twice", self.errors(self.GROUP + self.GROUP)[0])


class MutantTests(unittest.TestCase):
    def test_a_mutants_text_must_occur_once(self):
        mutant = {"name": "m", "file": "f.rs", "old": "a", "new": "b"}
        self.assertEqual(cp.mutate("xax", [mutant]), "xbx")
        self.assertEqual(cp.mutate("xay", [mutant, {**mutant, "old": "x", "new": "a"}]), "aby")
        for text in ("x", "aa"):
            with self.assertRaisesRegex(ValueError, "not once"):
                cp.mutate(text, [mutant])

    SOURCE = """
#[spec(ensures one)]
fn f() { a; b }
impl T {
    fn g() { c; d }
}
impl U {
    fn g() { e; }
}
impl<'a> V<'a> {
    fn g() { j; }
}
macro_rules! counter {
    ($n:tt) => { impl $n { fn up() { h; i; } } };
}
"""

    def batches(self, *mutants: tuple[str, str, list[str]]) -> list[list[str]]:
        with tempfile.TemporaryDirectory() as tmp:
            crate = object.__new__(cp.Crate)
            crate.dir = Path(tmp)
            (crate.dir / "src").mkdir()
            (crate.dir / "src" / "f.rs").write_text(self.SOURCE, encoding="utf-8")
            entries = [{"name": n, "file": "f.rs", "old": old, "new": "", "fails": fails} for n, old, fails in mutants]
            return [[m["name"] for m in batch] for batch in cp.batches(crate, entries)]

    def test_mutants_of_other_functions_share_a_copy(self):
        self.assertEqual(
            self.batches(("1", "a;", ["f::f"]), ("2", "b", ["f::f"]), ("3", "c;", ["f::T::g"]), ("4", "d", ["f::T::g"])),
            [["1", "3"], ["2", "4"]],
        )

    def test_a_mutant_that_may_change_another_functions_verdict_goes_alone(self):
        for alone in (
            ("1", "ensures one", ["f::f"]),
            ("1", "a;", ["f::T::g"]),
            ("1", "a;", ["f::f", "f::T::g"]),
            ("1", "b }\nimpl T {", ["f::f"]),
        ):
            self.assertEqual(self.batches(alone, ("2", "c;", ["f::T::g"])), [["2"], ["1"]], alone)

    def test_two_mutants_of_a_macros_body_do_not_share_a_copy(self):
        """Astra on #433: one body, and each named another function made from
        it, so the first one's failure passed for the second's."""
        self.assertEqual(self.batches(("1", "h;", ["f::A::up"]), ("2", "i;", ["f::B::up"])), [["1"], ["2"]])

    def test_a_mutant_of_another_types_method_goes_alone(self):
        self.assertEqual(
            self.batches(("1", "c;", ["f::U::g"]), ("2", "e;", ["f::U::g"]), ("3", "d", ["f::T::g"])), [["2", "3"], ["1"]]
        )

    def test_a_method_of_a_type_with_a_lifetime_is_named_as_in_the_source(self):
        self.assertEqual(cp.unlifetimed("f::V::<'a>::g"), "f::V::g")
        self.assertEqual(cp.unlifetimed("<f::T as core::cmp::Ord>::cmp"), "<f::T as core::cmp::Ord>::cmp")
        self.assertEqual(self.batches(("1", "j;", ["f::V::g"]), ("2", "a;", ["f::f"])), [["1", "2"]])

    def test_the_repositorys_mutants_apply(self):
        config = tomllib.loads((cp.ROOT / "proofs" / "proofs.toml").read_text(encoding="utf-8"))
        names = [m["name"] for m in config["mutant"]]
        self.assertEqual(len(names), len(set(names)))
        for mutant in config["mutant"]:
            self.assertIn(mutant["crate"], config["crates"])
            self.assertTrue(mutant["fails"], mutant["name"])
            source = cp.ROOT / "crates" / mutant["crate"] / "src" / mutant["file"]
            text = source.read_text(encoding="utf-8")
            self.assertNotEqual(cp.mutate(text, [mutant]), text)

    def result(self, **changes) -> dict:
        return {"read": True, "failed": [], "log": "", "wall_s": 0.0, **changes}

    def verdict(self, *results: dict, mutants: int = 1) -> list[str]:
        """`batch_errors` for a crate whose verdicts are ``results`` in turn,
        with a mutant for each of the functions f0, f1 and on."""
        with tempfile.TemporaryDirectory() as tmp:
            crate = object.__new__(cp.Crate)
            crate.name, crate.dir, left = "c", Path(tmp), list(results)
            (crate.dir / "src").mkdir()
            (crate.dir / "src" / "f.rs").write_text("0 1", encoding="utf-8")
            crate.verify = lambda src, extra, cheating: left.pop(0)
            errors = cp.batch_errors(
                crate, [{"name": f"m{i}", "file": "f.rs", "old": f"{i}", "new": "b", "fails": [f"f{i}"]} for i in range(mutants)]
            )
            self.assertEqual(left, [])
            return errors

    def test_what_must_fail_is_verified_wherever_it_is(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp)
            (src / "a" / "b").mkdir(parents=True)
            for file in ("a.rs", "a/b.rs", "a/b/c.rs"):
                (src / file).touch()
            for fails, modules in (
                (["a::b::f"], {"a::b"}),
                (["a::b::T::f"], {"a::b"}),
                (["a::b::inline::f"], {"a::b"}),
                (["a::b::c::f", "a::g"], {"a", "a::b::c"}),
                (["f"], {"a::b"}),
                (["<a::T as core::cmp::Ord>::cmp"], {"a::b"}),
                (["<a::T as core::cmp::Ord>::cmp", "a::g"], {"a", "a::b"}),
            ):
                self.assertEqual(cp.modules_of(src, {"file": "a/b.rs", "fails": fails}), modules, fails)

    def test_a_module_that_uses_nothing_of_its_crate_is_read_alone(self):
        with tempfile.TemporaryDirectory() as tmp:
            crate = object.__new__(cp.Crate)
            crate.name, crate.dir, read = "c", Path(tmp), []
            (crate.dir / "src" / "m").mkdir(parents=True)
            for file, text in (("lib.rs", "mod m;\nmod n;\n"), ("m.rs", "mod f;\n"), ("m/f.rs", "x"), ("m/g.rs", "")):
                (crate.dir / "src" / file).write_text(text, encoding="utf-8")

            def verify(src, extra, cheating):
                read.append(((src / "lib.rs").read_text(encoding="utf-8"), (src / "m/f.rs").read_text(encoding="utf-8"), extra))
                return self.result(failed=["m::g::l"])

            crate.verify = verify
            mutant = {"name": "1", "file": "m/f.rs", "old": "x", "new": "y", "fails": ["m::g::l"], "alone": "m"}
            self.assertEqual(cp.batch_errors(crate, [mutant]), [])
            only = ("--num-threads=2", "--verify-only-module=m::g")
            self.assertEqual(read, [("#![no_std]\nmod m;\n", "y", only)])

    def test_a_mutant_that_verifies_or_that_verus_cannot_read_is_not_caught(self):
        self.assertIn("still verifies", self.verdict(self.result())[0])
        self.assertIn("still verifies", self.verdict(self.result(failed=["g"]))[0])
        self.assertIn("could not read it", self.verdict(self.result(read=False, failed=["f0"]))[0])
        self.assertEqual(self.verdict(self.result(failed=["f0", "g"])), [])

    def test_each_mutant_of_a_batch_is_judged(self):
        self.assertEqual(self.verdict(self.result(failed=["f0", "f1"]), mutants=2), [])
        (error,) = self.verdict(self.result(failed=["f0"]), mutants=2)
        self.assertIn("m1 is not caught", error)

    def test_a_batch_that_verus_cannot_read_is_taken_apart(self):
        (error,) = self.verdict(self.result(read=False), self.result(failed=["f0"]), self.result(read=False), mutants=2)
        self.assertIn("m1: Verus could not read it", error)

    def test_a_source_that_does_not_compile_is_not_read(self):
        verdict = {"encountered-error": False, "encountered-vir-error": False, "verified": 3, "errors": 0}
        self.assertTrue(cp.was_read(verdict))
        self.assertTrue(cp.was_read(verdict | {"encountered-error": True, "errors": 1}))
        self.assertFalse(cp.was_read(verdict | {"encountered-error": True, "verified": 0}))
        self.assertFalse(cp.was_read(verdict | {"encountered-vir-error": True}))
        self.assertFalse(cp.was_read({}))


class CrateTests(unittest.TestCase):
    def crate(self, name: str, ok: bool, *proved: cp.Crate) -> cp.Crate:
        crate = object.__new__(cp.Crate)
        crate.name, crate.lib, crate.proved, crate.target = name, name, list(proved), Path(self.tmp.name)
        result = {"ok": ok, "verified": 1, "rejected": 0, "failed": [], "functions": [], "smt_ms": 0, "wall_s": 0.0, "log": "why"}
        crate.verify = lambda extra: result
        return crate

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_a_crate_on_an_unproved_one_is_not_checked(self):
        below = self.crate("below", False)
        above = self.crate("above", True, below)
        self.assertEqual(
            cp.verify_errors([below, above], 0),
            ["below does not verify:\nwhy", "above is not checked: it depends on below, which does not verify"],
        )
        errors = cp.mutant_errors([below, above], [{"name": "m", "crate": "above"}])
        self.assertEqual(errors, ["no mutant is checked: below does not verify"])
        below = self.crate("below", True)
        self.assertEqual(cp.verify_errors([below, self.crate("above", True, below)], 0), [])

    def test_the_crates_are_listed_after_those_they_depend_on(self):
        config = tomllib.loads((cp.ROOT / "proofs" / "proofs.toml").read_text(encoding="utf-8"))
        for at, name in enumerate(config["crates"]):
            manifest = tomllib.loads((cp.ROOT / "crates" / name / "Cargo.toml").read_text(encoding="utf-8"))
            self.assertFalse(set(config["crates"][at:]) & set(manifest["dependencies"]), name)


if __name__ == "__main__":
    unittest.main()
