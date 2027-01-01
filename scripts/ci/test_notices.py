"""Tests for scripts/build/notices.py: whose licences a release carries."""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "build"))
import notices  # noqa: E402

APACHE = "Apache License\n   Version 2.0, January 2004"


class Notices(unittest.TestCase):
    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = Path(held.name)

    def package(self, name, licence="MIT", source="registry", **files):
        root = self.root / name
        root.mkdir()
        for path, text in files.items():
            path = root / path.replace("__", "/")
            path.parent.mkdir(exist_ok=True)
            path.write_text(text)
        return {"id": name, "name": name, "version": "1.0.0", "license": licence, "source": source,
                "repository": None, "manifest_path": str(root / "Cargo.toml")}

    def test_only_what_is_linked_is_listed(self):
        needs = {"coordd": [("lib", None), ("tested", "dev"), ("builder", "build")], "lib": [("deep", None)],
                 "builder": [("compiler", None)]}
        names = ["coordd", "lib", "deep", "tested", "builder", "compiler", "other"]
        metadata = {
            "packages": [self.package(n, source=None if n in ("coordd", "other") else "registry") for n in names],
            "workspace_members": ["coordd", "other"],
            "resolve": {"nodes": [{"id": n, "deps": [{"pkg": p, "dep_kinds": [{"kind": k}]} for p, k in needs.get(n, [])]}
                                  for n in names]}}
        self.assertEqual([p["name"] for p in notices.linked(metadata, ["coordd"])], ["deep", "lib"])

    def test_a_text_is_given_once_for_all_that_carry_it(self):
        text = notices.notices([self.package("one", LICENSE="the text\nof it"),
                                self.package("two", **{"c__COPYING": "the  text of it\n", "license.rs": "fn x() {}"})])
        self.assertEqual(text.count("the text"), 1)
        self.assertIn("  one 1.0.0\n  two 1.0.0\n", text)
        self.assertIn("one 1.0.0: MIT, https://crates.io/crates/one/1.0.0", text)
        self.assertNotIn("fn x", text)

    def test_a_package_without_a_text_needs_it_from_another(self):
        bare = self.package("bare", licence="MIT OR Apache-2.0")
        with self.assertRaisesRegex(SystemExit, "bare 1.0.0 .* has no licence text"):
            notices.notices([bare])
        text = notices.notices([bare, self.package("whole", LICENSE=APACHE)])
        self.assertIn("bare 1.0.0: MIT OR Apache-2.0", text)
        with self.assertRaisesRegex(SystemExit, "only-mit"):
            notices.notices([self.package("only-mit"), self.package("apache", LICENSE=APACHE)])


if __name__ == "__main__":
    unittest.main()
