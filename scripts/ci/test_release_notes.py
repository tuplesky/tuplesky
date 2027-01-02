"""Tests for scripts/build/release_notes.py: what a release's page says."""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "build" / "release_notes.py"
sys.path.insert(0, str(SCRIPT.parent))
import release_notes  # noqa: E402

OLD = "# Notes\n\nNewest first.\n\n## one\n\nfirst\n"


class ReleaseNotes(unittest.TestCase):
    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.repo = Path(held.name)
        self.git("init", "-q")

    def git(self, *args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false",
                        "-c", "tag.gpgsign=false", *args], cwd=self.repo, check=True, stdout=subprocess.DEVNULL)

    def commit(self, text, tag=None):
        path = self.repo / release_notes.NOTES
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "notes")
        if tag:
            self.git("tag", "-a", tag, "-m", tag)

    def notes(self, tag="v2.0.0"):
        return subprocess.run([sys.executable, SCRIPT, "HEAD", tag], cwd=self.repo, capture_output=True, text=True,
                              env=dict(os.environ, GITHUB_REPOSITORY="o/r"))

    def test_only_what_is_new_since_the_last_release(self):
        self.commit(OLD, tag="v1.0.0")
        # A candidate is no release, and the release's own tag may be there.
        self.commit("# Notes\n\nNewest first.\n\n## two\n\nsecond\n\n## one\n\nfirst, reworded\n", tag="alpha-rc9")
        self.git("tag", "-a", "v2.0.0", "-m", "v2.0.0")
        out = self.notes()
        self.assertEqual(out.stdout, "# Notes\n\nNewest first.\n\n## two\n\nsecond\n\n")
        self.assertIn("new since v1.0.0", out.stderr)

    def test_the_first_release_has_all_of_it(self):
        self.commit(OLD)
        self.assertEqual(self.notes().stdout, OLD)

    def test_a_release_has_what_its_previews_had(self):
        self.commit(OLD, tag="v1.0.0")
        two = OLD.replace("## one", "## two\n\nsecond\n\n## one")
        self.commit(two, tag="v2.0.0-rc.1")
        self.commit(two.replace("## two", "## three\n\nthird\n\n## two"))
        self.assertIn("## three\n\nthird\n\n## two\n\nsecond\n", self.notes().stdout)
        preview = self.notes("v2.0.0-rc.2")
        self.assertIn("## three", preview.stdout)
        self.assertNotIn("## two", preview.stdout)
        self.assertIn("new since v2.0.0-rc.1", preview.stderr)

    def test_a_text_that_github_refuses_loses_its_oldest_entries(self):
        long = "x" * (release_notes.LIMIT // 2)
        self.commit(f"# Notes\n\n## three\n\n{long}\n\n## two\n\n{long}\n\n## one\n\nfirst\n")
        out = self.notes().stdout
        self.assertLess(len(out), release_notes.LIMIT)
        self.assertEqual([line for line in out.split("\n") if "x" * 9 not in line],
                         ["# Notes", "", "## three", "", "",
                          "The older entries are in the [release notes](https://github.com/o/r/blob/v2.0.0/"
                          "docs/operations/release-notes.md).", ""])

    def test_links_lead_to_the_files_of_the_tag(self):
        self.commit("## one\n\n[a](../a.md#b) [c](c.md) [d](https://d.example) [e](#e)\n")
        base = "https://github.com/o/r/blob/v2.0.0/docs/operations/"
        self.assertEqual(self.notes().stdout,
                         f"## one\n\n[a]({base}../a.md#b) [c]({base}c.md) [d](https://d.example) [e](#e)\n")


if __name__ == "__main__":
    unittest.main()
