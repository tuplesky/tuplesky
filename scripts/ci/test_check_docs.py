"""Tests for the documentation checker using synthetic documentation trees."""
from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path

import check_docs as cd

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]

PLAN = """# Plan

**Scope:** 2 implementation tasks with stable `task-*` identifiers.

| Task | Title | Direct prerequisites |
|---|---|---|
| <a id="task-02"></a>[task-02](../tuplesky-beta-prs-plan.md#task-02) | Second | task-01 |

| Task | Title | Direct prerequisites |
|---|---|---|
| <a id="task-01"></a>[task-01](../archive/tuplesky-alpha-prs-plan.md#task-01) | First | None |

See the [design](tuplesky-design.md#s2-1) and [readme](../../README.md).
"""

ARCHIVE = """# Archive

<a id="task-01"></a>
### task-01: First

**Prerequisites:** None.  
**Design:** Sections 1, 2.1.
"""

BETA = """# Beta

<a id="task-02"></a>
### task-02: Second

**Prerequisites:** task-01.  
**Design:** Sections 2.1.
"""

DESIGN = """# Design

<a id="s1"></a>
## 1. One

<a id="s2"></a>
## 2. Two

<a id="s2-1"></a>
### 2.1 Two point one

```mermaid
sequenceDiagram
    A->>B: hello
    B-->>A: reply #59; ok
```

```mermaid
flowchart TD
    X["quoted"] --> Y
```
"""


class Tree:
    def __init__(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "docs/design").mkdir(parents=True)
        (self.root / "docs/archive").mkdir()
        (self.root / "README.md").write_text("# readme\n[plan](docs/design/tuplesky-prs-plan.md#task-02)\n")
        self.plan = self.root / "docs/design/tuplesky-prs-plan.md"
        self.design = self.root / "docs/design/tuplesky-design.md"
        self.archive = self.root / "docs/archive/tuplesky-alpha-prs-plan.md"
        self.beta = self.root / "docs/tuplesky-beta-prs-plan.md"
        self.plan.write_text(PLAN)
        self.archive.write_text(ARCHIVE)
        self.beta.write_text(BETA)
        self.design.write_text(DESIGN)

    def run(self) -> int:
        return cd.main(["--root", str(self.root)])

    def cleanup(self):
        self.tmp.cleanup()


class DocsChecks(unittest.TestCase):
    def setUp(self):
        self.tree = Tree()

    def tearDown(self):
        self.tree.cleanup()

    def test_valid_tree_passes(self):
        self.assertEqual(self.tree.run(), 0)

    def test_broken_link_fails(self):
        self.tree.design.write_text(DESIGN + "\n[bad](missing.md)\n")
        self.assertEqual(self.tree.run(), 1)

    def test_missing_anchor_fails(self):
        self.tree.design.write_text(DESIGN + "\n[bad](#s9-9)\n")
        self.assertEqual(self.tree.run(), 1)

    def test_unknown_task_reference_fails(self):
        self.tree.design.write_text(DESIGN + "\nSee task-77.\n")
        self.assertEqual(self.tree.run(), 1)

    def test_retired_task_reference_is_allowed(self):
        self.tree.design.write_text(DESIGN + "\nFormer task-s05 is retired.\n")
        self.assertEqual(self.tree.run(), 0)

    def test_index_and_spec_prerequisite_mismatch_fails(self):
        self.tree.plan.write_text(PLAN.replace("| Second | task-01 |", "| Second | None |"))
        self.assertEqual(self.tree.run(), 1)

    def test_three_digit_prerequisite_mismatch_fails(self):
        # Only the three-digit id differs between the row and the entry.
        self.tree.beta.write_text(
            BETA.replace("**Prerequisites:** task-01.", "**Prerequisites:** task-01, task-d142.")
        )
        self.assertEqual(self.tree.run(), 1)

    def test_unknown_three_digit_task_reference_fails(self):
        self.tree.design.write_text(DESIGN + "\nSee task-d999.\n")
        self.assertEqual(self.tree.run(), 1)

    def test_title_mismatch_fails(self):
        self.tree.beta.write_text(BETA.replace("### task-02: Second", "### task-02: Other"))
        self.assertEqual(self.tree.run(), 1)

    def test_missing_prerequisite_task_fails(self):
        self.tree.beta.write_text(BETA.replace("**Prerequisites:** task-01.", "**Prerequisites:** task-09."))
        self.tree.plan.write_text(PLAN.replace("| Second | task-01 |", "| Second | task-09 |"))
        self.assertEqual(self.tree.run(), 1)

    def test_cycle_fails(self):
        self.tree.plan.write_text(PLAN.replace("| First | None |", "| First | task-02 |"))
        self.tree.archive.write_text(ARCHIVE.replace("**Prerequisites:** None.", "**Prerequisites:** task-02."))
        self.assertEqual(self.tree.run(), 1)

    def test_wrong_task_count_fails(self):
        self.tree.plan.write_text(PLAN.replace("**Scope:** 2 implementation", "**Scope:** 3 implementation"))
        self.assertEqual(self.tree.run(), 1)

    def test_missing_design_section_fails(self):
        self.tree.archive.write_text(ARCHIVE.replace("**Design:** Sections 1, 2.1.", "**Design:** Sections 1, 4.2."))
        self.assertEqual(self.tree.run(), 1)

    def test_spec_without_index_row_fails(self):
        row = next(line for line in PLAN.splitlines() if "[task-02]" in line)
        self.tree.plan.write_text(PLAN.replace(row + "\n", ""))
        self.assertEqual(self.tree.run(), 1)

    def errors(self) -> list[str]:
        report = cd.Report()
        cd.parse_plan(self.tree.plan, [self.tree.beta, self.tree.archive], report)
        return report.errors

    def test_a_row_that_links_to_the_wrong_file_fails(self):
        """The anchor exists there, so the link check alone passes it."""
        self.tree.plan.write_text(PLAN.replace(
            "(../archive/tuplesky-alpha-prs-plan.md#task-01)", "(../tuplesky-beta-prs-plan.md#task-01)"))
        self.tree.beta.write_text(BETA + '\n<a id="task-01"></a>\n')
        self.assertEqual(self.tree.run(), 1)
        self.assertTrue(any("task-01 links to tuplesky-beta-prs-plan.md" in e for e in self.errors()), self.errors())

    def test_a_row_without_its_own_anchor_fails(self):
        self.tree.plan.write_text(PLAN.replace('<a id="task-02"></a>', ""))
        self.assertTrue(any("task-02 is missing from the review index" in e for e in self.errors()), self.errors())

    def test_a_task_specified_in_both_files_fails(self):
        self.tree.archive.write_text(ARCHIVE + BETA.split("# Beta\n", 1)[1])
        self.assertTrue(any("duplicate specification for task-02" in e for e in self.errors()), self.errors())

    def test_a_specification_on_the_index_page_fails(self):
        self.tree.plan.write_text(PLAN + "\n### task-02: Second\n")
        self.assertTrue(any("specified on the index page" in e for e in self.errors()), self.errors())

    def test_a_missing_specification_file_fails(self):
        self.tree.beta.unlink()
        self.assertEqual(self.tree.run(), 1)

    def test_unescaped_semicolon_in_sequence_message_fails(self):
        self.tree.design.write_text(DESIGN.replace("reply #59; ok", "reply; ok"))
        self.assertEqual(self.tree.run(), 1)

    def test_unknown_mermaid_type_fails(self):
        self.tree.design.write_text(DESIGN.replace("flowchart TD", "flowchartx TD"))
        self.assertEqual(self.tree.run(), 1)

    def test_unbalanced_quote_fails(self):
        self.tree.design.write_text(DESIGN.replace('X["quoted"]', 'X["quoted]'))
        self.assertEqual(self.tree.run(), 1)


class MermaidRender(unittest.TestCase):
    """A render is retried once: a crash that passes on retry is not an
    error, and a block that fails both attempts is."""

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        self.calls = self.dir / "calls"

    def fake_mmdc(self, failures: int) -> str:
        """An mmdc that fails its first `failures` calls, then renders."""
        script = self.dir / "mmdc"
        script.write_text(
            "#!/bin/sh\n"
            f'echo x >> "{self.calls}"\n'
            f'if [ "$(wc -l < "{self.calls}")" -le {failures} ]; then\n'
            '  echo "Error: Protocol error (Target.closed)" >&2; exit 1\n'
            "fi\n"
            'while [ $# -gt 0 ]; do [ "$1" = "-o" ] && out="$2"; shift; done\n'
            'echo "<svg/>" > "$out"\n'
        )
        script.chmod(0o755)
        return str(script)

    def render(self, failures: int) -> cd.Report:
        report = cd.Report()
        cd.render_mermaid(self.fake_mmdc(failures), None, Path("doc.md"), 3, "flowchart TD\n  A --> B", report)
        return report

    def calls_made(self) -> int:
        return len(self.calls.read_text().splitlines())

    def test_a_render_that_passes_first_time_runs_once(self):
        self.assertEqual(self.render(0).errors, [])
        self.assertEqual(self.calls_made(), 1)

    def test_a_render_that_crashes_once_passes_on_retry(self):
        self.assertEqual(self.render(1).errors, [])
        self.assertEqual(self.calls_made(), 2)

    def test_a_render_that_fails_twice_is_an_error(self):
        errors = self.render(2).errors
        self.assertEqual(len(errors), 1)
        self.assertIn("mermaid render failed twice", errors[0])
        self.assertEqual(self.calls_made(), 2)


class RepositoryDocs(unittest.TestCase):
    def test_repository_documentation_passes(self):
        self.assertEqual(cd.main(["--root", str(REPO)]), 0)

    @unittest.skipUnless(shutil.which("mmdc"), "mermaid-cli not installed")
    def test_repository_mermaid_renders(self):
        self.assertEqual(cd.main(["--root", str(REPO), "--render"]), 0)


if __name__ == "__main__":
    unittest.main()
