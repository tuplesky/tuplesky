"""Tests for install_tools.py: python3 -m unittest test_install_tools (from scripts/ci)."""

import hashlib
import io
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import install_tools as it


def tree_archive() -> bytes:
    """A gzipped tar with `tool/bin/run`, a script that prints `ran`."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name in ("tool", "tool/bin"):
            d = tarfile.TarInfo(name)
            d.type = tarfile.DIRTYPE
            d.mode = 0o755
            tar.addfile(d)
        script = b"#!/bin/sh\necho ran\n"
        f = tarfile.TarInfo("tool/bin/run")
        f.size = len(script)
        f.mode = 0o755
        tar.addfile(f, io.BytesIO(script))
    return buf.getvalue()


class RelativePathTests(unittest.TestCase):
    def test_relative_dest_and_opt_install_tools_that_run_from_anywhere(self):
        """Astra on #421: `--dest local/bin --opt local/opt` left Apalache's
        link dangling and TLC's wrapper naming a jar relative to the
        directory it was installed from."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            tree, jar = tree_archive(), b"not really a jar"
            files = {"tree.tgz": tree, "tool.jar": jar}
            for name, data in files.items():
                (tmp / name).write_bytes(data)
            plat = it.current_platform()
            manifest = tmp / "tools" / "manifest.toml"
            manifest.parent.mkdir()
            manifest.write_text(
                "version = 1\n"
                "[[tool]]\nname = \"tree\"\nversion = \"1\"\nkind = \"tree\"\ngroup = \"models\"\n"
                "command = \"tree-run\"\n"
                f"[[tool.download]]\nplatform = \"{plat}\"\nurl = \"{(tmp / 'tree.tgz').as_uri()}\"\n"
                f"sha256 = \"{hashlib.sha256(tree).hexdigest()}\"\nmember = \"tool\"\nentry = \"bin/run\"\n"
                "[[tool]]\nname = \"jarred\"\nversion = \"1\"\nkind = \"jar\"\ngroup = \"models\"\n"
                "command = \"jar-run\"\n"
                f"[[tool.download]]\nplatform = \"{plat}\"\nurl = \"{(tmp / 'tool.jar').as_uri()}\"\n"
                f"sha256 = \"{hashlib.sha256(jar).hexdigest()}\"\nmember = \"tool.jar\"\nentry = \"Main\"\n",
                encoding="utf-8",
            )
            work = tmp / "work"
            work.mkdir()
            argv = [
                "install_tools.py",
                "--manifest", str(manifest),
                "--models",
                "--dest", "local/bin",
                "--opt", "local/opt",
                "--cache", str(tmp / "cache"),
            ]
            cwd = os.getcwd()
            try:
                os.chdir(work)
                with mock.patch.object(sys, "argv", argv), mock.patch("sys.stdout", io.StringIO()):
                    self.assertEqual(it.main(), 0)
            finally:
                os.chdir(cwd)
            bin_dir = work / "local" / "bin"
            elsewhere = tmp / "elsewhere"
            elsewhere.mkdir()
            out = subprocess.run(
                [str(bin_dir / "tree-run")], cwd=elsewhere, capture_output=True, text=True, check=True
            )
            self.assertEqual(out.stdout, "ran\n")
            wrapper = (bin_dir / "jar-run").read_text(encoding="utf-8")
            jar_path = (work / "local" / "opt" / "jarred-1" / "tool.jar").resolve()
            self.assertIn(f"-cp '{jar_path}'", wrapper)
            self.assertTrue(jar_path.is_file())


if __name__ == "__main__":
    unittest.main()
