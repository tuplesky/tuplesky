"""Tests for install_tools.py: python3 -m unittest test_install_tools (from scripts/ci)."""

import hashlib
import io
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

import install_tools as it


SOLVER = b"#!/bin/sh\necho solved\n"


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

    def install(self, tmp: Path, tools: str, option: str) -> Path:
        """Install a manifest's tools with ``option``; the bin directory."""
        manifest = tmp / "tools" / "manifest.toml"
        manifest.parent.mkdir(exist_ok=True)
        manifest.write_text("version = 1\n" + tools, encoding="utf-8")
        argv = [
            "install_tools.py",
            "--manifest", str(manifest),
            option,
            "--dest", str(tmp / "bin"),
            "--opt", str(tmp / "opt"),
            "--cache", str(tmp / "cache"),
        ]
        with mock.patch.object(sys, "argv", argv), mock.patch("sys.stdout", io.StringIO()):
            self.assertEqual(it.main(), 0)
        return tmp / "bin"

    def proof_tools(self, tmp: Path, solver_sha256: str) -> str:
        """A manifest of the proof group's three shapes: a zipped tree, a
        file it bundles, and a binary in a tar.xz."""
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            for name, mode, content in (
                ("tool/", 0o40755, b""),
                ("tool/run", 0o100755, b"#!/bin/sh\necho ran\n"),
                ("tool/solver", 0o100755, SOLVER),
                ("tool/data", 0o100644, b"data"),
            ):
                info = zipfile.ZipInfo(name)
                info.external_attr = mode << 16
                archive.writestr(info, content)
        tree = buf.getvalue()
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:xz") as tar:
            script = b"#!/bin/sh\necho formatted\n"
            f = tarfile.TarInfo("fmt/format")
            f.size = len(script)
            tar.addfile(f, io.BytesIO(script))
        binary = buf.getvalue()
        (tmp / "tree.zip").write_bytes(tree)
        (tmp / "fmt.tar.xz").write_bytes(binary)
        plat = it.current_platform()
        return (
            "[[tool]]\nname = \"tree\"\nversion = \"1\"\nkind = \"tree\"\ngroup = \"proofs\"\n"
            "command = \"tree-run\"\n"
            f"[[tool.download]]\nplatform = \"{plat}\"\nurl = \"{(tmp / 'tree.zip').as_uri()}\"\n"
            f"sha256 = \"{hashlib.sha256(tree).hexdigest()}\"\nmember = \"tool\"\nentry = \"run\"\n"
            "[[tool]]\nname = \"solver\"\nversion = \"2\"\nkind = \"bundled\"\nbundled_in = \"tree\"\n"
            "group = \"proofs\"\ncommand = \"tree-solver\"\n"
            f"[[tool.download]]\nplatform = \"{plat}\"\nsha256 = \"{solver_sha256}\"\nmember = \"solver\"\n"
            "[[tool]]\nname = \"format\"\nversion = \"3\"\ngroup = \"proofs\"\n"
            f"[[tool.download]]\nplatform = \"{plat}\"\nurl = \"{(tmp / 'fmt.tar.xz').as_uri()}\"\n"
            f"sha256 = \"{hashlib.sha256(binary).hexdigest()}\"\nmember = \"fmt/format\"\n"
        )

    def test_the_proof_group_installs_a_zipped_tree_what_it_bundles_and_a_tar_xz(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            tools = self.proof_tools(tmp, hashlib.sha256(SOLVER).hexdigest())
            bin_dir = self.install(tmp, tools, "--proofs")
            for command, printed in (("tree-run", "ran"), ("tree-solver", "solved"), ("format", "formatted")):
                out = subprocess.run([str(bin_dir / command)], capture_output=True, text=True, check=True)
                self.assertEqual(out.stdout, printed + "\n")
            self.assertFalse(os.access(tmp / "opt" / "tree-1" / "data", os.X_OK))

    def test_a_bundled_file_with_another_checksum_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            tools = self.proof_tools(tmp, hashlib.sha256(b"another").hexdigest())
            with self.assertRaisesRegex(SystemExit, "solver: checksum mismatch"):
                self.install(tmp, tools, "--proofs")
            self.assertFalse((tmp / "bin" / "tree-solver").exists())

    def test_a_group_installs_its_own_tools_alone(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            tools = self.proof_tools(tmp, hashlib.sha256(SOLVER).hexdigest())
            self.assertFalse(self.install(tmp, tools, "--models").exists())


if __name__ == "__main__":
    unittest.main()
