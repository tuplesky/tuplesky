"""Tests for jepsen_disk_check.py: python3 -m unittest test_jepsen_disk_check (from scripts/ci)."""

import os
import tempfile
import unittest

import jepsen_disk_check as dc

PREFIX = "INFO [2026-12-14 11:51:43,311] jepsen worker nemesis - jepsen.print :nemesis\t:info\t"
FULL = PREFIX + ':fill-disk\t{:node "n1", :size 2147483648, :free-before 2005819392, :free-after 0}\n'
CLEARED = PREFIX + ':clear-disk\t{:node "n1", :exited true, :stop-line true}\n'
BARRIER = "result=caught-up bound_s=60 waited_s=8.3 target=4413\nnode=n1 executed=4413 gap=0 fresh=yes running=yes\n"


class DiskCheckTests(unittest.TestCase):
    def store(self, d, log, barrier=BARRIER):
        with open(os.path.join(d, "jepsen.log"), "w") as f:
            f.write(PREFIX + ":fill-disk\tnil\n" + log)
        if barrier is not None:
            with open(os.path.join(d, "barrier.txt"), "w") as f:
                f.write(barrier)
        return dc.check(d)

    def test_a_run_that_filled_cleaned_up_and_kept_a_barrier(self):
        # As run 49275496441 logged it.
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(self.store(d, FULL + CLEARED), ([], []))

    def test_a_fill_that_left_space_free_proves_nothing(self):
        # Astra's first fixture: free space unchanged, then a cleanup and a
        # caught-up barrier.
        part = FULL.replace(":free-after 0}", ":free-after 2005819392}")
        with tempfile.TemporaryDirectory() as d:
            errors, _ = self.store(d, part + CLEARED)
        self.assertEqual(len(errors), 1)
        self.assertIn("left the filesystem with space free", errors[0])
        # A free count that only starts with 0 is not zero.
        with tempfile.TemporaryDirectory() as d:
            errors, _ = self.store(d, FULL.replace(":free-after 0}", ":free-after 01}") + CLEARED)
        self.assertEqual(len(errors), 1)

    def test_a_full_disk_without_a_barrier_proves_nothing(self):
        # Astra's second fixture: a full disk, a cleanup, no barrier.txt.
        with tempfile.TemporaryDirectory() as d:
            errors, _ = self.store(d, FULL + CLEARED, barrier=None)
        self.assertEqual(len(errors), 1)
        self.assertIn("wrote no barrier.txt", errors[0])

    def test_a_refused_fill_and_a_missing_cleanup(self):
        refused = PREFIX + ':fill-disk\t{:node "n1", :refused "the store is on overlay, not a tmpfs"}\n'
        with tempfile.TemporaryDirectory() as d:
            errors, _ = self.store(d, refused + PREFIX + ":clear-disk\t:nothing-filled\n")
        self.assertEqual(len(errors), 2)
        self.assertIn("was refused", errors[0])
        self.assertIn("no cleanup and restart", errors[1])
        with tempfile.TemporaryDirectory() as d:
            errors, _ = self.store(d, "")
        self.assertIn("fill never completed", errors[0])
        with tempfile.TemporaryDirectory() as d:
            self.assertIn("no jepsen.log", dc.check(d)[0][0])

    def test_a_voter_the_full_disk_never_stopped_is_warned(self):
        running = CLEARED.replace(":exited true, :stop-line true", ":exited false, :stop-line false")
        with tempfile.TemporaryDirectory() as d:
            errors, warnings = self.store(d, FULL + running)
        self.assertEqual(errors, [])
        self.assertEqual(len(warnings), 1)
        self.assertIn("still running at the cleanup", warnings[0])

    def test_main_exits_one_on_an_error(self):
        with tempfile.TemporaryDirectory() as d:
            self.store(d, FULL + CLEARED, barrier=None)
            self.assertEqual(dc.main(["x", d, "head"]), 1)
            with open(os.path.join(d, "barrier.txt"), "w") as f:
                f.write(BARRIER)
            self.assertEqual(dc.main(["x", d, "head"]), 0)


if __name__ == "__main__":
    unittest.main()
