"""Tests for bench_manifest.py: python3 -m unittest test_bench_manifest (from scripts/ci)."""

import argparse
import datetime as dt
import json
import os
import tempfile
import unittest

import bench_manifest as bm


def op(ts, worker, kind, f):
    return f"2026-12-14 {ts}{{GMT}}\tINFO\t[jepsen worker {worker}] jepsen.print: {worker}\t:{kind}\t:{f}\tnil\n"


def history(ops_per_s):
    """Two workers over 10 s, from 12:00:00, ok reads at ops_per_s overall."""
    lines = []
    n = int(ops_per_s * 10)
    for i in range(n):
        t = dt.datetime(2026, 12, 14, 12, 0, 0) + dt.timedelta(seconds=10 * i / n)
        ts = t.strftime("%H:%M:%S,") + f"{t.microsecond // 1000:03d}"
        lines.append(op(ts, i % 2, "invoke", "read"))
        lines.append(op(ts, i % 2, "ok", "read"))
    lines.append(op("12:00:10,000", 0, "invoke", "read"))
    lines.append(op("12:00:10,000", 0, "ok", "read"))
    return lines


def epoch(h, m, s):
    return dt.datetime(2026, 12, 14, h, m, s, tzinfo=dt.timezone.utc).timestamp()


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ws = os.path.join(self.tmp.name, "ws")

    def tearDown(self):
        self.tmp.cleanup()

    def store(self, system, stamp, rate, valid="true", exit_code="0", tls=None):
        root = "jepsen/tuplesky/store/tuplesky" if system == "tuplesky" else "etcd-test/store/etcd"
        path = os.path.join(self.ws, root, stamp)
        os.makedirs(os.path.join(path, "n1"))
        with open(os.path.join(path, "jepsen.log"), "w") as f:
            f.writelines(history(rate))
        with open(os.path.join(path, "results.edn"), "w") as f:
            f.write(f"{{:workload {{:valid? {valid}}},\n :valid? {valid}}}\n")
        with open(os.path.join(path, "test-exit"), "w") as f:
            f.write(exit_code + "\n")
        if tls is not None:
            with open(os.path.join(path, "n1", "etcd.log"), "w") as f:
                f.write('{"listen-client-urls":["%s://10.80.1.11:2379"]}\n' % ("https" if tls else "http"))
        return path

    def samples(self):
        d = os.path.join(self.tmp.name, "hosts-cpu")
        os.makedirs(d)
        # n1: 2 busy cores (200 jiffies a second) over 12:00:00..12:00:10.
        with open(os.path.join(d, "n1.log"), "w") as f:
            for s in range(0, 11):
                busy, idle = 200 * s, 600 * s
                f.write(f"{epoch(12, 0, s):.3f} cpu  {busy} 0 0 {idle} 0 0 0 0 0 0\n")
        return d

    def manifest(self, **kw):
        env = os.path.join(self.tmp.name, "env.json")
        with open(env, "w") as f:
            json.dump({"SCENARIO": "throughput", "ETCD_VERSION": "3.6.6", "ETCD_TEST_REPO": "jepsen-io/etcd",
                       "UNRELATED": "x"}, f)
        a = argparse.Namespace(workspace=self.ws, env=env, out=None, plan=None, state=None, facts=None,
                               rtt=None, hosts_cpu=kw.get("hosts_cpu"), cluster="aws")
        return bm.build(a)

    def test_runs_ratios_and_the_eligibility_rule(self):
        self.store("tuplesky", "20261214T120000.000Z", 60)
        self.store("etcd", "20261214T121000.000Z", 50, tls=True)
        self.store("etcd", "20261214T122000.000Z", 80, tls=False)
        self.store("tuplesky", "20261214T123000.000Z", 40, valid="false")
        m = self.manifest(hosts_cpu=self.samples())
        self.assertEqual([r["label"] for r in m["runs"]], ["tuplesky", "etcd-tls", "etcd-plain", "tuplesky"])
        self.assertEqual([r["eligible"] for r in m["runs"]], [True, True, True, False])
        self.assertIn(":valid? false", m["runs"][3]["why_not"])
        self.assertEqual(m["settings"], {"SCENARIO": "throughput", "ETCD_VERSION": "3.6.6"})
        self.assertTrue(m["seed"].startswith("none"))
        [v] = m["verdict"]
        # The baseline is etcd with TLS, where it ran; the ineligible run is
        # left out of TupleSky's mean.
        self.assertEqual((v["clients"], v["baseline"], v["tuplesky_runs"], v["baseline_runs"]), (2, "etcd-tls", 1, 1))
        self.assertAlmostEqual(v["ratio"], v["tuplesky_completed_per_s"] / v["baseline_completed_per_s"], places=2)
        self.assertTrue(v["meets_or_beats"])
        first = m["runs"][0]
        self.assertEqual(first["busy_cores"], {"n1": 2.0})
        # 2 cores for 10 s over the run's completions.
        self.assertAlmostEqual(first["servers_cpu_ms_per_op"], 2 * 10 * 1000 / first["completed"], places=2)
        text = bm.markdown(m)
        self.assertIn("| 2 |", text)
        self.assertIn("no: `:valid? false`", text)

    def test_without_tls_the_plain_baseline_and_no_samples(self):
        self.store("tuplesky", "20261214T120000.000Z", 40)
        self.store("etcd", "20261214T121000.000Z", 50, tls=False)
        m = self.manifest()
        [v] = m["verdict"]
        self.assertEqual(v["baseline"], "etcd-plain")
        self.assertFalse(v["meets_or_beats"])
        self.assertNotIn("servers_cpu_ms_per_op", m["runs"][0])

    def test_busy_cores_needs_two_samples_inside_the_window(self):
        rows = [(10.0, 0, 0), (20.0, 1000, 4000)]
        self.assertIsNone(bm.busy_cores(rows, 11, 30))
        self.assertEqual(bm.busy_cores(rows, 0, 30), 1.0)


if __name__ == "__main__":
    unittest.main()
