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
    lines = ["2026-12-14 12:00:00,000{GMT}\tINFO\t[main] jepsen.core: Command line:\n",
             "lein run test --rate 0 --seed 11\n"]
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

    def labels(self, baseline, *runs):
        path = os.path.join(self.tmp.name, "labels.json")
        with open(path, "w") as f:
            json.dump({"baseline": baseline, "runs": [
                {"side": side, "step": step, "rep": rep, "store": os.path.realpath(store)}
                for side, step, rep, store in runs]}, f)
        return path

    def manifest(self, **kw):
        env = os.path.join(self.tmp.name, "env.json")
        with open(env, "w") as f:
            json.dump({"SCENARIO": "throughput", "ETCD_VERSION": "3.6.6", "ETCD_TEST_REPO": "jepsen-io/etcd",
                       "UNRELATED": "x"}, f)
        a = argparse.Namespace(workspace=self.ws, env=env, out=None, plan=None, state=None, facts=None,
                               rtt=None, hosts_cpu=kw.get("hosts_cpu"), labels=kw.get("labels"), cluster="aws")
        return bm.build(a)

    def test_runs_ratios_and_the_eligibility_rule(self):
        h1 = self.store("tuplesky", "20261214T120000.000Z", 60)
        e1 = self.store("etcd", "20261214T121000.000Z", 50, tls=True)
        p1 = self.store("etcd", "20261214T122000.000Z", 80, tls=False)
        h2 = self.store("tuplesky", "20261214T123000.000Z", 40, valid="false")
        labels = self.labels("etcd-tls", ("head", "30", 1, h1), ("etcd-tls", "30", 1, e1), ("etcd", "30", 1, p1),
                             ("head", "30", 2, h2))
        m = self.manifest(hosts_cpu=self.samples(), labels=labels)
        self.assertEqual([(r["side"], r["step"]) for r in m["runs"]],
                         [("head", "30"), ("etcd-tls", "30"), ("etcd", "30"), ("head", "30")])
        self.assertEqual([r["eligible"] for r in m["runs"]], [True, True, True, False])
        self.assertIn(":valid? false", m["runs"][3]["why_not"])
        self.assertEqual(m["settings"], {"SCENARIO": "throughput", "ETCD_VERSION": "3.6.6"})
        self.assertEqual([r["seed"] for r in m["runs"]], [11] * 4)
        self.assertEqual(m["verdict"]["baseline"], "etcd-tls")
        [v] = m["verdict"]["steps"]
        # The ineligible head and the plain etcd row are left out.
        self.assertEqual((v["step"], v["tuplesky_runs"], v["baseline_runs"]), ("30", 1, 1))
        self.assertAlmostEqual(v["ratio"], v["tuplesky_completed_per_s"] / v["baseline_completed_per_s"], places=2)
        self.assertTrue(v["meets_or_beats"])
        first = m["runs"][0]
        self.assertEqual(first["busy_cores"], {"n1": 2.0})
        # 2 cores for 10 s over the run's completions.
        self.assertAlmostEqual(first["servers_cpu_ms_per_op"], 2 * 10 * 1000 / first["completed"], places=2)
        text = bm.markdown(m)
        self.assertIn("| 30 |", text)
        self.assertIn("no: `:valid? false`", text)

    def test_a_secured_side_row_never_enters_the_baseline(self):
        # Under beside+tls+auth both the headline and the auth row serve
        # https; only the sweep's own label tells them apart (#408 review).
        h = self.store("tuplesky", "20261214T120000.000Z", 60)
        e = self.store("etcd", "20261214T121000.000Z", 80, tls=True)
        a = self.store("etcd", "20261214T122000.000Z", 20, tls=True)
        labels = self.labels("etcd-tls", ("head", "30", 1, h), ("etcd-tls", "30", 1, e), ("etcd-tlsauth", "30", 1, a))
        [v] = self.manifest(labels=labels)["verdict"]["steps"]
        self.assertEqual(v["baseline_runs"], 1)
        self.assertFalse(v["meets_or_beats"])
        self.assertLess(v["ratio"], 1)

    def test_missing_evidence_is_said(self):
        h = self.store("tuplesky", "20261214T120000.000Z", 40)
        e = self.store("etcd", "20261214T121000.000Z", 50, valid="false", tls=True)
        m = self.manifest(labels=self.labels("etcd-tls", ("head", "30", 1, h), ("etcd-tls", "30", 1, e)))
        [v] = m["verdict"]["steps"]
        self.assertNotIn("ratio", v)
        self.assertEqual(v["missing"], "etcd-tls: no eligible run")
        self.assertIn("etcd-tls: no eligible run", bm.markdown(m))
        # Without the sweep's labels, no verdict at all, and it says why.
        m = self.manifest()
        self.assertEqual(m["verdict"]["steps"], [])
        self.assertIn("no labels", m["verdict"]["missing"])
        self.assertIn("**No verdict:**", bm.markdown(m))
        self.assertNotIn("servers_cpu_ms_per_op", m["runs"][0])

    def test_busy_cores_needs_two_samples_inside_the_window(self):
        rows = [(10.0, 0, 0), (20.0, 1000, 4000)]
        self.assertIsNone(bm.busy_cores(rows, 11, 30))
        self.assertEqual(bm.busy_cores(rows, 0, 30), 1.0)


if __name__ == "__main__":
    unittest.main()
