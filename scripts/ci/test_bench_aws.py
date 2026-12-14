"""Tests for bench_aws.py: python3 -m unittest test_bench_aws (from scripts/ci).

The plan's tests need nothing installed. The up/down tests run against
moto's mocked EC2 where boto3 and moto are installed (benchmark.yml's dry
run installs them); elsewhere they are skipped, and say so."""

import contextlib
import datetime as dt
import io
import json
import os
import tempfile
import unittest

import bench_aws as ba

try:
    import boto3
    from moto import mock_aws
except ImportError:  # pragma: no cover - the dry run has them
    boto3 = mock_aws = None

class Groups:
    """An EC2 client with placement groups kept in a dict, as moto has none."""

    def __init__(self, ec2, groups, placed):
        self._ec2, self._groups, self.placed = ec2, groups, placed

    def __getattr__(self, name):
        return getattr(self._ec2, name)

    def create_placement_group(self, GroupName, Strategy, TagSpecifications):
        self._groups[GroupName] = {"GroupName": GroupName, "Strategy": Strategy,
                                   "Tags": TagSpecifications[0]["Tags"]}

    def describe_placement_groups(self, Filters=()):
        out = list(self._groups.values())
        for f in Filters:
            key = f["Name"][len("tag:"):]
            out = [g for g in out if any(t["Key"] == key and t["Value"] in f["Values"] for t in g["Tags"])]
        return {"PlacementGroups": out}

    def delete_placement_group(self, GroupName):
        del self._groups[GroupName]

    def run_instances(self, **kw):
        # moto drops a placement's group: kept beside the groups.
        self.placed.append(kw["Placement"].get("GroupName"))
        return self._ec2.run_instances(**kw)


NOW = dt.datetime(2026, 12, 14, 12, 0, tzinfo=dt.timezone.utc)
KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl jepsen-control"


def plan(shape="lan", regions=("us-east-1",), nodes=5, max_hours=3.0, transfer=0.0, **kw):
    return ba.make_plan(kw.get("run_id", "gh-1-1"), shape, list(regions), nodes, "c6id.2xlarge", "c6i.4xlarge",
                        max_hours, transfer, ba.load_prices(), now=NOW)


class PlanTests(unittest.TestCase):
    def test_a_lan_run_is_one_subnet_with_fixed_addresses(self):
        p = plan()
        self.assertEqual([r["name"] for r in p["regions"]], ["us-east-1"])
        self.assertEqual(p["regions"][0]["subnets"], [{"index": 0, "cidr": "10.80.1.0/24"}])
        self.assertEqual([(h["name"], h["ip"]) for h in p["hosts"]],
                         [("control", "10.80.1.10"), ("n1", "10.80.1.11"), ("n2", "10.80.1.12"),
                          ("n3", "10.80.1.13"), ("n4", "10.80.1.14"), ("n5", "10.80.1.15")])
        self.assertEqual(p["expires"], "2026-12-14T15:15:00Z")

    def test_a_wan_run_places_nodes_round_robin_as_the_simulated_profile_does(self):
        p = plan("wan", ba.WAN_REGIONS, transfer=100)
        where = {h["name"]: (p["regions"][h["region"]]["name"], h["subnet"], h["ip"]) for h in p["hosts"]}
        self.assertEqual(where["control"], ("us-east-1", 0, "10.80.1.10"))
        self.assertEqual(where["n1"], ("us-east-1", 0, "10.80.1.11"))
        self.assertEqual(where["n2"], ("us-west-2", 0, "10.81.1.12"))
        self.assertEqual(where["n3"], ("eu-west-1", 0, "10.82.1.13"))
        self.assertEqual(where["n4"], ("us-east-1", 1, "10.80.2.14"))
        self.assertEqual(where["n5"], ("us-west-2", 1, "10.81.2.15"))
        self.assertEqual([len(r["subnets"]) for r in p["regions"]], [2, 2, 1])

    def test_the_ceiling_runs_every_host_to_its_own_end_with_the_margin(self):
        p = plan(max_hours=2.0)
        hours = 2 + ba.SLACK_MINUTES / 60
        prices = ba.load_prices()["instance_usd_per_hour"]["us-east-1"]
        self.assertAlmostEqual(p["cost"]["instances_usd"],
                               round((5 * prices["c6id.2xlarge"] + prices["c6i.4xlarge"]) * hours, 2))
        self.assertGreater(p["cost"]["ceiling_usd"], p["cost"]["instances_usd"] * 1.2)
        self.assertGreater(plan("wan", ba.WAN_REGIONS, transfer=100)["cost"]["transfer_usd"], 2.0)

    def test_the_spend_cap_refuses_a_run_that_could_cost_more(self):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as err:
            code = ba.main(["plan", "--run-id", "gh-1-1", "--shape", "lan", "--regions", "us-east-1",
                            "--max-hours", "3", "--spend-cap", "5"])
        self.assertEqual(code, 3)
        self.assertIn("above the spend cap of $5.00; nothing was created", err.getvalue())
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(ba.main(["plan", "--run-id", "gh-1-1", "--shape", "lan", "--regions", "us-east-1",
                                      "--max-hours", "3", "--spend-cap", "50"]), 0)

    def test_what_the_plan_refuses(self):
        for kw in ({"shape": "lan", "regions": ("us-east-1", "us-west-2")},
                   {"shape": "wan", "regions": ("us-east-1", "us-east-1", "eu-west-1")},
                   {"nodes": 4}, {"max_hours": 12}, {"run_id": "a b"},
                   {"regions": ("ap-south-1",)}):
            with self.assertRaises(ba.PlanError, msg=kw):
                plan(**kw)
        with self.assertRaises(ba.PlanError):
            ba.make_plan("r", "lan", ["us-east-1"], 5, "x9.huge", "c6i.4xlarge", 1, 0, ba.load_prices(), now=NOW)

    def test_descriptions_are_in_the_characters_ec2_takes(self):
        # CreateSecurityGroup's GroupDescription and IpRange's Description
        # (the EC2 API reference); moto takes anything.
        for d in (ba.SG_DESCRIPTION, ba.HOSTS_DESCRIPTION, ba.RUNNER_DESCRIPTION):
            self.assertRegex(d, r"^[a-zA-Z0-9 ._\-:/()#,@\[\]+=&;{}!$*]{1,255}$")
        # And no description is written inline instead.
        with open(ba.__file__) as f:
            self.assertNotRegex(f.read(), r"Description\"?\s*[=:]\s*[\"']")

    def test_user_data_names_every_host_and_ends_the_instance(self):
        p = plan()
        text = ba.user_data(p, p["hosts"][1], KEY)
        self.assertNotRegex(text, r"@@[A-Z_]+@@")
        self.assertIn("NAME='n1'", text)
        self.assertIn("ROLE='node'", text)
        self.assertIn("MAX_MINUTES='180'", text)
        self.assertIn("10.80.1.10 control\n10.80.1.11 n1\n", text)
        self.assertIn(KEY + "\nKEY\n", text)
        self.assertLess(text.index('shutdown -h "+$MAX_MINUTES"'), text.index("apt_get update"))
        self.assertLess(len(text.encode()), 16 * 1024)


    def test_a_fractional_run_waits_as_long_as_its_hosts_live(self):
        p = plan(max_hours=0.75)
        self.assertEqual(p["max_minutes"], 45)
        self.assertIn("MAX_MINUTES='45'", ba.user_data(p, p["hosts"][0], KEY))
        # The live job's wait reads the plan's minutes, not whole hours.
        wf = os.path.join(os.path.dirname(ba.__file__), "..", "..", ".github", "workflows", "benchmark.yml")
        with open(wf) as f:
            text = f.read()
        self.assertIn("jq -er '.max_minutes' \"$BENCH/plan.json\"", text)
        self.assertIn("max_minutes * 60", text)
        self.assertNotIn("MAX_HOURS%", text)


class PolicyTests(unittest.TestCase):
    """The role's policies as docs/operations/aws-benchmark.md gives them."""

    def policies(self):
        doc = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "docs", "operations",
                           "aws-benchmark.md")
        with open(doc) as f:
            text = f.read()
        blocks = [json.loads(b.split("```", 1)[0]) for b in text.split("```json\n")[1:]]
        trust = next(b for b in blocks if b["Statement"][0]["Action"] == "sts:AssumeRoleWithWebIdentity")
        perms = next(b for b in blocks if b is not trust)
        return trust, perms

    def test_only_the_environment_assumes_the_role(self):
        trust, _ = self.policies()
        cond = trust["Statement"][0]["Condition"]["StringEquals"]
        self.assertEqual(cond["token.actions.githubusercontent.com:sub"],
                         "repo:tuplesky/tuplesky:environment:aws-benchmark")
        self.assertEqual(cond["token.actions.githubusercontent.com:aud"], "sts.amazonaws.com")

    def test_tags_only_as_created_deletes_only_the_runs_own_and_only_in_its_regions(self):
        _, perms = self.policies()
        for st in perms["Statement"]:
            actions = st["Action"] if isinstance(st["Action"], list) else [st["Action"]]
            cond = st["Condition"]
            self.assertEqual(st["Effect"], "Allow")
            self.assertEqual(sorted(cond["StringEquals"]["aws:RequestedRegion"]), sorted(ba.WAN_REGIONS), st["Sid"])
            if "ec2:CreateTags" in actions:
                # Alone, and only beside the calls that create what it tags.
                self.assertEqual(actions, ["ec2:CreateTags"])
                self.assertIn("RunInstances", cond["StringEquals"]["ec2:CreateAction"])
            if any(a.startswith(("ec2:Delete", "ec2:Terminate", "ec2:Detach")) for a in actions):
                self.assertEqual(cond["StringLike"], {f"aws:ResourceTag/{ba.TAG}": "gh-*"})
                self.assertTrue(all(a.startswith(("ec2:Delete", "ec2:Terminate", "ec2:Detach")) for a in actions))
        everything = [a for st in perms["Statement"] for a in (st["Action"] if isinstance(st["Action"], list)
                                                                 else [st["Action"]])]
        self.assertTrue(all(a.startswith("ec2:") for a in everything))
        # Every call bench_aws.py makes is allowed by name or by Describe*.
        with open(ba.__file__) as f:
            src = f.read()
        import re
        calls = set(re.findall(r"\.((?:create|delete|terminate|run|attach|detach|authorize|accept|modify)_[a-z_]+)\(", src))
        named = {"ec2:" + "".join(w.title() for w in c.split("_")) for c in calls}
        self.assertTrue(named, calls)
        self.assertLessEqual(named - {"ec2:CreateTags"}, set(everything))


@unittest.skipUnless(mock_aws is not None, "boto3 and moto are not installed (benchmark.yml's dry run has them)")
class AwsTests(unittest.TestCase):
    """up and down against moto's EC2: what is made, its tags, and that down
    leaves nothing of the run, and nothing of another run touched."""

    def setUp(self):
        self.mock = mock_aws()
        self.mock.start()
        # moto has no placement groups: kept here, per region.
        self.groups, self.placed = {}, []
        real = ba.client

        def client(region, session=None):
            return Groups(real(region, session), self.groups.setdefault(region, {}), self.placed)

        ba.client = client
        self.addCleanup(setattr, ba, "client", real)
        os.environ.update({"AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing",
                           "AWS_DEFAULT_REGION": "us-east-1"})
        self.dir = tempfile.TemporaryDirectory()
        self.state = os.path.join(self.dir.name, "state.json")

    def tearDown(self):
        self.dir.cleanup()
        self.mock.stop()

    def ami(self, region):
        ec2 = boto3.client("ec2", region_name=region)
        return ec2.describe_images(Owners=["amazon"])["Images"][0]["ImageId"]

    def counts(self, region, run_id):
        ec2 = boto3.client("ec2", region_name=region)
        f = [{"Name": f"tag:{ba.TAG}", "Values": [run_id]}]
        live = [i for r in ec2.describe_instances(Filters=f)["Reservations"] for i in r["Instances"]
                if i["State"]["Name"] != "terminated"]
        return {"instances": len(live), "vpcs": len(ec2.describe_vpcs(Filters=f)["Vpcs"]),
                "subnets": len(ec2.describe_subnets(Filters=f)["Subnets"]),
                "groups": len(ec2.describe_security_groups(Filters=f)["SecurityGroups"]),
                "gateways": len(ec2.describe_internet_gateways(Filters=f)["InternetGateways"])}

    def test_a_lan_run_up_and_down(self):
        p = plan(run_id="gh-7-1")
        with contextlib.redirect_stderr(io.StringIO()):
            state = ba.up(p, KEY, "203.0.113.7/32", self.state, ami=self.ami("us-east-1"))
        self.assertEqual(sorted(h["name"] for h in state["hosts"]), ["control", "n1", "n2", "n3", "n4", "n5"])
        self.assertTrue(all(h["public_ip"] for h in state["hosts"]))
        ec2 = boto3.client("ec2", region_name="us-east-1")
        insts = [i for r in ec2.describe_instances()["Reservations"] for i in r["Instances"]]
        self.assertEqual({i["PrivateIpAddress"] for i in insts},
                         {"10.80.1.10", "10.80.1.11", "10.80.1.12", "10.80.1.13", "10.80.1.14", "10.80.1.15"})
        self.assertEqual(self.groups["us-east-1"]["tuplesky-bench-gh-7-1"]["Strategy"], "cluster")
        self.assertEqual(self.placed, ["tuplesky-bench-gh-7-1"] * 6)
        for i in insts:
            t = {x["Key"]: x["Value"] for x in i["Tags"]}
            self.assertEqual((t[ba.TAG], t[ba.EXPIRES]), ("gh-7-1", "2026-12-14T15:15:00Z"))
            attr = ec2.describe_instance_attribute(InstanceId=i["InstanceId"],
                                                   Attribute="instanceInitiatedShutdownBehavior")
            self.assertEqual(attr["InstanceInitiatedShutdownBehavior"]["Value"], "terminate")
        sg = ec2.describe_security_groups(GroupIds=[state["regions"]["us-east-1"]["security_group"]])[
            "SecurityGroups"][0]
        ssh = [r for r in sg["IpPermissions"] if r.get("FromPort") == 22]
        self.assertEqual([x["CidrIp"] for x in ssh[0]["IpRanges"]], ["203.0.113.7/32"])
        with open(self.state) as f:
            self.assertEqual(json.load(f)["hosts"], state["hosts"])
        # Another run's VPC, which down must leave alone.
        other = ec2.create_vpc(CidrBlock="10.90.0.0/16", TagSpecifications=ba.tags("gh-8-1", "vpc", "vpc"))
        with contextlib.redirect_stderr(io.StringIO()):
            found = ba.down("gh-7-1", ["us-east-1"])
        self.assertGreater(found, 6)
        self.assertEqual(self.counts("us-east-1", "gh-7-1"),
                         {"instances": 0, "vpcs": 0, "subnets": 0, "groups": 0, "gateways": 0})
        self.assertEqual(self.groups["us-east-1"], {})
        self.assertEqual(self.counts("us-east-1", "gh-8-1")["vpcs"], 1, other)
        # Twice is harmless.
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(ba.down("gh-7-1", ["us-east-1"]), 0)

    def test_a_wan_run_peers_three_regions_and_down_clears_them(self):
        p = plan("wan", ba.WAN_REGIONS, transfer=100, run_id="gh-9-1")
        amis = {r: self.ami(r) for r in ba.WAN_REGIONS}
        orig = ba.image_by_id
        ba.image_by_id = lambda ec2, _id: orig(ec2, amis[ec2.meta.region_name])
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                state = ba.up(p, KEY, "203.0.113.7/32", self.state, ami="per-region")
        finally:
            ba.image_by_id = orig
        self.assertEqual({h["name"]: h["region"] for h in state["hosts"]},
                         {"control": "us-east-1", "n1": "us-east-1", "n2": "us-west-2", "n3": "eu-west-1",
                          "n4": "us-east-1", "n5": "us-west-2"})
        self.assertEqual(self.placed, [None] * 6)
        zones = {h["name"]: h["zone"] for h in state["hosts"]}
        self.assertNotEqual(zones["n1"], zones["n4"])
        self.assertEqual(zones["n1"], zones["control"])
        east = boto3.client("ec2", region_name="us-east-1")
        rt = east.describe_route_tables(RouteTableIds=[state["regions"]["us-east-1"]["route_table"]])[
            "RouteTables"][0]
        via = {r["DestinationCidrBlock"]: r.get("VpcPeeringConnectionId") for r in rt["Routes"]}
        self.assertTrue(via.get("10.81.0.0/16") and via.get("10.82.0.0/16"))
        with contextlib.redirect_stderr(io.StringIO()):
            ba.down("gh-9-1", list(ba.WAN_REGIONS))
        for r in ba.WAN_REGIONS:
            self.assertEqual(self.counts(r, "gh-9-1"),
                             {"instances": 0, "vpcs": 0, "subnets": 0, "groups": 0, "gateways": 0}, r)

    def test_sweep_finds_only_runs_past_their_expiry(self):
        ec2 = boto3.client("ec2", region_name="us-east-1")
        ec2.create_vpc(CidrBlock="10.80.0.0/16",
                       TagSpecifications=ba.tags("old", "vpc", "vpc", expires="2026-12-14T10:00:00Z"))
        ec2.create_vpc(CidrBlock="10.81.0.0/16",
                       TagSpecifications=ba.tags("new", "vpc", "vpc", expires="2026-12-14T13:00:00Z"))
        self.assertEqual(ba.expired_runs(["us-east-1"], now=NOW), {"old"})


if __name__ == "__main__":
    unittest.main()
