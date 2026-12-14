#!/usr/bin/env python3
"""Hosts on EC2 for the real-host benchmark (docs/operations/aws-benchmark.md).

    bench_aws.py plan  --run-id ID --shape lan|wan --regions R[,R,R] [options]
    bench_aws.py up    --plan PLAN.json --public-key FILE --ssh-from CIDR --out STATE.json
    bench_aws.py down  --run-id ID --regions R[,R,R]
    bench_aws.py sweep --regions R[,R,R]

`plan` needs no AWS: it lays the run out (regions, subnets, every host's
private address) and prices it at its worst, every instance running until
it terminates itself at --max-hours, from bench_prices.json times its
margin. With --spend-cap it exits 3 when that ceiling is above the cap, so
nothing is created for a run that could cost more than its owner allowed.

`up` creates the run's network and hosts from a plan, every resource tagged
`tuplesky-bench` = the run's id and `tuplesky-bench-expires` = when its
hosts end themselves, and writes what it made, with each host's public
address, to STATE.json. A LAN run is one VPC, one subnet in one
availability zone and a cluster placement group. A WAN run is a VPC in
each of three regions, peered with each other, nodes placed round-robin
over the regions in the order n1..nN (jepsen.tuplesky.wan's placement, so
n1, n4 in the first region, n2, n5 in the second, n3 in the third), a
region's second node in a second availability zone, and the control host
beside n1. Each host's user data is bench_host_init.sh. Every instance
terminates when it shuts down and shuts itself down at --max-hours.

`down` deletes everything tagged with the run's id in the regions named,
in dependency order, and tolerates what is already gone, so it can run
after a failed `up`, twice, or for a run whose workflow died. `sweep` does
`down` for every run whose expiry has passed.

Needs boto3 for `up`, `down` and `sweep`; the credentials come from the
environment (the workflow's OIDC role).
"""
from __future__ import annotations

import argparse
import datetime as dt
import ipaddress
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
TAG = "tuplesky-bench"
EXPIRES = "tuplesky-bench-expires"
# Debian's own AMIs (https://wiki.debian.org/Cloud/AmazonEC2Image): the
# account Debian publishes from, and Debian 13 (trixie), whose C library is
# newer than the ubuntu-24.04 runner's that builds the binaries.
DEBIAN_OWNER = "136693071363"
DEBIAN_NAME = "debian-13-amd64-*"
# The three regions jepsen.tuplesky.wan's simulated profile is drawn from.
WAN_REGIONS = ("us-east-1", "us-west-2", "eu-west-1")
ROOT_GB = {"control": 64, "node": 32}
# EC2 takes a security group's and an ingress rule's description only in
# a-zA-Z0-9, spaces and ._-:/()#,@[]+=&;{}!$* (no apostrophe), which moto
# does not check: test_bench_aws holds these to it.
SG_DESCRIPTION = "TupleSky benchmark hosts and runner SSH"
HOSTS_DESCRIPTION = "benchmark hosts"
RUNNER_DESCRIPTION = "workflow runner"
SLACK_MINUTES = 15


class PlanError(Exception):
    pass


# --- the plan ------------------------------------------------------------


def load_prices(path=None) -> dict:
    with open(path or os.path.join(HERE, "bench_prices.json"), encoding="utf-8") as f:
        return json.load(f)


def region_cidr(i: int) -> str:
    return f"10.{80 + i}.0.0/16"


def subnet_cidr(i: int, k: int) -> str:
    return f"10.{80 + i}.{k + 1}.0/24"


def layout(shape: str, regions: list[str], nodes: int) -> list[dict]:
    """Every host: its name, role, region index and subnet index there, and
    its private address. The control host is .10 of the first subnet, node
    j is .10+j of its subnet."""
    if nodes not in (3, 5):
        raise PlanError(f"--nodes {nodes}: a domain has 3 or 5 voters")
    if shape == "lan":
        if len(regions) != 1:
            raise PlanError(f"a LAN run takes one region, not {len(regions)}")
        where = [(0, 0)] * nodes
    elif shape == "wan":
        if len(regions) != 3 or len(set(regions)) != 3:
            raise PlanError(f"a WAN run takes three different regions, not {regions}")
        where, seen = [], [0, 0, 0]
        for j in range(nodes):
            r = j % 3
            where.append((r, seen[r]))
            seen[r] += 1
    else:
        raise PlanError(f"--shape {shape}: lan or wan")
    hosts = [{"name": "control", "role": "control", "region": 0, "subnet": 0,
              "ip": str(ipaddress.ip_network(subnet_cidr(0, 0))[10])}]
    for j, (r, k) in enumerate(where, 1):
        hosts.append({"name": f"n{j}", "role": "node", "region": r, "subnet": k,
                      "ip": str(ipaddress.ip_network(subnet_cidr(r, k))[10 + j])})
    return hosts


def price(plan: dict, prices: dict, transfer_gb: float) -> dict:
    """The run's worst case: every instance, its public address and its
    root volume until it ends itself, and the traffic given, times the
    table's margin."""
    hours = plan["max_hours"] + SLACK_MINUTES / 60
    table = prices["instance_usd_per_hour"]
    instances = ipv4 = ebs = 0.0
    for h in plan["hosts"]:
        region = plan["regions"][h["region"]]["name"]
        if region not in table:
            raise PlanError(f"no prices for region {region} in bench_prices.json")
        if h["type"] not in table[region]:
            raise PlanError(f"no price for {h['type']} in {region} in bench_prices.json")
        instances += table[region][h["type"]] * hours
        ipv4 += prices["public_ipv4_usd_per_hour"] * hours
        ebs += prices["gp3_usd_per_gb_month"] * ROOT_GB[h["role"]] * hours / 730
    per_gb = prices["inter_region_usd_per_gb"] if plan["shape"] == "wan" else 0.0
    # Results come back to the runner over the internet either way.
    transfer = transfer_gb * per_gb + 2 * prices["internet_out_usd_per_gb"]
    subtotal = instances + ipv4 + ebs + transfer
    return {
        "hours": round(hours, 3),
        "instances_usd": round(instances, 2),
        "public_ipv4_usd": round(ipv4, 2),
        "root_volumes_usd": round(ebs, 2),
        "transfer_usd": round(transfer, 2),
        "transfer_gb_assumed": transfer_gb,
        "margin": prices["margin"],
        "ceiling_usd": round(subtotal * prices["margin"], 2),
        "prices_as_of": prices["as_of"],
    }


def make_plan(run_id, shape, regions, nodes, node_type, control_type, max_hours, transfer_gb,
              prices, now=None) -> dict:
    if not run_id or not all(c.isalnum() or c == "-" for c in run_id) or len(run_id) > 48:
        raise PlanError(f"--run-id {run_id!r}: letters, digits and dashes, at most 48")
    # The live job's own bound is GitHub's six hours for a hosted job.
    if not 0.25 <= max_hours <= 5:
        raise PlanError(f"--max-hours {max_hours}: from 0.25 to 5")
    now = now or dt.datetime.now(dt.timezone.utc)
    hosts = layout(shape, regions, nodes)
    for h in hosts:
        h["type"] = control_type if h["role"] == "control" else node_type
    subnets = {}
    for h in hosts:
        subnets.setdefault(h["region"], set()).add(h["subnet"])
    plan = {
        "run_id": run_id,
        "shape": shape,
        "max_hours": max_hours,
        # Every host shuts itself down this long after boot; the live job's
        # wait for the control host reads the same number.
        "max_minutes": int(round(max_hours * 60)),
        "expires": (now + dt.timedelta(hours=max_hours, minutes=SLACK_MINUTES)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "regions": [{"name": r, "cidr": region_cidr(i),
                     "subnets": [{"index": k, "cidr": subnet_cidr(i, k)} for k in sorted(subnets.get(i, {0}))]}
                    for i, r in enumerate(regions)],
        "hosts": hosts,
    }
    plan["cost"] = price(plan, prices, transfer_gb)
    return plan


def hosts_block(plan: dict) -> str:
    return "\n".join(f"{h['ip']} {h['name']}" for h in plan["hosts"])


def user_data(plan: dict, host: dict, public_key: str) -> str:
    with open(os.path.join(HERE, "bench_host_init.sh"), encoding="utf-8") as f:
        text = f.read()
    minutes = plan["max_minutes"]
    for k, v in (("NAME", host["name"]), ("ROLE", host["role"]), ("MAX_MINUTES", str(minutes)),
                 ("HOSTS", hosts_block(plan)), ("PUBKEY", public_key.strip())):
        if "'" in v and k != "HOSTS" and k != "PUBKEY":
            raise PlanError(f"{k} may not hold a quote")
        text = text.replace(f"@@{k}@@", v)
    if re.search(r"@@[A-Z_]+@@", text):
        raise PlanError("bench_host_init.sh holds a field this plan does not fill")
    return text


# --- AWS -----------------------------------------------------------------


def tags(plan_or_id, kind, name, expires=None):
    run_id = plan_or_id if isinstance(plan_or_id, str) else plan_or_id["run_id"]
    exp = expires if expires is not None else ("" if isinstance(plan_or_id, str) else plan_or_id["expires"])
    t = [{"Key": TAG, "Value": run_id}, {"Key": "Name", "Value": f"{TAG}-{run_id}-{name}"}]
    if exp:
        t.append({"Key": EXPIRES, "Value": exp})
    return [{"ResourceType": kind, "Tags": t}]


def client(region, session=None):
    import boto3
    return (session or boto3).client("ec2", region_name=region)


def say(*a):
    print(*a, file=sys.stderr, flush=True)


def latest_ami(ec2, pattern=DEBIAN_NAME, owner=DEBIAN_OWNER) -> dict:
    images = ec2.describe_images(Owners=[owner], Filters=[
        {"Name": "name", "Values": [pattern]},
        {"Name": "architecture", "Values": ["x86_64"]},
        {"Name": "state", "Values": ["available"]},
    ])["Images"]
    if not images:
        raise PlanError(f"no image named {pattern} from {owner}")
    return max(images, key=lambda i: i["CreationDate"])


def image_by_id(ec2, image_id) -> dict:
    images = ec2.describe_images(ImageIds=[image_id])["Images"]
    if not images:
        raise PlanError(f"no image {image_id}")
    return images[0]


def zones_for(ec2, types: set[str]) -> list[str]:
    """The region's available zones that offer every type, in name order."""
    zones = sorted(z["ZoneName"] for z in ec2.describe_availability_zones(
        Filters=[{"Name": "state", "Values": ["available"]}, {"Name": "zone-type", "Values": ["availability-zone"]}]
    )["AvailabilityZones"])
    offered = None
    for t in types:
        got = set()
        pages = ec2.get_paginator("describe_instance_type_offerings").paginate(
            LocationType="availability-zone", Filters=[{"Name": "instance-type", "Values": [t]}])
        for page in pages:
            got |= {o["Location"] for o in page["InstanceTypeOfferings"]}
        offered = got if offered is None else offered & got
    return [z for z in zones if offered is None or z in offered]


def up(plan, public_key, ssh_from, out, session=None, ami=None):
    """Creates the plan's network and hosts; writes the state as it goes,
    so `down` has the ids even when a later call fails."""
    ipaddress.ip_network(ssh_from)
    state = {"run_id": plan["run_id"], "plan": plan, "regions": {}, "hosts": []}

    def save():
        with open(out, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)

    save()
    all_cidr = "10.80.0.0/14"
    for i, region in enumerate(plan["regions"]):
        ec2 = client(region["name"], session)
        rs = state["regions"][region["name"]] = {}
        types = {h["type"] for h in plan["hosts"] if h["region"] == i}
        zones = zones_for(ec2, types)
        need = len(region["subnets"])
        if len(zones) < need:
            raise PlanError(f"{region['name']} has {len(zones)} zones offering {sorted(types)}, the plan needs {need}")
        vpc = ec2.create_vpc(CidrBlock=region["cidr"], TagSpecifications=tags(plan, "vpc", "vpc"))["Vpc"]["VpcId"]
        rs["vpc"] = vpc
        save()
        ec2.get_waiter("vpc_available").wait(VpcIds=[vpc])
        ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={"Value": True})
        igw = ec2.create_internet_gateway(TagSpecifications=tags(plan, "internet-gateway", "igw"))[
            "InternetGateway"]["InternetGatewayId"]
        rs["igw"] = igw
        save()
        ec2.attach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
        rt = ec2.describe_route_tables(Filters=[{"Name": "vpc-id", "Values": [vpc]},
                                                {"Name": "association.main", "Values": ["true"]}])["RouteTables"][0]
        rs["route_table"] = rt["RouteTableId"]
        ec2.create_route(RouteTableId=rs["route_table"], DestinationCidrBlock="0.0.0.0/0", GatewayId=igw)
        rs["subnets"] = {}
        for s in region["subnets"]:
            sub = ec2.create_subnet(VpcId=vpc, CidrBlock=s["cidr"], AvailabilityZone=zones[s["index"]],
                                    TagSpecifications=tags(plan, "subnet", f"subnet{s['index']}"))["Subnet"]
            rs["subnets"][str(s["index"])] = {"id": sub["SubnetId"], "zone": zones[s["index"]]}
            save()
        sg = ec2.create_security_group(GroupName=f"{TAG}-{plan['run_id']}", VpcId=vpc,
                                       Description=SG_DESCRIPTION,
                                       TagSpecifications=tags(plan, "security-group", "sg"))["GroupId"]
        rs["security_group"] = sg
        save()
        # Every protocol between the run's hosts (all its VPCs' ranges:
        # QUIC is UDP, etcd TCP, the ping RTT probe ICMP), and SSH from the
        # runner alone.
        ec2.authorize_security_group_ingress(GroupId=sg, IpPermissions=[
            {"IpProtocol": "-1", "IpRanges": [{"CidrIp": all_cidr, "Description": HOSTS_DESCRIPTION}]},
            {"IpProtocol": "tcp", "FromPort": 22, "ToPort": 22,
             "IpRanges": [{"CidrIp": ssh_from, "Description": RUNNER_DESCRIPTION}]},
        ])
        if plan["shape"] == "lan":
            pg = f"{TAG}-{plan['run_id']}"
            ec2.create_placement_group(GroupName=pg, Strategy="cluster",
                                       TagSpecifications=tags(plan, "placement-group", "pg"))
            rs["placement_group"] = pg
            save()
    if plan["shape"] == "wan":
        peer(plan, state, session, save)
    image = {}
    for h in plan["hosts"]:
        region = plan["regions"][h["region"]]["name"]
        ec2 = client(region, session)
        rs = state["regions"][region]
        if region not in image:
            image[region] = image_by_id(ec2, ami) if ami else latest_ami(ec2)
        placement = {"AvailabilityZone": rs["subnets"][str(h["subnet"])]["zone"]}
        if "placement_group" in rs:
            placement["GroupName"] = rs["placement_group"]
        inst = ec2.run_instances(
            ImageId=image[region]["ImageId"], InstanceType=h["type"], MinCount=1, MaxCount=1,
            Placement=placement,
            NetworkInterfaces=[{"DeviceIndex": 0, "SubnetId": rs["subnets"][str(h["subnet"])]["id"],
                                "PrivateIpAddress": h["ip"], "Groups": [rs["security_group"]],
                                "AssociatePublicIpAddress": True, "DeleteOnTermination": True}],
            BlockDeviceMappings=[{"DeviceName": image[region].get("RootDeviceName", "/dev/xvda"), "Ebs": {
                "VolumeSize": ROOT_GB[h["role"]], "VolumeType": "gp3", "DeleteOnTermination": True}}],
            InstanceInitiatedShutdownBehavior="terminate",
            MetadataOptions={"HttpTokens": "required", "HttpEndpoint": "enabled"},
            UserData=user_data(plan, h, public_key),
            TagSpecifications=tags(plan, "instance", h["name"]) + tags(plan, "volume", h["name"]),
        )["Instances"][0]
        state["hosts"].append({"name": h["name"], "role": h["role"], "region": region, "type": h["type"],
                               "zone": placement["AvailabilityZone"], "private_ip": h["ip"],
                               "instance_id": inst["InstanceId"], "image": image[region]["ImageId"],
                               "image_name": image[region].get("Name", "")})
        save()
        say(f"launched {h['name']} ({h['type']}) in {placement['AvailabilityZone']}: {inst['InstanceId']}")
    for region in {h["region"] for h in state["hosts"]}:
        ec2 = client(region, session)
        ids = [h["instance_id"] for h in state["hosts"] if h["region"] == region]
        ec2.get_waiter("instance_running").wait(InstanceIds=ids)
        for r in ec2.describe_instances(InstanceIds=ids)["Reservations"]:
            for inst in r["Instances"]:
                h = next(h for h in state["hosts"] if h["instance_id"] == inst["InstanceId"])
                h["public_ip"] = inst.get("PublicIpAddress", "")
                h["cpu"] = inst.get("CpuOptions", {})
    save()
    return state


def peer(plan, state, session, save):
    """Each pair of the WAN run's VPCs peered, with routes both ways."""
    regions = [r["name"] for r in plan["regions"]]
    for a in range(3):
        for b in range(a + 1, 3):
            ra, rb = regions[a], regions[b]
            ea, eb = client(ra, session), client(rb, session)
            pcx = ea.create_vpc_peering_connection(
                VpcId=state["regions"][ra]["vpc"], PeerVpcId=state["regions"][rb]["vpc"], PeerRegion=rb,
                TagSpecifications=tags(plan, "vpc-peering-connection", f"pcx-{ra}-{rb}"),
            )["VpcPeeringConnection"]["VpcPeeringConnectionId"]
            state["regions"][ra].setdefault("peerings", []).append(pcx)
            save()
            for _ in range(60):
                got = eb.describe_vpc_peering_connections(VpcPeeringConnectionIds=[pcx])["VpcPeeringConnections"]
                if got and got[0]["Status"]["Code"] == "pending-acceptance":
                    break
                time.sleep(5)
            eb.accept_vpc_peering_connection(VpcPeeringConnectionId=pcx)
            ea.get_waiter("vpc_peering_connection_exists").wait(
                VpcPeeringConnectionIds=[pcx], Filters=[{"Name": "status-code", "Values": ["active"]}])
            ea.create_route(RouteTableId=state["regions"][ra]["route_table"],
                            DestinationCidrBlock=plan["regions"][b]["cidr"], VpcPeeringConnectionId=pcx)
            eb.create_route(RouteTableId=state["regions"][rb]["route_table"],
                            DestinationCidrBlock=plan["regions"][a]["cidr"], VpcPeeringConnectionId=pcx)
            say(f"peered {ra} and {rb}: {pcx}")


def gone(e) -> bool:
    code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
    return code.endswith(".NotFound") or code.endswith("NotFound") or code in (
        "InvalidVpcID.NotFound", "InvalidGroup.NotFound", "InvalidPlacementGroup.Unknown")


def tolerant(what, fn, **kw):
    try:
        fn(**kw)
        say(f"deleted {what}")
    except Exception as e:  # botocore's ClientError, without importing it here
        if gone(e):
            return
        raise


def down(run_id, regions, session=None, wait=True) -> int:
    """Deletes everything the run made in these regions; the number of
    resources it found."""
    flt = [{"Name": f"tag:{TAG}", "Values": [run_id]}]
    found = 0
    vpcs_by_region = {}
    # Instances first, everywhere, then wait: nothing else goes while a
    # network interface is in use.
    for region in regions:
        ec2 = client(region, session)
        ids = [i["InstanceId"] for r in ec2.describe_instances(Filters=flt + [
            {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped", "shutting-down"]}
        ])["Reservations"] for i in r["Instances"]]
        if ids:
            found += len(ids)
            ec2.terminate_instances(InstanceIds=ids)
            say(f"{region}: terminating {' '.join(ids)}")
        vpcs_by_region[region] = (ec2, ids, [v["VpcId"] for v in ec2.describe_vpcs(Filters=flt)["Vpcs"]])
    for region, (ec2, ids, _) in vpcs_by_region.items():
        if ids and wait:
            ec2.get_waiter("instance_terminated").wait(InstanceIds=ids, WaiterConfig={"Delay": 10, "MaxAttempts": 90})
    for region, (ec2, _, vpcs) in vpcs_by_region.items():
        for vpc in vpcs:
            for side in ("requester-vpc-info.vpc-id", "accepter-vpc-info.vpc-id"):
                for p in ec2.describe_vpc_peering_connections(Filters=[{"Name": side, "Values": [vpc]}])[
                        "VpcPeeringConnections"]:
                    if p["Status"]["Code"] not in ("deleted", "deleting", "rejected", "failed"):
                        found += 1
                        tolerant(f"{region} {p['VpcPeeringConnectionId']}", ec2.delete_vpc_peering_connection,
                                 VpcPeeringConnectionId=p["VpcPeeringConnectionId"])
    for region, (ec2, _, vpcs) in vpcs_by_region.items():
        for vpc in vpcs:
            found += 1
            vf = [{"Name": "vpc-id", "Values": [vpc]}]
            for sg in ec2.describe_security_groups(Filters=vf)["SecurityGroups"]:
                if sg["GroupName"] != "default":
                    tolerant(f"{region} {sg['GroupId']}", ec2.delete_security_group, GroupId=sg["GroupId"])
            for s in ec2.describe_subnets(Filters=vf)["Subnets"]:
                tolerant(f"{region} {s['SubnetId']}", ec2.delete_subnet, SubnetId=s["SubnetId"])
            for g in ec2.describe_internet_gateways(Filters=[{"Name": "attachment.vpc-id", "Values": [vpc]}])[
                    "InternetGateways"]:
                tolerant(f"{region} detach {g['InternetGatewayId']}", ec2.detach_internet_gateway,
                         InternetGatewayId=g["InternetGatewayId"], VpcId=vpc)
                tolerant(f"{region} {g['InternetGatewayId']}", ec2.delete_internet_gateway,
                         InternetGatewayId=g["InternetGatewayId"])
            tolerant(f"{region} {vpc}", ec2.delete_vpc, VpcId=vpc)
        # A gateway created but never attached, if up stopped there.
        for g in ec2.describe_internet_gateways(Filters=flt)["InternetGateways"]:
            found += 1
            tolerant(f"{region} {g['InternetGatewayId']}", ec2.delete_internet_gateway,
                     InternetGatewayId=g["InternetGatewayId"])
        for pg in ec2.describe_placement_groups(Filters=flt)["PlacementGroups"]:
            found += 1
            tolerant(f"{region} placement group {pg['GroupName']}", ec2.delete_placement_group,
                     GroupName=pg["GroupName"])
    return found


def expired_runs(regions, now=None, session=None) -> set[str]:
    now = now or dt.datetime.now(dt.timezone.utc)
    runs = set()
    for region in regions:
        ec2 = client(region, session)
        resources = [v.get("Tags", []) for v in ec2.describe_vpcs(Filters=[{"Name": "tag-key", "Values": [TAG]}])["Vpcs"]]
        resources += [i.get("Tags", []) for r in ec2.describe_instances(
            Filters=[{"Name": "tag-key", "Values": [TAG]}])["Reservations"] for i in r["Instances"]]
        for tl in resources:
            t = {x["Key"]: x["Value"] for x in tl}
            exp = t.get(EXPIRES)
            if not exp:
                continue
            when = dt.datetime.strptime(exp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
            if when < now:
                runs.add(t[TAG])
    return runs


# --- the command line ------------------------------------------------------


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    pl = sub.add_parser("plan")
    pl.add_argument("--run-id", required=True)
    pl.add_argument("--shape", choices=["lan", "wan"], required=True)
    pl.add_argument("--regions", required=True, help="comma-separated: one for lan, three for wan")
    pl.add_argument("--nodes", type=int, default=5)
    pl.add_argument("--node-type", default="c6id.2xlarge")
    pl.add_argument("--control-type", default="c6i.4xlarge")
    pl.add_argument("--max-hours", type=float, default=3)
    pl.add_argument("--transfer-gb", type=float, default=None,
                    help="traffic between regions to price (wan); default 100")
    pl.add_argument("--spend-cap", type=float, default=None, help="refuse (exit 3) a ceiling above this, in USD")
    pl.add_argument("--prices", default=None)
    pl.add_argument("--out", default=None)
    u = sub.add_parser("up")
    u.add_argument("--plan", required=True)
    u.add_argument("--public-key", required=True)
    u.add_argument("--ssh-from", required=True, help="the runner's address as a CIDR, such as 203.0.113.7/32")
    u.add_argument("--ami", default=None, help="an image id, in place of Debian 13's newest")
    u.add_argument("--out", required=True)
    d = sub.add_parser("down")
    d.add_argument("--run-id", required=True)
    d.add_argument("--regions", required=True)
    s = sub.add_parser("sweep")
    s.add_argument("--regions", required=True)
    a = p.parse_args(argv)
    try:
        if a.cmd == "plan":
            regions = [r for r in a.regions.split(",") if r]
            transfer = a.transfer_gb if a.transfer_gb is not None else (100.0 if a.shape == "wan" else 0.0)
            plan = make_plan(a.run_id, a.shape, regions, a.nodes, a.node_type, a.control_type, a.max_hours,
                             transfer, load_prices(a.prices))
            text = json.dumps(plan, indent=2)
            if a.out:
                with open(a.out, "w", encoding="utf-8") as f:
                    f.write(text + "\n")
            print(text)
            if a.spend_cap is not None and plan["cost"]["ceiling_usd"] > a.spend_cap:
                say(f"::error::this run could cost up to ${plan['cost']['ceiling_usd']:.2f}, "
                    f"above the spend cap of ${a.spend_cap:.2f}; nothing was created")
                return 3
            return 0
        if a.cmd == "up":
            with open(a.plan, encoding="utf-8") as f:
                plan = json.load(f)
            with open(a.public_key, encoding="utf-8") as f:
                key = f.read()
            up(plan, key, a.ssh_from, a.out, ami=a.ami)
            return 0
        regions = [r for r in a.regions.split(",") if r]
        if a.cmd == "down":
            n = down(a.run_id, regions)
            say(f"run {a.run_id}: {n} resources found and deleted in {', '.join(regions)}")
            return 0
        if a.cmd == "sweep":
            runs = expired_runs(regions)
            for r in sorted(runs):
                down(r, regions)
            say(f"expired runs swept: {', '.join(sorted(runs)) or 'none'}")
            return 0
    except PlanError as e:
        say(f"::error::{e}")
        return 2
    return 2


if __name__ == "__main__":
    sys.exit(main())
