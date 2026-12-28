# The real-host benchmark on AWS

This is the runbook behind `.github/workflows/benchmark.yml`, #313's T6b and
the second line of #390's beta gate: TupleSky against etcd as it ships, with
TLS and client certificates, on hosts of their own, in one availability zone
(`lan`) and across three regions (`wan`). Milestone 1 asks whether a single
domain meets or beats TLS etcd on the LAN; this asks the same on real hosts.

**Status.** Built and dry-run; never run on AWS. The owner's ruling
(2026-12-14) is to run it once, and only within a spend cap the owner sets.
Since 2026-12-28 it also waits for milestone 2 ([etcd-parity.md](etcd-parity.md),
#481). It still drives both systems with Jepsen's clients, whose etcd side kept
18 to 38 of 120 clients busy on the LAN; #481 moves it to the light ones first.

## What a run is

The `jepsen` workflow's throughput comparison, the one T6a reads
([jepsen.md](jepsen.md)), moved from docker containers on one runner to EC2:

| Host | What runs there |
| --- | --- |
| `n1` to `n5` | one voter, or one etcd member, at a time, from `/opt` on the instance's local NVMe |
| `control` | Jepsen, the clients and their shims, the checkers, the summaries |

The control host runs the `jepsen` job's own steps, read from the same
commit's `jepsen.yml` by `scripts/ci/workflow_steps.py`: choose the scenario,
prepare the etcd test, install Leiningen and the Jepsen fork, fetch the etcd
test's dependencies, deploy a domain and put a write through every voter,
run the sweep, read any divergence stop, pack the stores. So the run order
(TupleSky and the baseline twice a step, in both orders), the eligibility
rule (test exit 0, client operations in `jepsen.log`, `:valid? true`), the
key-group and barrier gates and the sweep's tables are T6a's, and cannot
drift from them. Only standing the cluster up, building and collecting are
the benchmark's own.

Each host is made into what `jepsen/tuplesky/docker/up.sh` makes a container
into (`scripts/ci/bench_host_init.sh`, the instance's user data): Debian 13,
the node image's packages, root reachable over SSH with the run's key, every
host reaching the others by name through `/etc/hosts`, chrony on Amazon's
time service, and the UDP buffer limits the jepsen job raises on its runner.
The binaries are built on the workflow's Ubuntu 24.04 runner, as the jepsen
job builds them for its Debian 13 containers.

The settings, unless a dispatch input changes them: scenario `throughput`,
workload `register-etcd-mix`, clients `30,120`, 120 s a run, journal profile
`replay`, the genesis's own features, `etcd-version` `beside+tls` (etcd with
TLS the baseline, plain etcd a row beside it), and `voter-workers` `default`:
every core of a voter host, for TupleSky as for etcd. Voters are
`c6id.2xlarge` (8 vCPUs, 16 GiB, local NVMe), the control host
`c6i.4xlarge`.

### The network

* **`lan`**: one VPC, one subnet in one availability zone, and a `cluster`
  placement group for all six hosts.
* **`wan`**: a VPC in each of `us-east-1`, `us-west-2` and `eu-west-1`,
  peered with each other. Nodes go round-robin over the regions in the order
  `n1..n5`, as `jepsen.tuplesky.wan` places them in its simulated profile:
  `n1` and `n4` in the first region, `n2` and `n5` in the second, `n3` in the
  third, a region's second node in a second availability zone. The control
  host sits beside `n1`, as the simulated profile's clients do by default.
  The leaders start in the first region: TupleSky's voter 1 leads the
  genesis ballot, and etcd's leadership is moved to `n1`. etcd is timed for
  the largest round trip measured between members (heartbeat that round trip
  rounded up to 50 ms, election ten times it, `jepsen_etcd.sh`'s
  `ETCD_RTT_MS`), as it is for a simulated WAN; its defaults assume a LAN.

Nothing is shaped: `WAN` stays `none`, and the delays are the regions'.

### The qualification manifest

`scripts/ci/bench_manifest.py` writes `manifest.json` beside the stores and
its tables into the job summary (#312, D):

* the commits of TupleSky, the Jepsen fork and the etcd test, and the etcd
  version the run resolved;
* the settings the steps ran with, and each run's features at genesis and
  its seed, which fixes the operations Jepsen draws and not when they
  interleave, so a run is still its history, kept in its store;
* each host's region, zone, instance type, image, CPU, memory, kernel, the
  filesystem under `/opt` and its idle `fdatasync` latency
  (`disk_probe.py`), and the round trips between every two nodes;
* each run's clients, completions a second, latency by kind, every node's
  busy cores over its workload (from `/proc/stat`, sampled once a second
  over SSH by `scripts/ci/bench_hosts.py`) and the servers' CPU per
  completed operation from them, and the eligibility verdict;
* at each client count, TupleSky's mean completions a second over its
  eligible runs against the sweep's configured baseline only (the side
  `jepsen_sweep.py` names, read from the labels it writes to
  `JEPSEN_SWEEP_LABELS`; a secured etcd side such as `etcd-tlsauth` is
  never averaged in), the ratio, and whether it meets or beats it. A step
  with no eligible run on either side says what is missing instead of a
  ratio.

The sweep's own tables are in the summary too. Their "runner CPU" columns
read the control host, which on real hosts holds the clients and not the
servers: read the servers' CPU from the manifest.

## What the owner provides

Nothing below exists yet. A run needs all of it.

1. **An AWS account**, best one used for nothing else, so the role's reach
   and the bill are this benchmark's alone. Its EC2 quota for running
   on-demand standard instances must cover the run: 56 vCPUs in the `lan`
   region; for `wan`, 32 in `us-east-1`, 16 in `us-west-2` and 8 in
   `eu-west-1`. New accounts often start lower; raise it in Service Quotas.
2. **GitHub's OIDC provider in that account**: IAM, identity providers,
   `token.actions.githubusercontent.com`, audience `sts.amazonaws.com`.
3. **A role** the workflow assumes with that provider. Its trust policy
   names this repository's `aws-benchmark` environment, so no other
   workflow, branch or fork can assume it:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": {"Federated": "arn:aws:iam::ACCOUNT_ID:oidc-provider/token.actions.githubusercontent.com"},
       "Action": "sts:AssumeRoleWithWebIdentity",
       "Condition": {"StringEquals": {
         "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
         "token.actions.githubusercontent.com:sub": "repo:tuplesky/tuplesky:environment:aws-benchmark"
       }}
     }]
   }
   ```

   Its permissions: EC2 alone, in the benchmark's regions; tags only as a
   resource is created, so the role cannot put the run's tag on anything
   that exists already; and deletion only of what carries that tag:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Sid": "CreateAndRead",
         "Effect": "Allow",
         "Action": [
           "ec2:Describe*",
           "ec2:CreateVpc", "ec2:ModifyVpcAttribute", "ec2:CreateSubnet",
           "ec2:CreateInternetGateway", "ec2:AttachInternetGateway", "ec2:CreateRoute",
           "ec2:CreateSecurityGroup", "ec2:AuthorizeSecurityGroupIngress",
           "ec2:CreatePlacementGroup", "ec2:CreateVpcPeeringConnection",
           "ec2:AcceptVpcPeeringConnection", "ec2:RunInstances"
         ],
         "Resource": "*",
         "Condition": {"StringEquals": {"aws:RequestedRegion": ["us-east-1", "us-west-2", "eu-west-1"]}}
       },
       {
         "Sid": "TagOnlyAsCreated",
         "Effect": "Allow",
         "Action": "ec2:CreateTags",
         "Resource": "*",
         "Condition": {"StringEquals": {
           "aws:RequestedRegion": ["us-east-1", "us-west-2", "eu-west-1"],
           "ec2:CreateAction": [
             "CreateVpc", "CreateSubnet", "CreateInternetGateway", "CreateSecurityGroup",
             "CreatePlacementGroup", "CreateVpcPeeringConnection", "RunInstances"
           ]
         }}
       },
       {
         "Sid": "DeleteOnlyTheRunsOwn",
         "Effect": "Allow",
         "Action": [
           "ec2:TerminateInstances", "ec2:DeleteVpc", "ec2:DeleteSubnet",
           "ec2:DeleteSecurityGroup", "ec2:DetachInternetGateway", "ec2:DeleteInternetGateway",
           "ec2:DeletePlacementGroup", "ec2:DeleteVpcPeeringConnection"
         ],
         "Resource": "*",
         "Condition": {
           "StringEquals": {"aws:RequestedRegion": ["us-east-1", "us-west-2", "eu-west-1"]},
           "StringLike": {"aws:ResourceTag/tuplesky-bench": "gh-*"}
         }
       }
     ]
   }
   ```

   `test_bench_aws` holds this policy to those three rules. It is not
   tried against IAM before the first live run: a denial there stops the
   run where it happens, and the teardown still runs.

   The role's maximum session duration can stay at one hour: the workflow
   takes a fresh token before provisioning and again before the teardown.
4. **Three repository variables** (Settings, Secrets and variables,
   Actions, Variables; none of them is a secret):

   | Variable | What |
   | --- | --- |
   | `AWS_BENCHMARK_ROLE_ARN` | the role's ARN |
   | `AWS_BENCHMARK_REGIONS` | the regions, comma-separated; a `lan` run takes the first. Empty for `us-east-1,us-west-2,eu-west-1` |
   | `AWS_BENCHMARK_SPEND_CAP_USD` | the most one run may cost at its worst, in dollars |

5. **The `aws-benchmark` environment** (Settings, Environments), with the
   owner as a required reviewer and deployments limited to `main`. A live
   run waits there for approval before it can assume the role.

An AWS Budgets alert on the account is a good second guard; the workflow
does not need it.

## Spend

A run is bounded three ways, before anything is created and whatever
happens after:

* **The plan** (`bench_aws.py plan`, no AWS) prices the worst case: every
  instance, its public address and its root volume running until it ends
  itself, traffic between regions (100 GB assumed for `wan`) and the
  results' download, from `scripts/ci/bench_prices.json` times its margin
  of 1.25. A live run whose worst case is above `AWS_BENCHMARK_SPEND_CAP_USD`
  stops there with nothing created. At the defaults the `lan` worst case is
  about $11.50 and the `wan` one about $14; the job summary shows each
  run's.
* **Every instance ends itself**: it is launched to terminate on shutdown,
  and its first act at boot is to schedule a shutdown at `max-hours`
  (default 3). A run whose workflow dies stops costing then.
* **The teardown** (`bench_aws.py down`) runs whatever the run's outcome and
  deletes everything carrying the run's tag, in every region, in dependency
  order; it then runs again and fails the job unless it finds nothing.
  `mode: sweep` deletes every run whose hosts are past their end, for a
  teardown that never ran.

VPCs, subnets, gateways, security groups, placement groups and peerings
cost nothing while they exist; the instances, their volumes and public
addresses do, until they end.

## Running it

From the Actions tab, workflow `benchmark`, on `main`:

* **`mode: dry-run`** (the default, and every pull request that changes the
  benchmark): no AWS at all. It plans and prices the run, tests the
  provisioner against a mocked EC2 (moto: what a `lan` and a `wan` run
  create, their tags, the self-termination, and that the teardown leaves
  nothing and touches no other run), and rehearses the control host's part
  on the runner's docker cluster, at 10 and 20 clients and 20 s a run: the
  jepsen job's steps through the step runner, the samplers, the manifest.
* **`mode: live`** with `confirm: spend` and a `shape`: builds, provisions,
  waits for every host's boot, sends the run to the control host, follows
  its log, fetches the results (`benchmark-SHAPE-RUN` artifact: the stores,
  the manifest, the summary), and tears down. The environment's reviewer
  approves the job before it starts.
* **`mode: sweep`**: deletes expired runs, under the same approval.

The owner's ruling allows one live run, after milestone 1 is met on the LAN.

## Known limits

* **The servers' CPU per operation is the hosts'**, from `/proc/stat`, not
  each process's as `cpu_sampler.py` reads it on the docker runner: a voter
  host runs nothing else of note (`sshd`, `chronyd`), so the difference is
  small, and it is the same for both systems.
* **The jepsen job's hang watchdog** (`jepsen_bounded.sh`) prints each node's
  processes with `docker exec`, which says nothing on real hosts; the JVMs'
  threads it still prints.
* **The clock** is chrony against Amazon's time service, within a
  millisecond or so; a frontend allows five seconds
  ([multi-host-test.md](multi-host-test.md), step 5).
* **One run is one reading.** The sweep runs each system twice a step in
  both orders, as T6a does, but on one set of hosts; a second reading on
  other instances is another run.
