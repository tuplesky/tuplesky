# TupleSky design review

**Status:** Proposed design and implementation plan. No service implementation or completed protocol qualification is included.

The review has two authoritative documents:

| Document | Contents |
|---|---|
| [tuplesky-design.md](tuplesky-design.md) | Architecture, source-mapped protocol and recovery safeguards, APIs, identity, leases, observers, client-aware membership, transport, shared journal/materialization, tests and release gates |
| [tuplesky-prs-plan.md](tuplesky-prs-plan.md) | How the plan is used, the release gates, and one index of every task with its direct prerequisites. The specifications and acceptance criteria are in the [beta plan](../tuplesky-beta-prs-plan.md) (open tasks) and the [alpha archive](../archive/tuplesky-alpha-prs-plan.md) (finished ones) |
| [tuplesky-checklist-review.md](tuplesky-checklist-review.md) | Review record against an external SwiftPaxos correctness checklist: item-by-item coverage, two confirmed safety bugs and the tasks that close each gap (task-d18 through task-d33); not a specification |
| [tuplesky-batching-rule.md](tuplesky-batching-rule.md) | The design step of task-d115: the owner's batching rule, the audit against it, the cost model per command and per turn, the proposals that follow, and the leader-log end state with its fault model; not a specification until its code steps amend the design |
| [tuplesky-follower-climb.md](tuplesky-follower-climb.md) | A design step under task-d25 and task-d56: how a follower behind the domain climbs back (what held testing's n5, whether the live stream fits a lossy path, a deep keep of the relayed stream with pages in flight for the hole, the exemption past the kept bound), with its memory bound; not a specification until its code steps amend the design |
| [../tip-0003-perf2.md](../tip-0003-perf2.md) | TIP-0003: one log per domain, decided by frame: the rules, their recovery, the evidence and the phases for milestone 2; a draft for the owner's review, with [milestone 2's measurements](../tip-0003-m2-notes.md) beside it |
| [../tip-0003-f7-design.md](../tip-0003-f7-design.md) | TIP-0003, phase F7: an execution's journal record without its rows, which a start works out from the command in the log; a draft for the owner's review |
| [../tip-0001-perf.md](../tip-0001-perf.md) | TIP-0001: performance audit, steelmanned PoC results, memory anatomy, and phased throughput/memory optimization roadmap; proposal for review, not a specification until its implementation PRs amend the design |

Start with the design's navigation table, then review the corresponding tasks. The original contracts, observer/membership/journal revision and upstream issues #1/#2 safeguards are integrated in place. Earlier files at commit `2acf4eb724a36dcdb74baeb0c3b13368bc1317eb` remain historical provenance, not additional specifications reviewers must combine. No earlier chat or File Library access is required.

Review particularly the distinction between journal durability, materialization and protocol establishment; observer progress/list-watch continuity and strict output authorization; exact configuration evidence and terminal handoff recovery; and the implementation gates for speculative results, replay materialization and read fences. Observer policy replay does not replace the retained per-selected-output authorization barrier.

## Performance interpretation: leader locality remains relevant

This is a reading aid for [the quorum rules](tuplesky-design.md#s4-1), [the fixed C2 policy](tuplesky-design.md#s4-2) and [the latency model](tuplesky-design.md#s4-6), not an additional protocol specification. **SwiftPaxos removes an avoidable sequential leader-relay path; it does not remove the leader from the quorum or erase its physical distance.** Every normal-operation fast and slow quorum includes the ballot's leader. "No dominant home region" describes the traffic distribution, not leaderless consensus or region-local write availability.

For a warm, dependency-ready fast-path exchange, the idealized communication budget is the maximum collector-to-voter round trip over the configured fast quorum, including the leader. Thus a Singapore collector and Frankfurt leader still require the Frankfurt exchange even if other voters are nearby. Storage, computation, dependency readiness, queueing and API-edge delivery add costs; geographic distance alone does not determine which evidence is slowest. The slow path also retains leader-guided ordering.

C2 permits one fixed fast quorum per ballot, not a different nearest majority per client. Merely moving leadership within an unchanged fast set does not change that set's idealized maximum RTT; changing the set requires the reviewed higher-ballot recovery. Regional observers offload eligible reads and event distribution, not write-quorum participation.

Review [task-m04](tuplesky-prs-plan.md#task-m04) against these constraints: score the actual leader, whole fast set, client regions and degraded slow path while enforcing failure-domain limits. In [task-62](tuplesky-prs-plan.md#task-62), [task-63](tuplesky-prs-plan.md#task-63) and [task-q01](tuplesky-prs-plan.md#task-q01), inspect per-region results for local and remote leaders, unfavorable fixed-fast placement, and comparably optimized Raft/Multi-Paxos placement. Parallel fan-out is not a claim of placement-independent latency, a fixed percentage improvement, or universally better end-to-end tails.

## Review scope

The design package consists of the two documents and Markdown navigation. Local authoring/consolidation/validation scripts, generated reports, caches and workspace files are not part of the design package. Repository-owned CI workflows and the reviewed change filter are task-01 deliverables. Future service test tooling and CI described in the plan remain intended implementation work.

Document checks are not service qualification. Rust/Go builds, full protocol/trace validation, actual engine crash campaigns, supported-platform testing and performance experiments remain explicit acceptance obligations. Dependency/source observations retain their stated review dates rather than claiming a new verification during consolidation.
