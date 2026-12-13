# TIP-0002: Layered Formal Verification of Core Protocol Soundness Under Realistic Network and Storage Abstractions

**Status:** Accepted (merged in #382, Revision 2 with §7 dispositions); tasks in [`tuplesky-prs-plan.md`](design/tuplesky-prs-plan.md#gate-checklist-and-deferred-work) (TIP-0002 amendment, `task-d132` through `task-d143`)  
**Tracking issue:** [tuplesky/tuplesky#381](https://github.com/tuplesky/tuplesky/issues/381)  
**Related issues & PRs:** [tuplesky/tuplesky#369](https://github.com/tuplesky/tuplesky/issues/369), [tuplesky/tuplesky#312](https://github.com/tuplesky/tuplesky/issues/312), [tuplesky/tuplesky#364](https://github.com/tuplesky/tuplesky/issues/364), [tuplesky/tuplesky#365](https://github.com/tuplesky/tuplesky/pull/365) ([`tip-0001-perf.md`](tip-0001-perf.md))  
**Baseline:** `main` (`04260e0`)  
**Related design & spec docs:** [`tuplesky-design.md`](design/tuplesky-design.md), [`tuplesky-batching-rule.md`](design/tuplesky-batching-rule.md), [`tuplesky-prs-plan.md`](design/tuplesky-prs-plan.md), [`swiftpaxos-mapping.md`](../spec/swiftpaxos-mapping.md), [`collector-v1.md`](../spec/collector-v1.md)

---

## 1. Summary, Motivation & Goals

### 1.1 Executive Verdict

**Formally verifying TupleSky's core protocol soundness under realistic network and storage abstractions is architecturally feasible via a Verus-centered layered refinement pipeline plus a required system-level inductive proof, while a single monolithic proof of the current tree is premature for protocol-theoretic — not Rust-mechanical — reasons.**

TupleSky was engineered from inception with rare structural preconditions for formal methods ([Section 18](design/tuplesky-design.md#s18)):
- **Zero-`unsafe`, `#![no_std]` pure core:** `coord-types`, `coord-core`, `coord-consensus`, `coord-state`, `coord-journal-api`, and `coord-store-api` forbid `unsafe` and carry no async runtime, OS clocks, RNGs, or sockets.
- **Sans-I/O state machine & capability firewall:** [`DeterministicMachine::step`](../crates/coord-core/src/machine.rs) processes owned [`Event`](../crates/coord-core/src/event.rs)s into owned [`Effect`](../crates/coord-core/src/effect.rs)s. [`Outbox`](../crates/coord-core/src/outbox.rs) gates network release on boot-scoped durability barriers, while [`xtask/src/deps.rs`](../xtask/src/deps.rs) (`cargo xtask check-deps`) statically enforces both `CORE_FORBIDDEN` dependency isolation and an AST scan confining `PeerProvenance::from_transport`, `PeerProvenance::from_local_voter`, and `VerifierToken::for_boundary` to audited boundary crates.

These boundaries eliminate roughly 80% of the verification tax (`tokio` scheduling, shared-memory lock interleavings, pointer aliasing, ambient time/entropy) that stalls verification of conventional Rust distributed systems. Four realities govern how verification must be sequenced:

1. **TupleSky extends NSDI'24 SwiftPaxos far beyond its published proof scope.** Academic SwiftPaxos assumes infinite volatile memory, fixed membership, and no crash restarts ([`swiftpaxos-mapping.md`](../spec/swiftpaxos-mapping.md)). TupleSky adds durable cuts ([Section 4.8](design/tuplesky-design.md#s4-8)), bounded [`CommandTable`](../crates/coord-consensus/src/commands.rs) retirement (`task-d05`, `task-d10`, `task-d77`), stricter learning and path-log adoption rules (`task-d19`, `task-d34`), pipelined execution ahead of journal durability (`task-d89`, `task-d90`), early un-synced proposals to followers satisfying [`Leader::sends_early_to`](../crates/coord-consensus/src/leader.rs) (`1 + usize::from(quorum.fast_eligible(v)) < quorum.fast_size()`, `task-d98` — which includes all four followers, fast-set members included, at five `C2` voters), `AnswerOnRelease` / `BatchedRound` collector routing (`task-d100`, `task-d102`), `NOTHING_ADMISSION` & `StoreInstanceId` fencing (`task-d121`), quorum-certified checkpoint floors (`task-52`), and sealed epoch handoff (`task-54`).
2. **Simulation and Jepsen proved testing alone cannot close corner cases — and an open soundness residual remains.** Seeded deterministic simulation ([`protocol_sim.rs`](../crates/coord-consensus/tests/protocol_sim.rs)) and Jepsen ([`jepsen.md`](operations/jepsen.md)) uncovered **20+ subtle safety counterexamples** ([`tuplesky-impl-notes.md`](tuplesky-impl-notes.md)), including `#99` (`CommandTable::retire` clearing `CONSERVATIVE_KEY` -> Elle `G1a` divergence), 5-voter slow-path recovery losses (`task-d19`), premature path-log synchronization (`task-d34`), and post-promise adoption races. Crucially, [Section 4.9](design/tuplesky-design.md#s4-9) ([`task-d125`](design/tuplesky-prs-plan.md#task-d125), tracked in `#369` item `6 residual`) still documents an **unclosed theoretical double-decision residual** where a command `x` decided, executed, and forgotten by committed holders, demoted to `PRE-ACCEPT` elsewhere, and named only by an uncommitted `ACCEPT` `y` can be re-proposed and decided a second time. Closing this residual (`V0a`) requires evaluating `#312`'s remaining beta candidates inside `Phase V1a`'s bounded formal model (as [`#312`](https://github.com/tuplesky/tuplesky/issues/312) already ruled out unbounded dependency carry and blanket `Behind` refusal on `< COMMIT` links).
3. **Prose specification drift and `task-d115` frame sequencing.** [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) still describes counting `FastAck`s with matching `deps` toward a slow majority and omits `same_set` on fast learning, whereas [`vote.rs:329-369`](../crates/coord-consensus/src/vote.rs) (`VoteSet::learned_by` / `VoteSet::learned_slow_by`) already enforces path **and** `same_set` dependency equality for fast learning and a leader proposal plus a majority of durable adoptions for slow learning (`task-d19`, `task-d34`). That doc fix (`V0b`) is decoupled and ready to land immediately. Separately, [`tuplesky-batching-rule.md`](design/tuplesky-batching-rule.md#10-the-frame-as-the-unit-of-decision) (`task-d115` Section 10) is a design with no implementation code yet whose step 4 checks frame selection *against* per-command selection and whose step 5 retains fast commands and the unflagged prefix `< a`; therefore `V1–V2` begin now on the per-command reference while `V3a` (`Leader`/`Follower`) waits for `task-d115` step 4's performance go/no-go.
4. **Decoupling immediate CI profile speedups from long-term safety-sweep retirement.** On the `04260e0` baseline CI run (`48982826840`, `x86_64` Test step `74.6 min`, `17,307` test-seconds across `2,245` nextest tests on 4 cores; 12-run spread: `x86_64` `38.7–77.6 min`, `aarch64` `35.0–59.0 min`, `protocol-sim-rule-on` `25.8–55.9 min`, and weekly [`protocol-sim-sweep.yml`](../.github/workflows/protocol-sim-sweep.yml) `139` jobs hitting `97–107 min` of a `120 min` limit on `every row (debug checks)`), **`76.7%`** of PR test time (`13,272 s`) is debug-mode `protocol_sim` and **`9.5%`** (`1,651 s`, `27.5 min`) is one capped-`Sync` campaign **progress** test ([`activation.rs:10453-10529`](../crates/coord-consensus/tests/activation.rs)), whereas all other `527` `coord-consensus` tests combined take only `~13` CPU-minutes (`768 s` + `20 s` in §6.5, `~3.3` wall-clock minutes). Most PR CI latency can be reclaimed **immediately** via an optimized profile (preserving `coord-core` + `coord-consensus` `debug_assertions`), whereas retiring safety sweeps is strictly gated on complete `V3b` + system-level `V3d` proofs, guard-mutation controls, and a 1-release side-by-side soak (§6.5).

### 1.2 Goals & Non-Goals

- **Goals:**
  1. Land the [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) alignment (`V0b`) immediately, and evaluate candidates for the [Section 4.9](design/tuplesky-design.md#s4-9) uncommitted-`ACCEPT` residual (`V0a`) using `Phase V1a`'s bounded model.
  2. Establish a TLA+ / Apalache bounded exploration & CI trace-validation bridge (`V1a–V1b` covering `protocol_sim.rs` rows `1–24` and the `141` `seeds.json` regressions), Ring-1 Kani panic-freedom harnesses (`V1c`), and a Verus sizing pilot on [`outbox.rs`](../crates/coord-core/src/outbox.rs) (`V1d`).
  3. Mechanically verify the pure algebraic, barrier, quorum, recovery, floor, handoff, and frontier kernel (`8,274` executable SLOC across `coord-core`, 17 pure `coord-consensus` modules, and `coord-journal-api`; `9,098` w/ codecs & `digest.rs`) in **Verus** (`Phase V2`), followed by a sizing/go-no-go re-plan gate.
  4. Extend Verus refinement across Ring 2 replica actors (`10,342` SLOC, gated on `task-d115` step 4) and Ring 3 runtime/storage boundaries (`9,585` SLOC, including `peer_store.rs`), and discharge a **required system-level distributed transition & inductive invariant proof in Verus (`Phase V3d`)** covering `S1–S9` and client-history linearizability modulo the enumerated Qualification & Physical TCB — with zero runtime throughput regression.
  5. Separate **immediate CI profile optimization** (standalone CI PR) from **per-property post-`V3b`+`V3d` safety-test retirement** gated on verified theorems, guard-removal mutation controls, hypothesis witnesses, and a 1-release side-by-side weekly-sweep soak.
- **Non-Goals:**
  - **No runtime de-pipelining or functional state cloning:** Never sacrifice `TIP-0001`'s throughput levers (its prototype measured `1.08x–1.09x etcd-tls` at `30c` against `b233be1a` with the `task-d117` knockout; `main` realizes them task by task), `task-d89`/`task-d90`/`task-d98` pipelining, or `CommitHold` to make proofs easier.
  - **No full verification of third-party engines or crypto primitives:** `tikv/raft-engine`, `redb`, `quinn-proto`, `rustls`/AWS-LC, and `blake3` remain qualified Physical TCB boundaries tested by `coord-*-faultkit`, `coord-transport-sim`, `ThreadAppender::ended`, and LazyFS power-loss harnesses.
  - **No retirement of In-House Qualification TCB, liveness/progress, or budget checks:** [`coord-state/tests/differential.rs`](../crates/coord-state/tests/differential.rs) (`planner_matches_oracle`), remaining storage/daemon/checkpoint/membership integration suites, [`negative_controls.sh`](../scripts/ci/negative_controls.sh) `CASES`, all progress/liveness and resource-budget tests (`Oracle 5`/`6`, capped-`Sync` completion, `model.rs` scenario witnesses), Go Kine golden fixtures, [`command_cost.py`](../scripts/ci/command_cost.py), and [`jepsen.yml`](../.github/workflows/jepsen.yml) are explicitly retained.

---

## 2. Verification Surface & Trusted Computing Base (TCB) Rings

To keep proof effort tractable while covering client-visible linearizability, the system decomposes into four verified layers plus two explicitly bounded trusted layers (the In-House Qualification TCB and the Physical TCB):

```mermaid
flowchart TB
    Sys["System-Level Transition Spec & Inductive Proof in Verus (Phase V3d: Init + Next -> S1-S9 & Client Linearizability)"]
    subgraph R1["Ring 1: Pure Algebraic, Barrier & Frontier Kernel (8,274 SLOC; 9,098 w/ Codecs)"]
        Core["coord-core: Outbox, EstablishedResult, ReleasedResult (1,063 SLOC)"]
        Pure["17 Pure coord-consensus Modules: vote, ballot, quorum, graph, recovery, floor, handoff (5,671 SLOC)"]
        JApi["coord-journal-api: StreamHead, Frontiers C <= M <= J (1,540 SLOC)"]
    end
    subgraph R2["Ring 2: Imperative Replica Actor Machines (10,342 SLOC)"]
        Table["CommandTable / CommandSlab (1,101 SLOC)"]
        Actors["Leader (3,196 SLOC) & Follower (6,045 SLOC)"]
    end
    subgraph R3["Ring 3: Protocol-Critical Runtime & Storage Boundary (9,585 SLOC)"]
        Coll["Collector & ReadBarrier (1,949 SLOC)"]
        Driver["Node, Voter & PeerStoreId Checks (3,524 SLOC)"]
        Store["JournaledStore, RecoveryMap & RecoveredProtocol (4,112 SLOC)"]
    end
    subgraph InHouse["In-House Qualification TCB (~27,122 Crate SLOC + coordd/kine)"]
        State["coord-state Planner (2,316 SLOC; differential.rs KvModel)"]
        Glue["Remaining coord-storage/daemon/collector, checkpoint, membership, types, store-api"]
    end
    subgraph TCB["Qualified Physical TCB (Faultkits, Sim & xtask check-deps)"]
        Net["quinn-proto + rustls AWS-LC (coord-transport-sim)"]
        Disk["raft-engine WAL + redb Projection (coord-*-faultkit, LazyFS)"]
    end
    Sys <-- "System Induction Modulo TCB (V3d)" --> R1
    R1 <-- "Actor Refinement (V3a, Post-d115 Gate)" --> R2
    R2 <-- "Runtime, Collector & Crash Replay Refinement (V3b)" --> R3
    R3 <-- "Qualified Planner, Checkpoint & Membership Contracts" --> InHouse
    R3 <-- "Realistic Control/Bulk Bag & WAL/B-tree Contract (S3/S7-S9)" --> TCB
```

### 2.1 Measured Codebase Census (Full System Accounting)

Measuring non-blank, non-comment, non-`#[cfg(test)] mod` executable source lines (SLOC) across every crate on the client-to-disk path leaves zero unaccounted modules:

| Verification Layer | Modules / Components | Executable SLOC | Qualification / Verification Basis & Fit |
| --- | --- | ---: | --- |
| **Ring 1: Pure Algebraic, Barrier & Frontier Kernel** *(Verified `V1d–V2`)* | [`coord-core`](../crates/coord-core/src/lib.rs) (`1,063`, incl. [`outbox.rs`](../crates/coord-core/src/outbox.rs) `415`) + 17 pure [`coord-consensus`](../crates/coord-consensus/src/lib.rs) modules (`5,671`: [`recovery.rs`](../crates/coord-consensus/src/recovery.rs) `1,484`, [`campaign.rs`](../crates/coord-consensus/src/campaign.rs) `606`, [`summary.rs`](../crates/coord-consensus/src/summary.rs) `581`, [`handoff.rs`](../crates/coord-consensus/src/handoff.rs) `539`, [`ballot.rs`](../crates/coord-consensus/src/ballot.rs) `483`, [`vote.rs`](../crates/coord-consensus/src/vote.rs) `296`, [`floor.rs`](../crates/coord-consensus/src/floor.rs) `272`, [`graph.rs`](../crates/coord-consensus/src/graph.rs) `265`, [`quorum.rs`](../crates/coord-consensus/src/quorum.rs) `197`, [`speculation.rs`](../crates/coord-consensus/src/speculation.rs) `171`, [`learner.rs`](../crates/coord-consensus/src/learner.rs) `167`, [`catch_up.rs`](../crates/coord-consensus/src/catch_up.rs) `151`, [`feature.rs`](../crates/coord-consensus/src/feature.rs) `145`, [`replay.rs`](../crates/coord-consensus/src/replay.rs) `135`, [`phase.rs`](../crates/coord-consensus/src/phase.rs) `64`, [`role.rs`](../crates/coord-consensus/src/role.rs) `58`, [`publication.rs`](../crates/coord-consensus/src/publication.rs) `57`) + [`coord-journal-api`](../crates/coord-journal-api/src/lib.rs) (`1,540`: [`frontier.rs`](../crates/coord-journal-api/src/frontier.rs) `C <= M <= J`, `StreamHead`) | **8,274** *(9,098 w/ `rows.rs`, `messages.rs`, `digest.rs`, `lib.rs`)* | Pure structs/functions over `BTreeMap`/`BTreeSet`/`Vec`. Verified directly in **Verus** (`outbox.rs` piloted first in `V1d`). |
| **Ring 2: Imperative Replica Actor Machines** *(Verified `V3a`)* | [`commands.rs`](../crates/coord-consensus/src/commands.rs) (`1,101`), [`leader.rs`](../crates/coord-consensus/src/leader.rs) (`3,196`), [`follower.rs`](../crates/coord-consensus/src/follower.rs) (`6,045`) | **10,342** | `&mut self` state machines with held proposals, persistence barriers, Sync overlays, and reclamation (`~4x–6x` proof ratio; gated on `task-d115` step 4). |
| **Ring 3: Protocol-Critical Runtime & Storage Boundary** *(Verified `V3b`)* | [`collector.rs`](../crates/coord-collector/src/collector.rs) (`1,475`), [`reads.rs`](../crates/coord-daemon/src/reads.rs) (`474`), [`node.rs`](../crates/coord-daemon/src/node.rs) + [`voter.rs`](../crates/coord-daemon/src/voter.rs) + [`peer_store.rs`](../crates/coord-daemon/src/peer_store.rs) (`3,524`, incl. `328` for `StoreInstanceId` peer-store checks), [`protocol.rs`](../crates/coord-storage/src/protocol.rs) + [`recovery_map.rs`](../crates/coord-storage/src/recovery_map.rs) + [`journaled.rs`](../crates/coord-storage/src/journaled.rs) (`4,112`) | **9,585** | Connects machines to durable storage and client outcomes: `Collector` settlement paths, `ReadBarrier`, `Node` (`executions_durable_through`, live `reconcile`), `peer_store` first-contact vs mismatch, and `RecoveredProtocol` crash replay. |
| **In-House Qualification TCB** *(Kept permanently; qualified by test)* | [`coord-state`](../crates/coord-state/src/lib.rs) (`2,316`), remaining [`coord-storage`](../crates/coord-storage/src/lib.rs) (`7,864` of `11,976`: `apply`, `intake`, `cut`, `worker`, [`pipeline.rs`](../crates/coord-storage/src/pipeline.rs), `materialize`, `view`, `speculate`, `retry`), remaining [`coord-daemon`](../crates/coord-daemon/src/lib.rs) (`5,281` of `9,279`: `catch_up`, `floor`, `settle`, wiring), remaining [`coord-collector`](../crates/coord-collector/src/lib.rs) (`1,611` of `3,086`: `dispatch`, `admission`), [`coord-checkpoint`](../crates/coord-checkpoint/src/lib.rs) (`5,640`), [`coord-membership`](../crates/coord-membership/src/lib.rs) (`1,401`), [`coord-types`](../crates/coord-types/src/lib.rs) (`2,538`), [`coord-store-api`](../crates/coord-store-api/src/lib.rs) (`471`), plus [`serve.rs`](../bins/coordd/src/serve.rs) & `adapters/kine` | **27,122** *(crate SLOC)* | Qualified by suites that **cannot** retire: `coord-state/tests/differential.rs` (`planner_matches_oracle` -> `KvModel` for `S1`/`S7`), `coord-storage` crash/intake/`negative_controls.sh`/`loom_watch.rs` suites, `coord-checkpoint` (`publication_crash`, `pointer_job`, `off_thread`, faultkit), `coord-daemon` & `coord-membership` tests, `94` Go Kine tests, `284` Python CI tests, and `jepsen.yml`. |
| **Qualified Physical TCB** | `quinn-proto`, `rustls` AWS-LC, `tikv/raft-engine`, `redb`, `blake3` | *(external)* | Qualified via `coord-transport-sim`, `coord-*-faultkit`, `coord-journal-raft-engine` (`tests/journal.rs` reopen + `ThreadAppender::ended` fail-stop), LazyFS power-loss runs, and `cargo xtask check-deps`. |

The non-retirable test floor in §6.5 (`~76%` of the `2,245` Rust nextest tests, by §6.5's never-retired rows) follows directly from continuously qualifying the **In-House Qualification TCB** and **Physical TCB** alongside runtime liveness/budgets.

### 2.2 Static Rust Idiom Audit & `vstd` Method-Gap Census (`coord-core` + `coord-consensus`)

Checking non-test code against `vstd` (`0.0.0-2026-12-06-0432`) yields concrete rewrite/axiom counts for Verus sizing:

| Rust / `std` Construct | Non-Test Count | `vstd` Support & Verification Mitigation |
| --- | ---: | --- |
| `unsafe` / float (`f32`/`f64`) | **0 / 0** | `#![forbid(unsafe_code)]` workspace-wide; no raw-pointer aliasing or float non-determinism proofs required. |
| `BTreeMap` / `BTreeSet` / `VecDeque` types & ctors | **503 / 30** | `vstd::std_specs::btree` specifies construction, `len`, `insert`, `remove`, `get`, `get_mut`, `contains_key`, `clear`, `keys`, `values`, `iter`, and cursors. |
| Unspecified `BTreeMap` / `BTreeSet` methods | **225** | Calls lacking `vstd` specs today must be rewritten to loops or audited as `assume_specification` entries in §6.6's TCB manifest: **`extend` (`120`)**, **`retain` (`51`)**, **`entry` (`43`)**, **`range` (`6`)**, **`pop_first` (`3`)**, **`split_off` (`2`)**. |
| Unspecified iterators & closures | **86 / ~800** | `vstd` now specifies `map`, `filter`, `enumerate`, `rev`, `zip`, `any`, `all`, `find`, `position`, `fold`, and `collect`. Remaining gaps needing loop rewrites: **`chain` (`50`)**, **`flat_map` (`19`)**, **`filter_map` (`17`)**, plus closure annotations (`~800` closures). |
| `hashbrown` (`DigestMap` / `DigestSet`) | **24** (in [`digest.rs`](../crates/coord-consensus/src/digest.rs)) | Uses global `AtomicU64` seed with an unwritten rule that keys are **never iterated**. Encoding an external Verus spec omitting `.iter()` makes non-iteration a compile-time obligation. |
| `Cell<u64>` / `RefCell` | **7 / 0** *(+ 5 `#[cfg(test)]`)* | Five fields (`examined`, `missing_examined`, `selection_read`, `swept`, `release_walked`) are already `#[cfg(test)]`-erased in production. All **`7` non-test `Cell<u64>` fields** reside in [`SelectionCounts`](../crates/coord-consensus/src/recovery.rs) (`recovery.rs:562-594`) and split three ways: **(1) `unreported_undecided`** (`recovery.rs:619, 1002`) **drives `task-d121` condition 5 control flow** (`decide_nothing`) and **must stay executable and enter the functional proof**; **(2) `work`** (`task-d108`) bounds selection cost for budget tests and remains executable while those tests run; **(3) the remaining `5` fields** are campaign telemetry. |
| Dynamic dispatch (`dyn`) | **3** | [`recovery.rs:1829`](../crates/coord-consensus/src/recovery.rs) (`&mut dyn Iterator`) and [`speculation.rs:213-215`](../crates/coord-consensus/src/speculation.rs) (`&dyn Fn`), trivially monomorphized; note `recovery.rs` also carries `~12` `impl Fn` parameters. |
| `postcard` / `HashDomain` (BLAKE3) | **16 / 12** | Isolated in `rows.rs`, `messages.rs`, `capability.rs`, `graph.rs`, `summary.rs`; axiomatize collision resistance and codec bijectivity (or verify codecs in **Vest**). |
| `.unwrap()` / `.expect()` / `panic!` | **102** (`100` consensus, `2` outbox; by the review's count of `100`, `88` sit in Ring 2's `follower.rs` `56`, `leader.rs` `31` and `commands.rs` `1`, plus `2` `unreachable!(` in `follower.rs`, and `12` in Ring 1's `coord-core`/`coord-consensus` and codecs; `coord-journal-api` adds `4`) | Already caused one stress-test crash (`Follower::advance_sync` `expect("installed")`, [`jepsen.md:1542-1553`](operations/jepsen.md)). Kani + Verus eliminate every unproved panic site. |

---

## 3. Realistic Network and Storage Abstractions

A formal soundness claim is only as trustworthy as its environment axioms. Over-idealizing QUIC transport or WAL/B-tree crash semantics invalidates proofs on real deployments.

```mermaid
sequenceDiagram
    participant M as Machine (Leader / Follower)
    participant O as Outbox (BootId Fence)
    participant J as WAL Journal (C <= M <= J)
    participant S as Projection & Exec (D <= E)
    participant N as Non-FIFO Control & Bulk Network

    M->>J: Persist(PersistBatch, barrier, J_sub)
    M->>O: SendWhenDurable(context, requires, frame)
    Note over O: Hold fast/slow acks, promises, and Syncs until JournalDurable
    opt task-d98 EarlyProposal (sends_early_to: 1 + fast_eligible < fast_size)
        M-->>N: Un-synced Proposal (up to all 4 followers at 5 C2 voters)
    end
    alt Normal Journal Sync or Live Indeterminate Reconcile
        J-->>O: StorageEvent::JournalDurable(barrier, J_ack)
        O->>N: Release gated Control/Bulk frames (current BootId & Ballot)
        opt task-d90 ReleaseAtExecution (in-memory E >= durable D)
            M->>S: Execute in memory & emit ReleasedResult
            S-->>M: Node advances D via executions_durable_through -> unlocks CommandTable retire
        end
        J->>S: Lower durable prefix into RecoveryMap / redb (M <= J)
        S-->>M: LocalCheckpointPublished (C <= M)
    else Power-Cut Crash or Failed Sync Panic (ThreadAppender::ended)
        Note over O: Unreleased old-boot Outbox sends discarded permanently
        Note over J: Non-deterministic prefix [J_ack+1 .. J_sub] may persist on disk
        J->>M: Next boot RecoveredProtocol rebuilds durable prefix + StoreInstanceId
    end
```

### 3.1 Realistic Network Abstraction

[`coord-transport`](../crates/coord-transport/src/lib.rs) and [`coord-transport-sim`](../crates/coord-transport-sim/src/lib.rs) define a sharp cryptographic boundary at [`AuthenticatedPeerMessage`](../crates/coord-core/src/event.rs). A realistic formal network model assumes **only**:

1. **Authenticated, Role-Bound Provenance (mTLS + ALPN):** Every delivered [`PeerProvenance`](../crates/coord-core/src/event.rs) faithfully carries `(from: ReplicaId, incarnation: ReplicaIncarnation, role: PeerRole, connection: u64)` of a process that emitted those bytes (assuming TLS 1.3 + [`IdentityBinder`](../crates/coord-transport/src/identity.rs) + `COLLECTOR_LABEL` voter disjointness in [`collector_peer`](../crates/coord-daemon/src/voter.rs)). Byzantine forgery is out of scope; stale incarnations and non-voter/observer frames on peer lanes are in scope and must be rejected by protocol guards.
2. **Non-FIFO Multi-Lane Bag Semantics (Within `Control` and Across `Control`/`Bulk`):** Per [`serve.rs:625-629`](../bins/coordd/src/serve.rs), consensus peer evidence (`Proposal`, votes, `Promise`, `Sync`) travels on **`Lane::Control`**, payload/catch-up transfers (`is_payload_transfer`) travel on **`Lane::Bulk`**, and `Unary`/`Watch` serve client APIs. Because `coord-transport` dispatches one unidirectional stream per turn or re-opened connection, **the formal network model MUST NOT assume per-peer FIFO delivery** even within `Control`. It must allow arbitrary message drops, duplication, intra-`Control` and cross-lane reordering (`Proposal` before `Submit`, votes before `Sync`, old-ballot frames across later ballots), asymmetric link cuts, and mid-transfer aborts of paged `RecoveryReport` / `CatchUpPage` streams.
3. **Exact Early-Send Guard (`Leader::sends_early_to`, `task-d98`):** Unlike `Outbox`-gated messages, un-synced early proposals follow [`Leader::sends_early_to`](../crates/coord-consensus/src/leader.rs) (`leader.rs:2939-2952`): `early && early_ready`, membership in `early_holders` when set, and **`1 + usize::from(quorum.fast_eligible(v)) < quorum.fast_size()`**. At 3 `C2` voters (`fast_size = 2`), fast-set followers wait for journal durability; at **5 `C2` voters (`fast_size = 4`)**, **all four followers — fast-set members included — can receive early proposals before the leader's batch syncs, and any three can durably adopt a slow quorum** before a leader crash. Both 3- and 5-voter schedules ([`early_proposal.rs:217-266`](../crates/coord-consensus/tests/early_proposal.rs)) plus a leader crash right after the third follower adoption must be modeled and replayed.

### 3.2 Realistic Storage Abstraction (Closing Gaps in `coord-sim` & Physical Engine Contract)

[`coord-sim::storage::StorageModel`](../crates/coord-sim/src/storage.rs) (Fidelity Level A) discards all unacknowledged volatile batches on `crash` and never persists a failed batch. To close the soundness gap with Level-B physical storage ([`coord-journal-faultkit`](../crates/coord-journal-faultkit/src/lib.rs)), the formal abstraction models four properties:

1. **Non-Deterministic Crash Persistence & Live `Indeterminate` Reconciliation:** When a process crashes or a batch returns [`StorageError::Indeterminate`](../crates/coord-core/src/event.rs), the disk/page cache may have flushed any prefix `[J_ack + 1 .. J_sub]` before failure:
   - *Crash path:* Post-crash [`RecoveredProtocol`](../crates/coord-storage/src/protocol.rs) must accept any prefix `[J_ack + 1 .. k]`. As a proof-simplification lemma to verify against the machines in `V1a`/`V3d`, an immediate crash persisting `[J_ack + 1 .. k]` should reduce to delivering `JournalDurable(k)`, dropping every `Outbox` message it released in the network, and crashing immediately.
   - *Live-process `Indeterminate`:* On a live node, `Indeterminate` is settled synchronously in [`Node::lower_once`](../crates/coord-daemon/src/node.rs) (`node.rs:2715-2731`) via `store.reconcile()` against the journal's actual durable head before admitting further batches; Ring-3 `V3b` must verify this reconciliation path directly.
2. **Separated Sequence Domains (`C <= M <= J` vs `D <= E` — No Ordering Between `J` and `E`):** Per [`frontier.rs:1-8`](../crates/coord-journal-api/src/frontier.rs), `C`, `M`, and `J` are per-stream `LocalJournalSeq` numbers whereas execution positions are distinct domain coordinates (e.g., a durable promise-only sync advances `J` with `E = 0`, so `J <= E` is false!):
   - **Journal & checkpoint stream frontiers (`LocalJournalSeq`):** `C <= M <= J` (`J` = `JournalDurable`, `M` = `Materialized` including `TIP-0001` `CommitHold`, `C` = `LocalCheckpointPublished`).
   - **Per-boot domain execution frontiers (`ExecPos`):** **`D <= E`**, where `E` is the in-memory executed position (`task-d90` `ReleaseAtExecution`) and **`D`** is [`executions_durable_through`](../crates/coord-daemon/src/node.rs) (`node.rs:2630-2637`). `Node` advances `D` only when the journal batch carrying an execution group's `EstablishedResult` becomes durable (`<= J`), and `D` gates `CommandTable` record retirement (`S8`). Verification harnesses must exercise both a promise-only sync (`J > 0, D = E = 0`) and early release before execution-group durability (`D < E`).
3. **Explicit §5.4 No-Rejoin / No-Rollback Axiom & Separate First-Contact Modeling (`peer_store.rs`, `task-d121`):** [`peer_store.rs:17-33`](../crates/coord-daemon/src/peer_store.rs) only detects a `StoreInstanceId` mismatch where a peer previously durably recorded `PeerStoreV1` for `(replica, incarnation)`. On **first contact** (no prior row), peers still grant a promise, and a wiped candidate unconditionally counts its own empty report; a blanket fence would hide real histories from the proof. Therefore, the formal model must **explicitly assume [Section 5.4](design/tuplesky-design.md#s5-4) (no wipe-and-rejoin and no stale single-voter snapshot rollback under the same `(replica, incarnation)`)**, model first-contact (`None -> journal PeerStoreV1` before machine delivery) separately from known-mismatch (`Some(old) != Some(new) -> refuse`), and verify `peer_store.rs` (`328` SLOC) in `Phase V3b`.
4. **Physical Engine TCB Contract (`raft-engine` Sync Panic & `#369` Item 7 Purge Gate):**
   - **Keep `sync` fail-stop panic:** `raft-engine` panicking (`expect("pipe::sync()")`) on failed `fsync` is the required safe behavior because Linux may mark failed-sync pages clean ([`coord-journal-faultkit/src/lib.rs:64-70`](../crates/coord-journal-faultkit/src/lib.rs)). In the absence of workspace `panic = "abort"`, voter-wide stop is guaranteed by [`ThreadAppender::ended`](../crates/coord-storage/src/pipeline.rs) (`pipeline.rs:449-488`, `task-j05` step 5; likewise `ThreadMaterializer::ended` at `pipeline.rs:216-221`): a panic on the appender worker drops `done` without acknowledging, poisons the `RaftEngineJournal` mutex ([`journal.rs:783-853`](../crates/coord-journal-raft-engine/src/journal.rs)), and causes the domain thread to panic immediately on `TryRecvError::Disconnected` before any gated `Outbox` frame can leave, while reopen validation ([`tests/journal.rs:1024-1077`](../crates/coord-journal-raft-engine/tests/journal.rs)) verifies the intact prefix on restart.
   - **Exclude non-durable WAL purge until `#369` item 7:** [`RaftEngineJournal::maintain`](../crates/coord-journal-raft-engine/src/journal.rs) (`journal.rs:760-778`) is the sole caller of `purge_expired_files` and has **no production caller today** ([`guard.rs:97-98`](../crates/coord-journal-raft-engine/src/guard.rs)). We exclude non-durable WAL file deletion from the storage TCB claim today and require post-purge `DirSync`, faultkit non-durable unlink modeling, and safe reopen verification on resurrected files as an **entry condition of `#369` item 7** (the future GC driver).

---

## 4. Target Soundness Properties, Toolchain Choice & Integration Costs

### 4.1 Formal Soundness Properties (`S1–S9`, Covering Simulator Oracles `1–4` & `7–9`)

| Property ID | Soundness Property & Explicit Premises | Simulator Oracle & Owning Phase |
| --- | --- | --- |
| **S1** | **Total Execution Prefix & Agreement (abstract instance `I` for `task-d115`):** Every voter executes a prefix of one total domain sequence; any learned/executed instance has identical `(deps, admission, position, response)` across voters and `RecoveredProtocol` restarts (modulo `coord-state` determinism). **`O12` ([Section 5.5](design/tuplesky-design.md#s5-5)):** `O12` is the voter's runtime conflicting-decision stop; proving `S1` makes `O12` unreachable under environmental axioms, while `O12` stays enabled in production as defense-in-depth against broken axioms (e.g., an illegal disk restore). | `Oracle 1, 3, 4` *(V1–V3d)* |
| **S2** | **Durable Decision Survival Across `select_counted` & `Sync`s *(under `CONSERVATIVE_KEY` and `H(reports)`)*:** Every instance decided fast across a fast quorum of durable states or decided slow across a majority of durable adoptions — including 3-of-5 early-proposal durable follower adoptions before leader sync or collector learning — is preserved by every subsequent [`select_counted`](../crates/coord-consensus/src/campaign.rs) (`campaign.rs:847-864`, under **both** `SelectionRules` / `decide_nothing` settings and wait state) and every bound/installed `Sync` via a matching carry or a justified executed-and-forgotten prefix ([§4.9 case 1](design/tuplesky-design.md#s4-9)), forbidding conflicting re-proposal or replacement of a decided payload with `NOTHING_ADMISSION` while permitting safe refusal/wait. *(Unconditional closure of `H(reports)` and [Section 4.9](design/tuplesky-design.md#s4-9) sits in `V0a` + `V3a` + `V3d`.)* | `Oracle 3` *(V2c conditional; V3a+V3d unconditional)* |
| **S3** | **Monotonic Durable Promises & Outbox Fencing:** No voter emits a promise, vote, or `Sync` for a ballot `< promised` across crashes or same-boot elections; `Outbox::release` emits a send iff all required `BarrierId`s are `JournalDurable` in current `BootId`, `durable_through >= required_journal_seq`, and `ballot >= promised`. | `Oracle 2` *(V2a+V3b+V3d)* |
| **S4** | **Path-Log Injectivity & `entry_order` Acyclicity *(under BLAKE3 collision resistance, `CONSERVATIVE_KEY`, and `H(reports)`)*:** Equal `PathLog` heads imply identical conflict ancestor history; `recovery::entry_order` is acyclic on all reachable `SyncDecision`s. *(`CONSERVATIVE_KEY` is required by [`model.rs:2591-2604`](../crates/coord-consensus/tests/model.rs)'s `known_gap_` multi-key pin.)* | `Oracle 4` *(V2b–V2c conditional; V3d closed)* |
| **S5** | **Client `Collector` Outcome Agreement & `ReadBarrier` Linearizability:** Distinguish the response envelope (`OutcomeV1::Ok`) from logical outcome (`Committed` vs canonical `NOTHING_ADMISSION` refusal). Every `OutcomeV1::Ok` settled by a `Collector` arises via one of four valid paths — (1) `VoteSet::learned` + matching `ReleaseGate`, (2) `AnswerOnRelease` `ReleaseV2` matching `admission`, (3) committed-state [`settle_from_record`](../crates/coord-collector/src/collector.rs) (`collector.rs:2004-2034`, including `entry.from_record` without live votes or a `Release`), or (4) decided-nothing canonical refusal ([`refusal.rs:772-799`](../crates/coord-collector/tests/refusal.rs)) — and all paths agree on one unique logical outcome per `CommandId` across retries and restarts. `ReadBarrier` serves a materialized state linearizable wrt completed writes. | Collector + Reads *(V3b+V3d)* |
| **S6** | **Quorum-Certified Floor & Sealed Handoff Safety:** No two `ActivatedFloor` certificates certify conflicting subjects at one position and every majority discovery observes `>=` any activated floor; `SealCertificate` and `CancellationCertificate` never both certify; successor activation requires a successor majority holding the exact `TerminalCertificate` `terminal_root`. | Floor/Handoff *(V2d+V3d)* |
| **S7** | **Released-Result Determinism Across Crash & Healing (`task-d90`):** Every execution and early `ReleasedResult` (`D <= E`) of a command produces byte-identical `ResponseV1` before a crash, after crash replay, and once healed (modulo `coord-state` determinism qualified in `differential.rs`). | `Oracle 7` *(V3b+V3d)* |
| **S8** | **Journal-Durable Execution Gate on Forgetting (`task-d90`):** A voter forgets a command from `CommandTable`/`CommandSlab` only once its execution group is durable in the journal (`position <= D`, fed by [`Node`](../crates/coord-daemon/src/node.rs) `executions_durable_through` from `J`). | `Oracle 8` *(V3a+V3b+V3d)* |
| **S9** | **Vote–Payload Row Durability Correspondence & Converse (`task-d90`):** Every published fast/slow ack, durable leader proposal, and report entry claiming payload presence rests on a durable payload row at that voter; conversely, any pre-acceptance omitted by selection for lack of payload across a reporting majority was never decided unless already durably executed (`left_out_executed`). | `Oracle 9` *(V3b+V3d)* |

*(Note: Simulator `Oracle 5` [Section 13.1 resource budgets] and `Oracle 6` [liveness / progress after healing] lie outside `S1–S9` safety and remain tested continuously in CI.)*

### 4.2 2026 Formal Verification Toolchain Evaluation (Baseline: Verus-Only Deductive Proof)

| Toolchain | Role in TIP-0002 Baseline | Fit & Effort | Limitations & Re-Plan Controls |
| --- | --- | --- | --- |
| **TLA+ / Apalache + CI Trace Validation** | **Design exploration (`V0a`–`V1a`) & sampled trace validation (`V1b`) ONLY** *(no duplicate TLAPS inductive proof)*. | **3–6 weeks** to formalize `Leader::sends_early_to`, `C <= M <= J` vs `D <= E`, `peer_store` first-contact/mismatch, and `seeds.json` (`141` seeds) + `protocol_sim.rs` rows `1–24`. | Bounded model checking + sampled traces; unbounded global induction lives once in Verus (`V3d`), avoiding a hand-translated second prover. |
| **Verus (+ `vstd` / PoWER / Vest)** | **Sole deductive logic for Rings 1–3 (`V1d`–`V3b`) AND the system-level inductive proof (`V3d`).** | **2–4 months** for Ring 1 (`8,274` SLOC) gated by `V1d` `outbox.rs` spike; **~80,000–120,000 proof LoC (`~9–15+ months`)** at `4x–6x` ratio for Rings 2–3 (`19,927` SLOC) + `V3d`, subject to Post-`V2` re-plan. | Must close `225` unspecified `BTreeMap`/`BTreeSet` calls + `86` iterator combinators (`chain`/`flat_map`/`filter_map`), keep `SelectionCounts::unreported_undecided` executable, and manage SMT/toolchain friction (§4.3). |
| **Kani** | **Tactical CI panic-freedom & bounded checks (`V1c`).** | **2–3 weeks** across Ring 1's `16` panic sites (`12` in `coord-core`/`coord-consensus`, `4` in `coord-journal-api`) and bounded `Outbox::release == Outbox::walk`; Ring 2's `90` are `V3a`'s. | SAT explosion on `BTreeMap` and BLAKE3 precludes multi-node induction. |
| **Creusot / Aeneas (`Charon -> Lean 4`)** | **Deferred / Not in baseline.** | Evaluated against `recovery.rs` (`1,484` SLOC, `7` `Cell<u64>`, `~12` `impl Fn`). | A second prover on the module with the worst bug history risks unchecked drift between two definitions of `ReportEntry` / `SyncDecision` and `impl Fn`/`Cell` friction; requires an explicit TIP amendment + checked bridge only if `V2c` hits a hard Verus SMT blocker. |
| **Stateright** | **Superseded by `V1a` Apalache + Verus `V3d`.** | Moderate incremental value on finite actors (`model.rs`). | Bounded (`3–5` voters, `capacity <= 4`); `model.rs` scenario tests stay as `H(reports)` non-vacuity witnesses instead. |

### 4.3 Verus Toolchain, Formatting, Dependency & SMT Integration Engineering

Adopting Verus adds four non-trivial engineering requirements addressed directly in `Phase V1d` and §6.6:
1. **Dual-Toolchain Isolation (`rustc 1.94.1` / MSRV `1.90` vs Verus):** [`rust-toolchain.toml`](../rust-toolchain.toml) pins `1.94.1` and `Cargo.toml` enforces MSRV `1.90` (`-D warnings`), whereas Verus pins its own `rustc` fork and weekly `vstd` (`0.0.0-<date>`). Production `coordd` builds **MUST NOT link `vstd`**: `Ghost`/`Tracked` specs live behind `cfg(verus_keep_ghost)` / lightweight zero-dependency erasure macros so `cargo build --release -p coordd` and the `msrv` CI job compile identically on standard `rustc` while a pinned Verus CI job verifies proofs.
2. **Code Formatting (`cargo xtask fmt --check`):** Standard `rustfmt` skips `verus! { ... }` blocks; CI will pair `rustfmt` with pinned `verusfmt` checks across all `verus!` regions.
3. **Dependency Firewall (`xtask check-deps` & `deny.toml`):** Adding `vstd` + proc-macro verification deps on the Verus cfg path requires explicit cfg-scoped exceptions in [`xtask/src/deps.rs`](../xtask/src/deps.rs) and [`deny.toml`](../deny.toml) while keeping `cargo check-deps --offline` green for production builds.
4. **Measured Proof Time & Z3 Stability:** The `~1–3 min` modular proof-check budget is a design target pending measurement in `V1d`'s [`outbox.rs`](../crates/coord-core/src/outbox.rs) (`415` SLOC) pilot. Proofs must pin Z3 versions, isolate trigger-heavy lemmas behind `#[verifier::opaque]`, enforce per-function `rlimit`, and audit every `assume_specification` in §6.6's TCB manifest.

---

## 5. Runtime Performance Impact & Zero-Regression Guardrails

### 5.1 Consensus CPU Share in Production Profiling

Per `task-d75` `perf` measurements ([`tuplesky-impl-notes.md`](tuplesky-impl-notes.md)) and [`tip-0001-perf.md`](tip-0001-perf.md):
- The entire **domain loop** accounts for **41% of total Leader CPU** and **39% of total Follower CPU** (`59–61%` goes to Tokio/QUIC transport, `raft-engine` syncs, `redb` materialization, and checkpoints).
- Inside the domain loop, `Leader::step` / `Follower::step` takes **23%** (`Outbox::filing` is `2.1–2.3%`, and `pump_reads` is `14%` on the leader, dominated by storage snapshot reads).
- **Net share:** Pure `coord-core` + `coord-consensus` transition logic represents **`~9.0–9.4%` of total voter CPU** (`~80–150 µs/op` of `790–1,370 µs/op` total server CPU in `CI-Steelman-1`/`2`) and **`< 1–3%` of WAN RTT** ([`wan-results.md`](operations/wan-results.md)).

### 5.2 Quantified Impact of Restructuring Options

| Restructuring Choice | What Verification Requires | Net Runtime Throughput / CPU Impact | Grounding Evidence |
| --- | --- | --- | --- |
| **1. Ghost state, specs & proof lemmas** | Verus `Ghost<T>`, `Tracked<T>`, `spec fn`, `proof fn`; keep `SelectionCounts::unreported_undecided` (control flow) and `work` (`task-d108` budget test) executable; 5 other debug counters (`examined` etc.) are already `#[cfg(test)]`. | **`0.0%` CPU, `0 B` RAM** | Ghost items erase before `rustc`/LLVM codegen and eventually replace debug [`Outbox::walk`](../crates/coord-core/src/outbox.rs) checks once equivalence is proved. |
| **2. Explicit loops, `vstd` gaps & `&mut` sub-struct splitting** | Rewriting **`86`** iterator combinators (`chain`/`flat_map`/`filter_map`), **`225`** unspecified `BTreeMap`/`BTreeSet` calls (`extend`/`retain`/`entry`/`range`/`pop_first`/`split_off`), and `&mut self` field splits in `leader.rs` / `follower.rs`. | **`~0%` (`±0.5%`)** | With `lto = "thin"` and `codegen-units = 1` ([`Cargo.toml`](../Cargo.toml)), LLVM optimizes explicit loops identically and proven bounds elide panic checks. |
| **3. Dense `Vec` arena slabs (`CommandSlab` / `LedgerSlab`)** | Replacing `BTreeMap<CommandId, _>` lookups with `u32`-indexed `Vec<Option<Slot>>` slabs (`vstd` `Seq<T>`). | **`+3.30%` ops/s** (`-6.8%` follower loop CPU, `-28.4 µs/op`) | Directly measured in `poc3-flat-slab` ([`tip-0001-perf.md`](tip-0001-perf.md)). **Verification ergonomics and performance align.** |
| **4. Keeping [`DigestMap`](../crates/coord-consensus/src/digest.rs) via external spec vs. reverting** | Specify `DigestMap` without `.iter()`, vs. reverting `24` call sites to `BTreeMap`. | **`0%`** (external spec) vs. **`-2%` to `-3.5%` ops/s** (revert) | `32`-byte B-tree probes took `19%` of leader loop CPU (`25–30 µs/cmd` `memcmp`) before `DigestMap` (`task-d60`). |
| **5. Proving [`Outbox`](../crates/coord-core/src/outbox.rs) index refinement vs. removing index** | Proving indexed `on_barrier`/`on_cut` release equals `Outbox::walk`, vs. deleting the index. | **`0%`** (refinement) vs. **`-2%` to `-3%` ops/s** (`+17–27 µs/cmd`) | `task-d69` measured linear `Outbox` walking at `5–7%` of follower loop CPU; linear walks also risk tripping `tail_ratio` (`+0.30`). |
| **6. Codec handling (`postcard` vs. verified `Vest`)** | Axiomatizing `postcard` round-trips, or generating zero-copy **Vest** codecs. | **`0%` to `±1%`** | Vest runs zero-copy over byte slices; must preserve `task-d60` single-pass encoding (`-9.5 µs/cmd`). |
| **7. Anti-Pattern: Functional state-cloning extraction** | Pure `fn step(State, Event) -> State` (Dafny/Coq/Lean extraction style). | **`-15%` to `-35%` ops/s** & **`2.5x–4x` RSS** | Allocator/copies were `~33%` of leader CPU pre-`task-d60`; structural-sharing `imbl` raised RSS to `454–594 MiB` (`MemEngine`). |
| **8. Anti-Pattern: De-pipelining storage & network** | Removing `CommitHold` / `RecoveryMap` (`TIP-0001`), `task-d89`, `task-d90`, `task-d98`, or `ProposalFrame` (`task-d102`/`task-d115`). | **`-30%` to `-70%+` ops/s** & **`+1 fsync` / `+0.5 WAN RTT`** | `TIP-0001`'s Phase 1+2 prototype measured **`+41.2%–45.4%` throughput** (`0.77x -> 1.09x etcd-tls` at `30c`) against `b233be1a` with the `task-d117` knockout, more than `main` has realized so far (see the plan's TIP-0001 amendment); trips [`command-cost-baseline.json`](../scripts/ci/command-cost-baseline.json). |

### 5.3 Four Performance Guardrails

1. **Express pipelining in ghost state, never by removing async overlaps:** Keep `task-d89`, `task-d90`, `task-d98`, `task-d102`/`task-d115`, and `TIP-0001` `CommitHold` + `RecoveryMap`; track un-synced prefixes and `D <= E` durability in zero-cost `Ghost` maps.
2. **Adopt `TIP-0001` Phase 2a's `CommandSlab` / `LedgerSlab`:** Dense `u32` slab indexing simplifies Verus proofs (avoiding `BTreeMap` key-ordering quantifiers) while delivering `+3.3%` throughput (evaluated once on the slab PR).
3. **Prove index refinement rather than simplifying data structures:** Keep `DigestMap` (with `.iter()` omitted from its spec) and prove `Outbox::release` refines `Outbox::walk` as a `spec fn`.
4. **Gate every verification refactor on [`command-cost.sh`](../scripts/bench/command-cost.sh) + [`command_cost.py`](../scripts/ci/command_cost.py):** Generate `cost.json` and pass it explicitly to [`command-cost-baseline.json`](../scripts/ci/command-cost-baseline.json) gating plus `TIP-0001`'s `30c` `jepsen.yml` non-regression gate ([Section 6 of TIP-0001](tip-0001-perf.md#6-verification--acceptance-gates)).

---

## 6. Phased Verification Roadmap & Acceptance Gates

```mermaid
flowchart LR
    CI0["Immediate CI PR: Checked-Release Profile for protocol_sim & Progress"]
    V0b["V0b: Land collector-v1.md Alignment Now"]
    V0a_V1["Phase V0a + V1: Apalache Model (seeds.json + Sec 4.9), Rows 1-24 Trace Bridge, Kani & V1d outbox.rs Verus Spike"]
    V2["Phase V2: Verus Ring-1 Kernel (8,274 SLOC, Conditional S2/S4) + Re-Plan Gate"]
    V3abc["Phase V3a-V3c: Verus Ring-2/3 Refinement (19,927 SLOC, Gated on d115 Step 4) + #369 Item 7 Purge Gate"]
    V3d["Phase V3d: Required System-Level Verus Distributed Transition Proof (S1-S9 + Linearizability)"]
    Done["End-to-End Machine-Checked Protocol Soundness (Modulo Qualified In-House & Physical TCB)"]
    Ret["Post-V3d + 1-Release Soak: Property-Mapped & Mutation-Gated Safety Sweep Retirement"]

    V0b -.-> V0a_V1
    V0a_V1 -->|"141 seeds + Rows 1-24 traces + outbox.rs Verus spike"| V2
    V2 -->|"Verified Ring 1 + Post-V2 re-plan + d115 go/no-go"| V3abc
    V3abc -->|"Verified Ring 2/3 actors, Collector, ReadBarrier, PeerStore, D <= E"| V3d
    V3d --> Done
    V3d -->|"1-release weekly sweep soak + mutation controls + rule x fence smoke kept"| Ret
    CI0 -.->|"Immediate PR speedup independent of retirement"| Ret
```

### 6.1 Phase V0 — Immediate Spec Alignment, `task-d115` Sequencing & V0a Scope
- **V0b (Immediate doc PR, decoupled from TIP-0002 approval):** Update [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) today to match [`vote.rs:329-369`](../crates/coord-consensus/src/vote.rs): path **and** `same_set` dependency equality for fast learning (`task-d34`), and a leader proposal plus a majority of durable adoptions for slow learning (`task-d19`).
- **V0a (Re-scoped Section 4.9 / [`task-d125`](design/tuplesky-prs-plan.md#task-d125) residual — solved inside `V1a`):** Per [`#312`](https://github.com/tuplesky/tuplesky/issues/312), unbounded transitive dependency carry (no field verifies a stale `ACCEPT` predating the deciding ballot) and blanket `Behind` refusal on `< COMMIT` links (breaks `task-d33`'s required `ACCEPT` carry acceptance and stalls domains on undecided dependencies) were already examined and set aside. Instead, use `Phase V1a`'s small Apalache model — calibrated to reproduce seeds `507` and `2564` with `task-d125`'s check off, and the source-`ACCEPT` residual with `task-d125` on across both `decide_nothing` settings while preserving post-heal progress — to evaluate `#312`'s beta candidates (wire label `W`, the installer-side rule with campaign/catch-up liveness check, or explicit report/`Sync` evidence; any wire change gated by [Section 11.7](design/tuplesky-design.md#s11-7) mixed-version takeover tests).
- **V0c (`task-d115` per-command start & step-4 gate):** Start `V1–V2` immediately on today's per-command protocol (`S1`/`S2` stated over an abstract decided entry so frames instantiate it later); hold `V3a` (`Leader`/`Follower`) until [`task-d115` step 4](design/tuplesky-batching-rule.md#10-the-frame-as-the-unit-of-decision)'s performance go/no-go; if step 5 proceeds, add a flagged-suffix (`>= a`) refinement proof with mixed-version boundary takeover tests.

### 6.2 Phase V1 — Bounded Exploration (`V0a`/`V1a`), Trace Validation (`V1b`), Kani (`V1c`) & Verus Spike (`V1d`)
- **V1a (TLA+ / Apalache bounded model & corpus calibration):** Formalize crash-recovering protocol + `Collector` + `ReadBarrier` under intra-`Control`/cross-lane non-FIFO bags, exact [`Leader::sends_early_to`](../crates/coord-consensus/src/leader.rs) (`1 + fast_eligible(v) < fast_size()`, replaying 3- and 5-voter [`early_proposal.rs:217-266`](../crates/coord-consensus/tests/early_proposal.rs) plus crash after the 3rd follower adoption), separated `C <= M <= J` vs `D <= E` (exercising promise-only sync `J > 0, D = E = 0` and early release `D < E`), and separated [`peer_store.rs`](../crates/coord-daemon/src/peer_store.rs) first-contact vs mismatch under explicit §5.4 axioms. Accept the model only when it reproduces the **`141` kept seeds** in [`seeds.json`](../crates/coord-consensus/fixtures/protocol_sim/seeds.json) + `507`/`2564` when corresponding fixes are disabled.
- **V1b (`protocol_sim` CI trace validation across rows `1–24`):** Emit structured JSON transition traces from [`protocol_sim.rs`](../crates/coord-consensus/tests/protocol_sim.rs) **rows `1–24`** (covering `task-d90` rows `19–22`, `task-d98` rows `18` & `23`, and `task-d106` row `24`) across explicit `rule × fence` combinations, with counters verifying injected faults and post-heal recovery occurred, validating refinement against `V1a`.
- **V1c (Kani bounded harnesses, `task-d136`):** Clear Ring 1's `16` panic paths (`12` in `coord-core` and Ring-1 `coord-consensus` with its codecs, `4` in `coord-journal-api`) and check bounded `Outbox::release == Outbox::walk`. The other `90` (`88` `.unwrap()`/`.expect()` and `2` `unreachable!`) sit in Ring 2 (`follower.rs`, `leader.rs`, `commands.rs`) and are `V3a`'s.
- **V1d (`outbox.rs` Verus Pilot Spike & Sizing Gate, `task-d137`):** Verify [`outbox.rs`](../crates/coord-core/src/outbox.rs) (`415` SLOC at `04260e0`; the pilot verifies the file as `task-d130` (#380) leaves it, with a durable floor per lane) against `Outbox::walk` through every workspace gate (`rustc 1.94.1`, MSRV `1.90`, `verusfmt` + `xtask fmt`, `xtask check-deps --offline`, pinned Z3), measuring actual proof-to-code ratio, Z3 check duration, and solver stability before committing to `Phase V2–V3` schedules.

### 6.3 Phase V2 — Deductive Verification of Ring 1 Pure Kernel (`8,274` SLOC) + Re-Plan Gate
- **V2a (`coord-core` barrier & capability proofs in Verus):** Verify [`Outbox`](../crates/coord-core/src/outbox.rs) (`on_barrier`/`on_cut` refines `Outbox::walk` and enforces all four [Section 4.8](design/tuplesky-design.md#s4-8) release conditions) and [`EstablishedResult`](../crates/coord-core/src/capability.rs) / `ReleasedResult` closure invariants.
- **V2b (Normal-case quorum, ballot, path-log & learner proofs):** Verify `quorum.rs`, `phase.rs`, `vote.rs`, `ballot.rs`, `graph.rs` (`PathLog` injectivity under BLAKE3 collision axiom), `learner.rs`, `speculation.rs`, `catch_up.rs`, `feature.rs`, and `replay.rs` in Verus.
- **V2c (Conditional decision survival & `entry_order` acyclicity in Verus):** Prove conditional **S2** and **S4** for [`select_counted`](../crates/coord-consensus/src/campaign.rs) (`campaign.rs:847-864`, covering both `decide_nothing` rule settings and wait state, keeping `SelectionCounts::unreported_undecided` executable) and `entry_order` **explicitly assuming `CONSERVATIVE_KEY` and `H(reports)`**, keeping `model.rs` scenario tests as witnesses that `H(reports)` is non-vacuous.
- **V2d (Floor, handoff & journal-API proofs):** Verify [`floor.rs`](../crates/coord-consensus/src/floor.rs), [`handoff.rs`](../crates/coord-consensus/src/handoff.rs) (`S6`), and [`coord-journal-api`](../crates/coord-journal-api/src/lib.rs) (`StreamHead` reconciliation, `Frontiers` `C <= M <= J` monotonicity).
- **Post-V2 Re-Plan Gate:** Using measured `V1d` + `V2` proof-to-code ratio, Z3 runtimes, and `task-d115` step 4's go/no-go, re-estimate Ring 2–3 (`~80k–120k` proof LoC) before starting `V3a`. *(Intermediate results prior to `V3d` remain labeled bounded model checking + component refinement proofs.)*

### 6.4 Phase V3 — Host Refinement (`V3a–V3b`), Engine Contract (`V3c`) & System-Level Proof (`V3d`)
- **V3a (Ring 2: `CommandSlab` & actor refinement, `10,342` SLOC):** Adopt `TIP-0001` Phase 2a's `CommandSlab`/`LedgerSlab`, prove `CommandTable` preserves `CONSERVATIVE_KEY` chains across `reclaim`, and prove `Leader` & `Follower` establish the replica-local invariants required by `H(reports)` and `S8` without removing pipelining. `S8` is stated against `task-d131`'s pruned prefix of execution ordinals (which changes what `executed_before` answers for a forgotten command) and `task-d27`'s trim of history, as they stand when `V3a` starts, and Ring 2's `90` panic sites are proved unreachable or rewritten here.
- **V3b (Ring 3: runtime, collector & storage boundary, `9,585` SLOC):** Verify all four `OutcomeV1::Ok` settlement paths in [`Collector`](../crates/coord-collector/src/collector.rs) (`S5`), [`ReadBarrier`](../crates/coord-daemon/src/reads.rs), [`Node`](../crates/coord-daemon/src/node.rs) (`executions_durable_through` `D <= E`, live `Indeterminate` `reconcile`), [`peer_store.rs`](../crates/coord-daemon/src/peer_store.rs) (`328` SLOC first-contact vs mismatch), and [`RecoveredProtocol`](../crates/coord-storage/src/protocol.rs) / [`JournaledStore::attach`](../crates/coord-storage/src/journaled.rs), discharging `S7`, `S8`, and `S9`.
- **V3c (Physical Storage TCB Contract & `#369` Item 7 Entry Gate, `task-d141`):** Keep `raft-engine`'s `sync` panic fail-stop (`ThreadAppender::ended` + mutex poison + `tests/journal.rs:1024-1077`), document `raft-engine` purge exclusion in the storage TCB contract today, and gate `#369` item 7 (first production caller of `maintain()`) on adding post-purge `DirSync`, faultkit non-durable unlink modeling, and safe reopen verification on resurrected files.
- **V3d (Required System-Level Distributed Transition & Inductive Invariant Proof in Verus):** Define the composed multi-voter + `Control`/`Bulk` non-FIFO network bag + `C <= M <= J` / `D <= E` storage + crash/restart transition system (`Init` + `Next`) in **Verus**, prove machine-checked preservation of a global inductive invariant (discharging **`H(reports)` unconditionally** across arbitrary ballots, early proposals, and crashes), and derive **`S1–S9` plus client-history linearizability** modulo the enumerated **In-House Qualification TCB** and **Physical TCB**.

### 6.5 CI Wall-Clock Optimization vs. Evidence-Gated Test Retirement

Measurements from baseline `04260e0` ([`x86_64` job `150659557467`](https://github.com/tuplesky/tuplesky/actions/runs/48982826840/job/150659557467): Test step `74.6 min`, `2,245` nextest tests, `17,307` test-seconds on 4 cores; 12-run CI spread: `x86_64` `38.7–77.6m`, `aarch64` `35.0–59.0m`, `rule-on` `25.8–55.9m`; weekly [`protocol-sim-sweep.yml`](../.github/workflows/protocol-sim-sweep.yml): `139` jobs hitting `97–107m` of `120m` on `every row (debug checks)`) show test count and wall-clock runtime are nearly orthogonal:

| Suite / Subset | Test Count | Baseline Test-s (4 cores) | Share of PR Test Step | Disposal & Rationale |
| --- | ---: | ---: | ---: | --- |
| [`protocol_sim.rs`](../crates/coord-consensus/tests/protocol_sim.rs) (`12` debug seeds) | `48` *(+ `rule-on` job)* | `13,272 s` | **76.7%** *(+ `33.8m` `rule-on`)* | **Track 1 (Immediate CI PR):** Run in an optimized profile with `coord-core` + `coord-consensus` `debug_assertions = true` (retaining `Outbox::walk` check; per-seed cost projected to drop from `~18` to `<= 1` CPU-min, unmeasured until `task-d132`'s matched runs). **Track 2 (Post-`V3b`+`V3d`+Soak):** Retire redundant multi-seed safety runs per property, keeping an explicit `rule × fence` + catch-up + rows `1–24` + `141`-seed `seeds.json` smoke matrix with fault/healing counters. |
| [`activation.rs:10453-10529`](../crates/coord-consensus/tests/activation.rs) capped-`Sync` progress test | `1` | `1,651 s` (`27.5m`) | **9.5%** | **Never retired (Liveness):** S1–S9 do not imply progress; move to optimized/scheduled profile immediately rather than deleting. |
| Other `coord-consensus` suites (`activation`, `follower`, `catch_up`, `floor`, `handoff`) | `482` | `768 s` | **~4.4%** | **Retire safety-only subsets ONLY after `V3b`+`V3d`** (mapped per test to `S1–S9`, remaining coverage, and guard-mutation controls); saves almost no CI time, reduces maintenance burden. |
| [`tests/model.rs`](../crates/coord-consensus/tests/model.rs) named scenarios | `45` | `20 s` | **0.1%** | **Never retired:** Keep as non-vacuity witnesses (`0.1%` runtime) confirming `H(reports)` admits every real scenario. |
| [`coord-state/tests/differential.rs`](../crates/coord-state/tests/differential.rs) (`planner_matches_oracle`) | `~11` | `< 1 s` (`0.345 s` oracle) | **< 0.01%** | **Never retired** until KV planner itself refines a formal KV spec (guards `coord-state` determinism in `S1`/`S7`). |
| Remaining In-House & Physical TCB suites + `CASES` in `negative_controls.sh` | `~1,650+` Rust, `94` Go, `284` Py | `~1,596 s` | **~9.2%** | **Never retired:** Qualifies `coord-storage`, `coord-daemon`, `coord-checkpoint`, `coord-membership`, `coord-*-faultkit`, `loom_watch.rs`, `lazyfs-kill.yml`, `negative_controls.sh` `CASES` (incl. `coord-journal-api`'s `head::tests::a_completion_after_reconcile_settled_its_batch_is_refused`), QUIC/TLS/Authn, Go Kine, `command_cost.py`, `jepsen.yml`. |

**Mandatory Conditions Before Retiring Any Safety Test (`Post-V3b` + `V3d`):**
1. **Immediate CI profile fix ships separately:** Profile optimization does not wait on verification and delivers most wall-clock savings upfront; any post-retirement CI runtime claim stays a projection until measured on matched runs.
2. **Evidence-mapped per-property retirement table:** Each candidate test maps explicitly to its proved theorem (`S1–S9`), checked hypotheses (`H(reports)`), remaining In-House/Physical TCB integration checks, and a passing guard-removal mutation control.
3. **Full Oracle coverage (`V3b` + `V3d` + 1-release soak):** Multi-seed simulator sweeps remain active on CI/weekly schedules until both `V3b` (`S7`–`S9`) and `V3d` system induction land in CI **and** run side by side with the weekly sweep for **one full release cycle**.
4. **Explicit `rule × fence` smoke floor preserved:** Even after retirement, CI keeps an explicit `PROTOCOL_SIM_DECIDE_NOTHING` × fence matrix covering catch-up, rows `1–24`, and the `141` [`seeds.json`](../crates/coord-consensus/fixtures/protocol_sim/seeds.json) scenarios with activity counters asserting faults and healing fired, plus `Oracle 5` (budgets) and `Oracle 6` (liveness).

### 6.6 Acceptance Gates for Every Verification PR
1. **No performance regression:** Generate and gate command cost per [`build-test.yml:153-160`](../.github/workflows/build-test.yml):
   ```bash
   scripts/bench/command-cost.sh "$RUNNER_TEMP/command-cost"
   python3 scripts/ci/command_cost.py gate \
     --baseline scripts/ci/command-cost-baseline.json \
     "$RUNNER_TEMP/command-cost/cost.json"
   ```
   Evaluate [`CommandSlab`](../crates/coord-consensus/src/commands.rs)'s `>= +3%` speedup **once** against its own matched baseline on the slab PR (`>= 0%` non-regression on `TIP-0001` `30c` `jepsen.yml` pairs for subsequent proof-only PRs).
2. **Proof-era mutation controls, hypothesis witnesses & `negative_controls.sh` `CASES` check:** Note that [`negative_controls.sh`](../scripts/ci/negative_controls.sh) (`15` cases) currently exercises 5 journal-first storage guards (`coord-storage`, `coord-journal-api`, `coord-checkpoint`), not Ring 1–2 consensus. Therefore every proof milestone must run: (a) a scripted **guard-removal code mutation** per theorem (`S1–S9`) that forces Verus verification to fail; (b) **hypothesis witness checks** confirming [`model.rs`](../crates/coord-consensus/tests/model.rs) scenarios and `V1b` traces satisfy conditional premises (`CONSERVATIVE_KEY`, `H(reports)`); (c) **`seeds.json` (`141` seeds) violation replay** verifying each fixed bug reappears in the `V1a` model when its fix is toggled off; and (d) an automated check ensuring no test referenced by `negative_controls.sh` `CASES` is removed.
3. **Dual-toolchain, formatting, firewall & zero-`assume` manifest gate:** Clean `rustc 1.94.1` and MSRV `1.90` (`-D warnings`) production builds without `vstd`, clean `cargo xtask fmt --check` + `verusfmt` and `cargo xtask check-deps --offline`, pinned Verus/Z3 pass within measured bounds, and **zero `assume` / `admit`** outside the CI-gated TCB manifest (covering `assume_specification` for any remaining `vstd` gaps, `DigestMap`, BLAKE3 collision resistance, `postcard` bijectivity, §5.4 no-rejoin/no-rollback, and the `raft-engine` contract).

---

## 7. Open Decisions for Maintainer Review

**Disposition (Dec 13).** Exercising tiebreaker authority after Astra's and Fable's reviews of Rev 1 (`1413604`):
1. **Start `V1–V2` now on the per-command protocol; gate `V3a` on `task-d115` step 4's go/no-go.** `S1`/`S2` are parameterized over an abstract decided entry so per-command proofs serve as step 4's reference and flagged frame suffixes (`>= a`) refine cleanly if step 5 proceeds, with mixed-version boundary takeover tests.
2. **Decouple `V0b` immediately; resolve `V0a` inside `V1a`'s bounded model.** [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) (`V0b`: path + `same_set` dependencies for fast learning; leader proposal + majority durable adoptions for slow learning) lands immediately in its own doc PR. `V0a` drops `#312`'s two rejected remedies and uses `V1a`'s model — calibrated to reproduce seeds `507`/`2564` with `task-d125` off and the residual with it on, across both `decide_nothing` rules with post-heal progress — to evaluate `#312`'s beta candidates (`W`, installer rule, or report/`Sync` evidence + §11.7 mixed-version gate).
3. **Verus-only for both Ring 1–3 proofs and the required `Phase V3d` system-level proof.** Apalache/TLA+ handles bounded `V0a`/`V1a` exploration and `V1b` trace checks only (no duplicate TLAPS or Aeneas/Lean 4 proofs and no unchecked cross-prover `ReportEntry`/`SyncDecision` bridge). `Phase V2` commits after `V1d`'s [`outbox.rs`](../crates/coord-core/src/outbox.rs) spike; Ring 2–3 commits after a Post-`V2` re-plan gate.
4. **Keep `raft-engine` in the qualified TCB under an explicit engine contract.** Preserve `sync` panic fail-stop (`ThreadAppender::ended` + mutex poison + `tests/journal.rs:1024-1077`), exclude non-durable WAL purge deletion from the current storage claim, and make post-purge `DirSync` + faultkit unlink modeling + resurrected-file reopen verification an entry gate of `#369` item 7.
5. **Decouple immediate CI profile optimization from post-`V3d` per-property test retirement.** Switch `protocol_sim` and heavy progress runs to an optimized checked-release profile in a standalone CI PR now (saving most wall-clock time without proof risk). Safety-test retirement occurs only per property after `V3b` (`S7`–`S9`) + `V3d` + a 1-release side-by-side soak, gated on guard-removal mutation controls and zero `assume`, while permanently keeping progress tests, `differential.rs`, `model.rs` scenario witnesses, `rule × fence` rows `1–24` + `seeds.json` smoke runs, and `negative_controls.sh` `CASES`.

**Plan mapping (Dec 13).** The plan's TIP-0002 amendment maps each phase to a task: the CI profile `task-d132`, `V0b` `task-d133`, `V0a`+`V1a` `task-d134`, `V1b` `task-d135`, `V1c` `task-d136`, `V1d` `task-d137`, `V2` with its re-plan gate `task-d138`, `V3a` `task-d139`, `V3b` `task-d140`, `V3c` `task-d141`, `V3d` `task-d142`, and retirement `task-d143`.

The questions as they were originally posed:

1. **Sequencing with `task-d115` (`FrameDecision`):** Should `Phase V1–V2` target the current per-command consensus state machine now, or wait for [`task-d115` Section 10](design/tuplesky-batching-rule.md#10-the-frame-as-the-unit-of-decision) (`FrameLog`/`FrameDecision`) to land so TLA+ and Verus specs do not need a rewrite?
2. **Closing the Section 4.9 / `task-d125` residual (`#369` item 6):** Approve prioritizing closure of the uncommitted-`ACCEPT` forgotten-dependency double-decision residual (and reconciling [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) with [`vote.rs`](../crates/coord-consensus/src/vote.rs)) as `Phase V0` ahead of deductive code proofs.
3. **Proof toolchain for [`recovery.rs`](../crates/coord-consensus/src/recovery.rs):** Standardize exclusively on **Verus** across Rings 1–3 (single build/CI toolchain), or allow a hybrid **Verus + Aeneas/Lean 4** split for `recovery.rs`'s multi-source graph acyclicity and decision-survival proofs?
4. **Physical storage TCB scope (`Phase V3c`):** Decide whether `raft-engine`'s `sync` panic and missing post-purge directory `fsync` (surfaced by [`coord-journal-faultkit`](../crates/coord-journal-faultkit/src/lib.rs)) should be addressed upstream/in-wrapper before claiming full storage-boundary soundness, or recorded as explicit operational TCB limits.
5. **CI gating & slow-test retirement policy (§6.5):** Approve swapping out subsumed finite model tests (`Post-V2`) and the `protocol-sim-rule-on` PR job / multi-seed debug `protocol_sim` runs (`Post-V3a`, keeping a `--release` budget/liveness smoke test and `negative_controls.sh`) as Verus proofs gate `crates/coord-core` and `crates/coord-consensus` PRs?
