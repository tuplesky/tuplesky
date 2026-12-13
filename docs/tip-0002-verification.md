# TIP-0002: Layered Formal Verification of Core Protocol Soundness Under Realistic Network and Storage Abstractions

**Status:** Proposed  
**Tracking issue:** [tuplesky/tuplesky#381](https://github.com/tuplesky/tuplesky/issues/381)  
**Related issues & PRs:** [tuplesky/tuplesky#369](https://github.com/tuplesky/tuplesky/issues/369), [tuplesky/tuplesky#364](https://github.com/tuplesky/tuplesky/issues/364), [tuplesky/tuplesky#365](https://github.com/tuplesky/tuplesky/pull/365) ([`tip-0001-perf.md`](tip-0001-perf.md))  
**Baseline:** `main` (`04260e0`)  
**Related design & spec docs:** [`tuplesky-design.md`](design/tuplesky-design.md), [`tuplesky-batching-rule.md`](design/tuplesky-batching-rule.md), [`tuplesky-prs-plan.md`](design/tuplesky-prs-plan.md), [`swiftpaxos-mapping.md`](../spec/swiftpaxos-mapping.md), [`collector-v1.md`](../spec/collector-v1.md)

---

## 1. Summary, Motivation & Goals

### 1.1 Executive Verdict

**Formally verifying TupleSky's core protocol soundness under realistic network and storage abstractions is architecturally highly feasible via a layered verification pipeline, while a single monolithic deductive proof of the current tree is premature for protocol-theoretic — not Rust-mechanical — reasons.**

TupleSky was engineered from inception with rare structural preconditions for formal methods ([Section 18](design/tuplesky-design.md#s18)):
- **Zero-`unsafe`, `#![no_std]` pure core:** `coord-types`, `coord-core`, `coord-consensus`, `coord-state`, `coord-journal-api`, and `coord-store-api` forbid `unsafe` and carry no async runtime, OS clocks, RNGs, or sockets.
- **Sans-I/O state machine & capability firewall:** [`DeterministicMachine::step`](../crates/coord-core/src/machine.rs) processes owned [`Event`](../crates/coord-core/src/event.rs)s into owned [`Effect`](../crates/coord-core/src/effect.rs)s. [`Outbox`](../crates/coord-core/src/outbox.rs) gates network release on boot-scoped durability barriers, while [`xtask/src/deps.rs`](../xtask/src/deps.rs) (`cargo xtask check-deps`) statically enforces both `CORE_FORBIDDEN` dependency isolation and an AST scan confining `PeerProvenance::from_transport`, `PeerProvenance::from_local_voter`, and `VerifierToken::for_boundary` to audited boundary crates.

These boundaries eliminate roughly 80% of the verification tax (`tokio` scheduling, shared-memory lock interleavings, pointer aliasing, ambient time/entropy) that stalls verification of conventional Rust distributed systems. However, four realities govern how verification must be sequenced:

1. **TupleSky extends NSDI'24 SwiftPaxos far beyond its published proof scope.** Academic SwiftPaxos assumes infinite volatile memory, fixed membership, and no crash restarts ([`swiftpaxos-mapping.md`](../spec/swiftpaxos-mapping.md)). TupleSky adds durable cuts ([Section 4.8](design/tuplesky-design.md#s4-8)), bounded [`CommandTable`](../crates/coord-consensus/src/commands.rs) retirement (`task-d05`, `task-d10`, `task-d77`), stricter learning and path-log adoption rules (`task-d19`, `task-d34`), pipelined execution ahead of journal durability (`task-d89`, `task-d90`), early un-synced proposals to non-fast-set followers (`task-d98`), `AnswerOnRelease` / `BatchedRound` collector routing (`task-d100`, `task-d102`), `NOTHING_ADMISSION` & `StoreInstanceId` fencing (`task-d121`), quorum-certified checkpoint floors (`task-52`), and sealed epoch handoff (`task-54`).
2. **Simulation and Jepsen proved testing alone cannot close corner cases — and an open soundness residual remains.** Seeded deterministic simulation ([`protocol_sim.rs`](../crates/coord-consensus/tests/protocol_sim.rs)) and Jepsen ([`jepsen.md`](operations/jepsen.md)) uncovered **20+ subtle safety counterexamples** ([`tuplesky-impl-notes.md`](tuplesky-impl-notes.md)), including `#99` (`CommandTable::retire` clearing `CONSERVATIVE_KEY` -> Elle `G1a` divergence), 5-voter slow-path recovery losses (`task-d19`), premature path-log synchronization (`task-d34`), and post-promise adoption races. Crucially, [Section 4.9](design/tuplesky-design.md#s4-9) (`task-d125`, tracked in `#369` item `6 residual`) still documents an **unclosed theoretical double-decision residual** where a command `x` decided, executed, and forgotten by committed holders, demoted to `PRE-ACCEPT` elsewhere, and named only by an uncommitted `ACCEPT` `y` can be re-proposed and decided a second time — a schedule random simulation has never reached.
3. **Prose specification drift and active `task-d115` frame evolution.** [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) still describes counting `FastAck`s with matching `deps` toward a slow majority and omits `same_set` on fast learning, whereas [`vote.rs:329-369`](../crates/coord-consensus/src/vote.rs) (`VoteSet::learned_by` / `VoteSet::learned_slow_by`) already enforces the stricter `task-d19` / `task-d34` rules. In parallel, [`tuplesky-batching-rule.md`](design/tuplesky-batching-rule.md#10-the-frame-as-the-unit-of-decision) (`task-d115` Section 10) transitions contended consensus to **frame-unit decisions** (`FrameLog` / `FrameDecision`). Locking down 10k+ lines of imperative Rust proofs before closing the invariant and aligning on `task-d115` would cause major proof churn.
4. **Slow bounded verification sweeps are hitting CI wall-clock and matrix ceilings.** Code PRs in [`build-test.yml`](../.github/workflows/build-test.yml) already consume **`55–59 min`** each on `rust (x86_64)` and `rust (aarch64)` plus **`54 min`** on `protocol-sim-rule-on`, while the weekly [`protocol-sim-sweep.yml`](../.github/workflows/protocol-sim-sweep.yml) approaches GitHub's `256`-job matrix cap. Because modular Verus/Z3 proof checking runs in **`~1–3 min`** and proves safety universally across arbitrary topologies and histories, milestone-gated retirement of subsumed finite models, single-bug interleaving scripts, and multi-seed safety sweeps makes verification **net-negative on CI runner time** (`~65–75%` PR compute savings, cutting PR CI latency from `~58 min` to `~12–18 min`).

### 1.2 Goals & Non-Goals

- **Goals:**
  1. Close open protocol soundness residuals and align prose specifications with implemented predicates before heavyweight deductive proof investment (`Phase V0`).
  2. Establish a formal TLA+ / Apalache transition specification over **realistic network and storage abstractions**, continuously checked against real Rust execution traces from `protocol_sim.rs` (`Phase V1`).
  3. Mechanically verify the pure algebraic, barrier, quorum, recovery, floor, and handoff kernel (**`6,734` executable SLOC**) in **Verus** (with optional Lean 4 specialist discharge via Aeneas for complex graph lemmas) (`Phase V2`).
  4. Extend refinement proofs to the imperative replica machines, collector, read barrier, and journaled store recovery (`Phase V3`) with **zero runtime throughput regression** (and `+3.3%` upside via `TIP-0001` Phase 2a slabs).
  5. **Retire subsumed slow tests & reallocate CI budget** as proof milestones close (`~440–700` redundant tests / `~35k–52k` test LoC retired across Phases `V2`–`V3`, saving `~65–75%` of PR runner minutes while preserving physical TCB, liveness, performance, and negative-control gates).
- **Non-Goals:**
  - **No runtime de-pipelining or functional state cloning:** Never sacrifice `TIP-0001` throughput (`1.08x–1.09x etcd-tls` at `30c`), `task-d89`/`task-d90`/`task-d98` pipelining, or `CommitHold` to make proofs easier.
  - **No full verification of third-party engines or crypto primitives:** `tikv/raft-engine`, `redb`, `quinn-proto`, `rustls`/AWS-LC, and `blake3` remain qualified TCB boundaries tested by `coord-*-faultkit`, `coord-transport-sim`, and LazyFS power-loss harnesses rather than re-proved from scratch.
  - **No retirement of unproved TCB or liveness checks:** Physical storage/network faultkits, [`negative_controls.sh`](../scripts/ci/negative_controls.sh) + spec-vacuity checks, Go Kine golden wire fixtures, [`command_cost.py`](../scripts/ci/command_cost.py), and [`jepsen.yml`](../.github/workflows/jepsen.yml) are explicitly retained.

---

## 2. Verification Surface & Trusted Computing Base (TCB) Rings

To keep proof effort tractable while covering client-visible linearizability, the system decomposes into four concentric verification rings:

```mermaid
flowchart TB
    Top["Top-Level Linearizability & Single-Decision Spec (S1-S6)"]
    subgraph R1["Ring 1: Pure Algebraic & Barrier Kernel (6,734 SLOC; 7,558 w/ Codecs)"]
        Core["coord-core: Outbox, EstablishedResult, ReleasedResult (1,063 SLOC)"]
        Pure["17 Pure coord-consensus Modules: vote, ballot, quorum, graph, recovery, floor, handoff (5,671 SLOC)"]
        JApi["coord-journal-api: StreamHead, Frontiers C <= M <= J (1,540 SLOC)"]
    end
    subgraph R2["Ring 2: Imperative Replica Actor Machines (10,342 SLOC)"]
        Table["CommandTable / CommandSlab (1,101 SLOC)"]
        Actors["Leader (3,196 SLOC) & Follower (6,045 SLOC)"]
    end
    subgraph R3["Ring 3: Protocol-Critical Runtime & Storage Boundary (~10,797 SLOC)"]
        Coll["Collector & ReadBarrier (1,949 SLOC)"]
        Driver["Node & Voter Outbox / Durability Drivers (3,196 SLOC)"]
        Store["JournaledStore, RecoveryMap & RecoveredProtocol (4,112 SLOC)"]
    end
    subgraph TCB["Qualified Physical TCB (Faultkits, Sim & xtask check-deps)"]
        Net["quinn-proto + rustls AWS-LC (coord-transport-sim)"]
        Disk["raft-engine WAL + redb Projection (coord-*-faultkit, LazyFS)"]
    end
    Top <-- "Inductive Safety Proof (Phase V1-V2)" --> R1
    R1 <-- "Host Refinement Proof (Phase V3)" --> R2
    R2 <-- "Event / Effect & Replay Contract (Phase V3)" --> R3
    R3 <-- "Realistic Network & Storage Abstractions" --> TCB
```

### 2.1 Measured Codebase Census

Measuring non-blank, non-comment, non-`#[cfg(test)]` executable source lines (SLOC) across the protocol and boundary crates:

| Verification Ring | Modules / Components | Executable SLOC | Verification Readiness & Tool Fit |
| --- | --- | ---: | --- |
| **Ring 1: Pure Algebraic & Barrier Kernel** | [`coord-core`](../crates/coord-core/src/lib.rs) (`1,063`: [`outbox.rs`](../crates/coord-core/src/outbox.rs), [`capability.rs`](../crates/coord-core/src/capability.rs), [`effect.rs`](../crates/coord-core/src/effect.rs), [`event.rs`](../crates/coord-core/src/event.rs)) + 17 pure [`coord-consensus`](../crates/coord-consensus/src/lib.rs) modules: [`recovery.rs`](../crates/coord-consensus/src/recovery.rs) (`1,484`), [`campaign.rs`](../crates/coord-consensus/src/campaign.rs) (`606`), [`summary.rs`](../crates/coord-consensus/src/summary.rs) (`581`), [`handoff.rs`](../crates/coord-consensus/src/handoff.rs) (`539`), [`ballot.rs`](../crates/coord-consensus/src/ballot.rs) (`483`), [`vote.rs`](../crates/coord-consensus/src/vote.rs) (`296`), [`floor.rs`](../crates/coord-consensus/src/floor.rs) (`272`), [`graph.rs`](../crates/coord-consensus/src/graph.rs) (`265`), [`quorum.rs`](../crates/coord-consensus/src/quorum.rs) (`197`), [`speculation.rs`](../crates/coord-consensus/src/speculation.rs) (`171`), [`learner.rs`](../crates/coord-consensus/src/learner.rs) (`167`), [`catch_up.rs`](../crates/coord-consensus/src/catch_up.rs) (`151`), [`feature.rs`](../crates/coord-consensus/src/feature.rs) (`145`), [`replay.rs`](../crates/coord-consensus/src/replay.rs) (`135`), [`phase.rs`](../crates/coord-consensus/src/phase.rs) (`64`), [`role.rs`](../crates/coord-consensus/src/role.rs) (`58`), [`publication.rs`](../crates/coord-consensus/src/publication.rs) (`57`) | **6,734** *(7,558 w/ `rows.rs`, `messages.rs`, `digest.rs`, `lib.rs`)* | Pure structs and functions over `BTreeMap`/`BTreeSet`/`Vec`. [`Outbox::walk`](../crates/coord-core/src/outbox.rs) already serves as an executable reference spec. **Directly tractable in Verus (and Aeneas/Lean 4 for `recovery.rs`).** |
| **Ring 2: Imperative Replica Actor Machines** | [`commands.rs`](../crates/coord-consensus/src/commands.rs) (`1,101`), [`leader.rs`](../crates/coord-consensus/src/leader.rs) (`3,196`), [`follower.rs`](../crates/coord-consensus/src/follower.rs) (`6,045`) | **10,342** | Large `&mut self` state machines with held-proposal queues, multi-batch persistence tracking, Sync overlays, and table reclamation. High proof-to-code ratio (`~4x–6x` in Verus). |
| **Ring 3: Protocol-Critical Runtime & Storage Boundary** | [`coord-journal-api`](../crates/coord-journal-api/src/lib.rs) (`1,540`), [`collector.rs`](../crates/coord-collector/src/collector.rs) (`1,475`), [`reads.rs`](../crates/coord-daemon/src/reads.rs) (`474`), [`node.rs`](../crates/coord-daemon/src/node.rs) + [`voter.rs`](../crates/coord-daemon/src/voter.rs) (`3,196`), [`coord-storage`](../crates/coord-storage/src/lib.rs) ([`protocol.rs`](../crates/coord-storage/src/protocol.rs) + [`recovery_map.rs`](../crates/coord-storage/src/recovery_map.rs) + [`journaled.rs`](../crates/coord-storage/src/journaled.rs): `4,112`) | **10,797** *(~11.6k w/ remaining boundary helpers)* | Proving `coord-consensus` alone cannot prove client linearizability: `Collector` holds client learning & `AnswerOnRelease`, `ReadBarrier` serves unlogged current reads, `Node` advances `executions_durable_through`, and `RecoveredProtocol` rebuilds crash state. |

### 2.2 Static Rust Idiom Audit (`coord-core` + `coord-consensus`)

| Rust Language Construct | Non-Test Occurrences | Verification Impact & Mitigation |
| --- | ---: | --- |
| `unsafe` / floating point (`f32`/`f64`) | **0 / 0** | `#![forbid(unsafe_code)]` workspace-wide; no float non-determinism or raw-pointer aliasing proofs required. |
| `BTreeMap` / `BTreeSet` / `VecDeque` | **503 / 30** | Supported via Verus external specs (`vstd::std_specs::btree`); ordered iteration yields deterministic traces. |
| `hashbrown` (`DigestMap` / `DigestSet`) | **24** (confined to [`digest.rs`](../crates/coord-consensus/src/digest.rs)) | Uses global `AtomicU64` seed with an unwritten rule that keys are **never iterated**. Encoding an external Verus spec for `DigestMap` that omits `.iter()` turns this human discipline into a compile-time proof obligation. |
| `Cell<u64>` / `RefCell` | **27 / 0** | Zero `RefCell`s; `26` of `27` `Cell<u64>` uses are diagnostic work-budget counters on `&self` reads (`examined`, `swept`, `work`) that erase cleanly to `Ghost` or telemetry hooks. |
| Dynamic dispatch (`dyn`) | **3** | [`recovery.rs:1829`](../crates/coord-consensus/src/recovery.rs) (`&mut dyn Iterator`) and [`speculation.rs:213-215`](../crates/coord-consensus/src/speculation.rs) (`&dyn Fn`), trivially monomorphized into generic parameters. |
| `postcard` / `HashDomain` (BLAKE3) | **16 / 12** | Isolated in [`rows.rs`](../crates/coord-consensus/src/rows.rs), [`messages.rs`](../crates/coord-consensus/src/messages.rs), [`capability.rs`](../crates/coord-core/src/capability.rs), [`graph.rs`](../crates/coord-consensus/src/graph.rs), [`summary.rs`](../crates/coord-consensus/src/summary.rs). Axiomatize cryptographic collision resistance and codec bijectivity (or verify codecs via **Vest**). |
| `.unwrap()` / `.expect()` / `panic!` | **102** (`100` consensus, `2` outbox) | One (`Follower::advance_sync` `expect("installed")`) already caused a real crash in stress testing ([`jepsen.md:1542-1553`](operations/jepsen.md)). Kani + Verus eliminate every unproved panic path. |

---

## 3. Realistic Network and Storage Abstractions

A formal soundness claim is only as trustworthy as the environment axioms it assumes. Over-idealizing QUIC streams or WAL/B-tree crash semantics invalidates proofs on real deployments.

```mermaid
sequenceDiagram
    participant M as Machine (Leader / Follower)
    participant O as Outbox (BootId Fence)
    participant J as WAL Journal (J_ack <= J_sub)
    participant S as Materializer & Ckpt (C <= M)
    participant N as Non-FIFO Multi-Lane Network

    M->>J: Persist(PersistBatch, barrier, J_sub)
    M->>O: SendWhenDurable(context, requires, frame)
    Note over O: Hold fast acks, slow acks, promises, and Syncs
    opt task-d98 EarlyProposal (non-fast-set follower only)
        M-->>N: Un-synced Proposal (pre-JournalDurable)
    end
    alt Normal Journal Sync
        J-->>O: StorageEvent::JournalDurable(barrier, J_ack)
        O->>N: Release gated frames (if current BootId & Ballot)
        opt task-d90 ReleaseAtExecution (E >= J_ack)
            M->>M: Execute in memory & emit ReleasedResult
            Note over M: CommandTable retirement still waits for executions_durable_through
        end
        J->>S: Lower durable prefix into RecoveryMap / redb (M <= J_ack)
        S-->>M: LocalCheckpointPublished (C <= M)
    else Power-Cut Crash before J_ack
        Note over O: Unreleased old-boot Outbox sends discarded permanently
        Note over J: Realistic crash persists non-deterministic prefix [J_ack+1 .. J_sub]
        J->>M: Next boot RecoveredProtocol rebuilds durable prefix + StoreInstanceId
    end
```

### 3.1 Realistic Network Abstraction

[`coord-transport`](../crates/coord-transport/src/lib.rs) and [`coord-transport-sim`](../crates/coord-transport-sim/src/lib.rs) define a sharp cryptographic boundary at [`AuthenticatedPeerMessage`](../crates/coord-core/src/event.rs). A realistic formal network model assumes **only**:

1. **Authenticated, Role-Bound Provenance (via mTLS + ALPN):** Every delivered [`PeerProvenance`](../crates/coord-core/src/event.rs) faithfully carries `(from: ReplicaId, incarnation: ReplicaIncarnation, role: PeerRole, connection: u64)` of a process that emitted those bytes (assuming TLS 1.3 + [`IdentityBinder`](../crates/coord-transport/src/identity.rs) + `COLLECTOR_LABEL` voter disjointness in [`collector_peer`](../crates/coord-daemon/src/voter.rs)). Byzantine message forgery is out of scope; stale incarnations and non-voter/observer frames on peer lanes are in scope and must be rejected by protocol guards.
2. **Non-FIFO Multi-Lane Bag Semantics (No Per-Peer Ordering):** Production transport multiplexes across four independent QUIC [`Lane`](../crates/coord-transport/src/lane.rs)s (`Control`, `Unary`, `Watch`, `Bulk`) and dispatches peer evidence one frame per unidirectional stream. Therefore, **the formal network model MUST NOT assume per-peer FIFO delivery**. It must permit arbitrary message drops, duplication, cross-stream reordering (`Proposal` before `Submit`, votes before `Sync`, old-ballot frames arriving across later ballots), asymmetric link cuts, and mid-transfer stream drops of paged `RecoveryReport` / `CatchUpPage` streams.
3. **Explicit Early-Send Modeling (`task-d98`):** While `Outbox`-gated messages only enter the network bag after `JournalDurable`, `task-d98` early proposals to non-fast-set followers enter the network *before* journal durability. The network/storage model must explicitly track these pre-durable messages to prove fast-quorum intersection cannot rely on them.

### 3.2 Realistic Storage Abstraction (Closing Gaps in `coord-sim`)

Notably, [`coord-sim::storage::StorageModel`](../crates/coord-sim/src/storage.rs) (Fidelity Level A) is **strictly more idealized** than TupleSky's real [`JournaledStore`](../crates/coord-storage/src/journaled.rs) + [`RecoveryMap`](../crates/coord-storage/src/recovery_map.rs) + `raft-engine` stack: `StorageModel::crash` discards *all* unacknowledged volatile batches, and `StorageModel::fail` never persists a failed batch. To close the soundness gap with Level-B physical reality ([`coord-journal-faultkit`](../crates/coord-journal-faultkit/src/lib.rs)), the formal storage abstraction must model four properties:

1. **Non-Deterministic Crash Persistence of Unacknowledged Tails (`Indeterminate`):** When a process crashes or a batch fails with [`StorageError::Indeterminate`](../crates/coord-core/src/event.rs), the disk/OS page cache may have flushed **any prefix** `[J_ack + 1 .. J_sub]` of submitted-but-unacknowledged batches before power loss. The post-crash [`RecoveredProtocol`](../crates/coord-storage/src/protocol.rs) state must therefore be allowed to observe batches for which `JournalDurable` was never delivered to `Outbox` prior to the crash.
2. **Four Distinct Asynchronous Frontiers (`C <= M <= J` and In-Memory `E`):**
   - `J` (`JournalDurable`): authoritative durability gate for consensus votes, promises, and `Sync` rows.
   - `M` (`Materialized`): asynchronous projection and [`RecoveryMap`](../crates/coord-storage/src/recovery_map.rs) state (`M <= J`, including `TIP-0001` `CommitHold` batches).
   - `C` (`LocalCheckpointPublished`): local recovery checkpoint floor (`C <= M <= J`, [`Frontiers`](../crates/coord-journal-api/src/frontier.rs)).
   - `E` (`Executed` in memory): under `task-d90` (`ReleaseAtExecution`), `E` may advance ahead of `J` to release client results early, while [`CommandTable`](../crates/coord-consensus/src/commands.rs) record retirement remains strictly gated on [`executions_durable_through`](../crates/coord-daemon/src/node.rs) (`<= J`).
3. **`StoreInstanceId` Amnesia Fencing & Explicit Environmental Axiom:** A wiped disk boots with a fresh `StoreInstanceId` and is fenced by [`CountedStore`](../crates/coord-consensus/src/recovery.rs) (`task-d121`). The formal storage contract must explicitly record the [Section 5.4](design/tuplesky-design.md#s5-4) environmental assumption: **no individual voter's disk image is ever restored from a stale snapshot preserving the same `StoreInstanceId`**.
4. **Physical Engine TCB & Known Faultkit Caveats:** We abstract `JournalEngine` / `LocalEngine` via checksummed atomic prefix append and torn-tail truncation rather than verifying `raft-engine` / `redb` internals. Two physical gaps documented in [`coord-journal-faultkit`](../crates/coord-journal-faultkit/src/lib.rs) must be tracked in Phase `V3`: `raft-engine` panics on failed `sync`, and omits directory `fsync` after log-file purge (allowing deleted WAL files to reappear on power loss).

---

## 4. Target Soundness Properties & 2026 Toolchain Evaluation

### 4.1 Formal Soundness Properties

| Property ID | Soundness Property | Scope Covered |
| --- | --- | --- |
| **S1** | **Total Execution Prefix & Single-Decision Agreement (`O12`):** Every voter executes a prefix of one total domain sequence; any learned/committed/executed command has identical `(deps, admission, position, response)` across all voters and across `RecoveredProtocol` restarts. | Ring 1 + Ring 2 + `RecoveredProtocol` |
| **S2** | **Fast & Slow Decision Survival Across Recovery Quorums:** Every command satisfying `VoteSet::learned` (fast path or slow path) over durable voter states is selected with identical `(deps, admission)` by `recovery::select_decided` for every quorum-intersecting majority of recovery reports (closing the [Section 4.9](design/tuplesky-design.md#s4-9) residual). | `vote.rs`, `recovery.rs`, `campaign.rs` |
| **S3** | **Monotonic Durable Promises & Outbox Fencing:** No voter ever emits a promise, vote, or `Sync` for a ballot `< promised` across crashes or same-boot elections; `Outbox::release` emits a send iff all required `BarrierId`s are `JournalDurable` in current `BootId`, `durable_through >= required_journal_seq`, and `ballot >= promised`. | `ballot.rs`, `outbox.rs`, `node.rs` |
| **S4** | **Path-Log Injectivity & `entry_order` Acyclicity:** Equal `PathLog` heads imply identical conflict ancestor history under BLAKE3 collision resistance; `recovery::entry_order` is acyclic on all reachable `SyncDecision`s. | `graph.rs`, `recovery.rs` |
| **S5** | **Client Collector Release & `ReadBarrier` Linearizability:** A `Collector` releases an `Ok` response only when `VoteSet::learned` + matching `ReleaseGate` (or `AnswerOnRelease` `ReleaseV2` matching `admission`) holds; `ReadBarrier` serves a state at or after every write completed prior to invocation and strictly ordered before subsequent writes. | `collector.rs`, `reads.rs`, `speculation.rs` |
| **S6** | **Quorum-Certified Floor & Sealed Handoff Safety:** No two `ActivatedFloor` certificates certify conflicting subjects at one position and every majority discovery observes `>=` any activated floor; no `SealCertificate` and `CancellationCertificate` both certify; successor activation requires a successor majority holding the exact `TerminalCertificate` `terminal_root`. | `floor.rs`, `handoff.rs` |

### 4.2 2026 Formal Verification Toolchain Comparison

| Toolchain | What It Proves | Fit for TupleSky | Estimated Effort | Principal Limitations |
| --- | --- | --- | --- | --- |
| **TLA+ / Apalache (+ TLAPS) + CI Trace Validation** | Unbounded (TLAPS) or symbolic bounded (Apalache/TLC) protocol safety over async network + crash prefixes; trace validation checks real `protocol_sim.rs` Rust traces against the spec. | **Highest immediate ROI.** Directly catches protocol design flaws (e.g., [Section 4.9](design/tuplesky-design.md#s4-9) residual) before code proofs. | **3–6 weeks** (spec + trace bridge); +2–3 mos for TLAPS inductive invariant. | Trace validation verifies *sampled* runs, not exhaustive code-path equivalence. |
| **Verus (+ `vstd` / Anvil / PoWER / Vest)** | Machine-checked **deductive soundness & host refinement directly on compiled Rust** (`coordd` artifact). | **Best Rust-native deductive fit.** Supports `&mut` structs, `Vec`, `BTreeMap`/`BTreeSet`, zero-cost `Ghost`/`Tracked` capability tokens (`Outbox`, `EstablishedResult`), PoWER crash invariants, and Vest binary codecs. | **2–4 months** for Ring 1 (`6.7k` SLOC); **9–15+ months** for Ring 2–3 (`~21k` SLOC, aided by 2026 proof synthesis). | Requires replacing heavy iterator combinators (`396` `.iter()` chains) with explicit loops + loop invariants. |
| **Creusot (Why3) / Aeneas (`Charon -> Lean 4`)** | Deductive functional correctness of safe Rust; Lean 4 excels at complex graph/set inductions. | **Best specialist complement for [`recovery.rs`](../crates/coord-consensus/src/recovery.rs)** (`1,484` SLOC), where graph acyclicity and multi-source candidate proofs strain SMT quantifiers. | **1–3 months** on targeted Ring-1 pure algorithms. | Smaller ecosystem than Verus for distributed host state-machine refinement and `std` collection specs at 20k+ SLOC scale. |
| **Kani** | Bit-precise bounded absence of panics (`unwrap`/`expect`), overflow, and small-bound functional equivalence on unmodified Rust. | **High tactical ROI, low friction.** Ideal for clearing `102` panic sites and verifying `Outbox::release == Outbox::walk`. | **2–3 weeks** for Ring-1 CI harnesses. | SAT/CBMC state explosion on `BTreeMap` and BLAKE3 precludes multi-node consensus induction. |
| **Stateright** | Exhaustive finite-state model checking directly over in-memory Rust `Leader`/`Follower` structs. | **Moderate incremental value.** Extends existing finite Rust tests (`model.rs`, `floor.rs`, `handoff.rs`) with full actor-level BFS. | **2–4 weeks** (state canonicalization + symmetry reduction). | Bounded to `3–5` voters, `capacity <= 4`, and `2–3` ballots; does not yield unbounded proof. |

---

## 5. Runtime Performance Impact & Zero-Regression Guardrails

### 5.1 Consensus CPU Share in Production Profiling

Per `task-d75` `perf` measurements ([`tuplesky-impl-notes.md`](tuplesky-impl-notes.md)) and [`tip-0001-perf.md`](tip-0001-perf.md):
- The entire **domain loop** accounts for **41% of total Leader CPU** and **39% of total Follower CPU** (`59–61%` goes to Tokio/QUIC transport, `raft-engine` syncs, `redb` materialization, and checkpoints).
- Inside the domain loop, `Leader::step` / `Follower::step` takes **23%** (`Outbox::filing` is `2.1–2.3%`, and `pump_reads` is `14%` on the leader, dominated by storage snapshot reads).
- **Net share:** Pure `coord-core` + `coord-consensus` transition logic represents **`~9.0–9.4%` of total voter CPU** (`~80–150 µs/op` of `790–1,370 µs/op` total server CPU in `CI-Steelman-1`/`2`) and **`< 1–3%` of WAN RTT** ([`wan-results.md`](operations/wan-results.md)).

### 5.2 Quantified Impact of Restructuring Options

Measurements from [`tip-0001-perf.md`](tip-0001-perf.md) and [`tuplesky-impl-notes.md`](tuplesky-impl-notes.md) (`task-d60`, `task-d69`, `TIP-0001` alternating pairs) directly bound the runtime cost of every verification refactoring choice:

| Restructuring Choice | What Verification Requires | Net Runtime Throughput / CPU Impact | Grounding Evidence |
| --- | --- | --- | --- |
| **1. Ghost state, specs & proof lemmas** | Verus `Ghost<T>`, `Tracked<T>`, `spec fn`, `proof fn`. | **`0.0%` CPU, `0 B` RAM** | Erased prior to `rustc`/LLVM codegen; replaces debug-only [`Outbox::walk`](../crates/coord-core/src/outbox.rs) and `26` runtime `Cell<u64>` work counters. |
| **2. Explicit loops & `&mut` sub-struct splitting** | Rewriting iterator combinators (`396` `.iter()` chains) and splitting `&mut self` methods in [`leader.rs`](../crates/coord-consensus/src/leader.rs) / [`follower.rs`](../crates/coord-consensus/src/follower.rs). | **`~0%` (`±0.5%`)** | With `lto = "thin"` and `codegen-units = 1` ([`Cargo.toml`](../Cargo.toml)), LLVM compiles slice/`Vec` loops identically and proven bounds elide panic checks. |
| **3. Dense `Vec` arena slabs (`CommandSlab` / `LedgerSlab`)** | Replacing `BTreeMap<CommandId, _>` lookups with `u32`-indexed `Vec<Option<Slot>>` slabs (`vstd` `Seq<T>`). | **`+3.30%` ops/s** (`-6.8%` follower loop CPU, `-28.4 µs/op`) | Directly measured in `poc3-flat-slab` ([`tip-0001-perf.md`](tip-0001-perf.md)). **Verification ergonomics and performance align.** |
| **4. Keeping [`DigestMap`](../crates/coord-consensus/src/digest.rs) via external spec vs. reverting** | Trust/specify `DigestMap` without `.iter()`, vs. reverting `24` call sites to `BTreeMap`. | **`0%`** (external spec) vs. **`-2%` to `-3.5%` ops/s** (revert) | `32`-byte B-tree probes took `19%` of leader loop CPU (`25–30 µs/cmd` `memcmp`) before `DigestMap` (`task-d60`). |
| **5. Proving [`Outbox`](../crates/coord-core/src/outbox.rs) index refinement vs. removing index** | Proving indexed `on_barrier`/`on_cut` release equals `Outbox::walk`, vs. deleting the index. | **`0%`** (refinement) vs. **`-2%` to `-3%` ops/s** (`+17–27 µs/cmd`) | `task-d69` measured linear `Outbox` walking at `5–7%` of follower loop CPU; linear walks also risk tripping `tail_ratio` (`+0.30`). |
| **6. Codec handling (`postcard` vs. verified `Vest`)** | Axiomatizing `postcard` round-trips, or generating zero-copy **Vest** codecs. | **`0%` to `±1%`** | Vest runs zero-copy over byte slices; must preserve `task-d60` single-pass encoding (`-9.5 µs/cmd`). |
| **7. Anti-Pattern: Functional state-cloning extraction** | Pure `fn step(State, Event) -> State` (Dafny/Coq/Lean extraction style). | **`-15%` to `-35%` ops/s** & **`2.5x–4x` RSS** | Allocator/copies were `~33%` of leader CPU pre-`task-d60`; structural-sharing `imbl` raised RSS to `454–594 MiB` (`MemEngine`). |
| **8. Anti-Pattern: De-pipelining storage & network** | Removing `CommitHold` / `RecoveryMap` (`TIP-0001`), `task-d89`, `task-d90`, `task-d98`, or `ProposalFrame` (`task-d102`/`task-d115`). | **`-30%` to `-70%+` ops/s** & **`+1 fsync` / `+0.5 WAN RTT`** | `TIP-0001` Phase 1+2 alone delivers **`+41.2%–45.4%` throughput** (`0.77x -> 1.09x etcd-tls` at `30c`); trips [`command-cost-baseline.json`](../scripts/ci/command-cost-baseline.json). |

### 5.3 Four Performance Guardrails

1. **Express pipelining in ghost state, never by removing async overlaps:** Keep `task-d89`, `task-d90`, `task-d98`, `task-d102`/`task-d115`, and `TIP-0001` `CommitHold` + `RecoveryMap`; track un-synced prefixes and execution durability in zero-cost `Ghost` maps.
2. **Adopt `TIP-0001` Phase 2a's `CommandSlab` / `LedgerSlab`:** Dense `u32` slab indexing simplifies Verus proofs (avoiding `BTreeMap` key-ordering quantifiers) while delivering `+3.3%` throughput.
3. **Prove index refinement rather than simplifying data structures:** Keep `DigestMap` (with iteration omitted from its spec) and prove `Outbox::release` refines `Outbox::walk` as a `spec fn`.
4. **Gate every verification refactor on [`command_cost.py`](../scripts/ci/command_cost.py):** Enforce [`command-cost-baseline.json`](../scripts/ci/command-cost-baseline.json) (`busy_ms_per_command`, `tail_ratio`, `journal_syncs_per_command`) and `TIP-0001`'s `30c` `jepsen.yml` benchmark/RSS gates ([Section 6 of TIP-0001](tip-0001-perf.md#6-verification--acceptance-gates)).

---

## 6. Phased Verification Roadmap & Acceptance Gates

```mermaid
flowchart LR
    V0["Phase V0: Invariant Closure & task-d115 Alignment"]
    V1["Phase V1: TLA+/Apalache Spec, Trace Bridge & Kani"]
    V2["Phase V2: Verus Ring-1 Kernel Proofs (6,734 SLOC)"]
    V3["Phase V3: Verus Ring-2/3 Host Refinement & Storage TCB"]
    Ret["CI Swap: Retire Subsumed Sweeps (PR ~58m -> ~12-18m)"]

    V0 -->|"Close Sec 4.9 residual & align spec"| V1
    V1 -->|"CI trace validation + panic-free Ring 1"| V2
    V2 -->|"Verified Outbox, VoteSet, Recovery, Floor, Handoff"| V3
    V2 -.->|"Retire ~50 permutation model tests"| Ret
    V3 -->|"Verified Slabs, Leader/Follower, Collector, ReadBarrier + CI Perf Gate"| Done["End-to-End Machine-Checked Soundness"]
    V3 -.->|"Retire protocol-sim-rule-on, 90% sweep & ~600 safety tests"| Ret
```

### 6.1 Phase V0 — Protocol Invariant Closure & `task-d115` Alignment
- **V0a (Close Section 4.9 / `task-d125` uncommitted-`ACCEPT` residual):** Reproduce the scenario from [`tuplesky-design.md`](design/tuplesky-design.md#s4-9) (`#369` item `6 residual`) where `x` is decided, executed, and forgotten by committed holders, demoted to `PRE-ACCEPT`, and referenced only by an uncommitted `ACCEPT` `y`; enforce either `Behind` refusal or explicit dependency carry before binding `Sync`.
- **V0b (Reconcile specification drift):** Update [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) to match [`vote.rs:329-369`](../crates/coord-consensus/src/vote.rs) (`task-d19` strict adoption-only slow quorum + `task-d34` `same_set` on fast learning).
- **V0c (`task-d115` frame-decision alignment):** Decide whether deductive Rust verification targets per-command consensus or `task-d115`'s [`FrameDecision`](design/tuplesky-batching-rule.md#10-the-frame-as-the-unit-of-decision) model to avoid duplicating proof effort across a major state-machine transition.

### 6.2 Phase V1 — Formal Transition Spec, Realistic Env Model & CI Trace Validation
- **V1a (TLA+ / Apalache specification):** Formalize the crash-recovering protocol + `Collector` + `ReadBarrier` under the non-FIFO network bag and un-acknowledged crash-prefix / `C <= M <= J <= E` storage model. Check inductive invariants (S1–S6) symbolically with Apalache/TLC (and optionally discharge unbounded safety in TLAPS).
- **V1b (`protocol_sim` CI trace validation):** Emit structured JSON state-transition traces from [`protocol_sim.rs`](../crates/coord-consensus/tests/protocol_sim.rs) (`rows 1–22`, including `task-d90`, `task-d98`, `task-d121`) and run CI trace validation confirming simulated Rust executions refine the TLA+ spec.
- **V1c (Kani bounded harnesses):** Add CI Kani harnesses across `coord-core` and Ring-1 `coord-consensus` to verify panic-freedom (eliminating unproved `.unwrap()`/`.expect()` sites) and bounded equivalence of `Outbox::release` and `Outbox::walk`.

### 6.3 Phase V2 — Deductive Verification of Ring 1 Pure Kernel (`6,734` SLOC)
- **V2a (`coord-core` capability & barrier proofs in Verus):** Verify [`Outbox`](../crates/coord-core/src/outbox.rs) (`on_barrier`/`on_cut` indexed release refines `Outbox::walk` and enforces all four [Section 4.8](design/tuplesky-design.md#s4-8) release conditions) and [`EstablishedResult`](../crates/coord-core/src/capability.rs) / `ReleasedResult` closure invariants.
- **V2b (Normal-case quorum, ballot, path-log & learner proofs):** Verify `quorum.rs`, `phase.rs`, `vote.rs`, `ballot.rs`, `graph.rs` (`PathLog` injectivity under BLAKE3 axiom), `learner.rs`, `speculation.rs`, `catch_up.rs`, `feature.rs`, and `replay.rs` in Verus.
- **V2c (Recovery selection & acyclicity proofs):** Prove **Decision Survival** and **`entry_order` Acyclicity** (mechanizing [the Section 4.9 / `task-d21` paper proof](tuplesky-impl-notes.md)) for `recovery::select` / `select_decided` / `entry_order` and `campaign.rs` / `summary.rs` — either directly in Verus or via **Aeneas -> Lean 4** for graph/set inductions.
- **V2d (Floor, handoff & journal-API proofs):** Verify [`floor.rs`](../crates/coord-consensus/src/floor.rs) (`activate` / `discover`), [`handoff.rs`](../crates/coord-consensus/src/handoff.rs) (`seal` / `select_terminal` / `activate` / `resume`), and [`coord-journal-api`](../crates/coord-journal-api/src/lib.rs) (`StreamHead` reconciliation, `Frontiers` `C <= M <= J` monotonicity).

### 6.4 Phase V3 — Host Refinement of Ring 2 & Ring 3 (`~21,139` SLOC) + Physical TCB Closure
- **V3a (`CommandSlab` / `CommandTable` & actor refinement):** Adopt `TIP-0001` Phase 2a's `CommandSlab`/`LedgerSlab`, prove `CommandTable` preserves `CONSERVATIVE_KEY` chain totality across `reclaim` (mechanically barring `#99`-class regressions), and prove `Leader` and `Follower` refine the verified Ring-1 host transitions in Verus without removing `task-d89`/`d90`/`d98`/`d102` pipelining.
- **V3b (Runtime & storage boundary verification):** Verify [`Collector`](../crates/coord-collector/src/collector.rs), [`ReadBarrier`](../crates/coord-daemon/src/reads.rs), [`Node`](../crates/coord-daemon/src/node.rs) (`executions_durable_through` & outbox driving), and [`RecoveredProtocol`](../crates/coord-storage/src/protocol.rs) / [`JournaledStore::attach`](../crates/coord-storage/src/journaled.rs) crash-prefix reconstruction.
- **V3c (Physical TCB hardening):** Wrap or patch the two [`coord-journal-faultkit`](../crates/coord-journal-faultkit/src/lib.rs) caveats (`raft-engine` sync panic and post-purge directory `fsync`), maintaining `coord-*-faultkit` + LazyFS power-loss certification and `cargo xtask check-deps` isolation.

### 6.5 Milestone-Gated Test Retirement & CI Budget Reallocation

Across the baseline (`main` at `04260e0`), the repository carries **`2,253` Rust test functions (`161,155` test LoC)**, **`94` Go tests (`5,277` LoC)** in `adapters/kine`, and **`284` Python CI tests (`4,685` LoC)**. In [`build-test.yml`](../.github/workflows/build-test.yml), code PRs spend **`55–59 min`** on each `rust` runner plus **`54 min`** on `protocol-sim-rule-on`, largely executing debug-mode bounded consensus simulations. Replacing subsumed safety regressions with **`1–3 min`** modular Verus proof checks flips verification into a net CI speedup:

| Proof Milestone | Suites / Tests Retired | Retained Guardrails (What Stays) | Net Savings (Count / LoC / CI Time) |
| --- | --- | --- | --- |
| **Post-`Phase V2`** *(Ring-1 Pure Kernel Verified)* | Exhaustive combinatorial loops in [`tests/model.rs`](../crates/coord-consensus/tests/model.rs), [`tests/floor.rs`](../crates/coord-consensus/tests/floor.rs), [`tests/handoff.rs`](../crates/coord-consensus/tests/handoff.rs) (`~50` of `58` tests). | Keep `~8` fast guard-removal negative controls (`guard_removed`, `competing_subjects_allowed`, stance-reversal) to guard against vacuous formal preconditions. | **`~50` tests**, **`~4,800` LoC** |
| **Post-`Phase V3a`** *(Ring-2 Slabs & `Leader`/`Follower` Safety Refinement Verified)* | 1. Retire the **`54 min` `protocol-sim-rule-on` PR job**.<br>2. Retire debug multi-seed safety runs of [`tests/protocol_sim.rs`](../crates/coord-consensus/tests/protocol_sim.rs) (`48` tests, `7,380` LoC) and `~90%` of the weekly `1,000`-seed [`protocol-sim-sweep.yml`](../.github/workflows/protocol-sim-sweep.yml) safety matrix.<br>3. Retire `~380–390` subsumed safety/interleaving regressions across `coord-consensus/tests/` (primarily [`tests/activation.rs`](../crates/coord-consensus/tests/activation.rs) `191` tests / `14,107` LoC and [`tests/follower.rs`](../crates/coord-consensus/tests/follower.rs) `51` tests / `3,954` LoC). | 1. Replace with a **`< 2 min` 1-seed `--release` `protocol_sim` smoke run** covering unproved `Oracle 5` (resource budgets) and `Oracle 6` (liveness after healing).<br>2. Keep `~15%` (`~75` tests) covering `postcard` row bounds, resend/pacing heuristics, and spec-sanity checks. | **`~390–410` tests**, **`~29,000–31,000` LoC**, **`~90–140` runner-min/PR (`-65%` to `-75%` CI time; PR latency `~58m -> ~12–18m`)** |
| **Post-`Phase V3b`** *(Ring-3 Protocol Glue Verified)* | Retire subsumed `proptest` differential fuzzing in [`coord-state/tests/differential.rs`](../crates/coord-state/tests/differential.rs) and pure protocol-rehearsal suites in [`coord-collector/tests/composition.rs`](../crates/coord-collector/tests/composition.rs) (`2,057` LoC) and [`coord-daemon`](../crates/coord-daemon/tests/repair.rs) (`repair`, `voter`, `node`, `reads`, `floor` protocol-only subsets). | Keep runtime boundary wiring, Tokio wake/budget, snapshot gating, and API-plane tests. | **`~210–240` tests**, **`~15,000` LoC** |
| **Non-Retirable TCB Floor** *(Always Kept)* | **None retired (`~1,550–1,600` Rust + `94` Go + `284` Python = `~69–71%` of repo tests).** | Physical `raft-engine`/`redb`/checkpoint suites, `coord-*-faultkit`, [`loom_watch.rs`](../crates/coord-storage/tests/loom_watch.rs), [`lazyfs-kill.yml`](../.github/workflows/lazyfs-kill.yml), [`negative_controls.sh`](../scripts/ci/negative_controls.sh), QUIC/TLS/Authn/STS/Session suites, golden Go Kine wire/trace fixtures, [`command_cost.py`](../scripts/ci/command_cost.py), and [`jepsen.yml`](../.github/workflows/jepsen.yml). | Preserves validation of all unverified TCB assumptions & spec vacuity |

*Cumulative practical retirement at `Phase V3b`: **`~650–700` Rust tests (`~29–31%` of Rust tests)**, **`~48,000–52,000` test LoC (`~30–32%`)**, and **`~65–75%` of PR CI runner compute**.*

### 6.6 Acceptance Gates for Every Verification PR
1. **No performance regression:** `scripts/ci/command_cost.py gate --baseline scripts/ci/command-cost-baseline.json` passes, and `TIP-0001` `30c` `jepsen.yml` matched-hardware sweeps show `>= 0%` net throughput change (or `>= +3%` with `CommandSlab`).
2. **Test parity & milestone retirement transition:** Before `Phase V3a` closes, `cargo test --release -p coord-consensus --test activation --test protocol_sim` remains green; once a milestone proof lands in CI, the subsumed slow suite in §6.5 is retired in the same or immediate follow-up PR while `cargo xtask check-deps --offline`, [`negative_controls.sh`](../scripts/ci/negative_controls.sh), and the `< 2 min` `--release` liveness/budget `protocol_sim` smoke check stay mandatory.
3. **Zero un-audited axioms:** Any trusted external spec (e.g., `DigestMap`, BLAKE3 collision resistance, `postcard` bijectivity, `StorageBackend` crash prefix) is explicitly documented in a reviewed TCB manifest gated by CI.

---

## 7. Open Decisions for Maintainer Review

1. **Sequencing with `task-d115` (`FrameDecision`):** Should `Phase V1–V2` target the current per-command consensus state machine now, or wait for [`task-d115` Section 10](design/tuplesky-batching-rule.md#10-the-frame-as-the-unit-of-decision) (`FrameLog`/`FrameDecision`) to land so TLA+ and Verus specs do not need a rewrite?
2. **Closing the Section 4.9 / `task-d125` residual (`#369` item 6):** Approve prioritizing closure of the uncommitted-`ACCEPT` forgotten-dependency double-decision residual (and reconciling [`spec/collector-v1.md`](../spec/collector-v1.md#evidence) with [`vote.rs`](../crates/coord-consensus/src/vote.rs)) as `Phase V0` ahead of deductive code proofs.
3. **Proof toolchain for [`recovery.rs`](../crates/coord-consensus/src/recovery.rs):** Standardize exclusively on **Verus** across Rings 1–3 (single build/CI toolchain), or allow a hybrid **Verus + Aeneas/Lean 4** split for `recovery.rs`'s multi-source graph acyclicity and decision-survival proofs?
4. **Physical storage TCB scope (`Phase V3c`):** Decide whether `raft-engine`'s `sync` panic and missing post-purge directory `fsync` (surfaced by [`coord-journal-faultkit`](../crates/coord-journal-faultkit/src/lib.rs)) should be addressed upstream/in-wrapper before claiming full storage-boundary soundness, or recorded as explicit operational TCB limits.
5. **CI gating & slow-test retirement policy (§6.5):** Approve swapping out subsumed finite model tests (`Post-V2`) and the `54 min` `protocol-sim-rule-on` PR job / multi-seed debug `protocol_sim` runs (`Post-V3a`, keeping a `< 2 min` `--release` budget/liveness smoke test and `negative_controls.sh`) as Verus proofs gate `crates/coord-core` and `crates/coord-consensus` PRs?
