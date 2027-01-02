# TupleSky implementation task plan

**Status:** Index of the plan. The task specifications are in two files, one for open work and one for finished work.  
**Companion:** [TupleSky implementation design](tuplesky-design.md).  
**Scope:** 301 implementation tasks with stable `task-*` identifiers. Task IDs are not GitHub pull-request or issue numbers.

| File | What it holds |
|---|---|
| This page | How to use the plan, the release gates, and the index of every task with its prerequisites |
| [Beta plan](../tuplesky-beta-prs-plan.md) | The 48 open tasks, grouped by when they come up |
| [Alpha plan, archived](../archive/tuplesky-alpha-prs-plan.md) | The 229 finished tasks, and the record of why tasks were added |

## How to use this plan

**Convention:** use the full lowercase task ID in task references, anchors, branch names and PR titles (for example, `task-01: workspace and CI`). Open one PR for each task, and link that PR back to its task anchor. GitHub assigns an independent PR number; do not rename the task to match it. Historical review comments keep their old labels, but the current documents use `task-*` throughout.

The design is normative for behavior/dependency choices; this document partitions delivery. Direct prerequisites form a DAG, not a demand for serial development. Draft work may begin earlier but must be reviewed against its final base and land after prerequisites. Task count implies neither dates nor effort estimates.

Aim for one invariant or observable behavior per PR. Roughly 200-700 handwritten implementation lines plus focused tests is a review target, not a quota. Split an oversized task into explicitly named child tasks before coding and update the plan and prerequisites; each resulting task receives its own implementation PR. Never omit tests or fold unrelated cleanup into correctness work to reduce apparent size. Review generated fixtures, lockfiles and model counterexamples separately.

Every PR states problem, exact before/after behavior, design sections, test commands/results, a failure case and persistence/wire/security implications. Protocol work includes source-rule mapping and publication prerequisites. Schema changes state compatibility. Qualification assembles evidence; behavioral fixes receive focused review rather than hiding in test churn.

Reference single-store and fixed-membership compositions are early increments, not competing production architectures. No public insecure listener, simulator keys, weak-store bypass or test crypto may enter production artifacts. The authenticated fixed-membership preview remains explicitly bounded until permanent replacement and quorum-safe forgetting are complete. Production additionally requires the shared-journal, observer and client-aware integration gates below.

**Where a specification lives.** A new task gets a row under [Open tasks](#open-tasks) and its specification in the [beta plan](../tuplesky-beta-prs-plan.md). When the last of its work is on `main`, move its row to [Finished tasks](#finished-tasks) and its specification to the [archive](../archive/tuplesky-alpha-prs-plan.md). Link a task through this page (`tuplesky-prs-plan.md#task-01`): the row stays here when the specification moves. `scripts/ci/check_docs.py` checks that every row leads to its specification. The [implementation notes](../tuplesky-impl-notes.md) are split the same way: notes for open work stay there, and finished ones are in their own [archive](../archive/tuplesky-alpha-impl-notes.md).

## Workstreams and release boundaries

| Tasks | Workstream | Boundary |
|---|---|---|
| task-01 through task-06 | Contracts, locked tooling and independent deterministic oracle | G0 |
| task-s01 through task-s02, task-07 through task-18 | Storage contract/model, strict redb reference, state, watch, leases and replicated auth | G1 |
| task-19 through task-29 | Source-mapped SwiftPaxos, durability, recovery and fast results | G2 |
| task-30 through task-43 | Native QUIC, clients and federated security | G3 authenticated preview |
| task-44 through task-48 | Go/Kine edge and actual Kubernetes conformance | G4 |
| task-49 through task-60 | Common checkpoints, semantic trimming, sealed handoff, restore and upgrades | G5 |
| task-61 through task-66 | Operability, WAN measurements and release evidence | G6, extended by task-q01 |
| task-s03 through task-s04 | Fresh isolated Fjall experiments and local comparison | Optional; not migration or second-engine production support |
| task-j01 through task-j10 | Shared journal, materialization, local checkpoint, runtime composition and multi-group qualification | task-j06 separately optional |
| task-o01 through task-o06 | Finalized streams, regional observers/relays, Kine watch/read integration | Capability-specific gates |
| task-m01 through task-m05 | Authoritative discovery, full-client Kine and integrated membership | Operational production requirement |
| task-t01 through task-t09 | Multi-domain nodes: many domains per process over one endpoint per plane and one journal, per-domain leadership, SDK and CLI domain selection | Required before task-j07 and task-q01 |
| task-q01 | Combined durable WAN/Kine qualification | Required before task-66 |

```mermaid
flowchart TD
    A["Contracts and simulator"] --> S["Storage contract and model"]
    S --> B["Strict reference storage and application"]
    A --> C["SwiftPaxos and recovery"]
    B --> C
    C --> D["Transport, identity and clients"]
    D --> K["Kine compatibility"]
    C --> L["Checkpoint and membership protocol"]
    B --> J["Shared journal and composed recovery"]
    K --> O["Observer integration"]
    J --> O
    L --> M["Client-aware membership integration"]
    O --> M
    J --> Q["Combined qualification task-q01"]
    D --> T["Multi-domain nodes"]
    J --> T
    T --> Q
    O --> Q
    M --> Q
    Q --> R["Production release task-66"]
    B -.-> X["Optional fresh Fjall experiments"]
```

This is a workstream overview; the individual prerequisites are authoritative. Optional task-j06 is not an unconditional prerequisite of task-q01. Enabling that profile requires its separate evidence and inclusion in the applicable combined matrix. Former task-s05 through task-s08 remain retired and are not reused.

The daemon, throughput, recovery and verification tasks (`task-c*` and `task-d*`) came out of reviews and measurements. [Where the later tasks came from](../archive/tuplesky-alpha-prs-plan.md#where-the-later-tasks-came-from) says which.

## Review index

### Open tasks

| Task | Title | Direct prerequisites |
|---|---|---|
| <a id="task-62"></a>[task-62](../tuplesky-beta-prs-plan.md#task-62) | Build and run the matched native WAN benchmark matrix | task-29, task-32, task-43, task-53, task-61 |
| <a id="task-64"></a>[task-64](../tuplesky-beta-prs-plan.md#task-64) | Run mixed-fault qualification and automatic minimization | task-09, task-27, task-32, task-40, task-48, task-53, task-57, task-58, task-60, task-d01, task-d03, task-d05, task-d06, task-d07, task-d08, task-d09, task-d10, task-d11, task-d12, task-d14, task-d15, task-d18, task-d19, task-d20, task-d21, task-d22, task-d23, task-d24, task-d25, task-d26, task-d27, task-d28, task-d29, task-d30, task-d31, task-d32, task-d33, task-d34, task-d35, task-d36, task-d37, task-d38, task-d39, task-d40, task-d41, task-d42, task-d43, task-d44, task-d45, task-d46, task-d47, task-d48, task-d49, task-d51, task-d52, task-d53, task-d56 |
| <a id="task-65"></a>[task-65](../tuplesky-beta-prs-plan.md#task-65) | Package and qualify supported deployment targets | task-43, task-48, task-59, task-60, task-61, task-d02, task-d04 |
| <a id="task-66"></a>[task-66](../tuplesky-beta-prs-plan.md#task-66) | Close security, supply-chain and production release gates | task-58, task-59, task-60, task-63, task-64, task-65, task-d02, task-q01 |
| <a id="task-j07"></a>[task-j07](../tuplesky-beta-prs-plan.md#task-j07) | Validate multi-group batching and resource isolation | task-j03, task-j05, task-31, task-t04 |
| <a id="task-o01"></a>[task-o01](../tuplesky-beta-prs-plan.md#task-o01) | Specify finalized frames and observer capabilities | task-02, task-03, task-28, task-49 |
| <a id="task-o02"></a>[task-o02](../tuplesky-beta-prs-plan.md#task-o02) | Build MVCC observer install, catch-up and serving lifecycle | task-o01, task-j03, task-50 |
| <a id="task-o03"></a>[task-o03](../tuplesky-beta-prs-plan.md#task-o03) | Add regional relays, bounded fan-out and source failover | task-o02, task-31 |
| <a id="task-o04"></a>[task-o04](../tuplesky-beta-prs-plan.md#task-o04) | Route Kine watches to observers with correct progress | task-o02, task-48 |
| <a id="task-o05"></a>[task-o05](../tuplesky-beta-prs-plan.md#task-o05) | Add observer historical reads and authoritative read fences | task-o04, task-18 |
| <a id="task-o06"></a>[task-o06](../tuplesky-beta-prs-plan.md#task-o06) | Qualify observer correctness and regional scaling | task-o03, task-o04, task-o05, task-j05 |
| <a id="task-m02"></a>[task-m02](../tuplesky-beta-prs-plan.md#task-m02) | Make Kine a full epoch-aware trusted collector | task-m01, task-33, task-48, task-c01 |
| <a id="task-m03"></a>[task-m03](../tuplesky-beta-prs-plan.md#task-m03) | Connect observer staging to sealed handoff and activation | task-m01, task-o02, task-57, task-j04, task-58, task-d40, task-d41 |
| <a id="task-m04"></a>[task-m04](../tuplesky-beta-prs-plan.md#task-m04) | Implement conservative regional placement and quorum tuning | task-m03, task-m02 |
| <a id="task-m05"></a>[task-m05](../tuplesky-beta-prs-plan.md#task-m05) | Qualify client-aware membership under mixed failures | task-m02, task-m03, task-m04, task-58, task-d01 |
| <a id="task-d04"></a>[task-d04](../tuplesky-beta-prs-plan.md#task-d04) | Provision a multi-host test domain and write its runbook | task-43, task-48, task-d03 |
| <a id="task-d13"></a>[task-d13](../tuplesky-beta-prs-plan.md#task-d13) | Keep a diverged node stopped across a restart | task-d17 |
| <a id="task-d27"></a>[task-d27](../tuplesky-beta-prs-plan.md#task-d27) | Wire quorum-safe forgetting into coordd | task-53, task-j04, task-d08, task-d26 |
| <a id="task-d32"></a>[task-d32](../tuplesky-beta-prs-plan.md#task-d32) | Reinstall a voter behind the forgetting floor as a learner | task-50, task-d27, task-d41 |
| <a id="task-d35"></a>[task-d35](../tuplesky-beta-prs-plan.md#task-d35) | Chain every replica's execution | task-49, task-d08, task-d12, task-d17 |
| <a id="task-d36"></a>[task-d36](../tuplesky-beta-prs-plan.md#task-d36) | Compare execution chains between voters | task-d13, task-d35 |
| <a id="task-d37"></a>[task-d37](../tuplesky-beta-prs-plan.md#task-d37) | Scrub the replicated state at agreed positions | task-49, task-d13, task-d36 |
| <a id="task-d38"></a>[task-d38](../tuplesky-beta-prs-plan.md#task-d38) | Bind the handoff to the execution chain | task-57, task-d35, task-d37, task-d39, task-d43 |
| <a id="task-d39"></a>[task-d39](../tuplesky-beta-prs-plan.md#task-d39) | Follow the domain as a staged learner | task-50, task-d08, task-d37, task-d42 |
| <a id="task-d40"></a>[task-d40](../tuplesky-beta-prs-plan.md#task-d40) | Install an activated configuration into the running daemon | task-57, task-58, task-m01, task-d01, task-d39, task-d42, task-d43, task-d44 |
| <a id="task-d41"></a>[task-d41](../tuplesky-beta-prs-plan.md#task-d41) | Replace one voter through the sealed handoff | task-59, task-d13, task-d38, task-d39, task-d40, task-d42, task-d43 |
| <a id="task-d42"></a>[task-d42](../tuplesky-beta-prs-plan.md#task-d42) | Record an authorized, prepared transition | task-54, task-55, task-m01 |
| <a id="task-d43"></a>[task-d43](../tuplesky-beta-prs-plan.md#task-d43) | Recover the terminal closure after the seal | task-55, task-56, task-d05, task-d11, task-d14, task-d44 |
| <a id="task-d44"></a>[task-d44](../tuplesky-beta-prs-plan.md#task-d44) | Serve executed history across a transition | task-d08, task-d35, task-d39, task-d42 |
| <a id="task-d56"></a>[task-d56](../tuplesky-beta-prs-plan.md#task-d56) | Keep a restarted voter from stalling the domain | task-31, task-d01, task-d08, task-d10 |
| <a id="task-d57"></a>[task-d57](../tuplesky-beta-prs-plan.md#task-d57) | Bound a read's index by what the confirming voters had voted | task-d50 |
| <a id="task-d64"></a>[task-d64](../tuplesky-beta-prs-plan.md#task-d64) | Design collector-side early completion | task-d63 |
| <a id="task-d65"></a>[task-d65](../tuplesky-beta-prs-plan.md#task-d65) | Decide the conflict model | task-d62 |
| <a id="task-d76"></a>[task-d76](../tuplesky-beta-prs-plan.md#task-d76) | Choose a whole fast set after a failure | task-d31, task-d68 |
| <a id="task-d115"></a>[task-d115](../tuplesky-beta-prs-plan.md#task-d115) | Hold the single domain to the batching rule | task-d72, task-d84 |
| <a id="task-d117"></a>[task-d117](../tuplesky-beta-prs-plan.md#task-d117) | Keep protocol state in the journal only | task-j05, task-j06, task-d113, task-d115 |
| <a id="task-d118"></a>[task-d118](../tuplesky-beta-prs-plan.md#task-d118) | Switch a replicated limit at a position in the command order | task-d99 |
| <a id="task-d131"></a>[task-d131](../tuplesky-beta-prs-plan.md#task-d131) | Drop the execution ordinals of forgotten commands | task-d27 |
| <a id="task-t01"></a>[task-t01](../tuplesky-beta-prs-plan.md#task-t01) | Specify the multi-domain node contracts and formats | task-02, task-03, task-41, task-42, task-43, task-d121, task-m01 |
| <a id="task-t02"></a>[task-t02](../tuplesky-beta-prs-plan.md#task-t02) | Route one endpoint's connections and frames by domain | task-t01, task-31, task-32, task-42, task-d03, task-d122, task-d171 |
| <a id="task-t03"></a>[task-t03](../tuplesky-beta-prs-plan.md#task-t03) | Share one journal and store across a node's domains | task-t01, task-j04, task-j08 |
| <a id="task-t04"></a>[task-t04](../tuplesky-beta-prs-plan.md#task-t04) | Host several domains in one coordd process | task-t02, task-t03, task-41, task-d02, task-d03 |
| <a id="task-t05"></a>[task-t05](../tuplesky-beta-prs-plan.md#task-t05) | Place and move leadership per hosted domain | task-t01, task-t04, task-d01 |
| <a id="task-t06"></a>[task-t06](../tuplesky-beta-prs-plan.md#task-t06) | Address several domains from one Rust SDK process | task-t01, task-34, task-37, task-j10 |
| <a id="task-t07"></a>[task-t07](../tuplesky-beta-prs-plan.md#task-t07) | Select domains in coordctl and report them from coordd | task-t05, task-t06, task-40 |
| <a id="task-t08"></a>[task-t08](../tuplesky-beta-prs-plan.md#task-t08) | Qualify multi-domain nodes on separate hosts | task-t05, task-t07, task-t09, task-d04 |
| <a id="task-t09"></a>[task-t09](../tuplesky-beta-prs-plan.md#task-t09) | Isolate domain failures and attach domains at run time | task-t04, task-d13 |
| <a id="task-q01"></a>[task-q01](../tuplesky-beta-prs-plan.md#task-q01) | Produce the combined durable WAN/Kine qualification report | task-j07, task-j08, task-o06, task-m05, task-63, task-64, task-d45, task-d46, task-d47, task-d48, task-d49, task-d51, task-d52, task-d53, task-t08 |

### Finished tasks

| Task | Title | Direct prerequisites |
|---|---|---|
| <a id="task-01"></a>[task-01](../archive/tuplesky-alpha-prs-plan.md#task-01) | Lock the workspace and implement filtered GitHub CI | None |
| <a id="task-02"></a>[task-02](../archive/tuplesky-alpha-prs-plan.md#task-02) | Define identities, canonical commands and ordered-key fixtures | task-01 |
| <a id="task-03"></a>[task-03](../archive/tuplesky-alpha-prs-plan.md#task-03) | Implement the bounded postcard wire codec | task-02 |
| <a id="task-04"></a>[task-04](../archive/tuplesky-alpha-prs-plan.md#task-04) | Establish pure event/effect and durable-barrier interfaces | task-02 |
| <a id="task-05"></a>[task-05](../archive/tuplesky-alpha-prs-plan.md#task-05) | Build the deterministic world and replay format | task-04 |
| <a id="task-06"></a>[task-06](../archive/tuplesky-alpha-prs-plan.md#task-06) | Add an independent history oracle | task-02, task-05 |
| <a id="task-07"></a>[task-07](../archive/tuplesky-alpha-prs-plan.md#task-07) | Implement the redb adapter and fail-closed generation lifecycle | task-01, task-02, task-s01, task-s02 |
| <a id="task-08"></a>[task-08](../archive/tuplesky-alpha-prs-plan.md#task-08) | Implement the shared single-writer storage coordinator | task-04, task-07 |
| <a id="task-09"></a>[task-09](../archive/tuplesky-alpha-prs-plan.md#task-09) | Exercise the actual redb engine with disk faults | task-05, task-08 |
| <a id="task-10"></a>[task-10](../archive/tuplesky-alpha-prs-plan.md#task-10) | Implement the pure KV and transaction planner | task-02, task-04, task-06 |
| <a id="task-11"></a>[task-11](../archive/tuplesky-alpha-prs-plan.md#task-11) | Apply shared KV plans atomically and serve pinned MVCC views | task-08, task-09, task-10 |
| <a id="task-12"></a>[task-12](../archive/tuplesky-alpha-prs-plan.md#task-12) | Persist deduplication, result resolution and retry floors | task-11 |
| <a id="task-13"></a>[task-13](../archive/tuplesky-alpha-prs-plan.md#task-13) | Implement atomic watch replay and live handoff | task-11, task-12 |
| <a id="task-14"></a>[task-14](../archive/tuplesky-alpha-prs-plan.md#task-14) | Add bounded MVCC compaction | task-11, task-13 |
| <a id="task-15"></a>[task-15](../archive/tuplesky-alpha-prs-plan.md#task-15) | Implement native lease grant, attachment and revoke | task-10, task-11, task-12 |
| <a id="task-16"></a>[task-16](../archive/tuplesky-alpha-prs-plan.md#task-16) | Implement replicated renewal and conservative expiry | task-05, task-06, task-15 |
| <a id="task-17"></a>[task-17](../archive/tuplesky-alpha-prs-plan.md#task-17) | Add native atomic Kine primitives and private TTL bindings | task-12, task-16 |
| <a id="task-18"></a>[task-18](../archive/tuplesky-alpha-prs-plan.md#task-18) | Implement replicated sessions, policy and grant commitments | task-10, task-11, task-12 |
| <a id="task-19"></a>[task-19](../archive/tuplesky-alpha-prs-plan.md#task-19) | Freeze SwiftPaxos source mapping and bounded models | task-02, task-04, task-05 |
| <a id="task-20"></a>[task-20](../archive/tuplesky-alpha-prs-plan.md#task-20) | Persist ballots, promises and configuration guards | task-08, task-19 |
| <a id="task-21"></a>[task-21](../archive/tuplesky-alpha-prs-plan.md#task-21) | Implement the dependency graph and closure evidence | task-19, task-20 |
| <a id="task-22"></a>[task-22](../archive/tuplesky-alpha-prs-plan.md#task-22) | Implement normal leader proposal handlers | task-20, task-21 |
| <a id="task-23"></a>[task-23](../archive/tuplesky-alpha-prs-plan.md#task-23) | Implement normal follower vote and adoption handlers | task-20, task-21, task-22 |
| <a id="task-24"></a>[task-24](../archive/tuplesky-alpha-prs-plan.md#task-24) | Implement slow learning and ordered materialization | task-11, task-12, task-13, task-18, task-22, task-23 |
| <a id="task-25"></a>[task-25](../archive/tuplesky-alpha-prs-plan.md#task-25) | Implement durable recovery summaries and payload transfer | task-20, task-21, task-23 |
| <a id="task-26"></a>[task-26](../archive/tuplesky-alpha-prs-plan.md#task-26) | Implement recovery selection and new-ballot activation | task-19, task-24, task-25 |
| <a id="task-27"></a>[task-27](../archive/tuplesky-alpha-prs-plan.md#task-27) | Qualify fixed-membership crash recovery end to end | task-06, task-09, task-16, task-18, task-26 |
| <a id="task-28"></a>[task-28](../archive/tuplesky-alpha-prs-plan.md#task-28) | Implement full fast-path learning evidence | task-19, task-23, task-26, task-27 |
| <a id="task-29"></a>[task-29](../archive/tuplesky-alpha-prs-plan.md#task-29) | Add bounded speculative execution and result-release gating | task-12, task-18, task-24, task-28 |
| <a id="task-30"></a>[task-30](../archive/tuplesky-alpha-prs-plan.md#task-30) | Implement the Quinn transport adapter and TLS lifecycle | task-03, task-04, task-08 |
| <a id="task-31"></a>[task-31](../archive/tuplesky-alpha-prs-plan.md#task-31) | Implement QUIC traffic isolation and backpressure | task-30 |
| <a id="task-32"></a>[task-32](../archive/tuplesky-alpha-prs-plan.md#task-32) | Add packet-level quinn-proto simulation | task-05, task-30, task-31 |
| <a id="task-33"></a>[task-33](../archive/tuplesky-alpha-prs-plan.md#task-33) | Wire the trusted frontend collector and native dispatch | task-17, task-18, task-29, task-30, task-31 |
| <a id="task-34"></a>[task-34](../archive/tuplesky-alpha-prs-plan.md#task-34) | Implement the Rust SDK request lifecycle | task-03, task-12, task-30, task-33 |
| <a id="task-35"></a>[task-35](../archive/tuplesky-alpha-prs-plan.md#task-35) | Implement hardened external JWT and issuer verification | task-18 |
| <a id="task-36"></a>[task-36](../archive/tuplesky-alpha-prs-plan.md#task-36) | Implement RFC 8693 exchange and service credential signing | task-18, task-33, task-35 |
| <a id="task-37"></a>[task-37](../archive/tuplesky-alpha-prs-plan.md#task-37) | Bind API sessions and authorize live/replayed output | task-13, task-18, task-33, task-34, task-36 |
| <a id="task-38"></a>[task-38](../archive/tuplesky-alpha-prs-plan.md#task-38) | Implement OIDC browser login and the service code flow | task-18, task-35, task-36 |
| <a id="task-39"></a>[task-39](../archive/tuplesky-alpha-prs-plan.md#task-39) | Implement device authorization with bounded polling | task-38 |
| <a id="task-40"></a>[task-40](../archive/tuplesky-alpha-prs-plan.md#task-40) | Implement refresh families and secure CLI login | task-34, task-37, task-38, task-39 |
| <a id="task-41"></a>[task-41](../archive/tuplesky-alpha-prs-plan.md#task-41) | Implement the independent WIF node issuer | task-30, task-35 |
| <a id="task-42"></a>[task-42](../archive/tuplesky-alpha-prs-plan.md#task-42) | Bind genesis and committed membership to peer TLS | task-20, task-26, task-30, task-41 |
| <a id="task-43"></a>[task-43](../archive/tuplesky-alpha-prs-plan.md#task-43) | Compose secure daemons and qualify the native preview | task-09, task-16, task-27, task-32, task-33, task-37, task-40, task-42 |
| <a id="task-44"></a>[task-44](../archive/tuplesky-alpha-prs-plan.md#task-44) | Implement the Go postcard subset and shared fixtures | task-03 |
| <a id="task-45"></a>[task-45](../archive/tuplesky-alpha-prs-plan.md#task-45) | Implement the Go QUIC client and workload credentials | task-34, task-36, task-44 |
| <a id="task-46"></a>[task-46](../archive/tuplesky-alpha-prs-plan.md#task-46) | Implement Kine driver registration and CRUD/range backend | task-17, task-43, task-45 |
| <a id="task-47"></a>[task-47](../archive/tuplesky-alpha-prs-plan.md#task-47) | Complete Kine watches, progress, compaction and TTL | task-13, task-14, task-16, task-46 |
| <a id="task-48"></a>[task-48](../archive/tuplesky-alpha-prs-plan.md#task-48) | Certify the selected Kubernetes storage profile | task-47, task-j08 |
| <a id="task-49"></a>[task-49](../archive/tuplesky-alpha-prs-plan.md#task-49) | Export canonical shared checkpoints through portable snapshots | task-14, task-18, task-27 |
| <a id="task-50"></a>[task-50](../archive/tuplesky-alpha-prs-plan.md#task-50) | Install learner snapshots and reconcile catch-up state | task-25, task-42, task-49 |
| <a id="task-51"></a>[task-51](../archive/tuplesky-alpha-prs-plan.md#task-51) | Implement conservative all-voter checkpoint trimming | task-26, task-49, task-50 |
| <a id="task-52"></a>[task-52](../archive/tuplesky-alpha-prs-plan.md#task-52) | Model quorum-safe checkpoint activation | task-19, task-51 |
| <a id="task-53"></a>[task-53](../archive/tuplesky-alpha-prs-plan.md#task-53) | Implement quorum-safe checkpoint floors and recovery | task-26, task-50, task-52 |
| <a id="task-54"></a>[task-54](../archive/tuplesky-alpha-prs-plan.md#task-54) | Model sealed membership handoff | task-19, task-26, task-53 |
| <a id="task-55"></a>[task-55](../archive/tuplesky-alpha-prs-plan.md#task-55) | Persist old-configuration sealing and terminal recovery | task-25, task-26, task-54 |
| <a id="task-56"></a>[task-56](../archive/tuplesky-alpha-prs-plan.md#task-56) | Establish the unique handoff certificate | task-49, task-55 |
| <a id="task-57"></a>[task-57](../archive/tuplesky-alpha-prs-plan.md#task-57) | Activate the successor and recover interrupted handoffs | task-42, task-50, task-53, task-56 |
| <a id="task-58"></a>[task-58](../archive/tuplesky-alpha-prs-plan.md#task-58) | Implement node/key credential lifecycle and fencing tests | task-41, task-42, task-57 |
| <a id="task-59"></a>[task-59](../archive/tuplesky-alpha-prs-plan.md#task-59) | Implement backup, restore and disaster-recovery commands | task-49, task-50, task-57, task-58 |
| <a id="task-60"></a>[task-60](../archive/tuplesky-alpha-prs-plan.md#task-60) | Implement format/capability upgrades and rollback guards | task-03, task-07, task-50, task-57 |
| <a id="task-61"></a>[task-61](../archive/tuplesky-alpha-prs-plan.md#task-61) | Complete bounded observability and operator diagnostics | task-31, task-43, task-53, task-57 |
| <a id="task-63"></a>[task-63](../archive/tuplesky-alpha-prs-plan.md#task-63) | Measure Kine end-to-end overhead and regression budgets | task-48, task-61, task-62 |
| <a id="task-s01"></a>[task-s01](../archive/tuplesky-alpha-prs-plan.md#task-s01) | Define the portable engine contract and logical collection registry | task-02, task-04 |
| <a id="task-s02"></a>[task-s02](../archive/tuplesky-alpha-prs-plan.md#task-s02) | Implement the model engine and common storage conformance kit | task-05, task-s01 |
| <a id="task-s03"></a>[task-s03](../archive/tuplesky-alpha-prs-plan.md#task-s03) | Add an experimental single-writer Fjall adapter | task-08, task-s02 |
| <a id="task-s04"></a>[task-s04](../archive/tuplesky-alpha-prs-plan.md#task-s04) | Replay fresh fixtures and compare local engine costs early | task-09, task-14, task-17, task-18, task-s03 |
| <a id="task-j01"></a>[task-j01](../archive/tuplesky-alpha-prs-plan.md#task-j01) | Define the journal, sequence and materialization contracts | task-01, task-02, task-s01, task-s02 |
| <a id="task-j02"></a>[task-j02](../archive/tuplesky-alpha-prs-plan.md#task-j02) | Implement the pinned raft-engine journal and postcard codec | task-j01 |
| <a id="task-j03"></a>[task-j03](../archive/tuplesky-alpha-prs-plan.md#task-j03) | Integrate journal-first shared storage and atomic materialization | task-j02, task-08, task-11 |
| <a id="task-j04"></a>[task-j04](../archive/tuplesky-alpha-prs-plan.md#task-j04) | Publish local recovery checkpoints and reclaim journal prefixes | task-j03, task-09 |
| <a id="task-j05"></a>[task-j05](../archive/tuplesky-alpha-prs-plan.md#task-j05) | Qualify the real journal and composed persistence boundary | task-j02, task-j03, task-j04, task-j08, task-09 |
| <a id="task-j06"></a>[task-j06](../archive/tuplesky-alpha-prs-plan.md#task-j06) | Replay-backed working-state materialization, promoted, the default profile | task-j04; task-j05 before it may be a default |
| <a id="task-j08"></a>[task-j08](../archive/tuplesky-alpha-prs-plan.md#task-j08) | Compose journal-backed application and serving storage | task-j03, task-43 |
| <a id="task-j09"></a>[task-j09](../archive/tuplesky-alpha-prs-plan.md#task-j09) | Establish a caller's session as a replicated command | task-18, task-37, task-j08 |
| <a id="task-j10"></a>[task-j10](../archive/tuplesky-alpha-prs-plan.md#task-j10) | Give the Rust client a real unary request path | task-34, task-43 |
| <a id="task-m01"></a>[task-m01](../archive/tuplesky-alpha-prs-plan.md#task-m01) | Define authoritative configuration discovery and epoch records | task-02, task-19 |
| <a id="task-c01"></a>[task-c01](../archive/tuplesky-alpha-prs-plan.md#task-c01) | Give the collector a submission delivery lifecycle (contract revision 3) | task-33, task-62 |
| <a id="task-c02"></a>[task-c02](../archive/tuplesky-alpha-prs-plan.md#task-c02) | Repair lost frontend evidence, and complete a half-held command from the durable record (contract revision 2) | task-23, task-33, task-62 |
| <a id="task-c03"></a>[task-c03](../archive/tuplesky-alpha-prs-plan.md#task-c03) | Give the collector boundary its own monotonic clock | task-33, task-37 |
| <a id="task-d01"></a>[task-d01](../archive/tuplesky-alpha-prs-plan.md#task-d01) | Wire leader election and ballot adoption into coordd | task-26, task-27, task-43, task-j08, task-d03 |
| <a id="task-d02"></a>[task-d02](../archive/tuplesky-alpha-prs-plan.md#task-d02) | Drive leaf renewal inside the serving daemon | task-41, task-43, task-58 |
| <a id="task-d03"></a>[task-d03](../archive/tuplesky-alpha-prs-plan.md#task-d03) | Re-dial peers and collector links on a timer | task-43, task-j08, task-c01 |
| <a id="task-d05"></a>[task-d05](../archive/tuplesky-alpha-prs-plan.md#task-d05) | Bound recovery reports and Syncs by what the voters executed | task-26, task-53, task-d01, task-d06 |
| <a id="task-d06"></a>[task-d06](../archive/tuplesky-alpha-prs-plan.md#task-d06) | Keep one execution order on every replica when a table reclaims | task-21, task-24, task-c02 |
| <a id="task-d07"></a>[task-d07](../archive/tuplesky-alpha-prs-plan.md#task-d07) | Re-send a proposal until every voter has voted on it | task-23, task-25, task-d03, task-d06 |
| <a id="task-d08"></a>[task-d08](../archive/tuplesky-alpha-prs-plan.md#task-d08) | Bring a lagging voter up from a peer's executed history | task-d05, task-d09, task-d14, task-d17 |
| <a id="task-d09"></a>[task-d09](../archive/tuplesky-alpha-prs-plan.md#task-d09) | Carry the leader's commit decision to every voter | task-24, task-d07 |
| <a id="task-d10"></a>[task-d10](../archive/tuplesky-alpha-prs-plan.md#task-d10) | Flow-control catch-up from each voter's own frontier | task-25, task-d09 |
| <a id="task-d11"></a>[task-d11](../archive/tuplesky-alpha-prs-plan.md#task-d11) | Leave no acceptance of an earlier ballot behind a Sync | task-26, task-d05 |
| <a id="task-d12"></a>[task-d12](../archive/tuplesky-alpha-prs-plan.md#task-d12) | Chain a new leader's proposals after what it executed | task-26, task-d06 |
| <a id="task-d14"></a>[task-d14](../archive/tuplesky-alpha-prs-plan.md#task-d14) | Name a recovered decision's admission facts | task-d09, task-d12 |
| <a id="task-d15"></a>[task-d15](../archive/tuplesky-alpha-prs-plan.md#task-d15) | Ask again for every vote the leader still needs | task-d07 |
| <a id="task-d16"></a>[task-d16](../archive/tuplesky-alpha-prs-plan.md#task-d16) | Say why each address of a dial failed | task-d03 |
| <a id="task-d17"></a>[task-d17](../archive/tuplesky-alpha-prs-plan.md#task-d17) | Say what a divergence stop compared | task-d12 |
| <a id="task-d18"></a>[task-d18](../archive/tuplesky-alpha-prs-plan.md#task-d18) | Never let a Sync lower a durable promise | task-20, task-26, task-d11 |
| <a id="task-d19"></a>[task-d19](../archive/tuplesky-alpha-prs-plan.md#task-d19) | Count only adoptions toward the slow majority | task-24, task-26, task-28 |
| <a id="task-d20"></a>[task-d20](../archive/tuplesky-alpha-prs-plan.md#task-d20) | Prove the largest Sync fits its row, or refuse the campaign | task-d05, task-d14 |
| <a id="task-d21"></a>[task-d21](../archive/tuplesky-alpha-prs-plan.md#task-d21) | Settle whether a recovery cycle is reachable, and never stall on one | task-26, task-d12 |
| <a id="task-d22"></a>[task-d22](../archive/tuplesky-alpha-prs-plan.md#task-d22) | End every collector entry the voters refuse | task-c01, task-c02, task-d14 |
| <a id="task-d23"></a>[task-d23](../archive/tuplesky-alpha-prs-plan.md#task-d23) | Tell a client what is known of its outcome | task-34, task-c02, task-d22 |
| <a id="task-d24"></a>[task-d24](../archive/tuplesky-alpha-prs-plan.md#task-d24) | Keep table room for recovery work | task-d08, task-d19, task-d20 |
| <a id="task-d25"></a>[task-d25](../archive/tuplesky-alpha-prs-plan.md#task-d25) | Make catch-up outpace the domain | task-d08, task-d18, task-d19 |
| <a id="task-d26"></a>[task-d26](../archive/tuplesky-alpha-prs-plan.md#task-d26) | State the resource contract and test its accounting | task-d20, task-d24, task-d25 |
| <a id="task-d28"></a>[task-d28](../archive/tuplesky-alpha-prs-plan.md#task-d28) | Let a recovery report survive a lost page | task-25, task-d05 |
| <a id="task-d29"></a>[task-d29](../archive/tuplesky-alpha-prs-plan.md#task-d29) | Write the failure and obligation contract | task-d18, task-d19, task-d22 |
| <a id="task-d30"></a>[task-d30](../archive/tuplesky-alpha-prs-plan.md#task-d30) | Run the real replica machines in the deterministic simulator | task-05, task-d18, task-d19, task-d34 |
| <a id="task-d31"></a>[task-d31](../archive/tuplesky-alpha-prs-plan.md#task-d31) | Refuse epochs other than three or five voters and read the source fast set from its ballot | task-26, task-m01 |
| <a id="task-d33"></a>[task-d33](../archive/tuplesky-alpha-prs-plan.md#task-d33) | Hold the simulated domain to its budgets and to progress after healing | task-d22, task-d24, task-d26, task-d28, task-d30 |
| <a id="task-d34"></a>[task-d34](../archive/tuplesky-alpha-prs-plan.md#task-d34) | Keep every decision through recovery where the protocol simulator lost one | task-d11, task-d18, task-d19, task-d21 |
| <a id="task-d45"></a>[task-d45](../archive/tuplesky-alpha-prs-plan.md#task-d45) | Measure a command's cost on every node, and gate on it | task-61, task-j08 |
| <a id="task-d46"></a>[task-d46](../archive/tuplesky-alpha-prs-plan.md#task-d46) | Keep per-turn and per-event work independent of history | task-d06, task-d24, task-d27, task-d30, task-d45 |
| <a id="task-d47"></a>[task-d47](../archive/tuplesky-alpha-prs-plan.md#task-d47) | Lower a turn's transitions as durable groups | task-j03, task-j05, task-j08, task-d24, task-d30, task-d45, task-d46 |
| <a id="task-d48"></a>[task-d48](../archive/tuplesky-alpha-prs-plan.md#task-d48) | Commit the projection in one phase under the journal | task-53, task-59, task-j04, task-j05, task-d47 |
| <a id="task-d49"></a>[task-d49](../archive/tuplesky-alpha-prs-plan.md#task-d49) | Re-send a proposal only once its answer is due | task-d07, task-d08, task-d15, task-d45 |
| <a id="task-d50"></a>[task-d50](../archive/tuplesky-alpha-prs-plan.md#task-d50) | Serve reads and the fast path without waiting on the slow path | task-28, task-29, task-d46, task-d47, task-d49 |
| <a id="task-d51"></a>[task-d51](../archive/tuplesky-alpha-prs-plan.md#task-d51) | Export the local checkpoint off the domain thread, and bound it | task-j04, task-d55 |
| <a id="task-d52"></a>[task-d52](../archive/tuplesky-alpha-prs-plan.md#task-d52) | Execute and materialize on a pipelined applier | task-j03, task-j08, task-d47, task-d48 |
| <a id="task-d53"></a>[task-d53](../archive/tuplesky-alpha-prs-plan.md#task-d53) | Establish an execution without walking what already executed | task-21, task-24, task-d46 |
| <a id="task-d54"></a>[task-d54](../archive/tuplesky-alpha-prs-plan.md#task-d54) | Append the journal's groups on a journal worker | task-j03, task-d47, task-d52 |
| <a id="task-d55"></a>[task-d55](../archive/tuplesky-alpha-prs-plan.md#task-d55) | Measure a publication's steps, a restart's replay and the domain thread's scheduling | task-j04, task-j06, task-d45, task-d54 |
| <a id="task-d58"></a>[task-d58](../archive/tuplesky-alpha-prs-plan.md#task-d58) | Serve a turn's held reads from one snapshot | task-11, task-d50 |
| <a id="task-d59"></a>[task-d59](../archive/tuplesky-alpha-prs-plan.md#task-d59) | Re-send without walking every proposal the leader keeps | task-d49 |
| <a id="task-d60"></a>[task-d60](../archive/tuplesky-alpha-prs-plan.md#task-d60) | Allocate less on the domain thread | task-d45 |
| <a id="task-d61"></a>[task-d61](../archive/tuplesky-alpha-prs-plan.md#task-d61) | Send a turn's frames to one peer together | task-31, task-d45, task-d62 |
| <a id="task-d62"></a>[task-d62](../archive/tuplesky-alpha-prs-plan.md#task-d62) | Count what a command costs and why its fast path failed | task-d45, task-d50 |
| <a id="task-d63"></a>[task-d63](../archive/tuplesky-alpha-prs-plan.md#task-d63) | Execute speculatively on the serving path under the existing release gate | task-29, task-d52 |
| <a id="task-d66"></a>[task-d66](../archive/tuplesky-alpha-prs-plan.md#task-d66) | Publish the pointer and retire on the journal worker | task-d51, task-d54 |
| <a id="task-d67"></a>[task-d67](../archive/tuplesky-alpha-prs-plan.md#task-d67) | Keep the fast path past a pre-acceptance the leader never ordered | task-d24, task-d34, task-d71 |
| <a id="task-d68"></a>[task-d68](../archive/tuplesky-alpha-prs-plan.md#task-d68) | Synchronize a follower's path log across a leader change | task-d24, task-d34 |
| <a id="task-d69"></a>[task-d69](../archive/tuplesky-alpha-prs-plan.md#task-d69) | Release the outbox by what a completion makes releasable | task-d45, task-d46 |
| <a id="task-d70"></a>[task-d70](../archive/tuplesky-alpha-prs-plan.md#task-d70) | Fewer datagrams and wakeups per command on the transport | task-d61, task-d62 |
| <a id="task-d71"></a>[task-d71](../archive/tuplesky-alpha-prs-plan.md#task-d71) | Name the order the possible-fast rule reads, and keep the reserve's bound | task-d09, task-d26, task-d33, task-d34 |
| <a id="task-d72"></a>[task-d72](../archive/tuplesky-alpha-prs-plan.md#task-d72) | Close the gap to etcd on one host | task-d62, task-d63, task-d66 |
| <a id="task-d73"></a>[task-d73](../archive/tuplesky-alpha-prs-plan.md#task-d73) | Read why a lowering group ends, and size a bounded wait | task-d61, task-d62, task-d72 |
| <a id="task-d74"></a>[task-d74](../archive/tuplesky-alpha-prs-plan.md#task-d74) | Send acknowledgements to the leader and the frontend only | task-d09, task-d62, task-d72 |
| <a id="task-d75"></a>[task-d75](../archive/tuplesky-alpha-prs-plan.md#task-d75) | Take work off the leader's domain loop | task-d53, task-d60, task-d72 |
| <a id="task-d77"></a>[task-d77](../archive/tuplesky-alpha-prs-plan.md#task-d77) | Carry what a candidate executed at COMMIT, never re-propose it | task-d10, task-d71 |
| <a id="task-d78"></a>[task-d78](../archive/tuplesky-alpha-prs-plan.md#task-d78) | Stop a fast decision's path evidence at a command the selection holds decided | task-d71, task-d77 |
| <a id="task-d79"></a>[task-d79](../archive/tuplesky-alpha-prs-plan.md#task-d79) | Stop campaigning on an own acceptance nobody can supply, until a Sync is installed | task-d05, task-d78 |
| <a id="task-d80"></a>[task-d80](../archive/tuplesky-alpha-prs-plan.md#task-d80) | Keep a commit through the Sync that leaves it out | task-d11, task-d20, task-d79 |
| <a id="task-d81"></a>[task-d81](../archive/tuplesky-alpha-prs-plan.md#task-d81) | Let a voter ahead serve the voters waiting on it | task-d08, task-d10, task-d25, task-d80 |
| <a id="task-d82"></a>[task-d82](../archive/tuplesky-alpha-prs-plan.md#task-d82) | Bound a leader's silence below the transport's idle timeout | task-d01, task-d03 |
| <a id="task-d83"></a>[task-d83](../archive/tuplesky-alpha-prs-plan.md#task-d83) | Serve read-only transactions at the read barrier | task-d50, task-d72 |
| <a id="task-d84"></a>[task-d84](../archive/tuplesky-alpha-prs-plan.md#task-d84) | One journal sync a turn at every voter | task-d47, task-d54, task-d63, task-d72 |
| <a id="task-d85"></a>[task-d85](../archive/tuplesky-alpha-prs-plan.md#task-d85) | Let a Sync sent again wait for its marker | task-d11, task-d24 |
| <a id="task-d86"></a>[task-d86](../archive/tuplesky-alpha-prs-plan.md#task-d86) | Fewer projection commits per command | task-d48, task-d52, task-d72 |
| <a id="task-d87"></a>[task-d87](../archive/tuplesky-alpha-prs-plan.md#task-d87) | Let held reads share one confirmation round | task-d50, task-d58, task-d72 |
| <a id="task-d88"></a>[task-d88](../archive/tuplesky-alpha-prs-plan.md#task-d88) | Fewer datagrams per command on the api plane | task-d70, task-d74 |
| <a id="task-d89"></a>[task-d89](../archive/tuplesky-alpha-prs-plan.md#task-d89) | Write a fresh proposal's acceptance in its proposal batch | task-d19, task-d84 |
| <a id="task-d90"></a>[task-d90](../archive/tuplesky-alpha-prs-plan.md#task-d90) | Release a result before its execution group is durable | task-d06, task-d12, task-d35, task-d63, task-d84 |
| <a id="task-d91"></a>[task-d91](../archive/tuplesky-alpha-prs-plan.md#task-d91) | Read and cut wake and hop latency | task-d55, task-d72 |
| <a id="task-d92"></a>[task-d92](../archive/tuplesky-alpha-prs-plan.md#task-d92) | Cut a local checkpoint publication's cost a record | task-d51, task-d55, task-d72 |
| <a id="task-d93"></a>[task-d93](../archive/tuplesky-alpha-prs-plan.md#task-d93) | Hold a disclosure until this node projects the caller's session | task-d50, task-d74 |
| <a id="task-d94"></a>[task-d94](../archive/tuplesky-alpha-prs-plan.md#task-d94) | Ask for a page when a voter's frontier creeps | task-d08 |
| <a id="task-d95"></a>[task-d95](../archive/tuplesky-alpha-prs-plan.md#task-d95) | A local fault reading a retained result's authorization stops the voter | task-d12 |
| <a id="task-d96"></a>[task-d96](../archive/tuplesky-alpha-prs-plan.md#task-d96) | Size the messages a command sends, before cutting them | task-d70, task-d72, task-d88 |
| <a id="task-d97"></a>[task-d97](../archive/tuplesky-alpha-prs-plan.md#task-d97) | Read what a `service` p99 operation waits for | task-d55, task-d72, task-d91 |
| <a id="task-d98"></a>[task-d98](../archive/tuplesky-alpha-prs-plan.md#task-d98) | Send the leader's proposal before its batch is durable | task-d30, task-d74, task-d89, task-d99 |
| <a id="task-d99"></a>[task-d99](../archive/tuplesky-alpha-prs-plan.md#task-d99) | Activate a replicated feature in a running domain | task-60 |
| <a id="task-d100"></a>[task-d100](../archive/tuplesky-alpha-prs-plan.md#task-d100) | Answer on the release, then relay a write through the leader while rounds are slow-only | task-d74, task-d90, task-d98, task-d99 |
| <a id="task-d101"></a>[task-d101](../archive/tuplesky-alpha-prs-plan.md#task-d101) | Let followers do less: what reads a follower's projection, and what each option saves | task-d12, task-d86, task-d90 |
| <a id="task-d102"></a>[task-d102](../archive/tuplesky-alpha-prs-plan.md#task-d102) | A contended round is a batch: one frame, one group and one acknowledgement a turn | task-d61, task-d84, task-d86, task-d99, task-d100, task-d101 |
| <a id="task-d103"></a>[task-d103](../archive/tuplesky-alpha-prs-plan.md#task-d103) | Stop writing the leader's proposal row, which nothing reads | task-d89, task-d101 |
| <a id="task-d104"></a>[task-d104](../archive/tuplesky-alpha-prs-plan.md#task-d104) | Retire the retry window in batches | task-c02, task-d26, task-d99, task-d101 |
| <a id="task-d105"></a>[task-d105](../archive/tuplesky-alpha-prs-plan.md#task-d105) | One version row a revision, with the key index in memory | task-d26, task-d37, task-d101 |
| <a id="task-d106"></a>[task-d106](../archive/tuplesky-alpha-prs-plan.md#task-d106) | Keep carried commits out of the Sync row | task-d20, task-d80 |
| <a id="task-d107"></a>[task-d107](../archive/tuplesky-alpha-prs-plan.md#task-d107) | Choose the next command to execute among the ready records only | task-d46, task-d106 |
| <a id="task-d108"></a>[task-d108](../archive/tuplesky-alpha-prs-plan.md#task-d108) | Select a takeover's Sync in time linear in what the reports hold | task-d33, task-d71 |
| <a id="task-d109"></a>[task-d109](../archive/tuplesky-alpha-prs-plan.md#task-d109) | Count the missing payloads a turn asks for without walking what a Sync left pending | task-d46, task-d14 |
| <a id="task-d110"></a>[task-d110](../archive/tuplesky-alpha-prs-plan.md#task-d110) | Sweep the history at a pace set by what the last sweep kept, not once per execution | task-d05 |
| <a id="task-d112"></a>[task-d112](../archive/tuplesky-alpha-prs-plan.md#task-d112) | Give the loop no election deadline while a due campaign is held back | task-d01, task-d10 |
| <a id="task-d113"></a>[task-d113](../archive/tuplesky-alpha-prs-plan.md#task-d113) | Key the payload, dependency and executed rows by order | task-d08, task-d23, task-d27, task-d72, task-d77 |
| <a id="task-d114"></a>[task-d114](../archive/tuplesky-alpha-prs-plan.md#task-d114) | Collect the key index's old versions in `coordd` | task-14, task-d113 |
| <a id="task-d116"></a>[task-d116](../archive/tuplesky-alpha-prs-plan.md#task-d116) | Build a restarted voter from what it keeps, not from its history | task-d26, task-d113 |
| <a id="task-d119"></a>[task-d119](../archive/tuplesky-alpha-prs-plan.md#task-d119) | Ask again for what a promise fenced off, and re-propose an acceptance whose dependency no report holds | task-d15, task-d34 |
| <a id="task-d120"></a>[task-d120](../archive/tuplesky-alpha-prs-plan.md#task-d120) | Wait a bounded time for the other reports before giving a campaign up as `Behind` | task-d05, task-d28, task-d119 |
| <a id="task-d121"></a>[task-d121](../archive/tuplesky-alpha-prs-plan.md#task-d121) | Decide as nothing a command whose payload no report holds | task-d05, task-d90, task-d99, task-d119, task-d120 |
| <a id="task-d122"></a>[task-d122](../archive/tuplesky-alpha-prs-plan.md#task-d122) | Gate what a connection without a client certificate may do before it binds | task-30, task-37, task-d26 |
| <a id="task-d123"></a>[task-d123](../archive/tuplesky-alpha-prs-plan.md#task-d123) | Follow an acceptance's dependencies in the path check where the member took the leader's path | task-d34, task-d78, task-d121 |
| <a id="task-d124"></a>[task-d124](../archive/tuplesky-alpha-prs-plan.md#task-d124) | Lose the execution groups behind a batch the simulator's fence refuses, and assert no execution goes durable over a failed row | task-d90, task-d123 |
| <a id="task-d125"></a>[task-d125](../archive/tuplesky-alpha-prs-plan.md#task-d125) | Refuse as `Behind` a selection that only re-proposes a dependency of a COMMIT entry | task-d05, task-d33, task-d77, task-d121 |
| <a id="task-d126"></a>[task-d126](../archive/tuplesky-alpha-prs-plan.md#task-d126) | Stream the local image's chunks to disk | task-d51, task-d92 |
| <a id="task-d127"></a>[task-d127](../archive/tuplesky-alpha-prs-plan.md#task-d127) | Profile a voter's heap and size the projection's cache | task-d60, task-d126 |
| <a id="task-d128"></a>[task-d128](../archive/tuplesky-alpha-prs-plan.md#task-d128) | Keep the consensus tables in slabs | task-d60 |
| <a id="task-d129"></a>[task-d129](../archive/tuplesky-alpha-prs-plan.md#task-d129) | Keep a peer's stream open across turns, and hand answers to one worker | task-d61, task-d70 |
| <a id="task-d130"></a>[task-d130](../archive/tuplesky-alpha-prs-plan.md#task-d130) | Keep the outbox's durable barriers as a floor for each lane | task-d69, task-d127 |
| <a id="task-d132"></a>[task-d132](../archive/tuplesky-alpha-prs-plan.md#task-d132) | Run the protocol simulator and the capped-`Sync` progress test in a checked release profile | task-d30, task-d33 |
| <a id="task-d133"></a>[task-d133](../archive/tuplesky-alpha-prs-plan.md#task-d133) | State the learners' evidence rules in the collector spec | task-d19, task-d34 |
| <a id="task-d134"></a>[task-d134](../archive/tuplesky-alpha-prs-plan.md#task-d134) | Model the protocol in Apalache, and decide Section 4.9's residual on the model | task-d30, task-d121, task-d125 |
| <a id="task-d135"></a>[task-d135](../archive/tuplesky-alpha-prs-plan.md#task-d135) | Check the protocol simulator's traces against the bounded model | task-d30, task-d134 |
| <a id="task-d136"></a>[task-d136](../archive/tuplesky-alpha-prs-plan.md#task-d136) | Check the kernel's panic sites and the outbox's release with Kani | task-d69, task-d130 |
| <a id="task-d137"></a>[task-d137](../archive/tuplesky-alpha-prs-plan.md#task-d137) | Verify the outbox in Verus, and set up the proof toolchain | task-d45, task-d69, task-d130 |
| <a id="task-d138"></a>[task-d138](../archive/tuplesky-alpha-prs-plan.md#task-d138) | Verify the pure kernel in Verus | task-d45, task-d134, task-d137 |
| <a id="task-d139"></a>[task-d139](../archive/tuplesky-alpha-prs-plan.md#task-d139) | Verify the replica machines in Verus | task-d45, task-d128, task-d138 |
| <a id="task-d140"></a>[task-d140](../archive/tuplesky-alpha-prs-plan.md#task-d140) | Verify the runtime, the collector and the storage boundary in Verus | task-d45, task-d139 |
| <a id="task-d141"></a>[task-d141](../archive/tuplesky-alpha-prs-plan.md#task-d141) | Make the journal's file purge durable before anything calls it | task-j05 |
| <a id="task-d142"></a>[task-d142](../archive/tuplesky-alpha-prs-plan.md#task-d142) | Prove the composed system's invariant in Verus | task-d45, task-d135, task-d139, task-d140 |
| <a id="task-d143"></a>[task-d143](../archive/tuplesky-alpha-prs-plan.md#task-d143) | Retire safety tests property by property | task-d33, task-d132, task-d142 |
| <a id="task-d144"></a>[task-d144](../archive/tuplesky-alpha-prs-plan.md#task-d144) | Name the backup in a restored successor's genesis, so `init` refuses beside restored voters | task-42, task-59, task-d121 |
| <a id="task-d145"></a>[task-d145](../archive/tuplesky-alpha-prs-plan.md#task-d145) | Answer a retained result or replay watch history only past a cut taken after the request | task-d50, task-d93, task-d122 |
| <a id="task-d146"></a>[task-d146](../archive/tuplesky-alpha-prs-plan.md#task-d146) | Keep probing for catch-up until a donor answers, and probe again when a link comes back | task-d08, task-d94 |
| <a id="task-d147"></a>[task-d147](../archive/tuplesky-alpha-prs-plan.md#task-d147) | Install no Sync over a command it leaves out that this voter hasn't executed | task-d26, task-d125, task-d134 |
| <a id="task-d148"></a>[task-d148](../archive/tuplesky-alpha-prs-plan.md#task-d148) | Drop no possible fast decision for what a record names behind another command | task-d78, task-d123 |
| <a id="task-d149"></a>[task-d149](../archive/tuplesky-alpha-prs-plan.md#task-d149) | Hold a Sync for what its entries at ACCEPT depend on too | task-d26, task-d147 |
| <a id="task-d150"></a>[task-d150](../archive/tuplesky-alpha-prs-plan.md#task-d150) | Cast no fast vote before the whole Sync is installed | task-d34, task-d148 |
| <a id="task-d151"></a>[task-d151](../archive/tuplesky-alpha-prs-plan.md#task-d151) | Commit what a candidate executed only if it ran as selected | task-d12, task-d77 |
| <a id="task-d152"></a>[task-d152](../archive/tuplesky-alpha-prs-plan.md#task-d152) | Read a running voter's state digest, and move leadership to a recovered voter in the Jepsen runs | task-49, task-d99 |
| <a id="task-d153"></a>[task-d153](../archive/tuplesky-alpha-prs-plan.md#task-d153) | Write a qualification manifest for every Jepsen job | task-d99 |
| <a id="task-d154"></a>[task-d154](../archive/tuplesky-alpha-prs-plan.md#task-d154) | Test leases and their TTLs under Jepsen | task-15, task-16, task-d153 |
| <a id="task-d155"></a>[task-d155](../archive/tuplesky-alpha-prs-plan.md#task-d155) | Let a watch that is far behind catch up | task-13 |
| <a id="task-d156"></a>[task-d156](../archive/tuplesky-alpha-prs-plan.md#task-d156) | Test watch replay and compaction under Jepsen | task-13, task-14, task-d153, task-d155 |
| <a id="task-d157"></a>[task-d157](../archive/tuplesky-alpha-prs-plan.md#task-d157) | Let an operator revoke a session | task-d99, task-d145 |
| <a id="task-d158"></a>[task-d158](../archive/tuplesky-alpha-prs-plan.md#task-d158) | Test how sessions end under Jepsen | task-13, task-d153, task-d157 |
| <a id="task-d159"></a>[task-d159](../archive/tuplesky-alpha-prs-plan.md#task-d159) | Test a restore under Jepsen | task-59, task-d144, task-d156 |
| <a id="task-d160"></a>[task-d160](../archive/tuplesky-alpha-prs-plan.md#task-d160) | Give up an unbound campaign on hearing a later ballot's leader; export task-d125's refusal count | task-d10, task-d120, task-d125 |
| <a id="task-d161"></a>[task-d161](../archive/tuplesky-alpha-prs-plan.md#task-d161) | Refuse no credential while its session is undecided | task-37, task-d157 |
| <a id="task-d170"></a>[task-d170](../archive/tuplesky-alpha-prs-plan.md#task-d170) | Keep one admission rate for the domain at its leader | task-d26, task-d102 |
| <a id="task-d171"></a>[task-d171](../archive/tuplesky-alpha-prs-plan.md#task-d171) | Take a frame's receive budget once it is whole, and bound the sum of the connections' windows | task-d26, task-d122 |
| <a id="task-d172"></a>[task-d172](../archive/tuplesky-alpha-prs-plan.md#task-d172) | Slow the domain while a voter catches up, for a bounded time | task-d170, task-d25 |
| <a id="task-d173"></a>[task-d173](../archive/tuplesky-alpha-prs-plan.md#task-d173) | Mark a voter that ran its catch-up reserve out for replacement | task-d172, task-d25 |
| <a id="task-d174"></a>[task-d174](../archive/tuplesky-alpha-prs-plan.md#task-d174) | Compare with TLS etcd with the clients on their own CPUs | task-63, task-d45 |
| <a id="task-d199"></a>[task-d199](../archive/tuplesky-alpha-prs-plan.md#task-d199) | TIP-0003 F6: a lab that compares builds with TLS etcd | task-d174 |
| <a id="task-d205"></a>[task-d205](../archive/tuplesky-alpha-prs-plan.md#task-d205) | TIP-0003 F6: releases ship programs built with a profile, and an image | task-d199 |
| <a id="task-d198"></a>[task-d198](../archive/tuplesky-alpha-prs-plan.md#task-d198) | TIP-0003 F6: less CPU in a voter's loop and network | task-d115, task-d91 |
| <a id="task-d200"></a>[task-d200](../archive/tuplesky-alpha-prs-plan.md#task-d200) | TIP-0003 F6: fewer and larger writes to the journal and the projection | task-d198, task-d86, task-j05 |
| <a id="task-d201"></a>[task-d201](../archive/tuplesky-alpha-prs-plan.md#task-d201) | TIP-0003 F6: executed history in files of its own | task-d200, task-d117, task-d194 |
| <a id="task-d203"></a>[task-d203](../archive/tuplesky-alpha-prs-plan.md#task-d203) | TIP-0003 F6: a loss no longer slows a link that is not full | task-d70 |
| <a id="task-d202"></a>[task-d202](../archive/tuplesky-alpha-prs-plan.md#task-d202) | TIP-0003 F6: new domains decide by frame | task-d197, task-d201 |
| <a id="task-d209"></a>[task-d209](../archive/tuplesky-alpha-prs-plan.md#task-d209) | TIP-0003 F7: what execution decided, as proved functions without a caller | task-d202 |
| <a id="task-d210"></a>[task-d210](../archive/tuplesky-alpha-prs-plan.md#task-d210) | TIP-0003 F7: a voter reads records of facts, and compaction waits for them | task-d209, task-d114 |
| <a id="task-d211"></a>[task-d211](../archive/tuplesky-alpha-prs-plan.md#task-d211) | TIP-0003 F7: a voter journals facts if it is configured to | task-d210 |
| <a id="task-d204"></a>[task-d204](../archive/tuplesky-alpha-prs-plan.md#task-d204) | Never forget a link that a connection is entering | task-31 |
| <a id="task-d206"></a>[task-d206](../archive/tuplesky-alpha-prs-plan.md#task-d206) | An API server's edge comes back after its window refuses it | task-12, task-46 |
| <a id="task-d178"></a>[task-d178](../archive/tuplesky-alpha-prs-plan.md#task-d178) | Write a carried row as the Sync marker in flight leaves it | task-d11, task-d90 |
| <a id="task-d179"></a>[task-d179](../archive/tuplesky-alpha-prs-plan.md#task-d179) | End a voter's wait for one ahead that is lost | task-d10, task-d33, task-d81 |
| <a id="task-d180"></a>[task-d180](../archive/tuplesky-alpha-prs-plan.md#task-d180) | TIP-0003 F1: the frame log's rules as proved code, without a caller | None |
| <a id="task-d181"></a>[task-d181](../archive/tuplesky-alpha-prs-plan.md#task-d181) | TIP-0003 F2: the frame log's messages and rows, read and not written | task-d180 |
| <a id="task-d182"></a>[task-d182](../archive/tuplesky-alpha-prs-plan.md#task-d182) | TIP-0003 F3: the frame ballots' machine and its simulator | task-d181 |
| <a id="task-d183"></a>[task-d183](../archive/tuplesky-alpha-prs-plan.md#task-d183) | TIP-0003 F3: the daemon's node in frame ballots | task-d182 |
| <a id="task-d184"></a>[task-d184](../archive/tuplesky-alpha-prs-plan.md#task-d184) | TIP-0003 F3: the fault rows and the model's check of their traces | task-d182, task-d183, task-d135 |
| <a id="task-d185"></a>[task-d185](../archive/tuplesky-alpha-prs-plan.md#task-d185) | TIP-0003 F4: a model of the first frame ballot | task-d134, task-d184 |
| <a id="task-d186"></a>[task-d186](../archive/tuplesky-alpha-prs-plan.md#task-d186) | TIP-0003 F4: the first frame ballot's log, proved | task-d139, task-d182, task-d185 |
| <a id="task-d187"></a>[task-d187](../archive/tuplesky-alpha-prs-plan.md#task-d187) | TIP-0003 F4: the frame machine's step into a first ballot | task-d182, task-d186 |
| <a id="task-d188"></a>[task-d188](../archive/tuplesky-alpha-prs-plan.md#task-d188) | TIP-0003 F4: a per-command candidate for a frame ballot | task-d186, task-d187 |
| <a id="task-d189"></a>[task-d189](../archive/tuplesky-alpha-prs-plan.md#task-d189) | TIP-0003 F4: a running voter goes over to the frame machine | task-d188 |
| <a id="task-d190"></a>[task-d190](../archive/tuplesky-alpha-prs-plan.md#task-d190) | TIP-0003 F4: the daemon takes a running voter to a frame ballot | task-d189 |
| <a id="task-d191"></a>[task-d191](../archive/tuplesky-alpha-prs-plan.md#task-d191) | TIP-0003 F4: a voter leaves a frame ballot that no majority installed | task-d190 |
| <a id="task-d192"></a>[task-d192](../archive/tuplesky-alpha-prs-plan.md#task-d192) | TIP-0003 F4: voters of both kinds in one simulator, and the activation | task-d191 |
| <a id="task-d193"></a>[task-d193](../archive/tuplesky-alpha-prs-plan.md#task-d193) | TIP-0003 F4: a domain switches to frame ballots under Jepsen and on LazyFS | task-d192 |
| <a id="task-d194"></a>[task-d194](../archive/tuplesky-alpha-prs-plan.md#task-d194) | TIP-0003 F5: what a frame ballot executed leaves memory | task-d193 |
| <a id="task-d195"></a>[task-d195](../archive/tuplesky-alpha-prs-plan.md#task-d195) | TIP-0003 F5: restores, and voters that come back | task-d194 |
| <a id="task-d196"></a>[task-d196](../archive/tuplesky-alpha-prs-plan.md#task-d196) | TIP-0003 F5: the end of a configuration in a frame ballot | task-d195, task-56, task-57 |
| <a id="task-d197"></a>[task-d197](../archive/tuplesky-alpha-prs-plan.md#task-d197) | TIP-0003 F5: a feature turns frame ballots on | task-d196, task-d99 |

## Gate checklist and deferred work

task-s01, task-s02 feed the strict storage reference through task-07. Optional task-s03, task-s04 need not merge to release redb; retired task-s05 through task-s08 are not replaced by migration or mixed-engine support gates. Same-engine crash/restore, common/local checkpoints, safe replacement and schema lifecycle remain requirements.

G3 requires task-43/transitive prerequisites, G4 task-48, G5 checkpoint/replacement/restore/upgrade through task-60 rather than merely all-voter task-51, and G6 task-66 including task-q01. Fixed-member observer previews may precede dynamic membership, but general production combines both. Code merged is not evidence that acceptance passed.

task-j06 is optional and cannot silently relax durable materialization. ReadFence is its own capability gate. Observers do not improve quorum fault tolerance or acquire voting rights by catching up. Interface drift in Kine is resolved at one explicit pin, not mixed across examples. Strict per-output authorization remains authoritative even for regional observers.

Deferred/non-goals: full Rust etcd wire server, cross-domain transactions, transparent sharding, finer conflict predicates despite exposed revisions, unproved read shortcuts, arbitrary cloud identity formats, new physical database engine, live engine migration/switching, mixed-engine production, unreliable authoritative DATAGRAM and FIPS claims. Optimizations cite measured bottlenecks while retaining correctness checks.

The upstream #1/#2 safeguards are embedded in affected protocol, storage, membership and observer acceptance fields; they are not a separate appendix to apply. The reviewed issues did not supply a completed weaker-invariant proof or demonstrated end-to-end safety counterexample; this plan neither invents one nor treats the prototype as authoritative.

The v1.5, throughput, TIP-0001 and TIP-0002 amendments, and the task-d123 follow-ups, are in the [archive](../archive/tuplesky-alpha-prs-plan.md#amendments).

## Review record template

```markdown
## Behavior and invariant
What changes, and what remains true?

## Scope
Implementation files, models, fixtures and explicit exclusions.

## Dependencies and compatibility
Plan IDs, base commits, format/features and rollback limits.

## Evidence
Commands actually run, platforms, seeds, negative cases and results.
Do not label planned or skipped tests as passing.

## Persistence, protocol and security
Durable prerequisites, external effects, identity and failure handling.

## Reviewer focus
Critical correctness questions with source/model references.
```

## Provenance and validation boundary

This plan integrates the original 70 tasks, the 19 journal/observer/membership tasks and source-issue acceptance refinements from repository commit `2acf4eb724a36dcdb74baeb0c3b13368bc1317eb`. One index and complete specifications replace the layered documents; historical inputs remain in Git history. Direct dependencies retain the documented task-66→task-q01 release extension.

The design package contains only Markdown design/plan/navigation, not local consolidation scripts, validators, generated graphs/reports, workflows or workspace files. Proposed future service tooling and CI in tasks remain intentional engineering deliverables. Dependency/source references are in design Section 24. No code build, model run, real crash qualification or benchmark is claimed by document consolidation.
