# TupleSky implementation design

**Status:** Proposed implementation design for review, consolidated v0.8.  
**Date:** 2026-12-29.  
**Companion:** [Implementation task plan](tuplesky-prs-plan.md).  
**Implementation:** Rust 2024; selected dependency candidates and build gates are in Section 16.  
**Scope:** A self-contained specification. Earlier baselines, supplements and amendments are not additional normative documents. Existing `coord-*` package names, proposed ALPN identifiers and wire identifiers remain unchanged.

> **Decision:** Independent SwiftPaxos C2 groups, three voters by default and at most five voters per active configuration; postcard over warm QUIC connections; domain-scoped trusted Kine collectors; independently scalable non-voting read/watch observers; shared `tikv/raft-engine` group commits with journal/checkpoint recovery authority and redb materialization. Fjall remains an isolated performance experiment. Native renewals are replicated. Public durability, strict authorization and source-exact learning/recovery predicates are not traded for latency.

This document integrates the original protocol, API, identity, lease and storage detail with the observer, membership and shared-journal revision and the reviewed upstream-issue safeguards. It describes engineering to implement and qualify, not an already implemented service, an unrestricted proof of its extensions, a compiled dependency lockfile or measured performance.

## Review navigation

| Area | Sections |
|---|---|
| Goals, domains, roles and trust | [1](#s1), [2](#s2), [3](#s3) |
| SwiftPaxos, publication and recovery safeguards | [4](#s4), [5](#s5), [5.5 failure and obligation contract](#s5-5), [18](#s18) |
| KV, Kine, finalized streams, observers and watches | [6](#s6), [19](#s19) |
| Leases, human/workload identity and membership | [7](#s7), [8](#s8), [9](#s9), [10](#s10), [20](#s20) |
| Stack, journal, state materialization and checkpoints | [11](#s11), [16](#s16), [17](#s17) |
| Simulation, operations, evaluation and gates | [12](#s12), [13](#s13), [14](#s14), [15](#s15), [21](#s21), [22](#s22), [23](#s23) |
| Sources and provenance | [24](#s24) |

<a id="s1"></a>
## 1. Goals, scope and assumptions

The service provides small, security-sensitive coordination state across regions: configuration, compare-and-swap, ownership records, distributed locks, service registrations, renewable leases and a Kine-backed Kubernetes storage profile. Availability requires a quorum. An isolated minority must not acknowledge new mutations or claim fresh reads.

The first implementation contains KV range operations, atomic transactions, revisions, watches, compaction, lease grant/renew/revoke/expiration, federated human/workload sessions and authenticated replica communication. The same Rust state machine and consensus implementation run under production I/O and deterministic simulation.

<a id="s1-1"></a>
### 1.1 Explicit non-goals

This is not a bulk database, a Byzantine-fault-tolerant system, a multi-master eventually consistent store, or a wire-compatible implementation of every etcd API. Kubernetes storage through a tested Kine adapter is in scope; unmodified Kubernetes clients do not speak native QUIC directly. No promise is made of region-local writes during partitions, lossless recovery after destruction of a quorum's durable state or exact wall-clock expiration during outages. Cross-group transactions and transparent intra-domain sharding are deferred.

Storage-engine migration, live engine switching, authoritative dual writes, cross-engine conversion and mixed-engine production deployment are not deliverables. Alternative state engines run from fresh, independent fixtures and need not read an existing engine's database. Ordinary same-engine recovery, service snapshots, schema upgrades, membership changes and disaster recovery retain their own requirements.

<a id="s1-2"></a>
### 1.2 Fault and trust model

| Area | Assumption and contract |
|---|---|
| Consensus | Crash/recovery failures; delayed, lost, duplicated and reordered messages; eventual synchrony for progress. |
| Durability | A successful qualified barrier survives the stated process/OS/storage failures. Detected corruption quarantines state. Storage that promises durability and subsequently loses it is outside ordinary failure assumptions. |
| Deployment | Failure budgets count voting replicas and actual failure domains, not just region labels. Collectors and observers add no quorum resilience. |
| Security | External clients and networks are untrusted. Authorized voters, collectors, state-serving observers, identity validators and their authorities are trusted for their declared roles. |
| Time | Consensus safety does not require synchronized clocks. Authentication and real-time lease guarantees have separate clock assumptions. |
| Identity | WIF establishes identity under configured trust, not software integrity, exclusive possession of a voter identity or permission to vote. |

A compromised authorized voter is outside SwiftPaxos's crash-fault model. Rust, mTLS, WIF and short-lived credentials reduce particular risks without changing that model. Full-state observers are trusted with the common state they replicate; this is not end-to-end encryption against those operators.

<a id="s1-3"></a>
### 1.3 Primary product capability

Separate a small WAN write-authority set from independently placed state-serving capacity. The initial observer milestone is useful before observer-based linearizable reads: distribute complete finalized event history to regional Kine instances while mutations and current reads retain their authoritative paths.

Support a stretched Kubernetes cluster with regional API servers and independently homed tenant virtual clusters. Home region is a placement preference, not a correctness requirement. Moving a hosted database primary does not automatically move the Kubernetes domain. Worker placement, control-plane placement, endpoint routing and data-plane replication are separate concerns.

One consensus group per domain is the initial partitioning. Multi-group hosting scales the tenant fleet: one node process hosts many domains over one endpoint per plane and one shared journal (Section 3.4); one unusually large tenant still has one ordered history and one group's capacity limits. No fleet-wide sequencer is introduced.

<a id="s1-4"></a>
### 1.4 Replica roles and limits

| Role | Votes | Counts toward five-voter maximum | Input and purpose |
|---|---:|---:|---|
| Voting replica, including leader | Yes | Yes | Protocol messages, agreement, recovery and durable local obligations |
| MVCC observer | No | No | Finalized common state, historical reads, watches and potential staging destination |
| Event relay | No | No | Bounded event history and subscription fan-out; not necessarily an MVCC database |
| Staging learner | Not before activation | Not before activation | Reviewed checkpoint/catch-up and terminal recovery material |
| Trusted collector, including authorized Kine | No | No | Canonical submission, authorized completion evidence and result validation |

Default to three voters; maximum five per active configuration. Stable production configurations use three or five. Replacing a voter can temporarily require more than five physical copies because staging replicas do not count as voters. A sealed resize may move directly from three to five without exposing a four-voter ordinary-service epoch.

Observers have no protocol-level count ceiling, but per-domain/process/region/connection quotas bound memory, disk, catch-up bandwidth, subscriptions and work. Paginate the observer registry; do not broadcast an unbounded registry to every client. A caught-up observer is not automatically a voter, a relay is not automatically a read replica, and an authenticated connection is not permission for every domain or role.

<a id="s1-5"></a>
### 1.5 Fault-tolerance and cost model

For `v` voters, preserving majority availability after loss of a region containing `r` voters requires `v - r >= floor(v / 2) + 1`, in addition to usable communication and recovery. Three voters therefore require three separate regions to survive any one whole-region outage. Five can use 2-2-1 placement for that objective; five copies do not imply tolerance of two arbitrary regional outages. Losing a two-voter region leaves exactly three voters: no further voter failure can be tolerated until redundancy is restored. This is a majority-availability condition, not a fast-path guarantee; a fixed C2 set touching the lost region is unavailable until an authorized replacement ballot/set exists.

Use `v` for voters and `o` for observers. Agreement dissemination is O(v²); finalized distribution is O(o) logical deliveries at fixed voter factor. Do not create O((v+o)²) communication by enrolling observers in vote broadcast. Aggregate work scales with domain load and replication factor, not the square of the number of tenants.

Message-delay bounds are not universal elapsed-time promises under arbitrary routing, overload, storage stalls or recovery. Measure consensus latency, event visibility, current reads and handoff interruption separately.

<a id="s2"></a>
## 2. Compatibility domains rather than a service-wide revision

<a id="s2-1"></a>
### 2.1 Compatibility boundary

Kine implements a Kubernetes-oriented etcd subset. Its backend exposes revisioned reads, conditional create/update/delete, watches, current revision and compaction; it need not speak SQL or gRPC internally. [S19-S21]

One coordination domain, normally one Kine-backed Kubernetes cluster, is the transaction, revision, watch, lease, retry and authorization boundary. Independent domains have independent histories. A one-domain test composition is an early increment; production hosts isolated groups with node-wide and per-domain budgets, several to a node process (Section 3.4).

The selected etcd semantics assign one increasing KV revision to a mutation, including an atomic transaction affecting several keys. Kine must not invent local revisions, allocate independent regional counters or sort already acknowledged changes by wall time. Its scalar revision and replay history are shared within the domain. [S3]

<a id="s2-2"></a>
### 2.2 Ordering and optimization boundary

Initially every replicated command in a domain conflicts with every other command in that domain. This is a conservative reference contract, not a claim that every possible native API fundamentally requires unrelated keys to conflict. Returned revisions, MVCC/watch history, ranges, lease attachments, policy and deduplication matter to independence.

Revision allocation is part of deterministic application of the established command, not a separate WAN round trip. Moving it into Kine would merely move the ordering problem. Optimize single-command conditional operations, pipelining, bounded batching and later certified read barriers against the conservative implementation. Any finer conflict predicate needs a separate correctness review.

A future revision-free native profile could expose per-object versions and dependency-aware cursors, but it would have a different contract. Do not claim transparent mapping into one Kine revision history without additional ordering. Measure fast-path rate for concurrent disjoint-key writers as well as hot keys. Measured at the leader before task-d50, the share of commands learned on the fast path was 56% with one caller, 6% with ten and 2% with fifty. Under the conservative key a follower's path is its own arrival order, and concurrent collectors make the orders differ. The conservative key stays. The fast path pays at low concurrency, and a finer conflict predicate is the separate review above, not a throughput task. Reads served by the leader read barrier leave the chain, which leaves fewer commands in it to conflict. QUIC stream independence removes transport ordering constraints, not semantic dependencies.

<a id="s2-3"></a>
### 2.3 Identities and counters

| Identifier | Meaning |
|---|---|
| Cluster/restore identity | Distinguishes a live deployment from a restored history |
| DomainId | Transaction, revision, watch, lease, retry and authorization namespace |
| Execution position | Established command position, including reads/internal commands; never speculative receipt order |
| KV revision | Increases once when a command actually mutates KV; all its changes share it |
| Configuration epoch | Exact authorized voting identities and quorum-policy binding |
| Ballot | Leadership and source-defined fast-quorum selection subordinate to an epoch |
| Endpoint/catalog generation | Routing or observer discovery update, not voting authority |
| LocalJournalSeq | One local storage stream's recoverable order, not any public or consensus counter |

No transaction, native lease, watch or fencing sequence spans independent domains in v1. Equal numeric revisions in different domains are incomparable. Domain-local sessions avoid a cross-domain authorization transaction per request. Shared external identity infrastructure still submits session/policy changes to each relevant domain. Section 10.5 defines configuration provenance; Section 17.3 defines local storage identities.

<a id="s3"></a>
## 3. Architecture and trust boundaries

```mermaid
flowchart TB
    Human["Human CLI / native SDK"]
    K8s["Kubernetes API servers"]
    IdP["Configured OIDC / workload issuers"]
    NodeCA["Independent WIF node issuer"]
    subgraph Service["TupleSky trusted service boundary"]
        Auth["Regional auth broker and STS"]
        Front["Native API frontend / trusted collector"]
        Kine["Domain-scoped Kine / trusted collector"]
        Config["Authenticated configuration discovery"]
        subgraph Group["One domain: three to five voters"]
            A["Voter A"]
            B["Voter B"]
            C["Voter C"]
        end
        Export["Finalized-state exporter role"]
        Relay["Regional event relay"]
        Observer["Regional MVCC observer"]
        Stage["Non-voting staging learner"]
    end
    Human -->|"HTTPS credential establishment"| Auth
    Auth --> IdP
    Auth -->|"Replicated session / policy commands"| Front
    Human <-->|"postcard over QUIC API"| Front
    K8s <-->|"restricted local or mTLS etcd edge"| Kine
    Kine -->|"HTTPS workload exchange"| Auth
    Front <--> A
    Front <--> B
    Front <--> C
    Kine <-->|"postcard over QUIC"| A
    Kine <--> B
    Kine <--> C
    A <--> B
    B <--> C
    C <--> A
    A --> Export
    Export -->|"finalized stream"| Relay
    Relay --> Observer
    Relay -->|"watch events"| Kine
    Observer -->|"eligible reads / watches"| Kine
    Export -->|"verified catch-up"| Stage
    Config -.-> Front
    Config -.-> Kine
    NodeCA -.-> A
    NodeCA -.-> B
    NodeCA -.-> C
    NodeCA -.-> Observer
```

Voting deployments may colocate a frontend and auth broker, but those roles have separate credentials and work budgets. Additional collectors can be near clients without becoming voters. The collector fans out to replicas rather than blindly forwarding every request to the leader.

The public API never exposes tentative values. Even a tentative read can disclose data; telling an untrusted SDK not to use it does not undo disclosure. A speculative permission grant cannot release protected data or usable credentials. Native SDKs therefore speak to a trusted frontend, which validates complete execution and authorization evidence before releasing a result. Include the frontend/client leg in measurements.

<a id="s3-1"></a>
### 3.1 Transport and compatibility boundaries

Kine performs etcd protobuf conversion only at the compatibility edge and is deployed beside or within the API server's region. The authorized adapter talks directly to the assigned voters. It does not require another remote frontend hop. The native SDK continues to use a frontend because it is not a trusted protocol collector.

The API-server-to-Kine etcd gRPC connection is a privileged storage edge. It must use a permission-restricted Unix-domain socket within the trusted deployment boundary, an explicitly isolated loopback/network namespace containing only the trusted API-server/Kine components, or mutually authenticated TLS. A cross-host endpoint, even within one region or private network, requires mTLS: the API server verifies Kine's server identity and Kine admits only explicitly authorized API-server client identities for its bound domain. Trusting every certificate under a broad tenant/node CA is not sufficient. No plaintext network listener, server-authentication-only substitute, insecure verifier or automatic insecure fallback is permitted. Limit listener reachability as defense in depth; Kubernetes end-user authorization is not replaced by network reachability or a tenant header. Include certificate rotation/expiry and rejected unauthenticated, wrong-domain and unauthorized-client cases in task-46 and task-48.

No HTTP/2, gRPC, SQL polling or mandatory JSON conversion is on the native inter-region data path. Browser/device flows, issuer discovery, JWKS, introspection when configured and RFC 8693 exchange remain HTTPS credential-establishment traffic. Already authenticated operations must not perform another global token exchange per request.

<a id="s3-2"></a>
### 3.2 Kine as a trusted collector

A domain-scoped Kine principal may submit canonical commands to all active voters and collect the evidence permitted for that domain. It must implement the same source-mapped learning predicates as the Rust collector. A leader result alone, a loosely counted majority, or votes mixed across paths, ballots, epochs, payloads or incarnations cannot establish success.

Specify one language-neutral collector contract with Rust/Go golden event traces. Differential-test loss, duplication, reordering, recovery and configuration changes. Go implements client collection, not a second voting state machine. An optional local Rust sidecar is a deployment composition to measure, not a mandatory FFI or extra WAN gateway.

Untrusted clients cannot submit trusted dependency metadata. Voters enforce admission and deterministic authorization; a tenant header or configuration hint is routing, not permission. Kine does not automatically forward Kubernetes end-user identities as TupleSky identities.

<a id="s3-3"></a>
### 3.3 Sparse connection topology

Maintain warm connections only to needed voters, selected observers, sources/relays and discovery endpoints. Multiplex group messages across authenticated connections with fair per-group queues. No fleet-wide observer mesh or connection from every client to every copy is required.

Control, commands, watches and bulk traffic have separately bounded queues/connections and a shared destination budget. More connections cannot evade congestion/fairness limits. Relay reconnect storms, catch-up and snapshots are admitted work. QUIC priority is not a guarantee against shared NIC, CPU, disk or path interference.

Handshakes bind role, domain scope, node generation and capabilities. An observer cannot vote. Collector credentials permit only needed evidence for the authorized domain. The exporter is a role, not another consensus leader: multiple eligible sources can resume the same established prefix, but source selection grants no authority and never gates ordinary write completion.

Each listener serves one plane and offers only that plane's ALPN. The two planes' events are consumed in different places, so a frame admitted on the wrong listener is not merely misrouted: it is never served, and its sender waits for an answer nobody will give. A node's published addresses are consequently an unlabelled list -- a dialler tries them in order and the ALPN settles which listener it reached -- so a wrong address costs a handshake and nothing else.

A process that holds more than one role is more than one principal, and presents the credential of the principal it is acting as. A node certificate binds exactly one role, so a process running a voter and that domain's collector presents the node credential when it votes and the collector credential when it submits on a client's behalf; what it *serves* as is the node in both cases. Naming half such a credential, or none where the process must submit to a voter elsewhere, is refused at startup rather than at the first request. A submission stream is opened only by a role that may act for other principals: the transport checks the bound certificate's role before the frame is read, and the collector boundary checks it again where the receipt is minted. The two checks answer the same question from one rule, never two.

A machine addresses a peer by replica and leaves the generation open; the runtime resolves it against the committed configuration on the way out, exactly as a submission's fan-out does, and refuses a generation the configuration has replaced. A sender never asserts a receiver's incarnation -- what binds one is the receiver's own certificate, checked when the link was bound.

<a id="s3-4"></a>
### 3.4 Multi-domain nodes

One node process hosts any number of domains. Each hosted domain remains its own group with its own committed configuration, ballot, leader and election, collector and frontend, lease authority, MVCC store and lifecycle. Nothing below adds cross-domain ordering, transactions or authority (Sections 1.1 and 2.3). What the domains of one process share is infrastructure: the node identity and its renewal, one listener per plane, one transport endpoint with fair per-group queues and node-wide budgets (Section 13), one shared journal (Section 17.3) and one supervisor. Independent domains may place their voters on overlapping or disjoint node sets, and a node may be a voter of one domain and hold no role in another.

**One endpoint per plane.** A node publishes one API address and one peer address regardless of how many domains it hosts, so firewall rules and endpoint names do not change when a domain is added. A client connection binds exactly one domain in its handshake, as today; the listener accepts any hosted domain and hands the connection to that domain's frontend. Before the caller is authenticated, a refusal does not distinguish an unhosted domain from an unauthorized one. On the peer plane a pair of nodes keeps one bounded connection set for each role it binds (Section 19.2), which carries every domain both host in that role, so group commit, packet coalescing and congestion control are shared rather than multiplied per domain. Each peer protocol frame therefore names its domain; the connection alone no longer does.

**Authenticate per connection, authorize per domain.** Mutual TLS authenticates a connection once and yields the peer's node, key, role and the identities its leaf names; every frame on it inherits them, and no per-frame cryptography is added. Identity is keyed on the transport's connection handle, never on addresses or QUIC connection-ID bytes, which rotate and migrate. A connection is one principal in one role (Section 3.3), so a node that votes in one domain and observes another holds a leaf for each role, on separate connections. A node that holds more than one leaf picks the one it presents to an incoming connection by the server name the dialer asked for. That name only routes: the dialer still binds the leaf it gets to the identity it expected.

**A leaf names every domain it reaches.** A certificate reaches only the domains it names (Section 20.4), and that rule does not loosen here. The leaf of a node that hosts several domains carries one identity URI for each, every one issued under that domain's own enrollment rule (Section 10.1), all with the same cluster, node, role and key. The incarnation is each URI's own, because each domain commits its voters' incarnations by itself: replacing a node in one domain leaves its incarnation in the others as it was. Adding a domain to a node therefore needs a leaf that names it, and connections made under the earlier leaf do not reach it.

**Each connection carries an allowed-domain set.** A domain is in the set when the leaf names it and the bound role's own authority source in that domain admits the peer. The leaf alone would not do, since a name in it cannot be withdrawn before it expires. The source, and what is compared, differ by role (Section 1.4):

| Bound role | Authority source in the domain | What must match |
|---|---|---|
| Voter | The committed configuration, `GroupConfigurationV1` (Section 10.5.2) | Node, incarnation and key |
| Observer or event relay | The observer catalog of the domain's epoch, attested by one of its voters | Node, incarnation and key |
| Staging learner | The domain's open prepared transition (Section 10.3.2; the record is task-d42's) | Node, incarnation and key |
| A node's own frontend, as a collector | The committed configuration or the observer catalog, whichever names the node | Node and incarnation; the key is the issuer's to bind |
| External collector, on a node neither record names | Its grant, defined with the epoch-aware collector (task-m02); until then the leaf alone | The one domain its handshake names |

- **The observer's key is in the catalog.** The observer registry of Section 6.7.4 and the observer catalog of Section 10.5.1 are one record. `ObserverCatalogV1` names an observer's node and incarnation but not its key, so by itself it cannot tell two credentials for one incarnation apart. The catalog's next version, `ObserverCatalogV2`, gives each entry the observer's public key and covers it with the voter's attestation. As for a voter, a changed key is a new incarnation, so it takes a new catalog generation; renewing a leaf under the same key changes nothing. A `V1` catalog, or one whose attestation does not verify, admits no peer. The catalog stays discovery and serving topology, never voting authority (Section 2.3).
- **A collector's key is not in a record, on purpose.** A process presents its collector credential under a key of its own (Section 3.3), which no domain commits. The binder compares the node and incarnation its leaf names, and trusts the issuer for the key, as it does for a single domain today. So a second credential the issuer signs for the same collector is accepted until it expires or the node's entry goes, and hosting several domains adds no domain that its leaf does not name. A node that a domain commits or lists at another incarnation is refused there, and is not taken for an external collector.
- **A learner's source is one record from staging to activation.** The prepared transition names the successor incarnations and keys, and stays open until each successor applies the epoch-boundary record. `TerminalCertificateV1` names successor incarnations only, so it is not the source. Until that record exists, no domain admits a learner.
- **A rotated key is one transition in each domain.** The domains one leaf names all commit the key it certifies. While a rotation is active in some of them and not in others, the node holds a leaf for each key; the rotation is task-m03's.
- **The committed-voter rule holds in each domain.** An observer's or learner's leaf that names a committed voter's node is refused in that domain (Section 10.1), and may still be admitted in another where the node is no voter.

The set is computed at the handshake and again whenever a source changes in any hosted domain, so removing a node from one domain's configuration, catalog or transition takes effect at once and leaves the connection's other domains alone. Routing a frame is one lookup in the set. A frame for a domain outside it is dropped and counted, and a frame inside it is attributed to the incarnation the leaf names for that domain, after which the domain's epoch, ballot and incarnation checks run unchanged. The rule is the same on every connection: one that does not negotiate several domains holds at most the one its handshake names, so leaving the capability out is no way around the key check. A collector's link to a voter is on the API plane, where a connection binds one domain, so it too holds at most one.

This relies on the crash-fault model of Section 1.2: an authorized node does not relabel its own frames for another domain it is authorized in. The set bounds what a connection can reach, not what a faulty authorized node might claim within that reach.

**Mixed builds.** A build from before this section reads only the first identity URI of a leaf. So a node takes a second domain only once every node it exchanges frames with, in any of its domains, reads them all. A node that hosts one domain keeps a leaf with one URI and the frames it sends today, and works with either build.

**Shared storage, separate state.** Every hosted domain has its own journal stream (Section 17.3.1), redb root and local checkpoint directory; one domain's maintenance never reclaims another's files. Durable barriers are unique across the process: a barrier names the boot that issued it, a process takes one new boot identity at each start for all its domains, and within a boot the domains draw from the same sequences. So domains grouped into one synced write cannot collide, and no start issues an earlier one's barrier again. Each domain's flushed events, frontiers and watch progress are delivered only to that domain. A journal fail-stop is node-wide, and that blast radius is reported rather than hidden (Section 17.15). Adding a domain to a running node attaches a new stream through the same validated path as startup; it never re-initializes the node's journal, and removing a domain never deletes its data implicitly.

**Failure isolation.** A fenced or diverged domain stops serving alone and reports why; the other domains keep serving. Only process-wide failures end the process: a storage failure, whether of the journal or of any domain's own store, an expired node leaf, or a failed supervisor. A storage failure is not isolated to its domain and not repaired in place, because the node's domains share its disks: the process stops, and an operator restarts it. Admission, queues, caches and dial attempts are charged both to the domain and to node-wide budgets, and an idle domain holds no full cache or worker of its own.

**Leadership is per domain.** Each domain elects independently, and a peer failure starts recovery only in the domains that peer led. The genesis manifest may name each domain's initial leader; absent that, the lowest-identity voter leads, as before. A manifest that names one carries a protocol version of its own (Section 10.2), so a build that does not know the field refuses the manifest rather than start from another ballot. Election jitter is derived from the domain as well as the replica, so after a node failure its domains do not all fall to the same survivor. An operator's campaign request names a domain. Spreading leaders across nodes is a placement goal of Section 10.3.1 and never a correctness requirement.

**Clients choose a domain.** A native client addresses a domain explicitly. One client process may use several domains through one credential source, with a separate stable invocation identity, session binding and bounded connection pool for each domain (Sections 6.5 and 19.4); a token valid for the cluster does not by itself authorize any domain. The operator CLI takes the domain as an explicit argument and never infers it from the first configured one.

<a id="s4"></a>
## 4. SwiftPaxos integration

<a id="s4-1"></a>
### 4.1 Source protocol and evidence

Implement normal-operation, response-learning and recovery rules from the SwiftPaxos paper with a handler-to-Rust-to-test traceability table. The Go repository is a prototype reference, not a production correctness oracle. [S1, S2]

Every fast and slow quorum includes the ballot's leader. Slow quorums are majorities; any two fast quorums must intersect in a majority. C1 uses more than three quarters of replicas; C2 uses one fixed majority. Fast learning considers dependency paths, not only matching direct dependency sets. Recovery retains potentially chosen commands, including applicable preaccepted state. Membership extension details are not supplied by the paper. [S1]

**Dependency-path logs (task-d34, amended by task-d67 and task-d68).** A replica keeps, per conflict key, a path log: a synchronized digest and position, then a pending suffix of the commands it pre-accepted on the key, in the order it pre-accepted them. Its head is the synchronized digest chained with the suffix, and a fast acknowledgement carries the head through the command it acknowledges. The log is volatile and rebuilt at boot; no report, record or recovery rule reads it.

- **The invariant: an equal path means an equal history**, for a replica that installed its whole Sync (task-d150, below). Every command on the chain a head digests holds, at that replica, the order a leader that ordered the chain gave it: a command in the synchronized prefix was adopted with its leader's order, and each command in the suffix was pre-accepted with its predecessor on the chain as its dependency on the key. A fast decision needs every fast-set member's path and dependencies equal to the leader's, so, digests resisting collision, its whole history is held alike by every member that agreed, and recovery can rebuild it from any of their records.
- **Setting aside.** A command leaves the suffix without leaving the table: its record, phase and acknowledgement stay as they were, and only the head stops digesting it. The chain is linear, so a command set aside takes with it every later suffix command. The key's latest command stays where the replica's own initializations put it, even when that command is set aside: a set-aside command keeps its record and can still be decided, by its leader or by a recovery that reads that record with the dependencies it was pre-accepted with. The next pre-acceptance on the key must depend on it, or two conflicting commands could be decided with neither depending on the other and execute in either order. Recovery is where this binds. Under C2, a command every reporting fast-set member pre-accepted alike (path, dependencies, admission) is adopted as a possible fast decision when the source leader does not report, and an orphan both fast-set followers hold is such a command. A next command pre-accepted with the orphan's own dependencies would be a second candidate on the key with neither in the other's closure, and the rule's order check is against the adopted entries, not between candidates, so it would keep both with no edge (protocol_sim row 4, 3 voters, seed 43). With the key's latest left on the orphan, the next command depends on it at those followers: decided slow with the leader's dependencies, it rules the orphan out, since the member holds it and does not order it before the orphan, and a selection that keeps the orphan keeps it after. The cost is that pre-acceptance: its path chains from the synchronized prefix, its dependencies name the set-aside command, and it is slow on its dependencies, so the fast path resumes with the command after it. Setting aside only shortens the history a head claims, so it keeps the invariant, and a head that names less than the leader's chain is unequal to it: the next acknowledgement is slow, never wrong.
- **A synchronization** of command C, at adoption of C's proposal or at a Sync's installation, sets aside every suffix command pre-accepted before C, and the whole suffix when C is not in it: set aside, installed decided, or not yet appended. A synchronization that arrives before C's append (the log's early synchronizations) is held for that append and applied there: it sets aside the whole suffix as it then stands, every command appended before C whether before or after the synchronization arrived, and C does not enter the suffix. Applied at arrival instead, a command appended between the synchronization and C's own append would chain from C's path while its record does not name C, a head claiming a history its records do not hold (task-d34's F7). A command installed decided applies a synchronization held for it the same way. By the acceptance guard (Section 4.7) a replica adopts a leader's proposals on a key in that leader's order, so a command still pending before C was not ordered before C: its leader orders it after C or never. If C's position is above the log's, the position and digest become C's, and the suffix after C chains through it. A synchronization that does not move the position (an older numbering) takes C out and sets aside the rest of the suffix, which chained through C. A later synchronization of a command set aside is applied as any other, not held for an append that will not come.
- **Positions are ballot-scoped.** A leader numbers its proposals from zero in its ballot. A position is the pair of the ballot whose leader numbered it and that number. Comparing two needs no order on ballots, which is partial across epochs (`Ballot::compare_same_epoch`): a proposal enters the log only in the replica's current ballot, a later activation than any position's. So for the same ballot the numbers are compared, and a proposal of a different ballot is above; a new leader's first proposal is above everything an earlier ballot synchronized, and an epoch change needs nothing more. A Sync's entry carries no position. A Sync's entries carry the numbers of the ballots they were ordered in, which the installing ballot did not give: they never move the position, so after a leader change a replica's head matches the new leader's from the first fresh proposal it adopts. Nothing about a position is persisted. A replica takes a proposal into its log only in the ballot it currently holds, and it holds that ballot durably: a proposal of any other ballot is refused before it reaches the log, and held proposals are dropped when a new ballot is activated. So positions are only ever compared between synchronizations of one ballot applied in one boot, or across the activation that changed the ballot. A log rebuilt at boot starts below every position. A same-ballot proposal delayed past a restart can then move the digest back to an earlier leader path. That proposal's command is not in the rebuilt suffix, so the whole suffix is set aside, and the head is unequal to the leader's until a later proposal is adopted: slow, never wrong. The new leader's anchor (`anchored_path` of the recovered order's tails) is computed from its own table and is not something a follower can reproduce, so a follower does not re-anchor at the Sync.
- **No fast vote before the whole Sync is installed (task-d150).** The invariant speaks of what a leader ordered before a command, and a digest doesn't say which leader. A Sync's entry is taken into the log only once it is installed, so until then the head can still be the anchor that an earlier leader computed, the replica itself perhaps. Where the new leader anchors the same tail, the heads are equal, while an entry waits at the replica for a command that it let go of at a Sync in between. Its acknowledgements then agreed with the leader's, and a command was decided fast on them. If the missing command reached the replica after that, its record followed the fresh commands, and the next selection read a circle through the entry and dropped what was decided. So a replica with an entry of its Sync still to install acknowledges nothing as fast. It pre-accepts, and demotes the record as one that no fast decision counts, as a replica outside the fast set does. This costs slow acknowledgements shortly after a change of leader. The whole-system proof (task-d142) rests on it, and on no more of what a path says than that equal votes have equal ones.
- **A leader's own log** synchronizes each proposal as it makes it: the head is unchanged and the suffix stays empty, so a leader holds no unbounded suffix and a deposed leader carries none into its follower role. A command installed already decided (catch-up) is not appended: its place is in a leader's prefix, which the next synchronization's digest covers. Retiring a command that is still pending sets it aside.
- **Not used:** a bound in time, which is no protocol fact, and the leader's refusal, which a leader out of room does not send. The first synchronization past a command is the earliest point a replica knows the command is not where its own log put it. Nor is demoting the set-aside record. At the set-aside the follower knows its pre-acceptance was no part of any fast decision: a leader that orders the command at all orders it after C, with C or a later command as its dependency on the key, which the follower's record does not name. Demoting the record, as task-d11 demotes an acceptance a Sync does not carry, to a record with no path evidence, which possible-fast selection already skips, would let the next command be fast with its predecessor. It costs a durable row per orphan and is a record change, and the slow acknowledgement it saves is one per orphan, so the slow next command is the cheaper rule.
- **What it costs.** An orphan, a pre-acceptance the leader never orders, makes slow only the acknowledgements its holder sends before it adopts the leader's next proposal, and, when the orphan was still the key's latest command there, the next one, which depends on it, instead of every one until the next election. After a leader change, the commands a replica pre-accepts before it adopts the new leader's first fresh proposal are slow. The marker task-d34 used instead (`reordered_path`, which kept the head off every leader path until the marked command was synchronized, released or retired) is replaced. It also never cleared for a command retired while still pending.

<a id="s4-2"></a>
### 4.2 Quorum policy

Use C2 by default. The exact preferred fast set, including its leader, is immutable within a ballot. A different choice requires a higher ballot and recovery even if leadership stays on the same node.

| Voters | Slow majority | C2 fixed fast set | C1 alternative |
|---:|---:|---:|---:|
| 3 | 2 | 2 | 3 |
| 5 | 3 | 3 | 4 |

An arbitrary fastest majority for each request is not C2. Two independently chosen three-member sets among five can intersect in only one member. Losing a fixed-fast member disables that fast path, not necessarily the slow path; leader failure requires recovery.

Initial placement profiles are one voter in each of three regions or five across three in 2-2-1 placement. These are replica-count arguments, not protection from correlated provider, issuer or network failures. Start with an operator-configured quorum table indexed by configuration/leader. Measurements select it before activation, never independently at each node. Retain historical quorum definitions for recovery; updates never reinterpret an old ballot.

<a id="s4-3"></a>
### 4.3 Request and result flow

```mermaid
sequenceDiagram
    participant U as Native client or local API edge
    participant G as Trusted frontend or authorized Kine
    participant L as Leader
    participant F as Preferred fast followers
    participant R as Other voting replicas
    Note over U,R: Warm authenticated connections
    U->>G: Request with stable invocation identity
    G->>G: Authenticate admission and canonicalize
    par Propagate to leader
        G->>L: Canonical command
    and Propagate to preferred followers
        G->>F: Canonical command
    and Propagate to other voters
        G->>R: Canonical command
    end
    L->>R: Leader proposal, before its batch is durable while EarlyProposal is active
    L->>L: Durably record proposal and compute tentative result
    F->>F: Durably record required proposal state
    L-->>G: Internal tentative result and evidence
    F-->>G: Durable fast acknowledgements
    L->>F: Leader proposal, once durable at three voters and early at five
    alt Complete fast-learning predicate holds
        G->>G: Establish execution and authorization
    else Leader-guided resolution
        F->>F: Adopt allowed order and persist
        R->>R: Adopt allowed order and persist
        F-->>G: Slow acknowledgements as applicable
        R-->>G: Slow acknowledgements as applicable
        G->>G: Establish result using allowed predicate
    end
    G-->>U: Final result at the relevant API edge
```

Kine occupies G rather than sending to a second remote collector. The diagram is not replacement pseudocode: dependency processing and guards remain required. Opening a stream on a warm connection is not another request/accept handshake.

**Who receives an acknowledgement (task-d74).** A voter's fast and slow acknowledgements go to the ballot's leader and to the voter's own frontend, not to every other voter as the reference's do. The leader's own adoption goes to its frontend only. The design check behind this: one follower decision read another voter's acknowledgements, its own learning (`Follower::learn`, `Learner::commit_learned` over the vote sets that peers' acknowledgements filled), and one metric (`missed_fast`, which classifies a follower's slow decisions). The frontend learns from the copies it still receives, the leader from the acknowledgements addressed to it, and recovery reads reports, never votes, so none of them moves. A follower now learns a command only from the leader's commit frontier (task-d09's `Committed`): it commits what it adopted from the current ballot's leader up to the frontier. The leader announces the frontier in the step that moves it, on a peer or storage event, as well as on its re-send timer, which repairs a lost one. What it costs is one message delay: a follower commits a command one leader turn and one hop after the leader does, where it used to learn about when the leader did, and its executed frontier lags the leader's by that. That lag is what a result released at a follower's frontend, task-d10's catch-up, the reports' window and a read served at a follower see. A follower's own fast-path counts read only the proposal and its own vote, so it counts its slow decisions as `missed_missing`; the leader's counts, which the fast-path share is read from, are unchanged. Mixed versions are safe: an acknowledgement still counted by a voter that receives it is the same evidence, and one a voter no longer receives was never one it decided on.

**When the leader's proposal leaves (task-d98).** Without the early send the leader publishes each fresh `Proposal` with `requires: [barrier]`, so it leaves once the proposal batch is durable. A follower adopts it, and its slow acknowledgement leaves once that adoption and every outstanding batch of its own are durable. So a slow-path command pays two syncs in series before it is learned: the leader's, and then a follower's. With it, the proposal leaves as soon as it is batched (`Leader::propose` releases it in the same step), and the leader's sync runs beside the followers'. The argument for the early send (Section 4.8) needs four things: two that still wait for the leader's batch, a rule for which followers get the proposal early, and a replicated feature:
- **The leader reply.** A frontend learns a fast decision from it together with the fast-set followers' fast acknowledgements (`VoteSet::learned`). It is the leader's fast vote, so it stays behind the batch, as Section 5.1's row says.
- **The leader's own learning.** task-d89's gate (`Learner::commit_learned_where`) already holds it until the batch is durable. So the commit frontier the leader announces never covers a command whose proposal is volatile.
- **A fast decision at a follower.**
  - The paragraph above says a follower learns only from the leader's commit frontier, but that isn't quite so. A follower's vote set holds the leader's proposal and its own fast acknowledgement, counted once that acknowledgement is durable.
  - At three voters under C2 the fast set is exactly those two, so a fast-set follower commits a fast decision from its own vote set (`Follower::learn`). Over a proposal that left early, that would be a fast decision counted over a volatile vote.
  - The follower could execute it and answer from its own record (task-d12), while the restarted leader's report denies it. A recovery from the leader and the third voter would then re-propose the command under other dependencies.
  - So the proposal leaves early only to a follower that can't make a fast quorum from it: one for which the proposal and its own acknowledgement fall short of `fast_size`.
    - That's every follower at five voters under C2, and every follower under C1.
    - At three voters under C2 it's the follower outside the fast set. The leader and that follower are a slow quorum, so a slow-path round is still one sync while that follower is up.
    - The fast-set follower gets the proposal once the batch is durable, as now, and so does every re-send and retry of it while the batch is volatile.
  - What it costs: at three voters, a slow-path command whose non-fast-set follower is slow or down falls back to today's two syncs in series.
  - **And a follower counts no other voter's fast acknowledgement** (`FollowerRejection::PeerFastAck`). Since task-d74 only an older build sends one to a follower. Counted with an early proposal, it would complete a fast quorum at the follower that got the proposal early, whatever that follower's own build. Apart from the three-voter fast-set follower, whose proposal waits for the leader's batch (above) and which counts it with its own acknowledgement, a follower takes fast decisions from the leader's commit frontier, as task-d74 already has it learn its slow ones. So condition 2 rests on the receiving follower's build alone, and not on what the other voters run.
  - The other way to hold this is to have every follower learn with the slow predicate only (`LearningMode::SlowOnly`) and take fast decisions from the frontier. It wasn't taken, for three reasons:
    - it changes how every follower learns;
    - it adds a leader turn and a hop to a three-voter fast-set follower's fast decisions, which a read served there would see;
    - the mode must follow the role. `coordd` sets it at boot, while `Leader::from_recovered` and `Follower::from_recovered` carry the learner across an election and a step-down. So a deposed leader would keep `Full` over its successor's early proposals, and a follower that won would lead without fast learning.
- **A replicated feature.** Section 4.8's condition 2 rests on the build of every follower that gets the proposal early.
  - A follower built before this change counts the fast acknowledgements other voters send it, and a build from before task-d74 sends them to every voter. With the proposal, those make a fast quorum at the follower that counts them.
    - At three voters, the fast-set follower's acknowledgement does it at the follower outside the fast set.
    - At five voters, two fast-set followers' acknowledgements do it.
  - A follower of this build drops them (above). So the early send is safe toward a follower whose store holds the activation, since `admit` then refuses any build without it, whatever the other voters run. That is task-d99's window rule.
  - So a leader sends early only while a task-60 feature (`coord_consensus::feature`), `EarlyProposal`, is active. Activating it needs every configured voter to support it (Sections 11.7 and 13). Until then, the leader keeps the barrier on every proposal.
  - `coordd` reads the active set from its store at start (`admit`) and sets the leader's flag from it, through every election. Nothing in a running domain records support or activates a feature yet: that is task-d99, and until it lands the early send is off everywhere.
  - task-d74's "mixed versions are safe" doesn't carry over. That change took evidence away; this one weakens what a message means.

What a follower does with the proposal is unchanged: it adopts it, and its slow acknowledgement still leaves once durable. What moves is when the followers' syncs start. A slow-path command then waits for the slower of the leader's sync and the first slow quorum's, plus the hops: one sync where it was two in series. At the runner's 2.28 ms an append (task-d84), that is about 2.3 ms off every slow-path round, at p50 and at p99. The fast path already waits for one sync and doesn't change. This is etcd's order too: its leader sends before it saves (`server/etcdserver/raft.go`, after the Raft thesis's §10.2.1), and its followers save before they answer. The diagram above shows the early copy.

**Answering on the release, and a leader relay while rounds are slow-only (task-d100).** The collector sends every write to every voter (the diagram's three branches, `Collector::submit_since`), so that a fast-set follower can pre-accept it without waiting for the leader, and every voter sends its acknowledgements to the leader and to the collector's frontend (task-d74). A collector's frontend so receives the leader reply, each fast-set follower's fast acknowledgement, a slow acknowledgement from every voter and the release, each its own frame: about 11 api frames a command at 30 callers, and about 13 datagrams with the transport's own. The collector answers once it holds both its own count of those votes and the leader's release (`Collector::try_release`). task-d100 takes that traffic away in two steps, built in this order, the second sized on the runner after the first (#202 review):
- **Step A, for every command:** the collector answers on the leader's final release alone, and the voters stop sending the leader reply and their acknowledgements to the frontend. It needs no switch, adds no hop, doesn't touch the path log, and doesn't depend on the fast share.
- **Step B, while rounds are slow-only:** the collector sends the submission to the ballot's leader alone, and the leader's proposal carries the payload to the followers. No follower then runs a submission's admission (`Follower::on_request`) for a command whose order it will only adopt from the leader. Step B is built as part of task-d102's batched round (below), not alone, under its feature.

The section below is the design step; the code step is task-d100's entry in the plan.

**Step A: the collector answers on the release alone.**

**A1. What the collector's own count protects that the leader's release doesn't.** Nothing in the argument depends on how the submission reached the voters, so it holds for every command:
- **The release already follows learning.** The leader releases a command's result only once it has learned the command and every predecessor (task-29's gate), and with task-d90 once it has executed it in memory. Since task-d74 every voter sends its acknowledgements to the leader, so the leader evaluates the same predicate the collector would, over a superset of the same messages, and under task-d89's gate only once its own proposal batch is durable. Under crash faults the collector's evaluation is a second copy of a decision the leader has already made.
- **A deposed leader releases only decisions.** A leader at ballot b superseded at b′ can still release a command it learned at b. A decision is a decision at every later ballot, recovery selects it with its dependencies (Section 4.9), and execution is a function of the decided order (Section 4.5, task-d90's part 3), so the result is the one any later leader computes. That is the argument the release already rests on when the releasing voter crashes, and it doesn't need the collector's count.
- **The count makes no answer faster.** `try_release` waits for the release as well as for `VoteSet::learned`, and collector-side early completion (task-d64) is design-only. A future task-d64 would need evidence at the collector again, and brings back what it needs behind its own design.
- **What the count does guard, and how step A keeps it:**
  - **A speculative release.** `ReleasedResult` carries a `speculative` flag, and a speculative result is final only together with learning. `coordd` drives no speculation (task-d50), but the rule is stated for the type: a collector answers on the release alone only when it has `speculative: false`, and holds a speculative one as it holds one today.
  - **The release's identity.** The collector already checks that a release comes from its ballot's leader, at its epoch and ballot, and agrees with any earlier release of the command (`check_release`). Those checks stay.
  - **The admission (#202 review).** `Collector::on_evidence` counts every vote under the admission digest this frontend submitted: the leader reply under the collector's own, and every acknowledgement compared with what is already counted (`VoteSet::add`). So the count never learns a command under other admission facts. A command's identity is its retry key, which a retry keeps and a credential rotation doesn't change (`PayloadRecordV1::admission_digest`), so one identity can be submitted under two admissions: a retry through another collector, or one after a rotation. The release carries no admission today (`EstablishedRecord` holds the command, epoch, ballot, position, result digest, revision and fast-path flag).
    - Step A adds it. The release envelope carries the admission digest of the payload the leader decided (its table record's `payload`, which its own votes already carry), beside the epoch and ballot and outside the result's bytes. The collector answers on a release only when that digest equals the one it submitted under (its entry's `admission`).
    - A release under other facts is held, as a release without learning is held today, and the entry ends the way it ends today: settled from this node's record against the held release (`settle_from_record`), which answers by identity as a retry before submission is answered, or by a voter's `OtherFacts` refusal (task-d22). So step A keeps today's comparison and changes no answer a caller gets.
  - **The record's corroboration (#202 review).** When the release is lost, `settle_from_record` takes the collector's own learning as corroboration of this node's record (the `(None, true) => "votes"` branch, task-c02), and `half_established` lists those entries. Under step A a marked entry never learns, so it never reaches that branch. The branch stays for unmarked commands, which still learn and can still lose their release while the two kinds mix, and goes only once no supported build leaves a command unmarked (Codex review on #202). A marked entry whose release is lost ends by one of three paths, by where the leader is:
    - **Still leading, with the command in its table:** the collector's re-sent submission (`due_solicits`) reaches it as an exact duplicate, and its evidence repair (`repair_evidence`, task-c02) publishes the release again instead of its reply. A follower has nothing to repair any more.
      - **When it is asked (#204 review).** A marked entry holding neither half of a release is submitted again to its ballot's leader alone, once, at one offer ceiling (`SOLICIT_LEADER_AFTER_MILLIS`, 1 s). So a release lost while the leader keeps leading is answered at about 1 s. The all-voter solicit at `SOLICIT_AFTER_MILLIS` (5 s) stays as it is, and the early one doesn't count toward settling from the record, so a collector whose view of the leader is stale ends as it would without it. Sending it once bounds what it costs under overload to one frame an entry.
      - **What the repair re-publishes (#202 review).** Today the repair re-sends frames the leader's `EvidenceStore` kept (`replay.rs`), at most two acknowledgements a command. The release is not one of them: it leaves the machine as `Effect::Released`, so nothing in the machine can send it again. So the daemon rebuilds it: the response, position, revision and result digest from the leader's retry record (`RetryRecordV1`), and the admission digest from its table record. That keeps the store's memory independent of response sizes.
      - **A duplicate that reaches the leader before its projection holds the record** waits for the projection through the command's position, as a retry there does (Section 4.5).
      - **A duplicate that arrives before the release exists** finds nothing to re-publish, though the release is still coming. It waits for the release, as the original submission does; it is never answered with a refusal the collector acts on.
    - **Still leading, past what its table remembers:** it refuses the duplicate as `Forgotten`, which marks the entry for the record (`from_record`, task-d22).
    - **Replaced:** `Collector::reconfigure` marks every entry it voids for the record (task-d22).

    `half_established` then lists the entries marked for the record, those holding a release they can't answer on (speculative, or under other facts), and, as today, unmarked entries that learned and hold no release.
  - **A leader that is wrong.** That is outside the fault model, and the collector's count is no defense against it anyway: the leader also chooses the order the votes are counted over. What compares a leader's result with a voter's execution today is narrower than every command at every voter (#202 and #203 reviews):
    - `LateReleaseAgainstAnswer` (task-d12): a late release, against an answer this collector already gave from its own record;
    - `HeldReleaseAgainstRecord` (task-d06): a held release, against this node's record, for a half-held entry; it stops the node;
    - catch-up's comparison with the donor, for the commands it pulls (task-d08);
    - the forgetting floor's root every 4,096 positions (task-d27), where a voter whose root differs isn't counted with the majority, and nothing stops on it;
    - and in the simulator, the oracle, which compares every released `ResponseV1` byte for byte with what the voters execute after healing.

    All stay, and task-d100's acceptance runs the oracle over both steps. Neither step changes what they cover.
  - **The fast-path label.** `EstablishedResult.fast_path` is the leader's, as it is today, and the collector's trace takes it from there.

**A2. What changes on the wire.**
- **The mark.** A submission is marked as answered on the release by its version (`Submit` version 2, the payload unchanged), and a voter marks the command as its machine derives it from that submission (#204 review). The proposal does not carry the mark under step A: a follower that learned a marked command from the leader's proposal alone sends today's evidence. The collector adds it to the entry's votes as for any entry, and an entry that learns that way is released by the usual rule, its learning together with the leader's release. That is the rarer schedule while the collector fans out to every voter; #204's pair reports how many acknowledgements still reach a frontend for marked commands.
- **What a marked command is sent.** The leader sends no `LeaderReply` for it, and every voter that holds the mark sends its fast and slow acknowledgements to the leader only, which drops task-d74's second destination. The final release (`ReleasedResult`) is the only frame back, sent as today to the origin the leader learned from the submission (`origins.remember`). Its speculative release is not sent: the collector can't answer on it, and the final release goes out either way (#204 review).
- **Per command, not per domain.** The collector marks a command while its node reads the feature below active, so marked and unmarked commands mix during activation and no collector waits for evidence nobody sends: an unmarked command gets today's evidence, a marked one its release with the admission.
- **The frontend's hold.** Evidence that reaches a frontend before the submission told it which collector asked is held (`parked.rs`). A marked command's release follows its submission at the leader, so nothing of it is held. The hold stays for unmarked commands and goes once no supported build leaves a command unmarked.

**A3. A replicated feature.** A collector that answers on the release alone needs the admission in the release, and a voter that stops sending evidence needs every collector it answers to know that. So step A is a task-60 feature, `AnswerOnRelease`, activated through task-d99's path, and a collector marks commands only while its node reads it active. Activation needs every configured voter's support, so a store that holds it implies that every voter runs a build that reads the mark and puts the admission in its releases. The feature gates a wire form and a routing, not an argument about votes.

**A4. What it moves** (#202 review). Of the about 9.7 api frames a command the two steps remove, step A removes about 6.4: the slow acknowledgements 4.0, the fast ones 1.6 and the leader reply 0.77 (the counts on #185). That is about two thirds of the 13 datagrams.
- **In the servers:** about −0.26 ms a command, at about 30 µs a datagram in the voters' threads.
  - **At the runner's own datagram rate, about twice that** (#185 review). The runner's tmpfs and disk jobs put the tokio threads at 53 to 64 µs of CPU a datagram sent, against the 30 µs used here: about −0.46 to −0.55 ms a command, −0.34 to −0.51 an operation, and B's datagram part doubles with it. Load is confounded with the datagram count on those runs, so step A's local pair, which removes about nine datagrams a command at a fixed load, reads which holds.
- **In the kernel:** up to about −0.28 ms a command, at up to about 32 µs a datagram.
- **Per operation:** times the runner's commands an operation at the register row's mix, 0.74 at 30 callers and 0.93 at 120 (the local mix's 0.5 has half reads): about −0.19 to −0.24 ms an operation in the servers.
- **Latency:** none. The collector already waited for the release.

**Step B: the leader relay while rounds are slow-only.** Built on step A, and its feature is activated only after A's, so every relayed command is also marked and answered on the release alone.

- **Why the hop to the leader costs a slow round nothing.** Section 4.6 rules out a sequential hop to the leader before the fan-out. On a slow round the followers act on the leader's proposal, not on the submission, so the path is collector, leader, followers, leader, collector whether or not the followers also had the submission first. Their direct copy only brought the payload ahead of the order, and the relay brings it with the order. The hop costs something only to a command that would have been fast, which is what the switch below weighs.
- **What the relay changes on the wire.** A relayed `Submit` is marked as relayed and goes to the leader only, as a read already does (task-d50, `Dispatcher::send_read`). The leader proposes it as today. Its `Proposal` to each follower carries the payload record beside the vote it already carries (`FastAck` holds the command's identity and admission digest, not the payload), and step A's mark, since a follower hears of a relayed command from the proposal alone (#204 review). A follower that adopts a relayed command sends its slow acknowledgement to the leader only, as under step A.
- **What a follower does with a relayed proposal.**
  - **It checks the payload** as it checks a `PayloadResponse` (#202 review): the payload's identity must be the proposal's command, and its admission digest the proposal's vote's (`FastAck.admission`). A payload that fails either is dropped, and the follower fetches the payload as it does today for a proposal that outran its submission. The release's admission (step A) is then the one every adopter adopted under.
  - **It adopts in one batch.** It initializes the command from the payload and adopts the leader's order in one batch: the payload row, the dependency rows and the ACCEPT row. It does not pre-accept the command, so it sends no fast acknowledgement for it, and writes one protocol transition where a pre-accepted command writes two. Its slow acknowledgement leaves once that batch is durable, so the vote rests on a payload row durable at the voter, which Section 4.5's point 4 requires.
  - **The payload is no vote.** It is the submission the collector would have sent the follower, arriving with the leader's order, as a payload transfer already arrives after a proposal (`PayloadResponse`). So the proposal's early send keeps task-d98's rule unchanged (Section 4.8's conditions): the payload adds nothing a follower counts.
- **The follower's path log.** A relayed command never enters a follower's suffix, since it is never pre-accepted there. Its adoption is a synchronization of a command not in the suffix, which sets the whole pending suffix aside, and moves the position and digest to the relayed command's when it is above them (Section 4.1). The next command a follower pre-accepts on the key chains from there, so its head can equal the leader's again. What it costs is that the commands pending at that follower on the same key when a relayed command is adopted go slow: slow, never wrong. Interleaving relayed and fanned-out commands on one key therefore lowers the fanned-out commands' fast share, which the switch below has to allow for.

**B1. How the switch follows the fast share.** Which way a command goes is the collector's choice, per command, and changes no protocol state: a relayed command is, to every voter, a command whose submission to the followers was lost and whose payload arrived with the leader's proposal. The protocol already admits that schedule, so relayed and fanned-out commands can mix in one ballot. What the choice follows is the leader's advice, not each collector's own reading:
- **The reading has to be domain-wide.** A relayed command lowers the fast share of fanned-out commands pending on its key at a follower (the path log, above), whichever collector relayed it. So a collector that measured its own fanned-out commands while others relay would read a share the others' relays lowered, and stay relayed when fanning out would pay (Codex review on #202). A per-collector probe can't avoid that; a probe every collector takes at once can.
- **The leader reads it and advises.** The leader already counts every command's fast and slow decision (task-d62's `missed_fast`, which the fast share is read from). Each release it sends carries one advice bit, relay or fan out, and a collector follows the advice of the latest release it took from its ballot's leader. A new leader starts by advising fan-out. The advice is a hint: a collector that ignores it, or acts on a stale one, is still safe, only slower or costlier.
- **The leader advises relay** while the fast share of fanned-out commands in its window is below a threshold, and fan-out while it is above, with hysteresis.
- **It probes while advising relay:** at an interval it advises fan-out for a short stretch, and only commands decided inside the stretch count toward the reading. Every collector fans out together then, so the stretch's share isn't lowered by relays on the same keys, apart from two tails the stretch's first part absorbs: the relayed commands still pending at its start, and the advice's own lag. Advice reaches a collector only with its next release, so a stretch starts one completion late at each collector, and later at a slow one (#202 review).
- **The threshold, the hysteresis, the probe's interval and its length are settings chosen from a pair.** The trade is the relay's CPU saving, which every command gets, against the fast path's latency, which only a fast command gets: with task-d98's early send a slow round costs about one hop more than a fast one, and the disk's syncs are in parallel either way.
- **The advice bit rides the release envelope,** next to the epoch, ballot, admission and fast-path flag, which the collector shows and does not compare as part of the result (task-d90's point 1). It is not part of the result's bytes.
- A collector with no voter beside it doesn't follow ballot changes (`Frontend::follow`), so it can't know the leader to relay to, and keeps fanning out.

**B2. What a collector does when the leader changes with its submission out.** The collector follows the ballot, and `Collector::reconfigure` resets each pending entry as it does today. A relayed entry is then sent again to the new ballot's leader only, and the collector may settle it from its own voter's durable record, as today (`from_record`, task-d12). By where the command had got to:
- **The old leader never proposed it.** The new leader receives the submission and proposes it fresh.
- **It was proposed and adopted by fewer than a slow quorum.** Nothing was decided. Recovery re-proposes it or a Sync releases it (Section 4.8). Every follower that adopted it holds its payload, from the proposal, so a re-proposal has a supplier. The re-sent submission reaches the new leader as a duplicate or as a fresh one, and the identity binding makes either one command.
- **It was decided.** Recovery selects it (Section 4.9), and the new leader executes it. The new leader has to know where to send the release: today a re-proposal publishes no `LeaderReply` and the release follows the command's origin, which a leader learns from a submission (`origins.remember`). So a duplicate relayed submission records its origin at the leader, and a command the leader has already executed is released to it at once, as step A's evidence repair does. Otherwise the collector settles from its record.
- **The leader it sent to is not leading.** Today a voter that isn't leading drops a submission without a word (`Rejection::NotLeading`). For a relayed one it answers with a refusal naming that, so the collector re-routes at once rather than at a timeout.
- **No release within a bound.** The collector falls back to today's fan-out: it sends the submission to every voter (`due_solicits`), as a leader read falls back to an ordered submission (`READ_FALLBACK_MILLIS`). The bound is a setting, short against the solicit's 5 s.
- **Which rule completes it after the fallback (#202 review).** The release alone, as for every marked command under step A. The leader sent no reply for the command and its adopters sent their acknowledgements to the leader only, so a collector that went back to its own count would wait for evidence nobody sends. Step A is why the fallback needs no argument of its own.

**B3. A replicated feature.** The relay changes what a proposal carries, what a release carries (the advice bit) and what a relayed submission asks of the leader and the followers, so every voter has to run a build that knows both before any collector relays. It is a task-60 feature, `BatchedRound` (`batched-round`, with task-d102's proposal frames), activated through task-d99's path after `AnswerOnRelease`, and a collector relays only while its node reads both active. Until then the collector fans out as under step A. Unlike task-d98's feature it weakens no voter's counting, so it gates a wire form and a routing, not an argument about votes: a voter of an older build could not decode the proposal's new form.

**B4. What it moves,** by the runner's figures (#202 review), on top of step A:
- **In the servers, a command:**
  - the remaining third of the datagrams, about −0.13 ms: the three submissions to followers among them;
  - the followers' `on_request`, about −0.12 to −0.16 ms: 22 to 28 µs a command locally at 120 and 30 callers (task-d72's profile), 31 to 39 µs at the runner's 1.4×, at four followers. Part of it moves into the adoption, which now initializes the command;
  - one protocol row a command instead of two at each follower (`ProtocolV1`, from the row count on #185), and as many fewer journal protocol records: about −0.03 ms over four followers at about 6 µs a row a voter.
- **Per operation:** about −0.21 to −0.30 ms at the runner's 0.74 to 0.93 commands an operation. Steps A and B together come to about −0.40 to −0.54 ms an operation in the servers, at most, before what moves into the adoption.
- **In the kernel:** up to about −0.14 ms a command from the datagrams.
- **Added:** each proposal carries the payload, about 600 bytes in the local mix, to four followers. It rides the proposal's datagram where the two fit, which the code step reads off. The leader's threads are the serial ones at high load, so the pair reads the leader's tokio CPU a command as well as the total.
- **task-d84's sync budget, its parts 2 and 3 (on #185), serve fanned-out rounds only.** A relayed adoption writes the payload, dependency and ACCEPT rows in one batch, which is part 2 for every relayed command, and part 3 (the vote and the adoption in one group) doesn't arise. So their size is read at the fan-out share the switch leaves, on the `service` row, not on register.
- **Latency:** a relayed command is slow by construction. That is about one hop more than the fast path where the fast path would have been taken, and nothing where it wouldn't.

**A contended round is a batch (task-d102).** Step A takes the evidence off the collector's plane, and step B takes the fan-out off a slow round. Both still count per command: every command a slow round orders is still its own proposal frame to each follower, its own slow acknowledgement from each, its own journal group at a follower and its own release frame. At 120 callers on step A's base a command costs about 16.8 datagrams over both planes, and a journal group holds about 4.9 commands (#185 review). The CPU a command costs doesn't fall as load rises, which is what a batched path would show. task-d102 makes the contended path one shape, a batch, with every per-command message folded into one a turn. This is the design step for one domain; the code steps are task-d102's entry in the plan. It folds in task-d100's step B, task-d84's parts 2 and 3, task-d86's leader half, task-d101's option 1 (task-d86's follower half) and task-d61's and task-d96's frame candidates: each was a part of this shape, sized alone.

**What a turn is, and where a frame is cut** (#205 review).
- **Today a pass of the domain loop takes one transport event** and sends what it produced (`Domain::run` → `carry` → `send_turn`). With `EarlyProposal`, each remote submission's proposal leaves in the pass that ordered it. So a frame cut at a pass would carry one proposal, and the batch would be one command.
- **A turn here is the loop's work between two lowered groups.** The leader queues the proposals it orders for each follower, and the releases for each collector. It cuts the frames where the loop already lowers a journal group: when no event is ready (`owes_flush`, task-d47), or when a frame reaches the transport's bound.
- **No timer cuts a frame.** A leader with one caller gets no event between two flushes, so it sends a frame of one at once and waits for nothing. Under load, a frame holds what arrived while the loop was busy, as a journal group does.
- **It is the cut the leader's own rows already have.** The leader's turn writes its proposals' rows as one batch at the same point (task-d89), so a frame carries what one leader group made.
- **A follower's acknowledgement frame is cut where its adoption batch becomes durable** (below), and holds every position that batch covered.
- **The step's reading reports the batch at each hop:** proposals a frame, positions an acknowledgement frame, and releases a release frame. With them, it reports the events the leader's loop takes between two flushes, which bounds all three. Today each batch is one by construction. This is what decides whether the counts below can be met.

**The shape, at each hop of a slow round:**
1. **One proposal frame a follower a turn, with payloads.** The leader's turn orders every submission it took. It sends each follower one frame carrying every proposal of the turn in sequence-number order, each with its vote (`FastAck`, as today) and, for a relayed command, its payload record (step B). The frame also carries the leader's commit frontier (`Committed`, task-d09). A turn that orders nothing for a follower still sends that follower the frontier on its own, as today, so a follower's learning never waits for new work. A frame is split only at the transport's frame bound. A follower checks each payload as step B checks one: its identity is the proposal's command and its admission digest the vote's.
2. **One journal group a voter for that frame.** A follower adopts every proposal of the frame in one batch: the payload, dependency and ACCEPT rows of each, as step B adopts one. The leader's turn already writes its proposals' rows in one batch (task-d89).
3. **One acknowledgement through a position, not one a command.** Once the batch is durable, the follower sends the leader one frame saying which positions of the ballot it has adopted, durably (below).
4. **One execution group a turn,** as task-d47 lowers a turn's executions, and merged into the turn's acceptance group where task-d84's reading says the merge pays.
5. **A projection commit on a cadence,** task-d86's at the leader and task-d101's option 1 at each follower: commits merge up to a bound of records and time, and what reads the projection asks for the next commit.
6. **One release frame a collector a turn.** The leader groups the turn's releases by the origin each command named (`origins.remember`) and sends each collector one frame of them, each entry the `ReleaseV2` step A defines. The collector checks each entry as it checks one release today (`check_release`, the admission, the speculative flag). The entries are independent: one that `check_release` holds or refuses doesn't hold or refuse the others, and each is answered as if it had come alone. The advice bit (step B's B1) rides the frame once, not every entry.

Nothing here touches the fast path. A fanned-out command a fast-set follower pre-accepts still sends its fast acknowledgement on its own, since each carries its own dependencies and paths. The batch is the slow path's shape, and with step B's switch a slow-only round is relayed.

**The acknowledgement through a position.**
- **What it says.** `AdoptedThrough { ballot, ranges }`: the positions of the ballot (Section 4.1: the ballot whose leader numbered the proposal, and its number) whose proposals this voter has adopted and holds durably, as a short list of closed ranges of sequence numbers, lowest first. In steady state that's one range from the ballot's first position the voter hasn't reported, so it is cumulative, like Raft's `matchIndex`. A gap left by a proposal the voter doesn't hold yet (its payload is being fetched, a dependency isn't initialized, the frame was lost) splits the range, as a QUIC ACK frame's ranges do, so a hole doesn't hold back the positions after it. The list is bounded. A voter with more holes than the bound sends the lowest ranges and, for adoptions above them, today's per-command `SlowAck`.
- **What the leader does with it.** For each position in the ranges it doesn't already count from that voter, it looks up its own proposal at that position and counts a `SlowAck { replica, ballot, command, admission }` for it, with the command and admission of that proposal. Everything after that is today's rule: `VoteSet::add`, the slow quorum of `slow_size` durable adoptions at b (task-d19), the leader's own adoption once its acceptance row is durable. Per voter the leader keeps the highest contiguous position it has counted (it keeps `adopted_through` already, task-d59) and the few ranges above it.
- **Why it is the same evidence.** The argument is that a range covering position s at ballot b claims exactly what a `SlowAck` for the proposal at s claims:
  - **A position names at most one proposal for the life of a ballot.** Only b's leader numbers proposals at b, its numbering only rises, and a leader that restarts never leads its old ballot again (Section 4.8's conditions 3 and 4, with the genesis exception closed by condition 4's durable batch). So no two proposals of b share a position, and the leader's proposal at (b, s) and the follower's adoption at (b, s) name the same command, dependencies and admission. That names more than a `SlowAck` does, which names the command and admission but no order.
  - **A covered position counts only for the proposal the leader holds at it now.** The leader can replace a proposal of a command it already proposed (`put_proposal` takes the new one at a higher position, through `repropose` after a Sync's installation). The old position then holds nothing, and the old proposal's dependencies may differ from the new one's. So a range covering a position counts for the proposal held at that position when the range arrives, and counts nothing if that proposal was replaced or swept since. A voter's adoption of the replacing proposal is counted only when a range covers the new position.
  - **Whether a replacement within one ballot happens is not settled by reading the code.** `propose` refuses a command already proposed (`Duplicate`). `repropose` replaces one, from `repropose_entries` at a Sync's installation, and reading its callers doesn't show whether the command can already be proposed at that ballot. So the code step adds a debug assertion in `put_proposal` that a replacement never happens within one ballot, and the simulator runs it in every row. The rule above holds either way. If the assertion never fires, the replacement case is unreachable. If it fires, the rule is what keeps the range sound.
  - **The same case is open for `SlowAck` today.** A `SlowAck` names the command and admission, not the position. So a late `SlowAck` for a replaced proposal, under the same admission, would count toward the replacing proposal. It is reachable only if a replacement within a ballot is, which the assertion settles. The range closes it for every position it covers.
  - **Adopting a proposal is agreeing to its admission.** A follower adopts the leader's proposal only under the proposal's admission digest. One holding the command under other facts below PRE-ACCEPT holds the proposal, fetches the leader's payload and rebinds to it before adopting (`awaits_rebind`, task-d09); past PRE-ACCEPT it refuses the proposal. Either way the position stays out of its ranges until it has adopted under the proposal's admission, so the leader never counts it sooner. So counting the proposal's own admission for a covered position is what the follower's `SlowAck` would have said.
  - **It leaves at the same moment.** A range covers a position only once the adoption at it and every outstanding batch of the voter's own are durable, which is when that adoption's `SlowAck` leaves today (Section 4.8's outbox; task-d90's point 4, so a vote rests on a payload row durable at the voter).
  - **Only adoptions are counted.** A range counts toward the slow quorum and never toward a fast one, as a `SlowAck` does (task-d19).
  - **Recovery doesn't read votes.** It reads each voter's report of its durable rows (Section 4.9). The form a vote travelled in reaches no report, no selection rule and no row, so recovery is unchanged.
- **What it can't cover.** An adoption restored from the rows after a restart has no sequence number (the row names no ballot, task-d09). It is acknowledged as today, by a `SlowAck`, until the follower adopts the proposal again through `ProposalRequest` and the range covers it. An adoption from a Sync has no position at the installing ballot and isn't a slow acknowledgement at all.
- **What it is not.** It doesn't commit anything at the follower, which still learns from the leader's frontier (task-d09). It doesn't let a follower acknowledge a proposal it hasn't adopted, or the leader count one it didn't propose: a position past the leader's numbering is dropped as a `SlowAck` for an unknown command is today.
- **It is a protocol change** to what a vote's frame says, so it needs its argument reviewed (this paragraph), the simulator over it, and a replicated feature (below).

**What it moves, in counts.** At five voters, with k commands a frame and a collector's c commands a release frame, a relayed command's data frames are about 1 (its submission) + 4/k (proposals) + 4/k (acknowledgements) + 1/c (its release), with the commit frontier riding the proposals. That's about 1.8 at k = 10 and c = 2 against today's about 10, before the transport's ACK-only datagrams, which follow the data datagrams at task-d70's frequency. The submission's 1 is then the largest term. Folding a collector's submissions into one frame a turn, at s commands a frame, makes it 1/s. That is the shape the parity target below needs. Groups at a voter hold what a turn ordered, so a group grows with the load where today it holds a few commands. CPU a command then falls with load, since the per-frame and per-group costs (task-d61, task-d72's profile: QUIC's per-packet work, a redb commit) are paid once a turn.

**Its acceptance is amortization, in counts,** on the register row at five voters, read on the same counters as #185's (the cost model of datagrams and CPU a command by role is in #185's review record):
- **Datagrams, two targets** (#205 review), with ACK-only datagrams counted on their own line beside the data datagrams:
  - **The first milestone,** task-d72's 2.0× budget: at 120 callers, at most 5 datagrams a command over both planes (about 16.8 on step A's base). That is about 0.24 to 0.30 ms an operation.
  - **The goal,** parity with etcd at about 0.15 ms an operation: at most 3 datagrams a command at 120 callers. Its shape includes one submission frame a collector a turn.
- at least 10 commands a journal group at every voter (about 4.9);
- the servers' CPU a command at 120 callers at most half of its value at 30.

A miss is read before the next part is built: which hop's batch is small, and why.

**What it doesn't batch:** a collector's submissions to the leader. Each stays its own frame. If the datagram count misses with every hop above batched, one submission frame a collector a turn is the next lever, sized from that reading.

**Replicated features.** Two, activated through task-d99's path after `AnswerOnRelease`, so every batched command is marked:
- **`BatchedRound`** covers the wire forms: the proposal frame with payloads (step B's relay, which is built here and not alone, so step B's `LeaderRelay` is not added), the release frame and the advice bit. It gates a wire form and a routing, as step B's would have.
- **`AckRanges`** covers the acknowledgement through a position. It is a separate feature because it is the part that changes what a vote's frame claims, and it is reviewed and simulated on its own: a domain can run the batched frames with today's per-command `SlowAck`s, and the pair reads each part.

**Across domains.** This is written for one domain. The batch extends across domains with the domain as a field: a node hosting several domains with the same peers would send one proposal frame a peer a turn across them, its entries tagged by domain id; write one journal group across them where their journals share a device; and acknowledge positions per (domain, ballot), since each domain's ballots and numbering are its own and nothing in the argument above crosses a domain. A turn's release frame to a collector would carry several domains' releases the same way. None of that is built here: a domain's frames, groups and acknowledgements stay its own until a node hosts domains with the same peers and a reading says the per-domain batches are small.

Evidence binds cluster, domain, configuration epoch, ballot, command and relevant order information. Never count an identity twice, including when frontend and voter are colocated. Messages on different streams/connections can arrive independently; stream IDs or arrival order do not establish semantic order. Keep bounded dependency queues and fetch missing prerequisites without blocking socket processing.

A QUIC ACK confirms transport receipt only, not protocol acceptance, durable storage, permission, learning or authorization to reply.

<a id="s4-4"></a>
### 4.4 Command identity and malicious clients

External clients do not supply executable peer messages or trusted dependency metadata. The collector validates limits and canonicalizes the request.

```text
retry_key  = (cluster_id, domain_id, session_id, client_instance_id, request_sequence)
command_id = H(protocol_domain, retry_key, canonical_operation)
```

Canonical operations include domain, tenant, operation type, keys, values, comparisons and semantic flags. Tokens, connection IDs, stream IDs, framing and negotiated transport representation are excluded. Freeze a versioned logical schema and normalize unordered collections before postcard encoding. Postcard alone does not supply application canonicalization or schema evolution.

Allocate nondeterministic IDs/input once at the trusted boundary or derive them from the stable identity. Replicas and retries must reproduce lease IDs, session outcomes and response values; replay never generates new randomness. Different payloads under one retry key produce different command hashes, but the state machine accepts at most the first and rejects mismatches with `RequestIdentityConflict`. Collision resistance is an explicit assumption.

Membership epoch is an evidence/envelope context, not a reason to change the logical request hash on retry. Preserve request identity across endpoint, token, ballot and configuration changes.

<a id="s4-5"></a>
### 4.5 Speculation and side effects

Tentative execution uses a copy-on-write overlay over committed state and may calculate responses, candidate revisions and authorization. It cannot publish events, sign usable sessions, issue node credentials, invoke external services or modify committed materialization. Discard superseded overlays. Established outcomes must be reproducible from recovered durable history.

`coordd` does not drive speculation (task-d50). A speculative release still waits until the command and its whole prefix are learned. It would save only the execution after learning, not the journal sync or the round trips before it. Reads take the leader read barrier instead (Section 6.3).

Large speculative results may use the ordinary finalized-execution path; label its latency. An established speculative response can precede materialization only when the complete learning predicate determines command, predecessor order, authorization and exact result durably. No extra volatile COMMIT broadcast is assumed to have reached a quorum.

**When a result is released (task-d63).** A command's result is released once three things hold:
- the leader has learned the command and every predecessor (task-29's gate, unchanged);
- its application outcome is journal-durable;
- the frontend's output gate authorizes it.

It does not wait for the projection to commit the group. The other effects keep their point:
- a watch event, a session or credential signature and any external call wait for the projection's commit (Section 17.4);
- an `Established` vote and a send that waits on durability wait for what they wait for today.

The argument:

- **Durability.** A group's journal record carries the exact result (Section 17.3.2).
  - Under the replay profile a released result already rests on the journal alone: the commit that releases it today is a working commit, which a crash loses and the attach replays (Section 17.3.4).
  - Under the strict profile the commit is durable, but nothing reported depends on that: a commit a crash tears is re-lowered from the journal before the domain serves.

  So under both profiles the journal is the record of every released result, and the projection's commit adds nothing to its durability.
- **Order.** Nothing is released before the command and its predecessors are learned, so the result is the one every replica, and every later leader, computes from the same history. Recovery puts every learned command ahead of a new ballot's first proposal.
- **Reads.** Section 6.3's proof needs only that W was learned and proposed before its response completed. It does not use when the response left.
  - A barrier read waits for its leader's projection through the position the leader had executed. W is executed before its result is planned, so a read after W's response waits for W's materialization; it does not return older state.
  - An ordered read is planned over the in-flight groups.
  - A follower serves no current read.
- **What the projection's commit still gives** is the state's visibility to the node's own local reads. Those are where a released, unmaterialized result can be asked for again, and each waits rather than answering older or `Unknown`:
  - a retry or a resolve that reaches the node that released the command, and finds no record there, waits for the projection through the command's execution position;
  - a watch from a revision past the node's materialized one asks for a future revision there, which is a defined error or a bounded wait (Section 6.3).

  At any other node these are as they are today for a node whose projection lags.

The release point is the group's `JournalDurable` as the store reports it. With the journal worker (task-d54) that is the append taken back, not merely handed off. A group definitely not journaled stops the node with its results unreleased, as now. A crash between a release and the projection's commit loses nothing released: under the replay profile the attach replays the group before the domain serves, under the strict profile start-up re-lowers it, and the result is a decision the domain made, which every other voter applies too, so no node released state it will not hold.

What it can buy: in task-d62's run (five voters on one host, replay profile), a command waited 7.80 ms on the leader from its group closing to its release. The journal's job was about 1.2 ms of that (0.10 queued, 0.78 served, 0.30 to completion), and the rest was the projection's commit and its queue.

**Releasing before the execution group is durable (task-d90).** The rule above drops its second condition. A result is released once:
- the leader has learned the command and every predecessor (task-29's gate, unchanged);
- the leader has executed it in memory, which is after every command it executes after, since execution is in the decided order;
- the frontend's output gate authorizes it.

Its group's `JournalDurable` is no longer awaited by the result. It is still awaited by the voter's count of its executions as durable, which is what lets it forget them (point 2 below). A group definitely not journaled still stops the node; what it released stands, since a released result rests on recovery and not on that group. The rule is a replicated feature, `ReleaseAtExecution`, activated through the replicated feature path #196 adds: it rests on every voter's build casting its votes on durable payload rows and forgetting only what its journal holds, and a build from before those does neither, so a domain releases this way only once every voter has durably prepared for it. It is off until then, and a leader follows its own durable activation record. The commands a node holds unexecuted when the rule switches on keep the group's release, since one may have been learned over a vote an older build cast before its voter upgraded. Everything else in the rule above stands: watch events, signatures and external calls wait for the projection's commit, and a retry or resolve at the releasing node waits for the projection through the command's position.

What the release rests on, today and with the change:
- **Today** the releasing voter's durable execution group is a witness of the order it released: a crash of that voter replays the group, so the released result is in its own journal before anyone sees it.
- **With the change** the released result rests wholly on recovery reproducing every decision and its dependencies. The argument has three parts, and the step has to show each one for every path to a decision.
  1. **Every decision is durable at a quorum before it is learned.** A follower's fast and slow acknowledgements are sent once their rows are durable (Section 4.8's outbox). The leader's own slow vote counts once its acceptance row is durable (task-d19, and task-d89's merged batch). The leader's fast vote is its proposal, and the leader commits nothing it proposed until the proposal batch is durable (task-d89's gate, `Learner::commit_learned_where`). A follower can acknowledge a submission before the leader's proposal reaches it, since every voter is sent the submission, so that gate, not the proposal's send, is what makes the leader's vote durable before it counts. So a slow decision is a majority's durable ACCEPT at the ballot, and a fast one a fast quorum's durable PRE-ACCEPT with one path and one dependency set.
  2. **Recovery selects every decision with its dependencies,** whichever voters crash (Section 4.9). A slow decision is selected by the highest-ballot ACCEPT rule. A fast one is selected by the possible-fast rule, through which every recovering majority intersects the fast quorum. This is what the domain already relies on for every voter but the releasing one; the change extends it to that one.
  3. **Execution is a function of the decided commands.** The order is task-d06's chain over decisions and dependencies. Planning is pure over the predecessor state (Section 17.4): the application holds no engine handle and reads no clock (`coord-state`). The inputs to a command's result that are not the command itself are each a function of that order:
     - its authorization is read from the session and policy rows the predecessors left;
     - leases and expiry change only through decided commands, which the expiry scheduler proposes (`coord-state::expiry`);
     - its admission facts are in its payload, which is part of the decision.

     What a voter keeps besides the order does not reach a result's bytes: the execution ordinal (task-d77's counter) and the executed-history window decide only what the voter remembers and forgets, and four things below (#181 review) have to hold for that to stay true without the releasing voter's durable group.

**What the step depends on that the argument above doesn't yet show (#181 review),** each read from the code and each a requirement on the code step:
1. **A released `ResponseV1` carries nothing but the command's own outcome.** Its bytes are the command id, which is the retry key and canonical payload's, and `OutcomeV1::Ok { revision, result }`. The revision is the planner's, and `result` is the planner's encoded `Response`, whose revision is the planning view's (`coord-state::plan`, `coord-storage::apply`). The planner reads no clock and holds no engine handle. An `Err`'s `detail` is built only at the frontend and the collector, from constant strings (`coord-collector::codes`): result-bound, identity-conflict, admission and withheld-output refusals, never an engine's error text. An execution error stops the node rather than becoming an outcome. The kine adapter's header revision is the same `Response.revision`, cross-checked against `OutcomeV1::Ok.revision`, and no header comes from node state. What does differ across a recovery is the release's envelope, not its bytes: the ballot, the epoch, the fast-path flag and the speculative flag. The collector shows those and doesn't compare them, and it compares the position, the revision, the result digest and the response bytes (task-d12). So a re-execution after recovery can be compared byte for byte with what the client was sent. The acceptance's oracle does that, on the encoded `ResponseV1`, not only its digest.
2. **The window a voter forgets in is a function of its durable state, not of its in-memory execution.** The design said it was the forgetting floor. That's wrong: the floor (task-d27, a checkpoint a majority holds) governs trimming, and nothing trims below it yet. What decides that a command is forgotten (`CommandTable::forgotten`) is a count over this boot's in-memory executions, bounded by the voter's own table capacity, a local setting that voters of one domain may differ in. A forgotten command is refused as a submission and left out of the voter's recovery report (`report.entries.retain(..forgotten..)`), on the ground that its effects are in the voter's durable state. Today that holds, since a command's result is released only once its group is durable. With the change it would not: a voter could forget, and leave out of its report, a command it executed in memory and released before its group was durable. So the step makes the forgettable history durable-gated: a command enters it only once its execution group is `JournalDurable` at this voter. A retry's answer is unaffected either way. Its bytes come from the durable retry record, which is bounded by the client's acknowledged floor and a schema window, both functions of the decided order (`coord-storage::retry`). Whether a retry is answered `Ok`, `Pending` or `Unknown` at a given node depends on that node's lag and its collector's count window, which is availability, not the answer.
3. **No refusal at execution comes from something local to a voter, with one exception the step fixes first.** Every `RejectionReason` and every `Outcome::Err*` is a function of the request, its payload (admission facts, `ack_through`), the predecessors' rows and constant replicated limits (`PlanLimits::default()`, `ViewBudget::SCHEMA`). A local engine error, a view that can't be built, a fence or an oversized batch stops the node instead of producing an outcome. The exception is a retry of a command whose record exists: `retained_is_authorized` maps a failure to read the session's authorization, or to decode the stored response, to `false`. That lands a replicated `RetryUnauthorized` as the command's result, which a voter without the fault would not produce. Today the collector's late-release comparison catches the difference and stops a node. With the change, a leader that hit the fault could release a result recovery would not reproduce. So the step's first change makes those two failures an `ApplyError`, which stops the node, as every other local fault at execution does.
4. **Every vote that counts toward a decision rests on a payload row durable at that voter.** Recovery re-executes a decided command, so it needs the payload at a voter of every recovering majority, not only the digest. The main paths have it: a follower's fast acknowledgement is in the batch that writes the payload; a leader's proposal batch writes the payload, and the leader counts nothing it proposed until that batch is durable (task-d89); and a follower's slow acknowledgement after a submission requires the submission's payload batch. Four paths don't:
   - adoption is gated on the record's admission digest (`is_initialized`), not on its payload row;
   - a payload transferred for a record already initialized is written in a batch no later vote requires;
   - `acknowledge_decided` sends a slow acknowledgement that requires nothing;
   - a recovery report's `payload_present` is read from the digest, not the payload row.

   Today a released command's payload is also in the releasing voter's durable group. Without it, an all-crash could leave a decided, released command with its payload durable nowhere. Recovery doesn't then compute a wrong result. It stops at `HalfInitialized`, so the domain stalls, or the command is set aside with an unbacked report. So the step makes each of the four wait for, or read, the payload row's durability, and a report says a payload is present only where its row is. A selection then leaves out a pre-acceptance no reporter holds a payload row for, unless a selected entry was decided after it. Such a command was never decided, and re-proposed it would wait for a payload no voter has (protocol_sim row 21). That argument needs every voter on this step: a voter on an older build may have acknowledged a command whose payload row it never made durable, and come back holding the record alone, so a decided command can reach a candidate with no reporter holding its payload. So the rule is a selection rule a domain applies only once every voter runs this step, under the replicated feature the release rule below is gated by (`SelectionRules::leave_out_unheld`); until then a candidate re-proposes such a command and waits for a supplier, as before. And a candidate fetches the payload of each selected command it holds by its record alone before it binds, so a new leader's own vote on a re-proposal rests on a payload row too.

None of these four changes what is released under the rule above. Points 2 to 4 are each a precondition that rule supplies implicitly through the releasing voter's durable group, and the code step put each in place, with its own test, before the rule changed.
- **The state it adds** is every voter crashing after a release and before any of them made the command's execution group durable. Today the releasing voter's group is durable in that state. After it, the domain re-learns the command from the durable decisions and executes it again, and the step shows the result is the released one.
- **The collector's late-release comparison (task-d12)** compares a release with each voter's execution record. Across that crash it compares the release with the re-executed record, so a recovery that got a decision wrong is caught there, and the node stops (task-d06). **The execution chain (task-d35)** is recomputed from the durable frontier, and a released command not yet in it is chained in the same place.
- **Events and watches still wait for Materialized.** They are irrevocable effects of the local state, not results, and nothing here moves them.

**What the acceptance has to show,** before the rule is changed:
- Crash tests at every cut between the decision, the release and the execution group's durability, in which every voter crashes at each cut, not only the releasing one: the result each voter executes after recovery is the one released.
- A protocol-simulator oracle that compares each released result with what the voters execute after healing, over the sweep, byte for byte on the encoded `ResponseV1` the client received.
- The four preconditions above, each with a test that fails without it: a command executed in memory is not forgotten, or left out of a report, before its group is durable; a failed authorization read on a retained retry stops the node; and each of the four vote paths waits for, or reports, its payload row.
- A simulator schedule that crashes the leader in part 1's window: after it has counted a fast quorum over its own proposal, and before that proposal batch is durable. The release rests on task-d89's gate there, and today only a model test pins it (`an_early_fast_quorum_commits_nothing_before_the_proposal_is_durable`). The sweep doesn't fail with the gate removed, since nothing in it crashes the leader in that window (#180 review). The simulator's row 22 does, and fails without the gate.

<a id="s4-6"></a>
### 4.6 Performance hypotheses

The paper's two-/three-message-delay bounds apply under its model. The service adds durable storage, computation, authorization, queueing and frontend delivery. Measure leader-result and acknowledgement arrivals separately and account for the actual slowest required evidence. Missing fast evidence does not justify an artificial fast-path timeout before processing valid slow evidence. [S1]

Warm-path budgets include client/collector transit, admission, actual parallel proposal/evidence paths with persistence and final delivery. Measure cold TLS and credential setup separately. Do not add a sequential region-to-leader RPC before protocol fan-out, with one exception: the leader relay while rounds are slow-only (Section 4.3, task-d100's step B), whose hop to the leader is on a slow round's path either way. QUIC avoids cross-stream transport blocking but does not remove WAN propagation, congestion, shared flow control or semantic dependency waits. [S13, S18]

Compare equivalently durable Raft/Multi-Paxos and an all-to-all-acknowledgement Paxos baseline to distinguish direct evidence delivery from SwiftPaxos fast learning. Measure p99/p99.9 under loss, load, snapshots and disk stalls; no universal fastest-protocol or zero-jitter claim is made.

<a id="s4-7"></a>
### 4.7 Atomic initialization and dependency visibility

Installing initialized command state and exposing it through conflict/dependency lookup must be one atomic logical transition. A single actor does not suffice if it updates an index, yields for storage and handles another proposal before completing initialization. Journal payload binding, phase, dependencies and necessary index changes together; rebuild derived indexes from complete authoritative records. Pending ingress and missing-payload placeholders cannot masquerade as processed commands. [X1]

Enforce source normal-operation guards: direct dependencies are ACCEPT or COMMIT before entering ACCEPT; dependencies are committed before entering COMMIT; dependencies have executed before finalized execution. Recovery follows its own source-mapped cases. These guards do not disable the separately qualified speculative-result path. Speculation still cannot reach ordinary reads, watches or irreversible side effects. [S1]

**A leader's acceptance of its own fresh proposal (task-d89).** When the guard already holds as the leader proposes, it accepts its order then, and the proposal batch carries the ACCEPT row, as a re-proposal's does. Every direct dependency must be at least ACCEPT on the leader, which holds for each command after the leader's own previous proposals, since it accepts those as it proposes them. Otherwise the row is PRE-ACCEPT, and the acceptance is a batch of its own once the guard passes. The guard is the only thing the acceptance waits for:
- A prerequisite's ACCEPT row is in an earlier batch of the same domain. The journal seals each of a domain's records against the one before it, and when one definitely fails it drops every batch queued behind it, so the new row is never durable without its prerequisites' rows.
- The leader's fast vote is its proposal, not its table's phase. That is why it commits nothing it proposed until the proposal batch is durable. A follower that saw the submission first can acknowledge before then, and a fast quorum counted over a volatile proposal is one a restarted leader's report would deny, since a fast-set member's report without the command proves no fast decision was possible (Section 4.9). The old order held this gate implicitly: the table reached ACCEPT, which learning starts from, only once the proposal batch was durable.
- Every durable state, the voters' and the frontend's together, that the merged batch reaches was reachable before, in the execution where the acceptance batch was durable the moment after the proposal's and before any send went out. The one state it removes is a leader whose proposal is durable at PRE-ACCEPT, with its acceptance still to be written.

The same guard orders a replica's path-log synchronizations (Section 4.1): a leader's proposals on a key depend on its previous one there, so a replica adopts them, and aligns its log to them, in the leader's order. A command its log holds pending before an adopted one was not ordered before it, and is set aside rather than chained after it.

<a id="s4-8"></a>
### 4.8 Durable recovery cut and logical outbox

A recovery response summarizes authoritative protocol state at a defined durable cut, not an arbitrary available database view. Use the actor's durable state or wait for materialization through the cut and read a consistent snapshot. Persist-before-send alone does not prevent this prohibited composition:

```text
Projection is materialized through local sequence 40.
Sequence 41 durably records a vote, and its acknowledgement is released.
Recovery reads the sequence-40 projection and omits the voting obligation.
```

This is an illustrative integration counterexample, not a reproduced upstream trace. Before authorizing a higher-ballot reply, stop admitting new old-ballot voting transitions, resolve submitted journal work relative to the cut, durably establish the new promise, and include all source-required recovery state. Timeout or missing completion does not prove absence. Reconcile indeterminate writes or stop serving; do not guess or blindly union historical dependency sets.

Define actor-owned logical publication of immutable eligible evidence separately from physical transmission. Each vote-producing effect binds domain, replica incarnation, boot, membership epoch, ballot and prerequisite durable state. A late callback may update valid durability bookkeeping without authorizing a newly obsolete vote. Boot fencing alone is insufficient for same-process elections.

**Persist-before-send binds votes, not the leader's proposal (task-d98).** The rule here and in Section 5.1 is about evidence. A message that some learner counts as a voter's vote leaves only once what it claims is durable. Sent early only to a follower that can't make a fast quorum from it (Section 4.3), the leader's proposal is counted by nobody as a vote. It carries the order, and each follower's adoption of it is that follower's own vote, which is durable before it leaves. Section 5.1's table never listed the proposal, so the barrier the code puts on it is stricter than the design. It may leave before the leader's batch is durable under four conditions, each of which the argument below uses:
1. **The leader's fast vote counts only once it is durable.** The leader reply waits for the batch, and so do the leader's own learning (task-d89) and the commit frontier it announces.
2. **No follower counts the proposal toward a fast decision.** It goes early only to a follower whose own acknowledgement and the proposal fall short of a fast quorum, and only while the replicated feature is active, so no voter is running a build that counts more (Section 4.3).
3. **A proposal is sent again only unchanged.** A batch that definitely failed is presented again as it was, under a new barrier (`retry_proposal`). The leader fences itself once the attempts are spent. It never proposes a command twice in one ballot with different orders.
4. **A leader that restarts never leads its old ballot again.**
   - `coordd` brings a stopped leader back as a follower that campaigns, with one exception: the genesis leader on a store that has never taken part in anything (`fresh` in `coordd`'s boot).
   - Suppose a genesis leader sent proposals before any of its batches was durable, then crashed. It comes back with exactly such a store. It would lead the genesis ballot again from sequence zero, against followers that adopted its earlier proposals.
   - So a leader sends early only once its store holds a row that a restart reads as having taken part. For a ballot it won, that's the bound Sync (task-26). At the genesis ballot it's its first proposal batch, which waits for durability as every proposal did before.
   - The code holds one rule for both: a leader sends early only once a proposal batch of its own leadership is durable (`Leader::early_ready`). Batches become durable in submission order, so a won ballot's bound Sync is durable by then too. A batch in flight when that first one completes keeps its own barrier.

**The leader crashing between the send and its batch.** Followers can then hold the proposal adopted at ballot b, at ACCEPT, while the restarted leader's store lacks it.
- **Every copy at b is the same order** (conditions 3 and 4): only b's leader proposes at b, and it proposes each command once. So the selection's agreement check (Section 4.9) never finds incompatible accepted copies.
- **A slow decision never rested on the leader's row.** It is `slow_size` durable adoptions at b (task-d19), and the leader's own adoption counts only once its acceptance row is durable.
  - So a slow quorum of followers alone is a decision: three of them at five voters, or both at three.
  - Every majority of reports holds a copy of it, and the source rule keeps ACCEPT at the source ballot whatever the restarted leader's report says.
  - Its frontend can't learn it without the leader reply (condition 1). So with the leader down, it is learned through recovery, as a slow decision is when the leader crashes after the quorum formed.
- **No fast decision was counted over the lost proposal** (conditions 1 and 2). So the possible-fast rule's premise holds as before: the source leader's report without the command proves no fast decision was possible.
- **Fewer adoptions than a slow quorum decided nothing.** Recovery re-proposes the command, or a Sync releases it, as with any undecided command. The followers' path logs are volatile, and a head the leader never ordered is slow, never wrong (Section 4.1).

A deposed leader is the same case without the crash. Its report waits for the batch's outcome (above), and a batch that failed leaves the followers holding copies the leader lacks, as the crash does.

task-d89's third point (Section 4.7) compares durable states at the moment its batch is durable, before any send went out. The merged batch doesn't change. The states the early send adds are the ones above, and the simulator rows of task-d98's acceptance cut crashes into exactly that window.

Previously authorized old evidence can arrive late; never relabel it or combine configurations. Dropping a queue cannot recall transmitted packets. Historical completion can remain valid after configuration refresh; retain stable retries. Recovery need not wait for every old packet to reach every peer. Per-domain cuts and effect ordering are compatible with cross-domain group commit, subject to model/refinement review. [X2]

<a id="s4-9"></a>
### 4.9 Recovery selection and stable publication

One leader selects the recovery Sync result and followers adopt it. Different local progress phases are not themselves divergent committed dependencies. Follow source ballot selection and possible-fast-decision recovery, not a generic highest-phase-wins merge; reports below the source ballot supply their commits. Validate command/dependency equivalence where eligible accepted candidates must agree. Unexpected incompatible accepted candidates stop recovery with diagnostic evidence; normal preaccept disagreement remains valid input. [S1, X2, X3]

Possible-fast selection reads each record's durable path and dependencies, never a replica's path log or a leader's anchor (Section 4.1). Setting a command aside in a log changes no record and releases nothing, so a member at the source ballot still reports every command it pre-accepted there, with the path it acknowledged, and a release happens only at a later Sync's durable installation (task-d24).

**The order the possible-fast rule reads (task-d71).** A candidate is adopted only when every conflicting command the selection adopts is ordered before it, and the rule takes that order from three places and no other:
- **The selection itself:** its entries and the candidates it keeps, by the dependencies it gives them, and the chain its re-proposals make. The new leader re-proposes the commands no ballot decided one after another, after the recovered order, and an entry that waits on any of them right after the last one it waits on. A command that follows a re-proposal therefore follows every adopted command that waits on none. Not a re-proposal of a command the candidate itself decided: a voter behind can report its own pre-acceptance of one the candidate executed and forgot, and the new leader does not chain such a command again, so the candidate's own decisions are given to the rule beside the reports. That suffices because a reporter is never further behind than the window a report can name: a command one reporter still holds pre-accepted that another has forgotten was executed by the candidate, the bound task-d10's refusal of a candidate a table behind gives the other way round. Two that each follow one are chained by the re-proposals between them when the last they wait on differs, and are ordered by nothing when it is the same one. Neither can have executed anywhere, so that order, not the member's records of the undecided commands it replaces, is the one they execute in.
- **The member's records along the candidate's dependencies.** The member's paths for a candidate are equal, and an equal path is the leader's history (Section 4.1): the commands before the candidate in the member's log are the leader's, in its order. The candidate's own dependencies name the last of them. The member's record of one of those can still be older than the log it stands in, and then names something else (task-d148, below), so what is read past the candidate is the selection's dependencies at each command that the selection holds, and the member's record only at the others. They are read along dependencies, not along per-key paths: a record keeps the path it was pre-accepted with while a synchronization re-bases the member's log after it.
- **The executed order over what the member retired.** Retiring a command cuts the member's records at it, and what was executed before a command in the candidate's closure precedes the candidate, which executes after that command. Reclaim retires in executed order but skips a record it may not retire yet, so a command the member still holds can precede one it retired, and the member's closure stops before reaching it (protocol_sim row 14, three voters, seed 11). Where the selection holds the retired command, the selection's order says so (task-d34). Otherwise the candidate's own executed order does: execution is one order at every voter, so the candidate's is the member's. The candidate keeps one ordinal per command it executed, as it keeps one identity per command it retired, and where it did not execute both commands this source says nothing. The closure it is read against goes through the member's records only where they are an order the selection executes: a record at ACCEPT or above, a candidate the selection keeps, or a command it re-proposes. A pre-acceptance of a command the candidate decided is none of them, since the decision is not that record, so the closure stops there: what it reached through that record alone the candidate need not follow, and the candidate's executed order over it says nothing. A report carrying the member's positions was not taken: it would change the wire form of every report, which needs a mixed-version gate (Section 11.7), and make the positions durable.

Anything else is no evidence, and a conflicting adopted command none of the three orders before the candidate rules it out. Two candidates are never kept, whatever the three say: a command the candidate committed or executed itself, which was decided with the dependencies it committed, while a member behind can still hold a pre-acceptance of it under others; and one whose own dependencies, through what the selection keeps, come back to it, which no decision holds (protocol_sim row 10, three voters, seed 884, without catch-up).

**A record speaks for the command it is of, never for what it names behind another (task-d148).** A candidate's path says which commands the member's log held before it, in their order. It says nothing of the dependencies the member's records give those commands, and a record can be older than its command's place in the log:
- The member pre-accepted the command before the leader's proposal of it, under dependencies of its own (task-d34), and the decision or the acceptance ordered it otherwise (protocol_sim row 4, three voters, seed 720; row 5, three voters, seed 771; row 21, three voters, seed 469).
- A synchronization demoted the record of `p`, after `y`, and released the record of `y`. The member's log keeps both: its synchronized digest still covers `y`, and `p` stays pending on that digest. The clients present both again, and the next leader proposes `y`, then `p`, to other voters alone. The leader's log and the member's are then equal through `p`, so the member's fast acknowledgement of a third command after them agrees with the leader, and it is decided fast. If `y` now reaches the member again, its record there is new and can name any command that came since, which no leader proposed. The member's records, read from `p` to `y` and on, are then not the leader's history, though the path is (`a_fast_decision_after_a_command_of_an_old_record_is_kept`, five voters).

The rule once dropped a candidate when the member's records, read one from another, reached a command that no ballot decided and that the candidate did not wait on. In each case above that command was in no history a leader gave, and the drop proposed a command decided fast again, under other dependencies: two orders of execution. Reading the selection's dependencies in place of the record fixed the first case where the selection holds the command at COMMIT (task-d78), and at ACCEPT under the member's path (task-d123), but not the second, where the paths differ. Read so at every command the selection holds, the check drops nothing: whatever it reaches is an entry, a candidate still kept, a re-proposal that the candidate waits on, or a command that the new leader decided itself. So there is no such check. What rules a candidate out is an adopted command that conflicts with it and that none of the three orders puts before it, and a cycle. A candidate no fast quorum decided can then be kept where the check dropped it, as any candidate can that a leader may have decided and did not. It is in the recovered order once, under one set of dependencies, as an acceptance is.

The three orders are argued for one conflict key per domain, which every machine runs today (`CONSERVATIVE_KEY`). A finer conflict predicate needs the argument per key.

**What a candidate executed is carried, never re-proposed (task-d77).** A report leaves out what its replica executed and forgot (task-d05), so a voter behind can be the only reporter of a command the candidate executed long ago, at PRE-ACCEPT or at an ACCEPT below the source ballot. The source rule re-proposed it, and a re-proposal is a new decision, under the dependencies that voter holds or the new leader gives it: the candidate had executed the command in one order and another voter executed it in another (protocol_sim rows 16 and 17, row 9's elections with acknowledgements between followers lost). The candidate's execution is the command's commit, under the dependencies of its own record (Section 13.1 keeps an executed command's durable rows until task-d27's floor), so the selection asks the candidate about every command it would re-propose. One the candidate executed is carried at COMMIT under the dependencies, paths and admission of the candidate's record, or of its durable dependency row once the record is forgotten. The machine does not hold a forgotten command's row, and its runtime reads the row for it, as it serves catch-up from those rows (task-d08). A command the candidate executed with no dependency row left refuses the campaign rather than be re-proposed. A command that the reports have at ACCEPT at the source ballot is an entry as they have it. If the candidate executed it, it commits the entry before it binds the selection, and only if it ran the command under the same dependencies and facts, by its record or by the row (task-d151). It asks for the row of one that it forgot since it selected, and without a row it refuses the campaign too: a leader proposes nothing again that it retired, so an entry left at ACCEPT would stay there. An entry that names other facts than the candidate executed the command under is a second decision of it, so the candidate refuses the campaign and halts. It does so before it sends a Sync, unless the entry is at COMMIT and its row isn't read yet: that one it compares as it installs the Sync.

**Why the candidate is the only executor a selection asks.** Let x be decided with dependencies D, and take any later selection, by candidate c from a majority R of reports.
1. **A reporter in R forgot x.** Then c executed x. The reporter forgot x only once it had retired a table's capacity of commands after x and executed a table's capacity past it (`CommandTable::forgotten` waits for both). A voter promises no candidate more than a table behind its own execution (task-d10), so c executed through x, and carries x at COMMIT under D: from its report while it holds the record (`reporting::in_order`), and from its row, once it has forgotten it, when a report names x (task-d77). When none does, the selection leaves x out, and an entry it carries naming x binds because c committed x (`Follower::selection_gap`).
2. **No reporter in R forgot x.** Every reporter that holds x then reports it. R meets the quorum that decided x, and by induction every Sync selected after the decision carries x under D, at ACCEPT or COMMIT, and leaves x out only when none of its reporters held x. A voter outside those reporters that holds x committed keeps it so through that Sync's installation, and after a restart (task-d80, below). So a reporter in R that was in that quorum, or that installed a later Sync, holds x under D at COMMIT, or at ACCEPT labelled with its synchronized ballot. That ballot is at or below the source. At the source the acceptance is eligible. Below it, the acceptance is not, and the source ballot's Sync need not have carried x. Its candidate carried x only if one of its reporters held x. If they had executed and forgotten it, the candidate carried it from its row only when a report named it (case 1). So that Sync can carry, at COMMIT, a command decided after x that names x, and leave x out. A reporter below the source then holds x at ACCEPT or PRE-ACCEPT, nothing at the source holds it, and the source rule re-proposes x. A re-proposal is a second decision, under the dependencies this leader chains x after (protocol_sim row 19, three voters, seeds 507 and 2564).

   The candidate checks each link from an entry the selection carries to a dependency d it does not carry, before it binds (task-d125, `Follower::selection_gap`):
   - **d committed or executed at the candidate.** The link binds. The candidate holds d's decision, and its leader proposes no re-proposal of a command it holds committed.
   - **The entry is at COMMIT.** It was decided with d, so d was decided too, and a re-proposal of d would be a second decision. A d the selection only re-proposes is a gap, as one it neither carries nor re-proposes is: the campaign is given up as `Behind`, and counted (`Follower::reproposed_commit_dependency_refusals`), to wait for a voter that committed or executed d and can bring it up. task-d121's rule never decides such a d as nothing (`decide_nothing` leaves a COMMIT entry's dependencies out of both its gaps and its re-proposals), so the check sees it first.
   - **The entry is below COMMIT (an acceptance at the source).** A re-proposal stands in for d (task-d33). An acceptance may name a dependency still undecided, and a selection cannot tell that from a decided one its reporters forgot.

   The COMMIT check rests on the entry still being reported. It is: a voter that lacks d cannot execute past a COMMIT entry naming d, so it keeps that entry, and its report names d, until it learns d. Only a voter that executed d can forget both, and it executed d under D.

   Where the source Sync carried x, a reporter at the source holds x from it, or executed it and reports it at COMMIT, or forgot it, which is case 1. So a bound selection carries x under D, or leaves it out beside a candidate that committed it, and does not re-propose it where a COMMIT entry names it, which is the induction step for the Sync just selected, outside the residual below. Where every voter that committed or executed x is lost for good, no selection that names x at COMMIT binds, and the domain cannot lead until one returns, rather than decide x twice (release notes, known limits). A candidate that executed x reads its row for x (task-d77). Once task-d27's floor has trimmed that row, it refuses as `ExecutedWithoutRow` for good, and is lost the same way.

   **The third link: not reached on the model's premises (task-d134).** The check does not cover a third link: an acceptance at the source naming x, a decided command the selection only re-proposes. Bound, it would decide x a second time. #312 stated it as a residual. task-d134's model of recovery (`spec/tla`) found no history that reaches it, with a command naming one predecessor or every anchor the code's leader names, and the argument below holds on the model's premises (below). A selection reads y at ACCEPT at the source only from a reporter there that holds it at ACCEPT, as a record or as an entry of the source Sync still waiting to install (task-d26), which a report lays over its records.
   - **A pending entry.** The source Sync carried y at ACCEPT and left x out. That binds only through its candidate, which had committed or executed x while no report of its majority held x, since the commit exception or task-d77 would have carried it. A reporter of that majority held y at ACCEPT at its own source in turn, so the chain ends at a record.
   - **A record.** Its holder accepted or installed y only with x at ACCEPT or executed (`guard_accept`, task-d26), and loses x at that ballot only by forgetting it: a new Sync demotes or releases y with x unless it carries y as it stands, which is the pending case. Held, x is an entry: an acceptance labelled with the source, or a commit. Forgotten, the holder executed a table's capacity of commands past x, and task-d10 keeps the candidate, which read the holder's report, within a table of it: on one key the voters execute one order, so the candidate executed x. (Step 1 of task-d134 argued this case away instead: y, naming its key's last predecessor only, could not be both unordered with the first command executed past x and ordered after it. The code's leader names every anchor of its key log, so y can name that command and x both, and only the window argument holds.)

   So x is an entry, or the link binds because the candidate executed x. The model checks this to its bounds and finds no such selection (three voters; two commands to 14 steps, with task-d121's rule on and off, and three commands to 13, with a restart and catch-up; `spec/tla/README.md` records the runs), and a scripted history with three commands reaches the record case past those bounds (`witness/Regressions.tla`). With task-d125's check off the same search finds seed 507's shape on its own. The argument rests on the model's premises: one conflict key, task-d10's window no wider than the forgetting window, and slow decisions only. Step 1 also assumed a command names one direct predecessor, which the code does not meet: a new leader's first proposal y depends on every anchor of its key log, so on z, committed and not yet executed, and on x, the last command it executed (`Leader::from_recovered`, task-d12), and a link from y to x stays beside its order through z (Astra on #421). The record case above no longer needs it. task-d134's step 2 checks this with the code's anchors (`CodeTails`): the bounds hold, with two commands to 14 steps and three to 13 with a restart and catch-up, and reach the shape only at the first successor past their bound, so a scripted history takes it on: the campaign is refused by task-d10 while its candidate is behind, and once the candidate has caught x up it binds and carries x (`witness/Regressions.tla`'s `forgotten-anchor`). A voter outside the campaign's majority that promises after the selection was made releases what its own report named (task-d24), as the code does; the model keeps each voter's report cut for this (`LateReport`). `follower::tests::a_commit_entry_naming_a_reproposal_is_behind` pins that a selection with an ACCEPT entry naming a re-proposal binds (task-d33), which stays right for a dependency no ballot decided. The argument covers a command decided slow. One decided fast and never accepted is held by a fast quorum at PRE-ACCEPT, and case 2 rests there on the possible-fast rule keeping every fast decision, which protocol_sim row 4's seed 720 found it did not, until task-d78 stopped its path check at a command the selection holds decided, and row 5's seed 771 found again, until task-d123 followed an acceptance's dependencies where the member took the leader's path.

**A voter installs no Sync over a command it hasn't executed (task-d147).** The check above stops the selection that would decide x again; when every voter that executed x is lost for good, it stops every selection, and the domain never leads again (seed 19/3/507's shape with its executor gone). The stall comes from the installation before it: a Sync that carries y at COMMIT after x and leaves x out, because its candidate or a reporter executed and forgot x, installed at a voter that never executed x. The new marker labels that voter's later reports with the new ballot, so its own acceptance of x, below the new source, no longer counts; installing y gave it nothing in return, since y waits for x (task-d26). So a voter now holds such a Sync, installing nothing of it, until it has executed every command that an entry depends on and the Sync leaves out. (Until task-d149 it asked that of entries at COMMIT alone. An entry at ACCEPT reads the same way: its candidate executed what the Sync leaves out, and may have forgotten the entry's own command too, where a reporter that still waits for the one before is all that holds it. A dependency that the Sync proposes again isn't left out.) It keeps its synchronized ballot meanwhile, reads as behind to the catch-up pacer, and takes the Sync again once the command it waited on executes; a promise of another ballot drops it. Its catch-up meanwhile runs at the ballot it is active at, even where an earlier Sync's row, landing after a higher promise, left it synchronized past that ballot (task-d30): a page is valid whatever ballot its donor is at, and voting stays fenced as before. With the survivors holding b4 in seed 507's shape, b12's selection reads x and the commands after it at ACCEPT at their source and carries them as they were decided (`task_d147_with_the_executor_gone_the_survivors_lead`).
   - **The wait ends.** A Sync leaves out a dependency of a COMMIT entry only when its candidate, or a reporter of its majority, executed it, so catch-up from that voter brings it. task-d134's model checks this as `InstallWaitServed`, with task-d125's check, catch-up and a restart (`bounds/installer-catchup.cfg`).
   - **A candidate never waits on its own Sync**, and is exempt: what its selection leaves out it executed, or the order came from a reporter that did (`LeaderNeverWaits`, same run). Held, the campaign would end with its Sync already sent.
   - **What it checks.** The Sync as its leader sent it. The commits this voter carries into its own copy (task-d80, below) are its own and stay outside the rule.
   - **What it costs.** A voter behind installs nothing of a new ballot until catch-up brings it there, so a new leader whose followers are all behind waits for one to catch up before it has a majority. Before, the follower installed at once and still waited for catch-up before it could install the entry.
   - **Mixed builds.** A voter of an earlier build installs such a Sync as before, and a Sync installed before the upgrade stays installed: task-d125's check still refuses what follows, so the rule adds no unsafe step, and the stall it removes is removed only once every surviving voter runs it.

**A commit goes down with the Sync that leaves it out (task-d80).** A Sync leaves out a command none of its reporters held: they executed and forgot it, or never had it. A voter outside its majority may still hold the command decided, from the pending COMMIT entries of the Sync it is synchronized to, or as a record committed and not yet executed. A commit is not written as a row, so after a restart the voter holds its acceptance and knows the commit only from the Sync row it resumes. Installing the new Sync replaced that row and its pending entries (task-d20), its marker demoted the acceptance it did not carry (task-d11) and released the commands it did not name (task-d24). The voter then reported the decided command at PRE-ACCEPT, and the command it was decided after not at all. Without catch-up nothing served them to it again, and a later selection from voters as far behind re-proposed the command under other dependencies (protocol_sim row 9, three voters, seed 296, with three acknowledgements in four to a follower lost and catch-up off). The base reached the same hole less often only because the selection there stalled first, waiting for payloads of commands its candidate had executed and forgotten, which task-d77 carries.

So a voter merges into its own copy of a Sync, before its marker and row are written, every command it holds committed that the Sync leaves out: a pending COMMIT entry of the Sync it replaces, or a record at COMMIT, under the facts it was committed with. A carried command is named, so the marker does not release it, and is carried under the dependencies it was committed with, so the marker demotes an acceptance under it only when the dependencies differ, and the commit is then installed over it. It is in the row, so a restart resumes it, and it is reported at COMMIT, which every later selection keeps by the source rule's commit exception. The merged selection is checked for a cycle like any Sync, and a voter halts on one rather than install it. Only the voter's own row changes: no other voter reads it, a candidate's sources are fast sets and its selection is from reports, and the leader's own selection already carries what its report named at COMMIT. A merged Sync too large for its row is refused like any oversized Sync (task-d20). The alternative, an installer that stops campaigning when it finds itself more than a table behind the Sync's candidate, needs the Sync to carry the candidate's execution position, a wire change, and keeps nothing a restart could lose.

**A Sync sent again waits for its marker (task-d85).** A voter records the synchronized ballot in memory when it stages the marker's batch, and activates the ballot when that batch is durable. A copy of the same Sync arriving in between read the ballot as synchronized and activated it at once. The voter then adopted and acknowledged the new ballot's proposals it was holding, and the marker's durability released the commands the selection did not name, among them ones it had just accepted. Its acknowledgement had counted toward their decision, so its next report named one of them at PRE-ACCEPT under its own dependencies, and the next selection, from it and a voter that never held the command, put another command at that position (protocol_sim row 10, three voters, seed 986, half the acknowledgements between followers lost, catch-up off, found on task-d74's routing). A copy that arrives while the marker is in flight now changes nothing. Nothing of the new ballot happens before its marker is durable: task-d11's demotion and task-d24's release act on what the voter held before the ballot, and assume it.

**A row written while the marker is in flight follows it (task-d178).** The marker's batch writes the acceptances it demotes, and the table follows once that batch is durable, since a marker whose batch fails takes nothing back. A batch submitted between the two lands after the marker. A vote's batch carries the rows of a command it names whose own batch failed (task-d90), and copied from the table they were the earlier ballot's acceptance again: durable after the marker, they undid the demotion, and the voter's next report gave that acceptance as the new ballot's. A candidate that read it beside an acceptance the new ballot had made stopped as `IncompatibleAccepted` (protocol_sim row 10, five voters, seed 949, with answers on release). So every row of such a command is written demoted until the marker is durable, unless the command has been decided since. A command the marker releases gets no row in between, under the same exception: written, it outlived the record, and the voter reported a command that the Sync had left out.

**Why the window counts executions too.** It counts retirements, and task-d10's bound counts executions. Retirement follows the executed order on every path known (`reclaim`, a restart's `restore_execution`, catch-up), but a command retired ahead of ones it executed after would leave the window with fewer than a table executed past it, and case 1 would lean on that order. So `forgotten` waits for both, and case 1 is task-d10's bound exactly. It never forgets earlier than before.

**A carried entry is an earlier ballot's decision to the possible-fast rule**, as a below-source report's entry is. The rule skips what the candidate decided, and execution is one order at every voter, so what the candidate executed precedes every command the rule keeps, also at a fast-set member that executed it and forgot it, which holds no record of it to order it by.

**A candidate whose own report names what nobody can supply stops campaigning (task-d79).** A selection needs a payload for every command a report names at ACCEPT or above. A report other than the candidate's own that names one nobody holds is set aside while a majority remains without it, and the candidate's own is never set aside. So a voter that missed every Sync that released an acceptance, whose payload is gone everywhere, fails every campaign on its own report. Each one raised its ballot and fenced the other voters' campaigns, and nobody led (protocol_sim row 10, five voters, seed 540, with every acknowledgement to a follower lost and catch-up on). Once every voter has answered, it gives the campaign up, and does not campaign again until it installs a Sync, as a candidate behind stops (task-d05). Not campaigning is safe by construction. The other voters' campaigns select without the acceptance, and installing their Sync releases it here. Dropping the acceptance from the candidate's own report instead would change what a selection may release, and would need its own safety argument for a liveness gain this already gives.

**What that liveness needs: another voter that can lead.** The candidate gives up only once every voter has answered, and a selection sets a report aside only while at least a majority of reports remain without it. With three voters and one of them down, the voter still up campaigns from its own report and the stuck voter's, which is exactly a majority, so setting the stuck report aside would leave less than one. Not every voter has answered either, so neither campaign fails: both wait, and the domain has no leader until the third voter returns, as it had none before task-d79. Once the third voter answers, the stuck voter gives up, and the other voter's campaign sets the stuck report aside and wins. This is a limit, not a regression: a leaderless stretch in a run with a voter down and one voter stuck on an acceptance nobody can supply is this case. Closing it would take the other option, dropping the unbacked acceptance from the candidate's own report. That needs the argument the campaign's own documentation half makes, that an acceptance no reporter has a payload for was never decided, or was decided by voters that have since executed it, together with the rule that a candidate never leads while missing a decided command (from the review of task-d79).

**A candidate about to give up as `Behind` waits for the reports it hasn't read (task-d120).** A selection is made once a majority of complete reports could be in, from the reports of the voters whose promise arrived, and task-d05's refusal reads that selection. In task-d119's traces most campaigns given up as `Behind` had a voter up that held the dependency, whose report the selection didn't read: in seed 754 its pages reached the candidate and its promise was lost, so they were held and not counted. Such a candidate now drops its selection, which was never bound, and waits. While it waits it asks again for the promises (task-d82) and report pages (task-d28) that haven't arrived, and it selects again from every report in hand each time one completes. It gives the campaign up as before once every voter has answered, or once the runtime's bound passes and a selection from the reports then in hand is still refused. The bound is one base election timeout, `coordd`'s patience before jitter and backoff, which covers four of task-d28's resend intervals. Nothing was published under the ballot, so selecting again under it is the selection the candidate would have made had the report come first: one result is still bound durably under the ballot before its Sync is published (below).

**A candidate that hears a later ballot's leader stops before it binds (task-d160).** A Sync, a proposal or a commit frontier is sent only by the leader of its ballot, and only once a quorum promised that ballot. A voter that promised it refuses every lower ballot's proposal, so a campaign at a lower ballot of the same epoch can't have what it proposes accepted by a quorum. A candidate that has not bound its selection gives the campaign up on the first such frame, as it does on task-d10's refusal, rather than wait on for payloads (task-d79) or reports (task-d120) and bind a ballot that can't win. It promises the later ballot when that leader asks again. A candidate whose selection is already on its way to the journal finishes the write and finds the campaign lost once a higher promise is durable, as before. Not campaigning is safe by construction, so the rule changes only what is wasted.

**Reading more than a majority of reports is as sound as reading a majority.** A selection already reads every complete report in hand, not the first majority, and each rule is stated over the reports it reads:
- **What a quorum decided.** A command decided by a slow quorum is held by a member of every majority, and so by a member of any larger set of reporters. The source rule, the commit exception and task-d77's carry read whichever reports are in hand.
- **The possible-fast rule.** It counts reporting members. Under C2 a candidate needs every reporting member of the fast set to hold it alike, and a fast decision is held alike by every member of the fast set, so one more report can drop only a candidate no fast quorum decided. Under C1 it needs `fast_size` less the voters that didn't report: one more report raises the count by one and adds one reporter that can agree, and two different pre-acceptances still can't both reach the count, since two fast quorums and a majority intersect.
- **The set-aside of a half-initialized report (task-d12).** It applies only while at least a majority of reports remain without the one set aside, so it reads a larger set the same way (#331 review).
- **The counted stores (task-d121).** A Sync names the store of every report it was selected from, whatever their number.

**A command whose payload no report holds is undecided (task-d121, a feature).** With every voter that held something a selection must carry gone for good, the domain never leads again. Either an entry names a dependency `D` that no report holds, so every selection gives up as `Behind` (task-d05), or `D` is an acceptance whose payload only the lost voters held, so every selection fails as `HalfInitialized` and waits for a voter that never answers (task-d79's limit, above). Where task-d121 is on, a selection decides such a `D` as nothing at the new ballot. The rule reads the copy of `D` the selection takes, an acceptance at the source ballot or a commit: where that copy is a nothing, the selection carries it. Otherwise it decides `D` as nothing only once task-d120's wait for the other reports has passed, no report of its quorum holds `D`'s payload under the facts that copy names (under any facts where there is no copy) or holds `D` decided, and the candidate neither holds the payload nor committed or executed `D`, reading its executions as task-d77 does and waiting for rows it hasn't read. It decides a new nothing only at a candidate whose forgetting floor is at genesis: above a floor the trim drops an executed command's identity with its rows (task-d27), so a missing row is no evidence that `D` never executed, and the selection is the one it is without the rule. Nothing trims yet, so alpha's floor stays at genesis. A nothing already selected is still carried, above any floor, since a quorum may have decided it. It never does so in a selection whose order check dropped a possible-fast candidate whose dependencies reach a command no report holds and the candidate doesn't hold decided (that selection's own `SelectionCounts::unreported_undecided` is above zero). Such a candidate may have been decided fast under dependencies the check couldn't read, and binding the selection would re-propose it under others. That selection is the one it is without the rule: the campaign gives up as `Behind`, waits as `HalfInitialized` after the set-aside, or waits in `selection_missing`, as today. A payload row at any phase under those facts supplies `D` instead. The new leader then proposes nothing for `D`'s instance, and `D` is decided once a slow quorum of that ballot accepts it, as every re-proposal is. A `D` that was an entry stays one, with the record a report holds, so the selection orders as it would with the payload supplied; a `D` that was a re-proposal, or that no report holds, is re-proposed as nothing. Only its effect is nothing, and its submitter learns a definite refusal once it is decided, never before. A nothing held at ACCEPT, even durably, is one acceptance, and a later ballot whose selection holds `D`'s payload can still decide `D` with it. So a retry of `D` that meets a nothing its voter holds below COMMIT is held, not refused: it waits, as a duplicate of any undecided command does (Section 4.3), and its answer is `D`'s release. It is refused only where the voter holds the nothing at COMMIT or above, or executed it as a refusal. A quorum that decided `D` at a lower ballot shares a member with the selection's quorum. That member voted with `D`'s payload row durable (task-d90) before it promised the new ballot. Every selection bound since kept `D`, so no Sync released that row, by the retention every selection already rests on. So its report holds the payload or `D` decided, or it refuses the candidate as more than a table ahead (task-d119's cut). So no ballot below the new one decided `D`, and every member of the quorum now refuses those ballots, so none of them can. No voter executed `D`, since executing needs a commit. A nothing is a value: a record whose admission is a marker, initialized as any record is. Reports carry it, a Sync install demotes it as any acceptance it doesn't carry, and a later selection carries it at the source ballot as it carries any acceptance there. So a holder that comes back cannot decide `D` again. The new leader proposes the value the selection gives, and a voter that installs or accepts a nothing replaces a record of `D` below COMMIT with it. Today's set-aside of a half-initialized report goes first where it alone gives a selection, without the rule; otherwise the campaign waits, and the rule reads every report it has read. The set-aside and task-d79's give-up stay as the fallback. The rule rests on the premise `leave_out_unheld` already rests on, that a decided command has its payload at some reporter, and on Section 5.4: a voter whose storage is lost never votes again under its identity. This task builds the check that premise needs: `init` writes a random store identity, the peer handshake, every promise and every report carry it, and each voter refuses a peer back under another one until membership names a new generation. A candidate's `NewLeader` carries it too, since a campaign counts its own report unconditionally: a voter that recorded another store for the candidate refuses to promise, and refuses a Sync whose leader it recorded under another store than the one the Sync counts as its own. A copy of a voter's own store carries its identity, so restoring one voter alone from an older copy stays an operator's premise (Section 5.4, task-42) that no check detects. A voter that holds `D` at COMMIT, or executed, under a digest and meets a nothing for it stops, as on any second decision, and so does one that holds `D`'s nothing at COMMIT, or executed as a refusal, and meets `D` under a digest. A selection that would carry a nothing for a `D` its candidate executed under a digest stops too. The rule is on from genesis (Section 10.2), with `release-at-execution`, which it requires, since a feature needs every voter and cannot be switched on after the loss. The argument, with the fast path's counts, is under task-d121 in the plan.

**A voter ahead serves at any ballot of its epoch (task-d81).** A candidate's `NewLeader` names what it executed, and a voter that has executed less refuses to campaign until it has executed that far (task-d10). So a candidate that alone executed the newest positions and cannot lead holds every other voter back: it can't lead when it lacks a command it would have to select (`Behind`), and the others won't campaign. Only it can serve those positions. A donor used to serve only while synchronized at the asker's ballot or a later one (task-d33). A candidate that missed the ballot the others installed then served none of them, and the domain never healed (protocol_sim row 12, five voters, seed 148, at nine in ten acknowledgements to a follower lost; row 2, three voters, seed 281, at three in four; both with catch-up). A donor now serves at any ballot of its epoch (`Machine::serves_catch_up_at`). This is safe because a page is a prefix of what its donor executed:
- every command in it is decided, and a decision is the same at every voter;
- the dependency chain is total (task-d06), so the command at each position is too.

The prefix is therefore valid at the asker's ballot, whatever ballot the donor is synchronized at. Executing everything decided at the asker's ballot is what a whole history needs, and a page claims only a prefix. The asker still takes only a page tagged with its own ballot, installs each command under the Sync-entry rules (task-d14), and stops on a second decision or a result other than the donor's. Once the others have executed as far as the candidate, they campaign, and the winner's Sync brings the candidate the command it lacked.

**A wait for a voter ahead ends when it brings nothing (task-d179).** The wait above has a purpose only while a voter that is up can serve what is missing. A candidate that was promised and then lost for good took the positions it alone had executed with it. Every voter that promised it waited for them, so the voters left, a majority, elected nobody until it came back or one of them restarted. Three voters reach this with one lost: a leader restarts, campaigns with executions its followers have heard no commit of, and is lost again. So a campaign held back twice with nothing executed in between goes ahead the second time. In `coordd` a voter that still has no leader is due the second at least 1.5 s after the first.
- **Safety doesn't rest on the wait.** It is kept in memory only, so a restarted voter campaigns without it, and the recovery model lets any voter campaign at any time. What the lost voter executed was decided, so a selection from any majority carries it, and a voter up that is more than a table ahead still refuses the candidate.
- **It still saves elections.** A refusal starts the wait again, and so does a promise to a candidate ahead, since either shows that voter was up. So a voter that is refused each time campaigns at most every second time one is due. Progress starts it again too, so a voter that is catching up doesn't campaign over it.

Canonical deterministic choice aids reproducibility wherever the protocol allows choice, but does not prove it safe. Durably bind the selected result to epoch/ballot before publishing Sync. After crash, reuse it or enter a valid new ballot; do not publish incompatible results under one identity.

<a id="s4-10"></a>
### 4.10 Upstream review boundary

The 2026-09-17 review of issues #1/#2 and code `35c69365f1c7737a08e237bfbaf828ee68897080` found implementation/paper-invariant scheduling differences. The maintainer acknowledges ordering differences but argues weaker properties suffice. The reviewed discussions contain neither a completed replacement proof nor a demonstrated end-to-end consensus safety failure. Do not label them a proved fundamental protocol flaw or a fully resolved correctness question. Status is not assumed unchanged after that review. [X1-X3]

Sections 4.7-4.9 are TupleSky requirements, not a claim that upstream traces or a full formal proof ran here. Section 21.6 defines regression schedules. These findings identify no raft-engine defect; the service must correctly compose storage, authoritative snapshots and publication.

<a id="s5"></a>
## 5. Durable state, recovery and bounded storage

<a id="s5-1"></a>
### 5.1 Persistence before publication

Disk completion is an input event. Issuing a write or producing a message does not establish durability.

| Publication | Required durable support |
|---|---|
| New promise / recovery response | Promised ballot and complete source-required recovery state at its cut |
| Fast acknowledgement | Payload, vote, path/order evidence and stable prerequisite dependencies |
| Leader reply used for learning | Corresponding recoverable proposal/payload state |
| Slow acknowledgement | Valid adopted leader order and prerequisite acceptance state |
| Finalized application result | Recoverable established command and atomic application/deduplication outcome, materialized or deterministically replayable |
| Checkpoint readiness | Complete validated checkpoint, identity and required recovery-floor metadata |

The persistence mapping is a crash-recovery extension to qualify; a crash-stop proof does not automatically cover storage. Test crashes before/after every barrier/publication. Recovery must reproduce acknowledged outcomes even when all volatile commit notifications vanished; it cannot assume an extra COMMIT marker was durably broadcast before reply.

<a id="s5-2"></a>
### 5.2 Authoritative storage layout

The local recovery authority is **a published durable local checkpoint plus the validated durable suffix of the shared raft-engine journal**. redb supplies ordered materialized protocol/application views. It is not a second independent authority allowed to override the journal. Fjall uses the common materialization contract only in isolated experiments.

There is no atomic transaction across raft-engine and redb. Write-ahead ordering, immutable records, atomic materialization, checkpoint publication and replay provide the composition contract. A projection commit cannot compensate for a missing required journal transition.

Persist cluster/configuration/incarnation identity, promises and recovered ballots, unresolved payloads/votes/dependencies, execution/results, MVCC, lease generations, sessions, retries/floors, policies and retention/checkpoint metadata. Rebuild clocks/timers, transport state and speculative overlays after restart. Engine reader snapshots do not themselves implement historical KV revisions.

The initial strict profile journals first and then uses the selected durable redb transaction. A separately gated replay profile permits atomic unsynchronized working-state materialization only when published checkpoint and durable redo suffice to reconstruct it. Never return `commit_durable` success for a weaker transaction. Sections 17.3 and 17.16 are the complete contracts.

<a id="s5-3"></a>
### 5.3 Protocol checkpoints and forgetting

MVCC compaction, physical journal reclamation and semantic consensus forgetting differ. A complete local checkpoint can replace old redo while preserving unresolved votes inside that checkpoint; it does not authorize forgetting them.

The first correctness increment trims protocol state only after every configured voter durably acknowledges the same checkpoint/floor. An unavailable voter can therefore delay trimming; bound retained state and backpressure. This is a reference increment, not the production availability target.

Production uses a modeled quorum-certified checkpoint protocol. Its certificate binds configuration, executed prefix, state hash, format and recovery floor. Signers retain the complete checkpoint durably. Every permitted recovery must discover/honor the highest applicable activated floor and obtain its state before voting. A lagging replica cannot vote from discarded history.

Copying a snapshot to a majority is not the activation proof. Check intersections, competing floors and delayed traffic; pre-floor messages cannot resurrect forgotten state. Preserve unresolved suffix commands, retry outcomes and required dependency/path closure. A checkpoint is not a time stamp or license to discard unknown commands. Bound outstanding bytes/commands/speculation; reject new work instead of evicting accepted obligations.

<a id="s5-4"></a>
### 5.4 State loss and disaster recovery

Lost/rolled-back voter storage cannot restart as an empty voter under the same identity. Reintroduce it as a learner with a new authorized generation through membership. Renewed WIF/certificates erase no voting obligations.

Ordinary recovery preserves identity and acknowledged outcomes within the stated budget. Backup restore is a separate workflow: new cluster/restore identity, invalidated old sessions, revoked restored leases, watch resynchronization, explicit external fencing transition and an RPO determined by backup. Do not expose rewound revisions as the same live history. Losing old quorum authority does not authorize observers to self-promote.

<a id="s5-5"></a>
### 5.5 Failure and obligation contract

task-d29. One place for what may fail, what each state transition leaves
someone owing, who owes it, and why the outstanding work finishes.
Sections 1.2, 4.8 and 5.1 to 5.4 remain the detailed contracts; this
section indexes them.

**Tolerated failures.**

| Failure | Tolerated as | What restores progress |
|---|---|---|
| Voter process crash or kill | Crash-recovery: the voter restarts from its durable state under the same identity | Restart rebuilds the role from durable rows (Section 5.2); a quorum of voters up and communicating |
| Message loss, delay, duplication, reordering, delivery across ballots | Asynchronous network, eventually synchronous for progress | Re-sends and re-offers by the owners below; old-ballot traffic is fenced by the promise |
| Leader crash or partition | A new ballot: campaign, recovery reports from a majority, one Sync | Election by timeout; the Sync keeps every command a quorum may have decided |
| Frontend or collector restart | The collector's memory is lost | Callers resolve or re-submit by identity; the durable retry record answers (Section 6.5) |
| Storage barrier failure | Fail closed: the batch and everything after it are not durable | The voter stops rather than publish what is not durable; restart from the last durable state |
| Detected corruption, or storage that loses what it acknowledged | Outside ordinary failure: quarantine | Operator action; the voter does not restart as an empty voter (Section 5.4) |
| Loss of a voter's state | Outside ordinary failure | Reintroduction as a learner with a new generation through membership; the harness refuses to initialize the old identity again |
| Loss of a majority, or of every copy of a decision | Outside the model | Backup restore under a new cluster identity (Section 5.4) |

**Restart semantics.** A restarted voter keeps its identity, reads its
promise, dependency, Sync, payload and execution rows, and resumes. It
repeats no vote it cannot prove durable, and it publishes again what
durable state allows (Section 5.1). Clocks, timers, connections,
held votes and speculative overlays are rebuilt, never restored.

**The eight transitions.** Each is a step a command takes; the second
column says whether it leaves an obligation behind.

| Transition | Obligation created |
|---|---|
| Receipt: a frontend accepts a caller's request | Yes: the collector owes the caller an answer |
| Admission: a voter initializes the payload and votes | Yes: the voter owes a durable vote, published once durable |
| Durable protocol state: promise, vote, acceptance, Sync rows | Yes: the voter owes them to every recovery report at its cut |
| Evidence publication: acknowledgements to leader and collector | Yes: the publisher owes them again to a peer that lost them |
| Decision: a command learned fast or slow | Yes: every voter owes its execution, in the decided order |
| Application: execution and its atomic retry record, journal-durable before the projection applies it (Section 4.5) | Yes: the record owes the caller its retained result; until the projection applies it, the journal and the materializer owe it |
| Response: the collector answers the caller, once the record is journal-durable (Section 4.5) | No: the caller holds the answer; retries are answered from the record, and at the node that released it wait for its projection to apply it |
| Retirement: a retry floor or a forgetting floor advances | No new obligation: it discharges the ones below the floor |

Retirement discharges only what nothing can still ask for. The command
table retires executed commands only, never unresolved acceptance, and
keeps a tombstone while the command may still be a key's latest; a
command is history once a replica executed it longer ago than its last
`capacity` retirements, and a voter still behind it catches up by pages,
not by recovery (Section 5.3, task-d05, task-d08). A retry floor retires
an invocation's rows and leaves the floor row, so a resolve at or below
it is answered `ResultRetired`, never `Unknown` (task-d23). A binding
ends with its credential or its session; the collector's window of
resolved outcomes is bounded by count and evicts the oldest, after which
the durable record answers. A checkpoint floor forgets only what a
majority of promises certifies (Section 5.3).

**Storage and corruption.** A barrier is durable or it is not published:
a failed sync makes the whole batch indeterminate, the journal fail-stops
until it is reopened, and nothing the batch held is published (Section
5.1). Corruption found in the durable prefix quarantines the engine; it is
never repaired in place, and a quarantined node stops serving. A node
whose manifest, journal or identity does not match what it was
initialized with quarantines rather than initializing again. A voter
whose state is gone is not a voter that restarted: it may have voted, and
an empty voter under the same identity could vote otherwise. It comes
back only through Section 5.4, and the certification harness refuses to
initialize over it: a node directory it initialized carries a marker, and
a marker without state is `StateLost`, not a fresh node. A voter run from a
copied bundle is never initialized by a start: a bundle copied again after
its host lost it has neither state nor marker, so only the operator's
explicit `--init` for a voter that never ran initializes one.

**Obligations.** Each has one owner, the event that makes the owner act,
and what the owner does when acting does not discharge it. The last
column names tests in which the owner acts after the fault the row
covers.

| # | Obligation | Owner | Trigger | Escalation | Tests |
|---|---|---|---|---|---|
| O1 | Offer an admitted submission to every voter until each has voted, refused or the ballot changed | Collector | Admission; a full queue; a re-dial; a ballot change | A bounded re-offer budget per destination; a refusal ends the entry with the refusal's status; a ballot change asks for every entry again | `a_full_queue_costs_that_destination_and_is_offered_again_by_itself`, `a_returning_link_brings_its_reoffers_forward`, `a_callers_deadline_does_not_discard_the_delivery_obligation`, `refused_retries_free_every_pending_slot`, `a_ballot_change_asks_for_every_entry_again`, `another_request_under_a_bound_key_ends_with_a_conflict` |
| O2 | Answer the caller with the decided outcome | Collector, then the durable record | A release; a caller's resolve | A lost or refused release is settled from the executed record; an entry holding nothing is asked for again; past the window the record answers (Section 6.5) | `a_lost_release_is_settled_from_the_durable_record`, `a_refused_repair_falls_back_to_the_durable_record`, `an_entry_holding_nothing_is_asked_for_again_then_settled_from_the_record` |
| O3 | Publish a vote once, and only once, it is durable | Voter | Its barrier completing; a restart | After a restart, the voter acknowledges again from the durable row on the next resend | `a_lost_acknowledgement_is_published_again_after_the_voter_restarts`, `a_restored_adoption_is_acknowledged_again_on_a_resend`, `follower_restarts_at_every_persist_boundary_reproduce_the_acknowledged_outcomes` |
| O4 | Resend a proposal until every voter voted | Leader | A timer while acknowledgements are missing | A voter linked late learns it from the resend; a lost acknowledgement behind a counted one is asked for again | `a_voter_linked_after_a_proposal_went_out_learns_it_from_the_resend`, `a_lost_acknowledgement_is_published_again_on_a_resend`, `a_lost_acknowledgement_behind_a_counted_one_is_asked_for_again` |
| O5 | Report durable protocol state at a promise's cut | Voter | A promise request | The report is read from durable rows, never from phases in memory; a Sync or promise in flight never lowers the durable promise | `reports_come_from_durable_state_at_the_cut_not_in_memory_phases`, `a_sync_behind_a_promise_in_flight_does_not_lower_the_durable_promise`, `no_order_of_two_promises_and_a_sync_lowers_the_durable_promise` |
| O6 | Carry every possibly decided command into the next ballot | New leader | Election after a leader fault | Recovery selects every learned decision from any majority's reports; a failed campaign is retried under a higher ballot; a selected payload a peer never sends is asked for again, and a late or duplicated answer does not count as the answer | `every_learned_decision_is_selected_by_every_recovering_majority`, `a_fast_decision_survives_a_leader_that_crashed_before_its_accept_row`, `possible_fast_decisions_are_recovered_from_the_fixed_fast_set`, `a_proposal_ahead_of_the_selected_payload_does_not_leave_the_sync_waiting`, `a_late_or_duplicated_payload_answer_does_not_count_as_answering_the_ask` |
| O7 | Execute every committed command, in the decided order | Every voter | A commit, a Sync, or the leader's frontier | A follower that heard only the leader executes what it commits; the frontier stops at the first command not committed | `a_follower_that_hears_only_the_leader_executes_what_it_commits`, `a_follower_restarted_with_adoptions_in_flight_executes_what_the_leader_commits`, `the_leaders_frontier_stops_at_the_first_command_it_has_not_committed` |
| O8 | Bring a voter that fell behind back into service | The lagging voter, served by its peers | A full table; a dependency it does not hold; a heal | Paged catch-up, resumable across restarts | `a_voter_past_a_full_table_catches_up_and_its_table_drains`, `a_restart_in_the_middle_of_a_page_resumes_without_executing_twice`, `a_follower_cut_off_for_thirty_seconds_serves_within_ten_of_the_heal`, `a_donor_serves_a_voter_at_any_ballot_of_its_epoch` |
| O9 | Keep an executed invocation's result for its retries | The durable retry record: in the journal until the projection applies it, then in the projection (Section 4.5) | Execution, atomically with the result | A retry or resolve is answered from the record after any restart, waits at the node that released it while only the journal holds it, or is withheld when the caller may not read it | `a_read_retried_after_a_restart_gets_its_retained_result`, `the_same_invocation_is_answered_the_same_way_after_a_restart`, `a_caller_bound_on_a_node_that_is_behind_is_admitted_not_refused`, `a_retry_after_unknown_submits_the_same_invocation_again` |
| O10 | Retire only what nothing can still ask for | Retry floor; checkpoint floor | A floor advancing | A stale retirement never lowers a floor; a floor is certified by a majority of promises and fences what it covers | `a_stale_retirement_never_lowers_the_floor`, `retired_or_unknown_sessions_and_retired_sequences_never_execute`, `a_majority_of_promises_certifies_the_floor_a_missing_voter_would_have_blocked`, `a_delayed_message_cannot_revive_state_below_the_published_floor`, `a_proposal_that_acknowledges_a_different_floor_is_refused` |
| O11 | Publish nothing that is not durable | Storage coordinator | A failed sync or reopen | Fail-stop until a reopen succeeds; corruption quarantines and never recovers in place | `sync_failure_inside_a_write_panics_and_fail_stops_until_reopen`, `sync_error_is_indeterminate_and_the_crash_image_is_all_or_nothing`, `failed_reopen_quarantines_the_engine_until_a_reopen_succeeds`, `disk_quarantine_stops_serving_and_never_recovers_in_place` |
| O12 | Never hold two decisions for one command | Every voter | Facts that contradict what it committed, executed or answered | The voter stops and says what it compared | `a_voter_handed_other_facts_for_a_command_it_committed_stops`, `a_voter_handed_other_facts_for_a_command_it_retired_stops`, `a_pulled_command_executed_otherwise_stops_the_voter`, `a_late_release_that_contradicts_the_answer_is_refused`, `a_follower_restarting_from_a_cyclic_sync_row_stays_halted` |
| O13 | Never vote again under an identity whose state is gone | Operator, enforced by the harness and startup | A node directory without its state | Refused; reintroduction through membership (Section 5.4) | `a_voter_whose_state_is_gone_is_refused_not_initialized_again`, `another_manifest_quarantines_rather_than_reinitializing`, `a_pinned_node_without_its_journal_quarantines` |
| O14 | Establish a leader | Each voter's election schedule; the leader's re-ask for a lost Sync | No link to the leader it promised, no leader, or a Sync lost to a voter that promised | A jittered wait per voter before campaigning, doubled to a ceiling while campaigns produce no leader; a promise counts as a leader only until the ceiling; a campaign still under way at the ceiling is replaced, and asks again, on the re-send interval, each voter that has not promised (task-d82). A voter that promised but has not voted is sent `NewLeader` each re-send tick, repeats its promise while unsynchronized, and is answered with the Sync | `two_survivors_of_one_failure_do_not_campaign_at_the_same_instant`, `campaigns_that_produce_no_leader_back_off_to_the_ceiling`, `a_voter_whose_promise_does_not_synchronize_campaigns_after_the_ceiling`, `a_late_voter_whose_sync_was_lost_is_sent_it_again`, `a_campaign_time_voter_whose_sync_was_lost_is_sent_it_again`, `a_campaign_asks_again_for_the_promises_that_have_not_arrived`, `a_leader_killed_and_started_again_at_once_serves_again_within_seconds` |

Three rows are narrower than their obligation. O10 covers a voter behind
a floor only up to refusing what it cannot prove, and has two halves
still owed: stopping at the floor needs the durable rows below it
trimmed, which is task-d27's second part (the first trims nothing yet),
and bringing that voter back from behind a floor that has moved on is
task-d32. O12's stop is shown surviving a restart only for a recovery
cycle; for the other stops that is task-d13's. O11 is shown on
the journal, the engine and the composed node; a failed barrier
stopping a voter inside a running domain is exercised by the mixed-fault
qualification (task-64), not by a unit test.

**What makes the outstanding work finish.** The argument is conditional.
Suppose that from some point on faults stop -- no crash, no partition,
messages between up nodes delivered within a bound -- a majority of
voters is up with its state, and admission pauses. Then:

1. The outstanding work is finite. Admission is paused, the collector
   bounds its pending entries, and each voter's table is bounded by its
   capacity; retirement and catch-up only shrink it.
2. A leader is established (O14). Election waits are jittered per voter
   and bounded, doubling to the ceiling, and start only without a live
   leader; a voter linked to its leader never campaigns. With messages
   timely, one campaign completes its recovery reports from a majority
   and installs one Sync (O5, O6); a Sync lost to a voter that promised
   is sent again on its repeated promise (O14). Two conditions in the code carry
   this step. A promise counts as a leader only until the ceiling, so
   stability needs the candidate to bind its Sync within it, which the
   bounds on reports and Syncs give (task-d05, task-d20). And a campaign
   still under way at the ceiling is replaced, which frees one whose
   reports or payload answers never come. Then a voter linked and
   synchronized is led, and a led voter does not campaign.
3. Every admitted command is decided. The leader resends each proposal
   until every up voter voted (O4); votes are published once durable
   (O3); the collector re-offers what the leader has not seen (O1). A
   decision needs only a majority, which is up.
4. Every decided command executes everywhere up. A committed prefix
   executes in the decided order (O7); a voter missing a dependency or
   past its table is brought back by catch-up (O8).
5. Every caller gets an answer. The collector answers from the release,
   or from the durable record when the release is lost (O2, O9); a
   caller that lost its collector resolves from the record, and a
   retired sequence is answered retired (O10).

Each step discharges finitely many obligations with a bounded number of
retries once faults stop, so the whole completes. Nothing here holds
while faults continue: an adversary that keeps deposing leaders can keep
every ballot from completing, as for any consensus protocol. The
simulator's progress oracle (task-d33) turns this into a check: a
budget, after the faults stop, within which the outstanding work must
finish.

<a id="s6"></a>
## 6. KV, transactions, Kine, observers and watches

<a id="s6-1"></a>
### 6.1 Public API

Expose native `coord.v1` commands over postcard/QUIC, a Rust SDK and `coordctl`. Names below are typed commands, not gRPC services. Kine implements the tested Kubernetes subset through a registered native backend, not SQL emulation. A parallel Rust etcd gRPC server is not a v1 requirement.

Every operation belongs to one domain. Kine binds an endpoint to one domain and cannot combine revisions from several. Native clients may use richer transactions and leases than the selected Kine bridge.

| API | Contract |
|---|---|
| Range | Exact key or half-open interval, latest linearizable by default, explicit historical revision, bounded pagination |
| Put | Create/update, optional prior value and lease attachment, consistent create/mod/version metadata |
| DeleteRange | Atomic bounded deletion with optional previous values |
| Txn | Compare version/create/mod revision/value/lease; execute exactly one success/failure branch atomically |
| Watch | Ordered resumable revision history, atomic revision batches, compaction and slow-consumer errors |
| Compact | Ordered MVCC retention floor; physical maintenance follows asynchronously |
| LeaseGrant/KeepAlive/Revoke/TimeToLive | Section 7 |
| Identity/session/membership | Explicit native operations, not approximated via etcd username/password |

Initially exclude nested transactions and multiple writes to the same key within a transaction. Reject unsupported requests explicitly instead of silently altering them. The selected etcd field semantics are the reference for supported behavior, not full compatibility. [S4]

<a id="s6-2"></a>
### 6.2 Atomic application and revisions

Evaluate comparisons against one state snapshot. Validate the selected branch, permissions, quotas and bindings before any mutation. A branch changing KV receives one revision; read-only/no-op outcomes do not. A same-value Put is still a mutation. Delete finding no keys is not.

Lease administration, reads and policy/session updates advance execution without necessarily changing KV revision. Revocation/expiration deleting attached keys uses one revision for the whole set. Store `{key, value, create_revision, mod_revision, version, lease_id, lease_generation}`. Attach/detach/rebind are deterministic state transitions, not a frontend's cached key list.

<a id="s6-3"></a>
### 6.3 Reads and pagination

A complete current read is served by the leader read barrier, or as an ordered command. The ordered command stays available, and it is the fallback for every case the barrier does not serve. Local leader belief, heartbeat success and application leases are not current-read authority. A confirmation round started after the read arrived is (task-d50). The later ReadFence path in Section 6.9 establishes a request-bound execution point for an observer, and checks applied state and authorization.

The leader read barrier serves a Range without an explicit revision, and a transaction with no compares and no failure branch whose every branch is such a Range (task-d83). Such a transaction reads its keys and decides nothing; the ordered path would execute its success branch over one state and record no write. Anything else in a transaction, a compare, a failure branch, a write or a historical Range, stays ordered:

1. **Routing.** The frontend sends the read to the leader of the ballot it follows (`ReadV1`, below). A frontend that follows no voter's ballot sends it as an ordered command.
2. **Read index.** When the read arrives, the leader records its read index: the next sequence number of its ballot. A leader that has proposed nothing in its ballot, or is not leading, refuses.
3. **Confirmation.** The leader asks every voter whether its promise is still the leader's ballot. The round is started after the read arrived, and one round answers every read that arrived before it started. The round confirms once a slow quorum, the leader included, answers yes. A voter answers yes only while its promise is that ballot with no higher promise in flight.
4. **Execution point.** The leader waits until every proposal of its ballot below the read index is executed, and until a view it can read reaches the position it had executed when that held. The view is the projection's snapshot with the groups in flight laid over it (`Applier::read_view`), as far as a release may disclose them: through the last one in the journal, or, where the domain releases at execution (Section 4.5, task-d90), through the last one executed. So a read never waits for a projection commit, nor there for a journal append, and shows nothing a release of the same command would not.
5. **Evaluation.** The leader plans the read with the ordinary planner over one gated snapshot at or past that position. It answers with the same response bytes the ordered path would record. The frontend's output gate authorizes them as it authorizes any read output.

A leader that is deposed, a round that does not confirm in time, a deadline, or a view the planner refuses each return the request to the ordered path. The answer is never a weaker one.

Why the barrier is linearizable. Let W be a command whose response completed before the read R reached the leader, and let b be the leader's ballot. R must read a state in which W is executed.

- **W was learned in ballot b.** Every command of b is proposed by its leader: a slow decision needs the leader's sequence number, and a fast one needs a fast quorum on the leader's path. W was proposed before it completed, so its sequence number is below R's read index, and R waits for it to execute.
- **W was learned in an earlier ballot.** The dependency chain is total (task-d06), and recovery puts every command learned earlier ahead of the ballot's first proposal. A read index above zero makes R wait for at least one proposal of b, and so for W.
- **W was learned in a higher ballot b'.** A quorum promised b' before W completed, so before R arrived. R's round started after that, and its quorum intersects that one in a voter whose promise is already b', which never answers yes for b.

R reads only executed, and so learned, state. A command concurrent with R may or may not be in it, as in any linearizable read. A read-only transaction is one R over many keys: every branch is planned over the same snapshot at the same execution point, so the argument, which is about the point R reads at, holds for it as for one Range. This is the argument Section 6.9.1 asked of a ReadIndex adaptation. Its evidence is task-d50's: a linearizability check of a register history under faults, and the Jepsen client's.

Historical pages hold one logical revision across pages. A future revision is a defined error or bounded wait; missing compacted history returns Compacted. Pagination does not pin a physical snapshot forever. A weaker stale-data read must be explicit and still requires fresh authorization under the strict profile. Stale data never authorizes stale policy decisions.

<a id="s6-4"></a>
### 6.4 Watch and output authorization

Only irrevocable application produces events. Preserve complete revisions and deterministic within-revision order. Cursor inclusive/exclusive conventions are translated explicitly. Progress states every relevant event through its revision has crossed that watch's delivery ordering point; it neither proves cluster freshness nor makes a watch linearizable. [S3]

Bound buffers and close slow consumers with a resumption requirement. Do not silently skip changes or expose half a transaction/lease revocation. Admission limits ensure each logical revision fits the supported atomic-event budget even when transport chunks are needed.

**The retained strict authorization profile authorizes each selected output batch against an ordered authorization barrier.** Share a barrier only among batches already selected for that check, not as an indefinite lease. This prevents isolated frontends/observers from making new permission decisions from stale policy. Previously authorized bytes may arrive after revocation because the network cannot recall them. Observer policy/session replay and subscription admission are additional safeguards, not a replacement for this per-output requirement.

**A voter's barrier is bounded in staleness (#312, #320).** A voter's frontend reads the barrier from that voter's own store, and a voter cut off from the domain, or behind it, has not applied everything the domain decided, revocations among them. So its policy answers only while it has confirmed, within an allowance (`[limits] max_policy_staleness_millis`, 5 s by default), that its store holds everything the domain had committed. The voter asks the leader of the ballot it follows every half allowance. The leader answers as it answers a current read (task-d50): once a round started after the ask arrived has confirmed its ballot and everything it proposed below its read index has executed, it answers with the position it has executed through. Everything the domain committed before the ask reached the leader is at or below that position, in the one execution order every voter shares (task-d06). Once the voter's committed projection has reached that position, the ask's send time is its stamp, and the policy answers while the stamp is within the allowance. Where the voter's journal already holds that position and only a projection commit held for a larger one (task-d86) stands between, the voter asks for that commit, as a read held at the barrier does. Both ends are the voter's own clock; no clock is compared across nodes. A leader with nothing proposed in its ballot has no read index, so it takes its lease authority again to propose. Past the allowance the barrier is stale. That is neither a grant nor a denial, and nothing is disclosed on it: a bind is refused as unavailable, output is held as pending, and a watch closes as source-lost at the last revision it gave. Nothing is revoked: the caller may present its credential again, to this voter later or to another. A barrier the store cannot read still denies. The rule is the same after a heal or a restart: a voter that has no stamp since it started, or whose store has not reached its latest answer, answers nothing from its policy. A process with no voter follows no ballot, has no one to ask, and is never fresh: it refuses every bind.

**What the bound leaves (#320).** The allowance is measured on the voter's monotonic clock, which does not advance while its host is suspended or its VM frozen. A voter resumed after a freeze of any length answers from its policy for what was left of one allowance when it froze, at most the allowance (5 s by default), and then answers nothing until a new ask is confirmed. Alpha accepts that residual; there is no clock that counts suspended time. A leader holds an ask at most 1 s (the read barrier's wait) and then refuses it as expired. It holds at most 256 asks at once, and at most 4 from one connection or from its own voter. Only about three of a voter's asks can still make it fresh at any time (the ones sent now, half an allowance ago and an allowance ago), so 4 leaves each voter room of its own: a connection that floods asks fills only its own four places, and it takes 64 such connections, not one, to push other voters to `Busy`. Past either cap, and after any refusal or lost ask, the voter asks again at an eighth of the allowance. A stale bind is refused before the credential is read, and the connection closes as `Rejected` with the reason "bind unavailable", which says nothing about the credential: a client keeps it and binds again later or elsewhere. A good credential whose session the domain hasn't decided yet, as while another connection creates it, is told the same (task-d161). Every other refused bind closes with "bind refused", and a client drops its credential. The bound holds only once every voter runs a build that has it. A build without it does not know the ask's frame kind, so a leader on that build closes the link the ask came on, and a voter that has the bound under such a leader never stamps: it stays stale and refuses every bind, which fails closed. A voter without the bound answers from its own store as before, without a bound. So voters move to a build with the bound together, not in a rolling upgrade.

**A past invocation waits for a cut (#312 finding 1, task-d145).** The allowance bounds how stale a voter's policy may be when it answers, and that suffices for a live result, which the caller asked for before it was produced. It does not suffice for an answer read from what an earlier invocation produced: a retry or a `ResolveRequest` answered from the retained result, the collector's or the store's, and a watch's replay of history below the frontier. A revocation the domain completed before such a request arrived could be up to an allowance away from this voter's policy, and the answer would disclose to a caller its policy no longer lets read it, though nothing about the request was in flight when the revocation completed. So a voter answers such a request only past a cut: once its store has reached the answer to a freshness ask sent at or after the request arrived. Everything the domain committed before that ask reached the leader is then in its policy, that revocation among it. A request that wants a cut makes an ask due at once rather than at the next half allowance, so on a healthy domain the wait is one ask's round trip and the projection commit that carries its answer. The request is handled again once the cut is reached, under the policy as it is then, and nothing read at its arrival is kept. A voter cut off from the leader takes no cut; once the allowance from the request's arrival has run its policy is stale, and the request is handled as a stale voter handles one: output pending. A watch is closed as source-lost before it gives anything, naming the revision before its start, whether or not anything it matches has happened. A request whose result is still being collected waits for it as a live result does, and a watch that starts at the frontier replays nothing, so binds, live results and live watch output keep the allowance's bound alone. A process with no voter is never fresh and takes no cut.

<a id="s6-5"></a>
### 6.5 Retries and ambiguous outcomes

Persist session/client-instance identity and request sequence for transport retries; reuse the same logical key and payload. Return the stored logical result only after current authorization to retrieve it. Reauthorize ResolveRequest and cached results; a later denial does not undo the earlier operation.

Retain an acknowledgement floor and bounded outstanding results for concurrency. Advance the floor only after all results through that sequence are received. Requests at/below retired floor are TooOld, never new work. Session IDs are not recycled. Closed/reclaimed or unknown sessions fail closed.

Only an admitted request moves the floor, by at most `MAX_RETIRE_PER_COMMAND` (64). So a client instance that gets more than a window and that bound past its floor is refused for good, whatever it acknowledges. An outage takes it there, through requests that it gave up on, and so does one slow request that holds the contiguous prefix while the others go on. The refusal is final for the command, which changed nothing, so the client issues the operation again as a new client instance of the same session, which has a floor of its own. The Kine backend does so on the first such refusal. It also takes a sequence only once it has a place in its pool to send the request in, so that a queue at the edge can't use up the window. [`spec/tla/ClientWindow.tla`](../../spec/tla/ClientWindow.tla) checks that a client can then always write again.

Timeout means unknown outcome, not abort. Kine preserves one native identity per backend invocation across its own retries. Without a stable upstream identifier or persisted mapping it cannot infer that a new API-server RPC after adapter crash is the same invocation. Do not promise exactly-once behavior across that boundary; conditional operations and revision checks remain essential.

<a id="s6-6"></a>
### 6.6 Direct Kine integration and exact compatibility behavior

The compatibility reference is `k3s-io/kine@746ef418669e2131e1d4447024ac7489ee2bb5d0`; it is not a claim of newest or certified release. Select a full production Kine/Kubernetes pin in CI. The factory returns `server.Backend`; register a proposed `coord://` driver in a Kine build containing the adapter. A changed DSN alone cannot add a driver to an unmodified binary. [S19-S21]

The Go adapter uses native QUIC, restricted versioned postcard schemas and the trusted collector contract. quic-go supplies streams, not arbitrary Serde interoperability. Rust encoding and frozen cross-language vectors are normative. Replica consensus, storage and authentication remain Rust. [S17, S26]

| Backend surface at reference pin | Native mapping and requirements |
|---|---|
| Start | Connect, validate domain/capabilities, acquire WIF session, initialize watch/catch-up and any health keys idempotently; no voting admission |
| Get/List/Count | One appropriately authorized revisioned read with range/limit/historical/keys-only semantics; return safe data/revision together, not mandatory follow-up CurrentRevision WAN call |
| Create | One create-if-absent command; revision and TTL attachment atomic; exact duplicate-key result |
| Update | One compare-mod-revision-and-update including TTL replacement; mismatch/success metadata from same execution point, no remote pre-read |
| Delete | One conditional deletion retaining zero-revision, absent-key and mismatch distinctions |
| Watch | Push replay/live stream with filter/previous-value/current/compacted metadata and explicit failures; no SQL polling |
| CurrentRevision/WaitForSyncTo | Authoritative frontier and synchronized adapter delivery pipeline; never progress over missing events; cancel waits according to the selected interface |
| Compact | Ordered retention and bridge compaction conventions; preserve needed history or terminate affected watches, not consensus GC |
| DbSize | Defined domain storage accounting, not fictitious SQL or unrelated node totals |

Test actual server handlers as well as signatures: nil versus existing rows, error fields, response revisions, health keys and synthetic compaction-key behavior are observable. The interface is not the whole specification. [S20, S23, S24]

At the reference pin LeaseGrant returns requested TTL as apparent lease ID; keepalive/revoke/time-to-live/enumeration are unsupported, and the conventional log-structured backend has a separate TTL worker. [S22, S23] Interpret Kine `lease` as `ttl_seconds`. Positive TTL creates/replaces a hidden private per-key native expiry binding atomically with create/update. Derive hidden identity from the stable request; return the Kine-facing TTL, not hidden ID. Zero removes the compatibility binding. Never attach unrelated keys with TTL 60 to native lease ID 60.

Expiration is an authoritative conditional command matching binding generation and expected key mod revision. Replacing/refreshing the key invalidates old candidates. Apply conservative recovery rearming from Section 7; no unconditional local Kine deletion or separate lease-grant WAN call before Put. Full native leases remain available independently; expanding the etcd lease API is separate scope.

All adapters see the same domain revision history. Initial list, next watch, reconnect and compaction must be gap-free. Patch/audit the selected bridge rather than claiming native push makes progress correct. Reserve the backend domain for one Kubernetes storage installation. Direct application access cannot bypass reserved-keyspace/schema assumptions; Kubernetes end-user authorization remains the API server's responsibility.

Compatibility qualification uses a real pinned API server: CRUD/CAS races, stale resource versions, pagination, list/watch, progress, compaction, event TTL, watch-cache/adapter restart, QUIC reconnect, regional outage and restore. Differential-test only the promised subset and document deviations. Kubernetes leader-election Lease objects are ordinary stored objects, not proof of etcd lock/lease support.

<a id="s6-7"></a>
### 6.7 Finalized replication and observer lifecycle

<a id="s6-7-1"></a>
#### 6.7.1 Separate local recovery from exported history

A local recovery journal contains node-specific promises, votes and unresolved state and differs between replicas. It is not an observer changefeed. Observers consume immutable finalized domain execution results and deterministic common-state deltas, ordered by established execution position. No speculative values or another voter's private obligations are exported as shared state.

A KV watch is not a complete state-transfer format: policy, sessions, leases, retries and configuration can change without KV revision. Define bounded `FinalizedFrameV1` with:

| Field | Meaning |
|---|---|
| Cluster/restore identity, DomainId | Prevent mixed deployments/tenants |
| Epoch and handoff link | Authorized membership provenance |
| Execution position, previous digest | Contiguous established history including non-KV operations |
| Command identity, result digest | Immutable established outcome |
| Versioned deterministic common-state delta | No source-private promise |
| KV revision and complete event batch | Only the operation's specified revision change; entire revision |
| Policy/session changes | Ordered permission and revocation handling |
| Retention/compaction information | Explicit floors and replay availability |
| Schema/integrity metadata | Corruption, lineage and interpretation checks |

Bound nested allocations as well as frame size. Chunk large frames only with bounded assembly; publish nothing until full validation and atomic application. A digest chain detects inconsistency but is not a Byzantine quorum certificate; sources remain trusted role principals.

<a id="s6-7-2"></a>
#### 6.7.2 Establishment and publication

Export only frames supported by complete learning, closed dependencies, durability, execution and authorization. A collector's fast result does not permit a lagging source to invent an execution position; learn/recover evidence first. Export may lag mutation completion and is measured separately. Source/observer readiness never becomes an additional write-completion gate.

An observer atomically installs state, complete events and execution/revision frontier, publishing only from a recoverable finalized view. A nondurable event relay can be a disposable cache, but after restart must reacquire a validated frontier and cannot advertise durable resumption it does not provide.

<a id="s6-7-3"></a>
#### 6.7.3 Snapshot, catch-up and source switch

Lifecycle: Authorized → Installing → CatchingUp → Serving, with ReinstallRequired, Draining and Quarantined states. Sources reserve bounded suffix retention at a consistent established snapshot. Validate origin, epoch/lineage, format, digest, execution position, KV revision, compaction floor and capability before inactive-generation installation. Follow strictly after its boundary.

A new source must agree on lineage and the last complete frame digest. Do not resume at its latest head or ignore a prefix mismatch as a duplicate. If history was compacted or a bounded reservation expired, reinstall from a validated snapshot. Slow observers do not pin retention indefinitely.

A full MVCC observer follows all common-state transitions. A prefix-filtered relay serves only its declared event capability, not arbitrary historical reads or promotion readiness. Importing current KV does not reconstruct voter promises.

<a id="s6-7-4"></a>
#### 6.7.4 Retention, distribution and capacity

Separately bound source suffix history, observer MVCC/events, subscription queues and semantic protocol state. Source log truncation does not wait for the slowest observer. Under pressure reject attachment, close with explicit resume/reinstall requirements or backpressure before admission; never silently omit data in a live established stream.

Use bounded fan-out regional relays, loop-free source choices, health/backoff and per-domain budgets. Relay/observer acknowledgements are flow control, not votes or read-freshness evidence. Registry updates may be durable management commands but do not change voting epoch. Promotion is an explicit membership transition.

<a id="s6-8"></a>
### 6.8 Kine routing, continuity and progress

<a id="s6-8-1"></a>
#### 6.8.1 Routing policy

| Operation | Initial route | Qualified extension |
|---|---|---|
| Mutations, CAS, compaction, native renewal | Trusted collector to voters | Same authority with safe pipelining/batching |
| Current read/CurrentRevision | Leader read barrier (Section 6.3), falling back to an authoritative ordered command | Request-bound ReadFence plus observer snapshot |
| Historical Get/List/Count | Capable observer with required permission/history | Load-aware source selection |
| Watch/event following | Regional observer/relay with voter-backed fallback | Bounded relay trees and source failover |
| Kine TTL expiry | Conditional authoritative command | Never local unconditional delete |

Source choice considers locality, capability, lag and retained history. Fall back explicitly, not by returning stale data for a current read. Watch-only relays may pair with a list served elsewhere; physical endpoint identity is less important than the shared revision contract.

<a id="s6-8-2"></a>
#### 6.8.2 Replay-to-live continuity

A list snapshot at R must be followed by all required later events under tested inclusive/exclusive conventions at each layer. An observer behind R catches up; it does not skip to an available head. Missing compacted history produces Compacted so the caller can reconstruct state.

Provide an atomic replay/live registration boundary or subscribe first and filter replay overlap. Preserve complete revisions during chunking and source failover. Reconnect from the last complete delivered revision. Uncertain send outcomes may cause internal replay; adapter revision/dedup rules prevent externally illegal gaps/order.

<a id="s6-8-3"></a>
#### 6.8.3 Ordered progress

Keep source-finalized, observer-applied, Kine-processed and per-watch-delivered frontiers distinct. `progress_revision <= delivered_complete_revision`. A filtered watch can advance without matching changes only after complete source history was processed through that point. The last matching object's mod revision is not the frontier.

Place progress markers behind the covered events through replay, filtering, queues and gRPC output. A separate progress goroutine must not overtake events. A source head or connection heartbeat is not downstream progress. Cancellation, source replacement, credentials and compaction unblock pending waits. Preserve the strict output-authorization barrier; progress cannot bypass it.

<a id="s6-8-4"></a>
#### 6.8.4 Pin-dependent interface and cancellation

The reference Kine pin exposes `WaitForSyncTo(revision)` without context/error and watches with event slices. The `master` source inspected on 2026-09-17 instead exposes `EventBatch.CurrentRev`, ListStream and a changed Watch signature, without the old wait method. [R5, R6]

Do not combine incompatible interfaces. The implementation selects a full commit, records any small fork patch and freezes Go fixtures. At the old pin make synchronization cancellable/error-aware; at a newer pin bind markers to the actual batch/progress bridge and audit filtering/delivery. A newer pin is a named compatibility change with real API-server tests.

Neither inspected Backend read signature carries the etcd Serializable flag directly. Provide the stronger current-read contract unless a reviewed edge change propagates weaker-read intent. A positive historical revision does not remove authorization requirements.

<a id="s6-9"></a>
### 6.9 Observer reads and authorization

<a id="s6-9-1"></a>
#### 6.9.1 Historical and current read execution

Historical reads require the observer to have the necessary established execution frontier and retained MVCC, and to return a consistent snapshot including Count, range limits, pagination and keys-only behavior. Its local latest value is not proof of freshness.

For later current-read offload to an observer, submit a real ordered ReadFence after invocation. The leader read barrier of Section 6.3 is the SwiftPaxos adaptation of Raft ReadIndex, with its argument there and its own evidence (task-d50). It serves at the leader only, and it is no observer's authority. Bind origin/domain, execution position, KV revision, invocation, range/options/scope, authorization decision and schema. Wait for that execution frontier, then read the certified snapshot revision. Pin needed history for a bounded request or fail/reissue an authoritative fence if compacted. Do not return newer data with an older header. Policy state is ordered by execution even when KV revision did not advance.

This retains WAN freshness coordination while moving bulk scan/data serving regionally. Future fence batching needs a precise temporal cut; an old fence cannot serve a later invocation. The initial full ordered-read path remains available.

<a id="s6-9-2"></a>
#### 6.9.2 Permission and connection lifetime

New reads/subscriptions require an authoritative request-bound permission decision. External token validation alone cannot bypass replicated session/policy revocation. Process common-state authorization transitions in order; source switch or reconnect cannot reset revocation history. Long-lived connections expire and reauthenticate, and an isolated observer cannot mint/refresh authority from stale policy.

Initial Kine domain authorization does not imply a new IdP exchange for every event. External validation, ordered domain permission decisions and event delivery are separate. Do not replace strict ordered rules with undocumented time caches.

<a id="s6-9-3"></a>
#### 6.9.3 Preserved strict output profile

The observer admission/replay rules above do not supersede Section 6.4's existing per-selected-output-batch authorization barrier. This consolidation explicitly preserves that requirement instead of silently choosing a weaker interpretation. Observer offload moves history, filtering and delivery capacity; it does not remove that authorization-control path. Credentials, snapshot access, role scope and audits remain security qualification requirements.

<a id="s7"></a>
## 7. Leases, expiration and external fencing

<a id="s7-1"></a>
### 7.1 Replicated lease model

Store lease ID, generation, owner principal, granted TTL, renewal sequence and attached-key accounting. Do not recycle ownership IDs/generations. Native KeepAlive is a replicated renewal, not a leader-local promise. Successful response has KV-write durability. Batch renewals only while each response waits for establishment; one retry cannot repeatedly extend a lease.

Ownership belongs to a principal, not a QUIC session/token/connection. An authorized newly authenticated session can renew; logout does not automatically delete every principal-owned lease. Explicit revocation or inability to renew determines lifecycle. Kine private TTL bindings are the distinct mapping in Section 6.6.

<a id="s7-2"></a>
### 7.2 Time and expiry authority

The recovered leader schedules expiration under a replicated LeaseAuthorityEpoch. Timers are scheduling hints, not permission to mutate deterministic state. After recovery establish a new authority epoch and conservatively arm surviving leases for full granted TTL from observation of recovered state. After observing a committed renewal, rearm from that observation point. This permits late expiry and avoids comparing monotonic timestamps from different processes.

Assume a documented maximum fast clock-rate error rho. To wait at least TTL real seconds after an anchor, wait at least `(1 + rho) * TTL` local units. Anchors are no earlier than observed committed grants/renewals. Detectable anomalies suspend expiration and force conservative rearming. Arbitrary undetectable clock violations are outside the real-time guarantee.

TTL is anchored to operation linearization, not receipt of a delayed reply. A reply does not give a fresh full TTL at arrival.

<a id="s7-3"></a>
### 7.3 Conditional expiration

```text
ExpireLease(lease_id, lease_generation, expected_renewal_sequence,
            lease_authority_epoch)
```

Apply only if all fields match. Renewal ordered first makes old expiry a no-op; expiry first makes later renewal LeaseNotFound. A former leader's epoch is rejected after a successor authority is established. Without quorum neither expiry nor renewal succeeds; conservative rearming can delay cleanup after recovery.

LeaseTimeToLive obtains existence/generation/granted TTL authoritatively. Remaining time is a separately labeled scheduler estimate with authority/observation context, not replicated ownership proof. It may be absent or increase after failover. No local clock is consulted inside deterministic application to manufacture identical results.

```mermaid
stateDiagram-v2
    [*] --> Active: Committed grant
    Active --> Active: Committed renewal increments sequence
    Active --> Candidate: Local timer eligible
    Candidate --> Active: Newer renewal wins ordering
    Candidate --> Expired: Matching expiration commits
    Active --> Revoked: Explicit revoke commits
    Candidate --> Revoked: Explicit revoke commits
    Expired --> [*]
    Revoked --> [*]
```

Cap attached-key count and total atomic deletion/event bytes. Recheck on later value growth, not just attachment, so leases cannot become unrevocably large.

<a id="s7-4"></a>
### 7.4 Locks and fencing

Acquire a lock by an atomic transaction creating an absent ownership key attached to a lease; use that acquisition's creation revision as fencing sequence. The external resource persists its accepted high-water mark and rejects older ownership. Token scope is `(cluster_identity, domain_id, acquisition_revision)`; unrelated UUIDs are not ordered to compare restored clusters. Restore requires an explicit external fencing-domain transition rejecting old tokens.

Leases do not stop paused processes, terminate writers or retract previously issued external requests. Clients stop new protected work when ownership is uncertain; downstream enforcement is required wherever stale actions are unsafe.

<a id="s8"></a>
## 8. Human sessions: OIDC browser and device login

<a id="s8-1"></a>
### 8.1 Service-owned authentication

Deploy regional `coord-auth` as an OIDC relying party to configured IdPs and issuer of service-specific sessions. The CLI is a public client without a client secret/static root token. Use maintained OAuth/OIDC libraries and interoperability tests, not bespoke token cryptography. Browser login uses external browser, authorization code and PKCE. [S6-S8]

Provide the CLI-facing device grant. The verification page can authenticate through upstream OIDC even when the upstream has no device endpoint. Implement standard approval/polling/expiry/single-use semantics, not pasted provider tokens. [S9]

```mermaid
sequenceDiagram
    participant CLI as coordctl
    participant Browser as System browser
    participant Auth as coord-auth
    participant IdP as External OIDC provider
    participant Store as Replicated session state
    alt Browser login
        CLI->>Auth: Start service authorization with PKCE
        Auth-->>CLI: Service authorization URL
        CLI->>Browser: Open URL
    else Device login
        CLI->>Auth: Device authorization request
        Auth-->>CLI: Device code and verification details
        CLI->>Browser: Display or open verification URL
    end
    Browser->>Auth: Authenticate and approve client
    Auth-->>Browser: Redirect to configured IdP
    Browser->>IdP: Authenticate and consent
    IdP-->>Browser: Redirect with code and state
    Browser->>Auth: Upstream callback
    Auth->>IdP: Redeem upstream code
    Auth->>Auth: Validate transaction and OIDC result
    Auth->>Store: Record approved grant
    Store-->>Auth: Durable pending grant
    alt Browser login
        Auth-->>Browser: Redirect with one-time service code
        Browser->>CLI: Registered loopback callback
        CLI->>Auth: Redeem service code with verifier
    else Device login
        CLI->>Auth: Poll with device code
        Note over CLI,Auth: Honor pending and slow_down intervals
    end
    Auth->>Store: Consume grant and create session atomically
    Store-->>Auth: Durable authorization
    Auth-->>CLI: Service token and permitted refresh token
```

Identity endpoints use HTTPS; session-store commands use native internal transport. Credential release waits for durable single-use transitions. Retrying cannot create unrelated grants. CLI/broker PKCE and broker/upstream OIDC have distinct state, redirect and code bindings. Never reuse upstream codes as service codes. Polling retains all denial/pending/expired states; the diagram shows success. Later native operations reuse credentials without interactive work.

<a id="s8-2"></a>
### 8.2 Validation and credential storage

Pin allowed issuers/registrations. Validate algorithms, signature, issuer, audience, expiry and applicable nonce/authorized-party rules. Use transaction-bound state, exact redirects and PKCE S256; avoid implicit and password grants. Browser loopback listener binds loopback only and checks expected callback. Device UI displays cluster/privileges and recognizable client details; rate-limit code attempts and respect slow_down. [S6-S9]

Store refresh secrets in supported OS secure stores. Redact from arguments, logs, shell history, traces and dumps. Access tokens are short-lived; refresh rotates with reuse detection and absolute session lifetime. High-risk administration requires recent IdP authentication.

Confidential broker authentication, when needed, belongs in protected broker storage; prefer non-exportable signing/private_key_jwt where supported. IdP secrets never belong in CLI/application config. Avoiding static user credentials does not remove root trust or registration provisioning.

<a id="s9"></a>
## 9. Workload identity federation and authorization

<a id="s9-1"></a>
### 9.1 Token exchange

Expose RFC 8693 exchange of an external assertion for a cluster-specific access token. KV endpoints do not accept arbitrary external JWTs. [S5]

```mermaid
sequenceDiagram
    participant W as Workload
    participant I as Configured identity issuer
    participant STS as TupleSky STS
    participant S as Replicated policy and sessions
    participant API as Regional API
    W->>I: Assertion for exchange audience
    I-->>W: Short-lived assertion
    W->>STS: Exchange with resource and scope
    STS->>STS: Verify issuer, key, audience, claims and time
    STS->>S: Authorize mapping and create scoped session
    S-->>STS: Durable session grant
    STS-->>W: Service access token
    W->>API: Authenticated operations
```

Initial adapters support configured OIDC JWT issuers, including audience-bound projected Kubernetes service accounts and GitHub Actions assertions with constrained repository/workflow claims. Signed cloud API identity requests require separate verifiers/replay/audience designs; do not label all cloud identities JWTs. [S10, S11]

Workloads get no long-lived refresh secret; reacquire external assertion and exchange. Token lifetime is capped by policy and remaining assertion validity. SDK providers handle rotating token files, cached expiry, single-flight refresh, jitter and failures. Environment configuration names paths, not bearer contents.

<a id="s9-2"></a>
### 9.2 Trust and permission rules

A rule binds configured issuer, allowed subject-token type, exact audience, required claims, destination principal, resource scope and maximum lifetime; deny by default. Human identity is `(issuer,subject)`, not mutable email. Workloads constrain stable platform identities: immutable GitHub owner/repository IDs and approved workflow/environment; intended Kubernetes issuer/namespace/account and a specific instance for node enrollment. [S6, S10, S11]

Policy covers principal/action/namespace/key interval. Range permissions contain the full interval. Transactions require permission for comparisons and the selected branch. Attachment, inspection, renewal and revoke have explicit lease permissions; binding cannot indirectly grant deletion of protected keys.

**An operator ends a session at the leader (task-d157).** `coordctl session revoke <session>` reaches a voter through its admin socket, and `coordctl session list` shows what there is to revoke. A follower refuses a revocation and names the leader, as it does a feature's activation (Section 13). The leader orders `RetireSession` as it orders an expiry: a command accepted with no admission, which no client's can be, and a frontend refuses one from a client before any voter sees it. It answers `ok` once its own store holds the retirement. From then on every command of the session that is ordered is refused, and a session ID isn't used again, so the credential that named it binds nowhere. A voter that has not applied the retirement yet may still answer the session's reads and live watches, for at most the staleness allowance (Section 6.4). An older build can't decode the command, so the leader orders one only while the feature `session-retirement` is active. Asking again is safe: the invocation is the session's own, so a session is retired once however often and through however many leaders it was asked for.

Separate actions/token purposes for KV, session/issuer administration, node enrollment, membership and recovery. Human/API tokens are not replica credentials, and node certificates are not permission for arbitrary public administration.

<a id="s9-3"></a>
### 9.3 Deterministic authentication boundary

Discovery, JWKS/introspection, randomness and wall-clock verification occur outside replicated execution. Submit a canonical trusted admission receipt carrying identity/relevant claims, issuer/rule version, scope ceiling and unique receipt ID, never raw bearer tokens. The state machine validates origin and current replicated policy before consuming it/creating a session.

What the boundary may attest, and what it may not, is a type distinction and not a runtime condition. Every receipt attests its verifier's own cluster and domain, the session it is about, the rule generation and ceiling relied on, a unique single-use receipt identity and the boundary's own admission tick. A receipt that is to *establish* the session it names attests, in addition, the principal the verified credential maps to under configured trust, the trust rule actually used and that credential's validity bound; the second set is a separate shape, so a receipt for submitting work under an existing session cannot carry a principal at all. Establishing needs an ingress with session-issuing authority, which is strictly narrower than one that may relay a client's work: being able to submit is not authority to originate an identity. None of it may be taken from a command payload, and the operation that consumes an establishment carries nothing.

The admission is part of what the accepted command durably is: it is recorded with the payload, and its digest is carried by every acknowledgement and bound beside the command in the dependency record, so no quorum can form across replicas that accepted one command as different session-creation facts. Command identity stays the retry key and the canonical request, so a retry under a rotated credential is the same command and its already accepted facts are not replaced by a freshly minted receipt. Consuming the receipt, creating the session, changing the grants it commits and binding the terminal outcome to the invocation happen in one batch, and no usable credential is released before that batch is durable.

A domain's genesis writes its initial trust rule and permission grants when its store is initialized, identically on every replica and without taking an execution position. A session exists only under a trust rule current policy holds enabled and permission is allow-only, so the first command that would write either would otherwise need a session that needs it. Everything after genesis is ordered replicated administration.

Session principal and scope ceiling are immutable. Refresh changes credential validity, not identity/ceiling; scope changes require another session. Bind requests to stable authorization context so token rotation does not alter replay. Expiration is admission-time I/O policy, not a branch on each replica's wall clock. Validly admitted in-flight work may finish later; ordered revocation can still deny execution at its position.

Tokens express privilege ceilings, not immunity from current policy. Store source rule/generation in sessions; disabling the rule invalidates its sessions by default. Signing-key rotation is distinct from rule revocation. External issuer account disablement is not instantly visible without explicit online/revocation integration.

<a id="s9-4"></a>
### 9.4 Issuer and clock failures

Fetch only configured endpoints; never dereference token-supplied jku/x5u/arbitrary issuer URLs. Bound caches, bodies, timeouts and unknown-key storms. Cached trusted verification has an explicit freshness limit. Unknown/unusable keys fail closed. Issuer outage blocks new exchange and eventually renewal, not every valid ordinary operation.

Offline JWT validation does not establish current Kubernetes bound-object existence. A policy requiring that uses TokenReview and accepts/tests its live availability dependency. Otherwise revocation visibility is bounded by credentials/service policy. [S10]

Use injected clock-health/uncertainty intervals for conservative admission validity. Inability to establish validity denies admission. This is separate from time-independent consensus safety.

<a id="s10"></a>
## 10. Node WIF, bootstrap and membership

<a id="s10-1"></a>
### 10.1 Credential issuance is not voting admission

Provision independently available WIF-capable node issuance, either existing integration or the separately deployable reference issuer sharing verifier code. It is an explicit deployment/M4 deliverable, operational before quorum exists. Verify workload identity and possession of a generated node key; issue short-lived cluster/domain/role-bound certificates. An enrollment rule names the one domain its certificates reach. A workload that serves two domains holds a rule for each and names the domain it asks for; a request that names none is refused when its rules reach more than one, so the domain a certificate reaches never depends on the order the rules are listed in. Section 3.4 extends this, not yet built, for a node that hosts several domains: the request lists the domains, each is granted only by that domain's own rule, and the leaf carries one identity for each.

QUIC peer voting requires normal client/server TLS checks plus matching node ID, key/generation and committed membership. A WIF JWT is not a TLS handshake; an eligible certificate does not enroll a voter. Client exchange and node enrollment have separate audiences/policies. A common service account cannot authorize arbitrary processes for one voter slot. Peer access is not a voter's name either: an observer's or learner's certificate whose node is a committed voter's is refused at any generation, because a voter's link and the provenance of every peer frame are keyed by the node's replica identity. The rule holds until a prepared transition names that incarnation: a successor staged as a learner under the voter's own name (task-d39) is the one exception, and the link key and the provenance role keep it from speaking as the voter. Provenance carries the role the handshake bound, and only a voter's frames reach consensus, catch-up, reads, floors and features, or count as a collector's evidence.

Intact-storage restart can rotate credentials without resetting history. Lost storage/new generation uses learner admission and handoff. Key changes require proof of possession. Orchestration/storage fencing prevent cloned independent processes from voting under one identity; WIF alone cannot.

<a id="s10-2"></a>
### 10.2 Genesis

Create one signed immutable genesis manifest binding cluster ID, initial voter IDs and key/generation, issuer roots, initial WIF rules, admin principal mapping, protocol/version policy and the replicated features active from genesis (task-d121). The manifest names those features by their stable names, and only a feature activated through a prepare marker may be named, with every feature it rests on. Each voter's initialization records them active, each with its marker, at the genesis configuration with every genesis voter as a reporter, so no activation round runs, and a later activation keeps them. A manifest that names none serializes, and so pins, as it did before the list existed. A manifest that names any carries protocol version 2, and one that names none carries version 1: each version has one meaning. A build from before the list accepts only version 1, so it refuses such a manifest at `init` and at start. It never drops the list and pins another digest beside voters that kept it (#329 review). The signer applies the same rule before it issues a manifest, so a feature-bearing manifest at version 1 is never signed, and the verifier takes the caller's supported versions explicitly. A restored successor's manifest also names the backup it restores, the abandoned cluster and the backup's root (task-d144), and carries protocol version 3, with or without features; only such a manifest carries version 3. Its voters are filled by `restore`, and by nothing else: `init` under it creates no store, and only finishes a restore that stopped before its pin, and `restore` under a manifest that doesn't name that backup is refused. So an `init`ed voter, which starts empty below the backup's boundary, can't be made under the successor's genesis, and a majority of them can't serve an empty state as the successor. A build from before the marker refuses version 3, rather than drop the marker and `init`. The features a manifest may name rest on the same table, `Feature::requires`, that a live activation is checked against, so the two ways a feature is turned on agree. Collect verified node identities/keys before signing and deliver the same manifest through deployment trust. No open enrollment, first-request admin or TOFU peer discovery.

Provisioning signer authorization may use existing OIDC/cloud identity instead of a static API root token, but protected trust anchors and signing authority remain necessary.

<a id="s10-3"></a>
### 10.3 Membership lifecycle and regional optimization

<a id="s10-3-1"></a>
#### 10.3.1 Separate ballot tuning from voter moves

First tune leader/fixed fast quorum among existing members using source-defined higher-ballot recovery; no bulk state moves or new membership epoch. This is not a client-local quorum rewrite, and its recovery pause must be measured.

Use voter changes for sustained geography, maintenance, capacity, evacuation or resilience needs. Enforce hard fault-domain budgets before latency scoring. Include client-to-voter and inter-voter paths, load, slow-path behavior and degraded-region cases. Use hysteresis, minimum residence, migration concurrency limits and operator approval initially; do not chase transient jitter.

<a id="s10-3-2"></a>
#### 10.3.2 Serialized sealed handoff

The first consensus composition is fixed-membership. Production membership is an explicitly modeled stop-and-transfer extension, not an ordinary KV config write or unmodified Raft joint consensus.

```mermaid
stateDiagram-v2
    [*] --> Stable
    Stable --> Preparing: Authorize successor and stage replicas
    Preparing --> Stable: Authorized cancellation before sealing
    Preparing --> Sealing: Staging readiness verified
    Sealing --> TerminalRecovery: Old quorum durably fenced
    TerminalRecovery --> Installing: Unique terminal certificate
    Installing --> Activating: New quorum durably installed
    Activating --> Stable: Successor serves
    Sealing --> HandoffRecovery: Coordinator fails
    TerminalRecovery --> HandoffRecovery: Coordinator fails
    Installing --> HandoffRecovery: Coordinator fails
    Activating --> HandoffRecovery: Coordinator fails
    HandoffRecovery --> Stable: Certified pre-seal cancellation
    HandoffRecovery --> Sealing: Partial seal requires reconciliation
    HandoffRecovery --> TerminalRecovery: Old quorum seal established
```

On coordinator failure, select the recovery path from authoritative durable transition evidence, not merely the last in-memory lifecycle label. A pre-seal return to Stable requires a protocol-validated cancellation that excludes a completed irreversible seal and fences outstanding/stale attempts for that transition. The absence of a local seal record, a timeout or a missing reply is not such evidence. A partial seal or indeterminate seal write is reconciled without clearing any voter's persistent fence; continue the authorized Sealing procedure or remain blocked when required authority is unavailable. Enter TerminalRecovery only after recovering or establishing the authorized old-quorum seal. Reuse an already selected terminal certificate or activated successor rather than recomputing an incompatible outcome or rolling back stages. These are explicit task-54, task-55 and task-57 model and recovery obligations, not a claim that the cancellation protocol has been proved.

This lifecycle is not a completed proof. Permit one transition per domain. Prepare exact successor incarnations and non-voting staging copies. Readiness includes validated common checkpoint, compatible schema, bounded suffix, disk/capacity and ability to install terminal state; current KV revision alone is insufficient.

An authorized old quorum durably seals ordinary voting for the entire old configuration across ballots. Handoff-only recovery remains possible. Frontend admission closure, stale-client disappearance or applied KV snapshot does not establish a fence. Seal reports preserve all potentially completed commands and delayed voting obligations under Section 4.8.

Terminal recovery resolves potentially chosen commands and dependency closure. Under the reviewed old-configuration selection rules, choose one terminal certificate binding final common state/history, execution and revision boundaries, retries/floors/results, leases/authority, sessions/policy, checkpoint lineage and exact successor. Coordinator recovery cannot permit competing destinations.

The required successor quorum durably installs the same state/certificate before ordinary service. Every message/evidence binds epoch and exact identity. Preserve revisions, stable requests, retry outcomes and external fencing scope. After irreversible sealing, finish the recorded transition rather than silently resuming old service. Preserve conservative replicated lease-authority recovery. End/link finalized streams at the certified boundary; no reset or skipped transition history.

<a id="s10-3-3"></a>
#### 10.3.3 Availability and administration

Background staging can occur while old voters serve. Sealing/recovery/activation may pause mutations; use bounded queues or explicit retryable errors, not fixed millisecond promises independent of faults. A live old quorum can replace an absent member without that member's consent. Without valid old authority or established handoff, forming a new majority is disaster recovery, not ordinary repair.

Neither client refresh nor observer catch-up acknowledgements gate activation. Management proposes and monitors but cannot override quorum authority. Its recovery cannot depend exclusively on the tenant it must restore. Promotion, demotion, deletion and physical cleanup are separate durable lifecycle steps. Model interrupted seals, competing admins, old leader return, new-node restart and coordinator loss before enabling changes.

<a id="s10-4"></a>
### 10.4 Credential rotation and outages

Renew proactively with overlap/jitter and reconnect before enforced expiry. Rotation does not change voter count. Preserve historical keys/configurations for evidence verification without live issuer calls during replay. Cap authenticated connection lifetime; TLS key update is not certificate renewal. Close/drain at deadlines and bind resumption to current trust/generation.

Expired credentials cannot be bypassed for availability. Deploy issuer across failure domains and test full cold start after prolonged outage. Suspected voter compromise needs a valid configuration fence, not just credential revocation, before assuming it cannot affect consensus. This does not add Byzantine tolerance.

The connection lifetime bound is the earlier of an explicit age cap and the end of the credential the connection was authenticated under, as the identity binder reports it; the binder is asked because the component that decides a credential is acceptable is the one that says how long it stays so. A binder that cannot answer leaves the age cap, which is a weaker bound and never an absent one. Reaching either deadline is an ordinary close, not a refusal: the peer reconnects under whatever it holds now and is admitted on that.

<a id="s10-5"></a>
### 10.5 Client-aware configuration and discovery

<a id="s10-5-1"></a>
#### 10.5.1 Configuration identities

Domain/restore identity is stable until explicit disaster restore. Epoch binds exact voter incarnations and quorum policy. Ballot identifies source-defined leader/fast set within epoch. Endpoint generation changes addresses/cert routing without voting authority; observer catalog generation changes serving topology without quorum size. LocalJournalSeq is node-local storage order.

Keep request identity stable across all ordinary transitions. An epoch belongs to envelopes/evidence, not canonical logical operations. Reusing an ID with a changed operation remains a conflict.

<a id="s10-5-2"></a>
#### 10.5.2 Authoritative records

GroupConfigurationV1 binds cluster/domain, epoch, exact voter/key-incarnation identities, supported quorum-policy ID, previous-epoch certificate hash and activation evidence. Routing hints and preferred regions can accompany it but cannot authorize it. BallotConfigurationV1 binds leader and immutable C2 fast set under a valid recovered ballot.

The configuration-chain verification is an explicit extension to specify/model: trusted genesis, old/new quorum handoff evidence and ballot updates. A discovery-node signature or larger numeric epoch alone is not sufficient. Retain historical evidence/keys for delayed results and recovery.

<a id="s10-5-3"></a>
#### 10.5.3 Cached propagation and stale clients

Cache configuration and warm the small voter set. Refresh using background subscriptions, authenticated response/error hints and redundant bootstrap if cached endpoints disappear. No required sequential directory lookup on every healthy request.

Reconfiguration completes by server-side durable fencing, not all-client acknowledgement. Verify provenance before monotonic installation. Collect one command/epoch/ballot/path with exact source predicates; never mix old/new votes or count two connections from one identity twice.

Valid old completion may arrive after new epoch discovery. Validate its historical evidence instead of rejecting merely for age. Retry unresolved work with stable identity; transferred dedup resolves it. An offline client cannot block replacement, and a directory can be stale without becoming a second authority.

<a id="s10-5-4"></a>
#### 10.5.4 Client death and stale replicas

A Kine client may die after partial fan-out. Replicas fetch/recover missing payload/dependency state without its return. Expired original credentials do not block recovery of accepted state, though revealing a result requires separate current authorization.

Bound bootstrap, collection, retry and watch waits; cancellation must work. A removed node can return with old disk/cert, so persistent epoch/incarnation fencing, not fresh DNS, prevents resumed voting.

<a id="s11"></a>
## 11. Rust structure and transport contracts

The workspace and interfaces below are proposed, not implemented code. Section 16 selects dependencies and Section 18 refines runtime effects.

| Package | Responsibility |
|---|---|
| coord-types | Versioned commands/DTOs, canonical IDs, postcard fixtures, bounded errors |
| coord-consensus | Pure source-exact SwiftPaxos, learning, recovery and fencing |
| coord-state | Deterministic MVCC/CAS, leases, policy, sessions and retry planner |
| coord-journal-api | Immutable records, local stream/sequence, barriers, errors and checkpoint publication |
| coord-journal-raft-engine | Pinned engine/codec mapping, grouping, physical maintenance and fault adapter |
| coord-store-api | Ordered views, atomic materialization, strict transaction and separate checkpoint capabilities |
| coord-storage | Common guards/codecs, journal-first coordination, replay/materialization, visibility and checkpoints |
| coord-storage-redb/fjall | Physical mappings only; redb production, Fjall isolated experiments |
| coord-writeback | One system call, `sync_file_range`, behind a safe interface; the only crate with unsafe code |
| coord-store-testkit | Development model/conformance, fixture replay, local comparison; no production linkage |
| coord-observer | Finalized export/import, cursors, capability snapshots, retention and relays |
| coord-membership | Typed authority records, durable handoff orchestration, discovery and placement; no quorum bypass |
| coord-runtime | Production task/process shell, network/filesystem/clock/entropy ports and supervision |
| coord-transport | Shared frame/session/stream lifecycle, bounded queues and reconnect |
| coord-auth | Shared verifiers, broker/exchange, issuer and credential lifecycle |
| coord-api | Admission, trusted collector, native dispatch, watches and Kine atomic primitives |
| adapters/kine | Go restricted codec, trusted collector and exact backend mapping |
| coord-client/coordctl | Native credentials, invocation/retry lifecycle and operator workflows |
| coord-sim | Deterministic world, controlled I/O, workloads and independent checkers |

Prefer small synchronous transitions with owned inputs/effects. Tokio stays outside the core. No runtime handles, ambient I/O, hidden task spawning or nondeterministic iteration inside state decisions.

```rust
// Interface sketch, not a complete implementation.
pub trait DeterministicMachine {
    type Event;
    type Effect;
    fn step(&mut self, event: Self::Event) -> Vec<Self::Effect>;
}
pub enum StorageEvent {
    JournalDurable { barrier_id: BarrierId, journal_seq: LocalJournalSeq },
    Materialized { barrier_id: BarrierId, journal_seq: LocalJournalSeq },
    LocalCheckpointPublished { checkpoint_id: CheckpointId, journal_seq: LocalJournalSeq },
    Failed { barrier_id: BarrierId, error: StorageError },
}
pub enum ProtocolEffect {
    Persist { barrier_id: BarrierId, updates: Vec<StoreUpdate> },
    SendAfterDurable { context: EffectContext, barrier_id: BarrierId,
                       peer: ReplicaId, message: Message },
    Schedule { timer_id: TimerId, delay: Duration },
    PublishEstablished { command_id: CommandId, result: CommandResult },
}
```

Effect vector order does not imply asynchronous completion. Fence callbacks by incarnation/boot and new authorizations by epoch/ballot/prerequisite state. Deterministic iteration matters wherever results/encoding/protocol choice depend on it. Production secrets use OS entropy, never a selectable simulation seed. Audit unsafe/native dependencies; integer overflow, canonicalization and schema changes are compatibility-sensitive.

<a id="s11-1"></a>
### 11.1 QUIC implementation and role negotiation

Use QUIC TLS 1.3 reliable streams with Quinn. Share framing/admission/reconnect/scheduling state between production and simulation. `quinn-proto` separates logic from sockets and ambient timestamps, but crypto/RNG/certificate-time boundaries still need injection/audit. [S13, S14, S18, S27]

Proposed ALPNs are `coord-api/1` and `coord-peer/1`, not registered standards. Native SDKs use API; trusted frontends, authorized Kine collectors, voters, observers and staging peers negotiate explicit internal capabilities. Peer access is not voting access. Bind cluster/domain/role/generation before accepting traffic.

Warm pools avoid handshake/schema/token work per operation. Cold queued requests cannot execute until verification and mandatory capabilities succeed. Unsupported ALPN/features fail closed, not by silent gRPC downgrade.

<a id="s11-2"></a>
### 11.2 Framing and schema

```text
u32_be frame_length
u16_be message_kind
u16_be schema_version
postcard_payload[frame_length - 4]
```

Length excludes its own four bytes and includes kind/version. Reject below four, beyond negotiated class limits, inconsistent stream final length, incomplete frames and trailing bytes. Socket reads/UDP packets are not messages; read bounded exact frames. Check before allocation. [S17]

Use explicit integer widths, opaque bytes, bounded UTF-8 where needed, fixed layouts and bounded vectors. No platform usize, native endian, floats for consensus, unordered maps or dynamic objects. Check nesting, item count, cumulative allocation and conversions; outer frame size alone is insufficient.

Freeze message-kind discriminants, field and enum variant order; repr alone does not fix Serde encodings. Incompatible changes require a schema version with supported old decoder window. Separate command identity, transport negotiation and durable record/snapshot versions. Normalize/reject noncanonical identity encodings; upgraded transport cannot change retry identity.

Kine implements only published API and authorized collection/configuration DTOs, not arbitrary Rust Serde. Shared vectors cover signed/unsigned boundaries, options, binary/empty data, malformed/truncated lengths and every supported operation. No COBS/base64 over already framed streams or default small-message compression.

<a id="s11-3"></a>
### 11.3 Streams and isolation

| Traffic | Mapping | Required rule |
|---|---|---|
| Native unary | Short bidirectional stream/request on warm API connection | Stable ID in message, not stream number |
| Proposals/votes/evidence | Short reliable unidirectional stream/message or ready bounded batch | Source guards, retained recovery/retransmit state; not stream-derived consensus order |
| Watch | Long-lived bidirectional stream with ordered events on separate bounded streaming connection | Slow consumers cannot consume unary budget |
| Finalized replication | Reliable role-authorized replay/follow stream | Validate whole frames, lineage and progress; no observer vote fan-out |
| Snapshots/recovery pages | Chunked resumable bulk connection | Bounds/checksums/floors; not ahead of votes on one FIFO |
| Auth binding | Setup/explicit reauthentication | Lifetime at admission plus ordered policy at execution |
| Optional liveness hints | DATAGRAM only when loss is harmless | Never votes, writes, renewals, expiry or durable outcomes |

Streams share congestion and flow control. Separate connections isolate some queues, not shared path/CPU/disk. Apply global peer/destination budget so connection count cannot multiply allowed bandwidth. Reserve queue, stream credit and receive CPU for recovery/control. Bound opens and bytes passed into Quinn. Snapshot work has separate CPU/disk limits. Priority APIs are optimizations, not correctness or a Go dependency. [S13]

Both nodes of a pair dial, and one connection per lane stays: the one dialled by the lower replica ID, which both ends work out alike. The one that loses may leave the link while the one that stays enters it. So entering a link and forgetting an idle one exclude each other. Otherwise the connection that stays could be in a link that sends no longer find, and the link would carry one way: this end reads and can't send, and the other end, which has its connection, refuses each redial (task-d204).

Benchmark per-message streams versus bounded ready batches; avoid an endless ordered stream for all peer traffic that recreates blocking above QUIC. Bound pools, decoders and workers by count and bytes.

<a id="s11-4"></a>
### 11.4 Reliability, cancellation and timeout

Authoritative traffic uses reliable streams. DATAGRAM would require separate audited reliability/fragmentation and is not the default. [S16] Completed write/FIN only means transport state, not execution. Reset/deadline/reconnect after admission is ambiguous and uses stable retry/ResolveRequest; before admission unused work may be discarded. Accepted obligations continue to be recoverable despite client cancellation.

Retries and bounded hedges keep the same identity. Backoff/jitter reconnects but do not delay eligible protocol sends or ignore already warm alternatives for a full reconnect interval. RTT, keepalive and transport ACK are liveness/performance, not leases, membership or read authority. A killed process closes nothing, so a link to it ends only at the idle timeout, and what the link decides waits that long: whether a follower is led (Section 5.5, O14), and where a frontend sends a submission. A domain node's endpoints therefore run a 5 s idle timeout with a 1 s keep-alive on both planes (task-d82). QUIC takes the smaller of the two ends' values, so a link to an older build or a caller on the defaults runs at the node's. Never wait for transport ACK before a reply whose durable learning predicate already holds. Tune ACK behavior only under supported standards/interoperability tests. [S15]

**A floor under the congestion window.** A controller cuts its window for every loss and widens it only while the window is filled. A link between two nodes of a domain is seldom full, so a few losses would leave it a window of a few packets, and every decision would wait round trips for it. Such a link therefore keeps a window of at least 64 KiB for what it sends, on the lanes that carry the protocol (control and unary). Watch and bulk lanes have none, and neither end of a client's link has one. Nor has a path after persistent congestion, until a packet sent since has arrived, so a path that carries nothing isn't sent 64 KiB again and again (task-d203).

<a id="s11-5"></a>
### 11.5 Transport authentication and replay

Use normal TLS service validation and internal mTLS under WIF issuance, plus explicit role/membership binding. Warm API session handles reduce bytes but retain expiry and ordered permission checks. Disable application 0-RTT, including reads whose replay could affect grants/retries/watches/disclosure. Resumption cannot revive revoked sessions/incarnations. [S14]

Expired tokens/certs deny new work and drain/close bindings; native leases have independent replicated lifetime. Validly admitted operations keep Section 9.3 semantics. QUIC IDs, key updates, addresses, rebinding or migration are not identity renewal. Initially disable active migration for server peers; separately test needed client/NAT behavior. Budget handshake amplification/CPU, connection creation, decoding and certificate validation. No bearer material in peer journals/qlog/snapshots.

**Before a binding, a caller is nobody (task-d122).** A `Client` may reach the API plane without a client certificate, and until its session binding is acknowledged it is an unauthenticated party, which gets no influence on resources or availability. So the acceptor holds such a connection to what binding needs. It takes one place under a cap of its own, apart from certificate holders and bound callers, for at most a bind deadline from its TLS handshake. It keeps the stream limits and windows advertised at the handshake, since QUIC credit can't be taken back, and is raised to its lane's only when its `BindAck` is written; an acknowledgement not written whole within one frame deadline, its wait for send budget included, closes it as "bind unavailable", since the caller never read it, as does a runtime that drops it unwritten. Its first stream carries one `Bind` of at most 8,208 bytes, judged from the frame's header before any payload is read or any shared receive budget is taken, and a second stream before the `BindAck` closes it. The control stream admits only `Hello` first and only `Close` after, also from the header. The bind is then checked in the transport, before the domain loop sees anything: first whether the node takes binds at all, from a "fresh until" instant the loop publishes (a node whose policy may be stale refuses before it reads a token), then the token against the frontend's keys, issuer and audience. Either refusal closes with code 2 and the reason clients already match, "bind unavailable" or "bind refused". A refused connection reaches the loop not at all: one refused before its `Hello` is reported only by the lane-less `Closed` every refused handshake causes, which the loop ignores. The instant is the loop's own allowance from the last freshness answer its store reached, published once a pass, so it can only be early: the one error is a spurious "bind unavailable", and the caller keeps its token and retries. What is left to an unauthenticated party is one TLS handshake and one token check an attempt, and the cap times the deadline in places. Before any of that, an attempt proves its address (#390): every endpoint answers an attempt whose address is not yet validated with a QUIC Retry, which holds no state, and only one that comes back with the Retry's token takes a connection place or gets a handshake. So a party sending from addresses it does not hold gets no further than the Retry, on either plane. And one address (an IPv4 address, or an IPv6 /64) holds at most a share of the unbound places, 8 of the 64 by default, so holding them all takes that many addresses, each answering what is sent to it.

<a id="s11-6"></a>
### 11.6 Latency and jitter budget

Optimize avoidable sequential WAN work first, then concurrent fan-out, credential/connection reuse, encode-once buffers, short-message scheduling and bulk isolation. One mutation includes revision, CAS, TTL and retry result; no mandatory pre-read or separate remote authorization lookup before ordinary deterministic mutation authorization.

Batch ready work with explicit bounds/urgent flush policy, not a fixed idle sleep. Small frames stay uncompressed; compress large data only after measured thresholds. Parallel I/O/decoding preserves deterministic event boundaries. Validate UDP reachability, MTU, NAT timeout, load balancer routing, CPU and socket buffers. A UDP-blocked site is unsupported unless a separately evaluated fallback is selected; do not silently tunnel through TCP/HTTP while keeping the same latency claim.

<a id="s11-7"></a>
### 11.7 Observability and upgrades

Measure opens/credit waits, per-class queues, encoding CPU, active streams, flow stalls, loss, RTT variation/PTO, congestion limitation, reconnect and handshake time. Correlate with evidence/durability. Packet diagnostics are bounded/redacted, not permanent unbounded qlog.

Pin Rust/Go QUIC/codecs and vectors. Test supported mixed versions, mandatory-kind rejection, downgrade and rolling reconnect. Negotiation does not authorize consensus feature activation before its replicated gate.

<a id="s12"></a>
## 12. FoundationDB-style deterministic simulation

The goal is the real implementation behind controlled event/I/O boundaries, not random sleeps in an integration test. FoundationDB's single-process deterministic-world approach motivates this structure. [S12]

<a id="s12-1"></a>
### 12.1 One implementation, different world

```mermaid
flowchart LR
    Core["Same actors, planners, codecs and lifecycle logic"] --> Boundary["Owned events and effects"]
    Boundary --> Prod["Production QUIC, disks, clocks, issuers"]
    Boundary --> Sim["Virtual time, deterministic scheduling and fault models"]
    Sim --> Oracle["Independent history / invariant checks"]
    Oracle --> Artifact["Versioned seed, trace, build and minimized failure"]
```

The world owns runnable queues, timers, deliveries, disk completions, process generations and external responses, advancing logical time to the next event. Reproduction includes build/configuration identity and trace, not seed alone.

Use message-level exploration plus packet-level `quinn-proto`/framing/session simulation with virtual datagrams/time. Audit entropy, certificate checks and TLS inputs; quinn-proto alone does not make production crypto deterministic. Test crypto is separately linked and impossible to enable in production. Actual Rust/Go TLS/QUIC tests remain independent. Use actual wire/storage encoders and real-engine fault adapters, not only ideal maps.

<a id="s12-2"></a>
### 12.2 Fault families

| Boundary | Required cases |
|---|---|
| Network | Directed partitions, asymmetric/burst loss, reorder/duplication, UDP blackhole, MTU/NAT changes, ACK/PTO races, bandwidth starvation |
| Transport | Reset after admission, exhausted stream/connection credit, stalled watch, bulk competition, warm credential expiry, denied early data, Rust/Go mismatch |
| Processes | Crashes at transitions, restart, pause, stale callbacks, regional loss |
| Storage | Delayed sync, torn/partial unsynced tails, reordered unsynced writes, ENOSPC/I/O failure, bad snapshot, durable-prefix corruption |
| Time | Offsets/rates/suspension, timer race, unhealthy clocks; invalid fast-rate tests labeled assumption violations |
| Identity | Issuer/JWKS outage/rotation/storm, wrong claims/audience, refresh race, node key/role mismatch, revoked mapping |
| Lifecycle | Floor/checkpoint races, stale snapshot, observer/staging lag, interrupted handoff, supported mixed formats |
| Clients | Partial fan-out death, retries/cancel, conflicting IDs, malformed requests, expired sessions, slow watches |

Include prolonged outage and cold start; short steady-state runs miss lifecycle faults. Transport-realistic failures complement arbitrary message-level schedules.

<a id="s12-3"></a>
### 12.3 Independent oracles

Use a separately implemented reference state machine and complete-domain invocation/response checker, including pending work. Per-key decomposition is invalid where transactions/revisions/leases/policy/watches connect keys. Continuously check:

| Property | Failure |
|---|---|
| Established history/results | Divergent order or changed recovered response |
| Durability | Acknowledged mutation lost within assumptions |
| Revision atomicity | Partial transaction/expiry, wrong revision, speculative events |
| Lease order | Stale expiry or old authority deletes current ownership |
| Retry | Duplicate execution or conflicting payloads accepted |
| Authorization | Post-revocation protected output or speculative disclosure |
| Membership | Nonmember, old generation/epoch or duplicate identity counted |
| Recovery/retention | Floor hides obligations or delayed traffic revives forgotten history |
| Progress | Enabled work fails after faults cease and dependencies recover under declared bounds |

Use simulator true time to test declared lease clock assumptions. Passing an invalid-clock test does not prove real-time behavior without those assumptions.

<a id="s12-4"></a>
### 12.4 Verification layers

Model normal operations, learning, recovery and persistence before optimizing; extend separately for checkpoints/handoff. Explore tractable three-/five-voter cases, not claim an unrestricted proof. Every code-, contract-, build- or CI-affecting implementation PR runs the applicable regressions, bounded deterministic campaigns and fuzz/concurrency tests. Documentation-only edits follow Section 12.4.1 instead of starting the heavy build matrix. Larger scheduled runs cover multi-fault workloads, outages, credentials and minimization. Preserve minimized failures without real secrets.

Real processes, actual TLS/QUIC, filesystems, Kine/API servers and network impairment independently test kernel/crypto/IdP behavior. Differential compatibility allows only documented deviations. Future documentation CI renders every Mermaid block, including sequence diagrams; avoid message semicolons or escape them as `#59;`. The design package does not include local authoring scripts or claim these implementation suites have run. [S25]

<a id="s12-4-1"></a>
#### 12.4.1 GitHub Actions routing for documentation-only changes

The workflows and reviewed change-filter script are deliverables of task-01, not local document-authoring tooling. Create a lightweight CI entry workflow, a documentation job/workflow, and a reusable Rust/Go build-test workflow. For pull requests, pushes to maintained branches and merge-group checks, the entry workflow first classifies changes; it invokes the heavy jobs only when the change is not proven documentation-only. Skipping means avoiding the expensive jobs and their toolchain setup, not eliminating the small classifier/check run. Scheduled and manual full-qualification runs bypass the docs-only optimization. Extend bounded/per-platform test jobs as their implementation tasks land; do not advertise unimplemented suites as passing.

Use an explicit, reviewed allowlist of non-executable documentation paths, not a blanket `*.md` or `docs/**` exclusion that could hide build inputs or executable fixtures. Any code, Cargo/go manifest or lockfile, toolchain, schema, fixture, model, build script, CI workflow, local action, filter or filter-policy change requires the appropriate heavy CI. Unknown paths also require heavy CI. Changes to documentation checks still run those checks; ordinary prose-only edits run Markdown/link/reference/task-graph/Mermaid checks without scheduling the Rust matrix.

The script consumes the complete Git change set, not a truncated API page or the first matching filename. For PRs compare the fetched base/head merge-base to the head; for pushes compare event before/after revisions; for merge groups compare the event's base and combined head, including every queued change. Handle additions, deletions, type changes and both old/new rename paths with NUL-safe parsing. An empty/unknown comparison, missing history or unsupported event must never produce a docs-only classification: recover enough history, conservatively select full CI, or fail the required gate. Pass event IDs/paths as data, never interpolated executable shell. Test changes beyond 300 files and code-to-doc renames explicitly.

Keep a stable required `CI` gate that runs after classification and selected jobs, including when a dependency failed or was skipped. It succeeds only when the classifier and required documentation checks succeed and every selected heavy check succeeds; a heavy-job skip is acceptable only for a validated docs-only decision. Failure, cancellation or missing output must not be converted to green by unconditional success. Do not use workflow-level `paths-ignore` as the sole required-check strategy: a filtered-out workflow can leave its required check pending. Conditional heavy jobs avoid that issue while retaining a lightweight check result. See [GitHub required-check behavior](https://docs.github.com/en/enterprise-cloud@latest/pull-requests/how-tos/merge-and-close-pull-requests/troubleshooting-required-status-checks) and [conditional jobs](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-jobs-with-conditions).

Run untrusted changes using `pull_request` with minimal read-only permissions, no repository secrets or privileged persistent runner, pinned action/tool revisions and bounded execution. Do not execute PR code in privileged `pull_request_target` jobs. Disable checkout credential persistence where no push is needed. Include `merge_group: checks_requested` when merge-queue checks are required; manual success is not a substitute for a required PR/merge-group check. See [GitHub workflow events](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows). A temporary scratch validator is not the repository filter or the future CI implementation.

<a id="s13"></a>
## 13. Operations, resource controls and security

Bound live/history/request bytes, transaction work, atomic events, attached leases, protocol/dependency state, speculation, auth flows, retry retention and subscriptions. Admission checks happen before taking responsibility; overload cannot turn accepted state into evictable data. Reserve capacity for recovery, expiry and revocation. Retry backoff is bounded; workloads cannot starve renewal or credential refresh.

Multi-domain hosting applies aggregate node budgets as well as per-domain quotas. Do not allocate full cache/thread pools per idle tenant. Separate process health, observer lag, credential validity and fresh-quorum readiness. Expose fast/slow rates by region, stage latency, queue/storage waits, graph/ballot/floor state, expiry lateness, watch/relay backlog and issuer health without unbounded labels.

Audit accepted/rejected policy, session, enrollment, membership, compaction and recovery actions with principal/decision/configuration/command but no bearer secrets. Ship audits externally; host-local logs are not tamper-proof against host compromise.

At-rest encrypted volumes and scoped access protect files/checkpoints/backups. Voters, collectors and observers see role-required data; no operator-blind encryption claim. A domain's scalar revision can disclose aggregate activity across namespaces; independent domains avoid a fleet-wide counter side channel. Protocol/data feature activation is replicated after compatible binaries; unsupported versions fail explicitly. Upgrades retain recovery and rollback rules.

<a id="s13-feature-activation"></a>
**Activating a feature in a running domain (task-d99).** task-60 built the rule (`coord_consensus::feature`: unanimity of the configured voters, no deactivation) and its rows (`coord_checkpoint::feature`: `FeatureSupportV1` and `ActiveFeaturesV1`). `coordd` uses only `admit` at start. This is the path from a binary that supports a feature to a domain that uses it. A rolling upgrade is the case it must get right: until the last voter is upgraded, some voters run a build that knows nothing of it.
- **Support is advertised, not committed.**
  - Each voter sends `FeatureSupport { epoch, features }` to every configured voter: at start, on every new peer link, and when asked. A receiver keeps the latest one per peer, in memory, until that peer's next link. It binds nothing. The leader's own advertisement is the ask: a follower answers it with its own, and the leader sends it, once a second, to each voter whose advertisement it does not hold.
  - Why a peer message and not a committed command: no voter may skip a committed command it can't decode, so the first report in a rolling upgrade would reach builds that can't apply it.
  - A build that can't decode a peer message records `MalformedPeerMessage` and changes nothing (`Follower` and `Leader` alike). So an advertisement reaches only the builds that understand it, and no capability gate is needed for it. Floor readiness travels the same way (Section 5.3).
- **Activation is an operator's two-phase request, run by the leader.** `coordctl feature activate <name>` reaches the domain's leader. A follower refuses it and names the leader.
  1. **Prepare.**
     - The leader needs a current advertisement of the feature from every configured voter, its own included. Otherwise it refuses, naming the voters without one.
     - It sends `FeaturePrepare { feature, epoch }` to every voter.
     - A voter whose build supports the feature writes its durable `FeatureSupportV1` row (`record_support`) and, in the same batch, adds the feature's prepare marker to its own `ActiveFeaturesV1` record (below). Once the batch is durable it answers `FeaturePrepared` with its report. The leader records each answer in its own store with `record_support`.
  2. **Activate.**
     - Once every configured voter has answered this prepare and its report is durable in the leader's store, the leader writes `ActiveFeaturesV1` (`activate_feature`, which checks unanimity over those rows). The rows alone don't say that a voter has the marker: one written for an earlier feature names all that its build supports.
     - It then sends `FeatureActivated { feature, record }` to every voter, where the record is the activation row's epoch, features and reporters.
     - A voter writes the activation row only if its own durable support row names the feature. An activation never lands in a store whose build didn't promise it.
     - The leader sends `FeatureActivated` again on its re-send timer to any follower that hasn't said it holds it (below), and a new leader does the same.
     - **A leader change in the middle (#194 review).** A new leader that never received `FeatureActivated` would re-send nothing, and the domain would stay partly activated. So a follower's `FeatureHeld` carries the activation record it holds (features, epoch and reporters), not the feature names alone. A leader that hears it installs that record unchanged, as a follower installs `FeatureActivated`: checked only against its own durable support row, since the prepared reports `activate_feature` counted are in the old leader's store, not its own. It then resumes the re-sends of the same record. The domain holds one record with one set of reporters, whichever leader finishes it. A leader whose support row doesn't name the feature can't install it, and `coordctl feature status` shows the partial state. `activate` is idempotent, so the operator can also run it again.
- **A report binds once it is durable, and the guard is one every build already enforces (#194 review).**
  - A guard in the new `admit` alone would bind nothing: a voter rolled back to a build from before it runs that build's `admit`, which reads only the activation record and ignores a support row.
  - So the prepare marker is a feature id of its own in the voter's `ActiveFeaturesV1` record, one per gated feature (`EarlyProposalPrepared` for task-d98, `ReleaseAtExecutionPrepared` for task-d90). Every build since `admit` reads that record at start and refuses a store naming a feature id it doesn't know (`Feature::from_id` fails, so the record is corrupt to it) or doesn't support (`TooOld`). A build from before task-d99 knows no marker id, so it refuses to start on a prepared store. That is the rollback guard, and it needs no prerequisite release. Such a build reports the record as unreadable, not as too old, and the runbook says that after a rollback this means the store was prepared for a newer build.
  - The marker is not the feature. A build that knows it reads it as a requirement on its own `Supported` set, and no behavior is gated on it. Only the feature's own id, written at activation, turns the behavior on.
  - Builds from before `admit` itself are below the floor task-60 already sets for any activation.
  - Rollback before preparing is still running the old binary. After preparing, rollback is a restore (task-59), which task-60 already says of activation.
  - So a voter can't report a feature, roll back, and leave unanimity counting a build it no longer runs.
  - Preparing is the operator's step, not a start's, so starting a new binary once doesn't bind anything.
  - A prepare that never completes leaves its rows binding, and a later activation reuses them. `record_support` already refuses a report that shrinks.
  - **A generation replacement keeps them (#194 review).** The feature rows live in `checkpoint_v1`, which is node-private and outside the common hash (`Collection::in_common_hash`). A checkpoint image doesn't carry them, and an install writes only common collections. A voter replaced through an install and handoff would start on a generation with no activation, no support row and no marker, and its next `admit` would admit any build. So the handoff copies the voter's own feature rows (its support row, its markers and its activation) into the staged generation before selecting it, and selection refuses a generation that lacks a row the active one holds. This is latent in task-60 too; task-d99 is the first thing that relies on it.
- **The window: a gated behavior acts toward a voter only once that voter holds the activation.**
  - `admit` reads only the voter's own store, so until a follower's activation row is durable, nothing stops it from restarting on an older build.
  - A follower sends `FeatureHeld { activation }`, the activation record it holds, to its leader once its activation row is durable. It sends it again at start (after `admit`) and when it installs a new ballot's Sync.
  - The leader keeps the set per follower boot, in memory, and clears a follower's entry on any new peer link from it. A restart has only new links, so the link is the key the runtime uses: an entry also goes when a connection is replaced without a restart, and the leader's re-send gets it back. A restart keeps the placement's `ReplicaIncarnation` and draws a new `BootId`, so keyed by incarnation an entry would outlive the restart (#194 review). A restarted follower qualifies again only after its post-start `FeatureHeld`, which it sends anyway. The set is empty at the leader's own start and at each new ballot, and absence means not eligible. A follower that never says it, an older build among them, never qualifies.
  - "Holds" means durable in the store, not executed. A command executes before its execution group is durable, and under task-d90 its result is released before then too.
  - For task-d98, a proposal goes early only to a follower that holds `EarlyProposal`, besides Section 4.3's fast-quorum rule.
  - **The node's own switch turns on at runtime (#194 review).** A node turns the gated behavior on once its own activation row is durable, not only from `admit` at its next start. So a leader sends early only while its own store holds the activation, and the leader is bound by `admit` as its followers are. Without it, an activation would take effect at each voter only after a restart.
  - task-d98's follower counts no other voter's fast acknowledgement, so what the other voters run doesn't matter to it. The window rule is enough.
- **No ordered switch.** Activation is per store, at different times at different voters, and it is safe for a feature whose use is toward one peer at a time under the window rule, as task-d98's is. A feature that changes what every voter executes needs one switch point in the order. task-d99 doesn't provide that; such a feature's own task must.
- **Membership.** Advertisements, prepared reports and activations name their configuration epoch.
  - An activation stays across a configuration change, since activation is one-way.
  - **A voter that joins after an activation (#194 review).** Images don't carry `checkpoint_v1`, and a handoff copies only a voter's own feature rows, so a joining voter, or one whose old generation is gone, starts with none, and its `admit` accepts any build. The activation's claim that every configured voter supports the feature would then stop holding at the join. So promoting a learner to voter requires a current advertisement of every active feature from it, and the leader runs prepare and activate for that voter alone before the promotion completes. Until then `feature status` shows it outside the active set. This is Section 22's rule that a learner can't vote before durable activation, applied to features. task-d98 is safe meanwhile, since such a voter never says `FeatureHeld` and its own switch stays off. The joiner installs the domain's record unchanged, with the original reporters: its own prepared report stays in its own store and the leader's, not in the record, so every store keeps one record with one set of reporters (#194 review). `feature status` therefore takes a voter's place in the active set from its `FeatureHeld`, not from the record's reporters.
  - A prepare or activation in flight at an epoch change is abandoned, and the operator runs it again under the new epoch. `record_support` already reads a voter's rows from an earlier configuration as binding.
- **What the operator sees.**
  - A refused request names the feature and each voter that lacks a current advertisement or a prepared row.
  - `coordctl feature status` reports, from the leader: each configured voter's advertised, prepared and held features, and the domain's active set.
  - Both reach a voter through its admin socket, `<state_directory>/admin.sock`, which only the node's owner may open.

<a id="s13-1"></a>
### 13.1 Resource contract

Every resource a node holds for a domain has a stated limit, and the limit belongs to one class: memory, durable protocol data, application data, a single message, a queue, or temporary files. The configuration names the operator-set ones (`limits.*`); the rest are build constants, and those that decide a replicated result are schema. Limits hold at the peak, not in the steady state: a structure built from another counts at its size beside it while both exist. The contract below is what a test drives past its limit (task-d26); what is not yet bounded is named at the end.

| Class | Resource | Limit |
|---|---|---|
| Memory | Command table | `limits.command_table_capacity` records (32 to 1,000), an eighth of them reserved for recovery, catch-up and a held proposal whose turn has come; past the capacity, only a Sync's entries and the new leader's re-proposals of them, by at most the largest Sync, a catch-up page, and one record for a held proposal whose turn has come (task-d71); retired tombstones up to the capacity plus each key's latest command |
| Memory | Held proposals (follower) | 8 × capacity |
| Memory | Ledger, payloads, votes, adoptions, retry-key bindings | the live and recently retired commands, swept once they pass 4 × capacity; a binding goes with its command, and a boot restores none for a forgotten one |
| Memory | Sync being installed | the Sync's entries, at most 5 × `max_report_entries(capacity)`; installation examines an entry once per change to what it waits on, so it costs time linear in entries and edges |
| Memory | Candidate reports | per reporter, `ceil(2 × capacity / 256) + 1` pages of 256 entries; the complete reports are assembled, a copy of every entry, only once a majority could be complete, so at most `voters - majority + 1` times per campaign |
| Memory | Sync binding | the selection and one encoding of it; the frame size is counted from that encoding |
| Memory | Catch-up window | one page: 125 commands and 1 MiB, or one larger command; the next page is asked ahead only while one page is in hand, and waits outside the table, so a voter holds at most two pages beside it: 250 commands and 2 MiB, or two of its largest commands (task-d25). Both bounds are checked where a page is taken, whatever the donor sent |
| Memory | Collector | `limits.max_outstanding_per_session` entries per session, and undelivered bytes of that many requests of `limits.max_request_bytes` plus 128 KiB each |
| Memory | Transport send | 16 MiB in flight per destination and 64 MiB per node, 2 MiB of each reserved for the control lane; beside it, 64 MiB of frames queued per destination and 512 MiB per node, the same reserve: a frame takes its length when it is queued, or is refused as a full queue, and keeps it until it is admitted in flight (#312 finding 5). A fan-out queues a copy per destination, each counted |
| Memory | Transport receive | 64 MiB per node of requests and peer frames that arrived whole, the same control reserve: a frame takes its length once all of it is here (task-d171) and keeps it until the runtime takes the event that carries it, so frames waiting in a lane's event queue, or in a reader waiting for room in it, are counted (#312 finding 5). A delivery or an answer on a connection this node dialed takes none, since its caller may be awaiting that answer and taking no events (#406 review); deliveries waiting for the runtime stay bounded by the event queue and readers |
| Memory | Transport arrival | 256 MiB per endpoint for the sum of the connections' receive windows, what their senders may have received here and unread; the parts read of frames still arriving are bounded by the same windows once more, or by one long frame a connection and a quarter of its window. Frames take turns within their connection's window, those of at most 16 KiB in a quarter of it, and the window is widened for those that wait, so a frame under way always gets its bytes. A widened window narrows only as its bytes are read, and counts until then, since a sender keeps the credit it was told of (#470 review). Clients' windows shrink to 256 KiB as more connect, a client that has not bound has no more than that, and a client's frame with no window left to wait in is refused (task-d171). Connections of nodes, frontends and collectors always have their lane's window, counted first, and are always widened, so they alone can take the sum past the bound |
| Memory | Transport acknowledgement | a watch frame's send budget is given back once QUIC has taken it, so what QUIC holds unacknowledged is bounded by each connection's send window (16 MiB on the watch and bulk lanes) times the open connections, not by the node budget |
| Memory | Executor working set | the view budget (schema: 10,000 rows, 16 MiB of what the command reads) plus one page of stored history (256 rows, 16 MiB) at a time; plan limits (schema): 8 MiB response, 4,096 events per revision, 4,096 deleted keys, 128 lease attachments; speculation 64 commands and 4 MiB |
| Durable protocol | One row | the store envelope, 2 MiB and 20 KiB; a Sync fits one row and one frame or the campaign is refused by name |
| Durable protocol | Journal record | 4 MiB and 4,096 updates |
| Application | Request | `limits.max_request_bytes` (at most 2 MiB); keys 8 KiB, values 1 MiB, 128 transaction operations |
| Application | Response | 8 MiB (schema); `limits.max_response_bytes` is what this node buffers per subscription and must cover it |
| Application | Stored history | the revisions above the replicated compaction floor (task-14) |
| Single message | Frame | per class: API 3 MiB, protocol evidence 4 MiB, watch, observer and collector evidence 8 MiB and 64 KiB, snapshot 1 MiB and 64 KiB, configuration 256 KiB, negotiation and read fence 64 KiB |
| Queue | Transport lanes | per lane and group: control 256, unary 64, bulk 64, watch 16 frames, and the queued bytes above; 1,024 events per lane to the runtime, and the receive budget above |
| Queue | Storage writer | one batch of at most 8 MiB |
| Temporary files | Checkpoint images | one image being written beside the published one, under a pending name; a crash's leftovers and every superseded image are removed at the next reclaim |
| Rate | Admission | `limits.max_admitted_per_second` new requests per frontend, a second's worth as a burst; a retry of an outstanding request takes nothing |
| Rate | Domain admission | `limits.max_domain_admitted_per_second` new commands for the whole domain, kept by its leader, a second's worth as a burst; not set by default; past it the leader drops a submission of a command its table doesn't know, and a retry of one it knows takes nothing; each voter's bucket starts full when it leads (task-d170) |
| Rate | Catch-up reserve | while a voter that reports to the leader has been more than a command table behind for 30 s, the leader holds the domain to 80% of that voter's catch-up rate, never below a quarter of what it runs at otherwise, for at most 10 minutes; drops past it are counted apart; on unless `limits.catch_up_reserve = false` (task-d172) |

The recovery reserve is sized for one catch-up window with no slack at the largest table: 875 admitted, 125 recovering and 1,000 retired are the report bound of 2,000, twice the table. That is meant. 125 is the page chosen as the largest the reserve holds, and the bound is inclusive. It is safe because it is a bound on liveness, not on what is decided: a report past it is set aside while a majority remains without it, never selected over, and a candidate's own is refused by name (task-d20). Other work past the capacity, a Sync's entries or the record of a held proposal whose turn has come, can already take a voter past it, and costs that voter's report for a campaign. What the reserve keeps is that a voter admitted to its limit and holding a window still reports. So a window is one page whatever a voter holds, and a test fails if two pages ever install as one (task-d25).

The admission rate is meant to stay below the rate at which a voter catching up executes: a window of up to 125 commands per durable batch, with the next page asked ahead while a window executes (task-d25). A voter returning behind a domain gains on it by the difference, so the time it needs is bounded by its gap divided by that difference; admitted faster than it executes, it never closes the gap. The default of 1,000 a second is a design target and a ceiling, not a proved bound. The catch-up rate it is set under was once given as 64 commands per 10 ms batch, about 6,400 a second, and never measured. Measured, it is far lower, and it differs by host. On the CI runner it was about 320 commands a second while every page a voter executed past on its way broke the chain of asks until the pacer's next one; with the chain unbroken (task-d25), a follower cut off under load there pulled 460 to 1,300 commands a second sustained, with bursts near 2,000, and was back in step within 10 to 12 s of the heal. On a local four-core host running five voters, with the chain unbroken, it was 1,200 to 1,600 a second: a voter stopped for 9 s while the domain ran at 1,000 commands a second was back within 600 commands of the others 9 s after it resumed, and with the domain at 1,500 to 1,600 a second, the most that host carries, it executed 1,200 to 1,300 a second, one page in hand at a time, and did not close its gap. A single frontend at the default can therefore admit about what a catching-up voter executes on the local host, and more than the runner's slowest sustained pace. task-d33's budget oracle is its check. It gates only client requests in the dispatcher; resolves, watches and held retries bypass it, and one bucket per frontend is shared by every session. The frontend's bound is per frontend, and a domain served by several admits their sum: on the defaults, three frontends admit up to 3,000 a second and five up to 5,000, more than a voter catches up under load (the owner's decision of 2026-11-11, task-d26). That is what an unset `limits.max_domain_admitted_per_second` leaves. Set, it bounds the domain as a whole (task-d170): the frontends still admit up to their sum, and the leader proposes at most that many new commands a second from them, dropping a submission of a command its table doesn't know past it. Each voter keeps its own bucket, full when it starts to lead, so a change of leader can let a second burst through right after the first: sizing the rate against a lagging voter's catch-up rate has to leave room for that second's worth.

A voter that lags is what the catch-up reserve is for (task-d172, the owner's decision of 2026-12-27). Each voter's frontend sends its leader how far the voter has executed beside each freshness ask, every half allowance, where the link grants it (`spec/collector-v1.md`). The leader keeps, for each voter that reports, how far behind its own executed position the voter is, and the voter's catch-up rate between two reports while it is behind, smoothed. Once a voter has been more than a command table behind for 30 s, the leader admits new commands at 80% of that voter's catch-up rate, never below a quarter of the rate it runs at otherwise (the domain rate where one is set, and otherwise the rate it proposed at while the voter fell behind) and never above a domain rate that is set. A measured rate is a floor only: a leader idle while the voter fell behind measured nothing, and its returning traffic still gets 80% of the voter's catch-up rate. A voter executing nothing still leaves the domain a quarter of its rate, and the reserve takes the least over the voters under it. The leader reads a report only from the collector beside the voter it names: the collector's certificate names that node at its current voter incarnation. A drop at the reserve is counted apart from one at the domain rate (`reserve_limited`), and a retry of a command the leader holds takes nothing, as at the domain rate. The reserve lifts when the voter is back within a table. It runs at most 10 minutes by the leader's clock, whether or not the voter reports in between: a voter still behind then takes no reserve again until it closes its lag, and the domain runs at full speed one fault short, as it would have without the reserve, which the leader logs and counts (`reserves_expired`). The leader then marks that voter for replacement (task-d173): it names it in its log once a minute, counts it on the metrics line (`replace_marked`) and in `coordctl catch-up status`, until the voter closes its lag; the mark is not replicated, so a new leader marks again after its own reserve runs out. A voter behind what its peers can still send it makes no progress under its reserve and is marked the same way. Replacing it is task-d41's. A voter whose reports stop, cut off or stopped, is forgotten after 10 s, so the reserve runs only while the voter can catch up; one that comes back starts over, 30 s behind before a reserve. A new leader, or a new ballot, starts with nobody tracked. Every number is a first guess, to be set from the Jepsen partition cell's runs.

Not yet bounded, and owned: the executed-history set (one identity per command executed, which recovery asks about) and its execution ordinals (one per command executed, which the possible-fast rule reads, task-d71), the tombstones kept for keys no longer written, and every durable row of an executed command grow with history until quorum-safe forgetting trims below its floor (task-d27), whose trim drops the identities and the ordinals together, the ordinals then numbered from a counter of their own rather than from how many are kept; disk headroom before a checkpoint is task-d27's too.

<a id="s14"></a>
## 14. Evaluation and architectural milestones

<a id="s14-1"></a>
### 14.1 Matched workload comparisons

Measure sequential coordination, mixed regional disjoint/hot writers, transactions/CAS, current/historical/large reads, native leases, Kine Lease-object churn, watches, retries and administration. Include three/five voters, local/remote/migrating collectors and many sparse plus hot domains. Report percentiles with samples/errors/achieved load, CPU/RAM/WAN/disk bytes, path rate, recovery and expiry lateness.

Compare transport variants only in controlled harnesses with equal semantics/durability/auth: framed postcard QUIC, framed postcard TLS/TCP and gRPC baseline. These are not three production stacks. Distinguish serialization, direct evidence, transport isolation and observer offload. Include warm/cold, small/large, loss/burst and simultaneous snapshots/watches. One native create/CAS/delete command, push watches, no per-op federation and no hidden CurrentRevision pre/post round trip are observable requirements.

Targets depend on chosen regions/workloads and measured reference. SwiftPaxos's value is demonstrated service benefit, not an attractive arrow count. A throughput peak with dropped work is not a latency improvement.

<a id="s14-2"></a>
### 14.2 Capability milestones

| Milestone | Deliverable and exit condition |
|---|---|
| M0 | Domain/API oracle, schema/vectors, deterministic runtime and message/packet/disk models; reproducible histories and injected bugs detected |
| M1 | Fixed source-exact SwiftPaxos and authenticated QUIC; reordered/recovery guards and no speculative leakage |
| M2 | Durable KV/MVCC/transactions/retries/read/retention; acknowledged results survive lost volatile evidence |
| M3 | Push watches, private Kine TTL/native leases/fencing and real API-server storage behavior |
| M4 | Browser/device/WIF, policy sessions and independent node issuance/bootstrap; negative identity and outage tests |
| M5 | Quorum-safe forgetting, observer staging, permanent voter replacement, sealed handoff, restore and upgrade; modeled and fault-tested |
| M6 | Shared-journal, observer and client-aware service qualification; supported Kine/platform/security scope and matched WAN evidence |

These are capability groupings, not merge order; Section 23 and the task DAG control dependencies. Design auth alongside M0-M2; M4 is integration completion, not permission for late security. A bounded fixed-membership preview can precede M5, but general production requires permanent replacement and bounded protocol state without every original voter returning.

<a id="s14-3"></a>
### 14.3 Journal, observer and placement experiments

Keep external guarantees, resource budgets, real revision semantics and deployment fixed when comparing. Report native/Kine separately and retain Raft/Multi-Paxos plus all-to-all-ack baselines. Test 3/5 voters; observer counts 0/1/10/100 as experimental loads, not promised support; home/distributed/migrating traffic; direct watches versus relays; one versus many journal groups; strict versus qualified replay projection; separate fresh redb/Fjall fixtures.

Report p50/p95/p99/p99.9 mutation, per-region event and read latency; sustainable load at stated latency target; records/bytes/syncs per operation/group; source bandwidth, observer lag, queues, index memory, checkpoint/rewrite costs; handoff pause, full recovery and expiry lateness. Include one voter absent, source loss, actual authentication, compaction and steady maintenance. Exercise the explicit five-voter 2-2-1 whole-region-loss schedules in Section 21.5, separating fixed-fast-set loss with a surviving leader from leader-region loss and subsequent recovery; measure the bare-majority interval and restoration of failure margin. Never label strict journal+redb as one-fsync or replay mode as faster without measurements.

<a id="s15"></a>
## 15. Decisions requiring implementation evidence

Selected defaults are domain-local ordering; C2; three to five voters; trusted regional frontends and Kine collectors; postcard/QUIC; independent observers; isolated bulk traffic; replicated native renewals/private Kine TTL; conservative expiry; service-owned OIDC and WIF; independent node issuance; deterministic development; shared journal/checkpoint authority with redb materialization.

Remaining evidence is explicit: source-to-durable mapping and authoritative cuts; full learning/recovery and result preservation; bounded dependencies and quorum-safe floors; sealed handoff/client refresh; finalized observer history/progress/authorization; Rust/Go parity; composed storage/checkpoint recovery; supported IdP/OS/Kine builds and matched performance. Replay working-state mode and observer read fences are gated optimizations. Fixed single-store and fixed-membership increments are references, not competing production architecture.

No library selection proves the service extensions. Do not substitute assumptions about healthy clouds, rare faults or attractive benchmarks for these gates.

<a id="s16"></a>
## 16. Selected stack and ownership

<a id="s16-1"></a>
### 16.1 Dependency candidates and version policy

redb remains production materialized state, not a dependency of common semantics. Each local domain has one state adapter while many streams share bounded journal shards. redb ordered snapshots/single-writer transactions fit the model but copy-on-write, versions, long views and synchronization consume resources. No superiority over LSM is assumed. Fjall comparison uses identical logical semantics in fresh isolated storage. [I1-I4, I22-I24]

Use Rust 2024 and initial declared minimum 1.90 matching the selected redb. task-01 resolves/builds the entire graph/toolchain on Linux x86_64/aarch64; one crate's MSRV is not proof the workspace builds. The following are recorded starting pins from the original 2026-09-11 dependency review (storage rechecked 2026-09-12), not a compiled lockfile or a new current-version verification. Commit Cargo.lock, go.sum, toolchain/tool hashes and build with locked resolution. [I1]

| Layer | Starting candidates | Boundary |
|---|---|---|
| State | redb 4.5.0 | Ordered synchronous projection and actual StorageBackend fault tests |
| Experiment | fjall 3.1.10 | Single-writer, explicit SyncAll; not linked in production |
| QUIC | quinn 0.11.11; quinn-proto 0.11.17 | Production runtime and matched protocol simulator; use resolved quinn-udp |
| TLS | rustls 0.23.44, AWS-LC | Explicit provider, ordinary certificate validation and TupleSky identity |
| Async shell | tokio 1.53.1 | Outside pure core; bounded I/O/tasks |
| Encoding | postcard 1.1.3; serde 1.0.230; bytes 1.12.1 | Frozen bounded schemas, not ordered-key encoding |
| Digests | blake3 1.8.7 | Domain-separated command/checkpoint identity, not token/password cryptography |
| OIDC/OAuth | openidconnect 4.1.0; oauth2 5.0.0 | Upstream client flows; not a ready-made service authorization server |
| HTTPS client | reqwest 0.12.28 | Deliberate compatibility with selected OAuth stack; no implicit redirects/proxies |
| HTTP control | axum 0.8.9; tower-http 0.7.1; hyper 1; hyper-util 0.1; tokio-rustls 0.26 | Identity/admin only, never native KV/consensus |
| JWT | jsonwebtoken 11.0.0 with aws_lc_rs | Distinct issuer/algorithm/purpose verifiers |
| Certificates | rcgen 0.14.10; x509-parser 0.18.1; rustls-pki-types 1 | Narrow issuer and parsing, not bypassed validation |
| Secrets | secrecy 0.10.3; zeroize 1.9.0; getrandom 0.4 | OS production entropy and best-effort erasure |
| CLI storage | keyring-core 1; apple-native-keyring-store 1; zbus-secret-service-keyring-store 1 | Explicit platform stores, no plaintext fallback |
| Telemetry | tracing 0.1; tracing-subscriber 0.3.23; prometheus-client 0.25.1; hdrhistogram 7.6.0 | Redacted bounded diagnostics; no mandatory OTLP/gRPC |
| CLI/config/errors | clap 4.6.6; toml 1.1.6; thiserror 2.0.20; anyhow 1 | Strict typed config, library errors; context at binary boundary |
| Deterministic tests | rand_chacha 0.10.0; proptest 1.11.0; loom 0.7 | Named test RNG/property/local concurrency, not cluster proof |
| Development tools | arbitrary 1; libfuzzer-sys 0.4; criterion 0.8.2; tempfile 3 | Fuzz/microbench fixtures only |
| Go edge | quic-go v0.62.0 and a full Kine commit | Restricted native codec/collector/backend, no voting state machine |
| Shared journal | raft-engine Git pin in Section 16.4 | Storage reuse only, no raft-rs |

Major-only entries select a family; task-01 reviews an exact patch. Cargo toml requirement is `=1.1.6` despite upstream spec build metadata. cargo-deny/nextest/fuzz/TLC/Mermaid tools have a reviewed checksummed manifest. No floating branches, silent feature activation, unreviewed override or prerelease bridge. Dependency updates are separate PRs rerunning affected compatibility/recovery/security/simulation suites.

<a id="s16-2"></a>
### 16.2 Feature selection

This intended fragment is executable input to the dependency task, not evidence that it already builds:

```toml
[workspace]
resolver = "3"

[workspace.package]
edition = "2024"
rust-version = "1.90"

[workspace.dependencies]
redb = { version = "=4.5.0", default-features = false, features = ["std"] }
quinn = { version = "=0.11.11", default-features = false, features = ["runtime-tokio", "rustls-aws-lc-rs"] }
quinn-proto = { version = "=0.11.17", default-features = false, features = ["rustls-aws-lc-rs"] }
rustls = { version = "=0.23.44", default-features = false, features = ["std", "aws_lc_rs"] }
tokio = { version = "=1.53.1", default-features = false, features = ["rt-multi-thread", "macros", "net", "time", "sync", "signal", "io-util"] }
postcard = { version = "=1.1.3", default-features = false, features = ["alloc"] }
serde = { version = "=1.0.230", default-features = false, features = ["derive", "alloc"] }
bytes = "=1.12.1"
blake3 = "=1.8.7"
openidconnect = { version = "=4.1.0", default-features = false }
oauth2 = { version = "=5.0.0", default-features = false }
reqwest = { version = "=0.12.28", default-features = false, features = ["json", "rustls-tls-webpki-roots-no-provider"] }
jsonwebtoken = { version = "=11.0.0", default-features = false, features = ["aws_lc_rs"] }
rcgen = { version = "=0.14.10", default-features = false, features = ["aws_lc_rs", "x509-parser", "zeroize"] }
raft-engine = { git = "https://github.com/tikv/raft-engine", rev = "097c499a19fbb38754c73aa2f31532329df7c0c6", default-features = false }
```

Use DER in the reference signer; PEM only at a needed operator import boundary. HTTP TLS integration stays in auth binaries. Audit feature unification for native TLS, other providers/HTTP3 or accidental default features. Explicit rustls AWS-LC does not eliminate independent OIDC signature dependencies. [I5, I6, I10-I14]

One schema crate has separate logical/wire/store modules. Dependency or engine-file version does not change command identity. Avoid broad RPC/actor/policy/ORM frameworks. The narrow store port preserves semantics for experiments, not arbitrary database support; a Raft crate cannot implement SwiftPaxos by replacing transport.

<a id="s16-3"></a>
### 16.3 Ownership boundaries

Follow Section 11's package table. Types contain no I/O/clocks/secrets. Consensus/state contain no async tasks, native database types or external verification. Common storage owns codecs/guards/materialization/replay, not quorum decisions. Journal adapter owns native LogBatch/codec/filesystem mapping, not authorization or retention policy. Physical state adapters own transaction/view/lifecycle mapping without duplicated MVCC/CAS/TTL.

Transport owns connection state but cannot infer consensus order. API owns admission/collector/output gating; auth owns verification and credential services, not policy bypass from token scope. Membership controller does not invent quorum certificates; observers do not grant themselves voter roles. Runtime dispatches production ports without an alternative protocol implementation. Testkit/simulation/tools never link into production as a weak-mode feature.

`bins/coordd`, `coord-authd`, `coord-node-issuer` and `coordctl` compose declared roles. The issuer works before quorum; colocated brokers have separate credentials and budgets. Frontend-only/observer-only modes mint no voting identity. `adapters/kine` owns restricted Go protocol-client and backend mapping, no new revision counter, SQL emulation or local unconditional expiry. Future spec/fixtures/tests/xtask directories hold reviewed models and tooling, not generated unreviewed protocol definitions.

<a id="s16-4"></a>
### 16.4 raft-engine selection

The reviewed engine supports shared multi-group logging/write grouping, entry indexes, small in-memory-indexed key/value metadata and explicit physical reclamation. It is a candidate for a recovery journal, not the complete MVCC store. [R1]

Commit `097c499a19fbb38754c73aa2f31532329df7c0c6` adds extensible ValueCodec/MessageExt and codec-aware entry APIs such as add_entries_with. Implement a bounded postcard codec; the change is not built-in postcard support. Pin this or a separately reviewed descendant and qualify actual feature/platform resolution. Do not assume old published crates expose the interface or enable JSON/bincode just to obtain it. [R2, R3]

Transitive protobuf inside the engine does not place protobuf on native wire. No raft-rs, RawNode, Ready, Raft terms or Raft conflict-truncation rules are introduced.

<a id="s17"></a>
## 17. Storage, journal, materialization and recovery

<a id="s17-1"></a>
### 17.1 Lifecycle and logical collections

Bind manifests to cluster/domain, local replica incarnation, StorageStreamId, journal shard, selected state engine/profile, schema and checkpoint lineage. Protect local roots with exclusive locks and dedicated encrypted deployment storage; replicas never share writable files. redb projection uses `domain.redb`; a disposable Fjall generation has its own directory layout.

Startup opens existing journal and selected recovery sources. Explicit genesis and inactive observer/learner creation are separate. Missing/empty/corrupt/identity-mismatched files are not permission for create-or-open to resurrect an empty voter. Local locks do not fence copied disks elsewhere. Replay mode rebuilds working projection under Section 17.16, not from the newest directory name. [I4, I23]

Common schema owns stable logical collection IDs, canonical values and reviewed ordered-key encoders. Values use bounded `StoreEnvelopeV1 { record_kind, schema_version, payload }`; postcard is not an ordered-key codec.

| Collection | Key | Value/requirements |
|---|---|---|
| meta_v1 | Stable ASCII field name | Origin/incarnation/genesis, formats/features, execution/KV/retention/floor frontiers, local applied stamp and batch digest |
| config_v1 | Epoch | Exact voters/key generations/quorums/sealed-active state and certificates; retain historical evidence |
| payload_v1 | 32-byte command ID | Immutable canonical command/admission context; rehash on read/import |
| protocol_v1 | Epoch, ballot, command ID | Source preaccept/accept/recovery, dependencies and publication prerequisites; newer promise alone does not erase old state |
| execution_v1 | Established position | Command/result identity and reconciliation information, never receipt order |
| executed_v1 | Command ID | Applied identity/position/result, retained under semantic recovery floor |
| kv_current_v1 | Namespace, key | Value/create/mod/version and native or Kine lease metadata |
| kv_history_v1 | Namespace, key, KV revision | Version/tombstone and metadata for historical API |
| events_v1 | Revision, ordinal | Complete ordered revision with previous/new values/metadata. In segments beside the store, not in it, but for the rows compaction kept ([Section 17.17](#s17-17), point 3) |
| lease_v1 | Lease/binding ID | Principal, generation, TTL, renewal, purpose and deletion budget |
| lease_keys_v1 | Lease, namespace, key | Reverse binding/generation/mod-revision index |
| session_v1 / policy_v1 | Session / stable policy key | Identity/ceiling/rule generations and ordered revocation/permissions |
| auth_grant_v1 | Hashed code/family ID | Admission/PKCE commitments and consumed/refresh state; no raw bearer or private keys |
| retry_v1 | Session, client, sequence | Canonical operation digest and exact retained result |
| retry_floor_v1 | Session, client | Retired floor and bounded outstanding window |
| checkpoint_v1 | Checkpoint ID | Common root, certified boundary/floor and activation evidence |

Protocol state cannot be reduced to a Raft-like last_applied: application snapshots do not recreate unresolved dependency/vote obligations. Physical placement is adapter-private; logical schema/index maintenance is common.

*Proposed by task-d117's design step ([Section 17.17](#s17-17)):* the per-command protocol rows (`protocol_v1`'s dependency and proposal rows, `pending_payload_v1`), the retry rows (`retry_v1`, `retry_floor_v1`) and executed history (`execution_v1`, `payload_v1`, `decided_v1`) leave the projection. Its code steps are built but for the history digest: `meta_v1` is written once a commit (point 5), and the journaled store's projection holds no `protocol_v1` or `pending_payload_v1` row (step 2), no `retry_v1` or `retry_floor_v1` row (step 3; store format 6) and no `execution_v1`, `payload_v1` or `decided_v1` row (step 4; store format 7): they are kept in the recovery map in memory, carried by the local image and rebuilt from it and the journal above it (points 2 and 4), executed history until a segment holds it (point 3). The reference store keeps its rows. Each of its code steps amends this table as it lands.

*Amended by task-d113's design step: the payload, dependency and executed rows keyed by order.* This is a design step; nothing below is built. The table above keeps today's keys until the code step lands.

**Why: the materializer's profile** (#185, [6810986014](https://github.com/tuplesky/tuplesky/pull/185#issuecomment-6810986014); local, the carry at `413fd66a`, five voters, `replay`, tmpfs, 30 and 120 callers).
- **Measured:**
  - A follower writes 10.7 to 10.9 rows a command and the leader 11.6 to 11.8, about 2.3 KB.
  - Yet the materializer writes 38 KB a command to the file at a follower and 46 KB at the leader: about 9.4 and 11.3 fresh 4 KiB pages, the same at both loads.
  - A commit holds 4.3 and 11.3 commands locally, and 3.25 and 7.55 at the runner's leader.
  - The thread is 116 to 138 µs a command at the leader and 100 to 120 at a follower.
- **Why a row costs a page, and the digest-keyed rows two** (review on #233, [6813025752](https://github.com/tuplesky/tuplesky/pull/233#issuecomment-6813025752)):
  - The payload, dependency and executed rows are keyed by the command's digest, so each lands on a leaf no other command in the commit touches.
  - Their tables are large: after 100,000 operations a follower's `payload_v1` has 25,597 leaves under 533 branch pages, `protocol_v1` 6,988 under 153, and `executed_v1` 2,988 under 65. So a commit's commands share neither a leaf nor the branch page above it, and each row copies both.
  - History and current rows are keyed by key, so they share a leaf only where a commit's commands write nearby keys.
  - The retry and retry-floor tables are small (14 leaves and 2 in that run, whatever its length), so their rows cost a fraction of a page. Every commit copies those leaves anyway.
  - redb copies a page on write, rebuilds it, checksums it at the working commit and writes it at the next durable commit.
- **The thread's split:** copy-on-write allocation 17 to 19%, the leaf's rebuild 16 to 17%, page lookups 11 to 14%, working-commit checksums 11 to 12%, durable-commit `pwrite` 12 to 15%, freed pages 7 to 9% in all. That is 74 to 86% that follows pages. Reopening the table for every row is another 5 to 6.5%, and it follows rows, not pages.

**What is keyed by what today:**

| Row | Collection and key | Written | Common hash |
| --- | --- | --- | --- |
| Executed | `executed_v1`, the command identity (`codecs::executed_key`) | at execution (`retry::executed_update`) | yes |
| Payload | `payload_v1`, the command identity (`rows::payload_key`) | at intake: a vote, an adoption, the leader's proposal batch, a Sync's installation, a fetched payload, a catch-up install | the executed ones only (`export.rs` keeps a payload only if `executed_v1` holds its command) |
| Dependency | `protocol_v1`, epoch, tag and command identity (`rows::dependency_key`) | at intake, and again where ACCEPT follows in a later batch | no: `protocol_v1` is node-private |

`execution_v1` (0x0005) is registered and specified in the table above as keyed by established position, and nothing writes it. Two readers already name it as their fix. `executed_order` (`coord-storage/src/protocol.rs`) and `ExecutedOrder` (`coord-daemon/src/catch_up.rs`) each read the whole of `executed_v1` to recover the order of execution, "and a durable position index is what would make it less".

**The layout:**

| Row | Key | Written | Common hash |
| --- | --- | --- | --- |
| Executed | `execution_v1`: the execution position, big-endian. The value gains the command identity | at execution | yes, in place of `executed_v1`, which is no longer written |
| An executed command's payload | `payload_v1`: the execution position | at execution, moved from the pending row in the same transaction | yes |
| A payload not yet executed | `pending_payload_v1`, a new node-private collection: intake order | at intake; deleted when it moves, or at a Sync's release (task-d24) | no |
| Dependency, and the leader's proposal row while it is written | `protocol_v1`: epoch, tag and intake order, with the command identity as the key's suffix: `epoch (8) \| tag (1) \| seq (8) \| ordinal (4) \| command (32)`, 53 bytes against 41 by command. The value is unchanged (step 1, #237) | at intake; a rewrite stays in place | no, as today |

- **Intake order is the journal position of the record that brings the row,** `LocalJournalSeq`, the order replay applies (Section 17.16.4), and the row's ordinal within that record.
  - It is unique for a projection's life: a missing or empty journal is not permission to create (above), and a voter that starts fresh installs a shared image, which holds no node-private rows.
  - The sequence doesn't restart under a live projection: `project` refuses a record that isn't the successor, attach refuses a lost journal prefix, and the strict worker numbers each group in one stamp. The key carries no generation prefix, and needs none, since a projection that starts over holds no node-private rows (step 1, #237).
  - The command identity is the key's suffix, not part of the value (step 1, #237, against the design step's "the value gains the command identity"). The value's format is unchanged, so every reader of it still decodes it, and the 53-byte key describes itself to trim's classification and to the layout check. It costs 32 bytes a key, on node-private rows only.
- **The store's lowering assigns the keys, not the machine.** The journal's records keep naming these rows by command: the `StoreUpdate`s built in `coord-consensus/src/rows.rs`, used at more than twenty sites, and `retry::executed_update`. So neither the journal's format nor the consensus crate changes.
  - `lower_update` (`coord-storage/src/lowering.rs`) runs record by record from `project` (`journaled.rs`) and from the worker.
  - It maps a put or delete by command onto its intake key through the index below. It keys an application outcome's executed row by the record's own position.
  - Replay lowers the same records at the same journal positions, so it writes the same keys.
- **The move at execution.** When the lowering lowers an executed row, it moves the command's pending payload to `payload_v1` under that position. A pending row that is written and moved within one commit is never written.
  - A catch-up install brings its payload and executes in the same turn, so its pending row usually isn't written at all.
- **A commit's rows share leaves.** A commit's execution positions are consecutive, and so are its records' journal positions. Each ordered region then dirties its right-hand leaf once a commit, plus fresh pages for its bytes. The regions are `execution_v1`, `payload_v1`, the pending table's two ends and the dependency rows.

**1. The index by command.** Under this layout, these readers need it:

| Reader | Today | Under order keys | Index by command? |
| --- | --- | --- | --- |
| Boot (`read_protocol`, `read_history`, `coord-storage/src/protocol.rs`) | scans the epoch's dependency rows; reads `payload_v1` and `executed_v1` once per row; scans all of `executed_v1` and sorts it | scans the dependency rows and the pending payloads; scans `execution_v1` in key order, with no sort; reads an executed record's payload at its position | no: it reads every row it joins, and builds the index from them |
| Catch-up served (`ExecutedOrder`, `page`, `catch_up_entry`, `coord-daemon/src/catch_up.rs`) | all of `executed_v1` into memory at the first ask, then three point reads a command | one range of `execution_v1` and one of `payload_v1` from the requester's frontier | only for the decided record, the dependency row |
| A campaign's executed rows (`catch_up::executed_rows`, task-d77) | `catch_up_entry` by command | the dependency row through the index | yes |
| Resolve (`retained_answer`'s `requested()`, `bins/coordd/src/serve.rs`) | `payload_v1` by command | the retry row, read by retry key as now, names the position (`RetryRecordV1::position`); the payload is `payload_v1` at that position | no. A resolve is answered with a result only from a retry row, and only then is the request needed |
| Settling from the record (`records_for`, `coord-daemon/src/settle.rs`) | retry rows | unchanged | no |
| Trim (`plan_trim`, `classify`, `executed_within`, `coord-checkpoint/src/trim.rs`; `coordd` doesn't run it yet, task-d27) | scans the protocol rows; reads `executed_v1` by command for each dependency row | scans them in intake order; takes the position from the index's executed part | yes |
| The trim fence (`TrimFence::command`, `coord-checkpoint/src/trim.rs`; a library reader whose only callers are tests today, for task-d27's wiring) | `executed_v1` by command, after trim has removed the command's protocol rows; no row means `Admit` | the index's executed part gives the position, and `execution_v1` at that position confirms the command; no entry means `Admit`, as today | yes, and it must outlive the protocol rows (Codex on #233) |
| A divergence stop (`catch_up::mismatch`'s `executed_record`; `settle::executed_near`, which scans all of `executed_v1`) | by command; a whole-table scan | a range of `execution_v1` around the two positions; the command's own row through the index's executed part | once, at a stop |
| The store's own writes: ACCEPT's rewrite, a pulled command's `dependency_delete` (task-d08), `payload_delete` (task-d24), the move | by key | through the index | yes |

So boot, catch-up served and resolve need no index by command here. Boot reads every row it joins, and catch-up and resolve read by position. What does need it is the campaign, trim and its fence, a stop and the store's own writes.

**The table is complete** (review on #233 went through every use outside tests of the three collections and of `executed_key`, `payload_key`, `dependency_key` and `proposal_key`). Outside it, the code step also touches:
- **The two emptiness checks:** `check_target` in `coord-checkpoint`'s `install.rs`, and `restore.rs`. They test the common-hash collections and `protocol_v1`, so they must test the new pending collection too, or a target holding pending payloads passes as empty.
- **`executed_v1` as a name.** The records keep it (`0x0006`, keyed by command), and the table goes. The registry says so, or `in_common_hash` and the image's walk still count an empty collection.
- **Unchanged:** `ADMISSION_COLLECTIONS` in `worker.rs` reads a batch's updates, not the tables, so it stays as it is.
- **Smaller:** `coord-store-bench`'s executed-row count, the divergence report's text in `bins/coordd/src/serve.rs`, and the fjall engine's collection list.

**The index lives in memory, in the store, in two parts with their own lifetimes** (the second from Codex's review on #233). Each maps an 8-byte prefix of a command identity, and the row named carries the whole identity, so a prefix collision is settled by reading the row. A prefix held by two commands keeps both entries.
- **The intake part:** each live intake-keyed row, a pending payload or a dependency row, to its intake order. An entry lives as long as its row: it goes at the move, at a Sync's release, at a pulled command's `dependency_delete` and at trim.
- **The executed part:** each retained `execution_v1` row to its position. An entry lives as long as the executed row, not the intake rows. After trim has removed a command's protocol rows, or on a voter that installed a shared image and never held them, the fence, a stop and trim still find the command's position.
- **Pages: none.** No durable row is written for either part, so neither puts the random leaf back.
  - **This is the step's condition, not a choice among equals** (review on #185, 6812429771). A durable table keyed by command identity would put back one random page a command of the three this step removes. In review's redb measurement, at 50,000 commands retained, three rows a command cost 32.2 µs and 24.9 KB written under digest keys against 7.4 µs and 2.4 KB in key order. The digest-keyed cost grows with the table (24.9, 32.2 and 47.7 µs at 2,000, 50,000 and 300,000), and the ordered cost stays near 6 to 7.
  - **So every reader in the table above gets a command's position from memory or from an ordered scan, never from a durable row keyed by command.** Boot, catch-up served and resolve need no index (boot builds it from the rows it reads, catch-up reads by position, and resolve finds the position in the retry row). The campaign's executed rows, trim, the fence, a stop and the store's own writes take it from the in-memory index, which is rebuilt at open from scans boot already makes. The journal is not read for it.
- **Built at open:**
  - the intake part from a scan of `protocol_v1` of its own, at attach and at the worker's open, not from boot's read (step 1, #237): review read about 0.9 s to build it at 10⁶ rows. Step 2 adds one scan of the pending payloads, which hold only what is not executed;
  - the executed part from the scan of `execution_v1` that boot makes anyway. Today `read_history` reads all of `executed_v1`, so the open reads no more pages than it does now.
  - A shared image's install builds the executed part from the image's `execution_v1` rows, whose values carry the command.
- **The open's cost (inferred):** an insert for each executed row read, about 0.1 µs, so about 0.1 s at 10⁶ retained executions, beside the read boot already makes of them: about 90 bytes a row, some 22,000 pages at 10⁶.
- **Kept by the lowering.** Each commit's changes are published with the commit. A reader pins its snapshot first and then asks the index:
  - a row added after the snapshot reads as absent, which is that snapshot's answer;
  - a row deleted after the snapshot reads as absent too, which is a later snapshot's answer and what its reader would get next.
  - A third case, a row deleted and written again under a new key after the snapshot, is ruled out for snapshot readers by rule (c) below. A commit whose outcome isn't known is rule (d), and a recovery cut's overlay is rule (e).
- **Memory (inferred):**
  - The intake part takes 39 to 46 bytes a live row, as review measured it on #237 (the design step inferred 24 to 32): a 24-byte slot in an ordered set, and the set's nodes. It holds the pending payloads and every dependency row the store keeps, and at the leader the proposal row too, so two entries a command there. In `coordd` today that is every row, since nothing trims (task-d27): about 46 MB a million commands at a follower, without bound. Its entries go on the metrics line, and what bounds it before task-d27 is in task-d113's plan entry.
  - The executed part takes about 16 to 24 bytes for each executed command retained, an 8-byte prefix and an 8-byte position with the map's overhead. That is every executed command until a floor forgets a prefix of `execution_v1`, about 24 MB at 10⁶.
  - Both are the same order as what boot already loads, every dependency row and every executed identity at 32 bytes each.
  - `ExecutedOrder`'s 32 bytes an executed command goes.
- **CPU (inferred):** a map insert or removal for each row lowered, one more insert for each command executed: under a microsecond a command a voter, below 0.001 ms an operation. The sizes below are unchanged by the executed part.
- **Not taken:**
  - a durable index keyed by command, which is the random leaf again;
  - a durable index batched by order (one row a commit listing its commands). It would let the open read about 40 bytes a command instead of dependency rows, but the open reads those anyway.

**The lowering's rules:** (a) to (d) from review on #233 ([6813025752](https://github.com/tuplesky/tuplesky/pull/233#issuecomment-6813025752)), and (e) from reading for the code step. None changes the layout. Each has a test in the code step.
- **(a) A payload put for a command already executed is dropped.**
  - Today such a put overwrites the same row with the same bytes, so none of the `payload_update` sites (thirteen in `coord-consensus` and one in `serve.rs`) has had to rule it out: a late fetch, a vote or an adoption that arrives after the command executed.
  - Under this layout it would write a pending row that nothing moves or deletes. So the lowering writes nothing for it when the index's executed part holds the command.
  - The test delivers one after execution and checks that the pending table stays empty.
- **(b) An executed row with no pending payload is refused.**
  - The move needs the payload in the pending table, or earlier in the same commit. A command executes only after its payload is in hand (a vote, the proposal batch, a Sync's installation, a fetch or a catch-up install), and each of those puts the payload first. So an executed row with no payload to move is a broken invariant, not a case with a rule.
  - The projection refuses it, as it refuses a base that doesn't extend it. Otherwise `payload_v1` would have a hole at that position, and a donor's range read and the shared image would be short a row.
  - The code step checks each executing path against the rule. A negative control lowers an execution with no payload and sees the refusal.
- **(c) Through the index, a snapshot reader looks up executed commands only.**
  - A row deleted after a reader's snapshot and written again under a new intake key would give an answer neither snapshot holds. That is a command a Sync released and the next leader proposed again. The index then names the new key, and the reader, finding no row there in its snapshot, sees "absent" for a row both snapshots hold.
  - An executed command's rows are never deleted and rewritten under a new key: its execution and payload rows are keyed by position, its dependency row's rewrite stays in place, and a Sync releases only commands that aren't executed. So the lookups the readers' table makes are safe: catch-up, the campaign, trim, the fence and a stop all ask about executed commands.
  - The store's own writes read the intake part inside the write transaction, which holds the latest state. The code step keeps any snapshot reader that asks about a command not executed out of the intake part. If one is ever needed, each entry gains the sequence that wrote it, so a reader can tell an entry newer than its snapshot.
- **(d) The index follows the commit's outcome.**
  - A commit that returns an error publishes nothing.
  - A commit whose outcome isn't known already puts the store in `MaterializationUncertain` with the meta it wrote (`pending_meta`), and the store settles it by reading the meta back. The index's changes for that commit are held with `pending_meta`. They are published if the meta shows the commit landed, and dropped if it didn't.
  - A store that quarantines drops the index with it, and the next open rebuilds it from the store.
- **(e) An overlay lowers its rows with the same key assignment** (found reading for the code step, after review). Two readers lay rows the projection doesn't hold yet over a pinned snapshot, and both hold the journal's updates as they are, keyed by command:
  - **the recovery cut** (`RecoveryCut`, `cut.rs`): built in `journaled.rs` from the records between the snapshot's stamp and the durable head. `read_protocol` and the campaign's report run over it under `replay`;
  - **the planning view** (`apply.rs`): an execution group's own writes, laid over the projection while the group is open.

  Laid over a projection keyed by intake order and position, a by-command row would not replace the row it rewrites. A dependency row rewritten at ACCEPT but not yet materialized would then read twice, once under each key, and a delete wouldn't hide its row.
  - So the key assignment is one function, used by the lowering and by each overlay's `extend`.
  - It takes a record's updates, its journal position and the index, and gives the lowered rows.
  - An overlay keeps the index's changes for its own records, over the index at its snapshot's stamp. The cut then reads the keys materialization will write, as it now reads its rows ("the overlay replays the same `StoreUpdate` rows the materializer would write").
  - **The timing, as built (step 1, #237).** The index moves as a commit returns, together with the read gate, before the store takes the engine back: a commit's changes are published when it returns OK, ahead of `set_completed`. A recovery cut takes the index only when the index's stamp equals its snapshot's, so its overlay assigns keys from the index as of that snapshot, never a later one. If the two differ, it pins again, up to 64 times, then returns `Busy` ("the projection moved on under every attempt at a cut").
  - The planning view's group holds application rows, so step 1's dependency rows don't reach it. Step 2's executed and payload rows do.

**2. Which order: the execution position for executed rows, and intake order before execution.**
- **Executed rows and executed payloads take the execution position:**
  - it is replicated: every voter executes the same command at a position, so these rows stay in the common hash and the shared image;
  - it is known when they are written;
  - every row lands at the right-hand end: a voter never executes out of position order.
- **Why nothing executes out of position order.**
  - The store refuses an application whose base isn't its queued frontier, or whose position isn't above it (`JournaledStore::submit`: `StaleBase`, `PositionNotAfterBase`).
  - The projection refuses one that doesn't extend it (`project`: "durable record's base does not extend the projection").
  - Catch-up installs are contiguous from the requester's frontier (`ExecutedOrder::between`, `catch_up::page`), and a Sync's commands execute through the same path.
  - So the case of a command executed out of position order doesn't arise at a voter. What does differ is the order of intake from the order of execution.
- **Payload and dependency rows before execution take intake order.** They are written before the command has a position, and each voter writes them at its own journal position, so these keys are node-private. The leader's sequence number isn't used: it is ballot-scoped, and a vote before the proposal, a Sync's installation and a catch-up install have none.
- **What intake out of execution order does.** A command held across a leader change, installed by a Sync or fetched late executes after commands taken in after it.
  - Its move then deletes from an older leaf: a page for that command alone.
  - Its dependency row's rewrite, at ACCEPT after recovery, lands on its old leaf, as every rewrite does today.
  - So recovery and a late fetch pay a page a command where they are out of order, which is what every command pays today.

**3. The durable format, and how an existing projection moves.**
- **What changes:**
  - the projection's layout: four rows' keys and one new node-private collection;
  - the common hash's membership: `execution_v1` in place of `executed_v1`, and pending payloads out;
  - the shared image: `payload_v1` and `execution_v1` by position. So `SharedCheckpointV1`'s version is raised, and the scrub reads the new layout (task-d37).
- **What doesn't change:** the journal's records, the wire, the consensus crate and what a vote rests on.
- **A domain runs one layout,** as task-d105's design step sets for its own (#208).
  - Two voters on different layouts would export different roots, and their floors (task-d27) wouldn't count together.
  - The layout is recorded at initialization and compared at every open. Step 1 (#237) built it: `STORE_FORMAT_VERSION` is 2 (`coord_store_api::registry`), recorded under `meta_fields::FORMAT_VERSION` when redb or fjall initializes a store. Building the index refuses a store that records another format, or holds a 41-byte dependency or proposal key, with the reason, class `Unsupported`. A local checkpoint's identity list carries the field.
  - A live store or image of the other layout is refused with the reason (Section 17.7: an unsupported format fails before admission).
  - This task doesn't wait to share task-d105's layout change. Nothing is deployed, so a second layout change costs a test domain nothing.
- **An existing projection doesn't move in this step.** Nothing is deployed in production, so a store of the old layout is refused and a test domain starts fresh.
- **The conversion is a release condition** (review on #233), carried in the plan the way the catch-up page size is. The first release that promises an upgrade in place needs the conversion below built.
- **`replay` rebuilds from the journal only above its selected local checkpoint** (correcting the order's premise). The journal's prefix is retired at each publication under both profiles (Section 17.16.3, step 4), so below C the rows are only in the local image, in the old layout (Section 17.16.4). Under both profiles a move needs the image converted. They differ in which artifact:
  - **`replay`:** convert the selected local image offline into a new generation, then replay `(C, J]` onto it. The suffix replays as it is, since its records name rows by command and the new lowering keys them.
  - **`strict`:** the projection is the durable state at every commit, and a restart replays only above its stamp. So the live projection itself is converted offline as a new generation, selected only once durable, with the old kept until then (Section 17.7's generation replacement).
  - **The conversion is lossless and mechanical.** It joins `executed_v1` with `payload_v1` by command into `execution_v1` and `payload_v1` by position, and gives every other payload and dependency row an intake order in key order. It is linear in the projection. It isn't built: a local image implies no conversion command (Section 17.16.1), and one is built only if a deployment needs it.

**4. What forgetting, the history sweeps and the checkpoint image read.**
- **task-d110's sweep and task-d111's forgetting by order** (its cut (d), #221) **read no rows** (correcting the order's premise).
  - `forget_history`, `forget_in_order`, `forget_one` and `sweep_history` (`coord-consensus/src/follower.rs`, and the leader's `forget_history` in `leader.rs`) drop entries from the machine's maps in memory, and write no row either.
  - The layout doesn't touch them.
- **Durable forgetting is task-d27's trim, and `coordd` doesn't run it yet.** No payload, executed, dependency or proposal row is reclaimed today.
  - Its plan scans the protocol rows through the floor's epoch, and for each dependency row reads `executed_v1` by command to see whether it executed at or below the boundary (`executed_within`).
  - Under order keys it scans the same range in intake order and takes the position from the index's executed part. Its deletes fall in runs of intake order, not one leaf each.
- **Once a floor forgets executed history,** the prefix of `execution_v1` and `payload_v1` below it is one range delete. Today nothing deletes either, and `executed_v1` is read whole at boot (`read_history`) and at a donor's first catch-up ask.
- **The shared image** (`export.rs`'s `traverse`, inline on the domain's loop every `FLOOR_INTERVAL`, 4,096 positions, `coord-daemon/src/floor.rs`).
  - Today it reads `executed_v1` once for every `payload_v1` row, to keep the executed ones.
  - Under order keys `execution_v1` and `payload_v1` are ranges to the boundary, with no read a row, and pending payloads are in another collection. That is less read work on the loop, not sized here.
- **The local image** (Section 17.16.1) carries every collection, node-private ones included, so its shape doesn't change. The index is rebuilt at open from it.
- **KV compaction** (`coord-storage/src/compaction.rs`) reads history and events, which this task doesn't touch.

**5. The history, current, retry and retry-floor rows:**

| Row | Key today | Can it share a leaf? | Whose |
| --- | --- | --- | --- |
| Event (`events_v1`) | revision, ordinal | it does already: revisions rise with execution | |
| History (`kv_history_v1`) | namespace, key, revision | keyed by revision it is the event row, which holds the same entry. task-d105's step (#208) drops the history row for it, with an index by key in memory | task-d105 |
| Current (`kv_current_v1`) | namespace, key | not by order without an index by key, since reads and guards find it by key. task-d105's second part drops it once that index exists, after its list read's pair | task-d105 |
| Retry (`retry_v1`) | session, client, sequence | not as a row of its own: admission looks it up by retry key for every command (`retry::admit`), and a commit's commands come from many clients. See the note after the table | task-d104 |
| Retry deletes | the same | task-d104's window that overwrites in place removes them | task-d104 |
| Retry floor (`retry_floor_v1`) | session, client | no: one row a client, found by client. task-d104 writes it once every K commands | task-d104 |

**The retry rows are small already** (review on #233). In review's model, at 8 commands a commit, the retry rows, the retry floor and the three meta rows a commit together write 0.40 pages a command, 4.5 µs a voter: under −0.02 ms an operation for all of them. The retry and floor tables stay a few leaves wide whatever the run's length, and every commit copies those leaves anyway. So folding the retry row into the execution row isn't worth a page a command, as this step first had it. It would save a fraction of 0.40 pages, and task-d104 stays small.

**6. The sizes** (review's model on #233, [6813025752](https://github.com/tuplesky/tuplesky/pull/233#issuecomment-6813025752), replacing this step's first estimate), converted by the profile's rule: a local µs a command over five voters is 0.00079 ms an operation at 120 callers and 0.00066 at 30, on the EPYC 9V74.
- **The model:**
  - **Setup.** redb 4.2.0 (measured before the pin moved to 4.5.0), opened as the adapter opens it, on tmpfs. It uses a real follower's table shapes after 100,000 operations (five voters, `replay`, 120 callers, the carry at `5ffa09e6`).
  - **What each command writes:** a follower's rows, each into a table of its own. The payload and dependency rows come at intake. Twelve commands later come the executed, event, history, current and retry rows, a retry delete and the floor. There are three meta rows a commit.
  - **The run:** 50,000 commands are in the tables first, then 30,000 are measured.
  - **Its total matches the profile's:** 9.0 pages and 36.8 KB a command at 8 a commit, where the profile has 9.4 and 38.
  - **What it isn't:** it is redb alone. It reads no journal and encodes no row, and its µs are its host's.
- **By table at 8 commands a commit:** the three rows 5.7 pages, history 1.8, current 1.25, events 0.30, and the retry rows, floor and meta rows 0.40 together.

| Commands a commit | Today: µs and pages a command | By order, move included: µs and pages a command | The three rows alone: today, then by order |
| ---: | --- | --- | --- |
| 3 | 77.6, 11.1 | 51.9, 5.8 | 44.1 µs and 6.6 pages, then 18.8 and 1.0 |
| 8 | 67.4, 9.0 | 35.5, 3.9 | 37.9 and 5.7, then 7.7 and 0.57 |
| 30 | 61.2, 10.0 | 29.8, 4.5 | 31.7 and 6.0, then 4.6 and 0.60 |

- **The three rows don't depend on the mix.** With every write on 16 keys, history is 0.8 pages and current 0.13, and the total goes from 7.0 to 1.9 by order. With 100,000 commands in the tables, the three rows are 6.2 pages today and 0.60 by order.
- **In ms an operation, two ways:**
  - **By the model's µs and the conversion:** 30 to 35 µs a voter at 8 a commit is −0.12 to −0.14 at 120 callers, and 22 to 26 µs at 3 a commit is −0.07 to −0.085 at 30.
  - **As a share of the thread:** the model's thread falls 47% at 8 a commit, 33% at 3 and about half at 30. Applied to the 74 to 86% of the real thread that follows pages, that is −0.14 to −0.17 at 120 callers and −0.10 to −0.12 at 30.

| Part | ms an operation, 120 callers | ms an operation, 30 callers | Basis |
| --- | --- | --- | --- |
| **The three rows by order, the move included** | **−0.12 to −0.17** | **−0.07 to −0.12** | review's model, converted both ways above |
| Inside that: the move at execution, against leaving the payload in place behind a node-private locator by position | +0.009 (2.4 µs a voter at 8 a commit) | +0.008 to +0.013 (2.3 to 3.9 µs at 3) | review's model |
| The leader's proposal row | −0.006 to −0.007 | −0.006 to −0.007 | counted under task-d103, which stops writing it (#206), not here |
| The index | under 0.001, CPU | under 0.001 | inferred |

**What the first estimate had, and why it was low.** It had three pages a command gross, −0.09 to −0.11 ms an operation, and −0.05 to −0.08 net at 120 callers and −0.03 to −0.045 at 30.
- **Its residual terms hold.** The model's ordered rows cost about 47 µs a commit, which fits their five right-hand leaves.
- **Its gross was low.** A digest-keyed row in a table that large copies its leaf and the branch page above it, so the three rows are 5.7 to 6.6 pages, not 3.

**What the sizes say:**
- **This is the largest lever on record at any commit size.** It is about half to three quarters of the gap to 2.0× at 30 callers (−0.156 ms an operation), and a third to a half of it at 120 (−0.362).
- **It doesn't need task-d86's cadence.** By order the model's thread is 35.5 µs at 8 a commit and 29.8 at 30, so the cadence adds to this task and isn't needed for it.
- **The move at execution costs about 0.01 ms an operation.** It buys three things:
  - executed history read by position with no index (resolve, catch-up, the image);
  - a pending table bounded by what is unexecuted;
  - a common hash with no node-private key in it.
- **What the pair reads.** A follower's fresh pages should fall from 9.4 to about 4 a command at 8 to 11 commands a commit, and to about 6 at 3. The first estimate had 7.0 to 7.4, so the pair's reading tells the two apart at once.
- **The counting build splits the file's bytes by table,** so that each row's size is read rather than inferred, here and for task-d104 and task-d105.
- **Not touched here:** the table reopened every row (5 to 6.5% of the thread) is lever 3 on #185, and the commit's fixed cost is task-d86's.

**The order (the lead's, on review's word):** the top code priority, needing neither task-d86 nor task-d105 first. The code goes in two steps:
1. **The dependency rows alone.**
   - They are node-private, so this step changes no image and no common hash.
   - Their readers are boot, catch-up, the campaign and trim, and the store's own rewrites and deletes.
   - It builds the index's intake part, the lowering's key assignment, rules (c) and (d), and the layout check.
   - By the table's shape it is about a third of the gain; review didn't measure it apart. Its evidence splits the counting build's file bytes by table.
2. **The payload and executed rows.** This step brings the pending collection, the move, the index's executed part, and rules (a) and (b). It also raises the shared image's version and changes the common hash's membership.

<a id="s17-2"></a>
### 17.2 Ordered keys and views

Use fixed 16-byte IDs and big-endian fixed-width counters. Encode variable key bytes by copying nonzero bytes, escaping zero as `00 ff`, ending with `00 00`; prefix namespace and append big-endian historical revision. Property-test empty/zero/ff/prefix cases against unsigned byte ordering. API rejection of empty exact keys is independent of encoding.

History selects greatest version of that exact key ≤ requested R. A historical range selects per distinct key, excludes tombstones, then applies limits. Do not limit raw history rows first. Use one R across pages and an exclusive cursor constrained to the authorized interval. Missing retained history returns Compacted.

Pinned engine snapshots are local consistency, not linearizability. Read results must reflect their established ordering point, not newer state that happened to exist when a worker ran.

<a id="s17-3"></a>
### 17.3 Shared journal and publication

<a id="s17-3-1"></a>
#### 17.3.1 Streams and sequence identities

Durably allocate `StorageStreamId: u64` for each local `(cluster, domain, replica_incarnation)`; journal mapping and allocator high-water before use. Do not hash arbitrary IDs into collision-prone u64 or recycle while old files/evidence exist. A small bounded shard set shares disks across domains and defines real failure blast radius.

An authorized voting-key/incarnation replacement (Section 20.4) does not allocate a new stream. The node keeps its durable state and its stream is part of that state: re-key the existing mapping to the new incarnation, monotonically, within the same cluster and domain, and only onto a key that owns no stream. A fresh stream would leave the projection materialized past a journal head of zero, which is indistinguishable from a lost prefix and must stay refused. Records carry the incarnation that wrote them, so a re-keyed stream holds a prefix at the old generation and a suffix at the new one; append guards take the generation from the current mapping, and read and replay verification accepts a non-decreasing generation bounded by it.

Within a stream LocalJournalSeq is strictly increasing and becomes the engine entry index. It is not execution position, KV revision, ballot, fencing token or cross-replica sequence. StoreSeq is the same semantic stamp or a documented one-to-one mapping, not another uncorrelated counter. Append descriptions of state transitions; election never invokes Raft-style suffix overwrites.

<a id="s17-3-2"></a>
#### 17.3.2 Atomic records and guards

Bound JournalRecordV1 by origin/incarnation, local sequence, format, batch digest, prerequisites and complete immutable logical updates. Typed records cover protocol transitions, established application outcomes, local checkpoint publication and lifecycle metadata. Reuse common collection codecs.

Application redo includes state delta, execution/revision/events, exact result/dedup, lease/policy and guards. Replay does not call clocks, random generators, issuers or mutable external services. Atomic initialization/conflict publication follows Section 4.7.

An application's record may have what its execution decided in place of that redo (`ApplicationFacts`, record format 3). Replay then makes the same rows from those facts, the command, which the log has, and the versions that it replaced, and compares a checksum of them with the record's. It evaluates nothing again. [TIP-0003's phase F7](../tip-0003-f7-design.md) has the design. A voter writes such records with `execution_records = "facts"` in `[journal]`, which needs local images to be on. The default is `"rows"`.

The per-domain owner validates against accepted durable head. Initially one uncompleted authoritative journal batch per stream avoids ambiguous reservations while many streams group together. Later same-stream pipelining must prove predecessor/reservation order. Keep payload/history in engine entries; indexed KV metadata stays small. Validate nested allocation, identity/digest/index/version during replay. Version persisted postcard independently from transport.

<a id="s17-3-3"></a>
#### 17.3.3 Durable group writes and effects

Use nonempty `LogBatch` with `Engine::write(&mut batch, true)`. Its return is byte count, not a sequence; map success to exact caller-owned stream sequences/barriers. [R4] Drain ready work with bounded fair scheduler: targets 256 records/1 MiB, no idle timer. The first targets were 64 and 256 KiB. A leader journals about three records a command, so 64 held about 21 commands, and on a disk whose sync takes 5 ms that bound, not the load, set how many shared a sync at 120 writers. Valid larger atomic records use a separately bounded admitted path rather than illegal splitting.

Preserve per-domain order and promise/acceptance guards. Each vote must be justified by final durable state, not an intermediate update overwritten within the batch. Never combine ApplyPlans computed from the same predecessor as serially valid. Either form explicit multi-group batches or bounded concurrent callers use internal grouping; do not stack hidden timer batchers. Measure actual bytes/records/syncs.

```mermaid
sequenceDiagram
    autonumber
    participant A as Domain actor
    participant W as Shared journal worker
    participant J as raft-engine
    participant M as Materializer
    participant D as redb
    participant T as QUIC transport
    A->>W: Validated immutable transition and prerequisites
    W->>J: Nonempty LogBatch with sync true
    J-->>W: Durable write succeeds
    W-->>A: JournalDurable for stream and boot
    A->>T: Eligible immutable vote or recovery evidence
    W->>M: Apply durable records in order
    M->>D: Atomic state, result, events and applied stamp
    D-->>M: Selected profile completes
    M-->>A: Materialized frontier
    Note over A,T: Results also require establishment and authorization
```

*Amended: zeroes written ahead of the data.* raft-engine preallocates an append file 2 MiB at a time, and a file system such as ext4 or XFS records those blocks as allocated and never written. The first write to a block changes that record, and the sync over it waits for the file system to commit the change to its own journal. So a sync that needs one device write and a flush took two or three writes, one after another, and waited for any commit the projection's sync had under way. Now the group that uses up the zeroes ahead of it is followed, before its sync, by the next step of them (`[journal] zero_ahead_bytes`), and the groups after it overwrite blocks that are already written. It changes what a sync costs, and nothing else:
- **What a sync covers is the same.** A group is durable once the engine's `fdatasync` of its file returns, as before. Nothing is written with other flags, and no sync is left out.
- **What a file can hold after a crash is the same.** The zeroes go only past the end of the group just written, inside what the engine preallocated, where a read finds zeroes already. So a crash that keeps some of them, all of them or none leaves the same bytes: after the last synced group, zeroes or the remains of the one write in flight, which is what the tail guard's rules rest on (task-j05). Files are still never recycled, so no file carries an earlier file's records.
- **Writing them fails no append.** They are part of no group. A write of them that fails is dropped, and the appends after it find those blocks as the engine left them.
- **The rewrite queue has none.** A purge syncs each of its writes (task-d141), and nobody waits on it.
- **The cost** is the zeroes themselves: one step in the sync of the group that wrote it, 128 KiB. Groups of 30 KB sent the device 1.6 times the bytes in under half the writes, and groups of 2 KB no more bytes than before. A file system that never overwrites in place gains nothing: set `zero_ahead_bytes = 0` there.
- **Why 128 KiB.** Over 24 rounds on eight CI machines, against none: 30 mixed callers on a disk whose sync takes 5 ms completed 11% more with their p99 a sixth lower, one caller's put p99 there was 23% lower, and on the machines' own disks one caller completed 9% more and 30 callers 7% more. 512 KiB and 2 MiB gained the same, but on those disks they raised the p99 of 120 writers by 2% and 7%, where 128 KiB left it level.

The fault kit crashes the journal at every operation with the zeroes among them, and fails each write of them (`crash.rs`).

JournalDurable is not Established; Materialized is not quorum learning. Release only effects whose exact durable prerequisites and current authorization context hold. A result's prerequisites are its learning and its group's JournalDurable (Section 4.5, task-d63); events and credentials also need Materialized. Section 4.8's recovery cut and logical outbox govern old-ballot work even in the same boot. Observer export can follow established fast results later.

<a id="s17-3-4"></a>
#### 17.3.4 Strict and replay-backed profiles

Initial `journaled-strict-v1`: journal authoritative transitions first, then atomic redb application with Immediate/local two-phase durability. This gains shared journal grouping but may perform additional state synchronizations; no one-fsync claim.

```rust
// Inside the strict state adapter, after the journal prerequisite.
let mut tx = db.begin_write()?;
tx.set_durability(redb::Durability::Immediate)?;
tx.set_two_phase_commit(true);
{
    // Apply complete recorded state/result/events and applied stamp.
    // Drop table guards before consuming tx.
}
tx.commit()?;
// Materialized completion, not proof of protocol establishment.
```

Immediate and local two-phase hardening are selected from the reviewed redb contract; keep quick-repair off initially and measure recovery. The latter is not another WAN phase and its I/O cost remains in strict benchmarks. [I2, I3]

*Amended by task-d48: one-phase commit under the journal.* Once the journaled coordinator attaches a projection (`LocalEngine::commit_under_journal`), the projection commits with Immediate durability in one phase, with redb's checksums, instead of two: one `fdatasync` a commit instead of two. It stays durable at every commit; nothing here is the replay profile below.
- **Why it is safe with the journal underneath.** `Materialized` is reported only once a commit's sync has returned, and from then on the commit is as durable as a two-phase one. A crash during a commit can leave the new commit slot named by the header but its pages incomplete. redb then finds the slot's checksums wrong at the next open and rolls back to the slot before, which holds the last commit reported `Materialized`. Every transition of the rolled-back commit was journal-durable before the commit began, and start-up re-lowers the journal above the projection's applied stamp before the domain serves. So nothing reported is lost, and nothing journaled is missing when the node next answers.
- **Checkpoints and reclaim** are unaffected. A local checkpoint exports a commit that has returned, and journal reclaim keys on the published image, so only a commit that never returned can roll back, and its records are still in the journal.
- **The residual.** One-phase commit relies on the commit slot's checksums (non-cryptographic) to detect a torn write. A torn write that still verified would be served as the projection, and the journal replay would not repair it, because replay starts at the stamp. Two-phase commit does not need the checksums for this: its header names a slot only once the slot's pages are synced. redb documents the attack this leaves open: an adversary who controls the workload, the order pages reach the disk and when the process crashes. A disk that acknowledges a sync it did not perform defeats both modes alike. Quick-repair stays off, so recovery is the same full repair in either mode (a checksum walk and an allocator rebuild), and task-d48's notes report its time beside two-phase.
- **Invariants any later change to the projection's durability must keep:**
  - the collector answers a resolve from the projection (`retained_answer` and `settle_from_records` in `coordd`, `settle_from_record` in the collector), so a command the journal holds is never answered `Unknown` or `Forgotten`; the projection must have replayed the journal before the node answers;
  - the divergence tooling reads `executed_v1` from the projection;
  - an engine not under the journal (the strict single-store reference, a restore's fill, a checkpoint's install target) keeps two-phase commit.
  - *Under task-d117's design step ([Section 17.17](#s17-17)):* a resolve is answered from the retry window in memory, which boot rebuilds from the image and the journal before the node answers (**built** by step 3, with the request still read from `payload_v1`); the divergence tooling reads executed history from the buffer and the segments; and the reference store keeps its rows.

Optional `journaled-replay`: after task-j06 qualification, atomic working-state updates need not fsync each transaction because durable redo plus a published durable checkpoint reconstruct acknowledged state. Discard or validate working generations after crash; never depend on an unsynced live database as the only source. Provide a separate internal atomic-working-state capability and durable checkpoint method; do not weaken commit_durable or expose an unsafe actor/operator switch. Keep strict mode until the full composed matrix and measured benefit justify enabling replay mode.

*Amended by task-j06: the replay-backed profile is built, named and, since task-j05's composed matrix met task-j06's gate (Dec 11), the default.* A node runs `journaled-replay-v1` when `journal.profile` names none; `journaled-strict-v1` stays supported by naming it. Switching between them needs nothing (17.16). What it is:
- **Working commits.** `WriteTxn::commit_working` is its own capability (redb `Durability::None`; `LocalEngine::WORKING_STATE`), beside `commit_durable`, whose contract is unchanged. A working commit is visible at once and persisted by the next durable commit or `LocalEngine::sync_working`; redb keeps its pages in memory until then, so a crash loses the working commits whole and never part of one. An engine without the capability is refused the profile.
- **Durable commits** come on a cadence of working commits, records and time, and are forced before a checkpoint pointer is appended (the pointer retires the prefix through `C`, so `C <= M_durable <= J` must hold first) and at a clean stop. Reclaim happens only through that publication. redb frees pages only at a durable commit, so the cadence bounds file growth too.
  - *Amended: the cadence is 2 s, from 100 ms.* A durable commit writes each page changed since the last one once, so the interval sets what the projection costs the disk. At 100 ms, 30 writers' projections wrote 28 of the 50 KiB a command cost, and five voters on one disk reached its limit of writes a second where etcd used about half. The defaults are now 2 s, 1,024 commits and 65,536 records, so time is what binds. Nothing a caller is told rests on the interval: a released result rests on the journal, a checkpoint pointer still waits for a durable commit through `C`, and what a crash takes from the projection is replayed before the domain serves. That replay is the price: at most 65,536 records and what the pipeline owed. `journaled-strict-v1` is unchanged.
  - *Amended: a large sync goes out in pieces.* Two seconds of pages handed to a device at once hold up every journal sync behind them. Before it syncs the projection's file, the backend starts what was written since the last sync in file order, 256 KiB at a time with two pieces out at most (`sync_file_range`). That is only advice on when pages are written, which the kernel may do at any time: the file's sync still follows and is what the commit rests on. A writeback error met on the way fails that sync and every later one, because the kernel reports it to an open file once and the sync behind it would succeed.
  - *Amended: voters take turns.* A voter asks for its durable commit twice an interval, and voters started together all asked in the same 50 ms, so no quorum's journals were clear of one. Each now asks at its own share of the half interval by the wall clock: the third of five, 400 ms into every second. Only the time of the asking changes. A clock that is wrong costs the spread and nothing else, and a commit another bound calls for does not wait for its turn.
  - *Amended: a local image is written at a pace.* Under this profile an image's chunks (17.16.3) start at 16 MiB/s, and the rate doubles every 5 s. Nothing waits for an image, and at the disk's own speed five voters' images left their journals about a tenth of their usual writes for 3 to 6 s in every 30. The rate grows because the engine cannot reuse freed pages while the image's snapshot is held: a disk that keeps up has 100 GB in under 50 s. An export is still abandoned at 60 s, and the voter's later images then go at full speed, so the pace never decides which projections can have one. Under `journaled-strict-v1`, whose cadence is by records alone, images are not paced.
- **Two frontiers.** `M` (and `Materialized`) is what is applied and visible; the projection's durable commit is reported beside it. A crash takes `M` back to the durable commit, and the attach replays the journal above it before the domain serves, which keeps the invariants above: a resolve is answered from a projection that has replayed the journal.
- **Validation at start.** Before attaching, the projection's stamp is checked against the journal: at or past the selected baseline, and naming the record the journal holds there (the next record's predecessor digest, or the record's own digest at the head). A projection behind the baseline, empty, or unreadable is discarded and the baseline's local image is installed into a new generation (17.16.4), then `(C, J]` is replayed onto it. Without a baseline nothing can be installed: a readable projection that validates, an empty one included, is replayed forward over the whole journal, which nothing has retired yet, and an unreadable one is refused. (`coordd` refuses an empty one too, since its rows written at `init` are not in the journal.) A stamp naming a record the journal does not hold is refused, as under `strict`, and is not reinstalled: no crash leaves one, so it marks a journal that lost synced records and grew again, or a file from elsewhere, which a reinstall would hide (owner's decision, task-j05 step 3). A stamp exactly at the selected baseline's `C` is still compared: the record after `C` is retained and carries `C`'s digest as its predecessor, so a stamp of this history continues and another history's is refused. A stamp strictly below `C` reads as behind the baseline and is reinstalled, whether or not the prefix through `C` has been retired yet: the pointer's append and the retirement are separate durable steps, and a crash between them leaves the prefix readable, but the policy does not depend on it.

*Amended by task-d86's next step: the commit hold under `strict` (TIP-0001 P1c, #365).* A pipelined projection holds the records it is owed for one larger commit under either profile: until 128 are pending, 20 ms have passed since the first, or something that reads the projection asks (`[journal] projection_commit_records` and `projection_commit_ms`; task-d86's entry names every ask). Under `strict` this changes when a record reaches the projection, and nothing else:
- **Every commit is still durable.** The commit the hold lets out is `Immediate` and one-phase under the journal, as task-d48 has it, and `Materialized`, the reader gate and the projection's durable frontier move only once its sync has returned. There is no working commit under `strict`, so nothing a crash takes back was ever shown.
- **A held record is journal-durable.** It was durable in the journal before it was owed to the projection, and its result is released as it was before, by the release rule, which never waits for the projection (Section 4.5, task-d63, task-d90). So a held record is one the projection shows later, never one the node has disclosed and could lose: a crash replays at most the held records from the journal above the projection's stamp, before the domain serves, which keeps the invariants above (the collector's resolves, the divergence tooling, a projection that has replayed the journal before the node answers).
- **What waits on a record asks for its commit,** as under `replay`: a read due at the barrier, a half-established entry's look for its record, a release published again, a group's effects beyond its results, a watch's events, a checkpoint pointer, a drain. So the hold delays only what nobody waits on: catch-up pages served, a retained-result read, a floor's readiness, a watch's replay and the lease expirer's read can see the projection behind the journal, as they do under `replay`. The 20 ms is the default batching delay before an eligible commit is dispatched, not a bound on the projection's age: a domain with a commit outstanding is not eligible (`projection_commit_due`), so a record that arrives behind that commit waits for it, and then for its own commit's sync (#415 review).
- **Why 128 records and 20 ms,** where 32 and 5 stood until alpha.2: a leader's reads asked for nearly every commit then, so a wider hold saved nothing. Where results are released at execution a read no longer waits for a commit (Section 6.3), and the leader's commits are held as a follower's are. With five voters on one host's tmpfs, writes only at 120 callers took 10% less server CPU and completed 9 to 20% more, and the mixed load at 30 callers stayed level, p99 included. 256 records and 40 ms, and 512 and 50, gave back both.
- **An engine not under the journal** (the strict single-store reference, a restore's fill, a checkpoint's install target) is not pipelined and holds nothing.

*Amended by the append hold: an execution's record shares the next acceptance's sync.* A voter journals each command twice, its acceptance and then its execution, and the appender writes one group at a time. Where results are released at execution (`ReleaseAtExecution`, Section 4.5), nothing on a command's own path waits for its execution's record. But the next command's acceptance did: it queued behind that record's sync. With one caller, every write waited for two syncs, and a read after it for one. So an append that would carry nothing but executions' records is held for the next acceptance's group, until 32 are queued, `[journal] append_hold_ms` (20 ms) have passed since the first, or something asks. It changes when the append goes out, and nothing else:
- **What is journaled, and what each barrier reports, is the same.** The records keep their order and their content. `JournalDurable` is reported once the group's one sync returns.
- **No vote waits longer.** One protocol transition or checkpoint pointer in the queue sends the group at once, the held records ahead of it.
- **What a crash finds is a state it already met.** A held record is one its voter executed and hasn't journaled, as one whose append is out is. The command is executed again from its decision, which a quorum holds durably. That a released result rests on this, and not on its group, is Section 4.5's argument (task-d90). The protocol simulator crashes voters in that window and compares what they execute after with what was released (its oracle 7). The hold makes the window longer, by `append_hold_ms` at most, and adds no state to it. Nothing new is disclosed before the journal holds it but to a read, which sees what a release has disclosed (Section 6.3).
- **What does wait for an execution's record sends it:** everything that asks for a projection commit (above), since a record is journaled before it is projected, a fence, and a queue that needs the room. What nobody waits for comes up to 20 ms later than it did: the projection commit after it, a voter's count of its durable executions, by which it forgets (Section 4.5, point 2), and what the catch-up and the floor read of them.
- **Off until the rule is on.** Without `ReleaseAtExecution`, and for a command held to its group's release when the rule was switched on, a result waits for its record, and nothing is held.

<a id="s17-4"></a>
### 17.4 Application materialization and speculation

The pure planner consumes canonical command and owned immutable view at an established predecessor, returning ApplyPlan. Common storage builds that bounded view from one verified snapshot, including dynamic lease keys and policy/retry/frontiers; the core cannot hold an engine handle or I/O closure.

Validate/journal the complete plan; materialization rechecks its recorded base and atomically applies current/history/events, reverse lease accounting, policy/sessions, retry result, execution mapping and frontiers. Error/read-only outcomes record required execution/retry without fake KV revision. Base mismatch replans, not success against different state.

State/cache/events advance only after atomic application, recoverable journal/checkpoint coverage, establishment and required authorization; strict mode additionally honors selected projection durability. Reader gates prevent premature native visibility. A result is released at its group's journal durability, before application (Section 4.5, task-d63); a local read that asks for it again waits for the application, never answers older state. No surviving KV update can lose its corresponding result/index.

A trusted collector may return a fully established speculative response without waiting for another materialization round trip only after exact durable evidence proves result/predecessors/permission. task-29 requires task-27 crash qualification and task-28 full learning. Events and credentials still await irrevocable application. No extra volatile COMMIT quorum is assumed.

**What a follower's projection is for, and how a follower could do less (task-d101).** Every voter executes every decided command and materializes its records into its own projection. On the runner's tmpfs job at 30 callers the four followers' share of that is about 0.75 ms an operation, a fifth of the servers: their materializers about 0.55 and their executions about 0.19 (#185 review, from the job's per-thread CPU at 0.74 commands an operation). None of it is on a write's path since task-d90: a result is released once the leader has executed it in memory. So what a follower's execution and projection are for is what reads them, and each option below is sized against those readers. This is the design step; the code steps are task-d101's entry in the plan.

**What reads a follower's projection.** A follower's commit only has to come before the first of these that needs it:

| Reader | What it needs from this node's projection | Waits on a commit? |
| --- | --- | --- |
| Its frontend's output gate (#186) | The caller's session shown, before a disclosure | Only for a session this node hasn't shown yet |
| Watches served at this node (Section 6.4) | Events, which wait for `Materialized` (this section) | Yes, for every event a watch at this node is owed. How option 1 meets them is below |
| Session and credential signatures and external calls at this node (Section 4.5) | The projection's commit of what they sign or call for | Yes, for each one. They come per session and credential, not per command, so asking for the commit costs little |
| Retry answers from the record (task-c02, task-d22) | The command's execution record and its key's retry state | No. A projection behind the journal is a consistent older prefix: a retry it can't answer carries its request, which is submitted, and the identity binding makes it the same command |
| Resolves at this node (`retained_answer`, `Collector::resolve`) | The same record, for a caller that sends no payload | Yes, when the projection doesn't hold the record. A resolve carries nothing to resubmit, and the collector answers `Unknown` for a binding it doesn't hold (Codex review on #203). So a resolve the projection can't answer asks for the commit that covers this node's executed frontier and reads again before the collector answers. A resolve for a command this node hasn't executed yet still answers `Unknown`, as it does today at a lagging node |
| Settling a half-held entry from the record (`settle_from_records` in `coordd`, `records_for` in `settle.rs`) | The command's execution record | Yes. `records_for` leaves out a key with no record yet, so the entry waits for the commit (task-d48's invariants in Section 17.3.4 name it). After task-d100's step A this is how a lost release ends after a `Forgotten` refusal or a ballot change, so at a follower's node an answer after a leader change would wait for that follower's next commit. It asks for the commit, as a resolve does (#203 review) |
| The checks that compare a voter's execution with the leader's: a late release against an answer this collector gave from its record (`LateReleaseAgainstAnswer`, task-d12), and a held release against this node's record (`HeldReleaseAgainstRecord`, task-d06) | This node's execution record | No. They compare when the record is there, off any path. They run only where an answer came from the record, so most commands are not compared one by one in steady state (#203 review) |
| Catch-up served to peers (task-d08) | Executed history up to its frontier | No. It serves what it holds, and the leader serves the rest |
| Catch-up at the follower receiving it (task-d08, task-d94) | Nothing, but its next page's request waits on the commit: `split_results` lets only `Released` and `Established` out of a group early, and `Follower::applied` returns the next `CatchUpRequest` among the effects that leave once the projection has committed the group (`Node::close_group`) | Yes, once a page. Under option 1 the cadence commits at a page's end, so a page never waits out the bound |
| The forgetting floor (task-d27) | A commit at each boundary, every 4,096 positions | It forces its own (`close_group_waiting` before `floor_boundary`), as the checkpoint does. Its root is also a comparison across voters: a voter whose root differs isn't counted with the majority, and nothing stops on it |
| The local checkpoint (Section 17.16) | A commit that has returned | It forces one before a pointer is appended, as today |
| This follower becoming leader | Everything decided executed and visible before it serves | Once, at the election |
| A restart (Section 17.3.4) | Nothing: the journal above the projection's stamp is replayed | No |

So these wait on a follower's commit in steady state: its frontend's gate for a new session, a watch at this node, a signature or external call at this node, a resolve the projection can't yet answer, a half-held entry settling from the record, and a page of catch-up arriving. The resolve and the settlement already have that window today, between a group's execution and its commit (task-d63); a cadence would widen it, so the step closes it rather than relying on it being short. Every other reader either reads a consistent older prefix correctly or forces the commit it needs (the checkpoint, the floor, an election). The code step confirms that list against every reader of the projection in `coordd` before relying on it.

**The options, sized on the runner at 30 callers** (a local per-command figure converts to the runner's per-operation at about 2.1 to 2.6×: 1.4× for the CPU and 1.5 to 1.9× for the mix, 0.74 and 0.93 commands an operation at 30 and 120 callers against the local 0.5):

1. **Followers commit on a cadence of their own** (C4 split by role).
   - **What it does:** a follower's materializer takes more records a commit, up to a bound of records and time. The readers that wait ask for the next commit, as a barrier read does under task-d86's cadence, apart from watches (below) and catch-up, whose page end is a commit point; the others don't wait. Under `strict` each commit is still durable before anything this node discloses from it, so the profile's contract is unchanged, and a restart replays more of the journal, as it already does between a group's sync and its commit.
   - **What it moves:** a commit costs a voter's materializer about 225 µs on the runner's tmpfs fit (385 as a durable commit on its disk). Merging 2.24 commands a commit to about 20 saves about 89 µs a command a follower: about −0.25 ms an operation over four followers, more on disk.
   - **How watches meet it (#203 review).** A watch at a node waits for every event it is owed, and under a Kubernetes-shaped load every node serves watches all the time. There are three ways for them to meet the cadence:
     - each watch asks for each commit: the cadence then collapses at that node, and option 1 saves nothing there;
     - events wait out the cadence's time bound: watch latency at a follower grows by up to the bound;
     - events go at their group's journal durability, as results have since task-d63. That keeps the saving with watches open, and it is what etcd does: it notifies watchers from apply, after its WAL's sync and before its backend's batched commit. But it moves what Section 4.5 keeps ("Events and watches still wait for Materialized"), so it needs its own argument.

     Option 1 takes the second: events wait out the time bound, which is a setting read against watch latency. The third is its own design step, opened only if a row with watches open at every node shows the bound's latency matters. The −0.25 above is read on register, which has no watches, so option 1's acceptance also reads a row with watches open at every node.
   - **How it meets `PIPELINE_RECORDS` (#203 review).** `coord-daemon/src/node.rs` drains once more than 256 durable records are owed to the projection (`unmaterialized()`, pending and lent): `close_group` then waits on the materializer, on the domain thread, the serial one at load. It rarely binds today because the materializer takes everything pending as soon as it is free. A follower holding records for a cadence fills it, at several records a command (its protocol transitions and its share of an application group). So the cadence's record bound is stated in records owed and sits under `PIPELINE_RECORDS`, or `PIPELINE_RECORDS` rises with it; the code step counts records a command at a follower and sets both.
     - *Amended: the bound rises with the hold, and waits for less.* Holds of 128 records made the old bound bind: 128 lent and 129 more pending while a commit runs is past 256, and the longer the commit, the more often. The domain thread then waited for the append out, the commit out and every record after them. At holds of 512 that was 12% of its time, in waits of up to 22 ms, and 30 writers' p99 went from 17 to 29 ms. The bound is now 4,096 records or 32 MiB, many commits, and past it the domain thread waits for the commit that is out, and for the next only if it is still past the bound. If the projection took nothing, it waits for every group as before, so a projection that refuses its commits still stops the voter. A crash can make the next start replay what was owed, on top of `projection_durable_records`.
   - **How it overlaps C4:** task-d86 counts about −0.2 at 30 callers for every voter's merging. The leader's merging is bounded by its reads and its own gate; a follower's only by the readers above. So the follower's half of C4 can merge further than the leader's, and C4's size is restated as the two halves.
   - **No protocol change,** and no change to what a vote rests on: the journal, not the projection, holds every row a vote needs.
2. **Fewer rows a command.** About 12 rows a command in nine collections (#185's count), at about 6 µs a row a voter: a row taken off every command is about −0.03 to −0.04 ms an operation over five voters on the runner. The three cuts each need their own design step: protocol rows (`PayloadV1`, `ProtocolV1`) in the journal only, read back over a bounded window, since recovery and catch-up read them; the retry window retired in batches; one history-and-event row a revision. Together about −0.15 to −0.2. They help every voter, not only followers, and no lever covers them yet.
3. **Followers apply the leader's write set instead of executing.**
   - **What it removes:** planning (`planning_view`, `scan_all`, `plan`, 15%), `load_authorization` (14 to 16%) and the retry computation (10 to 12%) of `run_executions`. Landing the records (25%) and `Follower::applied` (15 to 19%) stay, as does the whole materializer, since the rows are the same rows. That is about half of the followers' 0.19 ms an operation: about −0.08 to −0.1.
   - **What it adds:** each command's application rows, about 1.4 KB, from the leader to four followers after it executes. The leader's threads are the serial ones at high load, so the leader's tokio CPU a command is read beside the saving.
   - **Where its argument starts: the four checks today's code makes (#203 review).** A follower's own result (`Effect::Established`) is counted and lets it forget the command (`Node::carry_out`); nothing compares it with the leader's. What does compare a voter's execution with the leader's is: a late release against an answer from the record (task-d12); a held release against the record, which stops the node (task-d06); catch-up against its donor, for pulled commands (task-d08); and the forgetting floor's root every 4,096 positions, where a differing voter is left out of the majority and nothing stops (task-d27). So a divergent follower shows up today at the next floor boundary, as a missing promise. Option 3 cuts both ways:
     - **it weakens the floor's root:** followers that apply the leader's write set name the leader's root whatever the leader executed, so the majority always agrees;
     - **it adds a check:** its rotation below compares each command with the leader's write set, a per-command check today's code doesn't have.
   - **Independent of option 3,** a per-command check costs little: the leader's result digest on its next message to each follower, compared at `Follower::applied`, is 32 bytes a command. It is recorded here, not scheduled.
   - **What would replace it:** each command executed independently by one follower, by rotation (follower i executes the commands whose identity hashes to i modulo the followers), against the state it holds, with the result compared with the leader's write set and the node stopped on a difference, as task-d06's comparison stops it. A wrong transition is then caught at the first command that makes it, by one execution instead of four. The saving falls to about three quarters of the half: about −0.06 to −0.075 an operation, before the write set's carriage.
   - **Its argument, to be written before code:** that one independent execution a command, over a pre-state the leader's earlier write sets made, detects what the four checks above detect today under the fault model, the floor's root included; and what a follower that becomes leader executes from.
4. **Followers execute lazily within a bound.**
   - **At a bound it removes no work at saturation.** Every command is still executed and materialized at every follower, later and in larger batches, so it is option 1 with a larger batch. Its one further saving is coalescing: a row a batch writes twice (the meta row every command writes, a hot key's current row) lands once. That is available to any batch, so it belongs to option 1 and C4, not to laziness. At most about two of 12 rows a command at register, about −0.05 to −0.06 over four followers, read off a count of the rows a batch coalesces before it is sized.
   - **Without a bound** followers execute only on demand. That removes the whole 0.75, but every reader above then pays: a follower elected leader executes its backlog before it serves (at about 0.1 ms a command a follower, 10 s for 100,000 commands), watches and new sessions at its node wait for it, catch-up comes only from the leader, and the comparisons above happen only on demand. That is a different follower, with a different failover time, not a cost cut, and it is not taken here.

**What it leaves (#203 review).** The 0.9 to 1.4 ms an operation bar 1 had no lever for was computed after the relay: #185's corrected table counts the relay's −0.25 to −0.4 and the frame items task-d100's step A now owns. So task-d100's −0.40 to −0.54 replaces those rows; it doesn't come off the 0.9 to 1.4. That range is read at 120 callers, where the mix is 0.93 commands an operation, close to the per-command figure the table used, so the net change is small.
- **Left without a lever after this step:** about 0.6 to 1.25 ms an operation, the 0.9 to 1.4 less option 2 (−0.15 to −0.2), coalescing (up to −0.05) and option 3 if built (−0.06 to −0.075). Option 1 is mostly C4's already counted growth. The 0.9 to 1.4 is at 120 callers on disk and these options are sized at 30 on tmpfs, so the subtraction is a range, not a reading.
- **The largest named block in it is the leader's loop, 0.32, with nothing planned.** It opens the way the two profiles opened this step: from the call graphs already on #98, read locally, before another runner job.

**The order:** option 1 first, as task-d86's follower half, since it needs no protocol change; then option 2's cuts, each its own design step. Option 3 is gated on the domain loops' cost model (task-d72's order, after the owner set the goal at parity with etcd, #185): "only if bar 1 is still out of reach" would always hold at parity, so what decides it is whether a follower's executions are a block the loops' budget needs cut, and then only with its argument written and reviewed. Option 4 without a bound is not taken.

**Protocol rows: what stays in the projection, and the row nobody reads (task-d103).** Option 2's first cut was to keep the protocol rows (`PayloadV1`, `ProtocolV1`) in the journal only and read them back over a bounded window. It isn't taken, because their readers look rows up by command over history the journal no longer holds. The journal is read only sequentially (`read_suffix`, `retained_from`), has no index by command, and its prefix is retired at each published checkpoint (by default once 65,536 records under `strict`, and 65,536 records and 30 s under `replay`). The readers:

| Reader | What it reads | Could the journal serve it? |
| --- | --- | --- |
| Boot (`read_protocol`, `restore_payloads`) | the promise, the seal, every dependency and Sync row of the epoch, and a payload per record | No. It needs every untrimmed row, older than the journal keeps |
| Catch-up served (`catch_up_entry`) and a campaign's `executed_rows` | executed, payload and dependency rows by command, over any old history | No. Random access by command, beyond the retained journal |
| Resolve (`retained_answer`'s `requested()`) | the payload, to recover the logical request | No. No index by command |
| The shared checkpoint | `PayloadV1` of executed commands, which is in the common hash | Only by changing `SharedCheckpointV1` |

`PayloadRequest` is answered from the machine's memory, which boot refills from the rows, so it needs the rows too.

What a command writes there, by role:
- **A follower:** fanned out, the payload row and the dependency row at its vote (PRE-ACCEPT), then the dependency row again at adoption (ACCEPT). The two dependency rows record two phases recovery reads, so neither can go while the command is fanned out. A relayed command has no vote, so it writes one dependency row. task-d102's relay takes that row off and counts it.
- **The leader:** the payload row, the dependency row and a proposal row (`ProposalRecordV1`: ballot, sequence number, dependencies, path), all in its proposal batch. Its ACCEPT row is in the same batch when the guard passes there (task-d89), and is written again by `advance_pending` when it doesn't.

**The proposal row is written and never read.** Boot doesn't read it (`read_protocol` reads promise, seal, dependency and Sync rows). Recovery reports dependency rows. `ProposalRequest` is answered from the leader's proposals in memory, those marked durable (`serve_proposals`). The only reader is the checkpoint's trim plan, which nothing calls. It also has no reader it could need:
- **Its sequence number is ballot-scoped,** and a leader that restarts never leads its ballot again (Section 4.8's condition 4).
- **Its dependencies and path** are the leader's ACCEPT row's.
- **The leader's vote is its ACCEPT row,** not the proposal (Section 4.8: persist-before-send binds votes).
- **The purpose its one comment gives is gone.** The trim plan's branch for it (`classify`, `coord-checkpoint/src/trim.rs`) says: "A proposal row follows its command: the leader must be able to resume a proposal that is not yet settled." No leader resumes a proposal from a row. A leader that restarts never leads its ballot again, and a new ballot's leader re-proposes from the voters' reports (Section 4.9). The comment goes with the write, so the next reader doesn't restore the row for it. `classify` keeps its branch for rows written before the change.

`ProtocolV1` isn't in the common hash, so no scrub or checkpoint compares it.

So task-d103 stops writing the proposal row and removes that comment. That is one row a command at the leader, about a fifth of a row on every voter: about −0.006 to −0.008 ms an operation, on the leader's threads, which are the serial ones at high load. A store written before the change keeps its proposal rows until trim removes them. No reader depends on whether they are there.

**What this leaves of option 2.** The journal-only cut was most of option 2's −0.15 to −0.2. What holds is the proposal row here, the follower's vote row under task-d102's relay, and task-d104's and task-d105's cuts: about −0.07 to −0.09 an operation, before task-d102's share.

**The rows a follower writes a command, against the parity budget** (#206 review). #185's budget asks for 4 or 5 rows a command. From the 12 counted on #185:

| After | Rows a command at a follower |
| --- | --- |
| Today | 12 |
| The relay's vote-time dependency row (task-d102) | 11 |
| The history row (task-d105) | 10 |
| The floor's rewrite, at `K = 16` (task-d104) | about 9 |

- **task-d104 batches the retry deletes; it doesn't remove them.** K deletes every K commands is still one a command, so its step is under one row.
- **The price is a page, not a row** (review on #185, 6812429771, from task-d86's profile). A row that lands on a leaf no other row of its commit touches costs a fresh 4 KiB page: copied on write, rebuilt, checksummed at the working commit and written at the durable one. A row rewritten on a page its commit has already copied costs a few µs. At the sweep's fit, about 9.2 µs a page a voter, a page a command at every voter is about −0.036 to −0.040 ms an operation on the EPYC 9V74.
  - **So the table counts rows, but the cost follows pages.** A follower writes about 10.8 rows and 9.4 fresh pages a command today. The meta rows and the retry deletes mostly land on pages already copied.
  - **The three steps together stop well short of the parity budget** for the whole materializer block (0.18 then, restated on the 9V74 in task-d72's record): each takes at most one page a command, and task-d104's first part takes almost none at the bar (its own step).
- **What's left to cut, each raised on its own step:**
  - the current row, once task-d105's index exists (task-d105's step);
  - the retry delete, with a window that overwrites in place (task-d104's step);
  - the meta row once a commit rather than once a command, with the commit cadence (task-d86, task-d101's option 1).

  With those, a follower writes about five rows a command: payload, dependency, executed, event and retry. Three of them, the payload, dependency and executed rows, are keyed by the command's digest and pay a page each. Keying them by order, so that a commit's rows share leaves, is task-d113's step (#233), the largest single cut on the materializers.

**The retry window retired in batches (task-d104).** In steady state a command writes four retry rows at every voter:
- its retained result (`RetryV1`) and its executed row (`ExecutedV1`), both put;
- the sequence its client just acknowledged, deleted from `RetryV1`;
- the client's floor (`RetryFloorV1`), put.

A client acknowledges on every request (`ack_through`), so `retirement()` (`retry.rs`) retires one sequence a command, inline in the command's batch.

**The rule.** A command retires only once its client has acknowledged at least `RETIRE_BATCH` sequences above the floor, `K`. It also retires whenever deferring would leave its own sequence, or the next `K`, outside the window measured from the unretired floor. When it retires, it retires everything acknowledged, up to `MAX_RETIRE_PER_COMMAND + K − 1` above the floor: the per-command cap plus the most that can have been deferred (Codex review on #207).
- **Why no request becomes `OutOfWindow`.** Today's floor rises by at most `MAX_RETIRE_PER_COMMAND` a command, and never past the acknowledgement. So the batched floor is never more than `K − 1` below today's, because a client with `K` or more acknowledged above it retires. A command that retires moves it to at least where today's rule would, since its cap starts `K − 1` higher. Admission measures the window from the floor this command's own retirement leaves (`admit`). So a request that today's rule admits is either admitted from the deferred floor, or triggers the second clause and is admitted from a floor at least today's.
- **The cost of the higher cap:** a retiring batch deletes at most `MAX_RETIRE_PER_COMMAND + K − 1` rows instead of `MAX_RETIRE_PER_COMMAND`.

**What it keeps:**
- **It is a function of the durable view and the accepted payload,** as `retirement()` is today, so every replica retires the same sequences at the same position. `RetryV1` and `RetryFloorV1` are in the common hash, and their state stays equal across voters at every agreed position.
- **An acknowledged sequence still retained answers with its result,** not `Retired`. Both are correct answers to a retry of a request whose result the client already holds. A client's retry of its own acknowledged sequence is outside its contract, and nothing compares the two answers.
- **The window's bound grows by `K` retained results a client,** at most. Under task-d26's resource contract, the session's retained bytes are bounded by `width + K` results, not `width`.

**What it moves.** The floor row is written once every `K` commands a client instead of every command: about −(1 − 1/K) rows a command at every voter. That was first priced at about −0.03 to −0.04 ms an operation at `K = 16`, a row at a page's price, and at the bar it doesn't hold (review on #185, 6812429771).
- **At the materializer, task-d86's profile reads only the retry deletes,** 2.1 to 2.3% of the thread, about −0.009 ms an operation at 120 callers on the EPYC 9V74. A delete lands on a leaf the command's own retry row has already copied.
- **It reads nothing for the floor's rewrite.** With the bench's 30 to 240 clients the floor rows sit on a few leaves that every commit copies anyway. A domain with thousands of clients would pay a page for each rewrite, and this step would then save about a page a command. That isn't measured.
- **So at the bar this step is sized at about −0.009 at the materializer.** Its share of the domain loop (`retirement()` and the reads it makes) is read on the CPU clock before it is built, and the step is kept or dropped on that reading with the materializer's. The `K` deletes land together on consecutive keys of one client, which redb writes as one region of its tree. Whether that is cheaper than `K` scattered deletes is read in the pair, not assumed. `ExecutedV1` stays: it is the index by command that catch-up, campaigns and boot read, and `RetryV1` is keyed by the retry key.

**How the rule is introduced** (#207 review). The retirement rule is part of deterministic execution: `RetryV1` and `RetryFloorV1` are in the common hash. Two builds with different rules reach different common states at the same position. Their floor roots would disagree (task-d27), and they would answer the same retry differently at different voters. So the rule is a change to the replicated state, and a domain changes it at one position on every voter:
- **It is a replicated feature, `Feature::BatchedRetirement`, activated through task-d99's path.** It is gated like `EarlyProposal`: a prepare marker in each voter's `ActiveFeaturesV1`, then activation at a position. Below the activation position every voter retires one sequence a command, as today; from it, every voter retires in batches. Both rules stay in the code.
- **Why not a raised state-format version.**
  - The store's `format_version` field (`meta_fields::FORMAT_VERSION`) is read by no open today, so that route would first need the check built.
  - task-d99's path already has the rollback guard: a build that doesn't know the feature refuses a store that names it.
  - The rule has no rows to convert. It changes which sequences a command retires from a position on, not the layout of rows already written. task-d105's history layout does change written rows, so it takes the other route: one layout a domain.
- **Its tests:**
  - a store written before the activation keeps today's rule through a restart, and switches at the activation position;
  - every voter's common hash agrees at the activation position and after it;
  - a build without the feature refuses a store that names it, with the reason (task-d99's guard).

**Whether the delete can go too: yes, through a window that overwrites in place** (#207 review). This step batches the floor's rewrite, not the deletes: `K` deletes every `K` commands is still one a command, so the retry state falls from four rows a command to about three. At parity the delete has to go. A window that overwrites in place takes it:
- **`RetryV1` keyed by the client instance and the sequence modulo the window's width.** A new result replaces the slot of a sequence the window has already passed, so retiring writes nothing.
- **A slot holds its own sequence.** A lookup tells a retained result from a replaced one, and a replaced one answers `Retired`, as a deleted one does today.
- **An unacknowledged result is never replaced.** Admission already refuses a sequence more than the width above the floor (`admit`), and a slot is reused only by a sequence a width above it.
- **The floor row stays,** and this step's rule rewrites it once every `K` commands.

What it has to answer before its code:
- **The width is carried on the client's floor row,** fixed for the client instance, since slots are computed from it and widths can differ by client.
- **`ExecutedV1` stays as it is.** It is the index by command, and the window changes only the retry key's rows.
- **Resolve and `records_for`** read a slot and compare its sequence; nothing else reads `RetryV1` by range.
- **It changes `RetryV1`'s layout,** a collection in the common hash. So, unlike this step's rule, it takes task-d105's route: one layout a domain, with a store or image of the other refused with the reason.

**Its size, with this step:** the retry state falls to one put and `1/K` of a floor row a command. That was priced at about −0.06 to −0.08 ms an operation together, counting each row at a page, and doesn't hold at the bar either: the deletes it takes are the profile's 2.1 to 2.3%, rewritten on a page already copied. It composes with this step and doesn't replace it. It is task-d104's second part, sized from the first part's pair and its loop share on the CPU clock, before its code.

**One version row a revision (task-d105).** A put writes three rows for its key: the current entry (`KvCurrentV1`), a history row (`KvHistoryV1`, keyed by namespace, key and revision, holding the entry) and an event row (`EventsV1`, keyed by revision and ordinal, holding kind, namespace, key, entry and the previous entry). The event row holds everything the history row holds. They differ in their keys and their retention:
- reads at a past revision (`scan_history`) need the newest version of a key at or below a revision, in key order;
- a watch's replay needs versions in revision order;
- compaction keeps each key's newest version at or below the floor, and deletes whole revisions of events below it.

**The layout: etcd's.** One row a mutated key a revision, keyed by revision: the event row, which keeps its key and its contents. The key order comes from an index held in memory, from each (namespace, key) to its retained (revision, ordinal)s, as etcd's `treeIndex` does (`server/storage/mvcc/index.go`).
- **Reads.** A read at revision r finds a key's newest revision at or below r in the index, and reads that event row. A range read at r walks the index's key range.
- **Building the index.** The index is built at boot from the retained event rows and kept up to date by the materializer as each revision lands.
- **Compaction** keeps each key's newest version at or below the floor as its event row, even when the current row holds the same version: the index is built from event rows alone, and a later write replaces the current row while a read at the floor must still find the version (Codex review on #208). It deletes every other event below the floor. A watch from below the floor is refused as compacted, as today.

**What it costs.**
- **Memory.** The index holds about a key's bytes and 16 bytes a retained version, which task-d26's resource contract adds as a budget per domain.
  - **The compaction floor bounds it only if compaction runs.** A domain that never compacts grows the index without bound (#208 review).
  - **So the budget is counted in retained versions and key bytes,** which are functions of the replicated state, not of a process's memory. Every voter then reaches the limit at the same position.
  - **The count is taken against the replicated floor, not the rows a voter holds** (Codex review on #208). A voter keeps rows below the floor for its own reasons: `effective_floor` lowers the floor to the oldest local hold (a pinned pagination view, a watch), and GC deletes in bounded steps, so rows wait for it. Those differ by voter. The charge is the versions at or above the replicated floor, plus each key's newest version below it, which is what every voter keeps once its GC is through. A write's admission then depends on the replicated state alone.
  - **The rows held past that are bounded locally, apart from the budget.** Today a hold lasts until its guard drops (`RetentionHolds::hold`). The code step gives it a lifetime limit, and a hold past it is dropped, its view or watch ended with the compacted reason, as a watch from below the floor is refused today. GC's step budget is sized so a node keeps up with the compactions the budget admits. A voter whose local excess passes its own bound stops admitting new holds; it never refuses a write, since that would differ by voter. A node's index memory is then the budget plus that local bound.
  - **At the limit, a write that would add a retained version is refused** with a resource-exhausted reason, as etcd refuses writes over its backend quota. Reads, deletes and compactions are still served. A compaction below the limit lifts the refusal.
  - **The limit doesn't force a compaction.** The floor is a replicated retention watermark (Section 17.5), so a voter that moved it on its own would leave the other voters' state. A compaction the domain orders lifts the refusal.
- **Boot and failover.** The rebuild reads every retained event once, before the projection serves reads. That adds to a restart's time in proportion to retained history.
  - **Its bound:** the rebuild's time at the largest retained history the budget above admits stays under the election's patience (how long voters wait on a silent leader before campaigning). So a restarted voter isn't still rebuilding when the domain needs it to lead.
  - **A voter votes before its index is built.** Its votes rest on its journal and protocol rows (Section 4.8), which boot restores before the index, and no vote reads the KV state. What waits for the index is what reads the KV state: executions, and so releases, and reads. A voter elected leader before its index is built orders and proposes, and executes once the index is in.
- **The format is a change to the replicated state, not only to the checkpoint** (#208 review). `KvHistoryV1` leaves the common hash and `SharedCheckpointV1`, and the events' retention changes. Two builds on different layouts reach different common states, and their floor roots (task-d27) disagree at the first boundary. Unlike task-d104's rule, the layout changes rows already written, so it can't switch at a position.
  - **A domain runs one layout.** The store records its layout at initialization, and every open compares it.
  - **A live store or an image of the other layout is refused, with the reason,** as Section 17.7 has an unsupported format fail before admission. `meta_fields::FORMAT_VERSION` is read by no open today, so the code step builds that check.
  - **The checkpoint format's version is raised,** and the scrub reads the new layout (task-d37).
  - **This is accepted because nothing is deployed in production yet.**
  - A local image's index is rebuilt at install as at boot.

**What it moves.** One row a mutated key a revision at every voter: about −0.03 to −0.04 ms an operation at the register row, and more for a transaction over several keys. History rows were also the larger part of compaction's deletes, which now fall to one deletion a revision below the floor.

**The current row, once the index exists: it goes** (#208 review). The index gives each key's newest retained revision, so the latest version of a key is one index lookup and one read of its event row. That is how etcd serves it, and etcd keeps no current row. The two sides:
- **What the current row costs:** one more row a mutated key at every voter, about −0.03 to −0.04 ms an operation. The row count against the parity budget (task-d103's step) needs it gone.
- **What it buys:** a range read at the latest revision as one ordered scan of `KvCurrentV1`. Without it, that read walks the index's key range and does one point read of an event row a key, and the event rows sit in revision order, not key order. A Kubernetes list is that read.
- **What doesn't need it:** a point read at the latest revision, and a transaction's guard on a key's modification revision, which the index answers without a read.
- **The choice:** it goes, as task-d105's second part, after the first part's pair. `KvCurrentV1` is in the common hash and the shared checkpoint too, so it goes in the same layout change and doesn't need a second one. The pair reads a range at the latest revision at 10³ and 10⁴ keys on both layouts. If the list read's loss is larger than the row's saving at the bars' workload, the row stays, and the reading says why.

<a id="s17-5"></a>
### 17.5 MVCC and physical maintenance

Replicate retention watermark before bounded local pruning/cursor persistence. Preserve newest value/tombstone at or below the retained boundary where needed plus all newer versions. Delete complete event revisions. Protocol records remain until separately safe forgetting.

Page tokens carry logical revision, not infinite physical snapshots. Bound read/export lifetime and disk headroom; abort/restart exports if needed. Backpressure cannot delete unresolved state. redb starts with page reuse, not exclusive live-file rewrite. Fjall flush/compaction cannot choose logical retention. Common coordinator authorizes deletion and reserves safety capacity. Local recovery checkpoint work in Section 17.16 is not an engine-conversion tool.

<a id="s17-5-1"></a>
#### 17.5.1 The GC driver in `coordd` (task-d114's design step)

**Today.** `plan_gc` (task-14) has one caller outside tests, the store bench. In `coordd` a `Compact` command raises `RETENTION_FLOOR` and deletes nothing. The event rows below the floor stay on disk, and the key index keeps their versions: about 210 bytes for a new key and 17 to 21 for each further version (#245). Every boot reads them all into the index (`KvIndex::build`), and so does every export (`build_at_or_below`).

**The driver.** Every node that has a projection runs it, voter or serving node. It runs on the domain thread, in the turn's housekeeping (`serve.rs`'s `maintain`, beside the checkpoint's turn), and takes at most one bounded `plan_gc` batch a turn.
- **When it runs: a target floor, and one batch out at a time.** The driver keeps, for each domain, a target floor and at most one outstanding batch (review on #412).
  - **The target** is the retention floor the published key index shows, read each turn (one lock, no snapshot). The wake is not spent by a pass that runs too early. The pipelined applier hands a group to the materializer before its commit is published (`apply.rs`, `hand_off` then `publish_materialized`), so a pass right after the `Compact` can plan on a snapshot that still shows the previous floor, already collected, and get `done`. That `done` is kept for the floor it was planned under, and once the `Compact`'s commit is published the floor the index shows is above it, so the next turn plans again. At boot there is no `done`, so a boot whose cursors are behind collects. (The code step reads the target from the index rather than raising it at the `Compact`'s execution: the same rule, with no hook in the applier.)
  - **One batch out.** Once a batch is queued (`queue_maintenance`), the driver plans nothing more for that domain until the commit that carries it has returned and been published. `plan_gc` reads its cursors from the snapshot, so a second pass before then would plan the same rows again. On a domain with nothing to commit, the queued batch waits for the next record and the driver waits with it.
  - **It sleeps** once a pass on a snapshot at the target answers `done` with no batch out, until the target rises again. An idle domain whose floor doesn't move costs nothing.
- **Under which floor.** The replicated `RETENTION_FLOOR`, read from the snapshot the batch is planned on. `coordd` registers no `RetentionHolds`, and none is needed. Every reader in `coordd` takes one snapshot for its whole read: a range, a transaction's historical view, a watch's replay (`open_watch`). The engines' snapshots are isolated, so a batch committed after a snapshot was taken changes nothing it reads. A page token carries a revision, not a snapshot (above), so a later page below a risen floor is answered as compacted, as etcd answers it. What is not snapshot-isolated is the published key index, and the first review ask below is what keeps it right.
  - **One thing holds the floor back:** records of facts (Section 17.3.2) past the published local image. A start makes their rows from the versions that they replaced. So while the journal has such records, a node collects no further than the revision before the first of them, and the driver sleeps there until the next image's pointer is durable. It is a local hold: the replicated floor, and what a read answers, are as they were. `gc.held` in the metrics has the revision.
- **The budget.** `GcBudget` bounds the rows a batch deletes, but `plan_gc`'s event pass counts only deletions. A run of revisions whose rows are all kept (each key's newest at or below the floor) is scanned without limit, and a floor raised over a million such revisions is scanned in one call. The code step adds a bound on the revisions the event pass examines, beside `max_examined` for history rows. The history pass reads `kv_history_v1`, which no format since 4 writes, so it reads an empty collection. Since task-d117's step 4 the event pass also writes: a row it keeps moves from the event log to the projection (Section 17.17, point 3), so a third bound, `max_kept_bytes` (4 MiB), limits what a batch moves, and the pass can stop inside a revision: `events_gc_through` holds a revision and an ordinal.

**How the batch is committed: a projection-only commit, not a journal record.** The batch's updates ride the materializer's next commit of the domain, after that commit's records, in the same transaction. It never makes a commit of its own: on a domain with nothing to commit, the batch waits for the next record. A commit with no records couldn't be settled by its stamp when its outcome is uncertain, and the owner's rule for storage is to stop and restart from the journal, not to repair in place (Luke, 2026-12-14).
- **Why not a journal record.** The deletions need no recovery. Every one is of an event row below the floor, and nothing a replay writes is below the floor: a record writes revisions above the projection's KV revision, which is at or above the floor. So a replay need not repeat the batch, and a batch that is lost is planned again from its cursor. A replay may read a version that an earlier batch would have deleted, if the record that replaced it has facts, and the hold above keeps that version. A record kind of its own would be a journal format change, so an older build couldn't open the journal after a rollback. It would also add a synced append for each batch, which is the cost the batching rule takes out ([the batching rule](tuplesky-batching-rule.md)).
- **The stamp.** The batch moves no stamp: the commit's applied stamp is its records', or the projection's own when it has none. `DurableMeta` is unchanged, so `project`'s guard against a diverged projection reads the same.
- **The index.** The batch's deletions are lowered as a record's are, so `KvDelta::observe` takes each deleted event row's version out of the index. The delta is published with the commit, before the gate moves, as every commit's is.
- **The crash cut.** The deletions, the event rows a batch moves out of the event log and the batch's cursors (`history_gc_cursor`, `events_gc_through` in `meta_v1`) are in one transaction. Under `strict` it is durable. Under `replay` it is a working commit like the rest, durable on the cadence, and a crash rolls it back with the records it rode with: the journal replays those records, and the next pass plans the batch again from the cursors it finds. No state lies between the batch and the index's publication. The index is rebuilt at boot from the rows the projection holds, and between boots it is published only with a commit that returned.
- **A failed or uncertain commit** goes the way it goes today, and the batch with it: the batch isn't retried or repaired. After the restart, the cursors say what the projection holds, and the next batch is planned from them, so a crash in the middle of a collection redoes it from its last committed cursor.
- **What doesn't see GC.** The common hash and the shared image: an export already leaves out the rows below the floor that a pass would delete (`export.rs`, `keeps_below_floor`), so replicas at different points of their passes export the same image. The cursors are in `meta_v1`, which is outside the common hash. The replicated read budget charges a historical read for the version it selects, not for the versions on disk (`views.rs`), so a read is charged the same before and after a pass.

**Review's two asks.**
1. **The index answers down to what GC has removed.** `KvIndex::floor` is the replicated floor of the newest commit published. `versions_at` scans every event row of a read's view when the read is below it. Once GC runs, the line that matters is a different one: below what the index has lost, not below what the domain no longer promises. The index keeps `collected`, the effective floor of the newest batch whose removals it published (the batch's `effective_floor`), and `versions_at` uses the index for any read at or above `collected`. A view pinned before the floor rose, reading a revision between its own floor and the new one, is then served from the index until a batch under the new floor has been published. Only a view pinned before a batch committed, reading below that batch's floor, scans. A read can only ask for a revision at or above its view's floor, so that is the one case that scans.
2. **A read doesn't hold the index's lock across its row fetches.** `versions_at` holds the published index's read guard while it reads the event rows of the versions it chooses, so a slow read holds off the materializer's publication, which takes the write lock. The code step copies the versions of a bounded number of keys (256) under the guard, drops it, reads their rows, and takes the guard again for the next keys from where it stopped. Between two takes a batch may publish. If `collected` has passed the read's revision, the read finishes from its view's own event rows, as a read below the floor does today. Otherwise the versions it takes are still right for its revision.

**What the code step changes.**
- `coord-storage`: `plan_gc`'s revision budget; `KvIndex`'s `collected` and `versions_at`'s use of it; `versions_at`'s bounded takes; `JournaledStore::queue_maintenance(domain, updates)`, whose updates ride the next materialize job that carries records.
- `coordd`: the driver in the turn, its wake on `Compact` and at boot, and its counts (`gc_batches`, `gc_rows_deleted`, `gc_collected` on the metrics endpoint).
- No change to the journal, the wire, the common hash or what a read answers.

**Acceptance.** As the plan's task-d114 entry states, and these besides:
- **The wake survives publication.** A `Compact` whose commit is published several turns after it executes, and several turns with no record after it, give one batch queued in all, never a second copy of it, and the collection still runs to the new floor once the records come.
- **Crash.** A crash at every operation of a batch's commit under both profiles, using the existing projection kits, recovers a projection whose rows and cursors are a whole batch or none, and a key index built at the next boot that answers as the model does.
- **The budget.** A floor raised over 100,000 revisions whose rows are all kept is collected in batches that each examine at most the revision budget.
- **The lock.** A read whose row fetches are held for 100 ms on a fault backend lets a publication through between its takes. The read still answers as the model does, and also when a batch whose floor passes its revision publishes during the hold.

**Not here.**
- **Semantic forgetting** of protocol rows below the activated floor is task-d27's.
- **The watch hub's own floor.** `coordd` does not move it on a `Compact`, as the store bench does. A watch registered below the floor is still closed as compacted, by its replay's snapshot (`replay_from_view`). This changes nothing about it.
- **Who compacts.** The domain compacts when a client sends `Compact`. The Kubernetes API server sends one every five minutes through the Kine adapter. A floor that no client raises keeps every version, as in etcd without `--auto-compaction-retention`. Whether `coordd` should raise the floor itself is the owner's question, and is not part of this task.

<a id="s17-6"></a>
### 17.6 Common snapshots and generation installation

Export logical SharedCheckpointV1 from one stable cross-collection view, ordered canonically, chunked at 1 MiB with BLAKE3. Hash only specified common state at the closed execution boundary. Exclude node ID/generation, private keys, boot, local promises/unrelated unresolved votes and local journal/materialization stamps; these differ among replicas. Donor supplies required post-boundary commands/evidence separately.

Import inactive generation after checking origin/configuration/format, row order/uniqueness/counts/bounds, hashes and indexes. Persist data/manifest and necessary directory changes before active-pointer selection; retain old selected state until replacement is durable. A learner inherits no donor identity or authority. Complete bytes alone do not prove recovery-floor/install eligibility. The common snapshot is not a full existing-voter image or migration format.

<a id="s17-7"></a>
### 17.7 Schema upgrades

Same-engine schema upgrades require old/new fixtures and interrupted-generation tests. V1 uses explicit offline/generation replacement, not destructive in-place startup changes or engine savepoint rollback of live promises. Unsupported format fails before admission. Journal, snapshot, application and adapter formats have separate reviewed transitions. A replicated feature is activated in a running domain by advertisement, a prepared report and an activation per store, not by a schema transition (Section 13, task-d99).

<a id="s17-8"></a>
### 17.8 Semantic port and physical boundaries

| Boundary | Vocabulary and ownership |
|---|---|
| Actor → common storage | Immutable transitions, ApplyPlan, owned ReadView, JournalDurable/Materialized/failures; protocol/application prerequisites and effect context |
| Common storage → journal | Stream/sequence, complete records, synced batch and checkpoint references; recoverable local redo |
| Common storage → selected state adapter | Logical collection IDs, ordered bytes, pinned snapshots, atomic transactions; strict or separately gated working state |
| Composition → lifecycle factories | Explicit create/open-existing, inactive install and selected profile; no conversion framework |

`coord-storage` owns guards/codecs, lowering, replay, views, semantic maintenance and publication. Physical adapters must not duplicate MVCC, TTL, CAS, auth, retry or checkpoint selection. Consensus still decides quorums; state planner still decides application. Atomic cross-collection state and pinned views are mandatory; missing capabilities are unsupported, not emulated by unsafe sequential operations.

Use statically selected StoreWorker/Reader implementations per composition, not hot-path engine switches. No ORM, SQL dialect, generic transaction framework or plugin ABI. Isolated single-store reference tasks help qualification but are not an alternate production authority.

```mermaid
flowchart TD
    Actor["Domain actors / pure planners"] --> Shared["Common guards, codecs and storage coordination"]
    Shared --> Journal["Journal contract"]
    Journal --> Engine["raft-engine shared group commit"]
    Shared --> State["Ordered materialization contract"]
    State --> Redb["redb production"]
    State --> Fjall["Fjall isolated experiments"]
    Tests["Conformance, replay and fault suites"] --> Shared
    Tests --> Model["Test-only journal/state models"]
```

<a id="s17-9"></a>
### 17.9 Narrow strict state-adapter contract

This standard-library sketch specifies ownership and failure semantics, not a compiled adapter. Real errors add reviewed redacted diagnostics.

```rust
use std::{num::NonZeroU32, ops::Bound};
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct CollectionId(pub u16);
#[derive(Clone, Copy, Debug)]
pub enum Direction { Forward, Reverse }
#[derive(Clone, Debug)]
pub struct ScanRequest {
    pub lower: Bound<Vec<u8>>,
    pub upper: Bound<Vec<u8>>,
    pub direction: Direction,
    pub resume_after: Option<Vec<u8>>,
    pub max_rows: NonZeroU32,
    pub max_bytes: NonZeroU32,
}
#[derive(Debug)]
pub struct Row { pub key: Vec<u8>, pub value: Vec<u8> }
#[derive(Debug)]
pub struct RowPage { pub rows: Vec<Row>, pub exhausted: bool }
#[derive(Clone, Copy, Debug)]
pub enum ErrorClass { Io, Corrupt, NoSpace, Unsupported, Limit, Busy }
#[derive(Debug)]
pub struct EngineError { pub class: ErrorClass, pub diagnostic: String }
#[derive(Debug)]
pub enum CommitFailure {
    DefinitelyNotCommitted(EngineError),
    Indeterminate(EngineError),
}
pub trait OrderedRead {
    fn get(&self, collection: CollectionId, key: &[u8])
        -> Result<Option<Vec<u8>>, EngineError>;
    fn scan_page(&self, collection: CollectionId, request: &ScanRequest)
        -> Result<RowPage, EngineError>;
}
pub trait WriteTxn: OrderedRead + Sized {
    fn put(&mut self, collection: CollectionId, key: &[u8], value: &[u8])
        -> Result<(), EngineError>;
    fn delete(&mut self, collection: CollectionId, key: &[u8])
        -> Result<(), EngineError>;
    fn abort(self) -> Result<(), EngineError>;
    fn commit_durable(self) -> Result<(), CommitFailure>;
}
pub trait SnapshotSource: Clone + Send + Sync + 'static {
    type View: OrderedRead;
    fn snapshot(&self) -> Result<Self::View, EngineError>;
}
pub trait LocalEngine: Send + 'static {
    type Reader: SnapshotSource;
    type Write<'a>: WriteTxn where Self: 'a;
    fn reader(&self) -> Self::Reader;
    fn begin_write(&mut self) -> Result<Self::Write<'_>, EngineError>;
}
```

The unique writer belongs to one bounded materializer. Transactions/views stay inside a job, need not be Send and do not cross await or borrow returned guards. Core inputs are owned and bounded. Journal preconditions at the durable head and projection ApplyBase checks are distinct.

Normative adapter semantics:

1. Atomic updates across all logical collections, with point/scan read-your-writes. Validate projection guards within that transaction. The common coordinator serializes journaled application, protocol, retention and metadata transitions as required.
2. One snapshot across every collection/page; never reopen between pages. Historical selection and public freshness are separate.
3. Unsigned lexicographic key comparison, identical endpoints/exclusive cursor; reverse resumes below prior key; physical prefixes never leak and unbounded ranges remain inside the logical collection.
4. Account rows, bytes and allocation overhead. Oversized next row in an empty page is a typed limit, not endless empty non-exhausted pages. Iterator failure is not EOF. Validate semantic limits including physical prefix/escaping overhead.
5. commit_durable success meets the whole transaction's qualified OS/storage durability. OS-buffer flush, visibility, later periodic sync or clean shutdown do not qualify. Largest admitted atomic request/lease cleanup cannot split visibly or change result due to native engine limit.
6. Commit/sync failures are Indeterminate unless specific noncommit evidence exists. Corruption, uncertain I/O and abort cleanup failure quarantine affected work. Only pre-commit shared guard rejection is an ordinary replan. A deadline proves neither cancellation nor rollback.
7. No actor-facing weak durability, savepoint rollback, TTL/merge callback, native transaction ID or public engine sequence. Optional maintenance cannot change guarantees.

Do not expose successful commit followed by optional public flush. The adapter may combine engine primitives internally but offers indivisible durable success. task-j06 adds separately typed atomic-working-state capability and durable checkpoint publication; it never implements commit_durable with weaker behavior. No production network task runs database I/O, and no unbounded per-vote blocking tasks are created.

<a id="s17-10"></a>
### 17.10 Registry, stamps and visibility

Freeze IDs: `0x0001 meta_v1`, `0002 config_v1`, `0003 payload_v1`, `0004 protocol_v1`, `0005 execution_v1`, `0006 executed_v1`, `0007 kv_current_v1`, `0008 kv_history_v1`, `0009 events_v1`, `000a lease_v1`, `000b lease_keys_v1`, `000c session_v1`, `000d policy_v1`, `000e auth_grant_v1`, `000f retry_v1`, `0010 retry_floor_v1`, `0011 checkpoint_v1`. Assign explicitly, never enum-order/recycled. New journal/lifecycle kinds have separately reviewed versioning.

Common code owns envelopes/tombstones/indexes. Reverse indexes are ordinary explicit updates, not required native multimaps or engine merge/TTL/filter logic. Physical mapping cannot change IDs, command bytes, revisions or common hashes.

Projection updates atomically persist applied StoreSeq/LocalJournalSeq mapping and last_batch_digest with data. The digest binds immutable batch and guard context. Local stamps cover non-KV work, are not public order and are excluded from common hashes. Inactive generation creation has no actor-publication capability.

Validate guards against durable accepted state; journal complete records in stream order; issue JournalDurable; materialize and update stamp atomically. Replan stale application base, but unrelated protocol sequence advance alone does not invalidate it. Reconcile indeterminate outcomes from semantic records, not blindly retry byte batches.

A read wrapper obtains snapshot data and stamp together, verifies coverage by recovered journal/checkpoint and completed materialization frontier for its incarnation/boot/profile, and holds/discards ahead views. Quarantine fails pending views; issued old views retain proven snapshots. This is not a current-read certificate. Recovery summaries require the stronger authoritative cut from Section 4.8 including journaled-but-unmaterialized obligations.

On restart derive a fresh durable head, restore exact stored results and never replay old send callbacks. Logical command, journal, store schema, common/local checkpoint and adapter formats remain distinct. Experimental fixtures regenerate separately; actual upgrades follow Section 17.7.

<a id="s17-11"></a>
### 17.11 redb and Fjall mappings

| Concern | redb production projection | Fjall experimental projection |
|---|---|---|
| Unit | One domain database | One domain SingleWriterTxDatabase |
| Collections | Byte-key/value tables | Keyspaces or collection prefixes grouped into fewer physical keyspaces |
| Snapshot | One cross-table read transaction | One cross-keyspace read_tx |
| Write | Serialized atomic transaction | Serialized cross-keyspace transaction |
| Strict durability | Immediate plus local two-phase | Explicit Some(PersistMode::SyncAll), never implicit default |
| Fault tests | Real StorageBackend byte faults | Actual journal/flush/compaction/filesystem; deterministic internals only when implemented |
| Maintenance | Reuse and bounded logical pruning | Budgeted flush/compaction/keyspaces and logical pruning |

These are state APIs beneath the shared journal, not two authoritative databases with a distributed commit. Native capabilities do not prove equal fault coverage/performance. Record exact configuration and assumptions. SyncAll versus redb two-phase is a comparison under ordinary crash assumptions, not proof of equal malicious-storage resistance. [I2-I4, I22-I24]

Keep engine calls within adapters. RequiredDurableCommitV1 is a failure contract, not identical sync count. Fjall physical grouping/cache/compression/maintenance are private tunables recorded in fixtures; do not allocate a keyspace per logical table automatically. Prefix every operation/range with CollectionId and clamp boundaries; atomicity/snapshots cover all groups.

Measure commit-entry-to-return including backpressure, not just sync. Report view age, bytes, debt, free disk and queues; unavailable metrics are not zero. MaintenanceAdvisor suggests work; common code authorizes deletion. No callback independently expires leases, removes public history or drops promises. Optional range deletion requires equivalent semantics/crash tests, not initial dependence on acceleration.

<a id="s17-12"></a>
### 17.12 Logical experiment fixtures

Create identical logical workload independently per engine. StoreScenarioV1 is development-only seed/generator or input trace, initial test configuration/limits/setup and expected checks; no live voter identity, engine files, conversion state or voting authority.

| Level | Inputs | Measures |
|---|---|---|
| Local replay | Controlled protocol-shaped persistence, ApplyPlans, bounded reads/retention with fixed prerequisites/order | Common-storage and engine cost without changing transport schedules |
| Service workload | Native operations against fresh homogeneous cluster, same arrivals/topology/oracle | Real queue/consensus/retry effects |

Prefill uses actual common codecs. Include overwrites/deletes/retention/leases/retries, not only new bulk-loaded data. Generated unresolved protocol state can test reopen but is not a live-replica export. Each trial starts a unique directory, times setup/warmup separately and verifies chosen logical digests. Physical layout/files/internal sequence may differ. No redb-to-Fjall copy or backup/restore just to seed experiments.

Controlled failure-free traces produce equal revisions/events/lease/auth/retry outputs and selected common digests. Concurrent/faulted histories may legitimately differ for unacknowledged work; validate each independently. Control prefill time/TTL so slow setup cannot silently change starting lease populations. Common service checkpoints exclude local obligations; production LocalRecoveryCheckpointV1 is separate and supplies no engine-conversion guarantee.

<a id="s17-13"></a>
### 17.13 Experiment selection and lifecycle

Production links redb, not experimental adapter/model. A test composition selects once before fresh initialization and runs the same common worker/state/protocol/auth paths. A model is a correctness reference, not a durable-engine speed baseline.

Allocate an absent run root under experiment directory; never reset service state. Record StoreExperimentV1 with source/build/lock, fixture/digest/seed, engine/version/features, schema/profile, collection layout, batch/limits, total budget, OS/filesystem/device, workers/cache condition, workload timing/arrival and repetition. Initialize, prefill, validate, warm, then measure with maintenance active. Close/crash only as declared; reopen same engine/run without recreating missing state. Preserve raw/errors/failed runs. Cleanup only stopped manifest-identified disposable roots.

End-to-end comparisons use separate fresh all-redb and all-Fjall clusters, not rolling conversion or mixed deployment. Same-engine CURRENT/inactive generations/directory sync remain for service install/schema work. Engine/profile mismatch or absent expected data fails closed. Adopting another production engine is a later decision, not automatic benchmark output.

<a id="s17-14"></a>
### 17.14 Conformance and comparison acceptance

Run the same testkit semantics against model/redb/experimental adapters while preserving the independent service oracle.

| Suite | Evidence |
|---|---|
| Ordered access | Point/reverse/prefix/zero bytes, absence/tombstone, errors and bounded progress |
| Transactions | Cross-collection atomicity, read-your-writes, pinned pages, abort/drop, max batch and guards |
| Publication | No false durability/view readiness, stale callbacks or success after indeterminate outcomes; exact semantic retry recovery |
| Application | Equal controlled revisions/events/leases/auth/retry/common digests |
| Reopen/faults | Promised outcomes persist under tested assumptions; ambiguous records whole or absent; missing/wrong engine fails closed |
| Maintenance/load | Sustained retention/engine maintenance, pinned reads/disk pressure, offered load and tails |
| Fresh reproduction | Setup/cache/configuration manifest, independent trial and raw correctness/results |

Semantic eligibility for comparison is not production power-loss/internal-scheduler qualification. Report untested modes. Atomicity, promised durability or history failures disqualify like-for-like speedups; no need to certify Fjall for production to collect honestly labeled experiments.

Use paired repetitions, alternated/randomized engine order, same scheduled offered load/logical batching/limits/total budgets. Include scheduled-arrival generator lag/queues, admission, commit entry/return and publication. Count rejection/timeouts/errors/backlog; do not hide overload by observing only admitted requests. Report samples/variation/p50/p95/p99/p99.9, not unsupported extreme tails. Separate saturation curves from matched-load runs.

Hold shared journal/profile/topology fixed for state-engine comparison, labeling strict single-store references separately. Redb one-phase/sensitivity runs cannot silently replace two-phase primary configuration. Tuned runs may vary private caches/grouping/compression within equivalent budgets with all differences recorded. Do not force identical layouts. Record CPU/RSS, device counters when available, peak space, view age/debt/reopen and warm/cold assumptions; fresh directory/restart does not prove cold OS cache. Keep maintenance enabled and report unfinished debt. Short bursts are not steady state.

 task-s01, task-s02 establish contract/model/reference; task-s03, task-s04 add fresh Fjall experiments. No engine migration or extra production-engine gate is introduced. Normal local recovery/checkpoint obligations remain mandatory.

<a id="s17-15"></a>
### 17.15 Journal failures and shared-resource limits

At the inspected pin a nonempty grouped-write synchronization failure can panic through expect instead of returning an ordinary error. Fail-stop the affected journal service/process; do not catch one worker panic and continue using uncertain shared storage. Convenience compaction is not durable semantic checkpoint publication. [R4]

An indeterminate append/sync blocks dependent effects/admission. Definite guard rejection before append may replan; timeout after submission may not assume rollback. Recover actual valid records. Corruption can affect many domains on a shard; scheduler fairness is not disk-failure isolation.

Bound backlog, retained bytes, per-domain transitions, memory indexes, rewrite and writer CPU. Do not let hot domains exhaust shared admission. Engine purge suggestions do not authorize loss of required history; Section 17.16 governs eligibility. Maintenance/checkpoints are budgeted and benchmarked. Under pressure backpressure, never evict unresolved acceptance state.

**The journal engine's contract, as the storage claim states it (task-d141).** A failed sync inside a write panics in the pinned engine; the adapter turns that into a fail-stop (the appender's `ended`, the poisoned mutex), and a reopen validates every retained record. A purge runs after each retirement (`purge_retired`): it copies what is still live in the oldest files to the rewrite queue, syncing each rewrite write, deletes the files, and syncs the journal's directory before it returns, so a purge that returned has deleted its files for good. A crash before that sync can leave any of the deleted files in place: the engine reads the files after the last gap in their sequence, and their entries are retired by compactions it reads after them or held by the rewrite, so the reopen recovers the same retained records. Each rewrite write is synced so that a crash inside a purge leaves at most one unfinished write in the rewrite queue, as in the append queue, which is what the tail guard admits. A failed purge or directory sync fail-stops the journal like a failed write.

<a id="s17-16"></a>
### 17.16 Replay and checkpoint correctness

<a id="s17-16-1"></a>
#### 17.16.1 Distinct artifacts

| Artifact | Contents and authority |
|---|---|
| LocalRecoveryCheckpointV1 | Exact local incarnation's complete logical storage at LocalJournalSeq, including promises, unresolved votes/payloads, seals, common state and retries; replaces local redo only through published lineage |
| SharedCheckpointV1 | Agreed common state/floor and catch-up lineage, not unrelated local promises/obligations |
| Observer snapshot | Declared capability's common state/history and finalized cursor; may not even be full MVCC |

*Under task-d117's design step ([Section 17.17](#s17-17)):* the local image carries the recovery map, the retry window and the history tail beside the application state, and names the history segments below its boundary; the shared image carries the retry window and the history digest in place of `payload_v1` and `execution_v1`. **Built for the recovery map** (step 2): the image carries it as its rows of `protocol_v1` and `pending_payload_v1`, as before, so its format does not change, and it represents exactly the stamp it was pinned at, which is the map's. **Built for the retry window** (step 3): both images carry it as their rows of `retry_v1` and `retry_floor_v1`, as before. **Built for executed history in the local image** (step 4; format 3): it carries the rows no segment holds, and names the segments. The shared image still carries every row of `payload_v1` and `execution_v1`, read from the segments.

Local checkpoints are same-engine lifecycle artifacts, not migration interfaces. Restoring a common/observer image cannot reset an existing voter's obligations. Logical encodings aid verification but imply no conversion command.

<a id="s17-16-2"></a>
#### 17.16.2 Frontiers

Track J known durable journal head, M completed materialization and C published durable local checkpoint boundary with `C <= M <= J` for a valid checkpoint. Track execution/KV separately. Native database visibility may precede callbacks; public views still require proven frontiers, established state and permission.

After crash derive actual valid suffix/J, not volatile head or old completion tokens. Digest does not prove sync; engine byte count is not J. Every released storage-dependent effect must remain justifiable from selected checkpoint+retained journal plus protocol evidence across each possible compaction/crash step.

<a id="s17-16-3"></a>
#### 17.16.3 Crash-safe publication and reclamation

1. Pin atomic materialized state at represented sequence C including all local obligations through it. Freeze/read a verified snapshot, not a mutating raw file.
2. Build complete inactive checkpoint/manifest with origin, sequence and digest; sync contents and necessary directory/rename metadata while keeping prior checkpoint+journal.
3. Append/sync PublishLocalCheckpoint referencing C and validated manifest. That durable pointer, not newest directory, chooses recovery state.
4. Only afterward may a later durable compaction batch retire entries actually represented through C. Explicitly sync compaction; a convenience unsynced truncation is insufficient.
5. Reclaim files/delete old checkpoints only when surviving publication chain and suffix suffice. Cleanup is retryable/idempotent; never remove the only published baseline early.

When a node publishes is a local operational decision, bounded by a configured tolerance of `J - C`, and never a replicated one: two replicas of one domain may publish at different rates or not at all, and every replicated result is identical either way. A publication that fails at any step leaves the prior baseline selected and the journal holding more history than it needs; that direction is always safe and never quarantines, but repeated failure is an operational fault and must surface as one.

Publication record is newer than C and stays in suffix until a later checkpoint covers it. Preserve unresolved post-C records; older obligations remain in checkpoint until source-safe semantic forgetting. Truncation must not include records merely because files happened to be copied later.

<a id="s17-16-4"></a>
#### 17.16.4 Startup and replay

Acquire shard/domain locks, verify identities/formats, recover journal, validate selected checkpoint and reconstruct durable suffix. In replay profile start from immutable selected checkpoint rather than assuming unsynced live redb survives. Missing/corrupt selected image or gap in required suffix quarantines affected scope.

Apply LocalJournalSeq order and verify predecessor/digest/guards, restoring exact recorded results. No clock/issuer/random reevaluation and no votes/credentials/events/user responses during raw replay. Complete required SwiftPaxos recovery before authoritative serving. Observers use their own catch-up lifecycle.

A complete record with lost callback may recover though caller never learned success; retain/reconcile it without claiming it was acknowledged. Decode error is not EOF or optional absence. Genesis durably establishes origin/initial recovery baseline before service; normal startup is open-existing. Shard mappings/checkpoint pointers belong in recovery metadata.

<a id="s17-16-5"></a>
#### 17.16.5 Retention separation

Physical redo reclamation preserves unresolved obligations inside complete local checkpoints. Semantic forgetting still requires the quorum-safe floor protocol. Public MVCC, observer replay, retry floors and engine file purge each have distinct rules; one Compact revision cannot control them all. Where the redo past the published checkpoint has records of facts, local deletion of old versions waits for that checkpoint (Section 17.5.1). A lagging observer reinstalls instead of pinning voting storage forever.

<a id="s17-16-6"></a>
#### 17.16.6 Crash matrix

| Crash boundary | Outcome |
|---|---|
| Before append | No dependent success; retry follows identity rules |
| Append/sync uncertain | No success assumed; complete record may recover or not; only qualified torn-tail handling |
| Durable journal, callback lost | Restore record/obligations, never old-boot sends |
| Durable journal, unapplied state | Replay same state/result |
| Applied state, response lost | Dedup returns same currently authorized outcome |
| Checkpoint bytes ready, pointer not durable | Prior publication authoritative; new inactive files unselected |
| Pointer durable, trim incomplete | New checkpoint plus overlap/suffix replays without double effects |
| Trim complete, old cleanup interrupted | Selected new checkpoint and suffix suffice |
| Sync panic or shard corruption | Stop publication, recover/quarantine explicitly |

Previously durable-prefix damage is not normal torn tail. Pin/test engine recovery mode; permissive mode cannot silently discard acknowledged state.

<a id="s17-17"></a>
### 17.17 Protocol state in the journal only

*Added by task-d117's design step: proposal 2 of [the batching rule](tuplesky-batching-rule.md#41-proposal-2-protocol-state-in-the-journal-only-lever-7).* Code steps 1 and 2 are built (points 5 and 2), step 3 is built without the request beside each result (point 4), and step 4 is built as far as where history is kept (point 3, "Built"): the history digest and that request are not. Sections 17.1, 17.3.4 and 17.16 keep today's text until each code step lands, and each step amends them as it lands.

**Why.** The owner's rule: "Journal and store are for recovery. Storing command state individually, paying a storage round trip per command, is not batching." The audit against it (#185, [6835865051](https://github.com/tuplesky/tuplesky/pull/185#issuecomment-6835865051)) counted about 14 rows a command at a follower, 2 of them application rows. Every other row is a copy of what the journal already holds, written so that a restart, a donor or a resolve can read it.

**What this step decides.**
- **The projection keeps what reads need:** the application collections, the identity and configuration rows, `checkpoint_v1`, and `meta_v1` once a commit.
- **The rest leaves it,** for three places:
  - **live protocol state** (promises, Syncs, seals, dependency and proposal rows, payloads not yet executed): an in-memory recovery map kept by the store's lowering, carried by the local image, and rebuilt from the journal above the image;
  - **the retry window** (`retry_v1`, `retry_floor_v1`): in memory, versioned for views, carried by both images, rebuilt from the journal above the image;
  - **executed history** (`execution_v1`, `payload_v1`, `decided_v1`): an in-memory buffer above the last segment, and below it immutable history segments, one every `FLOOR_INTERVAL` (4,096) positions, written off the loop.
- **The journal's retention still ends at the published image (`C`).** No reader of history reads the journal, so no voter's frontier pins it.

**The collections, by where they go.** Rows a command at a follower are the audit's.

| Collection | Rows a command, follower | Under this step | Durable in | Code step |
| --- | ---: | --- | --- | --- |
| `meta_v1` | 1 | `kv_revision`, `retention_floor` and `lease_authority` once a commit (point 5) | the projection | 1 |
| `protocol_v1`: dependency, proposal | 2.2 | the recovery map (point 2) | the local image and the journal above it | 2 |
| `protocol_v1`: promise, Sync, seal | under 0.01 | the recovery map | the local image and the journal above it | 2 |
| `pending_payload_v1` | 2.2 | the recovery map | the local image and the journal above it | 2 |
| `retry_v1`, `retry_floor_v1` | 2.5 and 1 | the retry window (point 4) | both images and the journal above them | 3 |
| `payload_v1`, `execution_v1`, `decided_v1` | 1 each | the history buffer, then segments (point 3) | segments, the local image's tail, and the journal above it | 4 |
| `events_v1` | 1 | the event log, in segments (point 3, "Built"); what compaction kept stays a row | segments, the local image's tail, and the journal above it; the projection for what compaction kept | 4 |
| `kv_current_v1`, sessions, leases, policy, grants | 1 | unchanged | the projection | |
| `config_v1`, `checkpoint_v1` | 0 | unchanged | the projection | |

About 12.8 of a follower's 13.9 rows a command leave, 92%. What stays is one application row a command and a tenth of a meta row. (The design step kept both application rows; the event row left with step 4, once measured.)

**1. The store's layout, and its conversion.**
- **Each code step raises `STORE_FORMAT_VERSION`** (4 today) and removes its collections' tables from the projection. A domain runs one layout, recorded at initialization and checked at every open (Section 17.1, point 3). A store of another layout is refused with the reason.
- **The images' versions are raised with the steps that change them:**
  - the local image (`LocalRecoveryCheckpointV1`, format 2) gains the recovery section at step 2, the retry window at step 3, and the history tail at step 4;
  - the shared image (`SharedCheckpointV1`, format 2) carries the retry window at step 3, and the history digest in place of `payload_v1` and `execution_v1` at step 4.
- **The journal's records don't change.** The machine keeps writing the same `StoreUpdate`s to the same collections by command, through more than twenty sites in `coord-consensus`. Only the store's lowering decides where each lands. So the consensus crate, the wire and what a vote rests on don't change.
- **The reference store (`StoreWorker`) keeps today's rows.** It has no journal to recover from, so its protocol rows stay in its store. Under task-j08's comparison, the two are compared on application state and on the machine each recovers (`read_protocol`), not on the tables.
- **No existing store moves.** Nothing is deployed, so a store or image of the old layout is refused and a test domain starts fresh, as for task-d113 and task-d105.
- **The conversion is a release condition,** carried in the plan like task-d113's. It is offline, mechanical and lossless:
  - the protocol rows and pending payloads become the local image's recovery section;
  - `execution_v1`, `payload_v1` and `decided_v1` become segments by position, and the history digest is computed over them in order;
  - `retry_v1` and `retry_floor_v1` become the retry window, each retained result with its request read from `payload_v1` at its position.

  It isn't built: it is built only if a deployment needs it.

**2. The recovery map: live protocol state in memory.**
- **What it is.** An ordered map in the store, keyed exactly as the rows are today: intake keys for dependency and proposal rows (Section 17.1's layout), the pending key for payloads, the epoch keys for promises, Syncs and seals. The lowering applies each protocol update to it instead of to a redb table. So `read_protocol` (`coord-storage/src/protocol.rs`), the recovery cut (`cut.rs`) and the `Assigner` read it as they read rows today, through the same `OrderedRead`.
- **Why the store keeps it, not the machine.** The machine's state on the loop is ahead of the projection and mixes durable state with what isn't journaled yet. The image must hold the state the journal implies at exactly `C`. The lowering already folds the journal in order into rows. Folding it into memory instead keeps that state, at every commit's stamp, with no change to the machine.
- **Kept as the intake index is (Section 17.1, rules (d) and (e)).**
  - It is a persistent ordered map: each version shares what didn't change with the one before. So publishing a version a commit costs the commit's updates, not a copy. That is a new dependency (a crate such as `im`), or a B-tree of shared nodes of our own; the code step picks one.
  - A commit's changes are staged with the commit, and published when it returns OK, together with the read gate and the index.
  - An uncertain commit holds them with `pending_meta`, and they are published or dropped as the meta read back says.
  - A quarantine drops the map, and the next open rebuilds it (point 7).
  - A pipelined commit in flight is lowered over the staged changes of the commits before it, as the index's are.
- **What it holds, and its bound.**
  - Commands not yet executed: their dependency rows (the leader's proposal row too) and pending payloads. At most the table's capacity (`MAX_TABLE_CAPACITY`, 1,000), its reserve and a Sync's placeholders: about 2,000 commands at about 1 KB each (a dependency row and an 805-byte payload), so about 2 MB.
  - **Promises and seals:** the promise, and a seal a configuration epoch, as today.
  - **Syncs: at most two** (Codex on #258).
    - Today the lowering keeps a Sync row for every ballot (`sync_key` names it), and trim never drops one (`coord-checkpoint/src/trim.rs`, `classify`). Each is up to about 2 MB (task-d20's cap). Moved into memory as they are, they would grow with every leader change.
    - Boot reads two of them. One is the synchronized ballot's, whose installation resumes (`Follower::recover_with_syncs`). The other is the promised ballot's when this voter leads it, whose campaign resumes rather than reselects (`RecoveredProtocol::resumable_sync`).
    - So the map keeps those two, and drops any other once it is neither: when a later Sync is bound here, or a later ballot's synchronization is durable. Nothing reads a dropped one.
    - The image carries the same two. A store of today's layout is refused (point 1), so none has to be dropped from one.
    - At most about 4 MB.
  - At execution the lowering moves the command's payload and dependency row out, as it does today (`assign_executed`, `move_decided`): to the history buffer (point 3), and the payload to the retry window too (point 4). A released command's rows go at the Sync's release, and a pulled command's at its install, as today.
  - **Each key's latest decided command stays as well** (task-d116, point 3; Codex on #260).
    - A key keeps naming its latest command after that command executes, and the key's chain needs that record and its paths. Neither the key index nor the intake index leads from a key to it (task-d116).
    - So the map also keeps, under each key, the decided record of the key's latest command: one copy however many keys name it.
    - The record goes once, on every key it names, a later executed command depends on it. A later change to it (point 3) is written there. The rule and its build are [Section 17.18](#s17-18) (task-d116's design step).
    - The image carries it with the rest of the map, and boot reads it there.
    - It costs about one more map update a key a command names.
    - **This part grows with the keys the domain has named, not with history,** as task-d105's key index does. A dependency row is about 200 bytes, the 1 KB above less the payload, so this part is about 200 bytes a key at most, less where one command is the latest for several keys. A domain whose commands have named a million distinct keys holds up to about 200 MB here; today `decided_v1` holds a record for every command.
  - So the map is bounded by the table, two Syncs and the domain's keys, not by history or leader changes. That is about 2 MB of commands, 4 MB of Syncs and the decided overlay (point 3), about 6 MB, plus about 200 bytes a key named. Today's rows are bounded by nothing, since nothing trims them.
  - **Not taken: a key's latest command kept as a position, its record read back from history.**
    - It would be about 40 bytes a key.
    - But trim (task-d27) would then have to keep every segment holding some key's latest record, which is the history the floor exists to drop.
- **Who reads it.**
  - The lowering, on the materializer's thread, for the store's own writes and the move.
  - Boot's `read_protocol`, after the attach, when nothing else runs.
  - The export, which takes the version published with the commit it pins (point 6).
  - Nothing on the loop reads it while the domain runs: a campaign's report comes from the machine's ledger, which reads no rows (task-d77).
- **CPU (inferred):** an insert or removal in a persistent map for each protocol update, about 0.3 to 0.5 µs, at about 8 updates a command: 2 to 4 µs a command a voter, against the redb rows' share of the materializer.
- **Not taken:** a plain map copied at each pin. It would cost a copy of the whole map, 6 MB and up, a publication on the materializer's thread, and the pin would have to wait for the materializer to reach a commit boundary.
- **Built** by the second code step (`coord-storage/src/recovery_map.rs`), with these choices and one part left:
  - **The map** is `imbl::OrdMap` (MPL-2.0), one for `protocol_v1` and one for `pending_payload_v1`, keyed and valued by shared byte slices, so a node a version shares is copied by pointer. It lives on the read gate beside the index.
  - **The lowering** keeps a commit's protocol rows and pending payloads as the commit's changes to the map (`Lowered::diverting`), reads them back from there over the map, and leaves them out of the rows it writes. The changes ride in the index's delta, so they are published with the commit, held with `pending_meta` on an uncertain commit, and dropped with a refused one, as the index's are. A quarantine clears the map.
  - **Every reader of the two collections** reads them through a view that lays the map over the projection (`WithRecovery`). `GatedReader::recovery_snapshot` pins a snapshot with the map as published at its stamp, and pins again if a commit published between the two. The recovery cut and the local image's pin read through it; `read_protocol`, the intake index's build and the image's export are unchanged.
  - **The local image** carries the map as its rows of the two collections, so `LocalRecoveryCheckpointV1`'s format does not change. Its pointer now represents exactly the stamp of the snapshot it was pinned at, which is the map's: before, it represented `M` as read, and the snapshot could be a commit ahead. A pointer queued for a stamp a materializer's commit reached before the store took it back waits for the take-back. An install leaves the map's rows out of the projection.
  - **Boot** (`attach_with_image`): the index is built at `C`, its intake part from the image's rows and its executed part from the executed rows through the image's frontier; `(C, M]` is lowered into the map and the index alone (`Lowered::memory_only`), and `(M, J]` as the replay always was. The records from the image must lead to the projection's stamp, or the attach refuses the projection. The boot line reports `recovery_replay_ms` and `recovery_rows`. A projection holding a protocol row is refused before anything is replayed into it.
  - **Not yet: at most two Syncs.** Since task-d121 a follower's recovery reads the counted stores of every durable Sync (`durable_counted` in `Follower::recover_with_syncs`), not only the two this point names. Dropping the others needs that checked first, so the map keeps every Sync, as the rows did: what grows with leader changes is now in memory and in each image, as it was on disk.

**3. Executed history: a buffer, then segments.**
- **What executed history is:** for each position, the execution record (command, revision, result digest), the payload, and this node's decided record (the dependency row moved at execution, node-private, with its epoch). Today they are `execution_v1`, `payload_v1` and `decided_v1`.
- **Who reads it, and how far back:**
  - a donor (task-d08's catch-up): from the asker's frontier;
  - a campaign's executed rows (task-d77): commands executed above the slowest reporting voter's frontier;
  - a divergence stop: around two positions;
  - boot: the current epoch's decided records, and the executed index's command list (point 7);
  - trim (task-d27, not run by `coordd`): below the floor.
  - Resolve no longer does: the retry window carries the request (point 4).
- **The buffer.** The lowering appends each executed position's three parts to an in-memory buffer as it lowers the executed row, published with the commit. An entry's execution record and payload never change, so a view reads the positions at or below its frontier under a short read lock. Its decided record can change, below.
- **A decided record can change after execution** (Codex on #258).
  - A later ballot's re-proposal or Sync can name a command this voter already executed. Its dependency update still reaches the decided record: `Assigner::after_execution` (`coord-storage/src/intake.rs`) writes it over the record at the command's position when it is of the same or a later configuration epoch, and deletes it in its own epoch.
  - **So the change goes to the recovery map,** under the position's decided key: an overlay over the buffer and the segments, versioned with the rest of the map. `after_execution` writes there in place of `decided_v1`, and a deletion is a tombstone.
  - **Every reader of a decided record reads the overlay first:** boot's decided records, a donor's page, a campaign's executed rows, and the fence.
  - **The image carries it** as part of the recovery map at `C`. A journal prefix retired below `C` therefore loses none of it.
  - **It is folded at the next boundary.** When the checkpoint thread writes a segment, it first writes again each earlier segment the overlay touches, with the overlay's versions in place. That is a new file under the same rule as a segment's first write (temporary name, sync, rename, directory sync). Once the rewrite is durable, the map drops those entries. Until then the overlay stays the first read.
  - **Its bound:** an executed command is named by a later protocol update only while a recovery's selection or a leader's re-proposal holds it. So the overlay holds at most a table's worth of entries for each leader change between two boundaries, about 0.2 MB each. A rewrite is a segment's write, about 4.5 MB, and happens only after a leader change that named executed commands.
- **Segments.** When the buffer passes a multiple of `FLOOR_INTERVAL` (4,096 positions), the checkpoint thread writes the 4,096 positions below it as one segment:
  - one file, written once: to a temporary name, synced, renamed, and its directory synced;
  - by position: a header (origin, first and last position, format), the entries, and a footer holding each command's 8-byte prefix and position (the executed index's part, point 7), the history digest through the last position, and a checksum;
  - the buffer drops a segment's positions once the segment is durable;
  - a segment is never changed in place: the decided overlay is folded into a new file (above).
  - So the buffer holds at most about two segments' worth: about 9 MB at 1.1 KB a position.
- **One storage write a segment** is the rule's batch taken to its limit: at the bar's load, a 4.5 MB sequential write every two seconds or so, off the loop, against today's three rows a command in the materializer's commits.
- **The history digest.** The lowering keeps a running digest over each executed position's replicated part: `blake3(previous ‖ position ‖ command ‖ admission ‖ revision ‖ result_digest)`, where `admission` is the payload's `PayloadRecordV1::admission_digest()`.
  - **Why the admission is named** (Codex on #260). The command identity covers only the retry key and the logical request (`CommandId::derive`, `coord-types/src/identity.rs`). The payload also binds what the admitting verifier attested and `ack_through`, and `admission_digest()` (`coord-consensus/src/rows.rs`) is what replicas compare for those. Two payloads under one identity can differ there without changing the revision or the result digest. With the admission in the chain, the digest covers the whole payload, as today's export of its bytes does.
  - It is node-local state, not a journal or wire field. task-d35's execution chain would replace it if built, provided it covers the admission too.
- **The common hash and the floor.** `payload_v1` and `execution_v1` leave the common hash. The shared image at a floor boundary carries the history digest through the boundary in their place. Segments end on the floor's boundaries, so the digest through a boundary is the segment's footer, or the buffer's when the segment isn't written yet. Two voters with different executed histories below a boundary still export different roots. The floor's export no longer reads history: today `export.rs` reads `payload_v1` and `execution_v1` up to the boundary, inline on the loop every 4,096 positions.
- **Not taken:**
  - **History from the journal by position**, as the batching rule first had it. A command's history is in up to three records at different positions (its intake, its decision, its execution), so the index would cost about 36 bytes a command. Retention would then follow the slowest voter's frontier, and boot reads every retained record at open (`open_existing` walks and verifies them all). The reach would still end somewhere, and the same question would return below it.
  - **One row a commit in the projection holding the commit's history.** It meets "one write a batch", but it is a second copy written on the hot path: about 0.3 pages a command on the materializer, against segments written off the loop.
  - **History in memory:** about 1.1 KB a command, without bound until task-d27.
- **Built** by the fourth code step, with less machinery than above (`coord-storage/src/history.rs`). The buffer and the overlay are one thing:
  - **The recovery map holds history too,** as three more tables by position, and lies over the segments. A row the map holds is the row, and one it doesn't hold is the segments'. A deletion is a tombstone in the map. So the buffer is the rows above the last segment, the overlay is the rows over an earlier one, and both are versioned, staged, published and dropped with the rest of the map.
  - **A row leaves the map only when a durable segment holds the same value.** It is compared then, not assumed: a record changed while its segment was being written stays, over the segment. The rows leave a few at each commit, so that no commit pays for a segment's 12,288.
  - **The next segment is due** when the map holds 4,096 positions (`limits.history_segment_positions`) or 8 MiB of rows above the last one. Rows that wait for a frame log's own, some 8,000 positions at most, count for neither. Segments therefore don't end on the floor's boundaries: the size bound keeps large payloads from growing the memory. When one is written, each earlier segment under rows of the map is written again, under its next generation, in the same job.
  - **On a thread of its own,** `history`, not the checkpoint thread, whose paced image can take many seconds. One job is out at a time. A failed one leaves its rows in the map and is tried again after a second. One that meets a damaged segment, which a later row has to be written into, would fail for good, so it stops the voter. Its writes are spread over three quarters of the time since the last job began, or done at 8 MiB/s if that is sooner: five voters on one disk cut their segments at the same positions, and at the disk's own speed the journals' syncs waited behind some 20 MB every second or two.
  - **The file** has one column a collection, each in blocks of 64 KiB with a digest a block, then the index of the blocks and its digest. A boot reads the execution records without the payloads. It holds no command prefixes and no history digest: boot reads the executed index from the execution column, as it did from `execution_v1`.
  - **Not bounded yet: the list of segments.** The image names them all in its manifest, which holds about 100,000 names: some 200 million commands that each write a key, over the two logs, if nothing is compacted. Segments of fewer positions fill it sooner, so a build that ships takes no less than 1,024. Past that no image is published, which is said each time. A voter runs out of memory before that today, at about 150 B in the command table for each command it ever executed. Both end with task-d27, which drops what is below the floor.
  - **The local image names every segment under its map, and holds them:** a segment written again stays on disk until no image that a crash could boot from names it. That is the published image, and any whose pointer may be in the journal. Before a pointer is journaled, each file its image names is looked for: the journal lets go of those rows after it.
  - **Boot opens the segments the image names, and refuses to go on without one,** as for a damaged image. A block is checked when it is read. Once the start has passed every check, it removes the files of the segments' directory that no open segment is: their rows are in the image or the journal above it. A start that is refused removes nothing. Over another journal than the node's, as with a disk that is not mounted, its own image's segments look like leftovers. All this is of one process at a time, so a lock file beside the directory, `history-<mark>.lock`, is held while a store is open. A copy of a node that names the same checkpoints is refused while the node runs. A backup removes and writes no file there, in case it is of a stopped node's copy: what its replay cuts stays in its memory. The replay above the image writes the segments that come due, so its memory is bounded as a running node's is. No file above the image is compared with what the replay rebuilds: it is written again.
  - **Proved with Verus** ([`history/layer.rs`](../../crates/coord-storage/src/history/layer.rs)): over any order of commits, writes begun, given up and taken, and rows let go of, the history reads as the one table its commits make, and a boot from an image reads what the node before it did. The proofs take on trust that a segment gives back the rows it was written with; the files' tests are of that.
  - **The event log is kept the same way** (`history/events.rs`), as a second such history of its own, in the same directory and with one job out at a time between the two. A read at an older revision, a watch that catches up and compaction read `events_v1`, and a current read never does; in the projection they were most of what each image copied, and grew with every write. All the rows of a revision are one row of the log, at the revision for its position.
    - **It begins somewhere.** Compaction deletes versions all over the oldest part and keeps the rest, which would write segments again without them. So every row before a point (a revision and an ordinal) is in the projection, and every one from it on is in the log. A compaction's batch moves the point past the rows it went through: those it keeps are written to the projection in the batch's transaction, and the log drops whole segments that end before the point.
    - **The projection says where:** after what compaction's cursor went through, and after the last event row it has. The cursor is in the transaction that wrote the kept rows, so whatever of it a crash leaves, the rows and the point agree, and no format records the point twice. An image names the log's segments from its own point on, which is never past the projection's (`C ≤ M`), and a boot takes the log on from the image's to the projection's. A shared image or a restore writes its event rows to the projection, and the log begins after them.
    - **What a read at an older revision costs.** The key index names each key's version, and a key nothing has written since is read from its current row. Only the others are read from the log, a block of 64 KiB (checked) for each unless they are neighbours.
    - **What the log lets go of in memory** is four revisions for each that comes, once a segment holds them. The next segment isn't written until the last one's rows are gone, so at the rate they come the log would grow with the run (it did, by some 300 B a write, in the first build).
    - **Proved with the rest:** the history from any position on reads as the one table its commits make, wherever before that position it was told to forget.
  - **Not built, a step of its own:** the history digest in the shared image, and the request beside each retained result (point 4). Until then the floor's export reads every row of `payload_v1` and `execution_v1` through the map, and a resolve reads the request there.

**4. The retry window in memory.**
- **What it holds:** each retained result (`RetryRecordV1`) and each client's floor and width, as `retry_v1` and `retry_floor_v1` do today. Each retained result also holds its command's request, the payload's logical request, moved there at execution (point 2).
- **Why the request.** A resolve authorizes a retained result against its request (`requested`, `bins/coordd/src/serve.rs`), which today reads `payload_v1` at the retry row's position. With the request beside the result, a resolve reads no history. A retained result can outlive any history a voter keeps, since an idle client keeps its last results until its session ends. A restored domain's resolves then work too.
- **Versioned for views,** as task-d105's key index is. Each entry keeps its versions by execution position. A view reads the newest at or below its frontier, and versions behind the oldest pinned view are dropped. The planning view's overlay (the group's own writes) is unchanged.
- **Its readers:** planning (`retry::admit`, `lookup`, `floor`, `retirement`), resolve (`resolve_retained`, `requested`), settlement from the record (`records_for`, `conflicts_for`), release-again (`voter.rs`), and the shared and local exports. Each reads memory instead of a redb get, which is proposal 1's gain, not counted here.
- **Its bound is task-d26's.** At most the width plus task-d104's `K` retained results a client, each up to the request and response limits. In steady state a client acknowledges each request, so it holds one or two. The bench's 120 clients hold about 240 results, about 0.3 MB. A domain of many clients that never acknowledge reaches the contract's bound, which is memory now, not disk, so task-d26's contract has to state it as memory.
- **It agrees with task-d104 (#207):** its batched retirement and its window that overwrites in place both still apply, to memory.
- **Built** by the third code step, in the recovery map of point 2, with one part moved to step 4:
  - **Where it lives:** `retry_v1` and `retry_floor_v1` are two more tables of the recovery map (`recovery_map.rs`), so the lowering keeps them out of the projection, the local image carries them as its rows, and boot rebuilds them from the image and `(C, J]`, all as point 2 does for the protocol rows. The store's format is 6.
  - **Versioned for views:** every snapshot the read gate hands out (`GatedReader::snapshot`) now pins the map as published at its stamp, so planning, resolve, settlement, release-again and both exports read the window at their view's stamp through the same `OrderedRead` calls. A version is the map's: a pointer a table, shared with the versions before and after it. The reference store keeps its rows, and its views read the projection.
  - **The shared image and the backup** carry the window as their rows of the two collections, as they carried the rows, so their formats do not change; `coordd backup` exports through the read gate, so it reads the window from the map.
  - **A restore** (task-59) writes the backup's window into the projection at the initial stamp, the one writer of those rows into a journaled store's projection. With no local image published, the attach takes them as the map at the initial stamp and replays the journal onto them; once an image is published, the image's map holds them, and the projection's copies are read by nothing.
  - **A view pins the map's version at its own stamp.** The read gate keeps the current version and the eight before it, so a snapshot pinned a few commits before the map is read still finds its own; it pins again only past that.
  - **Moved to step 4: the request beside each result.** While `payload_v1` stays in the projection, a resolve still reads the request there at the result's position. Moving it changes the common hash's `retry_v1` and every node's records at once, and only step 4, which takes `payload_v1` away, needs it. So step 4 carries it.

**5. `meta_v1` once a commit.**
- Today application batches put `kv_revision`, `retention_floor` and `lease_authority` as ordinary updates (`materialize.rs`): about one meta row a command in the audit. The stamp and the execution frontier are already written once a commit (`DurableMeta::write`).
- The lowering keeps the last put of each `meta_v1` key in a commit and writes it once. Nothing reads the values in between from the projection: the planning view's overlay holds the group's own, and the recovery cut lays the journal's updates over its snapshot as they are.
- It needs no format change, and it is its own small PR, first.
- **Built** by the first code step. `Lowered::keep` (`lowering.rs`) gives a `meta_v1` key the commit has already written the later value in its row's place, so the commit writes each key once. The key index still sees every update, as it is assigned and before the row is kept.

**6. The images, and what journal retention depends on.**
- **The local image at `C`** holds:
  - the projection's application collections at `C`, as today;
  - the recovery section: the recovery map at `C`;
  - the retry window at `C`;
  - its history boundary: the end of the last segment durable at the pin;
  - the history tail: every executed position above the boundary, through `C`'s execution position. That is at most about two segments' worth, when a segment's write is still in flight at the pin.
- **The pin.** `pin_local` takes the recovery map's version, the retry window's versions and the buffer's entries as published with the commit it pins, so all three are at the projection's snapshot's stamp.
- **A publication's order (Section 17.16.3, step 2, extended).** An image names only segments already durable, and carries every executed position above them. So once the image is durable, the pointer may be appended, as today. A segment that becomes durable after the pin is above the image's boundary, which is harmless (boot, step 4).
- **What journal retention depends on.** The prefix through `C` is retired once the pointer is durable, as today. Nothing else pins the journal:
  - the recovery map and the retry window are in the image at `C`;
  - executed history at or below `C` is in segments or the image's tail;
  - no reader of history reads the journal.

  So the journal's length stays bounded by the publication's cadence (65,536 records under `strict`; 65,536 records and 30 s under `replay`) and the tolerance of `J − C` (Section 17.16.3), as today.
- **Under `strict` the projection no longer recovers alone.** Its application rows are durable at every commit, as now. The recovery state is in the image at `C` and the journal above it. So under both profiles boot reads the image and replays `(C, J]` into memory.
- **The image is smaller.** Today `export_local` copies every collection, executed history included, at every publication. After step 4 it copies the application state, the recovery section, the retry window and at most about two segments of history. That saves checkpoint-thread work that grows with history; it isn't sized here.
- **Segments are reclaimed at the floor** (task-d27): a segment wholly below the forgetting floor goes whole. Until `coordd` runs task-d27, nothing reclaims them, as nothing trims executed rows today.

**7. What each reader reads, its cost and its bound.**

| Reader | Today | Under this step | Cost | Bound |
| --- | --- | --- | --- | --- |
| Boot (`read_protocol`, `restore_execution`, `restore_payloads`) | the epoch's protocol rows, all of `execution_v1`, the epoch's `decided_v1`, the pending payloads, `payload_v1` for executed records | the recovery map (image at `C`, then `(C, J]`); the executed index from the segments' footers and the buffer; the epoch's decided records from the segments and the buffer | the recovery replay below; the footers at about 16 bytes a command, against today's scan of `execution_v1` | the recovery replay by the publication's cadence; the footers by history, as today, until task-d27 |
| Catch-up served (`catch_up::page`, task-d08) | a range of `execution_v1`, then `payload_v1` and `decided_v1` by position | the buffer above the last segment; one segment's range below | one sequential read a page, against three point reads a command | what segments keep, as today's rows: everything until task-d27 |
| A campaign's report | the machine's ledger, no rows | unchanged | none | the table |
| A campaign's executed rows (task-d77, `catch_up::executed_rows`) | the index's executed part, then three rows | the index's executed part, then the buffer or a segment | a point read in a segment | as catch-up |
| Resolve (`retained_answer`, `requested`) | `retry_v1`, then `payload_v1` at its position | the retry window, with the request | a lookup in memory | task-d26's retained results |
| Settlement from the record (`records_for`, `conflicts_for`) and release-again | `retry_v1` | the retry window | a lookup in memory | the same |
| Planning (`retry::admit`, `retirement`) | `retry_v1`, `retry_floor_v1` through the planning view | the retry window at the view's frontier, with the group's overlay | a lookup in memory | the same |
| A divergence stop (`mismatch`, `executed_near`) | `execution_v1` around two positions | the buffer or a segment around them | once, at a stop | as catch-up |
| Trim and its fence (task-d27; no production caller) | `protocol_v1` and `decided_v1` surveyed; `execution_v1` by the index | segments below the floor go whole; the recovery map holds no executed command, so there are no protocol rows to plan | a file delete a segment | the floor |
| The floor's shared image | `payload_v1` and `execution_v1` to the boundary, inline on the loop | the history digest at the boundary, and the retry window | none for history | none |
| The local image | every collection | point 6 | O(application state + 2 segments) | the publication |

- **The decided overlay** (point 3) is read first by every reader above that reads a decided record.
- **The executed index** (Section 17.1, point 1: command prefix to position) stays in memory. It is rebuilt at open from the segments' footers and the buffer, instead of from a scan of `execution_v1`. A campaign's rows, a stop and the fence use it as today.
- **The intake part of the index** stays as it is: the recovery map keeps intake keys, so the store's own writes find a command's row through it.
- **`plan_trim`, `TrimFence::command`, `retire_updates` and `executed_order`** have no production caller today. They are rewritten against segments when task-d27 wires trim. Whether the fence's command lists outlive the segments' bodies is task-d27's to settle.

**Boot, step by step.**
1. The journal opens, walking its retained records, as today: at most `J − C`.
2. The projection opens. It is smaller: no protocol or history tables.
3. The baseline is read (`recovery_baseline`), and the image at `C` is loaded, as today. Its recovery section, retry window and history tail load into memory. Under `replay`, an invalid projection is reinstalled from the image's application part, as today.
4. The segments' footers are read for the executed index. A segment above the image's history boundary is checked against what the replay below rebuilds: equal, it is kept; torn or different, it is written again.
5. **The recovery replay:** `(C, J]` is lowered into the recovery map, the retry window and the buffer. `(M, J]` is lowered into the projection's application rows too, as today, where `M` is the projection's stamp. The records `(C, M]` are lowered into memory only, since their application rows are already in the projection.
6. `read_protocol` reads the recovery map, the buffer and the segments, and the voter starts.

**Its cost (inferred):** the recovery replay lowers into memory, a few µs a record. It is the tail since the last published image: about 65,536 records by default under either profile (strict's cadence was 4,096 until task-d51 raised it), inferred 0.2 to 0.4 s. 65,536 is when a publication is due, not a bound: under `replay` the 30 s minimum can hold the next past it, and a failed publication leaves the previous image in force until its retry, so `J − C` can be longer. The largest replay observed in the runner's strict faults runs at 65,536 was 0.66 s. Against that, the open no longer scans `protocol_v1` (task-d113's intake index: about 0.9 s at 10⁶ rows) or `execution_v1`. The boot line gains the phases: `recovery_section`, `recovery_replay` and `segments`. Acceptance reads them at 10⁵ and 10⁶ commands. The owner accepts "(reasonable) recovery time for maximum throughput"; this is a bounded addition, not one that grows with history.

**8. The crash matrix and fault runs it re-earns.**

**The crash cuts, each a test at every cut under `strict` and `replay`:**
- **Every operation of the journal and the projection,** task-j05's composed matrix (#212, not yet on the carry; the code steps wait for it). The recovered machine (`read_protocol` over the recovery map) and the retry window equal what a replay of the whole journal into an empty store gives. Today's checks of the protocol and executed rows become checks of the map, the window and the history.
- **Every step of a publication with its segment:**
  - a segment durable and the image not: the prior image and its history boundary hold, and the segment above the boundary is checked at boot (boot, step 4);
  - the image durable and its pointer not: the prior image holds, and the new files aren't selected;
  - the pointer durable and retirement not: the new image and the overlap replay without double effects;
  - **negative control:** an image that names a segment not yet durable, then a crash, is caught: the retired prefix holds history that neither a segment nor the image has.
- **Every step of a segment's write** (temporary file, sync, rename, directory sync): a crash leaves no segment or a whole one.
- **The decided overlay:**
  - a decided record changed after its segment is durable, then a crash before the fold: boot reads the change from the image's recovery map and `(C, J]`, not the segment's older version;
  - a crash at each step of the fold's rewrite: the old segment or the new one, and the overlay until the new one is durable;
  - **negative control:** a fold that drops the overlay's entries before the rewrite is durable, then a crash, is caught: boot reads the older decided record.
- **Syncs superseded:** a crash between binding a later Sync and dropping an earlier one keeps the two boot reads; a boot after many leader changes holds at most two.
- **A damaged segment:**
  - below the image's history boundary, its positions are in no journal, so the node quarantines, as for a damaged image (`coord-checkpoint/tests/local.rs`);
  - above it, boot writes it again from the replay.
- **The recovery replay stopped part way and restarted:** it writes only memory, so it starts again.
- **An uncertain commit, settled both ways:** the recovery map, the retry window and the buffer are left as the store has them (rule (d)).
- **A pipelined commit taken back by `settle`:** its staged changes go with it.
- **Under `strict`:** a projection at `M` with the recovery state from the image at `C` and `(C, J]`.

**The tests today that rest on the rows, each rewritten to the same claim:**
- `coord-storage`:
  - `journaled_real.rs`: the matrices at every projection write and sync, under `strict`, under `replay` with a cadence, and around a publication;
  - `replay_profile.rs`: lost working commits replayed, the cadence, a publication that syncs before it retires, a projection behind the baseline;
  - `journaled.rs`: the recovery cut behind materialization, replay restoring exact state, the seal recovered through the cut, a replaced node;
  - `composed.rs`: boot between the record and the projection, a promise recovered before materialization, a group's boot;
  - `pipelined.rs` and `appender.rs`: a boot with a commit or an append out;
  - `intake.rs`: boot rebuilding the same machine, the cut over a rewrite or a delete not yet materialized, a replay writing the same keys.
- `coord-checkpoint`: `cycle.rs` (a retired prefix recovered from the image and the suffix), `local.rs` (the image is the whole recovery state, a crash at each publication step, a damaged image, an installed image equal to the pinned state), `off_thread.rs` and `pointer_job.rs`.
- `coordd`: `cli.rs`'s restart, a restarted replica recovering what it owed, a baseline published and come back on, answers kept across a restart, a killed and restarted leader, a late restart catching up; `store.rs`'s reinstall cases; and `coord-daemon/tests/node.rs`'s resolve after a pipelined boot.
- **Unchanged:** `recovery.rs` (the reference store keeps its rows), and the simulators. `protocol_sim.rs` and `catch_up.rs` restart from a model of the durable rows, which stands for the logical state recovery gives back, not for the layout.

**The fault runs** (testing's, on the runner, after each step):
- a follower killed under load and restarted: its boot line, and catch-up served from the donors' buffers;
- a follower down longer than a segment and longer than a publication interval: catch-up served from segments;
- the leader killed: the campaign, and task-d77's executed rows from history;
- a kill during a publication, between the segment and the pointer;
- under `replay`, a lost projection reinstalled from the image;
- a retry after a kill, answered from the rebuilt retry window, and a resolve after a restore from backup.

**9. Sizes.** On the batching rule's terms (Sections 3 and 7): local µs a command over five voters, then ms an operation at 0.66 commands an operation, and the 7763 scaled at the materializers' 1.37.
- **Gross:** −185 µs a command at the materializers (the batching rule's Section 4.1, range −175 to −195).
- **What this design adds back (inferred):** the recovery map's updates, 2 to 4 µs a command a voter; the buffer and the digest, about 1; the retry window's versions, about 1; the segments' write, about 0.3 a command off the loop. That is 4 to 6 µs a voter, +20 to +30 µs five voters.
- **Net:** about −155 to −165 µs a command: **−0.10 to −0.11 ms an operation locally, −0.14 to −0.15 on the 7763.**
- **By code step,** split by each step's share of the rows that leave (the pair reads each):

| Step | Rows a command, follower | Gross µs | Added µs | Net, ms an operation locally |
| --- | ---: | ---: | ---: | ---: |
| 1. `meta_v1` once a commit | −0.9 | −10 (its leaf is copied anyway) | 0 | −0.007 |
| 2. Live protocol state in the recovery map | −4.4 | −69 | +10 to +20 | −0.032 to −0.039 |
| 3. The retry window | −3.5 | −55 | +5 | −0.033 |
| 4. Executed history in segments | −3.0 | −47 | +5 | −0.028 |

- **Not counted:** the retry and planning reads served from memory (proposal 1's), the image's smaller export, and the floor's export reading no history. None of them shows in a 25 s pair.

**10. The order of the code steps.** One PR each, each with its own pair (the counting build's bytes by table, and the materializer's µs a command at each voter) and its crash tests:
1. **`meta_v1` once a commit.** No format change. Built.
2. **Live protocol state in the recovery map,** with the image's recovery section and the recovery replay. Node-private only: no image shared, no common hash changed. It needs task-j05's composed matrix on the carry first. Built, except the bound of two Syncs (point 2).
3. **The retry window,** with the request beside each result. It changes the common hash's `retry_v1` and both images. It goes before step 4, so that step 4 owes resolve nothing. Built without the request beside each result, which moves to step 4 (point 4).
4. **Executed history in segments,** with the history digest in the floor's root.

**What it supersedes:** task-d103's proposal row (the row leaves with step 2), task-d104's retry rows (its rules apply to the window in memory), lever 6's part 2 (the retry window in memory), and, for the rows that leave, task-d113's keying by order. task-d113's intake keys and its index stay, in memory.

<a id="s17-18"></a>
### 17.18 A restart that reads what it keeps (task-d116's design step)

*Added by task-d116's design step.* Today a restarted voter reads every command it ever executed, with its decided record and its payload, builds them into the follower and then forgets nearly all of it in the same call (the plan's task-d116 entry has the readings: 26 µs and about 4.7 KiB a command at 297,637 commands). This section settles what the bounded read keeps, where the records it still needs come from now that task-d117's steps 2 and 3 are built and its step 4 is not, and how the result is checked against today's read.

**What the follower keeps after `restore_execution`.** A command restored as executed is retired at once, so no executed command keeps a record in the table. What is left of executed history is:
- **every identity,** in `history` and the execution ordinals (task-d27's to trim, Section 17.17 point 3);
- **the recent window:** the last `capacity` commands executed (`CommandTable::forgotten` is false for them), each with its ledger entry, payload, served payload, vote, adoption and binding (`sweep_history` keeps exactly these);
- **each key's latest command,** as the key's `last` and its path log's digest (`CommandTable::restore`), kept as a tombstone past the window (`retire`).

Everything else the boot reads today is read, built and dropped.

**1. The bounded read.** `read_protocol` returns:
- **the identities,** every executed command with its position, from `execution_v1`, in position order. `RecoveredProtocol::history` and `executed` become one list in position order. Today `history` holds the identities a trim left without a record, which are older than every surviving one; with the bounded read, the identities without a record are spread through history, so the split no longer says anything.
- **the records:** the commands not executed, from the recovery map (bounded by the table and its reserve, as today); the recent window's decided records, from `decided_v1` over the top `capacity` positions (one range read); and each key's tails' records, from the recovery map (point 2).
- **the payloads:** the pending ones, as today, and `payload_v1` over the same top `capacity` positions. A key's tail below the window comes without a payload, which is not a corrupt projection: the follower forgets it anyway, and restoring a payload for a forgotten command is what `restore_payloads` already refuses.

So the reads that grow with history are the identities' scan and their restore, about 40 bytes and one set insertion a command. Everything else is bounded by the table and the keys the domain has named.
- **As built (task-d116's second code PR).** `read_protocol_kept`, with `recover_follower` the one place a follower is built from either read.
  - **The window is the top `capacity` decided records of the epoch that `restore_execution` retires** (those with a payload, a decided nothing's marker included), read down from the top of `decided_v1`, not the top `capacity` positions. `CommandTable::retire` pushes only a command with a record into `recent`, so after the full read `recent` holds the last `capacity` records, which reach below the top `capacity` positions wherever one of those has no record (deleted, or decided in another epoch). A window by positions left such a command forgotten that the full read keeps.
  - **A tail inside the window** is read with the window, whole; only those below it are restricted and counted.
  - **The payloads** are the pending ones and the window's, checked as before; a tail below the window comes without one.
  - **When the view doesn't keep the tails** past its stale mark (the worker's store, with no map; a cut above a stale record not yet rebuilt), the read folds them from `decided_v1`, which reads every decided record as the full read does, until the next attach rebuilds them.

**2. Each key's tails in the recovery map.** Section 17.17 point 2 already places "each key's latest decided command" in the map. This is its rule.
- **What today's read computes.** `CommandTable::restore` takes, for each key, the members (the current epoch's records with a payload that name the key), drops every member some member depends on, and makes the largest remaining one the key's `last`. With every record in hand, the remaining ones are the key's tails. There can be more than one (task-d12's `anchor_all`: a new leader that can't tell which committed tail is last depends on all of them).
- **The same set, kept as the records move.** Dependencies are acyclic (an invariant: `recovery::entry_order`), and a command executes after every dependency it names. So at each execution the lowering can keep the tails exactly: when the record `R` of epoch `e` moves to `decided_v1` (`Assigner::move_decided`) and has a payload, for each key `k` it names, `tails(e, k) := tails(e, k) − deps(R) + {R}`. A record that leaves every key's tails goes from the map.
- **Why the boot then builds the same `last`.** The boot runs today's `restore` over the pending records, the window's records and the tails' records. A record below the window counts only for the keys whose tails name it. `restore` indexes a record under every key it names, so the read hands each such record with its keys from the tails table, and `restore` takes it as a member of those keys only. For each key, the members in hand are then the pending ones, the window's and the key's own tails.
  - **Every tail is in hand,** and no member depends on it, so `restore` keeps it.
  - **Every other member in hand is dropped,** as the full read drops it. A pending member or one in the window that isn't a tail is depended on by a later member, which executed after it or is pending, so that member is in the window or pending and in hand too.
  - So the members left are the key's tails, and the `last` is the same.
  - **Why the restriction is needed (review on #412).** Take A naming keys x and y, then B naming y and depending on A, then C naming y and depending on B, with A's identity above C's and a window of one. A is x's tail and C is y's, and B is in neither. If A counted for y too, nothing in hand would depend on it, since B is gone, and `restore` would keep both A and C for y and pick A's path digest. The full read picks C's. Alpha's commands name one conservative key (`leader.rs`), so this can't happen there yet, but the rule is written for commands that name several keys.
- **Two tables in the map,** as Section 17.17 point 2 asks for one copy a record however many keys name it:
  - `epoch ‖ key` to the tails' positions;
  - a position to its decided value (`decided_value`'s bytes), kept while some key's tails name it.
- **A later change to a decided record** (`Assigner::after_execution`):
  - **In its own epoch with the same dependencies:** the kept bytes are replaced, if the position is a tail. A decided record's dependencies are its decided value, so this is the expected case after a leader change.
  - **Into a later epoch, with other dependencies, or a delete:** the record enters or leaves a member set out of execution order, and the tails can't be kept from the move alone. The lowering marks the tails stale (one row in the map). This happens only around a membership change or a broken invariant, so the design doesn't make it cheap: the next attach rebuilds the two tables from `decided_v1` in position order, after its replay, and clears the mark. The boot line reports the rebuild.
  - **An image without the tables** (one an alpha build published) is read as stale, and the first attach on the new build rebuilds them from `decided_v1`, which that build kept. So a voter upgraded from alpha restarts on its own image and journal, with no wipe and no format raised.
- **This is not failure handling.** A rewrite into a later epoch is a normal protocol event after a membership change, and an image from the previous build is an upgrade. So the mark and the rebuild are part of the read path, not a repair. A storage failure on any of it (a corrupt table, a decided row the tails name and the projection lacks) stops the node, which restarts from the image and the journal, per the owner's rule (Luke, 2026-12-14).
- **As built (task-d116's first code PR).**
  - **No new collection.** The two tables are rows of the map's `protocol_v1` table in a region no protocol row reaches: the epoch `u64::MAX`, which no configuration reaches, under tags no protocol row has (`crates/coord-storage/src/tails.rs`). The local image carries them as it carries the map, every reader of protocol rows passes them by, and the registry, the image's format and the store's format don't change, so an alpha store and an alpha image open as they are.
  - **A tail's record row** holds how many keys' tails name it beside its decided value, so it goes with the last.
  - **The stale mark is in the projection's metadata** (`tails_stale_at`, the sequence of the last record the lowering could not follow), not in the map. The records between the local image and the projection's stamp are lowered into the map alone, over a projection already past them, so a decided row read there is not the one the record saw, and the mark their first lowering wrote is the one the projection holds. A record rebuilt from is read from the map, which is accurate there, so a rewrite of a tail is followed on both paths.
  - **The kept mark** is a row of the map naming the last stale record the tails were rebuilt past (zero for none). The attach rebuilds them when the map has no mark or the projection's stale record is past it. The mark is the journal's, not the attach's: every replica that lowered the same records holds the same one.
  - **A rollback, then this build again, rebuilds them (review on #417).** An older build carries the region's rows unchanged, the kept mark included, and lowers records past them without keeping the tails or writing a stale record. So the mark also names the map's stamp it covers, which each publication into the map moves, and every projection commit of this build writes `tails_through`, its stamp, to the projection's metadata. Before its replay the attach checks that the image's mark covers the image's stamp and that `tails_through` is the projection's stamp; either short, it rebuilds the tails after the replay whatever the stale record says. A short `tails_through` is a gap the projection must keep after this build commits past it, or an attach from the same older image would take its tails again (round 2): the first commit over the gap writes the projection's stamp before it as a stale record, in the transaction that moves `tails_through`, and the rebuild keeps the tails past it.
  - **Every delete of a decided record marks them stale,** a tail's or not: with a record gone, what it depended on may be a tail again, as the full read finds it (the second of a chain of four deleted leaves the first and the fourth).
- **Its cost (inferred).** The lowering already reads the record's bytes at the move; it now decodes the record's keys and dependencies, and makes about one map update a key the command names, as Section 17.17 point 2 counted. About 0.5 to 1 µs a command a voter on the materializer. The pair reads it.
- **Its size.** Section 17.17 point 2's: about 200 bytes a key the domain has named, plus a position a tail.
- **With task-d117 step 4.** Step 4 takes `decided_v1` out of the projection. These tables are already where it wants a key's latest record, so step 4 keeps them, reads the window's records from the buffer or the last segment, and rebuilds a stale mark from the segments and the overlay.

**3. No copies.** `voter()` moves the records and payloads into `Follower::recover_with_syncs` instead of cloning them, and `restore_payloads` takes the payloads the follower already holds instead of a second copy. `restore_execution` restores the identities in one pass in position order.

**4. The boot line.** `voter_ms` splits into `protocol_read_ms`, `follower_ms` (from `recover_with_syncs` through `restore_payloads`) and the rest, each with the resident set at its end, and the allocator's in-use bytes beside it, so a resident set the allocator holds after a free is told from one still in use. The `recovered` line gains `tails` and, after a rebuild, `tails_rebuilt`.

**5. The checks.**
- **The same follower.** A test builds a follower from the bounded read and from today's full read over one store, and asserts the same table (records, keys' `last` and path digests, executed set, window), ledger, bindings, payloads and next executable command. The store holds executed commands inside and beyond the window, a key whose latest command executed long ago, a key with two tails (`anchor_all`), the three commands of the restriction's example above, a command decided as nothing, pending records and a Sync row.
  - **What the read hands over, checked on its own.** Before `restore`, the test asserts that the read handed exactly the pending records, the window's records and the fold's tails (the fold of the next check), with each tail's keys, and how many records that is. Following the same follower is not enough: a read of every record also builds it (review on #412).
  - **Negative controls.** Leaving out one tail below the window changes a key's `last`, and the follower comparison fails. Keeping each executed record in the tails (`tails := tails + {R}`) hands over too many records, and the first assertion fails. Indexing a tail under every key it names fails on the restriction's example.
- **The tails against a full read in the sweep.** Under debug assertions, the protocol simulator compares the map's tails with a fold of every decided record at each restart, at 1,000 seeds over the sweep's settings with restarts on.
- **A stale mark rebuilds:** a rewrite into a later epoch, and a delete, each followed by a restart, give the same follower as the full read, and the next image carries the rebuilt tables.
- **The crash matrices of task-d117 step 2** (`journaled_real.rs`, `intake.rs`) with the tables in the map: the recovered tails equal those of a replay of the whole journal.
- **Time and memory** as the plan's acceptance states them, at 20,000, 132,500 and 300,000 commands. Expected: under 2 µs a further command, about the identities' scan and restore; if it misses, the boot line says which phase, and the identities' share is task-d117 step 4's footers and task-d27's trim.

**Not taken:**
- **A key's latest by the highest position alone.** Simpler to keep, but it differs from today's read wherever a key has two tails, and today's read is the one the protocol's restarts were tested on.
- **Folding every decided record at boot, keeping only the tails.** It needs no map tables, and its memory is bounded, but its time still grows with history: it is the decode of every record, about a third of today's `read_protocol`.
- **The tails written by the machine as rows.** The table knows each key's `last` on the loop, but writing it adds journal bytes a key a command, which is what task-d117 took out.

<a id="s18"></a>
## 18. Deterministic core and production execution

<a id="s18-1"></a>
### 18.1 Explicit events and capabilities

The same step(Event)→Effects runs in production and simulation. Events carry generation/provenance: authenticated peer messages, admitted requests, views, journal durability, materialization/checkpoint completion, errors, timers and connection close. A decoded frame cannot be cast into an authenticated event.

```rust
// Contract sketch: domain types are defined by implementation tasks.
struct BarrierId { node_generation: u64, boot_id: [u8; 16], sequence: u64 }
struct ApplyBase { configuration: u64, execution_position: u64 }
struct EffectContext {
    domain: DomainId,
    replica_incarnation: ReplicaIncarnation,
    boot_id: [u8; 16],
    configuration: u64,
    ballot: Ballot,
    required_journal_seq: LocalJournalSeq,
}
enum Effect {
    Persist(PersistBatch),
    ReadView(ReadViewRequest),
    SendWhenDurable { context: EffectContext, requires: Vec<BarrierId>,
                      to: PeerId, frame: PeerFrame },
    ArmTimer { id: TimerId, after_ticks: u64 },
    CancelTimer { id: TimerId },
    Established(EstablishedResult),
}
```

EstablishedResult constructor stays inside learning validation, binding command/epoch/ballot, closed predecessors and digest. Auth receipts/membership proof wrappers have similar private boundaries. Rust types help but do not prove predicates. `spec/swiftpaxos-mapping.md` maps guards, learning paths, recovery cases and each message's durable records; no simplified equal-deps majority or highest-term replay. Preserve all potentially chosen state.

<a id="s18-2"></a>
### 18.2 Scheduling and failures

One serial domain actor owns protocol/application coordination. Network tasks decode/enqueue owned inputs, never mutate its state. Bounded journal/materializer/verifier/read pools complete asynchronously. Simulation reproduces actor/effect/lifecycle boundaries, not every Tokio instruction.

Prioritize recovery/fencing, progress, admitted commands, watches, then bulk/GC with quotas for eventual low-priority progress. Bound turn work; graph closure/results continue via scheduled chunks. Arrival timestamps are diagnostics, not order. Reserve count/bytes for safety work; accepted work is not evictable because of an arbitrary memory cap. Invariants cause supervised fail-stop, not continued voting from partial mutation.

Timers have logical generations and obsolete events are ignored. ClockSnapshot injects monotonic ticks, wall-time bounds and health. No ambient Instant/SystemTime, RNG, DNS/filesystem in core. Production entropy and test seeds use separate composition/binary graphs, not an insecure config boolean. Same-boot election fences vote-producing callbacks under Section 4.8.

<a id="s18-3"></a>
### 18.3 Reference before optimization

Start with source-complete protocol, conservative domain conflicts, durable promises, ordered reads and finalized state. Add fast learning/speculation with the same evidence structures. Fast success is a measured protocol result, not disabled checking.

No HashMap iteration dependence, usize wire values, host endian, floating time comparison or native engine/runtime handles in core. Revisions use checked unsigned counters capped at i64::MAX for Kine. Overflow stops; IDs/sequences do not wrap or recycle.

<a id="s19"></a>
## 19. Native transport and Kine implementation detail

<a id="s19-1"></a>
### 19.1 Schema ownership

Maintain `spec/wire-v1.md` and binary fixtures. Fixed header is eight bytes; length excludes itself and includes kind/version. Reject invalid class length, incomplete stream, trailing bytes and unsupported mandatory kind before dispatch. Multiple frames per stream are allowed only where specified.

Reserve separate kind ranges for negotiation, API, watches, protocol evidence, configuration/observer replication and snapshots. DTOs do not derive from evolving internal state structs. Keep wire negotiation, canonical logical commands and durable formats distinct. Bound deserialization depth/items/bytes/conversions/cumulative allocations. Hash normalized logical operations, not framing/compression/bearer/auth handles. [I8]

Rust↔Go valid/invalid fixtures include all operations/evidence, signed boundaries, opaque/empty data, overflowing varints, every-byte truncation, duplicate/unknown forms and maximum nested collections. No reflection-based Serde emulator or mandatory cgo.

<a id="s19-2"></a>
### 19.2 Connection scheduling

Use Quinn normal UDP/offload support and explicit CUBIC. Alternative supported congestion control is benchmark-only until reviewed. No HTTP/3, authoritative DATAGRAM or application early data. Validated handshake precedes application. [I5]

Peer pairs have a bounded role-specific set of control/consensus, unary, watch and bulk connections; Kine/collectors reuse warm authorized channels. First-frame handshake binds role/origin; short evidence uses independent reliable streams, not semantic stream order. Destination budgets prevent unfair multiplied windows. Bound opens/queued bytes and measure credit wait separately. Successful sends are transport-only; ambiguous cancellation preserves request identity.

<a id="s19-3"></a>
### 19.3 Limits

These starting limits are not capacity claims. Replicated semantic limits and local scheduling/cache budgets differ; lower local budgets backpressure but cannot change a chosen result.

| Limit | Initial target |
|---|---|
| Key/value | 8 KiB / 1 MiB |
| Logical request | 2 MiB including comparisons/operations |
| Txn work | 128 total comparisons and branch operations, also byte bound |
| Response/complete watch revision | 8 MiB encoded; precheck worst-case lease/transaction events |
| Lease attachments | ≤128 and deletion/event bytes, rechecked on value growth |
| Snapshot chunk | ≤1 MiB uncompressed plus bounded metadata |
| Control | Message-class bound; recovery segmented with verified total assembly |
| redb cache | 256 MiB initial per active allocation, subject to node aggregate cap |
| Ready journal batch | 256 records/1 MiB target, no idle wait; separate hard-bounded larger record path |
| Recovery/control | Reserved count+bytes independent of ordinary admission |

Chunks/pages bind transfer ID, number, total bounds and digest; huge advertised totals cannot force unlimited graph allocation or partial activation. Local config rejects unknown fields and must support active semantic maximums before serving.

<a id="s19-4"></a>
### 19.4 Persistent-session security

Warm authentication bindings retain expiry/role/domain/key generation and ordered permissions; reauthentication cannot rewrite the stable invocation. End expired/disabled connections and keep TLS proof plus current membership separate. Reserved control processing cannot bypass malformed-input bounds. Redact tokens, keys, auth handles and user data in traces/errors. Native SDK and trusted Go collector have different authority despite sharing codecs.

<a id="s19-5"></a>
### 19.5 Kine implementation package and mapping

Use `adapters/kine` with wire/client/backend separation, one frozen interface revision and compatibility fixtures. Section 6.6 records the reference; Section 6.8.4 governs selecting production pin and cancellable progress plumbing. Do not use newer EventBatch with old WaitForSyncTo code as though one interface.

CRUD/CAS and private TTL each take one logical native operation returning needed revision/metadata. CurrentRevision is authoritative; Count/pagination/filter semantics match the actual server bridge. Watch preserves progress, compaction and cancellation through replay/live and observer source changes. No SQL/TTL wrapper around the native backend.

The Go credential provider reacquires WIF, caches with expiry/single-flight and handles token-file replacement. Scoped collector admission, direct fan-out, exact Rust/Go evidence parity, epoch refresh and stable retries are explicit work, not automatic consequences of Backend. A frontend-proxy composition can be an early integration fixture but is not a required extra production WAN hop. Real API-server testing certifies the selected combination, not every Kubernetes/etcd deployment.

<a id="s20"></a>
## 20. Authentication and identity implementation

<a id="s20-1"></a>
### 20.1 Two distinct authentication roles

`coord-authd` is an upstream OIDC relying party and narrow service authorization server. openidconnect handles discovery/exchange/signature/claims; bounded Axum handlers implement service codes, device/refresh and RFC8693. The client library is not the server. [I10, I12]

Use PKCE S256, unpredictable state/nonce, exact redirect/issuer/client binding. The selected crate does not implement azp: application checks exact expected client when present and applicable multi-audience policy. Test issuer mix-up, missing/wrong azp, state/nonce replay and code substitution. Principal is verified issuer/subject, never email. [S6-S9, I10]

Use shared reqwest with redirects and implicit environment proxies disabled unless configured, bounded time/body and allowed endpoints. Unverified tokens select only configured issuer/key namespaces. Pending OIDC login may be bounded broker-local state with restart forcing login again, not falsely durable failover state. [I11]

<a id="s20-2"></a>
### 20.2 WIF and service signing

Use separate JWT verifier types and explicit algorithms. Start ES256 service tokens, issuer-specific RS256/ES256 WIF where applicable. Check subject/issuer/audience/claims/expiry/nbf and configured iat/max-age. No symmetric/asymmetric substitution or OIDC verifier reused as generic audience check. [S5, S10, S11, I13]

Clock/health checks outside core produce bounded canonical admission receipts; raw JWT never persists. Ordered receipt consumption/session creation rechecks current policy; verifier workers grant no permission. Bound JWKS issuer/key count/TTL, single-flight and unknown-kid refresh; outages never permit indefinite stale or allow-all. TokenReview versus offline mode is an explicit dependency.

Service lifetime respects rule/assertion ceiling. Keys have purpose/kid/activation/retirement; publish before issuing and bound overlap. Private material stays in protected signer storage, not replication. Workload refresh reacquires external identity.

<a id="s20-3"></a>
### 20.3 Single-use grants and CLI secrets

Store hashes/commitments of browser/device codes and refresh families in auth_grant_v1. Generate entropy outside consensus, then order commitments. Verify PKCE/registration and atomically consume/create session or advance refresh generation. No raw codes, upstream tokens or private keys in logs.

Rotate on every accepted refresh; retired-secret reuse revokes the family. First implementation chooses fail-closed fresh interactive login when a rotated-secret response is lost rather than inventing transparent recovery without sealed response/idempotent reissue design. Concurrent CLI processes serialize shared secret use.

Use keyring-core with Apple store on macOS and zbus Secret Service on supported Linux desktops. Unsandboxed Apple CLI explicitly enables `keychain`. No secure store means memory-only interactive token or WIF for headless automation, not plaintext refresh config. Wrappers/zeroization reduce exposure, not compromised-process access. [I15, I16]

<a id="s20-4"></a>
### 20.4 Independent node issuer and certificate binding

Reference issuer has protected mounted PKCS#8 CA key, restrictive permissions, encrypted storage and narrow signer port, deployable before quorum. WIF does not remove root secrets. A KMS/HSM signer can substitute without membership changes but is not a missing v1 dependency.

Use rcgen to verify CSR proof-of-possession. Independently check configured CA/key match and CA/key-usage constraints at startup; signing alone does not validate those. Build SAN/subject/EKU/constraints from verified role policy, never blindly copy CSR extensions. The certificate's cluster, domain and role are the rule's, never the request's: a request only chooses among its workload's rules, by role and domain, and must name the domain when those rules reach more than one. Reject CA requests, bad algorithms/critical extensions, overlong lifetime and unauthorized names. x509-parser extracts; rustls validates paths/handshake. [I6, I14]

Bind cluster/domain/node/generation/role SANs plus normal endpoint DNS. A certificate reaches only the domain it names: a cluster's domains share its issuer, so the binder takes the domain from the certificate and refuses a `Hello` naming another. A leaf that names several domains (Section 3.4, not yet built) reaches those and no other, and each only while that domain's own records admit the peer. Current committed key/incarnation authorizes votes, not merely certificate validity. A non-voter peer role does not bind to a committed voter's node, at any generation, until a prepared transition names that incarnation (a successor staged as a learner, task-d39); the transport keys a link by replica only for a connection bound as a voter, and the role travels in each frame's provenance, so the rule holds at three places rather than one. That refusal has its own reason and a count on the accepting node, since no issuer following its policy signs such a certificate, and `inspect` names it on the node that holds it, which refuses to start. Keep normal rustls validation; no permissive URI workaround. Same-key/generation renewal is not membership; voting-key/generation replacement is a committed lifecycle transition. Expiry affects warm sessions. Cloned identity cannot count twice and requires orchestration/storage fencing.

One rule classifies a presented credential against committed membership: the committed generation presenting the committed key is a renewal and binds; a new key at the committed generation, a generation nothing committed, a generation the configuration has moved past, and a node that is not a voter of this epoch do not. A refused peer learns only that it was refused; the distinctions are reported on the node itself, where a replacement is actually performed, and must be readable precisely when the node cannot serve.

An authorized replacement preserves the node's durable state. The store manifest's incarnation stamp advances under the root lock, and only forwards: a root stamped past the presented generation is the cloned- or restored-disk case and stays refused. Nothing writes to the projection database to record the advance, because that would commit whatever the previous run left uncommitted and push the materialized frontier past the journal's durable head; the in-database identity record therefore keeps the generation the database was created under and may lag the manifest, never lead it. The journal stream is carried forward with the manifest (Section 17.3.1).

<a id="s20-5"></a>
### 20.5 Production security gate

Non-test listeners require TLS, explicit cluster identity, replicated permission checks, bounded decode and redacted audit/error handling. Test compositions/keys are separately linked; no production insecure switch or feature unification leak.

Tests cover selected-branch/range permission, revoked retry retrieval, indirect lease attachment, strict watch barriers, policy change after external verification, warm credential expiry, role misuse, source reconnect with stale grants and snapshot access. Key rotation, revocation and node replacement are different transitions with distinct histories.

<a id="s21"></a>
## 21. Test harness, models and qualification

<a id="s21-1"></a>
### 21.1 Scheduler and reproducible artifacts

Use ordered discrete events keyed `(virtual_tick,insertion_sequence)` with the production actor/planner. Control network/storage/clock/issuer/process ports. Seeded ChaCha12Rng has named substreams, pinned generator/version and serialized schedule so unrelated generators do not perturb faults. [I19]

Replay bundle includes scenario/build/source/lock/schema identity, seeds/substreams, domain/genesis, admitted external receipts, event trace and necessary initial disk images, no real secrets. Reject incompatible replay rather than claim seed portability across versions. Independent complete-domain oracle checks real-time histories, immutable established results, durable outcomes, complete revisions, lease and membership order separately from performance.

<a id="s21-2"></a>
### 21.2 Fidelity levels

**A: logical faults.** Same common code behind model journal/state and message transport explores schedules. It tests protocol/application/authorization, not actual engine bytes or congestion.

**B: physical engines.** Real redb runs over StorageBackend len/read/set_len/write/sync_data with distinct volatile/durable images. Control failed/short/torn writes, unsynced reorder, disk full, sync errors and crash points; sync error may persist any permitted subset. Use deterministic cooperative worker or recorded I/O replay, not claim async mocking intercepts internals. Freeze/reject pre-crash handles so destructor cannot flush; discard caches and reopen durable image. Separate real-process kill and directory/rename/sync tests. Corrupt durable prefix is quarantine, not ordinary power loss. [I4]

For Fjall qualify actual journal/flush/compaction/reopen and report controlled/uncontrolled schedules. Model/temp filesystem does not equal byte-level determinism. No requirement to promote Fjall to production or perfectly reproduce internals merely for honestly scoped experiments. Journal and composed tests in Section 21.4 remain additional.

**C: packets.** Drive resolved quinn-proto with virtual datagrams/Instant mapping and shared framing/session state. Endpoint RNG seed controls protocol randomness, not all TLS key/ID/time sources. Inject separately linked crypto/identity test adapters, including rustls TimeProvider where applicable; production crypto never changes by configuration. Real Quinn/rustls/quic-go interoperability is independent. [I5, I6]

Packet tests include burst/reorder/MTU/corruption protection, congestion/credit, stalled watches and snapshots; compare logical visible outcomes under equivalent failures. Tokio paused time and Loom remain local aids, not the distributed simulator.

<a id="s21-3"></a>
### 21.3 Model/property/fuzz/interop work

TLC models cover full learning, persistence/recovery, floor activation and sealed handoff with tractable 3/5-voter populations and client/observer subsets. Record exact checked invariants, input scope and counterexamples. Finite checking supports, not replaces, refinement/proof.

Use proptest for canonical IDs/keys, histories and loss/retry transformations; Loom for completion gates/channels/watch registration/shutdown; fuzz frames/JWK/CSR/storage import with allocation budgets. Insecure test verifier success is not auth qualification.

Proposed future task entry points include check-contracts, sim/replay, store-conformance, per-engine crash matrix, fresh store-differential/store-bench/store-compare, wire-interop, model recovery, kube-storage-conformance and bench-wan. They belong to implementation tasks, not local document-authoring scripts. Every applicable permanent regression and bounded seed set runs in code/contract CI under Section 12.4.1; longer schedules cover outages/storage pressure. No retry-until-green or unexplained flaky suppression; minimize/fix the harness or save the counterexample.

<a id="s21-4"></a>
### 21.4 Journal and composed fault evidence

Add shared journal models for durable/volatile/indeterminate outcomes, missing callbacks, checkpoint publication and per-domain scheduling. Use the selected raft-engine filesystem port plus actual redb faults, auditing operations and background threads outside controllable boundaries; the port alone is not deterministic execution. [R8]

Inject death around append/sync, projection transactions, checkpoint file/rename/directory sync, pointer publication, compaction, purge and source switch. Preserve independent subprocess-kill and history checks. Production and simulator share transitions/materialization, while physical qualification names platform and uncontrolled schedules.

<a id="s21-5"></a>
### 21.5 Cross-component matrix

| Area | Required schedules |
|---|---|
| Collector/config | Stale client across seal, mixed epoch/ballot, duplicate connections, wrong incarnation, forged/rollback hints, late valid old outcome |
| Partial client death | Missing payload after fan-out, no client return, stable retry through successor |
| Observer | Long outage/compacted history, behind/conflicting source, replay/live race, capability mismatch, filtered no-match watch |
| Progress | Queued events versus markers, partial revision, non-KV policy change, watches with different lag |
| Reads | Post-invocation fence, equal KV but stale execution, compaction during wait, denied/revoked/scope mismatch |
| Membership | Competing successor, coordinator crash each state, removed disk return, partial new install, 3↔5 resizing |
| Storage | Cross-group batch, callback reorder, sync panic, disk full, torn unacknowledged tail, corrupt prefix, checkpoint/trim crash |
| Isolation | Hot tenant, stalled consumer, relay storm, snapshot flood, rewrite and lagging projection while other domains proceed |
| Regional loss (five voters, 2-2-1) | Lose a two-voter region that contains a member of the fixed C2 fast set while the leader survives: use the surviving slow majority without a fast-path timeout, measure degraded latency and backlog, and explicitly report zero additional voter-failure margin. Separately lose the leader region and require recovery before progress; a later valid ballot may restore a fast set. A further survivor failure must not produce successful new writes. |
| Identity | Observer attempts vote, policy during replay, stale reconnect grants, issuer/credential outage |

Increase population/load in simulation and real integration beyond small finite models. Configuration/certificate checks are not substitutes for quorum/source predicates.

<a id="s21-6"></a>
### 21.6 Upstream-issue regressions

| Schedule | Required property |
|---|---|
| Pause command initialization, admit conflicting command | No half-initialized dependency is visible |
| Leader evidence before dependency readiness | No premature accept/commit/finalized execution |
| Old vote queued across recovery | Required vote state survives physical send reordering |
| Journal durable, projection held behind | Summary uses authoritative cut |
| Old-ballot I/O completes in same-boot recovery | No newly unauthorized obsolete vote |
| Permuted recovery reports with legitimate phase differences | Source-correct selection and canonical stable result |
| Crash after Sync or during seal | No incompatible same-ballot publication/lost outcome |
| Old completion after Kine refresh | Valid historical result, no mixed quorum or duplicate mutation |
| Observer source change after acknowledged write/voter loss | Same outcome/revision/event history |

Run actual transition/effect code, source-mapped models and trace validation; deliberately remove guards to prove the oracle detects errors. These are required tests, not reports that upstream traces or TupleSky verification already passed. [X1-X3]

<a id="s22"></a>
## 22. Startup, deployment and performance operations

<a id="s22-1"></a>
### 22.1 Configuration and lifecycle

Use strict typed TOML with unknown-field rejection; local capability must cover active semantic limits. This is illustrative input to implement, not a currently supported configuration:

```toml
config_version = 2
role = "voter-frontend-observer"
cluster_manifest = "/etc/coord/genesis.json"
genesis_admin_key = "/etc/coord/genesis-admin.pem"
domain = "control-plane-a"
state_directory = "/var/lib/coord/control-plane-a"

[listen]
api_quic = "[::]:7443"
peer_quic = "[::]:7444"
admin_http = "127.0.0.1:7446"

[voting_policy]
default_voters = 3
max_voters = 5
stable_voter_counts = [3, 5]

[journal]
engine = "raft-engine"
root = "/var/lib/coord/journal"
shards = 1
profile = "journaled-strict-v1"
max_ready_batch_records = 64
max_ready_batch_bytes = 262144
wait_to_fill_idle_batch = false

[state]
engine = "redb"
read_workers = 2
writer_queue_bytes = 16777216

[state.redb]
cache_bytes = 268435456

[observers]
# No hard observer-count limit in consensus.
max_live_subscriptions_per_process = 4096
max_buffer_bytes_per_subscription = 1048576
catchup_bytes_per_second = 16777216
source_fanout_limit = 32

[membership]
max_concurrent_handoffs_per_domain = 1
placement_mode = "operator-approved"

[kine]
watch_source = "regional-observer-with-fallback"
current_read_path = "authoritative"
config_refresh = "push-hints-bootstrap"

[transport]
congestion = "cubic"
application_0rtt = false
bulk_bytes_per_second = 16777216

[identity]
issuer_config = "/etc/coord/node-issuer.toml"
workload_token_file = "/run/identity/coord-node.jwt"
trust_bundle = "/etc/coord/trust.pem"
node_certificate = "/etc/coord/node.pem"
node_key = "/run/identity/node.key"
# Presented when this process acts as this domain's collector toward
# another voter. Required where the process serves clients and has other
# voters to submit to; absent for a process that is only one principal.
collector_certificate = "/etc/coord/collector.pem"
collector_key = "/run/identity/collector.key"
```

Examples are starting measurements, not capacity promises/firewall defaults. Root/profile/format must match manifests. A valid record beyond ready-batch target uses a bounded large-record path; a request beyond hard limits rejects before responsibility. Observer quotas are not protocol-count caps. Discovery/health is not authority.

Issuer/broker HTTPS has separate keys/trust; development HTTP is loopback test-only. Startup: Boot→StorageValidated→IdentityValidated→MembershipChecked→ProtocolRecovered→Serving. Learners cannot vote before durable activation. Readiness distinguishes process, local view, credentials and fresh-quorum ability; cached leader is insufficient.

Role readiness reports the planes separately: the peers this node has reached and the voters its own collector can submit to are different links to different listeners, and a node that has one and not the other is not ready to carry a request. Dialling is best effort and never a precondition for serving; an unreachable voter contributes nothing and changes no quorum rule.

Orderly shutdown stops admission, drains bounded durable work, stops usable output and closes channels. Crash reconstructs selected checkpoint+journal, validates frontiers/obligations and performs recovery before service. Unavailable/corrupt/mismatched storage quarantines instead of creating or rolling back. Role readiness and budgets remain separate even when colocated.

<a id="s22-2"></a>
### 22.2 Deployment and secrets

Qualify Linux x86_64/aarch64 servers first and supported Linux/macOS CLI credential stores. Cross-compilation alone is not deployment certification. Test journal/checkpoint and redb profile, AWS-LC/TLS, UDP/offload and filesystem sync on each target. Fjall reports its own experimental platforms, not production support.

Dedicated unprivileged accounts, private encrypted writable storage, bounded resources and controlled/redacted dumps are required. Metrics/admin remain loopback or independently authenticated. Native, peer and issuer admin have distinct principals/firewall rules.

Backups include logical state plus required recovery/configuration metadata. Restore normally creates a new identity and explicit external fencing change before protected resources reconnect. Never restore stale voting state into an active cluster silently.

<a id="s22-3"></a>
### 22.3 Metrics and comparisons

Instrument admission/verification, client transit, fan-out, dependency closure, durable journal, projection, evidence learning, stream credits, watches, checkpoint/rewrite and bulk interference separately. Record path rates/fencing/recovery stalls with low-cardinality metrics; no keys/tokens/unbounded IDs. [I17]

Measure scheduled arrivals to avoid coordinated omission, achieved load/errors/samples and tails. Match durability/CPU/payload/placement/faults. Strict journal+redb two-phase is initial primary; any replay or weaker sensitivity profile is separate, with maintenance/recovery included. Isolated codec/TLS/syscall/storage microbenchmarks cannot become nondurable production headlines.

task-s04 is early local storage evaluation; later WAN/Kine harnesses reuse fresh independent fixtures. No migration/mixed-engine qualification is needed for experiment. Report whole-operation queue and commit-return, not only sync, and retain missing metrics as unavailable.

<a id="s23"></a>
## 23. Implementation gates and review plan

The [task plan](tuplesky-prs-plan.md) partitions delivery with direct prerequisites, bounded scope and explicit acceptance; task IDs are backlog labels, not existing GitHub PR numbers. Independent work may run concurrently, but cannot land before prerequisites. Existing IDs remain stable; task-s05 through task-s08 are retired, not reused.

| Gate | Evidence and allowed exposure |
|---|---|
| G0 | Locked builds/contracts/fixtures, independent oracle, source/secret checks; no service |
| G1 | Strict reference state semantics, atomic views/MVCC/retries/leases and real redb faults; isolated test harness |
| G2 | Source-exact fixed-member learning/recovery/durable publication; bounded test composition |
| G3 | TLS/WIF/permissions/node identities, browser/device and bounded transport; explicitly limited authenticated preview |
| G4 | Pinned Kine/API-server, Rust/Go, TTL/watch/progress/reconnect; tested profile, not blanket etcd compatibility |
| G5 | Quorum-safe forgetting with absent voter, permanent replacement and interrupted handoff, backup/restore/fencing; production-review candidate |
| G6 | Mixed fault/platform/security/supply-chain and matched WAN evidence, including the combined extension gates below; reviewed release |

No performance shortcut/operator flag can bypass a correctness gate. Production cannot require every original voter to return forever or tolerate unbounded recovery state. Protocol refinements, floor activation, handoff and storage composition remain explicit proof/model/test work.

<a id="s23-1"></a>
### 23.1 Integrated journal/observer/membership gates

| Capability | Additional requirement |
|---|---|
| Protocol/storage preview | Journal-before-vote, replay/cut and source predicates, collector parity; no insecure public exposure |
| Observer/Kine preview | Frozen adapter, complete replay/progress/cancel, scoped roles and failover |
| Operational replacement | Quorum-safe semantic floors, sealed handoff, epoch-aware clients, promotion discipline and local journal checkpoints |
| Strict production | Actual engine panic/crash/platform matrix, bounded shared resources and mixed histories |
| Replay profile | task-j06, reconstruction/visibility proofs and full composed matrix with measured benefit; otherwise absent/disabled |
| Observer current reads | ReadFence-specific temporal/permission/snapshot tests; otherwise authoritative full-read path |

task-66 additionally requires task-q01. Journal/observer/client-aware membership tasks extend reference increments without circular prerequisites. task-s03, task-s04 stay isolated experiments, task-j06 optional. The source-issue guards are integrated into protocol/storage/lifecycle tests, not a separate unresolved amendment reviewers must apply manually.

<a id="s24"></a>
## 24. References and consolidation provenance

References support source protocols, standards and recorded library behavior; they do not prove this service's proposed composition. Original dependency observations are dated 2026-09-11, storage 2026-09-12, journal/Kine drift and upstream issues 2026-09-17. Consolidation does not re-verify external versions. A `latest` source link is not permission for floating builds.

### Protocol, APIs and standards

- **[S1]** Ryabinin, Gotsman, Sutra, SwiftPaxos, NSDI 2024, Sections 2-4/Appendix A. <https://www.usenix.org/system/files/nsdi24-ryabinin.pdf>
- **[S2]** SwiftPaxos prototype; pin reviewed code, not a correctness oracle. <https://github.com/imdea-software/swiftpaxos>
- **[S3]** etcd v3.6 API guarantees, selected semantic reference. <https://etcd.io/docs/v3.6/learning/api_guarantees/>
- **[S4]** etcd v3.6 field API reference. <https://etcd.io/docs/v3.6/learning/api/>
- **[S5]** RFC8693 token exchange. <https://www.rfc-editor.org/rfc/rfc8693.html>
- **[S6]** OpenID Connect Core, errata set2. <https://openid.net/specs/openid-connect-core-1_0.html>
- **[S7]** RFC9700 OAuth security. <https://www.rfc-editor.org/rfc/rfc9700.html>
- **[S8]** RFC8252 native applications. <https://www.rfc-editor.org/rfc/rfc8252.html>
- **[S9]** RFC8628 device authorization. <https://www.rfc-editor.org/rfc/rfc8628.html>
- **[S10]** Kubernetes service accounts/projected tokens. <https://kubernetes.io/docs/reference/access-authn-authz/service-accounts-admin/>
- **[S11]** GitHub OIDC claims. <https://docs.github.com/en/actions/reference/security/oidc>
- **[S12]** FoundationDB simulation/testing. <https://apple.github.io/foundationdb/testing.html>
- **[S13]** RFC9000 QUIC. <https://www.rfc-editor.org/rfc/rfc9000.html>
- **[S14]** RFC9001 TLS in QUIC. <https://www.rfc-editor.org/rfc/rfc9001.html>
- **[S15]** RFC9002 loss/congestion. <https://www.rfc-editor.org/rfc/rfc9002.html>
- **[S16]** RFC9221 unreliable datagrams. <https://www.rfc-editor.org/rfc/rfc9221.html>
- **[S17]** Postcard wire format and crate. <https://postcard.jamesmunns.com/wire-format> <https://docs.rs/postcard/latest/index.html>
- **[S18]** Quinn transfer and API. <https://quinn-rs.github.io/quinn/quinn/data-transfer.html> <https://docs.rs/quinn/latest/>
- **[S19]** Kine reference README. <https://github.com/k3s-io/kine/blob/746ef418669e2131e1d4447024ac7489ee2bb5d0/README.md>
- **[S20]** Reference Backend. <https://github.com/k3s-io/kine/blob/746ef418669e2131e1d4447024ac7489ee2bb5d0/pkg/server/types.go>
- **[S21]** Reference driver factory. <https://github.com/k3s-io/kine/blob/746ef418669e2131e1d4447024ac7489ee2bb5d0/pkg/drivers/factory.go>
- **[S22]** Reference lease bridge. <https://github.com/k3s-io/kine/blob/746ef418669e2131e1d4447024ac7489ee2bb5d0/pkg/server/lease.go>
- **[S23]** Reference log-structured behavior. <https://github.com/k3s-io/kine/blob/746ef418669e2131e1d4447024ac7489ee2bb5d0/pkg/logstructured/logstructured.go>
- **[S24]** Reference watch bridge. <https://github.com/k3s-io/kine/blob/746ef418669e2131e1d4447024ac7489ee2bb5d0/pkg/server/watch.go>
- **[S25]** Mermaid sequence escaping. <https://mermaid.js.org/syntax/sequenceDiagram.html>
- **[S26]** quic-go streams. <https://quic-go.net/docs/quic/streams/>
- **[S27]** quinn-proto deterministic interface. <https://docs.rs/quinn-proto/latest/quinn_proto/>

### Dependency/API observations

- **[I1]** redb version/compiler/model. <https://docs.rs/crate/redb/latest> <https://docs.rs/crate/redb/latest/source/Cargo.toml>
- **[I2]** redb WriteTransaction. <https://docs.rs/redb/latest/redb/struct.WriteTransaction.html>
- **[I3]** redb durability. <https://docs.rs/redb/latest/redb/enum.Durability.html>
- **[I4]** redb StorageBackend/Builder. <https://docs.rs/redb/latest/redb/trait.StorageBackend.html> <https://docs.rs/redb/latest/redb/struct.Builder.html>
- **[I5]** Quinn API/features/CUBIC/protocol RNG. <https://docs.rs/quinn/latest/quinn/> <https://docs.rs/crate/quinn/latest/features> <https://docs.rs/quinn/latest/quinn/congestion/struct.CubicConfig.html> <https://docs.rs/quinn-proto/latest/quinn_proto/> <https://docs.rs/quinn-proto/latest/quinn_proto/struct.EndpointConfig.html> <https://docs.rs/crate/quinn-proto/latest/features>
- **[I6]** rustls/provider/time. <https://docs.rs/crate/rustls/latest> <https://docs.rs/rustls/latest/rustls/time_provider/trait.TimeProvider.html>
- **[I7]** Tokio. <https://docs.rs/tokio/latest/tokio/>
- **[I8]** Encoding/buffers. <https://postcard.jamesmunns.com/wire-format> <https://docs.rs/postcard/latest/postcard/> <https://docs.rs/serde/latest/serde/> <https://docs.rs/bytes/latest/bytes/>
- **[I9]** BLAKE3. <https://docs.rs/blake3/latest/blake3/>
- **[I10]** OIDC/OAuth limitations and API. <https://docs.rs/crate/openidconnect/latest> <https://docs.rs/openidconnect/latest/openidconnect/> <https://docs.rs/oauth2/latest/oauth2/>
- **[I11]** reqwest 0.12.28. <https://docs.rs/crate/reqwest/0.12.28/features> <https://docs.rs/reqwest/0.12.28/reqwest/struct.ClientBuilder.html>
- **[I12]** HTTP control crates. <https://docs.rs/axum/latest/axum/> <https://docs.rs/tower-http/latest/tower_http/> <https://docs.rs/hyper/latest/hyper/> <https://docs.rs/hyper-util/latest/hyper_util/> <https://docs.rs/tokio-rustls/latest/tokio_rustls/>
- **[I13]** JWT. <https://docs.rs/jsonwebtoken/latest/jsonwebtoken/> <https://docs.rs/crate/jsonwebtoken/latest/features>
- **[I14]** CSR/X.509. <https://docs.rs/rcgen/latest/rcgen/struct.CertificateSigningRequestParams.html> <https://docs.rs/crate/rcgen/latest/features> <https://docs.rs/x509-parser/latest/x509_parser/>
- **[I15]** Secrets/entropy. <https://docs.rs/secrecy/latest/secrecy/> <https://docs.rs/zeroize/latest/zeroize/> <https://docs.rs/getrandom/latest/getrandom/>
- **[I16]** Platform keyring. <https://docs.rs/keyring/latest/keyring/> <https://docs.rs/keyring/latest/keyring/cli/index.html> <https://docs.rs/keyring-core/latest/keyring_core/> <https://docs.rs/apple-native-keyring-store/latest/apple_native_keyring_store/> <https://docs.rs/zbus-secret-service-keyring-store/latest/zbus_secret_service_keyring_store/>
- **[I17]** Metrics/tracing. <https://docs.rs/tracing/latest/tracing/> <https://docs.rs/tracing-subscriber/latest/tracing_subscriber/> <https://docs.rs/prometheus-client/latest/prometheus_client/> <https://docs.rs/hdrhistogram/latest/hdrhistogram/>
- **[I18]** Configuration/errors. <https://docs.rs/clap/latest/clap/> <https://docs.rs/toml/latest/toml/> <https://docs.rs/thiserror/latest/thiserror/> <https://docs.rs/anyhow/latest/anyhow/>
- **[I19]** Tests. <https://docs.rs/rand_chacha/latest/rand_chacha/> <https://docs.rs/proptest/latest/proptest/> <https://docs.rs/loom/latest/loom/>
- **[I20]** Fuzz/bench. <https://docs.rs/arbitrary/latest/arbitrary/> <https://docs.rs/libfuzzer-sys/latest/libfuzzer_sys/> <https://docs.rs/criterion/latest/criterion/> <https://docs.rs/tempfile/latest/tempfile/>
- **[I21]** Go QUIC candidate. <https://pkg.go.dev/github.com/quic-go/quic-go@v0.62.0> <https://quic-go.net/docs/quic/streams/>
- **[I22]** Fjall model/configuration. <https://docs.rs/crate/fjall/latest>
- **[I23]** Fjall single writer/snapshots. <https://docs.rs/fjall/3.1.10/fjall/struct.SingleWriterTxDatabase.html> <https://docs.rs/fjall/latest/fjall/struct.SingleWriterWriteTx.html>
- **[I24]** Fjall persistence. <https://docs.rs/fjall/latest/fjall/enum.PersistMode.html>

### Journal, observers and source-issue review

- **[R1]** Pinned raft-engine scope/grouping/indexing. <https://raw.githubusercontent.com/tikv/raft-engine/097c499a19fbb38754c73aa2f31532329df7c0c6/README.md>
- **[R2]** Codec change, PR411/full commit. <https://github.com/tikv/raft-engine/commit/097c499a19fbb38754c73aa2f31532329df7c0c6>
- **[R3]** ValueCodec. <https://raw.githubusercontent.com/tikv/raft-engine/097c499a19fbb38754c73aa2f31532329df7c0c6/src/value_codec.rs>
- **[R4]** Writes/sync/compaction API. <https://raw.githubusercontent.com/tikv/raft-engine/097c499a19fbb38754c73aa2f31532329df7c0c6/src/engine.rs>
- **[R5]** Old Kine backend reference. <https://raw.githubusercontent.com/k3s-io/kine/746ef418669e2131e1d4447024ac7489ee2bb5d0/pkg/server/types.go>
- **[R6]** Kine interface drift observed 2026-09-17; floating diagnostic URL, not production pin. <https://raw.githubusercontent.com/k3s-io/kine/master/pkg/server/types.go>
- **[R7]** Selected watch/read guarantees. <https://etcd.io/docs/v3.6/learning/api_guarantees/>
- **[R8]** Journal filesystem injection port, not automatic determinism. <https://raw.githubusercontent.com/tikv/raft-engine/097c499a19fbb38754c73aa2f31532329df7c0c6/src/env/mod.rs>
- **[X1]** Issue1 implementation/invariant discussion, reviewed 2026-09-17. <https://github.com/imdea-software/swiftpaxos/issues/1>
- **[X2]** Issue2 recovery/acknowledgement discussion, reviewed 2026-09-17. <https://github.com/imdea-software/swiftpaxos/issues/2>
- **[X3]** Inspected recovery source. <https://github.com/imdea-software/swiftpaxos/blob/35c69365f1c7737a08e237bfbaf828ee68897080/swift/recovery.go>

### Provenance and interpretation

Consolidated from the original v0.5 design, v0.6 observer/membership/journal revision and source-issue safeguards present at repository commit `2acf4eb724a36dcdb74baeb0c3b13368bc1317eb`. Historical documents remain in Git history, not competing specifications in this tree. Overlapping explanations are combined while preserving the detailed service contracts and explicit replacement of single-store authority and frontend-only Kine routing.

The strict per-output authorization requirement was retained explicitly because observer admission and ordered policy replay did not specify its removal. This is stated in Section 6.9.3 rather than silently relaxing the older security contract. Proposed references/incremental fixtures remain distinct from production composition. No external-version re-verification, Rust/Go build, protocol proof/trace execution, real storage fault qualification or benchmark is claimed by this document consolidation. Local workspace/authoring scripts and generated reports are not part of the design package.

v0.8 adds Section 3.4, which states how one node process hosts many domains: one endpoint per plane, peer frames that name their domain, leaves that name every domain they reach, frames authorized per connection against each role's authority source, a shared journal with per-domain state, per-domain failure isolation and leadership, and explicit domain selection in the SDK and CLI. It adds the observer's key to the observer catalog. It changes no protocol or storage rule inside a domain.
