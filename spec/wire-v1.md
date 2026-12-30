# wire_v1: bounded frames and stable transport DTOs (task-03)

Normative companion to `crates/coord-types/src/wire_v1.rs`. Design
references: Sections 11.2, 19.1, 6.7.1 and 10.5. Frozen vectors:
`crates/coord-types/fixtures/wire_frames_v1.json`.

## Frame

```text
u32_be frame_length     excludes these 4 bytes, includes kind and version
u16_be message_kind
u16_be schema_version
postcard payload        frame_length - 4 bytes
```

Rules checked before any payload allocation:

* `frame_length < 4` is `LengthBelowMinimum`.
* `frame_length` above the class limit of the kind's range is
  `LengthAboveClassLimit`; unregistered kinds use the smallest limit.
* A stream ending inside a header or payload is `IncompleteFrame`; bytes
  after the last complete frame are an error at `finish`, never ignored.
* Socket reads are not messages: `FrameReader` assembles exact frames.

Class limits (`frame_length`):

| Range | Kinds | Limit |
|---|---|---|
| Negotiation | `0x00xx` | 64 KiB |
| API | `0x01xx` | 3 MiB |
| Watch | `0x02xx` | 8 MiB + 64 KiB |
| Protocol evidence | `0x03xx` (reserved, task-19+) | 4 MiB |
| Configuration | `0x04xx` (reserved, task-m01) | 256 KiB |
| Observer replication | `0x05xx` (reserved, task-o01) | 8 MiB + 64 KiB |
| Snapshot | `0x06xx` (reserved, task-49/task-50) | 1 MiB + 64 KiB |
| Collector evidence | `0x07xx` (reserved, task-33/task-m02) | 1 MiB |
| Read fence | `0x08xx` (reserved, task-o05) | 64 KiB |

## Registered kinds (version 1)

| Kind | Value | DTO |
|---|---|---|
| Hello | `0x0001` | `HelloV1 { role, cluster_id, domain_id, incarnation?, capabilities[<=64] }` |
| HelloAck | `0x0002` | `HelloAckV1 { capabilities[<=64], max_inflight }` |
| Close | `0x0003` | `CloseV1 { code, reason[<=256] }` |
| Request | `0x0100` | `RequestV1 { retry_key, logical[<=2 MiB+64 KiB], deadline_ms }` |
| Response | `0x0101` | `ResponseV1 { command_id, outcome }` |
| ResolveRequest | `0x0102` | `ResolveRequestV1 { retry_key, command_id }` |
| WatchOpen | `0x0200` | `WatchOpenV1 { watch_id, namespace, key, range_end?, start_revision?, prev_kv, progress_notify }` |
| WatchEvents | `0x0201` | `WatchEventsV1 { watch_id, revision, events[<=4096], complete }` |
| WatchProgress | `0x0202` | `WatchProgressV1 { watch_id, revision }` |
| WatchClose | `0x0203` | `WatchCloseV1 { watch_id, reason, last_complete_revision? }` |

Unknown kinds are `UnsupportedKind`; a registered kind with a version other
than 1 is `UnsupportedVersion`. Both are decided before the payload is
inspected. Payload decoding rejects varint overflow, bad discriminants and
truncated fields (`MalformedPayload`), bytes after the DTO
(`TrailingPayloadBytes`) and bounded collections whose declared length
exceeds the bound (checked from the length prefix before elements are read).

DTO field and variant order are frozen. Evolution appends enum variants or
registers a new kind/version; changing an existing DTO is a new
`schema_version` with a supported old-decoder window. Integers use explicit
widths, byte strings are opaque and bounded, and there are no floats, maps or
platform-sized values.

## Identity-bearing payloads

`RequestV1.logical` carries the `logical_v1` canonical postcard bytes. A
receiver decodes them, validates, re-encodes and requires byte equality
(`NonCanonicalPayload` otherwise), so the command identity computed from the
wire form equals the one computed from the logical form and an upgraded
transport cannot change retry identity.

## Separation from other formats

The durable journal record (`JournalRecordV1`, task-j01), store envelopes
(`StoreEnvelopeV1`, task-s01), shared/local checkpoints and finalized frames
are versioned independently of this transport schema. Only the kind ranges
above are reserved for them here.

## Fuzzing

`fuzz/fuzz_targets/wire_frames.rs` drives `wire_v1::fuzz_entry` under
libFuzzer (nightly). The regular test suite replays the same harness over
bit flips, truncations and length edits of every fixture frame so a decoder
regression is caught without the nightly toolchain.

## Transport negotiation (task-30)

Two ALPNs, neither a registered standard, separate the planes:

| ALPN | Class | Roles admitted in `Hello` |
|---|---|---|
| `coord-api/1` | native API | `Client`, `Frontend`, `KineCollector` |
| `coord-peer/1` | internal peer plane | `Voter`, `Observer`, `Learner` (incarnation required) |

The first frame on the first bidirectional stream (the control stream) is
`Hello`; the acceptor answers `HelloAck` or closes, and the dialer reads
that answer before it sends anything else. `Hello` must name the
acceptor's cluster and domain and a role of the connection's class. The
control stream then carries only `Close`. Every other stream carries
exactly one frame and ends: peer evidence on unidirectional streams, unary
requests and their responses on bidirectional streams. TLS 1.3 with the
explicit AWS-LC provider, no application early data, no server-side
migration.

Client authentication differs per plane, and the acceptor enforces the
difference after the ALPN and `Hello` are known:

* `coord-peer/1` is mutually authenticated. A peer-class connection
  without a client certificate is rejected, and the presented chain is
  bound to the declared role, cluster, domain and incarnation by the
  runtime's identity binder.
* `coord-api/1` authenticates the acceptor, and a client certificate is
  optional. `Frontend` and `KineCollector` act for other principals and
  are still rejected without one; `Client` speaks only for itself and its
  authority is the session binding below, so it may negotiate without a
  certificate and can do nothing until a `Bind` is acknowledged. Until
  then such a connection is held to what binding needs (task-d122):
  - the acceptor admits a bounded number of them at once, apart from
    certificate holders, and a smaller number from any one address (an
    IPv4 address or an IPv6 /64), and closes one that has not sent a
    `Bind` whose token verifies within a deadline of its TLS handshake;
  - it keeps the stream limits and windows the acceptor advertised at the
    handshake, raised to its lane's only once its `BindAck` is written;
    an acknowledgement that is not written whole within the frame
    deadline, which covers its wait for send budget, closes the
    connection with code `2` and "bind unavailable". That deadline
    starts after the client's own wait for the answer, so a client whose
    wait runs out with no answer keeps its token: nothing refused it;
  - its first stream after `Hello` carries exactly one `Bind` of at most
    8,208 bytes, length field included, and any other first frame, a
    longer one, or a second stream before the `BindAck` closes the
    connection with code `1`;
  - the acceptor checks the token before the frontend sees it, and a
    refusal closes the connection with code `2` and the reasons below.

A certificate that is presented is always validated against the same
trust anchors on both planes: only its presence is optional, never its
validity.

On either plane the first frame on the control stream must declare
`Hello` in its header, and after `Hello` only a `Close` may follow on
it; anything else closes the connection with code `1` from the header,
before its payload is read (task-d122).

| Kind | Value | Payload |
|---|---|---|
| PeerEvidence | `0x0300` | Opaque `coord-consensus` protocol message (postcard); protocol-evidence class limit |

Close codes (in `CloseV1.code` and the QUIC application close): `0`
orderly, `1` protocol violation (framing, unexpected frame), `2`
negotiation rejected (origin, role class, version, identity) or a
binding refused, `3` deadline, `4` shutdown, `5` expired (the
credential the connection was authenticated under reached its end, or
the connection reached its age cap, task-58).

Lanes (task-31): a `Hello` declares exactly one lane through a frozen
capability identifier; the acceptor admits it only for the dialing role.

| Capability | Lane | Roles |
|---|---|---|
| `0x0010` | control (negotiation, evidence, recovery pages) | Voter, Observer, Learner, Frontend, KineCollector |
| `0x0011` | unary (requests and responses) | Frontend, KineCollector, Client |
| `0x0012` | watch (long-lived event streams) | Frontend, KineCollector, Client |
| `0x0013` | bulk (snapshots, replication) | Voter, Observer, Learner |

Each lane is a separate connection with its own stream limits, windows and
queues; a peer pair therefore holds at most one connection per admitted
lane and direction. The acceptor learns the lane from `Hello`, after the
handshake, so the per-stream receive window it advertised there, the
least of every lane's, stays for the connection's life; its stream limits
and connection windows are raised to the lane's (#312 finding 4).

Several frames a stream (task-d61): on the peer plane, a `Hello` may offer
capability `0x0020` and the acceptor grants it in `HelloAck` when it offers
it too. Where it is granted, a unidirectional peer stream carries one or
more `PeerEvidence` frames back to back, at most 256, and ends after the
last; each frame is unchanged, frames on one stream are delivered in
order, and frames on different streams are not ordered against each
other, as before. A stream with no frame, one that ends inside a frame,
or one with more than 256 frames closes the connection as a protocol
violation. Where it is not granted, a peer stream carries exactly one
frame, and a byte after it is a violation. The capability is never
offered or granted on the API plane.

Progress reports (task-d172): on the API plane, a collector's `Hello`
offers capability `0x0021` and a voter grants it in `HelloAck` when it
offers it too. Where it is granted, the collector may send a `Freshness`
frame at version 2, a progress report, on that connection; where it is
not, it never does, because an endpoint built before task-d172 closes
the connection on a `Freshness` frame of any version but 1. The
capability is never offered or granted on the peer plane.

| Capability | Meaning | Plane |
|---|---|---|
| `0x0020` | several peer-evidence frames on one stream, at most 256 | peer |
| `0x0021` | `Freshness` at version 2: a voter's progress report to its leader | API |

## Collector frames (task-33)

The trusted collector (`spec/collector-v1.md`) uses seven raw kinds.
Three are in the API range because they carry a client request, or ask
on a client's behalf, and take its class limit; the answers and the
evidence frame are in the collector-evidence range. None is decodable by the typed decoder: they are dispatched by raw
kind at the collector boundary, like peer evidence.

| Kind | Value | Direction | Payload |
|---|---|---|---|
| Submit | `0x0103` | collector to every voter | `SubmitV1 { receipt: AdmissionFacts, request: RequestV1 }` (postcard); version 1, or version 2 for a command answered on the leader's release alone (the same payload: the version is the mark, task-d100 step A), or version 3 for one also relayed to its ballot's leader alone (the same payload, sent only to the leader while `Feature::BatchedRound` is active; a voter that isn't leading answers it with `Refused { NotLeading }` and holds nothing, task-d102); API class limit |
| Release | `0x0701` | leader to collector | Version 1: `ReleasedResult` (postcard). Version 2, for a command marked by its submission: `ReleaseV2 { released: ReleasedResult, admission: Digest32 }`, the admission digest of the payload the leader decided; collector-evidence class limit |
| Evidence | `0x0700` | voter to collector | Opaque `coord-consensus` protocol message (`LeaderReply`, `FastAck`, `SlowAck`, `Refused`); collector-evidence class limit |
| Read | `0x0107` | frontend to the leader it follows | `ReadV1 { ballot, request: RequestV1 }` (postcard): a Range without an explicit revision, for the leader read barrier (task-d50); API class limit |
| ReadAnswer | `0x0702` | leader to frontend | `ReadAnswerV1 { retry_key, ballot, outcome: Served { response } \| Refused { reason } }` (postcard), `reason` one of `NotLeading`, `NothingProposed`, `Expired`, `NotServable`, `Busy`; collector-evidence class limit |
| Freshness | `0x0108` | a voter's frontend to the leader of the ballot it follows | `FreshnessAskV1 { ballot, ask }` (postcard), version 1: the voter asks whether its policy is current (#320). The leader holds it as it holds a `Read` and answers once a round started after it arrived has confirmed its ballot and everything it proposed below its read index has executed; API class limit. Version 2, only where the connection was granted `0x0021`: `ProgressV1 { replica, ballot, executed }` (postcard), sent beside an ask, how far the asking voter has executed. Nothing answers it. A leader reads it only while it leads `ballot`, and only from a collector whose certificate names `replica` at its current voter incarnation (task-d172) |
| FreshnessAnswer | `0x0703` | leader to the asking voter | `FreshnessAnswerV1 { ballot, ask, outcome: Through { position } \| Refused { reason } }` (postcard), version 1: `position` is the `ExecutionPosition` the leader had executed through then, `reason` as `ReadAnswer`'s; collector-evidence class limit. Taken only by a voter, and only from the voter it asked. A leader holds an ask at most 1 s, then refuses it `Expired`; it holds 256 at once and 4 from one connection or its own voter, and refuses past either `Busy`. An endpoint built before #320 does not know `0x0108` and closes the connection on it, so a voter with the bound under such a leader stays stale (fails closed) |

A relayed command's proposal (task-d102) is the peer message
`RelayedProposal { vote, payload }`, appended after every older
variant: the leader's proposal exactly as `Proposal` carries it, then
the command's payload record. A follower checks the payload as it checks
a `PayloadResponse` (it rehashes to the vote's command, and its
admission digest is the vote's) and adopts the command from it without
pre-accepting it; one it would not take leaves the proposal to be
handled as a `Proposal`. An older build cannot decode the variant, which
is why the leader sends it only for a version-3 submission.

While `Feature::BatchedRound` is active and its node lowers persists in
groups, a leader sends a turn's fresh proposals to each follower in one
peer message (task-d102), `ProposalFrame { replica, ballot, proposals }`,
appended after `RelayedProposal`. The sender and the ballot ride once;
each entry is a `FramedProposal { command, deps, paths, path, admission,
seqnum, payload }`: a `Proposal`'s vote without the two fields the frame
names, and a relayed command's payload record (`None` for any other).
Entries are in sequence-number order. The frame is cut where the
leader's loop lowers the turn's group, with no timer, and waits on every
batch its entries wait on; a turn's proposals to one follower past
`MAX_PROPOSAL_FRAME_BYTES` (1 MiB) go in more than one frame, and a turn
of one proposal sends it as the `Proposal` or `RelayedProposal` it is. A
follower takes each entry as the message it stands for, in order, in one
step, so their adoptions share its next journal group; an entry it
refuses leaves the others as they are. Re-sends, re-presentations,
answers to a follower's ask and the re-proposals after a Sync are never
framed.

The messages of a frame ballot
([TIP-0003](../docs/tip-0003-perf2.md)) are one peer message,
`FrameLog(FrameMessage)`, appended after `ProposalFrame` at index 29. This
build decodes them and does nothing with them, and nothing sends one. They
go from one configured voter to another, never to a collector or an
observer. A `Place` is `{ position, digest }`: the log's digest through that
position. An entry of a log is a command's payload record, or the identity
of a command decided as nothing, and the reader derives the command from the
record.

| Index | Message | Sender | Says |
|---|---|---|---|
| 0 | `Frame { ballot, after, entries }` | leader | `entries` come right after the place `after` in the ballot's log |
| 1 | `Accepted { ballot, replica, through }` | follower | it holds the ballot's log through `through`, durably |
| 2 | `Ahead { ballot, replica, first, digests }` | fast-set follower | its votes for commands it took ahead of the leader's frame, from position `first` on |
| 3 | `Decided { ballot, through }` | leader | the log is decided through `through` |
| 4 | `Report { ballot, replica, store, label, executed, log }` | promising voter | with its `Promise`: the ballot whose Sync it installed last, how far it executed, and its log's start, accepted end and tail digests, if that ballot was one of frames |
| 5 | `Sync { ballot, source, start, through, counted }` | new leader | the log it bound, by its end |
| 6 | `PartRequest { after, log }` | voter | asks for the log that ends at the place `log`, from after position `after` |
| 7 | `Part { log, after, entries }` | voter | part of that log, on the payload lane as its request is |

A read is served only by the leader of the ballot named in it, after a
confirmation round of that ballot (`ProtocolMessage::ReadConfirm` /
`ReadConfirmed`, appended at indices 20 and 21) started after the read
arrived and after its executed and materialized state reached the read
index; the served `response` is the encoded `Response` the ordered path
would have recorded for a Range at that state. A refusal, or no answer
by the frontend's deadline, sends the read down the ordered path
(design Section 6.3). A voter admits `Read` under the same collector-role
rule as `Submit`.

`FastAck` and `SlowAck` carry the admission digest the sender accepted
the command under. The command identity is the retry key and the
canonical request, so a retry under a rotated credential is the same
command -- which leaves the attested facts outside the identity although
they decide what execution does. Binding them to the acknowledgement is
what keeps a quorum from forming across replicas that accepted one
identity as different facts. A vote whose digest differs from the votes
already counted is not counted at all (`VoteError::AdmissionConflict`),
and a leader proposal that disagrees with a payload the replica already
holds is refused rather than held.

A voter admits `Submit` only from a connection bound to a collector role
(`Frontend`, `KineCollector`). That is checked twice, from one rule
(`PeerRole::may_submit_for_clients`): the transport admits the stream
only from such a role, before the frame is read, and the collector
boundary mints the receipt only after checking it again. `Submit` is
therefore the one raw kind whose admission depends on who is asking --
its payload carries admission claims minted for another principal's
session, so a client may not open the stream at all. `Evidence` and
`Release` are only ever sent by voters, and nothing received on an
API-class connection is a vote.

What travels in `SubmitV1.receipt` is `AdmissionFacts`, plain data: what
a verifier attested, not the capability. `AdmissionReceipt` is
deliberately not deserializable, because decoding facts must not be
enough to produce one. The voter's ingress reconstructs the capability
only after it has established that the connection had the authority
those facts call for:

* the facts name the verifier's own cluster and domain, and they must be
  this voter's -- a receipt minted elsewhere admits nothing here;
* the purpose is checked against the role. Submitting under an existing
  session needs `may_submit_for_clients`; establishing a session needs
  `may_establish_sessions` (`Frontend` only), which is strictly
  narrower. Being able to send a `Submit` is not authority to originate
  an identity.

`AdmissionFacts` has a frozen 141-byte canonical encoding, distinct from
its serde form and used only for the admission digest
(`HashDomain::AdmissionReceipt`): cluster (16), domain (16), session
(16), receipt id (32), rule generation (8, big-endian), scope ceiling
(4, big-endian), admission tick (8, big-endian), purpose (1: `0` submit,
`1` establish), principal (16), trust rule (16), credential deadline (8,
big-endian). The last three are zero-filled when the purpose is submit;
the purpose byte, not their emptiness, is what distinguishes the two. A
command no verifier admitted digests the empty string under the same
domain, so "no admission" is a value replicas must agree on too.

A collector submits over an API-class connection it dialled, and a
voter's evidence returns on that same connection, as output addressed to
the collector that submitted -- not to whichever collector shares the
voter's process. A process that runs both a voter and its domain's
collector presents a collector credential when it dials, because a node
certificate binds one role and the role that may act for other
principals is not the voter's. Frozen error codes of `ResponseV1::Err` are `wire_v1::codes` in
`coord-types` (`0x0001` request identity conflict, `0x0002`
backpressure, `0x0003` malformed request, `0x0004` not admitted, `0x0005`
result too large, `0x0006` request too large, `0x0007` output withheld,
`0x0008` result retired; append-only); pending and unknown outcomes use
the `Pending` and `Unknown` outcomes, not error codes. `0x0006` is a permanent refusal: what the request carries, as
the protocol counts it against its request limit (the bytes of its keys,
values and range ends), exceeds the frontend's configured
`max_request_bytes`. It is decided before
anything is reserved, is answered under the invocation's own command
identity, and is the same answer on every retry, so a client does not
retry it.

`0x0007` and `0x0008` answer for a command, not a refusal of it
(task-d23). `0x0007`: the command executed, and its result is withheld
from this caller, by the output gate under the current policy or because
the session may no longer read it; `0x0004` never answers a command that
executed. `0x0008`: the invocation's sequence is at or below its client
instance's retirement floor and no result is kept, so whether it
happened is not retrievable. Both are final; neither is retried. A
retired sequence reaches a client as `0x0008` on a `Resolve`, and on a
`Request` under a session that may no longer execute; on a `Request`
under a live session, admission refuses it as `Rejected(RetryTooOld)`.
`Unknown` means only that the endpoint, its memory and its durable
record, holds nothing about the invocation; the client learns more by
sending the identical `Request` again under the same retry key, which a
domain that executed it answers from its record.

## API session binding (task-37)

An API-class connection carries no session until its first frame after
`Hello` binds one. Two raw kinds in the API range:

| Kind | Value | Direction | Payload |
|---|---|---|---|
| Bind | `0x0105` | client to frontend | `BindV1 { token }`: the STS service token (at most 8 KiB) |
| BindAck | `0x0106` | frontend to client | `BindAckV1 { session, expires_at, scope, rule_generation }` |

The frontend verifies the token locally against the STS's published keys
under its clock health; a rejected binding closes the connection with
code `2`. The reason tells a client whether to keep its token. "bind
unavailable" is a node that can't decide now: its policy may be behind
the domain's (#320), which it says before it reads the token, or the
token verified and the domain hasn't decided its session yet, as while
another connection is creating it (task-d161). A client keeps the token
and binds again later or at another frontend. Every other refusal is
"bind refused", and a client drops the token and exchanges for a new
one. The close may follow an empty
answer stream, so a client reads the connection's close as well as the
stream. A later `Bind` on the same connection (rebind) must carry the
same session: it refreshes validity, never identity or ceiling. Nothing
is admitted before a binding, or after its validity ends; watches and
results of already admitted work are released only through the fresh
authorization barrier of `coord-session`.

## Configuration frames (task-m01)

Configuration discovery uses six raw kinds of the configuration range
(class limit 256 KiB). Their DTOs are `coord_types::config_v1`; like the
collector and binding frames they are dispatched by raw kind at the
configuration boundary, not by the typed decoder, and the Go mirror does
not carry them until task-m02.

| Kind | Value | Direction | Payload |
|---|---|---|---|
| BootstrapRequest | `0x0400` | client to any node | `BootstrapRequestV1 { cluster, domain, known_epoch?, known_certificate? }` |
| BootstrapResponse | `0x0401` | node to client | `BootstrapResponseV1 { records[<=64] of GroupConfigurationV1, complete, ballot?: BallotConfigurationV1, endpoints?: EndpointCatalogV1 }` |
| Subscribe | `0x0402` | client to node | `SubscribeV1 { cluster, domain, epoch, endpoint_generation, catalog_generation }` |
| Notice | `0x0403` | node to subscriber | `NoticeV1 { hint: ConfigurationHintV1 }` |
| ObserverDiscoveryRequest | `0x0404` | client to node | `ObserverDiscoveryRequestV1 { cluster, domain, after?, limit (1..=64) }` |
| ObserverDiscoveryPage | `0x0405` | node to client | `ObserverDiscoveryPageV1 { epoch, generation, entries[<=64], next?, complete }` |

`GroupConfigurationV1` binds cluster, domain, epoch, the exact voters
(node, committed incarnation, uncompressed P-256 public key), the quorum
policy identifier (`1` C2 fixed majority, `2` C1), the previous epoch's
certificate hash and the activation evidence: the genesis admin's ES256
signature over the activation message for epoch one, or the terminal
certificate plus approvals of a majority of the previous epoch's voters
for a handoff, ascending by node. A record has at most five voters, the
design's ceiling for an active configuration. The activation message is
the domain-separated digest (`configuration-activation`) of every field
except the signatures; the certificate hash (`configuration-record`) is
the domain-separated digest of the activation message. The certificate
therefore names the signed content, not the evidence: reordering,
trimming to another majority or re-signing the approvals leaves it
unchanged, and a verifier compares held epochs by certificate. Only the
ascending approval order is well formed, so each copy has one encoding.
`BallotConfigurationV1 { cluster, domain, epoch,
configuration_certificate, ballot, quorum_policy, fast_set[<=5],
promises[<=5] }` binds a ballot's leader and sorted fast set to one
cluster, one domain and one configuration record under an epoch, with the
voters' promises over the `configuration-ballot` message. That message is
the domain-separated digest of cluster, domain, epoch, the configuration
certificate hash, the ballot number, the leader, the policy and the fast
set, in that order; a verifier accepts the certificate only for its own
cluster and domain and only when the named configuration certificate is
the one its chain holds for that epoch. Without the three context fields
the same promises are valid evidence in any domain sharing those voter
identities, incarnations and keys. Catalogs carry one voter attestation
over the `configuration-catalog` message. Frozen digests and frames:
`crates/coord-types/fixtures/config_frames_v1.json`.

A response, a hint or a larger epoch number authorizes nothing: the
receiver verifies the chain from its trusted genesis (`coord-membership`),
installs epochs monotonically, treats a hint as a refresh trigger only,
and lets endpoint and observer catalogs change addresses, certificate
routing and serving topology but never the voter set.

## Snapshot frames (task-49)

`SharedCheckpointV1` (`crates/coord-checkpoint`) is carried by two raw
kinds of the snapshot range (class limit 1 MiB + 64 KiB), dispatched at the
snapshot boundary like the collector, binding and configuration frames.

| Kind | Value | Direction | Payload |
|---|---|---|---|
| Manifest | `0x0600` | donor to learner | `SharedManifestV1 { format, cluster, domain, configuration, boundary { execution_position, kv_revision, retention_floor, lease_authority }, collections[] { collection, rows, bytes }, chunks[] { ordinal, rows, bytes, first, last, digest }, root }`, encoded at most the class limit less the frame header's kind and version |
| Chunk | `0x0601` | donor to learner | `ChunkV1 { ordinal, rows[] { collection, key, value } }`, at most 1 MiB plus one maximal row |

Rows are the common collections of the registry (never `meta_v1`,
`protocol_v1` or `checkpoint_v1`) in identifier order and unsigned key
order; a chunk's digest is the `shared-checkpoint-chunk` BLAKE3 of its
encoded bytes and the manifest root is the `shared-checkpoint-root` digest
of format, identity, boundary, collection summaries and chunk descriptors.
The receiver verifies root, digests, order, uniqueness, counts and bounds
(`coord_checkpoint::verify_shared`) before any install (task-50). The
artifact carries no node identity, incarnation, boot, stamp or journal
sequence and is not the local recovery checkpoint (task-j04).

The manifest is not paginated: one Manifest frame carries the whole
descriptor list, so the encoded manifest is itself a supported-size bound
of the artifact rather than a property of the transport. Export refuses a
checkpoint whose manifest exceeds it (`ManifestTooLarge`) and structural
verification refuses to accept one, so an artifact that passes either can
always be framed. Chunk count alone does not decide it, since every
descriptor also carries its chunk's first and last key; the derived count
ceiling `MAX_CHUNKS` is only what the frame could describe if every
boundary key were empty.

The install (`coord_checkpoint::install_shared`, task-50) accepts chunks
against their descriptors, so a missing, duplicated, truncated or altered
chunk blocks it, and writes the verified rows into the engine of an
inactive generation whose cluster and domain already match the artifact.
It closes with the boundary rows of `meta_v1` (KV revision, retention
floor, lease authority and the execution frontier at the artifact's
configuration epoch), a local applied stamp that represents nothing yet,
and one node-private receipt in `checkpoint_v1`
(`installed_shared_v1`, record kind `0x0001`: format, cluster, domain,
configuration, boundary, root, chunks, rows). The receipt is local
evidence that an install completed; it is never transmitted, never enters
a common digest and grants no authority. No identity or `protocol_v1` row
is written, so a learner inherits neither the donor's identity nor any
promise or vote, and post-boundary commands and unresolved closure are
transferred separately (task-25).

Conservative all-voter trimming (`coord_checkpoint::trim`, task-51) adds
two further node-private `checkpoint_v1` records. One acknowledgement per
voter (`ack_shared_v1/` plus the sixteen-byte replica identity, record kind
`0x0002`: voter, cluster, domain, configuration, boundary, root) states
that this voter durably holds that checkpoint. One published floor
(`trimmed_floor_v1`, record kind `0x0003`: cluster, domain, configuration,
boundary, root, voters) records the floor established when every configured
voter acknowledged the identical checkpoint; it is written before the first
deletion and never lowered. Neither record is transmitted, neither enters a
common digest and neither grants authority on its own: an acknowledgement
from a replica outside the configured voter set is refused, so observers
supply no trim votes, and the floor authorizes deletions only in
`protocol_v1`.

## Go mirror (task-44)

`adapters/kine/wire` mirrors the frame codec and the postcard subset of
the client-facing DTOs (Hello, HelloAck, Close, Request, Response,
ResolveRequest and the four Watch frames) for the trusted Go collector.
It owns no schema: the numeric kinds, versions and byte layout are this
document's, and both sides are verified against the shared fixtures in
`crates/coord-types/fixtures/wire_frames_v1.json` (every valid vector
decodes and re-encodes to identical bytes; the malformed corpus is
rejected by class within a bounded read). A schema change requires
reviewed fixtures on both sides. No Serde reflection, cgo, protobuf or Go
voting state machine is introduced; the collector and configuration
evidence schemas are reserved for later client integration (task-m02).

task-46 extends the mirror with the Kine subset of two schemas the
adapter must produce and consume, and the raw binding kinds: the
`logical_v1` operations `Range`, `KineCreate`, `KineUpdate` and
`KineDelete` (encoder and decoder, verified against
`crates/coord-types/fixtures/command_ids_v1.json`), the
`coord_state::Response` outcomes a Kine request can receive (decoder,
verified against `crates/coord-state/fixtures/kine_responses_v1.json`;
every other `Outcome` variant is refused as unexpected), the command-id
and Kine-binding derivations (BLAKE3 derive-key contexts of
`HashDomain`, verified against `command_ids_v1.json` and
`kine_bindings_v1.json`), and `Bind`/`BindAck` (raw kinds, not part of
the typed registry). A schema change on either side requires reviewed
fixtures on both.

task-47 adds the `Compact` operation and the `Compacted` outcome to the
mirrored subsets, and uses the watch lane (capability `0x0012`, a second
bound connection of the same session): each watch is one bidirectional
stream carrying the `WatchOpen` first, then `WatchEvents` (chunks of one
revision until `complete`), `WatchProgress` and the final `WatchClose`;
the client cancels by writing a `WatchClose` (`Cancelled`) on that stream.
`start_revision` is inclusive on both sides; the adapter resumes a lost
stream from its last complete revision plus one. On the unary lane a
`Pending` answer means the endpoint knows the identity (resolve again),
while an `Unknown` answer to a `ResolveRequest` means it never saw it, so
the identical `Request` is re-sent under the same retry key.
