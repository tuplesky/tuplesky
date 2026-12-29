# Implementation notes

Things the plan did not anticipate, and what was done about them. Each
entry records what was expected, what turned out to be true, what we did
instead, and what would let us undo it. This is not a design document and
does not override one: the design and the PR plan stay authoritative, and
an entry here exists so a decision taken under surprise can be revisited
deliberately rather than rediscovered.

Add an entry when a workaround outlives the change that introduced it, or
when a future reader would otherwise reasonably ask "why is it done this
strange way?".

A test that an entry names and that is no longer there was replaced by a
proof: [`proofs/retired.toml`](../proofs/retired.toml) says which.

## etcd client panics on a progress notify after a watch cancel

**Where:** `adapters/kine/backend/watch_test.go`, the synchronization
barrier test. Affects anything driving a cancellable watch through
`clientv3` while progress notifications are enabled.

**Expected:** the Kine-facing watch tests could assert every property
through a real etcd client, the way an API server sees them.

**Actually:** `go.etcd.io/etcd/client/v3@v3.7.1` panics with
`send on closed channel` when a progress notify is dispatched to a watch
the server has cancelled. Its run loop closes the cancelled substream's
`recvc` and hands the substream to `closingc`, but the entry stays in
`w.substreams` until that handoff completes (`watch.go:610-626`,
`685-688`); `broadcastResponse` meanwhile sends to every entry in the map
(`watch.go:738-747`). A send on a closed channel panics rather than
blocking, so the `select` on `donec` cannot skip it. `unicastResponse`
has the same exposure through the same stale entry.

It failed the gate roughly one run in four (6 failures in 25 full Go-suite
runs). Two things make a downgrade useless: `v3.6.14` carries the
identical code, diffed function for function, and pinned Kine itself
requires `v3.7.1`, so any pin below it needs a `replace` override anyway.

It is known upstream, and independently diagnosed the same way:
[etcd-io/etcd#21969](https://github.com/etcd-io/etcd/issues/21969)
reports it against `main`, `v3.6.12`, `v3.7.0-rc.0` and `v3.8.0-alpha.0`,
and says it is likelier "under high watch churn with progress notify
enabled". [PR #22191](https://github.com/etcd-io/etcd/pull/22191) proposes
the one-line fix -- delete the substream from `w.substreams` at cancel
rather than leaving it for deferred cleanup. At the time of writing the
PR is open, unmerged, waiting on a code-owner review, and `main` still
carries the defect.

**Did:** asserted the property on our own code instead. `WaitForSyncTo` is
the barrier both of the bridge's progress paths rest on -- `ProgressIfSynced`
per watch and `ProgressAll` broadcast each publish a revision only once it
returns -- so the test opens the watch through `Backend.Watch`, drains it
as a real consumer would, and holds the contract directly. The negative
control (returning from the wait as soon as cancellation is requested)
still fails it. 30 consecutive full-suite runs are clean.

This dropped two subtests that differed only in which bridge call reached
the barrier; both reached the same one. The bridge's progress path keeps
its coverage in `TestProgressNeverOvertakesEvents`, whose watch is never
cancelled and so never meets the defect.

**Revisit when:** #22191 (or its successor) merges and reaches a release
we can pin. Then this test could go back through `clientv3` if that ever
seems worth it, and the note here can be closed out. Until then the
defect is still real in production -- a watch cancel racing a progress
notify, with a far smaller window than the test's injected teardown
delay -- and if that ever matters the fix here is a `replace` directive
onto a patched client, not a downgrade.

## `Bind` is a raw kind the transport admits without decoding

**Where:** `coord_types::wire_v1::KIND_SESSION_BIND`,
`coord-transport/src/endpoint.rs` (`read_request`), `coord-session/src/wire.rs`.

**Expected:** two independent statements that did not know about each
other. `spec/wire-v1.md` says `Bind`/`BindAck` are raw kinds dispatched by
number at the session boundary, "not part of the typed registry"; task-43
hardened API streams to decode at the boundary and accept only frames that
decode to a client request.

**Actually:** composing both means every binding frame is closed as
`UnsupportedKind { kind: 261 }`, so no client can connect at all. Neither
statement is wrong; they had simply never met, because the session binding
and the transport hardening were built on separate branches.

**Did:** the transport admits exactly this kind at exactly its version,
before decoding, and the kind and version constants moved to `coord-types`
so the boundary that admits the frame and the module that answers it
cannot drift apart. The exemption is enumerated, not open: a neighbouring
unregistered kind, the acknowledgement kind (which only a frontend may
send) and a wrong version are each still refused, which
`the_session_binding_is_the_only_undecodable_kind_an_api_stream_may_carry`
pins.

**Revisit when:** another raw kind needs the same treatment (the
configuration and collector ranges are already specified as raw). The
pattern generalises, but each one should be admitted explicitly rather
than by widening the rule to "anything in the API range".

## A frozen fixture can go stale across a rebase without conflicting

**Where:** `crates/coord-checkpoint/fixtures/shared_checkpoint_v1.json`,
`crates/coord-journal-api/fixtures/journal_record_v1.json`,
`crates/coord-state/fixtures/kine_responses_v1.json`.

**Expected:** a frozen fixture and the type it encodes change together,
and a rebase that breaks the pairing conflicts.

**Actually:** the fixture and the type live in different files, so a
cherry-pick onto a base that changed the type applies cleanly and leaves
the fixture describing a shape that no longer exists. Three fixtures
drifted this way when the branch tracks were rebased into one lineage, and
each looked like a corruption until traced:

* the checkpoint fixture was frozen before task-40's review fix added
  `expires_at` to `SessionRecord` -- exactly ten bytes on one session row;
* the journal record fixture moved only its declared
  `max_record_value_bytes`, because the envelope payload bound was raised;
  every record's bytes and digest were unchanged;
* the Kine response fixture was frozen against a nested `KineKv` that put
  the private lease identity on the wire, which the Rust type has never
  had.

**Did:** regenerated each one only after accounting for the drift, and
fixed the Go mirror rather than the Rust type in the third case, because
the Rust type was right.

**Revisit when:** never, as such -- but the lesson is procedural. Before
regenerating a frozen fixture, find the commit that changed the encoding
and say which field moved. A fixture that "just drifted" is either a real
regression or a rebase artifact, and the two are indistinguishable until
the byte difference is named.

## Gate invocations that differ from the obvious one

**Where:** `xtask/src/main.rs`.

* `cargo clippy --workspace --all-features` does not build. The
  `secret-service` crate fails with `compile_error!` unless one of its
  crypto features is selected, and nothing in this workspace selects one.
  The gate runs `--all-targets --locked` without `--all-features`, and so
  should you.
* `cargo xtask check-deps` on its own tries to fetch the RustSec advisory
  database over the network and fails where that is unavailable. `cargo
  xtask ci` calls it with `offline = true`, which skips only the advisory
  fetch; the bans, licences, sources and role/isolation checks all still
  run. Use `cargo xtask check-deps --offline` to reproduce what the gate
  does.

## Evidence is a send, and takes the durability gate with the rest

**Where:** `coord-daemon/src/node.rs` (`Node::one_round`),
`coord_collector::frontend_frame`.

**Expected:** the daemon's node driver could route a voter's effects the
way the existing composition test does: anything `frontend_frame` claims
goes to the collector, everything else to the peer plane through the
outbox.

**Actually:** `frontend_frame` claims two different things. A
`Released` result is the leader's release-gate output and rests on no
barrier of its own -- the release rule has already decided it may be
disclosed. Evidence is an `Effect::SendWhenDurable` addressed to the
frontend, and it is a *vote*: "I have this and I will not forget it".
Routing both the same way publishes the vote before the record behind it
is durable, which is the one promise a replica may never break. The
machines happen to gate most sends themselves, which is why the hole is
invisible in a protocol test; the follower's evidence is the case where
they do not, and it is described in the same round as its own batch.

**Did:** every `SendWhenDurable` goes through the outbox, the frontend's
included, and becomes an evidence frame only when that send is released.
Only `Released` is published immediately.

The negative control needed care. Reverting the fix still passed a test
that asserted "some send was held", because the same round holds two
peer sends. `Node::held_at_least_once` therefore counts evidence
separately, which is also the count an operator wants: a voter whose
disk is slow holds its votes, and from the collector's side that is
indistinguishable from a voter that is partitioned or gone.

**Revisit when:** a second kind of effect is addressed to the collector.
The rule to keep is the distinction, not the list: an effect that names
barriers is gated on them wherever it is addressed, and an effect that
names none has already been gated somewhere else.

## Two coordinators, one application path, and one completion rule

**Where:** `coord-storage/src/persistence.rs`, `materialize.rs`
(`prepare`/`submit`/`complete`), `coord-storage/tests/composed.rs`.
Recorded against task-j08, which the plan gained for this work.

**Expected:** task-j03 integrated the journal-first coordinator, so a
serving daemon could be composed on it.

**Actually:** `JournaledStore` and `StoreWorker` were parallel
coordinators that nothing joined. `Applier` concretely owned a
`StoreWorker`, so the only ways to serve were to bypass the journal or
to write a second applier -- and a second applier is a second copy of
planning, admission and retry resolution, one of which would fall
behind. The plan named no task for the join.

**Did:** one seam (`Persistence`) at exactly the width the application
path needs, with the planner and `plan_to_batch` shared above it. The
application path became prepare -> submit -> complete, so the runtime
can hold a pending application rather than block inside a helper.

The completion rule is the part worth remembering. Three weaker rules
each look right and each publish a revision the next reader will not
find:

* a successful submission says only that the batch was taken;
* a flush that did not fail says only that *something* was lowered --
  the pipeline is shared, so a flush routinely carries other work's
  events;
* any event naming the barrier includes `JournalDurable`, which on the
  journal-first path means the record is safe and the state is not yet
  readable.

Only the matching barrier's own `Materialized` completes an application.
`JournalDurable` still satisfies a protocol send's durability
prerequisite, which is why a vote does not wait for materialization.

Two consequences were not obvious. A projection that refuses a
materialization produces **no event at all** -- a durable journal record
is never reported as a failed batch -- so "no event for my barrier and
nothing queued" had to stop meaning "corrupt"; `Persistence` gained
`unmaterialized()` so an owed materialization is distinguishable from
nothing coming. And completion is bounded: a projection that keeps
refusing yields to reconciliation rather than spinning, because the
record is durable either way and the caller is owed an answer.

The negative control needed care twice. Reverting the rule to "any event
for the barrier" first passed, because the test had consumed the
`JournalDurable` itself before calling `complete`; the test now lets
`complete` do the lowering that journals the record. And the
"unknown-outcome failure" branch is unreachable through either
coordinator today -- both emit only `DefinitelyNotCommitted` -- so it is
held against a stand-in implementation of the seam rather than left as
an untested claim.

**Revisit when:** task-j05 qualifies this under real filesystem and
power-loss faults, which is where the composition's durability claims
are actually established. This is integration evidence and not that.

## The packet simulator diverged on its certificates, not on machine load

**Where:** `coord-transport-sim/tests/packets.rs`,
`loss_reorder_duplication_and_mtu_schedules_reproduce_and_keep_the_visible_outcome`
(task-32).

**Expected:** a deterministic packet-level simulation reproduces, so it
either passes or fails on its input.

**Actually:** it failed now and then, and an earlier version of this
entry blamed concurrent CPU load on the endpoints' real timers. That was
wrong: looping the schedule on an idle machine diverged 3 times in 200.
The test re-issued the node certificates for every world, and about one
issue in two hundred encodes to 294 bytes instead of 295, because the
serial number is random. Two worlds on the same seed therefore presented
handshakes of different sizes, and the schedule, which is keyed to
packet sizes and positions, stopped describing the same traffic.

**Did:** fixed it on task-32 ("task-32: a schedule is replayed against
the certificates it first ran with"): every world is built from the
fixture's own identities, so a replay presents the same bytes. It has
since shown 0 divergences in 400 loops and 150/150 passes.

**Revisit when:** the simulation diverges again. Look first for input
that is regenerated per world rather than fixed by the seed; a retry or
a longer deadline would hide exactly that.

## The Rust transport had no client-side unary request

**Where:** `coord_transport::Transport::send` (the `Class::Api` arm of
the sender loop), `Responder::respond`, `TransportEvent::ApiDelivery`.

**Expected:** a smoke test could drive `coordd` with the Rust
`Transport` as a client -- connect, send a request, read the answer.

**Actually:** they do not compose. The sender opens a bidirectional
stream and drops the receiving half
(`peer.conn.open_bi().await.map(|(send, _recv)| send)`), while
`Responder::respond` writes the answer on that same stream. The client
therefore never sees it. `ApiDelivery` is not the missing half: it is
read from streams the *peer* opens, which is how a frontend receives
output on a connection it dialed -- server-to-server, not a caller
asking a question.

This is not a defect in either piece. `Transport` is the node's
endpoint, and the caller's shape -- one stream, request written, answer
read on it -- is implemented by the Go client
(`adapters/kine/client`), which is the client surface the Kine edge
needs. Nothing in Rust asks a node a question today: `coord-sdk` is
lifecycle and pooling and does not dial.

**Did:** the daemon's bind smoke test dials with quinn directly and
speaks the caller's shape, which is what the daemon answers on. The test
says so where it does it.

**Resolved (task-j10):** `Transport::request` is that method. It keeps
both halves of the stream it opens, writes the question, and reads the
answer back on it. `send` and `ApiDelivery` are untouched and keep their
meanings, because they are a different thing and not a broken version of
this one: output addressed *to* a node this side dialed.

Three properties are the reason it is a method rather than four lines at
each call site:

* The request is admitted under the destination and node budgets before
  a stream is opened, exactly as a reply is. A caller with many
  questions in flight would otherwise hand window after window to QUIC
  outside the caps the lane exists to enforce.
* The answer is read by the same bounded frame reader as everything
  else, so a response above its kind's class limit is refused as a bound
  rather than truncated and handed to a decoder.
* A question may only be asked on an API-class connection this side
  dialed. On an accepted connection the streams this side opens are
  output, read as a delivery at the far end, so a request written there
  would be answered by nobody.

There is no group to name: a group is what the lane's fair queue shares
capacity between, and a question owns the stream it is asked on.

**What an error means** is the part worth keeping straight. Only that
this caller did not hear back *here*. A timeout says nothing about
whether the node acted, so the invocation keeps its identity and stays
resolvable by it; dropping the future releases this caller's stream and
budget and asserts nothing about the command. The SDK says the same
thing in its own vocabulary -- `Outcome::Unknown`, then a
`ResolveRequest` by identity -- and `coordd`'s tests drive both halves
together against a real daemon.

## Genesis commits to a voter's key, and only a peer was checking

**Where:** `bins/coordd/src/membership.rs` (`place`),
`coord_membership::binder::PeerBinder`.

**Expected:** a node that holds the right name and incarnation is the
voter the configuration names.

**Actually:** genesis commits to the *key* as well, and `PeerBinder`
enforces it -- `is_current_voter_key` compares the presented
SubjectPublicKeyInfo against the manifest. A node holding some other key
starts perfectly well, because nothing it does alone checks it, and is
then refused by every peer it meets. That reads as a network problem and
is not one.

It surfaced as a test fixture whose manifest committed to placeholder
bytes. Every earlier test passed, because none of them connected
anything to the daemon.

**Did:** the daemon checks its own certificate against the committed key
at startup, before storage is opened, and says which is wrong. The
fixture commits to the real key, and a separate case holds the refusal.

**Revisit when:** a key rotation makes the committed key change while a
node runs. The check is at startup because that is where the answer is
knowable and cheap; a rotation that outlives the process is the
membership handoff's business (task-57), not this.

## The peer loop's open question: how a co-located voter receives a submission

**Where:** `coord-daemon/src/fanout.rs`, `bins/coordd/src/serve.rs`.
Not yet implemented; recorded so the decision is made deliberately.

A frontend fans a submission out to every committed voter. In the
reference preview the frontend and a voter are the same process, so one
of those targets is this node itself, and there are two ways to reach
it:

* **Over the wire.** The process dials its own peer listener. Its own
  certificate is a current committed voter, so the binder admits it, and
  nothing else in the stack needs to know. It costs a connection, a
  handshake and a copy of every submission, and it makes a node's
  ability to vote depend on its own network stack.
* **Locally.** `dispatch` recognises this node's replica and hands the
  submission to the local `Node` as `Event::Admitted`, skipping the
  wire.

The design anticipates the co-location (Section 6: "Never count an
identity twice, including when frontend and voter are colocated") and
requires that "role readiness and budgets remain separate even when
colocated" (Section 22). Neither settles the delivery path. What they do
settle is the safety property either way: evidence is counted by voter
identity, so a submission that reached a voter twice -- once locally and
once over the wire -- still yields one vote.

Local delivery looks right and is what the second sentence of Section 6
implies is normal. It is written here rather than done because it
changes what `Dispatched` reports (a target that was reached without
being sent to) and because "the frontend can vote for itself without a
network" is the kind of shortcut that should be a decision rather than
an implementation detail someone finds later.

**Resolved:** local in-process delivery, through the voter's normal
bounded ingress (task-j08). The frontend cannot vote; a co-located voter
can contribute its ordinary vote without a network hop, and requiring a
QUIC connection to itself would make a node's ability to vote depend on
its own network stack for no gain.

The constraints that make it a transport optimization rather than a
consensus shortcut are in the plan's task-j08 and hold in the code:

* The local destination is a capability the voter runtime owns, bound to
  the voter instance and its *committed* identity. `Ingress::new` exists
  only for a replica the configuration names as a voter and takes its
  incarnation from the configuration, so a process running no voter
  never has one, and a request naming a replica id cannot conjure one.
  `dispatch` re-checks on every submission, which is what makes a
  superseded runtime fall back to the wire.
* Both routes converge at `Voter::on_submission`, before anything
  protocol-shaped happens: the same bounded `FrameReader` with the same
  class limits, then the same `admitted_from_submit`, which mints the
  receipt only after checking the submitting role.
* The voter's evidence carries `PeerProvenance::from_local_voter`, built
  from its committed identity, and enters the collector's ordinary
  `on_evidence` path. There is no `self_vote` flag and no pre-counted
  acknowledgement, which is why one co-located voter is not a quorum of
  three.
* Delivery is a bounded mailbox the voter drains on its own turn, not an
  inline call. The remote fan-out happens before the local offer, so a
  full local ingress cannot hold up the voters that could have taken the
  frame.
* `Dispatched` says `queued_local`, `queued_remote` and rejections by
  reason. Nothing it reports implies a vote, durability or an applied
  command.

## Nothing writes the session row a command authorizes against

`coordd` can now carry a request from a caller through consensus,
materialization and back. The answer it gives is a *rejection*:
`ErrRejected { reason: SessionInvalid }`.

That is the correct fail-closed answer, and it is not a bug in the path.
The session row execution authorizes against is replicated state, and
the only things that write one are `coord-storage`'s test fixtures and
the bench driver (`bootstrap_session`). No production path establishes a
session, so no cluster this binary starts can execute a mutating
command.

It is separated out as **task-j09** rather than folded into task-j08,
because it is a different question -- how a verified binding becomes a
replicated session -- and because task-j08's own gate does not depend on
the answer: a request that is carried all the way to a replicated
refusal has been through every stage that matters here.

Two things in task-j08's acceptance tests were limited by it, and said
so where they were: the served-request test asserted the shape of the
answer rather than a mutation, and the restart test held that the same
invocation is answered the same way without holding retry resolution
from the durable record. Both now hold what the plan asks for --
task-j09 landed, and the sections below are what it turned out to need.

### What task-j09 needed, and what was decided

It was not a wiring job. `InternalCommand::ConsumeAdmission` existed and
wrote the row (task-18), but nothing replicated an internal command:
`plan_internal` and `build_internal_view` were reached only from tests
that applied straight to a store, and every production path from a
submission to execution was typed to a client request.

The task's own constraint decided most of the shape:

> the claims are verified outside replicated execution, the receipt is
> minted there, and **nothing about the session is asserted by a
> command's payload**.

That rules out the obvious implementation -- a `CanonicalOperation`
variant carrying an `AdmissionReceiptV1` -- because then the payload
would assert the session, the principal and the scope, and a payload is
exactly what a client controls. So `CanonicalOperation::ConsumeAdmission`
carries **nothing**: it names one action, and everything about the
session comes from the admission travelling beside the payload.

**The open question was what the receipt may carry**, and it was put to
the plan's author. The answer, which the implementation follows
literally:

> The trusted authentication/admission boundary may attest the
> principal, trust-rule ID and generation, scope ceiling, and
> credential-validity bound associated with a session, provided these
> are derived from verified credentials and configured trust -- not
> from the command payload. [...] The approved boundary is: the
> verifier attests who was authenticated, under which trust rule, and
> within what limits; the replicated state machine decides what session
> and permissions actually exist.

Six things follow from it, and each is a place the code says so.

**1. Attesting is not identity authority.** `AttestedEstablishment`
(principal, trust rule, credential deadline) is a *separate* shape from
`AttestedAdmission`, not three optional fields on it. A submission
receipt must not be *able* to carry a principal: if it could, every
principal that may submit would be one field away from being an
identity issuer, and the check that stops it would be a runtime
condition rather than a type. `coord-session` joins the
`VerifierToken::for_boundary` allow list because it is the
authentication boundary; consensus and storage do not, and do not need
to.

**2. Establishment is not ordinary admission.** `AdmissionPurpose` is
part of what the verifier attests, it is checked at the ingress against
the role's authority (`may_establish_sessions`, which is `Frontend`
only, versus `may_submit_for_clients`), and `Applier::apply` chooses
the planner by the *accepted admission's purpose* rather than by the
operation. A domain-scoped Kine collector can send a `Submit` and still
cannot originate an identity.

**3. The admission is part of what the command is.** `PayloadRecordV1`
carries it, so a replica that executed the command, one that recovered
its payload from a peer and one that replayed it from the journal all
execute the same command. `FastAck` and `SlowAck` carry its digest and
the command table binds it beside the identity, so two voters cannot
accept one command as different session-creation facts. The command
*identity* is untouched -- a retry under a rotated credential is still
the same command -- which is exactly why the facts had to be bound to
the acknowledgement instead.

**4. Expiry is an admission constraint.** `CredentialDeadline` is whole
seconds of the issuer's clock, checked once at the boundary. No replica
reads a clock while applying and recovery does not revalidate; a
command admitted before the deadline may finish after it, and what
denies execution later is an ordered retirement or revocation at its
own position.

**5. Current replicated policy decides.** `plan_internal` rechecks the
trust rule and its generation, refuses a consumed receipt, refuses a
session identity that already exists, and consumes any grant
commitments -- all in the one batch that also writes the session row and
the retry binding.

**6. The replication path was built, not bypassed.** The bind holds its
stream until the command is established, so no credential is usable
before the session durably exists.

### A domain has to trust something before it can trust anyone

Session establishment made a circularity visible that nothing had run
into before. A session exists only under a trust rule replicated policy
holds enabled; permission is allow-only and a fresh domain allows
nothing. So the first command that would write a trust rule or a
permission needs a session to be authorized, and that session needs the
rule.

`coordd init` therefore writes the domain's **genesis policy**: the
trust rule its configured issuer signs under (`[sts] trust_rule`) and
the permissions its genesis grants (`[[grant]]`). Every replica writes
the same rows from the same configuration, as it does the genesis
membership, and the batch carries no application base and takes no
execution position -- it is initial state, not an execution. Everything
after it is ordinary replicated administration.

The policy is written before the genesis pin, and the pin is the last
durable step of `init`. A store with no pin is refused by a start and
finished by `init`, so an initialization that stops anywhere before the
pin is finished rather than served half-made; the policy writes only
the rows the projection does not already hold, so finishing it twice
writes nothing twice. The other order left a pinned store with no trust
rule and no grants after a stop between the two, which every check took
for initialized and nothing would ever repair.

The identities in that configuration are row keys, so they are parsed
strictly: exactly 32 lowercase hex characters, or the node refuses to
start. A spelling that differed between nodes would be a different row
on each, and the divergence would surface as a session that exists on
some replicas and not others rather than as a bad configuration.

### A retry after a restart was new work to the collector

The last defect task-j09 found, and the one that was invisible until a
command actually executed.

The collector's retained results live in one process's memory. After a
restart, a client's ordinary retry of a command the cluster had already
executed was new work to it: it was proposed a second time, executed,
and the applier handed back the outcome **at the position the command
already had** -- which is not the position the restarted replica's
learner was waiting to fill. The replica halted with a position
mismatch and the caller got no answer at all.

Before task-j09 this could not happen, because every command was refused
at execution with `SessionInvalid` and a semantic refusal deliberately
records nothing under the retry key: there was no retained record to
hand back, so the second trip re-derived the same refusal at the next
position.

The fix is at the frontend, not in the learner: a request whose
invocation this domain already holds a durable record for is answered
from that record *before* anything is submitted, gated on the way out
exactly as a fresh result is. Loosening the learner instead was tried
and reverted -- accepting any outcome at or below the execution
frontier would have made a replica whose durable records were lost
accept re-proposed commands as already executed, which is precisely
what `a_deliberately_omitted_durable_record_is_detected` exists to
catch.

## A command that was never speculated was never released

Driving a real request through `coordd` found two places it could not
get to an answer. Both were invisible to every test that stopped short
of a whole request, and both are worth remembering for the shape of the
mistake rather than the fix.

**The release gate only released speculated outcomes.**
`Leader::applied` emitted `Effect::Established`, which the driver
deliberately does not publish (publishing it would disclose an outcome
before the release rule had admitted it), plus `release_ready()`, which
releases *tentative* outcomes from the speculation overlay. A comment in
the driver said that without speculation "a result is released on the
final path rather than the early one -- slower, never wrong". There was
no final path. A command the speculation companion declines -- one that
is not speculable, one over the overlay's budget, one whose authorized
view cannot be built -- executed, became durable, and left its caller
waiting for a disclosure nothing was going to assemble.

The fix is a release from `applied` when the speculative one was not
made, marked `speculative: false`. It rests on *more* evidence than the
early release: the command is committed, its whole prefix has executed
before it, and its result is materialized and durable. `AppliedOutcome`
carries the response bytes for it -- the digest sealed the result, but
the bytes are what a caller gets.

The existing test asserted that a declined command was "never released
early", which was true and also true of a command that was never
released at all. It now asserts released exactly once, not speculative,
not before execution, equal to what was established.

**An application outcome that changed no rows could not be recorded.**
The journal's `check_updates` refused an empty update set for every
record body. A protocol transition with no rows really is a record of
nothing, and is still refused. An application outcome is not: it carries
the position the command took, and a command that legitimately changes
nothing -- a rejection, a comparison that did not match -- still took
one. Refusing it failed the whole replica with `EmptyUpdates`; accepting
it without recording it would free the position for a successor and let
two replicas disagree about which command holds it.

The two faults compounded: the first request `coordd` ever served was a
policy rejection, which is exactly the command that changes no rows and
exactly the command the speculation companion cannot plan.

## A `Hello` declares the lane it opens, not the lanes the endpoint has

The first code in this repository to dial a peer from a real node found
that it could not: every dial was refused with `lane NotExactlyOne`.

`negotiate_outgoing` built its `Hello` from the endpoint's own
capabilities plus the lane being opened. That is right for an endpoint
whose granted capabilities are not lanes, and wrong for every real node:
a voter's endpoint grants control *and* bulk, a collector's grants
three, and a `Hello` carrying two lane capabilities is refused outright,
because a peer that saw two would have no way to tell which stream is
which.

It had never shown. The transport's own tests grant `[1, 2]`, which are
not lane capabilities, and the daemon's api endpoint only ever accepts.
Dialling is what exposed it.

The endpoint's other lanes are now filtered out of the outgoing `Hello`.
The regression test grants a voter's real lane set and requires the dial
to be accepted.

## Two planes, two connection-identity spaces

A `ConnectionId` is allocated per `Transport`. A node that serves an api
plane and a peer plane has two of them, so an api connection and a peer
connection can share a number.

One handler for both looked reasonable and was not: a peer link closing
at id 1 made the frontend forget a caller's binding at id 1, and a
caller's close was swallowed as a peer's. The planes have separate
handlers now, and which plane an event arrived on is carried from the
`select!` arm that produced it rather than inferred.

## A process that serves clients and votes is two principals

**Where:** `coord-transport/src/config.rs` (`ClientIdentity`),
`coord-daemon/src/identity.rs`, `bins/coordd/src/serve.rs`.

A node certificate binds exactly one role: `PeerBinder` refuses a
`Hello` that declares any role other than the certificate's own
node-identity URI. So a `coordd` running `role = "voter-frontend-..."`
holds a voter certificate and, with only that, cannot present itself as
a collector to anybody. A certificate binds exactly one domain the same
way: the URI names it, and a `Hello` naming another domain is refused,
since a cluster's domains share its issuer.

That matters because a submission is the *collector's*, not the
voter's. It carries admission claims minted for a client's session, and
`admitted_from_submit` admits it only from a role that may act for other
principals. Two ways out were available and only one of them is a
design:

* Let a voter submit on a client's behalf. That would give every voter
  the authority to mint admission claims for any session -- a second,
  weaker way into the protocol, which is exactly what the co-located
  route was written to avoid.
* Let the process present the credential of the principal it is acting
  as. A node certificate when it votes; a collector certificate when it
  submits. What it *serves* as is the node either way, because a caller
  validating this node's server certificate is talking to the node.

The second. `LocalIdentity::api_client` carries the credential the
endpoint presents when it *dials* an API-class peer, which the endpoint
already had the shape for: `client_tls[0]` and `client_tls[1]` were
always separate, one per class. The configuration names it as
`identity.collector_certificate` and `identity.collector_key`; naming
one of the two, or neither where the process serves clients and has
other voters to submit to, is refused at startup rather than at the
first request it could admit and then not deliver.

Nothing commits the collector certificate the way genesis commits a
voter's key. It does not need to: what it proves is that this domain's
issuer said this process may act as a collector, and the receipt is
still minted at the collector boundary on the role the certificate
carries.

## One listener, one plane, one ALPN

**Where:** `coord-transport/src/endpoint.rs`, `LocalIdentity::serves`.

Every endpoint advertised both ALPNs. The design says an address is a
hint and the planes negotiate different protocols, so a dialler that
guessed the wrong one of a node's two addresses fails to negotiate and
tries the next -- but with both advertised everywhere, it *succeeds* on
the wrong listener instead.

That is not a routing inconvenience. The two planes' events are read in
different places: `Domain::on_transport` serves the api plane and
`Domain::on_peer_plane` the peer plane, and each counts the other's
events as unserved. A submission that negotiated on the peer listener is
accepted, framed, delivered -- and then dropped, while its sender waits
out a deadline for an answer nobody will give.

A listener now offers only its own plane's ALPN, which is what lets
`EndpointV1::addresses` stay one unlabelled list. That answers the
smaller question left open by the previous note: the catalog does not
have to say which address is which plane, because dialling settles it.

## A collector's submission is a raw kind whose admission depends on who is asking

**Where:** `coord-types/src/wire_v1.rs`, `coord-transport/src/endpoint.rs`.

`Submit` is `0x0103`, in the API kind range, and its payload belongs to
`coord-collector` -- so `wire_v1::decode` does not know it, and
`read_request` closed the connection as malformed. The daemon's
`frame.kind == KIND_SUBMIT` branch could never be reached; the three
voters' links were up and every submission over them killed the link it
arrived on.

The session binding had the same shape and was already handled: an
enumerated raw kind, admitted by kind and version. A submission is the
second, with one difference. A binding may be opened by anyone -- it is
how a connection becomes authorized at all. A submission carries claims
minted for somebody else's session, so the stream is open only to a role
that may act for other principals, checked against the *bound*
certificate before the frame is read.

That rule now lives once, as `PeerRole::may_submit_for_clients`, with
`coord_collector::ingress::is_collector` delegating to it. Two copies of
"who may submit" is how the transport and the collector boundary come to
disagree, and the disagreement would be in the permissive direction at
whichever of them was updated last.

## A sender never asserts a receiver's incarnation

**Where:** `bins/coordd/src/serve.rs` (`addressed`).

`PendingSend.to` is a `PeerId`, and the machines fill its incarnation
with `ReplicaIncarnation::ZERO`. That is deliberate and documented on
the field: a sender does not know which generation of another node is
current, and what binds an incarnation is the receiver's own
certificate, checked when the link was bound.

`Transport::send` keys links by `(replica, incarnation)`, so passing the
open value through addressed a generation that exists nowhere and every
protocol frame came back `NotConnected`. The three voters held their
links, admitted submissions, produced evidence -- and no proposal, vote
or adoption ever left any of them.

The runtime resolves it against the committed configuration on the way
out, which is the same rule `fanout::dispatch` follows for a
submission's targets, and refuses to send to a generation the
configuration has replaced.

## A peer frame is framed by the transport, not by the machine

**Where:** `bins/coordd/src/serve.rs`.

`PendingSend.frame` is the consensus message's own encoding;
`KIND_PEER_EVIDENCE` is the transport's wrapper around it, and
`read_uni` refuses anything else. The daemon sent the bare message
(refused at the far end) and, on receipt, re-framed the payload before
handing it to the machine (`ProtocolMessage::decode` then failed on the
header). Two mirror-image mistakes that cancelled out in every test that
did not actually run two processes.

## Both ends of a peer pair dial, and both have to keep the same connection

**Where:** `coord-transport/src/endpoint.rs` (`Shared::survivor`).

A lane holds one connection. When a second arrives for the same link,
`register` displaced the incumbent and closed it -- "a redial replaces",
which is right for a client that reconnects and wrong for a mesh.

In a full mesh both ends dial, so each pair produces two connections and
each end sees one of them as an incumbent and the other as a newcomer --
*opposite* ones. Newcomer-wins is symmetric only in appearance: each end
closes the connection the other kept, both connections die, and both
sides go on believing they are connected because their own dial
succeeded.

It presented as a flaky three-voter test: whichever pairs happened to
collide lost their link, so a request sometimes found a quorum and
sometimes did not. The transport's own tests never saw it because they
dial one way, or one after the other -- with a gap, the second end has
no incumbent to choose against and there is no choice to get wrong.

The surviving connection is now the one whose *dialler* has the lower
replica identity. Both ends compute it from the same two identities, so
exactly one connection is closed. `LocalIdentity::replica` exists for
this and for nothing else: it is not an authority over anything, and an
endpoint without one keeps the replace-on-redial behaviour, which is
what an API endpoint (whose links are per-connection and never collide)
wants.

A consequence worth knowing: the dial that loses is closed, so its
caller sees an error for a link it now holds. "Reachable" therefore has
to mean *a connection is holding the lane* (`Transport::linked`), not
*my dial succeeded* -- otherwise a node reports a link it no longer has
and misses one it has only because the peer dialled.

## What the three-voter served request needed

Three processes, three committed certificates, real QUIC, and a request
the caller sends to one of them established by all three. It took two
pieces of routing and five defects, each of which is its own note above.

The routing:

* **A collector reaches a remote voter over the *api* plane**, as an
  API-class client of it -- the peer plane is voter-to-voter protocol
  traffic, and a `Submit` is not that. `CollectorLinks` dials each
  voter's api listener as `PeerRole::Frontend` on the unary lane, which
  is what gives `fanout::dispatch` a link to find. It shares the api
  endpoint rather than having its own, because a connection's direction
  already says which kind of peer is on it: a stream a caller opens is a
  request to serve, and a stream a voter opens on a link this process
  dialled is that voter's evidence.
* **A remote voter's evidence returns to the collector that
  submitted.** `Voter::origin_of` remembers which connection each
  command was admitted from -- bounded, oldest forgotten first, because
  a collector that submitted and vanished must not cost a replica memory
  for ever -- and `Domain::hand_to_collector` reads the command out of
  the evidence frame and sends it back there. Falling out of the bound
  costs a caller its evidence and nothing else: the command is
  established and durable by the quorum rule either way.

Not a shortcut for the co-located voter: it is reached through its
bounded ingress instead of a socket, and contributes exactly one voter's
evidence through the same collector validation. The three-voter test is
what says so -- one process holding one vote of three cannot answer a
caller by itself.

**Still missing:** there is no timer loop, so nothing retransmits and
nothing re-dials a link that dropped. Every message here is carried by
QUIC and arrives, and every link is established before the request, so
the composition holds; a cluster that loses a link mid-request does not
recover until something re-dials it. `Outbound::arm` and `cancel` are
counted as unserved, which is where that shows.

## A node's journal grows until something local decides it should not

The journal is the record, so nothing in the protocol ever tells a
replica it may forget a prefix. `C <= M <= J` says what *may* be
retired; what makes it happen is a node deciding to image its own
storage, and that decision is not a replicated one. Two replicas of the
same domain may publish at completely different rates, or one may never
publish at all, and every replicated result is the same either way.

So the trigger is a local setting -- `limits.checkpoint_after_records`,
the number of durable records a domain may hold past its baseline --
and the work happens between serving turns:

* `Domain::maintain` runs every turn and is almost always one
  comparison. `J - C` is a number the store already has; only crossing
  the bound spends any I/O.
* It is deliberately not counted as progress. A publication is not work
  a caller is waiting for, and a loop that treated it as progress would
  keep itself awake to do housekeeping.
* Nothing in the cycle can fail the node. A failed export, a refused
  pointer or a failed compaction leaves the previous baseline selected
  and the journal holding more history than it needs, which is the safe
  direction: the cost of not publishing is disk, and the cost of
  publishing something unloadable would be the prefix that proved it.
  Failures are counted and printed rather than swallowed -- a node whose
  checkpoints have been failing for a week is a node whose disk is
  filling.
* A failure raises the gap the next attempt needs. Without that, a node
  that cannot publish -- a full disk being the obvious way -- would
  attempt a complete export on every turn for as long as the condition
  lasted, which is the one shape of housekeeping that can make an
  incident worse.

`LocalBaseline` is the seam. Publishing needs the filesystem and the
image format, and the storage coordinator is deliberately ignorant of
both; the trait is implemented for `JournaledDomain` in
`coord-checkpoint`, which is the one crate that can see all five steps.
What it images is `M` and never `J`: a durable record the projection
still owes is an obligation this node has taken on and does not yet
hold, and an image claiming it would be a baseline missing what its own
pointer promised.

### The baseline is read before the projection is attached

`open_storage` reads `recovery_baseline` from the journal and *loads*
the image it names before attaching the domain, and refuses to start if
that fails. Two reasons, and the second is the one that matters:

* What the baseline answers is *which projection to attach* -- the live
  one, or a fresh generation installed from the image. Asking after
  attaching would be asking too late.
* An image this node published and can no longer load is the loss of a
  durable prefix. Discovering that at the moment a recovery needs it is
  discovering it at the worst possible time, so it is a startup refusal
  instead.

A `.pending-` directory is not an image. Stopping a node mid-write
leaves one, nothing selects it, and the next publication reclaims it
along with the superseded images.

**Still missing:** the export runs inline in the serving turn that
triggered it, so a very large domain pays its whole image in one turn.
Bounded, resumable export is task-j06's, and the trigger is a local
setting precisely so an operator can keep the bound low until it exists.
Installing a selected image into a fresh generation is written and
tested (`install_local`), but nothing on the serving path chooses to do
it yet: a node whose projection is intact attaches the live one, and
recovery *from* the image is what task-j05 qualifies under real faults.

## A promise is not a copy, and that is the whole floor protocol

Task-51 trims when every configured voter has acknowledged the same
checkpoint. Task-53 trims when a majority has *promised* about it, and
the difference between those two verbs is where all the difficulty is.

`CheckpointAckV1` says "I have these bytes". It was always documented as
possession and never as authority, and that turned out to be exactly
right: a certificate built from possession binds nobody. The holder
crashes, comes back with its old baseline, and votes from history the
cluster has already agreed to forget -- and every other voter's
acknowledgement was correct throughout. `CheckpointReadinessV1` says "I
have these bytes, and I will never again vote from below this boundary",
and it is durable before it is told to anybody, because a promise that is
not durable is not a promise.

Two rules make the rest work, and neither is obvious from the outside.

**A voter never promises about two checkpoints at one boundary.** That
single refusal, in one voter's own ledger, is what makes at most one
subject per boundary certifiable anywhere: two certificates would need
two majorities, and two majorities of one voter set intersect in a voter
that would have had to promise twice at one position. Without it the
bounded model finds two majorities certifying different state at the
same executed prefix in a three-voter configuration.

**A recovery reads promises, not certificates.** A signer promised before
any certificate existed and keeps the promise whether or not it ever saw
one, so the promises are the evidence that is actually guaranteed to be
there. `recovery_obligation` therefore refuses to answer from fewer than
a majority of distinct voters: that refusal is the protocol, not caution.
A narrower read can miss the highest floor entirely, and the replica that
missed it would vote from a discarded baseline while believing itself
current.

### What is deliberately *not* part of a floor

A ballot, and its leader. A floor belongs to a configuration and outlives
every term in it; requiring the leader would bind a durable cross-ballot
fact to a leadership that changes underneath it, and it would buy
nothing, because the intersection that makes discovery work is between
two majorities of the same voter set and those intersect whoever leads.

### What task-51 keeps

Everything after the floor exists. `ActivatedFloorV1::trim_floor` yields
the same `TrimmedFloorV1` the all-voter path publishes, so the fence, the
bounded survey, the pinning rules and the deletions are one
implementation with two ways of authorizing it. The all-voter path is
untouched and still available; what a deployment chooses between them is
an availability decision, not a correctness one.

**Still missing:** nothing proposes candidates or collects promises over
the wire yet, so a floor is certified from readiness a caller already
has. Wiring the prepare round into the peer plane, and fetching the
checkpoint a `RecoveryObligation::Install` names, are the parts task-57
and the membership workstream need and are not yet built.

## The dangerous part of a membership change is the coordinator dying

A sealed handoff is a long operation with a single driver, and the
failure that matters is not the driver crashing -- that is expected --
but the replacement believing the wrong thing about how far the last one
got. Everything in `coord_consensus::handoff` is arranged around that
one sentence.

`Evidence` has no lifecycle label and deliberately no place to put one.
Every field is a record some replica made durable: stances, terminal
reports, the certificates, installations. `resume` returns a stage only
when one of those justifies it, and the order it checks them in is by
how far the transition demonstrably got -- highest first, because a
later record implies the earlier ones happened and the reverse is never
true.

Three things are structurally impossible rather than checked for:

* **A fence cleared by a retry.** A voter records one stance per
  transition and never reverses it, so a seal and a cancellation cannot
  both certify. `resume` has no path from any fence back to `Stable`:
  not a partial one, not one whose transition was later cancelled
  elsewhere. The voters that sealed will not vote in the old
  configuration again whatever a coordinator decides, so a coordinator
  that returned to `Stable` would be describing a cluster that cannot
  serve.
* **A second successor.** The terminal certificate is selected after the
  seal by a majority of the old voters agreeing on one root. Two
  selections need two majorities, which intersect, and the intersecting
  voter reported one root.
* **Terminal state without a fence.** `select_terminal` takes a
  `SealCertificate`, so there is no selection before the fence. This is
  the subtle one: before sealing, an old voter can still accept work, so
  what it reports as terminal is a state the old configuration may
  already have moved past. An applied KV view, a closed frontend or a
  vanished client is not a fence.

### A fence belongs to the configuration, not to the transition

The model found this. A voter that sealed for transition B is fenced,
and a coordinator driving transition A that only collected A's stances
would see nothing and resume as if the domain were idle. So
`stances_of` is deliberately unfiltered and `resume` refuses with
`FencedByAnother`: the domain permits one transition at a time, and the
recorded one is the one that must be finished. A cancelled transition is
different -- it releases the domain, and a voter that cancelled may
record a stance for the next one.

### What the model does and does not say

Every assignment of a stance script to each of three old voters, crossed
with five points at which the coordinator can die: 1715 worlds, all
eight stages reached. The invariants are checked against everything that
was ever recorded, not against whatever the rows hold at the end -- a
certificate formed from an earlier row does not stop existing when the
row changes, and a model that only looked at final state could not tell
a rule that forbids clearing a fence from one that clears it quietly.

**Still missing:** this is the model, not the implementation. Where
stances live, what the terminal root is computed over, how a successor
is staged and how any of it travels between nodes are task-55, task-56
and task-57. Nothing here is a proof; it is a regression of the rules
and of the five counterexamples they exist for.

## A seal is a promise rule applied to a fence

Task-55 turned out to need almost no new machinery, which is the useful
finding: sealing a configuration is the *same shape* as promising a
ballot, and the places it differs are exactly the places it must.

The same: the row is persisted first, and the report is published
through the logical outbox requiring that row **and** every batch
submitted before the cut. That is the Section 4.8 rule, and it is what
"work learned immediately before sealing survives even with a delayed
response" means operationally -- a report built before the outstanding
batches resolved would omit an obligation this replica had already taken
on, and an initiator counting a seal whose row was not yet durable would
be counting a fence a crash could remove.

The differences, and why each one is the way round it is:

* **A promise is about one ballot; a seal is about all of them.** Once
  the row is there, `on_new_leader` refuses ballot 1, ballot 2 and
  `u64::MAX` alike. A higher ballot is not an exception to a fence; it
  is the thing a fence exists to stop.
* **A promise moves up; a seal does not move.** There is no method that
  clears one. Not on a timeout, not on a missing reply, not on a retry
  from a competing initiator, and not by recovering without it --
  `recover_sealed` takes the row, and a replica that reads no row simply
  has no seal, which is a different fact from the transition having been
  cancelled. A cancellation is a quorum's fact (task-54); one replica's
  absent row is not evidence of one, and nothing here turns it into any.
* **A failed row is an answer, not a cancellation.**
  `PromiseOutcome::SealFailed` says this replica did not fence and may
  be asked again. Silence would have been the dangerous shape: an
  initiator that could not tell "refused" from "no reply" would be
  tempted to infer one from a timeout.
* **A promise ends one ballot's voting when a higher one takes over; a
  seal ends the current ballot's too.** Refusing new ballots alone would
  leave the ballot already being served running, so `Leader::is_leading`
  and the follower's `may_vote` both read the seal, and a leader or
  follower recovered from the row proposes, adopts and acknowledges
  nothing. The fence starts at the cut, while the row is still in
  flight, because the report was built over the batches outstanding at
  that moment and a vote cast after it is one the report does not show.
* **The cut is every batch, not every proposal.** The leader writes a
  proposal's ACCEPT row in a batch of its own, in the same turn the
  proposal batch becomes durable, so the leader's cut is its proposal
  batches together with every batch its durable ledger still has staged.
* **A retry is the same row.** A second request for the recorded
  transition while the first row is in flight writes the same record
  under another barrier and keeps both in flight; the first to land
  seals, and a copy that fails reports `SealFailed` only when no other
  copy landed or is still pending.

### Where the row lives, and why that tag

`protocol_v1` keys are `epoch || tag || rest`, and the seal takes tag
`0x04` -- immediately after the Sync tag. That is not arbitrary: a trim
step surveys an epoch's rows up to and *excluding* `SYNC_TAG + 1`, so
the floor epoch's own seal is outside every step's range by
construction rather than by a rule someone has to remember. An earlier
epoch's seal is inside the range and is retained deliberately, for the
same reason a promise row is: a forgotten seal is an old configuration
serving again.

**Still missing:** the coordinator side. `SealRequest` is handled by
both machines and `Sealed` is carried, but nothing yet drives the
request to a quorum, counts the reports into a `SealCertificate`, or
does anything with the terminal state afterwards. Selecting the terminal
certificate is task-56 and activating the successor is task-57; task-54
already says what each of those may conclude.

## Make the disagreement impossible rather than detectable

The terminal certificate binds everything the successor inherits into
one root: the closed boundary, the shared checkpoint root of the common
state, a digest of the selection at the seal cut, the floor lineage, and
the exact successor incarnations. That last one is the interesting
choice, and it is what the acceptance criterion "racing successor sets
cannot both obtain authority" turns into.

The alternative design is a certificate that names the successor beside
the state and a rule that checks the two candidates agree. That rule has
to live somewhere, be called on every path, and be right about what
"agree" means. Binding the successor into the root instead means two
coordinators proposing different successors produce different 32-byte
roots, so the old voters' reports simply do not form a majority for
either -- `MixedTerminal`, from the same code that rejects a disagreement
about the KV boundary. There is no successor-comparison rule to forget
to call.

The same reasoning covers the rest of the acceptance list. "Partial or
mixed-root evidence rejected" is not a check on partiality; it is what
happens when a majority cannot be found for one root. "Latent old
completion remains represented" is not a scan for stragglers; the
closure digest covers the selection, so a terminal state that dropped a
command chosen immediately before the fence is a different terminal
state and no majority reports it.

### Stability across a restart is a property of the row

`publish_certificate` accepts the identical certificate and refuses any
other for the same transition. That is the whole of "selection stable
across restart": a replacement coordinator that recomputes -- from a
different subset of reports, or at a different moment -- writes the same
bytes or is refused. It cannot produce a second destination, and it does
not need to know whether it is the first coordinator or the fifth.

**Still missing:** nothing asks the old voters for their
`TerminalStateV1`s and nothing gives the successor the state the root
names. The certificate is the decision; carrying it out is task-57.

## Recovering every phase means never remembering which one you are in

The handoff test that matters runs the whole transition over a store and
kills the coordinator after every durable step. What makes it pass is
that the loop never tracks where it is: the stage comes out of the rows
each time, through `LocalEvidence::read` and task-54's `resume`. Sealed
alone resumes at terminal recovery; a published certificate at
installing; one installation of three still at installing; two at
activating; the published activation at served.

That shape is worth the trouble because the alternative -- a coordinator
that knows its own phase -- is correct exactly until it is replaced, and
being replaced is the situation the whole protocol exists for.

Two rules keep the phases from being forgeable:

* **An installation record comes from a receipt, on the installing
  store.** `record_install` takes the `InstalledCheckpointV1` of the
  install that produced it and requires its verified root and boundary
  to be the certificate's, and the installer's replica *and*
  incarnation to be the certificate's entry, so an obsolete incarnation
  cannot claim its successor's slot. The receipt is node-private and
  names no replica, so that identity is the caller's statement;
  `record_local_install` is the form a driver uses, reading the
  identity from the installing store's own `meta_v1` and the receipt
  from the same store, so one receipt is one record for the replica
  that performed the install and cannot be relabelled as a majority. A
  replica cannot write one for state it does not have, and "the new
  quorum installs identical terminal state" is then a fact about what
  is on the disks, not a message anybody sent.
* **The successor set comes from the certificate.**
  `activate_successor` reads it out of the certificate rather than
  taking it as an argument, so there is no call site that could activate
  against a different successor than the old quorum certified.

`publish_handoff_activation` accepts the identical activation and
refuses any other, so a coordinator retrying after a lost reply is a
no-op rather than a second grant of authority. The same pattern as the
terminal certificate, for the same reason. It takes the certificate as
well, and refuses even a first publication whose transition or root is
not the certificate's or whose installers are not a majority of its
successor: the row is what `resume` later reads as `Served` without
recounting, so it must not be publishable from an activation assembled
by hand rather than by `activate_successor`.

**Still missing:** the wire. Nothing asks the old voters for their
terminal states, moves the checkpoint to the successor, or tells a
replica to install. Every durable decision of the handoff now exists and
is recoverable; driving it between nodes is the membership workstream's
(task-m03), and task-58 onwards is what the successor's credentials have
to look like for any of it to be safe in the field.

## A credential's end has to reach the connection it opened

task-58 is the node-credential lifecycle: proactive renewal with
jitter, bounded overlap during a rotation, warm-session expiry, staged
CA rotation, the committed key/generation replacement, and the
operator-facing `coordd inspect`. Most of it is arithmetic in
`coord-node-issuer::lifecycle`, and the arithmetic is uninteresting
except for what it refuses to have: there is no `Renewal` variant that
means "serve anyway". Availability during an issuer outage is bought by
turning due at two thirds of the lifetime, not by softening the
deadline, and `an_issuer_outage_is_survivable_until_the_deadline_and_never_past_it`
walks the whole outage hour by hour to show the window is real and that
it closes.

The part that needed building rather than computing is the connection.
Certificate validation happens once, at the handshake. A connection left
alone outlives the credential that made it, and then renewal, rotation
and revocation all stop reaching the peer that already got in -- the one
peer they most need to reach. So `IdentityBinder` gained
`expires_at(certs)` and `Limits` gained `max_connection_age`, and the
transport closes a connection at the earlier of the two with
`CloseReason::Expired`.

Asking the *binder* rather than parsing the certificate in the transport
is the deliberate part: the component that decides a credential is
acceptable is the one that says how long it stays so, and a second
implementation of "when does this end" would be a second set of rules
with the weaker one deciding. The default returns `None`, which leaves
the age cap -- a weaker bound, never an absent one.

Expiry is not a refusal. Both ends hold the same deadline, so which one
closes first is a race; what is not a race is that the peer reconnects
immediately under whatever it holds now and is admitted on that. A
transport test asserts exactly that, because a close that fenced the
node would be a much worse bug than one that did not happen.

### One rule for "is this credential the voter's", named cases

`Membership::classify_credential` replaced an open-coded pair of checks
in the peer binder. It returns `Renewal`, `UncommittedKey`,
`RequiresCommit`, `Stale` or `NotAVoter`, and the binder binds exactly
`Renewal`.

The distinctions do not go on the wire. A refused peer learns that it
was refused, which is the right amount to tell it: "your key is not the
committed one" and "the configuration moved past you" are facts about
this cluster's membership, and a caller that could enumerate them could
map the fleet. They surface instead on the node itself, through `coordd
inspect`, because replacing a node is done there.

That placement had a bug worth recording. `inspect` was first wired
*after* `membership::place`, which refuses to continue when the
committed configuration does not name this certificate as a voter --
which is precisely the state an operator runs `inspect` to understand.
The operator-facing answer to "why is this node not voting" has to be
available exactly when the node cannot serve, so `inspect` now runs
before placement and starts nothing: the test asserts no store and no
journal are created, because a node whose credential is wrong must be
inspectable without first being repaired.

### An authorized replacement keeps the disk, and that took three layers

"Preserve journal shard/checkpoint and epoch metadata across authorized
replacement" is one line of the acceptance criteria and was the whole
cost of the task. A voting-key replacement is a committed configuration
transition for the *same* replica: its projection, its journal and its
checkpoints are what the new generation has to come back on, and
refusing them would make every authorized replacement a restore from
nothing. Three separate fences were each keyed on the incarnation.

**The store manifest.** `Generation::adopt` advances the stamp under the
root lock, forwards only; a root stamped *past* the presented generation
is the cloned- or restored-disk case and stays refused, which is the
same stamp read in the other direction.

The first version also wrote the new stamp into the projection
database's identity record, and that was wrong in a way worth keeping a
note about: a redb write transaction commits whatever the previous run
left uncommitted, so the materialized frontier jumped past the journal's
durable head and `attach` quarantined the domain -- the exact shape of a
lost prefix, produced by an operation meant to preserve one. Nothing may
write to the projection outside the journal-first path. The record
therefore keeps naming the generation the database was created under,
and `open_existing` accepts a record that *lags* the manifest and never
one that leads it.

**The journal stream.** `StreamKey` carries the incarnation, and
task-j01's rule was "a new incarnation gets a new stream". That rule is
right for a replica that arrives without durable state and wrong for one
that keeps it: a fresh stream leaves the projection materialized past a
journal head of zero. `StreamAllocator::adopt` re-keys the existing
mapping -- same identifier, same shard, same domain, strictly later
generation, only onto a key that owns no stream -- and
`JournaledStore::adopt_stream` persists it before use. Design Section
17.3.1 now states this; it is an extension of j01's rule, not a
contradiction of it, and the high-water mark never moves because nothing
is allocated.

**The record guards.** A carried-forward stream holds a prefix written
at the old generation and a suffix at the new one, which three guards
rejected. They now agree on one rule: the *mapping* says which
generation the stream currently serves, so appends are verified against
that (not against the stream's first record), and read and replay
verification accept a non-decreasing generation bounded above by it. A
record from a *later* generation than the mapping is still refused --
that is a stream that has moved past this node.

The provenance is not blurred by any of this. Every record carries the
incarnation that wrote it; what changed is that a stream may contain
more than one, which is exactly what "the same replica, re-keyed" means.

Each of the three layers has its own negative control, and each
reproduces a distinct failure: remove the manifest fence and the
cloned-disk assertion fails; pin the append guard to the stream's first
record and attach fails with `IncarnationMismatch`; pin read
verification and the recovery baseline fails to load; pin replay and the
owed suffix is refused. The end-to-end `coordd` test runs a node,
replaces its key, and asserts the same invocation gets the same command
identifier and the same outcome afterwards -- and then puts the retired
credential back and asserts the node refuses to start and `inspect`
names it `state=stale committed=2 presented=1`.

### The genesis pin stays strict, so a replacement waits for its path

The genesis pin (task-43-compose) and the replacement above collided: a
replacement here was committed by handing the node an edited
`genesis.json` whose voter entry moved to the next incarnation with its
new key, and the pin quarantines any manifest but the one the node was
initialized under. A stopgap that let the pin admit a "forward move of
existing voters" was tried and reverted. It changed voter keys under an
unchanged epoch, while the design binds exact voter incarnations to the
epoch and names key replacement a committed lifecycle transition
(Sections 10.5, 20.4); it was per node and unauthenticated, since the
manifest is read as plain JSON and whoever can write the file could
rotate a key on that node; and its re-pin wrote to the projection before
`attach`, the shape the identity-record note above records as wrong.

So the pin admits nothing, and the two end-to-end replacement tests are
marked pending the committed reconfiguration path. What they drove
stays: adoption is still reported as pending by `open_storage` and
carried out by `Opened::attach` after the pin has been checked, stream
first and manifest second, and
`store::tests::an_adoption_stopped_between_its_two_writes_finishes_on_the_next_start`
stops a real adoption between those two writes and shows the next start
finishes it. Swapping the two writes makes that test fail, which is the
regression it is there for; the end-to-end test that obstructs the
checkpoint directory stops only after both writes.

A gap the pin does not cover: nothing in `coordd` verifies the
manifest's signature (`verify_genesis` has no caller), so `init` pins
whatever file it is handed. With a strict pin that is a bootstrap-time
gap only, and it is recorded in the task-58 plan entry. The task-43
follow-up at the top of the stack closes it; see "A pinned genesis
nobody had signed" below.

## A restore is the one operation that is allowed to lose things

task-59 is backup, restore and the disaster-recovery runbook. Almost all
of it is refusals, and the refusals are the deliverable: the code that
carries out a restore is a variant of the task-50 install, while the
code that decides whether one may happen is new and is where every
acceptance criterion lives.

The shape is `plan_restore` (a pure decision, reads no store, writes
nothing) and `restore_shared` (carries out exactly the decision). They
are separate so a rehearsal can take the decision and print it --
`coordd restore --plan` -- which is what makes "rehearsals obey explicit
policy" checkable rather than aspirational.

### Four things a restore must not be allowed to be

* **Ordinary recovery.** The restored store is stamped with a
  *successor* cluster identity. Restoring under the source identity is
  refused outright, because callers hold promises made by that name and
  a rewound history behind it would satisfy them incorrectly rather than
  visibly failing.
* **Unfenced.** A restore is safe only once the old cluster cannot still
  be serving, and nothing in this system can establish that: the old
  voters may be partitioned from the operator and perfectly healthy.
  `FencingAttestationV1` is therefore a *record* of an out-of-band
  action, bound to the exact abandoned cluster, the exact successor and
  the exact backup. It is not the fence. What it buys is that skipping
  the isolation has to be a deliberate false statement rather than a
  step somebody forgot, and the runbook says so in those words.
* **A different artifact.** Section 17.16.1's three artifacts are not
  interchangeable, so `Artifact` is an explicit argument and anything
  but `Shared` is refused. A local checkpoint is one incarnation's
  obligations; an observer snapshot may not even be full MVCC; neither
  is a cluster, and neither recreates a voter's local state.
* **Zero-loss.** `RestorePlan::rpo` states the boundary and when the
  snapshot was pinned, and `coordd` prints it before anything is
  decided. The recovery point is the number an operator reconciles
  against callers.

### What "never reuse stale voting authority" turned out to mean

Concretely: the restored store holds no `config_v1` row and no
`policy_v1` row. The configuration rows name the old cluster's voters
and their keys; the policy rows are the authorization decisions made
under them. Carrying either would leave the abandoned cluster deciding
things here. Membership comes from the successor's own genesis
(task-42), and `coordd restore` writes the successor's genesis policy
afterwards exactly as `init` does, before the successor's genesis pin,
so a restore that stops before the pin is refused by a start and
finished by `init` rather than served without a policy.

The execution frontier goes the same way. The position and the KV
revision continue, so the new cluster's own history is not rewound
within itself, but the configuration epoch is the *successor's*: the
donor's epoch belongs to a configuration this store deliberately does
not hold.

Leases needed one more step than dropping. A key attached to a lease
whose record is gone would be held forever by an authority that cannot
expire it, so `restore_shared` decodes each restored `kv_current_v1`
row and clears the attachment, counting them into the receipt. Retries
go the other way and are kept: dropping a retained result turns a
caller's retry into a second execution, which is worse than a stale
answer.

### Where the rows are allowed to be written

The restore writes a whole store's worth of rows directly into an
engine, which is precisely what task-58 established must never happen.
The difference is the window: `store::open_storage_with` runs the
restore after the generation is created and *before* it is attached to
the journal, so there are no frontiers yet to violate. That is the same
window the catch-up install has always used, and naming it explicitly
in the storage helper is what keeps it from being reinvented somewhere
it does not hold. Afterwards the projection attaches normally and every
subsequent write goes through the journal.

### The runbook is part of the deliverable

`docs/operations/disaster-recovery.md` is where the isolation step
lives, because the isolation is not code. It names three concrete
actions (revoke at the issuer and let the short-lived leaves expire;
take the addresses away; stop the nodes) and it says what a restore is
not, in the same words the refusals use. A rehearsal that skips the
isolation or restores in place is rehearsing something else -- and both
are refused, so the rehearsal will say so.

## A version is a local fact; a capability is not

task-60 is upgrades, and the useful thing it forced was noticing that
"what version is this" and "what can this cluster do" are two different
questions with two different answers, and that running them together is
how upgrade bugs happen.

**A format is local.** A binary either reads some bytes or it does not,
and nothing about that needs agreement. `coord_types::formats::Format`
is the registry: nine independently versioned formats -- command
identity, wire frame, journal record, journal metadata, store schema,
the two checkpoints, backup, adapter -- each with a decoder window,
which is the range this build reads and the one version it writes.

The separateness is load-bearing rather than tidy. The pair that
matters most is `Command` and `Wire`: an upgraded transport that changed
a retry identity would silently re-execute callers' work, so they are
two entries with two numbers and a test that asserts they are not the
same one.

What made the registry worth having rather than a document is that the
constants elsewhere are now *defined from* it -- `MANIFEST_FORMAT`,
`JOURNAL_RECORD_FORMAT_V1`, `SHARED_CHECKPOINT_FORMAT_V1`,
`logical_v1::SCHEMA_VERSION` and the rest are `Format::X.current()`.
A registry that was only checked by a test could drift for exactly as
long as nobody ran the test; one that is the definition cannot drift at
all.

The window replaced an equality check. `StoreManifestV1::decode` used to
require `format == MANIFEST_FORMAT`, which is right today and wrong the
moment a release wants to read its predecessor's stores. Now it asks
the window, and a version outside it is refused in the direction it is
outside: below is a retired format, above is one something else wrote,
and neither is guessed at.

**A capability is not local.** A feature changes replicated behaviour or
writes durable state every voter must interpret, so `coord_consensus::
feature` activates one only when *every* configured voter has reported
support -- not a majority.

That asymmetry is the thing I would want a reader to take away. A
majority is right for deciding something, as `floor::activate` does,
because the minority can be caught up afterwards from what the majority
holds. It is wrong for activating a capability, because the minority is
not behind: it *cannot* do the thing, and no amount of catching up
changes that. The same reasoning is why task-51's trim floor needs every
voter.

Three smaller rules fall out of it, each with its own control:

* **Silence is never assent.** A voter that has not reported supports
  nothing, because the silent voter is exactly the one that might be an
  old binary.
* **A report may grow and never shrink.** The only honest way to stop
  supporting a feature is to stop being a voter; a cluster that let a
  report shrink could activate something and then find a voter claiming
  it never had it.
* **An unknown active feature is a refusal, not a smaller set.** This is
  the one with a real trap in it. `ActiveFeaturesV1::features` refuses
  an identifier it does not recognize rather than skipping it, because
  the value feeds the rollback guard: a build that quietly dropped the
  feature it could not name would conclude it may serve precisely when
  it may not.

The guard itself is in `coordd`'s store opening, before the domain is
attached and long before the node could vote, and it names the feature.
"This node is too old for this cluster" is an answer an operator can
act on; a failure three steps later is not.

### The migration is the install lifecycle with one difference

`coord_storage_redb::migrate` stages a replacement generation, rewrites
every row into it through a declared `SchemaMigration`, and activates --
and activation is the only step that writes `CURRENT`, so an
interruption anywhere earlier leaves the previous generation selected
with its rows intact. The test interrupts at each activation step and
checks exactly that. The replaced generation stays on disk; reclaiming
it is `prune_unselected`, deliberately separate, so an operator can
still fall back by hand.

The one difference from an install is obligations. `InactiveGeneration::
stage` refuses a selected generation that holds `protocol_v1` rows,
because an install replaces a learner's state and a promise is not
something to be replaced. A migration rewrites this node's *own* state,
so `stage_migration` permits them and the rewrite copies them forward;
dropping them would be the amnesia every other rule in the system exists
to prevent.

`rewrite_into_new_generation` is public, which is worth explaining. The
version gate in `migrate` has nothing to accept until a second schema
version exists -- every window is one version wide today -- so a rewrite
reachable only through the gate would be code that had never been
executed. Exposing the mechanism lets the test drive the real path, with
`migrate` as its gate rather than its only door.

### What is deliberately impossible

There is no downgrade anywhere in this task: nothing lowers a format,
nothing deactivates a feature, nothing converts between engines, and
nothing rolls a live voter back to a savepoint. Rollback before
activation is running the old binary, which is what the coexistence
half is for. Rollback after activation is a restore (task-59), with
everything that costs -- which is the honest price of a one-way step,
and stating it is better than a mechanism that pretends otherwise.

## A metric that says nothing is better than one that says zero

task-61 is the observability surface, and the interesting part was not
what to measure — design Section 22.3 lists the stages — but what to do
about everything a given node does not measure.

The default answer in most systems is zero, and zero is a lie an
operator acts on. A dashboard showing zero commit latency during a
storage outage reads as "everything is fast". Zero headroom against an
unconfigured bound reads as "full", which is exactly backwards. Zero
fan-out latency on a frontend reads as a healthy voter, on a node that
does not vote.

So every reading in `coord_daemon::metrics` is a `Measure`, and an
absent one carries the reason:

* `NotThisRole` — a frontend has no journal, an observer casts no vote.
* `NoSamples` — instrumented, nothing observed yet. A stage nothing has
  passed through is not a fast stage.
* `Quarantined` — any reading would describe state the node has stopped
  trusting.
* `NoBound` — there is no configured bound to have headroom against.
* `NotInstrumented` — the node has the thing, but nothing in this
  process records it, so any count would be one nobody took.

Those five call for five different operator responses, and none of them
is the response to a zero. Writing them down turned out to also settle
an ambiguity in the snapshot: a stage a role *has* but has not exercised
reports honest zero counts with an unavailable latency. "Nothing has
happened here" and "this does not exist here" are different statements,
and now they look different.

The fifth reason came from the first review of `coordd`'s snapshot. A
recorder that every stage reports from, but that only some stages feed,
prints observed zero counts for the rest -- a voter that had just
served a write reported zero journal and materialization work. So a
`Recorder` is built knowing which stages its owner records
(`Recorder::instrumenting`), and `coordd` records admission where the
frontend decides a caller's frame, and the journal and materialization
where the voter's node flushes a round and applies a command. Every
other stage, and every lane count and wait, is `NotInstrumented` until
something measures it. Which stages are instrumented follows what runs
in the process, not the role set: an observer journals and
materializes its own storage, so those stages apply to it, but only a
voter's node records them, and a process with no voter reports them as
`NotInstrumented` rather than as the observed zeroes the review found
again for frontend-only and observer-only daemons.

### Bounded labels have to be bounded by the type

The rule is "no keys, tokens or unbounded IDs as labels", and the
tempting implementation is a `HashMap<String, String>` plus a
convention. A convention is one careless `format!` away from a
cardinality explosion and a data leak in the same line.

So there is no string map anywhere in the module. A series is broken
down by `Stage`, `Lane` or `ShardIndex` and by nothing else, each a
frozen enum or a checked integer. `ShardIndex::new` refuses an index at
or beyond `MAX_REPORTED_SHARDS`, so a node with more shards than that
aggregates rather than growing a series per shard.

The domain identity is deliberately *not* a label, which is worth
stating because it is the one that looks safe. A per-domain series on a
multi-tenant node grows with the tenants, and it also discloses which
domains exist — Section 13's point that a scalar revision leaks
aggregate activity applies to the label set too.

The same reasoning is why the snapshot needs no redaction pass. Every
field is a number or a frozen enum, so the secret scan finds nothing —
not because something filtered it, but because nothing of that kind was
ever recorded. The test asserts that directly: no credential-shaped
substrings, and no alphanumeric run longer than twenty characters,
which is what an identity, digest or key smuggled in as a label would
look like. The `coordd` test runs the same scan over the real startup
line, and its negative control — formatting the domain identity onto the
end of that line — trips it immediately.

### Three numbers that a single "write latency" would destroy

`Durability` keeps `sync`, `commit_return` and `backpressure` apart, and
the test shows why with a device that is fine and a queue that is not: a
fast sync with a slow commit-return means the queue is the problem, and
a slow sync with little backpressure means the device is. One combined
figure answers neither question, and would blame the disk in the first
case.

Backpressure especially is not slowness. It is the system declining
work, and a node that declines work is behaving correctly — folding it
into a latency makes correct behaviour look like a fault.

`Frontiers` splits the same way: `J`, `M` and `C` are three positions,
and `unmaterialized` (`J - M`) and `unreclaimed` (`M - C`) are the
derived numbers that say whether a node is keeping up with its own
durable log and what a reclamation would still have to replay. A single
"storage position" hides both.

### What the concurrency test does and does not prove

`Recorder` is atomics only. What guarantees that a diagnostics reader
cannot stall a voter is that there is no lock in the type — nothing to
take, so nothing to hold.

The test cannot prove the absence of a lock; a `Mutex`-based recorder
would pass it. What it shows is the behaviour that absence produces: a
reader taking two thousand snapshots never starves a concurrent writer
and never observes more completions than entries. The test's doc comment
says exactly that rather than claiming the stronger thing, because a
test that overclaims is worse than one that is honest about its reach.

It also found two things, once it was run often enough.

The second half of its claim was not true when it was written: the
reader loaded `entered` before `completed`, and both were relaxed, so it
could take an entry count from before an operation started beside a
completion count from after it finished and report more completions than
entries. Reading the counters in the other order is necessary and not
sufficient -- relaxed operations on separate atomics give a reader no
ordering at all. The completion counter is now the writer's last store
for an operation and carries release ordering, and the reader acquires
it first; everything that operation wrote is then visible, and every
counter read afterwards is read no earlier than the one it can never be
smaller than.

It is a small lie and a bad one. An operator who reads "more finished
than arrived" cannot tell a reporting artefact from a double count, and
the whole point of this module is that a reading means what it says.

The second was in the test. It asserted that the writer had run
alongside the readers, and on a loaded machine -- eighty-five tests in
parallel -- the reader could finish its two thousand snapshots before
the writer thread was scheduled at all. That is not a defect in the
thing under test and not a reason to drop the assertion: a run where the
two never overlapped shows nothing about either of them. The test now
waits for the first write before it starts reading, so the overlap is
established rather than assumed.

### Why the fixtures had to leave the test binary

Every fixture the project had lived inside a test binary. That is right
for a test and useless to a certification run: an API server, a Go Kine
build and a benchmark that runs for minutes all need a domain that
outlives one `cargo test` process, and none of them can construct one.

So `crates/coord-harness` writes a real domain into a directory —
authority, per-node voter and collector credentials, a genesis that
commits the key each node will present, one signed endpoint catalog, the
issuer's published keys and a strict `coordd.toml` per node — and then
starts every committed voter, waiting until each is actually serving.
Every committed voter, because a three-voter genesis with two processes
running is a quorum the domain does not have, and a suite that ran
against it would be measuring something nobody deploys.

The daemons are unchanged and unhelped. They run the production startup
checks against this material and refuse it the moment it stops agreeing
with itself, which is what makes a harness bug look like a harness bug
instead of like a result.

### The one place the harness is not the real thing, and why it says so

The credential endpoint signs a real ES256 service token with the
domain's configured issuer key on presentation of any non-empty
assertion. It is not an identity provider and its own documentation says
so in the first paragraph.

The reasoning is about what a failure would mean. What task-48 certifies
is the storage edge; the token exchange is task-35 and task-36's, and it
has its own tests. A real identity provider in the certification run
would add a second thing that can fail without testing the edge any
better, and a red run whose cause is ambiguous is worth less than a red
run whose cause is named. What is *not* weakened is the verifying side:
`coordd` runs exactly the verification it runs in production, against a
credential of exactly the shape it will see. The endpoint refuses to bind
anything but loopback, and the `test-only` crate role keeps all of it out
of every production artifact.

### Findings, and why none was findable before

The suite passed the whole storage-edge security matrix, create, read,
compare-and-swap, delete, paging and the compaction floor. Then it found
fourteen things. All fourteen are fixed here, and each became findable
only once the ones before it were.

**A watch was registered and never delivered on.** `Step::Watch` in
`bins/coordd/src/serve.rs` counted the watch and dropped the responder.
The collector had already registered the subscription with the hub by
then, so the watch existed and nothing ever wrote to it: the caller's
stream closed with no replay, no event and no progress. An API server
rebuilds every cache it has from watches, so it could not start against
this.

The daemon now holds that stream. Three things the wiring had to get
right, none of them the pump itself.

*The handover has to be one sequence.* The hub attaches a watch at the
frontier it had when the open was decided and queues everything above it
from that instant. What is below the frontier is history, and it is read
out of one pinned snapshot -- one, because reading it from several would
be reading it at several execution points -- and replayed into the same
watch before the subscription goes live. A replay that cannot be finished
ends the subscription instead of starting it live, and says which of
"compacted" or "source lost" it was, because those have different
resumptions: the first needs a fresh list, the second another replica.

*Pumping cannot be conditioned on local progress.* A revision reaches the
hub from applying a command, and a follower applies commands it learned
from its peers -- which is not work that node's own turn reports. So the
pump runs every time round the loop, before it waits on a socket, and
returns immediately when there is nothing subscribed. A subscriber is not
an event source: nothing will wake the loop on its behalf.

*A stream that is gone releases the subscription.* `Responder::push`
completes when QUIC has room, so a consumer that stopped reading blocks
that one frame rather than accumulating; when the write fails the
subscription is cancelled at the hub and drained, because a hub that went
on queueing for it would be a queue filling on behalf of a consumer that
does not exist.

Wiring it also surfaced two shape errors in the Go client, and they are
the reason the open had never reached the frontend at all. A caller ends
the request half of a stream it opens -- the frontend reads exactly one
frame from such a stream, and will not begin serving one whose sender has
not finished -- and the watch open left it open, so the frontend waited
out its frame deadline and closed the whole connection. And a cancel is
its own request on its own stream of the same connection, not a second
frame written onto the stream the frontend is delivering events on. Both
are now what every other request does; the same mistake in the Rust
integration test failed the same way, which is how they were found.

One property of the open worth naming, because a test that ignores it
tests the network instead. A watch that starts at whatever the frontier
happens to be races the first write, since the open and the write are on
different streams. A watch that names a revision does not: what preceded
the attachment is replayed and what followed is live. The API server
always names one; the certification row and the daemon test do too.

**A connection stops being answered after about sixty requests.** One
caller, one request in flight at a time, three voters: exactly 61 of 100
complete and the remaining 39 reach their deadline. Exactly 61 on every
repetition, with a two-second deadline and with a thirty-second one, so
it is an exhaustion and not a slowdown -- a slow domain would have
finished the eightieth request eventually.

The bound is the leader's command table. `coordd` builds it with
`capacity: 64`, `CommandTable::initialize` refuses with `Backpressure`
when the table is full, and nothing ever retired an executed record from
it. `retire` exists, is documented, is tested, and has no caller. So the
capacity was not a bound on unresolved work, which is what it reads as;
it was a bound on how many commands a replica could execute for as long
as it ran. The sixty-fifth caller waited out its deadline against an
idle, healthy cluster, and `Rejection::Backpressure` went into a vector
nobody drains.

A full table now reclaims what it has executed before it refuses
anything. That is what the module's own documentation already said the
rule was -- "records in ACCEPT or COMMIT are never evicted to make room,
only executed records can be retired" -- read as permission to retire
rather than as permission to forget nothing.

Two things the fix had to keep straight. Nothing unresolved is ever
touched: a record in START, PRE-ACCEPT, ACCEPT or COMMIT is an
obligation, and evicting one to serve a newer command would lose it
rather than shed load. And a retired record has to go on looking
executed to anything that depends on it, which is what `retire`'s
tombstones are for. How long a tombstone lives was answered wrongly
first, and is the subject of the last finding below.

The leader also had to stop asking the table whether a command executed.
`unexecuted_in_order` filtered on `phase_of(c) < Some(Phase::Executed)`,
and a reclaimed record reports no phase at all -- which sorts *below*
`Executed`, so a command that executed long ago would read as
outstanding, be speculated over, and have its result released a second
time to a caller that already had it. The proposal now carries the fact
itself.

**Concurrent callers were not served across a quorum.** With the table
fixed, a single caller sustained 200 requests against three voters and
500 against one. Two callers against three voters completed 13 of 100;
the same two against a *single* voter completed 100 of 100. So it was
not the client, not the volume, and not the number of sessions: it was
two commands in flight at once across a real quorum.

The conservative conflict key was the obvious suspect and the wrong one.
What the leader's table actually showed was commands sitting in ACCEPT
while every follower had *executed* them -- so the order was agreed and
the votes that would have told the leader so never arrived. The
followers had published them. They were still in the outbox, waiting on
a barrier that never became durable.

A replica's journal lowers one group per call and a group takes one
batch per domain; `Persistence::lower` says so in as many words. The
driver lowered exactly once per round, however many batches that round
had submitted. One round submits more than one whenever anything decides
two things at once -- two adoptions unblocked together, a proposal
beside the acceptance its predecessor just permitted -- and the rest
stayed queued. Nothing comes back for a queued batch on its own: the
next lowering happens only because something *else* was persisted. So
the queue lagged by one for ever, and whatever was submitted last never
became durable at all.

Then the rule that makes a vote honest finishes the job. A follower's
acknowledgement is published requiring every batch it has outstanding,
because an acknowledgement is a promise not to forget, and a promise
this replica cannot honour after a crash must not be sent. One batch
stuck at the back of the queue therefore held every later
acknowledgement behind it. The follower executed everything; the leader
heard about none of it; the caller's stream waited out its deadline
against a domain that had already agreed.

The driver now lowers until the domain's queue is empty, bounded by the
depth it started with -- so a lowering that moves nothing, an append
still in flight or an uncertain head, ends the loop rather than
spinning, and the next round tries again. The regression test is
`bins/coordd/tests/cli.rs::two_callers_at_once_are_both_served_by_a_quorum`
(two sessions, twenty-five requests each, three voters); with the loop
reduced to one lowering again it answers 3 of 25 each.

Two things this cost before it was found, both worth naming. The first
is that nothing said anything: a refused submission, a rejection the
protocol machine recorded, a send that found no route and a session that
failed to establish were all counted and none was logged, so a domain
that had stopped serving looked from its own log exactly like an idle
one. All four now say so. The second is that `Leader::take_rejections`
had no caller at all -- the list grew for the life of the process, and
the reasons in it were never read by anything. The driver drains it
every turn.

**A follower forgot a command the leader was about to name.** With the
lowering loop in, two callers against three voters ran clean: two
hundred operations, none unknown, three hundred and forty-five a second.
Then the *next* invocation against the same domain could not even bind,
and no later one ever did. Every voter had stopped serving, permanently,
on an idle machine.

The symptom is the one the table capacity produced before, and the cause
is its mirror image. Both followers' tables were full and stayed full:
sixty-four records, all of them proposals held for an order that could
never be adopted, every payload present, nothing executable. Walking the
chain down from the newest held proposal ends at leader sequence
sixty-four, whose single dependency is a command that has no phase at
all -- and which that same replica had adopted, committed, executed and
retired minutes earlier.

`retire` tombstoned a command only when a live record already depended on
it. That rule quietly assumes every dependency is written down in the
table, and on a follower it is not. A follower holds the leader's
proposals until their payloads arrive, and the dependency such a proposal
names lives in the proposal. So the sequence is: the follower executes a
command, its table fills -- with held proposals as well as its own
records, which is why it fills ahead of the leader's -- it reclaims, the
command goes without a tombstone because no record refers to it, and the
next proposal to arrive names exactly that command. `guard_accept` reads
"unknown" for a command this replica ran itself, the proposal is never
adopted, every later command queues behind it, and the table never drains
again. A new caller's session is a replicated command like any other, so
binding is what fails first, which is why it looked like a transport
fault.

The tombstone is now unconditional, and what bounds it is recency rather
than reference counting: the oldest goes once there are more tombstones
than the table has room for records. That bound is not arbitrary. A
leader names as a dependency only a command still live in its own table,
and under the conservative conflict key that is always the immediately
preceding command; a replica that remembers its last `capacity`
retirements therefore remembers every command a leader can still name,
with a large margin.

Why one caller never hit it is the same accident that hid the first two
findings. With one request in flight, the table is nearly empty when
reclamation runs, so there is rarely a held proposal to be orphaned --
four hundred sequential operations pass. With two, there is always one,
and the collapse is total: the run before the fix completed 190 of 200
at seven operations a second, the six runs after it completed 200 of 200
at about three hundred and forty-five.

The regression test is at the table, where the defect is:
`crates/coord-consensus/tests/graph.rs::a_dependency_retired_before_its_proposal_arrives_is_still_executed`
retires a command nothing refers to and then adopts an order that names
it. With the old rule it fails with `DependencyUnknown`, which is
verbatim what the wedged follower reported.
`bins/coordd/tests/cli.rs::a_quorum_keeps_answering_past_its_table_capacity`
now carries the composition's half: past the capacity sequentially, then
past it again with two callers in flight, and then a *new* session --
because the symptom was never a slow domain, it was a dead one.

**A vote that outran the proposal it was about was thrown away.** The
leader logged `Vote(WrongCommand)` a thousand times in one matrix, under
a comment reading "acknowledgements for a command this leader never
proposed are kept out: nothing to learn from". It had not proposed them
*yet*. Every voter is sent the same submission, so a voter that
initializes one before this leader does acknowledges it before this
leader has ordered it, and under concurrent callers that race is won by
a follower most of the time.

Dropping that acknowledgement loses nothing -- the follower's slow
acknowledgement after the proposal still forms a quorum -- but it costs
the fast path a round trip on the majority of commands, which is the
difference the fast path exists to make. It is now held, in the same
spirit as the proposal a follower holds until its payload arrives, and
bounded the same way: as many commands as the table has room for, with
the oldest evicted rather than the newest refused, so acknowledgements
for a command nobody will ever propose cannot turn the mechanism off.
After the fix that counter reads zero.

**And a node that is waiting for content has to keep asking.** The
request for a missing payload was sent every sixteenth *turn*, and a
turn happens when an event arrives. A domain with nothing else going on
takes no turns -- which is exactly the state a replica is in when
execution has stopped at a command it lacks -- so the second ask never
went out. The peer it asked may have had nothing to send the first time,
because its own proposal was not durable yet, and then nobody asked
again. The interval is now a duration and the loop has a timer arm for
it: a replica waiting for content comes back on its own rather than
waiting for an event that is not coming.

**And a key under a time to live did not expire.** Written with a
one-second lease, still readable a minute later. The private binding was
not disclosed to the caller, which the same test checks and which
passed, so what was missing was the expiry rather than the rule about
what a caller may see.

Worth being precise about what "the expiry" is, because the shape is the
substance, and the shape is what the fix had to keep. Design Sections 7.2-7.3 make expiry an authoritative
conditional command -- `ExpireLease` matching the binding's generation,
the expected renewal sequence and the replicated `LeaseAuthorityEpoch`,
applied only if every field still matches -- and a timer a scheduling
hint rather than permission to mutate. The deadline is `(1 + rho) * TTL`
local ticks from the observation of a committed grant or renewal, so
expiry may be late and may not be early; a restart rearms every surviving
binding for its full TTL from the new epoch's observation. The state
machine had all of that: `coord_state::expiry` arms, rearms and emits
candidates, and the planner applies them conditionally. What had no
caller was the scheduler.

So the fix is the path between them, and it has three parts.

*The leader schedules.* On becoming the one that proposes, a node orders
a fresh authority epoch for its own boot. That is not bookkeeping: an
expiry carries the epoch it was scheduled under, and the state machine
refuses an older one, so installing a new epoch is what stops a
predecessor's timers from deleting a key after this node has taken over.
Only when that epoch commits does it arm anything, and then it arms every
surviving lease for its full TTL from *that* observation -- not from
whatever the previous authority had counted. Committed lease state is
read back on an interval rather than every turn, which is the
conservative direction: a renewal this node has not seen yet can only
make a candidate stale, and a stale candidate is a no-op.

*The command is narrow, and narrowness is not what protects it.*
`ExpireLease` and `EstablishLeaseAuthority` are two appended canonical
operations, in the same spirit as `ConsumeAdmission`. But what keeps a
caller out of them is the admission beside the payload: every submission
a collector makes carries a receipt minted for a session, and these two
execute only for a command accepted with *no* admission at all, which
only a voter's own proposal is. A caller naming one is refused whatever
its session holds. That is a property worth a test of its own, and it has
one.

*Two latent defects had to come out first.* Until now every command
reached every voter as a submission, so no replica ever had to execute
one whose payload it lacked -- and a leader-originated command is exactly
that. A replica that heard a proposal before the payload left a
placeholder in its table, and `advance_pending` treated a placeholder as
acceptable: it took the proposal out of the held set, the adoption failed
against a record with no payload to accept an order *for*, and the
proposal was dropped silently. A placeholder is now held until it is
initialized. Second, a payload arriving for a command the replica already
had a record for was discarded outright, so a replica in that state could
never acquire one; it is now bound and written. And nothing ever asked:
`request_payloads` had no caller, so a replica now asks this ballot's
leader on an interval, and execution waits at the command it cannot run
rather than failing the node -- which is what it used to do, taking the
whole process down with it.

*Review found the path correct on a busy, loss-free domain and wrong
everywhere else, in four ways.* The daemon loop waited only on sockets,
so a deadline that passed on a quiet domain was noticed when unrelated
traffic arrived -- and the request that woke it was ordered ahead of the
expiry and read the key. The loop now also sleeps until the earliest
deadline any component registers through a small `Deadline` trait
(`next_deadline()`), and expiry registers its armed deadlines, its next
scan while there is something new to observe, and its retries; held
evidence and the collector's re-offers register the same way. Second, a candidate whose proposal never reached a quorum
stayed "in flight" for ever: the driver now presents any proposal that
committed state has not shown resolving within a retry interval again.
Third, presenting it again did nothing, because the leader refused a
bound retry key as a duplicate; for a service command that is bound but
not yet learned it now publishes the same proposal to the voters again,
which is the only retry such a command can have -- nobody else will ever
submit it. And the expiry's invocation identity left out the renewal
sequence, so after a renewal ordered ahead of a due expiry the lease's
next candidate was a second payload for a bound invocation, refused as an
identity conflict every time. The key now carries it.

All of them had been invisible for a structural reason worth stating. The
Kine backend holds one session and issues one invocation at a time, and
the Go suite's etcd-level rows spend fewer requests than the old bound
before the watch row stops the domain for its own reason. Every Rust
integration test builds one caller and asks it a handful of questions.
Nothing in the project had ever asked the composition a hundred
questions in a row, or two at once, and nothing had ever held one of its
streams open across two writes. A Kubernetes API server does all three
while it is still booting.

**And about one operation in two hundred was never answered.** With
four callers against three voters, a run of two hundred operations ended
with one or two that reached their deadline. Not slowness: a
two-second deadline, a four-second one and a thirty-second one all lost
the same count, and the thirty-second run's straggler waited the whole
thirty seconds. A count that does not move when the deadline moves is
something that never completes.

Every voter was idle when it happened. Nothing queued for the journal,
nothing unmaterialized, nothing withheld in an outbox, every record in
every command table executed -- and a caller's stream still held open.
The collector holding that stream reported the invocation as
`awaiting-release`; it had its votes and was waiting for a release the
leader had already sent. No refusal was recorded anywhere.

The count that gave it away was the collector's own. For the lost
command it had exactly **one** vote -- the leader's -- while both
followers had refused the submission as a `Duplicate`. They had already
accepted that command; they simply never told the collector so.

A voter learns a command's content from a submission *or* from a peer.
When it learns it from a peer -- because the leader's proposal outran
the collector's submission and it asked for the payload -- it
initializes the command and acknowledges it, correctly. But
acknowledgement is owed to the collector that asked for the work, and
this voter has not been asked yet: no submission has reached it, so it
has nothing to say where the acknowledgement belongs. The daemon's rule
for that case was to hand the frame to the collector in its own process,
and that collector has never heard of the command, so the frame was
dropped. Moments later the real submission arrived, the retry key was
already bound, the replica refused it as a duplicate, and the
acknowledgement was never produced again.

The domain was never wrong: the command was ordered, executed and
durable, and every voter agreed. What was lost was one third of the
evidence the *caller's* collector needs to learn it independently, which
is the whole reason the collector counts votes rather than trusting one
replica's word.

So evidence with no known submitter is now held instead of misdelivered,
and a submission -- including one refused as a duplicate, which is
exactly the case that produces this -- is what releases it. The hold is
bounded by the thing the window is bounded by: a command can be in this
state only between this voter acknowledging it and the submission
reaching it, so the depth that matters is the commands in flight at
once. Past the bound the oldest goes and says so, because a caller's
collector is then one acknowledgement short and will not be told why.

*Revisited under [task-c02](design/tuplesky-prs-plan.md#task-c02).* The
hold was the wrong place to put the correctness. What a caller's
collector needs is that voter's acknowledgement, and the voter still has
it: it published it once, and a submission naming the command is the
voter being asked again. So a voter now keeps what it published to the
frontend for every command it remembers and, on an exact duplicate --
same identity, same admission facts, same acknowledged floor --
publishes it again to the frontend only, through the same outbox and
the same gates (boot, durability, promise), with the release driven in
the same step. The leader does the same for its reply, which turned out
to matter more: a follower's lost acknowledgement leaves a collector one
voter short, the leader's leaves it unable to learn at all. The hold and
its depth are now performance controls -- they keep the ordinary race
off the repair path -- and not the boundary of recoverability.

The boundary of recoverability is the durable record. A voter that has
forgotten a command, or restarted since it acknowledged it, has nothing
to publish again; but if the command executed, its retry record is
committed state on every node that applied it, including the
collector's own. A collector holding half of a release -- the predicate
without the release, or the release without the predicate, which is the
shape a lost frontend delivery leaves -- now completes the command from
that record, checked against the release it holds where it holds one,
and never from nothing. That is the same record and the same trust that
answer a caller's retry before anything is submitted.
`coord_consensus::replay` and `Collector::settle_from_record` carry the
two halves; `spec/collector-v1.md` revision 2 states them. The hold
itself moved out of the serving loop into `coord_daemon::parked`, with
the instant as an input, and the record lookup into
`coord_daemon::settle`, so that the schedule that lost the evidence --
the hold expiring, or the depth crowding it out with no time passing --
is one a test produces rather than waits for. `coord-daemon/tests/repair.rs`
runs it against three real voters over real stores and the real
collector: the evidence is lost, the duplicate arrives, the collector
learns and releases from what was published again and from nothing
else, no peer is sent to and nothing executes twice; the same schedule
with the repair's output discarded -- which is what the code did before
-- leaves the caller waiting, and stubbing the repair out fails the
core tests. The record path is exercised the same way, once after a
refused repair and once for a lost release.

Two things this makes visible that were not. A voter now says once that
it is holding evidence for a submitter it does not know, which is
ordinary and worth seeing; and it says once if it ever drops any, which
is not. `a_quorum_keeps_answering_past_its_table_capacity` asserts on
both, and the second half of it -- four callers in flight past the
table's capacity -- fails without the fix with a caller one or two
short of its hundred and twenty.

*A wrong turn worth recording.* The obvious first suspect was the
leader's per-command memory, which is genuinely unbounded: proposals,
vote sets and payloads are kept for the life of the process. Bounding
them made the loss dramatically worse -- every run failed instead of one
in two hundred -- and that looked like a second defect. It was the same
one. Forgetting a payload makes a follower ask a peer for it, asking a
peer is how a follower comes to hold a command no collector has asked it
for, and every one of those was a chance to drop an acknowledgement. The
bound was reverted at the time for being unsafe; with the routing fixed
it passes, which is how the coupling was finally named. Bounding that
memory is still worth doing and belongs with
[task-j07](design/tuplesky-prs-plan.md#task-j07).

**A voter that filled its table never emptied it again.** Once the
straggler above was fixed the matrix ran eight times faster, and the
re-run found the defect the old rate had been hiding. One voter of
three would stop: sixty-four records at PRE-ACCEPT, every later proposal
and submission refused for backpressure, its projection frozen at the
position it reached, and -- because a frontend reads replicated policy
out of that projection -- every read its own callers asked for refused
as unauthorized for the rest of the run. About a third of the reads in
the `scans` and `read-mostly` rows, which is what a caller bound to that
voter's frontend sees, and nothing at all in the rows that ran before it
stopped.

The cause is two lines, both the same mistake. `Follower::on_proposal`
and `Follower::on_request` each recorded a backpressure refusal and
returned. What they returned from is the function that ends by calling
`advance_pending` -- the step that adopts the records whose turn has
come, and adoption is what lets a command execute, be retired, and free
the slot that was missing. So the two doors into the machine, on the one
occasion when making progress mattered most, were exactly the two that
stopped making it. The table stayed full, and it stayed full for ever:
the leader does not re-propose, there is no message to ask it for an
order it already sent, and nothing else would prompt the replica to look
again.

The proposal was also *dropped*, which is the second half of it. A
leader's order reaches a replica once. Dropped for want of a table slot,
the command can never be adopted even after the slot frees and its
payload arrives -- it sits at PRE-ACCEPT, and with a conservative key
making the dependency chain total, so does everything ordered after it.
It is now held instead, bounded at eight times the table's own capacity,
which is generous on purpose: the failure mode of holding too few is the
wedge, and the failure mode of holding too many is memory.

**And a repair that made the thing it was repairing worse.** A replica
that lacks a command's content asks its leader for it every fifty
milliseconds until it arrives, which is right. It asked for *all* of
them -- a tableful, sixty-four -- and the leader answered with sixty-four
payload frames, several times a second, on the one bounded lane that
also carries the proposals and acknowledgements that replica was waiting
for. The lane filled, what it dropped was the traffic that would have
let the replica catch up, and it fell further behind and asked for more.
The leader's own log says it plainly: `QueueFull { lane: Control }` to
one replica, over and over, while that replica reported sixty-four
payloads missing and never fewer.

Payload transfer is now bounded on both sides at
`MAX_PAYLOAD_TRANSFER`, with a rotating cursor so that a bound on how
many are asked for at once does not mean the same few are asked for
every time and the rest never. The bound is on the answering side too,
because a peer must not be able to make this replica flood its own lane
by asking for more than the protocol's own bound.

A bound on the ask needs a matching change to when the ask goes out, and
this is the part that took a second run to see. The daemon repeated the
ask on a fifty-millisecond interval, which was right when the ask was
unbounded and wrong the moment it was not: a bounded ask on an interval
is a *rate*, and a replica behind by more than the domain produces in an
interval can never close the gap however long it runs. The soak showed
exactly that -- a follower holding ninety-nine proposals and missing
ninety-two payloads, asking for eight of them twenty times a second
while the domain committed three hundred. The interval is now the floor
for an ask nobody answered, and the ask is a window: one outstanding at
a time, and the next goes the moment the number of missing payloads
moves, which is to say as soon as the last one was answered.

Which put the two halves of the repair in direct conflict, and that is
the thing worth naming. Ask slowly and a replica behind by more than the
interval's worth can never catch up; ask as fast as the answers come and
the catch-up traffic fills the queue that the proposals and
acknowledgements it is catching up *with* are waiting in. Both were
measured, one wedge each. There is no rate that resolves it, because the
two kinds of traffic were competing for one queue -- and the transport
has had a lane for exactly this since task-31. Payload transfer now goes
down the bulk lane, which is where moving whole command payloads
belongs, and the control lane carries only what the protocol needs to
make progress. The classification reads the encoded discriminant rather
than decoding the frame, because deciding where to send a payload by
decoding it would cost more than the send;
`payload_transfer_is_recognized_from_the_encoded_discriminant` pins the
two bytes against the encoder so that a variant added above them fails a
test instead of quietly mis-routing.

`a_full_table_still_adopts_and_still_keeps_the_order_it_was_sent` fills
a follower's table exactly, refuses a submission and a proposal at the
door, and asserts both halves: the order in the refused proposal is
kept, and the records whose turn had come are adopted anyway. Reverting
either half fails it. The bound and the rotation are asserted together
by `payload_transfer_is_bounded_in_both_directions_and_still_covers_everything`:
a bound that always took the same prefix would be a wedge with a bound
on it rather than a fix.

*And what is left, stated plainly.* A replica that falls behind now
recovers instead of stopping, and nothing is lost or refused that was
not lost or refused before it fell behind. It did not recover
*quickly*: on the matrix of the time the read-heavy rows lost about
three operations in ten to the ten-second deadline, all of them
belonging to the callers bound to one frontend, at every offered rate
including the closed loop. Those were reads held pending on a
projection that had not caught up, not reads refused, and they were
published in [the results](operations/wan-results.md) rather than tuned
away.

That is closed now, in two places that both had to be right: the
catch-up path was repeating its bounded ask on nearly every turn and
flooding the lane its answers travel on, and the drive loop was letting
the peer plane starve the caller's plane outright. Both are below.

**A refusal the domain had a word for arrived as "internal error".**
This one the Kubernetes overhead benchmark found rather than the matrix,
and it is not a consensus defect at all: it is a codec that stopped one
variant short. `coord_state::Outcome::ErrRejected { reason }` is the
planner's deterministic refusal -- the request exceeded a replicated
budget, or claimed a sequence that is not its session's, or carried an
admission that does not authorize it. It is a *result*: the command
holds its position, every replica reaches the same reason, and there is
nothing to re-run. The Go `wire.DecodeResult` knew eleven outcomes and
not that one, so the adapter answered `codes.Internal`, "undecodable
result: unexpected outcome". An API server reads that as a bug in its
storage backend and retries, which is the one thing a deterministic
refusal will never reward.

Three things were wrong at once and only the first of them was the
decoder. The gRPC code was wrong: `Internal` says "this is our fault,
try again", where the reasons span `InvalidArgument`,
`ResourceExhausted`, `FailedPrecondition`, `Unimplemented`, `Aborted`,
`Unauthenticated` and `PermissionDenied`, and none of them is
`Unavailable`. The message was wrong: it named a discriminant where the
domain had a sentence. And the failure was silent in the only place it
mattered -- the decoder's fallback arm said "unexpected outcome" without
saying which, so the number 35 had to be recovered from the Rust variant
order by hand before anyone could tell whether it was a variant added
upstream or a request the bridge had mapped to an operation it did not
mean.

So the fix is the reason table, not the discriminant. `RejectionReason`
is spelled out in Go with all fourteen variants and a `String()` for
each, bounded on decode -- a reason past the table is refused rather
than kept as an integer, because a backend that cannot map a reason
cannot choose a status for it either. `mapOutcomeError` now takes the
whole `wire.Result` rather than the discriminant, since it is the reason
and not the outcome that decides what an API server should do.
`crates/coord-state/fixtures/kine_responses_v1.json` gained a vector per
reason, so the fourteen encodings are frozen on the Rust side, and
`every_rejection_reason_is_covered` is an exhaustive match over a value
the fixture generator names: a reason added upstream fails to compile
there rather than shipping bytes no adapter can read.
`TestRejectionReasonsAreCovered` walks the same fixture from Go and
fails if any reason decodes to "unknown reason", which is the other half
of the same freeze. Reverting the decode arm reproduces exactly what the
benchmark printed -- `unexpected outcome: discriminant 35` -- and
reverting the bound accepts a fifteenth reason that does not exist.

What made it findable was the third arm. The backend arm and the edge
arm offer the same shaped work to the same domain; the backend arm
completed every operation of every row and the edge arm, five rows in,
refused every one. Two arms differing on one domain is a much narrower
question than one arm failing, and it is the question the overhead
benchmark exists to ask.

**And a session that stopped serving after a thousand requests.** Once
the refusal was legible it said what it was:
`ResourceExhausted: command rejected: retry key outside the window`, on
every operation of every row after the third, for ever.

An invocation carries a sequence, and the domain retains the result of
every sequence above a per-client *floor* so that a retry of a lost
request is answered from what it did rather than executed twice. The
floor is what bounds that retention, and the window -- 1024 sequences
-- is how far past the floor an invocation may be. Design Section 12 is
explicit about what moves it: *"Retain an acknowledgement floor and
bounded outstanding results for concurrency. Advance the floor only
after all results through that sequence are received."*

Nothing moved it. `coord_storage::retry::retire_updates` was written for
task-12, and it is called from tests and from nothing else. The floor
sat at zero for the life of every client instance, so every client
instance served exactly 1024 invocations and was refused for ever after.
The Kubernetes storage edge funnels every operation an API server makes
through one instance; it died in about a minute. The eight-caller
benchmark arms held eight windows between them and so lasted eight times
as long, which is the only reason this looked like an edge problem
rather than a domain one.

*What the client had to say, and why it has to be part of the command.*
The half that was missing is the client's: the domain cannot retire what
it was never told reached the caller. So a request now carries
`ack_through`, the highest sequence of that client instance whose result
the client has received, and executing the command retires the
identities at or below it. The client advances it over its *contiguous
finished prefix* -- a sequence still outstanding may yet be retried
under its own identity, and retiring it is exactly giving up the
retained result a retry would have been answered from. A caller that has
reported a failure upward and will never ask again says so through
`Lifecycle::abandon`, and the prefix moves on; the Go backend does this
at the end of every exchange, because when its exchange returns it is
finished with the sequence either way.

The acknowledgement is not part of the command's identity: a retry is
the same command whatever it acknowledges, exactly as a rotated
credential does not change identity. But it *is* part of what the
command durably is, for the reason the admission facts are. Retirement
is state. Two replicas that accepted one command under different
acknowledged floors would retire different prefixes of one client's
sequences, and a later invocation would then be `TooOld` on one replica
and new work on another. So the floor is recorded in `PayloadRecordV1`
beside the admission and folded into the digest every acknowledgement
carries, and a proposal naming a different one is a conflict rather than
an update -- `a_proposal_that_acknowledges_a_different_floor_is_refused`
fails the moment the digest stops covering it. The client fixes the
value when the invocation is first built and repeats it byte for byte on
every retry, so the frame a retry sends is the frame it sent.

Every bound on the acknowledgement is applied at execution rather than
trusted from the payload, because the payload is the caller's: it cannot
reach this command's own sequence or past it, since those results do not
exist yet; it retires nothing at or below the floor; and one command
retires at most 64 sequences, so a client that stalled and then
acknowledged a long prefix does not turn one command's batch into a
whole window of deletes -- the floor catches up a step per command,
since every request after it repeats the acknowledgement. The
retirement is resolved against the same view the plan is built on and
applied in the same atomic batch, so the floor moves exactly when the
command that acknowledged it becomes durable.

`a_client_that_acknowledges_keeps_its_window_and_one_that_does_not_loses_it`
runs four windows' worth of invocations through the real admit-plan-apply
path with a window of four, asserting at each step that the floor tracks
the acknowledgement exactly and that what it retired is gone, and then
runs a second instance that acknowledges nothing and meets
`OutOfWindow` at the window's edge. Reverting the retirement rows fails
it at the second invocation. On the composed path the difference is the
whole benchmark: the rows that refused 230 of 300 and then 300 of 300
complete 300 of 300.

### And the replica that could not catch up

The finding the WAN matrix was published with, closed here. It said a
replica falls behind, recovers but not quickly, and its own callers
lose about three operations in ten to their deadline while it does. What
it did not say -- because nothing had looked -- is why the catch-up path
was so slow.

A voter that learns a command's identity before its content executes
nothing past it until a peer sends the payload. It asks for up to
`MAX_PAYLOAD_TRANSFER` of them at a time, and that bound exists for a
reason the source states plainly: *"An unbounded ask therefore answers
itself: a replica missing a tableful of payloads asks for all of them
several times a second, the peer answers with that many payload frames
each time, the lane fills, and what it drops includes the proposals and
acknowledgements that would have let the replica catch up -- so it falls
further behind and asks for more."*

The bound was right and the *rate* was not. The runtime repeated the ask
whenever the count of missing payloads moved, and that count moves for
two reasons: a payload arrived, or a command arrived by identity. Under
load the second happens on nearly every turn, so the replica asked
continuously -- which is exactly the sentence above, with the flood
moved from the control lane to the bulk one the transfer was separated
onto. Instrumented on a three-voter domain under the read-heavy
workload: one follower issued over 2400 asks while its missing count
climbed from 243 to 436, the leader logged `QueueFull { lane: Bulk }` on
390 sends to it, and that follower refused 8527 submissions with
`Backpressure` because its command table was full of commands it could
not execute for want of content it had asked for 2400 times.

The comment beside the old rule already said what the rule should have
been -- *"one ask outstanding at a time, and the next one goes the
moment the last was answered"*. Nothing counted answers. So
`Follower::payloads_answered` does, and it moves only when a peer
replied; `ask_for_payloads_now` lets the next ask go when the last batch
is answered **in full**, and otherwise on the retry floor. In full
matters: an ask is worth eight frames on the bulk lane, so re-asking
when the first of them lands puts a fresh batch of eight on that lane
for every payload that arrives, which is the same loop reached from the
other side. The floor is still there for the case the answer-driven rule
cannot cover, which is part of a batch the peer does not hold durably
yet and so will never send.

The count first moved on *every* payload response, before the machine
looked at it. On a link whose round trip exceeds the retry floor -- the
WAN rows -- the floor re-asked before the first answers landed, the
second ask's answers were all refused as already held and still counted,
and they satisfied the next ask's threshold: two asks in flight instead
of one. The follower now records the commands its outstanding ask named
and counts a response only when it names one of them and the payload is
then held, removing it as it counts, so a duplicate or an answer to a
superseded ask is taken if it is new and never counted.

Measured over five trials each, 1500 operations per trial through three
frontends:

| | operations never answered | bulk lane queue-full on the leader |
| --- | --- | --- |
| before | 21, 172, 134, 127, 2 | 392, 185, 189, 203, 284 |
| after | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 |

No overlap in ten runs. `scans` and `read-mostly` complete 300 of 300
where they completed 192 and 201, and every row's throughput went up
rather than down.

**And that was not all of it.** Re-running the full matrix against the
fix, the domain stopped serving one of its three frontends nine rows
in: 38 of 44 rows did not run, because no `coord-wan-bench` caller
could bind to that node any more. The second half of this finding is
below, and the honest order of events is that pacing the asks did not
expose it so much as change the balance enough to make it total.

### The peer plane's priority had nothing behind it

The drive loop polls two planes in a biased `tokio::select!`, peer
first, under a comment that says exactly why: *"a vote, an adoption or a
recovery summary from a peer is the work that lets a caller's request
finish, and a frontend under load must not be able to hold it up."* The
reverse hazard was never guarded. A biased select is a priority, and a
priority with no budget behind it is starvation: on a busy domain the
peer plane is ready on every poll, so the loop never polls the caller's
plane at all.

Instrumented with a counter per arm, one voter of three **served 4560
api events and then not one more, while its peer arm took another
80000**. Everything else about that node was fine -- it was voting, its
logs were four kilobytes, its store was healthy -- and every caller
bound to its frontend waited out its deadline against it. From the
outside it looked exactly like a domain that had stopped accepting
sessions, which is why it took a counter to see.

The bias is a budget now: after `PEER_BEFORE_API` consecutive peer
events the caller's plane is polled first for one turn. 8 is high
enough that the ordering still holds for the case it is for -- a burst
of votes for one command, a recovery summary -- and low enough that a
caller waits for a bounded number of frames rather than for the domain
to go quiet.

It was 64 until task-d33, and a bound is not the only thing the number
sets: it is also the caller's plane's *share* while the peer plane never
goes quiet, one event in `PEER_BEFORE_API + 1`. A replica catching up
keeps it busy for a minute at a time. Counted per second in
`a_replica_that_falls_behind_catches_up_without_starving_its_own_catch_up`
under load, one voter took 200 to 400 peer events a second and 2 to 7 of
its callers', where the other two took 40 to 80. That plane carries more
than callers: it is where the other frontends' collectors submit and
where the evidence for this node's own collector comes back. So a
caller's request sat 36 seconds in the transport before the loop read it,
and evidence the other voters sent in 150 ms reached the collector 28
seconds later; the answer came just after the caller's 45 seconds. Four
copies at a time on four cores, the test failed 8 runs of 28 at 64 and
none of 20 at 8, and the runs finished in 73 to 87 seconds rather than 85
to 104.

Most of what kept that plane busy was the leader asking again for what
it already had. `resend_unvoted` (task-d07) sent every voter its first
16 unadopted proposals, with the leader's own adoption of each, on every
call of `coordd`'s 250 ms timer, and a voter that is behind -- or whose
adoptions are queued behind this leader's own work -- lacks the same 16
on every call. Each came back as an adoption the leader refused as a
duplicate: 4096 to 16383 of them in the leader's log in the runs that
failed, in CI and locally, and a follower that had kept no evidence
adopted the proposal again and wrote the row again. The leader's control
lane to the voter that was behind filled, and what it dropped then was
the fresh proposals and commits that would have let that voter catch up:
a loop that feeds itself, which is why the test's time on CI is bimodal,
44 to 62 seconds on four runs and 117 and 123 on two. The gap between
two re-sends of one proposal to one voter now doubles, from one call to
`RESEND_BACKOFF_CAP` (4), and the window is still the first 16 so that a
proposal waiting out its gap does not hand its place to a later one. The
first re-send is as prompt as before, and 4 calls is one second, which
is `STILL_FOR`: a proposal that really was lost is sent again before its
voter decides it is stuck and fetches a peer's executed history on the
bulk lane. A cap of 16 did that once in 8 runs. Two copies of each build
at a time on four cores, 8 runs each, the runs finished in 100 to 107
seconds against 109 to 120 for the build without it, every round.

On the same sequence of eleven rows against one standing domain:

| | outcome |
| --- | --- |
| before the catch-up fix | every row ran, losing 17 to 98 operations of 400 |
| after it, before this | rows 1-8 clean, rows 9-11 could not bind at all |
| after this | every row runs, losing 0, 2 and 3 of 400 |

And on a *fresh* domain, which is the comparison that holds the history
constant, `warm` goes from 184 to 202 operations a second, `hot-writers`
from 134 to 158, and `transactions` from 372 of 400 answered at 135 a
second to 400 of 400 at 145.

**What this cost to find, and what that is worth writing down.** Two
false starts, both from measurement rather than from reading the code.
The first was a bisect with a stale `coord-wan-bench`: the retry-floor
change altered the digest a command carries, so an old client against a
new daemon is a mismatched pair, and it reported a domain answering
nothing at a commit that was fine. Acting on that, the held-evidence
window was half reverted before a matched rebuild showed the commit was
innocent. The second was running `cargo xtask ci` -- 822 tests on every
core -- beside a benchmark, and reading the contention as a domain
failure. A benchmark harness is an instrument, and an instrument used
without checking that both ends are the same build, on a machine doing
nothing else, measures itself.

**A line per dropped frame is its own denial of service.** Found while
measuring this. A send the transport could not queue printed a line, and
that loop runs as fast as the runtime turns: one run wrote a 157 MB log
and filled the disk, which took out the benchmark rows that were meant
to measure the fix. The line is now silent for a lane that fills and
drains inside a turn -- that is backpressure working, not an event --
and past `UNDELIVERABLE_SAID_AT` frames it is said at each doubling, so
the lines are logarithmic in the frames lost and the last one an
operator reads is within a factor of two of the truth.

### A voter's unplaced evidence waits for a race, not for a bound

**What it looked like.** `a_quorum_keeps_answering_past_its_table_capacity`
failed about two runs in five on a loaded machine, on its hygiene
assertion that no voter says `dropped evidence no submission ever
claimed`. Every request in the run was still answered -- the assertions
above it check that -- so what failed was the check that the answers did
not come through the recovery path. Pre-existing: two failures in five
on the commit before the retry-floor change.

**What it was.** A voter can learn a command from a peer before the
submission naming it arrives, and the acknowledgement it then produces
belongs to whichever collector did the asking; handing it to the
collector in this process would lose it, so it waits. The wait was
bounded at 256 entries, oldest evicted, under a comment saying the
window is "one frame per command between this voter acknowledging it and
the submission naming it arriving here".

That is one of the two ways a submission fails to arrive. The other is
that it never will. Instrumenting the fan-out under load showed 317 of
about 880 submissions rejected by the transport with
`Unavailable(QueueFull { lane: Unary })`: the peer's lane queue is full,
the frame is dropped, and no retry of that presentation is coming. The
command still commits, because the local voter and one remote peer took
it and that is a quorum of three -- but the third voter is never told
where its evidence belongs, so it holds it until something newer needs
the room. The hold grows monotonically, the bound is reached, and an
ordinary consequence of backpressure gets reported as a bound that is
wrong.

**What it is now.** A window, not a depth. Evidence waits `PARKED_HOLD`
-- one second, orders of magnitude past a race won in microseconds --
and is released after that, counted and said once. The 256-entry bound
stays as a ceiling with its own counter and its own line, because
reaching *it* means the bound and the traffic have diverged, which is a
different fact. The test now asserts both halves: that no voter ran out
of room, and that every voter did release held evidence on the window,
so a run where the hold has stopped expiring fails rather than passing
on its way to the bound. A bound of 4 fails the first; a window of 600
seconds fails the second.

The window was first applied only when a turn happened to run, and on a
voter that has gone quiet no turn runs: evidence parked just before the
last submission sat past the hold, and `unclaimed` was not said, until
unrelated traffic arrived. The held evidence now registers the oldest
hold's end through the loop's `Deadline` mechanism, like lease expiry,
so the loop takes a turn when it runs out and that turn lets the
evidence go.

**What it did not fix.** The fan-out. A submission a peer's lane cannot
queue left that command on a bare quorum, and nothing said so beyond a
count on the shutdown report. That is the next note.

### A submission nobody could take was nobody's to offer again

**Where:** `coord-collector` (the contract), `coord-daemon/fanout.rs`
(the classes), `bins/coordd/src/serve.rs` (the sockets), task-c01.

**Expected:** the fan-out puts a command in front of every voter, so
every voter has a chance to be part of it.

**Actually:** a destination whose lane was full got nothing and nothing
remembered it. The collector produced the plan, the daemon counted what
was rejected, and the frame was gone -- 317 of about 880 submissions in
one measured run. The command still committed, because the
destinations that *did* take it were a quorum, so from the caller's
side nothing looked wrong at all. What had happened is that a voter
busy for a moment was left out of a command it should have had, and the
next thing to go wrong on one of the two that took it would have no
third to fall back on.

Presenting the request again does not repair this, and deliberately so:
a retry of a pending command attaches and sends nothing. So the missing
piece is a delivery lifecycle, not a bigger queue.

**The rule.** *All-voter targeting is required; all-voter acceptance is
not.* Both halves do work. The first is why unresolved work keeps its
delivery obligation: a voter whose lane was full is still a voter, and
a saturated minority must never acquire a veto by being slow. The
second is why settled work does not wait: a command established by the
quorum it needed is answered, and holding a collector's capacity open
for a destination that may never come back is paying for a delivery
nobody is waiting on.

**What that needed.** Six things, and the order is the interesting
part, because each one is what makes the next honest:

*Reserve before dispatch.* A command costs a pending slot and its
envelope's bytes; both are reserved before a single destination is
offered anything. That is the last point at which refusing is truthful.
Past it the command may be anywhere, so "not executed" stops being this
collector's to say -- and a destination refusing its queue afterwards
must never be allowed to become one.

*Retain the envelope, not a recipe.* A repeat is another delivery
attempt for the original submission -- same identity, retry key,
canonical request, admission facts, acknowledged sequence floor -- from
one shared handle. Rebuilding it from current session state would mint
fresh admission facts for a command already submitted under others, and
a voter comparing the two would be right to call them different
requests.

*Classify refusals.* A full queue and an absent route pass and are
offered again. A target the committed configuration does not name as a
voter, and an envelope a route can never carry, do not: repeating them
is a busy loop with a known answer. `QueueFull` and `TooManyGroups`
normalise to saturation, which is also what a full local ingress says,
so a submission is classified by what it met rather than by which side
of the process boundary it met it on.

*Bound the rate, never the obligation.* A floor of 25 ms doubling to a
ceiling of a second per destination, fair across commands, at most
sixteen destinations a turn. "Bounded retries" here means bounded
memory and retry pressure -- never *forget an accepted, unresolved
command after N attempts*, which is the reading that would quietly
reintroduce the defect.

*Stop at settlement.* The retry state retires, the capacity is
released, and the voters that never took the submission are recorded
rather than passing unnoticed. Closing what they missed is the
replication and recovery path's job, which is what it is for.

*Reconcile on reconfiguration.* A replica that stops being a voter
stops being a destination; one that becomes a voter is owed the
submission -- but only while the envelope is still held. A command
every voter had taken released it, and a latecomer cannot be handed
what no longer exists, so it is recorded as missed instead of left owed
an offer that can never be made. Saturation gets no say in either
direction: a busy queue is not a membership change.

**The coupling this exposed.** A voter that acknowledged a command
before the submission naming its submitter arrived holds that evidence
until a submission places it, and the hold is bounded. A repeat that
lands after the hold expired is an exact duplicate, and until task-c02
a duplicate produced *no effects at all* -- `FollowerRejection::Duplicate`
returned an empty effect list -- so that acknowledgement was lost for
good. Task-c02 is what closes that: the duplicate has the voter publish
its acknowledgement again, and the record path completes what a voter
cannot. What remains here is a sizing, not a correctness relationship.
The hold and the repeat schedule are in different crates and a hold
shorter than the schedule serves every repeat from the bounded repair
rather than from the park, so `PARKED_HOLD` is derived from
`OFFER_CEILING_MILLIS` rather than chosen beside it -- to keep the
ordinary case off the path that exists for the rare one.

**Two things review found.** The collector scheduled the re-offer and
nothing carried it out on a quiet domain. A rejected fan-out is recorded
before the 25 ms floor has passed, so the pass of the loop that records
it finds nothing due, and the loop then waited on its sockets: on a
frontend-only domain, with no voter turn and no payload timer, the
submission was offered again only when unrelated traffic arrived or the
caller retried -- the retry this exists to make unnecessary. The
collector now says when its next re-offer is due (`next_due`) and the
loop registers it through `Deadline`, so both of its selects wake for
it; a daemon test on a quiet frontend-only domain with no voter running
sees the refused binding offered again, repeatedly, with the caller
silent, and fails with the registration removed. Second, the
undelivered-bytes budget was one request's bytes per pending slot while
what is held is the whole `Submit` frame, so a legal request near the
limit was refused at one outstanding command. The budget is now one
request plus `SUBMIT_ENVELOPE_ALLOWANCE` per slot (`undelivered_budget`),
and a request exactly at the limit is accepted at one pending slot.

**What is still not claimed.** An accepted enqueue is not delivery
evidence. A destination that takes the frame may still fail before
processing it, and that remains the same-identity retry and recovery
problem it always was. Repairing `NotQueued` establishes that a
submission a destination could not take is offered again while the
command is unresolved -- not reliable end-to-end delivery.

**Did:** `spec/collector-v1.md` is revision 3, because this is a
contract change and not a daemon detail: the shared document says it,
not a comment. 17 tests in `dissemination.rs` and two in the daemon's
fan-out, with a negative control per property -- forgetting a rejected
destination fails four of them, dropping the byte reservation fails the
admission test, not retiring at settlement fails the minority test, a
constant wait fails the backoff test, removing the fairness cursor
fails the spread test, and marking a latecomer due without an envelope
fails the reconfiguration test. On the eleven-row benchmark sequence
every row completes, worst case one operation of 400 to a ten-second
deadline on a saturated domain.

Re-offering costs nothing measurable. Three trials each on a fresh
domain, before and after, in operations a second:

| row | before | after |
| --- | --- | --- |
| `warm` | 155, 153, 168 | 165, 165, 157 |
| `hot-writers` | 129, 133, 121 | 125, 132, 133 |
| `transactions` | 116, 112, 121 | 116, 119, 118 |

Fully overlapping, so the published matrix stands. Worth saying how
close that came to being reported the other way: the first single run
after the change read 173/129/123 against a single run before it of
202/158/145, which is a 15% regression if one sample is allowed to be
a measurement. It is not one. The 202 was simply a fast run, and three
trials show the distributions sitting on top of each other.

### Two clocks were one parameter, and a deadline was in seconds

**Where:** `coord-collector` (`clock.rs`, `collector.rs`, `dispatch.rs`),
`coord-session/frontend.rs`, `bins/coordd/src/serve.rs`,
[task-c03](design/tuplesky-prs-plan.md#task-c03).

**Expected:** a request's `deadline_ms` is milliseconds, and a nominal
1,500 ms deadline expires 1,500 ms after the request was presented.

**Actually:** the dispatcher took one `now_ticks: u64` and handed it to
two things that wanted different clocks. The admission gate stamps a
receipt with it, and that is `ClockHealth::now` -- Unix seconds, with
an uncertainty beside it, the clock a token's `exp`, `nbf` and `iat`
are judged against. The collector added `deadline_ms` to the same
number, so a 1,500 ms deadline was 1,500 seconds, and a subsecond one
was a whole second or nothing. Inert in the daemon, because `expire()`
was never called there; live in every test that expressed a deadline
in ticks and happened to count ticks in whatever unit made it pass.

**What it is now.** Two inputs at the boundary, distinct at the
signature. `ClockHealth` is untouched: it authenticates, and its units
are load-bearing there. Beside it, `MonotonicMillis` -- a reading of a
monotonic clock in milliseconds since an origin the caller chose -- is
what a request's deadline and a destination's repeat schedule are
measured on. The collector holds no clock of its own; coordd reads its
loop's `Instant` and passes the value in, which is the same reading
task-c01 already used for re-offers, now under a type rather than as a
bare `u64` beside the other bare `u64`. Submission, retry attachment,
expiry and the repeat schedule share that one time base, so a step in
the wall clock -- a correction, a leap, an operator's mistake -- moves
nothing the collector is waiting on, in either direction.

`coord-collector/tests/deadline.rs` holds the cases: 1,500 ms not
expired at 1,499 and expired at 1,500; measured from the presentation,
not the origin; 250 ms at 250 ms; zero never; a retry restarts it; a
day's wall-clock jump with ten milliseconds of local time expires
nothing, and local time passing with the wall clock standing still
expires exactly what is due; repeats and deadlines compared against
the one reading. Expiration reports and retains, as before: a caller's
deadline is not the lifetime of accepted work.

**Not done here, and said so.** `expire()` is still not called from the
serving loop. Wiring it -- a timeout response on the caller's stream,
the stream's cleanup, the attached-request bookkeeping -- is a
behaviour change of its own, with its own tests, and is a named
follow-up rather than something a unit fix carries in by the way.

### What the benchmark harness had to get right to find these

A closed-loop benchmark would not have found the fifth or the sixth. It sends the next
request when the previous one returns, so a domain that serializes work
looks like a domain with a long service time and a perfectly respectable
throughput curve.

`crates/coord-wan-bench` schedules arrivals against absolute instants
from one start, and separates the wait before an operation started from
the operation itself and from the whole thing. That is what made the
findings legible rather than mysterious. A closed-loop harness would
have reported "throughput fell and latency rose", which is the shape of
a slow system. What the open-loop run showed instead was a fixed count
of fast completions followed by nothing at all, identical on every
repetition and unchanged by a fifteen-fold longer deadline. A count that
does not move when the deadline moves is a resource that ran out.

The same separation is what distinguishes the third finding from that
one. Adding a second caller does not move a count; it collapses the
completion rate while the service times of the few that get through stay
ordinary. That is a different shape, and it is why the two are written
up as two things rather than as "it gets slow under load".

The fourth needed something else again: a run that succeeds, followed by
a run against the same domain that cannot start. One invocation per row
is what made that visible. A harness that stood a domain up and tore it
down inside each row would have reported six healthy rows and never the
state the first one left behind.

The three-distribution split is not decoration. `queue` says whether the
harness was the bottleneck, `service` says what the operation cost once
it started, and `whole` — scheduled arrival to answer — is the only one a
headline may quote. A run that reported only the middle one would have
reported this defect as good news.

### Two rules the report inherits rather than invents

Every metric the harness did not read is absent *with a reason*, never
zero, exactly as `coord_daemon::metrics` does it. The daemon renders its
stage, synchronization, commit-return and frontier metrics on its own
startup and shutdown report and not on a socket a benchmark can poll, so
the report says `NoEndpoint` rather than estimating. Journal
synchronization and commit-return stay separate fields, because they are
separate things and neither stands in for the other.

And `--durability` is required. A latency figure without the durability
it was obtained under is not a slow result or a fast one; it is not a
result.

### What the impairment script actually is

`scripts/bench/wan-topology.sh` puts kernel delay, loss and asymmetry on
the exact UDP port pairs that cross a region boundary, and can drop a
region's traffic entirely while its voters keep running — which is the
Section 21.5 region loss, and is a different experiment from killing the
processes, because a partitioned voter still holds what it promised and
rejoins.

It is one host with netem on loopback. That gives real queues, real
reordering and real timer behaviour, and it does not give a shared
physical link, competing traffic or a route change. The script prints the
`--impairment` line for the run that follows rather than letting the
benchmark infer one, and a run that states no impairment says exactly
that instead of implying there was none.

## A mesh that is dialled once heals only by restarting it

task-d03. Both planes were dialled when the serving loop started and
never again: a closed connection only refreshed the `peers connected=`
line. The transport ends every connection at its age cap (twelve hours
by default) or when it goes idle, so a dropped link stayed down for the
survivors, a restarted voter was dialled again by nobody, and half a day
after start the whole domain went quiet.

`bins/coordd/src/redial.rs` is the schedule that keeps dialling, one
entry per voter of one plane, handed time so it is tested without a
clock. A voter whose link is held costs nothing. A voter whose link was
just lost is dialled at the floor (250 ms). A voter that stays away is
dialled at a rate that halves on every failure down to one attempt per
ceiling (10 s), and never stops. Every wait is jittered per voter and
per attempt, so the survivors of one event do not dial in step. A
failed dial to a voter whose link is held schedules nothing, because in
a full mesh one of each pair's two connections is closed when they meet
and the loser's error is not an unreachable voter. In practice the rule
that decides is "held at the next look wins": the accepting end writes
`HelloAck` before it registers the connection, so a collision loser's
dial usually returns `Ok`. It schedules a floor dial, which the next
pass cancels when it sees the link held.

On the peer plane "held" means both lanes, control and bulk. Payload
catch-up travels on the bulk lane, so a voter whose bulk lane alone
closed, or whose bulk dial failed after its control dial succeeded, is
dialled again for that lane. A dial counts as reaching the voter only
if every lane it dialled did. An ended dial is taken at the top of every
pass, not only by the loop's select, because that arm is polled after
the voter's own work and both planes' sockets. On a busy domain it might
never be reached, and a dial whose end is never taken leaves its voter
in flight and never dialled again.

The loop drives it through the `Deadline` mechanism it already had. It
looks at which voters a connection is holding, starts the dials that are
due, and wakes when the next one falls due. A dial runs as a task of its
own, in a `JoinSet` that the domain drops with it. The loop does not
wait on it, because an absent voter costs a whole handshake timeout.
That needed `coord_transport::Dialer`, the part of a `Transport` that
opens connections without owning its event queue. `Transport::connect`
is now that code.

Two consequences were not in the plan entry:

- **Serving no longer waits for the first dials.** The startup dial was
  awaited before the loop served anything, with the control and bulk
  lanes dialled one after the other. A voter restarted while another was
  down sat about ten seconds deaf to its domain, two handshake timeouts
  on the absent peer. The first dials are now the schedule's, due at
  once, and go out on the loop's first pass. A submission that arrives
  first was always correct: an unreachable voter contributes nothing and
  the quorum rule decides.
- **A returning link brings its re-offers forward.** When a voter's
  submission link returns, `Collector::reachable_again` makes what it is
  owed due now rather than at the backed-off time its schedule had
  reached.

The acceptance tests run real daemons:

- `links_the_age_cap_ends_are_dialled_again_on_both_planes` shortens the
  age cap to three seconds, through a debug-build-only
  `COORDD_TEST_CONNECTION_AGE_MS`. Every voter loses and regains every
  link on both planes, then establishes a request.
- `a_restarted_voter_is_dialled_again_by_the_survivors` shows the
  survivors' collector links return. A restarted voter's own dials never
  restore those, because an inbound collector connection carries no
  replica identity.
- `a_submission_made_while_its_voters_were_away_is_delivered_when_they_return`
  leaves voter 1 alone with a pending put and restarts voter 2. The
  answer arrives without a retry.

With the schedule reduced to dial-once, all three fail. A killed voter
closes nothing, so the survivors only see its links go at the
transport's thirty-second idle timeout. That is a detection delay, not a
healing one, and it is left as it is.

It has one consequence for a restart. A peer link is kept by the
connection the lower replica identity dialled, which both ends compute
the same way. A survivor with the lower identity still holds the link it
dialled to the killed voter until that link idles out, and every dial
from the restarted voter loses the collision to it and is closed. A
voter restarted inside the idle timeout therefore rejoins the peer plane
only when the stale link ends: up to thirty seconds late, not never. The
handshake carries no boot identity that would let the survivor tell a
restarted peer from a live one. Telling them apart needs one, or an
age rule that is safe against the initial dial race, and that is left
for later. The third test waits for voter 1 to see both planes' links
go before voter 2 is restarted. Restarting sooner made it fail about one
run in ten, when the answer arrived after its forty-five-second bound.

## A session a replica has not projected yet is not a refused one

A task-j09 follow-up. Ahead of admission, a frontend looks its durable
record up for a retained answer (`Domain::retained`). It went through
`retry::resolve`, which answers `NoSession` both when the session row is
absent and when it is present and can no longer execute, and the
frontend refused both as "the session may no longer execute". On a
voter that has just restarted and is still catching up, a caller binds
(the binding comes from a committed session-creation command) and asks
at once, before this node has projected that command. The session exists
and the request was refused. The multi-host test found it under load: it
failed 2 to 3 times in 8 from task-d01 up.

`resolve_retained` now draws the line `retry::resolve` does not. An
absent row is `None`: the request goes on to admission, and execution
decides it at its own position, as for any request with no record here.
A present row is resolved as before, and one that is retired, or whose
rule is disabled or regenerated, is still refused. `retry::resolve`
itself is unchanged, and the binding check still precedes all of this,
so an unbound or foreign caller never reaches it.

Absent means "not yet" because a session row, once written, is never
deleted within a cluster. That is an invariant of the planner, not of
the types: `Mutation::SessionWrite` carries an `Option`, and
`materialize` maps `None` to a delete. Every `SessionWrite` the planner
makes carries a record, retirement is a flag on it, compaction does not
touch `SessionV1`, and a local checkpoint carries every collection. A
cross-cluster restore drops sessions, but those retry keys fail
`WrongCluster` at admission. Were a row ever deleted, the request would
reach admission and `retry::admit` would answer `UnknownSession`: a
wasted replicated round trip, never a second execution.

`serve::tests::a_session_this_node_has_not_projected_is_not_yet_and_a_retired_one_is_refused`
makes the three states on a model store: no row, a live row, a retired
row. With no row, `retry::resolve` alone says `NoSession` and the lookup
says nothing. Without the absent-row check, the test fails at the first
state.
`serve::tests::a_caller_bound_on_a_node_that_is_behind_is_admitted_not_refused`
asks it the way a caller does. It binds a real frontend over a store with
no session row, through the frontend's own establishment: the bind is
held, and the session-creation outcome settles it. The bound caller then
sends a put, and the lookup ahead of admission (`retained_answer`, which
`Domain::retained` calls with its frontend and store) says nothing. The
frontend admits the put. With the row written retired, the same put is
refused `NOT_ADMITTED` under its own command id. Without the absent-row
check, the first question is refused and the test fails.


## A host list is a certificate change before it is an address change

task-d04. `coordd` had no single-host assumption, but the harness did,
and the part of it that mattered was not where it listened. A voter
verifies a peer's certificate against the host part of the catalog
address it dialled (`peers::server_name`), and the harness issued every
node certificate for `127.0.0.1` only. Placing a node at `127.0.0.3`
with an unchanged certificate gives three daemons that each start
cleanly and never link: `peers connected=0 of 2` for ever, which reads
as a firewall. That was checked by hand against
`multi_host.rs::a_domain_placed_on_three_addresses_serves_and_takes_back_a_restarted_voter`,
with the placed nodes issued loopback-only certificates: no voter
reached the mesh and the test failed. It is not a test of its own. The
name is only reachability; the binder still decides which voter answered
from the node-identity URI, so the extra SAN grants nothing.

Three smaller things the plan entry left open:

- **`coordd` opens a relative path against its working directory**, not
  against its configuration file. The daemon was not changed. A placed
  node's `coordd.toml` names everything relative to its own directory,
  which holds its own copy of the genesis and the catalog, and the
  harness runs a bundle from inside it. It recognizes one by the note
  the bundle's configuration carries (`domain::BUNDLE_NOTE`). A
  single-host configuration is still run from the caller's directory,
  because its paths are whatever the run directory was given as, and a
  relative run directory has always been relative to the caller.
- **Per-address listeners, not wildcards, by default.** Binding the
  placed address lets three "hosts" on `127.0.0.2`-`127.0.0.4` use the
  same fixed ports, as a deployment would, which three wildcard
  listeners on one machine could not. A DNS name has to bind the
  unspecified address, because a strict configuration's listener is a
  socket address, and so does `--listen-any` for an address behind NAT.
  A wildcard QUIC listener answers from the address a datagram arrived
  at. That was checked by provisioning three voters on this container's
  one non-loopback address with `--listen-any`: they formed the mesh,
  and the credential endpoint answered TLS on that address from
  `0.0.0.0`.
- **The credential endpoint's containment is checked against its
  certificate.** It signs for any assertion, so where it listens is all
  that contains it. Off loopback it binds only a host its certificate
  was issued for, on the port its URL names. That opt-in is made at
  provisioning, when the certificate is made. Editing `harness.json` to
  name another host does not produce a certificate for that host, so
  the bind is still refused
  (`provision.rs::the_issuer_leaves_loopback_only_for_the_host_it_was_provisioned_for`).
  The check is an allowlist: an issuer certificate names the issuer and
  exactly one host (`issuer::reached_at`), and the URL has to name that
  host. It was first written as a denylist, which missed the issuer's
  own name: every issuer certificate carries it, loopback ones included,
  so a URL naming it passed for any domain. A host that only means
  loopback, a loopback address or `localhost` and the names under it,
  never lets the endpoint bind anything else, and `--issuer-listen`
  refuses `localhost` at provisioning. It would otherwise be a DNS name,
  and a DNS name binds the wildcard.

Provisioning without a host list was compared against the previous
binary rather than only against a test written afterwards. Both wrote 45
files with the same names and modes, the same `harness.json` and
`coordd.toml` texts, and the same subject alternative names. The only
differences were the run directory, the free ports, and the freshly
generated keys and what embeds them (the genesis voter keys and the
JWKS). `provisioning_without_hosts_writes_what_it_always_wrote` pins
the same things.

The acceptance lives in `bins/coordd/tests/` rather than in the
harness's own tests, because that is where the `coordd` binary is built
beside the test. `coord-harness` and `coord-wan-bench` are
development dependencies there, an edge the dependency policy excludes
by design. The Kine half is `scripts/e2e/multi-host-local.sh`, which
the certification workflow runs. Neither is the runbook followed on
three real hosts, and `docs/operations/multi-host-test.md` says so
rather than recording markers nobody has seen.

## A credential that is renewed early never has to be extended

task-d02. task-58 made the renewal arithmetic and left it reachable only
through `coordd inspect`: a serving node built its endpoint identity
once, never asked the issuer for anything, and went out at its leaf's
`notAfter` until an operator restarted it on a renewed one. Short-lived
leaves are the design's answer to revocation, and without a driver they
were also a scheduled outage of every node.

The driver is three pieces, split the way `redial` split task-d03's.

- **`bins/coordd/src/renewal.rs`** is the schedule. It is handed unix
  milliseconds and answers `Wait`, `Enroll`, `InFlight` or `Expired`, one
  enrollment at a time. A failure waits a jittered backoff that doubles
  from one second to five minutes. A wait that would cross the deadline
  becomes one last attempt a second before it, and after that the
  deadline itself. `Expired` wins over everything, an attempt in flight
  included: while one is out, the loop is woken at the deadline, not when
  the attempt answers.
- **`bins/coordd/src/enroll.rs`** asks the issuer and judges the answer.
  It posts to `/enroll` over a client with no redirects, no environment
  proxy and bounded time. The assertion is read from its file at every
  attempt, because the platform rotates it in place. The request is
  signed with the key the node already holds, which is what makes the
  answer a renewal of the committed key. The answer is refused, and the
  node stays on its current leaf, unless it names the same cluster,
  node, incarnation and role, certifies the same key, classifies as
  `Renewal` against committed membership (for a voter), keeps every DNS
  name and address of the current leaf, ends later, and chains to the
  trust bundle under the check a start makes (`coord_daemon::verify_chain`,
  now shared by both). An accepted leaf is written over
  `node_certificate` atomically, beside it and renamed, with the file's
  own mode, before anything presents it. So what a node serves on is
  always what a restart would come back on.
- **`Transport::set_identity`** puts it into service. The endpoint's
  server configuration is replaced through `quinn::Endpoint::
  set_server_config`, which only new incoming handshakes see. The client
  configurations moved out of `Transport` and `Dialer` into the
  endpoint's shared state, read at each dial, so a dialer taken before
  the renewal presents the new leaf on its next dial. Nothing already
  connected is touched.

That last point is the no-drop property: a renewal closes nothing at
the swap, because the old leaf's end already reaches every connection
made under it, and it is still hours away when a node renews. Each peer
holds the old leaf's `notAfter` as the deadline of every connection it
authenticated under it (task-58). The node holds the same deadline from
its own side: every connection ends at the earliest of the peer's
credential deadline, the end of the leaf this end presented on it, and
the age cap (design Sections 10.4, 20.4). Those close as `Expired`, and
task-d03's re-dial brings them back under the new leaf, which the peer
binder admits as `Renewal`. A caller connected before the renewal is
served on its connection up to the old leaf's end and then reconnects
under the new one.

The transport asks the binder for its own leaf's end, as it does for a
peer's, so one component answers both. Past that end it refuses every
handshake in either direction: a dial returns
`TransportError::CredentialExpired`, and an incoming one is refused
before the TLS exchange and reported as a `Closed` with `Expired`.
`set_identity` moves the end to the renewed leaf's for handshakes that
start after it. A handshake that started before is bounded by the end
read before it, which a renewal only moves later.

### Five decisions the plan entry did not make

- **The lifetime asked for is configured, not copied.** The issuer
  back-dates `notBefore` by its clock uncertainty, so a lifetime read off
  the current leaf is a little longer than the one asked for it. A node
  that asked for "the same again" would ask for more on every renewal,
  until the issuer's policy refused it at some due point weeks in. So
  `renewal.lifetime_secs` is required.
- **The issuer grants addresses as well as names.** `RolePolicy` gained
  `ip_addresses`. A catalog may list a voter by IP literal, and a peer
  dialling it checks the certificate's IP SANs. An issuer that could only
  grant DNS names would renew a node reached by address into a leaf its
  peers refuse. The renewal check refuses such a leaf anyway, since it
  drops an address. Without this field it could never be issued one it
  accepts.
- **Plain HTTP only for a loopback issuer, and only in a test build.**
  `issuer` must be `https://`. `allow_insecure_loopback = true` admits
  `http://` to `127.0.0.1`, `[::1]` or `localhost`, decided by parsing the
  host. It is for the tests, which serve `coord_node_issuer::router`
  in-process. The field stays in the schema, so one configuration parses
  in every build, but only a build with debug assertions accepts it set.
  A release build refuses it at validation as
  `ConfigError::TestOnlySwitch("renewal.allow_insecure_loopback")`,
  because Section 20.5 forbids insecure switches in production artifacts
  and Section 22.1 already calls development HTTP loopback test-only. A
  production node renews at an `https://` issuer, with `issuer_roots`
  where the issuer is not publicly rooted. A URL with userinfo, a
  query or a fragment is refused, so no report can carry a credential by
  naming the issuer. The host and port are checked for either scheme,
  and the enroller parses the URL at startup as its client will, so a
  URL the client would refuse fails the start and `--check` rather than
  the first due attempt. `issuer_roots` pins the issuer's TLS roots.
- **Every node stops at its leaf's end, renewing or not.** A node
  ends its serving loop there and exits with status 2, reporting
  `phase=quarantined reason=credential-expired`
  (`QuarantineReason::CredentialExpired`), so an operator watches for one
  signal whatever the configuration. A node without `[renewal]` says
  `renewal not-configured` next to its leaf's `expires_at` at startup,
  and `renewal not-configured expires_at=N: ...` when it stops. Its
  transports already refuse every handshake and end every connection at
  that instant, so what it would otherwise leave is a process that
  reaches nobody: the intended fail-closed is to stop rather than
  half-serve. This is a behaviour change for a deployment on
  short-lived leaves that does not renew. The harness's leaves are valid
  until the year 4096. The deadline is raced against the whole serving
  loop, not only checked at the top of each pass: a pass can wait inside
  itself on a slow caller, and nothing in it looks at the time while it
  does. When the deadline wins, the loop is dropped wherever it was
  waiting, as a crash would drop it.
- **The spread fits the leaf.** `jitter_secs` (default an hour) is a
  spread over a fleet, and a leaf lasts whatever the issuer granted. On
  an hour-long leaf, due at forty minutes, an unbounded hour of jitter
  put most nodes' due point past the end, clamped to a second before it:
  one attempt, then the node stopped. The jitter is bounded to half the
  window between the due point and the leaf's end, which keeps the
  spread and leaves the other half for retries. `coordd inspect` reports
  the same bounded due point.

What the enroller checks before the first due point, when it is built at
startup and under `--check`: that the node certificate file holds
certificates only, since a renewal rewrites it with the chain alone and a
key kept in the same file would be written away (the process serving on
from memory, the next start refused, and for a voter no way back but a
committed replacement); that the file is not read-only; and that a file
can be created beside it. An install failure names the path. A renewed
leaf must also keep every extended key usage the current one carries. The
chain check verifies a leaf as a client certificate, so a clientAuth-only
renewal would pass it and then fail every handshake the node serves.

Two edges of the swap. An answer that lands at or past the leaf's end is
not put into service, because the deadline does not move. The leaf is on
disk, so a restart comes back on it. If the peer plane refuses a renewed
leaf that the api plane took, the api plane goes back to the current one
and the attempt fails like any other, so the two planes never present
different leaves. The enroller classifies a voter's renewed key against a
copy of the committed membership taken at startup. task-m03, which
installs a new membership into the running daemon, has to reach that copy
as well.

X.509 counts the `notAfter` second as valid, and `RenewalPolicy` counts
it as expired. The node stops at the start of that second. A peer that
re-dials within it can still complete a handshake under the old leaf,
and closes the connection at once, because its deadline has passed. The
three-voter test waits two seconds past the boundary and then requires
the mesh to stay quiet, because a count read at the boundary can say
`2` for a node its peers are about to refuse.

### What the tests show

`bins/coordd/tests/cli.rs` runs real daemons against an issuer served
in-process over loopback HTTP. The issuer signs with the domain's own CA
and verifies a Kubernetes-style assertion the node reads from a file.

- `a_leaf_that_falls_due_is_renewed_in_place_and_serving_carries_on`: a
  single voter holds a thirty-second leaf, and the issuer is down at the
  due point. The node reports the failed attempt, and the issuer is
  started. The node renews, and the file holds the same key with a later
  end. A caller bound before the renewal is served until the old leaf's
  end, and its connection is closed there as `Expired`. A new caller
  then connects and is served under the renewed leaf.
- `with_the_issuer_down_a_node_serves_to_its_deadline_and_stops_there`:
  an eighteen-second leaf and no issuer. The node serves a put after the
  due point and exits with status 2 at the deadline, not before. When
  the issuer comes back afterwards, a restart is refused before any
  store is opened.
- `a_node_that_does_not_renew_stops_at_its_leafs_end_like_one_that_does`:
  a twelve-second leaf and no `[renewal]`. The node serves a put, then
  exits with status 2 and `reason=credential-expired` at the leaf's end,
  not before. Its caller's connection was closed as `Expired`.
- `peers_admit_a_voters_renewed_leaf`: voter 1 of three renews. The old
  leaf's end closes its links, both peers take it back and hold it, with
  no identity refusal. A request through voter 1, the leader, is
  established.
- `coord-transport`'s
  `a_renewed_identity_is_presented_on_new_handshakes_and_open_ones_are_left_alone`
  shows the swap at the transport. A warm link carries a frame after it.
  A node that admits only the renewed leaf can connect in, and a dialer
  taken before the swap presents the renewed leaf.
- `coord-transport`'s
  `a_connection_ends_with_the_leaf_this_end_presented_and_nothing_is_made_under_it_after`
  shows the local bound. The far end states no end for the leaf, so
  only this end's rule closes the connection. Past the leaf's end, a dial
  is refused as `CredentialExpired` and an incoming handshake is refused.
  After `set_identity`, both directions work again.

Negative controls, run by hand. With the driver disabled (`renew`
doing nothing), all three renewing daemon tests fail. Without the local
bound in `spawn_expiry`, the transport test fails when the connection
outlives the leaf. Without the dial refusal, it fails because the dial
succeeds, and without the accept refusal, it fails because the
handshake is accepted. With the deadline raced only where renewal is
configured, the non-renewing daemon test fails because the node keeps
running. With the leaf renewed and
written but never swapped into the transports, the single-voter test
fails when the late caller's handshake reports `certificate expired`,
and the three-voter test fails when the peers do not take voter 1 back.

### What is left

- **The collector's credential is renewed by the follow-up.** A process
  that runs a voter and its domain's frontend submits to other voters as
  the collector, with its own certificate (`collector_certificate`), and
  `set_identity` leaves that certificate as it is. See the next section.
- **The trust bundle is not reloaded.** A staged CA rotation that
  replaces the bundle still needs a restart. A leaf renewed under a new
  root that the running node does not yet trust is refused by the chain
  check, and the node stays on the leaf it has.

## The collector's leaf is renewed like the node's

The task-d02 follow-up. task-d02's acceptance says collector and
observer roles renew the same way as a voter, and a process that runs a
voter and its domain's frontend presents two leaves. One is the node's,
which both planes serve as and a voter dials its peers as. The other is
the collector's (`collector_certificate`), which names the same node as
`Frontend` and is what the frontend presents when it submits to another
voter. task-d02 renewed only the first, so the collector's leaf ran out
on its own schedule, and from then on the frontend could reach no other
voter.

Each leaf is now a `Renewing` of its own, with its own schedule, attempt
and deadline, told apart by `serve::Principal`. Both use the same
`[renewal]` section and the same enroller, and each is signed with its
own key. A collector's renewal keeps the collector's key, as a node's
keeps the node's. Committed membership has nothing to say about a
collector's key, so the collector's enroller skips that classification.
Every other check still applies: same node, incarnation and role, same
key, same names, a later end, and a chain to the trust bundle.

- **The request names its role.** One workload presents one assertion
  for both leaves, and the issuer answered with the first of that
  workload's rules. A workload holding a voter rule and a frontend rule
  for the same node would have both renewals answered by whichever came
  first, and the other refused as a change of role. The enroll body now
  carries `role`. `authorize` takes the first rule that matches the
  workload and grants that role. That is a choice among the workload's
  own rules, never a grant: a role it holds no rule for is refused as
  `NoRule`. A request without `role` keeps the first-match rule.
- **`Transport::set_api_client`** puts a renewed collector leaf into
  service, beside `set_identity`. It replaces the api-class client
  configuration and the collector's end, for dials that start after it.
  A `Dialer` taken before is covered, and nothing open is touched. The
  node's leaf, which every accepted handshake presents, is left alone. It
  is refused on an endpoint built without a separate credential, because
  a renewal does not add a second principal. Both planes are updated, and
  the api plane is rolled back if the peer plane refuses, as for the node.
- **Every leaf ends serving at its `notAfter`.** `main` races the
  deadline of each leaf against the serving loop, so either one ends it
  with status 2 and `reason=credential-expired`. A frontend whose
  collector can no longer reach another voter is half a node, the same
  half-serving the task-d02 decision rules out. Where nothing renews a
  leaf, its deadline is fixed at startup, and the stop names it: `renewal
  not-configured expires_at=N: this node's leaf ...` or `collector
  renewal not-configured expires_at=N: this node's collector leaf ...`.
- **The collector's leaf is tied to the node at start.** Before this,
  it was only read: the chain and the key file's mode, no chain check
  and no look at whom it names. So a collector leaf for another node or
  incarnation was presented as this node's, and renewal kept it so,
  because a renewed leaf is compared with the leaf it replaces and not
  with the node. `enroll::collector_for` now makes the node leaf's
  start-up check of it (`verify_chain`), and then requires it to name
  this node's cluster, replica and incarnation, in `Frontend` or
  `KineCollector`. A refusal stops the start, and `--check`, with status
  2 and `the collector certificate at P is not this node's collector:
  ...`. The gap predates this change (task-j08 introduced the
  credential); renewal is what made it last.
- **Both leaves are reported.** The startup report has a `renewal ...`
  line and a `collector renewal ...` line, `configured` with the due point
  or `not-configured`. `coordd inspect` adds `collector leaf issued_at=
  expires_at= renewal= driver=`, and the stopping report has one line per
  renewal.

### What the tests show

- `enroll::tests::a_collector_leaf_must_be_this_nodes`: leaves in
  `Frontend` and `KineCollector` for this node pass. Each of these is
  refused for what it is: another node, another cluster, another
  incarnation, the voter role, a leaf from another authority, and a key
  that is not the leaf's.
- `cli::a_collector_leaf_for_another_node_is_refused_at_start`: the same
  domain issues this node a collector leaf naming replica 2, then one
  naming this node as a voter. `--check` refuses each with status 2 and
  opens no store. With the check in `main` disabled, both pass `--check`
  and the test fails.
- `coord-node-issuer`'s
  `a_request_that_names_its_role_is_answered_by_that_rule_of_the_workload`:
  one workload holds a voter rule and then a frontend rule for the same
  node. Without a role, the voter rule answers. With each role named, that
  rule answers. Naming a role the workload has no rule for is refused as
  `NoRule`.
- `coord-transport`'s
  `a_renewed_collector_credential_is_presented_on_api_dials_only`: a
  server that admits only the renewed collector leaf refuses the old one,
  and after `set_api_client` admits the dial and a dialer taken before
  it. The endpoint still dials a peer as the node. An endpoint without a
  separate credential refuses the call.
- `a_collectors_leaf_is_renewed_and_its_links_come_back_under_it`: voter
  1 of three holds a 36-second collector leaf and a long node leaf, and
  the issuer lists the voter rule first. The startup report and `inspect`
  name both leaves. The collector leaf is renewed and written with the
  same key, a later end and role `Frontend`, and `node.pem` is
  unchanged. Past the old collector leaf's end, voter 1's `voters
  submittable=` falls and comes back to 2 under the renewed leaf, and the
  node does not stop.
- `a_collector_leaf_nothing_renews_ends_the_node_at_its_end`: with no
  `[renewal]` and a 12-second collector leaf, the node exits with status
  2 and `reason=credential-expired` at that leaf's end, long before its
  node leaf's end.

Negative controls, run by hand. With `role` left out of the request, the
three-voter test fails: every attempt comes back as a voter and is refused
as a change of role. With the renewed collector leaf never put into
service, it fails because voter 1's collector links do not come back.

## A domain whose leader stops has no leader

task-d01. The protocol machines could campaign, win, and step down, but
nothing in `coordd` ever asked them to. The genesis ballot's leader was
the only leader a domain had, and stopping that one process stopped
every write.

**When to campaign** is `bins/coordd/src/election.rs`, a schedule handed
time so it is tested without a clock. A voter is without a leader when
it does not lead and holds no control link to the voter its ballot
names, or when its ballot names itself and it does not lead (a restarted
leader, or a campaign of its own not yet won). No heartbeat was added:
the transport keeps a link to every voter, re-dials it (task-d03), and
closes one whose peer stopped answering at its idle timeout. A voter
without a leader waits a jittered patience (1 s, scaled into 0.75 to
1.25), campaigns only while it can reach a majority of voters counting
itself, and doubles its wait after each campaign that produced no leader,
up to 16 s. An operator asks a voter to campaign with `SIGUSR1`. The
request goes on the next pass that can reach a majority, whether or not
the voter has a leader. Patience and ceiling are constants, not
settings. The configuration schema is unchanged.

**How a campaign goes** is `Voter::campaign`. The ballot moves first, to
the successor of the highest ballot the voter holds or has promised, so
the promise it makes itself is recorded under the ballot it promises.
The follower machine then campaigns. The store is fenced at the new
ballot last, which refuses what was still queued under the old one. A
candidate's `NewLeader` is adopted the same way in `Voter::on_peer`. If
it is above the voter's ballot, the voter moves to it before the machine
steps, fences if the machine promised, and moves back if it did not.
`Voter::follow_machine` runs after every peer frame and on every turn.
It adopts any higher ballot the machine promised by another path and
changes role when the machine says so. A follower that won converts with
`Leader::from_recovered`. A deposed leader converts with
`Follower::from_recovered` and replays the Sync it received while it
still led. The conversion happens in place inside `Node`. The store, the
outbox and every connection carry on.

**A voter that missed the election** would never hear it. A campaign
asks every voter once. One that was down or cut off comes back still
leading, or still following, a ballot the domain has left. So a leader
that won a ballot keeps the selection it won with (`Node::won`). When a
voter's control link returns, the leader sends it `NewLeader` for its
ballot and the Sync it won with (`Voter::welcome`). Both are needed. A
voter that had promised the ballot but not received its Sync before it
stopped refuses a `NewLeader` for a ballot it has already promised, so
it would send no promise and never be sent the Sync on one. A voter
that has not promised refuses the Sync, harmlessly, and promises on the
`NewLeader`, and its promise is answered with the Sync again. A second
copy of the active ballot's Sync changes nothing.

**A restart comes back at the ballot it had, and never leading it.**
`main.rs` used to start every replica at the genesis ballot, as its
leader or as a follower. It now starts at the ballot the recovered
promise row holds and votes in the configuration of the ballot it was
synchronized to. It comes back as a follower of that ballot. The one
exception is the genesis leader on a store that has taken part in
nothing: no promise, no records, no payloads, nothing executed, no Sync,
and a zero frontier. A leader's command table, its proposals and its
sequence numbers live in memory. A leader that restarted and went on
leading its ballot would propose again from sequence zero with no memory
of what it had proposed. Its followers would accept, since they check
the ballot and the leader and not that sequences only go up, and a new
command could take an order that contradicts one the domain had already
committed. Replicas would diverge with nothing to detect it. The
survivors cannot prevent this, because a leader killed and restarted
before its links idle out was never missed. A restarted leader is
instead a follower of a ballot that names itself and that it does not
lead, which the election counts as leaderless. It campaigns for the next
ballot, and that ballot's recovery rebuilds from a majority what the
leader lost. A campaign whose Sync was bound before a stop is not taken
up either, since taking it up would make the replica that ballot's
proposer again. Nobody publishes that selection. Task-26 forbids
publishing a different one, not publishing none, and the next campaign's
recovery reads what the voters that received it kept. Every restart of
a single-voter domain is therefore a campaign of one, a patience after
start.

**The collector follows its voter.** Evidence is counted under a ballot's
configuration. The co-located collector is reconfigured when the ballot
its voter votes in has changed: after every peer frame, before that
frame's output reaches it, and on every turn. Waiting for the turn would
have the evidence produced by the step that activated a ballot refused
as the old ballot's, and recovered only by a re-offer. That voids what it counted
under the old ballot, and its pending commands collect afresh. A
frontend-only process has no voter to follow. It keeps counting under
the genesis ballot and establishes nothing after an election. That gap
stays open until the collector learns the ballot from the evidence it
is sent.

**Seen on stderr:**

- `this voter leads ballot N`, `this voter follows ballot N led by X`,
  or `this voter is a candidate for ballot N`, whenever the role or
  ballot changes.
- `this voter campaigns for ballot N (no leader)` or `(asked to)`.
- A count of transitions the fence refused, as definitely not committed.

The acceptance tests are these:

- `the_survivors_of_a_stopped_leader_elect_another_and_it_follows_when_it_returns`
  runs three daemons and kills the genesis leader. The survivors elect
  one of themselves once the leader's links end at the idle timeout. A
  read returns the value written under the old leader, and a write is
  established. The old leader, restarted, follows ballot 1 and the
  domain keeps serving. Without the campaign the survivors never elect.
  Without the welcome the old leader comes back leading ballot 0.
- `a_leader_restarted_before_it_is_missed_campaigns_rather_than_resuming_its_ballot`
  kills the genesis leader and starts it again at once, while the
  survivors still hold its old links. It does not lead ballot 0. It
  leads ballot 1, the survivors follow it, and every voter reads the
  value written before and then the value written after. With the old
  restart rule it comes back leading ballot 0.
- `an_operator_moves_leadership_and_the_old_leader_steps_down` sends
  `SIGUSR1` to voter 3 while voter 1 leads. Voter 1 converts in place and
  the domain serves under ballot 1.
- In process, `a_follower_that_campaigns_leads_and_the_domain_serves_under_its_ballot`,
  `two_candidates_at_once_end_with_one_leader` and
  `a_leader_that_missed_the_election_authorizes_nothing` show the three
  cases. A campaign is won by a majority. Two simultaneous candidates end
  with the higher ballot's leader and one execution per command. A leader
  cut off from the election gets nothing established and nothing
  executed on its word. Without the role change the first fails.
- The voter tests check the ordering. A campaign's promise and a
  candidate's promise are each submitted under the ballot promised and
  fenced there. A `NewLeader` the machine refuses moves nothing.

**A promise that does not become durable** moves the voter back. The
machine counts a promise in flight as promised, so the voter fences at
it. If the row then fails, the machine is back at the ballot it had, and
`follow_machine` brings the voter's ballot back to it, so what the
machine does is stamped with the ballot it does it under. The store's
fence does not move back. Work stamped below it is refused and counted
until the voter promises that ballot or a higher one again. A voter that
does not vote is always safe.

What refused means matters, because the refusal lands in the serve loop.
Work already queued is refused by the fence itself, and its barriers fail.
Work the machine asks for afterwards is refused at submit, where the
journaled store answers `ObsoleteBallot`. That used to surface as
`DriveError::Submit`. On the turn path, a `DriveError` ends the serve
loop. On the peer path and the connection-submission path, it is logged
and serving continues. In that case the `?` in `Voter::on_peer` also
skips the revert, leaving a stamp at the candidate's ballot with a
promise that never resolves. The store wrapper now reports the refusal as
`Refused::Fenced`. What happens next depends on the role:

- **A follower serves on.** `Node::one_round` turns the refusal into what
  the fence reports for queued work: the barrier failed,
  `DefinitelyNotCommitted`, fed back to the machine. The send that waited
  on it is never released. This also closes the peer-path case above for
  `Fenced`. Every other refusal at submit still ends the loop on the turn
  path. `a_transition_refused_as_fenced_fails_its_barrier_and_the_voter_serves_on`
  has the store refuse a candidate's promise row as fenced. The voter
  sends no promise, follows the machine back to its ballot, and counts
  the refusal.
- **A leader stops**, with `DriveError::Fenced`. A leader whose promise
  to a candidate failed still leads its old ballot, because
  `Leader::deposed` reads the durable promise. Every batch it makes is
  then stamped below the fence and refused. If it served on, it would run
  out of proposal retries and stop proposing while still `Machine::Leader`.
  Neither it nor the voters holding its links would campaign, and the
  domain would stall. Stopped, it restarts as a follower of its ballot and
  campaigns (the restart rule above). This holds on every path. On the
  peer path and the collector-submission path a `DriveError` is otherwise
  only logged. A `Fenced` one is recorded instead (`Domain::fenced_stop`),
  and the loop ends on its next pass with the same message as a turn.
  `a_leader_whose_work_is_refused_by_its_own_fence_stops` fences the
  promise, fails its row as a group failure would, and then submits: the
  step ends `Fenced`. Without the leader arm, it serves on.
- **A follower's own campaign goes above the fence.** `Voter` keeps the
  highest ballot it fenced at, and `campaign` takes the successor of the
  highest of its ballot, its promise and that fence. After a candidate's
  promise fails, the successor of the first two alone is the old number
  plus one under the voter's own id. Where the candidate's id is higher,
  that ballot is below the fence, and the voter's own store would refuse
  the campaign every time. `a_follower_below_its_own_fence_campaigns_above_it`
  shows the campaign accepted above the fence. Without the fence in the
  successor, it is refused.
- **A fenced apply stops, and says why.** An application transition
  stamped below the fence is refused by the same check. It is a committed
  command being applied, and the batch carries the voter's current stamp,
  not the ballot the command was committed under. Failing its barrier and
  forgetting it is not an answer, because a committed command has to be
  applied at its position. `materialize::submit` reports it as
  `FENCED_APPLY`, and `Node::execute` turns that into `DriveError::Fenced`.
  The serve loop then says the voter stopped because its store's fence is
  above its ballot, and that a restart resumes at the promised ballot, as
  a follower that campaigns. The fence is held in memory only (it is not
  written, or restored at open or replay), and a promise row that
  definitely failed leaves no trace, so a restart heals every variant of
  this state. `composed.rs::a_transition_stamped_below_the_fence_is_refused_as_fenced`
  shows both kinds reaching the driver as fenced through `JournaledDomain`.

Re-promising is not done here. A driver-initiated re-promise would be a
second path to a promise. A machine-side one needs the machine to keep the
candidate, which `PromiseOutcome::Failed` drops; that is a
`coord-consensus` change, and promise rules belong to task-26. Releasing
the fence on a failed promise would be safe only if keyed to
`DefinitelyNotCommitted`, and `PromiseOutcome::Failed` is not keyed to the
failure class. The eventual fix is the machine-level re-promise. Until
then, a leader stops where serving on would stall, and so does an apply.
One harmless leftover: after a fenced promise, a follower's `report_due`
still requires the failed barrier until the next promise or campaign
replaces it.

**A campaign still under way is left to finish.** A campaign collects a
report from a majority, and a report carries what its voter holds, so on
a busy domain the collection can outlast the doubled patience. Replacing
it would discard it and raise the ballot every voter must promise again.
While a campaign of the voter's own is live, a leaderless voter waits for
it up to the schedule's ceiling (16 s) after it started. An operator's
request is not held back.

Recorded, not changed:

- A leader that becomes a follower drops its proposals, its votes, its
  early votes and the task-c02 replay store (`Follower::from_recovered`
  keeps the table and the records). Retries are then served from the
  table and the record path only.
- A stale leader that reconnects to a follower of the higher ballot, but
  not to that ballot's leader, keeps leading its own until the new
  leader's welcome reaches it. That affects liveness only, because a
  majority has promised the higher ballot and nothing is established on
  its word.
- A follower whose control link to the leader closes, while it still
  holds another voter, campaigns after about a second. That churn is
  bounded by the idle timeout: a link closes on a real departure or
  after 30 s of silence, not on a short blip.
- `SIGUSR1` exists only on Unix. Elsewhere leadership moves by election
  alone, and the operator-request arm never fires.
- A CLI election test waits for the transport's idle timeout plus
  patience, 45 to 70 s, because a killed process closes nothing.

**Surfacing the ballot before the promise is recorded** matters only
where a promise row can still be queued when the fence arrives. In
`coordd` it cannot: `Node` drives storage until nothing is queued within
the round that produced the row, so the row is durable before the fence
is set. With the pre-adoption removed, the daemon tests still pass while
the voter test fails. The stamp is still what the plan requires. A
promise recorded under the ballot the voter was leaving is a record that
says the wrong thing, and a store that queued across rounds would refuse
it.

### Repeated leader kills

The Jepsen shim's stress run (#98, `--fault leader`) kills whichever
voter leads every 25 s. On this chain it found three faults, all reached
only after a voter has served for a while, and the domain never elected
again:

- the restarted voter stopped with "batch refused: the queue is full";
- on its next restarts it panicked at `expect("installed")` in
  `Follower::advance_sync`;
- the survivors campaigned ballot after ballot and none of them won.

Each has a deterministic test that fails without its fix.

**A candidate asks again until it has every payload.** A candidate asked
each promised voter once for every payload its selection lacked. A peer
answers at most `MAX_PAYLOAD_TRANSFER` (8), so a candidate behind by more
than that got one batch and then waited for ever. The runtime's paced
asks went to the leader of the ballot it followed, which is the voter
whose loss started the campaign. Now:

- the campaign's missing set counts as missing, so those paced asks
  cover it;
- `request_payloads` asks the promised voters, not that leader, for a
  bounded batch of it;
- the campaign asks for the next batch as soon as the last was answered
  in full, or when a voter promises that was not asked yet.

Test: `a_candidate_missing_more_payloads_than_one_answer_carries_still_wins`.

**A retired command installs as executed.** A Sync names what every
reporter's durable ledger holds, which includes commands a voter already
executed and retired. `phase_of` answers EXECUTED from the tombstone, so
the installation took such an entry as ready and then found no record.
That was the follower's panic, and `Leader::repropose` had the same one.
Both now skip a command with no record.

A leader without the record cannot re-propose the command, so a voter
holding it at ACCEPT would wait for a vote that never comes. To close
that, the candidate marks as committed every selected entry it executed
itself. It does so only when the executed dependencies and facts agree
with the entry. For a retired command it compares them with its ledger or
with the durable row, which the selection waits for, and the binding
again for a command forgotten in between (task-d151); until then a
retired command was committed on the entry's word. With no row left the
campaign is refused. So it is, and the voter halts, where the row names
other facts than the entry: installing the Sync would halt it too, but
only after it won.

`commit_executed` visits the selected entries only, not `reproposed`. A command the candidate executed cannot be re-proposed only: it was committed, so a majority accepted it at a ballot no lower than the one it committed under. The promised majority intersects that majority, and accepting requires the ballot to be synced, so the source ballot's reports carry the command at ACCEPT or above, and the selection puts it in `entries`.

Test: `a_sync_naming_commands_this_voter_retired_installs_without_them`.

**A step that asks for more than the queue holds lowers first.**
Installing a Sync writes one row per selected command, and a new leader
re-proposes each one. `Node::one_round` submitted them all before
lowering any, the journaled store's queue (256 batches) refused the rest,
and the voter stopped. When it came back, it met the same selection. Now:

- `Persistence::has_room` answers the queue's own bounds;
- before each submit, `one_round` lowers what is queued until there is
  room, and feeds what became durable to the outbox and the machine;
- a lowering that moves nothing leaves the refusal to `submit`.

Test: `a_step_that_asks_for_more_than_the_queue_holds_is_carried_out`.

**What the stress run shows now.** With these fixes, five leader kills
in 120 s produce no exit and no panic, and every election completes. The
final read is still not served. The cause is the limit below, not
anything in this list.

**What is left: recovery carries the whole history.** Dependency rows
are never deleted, and `DurableLedger` reports every one. So a report,
and the Sync selected from reports, names every command the domain ever
ran. A voter remembers the commands it retired only for its last
`capacity` retirements. It cannot tell an older command it executed
from one it never heard of: `phase_of` answers `None` for both.

- The candidate treats such a command as missing its payload.
- A follower installs it as a placeholder.
- Either way the table fills, and new work is refused as
  `Backpressure`.

In the deterministic cluster, with capacity 32, 200 commands before a
leader loss leave the candidate waiting on 160 payloads for commands it
executed long ago. Bounding recovery by an execution floor, a pruned
ledger, or a durable "executed" answer is a protocol decision for
`coord-consensus`, and this change does not make it. The plan now owns
it as task-d05, a prerequisite of task-64.

**A limit of this change: a campaign that is making progress is still
abandoned.** The election timer gives a campaign until its ceiling
(16 s). A candidate still gathering payloads when that passes is
replaced by the next ballot, which starts from scratch, even if it had
most of what it needed. With the whole history to fetch at eight
payloads an answer, that is how a restarted voter campaigned for ever
in the Jepsen runs. With task-d05 a campaign fetches only the live
window, so it is short and this rarely matters. It is recorded here
because task-d05 removes it in practice, not by design.

## A request bound that bounded nothing

The task-c01 follow-up. `limits.max_request_bytes` sized the collector's
undelivered-bytes budget and fed the writer-queue capability check. It
was enforced nowhere. A request was bounded only by what the wire
carries, so lowering the setting shrank a budget and still admitted
requests up to the protocol's limit. Such a request then took a
collector slot and bytes sized for smaller ones.

The admission gate now enforces it. The measure is what the protocol
already counts against its own request limit (`LogicalRequest::cost`,
the bytes of the keys, values and range ends a request carries),
compared with the setting and nothing added. At the default setting,
which is the protocol's limit, no request that validates is refused for
its size, so nothing changes. Below it, a larger request is refused as
`AdmissionRefusal::RequestTooLarge`, after the checks that say whether
the request is well formed and before a slot is reserved or a byte
budgeted. A retry is refused the same way.

The refusal needed a code of its own. None of the five fits: it is not
malformed, not a matter of admission, and not backpressure, which the
SDK retries. So `REQUEST_TOO_LARGE` (0x0006) is appended to the frozen
codes, which are append-only. The SDK reports it as
`RetryError::RequestTooLarge`, which is not retried. The Kine backend
maps it to `InvalidArgument`, since the caller has to change the request
and cannot just retry it. The refusal, like every admission refusal of a
request that decodes, is answered under the invocation's own command
identity: the SDK and the Kine client accept an answer only under the
identity they derived. A first version compared the encoding with the
setting plus the wire's 64 KiB allowance. That made a 1 KiB setting
admit 65 KiB, and answered under an identity of the retry key alone,
which no client could match.

Admission comes before the lookup of a resolved result. So a retry of a
request that was established under a larger setting, and is retried
after the setting is lowered, is refused for its size rather than
answered with its result.

The tests are
`a_request_larger_than_the_frontend_admits_is_refused_before_it_takes_a_slot`
(1024 admitted, 1025 refused) and
`the_default_bound_refuses_nothing_the_protocol_admits` (collector), plus
`a_request_above_the_configured_bound_is_refused_and_one_below_is_served`,
which sets the bound to 1 KiB in a real daemon and asks through the SDK
as well. With the check removed, the first and the last fail.

## A pinned genesis nobody had signed

task-43, from the v1.5 review, as a follow-up branch at the top of the
stack rather than on the task-43 branch itself: every branch after
task-43 writes genesis and configuration fixtures of its own, and the
change is one to all of them at once. `coordd` read the genesis manifest as
plain JSON, and `verify_genesis` had no caller. So `init` pinned
whatever file it was handed. Task-42's "signed/pinned genesis" held for
the pin and not for the signature. The pin made the manifest immutable
after `init`, but the manifest `init` pinned was an unauthenticated
per-node file.

The manifest file is now the token the admin signed. The configuration
names the admin's public key in `genesis_admin_key`, a PEM P-256
`PUBLIC KEY`, which is required and may not be empty. The only reader
is `membership::read_manifest`: it verifies the token against that key
before anything in it is used. `init` runs it before placement, so a
manifest that does not verify pins nothing and leaves no store. Every
start runs it before the pinned digest is compared. A file with the
same content as plain JSON, or signed by another key, is refused as a
genesis quarantine.

`coord-membership` gained three pieces: `admin_key_from_pem`, which
accepts only id-ecPublicKey on prime256v1 and refuses anything else as a
key rather than failing every signature later; `sign_genesis_pem` for
provisioning tools that hold a PKCS#8 key; and `PROTOCOL_VERSION`.

The tests:

- `a_manifest_the_admin_did_not_sign_is_refused_at_init_and_at_start`
  covers four cases. `init` refuses the fixture as plain JSON and as
  signed by a stranger, and leaves nothing behind. The signed fixture
  initializes and starts. The same manifest unsigned is then refused at
  the next start. With coordd falling back to plain JSON, it fails.
- The pin test now swaps a voter in a manifest the same admin signed,
  so what refuses it is the pin and not the signature.
- A `coord-membership` test covers the PEM round trip, a wrong key, and
  a key on another curve.

## A retired command stays its key's latest

task-d06, from finding 1 of the Jepsen client (#98). The client's run
was `:valid? false`: G1a, a lost update, incompatible orders on about
twenty keys, and a PL-1 cycle, all through one follower. The pause stress
driver reproduced it without Jepsen, in ballot 0 with no election. A
follower acknowledged about thirty appends as `ok` and served reads
showing them, while the other voters read a different continuation from
the same point; its log then showed `release-record-mismatch` for one
command, past two thousand times.

**Cause.** Every command is initialized on the conservative key, and
depends on that key's latest command. That is what makes the chain total.
`CommandTable::retire` cleared the key's latest when it retired it.
`initialize` reclaims -- retiring every executed record -- exactly when
the table is full, and before it computes the dependencies. So the first
command a full leader proposed named no dependency at all.

- On the leader nothing looked wrong: everything it retired had executed
  there.
- A follower still behind the command that should have been named (a
  payload missing, its own table full, a proposal dropped) found the new
  command committed and ready, with nothing ordering it after the
  backlog, and executed it first.
- Same committed set, two execution orders: a fork right after the common
  prefix.

The review proposed a ten-line test that decides it. Before the fix, the
command initialized after a reclaim had no dependencies.

**Fix.** `retire` keeps the key's latest.
- A replica that already executed it reads the tombstone as EXECUTED.
- A lagging replica waits until it has executed it, which is the order
  every replica must keep.
- The tombstone of a command that is still some key's latest is never
  evicted by the recency bound, so the guards always answer for what the
  next proposal on that key names. There is at most one per key, and each
  goes in its turn once a newer command has taken its key.

**The same break at an election.** The review of #99 found the chain
broken a second way. A key's latest command is written by `initialize`,
which on a follower runs when a payload arrives, so a follower's latest
is the last payload to reach it, in arrival order, not the leader's
proposal order. `accept` and `adopt` never move it. A follower that wins
re-proposes the recovered order through `repropose`, which only accepts,
so its first fresh proposal named whatever payload had reached it last.
That can be a command in the middle of the recovered order. A voter
holding the tail committed but without its payload then found the fresh
command ready and executed it first: the same fork as the reclaim, at a
ballot change. `Leader::from_recovered` already computed the tail, to
chain the re-proposed set after it, and did not store it. Now it
anchors the tail as the conservative key's latest (`CommandTable::anchor`,
the third place that writes it, beside `initialize` and `restore`), so
the first fresh command of a ballot depends on it.

`restore` rebuilds the latest as the record nothing else depends on, and
picks the largest identity if there are several. The review suggested
asserting there is exactly one. That does not hold for every table a
restart can find. A follower's record starts with the dependencies of
its own arrival order and takes the leader's when it accepts, so before
every record has been accepted the two orders can give two tails, or
none. So there is no assertion there.

**Divergence stops the node.** A `release-record-mismatch` means the
leader's release of a command and this node's own execution record of it
disagree, so this node executed the committed commands in another order.
It used to be a recurring log line. Now `settle_from_records` returns it
at once, sending none of the deliveries it had settled in that pass from
the same record. The serve loop then stops right there, with
`this node stopped: release-record-mismatch(<id>) ...`, before it
re-offers, re-dials or takes another event, so no retry is answered from
that record after the mismatch is seen. A first version recorded the
mismatch and stopped at the top of the next pass, which left the rest of
the batch and one event in between (review of #99). The decision is
`coord_daemon::settle::offer`. It stops at the first mismatch and returns
the command, and returns nothing that pass had settled. `serve.rs` stops
the node on that answer. Since task-d17 the stop also says what it
compared; see "A divergence stop says what it compared".

**What the frontend trusts.** Two paths answer a caller from this node's
own execution record rather than from the leader's release, and both are
sound only if every replica executes the committed commands in one
order. This task is what makes that hold when a table reclaims.
- `settle_from_records`: when the collector holds a command's votes but
  not its release, it answers with the local response, and nothing
  cross-checks it.
- `retained_answer`: it answers a retry from the local record before
  admission.

The mismatch stop covers only the case where a release is held and
disagrees. The votes-only case has nothing to compare against.

### What the tests show

- `graph.rs` `the_command_after_a_reclaim_still_depends_on_the_last_one`:
  the review's test. A table at capacity, every record executed, one more
  initialize: its dependency is the last command, which is retired and
  answered for by its tombstone.
- `graph.rs` `a_keys_latest_tombstone_outlives_the_bound`: a quiet key's
  latest keeps its tombstone through many retirements on a busy key, and
  the next command on it passes the guard. Once superseded, it goes in
  its turn.
- `activation.rs` `a_follower_behind_a_full_leader_executes_in_the_leaders_order`:
  r2 never gets command 32's payload, and the full leader proposes 33
  after a reclaim. Without the fix, r2 executes 33 before 32. With it, r2
  waits, and once the payload arrives it executes both in the leader's
  order.
- `activation.rs` `a_new_leaders_first_command_follows_the_recovered_tail`:
  the review's election case. r2 receives C's payload before B's, while
  the leader ordered B then C. r1 holds C committed, without its payload.
  r2 wins. Without the anchor, D names B, and r1 executes B, D where r2
  executes B, C. With it, D names C, r1 waits for C's payload, and every
  voter executes B, C, D.
- `settle.rs` `a_mismatch_ends_the_turn_and_sends_nothing` and
  `a_turn_without_a_mismatch_sends_what_settled`: `offer`'s stop, and
  what it sends when nothing disagrees. `repair.rs`
  `a_record_the_release_contradicts_stops_the_turn` stages the mismatch
  through a real collector holding the leader's release. The
  contradicting record stops the turn and settles nothing, and the true
  record settles the command.
- `graph.rs`
  `a_hot_key_keeps_working_after_its_executed_predecessor_is_retired`
  pinned the old rule: after the key's latest was retired, the next
  command depended on nothing. It now requires the dependency on the
  retired latest.

### What is left

- A follower that missed a proposal never learns the command, and holds
  everything after it until a Sync. That is finding 3, now task-d07.
- Recovery carries the whole history (task-d05). Past the tombstone
  window, a lagging replica meets that limit as a stall, not as a fork.
- A replica that already forked is not repaired by this change. The
  divergence stop keeps it from answering from its record.

## Recovery bounded by what the voters executed

task-d05, from the Jepsen client's runs on #98. No run served past its
first election. Every node served about 80 transactions per 20 s until
the first fault that cost the leader or the quorum. From then on the
domain served nothing, through healing and restarts. The `ok` counts
measured how long the random fault schedule took to reach an election,
not anything about the fixes.

### The table capacity is configuration

`coordd` gave both voter configurations a command table of 64, with
nothing to change it. Recovery names the whole history, and a candidate
must hold the whole selection. So past about twice that many executed
commands, a voter cannot tell retired history from unknown commands. It
asks for payloads it executed long ago, eight to an answer, and cannot
hold them anyway. With 387 commands executed, a restarted voter's
campaign counted 330 missing payloads and never bound.

`limits.command_table_capacity` now sets it.
- The default is 1024 (1000 since task-d20, below).
- The accepted range is 32 to 1536 (1000 since task-d20). A value
  outside it is refused at start, naming the setting.
- The maximum comes from the Sync, not from memory. A report names up to
  about twice the table: its live records and its tombstones. A Sync is
  selected from a majority of reports, and it is written as one row
  (about 2 MiB) and sent as one frame (4 MiB). At 1536 a worst-case Sync
  for five voters is about 1.6 MiB. `compose.rs`
  `the_largest_table_gives_a_sync_that_fits_a_row_and_a_frame` builds
  that worst case and writes it.
- The default is near the ceiling on purpose. A worst-case Sync at 1024
  is already about two thirds of a row, and the default is what the
  fault runs exercise, so it is set as high as leaves room for a
  majority's reports to vary.
- It is a local setting, and voters of one domain may differ. No
  replicated result depends on it, so it is not one of the security
  gate's switches (design 20.5).

### Recovery is bounded by what the voters executed

The design choice among the plan's three candidates is the third: a
durable "executed" answer, plus a report that leaves out history.

**The executed answer.** `CommandTable` keeps the identity of every
command it executed and retired, however long ago. The tombstones stay a
recency window (what the replica still keeps *about* a command); the new
set only answers "did this replica execute it". `phase_of` answers
EXECUTED from it. `restore_executed` fills it from the executed-identity
rows, including rows whose dependency record is gone. It costs one
identity per executed command, and is the one thing here that still
grows with the history.

**Recovery reads that answer from `executed_v1` itself.** It used to
find executed identities only through the dependency rows, and a
checkpoint trim removes those for an executed prefix while keeping its
executed rows. A restarted voter then answered "unknown" for every
trimmed command. A record written after the trim that names one -- the
first proposal after a reclaim names the retired latest -- failed the
execution guard as `DependencyUnknown`, on every restart, since the
state is durable. That is how two voters of the #98 stress run stopped
for good. `read_protocol` now pages through `executed_v1` and returns
the identities without a dependency row as `history`, and `coordd`
restores them first. The scan is paged, and grows with the history just
as the set does, until the same floor lets `executed_v1` forget a
prefix.

**The closure stops at that answer too.** Executing a command walks its
closure, and the walk stopped only at a retired command still in the
tombstone window. A restart retires everything it executed at once --
about 2,000 commands in the `--fault leader` runs, against a capacity of
1024 -- and the window then holds the last `capacity` of them. A record
still live after the restart can reach further back than that: the
guards answered EXECUTED for the command it reached, and the walk called
it unknown. Executing that record failed as `DependencyUnknown` on every
restart, which is the `--fault leader` stop that remained after the fix
above; it needs no checkpoint. The walk now stops at any command this
replica executed.

Checked with #98's `shim-stress.py`, on #98's head with and without this
change:
- **Without it**, `--fault leader`: voter 1 stopped on every restart with
  `DependencyUnknown`, and the final read was not served (exit 2).
- **With it**:
  - `--fault leader`, three runs: exit 0 every time, no voter stopped,
    and no anomaly;
  - `--fault majority`, one run: exit 0 as well.

**History is left out of reports.** A command is *forgotten* when this
replica executed it and retired it longer ago than its last `capacity`
retirements. That window is kept apart from the tombstones: those also
keep every key's latest command for the guards, however old, so with
commands on ever new keys they grow with the keys, and a report bounded
by them would too. (The domain uses one conservative key today.) A report
leaves forgotten commands out, so it names what the voter has not
executed, and what it executed recently. A Sync, selected from a
majority of reports, is bounded the same way. A voter that has not
executed a command every majority reporter forgot is further behind than
recovery carries anyone; it catches up by the checkpoint path.

**Executed means committed.** A commit is not written as a row, so a
durable record says ACCEPT for a command long executed. Reports now say
COMMIT for every command the reporter executed, and the selection
installs it as committed wherever it goes. Before, it went out as
ACCEPT: the new leader proposed it again and waited for votes from
voters that had executed and retired it, which had no record to vote
from. A follower that receives a proposal for a command it executed and
retired now drops it rather than holding it for ever.

**A new leader proposes nothing it executed.** A selected command
installed as committed that the leader already executed has nothing left
to decide. Re-proposing it only spent the lanes: the Jepsen run's leader
re-proposed about 350 commands in one pass, and the lanes refused the
ones that mattered along with them.

**Memory follows the window.** When a voter's durable ledger outgrows
four times its table, it drops the durable records, payloads, served
payloads, proposals, votes and adoption orders of forgotten commands. A
restarted voter retires everything it executed, in execution order, and
sweeps at once: every dependency row comes back as a record, and it
used to report all of them to the first candidate that asked, which
after a kill is straight away.

**A candidate that far behind does not lead.** The selection names what
it lacks only as a dependency of the oldest command it carries, since
every reporter left that command out. Before binding, a candidate checks
every dependency of a selected entry: one that the selection does not
carry and the candidate has not committed means it is behind every
reporter's window. Bound and won, the ballot would have a leader that can
never execute again. Its execution was guarded, so this was never a
wrong result, but it was a domain without a working leader. The
candidate abandons the campaign, records `Behind`, and does not campaign
again this boot; a voter that is not behind leads instead.

**Restarts stay swept.** A restarted voter sweeps what it forgot as it
restores its execution frontier, and `coordd` then restores the payload
rows. Those used to come back in full, a payload per command ever
executed until the next sweep. Forgotten commands' payloads now stay out.

### Liveness gaps found on the way

- **A new leader served only its own proposals' payloads.** A recovered
  command it had no reason to propose again (one it executed) was never
  served, and a voter lacking it asked for ever. The leader now keeps the
  payloads it recovered as servable.
- **A Sync ahead of the promise was refused.** The Sync is published once.
  A voter whose promise for that ballot was still to come refused it, and
  was then promised to a ballot it could never synchronize to. A leader
  receiving it before its own deposing promise dropped it the same way.
  Both now keep the highest such Sync, and only from its ballot's leader,
  and install it once the promise is durable. Kept by arrival instead, a
  lower Sync arriving second replaced the higher one, which was then
  lost. This had been hidden: the new leader's re-proposals used to
  bring such a voter back as a side effect.
- **A voter with a long history could not start again.** Recovery charged
  every protocol row, payload and executed row to one `ViewBudget`, and
  `coordd` passes the schema's (10,000 rows, 16 MiB) and treats a
  recovery error as fatal. In the five-node Jepsen run the ballot-1
  leader ended every restart on `protocol rows exceed the recovery
  budget` (#98). Nothing in `coordd` trims protocol rows yet: its
  housekeeping publishes local checkpoints (task-j04), which retire
  journal prefixes, and the quorum floor that lets a trim remove the
  dependency rows of an executed prefix (task-53) is not wired in. So a
  voter holds one dependency row per command it saw, and any long run
  crosses 10,000. That budget exists for the execution path, where an
  overrun is a replicated result; recovery is not one. `read_protocol`
  now reads every row the store holds, a page at a time within the
  budget, as the executed identities already were. What it keeps is what
  the machine keeps for the life of the process anyway.

### What the tests show

- `graph.rs` `an_executed_command_is_answered_for_long_after_its_tombstone_went`:
  forty commands through a table of two. The tombstones stay bounded, and
  every command still reads as EXECUTED.
- `activation.rs`
  `an_election_after_more_history_than_the_table_holds_asks_for_nothing_executed`:
  400 commands at capacity 32, then a follower restart and a leader loss.
  - A follower's report stays at about twice the table, restarted or not.
  - The candidate wins in one campaign and asks for no payload of a
    command every voter executed.
  - The Sync names at most four times the table.
  - The new ballot serves.
  - Negative controls: without the executed answer the cluster never
    settles; without the report window a follower reports 112 commands
    where the bound is 65.
- `activation.rs` `a_sync_ahead_of_the_promise_is_installed_once_the_promise_is_made`:
  r1's promise request is held back until r2 has won and published its
  Sync. r1 then synchronizes and serves. Without the fix it stays
  unsynchronized.
- `graph.rs` `history_on_distinct_keys_is_forgotten_past_the_window`:
  forty commands, each on its own key, through a table of four. Every one
  keeps its tombstone as its key's latest, and only the last four are
  still reported. Negative control: bounded by the tombstones, all forty
  are.
- `activation.rs` `a_candidate_behind_every_reporters_window_does_not_win`:
  r2 misses 200 commands, the leader goes, and r2 campaigns first. It
  does not win and does not campaign again; r1 leads, and the next
  command executes. Negative control: without the check, r2 wins and the
  cluster never settles.
- `activation.rs` `a_leader_keeps_the_highest_sync_ahead_of_it`: Syncs of
  ballots 2 and then 1, and one of ballot 3 relayed by a voter that does
  not lead it, leave ballot 2's kept. Negative control: kept by arrival,
  the relayed one is kept.
- `graph.rs` `a_closure_stops_at_history_older_than_the_tombstones`: six
  commands executed and retired through a table of two, and a committed
  seventh that depends on the first. Its closure completes. Negative
  control: stopping only at tombstones, it fails as `DependencyUnknown`.
- `trim.rs` `a_record_that_names_a_trimmed_command_executes_after_a_restart`:
  a trim removes commands 7 and 8's dependency rows, and command 9,
  written after it, names 8. Recovery returns 7 and 8 as executed, and a
  table restored as `coordd` restores one executes 9. Negative control:
  read through the dependency rows alone, 7 and 8 are unknown.
- `trim.rs` `a_voter_with_more_protocol_rows_than_the_schema_budget_recovers`:
  11,000 dependency rows recover under the schema budget, and pages of
  seven rows read the same records. Negative control: the old read fails
  it with the Jepsen run's error. `recovery.rs`
  `recovery_reads_every_row_however_many_pages_it_takes` (was
  `recovery_charges_every_row_against_one_byte_budget`, which pinned the
  cap): 32 rows under a 1 KiB page read the same records and payloads as
  one page.
- The election test above also restores payloads the way `coordd` does,
  and a restarted follower holds no more payloads than records. Negative
  control: restoring every payload row fails it.
- The deterministic cluster's `settle` is now bounded, so a cluster that
  cannot converge fails with a message instead of hanging the test run.

### What is left

- The executed-identity set, and the `executed_v1` scan that restores
  it, grow by one identity per command. So do the protocol rows, and
  recovery's memory and time with them. A floor that lets them forget a
  prefix every voter executed needs task-53's checkpoint path wired into
  `coordd`, which it is not.
- History is swept from `applied`, so a leader that stops executing keeps
  a ledger above the sweep bound until its next execution. It is
  harmless: nothing is added to it meanwhile.
- A voter further behind than every majority reporter's window is not
  brought up by recovery, and nothing else brings it up yet. The
  checkpoint path is what should.
- Bringing a candidate that far behind up before it leads, rather than
  standing it down (above), is future work with the rest of the
  checkpoint path.
- Proposals a voter never received (task-d07).

## A proposal is sent until every voter has voted on it

task-d07, cause 2 of "no domain serves past its first election" (#98), and
the Jepsen client's finding 3. The protocol assumes a proposal reaches
every voter. The transport drops a frame by design when a lane is full
or the peer is not linked yet, and nothing sent a proposal again. A voter
that missed one held everything after it, since every later proposal
depends on it through the conservative key, and executed nothing more
until a Sync realigned it. Writes still succeeded where the leader
answered them; reads through that voter waited for ever.

Three triggers were known:
- a voter not linked yet when the proposal went out: the last voters
  started, in the Jepsen runs;
- a frame a full lane refused: a new leader re-proposed its whole
  selection in one pass, and a 64-frame control lane refused dozens;
- a re-proposal that reached a follower before its Sync, refused as
  `FencedByPromise`.

### The re-send

- **`Leader::resend_unvoted(per_voter)`** sends each voter, again, the
  durable proposals of the ballot it has not adopted. They go oldest
  first, at most `RESEND_PER_VOTER` (16) per voter per call, as the same
  proposal: the same sequence number, dependencies, paths and admission.
  The admission is now kept in `Proposal`, so a re-send is the same
  proposal even after the leader's record was retired.
- **What a voter lacks is read from its adoption acknowledgements.**
  Only those say it received a proposal. A fast acknowledgement goes
  out when the payload arrives, with no sequence number, proposal or
  not. Counted as a vote, it credited a fast-set voter with a proposal
  it never received and with every one before it. The chain is total,
  so a voter that adopted a proposal holds every earlier one, and only
  proposals after the latest it adopted are sent. One it never
  acknowledges -- a command it executed and keeps no record of -- stops
  being sent once it adopts a later one. (task-d15 narrows this: only a
  proposal the leader has committed stops being sent. See "A leader asks
  again for every vote it still needs".)
- **A duplicate proposal is re-acknowledged.** A follower that receives
  a proposal it already adopted or holds publishes to the leader, again,
  what it acknowledged for that command in this ballot. It is the same
  frames, under the context and barriers they were first published
  with. A lost acknowledgement used to be as final as a lost proposal:
  with one voter down, the command never committed.
- **Across a restart too.** What a follower published is kept for its
  boot, so a restarted one had nothing to publish again. When nothing is
  kept, a duplicate proposal of an adoption restored from the rows is
  adopted again: the same row is written, and acknowledged once it is
  durable. A proposal for a command the follower has decided --
  committed or executed, retired or not -- is answered with an adoption
  acknowledgement to the leader alone, and only when it carries the
  dependencies and admission of the follower's durable record. Decided,
  the command's dependencies are those; a command it keeps no durable
  record of any more is left alone. Nothing is written for it, and no
  frontend is sent evidence of it.
- **A new leader publishes its re-proposals in batches.**
  `from_recovered` makes every re-proposal durable, but publishes only
  the first `REPROPOSE_BATCH` (32). The re-send delivers the rest,
  oldest first, as votes come back.
- **`coordd` drives it.** A leader calls it every `RESEND_INTERVAL`
  (250 ms), from the serve loop, and wakes for it on a quiet domain,
  since the voter it re-sends to is the one not sending.
- **The numbers.** 250 ms is tuned for a release build. A debug build's
  adoption can take longer, so there a re-send often races the first
  vote; the duplicate is answered from what was kept, which costs a
  frame. `REPROPOSE_BATCH` (32) and `RESEND_PER_VOTER` (16) together
  stay under the 64-frame control lane to a voter, with room left for
  the leader's other traffic on it.

### The regression the shim test found

With the first version of this change carried on #98,
`jepsen_shim::each_operation_does_what_its_line_says` failed every time:
the first read through voter 2 stayed pending. Traced with temporary
logging:
- The domain's first proposal goes out before the followers are linked,
  and neither receives it. Before this change the collector's re-offer
  made the leader republish it to every voter until it was learned.
- The re-send sent it to voter 3 only. Voter 2 is in the fast set and had
  fast-acknowledged the command when its payload arrived, and that
  counted as having voted on it.
- Voter 3 adopted it, the leader learned the command from that, and
  republishing stopped. Voter 2 never got the proposal, held everything
  after it, and never executed the session that the read waits for.

Counting only adoption acknowledgements closes it: the whole shim test
file passed 10 of 10 runs, where it had failed on the first run before.

### What the tests show

- `activation.rs`:
  - `a_voter_linked_after_a_proposal_went_out_learns_it_from_the_resend`:
    r2 misses c1's proposal. Before the re-send, it has executed nothing;
    after it, every voter executes c1, c2.
  - `a_fast_acknowledgement_does_not_stand_for_the_proposal`: r1, in
    the fast set, receives c1's payload but not its proposal. Negative
    control: counting its fast acknowledgement as a vote, r1 never
    executes c1.
  - `a_lost_acknowledgement_is_published_again_on_a_resend`: with r1
    down, r2's acknowledgement is dropped. The command commits only once
    the re-send draws the re-acknowledgement. Negative control: without
    the re-acknowledgement it never commits.
  - `a_lost_acknowledgement_is_published_again_after_the_voter_restarts`:
    the same, with r2 restarted after executing c2 and before the re-send.
    Negative control: without the acknowledgement for an executed
    command, c2 never commits on r0.
  - `a_restored_adoption_is_acknowledged_again_on_a_resend`: the same,
    with r2 restarted before it executed c2. Negative control: without
    adopting again, c2 never commits on r0.
  - `a_proposal_refused_ahead_of_the_promise_is_sent_again`: the new
    ballot's first command reaches r1 before r1 promised. After its Sync,
    r1 lacks it until the re-send.
  - `a_new_leader_publishes_its_reproposals_in_batches_and_all_arrive`:
    69 commands to propose again, and the first pass to a follower is 32.
    All 69 arrive through the re-send. Negative control: publishing all
    at once sends 69.
- `multi_host.rs` `a_voter_started_after_the_first_write_serves_reads`:
  the decisive case, with real daemons. Voters 1 and 2 serve a write,
  voter 3 starts afterwards, and a read through voter 3 is served.
  Negative control: with the serve loop's re-send removed, the read is
  not served.

### What is left

- A voter that never votes (it is gone) is sent up to 16 proposals per
  interval, and they are dropped at its unlinked lane. It is bounded, not
  free.
- The one re-send that does not converge on its own: in a quiet domain,
  a proposal for a command the voter has no ledger record of any more
  (swept as history, or trimmed with a checkpoint's prefix) draws no
  answer from `acknowledge_decided`. It is re-sent to that voter every
  interval until the voter adopts a later proposal. That is one small
  frame per 250 ms, within the 16 per voter. (After task-d15, a proposal
  the leader has not committed is re-sent past that point too.)
- `shim-stress.py --fault leader` and `--fault majority`, and the Jepsen
  workflow, were run on #98 with this branch's code carried byte for
  byte, not on this branch itself. The stress runs pass (4 of 4, exit 0).
  The Jepsen run is `:valid? true`, but the five-node domain still stops
  serving for minutes after partitions and pauses. That is open on #98,
  and no cause has been traced to this task.

## The leader carries the decision to every voter

task-d09, the root cause of the five-node Jepsen stall that remained with
task-d05 through task-d07 carried (#98). A follower commits a command
only from the acknowledgements it receives itself: its `VoteSet` needs
the leader's proposal and a majority's adoptions, or the fast set's
evidence. Every acknowledgement is published once, to every voter, on a
lane that refuses a frame when its queue is full, and nothing publishes a
missed one to that follower again. No message carried a decision from
the leader to a follower outside an election's Sync.

With three voters that never showed: the leader's proposal and the
follower's own adoption are already a majority, which is why the
three-voter stress runs passed. With five, a follower needs two of its
peers' acknowledgements as well. In the Jepsen runs a ring partition left
two followers seeing the leader and one peer that was paused or cut off
itself:
- they adopted every command and could commit none of them;
- the chain is total (task-d06), so nothing after the first missed
  quorum could commit either;
- within a table's worth they refused every payload as backpressure;
- the leader lost both votes, and the domain served nothing to the end
  of the run, through the heal.

### The frontier

- **`Leader::committed_through`** is the highest sequence number of the
  ballot whose whole prefix is committed at the leader with its batch
  durable. Every sequence number below the next went to a proposal of
  the ballot, and one no longer in `proposals` was forgotten, which only
  happens to a command executed long ago.
- **`Leader::announce_committed`** sends it to every other voter as
  `ProtocolMessage::Committed { ballot, through }`. `Machine::
  resend_unvoted` calls it after the re-send, so `coordd` sends it every
  `RESEND_INTERVAL` (250 ms). The frame is a few bytes and carries the
  whole frontier, so a dropped one is repaired by the next; it needs no
  barrier, since the frontier counts only durable batches. It is the
  last variant, so the payload-transfer discriminants stay where
  `is_payload_transfer` expects them.
- **A follower commits what it adopted up to it.** Only a frontier from
  the leader of the follower's current ballot is taken, and it is reset
  with the ballot. Every durable adoption of that ballot at or below it
  is committed, in sequence order. `learn` alternates this with the
  acknowledgement rule until neither commits anything more.
- **Why it is sound.** The leader's commit is a decision under the
  crash-fault model. An adoption here took the dependencies of that
  leader's proposal with that sequence number, which is what its commit
  was over. Only a durable adoption counts, as only a durable adoption
  counts as this replica's vote. The frontier commits nothing the
  follower did not adopt: a command it holds initialized without the
  proposal stays where it is.
- **An adoption carries the proposal's admission.** A proposal that
  arrived before the payload was held, and adopted once a payload was
  bound, even one under other attested facts. `on_proposal` compared the
  admissions only when the payload came first. Adopted, the command
  committed from the frontier, or from the leader's proposal and two
  peers' acknowledgements, and executed under facts the quorum never
  admitted (Codex, on #103). A held proposal whose admission differs from
  the bound payload's is not adopted, and not admitted past a full
  table's capacity either.

### A follower that took other facts rebinds to the leader's

Refusing such a proposal left the voter stalled on that command, and
with the chain total, on everything after it. The conflict is routine,
not an attack:
- Every presentation of a command mints its own admission receipt. The
  receipt id mixes the collector's clock and a counter, and the
  admission digest binds the receipt id and the admission time.
- A submitter that presents again after a lost link therefore reaches
  the voters under facts the leader never saw. A voter that missed the
  first presentation takes the second, and then meets the leader's
  proposal under the first.

So a follower now fetches the leader's facts and binds them in place of
its own, while nothing has been accepted over them:
- **Held, not dropped.** A proposal under other facts than a record at
  PRE-ACCEPT is held and reported as `AdmissionConflict`, whichever
  arrived first. It is not counted in the vote set, which may have bound
  the other facts. Past PRE-ACCEPT the record's facts are the ones this
  replica acknowledged adopting, and the proposal is refused as before.
- **Asked for as missing.** The command counts as a missing payload, and
  as a due one once the leader's frontier covers it, so the paced ask
  names it.
- **Rebound.** A transferred payload under the held proposal's facts
  rebinds the record (`CommandTable::rebind`, only at PRE-ACCEPT). The
  payload and dependency rows are written again under the new facts in
  one batch, so a restart restores the record as rebound. The old
  payload is no longer served, and the new one is once durable. The vote
  set starts again from the proposal. Then the proposal is adopted, and
  the frontier commits it.
- **What is replaced** is this replica's local order, which adoption
  replaces anyway, and its fast acknowledgement under the other facts.
  No quorum counts that acknowledgement: every learning predicate needs
  the leader's proposal, and a vote set counts nothing under facts other
  than the ones it bound.

### A full table admits the command whose turn has come

The first version of the tests found a second stall behind the first.
- The frontier committed the eight commands the follower had adopted,
  and they executed.
- The payloads it then asked for arrived in no particular order, and
  the table filled again with later commands.
- None of those can be adopted before the next command in the chain,
  and that one was refused as backpressure. So were its later
  retries, for ever.

In the Jepsen runs the same happens with submissions: new commands'
payloads reach a follower that is behind and fill its table ahead of the
commands it needs. Two changes close it.
- **Admission.** A payload whose held proposal has every dependency at
  least ACCEPT here initializes past the table's capacity
  (`CommandTable::initialize_beyond_capacity`, `turn_has_come`). It is
  adopted at once, and its adoption is the vote the leader may be
  waiting for. This is the one place the table's bound is crossed on
  purpose. How far is bounded by the chain of held proposals each of
  whose dependencies is adopted before it, and the held proposals are
  bounded: at most `HELD_PROPOSAL_SLACK` (four) tables' worth. The
  commands admitted are the ones execution needs next, so committing
  and executing them is what shrinks the table again.
- **Not only once the leader has committed it.** The first version
  admitted such a command only within the leader's commit frontier.
  With a majority of followers full, that frontier never moved: the
  leader could not commit the command without their votes, and they
  would not adopt it until it had. The five-node Jepsen run on
  `7f62f17` stopped at 265 s with no fault active and three followers
  refusing proposals as backpressure in the thousands, which is this;
  `a_command_whose_turn_has_come_is_admitted_before_the_leader_commits_it`
  reproduces it deterministically.
- **The ask.** A follower's bounded payload ask names first, and in the
  leader's order, the held proposals whose payload it lacks and whose
  turn has come or which the frontier covers: half the ask, so the
  rotation through the rest still moves. Before, the one command whose
  turn had come was reached once per rotation through a missing set of
  thousands.

### A restarted follower asks for the proposals it adopted

A follower killed with adoptions in flight comes back with them at
ACCEPT, restored from the rows with no sequence number. The row names no
ballot, and every ballot numbers its proposals from zero, so nothing
durable says which of the leader's sequence numbers an adoption was, and
the frontier cannot commit it. The leader counted its acknowledgements
before the kill and never re-sends them. With the chain total, nothing
the follower adopts afterwards commits either, until the next election.
Jepsen's kill nemesis makes this routine.
- **The ask.** Each time the leader's frontier arrives, a follower that
  holds such adoptions asks the leader for their proposals:
  `ProtocolMessage::ProposalRequest { ballot, commands }`. It names at
  most `MAX_PROPOSAL_ASK` (16) and rotates through the rest, as the
  payload ask does. So it is paced by the leader's re-send timer and
  needs no timer of its own.
- **The answer.** The leader sends each durable proposal of the ballot
  that it names, byte for byte as a re-send would. A command it did not
  propose in the ballot gets no answer and waits for the next Sync, as
  before.
- **Adopted again.** The follower takes the answer as any duplicate
  proposal: an adoption with nothing kept and below COMMIT is adopted
  again (task-d07), this time with its sequence number. The frontier
  then commits it.

### What the tests show

`crates/coord-consensus/tests/frontier.rs` runs five voters, so a follower
needs its peers:
- `a_follower_that_hears_only_the_leader_executes_what_it_commits`: r3
  receives every proposal and no peer's acknowledgement. The re-send
  alone leaves it at ACCEPT on all ten commands; the frontier executes
  them.
- `two_followers_cut_from_their_peers_both_execute`: the ring partition,
  with r3 and r4.
- `a_follower_whose_table_filled_while_it_could_not_learn_catches_up`:
  a table of eight, 32 commands, backpressure on r3; it executes all 32
  in the leader's order.
- `a_follower_asks_first_for_what_the_leader_committed_in_its_order`:
  r3 holds 32 proposals without their payloads; its first ask leads with
  the one whose turn has come.
- `a_command_whose_turn_has_come_is_admitted_before_the_leader_commits_it`:
  three of four followers' tables of eight fill with later commands
  before the one they all depend on, which reaches only the leader and
  r1. Every voter executes all nine.
- `the_frontier_commits_nothing_the_follower_did_not_adopt`: r3 receives
  payloads and no proposals; the frontier reaches it and nothing moves
  past PRE-ACCEPT, until the proposals do.
- `a_follower_restarted_with_adoptions_in_flight_executes_what_the_leader_commits`:
  r3 adopts six commands and commits none. It is killed and restarted
  under the same leader, and three more follow; it executes all nine.
- `a_follower_that_took_a_command_under_other_facts_after_its_proposal_rebinds`:
  the proposal reaches r3 before r3's own submission, which carries
  another admission receipt. r3 reports the conflict, rebinds to the
  leader's facts and executes the command and three more under them.
  The durable row names the leader's facts, and a restart restores its
  payload.
- `a_follower_that_took_a_command_under_other_facts_before_its_proposal_rebinds`:
  the same with r3's submission first.
- `a_frontier_from_another_voter_is_ignored`, and
  `the_leaders_frontier_stops_at_the_first_command_it_has_not_committed`
  (three of five voters down: the frontier stays, then moves once they
  are back).

Negative controls, each run and failing:
- with a follower that ignores the frontier, six of the first seven
  fail; the leader's own frontier test is the one that passes;
- without the proposal ask, the restart test executes nothing on r3;
- without the admission check at adoption, r3 executes the conflicting
  facts in both rebind tests;
- without the rebind, r3 executes nothing in either;
- without admission past capacity, the full-table test executes the
  first eight and stops;
- with admission past capacity only within the frontier, no voter
  executes anything in the three-full-followers test;
- without the ordered ask, the ask test leads with other commands.

### What is left

- **Restored adoptions from an earlier ballot.** An adoption the
  current leader never proposed gets no answer to the ask, and waits for
  the next Sync. The ask keeps naming it, within its bound.
- **Rate.** Repair is still task-d07's 16 proposals per voter per 250 ms,
  each re-sent with a doubling gap of up to four calls since task-d33,
  and payloads 8 per ask from the leader alone. task-d10 makes both
  flow-controlled.
- **A voter behind the leader's retention** has no path back without a
  checkpoint: task-d08.
- **Acceptance on Jepsen.** The five-node Jepsen run is task-d09's
  acceptance and has not run with this change; it needs #98 to carry it.

## A promise is not a leader

task-d10's first commit, from the five-node Jepsen run on #98. After all
five voters were killed, the one furthest behind campaigned for ballots 2
to 6 and was promised each one. Its machine then found itself behind
every reporter and stood down without a Sync (task-d05), so it never led.
The two voters that promised it followed those ballots and did not
campaign. The domain served nothing from then on.

`coordd` counted a voter as led when the ballot it promised named another
voter it held a link to (task-d01). A candidate collects its promises
before it knows whether it can bind a selection, so a promise is not yet a
leader, and one whose candidate stood down held every voter that promised
it for as long as the link held.
- **The rule.** A voter has a leader when it leads, or when the leader
  its promised ballot names is linked and that ballot has synchronized
  here -- the ballot it votes in, the one whose Sync it adopted, is the one
  it promised -- or has had the ceiling (16 s) to do so, counted from when
  this voter first saw the promise (`Election::led`).
- **Why the ceiling and not the patience.** The first version gave a
  promise only the patience (1 s). A Sync is not a round trip behind the
  promise: the candidate collects a report from a majority, paged, and
  binds its selection durably first, which under load takes longer. Voters
  then campaigned over live candidates, and in five `--fault random` runs
  the ballots duelled to between 10 and 46, against 2 to 8 without the
  rule. The ceiling is what a candidate already gives its own campaign
  before replacing it (`observe`'s `finishing`), so a promise now gets the
  same.
- **The candidate's side** is unchanged: its own campaign is its
  `campaigning` flag, and a stood-down candidate does not campaign again
  (task-d05).

### What the tests show

`bins/coordd/src/election.rs`:
- `a_promise_that_never_synchronizes_is_a_leader_only_for_the_ceiling`:
  the rule's cases. A promise of ballot 3 while still voting in ballot 2
  is a leader until the ceiling and not after; a new promise starts its
  own allowance; the link still matters.
- `a_voter_whose_promise_does_not_synchronize_campaigns_after_the_ceiling`:
  stepped through the schedule, a voter held by a promise that never
  synchronizes campaigns only after the ceiling, and one whose Sync comes
  just inside it never does.

### What is left

- The five-node Jepsen run is the acceptance, and has not run with this.
- The rest of task-d10: flow-controlled catch-up and a campaign that is
  making progress kept past its ceiling.

## A Sync leaves no acceptance of an earlier ballot

task-d11, from the three-voter stress runs on #98. With #100, #103 and
#104 carried, the one unserved final read left was a domain whose every
campaign failed as `IncompatibleAccepted`: two reports held one command at
ACCEPT under the same synchronized ballot with different dependencies.
The same stall ended a run on the build before any of those changes.

A ballot's leader proposes a command once, so one of the two acceptances
was not that ballot's. A voter installs a Sync's entries and nothing
else (`Follower::activate`), and its report labels every record with the
ballot it last synchronized. So:
1. A voter adopts x under ballot 0 and is restarted; its table holds x at
   ACCEPT from its rows.
2. Ballot 1 is selected without its report and re-proposes x, and the new
   leader and another voter adopt x under the order ballot 1 gives it.
3. The voter installs ballot 1's Sync, which does not carry x as an entry.
   x stays at ACCEPT with ballot 0's dependencies.
4. Its report for ballot 2 says x was accepted under ballot 1. Beside the
   other voter's report, `select` raises `IncompatibleAccepted` on every
   campaign. Without it, `select` installs ballot 0's dependencies as
   ballot 1's decision.

- **The fix.** At the first installation of a Sync (`on_sync`, not the
  idempotent re-activation after a restart), every record at ACCEPT that
  the decision does not carry as an entry is demoted to PRE-ACCEPT. The
  demoted rows go into the batch of the synchronized-ballot row and the
  promise, and the ledger stages each of them under that barrier, so a
  restart cannot bring an acceptance back beside the new marker. The
  table follows once the batch is durable (`CommandTable::demote`).
- **Kept:** the payload and the dependencies, which at PRE-ACCEPT decide
  nothing and which adoption under the new ballot replaces. A record the
  voter has committed is a decision and stays.
- **Not kept: the path.** A report carries PRE-ACCEPT entries into the
  next selection's fast-path analysis (`possible_fast_decisions`), under
  the synchronized ballot's label. With that ballot's leader absent and
  the demoted voter its only fast-set reporter, the path x had under
  ballot 0 would read as evidence that ballot 1 decided x fast, and the
  selection would promote ballot 0's dependencies (Codex, #105). A
  demoted record's path is `demoted_path()`, a single-part digest that no
  initialization computes, and the analysis counts no record with it. A
  fast set's member that did not pre-accept a command in the ballot rules
  out a fast decision of it there, so the analysis loses nothing it
  needed.
- **Not an acceptance of the new ballot.** A duplicate Sync that arrives
  while the first one's marker is becoming durable activates the new
  ballot early, and a proposal of that ballot can be adopted before the
  marker is durable. That adoption takes the command out of the pending
  demotions, since its own row follows the marker's batch; otherwise the
  table would drop to PRE-ACCEPT under a durable ACCEPT row (Codex, #105).
- **Why only at the first installation.** An acceptance written after the
  Sync is the new ballot's own. After a restart the marker's batch has
  already demoted what it had to, and demoting again would take back a
  vote that counted.
- **A candidate** installs its own Sync through the same `on_sync` once
  its selection is durable, so a winning leader's table is demoted the
  same way.
- **Not the other way.** Committing such a record because a selected
  entry depends on it would be wrong: an omission says a majority
  executed the command, not under which dependencies, and a voter that
  missed a whole ballot can hold an acceptance of a command the next
  ballot re-proposed and decided differently. That voter is behind every
  window, which is task-d08's.

### What the tests show

`activation.rs` `a_sync_leaves_no_acceptance_of_an_earlier_ballot`:
r1 adopts x after a under ballot 0 and is restarted, then installs a
ballot-1 Sync that re-proposes x. Its report for ballot 2 has x at
PRE-ACCEPT under ballot 1, and a selection over it and a ballot-1
acceptance of x with other dependencies completes with those. The same
holds after another restart. Ballot 1 is r0's, so r1 is in its fast set,
and a selection by r2 over r1's report and a report of ballot 0 does not
select x as a fast decision of ballot 1. Negative controls: without the
demotion, the report says ballot 0's acceptance is ballot 1's, and the
selection fails as `IncompatibleAccepted`; with the demotion keeping the
path, or with the analysis counting `demoted_path()`, the second
selection takes x with ballot 0's dependencies.

`a_sync_demotes_no_acceptance_of_its_own_ballot`: r1's marker batch is
held back while a proposal of ballot 1 and a duplicate Sync arrive; r1
adopts x under ballot 1, then the marker and the adoption become durable
in that order, and x stays at ACCEPT with ballot 1's dependencies.
Negative control: without the adoption leaving the pending demotions, the
marker demotes it.

### What is left

- A winning leader whose own acceptance of a command was demoted
  re-proposes it with `demoted_path()` as its path, so no fast
  acknowledgement matches it and the command is learned on the slow
  path. Before, it carried the leader's path from the
  earlier ballot, which no follower's acknowledgement in the new ballot
  was computed against either.
- The stress runs with this carried are the acceptance.

## A new leader chains after what it executed

task-d12, from a three-voter stress run's `release-record-mismatch` and a
five-node Jepsen run's lost appends on #98. Both were one fork, made by a
new leader.

task-d06 made a new leader anchor the conservative key at the recovered
order's tail before it proposes anything new. `Leader::from_recovered`
then chained `decision.reproposed` after the entries, in identity order,
and moved the anchor to every command it knew, whether or not it proposed
it. `phase_of` answers `Executed` for a command in history with no record,
and `select` puts every row of a report behind the source ballot in
`reproposed`. So a selection over a behind reporter's rows anchored the key
at the largest identity among old commands the leader had executed and
retired, and the first fresh proposal depended on that command alone.
Every voter holds the same dependencies for it, and a voter that ran it
beside the commands after the old anchor had no edge to order them by.

- **The stress run.** The stopped node executed a ballot-3 proposal whose
  only dependency had executed at position 12; it ran it at position 1179
  and the other two at 2149, and 161 digests differed after that. The
  same run's ballot 8 forked on the same old command.
- **The Jepsen run.** Two ballot-1 leaders left two voters about a
  thousand rows behind the ballot the next leader recovered from. That
  leader's fresh proposals forked, and a behind voter executed them before
  its backlog, against a key that was still empty there. The appends are
  guarded, so its guard held and it answered `ok`; on the main line the
  same commands ran against a key with a hundred elements, the guard
  failed and they had no effect.
- **Two more hazards in the same loop.** A command the leader had at
  Commit or beyond was re-proposed chained after the anchor rather than
  with its decided dependencies. With no entries, the anchor started
  empty and the first re-proposal depended on nothing.

### The fix

- A re-proposed command the new leader has at Commit or beyond is neither
  chained nor re-proposed: it was decided in an earlier ballot, with the
  dependencies it has here. Re-proposing decided commands with their
  decided dependencies would let a behind voter adopt them again, but a
  proposal of a decided command is a new mechanism; catch-up is
  task-d08's.
- The chain starts at the recovered order's last command the leader has
  not executed. Else it starts at the last command the leader committed
  and has not executed yet (`CommandTable::committed_tail`, the committed
  record no other committed record depends on): execution follows the
  dependencies, so that command comes after everything the leader
  executed, and every other voter may have executed it already. Else at
  the last command it executed (`CommandTable::last_executed`, kept by
  `execute` and `restore_executed`).
- On a restart, that last command is the last one replayed. coordd
  replays history, then the executed commands with rows. Both were read
  back in identity order; `read_history` now sorts by each row's execution
  position, as the executed rows already were, so what comes back last is
  what executed last.
- **The collector compares a late release with its answer.** A collector
  that answered from this node's record, with the votes counted and the
  release not yet in, took the release when it came as settled without
  looking at it. That is why the Jepsen run's forked voter answered seven
  times and never stopped. The collector now keeps the result digest with
  each answer, and a release for a command it already answered must agree
  with the response and the digest. A difference is `AnsweredOtherwise`,
  and coordd stops on it as it does on `release-record-mismatch`. That
  does not prevent the first wrong answer; it stops the node from going
  on.

**Liveness.** A voter that holds a decided command the Sync omits is at
PRE-ACCEPT after task-d11 and learns the decision only by catch-up
(task-d08). Before task-d11 it sat at ACCEPT with no commit coming, so
nothing regresses.

### What the tests show

`activation.rs`:
- `a_fresh_proposal_follows_the_tail_not_an_executed_reproposal`: six
  executed commands on one key, and a selection with no entries that
  re-proposes the second. The new leader's first fresh proposal depends on
  the sixth, and the second is not proposed again.
- `a_reproposal_with_no_entry_to_follow_follows_the_executed_tail`: an
  undecided command only the new leader holds is re-proposed after the
  executed tail, not with no dependencies.
- `a_new_leader_chains_after_what_it_committed_and_has_not_executed`:
  r2 commits three commands and executes none of them while the others
  execute all six. As the new leader, with nothing re-proposed and with
  one of the three re-proposed, its fresh proposal follows the sixth.
- `a_restarted_candidate_with_no_entries_chains_after_what_it_executed`:
  the candidate is restarted from its executed commands alone, with no
  rows to rebuild the tail from, wins and chains after its tail.
- `reproposals_follow_the_recovered_order_not_identity_order` (task-d06)
  had re-proposed a command the new leader had executed, which is this
  bug. It now holds the entries unexecuted and the re-proposed command
  undecided, and still checks the recovered order.

`trim.rs` `a_trimmed_history_comes_back_in_the_order_it_executed`: the
trimmed prefix's positions are rewritten so identity order is the reverse
of position order, and the history reads back by position; a table
restored from it names the last executed command.

`repair.rs` `a_late_release_that_contradicts_the_answer_is_refused`: the
release is lost, the collector settles from the votes and the record,
and the release arrives afterwards. It settles when the record agreed,
and is refused as `AnsweredOtherwise` when the record had another
response, or the same response under another digest.

Negative controls: without the Commit skip, the first test fails; with
the chain starting only at the entries' tail, the second; with the
chain skipping the committed tail, the committed-not-executed test (at
`076d218` its case with nothing re-proposed passed, and an anchor at the
last executed command alone breaks it); with
`restore_executed` not keeping the last command, the restart test; with
the history in identity order, the trim test; with
`check_release` as it was, the response fork is accepted, and without the
digest comparison, the digest fork is.

### From review

- **Every committed tail.** A live table commits only after a command's
  dependencies, but a restarted one takes each record's phase from its
  row: a command installed from a Sync comes back at COMMIT, while one
  committed from votes left its row at ACCEPT. Two committed records then
  look last, and nothing says which is. `committed_tails` returns them
  all and `anchor_all` makes the next command on the key depend on every
  one of them, once (Codex, #106).
- **The whole execution.** A late release is compared with the execution
  the answer came from: digest, position and revision besides the
  response. Two executions at different positions can answer with the
  same bytes, and an answer over the deliverable bound is the same
  `RESULT_TOO_LARGE` whatever it replaced (Codex, #106).
- **Nothing after the contradiction.** Once a late release contradicts
  an answer, `Domain::answer` sends nothing until the pass ends in the
  stop: not the rest of the voter's batch, the parked frames or what the
  records settle in the same turn (Codex, #106).

### A commit below the source ballot is a decision

The case the chain rule leaves: a new leader that holds a decided command
only at ACCEPT, having missed the commit, while every reporter that holds
the decision is behind the source ballot. The source rule sent all of
those reporters' rows to `reproposed`, so the leader re-proposed the
command after its tail and decided it a second time; a voter adopting
that order then reported it beside a commit under one label, which is
the `IncompatibleAccepted` the stress runs showed.

`select` now takes an entry at COMMIT from any report, executed-as-
committed ones included, into the selection with its dependencies and
paths; PRE-ACCEPT and ACCEPT below the source are still re-proposed. A
commit is a quorum's acceptance of one dependency set, final whatever
ballot reached it, and the source rule chooses among acceptances. The
agreement check applies as to any entry, so a below-source commit
meeting an at-source acceptance under other dependencies is
`IncompatibleAccepted`: the alarm it should be, where the old rule
called it stale and kept the acceptance. An at-source copy's sequence
number and paths outrank a below-source one's, since those are a
ballot's own.

- The new leader re-proposes such an entry with the decided dependencies
  where it has not executed it, which is the existing entry path.
- A behind voter installing the Sync commits those commands without a
  vote, a partial heal of the task-d11 liveness note.
- The Sync grows by the behind reporters' commits, bounded by the reports
  it already reads.
- The model's `legitimate-phase-differences` scenario had a lower
  ballot's COMMIT of c2 under other dependencies as stale state; it now
  holds only stale acceptances (c3 at ACCEPT where the source
  pre-accepted it, the highest-phase-wins counterexample), and a fourth
  frozen scenario, `below-source-commit-disagrees`, records the alarm.

`activation.rs` `a_commit_below_the_source_ballot_is_selected_with_its_dependencies`:
r1 executed x after a; r2 adopted both and, restarted before executing
them, holds them at ACCEPT; the source report holds neither. x is
selected at COMMIT with `[a]` and r2, winning, proposes it with `[a]`.
Against the old rule x is not selected.
`a_below_source_commit_against_an_acceptance_of_other_dependencies_is_incompatible`:
the alarm. Against the old rule the selection succeeds.

### A refusal is an execution

A local random-kill stress run with this PR's first three commits carried
(d12-11) stopped n1 on `release-record-mismatch`. The store dumps give the
cause:

- A command refused at execution (an admission mismatch, a retry conflict,
  a window refusal) took its position and wrote no `executed_v1` row; only
  a bound outcome wrote one. Every voter's executed rows have gaps between
  positions 691 and 708, n3's again between 2629 and 2651 and n1's at 1338
  and 1347.
- After a restart the table held those commands at COMMIT from their
  dependency rows, not executed. The voter executed them a second time, at
  new positions, and every position after them moved on that voter only.
- n3, restarted and then elected, had one of them (`f7b90790`, with no
  executed row on any voter) as the last recovered entry it had not
  executed, so its chain started there alone. It re-proposed `3e056e8a`
  after it; n1, which had not run the commands executed since, executed
  `3e056e8a` at 1339, where n3 executed it at 2643. n1's collector then held
  a release for `0d2091fa` that contradicted its record, and stopped.

Two changes:

- **A refusal writes its executed row**, with its position and result
  digest and no revision, and still nothing under the retry key, so the
  binding it refused stands. `Applier::apply_refusal` and the admission
  refusal in `apply_bound` go through `materialize::apply_refused_plan`,
  which adds that row to the refusal's batch. Checkpoint trims and exports
  already read `executed_v1` as "this command executed", and now see the
  refusals as well.
- **The chain starts after every candidate tail**: the recovered order's
  last command the leader has not executed, the committed tails and the
  last command executed. Each is the tail when the table is right, and a
  dependency on one already behind the tail orders nothing wrongly; any
  one alone has now been wrong.

`coord-storage/tests/apply.rs` `a_refused_command_is_recorded_as_executed`:
two refusals, a window refusal and an admission mismatch, each leave an
executed row with the outcome's position and digest and no retry record,
and `read_protocol` gives the history back with them in execution order.
Without `apply_refused_plan` the row is missing.
`activation.rs` `a_command_that_comes_back_unexecuted_does_not_restart_the_chain`:
r2 restarts with every executed identity but one, the selection carries
that one at COMMIT, and r2's first fresh proposal still depends on the
command it executed last. With the chain starting at the last unexecuted
entry alone, it depends on the stale command only.

### No acceptance after the promise

With both changes above carried, random-kill runs still stopped a voter
on `release-record-mismatch` (d12c-1, -7, -9) or failed a campaign as
`IncompatibleAccepted` (d12c-11), and the reviewer's replay (`--faults
2,1`: voter 2 restarted, then the ballot-0 leader killed) stopped voter 3
in 4 of 6 runs. Every one of the four dumps has the same shape:

- The old leader proposed P and then X, which depends on P, and was
  killed. A voter restarted far behind won the next ballot with its own
  report and the third voter's.
- The Sync's entries end exactly at P's position (794, 1415, 780, 1432),
  and X is in neither its entries nor its re-proposals.
- The third voter executed X right after P anyway, and the new leader
  chained its first command after P as well: a fork at P + 1.

The third voter had held X's proposal at the promise, its payload or P's
acceptance not there yet, so its report was taken without X. During the
campaign `advance_pending` adopted X once it became ready: it checked the
seal's fence and not the promise. This replica's own acceptance and the
old leader's proposal then made a quorum here, and it committed and
executed X. A command no majority accepted before the promise was
executed, and no selection could see it.

`advance_pending` adopts nothing while the replica may not vote, and
activation drops what is held, as it did. A payload that arrives after
the promise (fetched for a held proposal or a selection) is recorded and
not acknowledged; admission was fenced already. The outbox already
dropped the stale-ballot acknowledgement, so what that second gate stops
is the replica's own vote counting towards the old ballot here.

`follower.rs` `a_proposal_held_across_a_higher_promise_is_not_accepted_after_it`:
c1 accepted, c2's proposal held for its payload, a promise to ballot 1,
then c2's payload. c2 stays below ACCEPT and nothing acknowledges it.
Without the adoption gate c2 reaches COMMIT. The payload gate alone is not
separated by this test: with the adoption gate in place, c2's own fast
vote did not complete a fast quorum here.

### A report nobody can supply

The five-node Jepsen runs stalled for good in 3 of 8 runs since this was
carried (1 of 3 with the promise fence): every campaign, up to ballot 25,
was refused by the candidate's own machine as `Campaign(HalfInitialized)`,
naming a far-behind voter (one had last recovered at `executed=762`
against 2360 on the others). `select` fails that way when a report holds
a command at ACCEPT or beyond and no report has its payload.

Local stress run d12-15 (three voters) had the same loop, and its stores
show the shape. n3, at 401 executed against 3092 on n1 and n2, held
`028f7aae` as an entry of ballot 3's Sync with no record and no payload.
n1 and n2 had executed it at position 1185 and still held it, but a
report leaves out what its replica executed long ago (task-d05), so
neither report named it. n2 could reach only n3, and n3's own report
held the command, so every campaign from ballot 4 to 16 failed naming n3.
On the Jepsen runs a voter that retired the command may also have lost
its payload; the stores there were not reachable.

Two things let the campaign through now:

- `select_with` takes the commands the candidate can supply itself: a
  command it holds a payload for or executed (`phase_of` answers) is not
  a dead end. It is selected, and `commit_executed` commits it before
  binding when the candidate executed it. This is d12-15's n2.
- `Campaign::try_select` sets a report aside while a majority of reports
  remains without it. Any majority of promises is a sound basis for the
  selection: it is the set the candidate would have had if that report
  had arrived later, so no judgement about the reporter is needed, and
  nothing is decided twice. The candidate's own report is never set
  aside, since its own state is what it goes on to lead from.

Both are safe because no acceptance is ever voted without its payload.
`activate` puts a Sync entry whose payload is missing in `sync_pending`,
`advance_sync` installs it only once the payload is known,
`advance_pending` adopts a proposal only with its payload, and there is
no Sync acknowledgement message at all. So an acceptance that no
reporter has a payload for was either never decided, or was decided by
voters that have since executed it and left it out of their reports; by
quorum intersection, leaving it out of the selection loses nothing.

With neither, the campaign waits for the voters that have not reported
and fails only once every voter has. A behind voter still cannot execute
past a command whose payload it never gets; the domain serves around it,
and catch-up (task-d08, task-d10) is what brings it back.

`activation.rs`:

- `a_campaign_supplies_what_its_candidate_executed`, d12-15's shape:
  three voters, the candidate and the behind voter only. Nothing supplied,
  the campaign waits; with the candidate supplying the command, it is
  selected with the reported dependencies and committed.
- `a_campaign_selects_without_a_reporter_holding_a_payload_nobody_has`:
  five voters, one reporting a payload-less acceptance nobody else holds.
  With three reports the campaign waits instead of failing, with four it
  selects without that report and without the command, and a candidate
  whose own report holds it waits and then fails once all five reported.
  Without the change, the first step fails as `HalfInitialized`.

### What is left

- No reporter holding the decision at all, every voter that had it having
  retired it, while the candidate holds the command undecided. That
  candidate is behind by definition; task-d10's rule catches it (a report
  carries its executed position, and a candidate more than a window
  behind the source reporters steps aside). Recorded there, not built.
- A voter set aside for an acceptance nobody can supply cannot execute
  past it. The domain serves around it; catch-up (task-d08, task-d10)
  brings it back.
- A restarted voter's peer dials are refused by the peer's handshake
  (`aborted by peer: ... error 120: peer doesn't support any known
  protocol`, TLS `no_application_protocol`), on both lanes. It appears
  after restarts in all 52 local stress runs; the re-dial usually gets
  through later. In d12-15 it did not: n2's dials to n1 failed after each
  of its restarts, to the end of the run, which is why d12-15 needed the
  candidate to supply the command rather than a report being set aside.
  A link-layer defect, recorded for task-d03 to root-cause with those
  logs.
- A node stopped on a divergence serves again from its store after a
  restart. task-d13 keeps it stopped until an operator clears it; a
  diverged node is rebuilt by replacement through membership, not by
  catch-up (task-d08).
- The random-kill stress runs and the five-node Jepsen run with this
  carried are the acceptance.

## A candidate a table behind is refused

Local run rep-d-4 (#106's replay), the reviewer's run 2 on `82e222b` and
the five-node Jepsen `n2` share one shape: a voter restarts far behind,
its election timer fires first, it wins, and it cannot serve. In rep-d-4,
n2 restarted at `executed=339` while n1 was at 679, led ballot 1, and
executed 64 more commands in the rest of the run while its followers
reached 1427. A leader asks nobody for payloads (`request_payloads` is
follower to leader), and what it lacked had been executed and retired by
the voters that could have sent it. It was stuck, not slow.

The replica cannot tell this from its own state: its rows say ACCEPT for
commands that were committed in memory, so a restarted table understates
what is decided. The voters it asks can tell.

### The rule

- `NewLeader` carries the candidate's executed position.
- A voter whose own executed position is more than its table capacity
  past the candidate's refuses to promise
  (`BallotState::refuses_behind`, after every other check a promise
  makes) and replies `PromiseRefused` naming its own position. A leader
  applies the same rule.
- The candidate abandons its campaign on the first refusal, unless its
  selection is already being bound, and does not campaign again until
  it has executed as far as the refuser (`FollowerRejection::
  CampaignRefused`, then `BehindVoters` while it is still short).
- A voter that refused never promised, so for it the ballot is
  leaderless and it campaigns after its patience. Nobody waits out the
  campaign ceiling, and nothing is withdrawn.
- The refused ballot is remembered (`BallotState::outranked`). The
  refuser's next campaign goes above it (`Voter::campaign`), and it
  promises no other candidate's ballot at or below it
  (`check_candidate`, as `NotHigher`). The refused candidate promised
  itself that ballot and hears nothing below it, and following the next
  leader is how it catches up; a lower ballot another voter campaigned
  for without seeing the refusal must not win (from review).
- Only a configured voter's refusal is honoured: an observer or learner
  on the peer plane has no promise to withhold (from review).
- A leader that refuses a higher ballot as behind steps down and
  campaigns above it at once (`Voter::follow_machine`, `Node::step_down`,
  then `Voter::campaign`). A restarted voter's timer can fire before it
  hears the leader, and rgb-2 and rgb-6 on #98 were that: refused by
  everyone, it would sit promised above the live ballot, deaf, until an
  election came along. The cost is an election per refused campaign
  against a live leader, bounded because the refused voter does not
  campaign again until it has caught up. Watch for election churn in the
  runs (from review).
- The window is `limits.command_table_capacity`, per voter. It is set
  alike across a domain so that voters judge alike; nothing enforces it,
  and a voter with a larger table only refuses later.

The most advanced live voter is refused by nobody, so someone can always
lead. A candidate whose `NewLeader` reaches only voters as far behind as
itself still leads; that is catch-up's case.

### What the tests show

- `activation.rs`
  `a_candidate_a_table_behind_is_refused_and_follows_the_voter_that_refused`:
  a table of 32; r2 stops at 40 while the others go on to 80; r0 dies and
  r2 campaigns first. r1 refuses with `CandidateBehind { candidate: 40,
  own: 80 }`, has not promised, and records the ballot as outranked. r2
  gets `CampaignRefused { by: r1, executed: 80 }`, then `BehindVoters`
  when asked to campaign again. r1 leads above the refused ballot, r2
  promises it and follows, and with r0 back the domain serves. With the
  refusal switched off the test fails: the cluster does not settle.
- `a_refused_replica_campaigns_again_once_it_executed_as_far_as_the_refuser`:
  an injected refusal at a position five commands ahead, which r2
  reaches by following; it campaigns again, and leads, once it has.
- `a_candidate_behind_every_reporters_window_does_not_win` (task-d05) now
  sees `CampaignRefused` from r1 rather than its own `Behind`: the
  refusal comes before the selection. The candidate-side check stays as
  the backstop for a gap the refusal does not see.
- `ballot.rs` `a_ballot_refused_as_behind_fences_the_ballots_below_it`:
  after refusing ballot 5 as behind, another voter's ballot 1 is refused
  as `NotHigher` naming 5, and ballot 6 is promised. Without the floor,
  ballot 1 is promised.
- The second `activation.rs` test also sends the refusal from a replica
  that is not a voter, naming `ExecutionPosition::MAX`; the campaign
  goes on. Without the voter check it is abandoned.
- `voter.rs`
  `a_live_leader_that_refuses_a_behind_candidate_leads_again_above_it`:
  three voters, the leader and one follower at 100 and the third at the
  bootstrap position, which campaigns first. The leader refuses it,
  steps down, campaigns above the refused ballot and leads again; both
  followers promise that ballot. Without the step-down the leader stays
  at ballot 0, below the refused ballot 1, and the refused voter stays
  deaf.
- `voter.rs`
  `a_voter_that_refused_a_behind_candidate_campaigns_above_its_ballot`:
  the refusal goes out naming the voter's position, no promise does, and
  its next campaign is above the refused ballot. Without the floor it
  campaigns at ballot 1, below the refused 5.

### What is left

- A voter more than a table behind still cannot catch up by payload:
  what it lacks was retired past every peer's table. A checkpoint brings
  it up (task-d08). Until then it follows and votes, but executes
  nothing past the gap.
- When only followers receive the behind voter's `NewLeader` (the
  leader is partitioned from it), they refuse and fence, and nobody
  campaigns above the refused ballot: the voter stays deaf, promised
  above the live leader's ballot, until the next election. It does not
  disrupt the domain; it is one voter short until then.
- A cleaner design, for later and not now, removes the whole problem: a
  candidate promises itself only once the first promise from another
  voter arrives, so a campaign refused by everyone leaves no promise
  behind, and nothing needs fencing or leading above.
- `outranked` and the candidate's refusal position are not durable. A
  restarted refuser can campaign at or below the refused ballot, which
  the refused candidate does not promise; the other voters still can. A
  restarted candidate campaigns again and is refused again.

## A decision names its admission facts

A new leader can hold a command under a presentation other than the
one its voters accepted: it took a second presentation after its
restart, and each presentation mints its own admission receipt. Neither
a report entry nor a Sync entry carried facts, so the leader re-proposed
the selected entry under its own. The one live follower held the command at ACCEPT
under the old leader's facts, answered `AdmissionConflict` and never
voted, since task-d09's rebind covers PRE-ACCEPT only. With the third
voter out, the entry never reached a majority, and everything chained
after it waited until the table filled and the leader refused as
`Backpressure`. With the third voter back the entry commits, but the
follower holding the other facts stays at ACCEPT on the command for
good.

This was first taken for the cause of the stress runs raf-2 and repaf-4,
where a leader republished its lease command until the end. It is not:
their stores hold every command under one digest on every voter. Those
runs are a leader that never learned a proposal whose acknowledgement it
lost, a separate stall.

The same gap let a Sync COMMIT entry make a new leader execute a command,
without a vote, under facts no quorum accepted. For a session-establishing
command that writes another receipt identity into replicated state
(`ConsumeAdmission` in `coord-state`'s planner).

### The rule

- A vote set counts one admission digest, so a decision has one. The
  selection names it: `ReportEntry` and `SyncEntry` carry the digest the
  reporter's record holds, and a Sync entry whose payload has not arrived
  reports the digest its Sync named.
- Copies at ACCEPT or beyond of one command under different digests are
  `IncompatibleAdmission` in the selection: a second decision, never a
  merge. It is checked before the payload check, so a copy without its
  payload cannot be set aside as half-initialized and leave the other
  copy to be bound. An acceptance below the source ballot decides nothing and is
  re-proposed as before, whatever its facts.
- The named digest comes from the copies the selection takes: an
  acceptance at the source ballot or a commit at any. A reporter's
  payload counts as available only under it, and a command counts as
  supplied to a candidate only when it holds the payload under it, or
  executed the command. Otherwise the payload
  is fetched like a missing one and the candidate's record is rebound
  before binding, so its re-proposals carry the selected facts. A
  candidate that committed or executed a selected command under other
  facts stops its campaign as `IncompatibleAdmission`.
- A voter installing an entry whose digest differs from its record
  rebinds at PRE-ACCEPT and ACCEPT, fetching the payload under the named
  facts first, and holds a re-proposal under those facts until it has.
  A payload under other facts than a selection names is not taken.
- At COMMIT or beyond, a different digest is two decisions of one
  command. The voter does not install the entry, reports
  `IncompatibleAdmission`, and stops voting and executing; a candidate
  that finds one in its own selection stops the same way. `coordd` then
  stops the process, as on `release-record-mismatch`, saying
  `incompatible-admission` and the command.
- A command executed and retired has no record; it is compared against
  its payload row where one is kept, by the candidate and by a voter
  installing a Sync. With none it has nothing to compare. After this
  change a voter can only have executed a command under other facts than
  its decision through the path it removes, so `ExecutedRecordV1` is
  unchanged.
- The report pages and the Sync carry the digest on the wire; the bound
  Sync row carries it at schema version 3. A row of version 1 or 2 is
  refused as corrupt, not read as a selection without facts, so stores
  are started fresh.

### What the tests show

In `crates/coord-consensus/tests/activation.rs`:

- `a_new_leader_re_proposes_under_the_facts_its_reporters_accepted`: r0
  proposes X under one presentation's facts and nobody hears it; r1
  takes a second presentation. With r2 out, r1 campaigns, fetches X under
  r0's facts, rebinds and re-proposes under them. Both voters execute X
  and a later Y, and r0 refuses nothing as `AdmissionConflict`. Before,
  X and Y stayed at ACCEPT on both.
- `every_voter_executes_a_recovered_command_under_one_set_of_facts`: the
  same with every voter up. All three execute X under r0's facts; before,
  r0 stayed at ACCEPT on X for good.
- `a_command_decided_under_one_set_of_facts_executes_under_them_everywhere`:
  X is decided and executed by r0 and r1; r2 holds a second presentation,
  leads after r0 goes down, and executes X under the decided facts.
  Before, it executed X under its own.
- `copies_of_one_command_under_two_sets_of_facts_are_incompatible`: a
  COMMIT under A beside an ACCEPT under B is `IncompatibleAdmission`; an
  ACCEPT under A below the source beside the source's ACCEPT under B
  selects B.
- `a_voter_accepting_under_other_facts_rebinds_to_the_selected_ones`: a
  voter at ACCEPT under one presentation installs a later Sync naming the
  other, asks for the payload under the named facts, rebinds and
  installs.
- `a_voter_handed_other_facts_for_a_command_it_committed_stops`: a voter
  that executed X under A and is handed a Sync naming B for it reports
  `IncompatibleAdmission` and does not execute the committed command
  waiting after it.
- `a_voter_handed_other_facts_for_a_command_it_retired_stops`: the same
  for a command executed and retired, compared against its payload row.
- `a_proposal_ahead_of_the_selected_payload_does_not_leave_the_sync_waiting`:
  the new leader's re-proposal under the selected facts arrives before
  their payload; the payload rebinds the record for both, and the Sync
  entry installs at once with its own evidence.
- `a_sync_row_without_admission_facts_is_refused`: rows of versions 1 and
  2 are refused; the current row round-trips with its facts.
- The incompatibility test also covers a copy without its payload.

Each has a negative control. With the selection naming no facts, the
first four fail. With the alarm and the stop switched off, the
incompatibility test and the stop test fail. With the rebind at
PRE-ACCEPT only, the ACCEPT rebind test fails. With the conflict found
only in the merge, the case without a payload is `HalfInitialized`; with
the retired command skipped, the voter executes on; and without resuming
the Sync after a proposal's rebind, the entry stays uninstalled.

### What is left

- The stop on a committed mismatch is not durable. A restarted voter
  does not stop again, since a resumed Sync re-queues only entries below
  COMMIT; that half is task-d13's durable marker, as for the other
  stops.
- A Sync entry that names no facts (no reporter held a payload, and the
  candidate supplies it by having executed it) is installed under
  whatever facts a voter holds, as before.

## A leader asks again for every vote it still needs

task-d15. The stress runs raf-2, repaf-4 and rep108-3 ended with a
leader republishing its lease command until its table filled, while its
followers went on committing and executing its proposals: in rep108-3,
`n2` executed its ballot's seqnums 0 to 52 and nothing after, and `n1`
and `n3` executed all 1077, through position 1432.

### Why the leader never learned seqnum 53

- `Leader::resend_unvoted` (task-d07) sends a voter the durable
  proposals it has not adopted, and the voter answers each again
  (`reacknowledge`, or `acknowledge_decided` for a command it committed
  or executed). So a lost adoption acknowledgement is asked for again.
- But it sent only proposals after the latest one whose adoption from
  that voter the leader had counted. The premise, that a voter that
  adopted a proposal holds every earlier one, is true of the voter. It
  says nothing about which of its acknowledgements reached the leader.
- One acknowledgement for 53 lost and one for 54 counted, and 53 was
  never sent to that voter again. `n1`'s frames to `n2` were refused as
  `QueueFull` and `n2` could not reach `n1`, so `n3` was the only vote
  there was. The leader never learned 53, and everything chained after
  it waited at ACCEPT, the lease command included.
- The followers did not stall: with three voters, a follower's own
  adoption and the leader's proposal are a slow quorum, so each commits
  the leader's proposals on its own.

What lost the one acknowledgement does not matter here: the re-send
exists so that one lost frame is harmless.

### The rule

- A proposal the leader holds below COMMIT is sent until the voter's
  adoption of it arrives, however far past it that voter's counted
  adoptions reach.
- The skip stays for a proposal the leader has committed. That is the
  case it was written for: a voter that executed and retired the command
  may keep no record to answer from, and the leader no longer needs its
  vote.
- The budget is unchanged: at most `RESEND_PER_VOTER` (16) per voter per
  call, oldest first.

### Evidence

- `a_lost_acknowledgement_behind_a_counted_one_is_asked_for_again`: with
  r1 down, r2's acknowledgement of c2 is lost and its acknowledgement of
  c3, on the same key, is counted. r0 executes both within four re-send
  rounds. With task-d07's rule, r0 executes only c1 while r2 executes
  all three.
- `a_committed_proposal_behind_a_counted_acknowledgement_is_not_sent_again`:
  with every voter up, r0 commits c2 on r1's vote, r2's acknowledgement
  of c2 is lost and its acknowledgement of c3 counted. No proposal goes
  from r0 to r2 in four re-send rounds. Without the skip, c2 is sent.

### What is left

- A voter that swept a command's record (more than four tables of
  history later) before its acknowledgement got through cannot answer,
  and with no other vote the leader cannot learn the command. Closing it
  would have a follower answer from its executed row, which needs its
  own argument about which ballot's order it executed under.
- An uncommitted proposal that stays unanswerable takes one slot of the
  voter's 16 per round for as long as it does. The chain bounds that to
  the table the leader cannot move past anyway.

## A dial says why each address failed

task-d16. Every failed peer dial in the Jepsen and stress runs was
logged as TLS alert 120, in all 52 runs. That alert is by design, and
it hid the error that mattered.

### Why alert 120 was all a dial said

- A node has two listeners, one per plane, and each offers only its own
  plane's application protocol. The catalog lists both of a node's
  addresses without saying which is which, so a dial tries each in turn
  and the other plane's listener refuses it: TLS alert 120,
  `no_application_protocol`.
- `dial` in `serve.rs` kept only the last address's error. When the
  address that serves the dial's plane was listed first and failed, the
  other listener's refusal came last, and that was what was logged.
- So why the peer address failed was discarded. That is the likely
  reason `n2`'s dials to `n1` never recovered in d12-15, and why `n2`
  held 1336 frames as `NotConnected` in rep108-3; the logs never showed
  either.

### The rule

- The transport reports the other plane's refusal as its own error,
  `TransportError::WrongPlane`, read from the alert the listener closes
  the handshake with, not as a failure to connect.
- A dial that reaches no address keeps every address's error, in the
  order tried (`Unreached`).
- What is logged is the error of each address that could have served the
  dial. A `WrongPlane` refusal is left out, so it is not counted as a
  failure, in the log or in anything that counts its lines. A voter whose
  every address serves the other plane is said to be that.
- Which addresses are tried, and in what order, is unchanged, and so is
  the re-dial schedule.

### Evidence

- `a_dial_to_the_other_planes_listener_is_told_it_is_the_wrong_plane`
  (`coord-transport`): a voter dialling a peer's api listener gets
  `WrongPlane`.
- `a_failed_dial_names_the_peer_addresss_error_not_the_api_listeners_refusal`
  (`coordd`): a voter listed with a closed peer address and its api
  address, in either order, is said to have failed on the peer address,
  and the api address is not named. A voter listed with its api address
  alone is said to serve the other plane.
- Negative controls: without the transport reading the alert, both tests
  fail; with the `WrongPlane` refusal kept in what is said, the `coordd`
  test fails on the api address being named.

### What is left

- The replay that produced rep108-3 has to be run with this carried to
  see what the restarted voters' dials really fail on. The fix for that,
  if any, is its own task.

## A divergence stop says what it compared

task-d17. A five-node Jepsen run stopped n4 on `release-record-mismatch`
right after it followed a new ballot, and the run kept only
`coordd.log`: the teardown removed the stores. The stop said the
command's first four bytes and that n4 "executed the domain's commands
in another order than the leader", which is what the sentence always
said, whatever the comparison had found. Nothing more could be read from
it, and the harness replays did not reproduce it.

### What was compared

- Two checks stop a node on a mismatch: a release the collector holds
  against this node's own record of the command (task-d06,
  `settle_from_record`), and a release that arrives after the collector
  answered against the answer it gave (task-d12, `check_release`).
- Both now return a `Mismatch`: which check, the full command identity,
  the release's side and this node's side, and which of the compared
  fields differ. A side (`Said`) is the position, revision, result digest
  and response length, and for a release the sender, epoch, ballot and
  `speculative` flag. This node's side is its record, or the answer it
  gave; an answer given from an earlier release carries that release's
  origin, so the collector keeps the sender of each release it holds and
  retains each answer's `Said` in place of the old `Executed`.
- The compared fields are the position, revision, result digest and
  response bytes, as before. The sender, epoch, ballot and flag are
  shown, not compared. The revision is part of the answer a caller is
  handed, so on the late-release check a forked revision is a forked
  response too.
- `SettleError::Mismatch` and `EvidenceError::AnsweredOtherwise` carry it
  boxed, and `Settled::Diverged` carries it out of the settle turn.

### What the stop prints

- The first line keeps its prefix, `this node stopped:
  release-record-mismatch(<8 hex>): `, so anything searching logs for it
  still finds it. "In another order than the leader" is said only when
  the positions differ; otherwise the line says the two disagree at the
  same position.
- Then: which check, the full command, both sides, which fields differ,
  this node's ballot, leader and `executed_through` at the stop (unknown
  when no voter runs in the process), and this node's own `executed_v1`
  rows within eight positions of either side's position, as `position
  revision digest command`.
- The rows are read once, at the stop. `executed_v1` is keyed by command,
  so the whole table is scanned, paged
  (`coord_storage::protocol::executed_near`). A store that cannot be
  read shows no rows and the stop still says what it compared.

### Evidence

- `a_record_the_release_contradicts_stops_the_turn` (`coord-daemon`): a
  record with forked bytes stops the turn with the held-release check,
  the record's side with no origin, the release's side from the leader
  under the counted ballot, `differs` naming the response alone, and the
  command among the rows the stop would print, all within eight
  positions.
- `a_late_release_that_contradicts_the_answer_is_refused`
  (`coord-daemon`): each fork (response, result digest, position,
  revision) is refused with the late-release check, both sides, and
  exactly the fields that fork changed; the revision fork also changes
  the response.
- `a_mismatch_ends_the_turn_and_sends_nothing` (`coord-daemon`): the
  mismatch comes out of the settle turn whole.
- `a_position_only_mismatch_says_another_order_and_names_the_position`,
  `a_digest_only_mismatch_does_not_say_another_order` and
  `a_divergence_stop_keeps_its_prefix` (`coordd`): the wording, the
  sides, the state and the rows as printed, and the prefix on both
  checks.
- Negative control: with "in another order" said whatever differs, the
  digest-only test fails.

### What is left

- n4's stop in that run is still unexplained. The next runs keep the
  stores, and a stop there now says what it compared.

## A voter behind by more than a table catches up from a peer's history

task-d08, as decided on #98. The Jepsen runs cut `n2` and `n4` off for
100 s under load; both came back holding tables of commands they could
never commit, and refused new work as `Backpressure` to the end of the
run. The leader re-sends only what its table still holds, so a voter
behind by more than a table is sent nothing it can use.

### Why not the checkpoint

- The plan's catch-up installed a peer's checkpoint. A checkpoint
  installs into an empty store only (`install_shared` refuses one with
  protocol rows), and `attach_with_baseline` replays the journal on top
  of the baseline it names, so a live voter's generation cannot be
  swapped under it.
- Nothing trims `payload_v1`, `executed_v1` or the dependency rows: the
  reference trim never touches them, so every peer still holds every
  command a lagging voter lacks. What `n2` and `n4` lacked was a way to
  ask for them.

### The rule

- A follower that holds work it does not execute, and whose
  `executed_through` has not moved for a second, asks a peer
  (`ProtocolMessage::CatchUpRequest`, bulk lane) for what it executed
  after that frontier: the leader first, then, after two unanswered
  asks, the other voters in turn (`coord_daemon::catch_up::Pacer`). One
  page outstanding; the machine asks again at once when a full page is
  executed, so the pacer is the floor for an ask nobody answered. The
  pacer registers its next look as a serve-loop deadline, so an idle
  follower with held work, which has no election deadline, still wakes
  to ask and to ask again. A voter also asks after it starts,
  whatever it holds: a restart forgets the page, and a command whose
  donor kept no row leaves none here either until it executes, so a
  voter restarted behind can hold nothing that would prompt an ask. It
  goes on asking until a page arrives or every voter has been asked
  (the leader twice, then each of the others): a donor with nothing past
  its frontier answers nothing, as a lost ask or page does, and with a
  leader that has nothing for it to adopt the probe is its only ask
  (#98, Codex on the carry). A
  page taken whole that stops short of the donor's `through` (the
  command bound or the byte bound) is followed at once.
- The donor answers only a voter of its configuration, only at a ballot
  it is synchronized at (it leads it, or follows it with its Sync
  installed), only while it has not itself stopped, and only up to its
  own `executed_through`. A page is at most 125 commands and 1 MiB beyond
  its first, each read from the donor's durable rows: the payload row,
  the epoch's dependency row if it keeps one, and the executed row
  (`coord_storage::protocol::catch_up_entry`). The page stops at the
  first command whose rows it cannot read: never a page with a hole.
- The donor's position order is read once, from the whole of
  `executed_v1`, the first time a peer asks, and then kept current from
  the donor's own executions (`ExecutedOrder::note`); no page rescans the
  table.
- The requester drops a page from another ballot or a non-voter
  (`CatchUpDropped`), and ignores one that does not start at its own
  frontier or arrives while a page is in hand. It keeps the page's
  contiguous prefix whose payloads rehash to their identities and whose
  dependency rows name that payload's admission.
- Each command is installed as a decided commit under task-d14's rules:
  executed here already is a divergence; a record at COMMIT or beyond
  under other facts is `IncompatibleAdmission` and halts; below COMMIT
  under other facts it is rebound. A missing record is created past the
  table's capacity. The donor's dependencies replace whatever this voter
  recorded, unless it had committed the command itself, and must all be
  executed here already. The payload and dependency rows are written in
  one batch, and the command executes only once that batch is durable.
  A batch that fails (a fence at a higher promise refuses it) puts the
  entry back at the head of the page and installs it again; a page
  answered at a ballot the voter has since left is dropped instead.
- Where the donor keeps no dependency row, the command is installed with
  no dependencies, this voter's own row is deleted in that batch, and the
  command goes to history once executed: nothing is reported committed
  with other than the decided dependencies.
- While a pulled command waits, `next_executable` offers it alone: it is
  the command at this voter's next position. Once executed it is retired
  from the table at once, decided or not: it came in past the table's
  capacity, and installation does not reclaim, so a voter far behind
  would otherwise hold its whole missed history in the table.
- After execution the voter compares position, revision and result
  digest with the donor's executed row. A difference is
  `CatchUpDivergence`: the machine executes nothing more, and `coordd`
  stops as on any divergence, through `describe_divergence` with a third
  check, `MismatchCheck::CatchUpAgainstDonor`. The first line keeps its
  prefix; the donor's execution is the release side. Where this voter
  had executed the command earlier, its side is its own `executed_v1`
  row.
- A restart forgets the page. The voter asks again from its durable
  frontier; a pulled command whose commit was durable executes as any
  committed command does, without the comparison, and the executed row
  keeps anything from executing twice.

### Where held and abandoned records go

- A record whose command the domain decided drains through catch-up: a
  submission this voter initialized and could never learn, a proposal it
  held without its dependencies, or an acceptance a Sync demoted is
  installed over, executed and retired. The tests below show the table
  empty of unexecuted records afterwards, and no more `Backpressure`.
- A record whose command the domain never decided does not. That is a
  submission that reached only this voter, or proposals a leader made
  that no quorum saw, such as `n2`'s ballot-1 proposals when its
  collector could reach no other voter. It leaves the table only when
  the command is decided: the collector's re-offer (task-64) while the
  caller is still waiting, a caller's retry, or a later selection that
  carries it. Until then it counts toward the table's capacity, and the
  voter asks for catch-up once a second and is answered with nothing.
- Evicting such a record needs its own argument. A Sync that did not
  carry it shows the command undecided before that ballot, but the
  table's rule is that nothing unresolved is evicted, and the key index
  names the record as the next command's local dependency. It is left
  to its own task rather than folded in here.

### Evidence

- `coord-consensus` `tests/catch_up.rs`, five voters and a table of
  eight, r4 cut off for five tables' worth and brought back under load:
  - `a_voter_past_a_full_table_catches_up_and_its_table_drains`, four
    seeds: r4's table is full (it refused for `Backpressure`), it
    executes the leader's history in the leader's order, holds nothing
    unexecuted afterwards, and takes two tables' worth of new work
    without `Backpressure`.
  - `nothing_caught_up_is_reported_committed_with_other_than_the_decided_deps`:
    every dependency row r4 holds at COMMIT or beyond names the leader's
    dependencies, and the leader holds a row for it.
  - `a_page_from_another_ballot_or_a_stranger_is_dropped`: both are
    refused as `CatchUpDropped` and execute nothing; the same page from
    a voter at the ballot is taken.
  - `a_pulled_command_executed_otherwise_stops_the_voter`: another
    result digest on the second pulled command stops r4 with both sides,
    and nothing more executes.
  - `a_restart_in_the_middle_of_a_page_resumes_without_executing_twice`:
    three of a page executed, a restart, and catch-up from the durable
    frontier; no command executes twice and the history is the leader's.
  - `a_command_the_donor_keeps_no_row_of_goes_to_history`: executed at
    the donor's position, no record and no dependency row left.
  - `a_failed_installation_is_installed_again`: two failed installation
    batches, and r4 still catches up; with the entry left waiting on the
    failed batch it wedges and the test fails.
  - `a_page_short_of_the_donors_frontier_is_followed_at_once`: a page
    of three, with no pacer, and r4 still catches up.
  - Negative controls: with pages refused on arrival, the first six
    fail; with only a 64-command page followed at once, the short-page
    test fails; with executed pulled commands left in the table, the
    drain test finds 60 records in a table of 8.
- `coord-daemon` `tests/catch_up.rs`,
  `a_follower_cut_off_for_thirty_seconds_serves_within_ten_of_the_heal`:
  three voters over model-engine stores, a table of eight, r2 cut off
  for 30 simulated seconds at 20 operations a second (600 commands
  behind), then healed under the same load. Within 10 s it has executed
  as far as the leader and holds nothing unexecuted; it takes new work
  without `Backpressure`; and its `executed_v1` rows are the leader's,
  row for row. Negative control: with the pacer's ask dropped, r2 is at
  61 of 861 after 10 s and the test fails.
- `coord-daemon` `catch_up::tests`: the position order, the pacer, and
  the deadline it registers (`the_pacer_says_when_it_next_has_to_look`).
- `a_catch_up_mismatch_names_the_catch_up_check` and
  `a_divergence_stop_keeps_its_prefix` (`coordd`): the third check's
  wording, and the prefix on all three.

### What is left

- Once quorum-certified forgetting (task-52, task-53) is wired, a voter
  behind that floor cannot pull below it; the forgetting task decides
  how it comes back.
- The donor's first read of its order is O(history), in time and in
  memory (32 bytes a command). A durable position index would remove it,
  and is out of scope.
- A donor that executed in another order than the domain is not caught
  here: the requester trusts one peer's order at one ballot, as it
  trusts that ballot's Sync. The donor's own divergence stops are what
  catch it.
- A pulled command whose decided dependencies name a command this voter
  executed and has since forgotten (more than a table's retirements ago,
  and no key's latest) is refused as `CatchUpNotInstalled`, and catch-up
  stops there.
- Records whose commands were never decided, above.
- The two-voter 100 s partition and the 30 s follower partition are to
  be run on `coordd` and in Jepsen with this carried; the job's
  `coord-jepsen-executed --last` is #98's.

## A Sync never lowers a durable promise

task-d18, from the checklist review (items D1 and D4). A voter that had
promised P1 durably accepted a `NewLeader` for P3 and queued the promise
row `{P3}`. P1's delayed Sync then passed `Follower::on_sync`: its ballot
equalled the durable promise, and unlike `may_vote` it never looked at a
promise in flight. `BallotState::mark_synced` built `{promised: P1,
synced: P1}` and queued it after the P3 row. The journal applies rows in
order, so the durable promise ended at P1 after the voter had published
`Promise(P3)`, and a crash brought it back willing to vote in P1. This
happens at any cluster size.

### The rule

- A Sync of the promised ballot that arrives while a higher promise is in
  flight is held in `Follower::sync_behind_promise`, as a Sync ahead of
  the promise is held in `early_sync`. After every storage event it is
  dropped (`SyncSuperseded`) once a higher promise is durable, and
  installed once no higher promise is in flight, which means every higher
  promise's row failed. On `coordd` that last branch is effectively dead:
  after a higher promise's row fails, the store fence stays at that
  promise, so the released Sync's batch is refused and surfaces as
  `SyncNotDurable`. It is kept for a store without that fence.
- A duplicate Sync of the ballot already synchronized and active
  converges without change before the hold, so it is not held behind a
  promise and reported superseded later (from review).
- Every write of the promise row carries the highest promise already
  queued for disk (`BallotState::highest_queued`). A promise from
  `on_new_leader` carries a ballot above it by construction. A Sync's row
  carries the bound itself, so it can never fall below a promise in
  flight, even if a later change lets one through. The seal writes its
  own row, not the promise row.
- Nothing changes in the commit rule, the Sync's selection or any row
  format.
- The promise row written from `on_new_leader` and the in-memory
  `synced` rest on the ordered-journal contract: rows land in the order
  they were queued, and a batch fails only when the store fence refuses
  it. On `coordd` the fence is the only source of a failed batch, so a
  Sync batch cannot fail while a later promise row lands. A store where
  batches fail independently is task-d29's failure model, and carrying a
  durable `synced` instead would move `synced` backwards on the common
  path.
- The held Sync is not persisted. A crash while it is held loses it, as
  the path before this change lost the Sync row queued behind the P3 row;
  the recovered promise is then P1 with nothing sent for P3 (`Promise` is
  `SendWhenDurable`). The leader's re-ask sends the Sync again (see
  What is left), and task-d10's ceiling bounds the wait.

### Evidence

- `a_sync_behind_a_promise_in_flight_does_not_lower_the_durable_promise`
  (`coord-consensus`, `activation`): the checklist review's probe. At
  `d4bd28c` the durable row reads `promised: (1, 2)` after `Promise(3,
  0)` was published. It passes now.
- `a_duplicate_sync_of_the_active_ballot_is_not_held_behind_a_promise`
  (`activation`): a Sync of the active ballot repeated while a higher
  promise is in flight writes nothing and is not reported superseded.
  With the duplicate check back after the hold it fails, naming the
  `SyncSuperseded` rejection.
- `no_order_of_two_promises_and_a_sync_lowers_the_durable_promise`
  (`activation`): a model of every order of `NewLeader` for P1 and P3,
  P1's Sync, and each queued row completing durably or failing, in
  journal order (92 complete orders). After every step, the durable
  promise is at least every ballot a `Promise` was published for. P1's
  Sync is never installed behind P3's live promise. Some orders install
  it after P3's row failed, and some drop it after P3's row landed.
- Negative control: with the change to `src` reverted, both tests fail.

### What is left

- The protocol oracle of task-d30 checks the same property on the real
  machines under a simulated network.
- A voter that promised a ballot but never received its Sync is sent
  it again by task-d33's findings (#130, `b975923`), above this change
  in the stack. Such a voter has not voted, so it is not in the
  leader's `joined`, and each re-send tick sends it `NewLeader`. It
  answers with `promise_again`, which repeats the promise when
  `bound() == promised() == ballot` and `synced != ballot`. The leader
  answers the repeated promise with the Sync it leads from
  (`on_late_promise`). The tests are
  `a_late_voter_whose_sync_was_lost_is_sent_it_again` and
  `a_campaign_time_voter_whose_sync_was_lost_is_sent_it_again`
  (`activation`). A Sync whose marker batch failed is installed again
  through task-d24's `sync_unwritten` (#122). So the deferral needs no
  task of its own; an earlier version of this note said such a voter is
  not re-Synced, which read the `joined` loop backwards (from review).

## Only adoptions count toward the slow majority

task-d19, from the checklist review (items P5, P6 and S6).
`VoteSet::learned` and `learned_slow` used to count a fast-set member's
fast acknowledgement toward the slow majority when its dependencies
equalled the leader's, as the prototype's `acceptFastAndSlowAck` does.
Recovery keeps a PRE-ACCEPT only through the possible-fast rule, which
needs every reporting fast-set member to hold the command with the same
path.

Take five voters with fast set {r0, r1, r2}:
1. x is learned from r0's proposal, r1's fast acknowledgement and r3's
   adoption.
2. r2 recovers from r1, r2 and r4. The one member of the deciding quorum
   among them is r1, at PRE-ACCEPT.
3. r2 re-proposes x with new dependencies, although the collector may
   already have released its result.

With three voters the fast set is a majority, and the possible-fast rule
covers the case.

### The rule

- Only adoption acknowledgements count toward the slow majority. The fast
  predicate is unchanged.
- A slow decision is now `slow_size` durable ACCEPT copies at its ballot,
  the leader's own among them once its acceptance row is durable (see
  "The leader's own adoption" below). Any majority of reports holds one
  of them, and selection keeps ACCEPT at the source.
- Recovery could not be made to keep the pre-accept instead. At five
  voters, {r1, r2, r4} can hold two fast-set pre-accepts of one command
  with different dependencies, and no leader or ACCEPT copy to choose
  between them.
- Every learner uses `VoteSet`, so the change reaches all of them: the
  leader's, the followers' `commit_learned` and the collector's release.
- The cost is latency only. Every non-leader already adopts and sends its
  adoption acknowledgement, and `adopted_by` and the re-send already
  counted adoptions only.
- The mapping row is now `[EXT: stricter]`. The paper's recovery appendix
  was not consulted. The rule stands without it because it counts a
  subset of the evidence the source counts.

### Evidence

- `a_slow_decision_counting_a_fast_ack_survives_recovery`
  (`coord-consensus`, `model`): the review's probe. Its first assertion
  was that x is learned, which at `d4bd28c` it was, and the selection
  then re-proposed x. It now asserts that r1's fast acknowledgement
  learns nothing. Once r1 adopts, x is learned, and recovery from r1, r2
  and r4 selects x with `[y]`.
- `every_learned_decision_is_selected_by_every_recovering_majority`
  (`model`): at three and five voters, it covers every combination of
  what each non-leader did with x:
  - nothing;
  - pre-accepted with the leader's dependencies or others;
  - adopted, after a fast acknowledgement of either kind or none.

  For each combination whose vote set learns x, it tries every majority
  of reports and every new leader among them, and `select` keeps x with
  the learned dependencies. With the old rule it fails at five voters on
  exactly the review's case, `[Pre(true), None, Adopted(None), None]`
  recovered from {r1, r2, r4}.
- `a_fast_acknowledgement_is_not_counted_as_an_adoption`
  (`coord-collector`, `composition`): the leader's release, its reply,
  r1's fast acknowledgement with the leader's dependencies over another
  path, and r3's adoption are held as `AwaitingVotes`. r1's adoption and
  then the leader's own release it. It fails with the old rule.

### The five-node stop, read again

`release-record-mismatch(c96f0e70)` (`docs/operations/jepsen.md`, run
36382738086) stopped `n4` while it followed ballot 2, led by `n5` after
`n1`, the leader of ballot 1, was killed. That is the shape this fix
removes:
1. A command decided in ballot 1 by counting a fast acknowledgement is
   committed and executed by `n4` under the leader's dependencies.
2. Ballot 2 recovers from a majority without `n1` and re-proposes it
   with others.
3. `n5`'s release then contradicts `n4`'s record.

The run kept no stores, so the command's order on each voter cannot be
read, and the stop is not shown to have had this cause. The conclusion
recorded: consistent with this bug, and not reproducible from what was
kept. Five-node Jepsen results stay provisional until this change is
carried to #98. A recurrence with this change carried would be a
different cause, and the stores are now kept.

### The leader's own adoption

The first version of this change still counted the leader for its
proposal. Codex's review of #116 found that wrong as well:
- The leader's proposal row is PRE-ACCEPT. It writes its ACCEPT row in a
  separate batch, once the dependency guard passes.
- The followers' adoptions can make a majority with the proposal while
  that batch is still in flight. A crash that loses it restarts the
  leader at PRE-ACCEPT.
- At three voters, the leader and the voter that did not adopt then form
  a majority with no ACCEPT copy. At five, so do the leader and two
  non-adopters. Recovery re-proposes the command with other dependencies
  after its result may have been released.

The fix is vicaya's option 1 (#116):
- The leader acknowledges its own order like any voter. `Leader::adopt_own`
  publishes a `SlowAck` to the voters and the frontend.
- The acknowledgement requires the batch carrying the leader's ACCEPT row
  and every batch submitted before it. That batch is the acceptance batch
  for a fresh proposal, and the proposal batch for a re-proposal, which
  writes its ACCEPT row there.
- It is kept for re-offer beside the leader's reply. The leader counts it
  in its own vote set when the batch is durable.
- If an earlier batch it waited on fails, the outbox drops the
  publication. It is then published again over what is still in flight.
- `resend_unvoted` and `serve_proposals` send it again with the proposal,
  once the leader has counted it. A voter that missed the first send
  otherwise lacks the leader's copy.
- `VoteSet` accepts the leader's `SlowAck`, so `VoteError::LeaderSlowAck`
  is gone, and `learned_slow` counts `slow_size` adoptions with no +1 for
  the proposal. Every learner uses `VoteSet`: the leader, the followers
  and the collector.

The cost:
- A slow decision now waits for the leader's acceptance row to become
  durable, or for one more follower adoption.
- A single voter learns slowly only through its own acknowledgement, so
  its commit now waits for its acceptance row. It used to commit on the
  proposal row.

Evidence:
- `every_learned_decision_is_selected_by_every_recovering_majority` also
  varies the leader's state: its acceptance durable, reported at ACCEPT
  with its adoption counted, or not, reported at PRE-ACCEPT with its
  proposal only.
  - Restoring the old count (non-leader adoptions + 1) fails it at three
    voters on `leader_adopted=false, [Adopted(None), None]` recovered from
    {r0, r2}. Restricted to five voters, it fails on
    `[Adopted(None), Adopted(None), None, None]` from {r0, r3, r4}.
  - A fast decision whose leader holds only its proposal row needs the
    source leader counted among the fast-set members to be recovered. #116
    skips it, and #118 (item 1) adds that rule and checks it here too:
    with #118, the model passes with the skip removed.
- `the_leaders_reply_is_not_its_adoption_at_five_voters`
  (`coord-collector`, `composition`): the leader's release and reply plus
  two adoptions stay `AwaitingVotes`, and the leader's `SlowAck` or a
  third adoption releases.
- The leader, follower and activation tests deliver the leader's
  acknowledgement where they relied on the proposal. The golden
  `leader_normal.json` gains the two acknowledgements released when the
  acceptance rows become durable.
- Still to measure: the d30 simulator rows (#119) with this change
  merged, and the slow-path latency on the stress driver at three voters
  with the next carry.

## A recovery cycle is an invariant violation

task-d21, from the checklist review. When the entries a new leader
re-proposes depended on each other in a cycle, the ordering loop in
`Leader::from_recovered` stopped without an error and left the rest
unproposed, so the ballot waited on commands no one would propose. Every
later campaign sees the same reports, so a named error that failed the
campaign would only have made the stall loud. The question was whether
such a cycle can be reached.

### The argument

A Sync's entries come from three sources (`recovery::select`):
- **(A) At-source acceptances:** ACCEPT or COMMIT copies from reports at
  the source ballot S.
- **(C) Below-source commits (task-d12):** COMMIT copies from reports
  below S.
- **(F) Possible-fast candidates:** PRE-ACCEPT copies that every
  reporting fast-set member holds with one path. They are added only
  when the source leader is not among the reporters, and only for
  commands not already an entry.

Edges run from a command to each of its dependencies that is itself an
entry. The argument rests on four facts:
1. **Guards at every reporter.** `guard_accept` admits ACCEPT only when
   every dependency is at least ACCEPT locally. `guard_commit` admits
   COMMIT only when every dependency is committed. A report is one
   replica's table at one cut, so a reporter holding c at ACCEPT holds
   each of c's dependencies at ACCEPT or above, and a reporter holding c
   at COMMIT holds each at COMMIT or above.
2. **One order per ballot.** Every ACCEPT copy at S carries dependencies
   that S's leader proposed:
   - an adoption copies the leader's proposal;
   - an entry installed from S's own Sync carries the selected
     dependencies, which S's leader re-proposes unchanged;
   - an acceptance left from an earlier ballot and not carried by the
     Sync is demoted at installation (task-d11).

   S's leader proposes Sync entries in `entry_order`, the re-proposed
   commands as a chain after the recovered tails, and fresh commands
   after those. So every edge among its proposals points from a later
   proposal to an earlier one, provided S's own Sync was acyclic. The
   base case, the genesis ballot, has no Sync. That gives induction on
   ballots.
3. **Agreement of earlier decisions.** A command committed in an earlier
   ballot has one dependency set wherever it is committed. This is the
   safety property itself, taken as the induction hypothesis.
4. **One local order per replica.** A PRE-ACCEPT's dependencies are the
   commands before it in that replica's log.

The cases:
- **No edge leaves the COMMIT entries for a non-COMMIT one.** By fact 1,
  a COMMIT copy's dependencies are committed at the same reporter, so
  they are COMMIT entries or not entries at all.
- **No cycle among COMMIT entries.** By fact 3, each command's
  dependencies are the same wherever it is committed. By fact 1, at one
  reporter a dependency is committed before its dependent, so a cycle
  would need a command committed before itself.
- **No edge from an at-source ACCEPT entry to a possible-fast
  candidate.** By fact 1, an ACCEPT copy's dependencies are at ACCEPT
  or above at the same reporter, so they are entries of kind (A) or
  (C), never candidates.
- **No cycle among (A) entries.** By fact 2, all their dependencies come
  from one leader's order.
- **No cycle among candidates.** All candidates are held by every
  reporting fast-set member, and there is at least one such member. By
  fact 4, that member's log orders them all.

So a cycle would have to cross between kinds, and every crossing is ruled
out above: edges go from candidates to (A) or (C), from (A) to (A) or
(C), and from (C) only to (C). The graph is acyclic.

Fact 2 needs one more thing, which the code gives: one dependency set
per command per ballot. The slow-path re-send reuses the proposal's
dependencies, and a reporter's ACCEPT copy comes from adoption or from
Sync installation under `guard_accept`, both carrying the leader's
dependencies. The soft spot is fact 3: the (C) cases assume that
committed dependencies agree, which is the safety property itself. So
the argument proves that a cycle implies a guard bypassed or an earlier
safety violation, not that a cycle is impossible. That is the reason to
halt, and the halt is the same class of stop as task-d14's two decisions
for one command (from review).

### The rule

- `recovery::entry_order` is the one ordering, and `Leader::from_recovered`
  uses it.
- A cycle is an invariant violation, not a failed campaign. The candidate
  checks its selection before binding the Sync. On a cycle it binds
  nothing, proposes nothing, records `RecoveryCycle` with every entry no
  order keeps, and halts. `coordd` stops with `this node stopped:
  recovery-cycle(<8 hex>)`, the number of such entries, and the first
  eight in full.
- A leader handed a cyclic selection anyway, from a Sync row bound before
  this check existed, proposes nothing and is not leading.
- A follower checks every selection it would keep or install the same
  way: a Sync it is sent, before anything of it is held, persisted or
  installed, and the Sync row it restarts from, before any entry is
  queued. On a cycle it halts naming the commands, and `coordd` stops as
  above. A leader of this build never sends one, so only another build
  or a corrupt peer can; installing the acyclic part would execute what
  the rest of the domain may never (Codex review).
- Nothing changes in what is selected.
- Halting is the right strength. Any resolution drops an edge that some
  reporter accepted under its guard (fact 1), so resolving would choose
  which invariant to break. Two consequences follow and are accepted for
  an invariant violation:
  - The candidate closes its campaign only after its promise row is
    durable, so the next campaign after task-d10's ceiling selects the
    same reports and halts too. The domain stops one node per campaign
    until an operator acts.
  - The check in `on_sync` lets one Sync from a foreign build halt every
    follower that receives it.

### Evidence

- `a_selection_with_a_dependency_cycle_halts_the_candidate_naming_the_commands`
  (`coord-consensus`, `activation`): a candidate that receives a
  constructed report, with a and b accepted at genesis and each depending
  on the other, binds no Sync, publishes nothing and halts with both
  named. The campaign is closed, not retried.
- `a_leader_handed_a_cyclic_selection_proposes_nothing` (`activation`):
  `entry_order` returns the cycle, and `from_recovered` emits no effects
  and is not leading.
- `a_follower_sent_a_cyclic_sync_halts_before_installing_any_of_it`
  and `a_follower_restarting_from_a_cyclic_sync_row_stays_halted`
  (`activation`): a promised follower sent such a Sync persists nothing,
  stays at its synchronized ballot and halts with both named; restarted
  from the row, it queues neither entry and is halted. Both fail without
  the check.
- `a_recovery_cycle_stop_names_the_commands` (`coordd`): the stop's
  prefix, the count, and the first eight entries in full. The serve
  loop's stop itself (`serve.rs`) is exercised only through
  `describe_recovery_cycle`, as task-d14's two-decisions stop it copies
  is. `halt_on_cycle` sets the generic stop flag, and both `coordd` and
  the simulator's oracle check `recovery_cycle()` first, so a cycle is
  not reported as an incompatible admission.
- Before this change, the candidate bound such a Sync, and the new leader
  proposed nothing of the cycle and everything else.

### What is left

- The argument is on paper. task-d30's protocol oracle runs the real
  machines under faults at three and five voters, and any cycle there
  stops a node by this rule and fails the run.

## What the protocol simulator found in recovery

task-d34. task-d30's simulator drives the real `Leader` and `Follower`
machines at three and five voters. It loses, duplicates, reorders and
holds back messages, completes journal batches at random times, and
crashes, restarts and campaigns nodes. Its oracle checks one execution
order, promises never lowered, and one dependency set per command across
the frontend's learning and every replica's execution. Its first runs
found the decisions below lost or contradicted by recovery. Each was
traced to its cause, and each has a deterministic test that fails
without its change.

### The findings

1. **The source leader's report made the possible-fast rule skip
   itself.**
   - The leader's reply to the frontend waits for its proposal batch,
     which records the command at PRE-ACCEPT (and a proposal row nothing
     reads). The leader's own ACCEPT row is a later batch.
   - A leader that crashed between the two reported PRE-ACCEPT. A
     selection that heard the source leader returned from the rule
     early, since "its rows are authoritative", and re-proposed a
     command the frontend had learned fast.
   - Now the source leader is one of the fast-set members the rule
     reads. Test:
     `a_fast_decision_survives_a_leader_that_crashed_before_its_accept_row`.
2. **A fast acknowledgement could carry the leader's path and other
   dependencies.**
   - A follower that received the leader's proposal before the payload
     has the leader's digests in its logs (`record_leader_path`). When
     the payload arrives, its fast acknowledgement carries that path
     beside dependencies computed from its own log.
   - The fast predicate compared paths only, so it learned the command
     with the leader's dependencies, which the member had not recorded.
     Recovery then rebuilt it from the member's.
   - Fast learning, and the rule's candidates, now also require the
     same dependency set: `[EXT: stricter]`. Tests:
     `a_fast_acknowledgement_with_the_leaders_path_and_other_dependencies_decides_nothing`
     and
     `members_agreeing_on_a_path_but_not_on_dependencies_decide_nothing_fast`.
3. **task-d11 demoted only what a Sync leaves out.**
   - An earlier ballot's acceptance that the Sync carries with other
     dependencies stayed at ACCEPT until the entry was installed, which
     waits for dependencies and payloads.
   - A report taken meanwhile presented it under the new synchronized
     ballot, and the next selection halted on `IncompatibleAccepted`.
   - It is now demoted in the same install batch. Test:
     `a_sync_demotes_an_acceptance_it_carries_with_other_dependencies`.
4. **A report could omit the synchronized selection.**
   - Installing an entry removed it from the pending set when its batch
     was queued, while the report reads the durable ledger. Between the
     two, the report said the command was only pre-accepted, under the
     ballot whose selection had accepted it.
   - A Sync whose row landed after a higher promise's (superseded) was
     neither installed nor reported, although the promise row said this
     replica was synchronized to it.
   - The synchronized ballot's selection is now kept once its row is
     durable, and read back from that row on restart. The report takes
     each of its entries over a durable record that is not past it, or
     that orders the command otherwise, facts included. A superseded
     Sync's entries are held for installation, as a restart would resume
     them. Tests:
     `a_report_takes_the_selection_over_an_installation_still_in_flight`
     and `a_superseded_sync_still_has_its_selection_reported`.
   - The Codex review found two gaps in that overlay. A record at the
     selected phase with the same dependencies but another presentation
     kept its own admission, so a report carrying the selection's facts
     made the next selection `IncompatibleAdmission`. And a replaced
     admission kept the record's `payload_present`, so a selection could
     count this replica as a supplier of a payload it does not hold. The
     selected facts now replace the record's whenever the record is not
     past the selected phase, and the payload is reported absent until
     the rebind of task-d14 lands. Test:
     `a_report_names_the_selected_facts_and_no_payload_held_under_others`.
5. **The rule's conflict check passed vacuously.**
   - A candidate was checked against conflicting adopted commands
     through the member's own records, so a decided command the member
     never held passed, and the candidate was kept ahead of it with the
     member's order.
   - Now:
     - a command the selection orders after the candidate constrains
       nothing;
     - an earlier ballot's decision the member does not hold may have
       been executed and forgotten, and constrains nothing;
     - an at-source command the member does not hold rules the
       candidate out.
   - Tests:
     `a_candidate_its_member_ordered_without_an_accepted_command_is_not_kept`
     and
     `a_candidate_whose_member_forgot_an_earlier_ballots_decision_is_kept`.
6. **A follower's ledger ignored batches it staged as leader.**
   - The follower applied a completion to its ledger only for batches it
     was waiting on. A batch its leader role staged and that completed
     after a deposition was lost to its reports, and a later commit
     landed on stale dependencies.
   - The follower's ledger now covers every staged batch, as the
     leader's did. Test:
     `a_batch_staged_as_leader_reaches_the_followers_ledger`.

The simulator also caught two infidelities of its own, fixed there and
not here:
- It delivered frames across a crash, which a connection per stream
  does not.
- It let an execution outrun earlier journal batches, which `coordd`'s
  single-writer apply does not.

### F7: a path from an order the replica does not hold

A fast decision failed when its only reporting fast-set member had
recorded the leader's path for commands it had not adopted:
- `record_leader_path` ran when a proposal arrived. It aligned the
  per-key logs to the leader's order while the record kept its own
  dependencies.
- A command pre-accepted after that took the leader's path over this
  replica's own history, so an equal path no longer meant an equal
  history.
- With the leader absent, recovery could not rebuild the fast decision's
  ancestors from the member's records. The rule refused them and, with
  them, the decided command.

Two options were put to review. vicaya chose the second on #118:
- The logs follow the leader's order only when the replica takes it as
  its own: at adoption (`advance_pending`) and at a Sync's installation,
  which already paired the alignment with `adopt`. Not when a proposal
  arrives.
- A fast acknowledgement's path, and a record's reported path, come from
  those logs only. A fast acknowledgement stays evidence of the replica's
  own durable history, the principle task-d19 applies to the slow path.
- The first option, where a pre-accepted record takes the leader's
  dependencies, needed a durable PRE-ACCEPT rewrite on every arrival and
  changed what a PRE-ACCEPT record means.
- The cost is fast-path rate when payloads reach a member in another
  order than the leader's proposals.
- The mapping row for `recordLeaderHash` is `[EXT: stricter]`.

Evidence:
- `a_proposal_that_is_not_adopted_leaves_the_path_log_alone`
  (`follower`): the leader orders cz, c0, c1. A replica that never held
  cz pre-accepts c0, takes c0's proposal (held for cz), then pre-accepts
  c1. c1's path is the one a replica that never saw the proposal
  computes. It fails with the arrival-time alignment.
- task-d30's simulator (#119), with task-d19's leader adoption merged:
  - 40 seeds: every one of 400 runs passes, against 2 failures before
    this change.
  - 100 seeds: 2 of 1,000 fail, against 8.
  - Catch-up at the default seeds: all 120 pass, against 1 failure.
- Still owed: the fast-path rate before and after on the stress driver.
  The two remaining failures at 1,000 runs are the two cases below.

Aligning at adoption left two more ways for a path to name a history the
records do not hold. task-d30's simulator found both at row 10, three
voters, without catch-up (seeds 52 and 86):
- **A command left behind a synchronization.** Aligning a log to one
  command leaves every command the replica pre-accepted before it in the
  pending suffix, now placed after it. Their records still hold the
  dependencies they were pre-accepted with, without it. The log now keeps
  those commands as reordered. Until each is synchronized itself, or
  executed and retired, its head is `reordered_path` of the true one,
  which no leader path equals. Test:
  `a_command_left_behind_a_synchronization_keeps_the_head_off_the_leaders`
  (`graph`).
- **A new leader's anchor.** A new leader anchors its first fresh
  proposal after the recovered order's tails, and its path log went on
  digesting its own appends, which need not pass through them. In seed
  52 the leader installed 454d from its Sync, and its path for 65da
  skipped 454d while its dependencies named it. r2 had never held 454d,
  and its appends were the same. It reached the same path for 65da with
  other dependencies, then an equal path and equal dependencies for 81be.
  The collector learned 81be fast over two histories, and recovery
  without the leader re-proposed it after 454d. `anchor_all` now
  re-anchors the log at `anchored_path` of the tails, which a follower
  reaches only by synchronizing to a path chained from it. Test:
  `a_leaders_path_follows_the_tails_it_anchors_after` (`graph`).
- Both tests fail without their change. With both, task-d30's rows run
  clean at 1,000 seeds (100 per row and size), with catch-up and
  without.
- Cost: after a leader change, a follower's fast acknowledgements match
  again only once it has adopted one fresh proposal. A pre-accepted
  command reordered behind a synchronization holds its replica's head
  off the leader's until its own order arrives. A command retired while
  still in a log's pending suffix stays there: `PathLog::forget` clears
  only its reordered mark, so the next `sync_known` marks it reordered
  again, and that key's head stays off the leader's until a restart
  rebuilds the log.

### Item 5: a member that forgot an at-source command

The possible-fast rule dropped a candidate when a conflicting command
accepted at the source ballot, and not ordered after it, was missing from
the member's records. That case is reachable. A member executes a and
then f, both accepted at the source ballot. It retires both, which
nothing stops while a later command is still pre-accepted. Its
pre-acceptance of x names f. Its report then holds x, but not f or a.
The rule refused x, which may have been decided fast, and that is the
unsafe direction.

History does not need to travel in the report: the member's own records
already say what its order put before x. The rule now also keeps x when
the missing command is in x's closure over the member's records. It also
keeps x when the missing command was decided before a command in that
closure that the member no longer holds. Such a command was executed
there after everything the selection orders before it. A missing command
reached neither way still drops the candidate.

Test:
`a_candidate_whose_member_forgot_an_at_source_command_it_ordered_first_is_kept`
(`model`). It fails without the change, and its second half keeps the
drop for a command the forgotten one says nothing about.

Residual: a retired ancestor the selection no longer carries, because
every reporter forgot it, reaches nothing further. A candidate behind it
can still be dropped. That drop does not depend on the new rule:
`prefix_decided` (`recovery.rs`) already drops a candidate whose
member's prefix names a command that is neither selected nor a
candidate, whatever the rule above decides.

### Re-proposals after the entries that follow them

Found on #122's branch at 100 seeds (row 10, three voters, seed 58). The
fork predates the failing ballot:
- b17's selection kept 0db8 at ACCEPT with dependency 9a0f, which it
  re-proposed rather than selected. ef62 and 15a3 followed 0db8.
- The new leader chained its re-proposals after the recovered tail:
  9a0f, then a95c, b135 and ff68 after it. 0db8 and a95c both followed
  9a0f, two branches of one key's order, and the voters executed ff68
  and 0db8 in different orders.
- Chaining the re-proposals after such an entry instead makes a cycle
  with the command it waits on.
- The entry itself was re-proposed before its dependency, and the
  acceptance guard refused it.

`Leader::from_recovered` now:
- leaves out of the first chain every entry that follows a re-proposed
  command;
- re-proposes such an entry right after the last re-proposed command it
  follows;
- goes on with the chain after the last of those entries.

Test: `reproposals_go_on_after_the_entries_that_follow_them`
(`activation`). It requires every two of the commands to be ordered and
none to be on a cycle, and it fails without the change.

A re-proposed command this leader already holds at or past COMMIT keeps
the dependencies it was decided with and is not proposed again. The
entries that follow it are still proposed, right after it, and the chain
goes on after them. Skipped along with it, as they first were, they were
proposed nowhere: followers installed them at ACCEPT with nothing to vote
on, the leader never committed them, and everything chained after them
waited. The reachable case is a reporter behind the source ballot
re-proposing a command the at-source voters retired. Test:
`entries_that_follow_a_reproposed_command_the_leader_executed_are_proposed`
(`activation`), which fails without the change.

The selection that re-proposed 9a0f had a cause of its own. r2 held 9a0f
and 65b2 at ACCEPT through b10's selection, and its b11 and b16 reports
named them. Their payloads reached it while it campaigned for b17. Each
then installed, which took it out of the pending set, and its row was
not durable yet, so the durable ledger did not name it either. The
report overlaid the synchronized selection only on commands the ledger
named, so r2's own report left both out, and b17 re-proposed them. The
report now overlays the whole synchronized selection; what the replica
executed and forgot is still left out. Test:
`a_selected_entry_installing_from_a_late_payload_is_reported`
(`activation`), which fails without the change. An entry both pending
and selected is reported once; it was pushed twice.

### An older Sync's pending entries

Found by task-d30's simulator (row 2, five voters, seed 0) once the
leader's own adoption (#116) was merged. A voter restarted with an older
Sync still installing, took a newer one, and activation added the newer
entries beside the older ones. The older entry's payload then arrived,
and it installed at ACCEPT from the older selection, at the newer
synchronized ballot and over the demotion. The next campaign stopped on
`IncompatibleAccepted`. A Sync's activation, and a Sync held for
installation because a higher promise overtook its row, now clear what
an older one left pending. task-d20's `replace_sync_pending` supersedes
this where it lands. Tests (`activation`), each failing without the
change:
- `an_older_syncs_pending_entry_does_not_install_after_a_newer_sync`;
- `an_older_syncs_pending_entry_does_not_install_after_a_superseded_newer_sync`.

### A deposed leader's selection

Found on #122's branch at 100 seeds (row 2, three voters, seed 45):
- A leader can win with a selection naming a command whose payload it
  does not hold. `Leader::repropose` skips a placeholder, so nothing is
  proposed for it.
- Deposed, it became a follower that did not carry its own Sync, since
  `RecoveredState` had no place for it. Its reports under the
  synchronized ballot omitted the command.
- When the payload came, it pre-accepted the command afresh and reported
  that PRE-ACCEPT at the source ballot. The next selection re-proposed a
  command another voter had executed.

The leader now keeps the selection it leads from. `into_recovered`
hands it on as `RecoveredState::synced_selection`, and
`Follower::from_recovered` resumes it as a restart resumes the durable
Sync row: entries it has not installed are pending, and reports name the
selected facts.

The leader's own report overlays that selection too, through the same
`overlay_selected` the follower uses. The report a deposed leader owes is
often built while it still leads, from its rows alone. Seed 45's was: its
re-proposal of the command was not durable yet, so the report showed its
older PRE-ACCEPT under the synchronized ballot.

Test: `a_deposed_leader_keeps_its_selection_for_what_it_never_proposed`
(`activation`). It fails at the leader's report without the overlay, and
at the follower's without the carried selection.

## The real replica machines under a protocol oracle

task-d30. `coord-sim` ran only reference actors, and the multi-node tests
that run `Leader` and `Follower` drop messages by hand for a few seeds.
`crates/coord-consensus/tests/protocol_sim.rs` runs the real machines at
three and five voters, table capacity 32, under one seeded schedule
(`coord_sim::rng::NamedStreams`), and checks a protocol oracle after
every step.

### The simulator

- **Machines as `coordd` runs them:**
  - full learning;
  - the role changes a won campaign or a deposition asks for
    (`Node::change_role`);
  - restarts rebuilt from durable rows only, at the synchronized ballot,
    as `main.rs` builds them;
  - the leader's re-send and the follower's payload asks on a timer.
- **The network:**
  - Delivers in any order, loses and duplicates, and holds some frames
    back until a later campaign (old-ballot messages).
  - Each frame is its own stream of a connection, so a crash ends what
    was in flight to or from the crashed node. That includes frames
    already delivered to a peer's buffer and not yet read, which is
    stronger than a real crash: a stale frame from a dead node arriving
    after its death is under-tested.
- **Storage:**
  - Each node's journal completes its batches in submission order at
    times of the schedule's choosing. A crash loses what is not durable.
  - An execution first flushes the journal, since `coordd` applies
    through the same single-writer journal and waits for its batch.
- **Scenarios:** the checklist's failure-test matrix rows 1 (fill
  capacity, fail the leader), 2 (different tentative sets), 3 (dense
  conflicts, early missing dependency), 4 (acknowledgement before
  payload, repeated; the checklist's "hold expires" has no machine timer
  to fire here, so the row is the acknowledgement before the payload,
  presented again) and 10 (delayed old-ballot messages), as knob
  presets. Each is run for 12 seeds at each size by default;
  `PROTOCOL_SIM_SEEDS` raises that.
- **Replay:** `PROTOCOL_SIM_ONE=row,voters,seed` with
  `PROTOCOL_SIM_TRACE=1` replays one seed and prints its trace:
  deliveries, completions, executions, campaigns, the reports a winning
  campaign selected from, and what the frontend learned.

### The oracle

1. **One order.** Every replica executes a prefix of one sequence.
2. **Promises never lowered.** A node's durable promise row never
   decreases and is never below a ballot it published `Promise` for.
3. **One dependency set per command.** The set a shadow collector learned
   it with (`VoteSet::learned` over what reached the frontend) equals the
   set each replica executed it with. The shadow counts a leader reply
   under the admission the command was submitted under, as the real
   collector does, not under whichever acknowledgement came first.
4. **No halt.** No replica stops on two decisions, a recovery cycle or
   `IncompatibleAccepted`.
5. **Every learned decision executes.** After the fault schedule every
   node comes back and loss, duplication, crashes and admissions stop.
   The domain then runs, with an election whenever nothing executes for
   6,000 steps, until what the frontend learned has executed, for at most
   60,000 steps. Oracle 3 compares a decision only when a replica
   executes it, so a decision learned from a durable majority, dropped by
   the next selection and never re-proposed, passed the other four.
   - One stall is counted rather than failed: every follower's table is
     full and refuses work (`Backpressure`), so nothing more is proposed
     or executed. That is task-d24's gap (table room for recovery, #122,
     above this branch), and the exemption goes when it is merged up. At
     the default seeds, 6 of 120 runs end that way; at 40 seeds, 32 of
     400. No run fails the oracle otherwise.
- **Coverage.** Each row checks, at each size, that more runs learned a
  decision than learned none, or the frontend's oracles are vacuous.
  Row 3 at five voters learns nothing in 4 of 12 runs, and rows 1 and 2
  in 1 and 4: admissions there reach too few voters for a quorum before
  the schedule ends. A per-run minimum would fail those rows as defined.

Seeds that once failed are kept in
`fixtures/protocol_sim/seeds.json` and replayed on every run.

### Evidence

- **At the default seeds** (12 per row and size, 120 runs), every row
  passes with task-d34, and the kept seeds pass.
- **With task-d18 reverted** (40 seeds per row and size, 400 runs): 85
  runs fail the promise check, against none in the baseline.
- **With task-d19 reverted** (same seeds): 28 runs fail, 5 of them at
  five voters. The baseline has 6 failures, 2 at five voters.
- **Before task-d34:** the simulator found its six defects, each kept as
  a seed.

### What is left

- At 100 seeds per row and size, 14 of 1,000 runs still failed. The
  sampled traces show the design question recorded under task-d34 (a
  fast decision whose only reporting fast-set member recorded the
  leader's path for commands it had not adopted) and further
  stale-acceptance cases. So rows 1 to 4 and 10 pass at the default
  seeds, not at every seed.
- **With the leader's own adoption (#116, option 1) merged:**
  - Default seeds: all 120 runs pass.
  - 40 seeds: 2 of 400 runs fail, against 6 before.
  - 100 seeds: 8 of 1,000 fail, against 14.
  - Catch-up at the default seeds: 1 of 120 fails, against 3.
  - Every remaining failure is row 10 (delayed old-ballot messages) at
    three voters, a command executed with two dependency sets.
  - The merge moved one schedule onto a stale-Sync case:
    `IncompatibleAccepted` at row 2, five voters, seed 0, now a kept
    seed. A voter restarted with an older Sync still installing, took a
    newer one, and `activate` added the newer entries beside the older
    ones. The older entry then wrote the old ballot's ACCEPT back over
    the demotion. `activate` now clears what an older Sync left pending,
    the part of task-d20's `replace_sync_pending` this branch needs. The
    fix is task-d34's, with its tests ("An older Sync's pending
    entries"); this branch keeps the seed.
- **With #118's F7 decision merged as well** (path logs aligned only at
  adoption and a Sync's installation):
  - Catch-up is on by default (`PROTOCOL_SIM_NO_CATCH_UP` turns it off),
    as `coordd`'s pacer always runs.
  - With catch-up: the default seeds and 100 seeds per row and size pass,
    all 1,000 runs.
  - Without catch-up, before #118's last two path changes: 40 seeds
    pass (400 runs), and 100 seeds fail 2 of 1,000 (row 10, three
    voters, seeds 52 and 86).
  - Seed 52, traced with the path each proposal and fast
    acknowledgement carries: b1's leader installed 454d from its own
    Sync and anchored its first fresh proposal, 65da, after it. Its path
    log still digested only its own appends, so 65da's path skipped 454d
    while its dependencies named it. r2 never held 454d, pre-accepted
    65da with `<b002>` and reached the same path. It then fast-acknowledged
    81be with the leader's path and dependencies over another history.
    With the leader absent, recovery re-proposed 81be after 454d.
  - Seed 86 is a command pre-accepted ahead of one the log was then
    aligned to, left behind it in the log without it in its record.
  - Both are fixed on #118 (see "F7: a path from an order the replica
    does not hold"). With them, and #118 item 5, 100 seeds per row and
    size pass, all 1,000 runs, with catch-up and without.
- Budgets and progress after healing are task-d33's oracles.
- **Catch-up.** A follower's timer asks its leader for executed
  history, as `coordd`'s pacer does, and the donor's page is served from
  its durable rows. A pulled command executed otherwise than its donor is
  an oracle failure.
  - At the default seeds it serves about 14,000 pages, executes about
    1,300 pulled commands, and finds no catch-up divergence.
  - It was off by default while it reached the fast-path gap that #116
    and #118 closed.
- Row 1 counts leader crashes and fails if a run of it crashed none.

## Bounded reports and Syncs

task-d20, from the checklist review (item R2).

`MAX_COMMAND_TABLE_CAPACITY` (1536) rested on one test that sized a Sync
from three disjoint reports whose entries carried no admission digest.
Four things made the real worst case larger:
- A campaign selects over every complete report it holds, up to five,
  not over a majority.
- Entries carry an admission digest since task-d14.
- Nothing bounded what a report carried.
- `sync_pending` was never cleared between Syncs, so a voter behind
  across failed ballots reported every earlier selection beside the
  later one, and each Sync selected from its report grew with them.

The candidate bound the Sync with `sync_update(..).expect("bounded")`,
and every installer wrote it the same way, so a Sync over the row limit
ended the process in the middle of an election.

### What changed

- **One selection pending.** A Sync whose row is durable replaces what
  earlier Syncs left pending (`replace_sync_pending`), activated or
  superseded, and the placeholders the superseded entries made go with
  them unless a held proposal waits on the command (Codex review: kept,
  repeated failed ballots filled the table with slots nothing fills).
  Its selection is the synchronized ballot's, and it
  supersedes the earlier ones: a decision of an earlier ballot was
  accepted by a majority, which the later selection's reports
  intersect, so it is among the later entries. An earlier entry the
  later selection leaves out was never decided, and its acceptance was
  demoted with the later marker (task-d11). What an entry left out
  costs a voter that far behind is catch-up (task-d08), not recovery.
- **A bound on reports.** `max_report_entries(capacity)` is twice the
  capacity: the live records and the retirement window. A campaign
  applies it at the domain's largest capacity (`MAX_REPORT_ENTRIES`, from
  `MAX_TABLE_CAPACITY`, which `coord_daemon`'s limit now is), not at its
  own table. Voters of one domain may be configured differently, and a
  voter with a small table legitimately reports more than twice it when
  a leader with a larger one ordered commands past its limit (Codex
  review). A campaign sets
  aside a report past it while a majority remains without it, as it
  sets aside a half-initialized one (task-d12), since any majority of
  promises is a sound basis for the selection. It never sets aside its
  own. It fails as `RecoveryError::ReportTooLarge`, naming the reporter,
  when its own report is past the bound, or when every voter reported
  and too few fit. A voter that holds more than the bound is far behind,
  with a large selection still to install. Setting its report aside
  costs liveness only when a majority is that far behind, which is
  task-d32's case.
- **A measured capacity limit.** A worst-case entry has its admission
  digest, one dependency, the conservative key's path and the largest
  sequence number. It encodes in 208 bytes (240 with two dependencies),
  and the row, the stricter of the row and the frame, takes 10,180 of
  them. Five disjoint reports of `2 x capacity` entries fit at a
  capacity of 1018 at most. `MAX_COMMAND_TABLE_CAPACITY` is now 1000,
  and the default, which may not exceed it, is 1000 instead of 1024.
- **A named refusal.** `bounded_sync_update` checks the Sync against its
  frame and its row before anything is written.
  - The candidate refuses the campaign as `RecoveryError::SyncTooLarge`
    with the entry count, the size and the limit. This is what a
    selection past the measured worst case meets, for instance one
    whose entries carry more dependencies.
  - A follower sent such a Sync refuses it as
    `FollowerRejection::SyncTooLarge` before marking anything. A
    candidate of this build never binds one.
  - A Sync that fits its frame but not its row is reported with the
    row's size.
- **Nothing installs while a marker is in flight** (review). Between a
  Sync's marker being issued, with the demotions computed then, and its
  durability, a payload for an older Sync's entry that the new one left
  out installed that entry at ACCEPT, journaled after the marker and
  never demoted. The next report named it at ACCEPT at the new ballot,
  and the acceptance guard kept it as decided. `advance_sync` now
  installs nothing while `sync_barrier` is set; activation replaces what
  is pending, so nothing is lost. Test:
  `a_payload_arriving_while_a_sync_marker_is_in_flight_installs_nothing`
  (`activation`), which fails without the change.

Nothing changes in what is selected, or in the Sync format.

### Evidence

- `the_largest_table_gives_a_sync_that_fits_a_row_and_a_frame`
  (`coord-daemon`, `compose`):
  - Five disjoint reports of `max_report_entries(1000)` worst-case
    entries go through `select`, which gives 10,000 entries.
  - `bounded_sync_update` takes the result.
  - At the old maximum it would be 15,360 entries, and at the old
    default 10,240. Neither fits.
- `a_sync_past_its_row_refuses_the_campaign_by_name` (`compose`): a
  12,000-entry selection is `SyncTooLarge`, with its size over its
  limit, and nothing panics.
- `a_campaign_sets_aside_a_report_past_its_bound_and_names_it`
  (`activation`) covers three cases:
  - a report one entry past the bound is set aside, and the selection
    is made from the majority without it;
  - the candidate's own oversize report fails as `ReportTooLarge`;
  - with every voter reported and too few fitting, the campaign fails
    naming the first oversize reporter.
- `a_voter_behind_across_failed_ballots_reports_one_ballots_worth`
  (`activation`): three promised ballots whose Syncs' entries never get
  their payloads. The report names only the third Sync's entries. It
  fails without `replace_sync_pending`, when the report names all nine.
- The same test checks that the earlier Syncs' placeholders are gone.
  It fails without their removal.
- `a_report_past_twice_the_candidates_own_table_is_taken`
  (`activation`): a candidate with a 32-slot table selects over a 74-entry
  report. It fails with the bound taken from the candidate's own table.
- `a_follower_sent_a_sync_past_its_row_refuses_it_by_name`
  (`activation`): a 16,000-entry Sync is refused, named, with nothing
  written and the synchronized ballot unchanged. Before this change the
  write panicked.

## A lost report page is asked for again

task-d28, from the checklist review (item R3). A voter published each
page of its recovery report once, on a lane that drops when full, and
nothing asked for a missing page. The candidate counts a report only
when every page arrived, so one lost page cost that voter's report for
the whole ballot, and with a majority short the ballot itself. A voter
that regenerated its report for the same ballot would not help either:
a new report is another snapshot, and the assembler refuses pages of two
snapshots from one replica as inconsistent.

### What changed

- **Pages kept.** A voter keeps the pages of the report it last sent a
  candidate (`ServedReport`), one report at a time. The pages go across
  its role changes with the report it owes, since a leader promising a
  higher ballot is deposed before the candidate asks.
- **Asked for again.** `ReportPageRequest { ballot, pages }` is a new
  protocol message. The candidate sends it on an interval while its
  campaign selects (`request_report_pages`, driven by `coordd` at the
  re-send interval, with that interval in the domain's next deadline so
  a quiet domain still wakes for it, and by the protocol simulator's
  timers).
  - It goes to each voter that promised and whose report is incomplete.
  - It names the missing pages, at most `MAX_PAGE_ASK` (16), or none
    when no page has arrived, which asks for the first pages.
  - The voter answers only the candidate its report went to, for that
    ballot, from the same version.
- **Bounded assembler.** A campaign refuses a report announcing more
  pages than `MAX_REPORT_ENTRIES` entries take, plus one. The extra page
  is slack: 8 pages of 256 already hold 2,048 entries, so a report just
  past the bound assembles without it. What the bound admits is up to
  2,304 entries, and the campaign refuses what is past the bound by name
  (task-d20). The pages held are one campaign's, since a new campaign
  replaces the old one, plus the one report the voter serves (from
  review).
- **Pacing.** The first ask goes out one re-send interval after the
  campaign starts, which gives the published pages 250 ms to arrive. The
  worst case is `MAX_PAGE_ASK` duplicate pages per voter per interval,
  idempotent at the assembler, and shares no budget with the leader's
  proposal re-send. Report pages and their requests ride the control
  lane, the lane that dropped the original page, so a 16-page answer can
  drop again; the retry converges, and a smaller ask would be gentler.

The report format is unchanged. A build that paginates smaller would
announce more pages and be refused `OutOfBounds`, as an older build that
ignores the request is left to the ballot's time-out.

### Evidence

- `a_campaign_completes_in_its_ballot_with_a_page_of_each_report_lost`
  (`coord-consensus`, `activation`):
  - Three voters, with r2 campaigning. The report pages from r0, the
    leader until then, and from r1 are each dropped once.
  - The campaign does not complete on its own.
  - After one `request_report_pages`, both voters answer and r2 leads
    the ballot it campaigned for. r0 answers after its change of role.
- `interrupted_campaigns_leave_the_candidates_memory_flat`
  (`activation`):
  - Fifty campaigns, each interrupted with one voter's report half
    delivered, leave one page held every time.
  - A report announcing more pages than the bound is refused and holds
    nothing.
- The protocol simulator's rows pass at the default seeds with the new
  timer.

## Table room for recovery work

task-d24, from the checklist review (item R4), taking up task-d08's
residual on records decided nowhere (its requirement 7). Work that
finishes or recovers admitted commands could be refused by a full table.
- A Sync entry's placeholder was dropped silently under backpressure, and
  the payload that followed went through the bounded path, so only
  catch-up could bring the entry in.
- A record no Sync selected and no history named kept its slot until the
  command was decided somewhere. With one voter gone for good, that could
  be never.

### What changed

- **A reserved share.** A bounded table admits new work only up to its
  capacity less one part in `RECOVERY_RESERVE_PARTS` (8). Sync entries
  and pulled commands enter a full table: a Sync's placeholders through
  `expect_beyond_capacity`, and its payloads as a command whose turn has
  come does.
  - What one eighth is sized for (review): recovery work ignores the
    bound, so the reserve is what lets a voter admitted to seven eighths
    hold one catch-up window (`MAX_CATCH_UP_COMMANDS`, 64) or its
    placeholders and still report within twice the table: 875 + 125 +
    1,000 retired = 2,000 at the largest table. Below a table of 512
    the reserve is smaller than a window and the beyond-capacity path
    carries the rest; at the smallest table, 32, it is 4. A Sync's
    entries are made to fit by the release rule and the Sync's cap, not
    by the reserve.
- **Release of records decided nowhere.** In the Sync's own install
  batch, as task-d11 puts its demotions there, some undecided records are
  released:
  - which: those this voter's report for the ballot named, that the
    Sync neither selected nor re-proposed, and that no selected entry
    depends on. The last clause is redundant and kept as a guard: a
    record a kept entry depends on is itself kept, a followed
    re-proposal, or executed and retired, which needs catch-up whatever
    happens to the local record. It changes no outcome, but keeps a
    selection-completeness bug (the open task-d19 item) from becoming a
    lost payload (review);
  - their dependency rows and payload rows are deleted;
  - the table releases them and repairs the key index once the batch is
    durable. A key whose latest command was released takes that
    command's own dependencies (`CommandTable::release`);
  - the ledger removes them only when the batch is durable
    (`DurableLedger::stage_removal`), so a report never loses a durable
    record early;
  - a voter restarted between its report and the Sync rebuilds the cut
    from its undecided durable records while its promise is ahead of its
    synchronized ballot. Nothing is admitted or adopted after a promise,
    so those are the records the report named;
  - the cut is kept until the marker's batch is durable (review). It was
    taken when the release set was computed, so a failed batch lost it.
    The Sync sent again then found the ballot already synchronized in
    memory, activated over rows that were never written, and released
    nothing, so the table stayed full for the boot. A ballot whose marker
    failed now installs again when its Sync comes again: marker,
    demotions and releases;
  - it covers what a Sync left out for size (below) as it covers
    anything else the Sync neither selects nor re-proposes. Such a
    command was to be re-proposed, so it was decided nowhere, and the
    collector offers it again (O1).
- **A Sync within the bound** (review of task-d20, decided on #120). A
  report is bounded at `MAX_REPORT_ENTRIES`, twice the largest table, and
  a report overlays the synchronized selection. The selection's
  re-proposals were not bounded, though: five disjoint reports gave a
  legal Sync of five reports' worth. Every voter that took its
  re-proposals reported past the bound until they executed. If the new
  leader crashed first, every later campaign failed on its own report,
  at every ballot, with no exit.
  - A Sync now carries at most `MAX_REPORT_ENTRIES` commands
    (`within_bound`, applied by `select_with`): every kept entry, then
    re-proposals in identity order, the re-proposed set's order, which is
    deterministic and is not the order the leader proposes them in,
    until the bound.
  - A re-proposal a kept entry depends on goes first, wherever it falls
    in that order. The new leader re-proposes such an entry right after
    it, so leaving it out would leave the entry waiting for a proposal
    nobody makes.
  - What does not fit is released at installation by the rule above and
    offered again by the collector.
  - Why the kept entries fit within twice the table. A kept entry is an
    acceptance or commit at the source ballot, a commit below it, or a
    possible fast decision of the source ballot. Each is in the source
    leader's order:
    - its acceptances and fast candidates are its own proposals;
    - a commit of an earlier ballot was carried into it by the Sync it
      was selected with, since a decision is kept by every later
      selection.
  - A reporter names such a command until it executed it and the
    command left its retirement window. So the kept entries are the
    source leader's live records and its window, twice its table, plus
    what a reporter behind that window still holds.
  - The last is a voter far behind, task-d08's and task-d32's case.
    Kept entries are never cut, since one may be decided: a selection
    whose kept entries alone pass the bound carries them all, and its
    row bound (`SyncTooLarge`) still applies. A Sync refused that way on
    its kept entries alone fails every election by construction, since
    every later campaign keeps the same entries. It is reachable only
    above about 27 dependencies per entry on average over 2,000 entries;
    its owner is task-d32 (review of task-d20).
  - A voter that takes a capped Sync's re-proposals holds only what the
    Sync names, having released the rest of what it reported, so its
    report for the next ballot is within the bound.
- **A report past the page bound is named** (review of task-d28). A
  report announcing more pages than `MAX_REPORT_ENTRIES` entries take,
  plus one, had each page refused as `OutOfBounds`. Its voter counted as
  not yet reported, and the campaign waited for the election's ceiling.
  With the Sync capped, such a report is a defect.
  - A verified page of one now records its reporter as past the bound
    (`PageError::PastBound`), and nothing of it is held or asked for
    again.
  - The campaign sets it aside as it sets aside a report too large.
  - Once every voter has answered and too few fit, the campaign fails
    as `RecoveryError::ReportPastPages`, naming the reporter, its pages
    and the limit.
  - A page that does not verify says nothing about its reporter and is
    still `OutOfBounds`.
- **Recovering a capped Sync** (review). The test of a leader crashing
  right after such a Sync found three defects that stopped recovery at
  that size; none is the cap's, and each stops a smaller selection more
  slowly.
  - A candidate at its admission limit refused the payloads its own
    selection needed. A fetched payload enters the table as an admitted
    request does, and only a Sync's installed entries were let past the
    limit. The candidate asked again for ever and never bound. A command
    its own campaign selected now enters a full table as a Sync's entry
    does (`on_request`), since it finishes admitted work.
  - The outbox rescanned every send's requirements at every completion.
    A leader's own acknowledgement requires every batch submitted before
    its own, so a new leader re-proposing 2,000 commands held sends
    requiring up to 2,000 barriers each, and each completion walked their
    durable prefixes: cubic in the selection. The failed-barrier scan is
    skipped when nothing failed, and the newest barrier is checked first,
    so a send still waiting costs one lookup (`Outbox::release`). Which
    sends are released, and when, is unchanged.
  - `entry_order` placed entries by repeated scans, one per dependency
    level, and a candidate asks it again at each step of its payload
    fetches. It is one walk of the dependency graph now, with the same
    order and the same commands on a cycle
    (`entry_order_is_the_order_of_placing_by_passes`).
- **The path log.** A released command left its keys' path logs too
  (Codex review). Kept, the next command's path was hashed through it,
  so this voter's fast acknowledgements disagreed with the other voters'
  for that key, and repeated releases grew the log. `PathLog::remove`
  takes it out and recomputes the head. Test:
  `a_released_command_leaves_the_path_log`, which fails without the
  removal.
  - It was held until #116's leader adoption and #118's path-log
    alignment (F7) landed: with the voters' acknowledgements agreeing
    again, the simulator reached the fast-path gap those close. With
    both merged, the default seeds pass.
  - At 100 seeds per row and size, 2 of 1,000 runs fail on this branch
    with or without the removal: row 2 (three voters, seed 45) and
    row 10 (three voters, seed 58), an execution-order divergence. The
    branch below passes all 1,000.
  - Seed 45, traced: the leader of b7 selected ab51 at ACCEPT without
    holding its payload. `Leader::repropose` skips a placeholder, and
    the leader ignores `PayloadResponse`, so it never wrote the ACCEPT
    row. Deposed, it became a follower that did not carry its own Sync.
    When the payload arrived it pre-accepted ab51 afresh, reported that
    PRE-ACCEPT at the source ballot, and the next selection re-proposed
    a command another voter had executed.
  - That is the role change, not the release. task-d34 now carries a
    deposed leader's selection into its follower, and the leader's own
    report overlays it; seed 45 passes.
  - Seed 58 was two recovery defects, both fixed on #118 (see
    "Re-proposals after the entries that follow them"). r2's own report
    left out entries of its synchronized selection whose late payloads
    were installing. The selection then re-proposed 9a0f while keeping
    0db8 at ACCEPT after it, and the re-proposal chain forked at 9a0f.
  - With both, this branch passes all 1,000 runs, with catch-up and
    without.
- **The argument.** The Sync is selected from a majority's reports, and
  selection keeps every command a quorum of an earlier ballot could have
  decided (at five voters only with task-d19). So a command it leaves out
  was not decided below its ballot. A later decision reaches this voter
  as any command does, through the leader or catch-up, and no voter
  outside the majority is waited for. This rests on selection being
  complete: the open task-d19 review item, the leader's own acceptance
  row, is a gap in that premise and has to close with it.

### Two departures from the task text, and why

- **Only what the report named.** The task releases every record present
  at installation. The protocol simulator's neighbour test
  `a_proposal_refused_ahead_of_the_promise_is_sent_again` shows why not:
  1. The new leader proposes c2 after binding its Sync.
  2. c2's payload reaches a voter before that voter has even promised,
     so c2 is in its table and in its late report.
  3. The selection, bound without that report, does not name c2.

  Admission is fenced once a voter promises, so the records its report
  named for the ballot are the ones the selection could have spoken for.
  That is the rule used.
- **The payload goes too.** Kept beside no record, a later proposal of
  the command found the payload present, never asked for it and never
  bound it again, so the voter stalled on it. With the row deleted, the
  voter is as if it never held the command, and the proposal fetches the
  payload as any missing one, before and after a restart.

Both are justified (review). The selection can speak only for what the
promising majority reported, and admission is fenced from the promise,
so the cut is exactly what a selection could have covered; the restart
rebuild (`undecided()` while promised and synchronized differ) is a
superset only by records nothing could have added. In the c2 example, c2
is in the late voter's report, so it is released there too, and it
comes back through the re-sent proposal and a payload fetch, which is
what the second departure makes work: `missing_payloads` keys on absent
payloads, so a kept payload row would never be fetched again.

### A late payload for a command the Sync releases

A payload answer reaches `on_request` without the promise fence. One for
an entry an older Sync left pending, which the newer Sync omits, could
arrive between the newer marker's issue and its durability: the command
was still pending, so it was initialized beyond capacity, and its payload
and dependency rows landed after the batch that deletes them. At
durability the table and the payloads dropped it, but the ledger and the
disk kept it. No acceptance leaked, since a voter does not vote while
its promise and active ballot differ, but the slot came back at the next
restart until the next Sync released it again. A payload for a command
the in-flight marker releases is now not taken (`on_payload`); a later
selection that names it asks for it again (review).

### Evidence

- `a_voter_with_a_full_table_installs_a_syncs_entries_and_executes_them`
  (`activation`):
  - New admission stops at `capacity - capacity / 8` with `Backpressure`.
  - A Sync re-proposes everything held and selects three commands the
    voter lacks, at COMMIT.
  - Their payloads arrive, the entries are installed in the full table,
    and all three execute.
  - It fails without the beyond-capacity placeholder and payload path.
- `records_decided_nowhere_are_released_by_the_next_sync` (`activation`):
  - A table full of records admitted nowhere else, then promised and
    reported.
  - The Sync selects one record and re-proposes another. The rest leave
    the table and the ledger, payloads included, and the two stay.
  - New work is admitted again without `Backpressure`.
  - It fails without the release.
- `a_voter_restarted_before_the_sync_still_releases_what_it_leaves_out`
  (`activation`): the voter is killed after its promise and brought back
  from its rows, and the delayed Sync still releases the records it
  leaves out, after which new work is admitted. It fails without the
  rebuilt cut.
- `releasing_the_latest_command_hands_the_key_back_to_its_predecessor`
  (`graph`): the next command on the key depends on the released one's
  predecessor, and a committed record is not released.
- `a_voter_whose_report_came_after_the_selection_drains_its_table`
  (`activation`): the acceptance's reachable shape.
  - Five voters. r1's table is full of commands only it pre-accepted.
  - The old leader goes for good, and r1's report page is lost on its
    way to r2. So r2 selects from r2, r3 and r4.
  - r1 installs the Sync, releases every record, and takes and executes
    new work without `Backpressure`.
  - With three voters and one gone, the two left are a majority, both
    reports are used, and nothing is released. That is why the plan's
    earlier wording, "with one voter permanently absent", named a shape
    that releases nothing.
- `five_disjoint_full_reports_give_a_sync_within_the_bound`
  (`activation`): five disjoint reports of `MAX_REPORT_ENTRIES` entries
  select a Sync of exactly that many commands, which fits its row.
  - A kept entry that depends on the last command in identity order
    keeps that re-proposal.
  - The rest are the first in identity order.
  - Without the cap the Sync names 10,000.
- `a_payload_for_a_command_the_sync_in_flight_releases_writes_nothing`
  (`activation`): b1's Sync leaves z pending, b2's omits it, and z's
  payload arrives while b2's marker is in flight. Nothing is written for
  it, and after durability neither the table, the payloads nor the
  ledger hold z. Without the gate z's payload and dependency rows are
  queued after the marker.
- `a_leader_crash_right_after_a_capped_sync_is_followed_by_a_campaign_that_completes`
  (`activation`):
  - Five voters at the largest table. Four each pre-accepted 875
    commands no other voter holds, so any majority re-proposes at least
    2,625.
  - r1's Sync is capped at `MAX_REPORT_ENTRIES`, and r1 holds no more.
  - Its re-proposals are decided at the runtime's re-send pace and
    executed nowhere, and then r1 crashes. Each survivor installed the
    Sync, released some of what it held, and reports within the bound
    for the next ballot.
  - r2's campaign completes. The recovered order executes, and new work
    submitted after it does too.
  - Without the cap, r1 holds 2,625, every survivor reports 2,625, and
    r2's campaign fails on its own report as `ReportTooLarge`, the
    review's failure. Without the candidate's full-table admission, r1's
    campaign never binds.
  - The harness's payload timer asks only when nothing is in flight.
    Asked at every step, as it was, a voter lacking a thousand payloads
    sent an ask per message delivered, and the answers never caught up.
    An ask that reaches no live voter is no progress.
- `a_report_announcing_more_pages_than_the_bound_fails_the_campaign_by_name`
  (`activation`) covers three cases:
  - with one voter's report past the page bound, the campaign waits for
    the rest and does not ask for that report again;
  - with every voter answered, it fails as `ReportPastPages` naming the
    first;
  - with another report in bounds, it selects from the majority without
    it.
- `a_sync_sent_again_after_its_marker_failed_still_releases`
  (`activation`): the marker's batch fails, and the Sync sent again
  releases what it leaves out. It fails when the cut is taken before the
  batch is durable, and when a ballot whose marker failed is treated as
  installed.
- Existing tests that filled a table to its capacity by admission fill it
  to the admission limit instead (`follower.rs`, `frontier.rs`), and
  the two payload-transfer tests of `recovery.rs` use a 32-slot table
  so that twice the transfer bound still fits under it.


## Catch-up installs a window at a time

task-d25, from the checklist review (items B7 and B9). Catch-up
(task-d08) installed one pulled command, waited for its batch to be
durable, executed it, and only then installed the next: one durable batch
and one execution per command. That is about a hundred commands a second
on the test host, so a voter behind a domain admitting more than that
never closed its gap.

### What changed

- **A window per batch.** `install_catch_up` installs as many of the
  page's commands as install cleanly, from its head, in one batch: at
  most the page, so 125 commands and 1 MiB (`MAX_CATCH_UP_COMMANDS`,
  `MAX_CATCH_UP_BYTES`). Each command is installed under task-d08's rules
  unchanged (task-d14's COMMIT-entry rules, the donor's dependencies,
  let into a full table). A window joins a command only when:
  - it is at the next position;
  - every dependency it will execute under is executed here already or
    earlier in the window;
  - after the window's first, it names the command before it among
    those dependencies.
- **A command the donor kept no row of is a window of its own.** It has
  no dependencies to name. (Seed 73 on #185 removed this: such an entry
  is not installed, the window ends before it, and the follower asks
  another donor.) What would stop a page (a stale ballot or
  position, a second decision, a command executed here already, a
  command not installable) ends the window instead, and is dealt with
  when it is the first of the next window, exactly as before.
- **Execution.** Only the window's first command is executable, so the
  window runs in the donor's positions whatever else the table holds.
  Each execution is compared with the donor's as before. The next
  window is installed once the last one has run.
- **Durability and failure.** The batch being durable makes every
  command of the window executable and its payload servable. A failed
  batch puts the whole window back at the head of the page, in order,
  and it is installed again.
- **The restart path.** A crash in the middle of a window leaves its
  durable commits behind. The restart executes them through the ordinary
  learner, with the page and the donor's word gone.
  - The rule that each command names the one before it is what makes
    the learner run them in the donor's positions.
  - At boot the follower takes the commits it restored and has not
    executed as expected (`SinceBoot`, set by `restore_execution`). It
    keeps each one's execution, by position. Only a restored commit can
    be part of a window whose comparison the crash lost, so this is
    bounded by what the table restored, not by how much executes after
    the restart. (Codex review: a first version kept at most 64
    executions and dropped the rest, so a restart that executed more
    before its first ask never compared them.)
  - The first ask after a boot starts at the boot frontier rather than
    at the current one. Each command of a page at a kept position is
    compared with what was executed there: another command, revision
    or result digest stops the voter as a `CatchUpDivergence`, as a
    pulled command's does. The rest of the page is installed as usual.
  - While anything expected or kept is left, the next ask goes on from
    where the last page stopped, at once when this replica has executed
    past it. A donor that can no longer show those rows ends the
    comparison rather than block catch-up for ever.
- **No campaign over a window.** A follower with a window installed and
  not yet executed refuses to campaign (`FollowerRejection::CatchingUp`).
  A won campaign changes the role, and the window's comparison is the
  follower's. The window runs as soon as its batch is durable, so this
  delays a campaign by at most that.
- **Unchanged.** The page format and the donor's rules (review
  boundary).

### What this does not cover

- A voter that wins a campaign after a restart and before its first ask
  forgoes the since-boot comparison: the role change drops it, and a
  leader does not ask.
- An execution made durable just before a crash and not yet compared
  (the materializer's row written, the comparison not yet run) is at or
  below the boot frontier, so the first ask does not cover it. That gap
  was task-d08's before this task and is unchanged.
- Both of these lose detection, not order: order within a window is
  forced by the predecessor rule, and the first member's position by
  the dependency closure. Both are carried under task-d08's residual in
  the plan (review).
- `taken == 0` calls `done()`, which also fires when the donor simply has
  nothing newer, so pending comparisons of restored but unexecuted
  commits are dropped: again a loss of detection, not of order.
- The window rule and the comparison by position both assume a total
  order, which holds only while every command carries the conservative
  key. Relaxing keys would split windows at commands that do not
  conflict and could raise a false `CatchUpDivergence` on restored
  ordinary commits. Whoever relaxes the key model owns this: task-d50
  now (review).
- The unthrottled `follower-out` run (about 113 appends a second, a
  follower 3400 behind at its restart), with catch-up's rate reported
  beside the domain's, is not run here: this environment has neither the
  driver nor the test host. Its evidence is still owed.
  - What the tests show is the structure that sets the rate: one durable
    batch per page instead of one per command.
  - Whether the domain leaves the execution headroom catch-up needs is
    task-d26's contract.

### Evidence

- `a_page_installs_as_one_window_in_one_batch` (`catch_up`), over three
  seeds: a page of a voter left behind goes in as one batch, every
  command of it is a commit before the first executes, and they execute
  in the donor's positions.
- `a_command_the_donor_kept_no_row_of_is_a_window_of_its_own`: a page
  whose fourth command has no row installs as three windows, the three
  before it, it, and the rest, and executes in the donor's positions.
- `a_crash_at_every_point_of_a_window_resumes_without_executing_twice`:
  a crash before the window's batch is durable, and after each of its
  commands executes. Each resumes without executing anything twice and
  ends with the leader's history, and the first ask after each restart
  starts at the boot frontier. With the since-boot comparison disabled,
  this test and the next fail.
- `a_window_executed_after_a_restart_is_compared_with_the_donor`: the
  restart executes the rest of a window to another result at its fourth
  command, and the first page after the boot stops the voter there,
  naming both executions.
- `a_voter_holding_a_window_does_not_campaign_until_it_ran`.
- `every_restored_commit_is_compared_however_many_pages_it_takes`: the
  restart executes a restored window whose eleventh command differs,
  the donor's pages carry three commands each, and the comparison goes
  on page after page until it stops the voter there. It fails when the
  kept executions are capped below the window.
- task-d08's eight catch-up tests pass unchanged, as do the protocol
  simulator and the `coord-daemon` suites.

## Every collector entry the voters refuse ends

task-d22, from the checklist review (items E1, E2, E4, R1, R3, R4, R5
and A5). A voter answered three refusals with no effect at all:
- a request under other admission facts than the ones it accepted
  (`RequestFactsConflict`, and the table's `PayloadConflict`);
- another payload under a retry key it holds bound
  (`RequestIdentityConflict`);
- a duplicate whose payload it no longer holds, because the command went
  to history.

The collector removes an entry only when it settles. So each such entry
held one of the domain's pending slots for good, and a session could fill
all 256 with retries that nothing ever answered. A ballot change voided
the evidence the collector had counted, and nothing asked for it again. A
command that had executed under the old ballot produced no evidence under
the new one and never settled. Evidence addressed to a closed remote
connection was dropped the same way.

### What changed

- **The voter says why.** The three refusals are answered with
  `ProtocolMessage::Refused { ballot, command, refusal }`, sent to the
  frontend that submitted, as any other evidence is.
  - `SubmissionRefusal::OtherFacts { accepted }`, `OtherCommand { bound }`
    and `Forgotten` name the three cases.
  - `OtherCommand` is sent only once the bound command's payload is
    durable here, since a binding a crash could still undo is no answer
    about the key.
  - Nothing is persisted for it. A collector that misses the reply asks
    again.
- **The collector settles on it** (`Collector::on_evidence`):
  - All three hold the entry for the record
    (`HoldReason::AwaitingRecord`). One voter's refusal is not the
    domain's decision: a minority voter that saw another presentation of
    the key first refuses a command a quorum goes on to execute (Codex
    review). The entry still settles from votes and a release as any
    other.
  - For `OtherFacts` and `Forgotten`, only the command's durable record
    can answer it. This node's record, the same one that already answers
    a caller's retry, settles it with nothing of the collector's own to
    corroborate it (`SettledFromRecord { corroborated: "record" }`).
  - For `OtherCommand`, the record that answers it is this node's record
    of the retry key bound to another command
    (`Collector::settle_conflict_from_record`, read in `coordd` through
    `settle::conflicts_for`). The domain executed that command under the
    key, and this one is rejected wherever it executes, with nothing
    mutated. So the entry ends with `REQUEST_IDENTITY_CONFLICT`
    (`corroborated: "other-command"`). The answer is not kept in the
    resolved window, so the command's own release, a rejection at its
    position, is never compared with it.
  - A refusal from a replica that is not a voter is not counted
    (`EvidenceError::NotAVoter`).
- **An entry holding neither half is asked for again.** A pending entry
  with neither the learning predicate nor the leader's release after
  `SOLICIT_AFTER_MILLIS` (5 s) is submitted to every voter again
  (`Collector::due_solicits`, woken for through `next_solicit`).
  - A voter answers a submission it holds by publishing its evidence
    again (task-c02's repair) or by saying why it refuses.
  - From the second time on, the record may settle the entry.
  - The entry keeps its submission until it settles for this. The
    delivery obligation still lets go of its copy once every voter has
    taken it.
- **A ballot change asks for every entry again at once**, and lets the
  record settle each (`Collector::reconfigure`). A command executed under
  the old ballot is then answered from this node's record under the new
  one.
- **coordd** sends the solicitations with the re-offers, on the same
  fan-out and the same offer report, counts them apart
  (`counts.solicited`), and wakes for the next one. Its record pass
  (`settle_from_records`) settles every entry the record may settle, as
  it did for half-held ones.
- **Unchanged.** What a voter accepts, and the evidence rules (review
  boundary). A command the collector holds nothing for, that no voter
  refused and that this node has not executed, is still asked for,
  never answered from nothing.

### Evidence

- `refused_retries_free_every_pending_slot` (`coord-collector`, `refusal`):
  256 retries fill every pending slot, and a new submission is refused
  for backpressure. Each is refused, half as a bound key and half under
  other facts, and settles. The domain then takes new work.
- `a_key_bound_to_another_request_ends_the_entry_with_a_conflict`,
  `other_facts_and_a_forgotten_duplicate_are_answered_from_the_record`,
  `a_refusal_from_a_stranger_is_not_counted`,
  `an_entry_holding_nothing_is_asked_for_again_then_settled_from_the_record`,
  `a_minority_voter_bound_to_another_request_does_not_end_the_entry`
  and `a_ballot_change_asks_for_every_entry_again` (same file): each
  refusal kind with its reply and settled entry, and the solicitation
  schedule.
- With real voters (`coord-daemon`, `repair`):
  - `a_retry_under_other_facts_is_answered_from_the_record`: a restarted
    frontend presents a command again under another receipt. Every
    voter refuses it and says why, and the entry settles with the first
    answer, with nothing executed twice.
  - `another_request_under_a_bound_key_ends_with_a_conflict`: every
    voter refuses another request under a bound key, the entry waits,
    and this node's record of the key, bound to the first command, ends
    it with a conflict.
  - `a_command_executed_under_a_changed_ballot_settles_under_the_new_one`:
    every frame to the collector is lost, the leader stops and a
    follower wins. The entry is asked for again at once and settles from
    the record under the new ballot.
  - All three fail without the voters' replies or without the
    ballot-change rule.
- The voter-side tests that asserted "no effect" for these refusals
  (`admission`, `follower`, `replay`) now assert the one reply, to the
  frontend only. A duplicate with its evidence still replays it, and
  nothing is replayed for other facts.

### What this does not cover

- Solicitation has its own budget of 16 destinations a turn, beside the
  re-offers' 16. After a ballot change with 256 entries pending on three
  voters, the entries are asked for again over 48 turns (256 × 3 / 16),
  not in one. That is negligible in wall-clock: after `reconfigure` every
  entry is due at once, the loop's deadline is already past, and the
  turns run back to back. It is a burst of up to 768 submission frames
  (review).
- The budget asks for an entry's voters all at once or not at all, so a
  configuration of more than 16 voters would never solicit. Moot at three
  or five voters (task-d31), and said beside the constant.
- `Pending.frame` now keeps every pending submission until it settles,
  bounded by `max_pending` × (`max_request` + 128 KiB): the same formula
  as `undelivered_budget`, so it is within the existing memory budget.
- The frozen collector trace gains the two new events (`VoterRefused`,
  `Solicited`), and the frozen fixture is unchanged: its scenario
  produces neither.

## The resource contract

task-d26, from the checklist review (items A2, B2, B6 and E5). The
configuration named limits for a request, a response, a session's
outstanding requests, the table and checkpoints, and nothing more. Several
structures grew with what arrived or with history rather than with a
stated bound, and several peaks were never counted. Design Section 13.1
now states the contract: a limit for each class of resource (memory,
durable protocol data, application data, a single message, each queue,
temporary files) and the admission rate. This change adds the bounds the
contract needed and a test for each.

### What changed

- **Installing a Sync is linear in its entries.** `advance_sync`
  rescanned every pending entry on each round of installation and again
  on every payload that arrived. A chain of 200 entries whose payloads
  arrived last-first took 60,100 examinations.
  - Each entry that cannot be installed now waits under the one command
    it waits on first: its own record or facts, or a dependency below
    ACCEPT.
  - The table notes every command whose record is created or moves
    while a Sync is pending (`CommandTable::watch_raises`,
    `take_raised`). Only the entries waiting on a noted command are
    examined again, whichever path moved it: a payload, a rebinding, an
    adoption, a commit, catch-up.
  - A Sync replaced or restored at boot is examined whole once.
- **A candidate assembles reports once a majority could be complete.**
  `Campaign::try_select` runs on every page and promise. Assembling
  copies every entry of every complete report and digests it again. At
  five voters, each page of the third report copied the second one whole.
  It now returns early, with nothing copied, until enough promising
  voters have every page of their report. A voter whose report announced
  more pages than the bound counts as having answered: otherwise the
  early return held a campaign whose voters were all past the bound
  short of failing on them by name (task-d24's `ReportPastPages`).
- **A Sync is encoded once.** `bounded_sync_update` cloned the selection
  to encode the message and again to encode the row. It now encodes the
  selection once. The frame's size is that encoding plus the Sync's tag,
  and the row carries the same bytes, because a record of one field
  encodes as that field.
- **Retry-key bindings go with their command.** Neither the leader nor
  the follower ever dropped a binding, and a boot rebuilt one for every
  payload row there was.
  - The history sweep now drops the bindings of forgotten commands, and
    a boot restores none for them.
  - A retry of a forgotten command is refused as `Forgotten` from the
    table's executed answer, as it was from its binding, and is never
    proposed again.
- **Frames being received have a node budget.** Each stream's reader was
  bounded by one frame of its class. Many streams at once each held one,
  so partly arrived frames were bounded only by how many streams a peer
  may open: 256 control streams of 4 MiB each.
  - `BudgetLimits::receive_bytes` (64 MiB, with the control reserve)
    now bounds them across every stream and connection.
  - A frame takes its whole length once its header is in, and waits for
    room before its payload is read. A stream therefore never holds part
    of a frame while waiting for the rest, and QUIC flow control holds
    the sender back meanwhile.
  - The wait counts against the frame deadline.
  - task-d171 changed this: a frame takes its length once it is whole,
    and what is still arriving is bounded by the connections' windows.
- **A historical read streams stored versions.** Building a view
  collected every stored version of every key in a historical range
  before choosing the one at the revision read. That is every obsolete
  version garbage collection had not reached yet.
  - Pages are now folded as they are read. A key's version is final, and
    charged to the view budget, when the scan moves to the next key.
  - The charge is the same as before, one row per key read, so the
    outcome is the same on every replica whatever each has collected.
- **Admission has a rate.** `limits.max_admitted_per_second`, default
  1,000, is enforced per frontend as a token bucket with a second's
  burst. A retry of an outstanding request takes nothing, and a refused
  request is answered `BACKPRESSURE` ("admission rate").
  - Catch-up executes up to 125 commands per durable batch, with the
    next page asked ahead while a page executes (task-d25), so the
    default leaves a returning voter most of its rate to gain on the
    domain with. The time it needs is then bounded by its gap.
  - The default is a design target and a ceiling, not a proved bound
    (review): the 64-per-10-ms rate it was set under was never measured, and
    task-d33's budget oracle is its check. It gates only client
    requests, after the session-busy check and before the pending
    insert; resolves, watches and held retries bypass it, and one bucket
    per frontend is shared by every session.
  - **It is close to binding now.** Five voters on one four-core host
    with three frontends sustain about 1,500 to 1,700 commands a second
    at 120 callers (#224, #225). The busiest frontend admits 630 to 770
    a second at the median and up to 977 in its busiest second. No
    throughput pair so far was refused (#224's and (e)'s counted no
    refused or unknown operation), but a faster build's will be. Review's
    stall runs, with a voter stopped under load, were (#228 review). Catch-up is
    measured now too: about 22 ms a page plus 0.28 ms a command, so a
    voter rejoining at full load with the relay executes about 1,600 a
    second at 64 a page and 2,200 at 125 (#98). That is not the margin
    the default was set with. Whether to change the limit or its default
    is the owner's decision; nothing here changes either.
  - **What a reading shows.** A refusal counts as refused at the
    admission stage, and an `admission` line with every metrics
    snapshot gives the frontend's rate and its refusals by why
    (`rate_limited`, `session_busy`, `other`, and `collection_bound` for
    a request the gate admitted and the collector's own bound then
    refused). The bench counts
    `BACKPRESSURE` as a refusal, `backpressure`, not as an unknown
    outcome. Every script in `scripts/bench` sets the rate explicitly
    (`ADMITTED_PER_SECOND`, default 1,000) and states it in its readings'
    labels.

### What this does not cover

- **The executed-history set and the tombstones.** The set holds one
  identity per command executed, which a Sync and a restart's guards ask
  about; `CommandTable.history` is inserted into at two sites and never
  removed from. Bounding it needs the quorum-safe floor below which no
  recovery can name a command. The plan now names the owners (review):
  task-d46 retires the in-memory history above the floor continuously,
  this set and the per-key tombstones with it; task-d27 owns every
  durable row of an executed command below the floor and disk headroom
  (#133). The task's long run, memory flat in history once admission
  stops, therefore waits on those two: every other structure here is
  flat in history already.
- **The callers' plane carries more than admissions** (review of
  task-d33). It carries this node's collector evidence too, so a fixed
  share of the loop for that plane (`PEER_BEFORE_API`) throttles answers
  along with new requests. Two shapes of fix: evidence to the collector
  on a lane with the peer plane's priority, or a per-turn budget that
  drains both planes. A follow-up of this contract, not yet owned.
- **`limits.max_response_bytes` is not wired to the planner.** The
  planner's response limit decides a replicated result, so it is schema,
  8 MiB on every replica; the setting is what this node buffers, and the
  capability check requires it to cover that.
- **Measured catch-up rate.** The admission default is set against the
  catch-up design rather than a measurement on the test host. task-d33's
  budget and progress oracles are where the two are held against each
  other.

### Evidence

- `a_sync_installs_in_time_linear_in_its_entries`: 200 chained entries,
  payloads last-first, at most 4 examinations an entry. The old scan
  fails it at 60,100.
- `a_campaign_assembles_its_reports_once_a_majority_is_held`: five
  voters, two reports paged two entries a page, one assembly.
- `the_largest_table_gives_a_sync_that_fits_a_row_and_a_frame` and
  `a_sync_past_its_row_refuses_the_campaign_by_name` now also check that
  the row is the record's and that the size named is the frame's.
- `bindings_are_bounded_by_the_commands_kept_not_by_history`: 400
  commands through a table of 32, bindings at most 192 on every voter
  and after a restart, and a retry of the first command not proposed
  again. Without the sweep, the leader held 400.
- `frames_being_received_hold_no_more_than_the_receive_budget`: six
  400 KiB frames half sent under a 1 MiB budget. At most 1 MiB is held,
  at least two frames are received side by side, and all six arrive.
- `admission_is_bounded_by_its_rate_and_a_retry_takes_nothing`: the
  burst, the refusal, a retry passing, the refill, and the cap on the
  refill.

## Three or five voters, and the source ballot's own fast set

task-d31, from the checklist review. The configuration validator accepted
epochs of one, two and four voters, while the design allows three or five
and has no fast quorum for two or four. Recovery computed the source
ballot's fast set with `c2_default` whatever the ballot ran under, while
`verify_ballot` accepts C1 or any valid C2 set. A ballot with another fast
set would therefore be recovered against the wrong one. Every production
path builds `c2_default` today, so the mismatch could not happen yet, and
this change keeps it from happening once one does not.

### What changed

- **Voter counts.** An epoch has three or five voters, or one for the
  single-voter test profile.
  - `GroupConfigurationV1::validate_shape` refuses two and four
    (`ConfigError::UnsupportedVoterCount`). That covers every genesis and
    handoff record the configuration chain takes.
  - `Membership::from_genesis`, which coordd places a node with, refuses
    them too (`MembershipError::UnsupportedVoterCount`,
    `supported_voter_count`).
  - `coord-harness` refuses `--voters 2` or `4` before provisioning
    anything.
- **One voter is the test profile.** A single-voter domain lets one
  process carry a request through consensus in a test, and no deployment
  survives the loss of its only voter.
  - coordd's `place` refuses one in a build without debug assertions,
    which is what ships, naming the profile. This is the same rule
    config.rs applies to its test-only switches.
  - Every existing single-voter test is a test build and runs as before:
    the 23 single-voter domains of `bins/coordd/tests/cli.rs` and the
    unit tests of `serve.rs`.
  - So coordd's test suite is debug-only: `cargo test --release -p
    coordd` fails those single-voter tests by design. No workflow runs
    it; the only release build is the Kubernetes certification, on three
    voters (review).
  - The single-voter domains of `coord-daemon`, `coord-consensus`,
    `coord-collector` and `coord-checkpoint` tests are built from the
    libraries, never through coordd's placement, and are unaffected.
- **The source ballot's fast set.** `recovery::select_from` takes the
  configuration each source ballot ran under, where the candidate knows
  it, and applies the possible-fast rule to that ballot's fast set.
  - A configuration of another ballot, epoch or voter set is not taken for
    the source's.
  - Unknown, the default rule applies, as before.
  - A campaign knows the configuration its candidate ran under
    (`Campaign::knowing`). That ballot is the likeliest source of the
    selection.
  - The wiring of `Campaign::knowing` has no behavioural test, and none
    is possible yet: `activate` always builds `c2_default`, so no
    production ballot runs another fast set before task-m01. The rule
    itself is tested on `select_from` (review).
  - The C1 rule cannot qualify two values: it needs `fast_size −
    unreported` agreeing reports, and twice that exceeds the reports
    whenever there are more than `2n − 2·fast_size`, which holds for
    three voters with a fast set of three and five with four.
- **A resize is 3 → 5 in one handoff.** Refusing four voters means no
  epoch passes through four, which matches task-d41's equal-count
  replacement: a voter is replaced, and the count changes only by a
  handoff that goes straight from three to five (review).
- **Tests that used unsupported counts** now use a supported one:
  - the catalog tests move from two voters to three;
  - the fabricated-handoff case changes a voter's incarnation instead of
    dropping a voter;
  - the second genesis manifest has five voters instead of four.

### Evidence

- `possible_fast_decisions_follow_the_source_ballots_own_fast_set`
  (`coord-consensus`, `model`): with the source ballot's own fast set
  {r0, r2}, r2's pre-acceptance is kept as a possible fast decision. The
  default set, {r0, r1}, re-proposes it, and a configuration of another
  ballot is ignored.
- `a_manifest_of_two_or_four_voters_is_refused` (`coord-membership`,
  `catalog`) and the two new cases in `coord-types`' `config_v1`
  validation table.
- `a_single_voter_domain_is_refused_by_a_release_build` (`coordd`
  unit): a test build runs one voter, a release build refuses it by
  name, and three and five run in either.

## What a client is told of its outcome

task-d23. Three answers told a client less than the domain knew, or
something else:
- **A withheld result read as not admitted.** The output gate answered
  `NOT_ADMITTED` when it would not disclose an executed command's
  result, and so did `coordd`'s answer from the retained record. The SDK
  maps `NOT_ADMITTED` to a definite failure and throws its credential
  away, so a write that happened was reported as one that did not.
- **A resolve read only the collector's memory.** An outcome evicted
  from the resolved window, or asked of a frontend that never saw the
  request, was `Unknown` while the node held the executed record.
- **`Unknown` was final in the SDK.** `retry()` after it replayed the
  stored `Unknown` and sent nothing.

What changed:
- **Two appended codes.**
  - `OUTPUT_WITHHELD` (`0x0007`): the command executed and its result
    is not disclosed. The gate's denials use it, and so does the
    retained-record answer: for a result the session may not read, and
    for a session that may no longer execute when the retry row shows
    the command executed. A session that may not execute, with nothing
    executed, is still `NOT_ADMITTED`, as is every refusal at the door.
  - `RESULT_RETIRED` (`0x0008`): the sequence is at or below its client
    instance's retirement floor, and no result is kept.
- **A resolve asks the durable record first.** A `ResolveRequest` names
  no request, and a result is gated against the request it answers, so
  `coordd` reads the request from its payload row for the command. It
  takes only a row under the invocation's own retry key whose request
  derives the command's identity again.
  - The executed result goes out through the output gate, as a
    retained answer to a request does.
  - Without the payload row nothing is handed out, and the collector
    answers from its memory.
  - Past the floor the answer is `RESULT_RETIRED`, which needs no
    request.
  - A session that is retired, or whose trust rule is disabled, is
    answered `NoSession` before `retry::resolve` reads its floor, and
    retirement deleted the retry rows the floor covers. The floor row
    stays, so a resolve at or below it is answered `RESULT_RETIRED` from
    that row, not left to a collector that may have evicted the outcome
    (Codex on #128).
- **The SDK** gains `Outcome::Withheld` and `Outcome::Retired`, both
  final. Neither invalidates the credential, and `retry()` replays them
  without sending. `retry()` after `Unknown` submits the same invocation
  again, same identity and same bytes, and the domain answers it from
  its record where it executed. The Go adapter already sent the
  identical request again after `Unknown`. It maps `0x0007` to
  `PermissionDenied` with its own message and `0x0008` to `DataLoss`.

Tests:
- `coordd` (`a_caller_bound_on_a_node_that_is_behind_is_admitted_not_refused`,
  extended). A resolve through a frontend that never saw the request
  returns the executed result from the record. Without the payload row
  it is left to the collector. Past the floor it is retired. With the
  session retired, a request and a resolve of an executed command are
  withheld, never not admitted.
- `coord-sdk`: `a_retry_after_unknown_submits_the_same_invocation_again`
  and `a_withheld_result_and_a_retired_one_are_their_own_outcomes`.
- `coord-session`: every gate denial the binding tests check is now
  `OUTPUT_WITHHELD`. A foreign session's request, refused at the door,
  is still `NOT_ADMITTED`.

Residual: a resolve of an executed command whose payload row this node
no longer keeps is answered from the collector's memory, `Unknown` when
that is gone too. The client's next step is the same either way:
submitting the invocation again reaches the retained record with the
request in hand.

## The failure and obligation contract

task-d29. Design Section 5.5 indexes, in one place, what may fail, what
each of the eight transitions leaves owed, and who owes it. Each of the
thirteen obligations has an owner, a trigger, an escalation, and named
tests in which that owner acts after the fault the row covers. The
section ends with the conditional argument for why the work completes.

- **Checklist gaps it closes.** A1: the failure model. A3: the
  transitions, and retirement for bindings and the collector window.
  A5: an owner and escalation for every obligation, where task-d22 gave
  refused entries theirs. B9: the argument. G1: retirement justified by
  what can still ask, not by recency alone.
- **Two rows are narrower than their obligation.**
  - O10: a voter behind a floor that moved on is refused what it cannot
    prove, and bringing it back is task-d32.
  - O11: a failed barrier stopping a running voter is shown on the
    journal, the engine and the composed node, not inside a domain.
    Mixed-fault qualification covers it there.
- **The harness refusal (G5).**
  - The certification harness initialized any node directory without
    state, so a voter whose disk was wiped came back as an empty voter
    under its old identity. Section 5.4 forbids exactly that.
  - `initialize_node` now writes an `initialized` marker next to the
    state it created. A marker without state is `RunError::StateLost`,
    and nothing is initialized. A directory with state and no marker
    gets the marker, so directories created before this change keep
    working.
  - `a_voter_whose_state_is_gone_is_refused_not_initialized_again`
    drives it with a stand-in `coordd`.
  - The marker lives in the node's bundle, so it goes when the whole
    bundle does. A bundle copied again from the provisioning host then
    has neither state nor marker, exactly like one that never ran, and
    `coord-harness start` initialized it (Codex review on #129). A start
    now never initializes: `resume_node` refuses a voter without state as
    `RunError::NotInitialized` and runs nothing, and only
    `coord-harness start --init`, which the runbook reserves for a voter's
    first start, runs `initialize_node`. The harness cannot tell the two
    bundles apart, so the operator's intent is the evidence, as with
    `coordd init` itself. `a_start_never_initializes_a_voter_without_state`
    covers the refusal. `multi-host-local.sh` and the `multi_host` tests
    start each voter with `--init` once and restart it without.
  - A partial `coordd init` that leaves a `state/` directory still reads
    as initialized on the next start. That predates this task and is
    recorded, not fixed here (review).
- **From review of the contract.** O14, leader establishment, is a row
  of its own, since Step 2 of the liveness argument rests on it, and
  Step 2 now states the two conditions the code supplies: a promise
  counts as a leader only until the ceiling, and a campaign still under
  way at the ceiling is replaced. O1 cites the re-dial trigger's test,
  O6 the payload asks a peer never answers, and O12 the one test of a
  stop surviving restart; the rest of that is task-d13's. O10's two
  owed halves are named: task-d27's second part for the stop, task-d32
  for the return.

## What the simulator's budget and progress oracles found

task-d33 gives the protocol simulator two new oracles. One checks each
node's resource budgets every step. The other stops the faults and gives
the domain a bounded number of synchronous rounds to settle everything it
admitted. Built as the plan asked, with no production change beyond hooks,
they failed on the tree as it stood. The fixes are here, each with a unit
test that fails without it; the oracles and the new rows follow on top.
Seeds are `row, voters, seed` of `protocol_sim`.

### Safety: what a selection keeps as possibly learned fast

Five of these were two dependency sets for one command: the frontend
learned it fast, and a later selection re-proposed it with other
dependencies. One was `IncompatibleAccepted`.

- **An ancestor pre-accepted on the member's own path** (14,3,10). The
  candidate check dropped a command whose member held an adopted ancestor
  under another path than the leader's. A leader synchronization re-bases
  the member's log after that ancestor, while its record keeps the path it
  was pre-accepted with. So a member whose path for the candidate is the
  leader's can hold an ancestor under another path, and that is no
  evidence either way. Only the order counts: the ancestor is in the
  member's closure.
  `a_candidate_is_kept_when_its_member_pre_accepted_an_ancestor_on_its_own_path`.
- **A held command before one the member retired** (14,3,79; also 12,3,9).
  The member's closure of the candidate stops at a command it executed and
  retired. A conflicting command it still holds, which the selection orders
  before the retired one, was in neither the closure nor after the
  candidate, so the candidate was dropped. That command was executed there
  before the retired one, so before the candidate. The rule that already
  covered such a command when the member no longer held it
  (`forgotten_before`, task-d34) now covers it held too.
  `a_candidate_is_kept_when_a_held_command_precedes_one_its_member_retired`.
- **A dependency no ballot decided** (4,3,85; 10,3,31). The leader
  proposes x with the dependencies it knows, decided or not, and a fast
  quorum decides x with them. In 4,3,85 the source leader had re-proposed
  f, and no quorum accepted it; in 10,3,31, d was accepted by the leader
  alone. The rule that every command of the candidate's closure be
  decided, from task-28, dropped x. An undecided command in that closure
  no longer does, when x's own dependencies, followed through what the
  selection keeps (and past an undecided command, through the member's
  record of it), reach it: the selection re-proposes it and orders x
  after it (task-d34's re-proposal chain).
  `a_candidate_is_kept_over_a_dependency_a_sync_demoted`.
- **A member's stale record of an undecided command** (10,3,31). The
  source leader accepted d after an adopted command a, while the member
  kept its own pre-acceptance of d, which names nothing. Walked over the
  member's records, x's closure missed a, and x was dropped. A candidate
  that follows a command this selection re-proposes now counts as ordered
  after an adopted command that follows no re-proposal itself: the
  re-proposals are chained after the recovered order, and x after them.
  An adopted command that waits on a re-proposal too counts only if x's
  own dependencies, through what the selection keeps, reach it; else only
  a command with no conflict passes. Counting every adopted command kept
  a candidate that no ballot decided (2,3,3), and two conflicting commands
  then followed the same re-proposal unordered. Reading the member's
  records for such a command did the same (3,3,70; 1,5,14): the order
  they give runs through the undecided command, which is re-proposed under
  other dependencies.
  `a_candidate_after_an_undecided_command_is_kept_over_the_members_stale_record`,
  `a_candidate_is_not_ordered_after_an_adopted_command_that_waits_on_the_same_reproposal`.
- **A dependency the member retired past its window** (12,3,9, once
  retirement went in execution order, below). x was decided fast after
  f, which the member had executed and retired longer ago than its report
  names, so no report held f and the rule that x's closure be decided
  dropped x. A member at the source ballot has released nothing (only a
  later Sync releases) and pre-accepts only after commands it holds, so a
  command in its closure that it no longer holds is history there, before
  x. `a_candidate_after_a_command_its_member_retired_past_the_window_is_kept`.
- **A candidate judged before the one it follows was dropped** (10,3,31,
  in the other order). The rule dropped candidates one at a time, in the
  order their identities sort. x, judged while d was still a candidate,
  failed on the member's stale record of d and was dropped for good; d
  was dropped after it, and x would then have passed. Each pass now
  judges every candidate against the same set and drops first the
  failing ones that follow no other failing candidate; a set of failing
  candidates that all follow one another goes together. The test above
  runs both orders.
- **An adopted command ordered after a candidate through another
  candidate** (#130 review). With x a candidate after w, y a candidate
  after x and a adopted after y, the rule asked whether the selection
  orders a after x through the adopted entries alone. It stopped at y and
  judged x against a as if a came first, and x was dropped with y after
  it. It now follows the dependencies of the candidates still kept too: a
  kept candidate is selected with the dependencies it was reported with,
  and each pass judges every candidate against the candidates that pass
  keeps, so the order read through one is the order the selection ends
  with. `a_command_adopted_after_a_candidate_follows_what_that_candidate_follows`.
- **A member's order read through its stale record of a decided
  command** (10,5,67, found under #131's oracles). The member had
  pre-accepted d after a, and c after d; the selection committed d after
  w and adopted a after d. Over the member's records, c's closure reached
  a through d, so a passed as ordered before c. But d executes after w,
  not after a: the selection kept c after d beside a after d, two
  commands of one key that neither orders, and two voters executed them
  in different orders. Whether an adopted command precedes the candidate
  is now read over the member's records except through a command the
  selection holds, which is followed by the selection's dependencies. The
  member's own closure stays the evidence of its path, for the rule that
  the candidate's closure be decided: a stale record there still shows
  that the member's path is not the leader's.
  `a_candidate_is_not_ordered_after_an_adopted_command_through_a_stale_record`.
- **A report that overlaid its selection on a decision** (5,3,39). A voter
  synchronized at a selection holding x at ACCEPT then pulled x's decision
  of a later ballot, with other dependencies. Its report overlaid the
  selection on the record and, since x was executed, reported the
  selection's acceptance as its commit. The next selection found two
  decisions of x. The overlay now leaves out a command the replica has
  committed under other dependencies than the selection's.
  `a_pulled_decision_is_reported_over_the_selection_the_voter_held`
  (`catch_up`).
- **A report that left out a commit its own selection made** (2,3,12).
  Leaving out every committed command was too wide. Installing a
  selection commits its committed entries in the table at once. The
  ledger keeps the record from before the Sync until the installation's
  row is durable. A deposed candidate promised the next ballot in that
  window and reported the pre-acceptance at the ballot its own selection
  had established. The next selection re-proposed two commands it had
  committed, and chained a third after one of them: two decisions at one
  position. A command committed under the selection's own dependencies is
  overlaid again.
  `a_report_takes_a_committed_selection_over_an_installation_still_in_flight`.

### Safety: an executed command taken again as new work

- **A retired command under an unbound key** (14,3,0, found once the
  progress oracle re-offered what its collector could not yet answer,
  #131 review). A voter that executed two presentations under one retry
  key, the second as the identity refusal, restarted into a tie and left
  the key unbound. A reclaim then retired the command inside the window.
  A re-offer of it found no binding, no record and a command not yet
  `forgotten`, so the leader initialized it as new work and proposed it:
  the frontend learned it a second time, after other dependencies.
  Admission now refuses every command the table retired, forgotten or
  inside the window (`CommandTable::retired`), as `Forgotten`, on the
  leader and the follower alike.
  `an_executed_command_retired_with_its_key_unbound_is_not_taken_again`,
  which fails on either path with its guard reverted.

### Safety: an order the new leader forked

- **An entry after a command the leader committed** (4,3,11 of task-d30's
  row 4; it showed only once a voter the campaign missed could join the
  ballot). The selection re-proposed r, which the new leader had already
  committed, and carried x accepted after r. An entry after a re-proposed
  command waits for that command's re-proposal (task-d34), but a
  committed command is not proposed again. So x was never proposed, and
  the re-proposals chained after r without it: two branches of one key's
  order. The voters that held both commits executed them in one order.
  The late voter had only one of them committed, and executed it first.
  An entry now waits only on a re-proposed command the leader has not
  committed. `an_entry_after_a_command_the_leader_committed_is_in_the_chain`.

### Safety: a report that left out what its replica had just executed

- **Retirement in identity order** (3,3,22). A deposed leader reclaimed
  more executed records at once than the window its report names: records
  let in past the table's capacity, and a recovery's reserve, make that
  possible. They retired in the order their identities sort, so a command
  it had executed a moment before went into the window and out of it in
  the same reclaim, and its report left it out as history. The candidate,
  far behind, still held it pre-accepted, re-proposed it, and the voters
  executed two decisions of one command. A replica refuses a candidate
  behind it only once it has executed a table's capacity of commands
  past it (task-d10), and the window has to count the same thing: a
  reclaim now retires in the order the commands executed.
  `a_reclaim_retires_in_the_order_commands_executed` (`graph`).

### Progress: work admitted and never finished

- **A command a candidate took in after cutting its report** (5,3,3; also
  5,3,9, 4,3,3 and 12,3,7). A proposal's payload arrived while its holder
  campaigned. It was pre-accepted and fenced from any acknowledgement, and
  it is in no selection of that campaign. Every retry then found it
  initialized and was answered as a duplicate, so nothing ever proposed
  it. The leader the candidate becomes now proposes what arrived after its
  own report (`RecoveredState::arrived`) after the recovered order.
  `a_command_a_candidate_took_in_after_its_report_is_proposed_when_it_leads`.
- **An identity bound to another presentation** (14,3,5 and 14,3,3; also
  14,5,3 and 14,5,4). A follower that took one request under a retry key
  first refused, as an identity conflict, the payload of the leader's
  proposal of another request under the same key. The proposal, and
  everything after it, waited for ever. The same happened to a campaign's
  own selection. First presentation wins at the leader: a payload fetched
  for a proposal, a Sync entry or the campaign's selection now takes the
  binding over. `a_follower_takes_the_leaders_presentation_of_an_identity_it_bound_otherwise`.
  Both payload rows stay under the key, so a restart binds the key to the
  command the table holds furthest along, and leaves a tie unbound for
  the next exact presentation to bind; it used to bind whichever command
  sorted last.
  `a_binding_taken_over_for_the_leaders_presentation_survives_a_restart`.
  A takeover removes a binding whatever phase its command is at, so
  consensus can decide a second presentation under a key whose first
  already executed: at three voters, A took d first, the leader's c
  displaced it and executed, the leader died, A's report re-proposed d,
  and C's takeover displaced k→c for d's payload. What keeps "at most the
  first presentation" is the retry row at execution: `retry::admit`
  finds the key's record naming c and answers `Conflict`, so d executes
  as the identity refusal (`RetryConflict`, the outcome task-d22
  settles on). The cost is a decided-then-refused command. Displacing
  only a binding whose command is below COMMIT, and skipping such a
  re-proposal, would save that round and is left for later: the refusal
  at execution is the guarantee either way. A tie left unbound after a
  restart likewise admits a third payload under the key as a new command
  (it used to be refused as `OtherCommand`), which the retry row refuses
  at execution the same way. It must not admit either executed
  presentation again, which the next section's guard ensures.
- **A release that missed a row in flight** (4,5,6). A Sync deleted the
  row of a command it released only if the row was already durable. The
  installation of an earlier Sync's entry, written after the release was
  decided, became durable beside the marker. Every later report named that
  acceptance, as a dependency no selection carried, and every campaign
  stopped as `Behind`. The deletion now follows a row still in flight
  (`DurableLedger::written`). That the deletion lands after the write it
  follows rests on journal sequence numbers following submission order:
  the journaled store queues a domain's submissions first in, first out
  and numbers their records in that order.
  `a_released_command_whose_row_was_in_flight_is_not_reported`.
- **A candidate with a full table.** It refused, for backpressure, the
  payloads its own selection waited on. A domain whose voters all held
  full tables elected no one. Those payloads enter a full table, as a
  Sync's entries do (task-d24), while the selection is unbound. The
  review of task-d24 found the same refusal and fixed it there first
  ("Recovering a capped Sync"); this is the condition kept.
  `a_candidate_with_a_full_table_takes_its_selections_payloads`.
- **A campaign superseded by a promise.** A voter's own campaign for a
  lower ballot went on standing in for a campaign in progress after it
  promised another voter's, and a voter holding one takes no catch-up
  page. It is dropped. `a_campaign_superseded_by_a_promise_is_dropped`.
- **History to fetch after a promise.** A voter that promised a leader
  ahead of it held nothing unexecuted and asked for nothing. It now
  counts the leader's frontier as history to fetch.
  `a_promise_to_a_leader_ahead_leaves_history_to_fetch`.
- **A voter the campaign missed.** A voter cut off while the campaign ran
  never heard of the new ballot. The leader's proposals were foreign to
  it, and a quiet domain sent it nothing at all. The leader's re-send now
  asks every voter that has not voted in its ballot, and answers a late
  promise with its Sync. A voter that promised and has not synchronized
  answers the ask with its promise again, so a lost Sync is sent again.
  A voter the campaign heard from is not counted either (#130 review):
  its Sync is one unacknowledged frame, and counted as following at the
  campaign it was never asked again if that frame was lost. The leader
  counts only itself until a voter votes in its ballot. A voter that
  installed the Sync with nothing to vote on yet ignores the ask instead
  of refusing it, so a quiet domain costs one `NewLeader` per idle voter
  per re-send tick until the first command. A promise is not repeated
  while a higher one is in flight: that promise voids it. (A Sync that
  answers a repeated promise is already held behind a higher promise in
  flight, `on_sync`, task-d18.)
  `a_voter_the_campaign_missed_is_prepared_by_the_leader_and_follows`,
  `a_late_voter_whose_sync_was_lost_is_sent_it_again`,
  `a_campaign_time_voter_whose_sync_was_lost_is_sent_it_again`,
  `a_promise_is_not_repeated_below_one_in_flight` (`ballot`).
- **A donor that served only its own ballot.** A voter refused as behind
  asks for history at the ballot it last synchronized. Donors answered only
  at their own, so it stayed behind. `coordd` now serves any ballot of the
  epoch at or before the donor's own (`Machine::synchronized_at_or_after`).
  `a_donor_serves_a_voter_at_an_earlier_ballot` (`coord-daemon`).
- **A campaign that assembled on every message.** It re-assembled every
  complete report on every page, promise and payload, and got the same
  wait at a cost that grew with the reports. It now assembles again only
  when another report completed or something it waits on arrived.
  `a_waiting_campaign_assembles_again_only_when_something_moved`.

### Evidence

- Each test above fails with its fix reverted and passes with it.
- `cargo test --workspace`, clippy with `-D warnings`, `cargo fmt` and the
  docs check are clean.
- The oracles and rows that found these are the next change (task-d33).
  With every fix here, its rows 1 to 14 run clean at 100 seeds per row
  and size, three and five voters (2,000 runs).

## Budgets and progress after healing, in the simulator

task-d33 adds two oracles to task-d30's simulator: a budget oracle and a
progress oracle. It also adds the failure-test matrix rows that exercise
them. What the oracles found on the tree as it stood is fixed in the change
below this one ("What the simulator's budget and progress oracles found").

### The budget oracle

After every step, every limit of the resource contract (design Section
13.1) that the machines hold is checked at its peak. Capacity is 32, and
`max_report_entries` is the report bound of task-d20.

- **Table.**
  - Records never exceed capacity plus the most entries (and
    re-proposals) of any one Sync the node was given, its own selection
    included, plus the most commands of any one catch-up page it was
    given: both enter a full table. The most is kept across restarts:
    the table reloads the rows earlier recovery work wrote, while the
    Sync row that brought them may have gone. The bound used to be five reports' worth of
    entries, eleven times the capacity, which caught nothing short of a
    runaway (#131 review).
  - A fresh admission never lands past the reserve.
  - Tombstones never exceed capacity plus the conservative keys.
- **Ledger and bindings.** Durable records and retry-key bindings never
  exceed six tables while the live records fit the table. The history
  sweep (task-d26) keeps the live table and the retirement window, and
  after a sweep that kept no more than that the next runs once they
  pass four; the peak is those four, the live table, and the retirement
  window. A voter behind keeps more live records than that. Its next
  sweep runs once the records added and the commands executed since the
  last come to half of what it kept (task-d110), so it holds at most
  half again what that sweep kept, sweeps at a cost of about three
  records per record added or command executed, and comes back under
  six tables as it executes its backlog.
- **Held proposals.** Never more than `HELD_PROPOSAL_SLACK` tables.
- **Campaigns.**
  - Report pages held never exceed what the promising voters' reports
    fill.
  - Assemblies never exceed the promises that could complete a majority,
    plus the payloads and executions that arrived while the selection
    waited (`Campaign::supply_moves`).
- **Syncs.**
  - A Sync never carries more than five reports' worth of entries.
  - The entries examined while installing one never exceed four times the
    Sync's size (task-d26).
- **Frames and journal records.** A frame is at most 4 MiB. A journal
  record is at most 4,096 updates and 4 MiB, counted as the journal
  admits a batch: sixteen bytes more per update, 64 per batch and 512 for
  the record's header. At capacity 32 with one-byte keys neither bound is
  approached: both checks are vacuous at this scale, and there for a
  larger one.

### The progress oracle

After the fault schedule, the faults stop and admission pauses:
- every node restarts, the live ones too, so what the domain settles
  from there it settles from durable rows, not from tables and journal
  writes a restart would discard;
- nothing is lost, duplicated or held back;
- campaigns happen only as `coordd`'s election makes them, with per-voter
  backoff and jitter;
- the donor rule and pacer of catch-up are `coordd`'s.

The domain then runs in synchronous rounds, and has 400 of them to reach a
leader, with every admitted command settled, every decision the frontend
learned or a voter executed in the one order, and every voter at the same
execution position with nothing left it could execute. A decision learned
from a durable majority that the next selection dropped fails the second.
- **Settled** is what the collector can answer, from what it received:
  - the decision, learned from the evidence; or
  - the record of its own node, once the entry is one only the record
    answers. It becomes one when the collector asks for it again, or a
    voter refuses it as `Forgotten` or as bound to another command, as
    `Collector::half_established` has it. `coordd` then settles it from
    its node's executed rows, or as a conflict when those rows bind the key
    to another command that executed.
  Each command's collector is on the node that took the caller's request.
  What the simulator knows another node executed answers nothing (#131
  review: it used to count, so a voter that ignored or wrongly refused a
  re-offer would have passed).
- **Re-offers.** Every eight rounds the frontend offers what has not
  settled again (Section 5.5, O1).
- **Campaigns.** A campaign that a majority holds, whose promisers
  neither restarted nor promised another ballot, must complete within 48
  rounds (task-d28's re-ask).

### The rows

- **Row 5.** Client or collector dies mid-dissemination.
  - Admissions reach a few nodes.
  - The collector restarts and forgets what it counted.
  - The client presents the command again to a few more.
- **Row 9.** Repeated interrupted elections.
  - Frequent campaigns, and a candidate crashed while it campaigns.
  - History long enough to pass the sweeps, so a budget that grows with
    ballots or with history shows.
  - While healing, each voter's first report page to each campaign is
    lost once. The faults have stopped otherwise, so a campaign completes
    within the ceiling only if it asks for a lost page again.
- **Row 12.** Loss beyond the repair-cache window. Most evidence to the
  frontend is lost, so a command settles from the record of its execution
  or not at all.
- **Row 14.** Lost responses and retries under one identity.
  - Evidence to the frontend is lost.
  - Commands are presented again, some with another payload under the
    same retry key.

Each runs at three and five voters, beside task-d30's rows 1 to 4 and 10.

Healing restarts every node; a leader it takes down is not counted as a
leader crash of the schedule's, so row 1's check that its schedule
crashed a leader still means something.

### What the oracles catch

Each of the four earlier fixes the task names was taken out, and the rows
run at their default seeds:

| Taken out | Caught by |
| --- | --- |
| task-d22: refusals said to the frontend | Row 14, every seed at three voters: not healed, the retries under a bound key never settled. |
| task-d28: a lost report page asked for again | Row 9, most seeds at three and five voters: a campaign a majority held did not complete within the ceiling. |
| task-d24: the table's recovery reserve | Row 14, every seed: a fresh admission landed in the reserve. |
| task-d26: the history sweep | Row 9, every seed: the ledger and the bindings went past their budget. |

Before the page loss while healing, taking out task-d28's re-ask was
caught by no row: healing starts no campaign that has lost a page, and
the campaigns of the faulty phase were superseded before the ceiling.

Counting only what the collector received also found a safety bug. Once
executed commands it had not answered were re-offered, row 14 at three
voters, seed 0, had a leader take one of them again as new work. The
leader had retired it inside the window with its key left unbound. The
fix, `CommandTable::retired`, is in the findings change.

### Diagnostics

- `PROTOCOL_SIM_WATCH=<4 hex digits>` traces one command.
  - What each report said of it when a campaign decided, and whether the
    selection kept it.
  - The same when a campaign ended without deciding.
  - With `PROTOCOL_SIM_WATCH_ALL=1`, every report and the selection.
- `PROTOCOL_SIM_WATCH_PHASE=<4 hex digits>` traces every change of one
  command's phase or dependencies at each node.
- `PROTOCOL_SIM_TRACE_LINES` sizes the trace kept (4,000 lines by default).
- A heal failure names each unsettled command's phase at every node.

### Evidence

- Every row passes 100 seeds at three and five voters
  (`PROTOCOL_SIM_SEEDS=100`, about 17 minutes); 12 seeds by default.
- The seventeen seeds that failed on the way, under the oracles or as
  the recovery rule was narrowed, are kept in
  `fixtures/protocol_sim/seeds.json` and replayed by default.

## The applier's lowerings and the protocol's barriers

Found while planning task-d27, whose floor batches go through the same
store as the protocol's and the application's.

- **Two allocators, one sequence.** The protocol machine and the applier
  each allocated barriers for the same boot, both from one, and a store
  tells barriers apart only by that sequence. A lowering takes one batch
  per domain. So when a vote was still queued under the sequence the
  applier issued next, the vote's `Materialized` completed the command:
  it was reported applied while its own batch was still queued. A
  catch-up window, one protocol barrier for many commands, lets the
  application's count reach the protocol's. The applier now takes the
  upper half of the sequences (`APPLICATION_BARRIERS`), and a protocol
  allocator stops short of it.
- **What the applier lowered for others was dropped.** Completing a
  command lowers whatever is queued, and reconciling settles whatever
  was uncertain, the protocol's batches with the application's. Both
  outcomes were thrown away, so a vote or promise made durable there
  never released the send waiting on it, until a new ballot or a
  restart. The applier now keeps those facts (`Applier::take_foreign`),
  and the node hands them to the outbox and the machine right after the
  command's own outcome, then releases what they made durable. After,
  not before, and that is an observation, not a mechanism: `applied`
  depends on none of those facts, so the order is safe, but delivered
  ahead of the outcome, under load a lagging voter's callers went
  unanswered in
  `a_replica_that_falls_behind_catches_up_without_starving_its_own_catch_up`
  (18 of 24 runs, four at a time on four cores, against 3 of 16 on the
  base and 4 of 24 with them delivered after), and why is not
  established. See the open item below.
- **Only a shared applier keeps them.** A node calls
  `Applier::share_foreign`; an applier that stands alone (coordctl,
  coord-login, coord-sts, the kine tests) keeps none of those facts,
  since nothing would ever take them and it would hold every one for
  its whole life. `an_applier_standing_alone_keeps_no_other_batchs_facts`
  (coord-storage, `composed`) fails with them kept.
- **An uncertain append waited for a command.** The node surfaced an
  indeterminate lowering as a failed round and never reconciled it. The
  domain then refused every protocol batch as not ready, and only the
  applier's reconcile, when a command next executed, cleared it: on a
  follower whose next command waited on the very vote that append
  carried, nothing did. The node now reconciles at once, as the applier
  does, and fails the round only if the outcome is still unknown.
- Tests: `a_protocol_batch_lowered_by_an_application_is_neither_taken_for_it_nor_lost`
  (coord-storage, `composed`) fails with the allocator shared ("the
  command's batch is queued") and with the facts dropped ("the vote's
  durability was dropped");
  `a_vote_whose_append_ended_uncertain_is_reconciled_and_released`
  (coord-daemon, `node`) fails without the node's reconcile ("group
  outcome indeterminate").

### Open: a result the leader executed while not leading

`Leader::applied` releases a result only `if self.is_leading() &&
!released`, and nothing retries a release it skipped. A command that
executes while the leader's promise row is in flight is then never
answered by this node: the collector's re-solicitation re-publishes the
voters' evidence, not the leader's release, so its caller waits out its
timeout. This is the likeliest reason the delivery order above matters,
and the likeliest cause of the base's own 3 of 16 loaded failures of
`a_replica_that_falls_behind_...`, which are a liveness gap independent
of the barrier change, not an accepted flake. Before the order is
written down as a mechanism: count, per apply, the facts delivered and
the results `applied` did not release because the leader was not
leading, reproduce the loaded failures with those counts, and root-cause
them.

Also open, pre-existing and now leaned on: after `JournalUncertain →
Present`, a record sits in `pending` unmaterialized until the next
flush, and the applier's loop can meet `StaleBase → Replan` up to eight
times and return `Diverged` (`apply.rs`). Trimming under task-d27 relies
on the reconcile, so this is settled before the trim lands.

## Agreeing a forgetting floor in coordd

task-d27's first part: the voters agree a floor, and nothing is
forgotten below it yet. Trimming, the behind-floor stop and reclaiming
sessions and retry records by an executed command come after it. Off by
default (`[floor] enabled = false`).

- **A common boundary.** A floor needs a majority promising the same
  checkpoint, so every voter exports at the same positions: every
  `FLOOR_INTERVAL` (4,096) executed positions, right after the command
  at that position is applied. `Applier::apply` returns only once the
  command's own batch is readable, and nothing but a command moves the
  execution frontier, so the export is at exactly that position. Voters
  that executed the same commands produce the same root; in the
  three-voter test all three do. The interval is the schema's, not a
  setting: a boundary derived from each voter's own setting would agree
  only by coincidence. It moves into replicated policy with the
  intervals.
- **Durable before told.** The image is kept first (`SharedImageStore`:
  verified from its encoded chunks, written to a pending directory,
  synced, renamed into place). Then the readiness row is journaled
  through `record_readiness`, which refuses a promise that goes back or
  competes. The `FloorReadiness` message waits in the outbox on that
  row's barrier, like any vote. The floor's batches take barriers from a
  third sequence space (`RUNTIME_BARRIERS`), so the applier hands their
  facts on rather than keeping them as its own.
- **A peer's promise is its own.** A readiness is taken only from the
  voter it names, over that voter's authenticated link, and recorded
  through the same rules. It is also checked against the promise held
  in memory, because the row that would refuse it may still be in the
  journal and not yet in the view.
- **Activation.** When a majority's promises name one checkpoint, the
  certificate (`ActivatedFloorV1`) is journaled on each voter that holds
  them. `TrimmedFloorV1`, the fence before deletions, is not published:
  nothing is deleted yet. A restart reads back the promises and the
  certificate, so a voter neither promises below itself nor forgets a
  floor.
- **The epoch a floor is agreed in** is the one its checkpoints name:
  the configuration the store's frontier was reached under. Until a
  reconfiguration executes, that is the initial one, whatever the
  membership's epoch, as it is for every record the journal stamps
  (`Persistence::follow_ballot`). Agreed in the membership's epoch, every
  promise was refused as an origin mismatch.
- **Disk.** Before an export, the images' filesystem must have
  `headroom_bytes` free (1 GiB by default) beyond the last image's size,
  read with `rustix::fs::statvfs`. Short of it, the boundary is refused
  and said so, and no promise is made. Only images a standing promise
  names are kept: this voter's latest, and the activated floor's.
- **An image outlives the rows that name it.** A new promise or
  activation supersedes older images, but until its batch is durable
  the older rows are what a crash leaves. So superseded images are
  reclaimed only once the outbox reports the superseding batch durable
  (`Floor::settle`, at the end of each `carry_out`). After a batch
  fails, nothing is reclaimed until a restart reads the rows back: a
  later batch's images are no longer what the rows name. On reopening, the image this voter's latest durable
  promise names is read back and verified
  (`SharedImageStore::verify`). Missing or damaged, the voter does not
  start: it would advertise a promise it cannot keep.
- **This voter's promise counts once it is durable.** A promise is held
  in memory from the turn it is made, so a peer's promise is checked
  against it, but an activation counts it only once the promise's batch
  is durable (`Floor::settle`), and the activation it completes is
  journaled then. A failed batch rolls this voter's promise and the
  activated floor back to the durable rows. A boundary is due only at
  the execution frontier: a retry answered from the record carries its
  original position, which the frontier is past, and exports nothing.
- **Inline, and capped.** The export (`export_shared`: every row of the
  common collections, every chunk in memory), the image's write
  (`SharedImageStore::keep`: re-encode, verify, an fsync per 1 MiB
  chunk, a rename) and the readiness row all run synchronously in
  `Domain::turn`, the task that also drains peer frames, timers and
  requests. That is O(common state) in reads, memory and written bytes
  at every boundary, on every voter at the same position; while it runs
  the domain neither serves nor answers a peer, and past the election's
  1 s patience a new ballot fences the floor's batches. Measured with
  redb at the default 64 MiB cache, release build, on one 4-core
  container (`measure_the_inline_boundary`, coord-checkpoint's export
  tests, ignored): 16 MiB of common state 0.16 s, 32 MiB 0.29 s, 48 MiB
  0.49 s, 64 MiB 0.69 s, 128 MiB 1.6 s, 384 MiB 11 s (the export about
  10 ms per MiB, the fsynced write the rest). 1 GiB did not fit the
  container's disk beside its image; linear from 384 MiB it is about
  30 s. So a floor refuses to start over `INLINE_EXPORT_CAP_BYTES`,
  32 MiB of key and value bytes in the collections an export reads,
  counted at `Floor::open` and only as far as the cap. A domain that
  grows past it while running stops promising once an image is over the
  cap (`FloorRefusal::OverCap`), and the next start refuses. The cap
  goes when the export moves off the serving loop (task-d27's second
  part). Measuring found the redb adapter's paged scan quadratic: each
  page started at the interval's edge and skipped to the cursor, so
  once the rows outgrew the cache 384 MiB took 152 s to export. The
  cursor now narrows the range itself, and a conformance check holds
  every adapter to a cursor outside the interval.
- **When a voter's floor does not reopen.** `coordd` does not start,
  and says why. Over the cap: set `[floor] enabled = false`; the voter
  serves, and its promises and any activated floor stay in its store,
  read back when the floor is enabled again. The image this voter
  promised is missing or damaged: the refusal names its root. A peer
  whose latest promise is the same boundary holds the same image under
  the same 64-hex name (equal common state exports equal bytes), so
  with `coordd` stopped, copy that directory from the peer's images
  directory into this voter's; the reopening verifies it again before
  it is trusted. If no peer holds it, disabling the floor leaves a
  durable promise this voter no longer backs. That is harmless while
  nothing trims (this part: nothing reads a peer's image or forgets
  below a floor), and it is not once trimming lands: then the way back
  is replacing the voter through membership (task-d41) with a fresh
  store. Never delete the readiness or activation rows by hand; they
  are in the common hash.
- **Its own directory.** The floor's images and the local checkpoints
  each reclaim every 64-hex directory their own store does not keep. A
  configuration that gives both one directory, or puts one inside the
  other, is refused (`ConfigError::SharedDirectory`). `coordd` compares
  the canonical paths again at start, so a link cannot join them.
- **Not yet.** A promise sent while the voter's ballot changes is
  dropped with the other sends of the old ballot. A voter that missed a
  peer's promise activates from the next boundary's. Neither blocks
  anything, because nothing depends on the floor until trimming does.
- Tests (coord-daemon, `floor`):
  - `three_voters_agree_a_floor_at_each_boundary` fails without the
    voter recording its peers' promises.
  - `a_promise_is_taken_only_from_the_voter_it_names` fails without the
    sender check.
  - `a_restarted_voter_reads_back_its_promise_and_its_floor` fails
    without the read-back.
  - `a_voter_short_of_headroom_promises_nothing_and_two_still_activate`.
  - `a_superseded_image_is_kept_until_the_batch_that_supersedes_it_is_durable`
    fails when images are reclaimed as the rows are made.
  - `a_failed_batch_reclaims_nothing`.
  - `a_voter_whose_promised_image_is_lost_does_not_reopen_its_floor`
    fails without the read-back verification; it also reopens from the
    image copied from a peer, named by the refusal.
  - `an_own_promise_whose_batch_failed_counts_for_nothing` fails
    without the rollback; `a_superseded_image_is_kept_until_the_batch_that_supersedes_it_is_durable`
    fails when the own promise counts before its batch is durable.
  - `a_position_behind_the_frontier_is_no_boundary`.
  - `common_state_over_the_inline_cap_refuses_the_floor_at_start`.
  - `the_floor_keeps_its_images_apart_from_the_local_checkpoints`
    (config).

## What a command costs every voter

task-d45: the counters the throughput tasks (task-d46 through task-d49)
are measured by, and a CI job that fails when they regress.

- **On an interval.** `coordd` prints its metrics snapshot every
  `[metrics] interval_seconds` (10 by default; 0 turns it off) as well as
  at start and when serving ends, which a killed daemon never reaches.
  The snapshot is printed at the top of a pass, before the pass's work,
  so a pass that never ends does not take the interval with it, and the
  report's deadline is one of the loop's wake-ups, so an idle voter
  prints too.
- **`cost`** is a voter's reading, since its domain loop started:
  commands executed; lowerings (a `JournaledStore` flush or reconcile
  that appended or committed anything, counted in the store, so the
  node's turns, `apply` and reconcile are all in it); journal appends
  and projection commits; journal syncs, read from raft-engine's own
  `WriteStats.syncs` (`JournalEngine::syncs`; an engine that does not
  count them reports `NotInstrumented`, never zero); the loop's busy
  time and uptime; and `recent`, the busy time and commands executed
  since the last printed snapshot. A process without a voter reports
  `NotThisRole`.
- **Busy time** is the loop's running time less its waits in the
  `select` that takes its next event. Measuring the waits rather than
  the work means no path through a pass can be missed. On tmpfs it
  tracks the domain thread's CPU time within 5% (the thread's
  `utime + stime`, read from `/proc`, against `busy` on the same run);
  on a disk it also counts the syncs the loop waits on, which is the
  point.
- **Checked against `strace`.** One voter of a three-voter domain on
  tmpfs, traced for `fdatasync` on its journal and its store while a
  single caller ran 1,000 operations, the count taken between two
  snapshot writes the trace also saw: 1,553 journal syncs by the
  snapshot's count and 1,553 by `strace`; the store's `fdatasync`s
  3,109 against two per projection commit, 3,106 (redb syncs twice per
  durable commit).

### The gate

`scripts/bench/command-cost.sh` stands up a three-voter domain on tmpfs
for each caller count (1 and 10), offers 2,500 operations closed-loop
after 100 of warm-up, with a snapshot every second, and lets each voter
print one more after the load ends. The mix is the bench's default
without its scans: a scan reads from a random key to the end of the key
space, so it costs more as the puts fill it, which is the application's
state growing and not the per-turn work the gate guards.
`scripts/ci/command_cost.py` reduces each voter's snapshots to
per-command readings and `gate` compares them with
`scripts/ci/command-cost-baseline.json`: the busiest voter's busy time
per command over the run and over the last quarter of the commands it
executed, the largest of any voter's last quarter over its first three,
and the busiest voter's journal syncs per command.
Completed commands a second are reported and never gated. The `command cost` job in
`build-test.yml` runs it on every change that is not docs-only.

- **A fixed number of operations, not 60 s.** The cost of a command
  grows with the history before it (task-d46): on this container the
  busiest voter's busy time per command was 4.4 ms read 10 s into a run
  and 6.6 ms read at its end, 2,500 operations later. A run of fixed
  length measures a different history on a faster machine. And at
  60 s's worth today (9,000 operations at one caller) one voter fell
  behind -- 2,334 commands executed against the others' 9,102, at 97%
  busy -- after which its per-command readings measure its backlog.
  2,500 operations is the most every voter keeps up with on a 4-core
  runner today.
- **The last quarter.** A whole-run average spreads work that grows
  with history over commands that ran while it was short; the last
  quarter is read at the largest history the run reaches, from three
  quarters of a voter's final count to the first snapshot at it. A
  snapshot rarely lands on three quarters, so the busy time there is
  interpolated between the snapshots on either side, as if each command
  between them cost the same. Opening the window at the first snapshot
  past three quarters instead, as the gate first did, made the window
  anywhere from 7% to 46% of the run at a second between snapshots, and
  on a runner past about 650 commands a second at one caller the
  quarter fell between two snapshots and the reading was absent (#98's
  carry of 6a8dd83, three of three repeats).
- **Negative control.** A third `missing_payloads` call per pass of the
  domain loop (`coordd` already makes two; it chains every key of
  `held`, `sync_pending` and `adopted` and sorts them). Three repeats
  per caller count on this container: the busiest voter fell behind,
  and the medians of its readings were 9.5 ms (whole run) and 28.7 ms
  (last quarter) at one caller, and 11.6 and 31.9 ms at ten, with 3.40
  syncs per command there -- against at most 7.6, 15.0, 8.0 and
  14.7 ms, and 3.08 syncs, in four runs without it. Gated against
  those four runs' largest readings, the control fails 9 of the 10
  readings and three repeats without it pass. A scan of every record of the
  command table per pass instead raised the whole-run readings by only
  11% and 3%: that table is bounded by its capacity, and a scan of it
  is cheap beside a turn. After task-d46 the extra `missing_payloads`
  call reads indexes and costs little, so the control is now task-d46's
  own learner change undone (the learner reading every vote set and
  every record again). On the mix without scans, three repeats per
  caller count read 3.11 and 4.96 ms (whole run, last quarter) and a
  ratio of 1.97 at one caller, and 3.04 and 4.84 ms and 1.98 at ten,
  and the gate fails all six readings against the baseline below.
- **Repeats.** Without a change, the busiest voter's readings moved by
  up to 19% over the whole run and 37% over the last quarter between
  four runs on this container. So each caller count runs three times
  and the gate compares the median.
- **The baseline** holds, per caller count, the largest reading seen
  in the job's own runs on its runner, with margins of 25% (busy over
  the run), 30% (busy over the last quarter, and the ratio) and 10%
  (syncs). Before task-d46, on the `ubuntu-24.04` runner one voter fell
  behind in every repeat (1,098 to 1,749 of 2,602 commands executed,
  12.6 to 17.1 ms per command). task-d46 moved it down, from that job's
  run on its own head with the mix without scans and the interpolated
  window (build-test run 36908805251): 1.32 and 1.45 ms and a ratio of
  1.19 at one caller, 1.46 and 1.65 ms and 1.19 at ten, 3.00 syncs per
  command. Every voter's ratio in that run was 1.08 to 1.19. Against it
  the learner revert's medians (3.11 and 4.96 ms and 1.97 at one caller,
  3.04 and 4.84 ms and 1.98 at ten, read on this container) fail all
  six readings; the ratio limit is 1.55 at both caller counts.
- **The ratio** of a voter's last quarter to its first three is what
  grows when the cost of a command grows with history, and it needs no
  machine to compare with: a faster runner moves both readings, not
  their ratio. Two choices in it:
  - *Per voter.* The largest last quarter over the largest first three,
    taken from two voters, would hide a follower whose cost grew under a
    leader busier throughout.
  - *Over the first three quarters, not the whole run.* The whole run
    holds the last quarter on both sides of the division: a cost
    growing linearly from c to 2c reads 1.25 against it and 1.36
    against the first three, and `test_command_cost.py` pins the
    second.
- **What an unchanged run's ratio is.** With the interpolated window,
  unchanged code on this container reads 1.09 to 1.20 at one caller and
  1.13 to 1.20 at ten, every voter alike, and 1.16 to 1.24 with local
  checkpoints off: about the 1.1 to 1.2 of the long runs. Read from the
  first snapshot past three quarters, the same logs read 1.14 to 1.41,
  and the high ones were the narrow windows: the last second of a run
  costs about 1.5 ms a command against 1.2 before it, and a window of 7%
  of the run is mostly that second. An earlier account here put the
  1.3 to 1.5 down to a short run never reaching a history sweep; the
  warm-up that was to show it, 5,000 commands past the first sweep,
  reads 1.07 to 1.29 interpolated, no lower than without it, so that
  account was wrong. The learner revert reads 1.77 to 2.04 on the same
  window (medians of the largest voter 1.97 at one caller and 1.98 at
  ten).
- **Two limits of the window.** The first three quarters' busy time is
  read from a snapshot's cumulative count, so it includes the voter's
  busy time before its first command (boot, and the 100 warm-up
  operations). On a 2,600-command run that is a few percent of it, and it
  lowers the ratio: it can hide a little growth, never invent any.
  Subtracting the first snapshot's busy time and count from both sides
  removes it if that ever matters. And the reading is absent again on a
  runner that executes three quarters of the run inside the first
  snapshot interval, about 2,000 commands a second at one caller; a
  snapshot more often than once a second would remove that.
- **Noise.** An unchanged run on this container once read 2.35 ms over
  the last quarter at ten callers against the runner's 1.67, and a
  re-run read within the baseline. No local checkpoint falls in that
  window (each run's exports land between executed 900 and 1,340, and
  the last quarter starts past 1,950), so that reading was the
  container's load, not a growth; the margins stay at 30% and a change
  that moves them says why.

## Per-event work that does not grow with history

task-d46. The consensus machines kept executed entries in their maps
until the history sweep (capacity × `HISTORY_SWEEP`), and several of
them read every entry on each turn or event, so a command cost more the
more had run before it. Each such read is now an index kept as the
maps change, read for what changed.

- **The learner** examines the records at ACCEPT
  (`CommandTable::in_accept`, entered where a record reaches ACCEPT and
  left lazily) instead of every vote set, executed history included,
  and finds the next command to execute among the committed records
  (`in_commit`) instead of every record. `commit_through_leader` reads
  the same set. `in_commit` keeps only records with a payload, as
  `records()` did, so the candidates are the same commands in the same
  order. `missing_payloads` chains its sets in any order: it sorts and
  deduplicates what they yield.
- **A follower's missing payloads** are three sets kept with the maps:
  adopted and held commands with no payload (`adopted_lacking`,
  `held_lacking`), and held commands that may await a rebind
  (`rebinds`, filtered when read). `coordd` asks twice per pass; a
  follower that had fallen behind spent 29 of 40 stack samples there,
  over up to `HELD_PROPOSAL_SLACK` tables of held proposals.
- **A follower's adoptions** are driven by what changed. A held proposal
  that cannot be adopted waits under the one command it waits on first,
  as task-d26 keeps pending Sync entries, and the table notes for the
  follower every command whose record is created or moves
  (`watch_moves`). `advance_pending` examines the proposals held since
  its last call and those waiting on a noted command, where it read
  every held proposal on every submission, proposal and rebind (its
  callers: `on_request`, `on_proposal` and `rebind`).
- **The leader's proposals** are indexed by barrier (`on_storage` found
  one by a linear scan) and by what is unsettled, not both durable and
  executed (`unexecuted_in_order`, `committed_through`,
  `advance_pending` and `adopt_own` read every proposal).
- **Decisions unchanged.** The protocol simulator folds each node's
  executed order and each decided command's dependencies into a digest
  (`Stats.decisions`). At `PROTOCOL_SIM_SEEDS=100` every row's digest is
  the same as before task-d46, after each change. Debug assertions
  compare each index with the scan it replaces in every test.

### Measured

On tmpfs on this container, three voters, the `command cost` bench
(2,500 operations, the default mix):

| callers | completed/s before | after | busiest voter's busy ms/cmd before | after | its last quarter before | after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 145-147 | 413-443 | 6.4-7.6 | 1.42-1.52 | 10.8-15.0 | 1.71-2.09 |
| 10 | 128-150 | 603-628 | 7.2-7.5 | 1.47-1.52 | 11.2-14.6 | 1.90-2.48 |

Three runs each, before and after. The ceiling at ten callers rose about
four-fold.

Over a long run (100,000 operations at one caller and 150,000 at ten,
the default mix without its scans: a scan reads from a random key to
the end of the key space, so it costs more as the puts fill it, which
is the application's state and not this task's), each follower's busy
time per command over the 15 s up to 20 s and up to 280 s:

| callers | local checkpoints | at 20 s | at 280 s | ratio | completed per 30 s |
| --- | --- | --- | --- | --- | --- |
| 1 | off | 1.52, 1.47 | 1.77, 1.77 | 1.16, 1.20 | 9,388 to 11,178, no trend |
| 10 | off | 1.41, 1.41 | 1.60, 1.54 | 1.14, 1.10 | 14,449 to 17,436, no trend |
| 1 | every 4,096 records (the default) | 1.47, 1.46 | 2.76, 3.00 | 1.88, 2.05 | 10,702 falling to 6,812 |
| 10 | every 4,096 records | 1.44, 1.42 | 3.29, 2.80 | 2.28, 1.97 | 15,404 falling to 9,223 |

Before task-d46, the plan's measurement of the same thread grew four- to
five-fold over 90 s at one caller.

### Open: the local checkpoint on the domain thread

With local checkpoints at their default (`checkpoint_after_records =
4096`), the cost per command still grows, and the growth is task-j04's
local checkpoint. `Domain::maintain` publishes one each time the
journal runs 4,096 records past the last, on the domain thread, and
`export_local` traverses the whole projection to write it. The
projection grows with every executed command (its MVCC revisions,
`executed_v1` and payload rows), so each export costs more than the
last: 1.1 to 1.3 s of the domain thread's busy time on average over the
run above, about 2.5 s near its end, at 365,000 projection records,
during which the voter takes no event. Late in the run a third of a
leader's busy samples are in `export_local`. Off, the run meets the
acceptance; on, it does not, and a voter falls 9,000 commands behind.

That is outside this task's boundary (the consensus machines and the
loop's call sites, no change to what is durable), so task-d46's
acceptance is measured with local checkpoints off and the export is
task-d51's: export from task-d37's read snapshot off the domain thread,
so the loop only selects the image, trims and reclaims. Pacing exports
by the projection's size instead would keep the export cost per command
constant, at the price of a journal (and a restart's replay) that grows
with the state, so the plan does not take it. Until task-d51, task-62's
throughput rows run with `checkpoint_after_records = 0` and say so. Each
publication's `checkpoint` line carries `took_ms`, so a run that left
them on shows the stall in the voter's log.

### Open: a voter that stops executing

Under ten callers, before the held-proposal indexes and on task-d45's
base alike, one voter stopped executing for good while the other two
went on: executed 43,923 at 93 s and nothing after, at 99% busy,
refusing as backpressure, while both peers logged its control lane
full. On task-d45's base, at one caller, the same at 2,334 commands.
Its samples were in `missing_payloads`: a voter that falls behind holds
many proposals, and reading them all on every pass kept it from
draining its peers' frames, which were dropped, re-sent and dropped
again. With the indexes it no longer stops, in the runs above; with
the local checkpoint on, a voter still falls behind (the 2.5 s stalls)
and catches up slowly. What lets a voter that has fallen behind catch
up, rather than only not stop, is task-d49's: a re-send window full of
proposals the voter already acknowledged starves the one it lost.

**An intermittent on the same pressure.** On d891e9c (build-test run
36900303341, `rust (x86_64)`, job 110497626808),
`a_replica_that_falls_behind_catches_up_without_starving_its_own_catch_up`
failed its assertion that no voter ever logs a full bulk lane: one logged
`QueueFull { lane: Bulk }` for 64 frames and counting, recovered after
96, and every caller was answered. The consensus code was the same as on
the green runs either side of it (7830ff1 and 6a8dd83), the test passed
6 of 6 times on this container, and it took 52 s on the runner beside
the 338 s activation test. What the assertion measures is re-sends and
catch-up answers competing for a loaded voter's lanes, which is
task-d49's subject, so it is left as it is. A later failure of the same
assertion is counted here rather than analyzed again.

### Not done here

- **Continuous retirement.** The maps are still swept when the ledger
  passes capacity × `HISTORY_SWEEP`, which is one O(n) pass every few
  thousand executions; amortized constant, not bounded per execution.
  The executed-history set and per-key tombstones stay unbounded, and
  `CommandTable::retire` still reads every key's state for each
  tombstone it evicts.
- **The leader's re-send** (`resend_unvoted`, `committed_through` in
  `announce_committed`) still sorts every durable proposal each tick.
  task-d49 rewrites that window.
- **A follower behind on a contended key.** `PathLog::sync_known`
  re-chains the digest over the key's whole unsynchronized suffix, so
  each adoption costs that suffix. The digest is the path evidence
  voters compare, so its definition stays; only a follower that is
  behind pays it.

## Where a command's time goes after task-d46

A profile of each voter's domain thread at #136's head (2d9a1d1), taken
to decide what the throughput tasks after task-d46 must include. Three
voters on loopback; `coord-wan-bench`, closed loop, the gate's mix
without scans.

**Stores on tmpfs, ten callers.** `perf record -e cpu-clock --call-graph
dwarf` on each voter for 12 s of a 15,000-operation run, 602 completed a
second under the profiler. The domain thread is the process's main
thread and took 68 to 70% of the process's CPU samples; the four
transport workers took the rest. Its busy time is about 1.15 ms a
command. Attributed by the outermost frame of each part (7,365 samples
over three voters):

| part | share of the domain thread | about, per command |
| --- | --- | --- |
| projection: redb write transaction | 36.0% | 0.41 ms |
| of which the commit (`commit_durable`) | 23.8% | 0.27 ms |
| `Learner::established` (leader and follower) | 24.5% | 0.28 ms |
| the rest of consensus | 11.0% | 0.13 ms |
| storage around the projection (`apply_bound`, lowering) | 7.2% | 0.08 ms |
| journal (`append_group`, sealing records) | 5.8% | 0.07 ms |
| the loop itself, transport sends, collector, codec, other | 15.5% | 0.18 ms |

- **`Learner::established`** walks the executed command's whole
  dependency closure (`closure_step`), through every executed record
  still in the table, and `EstablishedResult::establish` then checks the
  result for duplicates pairwise and drops it. The table holds up to its
  capacity (1,000) of executed records, so the walk is hundreds of
  records per execution, and the check quadratic in them; the
  closure is read by nothing else. It probably also accounts for an
  unchanged 2,600-command run's ratio of 1.1 to 1.2 in task-d45's gate,
  since the table fills over the first thousand commands; task-d53's
  runs will say. task-d53.
- **The projection's commit** costs the same per transaction whatever it
  carries (flushing pages, the page cache, the allocator), so task-d47's
  groups divide it.

**Stores on a disk.** The same bench with the stores on the container's
disk (0.3 to 0.4 ms per `fdatasync`), one run each at 1, 10 and 50
callers: 159, 165 and 171 completed a second, flat, at 5.4 to 5.9 ms of
busy time per command and 76 to 78% busy. From the stage counters: two
journal writes per command, 1.5 ms each; one materialization, 1.8 ms;
0.65 to 0.9 ms for everything else. Three syncs per command in series on
the domain thread, at every concurrency.

**What follows.**
- After task-d47 and task-d48 a group still costs the domain thread its
  journal sync, then its projection commit and sync, then every
  command's execution, in series. With about 2.5 ms a sync on the
  Jepsen runner's disk and 0.6 ms of CPU a command left on the thread, a
  group of k commands takes 5 + 0.6k ms: about 1,400 commands a second
  at k = 50, which is etcd's rate on that runner, with fifty clients'
  worth of grouping needed to get there. With execution and the
  projection on an applier thread, the domain thread's share is
  2.5 + 0.4k ms, past 1,500 a second from about k = 10. So the pipelined
  applier is the fifth task: task-d52.
- task-d53 takes the closure walk out first; it is a quarter of the CPU
  and independent of the storage work.

**task-d53, measured.** `Learner::established` now walks only what has
not executed; the guard makes that the command's direct dependencies.
- **Busy time.** `command-cost.sh`, the binary before and after
  alternated twice on this container, three repeats per caller count
  each (medians of six):

  | callers | busiest voter's busy ms/cmd | completed/s | ratio |
  | --- | --- | --- | --- |
  | 1 | 1.36 → 1.05 (−23%) | 452 → 545 | 1.13 → 1.05 |
  | 10 | 1.29 → 0.95 (−26%) | 713 → 969 | 1.20 → 1.07 |

- **The ratio.** The unchanged ratio of task-d45's gate falls to about
  1.05, so the closure walk was what made it 1.1 to 1.2: the table filled
  over the first thousand commands of a run.
- **The profile** at ten callers: `Learner::established` is 0.5% of the
  domain thread, from 24.5%. The projection's redb transaction is now
  46% of it, the rest of consensus 15%, the storage around the
  projection 9% and the journal 5%.

## Lowering in groups

task-d47. `coordd` lowered one domain's queued batches one at a time,
and each executed command's application batch on its own as well: at
every concurrency about three syncs a command on every voter, in series
on the domain thread. A voter now lowers what is ready together.

- **The journal group** (`JournaledDomain::append`) takes every queued
  transition of a stream that fits its bounds, 256 records or 1 MiB,
  as one raft-engine entry of chained records, synced once. Each record
  keeps its own barrier, sequence and predecessor digest, so
  `JournalDurable` still names each batch, and a vote is still justified
  by its own record's final durable state (17.3.3). An uncertain entry
  is reconciled all or none.
- **The flush.** `coordd`'s loop leaves what its rounds persist queued,
  and flushes once no event is ready, or 64 batches are queued, or 64
  events have passed with something owed (`FLUSH_QUEUED`,
  `FLUSH_EVENTS`). A flush is:
  1. *stage*: the commands whose turn has come are applied as one
     execution group, at most 32 (`GROUP_COMMANDS`). Each is planned
     over the projection with the group's earlier writes laid over it
     (`RecoveryCut` with the group's overlay); planning reads no
     protocol, payload or checkpoint row, so it does not matter that
     those are not yet materialized;
  2. *journal*: the group's application batches and the protocol's
     queued batches go into one journal append, without materializing;
  3. what that append released -- votes, proposals, commits -- goes out;
  4. *finish*: the group is materialized, one projection commit, and its
     results, sends and watch events go out. They are held until then,
     never before.
  When nothing can execute, the flush materializes what it journaled
  itself, so the projection does not fall behind the journal.
- **Recovery.** A group journaled but not materialized is replayed from
  the journal at boot, as one batch was. A refused projection commit is
  redone from the same plan, not replanned.

**Which thread syncs.** All of it is still the domain thread's: the
journal sync, the projection commit and execution, in series. Grouping
divides the syncs among the commands of a flush; it does not take them
off the thread. That is task-d52's.

**task-j05 is not implemented**, so its fault points do not exist. This
task brings its own tests at the same boundary:
- `composed.rs`: a group of commands lowers once and leaves the same
  projection, results and revisions as applying them one at a time; a
  boot that ends between a group's journal sync and its projection
  commit recovers every command of the group from the journal; a
  refused projection commit of a group is redone, not replanned.
- `journaled.rs`: an uncertain entry of several records reconciles all
  or none.
- `node.rs`: a vote and a proposal go out only after the flush that
  journals them; the commands ready together execute as one group; a
  staged group is journaled by the flush and answered only by finish.
- **Negative control:** a driver that reports a record journal-durable
  before journaling it -- a release moved ahead of its sync -- fails the
  vote and proposal tests.

### Measured

Three voters on loopback, `scripts/bench/command-cost.sh` (2,500
operations, the gate's mix without scans, three repeats per caller
count), task-d46's binary and this task's alternated twice; medians of
six. Stores on the container's disk (`STATE_ROOT`, 0.3 to 0.4 ms an
`fdatasync`):

| callers | completed/s, task-d46 → task-d47 | journal syncs per command per voter | projection commits per command |
| --- | --- | --- | --- |
| 10 | 209.6 → 687.8 (3.28×; 202–216 → 676–720) | 3.00 → 0.51–0.64 | 3.00 → 0.34–0.38 |
| 1 | 188.3 → 227.5 (183–193 → 225–237) | 3.00 → leader 3.00, followers 2.00–2.16 | 3.00 → 2.00 |

At fifty callers on disk (5,000 operations, one run each): 138.3 → 754.5
completed a second, 0.17 to 0.19 journal syncs and 0.11 to 0.13
projection commits a command per voter. Single runs on this container
vary by a quarter: task-d46 read 182.8 in an earlier run.

Stores on tmpfs, the gate's own setting, against task-d53's binary (this
task's base), three repeats each, medians:

| callers | completed/s | busiest voter's busy ms/cmd | syncs per command per voter | ratio |
| --- | --- | --- | --- | --- |
| 10 | 805.3 → 1170.5 | 1.14 → 0.75 | 3.00 → 0.54–0.67 | 1.04–1.12 → 1.01–1.11 |
| 1 | 456.6 → 511.1 | 1.29 → 1.10 | 3.00 → leader 3.00, followers 1.96–2.30 | 0.81–1.14 → 0.97–1.15 |

Every reading is inside the `command cost` gate's limits, which are
upper bounds; the baseline stays task-d46's until the runner's readings
of this task are in.

- **At ten callers** a flush holds a few commands and their protocol
  batches, and the voters are busy about half the time: the rest is the
  round trip. The leader (n1) syncs a little more often than the
  followers.
- **At one caller** there is little to group: the leader still syncs
  three times a command, and every voter commits the projection twice
  rather than three times.
- The first version of this task executed after the flush's journal
  append and materialized in the same step, so the votes a flush
  released waited for the group's projection commit too: 546.6 a second
  at ten callers, 2.81×. Sending what the append released before
  materializing is the difference.

## The projection's commit under the journal

task-d48. Each projection commit took two `fdatasync`s: redb's two-phase
commit syncs the new commit slot and its pages, then flips the header to
it and syncs again. Under the journal the projection now commits in one
phase: one sync, with redb's checksums detecting a commit a crash tore.
Section 17.3.4 is amended with why that is safe, the residual it leaves,
and the invariants any later change to the projection's durability must
keep.

- **Where it is set.** `LocalEngine::commit_under_journal`, which the
  journaled coordinator calls when it attaches an engine, before replay.
  Only `RedbEngine` acts on it. An engine not under the journal (the
  strict single-store reference, a restore's fill, a checkpoint's
  install target, the lifecycle's own records) keeps two-phase commit.
  There is no operator switch.
- **Still durable at every commit.** `Materialized` is reported only once
  the commit's sync has returned; quick-repair stays off.

**Tests.** task-j05's fault points do not exist (task-j05 is not
implemented), so the evidence is task-09's fault backend and the
composed store:
- `coord-redb-faultkit`'s crash matrix runs in both modes: a crash after
  every write and sync of a five-commit workload, with nothing,
  everything, or a seeded torn and reordered subset of the unsynced tail
  surviving, reopens at an acknowledged state or the commit after it,
  never a partial one. The subprocess-death test (real files, `abort()`)
  runs in both modes too.
- `a_commit_under_the_journal_syncs_once_and_otherwise_twice`: the
  backend's own count of syncs, 2 a commit in two phases and 1 in one.
- `a_one_phase_commit_torn_under_its_header_rolls_back_to_the_commit_before`:
  the residual, built on purpose. The crash image is the synced state
  plus the header the third commit wrote, naming its new slot, and none
  of the pages that slot names. redb opens it at the second commit. The
  control opens the same header with its pages at the third.
- `journaled_real.rs`,
  `a_crash_anywhere_in_a_one_phase_projection_commit_recovers_the_journals_state`:
  raft-engine and redb composed, the projection crashed after every one
  of its writes and syncs under the three tails. The next boot's rows,
  executed rows included, are exactly those of the same journal replayed
  into an empty projection.

### Recovery

Quick-repair is off in both modes, so a crash costs the same full repair
either way: redb walks the file verifying checksums and rebuilds its
allocator. One-phase commit adds only the rollback when the newest slot
fails, which is the walk it does anyway. `recovery_time.rs` (ignored; run
by hand) fills a database a MiB a commit, copies the file while it is
open after its last commit -- a crash image, since redb clears its
recovery mark only on a clean close -- and times opening the copy. On
the container's disk:

| MiB written | file MiB | commit | commits took s | reopen after crash s |
| --- | --- | --- | --- | --- |
| 64 | 257 | two phases | 0.82 | 0.48 |
| 64 | 257 | one phase | 0.66 | 0.49 |
| 256 | 1028 | two phases | 3.00 | 2.00 |
| 256 | 1028 | one phase | 3.07 | 1.90 |
| 512 | 2056 | two phases | 6.62 | 3.24 |
| 512 | 2056 | one phase | 6.33 | 2.94 |

About 1.5 s per GiB of file in both modes. That is what a node's restart
pays before it replays the journal, whatever the commit mode.

### Measured

**Syncs.** The voters run under `strace -f -c`, one ten-caller run of
the `command cost` bench on the container's disk with each binary:
`fdatasync` calls per executed command per voter fall from 1.58-1.65 to
1.21-1.25. Each is the voter's journal syncs plus its projection
commits, counted twice before and once after (under strace, task-d47's voters
made 0.65 to 0.77 journal syncs and 0.42 to 0.48 commits a command, and
task-d48's 0.71 to 0.80 and 0.44 to 0.51).
So a projection commit is now one sync, measured at the system call.

**Throughput.** `scripts/bench/command-cost.sh` on the container's disk,
task-d47's binary and this task's alternated three times, three
repeats per caller count each, medians of nine:

| callers | completed/s, task-d47 → task-d48 | the leader's busy ms/cmd |
| --- | --- | --- |
| 10 | 508.5 → 531.0 (+4%) | 1.76-2.34 → 1.79-1.89 (one stalled run aside) |
| 1 | 158.6 → 186.2 (+17%) | 5.5-6.0 → 4.6-5.1 |

- **The disk was slower than for task-d47's readings.** task-d47 read
  687.8 at ten callers there and 508.5 here, the same binary on the
  same container. Comparisons hold only within one alternation.
- **One of task-d48's ten-caller runs read 259.3.** Every voter's
  journal stage (the journal sync and the projection commit) took 30 s
  where the run beside it took 3.8, the longest step 1.38 s, with the
  same counts of syncs and commits. All three voters stalled at once on
  the disk they share. It is in the median.
- **At one caller** a command costs the leader three journal syncs and
  two projection commits in series, so a sync less a commit shows: 17%.
  **At ten callers** the voters are busy under 60% of the time and a
  projection commit is 0.35 a command, so one sync less a commit is
  about 0.1 ms of a 1.8 ms command: 4%.
- **What bounds it now** is not the projection's sync: at ten callers a
  voter is idle 40% of the time, waiting on the round trip that the
  journal sync and the commit sit in, in series on the domain thread.
  That is task-d52's. task-j06's replay profile stays optional.

On tmpfs the readings are inside the `command cost` gate's margins
(1,051 to 1,240 completed a second at ten callers, 0.71 to 0.82 busy ms
a command); a sync costs nothing there, so the change does not show.

## The projection's commit off the domain thread

task-d52. After task-d47 and task-d48 a group still cost the domain
thread its journal sync, then its projection commit and that commit's
sync, then the next group's execution, in series. The projection's
commit now runs on a thread of its own, the materializer. The domain
thread journals a group and goes on executing while the group commits.

- **The hand-off** (`JournaledStore::hand_off`). A domain's engine is
  lent to the materializer with the durable records one commit takes,
  and taken back with the outcome. The commit is the same transaction
  with the same guards as before. Each domain has at most one commit
  out, so its commits keep the journal's order. What the domain
  journals meanwhile waits behind the commit that is out, and goes out
  as the next one when that commit is back.
- **Facts and results wait for the outcome.**
  - `Materialized` is reported only once the outcome is taken back.
  - A group's results, sends and watch events are held in the node
    (`Node::settle`) until the projection has committed through the
    group's last position. The rule is the one task-d47 kept for a
    group materialized on the domain thread.
  - The batches a group's executions lead to are not held (#469). They
    go to the store as each command executes, so the journal has every
    batch in the order the machine made it. Held, one was journaled
    behind those of later events. An adoption at ACCEPT went behind the
    marker of a newer ballot's Sync that had taken it back, and was then
    reported as that ballot's. The marker of a Sync held behind an
    execution (task-d147) went behind the row of a newer promise, and
    its own promise row, made earlier, replaced that one.
  - The materializer's waker wakes `coordd`'s loop to take an outcome
    back.
- **Planning over a group in flight.** The next group is planned over
  the projection's snapshot with the rows of every group still in
  flight laid over it, oldest first. This is task-d47's group overlay,
  extended across groups. A snapshot that already holds some of those
  groups reads the same, because their rows are the ones it holds and
  every later write is laid over them again. The base the store checks
  is still its queued frontier.
- **The read gate.**
  - The materializer moves a domain's gate as its commit returns.
  - A commit's rows are visible a moment before that. A reader that
    pins a snapshot in that moment waits for the commit to return
    rather than being refused (`Frontier::begin_commit`).
  - A commit that fails leaves the gate where it was, and the reader is
    refused as before.
- **The bound.** Past 4,096 durable records or 32 MiB owed to the
  projection, the domain thread waits for the commit out
  (`PIPELINE_RECORDS`, `PIPELINE_BYTES`). The learner is held there, not
  dropped. It was 256 records, and waited for everything owed; with
  commits held for 128 records that bound was met whenever one took long.
- **What stays on the domain thread.**
  - Execution itself: planning, admission and the retry layer. Only
    the commit moved. It was the part with the syncs, and in the
    profile after task-d46 it was the largest share of the CPU. Moving
    execution as well would need the machines' `applied` to come back
    from another thread, and the plan's review boundary allows it, but
    it is not done here.
  - Checkpoint publication, a floor boundary and a full queue take the
    commit out back and commit on the domain thread, as before.

**Recovery.** A boot that ends with a commit out recovers like any
other, from the journal and the projection's own stamp. That holds
whether the commit had not started or had returned without its outcome
being taken back. `into_parts` takes every lent engine back without
looking at its outcome, as a crash would.

**Tests.**
- `coord-storage`, `tests/pipelined.rs`, with a manual materializer:
  - a hand-off reports `Materialized` only once taken back, and lends
    the records journaled behind it next;
  - a commit refused definitely gives its records back ahead of those
    behind it;
  - an indeterminate commit settles from the stamp, and only the
    records it took;
  - checkpoint publication takes the commit out back first;
  - a boot that ends with a commit handed over and not started, after
    a commit and before its outcome is taken back, and with records
    journaled behind a commit out, recovers the journal's rows.
- `view.rs`: a snapshot of a commit still returning waits for the
  gate, and one of a commit that failed is refused.
- `coord-daemon`, `tests/node.rs`:
  - a group's results wait for its commit while the next group
    executes over it;
  - a pipelined node sends the collector the same frames, records the
    same results and reaches the same revision as one that commits on
    its own thread;
  - a boot that ends with a commit handed over, in the middle of a
    group, or before a commit is taken back answers every journaled
    command's retry key from the recovered projection.
- **Negative control.** Releasing a group's results when it is handed
  off rather than when its commit is back fails
  `pipelined_a_groups_results_wait_for_its_projection_commit_while_execution_goes_on`.

### Measured

`scripts/bench/command-cost.sh` on the container's disk, task-d48's
binary and this task's alternated twice, three repeats per caller count
each, medians of six:

| callers | completed/s, task-d48 → task-d52 | leader busy ms/cmd | leader journal appends/cmd |
| --- | --- | --- | --- |
| 10 | 543.3 → 529.1 | 1.81 → 1.79 | 0.63 → 0.84 |
| 50 | 861.3 → 948.2 (+10%) | 1.18 → 1.04 (−11%) | 0.22 → 0.24 |

- **At ten callers nothing moved**, within this disk's noise (task-d52's
  six runs read 507 to 582). The commits left the domain thread, but
  the thread then flushed smaller groups: 0.84 journal appends a
  command where it made 0.63. Each append is a sync on the domain
  thread, and with the projection syncing on the same disk beside it
  an append took about 1.4 ms. The plan's acceptance was that busy
  time per command at ten callers falls by at least the projection's
  share. **This run does not meet it.**
- **At fifty callers** the groups are large enough that the extra
  appends cost little, and taking the commit off the thread shows:
  throughput up 10%, and the leader's busy time per command down 11%.
- **The domain thread is not what bounds throughput here.** In every
  run each voter's domain thread is busy 40 to 60% of the time. During
  a fifty-caller run the container's four cores were 75 to 78% busy:
  three voters, their network threads, the materializers and fifty
  callers. What is left is latency: the round trips a command waits
  through (task-d49's re-sends, task-d50's slow path) and the journal
  sync that is still on the domain thread.
- **Not measured here:** the Jepsen runner. That is where the plan's
  comparison with etcd is made.

## Re-sending a proposal once its answer is due

task-d49. With one caller a leader refused at least 8,192 duplicate
votes in 100 s for about 4,000 commands. Each duplicate was an
adoption the voter had already sent, answered again because the leader
had re-sent the proposal while the first answer was on its way: the
re-send went out on the first call of the 250 ms timer after the
proposal, however recent, to every voter whose adoption had not
arrived. Each one was another step on a domain thread that was already
the bottleneck.

- **Age.** `Leader::resend_unvoted` re-sends a proposal to a voter only
  once an interval of calls has passed since its last send, the first
  send included: the call count is stamped on the proposal when its
  batch is durable and its first send released (`Proposal::sent`). A
  re-proposal held back from a new leader's first batch has no first
  send; it goes out on the next call, counted as `deferred`, unless its
  batch is refused and presented again first, which sends it to every
  voter and so publishes it (#141).
- **The interval is the voter's.** It is the 99th percentile of the
  calls the voter's latest 128 adoptions took to arrive, between one
  call and `RESEND_INTERVAL_CAP` (four, one second, as task-d33's
  back-off cap and for its reason). An adoption that arrived before
  the next call took none, so a voter that answers within a call keeps
  today's floor: re-sent on the second call after a send at the
  earliest, a quarter to half a second. An adoption of a proposal that
  was re-sent may answer either send, so it is not a sample until a
  second copy arrives and shows the first was late (Karn's rule).
  Without those, a voter slower than its interval would be re-sent to
  every time and its interval would never learn it is slow.
- **The window is what is due.** It was the voter's first sixteen
  proposals not adopted, and one waiting out its back-off kept its
  place. Sixteen proposals whose answers were on their way, or lost
  behind a full lane, kept a lost proposal after them from ever being
  sent again. The window is now the voter's first sixteen proposals
  that are due.
- **A decided proposal is mostly left to catch-up once it is old.** A
  proposal the leader decided needs no vote; it is re-sent for the
  voter, which holds everything ordered after a proposal it lacks. It
  is re-sent at its back-off only until `RESEND_HANDOFF_CALLS` (eight,
  two seconds) after its first send: at the floor interval, one, two
  and four calls after it. By then a voter that still lacks it and holds
  work behind it has had its frontier still for twice
  `catch_up::STILL_FOR` and has asked a peer for executed history,
  which carries the command (task-d08). After that it is handed off:
  re-sent only as a trickle, one handed-off proposal a voter a call,
  each one eight calls apart, so a voter that is far behind is sent at
  most four of them a second. The trickle is for a voter catch-up does
  not reach: one that missed both the submission and the proposal
  through an outage holds no work behind the command, and on a quiet
  domain nothing arrives after it to make it ask (#141; the first cut
  stopped re-sending outright, and such a voter never got the command).
  A proposal that is not decided is never handed off: its vote may be
  the one the leader still needs (task-d15).
- **A duplicate costs its lookup.** A refused vote returns before the
  learner runs, on the leader and the follower: nothing was counted,
  so nothing new can be learned.
- **Counted by reason.** Each re-send is classified when it goes out:
  decided, acknowledged on the fast path, or unanswered. Answers that
  came back twice after a re-send are `late`, the other answers to a
  re-send `lost`, and every refused duplicate vote is counted exactly.
  They are in the metrics snapshot's `cost.resends`, over every ballot
  the voter led, and `scripts/ci/command_cost.py` reports re-sends and
  duplicate votes per command.

**Not as planned.** The plan asked to re-send only what the voter has
not acknowledged "on the fast path or the slow". A fast acknowledgement
goes out when the payload arrives, proposal or not (task-d07), and
`a_fast_acknowledgement_does_not_stand_for_the_proposal` is the case
where crediting it leaves a voter without a proposal for good. So a
fast acknowledgement still does not take a proposal out of the window.
What keeps such a re-send from being a duplicate is its age: in a
fault-free run nothing is due. Re-sends counted as acknowledged or
decided are what the snapshot shows if that stops holding.

The plan's negative control, counting only slow adoptions, does not
apply as stated for the same reason. The ones run here, each by hand
and reverted:

- re-sending on the first call regardless of age fails
  `a_proposal_is_not_resent_before_its_answer_is_due`;
- taking the window before asking what is due fails
  `a_lost_proposal_is_resent_with_a_full_window_ahead_of_it`;
- holding the interval at the floor fails
  `a_slow_voter_is_given_its_own_interval`;
- stopping re-sends at the hand-off fails
  `a_voter_that_missed_a_command_through_a_long_outage_gets_it_on_a_quiet_domain`
  and `a_decided_proposal_is_trickled_once_old`;
- not publishing a re-proposal presented again fails
  `a_held_back_reproposal_presented_again_is_not_sent_again_at_once`
  ("sent again on the next call, as a first send").

### Measured

`scripts/bench/command-cost.sh` on the container's disk, task-d52's
binary and this task's alternated twice, three repeats per caller count
each, medians of six. The duplicate votes for task-d52 are a lower
bound: its voters log a refusal only at powers of two, and the bound
adds each voter's largest. This task's are exact, from the snapshot.

| callers | completed/s, task-d52 → task-d49 | leader busy ms/cmd | duplicate votes per command |
| --- | --- | --- | --- |
| 1 | 187.8 → 189.0 | 3.16 → 3.12 | ≥ 0.049 → 0 |
| 10 | 532.2 → 532.5 | 1.77 → 1.76 | ≥ 0.196 → 0 |
| 50 | 896.8 → 876.1 | 1.10 → 1.11 | ≥ 0.193 → 0 |

- **No duplicate vote at all**, in any of the 18 runs, against at least
  5% to 20% of commands before. Every run re-sent two proposals, both
  counted unanswered and answered as lost: the domain's first
  proposals, which go out before the followers are linked (task-d07's
  case). None was counted acknowledged or decided.
- **Throughput and busy time did not move**, within this disk's noise.
  A refused duplicate was already cheap, and the domain thread is not
  what bounds these runs (task-d52's notes).
- **On tmpfs** the command-cost gate passes, with no duplicate vote at
  1, 10 or 50 callers.

**A paused voter** (`scripts/bench/pause-voter.sh`, ten callers, 20,000
operations on tmpfs, the third voter stopped five seconds in for five
seconds), two runs of each binary:

- The paused voter **executes again within 0.03 to 0.06 s** of being
  continued, with either binary: its frontier has been still for longer
  than `STILL_FOR`, so it asks for executed history on its first turn,
  and the first page is a round trip away. The bound is that round trip
  plus one turn of the voter's loop; the re-send interval does not enter
  it, since catch-up and not the re-send carries what it missed.
- In the first cut's runs, which stopped re-sending a decided proposal
  at the hand-off, the leader re-sent 1,252 and 1,312 decided proposals
  in all, and handed 1,043 and 1,087 of them off to catch-up. It refused
  at least 9,216 frames to the paused voter. Most of those were refused
  while it was stopped, and they were fresh proposals and
  acknowledgements at the full command rate, not re-sends.
- **The lane drained in some runs and not in others, with either
  binary.** In the first session neither binary drained it while the load
  lasted. The leader's refusals to the voter rose again 6 to 11 s after
  it was continued, and when the bench ended the voter was still 5,000
  to 9,000 commands behind: catching up from history, it executed about
  560 commands a second while the domain executed 800. In a later
  session, with the trickle, the old binary and the new one alternated
  twice each, and every run caught up while the load lasted:

  | binary | caught up after continue (s) | refusals last rose after continue (s) | refused to the voter, at least |
  | --- | --- | --- | --- |
  | stop at the hand-off | 4.26, 6.06 | 19.02, 16.35 | 8,960, 8,960 |
  | trickle | 7.83, 5.68 | 8.13, 6.34 | 9,344, 9,344 |

  Two earlier runs with the trickle caught up after 7.25 and 4.11 s,
  and their refusals last rose 15.65 and 6.91 s after continue. They
  re-sent 1,434 and 1,497 decided proposals and handed off 49 and 50.
  The trickle counts a proposal handed off only when it is first
  trickled, so it is not comparable to the first cut's count.
  What differs between the two sessions is not explained, and two runs
  a side do not separate the binaries. **The plan's acceptance, a
  bound on the lane draining, is not shown.** A voter that is behind
  needs the fresh traffic to it held back while it catches up, or a
  catch-up path faster than the domain. That is outside the re-send
  window.
- `a_replica_that_falls_behind_catches_up_without_starving_its_own_catch_up`:
  see the PR.

### Not done here

- **Submissions presented again.** Followers still refuse a submission
  the collector offers again as `Duplicate(command)`: 64 to 128 of
  2,651 commands at fifty callers. That is the collector's re-offering
  (task-c02, task-64), not a vote.
- **The lane counters.** `coordd` reports its lanes' frames and
  refusals as `NotInstrumented`; the pause script reads refusals from
  the log's powers of two.

## Reads off the slow path

task-d50. A Range was a command: ordered, journaled and synced twice,
and executed like a write. At ten callers on this container's disk its
operation took 16 ms at the median, as long as a put. The amendment
(design Section 6.3) serves it from the leader instead, behind a
confirmation of its ballot.

- **The barrier.** A frontend with a voter beside it sends a Range
  without an explicit revision to the leader of the ballot it follows
  (`ReadV1`). The leader takes its highest proposed sequence number as
  the read index, starts a confirmation round after the read arrived
  (`ReadConfirm`), and serves the read once a slow quorum including
  itself has confirmed that round, everything it proposed below the
  index has executed, and its snapshot has materialized that far. It
  plans the Range with the ordered path's own admission check, view and
  planner, so the answer carries the bytes the ordered path would have
  recorded at that state (`ReadAnswerV1`). A refusal, an answer from
  anyone but that leader, or no answer within 1.5 s orders the read.
- **Why it is linearizable.** A write that completed before the read
  arrived was learned, so a leader proposed it. If that was this leader
  in this ballot, it is below the index. If it was an earlier ballot,
  this ballot's first proposal follows it in the total chain. A higher
  ballot that could have ordered a later write needed a quorum of
  promises, and every quorum meets the one that confirmed this ballot
  after the read arrived: a voter confirms only the ballot it promised,
  so the round could not have confirmed if a higher one had been
  promised by a quorum first.
- **A session's window.** A read served this way records nothing, so it
  retires nothing; only an ordered command moves its client's floor, by
  at most 64 sequences. A session that read through the leader alone
  walked out of its 1024-wide window and was then refused everything,
  ordered requests included (the first register run: a quarter of the
  reads were `RetryOutOfWindow`). Past half the window from the floor
  the leader now leaves the read to the ordered path, which retires
  behind it: about one read in 64 of a read-only session is ordered.
  `a_session_that_only_reads_is_served_past_its_window` reads 2,600
  times on one session; without the guard it is refused at read 1,089.
- **The fast path stays as it is** (the amendment's decision). With
  reads off the chain the leader's fast-path share at ten callers rose
  from 6% to 28%; at one caller it is 99%.

### Linearizability under leader faults

`coord-register` (crates/coord-wan-bench) drives four registers through
every frontend, two callers each, about a third of the operations
writes of a value no other write puts, and checks the history
(`register::check`): no two writes are at one revision and none at zero (a key never written), writes in
revision order agree with real time, and every read saw a value some write put, at its revision, invoked before
the read completed, no older than any write or read that completed
before the read was invoked, and older than any write invoked after it
completed. An operation whose outcome the caller never learned may or
may not have happened. Unit tests on constructed histories break
each rule once.

`scripts/bench/register-faults.sh` stands up a three-voter domain and
faults its leader while the workload runs:

| Scenario | Runs | Violations | Reads | Writes | Leader after |
|---|---|---|---|---|---|
| partition 45 s | 2 | 0, 0 | 28,225, 28,993 | 12,109, 12,423 | n2 (elected) |
| pause 5 s, then 40 s | 2 | 0, 0 | 42,694, 36,539 | 18,875, 16,194 | n2 (elected) |
| kill and restart, twice | 2 | 0, 0 | 19,870, 19,621 | 8,243, 8,122 | n1 (ballots 1, 2) |
| partition 45 s, `skip-read-confirmation` | 1 | **260** | 30,994 | 13,096 | n2 |

- **Partition.** The leader's daemon sockets are cut off from the other
  voters' with iptables; its own callers still reach it, and only read,
  five times a second. The other frontends' callers do nothing for two
  seconds either side of the cut, so the leader holds no proposal it
  cannot commit. The others notice at the transport's 30 s idle timeout
  and elect a leader. With the round the cut-off leader serves nothing
  during the cut (its frontend completed 170 and 188 reads in the
  run); without it, it answers from the state it had, and the check
  finds 260 stale reads, all at its frontend (rule 4: "a read ... saw
  revision 3702; revision 5450 had completed before it").
- **The negative control needs the quiet.** In the first cut of the
  scenario the writing frontends kept going; the cut-off leader then
  always held an ordered read or a write it could not commit, its index
  never executed, and even without the round it served nothing stale.
  That is the index doing its part, not the round.
- **Pause.** A 5 s pause is shorter than the idle timeout: nobody else
  campaigns, and the reads wait it out. The 40 s pause is longer: the
  others elect n2 and the stopped voter comes back still believing it
  leads.
- **Kill.** The killed leader, started again five seconds later,
  campaigned and won the next ballot before the others noticed it was
  gone, both times. A voter taking over from a killed leader is the
  pause run's case.
- Unknown outcomes: up to 1,677 reads in a pause run (each a caller
  waiting out its 5 s deadline on the stopped leader's frontend), up to
  33 writes in a kill run. The register caller gives an unknown outcome
  up (`Client::abandon`); forgetting it would hold its session's
  acknowledged prefix, and the session would be refused a window later.

### Measured

This container's disk, the default mix without scans (55% gets),
2,500 operations, d49b and d50 alternated, two rounds of three repeats;
medians of the six:

| Callers | Build | Get service p50 | Get whole p50 | Put service p50 | Completed/s |
|---|---|---|---|---|---|
| 1 | d49b | 4.09 ms | 13.19 ms | 4.78 ms | 213 |
| 1 | d50 | 0.83 ms | 6.23 ms | 4.68 ms | 376 |
| 10 | d49b | 16.21 ms | 34.20 ms | 16.49 ms | 591 |
| 10 | d50 | 10.81 ms | 23.32 ms | 12.73 ms | 835 |

Per run, the get service p50 at ten callers was 15.7 to 17.6 ms on
d49b and 10.4 to 11.5 ms on d50; at one caller 4.0 to 4.3 and 0.8 to
0.9 ms.

Where a served read's time goes, from `cost.reads` on the leader in one
instrumented run at ten callers (1,492 served, none refused): 2.4 ms on
average until its confirmation round was seen confirmed, 5.2 ms until
everything below its index had also executed, 7.8 ms until it was
answered, the last 2.6 ms the snapshot materializing that far. At one
caller all three are 0.4 ms. The rest of the 10.8 ms service time is
the hop from the two frontends that are not the leader's.

**The acceptance at ten callers is not met.** A read there is not one
round trip plus the leader's queue: it waits for the writes in flight
when it arrived to execute, and for their projection. Either is a
follow-up:

- **A lower index.** Every proposal below the index is waited for,
  committed or not, because a command the collector learned on the fast
  path may have completed without the leader knowing it was committed.
  A read needs only the writes that may have completed before it
  arrived. Bounding those without the leader learning the fast path's
  outcomes is a protocol change.
- **The executed state rather than the projection.** The read is
  planned over the materialized snapshot, which the applier commits off
  the domain thread (task-d52). Planning it over what has executed but
  not yet materialized needs a view of the applier's pending batch.

The command-cost gate (tmpfs, three repeats) is within the baseline's
margins: busy time per executed command 1.15 to 1.19 ms at one caller
and 1.04 to 1.11 ms at ten on the leader, against a baseline of 1.32
and 1.46. Executed commands per run fell from about 2,600 to 1,110,
since reads are no longer commands.

### Not done here

- **A frontend without a voter** still orders every read: it follows no
  ballot, so it does not know whom to ask. `[reads] path = "ordered"`
  turns the barrier off everywhere.
- **Reads at an explicit revision, and transactions,** are ordered as
  before. Every Range without one is served, scans included; only
  point reads were measured.
- **The Jepsen client's runs** are the external evidence (by the owner
  of #98).

## The journal's appends off the domain thread

task-d54. After task-d50 the Jepsen runs put the leader's domain loop at
82 to 88% busy at six nodes on the runner's disk, about 2.7 ms a
command, and about 1.2 ms of that in the journal's `fdatasync` on the
loop's own thread. The loop could take in nothing while it synced, so a
group held only what had arrived during the previous sync, about 1.6
commands. Section 17.3.3 already draws the append on a shared journal
worker; task-j03 ran it inline.

The domain thread now seals a group, reserves each stream's entry and
lends the journal with the group to an appender thread
(`JournaledStore::pipeline_journal`, `ThreadAppender`). The appender
runs the synced append and wakes the loop on the materializer's
`Notify`. The loop takes the journal back with the outcome and
completes, fails or leaves uncertain each entry exactly as an inline
append does. That code is the same `complete_group` both paths call.

- **One group out at a time.** What queues meanwhile is the next group,
  so groups are written in the order they were sealed and a stream's
  records chain as before. A stream with its entry out is not idle and
  could not seal another anyway.
- **The outcome is the loop's.** `JournalDurable` is reported only from
  a take-back on the loop's thread. A proposal is the leader's vote, and
  it still leaves only after its rows are durable.
- **Who waits.** Anything that reads or writes the journal on the loop's
  thread waits for an append that is out and takes it back first:
  reconcile, checkpoint publication, drain, flush, attach,
  `journal_mut`.
  - `recovery_cut` and `recovery_baseline` take `&self` and cannot wait.
    While the journal is lent they refuse with `JournalLent`. Both run
    only at start-up, before it is lent.
  - An indeterminate outcome taken back where its report cannot reach
    the caller, as in a checkpoint publication, marks the next report
    indeterminate, so that caller reconciles.
- **The next group is lent from the flush, not the wake.** The first
  version had `Node::settle` take the append back and lend the next
  group at once.
  - The wake is a high-priority branch of the loop, ahead of the events
    that arrived during the sync. Lent there, a group held what had been
    read when the wake came. On the container's disk at fifty callers
    the leader then appended 0.58 groups a command, against 0.48 inline.
  - Settle now only takes the append back. The runtime's flush is the
    loop's lowest-priority branch, taken once no event is ready, and it
    lends the next group. That is the batching an inline sync gave, when
    everything that arrived during it went to the flush after it.
- **A fence waits for the append out.** A group out is in no frontier
  until it is taken back: `seal_group` takes it out of the queue, and
  only `complete_group` advances the journaled frontier. A fence that
  ran while it was out tested what was queued behind it against the
  frontier before it, refused an application of the current ballot as
  not extending, and moved the queued frontier back past the group, so
  the next application was planned on a base the projection refuses.
  `Voter::fence` therefore journals what is queued with
  `Node::flush_journaled`, which waits for each append out on the loop's
  thread, as a flush that appended inline did, and `JournaledStore::fence`
  takes any append out back before it reads a frontier. A fence is rare;
  the wait is the one an inline flush made anyway.
- **Under back-pressure the next group is still lent.** `Node::make_room`
  waits for the append out and lends the next group rather than
  appending inline, so the loop waits for one sync, not two.
- **A take-back is never dropped.** When sealing the next group fails
  after an append was taken back, what the append made durable goes to
  the next report, as any other stage's failure leaves it.
- **The loop's waits are counted.** `ThreadAppender` and
  `ThreadMaterializer` count a take that found the job still running,
  and the time it blocked, in a shared `Waits`. The `metrics` line's
  `cost.waits` reports both, so busy time less the loop's CPU time is
  read as waits on the pipeline threads and whatever else blocked the
  loop, rather than assumed to be syncs. The manual pipelines the tests
  drive never block, and the store itself reads no clock.
- **Nothing is owed while an append is out.** `Voter::owes_flush` does
  not count batches queued behind one, since a flush then moves nothing.
  `Node::lower_queued` stops when a lowering moves nothing.
- **The applier.** A group's append may now come back after the group
  was handed off, so the applier checks the barriers of every group in
  flight for a lost batch. `Applier::drain` journals a group that was
  handed off while an append was out.

### Measured

`scripts/bench/command-cost.sh` on the container's disk, three voters,
2,500 operations a run. task-d50's binary (1ada606) alternated with this
task's, three repeats per caller count each time. The baseline ran four
times (12 runs), the first version twice and the final one twice (6
runs each). Medians:

| callers | | completed/s | leader busy ms/cmd | leader appends/cmd | leader commits/cmd | follower busy ms/cmd | leader domain CPU ms/cmd |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10 | task-d50 | 1,090 (884–1,171) | 1.94 | 1.51 | 0.88 | 1.73 | -- |
| 10 | lent at the wake | 1,062 (998–1,140) | 1.26 | 1.30 | 1.10 | 0.86 | 0.75 |
| 10 | task-d54 | 1,071 (1,020–1,149) | 1.23 (−37%) | 1.06 (−30%) | 1.00 | 0.82 (−53%) | 0.74 |
| 50 | task-d50 | 1,862 (1,602–1,995) | 1.22 | 0.48 | 0.27 | 1.09 | -- |
| 50 | lent at the wake | 1,784 (1,599–1,930) | 1.12 | 0.58 | 0.45 | 0.84 | 0.75 |
| 50 | task-d54 | 1,809 (1,690–1,960) | 1.10 (−10%) | 0.36 (−25%) | 0.35 | 0.81 (−26%) | 0.76 |

- **The loop's time per command falls, and the groups grow.** On the
  leader, busy time falls 37% at ten callers. Followers fall 53%, since
  their loops did little but sync. Journal appends per command fall by
  a quarter to a third.
- **Throughput does not move on this container.** The spread of the
  runs is wider than any difference. The domain loops were not what
  bounded it: at task-d50 the leader's loop was 28 to 36% busy. What
  bounds a command here is the chain of syncs it waits through: the
  leader's proposal, the followers' votes, the execution group's
  journal append and the projection's commit. task-d54 takes those syncs
  off the loop and leaves them on the command's path. The plan's
  acceptance is on the Jepsen runner, where the leader's loop was what
  saturated: busy time per command at six nodes on disk down by the
  journal's share, and journal syncs below 0.2 a command.
- **CPU beside busy.** On the leader, the domain thread's CPU is about
  0.75 ms a command of its 1.1 to 1.2 ms busy. The rest is time the loop
  spends working without being on a CPU: page faults, reads of the
  projection, the materializer's drain. The process as a whole uses
  2.0 ms a command at ten callers and 1.5 ms at fifty.
- **The command-cost gate** (tmpfs, one and ten callers, three repeats)
  is within the baseline's margins.

## The projection's working commits

task-j06, promoted from optional on #98 (5962787328). After task-d54 the
leader's loop at six nodes on the runner's disk was 48% busy at the same
throughput, and the disk rows' p50 sat about 26 ms above tmpfs. A write
waits through three syncs: the leader's journal, the follower's journal
and the projection's commit. The replay-backed profile takes the third
one off the write's path. It is named (`journal.profile =
"journaled-replay-v1"`), and was off by default until task-j05's
composed matrix met task-j06's gate. Since then (Dec 11) it is the
default, and strict is selected by naming `journaled-strict-v1`.

- **A capability, not a mode.** `WriteTxn::commit_working` sits beside
  `commit_durable`, whose contract is unchanged; its default is
  `commit_durable`, a stronger success. redb's is a `Durability::None`
  commit. `LocalEngine::WORKING_STATE` says whether an engine has the
  capability for real, and `JournaledStore::replay_projection` refuses
  the profile over one that does not. fjall keeps the defaults.
- **What redb does with a working commit.** It is visible to every
  reader at once. Its pages stay in redb's write cache, so the file sees
  no write until the next durable commit, and a crash loses whole
  working commits and never part of one. The crash matrix shows it: a
  crash image that keeps every write the process issued still lacks the
  working commits after the last durable one. A clean close of the
  database is a durable commit, so a node stopped cleanly loses nothing.
- **When a commit is durable.** `DurableCadence` makes the next commit
  durable after `commits` working commits or `records` records applied
  (1,024 and 65,536 by default; 64 and 4,096 before "The projection's
  share of the disk" below). `coordd` bounds the time too, at
  `projection_durable_ms` (2,000; 100 before), in two halves: every half interval it
  asks for the next commit to be durable, and a request still waiting at
  the next half has met no commit, so the domain is idle and its loop
  makes the projection durable itself (`sync_idle_projections`, one
  empty durable commit). The loop has a deadline for it while anything
  is volatile, so an idle domain wakes for it. Without that half the
  bound held only while commands kept coming, and a domain that went
  quiet kept its working commits volatile until the next command, the
  next checkpoint or the stop. A checkpoint publication makes the
  projection durable before it appends the pointer and retires the
  prefix: the pointer retires the journal through `C`, and a crash
  afterwards takes the projection back to its last durable commit,
  which must not be below `C`. A clean stop calls `sync_projections`.
  The materializer's jobs carry the same decision as the inline path, so
  the cadence counts every commit wherever it runs.
- **Two frontiers.** `M` and `Materialized` are what is applied and
  visible: reads, the gate and resolves follow them. The projection's
  durable commit is `projection_durable`, and the metrics line carries it
  under the replay profile. A crash moves `M` back to it, and the attach
  replays the journal above it before the domain serves. That keeps the
  invariants task-d48 listed: a resolve is answered from a projection
  that has replayed everything journaled.
- **Validation at start.** `coordd` checks the projection a boot found
  before attaching it (`JournaledStore::validate_projection`). Its stamp
  must be at or past the selected baseline and must name the record the
  journal holds there: the next record's predecessor digest, or the
  record's own digest at the head. If it fails, the generation is
  restaged (`Generation::stage_reinstall`, which carries obligations
  because the image is this node's own) and the baseline's image is
  installed (`install_local`, which now admits a staging's six identity
  rows when the image holds the same ones, and nothing else). The
  incarnation may differ, by the rule a selected generation is opened
  under: an adoption (task-58) advances the manifest alone, so the
  projection and every image published from it keep the incarnation
  they were created under, at or below the one the reinstall stages
  with, and the install writes the image's back. A reinstall stopped
  after activation and before the replay leaves a projection at `C`
  that continues the journal, so the next start keeps it and replays.
  The attach then replays `(C, J]`.
  Without a baseline the node refuses to serve: the genesis rows were
  written before the journal existed, so a replay into an empty
  projection could not rebuild them. The attach refuses the same
  projections itself, as `ProjectionInvalid`, so a caller that skips
  the check cannot serve one.
- **Switching profiles** needs nothing. The profile is not recorded
  anywhere durable, and the attach replays the journal above the stamp
  under either profile. A node started strict after a replay run
  replays what its last run left working.
- **What is not shown here.** The faultkit matrices crash the projection
  at each of its writes and syncs, one of them around a checkpoint
  publication with no cadence at all, so that only the publication's
  forced sync is durable; they do not crash the journal, which is
  task-j05's. SIGKILL under the Jepsen kill nemesis, the boot replay
  time and the 6-node disk rows with the profile on are the #98 owner's
  runs, after #143's fence fix.

## What a publication, a restart and the loop's thread are measured as

task-j06's Jepsen runs at six nodes left three readings missing, and task-d55 adds them.

- **A publication's steps.** Each `checkpoint` line carries `took_ms` and the time of each step in task-j04's order: `export_ms` (pinning the snapshot and producing the image), `write_ms` (the image file and its directory, synced), `drain_ms` (taking back a lent append or projection commit), `sync_ms` (the replay profile's forced durable commit; zero under strict), `append_ms` (the pointer, synced), `retire_ms` (the journal's compaction) and `reclaim_ms`. Under the replay profile the publications took twice the strict profile's time on the domain thread, 818 ms at the longest, and these say which step that was. The `Checkpoint` stage takes each publication as one sample, and a failed one as a refusal. A publication with nothing new to represent is neither.
- **A restart's replay.** `owed=0` on the `storage` line says the replay was complete, not what it cost. The attach records where the projection was found and the journal's durable head, and the time between them. `coordd` prints `replayed records= from= through= took_ms= attach_ms=` after `storage`. `attach_ms` includes a reinstall from the baseline's image, which `took_ms` does not. The `Recovery` stage takes the replay as its one sample a start, on the startup snapshot and on the serving loop's.
- **The domain thread's scheduling.** The leader's busy time less its loop CPU was 1.41 ms a command under replay, with no pipeline wait counted. `cost.cpu.domain_scheduling` carries the thread's run-queue time (`schedstat`'s second field) and its voluntary and involuntary context switches (`status`), cumulative like the rest of the cost. Run-queue time is the host's cores; a voluntary switch is a blocking call on the loop's own thread.
- **The interval a run needs.** `coord-harness provision --checkpoint-after-records N` (or `COORD_HARNESS_CHECKPOINT_AFTER_RECORDS`) sets every voter's interval, so one Jepsen run can say how much of the replay profile's tail is the publication before task-d51 moves it.

## A voter's CPU per operation at five voters

The review of task-d55's Jepsen runs on #98 found the runner saturated:
its 4 cores divided by about 6.1 ms of CPU an operation, of which the
five voters' `cost.cpu.process` was 4.09 ms and everything else, by
subtraction, about 2.0 ms. etcd and its client cost at most 2.2 to
2.3 ms on the same runner. This profile asked how the voters' part
splits, and what the load generator costs when it is one process.

**The run.** #145's head (570fc01), release build. Five voters from
`coord-harness` on one four-core container, stores on its disk, the
replay profile with `checkpoint_after_records = 65536`.
`coord-wan-bench` drives it with 30 callers over five frontends,
closed loop, put 30, get 50, contended 20, for 40,000 operations after
500 of warm-up. Two runs: one clean, and one with
`perf record -F 199 --call-graph dwarf` on every voter for 20 s of the
middle. Each process's and each thread's user and system time is read
from `/proc` at the start and the end.

**Throughput and the host.** 676 operations a second clean, 602 under
the profiler. The host was 3.10 cores busy, 0.36 in I/O wait and 0.46
idle, so the voters here are not short of cores the way the runner's
are.

**Where the CPU goes, clean run, per operation:**

| | leader | each follower | five voters |
| --- | --- | --- | --- |
| domain thread | 0.55 ms | 0.32 ms | 1.83 ms (43%) |
| transport threads (`tokio-rt-worker`) | 0.34 ms | 0.26 ms | 1.38 ms (32%) |
| materializer | 0.16 ms | 0.15 ms | 0.74 ms (17%) |
| appender | 0.06 ms | 0.06 ms | 0.31 ms (7%) |
| process | 1.10 ms | 0.79 ms | 4.26 ms |

- **The voters cost the same here as on the runner:** 4.26 ms an
  operation here, 4.09 there. So this host measures the daemon's part
  of the runner's arithmetic.
- **The load generator cost 0.20 ms an operation**, 8.1 s of CPU over
  the profiled run: one process, one QUIC endpoint, 30 sessions. On the
  runner the harness's share is about 2.0 ms, ten times as much, which
  is the case for #98's one shim process.
- **The voters alone are near twice etcd with its client.** That is the
  daemon's part of the gap.

**The leader's domain thread** (1,454 samples, counted inclusively):

| what | share | about, per operation |
| --- | --- | --- |
| `Voter::pump_reads`: held reads served | 25.0% | 0.14 ms |
| of which pinning a snapshot (`GatedReader::snapshot`) | 16.4% | |
| of which point reads (`RedbView::get`) | 13.7% | |
| `Leader::step` | 18.7% | 0.10 ms |
| of which `resend_unvoted` | 8.7% | 0.05 ms |
| `run_executions` (the apply's bound) | 10.1% | 0.06 ms |
| the journal's group | 5.0% | 0.03 ms |
| the allocator (`malloc`, `realloc`, `free`) | 25.2% | |
| the scheduler and futexes | 6.7% | |

- **A held read pins its own snapshot.** A read that comes due under
  task-d50 is evaluated from a fresh redb read transaction, and the
  gate reads the durable metadata to prove its stamp (11.8% of the
  thread). Then every point read opens its table again: `open_table`
  is 11.0% of the thread on its own. One snapshot per pump, and a
  snapshot that keeps its tables, is task-d58.
- **The re-send sorts every proposal on every flush.**
  `resend_unvoted` collects the durable proposals, sorts them and scans
  them once per voter, and three quarters of its time is its own.
  task-d59.
- **Allocation has no single owner.** `malloc` and `realloc` are
  reached from encoding into vectors that grow as they are written
  (journal records, store envelopes, postcard frames), from the
  outbox's release and from the read path's tables. task-d60 measures
  an allocator first, then sizes the encoders.

**A follower's domain thread** (866 samples): `Follower::step` 23.8%,
`run_executions` 16.5% (`apply_bound` 12.9%), the journal 10.5% (its
record's encoding 5.3%), `Outbox::release` 7.3%, and the allocator
32.4%, inclusive. Nothing in it waits on a read, which is why a
follower's thread costs 0.32 ms to the leader's 0.55.

**The transport threads** cost a voter a third of its CPU. On the
leader (882 samples): QUIC's per-packet work (`quinn_proto`) 23.8%,
`sendmsg` 15.0%, parking and waking 19.4%, frame encoding 6.2%,
`rustls` 5.3%, the cipher itself 4.8%, `recvmsg` 2.2%. A follower's
are the same shape: 22.1%, 13.4%, 26.4%, 4.9%, 3.9%, 3.4%, 3.4%, with
the allocator 11.1%. The cost is per frame and per packet, not per
byte, and the cipher is not it. task-d61 counts frames per command and
sends what one turn has for one peer as one write.

**The materializer** is 54 to 60% in redb's commit (its `fsync` 12 to
13%, its freed-page bookkeeping 8 to 10%) and 39% applying the rows.
**The appender** is 39% in `fsync`, 51% in the write and 33% encoding.
Neither is on the domain thread any more (task-d52, task-d54).

**What follows.** task-d58 through task-d61, after task-d51. The
leader's domain thread is the one that sets the domain's rate, and
task-d58 and task-d59 together are a third of it.

### Transport workers when the voters share a host

`coordd` builds a multi-threaded tokio runtime without naming its
worker count, so each voter starts one transport worker per core: five
voters on a four-core host run twenty, beside five domain threads, five
materializers and five appenders. On the Jepsen runner the leader's
domain thread waited for a core about as long as it computed (run queue
0.9 to 1.1 ms a command against 0.7 of CPU) while the host averaged
0.8 to 1.0 cores idle, which fits bursts: each proposal wakes four
followers' transport threads and then their domain threads at once.

`TOKIO_WORKER_THREADS`, which the runtime reads, is the one variable
here. Same setup as the profile above (release build of task-d51 at
c76cc96, five voters, one four-core host, stores on disk, replay at its
default cadence, so no publication in the run, 30 callers, put 30, get
50, contended 20, 40,000 operations), three runs of each. Run queue and
involuntary switches are from each thread's `schedstat` and `status`.

| workers per voter | `ok`/s | get p99 | voters' CPU / op | transport CPU / op | transport run queue / op | transport involuntary switches / op | leader loop run queue / op |
| --- | --- | --- | --- | --- | --- | --- | --- |
| default (4) | 777, 824, 862 | 114–128 ms | 3.25–3.34 ms | 1.09–1.11 ms | 5.4–5.6 ms | 4.1–4.3 | 0.57–0.59 ms |
| 2 | 878, 890, 910 | 106–116 ms | 3.13–3.23 ms | 1.00–1.04 ms | 4.5 ms | 3.8–3.9 | 0.52–0.55 ms |
| 1 | 920, 921, 954 | 104–107 ms | 2.98–3.08 ms | 0.82–0.85 ms | 2.6–2.7 ms | 1.8 | 0.45–0.46 ms |

A fourth one-worker run is left out: the host's disk stalled for about
64 s of it (iowait near all four cores, nothing runnable), and it made
360 `ok`/s.

- **One worker per voter is about 13% more throughput** here, with a
  quarter less transport CPU per operation and half its run queue and
  involuntary switches. Fewer workers park and wake less, which was a
  fifth of the transport's CPU in the profile.
- **The leader's own run queue falls a fifth and is still as long as
  its CPU.** Twenty threads on four cores remain, so the bursts remain;
  the idle half core is the gap between them. Steal was 0.04 to 0.06
  cores here, so on this host it is not the VM.
- **Not a default.** One transport worker serves a voter alone on its
  host poorly, and a host's cores are not the voters'. It belongs to
  whoever co-locates voters, and the Jepsen runner decides whether it
  carries over.

**On the Jepsen runner it does not.** #98's runner set
`TOKIO_WORKER_THREADS` on its five voters (six nodes, replay, 120 s, 30
clients, disk, the default cadence; one run per row except two at the
default and two at one worker), where the same four cores also carry
Jepsen's JVM and the shims:

| workers per voter | `ok`/s | read p99 | voters' CPU / op | leader loop CPU / run queue per command | tokio threads' CPU / run queue per op |
| --- | --- | --- | --- | --- | --- |
| default (4) | 546, 533 | 72 ms | 2.98–3.28 ms | 0.57–0.70 / 0.86–0.97 ms | 1.42 / 6.96 ms |
| 2 | 537 | 71 ms | 2.91 ms | 0.62 / 0.88 ms | 1.16 / 4.38 ms |
| 1 | 374, 450 | 73–85 ms | 3.95–4.07 ms | 0.89–0.94 / 1.11–1.37 ms | 1.55 / 4.14 ms |

- One worker cut the tokio threads' run queue as it did here, but not
  their CPU, and was 17 to 31% slower. Two matched the default.
- **Unexplained: the leader's loop costs more CPU per command with one
  worker** (0.89 to 0.94 ms against 0.57 to 0.70), the opposite of the
  runs above, where it fell. task-d61's frames-per-turn count is the
  measurement that would explain it.
- So no `[transport]` key, and task-d58 and task-d61 are measured at
  the default count.

## The local checkpoint off the domain thread

task-d51. task-j06's Jepsen runs measured each publication of the
local checkpoint at 170 to 250 ms of the domain thread at 65,536
records, almost all of it the export and the image write (task-d55),
and the closed loop's tail was those stalls.

- **The split.** `LocalBaseline::pin_local` pins the snapshot on the
  domain thread. It is the gated reader's (task-11), the same pin
  task-d37's scrub will take, and what is committed after it is not in
  it. `Pinned::write` produces the image from it and writes it, on a
  thread named `checkpoint`. It touches neither the projection's writer
  nor the journal. `LocalBaseline::finish_local` runs back on the domain
  thread once the image and its directory are durable: the pointer and
  the retirement. `reclaim_local`, step 5, runs on the `checkpoint`
  thread again once the pointer is durable: removing the superseded
  image is a directory of unlinks and a sync, 28 to 64 ms at 50,000
  records here. task-j04's order is kept. `publish_local` is still all
  of it in a row, for a caller with no thread to spare.
- **The forced projection sync** under the replay profile is skipped
  when the projection is already durable at the represented position,
  which the profile's own cadence has usually made it by the time an
  image produced off the thread is published.
- **What the domain thread waits for.** Nothing. It checks the writer
  each turn, finishes the publication once the image is written, and
  starts the next only after the reclaim: at most one publication is in
  flight.
- **The bound.** A read of the snapshot after 60 s fails the export as
  abandoned. The snapshot is released and nothing is written.
- **Why an image produced while the domain serves is still its
  baseline.** Under one origin, a position names one projection state,
  because the projection is the journal's prefix applied in order. So
  an image of (origin, represented) stays valid whatever is committed
  after the pin, provided the origin is still the domain's at the
  finish and `C <= M` holds there. `finish_local` checks the first and
  `publish_checkpoint` the second. An image of a domain reattached from
  a peer's baseline meanwhile (task-d08) has another origin and is not
  published (`BaselineError::Superseded`); the next publication's
  reclaim removes it. A reinstall from this node's own image keeps the
  origin, replays to the same state, and happens at attach.
- **The cadence.** Unset, `checkpoint_after_records` is 65,536 under
  both profiles (strict's was 4,096 until its replay time at 65,536 was
  measured, below), and the new
  `checkpoint_after_seconds` is none under strict and 30 under replay.
  Where both apply, both have to have passed. A configuration that
  names either keeps it.
- **The line.** `checkpoint` gains `loop_ms`, what the publication held
  the domain thread for (the pin, the pointer and the retirement), and
  `pin_ms`.
  `took_ms` is now from the pin to the end of the reclaim, most of it
  off the thread, and the line is printed then. A reclaim that fails,
  or a reclaimer that panics, still prints it: the pointer is durable,
  and the images it left are the next reclaim's. The `Checkpoint` stage
  samples `loop_ms`.

## Held reads from one snapshot

task-d58. In the five-voter profile
([above](#a-voters-cpu-per-operation-at-five-voters)) a quarter of the
leader's domain thread was `Voter::pump_reads`. Every held read that
came due pinned its own snapshot, every point read on it opened its
table again, and every read's admission started its own confirmation
round.

- **One snapshot per pump.** `pump_reads` pins one gated snapshot for
  every read due in the pump, and `reads::evaluate` plans each over it.
  Each is due because everything below its index executed, so a
  snapshot pinned after that covers all of them. A read whose position
  the snapshot has not reached yet is held again, as before. Three
  voters in one process show it end to end: two reads due in one pump
  are both served, from one snapshot
  (`the_reads_due_in_one_pump_are_served_from_one_snapshot`).
- **A snapshot that was behind is not pinned again until it could
  differ.** A read is due once its index has executed and answerable
  once the projection has committed that far, which is later. The first
  version pinned a snapshot on every pump in between: 210,000 snapshots
  for 20,339 reads. Now, once a snapshot was behind a due read, the
  leader keeps the completed frontier it read just before pinning it and
  pins no new one while the frontier still reads exactly that. A
  projection commit moves it; nothing else changes what a snapshot
  shows. A frontier moved either way, as a reattached projection's
  could, gets a new snapshot. 7,700 to 8,000 snapshots per 20,339
  reads now.
- **A snapshot keeps its tables.** `RedbView` opens each collection's
  table once, on first use, and keeps it for the snapshot's life (redb's
  `ReadOnlyTable` holds its transaction's guard). A failed open is not
  kept.
- **One round in flight.** `ReadBarrier::round_to_start` starts no round
  while a round of the same ballot started less than
  `ROUND_IN_FLIGHT_MILLIS` (100 ms) ago. The reads that arrive meanwhile
  share the next round. A round still covers only the reads that arrived
  before it started, so a read is never answered by a round already
  under way (`reads_that_arrive_during_a_round_share_the_next`). A
  round that has not confirmed in 100 ms no longer holds the next back,
  and still confirms if its answers come
  (`a_round_in_flight_too_long_does_not_hold_the_next`). Nothing about
  when a read is due or what it may return changes.
  *Later:* the hold is now a spacing, `ROUND_SPACING_MILLIS` (5 ms), with
  the serve loop woken at its end. Across regions a read that arrived
  just after a round started waited for that round and a whole new one,
  two quorum round trips (the WAN run on #185). Spaced, it waits one
  (`a_round_out_holds_the_next_back_only_for_the_spacing`,
  `a_read_waits_one_quorum_round_trip_not_two`).
- **Counted.** The `metrics` line's `reads` gains `snapshots`, the
  snapshots pinned for due reads, and `behind`, the due reads held again
  because theirs was behind them.

### Measured

Same setup as the transport-worker runs above: release builds of
task-d51 at c76cc96 and of this change on it, five voters on one
four-core host, stores on disk, replay at its default cadence, 30
callers, put 30, get 50, contended 20, 40,000 operations. Four baseline
runs and three of this change, clean, then a pair profiled with
`perf record -F 199 --call-graph dwarf` on every voter, twice.

| | `ok`/s | get p99 | reads per round | rounds confirmed | read waits: confirm / index / total | leader loop CPU / op | voters' CPU / op |
| --- | --- | --- | --- | --- | --- | --- | --- |
| task-d51 | 777, 824, 851, 862 | 114–128 ms | 1.00 | 61% | 4.6–4.8 / 17.6–18.3 / 24.6–25.6 ms | 0.41–0.42 ms | 3.25–3.34 ms |
| task-d58 | 824, 879, 913 | 114–119 ms | 2.18–2.26 | 100% | 6.3–6.8 / 16.6–18.6 / 23.4–26.0 ms | 0.35–0.37 ms | 3.11–3.37 ms |

The leader's domain thread, profiled (samples counted inclusively):

| | run | samples | `pump_reads` | of the thread's CPU | per read |
| --- | --- | --- | --- | --- | --- |
| task-d51 | 1 | 1,518 | 24.6% | 16.5 s | 0.200 ms |
| task-d51 | 2 | 1,404 | 25.0% | 18.1 s | 0.222 ms |
| task-d58 | 1 | 1,247 | 14.4% | 14.3 s | 0.101 ms |
| task-d58 | 2 | 1,254 | 10.1% | 14.6 s | 0.073 ms |

- **`pump_reads` per read fell by 59%** on the means of the two pairs,
  0.211 to 0.087 ms. One run alone was at the line: 0.101 against the
  0.200 of the first baseline, 49.5%.
- **What it no longer does.** Pinning a snapshot was 14.2 to 14.6% of
  the thread and is 3.2 to 3.7%; `open_table` was 9.6 to 10.9% and is
  3.0 to 3.6%; point reads (`RedbView::get`) were 13.5 to 13.9% and are
  4.7 to 5.2%.
- **What is left is per read.** Building the read's authorized view
  (`load_authorization`, `scan_all`, `build_authorized_view`), 8 to 9%
  of the thread, is the same in every run: each read plans under its
  own session's grants.
- **Rounds.** 9,000 to 9,350 rounds for 20,339 reads, where every read
  had its own and 39% of them were superseded before they confirmed.
  A read waits 2 ms longer for its round and no longer in all: its
  wait for its index to execute is two and a half times as long, and
  the round overlaps it.
- **Held behind.** A due read was held behind its snapshot 21,923 to
  22,438 times per 20,339 reads here, 1.08 to 1.10 per read, and on the
  Jepsen runner 1.07 to 1.21 (#98, 6032679507): about once per read in
  both places, the projection's commit trailing execution. Snapshots per
  read were 0.38 to 0.39 here and 0.53 to 0.55 there. A read held behind
  costs the pump that finds it so only the snapshot's frontier check
  (`evaluate` returns at its first line), and no new snapshot until the
  completed frontier moves, so the churn is the snapshots, 3.2 to 3.7% of
  the leader's thread here.
- **The domain.** The leader's loop costs 15% less per operation. The
  throughput's range moved up by about 50 operations a second and still
  overlaps the baseline's; the host's four cores are what these runs
  are short of, and the leader's loop is not all of them.

**Leader faults.** `scripts/bench/register-faults.sh` on this build,
one run each, as task-d50 ran it:

| Scenario | Violations | Reads | Writes | Leader after |
| --- | --- | --- | --- | --- |
| partition 45 s | 0 | 33,292 (185 at the cut-off leader) | 14,322 | n2 (elected) |
| pause 5 s, then 40 s | 0 | 48,992 | 21,731 | n2 (elected) |
| kill and restart, twice | 0 | 21,628 | 9,011 | n1 |

## A fast-set follower held off the leader's path

Run E on #98 (37576818613: five voters, one boot each, no faults, the
default worker count) made no fast decision in 46,000 commands. The
six other runs of the same day, on the same commit and runner type,
made 3.5 to 11%:

| run | fast | the leader's first proposal |
| --- | --- | --- |
| A | 4.7% | |
| B (one worker) | 11.1% | |
| C (two workers) | 5.3% | |
| D (one worker) | 3.5% | |
| E | **0** | `ProposalRepublished` |
| #147, 1 | 3.9% | |
| #147, 2 | 7.2% | |

Every voter of E counts the same: `established_fast` 0. Its leader is
the only one of the seven whose log shows `ProposalRepublished` at
startup: it proposed its first command, the lease authority's epoch,
before its peers were connected (`peers connected=0 of 4`,
`voters submittable=0 of 4`), and presented it again later. That
places the run's first client commands in the same window, where a
frontend's collector reaches some voters and not the leader.

**The mechanism**, reproduced in one process
(`crates/coord-daemon/tests/fast_path.rs`: five voters over the
reference store, the fast set `coordd` builds, the leader and the next
two):

- A follower appends a command to its path log when it pre-accepts it.
  A command the leader never orders is never synchronized there, and a
  record leaves the log only when it executes or a durable Sync releases
  it (task-d24).
- The next command the leader orders marks it reordered (task-d34's
  F7). From then on the follower's head is `reordered_path`, which no
  leader path equals, so every acknowledgement it sends fails the fast
  predicate until the next election.
- With the fast set the leader and two followers, one such follower is
  enough.

| one put, never presented again, reached | fast, of the next 40 |
| --- | --- |
| every voter | 40 |
| n4 only, outside the fast set | 40 |
| n4 and n5 | 40 |
| n2 only, in the fast set | **0** |
| n2 and n3 | **0** |

A lost first service command reproduces it too, by another route: the
followers hold every later proposal until it arrives, the leader's
table fills, and the commands it then refuses for room are pre-accepted
at the followers and never ordered. With 60 commands before the
republication, none of the 176 commands established was fast, the 120
after it included; with 20, the table did not fill, and 39 of the 40
after it were fast.

E's leader refused nothing for room, so its orphan came the first way,
most likely; the voters' logs are in its artifact, which this container
cannot fetch. task-d67 decides when a follower lets go of such a
pre-acceptance, and task-d62 counts them.


## What a command costs and why its fast path failed: the first counts

task-d62's first part is in `metrics` and in `command_cost.py`'s second
table. Counting only: no voter decides, sends or orders anything
differently.

- **Why a command missed the fast path** (`cost.fast_path`). Each command
  a voter establishes on the slow path is classified when it executes,
  from the votes that voter counted by then, and counted when its
  establishment is, so the five add up to `established_slow`: `path`, a
  fast-set acknowledgement saw another conflict path; `deps`, the path
  but other direct dependencies; `missing`, an acknowledgement the
  quorum needed had not arrived; `slow_first`, the fast quorum formed
  after the slow one decided; `unclassified`, a command the voter did not
  decide from its own votes (a follower executing the leader's commit)
  or a run forced onto the slow path. Read at execution, later than the
  decision, `missing` is an acknowledgement that had not come even then,
  and one that agreed and came late is `slow_first`.
- **An acknowledgement made under a `reordered` marker** is counted by
  its sender (`acks_reordered`, beside `acks`), not by the leader. The
  acknowledgement does not say so, and saying it would change the wire
  form of every acknowledgement; the leader counts it under `path`.
- **The pre-acceptances a voter holds that the leader has not ordered**
  (`cost.unordered`): how many, how many the leader has ordered a later
  command past, and how long the oldest of those has been held, from the
  first interval snapshot that saw it. One the next synchronization
  orders is gone by the next snapshot; task-d67's orphan shows as an age
  that grows with the run.
- **From learned to released** (`cost.release`), per command the leader
  committed from its own votes: committed to applied (predecessors and
  the loop reaching it), applied to its group closing, and the group
  closing to the release (the projection's commit). Summed, with the
  commands timed.
- **The read waits**, which are cumulative from arrival, are taken apart
  by the summary: the confirmation, the index after it, the answer after
  the index, with reads per round and reads held behind their snapshot
  per read.

On the orphan of the section above (`fast_path.rs`, five voters, an
orphan at n2, then 20 commands), the leader names `path` for all 20 of
its slow establishments and nothing else; n2 sent 26 acknowledgements,
19 of them under the marker, and holds one pre-acceptance the leader
ordered later commands past. The first command after the orphan missed
by the orphan alone, in n2's pending suffix, before anything was
ordered past it. n3 sent 25 and none under a marker.

### The second part: frames, streams and the storage threads

- **Peer traffic** (`cost.traffic`), counted by the transport for the
  peer class only: frames, bytes and streams sent and received, and
  frames lost to a failed open or write. Bytes are the frame header and
  payload, not QUIC's framing. Every peer frame is its own stream today,
  so streams equal frames; task-d61 is read against this.
- **The journal's and the materializer's jobs** (`cost.waits`,
  `appender_jobs`, `materializer_jobs`): each job is stamped when it is
  sent, so the summary splits its life into queued (sent to taken),
  served (taken to done) and completed (done to the loop taking the
  outcome).
- **A leader's own path log** (`cost.unordered.leader_log`): the
  commands in its pending suffix. A leader holds no pre-acceptance it
  has not ordered, so it reports 0 there, and this length beside it.

A local run (five voters on one host, replay profile, stores on disk, 30
callers, 20,000 measured operations, `put=30,get=50,contended=20`, 862
completed a second):

| node | fast share | path / deps / missing / slow first | acks (reordered) | peer frames per command sent / received | journal ms per command queued / served / completed | projection ms per command queued / served / completed |
| --- | --- | --- | --- | --- | --- | --- |
| n1 (leader) | 3.9% | 9282 / 165 / 264 / 48 | -- | 9.96 / 7.89 | 0.10 / 0.78 / 0.30 | 0.13 / 0.57 / 0.36 |
| n2 (fast set) | 4.2% | 9349 / 169 / 178 / 32 | 10150 (1976) | 8.48 / 6.49 | 0.11 / 0.81 / 0.30 | 0.14 / 0.56 / 0.30 |
| n3 (fast set) | 4.1% | 9376 / 164 / 172 / 26 | 10150 (2137) | 8.47 / 6.49 | 0.10 / 0.80 / 0.31 | 0.15 / 0.55 / 0.32 |
| n4 | 3.9% | 9224 / 164 / 334 / 36 | -- | 4.47 / 7.49 | 0.11 / 0.82 / 0.33 | 0.16 / 0.56 / 0.30 |
| n5 | 3.8% | 9208 / 165 / 356 / 35 | -- | 4.47 / 7.48 | 0.10 / 0.84 / 0.36 | 0.15 / 0.51 / 0.26 |

- The reasons add up to each voter's slow establishments, and `path` is
  nearly all of them. About one fast-set acknowledgement in five was made
  under a `reordered` marker, so most `path` misses are paths the
  follower chained in another order without a marker.
- No follower held a pre-acceptance the leader had not ordered at the
  last snapshot.
- Streams sent equal frames sent on every voter: about ten streams a
  command at the leader, eight and a half at a fast-set follower.
- On the leader, a command waited 1.76 ms for its predecessors, 0.90 ms
  for its group to close and 7.80 ms for the projection's commit. A read
  waited 6.82 ms to be confirmed, 10.83 ms more for the index and 6.91 ms
  more for its answer, at 2.32 reads a round and 1.09 held behind their
  snapshot per read.
- This run's leader reported its 10,150 commands as unordered before the
  count was split: the leader's own pending suffix, which led to the
  next finding.

### The fast path after a leader change (task-d68)

`fast_path.rs`'s `fast_after_a_leader_change` drives five voters through
a number of commands, moves the leader, and counts the fast decisions
after the change. Under the counts above, every command after a change
is slow, all `path` at the new leader, for as many commands as the old
ballot ordered, and one more: 3 commands under the genesis leader leave
the next 4 slow, 20 leave 21, 40 leave 41, with either the old leader's
fast-set neighbor or a voter outside its fast set winning.

A follower takes a synchronization as its new prefix only when its
leader sequence number is above the highest it has taken. A new leader
numbers its proposals from zero, and nothing resets a follower's highest
at the ballot change, so until the new numbers pass the old ones each
follower chains from the old ballot's head and every acknowledgement it
sends disagrees with the leader's path.

The same trace shows the leader's own log: a leader appends each command
it proposes to its path log and never synchronizes it, and retiring a
command does not take it out of the pending suffix. It grows by one a
command led and is cleared at the role change.

task-d68 plans the fix, with a design step first: what a follower's
synchronized prefix is across ballots. `the_fast_path_resumes_after_a_leader_change`
is its acceptance and is ignored until then; it fails today with 0 of
20 fast after 40 commands under the old leader.

Not yet in task-d62: the matched workload and the runner rows, which are
three pairs each.

## Several frames a stream (task-d61): streams fell, packets hardly did

task-d61 puts what one turn queues for one peer on one QUIC stream, where
both ends of the link offer capability `0x0020` (`spec/wire-v1.md`), and
encodes a leader's proposal once for every voter it goes to. A link where
either end does not offer it carries one frame a stream, as before; a
stream carries at most 256 frames and 256 KiB, and never more than either
byte budget can hold. Each frame is still admitted, refused and delivered
on its own; frames on one stream are delivered in order, and frames on
different streams are, as before, not ordered against each other. A
stream that cannot be opened or written loses every frame it carried,
counted as frames lost and as a stream lost, so a saturated peer does not
read as a quiet one.

The transport now also reports QUIC's own counts on peer connections:
datagrams each way, the system calls that sent them, and ACK frames each
way. `COORDD_PEER_STREAM_FRAMES=1` sends one frame a stream from the same
binary, a measurement lever and not configuration.

Five voters on one four-core host, replay profile, stores on disk, 30
callers, 20,000 measured operations, `put=30,get=50,contended=20`, one
binary, three pairs with batching off and on, alternated:

| | off | on |
| --- | --- | --- |
| completed a second | 893, 850, 916 | 900, 928, 931 |
| tokio workers' CPU ms per operation, five voters | 1.043, 1.153, 1.081 | 0.999, 1.005, 0.975 |
| all threads' CPU ms per operation | 3.202, 3.346, 3.186 | 3.099, 3.097, 3.075 |
| leader: frames / streams per command sent | 10.0 / 10.0 | 10.0 / 3.1 |
| fast-set follower: frames / streams per command sent | 8.5 / 8.5 | 8.5 / 2.0 |
| leader: datagrams sent / send calls / ACK frames sent per command | 5.37 / 5.04 / 1.61 | 5.09 / 4.79 / 1.53 |
| fast-set follower: datagrams sent per command | 3.54 | 3.25 |

- Streams fell by the batching factor, three to four times. The
  transport threads' CPU fell by 9% in every pair, and the throughput
  rose by 4%.
- Datagrams fell by 5 to 7% only. The leader already sent about two frames
  a datagram before: QUIC packs the frames of streams written together
  into one packet, so a turn's frames to a peer were sharing packets
  already, and what batching took away is the work per stream, not per
  packet.
- A `perf` profile of the leader's tokio workers (20 s at 199 Hz, one run
  each way, two builds) agrees: QUIC's own work went from 22.8% of the
  samples to 18.8% and the stream opening, accepting and reading from 16.3%
  to 14.5%, while `sendmsg` stayed at about 15% and parking and waking at
  about 32%. Counted with `perf stat`, the leader made 5.5 `sendmsg`, 5.5
  `recvmmsg` and 11 `futex` calls a command either way.
- What is left is per packet and per wake-up. Fewer packets needs fewer
  turns a command (each turn sends what it has to each peer) or fewer
  ACK-only packets; fewer wake-ups needs fewer events between the
  transport and the domain thread. Neither is this task's change; the
  runner rows of this PR size them first.

On the Jepsen runner, three pairs on one AMD EPYC 7763 in one job
([37644338627](https://github.com/tuplesky/tuplesky/actions/runs/37644338627)),
replay, throughput, 30 clients, 120 s, stores on disk, the base being the
same build with `COORDD_PEER_STREAM_FRAMES=1` on every voter, the head
less the base:

| | mean | range over the three pairs |
| --- | --- | --- |
| leader: streams per command | -6.11 (-60%, 10.3 to 4.1) | -6.16 to -6.02 |
| leader: frames per stream | +1.48 | +1.44 to +1.52 |
| leader: datagrams per command | -0.12 (-2%) | -0.20 to -0.02 |
| frames (streams) lost, every voter | 0 (0) | 0 to 0 |
| leader's loop CPU per command | +0.005 ms | -0.003 to +0.013 |
| voters' CPU per operation | -0.09 ms (-2%) | -0.14 to -0.05 |
| `ok`/s | -2.8 | -19.2 to +6.7 |
| read p99 | 0 ms | -7 to +11 |

- Streams fell 60% with frames per command unchanged and nothing lost,
  so the change is in how frames are packed, not in what is sent.
- The CPU and throughput moved inside the pairs' spread. The 9% on the
  four-core host, where five voters shared four cores, is not seen on the
  runner; in the runner's profile the transport's symbols are within
  1.3 µs per command of each other either way.
- task-d61's acceptance is the streams cut. The change is kept for what
  QUIC's stream limits and a WAN path care about, not for CPU.


## The acknowledgement cadence (task-d70)

`lane::transport_config` asked nothing of QUIC's acknowledgement-frequency
extension, so every connection acknowledged every second ack-eliciting
packet within 25 ms. With about one data datagram per peer per command an
acknowledgement often had nothing to ride on and went alone. task-d70 put
the cadence behind `COORDD_ACK_FREQUENCY` on both planes and counted the
api plane's datagrams beside the peer plane's, then took three pairs of
each setting on the Jepsen runner (#98, replay, throughput, 30 clients,
the call graph on one pair).

| The lever less unset, mean of 3 | `8,2000` | `8,25000` |
| --- | --- | --- |
| `ok`/s | −0.6 | +9.6 (+2%) |
| Read p99 | +3 ms | −1 ms |
| Voters' CPU per operation | −0.00 ms of 2.47 | −0.15 ms of 3.87 (−4%) |
| Voters' tokio threads, CPU per operation | +0.03 ms of 1.10 | −0.14 ms of 1.77 (−8%) |
| Leader's peer send calls per command | −0.14 | −1.03 (−17%) |
| Leader's peer ACKs received per command | −17% | −68% |
| Peer datagrams sent per command, all voters | +0.08 | −3.75 (−18%) |
| Api datagrams received per command, all voters | +2.12 (+7%) | −5.02 (−17%) |
| `api_acks_received` per command, all voters | +21% | −53% |
| Leader's streams per command (the control) | +0.06 | +0.14 |

The two columns ran on different CPUs (an Intel Xeon 6973P-C and an AMD
EPYC 7763); each pair compares one binary with itself on one runner.

- **The delay was the wrong lever.** Every quinn endpoint advertises a
  `min_ack_delay` of 1 ms, so every connection takes a requested cadence,
  and a requested delay of `None` keeps the peer's own `max_ack_delay`,
  25 ms by default. A 2 ms delay is shorter than that: on the leader's
  busy peer links the threshold bound first and its ACKs fell, but on the
  api plane's quiet connections an ACK left alone after 2 ms instead of
  riding the next request or reply within 25.
- **The threshold is the lever.** At threshold 8 with QUIC's delay the
  voters sent a sixth fewer datagrams on both planes. On the leader most
  of the tokio threads' saving was the send system call (298 against
  345 µs per command, 9.6 against 11.3 calls); futex and `epoll_wait`
  hardly moved, so ACKs were not what woke the workers.
- **The api plane's other end is mostly `coordd`.** The voters' collector
  links carry every command a non-leader frontend takes to the leader,
  and both ends run the lever; `api_acks_sent` falling by half is a
  coordd peer asking it.
- **Lost frames and streams were 0 in every run.** The runs had no
  faults, so they say nothing of recovery under loss, which is where a
  later ACK could show: a loss is learned after as many packets more,
  within the same 25 ms.

The runtime's worker count, `TOKIO_WORKER_THREADS=2` against the default
four on the same 4-CPU runners, took the voters' tokio threads' CPU per
operation down 8% and the voters' 3%, `ok`/s and read p99 flat. On the
leader its tokio threads made 6.2 futex calls per command against 12.4
and spent 94 µs parking and waking against 136; the sends, the receives
and the I/O driver's `epoll_wait` did not move. Five voters with four
workers each on four CPUs had 6.3 cores' worth of runnable tokio threads
waiting for 1.2 cores of work, so this is the runner's oversubscription.
The two levers cut different calls (sends against futex).

Kept: threshold 8 with the delay left to the peer is the transport's
default (`AckFrequency::DEFAULT`), on both planes and for every endpoint
built from `Limits::default()`; `COORDD_ACK_FREQUENCY=off` asks nothing,
for a control pair, and `<threshold>` or `<threshold>,<µs>` override it.
Under faults it held. The runner's fault schedule (kill, pause and
partition, 300 s, two workers) ran twice with `COORDD_ACK_FREQUENCY` at
`8,25000`, which is the default's cadence since the peer's own delay is
25 ms, and twice unset:

| | with it | with it | unset | unset |
| --- | --- | --- | --- | --- |
| `:valid?`, final reads, stops | true, 5 of 5, none | true, 5 of 5, none | true, 5 of 5, none | true, 5 of 5, none |
| republished, whole run / after the final start | 16 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| lost frames | 642 | 2 | 1,278 | 0 |
| slowest voter back serving after a fault, median / most (s) | 34.0 / 134.0 | 23.3 / 95.1 | 28.0 / 124.5 | 2.2 / 89.9 |
| `ok`/s until the final heal | 4.9 | 8.4 | 7.5 | 7.4 |

The checks that move (lost frames, republishes, time back serving) move
as much without the cadence, and the nine earlier fault runs of the
series, all without it, republished up to 8 times and lost up to 657
frames on one voter. The spread is the faults' overlap; two runs a side
cannot show a cadence effect inside it, and nothing points to a later
loss detection stretching recovery. The worker count is the runner's
setting from here; the daemon's waits on a reading on a host of its own,
an open row under task-d66.

## The leader's re-send past each voter's adoption (task-d59)

The leader's domain loop calls `Leader::resend_unvoted` once every 250 ms.
Each call sorted every durable proposal the leader keeps until the history
sweep, thousands of them, and walked them once per voter to find what that
voter had not adopted. The leader now keeps the durable proposals in
sequence order as they become durable and as they are replaced or swept,
and each voter's highest adoption as adoptions are counted. A call looks
past that, and before it only at the unsettled proposals, which hold every
undecided one. What a call sends is unchanged: in debug builds every call
is checked against the sorted walk. The metrics report the calls, the
proposals they looked at, and the loop's time in them, in all and the
longest.

Five voters on one four-core host, replay profile, stores on disk, 30
callers, 40,000 measured operations, `put=30,get=50,contended=20`, three
pairs of #150's build against this one, alternated:

| | #150 | this |
| --- | --- | --- |
| completed a second | 885, 906, 891 | 867, 875, 906 |
| get p99, ms | 116, 111, 111 | 120, 119, 109 |
| leader's domain thread, CPU ms per command | 0.698, 0.704, 0.713 | 0.675, 0.691, 0.650 |
| leader: re-send calls | -- | 208, 207, 200 |
| leader: ms per call (longest) | -- | 0.109 (4.3), 0.094 (1.8), 0.080 (1.5) |
| leader: proposals looked at per call | -- | 26.6, 24.8, 26.9 |

- The leader's domain thread is 0.033 ms per command cheaper on average,
  lower in every pair (0.023, 0.013 and 0.063). At about 890 commands a
  second and four calls a second that is about 7 ms a call, the size the
  runner's profile gave the old walk.
- A call now looks at about 26 proposals over four voters, and takes 0.08
  to 0.11 ms of wall time on the loop. That time is the whole of
  `Node::resend_proposals`, the sends it hands to the transport included,
  on a host where five voters share four cores; the longest calls, 1.5 to
  4.3 ms, are most likely the thread being descheduled.
- Throughput and get p99 moved inside the pairs' spread on this host,
  whose p99.9 is half a second either way. The runner pair, with the
  leader's read p99, is the acceptance.

On the Jepsen runner, three pairs on one AMD EPYC 7763 in one job
([37680512691](https://github.com/tuplesky/tuplesky/actions/runs/37680512691)),
replay, throughput, 30 clients, 120 s, stores on disk, against task-d61's
build, this less the base:

| | mean | range over the three pairs |
| --- | --- | --- |
| leader's loop CPU per command | -0.078 ms (-9%) | -0.084 to -0.067 |
| leader's excess over a follower | -0.065 ms (-29%) | -0.081 to -0.056 |
| followers' loop CPU per command | -0.013 ms | -0.026 to -0.003 |
| voters' CPU per operation | -0.17 ms (-4%) | -0.19 to -0.13 |
| `ok`/s | +21.3 (+5%) | +15.9 to +26.8 |
| read p99 | -1 ms | -4 to +6 |

- `Leader::resend_unvoted` went from 56 µs per command in the profile
  to under its 0.2% cut: at about 333 commands a second on the leader and
  four calls a second, about 4 to 5 ms a call before.
- A call looks at 20 to 22 proposals and takes 0.09 to 0.11 ms (the
  longest 2.2 to 4.1 ms). Every call ends with the commit-frontier
  announcement (`announce_committed`, task-d09), a `Committed` frame
  encoded and published to each voter, and that, not the walk, is most of
  its time; the longest calls are the ones that also re-sent.
- The leader's read p99 did not move. A 4 to 5 ms stall four times a
  second is about 2% of the loop's time, under a p99 near 80 ms.
- A leader-only cut of 78 µs per command raised `ok`/s by 5%: the
  leader's loop is on every operation's path in this closed loop, so a
  microsecond of the leader's is worth more than its share of the
  cluster's CPU.

## The allocator (task-d60, step 1)

`coordd` now sets mimalloc as its global allocator. No call site
changes. On the Jepsen runner's call-graph profile a third of the leader's
domain thread was glibc's allocator and copies, spread over every phase,
most of the allocator's share in glibc's own bin management
(`_int_malloc`, `unlink_chunk`, `_int_free`, `malloc_consolidate`).

Five voters on one four-core host, replay profile, stores on disk, 30
callers, 40,000 measured operations, `put=30,get=50,contended=20`, three
pairs of task-d59's build against this one, alternated:

| | glibc | mimalloc |
| --- | --- | --- |
| completed a second | 884, 1060, 1105 | 1217, 1180, 1149 |
| get p99, ms | 140, 98, 101 | 84, 98, 92 |
| leader's domain thread, CPU ms per command | 0.515, 0.513, 0.505 | 0.434, 0.432, 0.456 |
| domain threads, five voters, CPU ms per operation | 1.094, 1.095, 1.075 | 0.923, 0.923, 0.969 |
| tokio workers, five voters | 0.847, 0.889, 0.874 | 0.746, 0.761, 0.783 |
| materializers, five voters | 0.416, 0.403, 0.390 | 0.377, 0.377, 0.395 |
| all threads, CPU ms per operation | 2.572, 2.601, 2.546 | 2.250, 2.257, 2.361 |
| resident set at the end, per voter, MiB (one pair) | 128 to 144 | 171 to 194 |

- Lower in every pair: the leader's domain thread by 0.070 ms per
  command (0.081, 0.081, 0.049), and all threads by 0.28 ms per operation,
  11% (0.32, 0.34, 0.19). Throughput rose 16% on average (+333, +120,
  +44), the first pair's base the lowest of the six.
- Every thread kind is cheaper, the transport's tokio workers as much as
  the domain threads, so the share is the allocator's everywhere, not one
  loop's.
- The cost is memory: each voter's resident set at the end of the run was
  about 46 MiB, a third, higher. mimalloc keeps freed
  pages in its heaps rather than returning them at once.
- Faster serving exposed a race in `multi_host`'s restarted-voter test,
  in the test and not in the daemon. The returned voter's frontend holds a
  read's result back as pending while it has not yet projected the
  caller's new session (coord-session's output gate), and the test read
  once and took the pending outcome for a missing value: about one full
  run in five failed with mimalloc, none in eighteen without. The test now
  asks again until it is answered, as a caller resolves, and passed
  fifteen of fifteen.
- One host, loopback. The runner pair, with the call-graph profile on one
  pair, is the acceptance.

On the Jepsen runner: five voters, replay, throughput, 30 clients, three
pairs a job against task-d59's build (each pair's base the same commit, so
the pair isolates this one). Job 1 (37704463298) on an AMD EPYC 7763 with
the call-graph profile on its first pair; job 2 (37707115702) on an AMD
EPYC 9V45, about 1.6 times faster per operation, with a flat profile and
the voters' sampled CPU split into their domain loops and their tokio
threads. Head less base, mean (smallest to largest) of three:

| | job 1, EPYC 7763 | job 2, EPYC 9V45 |
| --- | --- | --- |
| `ok`/s | +18.1 (+8.0 to +23.9), +4% | +5.7 (-4.1 to +16.2), +1% |
| voters' CPU per operation, ms | -0.21 (-0.31 to -0.16) of 4.28, -4.9% | -0.15 (-0.27 to -0.04) of 2.74, -5.5% |
| voters' domain loops, CPU ms per operation | not split | -0.10 (-0.14 to -0.06) of 1.04, -9.6% |
| voters' tokio threads, CPU ms per operation | not split | -0.04 (-0.08 to -0.01) of 1.15, -3.5% |
| leader's loop, ms per command | -0.074 (-0.083 to -0.064), -10.2% | -0.047 (-0.065 to -0.032), -10.5% |
| followers' loop, ms per command | -0.052 (-0.060 to -0.047), -9.2% | -0.032 (-0.045 to -0.020), -8.7% |
| leader's allocator, profiled, µs per command | -49.2 (-56.1 to -42.4), -30 to -38% | not readable (Debian nodes) |
| leader's `memcmp` / `memmove`, profiled, µs per command | -2.4 / -0.1 | not readable |
| voters' resident set at the end, mean, MiB | +54 (+35 to +89) | +34 (+31 to +37) |
| voters' high-water mark, largest, MiB | +62 (+36 to +105), head up to 263 | +51 (+47 to +55), head up to 273 |

- Kept. Every loop is lower in all six pairs, by about a tenth on the
  leader and the followers on both CPUs, the same cut as the local pair's
  0.070 ms on the leader, and the allocator's share of the leader fell
  with it. The voters' CPU per operation fell by about half what the
  local pair showed: the domain loops and the tokio threads make up
  nearly all of job 2's cut, and the tokio threads fell 3.5% on the
  runner against about 12% locally, so the shortfall is on the
  transport's side, not in the loops. Three pairs set the sign, not the
  size to 0.1 ms: the six run from -0.04 to -0.31 ms.
- The memory cost is about 34 MiB of resident set per voter, a fifth on
  top of about 170 MiB, near the local pair's 46, and up to 51 MiB of
  high-water mark. It is kept as measured: a deployment that needs it
  smaller bounds it with `MIMALLOC_PURGE_DELAY` or the `v2` feature,
  and either is a pair of its own.
- What is left of the allocator on the leader is about 100 µs per
  command, the largest symbol mimalloc's allocation fast path
  (`_mi_page_malloc_zero`, 46 µs of self time): the number of
  allocations, not their bookkeeping. Step 2's sites are the head's
  largest callers: `BallotConfiguration::clone` 7.8 µs, the journal
  record's encoder 6.2, `RedbView::table` 6.1, `pump_reads` 4.8, the
  loop's closure 4.8, `trace::hex` 4.6, `Leader::propose` 3.8.
- `memcmp`, 44 to 52 µs per command on the leader, is 25 to 30 µs in the
  leader's own bookkeeping (`step`, `learn`, `executed_below`, `applied`,
  `commit_learned`, `propose`) and 5 to 6 in `pump_reads`: map probes on
  32-byte keys, inlined, so the stack does not name the map. redb's own
  lookups are 3 to 4. `memmove`, 38 to 43, is mostly inlined into the
  domain loop's closure (7 to 12 µs), where each peer's send is
  dispatched; that fits the per-voter copy of each broadcast frame, but
  the stack cannot prove it, and it is confirmed before it is cut.

## The allocation sites (task-d60, step 2)

Five cuts, each where the runner's caller table put allocation on the
voters' loops, none changing a format:

- **The collector's golden trace, a memory leak.** `coordd`'s collector pushed a
  `CollectorEvent`, every identity formatted as hex, for each transition
  (a submission, each voter's evidence, a release), and nothing in the
  daemon drained it: the trace grew for the daemon's life, and its
  formatting was the profile's `trace::hex`. `Collector::new` now keeps no
  trace and builds no event; `Collector::traced` keeps it for the tests
  that read it.
- **A ballot configuration's voter sets** are shared, so the clone each
  command's vote set takes is two reference counts, not two trees
  (`BallotConfiguration::clone`).
- **A journal record** is encoded from a borrowed wire shape instead of a
  copy of its body, its length is counted without encoding it (sealing,
  every group bound), and raft-engine's codec appends straight into its
  buffer (`JournalRecordV1::encode`).
- **A sealed record's body** is shared, so the group the storage path
  appends and the copy it materializes are one body (`StoreUpdate::clone`).
- **A submission's command** is derived from the payload bytes its
  canonical check just compared, one encoding instead of two
  (`canonical_bytes`).

Five voters on one four-core host, replay profile, stores on disk, 30
callers, 40,000 measured operations, `put=30,get=50,contended=20`, three
pairs of step 1's build (#152) against this one, alternated. The host was
slower than for step 1's pairs (the base's leader thread 0.62 ms per
command here, 0.43 to 0.46 then), so the pair is read against itself:

| | step 1 | step 2 |
| --- | --- | --- |
| completed a second | 914, 879, 869 | 925, 867, 858 |
| leader's domain thread, CPU ms per command | 0.614, 0.619, 0.633 | 0.563, 0.593, 0.602 |
| domain threads, five voters, CPU ms per operation | 1.290, 1.302, 1.335 | 1.188, 1.251, 1.270 |
| tokio workers, five voters | 0.905, 0.995, 0.999 | 0.963, 1.029, 1.043 |
| all threads, CPU ms per operation | 3.035, 3.149, 3.204 | 2.984, 3.151, 3.207 |
| resident set at the end, per voter, MiB (mean, range) | 177, 178, 176 (168 to 196) | 160, 160, 159 (153 to 172) |

- Lower in every pair: the leader's domain thread by 0.036 ms per command,
  6% (0.051, 0.026, 0.031), and the five domain threads by 0.073 ms per
  operation, 6%.
- All threads did not move (-0.015 ms per operation): the tokio workers
  rose by about as much as the domain threads fell, in all three pairs.
  Nothing here touches the transport, so that is read as the host, and
  the runner pair, with its loop and thread split, settles it.
- The resident set is 17 MiB lower per voter, in a narrow range, and the
  high-water mark with it: the trace that grew with every transition is
  gone. It takes back about half of what step 1 cost locally.
- One host, loopback. The runner pair, with the call-graph profile on one
  pair, is the acceptance.


On the runner (#98, job 37806294502, an Intel Xeon 6973P-C), three pairs
of step 1's build against this one, replay, throughput, the call graph on
one pair:

- Every voter's loop is lower in all three pairs: the leader's by 0.035 ms
  per command (7.2%), the followers' by 7%, the five domain threads by
  0.08 ms per operation. The tokio threads moved by 0.02 ms, inside the
  pairs' spread: the local rise was the host.
- The leader's allocator is 9.5 µs per command lower: the trace, the
  journal record's encoder and the configuration's clone are gone from
  its caller table. A follower's `flush_queued` fell from 33.0 to 17.8 µs
  per command and its `on_frame_from_voter` from 16.5 to 8.3; the largest
  allocating caller left is `RedbView::table` (5.8 µs).
- The resident set is 43 MiB per voter lower (21%) and the high-water mark
  23 MiB: the collector's trace was most of what step 1 had added.
- `ok`/s rose 1.3%. A 7% cut to every loop barely moves throughput on this
  CPU: the loops no longer bound it, the voters' total CPU does, and the
  transport's workers are 41% of that (task-d70).

Kept.

## The outbox's release walk (task-d69)

A local call-graph profile of five voters on task-d60's second PR put
`Outbox::release` at 5 to 7% of every follower's loop, most of it its own
time. It ran at every round of every turn, drained every held send into
new lists to check its ballot and barriers, and the same round walked the
held sends again to count the withheld ones: per-event work that grows
with what is held, task-d46's shape.

A held send is now filed under the one fact it still waits for (its
newest required barrier not yet durable, or the journal sequence its
context names), a completion re-files only what was filed under it, and
a release hands over the ready list in publication order. The ballot and
failure checks are made again on every held send only when the ballot
changed or a barrier failed since the last release. A debug build
compares every release with the full walk, and the protocol simulator's
rows at 100 seeds are identical, row for row, to the walk's.

Five voters on one four-core host, replay profile, stores on disk, 30
callers, 40,000 measured operations, three pairs of task-d60's second PR
against this one, alternated. The host was slower again than for the
second PR's own pairs, so each pair is read against itself:

| | step 2 | task-d69 |
| --- | --- | --- |
| completed a second | 783, 757, 783 | 805, 789, 787 |
| followers' domain threads, CPU ms per command (mean of four) | 0.507, 0.536, 0.532 | 0.498, 0.501, 0.525 |
| leader's domain thread, CPU ms per command | 0.642, 0.685, 0.666 | 0.627, 0.633, 0.651 |
| domain threads, five voters, CPU ms per operation | 1.343, 1.426, 1.408 | 1.321, 1.329, 1.386 |
| tokio workers, five voters | 1.054, 1.146, 1.135 | 1.089, 1.065, 1.121 |

- Lower in every pair: the followers' loop by 0.017 ms per command on
  average (3%; 0.009, 0.035, 0.007), the leader's by 0.027, and the five
  domain threads by 0.047 ms per operation. Throughput is higher in every
  pair. The leader holds sends too (its acknowledgements wait on every
  batch before them), so it gains as well.
- The cut is about half of what the profile put on the walk. The pairs
  move by as much as the host does between them, so the runner pair, with
  the call graph to show `Outbox::release` gone from the follower's
  profile, is the acceptance.


## A path log lets go of what the leader did not order (task-d67, task-d68)

The design step on #157 is built as it reads (Section 4.1): a
synchronization sets aside every suffix command pre-accepted before its
command, and the whole suffix when its command is not in it; a position
is the ballot that numbered it and the number; a Sync's entry never
moves it; a leader synchronizes each of its own proposals as it makes
it; a command catch-up installs decided is not appended, and one retired
while still pending is set aside. task-d34's `reordered_path` marker is
gone.

One detail the design leaves to the code: a synchronization of a
command not appended here yet is still held for the append
(`PathLog::hold`), as before, and only a command the table holds
initialized is synchronized at once. Applied at arrival, a command
appended between the synchronization and its own command's append would
chain from that command's path while its record does not name it, which
is the history claim F7 guarded against.

**One process** (`crates/coord-daemon/tests/fast_path.rs`, five voters,
the fast set `coordd` builds):

| | before | this branch |
| --- | --- | --- |
| an orphan at n2, fast of the next 40 | 0 | 39 |
| an orphan at n2 and n3 | 0 | 39 |
| an orphan at n4, or n4 and n5 | 40 | 40 |
| 3, 20 or 40 commands under n1, then n5 leads: fast of the next 20 | 0 after 20 or 40 | 19 |
| the same with n3, in n1's fast set | 0 after 20 or 40 | 19 |
| a leader's own path log, pending | every command it proposed | 0 |

The one slow command after an orphan is the one its holder pre-accepted
while the orphan was still its latest on the key, which depends on it;
after a leader change, the one pre-accepted before the first fresh
adoption. The orphan presented again by the collector's solicitation
(task-d22), just after its holder set it aside, is ordered, and the
next 20 are fast but one.

task-d62's counts change with the marker: `acks_reordered` counted
acknowledgements sent under it and stays zero now, kept so a reading
keeps its shape; `unordered.reordered` counts the pre-acceptances set
aside and still undecided, and `unordered.leader_log` stays zero.
Removing `acks_reordered`, and `unordered.leader_log` with it, is a
follow-up: `scripts/ci/command_cost.py` reads both, and its reading and
the metrics line change together.

**The protocol simulator** on this branch, with task-d71's row 14 fix
under it (#158): every row at its usual seeds; and every row at 1,000
seeds per row and size, with catch-up (1,057 s) and without. Before that
fix, row 14 at three voters stopped at seed 11 at the usual seeds
(36aa with two dependency sets).

**Tests that changed with the rule:** task-d34's F7 test is rewritten
to the set-aside rule (`a_command_left_behind_a_synchronization_is_set_aside`);
`a_released_reordered_command_frees_the_head` becomes
`a_released_set_aside_command_leaves_the_counts`; the activation test
that a Sync installs the selected per-key evidence keeps its record
assertions and now says the log's position does not move; task-d62's
counts test reads one slow command, not twenty.


## A publication's journal steps on the domain thread's own clock (task-d66)

task-d66's first step is a reading. Each `checkpoint` line now carries,
after `reclaim_ms`, the domain thread's own time over each of the
journal's steps: `drain_cpu_ms` and `drain_runq_ms`, then the same for
`sync`, `append` and `retire`. The first of each pair is time on a CPU,
the second time runnable and waiting for one. A step's wall time less
the two is the thread blocked: on a sync, or on a job already in flight
that the drain waits out. So a drain stretched by a busy host shows as
run-queue time, one waiting on the journal worker's sync as neither, and
one doing the journal's work as CPU time. A value is `-` where there is
no reading (off Linux).

The store has no clock of its own. `coordd` gives it one at open
(`JournaledStore::time_thread`), so `coord-storage` reads no `/proc`
file.

**The CPU time is the thread's CPU clock, not `schedstat`'s.** For a
thread that is running, `/proc/thread-self/schedstat`'s first field is
the scheduler's account as of its last update and trails by up to a
tick. Measured here (x86_64, 4 CPUs) against `CLOCK_THREAD_CPUTIME_ID`
over spins of 0.2 to 50 ms, 20 each, it read up to 4.0 ms short, which
is too coarse against steps the 10 ms line is drawn under. Its second
field, the run-queue time, is settled each time the thread is put back
on a CPU, so a reading the thread takes itself is never short of a
wait, and that one is kept. The CPU clock comes from `rustix`, already
pinned for `statvfs`, with its `time` feature: no unsafe code and no new
crate. task-d54's snapshot cost still reads `schedstat` over intervals
long enough for the lag not to matter.

**Locally,** three runs of `cli.rs`'s baseline test, one publication
each (x86_64, 4 CPUs, ms):

| step | wall | on a CPU | waiting for one |
| --- | --- | --- | --- |
| drain | 1.1, 2.1, 1.5 | 0.1, 0.1, 0.1 | 0, 0, 0 |
| append | 1.8, 2.2, 21.1 | 1.5, 1.4, 1.6 | 0, 0, 0 |
| retire | 0.3, 0.7, 0.5 | 0.2, 0.3, 0.3 | 0, 0, 0 |

The third run's append is what the reading is for: 21 ms of wall
time, 1.6 ms of it computing and none waiting for a core, so the rest
was the pointer's sync. An earlier build that read `schedstat`'s CPU
field put a retirement at 0.6 ms on a CPU against 0.5 ms of wall time.
The runner's reading, at six nodes and the default cadence, is the next
step, and it decides whether the job is built.

## The pointer and the retirement on the journal worker (task-d66)

The runner's reading put the long publications on the journal's waits,
so the job is built. A voter no longer takes the journal back to
publish. `JournaledStore::queue_checkpoint` checks the pointer as
`publish_checkpoint` does (the domain is ready, the origin is its own,
`C <= M`) and queues it. The next group the store seals carries it: in
the domain's entry right after the last transition queued before it, and
ahead of everything queued since, or as an entry of its own under the
publication's barrier when nothing else is queued or nothing else fits.
The store keeps that last transition's barrier with the pointer, so
nothing that leaves the queue meanwhile moves it. Placed behind the
whole queue, as it first was, the pointer was never carried by a domain
whose queue filled every group: the queue holds 256 transitions and a
group 64, and with no retirement the journal grows (Codex review of
#164; pinned by `pointer_job.rs::a_pointer_goes_behind_what_was_queued_before_it_and_ahead_of_what_follows`). `AppendJob::run` appends the group and then, only
if the append succeeded, retires what each pointer in it represents, on
the appender's thread. Without an appender both run in the lowering that
writes the group. `C` advances when the group is taken back, and
`take_published` gives the outcome. So task-j04's order holds: the image
and its directory durable, then the pointer, then the retirement, then
the reclaim, which `coordd` still runs on its own thread.

**What the domain thread still does:** the pin, the queue, and taking
the outcome on a later turn. `JournaledStore::queued` counts a pointer
the next group may carry, so a domain with nothing else to journal still
owes a flush, and the runtime's next one writes it. A node that serves
without voting lowers only when it applies a command, so it publishes
on its own thread, as before.

**The replay profile:** a group carries the pointer only once the
projection is durable through `C`. Queueing it asks the next projection
commit to be durable, and the pointer waits for that commit, the
materializer's or, on an idle domain, `sync_idle_projections`' within
half of `projection_durable_ms`. Nothing is forced on the domain thread.

**A group that fails:** definitely, and the prior publication stands;
with an unknown outcome, and nothing may be assumed or retired, and the
stream reconciles as for any group. Either way the publication is
reported failed and the next one is due, as before. A crash with the
pointer queued, or its group lent and not run, recovers the previous
baseline; one after the group ran recovers the new one, whose image
nothing has reclaimed yet (`tests/pointer_job.rs`).

**The `checkpoint` line** gains `queued_ms`: from the queue to the
outcome, which is the wait for a group and, under the replay profile, for
the durable commit, then the append and the retirement. `append_ms` and
`retire_ms` are now the worker's times, and the domain thread's step
readings are `-`, because it runs none of those steps.

**Locally,** five voters on one host (x86_64, 4 CPUs), replay profile,
`checkpoint_after_records = 4096` with the replay profile's 30 s interval,
`coord-wan-bench` with 30 callers and 60,000 measured operations, three
pairs, base task-d63's build (ms):

| | publications | `loop_ms` p50 | `loop_ms` max | over 10 ms | ok/s |
| --- | --- | --- | --- | --- | --- |
| base | 10, 11, 15 | 9.3, 7.5, 4.1 | 24.8, 21.9, 31.2 | 4, 5, 5 | 667, 674, 665 |
| job | 11, 15, 10 | 0.0, 0.0, 0.0 | 0.1, 0.1, 0.0 | 0, 0, 0 | 672, 660, 691 |

Every publication retired its prefix, in both. On the base the drain was
up to 18.2 ms, the append up to 16.5 ms and the retirement up to 13.8 ms,
all on the domain thread. With the job, `queued_ms` was up to 26.6 ms
and none of it on the domain thread. At this cadence the publications
were too rare to move `ok`/s, as the plan expected. The runner's two
runs at six nodes are the acceptance.


## The budget on one host (task-d72)

task-d72's rows are runner pairs, and the Jepsen testing session runs
them. This is the same split on one host, read first, so a lever's pair
on the runner has a local reading beside it.

**The setup.** Five voters on one host (x86_64, 4 CPUs) over loopback,
replay profile, stores on disk, provisioned by `coord-harness`;
`coord-wan-bench` with 30 callers through all five frontends, the mix
`put=30,get=50,contended=20`, 500 warmup operations. Release builds.
Each build runs against the one before it, alternately. The nodes'
figures are each `coordd`'s own counters at the end of the run (its
process CPU and its domain thread's CPU, over the whole uptime), per
write command it executed. Reads are served by the read barrier and
execute nothing, so a write is about half the operations. Host CPU an
operation is every core's busy time over the run, the bench's own
included.

- **A:** 20,000 measured operations, no checkpoints.
- **B:** 60,000, with `checkpoint_after_records = 4096` (and the replay
  profile's 30 s interval), so that publications fall inside the run.

**Rows compare only with rows of the same session, run alternately.**
The same code reads very differently across sessions on this kind of
host: this table's plan base runs at 639 to 664 `ok`/s and 8.38 to
8.65 ms of the nodes' CPU a write, the same code with only #163's and
#164's fixes on top at 749 to 824 `ok`/s and 6.87 to 7.41 ms in a later
session of this one (#167's and #168's tables), and the plan base at 918
to 963 `ok`/s and 5.66 to 6.04 ms in the reviewer's. None of those
differences is a lever (review of #165).

| Build | Runs | ok/s | put p50 ms | put p99 ms | Nodes' CPU a write | Leader (its loop) | A follower (its loop) | Frames a write | Datagrams a write | Host CPU an op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A: plan base `50cc079` | 3 | 639 to 664 | 89.1 to 92.2 | 136.0 to 150.0 | 8.38 to 8.65 | 1.93 to 2.01 (0.81 to 0.85) | 1.61 to 1.66 (0.63 to 0.66) | 35.9 to 36.0 | 14.4 to 14.4 | 4.47 to 4.65 |
| A: task-d63 `d53c4a6` | 3 | 654 to 685 | 84.9 to 89.4 | 134.2 to 146.2 | 8.14 to 8.42 | 1.88 to 1.95 (0.78 to 0.81) | 1.57 to 1.62 (0.62 to 0.64) | 36.0 to 36.1 | 14.4 to 14.5 | 4.41 to 4.63 |
| B: task-d63 `d53c4a6` | 3 | 665 to 674 | 85.6 to 86.6 | 156.1 to 162.9 | 8.17 to 8.34 | 1.87 to 1.94 (0.73 to 0.75) | 1.57 to 1.60 (0.59 to 0.59) | 36.2 to 36.2 | 14.2 to 14.3 | 4.31 to 4.33 |
| B: task-d66 `a788606` | 3 | 660 to 691 | 83.7 to 87.7 | 156.2 to 164.2 | 7.94 to 8.52 | 1.85 to 1.97 (0.72 to 0.76) | 1.52 to 1.64 (0.57 to 0.61) | 36.2 to 36.2 | 14.2 to 14.3 | 4.21 to 4.48 |

**What it says:**
- **The host is short of CPU, not of anything else.** 2.9 of its 4 cores
  are busy, and the leader's domain thread spent 43 s of a 93 s run
  runnable and waiting for a core. A cost taken off any node is a cost
  the host has back, so on this host CPU an operation and `ok`/s move
  together, which the runner's six separate nodes do not show.
- **task-d63 and task-d66 do not move it**, as the plan said: neither
  takes CPU off a command. task-d63's release no longer waits for the
  projection's commit, and here the commit is short against what each
  command costs. task-d66's publications held the domain thread up to
  31 ms on the base and none of it with the job, at a cadence too rare
  to move `ok`/s ([above](#the-pointer-and-the-retirement-on-the-journal-worker-task-d66)).
- **The followers carry three quarters of the CPU.** A follower costs 1.5
  to 1.7 ms a write, the leader 1.9 to 2.0; four followers to one leader.
  About 0.6 ms of a follower's is its domain loop, and the rest its other
  threads.
- **36 frames and 14 datagrams a write**, summed over the five nodes.

**A profile** of the leader (n1) and a follower outside the fast set
(n4), task-d66's build, 15 s of the measured phase at 499 Hz, `perf`
with DWARF call graphs. Each thread's share of its process's samples:

| Thread | Leader | Follower |
| --- | --- | --- |
| domain loop (`coordd`) | 40% | 38% |
| transport (`tokio-rt-worker`, QUIC) | 34% | 32% |
| materializer (projection commits) | 19% | 22% |
| appender (journal) | 7% | 9% |

- **The transport** spends 38 to 42% of its time in quinn's connection
  driver and 16 to 18% in `sendmsg` alone. At five voters a follower in
  the fast set sends 8.5 frames a write and one outside it 4.5; the
  leader sends 10.1. Its cost is not paid per frame, though, as the
  reading first took it to be (corrected by task-d74's pair, review of
  #165): #167 halved the frames (36 to 18 a write) for about 4% of the
  nodes' CPU, about 13 µs a frame sent and received in the reviewer's
  session, and a fast-set follower sending 8.5 frames a write costs only
  0.03 ms more than one sending 4.5.
- **The domain loop**, inclusive: the machine's `step` is about a
  quarter, and the projection's reads on the loop another sixth (redb
  `get`, opening its tables, taking snapshots): the retry lookup, the
  planning view, `load_authorization`'s scan, `DurableMeta::read`. On the
  leader the read barrier's `pump_reads` is 12%. Allocation is the
  largest self cost (zeroed pages, 5%), then `memmove`.
- **The materializer** is redb's page management and the kernel's page
  writes, a fifth of each node, for working commits under the replay
  profile.

So the transport's third of every node is mostly not the per-message
cost task-d73 and task-d74 take. task-d74, measured, is about 4% of the
nodes' CPU and 6% of a follower's, the largest single lever so far and
still a small one; task-d73, which removes frames a turn, is worth on
the order of 1% at that rate. task-d75's reading of the leader's loop is
the leader's 40%, and what it found is in its own section
([below](#the-domain-loop-read-task-d75)).

## The domain loop, read (task-d75)

The reading first, as the plan asks, on the same host and setup as
task-d72's (five voters on one 4-CPU host, replay profile, 30 callers),
at #165's head `2f7f511`: `perf` on the leader (n1) and a follower
outside the fast set (n4), 15 s of a 40,000-operation run at 499 Hz.
The domain loop is 41% of the leader's samples and 39% of the
follower's; the shares below are of the loop.

| On the domain loop | Leader | Follower |
| --- | --- | --- |
| the machine's `step` | 23% | 23% |
| applying (`Applier::apply`), with its reads | 8% | 12% |
| the read barrier (`pump_reads`) | 14% | -- |
| settling from records (`settle_from_records`): two snapshots and two lookups a key | 3.4% | 5.0% |
| `GatedReader::snapshot` (a read transaction and `DurableMeta::read`), all callers | 5% | 6.5% |
| `load_authorization` (a session get, a trust-rule get, a policy scan, every command) | 3.9% | -- |
| the outbox's filing (`Outbox::filing`, a lookup in a set of every barrier the boot made durable) | 2.1% | 2.3% |
| B-tree searches, all callers (32-byte command identities) | 19% | -- |

- **The host is the bound, not the leader's loop.** The leader's domain
  thread was runnable and waiting for a core for 11.9 s of a 29 s run,
  and the loop's own CPU is 0.68 ms of the leader's 1.65 ms a write. On
  this host what any node saves goes to every node, so `ok`/s follows
  the CPU a write, which the runner's separate nodes do not show.
- **Amortization is the lever this reading points at, more than any one
  call.** The leader's counters for the same run: 10,150 commands
  executed, 8,870 lowerings (1.14 commands each), 4,648 journal appends
  and 4,222 projection commits (2.2 and 2.4 commands each). The appender
  served an append in 2.4 ms and the materializer a commit in 1.9 ms, a
  cost a command pays nearly alone. A turn that took every event ready
  before it lowered would carry more commands a group without waiting
  on anything; the loop now turns again (`progressed => continue`) as
  soon as a turn did something.
- **The fast path is all but absent on this mix:** 239 commands
  established fast and 9,911 slow, 9,275 of them `missed_path`.
- **Each candidate is its own PR with its pair.** The first is the
  settle read, the cheapest to take whole.

**The settle read (this task's first PR).** `RecordReads` reads the
half-held commands of a turn from one snapshot, with one lookup a key
for the records and the conflicts both, and does not look up again a
command it found with no record until the completed frontier moves: a
record only appears with a projection commit, and a commit moves the
frontier (task-d58's rule for the read barrier). Three alternating
pairs, as task-d72's (20,000 operations):

| Build | ok/s | put p50 | put p99 | Leader a write (its loop) | A follower a write (its loop) | All nodes a write |
| --- | --- | --- | --- | --- | --- | --- |
| `2f7f511` | 749 to 790 | 73.6 to 76.9 | 119.8 to 122.5 | 1.63 to 1.70 (0.662 to 0.685) | 1.36 to 1.43 (0.526 to 0.553) | 7.08 to 7.41 |
| the settle read | 758 to 788 | 73.1 to 76.1 | 118.0 to 122.1 | 1.64 to 1.69 (0.649 to 0.679) | 1.35 to 1.41 (0.504 to 0.525) | 7.05 to 7.33 |

A follower's loop falls by 4% (0.538 to 0.516 ms a write, the means),
the leader's by 1.5%, what the profile's share said; nothing else
moves outside the spread.

## Journal syncs a command, and what each carries (task-d84)

task-d84 was planned as one journal sync a turn for a turn's acceptance
rows and its execution group. Its entry asks for the reading first: the
syncs a command and a turn at every voter, which of a turn's writes each
one carries, the syncs in series on one write's path, and the
projection's syncs under `strict`.

**The counts.** Each voter's snapshot now says what its journal groups
held (`Cost::journal_groups`, from the store's `GroupMix`): groups of
protocol transitions only, of application outcomes only, of both, and
of neither, and the records of each kind. `command_cost.py table` prints
them as a third table.

**The setup.** `scripts/bench/command-cost.sh` on task-d84's branch: three
voters on one host (x86_64, 4 CPUs), strict profile, 2,500 measured
operations of `put=15,get=55,contended=20,txn=5`. Three runs at each of
1 and 10 callers, with the stores on tmpfs (the script's default) and
then on the disk. A journal sync on this disk is served in 0.66 to
0.71 ms at 1 caller and about 1.06 ms at 10, against 0.03 to 0.04 ms on
tmpfs.

| | Leader | Fast-set follower | Other follower |
| --- | --- | --- | --- |
| Syncs a command, 1 caller (tmpfs; disk) | 2.97; 2.91 to 2.92 | 1.93 to 1.96; 1.98 to 1.99 | 2.38 to 2.41; 2.46 to 2.49 |
| Syncs a command, 10 callers (tmpfs; disk) | 1.17 to 1.19; 1.12 to 1.14 | 0.94 to 1.02; 1.01 to 1.09 | 1.04 to 1.06; 1.05 to 1.09 |
| Groups holding both kinds a command, 1 caller (tmpfs; disk) | 0.03; 0.08 to 0.09 | 0.74 to 0.77; 0.98 | 0.29 to 0.30; 0.46 to 0.49 |
| Groups holding both kinds a command, 10 callers (tmpfs; disk) | 0.34 to 0.37; 0.41 to 0.42 | 0.36 to 0.39; 0.47 to 0.48 | 0.33 to 0.36; 0.44 to 0.46 |

Each voter writes two protocol transitions a command, one with the
command's payload, and one application outcome. Syncs that are no group
(the journal's mapping updates and compactions) are 0.001 a command.

**What it says:**
- **The leader writes three groups a command at 1 caller, and each waits
  for the one before it.**
  1. The proposal row: PRE-ACCEPT, with the payload.
  2. Its ACCEPT row (`Leader::advance_pending`), which is written only once
     the proposal row is durable. Its durability is the leader's own slow
     acknowledgement (`Leader::adopt_own`).
  3. The execution group, once the command is decided.

  The counts show them apart: 1.91 to 1.97 groups of protocol transitions
  only, one record each, and 0.91 to 0.97 of application outcomes only. No merge can
  put any two of these in one sync, because each is written only after
  the one before it is durable.
- **A follower already shares.** Its second protocol transition goes in
  one group with the application outcome for 74 to 99% of commands at
  1 caller on the fast-set follower. task-d47 queues the execution group's
  batches with the protocol's, and one append takes whatever is queued.
- **Under load the syncs are already about one a command at every voter.**
  At 10 callers a group holds 2.0 to 2.5 protocol transitions and 1.7 to
  2.0 commands, and 29 to 46% of syncs carry both kinds. So what a turn
  merge would add is small.
- **The syncs in series on a write's path, at 1 caller on the disk:**
  - The `put` p50 is 3.17 to 3.24 ms, against 1.69 to 1.71 on tmpfs. That is
    1.5 ms more, about 2.3 syncs.
  - The leader's wait from learned to released in its journal is 1.13 to
    1.22 ms, against 0.21 to 0.22 on tmpfs. That is 1.0 ms more, about 1.5
    syncs.
  - So about one sync comes before learning: the proposal row at the
    leader and the pre-acceptance rows at the followers, in parallel.
    Then about one and a half come after it: the execution group's own,
    behind the leader's ACCEPT row when that is the group still out.
  - The appender has one group out at a time (task-d54). At 95% fast
    decisions, that ACCEPT row is a write no decision read, and it delays
    the execution group.
- **At 10 callers p99 hardly moves with the disk.** The `put` p99 is 21.9
  to 28.6 ms on tmpfs and 25.4 to 29.3 ms on the disk, and the p50 is
  4.8 to 5.3 ms against 9.0 to 9.6. Locally, at this load, the tail is
  set by queueing and CPU, not by syncs. On the runner a sync takes about
  2.3 ms, so the two or three in series are a larger share there.
- **The projection under `strict`:**
  - It commits about once a journal group: 2.8 to 2.9 times a command
    at the leader at 1 caller, and 1.0 to 1.1 at 10. Each commit uses
    redb's two-phase durability (Section 17.3.4).
  - Since task-d63 none of it is on a result's path.
  - It is on the same disk, though: the materializer's commits take 2.8
    to 2.9 ms a command at the leader at 1 caller on the disk. That is
    more than its journal's 1.9 to 2.1 ms.

**At `replay`** (review of #179). The same script, with
`COORD_HARNESS_JOURNAL_PROFILE=replay`, on the disk and on tmpfs:
- **The same groups and the same syncs a command.** The leader's are
  2.90 to 2.91 at 1 caller and 1.04 to 1.10 at 10. The three groups
  in series at the leader are unchanged.
- **Each journal sync is faster on the disk.** It is served in 0.48 to
  0.53 ms at 1 caller and 0.66 to 0.74 ms at 10, against `strict`'s
  0.66 to 0.71 and about 1.06. A quarter to a third of a journal sync's
  time under `strict` is the projection's durable commits sharing the
  disk.
- **The materializer's commits** take 0.58 to 0.61 ms a command at the
  leader at 1 caller, against 2.8 to 2.9 ms. There are as many commits,
  but they are working ones.
- **The wait from learned to released in the journal** is 0.76 to
  0.95 ms at 1 caller and 1.29 to 1.44 ms at 10, against 1.13 to 1.22
  and 1.84 to 1.96.
- **The `put` service time on the disk:**

  | Callers | Profile | p50 (ms) | p99 (ms) |
  | --- | --- | --- | --- |
  | 1 | `replay` | 2.15 to 2.35 | 8.5 to 13.8 |
  | 1 | `strict` | 3.17 to 3.24 | 7.4 to 14.6 |
  | 10 | `replay` | 6.5 to 7.1 | 21.0 to 23.8 |
  | 10 | `strict` | 9.0 to 9.6 | 25.4 to 29.3 |

  On tmpfs `replay`'s p50 is 1.33 to 1.56 ms at 1 caller and 4.2 to
  4.5 at 10.

**For task-d84.** Merging a turn's groups is not built. The writes that
take separate syncs at low load are the ones that wait on each other's
durability, and at load they already share. Neither reaches task-d72's
`service` p99. What is left on the path is in series. The plan's entry
names three levers for a design step, in the order review of #179 set.
The first is a fresh proposal's ACCEPT row in its proposal batch, which
takes the leader's second sync off the path at low load. The second is
a result released once it is decided at a quorum and executed in
memory, before its execution group is durable. The third, the leader's ACCEPT
row deferred until the fast path fails, comes only if the fast share
proves high.

## Cost a command over executed history (R2, for task-d27)

The #173 carry's `service` row lost 17% of its rate over 300 s, and the
register runs about 10% over 120 s. task-d27's note asks whether cost a
command rises with executed history (#174 review asked for the reading
locally, now).

**The setup.** `scripts/bench/command-cost.sh` with `MEASURED=750000`,
`REPEATS=1`, 10 callers, three voters on one host, `replay`
(`COORD_HARNESS_JOURNAL_PROFILE=replay`), stores on tmpfs, task-d84's
branch's release build. About 304,000 commands executed in 400 s. Each
voter's metrics snapshot every second, reduced to CPU a command per 30 s
window.

| Window (s) | Commands | Leader: process / domain CPU ms a command | A follower: process / domain |
| --- | --- | --- | --- |
| 1 to 31 | 24,813 | 1.345 / 0.490 | 1.151 / 0.404 |
| 91 to 121 | 24,247 | 1.464 / 0.489 | 1.266 / 0.414 |
| 181 to 211 | 24,158 | 1.450 / 0.478 | 1.275 / 0.398 |
| 241 to 271 | 19,682 | 1.892 / 0.526 | 1.671 / 0.439 |
| 301 to 331 | 24,203 | 1.482 / 0.482 | 1.272 / 0.398 |
| 361 to 391 | 24,059 | 1.484 / 0.481 | 1.314 / 0.403 |

**What it says:**
- **The domain loop does not grow with history.** It holds at 0.48 to
  0.53 ms a command at the leader and 0.39 to 0.44 at a follower, from the
  first window to the last.
- **The process steps up, and does not slope (#174 review).** The
  leader's process goes from 1.345 ms a command in the first window to
  1.45 to 1.48 in every later full window but 241 to 271 s (1.892), and a
  follower's from 1.151 to 1.27 to 1.31. The first publication falls near
  the end of the first window, so the 10 to 14% is the publications
  starting, not history slowing the path.
- **A publication grows with the position it represents:**

  | Records represented | Export (s) | Write (s) |
  | --- | --- | --- |
  | about 73,000 | 1.0 to 1.3 | 0.2 to 0.3 |
  | about 318,000 | 4.3 to 5.5 | 1.4 to 2.7 |
  | about 594,000 | 8.1 to 8.8 | 5.7 to 6.2 |
  | about 789,000 | 9.3 to 11.0 | 6.5 to 8.0 |

  task-d51 moved the export off the domain thread, which is why the loop
  stays flat.
- **Its size.** The four publications' export and write sum to about 37
  to 44 s against 304,000 commands, 0.12 to 0.14 ms a command a voter,
  which is the step. That is about 16 to 26 µs a record represented: 12
  to 18 to export, and a write that rises from about 3 to 10 µs a record
  as the image grows. On the runner's 120 s register row, one publication
  near 65,536 records would cost a voter about 1.1 to 1.7 s, 0.15 to 0.2
  ms an operation over five voters.
- **Who owns it.** task-d27's trim cannot be in the batch: trimming stays
  off by default until task-d32, which needs task-d41's chain. So the
  batch's lever is the publication's own cost (task-d92), starting from a
  profile of one publication's `checkpoint` thread and a per-thread split
  of the process's CPU per window. The trim stays the long-run bound, and
  its first reading, the rows exported by kind at two positions, waits
  for it.

## A local checkpoint publication's cost a record (task-d92)

R2 found the process's cost a command steps up once local checkpoint
publications start, and that the step is the publications' own export
and write. This is the profile task-d92 asked for, and its lever.

**The setup.** R2's: `command-cost.sh` with `MEASURED=750000`, 10
callers, three voters on one host (x86_64, 4 CPUs), `replay`, stores on
tmpfs. Every 0.5 s a script looked for a new `checkpoint` thread in a
follower and ran `perf record -F 199 --call-graph dwarf` on it while it
lived. Every voter's threads were read from `/proc` each 5 s. The base
is `df72e28`.

**The profile** (a follower's 13 publications and reclaims, 8,715
samples), each sample put under the publication step it ran in:

| Step | Share | Of it, the kernel zeroing fresh pages |
| --- | --- | --- |
| The export's encode of each chunk (for its length and digest) | 32.6% | 23.5 points |
| redb's scan | 20.6% | 0.9 points |
| Writing and syncing the files | 15.6% | |
| Verifying the image (its encode of each chunk) | 10.1% | |
| The store's write (its encode of each chunk) | 9.9% | |
| The export's rows (copied out of each page) | 5.9% | 3.0 points |
| Dropping the image, and the rest | 5.3% | |

- **Each chunk was encoded three times,** at 53% of the thread
  together: once by the export, once by `verify_local`, once by the
  store's write.
- **Each encode went a byte at a time.** serde serializes a `Vec<u8>`
  as a sequence, and postcard pushes each `u8` on its own
  (`serialize_u8` and `Vec::push` under `RowV1`'s fields).
- **Its buffer grew by doubling,** and the pages each growth faulted in
  were zeroed by the kernel: 27% of the thread, almost all of it under
  the export's encode.

**The change** (the image's bytes do not change):
- `RowV1`'s key and value serialize as bytes. postcard writes a
  sequence of bytes and bytes alike, a varint length and the bytes, so
  the encoding is the same; a test pins it against the derived form at
  every varint width.
- `ChunkV1::encode` sizes its buffer for the chunk before it writes.
- `LocalCheckpointStore::write` writes each chunk from the bytes its
  verification encoded (`verify_local_each`), so a publication encodes
  a chunk twice, not three times. An image that does not verify leaves
  no pending directory.
- The export moves each scanned row into the image instead of copying
  it, and verification compares keys by slice.
- Each chunk after the first is encoded into the buffer the one before
  it used (`ChunkV1::encode_into`), in the export and in verification.

**The pair.** The base against the head, alternating; the head was
read twice: with the first four changes (head 1), and with the reused
buffer too (head 2). µs a record is every voter's export and write over
the records each publication represented; CPU is each voter's process a
command.

| Side | Publications | Export µs/record | Write µs/record | Total µs/record | Export and write ms a command a voter | Process CPU ms/cmd (n1, n2, n3) |
| --- | --- | --- | --- | --- | --- | --- |
| base | 33 | 6.07 | 2.50 | 8.58 | 0.145 | 0.970, 0.834, 0.820 |
| head 1 | 36 | 4.83 | 0.70 | 5.54 | 0.108 | 0.950, 0.817, 0.802 |
| base | 33 | 5.89 | 2.07 | 7.96 | 0.135 | 0.959, 0.830, 0.813 |
| head 1 | 36 | 4.68 | 0.78 | 5.46 | 0.106 | 0.955, 0.820, 0.806 |
| head 2 | 36 | 4.80 | 0.85 | 5.65 | 0.112 | 0.942, 0.810, 0.797 |
| base | 33 | 5.40 | 1.92 | 7.33 | 0.124 | 0.968, 0.840, 0.823 |
| head 2 | 36 | 4.64 | 0.80 | 5.44 | 0.107 | 0.940, 0.810, 0.793 |

**What it says:**
- **A publication costs about 30% less a record:** 7.33 to 8.58 µs
  against 5.44 to 5.65. The write falls by two thirds; the export by
  about a fifth.
- **The process's CPU a command falls 2 to 3.6% at every voter** with
  both heads. The head fits three more publications into the same run,
  because each takes less time; publications stay on the same cadence
  (records and time), so that is more images, not less work counted.
- **The reused buffer moves the publication's time within the spread.**
  Both of its runs read the process about 1% lower than either run of
  the first head, which is near the spread too; it stays, since it is
  four lines and removes the faults a chunk.
- **What leads now** (the head's profile, 1,107 samples): redb's scan,
  44.5% of the thread, then the export's encode at 26%, nearly all of it
  zeroing fresh pages (before the reused buffer). The scan is the
  engine's; it is not this task's.
- **On the runner,** R2 sized a publication at the register row's
  length at 0.15 to 0.2 ms an operation over five voters. A third less
  is about −0.05 ms an operation. The batch's pairs read it.

## A fresh proposal's acceptance in its proposal batch (task-d89)

task-d84's reading had the leader syncing three times a command at one
caller, each once the one before it was durable: the proposal row, its
ACCEPT row, and the execution group. When the dependency guard passes as
the leader proposes, the proposal batch now carries the ACCEPT row
(design Section 4.7). The leader accepts each of its own proposals as it
proposes it, so every later command's guard passes too: in steady state
every fresh proposal takes the merged batch, at any load. Learning starts
from ACCEPT, so the old order also kept the leader from committing a
command before its proposal was durable; that gate is now explicit
(`Learner::commit_learned_where`), and a model test pins it.

**The reading.** task-d84's script, base #179's head (`df72e28`)
against the head, alternating, two runs a side, three voters on one host,
stores on the local disk, 2,500 operations at 1 and 10 callers. CPU is
every voter's process a command, summed. Latency is the bench's `service`
time for puts.

| profile | callers | side | `ok`/s | leader syncs/cmd | leader protocol groups/cmd | syncs/cmd, voter mean | CPU/cmd, all voters (ms) | put p50 (ms) | put p99 (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| strict | 1 | base | 755, 779 | 2.91 | 2.00 | 2.45 | 6.91, 6.43 | 2.06, 1.86 | 4.11, 4.20 |
| strict | 1 | head | 831, 785 | 2.00 | 1.00 | 2.13 | 6.00, 6.23 | 1.76, 1.83 | 3.11, 4.60 |
| strict | 10 | base | 1648, 1632 | 1.14, 1.16 | 0.98, 1.00 | 1.10 | 3.87, 3.90 | 5.55, 5.55 | 14.6, 15.2 |
| strict | 10 | head | 1714, 1624 | 0.99, 0.98 | 0.66 | 1.03 | 3.59, 3.71 | 5.33, 5.52 | 12.6, 16.2 |
| replay | 1 | base | 846, 866 | 2.91 | 2.00 | 2.45 | 5.75, 5.68 | 1.68, 1.64 | 5.92, 7.98 |
| replay | 1 | head | 884, 853 | 2.00 | 1.00 | 2.15 | 5.47, 5.55 | 1.55, 1.57 | 8.73, 9.77 |
| replay | 10 | base | 1822, 1804 | 1.13, 1.06 | 0.93 | 1.06 | 3.29, 3.32 | 5.09, 5.13 | 15.3, 16.2 |
| replay | 10 | head | 1780, 1892 | 0.91, 0.90 | 0.61 | 1.01 | 3.35, 3.22 | 5.21, 4.49 | 14.6, 15.6 |

**What it says:**
- **The leader's second sync is gone.** At one caller its protocol groups
  fall from two a command to one, and its syncs from 2.91 to 2.00, as
  task-d84's reading predicted. At ten callers its syncs fall 14 to 18%.
- **CPU falls with them,** 3 to 10% over the voters at one caller, and
  flat to 5% at ten.
- **Latency moves less than a sync.** A sync on this host's disk is
  about 0.3 ms, and at one caller the put p50 falls 0.1 to 0.3 ms. The
  p99 at one caller under `replay` is worse in both head runs, 8.7 and
  9.8 ms against 5.9 and 8.0, above both base runs. The base's own two
  runs differ by 2 ms, so two runs a side do not settle it.
- **Read again at one caller under `replay` (#180 review):** six more
  runs a side, alternating, with the same binaries. The host was about
  40% slower than for the table above (`ok`/s about 530 against 860), so
  these runs are compared with each other only.

  | side | `ok`/s | put p50 (ms) | put p99 (ms) | CPU/cmd, all voters (ms) |
  | --- | --- | --- | --- | --- |
  | base | 475 to 550 | 2.59 to 2.97 | 9.0, 10.1, 10.5, 11.5, 12.2, 14.4 (median 11.0) | 8.50 to 9.27 |
  | head | 504 to 571 | 2.42 to 2.59 | 6.4, 6.9, 8.8, 9.5, 12.7, 13.9 (median 9.1) | 7.84 to 8.53 |

  The head's p99 isn't worse: its median is lower, and the two sides'
  ranges overlap. Its p50 and CPU are lower in every pair, and its
  `ok`/s is higher in five pairs of six. So the first reading's p99 was
  noise. That fits the change: the gate keeps the leader's commit where
  it was, after the proposal is durable, so nothing should add latency
  at one caller. On the runner's disk a sync is about 2.3 ms, which is the
  size the plan gave this lever.

**Checks.** coord-consensus's suites. The protocol simulator at 1,000
seeds a row and size, 13 of 13 with catch-up (1,009 s) and without
(1,107 s).

## The waits' tails on the metrics line (task-d97)

The `service` row's p99 is several times its p50 (task-d72's batch),
and the metrics line could not say which wait made it: every wait on it
is a sum, so a reader gets a mean a command and nothing about the tail.
Three waits now also go out as distributions:

- **The leader's learned to released,** in all and by part
  (`cost.release.distributions`: `predecessors`, `group`, `journal`,
  `whole`), over the same commands as the sums.
- **The read barrier's wait,** arrival to answer (`cost.reads.waited`),
  at the barrier's millisecond resolution.
- **The domain loop's run-queue time a pass**
  (`cost.cpu.domain_scheduling.run_queue_per_pass`): the first pass to
  start 10 ms or more after the last sampled one reads the thread's
  `schedstat` at its start and again at the next pass's start, so a
  sample is the pass's own preemptions and the wait to run once
  something woke it. Two reads of a `/proc` file every 10 ms; the total
  run-queue time beside it is unchanged. (It was one pass in 16 until
  task-d115: on a busy leader that was 35 of its loop's 55 system calls
  a turn.) Idle passes
  outnumber working ones many times over, so the samples whose pass
  executed a command also go into `run_queue_per_working_pass`, which
  compares with the commands' own tails.

Two more close the end-to-end account (#191 review), so a tail outside
the three parts above reads as somewhere, not as "not in these":

- **Arrival to answer at the node that took the request**
  (`cost.answered.writes`, `cost.answered.reads`). The transport stamps
  a request when its frame has been read off the stream, the stamp rides
  with the caller's stream while it is held, and the wait is recorded
  when the answer is handed back to the transport. It counts answers
  from consensus, from the read barrier and from a retained result; an
  answer at the door, a refusal or a binding, is not an operation's and
  is not counted. Beside the client's latency it splits the client's
  tail into the server's and the network's, and beside the parts it
  says how much of the server's they hold, including what runs on the
  transport's threads rather than the domain loop's.
- **The leader's round, submission to learned**
  (`cost.release.distributions.round`): a submission's arrival at the
  leading voter's loop, the first one for a command submitted twice, to
  the leader learning it. A command learned without a submission
  stamped, one recovered, is not in it.
- **The journal's and the projection's jobs, at every voter**
  (`cost.waits.appender_jobs.served_each` and `queued_each`, the same for
  `materializer_jobs`). Each job's served time is, for the appender, an
  append and its sync: the disk's own tail, which tells a round's p99
  that is the disk from one that is queueing or hops (#191 review). The
  pipeline threads count them in `coord_storage::latency`'s buckets,
  which the daemon's distributions use too.

A distribution is cumulative like the rest of the cost: log-linear
buckets in microseconds, four an octave from 4 µs to 2^26 µs (104
buckets, each within a fifth of its values), with the longest value
seen. It prints sparse, as `[bucket, count]` pairs and the longest, so
an idle voter's line hardly grows. A quantile is read as the upper edge
of the bucket its rank falls in, never past the longest.
`scripts/ci/command_cost.py table` prints p50, p99 and the longest of
each, from a voter's last snapshot, in a fourth table. A line written
before task-d97 reads with empty distributions, which have no quantile
rather than a zero one.

## Why a lowering group ends (task-d73)

task-d47's loop flushes only once no event is ready, after 64 events
(`FLUSH_EVENTS`), or once `FLUSH_QUEUED` records are queued. task-d73
counts each flush by its cause, in `Cost::flush_causes` (named so
beside task-d102's `Cost::flushes`, which counts the events before each
flush):
- `idle`: the `owes_flush` arm, which fires when no event is ready;
- `events`: the 64-event bound;
- `queued`: a full group;
- `appending`: beside any of these, a flush while an append is out.

`command_cost.py table` prints them a command.

**The setup.** Three voters on one host (x86_64, 4 CPUs), `replay`,
stores on tmpfs, 20,000 operations, at 10 and 30 callers. The binaries
carry this entry's counters over task-d89's head, the shape the batch's
head side takes.

| callers | node | idle | event bound | full group | while appending | commands/append | commands/commit |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10 | n1 | 0.828 | 0.001 | 0.000 | 0.016 | 1.22 | 1.28 |
| 10 | n2 | 0.969 | 0.001 | 0.000 | 0.024 | 1.05 | 1.12 |
| 10 | n3 | 1.034 | 0.002 | 0.000 | 0.015 | 0.98 | 1.04 |
| 30 | n1 | 0.349 | 0.010 | 0.000 | 0.008 | 2.83 | 2.93 |
| 30 | n2 | 0.507 | 0.005 | 0.000 | 0.009 | 1.98 | 2.08 |
| 30 | n3 | 0.513 | 0.012 | 0.001 | 0.012 | 1.94 | 2.07 |

Flushes are a command; n1 is the leader.

**What it says:**
- **Almost no group ends while events are ready.** As shares of each
  voter's flushes (the table is a command): 99.8 to 99.9% find nothing
  ready at 10 callers, and 97.2 to 99.0% at 30. The 64-event bound and a
  full group are the rest: 0.1 to 0.2% at 10 callers and 1.0 to 2.8% at
  30, at most 0.013 a command. A larger bound could merge only those,
  about one flush in eighty commands. So task-d47 already groups what
  there is, and C3 (task-d72) has nothing worth building.
- **An append out rarely holds a flush back on tmpfs** (1.4 to 2.5% of
  flushes). On
  the runner's disk, where an append takes about 2.3 ms, the queue
  already grows behind each append.
- **The materializer's cost is per record more than per commit.** Its
  served time at the leader is 0.167 to 0.171 ms a command at 10 callers
  and 0.137 to 0.144 at 30. A line through the two gives about 60 µs a
  commit and 115 µs a record. task-d86's cadence is re-sized from that:
  −0.03 to −0.09 ms an operation at the register row, against the
  −0.15 to −0.30 first sized.

**The bounded wait is not taken.** A wait of a few hundred microseconds
would at most double the groups at 10 callers. That saves about half a
commit (about 30 µs at the materializer) and half an append a command a
voter, plus the datagrams a flush sends, which C1 and C2 already cut.
It adds up to the wait to every command, and the `service` row's p99 is
what the batch is furthest from. At one caller, where that p99 is read,
there is nothing to group. The counters stay for the batch's pairs.

## The api plane's frames by kind (R3, for task-d88)

The api plane carried more datagrams than the peer plane in #155's pairs,
and nothing said what. Each node now counts the frames it hands its
transport, and takes from it, on api connections, by kind
(`traffic.api_frames`, read per command by `command_cost.py`). QUIC packs
frames into datagrams as it sees fit, so datagrams can't be split by
kind; the frames can.

**The reading.** The batch's head as #185 assembles it (#179 with #178,
#180, #184, #182 and #186) with these counters. Three voters on one host,
each a frontend, 30 callers, the default mix, `replay`, stores on tmpfs,
150,000 operations (2,107 `ok`/s). Per command executed:

| frames a command | n1 (leader) | n2 | n3 | all |
| --- | --- | --- | --- | --- |
| submissions sent to a voter elsewhere | 0.98 | 0.49 | 0.53 | 2.00 |
| reads sent to the leader (task-d50) | 0 | 0.34 | 0.35 | 0.70 |
| fast acknowledgements returned to a collector | 0 | 0.76 | 0 | 0.76 |
| slow acknowledgements returned | 0.51 | 0.76 | 0.74 | 2.00 |
| leader replies returned | 0.51 | 0 | 0 | 0.51 |
| releases returned | 0.51 | 0 | 0 | 0.51 |
| read answers returned | 0.70 | 0 | 0 | 0.70 |
| callers' frames taken | 0.60 | 0.59 | 0.62 | 1.80 |
| collectors' frames taken | 1.21 | 0.75 | 0.74 | 2.70 |
| api datagrams sent | 3.65 | 3.19 | 3.12 | 9.97 |
| peer datagrams sent | 2.39 | 0.94 | 0.74 | 4.07 |

**What it says:**
- **The api plane is the larger plane, about 10 datagrams a command
  against the peer plane's 4.** Frames sent on it come to about 9 a
  command (the submissions, reads and returned frames above, and about
  one answer a caller's frame, which isn't counted), so about 1.1
  datagrams a frame. The peer plane sends
  about 9 frames on 4.1 datagrams, 0.45 a frame.
- **Why:** task-d61's several frames a stream is granted on the peer
  plane only, and coordd hands each frame it returns to a collector to
  the transport alone (`return_to_collector`, one `send` each), where a
  turn's peer frames go together (`send_turn`). So every frame between a
  collector and a voter is a stream of its own.
- **The lever, recorded before it is built:** several frames a stream
  on links between a collector and a voter, and a turn's frames for one
  connection handed over together. At the peer plane's batching, the 7.2
  collector-to-voter frames a command take about 4.7 datagrams fewer,
  about a third of the voters' sends. The workers' cost follows datagrams
  (task-d70's third step), so it is sized at −0.15 to −0.4 ms an
  operation at the register row.
- **The lever, built and measured, not kept.** The voter grants a
  collector's api link a new capability (`0x0021`) and sends what it
  returns to that collector several frames a stream, and coordd hands a
  step's frames for one connection to the transport together. A
  stream the collector opens (a submission or a read) still carries one
  request. The code is on `claude/task-d88-deliveries-per-stream`
  (`0c5e122`), with its transport tests and its `spec/wire-v1.md` entry.
  A local pair on the same head, with the lever and without, alternating,
  four runs a side, 30 callers, `replay`, tmpfs, 50,000 operations:

  | side | `ok`/s | CPU/cmd, all voters (ms) | api datagrams sent/cmd | peer datagrams sent/cmd |
  | --- | --- | --- | --- | --- |
  | without | 2476, 2598, 2598, 2605 | 2.393, 2.474, 2.388, 2.262 | 10.47, 10.95, 10.71, 10.48 | 4.21, 4.39, 4.28, 4.17 |
  | with | 2485, 2594, 2587, 2551 | 2.403, 2.367, 2.278, 2.375 | 9.31, 9.35, 9.20, 9.31 | 4.28, 4.37, 4.33, 4.36 |

  The api plane's datagrams fell 13% (10.65 to 9.29 a command), a third of
  what the sizing assumed. Only the returned direction is batched, and a
  step seldom holds more than a frame or two for one collector. The
  voters' CPU didn't move: the means are 2.379 and 2.356 ms, and two
  pairs went each way. That's −0.02 ms against the −0.15 to −0.4 it was
  sized at. A wire capability for no CPU is not worth carrying, so it
  stays off the stack. Batching the submission direction too would mean
  answering a collector's requests on a stream other than the one they
  came on, and this reading gives no reason to expect more from it.
- **Not this task's:** which frames a collector needs. A follower in
  the fast quorum returns both its fast and its slow acknowledgement, and
  the slow one counts only when the fast path does not hold. Changing what a
  frontend learns from is a design step of its own.
- **On the carry since.** Task-d115's lever 4 hands a round's frames for
  one collector to the transport together (`return_to_collectors`,
  `offer_many`), and what a full queue refuses is kept and offered again
  (`coord_daemon::unreturned`). The counts by kind are taken where the
  transport admits a frame, on the first offer or a later one, so a frame
  kept and offered again is counted once. The table above was read before
  that, on one `send` a frame.

## A voter's policy bounded in staleness: what the tests pin (#320)

#320 bounds how long a voter's frontend answers from its own policy: it
asks the leader it follows every half allowance (`Freshness`,
`0x0108`), the leader answers once a round started after the ask
arrived has confirmed and its read index has executed, and the voter
stamps the ask's send time once its committed projection has reached
the answer's position. Design 6.4 states the rule. The follow-up to
#320's review adds the tests and limits below.

- **A stale node refuses a bind before it reads the token.**
  `PolicySource::fresh` is asked before the token is verified, and the
  refusal is its own, `BindError::Stale`, closed as
  `Rejected` with the reason "bind unavailable". A token that would
  fail verification gets the same answer on a stale node as a good one
  (`a_stale_policy_holds_output_and_loses_the_watch_rather_than_denying`),
  so the reason says nothing about the token. The kine client returns
  `ErrBindUnavailable`, which the backend maps to gRPC `Unavailable`,
  and keeps its token (`TestBindUnavailableKeepsTheToken`, with a
  control that a refused token is still dropped once). The SDK's
  `binding_unavailable` closes the connection and keeps the credential.
- **An answer after the ballot moved still counts for the ask it
  answers.** A later ballot's commits need a quorum that left the ask's
  ballot after confirming, so they follow the ask's arrival, and the
  answer covers only what was committed before it.
  `an_answer_after_the_ballot_moved_still_stamps_its_send_time` pins
  that the old leader's answer stamps its ask, an answer from the new
  leader to an ask it never got is ignored, and the new leader's answer
  to its own ask stamps that ask.
- **A domain whose every voter is stale still turns fresh.** No client
  write can be the first proposal, since no bind is admitted. A leader
  with nothing proposed has no read index, so lease renewal proposes
  `EstablishLeaseAuthority` for it.
  `an_idle_leader_proposes_so_a_stale_domain_turns_fresh` pins the
  wiring from `Expiry::renew` through the domain; without the renewal
  the leader holds the ask and the voter stays stale
  (`only_a_confirmed_ask_opens_the_policy`).
- **One origin cannot take the leader's places.** A leader holds 256
  asks, and 4 from one connection or its own voter
  (`ASKS_HELD_PER_ORIGIN`). At most about three of a voter's asks can
  still make it fresh, so 4 is room for those and one more.
  `a_leader_holds_a_bounded_number_of_freshness_asks_from_each_origin`.
- **End to end.** `a_cut_off_voter_stops_binding_and_binds_again_once_healed`
  (`bins/coordd/tests/multi_host.rs`) runs three voters with a 2 s
  allowance, stops two with `SIGSTOP`, and checks that the third goes
  stale and refuses a bind ("a binding was refused: Stale" in its log)
  past the allowance, then that it turns fresh and binds again once the
  two continue. A revocation in between is not driven end to end:
  coordd has no command that revokes a session, so the revocation half
  stays with the `coord-session` tests.
- **Left as is for alpha.** The allowance runs on the monotonic clock,
  which stops in suspend: a voter resumed after a freeze answers for at
  most what was left of one allowance. A leader built before #320
  closes the link on `0x0108`, so a voter with the bound under it stays
  stale; voters move to the bound together. The stale transition is a
  log line, not a metric.

## A disclosure the projection is behind for is held, not answered pending (task-d93)

A follow-up to task-d74 (#167 review). The frontend's output gate reads
this node's materialized projection, and a session no barrier on this
node has shown yet is "not yet", not "no" (the section above). The gate
answered such a disclosure `Pending`. That was rare while every voter
learned a command from every other voter's acknowledgements. Under
task-d74's routing a follower learns it from the leader's commit
frontier, one leader turn and a hop later, so a read right after a bind
at a follower is answered `Pending` more often. CI on #167's stack
merge hit it once, in a leader-restart test. The client library reports
a `Pending` read as unknown, and resolving a read that went to the
barrier finds nothing, so the application has to read again, and a
Jepsen history records the read as indeterminate.

**The gate holds the disclosure.** `BoundFrontend::deliver_at` (coordd's
path for every release) keeps a delivery whose session this node has
not projected, rather than answering it. `release_held` gates each held
delivery again against a fresh barrier, and hands out the ones whose
session the projection now shows, disclosed or refused as the gate
decides. It answers `Pending` for any still behind at its hold's end:
the client's own deadline, or `GATE_HOLD_MILLIS` (2 s) after the hold
began, whichever is earlier. coordd calls it after every flush and every
settle (`stops_on`), which is when the projection moves, on every turn,
and at the earliest hold's deadline, which `next_deadline` wakes for. A held
delivery goes with its connection. The hold is bounded at the frontend's
request bound, past which it answers `Pending` at once.

**What a release is authorized by doesn't change.** A held delivery is
gated again when it goes out, against the barrier at that moment. That's
the same barrier a caller who asked again then would have been gated
against, and the gate's rules are unchanged. A session a barrier showed
and no longer shows is still refused, not held. A retained answer isn't
held, since its caller is answered within the call on the stream it
retried on; it is answered `Pending` as before (`deliver` keeps that
behaviour, and `deliver_retained` uses it).

**On the carry, a release is gated as an answer is** (#313 review).
coordd builds both barriers in `answer_policy`: over the applier's read
view, so a grant revoked in a group the projection hasn't committed yet
is seen (#281), and only while the voter's policy is fresh (#320). A
release over the committed store alone could miss such a revoke, and
wasn't bounded by the staleness cap. With the policy stale, a held
disclosure is answered `Pending` when it is released, as an answer
would be: stale is "not yet", not a denial. One the policy can't be
read for is withheld.

**A held disclosure keeps its request's record** (Codex on #98). The
release gates a disclosure from its request's record: its namespace and
keys. The frontend forgets a settled record once the dispatcher no
longer holds its key, and the dispatcher lets a leader read's answer go
when it is answered. So requests arriving while the projection lagged
could forget a held read's record, and its release was refused with a
final `OUTPUT_WITHHELD`. The gate's held keys now count as held when
the frontend forgets records, and in that bound.

**The stopgap goes.** `c01a397` had the two leader-restart tests present
a read again while their node answered `Pending` (`read_projected`). It is
reverted, and the tests read once.

## The projection's share of the disk

The etcd comparison's 60 s readings on GitHub's runners gave TupleSky
less than the short readings before them had: 0.42 to 0.46x of etcd's
writes a second at 30 callers on Neoverse-V3 runners, against 0.55x over
seconds. The disk was the reason. The runners' disks are capped (`fio`:
19,700 writes/s and 340 MB/s on the Neoverse, 34,700 and 222 MB/s on a
Xeon 6975P-C), and five voters on one of them sat at the cap: 19,200 to
19,500 writes/s, or 215 MB/s, where etcd used 11,000 to 12,000 and 72 to
116 MB/s. A short reading ends before the cap's burst allowance does.

**Where the bytes went.** All five voters, 30 callers, half puts and
half contended transactions of 256 B, on a disk held to the Neoverse
runner's cap (cgroup blkio throttle), 60 s a reading:

| `projection_durable_ms` | ops/s | put p99 | device KiB/op | device writes/op |
|---|---|---|---|---|
| 100 (64 commits, 4,096 records) | 3,356, 3,384 | 27 ms | 50 | 5.5 |
| 1,000 | 3,728, 3,819 | 18 ms | 37 | 2.6 |
| 2,000 | 3,773, 3,798 | 21 ms | 34 | 1.9 |
| 5,000 | 3,602, 3,748 | 25 ms | 31 | 1.4 |
| etcd 3 (TLS) | 5,204, 5,483 | 13 ms | 11 | 1.7 |

The journal's part is 13 KiB, half of it the zeroes written ahead of the
data. The rest is redb's durable commits: each writes every page changed
since the last one, and most of the pages a second of load changes are
changed many times in it.

**What a longer interval costs.** Not memory: resident sets were 107 to
116 MiB at 30 callers whatever the interval, and 116 to 139 at 120. The
projection's file grew by 5 to 12%. A follower killed under load (`kill
-9`) replayed 1,813 records in 39 ms at 2 s, against 23 in under a
millisecond at 100 ms, and served 1.3 to 1.6 s after its restart in
either case: the start's time goes to reading the journal. A domain that
goes idle makes the last commits durable with a sync of its own. There are
now up to a second of them (14 to 33 MB at 1,000 to 3,000 commands a
second, in a simulation of redb's tables), so that sync runs on the materializer's thread: on the domain's,
as it did, a request that came in that moment would wait for it.

**The syncs and the images in between** (runs 52460193115 and 52463259774
to 52463271382 on `vicaya/tuplesky-perf`). A 2 s interval alone made the
p99 worse on the EPYC runners: a sync of tens of megabytes, or an image
of every voter at once, held the journals' writes back for seconds. So a
sync goes to the device in pieces of 256 KiB in file order
(`coord-writeback`; 32 to 256 KiB made no difference), voters that share
a clock make their projections durable at turns of their own, and an image
is written at 16 MiB/s, doubled every 5 s. A page the kernel failed to
write in a piece fails that sync and every later one, since a later
`fdatasync` would not report it. TupleSky against etcd, by runner, with
the settings of alpha.2 and with all of these:

| runner | writes, 30 callers | p99, ms (etcd) | writes, 120 callers |
|---|---|---|---|
| EPYC 7763 | 0.91 → 1.08x | 36 → 20 (19) | 0.71 → 0.77x |
| EPYC 9V74 | 0.60 → 0.91x | 42 → 17 (16) | 0.52 → 0.69x |
| Xeon 6973P-C | 0.58 → 0.81x | 42 → 17 (12) | 0.50 → 0.63x |
| Xeon 6975P-C | 0.72 → 0.85x | 36 → 18 (11) | 0.57 → 0.63x |
| Neoverse-N2 | 0.82 → 1.03x | 33 → 16 (16) | 0.60 → 0.73x |
| Neoverse-V3 | 0.43 → 0.72x | 49 → 17 (8) | 0.36 → 0.60x |

**The least a write can cost the disk** (run 52475135478, nine runners,
two rounds of five sides). Medians over the runners, for writes and for
the mix of puts, reads and contended transactions, all five voters:

| build | writes, 30: of etcd's ops/s | p99, ms | KiB an op | server CPU, µs an op | writes, 120 | mix, 120 |
|---|---|---|---|---|---|---|
| before step 4 | 0.77x | 26 | 36 | 606 | 0.63x | 0.75x |
| history in segments, compressed | 0.77x | 21 | 31 | 595 | 0.67x | 0.81x |
| and no redo of the execution in the journal | 0.82x | 20 | 24 | 555 | 0.68x | 0.83x |
| and nothing durable but the journal | 0.90x | 18 | 18 | 555 | 0.71x | 0.87x |
| etcd | 1.00x | 12 | 14.5 | 478 | 1.00x | 1.00x |

The last three are throwaway builds, on the fork's `perf/floor`; only the
first part of the second row is built. So the journal alone, with one
copy of each command and one of its result, is 18 KiB a write, about 1.25
times etcd's, and the floor for this protocol without a change to what a
voter journals. **At 120 callers the disk is not what is left:** the
floor's build is still at 0.71 and 0.87x, on 508 and 393 µs of CPU an
operation against etcd's 390 and 398. Compression saved 1 KiB a write
with random values, so segments are not compressed.

**Executed history in segments** (task-d117, step 4). On a 4-CPU machine,
30 writers for 200 s: 49.8 → 39.1 KiB an operation at the device, p99
26.1 → 22.9 ms. 120 writers for 150,000 operations: 1.06x the operations
(1.01 to 1.11), 809 → 758 µs of server CPU an operation, and the resident
set 126 → 136 MiB, since the map holds up to two segments' rows.

On CI the first build of it (run 52479702274) was no better than the one
before it on the runners with a slower disk. All five voters cut their
segments at the same positions and wrote them at once, some 20 MB every
second or two, and the journals' syncs waited behind them: the p99 of 30
writers on Neoverse-N2 went from 17 to 24 ms. So a segment's file is now
written over most of the time until the next is due. Run 52491825709, nine
runners (6973P-C, two 6975P-C, 8573C, three EPYC 9V45, two Neoverse-V3),
three rounds, medians over the runners of the ratio to etcd and of the
p99 of puts:

| load | before step 4 | segments at once | segments spread out | etcd's p99 |
|---|---|---|---|---|
| 30 writers | 0.70x, 25 ms | 0.74x, 20 ms | 0.77x, 15 ms | 11 ms |
| 30, mixed | 0.93x, 14 ms | 0.95x, 15 ms | 0.99x, 12 ms | 10 ms |
| 120 writers | 0.58x, 56 ms | 0.59x, 47 ms | 0.60x, 42 ms | 30 ms |
| 120, mixed | 0.76x, 41 ms | 0.76x, 35 ms | 0.77x, 32 ms | 26 ms |

The resident set is about 20 MiB more in each (147 → 170 MiB for 30
writers; etcd 110).

**The loop must not wait for the materializer.** With each voter on a disk
of its own held to 3,000 writes a second and 125 MB/s, a trace of the
scheduler at 120 writers showed the domain loop asleep in
`Frontier::due_history`, 28 ms in every second and up to 10 ms at a time.
The loop asks at every turn whether a segment is due, which takes the
recovery map for writing, and a projection commit held it for reading all
the while it lowered. The commit now lowers over a copy, a pointer a
table, and the question is never waited for. The waits are gone from the
trace; three rounds gave 1.04x the operations (1.01 to 1.07) and a p99 of
83 ms against 97. etcd's there is 38 ms. What is left of the difference
is mostly CPU: five voters need 2.7 of the 3 CPUs they have, and each is
runnable without one for about as long as it runs.

**The event log in segments** (task-d117, step 4). What grew with a run
after that was `events_v1`: about 590 B a write (the value before and
after, and their metadata), kept until compaction and copied into every
image. It was 97% of an image after two minutes of writes, 158 MB. It is a
log by revision, as history is one by position, so it is kept the same way.
Run 52522236791, nine runners (two 6973P-C, 6975P-C, 8573C, EPYC 9V45 and
9V74, three Neoverse-N2), three rounds, medians over the runners of the
ratio to etcd, the p99 of puts, the bytes at the device an operation and
the resident set:

| load | history alone in segments | the event log too | etcd |
|---|---|---|---|
| 30 writers | 0.85x, 20 ms, 37 KiB, 222 MiB | 0.91x, 15 ms, 31 KiB, 204 MiB | 14 ms, 14 KiB, 178 MiB |
| 30, mixed | 1.03x, 15 ms, 26 KiB, 163 MiB | 1.07x, 13 ms, 22 KiB, 143 MiB | 13 ms, 12 KiB, 221 MiB |
| 120 writers | 0.65x, 49 ms, 33 KiB, 231 MiB | 0.69x, 43 ms, 28 KiB, 210 MiB | 38 ms, 8 KiB, 171 MiB |
| 120, mixed | 0.83x, 40 ms, 23 KiB, 228 MiB | 0.85x, 35 ms, 19 KiB, 205 MiB | 34 ms, 7 KiB, 276 MiB |

30 mixed callers are ahead of etcd on every one of the nine (1.03 to
1.27x). At 120 the difference that is left is CPU: 554 µs an operation
against 418 for writes.

With each voter on a disk of its own held to 3,000 writes a second and 125
MB/s, on one machine: 30 writers 1.16x the operations of the build before
(two rounds) and a p99 of 18 ms against 62; 120 writers 1.14x and 67 against
123 (etcd's 38). With a `Compact` every 25,000 puts: 1.13x (three rounds,
1.08 to 1.19) and 36 against 66 ms, at the same CPU.

The first build of it was wrong about memory: 201 MiB after 300,000 writes
where the one before had 171. A heap profile had 47 MiB of event rows in
memory, some 60,000 where 8,000 were expected. The rows a segment holds
left at the rate new ones came, one for one, and the next segment waits
until they are gone, so the log only grew. Now four go for each that comes
(145 MiB), and a test runs a load that never stops.

**What is left in the projection** is the current rows. redb is 4.6% of the
servers' CPU at 120 writers, so taking those out as well could save about
that much CPU and some 9 KiB of the bytes an operation (inferred from the
sizes), for a store of our own under every current read. Not taken.

**Where it stands against etcd.** Milestone 2's readings (#481) of
`78c846d6`, built with `scripts/build/pgo.sh` and with `worker_threads = 0`:
three pairs of 60 s each, five voters on one disk and three CPUs
(`etcd-parity` runs 52540093140 to 52540112516 on the fork). Throughput
against etcd's, and the p99 of every operation with etcd's in brackets:

| runner | mixed, 30 | writes, 30 | mixed, 120 | writes, 120 |
|---|---|---|---|---|
| EPYC 7763 | 1.33x, 14 ms (20) | 1.14x, 16 (18) | 1.03x, 42 (50) | 0.84x, 53 (53) |
| Xeon 6975P-C, three | 1.03 to 1.07x, 9 to 10 (11 to 12) | 0.86 to 0.90x, 11 to 12 (11) | 0.81 to 0.84x, 26 to 29 (28 to 30) | 0.64 to 0.68x, 33 to 37 (29 to 31) |
| EPYC 9V45, two | 0.93 to 1.01x, 11 to 12 (11 to 12) | 0.79 to 0.81x, 13 to 15 (10 to 11) | 0.73 to 0.76x, 29 to 34 (27 to 29) | 0.61x, 38 to 43 (27 to 32) |

At one caller it does 1.10 to 1.56x etcd's operations, at 0.67 to 0.91 of
its p50. The target is 1.0x in every cell on two CPU models, so it is
**not met**: 120 callers miss it on the newer CPUs, and so do 30 writers.

With a disk for each voter, as separate machines have, each held to 3,000
writes a second and 125 MB/s (one 4-CPU machine, five voters on three
CPUs, three rounds; alpha.2 at its defaults). The p99 is of puts, and the
memory is a voter's resident set:

| load | alpha.2 | this | with the profile | etcd |
|---|---|---|---|---|
| 30, mixed | 0.53x, 35 ms, 148 MiB | 0.89x, 19 ms, 114 MiB | 1.06x, 16 ms, 119 MiB | 15 ms, 114 MiB |
| 30 writers | 0.45x, 58 ms, 150 MiB | 0.75x, 25 ms, 113 MiB | 0.84x, 23 ms, 118 MiB | 17 ms, 95 MiB |
| 120, mixed | 0.46x, 86 ms, 152 MiB | 0.70x, 66 ms, 121 MiB | 0.76x, 66 ms, 121 MiB | 35 ms, 130 MiB |
| 120 writers | 0.44x, 106 ms, 160 MiB | 0.63x, 89 ms, 123 MiB | 0.69x, 71 ms, 127 MiB | 51 ms, 103 MiB |

By what limits it (`perf-lab` run 52540117101; short runs, three rounds,
four runners a row: one arm64 and three x86_64 of the Neoverse-N2 and V3,
6975P-C, 6973P-C, 8370C, EPYC 7763, 9V74 and 9V45). The median runner's
throughput against etcd's and the range, and the p99 of puts. Writes here
are puts alone:

| limit | load | alpha.2 | this, with the profile | p99, ms: alpha.2, this, etcd |
|---|---|---|---|---|
| CPU | mixed, 30 | 0.78x (0.69 to 0.82) | 1.13x (1.00 to 1.27) | 12, 10, 12 |
| CPU | mixed, 120 | 0.66x (0.63 to 0.71) | 0.97x (0.90 to 1.10) | 34, 30, 33 |
| CPU | writes, 30 | 0.62x (0.55 to 0.66) | 0.87x (0.77 to 0.98) | 13, 11, 12 |
| CPU | writes, 120 | 0.49x (0.45 to 0.51) | 0.72x (0.68 to 0.86) | 41, 40, 34 |
| the runner's disk | mixed, 30 | 0.79x (0.76 to 1.09) | 1.20x (1.17 to 1.39) | 51, 90, 90 |
| the runner's disk | writes, 120 | 0.49x (0.47 to 0.64) | 0.76x (0.72 to 1.05) | 169, 118, 132 |
| a flush of 5 ms | mixed, 30 | 1.43x (1.25 to 1.56) | 2.11x (1.87 to 2.32) | 19, 14, 33 |
| a flush of 5 ms | mixed, 120 | 0.91x (0.82 to 1.23) | 1.34x (1.32 to 1.78) | 39, 32, 41 |
| a flush of 5 ms | writes, 120 | 0.66x (0.62 to 0.74) | 0.99x (0.90 to 1.23) | 51, 37, 44 |
| 5 ms round trip | mixed, 120 | 0.76x (0.74 to 0.88) | 0.98x (0.97 to 1.08) | 30, 25, 23 |
| 40 ms round trip | mixed, 120 | 1.28x (1.28 to 1.30) | 1.30x (1.30 to 1.30) | 86, 83, 84 |
| 40 ms round trip | writes, 120 | 0.95x (0.94 to 0.97) | 0.99x (0.98 to 0.99) | 89, 84, 84 |

A voter's memory in these rows is 42 to 70 MiB (medians), against 78 to
129 for alpha.2 and 53 to 62 for etcd. The p99 of the runner's disk is mostly
that of the two 9V74 runners, whose disk stalled every side.

**What is left is CPU,** 441 to 535 µs an operation against 289 to 330 for
120 writers on the newer CPUs. The profile of the loop is flat, and the
disk's floor (above) does not reach etcd there either. So the rest is in
how much work the protocol has each voter do for a command.

**The frame as the unit of decision, measured** (B2 and B3 of
[the batching rule](design/tuplesky-batching-rule.md), Section 10.7). A
scratch build off this branch, on the fork and never to land: one binary,
with the protocol chosen when a voter starts.
- **B2:** a follower takes the leader's frame whole. One journal row holds
  the frame's bytes, one acknowledgement goes back once it is durable, and
  the leader counts a majority a frame. Each frame names the digest of the
  chain before it, which the follower checks. Execution and materialization
  stay a command at a time, at every voter.
- **B3:** B2, and the leader proposes by frame: one row, one barrier and one
  encoding for all four followers, without a command's dependency row,
  record or votes.
- **What it leaves out:** elections, recovery, catch-up and re-sends know
  nothing of these rows, so the readings are without faults and the savings
  are upper bounds. Every voter executed every command in all 450 runs.

Locally, for the go/no-go (Xeon at 2.3 GHz, five voters on three CPUs, on
tmpfs, no profile, 3 or 4 rounds): servers' CPU an operation in µs, and p99
in ms. The mix is a third each of reads, puts and contended transactions:

| callers | load | base | B2 | B3 |
|---|---|---|---|---|
| 120 | mixed | 513, 44 | 359, 31 | 306, 27 |
| 120 | puts | 620, 53 | 407, 34 | 359, 31 (B2 beside it: 391, 33) |
| 30 | puts | 543, 12.7 | 366, 8.5 | 334, 8.2 |
| 5 | puts | 1,209, 5.4 | 934, 3.8 | 898, 3.8 |
| 1 | puts | 1,700, 1.7 | 1,480, 1.5 | 1,367, 1.3 |

- **B2 − B1 at 120 callers is −0.15 ms an operation mixed, and −0.21 for
  puts.** The rule goes at −0.10 or more. This branch's base has B1 already
  (task-d102's frame batch). Neither p50 nor p99 rises at 1 or 5 callers.
- **B3 − B2** is −0.03 to −0.05 ms.
- **Where it comes from:** the audit bounded the loop's part at 0.11 to
  0.13 ms, and the loop gives 0.12 mixed (0.17 for puts). The materializer
  and the appender, which that bound left out, give 0.03 more (0.05), with
  no payload row to move at an execution.
- **At 120 callers** a follower's loop goes from 84 to 50 µs a command and
  the leader's from 136 to 105, then to 77 under B3. A lowering holds 17
  commands at a follower in every build.
- **One encoding for the four followers, without the protocol change,** is
  not worth taking: queueing and encoding are 2 to 3% of the leader's loop.

Against etcd (`perf-lab` run 52585393330 on the fork, each build with its
profile and `worker_threads = 0`, three rounds; EPYC 9V74 and 9V45, Xeon
8573C, 6975P-C and 8370C, Neoverse-N2, and EPYC 7763 for the disk rows).
The median runner's throughput against etcd's and the range, then the p99:

| limit | load | runners | this branch | B2 | B3 | p99, ms: branch, B2, B3, etcd |
|---|---|---|---|---|---|---|
| CPU | mixed, 1 | 7 | 1.55x (1.25 to 1.76) | 1.81x (1.47 to 1.88) | 1.93x (1.54 to 1.94) | 1.1, 0.8, 0.7, 1.0 |
| CPU | mixed, 5 | 7 | 1.00x (0.98 to 1.18) | 1.21x (1.20 to 1.35) | 1.29x (1.25 to 1.39) | 2.7, 2.1, 2.1, 3.7 |
| CPU | mixed, 30 | 7 | 1.01x (0.99 to 1.16) | 1.30x (1.29 to 1.45) | 1.44x (1.41 to 1.54) | 7.9, 5.9, 5.7, 11.4 |
| CPU | writes, 30 | 7 | 0.78x (0.76 to 0.91) | 1.13x (1.09 to 1.21) | 1.25x (1.23 to 1.37) | 8.6, 6.2, 5.6, 8.6 |
| CPU | mixed, 120 | 7 | 0.95x (0.89 to 0.99) | 1.33x (1.24 to 1.37) | 1.49x (1.40 to 1.54) | 30, 21, 20, 39 |
| CPU | writes, 120 | 7 | 0.71x (0.65 to 0.74) | 1.08x (1.02 to 1.12) | 1.26x (1.17 to 1.28) | 39, 24, 22, 33 |
| the runner's disk | writes, 120 | 4 | 0.79x (0.68 to 0.92) | 1.18x (1.02 to 1.37) | 1.38x (1.21 to 1.55) | 35, 27, 25, 35 |
| a flush of 5 ms | writes, 120 | 4 | 1.09x (0.95 to 1.16) | 1.43x (1.29 to 1.47) | 1.51x (1.43 to 1.63) | 34, 24, 22, 43 |

- **In these short runs B2 alone is at or over etcd at every load on every
  runner,** and its p99 is under etcd's in each. A voter's resident memory at 120 callers is 48 to
  59 MiB under B2 and B3, against 61 to 73 for this branch and 56 to 62 for
  etcd.
- **B3 with two of the five voters lazy** (they journal and acknowledge a
  frame, and don't execute it) is 1.60x etcd (1.50 to 1.67) for 120 writers.
  Only writes were read: the build has no way to forward a lazy voter's
  reads.

**On milestone 2's own runs it is closer** (`etcd-parity`, runs 52590413645
to 52590431330 on the fork): three pairs of 60 s each, on the runner's
disk, puts and contended transactions together as the writes, one runner a
row. One caller was not run. Throughput against etcd's, and the p99 of
every operation with etcd's in brackets:

| build | runner | mixed, 30 | writes, 30 | mixed, 120 | writes, 120 |
|---|---|---|---|---|---|
| B2 | Xeon 6975P-C | 1.30x, 8 ms (12) | 1.17x, 9 (11) | 1.06x, 22 (30) | **0.89x**, 28 (31) |
| B2 | Xeon 6973P-C | 1.31x, 11 (13) | 1.15x, 12 (12) | 1.11x, 25 (33) | **0.95x**, 31 (34) |
| B2 | EPYC 9V45 | 1.21x, 12 (13) | 1.01x, 14 (12) | 1.00x, 28 (30) | **0.87x**, 34 (34) |
| B3 | EPYC 9V45 | 1.28x, 11 (12) | 1.12x, 12 (12) | 1.17x, 26 (33) | 1.00x, 32 (34) |
| B3 | EPYC 9V45 | 1.29x, 12 (13) | 1.17x, 12 (12) | 1.13x, 28 (32) | **0.97x**, 31 (32) |
| B3 | Xeon 8573C | 1.41x, 14 (19) | 1.26x, 17 (17) | 1.22x, 32 (45) | 1.06x, 39 (47) |

- **Mixed and 30 writers pass with either build.** This branch without them
  is at 0.61x for 120 writers on the 9V45 and at 0.64 to 0.68x on the
  6975P-C (above).
- **120 writers need B3, and it leaves no margin there:** 0.97 to 1.06x,
  as an upper bound. What recovery, catch-up and re-sends by frame add has
  to come from somewhere else, so the frame alone is not shown to meet the
  milestone in that one cell on the newest CPUs.
