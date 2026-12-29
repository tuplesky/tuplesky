# Implementation notes

Things the plan did not anticipate, and what was done about them. Each
entry records what was expected, what turned out to be true, what we did
instead, and what would let us undo it. This is not a design document and
does not override one: the design and the PR plan stay authoritative, and
an entry here exists so a decision taken under surprise can be revisited
deliberately rather than rediscovered.

This page holds the notes that open work still needs. The notes on
finished work moved to the
[alpha archive](archive/tuplesky-alpha-impl-notes.md) on 2026-12-29.

| Notes here | Why they are still here |
|---|---|
| [The forgetting floor](#agreeing-a-forgetting-floor-in-coordd), [cost over executed history](#cost-a-command-over-executed-history-r2-for-task-d27) | [task-d27](design/tuplesky-prs-plan.md#task-d27) is open: nothing is trimmed below the floor yet |
| [The applier's lowerings](#the-appliers-lowerings-and-the-protocols-barriers) | It ends with two open items, one to settle before task-d27's trim lands |
| [The etcd client's panic](#etcd-client-panics-on-a-progress-notify-after-a-watch-cancel) | The pinned etcd client, v3.7.1, has the defect |
| [Gate invocations](#gate-invocations-that-differ-from-the-obvious-one), [frozen fixtures](#a-frozen-fixture-can-go-stale-across-a-rebase-without-conflicting) | Working rules that still apply |
| [Left open in archived notes](#left-open-in-archived-notes) | Small items with no task of their own |

Add an entry when a workaround outlives the change that introduced it, or
when a future reader would otherwise reasonably ask "why is it done this
strange way?". When the work an entry is about is finished, move the entry
to the end of the archive and repoint the links to it.

A test that an entry names and that is no longer there was replaced by a
proof: [`proofs/retired.toml`](../proofs/retired.toml) says which.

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

## Left open in archived notes

As the archived notes record them. Only the lane counters were checked
against the code again for this list. What an open task already covers is
in the [beta plan](tuplesky-beta-prs-plan.md) and not repeated here.

| Archived note | What is left |
|---|---|
| [Renewed credentials](archive/tuplesky-alpha-impl-notes.md#a-credential-that-is-renewed-early-never-has-to-be-extended) (task-d02) | A staged CA rotation that replaces the trust bundle needs a restart: a running node does not reload it |
| [A domain whose leader stops](archive/tuplesky-alpha-impl-notes.md#a-domain-whose-leader-stops-has-no-leader) (task-d01) | A promise that failed to persist is not made again by the machine; a restart heals it |
| The same note | A campaign that is still making progress is replaced at its 16 s ceiling |
| [The resource contract](archive/tuplesky-alpha-impl-notes.md#the-resource-contract) (task-d26) | The callers' plane also carries this node's collector evidence, so its share of the loop throttles answers along with new requests |
| [Re-sending a proposal](archive/tuplesky-alpha-impl-notes.md#re-sending-a-proposal-once-its-answer-is-due) (task-d49) | `coordd` still reports its lanes' frames and refusals as `NotInstrumented` |
