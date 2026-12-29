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
| [The applier's lowerings](#the-appliers-lowerings-and-the-protocols-barriers) | It ends with two open items, one to settle before task-d27's trim lands ([#488](https://github.com/tuplesky/tuplesky/issues/488)) |
| [The etcd client's panic](#etcd-client-panics-on-a-progress-notify-after-a-watch-cancel) | The pinned etcd client, v3.7.1, has the defect |
| [Gate invocations](#gate-invocations-that-differ-from-the-obvious-one), [frozen fixtures](#a-frozen-fixture-can-go-stale-across-a-rebase-without-conflicting) | Working rules that still apply |
| [The projection's share of the disk](#the-projections-share-of-the-disk) | Milestone 2 ([#481](https://github.com/tuplesky/tuplesky/issues/481)) is open, and the frame decision's reading at its end waits for the owner |
| [Left open in archived notes](#left-open-in-archived-notes) | Small items with no task of their own, tracked in [#488](https://github.com/tuplesky/tuplesky/issues/488) |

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

## Left open in archived notes

[#488](https://github.com/tuplesky/tuplesky/issues/488) tracks what archived notes left open and no task covers, together with
the two open items of the applier's note above. What an open task already
covers is in the [beta plan](tuplesky-beta-prs-plan.md).
