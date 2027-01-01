# TLA+ model of recovery (task-d134)

A bounded model of the per-command protocol's slow path, recovery selection,
Sync installation and catch-up, at one conflict key (`CONSERVATIVE_KEY`). It
was written to decide design Section 4.9's residual (TIP-0002 V0a, #381) and
to screen #312's beta candidates. The plan entry is
[task-d134](../../docs/design/tuplesky-prs-plan.md#task-d134).

| File | What it is |
| --- | --- |
| [`Recovery.tla`](Recovery.tla) | The model: state, actions, invariants. |
| [`MC.tla`](MC.tla) | TLC's depth bound over `Recovery`. |
| [`FrameLog.tla`](FrameLog.tla), [`FrameLogMC.tla`](FrameLogMC.tla) | Another model: the frame log of [TIP-0003](../../docs/tip-0003-perf2.md), whose code nothing calls yet (see [The frame log](#the-frame-log-tip-0003)). |
| [`FrameStart.tla`](FrameStart.tla), [`FrameStartMC.tla`](FrameStartMC.tla) | How a domain goes over from per-command ballots to the frame log (see [The first frame ballot](#the-first-frame-ballot-tip-0003)). |
| [`ClientWindow.tla`](ClientWindow.tla) | One client's sequence window at the domain, and whether a client that was refused can ever write again (see [A client's window](#a-clients-window)). |
| [`Scripted.tla`](Scripted.tla) | A history given as a script of `Recovery`'s actions, each of which must be enabled where the script takes it. |
| [`witness/`](witness) | The scripts: seeds 19/3/507 and 19/3/2564's shapes, #312's case for the candidates, review's regressions (`Regressions.tla`: a late report's release, the record case with three commands, a restart between a late report and its install, a first proposal naming two anchors), calibration's (`Calibration.tla`: task-d77's shape, seed 9/3/296's pending and held cases, seed 5/3/39's shape), and the environment's (`Storage.tla`: the early send at three and five voters, the leader's crash after the third follower's adoption, task-d98's commit hold, an execution lost ahead of its durability). |
| [`bounds/`](bounds) | TLC configurations of the bound runs. |
| [`checks.toml`](checks.toml) | Every run CI makes, with the outcome it must have. |
| [`calibration.toml`](calibration.toml) | Each seed protocol_sim keeps, classified against the model, with the runs that reproduce it (see Calibration). |

## Running it

The checkers are pinned in [`tools/manifest.toml`](../../tools/manifest.toml)
(Apalache 0.63.0 and TLC from tla2tools 1.7.4, both Java tools; Java 21 or
later on `PATH`, since Apalache 0.63.0's classes are built for Java 21):

```sh
python3 scripts/ci/install_tools.py --models   # apalache-mc and tlc into ~/.cargo/bin
cargo xtask check-tools --models
python3 scripts/ci/check_model.py               # the PR set: typecheck, witnesses, bounds of up to a minute
python3 scripts/ci/check_model.py --changed-from origin/main  # the same, with the nightly runs that your commits can affect
python3 scripts/ci/check_model.py --set nightly # the bounds and Apalache runs of some minutes
python3 scripts/ci/check_model.py --set weekly  # the deeper bounds
python3 scripts/ci/check_model.py --set all --shard 2/7  # one of the weekly run's seven jobs
```

`check_model.py` first checks `calibration.toml` against the kept seeds,
then prints one line a run, with its outcome, state count and
time, and fails if an outcome differs from `checks.toml`'s. A witness's
expected outcome is the invariant it must violate: a run that stops finding
its history fails too.

## What the model keeps

- A record per voter and command: phase (none, PRE-ACCEPT, ACCEPT, COMMIT),
  dependencies, and the ballot it was accepted at.
- The leader of a bound ballot proposes new commands after the last command
  it ordered (one key: a chain). A follower synchronized at the ballot
  accepts under `guard_accept` (every dependency at ACCEPT or executed).
  A voter that accepted learns the decision once a majority accepted.
- Execution in dependency order, and forgetting: a command is forgotten
  once the voter executed `Window` commands after it (`CommandTable::
  forgotten`, a table's capacity scaled down to 1).
- A campaign reads the reports of a majority in one step. task-d10's bound:
  a voter promises no candidate more than `Window` executions behind.
- A report: the voter's records, its pending Sync entries laid over records
  below COMMIT (`overlay_selected`), and executed commands at COMMIT until
  forgotten, labelled with its synchronized ballot.
- Selection (`recovery.rs`): the source rule with the commit exception;
  what the candidate executed carried at COMMIT from its row when a report
  holds it (task-d77); two copies under different dependencies fail as
  `IncompatibleAccepted`; the link check from each entry to a dependency it
  does not carry (`Follower::selection_gap`: task-d05, task-d33, task-d125);
  and task-d121's rule, for an unheld dependency of an ACCEPT entry.
- The leader's order after its Sync: the latest command it knows, an entry
  or one it executed, then its re-proposals chained, then new commands.
  With `CodeTails`, the first of them depends on every anchor the code's
  leader takes (`Leader::from_recovered`'s `last`, task-d12): the latest command
  it has not executed, the committed tails of its table and the last
  command it executed, so a command can name two predecessors, one
  committed and not yet executed and the one executed before it
  (task-d134 step 2). The anchors and the re-proposals are taken when the
  candidate installs its own Sync, as the code's leader is built at
  activation, so an execution between binding and installing moves them
  (`late-anchor`, Astra on #423). An entry waiting on a re-proposed
  command (`awaits`) is no anchor, and the tails move on after the entries
  ready behind each re-proposal (`ready_tails`; task-d135 step 2, below).
  The bounded searches do not reach such a selection; `waiting-anchor`
  checks the operators on it, with `activation.rs`'s four commands.
- A Sync's installation, at the candidate and at followers alike: the
  voter's own copy with the commits it holds merged in (task-d80); the
  marker releases undecided records the voter's report named and the copy
  does not (task-d24), and demotes acceptances the copy does not carry as
  they stand (task-d11); each entry installs once its dependencies are at
  ACCEPT or executed (task-d26), and an ACCEPT entry's installation is the
  voter's acceptance.
- Catch-up (task-d08): a voter executes the next command of a peer's
  executed order under the peer's row.
- A restart (at most `MaxRestarts`): commits not in the Sync row go back to
  the acceptance, and a voter that promised past its Sync rebuilds its report
  cut from the rows it restored undecided, as the code does.
- With `Env`'s `"storage"` (task-d134 step 2, part 3), the executions'
  durability apart from the executed order: `dur[v]` is D, how far the
  journal holds v's execution groups (`executions_durable_through`), and
  `Len(exec[v])` is E. A result is released at E (task-d90), a record
  retires only once its execution is durable, so forgetting counts D, and a
  crash keeps the executions through D and any prefix of those after it,
  since a group's batch may reach the disk unacknowledged. An execution the
  crash loses goes back to the record it executed from: the acceptance, the
  Sync row's commit, or, for one caught up, the record catch-up replaced;
  an ACCEPT entry of its Sync row whose execution or in-memory commit
  the crash lost, and which it no longer holds as that entry's acceptance
  at its synchronized ballot, is pending again (`Follower::resume_sync`). A
  live `Indeterminate` is `reconcile`'s read of the journal: durable, D moves
  on; not, the voter stops and restarts (design Section 5.4's fail-stop).
  The leader's own acceptance is its batch made durable; a follower's copy
  waits for it, and nothing commits until it is (task-d98's hold). A leader
  that restarts, or a candidate, comes back following, as `early_ready`
  makes it: the leadership's batch is found on restart. The ghost `seen`
  keeps each voter's longest released order.
- With `"early"` as well, `Leader::sends_early_to` exactly: C2's fast set is
  a majority starting at the leader (as `early_proposal.rs` and
  protocol_sim configure it), and once a proposal batch of the leadership
  is durable (`ready`: the leader's own acceptance, or its activation,
  which re-proposes every entry but a COMMIT it executed, taken as durable
  at once, which only lets copies leave sooner), a command proposed after
  it reaches at once each follower
  with `1 + fast_eligible(v) < fast_size()`: node 2 alone at three voters,
  every follower at five. A proposal made before that point keeps waiting
  for its batch.
- With `"bag"` (task-d134 step 2, part 4), the network as a bag of frames
  where the model's steps did not already make it one. A campaign is two
  kinds of step: each voter's promise (`Promise`), which sends its report,
  the rows it holds then and the cut a Sync of that ballot may release; and
  the candidate's selection (`Select`), from the reports of a majority it
  holds, its own among them, while its own promise stands. The reporters
  may have executed, learned decisions, installed, caught up or restarted
  since; the selection's own reads of the candidate (task-d77's carry, its
  order's anchors) are of the candidate as it is. A voter promises a ballot
  once (`check_candidate` refuses one not higher), and the campaign keeps
  the first report of each voter (`ReportAssembler` refuses a second as
  inconsistent), so one report a voter a ballot is all a selection can
  read; a lost page or an aborted transfer is a report it does not read.
  A candidate that restarts between its own promise and its selection
  restores no campaign and cannot promise that ballot again, so its own
  report is gone. A catch-up page is read from the donor's store, gated
  at what is durable (`catch_up::page`; the in-memory `executed_through`
  only bounds it), so with storage it is a prefix of the donor's durable
  executions, which no crash takes back, and one delayed past a crash
  carries no more than the donor holds when it arrives. The other frames were a bag already: every step is
  enabled whenever its guards hold, in any order, and a frame not acted on
  is a frame lost; one for an older ballot meets the promise and Sync
  guards, and a duplicate finds its step done.
- With `"fast"` (task-d134 step 2, part 5), the fast path and the
  possible-fast rule. A follower synchronized at the proposal's ballot
  pre-accepts a new command when its payload arrives (`PreAccept`), on its
  own key log: it depends on its key's latest commands (`ktail`) and
  carries the path through its log (`rpath`, `plog`), as
  `CommandTable::initialize` does. A fast-set member's acknowledgement
  counts when its path and dependencies are the proposal's, and the
  leader, still leading, learns the command decided fast when those plus
  its own make the fast size (`FastCommit`, `VoteSet::learned_by`); a
  decided command may commit from PRE-ACCEPT. A campaign's selection
  (`CampaignFast`) runs `possible_fast_decisions` as written: candidates
  every reporting fast-set member at the source ballot holds at PRE-ACCEPT
  alike, not on the demoted path and not decided by the candidate; the
  order checks (`OrderedAfterAdopted` with task-d71's executed order and
  `from_below`, task-d78's and task-d123's prefix, a candidate after
  itself); failing ones dropped settled-first until none fails; the kept
  ones bound at ACCEPT under the member's dependencies and path. An
  install releases what its Sync leaves out from the key log, and the
  key's tails take a released command's dependencies still known in its
  place (`CommandTable::release`); a demoted record keeps the demoted
  path, and the leader's activation anchors its key at its order's tails
  (`anchor_all`). With the bag, the rule reads the reports as sent, as
  any selection does; a restart rebuilds the key log from the records,
  and catch-up installs the decided path (task-d135, below). `"fast"`
  runs without storage's early proposals (the model's `ASSUME`).
- With `"wipe"` (task-d134 step 2, part 6), one voter may lose its storage
  and start again empty under its own identity, from a new store
  (`WipeVoter`), which design Section 5.4 rules out; and the peer store
  (`peer_store.rs`, task-d121) as written. A promise, a report and a
  `NewLeader` name the store they come from. The first one from a peer is
  recorded (the code journals the row before the machine sees the
  message; here the two are one step), one from the recorded store is
  taken, and one from another is refused: a voter refuses a candidate it
  recorded under another store, and a candidate a report from another
  store than its row's, while counting its own report as it is. A Sync
  names the store of each voter it counted; an installer records each it
  has no row for, keeps a row that disagrees, and refuses the Sync only
  when it recorded the leader under another store. `FixesOff`'s
  `"peers"` takes the peer store away. Without `"wipe"` no voter is
  wiped: Section 5.4 is the model's assumption, as it is the proof's.
- With `"reads"` (task-d134 step 2, part 7), the leader read barrier
  (`reads.rs`, task-d50, design Section 6.3) for one current read. It
  arrives at a ballot's leader that is leading and has proposed in it
  (`Leader::read_index`), with its index: every command the ballot
  proposed so far, the activation's re-proposals of its Sync's entries
  among them, behind which earlier ballots' decisions are ordered
  (task-d06). A confirmation round started after it arrived confirms it
  when a majority, the leader among them, still holds the leader's
  ballot; once everything below its index has executed at the leader
  (`executed_below`), it is answered from the leader's executed order.
  `ReadsSeeAnswered`, in `Safety`, requires that the answer holds every
  command some voter had executed when the read arrived (a write whose
  caller could have had its answer by then) and is a prefix of every
  voter's order. `FixesOff`'s `"confirm"` drops the round and `"index"`
  the wait.

## What it leaves out

Without `Env`'s `"fast"`, the fast path and the possible-fast rule
(task-d34, d71, d78, d123), so no command is decided at PRE-ACCEPT, and
with it storage, the bag, catch-up and restarts; payloads, admission
digests and task-d90's leave-out rule; without `Env`, the network as a bag (a campaign's reports
are read in the step that promises, and a catch-up page carries what its
donor holds), the early send, the execution frontier D <= E and storage
prefixes; the checkpoint frontiers C <= M <= J, which the model does not
need apart from J: a restart restores what the journal holds, whatever
checkpoint the code replays it from, and the materialized frontier M
(`CommitHold`, task-d86) moves no protocol state; a batch that fails or is
fenced, a staged execution batch and a promise's durability (the 26
storage seeds below need one of them); rows in flight apart from the
records they write; without `Env`'s `"wipe"`, any wipe (Section 5.4's
axiom), and with it storage, the bag and the fast path; task-d27's
floor (rows are never trimmed); membership
changes; and the collector. `OneDecision` states that the model's
decisions agree; that what a collector learns is one of them is not
modelled. `VoteSet` (`learned_by`, `learned_slow_by`) learns a fast
decision from a proposal and matching fast acknowledgements, which the
model's `Decided` takes as `fastd`, set by its leader's `FastCommit`
while the leader still holds its ballot; evidence that reaches a
collector after the leader lost its ballot has no such step. The
collector also answers a marked command or a decided nothing with no
local vote (`collector.rs`), which is answering, not learning. That
correspondence, and the collector's retries, admission and capacity,
are collector-v1's (task-d133), with its rule tests and mutants, and
TIP-0002's Ring 3 proof (V3b). The code gives every command one conflict key,
`CONSERVATIVE_KEY`, so the model's one key is the code's.
These are V1a's remaining scope (#427): a seed whose history needs them is
checked by its Rust replay. Without `CodeTails` a command names its key's
last predecessor only, as step 1 did; the runs with it are `deep-tails`,
`three-tails` and the `two-tails` scripts.

A voter's report for a ballot is taken when it promises: in the campaign's
majority, or later (`LateReport`), as a voter does once a Sync it has not
promised for reaches it. Installing releases what that report named and
the Sync doesn't (task-d24), whether or not the selection read the report,
and a voter installs only the ballot it promised.

A voter learns a decision only for a command it accepted at that ballot; one
it holds below ACCEPT learns it through catch-up. A campaign that does not
bind is a step only where `RefusedCampaigns` is on: it only raises its
majority's promises, which disables steps and enables none, so a bound run
leaves it out and a witness keeps it to count refusals.

## Invariants

- `NoReproposalOfDecided`: no bound selection re-proposes, or decides as a
  nothing, a command decided at a lower ballot. A re-proposal is a second
  decision (Section 4.9).
- `OneDecision`: every decision of a command has the same dependencies.
- `OneOrder`: execution is one order at every voter.
- `ReleasedOrder`: every order a voter released (its longest executed
  order, `seen`) agrees with every voter's executed and released orders,
  so an execution a crash lost is executed again in the order it was
  released (with `"storage"`; without it, `OneOrder` again).
- `ExecutedDecided`: every command a voter executed was decided, a
  majority's acceptance durable at some ballot.
- `ReadsSeeAnswered` (with `"reads"`): an answered read holds every
  command some voter had executed when it arrived, and agrees with every
  voter's order on their common prefix.
- `Safety` is the six.
- `Progress`: some majority can bind a campaign at a fresh ballot, its
  candidate within task-d10's bound of each member: the domain can lead
  again once every voter is reachable.
- `InstallWaitServed` (installer-side rule, task-d147): whenever the rule
  holds a voter back from a Sync, a voter of the quorum that bound it
  executed what it waits on, so catch-up from that voter ends the wait.
- `LeaderNeverWaits` (same): the rule never holds a candidate back from its
  own Sync, which the code exempts.
- `NoForgottenAnchor` (a witness of the bound, task-d134 step 2): no voter
  holds an acceptance naming two anchors with one of them forgotten. A
  search is expected to violate it, which shows the bound reaches the shape.

## Results

Measured on a 4-core x86_64 host (TLC 2.19 from tla2tools 1.7.4, 4 workers
for the bounds; Apalache 0.63.0). CI's runner has 4 cores too.

A `nightly` run is also made on a pull request that changes what it reads.

| Run | Set | Outcome | States | Time |
| --- | --- | --- | --- | --- |
| Apalache type check of `Recovery.tla` | pr | OK | | 3 s |
| Witnesses: seeds 507 and 2564 (rule off and on), #312's case under each candidate (11 TLC runs) | pr | as expected | 13 to 16 each | 1 to 2 s each |
| Regressions: a late report's release, the record case with three commands (rule off and on), a restart between a late report and its install (`restart-cut`) | pr | holds | 8 / 20 / 22 | 1 s each |
| The code's anchors: a first proposal naming two (`two-tails-on`, `-off`), taken at activation (`late-anchor`), and the residual's start past the bound (`forgotten-anchor`) | pr | holds | 15 / 15 / 17 | 1 s each |
| Seed 507's shape, Apalache to length 15 (check off / on) | nightly | violates `Safety` / holds | | 624 s / 454 s on CI (full run, Dec 26; 319 s / 489 s before tasks d148 to d151), limit 30 min (15 before Dec 31, when seed 507 with the check on took 840 s on a slow runner) |
| Seed 2564's shape, Apalache to length 13 (check off / on) | nightly | violates `Safety` / holds | | 477 s / 573 s on CI (full run, Dec 26; 314 s / 304 s before), limit 30 min |
| `find507`: task-d125 off, ballots 0-2, 14 steps | nightly | violates `Safety` (507's shape, found unaided) | 0.68M when found | 16 s |
| `deep`: task-d125 on, rule off, ballots 0-2, 14 steps | nightly | holds (`Safety`, `Progress`) | 4.26M | 316 s |
| `deep-rule`: as `deep`, rule on | weekly (pr until #424: it reaches exactly `deep`'s states, and the PR set outgrew its 45 min) | holds | 4.26M | 296 s |
| `deep-tails`: as `deep`, with the code's anchors (`CodeTails`) | nightly | holds | 4.51M | 346 s |
| `storage`: `Env` {storage, early}, task-d125 on, a crash, ballots 0-2, 12 steps | nightly | holds | 3.87M | 1,012 s on CI (full run, Dec 25) |
| `find-hold`: `storage` with task-d98's commit hold off | pr | violates `ExecutedDecided` (found unaided) | 0.01M when found | 2 s |
| `bag`: `Env` {bag}, task-d125 on, ballots 0-2, 14 steps (a campaign takes a step for each promise and one to select) | nightly | holds | 2.20M | 171 s |
| Bag scripts: a selection reading a report older than its reporter (`stale-report`) or as sent where its reporter's live record differs (`saved-report`), a promise whose report it never reads (`lost-report`), a candidate's crash before its selection (`crashed-candidate`), also owing its own report, with the fast path, storage and reports owed (`crashed-candidate-owing`), a page its donor never served because a crash took the undurable execution (`stale-page`) and one it served after a durable execution and a crash (`durable-page`), and a candidate carrying as committed a command it holds at COMMIT without having executed it (task-d77's carry, `committed-carry`), but keeping an eligible ACCEPT entry at the source as one (`committed-at-source`) | pr | holds | 4 to 19 | 1 to 2 s each |
| `fast`: `Env` {fast}, task-d125 on, 2 commands, ballots 0-2, 11 steps | nightly | holds (`Safety`, `Progress`) | 0.79M (0.74M before task-d148's client retry and a re-proposal's wait for its leader's activation) | 255 s |
| `fast-bag`: `Env` {fast, bag}, task-d125 on, 2 commands, ballots 0-2, 12 steps | nightly | holds | 0.80M | 218 s |
| `fast-catchup`: as `fast`, with catch-up | nightly | holds | 0.87M | 303 s |
| Fast-path scripts for task-d135: a fast decision recovered from reports as sent (`fast-bag-kept`), a follower's and the leader's restart after it (`fast-restarted`), a voter that never saw it catching it up (`fast-caught-up`), and that catch-up crashed before its window batch was durable (`fast-caught-lost`) or after, with its execution lost twice (`fast-caught-kept`), and a window of two commands durable as one batch (`fast-window-shared`), with no second window before the first has run (`fast-window-split`), and with a COMMIT held in memory (`fast-window-live`); a Sync COMMIT entry installed and a crash before it runs (`sync-commit-kept`), with a second Sync between (`sync-commit-kept-twice`), and one over the voter's own commit whose execution a crash lost (`sync-commit-requeued`), and one over a commit held in memory, its row written before a crash (`sync-commit-written`) or not (`sync-commit-unwritten`), and executed after the install, the execution lost (`sync-commit-executed`), and written because a later campaign counted the voter's report (`sync-commit-reported`); a report that waits for the acceptance it names to be durable (`reported-unacked`, which stops before the campaign, and `reported-acked`, whose crash keeps it), and the leader's proposal batch durable at PRE-ACCEPT over a lagging prerequisite (`proposal-durable`) but not on an empty key, where it carries the acceptance (`proposal-guarded`, which stops there); a batch durable only after its dependency's (`batch-order`, which stops there, and `batch-order-acked`, whose crash keeps both), and a proposal batch durable at PRE-ACCEPT behind the Sync row queued before it, at once (`immediate-row`) or completed later (`pending-row`); a fast decision waiting for the leader's proposal batch (`fast-own-held`, which stops there, and `fast-own-durable`); an execution group, a window and an acceptance in one journal (`exec-durable-waits`, `window-waits-other` and `adoption-waits-window`, which stop there, `exec-keeps-adoption`, `exec-then-adoption` and `adoption-after-window`) and a report waiting for an open window (`report-waits-window`, which stops there, and `report-after-window`); a sealed window (`window-sealed`, which stops there), an acceptance under a lost window kept (`lost-window-keeps-adoption`), and batches written at once waiting for an execution before them (`immediate-waits`, which stops there, and `immediate-after-durable`); and a later acceptance of a dependency waiting for the proposal batch submitted before it (`fifo-later`, which stops there, `fifo-first` and `fifo-both`); a lagging proposal's acceptance waiting for its proposal batch (`lag-accept-early`, which stops there, and `lag-accept`); and an acceptance pending under a catch-up window ahead of a later one (`caught-fifo-waits`, which stops there, `caught-fifo-lost` and `caught-fifo-kept`); the leader's proposal batch carrying its acceptance where the guard passed, under a catch-up window (`caught-proposal`) and before a kept execution (`held-accept-kept`), and only the proposal where the guard failed (`caught-lagging`); and an install waiting for the batches pending when the voter promised under "payload" (`install-flushed`, which stops there with the batch able to complete), and no promise between the leader's proposal and its acceptance (`promise-waits`, which stops there) | pr | run to their end (`reported-unacked`, `proposal-guarded`, `batch-order`, `fifo-later`, `lag-accept-early`, `caught-fifo-waits`, `fast-own-held`, `exec-durable-waits`, `window-waits-other`, `adoption-waits-window`, `report-waits-window`, `window-sealed`, `immediate-waits`, `install-flushed` and `promise-waits` stop where they wait) | 4 to 22 | 1 s each |
| A new leader's first re-proposal and an entry waiting for it, on the selections themselves: one entry alone, and `activation.rs`'s four commands (`waiting-anchor`) | pr | holds | 0 | 1 s |
| `find-pf`: `fast`'s bound with the possible-fast rule off (`FixesOff` {"pf"}) | pr | violates `Safety` (a fast decision re-proposed, found unaided) | 494 when found | 2 s |
| Scripts for task-d178, a row written behind a Sync marker in flight: as the table had it (`d178-off`, `FixesOff` {"d178"}) or as the marker leaves it (`d178-on`), and the record behind a marker a crash loses (`marker-lost`); and an entry whose batch was refused and which a later Sync carries alike: no row after a crash (`marker-unwritten`), unless its entry (`marker-entry`) or a payload that names it (`marker-carried`) wrote one; a payload that names what the marker releases, its row written before task-d178 (`marker-released-off`) and not since (`marker-released`), and an entry it releases before its payload came (`marker-waiting`), but not after a restart, which rebuilds the cut from the rows (`marker-rebuilt`); an older row that stands for a refused entry (`marker-settled`), and one installed again (`marker-again`); and a command decided over a refused entry, then a crash (`marker-commit`), or a report first, which waits for its COMMIT row (`marker-flushed`), or a payload's batch that carries it (`marker-decided`), also behind a marker (`marker-together`), where one built before the decision has the acceptance (`marker-before`) | pr | `d178-off` violates `NoIncompatible` and `marker-released-off` `D178Released`; the others run to their end | 10 to 24 | 1 s each |
| Scripts for the code fixes after task-d142: a re-proposal under the leader's own record's path (`reproposal-path`), task-d148's client retry with the path check gone (`d148-on`) and kept (`d148-off`, `FixesOff` {"d148"}), a re-proposal delivered after its leader moved to a later ballot (`reproposal-late`), a re-proposal's first acceptance waiting for its leader's activation (`reproposal-early`, which stops there) and taking the demoted path after it (`reproposal-active`), and task-d150's fast vote held while a Sync entry waits, with the demoted path (`d150-on`), and cast (`d150-off`) | pr | `reproposal-path`, `reproposal-late`, `reproposal-active` and `d148-on` run to their end (`reproposal-early` stops where it waits); `d148-off` violates `Safety`; `d150-off` violates `D150Vote` | 7 to 63 | 1 s each |
| Fast-path scripts: a fast decision kept (`fast-kept`) and lost without the rule (`fast-lost`), two pre-acceptances out of order adopted in the member's order (`fast-reordered`); Astra's round 1 on #432: a kept pre-acceptance demoted (`pre-demoted`), an empty takeover (`empty-takeover`), a fast decision committed only where adopted (`fast-commit-adopted`), a duplicate synchronization (`duplicate-sync`) | pr | violates `Safety` for `fast-lost`; the others run to their end | 5 to 10 | 1 s each |
| `find-d71`: `fast`'s bound with task-d71's two exceptions to the order check off (`FixesOff` {"d71"}) | weekly | holds | 786,472 (742,643 before task-d148's client retry and the re-proposal's wait for its leader) | 361 s on CI (full run, Dec 26) |
| `find-d78`: `fast`'s bound with task-d78's stop at a COMMIT entry off, and task-d148's path check back, which holds that walk (`FixesOff` {"d78", "d148"}) | weekly | holds | 786,472 (742,643 before task-d148) | 574 s on CI (full run, Dec 26) |
| `find-d123`: `fast`'s bound with task-d123's walk through an acceptance off, and task-d148's path check back (`FixesOff` {"d123", "d148"}) | weekly | holds | 786,472 (742,643 before task-d148) | 294 s on CI (full run, Dec 26) |
| `d34-off`, `d34-on`: task-d34's part 2 (seed 2/3/6), fix off and on | pr | violates `Safety`; runs to its end (`NotDone`) | 12; 11 | 2 s each |
| `mexp-d78-off`, `mexp-d78-on`: the member's walk at a COMMIT entry (seed 4/3/720's shape) with task-d78 off and on | pr | holds (the walk reads `{e}` off, stops on) | 1 | 1 s each |
| `d71-cases-on`, `d71-cases-off`: the order check on seeds 5/3/822's and 14/3/11's report shapes (four commands, the rule alone) with task-d71's exceptions on and off | pr | holds (the candidate kept on, dropped off; 14/3/11 executed the other way dropped either way) | 1 | 1 s each |
| `find-wipe`: `deep`'s bound with `Env` {wipe} and the peer store on | pr | violates `Safety` (a voter wiped before any peer recorded its store: first contact, found unaided in 7 steps) | 0.02M when found | 3 s |
| Wipe scripts: a wiped reporter (`wipe-reporter-on`, `-off`) and candidate (`wipe-candidate-on`, `-off`) whose store a peer recorded, a wiped reporter on first contact (`wipe-first-contact`), a late install after a refused reply (`late-install`), a wiped leader's bound ballot (`wiped-leader`) and the genesis leader wiped (`genesis-wipe`) | pr | holds, refused / violates `Safety` (both); violates `Safety`; the last three hold | 5 to 21 | 1 s each |
| `reads`: `Env` {reads}, task-d125 on, 2 commands, ballots 0-2, 11 steps | nightly | holds (`Safety` with `ReadsSeeAnswered`, `Progress`) | 1.18M | 148 s |
| `find-index`: `deep`'s bound with `Env` {reads} and the read barrier's wait for its index off (`FixesOff` {"index"}) | pr | violates `Safety` (a leader answers before executing a command a follower executed, found unaided in 9 steps) | 0.04M when found | 7 s |
| Read scripts: a read at a deposed leader, with the confirmation round (`stale-read-on`, never confirmed) and without it (`stale-read-off`), and at the current leader (`current-read`); Astra's round 1 on #436: no index before the leader proposes (`read-index`), a confirming voter synchronized (`confirm-synced`), no answer after the ballot is lost (`answer-deposed`); round 2: a re-proposal's index (`read-reproposed`) | pr | holds; violates `Safety`; holds otherwise | 6 to 20 | 1 s each |
| Storage scripts: the early send at three voters (`early-three`) and five with the leader's crash after the third adoption (`early-five`), the hold off and on (`hold-off`, `hold-on`), an execution lost ahead of its durability (`behind`), a crash losing a caught-up execution under a Sync row's commit (`caught-crash`), and a reloaded caught-up row crashed again (`caught-twice`) or pulled again first (`caught-repulled`), a crash after installing a Sync (`behind-late`, `commit-late`, and the ACCEPT entry's row over the in-memory commit written first, `commit-late-written`), a takeover's re-proposal (`takeover-early`, `takeover-executed`) and a crash before its COMMIT entry runs, the entry's row written or not (`takeover-crash-written`, `takeover-crash-unwritten`) or written because a late report or an acceptance followed it (`takeover-reported`, `takeover-accepted`), a COMMIT record a restart keeps not queued for a later ACCEPT entry (`kept-not-queued`, five voters) | pr | holds; violates `ExecutedDecidedAtEnd` / holds; `commit-late` runs to its end; each `takeover-crash` outcome is reached; `takeover-reported` and `takeover-accepted` hold on every outcome; holds otherwise | 10 to 16 | 1 s each |
| `find-d77`: `deep` with task-d77's carry off | nightly | violates `NoReproposalOfDecided` (task-d77's shape, found unaided) | 0.91M when found | 21 s |
| Calibration scripts: task-d77 (`d77-off`, `-on`), task-d80 pending (`d80-off`, `-on`, `-off-check`) and held (`d80-held-off`, `-on`, and with storage, a later Sync and a crash, `-row`), task-d33 (`d33-off`, `-on`) | pr | violates `NoReproposalOfDecided` / holds; violates `NoReproposalOfDecided` / holds / holds, refused; holds / holds / holds; violates `NoIncompatible` / holds | 14 to 27 | 1 to 2 s each |
| `short`: task-d125 on, ballots 0-3, 12 steps | weekly | holds | 5.21M | 415 s |
| `short-rule`: as `short`, rule on | weekly | holds | 5.21M | 860 s on CI (full run, Dec 22) |
| `restarts`: a restart and catch-up, ballots 0-2, 14 steps | weekly | holds | 13.20M | 3,643 s on CI (full run, Dec 25) |
| `three`: 3 commands, a restart and catch-up, ballots 0-2, 13 steps | weekly | holds | 23.13M | 7,776 s on CI (full run, Dec 25) |
| `three-rule`: as `three`, rule on | weekly | holds | 23.13M | 8,394 s on CI (full run, Dec 25) |
| `three-tails`: as `three`, with the code's anchors | weekly | holds | 23.74M | 6,177 s on CI (full run, Dec 25) |
| `find-forgotten-anchor`: `three-tails`'s bound, for an acceptance naming two anchors at a voter that forgot one | weekly | violates `NoForgottenAnchor` (at the first successor past the 13-step bound, which TLC checks but does not expand) | 23.58M when found | 1,796 s on CI (full run, Dec 25) |
| `installer`: the installer-side rule alone (task-d125 off), 14 steps, with `InstallWaitServed` and `LeaderNeverWaits` | weekly | holds | 4.26M (unchanged with task-d149) | 1,345 s on CI (full run, Dec 26) |
| `installer-catchup`: the rule as built (task-d147), with task-d125's check, a restart and catch-up, 14 steps | weekly | holds | 13.20M (unchanged with task-d149) | 3,916 s on CI (full run, Dec 26) |
| `w`: W alone (task-d125 off), 14 steps | weekly | holds | 4.24M | 299 s |
| `find-d33`: `deep` with catch-up, refused campaigns counted and task-d33's overlay off, with `NoIncompatible` | weekly | holds (6.08M with the overlay on) | 6.08M | 542 s on CI (full run, Dec 25) |
| `storage-deep`: as `storage`, 13 steps | weekly | holds | 9.76M | 1,602 s on CI (full run, Dec 25) |
| `storage-catchup`: as `storage`, with catch-up, 13 steps | weekly | holds | 12.62M (11.19M before task-d135 step 2; 18.44M before a page carried only the donor's durable prefix, #430) | 3,445 s on CI (full run, Dec 25) |
| `storage-five`: `Env` {storage, early} at five voters (every follower gets early copies), ballots 0-1, a crash, 11 steps | weekly | holds | 4.09M | 1,178 s on CI (full run, Dec 25) |
| `bag-storage`: `Env` {storage, bag}, with catch-up, a crash, ballots 0-2, 14 steps | weekly | holds | 8.27M (7.59M before task-d135 step 2; 13.62M before a page carried only the donor's durable prefix, #430) | 1,442 s on CI (full run, Dec 25) |
| `fast-deep`: as `fast`, 12 steps | weekly | holds | 1.83M (1.73M before task-d148) | 910 s on CI (full run, Dec 26) |
| `fast-restarts`: as `fast`, with a restart | weekly | holds | 2.76M (2.67M before task-d148) | 2,185 s on CI (full run, Dec 26) |
| `fast-storage`: `Env` {fast, storage}, with catch-up and a crash | weekly | holds | 0.47M (0.43M before task-d148; 2.04M before #456: a held proposal batch takes a step of the depth to be durable) | 165 s on CI (full run, Dec 26) |
| `fast-payload`: `Env` {fast, payload} | weekly | holds | 6.58M (7.00M before task-d148 and the re-proposal's wait) | 3,098 s on CI (full run, Dec 26) |
| `fast-marker`: as `fast-payload`, with `Env`'s `"marker"` | weekly | holds | 3.65M | 1,068 s |
| `reads-deep`: as `reads`, 13 steps | weekly | holds | 6.72M | 789 s |

The runs with task-d121's rule on reach exactly the states the runs with it
off reach. In this model the rule never fires: an ACCEPT entry's dependency
is always held by a reporter or committed by the candidate (the argument in
design Section 4.9). Its cases come from the fast path and lost payloads,
which the model leaves out.

### Calibration (#383 review)

[`calibration.toml`](calibration.toml) holds one entry for each of the 144
seeds in protocol_sim's `seeds.json`, in its order, bound to the seed's whole
record by a digest (`fixture`): what its failure showed, the fix, and
whether the model has it. Every seed is replayed in Rust by
`protocol_sim::every_kept_seed_passes`; the table says which also have a
checker in the model, and what that checker shows. A calibration check in
`checks.toml` names its `case` (the fix: `FixesOff`'s `"d77"`, `"d80"`,
`"d33"`, `"d34"`, `"d71"`, `"d78"`, `"d123"`, `"d178"`, or task-d125's check) and its `role` ("off", "on", "search",
"related"); an off or on run also names its `variant` and the `seeds` it
reproduces, and `checks.toml`'s `variants` table gives each variant's module
and script once (an off run may extend the script, as `D80HeldRestart`
does). `check_model.py` reads each run's active settings (a
TLC configuration's `CONSTANTS` with comments stripped, or an Apalache run's
`Constants(check)` under its ConstInit; a setting missing or assigned twice
fails) and fails if the table and `seeds.json` differ, an entry names no
fix (or `fix_exception`), a run's settings do not turn its case's fix off
for "off" and "search" and leave it on for "on", or a represented seed's
off and on runs do not name it, run task-d121's rule as it did, and pair
under each variant they claim, or a run's module, bound script or Apalache
length differs from its variant's. Searches and related runs are
supplementary.

TLC checks the calibration scripts. A script fixes one path, which TLC and
Apalache check alike; the Apalache runs of seeds 507 and 2564's scripts stay.
What the model does not reach is left to the Rust replay, as each entry's
`result` says.

- **Represented (12).**
  - Rows 16 and 17, task-d77's five seeds: `d77-off` scripts the shape
    `find-d77` finds unaided at `deep`'s bound. The candidate executed and
    forgot x, a voter behind holds it below the source, and without the
    carry x is re-proposed under other dependencies: both violate
    `NoReproposalOfDecided` with `OneDecision` and `OneOrder` holding.
    `d77-on` carries x at COMMIT. The decision under the new dependencies,
    two orders and two commands at one position are Rust-only.
  - 9/3/296, task-d80. Pending case: node 0 knows x committed only from its
    Sync's pending entry; b4's Sync leaves x out. `d80-off` (task-d125's
    check off, as then) re-proposes x; `d80-off-check` (on) refuses the
    campaign instead, since the COMMIT entry it would carry names x;
    `d80-on` holds. Held case: node 0 installed x's commit, which wrote its
    COMMIT record as a row, so a restart keeps it with the merge
    (`d80-held-on`) and, since task-d135 step 2, without it
    (`d80-held-off` holds; Astra on #445: this model kept a commit only
    where the copy named it before). The seed's second command, lost
    and then re-proposed, is Rust-only. `deep`'s bound with the merge off
    reaches nothing (4,259,286 states).
  - 19/3/507 twice and 19/3/2564, task-d125: the seed witnesses and
    `find507`.
  - 5/3/39, task-d33's overlay (Astra's script on #424, after
    `catch_up.rs`'s regression). Node 1 holds x at ACCEPT under {} in its
    b1 copy; at b3 nodes 0 and 2 decide x after y, and node 1 pulls y and x
    by catch-up. At b4 both report x at COMMIT: with the fix off node 1
    under its copy's {}, node 0 under {y}, so the campaign meets two
    dependency sets (`d33-off` violates `NoIncompatible`); with it on both
    report {y} and b4 binds (`d33-on`). With `"d33"` off every copy entry is
    overlaid, as the code once did: a command the voter executed, or
    committed under the copy's dependencies, stays COMMIT, and the
    dependencies are the copy's. `find-d33` (`deep`'s bound with catch-up,
    weekly, the fix off) does not reach it: the script reaches ballot 4 in
    26 steps, beyond that bound (6,075,504 states on the full CI run of
    Dec 24).
  - 2/3/6, task-d34's part 2: a fast-set member's acknowledgement carries
    the leader's path under dependencies of its own. With the fix off
    (`"d34"`) it counts toward the fast quorum: `d34-off` learns command 2
    fast under the leader's dependencies, and b2 re-proposes it
    (`NoReproposalOfDecided`); `d34-on` runs to its end with nothing
    decided fast. `fast`'s bound with the fix off found the shape.
  - 10/5/949, task-d178: a row written behind a Sync marker in flight
    (`Env`'s `"marker"`, below). With the fix off (`"d178"`) node 3's row
    of command 2 is b1's acceptance again after b2's marker, and b4's
    campaign meets it beside the one node 2 made at b2 (`d178-off`
    violates `NoIncompatible`); `d178-on` demotes it and b4 carries what
    b2 accepted. The seed's restart is not needed for it: the report is
    read from the rows.
- **Not reached (5).** The possible-fast rule's switches for task-d71's
  two exceptions to the order check (`"d71"`: a candidate and an adopted
  command waiting last on different re-proposals, and the candidate's
  executed order across what the member retired), task-d78's stop at a
  COMMIT entry (`"d78"`: the walk reads the member's record there, not
  the selection's, as `mexp-d78-off` / `-on` pin) and task-d123's walk
  through an acceptance (`"d123"`): `find-d71`, `find-d78` and
  `find-d123` (`fast`'s bound with each off, weekly) hold. Each reaches
  the same 742,643 states as with it on: at two commands the rule never
  meets a command it would read differently (Astra's round 1 on #438
  narrowed the first two switches to what the old rules lacked). The
  rule alone, on 5/3/822's and 14/3/11's report shapes at four commands,
  drops the candidate with `"d71"` off and keeps it on (`d71-cases-*`).
  For 4/3/720, `mexp-d78-*` checks only the walk's one step at the
  COMMIT entry (the member's dependency off, none on), not whether a
  candidate is kept. 4/3/720 (task-d78), 5/3/771 and 21/3/469
  (task-d123), 5/3/822 and 14/3/11 (task-d71) each need a third command
  behind the fast candidate. Three commands past ten steps is beyond a
  local run; the Rust replay keeps them.
- **Not represented (127).** The seed's history needs what the model
  leaves out: payloads (45), the fast path and possible-fast rule (22, below),
  storage durability, the fence and the journal (26: a batch that failed or
  was fenced, a staged execution batch, a promise's durability, or a row in
  flight apart from its record; `Env`'s `"storage"` keeps executions durable
  behind the executed order and crash prefixes of them, not these), catch-up donors that
  withhold decided records (16), and smaller groups (a campaign's reports
  read in one step, rows or a Sync in flight, a Sync row resumed after a
  restart, the frontiers and the donor's serving rule, the table's
  capacity, slow learning, the order after re-proposals, an implementation
  counter, the simulator's count of a selection made again). Among them:
  - 4/3/10 (task-d34's demotion of an acceptance carried under other
    dependencies): the model installs a Sync's marker and copy in one step
    and reports a pending entry from the copy, so the acceptance is never
    reported from its record; `deep` without that demotion reaches the same
    4,259,286 states.
  - 2/3/12 (task-d33): the code skipped the overlay where its table knew
    COMMIT and reported a stale durable PRE-ACCEPT row; the model keeps no
    row apart from its record and reports COMMIT throughout, fix on or off.
  - The fast path's 22, each with what it needs: the rule as task-d33,
    task-d34's fifth case and task-d71's `select_decided` fixed it, with no
    switch back, so `fast` and `fast-deep` check only the fix (11);
    task-d74's routing of acknowledgements to the leader only, with a
    pre-acceptance or payload recorded under a ballot other than the one
    the voter is promised and synchronized at, which the model's
    `PreAccept` does not make (6); a member that recorded the leader's path
    for commands it had not adopted (task-d34's F7, 2); a leader's crash
    before its ACCEPT row (`fast` has no restarts); a Sync's acceptance of
    a command refused while a promise was in flight; and a fix to the
    simulator's own count (task-d119).

### The residual (TIP-0002 V0a)

With task-d125's check on, no bounded behaviour re-proposes a decided
command, decides one twice or executes two orders, and in every state some
majority can bind a campaign. With the check off the same search finds seed
507's shape unaided, so the bound reaches the shapes the residual extends.
Design Section 4.9 gives the argument for any history, on this model's
premises: the source holder of an ACCEPT entry holds its dependency as an
entry, or the candidate executed it.

With the code's anchors (`CodeTails`, task-d134 step 2) a command can name
two predecessors, which step 1's argument assumed away. `deep-tails` and
`three-tails` hold. Their bound reaches an acceptance naming two anchors at
a voter that forgot one only at the first successor past the bound
(`find-forgotten-anchor`), which TLC checks but does not expand, so
`forgotten-anchor` scripts the history on: a candidate behind that voter is
refused by task-d10 until it has caught x up, and then binds and carries x.
Section 4.9's argument for the record case now rests on that window: a
holder that forgot x executed a table past it, and the candidate is within
a table of the holder.

### #312's candidates

They were proposed for the case task-d125's check leaves: every voter that
committed or executed the dependency lost for good, so every campaign of the
others is refused. `lost507-on` shows it (seed 507's history with node 2, the
only executor, gone: neither survivor can bind). Under the installer-side
rule (`lost507-installer`) neither survivor installs node 2's Sync, and under
W (`lost507-w`) node 1's acceptance of x keeps its own ballot: in both the
survivors bind and carry x as it was decided. Each candidate alone, with
task-d125's check off, keeps every bounded behaviour safe and leaves some
majority able to lead (`installer`, `w`). task-d134 picked the installer-side
rule and task-d147 builds it. Its wait always ends by catch-up from a voter
of the ballot's quorum and never holds a candidate back (`installer`, and
`installer-catchup` with task-d125's check, a restart and catch-up); a
search of `installer` for a state where a voter waits finds one in 4 s, so
the invariants are not vacuous.

### Storage and the early send (task-d134 step 2, part 3)

`Storage.tla`'s scripts replay `early_proposal.rs`. At three voters
(`early-three`) no copy leaves before a proposal batch of the leadership is
durable; after it, node 2, outside C2's fast set {0, 1}, adopts the next
command at once, node 1 only once the leader's batch is durable, and two
adoptions counting the leader's unwritten vote commit nothing. At five
voters (`early-five`) every follower gets the copy at once; the leader
crashes right after the third follower's adoption, so the command is
decided and the leader never held it, and b1, bound from nodes 0, 1 and 4,
carries it at ACCEPT under the dependencies it was decided with.

task-d98's hold is what keeps that safe. With it off (`FixesOff`'s
`"d98"`, the leader counting its own vote before its batch is durable),
node 2 commits and executes the command over its early adoption, the
leader crashes before writing its vote, and no majority ever accepted the
command: `hold-off` scripts it and `find-hold` finds it unaided, both
violating `ExecutedDecided`. With the hold on the commit is not enabled
(`hold-on`).

`behind` executes a command ahead of its durability (D < E), releasing
its result, then crashes keeping none of the group: the record goes back
to its acceptance, b1 carries it, and the voter executes it again in the
order it released (`ReleasedOrder`). Node 2 meanwhile holds a
promise-only journal (J > 0, D = E = 0). The bounded runs hold: `storage`
and `storage-deep` at three voters, `storage-catchup` with catch-up, and `storage-five` at five voters, where
every follower gets early copies. A crash can lose an execution catch-up
made, which goes back to the record catch-up replaced, unless the voter's
Sync row commits the command: `storage-catchup` first found the model
dropping that commit and re-proposing a command decided at b0, which
`caught-crash` now pins (it fails if the crash goes back to the replaced
record regardless of the Sync row). `behind-late` crashes just after the
voter installs b1's Sync: its acceptance at b0 matches the entry's
dependencies but is not the entry's acceptance at b1, so the entry is
pending again and the voter commits it at b1 (Astra on #425; stuck
before). `commit-late` is the same with the commit held in memory and
never executed (Astra's round 2); it ends only where the entry's row was
not written, re-installing and executing the entry (`NotDone`, Astra on
#445). `takeover-crash-written` and `takeover-crash-unwritten` crash
node 0 after it installs b1's COMMIT entry over its own commit held in
memory, unexecuted, and reach both outcomes of the entry's row (Astra on
#445, round 7); `takeover-reported` and `takeover-accepted` crash it
after a late report for b2, or an acceptance of command 2, followed the
row, and the row is written (round 8). `takeover-early` has b1's new leader re-propose a COMMIT entry it
has not executed: that batch makes the leadership ready, and the next
command reaches node 0 before the leader accepts it; `takeover-executed`
re-proposes nothing, since the leader executed the COMMIT, and the next
command waits (Astra on #425).

### The network as a bag (task-d134 step 2, part 4)

`Bag.tla`'s scripts take the bag's cases. In `stale-report` node 1
promises b1 reporting command 1 at ACCEPT, then learns its decision at b0
and executes it; the selection reads the report as sent, and carries 1 at
COMMIT because its candidate, node 1, executed it (task-d77 reads the
candidate as it is). In `lost-report` node 2 promises b1 and the selection
never reads its report; node 2 still installs b1's Sync and keeps its
acceptance, which the selection carries from the others. Astra's round 1
on #430 added three. In `saved-report` node 2 reports command 1 at ACCEPT
and then commits and executes it, and node 1, which never had it, selects
an ACCEPT entry where a live read of node 2 would give a COMMIT. In
`crashed-candidate` node 1 crashes between its own promise of b1 and its
selection: it restores no campaign (`Follower::restore` resumes only a
bound decision) and cannot promise b1 again, so no selection of b1 counts
it. In `stale-page` node 0 executes command 1 ahead of its durability and
crashes, losing it: a page is read from the store gated at what is
durable (`catch_up::page`), so node 0 never served 1 and node 2 cannot
take it from node 0; in `durable-page` the execution is durable first, the
crash keeps it, and node 2 takes it after the crash. (The model before
round 1 served the in-memory order, a page the code cannot send.)
The bounded runs hold: `bag` (2.20M states to 14 steps; with a campaign
spread over its promises and selection it reaches fewer states than
`deep` at the same depth) and `bag-storage` (with a crash and
catch-up). With `Env` without "bag", the runs reach the states they did
(`deep` 4,259,286, `deep-tails` 4,509,058, `storage` 3,529,292). The
bag's two campaign steps are kept out of `Scripted.tla`'s `Do`, in
`Bag.tla`'s `BagNext`: in `Do` they doubled Apalache's time on the seed
scripts, which never take them.

### The fast path (task-d134 step 2, part 5)

`Fast.tla`'s scripts take the rule's two sides. In `fast-kept` node 0
proposes command 1 at b0, node 1 (in the fast set {0, 1}) pre-accepts it
alike and node 0 learns it decided fast; node 1 then campaigns for b1 from
nodes 1 and 2 before any acceptance, so only its pre-acceptance holds the
command, and the selection carries 1 at ACCEPT under the dependencies it
was decided with. `fast-lost` is the same history with the rule off: the
selection re-proposes 1, a command already decided, and `Safety` fails
(as `NoReproposalOfDecided` names it); `find-pf` finds that unaided in four steps (the campaign
before the fast learning). In
`fast-reordered` node 1 gets command 2's payload before 1's: its two
acknowledgements are not alike, nothing is decided fast, and the selection
adopts both in node 1's order (1 after 2), which is safe because neither
was decided.

Astra's round 1 on #432 brought four more, each failing on the model
before it. A pre-acceptance a Sync keeps takes the demoted path, as an
acceptance it does not carry does (`follower.rs`, task-d34, task-d74), so
the next selection does not read it as a vote of the new ballot
(`pre-demoted`: b2 re-proposes 1 where it adopted it before). A takeover
with no tails leaves the key log as it is (`Leader::from_recovered`
anchors only at a tail), so its first proposal can still be decided fast
(`empty-takeover`). A command decided fast commits, as any, only where it
was adopted (the learner tries the table's commands at ACCEPT), so a voter
that never knew a dependency reports no COMMIT (`fast-commit-adopted`).
A key log ignores a duplicate synchronization (`PathLog::sync`; the log
keeps the commands applied, `ap`), so installing an adopted command again
keeps the suffix after it (`duplicate-sync`). An entry counts as from
below the source only if no source voter reports it at ACCEPT or above
(`from_below`).

The scripts check that they run to their end by `NotDone`,
which each must violate after its other invariants held: TLC spent minutes
on `ENABLED` over a campaign step with the rule.

The bounded runs hold: `fast` (0.74M states to 11 steps, nightly)
and `fast-deep` (1.73M to 12, weekly). The rule is TLC's heaviest
operator: its inputs (the member's records, the entries, their paths and
dependencies) are evaluated once a selection (`PFCtx`, `TLCEval`) and each
of its four rounds once (a nested `PFStep(PFStep(...))` call re-evaluated
its argument at every use). With `Env` without "fast", the runs reach the
states they did (`deep` 4,259,286). The fast steps are kept out of
`Scripted.tla`'s `Do` (in `Fast.tla`'s `FastNext`), as the bag's are; the
model's new branches still cost Apalache about a fifth on the seed
scripts. Of the calibration table's 28 fast-path seeds, one is
represented, five are not reached and 22 are left to the Rust replay
(see Calibration).

### The fast path as the simulator runs it (task-d135)

Every row of `protocol_sim.rs` runs the fast path with crashes, its
promises are a voter's own, its followers catch up, and a crash loses
what was not durable. task-d135 checks its traces against the model, so
`"fast"` takes the bag, restarts, catch-up and storage as the code does,
and what the first traces showed it lacked.
- **The bag.** The selection's operators take their source as any
  selection does: the live records (`CampaignFast`, `Progress`) or the
  reports as sent (`Select`, which runs the rule over `rep[b]`, with each
  report carrying the reporter's paths). `fast-bag-kept` is `fast-kept`
  with one promise at a time.
- **Restarts.** `CommandTable::restore` rebuilds a key's index from the
  records: its latest is the highest command no other record depends on,
  and its log resumes at that command's path, with nothing pending and no
  position. A leader that restarts comes back as a follower, deposed from
  its ballots, so it learns nothing more there (`LeadsAt`). In
  `fast-restarted` node 1 restarts after a fast decision and its log
  resumes at command 1's path; node 0 then restarts and is deposed.
- **Catch-up.** A command caught up takes the decided path (`adopt`), and
  one new here becomes its key's latest outside the log's suffix
  (`initialize_installed`, `PathLog::install`). With `"fast"` a page's
  commands install at COMMIT and execute after (`install_pulled`, then
  the materializer), as the traces show. In `fast-caught-up` node 2, which
  never saw command 1, catches it up from node 0 and executes it.
- **Storage.** A caught-up record is a row at COMMIT once its window
  batch is durable, and the voter executes it only then (`install_pulled`,
  `next_executable`; `cwin`, `WindowDurable`). A window's commands share
  one batch (`install_catch_up`), durable all at once, and the next
  window starts only once every command of the last one has run (Astra on
  #441, rounds 2 and 3). A crash before that takes the records back to
  what catch-up replaced, with their paths (`priorPath`, `prior`'s
  companion); a crash after it keeps the rows and loses only an execution
  not yet durable, and so does every crash after it until the execution
  is durable. A page's next command is the first catch-up has not
  installed, whatever record the voter holds: a COMMIT it held only in
  memory is written in the window's batch too. Without `"fast"` too, a row
  one restart reloaded is durable (`Restored`), however often it is
  pulled again: a later crash does not take it back (Astra on #441,
  round 4). Without `"fast"` catch-up installs and
  executes in one step, so a lost execution of a caught-up command comes
  back either way (Astra on #441). In `fast-caught-lost` node 2 crashes
  before its window batch is durable: no record, no path, an empty key
  log. In `fast-caught-kept` the batch is durable and node 2 executes
  command 1 before it crashes, twice: the row comes back at COMMIT under
  the decided path, unexecuted, both times. In `fast-window-shared` node 2
  catches up commands 1 and 2 in one window and crashes after executing
  only 1: both rows come back. In `fast-window-split` the batch lands
  after command 1 alone, and command 2 waits until 1 has run. In
  `fast-window-live` node 2 committed command 1 itself before the window
  pulled it with 2: both rows come back. Storage's early proposals stay out of
  `"fast"`.
- **A payload's timing** (`Env`'s `"payload"`). Every voter is sent the
  submission, and a client presents it again, so a follower synchronized
  at b pre-accepts a command whenever its payload arrives: before the leader proposes it,
  long after, or while promised past its Sync. Its acknowledgement counts
  only for the ballot it is promised and synchronized at; one sent before
  the proposal is held, and the proposal counts it if it is alike
  (`Leader::hold_vote`). A leader proposes no command it holds a record
  of, as a selection may have re-proposed one whose payload reached a
  follower first (`CommandTable::initialize` refuses it).
- **What arrived during a campaign** (with `"payload"`, which lets a
  candidate pre-accept after its report). The candidate's activation
  re-proposes, after the selection's re-proposals and chained in identity
  order, what it pre-accepted after its own report and no entry or
  re-proposal names (`Follower::into_recovered`'s `arrived`).
- **A report as it is sent** (with `"payload"`). A voter sends the
  report it owes once every batch written before its promise is durable
  (`deliver_due_report`), and the report is its durable ledger then: a
  payload that reached it after the promise is named if its rows are
  durable by then. `Promise` owes the report (`due`) and `Report` sends
  it, naming any part of what was pre-accepted since. Such a record has
  no acknowledgement (its voter promised past its Sync), so a report that
  leaves it out hides no decision. Until the report goes, a Sync releases
  nothing at the voter (`report_cut` is empty).
- **Entries that wait on re-proposals** (with `CodeTails`). An entry
  whose selected dependencies reach, through other entries, a command the
  selection re-proposes is proposed right after the last such command,
  and the re-proposal chain goes on after the tails of what that placed
  (`Leader::from_recovered`'s `awaits` and `ready_tails`; task-d33,
  task-d34). Before, the model chained every re-proposal after the one
  before it.
- **A leader after its restart.** It comes back a follower at its ballot
  (`deposed`), and a payload that reaches it there is pre-accepted as at
  any follower.

With these (task-d135 step 2), a restart restores a record as its durable row,
COMMIT included, and an entry installed over a record alike is a step;
the restart keeps the COMMIT record a Sync entry's install wrote, through
later Syncs too (a ghost `comRow` names such records, since neither the
latest Sync nor the ballot's selection need name the command: task-d80's
merge carries it), and the row a Sync entry writes over a commit held in
memory, which a restart finds written or not (`rowDue`, `RowReady`)
unless a report counted or sent since waited for it, or an acceptance
went behind it in the journal (`WriteQueued`; `sync-commit-reported`,
`takeover-reported`, `takeover-accepted`), and queues a Sync COMMIT entry again whose
record came back below COMMIT (Astra on #445). Both ghosts stay empty in
a bound with no restart (`RowGhosts`), and a run's last restart empties
them, since nothing after it reads them. With restarts the bounds grew
(full CI run, Dec 25): `restarts` and `installer-catchup` 9.43M to 13.20M,
`three` 17.85M to 23.13M, `three-tails` 18.47M to 23.74M, `storage-catchup`
11.48M to 12.62M, `storage-deep` 8.77M to 9.76M, `bag-storage` 7.92M to
8.27M, `storage-five` 3.88M to 4.09M and `storage` 3.54M to 3.87M.

It is a part of its own because it multiplies the fast path's
interleavings: `fast` with it passed its 20 minutes, so `fast-payload`
runs it weekly, and every trace check takes it. `fast`, `bag` and `deep`
reach the states they did (742,643, 2,197,456 and 4,259,286), and
`deep-tails` its 4,509,058: the other changes act only with restarts,
catch-up or storage.

### Checking a simulator trace (task-d135)

With `PROTOCOL_SIM_MODEL_TRACE` naming a file, `protocol_sim.rs` writes
what the model sees of each voter after each transition that changed it:
its promise and synchronized ballot, its executed order and how much of
it is durable, and its records below execution with their phase and
dependencies; then the run's fault and heal counters.
`scripts/ci/sim_trace.py check TRACE` numbers the commands in identity
order (the order the code chains re-proposals in), maps a ballot to
`number * N + leader`, and has TLC replay the trace on `TraceCheck.tla`:
the model must reach each line in turn, with a few steps between two
lines that stay on the way from one to the next. A voter restarts only
where the run crashed it: the restart writes a boot line after the
crash, and the crash is spent there, on the boot's own line, or on a line
of its own, as it was, when the boot changed nothing the model sees
(Astra on #441, round 2). A line is reached only once its crashes are
spent, so hidden steps can come before an unchanged boot's restart,
among them a catch-up install that leaves its voter's view as it was (a
COMMIT it held already, written in the window's batch; Astra on #441,
round 5). A voter down on a line, crashed before it and not booted yet,
takes no step until its restart, however many lines later: no page or
durable write reaches it while it is down (rounds 6 and 7). `--explain N` prints a behaviour reaching
line N, and succeeds only when there is one. A
full-length run is too large for TLC (60 commands and some 50 ballots
check at about 40 states a second), so the checks take shortened runs
(`PROTOCOL_SIM_SCALE=commands,steps`). The model's walks over
dependencies are unrolled for four commands (`KBound`), so the checker
takes a trace of at most four, and only one that ends with its counters
line: a file cut short is not a run (`--prefix` checks one anyway, to
debug). A follower applies a Sync (its releases, demotions and entries)
once the Sync's row is durable, where the model installs it in one step,
so a trace shows a follower's synchronized ballot only from then
(`synced_selection`). Each refusal so far was a gap in the model, closed
above.

Step 3 (rows 18, 22 and 23). With `"fast"` and storage, an acceptance is
durable only with its batch: the voter holds it in memory until then, its
acknowledgement does not count (`accepted`), and a crash takes it back to
the record before (`unack`, `AcceptDurable`). That covers the leader's
own proposal, which it holds from its pre-acceptance on, and a follower's
acceptance (row 22's crash of every voter, in task-d89's window). An
execution a crash keeps was written after the acceptance, so the
acceptance under it is durable. The leader's proposal batch carries its
acceptance when the guard passes as the proposal is built; where a
prerequisite lags (`lag`) it holds the record at PRE-ACCEPT alone, can be
durable so, and then releases the proposal's sends and early readiness
(`pdone`) before the leader's acceptance counts. A report waits until
no acceptance of its voter is in memory only (`Flushed`), as
`deliver_due_report` waits for the batches its cut names (Astra on #456).
The journal is FIFO: a voter's batch is durable only after every batch
it submitted before (`after`; Astra on #456, round 4). The leader adopts
a lagging proposal only once its proposal batch is durable, in a batch of
its own, and an acceptance pending when catch-up installs its command
keeps its place ahead of the window's batch (`win`): once it is durable a
lost window goes back to it (Astra on #456, round 5). Catch-up windows
and execution groups share that journal: each records what was submitted
before it (a window its pending acceptances and the executions then,
`xpos`; an acceptance whether a window was open, `aw`, and the
executions then), is durable only after those, and a crash that keeps an
execution group keeps every acceptance and window submitted before it. A
report also waits for an open window (`Flushed`; Astra on #456, round 6).
A window's batch is assembled before it is submitted, so catch-up adds
nothing to it once the voter submitted anything after it
(`WindowSealed`); an acceptance under a lost window, submitted before a
kept execution group, comes back accepted; and a voter the trace check
takes as writing at once still holds a batch while anything submitted
before it is pending (`EarlierPending`; Astra on #456, round 7). A proposal batch durable
at PRE-ACCEPT at once writes the Sync rows queued before it, as one that
completes later does (`WriteQueued`; Astra on #456, round 3). The
leader's own fast vote is its reply, which waits for its proposal batch,
so a fast decision does too (the weekly `fast-storage` bound found one
lost with a proposal held in memory; `fast-own-held`). A pending batch
records whether it carries an acceptance (`unack.acc`). The leader's
proposal batch does where its guard passed, since the leader accepts as
it builds it: a catch-up window over it, or an execution group after it
that a crash keeps, brings the command back at ACCEPT (`caught-proposal`,
`held-accept-kept`; Astra on #456, round 8). Where the guard failed it is
the proposal alone, and a lost window goes back to PRE-ACCEPT
(`caught-lagging`). A Sync installs
only behind every batch written before it (`Flushed`, which a promise
under "payload" does not wait for; `install-flushed`; Gemini on #456).
When the guard passes, the model defers a higher promise until the
leader has recorded its acceptance, since the code accepts as it builds
the batch (`Building`, `promise-waits`; Astra on #456, round 9).
Early send now runs with the fast path
(rows 18 and 23), and a client presents a command again whose proposal
every voter lost. The checker keeps the search small in two ways. Only a
voter that crashes within `SIM_TRACE_PENDING_STEPS` simulator steps (20)
of a line may hold an acceptance in memory on the way to it (`Pends`,
`TracePends`): any other's batch is durable long before. And TLC tells
states apart by `TraceView`, which drops a ballot's saved reports once
no voter is at it and its candidate cannot promise it any more, its
acknowledgements and fast decisions once no voter is at it or can still
promise it late, and each voter's cuts but at its promise: no step reads
them then, and without this the dead campaigns' copies doubled row 22's
states with each line. A behaviour found is still one of the model; a
view that merged too much could only refuse a trace that should pass.
With these, all 18 rows' seed-1 traces validated on the model as step 3
left it, in 3 s to 4 min each; `traces.toml` names the seeds checked now.

A trace names whether each record holds its payload, and the checker does
not read it: the model takes a record at COMMIT to hold one, as
`OwnDecisions::executed` needs to carry it (`With`). The trace check
alone does not establish that.

The trace job (step 4, `scripts/ci/check_traces.py`, the `traces (TLA+)`
jobs) runs this for every row of `traces.toml`: one seed each on a pull
request, three on the weekly and manual full runs. The seeds are ones on
which the row's faults fire at four commands, and the job checks the
run's counters for them (`fired`) as the faults stopped, since healing
restarts every node, and that it healed, beside the trace being a
behaviour of the model. It then takes each guard `traces.toml`
lists out of a machine, and the checker must refuse that trace: with the
leader's slow quorum cut to its own acknowledgement
(`slow-quorum-of-one`), row 22's seed-1 trace is refused at the leader's
first commit.

Not covered yet. Beyond seed 1, 65 traces of the rows' other seeds were
tried (each with its faults fired, up to 8 to 10 min each), and 47
validate; the table's weekly seeds are among those. The other 18, by
where they stop:

- At a voter's restart (10): rows 19 (seeds 2, 3, 7), 22 (13, 15, 21) and
  23 (2, 4, 5, 6). The restart loses what the voter held in memory in a
  way the model does not take back: a pre-acceptance not yet durable
  (row 23 seed 2), or an acceptance held longer than the checker's
  20-step window (row 19 seed 2: a wider window, or the trace's own
  journal events as the only places an acceptance becomes durable, made
  the search too large).
- At a journal batch made durable (5): rows 9 (seed 4), 14 (3), 21 (3),
  23 (3) and 24 (6), among them Syncs applied in a shape the model's
  one-step install does not take.
- No outcome within 8 min (3): rows 9 (seed 3), 10 (2) and 21 (2).

Row 21's seed 1 joined them when the simulator's runs changed with
task-d139's retry of a failed batch's adoption (#452, #454): voter 1
restarts without a pre-acceptance it held in memory while a batch failed,
which the model does not take back either. Row 21 now runs seed 4 on a
pull request and seeds 4, 8 and 9 weekly. Row 19's seed 6 finds no
outcome within 25 min on the model as #456's review rounds left it (nor
on round 2's), stopping after line 65 of 86 at a journal batch made
durable; row 19 runs seeds 1, 8 and 9 weekly.

The two looked at closely (row 19 seed 2, row 23 seed 2) are gaps in
the model or the checker; the others are not diagnosed yet, so any of
them could still be a fault in the code.

### The code fixes after the system proof (tasks d148 to d151)

The Verus work on the whole system (task-d142) found three safety bugs in
the code and one place where the model differed from it. Each is now in
the model, with the old behaviour kept as a `FixesOff` case where it was a
rule the code changed.

- **The re-proposal path.** A re-proposal carries the leader's own
  record's path (`Leader::repropose` sends `record.path`): the demoted
  path where the leader held a pre-acceptance, which its activation
  demoted, and its own path where it held an acceptance. The model gave a
  fresh path that no follower's log reached, which hid a fast decision a
  later selection lost (`reproposal-path`, the Verus thread's history:
  Safety broken on the model before, run to its end now). The leader
  encodes that path once, while it leads the ballot: the first acceptance
  of the re-proposal keeps it in `ppath`, and one delivered after the
  leader moved on takes it from there, not from the leader's record as it
  stands then (`reproposal-late`, which breaks on reading the record). The
  first acceptance waits for the leader's activation, the install of its
  own Sync, which demotes what it does not carry (`reproposal-early`,
  `reproposal-active`).
- **task-d148.** A client presents a command again that a Sync left out,
  in the fast bounds: a voter outside the quorum may hold it, decided
  fast there. The possible-fast rule no longer has its path check
  (`PrefixDecided`): it read a member's records one from another, which
  name dependencies no leader gave, and so dropped a command decided fast
  (`d148-off`, Safety; `d148-on` runs to its end). `"d148"` in `FixesOff`
  keeps the check, with task-d78's and task-d123's walks inside it, so
  `find-d78` and `find-d123` turn it off as well.
- **task-d149.** The installer rule reads a Sync's ACCEPT entries too,
  for a dependency the Sync neither carries nor re-proposes
  (`install::left_out`). The rule and `InstallWaitServed` share that
  test (`WaitsOn`), and `installer` and `installer-catchup` recheck
  `InstallWaitServed` and `LeaderNeverWaits` with it. Neither bound
  reaches a voter whose only wait is on an ACCEPT entry: a search of
  `installer` for one ends without it (4.26M states).
- **task-d150.** A follower votes fast only promised and synchronized at
  the ballot, in its fast set, with no entry of its Sync waiting to
  install (`Follower::votes_fast`). A pre-acceptance that is no vote keeps
  the demoted path (task-d74), which the model had not done before. The
  script pre-accepts the new command before its proposal, so its
  acknowledgement is held for it whatever its dependencies and path:
  `d150-off` holds it (`D150Vote`), and `d150-on` does not and keeps the
  demoted path (`D150Path`).
- **task-d151.** A selection commits an ACCEPT entry the candidate
  executed only where it executed it under the entry's dependencies
  (`commit_executed`); otherwise it stays an acceptance. The model's
  bounds do not reach a candidate that executed a command under other
  dependencies than an eligible acceptance's, so this switch is not
  exercised. The code's wait for the durable row of a command the
  candidate forgot is not modelled: the model keeps every row.

- **task-d178** (`Env`'s `"marker"`, with `"payload"`). A Sync's marker is
  written (`MarkerWrite`) and durable (`Install`) in two steps. The table
  follows it only once it is durable, so between the two the voter still
  holds the acceptances the marker demotes and the records it releases. It
  installs, activates and reports nothing then (task-d20, task-d85); it
  takes payloads in and learns decisions. What the marker's batch copies,
  releases and demotes is fixed when it is written, and a command decided
  since stays decided. An ACCEPT entry's batch can be refused by the fence
  of a later promise (`InstallEntryRefused`): the entry is in memory, with
  no row and never acknowledged, and it stays pending, to be installed
  again unless a marker comes first (`marker-again`).
  - A payload's record that names such an entry carries its rows, and those
    go durable after the marker. With the fix they are what the marker
    left; with `"d178"` in `FixesOff` they are the table's, and the
    acceptance is back under the new ballot (`d178-off`). The model has one
    record a voter and command, so there it takes the row, which reports
    and restarts read, where the code's table has the demoted one.
  - A command the marker releases gets no row from such a batch. Before, it
    had one, which outlived the release (`marker-released-off`,
    `marker-released`). The report's cut has the entries that wait to be
    installed only with `"marker"`, as the code's always has. A restart
    rebuilds the cut from the rows alone (`marker-rebuilt`; Astra on #485).
  - A crash before the marker is durable takes back the marker and every
    record written behind it (`marker-lost`; Astra on #485).
  - The marker's batch writes the rows of what it demotes and deletes those
    of what it releases, and no others: an entry with no row which the new
    Sync carries alike still has none, until its own entry's batch, one
    that names it or its execution writes it (`marker-unwritten`,
    `marker-entry`, `marker-carried`, `marker-commit`; Astra on #485). An
    older row under the same dependencies counts as its row, whatever the
    phase (`marker-settled`).

  Left out: `"storage"` and catch-up beside it, a marker whose batch fails,
  a refused COMMIT entry, a refused vote, a promise or an execution made
  while the marker is in flight (they are made after `Install`, their
  batches being behind the marker's), and the other two writers of such a row (a row over a nothing,
  and a rebind).

The leader's own vote for a fast decision is its proposal batch once
durable (`FastCommit` needs `Storage => c \in pdone[b]`, #456), as the
Verus thread asked.

### A wipe and the peer store (task-d134 step 2, part 6)

Design Section 5.4 says a voter that lost its storage does not restart
empty under the same identity. The peer store (task-d121) refuses what it
can see of one: a store other than the one a peer recorded. `Wipe.tla`'s
scripts take its cases at three voters. In `wipe-reporter-off` command 1
is decided at b1 by nodes 1 and 0, node 1 executes it, and node 0 is
wiped; node 2 campaigns for b2 from nodes 0 and 2, neither of which holds
1 now, binds without it, decides command 2 with no dependency and
executes it where node 1 executed 1 (`OneOrder`). Node 2 had recorded node
0's store from b1's Sync, so with the peer store (`wipe-reporter-on`) the
campaign is refused. In `wipe-candidate-off` the wiped voter is the
candidate, node 2, which counts its own empty report; node 0, which
recorded node 2's store, refuses its `NewLeader` in `wipe-candidate-on`
(C4). In `wipe-first-contact` node 2 never heard of node 0 before the
wipe: it has no row to refuse by, and b2 loses command 1 with the peer
store on. `find-wipe` finds the same unaided in 7 steps: a voter wiped
before any campaign, when no peer has a row for anyone. So the peer store
fences what a peer recorded, and only Section 5.4 rules out the rest:
the model assumes it (no wipe without `Env`'s `"wipe"`), as TIP-0002
says the proof must, and checks the peer store's refusals apart from it.
Astra's round 1 on #434 added two more. A voter's promise and the
candidate's count of its report are checked apart (`VoterPromises`,
`Promises`): the daemon sends a Sync with its `NewLeader`, so a wiped
voter whose late reply the leader refuses still promises and installs
(`late-install`), and the leader keeps its row. A ballot binds once
(`b \notin bound`): the model keeps one history per ballot, so a wiped
leader, whose promise is gone, campaigns only for a ballot not yet bound,
as if its ballots were fresh, and never reports late to itself
(`wiped-leader`). The genesis leader wiped comes back to b0 with an empty
table, so its next proposal depends on nothing (`genesis-wipe`). A wipe also clears the voter's durable prefix (`dur`).
A voter that comes back as a new generation through membership (task-d41)
does so under a new incarnation, which membership's absence from the
model leaves out.

### The read barrier (task-d134 step 2, part 7)

`Reads.tla`'s scripts take the barrier's case. Command 1 is decided at
b0 and executed by nodes 0 and 1; node 1 wins b1 from nodes 1 and 2 and
decides and executes command 2 after it. Node 0 never heard of b1. A
read arriving at node 0 for b0 has index {1}, which node 0 executed, so
only the confirmation round stands between it and an answer without
command 2: no majority holds b0 any longer, and the round never confirms
(`stale-read-on`); with no round (`stale-read-off`) node 0 answers
`<<1>>` and `ReadsSeeAnswered` fails. The same read at node 1 for b1 is
confirmed by nodes 1 and 2 and answered with both commands
(`current-read`). With the wait for the index off, `find-index` finds a
leader answering before it executed a command a follower had executed,
unaided in 9 steps. `reads` (1.18M states to 11 steps, nightly)
and `reads-deep` (6.72M to 13, weekly) hold.

The barrier follows the code in three more places (Astra's round 1 on
#436). The index counts only what the leader proposed in its ballot:
the activation re-proposes every Sync entry but a COMMIT it executed, so
at b1, before command 2, node 1 has proposed nothing and no read arrives
(`read-index`); an entry it re-proposed stays in the index once it
executes. The activation's second pass counts too: a re-proposal it
holds a record of below COMMIT, and a nothing it hasn't committed, so a
read at b2 whose leader re-proposes command 1 (accepted at b0) arrives
with index {1} before any fresh proposal and waits for 1 to execute
(`read-reproposed`, Astra's round 2). A voter confirms the round only promised and synchronized at
the read's ballot, so b1's read waits for node 2's install
(`confirm-synced`). And the read is answered only while its leader still
leads the ballot: a confirmed read at b0 whose leader promises b1 while
it waits for its index is not answered (`answer-deposed`).

## The frame log (TIP-0003)

[`FrameLog.tla`](FrameLog.tla) is the protocol that
[TIP-0003](../../docs/tip-0003-perf2.md) proposes. It shares nothing with
`Recovery.tla`. The same steps are proved for any number of voters, ballots and
commands in [`frame_log`](../../crates/coord-consensus/src/frame_log.rs), and
the code in [`frames`](../../crates/coord-consensus/src/frames.rs), which
no released build starts, is proved to take them. The model is here
for what a proof does not give: a history when a rule is wrong, and that a
domain can always go on.

**What it keeps:** votes at any prefix of the leader's log, so every way to cut
it into frames; frames that leave before the leader's journal has them; tails
and fast votes; promises and their reports as they stood, read at any time
later; selection from any majority with the candidate in it; a candidate that
binds late; Syncs installed whole; restarts that lose any part of what was not
durable, with executions kept ahead of the journal or lost behind it; learning
from the leader or by one's own count; a collector that counts the votes and
answers; and one read.

**What it leaves out:** a voter's memory ahead of its journal, other than the
leader's log (a follower's step here is its durable step, before which it says
nothing); messages as such (a step reads what was said, at any time later, any
number of times); trimming the log; the first frame ballot after per-command
ones ([`FrameStart.tla`](#the-first-frame-ballot-tip-0003) has it); the configuration after
this one; and results. A command here is one admission of it:
that one command id cannot stand in a log under two admissions is the proof's.

**What it checks:** `Safety` (decided logs are starts of one log, and each
Sync starts with all that was decided below it; voters execute one order, all of
it decided, no command twice; a read returns what was answered before it came; nothing
is decided after the configuration's end, and no read that came after a voter executed it
is answered),
`LabelTrue` (a voter's log is what its label says, or decided) and `AnyMajorityLeads` (any majority's reports, as they stand,
give a selection with all that was decided, whoever knows of it).

A run that holds has searched its whole state graph: the constants bound it,
and there is no bound on depth. Times are on GitHub's four-core runners, but for
the pull-request set, which was run on two cores.

| Run | Set | Voters, commands, ballots, restarts | With | States | Time |
| --- | --- | --- | --- | --- | --- |
| `frame-slow` | pr | 3, 2, 0-2, 1 | the slow path | 0.11M | 21 s |
| `frame-fast` | pr | 3, 2, 0-2, 0 | the fast path | 0.05M | 16 s |
| `frame-learn` | pr | 3, 2, 0-1, 1 | learning by one's own count | 0.11M | 40 s |
| `frame-learn-fast` | pr | 3, 2, 0-1, 1 | the fast path, learning from the leader | 0.13M | 33 s |
| `frame-genesis` | pr | 3, 2, 0-1, 1 | the fast path, learning from the leader, and a first leader that leads again when it finds its store unused | 0.13M | 17 s |
| `frame-end` | pr | 3, 2, 0-1, 1 | one of the two commands ends the configuration (rule 13); the fast path, learning from the leader | 0.12M | 22 s |
| `frame-fast-crash` | weekly | 3, 2, 0-2, 1 | the fast path | 0.30M | 1 min |
| `frame-crashes` | weekly | 3, 2, 0-2, 2 | the fast path | 0.81M | 1 min |
| `frame-fast-ballots` | weekly | 3, 2, 0-3, 1 | the fast path | 5.91M | 11 min |
| `frame-frontier` | weekly | 3, 2, 0-2, 1 | the fast path, learning from the leader | 4.20M | 9 min |
| `frame-five-one` | weekly | 5, 1, 0-2, 1 | the fast path | 2.00M | 7 min |
| `frame-five-fast` | weekly | 5, 2, 0-1, 1 | the fast path | 3.13M | 7 min |
| `frame-reads` | weekly | 3, 1, 0-2, 1 | a read at the leader's commit, learning from the leader | 1.40M | 2 min |
| `frame-reads-end` | weekly | 3, 1, 0-2, 1 | a read at the log's end, learning by one's own count | 3.12M | 9 min |
| `frame-reads-collector` | weekly | 3, 1, 0-2, 0 | a read at the log's end, a collector that answers on its own count | 0.42M | 1 min |
| `frame-end-reads` | weekly | 3, 2, 0-1, 1 | as `frame-end`, and a read at the log's end | 2.74M | 8 min |

`frame-genesis-vote` is a witness, and must violate `NoVoteCountsAfterReboot`: a
fast vote for a command that a first leader's lost proposal disagreed with
counts once the leader boots again and proposes that command.

These must violate `Safety`, each within seconds (`frame-slot-rule` the part of
it named `SyncComplete`: a Sync lacks what a lower ballot decided, and the three
of the end `NothingAfterEnd` or `ReadsBeforeEnd`). All but the last two leave out or
replace one rule (`Broken`), and hold with the rule back:

| Run | What is broken |
| --- | --- |
| `frame-no-label-order` | A candidate takes the longest log, whatever its label. |
| `frame-slot-rule` | A candidate takes the newest entry at each position (review's case on [#276](https://github.com/tuplesky/tuplesky/pull/276#issuecomment-6858204830)). |
| `frame-old-label` | A log is labelled with the ballot that first proposed it. |
| `frame-kept-past-sync` | A voter keeps its frames past the end of a Sync. |
| `frame-label-before-bytes` | A voter takes a Sync's label before it has the log. |
| `frame-tail-dropped` | A selection leaves the tails out. |
| `frame-vote-before-durable` | The leader's vote leaves before its journal has the frame. |
| `frame-genesis-early` | A domain's first leader sends frames before a row of its own is durable, crashes, finds its store unused and leads again. |
| `frame-start-digest` | A follower takes a frame that agrees with its log where the frame starts, and compares no further. |
| `frame-leader-resumes` | A leader goes on with its ballot after a restart. |
| `frame-vote-after-promise` | A voter votes after it promised a higher ballot. |
| `frame-read-unconfirmed` | A read is answered with no majority behind the leader. |
| `frame-read-below-sync` | A read at the leader's commit does not wait for its Sync's end. |
| `frame-end-proposes` | A leader proposes a command after the configuration's end. |
| `frame-end-tail` | A follower takes a command ahead after the end, and a candidate goes on with its tail. |
| `frame-end-answers` | A leader whose log has ended answers a read. |
| `frame-read-peer-learned` | Nothing in the rules, but a read waits for the leader's commit alone while voters learn by their own count. |
| `frame-read-collector-answers` | As above, with voters that learn from the leader and a collector that answers on its own count. |

### The first frame ballot (TIP-0003)

`FrameLog.tla` starts a domain at a frame ballot. [`FrameStart.tla`](FrameStart.tla)
has the way there, [Section 7](../../docs/tip-0003-perf2.md#7-starting-it-in-a-running-domain)
of the design: some leaders lead by frame already and others do not.

**What it keeps:** ballots of either kind, chosen when a candidate binds; per-command
acceptance in any order, with each command's dependency, which is more than the code
does (it accepts a command only after what it depends on); commits that a voter can't
execute yet; executions, and those that a crash takes back; catch-up at any time,
in a campaign too, which writes the commits it pulled first and executes them later;
the reports as they stood; what today's rules select, and every way to lay it out
after the start; the start as a position alone, with nothing before it compared; and
a per-command ballot after a frame ballot that no majority installed.

**What it leaves out:** the fast path, commands decided as nothing, commands that do
not conflict, trimming, and a leader's frames ahead of its journal. The first two
change what today's rules select, which `Recovery.tla` checks, and not how it is
laid out. The last is `FrameLog.tla`'s. A dependency here is the one command
before, where the code names a set. And no voter forgets what it executed: here a
candidate knows by name what its start covers, and leaves it out. One that was
restored from a checkpoint has no names for that part, so the layout's code has to
settle it.

**What it checks:** `Safety` (one order of execution, all of it decided where it
stands; decisions of both kinds agree; each Sync holds what was decided below it,
where it was decided; no per-command ballot after a frame ballot that a majority
installed; one order before the start; every voter in a frame ballot executed as far
as its start, after a crash too) and `AlwaysExact` (any majority's reports can be laid
out with each entry right after its dependency, as long as the ballot can still win).

| Run | Set | Voters, commands, ballots, restarts | States | Time, one worker |
| --- | --- | --- | --- | --- |
| `start-commands` | pr | 3, 2, 0-1, 0 | 0.18M | 1 min |
| `start-ballots` | pr | 3, 1, 0-2, 1 | 0.24M | 1 min |
| `start-mixed` | pr | 3, 1, 0-3, 0 | 0.63M | 3 min |
| `start-layouts` | pr | none: the layout of given selections (`LayoutCases`) | | seconds |
| `start-crash` | weekly | 3, 2, 0-1, 1 | 1.39M | 5 min |
| `start-late` | weekly | 5, 2, 0-2, 0, steered (`LateCandidate`) | 3.84M | 36 min |
| `start-late-skips` | weekly | the same, and voters that can't compare what they executed | 3.86M | 35 min |
| `start-two-commands` | weekly | 3, 2, 0-2, 0 | 6.34M | 28 min |
| `start-three-commands` | weekly | 3, 3, 0-1, 0 | 11.48M | 51 min |

`start-late-skips` is for a voter that was restored from a checkpoint or trimmed its
records. It skips the comparison past the start, and its log may then differ from what
it executed. The run holds everything else (`Uncompared`).

Each of these leaves out one rule, and must violate what is named:

| Run | What is broken | Violates |
| --- | --- | --- |
| `start-behind` | The first frame ballot's candidate binds before it has executed as far as each reporter. | `SyncComplete` |
| `start-again-last` | All entries come first, also one that depends on a command proposed again. | `SyncComplete` |
| `start-layouts-again-last` | The same, on a selection the code can meet: an entry that was accepted, after a command proposed again (task-d34). | `LayoutCases` |
| `start-volatile` | A voter installs a frame ballot before what it executed is durable. | `StartHeld` |
| `start-volatile-frame` | The same, only for a voter that comes from another frame ballot. | `StartHeld` |
| `start-back` | A candidate goes by command though the newest label it reads is a frame ballot. | `SyncComplete` |
| `start-back-empty` | The same without any command: the frame ballot's Sync is empty. | `SyncComplete` |
| `start-old-frame` | A candidate that goes by command takes the log of an older frame ballot as entries. | `AlwaysExact` |
| `start-no-compare` | A voter that executed past the start does not compare that with the Sync. | `StartHeld` |

And these are witnesses. Each must find its history: `start-executed` (a frame ballot
decides from an executed start), `start-carried-commit` (it decides a commit that a voter reported and nobody had
executed when the candidate bound, after the entry it depends on; with commits
reported as accepted only, `start-carried-unreported` finds none), `start-command-after`
(a per-command ballot decides after a frame ballot that no majority installed), and
`start-no-order` (a late candidate has reports that no order fits, whatever it learned
since).

### Traces of its simulator (task-d184)

`frame_sim` runs whole voters in frame ballots through `protocol_sim`'s fault
rows. With `FRAME_SIM_MODEL_TRACE` it writes a run as a trace, and
[`FrameTrace.tla`](FrameTrace.tla) has TLC look for the same history in
`FrameLog.tla`. `scripts/ci/frame_trace.py` ties the two together:

```sh
FRAME_SIM_SCALE=8,400 FRAME_SIM_ONE=18,5,1 FRAME_SIM_MODEL_TRACE=/tmp/t.jsonl \
  cargo test -p coord-consensus --test frame_sim one_seed
python3 scripts/ci/frame_trace.py check /tmp/t.jsonl
```

**A line** is one voter's: what the model has of it after a step (its promise,
label, log, what of that is durable, its votes ahead and how much it knows to be
decided), and what it said. Only that voter's steps may lead to its line. What it
said has to be true of the model then: a vote is one that the model counts, a
report is the one that its promise left, a frame is on its leader's log, and a
Sync is the one that was bound. So a message that leaves too early is refused,
though nothing went wrong in the run.

**A follower is shown as its disk is,** since the model's follower steps are
durable ones. A leader is shown as its memory is, with how much of it is durable.

**Two steps are wider than `FrameLog`'s,** and are as the proof has them: a voter
learns any log that is decided, from a message that may be old, and it promises a
ballot that its candidate has given up since.

**A command that ends the configuration** has a line of its own before the first of a
voter that shows it, and the model takes it into `Ends`. So a trace of row 25 may have
several, one for each change that a leader tried.

**What is checked:** `scripts/ci/check_traces.py --sim frame` runs the rows of
[`frame-traces.toml`](frame-traces.toml), each at three and at five voters, with
eight commands. A pull request checks one seed of each and the weekly run three.
The run must heal, and the row's own faults must have happened in it. The
weekly set is 102 traces. Then
eight guards are taken out of the machine one at a time. Those traces must be
refused, and be behaviours without the change. In those runs `frame_sim`'s own
checks found nothing wrong.

**Not covered:** what a trace does not show, which is reads, results, the
collector and the bytes of a command; and runs of more commands than eight.

## A client's window

[`ClientWindow.tla`](ClientWindow.tla) has one client, its requests and the floor
that the domain keeps for it (design Section 6.5). It asks what the other models
don't: after an outage, can this client still write? A request more than a window past
the floor is refused, and only an admitted request moves the floor. So a client that
gets further ahead than one admission can make up for is refused for good.

**What it checks:** `CanWrite`. Once everything in flight has executed or is lost, one
of the client's next writes is admitted. It is an invariant, not a temporal property:
every state leads to one with nothing in flight, and from there the client's writes
are the only steps. The invariant follows them one by one, and after a refusal the client
goes on as the model's own step has it (`Heard`). `NothingLost` says that the domain never retires a request that
the client may still present again.

**What it leaves out:** consensus, other clients, retries of one request, and the
code's sizes: it runs a window of 4 that moves by 2, where the code has 1,024 and 64.
`coord-storage`'s `a_client_refused_for_good_goes_on_as_another_instance` runs the
code with its own.

These rules shut a client out. The code had each of them in turn:

| Run | The rules | How the client gets there |
| --- | --- | --- |
| `client-no-ack` | Nothing moves the floor. | It sends a window of requests. |
| `client-burst` | A request carries what its client has finished with. | It sends a window at once. |
| `client-reads` | The window is measured from the floor that a request's own acknowledgement establishes. | It only reads, which moves nothing. |
| `client-giveup` | A read past half the window is ordered. | It gives up on requests that never execute, as in an outage. |
| `client-slow` | The same. | One request is slow, and the others go on. No outage is needed. |

With today's rules a client that is refused goes on as a new client instance, whose
floor starts at zero. `client-renew` (requests given up) and `client-renew-reads` (three
at once, with reads) hold, and `client-renewed` is the witness that a client does renew.
`client-renew-keepseq` shows that `CanWrite` can fail here as well: its new instance
goes on with the old one's sequence, which is past its window from the start, so it is
refused again and again. `client-refused` holds too, with another rule in its place:
that a refused request's acknowledgement moves the floor as well. The code doesn't have
that one. It changes what every voter computes, so a running domain could only go over
to it with all its voters at once.
