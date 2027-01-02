# Release notes

What an operator should know about a build before running it. The
newest entry comes first.

## After alpha.2: a voter can write a shorter journal record, and every voter reads it

A voter can journal a write without its rows, which a start works out again from
the command (task-d210 and task-d211, [TIP-0003's phase F7](../tip-0003-f7-design.md)).
Every voter of this release reads such records. None writes them unless it is
told to, with `execution_records = "facts"` in `[journal]`. A later release will
do it by default.

- **To try it,** set it on one voter and restart that one. It is a voter's own
  matter, so the others don't have to follow. Its `build` line then has
  `journal_writes=3`. Local images have to be on.
- **Setting it back to `"rows"`** works at any restart.
- **If a voter says that facts "do not give its rows back",** it has found a defect
  and journals rows until its next start. It also publishes a local image at once. Keep it
  running until it says that "an image has every record of facts" (`facts.image_due` in its
  metrics is then false): a start before that reads the records, and may stop at one.
  Set `execution_records = "rows"` in its configuration before the next start, or it writes such
  records again. And report it. `facts.mismatch_at` in the metrics has the position.
- **Nothing changes in a voter that has none:** its journal, its disk and what
  compaction deletes are as before. Its `build` line at a start has
  `journal=1..3 journal_writes=1`.
- **Going back to an older release** doesn't work while the journal has such
  records. Set `"rows"` first, restart the voter, and wait until it says
  `checkpoint represented=… retired=true`: its journal then begins after them.
- **While a journal has them,** compaction deletes old versions only up to the
  first such record, until the next local image is published
  (`checkpoint_after_records` and `checkpoint_after_seconds`). `held` in the
  metrics' `gc` block has the revision, and is null otherwise. With images turned off (`checkpoint_after_records = 0`)
  the voter publishes one for this, and then none.
- **A voter that can't work a record out** doesn't start. The error names the
  position and says what is missing. Its journal stays as it was.

## After alpha.2: releases ship programs and a container image

alpha.1 and alpha.2 shipped sources alone. From the next release on there are
archives with `coordd` and `coordctl` for Linux on x86_64 and arm64, and an
image with the same programs (task-d205, [releases.md](releases.md)).

- **`coordd` is built with a profile of itself under load,** which is the faster
  build and the one measured against etcd.
- **Nothing in a voter's state or configuration changes.** A voter that you built
  yourself can be stopped, and started again with the release's program.
- **The image runs as user 65532.** A state directory that another user made has
  to be given to it first.

## After alpha.2: an API server's edge no longer stays refused after an outage

In alpha.2 and before, `kine-coord` could come out of an outage refused for
good, with the domain healthy again (task-d206).

- **When.** An edge that sent about 1,100 requests that the domain did not
  execute, such as 10 s without a quorum at 110 requests a second. Requests that
  a frontend turned away as `session busy` count. Load alone could do it too: an
  API server with more than about 1,000 requests waiting at its edge at once, or
  one slow request while the edge sent as many others.
- **What it does.** Every request of that edge fails with `retry key outside the
  window`, reads too, until its next credential exchange gives it a new
  session. Under load, some of them fail for as long as the load lasts.
- **What to do on alpha.2.** Restart the edge.
- **Now.** The edge goes on under a new client instance at the first such
  refusal, and issues the refused operation again. The old one's retained
  results, at most a window of them, stay in the store, as they do when an edge
  restarts or gets a new session. And a request that waits at the edge no longer
  counts against the window until it is sent.
- **Upgrading.** Replace the edges. Voters need nothing, and an edge of this
  build works with alpha.2's.

## After alpha.2: a domain can decide by frame

A new feature, `frame-log`, has the leader decide whole frames of commands and
not each command by itself ([TIP-0003](../tip-0003-perf2.md)). A write costs
less CPU and less disk on every voter. A domain that `coord-harness` provisions
now has it from its first election on. One that is running has it only once you
turn it on.

- **Turning it on.** Once every voter runs this build and holds
  `answer-on-release` and `batched-round` (a domain that `coord-harness`
  provisioned has both from its start), ask the leader:
  `coordctl feature --socket "$sock" activate frame-log`. No restart is needed.
  The domain has one more election.
- **The fastest build has a profile of itself under load.** A release's `coordd`
  is built so ([releases.md](releases.md)), and `scripts/build/pgo.sh OUT` does it
  from the sources. With it, five voters on three CPUs did 1.06 to 1.40 times etcd's
  operations with 120 writers on three CPU models, and 0.96 to 1.02 times on the
  EPYC 9V45, all with TLS ([the readings](../tip-0003-f6-notes.md)).
- **Voters that share a machine** should have `worker_threads = 0` in `[runtime]`, as
  they had there. With the default, a worker a core, it was 0.94 to 1.29 times.
- **Seeing it.** Every voter logs `this voter decides by frame from ballot ...`,
  and `coordctl feature --socket "$sock" status` shows who holds it.
- **There is no way back.** Once a voter has prepared for it, no build without
  the feature opens its store. Take a backup first: restored under a new
  cluster identity, it has the features that its new genesis names.
- **Any feature is now activated only after every voter has answered its own
  prepare.** Before, a voter that had prepared an earlier feature was counted
  for a later one before it had written the marker that keeps an older build
  off its store.

## After alpha.2: a link between two voters no longer carries only one way

In alpha.2 and before, a voter could receive from another and be unable to
send to it, though both were up (task-d204).

- **When.** Two voters that connect to each other at the same moment, as after
  a restart. It is rare, and likelier on a busy machine.
- **What it does.** With all voters up, one follower's votes don't reach the
  leader. Where the two are needed for a majority, the domain has no leader
  or commits nothing.
- **Seeing it on alpha.2.** The voter repeats `cannot reach a voter on the peer
  plane: voter ... connection lost` for one that is up, and says that it `could
  not send to` it: `NotConnected`. For the first 5 s after a voter was killed
  and restarted the first message is usual, with this build too (#533). Going on
  for longer is this fault.
- **What to do on alpha.2.** Restart either of the two voters. Otherwise it
  lasts until their connection is replaced, 12 hours at most.

## After alpha.2: losing the voter furthest ahead no longer stops elections

In alpha.2 and before, a domain could stay without a leader with a
majority of its voters up (task-d179).

- **When.** The voter that had executed furthest campaigned, the others
  promised it, and it was lost before it led. Each of the others then
  waited to execute as far as it had, which only it could bring them to.
  It took two lost voters of five, or one of three where a leader
  restarted, campaigned and was lost again.
- **Seeing it on alpha.2.** The voters that are up log `BehindVoters`,
  with the same `executed` each time, and none of them leads.
- **What to do on alpha.2.** Bring the lost voter back, or restart one of
  the voters that are up. A restart clears the wait.
- **Now.** A voter ends the wait by itself when it is due to campaign a
  second time and has executed nothing in between, so the domain elects a
  leader a few seconds later than otherwise.

## After alpha.2: history is kept in files of its own

A voter kept three rows of every command it executed in its projection: the
result, the request and how it was ordered. They were the larger part of what
it wrote, though only a peer that catches up reads them. They now stay in
memory until 4,096 commands or 8 MiB have gathered, and are then written once
to a file that never changes, in `history-*` under the checkpoints directory.
The versions of keys that no compaction has gone through, which a read at an
older revision and a watch that catches up need, are kept the same way, in
files there whose names begin with `events-`. A compaction moves the versions it
keeps to the projection and removes the files before them.

- **A new store format.** 7, from 6, and 3, from 2, for a voter's own
  checkpoints. A store written by an earlier build is refused at start, as at
  the format changes before this one: a domain starts fresh, or is restored
  from a backup. The store is not harmed, and the earlier build still runs it.
  The message names the store's format, or, where the voter has made a
  checkpoint, calls it damaged and says that its format isn't one this build
  reads.
- **Take the backup first, with the old `coordd`.** This one doesn't open the
  store to take it.
- **What to expect.** Fewer bytes to the disk, the more so the longer a load
  runs, since each checkpoint copied the whole history. On nine CI runners
  with five voters each on one disk, 30 writers' p99 went from 25 ms to 15
  with the history of commands in files, and in another run of nine from 20
  to 15 with the versions of keys as well (medians). Each brought 4 to 10%
  more throughput at 30 callers. Memory is about what it was.
- **What it costs.** More files: about two for each 4,096 writes. Those of
  versions go with compaction, and the others stay as long as the history
  does.
- **The files belong to the checkpoint.** A voter whose latest checkpoint
  names a file that is missing, or damaged in a part that a start reads,
  refuses to start and says which. Damage elsewhere is found when that part is
  read, and the voter stops if it has to write it again. Copy the checkpoints
  directory whole or not at all.
- **A copy of a node needs its own `state.checkpoints`.** If that setting is
  an absolute path, a copy's configuration names the node's own files. The
  copy is then refused while the node runs, `coordd backup` on it included.
  Don't start it while the node is stopped either: it would remove the files
  that its own checkpoint doesn't name. `coordd backup` removes none.
- **Setting it.** `history_segment_positions` in `[limits]`, the commands or
  revisions a file holds at most: 4,096 by default, from 1,024 to 65,536.
  Fewer is less memory and more files. A checkpoint can name about
  100,000, which at 4,096 is some 200 million writes with nothing compacted.
  Past that none is made, and the journal grows.

## After alpha.2: the projection is made durable every 2 s

Under the default profile, `journaled-replay-v1`, a voter's projection
commits reach the disk together, on a cadence. It was 100 ms and is now 2 s
(`projection_durable_ms`, with `projection_durable_commits` at 1,024 and
`projection_durable_records` at 65,536). Each page changed in between is
written once, so a write costs the device about a third fewer bytes and two
thirds fewer writes. The larger syncs go to the device in pieces of 256 KiB,
so that journal syncs get through between them.

- **What to expect.** More throughput and a lower p99 where writes run into
  the disk's limit of writes or bytes a second, as cloud volumes have. With
  five voters sharing a disk capped at 19,700 writes a second, 30 writers
  completed 12% more, with p99 at about 21 ms from 27.
- **What it costs.** After a crash the voter replays up to 2 s of its journal
  into the projection, 65,536 records and what the projection was behind at
  most: about 40 ms for 1,800 records. No acknowledged write depends on the
  projection. Memory does not change, and the projection's file is 5 to 12%
  larger.
- **Going back.** `projection_durable_ms = 100`,
  `projection_durable_commits = 64` and `projection_durable_records = 4096`
  in `[journal]`. A configuration that names them keeps its values, and
  `journaled-strict-v1` ignores all three.

## After alpha.2: one journal sync a write at low load

A voter journals each write twice, once when it accepts it and once when it
has executed it. At low load each had a sync of its own, so the next write
waited for two, and a read after a write for one. The execution's record now
waits for the next write's and shares its sync, and a read no longer waits
for it.

- **What to expect.** On a disk whose sync takes 5 ms, one caller's writes
  took 6.3 ms at the median, from 11.3, and its reads after writes 0.5 ms,
  from 5.1. Loads that keep the journal busy already shared syncs, and
  change little.
- **When.** Once the domain has activated `release-at-execution`. Until then
  a result waits for the execution's record, and nothing is held.
- **What a stopped voter's own store can lack.** The last 20 ms of writes it
  answered, where that was the time of one sync before. The cluster loses
  nothing by it: a voter that restarts gets them from the quorum. A backup
  taken from the stopped store does. The disaster recovery runbook now says
  what to ask the voter before you stop it.
- **Turning the hold off.** `append_hold_ms = 0` in `[journal]`. The default,
  20, is the longest a record waits when no write comes and nothing asks for
  it. A read is answered without waiting for the record either way.
- **Going back to an earlier build:** take `append_hold_ms` and the next
  entry's `zero_ahead_bytes` out of the configuration first. That build
  refuses a setting it doesn't know.

## After alpha.2: a journal sync that costs one device write

A journal file's blocks were allocated and never written until an append
reached them, and the first write to a block makes ext4 or XFS commit a
change of its own before the sync returns. The journal now writes 128 KiB of
zeroes ahead of its data, so an append overwrites blocks that are already
written.

- **What to expect.** On ext4, a small append's sync took about one device
  write, from 1.5, and a 30 KB append's one, from 2.4. With a disk whose sync
  takes 5 ms, 30 mixed callers completed 9 to 14% more, with p99 at about 15
  ms from 18. On fast disks, one caller completed about 9% more.
- **What it costs.** Up to about 1.6 times the bytes written to the journal's
  device. `write_bytes` in `/proc/<pid>/io` can grow by much more than that:
  the kernel counts a whole large page each time an append touches one. The
  device's own counters show what is written.
- **Turning it off.** `zero_ahead_bytes = 0` in `[journal]`, for a file
  system that never overwrites in place, such as btrfs or ZFS.

## After alpha.2: more writes share a journal sync under load

One journal sync carries up to 256 records or 1 MiB, from 64 and 256 KiB.
A leader journals about three records a write, so 64 held about 21 writes.

- **What to expect.** With a disk whose sync takes 5 ms, writes only at 120
  callers completed 5 to 14% more. Other loads, and faster disks, change
  little: their syncs were not full.
- **No setting brings the old bounds back.** Nor is there one for how many
  commits may wait for the projection, for the pieces that its syncs are
  written in, or for the pace at which a checkpoint is written.

## After alpha.2: larger projection commits

A projection commit now waits for 128 records or 20 ms, or less when
something that reads the projection asks. It was 32 and 5.

- **What to expect.** Less CPU a write under load: 10% less with writes only
  at 120 callers. Latency and memory stay as they were.
- **What can be up to 20 ms behind** the journal, from 5: a catch-up page
  served, a retained result read by a retry, a watch's replay. Reads and open
  watches ask for what they need, as before.
- **The old hold:** `projection_commit_records = 32` and
  `projection_commit_ms = 5` in `[journal]`.

## After alpha.2: a connection attempt no longer goes unanswered now and then

With a few hundred connections open, one attempt in several thousand got no
answer and failed after 5 s with `Rejected(Timeout)`. The voter had asked the
caller to come back under a connection ID that another connection already
held, because only 24 bits of an ID were random. All 64 are now. Nothing to
configure, and voters of either version work with callers of the other.

## After alpha.2: a voter can run its network on the domain's thread

`worker_threads = 0` in `[runtime]` was refused. It now runs the network and
the timers on the main thread, between the domain loop's passes.

- **When.** A voter that has about one core to itself: many voters on one
  machine, or a small instance. A frame then wakes no other thread.
- **When not.** A voter with several idle cores. One core is then all that its
  loop and its network can use. The journal and the projection have threads
  of their own either way.
- **When it stops,** its last answers may not go out. Their callers see an
  unknown outcome, as after a lost connection, and ask again.
- **Going back to an earlier build:** take the setting out first. That build
  refuses the configuration.
- **The default is unchanged:** a worker a core, or `TOKIO_WORKER_THREADS`.

## After alpha.2: a few lost packets no longer slow a domain

A link between nodes keeps a congestion window of at least 64 KiB when
packets are lost (task-d203). With round trips of 40 ms, 1% loss and
ballots decided by frame, 99 of 100 puts took up to 390 ms, and now take
130.

- **When to raise it.** Where packets are lost and a link has more than
  64 KiB to send in a round trip: 470 KB/s at 140 ms. Set
  `COORDD_WINDOW_FLOOR=<bytes>` on every node, 262144 for that link. The
  most is 4194304.
- **When to lower it.** Where a node's uplink carries less than 10 Mbit/s for
  each link that shares it. Every connection has a floor of its own, and a
  leader of five voters sends to four, so that begins at 40 Mbit/s there.
  Floors that come to more than the path and its queue hold make it drop
  packets. 0 is no floor, as in alpha.2.

## After alpha.2: a voter that cannot catch up is marked for replacement

When a voter's catch-up reserve runs its 10 minutes and the voter is
still behind, the leader marks it for replacement (task-d173, #390).

- **Seeing it.** The leader logs `replace: voter ...` once a minute for
  each marked voter, with how far behind it is; the metrics line's cost
  counts them (`replace_marked`); and
  `coordctl catch-up --socket <state_directory>/admin.sock status`, asked
  of the leader, prints the reserve's rate, the voters lagging and the
  voters marked, each with its lag.
- **What to do.** Restart that voter on faster hardware or a better link,
  keeping its store and its identity. Do not wipe its store: a voter
  whose store is lost cannot come back as itself. Replacing a voter with
  a new one is not in this release.
- **When it goes.** The mark goes once the voter catches up. It lives at
  the leader only: after a change of leader, the new leader marks the
  voter again once its own reserve runs out.

## After alpha.2: the domain slows while a voter catches up

A leader now slows the domain while a voter that reaches it lags, so the
voter can close its gap (task-d172, #390). Before, a voter that fell
behind a domain admitting faster than it executes stayed behind for as
long as the load lasted, and the domain ran one fault short.

- **When.** A voter more than a command table (1,000 commands) behind the
  leader for 30 s. The leader admits new commands at 80% of the rate that
  voter catches up at, never below a quarter of the domain's rate
  (`limits.max_domain_admitted_per_second`, or with none set, what it
  admitted while the voter fell behind). Callers see more retries.
- **For how long.** Until the voter is back within a table, at most 10
  minutes. A voter still behind then gets no reserve again until it
  catches up, and the leader logs that the domain runs one fault short:
  replace that voter's host or disk.
- **Reading it.** The leader logs `catch-up reserve:` lines as one
  starts, closes or runs out. The metrics line's cost carries
  `reserve_per_second`, `reserves_started`, `reserves_expired` and
  `reserve_limited` (submissions dropped at the reserve's rate), and the
  leader counts the progress reports it read (`progress_reports`) and
  refused (`progress_reports_refused`).
- **Turning it off.** `[limits] catch_up_reserve = false`.
- **Mixed versions.** Voters report their progress to the leader on a
  capability that both ends must know (`0x0021`). Under a leader of an
  older build, nothing is reported and nothing slows; an older voter
  reports nothing to a newer leader, which never slows for it.

## After alpha.2: an operator can revoke a session

task-d157. Nothing in a running domain could end a session before its
credential expired. Now `coordctl` can, through a voter's admin socket
(`<state_directory>/admin.sock`):

- `coordctl session --socket "$sock" list` prints the sessions that aren't
  revoked: each one's identity, its principal, and when its credential
  expires, in Unix seconds.
- `coordctl session --socket "$sock" revoke <session>` ends one, for good.
  It has to be the leader's socket; a follower refuses and names the leader.
  It exits 0 once the domain refuses every later command of the session. If
  it says `not confirmed`, ask again: a session is only ever revoked once.

What the session still gets: a voter that hasn't applied the revocation yet
may answer its reads and live watches for up to
`max_policy_staleness_millis` (5 s by default). Its writes stop at once.
Revoking a session doesn't stop its principal from getting a new one from
the issuer, so remove it there first.

- **Upgrading.** The leader refuses to revoke until the feature
  `session-retirement` is active. A domain that `coord-harness` provisions
  from this build on starts with it. For another, once every voter runs
  this build: `coordctl feature --socket "$sock" activate
  session-retirement`. After that no voter can go back to an older build.

## After alpha.2: a session still being created refuses no credential

task-d161. Creating a session takes one command of the domain. A second
connection that presented the same credential meanwhile, such as a retry
after a timeout, was closed with "bind refused". A client drops its
credential on that, so while a domain had no quorum, clients threw away
good ones and went back to the issuer. A voter now says "bind unavailable",
as a stale one does: the client keeps its credential and binds again.
"bind refused" is left for a credential that won't do here.

- **Upgrading.** Nothing to do. Clients already know both reasons.

## After alpha.2: a watch that is far behind catches up

task-d155. A watch that started more than 4,096 matching events behind the
present (`[limits] max_live_subscriptions`, which also bounds each watch's
queue) was closed as source-lost with no revision to resume from, on every
voter alike. A watcher that far behind could only list again.

Such a watch now delivers what fits and closes as a slow consumer, naming
the last revision it delivered. The client resumes after that revision, as
it does after any slow-consumer close, and catches up in steps.

A watch whose client stops its stream is now forgotten at once. With
nothing to write to it, a voter used to keep it, and its stream, until the
connection closed. A client that gave up on many quiet watches could then
open no more streams on that connection.

- **Upgrading.** Nothing to do. The wire doesn't change.

## After alpha.2: one admission rate for the whole domain

`limits.max_domain_admitted_per_second` bounds the new commands a domain
admits a second, however many frontends serve it (task-d170, #390).
`limits.max_admitted_per_second` still bounds each frontend alone, so
three frontends at its default of 1,000 admit up to 3,000 a second; the
new rate is kept once, by the leader.

- **Not set by default.** Nothing changes until a node names it. Name the
  same rate on every voter: the one that leads keeps it.
- **Past the rate.** The leader drops a submission of a new command, as
  it does one its full table has no room for, and the caller's client
  retries it after its deadline. A retry of a command already proposed,
  or decided, goes through and takes nothing. Each voter's bucket starts
  full when it leads, so a change of leader can let a second burst
  through.
- **What a reading shows.** The `admission` line now ends in
  `domain_per_second=` (the rate, or `none`), and the metrics line's
  cost counts `domain_rate_limited`, the submissions dropped. A parser of
  the admission line that expects exactly five fields needs the sixth.
- **Upgrading.** Nothing to do. No store or wire format changes.

## After alpha.2: a campaign gives up when a later leader is heard

Alpha limit 3 is gone (task-d160, #390). A voter that began a campaign
and hasn't bound it now gives it up as soon as the leader of a later
ballot of its epoch sends it a Sync, a proposal or its commit frontier:
that leader holds a quorum of promises, so nothing the campaign proposes
can be accepted. Before, the campaign went on waiting for missing
payloads and its own durable write, and could bind a ballot that can't
win.

- **What an operator sees.** The voter logs the refusal as
  `CampaignSuperseded` and promises the later ballot when its leader asks
  again. A campaign whose selection is already on its way to the journal
  is left to finish, and is found lost there, as before.
- **A counter on the metrics line.** The cost reading's
  `reproposed_commit_dependency_refusals` counts task-d125's `Behind`
  refusal of a re-proposed commit's dependency, since the voter started,
  including refusals a campaign then waited out. The log line for it is
  the same as task-d05's give-up. A count that keeps rising while the
  domain has no leader is task-d125's stall; one rise alone isn't. A
  reader of older lines gets 0.
- **Upgrading.** Nothing to do. No store or wire format changes.

## After alpha.2: large frames no longer wait on each other until a connection closes

task-d171. A node's receive budget and a connection's flow-control window
could wait on each other: a large frame held its share of the budget
while the rest of its bytes had no room to arrive, until the 10 s frame
deadline closed the connection. A frame now takes its share only once all
of it has arrived, and the frames of one connection take turns.

- **Client windows depend on how many are open.** Clients get their
  receive windows from 256 MiB an endpoint, by default, after what the
  other connections take of it. The first dozen or so clients have the
  whole 8 MiB, and later ones less, down to 256 KiB. A window limits how
  much one connection can have on its way at a time, so a client that
  sends large requests over a long link can be slower while many others
  are connected. Connections between nodes, and those of frontends and
  collectors, always have their whole window and what they need beyond
  it, so they can take the total above 256 MiB.
- **A new refusal.** A client that sends more at once than its window, on
  a node whose windows are used up, can have some of them refused: the
  request's stream is reset at once and the connection stays open. Such a
  request never reached the node's loop, but its client can't tell, and
  treats it as any request without an answer.
- **Upgrading.** Nothing to do. Nothing changes on the wire.

## After alpha.2: strict holds projection commits too

Under either journal profile a projection commit now waits for 32
records or 5 ms, or less when something that reads the projection asks
(task-d86, #390). Before, only replay held them.

- **Durability is unchanged.** Under strict each commit the hold lets
  out is still durable, and held records are already in the journal,
  replayed after a crash before the voter serves.
- **Why.** On the Jepsen runner it cut strict voters' CPU per operation
  by 2 to 21% and the materializer's by 26 to 42%, with the same p50 at
  low load.
- **Upgrade.** A node that names strict gets the hold on its next
  start. `projection_commit_records = 0` in `[journal]` turns it off.
- **Rust callers.** `JournaledError::HoldUnderStrict` is gone; a match
  on it drops that arm.

## After alpha.2: ask a voter for its state's digest

`coordctl state --socket <admin.sock> digest` prints the position a running
voter's state is at and the root of everything replicated there
(task-d152). Voters at one position must print one root; at different
positions the roots say nothing about each other. Use it to check that a
restarted or restored voter holds what the others hold, for instance before
moving leadership to it.

The voter goes on serving while a thread of its own reads the state. It
computes one digest at a time and gives one up after 60 s, saying so. An
older `coordd` refuses the request, and an older `coordctl` doesn't know
it. No store or wire format changes.

## v0.1.0-alpha.2

The second alpha, after v0.1.0-alpha.1 (whose code is alpha-rc1's). It
fixes three safety bugs that alpha.1 has, so move every domain to it,
those with five voters first.

- **Two safety bugs at five voters.** After several changes of leader, a
  command that had been decided fast could be decided again in another
  order, and voters could then execute two histories. The entries "a new
  leader keeps every command that may have been decided fast" (task-d148)
  and "no fast vote before a voter has its leader's whole selection"
  (task-d150) state each. Both were found while proving the protocol,
  not in a run, and the known histories need five voters.
- **One at three voters or more.** Around two changes of leader in quick
  succession, a voter's old acceptance could be read as a new leader's,
  which could let two leaders decide differently. See "a voter's records
  are written in the order it made them". No run is known in which a
  decided command was lost or reordered.
- **alpha.1's stores don't open.** The store format went from 4 to 6
  (task-d117). An alpha.2 voter started on an alpha.1 store exits with
  status 2 and "store format 4 is not this build's (6)", under either
  journal profile. Move a domain by backup and restore, below.
- **Defaults that changed.** The journal profile is `replay`, the
  projection cache is 32 MiB, and `coord-harness` provisions a domain
  with the batching features on.
- **Limits lifted.** A client that stops reading no longer stalls the
  domain, ranges past 10,000 keys are served, a restarted voter asks for
  catch-up until it is answered, a compaction deletes what is below its
  floor, and the journal deletes its retired files.

### Upgrading from alpha.1

The domain moves to a new cluster, as the
[disaster-recovery runbook](https://github.com/tuplesky/tuplesky/blob/v0.1.0-alpha.2/docs/operations/disaster-recovery.md)
says. The keys, their
revisions and history, and the kept results of retries come along.
Sessions and leases don't: clients bind again, a lease is granted again,
and a key that was attached to one stays without it. Rehearse it on a
copy first.

1. Stop every client and edge, and give the domain a few seconds to
   execute what it holds. Then stop every alpha.1 voter cleanly.
2. On each voter, with **alpha.1's** `coordd`, run
   `coordd --config <node.toml> backup --out <dir>`. alpha.2's can't read
   the store. Keep a copy of each voter's state and journal directories.
3. Compare the backups. Every voter should print the same `position=` on
   its `recovery_point` line, and `sha256sum <dir>/artifact.manifest`
   should be the same for all of them. (`root=` differs: it covers the
   time the backup was taken.) If a position is behind, start the voters
   again on alpha.1, let it catch up, and go back to step 1. If the
   positions are equal and the sums are not, the voters hold different
   histories: don't restore any of them before you know which one your
   clients saw.
4. With alpha.2's `coordd`, follow the runbook from its step 1 with one
   of the backups: `verify` it, sign the successor's genesis with the
   `restores` entry that `verify` prints, and `restore` every voter into
   new, empty state and journal directories.
5. Start the voters on alpha.2, point the clients at the new cluster, and
   don't start the old one again.

Until step 5, going back is starting alpha.1 on its own directories: a
start that alpha.2 refused leaves them usable.

The entries marked "alpha.2" below say what changed since alpha.1. Where
one says what upgrading in place does, it is about a store that a build
of `main` after alpha.1 wrote at format 6, not one of alpha.1's.

## alpha.2: a voter's records are written in the order it made them

What a follower decides as it executes a command was written only after
the projection's next commit. A record of a later change of leader could
be written before it. The older record then undid the newer one, in two
ways:

- **A promise taken back.** A follower that is behind holds a new leader's
  selection until it has executed what the selection rests on (task-d147,
  below). When it then recorded the selection, it could replace the
  record of a promise it had already given to a still newer candidate.
  Restarted, it could vote under the leader that it had promised away. It
  takes a voter that is behind and two changes of leader within
  milliseconds of each other. alpha.1 doesn't have this one: task-d147
  came after it.
- **An old acceptance reported as a new leader's.** A follower with a full
  command table keeps a proposal that the leader relayed to it, and
  accepts it when an execution makes room. That record could follow the
  selection of a new leader that left the command out, and the next change
  of leader read it as accepted under that leader. It takes a full table,
  a relayed proposal, a change of leader within milliseconds, and then
  another one. alpha.1 has this one.

Either could, at three voters or more, let two leaders decide differently.
No run is known in which a decided command was lost or reordered. The
records now go out in the order they were made.

- **Upgrading.** Nothing more to do from alpha.1: a restored voter starts
  a new journal, with none of the old one's records. Upgrading in place
  from a build of `main` after alpha.1 changes no format, but a voter
  whose records that build wrote in the wrong order reads them as they
  are. The next promise it gives replaces a promise taken back, and the
  next selection it installs replaces an old acceptance. Upgrade while
  the leader is stable.

## alpha.2: a new leader keeps every command that may have been decided fast

task-d148. When a new leader chooses what to carry over, it drops a
command that can't have been decided fast. One of the checks read a
voter's old record of an earlier command, which could name an order that
no leader gave, and dropped a command that had been decided. The new
leader then proposed it again in another order. The check is gone.

- **When it could happen.** Five voters, a change of leader, and clients
  that send again commands the change had left out, then the loss of the
  new leader.
- **Upgrading.** Nothing more to do. The case is closed only once every
  voter runs this build, since any voter may become the leader.

## alpha.2: no fast vote before a voter has its leader's whole selection

task-d150. A follower that has yet to install part of a new leader's Sync
no longer acknowledges commands as fast. In a rare history of several
changes of leader in a row, at five voters, such an acknowledgement could
decide a command that the next change of leader then ordered otherwise.

- **Upgrading.** Nothing more to do. The history needs one voter of an
  earlier build, so the case is closed only once every voter runs this one.
- **What it costs.** Shortly after a change of leader, commands take the
  slow path at a follower that waits for something the new leader
  selected. The fast path resumes once it has that.

## alpha.2: survivors lead after losing a forgotten command's executors

task-d147. A voter no longer installs a new leader's Sync that carries a
command at COMMIT after one it leaves out, while that voter hasn't
executed the one left out. It keeps the ballot it is synchronized at,
asks for catch-up at once, and installs the Sync once catch-up has
brought it there. In the shape #312 found (seed 19/3/507), where the
only voter that executed such a command is then lost for good, the
others no longer refuse every campaign: they lead, and carry the
command as it was decided.

- **Upgrading.** Nothing to do, but the stall is removed only once every
  surviving voter runs this build. A voter of an earlier build installs
  such a Sync as before, and one installed before the upgrade stays
  installed; task-d125's check still refuses what follows, so no command
  is decided twice either way.
- **Entries not known to be decided too (task-d149).** A voter of this
  build also waits where the Sync carries a command at ACCEPT after one it
  leaves out and doesn't propose again. A voter of an earlier build still
  installs such a Sync, and upgrading leaves one installed before in place.
  task-d125's check doesn't refuse what may follow there: it lets a new
  leader propose again what only an entry at ACCEPT waits on. No run is
  known in which such a command is decided twice.
- **What it costs.** A follower behind installs nothing of a new ballot
  until catch-up brings it level with what the Sync depends on. A new
  leader whose followers are all behind waits for one of them to catch
  up before it has a majority.
- **What to watch.** `Follower::syncs_held_for_execution` counts the
  Syncs held; it is in memory only. A held Sync shows as a voter behind
  that asks for catch-up.
- **Still a limit.** Other shapes of a decided command whose executors
  are all lost (alpha limit 1) stay as stated: the model and the tests
  check the survivors lead only in seed 507's shape.

## alpha.2: a restart reads only what the voter keeps

The second step of task-d116. A restarted voter used to read every
command it ever executed, with its decided record and its payload, build
them into the follower and forget nearly all of it. It now reads the
commands not executed, the last `command_table_capacity` it executed,
each key's latest commands from the recovery map, and every executed
identity. What still grows with history is the identities' read and
restore.

- **Upgrading.** Nothing to do. A boot whose kept tails are stale (the
  first boot after a decided record was deleted or rewritten into a later
  epoch, until the attach rebuilds them) reads every decided record once,
  as before.
- **What stays bounded.** The records the read hands to the follower, not
  the rows it reads to find them. The recent window is found by reading
  `decided_v1` down from the top, past the records of other epochs: where
  most of the history was rewritten into a later epoch, that read can go
  through all of `decided_v1`, as before this step.
- **What to watch.** The `boot` line adds `protocol_read_ms`,
  `protocol_read_rss_mib`, `follower_ms`, `follower_rss_mib` and
  `restore_tails` (the keys' latest commands below the recent window that
  the read handed over). The `recovered` line adds `tails=`.
- **Fixed on the way.** A restarted follower could hold a decided nothing
  as still lacking its payload when the command's record was gone and it
  was among the recent window, and ask peers for a payload that doesn't
  exist (a debug assertion caught it in a test). And a restart that
  resumed a Sync naming a command executed below the recent window held it
  as not yet installed, and asked peers for its payload for good, since
  the read now leaves that command's record out (review of this step).

## alpha.2: each key's latest commands are kept for the restart

The first step of a restart that reads only what it keeps (task-d116).
Each key's latest executed commands, the ones a restarted voter resumes
the key's path log from, are now kept in the recovery map as their
records move, and carried by the local image. The second step, above,
reads them at a restart.

- **Upgrading.** The first boot on this build rebuilds them from the
  decided records it already holds: no wipe, and no format change. It
  takes about one read of every decided record.
- **Afterwards.** A later change to a decided record that they can't
  follow (a rewrite into a later epoch, which a membership change makes,
  or a delete) makes the next boot rebuild them again.
- **Rolling back and upgrading again.** An earlier build carries them
  without keeping them. The first boot back on this build finds that the
  image or the store was written past them and rebuilds them.
- **How often.** Each of these rebuilds is kept by the next checkpoint
  the node publishes. Until then, every restart from the same checkpoint
  reads the decided records again.
- **What to watch.** The `boot` line shows `tails_rebuild_ms` and
  `tails_rebuilt` (rows) only on a boot that rebuilt them. A store whose
  decided records don't decode, or a kept tail with no record, stops the
  node as a corrupt store, as any other storage failure does.

## alpha.2: a client that stops reading no longer stalls the domain

Alpha's limit "clients are trusted" is gone (#312 finding 2). A bound
client that stopped reading its connection used to stall the domain
loop, and with it the voter's writes, votes and elections, for about
10 s for each frame it blocked.

- **Watch output is written off the domain loop.** Each live watch has
  a worker that writes its frames. The loop hands a worker one batch at
  a time and doesn't pump a watch whose worker is still writing: what
  the watch is owed waits in its hub queue, which closes it as a slow
  consumer when it overflows. A watch whose write fails ends, and the
  client resumes from the last revision it received.
- **Answers are written off the loop too.** An answer the loop decides
  on the spot, such as a refusal, a binding's acknowledgement or a
  retained result, now goes to the shared writer that writes released
  results, which polls each answer on its own.
- **One deadline per frame.** A frame's wait for room under the send
  budgets now counts against its frame deadline (10 s by default),
  together with its write and, for an answer, the client's
  acknowledgement of it. An answer still unacknowledged at the deadline
  is reset, and so is a stream whose frame fails or misses its deadline
  partway, so the client reads a failure rather than a truncated frame
  and a normal end. A frame waiting for room stops waiting at once when
  the client stops its stream or the connection closes.
- **What a slow client still costs.** Its own watches and answers wait
  up to one deadline per frame, and while they wait they hold their
  bytes of the send budgets. A client that keeps many frames waiting can
  still slow other clients' answers on the same node, up to one deadline
  each. The transport's budgets bound the bytes a node holds, not each
  client's share of them.

## alpha.2: a compaction deletes the versions below its floor

A `Compact` used to raise the retention floor and delete nothing, so
every key version stayed on disk and in the key index, and every boot
read them all. Each node now collects below the floor in the background
(task-d114).

- **How.** The node's domain loop plans at most one bounded batch a
  turn: up to 1,024 rows deleted and 4,096 revisions read. The batch
  rides the projection's next commit that carries records, after them, in
  the same transaction, and never makes a commit of its own. A domain
  that writes nothing collects nothing until it writes again.
- **What stays.** Each key's newest version at or below the floor, and
  everything above it. A read at or above the floor answers as before. A
  read below it is refused as compacted, as before.
- **After a crash.** A batch is kept whole or not at all, with the
  commit it rode. A lost batch is planned again from the cursors the
  projection holds. A storage failure stops the node, as before.
- **Upgrading.** A node collects below the floor its domain already
  has, a batch a turn, starting at its first boot.
- **What to watch.** The `gc` block of the metrics line. `done` is the
  floor under which the last pass found nothing left to delete, with no
  batch out: collection is complete through it (zero until a pass has
  found that since the boot). `batches` and `rows_deleted` count batches
  when they are queued, and on a quiet domain a batch waits for the next
  record, so a flat `batches` only means no further batch was queued.
  `collected`, the floor of the newest batch the key index has taken, is
  not progress either: the first batch under a new floor sets it.

## alpha.2: a voter asks for catch-up until a donor answers

Alpha limit 10 is answered (#312 finding 3, #390, task-d146).

- **A donor says when it has nothing.** A voter asked for executed
  history past its own frontier answers with its frontier and no
  command, where it used to answer nothing. Silence now only ever means
  an ask or an answer was lost.
- **The probe ends on an answer, not on silence.** A voter probes after
  it starts, whatever it holds. Before, a round of every voter with no
  page ended the probe, so a restarted voter holding nothing whose asks
  were all lost stayed behind until the next write. Now it goes on
  asking, every 10 s after the first round, until a donor answers with a
  page or with its frontier.
- **A link that comes back reopens the probe.** When both of a voter's
  links to another voter are held again after they were not, it probes
  again within a second, whatever it holds. Links that keep coming back
  never hold an ask off. Before, a voter healed from a
  partition asked again only if it held work it could not execute and
  its frontier stood still: one that crept up on the leader's re-sends a
  few commands at a time counted as keeping up, and took about 105 s to
  reach the leader in run 47479902317 (alpha-rc1's Jepsen pass, #356).
- **A level check.** A voter level with the others and holding nothing
  asks once a minute, so a voter that fell behind with nothing to show
  it finds out within a minute even if no link went down.
- **Asks that cannot go are not counted.** An ask the voter would not
  send, while it is not synchronized with an election's winner for
  instance, no longer counts as one gone unanswered.
- **The cost.** One small ask and answer after each reconnect, and one a
  minute from an idle follower. The catch-up paths line gains `level=`,
  the answers that said a donor had nothing past the ask.
- **Upgrade.** A voter on an older build takes the new answer as an
  empty page, which also ends its check of what it executed since it
  booted against a donor's, so move voters to the new build together. A
  donor on an older build still answers nothing, so a newer voter asking
  it probes every 10 s until a newer donor answers.
- **What is left.** A voter whose links never dropped, holding less
  than a page and executing the leader's re-sends a few at a time,
  still counts as keeping up until its frontier stands still for a
  second.

## alpha.2: range reads past 10,000 keys are served

A range read loads only the rows its page returns and counts the rest
without loading them (#390). Alpha refused any read of a range holding
more than 10,000 live keys as "view too large", whatever its page size,
and a count-only read the same way (alpha limit 12, found by T5's
Kubernetes certification, #394). So with more than 10,000 objects of
one type, Kubernetes could not list or re-list that type through the
edge.

- **What a read is charged.** The keys its page returns, at most the
  schema's 10,000 rows and 16 MiB. A page of 10,000 large values can
  still be refused by the bytes; a smaller page is not. The count reads
  every live key of the range a page at a time, so a count of a large
  range costs reads in proportion to its size, but no more memory than
  a page.
- **A read at an explicit revision** is charged only the keys it
  returns at that revision. Alpha charged it the keys live now as well,
  so a paged list of a changing range could fail below 10,000 keys.
- **Still loaded whole.** A range delete, and every range read in a
  transaction that deletes a range, load all of their keys, as alpha
  did: a delete earlier in a transaction can remove keys a later read's
  page would hold.
- **Upgrading in place: stop every client, then bring every voter to the
  same position.** A domain restored from alpha.1's backup needs none of
  this. A read that an older build refuses as too large, this
  build answers. The refusal is a recorded result. A voter that executes
  such a command on this build, after the others executed it on the
  older one, records a different result, and its catch-up stops on the
  difference (#400 review). Stopping every voter first is not enough on
  its own: a voter that was behind executes what it missed on the build
  it restarts on. So:
  1. Stop every client and edge, so that nothing new is submitted, and
     give the domain a few seconds to execute what it holds.
  2. Stop every voter cleanly.
  3. On each voter, run `coordd --config <node.toml> backup --out <dir>`
     and read its `recovery_point position=` line. Every voter must show
     the same position. If one is behind, start the voters again on the
     older build, let it catch up, and go back to step 2.
  4. Start every voter on the new build, then the clients.

## alpha.2: the journal deletes the files a checkpoint retired

A voter's journal directory no longer grows for as long as it runs. Each
recovery checkpoint retires the journal's prefix it represents, and the
journal now deletes the files that held only that prefix (task-d141).
In alpha-rc1 nothing deleted them.

- **How large it stays.** The engine purges once its append files
  pass 1 GiB, deleting the oldest down to the first one a record still
  needs, so the directory holds about 1 GiB plus what was journaled
  since the last checkpoint. It is the engine's threshold, not a
  setting.
- **The cost.** A purge runs on the journal's writer after a
  retirement, so the group after it waits for it. It copies the few
  records still live in the oldest files, syncing each write, deletes
  the files and syncs the directory. Its time is in the checkpoint's
  `retire` phase.
- **After a crash.** A purge whose directory sync didn't happen can
  leave some deleted files in place. The journal reads the same records
  over them, and its next open or purge deletes them again.
- **Upgrading.** A journal that an earlier build grew is purged at the
  first checkpoint after the upgrade, down to the size above.

## alpha.2: queued frames count against the transport's budgets

A node's transport now bounds the frames it holds in its queues by
bytes, not only by count (#312 finding 5).

- **Sending.** A frame queued for another node takes its length from a
  queued budget, 64 MiB per destination and 512 MiB per node, and keeps
  it until it is sent. A destination whose queue is at its bytes is
  refused as a full queue, and the node handles that as it already
  handled a queue at its depth. The control lane keeps its
  2 MiB reserve. Before, a destination that stopped reading could hold
  its queue's depth in frames whatever their size: about 1 GiB of 4 MiB
  frames on the control lane.
- **Receiving.** A request or a peer's frame read off the network keeps
  its share of the 64 MiB receive budget until the node's loop takes it,
  not only while it is read. Before, the frames waiting for the loop,
  up to 1,024 a lane, were counted by number alone. A frame delivered on
  a connection this node dialed is still counted by number, since its
  caller may be waiting for an answer on that connection.
- **A write cut short.** A frame whose write misses its deadline now
  resets its stream. Before, the stream ended normally inside the frame,
  and the receiving node closed the whole connection for the truncated
  frame.
- **What is left.** A watch frame's budget is still given back once
  QUIC has taken it, so the bytes QUIC holds unacknowledged are bounded
  by each connection's send window (16 MiB on the watch and bulk lanes)
  times the open connections. A frame sent to several voters is still
  copied once for each of them, and each copy is counted. The receive
  budget and a connection's flow-control window can wait on each other:
  a frame takes its share from its header on, and with the budget full,
  a connection's window can fill with the bytes of frames still waiting
  for a share, so a frame holding one cannot get the rest of its bytes.
  The frame deadline (10 s) then ends the wait and closes that
  connection. The wait can come whenever frames waiting for receive
  credit fill a connection's window. The 64 MiB budget is shared by
  every connection's readers and includes the control lane's 2 MiB
  reserve, so the credit left for one connection can be far less, and
  no total of frames under way is safe. (Fixed after alpha.2, by
  task-d171.)

## alpha.2: a caller proves its address before it takes a place

Alpha's limit on a flood of connections without a client certificate
is answered (the owner's ruling, 2026-12-13, #390).

- **QUIC Retry.** Every endpoint, on both planes, answers a connection
  attempt whose address is not yet validated with a QUIC Retry, which
  holds no state. Only an attempt that comes back with the Retry's token
  takes a connection place, gets a TLS handshake and, without a client
  certificate, one of the 64 places before binding. A party that sends
  from addresses it does not hold gets no further than the Retry. Before
  this, such attempts could hold connection places for the 5 s
  handshake timeout, certificate holders' included.
- **A limit per address.** One address holds at most 8 of the 64 places
  before binding: an IPv4 address as itself, an IPv6 address by its
  /64. A ninth from it is refused as soon as its handshake shows no
  certificate, the way one past the 64 is. Clients with a certificate
  don't take these places, so the limit doesn't touch them.
- **The cost.** Every new connection takes one more round trip. A
  connection already open is unchanged.
- **What is left.** A party with eight addresses (eight /64s on IPv6),
  each answering what is sent to it, can still hold every place before
  binding while it keeps them. An attempt that answers the Retry and
  then stalls its handshake holds a connection place for the handshake
  timeout; there is no limit per address there, because voters and
  load generators dial many connections at once from one address.
- **Counts.** The transport counts the Retries it sends and the
  connections it refuses for their address (`PeerTraffic::retries`,
  `PeerTraffic::refused_per_address`).

## alpha.2: the projection cache defaults to 32 MiB

A voter whose config sets no `[state] cache_bytes` now gives the
projection's page cache 32 MiB rather than 64 MiB.

- **Why.** On the Jepsen runner's pairs (five voters, `replay`, 30 and
  120 clients) a voter kept about 50 MiB less resident at 32 MiB, and
  the servers' CPU per operation stayed within the pairs' spread
  (task-d127).
- **Keeping 64 MiB.** Set `[state] cache_bytes = 67108864`. A restart
  is all a change needs.
- **`coord-harness`** writes the cache into every voter's config when
  given `--state-cache-bytes` (or `COORD_HARNESS_STATE_CACHE_BYTES`);
  without it the daemon's default stands.

## alpha.2: the replay profile is the default

A voter whose config names no journal profile now runs
`journaled-replay-v1`. Alpha's default was `journaled-strict-v1`.

- **What differs.** Under replay a projection commit is visible at once
  and made durable on a cadence (commits, records and time), before
  every checkpoint publication and at a clean stop, rather than at every
  commit. The journal stays the only thing an answer waits on, under
  either profile. After a crash the voter replays its journal above the
  projection's durable stamp before it serves.
- **Why.** The projection's sync leaves every write's path. At 1 and 5
  clients on the Jepsen runner strict completes 9 to 12% fewer
  operations (#364); at 120 clients, with strict's checkpoint interval at
  65,536 records, the two are within a few percent.
- **A lost projection.** Under replay a voter whose projection is empty,
  behind its local baseline or unreadable reinstalls the baseline and
  replays, as the durability entry below says. One whose projection
  names a record its journal doesn't hold refuses to start, under either
  profile.
- **Keeping strict.** Name it: `[journal] profile =
  "journaled-strict-v1"`. Switching either way needs nothing beyond a
  restart; no answer is lost across one.
- **`coord-harness`** writes the profile into every voter's config
  (`--journal-profile`, default `replay`) and records it in `harness.json`.
  A domain provisioned before this change has no profile in its configs,
  so it runs replay from its next start unless strict is named.

## alpha.2: the batching features on from genesis

A domain `coord-harness` provisions now starts with `early-proposal`,
`answer-on-release` and `batched-round` active, beside
`release-at-execution` and `decided-nothing`. In alpha-rc1 an operator
had to activate the first three through `coordctl feature`.

- **Why.** Without them a domain spends about 1.6 times the servers'
  CPU an operation at 30 and 120 clients, and completes about two
  thirds as many operations (the PR that made this change has the runs).
- **A domain provisioned before this change** keeps what its genesis
  named. Activate the three live, in this order, while every voter is
  up, through the leader's admin socket (`$sock`; a follower refuses and
  names the leader): `coordctl feature --socket "$sock" activate
  early-proposal`, then `answer-on-release`, then `batched-round`. Before
  each next one, wait until `coordctl feature --socket "$sock" status`
  shows every voter holding the last: `batched-round` is refused until
  every voter holds `answer-on-release`, and an activation asked while
  another is in progress is refused as busy.
  `scripts/bench/activate.sh` does these steps for a harness domain.
- **Mixed builds.** A voter whose build doesn't support a feature its
  domain's genesis names refuses to start, as for any genesis feature.
- **The features-off control** (`coord-harness provision
  --featureless-genesis`) still names none.

## Alpha: known limits, in brief

These are the limits alpha.2 ships with. Items 10 to 12 are kept for
their numbers: alpha.1 had those limits, and alpha.2 lifts or narrows
them. Each has its own entry below.

1. **A decided command whose committed holders are all lost for good.**
   The domain can't elect a leader until a voter holding that command
   committed or executed comes back. On this path no command is
   decided twice. Once such a voter is back, restart any voter that
   gave its campaign up as `Behind`: it doesn't campaign again for the
   rest of its boot. See "a decided command whose executors are all
   lost". task-d147 (alpha.2) removes the stall in the shape the
   simulator found.
2. **The same command, named only by an acceptance committed nowhere.**
   If every voter that held it committed has executed and forgotten it,
   and only an acceptance at its source ballot still names it, a later
   leader can decide it a second time, in another order. No simulator
   run has reached this shape. It is stated in the same entry.
3. **A campaign doesn't stop for a later ballot before it binds.** It
   waits for missing payloads and for its own durable write, with the
   payload rule on or off, and can bind a ballot that can't win. That is
   wasted work and traffic; the later leader goes on serving. See "a
   command whose payload is lost with its holders".
4. **A voter's frontend can answer from a policy up to about 5 s
   stale.** A frontend cut off from the leader goes on answering from its
   own policy until the allowance (`max_policy_staleness_millis`, 5 s by
   default, the same for every voter) has passed since it last confirmed
   it, so a revocation it hasn't seen can take that long to reach it. A
   host resumed from suspend answers for what was left of one allowance.
   Past it the frontend refuses binds and holds output. A result kept
   from an earlier request (a retry or a resolve) and a watch's replay
   of history wait instead for a confirmation asked after the caller's
   request, so only binds and live output have the 5 s bound (#390,
   task-d145). See "a voter's policy is bounded in staleness".
5. **History grows without bound.** A compaction deletes old key
   versions, and the journal deletes its retired files (both alpha.2).
   Nothing else reclaims executed history: each command keeps its rows
   on disk and its identity in memory. See "history grows without
   bound".
6. **Restore every voter from the same backup.** A voter restored alone,
   or from an older copy, isn't supported, and nothing catches one
   restored from an older copy. A successor's genesis names the backup
   it restores, so `coordd init` refuses to make a voter under it
   (task-d144). See "restore every voter".
7. **After a payload is lost with every voter that held it, the domain
   can stay without a leader.** Where a selection's order check couldn't
   read the order, the rule that decides such a command as nothing stays
   off, and if every selection meets that case, no voter leads until the
   lost storage, or every voter, is restored. See "a command whose
   payload is lost with its holders".
8. **Durability.** Acknowledged writes survive process crashes and modeled power loss (fsync semantics, tested with fault-injecting storage under the journal and the projection, #210–#212). Not validated with real power cuts, lying storage devices or on-disk bit rot. Damage found in the journal at recovery is refused rather than repaired, and the node recovers from its peers. The projection is derived from the journal: a last projection commit that fails its checksums is rolled back, reported and replayed from the journal; an unreadable projection is rebuilt from the node's own baseline and journal under `replay` (the default), and refused under `strict` (alpha.1's default). No background scrubbing.
   See [Alpha: durability](#alpha-durability).
9. **No rolling upgrade from a build before #320.** Stop every voter,
   then start them all on the new build. See "a voter's policy is
   bounded in staleness".
10. **Lifted in alpha.2: a restarted voter that holds no work, and whose catch-up asks all
    go unanswered, waits for traffic.** After it starts it asks the
    leader twice, then each other voter in turn, a second apart. If that
    whole round brings no page, no donor has said it holds more, and the
    voter holds no work it can't execute, it stops asking until it does,
    which the next command gives it. In a domain with no writes it stays
    behind until one comes. A voter that holds such work keeps asking.
    See "a restarted voter's catch-up". alpha.2 asks until a donor
    answers, and asks again when a link comes back; see "a voter asks
    for catch-up until a donor answers".
11. **Narrowed in alpha.2: a flood of connections without a client certificate can turn
    other certificate-less clients away.** Such connections share 64
    places before they bind. A place is held for at most 5 s while the
    connection sends `Hello` and its `Bind`; once the gate passes the
    bind, it is held until the runtime answers it, which can take longer
    while a session is established. A party that keeps opening them can
    hold every place, and other clients without a certificate are
    refused while it does. Clients with a certificate,
    and the voters' own traffic, are not affected. See "connections
    without a client certificate". alpha.2 makes a caller prove its
    address first and limits the places one address holds; see
    "a caller proves its address before it takes a place".
12. **Lifted in alpha.2: a range read over more than 10,000 live keys fails.** It is
    refused as "view too large", whatever its page size, and a
    count-only read is refused the same way: the read loads every live
    key in the range into one view, held to the schema's budget of
    10,000 rows and 16 MiB. So with more than 10,000 objects of one
    type, Kubernetes cannot list or re-list that type through this edge
    (found by T5's certification, #394). A read at an explicit revision
    is also charged the keys live now, so a paged list of a changing
    range can fail below 10,000 keys. alpha.2 loads only the page
    and counts the rest; see "range reads past 10,000 keys are served".
13. **A large frame toward the end that accepted its connection moves
    256 KiB a stream per round trip.** QUIC fixes how much a peer may
    send on each stream before the receiver grants more, and the
    accepting end announces it in the handshake, before it knows which
    lane the connection is for. So every accepted connection keeps the
    smallest lane's 256 KiB, where its lane would allow 3 MiB (unary)
    or 8 MiB (watch, bulk). The receiver grants more as it reads, so
    nothing stalls, but over a WAN a 4 MiB frame takes about 16 round
    trips. It applies to requests and collector submissions to a
    frontend, and between voters, to frames from the voter that dialed
    the connection to the one that accepted it. Either voter may dial:
    when both do at once the lower replica's connection is kept, and
    after a restart the higher one's dial can be the only connection,
    so the slow direction can change. The dialing end and the other
    limits (stream counts, the connection's window, the send window)
    take the lane's. quinn 0.11 can't raise this window on
    a live connection; the owner's ruling (2026-12-14, #390) is to state
    it here and propose that change upstream (#312 finding 4).

Alpha is not at performance parity with etcd. The owner ruled that the
gap does not block alpha.

Not in alpha: the multi-domain design (#102).

## Alpha: history grows without bound (#312 finding 7)

Since alpha.2 a compaction deletes the key versions below its floor, and
the journal deletes its retired files. Nothing in `coordd` reclaims the
rest of executed history, so each limit below is reached as a refusal, a failed
start or a stop, not as wrong data. A boot that runs out of memory
fails the same way at each restart, since boot reads the whole history,
and a full disk stops the voter.

- **Disk.** Each command keeps one `execution_v1`, one `payload_v1` and
  one `decided_v1` row, plus one event row for each key it changes.
  A compaction deletes event rows below its floor; without one they
  all stay. The floor (task-d27) is off by default (`[floor] enabled = false`),
  and with it on, nothing below it is deleted yet.
- **Memory.** For each command, an entry in the intake index's executed
  part (19 to 39 B, by the map's fill) and its 32-byte identity in the
  command table's executed history. For each key, about 210 B, and 17 to
  21 B for each further version.
- **Boot.** alpha.2 reads only what the voter keeps, and the identity of
  every executed command: at 88,762 commands, a voter's step of the boot
  went from 1.1 s to about 70 ms, and its peak memory from 430 to
  140 MiB. The readings that follow are alpha.1's, which read the whole
  history: about 26 µs a command (7.9 s at 297,637 commands). Its memory peaks at about 5 KiB a key
  version (0.87 to 1.09 GiB at about 200,000 key versions on the CI
  runner); a local run at 132,500 commands peaked at about 4.7 KiB a
  command. After a stop by signal or a crash, opening the projection
  reads every page of its committed trees, with or without redb's
  integrity check: at 298,282 commands, about 0.4 s from memory and
  about 3 s from a cold disk (#212). After a stop for an expired
  credential, which returns through `main` and may close the projection,
  the open without the check can skip that read; the check still makes it.
- **The floor.** With it on, a voter refuses to start once its common
  state passes 32 MiB, and says to set `[floor] enabled = false`.

Watch each voter's disk, and its memory at boot. task-d114 (compaction)
and task-d116 (the restart's reads) are in alpha.2. task-d27, which trims
each command's rows, is the plan's entry that closes the rest.

## Alpha: restore every voter from the same backup

A domain is restored as a new cluster, every voter from the same backup,
with the same fencing attestation, as the disaster-recovery runbook
says. Alpha doesn't support any other way back:

- **A successor's genesis names the backup it restores** (task-d144):
  the abandoned cluster and the backup's root, at protocol version 3.
  Under it `coordd init` creates no store, and `coordd restore` refuses
  any other backup, or a genesis that names none. A build from before
  the marker refuses such a manifest. The cases below need a second
  manifest signed for the successor without the marker, which the
  runbook says not to sign.
- **A voter `init`ed beside restored voters** starts below the backup's
  boundary, and no peer can bring it past. Beside a restored majority it
  can't lead: asked to campaign, it is refused as behind, and a restored
  voter refuses the genesis ballot, which an `init`ed genesis leader
  would otherwise lead with no election. It doesn't show from outside
  the cluster; the runbook's step 5 says what shows on that voter. Two
  `init`ed voters beside a restored genesis leader serve nothing.
  The CLI tests `an_inited_voter_cannot_win_a_restored_successors_election`,
  `an_inited_genesis_leader_cannot_lead_restored_voters` and
  `an_inited_majority_beside_a_restored_genesis_leader_cannot_serve`
  check all three.
- **A majority `init`ed with the genesis's first voter among them** is
  a new, empty cluster, and nothing tells it apart from one. Its first
  voter leads the genesis ballot, the other `init`ed voter follows, and
  the domain serves a state without the restored keys, with revisions
  from 1. The restored voter refuses it and stays apart. Check the
  restore's output on every voter before starting any of them.
- **A voter restored alone from an older copy of its own store** carries
  that store's identity, and no check finds it.
- **A wiped voter** is caught only by a voter that recorded its store
  identity before the wipe (see "a command whose payload is lost with
  its holders").

If one voter's storage is lost, replace the voter. Bringing it back as a
learner under a new generation isn't built.

## Alpha: durability

Acknowledged writes survive process crashes and modeled power loss (fsync semantics, tested with fault-injecting storage under the journal and the projection, #210–#212). Not validated with real power cuts, lying storage devices or on-disk bit rot. Damage found in the journal at recovery is refused rather than repaired, and the node recovers from its peers. The projection is derived from the journal: a last projection commit that fails its checksums is rolled back, reported and replayed from the journal; an unreadable projection is rebuilt from the node's own baseline and journal under `replay` (the default), and refused under `strict` (alpha.1's default). No background scrubbing.

What a damaged voter does, case by case (design
[Section 5.4](../design/tuplesky-design.md#s5-4) and its failure table):

- **Its journal fails to open.** The voter exits with status 2 at
  start, before it contacts any peer. Nothing on its disk records the
  failure: the next start opens the journal again and stops the same
  way. Waiting doesn't bring it back: an operator acts. It doesn't
  restart as an empty voter. An operator replaces the voter. Bringing
  it back as a learner under a new generation, through membership, is
  the design's way (Section 5.4's failure table), and isn't built yet.
- **Its projection is lost or unreadable, and its journal is sound.**
  Lost means the selected generation's database file is missing, empty
  or unreadable. A store whose generation selector (`CURRENT`) or
  selected generation directory is missing reads as not initialized,
  under either profile, and the voter refuses to start.
  Under `journaled-strict-v1`, alpha.1's default, the voter refuses to
  start. Under `journaled-replay-v1`, alpha.2's, it discards the
  projection, installs its local baseline and replays its own journal
  onto it, then serves. That needs a local checkpoint the voter
  published, readable in its checkpoint directory. Without one, or with
  one it can't read, the voter refuses to start and leaves the
  projection file where it is, and an operator acts, as for a journal
  that fails to open.

Either way, the domain goes on serving while the voters still up are a
majority that can elect or keep a leader. A majority can be up and still
not elect one: after a command's payload is lost with every voter that
held it, an election can give up on that command or wait for it, as the
next entry says.

## Alpha: a command whose payload is lost with its holders (task-d121)

When every voter that held a command's payload is lost for good, a
domain without the rule can stop electing a leader: a campaign whose
selection must carry the command gives up on it, or waits for a voter
that never answers. An election still succeeds where the surviving
selection has nothing to carry for that command. With the rule, the
voters left usually decide such a command as nothing and lead, but not
always:

- **The rule stays off where the order check can't read the order.**
  Where a selection's order check dropped a possible fast decision
  behind a dependency no report holds, the rule stays off for that
  selection. Such a decision may have been made fast, under dependencies
  the check couldn't read. A surviving majority then still gives up or
  waits, as without the rule.
- **The domain can stay without a leader after the loss.** If every
  selection after the loss meets that case, no voter leads again until
  the lost storage, or every voter, is restored. The simulator finds
  such runs (seeds 363 and 582, after the only holder is destroyed).

Design [4.9](../design/tuplesky-design.md#s4-9) states the rule and this
limit.

- **Turning it on.** The rule is a feature, on in a domain where both
  `release-at-execution` and `decided-nothing` are active. Domains
  `coord-harness` provisions have it on from genesis.
  There are two ways:
  - its genesis manifest names both (its `features`);
  - a running domain activates them live while every voter is up,
    through the leader's admin socket (`<state_directory>/admin.sock`,
    here `$sock`):
    1. `coordctl feature --socket "$sock" activate release-at-execution`.
       Success can mean preparation has only started.
    2. `coordctl feature --socket "$sock" status`, until
       `release-at-execution` is in the active set.
    3. `coordctl feature --socket "$sock" activate decided-nothing`,
       which is refused until the first is active.

  Either way it needs every voter, so it can't be switched on after the
  loss. `coordctl feature --socket "$sock" status` shows a running
  domain's active set, as the leader sees it. A
  domain with neither active runs without the rule.
- **What a caller sees.** The command takes effect as nothing. Its
  submitter gets a definite refusal, `decided-nothing`, once the
  nothing is decided, never before. A retry of the command meets the
  same refusal once the nothing is committed. Before that it is held,
  and it is answered with the command's release.
- **A wiped voter is caught only where another voter recorded it.**
  Each voter writes a random store identity at `init`. A voter refuses
  a peer, or a candidate, that comes back under another identity than
  the one it recorded. A candidate whose store was wiped before any
  voter the campaign needs had recorded its identity is not caught.
  A voter restored alone from an old copy of its own store carries
  that store's identity, and no check finds it (design
  [5.4](../design/tuplesky-design.md#s5-4)). Restore every voter from
  the same backup, as the disaster-recovery runbook says.
- **The manifest stands in for every voter preparing the feature.**
  In a domain whose genesis names the feature, every voter writes the
  same activation record from the signed manifest at `init`, and no
  activation round runs. A domain whose genesis doesn't name the
  feature activates it live, as above.
- **A campaign doesn't stop for a later ballot before it binds.**
  This holds with the rule on or off. A campaign that has selected
  keeps going after it has seen a later ballot's leader, or its
  commits. It waits for the payloads its selection lacks, and for its
  own selection to be durable. The rule only bounds the payload wait,
  by task-d120's wait for the other reports. The campaign can then
  bind a ballot that can't win, and ask voters for payloads it no
  longer needs. The simulator binds such a ballot with the rule on
  (seeds 20/5/755 and 20/3/704, held by the payload wait) and with it
  off (19/5/928, held by the payload wait, and 23/5/558, held by its
  own durable write). That is wasted work and traffic, not a safety
  issue: the later leader goes on serving. Ending the wait on a later
  ballot is planned for beta.

## Alpha: a decided command whose executors are all lost (task-d125)

A command x can be decided, executed and then forgotten by the voters
that executed it, while the other voters still hold it only as
undecided. A later Sync can carry a command decided after x at
COMMIT and leave x out. A candidate whose reporters hold x only that
way refuses its own selection as `Behind`, and counts it
(`reproposed_commit_dependency_refusals`). Proposing x again would
decide it a second time, in another order, and voters could execute
it twice.

- **The domain can stay without a leader after the loss.** If every
  voter holding x committed or executed is lost for good, every
  campaign the others run is refused as `Behind` on x, with
  task-d121's rule on or off: the domain cannot lead until a voter
  holding x committed or executed returns; same family as the
  holders-gone case. The rule never decides x as nothing: it was
  decided with the command that names it.
- **A trimmed row is the same loss.** A candidate that executed x
  reads x's dependency row when a report names x. Once the trim floor
  (task-d27) has removed that row, it refuses as
  `ExecutedWithoutRow`, for good.
- **x named only by an uncommitted acceptance: not reached.** A
  selection that names x only from a command accepted at its source
  ballot, after every reporter that held x committed has forgotten it,
  would propose x again. task-d134's model of recovery found no history
  that reaches this shape, with a command naming one predecessor or
  every anchor the code's leader names (a command committed and not yet
  executed, and the one executed before it), and design 4.9 gives the
  argument for one conflict key and slow decisions: a holder that forgot
  x executed a table past it, and task-d10 keeps the candidate within a
  table of it, so the candidate executed x too. That rests on task-d10's
  window being no wider than the forgetting window. No simulator run has
  reached the shape.
- **alpha.2: the shape #312 found leads.** A voter now holds a
  Sync that carries a command at COMMIT after one it leaves out until it
  has executed that one (task-d147), so the survivors keep reporting x
  at the ballot they accepted it in, and lead without it.
  `task_d147_with_the_executor_gone_the_survivors_lead` is that run.
- **On the COMMIT link it is a stop, never a second decision.** The
  voters left execute nothing out of order. The simulator found the
  shape at protocol_sim row 19, three voters, seeds 507 and 2564, with
  the executor still up.
  `review_507_with_the_executor_gone_every_campaign_is_behind`
  (`coord-consensus`'s activation tests) is the run with it gone.
- **What an operator sees.** `coordd` logs the refusal on the voter
  that campaigned, as `this voter's machine refused: Behind { missing:
  … }`, with a count of how often it has repeated. That is the same
  line as task-d05's give-up on a dependency no report holds, so the
  log alone doesn't tell the two apart. The counter that does,
  `reproposed_commit_dependency_refusals`, is in memory only and not
  exported. Exporting it is a beta item.
- **To retry, restart the stalled voter.** A voter that gave its
  campaign up as `Behind` doesn't campaign again for the rest of its
  boot. Once a voter holding x committed or executed is back, if the
  others don't campaign again, restart the voter that gave up.

Design [4.9](../design/tuplesky-design.md#s4-9) states the check.

## Alpha: a restarted voter's catch-up (#312 finding 3)

A voter asks its peers for executed history it lacks: after it starts,
whatever it holds, and whenever it holds work it isn't executing and its
frontier stands still for a second. It asks the leader twice, then the
other voters in turn, the leader among them, a second apart.

A voter that holds unexecuted work keeps asking, round after round, for
as long as its frontier stands still. One that holds none, as a voter
restarted behind may, asks only to probe: a donor with nothing past the
voter's frontier answers nothing, so silence reads as nothing to fetch,
and once a whole round brings no page the probe ends. The exception is a
chain a donor has said it has more for: a voter holding no work asks on
every 10 s until it is served.

So if every probe of a restarted voter that holds no work is lost, for
example to a partition that heals just after the round, and no donor had
answered with more, the voter stays where it is until it next holds work
it can't execute.
Any later command does that, and it asks again. In a domain with no
writes, it stays behind, and serves nothing it hasn't executed, until
one comes. Nothing is lost: the other voters go on serving, and the
behind voter's frontend, which can't confirm that its store holds what
the domain committed, refuses binds as stale (see "a voter's policy is
bounded in staleness").

That was alpha.1. alpha.2 fixes it: a donor with nothing past the ask says
so, the probe goes on every 10 s until one answers, and a voter probes
again when a link comes back and once a minute while it holds nothing.
See "a voter asks for catch-up until a donor answers".

## Alpha: connections without a client certificate (#334)

Connections without a client certificate are bounded before they bind.
Those bounds hold what an unauthenticated party can take, not who else
gets in. Such connections share 64 places
before their first bind is answered, with small limits and one small
`Bind`. The 5 s bind deadline covers sending `Hello` and the `Bind`;
a bind the gate passes keeps its place until the runtime answers it,
which can take longer while its session is established. A party that opens
them as fast as they close can hold every place, and other clients
without a certificate are refused while it does. Clients that present
a certificate don't take these places and still connect. alpha.2
adds QUIC Retry, so a client must prove its address before it
takes a place, and a limit of 8 places per address; see "a caller
proves its address before it takes a place".

alpha.1 also assumed trusted, authenticated clients: one that stopped
reading could stall the domain loop. That is fixed in alpha.2 (see
"a client that stops reading no longer stalls the domain").

## Alpha: a voter's policy is bounded in staleness (#320)

A voter's frontend answers bindings, output and watches from its own
store's policy only while it has confirmed, within an allowance, that
its store holds everything the domain had committed. Design
[6.4](../design/tuplesky-design.md#s6-4) states the rule.

- **Setting.** `[limits] max_policy_staleness_millis`, 5,000 by
  default, 100 to 60,000. The voter asks the leader every half
  allowance.
- **What a stale node does.** It refuses every bind before it reads the
  credential. The connection closes as `Rejected` with the reason
  "bind unavailable", and the kine adapter returns gRPC `Unavailable`.
  Clients keep their credential and bind again, later or at another
  frontend. Output waits as pending and watches close as source-lost.
  A node is stale at boot until its first ask is confirmed, after a
  heal until it has caught up, and whenever it is cut off from a
  quorum for longer than the allowance.
- **Retained results and watch history wait for a cut** (#312 finding
  1, task-d145). A retry or a resolve answered from what an earlier
  request produced, and a watch that replays history, are answered by a
  voter only once its store has reached the answer to an ask sent after
  the request arrived: a revocation the domain completed before the
  request is then seen first. The voter asks at once, so a healthy
  domain adds one ask's round trip. A voter cut off from its leader
  answers them as a stale voter does once the allowance from the
  request has run: pending, or the watch closed as source-lost. Binds,
  live results and live watch output keep the allowance's bound.
- **A process with no voter** (`role = "frontend"`) is never fresh and
  refuses every bind.
- **Suspend.** The allowance runs on the monotonic clock, which does
  not advance while a host is suspended or a VM frozen. A voter resumed
  after a freeze answers for at most what was left of one allowance
  (5 s by default), then stops until a new ask is confirmed. Alpha
  accepts this; it has no clock that counts suspended time.
- **No rolling upgrade from a build without the bound.** A build before
  #320 does not know the ask's frame (`0x0108`) and closes the
  connection it arrives on. A voter with the bound under such a leader
  stays stale and refuses every bind, which fails closed. A voter
  without the bound answers from its own store as before, with no
  bound. Stop every voter, then start them all on the new build.
