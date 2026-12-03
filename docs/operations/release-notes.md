# Release notes

What an operator should know about a build before running it. The
newest entry comes first.

## Alpha: durability

Acknowledged writes survive process crashes and modeled power loss (fsync semantics, tested with a fault-injecting filesystem). Not validated with real power cuts, lying storage devices or on-disk bit rot. Damage found at recovery is refused rather than repaired, and the node recovers from its peers. No background scrubbing.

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
  Under the default journal profile, `journaled-strict-v1`, the voter
  refuses to start. Under `journaled-replay-v1`, it discards the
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
  `release-at-execution` and `decided-nothing` are active. Alpha's
  domains, as `coord-harness` provisions them, have it on from genesis.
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
  off (19/3/2427, held by its own durable write; 19/5/928 and
  23/5/558, not traced). That is wasted work and traffic, not a safety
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
- **Not covered: x named only by an uncommitted acceptance.** If
  every reporter that held x committed has executed and forgotten it,
  and the selection names x only from a command accepted at its source
  ballot and committed nowhere, x is proposed again and decided a
  second time. No simulator run has reached this shape. Design 4.9
  states it as a residual.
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

## Alpha: clients are trusted (#312 finding 2)

Alpha assumes trusted, authenticated clients. A bound client that stops
reading its connection can stall the domain loop for about 10 s for
each frame it blocks. The stall clears when the write times out, or on a
restart. Connections without a client certificate are bounded before
they bind (#334).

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
