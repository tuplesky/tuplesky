# TIP-0003, Phase F7: An Execution's Record Without Its Rows

**Status:** Accepted by the owner on 2027-01-02, as [Section 10](#10-decisions-for-the-owner) recommends. Of its [four steps](#9-steps) three are built: the functions with their proof ([task-d209](archive/tuplesky-alpha-prs-plan.md#task-d209)), the reader ([task-d210](archive/tuplesky-alpha-prs-plan.md#task-d210)), and the writer ([task-d211](archive/tuplesky-alpha-prs-plan.md#task-d211)), which is off by default.  
**Notes:** [what building it found](tip-0003-f7-notes.md)
**Issue:** [#502](https://github.com/tuplesky/tuplesky/issues/502)  
**Builds on:** [TIP-0003](tip-0003-perf2.md), and the design's [journal](design/tuplesky-design.md#s17-3), [start and replay](design/tuplesky-design.md#s17-16) and [state in the journal only](design/tuplesky-design.md#s17-17)

## 1. Summary

**Today** a voter journals each command twice: in its log's row, and again when it executes it, with every row the command wrote. For a write of a 256-byte value over an existing key, the second record is 1.3 KB and holds three values.

**The proposal.** The second record keeps only what executing the command *decided*: its revisions, its version, its response. That is about 140 bytes. A voter that starts again works out the rows from these facts and from the command, which its log has.

**No command is executed again.** [#502](https://github.com/tuplesky/tuplesky/issues/502) had sketched that, and it doesn't work for part of what a start has to read ([Section 3](#3-why-not-execute-again)). Facts need no state to execute against, and no promise that later releases execute old commands in the same way.

**What it gives.** On the one CPU model where 120 writers are level with etcd, 8.3% ± 2.0 more writes a second: from 0.99x to 1.04x of etcd with TLS up to 1.06x to 1.11x. p99 falls from 33 to 37 ms to 28 to 31 ms, and etcd's is 34 to 37 ms. Leaving the rows out altogether, which can't recover, gives 10.4% ± 2.2 ([Section 2](#2-what-was-measured)).

**What it costs:**
- a new journal record format, which one release has to read before another writes it;
- a rule that compaction waits for the local image, while there are such records past it ([Section 4](#compaction-waits-for-the-image));
- a start that does a little more for each record, and reads far fewer bytes.

**What the owner decided** is in [Section 10](#10-decisions-for-the-owner).

## 2. What was measured

**The bytes.** Bodies of records, an average over 24,000 commands at each of five voters. The load is the milestone's: 120 callers, half puts and half conditional writes, 256-byte values, on keys that exist.

| Record | Today | With facts |
|---|---|---|
| The log's row, a command's share | 0.5 KB | 0.5 KB |
| The execution | 1,312 bytes, in 7 rows | about 140 bytes |
| Values in both | 4 | 1 |

The execution's three values are the new one in the key's current row, the same in its event row, and the old one, which the event row also has. **An update from Kubernetes has a fourth:** its response repeats the new value. Objects there are often several KB.

**The gain.** Throwaway builds that write less and can't recover, against today's build and etcd with TLS, taking turns on one machine. This is the EPYC 9V45, the one CPU model where 120 writers are level with etcd and not ahead ([#541](https://github.com/tuplesky/tuplesky/pull/541)):

| Machine | Today | With facts | No rows at all | Facts over today |
|---|---|---|---|---|
| 1 | 1.03x | 1.06x | 1.11x | +3% |
| 2 | 1.04x | 1.11x | 1.15x | +7% |
| 3 | 0.99x | 1.10x | 1.11x | +11% |
| 4 | 1.01x | 1.11x | 1.10x | +12% |
| p99, all four | 33.2 to 37.4 ms | 28.3 to 30.8 ms | 26.9 to 29.4 ms | |

- **Each row is one machine** and six rounds ([run](https://github.com/vicaya/tuplesky-perf/actions/runs/53188290531)). The ratios are to etcd's writes a second there. Values are 256 bytes, on 10,000 keys.
- **Over all 24 rounds,** facts give +8.3% ± 2.0, and no rows +10.4% ± 2.2 (± the standard error). So facts take most of what there is to take.
- **The measured build wrote 56 bytes in place of the rows,** after computing a checksum of them. It didn't work out real facts, whose cost is small beside that.
- **Memory** is the same or a little lower.

On two other CPU models an earlier test with 32-byte values showed no gain from leaving the rows out ([#502](https://github.com/tuplesky/tuplesky/issues/502)). The bytes that go are mostly values, so small ones gain little.

**The rows do come back.** A throwaway build made the facts of each client command, worked its plan out again from them, and compared the plan and every row:
- **A random mix of every kind of command,** on few keys so that they collide: 9,846 of 13,139 had facts, and all came back exactly. The others had leases, deletes or large responses. The facts took 51 to 60 bytes on average for each kind of write, with the command's id and the checksum.
- **The tests that exist** for storage and the daemon: 17,704 commands had facts, and all came back exactly. One more found no row for the version that it replaced. Its test had put 65,000 keys into the store by hand, without event rows, which no store does.

The check is on the [fork](https://github.com/vicaya/tuplesky-perf/blob/3339b232e56653b56943c334661ba1ec3da2faec/crates/coord-storage/src/facts.rs). It read the replaced versions from the running store. So it shows that facts and command are enough, and says nothing yet about a start. The protocol simulators have no storage under them, so they don't test this.

## 3. Why not execute again

After a crash, a voter has three things on disk, each from another moment:

```mermaid
flowchart LR
    C["C<br/>local image<br/>(every 30 s or more)"] --> M["M<br/>projection's last<br/>durable commit<br/>(every 2 s)"] --> J["J<br/>end of the journal"]
```

It reads the journal from `C` on, in two stretches:

- **From `M` to `J`** the projection is exactly as it was before each record. A command could be executed again here.
- **From `C` to `M`** it can't. The projection is already at `M`, with every key's latest value and every lease as it was later. But these records are still needed: event rows, results kept for retries and executed history are not in the projection. They are in memory and in the image ([design 17.17](design/tuplesky-design.md#s17-17)). To execute the command at a position between the two, a voter would need the state as it was there, and nothing has that.

The ways around it are worse than the problem:
- **Put the image in place of the projection at every start.** A start would then copy the whole database, however large it is.
- **Keep old versions of all that execution reads:** leases, sessions and policies too, which have none today.

Executing again would also tie every later release to today's behaviour. If a fix changed how one command executes, a voter that restarts over the upgrade would differ from its peers. Today a record says what happened, whatever the build that reads it would do.

## 4. The design

### The record

A new kind of journal record, `ApplicationFacts`, beside `ApplicationOutcome`:

| Field | Bytes | Today |
|---|---|---|
| Context, base, position, revision, result digest | about 80 | the same |
| The command's id | 32 | in the executed row |
| Whether the result is kept under the client's retry key, and which older results it retires: from, through, and the window's width | 1 to 13 | in the retry rows |
| The response: its exact bytes, up to 256, or "Kine's answer to its update", which is the entry as written | 1 to 6 | in the retry row |
| For each write: which of the command's puts it is, the key's creation revision, its version, and the revision that it replaces | about 9 | in the current and event rows, with the key and the values |
| A checksum of the rows (64 bits) | 8 | |

It has no key and no value. Those are in the command, as the client's retry key is.

**To the journal the facts are a string of bytes,** of up to 8 KB. It knows only which command they are of. Storage writes and reads them.

**From facts to rows** goes in two steps:
1. `plan_of(facts, command, replaced versions)` gives the plan that execution had made, exactly.
2. `plan_to_batch` makes the rows from the plan. It is the code that makes them today.

So there is one new function, it is pure, and it has an inverse, `facts_of(plan, command)`, that writes the record. That makes it a small thing to prove: whatever `facts_of` accepts, `plan_of` gives back whole.

### Which commands get one

`facts_of` says no to what it can't give back, and then the record is today's, with its rows. Both kinds can follow each other in any order.

| Command | Record |
|---|---|
| Put, or a transaction's puts, without a lease | facts |
| Create and update from Kubernetes, without a TTL | facts |
| Refused, changed nothing, or decided as nothing | facts |
| Anything with a lease or a TTL, before or after the write | rows |
| Deletes, sessions, policies, compaction, and the other internal commands | rows |
| A response over 256 bytes, such as a put that asks for the old value; more than 32 writes | rows |

**No command writes a key twice:** validation refuses such a transaction before it is planned. `facts_of` says no to a plan that does it all the same, since the first of the two versions would be in no event row yet.

Two can follow later:
- **Kubernetes' writes with a TTL,** such as its Event objects. The lease is made by the command itself, so the facts suffice, but there are more rows to prove.
- **Deletes.** The keys of a range aren't in the command, so the facts would have to name the versions that they end.

**Whether a command fits a record is still asked of its rows.** A command whose rows are too large for one record is refused, and that refusal is a replicated result. Every voter has to come to it, with facts or without.

### Writing one

- **Execution is as now.** It plans, makes the rows and hands them to the projection, in memory. Only what goes to the journal is smaller.
- **Each write is matched with its put by comparing key and value.** So a record can't name the wrong one.
- **One command in 64 is checked on the spot:** the voter works the rows out from the facts and compares. If they differ, it writes rows, for this command and for every later one until it is started again. It says so once, and `facts.mismatch_at` in the metrics has the position. A mistake is then seen while the voter runs, not when it has to start. Records before it may have the same one, so the voter publishes an image at once and says when it is there (`facts.image_due`). Until then it should keep running. And it should be set to `rows` before its next start, which would write facts again.

### Starting again

```mermaid
sequenceDiagram
    participant J as Journal
    participant S as Start
    participant L as Log and payloads
    participant E as Event rows
    J->>S: next record, facts for position p
    S->>L: the command at p
    L-->>S: its keys and values
    S->>E: the version that each write replaces
    E-->>S: the old entry
    S->>S: plan_of, then plan_to_batch
    S->>S: compare the checksum
    Note over S: then as today: into memory,<br/>and into the projection past M
```

**Both stretches of a start do this.** They need:

- **The command, as far as the record asks for it.** With writes, all of it. With none, only the client's retry key, from the payload's envelope, so a request that was refused as invalid isn't decoded. A refusal kept under no retry key needs nothing, and neither does a command decided as nothing, which has no payload.
- **Where it is:** in the log's row at the position, if a frame ballot decided it, and otherwise among the payloads not yet executed. The record's command id says which is right: a voter that left a log can have another command at that place. A row holds a whole frame, so the start keeps the last row that it decoded.
- **The version that each write replaces.** It is an event row, and the facts name its revision. So the start reads the few rows of that revision and takes the one of this key. No index is needed, and the first stretch has none. An entry never changes after it is written, so the row has it exactly as it was.
- **Each record sees all those before it,** also the ones read in the same batch and not yet committed: the log's row is often only a few records back.

**A wrong checksum, or a missing input, stops the start** before the voter serves or votes, and names the position. Nothing is removed, and the journal stays as it is. The projection may have moved on through the records before it, which were right. It is handled as a damaged journal is.

**A candidate's cut of its own journal needs none of it.** An election takes the cut ([design 4.8](design/tuplesky-design.md#s4-8)) to read the protocol's rows, and no one reads keys, events or results from it. So from facts it takes only what those rows need: that this command executed at this position, with this revision and digest, which are all in the record. It looks up nothing and makes no other row, but the one with the domain's KV revision, which is less than it does today. The cut refuses a read of what it left out.

### Compaction waits for the image

Compaction deletes a version once a later one at or below its floor replaces it. Today a start doesn't need the deleted one: the later version's record has a copy. With facts it does.

**The rule: while the journal has facts past the published image, a voter compacts no further than the KV revision before the first of them.** An image counts as published once the pointer to it is durable, and not when it is taken or written.

- **It is enough.** Say a record of facts after `C` replaced version *r'* by *r*. Then *r* is above the held revision, so above the floor in use, and compaction keeps *r'* until an image has *r*. A record with rows needs no older version, so it holds nothing.
- **It changes nothing for clients.** The floor that answers them is the replicated one. Only the deleting comes later.
- **It is a local rule,** like the image itself. Voters that are at different points already export the same checkpoint.
- **What waits is bounded** by what an image waits for: 65,536 records *and* 30 s by default, whichever is later. A voter with facts and no image yet deletes nothing. In a quiet domain the time is long: almost 4 hours at 5 writes a second. If images fail, it lasts until one succeeds.
- **An operator can see why.** The metrics have the replicated floor and how far compaction got. The held revision joins them.
- **The way to do it is there.** `RetentionHolds` lowers the floor in use, and nothing in `coordd` holds one today. The compaction's driver sleeps once it has reached the replicated floor. It has to sleep at the held one too and wake when the hold moves, or it would plan again every turn for a whole image interval.
- **After a start** the replay has seen every record after `C`, in both stretches, so it knows the first with facts that changed a key. The hold is set from it before compaction first runs.

**A voter without images writes rows.** `checkpoint_after_records = 0` turns them off, and then no image would ever end the hold. So there `rows` is the default, and a configuration that asks for `facts` is refused. If a voter had facts before its images were turned off, it publishes one more image, and holds nothing after that.

**Trims don't get in the way.** They keep the payloads of executed commands, in ballots of either kind ([F5's notes](tip-0003-f5-notes.md)). If executed history is ever cut as well, that has to wait for the image as compaction does.

### What stays as it is

The wire, the protocol, what a vote rests on, results and when they are released, the projection, the image, the shared checkpoint, and what a voter keeps in memory.

## 5. Why it holds

A start that reads facts must reach the state that it would have reached from rows. That rests on four things:

| | What has to be true | Why it is | What guards it |
|---|---|---|---|
| 1 | The command is there when its record is read, if the record asks for it | A voter executes no more than it has given its journal (rule 11; intake does the same for command ballots), so the log's row comes first. Log rows and payloads are kept in the image, so a start has them at each record as the voter had them then | A missing command stops the start. The crash tests |
| 2 | The replaced version is there | Compaction's rule above. An entry never changes | The same. A proof of the rule |
| 3 | Facts give back the plan | `plan_of` undoes `facts_of` | The proof, the check of 1 in 64, the checksum |
| 4 | The plan gives the same rows in every release | The rows' encodings are those of the store's format, so they can't change without a new one. `plan_to_batch` has to keep to the same rule | The checksum. Journals written by older releases, kept as test files |

**Point 4 is what remains of "execute it the same way for ever".** It is now about one function that turns a plan into rows, and not about all that decides a plan: permissions, comparisons, leases, limits. Those can change as they can today.

**A mistake here would show at a start, and could show at every voter,** since they all run the same code. That is the main risk of this design, and the reason for the check while running, the proof, and the release that only reads. The commands are still in the log of each voter, so nothing that was decided is lost.

## 6. Versions

- **Format 3 of the journal's record.** Releases write 1 now, and read 2 ([formats](../crates/coord-types/src/formats.rs)).
- **One release reads it before another writes it,** as for every format. A voter can then go back by one release.
- **Only a record of facts has format 3.** The others stay at 1 and 2. So a journal with no such record opens in an older release, and after a return to `rows` it does again once an image is past the last of them.
- **It is each voter's own matter.** A record never leaves the voter, so voters with and without facts work together, and no feature has to be activated.
- **A switch:** `[journal] execution_records`, `rows` or `facts`. The release that reads has `rows` as its default, so there compaction waits for nothing. The next one has `facts`, except in a voter without local images ([Section 4](#compaction-waits-for-the-image)). Going back to `rows` works at any time: old records stay readable.

## 7. What it costs at a start

From `C` to `J` can be 30 s of load or more: some 250,000 writes on one of the machines above.

- **Less to read:** about 0.8 KB a command in place of 2 KB.
- **More to do:** look up the command, read one older event row for each write, and make the rows.

Measured, a start from facts takes 0.96 to 1.18 times as long as one from rows on the milestone's load ([notes](tip-0003-f7-notes.md#the-gates-readings)). It has to hold on to the versions that it makes for that, and over many more keys than it can hold it takes longer. The boot line has the time (`recovery_replay_ms`). If a start takes too long, images can be taken more often.

## 8. Evidence

**Proved in Verus:**
- `plan_of(facts_of(plan)) = plan`, for every plan that `facts_of` accepts;
- compaction at or below the held revision deletes no version that facts after the image replace.

**Broken on purpose.** Each of these must fail a proof or a test in CI:
- compaction past the held revision;
- a write matched with the wrong put, or the wrong replaced version;
- facts for a command with a lease;
- the command taken by position alone, without comparing its id;
- the hold moved when an image is taken, before its pointer is durable;
- a checksum that is not compared.

**Tests:**
- **Every command in debug builds,** so in the tests of storage and the daemon, is worked out from its facts and compared with its rows. So is a random mix of all kinds of command, as above.
- **Two starts, one result:** the same run journaled once with rows and once with facts. Projection, memory and key index must be equal after each start.
- **A crash at every operation** of journal, projection, image and compaction together, under `replay` and `strict`, with both kinds of record in one journal.
- **Jepsen and LazyFS** with kills, compaction running and images taken often, so that each start crosses both stretches.
- **Compaction with rows only, with images off, and with images turned off after facts were written:** the first two delete what they do today, and the third does after one image.
- **A journal of this format as a test file,** read by every later build.

**The gate, before the default changes.** In alternating runs against the same build with `rows`:

| What | Limit |
|---|---|
| Writes a second at 120 callers, EPYC 9V45, the milestone's load | at least 4% more, over at least 24 rounds: half of what the build above gave |
| p50 and p99 at 1, 5 and 30 callers | no worse than the runs' own spread |
| The milestone's reading on that CPU | at least 1.0x etcd in all three pairs |
| A start after a kill at 120 writers | at most 1.25 times as long |
| Memory of a voter | no more |

## 9. Steps

Each is a pull request of its own.

1. **The functions and their proof.** Nothing calls them.
2. **The reader:** the format, the start, and compaction's rule. Nothing writes it but tests.
3. **The writer,** off by default, with the fault runs and the gate's readings.
4. **On by default,** one release after the reader.

**What was not taken:**

| Instead | Why not |
|---|---|
| Execute the command again | [Section 3](#3-why-not-execute-again) |
| Write each value once in the record | No gain seen: +1.5% ± 2.1. Keys, ids and the other rows stay |
| Leave only the values out, new and old | +5.5% ± 2.9. It needs the same lookups and the same rule for compaction as facts, for less |
| Take the old value out of event rows | Worth doing for memory and for the history's files. But it changes the shared checkpoint and what a watch reads, and saves the journal one value of three |
| One record for a group of executions | Built once ([#288](https://github.com/tuplesky/tuplesky/pull/288)) and parked: a few µs a command, inside a pair's noise ([batching rule 10.7](design/tuplesky-batching-rule.md)). It can be added to facts later |

## 10. Decisions for the owner

The owner took all four as recommended, and the fourth is to build it (2027-01-02).

1. **Facts, and not executing again.** *Recommended.* It gives nearly the same gain, and a restarted voter never depends on how a later release executes.
2. **Writes without leases first.** Everything else keeps its rows. *Recommended.* These are the commands that the milestone and Kubernetes' updates consist of.
3. **On by default one release after the reader,** if the gate holds. *Recommended.*
4. **Whether to build it at all.** The milestone is met without it, on three CPU models. It is for being ahead on the fourth, for larger values, and for disks that have to take fewer bytes.
