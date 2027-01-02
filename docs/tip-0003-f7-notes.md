# TIP-0003 notes: phase F7

An execution's journal record without its rows
([design](tip-0003-f7-design.md)). Three of its four steps are built:
[the functions](archive/tuplesky-alpha-prs-plan.md#task-d209),
[the reader](archive/tuplesky-alpha-prs-plan.md#task-d210) and
[the writer](archive/tuplesky-alpha-prs-plan.md#task-d211), which is off by default.

## What the reader showed

**No key index is needed.** The design had a start keep the key index from the image on, to find
the versions that a write replaced. But facts name the revision of each, and the event rows are in
the order of revisions. So a start reads that revision's rows and takes the one of its key. They are one
transaction's writes, so they are few.

**What an image has is not enough.** One could think that a version in the image can be deleted,
since a start has the image. It starts with the image's state in memory and its own projection on
disk, though, and the event log begins where the *projection's* compaction cursor says. What
compaction deleted after the image is gone at the next start, and no record brings it back.

**The hold has to be set before a snapshot can show a record.** Compaction plans from a snapshot and
then asks for the held revision. If a commit made a record visible and noted its facts after that,
compaction could plan past them in between. So a commit notes them first. A commit that fails is
made again and notes them again, and the rule takes that.

**A command is not found by its position alone.** A voter that goes from one frame ballot to the
next can have another command at a position than the one it had executed there: its own log was
replaced from there on, and the executed one comes back at another place or is in the payloads. So
the record has the command's id and a start compares it. A test makes this happen, and without
the comparison it fails.

**An idle domain ends no hold.** The pointer to an image goes into the journal with the domain's next
write, so without one the image isn't published. Compaction's deletions ride on a write too, so
nothing waits longer than it did.

**Execution still makes the rows.** They go to the projection and to memory from the voter's own
plan, whatever the record has. Only a start works them out, so a mistake in that code can't change
what a running voter answers.

## What the writer showed

**A mismatch ends the facts, for good.** The design had the voter write rows for the command
that was found. But what is wrong with one is likely wrong with others, and only one in 64 is
looked at. So the voter journals rows from there on.

**One check, where a plan lands.** Step 1 had its own in debug builds, where a request's plan is
made. It didn't see refusals and commands decided as nothing, which are journaled by facts too. The
voter's check replaced it: it sits where every plan lands, and compares rows and not plans, as
a start does.

**The versions have to be read before the check knows that it needs them.** They come from the
snapshot that the plan was made over, which is gone when the plan lands. So a command that is next
to be checked and has facts reads them in time. One that gets no facts must not, or a load of
deletes would read them for every command.

**A start has to keep what it made.** It reads the version that a write replaced from its event row.
The event log keeps six blocks of 64 KB, and the next command's key is mostly in another one. So nearly
each version cost a block, which is read from a file, hashed and parsed, and a start from facts took 1.5
times as long as one from rows. But most of those versions had been made by the same start shortly
before. It now keeps the newest of each key, up to 32 MB, and reads only the others from the log.

## How the tests are built

- **Two voters.** Both get the same random commands, images, compactions, crashes and starts. One
  journals rows and one facts, and after each start everything that they have is compared, with both
  indexes against ones built from the rows. Left out is what may differ: a voter's own places in its
  journal, how far compaction got, and the versions that it may have deleted.
- **What the runs reach is counted,** and a run that reaches too little fails: how many records have
  facts, how many starts find some past the projection, how often compaction was held back.
- **A crash at each operation** is over the real journal and the real projection, each with the
  faults of its own kit. What was not synced is lost whole, in part, or not at all. The voter has to
  come back in the state of a step that it had begun, and no earlier than the last one that
  returned.
