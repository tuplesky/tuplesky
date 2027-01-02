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

**A mismatch ends the facts until the next start.** The design had the voter write rows for the
command that was found. But what is wrong with one is likely wrong with others, and only one in 64
is looked at. So the voter journals rows from there on. It doesn't keep that on disk, so the next
start goes by the configuration again. The voter's message says to set `rows` before it.

**That compaction isn't held doesn't mean that a start reads no facts.** The voter first told its operator
to wait until `gc.held` is null. But compaction only waits for commands that wrote, and a start reads the
facts of refusals and reads too. The hold also begins when the projection has a record, and not
when the journal does. And on a quiet voter it could last for hours, until the next image was due. Now the
voter takes an image as soon as the projection has the command that was wrong, since all
facts are of commands before it. It appends the image's pointer itself and doesn't wait for a write
to take it along. Then it says that it can be started again.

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
before. It now keeps the newest of each key and reads only the others from the log. It keeps twice
57,344 keys, or twice 12 MB of keys and values if that is fewer. That takes up to 50 MB (measured with
values from none to 16 KB), and only until the voter has started.

**Both stretches of a start share that memory.** The first version gave the second stretch a new reader
for every 64 records, so nothing that the first had made was there. The rows were right, and only slower to
make. The starts timed below are from before that was changed.

## The gate's readings

One build, whose voters journal rows in one run and facts in the next, in turns. Five voters,
120 callers, half puts over 10,000 keys and half compare-and-swaps over 16 keys, 256-byte values.
The machines are GitHub's, with 4 cores for everything. A machine's first round is left out: rows ran
first there, while it was cold, and facts came out up to 26% ahead.

| CPU | Rounds | Writes a second | p99 | A voter's peak memory | A start after a kill, at equal records |
|---|---|---|---|---|---|
| EPYC 9V45 | 56 | +4.9% ± 1.2 (8,120 to 8,660) | −7.6% ± 1.3 | −0.4% ± 0.8 | 0.96x–1.12x |
| EPYC 9V74 | 28 | +3.7% ± 3.9 | +9.7% ± 22 | −0.3% ± 1.5 | 1.02x–1.18x |
| EPYC 7763 | 42 | +1.5% ± 0.6 | −1.4% ± 0.6 | −0.3% ± 0.7 | 1.09x–1.14x |
| Xeon 6975P-C | 21 | +5.8% ± 0.8 | −14.3% ± 2.7 | +3.5% ± 1.2 | 1.10x |
| Xeon 6973P-C | 7 | +5.8% ± 2.6 | −6.2% ± 5.2 | −1.9% ± 2.5 | 0.96x–1.06x |
| Neoverse N2 | 7 | +1.2% ± 1.1 | −1.8% ± 0.6 | −2.9% ± 4.0 | 1.13x–1.16x |

Facts write 16 to 17% fewer bytes to the disk.

| The gate | Reading | |
|---|---|---|
| At least 4% more writes, EPYC 9V45, 24 rounds or more | +4.9% ± 1.2 over 56 | Met, though the range begins at +3.7% |
| p50 and p99 at 1, 5 and 30 callers no worse than the spread | Three loads on five CPUs: p50 from −3.1% to +0.3%. Of the 15 p99, one is worse by more than its interval: +2.1% ± 1.8, Neoverse N2 at 5 callers | Met, but for that one |
| At least 1.0x etcd in all three pairs, EPYC 9V45, pure writes at 120 callers | Four comparisons: 1.02x (0.99–1.06), 1.04x (1.00–1.09), 1.04x (1.01–1.08), 1.04x (1.04–1.05) | Met in three of the four. One pair of the twelve is at 0.99x. Before, a comparison had 0.96x to 1.02x |
| A start at most 1.25 times as long | 0.96x to 1.18x | Met, after a fix |
| A voter's memory no more | Level on five CPUs, and 6 MiB more of 177 on the sixth | Met on five |

**A start over many more keys takes longer.** It holds the versions of up to some 80,000 keys of this
size. Over 50,000 keys it took 1.10 times as long as from rows. Over 200,000 keys most versions come from
the event log's files, at 35 µs a record in place of 10. The voters that stay up are not affected.

**Under faults,** with images taken often, so that starts cross both stretches:

- **Jepsen:** nine runs of 300 s with kills, most also with pauses and partitions: append, wr, register
  and watch, and both profiles. All are valid. Voters started 211 times and worked out 156,000 records
  from facts. They checked 6,000 commands while running, and none differed. Compaction took 164,000 rows
  in the watch runs.
- **LazyFS:** eight runs of the kill test, which drops what was not synced. All are right, with 8 or 24 kills each.
- **One more LazyFS run had no result:** the test's own history check took more memory than the machine had. It no
  longer does, and the same seed passes.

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
