# TIP-0003 notes: phase F2

The messages and rows of [TIP-0003](tip-0003-perf2.md)'s frame ballots
([task-d181](archive/tuplesky-alpha-prs-plan.md#task-d181)). A build decodes them;
nothing sends or writes one. The code is `frames/wire.rs` and `frames/rows.rs` in
`coord-consensus`. The messages are listed in [the wire spec](../spec/wire-v1.md).

## Who reads what

R9 asks for every decoder of each new kind, by role.

| Role | Messages (`ProtocolMessage::FrameLog`) | Rows (`protocol_v1`, tags `0x05` to `0x07`) |
|---|---|---|
| Voter | All of them. The only role they are sent to | Its own alone. No voter reads another's rows |
| Collector, at a voter or a frontend | None. It decodes `ProtocolMessage`s, but gets only those about a command it submitted (`ProtocolMessage::command`), and these name none. Under `AnswerOnRelease` it answers on the leader's release | None |
| Observer | None. It follows the log's decided part by its own stream, and a voter takes no peer message from it | None |
| Trimming | None | Keeps them, as it keeps every row whose tag it does not know. It counts them toward `max_protocol_rows`, so until [F5](tip-0003-f5-notes.md) moved the executed ones out they added to its back pressure |
| Local checkpoint | None | Copies them unread |

So **activation waits for the configured voters alone,** which task-d99 counts.

## What was decided on the way

- **No new record or store format.** The TIP asked for a format version. Frame rows
  are updates in a protocol record, as every protocol row is, so a journal
  record's bytes have nothing new in them. What keeps an older build from a
  store with frame rows is the feature's activation record, which it refuses at
  open (`an_activation_record_this_build_cannot_run_is_refused_at_open`). That
  record comes before the first frame row. **For F4:** a voter whose store does
  not have the feature active may still install a frame Sync (TIP Section 7), so
  its install has to write the activation record in the same batch or before it.
- **Entries do not name their command.** It is derived from the payload, which a
  receiver has to hash anyway. A payload that is not its command's cannot be
  said, and each entry is 32 bytes shorter on the wire and on disk.
- **Rows follow one another with no overlap.** A frame that starts within the log
  writes only what the log lacks. A tail's commands so stay in the rows that
  they came in, and no payload is written twice.
- **A frame writes one row.** The entries row names the ballot that accepted it,
  which says that all before it is accepted too. Only a frame that brings
  nothing new writes the log row instead. That is the fast path at low load.
- **The Sync's marker is the log row.** It holds the label, the log's start and the
  accepted end. It is one row an epoch, overwritten.
- **A Sync can be larger than a journal record,** which takes 4 MiB and 4,096
  updates. Its install is one durable step (rule 10), and entries rows are keyed by
  position alone, so its commands could not be on the disk before that step. A
  follower that lacked four 1 MiB commands could then never install it. So the
  commands go to **staged rows** first, keyed by the ballot too, and the step is the
  log row, which says from where on the log is in them. The voter then moves them
  to entries rows. Each step fits a record, and a crash after any leaves one log.
  **For F3:** stage what does not fit one batch, execute only what was moved, and
  delete the staged rows that no log row names when the voter starts. A decided
  log needs none of this: a voter learns it in parts.
- **The log row's `start` is the first frame ballot's,** as `Report.start` and
  `Sync.start` are. This voter's rows began there too, until [F5](tip-0003-f5-notes.md)
  gave the row a field of its own for that.
- **For F4: a second first frame ballot.** TIP Section 7 allows a frame ballot that
  only a minority installed, then a per-command ballot, and then another first
  frame ballot with a later start. Its install has to delete every row of the
  older log, not only those past a cut, or `restore` refuses the store. Until
  then the log row still names the dead ballot. `PromiseRecordV1.synced` says
  which one the voter follows, so a reader needs both.
- **The log row leaves out the stores that the Sync counted** (task-d121). Today's
  Sync record holds them, and a voter that restarts before it has recorded them
  learns them from there. The log row is also written for frames that bring
  nothing new, so it stays small. **For F3:** a frame Sync's install has to write
  the peer store rows it teaches in the same batch as its log row or before it, or a crash
  between the two would forget them.
- **A Sync has no bytes.** A follower asks for what it lacks with the same request
  that serves catch-up and a candidate: the log that ends at this place, from
  after this position.
- **A voter takes at most 2,000 commands ahead** (`MAX_TAIL`, twice the largest
  table). A report has a digest for each, and one that left some out could lose
  a decision.
- **One variant for all.** `ProtocolMessage` grew by one, so a machine without
  frames ignores them in one place.

## What the tests show

- The bytes of nine messages and five rows are frozen in
  `fixtures/frame_formats.json`.
- 2,000 random runs of a voter: commands taken ahead, frames that agree or do
  not, Syncs that cut its log. Each step is written by the rules in
  `frames/rows.rs`, and after each the rows alone give back the log, its
  accepted part and its bytes, as `VoterLog` has them. Half of the Syncs go through
  staged rows, with a look after each batch.
- Rows are refused that have a gap, an overlap, a wrong digest, no command, one
  command twice, a ballot above the label, a tail too long for a report, or
  commands past the last position.
- Today's leader and follower do nothing on any of the messages, and today's
  recovery reads a store with these rows as it reads one without.
- The largest request there is fits a row alone.
