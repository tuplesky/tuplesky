-------------------------------- MODULE Storage --------------------------------
(***************************************************************************)
(* Scripted histories of the environment's storage and the early send     *)
(* (task-d134 step 2, part 3; Env's "storage" and "early").               *)
(***************************************************************************)
EXTENDS Scripted

\* @type: (Str, Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
St(a, v, b, c) == [a |-> a, v |-> v, w |-> 0, b |-> b, c |-> c, q |-> {}]
\* @type: (Int, Int, Set(Int)) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Camp(v, b, q) == [a |-> "Campaign", v |-> v, w |-> 0, b |-> b, c |-> 0, q |-> q]

(***************************************************************************)
(* The early send at three voters (early_proposal.rs,                     *)
(* at_three_voters_only_the_follower_outside_the_fast_set_gets_it_early,  *)
(* and the_first_batch_holds_every_proposal...): C2's fast set is {0, 1}. *)
(* Nothing leaves early before a proposal batch of the leadership is      *)
(* durable; after it, command 2's copy reaches node 2 at once and node 1  *)
(* only once the leader's batch is durable.                                *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
EarlyThree ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Propose", 0, 0, 2),
       St("Accept", 2, 0, 1),
       St("Accept", 2, 0, 2),
       St("Accept", 0, 0, 2),
       St("Accept", 1, 0, 2),
       St("Commit", 0, 0, 2) >>

\* After step 1 (command 1 proposed, no batch durable): no copy has left.
FirstBatchHeld == step = 2 => ~Reached(1, 0, 1) /\ ~Reached(2, 0, 1)
\* After step 4 (command 2 proposed once the first batch was durable):
\* node 2 has it, node 1 does not, and nothing commits it yet.
EarlyToTwoOnly ==
    step = 5 => /\ 2 \in sentEarly[0]
                /\ Reached(2, 0, 2) /\ ~Reached(1, 0, 2)
\* After node 2's adoption (step 6): two of three adopted, counting the
\* leader's vote, but the leader's batch is not durable, so no commit.
HeldUntilDurable ==
    step = 7 => /\ accepted[0][2] = {2}
                /\ ~MayCommit(0, 2)

(***************************************************************************)
(* The early send at five voters (at_five_voters_every_follower_gets_it_  *)
(* early), and the leader's crash right after the third follower's        *)
(* adoption (TIP-0002 V1a). C2's fast set is {0, 1, 2}: every follower    *)
(* gets command 2 at once. Nodes 1, 2 and 3 adopt it, so it is decided,   *)
(* and node 0 crashes before its batch is durable: it never held 2, and   *)
(* comes back following. Node 1's campaign for b1, from nodes 0, 1 and 4, *)
(* reads 2's acceptance at the source and carries it at ACCEPT, under the *)
(* dependencies it was decided with.                                       *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
EarlyFive ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Accept", 2, 0, 1),
       St("Accept", 3, 0, 1),
       St("Propose", 0, 0, 2),
       St("Accept", 1, 0, 2),
       St("Accept", 2, 0, 2),
       St("Accept", 3, 0, 2),
       St("Crash", 0, 0, 0),
       Camp(1, 1, {0, 1, 4}),
       St("Install", 1, 1, 0),
       St("InstallEntry", 1, 0, 1),
       St("InstallEntry", 1, 0, 2) >>

EarlyToAll == step = 7 => \A v \in 1..4 : Reached(v, 0, 2)
CrashAfterThird ==
    Done => /\ Decided(2, 0)
            /\ 0 \notin accepted[0][2]
            /\ 0 \in deposed
            /\ kind[1][2] = K_ACC /\ edeps[1][2] = {1}
            /\ rec[1][2].ph = ACC /\ rec[1][2].bal = 1

(***************************************************************************)
(* Why the leader commits nothing over an early copy's adoption until its *)
(* batch is durable (task-d98). With the hold off ("d98" in FixesOff) it  *)
(* counts its own vote at once: node 2 adopts command 2 early, learns the *)
(* commit and executes it, releasing its result; node 0 crashes before    *)
(* its batch is durable. b1, from nodes 0 and 1, holds no copy of 2: a    *)
(* command was executed that no majority ever accepted                     *)
(* (`ExecutedDecided`). With the hold on, the commit is not enabled and    *)
(* the same history, without it, stays safe.                               *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
HoldPrefix ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 2, 0, 1),
       St("Commit", 2, 0, 1),
       St("Execute", 2, 0, 1),
       St("Propose", 0, 0, 2),
       St("Accept", 2, 0, 2) >>

\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
HoldOff ==
    HoldPrefix \o
    << St("Commit", 2, 0, 2),
       St("Execute", 2, 0, 2),
       St("Crash", 0, 0, 0),
       Camp(1, 1, {0, 1}) >>

\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
HoldOn ==
    HoldPrefix \o
    << St("Crash", 0, 0, 0),
       Camp(1, 1, {0, 1}) >>

\* With the hold off: a command executed that no majority accepted, and
\* lost once the leader crashed.
ExecutedDecidedAtEnd == Done => ExecutedDecided
\* With the hold on, node 2 cannot commit 2 after its early adoption.
NoCommitOverEarly == step = Len(HoldPrefix) + 1 => ~ENABLED Commit(2, 0, 2)
\* And b1, which holds no copy of 2, leaves it out without harm.
HoldOnEnd == Done => kind[1][2] = K_NONE /\ 2 \notin ExecSet(2)

(***************************************************************************)
(* An execution ahead of its durability (D < E), and a promise-only       *)
(* journal (TIP-0002 §3: J > 0 with D = E = 0). Node 0 executes command 1 *)
(* and releases its result before the execution group is durable, then    *)
(* crashes keeping none of it: its record goes back to the acceptance it  *)
(* made durable, and its order is empty. Node 2 has only promised. b1,    *)
(* from nodes 1 and 2, carries 1 at ACCEPT; node 0 promises late,         *)
(* installs, commits and executes 1 again, in the order it released.      *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Behind ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Crash", 0, 0, 0),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("InstallEntry", 1, 0, 1),
       St("Report", 0, 1, 0),
       St("Install", 0, 1, 0),
       St("InstallEntry", 0, 0, 1),
       St("Commit", 0, 1, 1),
       St("Execute", 0, 0, 1),
       St("Durable", 0, 0, 0) >>

\* After the execution (step 5): E = 1, D = 0, the result released.
AheadOfDurable == step = 6 => dur[0] = 0 /\ Len(exec[0]) = 1 /\ seen[0] = <<1>>
\* After the crash (step 6): the acceptance, nothing executed.
CrashKeptAcceptance ==
    step = 7 => /\ exec[0] = <<>> /\ dur[0] = 0
                /\ rec[0][1].ph = ACC /\ rec[0][1].bal = 0
\* After b1 binds (step 7): node 2 journaled a promise and nothing else.
PromiseOnly == step = 8 => prom[2] = 1 /\ dur[2] = 0 /\ exec[2] = <<>>
BehindEnd == Done => exec[0] = <<1>> /\ dur[0] = 1 /\ seen[0] = <<1>>
(***************************************************************************)
(* A COMMIT record kept at a restart is no ACCEPT entry to install again  *)
(* (Astra on #445, round 4). Five voters. Command 1 is accepted at b0 by  *)
(* nodes 0, 1 and 2, and node 0 commits it. Node 1 binds b1 from nodes 0, *)
(* 1 and 3 (1 at COMMIT), installs it and the entry, writing its COMMIT   *)
(* row. Node 2 binds b2 from nodes 2, 3 and 4: only node 2's acceptance,  *)
(* so 1 is an ACCEPT entry. Node 1 reports late, installs b2, keeping its *)
(* COMMIT record at b1, executes 1 and crashes losing the execution. The  *)
(* record comes back COMMIT and is not queued for b2's ACCEPT entry,      *)
(* whose installation would turn it into an acceptance and count it at   *)
(* b2 (`Follower::resume_sync` queues only what is below COMMIT).          *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
KeptNotQueued ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1), St("Accept", 1, 0, 1), St("Accept", 2, 0, 1),
       St("Commit", 0, 0, 1),
       Camp(1, 1, {0, 1, 3}), St("Install", 1, 1, 0), St("InstallEntry", 1, 0, 1),
       Camp(2, 2, {2, 3, 4}), St("Install", 2, 2, 0),
       St("Report", 1, 2, 0), St("Install", 1, 2, 0),
       St("Execute", 1, 0, 1), St("Crash", 1, 0, 0) >>
KeptNotQueuedEnd ==
    Done => /\ kind[2][1] = K_ACC /\ sync[1] = 2
            /\ rec[1][1].ph = COM /\ 1 \notin pending[1]

(***************************************************************************)
(* A crash that loses an execution catch-up made, where the voter's Sync  *)
(* row commits the command (found by `storage-catchup`). Node 2 pulls x   *)
(* from node 0 by catch-up (a page carries what node 0 made durable),    *)
(* holding no record of it, then installs b1,                             *)
(* whose Sync carries x at COMMIT. It crashes keeping none of its         *)
(* executions: the Sync row's commit stands in its report, so b2 reads   *)
(* x at COMMIT and does not re-propose it. (Going back to the record      *)
(* catch-up replaced, nothing, re-proposed x, decided at b0.)              *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtCrash ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Durable", 0, 0, 0),
       [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       Camp(1, 1, {1, 2}),
       St("Install", 2, 1, 0),
       St("Crash", 2, 0, 0),
       Camp(2, 2, {1, 2}) >>

\* b2's selection takes x at COMMIT, whatever node 2's record comes back
\* as (its row, under the Sync row's commit; task-d135's traces).
CaughtKept == Done => exec[2] = <<>> /\ kind[2][1] = K_COM

(***************************************************************************)
(* Two crashes after catch-up, without the fast path (Astra on #441, round *)
(* 3). Node 2 catches up command 1 from node 0, installing and executing  *)
(* it in one step, and crashes losing the execution. If the row stays (the *)
(* window was durable), it was reloaded: node 2 executes 1 again and      *)
(* crashes again, and the row comes back at COMMIT again, as the restart   *)
(* reloads the same durable row.                                           *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtTwice ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Durable", 0, 0, 0),
       [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       St("Crash", 2, 0, 0),
       St("Execute", 2, 0, 1),
       St("Crash", 2, 0, 0) >>
\* Checked over every branch of the crashes (a first crash that takes the
\* row back leaves the script stuck, before its end), so "holds": the run
\* reaches its end with `NotDone` too.
RowStaysAtEnd == Done => rec[2][1].ph = COM /\ exec[2] = <<>>
\* The same with the row pulled again in place of the second execution
\* (Astra on #441, round 4): it stays durable.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtRepulled ==
    SubSeq(CaughtTwice, 1, 8)
    \o << [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
          St("Crash", 2, 0, 0) >>
\* A first crash that takes the row back lets the pull run again and the
\* second crash take it back too: the row is gone or at COMMIT, never
\* demoted.
RowNotDemotedAtEnd == Done => rec[2][1].ph \in {NONE, COM} /\ exec[2] = <<>>
(***************************************************************************)
(* Astra on #425: the crash in `Behind` moved to just after node 0        *)
(* installs b1's Sync. Its acceptance of 1 at b0 matches the entry's      *)
(* dependencies but is not the entry's acceptance at b1, so the entry is  *)
(* pending again and node 0 installs, commits and executes it at b1.       *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
BehindLate ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("InstallEntry", 1, 0, 1),
       St("Report", 0, 1, 0),
       St("Install", 0, 1, 0),
       St("Crash", 0, 0, 0),
       St("InstallEntry", 0, 0, 1),
       St("Commit", 0, 1, 1),
       St("Execute", 0, 0, 1),
       St("Durable", 0, 0, 0) >>

\* After the crash (step 11): node 0's acceptance is at b0, and the entry
\* is pending again.
RePended == step = 12 => rec[0][1].bal = 0 /\ 1 \in pending[0]

(***************************************************************************)
(* A takeover's re-proposal makes the leadership ready (Astra on #425).   *)
(* b1 is won by node 1 from nodes 0 and 1; node 0 executed command 1 at   *)
(* b0, node 1 has not, so the selection is 1's COMMIT and node 1's         *)
(* activation re-proposes it (`Leader::from_recovered`), a durable         *)
(* proposal batch of its leadership. Command 2 then reaches node 0,       *)
(* outside b1's fast set {1, 2}, before node 1 accepts it. Where the      *)
(* leader executed the COMMIT it re-proposes nothing, and 2 waits.         *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Takeover ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       Camp(1, 1, {0, 1}),
       St("Install", 1, 1, 0),
       St("Install", 0, 1, 0),
       St("Propose", 1, 1, 2),
       St("Accept", 0, 1, 2) >>

\* Node 0 crashes after installing b1, with the COMMIT entry over its
\* in-memory commit unexecuted (Astra on #445, round 7): the Sync row may be
\* durable before the entry's batch, so the record comes back at COMMIT,
\* not pending (`TakeoverWritten`), or at ACCEPT with the entry pending
\* again (`TakeoverUnwritten`); each outcome is reached (checked to fail).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
TakeoverCrash ==
    SubSeq(Takeover, 1, 4) \o SubSeq(Takeover, 6, 8) \o << St("Crash", 0, 0, 0) >>
TakeoverWritten == exec[0] = <<>> /\ rec[0][1].ph = COM /\ 1 \notin pending[0]
TakeoverUnwritten == exec[0] = <<>> /\ rec[0][1].ph = ACC /\ 1 \in pending[0]
TakeoverEither == Done => TakeoverWritten \/ TakeoverUnwritten
NotTakeoverWritten == ~(Done /\ TakeoverWritten)
NotTakeoverUnwritten == ~(Done /\ TakeoverUnwritten)

\* The b1 row is ready before node 0's next durable write (Astra on #445,
\* round 8): a late report for b2, which waits for it
\* (`TakeoverReported`), or its acceptance of command 2 at b1, behind it
\* in the FIFO journal (`TakeoverAccepted`). A crash then, losing the
\* execution or not, brings 1 back at COMMIT, not pending: checked on
\* every outcome, with the script never stuck.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
TakeoverReported ==
    SubSeq(TakeoverCrash, 1, Len(TakeoverCrash) - 1)
    \o << St("InstallEntry", 1, 0, 1),
          Camp(2, 2, {1, 2}), St("Install", 2, 2, 0),
          St("Report", 0, 2, 0), St("Install", 0, 2, 0),
          St("Execute", 0, 0, 1), St("Crash", 0, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
TakeoverAccepted ==
    SubSeq(TakeoverCrash, 1, Len(TakeoverCrash) - 1)
    \o << St("InstallEntry", 1, 0, 1),
          St("Propose", 1, 1, 2), St("Accept", 1, 1, 2),
          St("Accept", 0, 1, 2), St("Execute", 0, 0, 1),
          St("Crash", 0, 0, 0) >>
TakeoverRowKept == Done => rec[0][1].ph = COM /\ 1 \notin pending[0]

TakeoverEarly ==
    Done => /\ kind[1][1] = K_COM /\ 1 \in ready
            /\ 0 \in accepted[1][2] /\ 1 \notin accepted[1][2]

\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
TakeoverExecuted ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Commit", 1, 0, 1),
       St("Execute", 0, 0, 1),
       St("Execute", 1, 0, 1),
       Camp(1, 1, {0, 1}),
       St("Install", 1, 1, 0),
       St("Install", 0, 1, 0),
       St("Propose", 1, 1, 2) >>

TakeoverWaits ==
    Done => /\ kind[1][1] = K_COM /\ 1 \notin ready
            /\ 2 \notin sentEarly[1] /\ ~Reached(0, 1, 2)

(***************************************************************************)
(* Astra's round 2 on #425: `BehindLate` without its step 5, so node 0   *)
(* commits 1 in memory and never executes it. Installing b1 skips the     *)
(* ACCEPT entry while node 0 holds COMMIT; the crash takes it back to its *)
(* acceptance at b0, so the entry is pending again.                        *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CommitLate == SubSeq(BehindLate, 1, 4) \o SubSeq(BehindLate, 6, Len(BehindLate))

\* The crash finds b1's ACCEPT entry's row over node 0's in-memory commit
\* written or not (Astra on #445, round 6): written, the record comes back
\* at COMMIT and nothing is pending, and the script, which goes on from
\* the other outcome, stops there. Only the unwritten outcome reaches the
\* script's end, re-installing and executing the entry: `commit-late`
\* checks it does (`NotDone`; Astra on #445, round 7).
CommitRowWritten == rec[0][1].ph = COM /\ 1 \notin pending[0]
RePendedCommit == step = 11 => \/ CommitRowWritten
                                \/ (rec[0][1].bal = 0 /\ 1 \in pending[0])
StuckOnlyWritten == Stuck => step = 11 /\ CommitRowWritten
\* That outcome is reached (checked to fail).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CommitLateCrash == SubSeq(CommitLate, 1, 10)
NotCommitRowWritten == ~(Done /\ CommitRowWritten)

=============================================================================
