--------------------------------- MODULE Reads ---------------------------------
(***************************************************************************)
(* Scripted histories of the leader read barrier (`reads.rs`, task-d50;   *)
(* task-d134 step 2, part 7; Env's "reads").                               *)
(***************************************************************************)
EXTENDS Scripted

\* @type: (Str, Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
St(a, v, b, c) == [a |-> a, v |-> v, w |-> 0, b |-> b, c |-> c, q |-> {}]
\* @type: (Int, Int, Set(Int)) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Camp(v, b, q) == [a |-> "Campaign", v |-> v, w |-> 0, b |-> b, c |-> 0, q |-> q]
\* @type: Set(Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Confirm(q) == [a |-> "ReadConfirm", v |-> 0, w |-> 0, b |-> 0, c |-> 0, q |-> q]

\* The read's steps, kept out of Scripted's `Do` as the bag's are.
ReadsNext ==
    /\ step <= Len(Script)
    /\ LET s == Script[step] IN
       CASE s.a = "ReadArrive" -> ReadArrive(s.v, s.b)
         [] s.a = "ReadConfirm" -> ReadConfirm(s.q)
         [] s.a = "ReadAnswer" -> ReadAnswer
         \* A proposal at the ballot the script names (a deposed leader
         \* could propose too).
         [] s.a = "Propose" -> Propose(s.c) /\ s.c \in propd'[s.b]
         [] OTHER -> Do(s)
    /\ step' = step + 1

ReadsSpec == ScriptInit /\ [][ReadsNext]_<<vars, step>>
ReadsNeverStuck == Done \/ ENABLED ReadsNext

(***************************************************************************)
(* Command 1 is decided at b0 and executed by nodes 0 and 1. Node 1 wins  *)
(* b1 from nodes 1 and 2 and decides and executes command 2 after it.    *)
(* Node 0, which never heard of b1, still leads b0 as far as it knows.    *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Deposed ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Commit", 1, 0, 1),
       St("Execute", 1, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Install", 2, 1, 0),
       St("InstallEntry", 2, 0, 1),
       St("Propose", 0, 1, 2),
       St("Accept", 1, 1, 2),
       St("Accept", 2, 1, 2),
       St("Commit", 1, 1, 2),
       St("Execute", 1, 0, 2) >>

\* A read at node 0 for b0 arrives after command 2's execution. With the
\* confirmation round it is never confirmed (`stale-read-on`); with none
\* ("confirm" in FixesOff) it is answered without command 2
\* (`stale-read-off`, which breaks `ReadsSeeAnswered`).
StaleReadOn == Deposed \o << St("ReadArrive", 0, 0, 0) >>
StaleReadOff == StaleReadOn \o << Confirm({}), St("ReadAnswer", 0, 0, 0) >>
NotConfirmed == Done => ~\E Q \in SUBSET Voters : ENABLED ReadConfirm(Q)

\* The same read at b1's leader is confirmed by nodes 1 and 2 and answered
\* with both commands (`current-read`).
CurrentRead == Deposed \o << St("ReadArrive", 1, 1, 0), Confirm({1, 2}), St("ReadAnswer", 0, 0, 0) >>
Answered == Done => rd.st = 3 /\ rd.ans = <<1, 2>>

(***************************************************************************)
(* Astra's round 1 on #436.                                                *)
(***************************************************************************)
\* b1's activation re-proposes nothing (node 1 executed command 1), so no
\* read arrives until node 1 proposes command 2 (`read-index`).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FreshIndex == SubSeq(Deposed, 1, 12)
IndexAfterProposal == /\ step = 11 => ~ENABLED ReadArrive(1, 1)
                      /\ Done => ENABLED ReadArrive(1, 1)

\* A voter promised to b1 but not yet synchronized there does not confirm
\* b1's read; it does once it installs b1's Sync (`confirm-synced`).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ConfirmSynced ==
    << Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Propose", 0, 1, 1),
       St("ReadArrive", 1, 1, 0),
       St("Install", 2, 1, 0) >>
SyncedConfirms == /\ step = 5 => ~ENABLED ReadConfirm({1, 2})
                  /\ Done => ENABLED ReadConfirm({1, 2})

\* b0's read is confirmed, then node 0 promises b1 while it waits for its
\* index: once the index executes the read is not answered
\* (`answer-deposed`).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
AnswerDeposed ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("ReadArrive", 0, 0, 0),
       Confirm({0, 1}),
       Camp(1, 1, {0, 1}),
       St("Execute", 0, 0, 1) >>
NotAnswered == Done => /\ 1 \in ExecSet(0) /\ rd.st = 2 /\ ~ENABLED ReadAnswer


\* Astra's round 2: node 2 holds command 1 accepted at b0, which b2's
\* selection re-proposes (`decision.reproposed`), so a read arrives at b2
\* with index {1} before any fresh proposal, and waits for 1 to execute
\* (`read-reproposed`).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReadReproposed ==
    << St("Propose", 0, 0, 1),
       St("Accept", 2, 0, 1),
       Camp(1, 1, {0, 1}),
       St("Install", 1, 1, 0),
       Camp(2, 2, {1, 2}),
       St("Install", 2, 2, 0),
       St("ReadArrive", 2, 2, 0),
       St("Install", 1, 2, 0),
       Confirm({1, 2}) >>
WaitsForReproposal == Done => /\ rd.idx = {1} /\ rd.st = 2 /\ 1 \notin ExecSet(2)
                              /\ ~ENABLED ReadAnswer

================================================================================
