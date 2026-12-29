---------------------------------- MODULE Bag ----------------------------------
(***************************************************************************)
(* Scripted histories of the network as a bag of frames (task-d134 step   *)
(* 2, part 4; Env's "bag").                                                *)
(***************************************************************************)
EXTENDS Scripted

\* @type: (Str, Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
St(a, v, b, c) == [a |-> a, v |-> v, w |-> 0, b |-> b, c |-> c, q |-> {}]
\* @type: (Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Pr(v, cand, b) == [a |-> "Promise", v |-> v, w |-> cand, b |-> b, c |-> 0, q |-> {}]
\* @type: (Int, Int, Set(Int)) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Sel(cand, b, q) == [a |-> "Select", v |-> cand, w |-> 0, b |-> b, c |-> 0, q |-> q]
\* @type: (Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Page(v, w) == [a |-> "CatchUp", v |-> v, w |-> w, b |-> 0, c |-> 0, q |-> {}]

\* The bag's two campaign steps, kept out of Scripted's `Do`: there they
\* doubled Apalache's time on the seed scripts, which never take them.
BagNext ==
    /\ step <= Len(Script)
    /\ LET s == Script[step] IN
       CASE s.a = "Promise" -> Promise(s.v, s.w, s.b)
         [] s.a = "Select" -> Select(s.v, s.b, s.q)
         [] s.a = "Due" -> Report(s.v)
         [] OTHER -> Do(s)
    /\ step' = step + 1

BagSpec == ScriptInit /\ [][BagNext]_<<vars, step>>
BagNeverStuck == Done \/ ENABLED BagNext

(***************************************************************************)
(* A stale report. Command 1 is decided at b0 by nodes 0 and 1. Node 1    *)
(* promises b1 to itself and reports 1 at ACCEPT; then it learns the       *)
(* decision and executes 1. Node 2 promises with nothing to report. The   *)
(* selection reads node 1's report as it was sent, at ACCEPT, and its      *)
(* candidate's live execution (task-d77): 1 is a COMMIT entry.             *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
StaleReport ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       Pr(1, 1, 1),
       Pr(2, 1, 1),
       St("Commit", 1, 0, 1),
       St("Execute", 1, 0, 1),
       Sel(1, 1, {1, 2}),
       St("Install", 1, 1, 0) >>

\* At the selection, node 1's report is older than node 1.
ReportIsStale ==
    step = 8 => /\ rep[1][1].ph[1] = ACC
                /\ RepPh(1, 1) = COM /\ 1 \in ExecSet(1)
StaleReportEnd ==
    Done => /\ 1 \in bound /\ reporters[1] = {1, 2}
            /\ kind[1][1] = K_COM
            /\ sync[1] = 1

(***************************************************************************)
(* A report the selection never reads. Node 2's promise of b1 is made and *)
(* its report lost (or its transfer cut short): the candidate selects from *)
(* nodes 0 and 1. Node 2 still installs b1's Sync, which releases nothing *)
(* its report did not name.                                                *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
LostReport ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 2, 0, 1),
       Pr(2, 1, 1),
       Pr(0, 1, 1),
       Pr(1, 1, 1),
       Sel(1, 1, {0, 1}),
       St("Install", 2, 1, 0) >>

LostReportEnd ==
    Done => /\ reporters[1] = {0, 1}
            /\ kind[1][1] = K_ACC
            /\ rec[2][1].ph = ACC /\ 1 \in cut[2][1]

(***************************************************************************)
(* A catch-up page and a crash (storage too). Node 0 executes command 1,  *)
(* not yet durable, and crashes, losing the execution. A page is read     *)
(* from the store, gated at what is durable (`catch_up::page`), so node 0 *)
(* never served 1 and node 2 cannot take it from node 0 (`stale-page`).   *)
(* Once the execution is durable, a page carries it, and a crash after    *)
(* that keeps it: node 2 takes it after the crash (`durable-page`).       *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Executed ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1) >>
StalePage == Executed \o << St("Crash", 0, 0, 0) >>
\* Before the crash too, while node 0 still holds the execution in memory
\* (Astra on #430, round 2): a live read would serve it there.
PageDisabled ==
    /\ step = Len(Executed) + 1 => exec[0] = <<1>> /\ dur[0] = 0 /\ ~ENABLED CatchUpStep(2, 0)
    /\ Done => exec[0] = <<>> /\ ~ENABLED CatchUpStep(2, 0)
DurablePage == Executed \o << St("Durable", 0, 0, 0), St("Crash", 0, 0, 1), Page(2, 0) >>
DurablePageEnd == Done => exec[0] = <<1>> /\ exec[2] = <<1>>

(***************************************************************************)
(* A candidate's crash before its selection (storage too, Astra on #430). *)
(* Node 1 promises b1 to itself and node 2 to it, and node 1 crashes with *)
(* nothing else to lose. It restores no campaign (`Follower::restore`     *)
(* resumes only a bound decision) and cannot promise b1 again, so no      *)
(* selection of b1 counts its report.                                      *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CrashedCandidate ==
    << Pr(1, 1, 1),
       Pr(2, 1, 1),
       St("Crash", 1, 0, 0) >>
SelectionGone ==
    Done => /\ prom[1] = 1 /\ ~rep[1][1].has
            /\ ~\E Q \in SUBSET Voters : ENABLED Select(1, 1, Q)

\* With the fast path, storage and reports owed (Env's "payload"; Astra on
\* #445): node 2 sends its report, and node 1 crashes owing its own. It
\* owes none after the crash (`Follower::restore` restores no report due),
\* so it cannot send one and no selection of b1 counts it.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CrashedCandidateOwing ==
    << Pr(1, 1, 1),
       Pr(2, 1, 1),
       St("Due", 2, 0, 0),
       St("Crash", 1, 0, 0) >>
OwedReportGone ==
    Done => /\ rep[1][2].has /\ due[1] = -1 /\ ~ENABLED Report(1)
            /\ ~\E Q \in SUBSET Voters : ENABLED Select(1, 1, Q)

(***************************************************************************)
(* The report as sent, where a live read would differ (Astra on #430).    *)
(* Command 1 is decided at b0 by nodes 0 and 2. Node 2 promises b1,       *)
(* reporting 1 at ACCEPT, then commits and executes it; node 1, which     *)
(* never had 1, selects from nodes 1 and 2: the report gives an ACCEPT     *)
(* entry where node 2's live record would give a COMMIT.                   *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SavedReport ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 2, 0, 1),
       Pr(2, 1, 1),
       Pr(1, 1, 1),
       St("Commit", 2, 0, 1),
       St("Execute", 2, 0, 1),
       Sel(1, 1, {1, 2}) >>
SavedReportRead ==
    Done => /\ 1 \in bound /\ kind[1][1] = K_ACC
            /\ rec[2][1].ph = COM /\ 1 \notin ExecSet(1)

\* A candidate that holds a command at COMMIT without executing it carries
\* it as committed (task-d77; `OwnDecisions::executed` answers `With` for a
\* record at COMMIT). 1 and 2 are decided at b0 by nodes 1 and 2; node 1
\* executes both and forgets 1; b1 (nodes 0 and 1) binds 2 committed and
\* node 0 installs it; node 2 promises b2 holding 1 and 2 at ACCEPT, learns
\* that 1 committed, then selects from nodes 0 and 2. The link check passes
\* on node 2's own commit, so the carry must give 1 as committed, not
\* re-proposed. Found by the system proof's thread (task-d142).
CommittedCarry == << St("Propose",0,0,1), St("Propose",0,0,2),
  St("Accept",1,0,1), St("Accept",2,0,1), St("Accept",1,0,2), St("Accept",2,0,2),
  St("Commit",1,0,1), St("Commit",1,0,2), St("Execute",1,0,1), St("Execute",1,0,2),
  Pr(1,1,1), Pr(0,1,1), Sel(1,1,{0,1}), St("Install",0,1,0),
  Pr(2,2,2), Pr(0,2,2), St("Commit",2,0,1), Sel(2,2,{0,2}) >>
CommittedCarried == Done => 2 \in bound /\ kind[2][1] = K_COM

\* StaleReport without node 1's execution: node 1 learns the decision
\* after reporting 1 at ACCEPT, at the source ballot. The eligible ACCEPT
\* entry stays one: the carry takes only what the selection would
\* re-propose, and binding upgrades only executed commands (Astra on #456).
CommittedAtSource == SubSeq(StaleReport, 1, 6) \o SubSeq(StaleReport, 8, 9)
CommittedAtSourceEnd ==
    Done => /\ 1 \in bound /\ kind[1][1] = K_ACC
            /\ rec[1][1].ph >= COM \/ 1 \in ExecSet(1)


(***************************************************************************)
(* A Sync installs behind every batch written before it (Gemini on #456). *)
(* Node 0 proposes and accepts 1 at b0, its batch held; with "payload" it *)
(* promises b1 all the same, and nodes 1 and 2 bind b1 from their         *)
(* reports. Node 0 installs b1 only once the batch is durable, which it   *)
(* can be (`install-flushed`). It promises nothing between proposing and  *)
(* accepting: the leader accepts as it builds the batch (`promise-waits`; *)
(* Astra on #456, round 9).                                                *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
InstallFlushed ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       Pr(0, 1, 1),
       Pr(1, 1, 1),
       Pr(2, 1, 1),
       St("Due", 1, 0, 0),
       St("Due", 2, 0, 0),
       Sel(1, 1, {1, 2}) >>
InstallWaitsFlush == Done => /\ 1 \in bound /\ prom[0] = 1 /\ ~Flushed(0)
                             /\ ~ENABLED Install(0, 1) /\ ENABLED AcceptDurable(0, 0, 1)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
PromiseWaits == << St("Propose", 0, 0, 1) >>
PromiseWaitsEnd == Done => ~ENABLED Promise(0, 1, 1) /\ ENABLED Accept(0, 0, 1)

================================================================================
