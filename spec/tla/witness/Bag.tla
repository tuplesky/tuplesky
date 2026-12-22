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
(* A stale catch-up page (storage too). Node 0 executes command 1, not    *)
(* yet durable, and serves it: `serve_catch_up` serves through its        *)
(* in-memory `executed_through`. Node 0 crashes and loses the execution;  *)
(* the page reaches node 2 after it, and node 2 executes 1 under the row  *)
(* node 0 executed it with. Node 0 executes it again, in the order it     *)
(* released.                                                               *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
StalePage ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Crash", 0, 0, 0),
       Page(2, 0),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1) >>

\* After the crash and the page: node 2 executed what node 0 no longer has.
PageOutlivesDonor ==
    step = 8 => /\ 1 \in ExecSet(2) /\ 1 \notin ExecSet(0)
                /\ seen[0] = <<1>> /\ exec[0] = <<>>
StalePageEnd == Done => exec[0] = <<1>> /\ exec[2] = <<1>>
================================================================================
