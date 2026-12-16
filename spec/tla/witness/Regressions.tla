------------------------------- MODULE Regressions ------------------------------
(***************************************************************************)
(* Scripted histories from Astra's review of #421, each beyond what a     *)
(* bounded search reaches cheaply or a shape the model once got wrong.    *)
(***************************************************************************)
EXTENDS Scripted

X == 1
Y == 2
Z == 3


(***************************************************************************)
(* A late report's release (task-d24). Node 0 alone accepts x at b0. b1   *)
(* is bound from nodes 1 and 2, which hold nothing, so its Sync leaves x  *)
(* out. Node 0 promises b1 after it bound, its report naming x, and       *)
(* installs it: x, named by nothing in the Sync, is released, as the code *)
(* releases what the voter's own report cut named whether or not the      *)
(* selection read it (`a_voter_whose_report_came_after_the_selection_     *)
(* drains_its_table`). b2 from nodes 0 and 2 then omits x. Before the     *)
(* model kept each voter's cut, node 0 kept x at PRE-ACCEPT and b2        *)
(* re-proposed it.                                                         *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
LateRelease ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 2}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Report", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 2, w |-> 0, b |-> 2, c |-> 0, q |-> {0, 2}] >>

ReleasedAndOmitted == Done => (rec[0][X].ph = NONE /\ kind[2][X] = K_NONE /\ 2 \in bound)

(***************************************************************************)
(* The record case, three commands (beyond `bounds/three.cfg`'s depth).   *)
(* Nodes 1 and 2 accept x at b0; node 2 alone accepts y after x; node 1   *)
(* commits and executes x. b1 is bound from nodes 1 and 0; node 0         *)
(* installs x; both accept a fresh z after x, and node 1 commits and      *)
(* executes it. Two catch-ups from node 1 bring node 2 x and z, so it has *)
(* forgotten x and still holds y at ACCEPT at b0 naming x (after step     *)
(* 18). b2 from nodes 1 and 2 reads y below its source, b1, and           *)
(* re-proposes it: y was never decided, and nothing else names x.         *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
RecordCase ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 0}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "InstallEntry", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 1, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 1, c |-> Z, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 1, c |-> Z, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "CatchUp", v |-> 2, w |-> 1, b |-> 0, c |-> 0, q |-> {}],
       [a |-> "CatchUp", v |-> 2, w |-> 1, b |-> 0, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 2, w |-> 0, b |-> 2, c |-> 0, q |-> {1, 2}] >>

\* After step 18: node 2 forgot x and holds y at ACCEPT at b0, naming x.
YNamesForgottenX ==
    step = 19 => /\ rec[2][Y].ph = ACC /\ rec[2][Y].deps = {X} /\ rec[2][Y].bal = 0
                 /\ Forgotten(2, X) /\ sync[2] = 0
\* b2 binds and re-proposes y: node 2 is below its source.
YReproposed == Done => (2 \in bound /\ kind[2][Y] = K_REPROP)
(***************************************************************************)
(* A restart between a late report and the install (Astra, #421 round 2). *)
(* Nodes 0 and 1 accept the chain x, y, z at b0; node 0 commits x and     *)
(* does not execute it; node 1 commits and executes all three, binds b1   *)
(* from nodes 1 and 2 and installs it. Node 0 reports late, its cut       *)
(* holding y and z (x was committed), restarts, so x is an acceptance     *)
(* again, and installs b1: the Sync carries z, names y and leaves x out.  *)
(* The code rebuilds the cut from the rows it restored undecided, so x is *)
(* released. Before the model rebuilt it, x stayed outside the cut and    *)
(* was demoted to PRE-ACCEPT.                                              *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
RestartCut ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Commit", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 2}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Report", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Restart", v |-> 0, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}] >>

\* Before the restart node 0's cut left x out; the Sync leaves it out too.
CutBeforeRestart ==
    step = 20 => /\ cut[0][1] = {Y, Z} /\ rec[0][X].ph = COM
                 /\ kind[1][Z] = K_COM /\ edeps[1][Z] = {Y} /\ kind[1][X] = K_NONE
\* After the install, x is released, not held at PRE-ACCEPT.
RestartReleasesX == Done => (sync[0] = 1 /\ rec[0][X].ph = NONE)

(***************************************************************************)
(* The code's anchors (task-d134 step 2, Astra on #421). At b0 nodes 0    *)
(* and 1 decide x and then z after it; node 1 executes x and commits z    *)
(* without executing it, binds b1 from nodes 1 and 2 and installs it, and *)
(* node 0 promises b1. Node 1's first proposal, y, depends on z, the      *)
(* latest it has not executed and its committed tail, and on x, the last  *)
(* it executed (`Leader::from_sync`'s `last`). With one latest command    *)
(* alone, y names z only.                                                 *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
TwoTails ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 2}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Report", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 1, c |-> Y, q |-> {}] >>

\* y's dependencies at b1: z and x with the code's anchors, z alone without.
YAnchors == Done => /\ 1 \in bound
                    /\ pdeps[1][Y] = IF CodeTails THEN {X, Z} ELSE {Z}
                    /\ rec[1][Y].ph = ACC /\ rec[1][Y].deps = pdeps[1][Y]

(***************************************************************************)
(* As `TwoTails`, but node 1 executes x after b1 binds and before it      *)
(* installs b1 (Astra on #423). The code anchors when the candidate       *)
(* activates its Sync, so y still names z and x; anchored when b1 bound,  *)
(* y named z alone.                                                       *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
LateAnchor ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 2}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Report", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 1, c |-> Y, q |-> {}] >>
(***************************************************************************)
(* The residual's start with the code's anchors, past the bound           *)
(* (task-d134 step 2). `three-tails` reaches it at the first step past    *)
(* its bound: at b0 nodes 0 and 1 accept x and then z; node 1 commits     *)
(* both, executes x, binds b1 from nodes 0 and 1, installs b1, where it   *)
(* anchors at z, committed, and x, its last execution, and executes z;    *)
(* its first proposal y names z and x, and it accepts y, having forgotten *)
(* x. Node 0 holds x and z at ACCEPT and has executed nothing. A campaign *)
(* of node 0 reading node 1's report, which names x only through y, is    *)
(* refused by task-d10's window while node 0 is more than `Window`        *)
(* executions behind; once node 0 has caught x up from node 1 it binds b3 *)
(* and carries x at COMMIT, not re-proposed.                              *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ForgottenAnchor ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {0, 1}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> Z, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 1, c |-> Y, q |-> {}],
       [a |-> "CatchUp", v |-> 0, w |-> 1, b |-> 0, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 0, w |-> 0, b |-> 3, c |-> 0, q |-> {0, 1}] >>

\* After step 14: node 1 holds y at ACCEPT naming z and x, and forgot x;
\* node 0, behind by two executions, cannot bind b3 from nodes 0 and 1.
AnchorForgotten ==
    step = 15 => /\ rec[1][Y].ph = ACC /\ rec[1][Y].deps = {X, Z} /\ Forgotten(1, X)
                 /\ exec[0] = <<>> /\ ~ENABLED CampaignFrom(0, 3, {0, 1})
\* Once node 0 executed x, b3 binds and carries x; nothing is re-proposed.
CandidateCarriesX ==
    Done => /\ 3 \in bound /\ X \in ExecSet(0)
            /\ kind[3][X] = K_COM /\ kind[3][Z] # K_REPROP
=============================================================================
