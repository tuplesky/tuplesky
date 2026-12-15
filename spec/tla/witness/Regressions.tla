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
=============================================================================
