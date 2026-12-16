------------------------------ MODULE Calibration ------------------------------
(***************************************************************************)
(* Scripted shapes of simulator seeds the model represents, where a       *)
(* bounded search does not reach them cheaply (spec/tla/calibration.toml). *)
(***************************************************************************)
EXTENDS Scripted

X == 1
Y == 2

(***************************************************************************)
(* task-d80's shape (protocol_sim row 9, three voters, seed 296): a       *)
(* commit known only from the Sync a voter is synchronized to.            *)
(*                                                                         *)
(* Nodes 0 and 1 accept x at b0; node 1 commits and executes it. b1 is    *)
(* bound from nodes 1 and 0, so node 0 holds x committed only as a        *)
(* pending entry of its Sync. Both accept y after x at b1; node 1 commits *)
(* and executes y, and has forgotten x. b4 is bound from nodes 1 and 2:   *)
(* neither holds x, so its Sync leaves x out and carries y at COMMIT,     *)
(* naming x. Node 0 promises b4 late and installs it: without task-d80's  *)
(* merge its copy drops x, and the marker demotes its acceptance of x to  *)
(* PRE-ACCEPT (task-d11). b5 from nodes 0 and 2, both behind, re-proposes *)
(* x, decided at b0, unless task-d125's check refuses the campaign: y's   *)
(* COMMIT entry names x, which it would re-propose.                        *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D80 ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 0}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 1, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 1, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 1, c |-> Y, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 4, c |-> 0, q |-> {1, 2}],
       [a |-> "Report", v |-> 0, w |-> 0, b |-> 4, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 4, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 2, w |-> 0, b |-> 5, c |-> 0, q |-> {0, 2}] >>

\* After step 13: node 0 holds x committed only from its Sync's pending
\* entry, and node 1, x's only executor, has forgotten it.
XOnlyPending ==
    step = 14 => /\ X \in pending[0] /\ copyKind[0][X] = K_COM
                 /\ rec[0][X].ph = ACC /\ Forgotten(1, X)
\* b4's Sync leaves x out and carries y at COMMIT, naming x.
B4LeavesXOut ==
    step >= 15 => /\ 4 \in bound /\ kind[4][X] = K_NONE
                  /\ kind[4][Y] = K_COM /\ edeps[4][Y] = {X}
\* With task-d80's merge node 0's copy keeps x committed.
MergeKeepsX == step >= 17 => copyKind[0][X] = K_COM
\* ... and b5 binds carrying x at COMMIT.
B5CarriesX == Done => 5 \in bound /\ kind[5][X] = K_COM
=============================================================================
