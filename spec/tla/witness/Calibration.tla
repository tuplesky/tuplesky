------------------------------ MODULE Calibration ------------------------------
(***************************************************************************)
(* Scripted shapes of simulator seeds the model represents, each run with *)
(* its fix off and on (spec/tla/calibration.toml).                         *)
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
(***************************************************************************)
(* task-d77's shape (protocol_sim rows 16 and 17), as `find-d77` finds it *)
(* at `deep`'s bound. Nodes 0 and 2 accept x, then y after x, at b0; node *)
(* 2 commits both and executes x. b1 is bound from nodes 1 and 2 (node 2  *)
(* reports both committed); node 2 executes y, so it has forgotten x, and *)
(* installs b1. b2 from nodes 0 and 2: node 2, the candidate, executed x  *)
(* but no longer reports it, and node 0 holds x at ACCEPT at b0, below    *)
(* the source b1. Without task-d77's carry x is re-proposed, after y,     *)
(* under other dependencies than its decision at b0; with it the          *)
(* candidate carries x at COMMIT from its row.                             *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D77 ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 2, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 2, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Execute", v |-> 2, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 2}],
       [a |-> "Execute", v |-> 2, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Install", v |-> 2, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 2, w |-> 0, b |-> 2, c |-> 0, q |-> {0, 2}] >>

\* Before b2's campaign: node 2 executed and forgot x, node 0 holds it at
\* ACCEPT at b0 below b1, the source.
D77Shape ==
    step = 13 => /\ Forgotten(2, X) /\ sync[2] = 1
                 /\ rec[0][X].ph = ACC /\ rec[0][X].bal = 0 /\ sync[0] = 0
\* With the carry off, x is re-proposed under other dependencies than the
\* decision at b0 (checked before NoReproposalOfDecided, which then fails).
D77OtherDeps == (Done /\ kind[2][X] = K_REPROP) => pdeps[2][X] # pdeps[0][X]
\* With the carry on, b2 binds and carries x at COMMIT, from node 2's row.
D77Carried == Done => 2 \in bound /\ kind[2][X] = K_COM /\ edeps[2][X] = {}

(***************************************************************************)
(* task-d80's held case: as `D80`, but node 0 installs x's COMMIT entry   *)
(* at b1, so it holds x as a committed record, not a pending entry. b4's  *)
(* Sync leaves x out; the merge carries the record into node 0's copy, so *)
(* a restart, which keeps a commit only where the copy names it (a commit *)
(* is not written as a row), keeps x committed. Without the merge the     *)
(* restart turns x back into an acceptance. The seed's second command,    *)
(* lost this way and then re-proposed, is left to the Rust replay         *)
(* (`activation.rs`).                                                      *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D80Held ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 0}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "InstallEntry", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 1, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 1, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 1, w |-> 0, b |-> 1, c |-> Y, q |-> {}],
       [a |-> "Execute", v |-> 1, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 4, c |-> 0, q |-> {1, 2}],
       [a |-> "Report", v |-> 0, w |-> 0, b |-> 4, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 4, c |-> 0, q |-> {}] >>

\* With the merge off, the same history and node 0's restart.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D80HeldRestart ==
    D80Held \o << [a |-> "Restart", v |-> 0, w |-> 0, b |-> 0, c |-> 0, q |-> {}] >>

\* Before b4's install node 0 holds x as a committed record, not pending,
\* and b4's Sync leaves x out.
HeldNotPending ==
    step = 17 => /\ rec[0][X].ph = COM /\ X \notin pending[0] /\ X \notin ExecSet(0)
                 /\ 4 \in bound /\ kind[4][X] = K_NONE
\* With the merge, node 0's copy names x committed, so a restart has nothing
\* to lose (Restart is enabled only where a commit would be lost).
HeldKept == Done => copyKind[0][X] = K_COM /\ ~ENABLED Restart(0)
\* With it off, the restart leaves x an acceptance (checked to fail).
XStillCommitted == Done => rec[0][X].ph = COM
=============================================================================
