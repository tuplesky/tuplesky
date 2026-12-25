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
(* a restart keeps x committed. The install also wrote x's COMMIT record  *)
(* as a row, which a restart keeps whatever the copy names (Astra on      *)
(* #445), so without the merge x stays committed too; this model once     *)
(* kept a commit only where the copy named it. The seed's second command, *)
(* lost this way and then re-proposed, is left to the Rust replay         *)
(* (`activation.rs`).                                                      *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D80Held ==
    SubSeq(D80, 1, 8)
    \o << [a |-> "InstallEntry", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}] >>
    \o SubSeq(D80, 9, Len(D80) - 1)

\* With the merge off, the same history and node 0's restart.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D80HeldRestart ==
    D80Held \o << [a |-> "Restart", v |-> 0, w |-> 0, b |-> 0, c |-> 0, q |-> {}] >>

\* With storage (Astra on #445, round 3): node 1's executions are durable,
\* so it forgets x; node 0 installs x's COMMIT entry from the commit its
\* copy merged in, which b4's selection left out, then binds b6 from nodes
\* 0 and 2, installs it and crashes. b6's selection takes x at COMMIT from
\* node 0's report, but the record's ballot is 4, not the Sync's 6, and
\* b4's selection does not name x committed: the record stays COMMIT as
\* the row node 0 wrote installing it.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D80HeldRow ==
    SubSeq(D80, 1, 13)
    \o << [a |-> "Durable", v |-> 1, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
          [a |-> "Durable", v |-> 1, w |-> 0, b |-> 0, c |-> 0, q |-> {}] >>
    \o SubSeq(D80, 14, 16)
    \o << [a |-> "InstallEntry", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
          [a |-> "Campaign", v |-> 0, w |-> 0, b |-> 6, c |-> 0, q |-> {0, 2}],
          [a |-> "Install", v |-> 0, w |-> 0, b |-> 6, c |-> 0, q |-> {}],
          [a |-> "Crash", v |-> 0, w |-> 0, b |-> 0, c |-> 0, q |-> {}] >>
HeldRowNotNamed ==
    step = Len(D80HeldRow) => /\ rec[0][X].ph = COM /\ rec[0][X].bal = 4
                              /\ kind[4][X] = K_NONE /\ sync[0] = 6
                              /\ kind[6][X] = K_COM

\* Before b4's install node 0 holds x as a committed record, not pending,
\* and b4's Sync leaves x out.
HeldNotPending ==
    step = 17 => /\ rec[0][X].ph = COM /\ X \notin pending[0] /\ X \notin ExecSet(0)
                 /\ 4 \in bound /\ kind[4][X] = K_NONE
\* With the merge, node 0's copy names x committed, so a restart has nothing
\* to lose (Restart is enabled only where a commit would be lost).
HeldKept == Done => copyKind[0][X] = K_COM /\ ~ENABLED Restart(0)
\* With it off, the restart keeps x committed too, by its row.
XStillCommitted == Done => rec[0][X].ph = COM
(***************************************************************************)
(* task-d33's shape (protocol_sim row 5, three voters, seed 39; Astra on   *)
(* #424, after `catch_up.rs`'s regression). Node 1 alone accepts x at b0   *)
(* with no dependencies; b1, from nodes 1 and 0, carries it, and node 1    *)
(* installs the entry. b2 from nodes 0 and 2 leaves x out (neither holds   *)
(* it); they decide y at b2 and node 0 executes it. b3 from nodes 0 and 1  *)
(* reads node 1's acceptance below its source and re-proposes x after y;   *)
(* node 1 promises b3 but keeps its b1 Sync. Nodes 0 and 2 decide x under  *)
(* {y}, node 0 executes it, and node 1 pulls y and x from node 0. At b4,   *)
(* from nodes 0 and 1, both report x at COMMIT: node 0 under {y}, node 1   *)
(* under its b1 copy's {} when the overlay reads every copy entry, so the  *)
(* campaign meets two dependency sets (IncompatibleAccepted). With the fix *)
(* node 1 reports its record, {y}, and b4 binds carrying x at COMMIT.      *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D33 ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 0}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {}],
       [a |-> "InstallEntry", v |-> 1, w |-> 0, b |-> 1, c |-> X, q |-> {}],
       [a |-> "Campaign", v |-> 2, w |-> 0, b |-> 2, c |-> 0, q |-> {0, 2}],
       [a |-> "Install", v |-> 2, w |-> 0, b |-> 2, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 2, c |-> 0, q |-> {}],
       [a |-> "Report", v |-> 1, w |-> 0, b |-> 2, c |-> 0, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 2, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 2, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 0, w |-> 0, b |-> 2, c |-> Y, q |-> {}],
       [a |-> "Execute", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Campaign", v |-> 0, w |-> 0, b |-> 3, c |-> 0, q |-> {0, 1}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 3, c |-> 0, q |-> {}],
       [a |-> "Report", v |-> 2, w |-> 0, b |-> 3, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 2, w |-> 0, b |-> 3, c |-> 0, q |-> {}],
       [a |-> "InstallEntry", v |-> 2, w |-> 0, b |-> 3, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 3, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 3, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 0, w |-> 0, b |-> 3, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "CatchUp", v |-> 1, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       [a |-> "CatchUp", v |-> 1, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 1, w |-> 0, b |-> 4, c |-> 0, q |-> {0, 1}] >>

\* Before b4's campaign: node 1, still synchronized at b1, executed y and x
\* as node 0 did, its copy holding x at ACCEPT under {}; both report x at
\* COMMIT, under {y} from node 0 and, with the fix off, {} from node 1.
D33Reports ==
    step = Len(Script) =>
        /\ incompatible = 0 /\ sync[1] = 1 /\ sync[0] = 3
        /\ copyKind[1][X] = K_ACC /\ copyDeps[1][X] = {}
        /\ X \notin pending[1] /\ exec[1] = <<Y, X>> /\ exec[0] = exec[1]
        /\ row[1][X] = {Y} /\ row[0][X] = {Y}
        /\ RepPh(1, X) = COM /\ RepPh(0, X) = COM
        /\ RepDeps(0, X) = {Y} /\ RepDeps(1, X) = (IF Fix("d33") THEN {Y} ELSE {})
\* With the fix b4 binds carrying x at COMMIT under {y}; without it the
\* campaign is refused as incompatible.
D33Final ==
    Done => IF Fix("d33") THEN 4 \in bound /\ kind[4][X] = K_COM /\ edeps[4][X] = {Y}
            ELSE 4 \notin bound /\ incompatible = 1
=============================================================================
