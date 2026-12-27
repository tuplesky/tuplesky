-------------------------------- MODULE Seed2564 --------------------------------
(***************************************************************************)
(* Seed 19/3/2564's shape (task-d125), with its roles: node 0 decides x   *)
(* and then y after it, with node 1, executes both and forgets x. Its     *)
(* campaign for b3, from nodes 0 and 2, carries y at COMMIT naming x and  *)
(* leaves x out (task-d77). Node 2 installs b3: y waits on x (task-d26)   *)
(* and is reported at COMMIT. Node 1 installs nothing, so it reports x at *)
(* an ACCEPT below the source: seed 507 read it at PRE-ACCEPT, and this   *)
(* covers the other read the design names. Node 2's campaign for b5, from *)
(* nodes 2 and 1, re-proposes x with task-d125's check off, and is        *)
(* refused with it on.                                                    *)
(***************************************************************************)
EXTENDS Scripted

X == 1
Y == 2

\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Seed2564 ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Execute", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Campaign", v |-> 0, w |-> 0, b |-> 3, c |-> 0, q |-> {0, 2}],
       [a |-> "Install", v |-> 2, w |-> 0, b |-> 3, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 2, w |-> 0, b |-> 5, c |-> 0, q |-> {2, 1}] >>

(***************************************************************************)
(* Apalache's runs of this script (spec/tla/checks.toml): its constants.  *)
(***************************************************************************)
Constants(check) ==
    /\ N = 3 /\ K = 2 /\ MaxBallot = 5 /\ Window = 1 /\ MaxRestarts = 0
    /\ CommitLinkCheck = check /\ DecideNothing = FALSE /\ CatchUp = FALSE
    /\ RefusedCampaigns = TRUE /\ InstallerRule = FALSE /\ OwnLabel = FALSE /\ CodeTails = FALSE
    /\ FixesOff = {} /\ Env = {}
    /\ Script = Seed2564

CheckOff == Constants(FALSE)
CheckOn == Constants(TRUE)
=============================================================================
