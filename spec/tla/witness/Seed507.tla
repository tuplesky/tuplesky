-------------------------------- MODULE Seed507 --------------------------------
(***************************************************************************)
(* Seed 19/3/507's shape (task-d125): x decided at b0 by nodes 1 and 2;   *)
(* y decided after it by the same two. Node 2 executes both and forgets   *)
(* x. Its campaign for b2, from nodes 2 and 0, carries y at COMMIT naming  *)
(* x and leaves x out, since node 2 executed x (task-d77). Node 1         *)
(* promises b2 late and installs it: x, which b2 does not carry but names, *)
(* goes down to PRE-ACCEPT                                                  *)
(* (task-d11); y waits on it (task-d26) and is reported at COMMIT. Node   *)
(* 0's campaign for b3, from nodes 0 and 1, reads y at COMMIT and x only  *)
(* at PRE-ACCEPT. With task-d125's check off it re-proposes x, decided at *)
(* b0: NoReproposalOfDecided fails. With it on, the campaign is refused.  *)
(***************************************************************************)
EXTENDS Scripted

X == 1
Y == 2

\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Seed507 ==
    << [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Propose", v |-> 0, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 1, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Accept", v |-> 2, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Commit", v |-> 2, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Commit", v |-> 2, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Execute", v |-> 2, w |-> 0, b |-> 0, c |-> X, q |-> {}],
       [a |-> "Execute", v |-> 2, w |-> 0, b |-> 0, c |-> Y, q |-> {}],
       [a |-> "Campaign", v |-> 2, w |-> 0, b |-> 2, c |-> 0, q |-> {2, 0}],
       [a |-> "Install", v |-> 0, w |-> 0, b |-> 2, c |-> 0, q |-> {}],
       [a |-> "Report", v |-> 1, w |-> 0, b |-> 2, c |-> 0, q |-> {}],
       [a |-> "Install", v |-> 1, w |-> 0, b |-> 2, c |-> 0, q |-> {}],
       [a |-> "Campaign", v |-> 0, w |-> 0, b |-> 3, c |-> 0, q |-> {0, 1}] >>

(***************************************************************************)
(* The case #312's candidates are for: node 2, the only voter that         *)
(* executed x, is lost for good after its Sync reached nodes 0 and 1.     *)
(***************************************************************************)

\* Up to node 1's installation of b2, before any campaign of the survivors.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Lost507 == SubSeq(Seed507, 1, 14)

\* Under the installer-side rule: b2's Sync carries y at COMMIT and leaves x
\* out, so neither survivor installs it; node 0 then campaigns from both.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
NoInstall507 == SubSeq(Seed507, 1, 11) \o << [a |-> "Campaign", v |-> 0, w |-> 0, b |-> 3, c |-> 0, q |-> {0, 1}] >>

\* With task-d125's check on, no campaign of the survivors binds.
SurvivorsStall == Done => ~CanLeadAmong({0, 1})
\* The survivors can lead.
SurvivorsLead == Done => CanLeadAmong({0, 1})
\* The installer-side rule keeps both survivors off b2: node 0 promised it
\* and cannot install it, and node 1 would not once it promised.
RuleRefusesB2 == step = 12 => (~ENABLED Install(0, 2) /\ OmitsUnexecuted(1, 2))
\* The script's last campaign bound its ballot.
FinalBinds == Done => 3 \in bound
(***************************************************************************)
(* Apalache's runs of this script (spec/tla/checks.toml): its constants.  *)
(***************************************************************************)
Constants(check) ==
    /\ N = 3 /\ K = 2 /\ MaxBallot = 3 /\ Window = 1 /\ MaxRestarts = 0
    /\ CommitLinkCheck = check /\ DecideNothing = FALSE /\ CatchUp = FALSE
    /\ RefusedCampaigns = TRUE /\ InstallerRule = FALSE /\ OwnLabel = FALSE /\ CodeTails = FALSE
    /\ FixesOff = {} /\ Env = {}
    /\ Script = Seed507

CheckOff == Constants(FALSE)
CheckOn == Constants(TRUE)
=============================================================================
