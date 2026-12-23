--------------------------------- MODULE Wipe ----------------------------------
(***************************************************************************)
(* Scripted histories of a voter wiped and started again under its own   *)
(* identity, which design Section 5.4 rules out, and of the peer store    *)
(* (`peer_store.rs`, task-d121) that refuses what it can see of one       *)
(* (task-d134 step 2, part 6; Env's "wipe").                               *)
(***************************************************************************)
EXTENDS Scripted

\* @type: (Str, Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
St(a, v, b, c) == [a |-> a, v |-> v, w |-> 0, b |-> b, c |-> c, q |-> {}]
\* @type: (Int, Int, Set(Int)) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Camp(v, b, q) == [a |-> "Campaign", v |-> v, w |-> 0, b |-> b, c |-> 0, q |-> q]

\* The wipe, kept out of Scripted's `Do` as the bag's steps are.
WipeNext ==
    /\ step <= Len(Script)
    /\ LET s == Script[step] IN
       IF s.a = "Wipe" THEN WipeVoter(s.v) ELSE Do(s)
    /\ step' = step + 1

WipeSpec == ScriptInit /\ [][WipeNext]_<<vars, step>>
WipeNeverStuck == Done \/ ENABLED WipeNext

(***************************************************************************)
(* Command 1 is decided at b1 by nodes 1 and 0, and node 1 executes it.  *)
(* Node 0 is then wiped. Node 2 campaigns for b2 from nodes 0 and 2,      *)
(* neither of which now holds 1: b2 binds without it, proposes command 2  *)
(* with no dependency, and node 2 executes 2 where node 1 executed 1.     *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
LostAfterB2 ==
    << Camp(2, 2, {0, 2}),
       St("Install", 2, 2, 0),
       St("Install", 0, 2, 0),
       St("Propose", 0, 0, 2),
       St("Accept", 2, 2, 2),
       St("Accept", 0, 2, 2),
       St("Commit", 2, 2, 2),
       St("Execute", 2, 0, 2) >>

\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
DecidedAtB1 ==
    << St("Propose", 0, 0, 1),
       St("Accept", 1, 1, 1),
       St("Accept", 0, 1, 1),
       St("Commit", 1, 1, 1),
       St("Execute", 1, 0, 1) >>

\* Node 2 learns node 0's store from b1's Sync, which counted it.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SeenReporter ==
    << Camp(1, 1, {0, 1}),
       St("Report", 2, 1, 0),
       St("Install", 1, 1, 0),
       St("Install", 0, 1, 0),
       St("Install", 2, 1, 0) >>
    \o DecidedAtB1
    \o << St("Wipe", 0, 0, 0) >>

\* With the peer store, node 2 refuses node 0's report from its new store.
WipeReporterOn == SeenReporter
\* Without it ("peers" in FixesOff), b2 loses command 1.
WipeReporterOff == SeenReporter \o LostAfterB2
ReporterRefused == Done => ~ENABLED CampaignFrom(2, 2, {0, 2})

\* The wiped reporter still installs b1 late (Astra on #434): node 1
\* refuses its reply's new store and keeps its row, but the Sync came with
\* the NewLeader.
LateInstall == SeenReporter \o << St("Report", 0, 1, 0), St("Install", 0, 1, 0) >>
LateInstalled == Done => /\ sync[0] = 1 /\ peerRow[1][0] = 0 /\ gen[0] = 1
                        /\ ~ENABLED CampaignFrom(2, 2, {0, 2})

\* A wiped leader neither binds its bound ballot again nor resumes it by a
\* late report to itself (Astra on #434): b1, bound by nodes 0 and 1, has
\* command 1 accepted by both when node 1 is wiped.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
WipedLeader ==
    << Camp(1, 1, {0, 1}),
       St("Install", 1, 1, 0),
       St("Install", 0, 1, 0),
       St("Propose", 0, 0, 1),
       St("Accept", 1, 1, 1),
       St("Accept", 0, 1, 1),
       St("Wipe", 1, 0, 0) >>
WipedLeaderEnd == Done => /\ ~ENABLED CampaignFrom(1, 1, {1, 2})
                          /\ ~ENABLED LateReport(1, 1)
                          /\ accepted[1][1] = {0, 1} /\ 1 \in propd[1]

\* The genesis leader wiped comes back to b0 with an empty table: its next
\* proposal depends on nothing (Astra on #434).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
GenesisWipe ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Wipe", 0, 0, 0),
       St("Propose", 0, 0, 2) >>
GenesisWipeEnd == Done => /\ pdeps[0][2] = {} /\ accepted[0][1] = {0}

\* First contact: node 2 never heard of node 0 before the wipe, so it has
\* no row to refuse by, and b2 loses command 1 with the peer store on.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FirstContact ==
    << Camp(1, 1, {0, 1}),
       St("Install", 1, 1, 0),
       St("Install", 0, 1, 0) >>
    \o DecidedAtB1
    \o << St("Wipe", 0, 0, 0) >>
    \o LostAfterB2

(***************************************************************************)
(* The candidate wiped (C4). Command 1 is decided at b1 by nodes 1 and 2; *)
(* node 0 installed b1's Sync before it, learning node 2's store. Node 2  *)
(* is wiped and campaigns for b2 from nodes 0 and 2, counting its own     *)
(* empty report. Node 0 refuses its `NewLeader`; without the peer store   *)
(* b2 loses command 1.                                                     *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SeenCandidate ==
    << Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Install", 2, 1, 0),
       St("Report", 0, 1, 0),
       St("Install", 0, 1, 0),
       St("Propose", 0, 0, 1),
       St("Accept", 1, 1, 1),
       St("Accept", 2, 1, 1),
       St("Commit", 1, 1, 1),
       St("Execute", 1, 0, 1),
       St("Wipe", 2, 0, 0) >>
WipeCandidateOn == SeenCandidate
WipeCandidateOff == SeenCandidate \o LostAfterB2
CandidateRefused == Done => ~ENABLED CampaignFrom(2, 2, {0, 2})
================================================================================
