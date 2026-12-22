--------------------------------- MODULE Fast ----------------------------------
(***************************************************************************)
(* Scripted histories of the fast path and the possible-fast rule         *)
(* (task-d134 step 2, part 5; Env's "fast").                               *)
(***************************************************************************)
EXTENDS Scripted

\* @type: (Str, Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
St(a, v, b, c) == [a |-> a, v |-> v, w |-> 0, b |-> b, c |-> c, q |-> {}]
\* @type: (Int, Int, Set(Int)) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Camp(v, b, q) == [a |-> "CampaignFast", v |-> v, w |-> 0, b |-> b, c |-> 0, q |-> q]

\* The fast path's steps, kept out of Scripted's `Do` as the bag's are.
FastNext ==
    /\ step <= Len(Script)
    /\ LET s == Script[step] IN
       CASE s.a = "PreAccept" -> PreAccept(s.v, s.b, s.c)
         [] s.a = "FastCommit" -> FastCommit(s.b, s.c)
         [] s.a = "CampaignFast" -> CampaignFast(s.v, s.b, s.q)
         [] OTHER -> Do(s)
    /\ step' = step + 1

FastSpec == ScriptInit /\ [][FastNext]_<<vars, step>>
\* A script here is checked to run to its end by `NotDone`, which its run
\* must violate after its other invariants held: TLC took minutes over
\* `ENABLED FastNext` at a campaign step, with the possible-fast rule.

(***************************************************************************)
(* A fast decision recovered. Node 0 proposes command 1 at b0; node 1, in  *)
(* its fast set, pre-accepts it on its own log alike, and node 0 learns it *)
(* decided fast. Node 1 campaigns for b1 from nodes 1 and 2 before any    *)
(* acceptance: only node 1's pre-acceptance holds the command. With the   *)
(* possible-fast rule the selection carries it at ACCEPT under the         *)
(* dependencies it was decided with; without it, it is re-proposed.        *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastRecovered ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("FastCommit", 0, 0, 1),
       Camp(1, 1, {1, 2}) >>

DecidedFast == step = 4 => 1 \in fastd[0]
KeptAtEnd == Done => 1 \in bound /\ kind[1][1] = K_ACC /\ edeps[1][1] = {}

(***************************************************************************)
(* A pre-acceptance that is no fast decision. Node 0 proposes 1 and then  *)
(* 2; node 1 gets 2's payload first and pre-accepts it on its own log     *)
(* (path <<2>>, no dependency), then 1's (path <<2, 1>>, depending on 2), *)
(* so neither acknowledgement is alike and nothing is decided fast. The   *)
(* selection for b1 finds 1 and 2 held alike by its one reporting member, *)
(* whose order is consistent: it adopts both in that order, which is safe *)
(* as neither was decided.                                                 *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Reordered ==
    << St("Propose", 0, 0, 1),
       St("Propose", 0, 0, 2),
       St("PreAccept", 1, 0, 2),
       St("PreAccept", 1, 0, 1),
       Camp(1, 1, {1, 2}) >>

NothingFast == Done => fastd[0] = {} /\ facks[0][1] = {} /\ facks[0][2] = {}
ReorderedEnd ==
    Done => /\ 1 \in bound
            /\ kind[1][1] = K_ACC /\ edeps[1][1] = {2}
            /\ kind[1][2] = K_ACC /\ edeps[1][2] = {}
================================================================================
