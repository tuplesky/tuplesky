------------------------------ MODULE FrameLogMC ------------------------------
(***************************************************************************)
(* TLC's instance of FrameLog: commands are model values, alike under any *)
(* renaming. Nothing bounds the depth: a run that holds has searched every *)
(* state its constants allow.                                              *)
(***************************************************************************)
EXTENDS FrameLog, TLC

CONSTANTS
    \* @type: Int;
    c1,
    \* @type: Int;
    c2,
    \* @type: Int;
    c3

Symmetry == Permutations(Cmds)
\* For a configuration to put in place of what FrameLog defines as FALSE.
Yes == TRUE
\* The same for its `Ends`. That command is not like the others then.
TheEnds == {c1}

\* A witness that a fast vote outlives the proposal it disagreed with: ballot
\* 0's leader restarts before a row of its own is durable, and only while a
\* follower's tail disagrees with its log. That it then proposes what the
\* follower voted for is a decision, before any follower takes a frame (Astra on
\* #490). TLC checks the invariant in a state that a constraint cuts off too, so
\* neither cut may leave a decision there.
LosesAnotherProposal ==
    IF restarts' = 0 THEN aack'[0][LeaderOf(0)] = Empty
    ELSE restarts = 1 \/ \E v \in Voters : tail[v] # Empty /\ ~Comparable(tail[v], plog[0])
NoVoteCountsAfterReboot ==
    ~(/\ restarts = 1 /\ \A v \in Voters \ {LeaderOf(0)} : aack[0][v] = Empty
      /\ \E c \in Cmds : <<c>> \in DecidedAt(0))
===============================================================================
