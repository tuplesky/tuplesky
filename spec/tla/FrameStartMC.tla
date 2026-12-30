----------------------------- MODULE FrameStartMC -----------------------------
(***************************************************************************)
(* TLC's instance of FrameStart: commands are model values, alike under    *)
(* any renaming. A run that holds has searched every state.                *)
(***************************************************************************)
EXTENDS FrameStart

CONSTANTS c1, c2, c3

Symmetry == Permutations(Cmds)

\* Constraints that lead a run with a broken rule to its history. Ballot 1 goes by
\* frame and the others by command, nobody restarts, and only ballots 0 and 1
\* propose.
OneFrameBallot ==
    /\ \A b \in Ballots : kind[b] \in {"none", IF b = 1 THEN "frame" ELSE "cmd"}
    /\ \A b \in Ballots : b > 1 => plog[b] = slog[b]

\* Five voters, and a late candidate: ballot 1's candidate has a command that
\* only it and ballot 0's leader hold, and ballot 2 decides another one without
\* those two. At three voters nobody is left to install such a Sync: whoever is
\* not in the later majority is its candidate.
LateCandidate ==
    /\ \A b \in Ballots : kind[b] \in {"none", IF b = 1 THEN "frame" ELSE "cmd"}
    /\ prom[4] # 1 /\ plog[1] = slog[1]
    /\ \A v \in {0, 1} : prom[v] < 2
    /\ \A v \in {2, 3, 4} : vote[0][v] = {} /\ lab[v] # 1
===============================================================================
