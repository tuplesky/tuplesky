----------------------------- MODULE FrameStartMC -----------------------------
(***************************************************************************)
(* TLC's instance of FrameStart: commands are model values, alike under    *)
(* any renaming. A run that holds has searched every state.                *)
(***************************************************************************)
EXTENDS FrameStart

CONSTANTS c1, c2, c3

Symmetry == Permutations(Cmds)

\* An entry that was accepted and depends on a command proposed again comes after
\* it, on the layout itself: with that alone, and with an entry `a` that depends on
\* neither. The code met it in its simulator (task-d34). No history of the model
\* stands for it, since the model accepts in any order, and the code only after
\* what a command depends on. (TLC calls an invariant violated only if it reads
\* the state, so this one reads a ballot's kind.)
LayoutCases ==
    \A a, r, x \in Cmds : kind[0] = "cmd" /\ Cardinality({a, r, x}) = 3 =>
        /\ Layouts(<<>>, {<<x, r>>}, {r}) = {<<r, x>>}
        /\ Layouts(<<a>>, {<<x, r>>}, {r}) = {<<r, x>>}
        /\ Layouts(<<>>, {<<a, Nil>>, <<x, r>>}, {r}) = {<<a, r, x>>}

\* Constraints that lead a run with a broken rule to its history. Ballot 1 goes by
\* frame and the others by command, nobody restarts, and only ballots 0 and 1
\* propose.
OneFrameBallot ==
    /\ \A b \in Ballots : kind[b] \in {"none", IF b = 1 THEN "frame" ELSE "cmd"}
    /\ \A b \in Ballots : b > 1 => plog[b] = slog[b]

\* Five voters, a late candidate, and any kinds of ballot: ballot 1's candidate has a
\* command that only it and ballot 0's leader hold, and ballot 2 decides another one
\* without those two. At three voters nobody is left to install such a Sync: whoever is
\* not in the later majority is its candidate.
LateCandidate ==
    /\ prom[4] # 1 /\ plog[1] = slog[1]
    /\ \A v \in {0, 1} : prom[v] < 2
    /\ \A v \in {2, 3, 4} : vote[0][v] = {} /\ lab[v] # 1
===============================================================================
