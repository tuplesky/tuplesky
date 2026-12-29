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
===============================================================================
