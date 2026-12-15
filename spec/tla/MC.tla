------------------------------------ MODULE MC ------------------------------------
(***************************************************************************)
(* TLC's bound on Recovery: every behaviour of at most MaxDepth steps.    *)
(* The configurations MC-*.cfg set the constants; README.md lists them    *)
(* with their run times.                                                   *)
(***************************************************************************)
EXTENDS Recovery, TLC

CONSTANT MaxDepth

DepthBound == TLCGet("level") <= MaxDepth
=============================================================================
