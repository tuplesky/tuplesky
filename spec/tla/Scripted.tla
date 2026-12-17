-------------------------------- MODULE Scripted --------------------------------
(***************************************************************************)
(* A history of Recovery, given as a script of its actions: each step     *)
(* must be enabled where the script takes it. The configurations in       *)
(* spec/tla/witness/ run one script each (seeds 19/3/507 and 19/3/2564's  *)
(* shape, and the residual's candidates); README.md says what each must    *)
(* show.                                                                   *)
(***************************************************************************)
EXTENDS Recovery

CONSTANT
    \* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
    Script

VARIABLE
    \* @type: Int;
    step

\* @type: {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)} => Bool;
Do(s) ==
    CASE s.a = "Propose" -> Propose(s.c)
      [] s.a = "Accept" -> Accept(s.v, s.b, s.c)
      [] s.a = "Commit" -> Commit(s.v, s.b, s.c)
      [] s.a = "Execute" -> Execute(s.v, s.c)
      [] s.a = "CatchUp" -> CatchUpStep(s.v, s.w)
      [] s.a = "Restart" -> Restart(s.v)
      \* A crash that keeps the first s.c executions (Env's "storage").
      [] s.a = "Crash" -> RestartKeeping(s.v, s.c)
      [] s.a = "Durable" -> ExecDurable(s.v)
      [] s.a = "Campaign" -> CampaignFrom(s.v, s.b, s.q)
      [] s.a = "Report" -> LateReport(s.v, s.b)
      [] s.a = "Install" -> Install(s.v, s.b)
      [] s.a = "InstallEntry" -> InstallEntry(s.v, s.c)

ScriptInit == Init /\ step = 1

ScriptNext ==
    /\ step <= Len(Script)
    /\ Do(Script[step])
    /\ step' = step + 1

ScriptSpec == ScriptInit /\ [][ScriptNext]_<<vars, step>>

Done == step > Len(Script)

\* Checked as invariants: TLC reports the first that fails.
\* The script ran to its end (fails once it has: the run is complete).
NotDone == ~Done
\* The script got stuck before its end.
Stuck == ~Done /\ ~ENABLED ScriptNext
NeverStuck == ~Stuck
\* The script's last campaign was refused by task-d125's check.
RefusedAtEnd == Done => commitLinkRefusals > 0
\* What a witness run with task-d125's check on must keep (Apalache takes
\* one invariant a run).
SafeAndRefused == Safety /\ RefusedAtEnd
=============================================================================
