------------------------------ MODULE TraceCheck ------------------------------
(***************************************************************************)
(* A protocol_sim trace checked as a behaviour of the model (task-d135).  *)
(*                                                                         *)
(* `scripts/ci/sim_trace.py` turns a run's trace into `Trace`: what the   *)
(* model sees of each voter after each transition that changed it, its    *)
(* promise and synchronized ballot, its executed order and how much of it *)
(* is durable, and its records below execution with their phase and       *)
(* dependencies. The model must reach each line in turn. Between two      *)
(* lines it may take a few steps that reach neither (`Steps[i].h`, two    *)
(* more than the records and executions the line changes): steps the code *)
(* takes in one transition (a leader's proposal is its acceptance too, a  *)
(* Sync installs several entries), and steps no voter's view shows (a     *)
(* fast learning). A voter the line leaves as it was stays as it was.     *)
(* A voter restarts only where the run crashed it: `Steps[i].r` counts    *)
(* each voter's crashes up to the next line, and every one is spent by    *)
(* then (`rs`). A voter down on a line, crashed before it and not booted  *)
(* yet (`Steps[i].d`), takes no step until its restart, which can come    *)
(* lines later (Astra on #441, rounds 6 and 7).                            *)
(*                                                                         *)
(* The model's walks are unrolled for at most four commands (`KBound`),   *)
(* so sim_trace.py takes traces of at most four commands.                 *)
(*                                                                         *)
(* `Unchecked` is violated once the last line is reached: the trace is a  *)
(* behaviour. If TLC ends with no violation, it is not, and `Furthest`    *)
(* has printed the last line reached.                                     *)
(***************************************************************************)
EXTENDS Recovery

CONSTANTS
    \* @type: Seq(Int -> {p: Int, y: Int, x: Seq(Int), d: Int, r: Set(<<Int, Int, Set(Int)>>)});
    Trace,
    \* @type: Seq({v: Set(Int), c: Set(Int), b: Set(Int), h: Int, r: Int -> Int, d: Set(Int), s: Int -> Int, k: Set(Int)});
    Steps

VARIABLES
    \* @type: Int;
    ti,
    \* @type: Int;
    hs,
    \* Each voter's restarts so far.
    \* @type: Int -> Int;
    rs

\* Only a voter that crashes soon after the line (`Steps[i].k`, within
\* sim_trace.py's PENDING_STEPS) holds an acceptance in memory on the way
\* to it; any other's are durable at once.
TracePends(v) == ti < Len(Trace) /\ v \in Steps[ti].k

\* A voter's view: records executed here are seen in the order only.
ObsOf(v) ==
    LET e == ExecSet(v) IN
    [p |-> prom[v], y |-> sync[v], x |-> exec[v], d |-> dur[v],
     r |-> {<<c, rec[v][c].ph, rec[v][c].deps>> :
              c \in {d \in Cmds \ e : rec[v][d].ph # NONE}}]

Obs == [v \in Voters |-> ObsOf(v)]

TraceInit == Init /\ ti = 1 /\ hs = 0 /\ rs = [v \in Voters |-> 0] /\ Obs = Trace[1]

\* The steps that may lead from line i to the next: those of the voters
\* the next line changes (`Steps[i].v`), on the commands it changes there
\* (`.c`), at the ballots those voters are promised or synchronized at on
\* either line (`.b`); and the steps of a campaign, and a fast learning, at
\* those ballots. Any other step would change a voter the line leaves as
\* it was. sim_trace.py computes `Steps` from the trace.
Toward(i) ==
    LET V1 == Steps[i].v
        C1 == Steps[i].c
        B1 == Steps[i].b
    IN \/ \E v \in Voters : /\ rs[v] < Steps[i].r[v]
                        /\ Restart(v)
                        /\ rs' = [rs EXCEPT ![v] = @ + 1]
       \/ /\ UNCHANGED rs
          /\ \/ \E c \in C1 : Propose(c)
             \/ \E v \in V1, b \in B1, c \in C1 : \/ Accept(v, b, c)
                                                \/ Commit(v, b, c)
                                                \/ PreAccept(v, b, c)
             \/ \E v \in V1, c \in C1 : Execute(v, c)
             \* An entry installed over a record alike shows in no view.
             \/ \E v \in Voters, c \in Cmds : InstallEntry(v, c)
             \/ \E v \in V1 : ExecDurable(v)
             \* An acceptance's durability shows in no view.
             \/ \E v \in Voters, b \in B1, c \in Cmds : AcceptDurable(v, b, c)
             \* A window batch's durability shows in no view.
             \/ \E v \in Voters : WindowDurable(v)
             \* A catch-up install can leave the view as it was (a COMMIT the
             \* voter held already, written in the window's batch): any
             \* voter, as `TraceNext` keeps every view outside V1 (Astra on
             \* #441, round 5).
             \/ \E v, w \in Voters : CatchUpStep(v, w)
             \/ \E v \in Voters, b \in B1 : Campaign(v, b)
             \/ \E v \in V1, w \in Voters, b \in B1 : Promise(v, w, b)
             \* A report sent shows in no view.
             \/ \E v \in Voters : Report(v)
             \/ \E v \in Voters, b \in B1, Q \in SUBSET Voters : Select(v, b, Q)
             \/ \E v \in V1, b \in B1 : LateReport(v, b) \/ Install(v, b)
             \/ \E b \in B1, c \in C1 : FastCommit(b, c)
          \* A voter down on the line changes nothing until it restarts, in
          \* this step or a later one, and no page or durable write reaches
          \* it (`.s`: each voter's restarts by the line; Astra on #441,
          \* rounds 6 and 7).
          /\ \A v \in Steps[i].d :
                rs[v] = Steps[i].s[v] =>
                   /\ rec'[v] = rec[v] /\ exec'[v] = exec[v] /\ dur'[v] = dur[v]
                   /\ prom'[v] = prom[v] /\ sync'[v] = sync[v] /\ cwin'[v] = cwin[v]
                   \* Its journal is gone with it: no batch of it becomes
                   \* durable (Astra on #456).
                   /\ unack'[v] = unack[v]
                   /\ \A b \in Ballots : rep'[b][v] = rep[b][v]

\* A command's phase on a line: executed (4) once in the order, else its
\* record's phase, NONE if it has none; and its record's dependencies.
PhOn(o, c) ==
    IF \E i \in DOMAIN o.x : o.x[i] = c THEN 4
    ELSE IF \E t \in o.r : t[1] = c THEN (CHOOSE t \in o.r : t[1] = c)[2] ELSE NONE
DepsOn(o, c) == IF \E t \in o.r : t[1] = c THEN (CHOOSE t \in o.r : t[1] = c)[3] ELSE {}

Within(a, lo, hi) == (lo <= a /\ a <= hi) \/ (hi <= a /\ a <= lo)
Prefix(s, t) == Len(s) <= Len(t) /\ SubSeq(t, 1, Len(s)) = s

\* A view on the way from one line to the next: each ballot and count
\* between the two, the order between them, each command the next line
\* changes between its two records (any dependencies on the way, its
\* phase between), and every other record as it was.
OnTheWay(m, o, n, cs) ==
    /\ Within(m.p, o.p, n.p) /\ Within(m.y, o.y, n.y) /\ Within(m.d, o.d, n.d)
    /\ \/ Prefix(o.x, m.x) /\ Prefix(m.x, n.x)
       \/ Prefix(n.x, m.x) /\ Prefix(m.x, o.x)
    /\ \A c \in cs : /\ Within(PhOn(m, c), PhOn(o, c), PhOn(n, c))
                     /\ PhOn(m, c) \in {PhOn(o, c), PhOn(n, c)} =>
                           DepsOn(m, c) \in {DepsOn(o, c), DepsOn(n, c)}
    /\ {t \in m.r : t[1] \notin cs} = {t \in o.r : t[1] \notin cs}

TraceNext ==
    /\ ti < Len(Trace)
    /\ Toward(ti)
    \* The next line, once every crash up to it is spent: a boot that
    \* changed nothing may need a hidden step before its restart (Astra on
    \* #441, round 3).
    /\ IF Obs' = Trace[ti + 1] /\ rs' = Steps[ti].r
       THEN ti' = ti + 1 /\ hs' = 0
       ELSE /\ hs < Steps[ti].h
            /\ hs' = hs + 1
            /\ ti' = ti
            /\ \A v \in Voters :
                  IF v \in Steps[ti].v
                  THEN OnTheWay(ObsOf(v)', Trace[ti][v], Trace[ti + 1][v], Steps[ti].c)
                  ELSE ObsOf(v)' = Trace[ti][v]

\* What a check tells states apart by (its VIEW): the saved reports of an
\* unbound ballot only while a voter is at it or its candidate can still
\* promise it, the only times a step reads them (`Select`, `Report`,
\* `RestartKeeping`). States that differ in a dead campaign's reports
\* alone are one, which keeps the search from doubling with every old
\* campaign. A behaviour found is still one of the model: TLC walks the
\* state it kept.
\* A ballot's acknowledgements and fast decisions likewise only while a
\* voter is promised or synchronized at it, holds an acceptance of it not
\* durable yet (`Commit`, `Accept`'s `Reached`, `AcceptDurable`,
\* `FastCommit`), or, bound, can still promise it late and install it
\* (`LateReport`, `Install`; Astra on #456), and a voter's cut only at its
\* promise (`Install`).
LiveB == {b \in Ballots : \E v \in Voters : \/ prom[v] = b \/ sync[v] = b
                                          \/ (b \in bound /\ prom[v] < b /\ v # LeaderOf(b))
                                          \/ \E c \in Cmds : unack[v][c].on /\ unack[v][c].b = b}
LiveAcc == [b \in LiveB |-> accepted[b]]
LiveFastd == [b \in LiveB |-> fastd[b]]
LiveCut == [v \in Voters |-> cut[v][prom[v]]]
LiveRep == [b \in {x \in Ballots : /\ x \notin bound
                                   /\ \/ \E v \in Voters : prom[v] = x
                                      \/ prom[LeaderOf(x)] < x} |-> rep[b]]
TraceView ==
    <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
      pnothing, LiveAcc, bound, kind, edeps, reporters, LiveCut, tail, submitted,
      restarts, commitLinkRefusals, incompatible,
      <<dur, seen, deposed, sentEarly, ready, caught, prior, LiveRep,
        <<rpath, plog, ktail, ppath, pseq, facks, LiveFastd, epath, priorPath, cwin, due, unack, pdone>>,
        wipeVars, rd, rprop>>,
      ti, hs, rs>>

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, ti, hs, rs>>

Unchecked == ti < Len(Trace)

\* Prints each line first reached, so a refused trace shows where.
Furthest ==
    IF ti > TLCGet(1) THEN TLCSet(1, ti) /\ PrintT(<<"reached", ti>>) ELSE TRUE

ASSUME TLCSet(1, 1)
================================================================================
