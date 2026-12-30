------------------------------ MODULE FrameTrace ------------------------------
(***************************************************************************)
(* A trace of the frame simulator checked as a behaviour of FrameLog      *)
(* (TIP-0003 phase F3). `scripts/ci/frame_trace.py` turns a run into       *)
(* `Trace`: one line for each step of a voter that changed what the model  *)
(* has of it, or said something.                                           *)
(*                                                                         *)
(* A line is the voter's (`v`), and only its own steps may lead to it:     *)
(* what `FrameLog` has of the others stays as it was. It holds the voter's *)
(* state after it (`o`) and what the voter said in it (`m`), which must be *)
(* true of the model then: an acknowledgement is a vote the model counts,  *)
(* a report is the one that the promise left, a frame is on its leader's   *)
(* log, a Sync is the one that was bound. So a vote, a report or a frame   *)
(* that leaves before the model's voter may say it has no line to stand on.*)
(*                                                                         *)
(* Two steps are this module's, since `FrameLog` has narrower ones. The    *)
(* proof (`frame_log/model.rs`) has them as they are here:                 *)
(* - A voter learns any log that is decided (`TraceLearn`). A message can  *)
(*   bring an older frontier than its sender's, and what is seen of a      *)
(*   voter can lag what it knows.                                          *)
(* - A voter promises a ballot whose candidate has given it up             *)
(*   (`TracePromise`): the candidate's message came late.                  *)
(*                                                                         *)
(* `Unchecked` is violated once the last line is reached: the trace is a   *)
(* behaviour. If TLC ends without that, it is not, and `Furthest` has      *)
(* printed the last line reached.                                          *)
(***************************************************************************)
EXTENDS FrameLog, TLC

CONSTANTS
    \* @type: Seq({v: Int, o: {p: Int, y: Int, a: Seq(Int), d: Int, t: Seq(Int), c: Int}, m: Set({k: Str, b: Int, l: Seq(Int), y: Int, m: Set(Seq(Int))}), r: Bool, h: Int});
    Trace

VARIABLES
    \* The line reached, and the steps taken since.
    \* @type: Int;
    ti,
    \* @type: Int;
    hs,
    \* Whether the voter of the next line restarted for it.
    \* @type: Bool;
    rs,
    \* The report that each promise left, by ballot and voter. `rep` has none once
    \* the ballot is bound, since nothing in `FrameLog` reads it then.
    \* @type: Int -> (Int -> {on: Bool, lab: Int, acc: Seq(Int), tail: Seq(Int)});
    reps,
    \* The ballots whose log each voter had: that of the first one, and each whose
    \* Sync it bound or installed. An empty log says nothing of itself.
    \* @type: Int -> Set(Int);
    labs

ObsOf(v) == [p |-> prom[v], y |-> lab[v], a |-> acc[v], d |-> dlen[v], t |-> tail[v], c |-> com[v]]

\* What the voter says is so. A fast vote that can no longer count is one that
\* `Counting` dropped: then its log is at least the voter's own.
Holds(v, s) ==
    CASE s.k = "campaign" -> LeaderOf(s.b) = v /\ prom[v] >= s.b
      [] s.k = "frame" -> LeaderOf(s.b) = v /\ syn[s.b].on /\ IsPrefix(s.l, plog[s.b])
      [] s.k = "accepted" -> s.b \in labs[v] /\ IsPrefix(s.l, aack[s.b][v])
      [] s.k = "ahead" -> /\ v \in FastSet(s.b) \ {LeaderOf(s.b)} /\ s.m # {}
                          /\ \A x \in s.m :
                                \/ x \in fack[s.b][v] \/ IsPrefix(x, aack[s.b][v])
                                \/ lab[v] = s.b /\ IsPrefix(x, Full(v))
      [] s.k = "decided" -> LeaderOf(s.b) = v /\ syn[s.b].on /\ IsPrefix(s.l, Committed(v))
      [] s.k = "report" ->
            LET r == reps[s.b][v]
            IN r.on /\ r.lab = s.y /\ r.acc = s.l /\ r.acc \o r.tail \in s.m
      [] s.k = "sync" -> LeaderOf(s.b) = v /\ syn[s.b].on /\ syn[s.b].log = s.l

At(l) == ObsOf(l.v) = l.o /\ (\A s \in l.m : Holds(l.v, s)) /\ rs = l.r

\* The voter learns what is decided of the log that it then has, as far as the
\* line says.
TraceLearn(v, n) ==
    /\ n > com[v]
    /\ \E b \in Ballots : \E x \in DecidedAt(b) : Len(x) >= n /\ Learn(v, Upto(x, n))
    /\ told' = [b \in Ballots |-> IF LeaderOf(b) = v /\ live'[b] /\ lab[v] = b THEN n ELSE told[b]]
    /\ UNCHANGED <<prom, lab, syn, plog, camp, rep, aack, fack, read, restarts>>

TracePromise(v, b) ==
    /\ b > prom[v] /\ dlen[v] = Len(acc[v])
    /\ LeaderOf(b) # v /\ ~camp[b] /\ ~syn[b].on /\ prom[LeaderOf(b)] >= b
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ camp' = [x \in Ballots |-> camp[x] /\ LeaderOf(x) # v]
    /\ rep' = [rep EXCEPT ![b][v] = [on |-> TRUE, lab |-> lab[v], acc |-> acc[v], tail |-> tail[v]]]
    /\ live' = [x \in Ballots |-> live[x] /\ LeaderOf(x) # v]
    /\ fack' = Counting(fack, plog, aack, live')
    /\ UNCHANGED <<lab, acc, dlen, tail, com, syn, plog, aack, told, seen, read, restarts>>

\* A step of the line's voter that may lead to the line. Commands, ballots and
\* ends are the line's own: any other would show, or lead nowhere.
Toward(l) ==
    LET v == l.v
        held == l.o.a \o l.o.t
        logs == {held} \union {s.l : s \in l.m} \union UNION {s.m : s \in l.m}
        C == UNION {In(x) : x \in logs}
        On(x) == \E y \in logs : IsPrefix(x, y)
        B == {l.o.p, l.o.y, prom[v], lab[v]} \union {s.b : s \in l.m}
    IN \/ /\ l.r /\ ~rs /\ Restart(v) /\ rs' = TRUE
       \/ /\ UNCHANGED rs
          /\ \/ \E b \in B : LeaderOf(b) = v /\
                \/ \E c \in C : On(Append(plog[b], c)) /\ Propose(b, c)
                \/ LeaderDurable(b) /\ dlen'[v] \in {l.o.d, Len(acc[v])}
                \/ Select(b)
             \/ \E b \in B, c \in C : On(Append(Full(v), c)) /\ PreAccept(v, b, c)
             \/ \E b \in B, x \in logs \union {l.o.a} : Accept(v, b, Len(x))
             \/ TraceLearn(v, l.o.c)
             \/ \E b \in B : Promise(v, b) \/ TracePromise(v, b) \/ Install(v, b)

\* What the step's promise reports, if it is one.
Reports(v) ==
    LET b == prom'[v]
    IN reps' = IF b = prom[v] THEN reps
               ELSE [reps EXCEPT ![b][v] =
                        [on |-> TRUE, lab |-> ReportLabel(v), acc |-> acc[v], tail |-> tail[v]]]

TraceInit == Init /\ ti = 0 /\ hs = 0 /\ rs = FALSE /\ reps = rep
             /\ labs = [v \in Voters |-> {lab[v]}]

TraceNext ==
    /\ ti < Len(Trace)
    /\ LET l == Trace[ti + 1] IN
       IF At(l) THEN ti' = ti + 1 /\ hs' = 0 /\ rs' = FALSE /\ UNCHANGED <<vars, reps, labs>>
       ELSE hs < l.h /\ hs' = hs + 1 /\ ti' = ti /\ Toward(l) /\ Reports(l.v)
            /\ labs' = [labs EXCEPT ![l.v] = @ \union {lab'[l.v]}]

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, ti, hs, rs, reps, labs>>

\* The steps taken so far tell no two states apart.
TraceView == <<vars, ti, rs, reps, labs>>

Unchecked == ti < Len(Trace)

\* Prints each line first reached, so a refused trace shows where.
Furthest == IF ti > TLCGet(1) THEN TLCSet(1, ti) /\ PrintT(<<"reached", ti>>) ELSE TRUE

ASSUME TLCSet(1, 0)
===============================================================================
