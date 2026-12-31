------------------------------ MODULE FrameStart ------------------------------
(***************************************************************************)
(* The first frame ballot (TIP-0003, Section 7): how a domain that decided *)
(* command by command goes over to one log, while some leaders already     *)
(* lead by frame and others do not. docs/tip-0003-perf2.md is the design.  *)
(* README.md says what the model keeps and leaves out.                     *)
(*                                                                         *)
(* All commands conflict, so a per-command ballot orders them too: each    *)
(* depends on the one proposed before it. A voter accepts them one by one, *)
(* in any order, and a decision is of a command with its dependency.       *)
(*                                                                         *)
(* Logs hold what was executed before the start as well. The code does not *)
(* have those commands in its log, and compares nothing there: neither do  *)
(* the steps here. Each voter's log begins with what it executed itself.   *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    N, Cmds,
    \* No command: what the first one depends on.
    Nil,
    MaxBallot, MaxRestarts,
    \* Rules left out or replaced, for the runs that must fail.
    Broken

Voters == 0..(N - 1)
Ballots == 0..MaxBallot
Maj == N \div 2 + 1
LeaderOf(b) == b % N

VARIABLES
    \* The highest ballot v promised, and the one whose Sync it installed last.
    prom, lab,
    \* What v executed, in order, and how much of that no crash takes back.
    exe, dex,
    \* v's per-command records: what it accepted at its label, each with its
    \* dependency; what it holds undecided from below; and what it knows to be
    \* committed, learned from the votes or
    \* pulled from a voter that executed it.
    acc, kno, com,
    \* v's log, if its label is a frame ballot.
    log,
    \* A ballot's kind ("none" until its Sync is bound), its start, its Sync's
    \* order, the commands of it that are selected entries (of a first frame ballot
    \* `Carried`, for a witness alone), and the leader's order.
    kind, st, slog, ent, plog,
    live, camp, rep,
    \* The votes: the commands a voter accepted at a per-command ballot, and
    \* the log it acknowledged at a frame ballot.
    vote, aack,
    \* The voters that installed a ballot's Sync, its leader included: a Sync may be
    \* empty, and says nothing in the votes then.
    inst,
    restarts

vars == <<prom, lab, exe, dex, acc, kno, com, log, kind, st, slog, ent, plog,
          live, camp, rep, vote, aack, inst, restarts>>

Empty == <<>>
NoRep == [on |-> FALSE, lab |-> 0, exe |-> Empty, acc |-> {}, kno |-> {}, com |-> {}, log |-> Empty]

----------------------------------------------------------------------------
Upto(l, n) == SubSeq(l, 1, n)
Past(l, n) == SubSeq(l, n + 1, Len(l))
IsPrefix(a, b) == Len(a) <= Len(b) /\ Upto(b, Len(a)) = a
Comparable(a, b) == IsPrefix(a, b) \/ IsPrefix(b, a)
Longest(S) == CHOOSE x \in S : \A y \in S : Len(y) <= Len(x)
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
In(l) == {l[i] : i \in DOMAIN l}
LastOf(l) == IF l = Empty THEN Nil ELSE l[Len(l)]
\* What c depends on in the order l.
Before(l, c) == LET i == CHOOSE i \in DOMAIN l : l[i] = c IN IF i = 1 THEN Nil ELSE l[i - 1]
\* A record: a command and its dependency.
Rec(l, c) == <<c, Before(l, c)>>
Of(R) == {r[1] : r \in R}
Orders(S) == {p \in [1..Cardinality(S) -> S] : \A i, j \in DOMAIN p : p[i] = p[j] => i = j}

Follows(v, b) == lab[v] = b /\ prom[v] = b
Leads(b) == live[b] /\ Follows(LeaderOf(b), b)

\* Decided at a per-command ballot: a command with its dependency.
DecidedCmds(b) ==
    IF kind[b] # "cmd" THEN {}
    ELSE {Rec(plog[b], c) : c \in {c \in In(plog[b]) :
            Cardinality({v \in Voters : c \in vote[b][v]}) >= Maj}}
\* Decided at a frame ballot: the longest log that a majority holds.
DecidedLog(b) ==
    LET held(n) == Cardinality({v \in Voters : IsPrefix(Upto(plog[b], n), aack[b][v])}) >= Maj
    IN IF kind[b] # "frame" THEN Empty
       ELSE Upto(plog[b], Max({0} \union {n \in 1..Len(plog[b]) : held(n)}))

Init ==
    /\ prom = [v \in Voters |-> 0]
    /\ lab = [v \in Voters |-> 0]
    /\ exe = [v \in Voters |-> Empty]
    /\ dex = [v \in Voters |-> 0]
    /\ acc = [v \in Voters |-> {}]
    /\ kno = [v \in Voters |-> {}]
    /\ com = [v \in Voters |-> {}]
    /\ log = [v \in Voters |-> Empty]
    /\ kind = [b \in Ballots |-> IF b = 0 THEN "cmd" ELSE "none"]
    /\ st = [b \in Ballots |-> 0]
    /\ slog = [b \in Ballots |-> Empty]
    /\ ent = [b \in Ballots |-> {}]
    /\ plog = [b \in Ballots |-> Empty]
    /\ live = [b \in Ballots |-> b = 0]
    /\ camp = [b \in Ballots |-> FALSE]
    /\ rep = [b \in Ballots |-> [v \in Voters |-> NoRep]]
    /\ vote = [b \in Ballots |-> [v \in Voters |-> {}]]
    /\ aack = [b \in Ballots |-> [v \in Voters |-> Empty]]
    /\ inst = [b \in Ballots |-> IF b = 0 THEN Voters ELSE {}]
    /\ restarts = 0

----------------------------------------------------------------------------
(* Both kinds of ballot *)

Propose(b, c) ==
    LET l == LeaderOf(b)
        p == Append(plog[b], c)
    IN
    /\ Leads(b) /\ c \notin In(plog[b]) \union In(exe[l])
    /\ plog' = [plog EXCEPT ![b] = p]
    /\ IF kind[b] = "cmd"
       THEN /\ acc' = [acc EXCEPT ![l] = @ \union {Rec(p, c)}]
            /\ kno' = [kno EXCEPT ![l] = @ \ {c}]
            /\ vote' = [vote EXCEPT ![b][l] = @ \union {c}]
            /\ UNCHANGED <<log, aack, inst>>
       ELSE /\ log' = [log EXCEPT ![l] = p]
            /\ aack' = [aack EXCEPT ![b][l] = p]
            /\ UNCHANGED <<acc, kno, vote, inst>>
    /\ UNCHANGED <<prom, lab, exe, dex, com, kind, st, slog, ent, live, camp, rep, inst, restarts>>

\* v takes the next commands that another voter executed, from its own position. In
\* a frame ballot it executes them as it takes them.
CatchUp(v, w) ==
    /\ kind[lab[v]] = "frame" /\ Len(exe[w]) > Len(exe[v])
    /\ LET e == exe[v] \o Past(exe[w], Len(exe[v])) IN
       /\ exe' = [exe EXCEPT ![v] = e]
       /\ log' = [log EXCEPT ![v] = IF IsPrefix(e, @) THEN @ ELSE e]
       \* A leader that learns of an order its own does not begin with was deposed.
       /\ live' = [b \in Ballots |-> live[b] /\ ~(LeaderOf(b) = v /\ ~IsPrefix(e, plog[b]))]
    /\ UNCHANGED <<prom, lab, dex, acc, kno, com, kind, st, slog, ent, plog, camp, rep, vote, aack, inst, restarts>>

\* In a per-command ballot v writes what it pulled as commits, and executes it later
\* (`ExecuteCmd`). It may report in between.
Pull(v, w) ==
    LET got == {Rec(exe[w], c) : c \in In(exe[w]) \ (In(exe[v]) \union Of(com[v]))} IN
    /\ kind[lab[v]] = "cmd" /\ got # {}
    /\ com' = [com EXCEPT ![v] = @ \union got]
    /\ UNCHANGED <<prom, lab, exe, dex, acc, kno, log, kind, st, slog, ent, plog, live, camp, rep, vote, aack, inst, restarts>>

\* Nobody reads the reports of a campaign that ended: leaving them out only makes
\* fewer states.
Campaigning(r, on) == [b \in Ballots |-> IF on[b] THEN r[b] ELSE [v \in Voters |-> NoRep]]

Promise(v, b) ==
    /\ b > prom[v]
    /\ v = LeaderOf(b) \/ camp[b] \/ kind[b] # "none"
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ camp' = [x \in Ballots |-> IF x = b /\ v = LeaderOf(b) THEN TRUE ELSE camp[x] /\ LeaderOf(x) # v]
    /\ live' = [x \in Ballots |-> live[x] /\ LeaderOf(x) # v]
    /\ rep' = IF kind[b] # "none" THEN Campaigning(rep, camp')
              ELSE [Campaigning(rep, camp') EXCEPT ![b][v] =
                [on |-> TRUE, lab |-> lab[v], exe |-> exe[v],
                 \* Not what it executed: it no longer has those records. A commit
                 \* stands for its record.
                 \* "commit-unreported" says of a commit only that it was accepted.
                 acc |-> {r \in acc[v] : r[1] \notin In(exe[v]) /\
                            (r[1] \notin Of(com[v]) \/ "commit-unreported" \in Broken)},
                 kno |-> kno[v] \ (In(exe[v]) \union Of(com[v])),
                 com |-> IF "commit-unreported" \in Broken THEN {}
                         ELSE {r \in com[v] : r[1] \notin In(exe[v])},
                 log |-> log[v]]]
    /\ UNCHANGED <<lab, exe, dex, acc, kno, com, log, kind, st, slog, ent, plog, vote, aack, inst, restarts>>

\* v loses the executions that were in memory only. What it knew committed is
\* durable where it pulled it, and not where it heard of it: it may lose that too,
\* and has what it accepted then.
Restart(v) ==
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ \E n \in dex[v]..Len(exe[v]) :
        /\ exe' = [exe EXCEPT ![v] = Upto(@, n)]
        /\ dex' = [dex EXCEPT ![v] = n]
    /\ \E kept \in {{}, com[v]} : com' = [com EXCEPT ![v] = kept]
    /\ live' = [b \in Ballots |-> live[b] /\ LeaderOf(b) # v]
    /\ camp' = [b \in Ballots |-> camp[b] /\ LeaderOf(b) # v]
    /\ rep' = Campaigning(rep, camp')
    /\ UNCHANGED <<prom, lab, acc, kno, log, kind, st, slog, ent, plog, vote, aack, inst>>

----------------------------------------------------------------------------
(* Per-command ballots *)

\* A voter takes no record that contradicts a commit it holds.
Agrees(v, R) == \A x \in R, y \in com[v] : x[1] = y[1] => x = y

AcceptCmd(v, b, c) ==
    /\ kind[b] = "cmd" /\ Follows(v, b) /\ v # LeaderOf(b)
    /\ c \in In(plog[b]) \ vote[b][v] /\ Agrees(v, {Rec(plog[b], c)})
    /\ acc' = [acc EXCEPT ![v] = {r \in @ : r[1] # c} \union {Rec(plog[b], c)}]
    /\ kno' = [kno EXCEPT ![v] = @ \ {c}]
    /\ vote' = [vote EXCEPT ![b][v] = @ \union {c}]
    /\ UNCHANGED <<prom, lab, exe, dex, com, log, kind, st, slog, ent, plog, live, camp, rep, aack, inst, restarts>>

\* v learns a commit that it cannot execute yet.
CommitCmd(v, r) ==
    /\ r \in acc[v] \ com[v] /\ r[1] \notin In(exe[v]) /\ r[2] # LastOf(exe[v])
    /\ r \in DecidedCmds(lab[v])
    /\ com' = [com EXCEPT ![v] = @ \union {r}]
    /\ UNCHANGED <<prom, lab, exe, dex, acc, kno, log, kind, st, slog, ent, plog, live, camp, rep, vote, aack, inst, restarts>>

ExecuteCmd(v, r) ==
    /\ r[1] \notin In(exe[v]) /\ r[2] = LastOf(exe[v])
    /\ r \in com[v] \/ (r \in acc[v] /\ r \in DecidedCmds(lab[v]))
    /\ exe' = [exe EXCEPT ![v] = Append(@, r[1])]
    /\ com' = [com EXCEPT ![v] = @ \ {r}]
    /\ UNCHANGED <<prom, lab, dex, acc, kno, log, kind, st, slog, ent, plog, live, camp, rep, vote, aack, inst, restarts>>

----------------------------------------------------------------------------
(* Frame ballots *)

\* A follower takes the leader's log through j, compared from the start on.
AcceptFrame(v, b, j) ==
    LET f == Upto(exe[v], st[b]) \o SubSeq(plog[b], st[b] + 1, j) IN
    /\ kind[b] = "frame" /\ Follows(v, b) /\ v # LeaderOf(b)
    /\ j \in (Len(aack[b][v]) + 1)..Len(plog[b])
    /\ Comparable(Past(log[v], st[b]), Past(f, st[b]))
    /\ log' = [log EXCEPT ![v] = IF Len(f) > Len(@) THEN f ELSE @]
    /\ aack' = [aack EXCEPT ![b][v] = f]
    /\ UNCHANGED <<prom, lab, exe, dex, acc, kno, com, kind, st, slog, ent, plog, live, camp, rep, vote, inst, restarts>>

ExecuteFrame(v) ==
    LET g == DecidedLog(lab[v]) IN
    /\ kind[lab[v]] = "frame"
    /\ Len(g) > Len(exe[v]) /\ IsPrefix(Past(g, st[lab[v]]), Past(log[v], st[lab[v]]))
    /\ exe' = [exe EXCEPT ![v] = @ \o Past(g, Len(@))]
    /\ UNCHANGED <<prom, lab, dex, acc, kno, com, log, kind, st, slog, ent, plog, live, camp, rep, vote, aack, inst, restarts>>

----------------------------------------------------------------------------
(* Recovery *)

\* What today's rules select from Q's reports after the executed order e. An
\* entry is what the newest label accepted, or a commit of any per-command
\* label, the candidate's own of this moment included. The other commands that Q
\* holds, and one that an entry only names, are proposed again.
Reported(b, Q, e) ==
    LET r == rep[b]
        src == Max({r[v].lab : v \in Q})
        cmd == {v \in Q : kind[r[v].lab] = "cmd"}
        all == UNION {IF r[v].lab = src THEN r[v].acc \union r[v].com ELSE r[v].com : v \in cmd}
                 \union (IF "old-frame" \in Broken
                         THEN UNION {{Rec(r[v].log, c) : c \in In(r[v].log)} : v \in Q \ cmd}
                         ELSE {})
    IN {x \in all : x[1] \notin In(e)}
Entries(b, Q, e) == Reported(b, Q, e) \union {x \in com[LeaderOf(b)] : x[1] \notin In(e)}
Again(b, Q, e, E) ==
    LET r == rep[b] IN
    (UNION {Of(r[v].acc) \union r[v].kno : v \in {v \in Q : kind[r[v].lab] = "cmd"}}
        \union ({x[2] : x \in E} \ {Nil})) \ (In(e) \union Of(E))

\* The ways to lay them out after e in which each entry comes right after what it
\* depends on. Each command stands once.
Exact(e, E, A) == {p \in Orders(Of(E) \union A) : \A x \in E : Before(e \o p, x[1]) = x[2]}
\* An entry only comes after what it depends on. That is all there is where a late
\* candidate reads an execution of a higher ballot beside records from before it:
\* the entry's place is taken then, or there is no order. Such a ballot can't win
\* (`AlwaysExact`).
\* "again-last" puts all entries first and what is proposed again after them.
Loose(e, E, A) ==
    {p \in Orders(Of(E) \union A) :
        \A x \in E : \A i, j \in DOMAIN p : p[i] = x[2] /\ p[j] = x[1] => i < j}
Layouts(e, E, A) ==
    IF "again-last" \in Broken
    THEN {p \in Orders(Of(E) \union A) :
            /\ \A i, j \in DOMAIN p : p[i] \in Of(E) /\ p[j] \in A => i < j
            /\ \A x \in E : x[2] \notin A => Before(e \o p, x[1]) = x[2]}
    ELSE IF Exact(e, E, A) # {} THEN Exact(e, E, A) ELSE Loose(e, E, A)

Bound(b, how, start, l, entries) ==
    /\ kind' = [kind EXCEPT ![b] = how]
    /\ st' = [st EXCEPT ![b] = start]
    /\ slog' = [slog EXCEPT ![b] = l]
    /\ plog' = [plog EXCEPT ![b] = l]
    /\ ent' = [ent EXCEPT ![b] = entries]
    /\ lab' = [lab EXCEPT ![LeaderOf(b)] = b]
    /\ inst' = [inst EXCEPT ![b] = {LeaderOf(b)}]
    /\ live' = [live EXCEPT ![b] = TRUE]
    /\ camp' = [camp EXCEPT ![b] = FALSE]
    /\ rep' = [rep EXCEPT ![b] = [v \in Voters |-> NoRep]]

\* v's step into a frame ballot: its log is l, its undecided records go, and what it
\* executed is durable before that, since its journal has it before. "volatile"
\* leaves that out, and "volatile-frame" where it had no such records any more.
TakesLog(v, l) ==
    /\ log' = [log EXCEPT ![v] = IF Len(l) >= Len(exe[v]) THEN l ELSE exe[v]]
    /\ acc' = [acc EXCEPT ![v] = {}]
    /\ kno' = [kno EXCEPT ![v] = {}]
    /\ com' = [com EXCEPT ![v] = {}]
    /\ dex' = [dex EXCEPT ![v] =
         IF "volatile" \in Broken \/ ("volatile-frame" \in Broken /\ kind[lab[v]] = "frame")
         THEN @ ELSE Len(exe[v])]

\* v can take a frame ballot's order l that starts at s: it executed that far, and
\* what it executed past there is on l, or l is on that.
Fits(v, s, l) ==
    /\ Len(exe[v]) >= s
    /\ Comparable(Past(exe[v], s), Past(l, s)) \/ "no-compare" \in Broken

\* The candidate goes on by command: only if the newest label it reads is one.
BindCmd(b, Q) ==
    LET l == LeaderOf(b)
        e == Longest({rep[b][v].exe : v \in Q} \union {exe[l]})
        E == Entries(b, Q, e)
        A == Again(b, Q, e, E)
        src == Max({rep[b][v].lab : v \in Q})
    IN
    /\ kind[src] = "cmd" \/ "back" \in Broken
    /\ \E p \in Layouts(e, E, A) :
        LET o == e \o p IN
        /\ Bound(b, "cmd", 0, o, In(e) \union Of(E))
        /\ acc' = [acc EXCEPT ![l] = {Rec(o, c) : c \in In(o)}]
        /\ vote' = [vote EXCEPT ![b][l] = In(o)]
    /\ kno' = [kno EXCEPT ![l] = {}]
    /\ log' = [log EXCEPT ![l] = Empty]
    /\ UNCHANGED <<prom, exe, dex, com, aack, restarts>>

\* For the witness `NoCarriedCommit` alone: the entries that a voter of Q reported
\* as committed, that nobody has executed yet, and that depend on another entry.
Carried(b, Q, E) ==
    {x[1] : x \in {x \in E :
        /\ \E v \in Q : x \in rep[b][v].com
        /\ \A v \in Voters : x[1] \notin In(exe[v])
        /\ x[2] \in Of(E)}}

\* The first frame ballot: the start is what the candidate executed, which is as
\* far as any reporter had. "behind" leaves the second part out.
BindFirst(b, Q) ==
    LET l == LeaderOf(b)
        e == exe[l]
        E == Entries(b, Q, e)
        A == Again(b, Q, e, E)
        src == Max({rep[b][v].lab : v \in Q})
    IN
    /\ kind[src] = "cmd"
    /\ \A v \in Q : Len(rep[b][v].exe) <= Len(e) \/ "behind" \in Broken
    /\ \E p \in Layouts(e, E, A) :
        /\ Bound(b, "frame", Len(e), e \o p, Carried(b, Q, E))
        /\ TakesLog(l, e \o p)
        /\ aack' = [aack EXCEPT ![b][l] = e \o p]
    /\ UNCHANGED <<prom, exe, vote, restarts>>

\* A later one: the longest log at the newest label, from the start it had.
BindNext(b, Q) ==
    LET l == LeaderOf(b)
        src == Max({rep[b][v].lab : v \in Q})
        s == st[src]
        g == Longest({rep[b][v].log : v \in {v \in Q : rep[b][v].lab = src}})
        o == Upto(exe[l], s) \o Past(g, s)
    IN
    /\ kind[src] = "frame"
    /\ Fits(l, s, g)
    \* One that knows more to be decided gives the campaign up.
    /\ Len(exe[l]) <= Len(g)
    /\ Bound(b, "frame", s, o, {})
    /\ TakesLog(l, o)
    /\ aack' = [aack EXCEPT ![b][l] = o]
    /\ UNCHANGED <<prom, exe, vote, restarts>>

Select(b) ==
    /\ camp[b] /\ kind[b] = "none" /\ prom[LeaderOf(b)] = b
    /\ \E Q \in SUBSET {v \in Voters : rep[b][v].on} :
        /\ Cardinality(Q) >= Maj /\ LeaderOf(b) \in Q
        /\ BindCmd(b, Q) \/ BindFirst(b, Q) \/ BindNext(b, Q)

Installs(v, b) == kind[b] # "none" /\ v # LeaderOf(b) /\ lab[v] < b /\ prom[v] = b

\* The Sync's entries are accepted as it is installed. What v holds that the Sync
\* leaves out is undecided from here on, but for its commits. A commit that the Sync
\* has under another dependency stays too, and v doesn't vote for that entry.
InstallCmd(v, b) ==
    LET took == {x \in {Rec(slog[b], c) : c \in ent[b]} : Agrees(v, {x})}
        kept == {r \in com[v] : r[1] \notin Of(took)}
    IN
    /\ Installs(v, b) /\ kind[b] = "cmd"
    /\ lab' = [lab EXCEPT ![v] = b]
    /\ inst' = [inst EXCEPT ![b] = @ \union {v}]
    /\ acc' = [acc EXCEPT ![v] = took \union kept]
    /\ kno' = [kno EXCEPT ![v] = (@ \union Of(acc[v])) \ Of(took \union kept)]
    /\ log' = [log EXCEPT ![v] = Empty]
    /\ vote' = [vote EXCEPT ![b][v] = Of(took)]
    /\ UNCHANGED <<prom, exe, dex, com, kind, st, slog, ent, plog, live, camp, rep, aack, restarts>>

InstallFrame(v, b) ==
    LET o == Upto(exe[v], st[b]) \o Past(slog[b], st[b]) IN
    /\ Installs(v, b) /\ kind[b] = "frame"
    /\ Fits(v, st[b], slog[b])
    /\ lab' = [lab EXCEPT ![v] = b]
    /\ inst' = [inst EXCEPT ![b] = @ \union {v}]
    /\ TakesLog(v, o)
    /\ aack' = [aack EXCEPT ![b][v] = o]
    /\ UNCHANGED <<prom, exe, kind, st, slog, ent, plog, live, camp, rep, vote, restarts>>

----------------------------------------------------------------------------
Next ==
    \/ \E b \in Ballots :
        \/ \E c \in Cmds : Propose(b, c) \/ \E v \in Voters : AcceptCmd(v, b, c)
        \/ \E v \in Voters :
            \/ \E j \in 1..Cardinality(Cmds) : AcceptFrame(v, b, j)
            \/ Promise(v, b) \/ InstallCmd(v, b) \/ InstallFrame(v, b)
        \/ Select(b)
    \/ \E v \in Voters :
        \/ \E r \in acc[v] : CommitCmd(v, r)
        \/ \E r \in com[v] \union acc[v] : ExecuteCmd(v, r)
        \/ ExecuteFrame(v) \/ Restart(v)
        \/ \E w \in Voters : CatchUp(v, w) \/ Pull(v, w)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
(* What must hold *)

\* Voters execute one order, no command twice.
OneOrder == \A v, w \in Voters : Comparable(exe[v], exe[w])
Once == \A v \in Voters : \A i, j \in DOMAIN exe[v] : exe[v][i] = exe[v][j] => i = j
\* Two decisions agree: a command has one dependency, no two commands have the
\* same, and frame ballots decide one log, with the commands decided before it.
OneDecision ==
    \A a, b \in Ballots :
        /\ \A x \in DecidedCmds(a), y \in DecidedCmds(b) : (x[1] = y[1]) <=> (x[2] = y[2])
        /\ Comparable(DecidedLog(a), DecidedLog(b))
\* A bound Sync holds all that was decided at a lower ballot, then or later, as it
\* was decided there. No per-command ballot follows a decision by frame, but for
\* what everybody can still learn: there is none to follow.
SyncComplete ==
    \A b \in Ballots : kind[b] # "none" =>
        \A a \in 0..(b - 1) :
            /\ \A x \in DecidedCmds(a) : x[1] \in In(slog[b]) /\ Rec(slog[b], x[1]) = x
            /\ IsPrefix(DecidedLog(a), slog[b])
            /\ kind[a] = "frame" /\ kind[b] = "cmd" => Cardinality(inst[a]) < Maj
\* The start names a position alone, so what comes before it must be one order.
OneStart ==
    \A a, b \in Ballots : kind[a] = "frame" /\ kind[b] = "frame" =>
        LET s == IF st[a] < st[b] THEN st[a] ELSE st[b] IN Upto(slog[a], s) = Upto(slog[b], s)
\* A voter in a frame ballot executed as far as the start, whatever it lost since,
\* and its log goes on from what it executed.
StartHeld ==
    \A v \in Voters : kind[lab[v]] = "frame" =>
        Len(exe[v]) >= st[lab[v]] /\ IsPrefix(exe[v], log[v])
\* What was executed was decided.
ExecutedDecided ==
    \A v \in Voters : \A i \in DOMAIN exe[v] : \E b \in Ballots :
        \/ Rec(exe[v], exe[v][i]) \in DecidedCmds(b)
        \/ i <= Len(DecidedLog(b)) /\ DecidedLog(b)[i] = exe[v][i]
\* A voter that has no records of what it executed can't compare it. Its log may
\* then say something else there (`StartHeld`'s second half), and nothing more.
Uncompared == OneOrder /\ Once /\ OneDecision /\ SyncComplete /\ OneStart /\ ExecutedDecided
    /\ \A v \in Voters : kind[lab[v]] = "frame" => Len(exe[v]) >= st[lab[v]]
Safety == OneOrder /\ Once /\ OneDecision /\ SyncComplete /\ OneStart /\ StartHeld /\ ExecutedDecided

\* Whatever majority a candidate hears, and whatever it catches up on after, it can
\* lay out what today's rules select, and exactly so, as long as its ballot can
\* still win. Where it can't there may be no order at all: a pulled commit of a
\* higher ballot stands against an acceptance from before it.
AlwaysExact ==
    \A b \in Ballots : camp[b] =>
        \A Q \in SUBSET {v \in Voters : rep[b][v].on} :
            LET src == Max({rep[b][v].lab : v \in Q})
                e == Longest({rep[b][v].exe : v \in Q} \union {exe[LeaderOf(b)]})
                E == Entries(b, Q, e)
            IN Cardinality(Q) >= Maj /\ LeaderOf(b) \in Q /\ kind[src] = "cmd" =>
                \/ Exact(e, E, Again(b, Q, e, E)) # {}
                \/ Cardinality({v \in Voters : prom[v] > b}) >= Maj
\* With an order for each, from the reports alone, which a pulled commit in one of
\* them denies.
AlwaysAnOrder ==
    \A b \in Ballots : camp[b] =>
        \A Q \in SUBSET {v \in Voters : rep[b][v].on} :
            LET src == Max({rep[b][v].lab : v \in Q})
                e == Longest({rep[b][v].exe : v \in Q})
                E == Reported(b, Q, e)
            IN Cardinality(Q) >= Maj /\ LeaderOf(b) \in Q /\ kind[src] = "cmd" =>
                Layouts(e, E, Again(b, Q, e, E)) # {}

----------------------------------------------------------------------------
(* Witnesses: runs that must reach what the design names *)

\* A frame ballot decides, from an executed start, an entry that depends on a
\* command proposed again.
FrameAt(b) == kind[b] = "frame" /\ DecidedLog(b) = slog[b]
NoExecutedStart == ~\E b \in Ballots : FrameAt(b) /\ st[b] > 0 /\ Len(slog[b]) > st[b]
\* A frame ballot decides an entry that was reported as committed, and that nobody
\* had executed when the candidate bound, after the entry that it depends on.
NoCarriedCommit == ~\E b \in Ballots : FrameAt(b) /\ ent[b] # {}
\* A per-command ballot decides after a frame ballot that no majority installed.
NoCommandAfterFrame ==
    ~\E a, b \in Ballots : a < b /\ kind[a] = "frame" /\ kind[b] = "cmd" /\ DecidedCmds(b) # {}
===============================================================================
