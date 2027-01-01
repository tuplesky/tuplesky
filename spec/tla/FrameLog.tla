------------------------------- MODULE FrameLog -------------------------------
(***************************************************************************)
(* The frame log's recovery (TIP-0003): one domain's order as one log,     *)
(* whose positions are durable and mean the same in every ballot.          *)
(* docs/tip-0003-perf2.md is the design; its rules are numbered there as   *)
(* here. README.md says what the model keeps and leaves out.               *)
(*                                                                         *)
(* A log stands here for its chain digest: two logs are equal exactly if   *)
(* their digests at that position are. A frame is any run of positions, so *)
(* a step that takes "through j" covers every way to cut the frames.       *)
(*                                                                         *)
(* A follower's step is its durable step: it acknowledges nothing before,  *)
(* so a crash that loses the step loses a message nobody saw. Only a       *)
(* leader's log runs ahead of its journal (`dlen`), since its frames leave *)
(* early.                                                                  *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    \* @type: Int;
    N,
    \* @type: Set(Int);
    Cmds,
    \* @type: Int;
    MaxBallot,
    \* @type: Int;
    MaxRestarts,
    \* Whether fast-set followers vote before the leader's frame comes.
    \* @type: Bool;
    FastPath,
    \* Who learns a decision: "leader" (followers from its frontier), "any"
    \* (every voter that could count the votes) or "collector" (as "leader",
    \* and a collector that counts the votes and answers its client). "none"
    \* leaves learning out, for the bounds on decisions alone.
    \* @type: Str;
    Learning,
    \* The position a read waits for: "none" (no reads), "end" (the leader's
    \* whole log) or "commit" (what it committed, its Sync's log at least).
    \* @type: Str;
    ReadAt,
    \* Rules left out or replaced, for the runs that must fail.
    \* @type: Set(Str);
    Broken

Voters == 0..(N - 1)
Ballots == 0..MaxBallot
Maj == N \div 2 + 1
LeaderOf(b) == b % N
\* C2: one fixed majority a ballot, its leader first.
FastSet(b) == {(LeaderOf(b) + i) % N : i \in 0..(Maj - 1)}

VARIABLES
    \* The highest ballot v promised.
    \* @type: Int -> Int;
    prom,
    \* The ballot whose Sync v installed last: its log's label.
    \* @type: Int -> Int;
    lab,
    \* v's accepted log.
    \* @type: Int -> Seq(Int);
    acc,
    \* How much of it is durable (all of it, but at a live leader).
    \* @type: Int -> Int;
    dlen,
    \* What v pre-accepted after its accepted log, in its order (durable).
    \* @type: Int -> Seq(Int);
    tail,
    \* How far v knows its log to be decided. It executes that far.
    \* @type: Int -> Int;
    com,
    \* The Sync bound for a ballot, and the log its leader proposed since.
    \* @type: Int -> {on: Bool, log: Seq(Int)};
    syn,
    \* @type: Int -> Seq(Int);
    plog,
    \* Whether the ballot's leader still leads it: not restarted, not deposed.
    \* @type: Int -> Bool;
    live,
    \* Whether the ballot's candidate still campaigns.
    \* @type: Int -> Bool;
    camp,
    \* The reports sent with promises, until the ballot's Sync is bound.
    \* @type: Int -> (Int -> {on: Bool, lab: Int, acc: Seq(Int), tail: Seq(Int)});
    rep,
    \* The votes, which stay in the network: the log each voter acknowledged
    \* at a ballot as accepted, and those it acknowledged fast.
    \* @type: Int -> (Int -> Seq(Int));
    aack,
    \* @type: Int -> (Int -> Set(Seq(Int)));
    fack,
    \* How far each ballot's leader announced its log decided.
    \* @type: Int -> Int;
    told,
    \* The longest log whose results were ever answered (ghost).
    \* @type: Seq(Int);
    seen,
    \* One read: its ballot, the position it waits for, who confirmed the
    \* ballot since it came, what was answered before it came, and what it
    \* returned.
    \* @type: {st: Int, b: Int, at: Int, oks: Set(Int), need: Seq(Int), got: Seq(Int)};
    read,
    \* @type: Int;
    restarts

vars == <<prom, lab, acc, dlen, tail, com, syn, plog, live, camp, rep, aack,
          fack, told, seen, read, restarts>>

\* @type: Seq(Int);
Empty == <<>>
NoSync == [on |-> FALSE, log |-> Empty]
NoRep == [on |-> FALSE, lab |-> 0, acc |-> Empty, tail |-> Empty]
NoRead == [st |-> 0, b |-> 0, at |-> 0, oks |-> {}, need |-> Empty, got |-> Empty]

----------------------------------------------------------------------------
(* Logs *)

\* @type: (Seq(Int), Int) => Seq(Int);
Upto(l, n) == SubSeq(l, 1, n)
\* @type: (Seq(Int), Seq(Int)) => Bool;
IsPrefix(a, b) == Len(a) <= Len(b) /\ Upto(b, Len(a)) = a
\* @type: (Seq(Int), Seq(Int)) => Bool;
Comparable(a, b) == IsPrefix(a, b) \/ IsPrefix(b, a)
\* @type: (Seq(Int), Seq(Int)) => Seq(Int);
Longer(a, b) == IF Len(a) >= Len(b) THEN a ELSE b
\* @type: Seq(Int) => Set(Seq(Int));
Prefixes(l) == {Upto(l, n) : n \in 0..Len(l)}
\* @type: Seq(Int) => Set(Int);
In(l) == {l[i] : i \in DOMAIN l}
\* The commands that end the configuration: one is its log's last (rule 13). Only a
\* bound or a trace that puts some of its own here has any.
\* @type: Set(Int);
Ends == {}
\* @type: Seq(Int) => Bool;
Ended(l) == Len(l) > 0 /\ l[Len(l)] \in Ends
\* @type: Int => Seq(Int);
Full(v) == acc[v] \o tail[v]
\* @type: Int => Seq(Int);
Committed(v) == Upto(acc[v], com[v])
\* What is left of v's tail once its accepted log is l (rule 4).
\* @type: (Int, Seq(Int)) => Seq(Int);
TailAfter(v, l) ==
    IF IsPrefix(l, Full(v)) THEN SubSeq(Full(v), Len(l) + 1, Len(Full(v))) ELSE Empty

----------------------------------------------------------------------------
(* Decisions, read off the votes, which only grow *)

\* A majority holds the log through its end durably, at the ballot.
\* @type: Int => Set(Seq(Int));
DecidedSlow(b) ==
    {x \in UNION {Prefixes(aack[b][v]) : v \in Voters} :
        Cardinality({v \in Voters : IsPrefix(x, aack[b][v])}) >= Maj}
\* The leader does, and every other fast-set member acknowledged that log.
\* @type: Int => Set(Seq(Int));
DecidedFast(b) ==
    {x \in Prefixes(aack[b][LeaderOf(b)]) :
        \A m \in FastSet(b) \ {LeaderOf(b)} : IsPrefix(x, aack[b][m]) \/ x \in fack[b][m]}
\* @type: Int => Set(Seq(Int));
DecidedAt(b) == IF FastPath THEN DecidedSlow(b) \union DecidedFast(b) ELSE DecidedSlow(b)
\* @type: Set(Seq(Int)) => Seq(Int);
Longest(S) == CHOOSE x \in S : \A y \in S : Len(y) <= Len(x)
\* @type: Set(Int) => Int;
Max(S) == CHOOSE x \in S : \A y \in S : y <= x

\* Whether ballot 0's leader, whose ballot nobody bound, leads it again when it
\* finds its store unused, as `coordd` boots it (`fresh`). A bound of its own
\* turns this on. In the others ballot 0 is a ballot like any other.
GenesisReboots == FALSE

\* Fast votes that can still count: not one off the leader's log, which
\* only grows but where ballot 0's leader boots again and may propose another,
\* not one the voter's acceptance says already, and once the leader stopped,
\* none past what it held durably. Dropping the others changes no decision, and
\* leaves fewer states.
\* @type: (Int -> (Int -> Set(Seq(Int))), Int -> Seq(Int), Int -> (Int -> Seq(Int)), Int -> Bool) => (Int -> (Int -> Set(Seq(Int))));
Counting(f, p, a, on) ==
    [b \in Ballots |-> [v \in Voters |-> {x \in f[b][v] :
        /\ (GenesisReboots /\ b = 0) \/ Comparable(x, p[b])
        /\ ~IsPrefix(x, a[b][v])
        /\ on[b] \/ IsPrefix(x, a[b][LeaderOf(b)]) \/ ~syn[b].on}]]

Init ==
    /\ prom = [v \in Voters |-> 0]
    /\ lab = [v \in Voters |-> 0]
    /\ acc = [v \in Voters |-> Empty]
    /\ dlen = [v \in Voters |-> 0]
    /\ tail = [v \in Voters |-> Empty]
    /\ com = [v \in Voters |-> 0]
    /\ syn = [b \in Ballots |-> IF b = 0 THEN [on |-> TRUE, log |-> Empty] ELSE NoSync]
    /\ plog = [b \in Ballots |-> Empty]
    /\ live = [b \in Ballots |-> b = 0]
    /\ camp = [b \in Ballots |-> FALSE]
    /\ rep = [b \in Ballots |-> [v \in Voters |-> NoRep]]
    /\ aack = [b \in Ballots |-> [v \in Voters |-> Empty]]
    /\ fack = [b \in Ballots |-> [v \in Voters |-> {}]]
    /\ told = [b \in Ballots |-> 0]
    /\ seen = Empty
    /\ read = NoRead
    /\ restarts = 0

----------------------------------------------------------------------------
(* Normal operation *)

\* The ballot v follows: the one it promised last, once it installed it.
\* @type: (Int, Int) => Bool;
Follows(v, b) ==
    lab[v] = b /\ (prom[v] = b \/ ("vote-late" \in Broken /\ prom[v] > b))

\* The leader puts a command at its log's end. The frame may leave at once
\* (rule 2): its own copy is durable later (`LeaderDurable`). Nothing goes after
\* the configuration's end (rule 13).
Propose(b, c) ==
    LET l == LeaderOf(b) IN
    /\ live[b] /\ Follows(l, b)
    /\ c \notin In(plog[b])
    /\ ~Ended(plog[b]) \/ "propose-after-end" \in Broken
    /\ plog' = [plog EXCEPT ![b] = Append(@, c)]
    /\ acc' = [acc EXCEPT ![l] = Append(plog[b], c)]
    \* Its own vote leaves only once that copy is durable, too.
    /\ aack' = IF "vote-volatile" \in Broken THEN [aack EXCEPT ![b][l] = plog'[b]] ELSE aack
    /\ fack' = Counting(fack, plog', aack', live)
    /\ UNCHANGED <<prom, lab, dlen, tail, com, syn, live, camp, rep, told, seen, read, restarts>>

LeaderDurable(b) ==
    LET l == LeaderOf(b) IN
    /\ live[b] /\ lab[l] = b
    \* Its log goes on growing while its journal flushes: any more of it.
    /\ \E n \in (dlen[l] + 1)..Len(acc[l]) :
        /\ dlen' = [dlen EXCEPT ![l] = n]
        /\ aack' = [aack EXCEPT ![b][l] = Upto(acc[l], n)]
    /\ UNCHANGED <<prom, lab, acc, tail, com, syn, plog, live, camp, rep, fack, told, seen, read, restarts>>

\* Ballot 0's leader, booted on an unused store (`GenesisReboots`), cannot tell that
\* it sent frames before, so none may leave until a row of that leadership is
\* durable (rule 2).
MaySend(b) ==
    \/ ~GenesisReboots \/ b # 0 \/ "genesis-early" \in Broken
    \/ aack[b][LeaderOf(b)] # Empty

\* A follower takes the leader's log through j (rule 3): what it holds must
\* be on that log. It acknowledges once durable. "start-digest" compares where
\* the frame starts and no further: some frame starts where the two still agree.
Accept(v, b, j) ==
    LET f == Upto(plog[b], j) IN
    /\ v # LeaderOf(b) /\ syn[b].on /\ Follows(v, b) /\ MaySend(b)
    /\ j \in (Len(aack[b][v]) + 1)..Len(plog[b])
    /\ "start-digest" \in Broken \/ Comparable(acc[v], f)
    /\ acc' = [acc EXCEPT ![v] = Longer(acc[v], f)]
    /\ dlen' = [dlen EXCEPT ![v] = Len(acc'[v])]
    /\ tail' = [tail EXCEPT ![v] = TailAfter(v, acc'[v])]
    /\ aack' = [aack EXCEPT ![b][v] = f]
    /\ fack' = Counting(fack, plog, aack', live)
    /\ UNCHANGED <<prom, lab, com, syn, plog, live, camp, rep, told, seen, read, restarts>>

\* A fast-set follower takes a command before the leader's frame (rule 5):
\* it stands after all it holds, and the vote names that whole log. It takes none
\* after the configuration's end (rule 13).
PreAccept(v, b, c) ==
    /\ FastPath
    /\ v \in FastSet(b) \ {LeaderOf(b)}
    /\ syn[b].on /\ Follows(v, b)
    /\ c \notin In(Full(v))
    /\ ~Ended(Full(v)) \/ "tail-after-end" \in Broken
    /\ tail' = [tail EXCEPT ![v] = Append(@, c)]
    /\ fack' = Counting([fack EXCEPT ![b][v] = @ \union {Append(Full(v), c)}], plog, aack, live)
    /\ UNCHANGED <<prom, lab, acc, dlen, com, syn, plog, live, camp, rep, aack, told, seen, read, restarts>>

\* v's log is decided through g, a log it holds or takes from another voter
\* (rule 6). What it held past a disagreement was never decided.
\* @type: (Int, Seq(Int)) => Bool;
Learn(v, g) ==
    /\ Len(g) > com[v]
    /\ acc' = [acc EXCEPT ![v] = IF IsPrefix(g, acc[v]) THEN acc[v] ELSE g]
    /\ tail' = [tail EXCEPT ![v] = TailAfter(v, acc'[v])]
    /\ dlen' = [dlen EXCEPT ![v] = IF IsPrefix(g, acc[v]) THEN @ ELSE Len(g)]
    /\ com' = [com EXCEPT ![v] = Len(g)]
    /\ seen' = Longer(seen, g)
    \* A leader that learns of a log its own does not begin with was deposed.
    /\ live' = [b \in Ballots |-> live[b] /\ ~(LeaderOf(b) = v /\ lab[v] = b /\ ~IsPrefix(g, acc[v]))]

\* The leader counts its ballot's votes; with "any", every voter may.
LearnVotes(v, b) ==
    /\ Learning # "none" /\ (Learning = "any" \/ (v = LeaderOf(b) /\ live[b] /\ lab[v] = b))
    /\ syn[b].on
    /\ LET g == Longest(DecidedAt(b)) IN
       /\ IsPrefix(g, Full(v))
       /\ Learn(v, g)
       /\ told' = IF v = LeaderOf(b) /\ live[b] /\ lab[v] = b THEN [told EXCEPT ![b] = Len(g)] ELSE told
    /\ UNCHANGED <<prom, lab, syn, plog, camp, rep, aack, fack, read, restarts>>

\* A collector counts the ballot's votes and answers. No voter knows of it.
CollectorAnswers(b) ==
    /\ Learning = "collector" /\ syn[b].on
    /\ LET g == Longest(DecidedAt(b)) IN Len(g) > Len(seen) /\ seen' = g
    /\ UNCHANGED <<prom, lab, acc, dlen, tail, com, syn, plog, live, camp, rep, aack, fack, told, read, restarts>>

\* A follower learns from the leader's frontier, a position and its digest. Only
\* with "genesis-early" can a leader that booted again hold less than it told.
LearnFrontier(v, b) ==
    /\ Learning \in {"leader", "collector"} /\ v # LeaderOf(b)
    /\ told[b] <= Len(plog[b])
    /\ LET g == Upto(plog[b], told[b]) IN IsPrefix(g, Full(v)) /\ Learn(v, g)
    /\ UNCHANGED <<prom, lab, syn, plog, camp, rep, aack, fack, told, read, restarts>>

\* Catch-up: a prefix of what another voter executed, at any ballot.
CatchUp(v, w) ==
    /\ Learning # "none" /\ v # w
    /\ Learn(v, Committed(w))
    /\ UNCHANGED <<prom, lab, syn, plog, camp, rep, aack, fack, told, read, restarts>>

----------------------------------------------------------------------------
(* Recovery *)

\* What a report says of its label. "old-label" takes the ballot the log's
\* last position was first accepted at, not the Sync installed last.
\* @type: Int => Int;
ReportLabel(v) ==
    IF "old-label" \in Broken
    THEN Max({b \in 0..lab[v] : b = 0 \/ (syn[b].on /\ Len(acc[v]) > Len(syn[b].log)
                                /\ IsPrefix(acc[v], plog[b]))})
    ELSE lab[v]

\* v promises b and reports its label, its accepted log and its tail
\* (rule 7). The promise is written after everything before it.
Promise(v, b) ==
    /\ b > prom[v]
    /\ v = LeaderOf(b) \/ camp[b] \/ syn[b].on
    /\ dlen[v] = Len(acc[v])
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ camp' = [x \in Ballots |-> IF x = b /\ v = LeaderOf(b) THEN TRUE
                                  ELSE camp[x] /\ LeaderOf(x) # v]
    /\ rep' = IF syn[b].on THEN rep
              ELSE [rep EXCEPT ![b][v] = [on |-> TRUE, lab |-> ReportLabel(v), acc |-> acc[v], tail |-> tail[v]]]
    /\ live' = IF "vote-late" \in Broken THEN live
               ELSE [x \in Ballots |-> live[x] /\ LeaderOf(x) # v]
    /\ fack' = Counting(fack, plog, aack, live')
    /\ UNCHANGED <<lab, acc, dlen, tail, com, syn, plog, aack, told, seen, read, restarts>>

\* The logs a candidate may take from a majority Q's reports (rule 8): the
\* longest accepted log at the highest label; or, where it goes on from
\* that, what a fast-set reporter at that label holds with its tail.
\* @type: (Int, Set(Int)) => Set(Seq(Int));
Selections(b, Q) ==
    LET r == rep[b]
        src == Max({r[v].lab : v \in Q})
        top == {v \in Q : r[v].lab = src}
        f == IF "longest" \in Broken THEN Longest({r[v].acc : v \in Q})
             ELSE IF "slot" \in Broken
             THEN \* Position by position, the entry of the highest label:
                  \* with two reports, the one's log and what the other has past it.
                  LET h == Longest({r[v].acc : v \in top})
                      o == Longest({r[v].acc : v \in Q})
                  IN h \o SubSeq(o, Len(h) + 1, Len(o))
             ELSE Longest({r[v].acc : v \in top})
        t == {r[v].acc \o r[v].tail : v \in top \cap FastSet(src)}
        on == {x \in t : IsPrefix(f, x) /\ Len(x) > Len(f)}
    IN IF ~FastPath \/ "no-tail" \in Broken \/ on = {} THEN {f} ELSE on

\* The candidate binds its Sync durably, installs it and leads (rule 9). It
\* holds every byte of it by then. One that has learned of a decision the
\* selection does not hold gives the campaign up: the ballot can't win.
Bind(b, Q, s) ==
    LET l == LeaderOf(b) IN
    /\ camp[b] /\ ~syn[b].on /\ prom[l] = b
    /\ IsPrefix(Committed(l), s)
    /\ syn' = [syn EXCEPT ![b] = [on |-> TRUE, log |-> s]]
    /\ plog' = [plog EXCEPT ![b] = s]
    /\ lab' = [lab EXCEPT ![l] = b]
    /\ acc' = [acc EXCEPT ![l] = s]
    /\ dlen' = [dlen EXCEPT ![l] = Len(s)]
    /\ tail' = [tail EXCEPT ![l] = Empty]
    /\ aack' = [aack EXCEPT ![b][l] = s]
    /\ live' = [live EXCEPT ![b] = TRUE]
    /\ camp' = [camp EXCEPT ![b] = FALSE]
    /\ rep' = [rep EXCEPT ![b] = [v \in Voters |-> NoRep]]
    /\ UNCHANGED <<prom, com, fack, told, seen, read, restarts>>

Select(b) ==
    \E Q \in SUBSET {v \in Voters : rep[b][v].on} :
        /\ Cardinality(Q) >= Maj /\ LeaderOf(b) \in Q
        /\ \E s \in Selections(b, Q) : Bind(b, Q, s)

\* A follower installs the Sync, whole and with every byte, in one durable
\* step (rule 10): its log becomes the Sync's, longer only by what it knows
\* decided, its label the ballot's, and its tail goes.
Install(v, b) ==
    /\ syn[b].on /\ v # LeaderOf(b)
    /\ lab[v] < b /\ prom[v] = b
    /\ Comparable(Committed(v), syn[b].log)
    /\ LET s == syn[b].log
           whole == IF "keep-frames" \in Broken /\ IsPrefix(s, acc[v]) THEN acc[v]
                    ELSE Longer(s, Committed(v))
       IN \/ /\ acc' = [acc EXCEPT ![v] = whole]
             /\ aack' = [aack EXCEPT ![b][v] = s]
             /\ dlen' = [dlen EXCEPT ![v] = Len(whole)]
          \* The label ahead of the bytes: v names what it does not hold.
          \/ /\ "names-only" \in Broken
             /\ \E n \in 0..Len(s) :
                /\ n >= com[v] /\ n < Len(s)
                /\ acc' = [acc EXCEPT ![v] = Upto(s, n)]
                /\ dlen' = [dlen EXCEPT ![v] = n]
                /\ aack' = aack
    /\ lab' = [lab EXCEPT ![v] = b]
    /\ tail' = [tail EXCEPT ![v] = IF "keep-frames" \in Broken THEN @ ELSE Empty]
    /\ UNCHANGED <<prom, com, syn, plog, live, camp, rep, fack, told, seen, read, restarts>>

----------------------------------------------------------------------------
(* Crashes *)

\* v loses what its journal had not taken, a leader's last proposals, and any
\* of its executions (it learns them again). The executions it keeps may be
\* ahead of its journal, and its log then goes as far as they do. It leads
\* and campaigns no more (rule 11).
Restart(v) ==
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ \E n \in 0..com[v] :
        /\ com' = [com EXCEPT ![v] = n]
        /\ acc' = [acc EXCEPT ![v] = Upto(@, Max({n, dlen[v]}))]
        /\ dlen' = [dlen EXCEPT ![v] = Max({n, @})]
    \* `fresh`: what the restart finds, an execution kept included, is nothing.
    /\ LET fresh == GenesisReboots /\ live[0] /\ LeaderOf(0) = v /\ dlen'[v] = 0
           again == fresh \/ ("resume" \in Broken /\ live[lab[v]] /\ LeaderOf(lab[v]) = v) IN
       /\ live' = [b \in Ballots |-> live[b] /\ (LeaderOf(b) # v \/ again)]
       /\ plog' = IF again THEN [plog EXCEPT ![lab[v]] = acc'[v]] ELSE plog
    /\ camp' = [b \in Ballots |-> camp[b] /\ LeaderOf(b) # v]
    /\ read' = IF read.st = 1 /\ LeaderOf(read.b) = v THEN NoRead ELSE read
    /\ fack' = Counting(fack, plog', aack, live')
    /\ UNCHANGED <<prom, lab, tail, syn, rep, aack, told, seen>>

----------------------------------------------------------------------------
(* Reads (rule 12) *)

\* A leader whose log has come to the configuration's end answers none (rule 13).
MayAnswer(b) == ~Ended(plog[b]) \/ "read-after-end" \in Broken

ReadArrive(b) ==
    /\ ReadAt # "none" /\ read.st = 0
    /\ live[b] /\ Follows(LeaderOf(b), b) /\ MayAnswer(b)
    /\ LET l == LeaderOf(b)
           at == CASE ReadAt = "end" -> Len(plog[b])
                   [] ReadAt = "commit" /\ "read-early" \in Broken -> com[l]
                   [] OTHER -> Max({com[l], Len(syn[b].log)})
       IN read' = [NoRead EXCEPT !.st = 1, !.b = b, !.at = at, !.oks = {l}, !.need = seen]
    /\ UNCHANGED <<prom, lab, acc, dlen, tail, com, syn, plog, live, camp, rep, aack, fack, told, seen, restarts>>

\* v says, after the read came, that it promised nothing above the ballot.
ReadConfirm(v) ==
    /\ read.st = 1 /\ v \notin read.oks /\ prom[v] = read.b
    /\ read' = [read EXCEPT !.oks = @ \union {v}]
    /\ UNCHANGED <<prom, lab, acc, dlen, tail, com, syn, plog, live, camp, rep, aack, fack, told, seen, restarts>>

ReadAnswer ==
    /\ read.st = 1
    /\ Cardinality(read.oks) >= Maj \/ "read-alone" \in Broken
    /\ MayAnswer(read.b)
    /\ LET l == LeaderOf(read.b) IN
       /\ lab[l] = read.b /\ com[l] >= read.at
       /\ read' = [read EXCEPT !.st = 2, !.got = Committed(l)]
    /\ UNCHANGED <<prom, lab, acc, dlen, tail, com, syn, plog, live, camp, rep, aack, fack, told, seen, restarts>>

----------------------------------------------------------------------------

Next ==
    \/ \E b \in Ballots :
        \/ \E c \in Cmds : Propose(b, c) \/ \E v \in Voters : PreAccept(v, b, c)
        \/ LeaderDurable(b)
        \/ \E v \in Voters :
            \/ \E j \in 1..Cardinality(Cmds) : Accept(v, b, j)
            \/ LearnVotes(v, b) \/ LearnFrontier(v, b)
            \/ Promise(v, b) \/ Install(v, b)
        \/ Select(b)
        \/ ReadArrive(b) \/ CollectorAnswers(b)
    \/ \E v, w \in Voters : CatchUp(v, w)
    \/ \E v \in Voters : Restart(v) \/ ReadConfirm(v)
    \/ ReadAnswer

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
(* What must hold *)

\* Everything decided, at any ballot, is one log.
OneLog == \A a, b \in Ballots : \A x \in DecidedAt(a) : \A y \in DecidedAt(b) : Comparable(x, y)
\* A bound Sync holds everything decided at a lower ballot, then or later.
SyncComplete ==
    \A b \in Ballots : syn[b].on =>
        \A a \in 0..(b - 1) : \A x \in DecidedAt(a) : IsPrefix(x, syn[b].log)
\* What a voter executed is decided, and voters executed one order.
OneOrder == \A v \in Voters : IsPrefix(Committed(v), seen)
ExecutedDecided == com = [v \in Voters |-> 0] \/ \E b \in Ballots : seen \in DecidedAt(b)
\* No log holds a command twice, so no command is decided twice.
Once == \A v \in Voters : \A i, j \in DOMAIN acc[v] : acc[v][i] = acc[v][j] => i = j
\* At a voter's label its accepted log is its leader's, or decided.
LabelTrue == \A v \in Voters : Comparable(acc[v], plog[lab[v]]) \/ IsPrefix(acc[v], seen)
\* A read returns everything that was answered before it came.
ReadsSeeAnswered == read.st = 2 => IsPrefix(read.need, read.got)
\* Nothing is decided after the configuration's end, so what a voter executed through
\* it is all that this configuration ever decides.
NothingAfterEnd ==
    Ends # {} =>
        \A b \in Ballots : \A x \in DecidedAt(b) : \A i \in DOMAIN x : x[i] \in Ends => i = Len(x)
\* Once a voter executed the end, the next configuration may write what no voter of
\* this one hears of. A read that comes after that gets no answer here.
ReadsBeforeEnd == read.st = 2 => ~Ended(read.need)
Safety == /\ OneLog /\ SyncComplete /\ OneOrder /\ ExecutedDecided /\ Once /\ ReadsSeeAnswered
          /\ NothingAfterEnd /\ ReadsBeforeEnd

\* No majority is ever stuck: from its voters' reports as they stand, some
\* selection takes in all that was decided, whoever knows of it. Every byte of
\* it is held in that majority, so whoever campaigns can fetch it there.
AnyMajorityLeads ==
    \A Q \in SUBSET Voters : Cardinality(Q) >= Maj =>
        LET src == Max({lab[v] : v \in Q})
            f == Longest({acc[v] : v \in {w \in Q : lab[w] = src}})
        IN \A b \in Ballots : \A x \in DecidedAt(b) :
              \/ IsPrefix(x, f)
              \/ FastPath /\ \E w \in Q \cap FastSet(src) :
                                lab[w] = src /\ IsPrefix(f, Full(w)) /\ IsPrefix(x, Full(w))
=============================================================================
