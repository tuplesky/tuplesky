-------------------------------- MODULE Recovery --------------------------------
(***************************************************************************)
(* task-d134: a bounded model of the slow path, recovery selection, Sync  *)
(* installation and catch-up, at one conflict key (CONSERVATIVE_KEY),     *)
(* aimed at design Section 4.9's residual.                                 *)
(*                                                                         *)
(* What it keeps of the protocol (Section 4.9; task-d05, d10, d11, d24,   *)
(* d26, d33, d77, d80, d121, d125):                                        *)
(*  - a record per voter and command: phase (none, PRE-ACCEPT, ACCEPT,    *)
(*    COMMIT) and dependencies;                                            *)
(*  - execution in dependency order, and forgetting a command once the    *)
(*    voter has executed `Window` commands past it (CommandTable::         *)
(*    forgotten, a table's capacity scaled down);                          *)
(*  - task-d10's bound: a voter promises no candidate more than `Window`   *)
(*    executions behind its own;                                           *)
(*  - a report: a voter's records, its pending Sync entries laid over     *)
(*    records below COMMIT (`overlay_selected`), executed commands at     *)
(*    COMMIT until forgotten, all labelled with its synchronized ballot;  *)
(*  - selection by the source rule with the commit exception, carrying    *)
(*    what the candidate executed (task-d77), the link check from each    *)
(*    entry to a dependency it does not carry (task-d05, d33, d125), and  *)
(*    task-d121's rule;                                                    *)
(*  - a Sync's installation: the voter's own copy with the commits it     *)
(*    holds merged in (task-d80); the marker releases undecided records   *)
(*    the voter reported that the copy does not name (task-d24) and       *)
(*    demotes acceptances it does not carry as they stand (task-d11);     *)
(*    each entry installs once its dependencies are at ACCEPT or executed *)
(*    (task-d26), and an ACCEPT entry's installation is an acceptance;    *)
(*  - catch-up: a voter executes the next command of a peer's executed    *)
(*    order under the peer's row (task-d08);                               *)
(*  - a restart, which loses commits a voter holds only in memory;         *)
(*  - with Env's "storage", executions durable behind the executed order  *)
(*    (D <= E), a crash keeping any prefix of them past D, forgetting     *)
(*    gated by D, and a restarted leader coming back following; with     *)
(*    "early", the leader's proposal sent before its batch is durable     *)
(*    (Leader::sends_early_to, task-d98) and committed only once it is.   *)
(*                                                                         *)
(* What it leaves out: the fast path and the possible-fast rule, payloads *)
(* and admission digests, the network as a bag of frames (a campaign      *)
(* reads its reports atomically), the checkpoint frontiers C <= M <= J,   *)
(* Section 5.4's axiom and the peer store. spec/tla/README.md lists them.  *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    \* @type: Int;
    N,
    \* @type: Int;
    K,
    \* @type: Int;
    MaxBallot,
    \* @type: Int;
    Window,
    \* @type: Int;
    MaxRestarts,
    \* task-d125's check (Follower::selection_gap's COMMIT link).
    \* @type: Bool;
    CommitLinkCheck,
    \* task-d121's rule (decide_nothing).
    \* @type: Bool;
    DecideNothing,
    \* Catch-up (task-d08) on or off, as protocol_sim's rows run it.
    \* @type: Bool;
    CatchUp,
    \* Whether a campaign that does not bind is a step. It only raises the
    \* promises of its majority, which disables steps and enables none, so
    \* a bound run leaves it out; a witness keeps it to count refusals.
    \* @type: Bool;
    RefusedCampaigns,
    \* #312's beta candidates for the case task-d125 leaves (every voter
    \* that committed or executed the dependency lost for good).
    \* The installer-side rule: a voter does not install a Sync with a
    \* COMMIT entry whose dependency the Sync leaves out and the voter has
    \* not executed.
    \* @type: Bool;
    InstallerRule,
    \* W: a report labels an acceptance with the ballot it was accepted at,
    \* not the reporter's synchronized ballot; a selection takes, for each
    \* command, the acceptances at the highest label it reads; and the
    \* marker no longer demotes (task-d11's hazard is the relabelling).
    \* @type: Bool;
    OwnLabel,
    \* The code's anchors (task-d12, leader.rs): a new leader's first
    \* proposal depends on the recovered order's latest command it has not
    \* executed, every command it holds committed that no other committed
    \* one depends on, and the last command it executed; not on one
    \* latest command alone (task-d134 step 2, Astra on #421).
    \* @type: Bool;
    CodeTails,
    \* The fixes a calibration run turns off (spec/tla/calibration.toml),
    \* {} everywhere else: "d77", the carry of what the candidate executed;
    \* "d80", the merge of the commits a voter holds into its copy; "d33",
    \* a report overlays only the entries still pending.
    \* @type: Set(Str);
    FixesOff,
    \* The parts of the environment a run models (task-d134 step 2, part
    \* 3), {} for the runs before it: "storage", executions durable behind
    \* the executed order and a crash keeping any prefix of them;
    \* "early", the leader's proposal sent before its batch is durable
    \* (task-d98), which needs "storage"; "bag" (part 4), the network as a
    \* bag of frames: a report is the reporter's state when it promised,
    \* and a selection reads a majority of them later; a catch-up page is
    \* the donor's order and rows when it served them, a crash since or not.
    \* @type: Set(Str);
    Env

ASSUME K <= 4
ASSUME FixesOff \subseteq {"d77", "d80", "d33", "d98"}
ASSUME Env \subseteq {"storage", "early", "bag"}
ASSUME "early" \in Env => "storage" \in Env

\* @type: Str => Bool;
Fix(f) == f \notin FixesOff

Storage == "storage" \in Env
Early == "early" \in Env
Bag == "bag" \in Env

Voters == 0..(N - 1)
Cmds == 1..K
Ballots == 0..MaxBallot
Maj == N \div 2 + 1
LeaderOf(b) == b % N

\* Record phases.
NONE == 0
PRE == 1
ACC == 2
COM == 3

\* Selection kinds.
K_NONE == 0
K_ACC == 1
K_COM == 2
K_REPROP == 3
K_NOTHING == 4

VARIABLES
    \* `bal`: the ballot a record at ACCEPT was accepted at (candidate W).
    \* @type: Int -> (Int -> {ph: Int, deps: Set(Int), bal: Int});
    rec,
    \* Execution order, forgotten commands included.
    \* @type: Int -> Seq(Int);
    exec,
    \* Dependency rows of executed commands, kept after forgetting
    \* (Section 13.1, until task-d27's floor; nothing trims here).
    \* @type: Int -> (Int -> Set(Int));
    row,
    \* @type: Int -> Int;
    prom,
    \* @type: Int -> Int;
    sync,
    \* The voter's own copy of the Sync it is synchronized to (task-d80):
    \* entry kinds (K_ACC, K_COM or K_NONE) and dependencies.
    \* @type: Int -> (Int -> Int);
    copyKind,
    \* @type: Int -> (Int -> Set(Int));
    copyDeps,
    \* Entries of that copy not installed yet (task-d26).
    \* @type: Int -> Set(Int);
    pending,
    \* Proposals per ballot: Sync entries, re-proposals and new commands.
    \* @type: Int -> Set(Int);
    propd,
    \* @type: Int -> (Int -> Set(Int));
    pdeps,
    \* Whether a ballot's proposal of a command is a nothing (task-d121).
    \* @type: Int -> Set(Int);
    pnothing,
    \* Voters that accepted a ballot's proposal of a command.
    \* @type: Int -> (Int -> Set(Int));
    accepted,
    \* Bound ballots, their selections and the voters that reported.
    \* @type: Set(Int);
    bound,
    \* @type: Int -> (Int -> Int);
    kind,
    \* @type: Int -> (Int -> Set(Int));
    edeps,
    \* @type: Int -> Set(Int);
    reporters,
    \* The undecided records each voter's report for a ballot named, taken
    \* when it promised: in the campaign's majority or later (task-d24's
    \* report cut; Astra on #421).
    \* @type: Int -> (Int -> Set(Int));
    cut,
    \* What a ballot's leader's next proposal depends on: the last command
    \* it ordered, or the anchors it started from.
    \* @type: Int -> Set(Int);
    tail,
    \* Commands a client submitted.
    \* @type: Set(Int);
    submitted,
    \* @type: Int;
    restarts,
    \* Ghosts: campaigns refused by task-d125's check, and campaigns that
    \* met two copies of one command under different dependencies.
    \* @type: Int;
    commitLinkRefusals,
    \* @type: Int;
    incompatible,
    \* Storage (Env's "storage"): how much of v's executed order is durable,
    \* D, the execution groups' `EstablishedResult`s journaled
    \* (`executions_durable_through`); Len(exec[v]) is E. Without
    \* "storage" D = E.
    \* @type: Int -> Int;
    dur,
    \* Ghost: the longest order v ever executed. A result is released at
    \* execution (task-d90's `ReleaseAtExecution`), ahead of D, so an
    \* execution a crash loses was already seen.
    \* @type: Int -> Seq(Int);
    seen,
    \* Ballots whose leader restarted, or restarted campaigning for it: it
    \* comes back following (task-d98's `early_ready`: a restart finds the
    \* leadership's batch) and leads again only at a later ballot.
    \* @type: Set(Int);
    deposed,
    \* Commands a ballot's leader proposed once a proposal batch of its
    \* leadership was durable (`early_ready`): their copies to a follower
    \* that cannot make a fast quorum from them leave at once (Env's
    \* "early").
    \* @type: Int -> Set(Int);
    sentEarly,
    \* Ballots whose leader has a proposal batch of its leadership durable
    \* (`early_ready`): its own acceptance of a proposal, or the
    \* re-proposals it writes at activation, which include every COMMIT
    \* entry it has not executed (`Leader::from_recovered`; Astra on #425).
    \* Changes only with Env's "early".
    \* @type: Set(Int);
    ready,
    \* Commands v executed by catch-up whose execution is not durable yet,
    \* with the record each replaced: a crash that loses the execution
    \* goes back to it.
    \* @type: Int -> Set(Int);
    caught,
    \* @type: Int -> (Int -> {ph: Int, deps: Set(Int), bal: Int});
    prior,
    \* Env's "bag": the report each voter sent for a ballot when it
    \* promised it.
    \* @type: Int -> (Int -> {ph: Int -> Int, deps: Int -> Set(Int), lab: Int -> Int, sync: Int, has: Bool});
    rep

envVars == <<dur, seen, deposed, sentEarly, ready, caught, prior, rep>>

vars == <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
          pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
          restarts, commitLinkRefusals, incompatible, envVars>>

\* @type: {ph: Int, deps: Set(Int), bal: Int};
NoRec == [ph |-> NONE, deps |-> {}, bal |-> 0]

\* @type: {ph: Int -> Int, deps: Int -> Set(Int), lab: Int -> Int, sync: Int, has: Bool};
NoView == [ph |-> [c \in Cmds |-> NONE], deps |-> [c \in Cmds |-> {}],
           lab |-> [c \in Cmds |-> 0], sync |-> 0, has |-> FALSE]

ExecSet(v) == {exec[v][i] : i \in DOMAIN exec[v]}

\* Position of c in v's execution order (0 when not executed).
Pos(v, c) ==
    LET is == {i \in DOMAIN exec[v] : exec[v][i] = c}
    IN IF is = {} THEN 0 ELSE CHOOSE i \in is : TRUE

\* A record retires only once its execution is durable
\* (`executions_durable_except`), so the window counts durable executions.
Forgotten(v, c) == c \in ExecSet(v) /\ Pos(v, c) <= dur[v] /\ dur[v] - Pos(v, c) >= Window

Decided(c, b) == Cardinality(accepted[b][c]) >= Maj

Init ==
    /\ rec = [v \in Voters |-> [c \in Cmds |-> NoRec]]
    /\ exec = [v \in Voters |-> <<>>]
    /\ row = [v \in Voters |-> [c \in Cmds |-> {}]]
    /\ prom = [v \in Voters |-> 0]
    /\ sync = [v \in Voters |-> 0]
    /\ copyKind = [v \in Voters |-> [c \in Cmds |-> K_NONE]]
    /\ copyDeps = [v \in Voters |-> [c \in Cmds |-> {}]]
    /\ pending = [v \in Voters |-> {}]
    /\ propd = [b \in Ballots |-> {}]
    /\ pdeps = [b \in Ballots |-> [c \in Cmds |-> {}]]
    /\ pnothing = [b \in Ballots |-> {}]
    /\ accepted = [b \in Ballots |-> [c \in Cmds |-> {}]]
    /\ bound = {0}
    /\ kind = [b \in Ballots |-> [c \in Cmds |-> K_NONE]]
    /\ edeps = [b \in Ballots |-> [c \in Cmds |-> {}]]
    /\ reporters = [b \in Ballots |-> {}]
    /\ cut = [v \in Voters |-> [b \in Ballots |-> {}]]
    /\ tail = [b \in Ballots |-> {}]
    /\ submitted = {}
    /\ restarts = 0
    /\ commitLinkRefusals = 0
    /\ incompatible = 0
    /\ dur = [v \in Voters |-> 0]
    /\ seen = [v \in Voters |-> <<>>]
    /\ deposed = {}
    /\ sentEarly = [b \in Ballots |-> {}]
    /\ ready = {}
    /\ caught = [v \in Voters |-> {}]
    /\ prior = [v \in Voters |-> [c \in Cmds |-> NoRec]]
    /\ rep = [b \in Ballots |-> [v \in Voters |-> NoView]]

(***************************************************************************)
(* Normal operation at the leader's bound ballot.                         *)
(***************************************************************************)

\* Env's "early" (task-d98): C2's fast set, a majority starting at the
\* leader as protocol_sim and early_proposal.rs configure it, and
\* `Leader::sends_early_to`: once a proposal batch of the leadership is
\* durable (`early_ready`), a proposal leaves at once for a follower that
\* cannot make a fast quorum from the leader's vote and its own fast
\* acknowledgement, `1 + fast_eligible(v) < fast_size()`.
FastSet(b) == {(LeaderOf(b) + i) % N : i \in 0..(Maj - 1)}
EarlyReady(b) == b \in ready
SendsEarlyTo(b, v) ==
    /\ Early
    /\ v # LeaderOf(b)
    /\ 1 + (IF v \in FastSet(b) THEN 1 ELSE 0) < Cardinality(FastSet(b))

\* Whether b's proposal of c has reached v. Without "storage" every copy
\* may arrive at any time, as before. With it, the leader's own acceptance
\* is its batch made durable, and the leader takes no step at a ballot it
\* restarted from; a follower's copy waits for that batch, unless it was
\* sent early.
Reached(v, b, c) ==
    \/ ~Storage
    \/ v = LeaderOf(b) /\ b \notin deposed
    \/ /\ v # LeaderOf(b)
       /\ \/ LeaderOf(b) \in accepted[b][c]
          \/ c \in sentEarly[b] /\ SendsEarlyTo(b, v)

\* Whether a voter may learn that b's proposal of c committed. With
\* "storage" the leader commits nothing over the adoptions an early copy
\* brought back until its own batch is durable (task-d98); with that
\* hold off ("d98" in FixesOff) it counts its own vote at once.
MayCommit(b, c) ==
    IF Storage /\ ~Fix("d98")
    THEN Cardinality(accepted[b][c] \cup {LeaderOf(b)}) >= Maj
    ELSE /\ Decided(c, b)
         /\ Storage => LeaderOf(b) \in accepted[b][c]

\* The leader of a bound ballot it is synchronized at proposes a new
\* command after the last one it ordered (one conflict key: a chain).
Propose(c) ==
    \E b \in bound :
        LET l == LeaderOf(b) IN
        /\ sync[l] = b /\ prom[l] = b
        /\ Storage => b \notin deposed
        /\ c \notin submitted
        /\ submitted' = submitted \cup {c}
        /\ propd' = [propd EXCEPT ![b] = @ \cup {c}]
        /\ pdeps' = [pdeps EXCEPT ![b][c] = tail[b]]
        /\ tail' = [tail EXCEPT ![b] = {c}]
        /\ sentEarly' = IF Early /\ EarlyReady(b)
                        THEN [sentEarly EXCEPT ![b] = @ \cup {c}] ELSE sentEarly
        /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, pnothing,
                       accepted, bound, kind, edeps, reporters, cut, restarts,
                       commitLinkRefusals, incompatible,
                       dur, seen, deposed, ready, caught, prior, rep>>

\* A voter synchronized at b adopts b's proposal of a new command or a
\* re-proposal (the slow path's acknowledgement), under guard_accept:
\* every dependency at ACCEPT or above, or executed. A Sync's entries are
\* adopted by installing them (InstallEntry).
Accept(v, b, c) ==
    /\ c \in propd[b]
    /\ kind[b][c] \notin {K_ACC, K_COM}
    /\ sync[v] = b /\ prom[v] = b
    /\ Reached(v, b, c)
    /\ rec[v][c].ph \in {NONE, PRE}
    /\ c \notin ExecSet(v)
    /\ \A d \in pdeps[b][c] : rec[v][d].ph >= ACC \/ d \in ExecSet(v)
    /\ rec' = [rec EXCEPT ![v][c] = [ph |-> ACC, deps |-> pdeps[b][c], bal |-> b]]
    /\ accepted' = [accepted EXCEPT ![b][c] = @ \cup {v}]
    /\ ready' = IF Early /\ v = LeaderOf(b) THEN ready \cup {b} ELSE ready
    /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, caught, prior, rep>>

\* A voter that accepted b's proposal learns that it was decided. (One
\* that holds it below ACCEPT learns the decision through catch-up here:
\* its restart then goes back to the acceptance it made durable.)
Commit(v, b, c) ==
    /\ c \in propd[b]
    /\ MayCommit(b, c)
    /\ sync[v] = b
    /\ rec[v][c].ph = ACC /\ rec[v][c].bal = b
    /\ c \notin pending[v]
    /\ c \notin ExecSet(v)
    /\ rec' = [rec EXCEPT ![v][c] = [ph |-> COM, deps |-> pdeps[b][c], bal |-> b]]
    /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible, envVars>>

\* The released order: v's executed order once it is longer than any
\* before it (a re-execution after a crash re-releases what was seen).
\* @type: (Int, Int) => Seq(Int);
Seen(v, c) ==
    IF Len(exec[v]) >= Len(seen[v]) THEN Append(exec[v], c) ELSE seen[v]

Execute(v, c) ==
    /\ rec[v][c].ph = COM
    /\ c \notin ExecSet(v)
    /\ \A d \in rec[v][c].deps : d \in ExecSet(v)
    /\ exec' = [exec EXCEPT ![v] = Append(@, c)]
    /\ row' = [row EXCEPT ![v][c] = rec[v][c].deps]
    /\ dur' = IF Storage THEN dur ELSE [dur EXCEPT ![v] = Len(exec[v]) + 1]
    /\ seen' = [seen EXCEPT ![v] = Seen(v, c)]
    /\ UNCHANGED <<rec, prom, sync, copyKind, copyDeps, pending, propd, pdeps, pnothing,
                   accepted, bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible, deposed, sentEarly, ready, caught, prior,
                   rep>>

\* Storage: the journal batch carrying v's next execution group becomes
\* durable (D moves on; a live `Indeterminate` that `reconcile` finds
\* durable is this step, and one it finds not durable stops the voter,
\* which is Restart).
ExecDurable(v) ==
    /\ Storage
    /\ dur[v] < Len(exec[v])
    /\ dur' = [dur EXCEPT ![v] = @ + 1]
    /\ caught' = [caught EXCEPT ![v] = @ \ {exec[v][dur[v] + 1]}]
    /\ prior' = [prior EXCEPT ![v][exec[v][dur[v] + 1]] = NoRec]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible, seen, deposed, sentEarly, ready,
                   rep>>

\* Catch-up (task-d08): the next command of a peer's executed order,
\* executed under the peer's row. A voter whose order is not a prefix of
\* the peer's stops there (the OneOrder invariant reports it first).
\* With Env's "storage" a page is read from the donor's store, gated at
\* what is durable (`catch_up::page` over the gated snapshot; the
\* in-memory `executed_through` only bounds it): its durable prefix, which
\* no crash takes back. So with the bag too, a page delayed past a crash
\* carries no more than the donor holds when it arrives (Astra on #430).
PageOrder(w) == IF Storage THEN SubSeq(exec[w], 1, dur[w]) ELSE exec[w]
PageRow(w, c) == row[w][c]

CatchUpStep(v, w) ==
    /\ CatchUp
    /\ v # w
    /\ Len(exec[v]) < Len(PageOrder(w))
    /\ \A i \in DOMAIN exec[v] : exec[v][i] = PageOrder(w)[i]
    /\ LET c == PageOrder(w)[Len(exec[v]) + 1] IN
       /\ rec' = [rec EXCEPT ![v][c] = [ph |-> COM, deps |-> PageRow(w, c), bal |-> sync[v]]]
       /\ exec' = [exec EXCEPT ![v] = Append(@, c)]
       /\ row' = [row EXCEPT ![v][c] = PageRow(w, c)]
       /\ pending' = [pending EXCEPT ![v] = @ \ {c}]
       /\ dur' = IF Storage THEN dur ELSE [dur EXCEPT ![v] = Len(exec[v]) + 1]
       /\ seen' = [seen EXCEPT ![v] = Seen(v, c)]
       /\ caught' = IF Storage THEN [caught EXCEPT ![v] = @ \cup {c}] ELSE caught
       /\ prior' = IF Storage THEN [prior EXCEPT ![v][c] = rec[v][c]] ELSE prior
    /\ UNCHANGED <<prom, sync, copyKind, copyDeps, propd, pdeps, pnothing, accepted,
                   bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible, deposed, sentEarly, ready, rep>>

\* A phase a report names as undecided, which a Sync that does not name the
\* command releases (task-d24): one rule for the live rows, the rows a
\* restart restores and the release.
IsUndecided(ph) == ph \in {PRE, ACC}

\* A commit is not written as a row: after a restart a voter holds its
\* acceptance, and knows the commit only from its Sync row (task-d80).
\* A voter that promised past its Sync rebuilds its report cut from the
\* rows it restored undecided, as the code does: a commit it held at the
\* cut and lost in the restart is in the cut again (Astra, #421 round 2).
\* With "storage", the crash keeps the executions durable through D and
\* any prefix of those after it (a group's batch may have reached the disk
\* unacknowledged); an execution it loses goes back to the record it
\* executed from: the acceptance, the Sync row's commit, or, for one
\* caught up, the record catch-up replaced. A leader, or a candidate,
\* comes back following.
LostCommit(v, c) == rec[v][c].ph = COM /\ c \notin ExecSet(v) /\ copyKind[v][c] # K_COM
LeadsOrRuns(v) == \E b \in bound \ deposed : LeaderOf(b) = v /\ prom[v] = b

\* A restart that keeps the first k executions.
RestartKeeping(v, k) ==
    /\ restarts < MaxRestarts
    /\ \/ \E c \in Cmds : LostCommit(v, c)
       \/ Storage /\ dur[v] < Len(exec[v])
       \/ Storage /\ LeadsOrRuns(v)
       \* A candidate holding its own report for its unbound ballot, which
       \* the crash takes back (Astra on #430, round 2).
       \/ Bag /\ prom[v] \notin bound /\ LeaderOf(prom[v]) = v /\ rep[prom[v]][v].has
    /\ k >= dur[v] /\ k <= Len(exec[v])
    /\ ~Storage => k = Len(exec[v])
    /\ LET kept == SubSeq(exec[v], 1, k)
           lost == {exec[v][i] : i \in {j \in DOMAIN exec[v] : j > k}}
           \* A lost execution under the Sync row's commit keeps it.
           r1 == [c \in Cmds |-> IF /\ c \in lost /\ c \in caught[v]
                                    /\ copyKind[v][c] # K_COM
                                 THEN prior[v][c]
                                 ELSE rec[v][c]]
           r3 == [c \in Cmds |->
                    IF /\ r1[c].ph = COM
                       /\ (c \in lost \/ c \notin ExecSet(v))
                       /\ copyKind[v][c] # K_COM
                    THEN [r1[c] EXCEPT !.ph = ACC]
                    ELSE r1[c]]
       IN /\ rec' = [rec EXCEPT ![v] = r3]
          /\ exec' = [exec EXCEPT ![v] = kept]
          /\ row' = [row EXCEPT ![v] = [c \in Cmds |-> IF c \in lost THEN {} ELSE row[v][c]]]
          /\ dur' = [dur EXCEPT ![v] = k]
          \* An ACCEPT entry of v's Sync row it held only as executed, or
          \* only as an in-memory commit, is pending again, unless the
          \* record it goes back to is that entry's acceptance at the
          \* synchronized ballot (an older acceptance under the same
          \* dependencies is not: the restored voter could not commit it
          \* at its ballot; `Follower::resume_sync` queues every entry
          \* below COMMIT; Astra on #425, rounds 1 and 2).
          /\ pending' = [pending EXCEPT ![v] =
                           @ \cup {c \in lost \cup {d \in Cmds : LostCommit(v, d)} :
                                               /\ copyKind[v][c] = K_ACC
                                               /\ ~(/\ r3[c].ph >= ACC
                                                    /\ r3[c].deps = copyDeps[v][c]
                                                    /\ r3[c].bal = sync[v])}]
          /\ cut' = IF prom[v] # sync[v]
                    THEN [cut EXCEPT ![v][prom[v]] = {c \in Cmds : IsUndecided(r3[c].ph)}]
                    ELSE cut
    /\ caught' = [caught EXCEPT ![v] = {}]
    /\ prior' = [prior EXCEPT ![v] = [c \in Cmds |-> NoRec]]
    /\ deposed' = IF Storage THEN deposed \cup {b \in bound : LeaderOf(b) = v} ELSE deposed
    \* With the bag, a candidate restarting between its own promise and its
    \* selection restores no campaign (`Follower::restore` resumes only a
    \* bound decision) and promises that ballot no more: its own report is
    \* gone, and no selection of that ballot can count it (Astra on #430).
    /\ rep' = IF Bag
              THEN [b \in Ballots |->
                      IF LeaderOf(b) = v /\ b \notin bound
                      THEN [rep[b] EXCEPT ![v].has = FALSE] ELSE rep[b]]
              ELSE rep
    /\ restarts' = restarts + 1
    /\ UNCHANGED <<prom, sync, copyKind, copyDeps, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, tail, submitted,
                   commitLinkRefusals, incompatible, seen, sentEarly, ready>>

Restart(v) == \E k \in 0..K : RestartKeeping(v, k)

(***************************************************************************)
(* Reports and selection.                                                 *)
(***************************************************************************)

\* Only an entry still pending is overlaid: not one this voter has since
\* committed, by installing it or otherwise (task-d33). With the fix off
\* every entry of the copy is, as the code once did: the phase stays
\* COMMIT where the voter executed the command or committed it under the
\* copy's dependencies (`follower.rs`'s overlay keeps the stronger phase
\* for equal dependencies and promotes what it executed), and the
\* dependencies are the copy's, stale or not (Astra on #424).
Overlaid(v, c) ==
    IF Fix("d33") THEN c \in pending[v] ELSE copyKind[v][c] # K_NONE

\* What v's report says of c: a pending entry laid over a record below
\* COMMIT; an executed command at COMMIT until it is forgotten (its record
\* is gone then, and the report leaves it out).
RepPh(v, c) ==
    IF Forgotten(v, c) THEN NONE
    ELSE IF Overlaid(v, c)
         THEN IF \/ copyKind[v][c] = K_COM
                 \/ c \in ExecSet(v)
                 \/ rec[v][c].ph = COM /\ rec[v][c].deps = copyDeps[v][c]
              THEN COM ELSE ACC
    ELSE rec[v][c].ph

RepDeps(v, c) ==
    IF Overlaid(v, c) /\ ~Forgotten(v, c) THEN copyDeps[v][c] ELSE rec[v][c].deps

\* The ballot an acceptance is reported under: the reporter's synchronized
\* ballot, or under W, the acceptance's own (a pending entry is the
\* synchronized ballot's).
Label(v, c) ==
    IF OwnLabel /\ c \notin pending[v] THEN rec[v][c].bal ELSE sync[v]

\* A selection reads each reporter's report: live (`LIVE`, a campaign
\* that reads its majority in one step), or, with Env's "bag", the report
\* the reporter sent when it promised ballot s (`rep`).
LIVE == -1
SPh(s, v, c) == IF s = LIVE THEN RepPh(v, c) ELSE rep[s][v].ph[c]
SDeps(s, v, c) == IF s = LIVE THEN RepDeps(v, c) ELSE rep[s][v].deps[c]
SLab(s, v, c) == IF s = LIVE THEN Label(v, c) ELSE rep[s][v].lab[c]
SSync(s, v) == IF s = LIVE THEN sync[v] ELSE rep[s][v].sync

Src(s, Q) == LET ss == {SSync(s, v) : v \in Q} IN CHOOSE x \in ss : \A t \in ss : t <= x

AccCopies(s, Q, c) == {v \in Q : SPh(s, v, c) = ACC}
TopLabel(s, Q, c) ==
    LET ls == {SLab(s, v, c) : v \in AccCopies(s, Q, c)}
    IN CHOOSE l \in ls : \A m \in ls : m <= l

Held(s, Q, c) == {v \in Q : SPh(s, v, c) >= PRE}
ComSrc(s, Q, c) == {v \in Q : SPh(s, v, c) = COM}
\* An acceptance is labelled with its reporter's synchronized ballot, and
\* is an entry only at the source.
AccSrc(s, Q, c) ==
    IF OwnLabel
    THEN IF AccCopies(s, Q, c) = {} THEN {}
         ELSE {v \in AccCopies(s, Q, c) : SLab(s, v, c) = TopLabel(s, Q, c)}
    ELSE {v \in Q : SPh(s, v, c) = ACC /\ SSync(s, v) = Src(s, Q)}
CandHas(cand, d) == rec[cand][d].ph = COM \/ d \in ExecSet(cand)

SelKind(s, Q, cand, c) ==
    IF ComSrc(s, Q, c) # {} \/ (Fix("d77") /\ c \in ExecSet(cand) /\ Held(s, Q, c) # {})
    THEN K_COM
    ELSE IF AccSrc(s, Q, c) # {} THEN K_ACC
    ELSE IF Held(s, Q, c) # {} THEN K_REPROP
    ELSE K_NONE

\* An entry's dependencies: a commit's, the candidate's row for what it
\* executed (task-d77), or the eligible acceptance's.
EntryDeps(s, Q, cand, c) ==
    IF ComSrc(s, Q, c) # {} THEN SDeps(s, CHOOSE v \in ComSrc(s, Q, c) : TRUE, c)
    ELSE IF Fix("d77") /\ c \in ExecSet(cand) THEN row[cand][c]
    ELSE IF AccSrc(s, Q, c) # {} THEN SDeps(s, CHOOSE v \in AccSrc(s, Q, c) : TRUE, c)
    ELSE {}

\* Two copies of an entry under different dependencies: the campaign
\* fails as IncompatibleAccepted.
Incompatible(s, Q, c) ==
    \E v, w \in ComSrc(s, Q, c) \cup AccSrc(s, Q, c) : SDeps(s, v, c) # SDeps(s, w, c)

\* task-d121's rule, as far as this model holds the evidence: no report
\* of Q holds d, and the candidate neither committed nor executed it.
Unheld(s, Q, cand, d) == Held(s, Q, d) = {} /\ ~CandHas(cand, d)

\* An unheld dependency of an acceptance may be decided as nothing,
\* never one of a COMMIT entry.
FinalKind(s, Q, cand, c) ==
    LET k == SelKind(s, Q, cand, c) IN
    IF /\ k = K_NONE /\ DecideNothing /\ Unheld(s, Q, cand, c)
       /\ (\E e \in Cmds : SelKind(s, Q, cand, e) = K_ACC /\ c \in EntryDeps(s, Q, cand, e))
       /\ ~(\E e \in Cmds : SelKind(s, Q, cand, e) = K_COM /\ c \in EntryDeps(s, Q, cand, e))
    THEN K_NOTHING
    ELSE k

IsEntry(k) == k \in {K_ACC, K_COM}

\* A link from entry e to a dependency d the selection does not carry
\* (Follower::selection_gap). Otherwise the campaign is given up as Behind.
LinkBinds(s, Q, cand, e, d) ==
    LET ke == FinalKind(s, Q, cand, e)
        kd == FinalKind(s, Q, cand, d)
    IN \/ IsEntry(kd)
       \/ CandHas(cand, d)
       \/ (ke = K_COM /\ ~CommitLinkCheck /\ kd = K_REPROP)
       \/ (ke = K_ACC /\ kd \in {K_REPROP, K_NOTHING})

CommitLinkRefused(s, Q, cand) ==
    /\ CommitLinkCheck
    /\ \E e \in Cmds : \E d \in EntryDeps(s, Q, cand, e) :
          /\ FinalKind(s, Q, cand, e) = K_COM
          /\ FinalKind(s, Q, cand, d) = K_REPROP
          /\ ~CandHas(cand, d)

AnyIncompatible(s, Q) == \E c \in Cmds : Incompatible(s, Q, c)

Binds(s, Q, cand) ==
    /\ ~AnyIncompatible(s, Q)
    /\ \A e \in Cmds : IsEntry(FinalKind(s, Q, cand, e)) =>
          \A d \in EntryDeps(s, Q, cand, e) : LinkBinds(s, Q, cand, e, d)

Promises(v, cand, b) ==
    /\ prom[v] < b
    \* task-d10: no candidate more than `Window` executions behind.
    /\ Len(exec[cand]) + Window >= Len(exec[v])

Max(S) == CHOOSE m \in S : \A x \in S : x <= m

\* The leader's order after its Sync (its key log realigned to the
\* selection, which keeps what it executed): the latest command it knows,
\* an entry or one it executed that nothing else it knows was ordered
\* after. Its re-proposals follow, chained in identity order, then new
\* commands. Where two such commands are known (a selection that left one
\* out of another's order), either may be latest, as sequence numbers
\* decide in the code.
\* @type: (Int, Set(Int), Int -> Set(Int)) => Set(Int);
LatestKnown(cand, entries, ed) ==
    LET known == entries \cup ExecSet(cand)
        D(c) == IF c \in entries THEN ed[c] ELSE row[cand][c]
        \* Reachability through known dependencies, K - 1 steps (K <= 4).
        R1(c) == D(c)
        R2(c) == R1(c) \cup UNION {D(d) : d \in R1(c) \cap known}
        R3(c) == R2(c) \cup UNION {D(d) : d \in R2(c) \cap known}
        tops == {t \in known : \A u \in known : t \notin R3(u)}
    IN IF known = {} THEN {0} ELSE IF tops = {} THEN {0} ELSE tops

Before(repr, c) == {r \in repr : r < c}

\* A re-proposal's dependency: the re-proposal before it, or the anchors.
\* @type: (Set(Int), Set(Int), Int) => Set(Int);
ReproposalDeps(repr, anchors, c) ==
    IF Before(repr, c) # {} THEN {Max(Before(repr, c))}
    ELSE anchors

\* What the leader of a selection anchors its order at, `t0` its latest
\* known command. With CodeTails, as `Leader::from_recovered` does when the
\* candidate installs its own Sync: the latest it has not executed, the
\* committed tails of its table (`CommandTable::committed_tails`, which
\* leaves out what it executed) and the last command it executed
\* (`last_executed`).
\* @type: (Int, Int -> Int, Int -> Set(Int), Int) => Set(Int);
Anchors(cand, kd, ed, t0) ==
    IF ~CodeTails THEN (IF t0 = 0 THEN {} ELSE {t0})
    ELSE
      LET com == {c \in Cmds : /\ c \notin ExecSet(cand)
                               /\ rec[cand][c].ph = COM \/ kd[c] = K_COM}
          D(c) == IF rec[cand][c].ph = COM THEN rec[cand][c].deps ELSE ed[c]
          comTails == {c \in com : \A d \in com : c \notin D(d)}
          last == IF Len(exec[cand]) > 0 THEN {exec[cand][Len(exec[cand])]} ELSE {}
          own == IF t0 # 0 /\ t0 \notin ExecSet(cand) THEN {t0} ELSE {}
      IN own \cup comTails \cup last

\* What v's report names undecided: its records below COMMIT.
Undecided(v) == {c \in Cmds : IsUndecided(rec[v][c].ph)}

\* The selection of b by its leader from the reports of the majority Q,
\* read live (s = LIVE) or as sent (s = b, Env's "bag"): b binds, or the
\* campaign is refused.
Bind(cand, b, Q, s) ==
    IF Binds(s, Q, cand)
       THEN LET kd == [c \in Cmds |-> FinalKind(s, Q, cand, c)]
                ed == [c \in Cmds |-> EntryDeps(s, Q, cand, c)]
                entries == {c \in Cmds : IsEntry(kd[c])}
                repr == {c \in Cmds : kd[c] \in {K_REPROP, K_NOTHING}}
            IN
            \E t0 \in LatestKnown(cand, entries, ed) :
                /\ bound' = bound \cup {b}
                /\ kind' = [kind EXCEPT ![b] = kd]
                /\ edeps' = [edeps EXCEPT ![b] = ed]
                /\ reporters' = [reporters EXCEPT ![b] = Q]
                /\ cut' = IF s = LIVE
                          THEN [v \in Voters |-> IF v \in Q THEN [cut[v] EXCEPT ![b] = Undecided(v)]
                                                 ELSE cut[v]]
                          ELSE cut
                /\ UNCHANGED rep
                \* With CodeTails the candidate re-proposes, and anchors its
                \* order, once it installs its own Sync (Install, below).
                /\ propd' = [propd EXCEPT ![b] =
                               {c \in Cmds : kd[c] # K_NONE /\ (~CodeTails \/ c \notin repr)}]
                /\ pdeps' = [pdeps EXCEPT ![b] =
                               [c \in Cmds |-> IF c \in repr
                                                 THEN IF CodeTails THEN {}
                                                      ELSE ReproposalDeps(repr, Anchors(cand, kd, ed, t0), c)
                                                 ELSE ed[c]]]
                /\ pnothing' = [pnothing EXCEPT ![b] = {c \in Cmds : kd[c] = K_NOTHING}]
                /\ tail' = [tail EXCEPT ![b] = IF CodeTails THEN {}
                                                ELSE IF repr # {} THEN {Max(repr)}
                                                ELSE Anchors(cand, kd, ed, t0)]
                /\ UNCHANGED <<commitLinkRefusals, incompatible>>
       ELSE /\ RefusedCampaigns
            /\ commitLinkRefusals' =
                  IF CommitLinkRefused(s, Q, cand) THEN commitLinkRefusals + 1
                  ELSE commitLinkRefusals
            /\ incompatible' = IF AnyIncompatible(s, Q) THEN incompatible + 1 ELSE incompatible
            \* The campaign is over: with the bag, its own report is
            \* dropped, so the selection is not made again.
            /\ rep' = IF s = LIVE THEN rep ELSE [rep EXCEPT ![s][cand].has = FALSE]
            /\ UNCHANGED <<propd, pdeps, pnothing, bound, kind, edeps, reporters, cut, tail>>

\* A campaign for b by its leader from the reports of the majority Q,
\* read in the step that promises: the network is not a bag.
CampaignFrom(cand, b, Q) ==
    /\ ~Bag
    /\ b \in Ballots
    /\ LeaderOf(b) = cand
    /\ b > prom[cand]
    /\ cand \in Q
    /\ Cardinality(Q) = Maj
    /\ \A v \in Q : Promises(v, cand, b)
    /\ prom' = [v \in Voters |-> IF v \in Q THEN b ELSE prom[v]]
    /\ Bind(cand, b, Q, LIVE)
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, accepted, submitted,
                   restarts, dur, seen, deposed, sentEarly, ready, caught, prior>>

\* Env's "bag": v promises b to its candidate and sends its report, the
\* rows it holds now and the cut a Sync of b may release (task-d24). A
\* voter promises a ballot once (`check_candidate` refuses one not
\* higher), and the campaign keeps the first report of each voter
\* (`ReportAssembler` refuses a second as inconsistent), so the report is
\* what the selection reads however late it gets there; a page lost or a
\* transfer cut short is a report the selection does not read.
View(v) == [ph |-> [c \in Cmds |-> RepPh(v, c)], deps |-> [c \in Cmds |-> RepDeps(v, c)],
            lab |-> [c \in Cmds |-> Label(v, c)], sync |-> sync[v], has |-> TRUE]

Promise(v, cand, b) ==
    /\ Bag
    /\ b \in Ballots \ bound
    /\ LeaderOf(b) = cand
    /\ Promises(v, cand, b)
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ rep' = [rep EXCEPT ![b][v] = View(v)]
    /\ cut' = [cut EXCEPT ![v][b] = Undecided(v)]
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior>>

\* The candidate selects from the reports of a majority it holds, its own
\* among them, while its own promise of b stands. Each report is the
\* reporter's state when it promised: the reporter may have executed,
\* installed, caught up or restarted since.
Select(cand, b, Q) ==
    /\ Bag
    /\ b \in Ballots \ bound
    /\ LeaderOf(b) = cand
    /\ prom[cand] = b
    /\ cand \in Q
    /\ Cardinality(Q) = Maj
    /\ \A v \in Q : rep[b][v].has
    /\ Bind(cand, b, Q, b)
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, accepted, submitted,
                   restarts, dur, seen, deposed, sentEarly, ready, caught, prior>>

Campaign(cand, b) == \E Q \in SUBSET Voters : CampaignFrom(cand, b, Q)

\* A voter outside the campaign's majority promises its ballot after it
\* bound, as a Sync it is sent asks (a voter installs only the ballot it
\* promised). Its report goes to a candidate that has selected; it names
\* what the voter holds undecided, which the Sync then releases if it does
\* not name it (task-d24).
LateReport(v, b) ==
    /\ b \in bound
    /\ Promises(v, LeaderOf(b), b)
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ cut' = [cut EXCEPT ![v][b] = Undecided(v)]
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, tail, submitted,
                   restarts, commitLinkRefusals, incompatible, envVars>>

(***************************************************************************)
(* Installing a Sync.                                                      *)
(***************************************************************************)

\* v's own copy: the selection's entries, and the commits v holds that it
\* leaves out, from v's pending entries or records (task-d80).
MergedIn(v, b) ==
    {c \in Cmds : /\ Fix("d80")
                  /\ kind[b][c] \notin {K_ACC, K_COM}
                  /\ c \notin ExecSet(v)
                  /\ \/ c \in pending[v] /\ copyKind[v][c] = K_COM
                     \/ rec[v][c].ph = COM}

\* The marker's batch, then the entries pending. Leader and followers
\* alike: the candidate installs its own Sync this way too.
\* The installer-side rule's test (candidate, off by default).
OmitsUnexecuted(v, b) ==
    \E e \in Cmds : kind[b][e] = K_COM /\
        \E d \in edeps[b][e] : kind[b][d] \notin {K_ACC, K_COM} /\ d \notin ExecSet(v)

Install(v, b) ==
    /\ b \in bound
    /\ prom[v] = b
    /\ sync[v] < b
    /\ InstallerRule => ~OmitsUnexecuted(v, b)
    /\ LET merged == MergedIn(v, b)
           nk == [c \in Cmds |->
                    IF kind[b][c] \in {K_ACC, K_COM} THEN kind[b][c]
                    ELSE IF c \in merged THEN K_COM ELSE K_NONE]
           nd == [c \in Cmds |->
                    IF kind[b][c] \in {K_ACC, K_COM} THEN edeps[b][c]
                    ELSE IF c \in merged
                         THEN IF c \in pending[v] /\ copyKind[v][c] = K_COM
                              THEN copyDeps[v][c] ELSE rec[v][c].deps
                    ELSE {}]
           named == {c \in Cmds : nk[c] # K_NONE \/ kind[b][c] # K_NONE}
                    \cup UNION {nd[c] : c \in Cmds}
           \* task-d24: only what this voter's report for b named, in the
           \* campaign's majority or not.
           released == {c \in cut[v][b] : IsUndecided(rec[v][c].ph) /\ c \notin named}
           \* task-d11: an acceptance the copy does not carry as it stands.
           demoted == {c \in Cmds : /\ ~OwnLabel
                                    /\ c \notin released
                                    /\ rec[v][c].ph = ACC
                                    /\ (nk[c] = K_NONE \/ nd[c] # rec[v][c].deps)}
           r2 == [c \in Cmds |->
                    IF c \in released THEN NoRec
                    ELSE IF c \in demoted THEN [rec[v][c] EXCEPT !.ph = PRE]
                    ELSE rec[v][c]]
       IN /\ rec' = [rec EXCEPT ![v] = r2]
          /\ copyKind' = [copyKind EXCEPT ![v] = nk]
          /\ copyDeps' = [copyDeps EXCEPT ![v] = nd]
          /\ pending' = [pending EXCEPT ![v] =
                           {c \in Cmds : nk[c] # K_NONE /\ c \notin ExecSet(v)
                                         /\ r2[c].ph # COM}]
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ sync' = [sync EXCEPT ![v] = b]
    \* The leader's activation re-proposes every entry but a COMMIT it
    \* executed (`Leader::from_recovered`, task-d05), in a proposal batch of
    \* its leadership, taken as durable here: a batch durable this early
    \* only lets copies leave early sooner.
    /\ ready' = IF /\ Early /\ v = LeaderOf(b) /\ b \notin deposed
                   /\ \E c \in Cmds : \/ kind[b][c] = K_ACC
                                     \/ (kind[b][c] = K_COM /\ c \notin ExecSet(v))
                THEN ready \cup {b} ELSE ready
    \* With CodeTails the candidate's own install is its activation
    \* (`Leader::from_recovered`): it re-proposes and anchors its order
    \* from its table as it stands then, which executions since the
    \* campaign moved (Astra on #423).
    /\ IF CodeTails /\ v = LeaderOf(b) /\ b \notin deposed
       THEN \E t0 \in LatestKnown(v, {c \in Cmds : IsEntry(kind[b][c])}, edeps[b]) :
              LET repr == {c \in Cmds : kind[b][c] \in {K_REPROP, K_NOTHING}}
                  anc == Anchors(v, kind[b], edeps[b], t0)
              IN /\ propd' = [propd EXCEPT ![b] = @ \cup repr]
                 /\ pdeps' = [pdeps EXCEPT ![b] =
                                [c \in Cmds |-> IF c \in repr THEN ReproposalDeps(repr, anc, c)
                                                ELSE pdeps[b][c]]]
                 /\ tail' = [tail EXCEPT ![b] = IF repr # {} THEN {Max(repr)} ELSE anc]
       ELSE UNCHANGED <<propd, pdeps, tail>>
    /\ UNCHANGED <<exec, row, pnothing, accepted, bound, kind, edeps,
                   reporters, cut, submitted, restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, caught, prior, rep>>

\* A pending entry installs once its dependencies are at ACCEPT or
\* executed here (task-d26). An ACCEPT entry's installation is this
\* voter's acceptance at its synchronized ballot.
InstallEntry(v, c) ==
    /\ c \in pending[v]
    /\ \A d \in copyDeps[v][c] : rec[v][d].ph >= ACC \/ d \in ExecSet(v)
    /\ rec' = [rec EXCEPT ![v][c] =
                 [ph |-> IF copyKind[v][c] = K_COM THEN COM ELSE ACC,
                  deps |-> copyDeps[v][c], bal |-> sync[v]]]
    /\ accepted' = IF copyKind[v][c] = K_ACC
                   THEN [accepted EXCEPT ![sync[v]][c] = @ \cup {v}]
                   ELSE accepted
    /\ pending' = [pending EXCEPT ![v] = @ \ {c}]
    /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, propd, pdeps, pnothing,
                   bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible, envVars>>

Next ==
    \/ \E c \in Cmds : Propose(c)
    \/ \E v \in Voters, b \in Ballots, c \in Cmds : Accept(v, b, c)
    \/ \E v \in Voters, b \in Ballots, c \in Cmds : Commit(v, b, c)
    \/ \E v \in Voters, c \in Cmds : Execute(v, c)
    \/ \E v \in Voters : ExecDurable(v)
    \/ \E v, w \in Voters : CatchUpStep(v, w)
    \/ \E v \in Voters : Restart(v)
    \/ \E v \in Voters, b \in Ballots : Campaign(v, b)
    \/ \E v, w \in Voters, b \in Ballots : Promise(v, w, b)
    \/ \E v \in Voters, b \in Ballots, Q \in SUBSET Voters : Select(v, b, Q)
    \/ \E v \in Voters, b \in Ballots : LateReport(v, b)
    \/ \E v \in Voters, b \in Ballots : Install(v, b)
    \/ \E v \in Voters, c \in Cmds : InstallEntry(v, c)

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

\* A command decided at a lower ballot is never re-proposed, nor proposed
\* as a nothing: a re-proposal is a second decision (Section 4.9).
NoReproposalOfDecided ==
    \A b \in bound : \A c \in Cmds :
        kind[b][c] \in {K_REPROP, K_NOTHING} =>
            \A b2 \in Ballots : b2 < b => ~Decided(c, b2)

\* Every decision of a command is the same.
OneDecision ==
    \A c \in Cmds : \A b1, b2 \in Ballots :
        (c \in propd[b1] /\ c \in propd[b2] /\ Decided(c, b1) /\ Decided(c, b2)) =>
            /\ pdeps[b1][c] = pdeps[b2][c]
            /\ (c \in pnothing[b1] <=> c \in pnothing[b2])

\* Execution is one order at every voter.
OneOrder ==
    \A v, w \in Voters :
        \A i \in DOMAIN exec[v] : i <= Len(exec[w]) => exec[v][i] = exec[w][i]

\* Some majority of S can bind a campaign at a fresh ballot: the domain
\* can lead again once S is reachable ("progress after healing").
CanLeadAmong(S) ==
    \E cand \in S : \E Q \in SUBSET S :
        /\ cand \in Q /\ Cardinality(Q) = Maj
        /\ \A v \in Q : Len(exec[cand]) + Window >= Len(exec[v])
        /\ Binds(LIVE, Q, cand)

Progress == CanLeadAmong(Voters)

\* The installer-side rule's wait ends by catch-up: whenever the rule holds
\* a voter back from a Sync it could otherwise install, every dependency it
\* waits for was executed by a member of the quorum that bound the ballot
\* (the candidate included), so catch-up from that member brings it.
InstallWaitServed ==
    InstallerRule =>
        \A v \in Voters, b \in bound :
            (prom[v] <= b /\ sync[v] < b) =>
                \A e \in Cmds : kind[b][e] = K_COM =>
                    \A d \in edeps[b][e] :
                        (kind[b][d] \notin {K_ACC, K_COM} /\ d \notin ExecSet(v)) =>
                            \E w \in reporters[b] : d \in ExecSet(w)

\* A candidate is never held back by the rule from its own Sync: what its
\* selection leaves out of a COMMIT entry's order it executed itself, or a
\* reporter did. The code exempts a leader's own Sync on this (task-d147).
LeaderNeverWaits ==
    InstallerRule =>
        \A b \in bound :
            LET v == LeaderOf(b) IN ~(prom[v] <= b /\ sync[v] < b /\ OmitsUnexecuted(v, b))

\* No campaign met two copies of a command under different dependencies.
NoIncompatible == incompatible = 0

\* What was released stays the order: a re-execution after a crash takes
\* the order it released again, and every voter's agrees with it
\* (with "storage"; without it the released order is the executed one).
ReleasedOrder ==
    \A v, w \in Voters : \A i \in DOMAIN seen[v] :
        /\ i \in DOMAIN exec[w] => exec[w][i] = seen[v][i]
        /\ i \in DOMAIN seen[w] => seen[w][i] = seen[v][i]

\* Every command a voter executed, and so released, was decided: a
\* majority made its acceptance durable at some ballot.
ExecutedDecided ==
    \A v \in Voters : \A c \in ExecSet(v) : \E b \in Ballots : Decided(c, b)

Safety == NoReproposalOfDecided /\ OneDecision /\ OneOrder /\ ReleasedOrder /\ ExecutedDecided

\* Witness: a campaign task-d125's check refused.
NoCommitLinkRefusal == commitLinkRefusals = 0

\* Witness (task-d134 step 2): a voter holds an acceptance naming two
\* anchors and has forgotten one of them, the shape the residual starts
\* from with the code's anchors. Violated where the bound reaches it.
NoForgottenAnchor ==
    ~\E v \in Voters, c \in Cmds :
        /\ rec[v][c].ph = ACC
        /\ Cardinality(rec[v][c].deps) >= 2
        /\ \E d \in rec[v][c].deps : Forgotten(v, d)
=============================================================================
