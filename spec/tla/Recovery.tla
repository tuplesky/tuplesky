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
(*    what the candidate executed or holds at COMMIT (task-d77), the      *)
(*    link check from each entry to a dependency it does not carry        *)
(*    (task-d05, d33, d125), and task-d121's rule;                        *)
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
(* Env (below) adds the parts task-d134 step 2 and task-d135 brought in: *)
(* storage, early proposals, the network as a bag of frames, the fast     *)
(* path and the possible-fast rule, a wipe and the peer store, and reads.  *)
(* What it leaves out: payloads and admission digests, records' own       *)
(* durability (a report reads the record, not the durable row), and the   *)
(* checkpoint frontiers C <= M <= J. spec/tla/README.md lists them.       *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences, TLC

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
    \* the donor's order and rows when it served them, a crash since or not;
    \* "fast" (part 5), the fast path: followers pre-accept on their own
    \* key log, a fast quorum decides at PRE-ACCEPT, and recovery keeps
    \* what one may have decided by the possible-fast rule; "payload"
    \* (task-d135, with "fast"), a payload reaching a follower at any time;
    \* "marker" (task-d178, with "payload"), a Sync's marker written and
    \* durable in two steps, what a voter writes between them, and an
    \* entry's batch refused by the voter's later promise.
    \* @type: Set(Str);
    Env

\* The walks over dependencies are unrolled (`LatestKnown`, the
\* possible-fast rule's, `Anchor`'s encoding), so a run has at most four
\* commands: a bounded run, and a simulator trace too (sim_trace.py takes
\* none longer; Astra on #441).
KBound == 4
ASSUME K <= KBound
ASSUME FixesOff \subseteq {"d77", "d80", "d33", "d98", "pf", "peers", "confirm", "index", "d34", "d71", "d78", "d123", "d148", "d150", "d151", "d178"}
ASSUME Env \subseteq {"storage", "early", "bag", "fast", "wipe", "reads", "payload", "marker"}
ASSUME "payload" \in Env => "fast" \in Env
\* The split marker is modelled without "storage" so far: every other batch
\* is durable at once or refused.
ASSUME "marker" \in Env => "payload" \in Env /\ "storage" \notin Env
\* A wipe is modelled with the live network and without storage so far.
ASSUME "wipe" \in Env => "storage" \notin Env /\ "bag" \notin Env /\ "fast" \notin Env
ASSUME "early" \in Env => "storage" \in Env

\* @type: Str => Bool;
Fix(f) == f \notin FixesOff

Storage == "storage" \in Env
Payload == "payload" \in Env
Marker == "marker" \in Env
Early == "early" \in Env
Bag == "bag" \in Env
Fast == "fast" \in Env
Wipe == "wipe" \in Env
Reads == "reads" \in Env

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
    \* Commands catch-up installed at v whose execution is not durable yet
    \* (with "fast", installed and not yet executed too), with the record
    \* each replaced: a crash goes back to it only if the window batch was
    \* not durable (`cwin`, or either way without "fast"). A restart keeps
    \* those it does not take back until their execution is durable.
    \* @type: Int -> Set(Int);
    caught,
    \* @type: Int -> (Int -> {ph: Int, deps: Set(Int), bal: Int});
    prior,
    \* Env's "bag": the report each voter sent for a ballot when it
    \* promised it.
    \* @type: Int -> (Int -> {ph: Int -> Int, deps: Int -> Set(Int), lab: Int -> Int, path: Int -> Seq(Int), sync: Int, has: Bool});
    rep,
    \* Env's "fast". The path each record carries: the key log's chain
    \* through the command when it was pre-accepted, or the leader's once
    \* adopted (a sequence of commands, as the digest is injective).
    \* @type: Int -> (Int -> Seq(Int));
    rpath,
    \* Each voter's key log (`PathLog`): the synchronized path, the suffix
    \* pre-accepted after it, and the position of that synchronization
    \* (the ballot and number of a proposal; ballot -1 for none).
    \* @type: Int -> {synced: Seq(Int), pending: Seq(Int), pb: Int, ps: Int, ap: Set(Int)};
    plog,
    \* Each voter's key index: the commands its next initialization on the
    \* key depends on (`last` and `also`).
    \* @type: Int -> Set(Int);
    ktail,
    \* A proposal's path and number, the fast acknowledgements its leader
    \* counted as alike (path and dependencies), the commands decided
    \* fast, and the path a Sync's entry carries.
    \* @type: Int -> (Int -> Seq(Int));
    ppath,
    \* @type: Int -> (Int -> Int);
    pseq,
    \* @type: Int -> (Int -> Set(Int));
    facks,
    \* @type: Int -> Set(Int);
    fastd,
    \* @type: Int -> (Int -> Seq(Int));
    epath,
    \* With storage, the path a caught-up record had before catch-up
    \* replaced it, which a crash that loses the execution restores
    \* (task-d135; `prior`'s companion).
    \* @type: Int -> (Int -> Seq(Int));
    priorPath,
    \* With "fast" and storage, v's catch-up window (`Running`): the
    \* commands it installed, in one batch, and whether that batch is still
    \* not durable (`open`). v executes none of them before it is, and a
    \* crash then takes them all back; a window starts only once the last
    \* one has run (`install_catch_up`; task-d135; Astra on #441, rounds 1
    \* to 3).
    \* @type: Int -> {cmds: Set(Int), open: Bool, after: Set(Int), xpos: Int};
    cwin,
    \* With "payload", the ballot whose report v owes its candidate, or -1
    \* (task-d135): the report goes once what came before the promise is
    \* durable, and names what is durable then.
    \* @type: Int -> Int;
    due,
    \* With "fast" and storage, v's acceptances of new proposals not durable
    \* yet, the leader's own proposal from its pre-acceptance on: the
    \* ballot, and the record and path a crash goes back to (task-d135,
    \* protocol_sim's rows 18, 22 and 23).
    \* With `lag`, the leader's own proposal whose guard failed when it was
    \* built (a prerequisite below ACCEPT): its batch holds the record at
    \* PRE-ACCEPT alone. One whose guard passed carries its acceptance, so
    \* there is no durable PRE-ACCEPT in between (Astra on #456, round 2).
    \* @type: Int -> (Int -> {on: Bool, b: Int, r: {ph: Int, deps: Set(Int), bal: Int}, p: Seq(Int), lag: Bool, after: Set(Int), win: Bool, aw: Bool, xpos: Int, acc: Bool});
    unack,
    \* With "fast" and storage, the commands whose proposal batch at b is
    \* durable: the leader's sends of b's proposal wait for it, and early
    \* readiness with it, whether or not the batch carried the leader's
    \* acceptance (`Leader`'s proposal barrier; Astra on #456, round 2).
    \* @type: Int -> Set(Int);
    pdone,
    \* Env's "wipe" (part 6): each voter's store generation (a wipe makes
    \* a new store under the same identity); the peer store's rows, the
    \* store v recorded for w (-1: no row); and the stores a ballot's
    \* Sync counted (-1: not counted).
    \* @type: Int -> Int;
    gen,
    \* @type: Int -> (Int -> Int);
    peerRow,
    \* @type: Int -> (Int -> Int);
    counted,
    \* The commands whose COMMIT record v wrote as a row installing its
    \* Sync copy's COMMIT entry (`Follower` writes the row as it installs;
    \* Astra on #445), or over the commit it held in memory (`RowReady`): a
    \* restart keeps such a record whatever Syncs came since, where it
    \* demotes a commit held only in memory.
    \* @type: Int -> Set(Int);
    comRow,
    \* The entries of v's Sync it found committed in memory and not
    \* executed as it installed: their rows are written once ready
    \* (`RowReady`).
    \* @type: Int -> Set(Int);
    rowDue,
    \* Env's "marker". `lost`: the ACCEPT entries of a Sync v installed in
    \* memory whose batch its later promise fenced, until a batch writes
    \* their rows, each with the record and path of the row it has (`back`,
    \* `backp`); a later Sync that carries one alike writes no row of it
    \* (Astra on #485). `mark`: the ballot whose Sync marker v has
    \* written and not yet durable, or -1. `late`: the lost entries a batch
    \* behind that marker carried, `com` those decided by then. `behind`:
    \* the records new behind it, which a crash that loses the marker loses
    \* too. `kd`, `dp`, `rel` and
    \* `dem`: the copy the marker's batch writes, and what it releases and
    \* demotes, as they were when it was written.
    \* @type: Int -> {lost: Set(Int), back: Int -> {ph: Int, deps: Set(Int), bal: Int}, backp: Int -> Seq(Int), mark: Int, late: Set(Int), com: Set(Int), behind: Set(Int), kd: Int -> Int, dp: Int -> Set(Int), rel: Set(Int), dem: Set(Int)};
    mark,
    \* Env's "reads" (part 7): one current read at the leader read barrier
    \* (`reads.rs`, task-d50): its stage, ballot and leader, its index (the
    \* commands of its ballot it waits for), the commands some voter had
    \* executed when it arrived (the writes a caller can have been answered
    \* by then), and the executed order it was answered with.
    \* @type: {st: Int, b: Int, l: Int, idx: Set(Int), done: Set(Int), ans: Seq(Int)};
    rd,
    \* With "reads", what each ballot's leader proposed: its activation's
    \* re-proposals (every Sync entry but a COMMIT it executed) and its own
    \* proposals since (`Leader::read_index`'s instances; Astra on #436).
    \* @type: Int -> Set(Int);
    rprop

wipeVars == <<gen, peerRow, counted, comRow, rowDue, mark>>
fastVars == <<rpath, plog, ktail, ppath, pseq, facks, fastd, epath, priorPath, cwin, due, unack, pdone>>
envVars == <<dur, seen, deposed, sentEarly, ready, caught, prior, rep, fastVars, wipeVars, rd, rprop>>

vars == <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
          pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
          restarts, commitLinkRefusals, incompatible, envVars>>

\* @type: {st: Int, b: Int, l: Int, idx: Set(Int), done: Set(Int), ans: Seq(Int)};
NoRead == [st |-> 0, b |-> 0, l |-> 0, idx |-> {}, done |-> {}, ans |-> <<>>]

\* @type: {ph: Int, deps: Set(Int), bal: Int};
NoRec == [ph |-> NONE, deps |-> {}, bal |-> 0]

\* With "fast" and storage (task-d135, protocol_sim's rows 18, 22 and
\* 23): an acceptance is durable only with its batch,
\* and the leader's record of its own proposal only with its proposal
\* batch. Until then the voter holds it in memory, its acknowledgement
\* does not count (`accepted`), and a crash goes back to the record before
\* it (`unack`): a follower's pre-acceptance, nothing at the leader.
\* Whether v's acceptances may wait for their batch: always, but a trace
\* check lets only a voter that crashes soon hold one in memory, and takes
\* any other's as durable at once (TraceCheck's `TracePends`), which keeps
\* its search small.
Pends(v) == TRUE
NoUnack == [on |-> FALSE, b |-> 0, r |-> NoRec, p |-> <<>>, lag |-> FALSE, after |-> {}, win |-> FALSE, aw |-> FALSE, xpos |-> 0, acc |-> FALSE]
\* An acceptance pending under a catch-up window keeps its place in the
\* journal (`win`): the window's batch comes after it (Astra on #456,
\* round 5).
Unacked(v, c) == unack[v][c].on /\ (rec[v][c].bal = unack[v][c].b \/ unack[v][c].win)
\* A report waits until every batch v wrote before it is durable
\* (`report_cut` names outstanding adoptions, and `deliver_due_report`
\* waits for their barriers): no acceptance of v is in memory only, so
\* none a report names can go back at a restart (Astra on #456).
\* So does an open catch-up window's batch (`take_pending_barriers`;
\* Astra on #456, round 6).
Flushed(v) == (\A c \in Cmds : ~Unacked(v, c)) /\ ~cwin[v].open
\* A batch of the leader's that carries its acceptance, before the model's
\* acceptance step: the leader accepts as it builds the batch, so nothing
\* comes between (Astra on #456, round 9).
Building(v) == \E c \in Cmds : Unacked(v, c) /\ unack[v][c].acc /\ rec[v][c].ph = PRE
\* A caught-up row a restart reloaded: durable, nothing to go back to.
Restored == [ph |-> NONE, deps |-> {}, bal |-> -1]
NoWindow == [cmds |-> {}, open |-> FALSE, after |-> {}, xpos |-> 0]

\* The batches v holds in memory, in the order it submitted them: each
\* records those submitted before it and still pending (`after`), and
\* one made durable leaves the others' (Astra on #456, round 4).
PendingAt(v) == {d \in Cmds : Unacked(v, d)}
UnackDone(v, c) ==
    [unack EXCEPT ![v] = [d \in Cmds |-> IF d = c THEN NoUnack
                                         ELSE [unack[v][d] EXCEPT !.after = @ \ {c}]]]

\* A batch waits behind anything v submitted before it and still holds:
\* an acceptance, a catch-up window or an execution group. So even a voter
\* a trace check takes as writing at once holds one then (Astra on #456,
\* round 7).
EarlierPending(v, c) == PendingAt(v) \ {c} # {} \/ cwin[v].open \/ dur[v] < Len(exec[v])
OwnBatch(v, b, c) == Fast /\ Storage /\ (Pends(v) \/ EarlierPending(v, c))
\* A window's batch is assembled before it is submitted
\* (`install_catch_up`): once v submitted anything after it, catch-up
\* adds no command to it (Astra on #456, round 7).
WindowSealed(v) ==
    \/ \E d \in Cmds : Unacked(v, d) /\ unack[v][d].aw
    \/ Len(exec[v]) > cwin[v].xpos

\* @type: {lost: Set(Int), back: Int -> {ph: Int, deps: Set(Int), bal: Int}, backp: Int -> Seq(Int), mark: Int, late: Set(Int), com: Set(Int), behind: Set(Int), kd: Int -> Int, dp: Int -> Set(Int), rel: Set(Int), dem: Set(Int)};
NoMark == [lost |-> {}, back |-> [c \in Cmds |-> NoRec], backp |-> [c \in Cmds |-> <<>>],
           mark |-> -1, late |-> {}, com |-> {}, behind |-> {},
           kd |-> [c \in Cmds |-> K_NONE], dp |-> [c \in Cmds |-> {}],
           rel |-> {}, dem |-> {}]
\* While its marker is in flight a voter installs and activates nothing
\* (task-d20, task-d85), and a report waits for the marker's batch, which is
\* ahead (FIFO). It takes payloads in and learns decisions. It also executes
\* and promises, which are taken after `Install` here: their batches are
\* behind the marker's, so a crash that loses it loses them, and nothing
\* `Install` does depends on them.
MarkerDone(v) == mark[v].mark = -1
\* Only a restart, or "d178" off, reads which entries have no row.
RowsMatter == restarts < MaxRestarts \/ ~Fix("d178")
\* v's `mark` with the rows of S written.
\* @type: (Int, Set(Int)) => {lost: Set(Int), back: Int -> {ph: Int, deps: Set(Int), bal: Int}, backp: Int -> Seq(Int), mark: Int, late: Set(Int), com: Set(Int), behind: Set(Int), kd: Int -> Int, dp: Int -> Set(Int), rel: Set(Int), dem: Set(Int)};
RowsWritten(v, S) ==
    [mark[v] EXCEPT !.lost = @ \ S,
                    !.back = [c \in Cmds |-> IF c \in S THEN NoRec ELSE mark[v].back[c]],
                    !.backp = [c \in Cmds |-> IF c \in S THEN <<>> ELSE mark[v].backp[c]]]
\* Whether v holds a row of c as its record has it, whatever the phase
\* (`RowsHere::is_settled`, `row_current`): where the older row has the
\* record's dependencies, no batch writes c again.
Settled(v, c) ==
    c \notin mark[v].lost \/ (mark[v].back[c].ph # NONE /\ mark[v].back[c].deps = rec[v][c].deps)
\* A batch whose record names D carries the rows of what D leads to and has
\* none here (`RowsHere::unwritten`, whose walk stops at a settled command):
\* a payload's, an adoption's and an entry's (K <= 4).
\* @type: (Int, Set(Int)) => Set(Int);
Carried(v, D) ==
    LET Behind(S) == {d \in S : ~Settled(v, d)}
        Step(S) == S \cup UNION {rec[v][d].deps : d \in Behind(S)}
    IN Behind(Step(Step(Step(D))))
\* @type: {synced: Seq(Int), pending: Seq(Int), pb: Int, ps: Int, ap: Set(Int)};
NoLog == [synced |-> <<>>, pending |-> <<>>, pb |-> -1, ps |-> 0, ap |-> {}]

\* @type: {ph: Int -> Int, deps: Int -> Set(Int), lab: Int -> Int, path: Int -> Seq(Int), sync: Int, has: Bool};
NoView == [ph |-> [c \in Cmds |-> NONE], deps |-> [c \in Cmds |-> {}],
           lab |-> [c \in Cmds |-> 0], path |-> [c \in Cmds |-> <<>>], sync |-> 0, has |-> FALSE]

ExecSet(v) == {exec[v][i] : i \in DOMAIN exec[v]}

\* Position of c in v's execution order (0 when not executed).
Pos(v, c) ==
    LET is == {i \in DOMAIN exec[v] : exec[v][i] = c}
    IN IF is = {} THEN 0 ELSE CHOOSE i \in is : TRUE

\* A record retires only once its execution is durable
\* (`executions_durable_except`), so the window counts durable executions.
Forgotten(v, c) == c \in ExecSet(v) /\ Pos(v, c) <= dur[v] /\ dur[v] - Pos(v, c) >= Window

Decided(c, b) == Cardinality(accepted[b][c]) >= Maj \/ c \in fastd[b]

\* Env's "fast": a key log's head, the path its next command is
\* pre-accepted with; the path a new leader's log is anchored at (its
\* tails' digest, `anchored_path`); the demoted path a Sync gives a
\* pre-acceptance it does not release; and a re-proposal's: the leader's
\* own record's path, which its activation demoted if the record was a
\* pre-acceptance (`Leader::repropose` sends `record.path`; the Verus
\* thread's task-d142 found the model's fresh path, which no follower's
\* log reached, hid a decision lost to it). The leader encodes that path
\* once, at its activation and while it leads b: b's first acceptance of
\* the re-proposal, which waits for that activation, keeps it in `ppath`,
\* and every later one, delivered late or not, takes it from there
\* (Astra on #464, rounds 1 and 2). `NOPATH` is no proposal's path yet.
\* @type: Int => Seq(Int);
KeyHead(v) == plog[v].synced \o plog[v].pending
\* @type: Set(Int) => Seq(Int);
Anchor(ts) == << -1 - (IF 1 \in ts THEN 1 ELSE 0) - (IF 2 \in ts THEN 2 ELSE 0)
                    - (IF 3 \in ts THEN 4 ELSE 0) - (IF 4 \in ts THEN 8 ELSE 0) >>
\* @type: Seq(Int);
DEMOTED == <<0>>
\* @type: Seq(Int);
NOPATH == << -99 >>
\* @type: (Int, Int) => Seq(Int);
ReproposalPath(b, c) ==
    IF rec[LeaderOf(b)][c].ph \in {ACC, COM} THEN rpath[LeaderOf(b)][c] ELSE DEMOTED
\* The path b's acceptance of c writes: its proposal's, or the
\* re-proposal's the leader sent.
\* @type: (Int, Int) => Seq(Int);
AccPath(b, c) == IF kind[b][c] = K_NONE \/ ppath[b][c] # NOPATH THEN ppath[b][c] ELSE ReproposalPath(b, c)
\* @type: (Seq(Int), Int) => Int;
IndexOf(q, c) == IF \E i \in DOMAIN q : q[i] = c THEN CHOOSE i \in DOMAIN q : q[i] = c ELSE 0
\* `PathLog::apply`: a leader ordered c with path h, at the proposal
\* position (pb, ps), or at none (pb = -1, a Sync's entry). Every suffix
\* command before c is set aside; a position above the log's moves it to
\* h, and the suffix after c chains through it; otherwise that is set
\* aside too. `ap` is the commands applied so far (`PathLog::sync`): a
\* duplicate synchronization changes nothing (Astra on #432).
\* @type: (Int, Int, Int, Int, Seq(Int)) => {synced: Seq(Int), pending: Seq(Int), pb: Int, ps: Int, ap: Set(Int)};
Apply(v, c, pb, ps, h) ==
    LET q == plog[v].pending
        i == IndexOf(q, c)
        after == IF i > 0 THEN SubSeq(q, i + 1, Len(q)) ELSE <<>>
        moves == pb # -1 /\ (plog[v].pb = -1 \/ pb # plog[v].pb \/ ps > plog[v].ps)
    IN IF c \in plog[v].ap THEN plog[v]
       ELSE IF moves THEN [synced |-> h, pending |-> after, pb |-> pb, ps |-> ps,
                           ap |-> plog[v].ap \cup {c}]
       ELSE [plog[v] EXCEPT !.pending = <<>>, !.ap = @ \cup {c}]
\* @type: (Seq(Int), Set(Int)) => Seq(Int);
Without(q, Gone) == SelectSeq(q, LAMBDA x : x \notin Gone)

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
    /\ rpath = [v \in Voters |-> [c \in Cmds |-> <<>>]]
    /\ plog = [v \in Voters |-> NoLog]
    /\ ktail = [v \in Voters |-> {}]
    /\ ppath = [b \in Ballots |-> [c \in Cmds |-> NOPATH]]
    /\ pseq = [b \in Ballots |-> [c \in Cmds |-> 0]]
    /\ facks = [b \in Ballots |-> [c \in Cmds |-> {}]]
    /\ fastd = [b \in Ballots |-> {}]
    /\ epath = [b \in Ballots |-> [c \in Cmds |-> <<>>]]
    /\ priorPath = [v \in Voters |-> [c \in Cmds |-> <<>>]]
    /\ cwin = [v \in Voters |-> NoWindow]
    /\ due = [v \in Voters |-> -1]
    /\ unack = [v \in Voters |-> [c \in Cmds |-> NoUnack]]
    /\ pdone = [b \in Ballots |-> {}]
    /\ gen = [v \in Voters |-> 0]
    /\ peerRow = [v \in Voters |-> [w \in Voters |-> -1]]
    /\ counted = [b \in Ballots |-> [w \in Voters |-> -1]]
    /\ comRow = [v \in Voters |-> {}]
    /\ rowDue = [v \in Voters |-> {}]
    /\ mark = [v \in Voters |-> NoMark]
    /\ rd = NoRead
    /\ rprop = [b \in Ballots |-> {}]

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
    \/ ~Storage /\ (v # LeaderOf(b) \/ b \notin deposed)
    \/ v = LeaderOf(b) /\ b \notin deposed
    \/ /\ v # LeaderOf(b)
       /\ \/ LeaderOf(b) \in accepted[b][c]
          \* With "fast": the leader's proposal batch durable, with its
          \* acceptance or before it (Astra on #456, round 2).
          \/ c \in pdone[b]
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

\* l still leads b as far as it knows: synchronized and promised at b and,
\* with storage, not deposed by a restart (`refusal_of` in `reads.rs`).
LeadsAt(l, b) ==
    /\ sync[l] = b /\ prom[l] = b
    /\ (Storage \/ Fast) => b \notin deposed

\* An entry of v's Sync over a commit it holds in memory, not executed
\* there (`rowDue`): installing leaves the record as it is, and the
\* entry's row is written once it is ready (`Follower::advance_sync`
\* persists the committed record; Astra on #445, rounds 5 and 6). A
\* restart finds each such row written or not, unless a write that had
\* to follow it was durable (`WriteQueued`).
RowReady(v) ==
    {c \in rowDue[v] : /\ rec[v][c].ph = COM
                      /\ \A d \in copyDeps[v][c] : rec[v][d].ph >= ACC \/ d \in ExecSet(v)}

\* `comRow` and `rowDue` tell restart outcomes apart, and nothing else
\* reads them: once no restart is left, they stay empty (Astra on #445,
\* round 7, for bounds with none).
RowGhosts == restarts < MaxRestarts

\* A report waits for every batch queued before its cut to be durable
\* (`report_cut`'s barrier; `deliver_due_report`), so once a report of the
\* voters in S is counted, or sent, each Sync row they had queued, one
\* ready to write, is written: no later crash takes it back (Astra on
\* #445, round 7). So does a late report, and an acceptance, whose row
\* the model takes as durable when it is made (round 8). Other records
\* the model keeps from the step that makes them (a pre-acceptance, an
\* entry's install) leave the row's outcome open: more crash outcomes
\* than the code has, none fewer.
WriteQueued(S) ==
    /\ comRow' = IF RowGhosts
                 THEN [w \in Voters |-> IF w \in S THEN comRow[w] \cup RowReady(w) ELSE comRow[w]]
                 ELSE comRow
    /\ rowDue' = IF RowGhosts
                 THEN [w \in Voters |-> IF w \in S THEN rowDue[w] \ RowReady(w) ELSE rowDue[w]]
                 ELSE rowDue

\* v's COMMIT rows once a batch has written those of what D leads to
\* (`Carried`): a command decided is written as decided.
\* @type: (Int, Set(Int)) => Set(Int);
ComWritten(v, D) ==
    IF RowGhosts THEN comRow[v] \cup {c \in Carried(v, D) : rec[v][c].ph = COM} ELSE comRow[v]

\* The leader of a bound ballot it is synchronized at proposes a new
\* command after the last one it ordered (one conflict key: a chain).
Propose(c) ==
    \E b \in bound :
        LET l == LeaderOf(b) IN
        /\ LeadsAt(l, b)
        \* With "fast" and storage a client presents a command again whose
        \* proposal was lost everywhere: no voter holds it, but for its
        \* payload's pre-acceptance at b, as it arrives again.
        /\ \/ c \notin submitted
           \* With "fast" a client presents a command again that b's Sync left
           \* out: a voter outside b's quorum may hold it, even decided fast
           \* there (task-d148, the Verus thread's `Stale` history).
           \/ Fast /\ kind[b][c] = K_NONE
           \/ /\ Fast /\ Storage
              /\ \A w \in Voters : /\ c \notin ExecSet(w)
                                  /\ \/ rec[w][c].ph = NONE
                                     \/ rec[w][c].ph = PRE /\ rec[w][c].bal = b
        \* A command whose payload reached a follower first can be one a
        \* selection re-proposed: a leader that holds it does not propose
        \* it again (`CommandTable::initialize` refuses it).
        /\ c \notin propd[b] /\ rec[l][c].ph = NONE /\ c \notin ExecSet(l)
        /\ submitted' = submitted \cup {c}
        /\ propd' = [propd EXCEPT ![b] = @ \cup {c}]
        /\ pdeps' = [pdeps EXCEPT ![b][c] = tail[b]]
        /\ tail' = [tail EXCEPT ![b] = {c}]
        /\ rprop' = IF Reads THEN [rprop EXCEPT ![b] = @ \cup {c}] ELSE rprop
        /\ sentEarly' = IF Early /\ EarlyReady(b)
                        THEN [sentEarly EXCEPT ![b] = @ \cup {c}] ELSE sentEarly
        \* With "fast" the leader initializes c on its key log: its record
        \* at PRE-ACCEPT, and the path the proposal carries.
        /\ IF Fast
           THEN LET h == KeyHead(l) \o <<c>>
                    \* guard_accept at the leader as the proposal is built:
                    \* a prerequisite the leader proposed itself and is to
                    \* accept with it (its guard passed) counts as accepted.
                    ok == \A d \in tail[b] : \/ rec[l][d].ph >= ACC \/ d \in ExecSet(l)
                                            \/ /\ Unacked(l, d) /\ ~unack[l][d].lag
                                               /\ rec[l][d].ph = PRE /\ d \in propd[b]
                    held == Fast /\ Storage /\ (OwnBatch(l, b, c) \/ ok)
                IN
                /\ rec' = [rec EXCEPT ![l][c] = [ph |-> PRE, deps |-> tail[b], bal |-> b]]
                \* Held in memory until its batch is durable; with its guard
                \* passed, until the leader's acceptance (`Accept`) too. That
                \* batch carries the acceptance (`acc`): the leader accepts
                \* as it builds it (`leader.rs`; Astra on #456, round 8).
                /\ unack' = IF held
                            THEN [unack EXCEPT ![l][c] = [on |-> TRUE, b |-> b, r |-> NoRec, p |-> <<>>, lag |-> ~ok,
                                                                    after |-> PendingAt(l), win |-> FALSE,
                                                                    aw |-> cwin[l].open, xpos |-> Len(exec[l]), acc |-> ok]]
                            ELSE unack
                \* A batch durable at once holds the proposal at PRE-ACCEPT
                \* when the guard failed.
                /\ pdone' = IF Fast /\ Storage /\ ~held THEN [pdone EXCEPT ![b] = @ \cup {c}] ELSE pdone
                /\ ready' = IF Early /\ Fast /\ Storage /\ ~held THEN ready \cup {b} ELSE ready
                \* That batch is behind the Sync rows queued before it, as
                \* when it completes later (`AcceptDurable`; Astra on #456,
                \* round 3).
                /\ IF Fast /\ Storage /\ ~held THEN WriteQueued({l}) ELSE UNCHANGED <<comRow, rowDue>>
                /\ rpath' = [rpath EXCEPT ![l][c] = h]
                /\ plog' = [plog EXCEPT ![l].pending = Append(@, c)]
                /\ ktail' = [ktail EXCEPT ![l] = {c}]
                /\ ppath' = [ppath EXCEPT ![b][c] = h]
                /\ pseq' = [pseq EXCEPT ![b][c] = Cardinality(propd[b]) + 1]
                \* An acknowledgement that came before the proposal was
                \* held, and counts now if it is alike (`Leader::hold_vote`).
                /\ facks' = [facks EXCEPT ![b][c] =
                               {w \in facks[b][c] \ {l} :
                                  /\ rec[w][c].ph = PRE /\ rec[w][c].bal = b
                                  /\ (rec[w][c].deps = tail[b] \/ ~Fix("d34"))
                                  /\ rpath[w][c] = h}]
           ELSE UNCHANGED <<rec, rpath, plog, ktail, ppath, pseq, facks, unack, pdone, ready, comRow, rowDue>>
        /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, pending, pnothing,
                       accepted, bound, kind, edeps, reporters, cut, restarts,
                       commitLinkRefusals, incompatible,
                       dur, seen, deposed, caught, prior, rep, fastd, epath, priorPath, cwin, due,
                       gen, peerRow, counted, mark, rd>>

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
    \* With "fast" a new command's proposal waits for its payload, whose
    \* arrival pre-accepted it (PreAccept).
    /\ Fast /\ kind[b][c] = K_NONE => rec[v][c].ph = PRE
    /\ c \notin ExecSet(v)
    /\ \A d \in pdeps[b][c] : rec[v][d].ph >= ACC \/ d \in ExecSet(v)
    \* Where the guard failed (`lag`), the leader adopts its proposal in a
    \* batch of its own once the proposal batch is durable
    \* (`Proposals::unaccepted`; Astra on #456, round 5).
    /\ ~(Unacked(v, c) /\ unack[v][c].lag)
    \* With "fast" a re-proposal's path is the one its leader sent once
    \* activated at b (`Leader::repropose`; Astra on #464).
    /\ Fast /\ kind[b][c] # K_NONE /\ ppath[b][c] = NOPATH => LeadsAt(LeaderOf(b), b)
    /\ mark' = [mark EXCEPT ![v] = RowsWritten(v, Carried(v, pdeps[b][c]))]
    /\ rec' = [rec EXCEPT ![v][c] = [ph |-> ACC, deps |-> pdeps[b][c], bal |-> b]]
    \* With "fast" and storage an acceptance of a new proposal counts once
    \* its batch is durable (`AcceptDurable`).
    /\ accepted' = IF OwnBatch(v, b, c) THEN accepted
                   ELSE [accepted EXCEPT ![b][c] = @ \cup {v}]
    /\ unack' = IF OwnBatch(v, b, c)
                \* The leader's proposal batch carries its acceptance where
                \* the guard passed.
                THEN IF Unacked(v, c) /\ unack[v][c].b = b THEN [unack EXCEPT ![v][c].acc = TRUE]
                     ELSE [unack EXCEPT ![v][c] = [on |-> TRUE, b |-> b, r |-> rec[v][c], p |-> rpath[v][c], lag |-> FALSE,
                                                   after |-> PendingAt(v), win |-> FALSE,
                                                   aw |-> cwin[v].open, xpos |-> Len(exec[v]), acc |-> TRUE]]
                \* Durable at once: the leader's proposal, held for its
                \* acceptance, with it.
                ELSE UnackDone(v, c)
    /\ ready' = IF Early /\ v = LeaderOf(b) /\ ~OwnBatch(v, b, c) THEN ready \cup {b} ELSE ready
    /\ pdone' = IF Fast /\ Storage /\ v = LeaderOf(b) /\ ~OwnBatch(v, b, c)
                THEN [pdone EXCEPT ![b] = @ \cup {c}] ELSE pdone
    \* The record takes the leader's path, and the key log the leader's
    \* order (`CommandTable::adopt`, `PathLog::sync`).
    /\ IF Fast
       THEN LET h == AccPath(b, c) IN
            /\ rpath' = [rpath EXCEPT ![v][c] = h]
            /\ plog' = [plog EXCEPT ![v] = Apply(v, c, b, pseq[b][c], h)]
            /\ ppath' = [ppath EXCEPT ![b][c] = h]
       ELSE UNCHANGED <<rpath, plog, ppath>>
    /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, caught, prior, rep,
                   ktail, pseq, facks, fastd, epath, priorPath, cwin, due,
                   gen, peerRow, counted, rd, rprop>>
    \* The acceptance's row is durable at once here, and the journal is
    \* FIFO: every Sync row v had queued before it is written too (Astra on
    \* #445, round 8). With its own batch, once that is (`AcceptDurable`).
    /\ IF OwnBatch(v, b, c) THEN UNCHANGED <<comRow, rowDue>>
       ELSE /\ comRow' = IF RowGhosts
                         THEN [comRow EXCEPT ![v] = ComWritten(v, pdeps[b][c]) \cup RowReady(v)]
                         ELSE comRow
            /\ rowDue' = IF RowGhosts THEN [rowDue EXCEPT ![v] = @ \ RowReady(v)] ELSE rowDue

\* A voter that accepted b's proposal learns that it was decided. (One
\* that holds it below ACCEPT learns the decision through catch-up here:
\* its restart then goes back to the acceptance it made durable.)
Commit(v, b, c) ==
    /\ c \in propd[b]
    /\ MayCommit(b, c)
    /\ sync[v] = b
    \* A command decided fast commits, as any, at a voter that adopted it
    \* (`Learner` tries only the table's commands at ACCEPT; Astra on #432).
    /\ rec[v][c].ph = ACC /\ rec[v][c].bal = b
    \* An entry whose batch was refused is in the table, and pending.
    /\ c \notin pending[v] \/ (Marker /\ rec[v][c].deps = copyDeps[v][c])
    /\ c \notin ExecSet(v)
    /\ rec' = [rec EXCEPT ![v][c] = [ph |-> COM, deps |-> pdeps[b][c], bal |-> b]]
    \* A commit writes no row: one its refused entry left without is written
    \* before it executes (`Execute`), and a crash until then has none.
    /\ pending' = [pending EXCEPT ![v] = @ \ {c}]
    /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   rpath, plog, ktail, ppath, pseq, facks, fastd, epath, priorPath, cwin, unack, pdone, due, gen, peerRow, counted, comRow, rowDue, mark, rd, rprop>>

\* Env's "fast": a follower synchronized at b pre-accepts b's new command
\* c when its payload arrives, on its own key log: depending on its key's
\* latest commands, with the path through its log (`CommandTable::
\* initialize`). A fast-set member's acknowledgement the leader counts
\* toward a fast quorum when it carries the proposal's path and
\* dependencies (`VoteSet::learned_by`).
PreAccept(v, b, c) ==
    /\ Fast
    \* With Env's "payload" (task-d135): every voter is sent the submission,
    \* and a client presents it again, so its payload can reach a follower
    \* before the leader proposes it, or long after, and while the follower
    \* is promised past its Sync. It pre-accepts it then all the same; its
    \* acknowledgement counts only for the ballot it is promised and
    \* synchronized at. Without it, the payload follows the proposal.
    /\ IF Payload THEN TRUE
       ELSE c \in propd[b] /\ kind[b][c] = K_NONE /\ prom[v] = b
    \* A leader proposes; one deposed by its restart came back a follower
    \* at its ballot, and pre-accepts as one (task-d135's traces).
    /\ IF v = LeaderOf(b) THEN b \in deposed ELSE TRUE
    /\ sync[v] = b
    /\ rec[v][c].ph = NONE /\ c \notin ExecSet(v)
    \* Not one the marker in flight releases (`Sought::releasing`).
    /\ c \notin mark[v].rel
    /\ LET d == ktail[v] \ {c}
           h == KeyHead(v) \o <<c>>
           \* `Follower::votes_fast`: a fast-set member promised and
           \* synchronized at b, with no entry of its Sync still waiting
           \* to install (task-d150; "d150" in FixesOff: as before). A
           \* pre-acceptance that is no vote keeps the demoted path (task-d74).
           votes == /\ prom[v] = b /\ v \in FastSet(b)
                    /\ Fix("d150") => pending[v] = {}
       IN /\ rec' = [rec EXCEPT ![v][c] = [ph |-> PRE, deps |-> d, bal |-> b]]
          /\ rpath' = [rpath EXCEPT ![v][c] = IF votes THEN h ELSE DEMOTED]
          /\ plog' = [plog EXCEPT ![v].pending = Append(@, c)]
          /\ ktail' = [ktail EXCEPT ![v] = {c}]
          \* ("d34" in FixesOff: an acknowledgement counts on its path alone,
          \* as before task-d34's part 2.)
          \* An acknowledgement sent before the proposal is held, and the
          \* proposal counts it if it is alike (Propose).
          /\ facks' = IF /\ votes
                         /\ \/ c \notin propd[b]
                            \/ /\ kind[b][c] = K_NONE
                               /\ (d = pdeps[b][c] \/ ~Fix("d34")) /\ h = ppath[b][c]
                      THEN [facks EXCEPT ![b][c] = @ \cup {v}] ELSE facks
    \* Its batch carries the rows of what it names that this voter holds no
    \* row of, behind a marker in flight. Each is written as that marker
    \* leaves it (`durability::as_written`, task-d178), and one it releases
    \* not at all (`Follower::leaves`); before ("d178" in FixesOff), as the
    \* table had it (`Install`).
    \* A command decided since is written as decided, after the marker.
    /\ LET D == Carried(v, ktail[v] \ {c})
           \* Those a batch behind the marker has not written yet.
           W == {d \in D \ mark[v].late : ~Fix("d178") \/ d \notin mark[v].rel \/ rec[v][d].ph = COM}
           decided == {d \in W : rec[v][d].ph = COM}
       IN
       mark' = IF MarkerDone(v) THEN [mark EXCEPT ![v] = RowsWritten(v, D)]
               ELSE [mark EXCEPT ![v].late = @ \cup W,
                                 ![v].com = IF RowGhosts THEN @ \cup decided ELSE @,
                                 ![v].rel = @ \ decided,
                                 ![v].dem = @ \ decided,
                                 ![v].behind = IF RowGhosts THEN @ \cup {c} ELSE @]
    /\ comRow' = IF MarkerDone(v) THEN [comRow EXCEPT ![v] = ComWritten(v, ktail[v] \ {c})] ELSE comRow
    /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   ppath, pseq, fastd, epath, priorPath, cwin, unack, pdone, due, gen, peerRow, counted, rowDue, rd, rprop>>

\* b's leader, still leading b, learns c decided fast: the fast set's
\* acknowledgements alike with its proposal, its own counted, make the
\* fast size.
FastCommit(b, c) ==
    /\ Fast
    /\ c \in propd[b] /\ kind[b][c] = K_NONE
    /\ c \notin fastd[b]
    /\ LeadsAt(LeaderOf(b), b)
    \* With storage the leader's own vote is its reply, which waits for the
    \* proposal batch (`LeaderReply` requires the batch's barrier).
    /\ Storage => c \in pdone[b]
    /\ Cardinality(facks[b][c]) + 1 >= Cardinality(FastSet(b))
    /\ fastd' = [fastd EXCEPT ![b] = @ \cup {c}]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   rpath, plog, ktail, ppath, pseq, facks, epath, priorPath, cwin, unack, pdone, due, wipeVars, rd, rprop>>

\* The released order: v's executed order once it is longer than any
\* before it (a re-execution after a crash re-releases what was seen).
\* @type: (Int, Int) => Seq(Int);
Seen(v, c) ==
    IF Len(exec[v]) >= Len(seen[v]) THEN Append(exec[v], c) ELSE seen[v]

Execute(v, c) ==
    /\ MarkerDone(v)
    /\ rec[v][c].ph = COM
    /\ c \notin ExecSet(v)
    \* A command catch-up installed runs once its window batch is durable
    \* (`next_executable`).
    /\ ~(cwin[v].open /\ c \in cwin[v].cmds)
    /\ \A d \in rec[v][c].deps : d \in ExecSet(v)
    /\ exec' = [exec EXCEPT ![v] = Append(@, c)]
    /\ row' = [row EXCEPT ![v][c] = rec[v][c].deps]
    /\ dur' = IF Storage THEN dur ELSE [dur EXCEPT ![v] = Len(exec[v]) + 1]
    /\ seen' = [seen EXCEPT ![v] = Seen(v, c)]
    \* Over a row of its decision, written ahead of it (`carry_stale`).
    /\ mark' = [mark EXCEPT ![v] = RowsWritten(v, {c})]
    /\ UNCHANGED <<rec, prom, sync, copyKind, copyDeps, pending, propd, pdeps, pnothing,
                   accepted, bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible, deposed, sentEarly, ready, caught, prior,
                   rep, fastVars, gen, peerRow, counted, comRow, rowDue, rd, rprop>>

\* What b's acceptance of c writes: the record and the path (`Accept`).
AccRec(b, c) == [ph |-> ACC, deps |-> pdeps[b][c], bal |-> b]
\* What v's pending batch of c writes: the acceptance, or the leader's
\* proposal at PRE-ACCEPT alone where its guard failed (Gemini on #456: a
\* window's COMMIT over that proposal is no acceptance).
DoneRec(v, c) ==
    IF unack[v][c].acc THEN AccRec(unack[v][c].b, c)
    ELSE [ph |-> PRE, deps |-> pdeps[unack[v][c].b][c], bal |-> unack[v][c].b]
DonePath(v, c) == IF unack[v][c].acc THEN AccPath(unack[v][c].b, c) ELSE ppath[unack[v][c].b][c]

\* Storage: the journal batch carrying v's next execution group becomes
\* durable (D moves on; a live `Indeterminate` that `reconcile` finds
\* durable is this step, and one it finds not durable stops the voter,
\* which is Restart).
\* With "fast" and storage: v's batch with its acceptance of c at b
\* becomes durable, the leader's proposal batch while it still leads b,
\* and the acceptance counts. The leader's proposal batch can be durable
\* while its record is still at PRE-ACCEPT, where the guard failed as the
\* proposal was built (`lag`): the record is then durable, its sends go,
\* and nothing counts yet (Astra on #456, rounds 1 and 2).
AcceptDurable(v, b, c) ==
    /\ Fast /\ Storage
    /\ c \in propd[b]
    /\ v \notin accepted[b][c]
    /\ Unacked(v, c) /\ unack[v][c].b = b
    \* A batch with the acceptance completes once the model took the
    \* acceptance step, or a catch-up window committed c over the held
    \* proposal (the batch has the acceptance all the same); the leader's
    \* proposal batch alone, where its guard failed, completes without one
    \* (Gemini on #456; Astra on #456, round 8).
    /\ IF unack[v][c].acc THEN rec[v][c].ph >= ACC
       ELSE v = LeaderOf(b) /\ unack[v][c].lag
    \* The journal is FIFO: every batch v submitted before this one is
    \* durable first (Astra on #456, rounds 3 and 4).
    /\ \A d \in unack[v][c].after : ~Unacked(v, d)
    \* So is a catch-up window or an execution group submitted before it
    \* (one journal for all three; Astra on #456, round 6).
    /\ ~unack[v][c].aw
    /\ dur[v] >= unack[v][c].xpos
    /\ v = LeaderOf(b) => b \notin deposed
    /\ accepted' = IF unack[v][c].acc THEN [accepted EXCEPT ![b][c] = @ \cup {v}]
                   ELSE accepted
    /\ unack' = UnackDone(v, c)
    \* Under an open catch-up window, a lost window now goes back to this
    \* acceptance (Astra on #456, round 5).
    /\ IF unack[v][c].win /\ prior[v][c] # Restored
       THEN /\ prior' = [prior EXCEPT ![v][c] = DoneRec(v, c)]
            /\ priorPath' = [priorPath EXCEPT ![v][c] = DonePath(v, c)]
       ELSE UNCHANGED <<prior, priorPath>>
    \* A proposal batch of the leadership durable (`early_ready`).
    /\ ready' = IF Early /\ v = LeaderOf(b) THEN ready \cup {b} ELSE ready
    \* The leader's proposal batch: its sends go now (`Reached`).
    /\ pdone' = IF v = LeaderOf(b) THEN [pdone EXCEPT ![b] = @ \cup {c}] ELSE pdone
    \* The Sync rows queued before it are written (FIFO; a row made ready
    \* since the acceptance is taken as written too: the model keeps no
    \* mark of when a row was queued).
    /\ WriteQueued({v})
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, caught, rep, rpath, plog, ktail, ppath,
                   pseq, facks, fastd, epath, cwin, due, gen, peerRow, counted, mark, rd, rprop>>

ExecDurable(v) ==
    /\ Storage
    /\ dur[v] < Len(exec[v])
    \* Behind the acceptances and the window submitted before it (FIFO;
    \* Astra on #456, round 6).
    /\ \A d \in Cmds : Unacked(v, d) => unack[v][d].xpos > dur[v]
    /\ cwin[v].open => cwin[v].xpos > dur[v]
    /\ dur' = [dur EXCEPT ![v] = @ + 1]
    /\ caught' = [caught EXCEPT ![v] = @ \ {exec[v][dur[v] + 1]}]
    /\ prior' = [prior EXCEPT ![v][exec[v][dur[v] + 1]] = NoRec]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible, seen, deposed, sentEarly, ready,
                   rep, fastVars, wipeVars, rd, rprop>>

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

\* With "fast", catch-up installs a page's commands at COMMIT, and the
\* voter executes them after (`install_pulled`, then its materializer), as
\* protocol_sim's traces show (task-d135): a page's next command is the
\* first it has not installed (`caught`), whatever record it holds there:
\* a COMMIT held only in memory is written in the window's batch too
\* (`install_pulled`; Astra on #441, round 4). Without it, a command is
\* installed and executed in one step, as the runs before task-d135 take
\* it.

CatchUpStep(v, w) ==
    /\ CatchUp
    /\ v # w
    /\ MarkerDone(v)
    /\ Len(exec[v]) < Len(PageOrder(w))
    /\ \A i \in DOMAIN exec[v] : exec[v][i] = PageOrder(w)[i]
    /\ LET pg == PageOrder(w)
           todo == {i \in (Len(exec[v]) + 1)..Len(pg) : ~(Fast /\ pg[i] \in caught[v])}
       IN todo # {} /\ \E j \in todo : (\A i \in todo : j <= i) /\
       LET c == pg[j] IN
       /\ rec' = [rec EXCEPT ![v][c] = [ph |-> COM, deps |-> PageRow(w, c), bal |-> sync[v]]]
       /\ IF Fast
          THEN UNCHANGED <<exec, row, dur, seen>>
          ELSE /\ exec' = [exec EXCEPT ![v] = Append(@, c)]
               /\ row' = [row EXCEPT ![v][c] = PageRow(w, c)]
               /\ dur' = IF Storage THEN dur ELSE [dur EXCEPT ![v] = Len(exec[v]) + 1]
               /\ seen' = [seen EXCEPT ![v] = Seen(v, c)]
       /\ pending' = [pending EXCEPT ![v] = @ \ {c}]
       /\ mark' = [mark EXCEPT ![v] = RowsWritten(v, {c})]
       /\ caught' = IF Storage \/ Fast THEN [caught EXCEPT ![v] = @ \cup {c}] ELSE caught
       \* A row a restart reloaded stays durable however often it is
       \* pulled again (Astra on #441, round 4).
       \* What a lost window goes back to is the durable record: under an
       \* acceptance not durable yet, the one before it.
       /\ prior' = IF Storage
                  THEN [prior EXCEPT ![v][c] = IF @ = Restored THEN @
                                               ELSE IF Unacked(v, c) THEN unack[v][c].r
                                               ELSE rec[v][c]]
                  ELSE prior
       \* An acceptance pending under it stays so, ahead of the window's
       \* batch (Astra on #456, round 5).
       /\ unack' = IF Unacked(v, c) THEN [unack EXCEPT ![v][c].win = TRUE] ELSE unack
       \* With "fast" the record takes the decided path, and a command new
       \* here becomes its key's latest, outside the log's suffix
       \* (`initialize_installed`, `PathLog::install`, `adopt`).
       /\ IF Fast
          THEN /\ rpath' = [rpath EXCEPT ![v][c] = rpath[w][c]]
               /\ ktail' = IF rec[v][c].ph = NONE THEN [ktail EXCEPT ![v] = {c}] ELSE ktail
               /\ priorPath' = IF Storage
                               THEN [priorPath EXCEPT ![v][c] = IF Unacked(v, c) THEN unack[v][c].p
                                                                ELSE rpath[v][c]]
                               ELSE priorPath
               \* c joins the window's batch while it is written, or starts
               \* the next window once the last one has run.
               /\ IF Storage
                  THEN /\ IF cwin[v].open THEN ~WindowSealed(v) ELSE cwin[v].cmds \subseteq ExecSet(v)
                       /\ cwin' = [cwin EXCEPT ![v] =
                                    IF @.open THEN [@ EXCEPT !.cmds = @ \cup {c}]
                                    ELSE [cmds |-> {c}, open |-> TRUE,
                                          after |-> PendingAt(v), xpos |-> Len(exec[v])]]
                  ELSE UNCHANGED cwin
          ELSE UNCHANGED <<rpath, ktail, priorPath, cwin>>
    /\ UNCHANGED <<prom, sync, copyKind, copyDeps, propd, pdeps, pnothing, accepted,
                   bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible, deposed, sentEarly, ready, rep,
                   plog, ppath, pseq, facks, fastd, epath, due, pdone, gen, peerRow, counted, comRow, rowDue, rd, rprop>>

\* With "fast" and storage: v's catch-up window batch becomes durable, all
\* its commands' dependency and payload rows at once (one `PersistBatch`
\* from `install_catch_up`; Astra on #441, round 2).
WindowDurable(v) ==
    /\ cwin[v].open
    \* Behind the acceptances and execution groups submitted before it
    \* (FIFO; Astra on #456, rounds 5 and 6).
    /\ \A d \in cwin[v].after : ~Unacked(v, d)
    /\ dur[v] >= cwin[v].xpos
    /\ cwin' = [cwin EXCEPT ![v].open = FALSE]
    \* Acceptances submitted behind it may follow.
    /\ unack' = [unack EXCEPT ![v] = [d \in Cmds |-> [unack[v][d] EXCEPT !.aw = FALSE]]]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible, dur, seen, deposed, sentEarly,
                   ready, caught, prior, rep, rpath, plog, ktail, ppath, pseq, facks, fastd,
                   epath, priorPath, due, pdone, wipeVars, rd, rprop>>

\* A phase a report names as undecided, which a Sync that does not name the
\* command releases (task-d24): one rule for the live rows, the rows a
\* restart restores and the release.
IsUndecided(ph) == ph \in {PRE, ACC}
\* What v's report names and its later Sync may release (`report_cut`). The
\* code's report names a Sync entry that waits to be installed too, which the
\* cut has here only with Env's "marker" (task-d178): without it, one that is
\* installed after the promise is demoted where the code releases it. A
\* restart rebuilds the cut from the rows alone, before the Sync resumes
\* (Astra on #485, round 3).
\* @type: (Int -> {ph: Int, deps: Set(Int), bal: Int}, Set(Int)) => Set(Int);
CutOf(r, waiting) ==
    {c \in Cmds : IsUndecided(r[c].ph)} \cup (IF Marker THEN waiting ELSE {})

\* A commit is not written as a row: after a restart a voter holds its
\* acceptance, and knows the commit only from its Sync row (task-d80).
\* A voter that promised past its Sync rebuilds its report cut from the
\* rows it restored undecided, as the code does: a commit it held at the
\* cut and lost in the restart is in the cut again (Astra, #421 round 2).
\* With "storage", the crash keeps the executions durable through D and
\* any prefix of those after it (a group's batch may have reached the disk
\* unacknowledged); an execution it loses goes back to the record it
\* executed from, as its row says: the acceptance, even under the Sync
\* row's commit, which a report still overlays (task-d135's traces). A record
\* catch-up installed is a row at COMMIT once its window batch is durable
\* (`install_pulled`), and comes back as it is; before, the crash takes
\* it back to the record catch-up replaced, with its path. With "fast"
\* the window's durability is `cwin`; without, catch-up installs and
\* executes in one step, so a lost execution of one caught up may come
\* back either way (Astra on #441). A leader, or a candidate, comes back
\* following.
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
       \* An entry's row over a commit held in memory, not executed and
       \* not yet written, ready or not: the Sync row may be durable
       \* before the entry's batch (Astra on #445, round 7).
       \/ \E c \in rowDue[v] : rec[v][c].ph = COM /\ c \notin ExecSet(v)
       \* With the fast path a restart rebuilds the key log from the records,
       \* and a leader comes back as a follower.
       \/ Fast
    /\ k >= dur[v] /\ k <= Len(exec[v])
    /\ ~Storage => k = Len(exec[v])
    /\ LET lost0 == {exec[v][i] : i \in {j \in DOMAIN exec[v] : j > k}} IN
       \* A lost window under the Sync row's commit keeps that commit.
       \* An execution group the crash keeps was written after the window
       \* and the acceptances submitted before it (FIFO; Astra on #456,
       \* round 6).
       \E back \in IF Fast THEN {{c \in (IF cwin[v].open /\ cwin[v].xpos >= k THEN cwin[v].cmds ELSE {}) :
                                   copyKind[v][c] # K_COM}}
                   ELSE SUBSET {c \in lost0 \cap caught[v] : copyKind[v][c] # K_COM /\ prior[v][c] # Restored} :
       \E wrote \in SUBSET RowReady(v) :
       LET kept == SubSeq(exec[v], 1, k)
           lost == lost0
           \* A record comes back as its row: the Sync row's commit
           \* does not make it one (task-d135's traces; the report
           \* still overlays it, `Overlaid`).
           \* An acceptance not durable yet goes back, unless an execution
           \* the crash keeps, written after it, is durable.
           keptSet == {kept[i] : i \in DOMAIN kept}
           \* An acceptance under the lost window, submitted before a kept
           \* execution group, is durable: the window goes back to it
           \* (Astra on #456, round 7).
           early(c) == Unacked(v, c) /\ unack[v][c].win /\ unack[v][c].xpos < k /\ prior[v][c] # Restored
           \* The leader's proposal batch with its acceptance, before a kept
           \* execution group, where the model has not taken the acceptance
           \* step yet: the batch has ACCEPT (Astra on #456, round 8).
           heldAcc(c) == /\ Unacked(v, c) /\ ~unack[v][c].win /\ unack[v][c].xpos < k
                         /\ unack[v][c].acc /\ rec[v][c].ph = PRE
           \* What has no row but an older one. A COMMIT row written since,
           \* or at the crash, is one (Astra on #485, round 3).
           rowless == {c \in mark[v].lost : ~(c \in comRow[v] \cup wrote /\ rec[v][c].ph = COM)}
           r1 == [c \in Cmds |-> IF c \in back THEN IF early(c) THEN DoneRec(v, c) ELSE prior[v][c]
                                 ELSE IF Unacked(v, c) /\ ~unack[v][c].win /\ unack[v][c].xpos >= k THEN unack[v][c].r
                                 ELSE IF heldAcc(c) THEN DoneRec(v, c)
                                 \* An entry whose batch was refused has its older row.
                                 ELSE IF c \in rowless THEN mark[v].back[c]
                                 \* A record written behind a marker the crash loses.
                                 ELSE IF c \in mark[v].behind THEN NoRec
                                 ELSE rec[v][c]]
           \* Caught-up rows whose window is durable stay at COMMIT, through
           \* any number of restarts until the execution is durable
           \* (Astra on #441, round 2).
           rows == caught[v] \ back
           p1 == [c \in Cmds |-> IF c \in back THEN IF early(c) THEN DonePath(v, c) ELSE priorPath[v][c]
                                 ELSE IF Unacked(v, c) /\ ~unack[v][c].win /\ unack[v][c].xpos >= k THEN unack[v][c].p
                                 ELSE IF heldAcc(c) THEN DonePath(v, c)
                                 ELSE IF c \in rowless THEN mark[v].backp[c]
                                 ELSE IF c \in mark[v].behind THEN <<>>
                                 ELSE rpath[v][c]]
           still == {c \in rows : \A i \in 1..k : exec[v][i] # c}
           \* The COMMIT record installing a Sync copy's COMMIT entry wrote
           \* stays, through later Syncs too (`comRow`; Astra on #445).
           synced(c) == c \in comRow[v] \cup wrote /\ r1[c].ph = COM
           r3 == [c \in Cmds |->
                    IF /\ r1[c].ph = COM
                       /\ (c \in lost \/ c \notin ExecSet(v))
                       /\ c \notin rows
                       /\ ~synced(c)
                    THEN [r1[c] EXCEPT !.ph = ACC]
                    ELSE r1[c]]
       IN /\ rec' = [rec EXCEPT ![v] = r3]
          /\ comRow' = IF restarts + 1 < MaxRestarts
                       THEN [comRow EXCEPT ![v] = @ \cup wrote]
                       ELSE [w \in Voters |-> {}]
          /\ rowDue' = IF restarts + 1 < MaxRestarts
                       THEN [rowDue EXCEPT ![v] = {}]
                       ELSE [w \in Voters |-> {}]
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
          \* So is a COMMIT entry restored below COMMIT and not executed
          \* (an execution the crash lost, of a command whose record was
          \* not the entry's): the report overlays it at COMMIT again
          \* (Astra on #445).
          /\ pending' = [pending EXCEPT ![v] =
                           \* An entry with no row of its own is installed again.
                           @ \cup {c \in rowless : copyKind[v][c] # K_NONE}
                             \cup {c \in lost \cup {d \in Cmds : LostCommit(v, d)} :
                                               /\ copyKind[v][c] = K_ACC
                                               \* Not a COMMIT record kept (`resume_sync`
                                               \* queues only what is below COMMIT;
                                               \* Astra on #445, round 4).
                                               /\ r3[c].ph # COM
                                               /\ ~(/\ r3[c].ph >= ACC
                                                    /\ r3[c].deps = copyDeps[v][c]
                                                    /\ r3[c].bal = sync[v])}
                             \cup {c \in Cmds : /\ copyKind[v][c] = K_COM
                                                /\ r3[c].ph # COM
                                                /\ c \notin keptSet}]
          /\ cut' = IF prom[v] # sync[v]
                    THEN [cut EXCEPT ![v][prom[v]] = CutOf(r3, {})]
                    ELSE cut
          \* With "fast" the key index and log come back from the records
          \* (`CommandTable::restore`): the key's last record is the highest
          \* no other record depends on, and the log resumes at its path
          \* with nothing pending and no position.
          \* A caught-up record the crash takes back has its path back too.
          /\ rpath' = [rpath EXCEPT ![v] = p1]
          \* A row that stays is what a later crash goes back to.
          /\ caught' = [caught EXCEPT ![v] = still]
          /\ prior' = [prior EXCEPT ![v] = [c \in Cmds |-> IF c \in still THEN Restored ELSE NoRec]]
          /\ priorPath' = [priorPath EXCEPT ![v] = [c \in Cmds |-> IF c \in still THEN p1[c] ELSE <<>>]]
          /\ IF Fast
             THEN LET members == {c \in Cmds : r3[c].ph # NONE}
                      lasts == members \ UNION {r3[c].deps : c \in members}
                      top == CHOOSE m \in lasts : \A x \in lasts : x <= m
                  IN /\ plog' = [plog EXCEPT ![v] =
                                   [NoLog EXCEPT !.synced = IF lasts = {} THEN <<>> ELSE rpath'[v][top]]]
                     /\ ktail' = [ktail EXCEPT ![v] = IF lasts = {} THEN {} ELSE {top}]
             ELSE UNCHANGED <<plog, ktail>>
    /\ cwin' = [cwin EXCEPT ![v] = NoWindow]
    /\ unack' = [unack EXCEPT ![v] = [c \in Cmds |-> NoUnack]]
    /\ deposed' = IF Storage \/ Fast THEN deposed \cup {b \in bound : LeaderOf(b) = v} ELSE deposed
    \* With the bag, a candidate restarting between its own promise and its
    \* selection restores no campaign (`Follower::restore` resumes only a
    \* bound decision) and promises that ballot no more: its own report is
    \* gone, and no selection of that ballot can count it (Astra on #430).
    /\ rep' = IF Bag
              THEN [b \in Ballots |->
                      IF LeaderOf(b) = v /\ b \notin bound
                      THEN [rep[b] EXCEPT ![v].has = FALSE] ELSE rep[b]]
              ELSE rep
    \* Nor a report it owed (`Follower::restore` restores no report due;
    \* Astra on #445): its own, for its own campaign, is gone with it.
    /\ due' = [due EXCEPT ![v] = -1]
    \* A marker in flight is lost with what was written behind it; one that
    \* reached the disk is a crash after `Install`.
    /\ mark' = [mark EXCEPT ![v] = NoMark]
    /\ restarts' = restarts + 1
    /\ UNCHANGED <<prom, sync, copyKind, copyDeps, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, tail, submitted,
                   commitLinkRefusals, incompatible, seen, sentEarly, ready,
                   ppath, pseq, facks, fastd, epath, pdone, gen, peerRow, counted, rd, rprop>>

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

\* What the candidate holds at COMMIT without having executed it, where
\* the selection would otherwise re-propose it: `carry_executed` takes
\* only commands left out of the entries, and `OwnDecisions::executed`
\* answers `With` for a record at COMMIT (task-d142's thread). An eligible
\* ACCEPT entry stays one (binding upgrades only executed commands,
\* `commit_executed`; Astra on #456).
CarriedCommit(s, Q, cand, c) ==
    /\ rec[cand][c].ph = COM /\ c \notin ExecSet(cand)
    /\ ComSrc(s, Q, c) = {} /\ AccSrc(s, Q, c) = {} /\ Held(s, Q, c) # {}

\* An ACCEPT entry the candidate executed is committed only where it
\* executed it under the entry's dependencies (task-d151,
\* `commit_executed`; "d151" in FixesOff: whatever it executed). With an
\* entry otherwise it stays an acceptance.
ExecAlike(s, Q, cand, c) ==
    /\ c \in ExecSet(cand)
    /\ Fix("d151") => \A v \in AccSrc(s, Q, c) : row[cand][c] = SDeps(s, v, c)

SelKind0(s, Q, cand, c) ==
    IF \/ ComSrc(s, Q, c) # {}
       \/ Fix("d77") /\ ExecAlike(s, Q, cand, c) /\ Held(s, Q, c) # {}
       \/ Fix("d77") /\ CarriedCommit(s, Q, cand, c)
    THEN K_COM
    ELSE IF AccSrc(s, Q, c) # {} THEN K_ACC
    ELSE IF Held(s, Q, c) # {} THEN K_REPROP
    ELSE K_NONE

\* An entry's dependencies: a commit's, the candidate's row for what it
\* executed or its record for what it holds at COMMIT (task-d77;
\* `OwnDecisions::executed`), or the eligible acceptance's.
EntryDeps0(s, Q, cand, c) ==
    IF ComSrc(s, Q, c) # {} THEN SDeps(s, CHOOSE v \in ComSrc(s, Q, c) : TRUE, c)
    ELSE IF Fix("d77") /\ ExecAlike(s, Q, cand, c) THEN row[cand][c]
    ELSE IF AccSrc(s, Q, c) # {} THEN SDeps(s, CHOOSE v \in AccSrc(s, Q, c) : TRUE, c)
    ELSE IF Fix("d77") /\ CarriedCommit(s, Q, cand, c) THEN rec[cand][c].deps
    ELSE {}

(***************************************************************************)
(* The possible-fast rule (Env's "fast"; `possible_fast_decisions`).      *)
(* A command every reporting member of the source ballot's fast set holds *)
(* at PRE-ACCEPT alike (path and dependencies) may have been decided fast.*)
(* It is adopted, as an ACCEPT entry under that member's dependencies and *)
(* path, when everything the selection adopts is ordered before it, the   *)
(* member's records before it are decided, and it closes no cycle; the    *)
(* order comes from the three places task-d71 names and no other. One     *)
(* conflict key, `CONSERVATIVE_KEY`: every command conflicts.              *)
(***************************************************************************)

\* What v's report gives as c's path: a pending entry's laid over its
\* record, else the record's.
RepPath(v, c) == IF Overlaid(v, c) /\ ~Forgotten(v, c) THEN epath[sync[v]][c] ELSE rpath[v][c]
\* @type: (Int, Int, Int) => Seq(Int);
SPath(s, v, c) == IF s = LIVE THEN RepPath(v, c) ELSE rep[s][v].path[c]

PFSrc(s, Q) == Src(s, Q)
\* The source ballot's fast-set members that report at it, and the first.
FR(s, Q) == {v \in Q : SSync(s, v) = PFSrc(s, Q) /\ v \in FastSet(PFSrc(s, Q))}
PFm(s, Q) == CHOOSE m \in FR(s, Q) : \A u \in FR(s, Q) : m <= u

\* The entries the source rule and the commits give, before the rule.
E0(s, Q, cand) == {c \in Cmds : SelKind0(s, Q, cand, c) \in {K_ACC, K_COM}}
\* @type: (Int, Set(Int), Int, Int) => Seq(Int);
E0Path(s, Q, cand, c) ==
    IF ComSrc(s, Q, c) # {} THEN SPath(s, CHOOSE v \in ComSrc(s, Q, c) : TRUE, c)
    ELSE IF Fix("d77") /\ ExecAlike(s, Q, cand, c) THEN rpath[cand][c]
    ELSE IF AccSrc(s, Q, c) # {} THEN SPath(s, CHOOSE v \in AccSrc(s, Q, c) : TRUE, c)
    ELSE IF Fix("d77") /\ CarriedCommit(s, Q, cand, c) THEN rpath[cand][c]
    ELSE <<>>

\* What the rule reads, evaluated once a selection: the member m; the
\* entries E (at COMMIT: EC), their dependencies and paths; the entries
\* whose evidence is a report below the source or the candidate's own
\* execution or commit (task-d77), with no at-source copy (`from_below`); what the
\* reports hold undecided; the member's report; what the candidate
\* decided; and its executed order.
\* @typeAlias: pfctx = {m: Int, e: Set(Int), ec: Set(Int), ed: Int -> Set(Int), ep: Int -> Seq(Int), fb: Set(Int), hu: Set(Int), mph: Int -> Int, md: Int -> Set(Int), mp: Int -> Seq(Int), ch: Set(Int), x: Seq(Int)};
\* @type: (Int, Set(Int), Int) => $pfctx;
PFCtx(s, Q, cand) ==
    LET m == PFm(s, Q)
        e == E0(s, Q, cand)
    IN TLCEval([m |-> m,
                e |-> e,
                ec |-> {c \in e : SelKind0(s, Q, cand, c) = K_COM},
                ed |-> [c \in Cmds |-> IF c \in e THEN EntryDeps0(s, Q, cand, c) ELSE {}],
                ep |-> [c \in Cmds |-> IF c \in e THEN E0Path(s, Q, cand, c) ELSE <<>>],
                fb |-> {c \in e : /\ SelKind0(s, Q, cand, c) = K_COM
                                  /\ ~\E v \in Q : SSync(s, v) = PFSrc(s, Q) /\ SPh(s, v, c) >= ACC},
                hu |-> {d \in Cmds : \E v \in Q : SPh(s, v, d) \in {PRE, ACC}},
                mph |-> [d \in Cmds |-> SPh(s, m, d)],
                md |-> [d \in Cmds |-> SDeps(s, m, d)],
                mp |-> [d \in Cmds |-> SPath(s, m, d)],
                ch |-> {d \in Cmds : CandHas(cand, d)},
                x |-> exec[cand]])

\* Held alike at PRE-ACCEPT by every reporting member, not demoted, not an
\* entry, and not decided by the candidate.
\* @type: (Int, Set(Int), $pfctx) => Set(Int);
Cand0(s, Q, Px) ==
    {c \in Cmds : /\ c \notin Px.e
                  /\ c \notin Px.ch
                  /\ Px.mph[c] = PRE /\ Px.mp[c] # DEMOTED
                  /\ \A v \in FR(s, Q) : /\ SPh(s, v, c) = PRE
                                         /\ SPath(s, v, c) = Px.mp[c]
                                         /\ SDeps(s, v, c) = Px.md[c]}

\* The order the selection gives: an entry's or a kept candidate's
\* dependencies.
\* @type: ($pfctx, Set(Int), Int) => Set(Int);
PFDeps(Px, C, u) == IF u \in Px.e THEN Px.ed[u] ELSE IF u \in C THEN Px.md[u] ELSE {}
\* Everything reached from S through the selection's order, K steps.
\* @type: ($pfctx, Set(Int), Set(Int)) => Set(Int);
PFReach(Px, C, S) ==
    LET R1 == S \cup UNION {PFDeps(Px, C, u) : u \in S}
        R2 == R1 \cup UNION {PFDeps(Px, C, u) : u \in R1}
        R3 == R2 \cup UNION {PFDeps(Px, C, u) : u \in R2}
    IN R3 \cup UNION {PFDeps(Px, C, u) : u \in R3}
\* What the selection orders before c, and the commands it orders after c.
\* @type: ($pfctx, Set(Int), Int) => Set(Int);
SelBefore(Px, C, c) == PFReach(Px, C, PFDeps(Px, C, c))
\* @type: ($pfctx, Set(Int), Int) => Set(Int);
AfterC(Px, C, c) == {u \in Px.e \cup C : c \in SelBefore(Px, C, u)}

\* The member's records before c, read along dependencies, stopped at a
\* command the selection holds at COMMIT (task-d78) and through one it
\* holds at ACCEPT under the record's path by the acceptance's
\* dependencies (task-d123). ("d78", "d123" in FixesOff: the walk reads
\* through such a command's record, as before each; with "d78" off a
\* COMMIT entry's record is read too, as task-d123's walk takes an
\* acceptance only.)
\* @type: ($pfctx, Int) => Set(Int);
MExp(Px, d) ==
    IF Px.mph[d] = NONE THEN {}
    ELSE IF Fix("d78") /\ d \in Px.ec THEN {}
    ELSE IF Fix("d123") /\ d \in Px.e \ Px.ec /\ Px.ep[d] = Px.mp[d] THEN Px.ed[d]
    ELSE Px.md[d]
\* @type: ($pfctx, Int) => Set(Int);
Closure(Px, c) ==
    LET R0 == Px.md[c]
        R1 == R0 \cup UNION {MExp(Px, d) : d \in R0}
        R2 == R1 \cup UNION {MExp(Px, d) : d \in R1}
        R3 == R2 \cup UNION {MExp(Px, d) : d \in R2}
    IN R3 \cup UNION {MExp(Px, d) : d \in R3}
\* The member's records as an order the selection executes (task-d71):
\* the entries', and records at ACCEPT or above, kept candidates, or
\* commands the candidate did not decide.
\* @type: ($pfctx, Set(Int), Int) => Set(Int);
OExp(Px, C, d) ==
    IF d \in Px.e THEN Px.ed[d]
    ELSE IF Px.mph[d] # NONE /\ (Px.mph[d] >= ACC \/ d \in C \/ d \notin Px.ch) THEN Px.md[d]
    ELSE {}
\* @type: ($pfctx, Set(Int), Int) => Set(Int);
Ordered(Px, C, c) ==
    LET R0 == Px.md[c]
        R1 == R0 \cup UNION {OExp(Px, C, d) : d \in R0}
        R2 == R1 \cup UNION {OExp(Px, C, d) : d \in R1}
        R3 == R2 \cup UNION {OExp(Px, C, d) : d \in R2}
    IN R3 \cup UNION {OExp(Px, C, d) : d \in R3}
\* Undecided commands c's dependencies reach that the selection does not
\* hold: re-proposals c waits on (task-d33).
\* @type: ($pfctx, Set(Int), Int) => Bool;
UndecidedHere(Px, C, d) ==
    /\ d \notin Px.e \cup C
    /\ d \notin Px.ch
    /\ IF Px.mph[d] # NONE THEN Px.mph[d] < COM ELSE d \in Px.hu
\* @type: ($pfctx, Set(Int), Int) => Set(Int);
AExp(Px, C, d) ==
    IF d \in Px.e \cup C THEN PFDeps(Px, C, d)
    ELSE IF UndecidedHere(Px, C, d) /\ Px.mph[d] # NONE THEN Px.md[d]
    ELSE {}
\* @type: ($pfctx, Set(Int), Int) => Set(Int);
Awaited(Px, C, c) ==
    LET R0 == Px.md[c]
        R1 == R0 \cup UNION {AExp(Px, C, d) : d \in R0}
        R2 == R1 \cup UNION {AExp(Px, C, d) : d \in R1}
        R3 == R2 \cup UNION {AExp(Px, C, d) : d \in R2}
        R == R3 \cup UNION {AExp(Px, C, d) : d \in R3}
    IN {d \in R : UndecidedHere(Px, C, d)}
\* The last re-proposal (highest identity) u waits on through the
\* selection's order, 0 for none (`last_undecided`).
\* @type: ($pfctx, Set(Int), Int) => Int;
Lasts(Px, C, u) ==
    LET W == {d \in Cmds : /\ d \notin Px.e \cup C
                           /\ d \in Px.hu /\ d \notin Px.ch
                           /\ \E w \in ({u} \cup SelBefore(Px, C, u)) \cap (Px.e \cup C) :
                                 d \in PFDeps(Px, C, w)}
    IN IF W = {} THEN 0 ELSE CHOOSE d \in W : \A y \in W : y <= d
\* @type: ($pfctx, Int, Int) => Bool;
ExecBefore(Px, a, d) ==
    \E i, j \in DOMAIN Px.x : i < j /\ Px.x[i] = a /\ Px.x[j] = d
\* a precedes c by what the member retired: the candidate's order, or the
\* selection's order behind a retired entry c follows. ("d71" in
\* FixesOff: the order check without task-d71's two exceptions, the
\* candidate's executed order here and different last re-proposals in
\* `OrderedAfterAdopted`, as seeds 5/3/822 and 14/3/11 ran.)
\* @type: ($pfctx, Set(Int), Set(Int), Int) => Bool;
ForgottenBefore(Px, C, ord, a) ==
    LET gone == {d \in ord : Px.mph[d] = NONE /\ d \in Px.e}
    IN \/ a \in ord
       \/ a \in PFReach(Px, C, UNION {PFDeps(Px, C, d) : d \in gone})
       \/ (Fix("d71") /\ \E d \in ord : ExecBefore(Px, a, d))
\* @type: ($pfctx, Set(Int), Int) => Bool;
OrderedAfterAdopted(Px, C, c) ==
    LET after == AfterC(Px, C, c)
        awaited == Awaited(Px, C, c)
        before == SelBefore(Px, C, c)
        ord == Ordered(Px, C, c)
        own == Lasts(Px, C, c)
    IN \A a \in Px.e :
        IF a \in after THEN TRUE
        ELSE IF awaited # {}
             THEN \/ Lasts(Px, C, a) = 0 \/ a \in before
                  \/ (Fix("d71") /\ Lasts(Px, C, a) # own)
        ELSE IF Px.mph[a] # NONE THEN ForgottenBefore(Px, C, ord, a)
        ELSE a \in Px.fb \/ ForgottenBefore(Px, C, ord, a)
\* @type: ($pfctx, Set(Int), Int) => Bool;
PrefixDecided(Px, C, c) ==
    LET awaited == Awaited(Px, C, c) IN
    \A d \in Closure(Px, c) :
        \/ d \in Px.e \/ d \in C \/ d \in awaited
        \/ Px.mph[d] = NONE \/ Px.mp[d] = DEMOTED
\* @type: ($pfctx, Set(Int)) => Set(Int);
\* The path check (`PrefixDecided`) is gone with task-d148: it read a
\* member's records one from another, which name dependencies no leader
\* gave, and so dropped a command decided fast. ("d148" in FixesOff: the
\* check as before, with task-d78's and task-d123's walks.)
Failing(Px, C) ==
    {c \in C : \/ ~OrderedAfterAdopted(Px, C, c)
               \/ (~Fix("d148") /\ ~PrefixDecided(Px, C, c))
               \/ c \in AfterC(Px, C, c)}
\* A failing candidate that follows another failing one waits for it to
\* go first.
\* @type: ($pfctx, Set(Int), Set(Int), Int) => Bool;
FollowsFailing(Px, C, F, c) ==
    LET FFNext(S) == UNION {PFDeps(Px, C, u) : u \in S \ {c}}
        R0 == PFDeps(Px, C, c)
        R1 == R0 \cup FFNext(R0)
        R2 == R1 \cup FFNext(R1)
        R3 == R2 \cup FFNext(R2)
    IN ((R3 \cup FFNext(R3)) \ {c}) \cap F # {}
\* @type: ($pfctx, Set(Int)) => Set(Int);
PFStep(Px, C) ==
    LET F == TLCEval(Failing(Px, C))
        settled == {c \in F : ~FollowsFailing(Px, C, F, c)}
    IN TLCEval(IF F = {} THEN C ELSE C \ (IF settled # {} THEN settled ELSE F))
\* The commands the rule adopts ("pf" in FixesOff: none, as with no rule).
PF(s, Q, cand) ==
    IF ~Fix("pf") \/ FR(s, Q) = {} THEN {}
    ELSE LET PX == PFCtx(s, Q, cand)
             C0 == TLCEval(Cand0(s, Q, PX))
             C1 == PFStep(PX, C0)
             C2 == PFStep(PX, C1)
             C3 == PFStep(PX, C2)
         IN PFStep(PX, C3)
\* @type: (Int, Set(Int), Int, Set(Int), Int) => Seq(Int);
EntryPath(s, Q, cand, P, c) == IF c \in P THEN SPath(s, PFm(s, Q), c) ELSE E0Path(s, Q, cand, c)

\* With the fast path (Env's "fast"), the possible-fast rule adopts the
\* set P of commands a fast quorum may have decided, as ACCEPT entries
\* under the member's dependencies (`possible_fast_decisions`); without it
\* P is empty.
SelKind(s, Q, cand, P, c) == IF c \in P THEN K_ACC ELSE SelKind0(s, Q, cand, c)
EntryDeps(s, Q, cand, P, c) ==
    IF c \in P THEN SDeps(s, PFm(s, Q), c) ELSE EntryDeps0(s, Q, cand, c)

\* Two copies of an entry under different dependencies: the campaign
\* fails as IncompatibleAccepted.
Incompatible(s, Q, c) ==
    \E v, w \in ComSrc(s, Q, c) \cup AccSrc(s, Q, c) : SDeps(s, v, c) # SDeps(s, w, c)

\* task-d121's rule, as far as this model holds the evidence: no report
\* of Q holds d, and the candidate neither committed nor executed it.
Unheld(s, Q, cand, d) == Held(s, Q, d) = {} /\ ~CandHas(cand, d)

\* An unheld dependency of an acceptance may be decided as nothing,
\* never one of a COMMIT entry.
FinalKind(s, Q, cand, P, c) ==
    LET k == SelKind(s, Q, cand, P, c) IN
    IF /\ k = K_NONE /\ DecideNothing /\ Unheld(s, Q, cand, c)
       /\ (\E e \in Cmds : SelKind(s, Q, cand, P, e) = K_ACC /\ c \in EntryDeps(s, Q, cand, P, e))
       /\ ~(\E e \in Cmds : SelKind(s, Q, cand, P, e) = K_COM /\ c \in EntryDeps(s, Q, cand, P, e))
    THEN K_NOTHING
    ELSE k

IsEntry(k) == k \in {K_ACC, K_COM}

\* A link from entry e to a dependency d the selection does not carry
\* (Follower::selection_gap). Otherwise the campaign is given up as Behind.
LinkBinds(s, Q, cand, P, e, d) ==
    LET ke == FinalKind(s, Q, cand, P, e)
        kd == FinalKind(s, Q, cand, P, d)
    IN \/ IsEntry(kd)
       \/ CandHas(cand, d)
       \/ (ke = K_COM /\ ~CommitLinkCheck /\ kd = K_REPROP)
       \/ (ke = K_ACC /\ kd \in {K_REPROP, K_NOTHING})

CommitLinkRefused(s, Q, cand, P) ==
    /\ CommitLinkCheck
    /\ \E e \in Cmds : \E d \in EntryDeps(s, Q, cand, P, e) :
          /\ FinalKind(s, Q, cand, P, e) = K_COM
          /\ FinalKind(s, Q, cand, P, d) = K_REPROP
          /\ ~CandHas(cand, d)

AnyIncompatible(s, Q) == \E c \in Cmds : Incompatible(s, Q, c)

Binds(s, Q, cand, P) ==
    /\ ~AnyIncompatible(s, Q)
    /\ \A e \in Cmds : IsEntry(FinalKind(s, Q, cand, P, e)) =>
          \A d \in EntryDeps(s, Q, cand, P, e) : LinkBinds(s, Q, cand, P, e, d)

\* Env's "wipe": the peer store (`peer_store.rs`, task-d121). x reads y's
\* promise or report page, or y's `NewLeader`, only if x has no row for y
\* (first contact, which records one) or the row names y's store now.
\* With "peers" in FixesOff there are no rows: every store is taken.
PeerStore == Wipe /\ Fix("peers")
\* (An IF: TLC takes a disjunction in a step's guard as two branches,
\* which generated most successors twice.)
StoreOK(x, y) == IF PeerStore THEN peerRow[x][y] \in {-1, gen[y]} ELSE TRUE
\* x records y's store on first contact.
\* @type: (Int -> (Int -> Int), Int, Set(Int)) => Int -> (Int -> Int);
Record(kn, x, S) ==
    [kn EXCEPT ![x] = [w \in Voters |-> IF w \in S /\ kn[x][w] = -1 THEN gen[w] ELSE kn[x][w]]]

\* The voter's side of a promise: it refuses a candidate it recorded under
\* another store (C4), and, task-d10, one more than `Window` executions
\* behind.
VoterPromises(v, cand, b) ==
    /\ MarkerDone(v)
    /\ prom[v] < b
    /\ IF v = cand THEN TRUE ELSE StoreOK(v, cand)
    /\ Len(exec[cand]) + Window >= Len(exec[v])
\* A promise the campaign counts: the candidate also refuses a report from
\* another store than its row's, and counts its own report as it is.
Promises(v, cand, b) ==
    /\ VoterPromises(v, cand, b)
    /\ IF v = cand THEN TRUE ELSE StoreOK(cand, v)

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

\* The selected dependencies of entry e followed through entries only, as
\* `Leader::from_recovered` walks its `dependents`, K - 1 steps unrolled.
\* @type: (Set(Int), Int -> Set(Int), Int) => Set(Int);
EntryReach(entries, ed, e) ==
    LET R1 == ed[e]
        R2 == R1 \cup UNION {ed[x] : x \in R1 \cap entries}
    IN R2 \cup UNION {ed[x] : x \in R2 \cap entries}

\* A new leader's re-proposals, from its selection's entries `ents` (their
\* dependencies `ed`) and the re-proposed commands it has not committed
\* (`open`). An entry awaits the open re-proposals it reaches.
\* @type: (Set(Int), Int -> Set(Int), Set(Int), Int) => Set(Int);
Awaits(ents, ed, open, e) == EntryReach(ents, ed, e) \cap open
\* The latest the leader knows of what awaits nothing: an entry waiting
\* for a re-proposal is no anchor of it (`last` skips what awaits; Astra
\* on #445).
\* @type: (Int, Set(Int), Int -> Set(Int), Set(Int)) => Set(Int);
FirstLatest(cand, ents, ed, open) ==
    LatestKnown(cand, {e \in ents : Awaits(ents, ed, open, e) = {}}, ed)
\* The entries placed after re-proposal r, the last they await, and the
\* tails of r with them (`ready_tails`).
\* @type: (Set(Int), Int -> Set(Int), Set(Int), Int) => Set(Int);
TailsAfter(ents, ed, open, r) ==
    LET placed == {e \in ents : /\ r \in Awaits(ents, ed, open, e)
                              /\ \A q \in Awaits(ents, ed, open, e) : q <= r}
        S == {r} \cup placed
    IN {c \in S : c \notin UNION {ed[x] : x \in S \cap ents}}
\* A re-proposal's dependencies: the anchors for the first, else the tails
\* after the one before it.
\* @type: (Set(Int), Set(Int), Set(Int), Int -> Set(Int), Set(Int), Int) => Set(Int);
ChainDeps(anc, repr, ents, ed, open, c) ==
    LET before == {r \in repr : r < c} IN
    IF before = {} THEN anc
    ELSE TailsAfter(ents, ed, open, Max(before))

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
Undecided(v) == CutOf(rec[v], pending[v])

\* The selection of b by its leader from the reports of the majority Q,
\* read live (s = LIVE) or as sent (s = b, Env's "bag"), with P the
\* commands the possible-fast rule adopts: b binds, or the campaign is
\* refused.
Bind(cand, b, Q, s, P) ==
    IF Binds(s, Q, cand, P)
       THEN LET kd == [c \in Cmds |-> FinalKind(s, Q, cand, P, c)]
                ed == [c \in Cmds |-> EntryDeps(s, Q, cand, P, c)]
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
                  IF CommitLinkRefused(s, Q, cand, P) THEN commitLinkRefusals + 1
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
    /\ \A v \in Q : Flushed(v)
    /\ b \in Ballots
    /\ LeaderOf(b) = cand
    /\ b > prom[cand]
    \* A ballot binds once: the model keeps one history per ballot, so a
    \* wiped leader, whose promise is gone, campaigns only for a ballot
    \* not yet bound (as if its new ballots were fresh; Astra on #434).
    \* Without a wipe a leader's promise already rules it out.
    /\ b \notin bound
    /\ cand \in Q
    /\ Cardinality(Q) = Maj
    /\ \A v \in Q : Promises(v, cand, b)
    /\ prom' = [v \in Voters |-> IF v \in Q THEN b ELSE prom[v]]
    /\ ~Fast
    /\ Bind(cand, b, Q, LIVE, {})
    \* The candidate records each reporter's store on first contact, and
    \* its Sync names the store of each voter it counted.
    /\ peerRow' = IF PeerStore THEN Record(peerRow, cand, Q \ {cand}) ELSE peerRow
    /\ counted' = IF PeerStore THEN [counted EXCEPT ![b] = [w \in Voters |-> IF w \in Q THEN gen[w] ELSE -1]]
                  ELSE counted
    /\ WriteQueued(Q)
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, accepted, submitted,
                   restarts, dur, seen, deposed, sentEarly, ready, caught, prior, fastVars, gen, mark, rd, rprop>>

\* Env's "bag": v promises b to its candidate and sends its report, the
\* rows it holds now and the cut a Sync of b may release (task-d24). A
\* voter promises a ballot once (`check_candidate` refuses one not
\* higher), and the campaign keeps the first report of each voter
\* (`ReportAssembler` refuses a second as inconsistent), so the report is
\* what the selection reads however late it gets there; a page lost or a
\* transfer cut short is a report the selection does not read.
View(v) == [ph |-> [c \in Cmds |-> RepPh(v, c)], deps |-> [c \in Cmds |-> RepDeps(v, c)],
            lab |-> [c \in Cmds |-> Label(v, c)],
            path |-> [c \in Cmds |-> IF Fast THEN RepPath(v, c) ELSE <<>>],
            sync |-> sync[v], has |-> TRUE]

\* With Env's "payload" the report is owed (`due`) and goes later
\* (`Report`): `rep` keeps, unsent, what v held when it promised, and the
\* Sync releases nothing at v until the report goes (`report_cut`).
Promise(v, cand, b) ==
    /\ Bag
    /\ b \in Ballots \ bound
    /\ LeaderOf(b) = cand
    /\ Promises(v, cand, b)
    \* Without "payload" the report goes with the promise.
    /\ Payload \/ Flushed(v)
    /\ ~Building(v)
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ rep' = [rep EXCEPT ![b][v] = IF Payload THEN [View(v) EXCEPT !.has = FALSE] ELSE View(v)]
    /\ cut' = [cut EXCEPT ![v][b] = IF Payload THEN {} ELSE Undecided(v)]
    /\ due' = IF Payload THEN [due EXCEPT ![v] = b] ELSE due
    \* Without "payload" the report goes now; with it, when it is owed.
    /\ IF Payload THEN UNCHANGED <<comRow, rowDue>> ELSE WriteQueued({v})
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior,
                   rpath, plog, ktail, ppath, pseq, facks, fastd, epath, priorPath, cwin, unack, pdone,
                   gen, peerRow, counted, mark, rd, rprop>>

\* Env's "payload": v sends the report it owes for b once every batch
\* written before its promise is durable (`deliver_due_report`), from its
\* durable ledger then (`Ledger::report`). A record v took in since the
\* promise is named if its rows are durable by then, and left out if not:
\* it is pre-accepted without an acknowledgement (v promised past its
\* Sync), so leaving it out hides no decision. What the report names is
\* the cut its Sync releases against (`report_cut`), and, at the
\* candidate, what `arrived` leaves out.
\* @type: (Int, Int) => Set(Int);
Later(v, b) == {c \in Cmds : /\ rec[v][c].ph = PRE /\ rep[b][v].ph[c] = NONE
                             /\ \A x \in Ballots : v \notin facks[x][c]}
Report(v) ==
    /\ due[v] # -1
    /\ MarkerDone(v)
    /\ Flushed(v)
    /\ LET b == due[v] IN
       /\ prom[v] = b
       /\ b \notin bound
       /\ \E gone \in SUBSET Later(v, b) :
            /\ rep' = [rep EXCEPT ![b][v] =
                          [View(v) EXCEPT !.ph = [c \in Cmds |-> IF c \in gone THEN NONE ELSE RepPh(v, c)]]]
            /\ cut' = [cut EXCEPT ![v][b] = Undecided(v) \ gone]
    /\ due' = [due EXCEPT ![v] = -1]
    \* The rows queued before the promise. One a page made ready since is
    \* taken as written too: the model keeps no mark of when a row was
    \* queued.
    /\ WriteQueued({v})
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, tail, submitted,
                   restarts, commitLinkRefusals, incompatible, prom,
                   dur, seen, deposed, sentEarly, ready, caught, prior,
                   rpath, plog, ktail, ppath, pseq, facks, fastd, epath, priorPath, cwin, unack, pdone,
                   gen, peerRow, counted, mark, rd, rprop>>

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
    \* With "fast" the selection runs the possible-fast rule on the reports
    \* as sent, and its entries carry their paths.
    /\ LET P == IF Fast THEN PF(b, Q, cand) ELSE {} IN
       /\ Bind(cand, b, Q, b, P)
       /\ epath' = IF Fast /\ Binds(b, Q, cand, P)
                   THEN [epath EXCEPT ![b] = [c \in Cmds |-> EntryPath(b, Q, cand, P, c)]]
                   ELSE epath
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, accepted, submitted,
                   restarts, dur, seen, deposed, sentEarly, ready, caught, prior,
                   rpath, plog, ktail, ppath, pseq, facks, fastd, priorPath, cwin, unack, pdone, due, wipeVars, rd, rprop>>

\* With "fast", a campaign's selection runs the possible-fast rule, and
\* its entries carry their paths.
CampaignFast(cand, b, Q) ==
    /\ Fast
    /\ \A v \in Q : Flushed(v)
    /\ b \in Ballots
    /\ LeaderOf(b) = cand
    /\ b > prom[cand]
    \* A ballot binds once: the model keeps one history per ballot, so a
    \* wiped leader, whose promise is gone, campaigns only for a ballot
    \* not yet bound (as if its new ballots were fresh; Astra on #434).
    \* Without a wipe a leader's promise already rules it out.
    /\ b \notin bound
    /\ cand \in Q
    /\ Cardinality(Q) = Maj
    /\ \A v \in Q : Promises(v, cand, b)
    /\ prom' = [v \in Voters |-> IF v \in Q THEN b ELSE prom[v]]
    /\ ~Bag
    /\ LET P == PF(LIVE, Q, cand) IN
       /\ Bind(cand, b, Q, LIVE, P)
       /\ epath' = IF Binds(LIVE, Q, cand, P)
                   THEN [epath EXCEPT ![b] = [c \in Cmds |-> EntryPath(LIVE, Q, cand, P, c)]]
                   ELSE epath
    /\ WriteQueued(Q)
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, accepted, submitted,
                   restarts, dur, seen, deposed, sentEarly, ready, caught, prior,
                   rpath, plog, ktail, ppath, pseq, facks, fastd, priorPath, cwin, unack, pdone, due,
                   gen, peerRow, counted, mark, rd, rprop>>

Campaign(cand, b) == \E Q \in SUBSET Voters : CampaignFrom(cand, b, Q) \/ CampaignFast(cand, b, Q)

\* A voter outside the campaign's majority promises its ballot after it
\* bound, as a Sync it is sent asks (a voter installs only the ballot it
\* promised). Its report goes to a candidate that has selected; it names
\* what the voter holds undecided, which the Sync then releases if it does
\* not name it (task-d24).
\* The daemon sends the Sync with the NewLeader (`voter.rs`, welcome), so
\* the voter's side is all it takes: a leader that refuses the reply's
\* store keeps its row, and the voter still promises and installs (Astra
\* on #434). The leader itself never reports late: its campaign was its
\* promise.
LateReport(v, b) ==
    /\ b \in bound
    /\ v # LeaderOf(b)
    /\ VoterPromises(v, LeaderOf(b), b)
    /\ Flushed(v)
    /\ prom' = [prom EXCEPT ![v] = b]
    /\ cut' = [cut EXCEPT ![v][b] = Undecided(v)]
    /\ peerRow' = IF PeerStore THEN Record(peerRow, LeaderOf(b), {v}) ELSE peerRow
    \* Sent once the batches before its cut are durable, even where the
    \* leader already has its majority (round 8).
    /\ WriteQueued({v})
    /\ UNCHANGED <<rec, exec, row, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   fastVars, gen, counted, mark, rd, rprop>>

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
\* An entry at ACCEPT is read too, for a dependency the Sync neither
\* carries nor re-proposes (task-d149, `install::left_out`).
\* Entry e of b's Sync waits at v on d (`install::left_out`).
\* @type: (Int, Int, Int, Int) => Bool;
WaitsOn(v, b, e, d) ==
    /\ kind[b][e] \in {K_ACC, K_COM}
    /\ d \in edeps[b][e]
    /\ kind[b][d] \notin {K_ACC, K_COM}
    /\ kind[b][e] = K_COM \/ kind[b][d] \notin {K_REPROP, K_NOTHING}
    /\ d \notin ExecSet(v)
OmitsUnexecuted(v, b) == \E e, d \in Cmds : WaitsOn(v, b, e, d)

InstallReady(v, b) ==
    /\ b \in bound
    /\ prom[v] = b
    /\ sync[v] < b
    \* The Sync marker row is behind every batch v submitted before it
    \* (`Follower::activate`; Gemini on #456): with "payload" a promise
    \* does not wait for them.
    /\ Flushed(v)
    /\ InstallerRule => ~OmitsUnexecuted(v, b)
    \* The peer store: a Sync whose leader this voter recorded under
    \* another store than the one the Sync counted for it is refused (C4);
    \* otherwise each counted store with no row here is recorded, and a
    \* row that disagrees is kept (the Sync installs all the same).
    /\ IF PeerStore /\ v # LeaderOf(b)
       THEN peerRow[v][LeaderOf(b)] \in {-1, counted[b][LeaderOf(b)]} ELSE TRUE

\* The copy of b's Sync that v's marker writes, and what its batch releases
\* and demotes.
\* @type: (Int, Int) => (Int -> Int);
CopyKind(v, b) ==
    LET merged == MergedIn(v, b) IN
    [c \in Cmds |-> IF kind[b][c] \in {K_ACC, K_COM} THEN kind[b][c]
                    ELSE IF c \in merged THEN K_COM ELSE K_NONE]
\* @type: (Int, Int) => (Int -> Set(Int));
CopyDepsOf(v, b) ==
    LET merged == MergedIn(v, b) IN
    [c \in Cmds |-> IF kind[b][c] \in {K_ACC, K_COM} THEN edeps[b][c]
                    ELSE IF c \in merged
                         THEN IF c \in pending[v] /\ copyKind[v][c] = K_COM
                              THEN copyDeps[v][c] ELSE rec[v][c].deps
                    ELSE {}]
\* task-d24: only what this voter's report for b named, in the campaign's
\* majority or not. With Env's "marker", an entry that still waits for its
\* payload too: the payload is not taken while it is being released.
\* @type: (Int, Int) => Set(Int);
ReleasedBy(v, b) ==
    LET nk == CopyKind(v, b)
        nd == CopyDepsOf(v, b)
        named == {c \in Cmds : nk[c] # K_NONE \/ kind[b][c] # K_NONE}
                 \cup UNION {nd[c] : c \in Cmds}
    IN {c \in cut[v][b] : /\ \/ IsUndecided(rec[v][c].ph)
                             \/ Marker /\ rec[v][c].ph = NONE /\ c \in pending[v]
                          /\ c \notin named}
\* task-d11: an acceptance the copy does not carry as it stands.
\* @type: (Int, Int) => Set(Int);
DemotedBy(v, b) ==
    LET nk == CopyKind(v, b)
        nd == CopyDepsOf(v, b)
    IN {c \in Cmds : /\ ~OwnLabel
                     /\ c \notin ReleasedBy(v, b)
                     /\ rec[v][c].ph = ACC
                     /\ (nk[c] = K_NONE \/ nd[c] # rec[v][c].deps)}

\* Env's "marker": v writes b's Sync marker, which demotes and releases on
\* disk what `Install` says. The table follows only once that batch is
\* durable, which is `Install` then: a marker whose batch fails takes
\* nothing back.
MarkerWrite(v, b) ==
    /\ Marker
    /\ MarkerDone(v)
    /\ InstallReady(v, b)
    /\ mark' = [mark EXCEPT ![v].mark = b, ![v].kd = CopyKind(v, b), ![v].dp = CopyDepsOf(v, b),
                            ![v].rel = ReleasedBy(v, b), ![v].dem = DemotedBy(v, b)]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep, fastVars,
                   gen, peerRow, counted, comRow, rowDue, rd, rprop>>

Install(v, b) ==
    /\ InstallReady(v, b)
    /\ Marker => mark[v].mark = b
    /\ peerRow' = IF PeerStore
                THEN [peerRow EXCEPT ![v] =
                        [w \in Voters |-> IF w # v /\ peerRow[v][w] = -1 /\ counted[b][w] # -1
                                          THEN counted[b][w] ELSE peerRow[v][w]]]
                ELSE peerRow
    \* With CodeTails the candidate's own install is its activation
    \* (`Leader::from_recovered`): it re-proposes and anchors its order
    \* from its table as it stands then, which executions since the
    \* campaign moved (Astra on #423).
    \* With "fast", what the candidate pre-accepted after its own report cut
    \* (`arrived`) follows, chained in identity order and re-proposed
    \* (`Follower::into_recovered`): no ballot decided it, and no selection
    \* of this campaign names it (task-d33; task-d135's traces).
    \* An entry that follows re-proposed commands (`awaits`, over the
    \* entries' selected dependencies) is proposed right after the last of
    \* them, and the chain goes on after the tails of what that placed
    \* (`ready_tails`; task-d33, task-d34; task-d135's traces). Such an
    \* entry is no anchor of the first re-proposal either (`last` skips
    \* what awaits; Astra on #445).
    /\ IF CodeTails /\ v = LeaderOf(b) /\ b \notin deposed
       THEN LET ents == {c \in Cmds : IsEntry(kind[b][c])}
                ed == edeps[b]
                repr == {c \in Cmds : kind[b][c] \in {K_REPROP, K_NOTHING}}
                open == {r \in repr : rec[v][r].ph # COM /\ r \notin ExecSet(v)}
            IN
            \E t0 \in FirstLatest(v, ents, ed, open) :
              LET anc == Anchors(v, kind[b], edeps[b], t0)
                  arrived == IF Fast
                             THEN {c \in Cmds : /\ rec[v][c].ph = PRE /\ c \notin cut[v][b]
                                                /\ kind[b][c] = K_NONE}
                             ELSE {}
                  Chain(c) == ChainDeps(anc, repr, ents, ed, open, c)
                  after == IF repr # {} THEN TailsAfter(ents, ed, open, Max(repr)) ELSE anc
              IN /\ propd' = [propd EXCEPT ![b] = @ \cup repr \cup arrived]
                 /\ pdeps' = [pdeps EXCEPT ![b] =
                                [c \in Cmds |-> IF c \in repr THEN Chain(c)
                                                ELSE IF c \in arrived
                                                THEN ReproposalDeps(arrived, after, c)
                                                ELSE pdeps[b][c]]]
                 /\ kind' = [kind EXCEPT ![b] =
                                [c \in Cmds |-> IF c \in arrived THEN K_REPROP ELSE kind[b][c]]]
                 /\ tail' = [tail EXCEPT ![b] = IF arrived # {} THEN {Max(arrived)} ELSE after]
       ELSE UNCHANGED <<propd, pdeps, tail, kind>>
    \* What the marker's batch wrote, as it was when it was written; a
    \* command decided since stays decided (`install::take_back`).
    /\ LET nk == IF Marker THEN mark[v].kd ELSE CopyKind(v, b)
           nd == IF Marker THEN mark[v].dp ELSE CopyDepsOf(v, b)
           rel == IF Marker THEN mark[v].rel ELSE ReleasedBy(v, b)
           dem == IF Marker THEN mark[v].dem ELSE DemotedBy(v, b)
           \* Before task-d178, a row a batch behind the marker carried
           \* outlived the release and the demotion: what the next report
           \* and a restart read.
           kept == IF Fix("d178") THEN {} ELSE mark[v].late
           released == {c \in rel \ kept : IsUndecided(rec[v][c].ph)}
           demoted == {c \in dem \ kept : rec[v][c].ph = ACC}
           r2 == [c \in Cmds |->
                    IF c \in released THEN NoRec
                    ELSE IF c \in demoted THEN [rec[v][c] EXCEPT !.ph = PRE]
                    ELSE rec[v][c]]
           \* Decided since: the row is still what the marker left.
           since == IF RowsMatter THEN {c \in (rel \cup dem) \ kept : rec[v][c].ph = COM} ELSE {}
           written == RowsWritten(v, (demoted \cup released \cup mark[v].late) \ since)
       IN /\ rec' = [rec EXCEPT ![v] = r2]
          \* The marker's batch writes the rows of what it demotes and
          \* deletes those of what it releases; an entry it carries as it
          \* stands has none until a batch writes one (Astra on #485).
          /\ mark' = [mark EXCEPT ![v] =
                        [NoMark EXCEPT
                            !.lost = written.lost \cup since,
                            !.back = [c \in Cmds |->
                                        IF c \notin since THEN written.back[c]
                                        ELSE IF c \in rel THEN NoRec
                                        ELSE [rec[v][c] EXCEPT !.ph = PRE]],
                            !.backp = [c \in Cmds |->
                                         IF c \notin since THEN written.backp[c]
                                         ELSE IF c \in rel THEN <<>> ELSE DEMOTED]]]
          \* A row carried behind the marker for a command decided by then
          \* went down with the payload that named it (Astra on #485, round
          \* 4); one carried before the decision is of the acceptance.
          /\ comRow' = IF RowGhosts THEN [comRow EXCEPT ![v] = @ \cup mark[v].com] ELSE comRow
          /\ rowDue' = IF ~RowGhosts THEN rowDue ELSE [rowDue EXCEPT ![v] =
                          @ \cup {c \in Cmds : /\ nk[c] \in {K_ACC, K_COM} /\ r2[c].ph = COM
                                             /\ c \notin ExecSet(v) /\ c \notin comRow[v] \cup mark[v].com}]
          /\ copyKind' = [copyKind EXCEPT ![v] = nk]
          /\ copyDeps' = [copyDeps EXCEPT ![v] = nd]
          /\ pending' = [pending EXCEPT ![v] =
                           {c \in Cmds : nk[c] # K_NONE /\ c \notin ExecSet(v)
                                         /\ r2[c].ph # COM}]
          \* With "fast": a released record leaves the key log and the key's
          \* tails, which take its dependencies still known here in its
          \* place (`CommandTable::release`); a demoted one keeps its
          \* record under the demoted path, as does every pre-acceptance
          \* the Sync does not release (task-d34, task-d74). The leader's
          \* activation anchors its key at its order's tails (`anchor_all`),
          \* when there are any (`Leader::from_recovered`; Astra on #432).
          /\ IF Fast
             THEN LET known == {d \in Cmds : r2[d].ph # NONE \/ d \in ExecSet(v)}
                      Sub(T) == (T \ released) \cup UNION {rec[v][d].deps : d \in T \cap released}
                      lead == v = LeaderOf(b)
                  IN /\ rpath' = [rpath EXCEPT ![v] =
                                    [c \in Cmds |-> IF c \in released THEN <<>>
                                                    ELSE IF c \in demoted \/ r2[c].ph = PRE THEN DEMOTED
                                                    ELSE rpath[v][c]]]
                     /\ plog' = [plog EXCEPT ![v] =
                                   IF lead /\ tail'[b] # {}
                                   THEN [synced |-> Anchor(tail'[b]), pending |-> <<>>,
                                         pb |-> -1, ps |-> 0, ap |-> {}]
                                   ELSE [@ EXCEPT !.pending = Without(@, released),
                                                  !.ap = @ \ released]]
                     /\ ktail' = [ktail EXCEPT ![v] =
                                    IF lead /\ tail'[b] # {} THEN tail'[b]
                                    ELSE Sub(Sub(Sub(ktail[v]))) \cap known]
             ELSE UNCHANGED <<rpath, plog, ktail>>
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
    \* What the activation re-proposes starts b's proposals for the read
    \* index; an entry executed later stays in it. Its first pass takes
    \* the Sync's entries but a COMMIT it executed; its second
    \* (`decision.reproposed`) a re-proposal it holds a record of below
    \* COMMIT, and a nothing it hasn't committed (Astra on #436).
    /\ rprop' = IF Reads /\ v = LeaderOf(b)
                THEN [rprop EXCEPT ![b] =
                        {c \in Cmds :
                           \/ kind[b][c] = K_ACC
                           \/ (kind[b][c] = K_COM /\ c \notin ExecSet(v))
                           \/ (kind[b][c] = K_REPROP /\ IsUndecided(rec[v][c].ph) /\ ~CandHas(v, c))
                           \/ (kind[b][c] = K_NOTHING /\ ~CandHas(v, c))}]
                ELSE rprop
    /\ UNCHANGED <<exec, row, pnothing, accepted, bound, edeps,
                   reporters, cut, submitted, restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, caught, prior, rep,
                   ppath, pseq, facks, fastd, epath, priorPath, cwin, unack, pdone, due, gen, counted, rd>>

\* A pending entry installs once its dependencies are at ACCEPT or
\* executed here (task-d26). An ACCEPT entry's installation is this
\* voter's acceptance at its synchronized ballot.
InstallEntryAs(v, c, refused) ==
    /\ MarkerDone(v)
    \* A promise v makes refuses the batches v queued before it, under the
    \* ballot it leaves: the entry is then installed in memory, with no row
    \* and never acknowledged. The model takes the installation and its
    \* refusal in one step, after the promise. What v submits after the
    \* promise is kept, a payload's batch or another entry's among it. The
    \* report still has the entry, from the Sync's row (`follower_report`).
    /\ refused => Marker /\ prom[v] > sync[v] /\ copyKind[v][c] = K_ACC
    /\ mark' = [mark EXCEPT ![v] =
                  IF ~refused THEN RowsWritten(v, {c} \cup Carried(v, copyDeps[v][c]))
                  ELSE IF ~RowsMatter \/ c \in @.lost THEN @
                  ELSE [@ EXCEPT !.lost = @ \cup {c},
                                 !.back[c] = rec[v][c], !.backp[c] = rpath[v][c]]]
    /\ c \in pending[v]
    /\ \A d \in copyDeps[v][c] : rec[v][d].ph >= ACC \/ d \in ExecSet(v)
    /\ rec' = [rec EXCEPT ![v][c] =
                 [ph |-> IF copyKind[v][c] = K_COM THEN COM ELSE ACC,
                  deps |-> copyDeps[v][c], bal |-> sync[v]]]
    /\ accepted' = IF copyKind[v][c] = K_ACC /\ ~refused
                   THEN [accepted EXCEPT ![sync[v]][c] = @ \cup {v}]
                   ELSE accepted
    \* A refused entry waits again, and is installed again
    \* (`sync_reinstall`) unless a Sync's marker comes first.
    /\ pending' = IF refused THEN pending ELSE [pending EXCEPT ![v] = @ \ {c}]
    /\ comRow' = IF RowGhosts /\ copyKind[v][c] = K_COM
                THEN [comRow EXCEPT ![v] = ComWritten(v, copyDeps[v][c]) \cup {c}]
                ELSE IF refused THEN comRow
                ELSE [comRow EXCEPT ![v] = ComWritten(v, copyDeps[v][c])]
    \* With "fast" the record takes the entry's path, and the key log the
    \* entry, at no proposal position (`PathLog::sync`); a command new
    \* here is initialized as the key's latest.
    /\ IF Fast
       THEN /\ rpath' = [rpath EXCEPT ![v][c] = epath[sync[v]][c]]
            /\ plog' = [plog EXCEPT ![v] = Apply(v, c, -1, 0, epath[sync[v]][c])]
            /\ ktail' = IF rec[v][c].ph = NONE THEN [ktail EXCEPT ![v] = {c}] ELSE ktail
       ELSE UNCHANGED <<rpath, plog, ktail>>
    /\ UNCHANGED <<exec, row, prom, sync, copyKind, copyDeps, propd, pdeps, pnothing,
                   bound, kind, edeps, reporters, cut, tail, submitted, restarts,
                   commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   ppath, pseq, facks, fastd, epath, priorPath, cwin, unack, pdone, due, gen, peerRow, counted,
                   rowDue, rd, rprop>>

InstallEntry(v, c) == InstallEntryAs(v, c, FALSE)
InstallEntryRefused(v, c) == InstallEntryAs(v, c, TRUE)

\* Env's "wipe": v's storage is lost and v starts again empty under its
\* own identity, from a new store, which Section 5.4 rules out. Its
\* promise, rows, executions (and so their durable prefix) and its peer
\* store's rows are gone; the ghost orders it released stay. One wipe a
\* run.
WipeVoter(v) ==
    /\ Wipe
    /\ \A w \in Voters : gen[w] = 0
    /\ rec' = [rec EXCEPT ![v] = [c \in Cmds |-> NoRec]]
    /\ exec' = [exec EXCEPT ![v] = <<>>]
    /\ row' = [row EXCEPT ![v] = [c \in Cmds |-> {}]]
    /\ prom' = [prom EXCEPT ![v] = 0]
    /\ sync' = [sync EXCEPT ![v] = 0]
    /\ copyKind' = [copyKind EXCEPT ![v] = [c \in Cmds |-> K_NONE]]
    /\ copyDeps' = [copyDeps EXCEPT ![v] = [c \in Cmds |-> {}]]
    /\ pending' = [pending EXCEPT ![v] = {}]
    /\ cut' = [cut EXCEPT ![v] = [b \in Ballots |-> {}]]
    /\ gen' = [gen EXCEPT ![v] = @ + 1]
    /\ peerRow' = [peerRow EXCEPT ![v] = [w \in Voters |-> -1]]
    /\ comRow' = [comRow EXCEPT ![v] = {}]
    /\ rowDue' = [rowDue EXCEPT ![v] = {}]
    /\ dur' = [dur EXCEPT ![v] = 0]
    \* The genesis leader comes back to b0 with a new, empty table (no key
    \* tail); b0's proposals and votes so far stay (Astra on #434).
    /\ tail' = IF LeaderOf(0) = v THEN [tail EXCEPT ![0] = {}] ELSE tail
    /\ UNCHANGED <<propd, pdeps, pnothing, accepted, bound, kind, edeps, reporters,
                   submitted, restarts, commitLinkRefusals, incompatible,
                   seen, deposed, sentEarly, ready, caught, prior, rep,
                   fastVars, counted, mark, rd, rprop>>

(***************************************************************************)
(* Env's "reads" (part 7): the leader read barrier (task-d50, design      *)
(* Section 6.3, `reads.rs`).                                               *)
(***************************************************************************)

\* A current read arrives at b's leader, leading b and having proposed in
\* it (`Leader::read_index`: none before its first proposal, and an
\* activation that re-proposed nothing proposed nothing). Its index is
\* everything the leader proposed in b so far, the activation's
\* re-proposals of its Sync's entries among them: what earlier ballots
\* decided is ordered ahead of them (task-d06).
ReadArrive(l, b) ==
    /\ Reads
    /\ rd.st = 0
    /\ l = LeaderOf(b) /\ LeadsAt(l, b)
    /\ LET idx == rprop[b]
       IN /\ idx # {}
          /\ rd' = [st |-> 1, b |-> b, l |-> l, idx |-> idx,
                    done |-> UNION {ExecSet(v) : v \in Voters}, ans |-> <<>>]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   fastVars, wipeVars, rprop>>

\* A confirmation round started after the read arrived: a majority, the
\* leader among them, still promised to its ballot ("confirm" in
\* FixesOff: the read needs none).
ReadConfirm(Q) ==
    /\ Reads
    /\ rd.st = 1
    /\ IF Fix("confirm")
       THEN /\ rd.l \in Q /\ Cardinality(Q) = Maj
            \* The voter answers for the ballot it promised and synchronized
            \* at (`voter.rs`; activation sets it after the Sync).
            /\ \A v \in Q : prom[v] = rd.b /\ sync[v] = rd.b
       ELSE Q = {}
    /\ rd' = [rd EXCEPT !.st = 2]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   fastVars, wipeVars, rprop>>

\* Confirmed, and everything below its index executed at the leader
\* (`executed_below`; "index" in FixesOff: no wait), the read is answered
\* from the leader's executed state.
ReadAnswer ==
    /\ Reads
    /\ rd.st = 2
    \* `take_due` refuses a read whose leader lost its ballot meanwhile.
    /\ LeadsAt(rd.l, rd.b)
    /\ IF Fix("index") THEN rd.idx \subseteq ExecSet(rd.l) ELSE TRUE
    /\ rd' = [rd EXCEPT !.st = 3, !.ans = exec[rd.l]]
    /\ UNCHANGED <<rec, exec, row, prom, sync, copyKind, copyDeps, pending, propd, pdeps,
                   pnothing, accepted, bound, kind, edeps, reporters, cut, tail, submitted,
                   restarts, commitLinkRefusals, incompatible,
                   dur, seen, deposed, sentEarly, ready, caught, prior, rep,
                   fastVars, wipeVars, rprop>>

Next ==
    \/ \E c \in Cmds : Propose(c)
    \/ \E v \in Voters, b \in Ballots, c \in Cmds : Accept(v, b, c)
    \/ \E v \in Voters, b \in Ballots, c \in Cmds : AcceptDurable(v, b, c)
    \/ \E v \in Voters, b \in Ballots, c \in Cmds : Commit(v, b, c)
    \/ \E v \in Voters, c \in Cmds : Execute(v, c)
    \/ \E v \in Voters : ExecDurable(v)
    \/ \E v \in Voters : WindowDurable(v)
    \/ \E v, w \in Voters : CatchUpStep(v, w)
    \/ \E v \in Voters : Restart(v)
    \/ \E v \in Voters, b \in Ballots : Campaign(v, b)
    \/ \E v, w \in Voters, b \in Ballots : Promise(v, w, b)
    \/ \E v \in Voters : Report(v)
    \/ \E v \in Voters, b \in Ballots, c \in Cmds : PreAccept(v, b, c)
    \/ \E b \in Ballots, c \in Cmds : FastCommit(b, c)
    \/ \E v \in Voters, b \in Ballots, Q \in SUBSET Voters : Select(v, b, Q)
    \/ \E v \in Voters, b \in Ballots : LateReport(v, b)
    \/ \E v \in Voters, b \in Ballots : Install(v, b)
    \/ \E v \in Voters : WipeVoter(v)
    \/ \E l \in Voters, b \in Ballots : ReadArrive(l, b)
    \/ \E Q \in SUBSET Voters : ReadConfirm(Q)
    \/ ReadAnswer
    \/ \E v \in Voters, c \in Cmds : InstallEntry(v, c)
    \/ \E v \in Voters, c \in Cmds : InstallEntryRefused(v, c)
    \/ \E v \in Voters, b \in Ballots : MarkerWrite(v, b)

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
        /\ Binds(LIVE, Q, cand, IF Fast THEN PF(LIVE, Q, cand) ELSE {})

Progress == CanLeadAmong(Voters)

\* The installer-side rule's wait ends by catch-up: whenever the rule holds
\* a voter back from a Sync it could otherwise install, every dependency it
\* waits for was executed by a member of the quorum that bound the ballot
\* (the candidate included), so catch-up from that member brings it.
InstallWaitServed ==
    InstallerRule =>
        \A v \in Voters, b \in bound :
            (prom[v] <= b /\ sync[v] < b) =>
                \A e, d \in Cmds :
                    WaitsOn(v, b, e, d) => \E w \in reporters[b] : d \in ExecSet(w)

\* A candidate is never held back by the rule from its own Sync: what its
\* selection leaves out of an entry's order it executed itself, or a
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

\* Env's "reads": an answered read saw every command some voter had
\* executed when it arrived (a write whose caller could have had its answer
\* by then), and its state is a prefix of the order every voter executes
\* (linearizability of current reads).
ReadsSeeAnswered ==
    rd.st = 3 =>
        /\ rd.done \subseteq {rd.ans[i] : i \in DOMAIN rd.ans}
        /\ \A v \in Voters : \A i \in DOMAIN rd.ans :
              i <= Len(exec[v]) => exec[v][i] = rd.ans[i]

Safety == NoReproposalOfDecided /\ OneDecision /\ OneOrder /\ ReleasedOrder /\ ExecutedDecided
          /\ ReadsSeeAnswered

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
