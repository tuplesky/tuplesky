--------------------------------- MODULE Fast ----------------------------------
(***************************************************************************)
(* Scripted histories of the fast path and the possible-fast rule         *)
(* (task-d134 step 2, part 5; Env's "fast").                               *)
(***************************************************************************)
EXTENDS Scripted

\* @type: (Str, Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
St(a, v, b, c) == [a |-> a, v |-> v, w |-> 0, b |-> b, c |-> c, q |-> {}]
\* @type: (Int, Int, Set(Int)) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Camp(v, b, q) == [a |-> "CampaignFast", v |-> v, w |-> 0, b |-> b, c |-> 0, q |-> q]

\* The fast path's steps, kept out of Scripted's `Do` as the bag's are.
FastNext ==
    /\ step <= Len(Script)
    /\ LET s == Script[step] IN
       CASE s.a = "PreAccept" -> PreAccept(s.v, s.b, s.c)
         [] s.a = "FastCommit" -> FastCommit(s.b, s.c)
         [] s.a = "CampaignFast" -> CampaignFast(s.v, s.b, s.q)
         [] s.a = "Promise" -> Promise(s.v, s.w, s.b)
         [] s.a = "Select" -> Select(s.v, s.b, s.q)
         [] s.a = "Window" -> WindowDurable(s.v)
         [] s.a = "Acked" -> AcceptDurable(s.v, s.b, s.c)
         [] s.a = "Marker" -> MarkerWrite(s.v, s.b)
         [] s.a = "Refused" -> InstallEntryRefused(s.v, s.c)
         [] OTHER -> Do(s)
    /\ step' = step + 1

FastSpec == ScriptInit /\ [][FastNext]_<<vars, step>>
\* A script here is checked to run to its end by `NotDone`, which its run
\* must violate after its other invariants held: TLC took minutes over
\* `ENABLED FastNext` at a campaign step, with the possible-fast rule.

(***************************************************************************)
(* A fast decision recovered. Node 0 proposes command 1 at b0; node 1, in  *)
(* its fast set, pre-accepts it on its own log alike, and node 0 learns it *)
(* decided fast. Node 1 campaigns for b1 from nodes 1 and 2 before any    *)
(* acceptance: only node 1's pre-acceptance holds the command. With the   *)
(* possible-fast rule the selection carries it at ACCEPT under the         *)
(* dependencies it was decided with; without it, it is re-proposed.        *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastRecovered ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("FastCommit", 0, 0, 1),
       Camp(1, 1, {1, 2}) >>

DecidedFast == step = 4 => 1 \in fastd[0]
KeptAtEnd == Done => 1 \in bound /\ kind[1][1] = K_ACC /\ edeps[1][1] = {}

(***************************************************************************)
(* A pre-acceptance that is no fast decision. Node 0 proposes 1 and then  *)
(* 2; node 1 gets 2's payload first and pre-accepts it on its own log     *)
(* (path <<2>>, no dependency), then 1's (path <<2, 1>>, depending on 2), *)
(* so neither acknowledgement is alike and nothing is decided fast. The   *)
(* selection for b1 finds 1 and 2 held alike by its one reporting member, *)
(* whose order is consistent: it adopts both in that order, which is safe *)
(* as neither was decided.                                                 *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
Reordered ==
    << St("Propose", 0, 0, 1),
       St("Propose", 0, 0, 2),
       St("PreAccept", 1, 0, 2),
       St("PreAccept", 1, 0, 1),
       Camp(1, 1, {1, 2}) >>

NothingFast == Done => fastd[0] = {} /\ facks[0][1] = {} /\ facks[0][2] = {}
ReorderedEnd ==
    Done => /\ 1 \in bound
            /\ kind[1][1] = K_ACC /\ edeps[1][1] = {2}
            /\ kind[1][2] = K_ACC /\ edeps[1][2] = {}

(***************************************************************************)
(* Astra on #432, round 1.                                                 *)
(* A pre-acceptance the Sync keeps is no vote of the new ballot. Node 2,  *)
(* outside b0's fast set, pre-accepts 1; b1 (node 1 from nodes 1 and 2)   *)
(* re-proposes it, since its one reporting fast-set member lacks it, and  *)
(* node 2 installs b1 before the re-proposal reaches it. At b2 node 2 is  *)
(* the one reporting member of b1's fast set: its record of 1 carries the *)
(* demoted path, so b2 re-proposes 1 rather than adopt it as fast.        *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
PreDemoted ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 2, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 2, 1, 0),
       Camp(2, 2, {0, 2}) >>
PreDemotedEnd == Done => /\ 2 \in bound /\ rpath[2][1] = DEMOTED /\ kind[2][1] = K_REPROP

(* An empty takeover leaves the key log as it is (`Leader::from_recovered` *)
(* anchors only at a tail), so the first proposal of b1 can be decided    *)
(* fast on node 2's pre-acceptance.                                        *)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
EmptyTakeover ==
    << Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Install", 2, 1, 0),
       St("Propose", 0, 0, 1),
       St("PreAccept", 2, 1, 1),
       St("FastCommit", 0, 1, 1) >>
EmptyTakeoverEnd == Done => 1 \in fastd[1]

(* A fast decision commits only where it was adopted. Node 1 pre-accepts  *)
(* 1 and 2 and the leader learns 2 fast; node 2 pre-accepts only 2, on    *)
(* its own log, and can neither adopt it (1 is unknown there) nor commit  *)
(* it.                                                                     *)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastCommitAdopted ==
    << St("Propose", 0, 0, 1),
       St("Propose", 0, 0, 2),
       St("PreAccept", 1, 0, 1),
       St("PreAccept", 1, 0, 2),
       St("FastCommit", 0, 0, 2),
       St("PreAccept", 2, 0, 2) >>
FastCommitAdoptedEnd ==
    Done => /\ 2 \in fastd[0]
            /\ ~ENABLED Commit(2, 0, 2) /\ ~ENABLED Accept(2, 0, 2)

(* A duplicate synchronization keeps the suffix (`PathLog::sync`). Node 2 *)
(* pre-accepts 1 and 2 and adopts 1, so 2 is pending on its log after it. *)
(* b1's Sync carries 1 at ACCEPT and re-proposes 2; installing 1 again    *)
(* leaves 2 on the log.                                                    *)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
DuplicateSync ==
    << St("Propose", 0, 0, 1),
       St("Propose", 0, 0, 2),
       St("PreAccept", 2, 0, 1),
       St("PreAccept", 2, 0, 2),
       St("Accept", 0, 0, 1),
       St("Accept", 2, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 2, 1, 0),
       St("InstallEntry", 2, 0, 1) >>
DuplicateSyncEnd == Done => /\ kind[1][1] = K_ACC /\ kind[1][2] = K_REPROP
                            /\ rec[2][1].ph = ACC /\ plog[2].pending = <<2>>
(***************************************************************************)
(* task-d34's part 2 (seed 2/3/6's observable: two dependency sets from a  *)
(* fast acknowledgement). Node 1 wins b1 and re-proposes command 1, then  *)
(* proposes command 2 after it. Node 2 pre-accepts 2 on its own key log,   *)
(* with the leader's path but its own dependencies. Node 2 then campaigns *)
(* for b2 from nodes 0 and 2. Counting an acknowledgement on its path     *)
(* alone ("d34" in FixesOff), node 1, still leading b1, learns 2 decided  *)
(* fast under the leader's dependencies, while b2 re-proposes it          *)
(* (`d34-off`). Counting it only with the leader's dependencies too, the  *)
(* acknowledgement is not alike and nothing is decided (`d34-on`).         *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D34Shape ==
    << St("Propose", 0, 0, 1),
       Camp(1, 1, {0, 1}),
       St("Report", 2, 1, 0),
       St("Install", 1, 1, 0),
       St("Accept", 1, 1, 1),
       St("Propose", 0, 0, 2),
       St("Install", 2, 1, 0),
       St("Accept", 2, 1, 1),
       St("PreAccept", 2, 1, 2),
       Camp(2, 2, {0, 2}) >>
D34Off == D34Shape \o << St("FastCommit", 0, 1, 2) >>
D34On == D34Shape
\* Node 2's acknowledgement carries the leader's path, not its dependencies.
PathAlike == step = 10 => rpath[2][2] = ppath[1][2] /\ rec[2][2].deps # pdeps[1][2]
NotLearned == Done => facks[1][2] = {} /\ ~ENABLED FastCommit(1, 2)

(***************************************************************************)
(* The member's walk at a COMMIT entry, seed 4/3/720's shape (Astra on    *)
(* #438). The member holds f (2) under its own dependency e (1), which no *)
(* ballot decided; the selection holds f at COMMIT under b (3), on the    *)
(* same path. Task-d78 stops the walk at f; without it the walk reads     *)
(* the member's record and reaches e, as before task-d78, not the         *)
(* selection's b (task-d123's walk takes an acceptance only).             *)
(***************************************************************************)
Px720 ==
    [m |-> 1, e |-> {2, 3}, ec |-> {2, 3},
     ed |-> [d \in 1..3 |-> IF d = 2 THEN {3} ELSE {}],
     ep |-> [d \in 1..3 |-> IF d = 2 THEN <<6>> ELSE <<>>],
     fb |-> {}, hu |-> {1},
     mph |-> [d \in 1..3 |-> IF d \in {1, 2} THEN PRE ELSE NONE],
     md |-> [d \in 1..3 |-> IF d = 2 THEN {1} ELSE {}],
     mp |-> [d \in 1..3 |-> IF d = 2 THEN <<6>> ELSE <<>>],
     ch |-> {}, x |-> <<>>]
MExpAtCommit == MExp(Px720, 2) = IF Fix("d78") THEN {} ELSE {1}
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
NoSteps == SubSeq(FastRecovered, 1, 0)


(***************************************************************************)
(* Task-d71's two exceptions to the order check, on the report shapes of  *)
(* its Rust regressions (Astra on #438), with four commands. Seed 5/3/822: *)
(* the member holds a (1) at ACCEPT after d (2), and the candidate x (4)   *)
(* after e (3) after a, with d and e undecided; a and x wait last on      *)
(* different re-proposals, kept with the fix and dropped without it.       *)
(* Seed 14/3/11: the member holds a (1) and x (3) at COMMIT, x after d (2), *)
(* which no report holds, and the candidate c (4) after x; the candidate  *)
(* executed a before d, which keeps c with the fix only; executed the      *)
(* other way, c is dropped either way.                                     *)
(***************************************************************************)
PxOf(e, ec, ed, mph, md, hu, ch, x) ==
    [m |-> 1, e |-> e, ec |-> ec, ed |-> ed,
     ep |-> [d \in 1..4 |-> <<>>], fb |-> {}, hu |-> hu, mph |-> mph, md |-> md,
     mp |-> [d \in 1..4 |-> <<>>], ch |-> ch, x |-> x]
Px822 ==
    PxOf({1}, {}, [d \in 1..4 |-> IF d = 1 THEN {2} ELSE {}],
         [d \in 1..4 |-> IF d = 1 THEN ACC ELSE PRE],
         [d \in 1..4 |-> CASE d = 1 -> {2} [] d = 3 -> {1} [] d = 4 -> {3} [] OTHER -> {}],
         {1, 2, 3, 4}, {}, <<>>)
Px11(x) ==
    PxOf({1, 3}, {1, 3}, [d \in 1..4 |-> IF d = 3 THEN {2} ELSE {}],
         [d \in 1..4 |-> CASE d = 2 -> NONE [] d = 4 -> PRE [] OTHER -> COM],
         [d \in 1..4 |-> CASE d = 3 -> {2} [] d = 4 -> {3} [] OTHER -> {}],
         {4}, {1, 2}, x)
D71Cases ==
    /\ Failing(Px822, {4}) = IF Fix("d71") THEN {} ELSE {4}
    /\ Failing(Px11(<<1, 2>>), {4}) = IF Fix("d71") THEN {} ELSE {4}
    /\ Failing(Px11(<<2, 1>>), {4}) = {4}


(***************************************************************************)
(* The fast path over the bag (task-d135 step 1). FastRecovered's fast    *)
(* decision, recovered from reports as sent: node 1 promises b1 and       *)
(* reports its pre-acceptance before node 0 learns the decision, node 2   *)
(* promises after it, and node 1 selects from both reports. The rule     *)
(* adopts command 1 at ACCEPT, as from live reports.                     *)
(***************************************************************************)
\* @type: (Int, Int, Int) => {a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)};
Pr(v, w, b) == [a |-> "Promise", v |-> v, w |-> w, b |-> b, c |-> 0, q |-> {}]
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastBagKept ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       Pr(1, 1, 1),
       St("FastCommit", 0, 0, 1),
       Pr(2, 1, 1),
       [a |-> "Select", v |-> 1, w |-> 0, b |-> 1, c |-> 0, q |-> {1, 2}] >>
DecidedFastBag == step = 5 => 1 \in fastd[0]

(***************************************************************************)
(* The fast path with a restart (task-d135). FastRecovered's decision,    *)
(* then node 1 restarts: its key log comes back from its records, at the  *)
(* path of command 1, the one no other record depends on, with nothing    *)
(* pending (`CommandTable::restore`). Node 0 restarts too and is deposed  *)
(* from b0, so it commits nothing more there.                             *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastRestarted ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("FastCommit", 0, 0, 1),
       St("Crash", 1, 0, 0),
       St("Crash", 0, 0, 0) >>
ResumedAtEnd ==
    Done => /\ ktail[1] = {1}
            /\ plog[1].synced = rpath[1][1]
            /\ plog[1].ap = {}
            /\ 0 \in deposed

(***************************************************************************)
(* The fast path with catch-up (task-d135). FastRecovered's decision,     *)
(* adopted, committed and executed at node 0; then node 2, which never    *)
(* saw command 1, catches it up: it installs the decided path, and        *)
(* command 1 becomes its key's latest outside the log                     *)
(* (`initialize_installed`, `PathLog::install`); it executes it after.    *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastCaughtUp ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("FastCommit", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       St("Execute", 2, 0, 1) >>
CaughtAtEnd ==
    Done => /\ exec[2] = <<1>>
            /\ rpath[2][1] = rpath[0][1]
            /\ ktail[2] = {1}

(***************************************************************************)
(* With storage (task-d135): FastCaughtUp's catch-up at node 2, from node *)
(* 0's durable execution, and a crash at node 2 before the window batch   *)
(* is durable, which it executes nothing before. The record goes back to  *)
(* what it was, nothing, with its path, and the key log resumes empty.    *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastCaughtLost ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("Accept", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("FastCommit", 0, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Durable", 0, 0, 0),
       [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       St("Crash", 2, 0, 0) >>
LostAtEnd ==
    Done => /\ exec[2] = <<>>
            /\ rec[2][1].ph = NONE
            /\ rpath[2][1] = <<>>
            /\ ktail[2] = {}
            /\ plog[2].synced = <<>>
\* Execute waits for the window batch (`next_executable`).
CaughtWaits == step = 10 => ~ENABLED Execute(2, 1)

(***************************************************************************)
(* The other crash point (Astra on #441): the window batch is durable and *)
(* node 2 executes command 1, then crashes before the execution is. The   *)
(* catch-up row comes back at COMMIT, with the decided path, and only the *)
(* execution is lost. Node 2 executes it again and crashes again: the row *)
(* is still durable and unexecuted, and comes back at COMMIT once more    *)
(* (Astra on #441, round 2).                                              *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastCaughtKept ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("Accept", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("FastCommit", 0, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Durable", 0, 0, 0),
       [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       St("Window", 2, 0, 1),
       St("Execute", 2, 0, 1),
       St("Crash", 2, 0, 0),
       St("Execute", 2, 0, 1),
       St("Crash", 2, 0, 0) >>
RowKeptAtEnd ==
    Done => /\ exec[2] = <<>>
            /\ rec[2][1].ph = COM
            /\ rec[2][1].deps = rec[0][1].deps
            /\ rpath[2][1] = rpath[0][1]
            /\ ktail[2] = {1}

(***************************************************************************)
(* A window of two commands shares one batch (Astra on #441, round 2).    *)
(* Node 0 decides and executes commands 1 and 2, durably; node 2 catches  *)
(* both up in one window, whose batch becomes durable at once. Node 2     *)
(* executes 1 alone and crashes: both rows come back at COMMIT. A result  *)
(* with 1 kept and 2 lost, the batch split, is out of the model.          *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastWindowShared ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("Accept", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("FastCommit", 0, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1),
       St("Durable", 0, 0, 0),
       St("Propose", 0, 0, 2),
       St("PreAccept", 1, 0, 2),
       St("Accept", 0, 0, 2),
       St("Acked", 0, 0, 2),
       St("FastCommit", 0, 0, 2),
       St("Commit", 0, 0, 2),
       St("Execute", 0, 0, 2),
       St("Durable", 0, 0, 0),
       [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
       St("Window", 2, 0, 0),
       St("Execute", 2, 0, 1),
       St("Crash", 2, 0, 0) >>
\* One step makes both rows durable: no second batch is left after it.
OneBatch == step = 20 => ~cwin[2].open
BothKeptAtEnd ==
    Done => /\ exec[2] = <<>>
            /\ rec[2][1].ph = COM
            /\ rec[2][2].ph = COM
            /\ rec[2][2].deps = rec[0][2].deps

\* Its negative (Astra on #441, round 3): the window's batch durable after
\* the first install, a second window waits until command 1 has run, so
\* no batch holds 2 alone while 1 is unexecuted.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastWindowSplit == SubSeq(FastWindowShared, 1, 17) \o << St("Window", 2, 0, 0) >>
SecondWaits == step = 19 => /\ ~ENABLED CatchUpStep(2, 0)
                             /\ ENABLED Execute(2, 1)

(***************************************************************************)
(* A COMMIT held in memory is written in the window too (Astra on #441,   *)
(* round 4). As `FastWindowShared`, but node 2 pre-accepts, accepts and  *)
(* commits command 1 itself first, and leaves it unexecuted. Catch-up     *)
(* pulls 1 and 2 in one window, whose batch lands after the acceptance's *)
(* (FIFO; Astra on #456, round 5), and node 2 crashes                      *)
(* before running either: both rows come back at COMMIT (`BothKeptAtEnd`).*)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastWindowLive ==
    SubSeq(FastWindowShared, 1, 2)
    \o << St("PreAccept", 2, 0, 1) >>
    \o SubSeq(FastWindowShared, 3, 5)
    \o << St("Accept", 2, 0, 1), St("Acked", 2, 0, 1) >>
    \o SubSeq(FastWindowShared, 6, 6)
    \o << St("Commit", 2, 0, 1) >>
    \o SubSeq(FastWindowShared, 7, 19)
    \o << St("Crash", 2, 0, 0) >>

(***************************************************************************)
(* A Sync COMMIT entry installed, then a crash before it runs (Astra on   *)
(* #445), without catch-up. Command 1 is accepted at b0 by nodes 0 and 1, *)
(* and node 1 commits it. Node 1 binds b1 from nodes 1 and 2: 1 is a      *)
(* COMMIT entry. Node 2, which never had it, installs b1 and the entry,   *)
(* writing its COMMIT record, and crashes. The record comes back at       *)
(* COMMIT, and node 2's next report names 1 at COMMIT.                     *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SyncCommitKept ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("Accept", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Acked", 1, 0, 1),
       St("Commit", 1, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 2, 1, 0),
       St("InstallEntry", 2, 0, 1),
       St("Crash", 2, 0, 0) >>
SyncCommitKeptEnd ==
    Done => /\ kind[1][1] = K_COM
            /\ exec[2] = <<>> /\ rec[2][1].ph = COM /\ RepPh(2, 1) = COM

\* With a second Sync between (Astra on #445, round 2): node 2 binds b2
\* and installs it, which leaves its COMMIT record at b1 as it is; the
\* record still comes back at COMMIT.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SyncCommitKeptTwice ==
    SubSeq(SyncCommitKept, 1, Len(SyncCommitKept) - 1)
    \o << Camp(2, 2, {1, 2}),
          St("Install", 2, 2, 0),
          St("Crash", 2, 0, 0) >>
SyncCommitKeptTwiceEnd ==
    Done => /\ sync[2] = 2 /\ rec[2][1].bal = 1
            /\ exec[2] = <<>> /\ rec[2][1].ph = COM /\ RepPh(2, 1) = COM

(***************************************************************************)
(* The same entry where node 2's record is its own commit at b0: it       *)
(* executed 1 before the Sync, so installing b1 had nothing to write, and *)
(* the crash loses the execution. The record comes back below COMMIT; the *)
(* entry is pending again (`Follower::resume_sync` queues every entry     *)
(* below COMMIT), so node 2's next report names 1 at COMMIT.               *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SyncCommitRequeued ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("PreAccept", 2, 0, 1),
       St("Accept", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Acked", 1, 0, 1),
       St("Accept", 2, 0, 1),
       St("Acked", 2, 0, 1),
       St("Commit", 1, 0, 1),
       St("Commit", 2, 0, 1),
       St("Execute", 2, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 2, 1, 0),
       St("Crash", 2, 0, 0) >>
SyncCommitRequeuedEnd ==
    Done => /\ kind[1][1] = K_COM
            /\ exec[2] = <<>> /\ rec[2][1].ph # COM
            /\ 1 \in pending[2] /\ RepPh(2, 1) = COM

(***************************************************************************)
(* A Sync COMMIT entry over a commit node 2 holds in memory, unexecuted   *)
(* (Astra on #445, round 5): installing b1 keeps the record, and the      *)
(* entry's row is written once it is ready (`RowReady`), which the crash  *)
(* finds written or not. Written, the record comes back at COMMIT, not    *)
(* pending; not, below COMMIT and pending again, reported at COMMIT.       *)
(* `SyncCommitEither` holds; each outcome is reached (checked to fail).    *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SyncCommitInMemory ==
    SubSeq(SyncCommitRequeued, 1, 11)
    \o << St("Execute", 1, 0, 1),
          Camp(1, 1, {1, 2}),
          St("Install", 2, 1, 0),
          St("Crash", 2, 0, 0) >>
Written == exec[2] = <<>> /\ rec[2][1].ph = COM /\ 1 \notin pending[2]
Unwritten == /\ exec[2] = <<>> /\ rec[2][1].ph = ACC /\ 1 \in pending[2]
             /\ RepPh(2, 1) = COM
SyncCommitEither == Done => Written \/ Unwritten
NotWritten == ~(Done /\ Written)
NotUnwritten == ~(Done /\ Unwritten)

\* Node 2 executes 1 after installing b1 and the crash loses the execution
\* (Astra on #445, round 6): the row may have landed before, and the
\* record then comes back at COMMIT (`NotWritten` checked to fail).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SyncCommitExecuted ==
    SubSeq(SyncCommitInMemory, 1, Len(SyncCommitInMemory) - 1)
    \o << St("Execute", 2, 0, 1), St("Crash", 2, 0, 0) >>

\* Node 2's b1 entry row is ready at once (no dependencies), and the b2
\* campaign counts node 2's report, which waits for every batch queued
\* before its cut (Astra on #445, round 7): the row is written, and the
\* crash after installing b2 brings the record back at COMMIT. Crashed
\* before the b2 campaign, the row may or may not be written
\* (`sync-commit-written`, `sync-commit-unwritten`).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
SyncCommitReported ==
    SubSeq(SyncCommitRequeued, 1, 11)
    \o << Camp(1, 1, {1, 2}),
          St("Install", 1, 1, 0),
          St("Install", 2, 1, 0),
          Camp(2, 2, {1, 2}),
          St("Install", 2, 2, 0),
          St("Crash", 2, 0, 0) >>
SyncCommitReportedEnd == Done => sync[2] = 2 /\ Written

(***************************************************************************)
(* The first re-proposal's anchor (Astra on #445), on the selections      *)
(* themselves, as `D71Cases`: the model reaches neither in its bounds      *)
(* (an acceptance needs its dependencies accepted where it is taken), and *)
(* the code met the shape in the simulator (task-d34). Node 1 leads with  *)
(* nothing executed.                                                       *)
(* - One ACCEPT entry 2 depending on re-proposed 1, and nothing else: 2   *)
(*   awaits 1, so it is no anchor; the latest known was 2, and 1 then     *)
(*   depended on 2, which waited for 1.                                    *)
(* - `reproposals_go_on_after_the_entries_that_follow_them`               *)
(*   (activation.rs): entries a = 1 and x = 3 (x depending on r = 2),      *)
(*   re-proposed r and y = 4. The order is a, r, x, y: r after a, y after  *)
(*   x.                                                                    *)
(***************************************************************************)
\* @type: Int -> Set(Int);
EdOne == [d \in 1..4 |-> IF d = 2 THEN {1} ELSE {}]
\* @type: Int -> Set(Int);
EdFour == [d \in 1..4 |-> IF d = 3 THEN {2} ELSE {}]
AnchorCases ==
    /\ LatestKnown(1, {2}, EdOne) = {2}
    /\ FirstLatest(1, {2}, EdOne, {1}) = {0}
    /\ FirstLatest(1, {1, 3}, EdFour, {2, 4}) = {1}
    /\ ChainDeps({1}, {2, 4}, {1, 3}, EdFour, {2, 4}, 2) = {1}
    /\ ChainDeps({1}, {2, 4}, {1, 3}, EdFour, {2, 4}, 4) = {3}


(***************************************************************************)
(* A report waits for the batches before it (Astra on #456). Command 1 is *)
(* accepted at b0 by nodes 0 and 1, node 1's acceptance still in memory.  *)
(* Node 1 cannot report to its own campaign until that batch is durable   *)
(* (`reported-unacked` stops before the campaign); once it is, the        *)
(* report names 1 at ACCEPT and a crash after it keeps the acceptance      *)
(* (`reported-acked`).                                                     *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReportedUnacked ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("Accept", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("Accept", 1, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Crash", 1, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReportedAcked ==
    SubSeq(ReportedUnacked, 1, 5) \o << St("Acked", 1, 0, 1) >>
    \o SubSeq(ReportedUnacked, 6, 7)
ReportWaits == step = 6 => 1 \notin bound
ReportedKept == Done => /\ kind[1][1] = K_ACC /\ rec[1][1].ph = ACC

(***************************************************************************)
(* The leader's proposal batch durable at PRE-ACCEPT, where a prerequisite *)
(* lags (`leader.rs`'s paired proposal durability tests; Astra on #456,   *)
(* rounds 1 and 2). Node 1 holds command 1's payload at PRE-ACCEPT from   *)
(* b0, campaigns for b1, re-proposes 1 and proposes 2 over it: 2's guard  *)
(* fails, so its batch holds it at PRE-ACCEPT alone. That batch is durable *)
(* (its sends go) and node 1 crashes: 2 comes back at PRE-ACCEPT, and no  *)
(* acceptance counts (`proposal-durable`). On an empty key the guard       *)
(* passes and the batch carries the acceptance: there is no durable        *)
(* PRE-ACCEPT to take (`proposal-guarded` stops there).                    *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ProposalDurable ==
    << St("PreAccept", 1, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Propose", 1, 1, 2),
       St("Acked", 1, 1, 2),
       St("Crash", 1, 0, 0) >>
ProposalKept ==
    Done => /\ rec[1][2].ph = PRE /\ rec[1][2].bal = 1 /\ rec[1][2].deps = {1}
            /\ accepted[1][2] = {} /\ 2 \in pdone[1]
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ProposalGuarded ==
    << St("Propose", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("Crash", 0, 0, 0) >>
GuardedHeld == step = 2 => /\ rec[0][1].ph = PRE /\ unack[0][1].on /\ ~unack[0][1].lag
                           /\ accepted[0][1] = {} /\ 1 \notin pdone[0]


(***************************************************************************)
(* The journal is FIFO (Astra on #456, round 3). Node 0 proposes and      *)
(* accepts 1, then 2 over it, both guards passing. 2's batch cannot be    *)
(* durable before 1's (`batch-order` stops there); once both are, a crash *)
(* keeps both acceptances (`batch-order-acked`).                           *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
BatchOrder ==
    << St("Propose", 0, 0, 1),
       St("Accept", 0, 0, 1),
       St("Propose", 0, 0, 2),
       St("Accept", 0, 0, 2),
       St("Acked", 0, 0, 2),
       St("Crash", 0, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
BatchOrderAcked ==
    SubSeq(BatchOrder, 1, 4) \o << St("Acked", 0, 0, 1) >> \o SubSeq(BatchOrder, 5, 6)
BatchWaits == step = 5 => rec[0][1].ph = ACC /\ rec[0][2].ph = ACC /\ accepted[0][2] = {}
BatchKept == Done => rec[0][1].ph = ACC /\ rec[0][2].ph = ACC

(***************************************************************************)
(* A proposal batch durable at PRE-ACCEPT is behind the Sync rows queued  *)
(* before it, whether it completes later or at once (Astra on #456, round *)
(* 3). Command 1 is committed at nodes 1 and 2 at b0; node 1 holds 2's    *)
(* payload at PRE-ACCEPT, campaigns for b1 and installs its Sync, whose   *)
(* COMMIT entry for 1 over its own unexecuted commit waits to be written. *)
(* It proposes 3 over the re-proposed 2, so 3's guard fails, and 3's batch *)
(* is durable at PRE-ACCEPT: 1's row is written before it, and node 1's   *)
(* crash keeps 1 at COMMIT. `immediate-row` takes every batch as durable  *)
(* at once (no voter holds one in memory, as a trace check does for a     *)
(* voter that does not crash soon); `pending-row` completes each one.     *)
(***************************************************************************)
NoPends(v) == FALSE
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ImmediateRow ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("PreAccept", 2, 0, 1),
       St("Accept", 0, 0, 1),
       St("Accept", 1, 0, 1),
       St("Accept", 2, 0, 1),
       St("Commit", 1, 0, 1),
       St("Commit", 2, 0, 1),
       St("PreAccept", 1, 0, 2),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Propose", 1, 1, 3),
       St("Crash", 1, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
PendingRow ==
    SubSeq(SyncCommitRequeued, 1, 11)
    \o << St("PreAccept", 1, 0, 2),
          Camp(1, 1, {1, 2}),
          St("Install", 1, 1, 0),
          St("Propose", 1, 1, 3),
          St("Acked", 1, 1, 3),
          St("Crash", 1, 0, 0) >>
\* A script's Propose names no leader: node 0 may propose 3 at b0 instead,
\* so both look at the run where node 1 proposed it at b1.
ProposedAt1 == Done /\ rec[1][3].ph = PRE /\ rec[1][3].bal = 1
RowBeforeProposal == ProposedAt1 => rec[1][1].ph = COM
NotProposedAt1 == ~ProposedAt1


(***************************************************************************)
(* Batches complete in the order the voter submitted them, not by         *)
(* dependency (Astra on #456, round 4). ProposalDurable's first five      *)
(* steps leave node 1 with 2 at PRE-ACCEPT durable. It proposes 3 over 2  *)
(* at b1 (a PRE-ACCEPT batch, the guard failing), installs 1's entry and  *)
(* accepts 2: a new batch, after 3's. 2's cannot be durable first          *)
(* (`fifo-later` stops there). With 3's durable a crash keeps both at     *)
(* PRE-ACCEPT (`fifo-first`); with both, 2 at ACCEPT and 3 still there    *)
(* (`fifo-both`). A script's Propose names no leader, so each looks at the *)
(* run where node 1 proposed 3 at b1.                                      *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FifoBase ==
    SubSeq(ProposalDurable, 1, 5)
    \o << St("Propose", 1, 1, 3),
          St("InstallEntry", 1, 1, 1),
          St("Accept", 1, 1, 2) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FifoLater == FifoBase \o << St("Acked", 1, 1, 2), St("Crash", 1, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FifoFirst == FifoBase \o << St("Acked", 1, 1, 3), St("Crash", 1, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FifoBoth == FifoBase \o << St("Acked", 1, 1, 3), St("Acked", 1, 1, 2), St("Crash", 1, 0, 0) >>
ThreeAt1 == Done /\ 3 \in propd[1]
NotThreeAt1 == ~ThreeAt1
FifoFirstKept == ThreeAt1 => rec[1][2].ph = PRE /\ rec[1][3].ph = PRE
FifoBothKept == ThreeAt1 => rec[1][2].ph = ACC /\ rec[1][3].ph = PRE


(***************************************************************************)
(* The leader adopts a lagging proposal only once its proposal batch is   *)
(* durable (`Proposals::unaccepted`; Astra on #456, round 5). FifoBase's  *)
(* run with 2's proposal batch still pending at the acceptance: it waits  *)
(* (`lag-accept-early` stops there, where the round-4 model went on and   *)
(* its crash took 2 back to nothing); durable first, the acceptance is a  *)
(* batch of its own behind 3's, and a crash once all are durable keeps 2  *)
(* at ACCEPT and 3 (`lag-accept`).                                         *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
LagAcceptEarly ==
    SubSeq(ProposalDurable, 1, 4)
    \o << St("Propose", 1, 1, 3),
          St("InstallEntry", 1, 1, 1),
          St("Accept", 1, 1, 2),
          St("Crash", 1, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
LagAccept ==
    SubSeq(ProposalDurable, 1, 4)
    \o << St("Propose", 1, 1, 3),
          St("InstallEntry", 1, 1, 1),
          St("Acked", 1, 1, 2),
          St("Accept", 1, 1, 2),
          St("Acked", 1, 1, 3),
          St("Acked", 1, 1, 2),
          St("Crash", 1, 0, 0) >>

(***************************************************************************)
(* An acceptance pending under a catch-up window keeps its place (Astra   *)
(* on #456, round 5). FastCaughtLost's first eight steps make 1 durable at *)
(* node 0; node 0 proposes and accepts 2, node 2 pre-accepts and accepts   *)
(* both, then catches 1 up. 2's acceptance cannot be durable before 1's    *)
(* (`caught-fifo-waits` stops there). A crash with neither durable takes   *)
(* both back to PRE-ACCEPT (`caught-fifo-lost`); with both, 1 stays at     *)
(* least at ACCEPT (`caught-fifo-kept`).                                    *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtFifo ==
    SubSeq(FastCaughtLost, 1, 8)
    \o << St("Propose", 0, 0, 2),
          St("Accept", 0, 0, 2),
          St("Acked", 0, 0, 2),
          St("PreAccept", 2, 0, 1),
          St("PreAccept", 2, 0, 2),
          St("Accept", 2, 0, 1),
          St("Accept", 2, 0, 2),
          [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}] >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtFifoWaits == CaughtFifo \o << St("Acked", 2, 0, 2), St("Crash", 2, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtFifoLost == CaughtFifo \o << St("Crash", 2, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtFifoKept == CaughtFifo \o << St("Acked", 2, 0, 1), St("Acked", 2, 0, 2), St("Crash", 2, 0, 0) >>
CaughtFifoLostEnd == Done => rec[2][1].ph = PRE /\ rec[2][2].ph = PRE
CaughtFifoKeptEnd == Done => rec[2][1].ph >= ACC /\ rec[2][2].ph = ACC


(***************************************************************************)
(* With storage the leader's own fast vote is its reply, which waits for  *)
(* its proposal batch: a fast decision on a proposal the leader holds in  *)
(* memory would be lost with it (the weekly `fast-storage` bound found    *)
(* that in 5 steps). `fast-own-held` stops before the decision;           *)
(* `fast-own-durable` decides once the batch is durable.                   *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastOwnHeld ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("FastCommit", 0, 0, 1),
       St("Crash", 0, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
FastOwnDurable ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("Accept", 0, 0, 1),
       St("Acked", 0, 0, 1),
       St("FastCommit", 0, 0, 1) >>
FastOwnDecided == Done => 1 \in fastd[0]
\* Accepted in memory, the batch pending: no decision yet (`tests/leader.rs`'s
\* early-quorum regression; Astra on #456).
FastOwnWaits == step = 4 => ~ENABLED FastCommit(0, 1)


(***************************************************************************)
(* One journal for acceptances, catch-up windows and execution groups     *)
(* (Astra on #456, round 6), from CaughtFifo's run (node 2 accepts 1 and  *)
(* 2). An execution group node 2 submits after both acceptances is        *)
(* durable only after them (`exec-durable-waits` stops there), and a      *)
(* crash keeping it keeps 2's acceptance (`exec-keeps-adoption`); one     *)
(* accepted after the group is lost with it (`exec-then-adoption`). The   *)
(* window waits for 2's acceptance submitted before it                    *)
(* (`window-waits-other` stops there), and an acceptance submitted after  *)
(* the window waits for it (`adoption-waits-window` stops there;          *)
(* `adoption-after-window` lands the window first). A report waits for an *)
(* open window (`report-waits-window` stops there); with the window       *)
(* durable the report and the restored row agree (`report-after-window`). *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ExecDurableWaits ==
    SubSeq(CaughtFifo, 1, 15)
    \o << St("Acked", 2, 0, 1), St("Commit", 2, 0, 1), St("Execute", 2, 0, 1),
          St("Durable", 2, 0, 0), St("Crash", 2, 0, 1) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ExecKeepsAdoption ==
    SubSeq(CaughtFifo, 1, 15)
    \o << St("Acked", 2, 0, 1), St("Commit", 2, 0, 1), St("Execute", 2, 0, 1),
          St("Crash", 2, 0, 1) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ExecThenAdoption ==
    SubSeq(CaughtFifo, 1, 14)
    \o << St("Acked", 2, 0, 1), St("Commit", 2, 0, 1), St("Execute", 2, 0, 1),
          St("Accept", 2, 0, 2), St("Crash", 2, 0, 1) >>
AdoptionKept == Done => rec[2][2].ph = ACC
AdoptionLost == Done => rec[2][2].ph = PRE
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
WindowWaitsOther == CaughtFifo \o << St("Acked", 2, 0, 1), St("Window", 2, 0, 0), St("Crash", 2, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
AdoptionWaitsWindow ==
    SubSeq(CaughtFifo, 1, 13)
    \o << [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
          St("Accept", 2, 0, 2), St("Acked", 2, 0, 2), St("Crash", 2, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
AdoptionAfterWindow ==
    SubSeq(CaughtFifo, 1, 13)
    \o << [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
          St("Window", 2, 0, 0),
          St("Accept", 2, 0, 2), St("Acked", 2, 0, 2), St("Crash", 2, 0, 0) >>
AfterWindowKept == Done => rec[2][1].ph = COM /\ rec[2][2].ph = ACC
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReportWaitsWindow == SubSeq(FastCaughtLost, 1, 9) \o << Camp(1, 1, {1, 2}), St("Crash", 2, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReportAfterWindow ==
    SubSeq(FastCaughtLost, 1, 9) \o << St("Window", 2, 0, 0), Camp(1, 1, {1, 2}), St("Crash", 2, 0, 0) >>
ReportedKeptRow == Done => rec[2][1].ph = COM


(***************************************************************************)
(* Astra on #456, round 7. A window's batch is fixed once anything is      *)
(* submitted after it: node 2 catches 1 up and accepts 2, and catch-up     *)
(* does not add 2 to that window (`window-sealed` stops there). An         *)
(* acceptance under a lost window, submitted before a kept execution, is  *)
(* durable (`lost-window-keeps-adoption`). With every batch written at     *)
(* once unless something before it is pending (`Pends <- NoPends`, as a   *)
(* trace check takes a voter that does not crash soon), node 0's          *)
(* proposal of 2 after an execution not yet durable still waits for it:   *)
(* no fast decision before (`immediate-waits` stops there; with the       *)
(* execution durable first, `immediate-after-durable` decides).           *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
WindowSealedRun ==
    SubSeq(FastWindowShared, 1, 16) \o SubSeq(CaughtFifo, 12, 13)
    \o << [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
          St("Accept", 2, 0, 2),
          [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
          St("Crash", 2, 0, 0) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
LostWindowKeepsAdoption ==
    SubSeq(FastWindowShared, 1, 16) \o SubSeq(CaughtFifo, 12, 15)
    \o << St("Acked", 2, 0, 1), St("Commit", 2, 0, 1), St("Execute", 2, 0, 1),
          [a |-> "CatchUp", v |-> 2, w |-> 0, b |-> 0, c |-> 0, q |-> {}],
          St("Crash", 2, 0, 1) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ImmediateBase ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       St("Accept", 0, 0, 1),
       St("FastCommit", 0, 0, 1),
       St("Commit", 0, 0, 1),
       St("Execute", 0, 0, 1) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ImmediateWaits ==
    ImmediateBase
    \o << St("Propose", 0, 0, 2), St("PreAccept", 1, 0, 2), St("Accept", 0, 0, 2),
          St("FastCommit", 0, 0, 2) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ImmediateAfterDurable ==
    ImmediateBase
    \o << St("Durable", 0, 0, 0),
          St("Propose", 0, 0, 2), St("PreAccept", 1, 0, 2), St("Accept", 0, 0, 2),
          St("FastCommit", 0, 0, 2) >>
SecondDecided == Done => 2 \in fastd[0]


(***************************************************************************)
(* The leader's proposal batch carries its acceptance where the guard     *)
(* passed: the leader accepts as it builds the batch (`leader.rs`; Astra  *)
(* on #456, round 8). Node 0 proposes 1 at b0 and holds it; nodes 1 and 2 *)
(* take b1, adopt 1 there, commit and execute it, and node 0 catches it   *)
(* up at COMMIT before the model's acceptance step. The batch completes   *)
(* with the acceptance, and a crash before the window is durable takes 1  *)
(* back to ACCEPT (`caught-proposal`). FastWindowShared's first decision, *)
(* then a proposal of 2 and an execution of 1 after it, kept by a crash:  *)
(* 2's batch, before it, is durable with ACCEPT (`held-accept-kept`).      *)
(* Where the guard failed, the batch is the proposal alone: node 1 leads  *)
(* b1 and proposes 2 behind its pending entry of 1; node 2, which took    *)
(* 2's payload, leads b2 with node 0 and executes 2; node 1 catches 2 up  *)
(* over its proposal, which completes without an acceptance, and a crash *)
(* takes 2 back to PRE-ACCEPT (`caught-lagging`; Gemini on #456).          *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtProposal ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Install", 2, 1, 0),
       St("InstallEntry", 1, 0, 1),
       St("InstallEntry", 2, 0, 1),
       St("Commit", 1, 1, 1),
       St("Execute", 1, 1, 1),
       St("Durable", 1, 0, 0),
       [a |-> "CatchUp", v |-> 0, w |-> 1, b |-> 0, c |-> 0, q |-> {}],
       St("Acked", 0, 0, 1),
       St("Crash", 0, 0, 0) >>
CaughtProposalEnd ==
    Done => /\ 0 \in accepted[0][1]
            /\ rec[0][1] = [ph |-> ACC, deps |-> {}, bal |-> 0]
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
HeldAcceptKept ==
    SubSeq(FastWindowShared, 1, 6)
    \o << St("Propose", 0, 0, 2),
          St("Execute", 0, 0, 1),
          St("Crash", 0, 0, 1) >>
HeldAcceptKeptEnd == Done => rec[0][2] = [ph |-> ACC, deps |-> {1}, bal |-> 0]
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
CaughtLagging ==
    << St("PreAccept", 1, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Propose", 1, 1, 2),
       St("PreAccept", 2, 0, 2),
       Camp(2, 2, {0, 2}),
       St("Install", 2, 2, 0),
       St("Install", 0, 2, 0),
       St("Accept", 2, 2, 2),
       St("Acked", 2, 2, 2),
       St("Accept", 0, 2, 2),
       St("Acked", 0, 2, 2),
       St("Commit", 2, 2, 2),
       St("Execute", 2, 0, 2),
       St("Durable", 2, 0, 0),
       [a |-> "CatchUp", v |-> 1, w |-> 2, b |-> 0, c |-> 0, q |-> {}],
       St("Acked", 1, 1, 2),
       St("Crash", 1, 0, 0) >>
CaughtLaggingEnd ==
    Done => /\ 1 \notin accepted[1][2]
            /\ rec[1][2] = [ph |-> PRE, deps |-> {1}, bal |-> 1]


(***************************************************************************)
(* A re-proposal carries the leader's own record's path, the demoted one  *)
(* where the leader held a pre-acceptance (`Leader::repropose`). The      *)
(* Verus thread's history (task-d142): commands 1 and 2 at b0, node 1     *)
(* pre-accepts only 2; b3 and b5 re-propose, node 0 decides 3 fast at b5  *)
(* and pre-accepts 1 behind it; b6's selection must not lose 3. With the  *)
(* model's old fresh re-proposal path, which no follower's log reached,   *)
(* b6 re-proposed 3 (Safety). `reproposal-path` runs to its end.          *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReproposalPathRun ==
    << St("Propose",0,0,1), St("Propose",0,0,2), St("PreAccept",1,0,2),
       Camp(0,3,{0,1}), St("Install",0,3,0), St("Install",1,3,0),
       Camp(2,5,{1,2}), St("Install",2,5,0), St("Report",0,5,0), St("Install",0,5,0),
       St("Propose",0,0,3), St("PreAccept",0,5,3), St("FastCommit",0,5,3),
       St("PreAccept",0,5,1), St("Accept",2,5,2), Camp(0,6,{0,2}) >>

(***************************************************************************)
(* A re-proposal delivered late keeps the path its leader sent. Node 1    *)
(* takes b1 and re-proposes 1, which it held pre-accepted: the demoted    *)
(* path. Its own acceptance goes first; the copy to node 0 is late. Node  *)
(* 2 takes b2 without 1, and a client presents 1 again: node 1 reports    *)
(* late, installs b2 and accepts b2's proposal under a path of b2's. Node *)
(* 0, still at b1, then accepts b1's re-proposal under b1's demoted path, *)
(* not node 1's record as it stands (`reproposal-late`; Astra on #464).   *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReproposalLate ==
    << St("Propose",0,0,1), St("PreAccept",1,0,1),
       Camp(1,1,{0,1,2}), St("Install",1,1,0), St("Install",0,1,0), St("Accept",1,1,1),
       Camp(2,2,{2,3,4}), St("Install",2,2,0), St("Propose",0,0,1),
       St("Report",1,2,0), St("Install",1,2,0), St("PreAccept",1,2,1), St("Accept",1,2,1),
       St("Accept",0,1,1) >>
ReproposalLateEnd == Done => rpath[0][1] = DEMOTED /\ rpath[1][1] # DEMOTED

(***************************************************************************)
(* A re-proposal waits for its leader's activation (Astra on #464, round  *)
(* 2). Voter 2 accepted 1 at b0; node 1 takes b1 and installs it; node 2  *)
(* takes b2, re-proposing 1 below the source ballot. Before node 2        *)
(* installs its own Sync, which demotes its b0 acceptance, voter 1 cannot *)
(* accept the re-proposal (`reproposal-early`, which stops there). Once   *)
(* node 2 has installed, both get the demoted path (`reproposal-active`). *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReproposalEarly ==
    << St("Propose",0,0,1), St("PreAccept",2,0,1), St("Accept",2,0,1),
       Camp(1,1,{0,1}), St("Install",1,1,0), Camp(2,2,{1,2}),
       St("Install",1,2,0), St("Accept",1,2,1),
       St("Install",2,2,0), St("Accept",2,2,1) >>
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
ReproposalActive ==
    SubSeq(ReproposalEarly, 1, 7)
    \o << St("Install",2,2,0), St("Accept",1,2,1), St("Accept",2,2,1) >>
ReproposalEarlyWaits == step <= 8
ReproposalActiveEnd == Done => rpath[1][1] = DEMOTED /\ rpath[2][1] = DEMOTED

(***************************************************************************)
(* task-d148, the Verus thread's history with five voters. b1's Sync    *)
(* leaves command 1 out (node 2, which accepted it at b0, reports late), *)
(* and a client presents it again: b1 proposes 1, 2 and 4 and decides 4  *)
(* fast. b2's selection reads node 2's records, which name dependencies  *)
(* no leader gave. With the possible-fast rule's path check ("d148" in   *)
(* FixesOff) b2 drops 4, decided fast, and proposes it again under other *)
(* dependencies (`d148-off`, Safety); without it b2 keeps 4 (`d148-on`). *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D148 ==
    << St("Propose",0,0,1), St("PreAccept",2,0,1), St("Accept",2,0,1),
       Camp(1,1,{1,3,4}), St("Report",2,1,0), St("PreAccept",2,0,2),
       St("Install",1,1,0), St("Install",2,1,0), St("Install",3,1,0), St("Install",4,1,0),
       St("Propose",0,0,1), St("Propose",0,0,2), St("Propose",0,0,4),
       St("PreAccept",3,1,1), St("PreAccept",3,1,2), St("PreAccept",3,1,4),
       St("PreAccept",2,1,4), St("PreAccept",2,1,3), St("PreAccept",2,1,1),
       St("Accept",1,1,1), St("Accept",1,1,2), St("Accept",1,1,4),
       St("Accept",3,1,1), St("Accept",3,1,2),
       St("PreAccept",4,1,1), St("PreAccept",4,1,2), St("Accept",4,1,1), St("Accept",4,1,2),
       St("FastCommit",0,1,4),
       St("Commit",1,1,1), St("Commit",1,1,2), St("Commit",1,1,4),
       St("Execute",1,0,1), St("Execute",1,0,2), St("Execute",1,0,4),
       Camp(2,2,{2,3,4}) >>


(***************************************************************************)
(* task-d150: a follower casts no fast vote while an entry of its Sync    *)
(* still waits to be installed (`Follower::votes_fast`), and its record   *)
(* keeps the demoted path. Node 1 takes b1 and re-proposes 1; node 2      *)
(* installs b1 with 1 pending, then pre-accepts b1's new command 2, whose *)
(* payload came before its proposal ("payload"): an acknowledgement held  *)
(* for that proposal before it was made, so no dependencies or path of    *)
(* the proposal's can refuse it. With "d150" in FixesOff it is held       *)
(* (`d150-off`, D150Vote); with the fix it is not, and the path is the    *)
(* demoted one (`d150-on`, D150Path) (Astra on #464).                     *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D150 ==
    << St("Propose", 0, 0, 1),
       St("PreAccept", 1, 0, 1),
       Camp(1, 1, {1, 2}),
       St("Install", 1, 1, 0),
       St("Install", 2, 1, 0),
       St("PreAccept", 2, 1, 2) >>
D150Vote == Done => 2 \notin facks[1][2]
D150Path == Done => /\ 1 \in pending[2] /\ 2 \notin propd[1] /\ rpath[2][2] = DEMOTED

(***************************************************************************)
(* task-d178 (seed 10/5/949): a row written behind a Sync marker in       *)
(* flight. Node 0 accepts 2 at b0 under {}. b1's selection (nodes 0, 1    *)
(* and 3) has it at ACCEPT; b2's (nodes 1, 2 and 4) meets 1 and 2 only as *)
(* node 4's pre-acceptances, and proposes both again, 2 after 1. Node 3   *)
(* installs b1's Sync, promises b2, and installs 2 in memory: the promise *)
(* fences that batch. It writes b2's marker, which demotes 2, and before  *)
(* the marker is durable 1's payload arrives: its record names 2, so its  *)
(* batch carries 2's rows. Written as the table has them ("d178" in       *)
(* FixesOff, `d178-off`), they are b1's acceptance after the marker, and  *)
(* node 3 reports it as b2's. Node 2 accepts 2 at b2 under {1}, and b4's  *)
(* campaign from nodes 2, 3 and 4 meets one command accepted at one       *)
(* ballot under two sets of dependencies (NoIncompatible). Written as the *)
(* marker leaves them (`d178-on`), node 3 reports a pre-acceptance, and   *)
(* b4 carries 2 as b2 accepted it.                                        *)
(***************************************************************************)
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178 ==
    << St("Propose", 0, 0, 2),
       St("Accept", 0, 0, 2),
       St("PreAccept", 4, 0, 1),
       St("PreAccept", 4, 0, 2),
       Camp(1, 1, {0, 1, 3}),
       Camp(2, 2, {1, 2, 4}),
       St("Marker", 3, 1, 0),
       St("Install", 3, 1, 0),
       St("Report", 3, 2, 0),
       St("Refused", 3, 0, 2),
       St("Marker", 3, 2, 0),
       St("PreAccept", 3, 1, 1),
       St("Install", 3, 2, 0),
       St("Marker", 2, 2, 0),
       St("Install", 2, 2, 0),
       St("Accept", 2, 2, 1),
       St("Accept", 2, 2, 2),
       Camp(4, 4, {2, 3, 4}) >>
\* b4 carries 2 as b2's leader accepted it.
D178Kept == Done => 4 \in bound /\ kind[4][2] = K_ACC /\ edeps[4][2] = {1}
\* Node 3's record of 2 once b2's marker is durable.
D178Demoted == step = 14 => rec[3][2].ph = PRE /\ sync[3] = 2

\* The same up to 1's payload, and node 3 crashes before the marker is
\* durable: the journal keeps no batch behind one it lost, so 1's record
\* goes with the marker and leaves the key's tail, 2 waits to be installed
\* again, and node 3 is still at b1. It installs b2's Sync after (Astra on
\* #485).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Lost == SubSeq(D178, 1, 12) \o
    << St("Restart", 3, 0, 0),
       St("Marker", 3, 2, 0),
       St("Install", 3, 2, 0) >>
D178Behind == step = 13 => rec[3][1].ph = PRE /\ rec[3][2].ph = ACC /\ mark[3].mark = 2
D178GoneToo == step = 14 => /\ rec[3][1] = NoRec /\ rpath[3][1] = <<>>
                            /\ rec[3][2].ph = NONE /\ 2 \in pending[3]
                            /\ ktail[3] = {} /\ sync[3] = 1 /\ prom[3] = 2

\* b2's selection from nodes 0, 1 and 2 carries 2 as b1's did, so its
\* marker writes no row of it: node 3 holds 2 at ACCEPT in memory, from an
\* entry whose batch was refused, and has no row until a batch writes one
\* (Astra on #485, round 2).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Alike ==
    SubSeq(D178, 1, 5) \o << Camp(2, 2, {0, 1, 2}) >> \o SubSeq(D178, 7, 11)
        \o << St("Install", 3, 2, 0) >>
\* A crash then: 2 is only an entry to install.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Unwritten == D178Alike \o << St("Restart", 3, 0, 0) >>
D178NoRow == Done => /\ sync[3] = 2 /\ 2 \in pending[3] /\ rec[3][2] = NoRec
                     /\ rpath[3][2] = <<>> /\ ktail[3] = {}
\* b2's entry installed first, its batch has the row.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Entry == D178Alike \o << St("InstallEntry", 3, 0, 2), St("Restart", 3, 0, 0) >>
D178Row == Done => rec[3][2].ph = ACC /\ ktail[3] = {2}
\* A payload that names 2 carries its row, though 2's entry still waits.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Carried == D178Alike \o << St("PreAccept", 3, 2, 1), St("Restart", 3, 0, 0) >>
D178Both == Done => rec[3][2].ph = ACC /\ rec[3][1].ph = PRE /\ rec[3][1].deps = {2}

\* b2's selection from nodes 1, 2 and 4 meets no record of 2, which node 3's
\* report names, so its marker releases it. 1's payload names 2 while the
\* marker is in flight. Before task-d178 ("d178" in FixesOff) its batch
\* carried 2's row, which outlived the release: node 3 then reports b1's
\* acceptance as b2's.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Release ==
    SubSeq(D178, 1, 3) \o SubSeq(D178, 5, 13)
D178Released == Done => /\ sync[3] = 2 /\ rec[3][2] = NoRec /\ rpath[3][2] = <<>>
                        /\ rec[3][1].ph = PRE /\ 2 \notin pending[3]

\* The same with 2 still waiting for its payload at node 3: the marker
\* releases the entry, and 2's payload is not taken while it is in flight.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Waiting == SubSeq(D178Release, 1, 8) \o << St("Marker", 3, 2, 0) >>
D178NotTaken == Done => mark[3].rel = {2} /\ ~ENABLED PreAccept(3, 1, 2)

\* Node 3 pre-accepted 2 at b0 under b1's dependencies: that row stands for
\* the entry whose batch was refused (`row_current` leaves the phase out),
\* so 1's payload doesn't write 2 again, and a crash gives the
\* pre-acceptance back.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Current ==
    << St("Propose", 0, 0, 2),
       St("Accept", 0, 0, 2),
       St("PreAccept", 3, 0, 2),
       Camp(1, 1, {0, 1, 3}),
       St("Marker", 3, 1, 0),
       St("Install", 3, 1, 0),
       Camp(2, 2, {0, 1, 2}),
       St("Report", 3, 2, 0),
       St("Refused", 3, 0, 2),
       St("PreAccept", 3, 1, 1),
       St("Restart", 3, 0, 0) >>
D178Stands == Done => /\ rec[3][2].ph = PRE /\ 2 \in pending[3]
                      /\ rec[3][1].ph = PRE /\ rec[3][1].deps = {2}

\* The entry is installed again before the payload comes
\* (`sync_reinstall`): its batch follows the promise, so it is kept, and a
\* crash gives b1's acceptance back.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Again ==
    SubSeq(D178Current, 1, 9)
        \o << St("InstallEntry", 3, 0, 2), St("PreAccept", 3, 1, 1), St("Restart", 3, 0, 0) >>
D178Accepted == Done => /\ rec[3][2] = [ph |-> ACC, deps |-> {}, bal |-> 1] /\ 2 \notin pending[3]
                        /\ rec[3][1].ph = PRE /\ rec[3][1].deps = {2}

\* b1 decides 2 at nodes 0, 1 and 2, and node 3 learns it over an entry
\* whose batch was refused. A commit writes no row, so a crash before 2
\* executes leaves only the entry.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Commit ==
    << St("Propose", 0, 0, 2),
       St("Accept", 0, 0, 2),
       Camp(1, 1, {0, 1, 3}),
       St("Report", 2, 1, 0),
       St("Marker", 1, 1, 0), St("Install", 1, 1, 0), St("InstallEntry", 1, 0, 2),
       St("Marker", 0, 1, 0), St("Install", 0, 1, 0), St("InstallEntry", 0, 0, 2),
       St("Marker", 2, 1, 0), St("Install", 2, 1, 0), St("InstallEntry", 2, 0, 2),
       St("Marker", 3, 1, 0), St("Install", 3, 1, 0),
       Camp(2, 2, {0, 1, 2}),
       St("Report", 3, 2, 0),
       St("Refused", 3, 0, 2),
       St("Marker", 3, 2, 0),
       St("Commit", 3, 1, 2),
       St("Restart", 3, 0, 0) >>
D178Uncommitted == Done => rec[3][2] = NoRec /\ 2 \in pending[3]
D178Learned == step = 21 => rec[3][2].ph = COM /\ mark[3].mark = 2

\* The same installed at b2, and a report for b4 after it: the report waits
\* for the rows queued before it, 2's COMMIT row among them, so a crash
\* keeps the decision (Astra on #485, round 3).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Flushed == SubSeq(D178Commit, 1, Len(D178Commit) - 1) \o
    << St("Install", 3, 2, 0), Camp(4, 4, {2, 3, 4}), St("Restart", 3, 0, 0) >>
D178KeptCommit == Done => rec[3][2].ph = COM /\ 2 \notin pending[3]

\* Node 3 restarts between its report and the marker, with 2 only an entry:
\* the cut it rebuilds from its rows doesn't have 2, so b2's marker doesn't
\* release it and 2's payload is taken (Astra on #485, round 3).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Rebuilt == SubSeq(D178Waiting, 1, 8) \o << St("Restart", 3, 0, 0), St("Marker", 3, 2, 0) >>
D178Taken == Done => mark[3].rel = {} /\ ENABLED PreAccept(3, 1, 2)

\* Node 3 learns the decision before b2's marker, and 1's payload carries
\* 2's row as decided, so a crash keeps the decision.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Decided == SubSeq(D178Commit, 1, 18) \o
    << St("Commit", 3, 1, 2), St("PreAccept", 3, 1, 1), St("Restart", 3, 0, 0) >>

\* The decision and then the payload both come while b2's marker is in
\* flight: 1's record and 2's COMMIT row are one batch, so a crash after the
\* marker keeps both (Astra on #485, round 4).
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Together == SubSeq(D178Commit, 1, 20) \o
    << St("PreAccept", 3, 1, 1), St("Install", 3, 2, 0), St("Restart", 3, 0, 0) >>
D178Written == step = 23 => 2 \in comRow[3]
\* The payload first: its batch carried the acceptance, and no COMMIT row is
\* written with it.
\* @type: Seq({a: Str, v: Int, w: Int, b: Int, c: Int, q: Set(Int)});
D178Before == SubSeq(D178Commit, 1, 19) \o
    << St("PreAccept", 3, 1, 1), St("Commit", 3, 1, 2), St("Install", 3, 2, 0) >>
D178NotWritten == step = 23 => 2 \notin comRow[3] /\ rec[3][2].ph = COM

================================================================================
