---------------------------- MODULE ClientWindow ----------------------------
(***************************************************************************)
(* One client's sequence window (design Section 6.5): which requests the   *)
(* domain refuses as out of window, and whether the client can ever write  *)
(* again. The code is coord-storage's retry.rs and, for the client,        *)
(* adapters/kine's backend and client packages.                            *)
(*                                                                         *)
(* A request carries the prefix of sequences that its client has finished  *)
(* with. Executing it moves the client's floor up to there, by at most C.  *)
(* One more than W past the floor is refused, and that moves nothing. So a *)
(* client that gets further ahead is refused whatever it acknowledges.     *)
(*                                                                         *)
(* Consensus is left out: an execution is one step, in any order, and an   *)
(* outage is a stretch of steps in which nothing executes. So are other    *)
(* clients, which have floors of their own, and retries of one request.    *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    W,        \* the window (DEFAULT_WINDOW, 1024)
    C,        \* the most one command retires (MAX_RETIRE_PER_COMMAND, 64)
    MaxSeq,   \* the last sequence of a client instance
    MaxInst,  \* client instances
    MaxOut,   \* requests that the client waits for at once
    \* The rules in force, in the order in which the code got them:
    \*   "ack"     a request carries the prefix its client has finished with
    \*   "reopen"  the window is measured from the floor that the request's
    \*             own acknowledgement establishes
    \*   "reads"   a read past half the window is ordered, not just served
    \*   "renew"   a client that is refused goes on as a new client instance
    \* and one the code doesn't have, which would do instead of "renew" but
    \* changes what every voter computes:
    \*   "refused" a refused request's acknowledgement moves the floor too
    \* and one that would be wrong:
    \*   "keepseq" with "renew", the new instance goes on with the old one's
    \*             sequence, and doesn't start at 1
    Rules,
    \* What can happen: "giveup", a client stops waiting for an answer;
    \* "read", it also reads.
    Env

ASSUME W >= 1 /\ C >= 2 /\ C <= W

VARIABLES
    inst,     \* the instance that the client sends under
    next,     \* its next sequence
    waiting,  \* requests that the client has not finished with
    net,      \* frames that may still execute
    floor     \* the domain's floor for each instance

vars == <<inst, next, waiting, net, floor>>

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

\* The contiguous prefix of its current instance that the client has
\* finished with (`Instance.Retire`).
Mine == {w.seq : w \in {v \in waiting : v.inst = inst}}
Acked == IF Mine = {} THEN next - 1
         ELSE (CHOOSE s \in Mine : \A t \in Mine : s <= t) - 1

\* `retires_from`: the floor that f's acknowledgement moves fl to.
Retired(fl, f) == Max(fl, Min(f.ack, Min(f.seq - 1, fl + C)))

\* `admit_at`, for a sequence above the floor.
InWindow(fl, f) ==
    f.seq - (IF "reopen" \in Rules THEN Retired(fl, f) ELSE fl) <= W

\* `evaluate`: a read answered at the leader, which records nothing.
Served(fl, f) ==
    /\ f.read /\ InWindow(fl, f)
    /\ "reads" \in Rules => f.seq - fl <= W \div 2

Refused(fl, f) == f.seq > fl /\ ~InWindow(fl, f)

\* The floor after f executes.
After(fl, f) ==
    IF f.seq <= fl \/ Served(fl, f) THEN fl
    ELSE IF InWindow(fl, f) \/ "refused" \in Rules THEN Retired(fl, f)
    ELSE fl

Init ==
    /\ inst = 1 /\ next = 1 /\ waiting = {} /\ net = {}
    /\ floor = [i \in 1..MaxInst |-> 0]

Send(r) ==
    /\ next <= MaxSeq /\ Cardinality(waiting) < MaxOut
    /\ net' = net \cup {[inst |-> inst, seq |-> next, read |-> r,
                         ack |-> IF "ack" \in Rules THEN Acked ELSE 0]}
    /\ waiting' = waiting \cup {[inst |-> inst, seq |-> next]}
    /\ next' = next + 1
    /\ UNCHANGED <<inst, floor>>

\* The instance and the next sequence of a client that hears what became of
\* its request f at a floor of fl, where they were i and n. The first refusal
\* that it hears of ends its instance (`renewInstance`).
Heard(i, n, fl, f) ==
    IF "renew" \in Rules /\ Refused(fl, f)
    THEN <<i + 1, IF "keepseq" \in Rules THEN n ELSE 1>>
    ELSE <<i, n>>

\* f executes, and the client hears of it if it still waits. What it hears
\* of an instance that it has left changes nothing.
Execute(f) ==
    LET w == [inst |-> f.inst, seq |-> f.seq]
        h == IF w \in waiting /\ f.inst = inst
             THEN Heard(inst, next, floor[inst], f) ELSE <<inst, next>>
        then == IF h[1] <= MaxInst THEN h ELSE <<inst, next>>
    IN  /\ floor' = [floor EXCEPT ![f.inst] = After(@, f)]
        /\ waiting' = waiting \ {w}
        /\ net' = net \ {f}
        /\ inst' = then[1]
        /\ next' = then[2]

\* The caller's deadline passed. Its frame may be lost or execute later.
GiveUp(w) ==
    /\ "giveup" \in Env
    /\ waiting' = waiting \ {w}
    /\ \/ UNCHANGED net
       \/ net' = {f \in net : f.inst /= w.inst \/ f.seq /= w.seq}
    /\ UNCHANGED <<inst, next, floor>>

Next ==
    \/ Send(FALSE)
    \/ "read" \in Env /\ Send(TRUE)
    \/ \E f \in net : Execute(f)
    \/ \E w \in waiting : GiveUp(w)

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

\* Nothing that the client may still present again has been retired.
NothingLost == \A w \in waiting : w.seq > floor[w.inst]

\* The write with sequence s of a client that waits for nothing else.
Write(s) == [seq |-> s, ack |-> IF "ack" \in Rules THEN s - 1 ELSE 0, read |-> FALSE]

\* One of such a client's next n writes is admitted, the first of them with
\* sequence s of instance i, whose floor is fl. After a refusal the client goes
\* on with what Execute gives it too (Heard), and a new instance's floor is 0.
RECURSIVE Admitted(_, _, _, _)
Admitted(i, fl, s, n) ==
    /\ n > 0
    /\ \/ InWindow(fl, Write(s))
       \/ LET h == Heard(i, s + 1, fl, Write(s))
          IN  Admitted(h[1], IF h[1] = i THEN After(fl, Write(s)) ELSE 0,
                       h[2], n - 1)

\* Progress after an outage: once everything in flight has executed or is
\* lost, the client can write again. Checked only there, since what is in
\* flight may still move the floor. Every state leads to such a one.
CanWrite == net = {} => Admitted(inst, floor[inst], next, MaxSeq)

\* Not true under "renew": the run that breaks it shows a client renewed.
OneInstance == inst = 1
=============================================================================
