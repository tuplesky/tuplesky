//! The voters, the ballots and the steps they take, with the frame log.
//!
//! The steps are those of `spec/tla/FrameLog.tla`, with no bound on the
//! voters, the ballots, the commands or the crashes. A log stands for its
//! chain digest: two logs are equal exactly if their digests at that position
//! are.
//!
//! What a log holds, an `int` here, is a command as it was admitted: its id with
//! its admission digest. The same command under other admission facts (task-d14)
//! is another entry with the same [`Config::id`], so votes for the two never
//! count together.
use vstd::prelude::*;

verus! {

pub type Voter = nat;

pub type Ballot = nat;

pub type Log = Seq<int>;

// ---- Logs ----
/// `a` is a start of `b`.
pub open spec fn starts(a: Log, b: Log) -> bool {
    &&& a.len() <= b.len()
    &&& forall|i: int| 0 <= i < a.len() ==> #[trigger] a[i] == b[i]
}

/// One of two logs is a start of the other.
pub open spec fn agree(a: Log, b: Log) -> bool {
    starts(a, b) || starts(b, a)
}

pub open spec fn longer(a: Log, b: Log) -> Log {
    if a.len() >= b.len() {
        a
    } else {
        b
    }
}

// ---- The state ----
/// What a voter holds.
pub ghost struct VoterState {
    /// The highest ballot it promised.
    pub prom: Ballot,
    /// The ballot whose Sync it installed last: its log's label.
    pub label: Ballot,
    /// Its accepted log, durable through `durable`.
    pub acc: Log,
    pub durable: nat,
    /// What it pre-accepted after that, in its order.
    pub tail: Log,
    /// What it knows to be decided. It executed that.
    pub com: Log,
}

impl VoterState {
    pub open spec fn full(self) -> Log {
        self.acc + self.tail
    }
}

/// A voter's report, sent with its promise.
pub ghost struct Report {
    pub label: Ballot,
    pub acc: Log,
    pub tail: Log,
}

impl Report {
    pub open spec fn full(self) -> Log {
        self.acc + self.tail
    }
}

/// What there is of a ballot. Reports and votes stay: a message can always
/// still come.
pub ghost struct BallotState {
    /// Its Sync, once its candidate bound one.
    pub sync: Option<Log>,
    /// Its leader's log: the Sync, and all it proposed since.
    pub prop: Log,
    /// Its leader leads it: it neither restarted nor promised another.
    pub live: bool,
    pub report: spec_fn(Voter) -> Option<Report>,
    /// Who installed its Sync.
    pub inst: spec_fn(Voter) -> bool,
    /// The log each voter acknowledged as accepted.
    pub ack: spec_fn(Voter) -> Log,
    /// The logs each voter acknowledged fast.
    pub fast: spec_fn(Voter) -> Set<Log>,
}

pub ghost struct World {
    pub v: spec_fn(Voter) -> VoterState,
    pub b: spec_fn(Ballot) -> BallotState,
}

/// The voters, who leads each ballot, its fixed fast set, which command each
/// entry of a log admits, and which entries end the configuration.
pub ghost struct Config {
    pub voters: Set<Voter>,
    pub leader: spec_fn(Ballot) -> Voter,
    pub fast: spec_fn(Ballot) -> Set<Voter>,
    pub id: spec_fn(int) -> int,
    pub ends: spec_fn(int) -> bool,
}

impl Config {
    /// The log has the command of entry `c`, under these admission facts or
    /// others.
    pub open spec fn has(self, log: Log, c: int) -> bool {
        exists|i: int| 0 <= i < log.len() && (self.id)(#[trigger] log[i]) == (self.id)(c)
    }

    /// The log has come to the configuration's end.
    pub open spec fn ended(self, log: Log) -> bool {
        log.len() > 0 && (self.ends)(log.last())
    }

    pub open spec fn majority(self, q: Set<Voter>) -> bool {
        &&& q.subset_of(self.voters)
        &&& 2 * q.len() > self.voters.len()
    }

    /// Every fast set is a majority with the ballot's leader in it.
    pub open spec fn ok(self) -> bool {
        &&& forall|b: Ballot| #[trigger]
            self.majority((self.fast)(b)) && (self.fast)(b).contains((self.leader)(b))
    }
}

// ---- What is decided ----
/// A majority acknowledged the log at the ballot as accepted.
pub open spec fn decided_slow(cfg: Config, w: World, b: Ballot, x: Log) -> bool {
    exists|q: Set<Voter>| #[trigger]
        cfg.majority(q) && forall|m: Voter| #[trigger]
            q.contains(m) ==> starts(x, ((w.b)(b).ack)(m))
}

/// The leader did, and every other member of the fast set acknowledged it,
/// fast or not.
pub open spec fn decided_fast(cfg: Config, w: World, b: Ballot, x: Log) -> bool {
    forall|m: Voter| #[trigger]
        (cfg.fast)(b).contains(m) ==> starts(x, ((w.b)(b).ack)(m)) || (m != (cfg.leader)(b) && ((
        w.b)(b).fast)(m).contains(x))
}

pub open spec fn decided(cfg: Config, w: World, b: Ballot, x: Log) -> bool {
    decided_slow(cfg, w, b, x) || (decided_fast(cfg, w, b, x) && starts(x, (w.b)(b).prop))
}

/// The start of a decided log: all that a voter may execute.
pub open spec fn known(cfg: Config, w: World, x: Log) -> bool {
    exists|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(x, g)
}

// ---- The steps ----
pub open spec fn with_voter(w: World, v: Voter, s: VoterState) -> World {
    World {
        v: |u: Voter|
            if u == v {
                s
            } else {
                (w.v)(u)
            },
        b: w.b,
    }
}

pub open spec fn with_ballot(w: World, b: Ballot, s: BallotState) -> World {
    World {
        v: w.v,
        b: |c: Ballot|
            if c == b {
                s
            } else {
                (w.b)(c)
            },
    }
}

/// The voter leads nothing any more.
pub open spec fn stops_leading(cfg: Config, w: World, v: Voter) -> World {
    World {
        v: w.v,
        b: |c: Ballot| BallotState { live: (w.b)(c).live && (cfg.leader)(c) != v, ..(w.b)(c) },
    }
}

/// The voter follows the ballot: it installed it and promised no other since.
pub open spec fn follows(w: World, v: Voter, b: Ballot) -> bool {
    (w.v)(v).label == b && (w.v)(v).prom == b
}

/// Rules 1 and 2. The leader puts a command at the end of its log, unless it is
/// there, under any admission facts, or the log has ended (rule 13). Its frame may
/// leave at once.
pub open spec fn propose(cfg: Config, w: World, b: Ballot, c: int, w2: World) -> bool {
    &&& (w.b)(b).live
    &&& !cfg.has((w.b)(b).prop, c)
    &&& !cfg.ended((w.b)(b).prop)
    &&& w2 == proposed(cfg, w, b, c)
}

pub open spec fn proposed(cfg: Config, w: World, b: Ballot, c: int) -> World {
    let l = (cfg.leader)(b);
    let log = (w.b)(b).prop.push(c);
    with_ballot(
        with_voter(w, l, VoterState { acc: log, ..(w.v)(l) }),
        b,
        BallotState { prop: log, ..(w.b)(b) },
    )
}

/// Rule 2. The leader's own vote, for as much of its log as is durable: the
/// log goes on growing while its journal flushes.
pub open spec fn leader_durable(cfg: Config, w: World, b: Ballot, n: nat, w2: World) -> bool {
    &&& (w.b)(b).live
    &&& (w.v)((cfg.leader)(b)).durable <= n <= (w.v)((cfg.leader)(b)).acc.len()
    &&& w2 == led(cfg, w, b, n)
}

pub open spec fn led(cfg: Config, w: World, b: Ballot, n: nat) -> World {
    let l = (cfg.leader)(b);
    let s = (w.v)(l);
    with_ballot(
        with_voter(w, l, VoterState { durable: n, ..s }),
        b,
        BallotState {
            ack: |u: Voter|
                if u == l {
                    s.acc.take(n as int)
                } else {
                    ((w.b)(b).ack)(u)
                },
            ..(w.b)(b)
        },
    )
}

/// What a voter that held `full` keeps of it past `acc`.
pub open spec fn tail_after(full: Log, acc: Log) -> Log {
    if starts(acc, full) {
        full.skip(acc.len() as int)
    } else {
        Seq::empty()
    }
}

/// Rules 3 and 4. A follower takes the leader's log through `j`.
pub open spec fn accept(cfg: Config, w: World, v: Voter, b: Ballot, j: nat, w2: World) -> bool {
    &&& v != (cfg.leader)(b)
    &&& (w.b)(b).sync is Some
    &&& follows(w, v, b)
    &&& ((w.b)(b).ack)(v).len() < j <= (w.b)(b).prop.len()
    &&& agree((w.v)(v).acc, (w.b)(b).prop.take(j as int))
    &&& w2 == accepted(w, v, b, j)
}

pub open spec fn accepted(w: World, v: Voter, b: Ballot, j: nat) -> World {
    let s = (w.v)(v);
    let f = (w.b)(b).prop.take(j as int);
    let acc = longer(s.acc, f);
    with_ballot(
        with_voter(
            w,
            v,
            VoterState { acc, durable: acc.len(), tail: tail_after(s.full(), acc), ..s },
        ),
        b,
        BallotState {
            ack: |u: Voter|
                if u == v {
                    f
                } else {
                    ((w.b)(b).ack)(u)
                },
            ..(w.b)(b)
        },
    )
}

/// Rule 5. A fast-set follower takes a command before the leader's frame, and none
/// after the configuration's end (rule 13).
pub open spec fn pre_accept(cfg: Config, w: World, v: Voter, b: Ballot, c: int, w2: World) -> bool {
    &&& v != (cfg.leader)(b)
    &&& (cfg.fast)(b).contains(v)
    &&& (w.b)(b).sync is Some
    &&& follows(w, v, b)
    &&& !cfg.has((w.v)(v).full(), c)
    &&& !cfg.ended((w.v)(v).full())
    &&& w2 == pre_accepted(w, v, b, c)
}

pub open spec fn pre_accepted(w: World, v: Voter, b: Ballot, c: int) -> World {
    let s = (w.v)(v);
    with_ballot(
        with_voter(w, v, VoterState { tail: s.tail.push(c), ..s }),
        b,
        BallotState {
            fast: |u: Voter|
                if u == v {
                    ((w.b)(b).fast)(u).insert(s.full().push(c))
                } else {
                    ((w.b)(b).fast)(u)
                },
            ..(w.b)(b)
        },
    )
}

/// Rule 6. A voter learns that a log is decided, from votes, from the leader's
/// frontier or from a peer's executions, whatever ballot either follows.
pub open spec fn learn(cfg: Config, w: World, v: Voter, g: Log, w2: World) -> bool {
    &&& (w.v)(v).com.len() < g.len()
    &&& known(cfg, w, g)
    &&& w2 == learned(cfg, w, v, g)
}

pub open spec fn learned(cfg: Config, w: World, v: Voter, g: Log) -> World {
    let s = (w.v)(v);
    if starts(g, s.acc) {
        with_voter(w, v, VoterState { com: g, ..s })
    } else {
        // What it held past a disagreement was never decided.
        stops_leading(
            cfg,
            with_voter(
                w,
                v,
                VoterState { acc: g, durable: g.len(), tail: tail_after(s.full(), g), com: g, ..s },
            ),
            v,
        )
    }
}

/// Rule 7. A voter promises a ballot, once all it wrote before is durable, and
/// reports what it holds.
pub open spec fn promise(cfg: Config, w: World, v: Voter, b: Ballot, w2: World) -> bool {
    &&& cfg.voters.contains(v)
    &&& (w.v)(v).prom < b
    &&& (w.v)(v).durable == (w.v)(v).acc.len()
    &&& w2 == promised(cfg, w, v, b)
}

pub open spec fn promised(cfg: Config, w: World, v: Voter, b: Ballot) -> World {
    let s = (w.v)(v);
    let next = stops_leading(cfg, with_voter(w, v, VoterState { prom: b, ..s }), v);
    let r = Report { label: s.label, acc: s.acc, tail: s.tail };
    with_ballot(
        next,
        b,
        BallotState {
            report: |u: Voter|
                if u == v {
                    Some(r)
                } else {
                    ((w.b)(b).report)(u)
                },
            ..(next.b)(b)
        },
    )
}

pub open spec fn said(w: World, b: Ballot, m: Voter) -> Report {
    ((w.b)(b).report)(m)->0
}

/// A reporter of the newest label that goes on from `f` with a tail, and is in
/// that ballot's fast set.
pub open spec fn goes_on(
    cfg: Config,
    w: World,
    b: Ballot,
    q: Set<Voter>,
    from: Ballot,
    f: Log,
    m: Voter,
) -> bool {
    &&& q.contains(m)
    &&& (cfg.fast)(from).contains(m)
    &&& said(w, b, m).label == from
    &&& starts(f, said(w, b, m).full())
    &&& f.len() < said(w, b, m).full().len()
}

/// Rule 8. What a candidate selects from a majority's reports: the longest
/// accepted log of the newest label, which `top` reported, or what a member of
/// that ballot's fast set holds beyond it.
pub open spec fn selects(
    cfg: Config,
    w: World,
    b: Ballot,
    q: Set<Voter>,
    top: Voter,
    log: Log,
) -> bool {
    let r = said(w, b, top);
    &&& cfg.majority(q)
    &&& forall|m: Voter| #[trigger] q.contains(m) ==> ((w.b)(b).report)(m) is Some
    &&& q.contains(top)
    &&& forall|m: Voter| #[trigger]
        q.contains(m) ==> said(w, b, m).label <= r.label && (said(w, b, m).label == r.label
            ==> said(w, b, m).acc.len() <= r.acc.len())
    &&& if exists|m: Voter| goes_on(cfg, w, b, q, r.label, r.acc, m) {
        exists|m: Voter| #[trigger]
            goes_on(cfg, w, b, q, r.label, r.acc, m) && log == said(w, b, m).full()
    } else {
        log == r.acc
    }
}

/// Rule 9. The candidate binds its Sync durably, installs it and leads.
pub open spec fn bind(
    cfg: Config,
    w: World,
    b: Ballot,
    q: Set<Voter>,
    top: Voter,
    log: Log,
    w2: World,
) -> bool {
    let l = (cfg.leader)(b);
    &&& (w.b)(b).sync is None
    &&& (w.v)(l).prom == b
    &&& (w.v)(l).label < b
    &&& selects(cfg, w, b, q, top, log)
    &&& starts((w.v)(l).com, log)
    &&& w2 == bound(cfg, w, b, log)
}

pub open spec fn bound(cfg: Config, w: World, b: Ballot, log: Log) -> World {
    let l = (cfg.leader)(b);
    with_ballot(
        with_voter(
            w,
            l,
            VoterState { label: b, acc: log, durable: log.len(), tail: Seq::empty(), ..(w.v)(l) },
        ),
        b,
        BallotState {
            sync: Some(log),
            prop: log,
            live: true,
            inst: |u: Voter| u == l || ((w.b)(b).inst)(u),
            ack: |u: Voter|
                if u == l {
                    log
                } else {
                    ((w.b)(b).ack)(u)
                },
            ..(w.b)(b)
        },
    )
}

/// Rule 10. A follower installs the Sync whole. What it knows decided stays.
pub open spec fn install(cfg: Config, w: World, v: Voter, b: Ballot, w2: World) -> bool {
    &&& v != (cfg.leader)(b)
    &&& (w.b)(b).sync is Some
    &&& (w.v)(v).label < b
    &&& (w.v)(v).prom == b
    &&& agree((w.v)(v).com, (w.b)(b).sync->0)
    &&& w2 == installed(w, v, b)
}

pub open spec fn installed(w: World, v: Voter, b: Ballot) -> World {
    let s = (w.v)(v);
    let log = (w.b)(b).sync->0;
    let acc = longer(log, s.com);
    with_ballot(
        with_voter(w, v, VoterState { label: b, acc, durable: acc.len(), tail: Seq::empty(), ..s }),
        b,
        BallotState {
            inst: |u: Voter| u == v || ((w.b)(b).inst)(u),
            ack: |u: Voter|
                if u == v {
                    log
                } else {
                    ((w.b)(b).ack)(u)
                },
            ..(w.b)(b)
        },
    )
}

/// Rule 11. A voter restarts: it loses what was not durable, and leads nothing.
/// It still knows decided the first `n` commands of what it did, since it has
/// their executions. Those may be ahead of its journal: a leader learns of a
/// majority without its own disk (rule 6). Its log then goes as far as they do.
pub open spec fn restart(cfg: Config, w: World, v: Voter, n: nat, w2: World) -> bool {
    &&& n <= (w.v)(v).com.len()
    &&& w2 == restarted(cfg, w, v, n)
}

pub open spec fn restarted(cfg: Config, w: World, v: Voter, n: nat) -> World {
    let s = (w.v)(v);
    let com = s.com.take(n as int);
    let acc = longer(s.acc.take(s.durable as int), com);
    let back = VoterState { acc, durable: acc.len(), com, ..s };
    stops_leading(cfg, with_voter(w, v, back), v)
}

pub open spec fn step(cfg: Config, w: World, w2: World) -> bool {
    ||| exists|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2)
    ||| exists|b: Ballot, n: nat| #[trigger] leader_durable(cfg, w, b, n, w2)
    ||| exists|v: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, v, b, j, w2)
    ||| exists|v: Voter, b: Ballot, c: int| #[trigger] pre_accept(cfg, w, v, b, c, w2)
    ||| exists|v: Voter, g: Log| #[trigger] learn(cfg, w, v, g, w2)
    ||| exists|v: Voter, b: Ballot| #[trigger] promise(cfg, w, v, b, w2)
    ||| exists|b: Ballot, q: Set<Voter>, top: Voter, log: Log| #[trigger]
        bind(cfg, w, b, q, top, log, w2)
    ||| exists|v: Voter, b: Ballot| #[trigger] install(cfg, w, v, b, w2)
    ||| exists|v: Voter, n: nat| #[trigger] restart(cfg, w, v, n, w2)
}

/// Every voter follows ballot 0, whose Sync is empty.
pub open spec fn init(cfg: Config) -> World {
    World {
        v: |v: Voter|
            VoterState {
                prom: 0,
                label: 0,
                acc: Seq::empty(),
                durable: 0,
                tail: Seq::empty(),
                com: Seq::empty(),
            },
        b: |b: Ballot|
            BallotState {
                sync: if b == 0 {
                    Some(Seq::empty())
                } else {
                    None
                },
                prop: Seq::empty(),
                live: b == 0,
                report: |v: Voter| None,
                inst: |v: Voter| b == 0,
                ack: |v: Voter| Seq::empty(),
                fast: |v: Voter| Set::empty(),
            },
    }
}

} // verus!
