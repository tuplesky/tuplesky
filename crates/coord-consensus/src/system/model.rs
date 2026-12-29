//! The voters, the ballots and the steps they take.
//!
//! `order` and `base` of a ballot are history: they record what happened for
//! the proof, and no step depends on them.
use super::check::*;
use vstd::prelude::*;

verus! {

pub type Voter = nat;

pub type Ballot = nat;

pub type Cmd = nat;

// ---- The state ----
/// What is decided of a command: its dependencies and the facts it was
/// admitted under.
pub ghost struct What {
    pub deps: Set<Cmd>,
    pub facts: int,
}

/// A command and what was decided or proposed of it.
pub ghost struct Item {
    pub cmd: Cmd,
    pub what: What,
}

/// The phase of a voter's record of a command.
pub ghost enum Ph {
    None,
    Pre,
    Accept,
    Commit,
}

impl Ph {
    /// At ACCEPT or COMMIT.
    pub open spec fn accepted(self) -> bool {
        self is Accept || self is Commit
    }
}

/// A voter's record of a command, `bal` the ballot it was accepted at.
pub ghost struct Rec {
    pub ph: Ph,
    pub what: What,
    pub bal: Ballot,
    /// It pre-accepted the command as a vote for a fast decision.
    pub voted: bool,
}

/// An entry of a Sync, at ACCEPT or COMMIT.
pub ghost struct Entry {
    pub what: What,
    pub commit: bool,
}

/// A voter's recovery report, with its answer to a promise.
pub ghost struct Report {
    pub ph: spec_fn(Cmd) -> Ph,
    pub what: spec_fn(Cmd) -> What,
    pub sync: Ballot,
    /// The record is a vote for a fast decision at `sync`.
    pub vote: spec_fn(Cmd) -> bool,
    /// What the voter had executed. A candidate is told how many.
    pub exec: Seq<Item>,
}

/// What a voter knows. All of it is durable but a commit it has not executed,
/// which a restart takes back (`loses`).
pub ghost struct VoterState {
    pub rec: spec_fn(Cmd) -> Rec,
    pub exec: Seq<Item>,
    /// The decided records in its journal, in order: of all that it
    /// executed, then of those that it took from a peer and has yet to
    /// execute.
    pub rows: Seq<Item>,
    pub prom: Ballot,
    pub sync: Ballot,
    /// Its own copy of the Sync it is synchronized to.
    pub copy: spec_fn(Cmd) -> Option<Entry>,
    /// The entries of it not installed yet.
    pub pending: spec_fn(Cmd) -> bool,
    /// The undecided records its report for a ballot named.
    pub cut: spec_fn(Ballot, Cmd) -> bool,
}

/// What there is of a ballot: the reports for it, its selection, its leader's
/// proposals, and who accepted them.
pub ghost struct BallotState {
    pub bound: bool,
    pub report: spec_fn(Voter) -> Option<Report>,
    /// The selection: its entries, what it proposes again, and which of
    /// those as nothing.
    pub entries: spec_fn(Cmd) -> Option<Entry>,
    pub again: spec_fn(Cmd) -> bool,
    pub nothing: spec_fn(Cmd) -> bool,
    /// The leader installed its Sync, and leads until it restarts.
    pub led: bool,
    pub deposed: bool,
    pub prop: spec_fn(Cmd) -> Option<What>,
    pub acc: spec_fn(Cmd) -> Set<Voter>,
    /// What each voter pre-accepted a command as: its vote for a fast
    /// decision.
    pub vote: spec_fn(Voter, Cmd) -> Option<What>,
    /// The digest of the vote's path, whatever it says.
    pub path: spec_fn(Voter, Cmd) -> int,
    /// What the leader's next proposal depends on.
    pub tail: Set<Cmd>,
    /// History: the order the leader gave. Its first `base` items are what
    /// the selection took over. Until the leader leads, the rest is an order
    /// that it can give what the selection left to it.
    pub order: Seq<Item>,
    pub base: nat,
}

impl BallotState {
    /// The selection carries the command or proposes it again.
    pub open spec fn named(self, c: Cmd) -> bool {
        (self.entries)(c) is Some || (self.again)(c)
    }
}

/// The voters and the ballots.
pub ghost struct World {
    pub v: spec_fn(Voter) -> VoterState,
    pub b: spec_fn(Ballot) -> BallotState,
}

/// The voters of the configuration, who leads each ballot, which voters can
/// decide a command fast there, and how many executions a voter remembers a
/// command for.
pub ghost struct Config {
    pub voters: Set<Voter>,
    pub leader: spec_fn(Ballot) -> Voter,
    pub fast: spec_fn(Ballot) -> Set<Voter>,
    pub window: nat,
}

impl Config {
    /// More than half of the voters.
    pub open spec fn majority(self, q: Set<Voter>) -> bool {
        q.subset_of(self.voters) && 2 * q.len() > self.voters.len()
    }

    /// The fast set of a ballot is a majority with its leader (C2), and a
    /// voter remembers what it executed last.
    pub open spec fn valid(self) -> bool {
        &&& self.window >= 1
        &&& forall|b: Ballot| #[trigger]
            self.majority((self.fast)(b)) && (self.fast)(b).contains((self.leader)(b))
    }
}

/// `f` with `x` at `k`.
pub open spec fn upd<K, V>(f: spec_fn(K) -> V, k: K, x: V) -> spec_fn(K) -> V {
    |j: K|
        if j == k {
            x
        } else {
            f(j)
        }
}

/// The command is among those executed.
pub open spec fn runs(exec: Seq<Item>, c: Cmd) -> bool {
    exists|i: int| 0 <= i < exec.len() && (#[trigger] exec[i]).cmd == c
}

/// The table may have forgotten the command: it executed `window` more
/// since.
pub open spec fn forgot(exec: Seq<Item>, window: nat, c: Cmd) -> bool {
    exists|i: int| 0 <= i && i + window < exec.len() && (#[trigger] exec[i]).cmd == c
}

/// The commands of an order.
pub open spec fn cmds(o: Seq<Item>) -> Seq<Cmd> {
    o.map_values(|i: Item| i.cmd)
}

impl VoterState {
    /// It decided the command, as far as it knows.
    pub open spec fn has(self, c: Cmd) -> bool {
        runs(self.exec, c) || (self.rec)(c).ph is Commit
    }

    /// At ACCEPT or above here, or executed: what a dependency must be.
    pub open spec fn settled(self, c: Cmd) -> bool {
        (self.rec)(c).ph.accepted() || runs(self.exec, c)
    }

    /// It has a record of the command, or executed it.
    pub open spec fn had(self, c: Cmd) -> bool {
        !((self.rec)(c).ph is None) || runs(self.exec, c)
    }

    /// ... or still to be installed from its Sync.
    pub open spec fn holds(self, c: Cmd) -> bool {
        (self.rec)(c).ph.accepted() || (self.pending)(c)
    }

    /// It holds the command, and no decision of it.
    pub open spec fn undecided(self, c: Cmd) -> bool {
        (self.rec)(c).ph is Pre || (self.rec)(c).ph is Accept
    }

    /// It committed the command.
    pub open spec fn commits(self, c: Cmd) -> bool {
        (self.rec)(c).ph is Commit
    }

    /// Its record is a vote for a fast decision at the ballot it follows.
    pub open spec fn votes(self, c: Cmd) -> bool {
        (self.rec)(c).ph is Pre && (self.rec)(c).bal == self.sync && (self.rec)(c).voted
    }

    /// What it reports of its state.
    pub open spec fn report(self, out: spec_fn(Cmd) -> bool) -> Report {
        Report {
            ph: |c: Cmd|
                if out(c) {
                    Ph::None
                } else if (self.pending)(c) {
                    if (self.copy)(c)->Some_0.commit || runs(self.exec, c) || (self.rec)(
                        c,
                    ).ph is Commit && (self.rec)(c).what == (self.copy)(c)->Some_0.what {
                        Ph::Commit
                    } else {
                        Ph::Accept
                    }
                } else {
                    (self.rec)(c).ph
                },
            what: |c: Cmd|
                if (self.pending)(c) && !out(c) {
                    (self.copy)(c)->Some_0.what
                } else {
                    (self.rec)(c).what
                },
            sync: self.sync,
            vote: |c: Cmd| !out(c) && !(self.pending)(c) && self.votes(c),
            exec: self.exec,
        }
    }
}

/// Every voter follows ballot 0, whose leader has proposed nothing.
pub open spec fn init(cfg: Config) -> World {
    World {
        v: |v: Voter|
            VoterState {
                rec: |c: Cmd|
                    Rec {
                        ph: Ph::None,
                        what: What { deps: Set::empty(), facts: 0 },
                        bal: 0,
                        voted: false,
                    },
                exec: Seq::empty(),
                rows: Seq::empty(),
                prom: 0,
                sync: 0,
                copy: |c: Cmd| None,
                pending: |c: Cmd| false,
                cut: |b: Ballot, c: Cmd| false,
            },
        b: |b: Ballot|
            BallotState {
                bound: b == 0,
                report: |v: Voter| None,
                entries: |c: Cmd| None,
                again: |c: Cmd| false,
                nothing: |c: Cmd| false,
                led: b == 0,
                deposed: false,
                prop: |c: Cmd| None,
                acc: |c: Cmd| Set::empty(),
                vote: |v: Voter, c: Cmd| None,
                path: |v: Voter, c: Cmd| 0,
                tail: Set::empty(),
                order: Seq::empty(),
                base: 0,
            },
    }
}

// ---- Decisions ----
impl World {
    /// The command is decided at `b`.
    pub open spec fn chosen(self, cfg: Config, b: Ballot, c: Cmd) -> bool {
        self.chosen_slow(cfg, b, c) || self.chosen_fast(cfg, b, c)
    }

    /// A majority accepted it.
    pub open spec fn chosen_slow(self, cfg: Config, b: Ballot, c: Cmd) -> bool {
        &&& (self.b(b).prop)(c) is Some
        &&& cfg.majority((self.b(b).acc)(c))
    }

    /// The leader accepted its proposal or wrote it down before it could
    /// (`pre_accept`), and the rest of the fast set had pre-accepted the command
    /// just so, all on one path. The code asks more: it is the leader's.
    pub open spec fn chosen_fast(self, cfg: Config, b: Ballot, c: Cmd) -> bool {
        let accepted = (self.b(b).acc)(c).contains((cfg.leader)(b));
        &&& self.b(b).bound && self.b(b).led
        &&& (self.b(b).prop)(c) is Some
        &&& accepted || (self.b(b).vote)((cfg.leader)(b), c) == (self.b(b).prop)(c)
        &&& forall|v: Voter| #[trigger]
            (cfg.fast)(b).contains(v) && v != (cfg.leader)(b) ==> (self.b(b).vote)(v, c) == (self.b(
                b,
            ).prop)(c)
        &&& self.one_path(cfg, b, c, accepted)
    }

    /// Those of the fast set of `b` that voted for the command did so on one
    /// path: the leader too, unless its acceptance stands for its vote.
    pub open spec fn one_path(self, cfg: Config, b: Ballot, c: Cmd, accepted: bool) -> bool {
        exists|p: int| #[trigger]
            self.all_on(cfg, b, c, p) && (accepted || (self.b(b).path)((cfg.leader)(b), c) == p)
    }

    /// ... on `p`.
    pub open spec fn all_on(self, cfg: Config, b: Ballot, c: Cmd, p: int) -> bool {
        forall|v: Voter| #[trigger]
            (cfg.fast)(b).contains(v) && v != (cfg.leader)(b) && (self.b(b).vote)(v, c) is Some
                ==> (self.b(b).path)(v, c) == p
    }

    /// Ballot `b`.
    pub open spec fn b(self, b: Ballot) -> BallotState {
        (self.b)(b)
    }

    /// Voter `v`.
    pub open spec fn v(self, v: Voter) -> VoterState {
        (self.v)(v)
    }

    /// With `s` as the state of voter `v`.
    pub open spec fn with_voter(self, v: Voter, s: VoterState) -> World {
        World { v: upd(self.v, v, s), ..self }
    }

    /// With `s` as the state of ballot `b`.
    pub open spec fn with_ballot(self, b: Ballot, s: BallotState) -> World {
        World { b: upd(self.b, b, s), ..self }
    }

    /// A ballot above `b` decided something.
    pub open spec fn over(self, cfg: Config, b: Ballot) -> bool {
        exists|h: Ballot, c: Cmd| b < h && #[trigger] self.chosen(cfg, h, c)
    }
}

// ---- The steps ----
/// One step of the system. Each has a predicate that says when it can be
/// taken, and a function that gives the world after it.
pub ghost enum Step {
    Propose { b: Ballot, c: Cmd, what: What },
    PreAccept { v: Voter, b: Ballot, c: Cmd, what: What, path: int, voted: bool },
    Accept { v: Voter, b: Ballot, c: Cmd },
    Learn { v: Voter, c: Cmd },
    Execute { v: Voter, c: Cmd },
    CatchUp { v: Voter, from: Voter },
    Restart { v: Voter },
    Promise { v: Voter, b: Ballot, out: spec_fn(Cmd) -> bool },
    Late { v: Voter, b: Ballot },
    Select { b: Ballot, q: Set<Voter>, source: Ballot, s: Selection },
    Install { v: Voter, b: Ballot, anchors: Set<Cmd>, again: Seq<Item> },
    InstallEntry { v: Voter, c: Cmd },
}

/// The leader of a ballot it is synchronized to proposes a command it does
/// not hold, after the last it ordered.
pub open spec fn propose(cfg: Config, t: World, u: World, b: Ballot, c: Cmd, what: What) -> bool {
    let s = t.b(b);
    let l = t.v((cfg.leader)(b));
    &&& s.bound && s.led && !s.deposed
    &&& l.sync == b && l.prom == b
    &&& (s.prop)(c) is None && (l.rec)(c).ph is None && !runs(l.exec, c) && !(l.pending)(c)
    &&& what.deps == s.tail
    &&& u == proposed(t, b, c, what)
}

/// The world once the leader of `b` proposed `c` as `what`.
pub open spec fn proposed(t: World, b: Ballot, c: Cmd, what: What) -> World {
    let s = t.b(b);
    t.with_ballot(
        b,
        BallotState {
            prop: upd(s.prop, c, Some(what)),
            tail: set![c],
            order: s.order.push(Item { cmd: c, what }),
            ..s
        },
    )
}

/// A command reaches a voter that does not lead, or leads no more since it
/// restarted or promised a higher ballot: it holds it, ordered after whatever
/// it had last. The leader may have proposed the command, or do so later, or
/// never.
///
/// Or the voter leads, and what it proposed is in its journal before it has
/// accepted all that the command depends on.
///
/// It may be the voter's vote for a fast decision (`may_vote_for`).
pub open spec fn pre_accept(
    cfg: Config,
    t: World,
    u: World,
    v: Voter,
    b: Ballot,
    c: Cmd,
    what: What,
    path: int,
    voted: bool,
) -> bool {
    let s = t.v(v);
    &&& cfg.voters.contains(v)
    &&& v == (cfg.leader)(b) ==> t.b(b).deposed || b < s.prom || (t.b(b).prop)(c) == Some(what)
    &&& s.sync == b
    &&& (s.rec)(c).ph is None
    &&& voted ==> may_vote_for(s, b, what)
    &&& u == pre_accepted(t, v, b, c, what, path, voted)
}

/// A voter votes only in the ballot that it promised last, once it installed
/// all of its Sync (task-d150), and for a command that depends on nothing but
/// what it has a record of or executed.
///
/// It says nothing of the vote's path. That the voter has all that the path
/// names, each as its leader ordered it, is not so of every vote on a leader's
/// path (design Section 4.1).
pub open spec fn may_vote_for(s: VoterState, b: Ballot, what: What) -> bool {
    &&& s.prom == b
    &&& forall|e: Cmd| !#[trigger] (s.pending)(e)
    &&& forall|d: Cmd| #[trigger] what.deps.contains(d) ==> s.had(d)
}

/// The world once `v` pre-accepted `c` at `b` as `what`, on `path`.
pub open spec fn pre_accepted(
    t: World,
    v: Voter,
    b: Ballot,
    c: Cmd,
    what: What,
    path: int,
    voted: bool,
) -> World {
    let s = t.v(v);
    let u = t.with_voter(
        v,
        VoterState { rec: upd(s.rec, c, Rec { ph: Ph::Pre, what, bal: b, voted }), ..s },
    );
    if voted {
        u.with_ballot(b, voted_by(t.b(b), v, c, what, path))
    } else {
        u
    }
}

/// The ballot once `v` voted for `c` there.
pub open spec fn voted_by(s: BallotState, v: Voter, c: Cmd, what: What, path: int) -> BallotState {
    BallotState {
        vote: |w: Voter, d: Cmd|
            if w == v && d == c {
                Some(what)
            } else {
                (s.vote)(w, d)
            },
        path: |w: Voter, d: Cmd|
            if w == v && d == c {
                path
            } else {
                (s.path)(w, d)
            },
        ..s
    }
}

/// A voter accepts a proposal of the ballot it follows, once it holds all
/// that the proposal depends on.
pub open spec fn accept(cfg: Config, t: World, u: World, v: Voter, b: Ballot, c: Cmd) -> bool {
    let s = t.v(v);
    let what = (t.b(b).prop)(c)->Some_0;
    &&& cfg.voters.contains(v)
    &&& (t.b(b).prop)(c) is Some && (t.b(b).entries)(c) is None
    &&& s.sync == b && s.prom == b
    &&& !(s.rec)(c).ph.accepted() && !runs(s.exec, c)
    &&& forall|d: Cmd| #[trigger] what.deps.contains(d) ==> s.settled(d)
    &&& u == accepted(t, v, b, c)
}

/// The world once `v` accepted what `b` proposes of `c`.
pub open spec fn accepted(t: World, v: Voter, b: Ballot, c: Cmd) -> World {
    let s = t.v(v);
    let what = (t.b(b).prop)(c)->Some_0;
    t.with_voter(
        v,
        VoterState { rec: upd(s.rec, c, Rec { ph: Ph::Accept, what, bal: b, voted: false }), ..s },
    ).with_ballot(b, accepted_by(t.b(b), v, c))
}

/// The ballot once `v` accepted `c` there.
pub open spec fn accepted_by(s: BallotState, v: Voter, c: Cmd) -> BallotState {
    BallotState { acc: upd(s.acc, c, (s.acc)(c).insert(v)), ..s }
}

/// A voter that accepted the command learns that it is decided, once it
/// committed all that the command depends on.
pub open spec fn learn(cfg: Config, t: World, u: World, v: Voter, c: Cmd) -> bool {
    let s = t.v(v);
    let b = s.sync;
    &&& t.chosen(cfg, b, c)
    &&& (s.rec)(c).ph is Accept && (s.rec)(c).bal == b
    &&& !(s.pending)(c) && !runs(s.exec, c)
    &&& forall|d: Cmd| #[trigger] (t.b(b).prop)(c)->Some_0.deps.contains(d) ==> s.commits(d)
    &&& u == learned(t, v, c)
}

/// The world once `v` learned `c`.
pub open spec fn learned(t: World, v: Voter, c: Cmd) -> World {
    let s = t.v(v);
    let b = s.sync;
    t.with_voter(
        v,
        VoterState {
            rec: upd(
                s.rec,
                c,
                Rec { ph: Ph::Commit, what: (t.b(b).prop)(c)->Some_0, bal: b, voted: false },
            ),
            ..s
        },
    )
}

/// A voter executes a command it knows is decided, after all that it depends
/// on.
pub open spec fn execute(t: World, u: World, v: Voter, c: Cmd) -> bool {
    let s = t.v(v);
    let what = (s.rec)(c).what;
    &&& (s.rec)(c).ph is Commit && !runs(s.exec, c)
    &&& forall|d: Cmd| #[trigger] what.deps.contains(d) ==> runs(s.exec, d)
    &&& u == executed(t, v, c)
}

/// The world once `v` executed `c`.
pub open spec fn executed(t: World, v: Voter, c: Cmd) -> World {
    let s = t.v(v);
    let x = Item { cmd: c, what: (s.rec)(c).what };
    t.with_voter(
        v,
        VoterState {
            exec: s.exec.push(x),
            rows: if s.rows.len() > s.exec.len() {
                s.rows
            } else {
                s.rows.push(x)
            },
            ..s
        },
    )
}

/// `v` takes the next decided record of a peer's executed order, which starts
/// with those that `v` has.
pub open spec fn catch_up(t: World, u: World, v: Voter, from: Voter) -> bool {
    let rows = t.v(v).rows;
    let other = t.v(from).exec;
    &&& rows.is_prefix_of(other)
    &&& rows.len() < other.len()
    &&& u == caught_up(t, v, other[rows.len() as int])
}

/// The world once `v` took `x`.
pub open spec fn caught_up(t: World, v: Voter, x: Item) -> World {
    let s = t.v(v);
    t.with_voter(
        v,
        VoterState {
            rec: upd(s.rec, x.cmd, Rec { ph: Ph::Commit, what: x.what, bal: s.sync, voted: false }),
            rows: s.rows.push(x),
            pending: upd(s.pending, x.cmd, false),
            ..s
        },
    )
}

/// A commit held only in memory: the restart goes back to the acceptance, and
/// installs its Sync's entry again, if there is one.
pub open spec fn loses(s: VoterState, c: Cmd) -> bool {
    (s.rec)(c).ph is Commit && !runs(s.rows, c)
}

/// What a voter comes back with.
pub open spec fn restarted(s: VoterState) -> VoterState {
    let rec = |c: Cmd|
        if loses(s, c) {
            Rec { ph: Ph::Accept, ..(s.rec)(c) }
        } else {
            (s.rec)(c)
        };
    VoterState {
        rec,
        pending: |c: Cmd|
            (s.pending)(c) || loses(s, c) && (s.copy)(c) is Some && !(!(s.copy)(c)->Some_0.commit
                && (s.rec)(c).what == (s.copy)(c)->Some_0.what && (s.rec)(c).bal == s.sync),
        cut: |b: Ballot, c: Cmd|
            if b == s.prom && s.prom != s.sync {
                rec(c).ph is Pre || rec(c).ph is Accept
            } else {
                (s.cut)(b, c)
            },
        ..s
    }
}

/// A voter comes back following: it leads none of its ballots any more, and
/// takes up no campaign.
pub open spec fn restart(cfg: Config, t: World, u: World, v: Voter) -> bool {
    u == back(cfg, t, v)
}

/// The world once `v` is back.
pub open spec fn back(cfg: Config, t: World, v: Voter) -> World {
    World {
        v: upd(t.v, v, restarted(t.v(v))),
        b: |b: Ballot|
            if (cfg.leader)(b) != v {
                t.b(b)
            } else if t.b(b).bound {
                BallotState { deposed: true, ..t.b(b) }
            } else {
                BallotState { report: upd(t.b(b).report, v, None), ..t.b(b) }
            },
    }
}

/// The voter once it promised `b`, and what its report left undecided.
pub open spec fn promised(s: VoterState, b: Ballot) -> VoterState {
    VoterState {
        prom: b,
        cut: |h: Ballot, c: Cmd|
            if h == b {
                s.undecided(c)
            } else {
                (s.cut)(h, c)
            },
        ..s
    }
}

/// A voter promises a ballot whose candidate has not selected yet, and
/// reports what it holds, but for some that it executed long ago (`out`).
pub open spec fn promise(
    cfg: Config,
    t: World,
    u: World,
    v: Voter,
    b: Ballot,
    out: spec_fn(Cmd) -> bool,
) -> bool {
    let s = t.v(v);
    &&& cfg.voters.contains(v)
    &&& !t.b(b).bound
    &&& s.prom < b
    &&& forall|c: Cmd| #[trigger] out(c) ==> forgot(s.exec, cfg.window, c)
    &&& u == reported(t, v, b, out)
}

/// The world once `v` promised `b` with a report.
pub open spec fn reported(t: World, v: Voter, b: Ballot, out: spec_fn(Cmd) -> bool) -> World {
    let s = t.v(v);
    t.with_voter(v, promised(s, b)).with_ballot(
        b,
        BallotState { report: upd(t.b(b).report, v, Some(s.report(out))), ..t.b(b) },
    )
}

/// A voter promises a ballot after its selection was bound, so no selection
/// reads its report.
pub open spec fn late(cfg: Config, t: World, u: World, v: Voter, b: Ballot) -> bool {
    let s = t.v(v);
    &&& t.b(b).bound
    &&& v != (cfg.leader)(b)
    &&& s.prom < b
    &&& u == t.with_voter(v, promised(s, b))
}

// ---- The selection ----
/// What a candidate selects from: the reports of `q`, the highest ballot that
/// one of them is synchronized to, and its own state.
pub ghost struct Reading {
    pub reports: spec_fn(Voter) -> Option<Report>,
    pub q: Set<Voter>,
    pub source: Ballot,
    pub who: VoterState,
}

impl Reading {
    /// `r` can have voted at the source, by its report.
    pub open spec fn voter(self, cfg: Config, r: Voter) -> bool {
        &&& self.q.contains(r)
        &&& (cfg.fast)(self.source).contains(r)
        &&& self.of(r).sync == self.source
    }

    /// Every such report has this one vote for the command.
    pub open spec fn voted(self, cfg: Config, c: Cmd, what: What) -> bool {
        &&& exists|r: Voter| #[trigger] self.voter(cfg, r)
        &&& forall|r: Voter| #[trigger]
            self.voter(cfg, r) ==> (self.of(r).vote)(c) && (self.of(r).what)(c) == what
    }

    /// No voter reports more than `window` executions past the candidate's
    /// (task-d10).
    pub open spec fn in_window(self, cfg: Config) -> bool {
        forall|r: Voter| #[trigger]
            self.q.contains(r) ==> self.of(r).exec.len() <= self.who.exec.len() + cfg.window
    }

    /// The report of `r`.
    pub open spec fn of(self, r: Voter) -> Report {
        (self.reports)(r)->Some_0
    }

    /// `r` reports the command as decided.
    pub open spec fn commit_copy(self, r: Voter, c: Cmd) -> bool {
        self.q.contains(r) && (self.of(r).ph)(c) is Commit
    }

    /// `r` reports the command as accepted at the source.
    pub open spec fn accept_copy(self, r: Voter, c: Cmd) -> bool {
        self.q.contains(r) && (self.of(r).ph)(c) is Accept && self.of(r).sync == self.source
    }

    /// Some report has the command as decided.
    pub open spec fn committed(self, c: Cmd) -> bool {
        exists|r: Voter| #[trigger] self.commit_copy(r, c)
    }

    /// Some report has the command as accepted at the source.
    pub open spec fn accepted(self, c: Cmd) -> bool {
        exists|r: Voter| #[trigger] self.accept_copy(r, c)
    }

    /// Some report has the command at any phase.
    pub open spec fn held(self, c: Cmd) -> bool {
        exists|r: Voter| #[trigger] self.q.contains(r) && !((self.of(r).ph)(c) is None)
    }

    /// The candidate's own decision of a command it held or some reporter
    /// does.
    pub open spec fn carried(self, c: Cmd) -> bool {
        self.who.has(c) && self.held(c)
    }

    /// What the candidate decided `c` as.
    pub open spec fn own(self, c: Cmd, what: What) -> bool {
        if runs(self.who.exec, c) {
            self.who.exec.contains(Item { cmd: c, what })
        } else {
            (self.who.rec)(c).what == what
        }
    }

    /// The candidate executed the command just as the entry has it: it may
    /// commit what the reports have as accepted.
    pub open spec fn ran(self, c: Cmd, e: Entry) -> bool {
        runs(self.who.exec, c) && self.own(c, e.what)
    }

    /// What a report decided, the candidate did, or was accepted at the
    /// source.
    pub open spec fn carries(self, c: Cmd) -> bool {
        self.committed(c) || self.carried(c) || self.accepted(c)
    }

    /// What the selection has of `c`: what a report decided, else what was
    /// accepted at the source (`ran`), else what the candidate decided, else maybe what
    /// can have been decided fast at the source.
    pub open spec fn entry(self, cfg: Config, c: Cmd, e: Option<Entry>) -> bool {
        match e {
            Some(e) => if self.committed(c) {
                e.commit && exists|r: Voter| #[trigger]
                    self.commit_copy(r, c) && (self.of(r).what)(c) == e.what
            } else if self.accepted(c) {
                (e.commit ==> self.ran(c, e)) && exists|r: Voter| #[trigger]
                    self.accept_copy(r, c) && (self.of(r).what)(c) == e.what
            } else if self.carried(c) {
                e.commit && self.own(c, e.what)
            } else {
                !e.commit && !self.who.has(c) && self.voted(cfg, c, e.what)
            },
            None => !self.carries(c),
        }
    }

    /// Every report of `q` is there, and the source is the highest ballot of
    /// theirs.
    pub open spec fn is_source(self) -> bool {
        &&& forall|r: Voter| #[trigger]
            self.q.contains(r) ==> (self.reports)(r) is Some && self.of(r).sync <= self.source
        &&& exists|r: Voter| #[trigger] self.q.contains(r) && self.of(r).sync == self.source
    }
}

/// What a candidate selects.
pub ghost struct Selection {
    pub entries: spec_fn(Cmd) -> Option<Entry>,
    /// What it proposes again, and which of those as nothing.
    pub again: spec_fn(Cmd) -> bool,
    pub nothing: spec_fn(Cmd) -> bool,
}

/// `d` binds as a dependency of an entry: the selection carries it, the
/// candidate decided it, or, for an entry at ACCEPT, it is proposed again.
pub open spec fn links(s: Selection, who: VoterState, e: Entry, d: Cmd) -> bool {
    (s.entries)(d) is Some || who.has(d) || !e.commit && (s.again)(d)
}

/// Each entry is one that the reports give.
pub open spec fn takes(cfg: Config, r: Reading, s: Selection) -> bool {
    forall|c: Cmd| r.entry(cfg, c, #[trigger] (s.entries)(c))
}

/// `s` is a selection of the reports: its entries, what it proposes again and
/// what as nothing, and no entry that depends on a command it does not bind.
pub open spec fn selects(cfg: Config, r: Reading, s: Selection) -> bool {
    &&& takes(cfg, r, s)
    &&& forall|c: Cmd| #[trigger] (s.nothing)(c) ==> (s.again)(c)
    &&& forall|c: Cmd| #[trigger] (s.again)(c) ==> (s.entries)(c) is None && !r.who.has(c)
    &&& forall|c: Cmd, d: Cmd|
        (#[trigger] (s.entries)(c)) is Some && #[trigger] (s.entries)(c)->Some_0.what.deps.contains(
            d,
        ) ==> links(s, r.who, (s.entries)(c)->Some_0, d)
}

// ---- What the order check gives ----
/// `d` is before the item at `k`.
pub open spec fn linked(o: Seq<Item>, k: int) -> bool {
    o[k].what.deps.contains(o[k - 1].cmd)
}

/// The item at `k` depends on nothing but what is before it.
pub open spec fn closed(o: Seq<Item>, k: int) -> bool {
    forall|d: Cmd| #[trigger] o[k].what.deps.contains(d) ==> runs(o.take(k), d)
}

/// No command is in it twice.
pub open spec fn distinct(s: Seq<Item>) -> bool {
    forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]).cmd != (#[trigger] s[j]).cmd
}

/// How far `o` goes before the first command that is proposed again.
pub open spec fn settled_len(o: Seq<Item>, again: spec_fn(Cmd) -> bool) -> nat
    decreases o.len(),
{
    if o.len() == 0 {
        0
    } else {
        let n = settled_len(o.drop_last(), again);
        if n + 1 == o.len() && !again(o.last().cmd) {
            o.len()
        } else {
            n
        }
    }
}

/// One order, each command after the one before and after all that it depends
/// on, of all that the selection carries, starting with what the candidate
/// decided. A command between them is one that is proposed again.
pub open spec fn in_line(s: Selection, who: VoterState, o: Seq<Item>) -> bool {
    &&& distinct(o)
    &&& forall|k: int| 1 <= k < o.len() ==> #[trigger] linked(o, k)
    &&& forall|k: int| 0 <= k < o.len() ==> #[trigger] closed(o, k)
    &&& who.rows.is_prefix_of(o)
    &&& forall|c: Cmd|
        (#[trigger] (s.entries)(c)) is Some ==> o.contains(
            Item { cmd: c, what: (s.entries)(c)->Some_0.what },
        )
    &&& forall|k: int|
        who.rows.len() <= k < o.len() ==> (s.entries)((#[trigger] o[k]).cmd) is Some || (s.again)(
            o[k].cmd,
        )
}

/// An order that the leader of `b` can still give: it goes on from what `b`
/// has, one command after the other, each after all that it depends on, with
/// all the entries as they are.
pub open spec fn goes_on_as(s: BallotState, o: Seq<Item>) -> bool {
    &&& distinct(o)
    &&& forall|k: int| 1 <= k < o.len() ==> #[trigger] linked(o, k)
    &&& forall|k: int| 0 <= k < o.len() ==> #[trigger] closed(o, k)
    &&& if s.led {
        s.order.is_prefix_of(o)
    } else {
        s.order.take(s.base as int).is_prefix_of(o)
    }
    &&& forall|k: int|
        0 <= k < o.len() && (s.entries)((#[trigger] o[k]).cmd) is Some ==> o[k].what == (s.entries)(
            o[k].cmd,
        )->Some_0.what
    &&& forall|c: Cmd| (#[trigger] (s.entries)(c)) is Some ==> runs(o, c)
}

impl World {
    /// The leader of `b` proposed this, or still can.
    pub open spec fn possible(self, b: Ballot, i: Item) -> bool {
        let s = self.b(b);
        ||| !s.bound
        ||| (s.entries)(i.cmd) is Some && (s.entries)(i.cmd)->Some_0.what == i.what
        ||| exists|o: Seq<Item>| #[trigger] goes_on_as(s, o) && o.contains(i)
    }

    /// The voter accepted the command at `b`, or can: it promised no higher
    /// ballot, or has yet to install the entry of the Sync it is
    /// synchronized to, which its later reports show already.
    pub open spec fn may(self, b: Ballot, c: Cmd, v: Voter) -> bool {
        ||| (self.b(b).acc)(c).contains(v)
        ||| self.v(v).prom <= b
        ||| self.v(v).sync == b && self.to_install(b, c)
    }

    /// The Sync of `b` has the command at ACCEPT.
    pub open spec fn to_install(self, b: Ballot, c: Cmd) -> bool {
        (self.b(b).entries)(c) is Some && !(self.b(b).entries)(c)->Some_0.commit
    }

    /// The voter voted for this at `b`, or can.
    pub open spec fn may_vote(self, b: Ballot, i: Item, v: Voter) -> bool {
        ||| (self.b(b).vote)(v, i.cmd) == Some(i.what)
        ||| (self.b(b).vote)(v, i.cmd) is None && self.v(v).prom <= b
    }

    /// All of the fast set of `b` voted for this, or can.
    pub open spec fn open_fast(self, cfg: Config, b: Ballot, i: Item) -> bool {
        &&& self.may(b, i.cmd, (cfg.leader)(b)) || (self.b(b).vote)((cfg.leader)(b), i.cmd) == Some(
            i.what,
        )
        &&& forall|v: Voter| #[trigger]
            (cfg.fast)(b).contains(v) && v != (cfg.leader)(b) ==> self.may_vote(b, i, v)
    }

    /// ... all on one path.
    pub open spec fn could_fast(self, cfg: Config, b: Ballot, i: Item) -> bool {
        self.open_fast(cfg, b, i) && self.one_path(
            cfg,
            b,
            i.cmd,
            self.may(b, i.cmd, (cfg.leader)(b)),
        )
    }
}

/// The order that a selection leaves: history only, as no step reads it.
pub open spec fn taken(who: VoterState, s: Selection) -> Seq<Item> {
    if exists|o: Seq<Item>| in_line(s, who, o) {
        choose|o: Seq<Item>| in_line(s, who, o)
    } else {
        Seq::empty()
    }
}

/// What the order check gives: the selection has whatever the check never drops
/// ([`Board::left`]), and there is one order of all that it has. That says
/// nothing of a ballot that something was decided above.
pub open spec fn checked(cfg: Config, t: World, b: Ballot, r: Reading, s: Selection) -> bool {
    t.over(cfg, b) || {
        &&& exists|excused: spec_fn(Cmd) -> bool| #[trigger] board(cfg, t, r, s, excused).left()
        &&& exists|o: Seq<Item>| in_line(s, r.who, o)
    }
}

/// The candidate of `b` binds a selection of a majority's reports, its own
/// among them.
pub open spec fn select(
    cfg: Config,
    t: World,
    u: World,
    b: Ballot,
    q: Set<Voter>,
    source: Ballot,
    s: Selection,
) -> bool {
    let l = (cfg.leader)(b);
    let r = Reading { reports: t.b(b).report, q, source, who: t.v(l) };
    &&& !t.b(b).bound
    &&& t.v(l).prom == b
    &&& q.contains(l)
    &&& cfg.majority(q)
    &&& r.is_source()
    &&& r.in_window(cfg)
    &&& selects(cfg, r, s)
    &&& checked(cfg, t, b, r, s)
    &&& u == selected(cfg, t, b, q, source, s)
}

/// The world once `b` is bound to the selection `s`.
pub open spec fn selected(
    cfg: Config,
    t: World,
    b: Ballot,
    q: Set<Voter>,
    source: Ballot,
    s: Selection,
) -> World {
    t.with_ballot(b, bound_to(t.b(b), s, taken(t.v((cfg.leader)(b)), s)))
}

/// The ballot `t` once the selection `s` is bound to it.
pub open spec fn bound_to(t: BallotState, s: Selection, order: Seq<Item>) -> BallotState {
    BallotState {
        bound: true,
        entries: s.entries,
        again: s.again,
        nothing: s.nothing,
        prop: |c: Cmd|
            match (s.entries)(c) {
                Some(e) => Some(e.what),
                None => None,
            },
        order,
        base: settled_len(order, s.again),
        ..t
    }
}

// ---- Installing a Sync ----
impl BallotState {
    /// What its Sync says.
    pub open spec fn selection(self) -> Selection {
        Selection { entries: self.entries, again: self.again, nothing: self.nothing }
    }
}

/// `v` holds a commit that the Sync leaves out.
pub open spec fn merges(s: VoterState, b: Selection, c: Cmd) -> bool {
    &&& (b.entries)(c) is None
    &&& !runs(s.exec, c)
    &&& (s.pending)(c) && (s.copy)(c)->Some_0.commit || (s.rec)(c).ph is Commit
}

/// The voter's copy of a Sync: its entries, and the commits of the voter's
/// own that it leaves out.
pub open spec fn copied(s: VoterState, b: Selection) -> spec_fn(Cmd) -> Option<Entry> {
    |c: Cmd|
        if (b.entries)(c) is Some {
            (b.entries)(c)
        } else if merges(s, b, c) {
            Some(
                Entry {
                    commit: true,
                    what: if (s.pending)(c) && (s.copy)(c)->Some_0.commit {
                        (s.copy)(c)->Some_0.what
                    } else {
                        (s.rec)(c).what
                    },
                },
            )
        } else {
            None
        }
}

/// The Sync says something of the command.
pub open spec fn names(copy: spec_fn(Cmd) -> Option<Entry>, b: Selection, c: Cmd) -> bool {
    ||| copy(c) is Some
    ||| (b.again)(c)
    ||| exists|e: Cmd| (#[trigger] copy(e)) is Some && copy(e)->Some_0.what.deps.contains(c)
}

/// The voter once it synchronized to `h`: it lets go of what its report named
/// undecided and the Sync says nothing of, and takes back what it accepted
/// otherwise.
pub open spec fn installed(s: VoterState, h: Ballot, b: Selection) -> VoterState {
    let copy = copied(s, b);
    let rec = |c: Cmd|
        if (s.cut)(h, c) && s.undecided(c) && !names(copy, b, c) {
            Rec { ph: Ph::None, ..(s.rec)(c) }
        } else if (s.rec)(c).ph is Accept && (copy(c) is None || copy(c)->Some_0.what != (s.rec)(
            c,
        ).what) {
            Rec { ph: Ph::Pre, ..(s.rec)(c) }
        } else {
            (s.rec)(c)
        };
    VoterState {
        rec,
        copy,
        pending: |c: Cmd| copy(c) is Some && !runs(s.exec, c) && !(rec(c).ph is Commit),
        prom: h,
        sync: h,
        ..s
    }
}

/// The new leader has the command as decided, or as an entry that waits on
/// nothing it proposes again (`again`).
pub open spec fn known(s: VoterState, b: Selection, again: Seq<Item>, c: Cmd) -> bool {
    s.commits(c) || (b.entries)(c) is Some && !runs(again, c)
}

/// `d` is among the dependencies it knows `c` by.
pub open spec fn known_deps(s: VoterState, b: Selection, c: Cmd, d: Cmd) -> bool {
    if s.commits(c) {
        (s.rec)(c).what.deps.contains(d)
    } else {
        (b.entries)(c)->Some_0.what.deps.contains(d)
    }
}

/// The command is one of `anchors`, or before one, `n` steps down.
pub open spec fn behind(
    s: VoterState,
    b: Selection,
    again: Seq<Item>,
    anchors: Set<Cmd>,
    c: Cmd,
    n: nat,
) -> bool
    decreases n,
{
    if n == 0 {
        anchors.contains(c)
    } else {
        exists|e: Cmd| #[trigger]
            known(s, b, again, e) && known_deps(s, b, e, c) && behind(
                s,
                b,
                again,
                anchors,
                e,
                (n - 1) as nat,
            )
    }
}

/// What a new leader's order starts from: commands it knows, with all the
/// others behind them.
pub open spec fn anchored(
    s: VoterState,
    b: Selection,
    again: Seq<Item>,
    anchors: Set<Cmd>,
) -> bool {
    &&& forall|c: Cmd| #[trigger] anchors.contains(c) ==> known(s, b, again, c)
    &&& forall|c: Cmd| #[trigger]
        known(s, b, again, c) ==> exists|n: nat| behind(s, b, again, anchors, c, n)
}

/// What the leader is to propose again: what the selection says, unless the
/// leader learned it decided, and what reached it after it cut its report.
pub open spec fn left_to(s: VoterState, h: Ballot, b: Selection, c: Cmd) -> bool {
    &&& (b.entries)(c) is None && !s.commits(c)
    &&& (b.again)(c) || (s.rec)(c).ph is Pre && !(s.cut)(h, c)
}

/// The re-proposals, each after the one before, and after nothing that the
/// leader doesn't know or propose before it: those left to the leader, and the
/// entries that wait on one, as they were selected.
pub open spec fn chained(
    s: VoterState,
    h: Ballot,
    b: Selection,
    anchors: Set<Cmd>,
    again: Seq<Item>,
) -> bool {
    &&& distinct(again)
    &&& forall|c: Cmd| #[trigger] (b.again)(c) && !s.commits(c) ==> runs(again, c)
    &&& forall|i: int|
        0 <= i < again.len() ==> left_to(s, h, b, (#[trigger] again[i]).cmd) || (b.entries)(
            again[i].cmd,
        ) is Some && (b.entries)(again[i].cmd)->Some_0.what == again[i].what
    &&& again.len() > 0 ==> (b.entries)(again[0].cmd) is None && again[0].what.deps == anchors
    &&& forall|i: int| 1 <= i < again.len() ==> #[trigger] linked(again, i)
    &&& forall|i: int| 1 <= i < again.len() ==> #[trigger] after_known(s, b, again, i)
    &&& forall|c: Cmd, d: Cmd| #[trigger] waits(s, b, again, c, d) ==> runs(again, c)
}

/// The re-proposal at `i` depends on nothing but what the leader knows, or
/// proposes before it.
pub open spec fn after_known(s: VoterState, b: Selection, again: Seq<Item>, i: int) -> bool {
    forall|d: Cmd| #[trigger]
        again[i].what.deps.contains(d) ==> runs(again.take(i), d) || known(s, b, again, d)
}

/// `c` is an entry that the leader has not committed, and it depends on `d`,
/// which is proposed again.
pub open spec fn waits(s: VoterState, b: Selection, again: Seq<Item>, c: Cmd, d: Cmd) -> bool {
    (b.entries)(c) is Some && !s.commits(c) && (b.entries)(c)->Some_0.what.deps.contains(d) && runs(
        again,
        d,
    )
}

/// What a ballot proposes once `again` is among it.
pub open spec fn proposing(prop: spec_fn(Cmd) -> Option<What>, again: Seq<Item>) -> spec_fn(
    Cmd,
) -> Option<What> {
    |c: Cmd|
        if runs(again, c) {
            Some(again[choose|i: int| 0 <= i < again.len() && again[i].cmd == c].what)
        } else {
            prop(c)
        }
}

/// The new leader knows the command as this.
pub open spec fn knows(s: VoterState, b: Selection, again: Seq<Item>, i: Item) -> bool {
    &&& known(s, b, again, i.cmd)
    &&& i.what == if s.commits(i.cmd) {
        (s.rec)(i.cmd).what
    } else {
        (b.entries)(i.cmd)->Some_0.what
    }
}

/// `o` is what the leader's re-proposals go after: `base`, which its selection
/// took over, and beyond it what it learned decided since, and the entries after
/// that.
pub open spec fn goes_first(
    s: VoterState,
    b: Selection,
    base: Seq<Item>,
    again: Seq<Item>,
    anchors: Set<Cmd>,
    o: Seq<Item>,
) -> bool {
    &&& distinct(o)
    &&& forall|k: int| 1 <= k < o.len() ==> #[trigger] linked(o, k)
    &&& forall|k: int| 0 <= k < o.len() ==> #[trigger] closed(o, k)
    &&& base.is_prefix_of(o)
    &&& forall|k: int| base.len() <= k < o.len() ==> knows(s, b, again, #[trigger] o[k])
    &&& forall|c: Cmd| #[trigger] known(s, b, again, c) ==> runs(o, c)
    &&& o.len() > 0 ==> anchors.contains(o.last().cmd)
}

/// ... History only, as no step reads it.
pub open spec fn first_part(
    s: VoterState,
    b: Selection,
    base: Seq<Item>,
    again: Seq<Item>,
    anchors: Set<Cmd>,
) -> Seq<Item> {
    if exists|o: Seq<Item>| goes_first(s, b, base, again, anchors, o) {
        choose|o: Seq<Item>| goes_first(s, b, base, again, anchors, o)
    } else {
        base
    }
}

/// The ballot once its leader `s` installed its Sync and proposed again what
/// the selection left to it.
pub open spec fn leading(
    s: VoterState,
    b: BallotState,
    anchors: Set<Cmd>,
    again: Seq<Item>,
) -> BallotState {
    BallotState {
        led: true,
        prop: proposing(b.prop, again),
        order: first_part(s, b.selection(), b.order.take(b.base as int), again, anchors) + again,
        tail: if again.len() > 0 {
            set![again.last().cmd]
        } else {
            anchors
        },
        ..b
    }
}

/// A voter that promised `b` synchronizes to it, and its leader starts to
/// lead.
pub open spec fn install(
    cfg: Config,
    t: World,
    u: World,
    v: Voter,
    b: Ballot,
    anchors: Set<Cmd>,
    again: Seq<Item>,
) -> bool {
    let s = t.v(v);
    let to = t.b(b);
    &&& to.bound && s.prom == b && s.sync < b
    &&& v != (cfg.leader)(b) ==> caught_up_to(s, to)
    &&& v == (cfg.leader)(b) && !to.deposed ==> {
        &&& anchored(s, to.selection(), again, anchors)
        &&& chained(s, b, to.selection(), anchors, again)
    }
    &&& u == synchronized(cfg, t, v, b, anchors, again)
}

/// The voter executed what the Sync leaves out and an entry depends on
/// (task-d147).
pub open spec fn caught_up_to(s: VoterState, to: BallotState) -> bool {
    forall|c: Cmd, d: Cmd|
        (#[trigger] (to.entries)(c)) is Some && (to.entries)(c)->Some_0.what.deps.contains(d) && (
        #[trigger] (to.entries)(d)) is None && !(to.again)(d) ==> runs(s.exec, d)
}

/// The world once `v` synchronized to `b`.
pub open spec fn synchronized(
    cfg: Config,
    t: World,
    v: Voter,
    b: Ballot,
    anchors: Set<Cmd>,
    again: Seq<Item>,
) -> World {
    let to = t.b(b);
    let u = t.with_voter(v, installed(t.v(v), b, to.selection()));
    if v == (cfg.leader)(b) && !to.deposed {
        u.with_ballot(b, leading(t.v(v), to, anchors, again))
    } else {
        u
    }
}

/// A voter takes over an entry of the Sync it is synchronized to, once it
/// holds all that the entry depends on.
pub open spec fn install_entry(cfg: Config, t: World, u: World, v: Voter, c: Cmd) -> bool {
    let s = t.v(v);
    let e = (s.copy)(c)->Some_0;
    &&& cfg.voters.contains(v)
    &&& (s.pending)(c)
    &&& forall|d: Cmd| #[trigger] e.what.deps.contains(d) ==> s.settled(d)
    &&& u == taken_over(t, v, c)
}

/// The world once `v` installed its Sync's entry of `c`. One at COMMIT stays
/// to be installed until all that it depends on is committed.
pub open spec fn taken_over(t: World, v: Voter, c: Cmd) -> World {
    let s = t.v(v);
    let e = (s.copy)(c)->Some_0;
    let commits = e.commit && forall|d: Cmd| #[trigger] e.what.deps.contains(d) ==> s.commits(d);
    let ph = if commits {
        Ph::Commit
    } else {
        Ph::Accept
    };
    let next = t.with_voter(
        v,
        VoterState {
            rec: upd(s.rec, c, Rec { ph, what: e.what, bal: s.sync, voted: false }),
            pending: upd(s.pending, c, e.commit && !commits),
            ..s
        },
    );
    if e.commit {
        next
    } else {
        next.with_ballot(s.sync, accepted_by(t.b(s.sync), v, c))
    }
}

/// The step `k` leads from `t` to `u`.
pub open spec fn step(cfg: Config, t: World, u: World, k: Step) -> bool {
    match k {
        Step::Propose { b, c, what } => propose(cfg, t, u, b, c, what),
        Step::PreAccept { v, b, c, what, path, voted } => pre_accept(
            cfg,
            t,
            u,
            v,
            b,
            c,
            what,
            path,
            voted,
        ),
        Step::Accept { v, b, c } => accept(cfg, t, u, v, b, c),
        Step::Learn { v, c } => learn(cfg, t, u, v, c),
        Step::Execute { v, c } => execute(t, u, v, c),
        Step::CatchUp { v, from } => catch_up(t, u, v, from),
        Step::Restart { v } => restart(cfg, t, u, v),
        Step::Promise { v, b, out } => promise(cfg, t, u, v, b, out),
        Step::Late { v, b } => late(cfg, t, u, v, b),
        Step::Select { b, q, source, s } => select(cfg, t, u, b, q, source, s),
        Step::Install { v, b, anchors, again } => install(cfg, t, u, v, b, anchors, again),
        Step::InstallEntry { v, c } => install_entry(cfg, t, u, v, c),
    }
}

} // verus!
