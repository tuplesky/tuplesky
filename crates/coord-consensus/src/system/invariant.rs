//! What holds after every step.
use super::model::*;
use vstd::prelude::*;

verus! {

// ---- What decisions leave ----
impl World {
    /// Nothing keeps a decision of this from being made at `b`: a majority
    /// accepted the command there or can, or the fast set voted for it or can.
    pub open spec fn open(self, cfg: Config, b: Ballot, i: Item) -> bool {
        self.open_slow(cfg, b, i.cmd) || self.open_fast(cfg, b, i)
    }

    /// A majority accepted the command at `b`, or can.
    pub open spec fn open_slow(self, cfg: Config, b: Ballot, c: Cmd) -> bool {
        exists|q: Set<Voter>| #[trigger] cfg.majority(q) && self.open_to(b, c, q)
    }

    /// Each of `q` accepted the command at `b`, or can.
    pub open spec fn open_to(self, b: Ballot, c: Cmd, q: Set<Voter>) -> bool {
        forall|v: Voter| #[trigger] q.contains(v) ==> self.may(b, c, v)
    }

    /// This may be decided at `b`, now or later.
    pub open spec fn could(self, cfg: Config, b: Ballot, i: Item) -> bool {
        self.possible(b, i) && (self.open_slow(cfg, b, i.cmd) || self.could_fast(cfg, b, i))
    }

    /// Nothing can be decided at `b` any more, whatever its leader proposes.
    pub open spec fn over_with(self, cfg: Config, b: Ballot) -> bool {
        forall|i: Item| !#[trigger] self.open(cfg, b, i)
    }

    /// ... and something was above.
    pub open spec fn dead(self, cfg: Config, b: Ballot) -> bool {
        self.over(cfg, b) && self.over_with(cfg, b)
    }

    /// The item is decided at `b`.
    pub open spec fn decided_at(self, cfg: Config, b: Ballot, i: Item) -> bool {
        self.chosen(cfg, b, i.cmd) && (self.b(b).prop)(i.cmd) == Some(i.what)
    }

    /// The item is decided.
    pub open spec fn decided(self, cfg: Config, i: Item) -> bool {
        exists|b: Ballot| #[trigger] self.decided_at(cfg, b, i)
    }
}

/// Everything in it is decided, in an order: each item depends on the one
/// before, and on nothing that is not before it.
pub open spec fn runs_decided(cfg: Config, t: World, exec: Seq<Item>) -> bool {
    &&& distinct(exec)
    &&& forall|k: int| 0 <= k < exec.len() ==> t.decided(cfg, #[trigger] exec[k])
    &&& forall|k: int| 1 <= k < exec.len() ==> #[trigger] linked(exec, k)
    &&& forall|k: int| 0 <= k < exec.len() ==> #[trigger] closed(exec, k)
}

/// The item is decided, and so is all that it goes after.
pub open spec fn grounded(cfg: Config, t: World, i: Item) -> bool {
    exists|e: Seq<Item>| #[trigger] runs_decided(cfg, t, e) && e.len() > 0 && e.last() == i
}

// ---- A ballot ----
impl BallotState {
    /// The item at `k`, among those taken over, is not among the entries.
    pub open spec fn is_gap(self, k: int) -> bool {
        0 <= k < self.base && (self.entries)(self.order[k].cmd) is None
    }

    /// The entry of the command is this.
    pub open spec fn has_entry(self, i: Item) -> bool {
        (self.entries)(i.cmd) is Some && (self.entries)(i.cmd)->Some_0.what == i.what
    }

    /// The selection has the item: as an entry, or as something decided that
    /// it took over.
    pub open spec fn holds(self, i: Item) -> bool {
        self.has_entry(i) || self.order.take(self.base as int).contains(i)
    }
}

/// A ballot not bound yet has nothing but reports.
pub open spec fn unbound(s: BallotState) -> bool {
    &&& s.order.len() == 0 && s.base == 0 && !s.led && !s.deposed
    &&& forall|c: Cmd| (#[trigger] (s.acc)(c)) =~= Set::empty()
    &&& forall|v: Voter, c: Cmd| (#[trigger] (s.vote)(v, c)) is None
    &&& forall|c: Cmd| (#[trigger] (s.prop)(c)) is None
    &&& forall|c: Cmd| (#[trigger] (s.entries)(c)) is None
}

/// What the item at `k` of the order is.
pub open spec fn item_ok(s: BallotState, k: int) -> bool {
    let i = s.order[k];
    &&& (s.entries)(i.cmd) is Some ==> (s.entries)(i.cmd)->Some_0.what
        == i.what
    // Among those taken over, one that the selection leaves out was decided,
    // and it is not the last.
    &&& k < s.base ==> !(s.again)(i.cmd)
    &&& s.is_gap(k) ==> (s.prop)(i.cmd) is None && k + 1 < s.base
    &&& k >= s.base && !s.led ==> (s.entries)(i.cmd) is Some || (s.again)(i.cmd)
    &&& k == s.base && !s.led ==> (s.again)(i.cmd)
    &&& k >= s.base && s.led && (s.prop)(i.cmd) is Some ==> (s.prop)(i.cmd) == Some(i.what)
}

/// The order of a ballot has all that the ballot proposes, each after the one
/// before and after all that it depends on.
pub open spec fn tidy(s: BallotState) -> bool {
    &&& distinct(s.order)
    &&& forall|k: int| 1 <= k < s.order.len() ==> #[trigger] linked(s.order, k)
    &&& forall|k: int| 0 <= k < s.order.len() ==> #[trigger] closed(s.order, k)
    &&& forall|k: int| 0 <= k < s.order.len() ==> #[trigger] item_ok(s, k)
    &&& forall|c: Cmd|
        (#[trigger] (s.entries)(c)) is Some ==> s.order.contains(
            Item { cmd: c, what: (s.entries)(c)->Some_0.what },
        )
    &&& forall|c: Cmd|
        s.led && (#[trigger] (s.prop)(c)) is Some ==> s.order.contains(
            Item { cmd: c, what: (s.prop)(c)->Some_0 },
        )
    &&& s.led && s.order.len() > 0 ==> s.tail.contains(s.order.last().cmd)
    &&& forall|c: Cmd| s.led && #[trigger] s.tail.contains(c) ==> runs(s.order, c)
}

/// A majority promised the ballot, or a later one.
pub open spec fn promised_by(t: World, b: Ballot, q: Set<Voter>) -> bool {
    forall|v: Voter| #[trigger] q.contains(v) ==> b <= t.v(v).prom
}

/// What holds of what a selection says of a command.
pub open spec fn entry_ok(cfg: Config, t: World, b: Ballot, c: Cmd) -> bool {
    let s = t.b(b);
    let e = (s.entries)(c)->Some_0;
    &&& (s.entries)(c) is Some ==> (s.prop)(c) == Some(e.what) && (e.commit ==> grounded(
        cfg,
        t,
        Item { cmd: c, what: e.what },
    ))
    &&& (s.again)(c) ==> (s.entries)(c) is None
    &&& (s.prop)(c) is Some && !s.led ==> (s.entries)(c) is Some
}

/// What holds of each ballot.
pub open spec fn ballot_ok(cfg: Config, t: World, b: Ballot) -> bool {
    let s = t.b(b);
    if s.bound {
        &&& b > 0 ==> exists|q: Set<Voter>| #[trigger] cfg.majority(q) && promised_by(t, b, q)
        &&& forall|c: Cmd| #[trigger] entry_ok(cfg, t, b, c)
        &&& s.base <= s.order.len()
        &&& tidy(s) || t.dead(cfg, b)
    } else {
        b > 0 && unbound(s)
    }
}

/// Only voters that are synchronized to the ballot, or were, accepted there,
/// and only what it proposed. Its leader votes for nothing but that while it leads.
pub open spec fn acc_ok(cfg: Config, t: World, b: Ballot, c: Cmd, v: Voter) -> bool {
    let s = t.b(b);
    &&& (s.acc)(c).contains(v) ==> cfg.voters.contains(v) && (s.prop)(c) is Some && b <= t.v(v).sync
    &&& (s.vote)(v, c) is Some ==> cfg.voters.contains(v) && (v == (cfg.leader)(b) ==> s.deposed
        || (s.vote)(v, c) == (s.prop)(c)) && b <= t.v(v).sync && (s.entries)(c) is None
}

/// A ballot's leader executed what its selection left out, and committed what
/// its order has and it did not propose.
pub open spec fn leader_ok(cfg: Config, t: World, b: Ballot) -> bool {
    let s = t.b(b);
    let l = t.v((cfg.leader)(b));
    s.bound ==> {
        &&& s.led ==> b <= l.sync
        &&& forall|k: int| #[trigger]
            s.is_gap(k) ==> k < l.rows.len() && l.rows[k] == s.order[k] || t.dead(cfg, b)
        &&& forall|k: int|
            s.led && !s.deposed && s.base <= k < s.order.len() && (s.prop)(
                (#[trigger] s.order[k]).cmd,
            ) is None ==> l.commits(s.order[k].cmd)
    }
}

// ---- Two ballots ----
/// Whatever may be decided at a ballot, the selection of each later one has.
/// It has all of the lower ballot's selection too, unless nothing can be
/// decided there.
pub open spec fn pair_ok(cfg: Config, t: World, low: Ballot, high: Ballot, i: Item) -> bool {
    low < high && t.b(low).bound && t.b(high).bound ==> t.dead(cfg, high) || {
        &&& t.could(cfg, low, i) ==> t.b(high).holds(i)
        &&& t.b(low).holds(i) ==> t.b(high).holds(i) || t.over_with(cfg, low)
    }
}

// ---- A voter ----
/// What holds of a voter's record of `c`, its copy of the Sync's entry
/// included.
pub open spec fn record_ok(cfg: Config, t: World, v: Voter, c: Cmd) -> bool {
    let s = t.v(v);
    let b = t.b(s.sync);
    let r = (s.rec)(c);
    let e = (s.copy)(c);
    let commits = e is Some && e->Some_0.commit;
    &&& r.bal <= s.sync
    &&& r.ph is Commit ==> grounded(cfg, t, Item { cmd: c, what: r.what })
    &&& commits ==> grounded(
        cfg,
        t,
        Item { cmd: c, what: e->Some_0.what },
    )
    // An acceptance is of the ballot it is synchronized to, or an entry of
    // its Sync.
    &&& r.ph.accepted() && !runs(s.rows, c) && !commits ==> {
        ||| r.bal == s.sync && (b.acc)(c).contains(v) && (b.prop)(c) == Some(r.what)
        ||| r.bal < s.sync && e is Some && (r.ph is Accept ==> (s.pending)(c))
    }
    &&& (s.pending)(c) ==> e is Some && !(r.ph is Commit) && !runs(s.rows, c)
    &&& e is Some && !commits ==> (b.entries)(c) == e
    &&& (b.entries)(c) is Some ==> e == (b.entries)(c) && s.holds(c)
    &&& commits ==> r.ph is Commit || (s.pending)(c)
    &&& (b.acc)(c).contains(v) ==> s.holds(
        c,
    )
    // A vote is still its record of the command, until it accepts.
    &&& (b.vote)(v, c) is Some ==> s.holds(c) || s.votes(c) && !(s.pending)(c) && (b.vote)(v, c)
        == Some(r.what)
}

/// It committed all that a command it committed depends on.
pub open spec fn commits_deps(t: World, v: Voter, c: Cmd, d: Cmd) -> bool {
    let s = t.v(v);
    s.commits(c) && (s.rec)(c).what.deps.contains(d) ==> s.commits(d)
}

/// What holds of each voter.
pub open spec fn voter_ok(cfg: Config, t: World, v: Voter) -> bool {
    let s = t.v(v);
    &&& s.sync <= s.prom
    &&& t.b(s.sync).bound
    &&& s.exec.is_prefix_of(s.rows)
    &&& runs_decided(cfg, t, s.rows)
    &&& forall|i: int|
        0 <= i < s.rows.len() ==> s.commits((#[trigger] s.rows[i]).cmd) && (s.rec)(
            s.rows[i].cmd,
        ).what == s.rows[i].what
    &&& forall|c: Cmd| #[trigger] record_ok(cfg, t, v, c)
    &&& forall|c: Cmd, d: Cmd| #[trigger] commits_deps(t, v, c, d)
}

// ---- A report ----
impl Report {
    /// The report shows the command accepted, or its voter forgot it.
    pub open spec fn shows(self, window: nat, c: Cmd) -> bool {
        (self.ph)(c).accepted() || forgot(self.exec, window, c)
    }
}

/// What a report says of `c` is what its voter accepted, voted for and
/// decided.
pub open spec fn report_entry_ok(cfg: Config, t: World, v: Voter, r: Report, c: Cmd) -> bool {
    let src = t.b(r.sync);
    let e = (src.entries)(c);
    &&& (r.ph)(c) is Commit ==> grounded(cfg, t, Item { cmd: c, what: (r.what)(c) })
    &&& (r.ph)(c) is Accept ==> (src.prop)(c) == Some((r.what)(c)) && (e is None ==> (src.acc)(
        c,
    ).contains(v))
    &&& e is Some ==> r.shows(cfg.window, c) && (e->Some_0.commit && !((r.ph)(c) is None) ==> (
    r.ph)(c) is Commit)
    &&& (src.acc)(c).contains(v) ==> r.shows(cfg.window, c)
    &&& (src.vote)(v, c) is Some ==> r.shows(cfg.window, c) || (r.vote)(c) && (r.ph)(c) is Pre && (
    src.vote)(v, c) == Some((r.what)(c))
    &&& (r.vote)(c) ==> (r.ph)(c) is Pre
    &&& runs(r.exec, c) ==> (r.ph)(c) is Commit || (r.ph)(c) is None && forgot(
        r.exec,
        cfg.window,
        c,
    )
}

/// The voter did nothing at `h`.
pub open spec fn untouched(t: World, h: Ballot, v: Voter, c: Cmd) -> bool {
    !(t.b(h).acc)(c).contains(v) && (t.b(h).vote)(v, c) is None
}

/// What holds of each report, for as long as a candidate may read it.
pub open spec fn report_ok(cfg: Config, t: World, b: Ballot, v: Voter) -> bool {
    let r = (t.b(b).report)(v)->Some_0;
    let s = t.v(v);
    (t.b(b).report)(v) is Some ==> {
        &&& cfg.voters.contains(v)
        &&& b <= s.prom
        &&& r.sync < b
        &&& s.sync == r.sync || b <= s.sync
        &&& t.b(r.sync).bound
        &&& runs_decided(cfg, t, r.exec)
        &&& forall|c: Cmd| #[trigger] report_entry_ok(cfg, t, v, r, c)
        &&& forall|h: Ballot, c: Cmd|
            r.sync < h < b ==> #[trigger] untouched(
                t,
                h,
                v,
                c,
            )
        // What the candidate holds, its own report showed.
        &&& !t.b(b).bound && s.prom == b ==> forall|c: Cmd| #[trigger]
            s.holds(c) && !runs(s.rows, c) ==> (r.ph)(c).accepted()
    }
}

/// The invariant: every step keeps it.
pub open spec fn inv(cfg: Config, t: World) -> bool {
    &&& cfg.valid()
    &&& forall|b: Ballot| #[trigger] ballot_ok(cfg, t, b)
    &&& forall|b: Ballot, c: Cmd, v: Voter| #[trigger] acc_ok(cfg, t, b, c, v)
    &&& forall|b: Ballot| #[trigger] leader_ok(cfg, t, b)
    &&& forall|low: Ballot, high: Ballot, i: Item| #[trigger] pair_ok(cfg, t, low, high, i)
    &&& forall|v: Voter| #[trigger] voter_ok(cfg, t, v)
    &&& forall|b: Ballot, v: Voter| #[trigger] report_ok(cfg, t, b, v)
}

} // verus!
