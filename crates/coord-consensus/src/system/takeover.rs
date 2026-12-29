//! The order that a new leader gives: what its selection took over, what it
//! knows beyond that, then its re-proposals.
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// What the leader of `b` starts from.
pub ghost struct Lead {
    pub b: Ballot,
    pub anchors: Set<Cmd>,
    pub again: Seq<Item>,
}

impl Lead {
    /// The leader can start so.
    pub open spec fn can(self, cfg: Config, t: World) -> bool {
        let s = self.who(cfg, t);
        &&& inv(cfg, t)
        &&& self.at(t).bound
        &&& !self.at(t).led
        &&& s.prom == self.b
        &&& s.sync < self.b
        &&& anchored(s, self.at(t).selection(), self.again, self.anchors)
        &&& chained(s, self.b, self.at(t).selection(), self.anchors, self.again)
    }

    /// ... and something can still be decided there.
    pub open spec fn ok(self, cfg: Config, t: World) -> bool {
        self.can(cfg, t) && !t.dead(cfg, self.b)
    }

    /// The leader.
    pub open spec fn who(self, cfg: Config, t: World) -> VoterState {
        t.v((cfg.leader)(self.b))
    }

    /// The ballot.
    pub open spec fn at(self, t: World) -> BallotState {
        t.b(self.b)
    }

    /// The leader knows the command as this.
    pub open spec fn knows(self, cfg: Config, t: World, i: Item) -> bool {
        knows(self.who(cfg, t), self.at(t).selection(), self.again, i)
    }

    /// What the selection took over.
    pub open spec fn base(self, t: World) -> Seq<Item> {
        self.at(t).order.take(self.at(t).base as int)
    }

    /// The order before the re-proposals.
    pub open spec fn first(self, cfg: Config, t: World) -> Seq<Item> {
        first_part(self.who(cfg, t), self.at(t).selection(), self.base(t), self.again, self.anchors)
    }

    /// The ballot once it leads.
    pub open spec fn to(self, cfg: Config, t: World) -> BallotState {
        leading(self.who(cfg, t), self.at(t), self.anchors, self.again)
    }

    /// `first` can be this.
    pub open spec fn starts(self, cfg: Config, t: World, o: Seq<Item>) -> bool {
        goes_first(
            self.who(cfg, t),
            self.at(t).selection(),
            self.base(t),
            self.again,
            self.anchors,
            o,
        )
    }
}

/// An order whose items another has is the start of that one.
pub proof fn lemma_prefix_in(a: Seq<Item>, o: Seq<Item>, n: int)
    requires
        distinct(a),
        distinct(o),
        0 <= n <= a.len(),
        forall|k: int| 0 <= k < a.len() ==> #[trigger] closed(a, k),
        forall|k: int| 1 <= k < o.len() ==> #[trigger] linked(o, k),
        forall|k: int| 0 <= k < n ==> o.contains(#[trigger] a[k]),
    ensures
        n <= o.len(),
        a.take(n) =~= o.take(n),
    decreases n,
{
    if n > 0 {
        lemma_prefix_in(a, o, n - 1);
        assert(o.contains(a[n - 1]));
        let k = choose|k: int| 0 <= k < o.len() && o[k] == a[n - 1];
        assert(closed(a, n - 1));
        assert(k >= n - 1) by {
            if k < n - 1 {
                assert(o.take(n - 1)[k] == a.take(n - 1)[k]);
                assert(a[k].cmd == a[n - 1].cmd);
            }
        }
        lemma_next(o, n - 1, k);
        assert forall|i: int| 0 <= i < n implies o[i] == a[i] by {
            if i < n - 1 {
                assert(o.take(n - 1)[i] == a.take(n - 1)[i]);
            }
        }
    }
}

/// All that a ballot's selection has is in the order of a higher one that
/// decided something.
pub proof fn lemma_held_above(cfg: Config, t: World, b: Ballot, h: Ballot, i: Item)
    requires
        inv(cfg, t),
        t.b(b).bound,
        !t.dead(cfg, b),
        b == h || b < h && exists|x: Item| #[trigger] t.decided_at(cfg, h, x),
        t.b(b).holds(i),
    ensures
        t.b(h).bound,
        !t.dead(cfg, h),
        t.b(h).order.contains(i),
{
    if b == h {
        lemma_in_order(cfg, t, b, i);
    } else {
        let x = choose|x: Item| #[trigger] t.decided_at(cfg, h, x);
        lemma_decided_bound(cfg, t, h, x);
        assert(t.over(cfg, b));
        assert(pair_ok(cfg, t, b, h, i));
        lemma_in_order(cfg, t, h, i);
    }
}

/// So a command is decided as the selection has it, wherever it is decided.
pub proof fn lemma_held_decided(cfg: Config, t: World, b: Ballot, i: Item, x: Item)
    requires
        inv(cfg, t),
        t.b(b).bound,
        !t.dead(cfg, b),
        t.b(b).holds(i),
        t.decided(cfg, x),
        i.cmd == x.cmd,
    ensures
        i == x,
{
    let g = choose|g: Ballot| #[trigger] t.decided_at(cfg, g, x);
    let h = if g <= b {
        b
    } else {
        g
    };
    lemma_held_above(cfg, t, b, h, i);
    assert(by(cfg, t, h, x));
    lemma_by(cfg, t, h, x);
    assert(ballot_ok(cfg, t, h));
    lemma_same_place(t.b(h).order, i, x);
}

/// What a voter committed is decided.
pub proof fn lemma_commits_decided(cfg: Config, t: World, v: Voter, c: Cmd)
    requires
        inv(cfg, t),
        t.v(v).commits(c),
    ensures
        t.decided(cfg, Item { cmd: c, what: (t.v(v).rec)(c).what }),
        grounded(cfg, t, Item { cmd: c, what: (t.v(v).rec)(c).what }),
{
    let x = Item { cmd: c, what: (t.v(v).rec)(c).what };
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    let e = choose|e: Seq<Item>| #[trigger] runs_decided(cfg, t, e) && e.len() > 0 && e.last() == x;
    assert(t.decided(cfg, e[e.len() - 1]));
}

/// What is proposed again the leader has not committed, and its selection
/// didn't take over as decided.
pub proof fn lemma_again_fresh(cfg: Config, t: World, x: Lead, i: int)
    requires
        x.ok(cfg, t),
        0 <= i < x.again.len(),
    ensures
        !x.who(cfg, t).commits(x.again[i].cmd),
        !runs(x.at(t).order.take(x.at(t).base as int), x.again[i].cmd),
    decreases i,
{
    let s = x.at(t);
    let who = x.who(cfg, t);
    let l = (cfg.leader)(x.b);
    let c = x.again[i].cmd;
    let a = s.order.take(s.base as int);
    assert(ballot_ok(cfg, t, x.b));
    assert(leader_ok(cfg, t, x.b));
    assert(voter_ok(cfg, t, l));
    assert(left_to(who, x.b, s.selection(), c) || (s.entries)(c) is Some && (s.entries)(
        c,
    )->Some_0.what == x.again[i].what);
    let j = if runs(a, c) {
        let j = choose|j: int| 0 <= j < a.len() && (#[trigger] a[j]).cmd == c;
        assert(s.order[j] == a[j]);
        j
    } else {
        0
    };
    if (s.entries)(c) is None {
        if runs(a, c) {
            assert(s.is_gap(j));
            assert(who.commits(who.rows[j].cmd));
        }
    } else {
        let d = x.again[i - 1].cmd;
        assert(i >= 1);
        lemma_again_fresh(cfg, t, x, i - 1);
        assert(linked(x.again, i));
        if who.commits(c) {
            lemma_commits_decided(cfg, t, l, c);
            assert(s.has_entry(x.again[i]));
            lemma_held_decided(cfg, t, x.b, x.again[i], Item { cmd: c, what: (who.rec)(c).what });
            assert(commits_deps(t, l, c, d));
        }
        if runs(a, c) {
            assert(item_ok(s, j));
            assert(closed(s.order, j));
            assert(runs(s.order.take(j), d));
            lemma_runs_prefix(s.order.take(j), a, d);
        }
    }
}

/// The leader knows all that its selection took over.
pub proof fn lemma_base_known(cfg: Config, t: World, x: Lead, k: int)
    requires
        x.ok(cfg, t),
        0 <= k < x.at(t).base,
    ensures
        x.knows(cfg, t, x.at(t).order[k]),
{
    let s = x.at(t);
    let who = x.who(cfg, t);
    let l = (cfg.leader)(x.b);
    let i = s.order[k];
    let a = s.order.take(s.base as int);
    assert(ballot_ok(cfg, t, x.b));
    assert(leader_ok(cfg, t, x.b));
    assert(voter_ok(cfg, t, l));
    assert(item_ok(s, k));
    if s.is_gap(k) {
        assert(who.commits(who.rows[k].cmd));
    } else if who.commits(i.cmd) {
        lemma_commits_decided(cfg, t, l, i.cmd);
        assert(s.has_entry(i));
        lemma_held_decided(cfg, t, x.b, i, Item { cmd: i.cmd, what: (who.rec)(i.cmd).what });
    } else if runs(x.again, i.cmd) {
        let j = choose|j: int| 0 <= j < x.again.len() && (#[trigger] x.again[j]).cmd == i.cmd;
        lemma_again_fresh(cfg, t, x, j);
        assert(a[k].cmd == i.cmd);
        assert(runs(a, i.cmd));
    }
}

/// The leader knows all that what it knows depends on. An entry's dependencies
/// are in the order of the selection.
pub proof fn lemma_deps_known(cfg: Config, t: World, x: Lead, y: Item, d: Cmd)
    requires
        x.ok(cfg, t),
        x.knows(cfg, t, y),
        y.what.deps.contains(d),
    ensures
        known(x.who(cfg, t), x.at(t).selection(), x.again, d),
        !x.who(cfg, t).commits(y.cmd) ==> runs(x.at(t).order, d),
        x.who(cfg, t).commits(y.cmd) ==> x.who(cfg, t).commits(d),
{
    let s = x.at(t);
    let who = x.who(cfg, t);
    let l = (cfg.leader)(x.b);
    assert(ballot_ok(cfg, t, x.b));
    assert(voter_ok(cfg, t, l));
    if who.commits(y.cmd) {
        assert(commits_deps(t, l, y.cmd, d));
    } else {
        assert(s.order.contains(y));
        let m = choose|m: int| 0 <= m < s.order.len() && s.order[m] == y;
        assert(closed(s.order, m));
        let j = choose|j: int| 0 <= j < m && (#[trigger] s.order.take(m)[j]).cmd == d;
        assert(s.order[j].cmd == d);
        assert(item_ok(s, j));
        assert(!waits(who, s.selection(), x.again, y.cmd, d));
        if j < s.base {
            lemma_base_known(cfg, t, x, j);
        } else if (s.entries)(d) is None {
            assert((s.selection().again)(d));
        }
    }
}

/// How far an order goes before the last item that `f` holds for.
proof fn lemma_last(o: Seq<Item>, f: spec_fn(Item) -> bool) -> (n: int)
    ensures
        0 <= n <= o.len(),
        n > 0 ==> f(o[n - 1]),
        forall|k: int| n <= k < o.len() ==> !f(#[trigger] o[k]),
    decreases o.len(),
{
    if o.len() == 0 {
        0
    } else if f(o.last()) {
        o.len() as int
    } else {
        let p = o.drop_last();
        let n = lemma_last(p, f);
        assert forall|k: int| n <= k < o.len() implies !f(#[trigger] o[k]) by {
            if k < p.len() {
                assert(p[k] == o[k]);
            }
        }
        n
    }
}

/// What the leader committed of its anchors and of the selection's order: an
/// order of decided commands, all of which it committed.
pub open spec fn committed_part(cfg: Config, t: World, x: Lead, e: Seq<Item>) -> bool {
    let who = x.who(cfg, t);
    &&& runs_decided(cfg, t, e)
    &&& forall|c: Cmd|
        (x.anchors.contains(c) || runs(x.at(t).order, c)) && #[trigger] who.commits(c)
            ==> e.contains(Item { cmd: c, what: (who.rec)(c).what })
    &&& forall|k: int|
        0 <= k < e.len() ==> who.commits((#[trigger] e[k]).cmd) && (who.rec)(e[k].cmd).what
            == e[k].what
}

/// There is one.
proof fn lemma_committed_part(cfg: Config, t: World, x: Lead) -> (e: Seq<Item>)
    requires
        x.ok(cfg, t),
    ensures
        committed_part(cfg, t, x, e),
{
    let who = x.who(cfg, t);
    let l = (cfg.leader)(x.b);
    let o = x.at(t).order;
    let what = |c: Cmd| (who.rec)(c).what;
    let named = o.map_values(|i: Item| i.cmd).to_set();
    let all = x.anchors.union(named).filter(|c: Cmd| who.commits(c));
    assert forall|c: Cmd| #[trigger] all.contains(c) implies grounded(
        cfg,
        t,
        Item { cmd: c, what: what(c) },
    ) by {
        lemma_commits_decided(cfg, t, l, c);
    }
    let e = lemma_longest(cfg, t, all, what);
    assert forall|c: Cmd|
        (x.anchors.contains(c) || runs(o, c)) && #[trigger] who.commits(c) implies e.contains(
        Item { cmd: c, what: (who.rec)(c).what },
    ) by {
        if runs(o, c) {
            let k = choose|k: int| 0 <= k < o.len() && (#[trigger] o[k]).cmd == c;
            assert(o.map_values(|i: Item| i.cmd)[k] == c);
            assert(named.contains(c));
        }
        assert(all.contains(c));
    }
    assert forall|k: int| 0 <= k < e.len() implies who.commits((#[trigger] e[k]).cmd) && (who.rec)(
        e[k].cmd,
    ).what == e[k].what by {
        lemma_committed_down(cfg, t, l, e, k);
    }
    e
}

/// A voter that committed the last of an order of decided commands committed
/// them all.
proof fn lemma_committed_down(cfg: Config, t: World, v: Voter, e: Seq<Item>, k: int)
    requires
        inv(cfg, t),
        runs_decided(cfg, t, e),
        0 <= k < e.len(),
        t.v(v).commits(e.last().cmd),
        (t.v(v).rec)(e.last().cmd).what == e.last().what,
    ensures
        t.v(v).commits(e[k].cmd),
        (t.v(v).rec)(e[k].cmd).what == e[k].what,
    decreases e.len() - k,
{
    if k < e.len() - 1 {
        lemma_committed_down(cfg, t, v, e, k + 1);
        assert(linked(e, k + 1));
        assert(voter_ok(cfg, t, v));
        assert(commits_deps(t, v, e[k + 1].cmd, e[k].cmd));
        lemma_commits_decided(cfg, t, v, e[k].cmd);
        assert(t.decided(cfg, e[k]));
        theorem_one_decision(
            cfg,
            t,
            e[k],
            Item { cmd: e[k].cmd, what: (t.v(v).rec)(e[k].cmd).what },
        );
    }
}

/// An item of the first part: one that the leader committed, or an entry that
/// it has not.
pub open spec fn of_first(cfg: Config, t: World, x: Lead, e: Seq<Item>, i: Item) -> bool {
    e.contains(i) || x.knows(cfg, t, i) && !x.who(cfg, t).commits(i.cmd)
}

/// Whatever is before an item of the first part, in an order that has them
/// all, is one too.
proof fn lemma_first_down(
    cfg: Config,
    t: World,
    x: Lead,
    e: Seq<Item>,
    o: Seq<Item>,
    n: int,
    k: int,
)
    requires
        x.ok(cfg, t),
        committed_part(cfg, t, x, e),
        distinct(o),
        forall|k: int| 1 <= k < o.len() ==> #[trigger] linked(o, k),
        e.is_prefix_of(o),
        forall|i: Item| #[trigger] of_first(cfg, t, x, e, i) ==> o.contains(i),
        0 <= k < n <= o.len(),
        of_first(cfg, t, x, e, o[n - 1]),
    ensures
        of_first(cfg, t, x, e, o[k]),
    decreases n - k,
{
    if k < n - 1 {
        lemma_first_down(cfg, t, x, e, o, n, k + 1);
        let who = x.who(cfg, t);
        let z = o[k + 1];
        let d = o[k].cmd;
        assert(linked(o, k + 1));
        if e.contains(z) {
            let j = choose|j: int| 0 <= j < e.len() && e[j] == z;
            assert(o[j] == z);
            assert(j == k + 1);
            assert(o[k] == e[k]);
        } else {
            lemma_deps_known(cfg, t, x, z, d);
            let y = Item {
                cmd: d,
                what: if who.commits(d) {
                    (who.rec)(d).what
                } else {
                    (x.at(t).entries)(d)->Some_0.what
                },
            };
            assert(of_first(cfg, t, x, e, y));
            assert(o.contains(o[k]));
            lemma_same_place(o, o[k], y);
        }
    }
}

/// What the leader knows is behind the anchors, so an order that has the
/// anchors, each after all it depends on, has all of it.
proof fn lemma_behind_in(cfg: Config, t: World, x: Lead, o: Seq<Item>, c: Cmd, n: nat)
    requires
        forall|k: int| 0 <= k < o.len() ==> #[trigger] closed(o, k),
        forall|k: int| 0 <= k < o.len() ==> x.knows(cfg, t, #[trigger] o[k]),
        forall|a: Cmd| #[trigger] x.anchors.contains(a) ==> runs(o, a),
        behind(x.who(cfg, t), x.at(t).selection(), x.again, x.anchors, c, n),
    ensures
        runs(o, c),
    decreases n,
{
    let (who, b) = (x.who(cfg, t), x.at(t).selection());
    if n > 0 {
        let e = choose|e: Cmd| #[trigger]
            known(who, b, x.again, e) && known_deps(who, b, e, c) && behind(
                who,
                b,
                x.again,
                x.anchors,
                e,
                (n - 1) as nat,
            );
        lemma_behind_in(cfg, t, x, o, e, (n - 1) as nat);
        let k = choose|k: int| 0 <= k < o.len() && (#[trigger] o[k]).cmd == e;
        assert(x.knows(cfg, t, o[k]));
        assert(closed(o, k));
        lemma_runs_prefix(o.take(k), o, c);
    }
}

/// The last of such an order is an anchor: nothing in it depends on it.
proof fn lemma_last_is_anchor(cfg: Config, t: World, x: Lead, o: Seq<Item>)
    requires
        distinct(o),
        forall|k: int| 0 <= k < o.len() ==> #[trigger] closed(o, k),
        forall|k: int| 0 <= k < o.len() ==> x.knows(cfg, t, #[trigger] o[k]),
        forall|a: Cmd| #[trigger] x.anchors.contains(a) ==> runs(o, a),
        anchored(x.who(cfg, t), x.at(t).selection(), x.again, x.anchors),
        o.len() > 0,
    ensures
        x.anchors.contains(o.last().cmd),
{
    let (who, b) = (x.who(cfg, t), x.at(t).selection());
    let m = o.len() - 1;
    let c = o[m].cmd;
    assert(x.knows(cfg, t, o[m]));
    assert(known(who, b, x.again, c));
    let n = choose|n: nat| behind(who, b, x.again, x.anchors, c, n);
    if n > 0 {
        let e = choose|e: Cmd| #[trigger]
            known(who, b, x.again, e) && known_deps(who, b, e, c) && behind(
                who,
                b,
                x.again,
                x.anchors,
                e,
                (n - 1) as nat,
            );
        lemma_behind_in(cfg, t, x, o, e, (n - 1) as nat);
        let k = choose|k: int| 0 <= k < o.len() && (#[trigger] o[k]).cmd == e;
        assert(x.knows(cfg, t, o[k]));
        assert(closed(o, k));
        let j = choose|j: int| 0 <= j < k && (#[trigger] o.take(k)[j]).cmd == c;
        assert(o[j].cmd == o[m].cmd);
    }
}

/// The order to start from: the start of the order of the ballot that has
/// all that the leader knows.
proof fn lemma_starts(cfg: Config, t: World, x: Lead) -> (o: Seq<Item>)
    requires
        x.ok(cfg, t),
    ensures
        x.starts(cfg, t, o),
{
    let s = x.at(t);
    let who = x.who(cfg, t);
    let e = lemma_committed_part(cfg, t, x);
    assert(ballot_ok(cfg, t, x.b));
    let g = if e.len() > 0 {
        lemma_top(cfg, t, e, e.len() as int)
    } else {
        x.b
    };
    let h = if g <= x.b {
        x.b
    } else {
        g
    };
    lemma_all_there(cfg, t, x, e, h, g);
    let all = t.b(h).order;
    assert(ballot_ok(cfg, t, h));
    let n = lemma_last(all, |i: Item| of_first(cfg, t, x, e, i));
    let o = all.take(n);
    assert forall|k: int| 0 <= k < n implies of_first(cfg, t, x, e, #[trigger] all[k]) by {
        lemma_first_down(cfg, t, x, e, all, n, k);
    }
    assert forall|i: Item| #[trigger] of_first(cfg, t, x, e, i) implies o.contains(i) by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == i;
        assert(k < n);
        assert(o[k] == i);
    }
    assert forall|k: int| 0 <= k < o.len() implies x.knows(cfg, t, #[trigger] o[k]) by {
        assert(of_first(cfg, t, x, e, all[k]));
        if e.contains(o[k]) {
            let j = choose|j: int| 0 <= j < e.len() && e[j] == o[k];
            assert(who.commits(e[j].cmd));
        }
    }
    assert forall|k: int| 1 <= k < o.len() implies #[trigger] linked(o, k) by {
        assert(linked(all, k));
    }
    assert forall|k: int| 0 <= k < o.len() implies #[trigger] closed(o, k) by {
        assert(closed(all, k));
        assert(o.take(k) =~= all.take(k));
    }
    let a = s.order.take(s.base as int);
    assert forall|k: int| 0 <= k < a.len() implies o.contains(#[trigger] a[k]) by {
        lemma_base_known(cfg, t, x, k);
        lemma_known_first(cfg, t, x, e, s.order[k]);
    }
    assert forall|k: int| 0 <= k < a.len() implies #[trigger] closed(a, k) by {
        assert(closed(s.order, k));
        assert(a.take(k) =~= s.order.take(k));
    }
    lemma_prefix_in(a, o, a.len() as int);
    assert(a.take(a.len() as int) =~= a);
    assert forall|c: Cmd| #[trigger] x.anchors.contains(c) implies runs(o, c) by {
        assert(known(who, s.selection(), x.again, c));
        let i = lemma_anchor_first(cfg, t, x, e, c);
        let k = choose|k: int| 0 <= k < o.len() && o[k] == i;
        assert(o[k].cmd == c);
    }
    assert forall|c: Cmd| #[trigger] known(who, s.selection(), x.again, c) implies runs(o, c) by {
        let n = choose|n: nat| behind(who, s.selection(), x.again, x.anchors, c, n);
        lemma_behind_in(cfg, t, x, o, c, n);
    }
    if o.len() > 0 {
        lemma_last_is_anchor(cfg, t, x, o);
    }
    o
}

/// An item of the selection's order that the leader knows is of the first
/// part.
proof fn lemma_known_first(cfg: Config, t: World, x: Lead, e: Seq<Item>, i: Item)
    requires
        x.ok(cfg, t),
        committed_part(cfg, t, x, e),
        x.knows(cfg, t, i),
        runs(x.at(t).order, i.cmd) || x.anchors.contains(i.cmd),
    ensures
        of_first(cfg, t, x, e, i),
{
    let who = x.who(cfg, t);
    if who.commits(i.cmd) {
        assert(e.contains(Item { cmd: i.cmd, what: (who.rec)(i.cmd).what }));
    }
}

/// So is each anchor.
proof fn lemma_anchor_first(cfg: Config, t: World, x: Lead, e: Seq<Item>, c: Cmd) -> (i: Item)
    requires
        x.ok(cfg, t),
        committed_part(cfg, t, x, e),
        x.anchors.contains(c),
    ensures
        i.cmd == c,
        of_first(cfg, t, x, e, i),
{
    let who = x.who(cfg, t);
    let i = Item {
        cmd: c,
        what: if who.commits(c) {
            (who.rec)(c).what
        } else {
            (x.at(t).entries)(c)->Some_0.what
        },
    };
    assert(known(who, x.at(t).selection(), x.again, c));
    lemma_known_first(cfg, t, x, e, i);
    i
}

/// The highest ballot that decided something of what the leader committed has
/// in its order all of the first part, or this one has.
proof fn lemma_all_there(cfg: Config, t: World, x: Lead, e: Seq<Item>, h: Ballot, g: Ballot)
    requires
        x.ok(cfg, t),
        committed_part(cfg, t, x, e),
        h == if g <= x.b {
            x.b
        } else {
            g
        },
        e.len() == 0 ==> g == x.b,
        e.len() > 0 ==> exists|i: Item| #[trigger] t.decided_at(cfg, g, i),
        forall|k: int| 0 <= k < e.len() ==> by(cfg, t, g, #[trigger] e[k]),
    ensures
        t.b(h).bound,
        tidy(t.b(h)),
        e.is_prefix_of(t.b(h).order),
        forall|i: Item| #[trigger] of_first(cfg, t, x, e, i) ==> t.b(h).order.contains(i),
{
    if g > x.b {
        let i = choose|i: Item| #[trigger] t.decided_at(cfg, g, i);
        lemma_decided_bound(cfg, t, g, i);
    }
    assert(ballot_ok(cfg, t, h));
    assert forall|k: int| 0 <= k < e.len() implies by(cfg, t, h, #[trigger] e[k]) by {
        lemma_by_higher(cfg, t, g, h, e[k]);
    }
    lemma_runs_in(cfg, t, e, h, e.len() as int);
    let o = t.b(h).order;
    assert(e =~= e.take(e.len() as int));
    assert(e =~= o.take(e.len() as int));
    assert forall|i: Item| #[trigger] of_first(cfg, t, x, e, i) implies o.contains(i) by {
        if e.contains(i) {
            let k = choose|k: int| 0 <= k < e.len() && e[k] == i;
            assert(o[k] == i);
        } else {
            assert(x.at(t).has_entry(i));
            lemma_held_above(cfg, t, x.b, h, i);
        }
    }
}

/// So the order that the leader starts from is one.
pub proof fn lemma_first_part(cfg: Config, t: World, x: Lead)
    requires
        x.ok(cfg, t),
    ensures
        x.starts(cfg, t, x.first(cfg, t)),
{
    let o = lemma_starts(cfg, t, x);
    assert(goes_first(x.who(cfg, t), x.at(t).selection(), x.base(t), x.again, x.anchors, o));
}

/// What the ballot proposes once it leads.
pub proof fn lemma_proposing(cfg: Config, t: World, x: Lead)
    requires
        x.can(cfg, t),
    ensures
        forall|c: Cmd| #[trigger]
            (x.at(t).prop)(c) is Some ==> (x.to(cfg, t).prop)(c) == (x.at(t).prop)(c),
        forall|c: Cmd|
            (x.at(t).entries)(c) is Some ==> #[trigger] (x.to(cfg, t).prop)(c) == (x.at(t).prop)(c),
        forall|i: int|
            0 <= i < x.again.len() ==> (x.to(cfg, t).prop)((#[trigger] x.again[i]).cmd) == Some(
                x.again[i].what,
            ),
        forall|c: Cmd| #[trigger]
            (x.to(cfg, t).prop)(c) is Some ==> runs(x.again, c) || (x.at(t).entries)(c) is Some,
{
    let s = x.at(t);
    let r = x.to(cfg, t);
    assert(ballot_ok(cfg, t, x.b));
    assert forall|i: int| 0 <= i < x.again.len() implies (r.prop)((#[trigger] x.again[i]).cmd)
        == Some(x.again[i].what) by {
        let c = x.again[i].cmd;
        assert(runs(x.again, c));
        let j = choose|j: int| 0 <= j < x.again.len() && x.again[j].cmd == c;
        assert(i == j);
    }
    assert forall|c: Cmd| #[trigger] (r.prop)(c) is Some implies runs(x.again, c) || (s.entries)(
        c,
    ) is Some by {
        assert(entry_ok(cfg, t, x.b, c));
    }
    assert forall|c: Cmd| (s.entries)(c) is Some implies #[trigger] (r.prop)(c) == (s.prop)(c) by {
        assert(entry_ok(cfg, t, x.b, c));
        if runs(x.again, c) {
            let i = choose|i: int| 0 <= i < x.again.len() && (#[trigger] x.again[i]).cmd == c;
            assert((r.prop)(x.again[i].cmd) == Some(x.again[i].what));
        }
    }
    assert forall|c: Cmd| #[trigger] (s.prop)(c) is Some implies (r.prop)(c) == (s.prop)(c) by {
        assert(entry_ok(cfg, t, x.b, c));
    }
}

/// An item beyond the base that the leader doesn't propose it committed.
pub proof fn lemma_beyond_base(cfg: Config, t: World, x: Lead, k: int)
    requires
        x.can(cfg, t),
        !t.dead(cfg, x.b) ==> x.starts(cfg, t, x.first(cfg, t)),
        x.at(t).base <= k < x.to(cfg, t).order.len(),
        (x.to(cfg, t).prop)(x.to(cfg, t).order[k].cmd) is None,
    ensures
        x.who(cfg, t).commits(x.to(cfg, t).order[k].cmd),
{
    let o = x.first(cfg, t);
    let r = x.to(cfg, t);
    let s = x.at(t);
    let i = r.order[k];
    lemma_proposing(cfg, t, x);
    assert(ballot_ok(cfg, t, x.b));
    if k >= o.len() {
        assert(i == x.again[k - o.len()]);
    } else {
        assert(i == o[k]);
        assert(entry_ok(cfg, t, x.b, i.cmd));
        assert(x.knows(cfg, t, o[k]));
    }
}

/// The order of the new leader is one.
pub proof fn lemma_leading_tidy(cfg: Config, t: World, x: Lead)
    requires
        x.ok(cfg, t),
    ensures
        tidy(x.to(cfg, t)),
{
    let s = x.at(t);
    let who = x.who(cfg, t);
    let r = x.to(cfg, t);
    let o = x.first(cfg, t);
    let n = o.len() as int;
    let again = x.again;
    lemma_first_part(cfg, t, x);
    lemma_proposing(cfg, t, x);
    lemma_apart(cfg, t, x);
    assert(ballot_ok(cfg, t, x.b));
    assert forall|k: int| 0 <= k < r.order.len() implies #[trigger] r.order[k] == if k < n {
        o[k]
    } else {
        again[k - n]
    } by {}
    assert forall|i: int, j: int| 0 <= i < j < r.order.len() implies (#[trigger] r.order[i]).cmd
        != (#[trigger] r.order[j]).cmd by {
        if i < n && j >= n {
            assert(runs(o, o[i].cmd));
            assert(!runs(o, again[j - n].cmd));
        }
    }
    assert forall|k: int| 1 <= k < r.order.len() implies #[trigger] linked(r.order, k) by {
        if k < n {
            assert(linked(o, k));
        } else if k > n {
            assert(linked(again, k - n));
        }
    }
    assert forall|k: int| 0 <= k < r.order.len() implies #[trigger] closed(r.order, k) by {
        lemma_leading_closed(cfg, t, x, k);
    }
    assert forall|k: int| 0 <= k < r.order.len() implies #[trigger] item_ok(r, k) by {
        lemma_leading_item(cfg, t, x, k);
    }
    assert forall|c: Cmd| #[trigger] (r.prop)(c) is Some implies r.order.contains(
        Item { cmd: c, what: (r.prop)(c)->Some_0 },
    ) by {
        lemma_leading_has(cfg, t, x, c);
    }
    assert forall|c: Cmd| #[trigger] (r.entries)(c) is Some implies r.order.contains(
        Item { cmd: c, what: (r.entries)(c)->Some_0.what },
    ) by {
        assert(entry_ok(cfg, t, x.b, c));
        assert((r.prop)(c) is Some);
    }
    assert forall|c: Cmd| #[trigger] r.tail.contains(c) implies runs(r.order, c) by {
        if again.len() > 0 {
            assert(r.order[r.order.len() - 1].cmd == c);
        } else {
            assert(known(who, s.selection(), again, c));
            assert(runs(o, c));
            assert(r.order =~= o);
        }
    }
    if again.len() == 0 {
        assert(r.order =~= o);
    }
}

/// Nothing that is proposed again is in what comes first.
proof fn lemma_apart(cfg: Config, t: World, x: Lead)
    requires
        x.ok(cfg, t),
        x.starts(cfg, t, x.first(cfg, t)),
    ensures
        forall|i: int|
            0 <= i < x.again.len() ==> !runs(x.first(cfg, t), (#[trigger] x.again[i]).cmd),
        forall|k: int|
            0 <= k < x.first(cfg, t).len() ==> x.knows(cfg, t, #[trigger] x.first(cfg, t)[k]),
{
    let o = x.first(cfg, t);
    let s = x.at(t);
    assert(ballot_ok(cfg, t, x.b));
    assert forall|k: int| 0 <= k < o.len() implies x.knows(cfg, t, #[trigger] o[k]) by {
        if k < s.base {
            lemma_base_known(cfg, t, x, k);
            assert(o[k] == s.order.take(s.base as int)[k]);
        }
    }
    assert forall|i: int| 0 <= i < x.again.len() implies !runs(o, (#[trigger] x.again[i]).cmd) by {
        let c = x.again[i].cmd;
        lemma_again_fresh(cfg, t, x, i);
        if runs(o, c) {
            let k = choose|k: int| 0 <= k < o.len() && (#[trigger] o[k]).cmd == c;
            assert(x.knows(cfg, t, o[k]));
            assert(runs(x.again, c));
        }
    }
}

/// Everything of the new order depends on nothing but what is before it.
proof fn lemma_leading_closed(cfg: Config, t: World, x: Lead, k: int)
    requires
        x.ok(cfg, t),
        x.starts(cfg, t, x.first(cfg, t)),
        0 <= k < x.to(cfg, t).order.len(),
    ensures
        closed(x.to(cfg, t).order, k),
{
    let o = x.first(cfg, t);
    let order = x.to(cfg, t).order;
    let n = o.len() as int;
    let again = x.again;
    let (who, b) = (x.who(cfg, t), x.at(t).selection());
    if k < n {
        assert(closed(o, k));
        assert(order.take(k) =~= o.take(k));
    } else {
        let i = k - n;
        assert(order[k] == again[i]);
        assert(o.is_prefix_of(order.take(k)));
        assert forall|d: Cmd| #[trigger] order[k].what.deps.contains(d) implies runs(
            order.take(k),
            d,
        ) by {
            if i > 0 && runs(again.take(i), d) {
                let j = choose|j: int| 0 <= j < i && (#[trigger] again.take(i)[j]).cmd == d;
                assert(order.take(k)[n + j].cmd == d);
            } else {
                if i > 0 {
                    assert(after_known(who, b, again, i));
                } else {
                    assert(x.anchors.contains(d));
                }
                assert(known(who, b, again, d));
                lemma_runs_prefix(o, order.take(k), d);
            }
        }
    }
}

/// Each item of the new order is in order.
proof fn lemma_leading_item(cfg: Config, t: World, x: Lead, k: int)
    requires
        x.ok(cfg, t),
        x.starts(cfg, t, x.first(cfg, t)),
        0 <= k < x.to(cfg, t).order.len(),
    ensures
        item_ok(x.to(cfg, t), k),
{
    let o = x.first(cfg, t);
    let r = x.to(cfg, t);
    let s = x.at(t);
    let who = x.who(cfg, t);
    let n = o.len() as int;
    let a = s.order.take(s.base as int);
    let i = r.order[k];
    let c = i.cmd;
    assert(ballot_ok(cfg, t, x.b));
    lemma_proposing(cfg, t, x);
    assert(entry_ok(cfg, t, x.b, c));
    assert forall|j: int| 0 <= j < s.base implies #[trigger] r.order[j] == s.order[j] by {
        assert(a[j] == o[j]);
    }
    if k < s.base {
        assert(item_ok(s, k));
        if s.is_gap(k) {
            if (r.prop)(c) is Some {
                let j = choose|j: int| 0 <= j < x.again.len() && (#[trigger] x.again[j]).cmd == c;
                lemma_again_fresh(cfg, t, x, j);
                assert(a[k].cmd == c);
                assert(runs(a, c));
            }
        }
    } else if k >= n {
        assert(i == x.again[k - n]);
        let j = k - n;
        assert(left_to(who, x.b, s.selection(), x.again[j].cmd) || (s.entries)(c) is Some && (
        s.entries)(c)->Some_0.what == x.again[j].what);
    } else {
        assert(i == o[k]);
        assert(x.knows(cfg, t, o[k]));
        if (s.entries)(c) is Some && who.commits(c) {
            let y = Item { cmd: c, what: (s.entries)(c)->Some_0.what };
            assert(s.has_entry(y));
            lemma_commits_decided(cfg, t, (cfg.leader)(x.b), c);
            lemma_held_decided(cfg, t, x.b, y, i);
        }
        lemma_apart(cfg, t, x);
        if runs(x.again, c) {
            let j = choose|j: int| 0 <= j < x.again.len() && (#[trigger] x.again[j]).cmd == c;
            assert(!runs(o, x.again[j].cmd));
        }
    }
}

/// The new order has all that the leader proposes.
proof fn lemma_leading_has(cfg: Config, t: World, x: Lead, c: Cmd)
    requires
        x.ok(cfg, t),
        x.starts(cfg, t, x.first(cfg, t)),
        (x.to(cfg, t).prop)(c) is Some,
    ensures
        x.to(cfg, t).order.contains(Item { cmd: c, what: (x.to(cfg, t).prop)(c)->Some_0 }),
{
    let o = x.first(cfg, t);
    let r = x.to(cfg, t);
    let s = x.at(t);
    let who = x.who(cfg, t);
    let n = o.len() as int;
    lemma_proposing(cfg, t, x);
    assert(ballot_ok(cfg, t, x.b));
    assert(entry_ok(cfg, t, x.b, c));
    if runs(x.again, c) {
        let j = choose|j: int| 0 <= j < x.again.len() && (#[trigger] x.again[j]).cmd == c;
        assert(r.order[n + j] == x.again[j]);
    } else {
        assert(known(who, s.selection(), x.again, c));
        assert(runs(o, c));
        let k = choose|k: int| 0 <= k < o.len() && (#[trigger] o[k]).cmd == c;
        assert(r.order[k] == o[k]);
        lemma_leading_item(cfg, t, x, k);
    }
}

} // verus!
