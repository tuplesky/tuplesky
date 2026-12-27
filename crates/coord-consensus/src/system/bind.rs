//! What a selection finds in a majority's reports: why it takes over all that
//! may be decided.
use super::evidence::*;
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// A selection for `b`, with nothing decided above.
pub ghost struct Choice {
    pub b: Ballot,
    pub r: Reading,
    pub s: Selection,
}

impl Choice {
    /// It has the entries of such reports as the invariant allows.
    pub open spec fn reads(self, cfg: Config, t: World) -> bool {
        self.asks(cfg, t) && takes(cfg, self.r, self.s)
    }

    /// Its candidate reads such reports.
    pub open spec fn asks(self, cfg: Config, t: World) -> bool {
        let l = (cfg.leader)(self.b);
        &&& inv(cfg, t)
        &&& !t.b(self.b).bound
        &&& !t.over(cfg, self.b)
        &&& t.v(l).prom == self.b
        &&& self.r.q.contains(l)
        &&& cfg.majority(self.r.q)
        &&& self.r.reports == t.b(self.b).report
        &&& self.r.who == t.v(l)
        &&& self.r.is_source()
        &&& self.r.in_window(cfg)
    }

    /// It keeps what may have been decided fast, and has one order.
    pub open spec fn ok(self, cfg: Config, t: World) -> bool {
        &&& self.reads(cfg, t)
        &&& selects(cfg, self.r, self.s)
        &&& evidence(cfg, t)
        &&& keeps(cfg, t, self.r, self.s)
        &&& keeps_no_gap(t, self.r, self.s)
        &&& exists|o: Seq<Item>| in_line(self.s, self.r.who, o)
    }

    /// The ballot it selected from.
    pub open spec fn from(self, t: World) -> BallotState {
        t.b(self.r.source)
    }

    /// The order that it leaves.
    pub open spec fn line(self) -> Seq<Item> {
        taken(self.r.who, self.s)
    }

    /// The ballot bound to it.
    pub open spec fn to(self, t: World) -> BallotState {
        bound_to(t.b(self.b), self.s, self.line())
    }
}

/// The selection keeps whatever can have been decided fast at the source: the
/// order check drops none of it.
pub open spec fn keeps(cfg: Config, t: World, r: Reading, s: Selection) -> bool {
    forall|i: Item| #[trigger]
        t.possible(r.source, i) && t.could_fast(cfg, r.source, i) ==> r.who.has(i.cmd) || (
        s.entries)(i.cmd) is Some && (s.entries)(i.cmd)->Some_0.what == i.what
}

/// It keeps no vote for a command that the source took over as decided and
/// left out.
pub open spec fn keeps_no_gap(t: World, r: Reading, s: Selection) -> bool {
    let b = t.b(r.source);
    forall|c: Cmd|
        (#[trigger] (s.entries)(c)) is Some && !r.carries(c) ==> !runs(
            b.order.take(b.base as int),
            c,
        )
}

/// What `settled_len` counts.
pub proof fn lemma_settled_len(o: Seq<Item>, again: spec_fn(Cmd) -> bool)
    ensures
        settled_len(o, again) <= o.len(),
        forall|k: int| 0 <= k < settled_len(o, again) ==> !again((#[trigger] o[k]).cmd),
        settled_len(o, again) < o.len() ==> again(o[settled_len(o, again) as int].cmd),
    decreases o.len(),
{
    if o.len() > 0 {
        let p = o.drop_last();
        lemma_settled_len(p, again);
        assert forall|k: int| 0 <= k < settled_len(o, again) implies !again(
            (#[trigger] o[k]).cmd,
        ) by {
            if k < p.len() {
                assert(p[k] == o[k]);
            }
        }
        if settled_len(p, again) < p.len() {
            assert(p[settled_len(p, again) as int] == o[settled_len(p, again) as int]);
        }
    }
}

/// What the invariant says of a report that the candidate reads.
pub proof fn lemma_report(cfg: Config, t: World, x: Choice, w: Voter)
    requires
        x.asks(cfg, t),
        x.r.q.contains(w),
    ensures
        (x.r.reports)(w) is Some,
        x.r.of(w).sync <= x.r.source,
        report_ok(cfg, t, x.b, w),
        x.b <= t.v(w).prom,
{
    assert(report_ok(cfg, t, x.b, w));
}

/// A voter that did something at the source, or is synchronized to it still,
/// reports from there. One that did something above reports from above.
pub proof fn lemma_reports_from(cfg: Config, t: World, x: Choice, w: Voter, h: Ballot, c: Cmd)
    requires
        x.asks(cfg, t),
        x.r.q.contains(w),
        h < x.b,
        at_hand(t, h, c, w),
    ensures
        h <= x.r.of(w).sync <= x.r.source,
{
    lemma_report(cfg, t, x, w);
    let r = x.r.of(w);
    if r.sync < h {
        assert(untouched(t, h, w, c));
    }
}

/// Nothing was decided above the source either.
pub proof fn lemma_source(cfg: Config, t: World, x: Choice)
    requires
        x.asks(cfg, t),
    ensures
        !t.over(cfg, x.r.source),
        !t.dead(cfg, x.r.source),
        x.from(t).bound,
        tidy(x.from(t)),
        x.r.source < x.b,
{
    let src = x.r.source;
    let w = choose|w: Voter| #[trigger] x.r.q.contains(w) && x.r.of(w).sync == src;
    lemma_report(cfg, t, x, w);
    if t.over(cfg, src) {
        let (h, c) = choose|h: Ballot, c: Cmd| src < h && #[trigger] t.chosen(cfg, h, c);
        let p = lemma_chosen_by(cfg, t, h, c);
        let y = lemma_meet(cfg, x.r.q, p);
        assert(ballot_ok(cfg, t, x.b));
        assert(h >= x.b) by {
            if h < x.b {
                lemma_reports_from(cfg, t, x, y, h, c);
            }
        }
        if h == x.b {
            assert((t.b(h).prop)(c) is None);
        }
    }
    assert(ballot_ok(cfg, t, src));
}

/// The ballot has the item for good: whatever else it can propose of the
/// command is this.
pub open spec fn fixed(s: BallotState, i: Item) -> bool {
    s.order.contains(i) && (s.led || s.holds(i))
}

/// So whatever else it can propose of the command is this.
pub proof fn lemma_pinned(cfg: Config, t: World, h: Ballot, i: Item, y: Item)
    requires
        t.b(h).bound,
        tidy(t.b(h)),
        t.possible(h, i) || t.b(h).order.contains(i),
        fixed(t.b(h), y),
        i.cmd == y.cmd,
    ensures
        i == y,
{
    let s = t.b(h);
    if s.order.contains(i) || s.has_entry(i) {
        lemma_same_place(s.order, i, y);
    } else {
        let o = choose|o: Seq<Item>| #[trigger] goes_on_as(s, o) && o.contains(i);
        let n = o.index_of(i);
        assert(o[n] == i);
        if s.led {
            let k = choose|k: int| 0 <= k < s.order.len() && s.order[k] == y;
            assert(o[k] == y);
            lemma_same_place(o, i, y);
        } else if !s.has_entry(y) {
            let a = s.order.take(s.base as int);
            let k = choose|k: int| 0 <= k < a.len() && a[k] == y;
            assert(o[k] == y);
            lemma_same_place(o, i, y);
        }
    }
}

/// Whatever was decided the source has for good.
pub proof fn lemma_decided_fixed(cfg: Config, t: World, x: Choice, y: Item)
    requires
        x.asks(cfg, t),
        t.decided(cfg, y),
    ensures
        fixed(x.from(t), y),
        by(cfg, t, x.r.source, y),
{
    let src = x.r.source;
    let h = choose|h: Ballot| #[trigger] t.decided_at(cfg, h, y);
    lemma_source(cfg, t, x);
    assert(h <= src) by {
        if src < h {
            assert(t.chosen(cfg, h, y.cmd));
        }
    }
    assert(by(cfg, t, src, y));
    lemma_by(cfg, t, src, y);
    assert(entry_ok(cfg, t, src, y.cmd)) by {
        assert(ballot_ok(cfg, t, src));
    }
}

/// An entry at COMMIT is decided, whatever was decided above.
pub proof fn lemma_commit_decided(
    cfg: Config,
    t: World,
    b: Ballot,
    r: Reading,
    s: Selection,
    c: Cmd,
)
    requires
        inv(cfg, t),
        r.reports == t.b(b).report,
        r.who == t.v((cfg.leader)(b)),
        r.is_source(),
        takes(cfg, r, s),
        (s.entries)(c) is Some,
        (s.entries)(c)->Some_0.commit,
    ensures
        grounded(cfg, t, Item { cmd: c, what: (s.entries)(c)->Some_0.what }),
        t.decided(cfg, Item { cmd: c, what: (s.entries)(c)->Some_0.what }),
{
    let e = (s.entries)(c)->Some_0;
    let i = Item { cmd: c, what: e.what };
    let l = (cfg.leader)(b);
    assert(r.entry(cfg, c, (s.entries)(c)));
    if r.committed(c) {
        let w = choose|w: Voter| #[trigger] r.commit_copy(w, c) && (r.of(w).what)(c) == e.what;
        assert(r.q.contains(w));
        assert(report_ok(cfg, t, b, w));
        assert(report_entry_ok(cfg, t, w, r.of(w), c));
    } else {
        lemma_executed_rows(cfg, t, l);
        assert(voter_ok(cfg, t, l));
        assert(record_ok(cfg, t, l, c));
        if runs(r.who.exec, c) {
            let k = choose|k: int| 0 <= k < r.who.exec.len() && r.who.exec[k] == i;
            lemma_grounded_in(cfg, t, r.who.exec, k);
        }
    }
    lemma_grounded_decided(cfg, t, i);
}

/// An entry that a report or the candidate vouches for is what the source has
/// for good.
pub proof fn lemma_entry_fixed(cfg: Config, t: World, x: Choice, c: Cmd)
    requires
        x.reads(cfg, t),
        (x.s.entries)(c) is Some,
        x.r.carries(c),
    ensures
        fixed(x.from(t), Item { cmd: c, what: (x.s.entries)(c)->Some_0.what }),
        !(x.s.entries)(c)->Some_0.commit ==> (x.from(t).prop)(c) is Some,
{
    let e = (x.s.entries)(c)->Some_0;
    let i = Item { cmd: c, what: e.what };
    lemma_source(cfg, t, x);
    assert(x.r.entry(cfg, c, (x.s.entries)(c)));
    if e.commit {
        lemma_commit_decided(cfg, t, x.b, x.r, x.s, c);
        lemma_decided_fixed(cfg, t, x, i);
    } else {
        let w = choose|w: Voter| #[trigger] x.r.accept_copy(w, c) && (x.r.of(w).what)(c) == e.what;
        lemma_report(cfg, t, x, w);
        assert(report_entry_ok(cfg, t, w, x.r.of(w), c));
        assert(ballot_ok(cfg, t, x.r.source));
        assert(entry_ok(cfg, t, x.r.source, c));
    }
}

/// What the order that a selection leaves is like.
pub proof fn lemma_line(cfg: Config, t: World, x: Choice)
    requires
        x.ok(cfg, t),
    ensures
        in_line(x.s, x.r.who, x.line()),
        x.r.who.rows.len() <= x.to(t).base <= x.line().len(),
        forall|k: int| 0 <= k < x.to(t).base ==> !(x.s.again)((#[trigger] x.line()[k]).cmd),
        x.to(t).base < x.line().len() ==> (x.s.again)(x.line()[x.to(t).base as int].cmd),
        runs_decided(cfg, t, x.r.who.rows),
{
    let o = x.line();
    let l = (cfg.leader)(x.b);
    let who = x.r.who;
    let n = settled_len(o, x.s.again) as int;
    assert(exists|o: Seq<Item>| in_line(x.s, who, o));
    assert(in_line(x.s, who, o));
    lemma_settled_len(o, x.s.again);
    assert(voter_ok(cfg, t, l));
    if n < who.rows.len() {
        let c = o[n].cmd;
        assert(who.rows[n] == o[n]);
        assert(who.commits(who.rows[n].cmd));
        assert(x.r.entry(cfg, c, (x.s.entries)(c)));
        assert(x.r.held(c));
        assert(x.r.carried(c));
    }
}

/// What the candidate decided the selection has.
pub proof fn lemma_known_kept(cfg: Config, t: World, x: Choice, c: Cmd) -> (y: Item)
    requires
        x.ok(cfg, t),
        x.r.who.has(c),
    ensures
        y.cmd == c,
        x.to(t).holds(y),
        t.decided(cfg, y),
        fixed(x.from(t), y),
{
    let l = (cfg.leader)(x.b);
    let who = x.r.who;
    let o = x.line();
    lemma_line(cfg, t, x);
    lemma_executed_rows(cfg, t, l);
    assert(who.commits(c));
    assert(x.r.entry(cfg, c, (x.s.entries)(c)));
    if runs(who.rows, c) {
        let k = choose|k: int| 0 <= k < who.rows.len() && (#[trigger] who.rows[k]).cmd == c;
        let y = who.rows[k];
        assert(o[k] == y);
        assert(o.take(x.to(t).base as int)[k] == y);
        assert(t.decided(cfg, who.rows[k]));
        lemma_decided_fixed(cfg, t, x, y);
        y
    } else {
        lemma_report(cfg, t, x, l);
        assert(who.holds(c));
        assert((x.r.of(l).ph)(c).accepted());
        assert(x.r.held(c));
        assert(x.r.carried(c));
        let y = Item { cmd: c, what: (who.rec)(c).what };
        let z = Item { cmd: c, what: (x.s.entries)(c)->Some_0.what };
        assert(voter_ok(cfg, t, l));
        assert(record_ok(cfg, t, l, c));
        lemma_grounded_decided(cfg, t, y);
        lemma_decided_fixed(cfg, t, x, y);
        lemma_entry_fixed(cfg, t, x, c);
        lemma_source(cfg, t, x);
        lemma_pinned(cfg, t, x.r.source, y, z);
        assert(x.to(t).has_entry(y));
        y
    }
}

/// What a voter forgot the candidate executed (task-d10).
pub proof fn lemma_forgot_known(cfg: Config, t: World, x: Choice, w: Voter, c: Cmd) -> (k: int)
    requires
        x.asks(cfg, t),
        x.r.q.contains(w),
        forgot(x.r.of(w).exec, cfg.window, c),
    ensures
        x.r.who.has(c),
        0 <= k < x.r.who.exec.len(),
        x.r.who.exec[k].cmd == c,
        x.r.of(w).exec[k] == x.r.who.exec[k],
        k + cfg.window < x.r.of(w).exec.len(),
{
    let e = x.r.of(w).exec;
    let own = x.r.who.exec;
    lemma_report(cfg, t, x, w);
    lemma_executed_rows(cfg, t, (cfg.leader)(x.b));
    let k = choose|k: int| 0 <= k && k + cfg.window < e.len() && (#[trigger] e[k]).cmd == c;
    if own.len() <= e.len() {
        theorem_one_order(cfg, t, own, e);
    } else {
        theorem_one_order(cfg, t, e, own);
    }
    assert(own[k] == e[k]);
    k
}

/// What a report from the source shows the selection has.
pub proof fn lemma_shown(cfg: Config, t: World, x: Choice, w: Voter, c: Cmd) -> (y: Item)
    requires
        x.ok(cfg, t),
        x.r.q.contains(w),
        x.r.of(w).sync == x.r.source,
        x.r.of(w).shows(cfg.window, c),
    ensures
        y.cmd == c,
        x.to(t).holds(y),
        fixed(x.from(t), y),
{
    if forgot(x.r.of(w).exec, cfg.window, c) {
        let k = lemma_forgot_known(cfg, t, x, w, c);
        lemma_known_kept(cfg, t, x, c)
    } else {
        assert(x.r.commit_copy(w, c) || x.r.accept_copy(w, c));
        assert(x.r.carries(c));
        assert(x.r.entry(cfg, c, (x.s.entries)(c)));
        lemma_entry_fixed(cfg, t, x, c);
        let y = Item { cmd: c, what: (x.s.entries)(c)->Some_0.what };
        assert(x.to(t).has_entry(y));
        y
    }
}

/// What the source had or left out is no vote, where the selection has it.
pub proof fn lemma_stays_carried(cfg: Config, t: World, x: Choice, k: int)
    requires
        x.ok(cfg, t),
        0 <= k < x.from(t).base,
        (x.s.entries)(x.from(t).order[k].cmd) is Some,
    ensures
        x.r.carries(x.from(t).order[k].cmd),
{
    let s = x.from(t);
    let c = s.order[k].cmd;
    lemma_source(cfg, t, x);
    assert(ballot_ok(cfg, t, x.r.source));
    assert(s.order.take(s.base as int)[k].cmd == c);
    assert(runs(s.order.take(s.base as int), c));
}

/// The selection has all that the source's had, and what it left out.
pub proof fn lemma_source_kept(cfg: Config, t: World, x: Choice, k: int)
    requires
        x.ok(cfg, t),
        0 <= k < x.from(t).base,
    ensures
        x.to(t).holds(x.from(t).order[k]),
{
    let s = x.from(t);
    let i = s.order[k];
    let c = i.cmd;
    lemma_source(cfg, t, x);
    assert(ballot_ok(cfg, t, x.r.source));
    assert(item_ok(s, k));
    assert(s.order.contains(i));
    let w = choose|w: Voter| #[trigger] x.r.q.contains(w) && x.r.of(w).sync == x.r.source;
    lemma_report(cfg, t, x, w);
    assert(report_entry_ok(cfg, t, w, x.r.of(w), c));
    assert(reported_gap_ok(cfg, t, x.b, w, k));
    let y = lemma_shown(cfg, t, x, w, c);
    lemma_pinned(cfg, t, x.r.source, i, y);
}

/// The selection has all that the source's had, entries and the rest.
pub proof fn lemma_held_kept(cfg: Config, t: World, x: Choice, i: Item)
    requires
        x.ok(cfg, t),
        x.from(t).holds(i),
    ensures
        x.to(t).holds(i),
{
    let s = x.from(t);
    lemma_source(cfg, t, x);
    if s.has_entry(i) {
        let w = choose|w: Voter| #[trigger] x.r.q.contains(w) && x.r.of(w).sync == x.r.source;
        lemma_report(cfg, t, x, w);
        assert(report_entry_ok(cfg, t, w, x.r.of(w), i.cmd));
        let y = lemma_shown(cfg, t, x, w, i.cmd);
        lemma_pinned(cfg, t, x.r.source, i, y);
    } else {
        assert(ballot_ok(cfg, t, x.r.source));
        let a = s.order.take(s.base as int);
        let k = choose|k: int| 0 <= k < a.len() && a[k] == i;
        lemma_source_kept(cfg, t, x, k);
    }
}

/// Whatever may be decided at the source the selection has.
pub proof fn lemma_could_kept(cfg: Config, t: World, x: Choice, i: Item)
    requires
        x.ok(cfg, t),
        t.could(cfg, x.r.source, i),
    ensures
        x.to(t).holds(i),
{
    let src = x.r.source;
    let c = i.cmd;
    lemma_source(cfg, t, x);
    if t.open_slow(cfg, src, c) {
        let p = choose|p: Set<Voter>| #[trigger] cfg.majority(p) && t.open_to(src, c, p);
        let w = lemma_meet(cfg, p, x.r.q);
        assert(t.may(src, c, w));
        lemma_report(cfg, t, x, w);
        lemma_reports_from(cfg, t, x, w, src, c);
        assert(report_entry_ok(cfg, t, w, x.r.of(w), c));
        let y = lemma_shown(cfg, t, x, w, c);
        lemma_pinned(cfg, t, src, i, y);
    } else {
        assert(t.possible(src, i) && t.open_fast(cfg, src, i));
        if x.r.who.has(c) {
            let y = lemma_known_kept(cfg, t, x, c);
            lemma_pinned(cfg, t, src, i, y);
        } else {
            assert(x.to(t).has_entry(i));
        }
    }
}

/// Nothing is decided any more at a ballot between the source and this one.
pub proof fn lemma_between(cfg: Config, t: World, x: Choice, h: Ballot)
    requires
        x.asks(cfg, t),
        x.r.source < h < x.b,
    ensures
        t.over_with(cfg, h),
{
    assert forall|v: Voter, c: Cmd| x.r.q.contains(v) implies !#[trigger] at_hand(t, h, c, v) by {
        if at_hand(t, h, c, v) {
            lemma_reports_from(cfg, t, x, v, h, c);
        }
    }
    lemma_passed_by(cfg, t, h, x.r.q);
}

/// Whatever may be decided below, or is selected there, the selection has.
pub proof fn lemma_below_kept(cfg: Config, t: World, x: Choice, low: Ballot, i: Item)
    requires
        x.ok(cfg, t),
        low < x.b,
        t.b(low).bound,
    ensures
        t.could(cfg, low, i) ==> x.to(t).holds(i),
        t.b(low).holds(i) ==> x.to(t).holds(i) || t.over_with(cfg, low),
{
    let src = x.r.source;
    lemma_source(cfg, t, x);
    if low > src {
        lemma_between(cfg, t, x, low);
        assert(!t.open(cfg, low, i));
    } else {
        assert(pair_ok(cfg, t, low, src, i));
        if x.from(t).holds(i) {
            lemma_held_kept(cfg, t, x, i);
        }
        if low == src && t.could(cfg, low, i) {
            lemma_could_kept(cfg, t, x, i);
        }
    }
}

/// What the selection leaves out, the candidate executed; the item after it is
/// decided too, and left out or at COMMIT.
pub proof fn lemma_after_gap(cfg: Config, t: World, x: Choice, k: int)
    requires
        x.ok(cfg, t),
        x.to(t).is_gap(k),
    ensures
        k < x.r.who.rows.len(),
        k + 1 < x.to(t).base,
{
    let o = x.line();
    let who = x.r.who;
    let l = (cfg.leader)(x.b);
    let s = x.from(t);
    let i = o[k];
    let c = i.cmd;
    lemma_line(cfg, t, x);
    lemma_source(cfg, t, x);
    lemma_executed_rows(cfg, t, l);
    assert(voter_ok(cfg, t, l));
    assert(k < who.rows.len());
    assert(who.rows[k] == o[k]);
    if k + 1 < who.rows.len() {
        let d = who.rows[k + 1].cmd;
        assert(o[k + 1] == who.rows[k + 1]);
        assert(who.commits(d));
        let y = lemma_known_kept(cfg, t, x, d);
    } else {
        assert(who.rows =~= o.take(k + 1));
        assert(who.commits(c));
        assert(x.r.entry(cfg, c, (x.s.entries)(c)));
        assert(!x.r.held(c));
        assert(t.decided(cfg, who.rows[k]));
        lemma_decided_fixed(cfg, t, x, i);
        lemma_after_last(cfg, t, x, k);
    }
}

/// ... if it is the last that the candidate executed.
proof fn lemma_after_last(cfg: Config, t: World, x: Choice, k: int)
    requires
        x.ok(cfg, t),
        0 <= k,
        x.r.who.rows.len() == k + 1,
        x.line().take(k + 1) =~= x.r.who.rows,
        !x.r.held(x.line()[k].cmd),
        t.decided(cfg, x.line()[k]),
    ensures
        k + 1 < x.to(t).base,
{
    let o = x.line();
    let i = o[k];
    let c = i.cmd;
    let src = x.r.source;
    let s = x.from(t);
    let h = choose|h: Ballot| #[trigger] t.decided_at(cfg, h, i);
    let p = lemma_chosen_by(cfg, t, h, c);
    let w = lemma_meet(cfg, p, x.r.q);
    lemma_decided_bound(cfg, t, h, i);
    lemma_source(cfg, t, x);
    assert(ballot_ok(cfg, t, x.b));
    assert(h <= src) by {
        assert(t.chosen(cfg, h, c));
    }
    lemma_reports_from(cfg, t, x, w, h, c);
    if h == src {
        lemma_report(cfg, t, x, w);
        assert(report_entry_ok(cfg, t, w, x.r.of(w), c));
        lemma_after_forgotten(cfg, t, x, k, w);
    } else {
        assert(pair_ok(cfg, t, h, src, i));
        if s.has_entry(i) {
            let y = choose|y: Voter| #[trigger] x.r.q.contains(y) && x.r.of(y).sync == src;
            lemma_report(cfg, t, x, y);
            assert(report_entry_ok(cfg, t, y, x.r.of(y), c));
            lemma_after_forgotten(cfg, t, x, k, y);
        } else {
            lemma_after_source_gap(cfg, t, x, k);
        }
    }
}

/// ... and a voter forgot it: that one executed the next, and says so.
proof fn lemma_after_forgotten(cfg: Config, t: World, x: Choice, k: int, w: Voter)
    requires
        x.ok(cfg, t),
        0 <= k,
        x.r.who.rows.len() == k + 1,
        x.line().take(k + 1) =~= x.r.who.rows,
        x.r.q.contains(w),
        forgot(x.r.of(w).exec, cfg.window, x.line()[k].cmd),
    ensures
        k + 1 < x.to(t).base,
{
    let o = x.line();
    let e = x.r.of(w).exec;
    let who = x.r.who;
    let c = o[k].cmd;
    lemma_line(cfg, t, x);
    lemma_report(cfg, t, x, w);
    lemma_executed_rows(cfg, t, (cfg.leader)(x.b));
    assert(voter_ok(cfg, t, (cfg.leader)(x.b)));
    let j = lemma_forgot_known(cfg, t, x, w, c);
    assert(who.exec[j] == who.rows[j]);
    assert(who.rows[j] == o[j] && who.rows[k] == o[k]);
    assert(j == k);
    // The candidate executed all its decided records, so this voter remembers
    // the next.
    assert(who.exec.len() == k + 1);
    let z = e[k + 1];
    assert(runs(e, z.cmd));
    assert(!forgot(e, cfg.window, z.cmd)) by {
        if forgot(e, cfg.window, z.cmd) {
            let m = choose|m: int|
                0 <= m && m + cfg.window < e.len() && (#[trigger] e[m]).cmd == z.cmd;
            assert(e[m].cmd == e[k + 1].cmd);
        }
    }
    assert(report_entry_ok(cfg, t, w, x.r.of(w), z.cmd));
    assert(x.r.commit_copy(w, z.cmd));
    assert(x.r.entry(cfg, z.cmd, (x.s.entries)(z.cmd)));
    lemma_commit_decided(cfg, t, x.b, x.r, x.s, z.cmd);
    let y = Item { cmd: z.cmd, what: (x.s.entries)(z.cmd)->Some_0.what };
    assert(t.decided(cfg, e[k + 1]));
    theorem_one_decision(cfg, t, y, z);
    theorem_one_order(cfg, t, who.rows, e);
    assert(e.take(k + 1) =~= who.rows);
    assert(closed(e, k + 1));
    lemma_comes_next(x, k, z);
}

/// The source's order starts with what the candidate executed.
proof fn lemma_rows_in_source(cfg: Config, t: World, x: Choice)
    requires
        x.ok(cfg, t),
    ensures
        x.r.who.rows.len() <= x.from(t).order.len(),
        x.from(t).order.take(x.r.who.rows.len() as int) =~= x.r.who.rows,
        forall|j: int|
            0 <= j < x.r.who.rows.len() ==> #[trigger] x.from(t).order[j] == x.r.who.rows[j],
{
    let rows = x.r.who.rows;
    let n = rows.len() as int;
    lemma_line(cfg, t, x);
    lemma_source(cfg, t, x);
    assert forall|j: int| 0 <= j < n implies by(cfg, t, x.r.source, #[trigger] rows[j]) by {
        assert(t.decided(cfg, rows[j]));
        lemma_decided_fixed(cfg, t, x, rows[j]);
    }
    lemma_runs_in(cfg, t, rows, x.r.source, n);
    let o = x.from(t).order;
    assert(rows.take(n) =~= rows);
    assert forall|j: int| 0 <= j < n implies #[trigger] o[j] == rows[j] by {
        assert(o.take(n)[j] == rows[j]);
    }
}

/// So what the source left out of that has its place there.
proof fn lemma_gap_place(cfg: Config, t: World, x: Choice, k: int)
    requires
        x.ok(cfg, t),
        0 <= k < x.r.who.rows.len(),
        x.from(t).order.take(x.from(t).base as int).contains(x.r.who.rows[k]),
        !x.from(t).has_entry(x.r.who.rows[k]),
    ensures
        x.from(t).is_gap(k),
        k + 1 < x.from(t).base,
{
    let s = x.from(t);
    let i = x.r.who.rows[k];
    lemma_source(cfg, t, x);
    lemma_rows_in_source(cfg, t, x);
    assert(ballot_ok(cfg, t, x.r.source));
    let a = s.order.take(s.base as int);
    let m = choose|m: int| 0 <= m < a.len() && a[m] == i;
    assert(s.order[m] == i && s.order[k] == i);
    assert(m == k) by {
        if m < k {
            assert(s.order[m].cmd != s.order[k].cmd);
        } else if k < m {
            assert(s.order[k].cmd != s.order[m].cmd);
        }
    }
    assert(item_ok(s, k));
}

/// ... and the source left it out too: what came next there is next here.
proof fn lemma_after_source_gap(cfg: Config, t: World, x: Choice, k: int)
    requires
        x.ok(cfg, t),
        0 <= k,
        x.r.who.rows.len() == k + 1,
        x.line().take(k + 1) =~= x.r.who.rows,
        x.from(t).order.take(x.from(t).base as int).contains(x.line()[k]),
        !x.from(t).has_entry(x.line()[k]),
    ensures
        k + 1 < x.to(t).base,
{
    let o = x.line();
    let who = x.r.who;
    let i = o[k];
    let src = x.r.source;
    let s = x.from(t);
    lemma_line(cfg, t, x);
    lemma_source(cfg, t, x);
    assert(ballot_ok(cfg, t, src));
    lemma_rows_in_source(cfg, t, x);
    assert(who.rows[k] == o.take(k + 1)[k]);
    lemma_gap_place(cfg, t, x, k);
    let z = s.order[k + 1];
    assert(item_ok(s, k));
    assert(item_ok(s, k + 1));
    lemma_source_kept(cfg, t, x, k + 1);
    if (x.s.entries)(z.cmd) is Some {
        lemma_stays_carried(cfg, t, x, k + 1);
    }
    assert(closed(s.order, k + 1));
    assert(!runs(who.rows, z.cmd)) by {
        if runs(who.rows, z.cmd) {
            let j = choose|j: int| 0 <= j < who.rows.len() && (#[trigger] who.rows[j]).cmd == z.cmd;
            assert(s.order[j] == who.rows[j]);
            assert(s.order[j].cmd == s.order[k + 1].cmd);
        }
    }
    assert(o.contains(z)) by {
        let n = x.to(t).base as int;
        if o.take(n).contains(z) {
            let j = choose|j: int| 0 <= j < n && o.take(n)[j] == z;
            assert(o[j] == z);
        }
    }
    lemma_comes_next(x, k, z);
}

/// What depends on nothing but the candidate's executions is next in the
/// order.
proof fn lemma_comes_next(x: Choice, k: int, z: Item)
    requires
        in_line(x.s, x.r.who, x.line()),
        0 <= k,
        x.r.who.rows.len() == k + 1,
        x.line().take(k + 1) =~= x.r.who.rows,
        x.line().contains(z),
        !runs(x.r.who.rows, z.cmd),
        forall|d: Cmd| #[trigger] z.what.deps.contains(d) ==> runs(x.r.who.rows, d),
    ensures
        k + 1 < x.line().len(),
        x.line()[k + 1] == z,
{
    let o = x.line();
    let m = choose|m: int| 0 <= m < o.len() && o[m] == z;
    assert(m >= k + 1) by {
        if m < k + 1 {
            assert(x.r.who.rows[m] == o.take(k + 1)[m]);
            assert(x.r.who.rows[m].cmd == z.cmd);
        }
    }
    lemma_next(o, k + 1, m);
}

} // verus!
