//! What the reports that a candidate reads show of what was decided: what
//! Ring 1's theorems ask of them (`SlowDecision::recorded` and
//! `FastDecision::recorded`), in the model's terms. [`super::super::link`]
//! says the same of real reports.
use super::bind::*;
use super::check::*;
use super::evidence::*;
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use super::runs::*;
use vstd::prelude::*;

verus! {

/// The voter accepted the command at `b`, or voted for it there.
pub open spec fn took_part(t: World, b: Ballot, c: Cmd, v: Voter) -> bool {
    (t.b(b).acc)(c).contains(v) || (t.b(b).vote)(v, c) is Some
}

impl Reading {
    /// The voter reports from the source ballot.
    pub open spec fn at_source(self, v: Voter) -> bool {
        self.q.contains(v) && self.of(v).sync == self.source
    }

    /// The candidate decided the command, or a report has it as decided.
    pub open spec fn knows(self, c: Cmd) -> bool {
        self.who.has(c) || self.committed(c)
    }
}

/// What the reports show of `i`, decided at `low`.
pub open spec fn shown(t: World, r: Reading, low: Ballot, i: Item) -> bool {
    let c = i.cmd;
    &&& low
        <= r.source
    // Who took part in the decision follows its ballot, or a later one.
    &&& forall|v: Voter| #[trigger]
        r.q.contains(v) && took_part(t, low, c, v) ==> low <= r.of(
            v,
        ).sync
    // What the selection takes from a report, or from the candidate, is this.
    &&& forall|v: Voter| #[trigger] r.commit_copy(v, c) ==> (r.of(v).what)(c) == i.what
    &&& forall|v: Voter| #[trigger] r.accept_copy(v, c) ==> (r.of(v).what)(c) == i.what
    &&& forall|what: What|
        r.who.has(c) && #[trigger] r.own(c, what) ==> what
            == i.what
    // Whoever reports from the source holds it, and if that is the ballot that
    // decided it, whoever took part.
    &&& forall|v: Voter| #[trigger]
        r.at_source(v) && (low < r.source || (t.b(low).acc)(c).contains(v)) ==> r.knows(c) || (r.of(
            v,
        ).ph)(c).accepted()
    &&& forall|v: Voter| #[trigger]
        r.at_source(v) && low == r.source && (t.b(low).vote)(v, c) is Some ==> r.knows(c) || (r.of(
            v,
        ).ph)(c).accepted() || {
            &&& (r.of(v).vote)(c) && (r.of(v).ph)(c) is Pre
            &&& (t.b(low).vote)(v, c) == Some((r.of(v).what)(c))
        }
}

/// What a report from the source shows accepted, the candidate decided or the
/// report has.
proof fn lemma_shows(cfg: Config, t: World, x: Choice, v: Voter, c: Cmd)
    requires
        x.asks(cfg, t),
        x.r.q.contains(v),
        x.r.of(v).shows(cfg.window, c),
    ensures
        x.r.knows(c) || (x.r.of(v).ph)(c).accepted(),
{
    if forgot(x.r.of(v).exec, cfg.window, c) {
        let k = lemma_forgot_known(cfg, t, x, v, c);
    }
}

/// What the source accepted of a decided command is the decision.
proof fn lemma_accepts_one(cfg: Config, t: World, x: Choice, v: Voter, i: Item)
    requires
        x.asks(cfg, t),
        t.decided(cfg, i),
        x.r.accept_copy(v, i.cmd),
    ensures
        (x.r.of(v).what)(i.cmd) == i.what,
{
    let s = x.from(t);
    let y = Item { cmd: i.cmd, what: (x.r.of(v).what)(i.cmd) };
    lemma_source(cfg, t, x);
    lemma_report(cfg, t, x, v);
    lemma_decided_fixed(cfg, t, x, i);
    assert(report_entry_ok(cfg, t, v, x.r.of(v), i.cmd));
    assert(ballot_ok(cfg, t, x.r.source));
    assert(entry_ok(cfg, t, x.r.source, i.cmd));
    assert((s.prop)(i.cmd) == Some(y.what));
    assert(fixed(s, y));
    lemma_pinned(cfg, t, x.r.source, y, i);
}

/// What is known as decided is the decision.
proof fn lemma_known_one(cfg: Config, t: World, i: Item, y: Item)
    requires
        inv(cfg, t),
        t.decided(cfg, i),
        grounded(cfg, t, y),
        y.cmd == i.cmd,
    ensures
        y == i,
{
    lemma_grounded_decided(cfg, t, y);
    theorem_one_decision(cfg, t, y, i);
}

/// The source's voters hold what was decided below it.
proof fn lemma_held_above(cfg: Config, t: World, x: Choice, low: Ballot, i: Item, v: Voter)
    requires
        x.asks(cfg, t),
        evidence(cfg, t),
        t.decided_at(cfg, low, i),
        low < x.r.source,
        x.r.at_source(v),
    ensures
        x.r.knows(i.cmd) || (x.r.of(v).ph)(i.cmd).accepted(),
{
    let src = x.r.source;
    let s = x.from(t);
    let r = x.r.of(v);
    lemma_source(cfg, t, x);
    lemma_decided_bound(cfg, t, low, i);
    lemma_report(cfg, t, x, v);
    assert(pair_ok(cfg, t, low, src, i));
    assert(s.holds(i));
    assert(report_entry_ok(cfg, t, v, r, i.cmd));
    if s.has_entry(i) {
        lemma_shows(cfg, t, x, v, i.cmd);
    } else {
        let a = s.order.take(s.base as int);
        let k = choose|k: int| 0 <= k < a.len() && a[k] == i;
        assert(ballot_ok(cfg, t, src));
        assert(s.order[k] == i);
        assert(item_ok(s, k));
        assert(reported_gap_ok(cfg, t, x.b, v, k));
        lemma_shows(cfg, t, x, v, i.cmd);
    }
}

/// The reports that a candidate reads show whatever was decided.
pub proof fn theorem_reports_show(cfg: Config, t: World, x: Choice, low: Ballot, i: Item)
    requires
        x.asks(cfg, t),
        evidence(cfg, t),
        t.decided_at(cfg, low, i),
    ensures
        shown(t, x.r, low, i),
{
    let r = x.r;
    let c = i.cmd;
    let l = (cfg.leader)(x.b);
    assert(t.decided(cfg, i));
    lemma_source(cfg, t, x);
    lemma_decided_bound(cfg, t, low, i);
    assert(low <= r.source) by {
        assert(t.chosen(cfg, low, c));
    }
    assert forall|v: Voter| #[trigger] r.q.contains(v) && took_part(t, low, c, v) implies low
        <= r.of(v).sync by {
        lemma_reports_from(cfg, t, x, v, low, c);
    }
    assert forall|v: Voter| #[trigger] r.commit_copy(v, c) implies (r.of(v).what)(c) == i.what by {
        lemma_report(cfg, t, x, v);
        assert(report_entry_ok(cfg, t, v, r.of(v), c));
        lemma_known_one(cfg, t, i, Item { cmd: c, what: (r.of(v).what)(c) });
    }
    assert forall|v: Voter| #[trigger] r.accept_copy(v, c) implies (r.of(v).what)(c) == i.what by {
        lemma_accepts_one(cfg, t, x, v, i);
    }
    assert forall|what: What| r.who.has(c) && #[trigger] r.own(c, what) implies what == i.what by {
        let y = Item { cmd: c, what };
        assert(voter_ok(cfg, t, l));
        assert(record_ok(cfg, t, l, c));
        lemma_executed_rows(cfg, t, l);
        if runs(r.who.exec, c) {
            let k = choose|k: int| 0 <= k < r.who.exec.len() && r.who.exec[k] == y;
            lemma_grounded_in(cfg, t, r.who.exec, k);
        }
        lemma_known_one(cfg, t, i, y);
    }
    assert forall|v: Voter| #[trigger]
        r.at_source(v) && (low < r.source || (t.b(low).acc)(c).contains(v)) implies r.knows(c) || (
    r.of(v).ph)(c).accepted() by {
        if low < r.source {
            lemma_held_above(cfg, t, x, low, i, v);
        } else {
            lemma_report(cfg, t, x, v);
            assert(report_entry_ok(cfg, t, v, r.of(v), c));
            lemma_shows(cfg, t, x, v, c);
        }
    }
    assert forall|v: Voter| #[trigger]
        r.at_source(v) && low == r.source && (t.b(low).vote)(v, c) is Some implies r.knows(c) || (
    r.of(v).ph)(c).accepted() || {
        &&& (r.of(v).vote)(c) && (r.of(v).ph)(c) is Pre
        &&& (t.b(low).vote)(v, c) == Some((r.of(v).what)(c))
    } by {
        lemma_report(cfg, t, x, v);
        assert(report_entry_ok(cfg, t, v, r.of(v), c));
        if r.of(v).shows(cfg.window, c) {
            lemma_shows(cfg, t, x, v, c);
        }
    }
}

// ---- What the candidate commits before it binds ----
/// `u` is `s` with some entries committed, each of which the candidate executed
/// just as it is.
pub open spec fn commits_ran(r: Reading, s: Selection, u: Selection) -> bool {
    &&& u == Selection { entries: u.entries, ..s }
    &&& forall|c: Cmd| #[trigger]
        (u.entries)(c) == (s.entries)(c) || (s.entries)(c) is Some && (u.entries)(c) == Some(
            Entry { commit: true, ..(s.entries)(c)->Some_0 },
        ) && r.ran(c, (u.entries)(c)->Some_0)
}

/// `b` reads what `a` does, but for what the selection has as decided.
spec fn reads_alike(a: Board, b: Board) -> bool {
    &&& b == Board { entries: b.entries, ..a }
    &&& forall|c: Cmd| (#[trigger] (b.entries)(c)) is Some == (a.entries)(c) is Some
    &&& forall|c: Cmd|
        (#[trigger] (b.entries)(c)) is Some ==> (b.entries)(c)->Some_0.what == (a.entries)(
            c,
        )->Some_0.what
}

/// What leads where is the same.
proof fn lemma_reaches_alike(a: Board, b: Board, kept: Set<Cmd>, c: Cmd, d: Cmd, n: nat)
    requires
        reads_alike(a, b),
        forall|c: Cmd| #[trigger] (a.carried)(c) ==> (a.entries)(c) is Some,
    ensures
        a.reaches(kept, c, d, n) == b.reaches(kept, c, d, n),
    decreases n,
{
    assert forall|e: Cmd, d: Cmd| #[trigger] a.leads(kept, e, d) == b.leads(kept, e, d) by {
        assert((a.carried)(e) == (b.carried)(e));
        assert((b.entries)(e) is Some == (a.entries)(e) is Some);
        if a.leads(kept, e, d) && !(a.carried)(e) {
            let what = choose|what: What| #[trigger] (a.voted)(e, what) && what.deps.contains(d);
            assert((b.voted)(e, what));
        }
        if b.leads(kept, e, d) && !(b.carried)(e) {
            let what = choose|what: What| #[trigger] (b.voted)(e, what) && what.deps.contains(d);
            assert((a.voted)(e, what));
        }
    }
    if n > 0 {
        let m = (n - 1) as nat;
        assert forall|e: Cmd| a.reaches(kept, c, e, m) == b.reaches(kept, c, e, m) by {
            lemma_reaches_alike(a, b, kept, c, e, m);
        }
        if a.reaches(kept, c, d, n) {
            let e = choose|e: Cmd| a.reaches(kept, c, e, m) && #[trigger] a.leads(kept, e, d);
            assert(b.reaches(kept, c, e, m) && b.leads(kept, e, d));
        }
        if b.reaches(kept, c, d, n) {
            let e = choose|e: Cmd| b.reaches(kept, c, e, m) && #[trigger] b.leads(kept, e, d);
            assert(a.reaches(kept, c, e, m) && a.leads(kept, e, d));
        }
    }
}

/// ... and so is what fails the check.
proof fn lemma_left_alike(a: Board, b: Board)
    requires
        reads_alike(a, b),
        forall|c: Cmd| #[trigger] (a.carried)(c) ==> (a.entries)(c) is Some,
        a.left(),
    ensures
        b.left(),
{
    assert forall|kept: Set<Cmd>, d: Cmd, c: Cmd| #[trigger]
        a.before(kept, d, c) == b.before(kept, d, c) by {
        if a.before(kept, d, c) {
            let n = choose|n: nat| #[trigger] a.reaches(kept, c, d, n);
            lemma_reaches_alike(a, b, kept, c, d, n);
        }
        if b.before(kept, d, c) {
            let n = choose|n: nat| #[trigger] b.reaches(kept, c, d, n);
            lemma_reaches_alike(a, b, kept, c, d, n);
        }
    }
    assert forall|kept: Set<Cmd>, c: Cmd, d: Cmd| #[trigger]
        a.waits(kept, c, d) == b.waits(kept, c, d) by {
        assert(a.before(kept, d, c) == b.before(kept, d, c));
    }
    assert forall|kept: Set<Cmd>, c: Cmd| #[trigger] a.rests(kept, c) == b.rests(kept, c) by {
        assert forall|d: Cmd| a.before(kept, d, c) == b.before(kept, d, c) by {}
        if a.rests(kept, c) {
            assert forall|d: Cmd| #[trigger] b.before(kept, d, c) && !b.selected(kept, d) implies (
            b.known)(d) by {
                assert(a.before(kept, d, c) && !a.selected(kept, d));
            }
        }
        if b.rests(kept, c) {
            assert forall|d: Cmd| #[trigger] a.before(kept, d, c) && !a.selected(kept, d) implies (
            a.known)(d) by {
                assert(b.before(kept, d, c) && !b.selected(kept, d));
            }
        }
    }
    assert forall|kept: Set<Cmd>, x: Cmd, c: Cmd| #[trigger]
        a.long_done(kept, x, c) == b.long_done(kept, x, c) by {
        assert forall|d: Cmd| a.executed_before(x, d) == b.executed_before(x, d) by {
            assert(a.rows == b.rows);
            if a.executed_before(x, d) {
                let (i, j) = choose|i: int, j: int|
                    0 <= i < j < a.rows.len() && (#[trigger] a.rows[i]).cmd == x && (
                    #[trigger] a.rows[j]).cmd == d;
                assert(b.rows[i].cmd == x && b.rows[j].cmd == d);
            }
            if b.executed_before(x, d) {
                let (i, j) = choose|i: int, j: int|
                    0 <= i < j < b.rows.len() && (#[trigger] b.rows[i]).cmd == x && (
                    #[trigger] b.rows[j]).cmd == d;
                assert(a.rows[i].cmd == x && a.rows[j].cmd == d);
            }
        }
        if a.long_done(kept, x, c) {
            let d = choose|d: Cmd| #[trigger] a.before(kept, d, c) && a.executed_before(x, d);
            assert(b.before(kept, d, c) && b.executed_before(x, d));
        }
        if b.long_done(kept, x, c) {
            let d = choose|d: Cmd| #[trigger] b.before(kept, d, c) && b.executed_before(x, d);
            assert(a.before(kept, d, c) && a.executed_before(x, d));
        }
    }
    assert forall|kept: Set<Cmd>, x: Cmd, c: Cmd| #[trigger]
        a.set_apart(kept, x, c) == b.set_apart(kept, x, c) by {
        assert forall|e: Cmd, d: Cmd| a.waits(kept, e, d) == b.waits(kept, e, d) by {}
        if a.set_apart(kept, x, c) {
            let d = choose|d: Cmd| #[trigger] a.waits(kept, c, d) && (a.waiting)(d);
            assert(b.waits(kept, c, d) && (b.waiting)(d));
            assert forall|d: Cmd| !(#[trigger] b.waits(kept, c, d) && b.waits(kept, x, d)) by {
                assert(!(a.waits(kept, c, d) && a.waits(kept, x, d)));
            }
        }
        if b.set_apart(kept, x, c) {
            let d = choose|d: Cmd| #[trigger] b.waits(kept, c, d) && (b.waiting)(d);
            assert(a.waits(kept, c, d) && (a.waiting)(d));
            assert forall|d: Cmd| !(#[trigger] a.waits(kept, c, d) && a.waits(kept, x, d)) by {
                assert(!(b.waits(kept, c, d) && b.waits(kept, x, d)));
            }
        }
    }
    assert forall|kept: Set<Cmd>, c: Cmd, sure: bool| #[trigger]
        a.passes(kept, c, sure) == b.passes(kept, c, sure) by {
        assert(a.before(kept, c, c) == b.before(kept, c, c));
        assert forall|x: Cmd| #[trigger]
            a.agrees(kept, x, c, sure) == b.agrees(kept, x, c, sure) by {
            assert(a.before(kept, c, x) == b.before(kept, c, x));
            assert(a.before(kept, x, c) == b.before(kept, x, c));
            assert(a.rests(kept, c) == b.rests(kept, c));
            assert(a.long_done(kept, x, c) == b.long_done(kept, x, c));
            assert(a.set_apart(kept, x, c) == b.set_apart(kept, x, c));
        }
        if a.passes(kept, c, sure) {
            assert forall|x: Cmd| #[trigger] (b.carried)(x) implies b.agrees(kept, x, c, sure) by {
                assert(a.agrees(kept, x, c, sure));
            }
        }
        if b.passes(kept, c, sure) {
            assert forall|x: Cmd| #[trigger] (a.carried)(x) implies a.agrees(kept, x, c, sure) by {
                assert(b.agrees(kept, x, c, sure));
            }
        }
    }
    assert forall|all: Set<Cmd>, c: Cmd| #[trigger]
        b.never_drops(all) && #[trigger] all.contains(c) implies (b.entries)(c) is Some by {
        assert(a.never_drops(all)) by {
            assert forall|kept: Set<Cmd>, failing: Set<Cmd>, c: Cmd|
                #![trigger a.fails(kept, failing), all.contains(c)]
                all.subset_of(kept) && a.among(kept) && a.fails(kept, failing) && all.contains(
                    c,
                ) implies !a.drops(kept, failing, c) by {
                assert(b.fails(kept, failing)) by {
                    assert forall|c: Cmd| #[trigger] kept.contains(c) implies if failing.contains(
                        c,
                    ) {
                        !b.passes(kept, c, true)
                    } else {
                        b.passes(kept, c, false)
                    } by {
                        assert(a.passes(kept, c, true) == b.passes(kept, c, true));
                        assert(a.passes(kept, c, false) == b.passes(kept, c, false));
                    }
                }
                assert(b.among(kept)) by {
                    assert forall|c: Cmd| #[trigger] kept.contains(c) implies exists|what: What|
                     #[trigger]
                        (b.voted)(c, what) by {
                        let what = choose|what: What| #[trigger] (a.voted)(c, what);
                        assert((b.voted)(c, what));
                    }
                }
                assert(!b.drops(kept, failing, c));
                lemma_drops_alike(a, b, kept, failing, c);
            }
        }
        assert((a.entries)(c) is Some);
    }
}

/// A pass drops the same.
proof fn lemma_drops_alike(a: Board, b: Board, kept: Set<Cmd>, failing: Set<Cmd>, c: Cmd)
    requires
        forall|d: Cmd, c: Cmd| #[trigger] a.before(kept, d, c) == b.before(kept, d, c),
    ensures
        a.drops(kept, failing, c) == b.drops(kept, failing, c),
{
    assert forall|x: Cmd| #[trigger] a.settled(kept, failing, x) == b.settled(kept, failing, x) by {
        if failing.contains(x) {
            if !a.settled(kept, failing, x) {
                let y = choose|y: Cmd| #[trigger]
                    failing.contains(y) && y != x && a.before(kept, y, x);
                assert(b.before(kept, y, x));
            }
            if !b.settled(kept, failing, x) {
                let y = choose|y: Cmd| #[trigger]
                    failing.contains(y) && y != x && b.before(kept, y, x);
                assert(a.before(kept, y, x));
            }
        }
    }
    if exists|x: Cmd| a.settled(kept, failing, x) {
        let x = choose|x: Cmd| a.settled(kept, failing, x);
        assert(b.settled(kept, failing, x));
    }
    if exists|x: Cmd| b.settled(kept, failing, x) {
        let x = choose|x: Cmd| b.settled(kept, failing, x);
        assert(a.settled(kept, failing, x));
    }
}

/// So the selection is as good with them: the candidate can bind it in place of
/// the one it made.
pub proof fn theorem_what_ran_can_be_committed(cfg: Config, t: World, x: Choice, u: Selection)
    requires
        x.asks(cfg, t),
        selects(cfg, x.r, x.s),
        checked(cfg, t, x.b, x.r, x.s),
        commits_ran(x.r, x.s, u),
    ensures
        selects(cfg, x.r, u),
        checked(cfg, t, x.b, x.r, u),
{
    let (r, s) = (x.r, x.s);
    let l = (cfg.leader)(x.b);
    assert forall|c: Cmd| #[trigger]
        (u.entries)(c) is Some == (s.entries)(c) is Some && ((u.entries)(c) is Some ==> (u.entries)(
            c,
        )->Some_0.what == (s.entries)(c)->Some_0.what) by {}
    assert(takes(cfg, r, u)) by {
        assert forall|c: Cmd| r.entry(cfg, c, #[trigger] (u.entries)(c)) by {
            assert(r.entry(cfg, c, (s.entries)(c)));
        }
    }
    assert forall|c: Cmd| #[trigger] (u.again)(c) implies (u.entries)(c) is None && !r.who.has(
        c,
    ) by {
        assert((s.again)(c));
    }
    assert forall|c: Cmd, d: Cmd|
        (#[trigger] (u.entries)(c)) is Some && #[trigger] (u.entries)(c)->Some_0.what.deps.contains(
            d,
        ) implies links(u, r.who, (u.entries)(c)->Some_0, d) by {
        assert((s.entries)(c)->Some_0.what.deps.contains(d));
        assert(links(s, r.who, (s.entries)(c)->Some_0, d));
        assert((u.entries)(d) is Some == (s.entries)(d) is Some);
        if (u.entries)(c) != (s.entries)(c) {
            // It executed what the command depends on too.
            let i = Item { cmd: c, what: (u.entries)(c)->Some_0.what };
            let e = r.who.exec;
            assert(voter_ok(cfg, t, l));
            let k = choose|k: int| 0 <= k < e.len() && e[k] == i;
            assert(r.who.rows[k] == i);
            assert(closed(r.who.rows, k));
            let j = choose|j: int| 0 <= j < k && (#[trigger] r.who.rows.take(k)[j]).cmd == d;
            assert(e[j] == r.who.rows[j]);
            assert(runs(e, d));
        }
    }
    let o = choose|o: Seq<Item>| in_line(s, r.who, o);
    assert(in_line(u, r.who, o)) by {
        assert forall|c: Cmd| (#[trigger] (u.entries)(c)) is Some implies o.contains(
            Item { cmd: c, what: (u.entries)(c)->Some_0.what },
        ) by {
            assert((s.entries)(c) is Some);
        }
        assert forall|k: int| r.who.rows.len() <= k < o.len() implies (u.entries)(
            (#[trigger] o[k]).cmd,
        ) is Some || (u.again)(o[k].cmd) by {
            assert((s.entries)(o[k].cmd) is Some || (s.again)(o[k].cmd));
        }
    }
    let excused = choose|excused: spec_fn(Cmd) -> bool| #[trigger]
        board(cfg, t, r, s, excused).left();
    let (a, b) = (board(cfg, t, r, s, excused), board(cfg, t, r, u, excused));
    assert forall|c: Cmd| #[trigger] (a.carried)(c) implies (a.entries)(c) is Some by {
        assert(r.entry(cfg, c, (s.entries)(c)));
    }
    assert forall|c: Cmd| (#[trigger] (b.entries)(c)) is Some == (a.entries)(c) is Some by {
        assert((u.entries)(c) is Some == (s.entries)(c) is Some);
    }
    assert(b == Board { entries: b.entries, ..a });
    lemma_left_alike(a, b);
}

} // verus!
