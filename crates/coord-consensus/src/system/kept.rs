//! Why the order check never drops a command that may have been decided fast.
//!
//! Take an order that the source's leader gave, or can still give. A command of
//! it is firm if the reports or the candidate say of it more than votes, or if
//! it is decided. All that a firm command depends on is firm (`lemma_firm_down`),
//! and one that votes alone speak for was decided fast at the source, so every
//! reporter of the fast set voted for it as it is there
//! (`lemma_firm_placed`).
//!
//! What may have been decided fast has such votes too (`placed`), and with all of
//! those kept it goes after nothing that isn't firm, or that not every
//! reporter holds. The check may find it to fail all the same, on account of a
//! candidate below it that was voted for otherwise than the leader has it
//! (`wrong`). But then that one fails with it (`lemma_wrong_fails`). As a
//! voter's votes go round in no circle, one of those is the first to go.
use super::bind::*;
use super::check::*;
use super::evidence::*;
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;

verus! {

impl Choice {
    /// What the check of it reads.
    pub open spec fn read(self, cfg: Config, t: World, excused: spec_fn(Cmd) -> bool) -> Board {
        board(cfg, t, self.r, self.s, excused)
    }

    /// ... of an order that the source's leader gave or can give.
    pub open spec fn along(self, cfg: Config, t: World, o: Seq<Item>) -> bool {
        self.reads(cfg, t) && evidence(cfg, t) && goes_on_as(self.from(t), o)
    }

    /// The candidate has the command, or some report shows more than votes.
    pub open spec fn has(self, c: Cmd) -> bool {
        self.r.carries(c) || self.r.who.has(c)
    }

    /// Nothing but votes speaks for the command at `k`, and every reporter of
    /// the fast set voted for it as it is there, all on one path.
    pub open spec fn placed(self, cfg: Config, t: World, o: Seq<Item>, k: int) -> bool {
        &&& 0 <= k < o.len()
        &&& self.r.candidate(cfg, o[k].cmd, o[k].what)
        &&& same_path(cfg, self.from(t), self.r, o[k].cmd)
    }

    /// All commands of the order that are.
    pub open spec fn all_placed(self, cfg: Config, t: World, o: Seq<Item>) -> Set<Cmd> {
        cmds(o).to_set().filter(|c: Cmd| self.is_placed(cfg, t, o, c))
    }

    /// The command is.
    pub open spec fn is_placed(self, cfg: Config, t: World, o: Seq<Item>, c: Cmd) -> bool {
        exists|k: int| #[trigger] self.placed(cfg, t, o, k) && o[k].cmd == c
    }

    /// More than votes speaks for the command at `k`.
    pub open spec fn firm(self, cfg: Config, t: World, o: Seq<Item>, k: int) -> bool {
        0 <= k < o.len() && (self.has(o[k].cmd) || grounded(cfg, t, o[k]))
    }

    /// ... for this command.
    pub open spec fn is_firm(self, cfg: Config, t: World, o: Seq<Item>, c: Cmd) -> bool {
        exists|k: int| #[trigger] self.firm(cfg, t, o, k) && o[k].cmd == c
    }

    /// `v` reports from the source, and voted there.
    pub open spec fn voter(self, cfg: Config, t: World, v: Voter) -> bool {
        self.r.voter(cfg, v) && exists|c: Cmd| (#[trigger] (self.from(t).vote)(v, c)) is Some
    }

    /// Every report from the source's fast set has pre-accepted the command.
    pub open spec fn waiting(self, cfg: Config, c: Cmd) -> bool {
        forall|v: Voter| #[trigger] self.r.voter(cfg, v) ==> (self.r.of(v).ph)(c) is Pre
    }
}

/// What is placed is among them.
pub proof fn lemma_all_placed(cfg: Config, t: World, x: Choice, o: Seq<Item>, k: int)
    requires
        x.placed(cfg, t, o, k),
    ensures
        x.all_placed(cfg, t, o).contains(o[k].cmd),
{
    assert(cmds(o)[k] == o[k].cmd);
    assert(cmds(o).contains(o[k].cmd));
    assert(x.is_placed(cfg, t, o, o[k].cmd));
}

/// What a report from the source shows, the selection has or the candidate
/// decided.
proof fn lemma_shown_has(cfg: Config, t: World, x: Choice, v: Voter, c: Cmd)
    requires
        x.reads(cfg, t),
        x.r.q.contains(v),
        x.r.of(v).sync == x.r.source,
        x.r.of(v).shows(cfg.window, c),
    ensures
        x.has(c),
{
    if forgot(x.r.of(v).exec, cfg.window, c) {
        let k = lemma_forgot_known(cfg, t, x, v, c);
    } else {
        assert(x.r.commit_copy(v, c) || x.r.accept_copy(v, c));
    }
}

/// ... So it is with what a reporter accepted there.
proof fn lemma_accepted_has(cfg: Config, t: World, x: Choice, v: Voter, c: Cmd)
    requires
        x.reads(cfg, t),
        x.r.q.contains(v),
        (x.from(t).acc)(c).contains(v),
    ensures
        x.has(c),
{
    lemma_source(cfg, t, x);
    lemma_reports_from(cfg, t, x, v, x.r.source, c);
    lemma_report(cfg, t, x, v);
    assert(report_entry_ok(cfg, t, v, x.r.of(v), c));
    lemma_shown_has(cfg, t, x, v, c);
}

/// What the votes are for that make a command a candidate.
proof fn lemma_candidate(cfg: Config, t: World, x: Choice, c: Cmd, what: What, v: Voter)
    requires
        x.reads(cfg, t),
        evidence(cfg, t),
        x.r.candidate(cfg, c, what),
        x.r.voter(cfg, v),
    ensures
        (x.from(t).vote)(v, c) == Some(what),
        (x.r.of(v).ph)(c) is Pre,
        x.voter(cfg, t, v),
        !x.has(c),
{
    lemma_source(cfg, t, x);
    lemma_report(cfg, t, x, v);
    assert(report_entry_ok(cfg, t, v, x.r.of(v), c));
    assert(reported_vote_ok(cfg, t, x.b, v, c));
}

/// What the ballot has for good is what the order has.
proof fn lemma_as_ordered(cfg: Config, t: World, x: Choice, o: Seq<Item>, k: int, y: Item)
    requires
        x.along(cfg, t, o),
        0 <= k < o.len(),
        fixed(x.from(t), y),
        y.cmd == o[k].cmd,
    ensures
        y == o[k],
{
    lemma_source(cfg, t, x);
    assert(o.contains(o[k]));
    assert(t.possible(x.r.source, o[k]));
    lemma_pinned(cfg, t, x.r.source, o[k], y);
}

/// What the selection has of a command of the order whatever the check says is
/// what the order has.
proof fn lemma_carried_as(cfg: Config, t: World, x: Choice, o: Seq<Item>, k: int)
    requires
        x.along(cfg, t, o),
        0 <= k < o.len(),
        x.r.carries(o[k].cmd),
    ensures
        (x.s.entries)(o[k].cmd) is Some,
        (x.s.entries)(o[k].cmd)->Some_0.what == o[k].what,
{
    let c = o[k].cmd;
    assert(x.r.entry(cfg, c, (x.s.entries)(c)));
    lemma_entry_fixed(cfg, t, x, c);
    lemma_as_ordered(cfg, t, x, o, k, Item { cmd: c, what: (x.s.entries)(c)->Some_0.what });
}

/// What is decided is what the order has.
proof fn lemma_grounded_as(cfg: Config, t: World, x: Choice, o: Seq<Item>, k: int, y: Item)
    requires
        x.along(cfg, t, o),
        0 <= k < o.len(),
        grounded(cfg, t, y),
        y.cmd == o[k].cmd,
    ensures
        y == o[k],
{
    lemma_grounded_decided(cfg, t, y);
    lemma_decided_fixed(cfg, t, x, y);
    lemma_as_ordered(cfg, t, x, o, k, y);
}

/// What the candidate decided is what the order has, and it committed it.
proof fn lemma_known_as(cfg: Config, t: World, x: Choice, o: Seq<Item>, k: int)
    requires
        x.along(cfg, t, o),
        0 <= k < o.len(),
        x.r.who.has(o[k].cmd),
    ensures
        x.r.who.commits(o[k].cmd),
        (x.r.who.rec)(o[k].cmd).what == o[k].what,
        grounded(cfg, t, o[k]),
{
    let l = (cfg.leader)(x.b);
    let c = o[k].cmd;
    lemma_executed_rows(cfg, t, l);
    assert(voter_ok(cfg, t, l));
    assert(record_ok(cfg, t, l, c));
    assert(x.r.who.commits(c)) by {
        if runs(x.r.who.exec, c) {
            assert(runs(x.r.who.rows, c));
        }
    }
    lemma_grounded_as(cfg, t, x, o, k, Item { cmd: c, what: (x.r.who.rec)(c).what });
}

/// With a command of the order the candidate decided all before it.
proof fn lemma_known_down(cfg: Config, t: World, x: Choice, o: Seq<Item>, k: int, j: int)
    requires
        x.along(cfg, t, o),
        0 <= j <= k < o.len(),
        x.r.who.has(o[k].cmd),
    ensures
        x.r.who.has(o[j].cmd),
    decreases k - j,
{
    if j < k {
        let l = (cfg.leader)(x.b);
        lemma_known_as(cfg, t, x, o, k);
        assert(voter_ok(cfg, t, l));
        assert(commits_deps(t, l, o[k].cmd, o[k - 1].cmd));
        assert(linked(o, k));
        lemma_known_down(cfg, t, x, o, k - 1, j);
    }
}

/// With a command of the order all that it depends on is decided.
proof fn lemma_grounded_down(cfg: Config, t: World, x: Choice, o: Seq<Item>, k: int, j: int)
    requires
        x.along(cfg, t, o),
        0 <= k < o.len(),
        0 <= j < o.len(),
        o[k].what.deps.contains(o[j].cmd),
        grounded(cfg, t, o[k]),
    ensures
        grounded(cfg, t, o[j]),
{
    let e = choose|e: Seq<Item>| #[trigger]
        runs_decided(cfg, t, e) && e.len() > 0 && e.last() == o[k];
    let n = e.len() - 1;
    let d = o[j].cmd;
    assert(closed(e, n));
    let i = choose|i: int| 0 <= i < n && (#[trigger] e.take(n)[i]).cmd == d;
    assert(e[i].cmd == d);
    lemma_grounded_in(cfg, t, e, i);
    lemma_grounded_as(cfg, t, x, o, j, e[i]);
}

/// A command is at one place.
pub proof fn lemma_one_place(o: Seq<Item>, j: int, k: int)
    requires
        distinct(o),
        0 <= j < o.len(),
        0 <= k < o.len(),
        o[j].cmd == o[k].cmd,
    ensures
        j == k,
{
    if j < k {
        assert(o[j].cmd != o[k].cmd);
    } else if k < j {
        assert(o[k].cmd != o[j].cmd);
    }
}

/// All that a firm command depends on is firm, and before it.
proof fn lemma_firm_down(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    v: Voter,
    k: int,
    d: Cmd,
) -> (j: int)
    requires
        x.along(cfg, t, o),
        x.voter(cfg, t, v),
        x.firm(cfg, t, o, k),
        o[k].what.deps.contains(d),
    ensures
        0 <= j < k,
        o[j].cmd == d,
        x.firm(cfg, t, o, j),
{
    let c = o[k].cmd;
    assert(closed(o, k));
    let j = choose|j: int| 0 <= j < k && (#[trigger] o.take(k)[j]).cmd == d;
    assert(o[j].cmd == d);
    if x.r.who.has(c) {
        lemma_known_as(cfg, t, x, o, k);
    }
    if x.r.committed(c) {
        let w = choose|w: Voter| #[trigger] x.r.commit_copy(w, c);
        lemma_report(cfg, t, x, w);
        assert(report_entry_ok(cfg, t, w, x.r.of(w), c));
        lemma_grounded_as(cfg, t, x, o, k, Item { cmd: c, what: (x.r.of(w).what)(c) });
    }
    if grounded(cfg, t, o[k]) {
        lemma_grounded_down(cfg, t, x, o, k, j);
    } else {
        lemma_accepted_down(cfg, t, x, o, v, k, d);
    }
    j
}

/// ... So it is with one that was accepted at the source: its acceptor settled
/// what it depends on, or if it is an entry, whoever voted there did.
proof fn lemma_accepted_down(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    v: Voter,
    k: int,
    d: Cmd,
)
    requires
        x.along(cfg, t, o),
        x.voter(cfg, t, v),
        0 <= k < o.len(),
        x.r.accepted(o[k].cmd),
        o[k].what.deps.contains(d),
    ensures
        x.has(d),
{
    let c = o[k].cmd;
    let s = x.from(t);
    let w = choose|w: Voter| #[trigger] x.r.accept_copy(w, c);
    lemma_source(cfg, t, x);
    lemma_report(cfg, t, x, w);
    assert(report_entry_ok(cfg, t, w, x.r.of(w), c));
    if (s.entries)(c) is Some {
        let z = choose|z: Cmd| (#[trigger] (s.vote)(v, z)) is Some;
        lemma_report(cfg, t, x, v);
        assert(reported_voted_ok(cfg, t, x.b, v, z, c));
        lemma_shown_has(cfg, t, x, v, d);
    } else {
        assert(ballot_ok(cfg, t, x.r.source));
        assert(entry_ok(cfg, t, x.r.source, c));
        lemma_as_ordered(cfg, t, x, o, k, Item { cmd: c, what: (s.prop)(c)->Some_0 });
        assert(reported_accepted_ok(cfg, t, x.b, w, c));
        lemma_shown_has(cfg, t, x, w, d);
    }
}

/// Everything before a firm command is firm.
proof fn lemma_firm_below(cfg: Config, t: World, x: Choice, o: Seq<Item>, v: Voter, k: int, j: int)
    requires
        x.along(cfg, t, o),
        x.voter(cfg, t, v),
        x.firm(cfg, t, o, k),
        0 <= j <= k,
    ensures
        x.firm(cfg, t, o, j),
    decreases k - j,
{
    if j < k {
        assert(linked(o, k));
        let i = lemma_firm_down(cfg, t, x, o, v, k, o[k - 1].cmd);
        lemma_one_place(o, i, k - 1);
        lemma_firm_below(cfg, t, x, o, v, k - 1, j);
    }
}

/// A firm command that votes alone speak for was decided fast at the source.
proof fn lemma_firm_placed(cfg: Config, t: World, x: Choice, o: Seq<Item>, v: Voter, k: int)
    requires
        x.along(cfg, t, o),
        x.voter(cfg, t, v),
        x.firm(cfg, t, o, k),
        !x.has(o[k].cmd),
    ensures
        x.placed(cfg, t, o, k),
{
    let src = x.r.source;
    let s = x.from(t);
    let i = o[k];
    lemma_source(cfg, t, x);
    lemma_grounded_decided(cfg, t, i);
    lemma_decided_fixed(cfg, t, x, i);
    lemma_by(cfg, t, src, i);
    lemma_report(cfg, t, x, v);
    if s.holds(i) {
        assert(report_entry_ok(cfg, t, v, x.r.of(v), i.cmd));
        if (s.entries)(i.cmd) is None {
            let a = s.order.take(s.base as int);
            let j = choose|j: int| 0 <= j < a.len() && a[j] == i;
            assert(ballot_ok(cfg, t, src));
            assert(s.order[j] == a[j]);
            assert(s.is_gap(j));
            assert(reported_gap_ok(cfg, t, x.b, v, j));
        }
        lemma_shown_has(cfg, t, x, v, i.cmd);
    }
    if t.chosen_slow(cfg, src, i.cmd) {
        let w = lemma_meet(cfg, (s.acc)(i.cmd), x.r.q);
        lemma_accepted_has(cfg, t, x, w, i.cmd);
    }
    assert(t.chosen_fast(cfg, src, i.cmd));
    let l = (cfg.leader)(src);
    let accepted = (s.acc)(i.cmd).contains(l);
    if accepted && x.r.voter(cfg, l) {
        lemma_accepted_has(cfg, t, x, l, i.cmd);
    }
    assert(t.one_path(cfg, src, i.cmd, !x.r.voter(cfg, l))) by {
        let p = choose|p: int| #[trigger]
            t.all_on(cfg, src, i.cmd, p) && (accepted || (s.path)(l, i.cmd) == p);
        assert(t.all_on(cfg, src, i.cmd, p));
    }
    assert forall|w: Voter| #[trigger] x.r.voter(cfg, w) implies (s.vote)(w, i.cmd) == Some(
        i.what,
    ) by {
        assert((cfg.fast)(src).contains(w));
    }
    lemma_votes_place(cfg, t, x, o, v, k);
}

/// What the reporters voted for as it is in the order is placed.
proof fn lemma_votes_place(cfg: Config, t: World, x: Choice, o: Seq<Item>, v: Voter, k: int)
    requires
        x.along(cfg, t, o),
        x.r.voter(cfg, v),
        0 <= k < o.len(),
        !x.has(o[k].cmd),
        t.one_path(cfg, x.r.source, o[k].cmd, !x.r.voter(cfg, (cfg.leader)(x.r.source))),
        forall|w: Voter| #[trigger]
            x.r.voter(cfg, w) ==> (x.from(t).vote)(w, o[k].cmd) == Some(o[k].what),
    ensures
        x.placed(cfg, t, o, k),
{
    let src = x.r.source;
    let i = o[k];
    let l = (cfg.leader)(src);
    let p = choose|p: int| #[trigger]
        t.all_on(cfg, src, i.cmd, p) && (!x.r.voter(cfg, l) || (x.from(t).path)(l, i.cmd) == p);
    assert forall|w: Voter| #[trigger] x.r.voter(cfg, w) implies (x.r.of(w).vote)(i.cmd) && (x.r.of(
        w,
    ).what)(i.cmd) == i.what && (x.from(t).path)(w, i.cmd) == p by {
        lemma_report(cfg, t, x, w);
        assert(report_entry_ok(cfg, t, w, x.r.of(w), i.cmd));
        if x.r.of(w).shows(cfg.window, i.cmd) {
            lemma_shown_has(cfg, t, x, w, i.cmd);
        }
        assert((cfg.fast)(src).contains(w));
    }
    assert(all_on(cfg, x.from(t), x.r, i.cmd, p));
}

/// Whatever more than votes speaks for is in the order.
proof fn lemma_has_place(cfg: Config, t: World, x: Choice, o: Seq<Item>, a: Cmd) -> (i: int)
    requires
        x.along(cfg, t, o),
        x.has(a),
    ensures
        x.firm(cfg, t, o, i),
        o[i].cmd == a,
{
    let s = x.from(t);
    lemma_source(cfg, t, x);
    let y = if x.r.carries(a) {
        assert(x.r.entry(cfg, a, (x.s.entries)(a)));
        lemma_entry_fixed(cfg, t, x, a);
        Item { cmd: a, what: (x.s.entries)(a)->Some_0.what }
    } else {
        let l = (cfg.leader)(x.b);
        let y = Item { cmd: a, what: (x.r.who.rec)(a).what };
        lemma_executed_rows(cfg, t, l);
        assert(voter_ok(cfg, t, l));
        assert(record_ok(cfg, t, l, a));
        lemma_grounded_decided(cfg, t, y);
        lemma_decided_fixed(cfg, t, x, y);
        y
    };
    let i = if s.led {
        let i = choose|i: int| 0 <= i < s.order.len() && s.order[i] == y;
        assert(o[i] == y);
        i
    } else if s.has_entry(y) {
        assert(runs(o, a));
        choose|i: int| 0 <= i < o.len() && (#[trigger] o[i]).cmd == a
    } else {
        let b = s.order.take(s.base as int);
        let i = choose|i: int| 0 <= i < b.len() && b[i] == y;
        assert(o[i] == b[i]);
        i
    };
    assert(x.firm(cfg, t, o, i));
    i
}

// ---- What the check reads of the order ----
/// The least that the code may find.
pub open spec fn nothing_excused() -> spec_fn(Cmd) -> bool {
    |c: Cmd| false
}

/// The check keeps `kept`, with all that is placed in the order. `v` is one of
/// the reporters whose votes it goes by.
pub open spec fn kept_with(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    kept: Set<Cmd>,
    v: Voter,
) -> bool {
    &&& x.along(cfg, t, o)
    &&& x.all_placed(cfg, t, o).subset_of(kept)
    &&& x.read(cfg, t, nothing_excused()).among(kept)
    &&& x.voter(cfg, t, v)
}

/// A candidate that isn't as the order has it.
pub open spec fn wrong(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    kept: Set<Cmd>,
    c: Cmd,
) -> bool {
    kept.contains(c) && !x.all_placed(cfg, t, o).contains(c)
}

/// A kept candidate is firm only if it is placed.
proof fn lemma_not_firm(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    kept: Set<Cmd>,
    v: Voter,
    c: Cmd,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        wrong(cfg, t, x, o, kept, c),
    ensures
        !x.is_firm(cfg, t, o, c),
{
    let b = x.read(cfg, t, nothing_excused());
    if x.is_firm(cfg, t, o, c) {
        let k = choose|k: int| #[trigger] x.firm(cfg, t, o, k) && o[k].cmd == c;
        let what = choose|what: What| #[trigger] (b.voted)(c, what);
        assert(x.r.candidate(cfg, c, what));
        lemma_firm_placed(cfg, t, x, o, v, k);
        lemma_all_placed(cfg, t, x, o, k);
    }
}

/// What the selection has of a command that is firm or placed is what the order
/// has.
proof fn lemma_leads(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    k: int,
    d: Cmd,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        x.firm(cfg, t, o, k) || x.placed(cfg, t, o, k),
        b.selected(kept, o[k].cmd),
    ensures
        b.leads(kept, o[k].cmd, d) <==> o[k].what.deps.contains(d),
{
    let c = o[k].cmd;
    if x.r.carries(c) {
        lemma_carried_as(cfg, t, x, o, k);
    } else {
        let r = x.read(cfg, t, nothing_excused());
        assert(r.among(kept));
        let what = choose|what: What| #[trigger] (r.voted)(c, what);
        assert(x.r.candidate(cfg, c, what));
        if x.firm(cfg, t, o, k) {
            lemma_firm_placed(cfg, t, x, o, v, k);
        }
        assert((b.voted)(c, o[k].what));
        assert forall|what: What| #[trigger] (b.voted)(c, what) implies what == o[k].what by {
            lemma_candidate(cfg, t, x, c, what, v);
            lemma_candidate(cfg, t, x, c, o[k].what, v);
        }
    }
}

/// All that a firm command goes after is firm, and before it.
proof fn lemma_firm_reach(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    k: int,
    d: Cmd,
    n: nat,
) -> (j: int)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        x.firm(cfg, t, o, k),
        b.reaches(kept, o[k].cmd, d, n),
    ensures
        0 <= j < k,
        o[j].cmd == d,
        x.firm(cfg, t, o, j),
    decreases n,
{
    let i = if n == 0 {
        k
    } else {
        let e = choose|e: Cmd|
            b.reaches(kept, o[k].cmd, e, (n - 1) as nat) && #[trigger] b.leads(kept, e, d);
        lemma_firm_reach(cfg, t, x, o, b, kept, v, k, e, (n - 1) as nat)
    };
    assert(b.leads(kept, o[i].cmd, d));
    lemma_leads(cfg, t, x, o, b, kept, v, i, d);
    lemma_firm_down(cfg, t, x, o, v, i, d)
}

/// All that a candidate goes after is firm, or every reporter holds it.
proof fn lemma_kept_reach(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    c: Cmd,
    d: Cmd,
    n: nat,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        kept.contains(c),
        b.reaches(kept, c, d, n),
    ensures
        x.is_firm(cfg, t, o, d) || x.waiting(cfg, d),
    decreases n,
{
    let e = if n == 0 {
        c
    } else {
        let e = choose|e: Cmd|
            b.reaches(kept, c, e, (n - 1) as nat) && #[trigger] b.leads(kept, e, d);
        lemma_kept_reach(cfg, t, x, o, b, kept, v, c, e, (n - 1) as nat);
        e
    };
    assert(b.leads(kept, e, d));
    if x.is_firm(cfg, t, o, e) || x.r.carries(e) {
        let k = if x.is_firm(cfg, t, o, e) {
            choose|k: int| #[trigger] x.firm(cfg, t, o, k) && o[k].cmd == e
        } else {
            lemma_has_place(cfg, t, x, o, e)
        };
        assert(b.reaches(kept, e, d, 0));
        let j = lemma_firm_reach(cfg, t, x, o, b, kept, v, k, d, 0);
    } else {
        let what = choose|what: What| #[trigger] (b.voted)(e, what) && what.deps.contains(d);
        if x.has(d) {
            let j = lemma_has_place(cfg, t, x, o, d);
        } else {
            assert(x.r.candidate(cfg, e, what));
            assert forall|w: Voter| #[trigger] x.r.voter(cfg, w) implies (x.r.of(w).ph)(
                d,
            ) is Pre by {
                lemma_candidate(cfg, t, x, e, what, w);
                assert(reported_had_ok(cfg, t, x.b, w, e));
                lemma_report(cfg, t, x, w);
                assert((x.from(t).vote)(w, e)->Some_0.deps.contains(d));
                if x.r.of(w).shows(cfg.window, d) {
                    lemma_shown_has(cfg, t, x, w, d);
                }
            }
        }
    }
}

/// A candidate that isn't firm goes after those that aren't in the order of the
/// votes of `v`.
proof fn lemma_votes_reach(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    f: spec_fn(Cmd) -> nat,
    top: nat,
    c: Cmd,
    d: Cmd,
    n: nat,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        ranked_by(x.from(t), v, f, top),
        kept.contains(c),
        kept.contains(d),
        !x.is_firm(cfg, t, o, d),
        b.reaches(kept, c, d, n),
    ensures
        f(d) < f(c),
    decreases n,
{
    let r = x.read(cfg, t, nothing_excused());
    let e = if n == 0 {
        c
    } else {
        choose|e: Cmd| b.reaches(kept, c, e, (n - 1) as nat) && #[trigger] b.leads(kept, e, d)
    };
    assert(b.leads(kept, e, d));
    if x.is_firm(cfg, t, o, e) || x.r.carries(e) {
        let k = if x.is_firm(cfg, t, o, e) {
            choose|k: int| #[trigger] x.firm(cfg, t, o, k) && o[k].cmd == e
        } else {
            lemma_has_place(cfg, t, x, o, e)
        };
        assert(b.reaches(kept, e, d, 0));
        let j = lemma_firm_reach(cfg, t, x, o, b, kept, v, k, d, 0);
    }
    let what = choose|what: What| #[trigger] (b.voted)(e, what) && what.deps.contains(d);
    let other = choose|other: What| #[trigger] (r.voted)(d, other);
    lemma_candidate(cfg, t, x, e, what, v);
    lemma_candidate(cfg, t, x, d, other, v);
    if n > 0 {
        lemma_votes_reach(cfg, t, x, o, b, kept, v, f, top, c, e, (n - 1) as nat);
    }
}

/// So none goes after itself.
proof fn lemma_no_circle(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    c: Cmd,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        kept.contains(c),
    ensures
        !b.before(kept, c, c),
{
    if b.before(kept, c, c) {
        let n = choose|n: nat| #[trigger] b.reaches(kept, c, c, n);
        if x.is_firm(cfg, t, o, c) {
            let k = choose|k: int| #[trigger] x.firm(cfg, t, o, k) && o[k].cmd == c;
            let j = lemma_firm_reach(cfg, t, x, o, b, kept, v, k, c, n);
            lemma_one_place(o, j, k);
        } else {
            assert(ranked(x.from(t), v));
            let (f, top) = choose|f: spec_fn(Cmd) -> nat, top: nat| #[trigger]
                ranked_by(x.from(t), v, f, top);
            lemma_votes_reach(cfg, t, x, o, b, kept, v, f, top, c, c, n);
        }
    }
}

/// What goes before something is before all that goes after it.
pub proof fn lemma_before_on(b: Board, kept: Set<Cmd>, d: Cmd, e: Cmd, c: Cmd)
    requires
        b.before(kept, d, e),
        b.before(kept, e, c),
    ensures
        b.before(kept, d, c),
{
    let n = choose|n: nat| #[trigger] b.reaches(kept, e, d, n);
    let m = choose|m: nat| #[trigger] b.reaches(kept, c, e, m);
    lemma_reaches_on(b, kept, c, e, d, m, n);
}

proof fn lemma_reaches_on(b: Board, kept: Set<Cmd>, c: Cmd, e: Cmd, d: Cmd, m: nat, n: nat)
    requires
        b.reaches(kept, c, e, m),
        b.reaches(kept, e, d, n),
    ensures
        b.reaches(kept, c, d, m + n + 1),
    decreases n,
{
    if n > 0 {
        let g = choose|g: Cmd|
            b.reaches(kept, e, g, (n - 1) as nat) && #[trigger] b.leads(kept, g, d);
        lemma_reaches_on(b, kept, c, e, g, m, (n - 1) as nat);
        assert(b.reaches(kept, c, g, (m + n + 1 - 1) as nat));
    } else {
        assert(b.leads(kept, e, d));
        assert(b.reaches(kept, c, e, (m + n + 1 - 1) as nat));
    }
}

/// With each waiting on the one before, the last goes after the first.
proof fn lemma_goes_after(b: Board, kept: Set<Cmd>, o: Seq<Item>, j: int, k: int)
    requires
        0 <= j < k < o.len(),
        forall|i: int| j < i <= k ==> b.leads(kept, (#[trigger] o[i]).cmd, o[i - 1].cmd),
    ensures
        b.before(kept, o[j].cmd, o[k].cmd),
        b.reaches(kept, o[k].cmd, o[j].cmd, (k - j - 1) as nat),
    decreases k - j,
{
    if j + 1 < k {
        lemma_goes_after(b, kept, o, j + 1, k);
        assert(b.leads(kept, o[j + 1].cmd, o[j + 1 - 1].cmd));
    } else {
        assert(b.leads(kept, o[k].cmd, o[k - 1].cmd));
    }
    assert(b.reaches(kept, o[k].cmd, o[j].cmd, (k - j - 1) as nat));
}

/// The selection has a firm command, or the candidate decided it.
proof fn lemma_firm_selected(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    k: int,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        x.firm(cfg, t, o, k),
    ensures
        b.selected(kept, o[k].cmd) || (b.known)(o[k].cmd),
{
    if !x.has(o[k].cmd) {
        lemma_firm_placed(cfg, t, x, o, v, k);
        lemma_all_placed(cfg, t, x, o, k);
    }
}

/// What the selection has from above goes after what is placed.
proof fn lemma_above(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    k: int,
    i: int,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        x.placed(cfg, t, o, k),
        k < i,
        x.firm(cfg, t, o, i),
    ensures
        b.before(kept, o[k].cmd, o[i].cmd),
{
    assert forall|j: int| k < j <= i implies b.leads(kept, (#[trigger] o[j]).cmd, o[j - 1].cmd) by {
        lemma_firm_below(cfg, t, x, o, v, i, j);
        lemma_firm_selected(cfg, t, x, o, b, kept, v, j);
        if x.r.who.has(o[j].cmd) {
            lemma_known_down(cfg, t, x, o, j, k);
        }
        assert(linked(o, j));
        lemma_leads(cfg, t, x, o, b, kept, v, j, o[j - 1].cmd);
    }
    lemma_goes_after(b, kept, o, k, i);
}

/// With a command that waits on one that the selection proposes again, a firm
/// one is set apart from it: that waits on none.
proof fn lemma_set_apart(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    c: Cmd,
    i: int,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        kept.contains(c),
        x.firm(cfg, t, o, i),
        !b.rests(kept, c),
    ensures
        b.set_apart(kept, o[i].cmd, c),
{
    let d = choose|d: Cmd| #[trigger] b.before(kept, d, c) && !b.selected(kept, d) && !(b.known)(d);
    let n = choose|n: nat| #[trigger] b.reaches(kept, c, d, n);
    lemma_kept_reach(cfg, t, x, o, b, kept, v, c, d, n);
    if x.is_firm(cfg, t, o, d) {
        let j = choose|j: int| #[trigger] x.firm(cfg, t, o, j) && o[j].cmd == d;
        lemma_firm_selected(cfg, t, x, o, b, kept, v, j);
    }
    assert(x.r.q.contains(v) && !((x.r.of(v).ph)(d) is None));
    assert(b.waits(kept, c, d) && (b.waiting)(d));
    assert forall|e: Cmd| #[trigger] b.waits(kept, c, e) implies !b.waits(kept, o[i].cmd, e) by {
        if b.waits(kept, o[i].cmd, e) {
            let n = choose|n: nat| #[trigger] b.reaches(kept, o[i].cmd, e, n);
            let j = lemma_firm_reach(cfg, t, x, o, b, kept, v, i, e, n);
            lemma_firm_selected(cfg, t, x, o, b, kept, v, j);
        }
    }
}

/// The candidate executed the order as far as it has it.
proof fn lemma_rows_down(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    m: int,
    i: int,
    j: int,
) -> (n: int)
    requires
        x.along(cfg, t, o),
        0 <= i < m < o.len(),
        0 <= j < x.r.who.rows.len(),
        x.r.who.rows[j].cmd == o[m].cmd,
    ensures
        0 <= n < j,
        x.r.who.rows[n].cmd == o[i].cmd,
    decreases m,
{
    let rows = x.r.who.rows;
    let d = o[m - 1].cmd;
    assert(voter_ok(cfg, t, (cfg.leader)(x.b)));
    lemma_grounded_in(cfg, t, rows, j);
    lemma_grounded_as(cfg, t, x, o, m, rows[j]);
    assert(linked(o, m));
    assert(closed(rows, j));
    let n = choose|n: int| 0 <= n < j && (#[trigger] rows.take(j)[n]).cmd == d;
    assert(rows[n].cmd == d);
    if i < m - 1 {
        lemma_rows_down(cfg, t, x, o, m - 1, i, n)
    } else {
        n
    }
}

/// With nothing wrong below a placed command, the selection has all before it,
/// down to one that the candidate decided, and with that one all the rest.
proof fn lemma_below(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    k: int,
    j: int,
    i: int,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        0 <= i < j <= k < o.len(),
        x.placed(cfg, t, o, k),
        b.rests(kept, o[k].cmd),
        forall|c: Cmd| #[trigger] wrong(cfg, t, x, o, kept, c) ==> !b.before(kept, c, o[k].cmd),
        j == k || b.before(kept, o[j].cmd, o[k].cmd),
        b.selected(kept, o[j].cmd),
    ensures
        b.before(kept, o[i].cmd, o[k].cmd) || b.long_done(kept, o[i].cmd, o[k].cmd),
    decreases j - i,
{
    let c = o[j].cmd;
    let d = o[j - 1].cmd;
    if x.r.carries(c) {
        let g = lemma_has_place(cfg, t, x, o, c);
        lemma_one_place(o, g, j);
    } else if j < k {
        assert(!wrong(cfg, t, x, o, kept, c));
        assert(x.is_placed(cfg, t, o, c));
        let g = choose|g: int| #[trigger] x.placed(cfg, t, o, g) && o[g].cmd == c;
        lemma_one_place(o, g, j);
    }
    assert(linked(o, j));
    lemma_leads(cfg, t, x, o, b, kept, v, j, d);
    assert(b.reaches(kept, c, d, 0));
    assert(b.before(kept, d, c));
    if j < k {
        lemma_before_on(b, kept, d, c, o[k].cmd);
    }
    if j - 1 > i {
        if b.selected(kept, d) {
            lemma_below(cfg, t, x, o, b, kept, v, k, j - 1, i);
        } else {
            let l = (cfg.leader)(x.b);
            let rows = x.r.who.rows;
            assert((b.known)(d));
            lemma_known_as(cfg, t, x, o, j - 1);
            lemma_report(cfg, t, x, l);
            assert(runs(rows, d)) by {
                if !runs(rows, d) {
                    assert(x.r.who.holds(d));
                    assert(x.r.q.contains(l) && (x.r.of(l).ph)(d).accepted());
                    assert(x.r.held(d));
                    assert(x.r.carried(d));
                }
            }
            let m = choose|m: int| 0 <= m < rows.len() && (#[trigger] rows[m]).cmd == d;
            let n = lemma_rows_down(cfg, t, x, o, j - 1, i, m);
            assert(b.rows[n].cmd == o[i].cmd && b.rows[m].cmd == d);
            assert(b.executed_before(o[i].cmd, d));
        }
    }
}

/// What is placed passes for certain, unless something wrong below it may fail.
proof fn lemma_placed_passes(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    k: int,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        x.placed(cfg, t, o, k),
        forall|c: Cmd| #[trigger]
            wrong(cfg, t, x, o, kept, c) && b.before(kept, c, o[k].cmd) ==> b.passes(
                kept,
                c,
                false,
            ),
    ensures
        b.passes(kept, o[k].cmd, true),
{
    let c = o[k].cmd;
    lemma_all_placed(cfg, t, x, o, k);
    lemma_no_circle(cfg, t, x, o, b, kept, v, c);
    assert forall|a: Cmd| #[trigger] (b.carried)(a) implies b.agrees(kept, a, c, true) by {
        let i = lemma_has_place(cfg, t, x, o, a);
        if i > k {
            lemma_above(cfg, t, x, o, b, kept, v, k, i);
        } else if !b.rests(kept, c) {
            lemma_set_apart(cfg, t, x, o, b, kept, v, c, i);
        } else if exists|e: Cmd| #[trigger] wrong(cfg, t, x, o, kept, e) && b.before(kept, e, c) {
            let e = choose|e: Cmd| #[trigger] wrong(cfg, t, x, o, kept, e) && b.before(kept, e, c);
            lemma_agrees_on(cfg, t, x, o, b, kept, v, i, e, c);
        } else {
            lemma_below(cfg, t, x, o, b, kept, v, k, k, i);
        }
    }
}

/// What says nothing against something wrong says nothing against a command
/// that goes after that.
proof fn lemma_agrees_on(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    v: Voter,
    i: int,
    e: Cmd,
    c: Cmd,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        x.firm(cfg, t, o, i),
        wrong(cfg, t, x, o, kept, e),
        b.before(kept, e, c),
        b.rests(kept, c),
        b.agrees(kept, o[i].cmd, e, false),
    ensures
        b.agrees(kept, o[i].cmd, c, true),
{
    let a = o[i].cmd;
    assert(!b.before(kept, e, a)) by {
        if b.before(kept, e, a) {
            let n = choose|n: nat| #[trigger] b.reaches(kept, a, e, n);
            let j = lemma_firm_reach(cfg, t, x, o, b, kept, v, i, e, n);
            lemma_not_firm(cfg, t, x, o, kept, v, e);
        }
    }
    assert(b.rests(kept, e)) by {
        assert forall|d: Cmd| #[trigger] b.before(kept, d, e) && !b.selected(kept, d) implies (
        b.known)(d) by {
            lemma_before_on(b, kept, d, e, c);
        }
    }
    if b.before(kept, a, e) {
        lemma_before_on(b, kept, a, e, c);
    } else if b.long_done(kept, a, e) {
        let d = choose|d: Cmd| #[trigger] b.before(kept, d, e) && b.executed_before(a, d);
        lemma_before_on(b, kept, d, e, c);
    }
}

/// So with a placed command that fails something wrong below it does.
proof fn lemma_wrong_fails(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    failing: Set<Cmd>,
    v: Voter,
    c: Cmd,
) -> (e: Cmd)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        b.fails(kept, failing),
        failing.contains(c),
        x.all_placed(cfg, t, o).contains(c),
    ensures
        wrong(cfg, t, x, o, kept, e),
        failing.contains(e),
        b.before(kept, e, c),
{
    let k = choose|k: int| #[trigger] x.placed(cfg, t, o, k) && o[k].cmd == c;
    if forall|e: Cmd| #[trigger]
        wrong(cfg, t, x, o, kept, e) && b.before(kept, e, c) ==> b.passes(kept, e, false) {
        lemma_placed_passes(cfg, t, x, o, b, kept, v, k);
    }
    choose|e: Cmd| #[trigger]
        wrong(cfg, t, x, o, kept, e) && b.before(kept, e, c) && !b.passes(kept, e, false)
}

/// Of the wrong ones that fail, the one that `v` voted for first goes after no
/// other that fails.
proof fn lemma_one_settled(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    b: Board,
    kept: Set<Cmd>,
    failing: Set<Cmd>,
    v: Voter,
    f: spec_fn(Cmd) -> nat,
    top: nat,
    e: Cmd,
)
    requires
        kept_with(cfg, t, x, o, kept, v),
        b == x.read(cfg, t, b.excused),
        ranked_by(x.from(t), v, f, top),
        b.fails(kept, failing),
        failing.contains(e),
        wrong(cfg, t, x, o, kept, e),
    ensures
        exists|c: Cmd| b.settled(kept, failing, c),
    decreases f(e),
{
    if !b.settled(kept, failing, e) {
        let c = choose|c: Cmd| #[trigger] failing.contains(c) && c != e && b.before(kept, c, e);
        assert(kept.contains(c));
        let g = if wrong(cfg, t, x, o, kept, c) {
            c
        } else {
            let g = lemma_wrong_fails(cfg, t, x, o, b, kept, failing, v, c);
            lemma_before_on(b, kept, g, c, e);
            g
        };
        lemma_not_firm(cfg, t, x, o, kept, v, g);
        let n = choose|n: nat| #[trigger] b.reaches(kept, e, g, n);
        lemma_votes_reach(cfg, t, x, o, b, kept, v, f, top, e, g, n);
        lemma_one_settled(cfg, t, x, o, b, kept, failing, v, f, top, g);
    }
}

/// So the check drops none of those that are placed.
pub proof fn lemma_never_dropped(
    cfg: Config,
    t: World,
    x: Choice,
    o: Seq<Item>,
    excused: spec_fn(Cmd) -> bool,
)
    requires
        x.along(cfg, t, o),
    ensures
        x.read(cfg, t, excused).never_drops(x.all_placed(cfg, t, o)),
{
    let b = x.read(cfg, t, excused);
    let all = x.all_placed(cfg, t, o);
    assert forall|c: Cmd| #[trigger] all.contains(c) implies (b.alike)(c) by {
        let k = choose|k: int| #[trigger] x.placed(cfg, t, o, k) && o[k].cmd == c;
    }
    assert forall|kept: Set<Cmd>, failing: Set<Cmd>, c: Cmd|
        #![trigger b.fails(kept, failing), all.contains(c)]
        all.subset_of(kept) && b.among(kept) && b.fails(kept, failing) && all.contains(
            c,
        ) implies !b.drops(kept, failing, c) by {
        if failing.contains(c) {
            let k = choose|k: int| #[trigger] x.placed(cfg, t, o, k) && o[k].cmd == c;
            let v = choose|v: Voter| #[trigger] x.r.voter(cfg, v);
            lemma_candidate(cfg, t, x, c, o[k].what, v);
            assert forall|c: Cmd| #[trigger] kept.contains(c) implies exists|what: What| #[trigger]
                (x.read(cfg, t, nothing_excused()).voted)(c, what) by {
                let what = choose|what: What| #[trigger] (b.voted)(c, what);
                assert((x.read(cfg, t, nothing_excused()).voted)(c, what));
            }
            assert(kept_with(cfg, t, x, o, kept, v));
            let e = lemma_wrong_fails(cfg, t, x, o, b, kept, failing, v, c);
            assert(ranked(x.from(t), v));
            let (f, top) = choose|f: spec_fn(Cmd) -> nat, top: nat| #[trigger]
                ranked_by(x.from(t), v, f, top);
            lemma_one_settled(cfg, t, x, o, b, kept, failing, v, f, top, e);
            assert(!b.settled(kept, failing, c));
        }
    }
}

/// What may have been decided fast, and nothing but votes speaks for, is
/// placed.
pub proof fn lemma_real_placed(cfg: Config, t: World, x: Choice, i: Item) -> (k: (Seq<Item>, int))
    requires
        x.reads(cfg, t),
        evidence(cfg, t),
        t.possible(x.r.source, i),
        t.could_fast(cfg, x.r.source, i),
        !x.has(i.cmd),
    ensures
        x.along(cfg, t, k.0),
        x.placed(cfg, t, k.0, k.1),
        k.0[k.1] == i,
{
    let src = x.r.source;
    let s = x.from(t);
    let c = i.cmd;
    let l = (cfg.leader)(src);
    lemma_source(cfg, t, x);
    let can = t.may(src, c, l);
    assert(!can || !x.r.q.contains(l)) by {
        if can && x.r.q.contains(l) {
            lemma_report(cfg, t, x, l);
            if (s.acc)(c).contains(l) {
                lemma_accepted_has(cfg, t, x, l, c);
            } else {
                lemma_reports_from(cfg, t, x, l, src, c);
                assert(report_entry_ok(cfg, t, l, x.r.of(l), c));
                lemma_shown_has(cfg, t, x, l, c);
            }
        }
    }
    assert forall|v: Voter| x.r.q.contains(v) && #[trigger] (cfg.fast)(src).contains(v) implies (
    s.vote)(v, c) == Some(i.what) && x.r.voter(cfg, v) by {
        assert(v != l ==> t.may_vote(src, i, v));
        lemma_report(cfg, t, x, v);
        lemma_reports_from(cfg, t, x, v, src, c);
    }
    assert(t.one_path(cfg, src, c, !x.r.voter(cfg, l))) by {
        let p = choose|p: int| #[trigger] t.all_on(cfg, src, c, p) && (can || (s.path)(l, c) == p);
        assert(t.all_on(cfg, src, c, p));
    }
    let w = lemma_meet(cfg, (cfg.fast)(src), x.r.q);
    assert(x.r.voter(cfg, w));
    lemma_report(cfg, t, x, w);
    assert(report_entry_ok(cfg, t, w, x.r.of(w), c));
    if (s.entries)(c) is Some {
        lemma_shown_has(cfg, t, x, w, c);
    }
    let o = choose|o: Seq<Item>| #[trigger] goes_on_as(s, o) && o.contains(i);
    let k = choose|k: int| 0 <= k < o.len() && o[k] == i;
    lemma_votes_place(cfg, t, x, o, w, k);
    (o, k)
}

/// The order check keeps what may have been decided fast.
pub proof fn lemma_check_keeps(cfg: Config, t: World, x: Choice, excused: spec_fn(Cmd) -> bool)
    requires
        x.reads(cfg, t),
        evidence(cfg, t),
        x.read(cfg, t, excused).left(),
    ensures
        keeps(cfg, t, x.r, x.s),
        keeps_no_gap(t, x.r, x.s),
{
    let src = x.r.source;
    let s = x.from(t);
    lemma_source(cfg, t, x);
    assert forall|i: Item| #[trigger]
        t.possible(src, i) && t.could_fast(cfg, src, i) implies x.r.who.has(i.cmd) || (x.s.entries)(
        i.cmd,
    ) is Some && (x.s.entries)(i.cmd)->Some_0.what == i.what by {
        let c = i.cmd;
        assert(x.r.entry(cfg, c, (x.s.entries)(c)));
        if x.r.carries(c) {
            lemma_entry_fixed(cfg, t, x, c);
            lemma_pinned(cfg, t, src, i, Item { cmd: c, what: (x.s.entries)(c)->Some_0.what });
        } else if !x.r.who.has(c) {
            let (o, k) = lemma_real_placed(cfg, t, x, i);
            lemma_never_dropped(cfg, t, x, o, excused);
            lemma_all_placed(cfg, t, x, o, k);
            assert((x.s.entries)(c) is Some);
            let w = choose|v: Voter| #[trigger] x.r.voter(cfg, v);
            assert((x.s.entries)(c)->Some_0.what == i.what);
        }
    }
    assert forall|c: Cmd| (#[trigger] (x.s.entries)(c)) is Some && !x.r.carries(c) implies !runs(
        s.order.take(s.base as int),
        c,
    ) by {
        assert(x.r.entry(cfg, c, (x.s.entries)(c)));
        let w = choose|v: Voter| #[trigger] x.r.voter(cfg, v);
        lemma_report(cfg, t, x, w);
        assert(reported_vote_ok(cfg, t, x.b, w, c));
    }
}

} // verus!
