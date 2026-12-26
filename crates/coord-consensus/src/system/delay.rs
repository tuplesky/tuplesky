//! What the others do meanwhile takes no step from a voter: whatever it could
//! do before, it can do after, with the same result for itself.
use super::check::*;
use super::evidence::*;
use super::frame::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use super::select::*;
use super::stored::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// What `v` reads of the ballot, `s` before and `r` after others went on: its
/// selection is still there, and a ballot that it leads (`mine`) is as it left
/// it.
pub open spec fn sees_ballot(s: BallotState, r: BallotState, v: Voter, mine: bool) -> bool {
    &&& s.bound ==> r.bound && r.selection() == s.selection()
    &&& mine ==> {
        &&& r.bound == s.bound && r.selection() == s.selection()
        &&& r.led == s.led && r.deposed == s.deposed && r.tail == s.tail && r.prop == s.prop
        &&& r.order == s.order && r.base == s.base
        &&& forall|x: Voter| (#[trigger] (s.report)(x)) is Some ==> (r.report)(x) == (s.report)(x)
        &&& (r.report)(v) == (s.report)(v)
    }
}

/// [`sees_ballot`] at `b`.
pub open spec fn sees_at(cfg: Config, v: Voter, t: World, u: World, b: Ballot) -> bool {
    &&& sees_ballot(t.b(b), u.b(b), v, (cfg.leader)(b) == v)
    &&& own_at(v, t, u, b)
}

/// What others did while `v` waited: `u` is `t` with more of it, and nothing of
/// what `v` alone writes has changed.
pub open spec fn sees(cfg: Config, v: Voter, t: World, u: World) -> bool {
    &&& sound(cfg, t)
    &&& sound(cfg, u)
    &&& grows(t, u)
    &&& u.v(v) == t.v(v)
    &&& forall|x: Voter| (#[trigger] t.v(x)).exec.is_prefix_of(u.v(x).exec)
    &&& forall|b: Ballot| #[trigger] sees_at(cfg, v, t, u, b)
}

/// A step of another voter.
pub proof fn lemma_others_go_on(cfg: Config, t: World, u: World, k: Step, v: Voter)
    requires
        sound(cfg, t),
        step(cfg, t, u, k),
        owner(cfg, k) != v,
    ensures
        sees(cfg, v, t, u),
{
    theorem_step_keeps(cfg, t, u, k);
    assert forall|b: Ballot| #[trigger] sees_at(cfg, v, t, u, b) by {
        assert(ballot_ok(cfg, t, b));
        assert(grows_ballot(t, u, b));
        assert forall|x: Voter|
            (#[trigger] (t.b(b).report)(x)) is Some && (cfg.leader)(b) == v implies (u.b(b).report)(
            x,
        ) == (t.b(b).report)(x) by {
            assert(report_ok(cfg, t, b, x));
        }
    }
}

/// The step can be taken as well after the others went on, and what it leads
/// to is again the same to `v`.
pub proof fn lemma_step_after(cfg: Config, v: Voter, t: World, u: World, k: Step)
    requires
        sees(cfg, v, t, u),
        can(cfg, t, redone(t, k)),
        owner(cfg, k) == v,
        !(k is Restart),
    ensures
        can(cfg, u, redone(u, k)),
        sees(cfg, v, after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k))),
{
    let j = redone(t, k);
    let i = redone(u, k);
    lemma_can_after(cfg, v, t, u, k);
    lemma_own_after(cfg, v, t, u, k);
    let (n, m) = (after(cfg, t, j), after(cfg, u, i));
    theorem_step_keeps(cfg, t, n, j);
    theorem_step_keeps(cfg, u, m, i);
    assert forall|x: Voter| (#[trigger] n.v(x)).exec.is_prefix_of(m.v(x).exec) by {
        if x != v {
            assert(t.v(x).exec.is_prefix_of(u.v(x).exec));
        }
    }
    assert forall|b: Ballot| #[trigger] sees_at(cfg, v, n, m, b) by {
        lemma_ballot_after(cfg, v, t, u, k, b);
    }
    assert forall|b: Ballot| #[trigger] own_at(v, t, u, b) by {
        assert(sees_at(cfg, v, t, u, b));
    }
    lemma_others_grow(cfg, v, t, u, k);
    assert forall|b: Ballot| #[trigger] grows_ballot(n, m, b) by {
        assert(sees_at(cfg, v, t, u, b));
        lemma_ballot_grows_on(cfg, v, t, u, k, b);
    }
}

/// What `v` did at the ballot is the same in both.
pub open spec fn own_at(v: Voter, t: World, u: World, b: Ballot) -> bool {
    &&& forall|c: Cmd| #[trigger] (u.b(b).acc)(c).contains(v) == (t.b(b).acc)(c).contains(v)
    &&& forall|c: Cmd| #[trigger] (u.b(b).vote)(v, c) == (t.b(b).vote)(v, c)
    &&& forall|c: Cmd| #[trigger] (u.b(b).path)(v, c) == (t.b(b).path)(v, c)
}

/// ... What the others did is still only more: their promises, acceptances and
/// votes.
pub proof fn lemma_others_grow(cfg: Config, v: Voter, t: World, u: World, k: Step)
    requires
        sound(cfg, t),
        grows(t, u),
        u.v(v) == t.v(v),
        forall|b: Ballot| #[trigger] own_at(v, t, u, b),
        can(cfg, t, redone(t, k)),
        can(cfg, u, redone(u, k)),
        owner(cfg, k) == v,
        !(k is Restart),
        after(cfg, u, redone(u, k)).v(v) == after(cfg, t, redone(t, k)).v(v),
    ensures
        ({
            let (n, m) = (after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)));
            &&& forall|x: Voter| #[trigger] grows_voter(n, m, x)
            &&& forall|b: Ballot, c: Cmd| #[trigger] grows_acc(n, m, b, c)
            &&& forall|b: Ballot, x: Voter, c: Cmd| #[trigger] grows_vote(n, m, b, x, c)
            &&& forall|b: Ballot| #[trigger] own_at(v, n, m, b)
        }),
{
    let (n, m) = (after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)));
    assert forall|b: Ballot| #[trigger] own_at(v, n, m, b) by {
        assert(own_at(v, t, u, b));
        lemma_own_at(cfg, v, t, u, k, b);
    }
    assert forall|x: Voter| #[trigger] grows_voter(n, m, x) by {
        assert(grows_voter(t, u, x));
    }
    assert forall|b: Ballot, c: Cmd| #[trigger] grows_acc(n, m, b, c) by {
        lemma_acc_grows(cfg, v, t, u, k, b, c);
    }
    assert forall|b: Ballot, x: Voter, c: Cmd| #[trigger] grows_vote(n, m, b, x, c) by {
        lemma_votes_grow(cfg, v, t, u, k, b, x, c);
    }
}

/// ... acceptances,
proof fn lemma_acc_grows(cfg: Config, v: Voter, t: World, u: World, k: Step, b: Ballot, c: Cmd)
    requires
        sound(cfg, t),
        grows(t, u),
        u.v(v) == t.v(v),
        own_at(v, t, u, b),
        can(cfg, t, redone(t, k)),
        can(cfg, u, redone(u, k)),
        owner(cfg, k) == v,
        !(k is Restart),
        after(cfg, u, redone(u, k)).v(v) == after(cfg, t, redone(t, k)).v(v),
    ensures
        grows_acc(after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)), b, c),
{
    let (n, m) = (after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)));
    lemma_own_at(cfg, v, t, u, k, b);
    assert(grows_acc(t, u, b, c));
    assert(ballot_ok(cfg, t, b));
    assert(own_at(v, n, m, b));
    assert((m.b(b).acc)(c).contains(v) == (n.b(b).acc)(c).contains(v));
    assert forall|x: Voter| #[trigger]
        (m.b(b).acc)(c).contains(x) && !(n.b(b).acc)(c).contains(x) implies n.may(b, c, x) by {
        assert((u.b(b).acc)(c).contains(x) && !(t.b(b).acc)(c).contains(x));
        assert(t.may(b, c, x));
    }
    assert forall|x: Voter| #[trigger] (n.b(b).acc)(c).contains(x) implies (m.b(b).acc)(c).contains(
        x,
    ) by {
        if x != v {
            assert((t.b(b).acc)(c).contains(x));
        }
    }
}

/// ... and votes.
proof fn lemma_votes_grow(
    cfg: Config,
    v: Voter,
    t: World,
    u: World,
    k: Step,
    b: Ballot,
    x: Voter,
    c: Cmd,
)
    requires
        sound(cfg, t),
        grows(t, u),
        u.v(v) == t.v(v),
        own_at(v, t, u, b),
        can(cfg, t, redone(t, k)),
        can(cfg, u, redone(u, k)),
        owner(cfg, k) == v,
        !(k is Restart),
        after(cfg, u, redone(u, k)).v(v) == after(cfg, t, redone(t, k)).v(v),
    ensures
        grows_vote(after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)), b, x, c),
{
    let (n, m) = (after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)));
    lemma_own_at(cfg, v, t, u, k, b);
    assert(grows_vote(t, u, b, x, c));
    assert(own_at(v, n, m, b));
    assert((m.b(b).vote)(v, c) == (n.b(b).vote)(v, c));
    assert((m.b(b).path)(v, c) == (n.b(b).path)(v, c));
}

/// ... and their ballots.
pub proof fn lemma_ballot_grows_on(cfg: Config, v: Voter, t: World, u: World, k: Step, b: Ballot)
    requires
        sound(cfg, t),
        grows(t, u),
        u.v(v) == t.v(v),
        sees_at(cfg, v, t, u, b),
        can(cfg, t, redone(t, k)),
        can(cfg, u, redone(u, k)),
        owner(cfg, k) == v,
        !(k is Restart),
    ensures
        grows_ballot(after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)), b),
{
    let (n, m) = (after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)));
    assert(grows_ballot(t, u, b));
    lemma_ballot_after(cfg, v, t, u, k, b);
    theorem_step_keeps(cfg, t, n, redone(t, k));
    assert(ballot_ok(cfg, n, b));
    if (cfg.leader)(b) != v {
        assert(same_selection(t.b(b), n.b(b)));
        assert(same_selection(u.b(b), m.b(b)));
    }
    if m.b(b).entries != n.b(b).entries {
        assert(u.b(b).entries != t.b(b).entries);
        assert forall|x: Voter| (#[trigger] m.v(x)).sync != b by {
            assert(u.v(x).sync != b);
            assert(voter_ok(cfg, n, v));
        }
    }
}

/// ... `v` is the same after it.
proof fn lemma_own_after(cfg: Config, v: Voter, t: World, u: World, k: Step)
    requires
        sees(cfg, v, t, u),
        can(cfg, t, redone(t, k)),
        owner(cfg, k) == v,
    ensures
        after(cfg, u, redone(u, k)).v(v) == after(cfg, t, redone(t, k)).v(v),
{
    match k {
        Step::Accept { b, .. } => {
            assert(grows_ballot(t, u, b));
        },
        Step::Learn { .. } => {
            assert(grows_ballot(t, u, t.v(v).sync));
        },
        Step::Install { b, .. } => {
            assert(sees_at(cfg, v, t, u, b));
        },
        Step::CatchUp { from, .. } => {
            assert(t.v(from).exec.is_prefix_of(u.v(from).exec));
        },
        _ => {},
    }
}

/// ... So is what `v` reads of a ballot.
proof fn lemma_ballot_after(cfg: Config, v: Voter, t: World, u: World, k: Step, b: Ballot)
    requires
        u.v(v) == t.v(v),
        sees_at(cfg, v, t, u, b),
        can(cfg, t, redone(t, k)),
        can(cfg, u, redone(u, k)),
        owner(cfg, k) == v,
        !(k is Restart),
    ensures
        sees_at(cfg, v, after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)), b),
{
    let (n, m) = (after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)));
    lemma_own_at(cfg, v, t, u, k, b);
    assert(sees_ballot(n.b(b), m.b(b), v, (cfg.leader)(b) == v));
}

/// ... What `v` did at a ballot is the same.
proof fn lemma_own_at(cfg: Config, v: Voter, t: World, u: World, k: Step, b: Ballot)
    requires
        u.v(v) == t.v(v),
        own_at(v, t, u, b),
        owner(cfg, k) == v,
        !(k is Restart),
    ensures
        own_at(v, after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)), b),
{
    let (n, m) = (after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)));
    assert forall|c: Cmd| #[trigger] (m.b(b).acc)(c).contains(v) == (n.b(b).acc)(c).contains(v) by {
        assert((u.b(b).acc)(c).contains(v) == (t.b(b).acc)(c).contains(v));
    }
    assert forall|c: Cmd| #[trigger] (m.b(b).vote)(v, c) == (n.b(b).vote)(v, c) by {
        assert((u.b(b).vote)(v, c) == (t.b(b).vote)(v, c));
    }
    assert forall|c: Cmd| #[trigger] (m.b(b).path)(v, c) == (n.b(b).path)(v, c) by {
        assert((u.b(b).path)(v, c) == (t.b(b).path)(v, c));
    }
}

/// ... It can be taken.
pub proof fn lemma_can_after(cfg: Config, v: Voter, t: World, u: World, k: Step)
    requires
        sees(cfg, v, t, u),
        can(cfg, t, redone(t, k)),
        owner(cfg, k) == v,
        !(k is Restart),
    ensures
        can(cfg, u, redone(u, k)),
{
    match k {
        Step::Learn { c, .. } => {
            let b = t.v(v).sync;
            assert(sees_at(cfg, v, t, u, b));
            lemma_voters_accept(cfg, u);
            assert((t.b(b).prop)(c) is Some);
            lemma_chosen_stays(cfg, t, u, b, c);
        },
        Step::Select { b, q, source, s } => {
            assert(sees_at(cfg, v, t, u, b));
            lemma_selects_after(cfg, v, t, u, b, q, source, s);
        },
        Step::Accept { b, .. } => {
            assert(grows_ballot(t, u, b));
            assert(sees_at(cfg, v, t, u, b));
            assert(ballot_ok(cfg, t, b));
        },
        Step::CatchUp { from, .. } => {
            assert(t.v(from).exec.is_prefix_of(u.v(from).exec));
        },
        Step::Execute { .. } => {
            assert(can(cfg, u, redone(u, k)));
        },
        Step::InstallEntry { .. } => {
            assert(can(cfg, u, redone(u, k)));
        },
        Step::PreAccept { b, .. } => {
            assert(sees_at(cfg, v, t, u, b));
            assert(can(cfg, u, redone(u, k)));
        },
        Step::Propose { b, .. }
        | Step::Promise { b, .. }
        | Step::Late { b, .. }
        | Step::Install { b, .. } => {
            assert(sees_at(cfg, v, t, u, b));
        },
        _ => {},
    }
}

/// The reports that a candidate read say the same.
pub proof fn lemma_selects_after(
    cfg: Config,
    v: Voter,
    t: World,
    u: World,
    b: Ballot,
    q: Set<Voter>,
    source: Ballot,
    s: Selection,
)
    requires
        sound(cfg, t),
        sound(cfg, u),
        grows(t, u),
        sees_at(cfg, v, t, u, b),
        u.v(v) == t.v(v),
        v == (cfg.leader)(b),
        can(cfg, t, Step::Select { b, q, source, s }),
    ensures
        can(cfg, u, Step::Select { b, q, source, s }),
{
    let r = Reading { reports: t.b(b).report, q, source, who: t.v(v) };
    let p = Reading { reports: u.b(b).report, q, source, who: u.v(v) };
    assert(sees_at(cfg, v, t, u, b));
    assert(r.is_source());
    assert forall|x: Voter| q.contains(x) implies #[trigger] p.of(x) == r.of(x) && (p.reports)(
        x,
    ) is Some by {
        assert((t.b(b).report)(x) is Some);
    }
    assert(p.is_source()) by {
        let x = choose|x: Voter| #[trigger] r.q.contains(x) && r.of(x).sync == r.source;
        assert(p.q.contains(x) && p.of(x).sync == p.source);
    }
    assert forall|x: Voter, c: Cmd| #[trigger] p.commit_copy(x, c) == r.commit_copy(x, c) by {}
    assert forall|x: Voter, c: Cmd| #[trigger] p.accept_copy(x, c) == r.accept_copy(x, c) by {}
    assert forall|c: Cmd| #[trigger] p.held(c) == r.held(c) by {
        if r.held(c) {
            let x = choose|x: Voter| #[trigger] r.q.contains(x) && !((r.of(x).ph)(c) is None);
            assert(p.q.contains(x) && !((p.of(x).ph)(c) is None));
        }
        if p.held(c) {
            let x = choose|x: Voter| #[trigger] p.q.contains(x) && !((p.of(x).ph)(c) is None);
            assert(r.q.contains(x) && !((r.of(x).ph)(c) is None));
        }
    }
    assert forall|c: Cmd| #[trigger] p.committed(c) == r.committed(c) by {
        if r.committed(c) {
            let x = choose|x: Voter| #[trigger] r.commit_copy(x, c);
            assert(p.commit_copy(x, c));
        }
        if p.committed(c) {
            let x = choose|x: Voter| #[trigger] p.commit_copy(x, c);
            assert(r.commit_copy(x, c));
        }
    }
    assert forall|c: Cmd| #[trigger] p.accepted(c) == r.accepted(c) by {
        if r.accepted(c) {
            let x = choose|x: Voter| #[trigger] r.accept_copy(x, c);
            assert(p.accept_copy(x, c));
        }
        if p.accepted(c) {
            let x = choose|x: Voter| #[trigger] p.accept_copy(x, c);
            assert(r.accept_copy(x, c));
        }
    }
    assert forall|c: Cmd| p.entry(cfg, c, #[trigger] (s.entries)(c)) by {
        assert(r.entry(cfg, c, (s.entries)(c)));
        if (s.entries)(c) is Some {
            let e = (s.entries)(c)->Some_0;
            if r.committed(c) {
                let x = choose|x: Voter| #[trigger]
                    r.commit_copy(x, c) && (r.of(x).what)(c) == e.what;
                assert(p.commit_copy(x, c) && (p.of(x).what)(c) == e.what);
            } else if r.accepted(c) {
                let x = choose|x: Voter| #[trigger]
                    r.accept_copy(x, c) && (r.of(x).what)(c) == e.what;
                assert(p.accept_copy(x, c) && (p.of(x).what)(c) == e.what);
            } else if !r.carried(c) {
                lemma_votes_after(cfg, r, p, c, e.what);
            }
        }
    }
    assert(selects(cfg, p, s));
    lemma_checked_after(cfg, t, u, b, r, p, s);
}

/// The votes that it read are the same.
proof fn lemma_votes_after(cfg: Config, r: Reading, p: Reading, c: Cmd, what: What)
    requires
        p.q == r.q && p.source == r.source,
        forall|x: Voter| #[trigger] r.q.contains(x) ==> p.of(x) == r.of(x),
        r.voted(cfg, c, what),
    ensures
        p.voted(cfg, c, what),
{
    let x = choose|x: Voter| #[trigger] r.voter(cfg, x);
    assert(p.voter(cfg, x));
    assert forall|x: Voter| #[trigger] p.voter(cfg, x) implies (p.of(x).vote)(c) && (p.of(x).what)(
        c,
    ) == what by {
        assert(r.voter(cfg, x));
    }
}

/// So are their paths.
proof fn lemma_alike_after(
    cfg: Config,
    r: Reading,
    p: Reading,
    a: BallotState,
    b: BallotState,
    c: Cmd,
)
    requires
        forall|x: Voter| #[trigger] p.voter(cfg, x) == r.voter(cfg, x),
        forall|x: Voter| #[trigger]
            r.voter(cfg, x) ==> (b.vote)(x, c) == (a.vote)(x, c) && (b.path)(x, c) == (a.path)(
                x,
                c,
            ),
        forall|what: What| #[trigger] p.candidate(cfg, c, what) == r.candidate(cfg, c, what),
        r.candidates(cfg, c) && same_path(cfg, a, r, c),
    ensures
        p.candidates(cfg, c) && same_path(cfg, b, p, c),
{
    let what = choose|what: What| #[trigger] r.candidate(cfg, c, what);
    assert(p.candidate(cfg, c, what));
    let path = choose|path: int| #[trigger] all_on(cfg, a, r, c, path);
    assert(all_on(cfg, b, p, c, path)) by {
        assert forall|x: Voter| #[trigger] p.voter(cfg, x) implies (b.vote)(x, c) is Some && (
        b.path)(x, c) == path by {
            assert(r.voter(cfg, x));
        }
    }
}

/// The order check read the same: its reporters voted for nothing at the
/// source since they reported.
proof fn lemma_checked_after(
    cfg: Config,
    t: World,
    u: World,
    b: Ballot,
    r: Reading,
    p: Reading,
    s: Selection,
)
    requires
        sound(cfg, t),
        sound(cfg, u),
        grows(t, u),
        checked(cfg, t, b, r, s),
        r.reports == t.b(b).report,
        r.is_source(),
        p.source == r.source,
        p.who == r.who,
        p.q == r.q,
        forall|x: Voter| #[trigger] r.q.contains(x) ==> p.of(x) == r.of(x),
        forall|c: Cmd| #[trigger] p.carries(c) == r.carries(c),
        forall|c: Cmd| #[trigger] p.held(c) == r.held(c),
    ensures
        checked(cfg, u, b, p, s),
{
    let src = r.source;
    if t.over(cfg, b) {
        lemma_voters_accept(cfg, u);
        lemma_grows(cfg, t, u);
        return;
    }
    let excused = choose|excused: spec_fn(Cmd) -> bool| #[trigger]
        board(cfg, t, r, s, excused).left();
    let (m, n) = (board(cfg, t, r, s, excused), board(cfg, u, p, s, excused));
    lemma_voters_accept(cfg, u);
    lemma_grows(cfg, t, u);
    assert forall|x: Voter| #[trigger] p.voter(cfg, x) == r.voter(cfg, x) by {}
    assert forall|x: Voter, c: Cmd| #[trigger] r.voter(cfg, x) implies (u.b(src).vote)(x, c) == (
    #[trigger] (t.b(src).vote)(x, c)) && (u.b(src).path)(x, c) == (t.b(src).path)(x, c) by {
        assert(report_ok(cfg, t, b, x));
        assert(grows_vote(t, u, src, x, c));
    }
    assert forall|c: Cmd, what: What| #[trigger]
        p.candidate(cfg, c, what) == r.candidate(cfg, c, what) by {
        if r.voted(cfg, c, what) {
            lemma_votes_after(cfg, r, p, c, what);
        }
        if p.voted(cfg, c, what) {
            lemma_votes_after(cfg, p, r, c, what);
        }
    }
    assert forall|c: Cmd| #[trigger] (m.alike)(c) == (n.alike)(c) by {
        assert forall|x: Voter| #[trigger] r.voter(cfg, x) implies (u.b(src).vote)(x, c) == (t.b(
            src,
        ).vote)(x, c) && (u.b(src).path)(x, c) == (t.b(src).path)(x, c) by {}
        if (m.alike)(c) {
            lemma_alike_after(cfg, r, p, t.b(src), u.b(src), c);
        }
        if (n.alike)(c) {
            lemma_alike_after(cfg, p, r, u.b(src), t.b(src), c);
        }
    }
    assert forall|c: Cmd| #[trigger] (m.waiting)(c) == (n.waiting)(c) by {
        assert forall|x: Voter| #[trigger] r.voter(cfg, x) implies p.of(x) == r.of(x) && p.voter(
            cfg,
            x,
        ) by {}
        assert forall|x: Voter| #[trigger] p.voter(cfg, x) implies p.of(x) == r.of(x) && r.voter(
            cfg,
            x,
        ) by {}
    }
    assert(m.waiting =~= n.waiting);
    assert(m.voted =~= n.voted);
    assert(m.alike =~= n.alike);
    assert(m.carried =~= n.carried);
    assert(m.held =~= n.held);
    assert(m.known =~= n.known);
    assert(m == n);
}

/// A queue can still be written after the others went on, and leads to the
/// same for `v`.
pub proof fn lemma_queue_after(cfg: Config, v: Voter, t: World, u: World, q: Seq<Step>)
    requires
        sees(cfg, v, t, u),
        runnable(cfg, t, q),
        owned(cfg, v, q),
    ensures
        runnable(cfg, u, q),
        sees(cfg, v, ahead(cfg, t, q), ahead(cfg, u, q)),
    decreases q.len(),
{
    if q.len() > 0 {
        lemma_step_after(cfg, v, t, u, q[0]);
        lemma_queue_after(
            cfg,
            v,
            after(cfg, t, redone(t, q[0])),
            after(cfg, u, redone(u, q[0])),
            q.skip(1),
        );
    }
}

/// The steps in a voter's queue are its own.
pub open spec fn owned(cfg: Config, v: Voter, q: Seq<Step>) -> bool {
    forall|i: int| 0 <= i < q.len() ==> owner(cfg, #[trigger] q[i]) == v && !(q[i] is Restart)
}

} // verus!
