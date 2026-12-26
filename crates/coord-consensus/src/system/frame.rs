//! What a step leaves as it was, and which parts of the invariant that keeps.
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// What a step is given to prove the invariant with.
pub open spec fn goes_on(cfg: Config, t: World, u: World) -> bool {
    &&& inv(cfg, t)
    &&& grows(t, u)
    &&& voters_accept(cfg, u)
}

/// All of the ballot but its reports, acceptances and votes is as it was.
pub open spec fn same_selection(s: BallotState, r: BallotState) -> bool {
    &&& r.bound == s.bound && r.entries == s.entries && r.again == s.again && r.led == s.led
    &&& r.prop == s.prop && r.order == s.order && r.base == s.base && r.tail == s.tail
}

/// What the ballot is bound to is as it was.
pub open spec fn same_base(s: BallotState, r: BallotState) -> bool {
    &&& r.bound == s.bound && r.entries == s.entries && r.again == s.again && r.base == s.base
    &&& r.order.take(r.base as int) == s.order.take(s.base as int)
}

/// The majority that promised a ballot still does.
pub proof fn lemma_quorate(cfg: Config, t: World, u: World, b: Ballot)
    requires
        inv(cfg, t),
        grows(t, u),
        t.b(b).bound,
    ensures
        b > 0 ==> exists|q: Set<Voter>| #[trigger] cfg.majority(q) && promised_by(u, b, q),
{
    if b > 0 {
        assert(ballot_ok(cfg, t, b));
        let q = choose|q: Set<Voter>| #[trigger] cfg.majority(q) && promised_by(t, b, q);
        assert forall|v: Voter| #[trigger] q.contains(v) implies b <= u.v(v).prom by {
            assert(grows_voter(t, u, v));
        }
        assert(promised_by(u, b, q));
    }
}

/// A ballot that is as it was keeps its part of the invariant.
pub proof fn lemma_same_ballot(cfg: Config, t: World, u: World, b: Ballot)
    requires
        goes_on(cfg, t, u),
        same_selection(t.b(b), u.b(b)),
        !t.b(b).bound ==> u.b(b).acc == t.b(b).acc && u.b(b).vote == t.b(b).vote && u.b(b).path
            == t.b(b).path && u.b(b).deposed == t.b(b).deposed,
    ensures
        ballot_ok(cfg, u, b),
{
    lemma_grows(cfg, t, u);
    assert(ballot_ok(cfg, t, b));
    let (s, r) = (t.b(b), u.b(b));
    if s.bound {
        lemma_quorate(cfg, t, u, b);
        assert forall|c: Cmd| #[trigger] entry_ok(cfg, u, b, c) by {
            assert(entry_ok(cfg, t, b, c));
        }
        if tidy(s) {
            assert forall|k: int| 0 <= k < r.order.len() implies #[trigger] item_ok(r, k) by {
                assert(item_ok(s, k));
                assert(r.is_gap(k) == s.is_gap(k));
            }
        }
    }
}

/// Two ballots agree still, whichever the step.
pub proof fn lemma_pairs(cfg: Config, t: World, u: World)
    requires
        goes_on(cfg, t, u),
        forall|b: Ballot| #[trigger] same_base(t.b(b), u.b(b)),
    ensures
        forall|low: Ballot, high: Ballot, i: Item| #[trigger] pair_ok(cfg, u, low, high, i),
{
    lemma_grows(cfg, t, u);
    assert forall|low: Ballot, high: Ballot, i: Item| #[trigger] pair_ok(cfg, u, low, high, i) by {
        assert(pair_ok(cfg, t, low, high, i));
        assert(same_base(t.b(low), u.b(low)));
        assert(same_base(t.b(high), u.b(high)));
    }
}

/// A voter that a step leaves alone.
pub proof fn lemma_same_voter(cfg: Config, t: World, u: World, v: Voter)
    requires
        goes_on(cfg, t, u),
        u.v(v) == t.v(v),
        forall|c: Cmd| #[trigger]
            (u.b(t.v(v).sync).acc)(c).contains(v) ==> (t.b(t.v(v).sync).acc)(c).contains(v),
        forall|c: Cmd| #[trigger] (u.b(t.v(v).sync).vote)(v, c) == (t.b(t.v(v).sync).vote)(v, c),
    ensures
        voter_ok(cfg, u, v),
{
    lemma_grows(cfg, t, u);
    let s = t.v(v);
    let b = s.sync;
    assert(voter_ok(cfg, t, v));
    assert(grows_ballot(t, u, b));
    assert forall|c: Cmd| #[trigger] record_ok(cfg, u, v, c) by {
        assert(record_ok(cfg, t, v, c));
        assert(grows_acc(t, u, b, c));
    }
    assert forall|c: Cmd, d: Cmd| #[trigger] commits_deps(u, v, c, d) by {
        assert(commits_deps(t, v, c, d));
    }
}

/// A report that a step leaves alone. What the candidate holds is what it
/// held.
pub proof fn lemma_same_report(cfg: Config, t: World, u: World, b: Ballot, v: Voter)
    requires
        goes_on(cfg, t, u),
        (u.b(b).report)(v) == (t.b(b).report)(v),
        !u.b(b).bound && u.v(v).prom == b ==> t.v(v).prom == b && !t.b(b).bound && forall|c: Cmd|
         #[trigger]
            u.v(v).holds(c) && !runs(u.v(v).rows, c) ==> t.v(v).holds(c) && !runs(t.v(v).rows, c),
    ensures
        report_ok(cfg, u, b, v),
{
    lemma_grows(cfg, t, u);
    assert(report_ok(cfg, t, b, v));
    assert(grows_voter(t, u, v));
    if (t.b(b).report)(v) is Some {
        let r = (t.b(b).report)(v)->Some_0;
        let h = r.sync;
        assert(grows_ballot(t, u, h));
        assert(voter_ok(cfg, t, v));
        assert(ballot_ok(cfg, t, h));
        assert forall|c: Cmd| #[trigger] report_entry_ok(cfg, u, v, r, c) by {
            assert(report_entry_ok(cfg, t, v, r, c));
            assert(grows_acc(t, u, h, c));
            assert(grows_vote(t, u, h, v, c));
        }
        assert forall|g: Ballot, c: Cmd| r.sync < g < b implies #[trigger] untouched(
            u,
            g,
            v,
            c,
        ) by {
            assert(untouched(t, g, v, c));
            assert(grows_acc(t, u, g, c));
            assert(grows_vote(t, u, g, v, c));
        }
    }
}

/// The leader of a ballot keeps what it executed, and until it is deposed
/// what it committed.
pub proof fn lemma_same_leader(cfg: Config, t: World, u: World, b: Ballot)
    requires
        goes_on(cfg, t, u),
        same_selection(t.b(b), u.b(b)),
        t.v((cfg.leader)(b)).rows.is_prefix_of(u.v((cfg.leader)(b)).rows),
        u.b(b).deposed || !t.b(b).deposed && forall|c: Cmd| #[trigger]
            t.v((cfg.leader)(b)).commits(c) ==> u.v((cfg.leader)(b)).commits(c),
    ensures
        leader_ok(cfg, u, b),
{
    let l = (cfg.leader)(b);
    lemma_grows(cfg, t, u);
    assert(leader_ok(cfg, t, b));
    assert(grows_voter(t, u, l));
    if u.b(b).bound {
        assert forall|k: int| #[trigger] u.b(b).is_gap(k) implies k < u.v(l).rows.len() && u.v(
            l,
        ).rows[k] == u.b(b).order[k] || u.dead(cfg, b) by {
            assert(t.b(b).is_gap(k));
        }
    }
}

} // verus!
