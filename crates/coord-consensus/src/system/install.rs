//! Synchronizing to a ballot keeps the invariant.
use super::facts::*;
use super::frame::*;
use super::growth::*;
use super::invariant::*;
use super::local::*;
use super::model::*;
use super::orders::*;
use super::takeover::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// The voter that installed a Sync.
pub proof fn lemma_installed(cfg: Config, t: World, u: World, v: Voter, b: Ballot)
    requires
        goes_on(cfg, t, u),
        t.b(b).bound,
        t.v(v).prom == b,
        t.v(v).sync < b,
        u.v(v) == installed(t.v(v), b, t.b(b).selection()),
        u.b(b).acc == t.b(b).acc,
        u.b(b).vote == t.b(b).vote,
    ensures
        voter_ok(cfg, u, v),
{
    let (s, r) = (t.v(v), u.v(v));
    lemma_grows(cfg, t, u);
    lemma_executed_rows(cfg, t, v);
    assert(grows_ballot(t, u, b));
    assert(voter_ok(cfg, t, v));
    assert(ballot_ok(cfg, t, b));
    assert forall|i: int| 0 <= i < r.rows.len() implies r.commits((#[trigger] r.rows[i]).cmd) && (
    r.rec)(r.rows[i].cmd).what == r.rows[i].what by {
        assert(s.commits(s.rows[i].cmd));
    }
    assert forall|c: Cmd| #[trigger] record_ok(cfg, u, v, c) by {
        assert(record_ok(cfg, t, v, c));
        assert(entry_ok(cfg, t, b, c));
        assert(acc_ok(cfg, t, b, c, v));
    }
    assert forall|c: Cmd, d: Cmd| #[trigger] commits_deps(u, v, c, d) by {
        assert(commits_deps(t, v, c, d));
    }
}

/// `install` keeps the invariant.
pub proof fn lemma_install_keeps(
    cfg: Config,
    t: World,
    u: World,
    v: Voter,
    b: Ballot,
    anchors: Set<Cmd>,
    again: Seq<Item>,
)
    requires
        inv(cfg, t),
        install(cfg, t, u, v, b, anchors, again),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    assert(voter_ok(cfg, t, v));
    if v == (cfg.leader)(b) && !t.b(b).deposed {
        lemma_lead_keeps(cfg, t, u, v, b, anchors, again);
    } else {
        assert forall|h: Ballot, d: Cmd| #[trigger] acts_on(cfg, t, u, v, h, d) by {}
        assert(local(cfg, t, u, v));
        lemma_local(cfg, t, u, v);
        lemma_installed(cfg, t, u, v, b);
    }
}

/// The new leader's `install` keeps the invariant.
pub proof fn lemma_lead_keeps(
    cfg: Config,
    t: World,
    u: World,
    v: Voter,
    b: Ballot,
    anchors: Set<Cmd>,
    again: Seq<Item>,
)
    requires
        inv(cfg, t),
        install(cfg, t, u, v, b, anchors, again),
        v == (cfg.leader)(b),
        !t.b(b).deposed,
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let (s, r) = (t.b(b), u.b(b));
    let x = Lead { b, anchors, again };
    let o = x.first(cfg, t);
    lemma_voters_accept(cfg, t);
    assert(voter_ok(cfg, t, v));
    assert(ballot_ok(cfg, t, b));
    assert(leader_ok(cfg, t, b));
    assert(!s.led);
    if !t.dead(cfg, b) {
        assert(x.ok(cfg, t));
        lemma_first_part(cfg, t, x);
    }
    assert(s.order.take(s.base as int).is_prefix_of(o));
    assert(r.order.take(s.base as int) =~= s.order.take(s.base as int));
    assert(grows(t, u)) by {
        assert forall|h: Ballot| #[trigger] grows_ballot(t, u, h) by {
            assert(ballot_ok(cfg, t, h));
            if h == b {
                lemma_proposing(cfg, t, x);
            }
        }
        assert forall|h: Ballot, d: Cmd| #[trigger] grows_acc(t, u, h, d) by {}
        assert forall|h: Ballot, w: Voter, d: Cmd| #[trigger] grows_vote(t, u, h, w, d) by {}
    }
    assert(voters_accept(cfg, u)) by {
        assert forall|h: Ballot, d: Cmd| (#[trigger] (u.b(h).acc)(d)).subset_of(cfg.voters) by {
            assert((t.b(h).acc)(d).subset_of(cfg.voters));
        }
    }
    assert(goes_on(cfg, t, u));
    lemma_grows(cfg, t, u);
    lemma_quorate(cfg, t, u, b);
    lemma_proposing(cfg, t, x);
    assert(ballot_ok(cfg, u, b)) by {
        assert forall|d: Cmd| #[trigger] entry_ok(cfg, u, b, d) by {
            assert(entry_ok(cfg, t, b, d));
        }
        if !t.dead(cfg, b) {
            lemma_leading_tidy(cfg, t, x);
        }
    }
    assert(leader_ok(cfg, u, b)) by {
        assert forall|k: int| #[trigger] r.is_gap(k) implies k < u.v(v).rows.len() && u.v(v).rows[k]
            == r.order[k] || u.dead(cfg, b) by {
            assert(r.order.take(s.base as int)[k] == s.order.take(s.base as int)[k]);
            assert(s.is_gap(k));
        }
        assert forall|k: int|
            s.base <= k < r.order.len() && (r.prop)(
                (#[trigger] r.order[k]).cmd,
            ) is None implies u.v(v).commits(r.order[k].cmd) by {
            lemma_beyond_base(cfg, t, x, k);
        }
    }
    lemma_installed(cfg, t, u, v, b);
    lemma_one_orders(cfg, t, u, v, b);
}

} // verus!
