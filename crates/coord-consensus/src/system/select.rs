//! Binding a selection keeps the invariant, and so does every step.
use super::bind::*;
use super::check::*;
use super::evidence::*;
use super::facts::*;
use super::frame::*;
use super::growth::*;
use super::install::*;
use super::invariant::*;
use super::kept::*;
use super::local::*;
use super::model::*;
use super::orders::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// What the step that binds a selection does, as far as frames need it.
pub open spec fn binds_only(t: World, u: World, b: Ballot) -> bool {
    &&& u.v == t.v
    &&& forall|h: Ballot| h != b ==> #[trigger] u.b(h) == t.b(h)
    &&& u.b(b).acc == t.b(b).acc && u.b(b).report == t.b(b).report && u.b(b).deposed == t.b(
        b,
    ).deposed && u.b(b).led == t.b(b).led && u.b(b).vote == t.b(b).vote && u.b(b).path == t.b(
        b,
    ).path
    &&& !t.b(b).bound && u.b(b).bound
}

/// Binding a selection takes nothing back that the invariant rests on.
pub proof fn lemma_binds_on(cfg: Config, t: World, u: World, b: Ballot)
    requires
        inv(cfg, t),
        binds_only(t, u, b),
    ensures
        goes_on(cfg, t, u),
{
    lemma_voters_accept(cfg, t);
    assert(ballot_ok(cfg, t, b));
    assert(grows(t, u)) by {
        assert forall|v: Voter| #[trigger] grows_voter(t, u, v) by {
            assert(u.v(v) == t.v(v));
        }
        assert forall|h: Ballot| #[trigger] grows_ballot(t, u, h) by {
            assert(h != b ==> u.b(h) == t.b(h));
            assert(ballot_ok(cfg, t, h));
            assert forall|v: Voter| (#[trigger] u.v(v)).sync != b by {
                assert(u.v(v) == t.v(v));
                assert(voter_ok(cfg, t, v));
            }
        }
        assert forall|h: Ballot, d: Cmd| #[trigger] grows_acc(t, u, h, d) by {
            assert(h != b ==> u.b(h) == t.b(h));
        }
        assert forall|h: Ballot, v: Voter, d: Cmd| #[trigger] grows_vote(t, u, h, v, d) by {
            assert(h != b ==> u.b(h) == t.b(h));
        }
    }
    assert(voters_accept(cfg, u)) by {
        assert forall|h: Ballot, d: Cmd| (#[trigger] (u.b(h).acc)(d)).subset_of(cfg.voters) by {
            assert(h != b ==> u.b(h) == t.b(h));
            assert((t.b(h).acc)(d).subset_of(cfg.voters));
        }
    }
}

/// The rest of the system after a selection.
pub proof fn lemma_binds_rest(cfg: Config, t: World, u: World, b: Ballot)
    requires
        inv(cfg, t),
        binds_only(t, u, b),
        ballot_ok(cfg, u, b),
        leader_ok(cfg, u, b),
        forall|low: Ballot, i: Item| low < b ==> #[trigger] pair_ok(cfg, u, low, b, i),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    lemma_binds_on(cfg, t, u, b);
    lemma_grows(cfg, t, u);
    assert(ballot_ok(cfg, t, b));
    assert forall|h: Ballot| #[trigger] ballot_ok(cfg, u, h) by {
        if h != b {
            assert(u.b(h) == t.b(h));
            lemma_same_ballot(cfg, t, u, h);
        }
    }
    assert forall|h: Ballot, c: Cmd, w: Voter| #[trigger] acc_ok(cfg, u, h, c, w) by {
        assert(acc_ok(cfg, t, h, c, w));
        assert(u.v(w) == t.v(w));
        assert(h != b ==> u.b(h) == t.b(h));
        if h == b {
            assert((t.b(b).acc)(c) =~= Set::empty());
        }
    }
    assert forall|h: Ballot| #[trigger] leader_ok(cfg, u, h) by {
        if h != b {
            assert(u.b(h) == t.b(h));
            assert(u.v((cfg.leader)(h)) == t.v((cfg.leader)(h)));
            lemma_same_leader(cfg, t, u, h);
        }
    }
    assert forall|low: Ballot, high: Ballot, i: Item| #[trigger] pair_ok(cfg, u, low, high, i) by {
        if low == b {
            if low < high && u.b(high).bound {
                assert(u.b(high) == t.b(high));
                lemma_bound_late(cfg, t, b);
                assert(u.over_with(cfg, b));
                assert(!u.open(cfg, b, i));
            }
        } else if high != b {
            assert(u.b(low) == t.b(low));
            assert(u.b(high) == t.b(high));
            assert(pair_ok(cfg, t, low, high, i));
        } else if low > b {
        }
    }
    assert forall|w: Voter| #[trigger] voter_ok(cfg, u, w) by {
        assert(u.v(w) == t.v(w));
        assert(voter_ok(cfg, t, w));
        assert(u.b(t.v(w).sync) == t.b(t.v(w).sync));
        lemma_same_voter(cfg, t, u, w);
    }
    assert forall|h: Ballot, w: Voter| #[trigger] report_ok(cfg, u, h, w) by {
        assert(u.v(w) == t.v(w));
        assert(report_ok(cfg, t, h, w));
        assert(h != b ==> u.b(h) == t.b(h));
        lemma_same_report(cfg, t, u, h, w);
    }
}

/// `select` keeps the invariant.
pub proof fn lemma_select_keeps(
    cfg: Config,
    t: World,
    u: World,
    b: Ballot,
    q: Set<Voter>,
    source: Ballot,
    s: Selection,
)
    requires
        sound(cfg, t),
        select(cfg, t, u, b, q, source, s),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let l = (cfg.leader)(b);
    let r = Reading { reports: t.b(b).report, q, source, who: t.v(l) };
    let x = Choice { b, r, s };
    assert(ballot_ok(cfg, t, b));
    assert(binds_only(t, u, b));
    lemma_binds_on(cfg, t, u, b);
    lemma_grows(cfg, t, u);
    assert(promised_by(u, b, q)) by {
        assert forall|w: Voter| #[trigger] q.contains(w) implies b <= u.v(w).prom by {
            assert(report_ok(cfg, t, b, w));
        }
    }
    assert forall|c: Cmd| #[trigger] entry_ok(cfg, u, b, c) by {
        if (s.entries)(c) is Some && (s.entries)(c)->Some_0.commit {
            lemma_commit_decided(cfg, t, b, r, s, c);
        }
    }
    lemma_settled_len(taken(r.who, s), s.again);
    if t.over(cfg, b) {
        lemma_bound_late(cfg, t, b);
        assert(u.dead(cfg, b));
        assert(ballot_ok(cfg, u, b));
        assert(leader_ok(cfg, u, b));
    } else {
        let excused = choose|excused: spec_fn(Cmd) -> bool| #[trigger]
            board(cfg, t, r, s, excused).left();
        lemma_check_keeps(cfg, t, x, excused);
        assert(x.ok(cfg, t));
        assert(u.b(b) == x.to(t));
        lemma_select_alive(cfg, t, x);
        assert forall|low: Ballot, i: Item| low < b implies #[trigger] pair_ok(
            cfg,
            u,
            low,
            b,
            i,
        ) by {
            if u.b(low).bound {
                assert(u.b(low) == t.b(low));
                lemma_below_kept(cfg, t, x, low, i);
            }
        }
    }
    lemma_binds_rest(cfg, t, u, b);
}

/// What the ballot's part of the invariant asks of a selection for it, where
/// nothing is decided above.
pub proof fn lemma_select_alive(cfg: Config, t: World, x: Choice)
    requires
        x.ok(cfg, t),
    ensures
        tidy(x.to(t)),
        forall|k: int| #[trigger]
            x.to(t).is_gap(k) ==> k < x.r.who.rows.len() && x.r.who.rows[k] == x.line()[k],
{
    let o = x.line();
    let s = x.to(t);
    lemma_line(cfg, t, x);
    assert(ballot_ok(cfg, t, x.b));
    assert forall|k: int| 0 <= k < o.len() implies #[trigger] item_ok(s, k) by {
        let i = o[k];
        if (s.entries)(i.cmd) is Some {
            let y = Item { cmd: i.cmd, what: (s.entries)(i.cmd)->Some_0.what };
            assert(o.contains(y));
            assert(o.contains(i));
            lemma_same_place(o, i, y);
        }
        if s.is_gap(k) {
            lemma_after_gap(cfg, t, x, k);
        }
    }
    assert forall|k: int| #[trigger] s.is_gap(k) implies k < x.r.who.rows.len() && x.r.who.rows[k]
        == o[k] by {
        lemma_after_gap(cfg, t, x, k);
    }
}

// ---- Every step ----
/// Every step keeps the invariant.
pub proof fn theorem_step_keeps(cfg: Config, t: World, u: World, k: Step)
    requires
        sound(cfg, t),
        step(cfg, t, u, k),
    ensures
        sound(cfg, u),
        grows(t, u),
{
    match k {
        Step::Propose { b, c, what } => lemma_propose_keeps(cfg, t, u, b, c, what),
        Step::PreAccept { v, b, c, what, path, voted } => lemma_pre_accept_keeps(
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
        Step::Accept { v, b, c } => lemma_accept_keeps(cfg, t, u, v, b, c),
        Step::Learn { v, c } => lemma_learn_keeps(cfg, t, u, v, c),
        Step::Execute { v, c } => lemma_execute_keeps(cfg, t, u, v, c),
        Step::CatchUp { v, from } => lemma_catch_up_keeps(cfg, t, u, v, from),
        Step::Restart { v } => lemma_restart_keeps(cfg, t, u, v),
        Step::Promise { v, b, out } => lemma_promise_keeps(cfg, t, u, v, b, out),
        Step::Late { v, b } => lemma_late_keeps(cfg, t, u, v, b),
        Step::Select { b, q, source, s } => lemma_select_keeps(cfg, t, u, b, q, source, s),
        Step::Install { v, b, anchors, again } => lemma_install_keeps(
            cfg,
            t,
            u,
            v,
            b,
            anchors,
            again,
        ),
        Step::InstallEntry { v, c } => lemma_install_entry_keeps(cfg, t, u, v, c),
    }
    lemma_evidence_stays(cfg, t, u, k);
}

} // verus!
