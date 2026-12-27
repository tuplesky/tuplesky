//! The start, and the steps of proposing, restarting and promising, keep the
//! invariant.
use super::facts::*;
use super::frame::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// The invariant holds at the start.
pub proof fn lemma_init(cfg: Config)
    requires
        cfg.valid(),
    ensures
        inv(cfg, init(cfg)),
{
    let t = init(cfg);
    assert forall|b: Ballot| #[trigger] ballot_ok(cfg, t, b) by {}
    assert forall|low: Ballot, high: Ballot, i: Item| #[trigger] pair_ok(cfg, t, low, high, i) by {}
    assert forall|v: Voter| #[trigger] voter_ok(cfg, t, v) by {
        assert forall|c: Cmd| #[trigger] record_ok(cfg, t, v, c) by {}
        assert forall|c: Cmd, d: Cmd| #[trigger] commits_deps(t, v, c, d) by {}
    }
}

/// A step after which no voter but `v` changed, and of the ballots only what
/// `b` proposes and orders.
pub open spec fn one_orders(t: World, u: World, v: Voter, b: Ballot) -> bool {
    &&& forall|w: Voter| w != v ==> #[trigger] u.v(w) == t.v(w)
    &&& forall|h: Ballot| h != b ==> #[trigger] u.b(h) == t.b(h)
    &&& u.b(b).report == t.b(b).report && u.b(b).acc == t.b(b).acc && u.b(b).vote == t.b(b).vote
    &&& u.b(b).path == t.b(b).path && u.b(b).deposed == t.b(b).deposed
    &&& same_base(t.b(b), u.b(b))
    &&& t.b(b).bound
}

/// Such a step keeps the invariant if it keeps the parts of that ballot and
/// that voter.
pub proof fn lemma_one_orders(cfg: Config, t: World, u: World, v: Voter, b: Ballot)
    requires
        goes_on(cfg, t, u),
        one_orders(t, u, v, b),
        ballot_ok(cfg, u, b),
        leader_ok(cfg, u, b),
        voter_ok(cfg, u, v),
        t.v(v).rows.is_prefix_of(u.v(v).rows),
        forall|c: Cmd| #[trigger] t.v(v).commits(c) ==> u.v(v).commits(c),
        t.b(u.v(v).prom).bound,
    ensures
        inv(cfg, u),
        grows(t, u),
{
    assert forall|h: Ballot| #[trigger] ballot_ok(cfg, u, h) by {
        if h != b {
            assert(u.b(h) == t.b(h));
            lemma_same_ballot(cfg, t, u, h);
        }
    }
    assert forall|h: Ballot, c: Cmd, w: Voter| #[trigger] acc_ok(cfg, u, h, c, w) by {
        assert(acc_ok(cfg, t, h, c, w));
        assert(grows_ballot(t, u, h));
        assert(grows_voter(t, u, w));
        assert(h != b ==> u.b(h) == t.b(h));
    }
    assert forall|h: Ballot| #[trigger] leader_ok(cfg, u, h) by {
        if h != b {
            assert(u.b(h) == t.b(h));
            let l = (cfg.leader)(h);
            if l != v {
                assert(u.v(l) == t.v(l));
            }
            lemma_same_leader(cfg, t, u, h);
        }
    }
    assert forall|h: Ballot| #[trigger] same_base(t.b(h), u.b(h)) by {
        assert(h != b ==> u.b(h) == t.b(h));
    }
    lemma_pairs(cfg, t, u);
    assert forall|w: Voter| #[trigger] voter_ok(cfg, u, w) by {
        if w != v {
            assert(u.v(w) == t.v(w));
            let h = t.v(w).sync;
            assert(h != b ==> u.b(h) == t.b(h));
            lemma_same_voter(cfg, t, u, w);
        }
    }
    assert forall|h: Ballot, w: Voter| #[trigger] report_ok(cfg, u, h, w) by {
        assert(h != b ==> u.b(h) == t.b(h));
        if w != v {
            assert(u.v(w) == t.v(w));
        }
        lemma_same_report(cfg, t, u, h, w);
    }
}

/// `propose` keeps the invariant.
pub proof fn lemma_propose_keeps(cfg: Config, t: World, u: World, b: Ballot, c: Cmd, what: What)
    requires
        inv(cfg, t),
        propose(cfg, t, u, b, c, what),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let l = (cfg.leader)(b);
    let (s, r) = (t.b(b), u.b(b));
    let x = Item { cmd: c, what };
    let n = s.order.len() as int;
    lemma_voters_accept(cfg, t);
    lemma_executed_rows(cfg, t, l);
    assert(ballot_ok(cfg, t, b));
    assert(leader_ok(cfg, t, b));
    assert(entry_ok(cfg, t, b, c));
    assert(r.order[n] == x);
    assert(r.order.take(s.base as int) =~= s.order.take(s.base as int));
    assert(grows(t, u)) by {
        assert forall|h: Ballot| #[trigger] grows_ballot(t, u, h) by {
            assert(ballot_ok(cfg, t, h));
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
    assert(ballot_ok(cfg, u, b)) by {
        assert forall|d: Cmd| #[trigger] entry_ok(cfg, u, b, d) by {
            assert(entry_ok(cfg, t, b, d));
        }
        if !t.dead(cfg, b) {
            lemma_new_to_the_order(cfg, t, b, c);
            lemma_pushed(cfg, t, b, x);
        }
    }
    assert(leader_ok(cfg, u, b)) by {
        assert forall|k: int| #[trigger] r.is_gap(k) implies k < t.v(l).rows.len() && t.v(l).rows[k]
            == r.order[k] || u.dead(cfg, b) by {
            assert(s.is_gap(k));
        }
    }
    assert(voter_ok(cfg, t, l));
    lemma_same_voter(cfg, t, u, l);
    lemma_one_orders(cfg, t, u, l, b);
}

/// A command that the leader does not hold is not in its order.
proof fn lemma_new_to_the_order(cfg: Config, t: World, b: Ballot, c: Cmd)
    requires
        inv(cfg, t),
        t.b(b).bound && t.b(b).led && !t.b(b).deposed,
        !t.dead(cfg, b),
        (t.b(b).prop)(c) is None,
        !t.v((cfg.leader)(b)).commits(c),
    ensures
        !runs(t.b(b).order, c),
{
    let s = t.b(b);
    let l = (cfg.leader)(b);
    assert(ballot_ok(cfg, t, b));
    assert(leader_ok(cfg, t, b));
    assert(entry_ok(cfg, t, b, c));
    lemma_executed_rows(cfg, t, l);
    if runs(s.order, c) {
        let k = choose|k: int| 0 <= k < s.order.len() && (#[trigger] s.order[k]).cmd == c;
        assert(item_ok(s, k));
        if k < s.base {
            assert(s.is_gap(k));
            assert(t.v(l).rows[k].cmd == c);
            assert(runs(t.v(l).rows, c));
        }
    }
}

/// An order stays one with a proposal after it.
proof fn lemma_pushed(cfg: Config, t: World, b: Ballot, x: Item)
    requires
        inv(cfg, t),
        t.b(b).bound && t.b(b).led,
        !t.dead(cfg, b),
        !runs(t.b(b).order, x.cmd),
        x.what.deps == t.b(b).tail,
        (t.b(b).entries)(x.cmd) is None,
    ensures
        tidy(proposed(t, b, x.cmd, x.what).b(b)),
{
    let s = t.b(b);
    let r = proposed(t, b, x.cmd, x.what).b(b);
    let n = s.order.len() as int;
    assert(ballot_ok(cfg, t, b));
    assert(r.order[n] == x);
    assert forall|i: int, j: int| 0 <= i < j < r.order.len() implies (#[trigger] r.order[i]).cmd
        != (#[trigger] r.order[j]).cmd by {
        assert(r.order[i] == s.order[i]);
    }
    assert forall|k: int| 1 <= k < r.order.len() implies #[trigger] linked(r.order, k) by {
        if k < n {
            assert(linked(s.order, k));
        }
    }
    assert forall|k: int| 0 <= k < r.order.len() implies #[trigger] closed(r.order, k) by {
        assert(r.order.take(k) =~= s.order.take(k));
        if k < n {
            assert(closed(s.order, k));
        } else {
            assert(s.order.take(n) =~= s.order);
        }
    }
    assert forall|k: int| 0 <= k < r.order.len() implies #[trigger] item_ok(r, k) by {
        if k < n {
            assert(item_ok(s, k));
            assert(r.order[k] == s.order[k]);
            assert(r.is_gap(k) == s.is_gap(k));
        }
    }
    assert(runs(r.order, x.cmd));
    assert(r.order.take(n) =~= s.order.take(n));
    assert forall|i: Item| #[trigger] s.order.contains(i) implies r.order.contains(i) by {
        let k = choose|k: int| 0 <= k < s.order.len() && s.order[k] == i;
        assert(r.order[k] == i);
    }
}

/// `restart` keeps the invariant.
pub proof fn lemma_restart_keeps(cfg: Config, t: World, u: World, v: Voter)
    requires
        inv(cfg, t),
        restart(cfg, t, u, v),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let (s, r) = (t.v(v), u.v(v));
    lemma_voters_accept(cfg, t);
    assert(voter_ok(cfg, t, v));
    lemma_still_grows(cfg, t, u);
    lemma_grows(cfg, t, u);
    assert forall|h: Ballot| #[trigger] ballot_ok(cfg, u, h) by {
        assert(ballot_ok(cfg, t, h));
        lemma_same_ballot(cfg, t, u, h);
    }
    assert forall|h: Ballot, c: Cmd, w: Voter| #[trigger] acc_ok(cfg, u, h, c, w) by {
        assert(acc_ok(cfg, t, h, c, w));
        assert(u.v(w).sync == t.v(w).sync);
    }
    assert forall|h: Ballot| #[trigger] leader_ok(cfg, u, h) by {
        let l = (cfg.leader)(h);
        if l != v {
            assert(u.v(l) == t.v(l));
        }
        if t.b(h).bound {
            lemma_same_leader(cfg, t, u, h);
        }
    }
    assert forall|h: Ballot| #[trigger] same_base(t.b(h), u.b(h)) by {}
    lemma_pairs(cfg, t, u);
    lemma_back(cfg, t, u, v);
    assert forall|w: Voter| #[trigger] voter_ok(cfg, u, w) by {
        if w != v {
            assert(u.v(w) == t.v(w));
            lemma_same_voter(cfg, t, u, w);
        }
    }
    assert forall|c: Cmd| #[trigger] r.holds(c) <==> s.holds(c) by {}
    assert forall|h: Ballot, w: Voter| #[trigger] report_ok(cfg, u, h, w) by {
        if w != v {
            assert(u.v(w) == t.v(w));
            lemma_same_report(cfg, t, u, h, w);
        } else if (cfg.leader)(h) != v || t.b(h).bound {
            lemma_same_report(cfg, t, u, h, w);
        }
    }
}

/// A step that leaves the ballots' orders, votes and acceptances as they were.
pub proof fn lemma_still_grows(cfg: Config, t: World, u: World)
    requires
        inv(cfg, t),
        forall|v: Voter| #[trigger] grows_voter(t, u, v),
        forall|b: Ballot| #[trigger] same_selection(t.b(b), u.b(b)),
        forall|b: Ballot|
            (#[trigger] u.b(b)).acc == t.b(b).acc && u.b(b).vote == t.b(b).vote && u.b(b).path
                == t.b(b).path,
    ensures
        goes_on(cfg, t, u),
{
    lemma_voters_accept(cfg, t);
    assert forall|h: Ballot| #[trigger] grows_ballot(t, u, h) by {
        assert(ballot_ok(cfg, t, h));
        assert(same_selection(t.b(h), u.b(h)));
        assert(u.b(h).order.take(u.b(h).base as int) =~= t.b(h).order.take(t.b(h).base as int));
    }
    assert forall|h: Ballot, d: Cmd| #[trigger] grows_acc(t, u, h, d) by {
        assert(u.b(h).acc == t.b(h).acc);
    }
    assert forall|h: Ballot, w: Voter, d: Cmd| #[trigger] grows_vote(t, u, h, w, d) by {
        assert(u.b(h).vote == t.b(h).vote && u.b(h).path == t.b(h).path);
    }
    assert forall|h: Ballot, d: Cmd| (#[trigger] (u.b(h).acc)(d)).subset_of(cfg.voters) by {
        assert(u.b(h).acc == t.b(h).acc);
        assert((t.b(h).acc)(d).subset_of(cfg.voters));
    }
}

/// What a voter comes back with is in order.
proof fn lemma_back(cfg: Config, t: World, u: World, v: Voter)
    requires
        restart(cfg, t, u, v),
        goes_on(cfg, t, u),
    ensures
        voter_ok(cfg, u, v),
{
    let (s, r) = (t.v(v), u.v(v));
    lemma_grows(cfg, t, u);
    assert(voter_ok(cfg, t, v));
    lemma_executed_rows(cfg, t, v);
    assert forall|i: int| 0 <= i < r.rows.len() implies r.commits((#[trigger] r.rows[i]).cmd) && (
    r.rec)(r.rows[i].cmd).what == r.rows[i].what by {
        assert(s.commits(s.rows[i].cmd));
        assert(runs(s.rows, s.rows[i].cmd));
    }
    assert forall|c: Cmd| #[trigger] record_ok(cfg, u, v, c) by {
        assert(record_ok(cfg, t, v, c));
    }
    assert forall|c: Cmd, d: Cmd| #[trigger] commits_deps(u, v, c, d) by {
        if r.commits(c) && (r.rec)(c).what.deps.contains(d) {
            assert(runs(s.rows, c));
            let i = choose|i: int| 0 <= i < s.rows.len() && (#[trigger] s.rows[i]).cmd == c;
            assert((s.rec)(s.rows[i].cmd).what == s.rows[i].what);
            assert(closed(s.rows, i));
            lemma_runs_prefix(s.rows.take(i), s.rows, d);
        }
    }
}

/// `promise` keeps the invariant.
pub proof fn lemma_promise_keeps(
    cfg: Config,
    t: World,
    u: World,
    v: Voter,
    b: Ballot,
    out: spec_fn(Cmd) -> bool,
)
    requires
        inv(cfg, t),
        promise(cfg, t, u, v, b, out),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let (s, r) = (t.v(v), u.v(v));
    let rep = s.report(out);
    lemma_voters_accept(cfg, t);
    assert(voter_ok(cfg, t, v));
    assert(ballot_ok(cfg, t, s.sync));
    lemma_still_grows(cfg, t, u);
    lemma_grows(cfg, t, u);
    assert forall|h: Ballot| #[trigger] ballot_ok(cfg, u, h) by {
        lemma_same_ballot(cfg, t, u, h);
    }
    assert forall|h: Ballot, c: Cmd, w: Voter| #[trigger] acc_ok(cfg, u, h, c, w) by {
        assert(acc_ok(cfg, t, h, c, w));
        assert(u.v(w).sync == t.v(w).sync);
    }
    assert forall|h: Ballot| #[trigger] leader_ok(cfg, u, h) by {
        assert(u.v((cfg.leader)(h)).rows == t.v((cfg.leader)(h)).rows);
        lemma_same_leader(cfg, t, u, h);
    }
    assert forall|h: Ballot| #[trigger] same_base(t.b(h), u.b(h)) by {}
    lemma_pairs(cfg, t, u);
    assert forall|c: Cmd| #[trigger] r.holds(c) <==> s.holds(c) by {}
    assert forall|w: Voter| #[trigger] voter_ok(cfg, u, w) by {
        if w != v {
            assert(u.v(w) == t.v(w));
            lemma_same_voter(cfg, t, u, w);
        } else {
            assert forall|c: Cmd| #[trigger] record_ok(cfg, u, v, c) by {
                assert(record_ok(cfg, t, v, c));
            }
            assert forall|c: Cmd, d: Cmd| #[trigger] commits_deps(u, v, c, d) by {
                assert(commits_deps(t, v, c, d));
            }
        }
    }
    assert forall|h: Ballot, w: Voter| #[trigger] report_ok(cfg, u, h, w) by {
        if w != v {
            assert(u.v(w) == t.v(w));
            lemma_same_report(cfg, t, u, h, w);
        } else if h != b {
            assert(report_ok(cfg, t, h, w));
            lemma_same_report(cfg, t, u, h, w);
        } else {
            lemma_executed_rows(cfg, t, v);
            lemma_reports(cfg, t, v, out);
            assert forall|c: Cmd| #[trigger] report_entry_ok(cfg, u, v, rep, c) by {
                assert(report_entry_ok(cfg, t, v, rep, c));
            }
            assert forall|g: Ballot, c: Cmd| rep.sync < g < b implies #[trigger] untouched(
                u,
                g,
                v,
                c,
            ) by {
                assert(acc_ok(cfg, t, g, c, v));
            }
            assert forall|c: Cmd| #[trigger] r.holds(c) && !runs(r.rows, c) implies (rep.ph)(
                c,
            ).accepted() by {
                assert(record_ok(cfg, t, v, c));
                lemma_forgets_executed(s.exec, cfg.window, c);
            }
        }
    }
}

/// What is forgotten was executed.
pub proof fn lemma_forgets_executed(exec: Seq<Item>, window: nat, c: Cmd)
    ensures
        forgot(exec, window, c) ==> runs(exec, c),
{
    if forgot(exec, window, c) {
        let i = choose|i: int| 0 <= i && i + window < exec.len() && (#[trigger] exec[i]).cmd == c;
        assert(exec[i].cmd == c);
    }
}

/// What a voter says of its state when it promises.
pub proof fn lemma_reports(cfg: Config, t: World, v: Voter, out: spec_fn(Cmd) -> bool)
    requires
        inv(cfg, t),
        forall|c: Cmd| #[trigger] out(c) ==> forgot(t.v(v).exec, cfg.window, c),
    ensures
        forall|c: Cmd| #[trigger] report_entry_ok(cfg, t, v, t.v(v).report(out), c),
{
    let s = t.v(v);
    let r = s.report(out);
    let b = s.sync;
    assert(voter_ok(cfg, t, v));
    assert(ballot_ok(cfg, t, b));
    lemma_executed_rows(cfg, t, v);
    assert forall|c: Cmd| #[trigger] report_entry_ok(cfg, t, v, r, c) by {
        assert(record_ok(cfg, t, v, c));
        assert(entry_ok(cfg, t, b, c));
        lemma_forgets_executed(s.exec, cfg.window, c);
        assert(s.holds(c) ==> r.shows(cfg.window, c));
        if (r.ph)(c) is Commit {
            let i = Item { cmd: c, what: (r.what)(c) };
            if !(s.pending)(c) {
                assert(grounded(cfg, t, i));
            }
            assert(t.decided(cfg, i));
        }
    }
}

} // verus!
