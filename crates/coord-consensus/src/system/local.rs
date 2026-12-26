//! The steps of one voter alone keep the invariant: pre-accepting, accepting,
//! learning, executing, catching up, installing an entry, and promising too
//! late.
use super::facts::*;
use super::frame::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// A step of `v` alone, which may accept `c` at the ballot it leads or
/// follows, or vote for it there.
pub open spec fn acts_on(cfg: Config, t: World, u: World, v: Voter, b: Ballot, c: Cmd) -> bool {
    let s = t.v(v);
    let (o, n) = (t.b(b), u.b(b));
    &&& (n.acc)(c) == (o.acc)(c) || {
        &&& b == s.sync && u.v(v).sync == b && cfg.voters.contains(v)
        &&& b == s.prom || t.to_install(b, c)
        &&& (o.prop)(c) is Some
        &&& (n.acc)(c) == (o.acc)(c).insert(v)
    }
    &&& forall|w: Voter|
        w != v ==> #[trigger] (n.vote)(w, c) == (o.vote)(w, c) && (n.path)(w, c) == (o.path)(w, c)
    &&& (n.vote)(v, c) == (o.vote)(v, c) && (n.path)(v, c) == (o.path)(v, c) || {
        &&& b == s.sync && u.v(v).sync == b && cfg.voters.contains(v)
        &&& b == s.prom && (v == (cfg.leader)(b) ==> o.deposed || (n.vote)(v, c) == (o.prop)(c))
        &&& (o.vote)(v, c) is None && (o.entries)(c) is None
    }
}

/// All of the ballot but its acceptances and votes is as it was.
pub open spec fn local_ballot(t: World, u: World, b: Ballot) -> bool {
    let (s, r) = (t.b(b), u.b(b));
    same_selection(s, r) && r.report == s.report && r.deposed == s.deposed
}

/// A step of one voter's own: no other voter changes, and of the ballots only
/// its acceptances and votes.
pub open spec fn local(cfg: Config, t: World, u: World, v: Voter) -> bool {
    let (s, r) = (t.v(v), u.v(v));
    &&& inv(cfg, t)
    &&& forall|w: Voter| w != v ==> #[trigger] u.v(w) == t.v(w)
    &&& forall|b: Ballot| #[trigger] local_ballot(t, u, b)
    &&& forall|b: Ballot, c: Cmd| #[trigger] acts_on(cfg, t, u, v, b, c)
    &&& s.prom <= r.prom && (s.sync == r.sync || s.sync < r.sync && s.prom
        <= r.sync)
    // Neither what it executed or committed nor what a candidate reported is
    // lost.
    &&& s.rows.is_prefix_of(r.rows)
    &&& forall|c: Cmd| #[trigger] s.commits(c) ==> r.commits(c)
    &&& t.b(r.prom).bound || s.prom == r.prom && forall|c: Cmd| #[trigger]
        r.holds(c) && !runs(r.rows, c) ==> s.holds(c) && !runs(s.rows, c)
}

/// Such a step keeps the invariant if it keeps the voter's part.
pub proof fn lemma_local(cfg: Config, t: World, u: World, v: Voter)
    requires
        local(cfg, t, u, v),
    ensures
        goes_on(cfg, t, u),
        voter_ok(cfg, u, v) ==> inv(cfg, u),
{
    lemma_voters_accept(cfg, t);
    assert(grows(t, u)) by {
        assert forall|w: Voter| #[trigger] grows_voter(t, u, w) by {
            if w != v {
                assert(u.v(w) == t.v(w));
            }
        }
        assert forall|b: Ballot, c: Cmd| #[trigger] grows_acc(t, u, b, c) by {
            assert(acts_on(cfg, t, u, v, b, c));
        }
        assert forall|b: Ballot, w: Voter, c: Cmd| #[trigger] grows_vote(t, u, b, w, c) by {
            assert(acts_on(cfg, t, u, v, b, c));
        }
        assert forall|b: Ballot| #[trigger] grows_ballot(t, u, b) by {
            assert(local_ballot(t, u, b));
            assert(ballot_ok(cfg, t, b));
            assert(u.b(b).order.take(u.b(b).base as int) == t.b(b).order.take(t.b(b).base as int));
        }
    }
    assert(voters_accept(cfg, u)) by {
        assert forall|b: Ballot, c: Cmd| (#[trigger] (u.b(b).acc)(c)).subset_of(cfg.voters) by {
            assert(acts_on(cfg, t, u, v, b, c));
            assert((t.b(b).acc)(c).subset_of(cfg.voters));
        }
    }
    if voter_ok(cfg, u, v) {
        assert(voter_ok(cfg, t, v));
        assert forall|b: Ballot| #[trigger] ballot_ok(cfg, u, b) by {
            assert(local_ballot(t, u, b));
            assert(ballot_ok(cfg, t, b));
            if !t.b(b).bound {
                assert(unbound(u.b(b))) by {
                    assert forall|c: Cmd| (#[trigger] (u.b(b).acc)(c)) =~= Set::empty() by {
                        assert(acts_on(cfg, t, u, v, b, c));
                        assert((t.b(b).acc)(c) =~= Set::empty());
                    }
                    assert forall|w: Voter, c: Cmd| (#[trigger] (u.b(b).vote)(w, c)) is None by {
                        assert(acts_on(cfg, t, u, v, b, c));
                        assert((t.b(b).vote)(w, c) is None);
                    }
                }
            } else {
                lemma_same_ballot(cfg, t, u, b);
            }
        }
        assert forall|b: Ballot, c: Cmd, w: Voter| #[trigger] acc_ok(cfg, u, b, c, w) by {
            assert(acc_ok(cfg, t, b, c, w));
            assert(acts_on(cfg, t, u, v, b, c));
            assert(local_ballot(t, u, b));
            assert(grows_voter(t, u, w));
        }
        assert forall|b: Ballot| #[trigger] leader_ok(cfg, u, b) by {
            assert(local_ballot(t, u, b));
            let l = (cfg.leader)(b);
            if l != v {
                assert(u.v(l) == t.v(l));
            }
            assert(leader_ok(cfg, t, b));
            assert(ballot_ok(cfg, t, b));
            if t.b(b).bound {
                lemma_local_leader(cfg, t, u, v, b);
            }
        }
        assert forall|b: Ballot| #[trigger] same_base(t.b(b), u.b(b)) by {
            assert(local_ballot(t, u, b));
        }
        lemma_pairs(cfg, t, u);
        assert forall|w: Voter| #[trigger] voter_ok(cfg, u, w) by {
            if w != v {
                let h = t.v(w).sync;
                assert(u.v(w) == t.v(w));
                assert forall|c: Cmd| #[trigger] (u.b(h).acc)(c).contains(w) implies (t.b(h).acc)(
                    c,
                ).contains(w) by {
                    assert(acts_on(cfg, t, u, v, h, c));
                }
                assert forall|c: Cmd| #[trigger] (u.b(h).vote)(w, c) == (t.b(h).vote)(w, c) by {
                    assert(acts_on(cfg, t, u, v, h, c));
                }
                lemma_same_voter(cfg, t, u, w);
            }
        }
        assert forall|b: Ballot, w: Voter| #[trigger] report_ok(cfg, u, b, w) by {
            assert(local_ballot(t, u, b));
            if w != v {
                assert(u.v(w) == t.v(w));
            }
            lemma_same_report(cfg, t, u, b, w);
        }
    }
}

/// The leader of a ballot commits still what it had.
proof fn lemma_local_leader(cfg: Config, t: World, u: World, v: Voter, b: Ballot)
    requires
        local(cfg, t, u, v),
        goes_on(cfg, t, u),
        t.b(b).bound,
    ensures
        leader_ok(cfg, u, b),
{
    let l = (cfg.leader)(b);
    assert(local_ballot(t, u, b));
    assert(leader_ok(cfg, t, b));
    assert(grows_voter(t, u, l));
    lemma_grows(cfg, t, u);
    if l != v {
        assert(u.v(l) == t.v(l));
    }
    assert forall|k: int| #[trigger] u.b(b).is_gap(k) implies k < u.v(l).rows.len() && u.v(
        l,
    ).rows[k] == u.b(b).order[k] || u.dead(cfg, b) by {
        assert(t.b(b).is_gap(k));
    }
}

/// The rows of a voter are as they were.
pub open spec fn keeps_rows(s: VoterState, r: VoterState) -> bool {
    &&& r.rows == s.rows && r.exec == s.exec
    &&& forall|c: Cmd| #[trigger] runs(s.rows, c) ==> (r.rec)(c) == (s.rec)(c)
}

/// The parts of a voter that did not execute or catch up.
pub proof fn lemma_rows_stay(cfg: Config, t: World, u: World, v: Voter)
    requires
        goes_on(cfg, t, u),
        keeps_rows(t.v(v), u.v(v)),
        u.v(v).sync <= u.v(v).prom,
        u.b(u.v(v).sync).bound,
        forall|c: Cmd| #[trigger] record_ok(cfg, u, v, c),
        forall|c: Cmd, d: Cmd| #[trigger] commits_deps(u, v, c, d),
    ensures
        voter_ok(cfg, u, v),
{
    let (s, r) = (t.v(v), u.v(v));
    lemma_grows(cfg, t, u);
    assert(voter_ok(cfg, t, v));
    assert forall|i: int| 0 <= i < r.rows.len() implies r.commits((#[trigger] r.rows[i]).cmd) && (
    r.rec)(r.rows[i].cmd).what == r.rows[i].what by {
        assert(s.commits(s.rows[i].cmd));
        assert(runs(s.rows, s.rows[i].cmd));
    }
}

/// `late` keeps the invariant.
pub proof fn lemma_late_keeps(cfg: Config, t: World, u: World, v: Voter, b: Ballot)
    requires
        inv(cfg, t),
        late(cfg, t, u, v, b),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    assert(voter_ok(cfg, t, v));
    assert(local(cfg, t, u, v));
    lemma_local(cfg, t, u, v);
    lemma_grows(cfg, t, u);
    assert forall|c: Cmd| #[trigger] record_ok(cfg, u, v, c) by {
        assert(record_ok(cfg, t, v, c));
    }
    assert forall|c: Cmd, d: Cmd| #[trigger] commits_deps(u, v, c, d) by {
        assert(commits_deps(t, v, c, d));
    }
    lemma_rows_stay(cfg, t, u, v);
}

/// `pre_accept` keeps the invariant.
pub proof fn lemma_pre_accept_keeps(
    cfg: Config,
    t: World,
    u: World,
    v: Voter,
    b: Ballot,
    c: Cmd,
    what: What,
    path: int,
    voted: bool,
)
    requires
        inv(cfg, t),
        pre_accept(cfg, t, u, v, b, c, what, path, voted),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let s = t.v(v);
    lemma_executed_rows(cfg, t, v);
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    assert forall|h: Ballot, d: Cmd| #[trigger] acts_on(cfg, t, u, v, h, d) by {}
    assert(local(cfg, t, u, v));
    lemma_local(cfg, t, u, v);
    lemma_grows(cfg, t, u);
    assert forall|d: Cmd| #[trigger] record_ok(cfg, u, v, d) by {
        assert(record_ok(cfg, t, v, d));
    }
    assert forall|d: Cmd, e: Cmd| #[trigger] commits_deps(u, v, d, e) by {
        assert(commits_deps(t, v, d, e));
    }
    lemma_rows_stay(cfg, t, u, v);
}

/// `accept` keeps the invariant.
pub proof fn lemma_accept_keeps(cfg: Config, t: World, u: World, v: Voter, b: Ballot, c: Cmd)
    requires
        inv(cfg, t),
        accept(cfg, t, u, v, b, c),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    lemma_executed_rows(cfg, t, v);
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    assert forall|h: Ballot, d: Cmd| #[trigger] acts_on(cfg, t, u, v, h, d) by {}
    assert(local(cfg, t, u, v));
    lemma_local(cfg, t, u, v);
    lemma_grows(cfg, t, u);
    assert forall|d: Cmd| #[trigger] record_ok(cfg, u, v, d) by {
        assert(record_ok(cfg, t, v, d));
    }
    assert forall|d: Cmd, e: Cmd| #[trigger] commits_deps(u, v, d, e) by {
        assert(commits_deps(t, v, d, e));
    }
    lemma_rows_stay(cfg, t, u, v);
}

/// A command whose dependencies a voter all committed has its place, once
/// decided.
pub proof fn lemma_commits_grounded(cfg: Config, t: World, v: Voter, x: Item)
    requires
        inv(cfg, t),
        t.decided(cfg, x),
        forall|d: Cmd| #[trigger] x.what.deps.contains(d) ==> t.v(v).commits(d),
    ensures
        grounded(cfg, t, x),
{
    let s = t.v(v);
    let what = |d: Cmd| (s.rec)(d).what;
    assert(voter_ok(cfg, t, v));
    assert forall|d: Cmd| #[trigger] x.what.deps.contains(d) implies grounded(
        cfg,
        t,
        Item { cmd: d, what: what(d) },
    ) by {
        assert(record_ok(cfg, t, v, d));
        assert(s.commits(d));
    }
    lemma_grounded(cfg, t, x, what);
}

/// `install_entry` keeps the invariant.
pub proof fn lemma_install_entry_keeps(cfg: Config, t: World, u: World, v: Voter, c: Cmd)
    requires
        inv(cfg, t),
        install_entry(cfg, t, u, v, c),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let (s, r) = (t.v(v), u.v(v));
    let b = s.sync;
    let e = (s.copy)(c)->Some_0;
    let x = Item { cmd: c, what: e.what };
    lemma_executed_rows(cfg, t, v);
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    assert(ballot_ok(cfg, t, b));
    assert(entry_ok(cfg, t, b, c));
    assert forall|h: Ballot| #[trigger] local_ballot(t, u, h) by {}
    assert forall|d: Cmd| #[trigger] r.holds(d) <==> s.holds(d) by {}
    assert forall|h: Ballot, d: Cmd| #[trigger] acts_on(cfg, t, u, v, h, d) by {}
    assert(local(cfg, t, u, v));
    lemma_local(cfg, t, u, v);
    lemma_grows(cfg, t, u);
    if (r.rec)(c).ph is Commit {
        lemma_commits_grounded(cfg, t, v, x);
    }
    assert forall|d: Cmd| #[trigger] record_ok(cfg, u, v, d) by {
        assert(record_ok(cfg, t, v, d));
    }
    assert forall|d: Cmd, e: Cmd| #[trigger] commits_deps(u, v, d, e) by {
        assert(commits_deps(t, v, d, e));
    }
    lemma_rows_stay(cfg, t, u, v);
}

/// `learn` keeps the invariant.
pub proof fn lemma_learn_keeps(cfg: Config, t: World, u: World, v: Voter, c: Cmd)
    requires
        inv(cfg, t),
        learn(cfg, t, u, v, c),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let (s, r) = (t.v(v), u.v(v));
    let x = Item { cmd: c, what: (t.b(s.sync).prop)(c)->Some_0 };
    lemma_executed_rows(cfg, t, v);
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    assert forall|d: Cmd| #[trigger] r.holds(d) implies s.holds(d) by {}
    assert forall|h: Ballot, d: Cmd| #[trigger] acts_on(cfg, t, u, v, h, d) by {}
    assert(local(cfg, t, u, v));
    lemma_local(cfg, t, u, v);
    lemma_grows(cfg, t, u);
    assert(t.decided_at(cfg, s.sync, x));
    lemma_commits_grounded(cfg, t, v, x);
    assert forall|d: Cmd| #[trigger] record_ok(cfg, u, v, d) by {
        assert(record_ok(cfg, t, v, d));
    }
    assert forall|d: Cmd, e: Cmd| #[trigger] commits_deps(u, v, d, e) by {
        assert(commits_deps(t, v, d, e));
    }
    lemma_rows_stay(cfg, t, u, v);
}

/// What a voter executes is the next of its decided records, if it has more
/// of them than it executed.
pub proof fn lemma_executes_next(cfg: Config, t: World, v: Voter, c: Cmd)
    requires
        inv(cfg, t),
        t.v(v).commits(c),
        !runs(t.v(v).exec, c),
        forall|d: Cmd| #[trigger] (t.v(v).rec)(c).what.deps.contains(d) ==> runs(t.v(v).exec, d),
    ensures
        ({
            let s = t.v(v);
            let x = Item { cmd: c, what: (s.rec)(c).what };
            &&& runs_decided(cfg, t, s.exec)
            &&& runs_decided(cfg, t, s.exec.push(x))
            &&& s.rows.len() > s.exec.len() ==> s.rows[s.exec.len() as int] == x
            &&& s.rows.len() == s.exec.len() ==> s.rows == s.exec
        }),
{
    let s = t.v(v);
    let x = Item { cmd: c, what: (s.rec)(c).what };
    let n = s.exec.len() as int;
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    lemma_executed_rows(cfg, t, v);
    let e = choose|e: Seq<Item>| #[trigger] runs_decided(cfg, t, e) && e.len() > 0 && e.last() == x;
    assert(t.decided(cfg, e[e.len() - 1]));
    lemma_push(cfg, t, s.exec, x);
    if s.rows.len() > n {
        theorem_one_order(cfg, t, s.exec.push(x), s.rows);
        assert(s.exec.push(x)[n] == s.rows[n]);
    } else {
        assert(s.rows =~= s.exec);
    }
}

/// `execute` keeps the invariant.
pub proof fn lemma_execute_keeps(cfg: Config, t: World, u: World, v: Voter, c: Cmd)
    requires
        inv(cfg, t),
        execute(t, u, v, c),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let (s, r) = (t.v(v), u.v(v));
    let x = Item { cmd: c, what: (s.rec)(c).what };
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    lemma_runs_push(s.exec, x);
    lemma_runs_push(s.rows, x);
    lemma_executes_next(cfg, t, v, c);
    assert forall|h: Ballot, d: Cmd| #[trigger] acts_on(cfg, t, u, v, h, d) by {}
    assert(local(cfg, t, u, v));
    lemma_local(cfg, t, u, v);
    lemma_grows(cfg, t, u);
    assert forall|i: int| 0 <= i < r.rows.len() implies r.commits((#[trigger] r.rows[i]).cmd) && (
    r.rec)(r.rows[i].cmd).what == r.rows[i].what by {
        if i < s.rows.len() {
            assert(r.rows[i] == s.rows[i]);
        }
    }
    assert forall|d: Cmd| #[trigger] record_ok(cfg, u, v, d) by {
        assert(record_ok(cfg, t, v, d));
    }
    assert forall|d: Cmd, e: Cmd| #[trigger] commits_deps(u, v, d, e) by {
        assert(commits_deps(t, v, d, e));
    }
}

/// `catch_up` keeps the invariant.
pub proof fn lemma_catch_up_keeps(cfg: Config, t: World, u: World, v: Voter, from: Voter)
    requires
        inv(cfg, t),
        catch_up(t, u, v, from),
    ensures
        inv(cfg, u),
        grows(t, u),
{
    let (s, r) = (t.v(v), u.v(v));
    let n = s.rows.len() as int;
    let other = t.v(from).exec;
    let x = other[n];
    lemma_executed_rows(cfg, t, v);
    lemma_executed_rows(cfg, t, from);
    assert(voter_ok(cfg, t, v));
    lemma_runs_push(s.rows, x);
    assert(r.rows =~= other.take(n + 1));
    lemma_decided_prefix(cfg, t, r.rows, other);
    lemma_grounded_in(cfg, t, other, n);
    assert(!runs(s.rows, x.cmd)) by {
        if runs(s.rows, x.cmd) {
            let i = choose|i: int| 0 <= i < s.rows.len() && (#[trigger] s.rows[i]).cmd == x.cmd;
            assert(other[i] == s.rows[i]);
        }
    }
    assert forall|h: Ballot, d: Cmd| #[trigger] acts_on(cfg, t, u, v, h, d) by {}
    assert(local(cfg, t, u, v));
    lemma_local(cfg, t, u, v);
    lemma_grows(cfg, t, u);
    assert forall|i: int| 0 <= i < r.rows.len() implies r.commits((#[trigger] r.rows[i]).cmd) && (
    r.rec)(r.rows[i].cmd).what == r.rows[i].what by {
        if i < n {
            assert(r.rows[i] == s.rows[i]);
            assert(runs(s.rows, s.rows[i].cmd));
        }
    }
    assert forall|d: Cmd| #[trigger] record_ok(cfg, u, v, d) by {
        assert(record_ok(cfg, t, v, d));
    }
    assert forall|d: Cmd, e: Cmd| #[trigger] commits_deps(u, v, d, e) by {
        assert(commits_deps(t, v, d, e));
        if d == x.cmd && x.what.deps.contains(e) {
            assert(closed(other, n));
            assert(other.take(n) =~= s.rows);
            assert(runs(s.rows, e));
        }
    }
}

} // verus!
