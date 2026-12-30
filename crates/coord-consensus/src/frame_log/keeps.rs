//! Every step but a new ballot's Sync keeps the invariant.
//!
//! A step only adds: votes, installations, commands at a leader's end. What it
//! adds, a voter adds at the ballot it promised last. So nothing becomes
//! possible to decide that was not before (`lemma_may`), and what was said
//! of the other voters and ballots still holds.
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;

verus! {

/// What every step does at most.
pub open spec fn grows(w: World, w2: World) -> bool {
    &&& forall|v: Voter| (#[trigger] (w.v)(v)).prom <= (w2.v)(v).prom
    &&& forall|b: Ballot|
        {
            &&& (#[trigger] (w.b)(b)).sync is Some ==> (w2.b)(b).sync == (w.b)(b).sync
            &&& starts((w.b)(b).prop, (w2.b)(b).prop)
        }
    &&& forall|b: Ballot, v: Voter| #[trigger] added(w, w2, b, v)
}

/// What a step adds of a voter at a ballot.
pub open spec fn added(w: World, w2: World, b: Ballot, v: Voter) -> bool {
    let s = (w.b)(b);
    let t = (w2.b)(b);
    &&& (s.inst)(v) ==> (t.inst)(v)
    &&& (w.v)(v).prom != b ==> (t.inst)(v) == (s.inst)(v) && (t.ack)(v) == (s.ack)(v) && (t.fast)(v)
        == (s.fast)(v)
    &&& starts((s.ack)(v), (t.ack)(v))
    &&& forall|x: Log| #[trigger] (s.fast)(v).contains(x) ==> (t.fast)(v).contains(x)
    &&& (s.report)(v) is Some ==> (t.report)(v) == (s.report)(v)
}

/// Nothing becomes possible to decide.
pub proof fn lemma_may(cfg: Config, w: World, w2: World, b: Ballot, x: Log)
    requires
        cfg.ok(),
        grows(w, w2),
        may(cfg, w2, b, x),
    ensures
        may(cfg, w, b, x),
{
    assert forall|m: Voter| #[trigger] may_ack(w2, b, x, m) implies may_ack(w, b, x, m) by {
        assert(added(w, w2, b, m));
        assert((w.v)(m).prom <= (w2.v)(m).prom);
    }
    if may_slow(cfg, w2, b, x) {
        let q = choose|q: Set<Voter>| #[trigger]
            cfg.majority(q) && forall|m: Voter| #[trigger] q.contains(m) ==> may_ack(w2, b, x, m);
        assert(may_slow(cfg, w, b, x));
    } else {
        assert forall|m: Voter| #[trigger] (cfg.fast)(b).contains(m) implies may_ack(w, b, x, m)
            || (m != (cfg.leader)(b) && ((w.b)(b).fast)(m).contains(x)) by {
            assert(added(w, w2, b, m));
        }
        let p = (w.b)(b).prop;
        let p2 = (w2.b)(b).prop;
        assert(starts(p, p2));
        assert(agree(x, p)) by {
            if starts(x, p2) {
                lemma_agree(x, p, p2);
            }
        }
        assert(may_fast(cfg, w, b, x));
    }
}

/// What was so of a majority stays so.
pub proof fn lemma_stays(cfg: Config, w: World, w2: World, b: Ballot)
    requires
        cfg.ok(),
        grows(w, w2),
    ensures
        settled(cfg, w, b) ==> settled(cfg, w2, b),
        over(cfg, w, b) ==> over(cfg, w2, b),
        blocked(cfg, w, b) ==> blocked(cfg, w2, b),
        (w.b)(b).sync is Some && complete(cfg, w, b) ==> complete(cfg, w2, b),
        forall|x: Log| decided(cfg, w, b, x) ==> #[trigger] decided(cfg, w2, b, x),
{
    assert forall|c: Ballot| #[trigger] settled(cfg, w, c) implies settled(cfg, w2, c) by {
        let q = choose|q: Set<Voter>| #[trigger]
            cfg.majority(q) && forall|m: Voter| #[trigger] q.contains(m) ==> ((w.b)(c).inst)(m);
        assert forall|m: Voter| #[trigger] q.contains(m) implies ((w2.b)(c).inst)(m) by {
            assert(added(w, w2, c, m));
        }
    }
    if over(cfg, w, b) {
        let c = choose|c: Ballot| c > b && #[trigger] settled(cfg, w, c);
        assert(settled(cfg, w2, c));
    }
    if blocked(cfg, w, b) {
        let q = choose|q: Set<Voter>| #[trigger]
            cfg.majority(q) && forall|m: Voter| #[trigger]
                q.contains(m) ==> (w.v)(m).prom > b && !((w.b)(b).inst)(m);
        assert forall|m: Voter| #[trigger] q.contains(m) implies (w2.v)(m).prom > b && !((w2.b)(
            b,
        ).inst)(m) by {
            assert(added(w, w2, b, m));
            assert((w.v)(m).prom <= (w2.v)(m).prom);
        }
    }
    if (w.b)(b).sync is Some && complete(cfg, w, b) {
        assert forall|a: Ballot, x: Log| a < b && #[trigger] may(cfg, w2, a, x) implies starts(
            x,
            (w2.b)(b).sync->0,
        ) by {
            lemma_may(cfg, w, w2, a, x);
        }
    }
    assert forall|x: Log| decided(cfg, w, b, x) implies #[trigger] decided(cfg, w2, b, x) by {
        assert(starts((w.b)(b).prop, (w2.b)(b).prop));
        if decided_slow(cfg, w, b, x) {
            let q = choose|q: Set<Voter>| #[trigger]
                cfg.majority(q) && forall|m: Voter| #[trigger]
                    q.contains(m) ==> starts(x, ((w.b)(b).ack)(m));
            assert forall|m: Voter| #[trigger] q.contains(m) implies starts(
                x,
                ((w2.b)(b).ack)(m),
            ) by {
                assert(added(w, w2, b, m));
            }
        } else {
            assert forall|m: Voter| #[trigger] (cfg.fast)(b).contains(m) implies starts(
                x,
                ((w2.b)(b).ack)(m),
            ) || (m != (cfg.leader)(b) && ((w2.b)(b).fast)(m).contains(x)) by {
                assert(added(w, w2, b, m));
            }
            assert(decided_fast(cfg, w2, b, x));
        }
    }
}

/// What was known is known.
pub proof fn lemma_known(cfg: Config, w: World, w2: World, x: Log)
    requires
        cfg.ok(),
        grows(w, w2),
        known(cfg, w, x),
    ensures
        known(cfg, w2, x),
{
    let (b, g) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(x, g);
    lemma_stays(cfg, w, w2, b);
    assert(decided(cfg, w2, b, g));
}

/// What a voter showed of a ballot it can vote at no more, it still shows.
pub proof fn lemma_shows(
    cfg: Config,
    w: World,
    w2: World,
    v: Voter,
    label: Ballot,
    acc: Log,
    full: Log,
)
    requires
        grows(w, w2),
        shows(cfg, w, v, label, acc, full),
        ((w2.b)(label).ack)(v) == ((w.b)(label).ack)(v),
        ((w2.b)(label).fast)(v) == ((w.b)(label).fast)(v),
    ensures
        shows(cfg, w2, v, label, acc, full),
{
    let p = (w.b)(label).prop;
    let p2 = (w2.b)(label).prop;
    assert(starts(p, p2));
    assert forall|x: Log| #[trigger] ((w2.b)(label).fast)(v).contains(x) implies starts(x, full)
        || !agree(x, p2) by {
        if agree(x, p2) && !starts(x, full) {
            if starts(x, p2) {
                lemma_agree(x, p, p2);
            }
            assert(agree(x, p));
            assert(((w.b)(label).fast)(v).contains(x));
        }
    }
}

/// A report stays what it was.
pub proof fn lemma_said(cfg: Config, w: World, w2: World, b: Ballot, v: Voter)
    requires
        cfg.ok(),
        grows(w, w2),
        said_ok(cfg, w, b, v),
        ((w.b)(b).report)(v) is Some,
    ensures
        said_ok(cfg, w2, b, v),
{
    let r = said(w, b, v);
    assert(added(w, w2, b, v));
    assert((w.v)(v).prom <= (w2.v)(v).prom);
    assert(said(w2, b, v) == r);
    assert(added(w, w2, r.label, v));
    assert forall|a: Ballot| a < b && #[trigger] ((w2.b)(a).inst)(v) implies a <= r.label by {
        assert(added(w, w2, a, v));
    }
    lemma_stays(cfg, w, w2, r.label);
    if shows(cfg, w, v, r.label, r.acc, r.full()) {
        lemma_shows(cfg, w, w2, v, r.label, r.acc, r.full());
    }
}

/// Nothing was said of a voter that the step did not touch, that is not still
/// so.
pub proof fn lemma_voter(cfg: Config, w: World, w2: World, v: Voter)
    requires
        cfg.ok(),
        grows(w, w2),
        inv(cfg, w),
        (w2.v)(v) == (w.v)(v),
        ({
            let b = (w.v)(v).label;
            &&& ((w2.b)(b).ack)(v) == ((w.b)(b).ack)(v)
            &&& ((w2.b)(b).fast)(v) == ((w.b)(b).fast)(v)
            &&& (w.b)(b).live && v == (cfg.leader)(b) ==> (w2.b)(b).live
        }),
    ensures
        voter_ok(cfg, w2, v),
{
    let s = (w.v)(v);
    assert(voter_ok(cfg, w, v));
    assert(added(w, w2, s.label, v));
    lemma_stays(cfg, w, w2, s.label);
    if shows(cfg, w, v, s.label, s.acc, s.full()) {
        lemma_shows(cfg, w, w2, v, s.label, s.acc, s.full());
    }
    if s.com.len() > 0 {
        lemma_known(cfg, w, w2, s.com);
    }
}

/// Nor of a ballot.
pub proof fn lemma_ballot(cfg: Config, w: World, w2: World, b: Ballot)
    requires
        cfg.ok(),
        grows(w, w2),
        inv(cfg, w),
        (w2.b)(b).sync == (w.b)(b).sync,
        (w.b)(b).sync is None ==> (w2.b)(b) == (BallotState {
            report: (w2.b)(b).report,
            live: (w2.b)(b).live,
            ..(w.b)(b)
        }),
        (w2.b)(b).live ==> {
            &&& (w.b)(b).live
            &&& (w2.b)(b).prop == (w.b)(b).prop
            &&& (w2.v)((cfg.leader)(b)).acc == (w.v)((cfg.leader)(b)).acc
            &&& (w2.v)((cfg.leader)(b)).tail == (w.v)((cfg.leader)(b)).tail
            &&& (w2.v)((cfg.leader)(b)).prom == (w.v)((cfg.leader)(b)).prom
            &&& (w2.v)((cfg.leader)(b)).label == (w.v)((cfg.leader)(b)).label
            &&& ((w2.b)(b).ack)((cfg.leader)(b)).len() <= (w2.v)((cfg.leader)(b)).durable
        },
    ensures
        ballot_ok(cfg, w2, b),
{
    assert(ballot_ok(cfg, w, b));
    lemma_stays(cfg, w, w2, b);
    assert(added(w, w2, b, (cfg.leader)(b)));
    let s = (w.b)(b);
    let t = (w2.b)(b);
    if s.sync is Some {
        assert(starts(s.prop, t.prop));
        assert(starts(t.sync->0, t.prop));
    }
}

/// Nor of a voter's votes at a ballot.
pub proof fn lemma_votes(cfg: Config, w: World, w2: World, b: Ballot, v: Voter)
    requires
        grows(w, w2),
        inv(cfg, w),
        (w.v)(v).label <= (w2.v)(v).label,
        (w2.b)(b).sync == (w.b)(b).sync || (w.b)(b).sync is None,
        ((w2.b)(b).inst)(v) == ((w.b)(b).inst)(v),
        ((w2.b)(b).ack)(v) == ((w.b)(b).ack)(v),
        ((w2.b)(b).fast)(v) == ((w.b)(b).fast)(v),
    ensures
        votes_ok(cfg, w2, b, v),
{
    assert(votes_ok(cfg, w, b, v));
    assert(starts((w.b)(b).prop, (w2.b)(b).prop));
}

pub proof fn lemma_propose(cfg: Config, w: World, b: Ballot, c: int, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        propose(cfg, w, b, c, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let l = (cfg.leader)(b);
    assert(ballot_ok(cfg, w, b));
    let p = (w.b)(b).prop;
    assert(starts(p, p.push(c)));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, v: Voter| #[trigger] added(w, w2, x, v) by {}
    }
    assert forall|x: Ballot| #[trigger] ballot_ok(cfg, w2, x) by {
        assert(ballot_ok(cfg, w, x));
        if x == b {
            lemma_stays(cfg, w, w2, b);
        } else {
            lemma_ballot(cfg, w, w2, x);
        }
    }
    assert forall|x: Ballot, v: Voter| #[trigger] votes_ok(cfg, w2, x, v) by {
        lemma_votes(cfg, w, w2, x, v);
    }
    assert forall|v: Voter| #[trigger] voter_ok(cfg, w2, v) by {
        if v != l {
            lemma_voter(cfg, w, w2, v);
        } else {
            let s = (w.v)(l);
            let t = (w2.v)(l);
            assert(voter_ok(cfg, w, l));
            assert(votes_ok(cfg, w, b, l));
            lemma_stays(cfg, w, w2, b);
            assert(starts(((w2.b)(b).ack)(l), t.acc));
            assert(shows(cfg, w2, l, b, t.acc, t.full()));
            if s.com.len() > 0 {
                lemma_known(cfg, w, w2, s.com);
            }
        }
    }
    assert forall|x: Ballot, v: Voter| #[trigger] said_ok(cfg, w2, x, v) by {
        assert(said_ok(cfg, w, x, v));
        if ((w.b)(x).report)(v) is Some {
            lemma_said(cfg, w, w2, x, v);
        }
    }
}

/// A step of one voter `v` at one ballot `b` keeps all else.
pub proof fn lemma_one(cfg: Config, w: World, w2: World, b: Ballot, v: Voter)
    requires
        cfg.ok(),
        inv(cfg, w),
        grows(w, w2),
        // Only this voter moved, and no ballot but this one gained anything.
        forall|u: Voter| u != v ==> #[trigger] (w2.v)(u) == (w.v)(u),
        (w.v)(v).label <= (w2.v)(v).label,
        forall|x: Ballot|
            x != b ==> #[trigger] (w2.b)(x) == (BallotState { live: (w2.b)(x).live, ..(w.b)(x) }),
        forall|u: Voter|
            u != v ==> {
                &&& #[trigger] ((w2.b)(b).inst)(u) == ((w.b)(b).inst)(u)
                &&& ((w2.b)(b).ack)(u) == ((w.b)(b).ack)(u)
                &&& ((w2.b)(b).fast)(u) == ((w.b)(b).fast)(u)
                &&& ((w2.b)(b).report)(u) == ((w.b)(b).report)(u)
            },
        // Who leads: `v` may have stopped, and no one began.
        forall|x: Ballot|
            {
                &&& #[trigger] (w2.b)(x).live ==> (w.b)(x).live
                &&& (w.b)(x).live && (cfg.leader)(x) != v ==> (w2.b)(x).live
            },
        // What the step has to show of itself.
        voter_ok(cfg, w2, v),
        forall|x: Ballot| x == b || (cfg.leader)(x) == v ==> #[trigger] ballot_ok(cfg, w2, x),
        votes_ok(cfg, w2, b, v),
        said_ok(cfg, w2, b, v),
        (w2.b)(b).sync == (w.b)(b).sync,
    ensures
        inv(cfg, w2),
{
    assert forall|x: Ballot| #[trigger] ballot_ok(cfg, w2, x) by {
        if x != b && (cfg.leader)(x) != v {
            assert(ballot_ok(cfg, w, x));
            assert((w2.v)((cfg.leader)(x)) == (w.v)((cfg.leader)(x)));
            lemma_ballot(cfg, w, w2, x);
        }
    }
    assert forall|x: Ballot, u: Voter| #[trigger] votes_ok(cfg, w2, x, u) by {
        if x != b || u != v {
            assert((w2.b)(x).sync == (w.b)(x).sync);
            assert(((w2.b)(x).inst)(u) == ((w.b)(x).inst)(u));
            lemma_votes(cfg, w, w2, x, u);
        }
    }
    assert forall|u: Voter| #[trigger] voter_ok(cfg, w2, u) by {
        if u != v {
            let x = (w.v)(u).label;
            assert(((w2.b)(x).inst)(u) == ((w.b)(x).inst)(u));
            lemma_voter(cfg, w, w2, u);
        }
    }
    assert forall|x: Ballot, u: Voter| #[trigger] said_ok(cfg, w2, x, u) by {
        if x != b || u != v {
            assert(((w2.b)(x).inst)(u) == ((w.b)(x).inst)(u));
            assert(said_ok(cfg, w, x, u));
            if ((w.b)(x).report)(u) is Some {
                lemma_said(cfg, w, w2, x, u);
            }
        }
    }
}

pub proof fn lemma_leader_durable(cfg: Config, w: World, b: Ballot, n: nat, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        leader_durable(cfg, w, b, n, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let l = (cfg.leader)(b);
    assert(ballot_ok(cfg, w, b));
    assert(voter_ok(cfg, w, l));
    assert(votes_ok(cfg, w, b, l));
    assert(said_ok(cfg, w, b, l));
    lemma_take((w.v)(l).acc, n as int);
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, v: Voter| #[trigger] added(w, w2, x, v) by {}
    }
    assert forall|x: Ballot| x == b || (cfg.leader)(x) == l implies #[trigger] ballot_ok(
        cfg,
        w2,
        x,
    ) by {
        assert(ballot_ok(cfg, w, x));
        lemma_ballot(cfg, w, w2, x);
    }
    if (w.v)(l).com.len() > 0 {
        lemma_known(cfg, w, w2, (w.v)(l).com);
    }
    assert(shows(cfg, w2, l, b, (w2.v)(l).acc, (w2.v)(l).full()));
    if ((w.b)(b).report)(l) is Some {
        lemma_said(cfg, w, w2, b, l);
    }
    lemma_one(cfg, w, w2, b, l);
}

pub proof fn lemma_accept(cfg: Config, w: World, v: Voter, b: Ballot, j: nat, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        accept(cfg, w, v, b, j, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let s = (w.v)(v);
    let t = (w2.v)(v);
    let p = (w.b)(b).prop;
    let f = p.take(j as int);
    assert(ballot_ok(cfg, w, b));
    assert(voter_ok(cfg, w, v));
    assert(votes_ok(cfg, w, b, v));
    assert(said_ok(cfg, w, b, v));
    lemma_take(p, j as int);
    assert(starts(((w.b)(b).ack)(v), f));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, u: Voter| #[trigger] added(w, w2, x, u) by {}
    }
    lemma_stays(cfg, w, w2, b);
    assert(starts(f, t.acc));
    assert(starts(s.acc, t.acc));
    if shows(cfg, w, v, b, s.acc, s.full()) {
        assert forall|x: Log| #[trigger] ((w2.b)(b).fast)(v).contains(x) implies starts(x, t.full())
            || !agree(x, p) by {
            if agree(x, p) {
                assert(starts(x, s.full()));
                if starts(t.acc, s.full()) {
                    assert(t.full() =~= s.full());
                } else if x.len() > t.acc.len() {
                    // What it held left the leader's log, so `x` did.
                    if starts(p, x) {
                        assert(starts(t.acc, x));
                    } else {
                        lemma_agree(t.acc, x, p);
                    }
                    assert(starts(t.acc, s.full()));
                } else {
                    if starts(p, x) {
                        lemma_same(t.acc, x);
                    } else {
                        lemma_agree(t.acc, x, p);
                    }
                }
            }
        }
        assert(shows(cfg, w2, v, b, t.acc, t.full()));
    }
    if s.com.len() > 0 {
        lemma_known(cfg, w, w2, s.com);
    }
    assert forall|x: Ballot| x == b || (cfg.leader)(x) == v implies #[trigger] ballot_ok(
        cfg,
        w2,
        x,
    ) by {
        assert(ballot_ok(cfg, w, x));
        lemma_ballot(cfg, w, w2, x);
    }
    if ((w.b)(b).report)(v) is Some {
        lemma_said(cfg, w, w2, b, v);
    }
    lemma_one(cfg, w, w2, b, v);
}

pub proof fn lemma_pre_accept(cfg: Config, w: World, v: Voter, b: Ballot, c: int, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        pre_accept(cfg, w, v, b, c, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let s = (w.v)(v);
    let t = (w2.v)(v);
    assert(ballot_ok(cfg, w, b));
    assert(voter_ok(cfg, w, v));
    assert(votes_ok(cfg, w, b, v));
    assert(said_ok(cfg, w, b, v));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, u: Voter| #[trigger] added(w, w2, x, u) by {}
    }
    lemma_stays(cfg, w, w2, b);
    assert(t.full() =~= s.full().push(c));
    assert(starts(s.full(), t.full()));
    if shows(cfg, w, v, b, s.acc, s.full()) {
        assert(shows(cfg, w2, v, b, t.acc, t.full()));
    }
    if s.com.len() > 0 {
        lemma_known(cfg, w, w2, s.com);
    }
    assert forall|x: Ballot| x == b || (cfg.leader)(x) == v implies #[trigger] ballot_ok(
        cfg,
        w2,
        x,
    ) by {
        assert(ballot_ok(cfg, w, x));
        lemma_ballot(cfg, w, w2, x);
    }
    if ((w.b)(b).report)(v) is Some {
        lemma_said(cfg, w, w2, b, v);
    }
    lemma_one(cfg, w, w2, b, v);
}

pub proof fn lemma_promise(cfg: Config, w: World, v: Voter, b: Ballot, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        promise(cfg, w, v, b, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let s = (w.v)(v);
    assert(voter_ok(cfg, w, v));
    assert(votes_ok(cfg, w, b, v));
    assert(said_ok(cfg, w, b, v));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, u: Voter| #[trigger] added(w, w2, x, u) by {}
    }
    lemma_stays(cfg, w, w2, s.label);
    if shows(cfg, w, v, s.label, s.acc, s.full()) {
        lemma_shows(cfg, w, w2, v, s.label, s.acc, s.full());
    }
    if s.com.len() > 0 {
        lemma_known(cfg, w, w2, s.com);
    }
    assert forall|x: Ballot| x == b || (cfg.leader)(x) == v implies #[trigger] ballot_ok(
        cfg,
        w2,
        x,
    ) by {
        assert(ballot_ok(cfg, w, x));
        lemma_ballot(cfg, w, w2, x);
    }
    let r = said(w2, b, v);
    assert(r.full() == s.full());
    assert forall|a: Ballot| a < b && #[trigger] ((w2.b)(a).inst)(v) implies a <= r.label by {
        assert(votes_ok(cfg, w, a, v));
    }
    lemma_votes(cfg, w, w2, b, v);
    lemma_one(cfg, w, w2, b, v);
}

pub proof fn lemma_restart(cfg: Config, w: World, v: Voter, n: nat, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        restart(cfg, w, v, n, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let s = (w.v)(v);
    let t = (w2.v)(v);
    let b = s.label;
    assert(voter_ok(cfg, w, v));
    assert(votes_ok(cfg, w, b, v));
    assert(ballot_ok(cfg, w, b));
    assert(said_ok(cfg, w, b, v));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, u: Voter| #[trigger] added(w, w2, x, u) by {}
    }
    lemma_stays(cfg, w, w2, b);
    lemma_take(s.acc, s.durable as int);
    lemma_take(s.com, n as int);
    assert(starts(t.com, t.acc));
    assert(starts(t.acc, s.acc));
    if s.durable == s.acc.len() {
        assert(t.acc =~= s.acc);
    }
    if shows(cfg, w, v, b, s.acc, s.full()) && ((w.b)(b).ack)(v).len() <= s.durable {
        assert(shows(cfg, w2, v, b, t.acc, t.full()));
    }
    if t.com.len() > 0 {
        let (d, g) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(s.com, g);
        assert(starts(t.com, g));
        lemma_known(cfg, w, w2, t.com);
    }
    assert forall|x: Ballot| x == b || (cfg.leader)(x) == v implies #[trigger] ballot_ok(
        cfg,
        w2,
        x,
    ) by {
        assert(ballot_ok(cfg, w, x));
        lemma_ballot(cfg, w, w2, x);
    }
    if ((w.b)(b).report)(v) is Some {
        lemma_said(cfg, w, w2, b, v);
    }
    lemma_votes(cfg, w, w2, b, v);
    lemma_one(cfg, w, w2, b, v);
}

} // verus!
