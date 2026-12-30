//! Learning, installing a Sync and binding one keep the invariant, and so does
//! any run.
//!
//! The heart is `lemma_selects`: what a candidate selects from a majority's
//! reports starts with all that any lower ballot may still decide. The newest
//! label among the reports is the ballot to ask, since no reporter voted above
//! it. A slow decision there is within the longest accepted log. A fast one is
//! within what any reporting member of the fast set holds.
use super::invariant::*;
use super::keeps::*;
use super::model::*;
use vstd::prelude::*;

verus! {

/// Where a known log stands from a ballot: on its leader's log, unless a
/// majority went on to a higher one.
pub proof fn lemma_place(cfg: Config, w: World, b: Ballot, x: Log)
    requires
        cfg.ok(),
        inv(cfg, w),
        known(cfg, w, x),
        x.len() > 0,
        (w.b)(b).sync is Some,
    ensures
        starts(x, (w.b)(b).prop) || over(cfg, w, b),
{
    let (d, g) = choose|d: Ballot, g: Log| #[trigger] decided(cfg, w, d, g) && starts(x, g);
    lemma_decided(cfg, w, d, g);
    assert(ballot_ok(cfg, w, b));
    if d < b && !over(cfg, w, b) {
        assert(starts(g, (w.b)(b).sync->0));
    }
}

pub proof fn lemma_learn(cfg: Config, w: World, v: Voter, g: Log, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        learn(cfg, w, v, g, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let s = (w.v)(v);
    let t = (w2.v)(v);
    let b = s.label;
    let p = (w.b)(b).prop;
    assert(voter_ok(cfg, w, v));
    assert(votes_ok(cfg, w, b, v));
    assert(ballot_ok(cfg, w, b));
    assert(said_ok(cfg, w, b, v));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, u: Voter| #[trigger] added(w, w2, x, u) by {}
    }
    lemma_stays(cfg, w, w2, b);
    lemma_known(cfg, w, w2, g);
    lemma_place(cfg, w, b, g);
    if starts(g, s.acc) {
        assert(starts(s.acc, s.full()));
        assert(t.tail =~= s.tail);
    }
    assert(t.full() =~= if starts(t.acc, s.full()) {
        s.full()
    } else {
        t.acc
    });
    if shows(cfg, w, v, b, s.acc, s.full()) && !over(cfg, w, b) && !starts(g, s.acc) {
        let a = ((w.b)(b).ack)(v);
        lemma_agree(a, g, p);
        assert(starts(a, g));
        assert forall|x: Log| #[trigger] ((w2.b)(b).fast)(v).contains(x) implies starts(x, t.full())
            || !agree(x, p) by {
            if agree(x, p) && !starts(g, s.full()) {
                assert(starts(x, s.full()));
                if starts(p, x) {
                    assert(starts(g, x));
                } else {
                    lemma_agree(x, g, p);
                }
            }
        }
        assert(shows(cfg, w2, v, b, t.acc, t.full()));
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

pub proof fn lemma_install(cfg: Config, w: World, v: Voter, b: Ballot, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        install(cfg, w, v, b, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let s = (w.v)(v);
    let t = (w2.v)(v);
    let log = (w.b)(b).sync->0;
    assert(voter_ok(cfg, w, v));
    assert(votes_ok(cfg, w, b, v));
    assert(ballot_ok(cfg, w, b));
    assert(said_ok(cfg, w, b, v));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, u: Voter| #[trigger] added(w, w2, x, u) by {}
    }
    lemma_stays(cfg, w, w2, b);
    if s.com.len() > 0 {
        lemma_place(cfg, w, b, s.com);
        lemma_known(cfg, w, w2, s.com);
    }
    assert(starts(s.com, t.acc));
    assert(starts(log, t.acc));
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

/// What a reporter of the newest label shows of what may be decided there.
proof fn lemma_reporter(
    cfg: Config,
    w: World,
    b: Ballot,
    q: Set<Voter>,
    top: Voter,
    log: Log,
    m: Voter,
)
    requires
        cfg.ok(),
        inv(cfg, w),
        selects(cfg, w, b, q, top, log),
        !over(cfg, w, said(w, b, top).label),
        q.contains(m),
    ensures
        ({
            let from = said(w, b, top).label;
            let r = said(w, b, m);
            &&& from < b
            &&& b <= (w.v)(m).prom
            &&& forall|a: Ballot| from < a < b ==> !#[trigger] ((w.b)(a).inst)(m)
            &&& ((w.b)(from).inst)(m) ==> r.label == from && shows(cfg, w, m, from, r.acc, r.full())
        }),
{
    assert(said_ok(cfg, w, b, m));
    assert(said_ok(cfg, w, b, top));
    assert(((w.b)(b).report)(m) is Some);
    assert(((w.b)(b).report)(top) is Some);
}

/// A selection starts with all that a lower ballot may decide.
pub proof fn lemma_selects(cfg: Config, w: World, b: Ballot, q: Set<Voter>, top: Voter, log: Log)
    requires
        cfg.ok(),
        inv(cfg, w),
        (w.b)(b).sync is None,
        !over(cfg, w, b),
        selects(cfg, w, b, q, top, log),
    ensures
        forall|a: Ballot, x: Log| a < b && #[trigger] may(cfg, w, a, x) ==> starts(x, log),
{
    let r = said(w, b, top);
    let from = r.label;
    let p = (w.b)(from).prop;
    assert(((w.b)(b).report)(top) is Some);
    assert(said_ok(cfg, w, b, top));
    if over(cfg, w, from) {
        // A majority installed a ballot between: one of them reported it.
        let c = choose|c: Ballot| c > from && #[trigger] settled(cfg, w, c);
        let s = choose|s: Set<Voter>| #[trigger]
            cfg.majority(s) && forall|m: Voter| #[trigger] s.contains(m) ==> ((w.b)(c).inst)(m);
        let m = lemma_meet(cfg, q, s);
        assert(ballot_ok(cfg, w, b));
        assert(((w.b)(b).report)(m) is Some);
        assert(said_ok(cfg, w, b, m));
        assert(false);
    }
    lemma_reporter(cfg, w, b, q, top, log, top);
    assert(starts(r.acc, log)) by {
        if exists|m: Voter| goes_on(cfg, w, b, q, from, r.acc, m) {
            let m = choose|m: Voter| #[trigger]
                goes_on(cfg, w, b, q, from, r.acc, m) && log == said(w, b, m).full();
        }
    }
    assert forall|a: Ballot, x: Log| a < b && #[trigger] may(cfg, w, a, x) implies starts(
        x,
        log,
    ) by {
        if x.len() > 0 {
            let s = if may_slow(cfg, w, a, x) {
                choose|s: Set<Voter>| #[trigger]
                    cfg.majority(s) && forall|m: Voter| #[trigger]
                        s.contains(m) ==> may_ack(w, a, x, m)
            } else {
                (cfg.fast)(a)
            };
            assert(cfg.majority(s));
            let m = lemma_meet(cfg, q, s);
            lemma_reporter(cfg, w, b, q, top, log, m);
            assert(votes_ok(cfg, w, a, m));
            assert(((w.b)(a).inst)(m));
            assert(ballot_ok(cfg, w, from));
            assert(votes_ok(cfg, w, from, top));
            if a < from {
                assert(starts(x, (w.b)(from).sync->0));
                assert(starts((w.b)(from).sync->0, ((w.b)(from).ack)(top)));
            } else if may_slow(cfg, w, a, x) {
                let y = said(w, b, m).acc;
                assert(starts(x, y));
                lemma_agree(y, r.acc, p);
                if starts(r.acc, y) {
                    lemma_same(r.acc, y);
                }
            } else {
                lemma_fast(cfg, w, b, q, top, log, x, m);
            }
        }
    }
}

/// The same for what may be decided fast at the newest label: every reporting
/// member of its fast set holds it.
proof fn lemma_fast(
    cfg: Config,
    w: World,
    b: Ballot,
    q: Set<Voter>,
    top: Voter,
    log: Log,
    x: Log,
    m: Voter,
)
    requires
        cfg.ok(),
        inv(cfg, w),
        selects(cfg, w, b, q, top, log),
        !over(cfg, w, said(w, b, top).label),
        may_fast(cfg, w, said(w, b, top).label, x),
        x.len() > 0,
        q.contains(m),
        (cfg.fast)(said(w, b, top).label).contains(m),
    ensures
        starts(x, log),
{
    let r = said(w, b, top);
    let from = r.label;
    let p = (w.b)(from).prop;
    assert forall|u: Voter| q.contains(u) && (cfg.fast)(from).contains(u) implies starts(
        x,
        #[trigger] said(w, b, u).full(),
    ) by {
        lemma_reporter(cfg, w, b, q, top, log, u);
        assert(votes_ok(cfg, w, from, u));
        assert(((w.b)(from).inst)(u));
        assert(starts(said(w, b, u).acc, said(w, b, u).full()));
    }
    lemma_reporter(cfg, w, b, q, top, log, top);
    lemma_reporter(cfg, w, b, q, top, log, m);
    assert(votes_ok(cfg, w, from, m));
    assert(said_ok(cfg, w, b, top));
    assert(((w.b)(b).report)(top) is Some);
    let full = said(w, b, m).full();
    assert(starts(x, full));
    if exists|u: Voter| goes_on(cfg, w, b, q, from, r.acc, u) {
        let u = choose|u: Voter| #[trigger]
            goes_on(cfg, w, b, q, from, r.acc, u) && log == said(w, b, u).full();
    } else {
        assert(!goes_on(cfg, w, b, q, from, r.acc, m));
        assert(agree(x, r.acc)) by {
            if starts(x, p) {
                lemma_agree(x, r.acc, p);
            }
        }
        if !starts(x, r.acc) {
            assert(starts(r.acc, full));
            assert(false);
        }
    }
}

pub proof fn lemma_bind(
    cfg: Config,
    w: World,
    b: Ballot,
    q: Set<Voter>,
    top: Voter,
    log: Log,
    w2: World,
)
    requires
        cfg.ok(),
        inv(cfg, w),
        bind(cfg, w, b, q, top, log, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    let l = (cfg.leader)(b);
    let s = (w.v)(l);
    let t = (w2.v)(l);
    assert(voter_ok(cfg, w, l));
    assert(ballot_ok(cfg, w, b));
    assert(votes_ok(cfg, w, b, l));
    assert(grows(w, w2)) by {
        assert forall|x: Ballot, u: Voter| #[trigger] added(w, w2, x, u) by {
            assert(votes_ok(cfg, w, x, u));
        }
    }
    lemma_stays(cfg, w, w2, b);
    // The new ballot.
    if over(cfg, w, b) {
        let c = choose|c: Ballot| c > b && #[trigger] settled(cfg, w, c);
        let m = choose|m: Set<Voter>| #[trigger]
            cfg.majority(m) && forall|u: Voter| #[trigger] m.contains(u) ==> ((w.b)(c).inst)(u);
        assert forall|u: Voter| #[trigger] m.contains(u) implies (w2.v)(u).prom > b && !((w2.b)(
            b,
        ).inst)(u) by {
            assert(votes_ok(cfg, w, c, u));
            assert(voter_ok(cfg, w, u));
        }
        assert(blocked(cfg, w2, b));
    } else {
        lemma_selects(cfg, w, b, q, top, log);
        assert forall|a: Ballot, x: Log| a < b && #[trigger] may(cfg, w2, a, x) implies starts(
            x,
            (w2.b)(b).sync->0,
        ) by {
            lemma_may(cfg, w, w2, a, x);
        }
        assert(complete(cfg, w2, b));
    }
    assert(ballot_ok(cfg, w2, b));
    assert forall|x: Ballot| #[trigger] ballot_ok(cfg, w2, x) by {
        if x != b {
            assert(ballot_ok(cfg, w, x));
            lemma_ballot(cfg, w, w2, x);
        }
    }
    assert forall|x: Ballot, u: Voter| #[trigger] votes_ok(cfg, w2, x, u) by {
        assert(votes_ok(cfg, w, x, u));
        if x != b || u != l {
            lemma_votes(cfg, w, w2, x, u);
        }
    }
    assert forall|u: Voter| #[trigger] voter_ok(cfg, w2, u) by {
        assert(voter_ok(cfg, w, u));
        if u != l {
            lemma_voter(cfg, w, w2, u);
        } else {
            assert(t.full() =~= log);
            assert(shows(cfg, w2, l, b, t.acc, t.full()));
            if s.com.len() > 0 {
                lemma_known(cfg, w, w2, s.com);
            }
        }
    }
    assert forall|x: Ballot, u: Voter| #[trigger] said_ok(cfg, w2, x, u) by {
        assert(said_ok(cfg, w, x, u));
        if ((w.b)(x).report)(u) is Some {
            lemma_said(cfg, w, w2, x, u);
        }
    }
}

// ---- Any run ----
pub proof fn lemma_init(cfg: Config)
    requires
        cfg.ok(),
    ensures
        inv(cfg, init(cfg)),
{
    let w = init(cfg);
    assert forall|v: Voter| #[trigger] voter_ok(cfg, w, v) by {
        assert(shows(cfg, w, v, 0, (w.v)(v).acc, (w.v)(v).full()));
    }
}

pub proof fn lemma_step(cfg: Config, w: World, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        step(cfg, w, w2),
    ensures
        inv(cfg, w2),
        grows(w, w2),
{
    if exists|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2) {
        let (b, c) = choose|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2);
        lemma_propose(cfg, w, b, c, w2);
    } else if exists|b: Ballot, n: nat| #[trigger] leader_durable(cfg, w, b, n, w2) {
        let (b, n) = choose|b: Ballot, n: nat| #[trigger] leader_durable(cfg, w, b, n, w2);
        lemma_leader_durable(cfg, w, b, n, w2);
    } else if exists|v: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, v, b, j, w2) {
        let (v, b, j) = choose|v: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, v, b, j, w2);
        lemma_accept(cfg, w, v, b, j, w2);
    } else if exists|v: Voter, b: Ballot, c: int| #[trigger] pre_accept(cfg, w, v, b, c, w2) {
        let (v, b, c) = choose|v: Voter, b: Ballot, c: int| #[trigger]
            pre_accept(cfg, w, v, b, c, w2);
        lemma_pre_accept(cfg, w, v, b, c, w2);
    } else if exists|v: Voter, g: Log| #[trigger] learn(cfg, w, v, g, w2) {
        let (v, g) = choose|v: Voter, g: Log| #[trigger] learn(cfg, w, v, g, w2);
        lemma_learn(cfg, w, v, g, w2);
    } else if exists|v: Voter, b: Ballot| #[trigger] promise(cfg, w, v, b, w2) {
        let (v, b) = choose|v: Voter, b: Ballot| #[trigger] promise(cfg, w, v, b, w2);
        lemma_promise(cfg, w, v, b, w2);
    } else if exists|b: Ballot, q: Set<Voter>, top: Voter, log: Log| #[trigger]
        bind(cfg, w, b, q, top, log, w2) {
        let (b, q, top, log) = choose|b: Ballot, q: Set<Voter>, top: Voter, log: Log| #[trigger]
            bind(cfg, w, b, q, top, log, w2);
        lemma_bind(cfg, w, b, q, top, log, w2);
    } else if exists|v: Voter, b: Ballot| #[trigger] install(cfg, w, v, b, w2) {
        let (v, b) = choose|v: Voter, b: Ballot| #[trigger] install(cfg, w, v, b, w2);
        lemma_install(cfg, w, v, b, w2);
    } else {
        let (v, n) = choose|v: Voter, n: nat| #[trigger] restart(cfg, w, v, n, w2);
        lemma_restart(cfg, w, v, n, w2);
    }
}

/// A run of the voters, from the start.
pub open spec fn run(cfg: Config, h: Seq<World>) -> bool {
    &&& h.len() > 0
    &&& h[0] == init(cfg)
    &&& forall|i: int| 0 <= i < h.len() - 1 ==> step(cfg, #[trigger] h[i], h[i + 1])
}

/// Every world of a run keeps the invariant, so all that is ever decided in it
/// is one log, and every voter executes that log.
pub proof fn theorem_run(cfg: Config, h: Seq<World>, i: int)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i < h.len(),
    ensures
        inv(cfg, h[i]),
    decreases i,
{
    if i == 0 {
        lemma_init(cfg);
    } else {
        theorem_run(cfg, h, i - 1);
        assert(step(cfg, h[i - 1], h[i - 1 + 1]));
        lemma_step(cfg, h[i - 1], h[i]);
    }
}

} // verus!
