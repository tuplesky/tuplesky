//! What holds after every step, and what follows from it.
//!
//! The one idea is `may`: what a ballot can still decide, by the votes that
//! were cast and those that voters may still cast. A later ballot's Sync starts
//! with all of it (`complete`). Votes only take from what may be decided, so
//! that stays true.
use super::model::*;
use vstd::prelude::*;

verus! {

// ---- What may still be decided ----
/// The voter may still vote at the ballot, or already voted for the log there.
pub open spec fn may_ack(w: World, b: Ballot, x: Log, m: Voter) -> bool {
    (w.v)(m).prom <= b || starts(x, ((w.b)(b).ack)(m))
}

pub open spec fn may_slow(cfg: Config, w: World, b: Ballot, x: Log) -> bool {
    exists|q: Set<Voter>| #[trigger]
        cfg.majority(q) && forall|m: Voter| #[trigger] q.contains(m) ==> may_ack(w, b, x, m)
}

pub open spec fn may_fast(cfg: Config, w: World, b: Ballot, x: Log) -> bool {
    &&& agree(x, (w.b)(b).prop)
    &&& forall|m: Voter| #[trigger]
        (cfg.fast)(b).contains(m) ==> may_ack(w, b, x, m) || (m != (cfg.leader)(b) && ((w.b)(
            b,
        ).fast)(m).contains(x))
}

pub open spec fn may(cfg: Config, w: World, b: Ballot, x: Log) -> bool {
    may_slow(cfg, w, b, x) || may_fast(cfg, w, b, x)
}

/// The Sync of `b` starts with all that a lower ballot may decide.
pub open spec fn complete(cfg: Config, w: World, b: Ballot) -> bool {
    forall|a: Ballot, x: Log| a < b && #[trigger] may(cfg, w, a, x) ==> starts(x, (w.b)(b).sync->0)
}

/// A majority installed the ballot's Sync.
pub open spec fn settled(cfg: Config, w: World, b: Ballot) -> bool {
    exists|q: Set<Voter>| #[trigger]
        cfg.majority(q) && forall|m: Voter| #[trigger] q.contains(m) ==> ((w.b)(b).inst)(m)
}

/// A majority installed a higher ballot's Sync.
pub open spec fn over(cfg: Config, w: World, b: Ballot) -> bool {
    exists|c: Ballot| c > b && #[trigger] settled(cfg, w, c)
}

/// A majority will never install the ballot's Sync.
pub open spec fn blocked(cfg: Config, w: World, b: Ballot) -> bool {
    exists|q: Set<Voter>| #[trigger]
        cfg.majority(q) && forall|m: Voter| #[trigger]
            q.contains(m) ==> (w.v)(m).prom > b && !((w.b)(b).inst)(m)
}

// ---- The invariant ----
pub open spec fn ballot_ok(cfg: Config, w: World, b: Ballot) -> bool {
    let s = (w.b)(b);
    let l = (cfg.leader)(b);
    &&& s.sync is None ==> s.prop.len() == 0 && !s.live && forall|v: Voter| !#[trigger] (s.inst)(v)
    &&& s.sync is Some ==> starts(s.sync->0, s.prop) && (complete(cfg, w, b) || (over(cfg, w, b)
        && blocked(cfg, w, b)))
    &&& s.live ==> {
        &&& s.sync is Some
        &&& follows(w, l, b)
        &&& (w.v)(l).acc == s.prop
        &&& (w.v)(l).tail.len() == 0
        &&& (s.ack)(l).len() <= (w.v)(l).durable
        &&& (s.inst)(l)
    }
}

/// What a voter voted at a ballot.
pub open spec fn votes_ok(cfg: Config, w: World, b: Ballot, v: Voter) -> bool {
    let s = (w.b)(b);
    &&& starts((s.ack)(v), s.prop)
    &&& (s.inst)(v) ==> s.sync is Some && b <= (w.v)(v).label && starts(s.sync->0, (s.ack)(v))
    &&& !(s.inst)(v) ==> (s.ack)(v).len() == 0 && forall|x: Log| !#[trigger] (s.fast)(v).contains(x)
    &&& v == (cfg.leader)(b) ==> forall|x: Log| !#[trigger] (s.fast)(v).contains(x)
}

/// What a voter holds with a label shows its votes at that ballot, unless a
/// majority went on to a higher one.
pub open spec fn shows(
    cfg: Config,
    w: World,
    v: Voter,
    label: Ballot,
    acc: Log,
    full: Log,
) -> bool {
    let s = (w.b)(label);
    &&& starts(acc, s.prop)
    &&& starts((s.ack)(v), acc)
    &&& forall|x: Log| #[trigger] (s.fast)(v).contains(x) ==> starts(x, full) || !agree(x, s.prop)
}

pub open spec fn voter_ok(cfg: Config, w: World, v: Voter) -> bool {
    let s = (w.v)(v);
    &&& s.label <= s.prom
    &&& (w.b)(s.label).sync is Some
    &&& ((w.b)(s.label).inst)(v)
    &&& s.durable <= s.acc.len()
    &&& s.durable < s.acc.len() ==> (w.b)(s.label).live && v == (cfg.leader)(s.label)
    &&& shows(cfg, w, v, s.label, s.acc, s.full()) || over(cfg, w, s.label)
    &&& ((w.b)(s.label).ack)(v).len() <= s.durable || over(cfg, w, s.label)
    &&& starts(s.com, s.acc)
    &&& s.com.len() > 0 ==> known(cfg, w, s.com)
}

pub open spec fn said_ok(cfg: Config, w: World, b: Ballot, v: Voter) -> bool {
    let r = said(w, b, v);
    ((w.b)(b).report)(v) is Some ==> {
        &&& b <= (w.v)(v).prom
        &&& r.label < b
        &&& ((w.b)(r.label).inst)(v)
        &&& forall|a: Ballot| a < b && #[trigger] ((w.b)(a).inst)(v) ==> a <= r.label
        &&& shows(cfg, w, v, r.label, r.acc, r.full()) || over(cfg, w, r.label)
    }
}

pub open spec fn inv(cfg: Config, w: World) -> bool {
    &&& forall|b: Ballot| #[trigger] ballot_ok(cfg, w, b)
    &&& forall|b: Ballot, v: Voter| #[trigger] votes_ok(cfg, w, b, v)
    &&& forall|v: Voter| #[trigger] voter_ok(cfg, w, v)
    &&& forall|b: Ballot, v: Voter| #[trigger] said_ok(cfg, w, b, v)
}

// ---- Logs ----
pub proof fn lemma_agree(a: Log, b: Log, c: Log)
    requires
        starts(a, c),
        starts(b, c),
    ensures
        agree(a, b),
{
    if a.len() <= b.len() {
        assert(starts(a, b));
    } else {
        assert(starts(b, a));
    }
}

pub proof fn lemma_take(a: Log, n: int)
    requires
        0 <= n <= a.len(),
    ensures
        starts(a.take(n), a),
{
}

/// The same log, one way and the other.
pub proof fn lemma_same(a: Log, b: Log)
    requires
        starts(a, b),
        a.len() == b.len(),
    ensures
        a == b,
{
    assert(a =~= b);
}

// ---- Majorities ----
/// Two majorities share a voter.
pub proof fn lemma_meet(cfg: Config, a: Set<Voter>, b: Set<Voter>) -> (m: Voter)
    requires
        cfg.ok(),
        cfg.majority(a),
        cfg.majority(b),
    ensures
        a.contains(m),
        b.contains(m),
{
    vstd::set_lib::lemma_len_subset(a, cfg.voters);
    vstd::set_lib::lemma_len_subset(b, cfg.voters);
    if a.disjoint(b) {
        vstd::set_lib::lemma_set_disjoint_lens(a, b);
        assert((a + b).subset_of(cfg.voters));
        vstd::set_lib::lemma_len_subset(a + b, cfg.voters);
        assert(false);
    }
    choose|m: Voter| a.contains(m) && b.contains(m)
}

// ---- What follows ----
/// What is decided may be decided, is on its leader's log, and, if it is
/// anything, a majority installed the ballot.
pub proof fn lemma_decided(cfg: Config, w: World, b: Ballot, x: Log)
    requires
        cfg.ok(),
        inv(cfg, w),
        decided(cfg, w, b, x),
    ensures
        may(cfg, w, b, x),
        starts(x, (w.b)(b).prop),
        x.len() > 0 ==> settled(cfg, w, b),
{
    if decided_slow(cfg, w, b, x) {
        let q = choose|q: Set<Voter>| #[trigger]
            cfg.majority(q) && forall|m: Voter| #[trigger]
                q.contains(m) ==> starts(x, ((w.b)(b).ack)(m));
        assert forall|m: Voter| #[trigger] q.contains(m) implies may_ack(w, b, x, m) && (x.len() > 0
            ==> ((w.b)(b).inst)(m)) by {
            assert(votes_ok(cfg, w, b, m));
        }
        let m = lemma_meet(cfg, q, q);
        assert(votes_ok(cfg, w, b, m));
        assert(may_slow(cfg, w, b, x));
    } else {
        let q = (cfg.fast)(b);
        assert(cfg.majority(q));
        assert forall|m: Voter| x.len() > 0 && #[trigger] q.contains(m) implies ((w.b)(b).inst)(
            m,
        ) by {
            assert(votes_ok(cfg, w, b, m));
        }
        assert(may_fast(cfg, w, b, x));
    }
}

/// A ballot that a majority installed is complete.
pub proof fn lemma_settled(cfg: Config, w: World, b: Ballot)
    requires
        cfg.ok(),
        inv(cfg, w),
        settled(cfg, w, b),
    ensures
        (w.b)(b).sync is Some,
        complete(cfg, w, b),
{
    let q = choose|q: Set<Voter>| #[trigger]
        cfg.majority(q) && forall|m: Voter| #[trigger] q.contains(m) ==> ((w.b)(b).inst)(m);
    let m = lemma_meet(cfg, q, q);
    assert(votes_ok(cfg, w, b, m));
    assert(ballot_ok(cfg, w, b));
    if blocked(cfg, w, b) {
        let p = choose|p: Set<Voter>| #[trigger]
            cfg.majority(p) && forall|m: Voter| #[trigger]
                p.contains(m) ==> (w.v)(m).prom > b && !((w.b)(b).inst)(m);
        let m = lemma_meet(cfg, p, q);
        assert(false);
    }
}

/// All that is ever decided, at any ballot, is one log.
pub proof fn theorem_one_log(cfg: Config, w: World, a: Ballot, x: Log, b: Ballot, y: Log)
    requires
        cfg.ok(),
        inv(cfg, w),
        a <= b,
        decided(cfg, w, a, x),
        decided(cfg, w, b, y),
    ensures
        agree(x, y),
{
    lemma_decided(cfg, w, a, x);
    lemma_decided(cfg, w, b, y);
    if a == b {
        lemma_agree(x, y, (w.b)(b).prop);
    } else if y.len() > 0 {
        lemma_settled(cfg, w, b);
        assert(ballot_ok(cfg, w, b));
        assert(starts(x, (w.b)(b).sync->0));
        lemma_agree(x, y, (w.b)(b).prop);
    } else {
        assert(starts(y, x));
    }
}

/// Every voter executes that log.
pub proof fn theorem_one_order(cfg: Config, w: World, u: Voter, v: Voter)
    requires
        cfg.ok(),
        inv(cfg, w),
    ensures
        agree((w.v)(u).com, (w.v)(v).com),
{
    let x = (w.v)(u).com;
    let y = (w.v)(v).com;
    assert(voter_ok(cfg, w, u) && voter_ok(cfg, w, v));
    if x.len() == 0 {
        assert(starts(x, y));
    } else if y.len() == 0 {
        assert(starts(y, x));
    } else {
        let (a, g) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(x, g);
        let (b, h) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(y, g);
        if a <= b {
            theorem_one_log(cfg, w, a, g, b, h);
        } else {
            theorem_one_log(cfg, w, b, h, a, g);
        }
        lemma_agree(x, y, longer(g, h));
    }
}

} // verus!
