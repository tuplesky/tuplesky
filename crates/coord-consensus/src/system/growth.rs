//! What no step takes back.
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

/// Two majorities share a voter.
pub proof fn lemma_meet(cfg: Config, a: Set<Voter>, b: Set<Voter>) -> (v: Voter)
    requires
        cfg.majority(a),
        cfg.majority(b),
    ensures
        a.contains(v),
        b.contains(v),
        cfg.voters.contains(v),
{
    lemma_set_intersect_union_lens(a, b);
    lemma_len_subset(a.union(b), cfg.voters);
    let both = a.intersect(b);
    if both.is_empty() {
        assert(both =~= Set::empty());
    }
    both.choose()
}

/// What every step keeps of what was before it.
pub open spec fn grows_voter(t: World, u: World, v: Voter) -> bool {
    &&& t.v(v).prom <= u.v(v).prom
    &&& t.v(v).sync == u.v(v).sync || t.v(v).sync < u.v(v).sync && t.v(v).prom <= u.v(v).sync
}

/// Acceptances are only added, and only by voters that could.
pub open spec fn grows_acc(t: World, u: World, b: Ballot, c: Cmd) -> bool {
    &&& (t.b(b).acc)(c).subset_of((u.b(b).acc)(c))
    &&& forall|v: Voter| #[trigger]
        (u.b(b).acc)(c).contains(v) && !(t.b(b).acc)(c).contains(v) ==> t.may(b, c, v)
}

/// So are votes, and none is changed.
pub open spec fn grows_vote(t: World, u: World, b: Ballot, v: Voter, c: Cmd) -> bool {
    ||| (u.b(b).vote)(v, c) == (t.b(b).vote)(v, c) && (u.b(b).path)(v, c) == (t.b(b).path)(v, c)
    ||| (t.b(b).vote)(v, c) is None && t.v(v).prom <= b
}

/// A ballot's order only gets longer, once its leader leads, and what it is
/// bound to stays.
pub open spec fn grows_ballot(t: World, u: World, b: Ballot) -> bool {
    let (s, r) = (t.b(b), u.b(b));
    &&& s.bound ==> {
        &&& r.bound && r.base == s.base && r.entries == s.entries && r.again == s.again
        &&& s.led ==> r.led && s.order.is_prefix_of(r.order)
        &&& s.order.take(s.base as int).is_prefix_of(r.order)
        &&& s.base <= s.order.len()
    }
    &&& r.entries != s.entries ==> forall|v: Voter| (#[trigger] u.v(v)).sync != b
    &&& forall|c: Cmd| (#[trigger] (s.prop)(c)) is Some ==> (r.prop)(c) == (s.prop)(c)
}

/// No step takes back any of this.
pub open spec fn grows(t: World, u: World) -> bool {
    &&& forall|v: Voter| #[trigger] grows_voter(t, u, v)
    &&& forall|b: Ballot, c: Cmd| #[trigger] grows_acc(t, u, b, c)
    &&& forall|b: Ballot, v: Voter, c: Cmd| #[trigger] grows_vote(t, u, b, v, c)
    &&& forall|b: Ballot| #[trigger] grows_ballot(t, u, b)
}

/// Every acceptance is a voter's.
pub open spec fn voters_accept(cfg: Config, t: World) -> bool {
    forall|b: Ballot, c: Cmd| (#[trigger] (t.b(b).acc)(c)).subset_of(cfg.voters)
}

/// What is decided at a ballot stays so.
pub proof fn lemma_chosen_stays(cfg: Config, t: World, u: World, b: Ballot, c: Cmd)
    requires
        grows(t, u),
        voters_accept(cfg, u),
        t.chosen(cfg, b, c),
    ensures
        u.chosen(cfg, b, c),
        (u.b(b).prop)(c) == (t.b(b).prop)(c),
{
    assert(grows_acc(t, u, b, c));
    assert(grows_ballot(t, u, b));
    if t.chosen_slow(cfg, b, c) {
        assert((u.b(b).acc)(c).subset_of(cfg.voters));
        lemma_len_subset((t.b(b).acc)(c), (u.b(b).acc)(c));
        assert(u.chosen_slow(cfg, b, c));
    } else {
        assert forall|v: Voter| #[trigger]
            (cfg.fast)(b).contains(v) && v != (cfg.leader)(b) implies (u.b(b).vote)(v, c) == (u.b(
            b,
        ).prop)(c) by {
            assert(grows_vote(t, u, b, v, c));
        }
        let l = (cfg.leader)(b);
        let accepted = (t.b(b).acc)(c).contains(l);
        let p = choose|p: int| #[trigger]
            t.all_on(cfg, b, c, p) && (accepted || (t.b(b).path)(l, c) == p);
        assert(grows_vote(t, u, b, l, c));
        assert forall|v: Voter| #[trigger]
            (cfg.fast)(b).contains(v) && v != (cfg.leader)(b) && (u.b(b).vote)(
                v,
                c,
            ) is Some implies (u.b(b).path)(v, c) == p by {
            assert(grows_vote(t, u, b, v, c));
        }
        assert(u.all_on(cfg, b, c, p));
        assert(u.chosen_fast(cfg, b, c));
    }
}

/// What a voter could not do at a ballot it never can.
pub proof fn lemma_may_goes(t: World, u: World, b: Ballot, i: Item, v: Voter)
    requires
        grows(t, u),
    ensures
        u.may(b, i.cmd, v) ==> t.may(b, i.cmd, v),
        u.may_vote(b, i, v) ==> t.may_vote(b, i, v),
{
    assert(grows_acc(t, u, b, i.cmd));
    assert(grows_vote(t, u, b, v, i.cmd));
    assert(grows_voter(t, u, v));
    assert(grows_ballot(t, u, b));
}

/// What cannot be decided at a ballot never can.
pub proof fn lemma_open_goes(cfg: Config, t: World, u: World, b: Ballot, i: Item)
    requires
        grows(t, u),
    ensures
        u.open_slow(cfg, b, i.cmd) ==> t.open_slow(cfg, b, i.cmd),
        u.open_fast(cfg, b, i) ==> t.open_fast(cfg, b, i),
        u.open(cfg, b, i) ==> t.open(cfg, b, i),
{
    if u.open_slow(cfg, b, i.cmd) {
        let q = choose|q: Set<Voter>| #[trigger] cfg.majority(q) && u.open_to(b, i.cmd, q);
        assert forall|v: Voter| #[trigger] q.contains(v) implies t.may(b, i.cmd, v) by {
            lemma_may_goes(t, u, b, i, v);
            assert(u.may(b, i.cmd, v));
        }
        assert(t.open_to(b, i.cmd, q));
    }
    if u.open_fast(cfg, b, i) {
        lemma_may_goes(t, u, b, i, (cfg.leader)(b));
        assert forall|v: Voter| #[trigger]
            (cfg.fast)(b).contains(v) && v != (cfg.leader)(b) implies t.may_vote(b, i, v) by {
            lemma_may_goes(t, u, b, i, v);
            assert(u.may_vote(b, i, v));
        }
    }
}

/// An order that a leader can still give it could give before.
pub proof fn lemma_goes_on_goes(t: World, u: World, b: Ballot, o: Seq<Item>)
    requires
        grows_ballot(t, u, b),
        t.b(b).bound,
        goes_on_as(u.b(b), o),
    ensures
        goes_on_as(t.b(b), o),
{
    let (s, r) = (t.b(b), u.b(b));
    let n = s.base as int;
    if r.led {
        assert(s.order.take(n) =~= o.take(n));
        if s.led {
            assert(s.order =~= o.take(s.order.len() as int));
        }
    } else {
        assert(r.order.take(n) =~= s.order.take(n));
    }
}

/// What a leader could not propose it never can.
pub proof fn lemma_possible_goes(t: World, u: World, b: Ballot, i: Item)
    requires
        grows_ballot(t, u, b),
        u.possible(b, i),
    ensures
        t.possible(b, i),
{
    let (s, r) = (t.b(b), u.b(b));
    if s.bound && !((s.entries)(i.cmd) is Some && (s.entries)(i.cmd)->Some_0.what == i.what) {
        let o = choose|o: Seq<Item>| #[trigger] goes_on_as(r, o) && o.contains(i);
        lemma_goes_on_goes(t, u, b, o);
    }
}

/// What cannot be decided fast at a ballot never can.
pub proof fn lemma_could_fast_goes(cfg: Config, t: World, u: World, b: Ballot, i: Item)
    requires
        grows(t, u),
        u.could_fast(cfg, b, i),
    ensures
        t.could_fast(cfg, b, i),
{
    lemma_open_goes(cfg, t, u, b, i);
    let l = (cfg.leader)(b);
    let p = choose|p: int| #[trigger]
        u.all_on(cfg, b, i.cmd, p) && (u.may(b, i.cmd, l) || (u.b(b).path)(l, i.cmd) == p);
    assert(grows_vote(t, u, b, l, i.cmd));
    lemma_may_goes(t, u, b, i, l);
    assert forall|v: Voter| #[trigger]
        (cfg.fast)(b).contains(v) && v != (cfg.leader)(b) && (t.b(b).vote)(
            v,
            i.cmd,
        ) is Some implies (t.b(b).path)(v, i.cmd) == p by {
        assert(grows_vote(t, u, b, v, i.cmd));
    }
    assert(t.all_on(cfg, b, i.cmd, p));
}

/// Whatever is decided is no longer impossible anywhere.
pub proof fn lemma_chosen_open(cfg: Config, t: World, b: Ballot, i: Item)
    requires
        t.decided_at(cfg, b, i),
    ensures
        t.open(cfg, b, i),
        !t.over_with(cfg, b),
        !t.dead(cfg, b),
{
    if t.chosen_slow(cfg, b, i.cmd) {
        assert(t.open_to(b, i.cmd, (t.b(b).acc)(i.cmd)));
    } else {
        assert(t.open_fast(cfg, b, i));
    }
    assert(t.open(cfg, b, i));
}

/// Everything of `t` that any step keeps.
pub proof fn lemma_grows(cfg: Config, t: World, u: World)
    requires
        grows(t, u),
        voters_accept(cfg, u),
    ensures
        forall|b: Ballot| #[trigger] t.over(cfg, b) ==> u.over(cfg, b),
        forall|b: Ballot, i: Item| #[trigger] u.could(cfg, b, i) ==> t.could(cfg, b, i),
        forall|b: Ballot| #[trigger] t.over_with(cfg, b) ==> u.over_with(cfg, b),
        forall|b: Ballot| #[trigger] t.dead(cfg, b) ==> u.dead(cfg, b),
        forall|i: Item| #[trigger] t.decided(cfg, i) ==> u.decided(cfg, i),
        forall|e: Seq<Item>| #[trigger] runs_decided(cfg, t, e) ==> runs_decided(cfg, u, e),
        forall|i: Item| #[trigger] grounded(cfg, t, i) ==> grounded(cfg, u, i),
{
    assert forall|b: Ballot| #[trigger] t.over(cfg, b) implies u.over(cfg, b) by {
        let (h, c) = choose|h: Ballot, c: Cmd| b < h && #[trigger] t.chosen(cfg, h, c);
        lemma_chosen_stays(cfg, t, u, h, c);
    }
    assert forall|b: Ballot, i: Item| #[trigger] u.could(cfg, b, i) implies t.could(cfg, b, i) by {
        lemma_open_goes(cfg, t, u, b, i);
        assert(grows_ballot(t, u, b));
        lemma_possible_goes(t, u, b, i);
        if u.could_fast(cfg, b, i) {
            lemma_could_fast_goes(cfg, t, u, b, i);
        }
    }
    assert forall|b: Ballot| #[trigger] t.over_with(cfg, b) implies u.over_with(cfg, b) by {
        assert forall|i: Item| !#[trigger] u.open(cfg, b, i) by {
            lemma_open_goes(cfg, t, u, b, i);
            assert(!t.open(cfg, b, i));
        }
    }
    assert forall|i: Item| #[trigger] t.decided(cfg, i) implies u.decided(cfg, i) by {
        let b = choose|b: Ballot| #[trigger] t.decided_at(cfg, b, i);
        lemma_chosen_stays(cfg, t, u, b, i.cmd);
        assert(u.decided_at(cfg, b, i));
    }
    assert forall|e: Seq<Item>| #[trigger] runs_decided(cfg, t, e) implies runs_decided(
        cfg,
        u,
        e,
    ) by {
        assert forall|k: int| 0 <= k < e.len() implies u.decided(cfg, #[trigger] e[k]) by {
            assert(t.decided(cfg, e[k]));
        }
    }
    assert forall|i: Item| #[trigger] grounded(cfg, t, i) implies grounded(cfg, u, i) by {
        let e = choose|e: Seq<Item>| #[trigger]
            runs_decided(cfg, t, e) && e.len() > 0 && e.last() == i;
        assert(runs_decided(cfg, u, e));
    }
}

/// The invariant has only voters accept.
pub proof fn lemma_voters_accept(cfg: Config, t: World)
    requires
        inv(cfg, t),
    ensures
        voters_accept(cfg, t),
{
    assert forall|b: Ballot, c: Cmd| (#[trigger] (t.b(b).acc)(c)).subset_of(cfg.voters) by {
        assert forall|v: Voter| (t.b(b).acc)(c).contains(v) implies cfg.voters.contains(v) by {
            assert(acc_ok(cfg, t, b, c, v));
        }
    }
}

/// A voter that did something at `b`, or promised no higher ballot.
pub open spec fn at_hand(t: World, b: Ballot, c: Cmd, v: Voter) -> bool {
    ||| !untouched(t, b, v, c)
    ||| t.v(v).prom <= b
    ||| t.v(v).sync == b
}

/// Whatever is open at a ballot, a majority is still at hand for.
pub proof fn lemma_open_to(cfg: Config, t: World, b: Ballot, i: Item) -> (q: Set<Voter>)
    requires
        cfg.valid(),
        t.open(cfg, b, i),
    ensures
        cfg.majority(q),
        forall|v: Voter| #[trigger] q.contains(v) ==> at_hand(t, b, i.cmd, v),
{
    if t.open_slow(cfg, b, i.cmd) {
        let q = choose|q: Set<Voter>| #[trigger] cfg.majority(q) && t.open_to(b, i.cmd, q);
        assert forall|v: Voter| #[trigger] q.contains(v) implies at_hand(t, b, i.cmd, v) by {
            assert(t.may(b, i.cmd, v));
        }
        q
    } else {
        let q = (cfg.fast)(b);
        assert forall|v: Voter| #[trigger] q.contains(v) implies at_hand(t, b, i.cmd, v) by {
            if v != (cfg.leader)(b) {
                assert(t.may_vote(b, i, v));
            }
        }
        q
    }
}

/// Whatever is decided at a ballot, a majority did something for there.
pub proof fn lemma_chosen_by(cfg: Config, t: World, b: Ballot, c: Cmd) -> (q: Set<Voter>)
    requires
        cfg.valid(),
        t.chosen(cfg, b, c),
    ensures
        cfg.majority(q),
        forall|v: Voter| #[trigger] q.contains(v) ==> !untouched(t, b, v, c),
{
    if t.chosen_slow(cfg, b, c) {
        (t.b(b).acc)(c)
    } else {
        (cfg.fast)(b)
    }
}

/// Once a majority went past a ballot without doing anything there, nothing is
/// decided there.
pub proof fn lemma_passed_by(cfg: Config, t: World, b: Ballot, q: Set<Voter>)
    requires
        cfg.valid(),
        cfg.majority(q),
        forall|v: Voter, c: Cmd| q.contains(v) ==> !#[trigger] at_hand(t, b, c, v),
    ensures
        t.over_with(cfg, b),
{
    assert forall|i: Item| !#[trigger] t.open(cfg, b, i) by {
        if t.open(cfg, b, i) {
            let p = lemma_open_to(cfg, t, b, i);
            let v = lemma_meet(cfg, p, q);
            assert(at_hand(t, b, i.cmd, v));
        }
    }
}

/// So it is with a ballot that is bound once something was decided above, or a
/// later ballot was bound.
pub proof fn lemma_bound_late(cfg: Config, t: World, b: Ballot)
    requires
        inv(cfg, t),
        !t.b(b).bound,
        t.over(cfg, b) || exists|h: Ballot| b < h && #[trigger] t.b(h).bound,
    ensures
        t.over_with(cfg, b),
{
    assert(ballot_ok(cfg, t, b));
    let h = if t.over(cfg, b) {
        let (h, c) = choose|h: Ballot, c: Cmd| b < h && #[trigger] t.chosen(cfg, h, c);
        assert(ballot_ok(cfg, t, h));
        h
    } else {
        choose|h: Ballot| b < h && #[trigger] t.b(h).bound
    };
    assert(ballot_ok(cfg, t, h));
    let q = choose|q: Set<Voter>| #[trigger] cfg.majority(q) && promised_by(t, h, q);
    assert forall|v: Voter, c: Cmd| q.contains(v) implies !#[trigger] at_hand(t, b, c, v) by {
        assert(voter_ok(cfg, t, v));
        assert((t.b(b).acc)(c) =~= Set::empty());
        assert((t.b(b).vote)(v, c) is None);
    }
    lemma_passed_by(cfg, t, b, q);
}

} // verus!
