//! That every step can be taken. In one run of three voters a follower takes a
//! frame, executes it and restarts. In another a command is
//! decided fast, its leader falls silent, and the next leader finds the command
//! only in a tail and decides it again at the same place. And a run in which two
//! voters hold one command as two admissions, which decides neither.
use super::invariant::*;
use super::model::*;
use super::takeover::*;
use vstd::prelude::*;

verus! {

/// Three voters; voter `b % 3` leads ballot `b`, and the one after it is the
/// other member of its fast set. Entry `c` admits command `id(c)`, and entry 9 ends
/// the configuration.
pub open spec fn three_with(id: spec_fn(int) -> int) -> Config {
    Config {
        voters: set![0nat, 1nat, 2nat],
        leader: |b: Ballot| (b % 3) as nat,
        fast: |b: Ballot| set![(b % 3) as nat, ((b + 1) % 3) as nat],
        id,
        ends: |c: int| c == 9,
    }
}

/// Each command has one admission.
pub open spec fn three() -> Config {
    three_with(|c: int| c)
}

/// Entries 70 to 79 all admit command 7.
pub open spec fn retried() -> Config {
    three_with(|c: int| c / 10)
}

pub proof fn lemma_three(id: spec_fn(int) -> int)
    ensures
        three_with(id).ok(),
        three_with(id).majority(set![1nat, 2nat]),
{
    let cfg = three_with(id);
    assert(cfg.voters.len() == 3);
    assert(set![1nat, 2nat].len() == 2);
    assert forall|b: Ballot| #[trigger]
        cfg.majority((cfg.fast)(b)) && (cfg.fast)(b).contains((cfg.leader)(b)) by {
        let x = (b % 3) as nat;
        let y = ((b + 1) % 3) as nat;
        assert(x != y);
        assert(set![x, y].len() == 2);
        assert(set![x, y].subset_of(cfg.voters));
    }
}

/// One step more.
pub proof fn lemma_push(cfg: Config, h: Seq<World>, w: World)
    requires
        run(cfg, h),
        step(cfg, h.last(), w),
    ensures
        run(cfg, h.push(w)),
{
    let g = h.push(w);
    assert forall|i: int| 0 <= i < g.len() - 1 implies step(cfg, #[trigger] g[i], g[i + 1]) by {
        if i < h.len() - 1 {
            assert(step(cfg, h[i], h[i + 1]));
        }
    }
}

/// The steps of a ballot without a takeover: a follower takes a frame, the
/// command is decided slow, that follower executes it, restarts with nothing
/// but its journal, and executes it again.
pub proof fn witness_steps()
    ensures
        exists|h: Seq<World>|
            {
                &&& #[trigger] run(three(), h)
                &&& exists|i: int|
                    {
                        &&& 0 < i < h.len()
                        &&& ((#[trigger] h[i - 1]).v)(2).com == seq![7int]
                        &&& (h[i].v)(2).com.len() == 0
                        &&& (h[i].v)(2).acc == seq![7int]
                    }
                &&& (h.last().v)(2).com == seq![7int]
            },
{
    let cfg = three();
    lemma_three(cfg.id);
    let x = seq![7int];
    let none = Seq::<int>::empty();
    assert(none.push(7) =~= x);
    let w0 = init(cfg);
    let h0 = seq![w0];
    assert(run(cfg, h0));
    let w1 = proposed(cfg, w0, 0, 7);
    assert(propose(cfg, w0, 0, 7, w1));
    lemma_push(cfg, h0, w1);
    let h1 = h0.push(w1);
    // The frame is at voter 2 before the leader's journal has it.
    assert((w1.b)(0).prop.take(1) =~= x);
    assert((w1.v)(2).acc =~= none);
    let w2 = accepted(w1, 2, 0, 1);
    assert(accept(cfg, w1, 2, 0, 1, w2));
    lemma_push(cfg, h1, w2);
    let h2 = h1.push(w2);
    let w3 = led(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len());
    assert(leader_durable(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len(), w3));
    lemma_push(cfg, h2, w3);
    let h3 = h2.push(w3);
    let q = set![0nat, 2nat];
    assert(q.len() == 2 && q.subset_of(cfg.voters));
    assert(cfg.majority(q));
    assert(((w3.b)(0).ack)(0) == x && ((w3.b)(0).ack)(2) == x);
    assert(decided_slow(cfg, w3, 0, x));
    assert(decided(cfg, w3, 0, x) && starts(x, x));
    assert(known(cfg, w3, x));
    let w4 = learned(cfg, w3, 2, x);
    assert(learn(cfg, w3, 2, x, w4));
    lemma_push(cfg, h3, w4);
    let h4 = h3.push(w4);
    assert((w4.v)(2).com == x);
    let w5 = restarted(cfg, w4, 2, 0);
    assert(restart(cfg, w4, 2, 0, w5));
    lemma_push(cfg, h4, w5);
    let h5 = h4.push(w5);
    assert((w5.v)(2).acc =~= x && (w5.v)(2).com =~= none);
    assert(decided_slow(cfg, w5, 0, x));
    assert(decided(cfg, w5, 0, x) && starts(x, x));
    assert(known(cfg, w5, x));
    let w6 = learned(cfg, w5, 2, x);
    assert(learn(cfg, w5, 2, x, w6));
    lemma_push(cfg, h5, w6);
    let h6 = h5.push(w6);
    assert(h6.last() == w6);
    assert(h6[5] == w5 && h6[5 - 1] == w4);
}

/// A configuration can end: its end is decided, and a follower executes it.
pub proof fn witness_end()
    ensures
        exists|h: Seq<World>|
            {
                &&& #[trigger] run(three(), h)
                &&& three().ended((h.last().v)(2).com)
            },
{
    let cfg = three();
    lemma_three(cfg.id);
    let x = seq![9int];
    let none = Seq::<int>::empty();
    assert(none.push(9) =~= x);
    let w0 = init(cfg);
    let h0 = seq![w0];
    assert(run(cfg, h0));
    let w1 = proposed(cfg, w0, 0, 9);
    assert(propose(cfg, w0, 0, 9, w1));
    lemma_push(cfg, h0, w1);
    let h1 = h0.push(w1);
    assert((w1.b)(0).prop.take(1) =~= x);
    assert((w1.v)(2).acc =~= none);
    let w2 = accepted(w1, 2, 0, 1);
    assert(accept(cfg, w1, 2, 0, 1, w2));
    lemma_push(cfg, h1, w2);
    let h2 = h1.push(w2);
    let w3 = led(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len());
    assert(leader_durable(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len(), w3));
    lemma_push(cfg, h2, w3);
    let h3 = h2.push(w3);
    let q = set![0nat, 2nat];
    assert(q.len() == 2 && q.subset_of(cfg.voters));
    assert(cfg.majority(q));
    assert(((w3.b)(0).ack)(0) == x && ((w3.b)(0).ack)(2) == x);
    assert(decided_slow(cfg, w3, 0, x));
    assert(decided(cfg, w3, 0, x) && starts(x, x));
    assert(known(cfg, w3, x));
    let w4 = learned(cfg, w3, 2, x);
    assert(learn(cfg, w3, 2, x, w4));
    lemma_push(cfg, h3, w4);
    let h4 = h3.push(w4);
    assert(h4.last() == w4);
    assert((w4.v)(2).com == x);
}

pub proof fn witness_takeover()
    ensures
        exists|h: Seq<World>|
            {
                &&& #[trigger] run(three(), h)
                &&& exists|i: int|
                    0 <= i < h.len() && decided_fast(three(), #[trigger] h[i], 0, seq![7int])
                        && !decided_slow(three(), h[i], 0, seq![7int])
                &&& decided_slow(three(), h.last(), 1, seq![7int])
            },
{
    let cfg = three();
    lemma_three(cfg.id);
    let x = seq![7int];
    let none = Seq::<int>::empty();
    assert(none.push(7) =~= x);
    let w0 = init(cfg);
    let h0 = seq![w0];
    assert(run(cfg, h0));
    // The leader proposes; voter 1 has the command from its collector.
    let w1 = proposed(cfg, w0, 0, 7);
    assert(propose(cfg, w0, 0, 7, w1));
    lemma_push(cfg, h0, w1);
    let h1 = h0.push(w1);
    assert((w1.v)(1).full() =~= none);
    let w2 = pre_accepted(w1, 1, 0, 7);
    assert((cfg.fast)(0).contains(1nat));
    assert(pre_accept(cfg, w1, 1, 0, 7, w2));
    lemma_push(cfg, h1, w2);
    let h2 = h1.push(w2);
    let w3 = led(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len());
    assert(leader_durable(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len(), w3));
    lemma_push(cfg, h2, w3);
    let h3 = h2.push(w3);
    assert(decided_fast(cfg, w3, 0, x));
    assert(!decided_slow(cfg, w3, 0, x)) by {
        if decided_slow(cfg, w3, 0, x) {
            let q = choose|q: Set<Voter>| #[trigger]
                cfg.majority(q) && forall|m: Voter| #[trigger]
                    q.contains(m) ==> starts(x, ((w3.b)(0).ack)(m));
            let m = lemma_meet(cfg, q, set![1nat, 2nat]);
            assert(((w3.b)(0).ack)(m).len() == 0);
        }
    }
    // Voters 1 and 2 promise ballot 1. Voter 2 holds nothing.
    let w4 = promised(cfg, w3, 1, 1);
    assert(promise(cfg, w3, 1, 1, w4));
    lemma_push(cfg, h3, w4);
    let h4 = h3.push(w4);
    let w5 = promised(cfg, w4, 2, 1);
    assert(promise(cfg, w4, 2, 1, w5));
    lemma_push(cfg, h4, w5);
    let h5 = h4.push(w5);
    // Voter 1 finds the command in its own tail, and leads with it.
    let q = set![1nat, 2nat];
    let r1 = said(w5, 1, 1);
    assert(r1.acc =~= none && r1.tail =~= x && r1.label == 0);
    assert(said(w5, 1, 2).acc =~= none && said(w5, 1, 2).label == 0);
    assert(r1.full() =~= x);
    assert(goes_on(cfg, w5, 1, q, 0, r1.acc, 1));
    assert(selects(cfg, w5, 1, q, 1, x));
    let w6 = bound(cfg, w5, 1, x);
    assert(bind(cfg, w5, 1, q, 1, x, w6));
    lemma_push(cfg, h5, w6);
    let h6 = h5.push(w6);
    let w7 = installed(w6, 2, 1);
    assert(install(cfg, w6, 2, 1, w7));
    lemma_push(cfg, h6, w7);
    let h7 = h6.push(w7);
    assert(cfg.majority(q));
    assert(decided_slow(cfg, w7, 1, x));
    assert(h7[3] == w3);
    assert(h7.last() == w7);
}

/// A client sends command 7 to the leader, and again to voter 1 with another
/// acknowledgement, so the two hold it as two entries. Both vote, and neither
/// entry is decided, though the leader and voter 1 are the whole fast set. The
/// next leader finds one of them in a tail and leads with it, and can then
/// propose neither.
pub proof fn witness_two_admissions()
    ensures
        exists|h: Seq<World>|
            {
                &&& #[trigger] run(retried(), h)
                &&& exists|i: int|
                    {
                        &&& 0 <= i < h.len()
                        &&& (((#[trigger] h[i]).b)(0).ack)(0) == seq![71int]
                        &&& ((h[i].b)(0).fast)(1).contains(seq![72int])
                        &&& !decided(retried(), h[i], 0, seq![71int])
                        &&& !decided(retried(), h[i], 0, seq![72int])
                    }
                &&& (h.last().b)(1).live && (h.last().b)(1).prop == seq![72int]
                &&& forall|w: World|
                    !(#[trigger] propose(retried(), h.last(), 1, 71, w)) && !propose(
                        retried(),
                        h.last(),
                        1,
                        72,
                        w,
                    )
            },
{
    let cfg = retried();
    lemma_three(cfg.id);
    let x = seq![71int];
    let y = seq![72int];
    let none = Seq::<int>::empty();
    assert(none.push(71) =~= x && none.push(72) =~= y);
    assert(x[0] != y[0]);
    let w0 = init(cfg);
    let h0 = seq![w0];
    assert(run(cfg, h0));
    let w1 = proposed(cfg, w0, 0, 71);
    assert(propose(cfg, w0, 0, 71, w1));
    lemma_push(cfg, h0, w1);
    let h1 = h0.push(w1);
    assert((w1.v)(1).full() =~= none);
    let w2 = pre_accepted(w1, 1, 0, 72);
    assert((cfg.fast)(0).contains(1nat));
    assert(pre_accept(cfg, w1, 1, 0, 72, w2));
    lemma_push(cfg, h1, w2);
    let h2 = h1.push(w2);
    let w3 = led(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len());
    assert(leader_durable(cfg, w2, 0, (w2.v)((cfg.leader)(0)).acc.len(), w3));
    lemma_push(cfg, h2, w3);
    let h3 = h2.push(w3);
    // Voter 1's one vote is for `y`, and the leader's for `x`.
    assert(((w3.b)(0).ack)(0) =~= x);
    assert(((w3.b)(0).fast)(1).contains(y));
    assert(!((w3.b)(0).fast)(1).contains(x));
    assert((cfg.fast)(0).contains(0nat));
    assert forall|z: Log| z == x || z == y implies !decided(cfg, w3, 0, z) by {
        if decided_slow(cfg, w3, 0, z) {
            let q = choose|q: Set<Voter>| #[trigger]
                cfg.majority(q) && forall|m: Voter| #[trigger]
                    q.contains(m) ==> starts(z, ((w3.b)(0).ack)(m));
            let m = lemma_meet(cfg, q, set![1nat, 2nat]);
            assert(((w3.b)(0).ack)(m).len() == 0);
        }
        if decided_fast(cfg, w3, 0, z) {
            assert(starts(z, ((w3.b)(0).ack)(0)));
            assert(z == x);
            assert(((w3.b)(0).ack)(1).len() == 0);
        }
    }
    let w4 = promised(cfg, w3, 1, 1);
    assert(promise(cfg, w3, 1, 1, w4));
    lemma_push(cfg, h3, w4);
    let h4 = h3.push(w4);
    let w5 = promised(cfg, w4, 2, 1);
    assert(promise(cfg, w4, 2, 1, w5));
    lemma_push(cfg, h4, w5);
    let h5 = h4.push(w5);
    let q = set![1nat, 2nat];
    let r1 = said(w5, 1, 1);
    assert(r1.acc =~= none && r1.tail =~= y && r1.label == 0);
    assert(said(w5, 1, 2).acc =~= none && said(w5, 1, 2).label == 0);
    assert(r1.full() =~= y);
    assert(goes_on(cfg, w5, 1, q, 0, r1.acc, 1));
    assert(selects(cfg, w5, 1, q, 1, y));
    let w6 = bound(cfg, w5, 1, y);
    assert(bind(cfg, w5, 1, q, 1, y, w6));
    lemma_push(cfg, h5, w6);
    let h6 = h5.push(w6);
    assert(h6.last() == w6);
    assert(h6[3] == w3);
    assert((w6.b)(1).prop == y);
    assert((cfg.id)(y[0]) == 7);
    assert(cfg.has(y, 71) && cfg.has(y, 72));
}

} // verus!
