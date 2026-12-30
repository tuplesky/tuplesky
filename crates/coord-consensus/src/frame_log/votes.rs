//! A voter's log still has what it voted for at its label, or denies it by what
//! was decided.
//!
//! The voter that takes a frame knows its log, and not how far it voted before.
//! With this it needs no more: a frame that makes its log longer goes past its
//! vote too.
use super::invariant::*;
use super::keeps::*;
use super::model::*;
use super::reads::lemma_known_agree;
use super::takeover::lemma_step;
use vstd::prelude::*;

verus! {

/// What is known to be decided, and the log has, denies the vote.
pub open spec fn denied(cfg: Config, w: World, acc: Log, vote: Log) -> bool {
    exists|g: Log| #[trigger] known(cfg, w, g) && starts(g, acc) && !agree(g, vote)
}

pub open spec fn has_vote(cfg: Config, w: World, v: Voter) -> bool {
    let s = (w.v)(v);
    let vote = ((w.b)(s.label).ack)(v);
    starts(vote, s.acc) || denied(cfg, w, s.acc, vote)
}

pub open spec fn have_votes(cfg: Config, w: World) -> bool {
    forall|v: Voter| #[trigger] has_vote(cfg, w, v)
}

pub proof fn lemma_init_votes(cfg: Config)
    ensures
        have_votes(cfg, init(cfg)),
{
}

/// The same vote, and a log that has all the old one had.
proof fn lemma_longer(cfg: Config, w: World, w2: World, v: Voter)
    requires
        cfg.ok(),
        grows(w, w2),
        has_vote(cfg, w, v),
        starts((w.v)(v).acc, (w2.v)(v).acc),
        (w2.v)(v).label == (w.v)(v).label,
        ((w2.b)((w.v)(v).label).ack)(v) == ((w.b)((w.v)(v).label).ack)(v),
    ensures
        has_vote(cfg, w2, v),
{
    let vote = ((w.b)((w.v)(v).label).ack)(v);
    if !starts(vote, (w.v)(v).acc) {
        let g = choose|g: Log| #[trigger]
            known(cfg, w, g) && starts(g, (w.v)(v).acc) && !agree(g, vote);
        lemma_known(cfg, w, w2, g);
        assert(starts(g, (w2.v)(v).acc));
    }
}

proof fn lemma_learned(cfg: Config, w: World, v: Voter, g: Log, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        grows(w, w2),
        has_vote(cfg, w, v),
        learn(cfg, w, v, g, w2),
    ensures
        has_vote(cfg, w2, v),
{
    let acc = (w.v)(v).acc;
    let vote = ((w.b)((w.v)(v).label).ack)(v);
    if starts(g, acc) {
        lemma_longer(cfg, w, w2, v);
    } else {
        lemma_known(cfg, w, w2, g);
        if starts(vote, acc) {
            if starts(g, vote) {
                assert(starts(g, acc));
            }
        } else {
            let old = choose|old: Log| #[trigger]
                known(cfg, w, old) && starts(old, acc) && !agree(old, vote);
            lemma_known_agree(cfg, w, old, g);
            if starts(g, old) {
                assert(starts(g, acc));
            } else {
                assert(starts(old, g));
                if agree(g, vote) {
                    if starts(vote, g) {
                        lemma_agree(old, vote, g);
                    } else {
                        assert(starts(old, vote));
                    }
                }
            }
        }
        assert(starts(g, g));
        assert(starts(vote, g) || !agree(g, vote));
    }
}

proof fn lemma_restarted(cfg: Config, w: World, v: Voter, n: nat, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        grows(w, w2),
        has_vote(cfg, w, v),
        restart(cfg, w, v, n, w2),
    ensures
        has_vote(cfg, w2, v),
{
    let s = (w.v)(v);
    let acc = (w2.v)(v).acc;
    let vote = ((w.b)(s.label).ack)(v);
    assert(voter_ok(cfg, w, v));
    assert(ballot_ok(cfg, w, s.label));
    assert(votes_ok(cfg, w, s.label, v));
    assert(acc.len() >= s.durable);
    assert forall|i: int| 0 <= i < acc.len() implies #[trigger] acc[i] == s.acc[i] by {
        if s.durable < n {
            assert(s.com[i] == s.acc[i]);
        }
    }
    if s.durable < s.acc.len() {
        assert(starts(vote, acc));
    } else {
        assert(acc =~= s.acc);
        lemma_longer(cfg, w, w2, v);
    }
}

pub proof fn lemma_step_votes(cfg: Config, w: World, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        have_votes(cfg, w),
        step(cfg, w, w2),
    ensures
        have_votes(cfg, w2),
{
    lemma_step(cfg, w, w2);
    assert forall|u: Voter| #[trigger] has_vote(cfg, w2, u) by {
        let s = (w.v)(u);
        assert(has_vote(cfg, w, u));
        assert(voter_ok(cfg, w, u));
        assert(ballot_ok(cfg, w, s.label));
        assert(votes_ok(cfg, w, s.label, u));
        if exists|v: Voter, g: Log| #[trigger] learn(cfg, w, v, g, w2) {
            let (v, g) = choose|v: Voter, g: Log| #[trigger] learn(cfg, w, v, g, w2);
            if u == v {
                lemma_learned(cfg, w, v, g, w2);
            } else {
                lemma_longer(cfg, w, w2, u);
            }
        } else if exists|v: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, v, b, j, w2) {
            let (v, b, j) = choose|v: Voter, b: Ballot, j: nat| #[trigger]
                accept(cfg, w, v, b, j, w2);
            if u != v {
                lemma_longer(cfg, w, w2, u);
            } else {
                let f = (w.b)(b).prop.take(j as int);
                assert(((w2.b)(b).ack)(u) == f);
                assert(starts(f, (w2.v)(u).acc));
            }
        } else if exists|v: Voter, b: Ballot| #[trigger] install(cfg, w, v, b, w2) {
            let (v, b) = choose|v: Voter, b: Ballot| #[trigger] install(cfg, w, v, b, w2);
            if u != v {
                lemma_longer(cfg, w, w2, u);
            } else {
                assert(((w2.b)(b).ack)(u) == (w.b)(b).sync->0);
                assert(starts((w.b)(b).sync->0, (w2.v)(u).acc));
            }
        } else if exists|b: Ballot, n: nat| #[trigger] leader_durable(cfg, w, b, n, w2) {
            let (b, n) = choose|b: Ballot, n: nat| #[trigger] leader_durable(cfg, w, b, n, w2);
            assert(ballot_ok(cfg, w, b));
            if u != (cfg.leader)(b) {
                lemma_longer(cfg, w, w2, u);
            } else {
                assert(((w2.b)(b).ack)(u) == s.acc.take(n as int));
                assert(starts(((w2.b)(b).ack)(u), (w2.v)(u).acc));
            }
        } else if exists|v: Voter, n: nat| #[trigger] restart(cfg, w, v, n, w2) {
            let (v, n) = choose|v: Voter, n: nat| #[trigger] restart(cfg, w, v, n, w2);
            if u == v {
                lemma_restarted(cfg, w, v, n, w2);
            } else {
                lemma_longer(cfg, w, w2, u);
            }
        } else if exists|b: Ballot, q: Set<Voter>, top: Voter, log: Log| #[trigger]
            bind(cfg, w, b, q, top, log, w2) {
            let (b, q, top, log) = choose|b: Ballot, q: Set<Voter>, top: Voter, log: Log|
             #[trigger]
                bind(cfg, w, b, q, top, log, w2);
            if u != (cfg.leader)(b) {
                lemma_longer(cfg, w, w2, u);
            } else {
                assert(((w2.b)(b).ack)(u) == log);
                assert(starts(log, (w2.v)(u).acc));
            }
        } else if exists|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2) {
            let (b, c) = choose|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2);
            assert(ballot_ok(cfg, w, b));
            if u == (cfg.leader)(b) {
                assert((w2.v)(u).acc == s.acc.push(c));
            }
            assert(starts(s.acc, (w2.v)(u).acc));
            lemma_longer(cfg, w, w2, u);
        } else if exists|v: Voter, b: Ballot, c: int| #[trigger] pre_accept(cfg, w, v, b, c, w2) {
            lemma_longer(cfg, w, w2, u);
        } else {
            lemma_longer(cfg, w, w2, u);
        }
    }
}

/// A frame that makes the voter's log longer goes past its vote.
pub proof fn lemma_goes_past(cfg: Config, w: World, v: Voter, j: nat)
    requires
        inv(cfg, w),
        have_votes(cfg, w),
        ({
            let p = (w.b)((w.v)(v).label).prop;
            &&& (w.v)(v).acc.len() < j <= p.len()
            &&& agree((w.v)(v).acc, p.take(j as int))
        }),
    ensures
        ((w.b)((w.v)(v).label).ack)(v).len() < j,
{
    let s = (w.v)(v);
    let p = (w.b)(s.label).prop;
    let vote = ((w.b)(s.label).ack)(v);
    assert(has_vote(cfg, w, v));
    assert(votes_ok(cfg, w, s.label, v));
    lemma_take(p, j as int);
    if vote.len() >= j {
        assert(starts(s.acc, p)) by {
            assert forall|i: int| 0 <= i < s.acc.len() implies #[trigger] s.acc[i] == p[i] by {
                assert(s.acc[i] == p.take(j as int)[i]);
            }
        }
        let g = choose|g: Log| #[trigger] known(cfg, w, g) && starts(g, s.acc) && !agree(g, vote);
        assert(starts(g, p));
        lemma_agree(g, vote, p);
    }
}

} // verus!
