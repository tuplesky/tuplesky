//! That the code takes the model's steps.
//!
//! The contracts of [`voter`](super::voter), [`count`](super::count) and
//! [`select`](super::select) say what each function makes of what it holds. Here
//! each of those is a step of [`frame_log::model`](crate::frame_log::model), or
//! no step at all, once entries and ballots have the model's names. A digest
//! that collides is the one way out, and the contracts say where.
//!
//! The model has the messages: what a leader proposed, what a voter
//! acknowledged. So a theorem asks that what a function was given is what the
//! model has of it.
#![allow(missing_docs)]

pub mod decides;
pub mod names;

use coord_types::ids::Ballot;
use vstd::prelude::*;

use super::Entry;
use super::proof::{ended, ends, has as has_command};
use super::voter::proof::{Held, above, agree, longer, starts, tail_after};
use crate::frame_log::invariant::{ballot_ok, inv, lemma_take, voter_ok, votes_ok};
use crate::frame_log::model as m;
use crate::frame_log::votes::{have_votes, lemma_goes_past};

verus! {

/// The ballot is the domain's first or above it.
pub open spec fn since(first: Ballot, b: Ballot) -> bool {
    b == first || above(b, first)
}

/// The model's names for entries, and for a domain's ballots.
pub ghost struct Names {
    pub first: Ballot,
    pub entry: spec_fn(Entry) -> int,
    pub ballot: spec_fn(Ballot) -> nat,
}

impl Names {
    /// They tell entries, commands and ballots apart, keep the ballots' order, and
    /// know which entries end a configuration.
    pub open spec fn ok(self, cfg: m::Config) -> bool {
        &&& forall|a: Entry, b: Entry| #[trigger]
            (self.entry)(a) == #[trigger] (self.entry)(b) ==> a == b
        &&& forall|a: Entry, b: Entry|
            (cfg.id)(#[trigger] (self.entry)(a)) == (cfg.id)(#[trigger] (self.entry)(b))
                <==> a.command == b.command
        &&& forall|e: Entry| (cfg.ends)(#[trigger] (self.entry)(e)) == ends(e)
        &&& (self.ballot)(self.first) == 0
        &&& forall|a: Ballot, b: Ballot|
            since(self.first, a) && since(self.first, b) ==> {
                &&& #[trigger] (self.ballot)(a) == #[trigger] (self.ballot)(b) ==> a == b
                &&& (self.ballot)(a) > (self.ballot)(b) <==> above(a, b)
            }
    }

    pub open spec fn log(self, log: Seq<Entry>) -> m::Log {
        log.map_values(self.entry)
    }

    pub open spec fn voter(self, held: Held) -> m::VoterState {
        m::VoterState {
            prom: (self.ballot)(held.promised),
            label: (self.ballot)(held.label),
            acc: self.log(held.acc),
            durable: held.durable,
            tail: self.log(held.tail),
            com: self.log(held.com),
        }
    }

    pub open spec fn report(self, held: Held) -> m::Report {
        m::Report {
            label: (self.ballot)(held.label),
            acc: self.log(held.acc),
            tail: self.log(held.tail),
        }
    }

    /// The model's voter `v` holds this, and leads if this does.
    pub open spec fn is(self, cfg: m::Config, w: m::World, v: m::Voter, held: Held) -> bool {
        let label = (self.ballot)(held.label);
        &&& (w.v)(v) == self.voter(held)
        &&& held.leads == ((w.b)(label).live && (cfg.leader)(label) == v)
        &&& since(self.first, held.promised)
        &&& since(self.first, held.label)
    }
}

// ---- Logs ----
pub proof fn lemma_starts(names: Names, cfg: m::Config, a: Seq<Entry>, b: Seq<Entry>)
    requires
        names.ok(cfg),
    ensures
        starts(a, b) == m::starts(names.log(a), names.log(b)),
        starts(b, a) == m::starts(names.log(b), names.log(a)),
        agree(a, b) == m::agree(names.log(a), names.log(b)),
        names.log(longer(a, b)) == m::longer(names.log(a), names.log(b)),
{
    lemma_starts_one(names, cfg, a, b);
    lemma_starts_one(names, cfg, b, a);
}

proof fn lemma_starts_one(names: Names, cfg: m::Config, a: Seq<Entry>, b: Seq<Entry>)
    requires
        names.ok(cfg),
    ensures
        starts(a, b) == m::starts(names.log(a), names.log(b)),
{
    let x = names.log(a);
    let y = names.log(b);
    if starts(a, b) {
        assert forall|i: int| 0 <= i < x.len() implies #[trigger] x[i] == y[i] by {
            assert(a[i] == b[i]);
        }
    }
    if m::starts(x, y) {
        assert forall|i: int| 0 <= i < a.len() implies #[trigger] a[i] == b[i] by {
            assert(x[i] == y[i]);
            assert((names.entry)(a[i]) == (names.entry)(b[i]));
        }
    }
}

pub proof fn lemma_parts(names: Names, a: Seq<Entry>, b: Seq<Entry>, e: Entry)
    ensures
        names.log(a + b) == names.log(a) + names.log(b),
        names.log(a.push(e)) == names.log(a).push((names.entry)(e)),
        forall|n: int|
            0 <= n <= a.len() ==> {
                &&& #[trigger] names.log(a.take(n)) == names.log(a).take(n)
                &&& names.log(a.skip(n)) == names.log(a).skip(n)
            },
        names.log(Seq::empty()) == Seq::<int>::empty(),
{
    assert(names.log(a + b) =~= names.log(a) + names.log(b));
    assert(names.log(a.push(e)) =~= names.log(a).push((names.entry)(e)));
    assert forall|n: int| 0 <= n <= a.len() implies {
        &&& #[trigger] names.log(a.take(n)) == names.log(a).take(n)
        &&& names.log(a.skip(n)) == names.log(a).skip(n)
    } by {
        assert(names.log(a.take(n)) =~= names.log(a).take(n));
        assert(names.log(a.skip(n)) =~= names.log(a).skip(n));
    }
    assert(names.log(Seq::empty()) =~= Seq::<int>::empty());
}

proof fn lemma_tail(names: Names, cfg: m::Config, full: Seq<Entry>, acc: Seq<Entry>)
    requires
        names.ok(cfg),
    ensures
        names.log(tail_after(full, acc)) == m::tail_after(names.log(full), names.log(acc)),
{
    lemma_starts(names, cfg, acc, full);
    if starts(acc, full) {
        assert(names.log(full.skip(acc.len() as int)) =~= names.log(full).skip(acc.len() as int));
    } else {
        assert(names.log(Seq::empty()) =~= Seq::<int>::empty());
    }
}

proof fn lemma_has(names: Names, cfg: m::Config, log: Seq<Entry>, e: Entry)
    requires
        names.ok(cfg),
    ensures
        cfg.has(names.log(log), (names.entry)(e)) == has_command(log, e.command),
{
    let x = names.log(log);
    let c = (names.entry)(e);
    if has_command(log, e.command) {
        let i = choose|i: int| 0 <= i < log.len() && (#[trigger] log[i]).command == e.command;
        assert(x[i] == (names.entry)(log[i]));
        assert((cfg.id)(x[i]) == (cfg.id)(c));
    }
    if cfg.has(x, c) {
        let i = choose|i: int| 0 <= i < x.len() && (cfg.id)(#[trigger] x[i]) == (cfg.id)(c);
        assert(x[i] == (names.entry)(log[i]));
        assert(log[i].command == e.command);
    }
}

proof fn lemma_ended(names: Names, cfg: m::Config, log: Seq<Entry>)
    requires
        names.ok(cfg),
    ensures
        cfg.ended(names.log(log)) == ended(log),
{
    if log.len() > 0 {
        assert(names.log(log).last() == (names.entry)(log.last()));
    }
}

// ---- The voter's steps ----
/// `VoterLog::new`: the first ballot is bound, with an empty Sync.
pub proof fn theorem_new(names: Names, cfg: m::Config, v: m::Voter, held: Held)
    requires
        names.ok(cfg),
        held == (Held {
            promised: names.first,
            label: names.first,
            leads: v == (cfg.leader)(0),
            acc: Seq::empty(),
            durable: 0,
            tail: Seq::empty(),
            com: Seq::empty(),
        }),
    ensures
        names.is(cfg, m::init(cfg), v, held),
{
    lemma_parts(names, held.acc, held.tail, arbitrary());
}

/// Rules 1 and 2, `VoterLog::propose`.
pub proof fn theorem_propose(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    entry: Entry,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        held.leads,
        !has_command(held.acc, entry.command),
        !ended(held.acc),
    ensures
        m::propose(cfg, w, (names.ballot)(held.label), (names.entry)(entry), w2),
        m::step(cfg, w, w2),
        names.is(cfg, w2, v, held.proposed(entry)),
        (w2.b)((names.ballot)(held.label)).prop == names.log(held.acc.push(entry)),
{
    let b = (names.ballot)(held.label);
    let c = (names.entry)(entry);
    assert(ballot_ok(cfg, w, b));
    lemma_has(names, cfg, held.acc, entry);
    lemma_ended(names, cfg, held.acc);
    lemma_parts(names, held.acc, held.tail, entry);
    let w2 = m::proposed(cfg, w, b, c);
    assert(m::propose(cfg, w, b, c, w2));
    w2
}

/// Rule 2, `VoterLog::journaled`: the leader's vote is for that much.
pub proof fn theorem_journaled(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    n: nat,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        held.leads,
        held.durable <= n <= held.acc.len(),
    ensures
        m::leader_durable(cfg, w, (names.ballot)(held.label), n, w2),
        m::step(cfg, w, w2),
        names.is(cfg, w2, v, held.journaled(n)),
        ((w2.b)((names.ballot)(held.label)).ack)(v) == names.log(held.acc.take(n as int)),
{
    let b = (names.ballot)(held.label);
    lemma_parts(names, held.acc, held.tail, arbitrary());
    let w2 = m::led(cfg, w, b, n);
    assert(m::leader_durable(cfg, w, b, n, w2));
    w2
}

/// Rules 3 and 4, `VoterLog::take_frame`: a frame of the leader's log `p` that
/// ends at `j`. It is no step if the voter had acknowledged as much.
pub proof fn theorem_take_frame(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    p: Seq<Entry>,
    j: nat,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        have_votes(cfg, w),
        names.is(cfg, w, v, held),
        held.promised == held.label,
        v != (cfg.leader)((names.ballot)(held.label)),
        (w.b)((names.ballot)(held.label)).prop == names.log(p),
        j <= p.len(),
        agree(held.acc, p.take(j as int)),
    ensures
        w2 == w || m::step(cfg, w, w2),
        names.is(cfg, w2, v, held.accepted(p.take(j as int))),
        // Its acknowledgement of `j` is true.
        m::starts(names.log(p.take(j as int)), ((w2.b)((names.ballot)(held.label)).ack)(v)),
{
    let b = (names.ballot)(held.label);
    let f = p.take(j as int);
    let ack = ((w.b)(b).ack)(v);
    assert(voter_ok(cfg, w, v));
    assert(votes_ok(cfg, w, b, v));
    lemma_parts(names, p, p, arbitrary());
    lemma_parts(names, held.acc, held.tail, arbitrary());
    lemma_starts(names, cfg, held.acc, f);
    let acc = longer(held.acc, f);
    lemma_tail(names, cfg, held.full(), acc);
    if ack.len() < j {
        let w2 = m::accepted(w, v, b, j);
        assert(m::accept(cfg, w, v, b, j, w2));
        w2
    } else {
        if held.acc.len() < j {
            lemma_goes_past(cfg, w, v, j);
        }
        assert(held.durable == held.acc.len());
        super::voter::proof::lemma_within(held, f);
        assert forall|i: int| 0 <= i < j implies #[trigger] names.log(f)[i] == ack[i] by {
            assert(ack[i] == names.log(p)[i]);
        }
        w
    }
}

/// Rule 5, `VoterLog::pre_accept`, for a member of the ballot's fast set.
pub proof fn theorem_pre_accept(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    entry: Entry,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        held.promised == held.label,
        v != (cfg.leader)((names.ballot)(held.label)),
        (cfg.fast)((names.ballot)(held.label)).contains(v),
        !has_command(held.full(), entry.command),
        !ended(held.full()),
    ensures
        m::step(cfg, w, w2),
        names.is(cfg, w2, v, held.pre_accepted(entry)),
        // Its vote is true.
        ((w2.b)((names.ballot)(held.label)).fast)(v).contains(names.log(held.full().push(entry))),
{
    let b = (names.ballot)(held.label);
    let c = (names.entry)(entry);
    assert(voter_ok(cfg, w, v));
    lemma_has(names, cfg, held.full(), entry);
    lemma_ended(names, cfg, held.full());
    lemma_parts(names, held.acc, held.tail, entry);
    lemma_parts(names, held.full(), held.tail, entry);
    lemma_parts(names, held.tail, held.tail, entry);
    let w2 = m::pre_accepted(w, v, b, c);
    assert(m::pre_accept(cfg, w, v, b, c, w2));
    w2
}

/// Rule 6, `VoterLog::learn`: `g` is decided. It is no step if the voter knew as
/// much.
pub proof fn theorem_learn(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    g: Seq<Entry>,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        m::known(cfg, w, names.log(g)),
    ensures
        w2 == w || m::step(cfg, w, w2),
        names.is(cfg, w2, v, held.learned(g)),
{
    if g.len() <= held.com.len() {
        w
    } else {
        lemma_parts(names, held.acc, held.tail, arbitrary());
        lemma_starts(names, cfg, g, held.acc);
        lemma_tail(names, cfg, held.full(), g);
        let w2 = m::learned(cfg, w, v, names.log(g));
        assert(m::learn(cfg, w, v, names.log(g), w2));
        w2
    }
}

/// Rule 7, `VoterLog::promise`.
pub proof fn theorem_promise(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    ballot: Ballot,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        cfg.voters.contains(v),
        since(names.first, ballot),
        above(ballot, held.promised),
        held.durable == held.acc.len(),
    ensures
        m::step(cfg, w, w2),
        names.is(cfg, w2, v, Held { promised: ballot, leads: false, ..held }),
        ((w2.b)((names.ballot)(ballot)).report)(v) == Some(names.report(held)),
{
    let b = (names.ballot)(ballot);
    let w2 = m::promised(cfg, w, v, b);
    assert(m::promise(cfg, w, v, b, w2));
    w2
}

/// Rule 10, `VoterLog::install`: `p` is the ballot's Sync.
pub proof fn theorem_install(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    ballot: Ballot,
    p: Seq<Entry>,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        held.promised == ballot,
        above(ballot, held.label),
        v != (cfg.leader)((names.ballot)(ballot)),
        (w.b)((names.ballot)(ballot)).sync == Some(names.log(p)),
        agree(held.com, p),
    ensures
        m::step(cfg, w, w2),
        names.is(cfg, w2, v, held.installed(ballot, p)),
        ((w2.b)((names.ballot)(ballot)).ack)(v) == names.log(p),
{
    let b = (names.ballot)(ballot);
    lemma_starts(names, cfg, held.com, p);
    lemma_starts(names, cfg, p, held.com);
    lemma_parts(names, p, p, arbitrary());
    let w2 = m::installed(w, v, b);
    assert(m::install(cfg, w, v, b, w2));
    w2
}

/// Rule 9, `VoterLog::bind`: `p` is what the candidate selected.
pub proof fn theorem_bind(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    ballot: Ballot,
    q: Set<m::Voter>,
    top: m::Voter,
    p: Seq<Entry>,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        held.promised == ballot,
        above(ballot, held.label),
        v == (cfg.leader)((names.ballot)(ballot)),
        // It binds a ballot once.
        (w.b)((names.ballot)(ballot)).sync is None,
        m::selects(cfg, w, (names.ballot)(ballot), q, top, names.log(p)),
        starts(held.com, p),
    ensures
        m::step(cfg, w, w2),
        names.is(cfg, w2, v, Held { leads: true, ..held.installed(ballot, p) }),
        (w2.b)((names.ballot)(ballot)).sync == Some(names.log(p)),
        (w2.b)((names.ballot)(ballot)).prop == names.log(p),
{
    let b = (names.ballot)(ballot);
    lemma_starts(names, cfg, held.com, p);
    lemma_parts(names, p, p, arbitrary());
    let w2 = m::bound(cfg, w, b, names.log(p));
    assert(m::bind(cfg, w, b, q, top, names.log(p), w2));
    w2
}

/// Rule 11, `VoterLog::restart`.
pub proof fn theorem_restart(
    names: Names,
    cfg: m::Config,
    w: m::World,
    v: m::Voter,
    held: Held,
    n: nat,
) -> (w2: m::World)
    requires
        names.ok(cfg),
        inv(cfg, w),
        names.is(cfg, w, v, held),
        n <= held.com.len(),
        held.durable <= held.acc.len(),
    ensures
        m::step(cfg, w, w2),
        names.is(cfg, w2, v, held.restarted(n)),
{
    lemma_parts(names, held.acc, held.tail, arbitrary());
    lemma_parts(names, held.com, held.tail, arbitrary());
    lemma_starts(names, cfg, held.acc.take(held.durable as int), held.com.take(n as int));
    let w2 = m::restarted(cfg, w, v, n);
    assert(m::restart(cfg, w, v, n, w2));
    w2
}

} // verus!
