//! What a leader's proposals are, and what the commit frontier says of them
//! (task-d139; design Sections 4.7 and 4.8).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use vstd::laws_cmp::obeys_cmp;
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv, increasing_seq};
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
pub use crate::commands::proof::Table;
use crate::commands::proof::{Step, lemma_step_keeps, steps};
pub use crate::forgetting::proof::{machine_laws, unforgotten};
use crate::phase::Phase;
use crate::phase::proof::rank;

verus! {

#[verifier::external_type_specification]
pub struct ExProposal(Proposal);

/// The entries of an index by sequence number are those of the proposals
/// that `belongs` says.
pub open spec fn indexes(
    index: Set<(u64, CommandId)>,
    held: Map<CommandId, Proposal>,
    belongs: spec_fn(Proposal) -> bool,
) -> bool {
    forall|key: (u64, CommandId)| #[trigger]
        index.contains(key) <==> held.contains_key(key.1) && held[key.1].seqnum == key.0 && belongs(
            held[key.1],
        )
}

/// A batch or an execution is still to come.
pub open spec fn is_unsettled(p: Proposal) -> bool {
    !(p.durable && p.executed)
}

/// What a leader proposed, and keeps.
pub struct Proposed {
    pub held: Map<CommandId, Proposal>,
    /// The number of the next proposal.
    pub next: u64,
    /// The commands whose proposals are held back.
    pub held_back: Set<CommandId>,
}

impl Proposals {
    pub open(in crate::leader::proposals) spec fn inv(self) -> bool {
        let held = self.by_command@;
        &&& btree_map_inv(&self.by_barrier)
        &&& btree_set_inv(&self.unsettled)
        &&& btree_set_inv(&self.durable)
        &&& btree_set_inv(&self.held_back)
        &&& self@.numbered()
        &&& indexes(self.unsettled@, held, |p: Proposal| is_unsettled(p))
        &&& indexes(self.durable@, held, |p: Proposal| p.durable)
        &&& forall|key: (u64, CommandId)| #[trigger]
            self.held_back@.contains(key) ==> held.contains_key(key.1) && held[key.1].seqnum
                == key.0
        &&& forall|c: CommandId| #[trigger]
            held.contains_key(c) ==> self.by_barrier@.contains_key(held[c].barrier)
                && self.by_barrier@[held[c].barrier] == c
        &&& forall|b: BarrierId| #[trigger]
            self.by_barrier@.contains_key(b) ==> held.contains_key(self.by_barrier@[b])
                && held[self.by_barrier@[b]].barrier == b
    }
}

impl View for Proposals {
    type V = Proposed;

    open(in crate::leader::proposals) spec fn view(&self) -> Proposed {
        Proposed {
            held: self.by_command@,
            next: self.next,
            held_back: self.by_command@.dom().filter(
                |c: CommandId| self.held_back@.contains((self.by_command@[c].seqnum, c)),
            ),
        }
    }
}

impl Proposed {
    pub open spec fn none() -> Proposed {
        Proposed { held: Map::empty(), next: 0, held_back: Set::empty() }
    }

    /// Each proposal is its command's, with a number below the next that no
    /// other has. Only proposals are held back.
    pub open spec fn numbered(self) -> bool {
        &&& forall|c: CommandId| #[trigger]
            self.held.contains_key(c) ==> self.held[c].command == c && self.held[c].seqnum
                < self.next
        &&& forall|c: CommandId, d: CommandId| #[trigger]
            self.held.contains_key(c) && #[trigger] self.held.contains_key(d) && self.held[c].seqnum
                == self.held[d].seqnum ==> c == d
        &&& forall|c: CommandId| #[trigger] self.held_back.contains(c) ==> self.held.contains_key(c)
    }

    /// One of the proposals waits on the batch `barrier`.
    pub open spec fn writes(self, barrier: BarrierId) -> bool {
        exists|c: CommandId| #[trigger] self.held.contains_key(c) && self.held[c].barrier == barrier
    }

    /// `p` is a new proposal, of a command that has none, in its turn, with a
    /// batch of its own.
    pub open spec fn takes(self, p: Proposal) -> bool {
        &&& p.seqnum == self.next
        &&& self.next < u64::MAX
        &&& !p.durable
        &&& !p.executed
        &&& !self.held.contains_key(p.command)
        &&& !self.writes(p.barrier)
    }

    pub open spec fn put(self, p: Proposal) -> Proposed {
        Proposed {
            held: self.held.insert(p.command, p),
            next: (p.seqnum + 1) as u64,
            held_back: if p.published {
                self.held_back
            } else {
                self.held_back.insert(p.command)
            },
        }
    }

    /// With `p` for the proposal of `c`, if it has one.
    pub open spec fn with(self, c: CommandId, p: Proposal) -> Proposed {
        if self.held.contains_key(c) {
            Proposed { held: self.held.insert(c, p), ..self }
        } else {
            self
        }
    }

    pub open spec fn written(self, c: CommandId, call: u64) -> Proposed {
        let p = self.held[c];
        self.with(
            c,
            Proposal {
                durable: true,
                sent: if p.published && p.sent is None {
                    Some(call)
                } else {
                    p.sent
                },
                ..p
            },
        )
    }

    pub open spec fn executed(self, c: CommandId) -> Proposed {
        self.with(c, Proposal { executed: true, ..self.held[c] })
    }

    pub open spec fn retried(self, c: CommandId, barrier: BarrierId) -> Proposed {
        let p = self.held[c];
        let again = Proposal { barrier, attempts: (p.attempts + 1) as u32, published: true, ..p };
        Proposed { held_back: self.held_back.remove(c), ..self.with(c, again) }
    }

    pub open spec fn sent(self, c: CommandId, call: u64) -> Proposed {
        let p = self.held[c];
        self.with(
            c,
            Proposal {
                sent: if p.sent is None {
                    Some(call)
                } else {
                    p.sent
                },
                ..p
            },
        )
    }

    pub open spec fn sent_to_all(self, through: u64) -> Proposed {
        Proposed {
            held_back: self.held_back.filter(|c: CommandId| self.held[c].seqnum > through),
            ..self
        }
    }

    pub open spec fn forget(self, c: CommandId) -> Proposed {
        Proposed { held: self.held.remove(c), held_back: self.held_back.remove(c), ..self }
    }

    pub open spec fn sweep(self, table: Table) -> Proposed {
        Proposed {
            held: unforgotten(table, self.held),
            held_back: self.held_back.filter(|c: CommandId| !table.is_forgotten(c)),
            ..self
        }
    }

    /// Proposals are dropped, of commands that `table` has forgotten, and
    /// nothing else changes.
    pub open spec fn drops(self, table: Table, after: Proposed) -> bool {
        &&& after.next == self.next
        &&& forall|c: CommandId| #[trigger]
            after.held.contains_key(c) ==> self.held.contains_key(c) && after.held[c]
                == self.held[c]
        &&& forall|c: CommandId| #[trigger]
            self.held.contains_key(c) ==> after.held.contains_key(c) || table.is_forgotten(c)
        &&& forall|c: CommandId| #[trigger]
            after.held_back.contains(c) <==> self.held_back.contains(c) && after.held.contains_key(
                c,
            )
    }

    pub proof fn lemma_drops_none(self, table: Table)
        requires
            self.numbered(),
        ensures
            self.drops(table, self),
    {
    }

    pub proof fn lemma_forget_drops(self, table: Table, then: Proposed, c: CommandId)
        requires
            self.drops(table, then),
            table.is_forgotten(c),
        ensures
            self.drops(table, then.forget(c)),
    {
    }

    pub proof fn lemma_sweep_drops(self, table: Table, then: Proposed)
        requires
            self.drops(table, then),
        ensures
            self.drops(table, then.sweep(table)),
    {
    }

    /// The proposal of `c` is durable, and its command decided here.
    pub open spec fn is_done(self, table: Table, c: CommandId) -> bool {
        self.held[c].durable && (self.held[c].executed || table.has_reached(c, Phase::Commit))
    }

    /// Every proposal numbered below `end` is done.
    pub open spec fn done_below(self, table: Table, end: int) -> bool {
        forall|c: CommandId| #[trigger]
            self.held.contains_key(c) && self.held[c].seqnum < end ==> self.is_done(table, c)
    }

    /// `end` is as far as every proposal is done.
    pub open spec fn stops_at(self, table: Table, end: int) -> bool {
        &&& 0 <= end <= self.next
        &&& self.done_below(table, end)
        &&& end < self.next ==> !self.done_below(table, end + 1)
    }

    pub open spec fn has_executed(self, table: Table, c: CommandId) -> bool {
        self.held[c].executed || table.executed(c)
    }

    pub open spec fn executed_below(self, table: Table, end: int) -> bool {
        forall|c: CommandId| #[trigger]
            self.held.contains_key(c) && self.held[c].seqnum < end ==> self.has_executed(table, c)
    }

    /// `listed` are the commands whose proposals `belongs` says, in the
    /// leader's order.
    pub open spec fn lists(
        self,
        listed: Seq<CommandId>,
        belongs: spec_fn(CommandId) -> bool,
    ) -> bool {
        &&& forall|c: CommandId| #[trigger]
            listed.contains(c) <==> self.held.contains_key(c) && belongs(c)
        &&& forall|i: int, j: int|
            0 <= i < j < listed.len() ==> self.held[#[trigger] listed[i]].seqnum
                < self.held[#[trigger] listed[j]].seqnum
    }
}

impl Proposed {
    pub open spec fn unexecuted(self, table: Table) -> spec_fn(CommandId) -> bool {
        |c: CommandId| !self.has_executed(table, c)
    }

    pub open spec fn unaccepted(self, table: Table) -> spec_fn(CommandId) -> bool {
        |c: CommandId|
            self.held[c].durable && !self.held[c].executed && table.phase_of(c) == Some(
                Phase::PreAccept,
            )
    }

    /// A proposal that is not durable waits on the batch `b`.
    pub open spec fn awaits(self, b: BarrierId) -> bool {
        exists|c: CommandId| #[trigger]
            self.held.contains_key(c) && !self.held[c].durable && self.held[c].barrier == b
    }

    pub open spec fn awaits_among(self, some: Seq<(u64, CommandId)>, b: BarrierId) -> bool {
        exists|i: int|
            0 <= i < some.len() && !self.held[(#[trigger] some[i]).1].durable
                && self.held[some[i].1].barrier == b
    }

    pub proof fn lemma_awaits_next(
        self,
        all: Seq<(u64, CommandId)>,
        i: int,
        before: Seq<BarrierId>,
        after: Seq<BarrierId>,
    )
        requires
            0 <= i < all.len(),
            forall|b: BarrierId| #[trigger]
                before.contains(b) <==> self.awaits_among(all.take(i), b),
            after == if self.held[all[i].1].durable {
                before
            } else {
                before.push(self.held[all[i].1].barrier)
            },
        ensures
            forall|b: BarrierId| #[trigger]
                after.contains(b) <==> self.awaits_among(all.take(i + 1), b),
    {
        let (some, more) = (all.take(i), all.take(i + 1));
        assert(more[i] == all[i]);
        assert forall|b: BarrierId| #[trigger]
            after.contains(b) <==> self.awaits_among(more, b) by {
            if self.awaits_among(some, b) {
                let k = choose|k: int|
                    0 <= k < some.len() && !self.held[(#[trigger] some[k]).1].durable
                        && self.held[some[k].1].barrier == b;
                assert(more[k] == some[k]);
            }
            if self.awaits_among(more, b) {
                let k = choose|k: int|
                    0 <= k < more.len() && !self.held[(#[trigger] more[k]).1].durable
                        && self.held[more[k].1].barrier == b;
                if k < i {
                    assert(some[k] == more[k]);
                }
            }
            if after.len() > before.len() {
                assert(after.last() == self.held[all[i].1].barrier);
                if before.contains(b) {
                    let k = choose|k: int| 0 <= k < before.len() && before[k] == b;
                    assert(after[k] == b);
                }
            }
        }
    }
}

impl Proposals {
    /// `all` are the unsettled proposals, in the leader's order.
    pub(in crate::leader::proposals) open spec fn in_order(
        self,
        all: Seq<(u64, CommandId)>,
    ) -> bool {
        &&& forall|key: (u64, CommandId)| #[trigger]
            all.contains(key) <==> self.unsettled@.contains(key)
        &&& forall|i: int, j: int|
            0 <= i < j < all.len() ==> (#[trigger] all[i]).0 < (#[trigger] all[j]).0
    }

    pub(in crate::leader::proposals) proof fn lemma_in_order(self, listed: Seq<&(u64, CommandId)>)
        requires
            self.inv(),
            listed.unref().to_set() == self.unsettled@,
            listed.no_duplicates(),
            increasing_seq(listed),
        ensures
            self.in_order(listed.unref()),
    {
        let all = listed.unref();
        lemma_ascending(listed);
        assert forall|key: (u64, CommandId)| #[trigger]
            all.contains(key) <==> self.unsettled@.contains(key) by {
            assert(all.contains(key) <==> all.to_set().contains(key));
        }
        assert forall|i: int, j: int| 0 <= i < j < all.len() implies (#[trigger] all[i]).0 < (
        #[trigger] all[j]).0 by {
            assert(all.contains(all[i]) && all.contains(all[j]));
            if all[i].0 == all[j].0 {
                assert(all[i].1 == all[j].1);
                assert(listed[i] == listed[j]);
            }
        }
    }

    pub proof fn lemma_numbered(self)
        requires
            self.inv(),
        ensures
            self@.numbered(),
    {
    }

    /// What isn't among the unsettled has executed.
    pub(in crate::leader::proposals) proof fn lemma_all_executed(
        self,
        table: Table,
        from: int,
        to: int,
    )
        requires
            self.inv(),
            forall|key: (u64, CommandId)| #[trigger]
                self.unsettled@.contains(key) && key.0 >= from ==> key.0 >= to,
        ensures
            self@.executed_between(table, from, to),
    {
        assert forall|c: CommandId| #[trigger]
            self@.held.contains_key(c) && from <= self@.held[c].seqnum
                < to implies self@.has_executed(table, c) by {
            let key = (self@.held[c].seqnum, c);
            assert(self.unsettled@.contains(key) <==> is_unsettled(self@.held[c]));
        }
    }

    /// The first open proposal is where the frontier stops.
    pub(in crate::leader::proposals) proof fn lemma_first_open(
        self,
        table: Table,
        all: Seq<(u64, CommandId)>,
        i: int,
    )
        requires
            self.inv(),
            self.in_order(all),
            0 <= i < all.len(),
            forall|k: int| 0 <= k < i ==> self@.is_done(table, (#[trigger] all[k]).1),
            !self@.is_done(table, all[i].1),
        ensures
            self@.stops_at(table, all[i].0 as int),
    {
        assert(all.contains(all[i]));
        assert forall|c: CommandId| #[trigger]
            self@.held.contains_key(c) && self@.held[c].seqnum < all[i].0 implies self@.is_done(
            table,
            c,
        ) by {
            self.lemma_found(all, c);
        }
    }

    pub(in crate::leader::proposals) proof fn lemma_none_open(
        self,
        table: Table,
        all: Seq<(u64, CommandId)>,
    )
        requires
            self.inv(),
            self.in_order(all),
            forall|k: int| 0 <= k < all.len() ==> self@.is_done(table, (#[trigger] all[k]).1),
        ensures
            self@.stops_at(table, self.next as int),
    {
        assert forall|c: CommandId| #[trigger]
            self@.held.contains_key(c) && self@.held[c].seqnum < self.next implies self@.is_done(
            table,
            c,
        ) by {
            self.lemma_found(all, c);
        }
    }

    /// A proposal that is not in the list is durable and executed.
    pub(in crate::leader::proposals) proof fn lemma_found(
        self,
        all: Seq<(u64, CommandId)>,
        c: CommandId,
    )
        requires
            self.inv(),
            self.in_order(all),
            self@.held.contains_key(c),
        ensures
            !is_unsettled(self@.held[c]) || exists|k: int|
                0 <= k < all.len() && #[trigger] all[k] == (self@.held[c].seqnum, c),
    {
        let key = (self@.held[c].seqnum, c);
        assert(self.unsettled@.contains(key) <==> is_unsettled(self@.held[c]));
        assert(all.contains(key) <==> self.unsettled@.contains(key));
    }

    pub(in crate::leader::proposals) proof fn lemma_executed_below(
        self,
        table: Table,
        all: Seq<(u64, CommandId)>,
        i: int,
        end: int,
    )
        requires
            self.inv(),
            self.in_order(all),
            0 <= i <= all.len(),
            forall|k: int| 0 <= k < i ==> self@.has_executed(table, (#[trigger] all[k]).1),
            i < all.len() ==> all[i].0 >= end,
        ensures
            self@.executed_below(table, end),
    {
        assert forall|c: CommandId| #[trigger]
            self@.held.contains_key(c) && self@.held[c].seqnum < end implies self@.has_executed(
            table,
            c,
        ) by {
            self.lemma_found(all, c);
        }
    }

    /// `listed` are the commands of `some` that `belongs` says, in order.
    pub(in crate::leader::proposals) open spec fn lists_so_far(
        self,
        some: Seq<(u64, CommandId)>,
        listed: Seq<CommandId>,
        belongs: spec_fn(CommandId) -> bool,
    ) -> bool {
        &&& forall|c: CommandId| #[trigger]
            listed.contains(c) <==> some.contains((self@.held[c].seqnum, c)) && belongs(c)
        &&& forall|i: int, j: int|
            0 <= i < j < listed.len() ==> self@.held[#[trigger] listed[i]].seqnum
                < self@.held[#[trigger] listed[j]].seqnum
    }

    pub(in crate::leader::proposals) proof fn lemma_lists_next(
        self,
        all: Seq<(u64, CommandId)>,
        i: int,
        before: Seq<CommandId>,
        after: Seq<CommandId>,
        belongs: spec_fn(CommandId) -> bool,
    )
        requires
            self.inv(),
            self.in_order(all),
            0 <= i < all.len(),
            self.lists_so_far(all.take(i), before, belongs),
            after == if belongs(all[i].1) {
                before.push(all[i].1)
            } else {
                before
            },
        ensures
            self.lists_so_far(all.take(i + 1), after, belongs),
    {
        let c = all[i].1;
        assert(all.contains(all[i]));
        assert(all[i] == (self@.held[c].seqnum, c));
        let (some, more) = (all.take(i), all.take(i + 1));
        assert(more =~= some.push(all[i]));
        assert forall|d: CommandId| #[trigger]
            after.contains(d) <==> more.contains((self@.held[d].seqnum, d)) && belongs(d) by {
            let key = (self@.held[d].seqnum, d);
            lemma_pushed(some, all[i], key);
            if belongs(c) {
                lemma_pushed(before, c, d);
            }
        }
        assert forall|k: int| 0 <= k < before.len() implies self@.held[#[trigger] before[k]].seqnum
            < self@.held[c].seqnum by {
            assert(before.contains(before[k]));
            let key = (self@.held[before[k]].seqnum, before[k]);
            let at = choose|at: int| 0 <= at < some.len() && some[at] == key;
            assert(all[at] == key);
        }
    }

    pub(in crate::leader::proposals) proof fn lemma_lists_all(
        self,
        all: Seq<(u64, CommandId)>,
        listed: Seq<CommandId>,
        belongs: spec_fn(CommandId) -> bool,
    )
        requires
            self.inv(),
            self.in_order(all),
            self.lists_so_far(all.take(all.len() as int), listed, belongs),
            forall|c: CommandId| #[trigger]
                self@.held.contains_key(c) && belongs(c) ==> is_unsettled(self@.held[c]),
        ensures
            self@.lists(listed, belongs),
    {
        assert(all.take(all.len() as int) =~= all);
        assert forall|c: CommandId| #[trigger]
            listed.contains(c) <==> self@.held.contains_key(c) && belongs(c) by {
            let key = (self@.held[c].seqnum, c);
            assert(all.contains(key) <==> self.unsettled@.contains(key));
        }
    }

    pub(in crate::leader::proposals) proof fn lemma_awaits_all(self, all: Seq<(u64, CommandId)>)
        requires
            self.inv(),
            self.in_order(all),
        ensures
            forall|b: BarrierId| #[trigger]
                self@.awaits_among(all.take(all.len() as int), b) <==> self@.awaits(b),
    {
        assert(all.take(all.len() as int) =~= all);
        assert forall|b: BarrierId| #[trigger] self@.awaits_among(all, b) <==> self@.awaits(b) by {
            if self@.awaits_among(all, b) {
                let k = choose|k: int|
                    0 <= k < all.len() && !self@.held[(#[trigger] all[k]).1].durable
                        && self@.held[all[k].1].barrier == b;
                assert(all.contains(all[k]));
                assert(self@.held.contains_key(all[k].1));
            }
            if self@.awaits(b) {
                let c = choose|c: CommandId| #[trigger]
                    self@.held.contains_key(c) && !self@.held[c].durable && self@.held[c].barrier
                        == b;
                self.lemma_found(all, c);
            }
        }
    }

    pub(in crate::leader::proposals) proof fn lemma_none_held_back(self)
        requires
            self.inv(),
        ensures
            self.held_back@.len() == 0 <==> self@.held_back == Set::<CommandId>::empty(),
    {
        if self.held_back@.len() == 0 {
            assert(self.held_back@ =~= Set::empty());
            assert(self@.held_back =~= Set::empty());
        } else {
            let key = self.held_back@.choose();
            assert(self.held_back@.contains(key));
            assert(self@.held_back.contains(key.1));
        }
    }

    /// The first of what is held back is one of them.
    pub(in crate::leader::proposals) proof fn lemma_first_held_back(
        self,
        listed: Seq<&(u64, CommandId)>,
    )
        requires
            listed.unref().to_set() == self.held_back@,
            listed.len() > 0,
        ensures
            self.held_back@.contains(*listed[0]),
    {
        assert(listed.unref().contains(listed.unref()[0]));
    }

    /// All that is held back still is past `through`, and nothing else past it
    /// was let go.
    pub(in crate::leader::proposals) proof fn lemma_let_go(
        self,
        after: Proposals,
        listed: Seq<&(u64, CommandId)>,
        through: u64,
    )
        requires
            self.inv(),
            after.inv(),
            after@.held == self@.held,
            after@.next == self@.next,
            self.lets_go(after, through),
            listed.unref().to_set() == after.held_back@,
            increasing_seq(listed),
            listed.len() > 0 ==> listed[0].0 > through,
        ensures
            after@ == self@.sent_to_all(through),
    {
        lemma_ascending(listed);
        assert forall|key: (u64, CommandId)| #[trigger] after.held_back@.contains(key) implies key.0
            > through by {
            assert(listed.unref().contains(key));
            let k = choose|k: int| 0 <= k < listed.len() && listed.unref()[k] == key;
            assert(listed[k].0 >= listed[0].0);
        }
        assert(after@.held_back =~= self@.sent_to_all(through).held_back);
    }

    /// What was held back up to a number up to `through` is let go, from the
    /// first on.
    pub(in crate::leader::proposals) open spec fn lets_go(
        self,
        after: Proposals,
        through: u64,
    ) -> bool {
        forall|key: (u64, CommandId)|
            {
                &&& #[trigger] after.held_back@.contains(key) ==> self.held_back@.contains(key)
                &&& self.held_back@.contains(key) && key.0 > through ==> after.held_back@.contains(
                    key,
                )
            }
    }
}

/// What a set of entries lists goes up by number.
pub proof fn lemma_ascending(listed: Seq<&(u64, CommandId)>)
    requires
        increasing_seq(listed),
    ensures
        forall|i: int, j: int|
            0 <= i < j < listed.len() ==> (#[trigger] listed[i]).0 <= (#[trigger] listed[j]).0,
{
    broadcast use vstd::laws_cmp::group_laws_cmp;
    broadcast use coord_types::ids::proof::command_id::lemma_ordered;
    broadcast use vstd::std_specs::btree::axiom_increasing_seq_meaning;

    assert(obeys_cmp::<CommandId>());
    assert(obeys_cmp::<(u64, CommandId)>());
    assert(obeys_cmp::<&(u64, CommandId)>());
    assert forall|i: int, j: int| 0 <= i < j < listed.len() implies (#[trigger] listed[i]).0 <= (
    #[trigger] listed[j]).0 by {
        assert(<&(u64, CommandId) as OrdSpec>::cmp_spec(&listed[i], &listed[j]) is Less);
        assert(<(u64, CommandId) as OrdSpec>::cmp_spec(listed[i], listed[j]) is Less);
    }
}

proof fn lemma_pushed<T>(some: Seq<T>, last: T, x: T)
    ensures
        some.push(last).contains(x) <==> some.contains(x) || x == last,
{
    let more = some.push(last);
    assert(more[some.len() as int] == last);
    if some.contains(x) {
        let k = choose|k: int| 0 <= k < some.len() && some[k] == x;
        assert(more[k] == x);
    }
}

/// The first number past a frontier.
pub open spec fn past(frontier: Option<u64>) -> int {
    match frontier {
        Some(through) => through + 1,
        None => 0,
    }
}

/// `after` is the proposal `before`, at a later time: the same command, in
/// the same place and by the same facts, from the same rows.
pub open spec fn is_still(before: Proposal, after: Proposal) -> bool {
    &&& after.command == before.command
    &&& after.seqnum == before.seqnum
    &&& after.deps == before.deps
    &&& after.path == before.path
    &&& after.paths == before.paths
    &&& after.admission == before.admission
    &&& after.updates == before.updates
    &&& after.accepts == before.accepts
    &&& before.durable ==> after.durable
    &&& before.executed ==> after.executed
}

/// What a leader does with its proposals.
pub enum Act {
    Put { p: Proposal },
    Written { c: CommandId, call: u64 },
    Executed { c: CommandId },
    Retried { c: CommandId, barrier: BarrierId },
    Sent { c: CommandId, call: u64 },
    SentToAll { through: u64 },
    Drop,
}

/// `act` takes the proposals from `before` to `after`. A command is marked
/// executed once the table says so, and dropped once the table forgot it.
pub open spec fn acts(before: Proposed, act: Act, table: Table, after: Proposed) -> bool {
    match act {
        Act::Put { p } => before.takes(p) && after == before.put(p),
        Act::Written { c, call } => after == before.written(c, call),
        Act::Executed { c } => table.executed(c) && after == before.executed(c),
        Act::Retried { c, barrier } => after == before.retried(c, barrier),
        Act::Sent { c, call } => after == before.sent(c, call),
        Act::SentToAll { through } => after == before.sent_to_all(through),
        Act::Drop => before.drops(table, after),
    }
}

/// A leader's proposals and its command table.
pub struct Led {
    pub proposed: Proposed,
    pub table: Table,
}

pub enum Move {
    Acts(Act),
    Steps(Step),
}

/// The proposals move, or the table does.
pub open spec fn moves(before: Led, by: Move, after: Led) -> bool {
    match by {
        Move::Acts(act) => after.table == before.table && acts(
            before.proposed,
            act,
            before.table,
            after.proposed,
        ),
        Move::Steps(step) => after.proposed == before.proposed && steps(
            before.table,
            step,
            after.table,
        ),
    }
}

pub open spec fn moved_at(run: Seq<Led>, taken: Seq<Move>, i: int) -> bool {
    moves(run[i], taken[i], run[i + 1])
}

/// The states of a leader from the start of its ballot, each what the move
/// taken there makes of the one before.
pub open spec fn is_reign(run: Seq<Led>, taken: Seq<Move>) -> bool {
    &&& run.len() == taken.len() + 1
    &&& run[0].proposed == Proposed::none()
    &&& forall|i: int| 0 <= i < run.len() ==> (#[trigger] run[i]).table.is_sound()
    &&& forall|i: int| 0 <= i < taken.len() ==> #[trigger] moved_at(run, taken, i)
}

impl Led {
    /// The numbers are right, and what is marked executed is.
    pub open spec fn holds(self) -> bool {
        &&& self.proposed.numbered()
        &&& forall|c: CommandId| #[trigger]
            self.proposed.held.contains_key(c) && self.proposed.held[c].executed
                ==> self.table.executed(c)
    }

    /// Every proposal is still what it was, or its command executed and was
    /// forgotten. What else there is came later, under a later number.
    pub open spec fn goes_on(self, after: Led) -> bool {
        let held = self.proposed.held;
        let then = after.proposed.held;
        &&& self.proposed.next <= after.proposed.next
        &&& forall|c: CommandId| #[trigger] self.table.executed(c) ==> after.table.executed(c)
        &&& forall|c: CommandId| #[trigger]
            self.table.has_reached(c, Phase::Commit) ==> after.table.has_reached(c, Phase::Commit)
        &&& forall|c: CommandId| #[trigger]
            held.contains_key(c) ==> then.contains_key(c) && is_still(held[c], then[c])
                || after.table.executed(c) && (then.contains_key(c) ==> then[c].seqnum
                >= self.proposed.next)
        &&& forall|c: CommandId| #[trigger]
            then.contains_key(c) ==> held.contains_key(c) || then[c].seqnum >= self.proposed.next
    }
}

proof fn lemma_goes_on(first: Led, then: Led, last: Led)
    requires
        first.goes_on(then),
        then.goes_on(last),
        first.holds(),
        then.holds(),
    ensures
        first.goes_on(last),
{
    let held = first.proposed.held;
    let after = last.proposed.held;
    assert forall|c: CommandId| #[trigger] held.contains_key(c) implies after.contains_key(c)
        && is_still(held[c], after[c]) || last.table.executed(c) && (after.contains_key(c)
        ==> after[c].seqnum >= first.proposed.next) by {
        let between = then.proposed.held;
        if !(between.contains_key(c) && is_still(held[c], between[c])) {
            assert(then.table.executed(c));
        }
    }
    assert forall|c: CommandId| #[trigger] after.contains_key(c) implies held.contains_key(c)
        || after[c].seqnum >= first.proposed.next by {
        if then.proposed.held.contains_key(c) {
        }
    }
}

pub proof fn lemma_move(before: Led, by: Move, after: Led)
    requires
        before.holds(),
        before.table.is_sound(),
        after.table.is_sound(),
        moves(before, by, after),
    ensures
        after.holds(),
        before.goes_on(after),
{
    match by {
        Move::Acts(act) => {
            let held = before.proposed.held;
            let then = after.proposed.held;
            match act {
                Act::Put { p } => lemma_puts(before, p, after),
                Act::Written { c, .. } => lemma_updates(before, c, then[c], after),
                Act::Executed { c } => lemma_updates(before, c, then[c], after),
                Act::Retried { c, .. } => lemma_updates(before, c, then[c], after),
                Act::Sent { c, .. } => lemma_updates(before, c, then[c], after),
                Act::SentToAll { .. } => {
                    let c = arbitrary();
                    assert(held =~= before.proposed.with(c, held[c]).held);
                    lemma_updates(before, c, held[c], after);
                },
                Act::Drop => lemma_drops(before, after),
            }
        },
        Move::Steps(step) => {
            lemma_step_keeps(before.table, step, after.table);
            assert forall|c: CommandId| #[trigger]
                before.table.has_reached(c, Phase::Commit) implies after.table.has_reached(
                c,
                Phase::Commit,
            ) by {
                assert(before.table.executed(c) || before.table.committed(c));
            }
        },
    }
}

proof fn lemma_puts(before: Led, p: Proposal, after: Led)
    requires
        before.holds(),
        after.table == before.table,
        before.proposed.takes(p),
        after.proposed == before.proposed.put(p),
    ensures
        after.holds(),
        before.goes_on(after),
{
}

/// Nothing but the proposal of `c` changes, to a later state of it.
proof fn lemma_updates(before: Led, c: CommandId, p: Proposal, after: Led)
    requires
        before.holds(),
        after.table == before.table,
        after.proposed.next == before.proposed.next,
        after.proposed.held == before.proposed.with(c, p).held,
        forall|d: CommandId| #[trigger]
            after.proposed.held_back.contains(d) ==> before.proposed.held_back.contains(d),
        before.proposed.held.contains_key(c) ==> is_still(before.proposed.held[c], p) && (p.executed
            ==> before.proposed.held[c].executed || before.table.executed(c)),
    ensures
        after.holds(),
        before.goes_on(after),
{
}

proof fn lemma_drops(before: Led, after: Led)
    requires
        before.holds(),
        before.table.is_sound(),
        after.table == before.table,
        before.proposed.drops(before.table, after.proposed),
    ensures
        after.holds(),
        before.goes_on(after),
{
    assert forall|c: CommandId| #[trigger]
        before.proposed.held.contains_key(c) && !after.proposed.held.contains_key(
            c,
        ) implies after.table.executed(c) by {
        assert(before.table.is_forgotten(c));
    }
}

/// From any time of a reign to any later one.
pub proof fn lemma_reign(run: Seq<Led>, taken: Seq<Move>, i: int, j: int)
    requires
        is_reign(run, taken),
        0 <= i <= j < run.len(),
    ensures
        run[i].holds(),
        run[j].holds(),
        run[i].goes_on(run[j]),
    decreases j,
{
    if j > 0 {
        lemma_reign(
            run,
            taken,
            if i < j {
                i
            } else {
                j - 1
            },
            j - 1,
        );
        assert(moved_at(run, taken, j - 1));
        lemma_move(run[j - 1], taken[j - 1], run[j]);
        if i < j {
            lemma_goes_on(run[i], run[j - 1], run[j]);
        }
    }
}

/// Two proposals of a ballot with the same number, at any two times, are one:
/// the same command, after the same dependencies, by the same facts.
pub proof fn theorem_one_number_is_one_proposal(
    run: Seq<Led>,
    taken: Seq<Move>,
    i: int,
    j: int,
    c: CommandId,
    d: CommandId,
)
    requires
        is_reign(run, taken),
        0 <= i <= j < run.len(),
        run[i].proposed.held.contains_key(c),
        run[j].proposed.held.contains_key(d),
        run[i].proposed.held[c].seqnum == run[j].proposed.held[d].seqnum,
    ensures
        c == d,
        is_still(run[i].proposed.held[c], run[j].proposed.held[d]),
{
    lemma_reign(run, taken, i, j);
    assert(run[i].proposed.held.contains_key(d));
}

/// Every number below the next was given to a proposal.
pub proof fn theorem_no_number_is_skipped(
    run: Seq<Led>,
    taken: Seq<Move>,
    j: int,
    n: u64,
) -> (found: (int, CommandId))
    requires
        is_reign(run, taken),
        0 <= j < run.len(),
        n < run[j].proposed.next,
    ensures
        0 <= found.0 <= j,
        run[found.0].proposed.held.contains_key(found.1),
        run[found.0].proposed.held[found.1].seqnum == n,
    decreases j,
{
    assert(j > 0);
    if n < run[j - 1].proposed.next {
        theorem_no_number_is_skipped(run, taken, j - 1, n)
    } else {
        assert(moved_at(run, taken, j - 1));
        let p = taken[j - 1]->Acts_0->p;
        assert(run[j].proposed == run[j - 1].proposed.put(p));
        (j, p.command)
    }
}

/// What the leader proposed under a number that the frontier covers is
/// decided here, and its proposal durable unless the table forgot the
/// command, whichever proposals are left to look at.
pub proof fn theorem_the_frontier_is_decided(
    run: Seq<Led>,
    taken: Seq<Move>,
    i: int,
    j: int,
    c: CommandId,
    end: int,
)
    requires
        is_reign(run, taken),
        0 <= i <= j < run.len(),
        run[i].proposed.held.contains_key(c),
        run[i].proposed.held[c].seqnum < end,
        run[j].proposed.done_below(run[j].table, end),
    ensures
        run[j].table.has_reached(c, Phase::Commit),
        run[j].proposed.held.contains_key(c) && run[j].proposed.held[c].seqnum < end
            ==> run[j].proposed.held[c].durable,
{
    lemma_reign(run, taken, i, j);
}

/// A frontier that was reached stays reached.
pub proof fn theorem_the_frontier_never_goes_back(
    run: Seq<Led>,
    taken: Seq<Move>,
    i: int,
    j: int,
    end: int,
)
    requires
        is_reign(run, taken),
        0 <= i <= j < run.len(),
        end <= run[i].proposed.next,
        run[i].proposed.done_below(run[i].table, end),
    ensures
        end <= run[j].proposed.next,
        run[j].proposed.done_below(run[j].table, end),
{
    lemma_reign(run, taken, i, j);
}

/// A read that waits until every proposal below the next number of its
/// arrival executed sees every command proposed before it arrived.
pub proof fn theorem_a_read_waits_for_what_came_before(
    run: Seq<Led>,
    taken: Seq<Move>,
    i: int,
    arrived: int,
    j: int,
    c: CommandId,
)
    requires
        is_reign(run, taken),
        0 <= i <= arrived <= j < run.len(),
        run[i].proposed.held.contains_key(c),
        run[j].proposed.executed_below(run[j].table, run[arrived].proposed.next as int),
    ensures
        run[j].table.executed(c),
{
    lemma_reign(run, taken, i, arrived);
    lemma_reign(run, taken, i, j);
}

} // verus!
