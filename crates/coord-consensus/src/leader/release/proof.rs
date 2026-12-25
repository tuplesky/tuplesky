//! What leaves a leader before it executes (task-d139; design Sections 4.3
//! and 17.4).
#![allow(missing_docs)]

use vstd::prelude::*;
use vstd::std_specs::iter::{IteratorSpec, IteratorSpecImpl};

use super::*;
pub use crate::commands::proof::Table;
pub use crate::forgetting::proof::machine_laws;
use crate::leader::proposals::proof::{Led, Move, Proposed, lemma_move, moves};
pub use crate::phase::Phase;
use crate::phase::proof::rank;
use crate::speculation::proof::{Tentative, all_released, commands, went};

verus! {

impl Proposed {
    /// The proposal of `c` has the number `n`, and has not executed.
    pub open spec fn is_open_at(self, table: Table, n: int, c: CommandId) -> bool {
        self.held.contains_key(c) && self.held[c].seqnum == n && !self.has_executed(table, c)
    }

    /// Whatever is numbered from `from` to below `to` has executed.
    pub open spec fn executed_between(self, table: Table, from: int, to: int) -> bool {
        forall|c: CommandId| #[trigger]
            self.held.contains_key(c) && from <= self.held[c].seqnum < to ==> self.has_executed(
                table,
                c,
            )
    }

    /// The commands not executed whose proposals are numbered `from` or later,
    /// in the leader's order.
    pub open spec fn left(self, table: Table, from: int) -> Seq<CommandId>
        decreases self.next - from,
    {
        if from >= self.next {
            Seq::empty()
        } else if exists|c: CommandId| self.is_open_at(table, from, c) {
            seq![choose|c: CommandId| self.is_open_at(table, from, c)] + self.left(table, from + 1)
        } else {
            self.left(table, from + 1)
        }
    }

    pub proof fn lemma_left_skips(self, table: Table, from: int, to: int)
        requires
            from <= to,
            self.executed_between(table, from, to),
        ensures
            self.left(table, from) == self.left(table, to) || to > self.next,
            to >= self.next ==> self.left(table, from) == Seq::<CommandId>::empty(),
        decreases to - from,
    {
        if from < to && from < self.next {
            self.lemma_left_skips(table, from + 1, to);
        }
    }

    pub proof fn lemma_left_next(self, table: Table, from: int, n: int, c: CommandId)
        requires
            self.numbered(),
            from <= n,
            self.is_open_at(table, n, c),
            self.executed_between(table, from, n),
        ensures
            self.left(table, from) == seq![c] + self.left(table, n + 1),
    {
        assert(self.held.contains_key(c));
        self.lemma_left_skips(table, from, n);
        let d = choose|d: CommandId| self.is_open_at(table, n, d);
        assert(self.is_open_at(table, n, d));
    }

    /// `left` is what it says.
    pub proof fn lemma_left(self, table: Table, from: int)
        requires
            self.numbered(),
            from >= 0,
        ensures
            self.lists(
                self.left(table, from),
                |c: CommandId| self.held[c].seqnum >= from && !self.has_executed(table, c),
            ),
        decreases self.next - from,
    {
        let listed = self.left(table, from);
        let belongs = |c: CommandId| self.held[c].seqnum >= from && !self.has_executed(table, c);
        if from < self.next {
            self.lemma_left(table, from + 1);
            let rest = self.left(table, from + 1);
            if exists|c: CommandId| self.is_open_at(table, from, c) {
                let c = choose|c: CommandId| self.is_open_at(table, from, c);
                assert forall|d: CommandId| #[trigger]
                    listed.contains(d) <==> self.held.contains_key(d) && belongs(d) by {
                    if listed.contains(d) {
                        let k = choose|k: int| 0 <= k < listed.len() && listed[k] == d;
                        if k > 0 {
                            assert(rest[k - 1] == d);
                            assert(rest.contains(d));
                        }
                    }
                    if self.held.contains_key(d) && belongs(d) {
                        if self.held[d].seqnum == from {
                            assert(listed[0] == d);
                        } else {
                            assert(rest.contains(d));
                            let k = choose|k: int| 0 <= k < rest.len() && rest[k] == d;
                            assert(listed[k + 1] == d);
                        }
                    }
                }
                assert forall|i: int, j: int|
                    0 <= i < j < listed.len() implies self.held[#[trigger] listed[i]].seqnum
                    < self.held[#[trigger] listed[j]].seqnum by {
                    assert(listed[j] == rest[j - 1]);
                    assert(rest.contains(rest[j - 1]));
                    if i > 0 {
                        assert(listed[i] == rest[i - 1]);
                    }
                }
            } else {
                assert forall|d: CommandId| #[trigger]
                    listed.contains(d) <==> self.held.contains_key(d) && belongs(d) by {
                    if self.held.contains_key(d) && belongs(d) {
                        assert(!self.is_open_at(table, from, d));
                    }
                }
            }
        } else {
            assert forall|d: CommandId| #[trigger]
                listed.contains(d) <==> self.held.contains_key(d) && belongs(d) by {}
        }
    }

    /// The command of `c` is decided here.
    pub open spec fn is_decided(self, table: Table, c: CommandId) -> bool {
        self.held[c].executed || table.has_reached(c, Phase::Commit)
    }
}

impl<'a> Unexecuted<'a> {
    #[verifier::type_invariant]
    pub(in crate::leader::release) open spec fn reads(self) -> bool {
        self.proposals.inv() && self.table.inv()
    }

    pub(in crate::leader::release) proof fn lemma_next(self)
        requires
            self.proposals.inv(),
        ensures
            forall|n: int, c: CommandId| #[trigger]
                self.proposals@.is_open_at(self.table@, n, c) && self.from <= n
                    && self.proposals@.executed_between(self.table@, self.from as int, n)
                    ==> self.proposals@.left(self.table@, self.from as int) == seq![c]
                    + self.proposals@.left(self.table@, n + 1),
            self.proposals@.executed_between(
                self.table@,
                self.from as int,
                self.proposals@.next as int,
            ) ==> self.proposals@.left(self.table@, self.from as int) == Seq::<CommandId>::empty(),
    {
        let (proposed, table, from) = (self.proposals@, self.table@, self.from as int);
        self.proposals.lemma_numbered();
        assert forall|n: int, c: CommandId| #[trigger]
            proposed.is_open_at(table, n, c) && from <= n && proposed.executed_between(
                table,
                from,
                n,
            ) implies proposed.left(table, from) == seq![c] + proposed.left(table, n + 1) by {
            proposed.lemma_left_next(table, from, n, c);
        }
        if from <= proposed.next && proposed.executed_between(table, from, proposed.next as int) {
            proposed.lemma_left_skips(table, from, proposed.next as int);
        }
    }
}

impl<'a> IteratorSpecImpl for Unexecuted<'a> {
    open spec fn obeys_prophetic_iter_laws(&self) -> bool {
        true
    }

    open(in crate::leader::release) spec fn remaining(&self) -> Seq<CommandId> {
        self.proposals@.left(self.table@, self.from as int)
    }

    open spec fn produces(&self) -> Seq<bool> {
        Seq::new(IteratorSpec::remaining(self).len(), |i: int| true)
    }

    open(in crate::leader::release) spec fn decrease(&self) -> Option<nat> {
        Some(
            if self.from <= self.proposals@.next {
                (self.proposals@.next - self.from) as nat
            } else {
                0
            },
        )
    }

    open spec fn peek(&self, index: int) -> Option<CommandId> {
        None
    }
}

/// A walk may start at `from`: every proposal below it that has not executed
/// has had its result released, and what is released is decided.
pub open spec fn starts_at(
    proposed: Proposed,
    table: Table,
    tentative: Tentative,
    from: u64,
) -> bool {
    &&& from <= proposed.next
    &&& forall|c: CommandId| #[trigger]
        tentative.released.contains(c) ==> table.has_reached(c, Phase::Commit)
    &&& forall|c: CommandId| #[trigger]
        proposed.held.contains_key(c) && proposed.held[c].seqnum < from && !proposed.has_executed(
            table,
            c,
        ) ==> tentative.released.contains(c)
}

/// The first proposal from `from` on that has not executed has not had its
/// result released.
pub open spec fn unreleased_at(
    proposed: Proposed,
    table: Table,
    tentative: Tentative,
    from: u64,
) -> bool {
    from == proposed.next || exists|c: CommandId| #[trigger]
        proposed.is_open_at(table, from as int, c) && !tentative.released.contains(c)
}

/// `result` is of a proposal, and that and every one before it is decided.
pub open spec fn follows_decided(proposed: Proposed, table: Table, result: ReleasedResult) -> bool {
    let command = result@.established@.command;
    &&& proposed.held.contains_key(command)
    &&& forall|c: CommandId| #[trigger]
        proposed.held.contains_key(c) && proposed.held[c].seqnum <= proposed.held[command].seqnum
            ==> proposed.is_decided(table, c)
}

/// What a walk of the leader's proposals releases, and marks.
pub(in crate::leader::release) proof fn lemma_released<C: Fn(&CommandId) -> bool>(
    proposed: Proposed,
    table: Table,
    before: Tentative,
    after: Tentative,
    from: u64,
    ballot: (ConfigurationEpoch, Ballot),
    walk: Unexecuted<'_>,
    committed: C,
    out: Seq<ReleasedResult>,
)
    requires
        proposed.numbered(),
        starts_at(proposed, table, before, from),
        walk.proposals@ == proposed,
        walk.table@ == table,
        walk.from == from,
        went(walk, committed, before, after, ballot, out),
        after.released == before.released.union(commands(out).to_set()),
        forall|c: CommandId| #[trigger]
            committed.ensures((&c,), true) ==> table.has_reached(c, Phase::Commit),
    ensures
        starts_at(proposed, table, after, from),
        forall|i: int| 0 <= i < out.len() ==> follows_decided(proposed, table, #[trigger] out[i]),
{
    let all = IteratorSpec::remaining(&walk);
    proposed.lemma_left(table, from as int);
    let walked = choose|walked: Seq<CommandId>|
        {
            &&& crate::speculation::proof::all_committed(committed, walked)
            &&& #[trigger] all_released(before, ballot, walked, out)
            &&& walked.len() <= all.len()
            &&& walked == all.take(walked.len() as int)
        };
    assert forall|i: int| 0 <= i < walked.len() implies table.has_reached(
        #[trigger] walked[i],
        Phase::Commit,
    ) by {
        assert(crate::speculation::proof::said_yes(committed, walked[i]));
        assert(committed.ensures((&walked[i],), true));
    }
    assert forall|i: int| 0 <= i < out.len() implies follows_decided(
        proposed,
        table,
        #[trigger] out[i],
    ) by {
        let command = out[i]@.established@.command;
        assert(walked.contains(command));
        let at = choose|at: int| 0 <= at < walked.len() && walked[at] == command;
        assert(all[at] == command);
        assert(all.contains(command));
        assert forall|c: CommandId| #[trigger]
            proposed.held.contains_key(c) && proposed.held[c].seqnum
                <= proposed.held[command].seqnum implies proposed.is_decided(table, c) by {
            if !proposed.has_executed(table, c) && proposed.held[c].seqnum >= from {
                assert(all.contains(c));
                let k = choose|k: int| 0 <= k < all.len() && all[k] == c;
                if k > at {
                    assert(proposed.held[all[at]].seqnum < proposed.held[all[k]].seqnum);
                }
                assert(walked[k] == c);
            }
        }
    }
    assert forall|c: CommandId| #[trigger] after.released.contains(c) implies table.has_reached(
        c,
        Phase::Commit,
    ) by {
        if !before.released.contains(c) {
            assert(commands(out).contains(c));
            let i = choose|i: int| 0 <= i < commands(out).len() && commands(out)[i] == c;
            assert(out[i]@.established@.command == c);
            assert(walked.contains(c));
            let k = choose|k: int| 0 <= k < walked.len() && walked[k] == c;
            assert(table.has_reached(walked[k], Phase::Commit));
        }
    }
}

/// Whatever the leader does between two walks, the next may start where the
/// last one stopped, as long as no mark is made otherwise, and none is dropped
/// but of a command that executed.
pub proof fn theorem_the_next_walk_may_start_there(
    before: Led,
    by: Move,
    after: Led,
    marked: Tentative,
    still: Tentative,
    from: u64,
)
    requires
        before.holds(),
        before.table.is_sound(),
        after.table.is_sound(),
        moves(before, by, after),
        starts_at(before.proposed, before.table, marked, from),
        forall|c: CommandId| #[trigger] still.released.contains(c) ==> marked.released.contains(c),
        forall|c: CommandId| #[trigger]
            marked.released.contains(c) ==> still.released.contains(c) || after.table.executed(c),
    ensures
        starts_at(after.proposed, after.table, still, from),
{
    lemma_move(before, by, after);
    assert forall|c: CommandId| #[trigger]
        after.proposed.held.contains_key(c) && after.proposed.held[c].seqnum < from
            && !after.proposed.has_executed(after.table, c) implies still.released.contains(c) by {
        assert(before.proposed.held.contains_key(c));
        assert(marked.released.contains(c));
    }
}

} // verus!
