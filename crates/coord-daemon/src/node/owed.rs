//! What the execution groups led to and the node still owes, held until
//! each group is in the journal or in the projection (task-d52, task-d63).
use std::collections::VecDeque;

use coord_types::ids::ExecutionPosition;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

/// What each group handed to a pipelined store led to, oldest first, under
/// the position of its last command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Owed<E> {
    /// The results: held until the group is in the journal (task-d63),
    /// since the voter counts its executions durable then (task-d90,
    /// point 2). Where the domain activated the release rule, the results
    /// went out as each command executed instead, and only what the leader
    /// records of them is here (task-d90).
    results: VecDeque<(ExecutionPosition, Vec<E>)>,
    /// Everything else but the batches, which are never held (#469): held
    /// until the projection has committed through the position (task-d52).
    rest: VecDeque<(ExecutionPosition, Vec<E>)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Owed<E> {
    /// Nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == Ledger::<E>::empty()))]
    pub fn new() -> Self {
        let r = Owed {
            results: VecDeque::new(),
            rest: VecDeque::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@.results =~= Seq::empty());
            assert(r@.rest =~= Seq::empty());
        }
        r
    }

    /// The groups that the projection isn't known to have committed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.rest.len()))]
    pub fn groups(&self) -> usize {
        self.rest.len()
    }

    /// A group whose last command is at `position` was handed off.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self)@ == old(self)@.hands_off(position@, results@, rest@),
    ))]
    pub fn hand_off(&mut self, position: ExecutionPosition, results: Vec<E>, rest: Vec<E>) {
        self.results.push_back((position, results));
        self.rest.push_back((position, rest));
        #[cfg(verus_keep_ghost)]
        proof! {
            let after = old(self)@.hands_off(position@, results@, rest@);
            assert(self@.results =~= after.results);
            assert(self@.rest =~= after.rest);
        }
    }

    /// A group that submitted nothing closed: what it led to comes after
    /// what the last group here led to. Its results wait with that group's,
    /// or, if that group's have gone, are given back to go now.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self)@.rest.len() > 0,
        ensures
            final(self)@ == old(self)@.follows(results@, rest@),
            r@ == if old(self)@.last_waits() { Seq::<E>::empty() } else { results@ },
    ))]
    pub fn follow(&mut self, results: Vec<E>, rest: Vec<E>) -> Vec<E> {
        let Some((position, mut last_rest)) = self.rest.pop_back() else {
            return results;
        };
        let mut more = rest;
        last_rest.append(&mut more);
        self.rest.push_back((position, last_rest));
        let now = match self.results.pop_back() {
            Some((at, mut last)) if at.get() == position.get() => {
                let mut more = results;
                last.append(&mut more);
                self.results.push_back((at, last));
                Vec::new()
            }
            Some(other) => {
                self.results.push_back(other);
                results
            }
            None => results,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            let after = old(self)@.follows(results@, rest@);
            assert(self@.results =~= after.results);
            assert(self@.rest =~= after.rest);
        }
        now
    }

    /// The groups through `through` are in the journal: their results, in
    /// order.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            final(self)@ == (Ledger { results: left(old(self)@.results, through@), ..old(self)@ }),
            r@ == effects(gone(old(self)@.results, through@)),
    ))]
    pub fn journaled(&mut self, through: ExecutionPosition) -> Vec<E> {
        let mut out = Vec::new();
        take(&mut self.results, through, &mut out);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(out@ =~= effects(gone(old(self)@.results, through@)));
        }
        out
    }

    /// The projection has committed the groups through `through`: what they
    /// led to, their results first where they are still held, since a
    /// committed group is in the journal.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            final(self)@ == (Ledger {
                results: left(old(self)@.results, through@),
                rest: left(old(self)@.rest, through@),
            }),
            r@ == effects(gone(old(self)@.results, through@)) + effects(
                gone(old(self)@.rest, through@),
            ),
    ))]
    pub fn committed(&mut self, through: ExecutionPosition) -> Vec<E> {
        let mut out = self.journaled(through);
        take(&mut self.rest, through, &mut out);
        out
    }
}

/// Move what the groups through `through` led to from `entries` to `out`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        entries_of(final(entries)@) == left(entries_of(old(entries)@), through@),
        final(out)@ == old(out)@ + effects(gone(entries_of(old(entries)@), through@)),
))]
#[expect(
    clippy::len_zero,
    reason = "Verus has no contract for `VecDeque::is_empty`"
)]
fn take<E>(
    entries: &mut VecDeque<(ExecutionPosition, Vec<E>)>,
    through: ExecutionPosition,
    out: &mut Vec<E>,
) {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left(entries_of(entries@), through@) == left(entries_of(old(entries)@), through@),
            out@ + effects(gone(entries_of(entries@), through@)) == old(out)@ + effects(
                gone(entries_of(old(entries)@), through@),
            ),
        ensures
            entries@.len() == 0 || entries_of(entries@)[0].0 > through@,
        decreases entries@.len(),
    ))]
    while entries.len() > 0 && entries[0].0.get() <= through.get() {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = entries_of(entries@);
            let ghost was = out@;
        }
        if let Some((_, mut led_to)) = entries.pop_front() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before[0].1 == led_to@);
                assert(before.skip(1) =~= entries_of(entries@));
                let more = gone(entries_of(entries@), through@);
                lemma_effects(before[0].0, led_to@, more);
                assert((was + led_to@) + effects(more) =~= was + (led_to@ + effects(more)));
            }
            out.append(&mut led_to);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ + effects(gone(entries_of(entries@), through@)) =~= out@);
    }
}
