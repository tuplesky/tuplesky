//! The release of speculative results: a walk of the proposals that are not
//! executed, from where the walks before it stopped (design Sections 4.3
//! and 17.4; task-29).
use alloc::vec::Vec;

use coord_core::capability::{EstablishError, ReleasedResult};
use coord_types::CommandId;
use coord_types::ids::{Ballot, ConfigurationEpoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::proposals::Proposals;
use super::takeover::undecided_here;
use crate::commands::CommandTable;
use crate::speculation::{Speculation, release_prefix};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {machine_laws, crate::commands::proof::lemma_agrees};

} // verus!
/// The commands not executed whose proposals are numbered `from` or later,
/// in the leader's order.
#[cfg_attr(verus_keep_ghost, verus_verify)]
struct Unexecuted<'a> {
    proposals: &'a Proposals,
    table: &'a CommandTable,
    from: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Iterator for Unexecuted<'_> {
    type Item = CommandId;

    fn next(&mut self) -> Option<CommandId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(&*self);
            self.lemma_next();
        }
        let (seqnum, command) = self.proposals.next_unexecuted(self.from, self.table)?;
        self.from = seqnum + 1;
        Some(command)
    }
}

/// Release the tentative results whose command and whole prefix are
/// committed ([`release_prefix`]), and move `from`, where the walk starts,
/// past every proposal whose result has left (task-d111's cut (e)). A walk
/// that fails releases none, so the next one starts where it did.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        proposals.inv(),
        table.inv(),
        old(speculation).inv(),
        forall|c: &CommandId| #[trigger] fast.requires((c,)),
        starts_at(proposals@, table@, old(speculation)@, *old(from)),
    ensures
        final(speculation).inv(),
        starts_at(proposals@, table@, final(speculation)@, *final(from)),
        r is Err ==> *final(from) == *old(from)
            && final(speculation)@ == old(speculation)@,
        r is Ok ==> {
            &&& forall|i: int| 0 <= i < r->Ok_0@.len()
                ==> follows_decided(proposals@, table@, #[trigger] r->Ok_0@[i])
            &&& unreleased_at(proposals@, table@, final(speculation)@, *final(from))
        },
))]
pub(super) fn release_ready<F: Fn(&CommandId) -> bool>(
    proposals: &Proposals,
    table: &CommandTable,
    speculation: &mut Speculation,
    from: &mut u64,
    ballot: (ConfigurationEpoch, Ballot),
    fast: F,
) -> Result<Vec<ReleasedResult>, EstablishError> {
    let committed = specified!((r: bool => ensures r == table@.has_reached(*c, Phase::Commit))
        |c: &CommandId| -> bool { !undecided_here(table, c) });
    let walk = Unexecuted {
        proposals,
        table,
        from: *from,
    };
    let released = release_prefix(speculation, ballot, walk, committed, fast)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        proposals.lemma_numbered();
        lemma_released(
            proposals@, table@, old(speculation)@, speculation@, *old(from), ballot,
            walk, committed, released@,
        );
    }
    let mut at = *from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant_except_break
            starts_at(proposals@, table@, speculation@, at),
            proposals.inv(),
            table.inv(),
            speculation.inv(),
        ensures
            speculation.inv(),
            starts_at(proposals@, table@, speculation@, at),
            unreleased_at(proposals@, table@, speculation@, at),
        decreases proposals@.next - at,
    ))]
    loop {
        match proposals.next_unexecuted(at, table) {
            Some((seqnum, c)) => {
                if !speculation.released(&c) {
                    at = seqnum;
                    break;
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    proposals.lemma_numbered();
                }
                at = seqnum + 1;
            }
            None => {
                at = proposals.next();
                break;
            }
        }
    }
    *from = at;
    Ok(released)
}
