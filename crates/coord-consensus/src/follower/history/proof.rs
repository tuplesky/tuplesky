//! What a follower keeps of a command beside the table, and when it drops it
//! (task-d139; design Section 4.5, S8).
#![allow(missing_docs)]

use coord_types::{CommandId, RetryKey};
use vstd::prelude::*;

use super::*;
pub use crate::commands::NOTHING_ADMISSION;
pub use crate::forgetting::proof::*;
pub use crate::phase::proof::rank;

verus! {

#[verifier::external_type_specification]
pub struct ExHeldProposal(HeldProposal);

/// The table holds `c` as nothing, or retired it as one.
pub open spec fn was_nothing(table: Table, c: CommandId) -> bool {
    if table.records.contains_key(c) {
        table.records[c].payload == Some(NOTHING_ADMISSION)
    } else {
        table.decided_nothing(c)
    }
}

/// An entry of the commit frontier's index names a durable adoption, under its
/// sequence number.
pub open spec fn adoption_named(
    adopted: Map<CommandId, (u64, bool)>,
    named: (u64, CommandId),
) -> bool {
    adopted.contains_key(named.1) && adopted[named.1] == (named.0, true)
}

pub open spec fn adoptions_named(
    adopted: Map<CommandId, (u64, bool)>,
    index: Set<(u64, CommandId)>,
) -> Set<(u64, CommandId)> {
    index.filter(|named: (u64, CommandId)| adoption_named(adopted, named))
}

/// `c` is held below COMMIT under other facts than the last Sync named.
pub open spec fn facts_awaited(
    table: Table,
    named_facts: Map<CommandId, Digest32>,
    c: CommandId,
) -> bool {
    &&& named_facts.contains_key(c)
    &&& named_facts[c] != NOTHING_ADMISSION
    &&& table.records.contains_key(c)
    &&& rank(table.records[c].phase) < rank(Phase::Commit)
    &&& match table.records[c].payload {
        Some(payload) => payload != named_facts[c],
        None => false,
    }
}

impl Waiting<'_> {
    pub(in crate::follower) open spec fn inv(self) -> bool {
        &&& self.table.inv()
        &&& btree_map_inv(self.held)
        &&& btree_map_inv(self.kept)
        &&& btree_map_inv(self.sync_pending)
        &&& btree_map_inv(self.named_facts)
    }

    pub(in crate::follower) open spec fn sync_waits_facts(self, c: CommandId) -> bool {
        self.sync_pending@.contains_key(c) && facts_awaited(self.table@, self.named_facts@, c)
    }
}

impl History {
    /// What the functions that drop history need of the maps.
    pub(in crate::follower) open spec fn inv(self) -> bool {
        &&& self.ledger.inv()
        &&& btree_map_inv(&self.bindings)
        &&& btree_map_inv(&self.payloads)
        &&& btree_set_inv(&self.served_payloads)
        &&& btree_set_inv(&self.answer_on_release)
        &&& btree_set_inv(&self.adopted_lacking)
        &&& btree_set_inv(&self.held_lacking)
        &&& btree_set_inv(&self.sync_lacking)
        &&& btree_set_inv(&self.sync_refacts)
        &&& btree_set_inv(&self.held_check)
        &&& btree_set_inv(&self.frontier_ready)
        &&& sets_inv(&self.held_waiters)
    }

    // ---- What lacks a payload ----
    pub(in crate::follower) open spec fn adopted_lacks(self, table: Table, c: CommandId) -> bool {
        &&& self.adopted@.contains_key(c)
        &&& !self.payloads@.contains_key(c)
        &&& !was_nothing(table, c)
    }

    pub(in crate::follower) open spec fn held_lacks(self, waiting: Waiting, c: CommandId) -> bool {
        &&& waiting.held@.contains_key(c)
        &&& !waiting.kept@.contains_key(c)
        &&& !self.payloads@.contains_key(c)
        &&& waiting.held@[c].proposal.admission != NOTHING_ADMISSION
    }

    pub(in crate::follower) open spec fn sync_lacks(self, waiting: Waiting, c: CommandId) -> bool {
        &&& waiting.sync_pending@.contains_key(c)
        &&& !self.payloads@.contains_key(c)
        &&& waiting.sync_pending@[c].admission != Some(NOTHING_ADMISSION)
    }

    /// The indexes of what lacks a payload are read again for `c`, and the held
    /// proposals that waited on it are to be looked at again.
    pub(in crate::follower) open spec fn looks_again(
        self,
        c: CommandId,
        had_payload: bool,
        waiting: Waiting,
        after: History,
    ) -> bool {
        &&& after == History {
            held_lacking: after.held_lacking,
            sync_lacking: after.sync_lacking,
            sync_refacts: after.sync_refacts,
            held_waiters: after.held_waiters,
            held_check: after.held_check,
            ..self
        }
        &&& after.held_lacking@ == if had_payload && waiting.held@.contains_key(c)
            && !waiting.kept@.contains_key(c) {
            self.held_lacking@.insert(c)
        } else {
            self.held_lacking@
        }
        &&& after.sync_lacking@ == noted(self.sync_lacking@, c, after.sync_lacks(waiting, c))
        &&& after.sync_refacts@ == noted(self.sync_refacts@, c, waiting.sync_waits_facts(c))
        &&& after.held_waiters@ == self.held_waiters@.remove(c)
        &&& after.held_check@ == if self.held_waiters@.contains_key(c) {
            self.held_check@.union(self.held_waiters@[c]@.intersect(waiting.held@.dom()))
        } else {
            self.held_check@
        }
    }

    /// `after` keeps nothing about `c`, and everything about every other
    /// command. The indexes of what lacks a payload are read again for `c`, and
    /// the held proposals that waited on it are looked at again.
    pub(in crate::follower) open spec fn forgot(
        self,
        c: CommandId,
        waiting: Waiting,
        after: History,
    ) -> bool {
        &&& after@ == self@.forget(c)
        &&& after.answer_on_release@ == self.answer_on_release@.remove(c)
        &&& after.frontier_ready@ == if self.adopted@.contains_key(c) {
            self.frontier_ready@.remove((self.adopted@[c].0, c))
        } else {
            self.frontier_ready@
        }
        &&& after.adopted_lacking@ == if self.adopted@.contains_key(c) {
            self.adopted_lacking@.remove(c)
        } else {
            self.adopted_lacking@
        }
        &&& after.held_lacking@ == if self.payloads@.contains_key(c) && waiting.held@.contains_key(
            c,
        ) && !waiting.kept@.contains_key(c) {
            self.held_lacking@.insert(c)
        } else {
            self.held_lacking@
        }
        &&& after.sync_lacking@ == noted(self.sync_lacking@, c, after.sync_lacks(waiting, c))
        &&& after.sync_refacts@ == noted(self.sync_refacts@, c, waiting.sync_waits_facts(c))
        &&& after.held_waiters@ == self.held_waiters@.remove(c)
        &&& after.held_check@ == if self.held_waiters@.contains_key(c) {
            self.held_check@.union(self.held_waiters@[c]@.intersect(waiting.held@.dom()))
        } else {
            self.held_check@
        }
    }

    /// `after` keeps nothing about any command the table has forgotten, and
    /// everything about every other, but for the marks of a command with no
    /// record. The indexes of what lacks a payload say what they are for.
    pub(in crate::follower) open spec fn swept_to(self, waiting: Waiting, after: History) -> bool {
        let table = waiting.table@;
        &&& self@.sweeps_to(table, after@)
        &&& after.answer_on_release@ == self.answer_on_release@.intersect(table.records.dom())
        &&& after.frontier_ready@ == adoptions_named(after.adopted@, self.frontier_ready@)
        &&& forall|c: CommandId| #[trigger]
            after.adopted_lacking@.contains(c) <==> after.adopted_lacks(table, c)
        &&& forall|c: CommandId| #[trigger]
            after.held_lacking@.contains(c) <==> after.held_lacks(waiting, c)
        &&& forall|c: CommandId| #[trigger]
            after.sync_lacking@.contains(c) <==> after.sync_lacks(waiting, c)
        &&& forall|c: CommandId| #[trigger]
            after.sync_refacts@.contains(c) <==> waiting.sync_waits_facts(c)
        &&& waiters(after.held_waiters@) == still_waiting(
            waiters(self.held_waiters@),
            waiting.held@.dom(),
        )
        &&& after.held_check == self.held_check
    }
}

impl View for History {
    type V = HistoryView<(u64, bool)>;

    open(in crate::follower) spec fn view(&self) -> HistoryView<(u64, bool)> {
        HistoryView {
            ledger: self.ledger@,
            payloads: self.payloads@,
            served: self.served_payloads@,
            votes: self.votes@,
            places: self.adopted@,
            bindings: self.bindings@,
        }
    }
}

} // verus!
