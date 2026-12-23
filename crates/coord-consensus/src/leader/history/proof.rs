//! What a leader keeps of a command beside the table, and when it drops it
//! (task-d139; design Section 4.5, S8).
#![allow(missing_docs)]

use coord_types::{CommandId, RetryKey};
use vstd::prelude::*;

use super::*;
pub use crate::forgetting::proof::*;

verus! {

#[verifier::external_type_specification]
pub struct ExProposal(Proposal);

impl History {
    /// What the functions that drop history need of the maps.
    pub(in crate::leader) open spec fn inv(self) -> bool {
        &&& self.ledger.inv()
        &&& btree_map_inv(&self.bindings)
        &&& btree_map_inv(&self.payloads)
        &&& btree_map_inv(&self.by_barrier)
        &&& btree_set_inv(&self.served_payloads)
        &&& btree_set_inv(&self.answer_on_release)
        &&& btree_set_inv(&self.relayed)
        &&& btree_set_inv(&self.unsettled)
        &&& btree_set_inv(&self.durable)
        &&& btree_set_inv(&self.held_back)
    }

    /// `after` keeps nothing about `c`, and everything about every other
    /// command.
    pub(in crate::leader) open spec fn forgot(self, c: CommandId, after: History) -> bool {
        let proposal = self.proposals@[c];
        let proposed = self.proposals@.contains_key(c);
        &&& after@ == self@.forget(c)
        &&& after.answer_on_release@ == self.answer_on_release@.remove(c)
        &&& after.relayed@ == self.relayed@.remove(c)
        &&& after.unsettled@ == if proposed {
            self.unsettled@.remove((proposal.seqnum, c))
        } else {
            self.unsettled@
        }
        &&& after.durable@ == if proposed {
            self.durable@.remove((proposal.seqnum, c))
        } else {
            self.durable@
        }
        &&& after.held_back@ == if proposed {
            self.held_back@.remove((proposal.seqnum, c))
        } else {
            self.held_back@
        }
        &&& after.by_barrier@ == if proposed {
            unbound(self.by_barrier@, proposal.barrier, c)
        } else {
            self.by_barrier@
        }
    }

    /// `after` keeps nothing about any command the table has forgotten, and
    /// everything about every other, but for the marks of a command with no
    /// record.
    pub(in crate::leader) open spec fn swept_to(self, table: Table, after: History) -> bool {
        &&& self@.sweeps_to(table, after@)
        &&& after.answer_on_release@ == self.answer_on_release@.intersect(table.records.dom())
        &&& after.relayed@ == self.relayed@.intersect(after.answer_on_release@)
        &&& after.unsettled@ == naming(self.unsettled@, after.proposals@.dom())
        &&& after.durable@ == naming(self.durable@, after.proposals@.dom())
        &&& after.held_back@ == naming(self.held_back@, after.proposals@.dom())
        &&& after.by_barrier@ == barriers_naming(self.by_barrier@, after.proposals@.dom())
    }
}

impl View for History {
    type V = HistoryView<Proposal>;

    open(in crate::leader) spec fn view(&self) -> HistoryView<Proposal> {
        HistoryView {
            ledger: self.ledger@,
            payloads: self.payloads@,
            served: self.served_payloads@,
            votes: self.votes@,
            places: self.proposals@,
            bindings: self.bindings@,
        }
    }
}

} // verus!
