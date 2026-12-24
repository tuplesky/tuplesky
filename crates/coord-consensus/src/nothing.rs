//! Holding a command as nothing (task-d121), which a leader and a follower do
//! the same way.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::{CommandTable, NOTHING_ADMISSION, copied};
use crate::forgetting::unbind;
use crate::phase::Phase;
use crate::rows::PayloadRecordV1;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

} // verus!
/// `key` and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures is_alone(r@, key@)))]
fn alone(key: &[u8]) -> Vec<Vec<u8>> {
    alloc::vec![copied(key)]
}

/// Hold `command` as nothing, for a selection or a proposal that carries it
/// so: a record this replica doesn't hold yet is made, naming `key`, and
/// one below COMMIT under facts is replaced, its payload dropped as a
/// release drops it. The payload row on disk goes with every batch that
/// writes the nothing's row ([`crate::rows::nothing_purge`]).
///
/// A record at COMMIT or executed is left as it is: under facts, the nothing
/// is a second decision, which the caller's admission check stops on. A new
/// record is let into a full table: it is recovery work, bounded by the Sync
/// or the proposal that carries it, as a selected entry's payload is.
///
/// Returns whether a record under facts was replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        old(table)@.has_room(),
        btree_map_inv(old(payloads)),
        btree_map_inv(old(bindings)),
        btree_set_inv(old(served_payloads)),
    ensures
        final(table).inv(),
        btree_map_inv(final(payloads)),
        btree_map_inv(final(bindings)),
        btree_set_inv(final(served_payloads)),
        r == replaces_facts(old(table)@, command),
        takes_nothing(old(table)@, final(table)@, command, key@),
        (Attested {
            payloads: final(payloads)@,
            bindings: final(bindings)@,
            served: final(served_payloads)@,
        }) == (Attested {
            payloads: old(payloads)@,
            bindings: old(bindings)@,
            served: old(served_payloads)@,
        }).without(command, r),
))]
pub(crate) fn take_nothing(
    table: &mut CommandTable,
    payloads: &mut BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &mut BTreeMap<RetryKey, CommandId>,
    served_payloads: &mut BTreeSet<CommandId>,
    command: CommandId,
    key: &[u8],
) -> bool {
    match table.phase_of(&command) {
        None => {
            let keys = alone(key);
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost named = keys@;
            }
            let _made = table.initialize_beyond_capacity(command, NOTHING_ADMISSION, keys);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(_made is Ok);
                assert(steps(old(table)@, made_nothing(command, named, _made->Ok_0), table@));
            }
            return false;
        }
        Some(phase) => {
            if phase >= Phase::Commit {
                return false;
            }
        }
    }
    let nothing = match table.record(&command) {
        Some(record) => record.is_nothing(),
        None => true,
    };
    if nothing {
        return false;
    }
    let _done = table.rebind(&command, NOTHING_ADMISSION);
    if let Some(payload) = payloads.remove(&command) {
        unbind(bindings, payload.retry_key, command);
    }
    served_payloads.remove(&command);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(payloads@ =~= old(payloads)@.remove(command));
    }
    true
}
