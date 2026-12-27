//! What holding a command as nothing leaves of it (task-d139; design Section
//! 4.9).
#![allow(missing_docs)]

use coord_types::{CommandId, RetryKey};
use vstd::prelude::*;

use super::*;
pub use crate::commands::proof::{Step, Table, steps};
use crate::commands::{Initialized, RelayRoom};
pub use crate::forgetting::proof::{btree_map_inv, btree_set_inv, machine_laws, unbound};
pub use crate::phase::proof::rank;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

/// `c` is not decided here, and is held under facts.
pub open spec fn replaces_facts(table: Table, c: CommandId) -> bool {
    table.initialized(c) && !table.has_reached(c, Phase::Commit) && table.records[c].payload
        != Some(NOTHING_ADMISSION)
}

/// `keys` are `key` and no other.
pub open spec fn is_alone(keys: Seq<Vec<u8>>, key: Seq<u8>) -> bool {
    keys.len() == 1 && keys[0]@ == key
}

/// `c` is held as nothing, unless it is decided here, and nothing else
/// changes. A record that this makes names `key`.
pub open spec fn takes_nothing(before: Table, after: Table, c: CommandId, key: Seq<u8>) -> bool {
    if before.phase_of(c) is None {
        exists|keys: Seq<Vec<u8>>, made: Initialized|
            is_alone(keys, key) && #[trigger] steps(before, made_nothing(c, keys, made), after)
    } else if replaces_facts(before, c) {
        steps(before, Step::Rebind { c, payload: NOTHING_ADMISSION, done: true }, after)
    } else {
        after == before
    }
}

pub open spec fn made_nothing(c: CommandId, keys: Seq<Vec<u8>>, made: Initialized) -> Step {
    Step::Initialize {
        c,
        payload: NOTHING_ADMISSION,
        keys,
        room: RelayRoom::Unbounded,
        logged: true,
        result: Ok(made),
    }
}

/// What a replica keeps about the facts of its commands.
pub ghost struct Attested {
    pub payloads: Map<CommandId, PayloadRecordV1>,
    pub bindings: Map<RetryKey, CommandId>,
    pub served: Set<CommandId>,
}

impl Attested {
    /// Nothing is left about the facts of `c`, if they are `replaced`.
    pub open spec fn without(self, c: CommandId, replaced: bool) -> Attested {
        if replaced {
            Attested {
                payloads: self.payloads.remove(c),
                bindings: if self.payloads.contains_key(c) {
                    unbound(self.bindings, self.payloads[c].retry_key, c)
                } else {
                    self.bindings
                },
                served: self.served.remove(c),
            }
        } else {
            self
        }
    }
}

} // verus!
