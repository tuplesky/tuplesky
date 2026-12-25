//! What a submission is to a replica, and what taking one leaves of its table
//! and of the payloads and bindings beside it (task-d139; design Sections 4.3,
//! 4.5 and 4.9).
#![allow(missing_docs)]

use coord_types::{CommandId, RetryKey};
use vstd::prelude::*;

use super::*;
pub use crate::commands::NOTHING_ADMISSION;
pub use crate::commands::proof::{Step, Table, distinct, steps};
pub use crate::forgetting::proof::{btree_map_inv, btree_set_inv, machine_laws};
pub use crate::nothing::proof::Attested;
pub use crate::phase::proof::rank;
pub use crate::summary::proof::Ledger;
use crate::trusted::admitted_under;

pub mod facts;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

/// The digest of the facts that `payload` was submitted under.
pub open spec fn facts_of(payload: PayloadRecordV1) -> Digest32 {
    admitted_under(payload.admission, payload.ack_through)
}

/// The table, with the payloads and the bindings of retry keys beside it.
pub ghost struct Kept {
    pub table: Table,
    pub payloads: Map<CommandId, PayloadRecordV1>,
    pub bindings: Map<RetryKey, CommandId>,
}

/// `c` is held as nothing below COMMIT.
pub open spec fn over_nothing(table: Table, c: CommandId) -> bool {
    &&& table.records.contains_key(c)
    &&& table.records[c].payload == Some(NOTHING_ADMISSION)
    &&& rank(table.records[c].phase) < rank(Phase::Commit)
}

/// What the submission of `c` with the retry key `key`, under `facts`, is.
pub(crate) open spec fn presented(
    table: Table,
    kept: Attested,
    key: RetryKey,
    c: CommandId,
    facts: Digest32,
) -> Presented {
    if table.decided_nothing(c) {
        Presented::DecidedNothing
    } else if over_nothing(table, c) {
        Presented::OverNothing
    } else if kept.bindings.contains_key(key) {
        let bound = kept.bindings[key];
        if bound != c {
            Presented::OtherCommand { bound, durable: kept.served.contains(bound) }
        } else if !kept.payloads.contains_key(c) {
            Presented::Gone
        } else if facts_of(kept.payloads[c]) == facts {
            Presented::Again
        } else {
            Presented::OtherFacts { accepted: facts_of(kept.payloads[c]) }
        }
    } else if table.history.contains(c) {
        Presented::Gone
    } else {
        Presented::First
    }
}

/// `payload` is held as the one that `c` was taken with, and its key is bound.
pub open spec fn bound_to(kept: Kept, c: CommandId, payload: PayloadRecordV1) -> Kept {
    Kept {
        payloads: kept.payloads.insert(c, payload),
        bindings: kept.bindings.insert(payload.retry_key, c),
        ..kept
    }
}

/// What came of initializing `c`, presented first with `payload`: it is
/// initialized under the facts of that payload and holds it, or nothing of it
/// is taken. Its key is bound where it is initialized under these facts.
pub(crate) open spec fn entering(
    before: Kept,
    after: Kept,
    submitted: Submitted,
    keys: Seq<Vec<u8>>,
    entered: Entered,
) -> bool {
    let c = submitted.command;
    let payload = submitted.payload;
    let facts = facts_of(payload);
    match entered {
        Entered::Took(made) => {
            &&& steps(before.table, first_step(submitted, keys, true, Ok(made)), after.table)
            &&& after == bound_to(Kept { table: after.table, ..before }, c, payload)
        },
        Entered::Full => {
            &&& steps(
                before.table,
                first_step(submitted, keys, true, Err(InitError::Backpressure)),
                after.table,
            )
            &&& after == Kept { table: after.table, ..before }
        },
        Entered::Again => {
            &&& before.table.initialized(c)
            &&& before.table.records[c].payload == Some(facts)
            &&& after == Kept { bindings: before.bindings.insert(payload.retry_key, c), ..before }
        },
        Entered::OtherFacts { accepted } => {
            &&& before.table.initialized(c)
            &&& before.table.records[c].payload == Some(accepted)
            &&& accepted != facts
            &&& after == before
        },
    }
}

pub(crate) open spec fn first_step(
    submitted: Submitted,
    keys: Seq<Vec<u8>>,
    logged: bool,
    result: Result<Initialized, InitError>,
) -> Step {
    Step::Initialize {
        c: submitted.command,
        payload: facts_of(submitted.payload),
        keys,
        room: submitted.room,
        logged,
        result,
    }
}

/// `c` is initialized from the payload that came with its proposal, and is
/// evidence of no path, or there is no room for it and nothing is taken.
pub(crate) open spec fn relaying(
    before: Kept,
    after: Kept,
    submitted: Submitted,
    keys: Seq<Vec<u8>>,
    took: bool,
) -> bool {
    if took {
        &&& exists|between: Table, made: Initialized| #[trigger]
            relayed_through(before.table, between, after.table, submitted, keys, made)
        &&& after == bound_to(
            Kept { table: after.table, ..before },
            submitted.command,
            submitted.payload,
        )
    } else {
        &&& steps(
            before.table,
            first_step(submitted, keys, false, Err(InitError::Backpressure)),
            after.table,
        )
        &&& after == Kept { table: after.table, ..before }
    }
}

pub(crate) open spec fn relayed_through(
    before: Table,
    between: Table,
    after: Table,
    submitted: Submitted,
    keys: Seq<Vec<u8>>,
    made: Initialized,
) -> bool {
    &&& steps(before, first_step(submitted, keys, false, Ok(made)), between)
    &&& steps(between, Step::Demote { c: submitted.command, done: true }, after)
}

/// What becomes of a payload of `c` under `facts`, which are no nothing.
pub(crate) open spec fn transferred(
    table: Table,
    payloads: Map<CommandId, PayloadRecordV1>,
    bindings: Map<RetryKey, CommandId>,
    key: RetryKey,
    c: CommandId,
    facts: Digest32,
    sought: Sought,
) -> Transferred {
    if sought.releasing || sought.named is Some && sought.named != Some(facts) {
        Transferred::Unwanted
    } else if !table.initialized(c) {
        if sought.as_nothing || payloads.contains_key(c) {
            Transferred::Unwanted
        } else {
            Transferred::Submits {
                frees: sought.ordered && bindings.contains_key(key) && bindings[key] != c,
            }
        }
    } else if table.records[c].payload == Some(facts) {
        if sought.as_nothing || payloads.contains_key(c) {
            Transferred::Unwanted
        } else {
            Transferred::Binds
        }
    } else if (sought.as_nothing ==> table.records[c].payload == Some(NOTHING_ADMISSION)) && (
    sought.named == Some(facts) || sought.proposed == Some(facts)) && rank(table.records[c].phase)
        < rank(Phase::Commit) {
        Transferred::Rebinds
    } else {
        Transferred::Unwanted
    }
}

/// `payload` replaces what `c` was taken with, unless `c` is decided or isn't
/// initialized.
pub open spec fn rebinding_to(
    before: Kept,
    after: Kept,
    c: CommandId,
    payload: PayloadRecordV1,
    done: bool,
) -> bool {
    &&& steps(before.table, Step::Rebind { c, payload: facts_of(payload), done }, after.table)
    &&& after == if done {
        bound_to(Kept { table: after.table, ..before }, c, payload)
    } else {
        Kept { table: after.table, ..before }
    }
}

} // verus!
