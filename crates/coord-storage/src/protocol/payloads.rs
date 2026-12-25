//! The payloads that a restart hands over with its records (design Section
//! 5.2).
use std::collections::BTreeMap;

use coord_consensus::CommandRecord;
use coord_types::CommandId;
use coord_types::ids::ExecutionPosition;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// What goes with the records a restart hands over.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Handed<P> {
    /// The payload of each record that says it has one, but for those below
    /// the window, in the records' order.
    pub payloads: Vec<(CommandId, P)>,
    /// The commands executed, with their positions, in the records' order.
    pub executed: Vec<(CommandId, ExecutionPosition)>,
}

/// Why records can't be handed over.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Broken {
    /// A command decided as nothing (task-d121), which has no payload by
    /// decision, has a payload row: two values of one command.
    NothingWithRow,
    /// A record says that its command's payload is held, and no row holds it.
    NoRow,
}

/// Read what goes with `records`. `executions` has where each executed one
/// executed. `row` reads a command's payload row, by its position once it is
/// executed. `payload` takes the payload out of the row, if it is that
/// command's. One that executed below `below` is a key's tail below the
/// window (task-d116): it comes without its payload, which the follower
/// would forget anyway.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        vstd::std_specs::btree::btree_map_inv(executions),
        forall|c: &CommandId, p: Option<ExecutionPosition>| #[trigger] row.requires((c, p)),
        forall|c: &CommandId, b: &[u8]| #[trigger] payload.requires((c, b)),
        forall|b: Broken| #[trigger] broken.requires((b,)),
    ensures
        r matches Ok(handed) ==> {
            &&& handed.executed@ == ran(records@, executions@)
            &&& backed(records@, executions@, below, handed.payloads@, row, payload)
        },
))]
pub fn hand_over<P, E, R, D, B>(
    records: &[(CommandId, CommandRecord)],
    executions: &BTreeMap<CommandId, ExecutionPosition>,
    below: Option<ExecutionPosition>,
    row: R,
    payload: D,
    broken: B,
) -> Result<Handed<P>, E>
where
    R: Fn(&CommandId, Option<ExecutionPosition>) -> Result<Option<Vec<u8>>, E>,
    D: Fn(&CommandId, &[u8]) -> Result<P, E>,
    B: Fn(Broken) -> E,
{
    let mut payloads = Vec::new();
    let mut executed = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            vstd::std_specs::btree::btree_map_inv(executions),
            forall|c: &CommandId, p: Option<ExecutionPosition>| #[trigger] row.requires((c, p)),
            forall|c: &CommandId, b: &[u8]| #[trigger] payload.requires((c, b)),
            forall|b: Broken| #[trigger] broken.requires((b,)),
            i <= records@.len(),
            executed@ == ran(records@.take(i as int), executions@),
            backed(records@.take(i as int), executions@, below, payloads@, row, payload),
        decreases records@.len() - i,
    ))]
    while i < records.len() {
        let (command, record) = &records[i];
        let position = executions.get(command).copied();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = records@.take(i as int);
            let ghost was = payloads@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(records@.take(i + 1).drop_last() =~= before);
        }
        if let Some(position) = position {
            executed.push((*command, position));
        }
        i += 1;
        if trimmed(position, below) {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_none(before, records@[i - 1], executions@, below, was, row, payload);
                assert(records@.take(i as int) =~= before.push(records@[i - 1]));
            }
            continue;
        }
        if record.is_nothing() {
            if row(command, position)?.is_some() {
                return Err(broken(Broken::NothingWithRow));
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_none(before, records@[i - 1], executions@, below, was, row, payload);
            }
        } else if record.payload.is_some() {
            let Some(bytes) = row(command, position)? else {
                return Err(broken(Broken::NoRow));
            };
            let held = payload(command, bytes.as_slice())?;
            payloads.push((*command, held));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(read(*command, position, held, row, payload));
                lemma_one(before, records@[i - 1], executions@, below, was, held, row, payload);
            }
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_none(before, records@[i - 1], executions@, below, was, row, payload);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(records@.take(i as int) =~= before.push(records@[i - 1]));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(records@.take(i as int) =~= records@);
    }
    Ok(Handed { payloads, executed })
}

/// Whether a command that executed at `position` is below the window.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == is_trimmed(position, below)))]
fn trimmed(position: Option<ExecutionPosition>, below: Option<ExecutionPosition>) -> bool {
    match (position, below) {
        (Some(position), Some(below)) => position.get() < below.get(),
        _ => false,
    }
}
