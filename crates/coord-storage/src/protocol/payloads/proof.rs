//! That a record which says that a payload is held comes back with the
//! payload (task-d140; S9 of TIP-0002).
#![allow(missing_docs)]

use coord_consensus::{CommandRecord, NOTHING_ADMISSION};
use coord_types::CommandId;
use coord_types::ids::ExecutionPosition;
use vstd::prelude::*;

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
}

pub type Record = (CommandId, CommandRecord);

pub open spec fn is_trimmed(
    position: Option<ExecutionPosition>,
    below: Option<ExecutionPosition>,
) -> bool {
    match (position, below) {
        (Some(position), Some(below)) => position@ < below@,
        _ => false,
    }
}

/// Where `command` executed, if it did.
pub open spec fn ran_at(
    executions: Map<CommandId, ExecutionPosition>,
    command: CommandId,
) -> Option<ExecutionPosition> {
    if executions.contains_key(command) {
        Some(executions[command])
    } else {
        None
    }
}

/// The records' commands that executed, with their positions.
pub open spec fn ran(records: Seq<Record>, executions: Map<CommandId, ExecutionPosition>) -> Seq<
    (CommandId, ExecutionPosition),
>
    decreases records.len(),
{
    if records.len() == 0 {
        Seq::empty()
    } else {
        let before = ran(records.drop_last(), executions);
        let command = records.last().0;
        match ran_at(executions, command) {
            Some(position) => before.push((command, position)),
            None => before,
        }
    }
}

pub open spec fn is_nothing(record: CommandRecord) -> bool {
    record.payload == Some(NOTHING_ADMISSION)
}

/// `record` says that its command's payload is held.
pub open spec fn claims(record: CommandRecord) -> bool {
    record.payload is Some && !is_nothing(record)
}

/// `held` was taken out of the row of `command`.
#[verifier::prophetic]
pub open spec fn read<P, E, R, D>(
    command: CommandId,
    position: Option<ExecutionPosition>,
    held: P,
    row: R,
    payload: D,
) -> bool where
    R: Fn(&CommandId, Option<ExecutionPosition>) -> Result<Option<Vec<u8>>, E>,
    D: Fn(&CommandId, &[u8]) -> Result<P, E>,
 {
    exists|bytes: Vec<u8>, slice: &[u8]|
        {
            &&& #[trigger] row.ensures((&command, position), Ok(Some(bytes)))
            &&& slice@ == bytes@
            &&& #[trigger] payload.ensures((&command, slice), Ok(held))
        }
}

/// `record` comes with what it says: its payload out of its row, or no row
/// if its command was decided as nothing.
#[verifier::prophetic]
pub open spec fn comes_whole<P, E, R, D>(
    record: Record,
    executions: Map<CommandId, ExecutionPosition>,
    below: Option<ExecutionPosition>,
    payloads: Seq<(CommandId, P)>,
    row: R,
    payload: D,
) -> bool where
    R: Fn(&CommandId, Option<ExecutionPosition>) -> Result<Option<Vec<u8>>, E>,
    D: Fn(&CommandId, &[u8]) -> Result<P, E>,
 {
    let position = ran_at(executions, record.0);
    is_trimmed(position, below) || {
        &&& claims(record.1) ==> exists|k: int|
            0 <= k < payloads.len() && (#[trigger] payloads[k]).0 == record.0 && read(
                record.0,
                position,
                payloads[k].1,
                row,
                payload,
            )
        &&& is_nothing(record.1) ==> row.ensures((&record.0, position), Ok(None))
    }
}

/// Each record comes with what it says, and each payload is of a record that
/// says it is held and is not below the window.
#[verifier::prophetic]
pub open spec fn backed<P, E, R, D>(
    records: Seq<Record>,
    executions: Map<CommandId, ExecutionPosition>,
    below: Option<ExecutionPosition>,
    payloads: Seq<(CommandId, P)>,
    row: R,
    payload: D,
) -> bool where
    R: Fn(&CommandId, Option<ExecutionPosition>) -> Result<Option<Vec<u8>>, E>,
    D: Fn(&CommandId, &[u8]) -> Result<P, E>,
 {
    &&& forall|i: int|
        0 <= i < records.len() ==> comes_whole(
            #[trigger] records[i],
            executions,
            below,
            payloads,
            row,
            payload,
        )
    &&& forall|k: int|
        0 <= k < payloads.len() ==> claimed(records, executions, below, (#[trigger] payloads[k]).0)
}

/// A record says that the payload of `command` is held, and it is not below
/// the window.
pub open spec fn claimed(
    records: Seq<Record>,
    executions: Map<CommandId, ExecutionPosition>,
    below: Option<ExecutionPosition>,
    command: CommandId,
) -> bool {
    !is_trimmed(ran_at(executions, command), below) && exists|i: int|
        0 <= i < records.len() && claims((#[trigger] records[i]).1) && records[i].0 == command
}

/// A record that brings no payload.
pub proof fn lemma_none<P, E, R, D>(
    records: Seq<Record>,
    record: Record,
    executions: Map<CommandId, ExecutionPosition>,
    below: Option<ExecutionPosition>,
    payloads: Seq<(CommandId, P)>,
    row: R,
    payload: D,
) where
    R: Fn(&CommandId, Option<ExecutionPosition>) -> Result<Option<Vec<u8>>, E>,
    D: Fn(&CommandId, &[u8]) -> Result<P, E>,

    requires
        backed(records, executions, below, payloads, row, payload),
        comes_whole(record, executions, below, payloads, row, payload),
    ensures
        backed(records.push(record), executions, below, payloads, row, payload),
{
    let all = records.push(record);
    assert forall|i: int| 0 <= i < all.len() implies comes_whole(
        #[trigger] all[i],
        executions,
        below,
        payloads,
        row,
        payload,
    ) by {
        if i < records.len() {
            assert(all[i] == records[i]);
            assert(comes_whole(records[i], executions, below, payloads, row, payload));
        } else {
            assert(all[i] == record);
        }
    }
    assert forall|k: int| 0 <= k < payloads.len() implies claimed(
        all,
        executions,
        below,
        (#[trigger] payloads[k]).0,
    ) by {
        let i = choose|i: int|
            0 <= i < records.len() && claims((#[trigger] records[i]).1) && records[i].0
                == payloads[k].0;
        assert(all[i] == records[i]);
    }
}

/// A record that brings `held`.
pub proof fn lemma_one<P, E, R, D>(
    records: Seq<Record>,
    record: Record,
    executions: Map<CommandId, ExecutionPosition>,
    below: Option<ExecutionPosition>,
    payloads: Seq<(CommandId, P)>,
    held: P,
    row: R,
    payload: D,
) where
    R: Fn(&CommandId, Option<ExecutionPosition>) -> Result<Option<Vec<u8>>, E>,
    D: Fn(&CommandId, &[u8]) -> Result<P, E>,

    requires
        backed(records, executions, below, payloads, row, payload),
        claims(record.1),
        !is_trimmed(ran_at(executions, record.0), below),
        read(record.0, ran_at(executions, record.0), held, row, payload),
    ensures
        backed(
            records.push(record),
            executions,
            below,
            payloads.push((record.0, held)),
            row,
            payload,
        ),
{
    let all = records.push(record);
    let more = payloads.push((record.0, held));
    assert forall|i: int| 0 <= i < all.len() implies comes_whole(
        #[trigger] all[i],
        executions,
        below,
        more,
        row,
        payload,
    ) by {
        let position = ran_at(executions, all[i].0);
        if i < records.len() {
            assert(all[i] == records[i]);
            assert(comes_whole(records[i], executions, below, payloads, row, payload));
            if claims(all[i].1) && !is_trimmed(position, below) {
                let k = choose|k: int|
                    0 <= k < payloads.len() && (#[trigger] payloads[k]).0 == records[i].0 && read(
                        records[i].0,
                        position,
                        payloads[k].1,
                        row,
                        payload,
                    );
                assert(more[k] == payloads[k]);
            }
        } else {
            assert(more[payloads.len() as int] == (record.0, held));
        }
    }
    assert forall|k: int| 0 <= k < more.len() implies claimed(
        all,
        executions,
        below,
        (#[trigger] more[k]).0,
    ) by {
        if k < payloads.len() {
            assert(more[k] == payloads[k]);
            let i = choose|i: int|
                0 <= i < records.len() && claims((#[trigger] records[i]).1) && records[i].0
                    == payloads[k].0;
            assert(all[i] == records[i]);
        } else {
            assert(all[records.len() as int] == record);
        }
    }
}

} // verus!
