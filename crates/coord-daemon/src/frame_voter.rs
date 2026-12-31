//! Which voter a store's rows are of, where it has a frame log (TIP-0003, Section
//! 7).
//!
//! A voter that steps into a frame ballot writes its log's row and its promise row in
//! one batch, and one that leaves it for a ballot by command writes the promise row
//! first and deletes the log after. So the promise row says which it is: at the log
//! row's label it is in that frame ballot, and otherwise it is by command and what is
//! left of the log goes.

use coord_consensus::frames::machine::NotAVoter;
use coord_consensus::frames::replica::{NotRestored, Replica, ReplicaConfig};
use coord_consensus::frames::rows::{entries_key, log_key, staged_key};
use coord_consensus::frames::wire::LogEntry;
use coord_storage::protocol::{FrameLogRows, RecoveredProtocol};
use coord_types::CommandId;
use coord_types::ids::{Ballot, ExecutionPosition};

/// The voter that a store with a frame log is of.
#[derive(Debug)]
pub enum Restored {
    /// It is in the log's ballot.
    ByFrame(Box<Replica>),
    /// It is by command. These rows are of a log that it left, and their deletion
    /// has to be in its journal before it writes another log.
    ByCommand(Vec<Vec<u8>>),
}

/// The voter that `rows` and `recovered`, both of one store, are of. It promised
/// `promised`, and its store executed through `executed`.
///
/// # Errors
///
/// The rows are no log, or not this voter's, or the store executed what the log denies
/// though the voter promised nothing after it.
pub fn restore(
    config: ReplicaConfig,
    (promised, executed): (Ballot, ExecutionPosition),
    rows: FrameLogRows,
    recovered: &RecoveredProtocol,
) -> Result<Restored, NotRestored> {
    let synced = recovered.promise.as_ref().map(|p| p.synced);
    if synced != Some(rows.log.label) {
        let epoch = rows.log.label.epoch;
        let entries = rows.entries.iter();
        let entries = entries.map(|(after, _)| entries_key(epoch, *after));
        let staged = rows.staged.iter();
        let staged = staged.map(|(ballot, after, _)| staged_key(ballot, *after));
        // As when it left: the log row goes last.
        let keys = entries.chain(staged).chain([log_key(epoch)]);
        return Ok(Restored::ByCommand(keys.collect()));
    }
    let agreed = agreed(&rows, recovered, executed);
    if agreed < executed && promised == rows.log.label {
        // It was on its way to no other log, so the store is damaged.
        return Err(NotRestored::Voter(NotAVoter::State));
    }
    let at = (promised, agreed);
    let mut replica = Replica::restore(config, at, &rows.log, rows.entries, rows.staged)?;
    replica.remember(recovered.executed_commands());
    replica.drop_unexecuted(recovered.unexecuted());
    Ok(Restored::ByFrame(Box::new(replica)))
}

/// The position through which what the store executed and the log agree. That is all
/// it executed, but for a voter that stopped on its way to another log: it had
/// executed what its own log lacks.
fn agreed(
    rows: &FrameLogRows,
    recovered: &RecoveredProtocol,
    executed: ExecutionPosition,
) -> ExecutionPosition {
    // What the log has before its rows was executed, and moved to the store's history.
    let start = rows.log.from.position;
    let staged = rows.log.staged.map(|place| place.position);
    let mut log = std::collections::BTreeMap::new();
    let mut lay = |after: ExecutionPosition, entries: &[LogEntry]| {
        for (at, entry) in (after.get() + 1..).zip(entries) {
            let entry = entry.entry();
            log.insert(at, (entry.command, entry.admission));
        }
    };
    let of_log = |after: &ExecutionPosition| staged.is_none_or(|staged| *after < staged);
    // A crash can leave rows of the log before, which start before this one's start.
    let of_rows = |after: &ExecutionPosition| *after >= start && of_log(after);
    for (after, row) in rows.entries.iter().filter(|(after, _)| of_rows(after)) {
        lay(*after, &row.entries);
    }
    for (_, after, row) in rows
        .staged
        .iter()
        .filter(|(b, after, _)| *b == rows.log.label && !of_log(after))
    {
        lay(*after, &row.entries);
    }
    // Decided nothing and decided with its payload are two entries. Not every
    // executed command's admission is still known.
    let admissions: std::collections::BTreeMap<_, _> =
        recovered.executed_commands().into_iter().collect();
    let agrees = |command: &CommandId, at: &ExecutionPosition| {
        let admission = admissions.get(command).copied().flatten();
        log.get(&at.get())
            .is_some_and(|(c, a)| c == command && admission.is_none_or(|admission| admission == *a))
    };
    let past = recovered.identities.iter();
    let past = past.filter(|(_, at)| *at > start && *at <= executed);
    let differs = past
        .filter(|(command, at)| !agrees(command, at))
        .map(|(_, at)| at.get())
        .min();
    differs
        .and_then(|at| ExecutionPosition::new(at - 1).ok())
        .unwrap_or(executed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coord_consensus::frames::rows::{EntriesRowV1, LogRowV1};
    use coord_consensus::frames::wire::Place;
    use coord_types::Digest32;
    use coord_types::ids::{ConfigurationEpoch, ReplicaId};

    fn at(n: u64) -> ExecutionPosition {
        ExecutionPosition::new(n).unwrap()
    }

    fn command(n: u8) -> CommandId {
        CommandId(Digest32([n; 32]))
    }

    /// The step into a log that starts at 12 deletes the rows of the log before in a
    /// batch of its own, and a crash came between. Such a row reaches past the end of
    /// this log, with what the store then executed. That is not of this log.
    #[test]
    fn a_row_of_the_log_before_is_not_of_this_one() {
        let ballot = Ballot {
            epoch: ConfigurationEpoch::new(1).unwrap(),
            number: 3,
            leader: ReplicaId([1; 16]),
        };
        let place = |n| Place {
            position: at(n),
            digest: Digest32([0; 32]),
        };
        let row = |commands: std::ops::RangeInclusive<u8>| EntriesRowV1 {
            before: Digest32([0; 32]),
            accepted: Some(ballot),
            entries: commands.map(|n| LogEntry::Nothing(command(n))).collect(),
        };
        let rows = FrameLogRows {
            log: LogRowV1 {
                label: ballot,
                start: place(12),
                from: place(12),
                accepted: place(14),
                staged: None,
            },
            // The log before had 11 to 16, and this one has 13 and 14.
            entries: vec![(at(10), row(11..=16)), (at(12), row(13..=14))],
            staged: Vec::new(),
        };
        let recovered = RecoveredProtocol {
            identities: (1..=16).map(|n| (command(n), at(n.into()))).collect(),
            frontier: at(16),
            ..Default::default()
        };
        assert_eq!(agreed(&rows, &recovered, at(16)), at(14));
    }
}
