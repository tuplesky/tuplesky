//! A voter's frame log on disk (TIP-0003 phase F2, `docs/tip-0003-perf2.md`):
//! three kinds of row in `protocol_v1`, and reading them back. A build reads
//! them and writes none: phase F3 is what writes them.
//!
//! - **An entries row** holds commands at positions in a row, keyed by the
//!   position before the first. The rows of a log follow one another with no
//!   gap and no overlap. A frame writes one, with what the log lacks of it.
//!   So does a step that takes commands ahead of the leader's frame.
//! - **The log row,** one an epoch, holds the label, where the log starts and
//!   how far it was accepted. A Sync's installation writes it, and it is the
//!   marker of that step. A frame that brings no command the log lacks writes
//!   it too, since it has no entries row to say what it accepted.
//!
//! - **A staged row** is an entries row of a Sync that is not installed yet,
//!   keyed by the Sync's ballot too. A Sync's commands can be more than one
//!   journal record takes, and it is installed in one step (rule 10). So they
//!   go to staged rows first, in as many batches as they need. The step is then
//!   the log row alone: [`LogRowV1::staged`] says that the log goes on in them.
//!
//! What cuts a log (a Sync, or a tail that disagrees with a frame) deletes
//! the rows past the cut in the same batch, and writes the row again that the
//! cut goes through. Where the log goes on in staged rows, the entries rows past
//! that place are not of the log, and may still be there. The voter then moves
//! the staged rows to entries rows, some in each batch, and the log row says how
//! far it is. A staged row that no log row names is left from a Sync that was
//! never installed.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use coord_core::effect::StoreUpdate;
use coord_store_api::engine::EngineError;
use coord_store_api::registry::Collection;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition, ReplicaId};
use serde::{Deserialize, Serialize};

use super::FrameLog;
use super::wire::{LogEntry, MAX_TAIL, Place, ends};
use crate::rows::{SEAL_TAG, envelope, unwrap};

/// Record kind of an entries row.
pub const ENTRIES_KIND: u16 = 0x0006;
/// Record kind of the log row.
pub const LOG_KIND: u16 = 0x0007;
/// Key tag of entries rows within an epoch. Past the seal's, so today's read of
/// an epoch's rows, which ends with the Syncs, passes these by. Trimming keeps
/// every row whose tag it does not know.
pub const ENTRIES_TAG: u8 = SEAL_TAG + 1;
/// Key tag of the log row within an epoch.
pub const LOG_TAG: u8 = SEAL_TAG + 2;
/// Key tag of staged rows within an epoch.
pub const STAGED_TAG: u8 = SEAL_TAG + 3;

/// Commands at positions in a row of a voter's log.
///
/// `entries` is last, as it is in a frame, so a frame that starts where the
/// log ends is written with its bytes as they came.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntriesRowV1 {
    /// The digest of the log before the first command.
    pub before: Digest32,
    /// The ballot whose leader sent these commands in this order, which the
    /// voter then followed; or `None` for commands that it took ahead. At the
    /// voter's label it says that the log was accepted through here.
    pub accepted: Option<Ballot>,
    /// The commands, in log order.
    pub entries: Vec<LogEntry>,
}

/// What the voter's log is, beside its commands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogRowV1 {
    /// The ballot whose Sync the voter installed last.
    pub label: Ballot,
    /// Where this voter's rows of the log begin. That is the first frame
    /// ballot's start, until trimming moves it (phase F5).
    pub start: Place,
    /// How far the log was accepted at `label` when this was written.
    pub accepted: Place,
    /// From here on the log is in the rows staged at `label`, and no entries
    /// row past this place is of the log.
    pub staged: Option<Place>,
}

/// `protocol_v1` key of the entries row that follows position `after`.
pub fn entries_key(epoch: ConfigurationEpoch, after: ExecutionPosition) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.push(ENTRIES_TAG);
    out.extend_from_slice(&after.to_be_bytes());
    out
}

/// The position that an entries row follows, from its key. `None` for any
/// other key.
pub fn entries_position(key: &[u8]) -> Option<ExecutionPosition> {
    if key.len() != 17 || key[8] != ENTRIES_TAG {
        return None;
    }
    let raw: [u8; 8] = key[9..].try_into().ok()?;
    ExecutionPosition::new(u64::from_be_bytes(raw)).ok()
}

/// `protocol_v1` key of the row staged at the ballot that follows position
/// `after`. Its value is an entries row's.
pub fn staged_key(ballot: &Ballot, after: ExecutionPosition) -> Vec<u8> {
    let mut out = Vec::with_capacity(41);
    out.extend_from_slice(&ballot.epoch.to_be_bytes());
    out.push(STAGED_TAG);
    out.extend_from_slice(&ballot.number.to_be_bytes());
    out.extend_from_slice(&ballot.leader.0);
    out.extend_from_slice(&after.to_be_bytes());
    out
}

/// The ballot that a staged row is of and the position that it follows, from its
/// key. `None` for any other key.
pub fn staged_position(key: &[u8]) -> Option<(Ballot, ExecutionPosition)> {
    if key.len() != 41 || key[8] != STAGED_TAG {
        return None;
    }
    let number = |from: usize| Some(u64::from_be_bytes(key[from..from + 8].try_into().ok()?));
    let ballot = Ballot {
        epoch: ConfigurationEpoch::new(number(0)?).ok()?,
        number: number(9)?,
        leader: ReplicaId(key[17..33].try_into().ok()?),
    };
    Some((ballot, ExecutionPosition::new(number(33)?).ok()?))
}

/// `protocol_v1` key of the epoch's log row.
pub fn log_key(epoch: ConfigurationEpoch) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.push(LOG_TAG);
    out
}

/// The update writing an entries row.
pub fn entries_update(
    epoch: ConfigurationEpoch,
    after: ExecutionPosition,
    row: &EntriesRowV1,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: entries_key(epoch, after),
        value: Some(envelope(ENTRIES_KIND, row, "entries encode")?),
    })
}

/// The update writing a staged row.
pub fn staged_update(
    ballot: &Ballot,
    after: ExecutionPosition,
    row: &EntriesRowV1,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: staged_key(ballot, after),
        value: Some(envelope(ENTRIES_KIND, row, "entries encode")?),
    })
}

/// Decode an entries row, or a staged one.
pub fn decode_entries(bytes: &[u8]) -> Result<EntriesRowV1, EngineError> {
    unwrap(ENTRIES_KIND, bytes, "entries record")
}

/// The update writing the log row.
pub fn log_update(epoch: ConfigurationEpoch, row: &LogRowV1) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: log_key(epoch),
        value: Some(envelope(LOG_KIND, row, "log encode")?),
    })
}

/// Decode the log row.
pub fn decode_log(bytes: &[u8]) -> Result<LogRowV1, EngineError> {
    unwrap(LOG_KIND, bytes, "log record")
}

/// Why a voter's rows are not a log. Each means that the store is damaged,
/// and the voter must not go on with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotALog {
    /// The row that follows this position isn't where the one before it ends.
    Gap(ExecutionPosition),
    /// The row that follows this position names another digest before it than
    /// the log has there.
    Differs(ExecutionPosition),
    /// The row that follows this position has no command.
    Empty(ExecutionPosition),
    /// The row that follows this position was accepted above the label.
    AboveLabel(ExecutionPosition),
    /// The row that follows this position goes on past the last there is.
    TooLong(ExecutionPosition),
    /// The row that follows this position has a command that the log has
    /// already, under these admission facts or others (rule 1).
    Twice(ExecutionPosition),
    /// More commands follow the accepted ones than a report can name.
    Tail,
    /// The log row says that a place was accepted which the log doesn't have.
    NotAccepted,
}

/// A voter's log as its rows have it.
#[derive(Clone, Debug)]
pub struct Restored {
    /// The ballot whose Sync the voter installed last.
    pub label: Ballot,
    /// The position before the log's first command.
    pub start: ExecutionPosition,
    /// The log, the tail with it.
    pub log: FrameLog,
    /// How many of its commands were accepted.
    pub accepted: usize,
    /// If the log row names staged rows, how many of its commands are in entries
    /// rows. The others, which may be none, are staged. A voter goes on only once
    /// the log row names none.
    pub moved: Option<usize>,
    /// Its commands with their bytes, in order.
    pub entries: Vec<LogEntry>,
}

/// Put a voter's log together from its rows: the entries rows from its start on, and
/// the rows staged at the log row's label. Both are given with the position each
/// follows, in key order. Entries rows from before the start are of the log that it
/// had before this one, and are passed over.
pub fn restore(
    row: &LogRowV1,
    rows: impl IntoIterator<Item = (ExecutionPosition, EntriesRowV1)>,
    staged: impl IntoIterator<Item = (ExecutionPosition, EntriesRowV1)>,
) -> Result<Restored, NotALog> {
    let mut read = Reading {
        row,
        log: FrameLog::new(row.start.digest),
        entries: Vec::new(),
        commands: BTreeSet::new(),
        accepted: 0,
    };
    for (after, part) in rows {
        // Of the log that the voter had before this one.
        if after < row.start.position {
            continue;
        }
        // What the log's place in the staged rows leaves behind.
        if row.staged.is_some_and(|from| after >= from.position) {
            break;
        }
        read.take(after, part)?;
    }
    let moved = read.log.len();
    if let Some(from) = &row.staged {
        if read.index(from.position) != Some(moved) {
            return Err(NotALog::Gap(from.position));
        }
        if read.log.digest_at(moved) != Some(from.digest) {
            return Err(NotALog::Differs(from.position));
        }
        for (after, part) in staged {
            read.take(after, part)?;
        }
    }
    let written = read
        .index(row.accepted.position)
        .filter(|n| read.log.digest_at(*n) == Some(row.accepted.digest))
        .ok_or(NotALog::NotAccepted)?;
    // A later row can say that commands taken ahead were accepted, so this is
    // known only now.
    let accepted = read.accepted.max(written);
    if read.log.len() - accepted > MAX_TAIL {
        return Err(NotALog::Tail);
    }
    Ok(Restored {
        label: row.label,
        start: row.start.position,
        log: read.log,
        accepted,
        moved: row.staged.map(|_| moved),
        entries: read.entries,
    })
}

/// A log as far as its rows were read.
struct Reading<'a> {
    row: &'a LogRowV1,
    log: FrameLog,
    entries: Vec<LogEntry>,
    commands: BTreeSet<CommandId>,
    accepted: usize,
}

impl Reading<'_> {
    /// How many commands of the log a position is after.
    fn index(&self, position: ExecutionPosition) -> Option<usize> {
        let held = position.get().checked_sub(self.row.start.position.get())?;
        usize::try_from(held).ok()
    }

    fn take(&mut self, after: ExecutionPosition, part: EntriesRowV1) -> Result<(), NotALog> {
        if self.index(after) != Some(self.log.len()) {
            return Err(NotALog::Gap(after));
        }
        if self.log.digest_at(self.log.len()) != Some(part.before) {
            return Err(NotALog::Differs(after));
        }
        if part.entries.is_empty() {
            return Err(NotALog::Empty(after));
        }
        if !ends(&after, part.entries.len()) {
            return Err(NotALog::TooLong(after));
        }
        for e in &part.entries {
            let entry = e.entry();
            if !self.commands.insert(entry.command) {
                return Err(NotALog::Twice(after));
            }
            self.log.push(entry);
        }
        self.entries.extend(part.entries);
        if let Some(ballot) = part.accepted {
            if ballot == self.row.label {
                self.accepted = self.log.len();
            } else if !super::voter::is_above(&self.row.label, &ballot) {
                return Err(NotALog::AboveLabel(after));
            }
        }
        Ok(())
    }
}
