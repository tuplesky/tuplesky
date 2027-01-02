//! Protocol rows in the projection (task-20, task-27): reading the
//! recovered promise of an epoch, and everything else a restarted replica
//! wires its consensus machine from, so the ballot state, the dependency
//! table, the bound Sync selections, the payloads and the execution
//! frontier all come from durable state, never from a message.

mod payloads;

use std::ops::Bound;

use coord_consensus::frames::rows::{
    ENTRIES_TAG, EntriesRowV1, LogRowV1, STAGED_TAG, decode_entries, decode_log, entries_key,
    entries_position, is_entries, log_key, staged_key, staged_position,
};
use coord_consensus::frames::wire::{LogEntry, Place, transition_of};
use coord_consensus::handoff::Transition;
use coord_consensus::rows::{
    DEPENDENCY_TAG, PromiseRecordV1, SYNC_TAG, SealRecordV1, decode_dependency, decode_payload,
    decode_promise, decode_seal, decode_sync, promise_key, seal_key,
};
use coord_consensus::{CatchUpEntry, CommandRecord, PayloadRecordV1, SyncDecision};
use coord_store_api::engine::{Direction, EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition};
use coord_types::logical_v1::LogicalRequest;
use coord_types::{CommandId, RetryKey};

use self::payloads::{Broken, Handed};
use crate::codecs::{self, ExecutedRecordV1, ExecutionRecordV1, position_key};
use crate::intake::ProtocolKey;
use crate::lowering::DurableMeta;
use crate::view::GatedView;
use crate::views::ViewBudget;

/// The epoch's durable promise row, if any.
pub fn read_promise<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
) -> Result<Option<PromiseRecordV1>, EngineError> {
    match view.get(Collection::ProtocolV1.id(), &promise_key(epoch))? {
        Some(bytes) => Ok(Some(decode_promise(&bytes)?)),
        None => Ok(None),
    }
}

/// A voter's frame log as its rows have it (TIP-0003).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameLogRows {
    /// The log row.
    pub log: LogRowV1,
    /// The entries rows, with the position that each follows.
    pub entries: Vec<(ExecutionPosition, EntriesRowV1)>,
    /// The staged rows, with their ballot and the position that each follows.
    pub staged: Vec<(Ballot, ExecutionPosition, EntriesRowV1)>,
}

/// The first epoch that the voter has a frame log of, if any.
pub fn first_frame_log<V: OrderedRead>(
    view: &V,
) -> Result<Option<ConfigurationEpoch>, EngineError> {
    Ok(frame_log_from(view, Bound::Unbounded)?.map(|(epoch, _)| epoch))
}

/// The first frame log among the epochs whose keys are within `lower`.
fn frame_log_from<V: OrderedRead>(
    view: &V,
    mut lower: Bound<Vec<u8>>,
) -> Result<Option<(ConfigurationEpoch, LogRowV1)>, EngineError> {
    loop {
        let page = view.scan_page(
            Collection::ProtocolV1.id(),
            &ScanRequest {
                lower,
                upper: Bound::Unbounded,
                direction: Direction::Forward,
                resume_after: None,
                max_rows: core::num::NonZeroU32::MIN,
                max_bytes: core::num::NonZeroU32::MAX,
            },
        )?;
        // Each key starts with its epoch. The next one is looked for past this.
        let Some(prefix) = page.rows.first().and_then(|r| r.key.first_chunk::<8>()) else {
            return Ok(None);
        };
        let number = u64::from_be_bytes(*prefix);
        if let Ok(epoch) = ConfigurationEpoch::new(number)
            && let Some(row) = view.get(Collection::ProtocolV1.id(), &log_key(epoch))?
        {
            return Ok(Some((epoch, decode_log(&row)?)));
        }
        let Some(next) = number.checked_add(1) else {
            return Ok(None);
        };
        lower = Bound::Included(next.to_be_bytes().to_vec());
    }
}

type Row<'a> = dyn FnMut(&[u8], &[u8]) -> Result<(), EngineError> + 'a;

/// The epoch's frame log, if the voter has one.
pub fn read_frame_log<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
    budget: ViewBudget,
) -> Result<Option<FrameLogRows>, EngineError> {
    let Some(row) = view.get(Collection::ProtocolV1.id(), &log_key(epoch))? else {
        return Ok(None);
    };
    let log = decode_log(&row)?;
    let (mut entries, mut staged) = (Vec::new(), Vec::new());
    let scan = |tag: u8, f: &mut Row<'_>| {
        let mut lower = epoch.to_be_bytes().to_vec();
        let mut upper = lower.clone();
        lower.push(tag);
        upper.push(tag + 1);
        let between = (Bound::Included(lower), Bound::Excluded(upper));
        scan_between(view, Collection::ProtocolV1, between, budget, f)
    };
    scan(ENTRIES_TAG, &mut |key, value| {
        let after = entries_position(key).ok_or_else(|| corrupt("an entries row's key"))?;
        entries.push((after, decode_entries(value)?));
        Ok(())
    })?;
    scan(STAGED_TAG, &mut |key, value| {
        let (ballot, after) = staged_position(key).ok_or_else(|| corrupt("a staged row's key"))?;
        staged.push((ballot, after, decode_entries(value)?));
        Ok(())
    })?;
    Ok(Some(FrameLogRows {
        log,
        entries,
        staged,
    }))
}

/// The row of the epoch's frame log that has the command after `position`, if one does,
/// and the position that the row follows. It is in the store's executed history, or an
/// entries row still.
pub fn frame_log_row<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
    position: ExecutionPosition,
) -> Result<Option<LogRow>, EngineError> {
    match view.get(Collection::ProtocolV1.id(), &log_key(epoch))? {
        Some(log) => row_after(view, epoch, &decode_log(&log)?, position),
        None => Ok(None),
    }
}

/// A row of a frame log, and the position that it follows.
type LogRow = (ExecutionPosition, EntriesRowV1);

/// The row of `log` that has the command after `position`, from where the log row says
/// that it is.
fn row_after<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
    log: &LogRowV1,
    position: ExecutionPosition,
) -> Result<Option<LogRow>, EngineError> {
    if position < log.start.position {
        return Ok(None);
    }
    if position < log.from.position {
        return executed_row(view, epoch, log.start.position, position);
    }
    let staged = log.staged.filter(|place| position >= place.position);
    let (lower, upper) = match &staged {
        Some(place) => (
            staged_key(&log.label, place.position),
            staged_key(&log.label, position),
        ),
        None => (
            entries_key(epoch, log.from.position),
            entries_key(epoch, position),
        ),
    };
    let page = view.scan_page(
        Collection::ProtocolV1.id(),
        &ScanRequest {
            lower: Bound::Included(lower),
            upper: Bound::Included(upper),
            direction: Direction::Reverse,
            resume_after: None,
            max_rows: core::num::NonZeroU32::MIN,
            max_bytes: core::num::NonZeroU32::MAX,
        },
    )?;
    let Some(row) = page.rows.first() else {
        return Ok(None);
    };
    let after = match staged {
        Some(_) => staged_position(&row.key).map(|(_, after)| after),
        None => entries_position(&row.key),
    };
    let after = after.ok_or_else(|| corrupt("an entries row's key"))?;
    Ok(covers((after, decode_entries(&row.value)?), position))
}

/// [`row_after`], among the rows that are in the store's executed history. The log starts
/// at `start`.
fn executed_row<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
    start: ExecutionPosition,
    position: ExecutionPosition,
) -> Result<Option<LogRow>, EngineError> {
    let (Ok(lower), Ok(upper)) = (start.checked_next(), position.checked_next()) else {
        return Ok(None);
    };
    let mut request = ScanRequest {
        lower: Bound::Included(position_key(lower).to_vec()),
        upper: Bound::Included(position_key(upper).to_vec()),
        direction: Direction::Reverse,
        resume_after: None,
        max_rows: core::num::NonZeroU32::MIN,
        max_bytes: core::num::NonZeroU32::MAX,
    };
    // A voter that executed past the log's start by command, before it had the log, has
    // a record for each of those commands there. The log's row is before them.
    loop {
        let page = view.scan_page(Collection::DecidedV1.id(), &request)?;
        for row in &page.rows {
            let (of, record) = codecs::split_decided(&row.value)?;
            if !is_entries(record) {
                continue;
            }
            let first = codecs::position_of(&row.key)?.get().checked_sub(1);
            let after = first.and_then(|after| ExecutionPosition::new(after).ok());
            let after = after.ok_or_else(|| corrupt("an executed entries row's key"))?;
            let row = covers((after, decode_entries(record)?), position);
            return Ok(row.filter(|_| of == epoch.to_be_bytes()));
        }
        match page.rows.last() {
            Some(last) if !page.exhausted => request.resume_after = Some(last.key.clone()),
            _ => return Ok(None),
        }
        request.max_rows = RECORDS;
    }
}

/// How many rows are looked through at once for a log's.
const RECORDS: core::num::NonZeroU32 = core::num::NonZeroU32::new(64).unwrap();

/// The row, if it has the command after `position`.
fn covers(row: LogRow, position: ExecutionPosition) -> Option<LogRow> {
    let within = position.get().checked_sub(row.0.get())?;
    (within < row.1.entries.len() as u64).then_some(row)
}

/// The frame logs that a store has rows of (TIP-0003), the first epoch's first. Each goes
/// on where the one before it ends. They have the payloads of the commands that frame
/// ballots decided, which `payload_v1` lacks.
#[derive(Clone, Debug, Default)]
pub struct FrameLogs(Vec<(ConfigurationEpoch, LogRowV1)>);

impl FrameLogs {
    /// The store's.
    pub fn read<V: OrderedRead>(view: &V) -> Result<Self, EngineError> {
        let mut logs = Vec::new();
        let mut lower = Some(Bound::Unbounded);
        while let Some(within) = lower
            && let Some((epoch, log)) = frame_log_from(view, within)?
        {
            logs.push((epoch, log));
            let next = epoch.get().checked_add(1);
            lower = next.map(|next| Bound::Included(next.to_be_bytes().to_vec()));
        }
        Ok(FrameLogs(logs))
    }

    /// Where the first of them starts, if there is one. `payload_v1` has the payload of
    /// every command up to there.
    pub fn start(&self) -> Option<ExecutionPosition> {
        self.0.first().map(|(_, log)| log.start.position)
    }

    /// The commands after `position` that one row has.
    pub(crate) fn entries<V: OrderedRead>(
        &self,
        view: &V,
        position: ExecutionPosition,
    ) -> Result<Vec<LogEntry>, EngineError> {
        let starts = |(_, log): &(_, LogRowV1)| log.start.position <= position;
        let next = self.0.partition_point(starts);
        let Some((epoch, log)) = self.0[..next].last() else {
            return Ok(Vec::new());
        };
        let Some((after, mut row)) = row_after(view, *epoch, log, position)? else {
            return Ok(Vec::new());
        };
        let within = usize::try_from(position.get() - after.get()).unwrap_or(usize::MAX);
        let mut entries = row.entries.split_off(within.min(row.entries.len()));
        // What an epoch's log has past the start of the next one was never decided.
        if let Some((_, log)) = self.0.get(next) {
            let left = log.start.position.get() - position.get();
            entries.truncate(usize::try_from(left).unwrap_or(usize::MAX));
        }
        Ok(entries)
    }

    /// What the store executed after `after` and through `through`, as far as one row of a
    /// log goes: each position with what the log has there. That is `None` if the log has
    /// none there, or not what was executed. A voter that executed by command past the
    /// start of a log, before it had the log or since it was left alone with it, has a
    /// record or a payload of its own there.
    ///
    /// Nothing at all if the store executed nothing after `after`.
    pub fn executed<V: OrderedRead>(
        &self,
        view: &V,
        after: ExecutionPosition,
        through: ExecutionPosition,
    ) -> Result<Vec<(ExecutionPosition, Option<LogEntry>)>, EngineError> {
        let entries = self.entries(view, after)?;
        let count = entries.len().max(1);
        let executed = executed_between(view, after, through, count, ViewBudget::SCHEMA)?;
        let mut entries = entries.into_iter();
        let mut out = Vec::with_capacity(executed.len());
        for (expected, (position, row)) in (after.get()..).skip(1).zip(executed) {
            if position.get() != expected {
                return Err(corrupt("a position with no executed row"));
            }
            // The digest says whether it was decided as nothing.
            let nothing = row.executed.result_digest == crate::retry::decided_nothing_digest();
            let executed = |e: &LogEntry| {
                e.command() == row.command && matches!(e, LogEntry::Nothing(_)) == nothing
            };
            let entry = entries.next().filter(executed);
            out.push((position, entry));
        }
        Ok(out)
    }
}

/// The command that the store executed at `position`, with its payload if it was not
/// decided as nothing. `None` if no row has it any more, or for a nothing of a
/// per-command ballot, whose decided record says so.
///
/// A command that a frame ballot decided has its payload in a row of the frame log
/// (TIP-0003), and every other one in `payload_v1`.
pub fn executed_entry<V: OrderedRead>(
    view: &V,
    position: ExecutionPosition,
) -> Result<Option<LogEntry>, EngineError> {
    let key = position_key(position);
    if let Some(bytes) = view.get(Collection::PayloadV1.id(), &key)? {
        return Ok(Some(LogEntry::Command(decode_payload(&bytes)?)));
    }
    // A voter that was alone in a frame ballot keeps its log while it executes by
    // command, and the log can have something else there.
    if let Some(record) = view.get(Collection::DecidedV1.id(), &key)?
        && !is_entries(codecs::split_decided(&record)?.1)
    {
        return Ok(None);
    }
    let before = position.get().checked_sub(1);
    let Some(Ok(before)) = before.map(ExecutionPosition::new) else {
        return Ok(None);
    };
    let found = FrameLogs::read(view)?.executed(view, before, position)?;
    Ok(found.into_iter().next().and_then(|(_, entry)| entry))
}

/// The change of voters that the epoch's frame log ended for, and the place where it
/// ended, if the store executed that end (TIP-0003, rule 13). Only what was decided is
/// executed, and nothing is decided after the end, so every store that has one has this
/// one, and executed the same commands.
pub fn executed_end<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
) -> Result<Option<(Transition, Place)>, EngineError> {
    let last = DurableMeta::read(view)?.frontier.execution_position;
    let Some(LogEntry::Command(payload)) = executed_entry(view, last)? else {
        return Ok(None);
    };
    let Some(transition) = transition_of(&payload).filter(|t| t.from == epoch) else {
        return Ok(None);
    };
    let before = last.get().checked_sub(1).map(ExecutionPosition::new);
    let Some(Ok(before)) = before else {
        return Ok(None);
    };
    let Some((after, mut row)) = frame_log_row(view, epoch, before)? else {
        return Ok(None);
    };
    let through = usize::try_from(last.get() - after.get()).unwrap_or(usize::MAX);
    row.entries.truncate(through);
    let start = Place {
        position: after,
        digest: row.before,
    };
    let end = start.after(&row.entries);
    let end = end.ok_or_else(|| corrupt("a frame log past the last position"))?;
    Ok(Some((transition, end)))
}

/// Everything a restarted replica recovers its consensus role from
/// (design Section 5.2): the promise row, the dependency rows of the
/// epoch, the Sync selections bound in it, the payloads of the recovered
/// commands and the executed identities. Volatile knowledge (votes held in
/// memory, commit notifications, timers) is deliberately absent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveredProtocol {
    /// Promised and synchronized ballots.
    pub promise: Option<PromiseRecordV1>,
    /// The durable seal of this configuration, if this replica wrote
    /// one (task-55).
    ///
    /// Read here rather than inferred anywhere, because it is the only
    /// thing that makes "a restart cannot resume old service" true: a
    /// replica comes back sealed because its row says so. Its absence
    /// says this replica has no seal, never that the transition was
    /// cancelled -- that is a quorum's fact, not one replica's.
    pub seal: Option<SealRecordV1>,
    /// Dependency rows, keyed by command, in command order.
    pub records: Vec<(CommandId, CommandRecord)>,
    /// Bound Sync selections, in key (ballot number, leader) order.
    pub syncs: Vec<(Ballot, SyncDecision)>,
    /// Payloads of the recovered commands (a recovered command whose
    /// payload row is missing is a corrupt projection, reported as such,
    /// except a decided nothing, which has none: task-d121).
    pub payloads: Vec<(CommandId, PayloadRecordV1)>,
    /// Executed identities with their positions, in position order.
    ///
    /// Trimming may remove the dependency rows of executed commands, so
    /// this is what still has rows, not the whole executed history.
    pub executed: Vec<(CommandId, ExecutionPosition)>,
    /// Every other executed identity: commands whose executed row
    /// survives and whose dependency row does not, in execution order
    /// (task-d05; the order since task-d12).
    ///
    /// A checkpoint trim removes the dependency rows of an executed
    /// prefix and keeps its executed rows. Read only through the
    /// dependency rows, those commands came back unknown, and a live
    /// record naming one -- the first proposal after a reclaim names the
    /// retired latest -- failed the execution guard on every restart.
    /// This is the executed answer for them.
    pub history: Vec<CommandId>,
    /// The commands of `history` executed as a decided nothing
    /// (task-d121): their executed row holds the canonical refusal's
    /// digest and no revision, which no other execution writes
    /// ([`crate::retry::decided_nothing_digest`]). Their dependency rows
    /// are gone, so the row is the only place a restart reads that they
    /// were decided as nothing, and a submission of one is refused as
    /// decided rather than answered `Forgotten` (#328's item 6).
    pub nothing_history: Vec<CommandId>,
    /// Every executed identity, with its position, in position order: what
    /// a restart restores as executed, so the last one restored is the
    /// last command this replica executed (task-d12). Unlike `executed`
    /// and `history` apart, one list in the order executed: under the
    /// bounded read (task-d116) the identities without a record are spread
    /// through history.
    pub identities: Vec<(CommandId, ExecutionPosition)>,
    /// How many of `records` are keys' tails below the recent window,
    /// handed with only the keys whose tails name them (task-d116): zero
    /// from the full read.
    pub tails: usize,
    /// The durable execution frontier: how far this store has actually
    /// executed, whatever protocol rows survive.
    pub frontier: ExecutionPosition,
}

impl Default for RecoveredProtocol {
    fn default() -> Self {
        RecoveredProtocol {
            promise: None,
            seal: None,
            records: Vec::new(),
            syncs: Vec::new(),
            payloads: Vec::new(),
            executed: Vec::new(),
            history: Vec::new(),
            nothing_history: Vec::new(),
            identities: Vec::new(),
            tails: 0,
            frontier: ExecutionPosition::ZERO,
        }
    }
}

impl RecoveredProtocol {
    /// Every command that this store executed, with the admission that its record
    /// says it was executed under, if there is one.
    pub fn executed_commands(&self) -> Vec<(CommandId, Option<coord_types::Digest32>)> {
        let records = self.records.iter();
        let mut admissions: std::collections::BTreeMap<_, _> = records
            .filter_map(|(c, r)| Some((*c, r.payload?)))
            .collect();
        for command in &self.nothing_history {
            admissions.insert(*command, coord_consensus::commands::NOTHING_ADMISSION);
        }
        let commands = self.identities.iter();
        commands
            .map(|(c, _)| (*c, admissions.get(c).copied()))
            .collect()
    }

    /// The commands with a dependency or payload row here that this store didn't
    /// execute. A voter in a frame ballot drops them (TIP-0003, Section 7).
    pub fn unexecuted(&self) -> std::collections::BTreeSet<CommandId> {
        let mut rows: std::collections::BTreeSet<CommandId> = self
            .records
            .iter()
            .map(|(c, _)| *c)
            .chain(self.payloads.iter().map(|(c, _)| *c))
            .collect();
        for (command, _) in &self.identities {
            rows.remove(command);
        }
        rows
    }

    /// The highest executed position among the executed identities.
    /// The highest executed position among the executed identities that
    /// still have protocol rows.
    ///
    /// This is evidence from the surviving rows, not the store's
    /// execution frontier: trimming removes the rows of an executed
    /// prefix and leaves the frontier where it was. A caller asking how
    /// far this store has executed wants
    /// [`RecoveredProtocol::execution_frontier`]; this one is for
    /// comparing the rows against it.
    pub fn executed_through(&self) -> ExecutionPosition {
        self.executed
            .iter()
            .map(|(_, p)| *p)
            .max()
            .unwrap_or(ExecutionPosition::ZERO)
    }

    /// How far this store has executed, from the durable baseline.
    ///
    /// Independent of which protocol rows survive, so a trimmed executed
    /// prefix does not move it: deriving the frontier from the rows
    /// reported zero, or an older position, on a store that had executed
    /// well past it, and the next command would then be planned at a
    /// position already used.
    pub const fn execution_frontier(&self) -> ExecutionPosition {
        self.frontier
    }

    /// The Sync this replica bound for a ballot it leads and still holds
    /// the promise for: the campaign to resume (Section 4.9) rather than
    /// reselect.
    pub fn resumable_sync(&self, replica: &coord_types::ids::ReplicaId) -> Option<&SyncDecision> {
        let promised = self.promise.as_ref()?.promised;
        if promised.leader != *replica {
            return None;
        }
        self.syncs
            .iter()
            .find(|(b, _)| *b == promised)
            .map(|(_, d)| d)
    }

    /// The retry key of every recovered payload (drivers rebuilding
    /// bindings).
    pub fn bindings(&self) -> Vec<(RetryKey, CommandId)> {
        self.payloads
            .iter()
            .map(|(c, p)| (p.retry_key, *c))
            .collect()
    }
}

/// The keys of `decided_v1` that can have a command's own record of the epoch: all, or
/// through where the epoch's frame log starts (TIP-0003). The rows past that are the
/// log's, and there can be many.
///
/// All, while no row of the log has moved there. The voter can still leave such a log,
/// and what it executes by command meanwhile is past the log's start.
pub fn last_by_command<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
) -> Result<Bound<Vec<u8>>, EngineError> {
    let row = view.get(Collection::ProtocolV1.id(), &log_key(epoch))?;
    let Some(row) = row else {
        return Ok(Bound::Unbounded);
    };
    let LogRowV1 { start, from, .. } = decode_log(&row)?;
    if from == start {
        return Ok(Bound::Unbounded);
    }
    Ok(Bound::Included(position_key(start.position).to_vec()))
}

fn corrupt(what: &'static str) -> EngineError {
    EngineError::new(ErrorClass::Corrupt, what)
}

/// Read the epoch's protocol state from a durable view, paged within
/// `budget` rows and bytes per page.
///
/// Every row the store holds is read, however many pages that takes
/// (task-d05). The budget bounds each page, not the recovery: a voter's
/// protocol rows are what it owes the domain, and their number is bounded
/// by the checkpoint trim, not by the schema's view budget. That budget
/// exists for the execution path, where overrunning it is a replicated
/// result; applied to the whole recovery, it made a healthy voter whose
/// history outgrew it unable ever to start again. What recovery keeps in
/// memory is what the machine keeps for the life of the process anyway,
/// as with its executed history.
pub fn read_protocol<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
    budget: ViewBudget,
) -> Result<RecoveredProtocol, EngineError> {
    let Live {
        promise,
        seal,
        mut records,
        syncs,
    } = read_live(view, epoch, budget)?;
    // Every executed row, in the order executed (task-d113, step 2: keyed
    // by position, so no sort). The commands with a decided record of this
    // epoch are the machine's executed answers; the rest are its history.
    let mut executions: std::collections::BTreeMap<CommandId, ExecutionPosition> =
        std::collections::BTreeMap::new();
    let mut by_position: std::collections::BTreeMap<ExecutionPosition, CommandId> =
        std::collections::BTreeMap::new();
    let Identities { in_order, nothings } = read_identities(view, budget, |command, position| {
        executions.insert(command, position);
        by_position.insert(position, command);
    })?;
    // An executed command's decided record moved at its execution to
    // `decided_v1`, under its position (task-d113, step 2, the bound). Those
    // of this epoch are restored as its dependency row was before the move,
    // so each key's latest command, which a key keeps naming after the
    // command executes, comes back with its paths.
    let epoch_bytes = epoch.to_be_bytes();
    let by_command = (Bound::Unbounded, last_by_command(view, epoch)?);
    scan_between(
        view,
        Collection::DecidedV1,
        by_command,
        budget,
        |key, value| {
            let position = codecs::position_of(key)?;
            let (decided_in, record) = codecs::split_decided(value)?;
            if decided_in != epoch_bytes || is_entries(record) {
                return Ok(());
            }
            let command = by_position
                .get(&position)
                .copied()
                .ok_or_else(|| corrupt("a decided record at a position with no executed row"))?;
            records.push((command, decode_dependency(record)?));
            Ok(())
        },
    )?;
    finish(
        view,
        records,
        &executions,
        None,
        in_order,
        &nothings,
        promise,
        seal,
        syncs,
        0,
        budget,
    )
}

/// The follower a restart builds from `recovered` (design Section 5.2):
/// its ledger and table from the records, then every executed identity
/// restored in execution order, so the last one restored is the last
/// command this replica executed (task-d12), then the decided nothings
/// and the payloads. With the bounded read (task-d116) the identities
/// with no record are spread through history, not all older than every
/// record, so one list in position order, not history then executed.
///
/// One place for coordd and for the tests that hold the bounded read to
/// the full one: the follower each builds is the one compared.
pub fn recover_follower(
    config: coord_consensus::FollowerConfig,
    recovered: RecoveredProtocol,
    executed_through: ExecutionPosition,
) -> coord_consensus::Follower {
    let RecoveredProtocol {
        promise,
        seal,
        records,
        payloads,
        syncs,
        nothing_history,
        identities,
        ..
    } = recovered;
    coord_consensus::Follower::recover_with_syncs(
        config,
        promise,
        seal,
        records,
        payloads.iter().map(|(c, p)| (*c, p.clone())),
        syncs,
        executed_through,
    )
    .restore_execution(executed_through, identities.iter().map(|(c, _)| *c))
    .restore_nothing_history(nothing_history)
    .restore_payloads(payloads)
}

/// Read only what a restarted follower keeps (task-d116; design Section
/// 17.18, point 1), where [`read_protocol`] reads every record it ever
/// executed and the follower forgets nearly all of them.
///
/// * **The records:** the commands not executed, as before; the decided
///   records of the recent window, the top `window` of this epoch that
///   the follower retires, read down from the top of `decided_v1`; and
///   each key's tails of this epoch below it, from
///   the recovery map (point 2), each handed with only the keys whose
///   tails name it, so `restore` counts it for those keys alone and
///   builds every key's `last` as the full read does.
/// * **The payloads:** the pending ones and the window's. A tail below the
///   window comes without one.
/// * **The identities:** every executed command, in position order, from
///   `execution_v1`. This and their restore are what still grow with
///   history.
///
/// The window bounds the records handed over, not the rows read. The
/// scan down `decided_v1` passes over records of other epochs, so where
/// this epoch's records are sparse among records rewritten into a later
/// one, it reads down through those, as far as the whole of `decided_v1`.
/// It cannot stop at the first record of an older epoch: an older
/// rewrite may sit above more of this epoch's.
///
/// Tails the map does not keep past the last stale record (a store with
/// no map, the reference one; or a cut above a stale record not yet
/// rebuilt) are folded from `decided_v1` here instead, which reads every
/// decided record as the full read does.
pub fn read_protocol_kept<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
    budget: ViewBudget,
    window: usize,
) -> Result<RecoveredProtocol, EngineError> {
    let Live {
        promise,
        seal,
        mut records,
        syncs,
    } = read_live(view, epoch, budget)?;
    let Identities { in_order, nothings } = read_identities(view, budget, |_, _| {})?;
    let command_at = |position: ExecutionPosition| {
        in_order
            .binary_search_by_key(&position, |(_, p)| *p)
            .ok()
            .map(|at| in_order[at].0)
    };
    // The window: the top `window` decided records of this epoch that the
    // follower retires (those with a payload, a decided nothing's
    // included), read down from the top of `decided_v1`, with any other
    // record of the epoch among them. These are what its `recent`
    // remembers after the restore, as after the full read.
    let mut executions: std::collections::BTreeMap<CommandId, ExecutionPosition> =
        std::collections::BTreeMap::new();
    let epoch_bytes = epoch.to_be_bytes();
    let mut retiring = 0usize;
    let mut low: Option<ExecutionPosition> = None;
    let mut resume: Option<Vec<u8>> = None;
    let upper = last_by_command(view, epoch)?;
    'window: loop {
        if window == 0 {
            break;
        }
        let page = view.scan_page(
            Collection::DecidedV1.id(),
            &ScanRequest {
                lower: Bound::Unbounded,
                upper: upper.clone(),
                direction: Direction::Reverse,
                resume_after: resume.take(),
                max_rows: budget.max_rows.max(1).try_into().expect("non-zero"),
                max_bytes: budget.max_bytes.max(1).try_into().expect("non-zero"),
            },
        )?;
        for row in &page.rows {
            let position = codecs::position_of(&row.key)?;
            let (decided_in, record) = codecs::split_decided(&row.value)?;
            if decided_in != epoch_bytes || is_entries(record) {
                continue;
            }
            let command = command_at(position)
                .ok_or_else(|| corrupt("a decided record at a position with no executed row"))?;
            let record = decode_dependency(record)?;
            if record.payload.is_some() {
                retiring += 1;
            }
            executions.insert(command, position);
            records.push((command, record));
            low = Some(position);
            if retiring == window {
                break 'window;
            }
        }
        match page.rows.last() {
            Some(last) if !page.exhausted => resume = Some(last.key.clone()),
            _ => {
                // Fewer than `window`: the window is all of them, and
                // nothing executed is below it.
                low = in_order.first().map(|(_, p)| *p);
                break;
            }
        }
    }
    // Each key's tails below the window, with the keys whose tails name
    // them (design Section 17.18, point 2: the restriction).
    // The first position of the window: everything executed below it is
    // forgotten by the follower. With no window, that is everything.
    let below = if window == 0 {
        in_order.last().and_then(|(_, p)| p.checked_next().ok())
    } else {
        low
    };
    let held = if crate::tails::kept_in(view)? {
        crate::tails::read_tails(view, epoch_bytes)?
    } else {
        crate::tails::read_tails(&crate::tails::Fold::of_view(view)?.into_map(), epoch_bytes)?
    };
    // Each tail's position, its decided value, and the keys naming it.
    let mut tails: std::collections::BTreeMap<CommandId, (ExecutionPosition, Vec<u8>, Keys)> =
        std::collections::BTreeMap::new();
    for (key, named) in held {
        for (tail, decided) in named {
            if below.is_some_and(|below| tail.position >= below) {
                // In the window: its record is there whole.
                continue;
            }
            tails
                .entry(tail.command)
                .or_insert_with(|| (tail.position, decided, Vec::new()))
                .2
                .push(key.clone());
        }
    }
    let count = tails.len();
    for (command, (position, decided, keys)) in tails {
        let (decided_in, record) = codecs::split_decided(&decided)?;
        if decided_in != epoch_bytes {
            return Err(corrupt("a key's tail kept under another epoch's record"));
        }
        let mut record = decode_dependency(record)?;
        record.keys.retain(|k| keys.contains(k));
        executions.insert(command, position);
        records.push((command, record));
    }
    finish(
        view,
        records,
        &executions,
        below,
        in_order,
        &nothings,
        promise,
        seal,
        syncs,
        count,
        budget,
    )
}

/// A record's keys.
type Keys = Vec<Vec<u8>>;

/// What [`read_live`] reads.
struct Live {
    promise: Option<PromiseRecordV1>,
    seal: Option<SealRecordV1>,
    records: Vec<(CommandId, CommandRecord)>,
    syncs: Vec<(Ballot, SyncDecision)>,
}

/// The epoch's live protocol state: its promise and seal, the dependency
/// rows of the commands not executed, and the bound Sync selections.
fn read_live<V: OrderedRead>(
    view: &V,
    epoch: ConfigurationEpoch,
    budget: ViewBudget,
) -> Result<Live, EngineError> {
    let promise = read_promise(view, epoch)?;
    let seal = match view.get(Collection::ProtocolV1.id(), &seal_key(epoch))? {
        None => None,
        Some(bytes) => Some(decode_seal(&bytes)?),
    };
    let mut lower = epoch.to_be_bytes().to_vec();
    let mut upper = lower.clone();
    lower.push(DEPENDENCY_TAG);
    upper.push(SYNC_TAG + 1);
    let mut records = Vec::new();
    let mut syncs = Vec::new();
    let mut resume: Option<Vec<u8>> = None;
    loop {
        let page = view.scan_page(
            Collection::ProtocolV1.id(),
            &ScanRequest {
                lower: Bound::Included(lower.clone()),
                upper: Bound::Excluded(upper.clone()),
                direction: Direction::Forward,
                resume_after: resume.clone(),
                max_rows: budget.max_rows.max(1).try_into().expect("non-zero"),
                max_bytes: budget.max_bytes.max(1).try_into().expect("non-zero"),
            },
        )?;
        for row in &page.rows {
            match row.key.get(8) {
                // Keyed by intake order (task-d113): the command is the
                // key's suffix.
                Some(&DEPENDENCY_TAG) => match crate::intake::parse(&row.key) {
                    ProtocolKey::Intake { command, .. } => {
                        records.push((command, decode_dependency(&row.value)?));
                    }
                    ProtocolKey::ByCommand { .. } => {
                        return Err(corrupt(
                            "a dependency row keyed by command: a store of the layout before \
                             task-d113",
                        ));
                    }
                    ProtocolKey::Other => {}
                },
                Some(&SYNC_TAG) if row.key.len() == 33 => {
                    let decision = decode_sync(&row.value)?.decision;
                    syncs.push((decision.ballot, decision));
                }
                _ => {}
            }
        }
        match page.rows.last() {
            Some(last) if !page.exhausted => resume = Some(last.key.clone()),
            _ => break,
        }
    }
    Ok(Live {
        promise,
        seal,
        records,
        syncs,
    })
}

/// Every executed identity [`read_identities`] read.
struct Identities {
    /// In position order.
    in_order: Vec<(CommandId, ExecutionPosition)>,
    /// Those executed as a decided nothing (task-d121).
    nothings: std::collections::BTreeSet<CommandId>,
}

/// Every executed row, in the order executed (task-d113, step 2: keyed by
/// position, so no sort), each also passed to `each`.
fn read_identities<V: OrderedRead>(
    view: &V,
    budget: ViewBudget,
    mut each: impl FnMut(CommandId, ExecutionPosition),
) -> Result<Identities, EngineError> {
    let mut in_order = Vec::new();
    let mut nothings = std::collections::BTreeSet::new();
    let nothing_digest = crate::retry::decided_nothing_digest();
    scan_executions(
        view,
        Bound::Unbounded,
        Bound::Unbounded,
        budget,
        |position, row| {
            if position != row.executed.position {
                return Err(corrupt("an executed row under another position's key"));
            }
            each(row.command, position);
            in_order.push((row.command, position));
            if row.executed.result_digest == nothing_digest && row.executed.revision.is_none() {
                nothings.insert(row.command);
            }
            Ok(())
        },
    )?;
    Ok(Identities { in_order, nothings })
}

/// The rest of a read, from the records it hands over: their payloads,
/// which are executed, and every other identity, its history.
///
/// `positions` names where each executed record executed. A record that
/// executed below `below` is a key's tail below the window (task-d116):
/// it comes without a payload, which the follower would forget anyway.
#[allow(clippy::too_many_arguments)]
fn finish<V: OrderedRead>(
    view: &V,
    mut records: Vec<(CommandId, CommandRecord)>,
    executions: &std::collections::BTreeMap<CommandId, ExecutionPosition>,
    below: Option<ExecutionPosition>,
    in_order: Vec<(CommandId, ExecutionPosition)>,
    nothings: &std::collections::BTreeSet<CommandId>,
    promise: Option<PromiseRecordV1>,
    seal: Option<SealRecordV1>,
    syncs: Vec<(Ballot, SyncDecision)>,
    tails: usize,
    budget: ViewBudget,
) -> Result<RecoveredProtocol, EngineError> {
    // In command order, as the rows were when they were keyed by command,
    // and one row a command: a rewrite stays in place under its intake key,
    // and a command's record moves once, so a second row of a command is a
    // broken lowering.
    records.sort_unstable_by_key(|(command, _)| *command);
    if records.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(corrupt("two dependency rows of one command in an epoch"));
    }
    // A payload not yet executed is pending, by intake order: read them
    // all, which the table's capacity bounds.
    let mut pending: std::collections::BTreeMap<CommandId, Vec<u8>> =
        std::collections::BTreeMap::new();
    scan_rows(view, Collection::PendingPayloadV1, budget, |key, value| {
        let (_, command) = crate::intake::parse_pending(key)
            .ok_or_else(|| corrupt("a pending payload key of the wrong length"))?;
        pending.insert(command, value.to_vec());
        Ok(())
    })?;
    let Handed {
        payloads,
        mut executed,
    } = payloads::hand_over(
        &records,
        executions,
        below,
        |command, position| match position {
            Some(position) => view.get(Collection::PayloadV1.id(), &position_key(position)),
            None => Ok(pending.get(command).cloned()),
        },
        |command, bytes| {
            let payload = decode_payload(bytes)?;
            // The row is only this command's payload if it rehashes
            // to this identity. A well-formed payload under the
            // wrong key would otherwise be bound to a retry key and
            // served to peers, and the mismatch would surface only
            // when the command executed.
            let request: LogicalRequest = postcard::from_bytes(&payload.logical)
                .map_err(|_| corrupt("recovered payload is not a canonical request"))?;
            let derived = CommandId::derive(&payload.retry_key, &request)
                .map_err(|_| corrupt("recovered payload has no derivable identity"))?;
            if derived != *command {
                return Err(corrupt("recovered payload does not match its command key"));
            }
            Ok(payload)
        },
        |broken| {
            corrupt(match broken {
                Broken::NothingWithRow => "a decided nothing recovered with a payload row",
                Broken::NoRow => "recovered command without its payload row",
            })
        },
    )?;
    executed.sort_by_key(|(_, p)| *p);
    // Every executed identity without a dependency row among `records`
    // (task-d05), in the order executed, not key order (task-d12): a
    // restart replays them into the machine's table, and the last one
    // replayed is the command a new leader chains its first proposals
    // after when its selection gives it nothing to follow.
    let known: std::collections::BTreeSet<CommandId> = records.iter().map(|(c, _)| *c).collect();
    let history: Vec<CommandId> = in_order
        .iter()
        .map(|(c, _)| *c)
        .filter(|c| !known.contains(c))
        .collect();
    let nothing_history: Vec<CommandId> = history
        .iter()
        .filter(|c| nothings.contains(c))
        .copied()
        .collect();
    let frontier = crate::lowering::DurableMeta::read(view)?
        .frontier
        .execution_position;
    Ok(RecoveredProtocol {
        promise,
        seal,
        records,
        syncs,
        payloads,
        executed,
        history,
        nothing_history,
        identities: in_order,
        tails,
        frontier,
    })
}

/// Every executed row whose position is within `radius` of one of
/// `around`, in position order (task-d17).
///
/// What a node that stopped on a release its execution contradicts shows
/// of its own execution: the commands it executed next to where it put
/// the command and next to where the leader did. Keyed by position
/// (task-d113, step 2), each is a range of `execution_v1`.
pub fn executed_near<V: OrderedRead>(
    view: &V,
    around: &[ExecutionPosition],
    radius: u64,
    budget: ViewBudget,
) -> Result<Vec<(CommandId, ExecutedRecordV1)>, EngineError> {
    let mut rows: std::collections::BTreeMap<ExecutionPosition, (CommandId, ExecutedRecordV1)> =
        std::collections::BTreeMap::new();
    for centre in around {
        let low = ExecutionPosition::new(centre.get().saturating_sub(radius).max(1))
            .map_err(|_| corrupt("a position at zero"))?;
        let high = ExecutionPosition::new(centre.get().saturating_add(radius))
            .map_err(|_| corrupt("a position at zero"))?;
        scan_executions(
            view,
            Bound::Included(low),
            Bound::Included(high),
            budget,
            |position, row| {
                rows.insert(position, (row.command, row.executed));
                Ok(())
            },
        )?;
    }
    Ok(rows.into_values().collect())
}

/// At most `max` executed rows from `after` (exclusive) through `through`
/// (inclusive), in position order, as (position, row): what a donor serves
/// a lagging voter from (task-d08), one range of `execution_v1` since
/// task-d113's step 2. Fewer than `max` where the rows run out or one
/// page of `budget` does: a page is a prefix, so a short read is one too.
pub fn executed_between<V: OrderedRead>(
    view: &V,
    after: ExecutionPosition,
    through: ExecutionPosition,
    max: usize,
    budget: ViewBudget,
) -> Result<Vec<(ExecutionPosition, ExecutionRecordV1)>, EngineError> {
    if max == 0 {
        return Ok(Vec::new());
    }
    let page = view.scan_page(
        Collection::ExecutionV1.id(),
        &ScanRequest {
            lower: Bound::Excluded(position_key(after).to_vec()),
            upper: Bound::Included(position_key(through).to_vec()),
            direction: Direction::Forward,
            resume_after: None,
            max_rows: budget
                .max_rows
                .clamp(1, u32::try_from(max).unwrap_or(u32::MAX))
                .try_into()
                .expect("non-zero"),
            max_bytes: budget.max_bytes.max(1).try_into().expect("non-zero"),
        },
    )?;
    page.rows
        .iter()
        .map(|row| {
            Ok((
                codecs::position_of(&row.key)?,
                codecs::decode_execution(&row.value)?,
            ))
        })
        .collect()
}

/// Every executed row at or below `through`, as (position, command), in
/// position order: one range of `execution_v1` (task-d113, step 2). What
/// a reader with no gate behind its view -- the trim's -- asks "executed
/// at or below" with, since a command's position is not a lookup without
/// the index's executed part.
pub fn executed_through<V: OrderedRead>(
    view: &V,
    through: ExecutionPosition,
    budget: ViewBudget,
) -> Result<Vec<(ExecutionPosition, CommandId)>, EngineError> {
    let mut out = Vec::new();
    scan_executions(
        view,
        Bound::Unbounded,
        Bound::Included(through),
        budget,
        |position, row| {
            out.push((position, row.command));
            Ok(())
        },
    )?;
    Ok(out)
}

/// Every executed row, as (position, command), in position order
/// (task-d08). Keyed by position since task-d113's step 2, so it is one
/// scan with no sort.
pub fn executed_order<V: OrderedRead>(
    view: &V,
    budget: ViewBudget,
) -> Result<Vec<(ExecutionPosition, CommandId)>, EngineError> {
    let mut order = Vec::new();
    scan_executions(
        view,
        Bound::Unbounded,
        Bound::Unbounded,
        budget,
        |position, row| {
            order.push((position, row.command));
            Ok(())
        },
    )?;
    Ok(order)
}

/// The executed row of `command`, through the index's executed part of the
/// gate `gated` came through (task-d113, step 2): the position, and the
/// row there, which names its command.
pub fn executed_record<V: OrderedRead>(
    gated: &GatedView<V>,
    command: &CommandId,
) -> Result<Option<ExecutedRecordV1>, EngineError> {
    let Some(gate) = gated.gate() else {
        return Ok(None);
    };
    let candidates: Vec<ExecutionPosition> = gate.index().executed_candidates(command).collect();
    for position in candidates {
        if let Some(bytes) = gated
            .view()
            .get(Collection::ExecutionV1.id(), &position_key(position))?
        {
            let row = codecs::decode_execution(&bytes)?;
            if row.command == *command {
                return Ok(Some(row.executed));
            }
        }
    }
    Ok(None)
}

/// Call `f` with each `execution_v1` row between `lower` and `upper`, in
/// position order, paged within `budget`.
fn scan_executions<V: OrderedRead>(
    view: &V,
    lower: Bound<ExecutionPosition>,
    upper: Bound<ExecutionPosition>,
    budget: ViewBudget,
    mut f: impl FnMut(ExecutionPosition, ExecutionRecordV1) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
    let key = |b: Bound<ExecutionPosition>| b.map(|p| position_key(p).to_vec());
    let (lower, upper) = (key(lower), key(upper));
    let mut resume: Option<Vec<u8>> = None;
    loop {
        let page = view.scan_page(
            Collection::ExecutionV1.id(),
            &ScanRequest {
                lower: lower.clone(),
                upper: upper.clone(),
                direction: Direction::Forward,
                resume_after: resume.take(),
                max_rows: budget.max_rows.max(1).try_into().expect("non-zero"),
                max_bytes: budget.max_bytes.max(1).try_into().expect("non-zero"),
            },
        )?;
        for row in &page.rows {
            f(
                codecs::position_of(&row.key)?,
                codecs::decode_execution(&row.value)?,
            )?;
        }
        match page.rows.last() {
            Some(last) if !page.exhausted => resume = Some(last.key.clone()),
            _ => return Ok(()),
        }
    }
}

/// Call `f` with each row of `collection`, in key order, paged within
/// `budget`.
fn scan_rows<V: OrderedRead>(
    view: &V,
    collection: Collection,
    budget: ViewBudget,
    f: impl FnMut(&[u8], &[u8]) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
    let all = (Bound::Unbounded, Bound::Unbounded);
    scan_between(view, collection, all, budget, f)
}

/// [`scan_rows`], of the keys between two.
fn scan_between<V: OrderedRead>(
    view: &V,
    collection: Collection,
    (lower, upper): (Bound<Vec<u8>>, Bound<Vec<u8>>),
    budget: ViewBudget,
    mut f: impl FnMut(&[u8], &[u8]) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
    let mut resume: Option<Vec<u8>> = None;
    loop {
        let page = view.scan_page(
            collection.id(),
            &ScanRequest {
                lower: lower.clone(),
                upper: upper.clone(),
                direction: Direction::Forward,
                resume_after: resume.take(),
                max_rows: budget.max_rows.max(1).try_into().expect("non-zero"),
                max_bytes: budget.max_bytes.max(1).try_into().expect("non-zero"),
            },
        )?;
        for row in &page.rows {
            f(&row.key, &row.value)?;
        }
        match page.rows.last() {
            Some(last) if !page.exhausted => resume = Some(last.key.clone()),
            _ => return Ok(()),
        }
    }
}

/// What a donor sends a lagging voter of one command it executed
/// (task-d08), read from its durable rows: the execution from
/// `execution_v1` and the payload from `payload_v1`, both at the command's
/// position (task-d113, step 2), and the decided record from `decided_v1`
/// at the same position, if it keeps one of the asker's epoch.
///
/// `None` when the command has no executed row or no payload here: a
/// donor serves only what it executed and can show.
///
/// The position is found through the index's executed part of the gate
/// `gated` came through, and the row there, which names its command,
/// settles it (rule (c)). The decided record moved there from the
/// command's dependency row at its execution (the bound), so no lookup of
/// the intake part is needed.
pub fn catch_up_entry<V: OrderedRead>(
    gated: &GatedView<V>,
    epoch: ConfigurationEpoch,
    command: &CommandId,
) -> Result<Option<CatchUpEntry>, EngineError> {
    let Some(executed) = executed_record(gated, command)? else {
        return Ok(None);
    };
    catch_up_entry_at(gated, epoch, command, executed)
}

/// [`catch_up_entry`] for a command whose executed row the caller has read
/// in `gated`'s snapshot: a range of `execution_v1` names its command.
pub fn catch_up_entry_at<V: OrderedRead>(
    gated: &GatedView<V>,
    epoch: ConfigurationEpoch,
    command: &CommandId,
    executed: ExecutedRecordV1,
) -> Result<Option<CatchUpEntry>, EngineError> {
    let view = gated.view();
    let ExecutedRecordV1 {
        position,
        revision,
        result_digest,
    } = executed;
    // The decided record moved to `decided_v1` at the command's execution
    // (the bound), under the same position: served only in its own epoch,
    // as the epoch's dependency row was.
    let decided = match view.get(Collection::DecidedV1.id(), &position_key(position))? {
        Some(bytes) => {
            let (decided_in, record) = codecs::split_decided(&bytes)?;
            // A row of a frame log is no command's record.
            if decided_in == epoch.to_be_bytes() && !is_entries(record) {
                Some(decode_dependency(record)?)
            } else {
                None
            }
        }
        None => None,
    };
    let payload = if result_digest == crate::retry::decided_nothing_digest() {
        // A command decided as nothing executed with none (task-d121): it
        // is served without one, on its decided record and the canonical
        // refusal's digest together. Short of both, a missing payload is
        // one this donor can't serve.
        if !decided.as_ref().is_some_and(CommandRecord::is_nothing) {
            return Ok(None);
        }
        None
    } else {
        match executed_entry(view, position)? {
            Some(LogEntry::Command(payload)) => Some(payload),
            None | Some(LogEntry::Nothing(_)) => return Ok(None),
        }
    };
    Ok(Some(CatchUpEntry {
        command: *command,
        payload,
        decided,
        position,
        revision,
        result_digest,
    }))
}
