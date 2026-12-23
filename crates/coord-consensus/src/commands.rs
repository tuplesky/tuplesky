//! Command descriptors with atomic initialization, path evidence, bounded
//! capacity and closure traversal (tasks 20-21; design Section 4.7;
//! prototype `getCmdDescSeq`, `getDepAndHashes`, `keyInfo`,
//! `recordLeaderHash`).
//!
//! Installing a command's initialized state (payload binding, phase,
//! dependencies, per-key path digests) and exposing it through the
//! conflict index is one transition of [`CommandTable::initialize`]. A
//! descriptor created by early leader evidence ([`CommandTable::expect`])
//! is a placeholder: it is not in the conflict index and reports no
//! phase, so a conflicting command initialized meanwhile cannot see it as
//! processed state and the dependency-phase guards treat it as unknown.
//!
//! Capacity bounds new work: when the table is full, initialization is
//! refused with [`InitError::Backpressure`]; records in ACCEPT or COMMIT
//! are never evicted to make room, only executed records can be retired.
//!
//! "Only executed records can be retired" is a rule about what may be
//! forgotten, not a reason to forget nothing. A table that never retired
//! anything would make its capacity a bound on how many commands a
//! replica may execute *in its lifetime* rather than on how much
//! unresolved work it holds: the sixty-fifth command of a
//! sixty-four-record table would be refused for ever, on an otherwise
//! idle replica. So [`CommandTable::reclaim`] runs when the table is
//! full and before anything is refused, and backpressure afterwards
//! means what it says -- this much work really is outstanding.

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::Ballot;
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::digest::{self, DigestMap, DigestSet};
use crate::graph::{ClosureCursor, ClosureProgress, PathLog, Position, combined_path};
use crate::phase::{GuardViolation, Phase, guard_accept, guard_commit, guard_execute};

/// The admission a command decided as nothing holds in place of
/// attested facts (task-d121, C2): `HashDomain::DecidedNothing` over
/// `nothing`, written out so a hot check compares bytes rather than
/// hashing (`the_nothing_admission_is_its_domains_digest` pins it).
///
/// A record holding it is initialized, and it binds as any admission
/// does: a vote, a Sync entry or a report under it differs from one
/// under attested facts, so every check that refuses two admissions of
/// one command refuses a nothing beside facts. What it never has is a
/// payload: no payload row is written, fetched or asked for under it,
/// and its execution has no effect.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const NOTHING_ADMISSION: Digest32 = Digest32([
    0xaa, 0xfe, 0x4d, 0xac, 0xfc, 0xc0, 0xc0, 0xff, 0x3b, 0x90, 0xa0, 0x30, 0xc5, 0xec, 0xda, 0x80,
    0x6f, 0xd4, 0x13, 0xfc, 0x57, 0x82, 0x08, 0xce, 0x7a, 0xba, 0xfa, 0xa8, 0xba, 0x30, 0x6c, 0x84,
]);

/// Whether `admission` is the nothing value ([`NOTHING_ADMISSION`]).
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (*admission == NOTHING_ADMISSION)))]
pub fn is_nothing(admission: &Digest32) -> bool {
    *admission == NOTHING_ADMISSION
}

/// A command as this replica knows it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CommandRecord {
    /// Phase.
    pub phase: Phase,
    /// Direct dependencies (local order until the leader's is adopted).
    pub deps: Vec<CommandId>,
    /// Conflict keys of the payload.
    pub keys: Vec<Vec<u8>>,
    /// Digest of what was bound beside the command identity: the
    /// admission this replica accepted the command under
    /// ([`coord_core::capability::admission_digest`]). `None` for a
    /// placeholder, which has bound nothing yet.
    ///
    /// The identity is already the record's key, so repeating it here
    /// would bind nothing. What is not in the identity, and must be, is
    /// the admission: a second presentation of the same command under
    /// different attested facts is a [`InitError::PayloadConflict`]
    /// rather than a silent replacement, and the digest travels in this
    /// replica's acknowledgements so no quorum can form across replicas
    /// that accepted different facts.
    pub payload: Option<Digest32>,
    /// Per-key path digests through this command: the local ones at
    /// initialization, replaced by the leader's once its order is
    /// recorded, so a record restored after a crash resumes its logs at
    /// the synchronized anchor rather than a stale local digest.
    pub paths: Vec<(Vec<u8>, Digest32)>,
    /// Leader sequence number the paths were synchronized at, if the
    /// leader's order has been recorded for this command.
    pub synced_seq: Option<u64>,
    /// Combined path evidence (what a fast acknowledgement carries).
    pub path: Digest32,
}

impl CommandRecord {
    /// Whether this record holds the command decided, or accepted, as
    /// nothing (task-d121).
    pub fn is_nothing(&self) -> bool {
        self.payload.as_ref().is_some_and(is_nothing)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandRecord {
    /// The attested facts this record holds the command under: its
    /// admission, unless that is none or the nothing value, which no
    /// payload goes with.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == if self.payload == Some(NOTHING_ADMISSION) { None } else { self.payload },
    ))]
    pub fn facts(&self) -> Option<Digest32> {
        match self.payload {
            Some(p) if !is_nothing(&p) => Some(p),
            _ => None,
        }
    }
}

impl CommandRecord {
    /// This record, demoted by a Sync that does not carry it
    /// ([`CommandTable::demote`]): PRE-ACCEPT, with no path evidence.
    pub(crate) fn demote(&mut self) {
        self.phase = Phase::PreAccept;
        self.path = crate::graph::demoted_path();
    }
}

/// Why initialization did not happen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitError {
    /// The command is already initialized (a duplicate or reordered
    /// message); nothing changed.
    AlreadyInitialized,
    /// A different payload was presented for an initialized command.
    PayloadConflict,
    /// The table is full; new work is refused, nothing is evicted.
    Backpressure,
}

/// Why a record was not retired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireError {
    /// Unknown command.
    Unknown,
    /// Only executed commands may be retired; unresolved acceptance is
    /// never deleted.
    NotExecuted(Phase),
}

/// What initialization produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Initialized {
    /// Local direct dependencies.
    pub deps: Vec<CommandId>,
    /// Per-key path digests.
    pub paths: Vec<(Vec<u8>, Digest32)>,
    /// Combined path evidence.
    pub path: Digest32,
    /// The payload digest that was bound (what this replica's
    /// acknowledgements carry).
    pub payload: Digest32,
}

/// Per-key conflict information (prototype `lightKeyInfo` plus `HashLog`).
#[derive(Clone, Debug, Default)]
struct KeyState {
    last: Option<CommandId>,
    /// Other commands the next command on the key depends on besides
    /// `last`: the other tails a new leader anchored (task-d12).
    also: Vec<CommandId>,
    log: PathLog,
}

/// A bounded table admits new work up to its capacity less one part in
/// this many (task-d24). The rest is kept for the work that finishes or
/// recovers admitted commands: a Sync's entries and the commands catch-up
/// pulls, which enter a full table.
///
/// Recovery work does not respect the bound at all; it enters beyond
/// capacity. What the reserve is sized for is that a voter admitted to
/// seven eighths can hold one catch-up window (`MAX_CATCH_UP_COMMANDS`,
/// 125) or its placeholders and still report within twice the table: at
/// the largest table, 875 admitted, 125 recovering and 1,000 retired is
/// 2,000. A window is at most one page whatever a voter has in hand: the
/// page it asks ahead waits outside the table (task-d25), and
/// `a_window_is_one_page_when_the_first_ends_early` fails without that
/// limit. Below a table of 1,000 the reserve is smaller than a window and
/// the beyond-capacity path carries the rest; at the smallest table, 32,
/// it is 4. A Sync's entries are made to fit by the release rule and the
/// Sync's cap, not by the reserve.
///
/// The sum leaves no slack at the largest table, and that is meant: 125
/// is the page chosen as the largest the reserve holds (task-d25). It is
/// safe because the report bound is inclusive (2,000 entries are taken)
/// and is a bound on liveness, not on what is decided: a report past it
/// is set aside, never selected over, while a majority remains without it
/// (task-d20), and a candidate's own is refused by name. Other work past
/// the capacity -- a Sync's entries, the record of a held proposal whose
/// turn has come (task-d71) -- can already take a voter past it, which
/// costs that voter's report for a campaign. What the reserve keeps is
/// that a voter admitted to its limit and holding one window still
/// reports; a window of two pages would not.
pub const RECOVERY_RESERVE_PARTS: usize = 8;

/// How far an initialization may fill the table.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Room {
    /// New admission: up to the capacity less the recovery reserve.
    Admission,
    /// A command whose turn has come: the reserve too, and one past it.
    Reserve,
    /// Recovery work, which the largest Sync and catch-up page bound.
    Unbounded,
    /// A command catch-up installs decided: unbounded, and not appended to
    /// the path logs (task-d67). Its place is in a leader's prefix, which
    /// the next synchronization's digest covers; appended, it stayed in the
    /// suffix after it retired.
    Installed,
    /// A relayed command (task-d102, task-d100's step B): bounded as
    /// `room` says, and not appended to the path logs. It is never
    /// pre-accepted here, so its place is not in this replica's suffix:
    /// its adoption is a synchronization of a command outside the suffix
    /// (design Section 4.1).
    Relayed(RelayRoom),
}

/// How much of the table a relayed command may take (task-d102): the
/// same rule a submission's initialization follows, which the follower
/// decides ([`CommandTable::initialize_relayed`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayRoom {
    /// New admission: up to the capacity less the recovery reserve.
    Admission,
    /// A command whose turn has come: the reserve too, and one past it.
    Reserve,
    /// Recovery work, which the largest Sync bounds.
    Unbounded,
}

/// What holds back a table's oldest unexecuted record
/// ([`CommandTable::waits`], task-d25).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableWait {
    /// Its payload has not arrived: a placeholder.
    Payload,
    /// Not committed: at this phase.
    Uncommitted(Phase),
    /// Committed, behind its first dependency not executed: at this
    /// phase here, or `None` for one this table has no payload of and
    /// does not remember executing.
    Dependency(Option<Phase>),
    /// Ready: nothing in the table holds it. What does is its owner's (a
    /// catch-up window in hand, a row written again, the next pass).
    Ready,
}

/// A table's size and its oldest unexecuted record's wait
/// ([`CommandTable::waits`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableWaits {
    /// Records, placeholders included.
    pub records: usize,
    /// The bound, if any.
    pub capacity: Option<usize>,
    /// Records holding their payload below EXECUTED.
    pub unexecuted: usize,
    /// Of those, the ones ready to execute.
    pub ready: usize,
    /// The oldest unexecuted record, and what it waits on.
    pub oldest: Option<(CommandId, TableWait)>,
}

/// The command table's records in one vector, reached through a digest
/// index (task-d128, TIP-0001 P2a): a lookup is one probe of the index
/// and one load, where the ordered map walked a tree of 32-byte keys.
/// The vector is kept dense: a removal moves the last record into the
/// hole and re-points its index entry, so a walk costs the records held
/// now, never the most ever held. A position is local to this replica
/// and to this process: it never leaves the slab, in a frame, a record,
/// a row or an image, and nothing holds one past the call that read it.
/// Every walk a caller sees is in identity order ([`CommandSlab::iter`]),
/// so `digest.rs`'s rule holds.
#[derive(Clone, Debug)]
struct CommandSlab {
    index: DigestMap<CommandId, u32>,
    slots: Vec<(CommandId, CommandRecord)>,
}

impl Default for CommandSlab {
    fn default() -> Self {
        Self::new()
    }
}

impl CommandSlab {
    fn new() -> Self {
        Self {
            index: digest::map(),
            slots: Vec::new(),
        }
    }

    fn get(&self, command: &CommandId) -> Option<&CommandRecord> {
        let &slot = self.index.get(command)?;
        Some(&self.slots[slot as usize].1)
    }

    fn get_mut(&mut self, command: &CommandId) -> Option<&mut CommandRecord> {
        let &slot = self.index.get(command)?;
        Some(&mut self.slots[slot as usize].1)
    }

    fn contains_key(&self, command: &CommandId) -> bool {
        self.index.contains_key(command)
    }

    /// Append `command`'s record and index it.
    fn push(&mut self, command: CommandId, record: CommandRecord) -> u32 {
        let slot = u32::try_from(self.slots.len()).expect("fewer than 2^32 records");
        self.slots.push((command, record));
        self.index.insert(command, slot);
        slot
    }

    fn insert(&mut self, command: CommandId, record: CommandRecord) -> Option<CommandRecord> {
        match self.index.get(&command) {
            Some(&slot) => Some(core::mem::replace(&mut self.slots[slot as usize].1, record)),
            None => {
                self.push(command, record);
                None
            }
        }
    }

    fn or_insert_with(
        &mut self,
        command: CommandId,
        f: impl FnOnce() -> CommandRecord,
    ) -> &mut CommandRecord {
        let slot = match self.index.get(&command) {
            Some(&slot) => slot,
            None => self.push(command, f()),
        };
        &mut self.slots[slot as usize].1
    }

    /// Remove `command`'s record: the last record takes its place.
    fn remove(&mut self, command: &CommandId) -> Option<CommandRecord> {
        let slot = self.index.remove(command)? as usize;
        let (_, record) = self.slots.swap_remove(slot);
        if let Some((moved, _)) = self.slots.get(slot) {
            self.index.insert(*moved, slot as u32);
        }
        Some(record)
    }

    fn len(&self) -> usize {
        self.slots.len()
    }

    fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Every record in identity order, as the ordered map this slab
    /// replaced gave them: what a caller sees, or acts on in turn, is
    /// never in slot order (task-d128). A cold path's cost: one sort.
    fn iter(&self) -> impl Iterator<Item = (&CommandId, &CommandRecord)> {
        let mut sorted: Vec<(&CommandId, &CommandRecord)> = self.unordered().collect();
        sorted.sort_unstable_by_key(|(c, _)| *c);
        sorted.into_iter()
    }

    /// Every record in slot order, for a count or a minimum over a total
    /// key only: nothing that follows from it may depend on the order.
    fn unordered(&self) -> impl Iterator<Item = (&CommandId, &CommandRecord)> {
        self.slots.iter().map(|(c, r)| (c, r))
    }

    /// Every record in slot order: for counts only.
    fn values(&self) -> impl Iterator<Item = &CommandRecord> {
        self.slots.iter().map(|(_, r)| r)
    }
}

/// The command table of one replica in one domain.
#[derive(Clone, Debug, Default)]
pub struct CommandTable {
    records: CommandSlab,
    keys: BTreeMap<Vec<u8>, KeyState>,
    /// Commands retired after executing: what this replica still
    /// remembers having executed, for the dependency guards.
    executed: DigestSet<CommandId>,
    /// The same commands in the order they were retired, so the oldest
    /// is the one dropped when the memory reaches its bound.
    retired: VecDeque<CommandId>,
    /// Every command this replica executed and retired, however long
    /// ago: the executed answer (task-d05).
    ///
    /// The tombstones above are bounded by recency, and what they bound is
    /// what this replica still keeps *about* a command (the evidence it
    /// can replay, for one). Whether it executed the command at all is a
    /// different question, and one recovery asks of commands far older
    /// than any recency bound: a Sync names commands by identity, and a
    /// replica that answered "unknown" for one it executed long ago
    /// treated it as work still to do -- a placeholder, a payload to
    /// fetch, a table filling with history. So that answer is kept for
    /// every command, at the cost of one identity each.
    history: DigestSet<CommandId>,
    /// The commands of `history` whose record was a nothing when they
    /// retired (task-d121): the tombstone a submission of one is refused
    /// from as decided. Written at the retirement of an executed nothing,
    /// and at a restart from the executed rows of the history whose
    /// dependency rows are gone ([`CommandTable::restore_retired_nothing`],
    /// #328's item 6), so it says only what was decided. Like `history`,
    /// one identity each, never pruned.
    nothing_retired: DigestSet<CommandId>,
    /// The last `capacity` commands retired, in the order they were: the
    /// window a recovery report still names (task-d05).
    ///
    /// Not the tombstones. Those also keep every key's latest command for
    /// the guards, however old, so with commands on ever new keys they
    /// grow with the keys; a report bounded by them grew with them.
    recent: VecDeque<CommandId>,
    /// The same commands, for lookup.
    recent_set: DigestSet<CommandId>,
    capacity: Option<usize>,
    /// The command this replica executed last. With every command on one
    /// key, it is the tail of the order everything executed so far
    /// follows, which a new leader chains its first proposals after.
    last_executed: Option<CommandId>,
    /// The executed records not retired yet, in the order they executed:
    /// the order [`CommandTable::reclaim`] retires them in (task-d33).
    unretired: VecDeque<CommandId>,
    /// The commands whose record was created or moved since the owner
    /// last took them, while it watches ([`CommandTable::watch_raises`]):
    /// what a Sync entry waiting on one of them re-examines, instead of
    /// every entry being rescanned each time anything moved (task-d26).
    /// A set, so it holds at most the table's records and tombstones.
    raised: Option<BTreeSet<CommandId>>,
    /// The same changes, for a follower's held proposals
    /// ([`CommandTable::watch_moves`], task-d46): a proposal that cannot
    /// be adopted yet waits on one command, and a change noted here for
    /// that command is what brings it back. Kept apart from `raised`,
    /// which a Sync stops watching once it has installed everything.
    moved: Option<BTreeSet<CommandId>>,
    /// Every command whose record is at ACCEPT, and possibly some that
    /// have moved on since (task-d46): what the learner examines,
    /// instead of every vote set it holds, executed history included.
    /// Entered where a record reaches ACCEPT ([`CommandTable::accept`],
    /// [`CommandTable::restore`]); left lazily, by
    /// [`CommandTable::in_accept`].
    accepted: DigestSet<CommandId>,
    /// Every command whose record is at COMMIT with its payload and every
    /// dependency executed: what the next command to execute is chosen
    /// from (task-d107). Exact: entered only when a record is examined
    /// and found ready, left by [`CommandTable::execute`] and
    /// [`CommandTable::restore_executed`], the only ways out of COMMIT
    /// for a record with its payload.
    ///
    /// It replaced a set of every record at COMMIT (task-d46), each of
    /// which a call checked the dependencies of. A replica behind holds
    /// thousands of those blocked on one command it lacks, and asked
    /// every pass, that check was most of its loop (task-d106).
    ready: BTreeSet<CommandId>,
    /// The records at COMMIT with their payload that are not ready, by
    /// the one dependency each was found waiting on (task-d107): the
    /// first of its dependencies not executed when it was examined.
    /// Keyed by identity, so a record can wait on a command this table
    /// has no record of yet. When that command executes, or is restored
    /// executed, its waiters are examined again, each then ready or
    /// waiting on its next dependency not executed; nothing else looks at
    /// them. Left lazily: a waiter restored executed meanwhile is dropped
    /// when its dependency wakes it.
    waiting: DigestMap<CommandId, Vec<CommandId>>,
    /// How many records hold their payload below EXECUTED (task-d107):
    /// whether this replica holds work it has not executed, without a
    /// walk of the table, whose executed records stay until reclaimed.
    unexecuted: usize,
    /// Records the next command's choice examined (task-d107), for the
    /// tests that bound it.
    #[cfg(test)]
    examined: core::cell::Cell<u64>,
    /// The order this replica executed commands in, as ordinals: one per
    /// command, retired ones included, the cost `history` already pays
    /// (task-d71). Execution is one order at every voter, so a candidate
    /// reads it for every voter's.
    execution_order: DigestMap<CommandId, u64>,
    /// How many of `execution_order`'s ordinals this replica's journal
    /// holds the execution of, once its owner tracks it
    /// ([`CommandTable::track_execution_durability`], task-d90). `None`:
    /// an execution is durable when it is noted, as on a store that
    /// applies synchronously.
    ///
    /// A command is forgotten only once its execution is durable here,
    /// since a forgotten command is refused and left out of this
    /// replica's reports on the ground that its effects are in this
    /// replica's durable state. Counted in memory instead, a voter could
    /// forget a command it executed and released before its execution
    /// group was durable, and a crash of every voter would leave it in no
    /// report (design Section 4.5, "Releasing before the execution group
    /// is durable", point 2).
    durable_executions: Option<u64>,
    /// Commands executed here, the execution not yet durable, when the
    /// batch that wrote the row they executed over failed (task-d124).
    /// The execution group behind that batch is lost with it, as
    /// `coordd`'s journal drops its queue and its runtime restarts on a
    /// lost group: no execution of these may be counted durable, which
    /// [`CommandTable::executions_durable_except`] asserts. Kept in the
    /// table so the check survives a change of role.
    executed_over_failed: DigestSet<CommandId>,
}

impl CommandTable {
    /// Unbounded table.
    pub fn new() -> Self {
        CommandTable {
            records: CommandSlab::new(),
            keys: BTreeMap::new(),
            executed: digest::set(),
            retired: VecDeque::new(),
            history: digest::set(),
            nothing_retired: digest::set(),
            recent: VecDeque::new(),
            recent_set: digest::set(),
            capacity: None,
            last_executed: None,
            unretired: VecDeque::new(),
            raised: None,
            moved: None,
            accepted: digest::set(),
            ready: BTreeSet::new(),
            waiting: digest::map(),
            unexecuted: 0,
            #[cfg(test)]
            examined: core::cell::Cell::new(0),
            execution_order: digest::map(),
            durable_executions: None,
            executed_over_failed: digest::set(),
        }
    }

    /// A table admitting at most `capacity` records (placeholders included).
    pub fn with_capacity(capacity: usize) -> Self {
        CommandTable {
            records: CommandSlab::new(),
            keys: BTreeMap::new(),
            executed: digest::set(),
            retired: VecDeque::new(),
            history: digest::set(),
            nothing_retired: digest::set(),
            recent: VecDeque::new(),
            recent_set: digest::set(),
            capacity: Some(capacity),
            last_executed: None,
            unretired: VecDeque::new(),
            raised: None,
            moved: None,
            accepted: digest::set(),
            ready: BTreeSet::new(),
            waiting: digest::map(),
            unexecuted: 0,
            #[cfg(test)]
            examined: core::cell::Cell::new(0),
            execution_order: digest::map(),
            durable_executions: None,
            executed_over_failed: digest::set(),
        }
    }

    /// Rebuild a table from complete authoritative dependency rows
    /// (design Section 4.7: derived indexes come from the records, never
    /// from receipt order). The conflict index names, per key, the record
    /// no other record of that key depends on; path logs resume at that
    /// record's digest.
    pub fn restore(
        capacity: Option<usize>,
        records: impl IntoIterator<Item = (CommandId, CommandRecord)>,
    ) -> Self {
        let mut table = CommandTable {
            records: CommandSlab::new(),
            keys: BTreeMap::new(),
            executed: digest::set(),
            retired: VecDeque::new(),
            history: digest::set(),
            nothing_retired: digest::set(),
            recent: VecDeque::new(),
            recent_set: digest::set(),
            capacity,
            last_executed: None,
            unretired: VecDeque::new(),
            raised: None,
            moved: None,
            accepted: digest::set(),
            ready: BTreeSet::new(),
            waiting: digest::map(),
            unexecuted: 0,
            #[cfg(test)]
            examined: core::cell::Cell::new(0),
            execution_order: digest::map(),
            durable_executions: None,
            executed_over_failed: digest::set(),
        };
        let mut committed = Vec::new();
        for (c, r) in records {
            if r.phase == Phase::Accept {
                table.accepted.insert(c);
            }
            if r.phase == Phase::Commit {
                committed.push(c);
            }
            if r.payload.is_some() && r.phase < Phase::Executed {
                table.unexecuted += 1;
            }
            table.records.insert(c, r);
        }
        // Once every record is in, so each is found ready or waiting on
        // its first dependency not executed. The executed identities the
        // boot restores next wake what waits on them.
        for c in committed {
            table.examine(c);
        }
        let mut per_key: BTreeMap<Vec<u8>, Vec<CommandId>> = BTreeMap::new();
        for (c, r) in table.records.iter() {
            if r.payload.is_none() {
                continue;
            }
            for key in &r.keys {
                per_key.entry(key.clone()).or_default().push(*c);
            }
        }
        for (key, members) in per_key {
            let depended: alloc::collections::BTreeSet<CommandId> = members
                .iter()
                .flat_map(|c| table.records.get(c).expect("restored").deps.iter().copied())
                .collect();
            let last = members
                .iter()
                .copied()
                .filter(|c| !depended.contains(c))
                .max();
            let mut state = KeyState::default();
            if let Some(last) = last {
                let digest = table
                    .records
                    .get(&last)
                    .expect("restored")
                    .paths
                    .iter()
                    .find(|(k, _)| *k == key)
                    .map(|(_, d)| *d)
                    .unwrap_or_else(crate::graph::empty_path);
                state.last = Some(last);
                state.log = PathLog::resumed(digest);
            }
            table.keys.insert(key, state);
        }
        table
    }

    /// Start (`true`) or stop noting the commands whose record is created
    /// or moves. Stopping forgets what was noted.
    pub fn watch_raises(&mut self, on: bool) {
        match (on, &self.raised) {
            (true, None) => self.raised = Some(BTreeSet::new()),
            (false, _) => self.raised = None,
            (true, Some(_)) => {}
        }
    }

    /// The commands noted since the last call, while watching.
    pub fn take_raised(&mut self) -> BTreeSet<CommandId> {
        self.raised
            .as_mut()
            .map(core::mem::take)
            .unwrap_or_default()
    }

    /// Start (`true`) or stop noting, for held proposals, the commands
    /// whose record is created or moves (task-d46). Stopping forgets what
    /// was noted.
    pub fn watch_moves(&mut self, on: bool) {
        match (on, &self.moved) {
            (true, None) => self.moved = Some(BTreeSet::new()),
            (false, _) => self.moved = None,
            (true, Some(_)) => {}
        }
    }

    /// The commands noted for held proposals since the last call.
    pub fn take_moved(&mut self) -> BTreeSet<CommandId> {
        self.moved.as_mut().map(core::mem::take).unwrap_or_default()
    }

    fn raise(&mut self, command: CommandId) {
        if let Some(raised) = &mut self.raised {
            raised.insert(command);
        }
        if let Some(moved) = &mut self.moved {
            moved.insert(command);
        }
    }

    /// Every initialized record.
    pub fn records(&self) -> impl Iterator<Item = (&CommandId, &CommandRecord)> {
        self.records.iter().filter(|(_, r)| r.payload.is_some())
    }

    /// Whether new admission has no room left: a bounded table admits new
    /// work only up to its capacity less the share reserved for recovery
    /// and catch-up ([`RECOVERY_RESERVE_PARTS`], task-d24).
    fn full(&self) -> bool {
        self.capacity
            .is_some_and(|c| self.records.len() >= c - c / RECOVERY_RESERVE_PARTS)
    }

    /// A placeholder for a command a Sync selected, let into a full table
    /// as a pulled command is (task-d24): recovery work is what makes room
    /// again, and a placeholder refused under backpressure dropped the
    /// entry silently, so only catch-up could bring it in.
    pub fn expect_beyond_capacity(&mut self, command: CommandId) {
        self.raise(command);
        self.records.or_insert_with(command, || CommandRecord {
            phase: Phase::Start,
            deps: Vec::new(),
            keys: Vec::new(),
            payload: None,
            paths: Vec::new(),
            synced_seq: None,
            path: crate::graph::empty_path(),
        });
    }

    /// The commands this table holds undecided: in START, PRE-ACCEPT or
    /// ACCEPT, placeholders included.
    pub fn undecided(&self) -> impl Iterator<Item = &CommandId> {
        self.records
            .iter()
            .filter(|(_, r)| r.phase < Phase::Commit)
            .map(|(c, _)| c)
    }

    /// Release an undecided record from the table (task-d24), repairing
    /// the conflict index: a key whose latest command it was takes the
    /// released command's own dependencies in its place, those still
    /// known here, so the next command on the key still follows what the
    /// released one followed. It leaves each key's path log too, so no
    /// later path is hashed through it. A decided record is never
    /// released.
    pub fn release(&mut self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) if r.phase < Phase::Commit => {}
            _ => return false,
        }
        let record = self.records.remove(command).expect("checked");
        self.accepted.remove(command);
        if record.payload.is_some() {
            self.unexecuted -= 1;
        }
        for key in &record.keys {
            let Some(state) = self.keys.get_mut(key) else {
                continue;
            };
            state.log.remove(command);
            let tails: Vec<CommandId> =
                state.last.into_iter().chain(state.also.drain(..)).collect();
            let mut repaired: Vec<CommandId> = Vec::new();
            for tail in tails {
                if tail == *command {
                    for dep in &record.deps {
                        let known = self.records.contains_key(dep) || self.history.contains(dep);
                        if known && !repaired.contains(dep) {
                            repaired.push(*dep);
                        }
                    }
                } else if !repaired.contains(&tail) {
                    repaired.push(tail);
                }
            }
            state.last = repaired.first().copied();
            state.also = repaired.into_iter().skip(1).collect();
        }
        true
    }

    /// Retire every executed record, and say how many went.
    ///
    /// This is the only thing that ever makes room. Nothing unresolved is
    /// touched: a record in START, PRE-ACCEPT, ACCEPT or COMMIT is work
    /// this replica still owes, and evicting one to serve a newer command
    /// would lose an obligation rather than shed load.
    ///
    /// A live record that depended on a retired one keeps seeing it as
    /// executed through the tombstone [`CommandTable::retire`] leaves, and
    /// the tombstone goes with the last record that referenced it, so the
    /// bookkeeping stays bounded by the live set rather than by history.
    ///
    /// They go in the order they executed. The recency window a report
    /// names ([`CommandTable::forgotten`]) counts retirements, and a
    /// replica refuses a candidate only once it has executed a table's
    /// capacity of commands past it: retired in identity order, a burst
    /// of reclaimed records pushed a command executed a moment before out
    /// of that window, a report left it out while a candidate still held
    /// it undecided, and the candidate re-proposed a command this replica
    /// had executed (task-d33, protocol_sim row 3, three voters, seed 22).
    pub fn reclaim(&mut self) -> usize {
        let records = &self.records;
        let executed_now =
            |c: &CommandId| records.get(c).is_some_and(|r| r.phase == Phase::Executed);
        let mut executed: Vec<CommandId> = self
            .unretired
            .iter()
            .copied()
            .filter(|c| executed_now(c))
            .collect();
        // A record restored as executed carries no order of its own; its
        // rows are the only evidence left, and they go last.
        let ordered: BTreeSet<CommandId> = executed.iter().copied().collect();
        executed.extend(
            records
                .iter()
                .filter(|(c, r)| r.phase == Phase::Executed && !ordered.contains(c))
                .map(|(c, _)| *c),
        );
        let mut retired = 0;
        for command in executed {
            if self.retire(&command).is_ok() {
                retired += 1;
            }
        }
        let records = &self.records;
        self.unretired.retain(|c| records.contains_key(c));
        retired
    }

    /// Whether the table holds more than its whole capacity, the reserve
    /// included, after reclaiming what it may.
    fn at_capacity_after_reclaim(&mut self) -> bool {
        let at = |t: &Self| t.capacity.is_some_and(|c| t.records.len() > c);
        if !at(self) {
            return false;
        }
        self.reclaim();
        at(self)
    }

    /// Whether the table is full after reclaiming what it may.
    fn full_after_reclaim(&mut self) -> bool {
        if !self.full() {
            return false;
        }
        self.reclaim();
        self.full()
    }

    /// Drop the placeholder of `command`, if that is all the table holds
    /// of it (task-d20): a record with a payload is never touched.
    pub fn forget_placeholder(&mut self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) if r.payload.is_none() && r.phase == Phase::Start => {
                self.records.remove(command);
                true
            }
            _ => false,
        }
    }

    /// Create a placeholder for a command known by identity only (leader
    /// evidence arrived before the payload). Idempotent; never changes an
    /// initialized record. Refused under backpressure.
    pub fn expect(&mut self, command: CommandId) -> Result<(), InitError> {
        if self.records.contains_key(&command) {
            return Ok(());
        }
        if self.full_after_reclaim() {
            return Err(InitError::Backpressure);
        }
        self.raise(command);
        self.records.insert(
            command,
            CommandRecord {
                phase: Phase::Start,
                deps: Vec::new(),
                keys: Vec::new(),
                payload: None,
                paths: Vec::new(),
                synced_seq: None,
                path: crate::graph::empty_path(),
            },
        );
        Ok(())
    }

    /// Bind the payload, compute the local dependencies and path digests
    /// from the conflict index and publish the command in the index,
    /// atomically. A repeated initialization with the same payload is
    /// `AlreadyInitialized` and changes nothing.
    pub fn initialize(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, Room::Admission)
    }

    /// [`CommandTable::initialize`] past the table's capacity (task-d09).
    ///
    /// For recovery work: a command a Sync selected, or one a catch-up
    /// page pulls, which the largest Sync and the largest page bound. The
    /// caller vouches for that; the table cannot tell.
    pub fn initialize_beyond_capacity(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, Room::Unbounded)
    }

    /// [`CommandTable::initialize`] into the recovery reserve, and one
    /// record past the capacity (task-d71).
    ///
    /// For a command whose turn has come (task-d09): a table full for new
    /// admission holds later commands, none of which can be adopted before
    /// it, and refused it would hold them out for ever. Each such command
    /// is adopted at once and executes before everything admitted ahead of
    /// it, so its execution makes the room for the next; one record past
    /// the capacity lets one in when recovery work filled the table. Let in
    /// whenever its turn came, the chain of them was bounded only by the
    /// held proposals, eight tables' worth (protocol_sim row 3, five voters,
    /// seed 158).
    pub fn initialize_in_reserve(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, Room::Reserve)
    }

    /// [`CommandTable::initialize_beyond_capacity`] for a command catch-up
    /// installs already decided (task-d67): its key's latest moves to it,
    /// and its path logs do not take it. The paths it returns are the
    /// heads it was installed at, which the decision's own replace.
    pub fn initialize_installed(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, Room::Installed)
    }

    /// [`CommandTable::initialize`] for a relayed command (task-d102,
    /// task-d100's step B): its payload arrived with the leader's
    /// proposal, and the follower adopts the leader's order at once, so
    /// the command is never pre-accepted here. Its key's latest moves to
    /// it, so the next command this replica pre-accepts on the key
    /// follows it, and its path logs don't take it: its adoption
    /// synchronizes it from outside the suffix. The record is at
    /// PRE-ACCEPT in memory only until that adoption, which writes it.
    pub fn initialize_relayed(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
        room: RelayRoom,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, Room::Relayed(room))
    }

    fn initialize_bounded(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
        room: Room,
    ) -> Result<Initialized, InitError> {
        match self.records.get(&command) {
            Some(existing) if existing.payload.is_some() => {
                return Err(if existing.payload == Some(payload) {
                    InitError::AlreadyInitialized
                } else {
                    InitError::PayloadConflict
                });
            }
            Some(_) => {}
            None => {
                let refused = match room {
                    Room::Admission | Room::Relayed(RelayRoom::Admission) => {
                        self.full_after_reclaim()
                    }
                    Room::Reserve | Room::Relayed(RelayRoom::Reserve) => {
                        self.at_capacity_after_reclaim()
                    }
                    Room::Unbounded | Room::Installed | Room::Relayed(RelayRoom::Unbounded) => {
                        false
                    }
                };
                if refused {
                    return Err(InitError::Backpressure);
                }
            }
        }
        let mut deps = Vec::new();
        let mut paths = Vec::with_capacity(keys.len());
        for key in &keys {
            let state = self.keys.entry(key.clone()).or_default();
            for tail in state.last.into_iter().chain(state.also.drain(..)) {
                if tail != command && !deps.contains(&tail) {
                    deps.push(tail);
                }
            }
            state.last = Some(command);
            let digest = if matches!(room, Room::Installed | Room::Relayed(_)) {
                state.log.install(command)
            } else {
                state.log.append(command)
            };
            paths.push((key.clone(), digest));
        }
        let path = combined_path(&paths);
        self.raise(command);
        // A record with its payload here was refused above: this one is
        // new, or a placeholder taking its payload. A placeholder at
        // COMMIT, which only a restore holds, starts again at PRE-ACCEPT
        // like any other, so its payload never makes it ready here.
        self.unexecuted += 1;
        self.records.insert(
            command,
            CommandRecord {
                phase: Phase::PreAccept,
                deps: deps.clone(),
                keys,
                payload: Some(payload),
                paths: paths.clone(),
                synced_seq: None,
                path,
            },
        );
        Ok(Initialized {
            deps,
            paths,
            path,
            payload,
        })
    }

    /// Bind `payload` in place of the admission a command was initialized
    /// under, while nothing has been accepted over it (task-d09).
    ///
    /// For a follower that took its own submission under other attested
    /// facts than the ones the leader proposed: every presentation of a
    /// command mints its own admission receipt, so a submitter that
    /// presents again after a lost link reaches the voters under facts the
    /// leader never saw. At PRE-ACCEPT the record holds only this
    /// replica's local order, which adoption replaces, and its fast
    /// acknowledgement under the other facts is one no quorum counts:
    /// every learning predicate needs the leader's proposal, and a vote
    /// set counts nothing under other facts than the ones it bound.
    /// At ACCEPT the record's facts are what it acknowledged, but an
    /// acknowledgement is not a decision: a selection that names other
    /// facts for the command rebinds it too, since a decision has one
    /// digest and the selection names it (task-d14). A committed or
    /// executed record is never rebound. Returns whether the record was
    /// rebound.
    pub fn rebind(&mut self, command: &CommandId, payload: Digest32) -> bool {
        match self.records.get_mut(command) {
            Some(record) if record.payload.is_some() && record.phase <= Phase::Accept => {
                record.payload = Some(payload);
                self.raise(*command);
                true
            }
            _ => false,
        }
    }

    /// Take back an acceptance of an earlier ballot that a Sync did not
    /// carry: the record returns to PRE-ACCEPT, keeping its payload and
    /// dependencies, which at PRE-ACCEPT decide nothing and which adoption
    /// replaces (task-d11). A pre-acceptance loses its path the same way
    /// when it was no vote in the ballot a report will label it with
    /// (task-d74). A commit is a decision and stays.
    /// Returns whether the record was demoted.
    ///
    /// The path goes too ([`crate::graph::demoted_path`]): it was evidence
    /// about the earlier ballot, and a report labels the record with the
    /// synchronized one, so kept it would let the next selection's
    /// fast-path analysis take the old order as the new ballot's.
    pub fn demote(&mut self, command: &CommandId) -> bool {
        match self.records.get_mut(command) {
            Some(record)
                if record.payload.is_some()
                    && matches!(record.phase, Phase::PreAccept | Phase::Accept) =>
            {
                record.demote();
                self.accepted.remove(command);
                true
            }
            _ => false,
        }
    }

    /// The path log of `key`, if any command touched it.
    pub fn log(&self, key: &[u8]) -> Option<&PathLog> {
        self.keys.get(key).map(|k| &k.log)
    }

    /// The pre-acceptances in this replica's path logs the leader has not
    /// ordered (task-d62): how many, pending or set aside, and those set
    /// aside (task-d67), whose leader ordered a later command past them.
    /// Only undecided ones count: a set-aside command decided since holds
    /// a decided order. A walk over every key's log, for a reading, not a
    /// turn.
    pub fn unordered(&self) -> (usize, BTreeSet<CommandId>) {
        let mut pending = BTreeSet::new();
        let mut set_aside = BTreeSet::new();
        for state in self.keys.values() {
            pending.extend(state.log.pending().iter().copied());
            set_aside.extend(
                state
                    .log
                    .set_aside_commands()
                    .iter()
                    .filter(|c| self.phase_of(c).is_some_and(|p| p < Phase::Commit))
                    .copied(),
            );
        }
        pending.extend(set_aside.iter().copied());
        (pending.len(), set_aside)
    }

    /// How many commands this replica's path logs hold pending, summed
    /// over keys (task-d68). A leader synchronizes each of its proposals
    /// as it makes it, so its own suffix stays empty.
    pub fn pending_in_logs(&self) -> usize {
        self.keys
            .values()
            .map(|state| state.log.pending().len())
            .sum()
    }

    /// The leader ordered `command` at `seqnum` with these per-key path
    /// digests: align this replica's logs so later commands' paths follow
    /// the leader's order (prototype `recordLeaderHash`/`updateLogs`).
    ///
    /// `numbered_in` is the ballot of a proposal this replica adopts, which
    /// is the ballot it holds; a Sync's entry passes none, since its number
    /// is of the ballot it was ordered in, and it never moves a log's
    /// position (task-d68, [`PathLog::sync`]).
    pub fn record_leader_path(
        &mut self,
        command: CommandId,
        seqnum: u64,
        numbered_in: Option<Ballot>,
        paths: &[(Vec<u8>, Digest32)],
    ) {
        let position = numbered_in.map(|ballot| Position {
            ballot,
            seq: seqnum,
        });
        // Initialized, the command was appended to its logs or installed
        // decided; otherwise its synchronization waits for the append.
        let initialized = self
            .records
            .get(&command)
            .is_some_and(|r| r.payload.is_some());
        for (key, digest) in paths {
            let log = &mut self.keys.entry(key.clone()).or_default().log;
            if initialized {
                log.sync(command, position, *digest);
            } else {
                log.hold(command, position, *digest);
            }
        }
        // Record the synchronized anchors so the durable row written when
        // the order is adopted carries them: a restored log then resumes
        // where the live one stands.
        if let Some(record) = self.records.get_mut(&command)
            && record.synced_seq.is_none_or(|s| seqnum >= s)
        {
            record.synced_seq = Some(seqnum);
            for (key, digest) in paths {
                match record.paths.iter_mut().find(|(k, _)| k == key) {
                    Some(entry) => entry.1 = *digest,
                    None => record.paths.push((key.clone(), *digest)),
                }
            }
        }
    }

    /// A leader's own proposal of `command`, numbered `seqnum` in `ballot`,
    /// synchronizes its own logs as it is made (task-d68): the head is
    /// unchanged, the suffix stays empty, and a deposed leader carries no
    /// suffix into its follower role. The record is not touched.
    pub fn synchronize_own(&mut self, command: CommandId, ballot: Ballot, seqnum: u64) {
        let Some(record) = self.records.get(&command) else {
            return;
        };
        let position = Some(Position {
            ballot,
            seq: seqnum,
        });
        for (key, digest) in &record.paths {
            if let Some(state) = self.keys.get_mut(key) {
                state.log.sync(command, position, *digest);
            }
        }
    }

    /// Current path head of a key (evidence the next command would carry).
    pub fn path_head(&self, key: &[u8]) -> Digest32 {
        self.keys
            .get(key)
            .map_or_else(crate::graph::empty_path, |k| k.log.head())
    }

    /// The record, placeholder included.
    pub fn record(&self, command: &CommandId) -> Option<&CommandRecord> {
        self.records.get(command)
    }

    /// Phase of an initialized command; a placeholder reports none. A
    /// command this replica executed and retired reports `Executed`,
    /// however long ago it was retired.
    pub fn phase_of(&self, command: &CommandId) -> Option<Phase> {
        match self.records.get(command) {
            Some(r) => r.payload.is_some().then_some(r.phase),
            None => self.history.contains(command).then_some(Phase::Executed),
        }
    }

    /// Conflicting commands for `keys` as the index sees them now.
    pub fn conflicts(&self, keys: &[Vec<u8>]) -> Vec<CommandId> {
        let mut out = Vec::new();
        for key in keys {
            let Some(state) = self.keys.get(key) else {
                continue;
            };
            for tail in state.last.iter().chain(&state.also) {
                if !out.contains(tail) {
                    out.push(*tail);
                }
            }
        }
        out
    }

    /// Adopt the leader's order for an initialized command (ACCEPT), under
    /// the source guard.
    ///
    /// Phases only advance: a delayed or duplicate ACCEPT for a command
    /// already committed or executed is idempotent and changes neither
    /// the phase nor the dependencies the later phase was reached with.
    pub fn accept(
        &mut self,
        command: CommandId,
        deps: Vec<CommandId>,
    ) -> Result<(), GuardViolation> {
        if self.phase_of(&command).is_some_and(|p| p > Phase::Accept) {
            return Ok(());
        }
        guard_accept(&deps, |c| self.phase_of(c))?;
        let record = self.initialized_mut(&command)?;
        record.deps = deps;
        record.phase = Phase::Accept;
        self.accepted.insert(command);
        self.raise(command);
        Ok(())
    }

    /// The commands ready to execute, in identity order (task-d107): at
    /// COMMIT with their payload, every dependency executed. The next
    /// command to execute is among them. Costs the ready records, not
    /// the ones blocked behind a dependency.
    pub fn ready(&self) -> impl Iterator<Item = &CommandId> {
        debug_assert!(
            self.records
                .iter()
                .filter(|(_, r)| r.phase == Phase::Commit && r.payload.is_some())
                .filter(|(_, r)| guard_execute(&r.deps, |d| self.phase_of(d)).is_ok())
                .map(|(c, _)| c)
                .eq(self.ready.iter()),
            "the ready set is not exactly the records the full walk finds ready"
        );
        self.ready.iter().inspect(|_| {
            #[cfg(test)]
            self.examined.set(self.examined.get() + 1);
        })
    }

    /// How many records are at COMMIT, placeholders included: decided
    /// here and not executed (#236 review). One walk of the records.
    pub fn committed_records(&self) -> usize {
        self.records
            .values()
            .filter(|r| r.phase == Phase::Commit)
            .count()
    }

    /// Whether any record holds its payload below EXECUTED (task-d107).
    pub fn holds_unexecuted(&self) -> bool {
        self.unexecuted_records() > 0
    }

    /// How many records hold their payload below EXECUTED (task-d107).
    pub fn unexecuted_records(&self) -> usize {
        debug_assert_eq!(
            self.records
                .values()
                .filter(|r| r.payload.is_some() && r.phase < Phase::Executed)
                .count(),
            self.unexecuted,
            "the unexecuted count is not the records below EXECUTED"
        );
        self.unexecuted
    }

    /// The table's size and what holds back its oldest unexecuted record
    /// (task-d25, #98): read once a metrics line, at the cost of one walk
    /// of the records.
    ///
    /// The oldest is the record below EXECUTED, its payload held or not,
    /// that is first in `order` (a leader's proposal sequence number, a
    /// follower's adoption), then by identity among those it has none for.
    /// A table full of commands that cannot execute names, here, the one
    /// they are all behind.
    pub fn waits(&self, order: impl Fn(&CommandId) -> Option<u64>) -> TableWaits {
        // A minimum over a total key (the identity breaks every tie):
        // the slab's order cannot change it.
        let oldest = self
            .records
            .unordered()
            .filter(|(_, r)| r.phase < Phase::Executed)
            .min_by_key(|(c, _)| (order(c).map_or((1, 0), |s| (0, s)), **c))
            .map(|(command, record)| {
                let wait = if record.payload.is_none() {
                    TableWait::Payload
                } else if record.phase < Phase::Commit {
                    TableWait::Uncommitted(record.phase)
                } else if self.ready.contains(command) {
                    TableWait::Ready
                } else {
                    match record
                        .deps
                        .iter()
                        .map(|d| self.phase_of(d))
                        .find(|p| *p != Some(Phase::Executed))
                    {
                        Some(phase) => TableWait::Dependency(phase),
                        None => TableWait::Ready,
                    }
                };
                (*command, wait)
            });
        TableWaits {
            records: self.records.len(),
            capacity: self.capacity,
            unexecuted: self.unexecuted,
            ready: self.ready.len(),
            oldest,
        }
    }

    /// Records the next command's choice has examined, since the last
    /// call (task-d107).
    #[cfg(test)]
    pub(crate) fn take_examined(&self) -> u64 {
        self.examined.replace(0)
    }

    /// Find `command` ready, or waiting on its first dependency not
    /// executed (task-d107). Nothing for a record not at COMMIT with its
    /// payload: a record reaches COMMIT through [`CommandTable::commit`]
    /// or [`CommandTable::restore`], which examine it.
    fn examine(&mut self, command: CommandId) {
        let Some(record) = self.records.get(&command) else {
            return;
        };
        if record.phase != Phase::Commit || record.payload.is_none() {
            return;
        }
        let blocker = record
            .deps
            .iter()
            .find(|d| self.phase_of(d) != Some(Phase::Executed))
            .copied();
        match blocker {
            Some(dep) => self.waiting.entry(dep).or_default().push(command),
            None => {
                self.ready.insert(command);
            }
        }
    }

    /// `command` executed: it is no longer ready, and what waited on it
    /// is examined again (task-d107).
    fn executed_now(&mut self, command: &CommandId) {
        self.ready.remove(command);
        if let Some(waiters) = self.waiting.remove(command) {
            for waiter in waiters {
                self.examine(waiter);
            }
        }
    }

    /// The commands at ACCEPT, in identity order (task-d46): those the
    /// learner can commit. Costs what is in flight, not the history.
    pub fn in_accept(&mut self) -> Vec<CommandId> {
        // Kept exact where a record leaves ACCEPT (commit, execute,
        // restore_executed, demote, release), so a pass takes the set
        // as it stands rather than checking every member against the
        // records: that check was most of a learning pass under load,
        // since the learner asks on every vote and storage event
        // (task-d60, step 4).
        debug_assert!(
            {
                let expected: BTreeSet<&CommandId> = self
                    .records
                    .iter()
                    .filter(|(_, r)| r.phase == Phase::Accept)
                    .map(|(c, _)| c)
                    .collect();
                let actual: BTreeSet<&CommandId> = self.accepted.iter().collect();
                expected == actual
            },
            "the learner's set is not exactly the records at ACCEPT"
        );
        let mut out: Vec<CommandId> = self.accepted.iter().copied().collect();
        out.sort();
        out
    }

    /// Make `command` the latest command on `key`: the next command
    /// initialized on the key depends on it.
    ///
    /// The latest command on a key is the tail of the order, the command
    /// no other command of the key depends on ([`CommandTable::restore`]
    /// rebuilds it that way). `initialize` moves it on every payload,
    /// which on a leader is its own proposal order and on a follower is
    /// arrival order. A follower that wins an election re-proposes the
    /// recovered order without initializing anything, so its latest is
    /// still whatever payload reached it last, possibly a command in the
    /// middle of that order. The new leader anchors the recovered tail
    /// here, before its first fresh proposal (task-d06).
    ///
    /// The path log is re-anchored with it ([`PathLog::anchored`]). Left
    /// as it was, it digested this replica's own appends, which need not
    /// pass through the tails: the next command's path then named another
    /// history than its dependencies, and a follower whose appends were
    /// the same reached that path over a record the leader's order had
    /// replaced (task-d34, F7: protocol_sim row 10, three voters, seed 52).
    pub fn anchor(&mut self, key: &[u8], command: CommandId) {
        self.anchor_all(key, &[command]);
    }

    /// [`CommandTable::anchor`] at several commands: the next command
    /// initialized on the key depends on all of them (task-d12). For a new
    /// leader that cannot tell which of its committed tails is the last:
    /// depending on every one of them follows whichever it is.
    pub fn anchor_all(&mut self, key: &[u8], tails: &[CommandId]) {
        let state = self.keys.entry(key.to_vec()).or_default();
        state.last = tails.first().copied();
        state.also = tails.iter().skip(1).copied().collect();
        state.log = PathLog::anchored(tails);
    }

    /// Adopt the leader's order and path evidence for a command
    /// ([`CommandTable::accept`] plus the evidence the proposal or Sync
    /// entry carried): from then on the record reports the leader's path,
    /// which a later recovery compares fast-set evidence against.
    pub fn adopt(
        &mut self,
        command: CommandId,
        deps: Vec<CommandId>,
        paths: Option<&[(Vec<u8>, Digest32)]>,
        path: Digest32,
    ) -> Result<(), GuardViolation> {
        self.accept(command, deps)?;
        let record = self.initialized_mut(&command)?;
        if let Some(paths) = paths {
            record.paths = paths.to_vec();
        }
        record.path = path;
        Ok(())
    }

    /// Whether [`CommandTable::accept`] of `command` under `deps` would
    /// take: the record is past ACCEPT, or every dependency is accepted
    /// here. Read before a replacement that only the acceptance after it
    /// makes durable (task-d121, #327 review A3): a nothing taken over facts
    /// in memory, with the acceptance then refused, has no row written for
    /// it, and writing one would record an acceptance no ballot made.
    pub fn accepts(&self, command: &CommandId, deps: &[CommandId]) -> bool {
        self.phase_of(command).is_some_and(|p| p > Phase::Accept)
            || guard_accept(deps, |c| self.phase_of(c)).is_ok()
    }

    /// Mark a learned command (COMMIT), under the source guard. Idempotent
    /// for a command already committed or executed.
    pub fn commit(&mut self, command: CommandId) -> Result<(), GuardViolation> {
        let record = self.initialized(&command)?;
        if record.phase >= Phase::Commit {
            return Ok(());
        }
        let deps = record.deps.clone();
        guard_commit(&deps, |c| self.phase_of(c))?;
        self.initialized_mut(&command)?.phase = Phase::Commit;
        self.accepted.remove(&command);
        self.examine(command);
        self.raise(command);
        Ok(())
    }

    /// [`CommandTable::commit`] for a learning pass, whose candidates come
    /// from [`CommandTable::in_accept`]: commits `command` only if its
    /// record is at ACCEPT now, and says whether it did. The set is kept
    /// exact and checked against the records in debug builds; this keeps
    /// a release build from committing a record below ACCEPT should it
    /// ever go stale, for one lookup a candidate the votes have already
    /// learned rather than one a member (task-d60, step 4; #185 review).
    pub fn commit_accepted(&mut self, command: CommandId) -> bool {
        let at_accept = self
            .records
            .get(&command)
            .is_some_and(|r| r.phase == Phase::Accept);
        debug_assert!(at_accept, "a learning candidate is not at ACCEPT");
        at_accept && self.commit(command).is_ok()
    }

    /// Mark an executed command, under the source guard. Idempotent for a
    /// command already executed.
    pub fn execute(&mut self, command: CommandId) -> Result<(), GuardViolation> {
        let record = self.initialized(&command)?;
        if record.phase >= Phase::Executed {
            return Ok(());
        }
        let deps = record.deps.clone();
        guard_execute(&deps, |c| self.phase_of(c))?;
        self.initialized_mut(&command)?.phase = Phase::Executed;
        self.accepted.remove(&command);
        self.unexecuted -= 1;
        self.executed_now(&command);
        self.last_executed = Some(command);
        self.note_execution(command);
        self.unretired.push_back(command);
        self.raise(command);
        Ok(())
    }

    fn note_execution(&mut self, command: CommandId) {
        let next = self.execution_order.len() as u64;
        self.execution_order.entry(command).or_insert(next);
    }

    /// Count an execution as durable only once its owner says it is
    /// ([`CommandTable::executions_durable_except`], task-d90). Every
    /// execution noted so far counts as durable: a table restored from
    /// rows holds only executions its journal already has.
    pub fn track_execution_durability(&mut self) {
        if self.durable_executions.is_none() {
            self.durable_executions = Some(self.execution_order.len() as u64);
        }
    }

    /// Every execution noted is durable but the last `undurable`
    /// (task-d90). A durable execution stays durable: a smaller count
    /// than one already noted moves nothing. Nothing without tracking.
    pub fn executions_durable_except(&mut self, undurable: u64) {
        let noted = self.execution_order.len() as u64;
        if let Some(durable) = self.durable_executions.as_mut() {
            *durable = (*durable).max(noted.saturating_sub(undurable));
        }
        debug_assert!(
            self.executed_over_failed
                .iter()
                .all(|c| !self.execution_durable(c)),
            "an execution went durable over a row whose batch failed (task-d124): {:?}",
            self.executed_over_failed
                .iter()
                .filter(|c| self.execution_durable(c))
                .collect::<Vec<_>>()
        );
    }

    /// The batch that wrote `command`'s newest row failed (task-d124):
    /// if this replica has executed it and the execution is not yet
    /// durable, that execution is over a row the journal does not hold,
    /// and must never be counted durable until a batch writes the row
    /// again ([`CommandTable::row_written`]). Kept with debug assertions
    /// only, for the check in [`CommandTable::executions_durable_except`].
    pub fn row_failed(&mut self, command: CommandId) {
        if cfg!(debug_assertions) && self.execution_undurable(&command) {
            self.executed_over_failed.insert(command);
        }
    }

    /// A batch writing a row of `command` is durable: an execution of it
    /// is over a row the journal holds again (task-d124).
    pub fn row_written(&mut self, command: &CommandId) {
        self.executed_over_failed.remove(command);
    }

    /// Whether any execution here is over a row whose batch failed and
    /// was not written again (task-d124).
    pub fn executed_over_failed_any(&self) -> bool {
        !self.executed_over_failed.is_empty()
    }

    /// Whether this replica executed `command` and its runtime has not
    /// yet said the execution is durable (task-d90).
    fn execution_undurable(&self, command: &CommandId) -> bool {
        self.execution_order
            .get(command)
            .is_some_and(|k| *k >= self.durable_executions())
    }

    /// Whether this replica executed `command` and the execution is
    /// counted durable (task-d90).
    fn execution_durable(&self, command: &CommandId) -> bool {
        self.execution_order
            .get(command)
            .is_some_and(|k| *k < self.durable_executions())
    }

    /// How many executions are durable: all of them without tracking.
    fn durable_executions(&self) -> u64 {
        self.durable_executions
            .unwrap_or(self.execution_order.len() as u64)
    }

    /// Whether this replica executed `first` before `then` (task-d71).
    pub fn executed_before(&self, first: &CommandId, then: &CommandId) -> bool {
        match (
            self.execution_order.get(first),
            self.execution_order.get(then),
        ) {
            (Some(a), Some(b)) => a < b,
            _ => false,
        }
    }

    /// The command this replica executed last, if it remembers one.
    pub const fn last_executed(&self) -> Option<CommandId> {
        self.last_executed
    }

    /// The last commands on `key` this replica has committed and not yet
    /// executed: the committed records no other committed record of the
    /// key depends on (task-d12).
    ///
    /// Execution follows the dependencies, so every such command comes
    /// after [`CommandTable::last_executed`] in the key's order, and a
    /// command that must follow everything this replica holds decided
    /// follows these. There is one unless the replica lacks a command
    /// between two committed ones: then both look last, and nothing here
    /// says which one is, so a command that follows every one of them is
    /// the only safe successor.
    pub fn committed_tails(&self, key: &[u8]) -> Vec<CommandId> {
        let committed: Vec<(&CommandId, &CommandRecord)> = self
            .records
            .iter()
            .filter(|(_, r)| r.phase == Phase::Commit && r.keys.iter().any(|k| k == key))
            .collect();
        let depended: BTreeSet<CommandId> = committed
            .iter()
            .flat_map(|(_, r)| r.deps.iter().copied())
            .collect();
        committed
            .into_iter()
            .map(|(c, _)| *c)
            .filter(|c| !depended.contains(c))
            .collect()
    }

    /// Mark a command executed from durable evidence (its executed identity
    /// row) without consulting the guards: the materializer already applied
    /// it at its position.
    ///
    /// A command with no record here is one whose rows are gone (a trimmed
    /// prefix): it is remembered as executed, which is all there is left
    /// to say about it. So is one the table holds only a placeholder of:
    /// a durable Sync row names it and no row of its own is left. A
    /// catch-up window that ran a command with no decided record made one
    /// (#303), and no window does now (seed 73), but the execution row is
    /// the evidence whatever made the placeholder. Kept, the placeholder
    /// hid the execution -- `phase_of` answered none -- and a selection
    /// that named the command asked its payload for ever, since taking the
    /// payload of a command executed here initializes nothing.
    pub fn restore_executed(&mut self, command: &CommandId) {
        self.last_executed = Some(*command);
        self.note_execution(*command);
        self.raise(*command);
        match self.records.get_mut(command) {
            Some(r) if r.payload.is_some() => {
                if r.phase != Phase::Executed {
                    r.phase = Phase::Executed;
                    self.accepted.remove(command);
                    self.unexecuted -= 1;
                    self.unretired.push_back(*command);
                }
            }
            Some(r) if r.phase == Phase::Start => {
                self.records.remove(command);
                self.history.insert(*command);
            }
            Some(_) => {}
            None => {
                self.history.insert(*command);
            }
        }
        self.executed_now(command);
    }

    /// Forget an executed command. Unresolved acceptance is never deleted
    /// for capacity. What the table keeps is a tombstone saying that it
    /// executed, so the guards can still answer for it.
    ///
    /// The conflict index keeps naming it where it is a key's latest
    /// command. It used to stop: an executed command's effects are
    /// complete, so it seemed to need no successor ordered after it. That
    /// holds on the replica that executed it and nowhere else. The table
    /// reclaims exactly when it is full, before it computes the next
    /// command's dependencies, so the first command a full leader proposed
    /// named no dependency at all. A follower still behind it -- a payload
    /// missing, its own table full -- found that command ready, with
    /// nothing ordering it after the backlog, and executed it first: the
    /// same committed set in two orders, and a frontend on that follower
    /// answering from a state the leader never had. Named, the retired
    /// command costs a replica that already executed it nothing (the
    /// tombstone answers EXECUTED) and costs a lagging one the wait until
    /// it has executed it, which is the order every replica must keep.
    ///
    /// The tombstone is unconditional, and that is the point. A
    /// dependency is named by whoever holds the evidence, and not all of
    /// that evidence is in this table: a follower holds the leader's
    /// proposals until their payloads arrive, and the dependency such a
    /// proposal names lives in the proposal, not in any record here. A
    /// table that tombstoned only what a live record already depends on
    /// would drop exactly the command the next proposal is about to name,
    /// and the guard would then read "unknown" for a command this replica
    /// executed itself -- a proposal that can never be adopted, with
    /// every later command waiting behind it for ever.
    ///
    /// What bounds the memory is recency, not reference counting: the
    /// oldest tombstone goes once there are more of them than the table
    /// has room for records -- except one that is still some key's latest
    /// command, which the next proposal on that key will name, and which
    /// the guards must go on answering for. There is at most one of those
    /// per key. A leader names as a dependency only a command live in its
    /// own table or its key's latest, so a replica that remembers its last
    /// `capacity` retirements and every key's latest remembers every
    /// command a leader can still name. An unbounded table keeps them all,
    /// which is what unbounded means.
    pub fn retire(&mut self, command: &CommandId) -> Result<(), RetireError> {
        let (keys, nothing) = match self.records.get(command) {
            None => return Err(RetireError::Unknown),
            Some(r) if r.phase != Phase::Executed => {
                return Err(RetireError::NotExecuted(r.phase));
            }
            Some(r) => (r.keys.clone(), r.is_nothing()),
        };
        self.records.remove(command);
        // Reclaiming retires from the front and catch-up right after
        // executing, from the back; anything else is a scan of records
        // executed and not retired, which the table's capacity bounds.
        if self.unretired.front() == Some(command) {
            self.unretired.pop_front();
        } else if self.unretired.back() == Some(command) {
            self.unretired.pop_back();
        } else if let Some(i) = self.unretired.iter().position(|c| c == command) {
            self.unretired.remove(i);
        }
        self.raise(*command);
        for key in &keys {
            if let Some(state) = self.keys.get_mut(key) {
                state.log.forget(command);
            }
        }
        self.history.insert(*command);
        if nothing {
            self.nothing_retired.insert(*command);
        }
        if self.executed.insert(*command) {
            self.retired.push_back(*command);
        }
        if let Some(bound) = self.capacity
            && self.recent_set.insert(*command)
        {
            self.recent.push_back(*command);
            while self.recent.len() > bound {
                if let Some(oldest) = self.recent.pop_front() {
                    self.recent_set.remove(&oldest);
                }
            }
        }
        if let Some(bound) = self.capacity {
            let mut latest = Vec::new();
            while self.retired.len() > bound {
                let Some(oldest) = self.retired.pop_front() else {
                    break;
                };
                if self
                    .keys
                    .values()
                    .any(|k| k.last == Some(oldest) || k.also.contains(&oldest))
                {
                    latest.push(oldest);
                } else {
                    self.executed.remove(&oldest);
                }
            }
            // Kept, and kept in the queue, so each goes in its turn once a
            // newer command has taken its key.
            for command in latest.into_iter().rev() {
                self.retired.push_front(command);
            }
        }
        Ok(())
    }

    /// `command` is history here, executed as a decided nothing: its
    /// executed row says so, and its dependency row is gone (#328's item
    /// 6). A restart reads it there, so the tombstone outlasts the row the
    /// retirement wrote it from. Nothing for a command that is not
    /// history: a live record answers for itself.
    pub fn restore_retired_nothing(&mut self, command: &CommandId) {
        if self.retired(command) {
            self.nothing_retired.insert(*command);
        }
    }

    /// Commands this replica executed and retired, and still remembers
    /// having executed.
    pub fn tombstones(&self) -> &DigestSet<CommandId> {
        &self.executed
    }

    /// Whether this replica executed `command` and retired its record,
    /// forgotten or still inside the window (task-d33). A command it
    /// retired is history here whatever else it holds: a submission of it
    /// again is a duplicate, never new work, even when no retry-key
    /// binding says so any more.
    pub fn retired(&self, command: &CommandId) -> bool {
        !self.records.contains_key(command) && self.history.contains(command)
    }

    /// Whether `command` is decided here as nothing (task-d121, #325): its
    /// record a nothing at COMMIT or executed, or retired as one. At a
    /// leader, COMMIT is its count of a slow quorum; at a follower, the
    /// commit frontier, a Sync entry at COMMIT or a catch-up decided
    /// record. An acceptance is not a decision, whoever's it is.
    pub fn decided_nothing(&self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) => r.is_nothing() && r.phase >= Phase::Commit,
            None => self.history.contains(command) && self.nothing_retired.contains(command),
        }
    }

    /// Whether `command`'s record here is a nothing below COMMIT
    /// (task-d121): accepted or demoted, and not decided. A later ballot
    /// can still recover the command's payload and commit it.
    pub fn undecided_nothing(&self, command: &CommandId) -> bool {
        self.records
            .get(command)
            .is_some_and(|r| r.is_nothing() && r.phase < Phase::Commit)
    }

    /// Whether this replica executed `command` and retired it longer ago
    /// than its last `capacity` retirements (task-d05).
    ///
    /// Such a command is history. Every voter that reports it has
    /// executed it, and a recovery report, a Sync and the payloads a
    /// replica serves leave it out; a voter that has not executed it by
    /// then is further behind than recovery carries anyone, and catches
    /// up another way. It may still be a key's latest command, kept as a
    /// tombstone for the guards: that answers for it when a proposal
    /// names it, and needs nothing of the report. An unbounded table
    /// keeps every tombstone, and forgets only what it never held a
    /// record of.
    ///
    /// A bounded table also waits until it has executed a table's
    /// capacity of commands past it (#169 review). The window counts
    /// retirements, and a voter refuses a candidate only once it has
    /// executed that many past the candidate (task-d10): a command retired
    /// before others it executed ahead of went out of the window early,
    /// and a candidate the voter still promised could be one that never
    /// executed it. Counted in executions too, a voter that forgot a
    /// command refuses every candidate that has not executed it, which is
    /// what a selection asks of its own candidate (task-d77). A command
    /// with no ordinal executed before this boot's first, and the count
    /// is the window alone, as before.
    ///
    /// Both the command's own execution and those counted past it are
    /// durable ones (task-d90): what this replica forgets is a function
    /// of its journal, not of what it executed in memory, which a crash
    /// takes back.
    pub fn forgotten(&self, command: &CommandId) -> bool {
        let durable = self.durable_executions();
        self.history.contains(command)
            && self
                .execution_order
                .get(command)
                .is_none_or(|at| *at < durable)
            && match self.capacity {
                Some(bound) => {
                    !self.recent_set.contains(command)
                        && self.execution_order.get(command).is_none_or(|at| {
                            let past = durable.saturating_sub(at + 1);
                            past >= bound as u64
                        })
                }
                None => !self.executed.contains(command),
            }
    }

    /// Start an exact closure traversal from an initialized command.
    pub fn closure_start(&self, root: CommandId) -> Result<ClosureCursor, GuardViolation> {
        let record = self.initialized(&root)?;
        Ok(ClosureCursor::start(root, &record.deps))
    }

    /// Advance a traversal by at most `budget` visits; a placeholder or
    /// unknown dependency stops it as `DependencyUnknown`.
    pub fn closure_step(
        &self,
        cursor: ClosureCursor,
        budget: usize,
    ) -> Result<ClosureProgress, GuardViolation> {
        cursor
            .step(budget, |c| match self.records.get(c) {
                Some(r) => r.payload.is_some().then(|| r.deps.clone()),
                // A retired executed dependency: complete, nothing beyond it
                // is still needed for ordering. Any executed command, not
                // only one still in the tombstone window: a restart retires
                // everything it executed at once, and a record still live
                // after it can reach further back than the window
                // (task-d05).
                None => self.history.contains(c).then(Vec::new),
            })
            .map_err(|dep| GuardViolation::DependencyUnknown { dep })
    }

    /// Advance a traversal that stops at executed commands: an executed
    /// dependency is a member, and nothing beyond it is visited.
    ///
    /// This is the closure an execution still needs evidence for. Every
    /// predecessor of an executed command was established when it
    /// executed, so walking through it again proves nothing new, and the
    /// full walk (`closure_step`) visits every executed record the table
    /// still holds, up to its capacity, on every execution (task-d53). A
    /// placeholder or unknown dependency stops it as `DependencyUnknown`,
    /// as there.
    pub fn unexecuted_closure_step(
        &self,
        cursor: ClosureCursor,
        budget: usize,
    ) -> Result<ClosureProgress, GuardViolation> {
        cursor
            .step(budget, |c| match self.records.get(c) {
                Some(r) if r.payload.is_none() => None,
                Some(r) if r.phase == Phase::Executed => Some(Vec::new()),
                Some(r) => Some(r.deps.clone()),
                None => self.history.contains(c).then(Vec::new),
            })
            .map_err(|dep| GuardViolation::DependencyUnknown { dep })
    }

    fn initialized(&self, command: &CommandId) -> Result<&CommandRecord, GuardViolation> {
        self.records
            .get(command)
            .filter(|r| r.payload.is_some())
            .ok_or(GuardViolation::DependencyUnknown { dep: *command })
    }

    fn initialized_mut(
        &mut self,
        command: &CommandId,
    ) -> Result<&mut CommandRecord, GuardViolation> {
        self.records
            .get_mut(command)
            .filter(|r| r.payload.is_some())
            .ok_or(GuardViolation::DependencyUnknown { dep: *command })
    }

    /// Whether this table holds `command`'s payload, not merely its
    /// identity.
    ///
    /// The difference matters wherever a record is about to be changed.
    /// A placeholder says "a command with this identity exists and I
    /// have been told about it"; only an initialized record has the
    /// dependencies, the keys and the admission that make it a command
    /// this replica can accept an order for or execute.
    pub fn is_initialized(&self, command: &CommandId) -> bool {
        self.records
            .get(command)
            .is_some_and(|r| r.payload.is_some())
    }

    /// Number of records (placeholders included).
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// Whether the table is empty.
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    //! The ready set (task-d107): what the next command's choice looks at,
    //! counted rather than timed, with N records blocked and one ready.

    use alloc::vec;

    use coord_types::ids::ExecutionPosition;

    use super::*;
    use crate::learner::Learner;

    /// task-d128 (#403 review): the table's slab against the ordered
    /// map it replaced, over random inserts and removals. After every
    /// step its records and their order agree, every record is reached
    /// through the index, and no slot is a hole.
    #[test]
    fn the_command_slab_answers_as_the_map_did_and_stays_dense() {
        use alloc::collections::BTreeMap;
        let placeholder = |seq: u64| CommandRecord {
            phase: Phase::Start,
            deps: Vec::new(),
            keys: Vec::new(),
            payload: None,
            paths: Vec::new(),
            synced_seq: Some(seq),
            path: crate::graph::empty_path(),
        };
        let mut slab = CommandSlab::new();
        let mut map: BTreeMap<CommandId, CommandRecord> = BTreeMap::new();
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for step in 0..20_000u64 {
            let c = id((next() % 64) as u32);
            match next() % 4 {
                0 => {
                    let r = placeholder(step);
                    assert_eq!(slab.insert(c, r.clone()), map.insert(c, r), "step {step}");
                }
                1 => {
                    slab.or_insert_with(c, || placeholder(step)).synced_seq = Some(step + 1);
                    map.entry(c).or_insert_with(|| placeholder(step)).synced_seq = Some(step + 1);
                }
                _ => assert_eq!(slab.remove(&c), map.remove(&c), "step {step}"),
            }
            assert!(
                slab.iter().map(|(c, r)| (*c, r.clone())).eq(map.clone()),
                "step {step}"
            );
            assert_eq!((slab.len(), slab.index.len()), (map.len(), map.len()));
            for (at, (c, _)) in slab.slots.iter().enumerate() {
                assert_eq!(slab.index.get(c), Some(&(at as u32)), "step {step}");
            }
        }
    }

    fn id(n: u32) -> CommandId {
        let mut bytes = [0u8; 32];
        bytes[..4].copy_from_slice(&n.to_be_bytes());
        bytes[31] = 1;
        CommandId(Digest32(bytes))
    }

    fn record(phase: Phase, deps: Vec<CommandId>, payload: bool) -> CommandRecord {
        CommandRecord {
            phase,
            deps,
            keys: Vec::new(),
            payload: payload.then_some(Digest32([7; 32])),
            paths: Vec::new(),
            synced_seq: None,
            path: crate::graph::empty_path(),
        }
    }

    /// `blocked` records at COMMIT behind a root no row names, and one
    /// with nothing to wait on, which is returned with them.
    /// `in_flight` records at ACCEPT, undecided, beside
    /// [`blocked_behind_a_root`]'s `decided` (#236 review): what a
    /// follower at full load holds, most of it not yet committed.
    pub(crate) fn in_flight_beside_decided(
        in_flight: u32,
        decided: u32,
    ) -> Vec<(CommandId, CommandRecord)> {
        let (mut rows, _) = blocked_behind_a_root(decided - 1);
        let base = decided + 1;
        rows.extend(
            (base..base + in_flight).map(|n| (id(n), record(Phase::Accept, Vec::new(), true))),
        );
        rows
    }

    pub(crate) fn blocked_behind_a_root(
        blocked: u32,
    ) -> (Vec<(CommandId, CommandRecord)>, CommandId) {
        let root = id(0);
        let ready = id(1);
        let rows = (2..2 + blocked)
            .map(|n| (id(n), record(Phase::Commit, vec![root], true)))
            .chain([(ready, record(Phase::Commit, Vec::new(), true))])
            .collect();
        (rows, ready)
    }

    fn next(table: &CommandTable) -> Option<CommandId> {
        Learner::new(ExecutionPosition::ZERO).next_executable(table, |_| None)
    }

    /// N records restored at COMMIT behind a root this table has no record
    /// of, and one with nothing to wait on: a call looks at that one only,
    /// whatever N is. The full walk it replaced looked at N + 1.
    #[test]
    fn a_call_examines_the_ready_record_only_however_many_are_blocked() {
        for blocked in [10u32, 1_000, 5_000] {
            let (rows, ready) = blocked_behind_a_root(blocked);
            let table = CommandTable::restore(None, rows);
            table.take_examined();
            assert_eq!(next(&table), Some(ready));
            assert_eq!(table.take_examined(), 1, "{blocked} blocked");
            assert_eq!(table.unexecuted_records(), blocked as usize + 1);
        }
    }

    /// A placeholder restored as executed is history, not a placeholder:
    /// the execution row says the command ran here, whatever left a Sync
    /// row naming it and no row of its own (#303).
    #[test]
    fn a_placeholder_restored_as_executed_is_history() {
        let mut table = CommandTable::restore(Some(64), Vec::new());
        table.expect(id(3)).unwrap();
        // A placeholder has no phase to answer: it has bound nothing.
        assert_eq!(table.phase_of(&id(3)), None);
        assert!(table.record(&id(3)).is_some());
        table.restore_executed(&id(3));
        assert_eq!(table.phase_of(&id(3)), Some(Phase::Executed));
        assert!(table.record(&id(3)).is_none(), "the placeholder stayed");
        assert_eq!(table.undecided().count(), 0);
    }

    /// The oldest unexecuted record is the first in its owner's order,
    /// and what holds it is named: a dependency this table has no record
    /// of, then, once that is restored executed, nothing in the table.
    #[test]
    fn the_oldest_unexecuted_record_names_what_it_waits_on() {
        let (rows, ready) = blocked_behind_a_root(3);
        let mut table = CommandTable::restore(Some(64), rows);
        // The owner's order puts the blocked records first, `ready` last.
        let order = |c: &CommandId| (2..5).position(|n| id(n) == *c).map(|p| p as u64);
        let waits = table.waits(order);
        assert_eq!(
            (waits.records, waits.capacity, waits.unexecuted, waits.ready),
            (4, Some(64), 4, 1)
        );
        assert_eq!(waits.oldest, Some((id(2), TableWait::Dependency(None))));
        table.restore_executed(&id(0));
        let waits = table.waits(order);
        assert_eq!(
            (waits.ready, waits.oldest),
            (4, Some((id(2), TableWait::Ready)))
        );
        for n in 2..5 {
            table.execute(id(n)).unwrap();
        }
        // Unordered, the one left is still found.
        assert_eq!(table.waits(order).oldest, Some((ready, TableWait::Ready)));
        table.execute(ready).unwrap();
        let waits = table.waits(order);
        assert_eq!((waits.unexecuted, waits.oldest), (0, None));
    }

    /// A record not committed waits at its phase, and a placeholder on
    /// its payload; a committed record behind one waits at that phase.
    #[test]
    fn the_oldest_waits_on_its_payload_its_commit_or_a_dependency_held_here() {
        let mut table = CommandTable::new();
        let key = || vec![b"k".to_vec()];
        let (a, b, c) = (id(1), id(2), id(3));
        table.initialize(a, Digest32([1; 32]), key()).unwrap();
        table.initialize(b, Digest32([2; 32]), key()).unwrap();
        table.expect(c).unwrap();
        let first = |first: CommandId| move |x: &CommandId| (*x == first).then_some(0);
        assert_eq!(
            table.waits(first(a)).oldest,
            Some((a, TableWait::Uncommitted(Phase::PreAccept)))
        );
        assert_eq!(table.waits(first(c)).oldest, Some((c, TableWait::Payload)));
        table.accept(a, Vec::new()).unwrap();
        table.accept(b, vec![a]).unwrap();
        table.commit(a).unwrap();
        table.commit(b).unwrap();
        assert_eq!(
            table.waits(first(b)).oldest,
            Some((b, TableWait::Dependency(Some(Phase::Commit))))
        );
    }

    /// A blocked record is looked at again when the one dependency it
    /// waits on executes, and not before: executing the ready record wakes
    /// nothing, and the root, restored executed, makes every waiter ready.
    #[test]
    fn the_dependency_a_record_waits_on_wakes_it() {
        let root = id(0);
        let ready = id(1);
        let rows = (2..12)
            .map(|n| (id(n), record(Phase::Commit, vec![ready, root], true)))
            .chain([(ready, record(Phase::Commit, Vec::new(), true))]);
        let mut table = CommandTable::restore(None, rows);
        assert_eq!(next(&table), Some(ready));
        table.execute(ready).unwrap();
        table.take_examined();
        // Each waiter moved on to its next dependency not executed, the
        // root, which no record here names yet.
        assert_eq!(next(&table), None);
        assert_eq!(table.take_examined(), 0);
        assert_eq!(table.waiting.get(&root).map(Vec::len), Some(10));
        table.restore_executed(&root);
        assert_eq!(table.ready().count(), 10);
        assert!(table.waiting.is_empty());
        assert_eq!(next(&table), Some(id(2)));
    }

    /// A record committed with every dependency executed is ready at its
    /// commit; one committed behind a dependency is ready once that
    /// executes.
    #[test]
    fn a_commit_is_ready_with_its_dependencies_executed() {
        let mut table = CommandTable::new();
        let key = || vec![b"k".to_vec()];
        let a = id(1);
        let b = id(2);
        table.initialize(a, Digest32([1; 32]), key()).unwrap();
        let deps = table.initialize(b, Digest32([2; 32]), key()).unwrap().deps;
        assert_eq!(deps, vec![a]);
        table.accept(a, Vec::new()).unwrap();
        table.accept(b, vec![a]).unwrap();
        table.commit(a).unwrap();
        table.commit(b).unwrap();
        assert_eq!(next(&table), Some(a));
        assert_eq!(table.unexecuted_records(), 2);
        table.execute(a).unwrap();
        assert_eq!(next(&table), Some(b));
        table.execute(b).unwrap();
        assert_eq!(next(&table), None);
        assert!(!table.holds_unexecuted());
        // Retired, the records leave no waiter or ready entry behind.
        assert_eq!(table.reclaim(), 2);
        assert!(table.ready.is_empty() && table.waiting.is_empty());
    }

    /// A record restored at COMMIT without its payload is not ready, and
    /// its payload starts it again at PRE-ACCEPT: it is ready only once
    /// committed again.
    #[test]
    fn a_payload_reaching_a_restored_commit_starts_it_again() {
        let a = id(1);
        let mut table =
            CommandTable::restore(None, [(a, record(Phase::Commit, Vec::new(), false))]);
        assert_eq!(next(&table), None);
        assert!(!table.holds_unexecuted());
        table
            .initialize_beyond_capacity(a, Digest32([1; 32]), Vec::new())
            .unwrap();
        assert_eq!(table.phase_of(&a), Some(Phase::PreAccept));
        assert_eq!(next(&table), None);
        assert!(table.holds_unexecuted());
        table.accept(a, Vec::new()).unwrap();
        table.commit(a).unwrap();
        assert_eq!(next(&table), Some(a));
    }

    /// The unexecuted count follows a released record and a record
    /// restored executed.
    #[test]
    fn the_unexecuted_count_follows_release_and_restored_execution() {
        let mut table = CommandTable::new();
        let a = id(1);
        let b = id(2);
        table.initialize(a, Digest32([1; 32]), Vec::new()).unwrap();
        table.initialize(b, Digest32([2; 32]), Vec::new()).unwrap();
        table.expect(id(3)).unwrap();
        assert_eq!(table.unexecuted_records(), 2);
        assert!(table.release(&a));
        assert_eq!(table.unexecuted_records(), 1);
        table.restore_executed(&b);
        assert_eq!(table.unexecuted_records(), 0);
    }
}
