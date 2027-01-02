//! One voter of a domain in frame ballots (TIP-0003 phase F3,
//! `docs/tip-0003-perf2.md`): it leads, follows, takes over and catches up.
//! F1's code decides each step, and F2's messages and rows carry it.
//!
//! **A turn is one write.** The steps between two calls of [`Machine::turn`]
//! change what the voter holds in memory. `turn` gives their rows as one batch,
//! or as several if they do not fit one, and what may be said at once. What says
//! that something is durable stays back until [`Machine::durable`] names that
//! batch or a later one. Batches become durable in their order, and a voter whose
//! batch failed must stop. After each batch the rows are a voter's: what has to
//! be one durable step is in one batch, or behind the log row (`rows.rs`, the
//! staged rows).
//!
//! **What a voter is behind by comes in two ways.** One that follows the leader's
//! ballot gets frames from where it is, as many as may be on their way at once. Any
//! other asks for the log that it lacks, in parts.
//!
//! **A link that is up is late at times, and loses nothing.** What a packet carried
//! that was lost comes a round trip later, and the frames behind it come first. To send
//! them all again for that takes what the link has left, and a link that loses packets
//! has little. So a leader goes back to where a voter is only if the link is a new one
//! ([`Machine::linked`]) or took something not ([`Machine::unsent`]), if the voter says
//! that it dropped a frame, or if it was silent for some round trips.
//!
//! What the caller does: it sends what it is given over the links, and says when one
//! is new or refuses a message, though a link may still lose messages, repeat them and
//! change their order; it executes the log
//! through [`Machine::decided`], and materializes no more of that than
//! [`Machine::journaled`]; it records what [`Machine::take_counted`] gives before
//! it takes anything else in; and it calls [`Machine::tick`] at times, which sends
//! again what seems lost.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;

use coord_core::effect::{CollectionId, PeerId, StoreUpdate};
use coord_store_api::engine::EngineError;
use coord_store_api::registry::Collection;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ExecutionPosition, ReplicaId, ReplicaIncarnation, StoreInstanceId};

use super::count::VoteCount;
use super::kept::{Kept, size, sizes};
use super::rows::{
    EntriesRowV1, LogRowV1, Restored, entries_key, entries_update, log_update, staged_key,
    staged_update,
};
use super::select::{Said, select, top};
use super::voter::{Refusal, Report, VoterLog, is_above};
use super::wire::{FrameMessage, LogEntry, LogReport, MAX_FRAME_BYTES, MAX_TAIL, Place};
use super::{Entry, FrameLog};
use crate::leader::CONSERVATIVE_KEY;
use crate::messages::{MAX_PAYLOAD_TRANSFER, ProtocolMessage};
use crate::phase::Phase;
use crate::quorum::BallotConfiguration;
use crate::recovery::{CountedStore, RecoveryReport, ReportEntry};
use crate::rows::{
    PayloadRecordV1, PromiseRecordV1, dependency_key, payload_delete, promise_update,
};
use crate::summary::{ReportPage, ServedReport};

/// The most that one batch's keys and values take, so that it fits one record of
/// the journal. `coord-storage` holds its records to it.
pub const BATCH_BYTES: usize = 4 * 1024 * 1024 - 128 * 1024;

/// The most updates of one batch.
pub const BATCH_UPDATES: usize = 4_000;

/// The most commands that a leader proposes, or a voter takes ahead, past what it
/// knows to be decided. A leader's are bounded past its own journal too: it can
/// execute no further ahead of that. It is twice the largest table.
pub const MAX_OPEN: usize = MAX_TAIL;

// A step can delete a row for each command that is open. The rows that it writes
// beside them are few.
const _: () = assert!(MAX_OPEN + 64 <= BATCH_UPDATES);

/// The bounds of a message, a batch and the open part of the log. A domain has the
/// default ones. A simulator sets smaller ones, to meet what they lead to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The commands of one frame, part or row: [`MAX_FRAME_BYTES`].
    pub frame: usize,
    /// One batch: [`BATCH_BYTES`]. A step that has to be in one batch takes up to
    /// two rows and a deletion for each open command, which it has to have room
    /// for.
    pub batch: usize,
    /// [`MAX_OPEN`].
    pub open: usize,
    /// How many of the commands that it executed a voter keeps in memory, one at
    /// least, for the voters behind it: [`KEEP`]. It drops older ones once it has a
    /// sixteenth more. The store has them.
    pub keep: usize,
    /// About how many bytes of them it keeps: [`KEEP_BYTES`].
    pub keep_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            frame: MAX_FRAME_BYTES,
            batch: BATCH_BYTES,
            open: MAX_OPEN,
            keep: KEEP,
            keep_bytes: KEEP_BYTES,
        }
    }
}

/// [`Limits::keep`] of a domain. A voter that is behind by less is served from memory.
pub const KEEP: usize = 4_096;

/// [`Limits::keep_bytes`] of a domain.
pub const KEEP_BYTES: usize = 16 * 1024 * 1024;

/// How many full frames may be on their way to a voter. It is three quarters of what
/// its connection takes unacknowledged, so what else goes there finds room.
const FLYING: usize = 3;

/// How many full frames a voter keeps that came early: all that are on their way, and
/// some that came twice.
const EARLY: usize = 4;

/// After how many ticks without a word from a voter that was sent something the leader
/// sends it one frame of that again. A lost packet takes one round trip, or two, and a
/// tick is longer than that.
const SILENT: u32 = 4;

/// Each time it was for nothing it waits twice as long, up to so many ticks. What is on
/// its way over a slow link need not be there twice.
const MOST_SILENT: u32 = 16;

/// The most rows that are read from the store for one voter at once. The voter that
/// reads them does nothing else meanwhile.
const OLDER_ROWS: usize = 512;

/// What a key, or a row without its commands, takes at most.
const ROW: usize = 256;

/// Frames that came before the ones they follow. Each stream between voters has a
/// reader of its own, so a frame can be a moment ahead of the one sent before it, or a
/// round trip if a packet of that one was lost.
#[derive(Clone, Debug, Default)]
struct Early {
    /// By where they start, each with its ballot.
    frames: BTreeMap<usize, (Ballot, Place, Vec<LogEntry>)>,
    bytes: usize,
}

impl Early {
    /// Keeps a frame that starts at `from`, while that is no more than `most` bytes
    /// in all. Whether it has one.
    fn keep(&mut self, from: usize, frame: (Ballot, Place, Vec<LogEntry>), most: usize) -> bool {
        let bytes = self.bytes + sizes(&frame.2);
        let has = self.frames.contains_key(&from);
        if bytes <= most && !has {
            self.bytes = bytes;
            self.frames.insert(from, frame);
            return true;
        }
        has
    }

    /// The first one, if it follows a log of `end` commands.
    fn next(&mut self, end: usize) -> Option<(Ballot, Place, Vec<LogEntry>)> {
        let first = self.frames.first_entry().filter(|f| *f.key() <= end)?;
        let frame = first.remove();
        self.bytes -= sizes(&frame.2);
        Some(frame)
    }
}

/// What one voter says to another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Say {
    /// A candidate asks for a promise: today's `NewLeader`.
    Campaign(Ballot),
    /// A frame ballot's message.
    Frame(FrameMessage),
    /// An answer to a candidate by command, in a message of its own. A frame voter
    /// takes none.
    ByCommand(Box<ProtocolMessage>),
}

/// A message and who it is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Send {
    /// The voter it goes to.
    pub to: ReplicaId,
    /// What it says.
    pub say: Say,
}

/// What another voter lacks of the log that this one has in its store alone.
#[derive(Clone, Copy, Debug)]
struct Older {
    to: ReplicaId,
    /// It lacks what follows the first so many.
    after: usize,
    what: Lacks,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lacks {
    /// So many frames of the ballot that this voter leads.
    Frames(Ballot, usize),
    /// A part of the log that ends there.
    Part(Place),
}

/// What a voter reported with a promise.
#[derive(Clone, Debug)]
struct Reported {
    ballot: Ballot,
    said: FrameMessage,
    /// The same for a candidate by command, which asks for it.
    pages: ServedReport,
}

/// Rows to be made durable as one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    /// Its number. A later batch has a higher one.
    pub id: u64,
    /// The rows, each key once.
    pub updates: Vec<StoreUpdate>,
}

/// What a turn leaves to do.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Turn {
    /// What to make durable, in this order.
    pub batches: Vec<Batch>,
    /// What to send now.
    pub sends: Vec<Send>,
}

/// Why the voter must stop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Two decisions differ.
    Decided,
    /// A row did not encode.
    Row(EngineError),
    /// The log is too long to say where it ends.
    Full,
}

/// Why a voter does not start from what its store has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotAVoter {
    /// The epoch has no such voter.
    Voters,
    /// The ballots, the log and the executed position are not one voter's.
    State,
}

/// Who a voter is, and with whom.
#[derive(Clone, Debug)]
pub struct Domain {
    /// This voter.
    pub me: ReplicaId,
    /// Its store.
    pub store: StoreInstanceId,
    /// Its incarnation.
    pub incarnation: ReplicaIncarnation,
    /// The epoch's voters.
    pub voters: BTreeSet<ReplicaId>,
    /// Where the log starts: the first frame ballot's start.
    pub start: Place,
    /// Its bounds.
    pub limits: Limits,
}

impl Domain {
    fn configuration(&self, ballot: &Ballot) -> Option<BallotConfiguration> {
        BallotConfiguration::c2_default(ballot.epoch, *ballot, self.voters.clone()).ok()
    }
}

/// What waits for a batch.
#[derive(Clone, Debug)]
enum Then {
    Say(Send),
    /// The voter's own report to its candidacy.
    Heard(Ballot, Report),
    /// The leader's own vote.
    Journaled(Ballot, usize),
    /// The ballot is bound, so its Sync can go out and its leader propose.
    Bound(Ballot),
    /// The promise is durable.
    Promised(Ballot),
}

/// A batch on its way.
#[derive(Clone, Debug)]
struct Waiting {
    id: u64,
    /// How much of the log as it is now it brings the journal to.
    end: usize,
    then: Vec<Then>,
}

/// A batch of this turn that is full.
#[derive(Clone, Debug)]
struct Sealed {
    updates: Updates,
    end: usize,
    then: Vec<Then>,
}

type Updates = BTreeMap<(CollectionId, Vec<u8>), Option<Vec<u8>>>;

/// A log to be had from another voter, from a point that both have.
#[derive(Clone, Debug)]
struct Fetch {
    /// Who has it.
    holder: ReplicaId,
    /// Where it ends.
    end: usize,
    digest: Digest32,
    /// What is held of it: what follows the first `from`, which end at
    /// `before`.
    from: usize,
    before: Digest32,
    /// Where `held` ends.
    at: Digest32,
    held: Vec<LogEntry>,
    /// How many of `held` its holder said are decided, and where those end.
    decided: Option<(usize, Digest32)>,
    /// How far that went at the last tick.
    ticked: Option<usize>,
}

/// What a follower's Sync said of itself.
#[derive(Clone, Debug)]
struct Sync {
    ballot: Ballot,
    counted: BTreeMap<ReplicaId, CountedStore>,
}

/// What a fetched log is for.
#[derive(Clone, Debug)]
enum Purpose {
    Install(Sync),
    /// The label it was selected at.
    Bind(Ballot),
}

/// A candidate's reports.
#[derive(Clone, Debug)]
struct Candidacy {
    ballot: Ballot,
    said: Vec<Said>,
    /// Those voters among them that have nothing of this log.
    elsewhere: BTreeSet<usize>,
    counted: BTreeMap<ReplicaId, CountedStore>,
    /// The stores of the majority that it selected from. Reports still come in
    /// after that, in case who holds the selection is lost.
    selected: Option<BTreeMap<ReplicaId, CountedStore>>,
}

/// What a leader knows of another voter.
#[derive(Clone, Debug)]
struct Peer {
    /// How far it accepted at this ballot; or nothing, before it has the Sync.
    acked: Option<usize>,
    /// How far it was sent the log. What follows goes once there is room.
    sent: usize,
    /// The frames sent past `acked`, each with its end and its bytes.
    flying: VecDeque<(usize, usize)>,
    /// The bytes of them all.
    bytes: usize,
    /// How far it was sent the log when the leader last went back. Up to there it says
    /// that it has something twice because that came twice.
    again: Option<usize>,
    /// The leader went back without knowing that anything is lost. One frame goes, until
    /// the voter says more.
    asking: bool,
    /// Its link refused something, so what is sent now can't follow what it has.
    refused: bool,
    /// The ticks since it said something new, while something was on its way.
    silent: u32,
    /// At how many of them the leader goes back.
    patience: u32,
}

impl Peer {
    fn new(acked: Option<usize>) -> Self {
        Peer {
            acked,
            sent: 0,
            flying: VecDeque::new(),
            bytes: 0,
            again: None,
            asking: false,
            refused: false,
            silent: 0,
            patience: SILENT,
        }
    }

    /// It accepted so many, which is news.
    fn heard(&mut self, end: usize) {
        self.acked = Some(end);
        self.sent = self.sent.max(end);
        while let Some((_, bytes)) = self.flying.front().filter(|(to, _)| *to <= end) {
            self.bytes -= bytes;
            self.flying.pop_front();
        }
        self.asking = false;
        self.silent = 0;
        self.patience = SILENT;
    }

    /// A frame that ends there is on its way.
    fn fly(&mut self, end: usize, bytes: usize) {
        self.sent = end;
        self.flying.push_back((end, bytes));
        self.bytes += bytes;
    }

    /// What it was sent goes again, from where it is.
    fn go_back(&mut self) {
        self.again = self.again.max(Some(self.sent));
        self.sent = self.acked.unwrap_or(0);
        self.flying.clear();
        self.bytes = 0;
        self.silent = 0;
    }
}

/// A leader's ballot.
#[derive(Clone, Debug)]
struct Reign {
    ballot: Ballot,
    votes: VoteCount,
    peers: BTreeMap<ReplicaId, Peer>,
    /// The Sync, for who lacks it. The first ballot of a domain has none.
    sync: Option<FrameMessage>,
    /// Its row is durable. Until then it neither proposes nor speaks.
    bound: bool,
    /// How far it said that the log is decided.
    announced: usize,
}

/// One voter of a domain in frame ballots.
#[derive(Clone, Debug)]
pub struct Machine {
    domain: Domain,
    /// The voters in order: a place among them is a voter's number in F1.
    voters: Vec<ReplicaId>,
    log: VoterLog,
    /// The log's commands, as many as `log` has. Both dropped the same ones at its
    /// start ([`Machine::drop_executed`]).
    kept_log: Kept,
    /// The entries rows: what each follows, how many it has, and at which
    /// ballot it was accepted. Those of dropped commands are not here.
    rows: BTreeMap<usize, (usize, Option<Ballot>)>,
    /// How far the rows go. Past it are this turn's proposals, or commands
    /// taken ahead.
    written: usize,
    reign: Option<Reign>,
    candidacy: Option<Candidacy>,
    /// A ballot to promise once the leader's own log is durable.
    wanted: Option<Ballot>,
    /// The last ballot whose promise is durable.
    kept: Option<Ballot>,
    /// What the voter reported with its last promise, until it installs the
    /// ballot. Rule 8 is proved for one report a promise, so this one is sent
    /// again and never a newer one. A restart forgets it: then the candidate's
    /// next ballot asks.
    reported: Option<Reported>,
    /// The Sync or the selection that is being fetched.
    taking: Option<(Purpose, Fetch)>,
    /// The decided log that is being fetched.
    learning: Option<Fetch>,
    /// The end of a longer one, which is fetched after it, and who said it.
    further: Option<(ReplicaId, usize, Digest32)>,
    /// From here on the log is in staged rows, while they are moved.
    staged: Option<usize>,
    /// Where the Sync of its label ends, or past that, if it can't tell any more.
    sync_end: usize,
    /// A ballot of this log decided something that was not in its Sync. So a majority
    /// installed that ballot, and the domain goes by this log from there on.
    in_use: bool,
    /// The bytes at which it drops commands next, if it has not that many commands.
    drop_at: usize,
    /// What others lack that only the store has.
    older: Vec<Older>,
    /// What came before the frames that it follows.
    early: Early,
    /// The stores that an installed Sync counted.
    counted: BTreeMap<ReplicaId, CountedStore>,
    /// It is on its way to its ballot ([`Machine::cross`]), and no row is of its log
    /// yet. These follow a position before the start, and go once it is there.
    crossing: Option<Vec<ExecutionPosition>>,

    // This turn.
    sealed: Vec<Sealed>,
    updates: Updates,
    /// The bytes of `updates`.
    pending: usize,
    sends: Vec<Send>,
    then: Vec<Then>,
    /// The end this follower accepted at a ballot, and the place it has there.
    ack: Option<(Ballot, usize, Place)>,
    /// From where on the log has commands taken ahead in this turn.
    ahead: Option<usize>,

    /// The last batch given out, and the last one durable.
    last: u64,
    done: u64,
    waiting: VecDeque<Waiting>,
    /// How much of the log as it is now the journal has.
    durable_end: usize,
    fault: Option<Fault>,
}

/// So many, and a sixteenth more. A voter drops the sixteenth in one turn, and its store
/// moves their rows in one batch, so a command that comes then waits for that.
const fn and_more(n: usize) -> usize {
    let more = n / 16;
    n.saturating_add(if more == 0 { 1 } else { more })
}

/// How many of the entries go in one frame of so many bytes: at least one.
fn portion(entries: &[LogEntry], most: usize) -> usize {
    let mut bytes = 0;
    let fit = entries
        .iter()
        .take_while(|e| {
            bytes += size(e);
            bytes <= most
        })
        .count();
    fit.max(1).min(entries.len())
}

/// What rows with these commands take at most, however they are split.
fn weight(entries: &[LogEntry]) -> usize {
    entries.iter().map(|e| size(e) + ROW).sum()
}

fn names(entries: &[LogEntry]) -> Vec<Entry> {
    entries.iter().map(LogEntry::entry).collect()
}

impl Machine {
    /// A voter of a new domain, which starts at `first`. Its leader leads if
    /// `leads`, which only a voter whose store was never used may say.
    pub fn new(domain: Domain, first: Ballot, leads: bool) -> Result<Self, NotAVoter> {
        let leads = leads && first.leader == domain.me;
        let log = VoterLog::new(domain.start.digest, first, leads);
        let mut machine = Self::with(domain, log, Vec::new(), BTreeMap::new())?;
        machine.write_promise();
        machine.write_log_row();
        machine.then.push(Then::Promised(first));
        if leads {
            machine.reign = Some(machine.new_reign(first, None).ok_or(NotAVoter::State)?);
            machine.then.push(Then::Bound(first));
        }
        Ok(machine)
    }

    /// Rule 11: a voter from its rows, with the ballot it promised and the
    /// position it had executed through. It leads nothing.
    ///
    /// A voter on its way to a log that starts elsewhere ([`Machine::cross`]) may
    /// have executed what its own log doesn't have, or has otherwise. If it crashed
    /// on that way, `executed` is the position through which the two agree. No
    /// majority installed the ballot of such a log, and its label says so to
    /// whoever hears a newer one. Its reports then say that it executed less than it
    /// did. A voter that accepted the rest reports that under a newer label.
    ///
    /// Such a voter promised a ballot above its label, since [`Machine::cross`] asks
    /// for that. If `promised` is the label and the two don't agree, the store is
    /// damaged. This can't tell, so whoever finds where they agree has to refuse.
    ///
    /// `rows` are all its entries rows: what each follows, how many commands it
    /// has, and the ballot that it was accepted at. `staged` are the keys of all
    /// its staged rows. Those that are not of the log go with the first batch.
    pub fn resume(
        domain: Domain,
        promised: Ballot,
        executed: ExecutionPosition,
        restored: Restored,
        rows: impl IntoIterator<Item = (ExecutionPosition, usize, Option<Ballot>)>,
        staged: impl IntoIterator<Item = (Ballot, ExecutionPosition)>,
    ) -> Result<Self, NotAVoter> {
        if restored.start != domain.start {
            return Err(NotAVoter::State);
        }
        let start = domain.start.position;
        let index = |position: ExecutionPosition| {
            position
                .get()
                .checked_sub(start.get())
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(NotAVoter::State)
        };
        // A crash can leave rows of the log that it had before this one.
        let (before, rows): (Vec<_>, Vec<_>) =
            rows.into_iter().partition(|(after, ..)| *after < start);
        let rows = rows
            .into_iter()
            .map(|(after, count, ballot)| Ok((index(after)?, (count, ballot))))
            .collect::<Result<_, NotAVoter>>()?;
        // It may have executed commands that it had taken ahead, and crashed
        // before its rows said that they were accepted. What was executed is
        // decided, so it is accepted too, as when the voter learned it.
        let executed = index(executed)?;
        let accepted = restored.accepted.max(executed);
        let log = VoterLog::resume(promised, restored.label, restored.log, accepted, executed)
            .ok_or(NotAVoter::State)?;
        let (label, moved) = (restored.label, restored.moved);
        let mut machine = Self::with(domain, log, restored.entries, rows)?;
        machine.kept = Some(promised);
        machine.written = moved.unwrap_or(machine.kept_log.end());
        machine.durable_end = machine.written;
        machine.staged = moved;
        if accepted > restored.accepted {
            // Before any row that counts on it.
            machine.write_log_row();
        }
        let mut live = Vec::new();
        for (ballot, after) in staged {
            match index(after) {
                Ok(from) if ballot == label && moved.is_some_and(|moved| from >= moved) => {
                    live.push(from);
                }
                // Of a Sync that was never installed.
                _ => machine.delete(staged_key(&ballot, after)),
            }
        }
        if let Some(moved) = moved {
            let stale = machine.rows.split_off(&moved).into_keys().collect();
            let ends = live.iter().skip(1).copied();
            let ends = ends.chain([machine.kept_log.end()]).collect::<Vec<_>>();
            machine.move_staged(stale, live.into_iter().zip(ends).collect());
        }
        machine.forget(before.into_iter().map(|(after, ..)| after).collect());
        Ok(machine)
    }

    /// A voter on its way to a frame ballot whose log starts elsewhere than its own
    /// (Section 7): it comes from per-command ballots, or from a frame ballot that no
    /// majority installed. `label` is the ballot that it installed last, and
    /// `promised` the frame ballot that it promised durably. `past` is what it
    /// executed after the start, which it has to have reached. `rows` are its
    /// entries rows as in [`Machine::resume`], and `staged` the keys of its staged
    /// rows, whatever ballots left them. The store has to have every batch of the old
    /// voter: until its staged rows at `label` are moved, they are its log, and are
    /// refused here.
    ///
    /// Until it installs or binds that ballot it is the voter that it was, whose
    /// store says so, and this machine takes the Sync alone. Whoever holds it drops
    /// it if the voter promises another ballot. The step into the ballot writes the
    /// whole log. Its promise row says the new label, in the batch that has the log
    /// row, so a restart finds the one voter or the other.
    pub fn cross(
        domain: Domain,
        label: Ballot,
        promised: Ballot,
        past: Vec<LogEntry>,
        rows: impl IntoIterator<Item = (ExecutionPosition, usize, Option<Ballot>)>,
        staged: impl IntoIterator<Item = (Ballot, ExecutionPosition)>,
    ) -> Result<Self, NotAVoter> {
        if !is_above(&promised, &label) {
            return Err(NotAVoter::State);
        }
        let mut log = FrameLog::new(domain.start.digest);
        log.append(&names(&past), 0);
        let count = past.len();
        let log = VoterLog::resume(promised, label, log, count, count).ok_or(NotAVoter::State)?;
        let mut machine = Self::with(domain, log, past, BTreeMap::new())?;
        machine.kept = Some(promised);
        machine.durable_end = 0;
        // They may be its log until it is there.
        let mut before = Vec::new();
        for (after, count, ballot) in rows {
            match machine.index(after) {
                Some(index) => {
                    machine.rows.insert(index, (count, ballot));
                }
                None => before.push(after),
            }
        }
        machine.crossing = Some(before);
        // These are not: a Sync that is staged was not installed.
        for (ballot, after) in staged {
            if ballot == label {
                return Err(NotAVoter::State);
            }
            machine.delete(staged_key(&ballot, after));
        }
        Ok(machine)
    }

    /// The candidate for a domain's first frame ballot binds it, and leads. It
    /// executed to the start and no further. `entries` are its selection laid out
    /// (`leader/takeover/layout.rs`), `source` is the newest label among the reports
    /// that it selected from, and `counted` the stores of who gave them. Whether it
    /// did.
    pub fn bind_first(
        &mut self,
        source: Ballot,
        entries: Vec<LogEntry>,
        counted: BTreeMap<ReplicaId, CountedStore>,
    ) -> bool {
        let ballot = self.log.promised();
        if self.crossing.is_none() || ballot.leader != self.domain.me || self.kept_log.end() > 0 {
            return false;
        }
        let before = self.domain.start.digest;
        self.bind_with(ballot, counted, source, 0, &before, entries);
        self.log.leads()
    }

    /// The candidate for the ballot that it promised found that the newest label is a
    /// frame ballot's, so it goes by the log, though its own label is a per-command
    /// ballot. It is given the reports next, as they came.
    pub fn stand(&mut self) {
        let ballot = self.log.promised();
        if self.crossing.is_none() || ballot.leader != self.domain.me || self.candidacy.is_some() {
            return;
        }
        self.start_candidacy(ballot);
        let counted = CountedStore {
            incarnation: self.domain.incarnation,
            store: self.domain.store,
        };
        self.on_report_from_elsewhere(ballot, self.domain.me, counted, self.log.label());
    }

    /// Deletes the per-command rows of `commands`, once it took the step: that is in
    /// the journal before these are. A command's rows go in one batch. A restart finds
    /// its payload by the other row.
    pub fn drop_commands(&mut self, commands: impl IntoIterator<Item = CommandId>) {
        debug_assert!(!self.is_crossing());
        let epoch = self.log.label().epoch;
        for command in commands {
            self.room(2 * ROW, 2);
            self.update(dependency_key(epoch, &command), None);
            let payload = payload_delete(&command);
            self.update_in(payload.collection, payload.key, None);
        }
    }

    /// Where its log starts.
    pub const fn start(&self) -> Place {
        self.domain.start
    }

    /// Whether it is on its way still, and is the voter that it was.
    pub const fn is_crossing(&self) -> bool {
        self.crossing.is_some()
    }

    fn with(
        domain: Domain,
        log: VoterLog,
        bytes: Vec<LogEntry>,
        rows: BTreeMap<usize, (usize, Option<Ballot>)>,
    ) -> Result<Self, NotAVoter> {
        let first = domain
            .configuration(&log.label())
            .ok_or(NotAVoter::Voters)?;
        let voters: Vec<ReplicaId> = first.voters().iter().copied().collect();
        if !voters.contains(&domain.me) {
            return Err(NotAVoter::Voters);
        }
        let kept_log = Kept::after(log.log().gone(), bytes);
        let end = kept_log.end();
        if end != log.log().len() {
            return Err(NotAVoter::State);
        }
        Ok(Machine {
            written: end,
            drop_at: and_more(domain.limits.keep_bytes),
            domain,
            voters,
            sync_end: end,
            // Only a log in use drops anything.
            in_use: log.log().gone() > 0,
            older: Vec::new(),
            log,
            kept_log,
            rows,
            reign: None,
            candidacy: None,
            wanted: None,
            kept: None,
            reported: None,
            taking: None,
            learning: None,
            further: None,
            staged: None,
            early: Early::default(),
            counted: BTreeMap::new(),
            crossing: None,
            sealed: Vec::new(),
            updates: Updates::new(),
            pending: 0,
            sends: Vec::new(),
            then: Vec::new(),
            ack: None,
            ahead: None,
            last: 0,
            done: 0,
            waiting: VecDeque::new(),
            durable_end: end,
            fault: None,
        })
    }

    /// Why the voter must stop, if it must.
    pub fn fault(&self) -> Option<&Fault> {
        self.fault.as_ref()
    }

    /// The ballot it leads, once it may propose.
    pub fn leads(&self) -> Option<Ballot> {
        let reign = self.reign.as_ref()?;
        (reign.bound && self.wanted.is_none()).then_some(reign.ballot)
    }

    /// The ballot it promised last.
    pub fn promised(&self) -> Ballot {
        self.log.promised()
    }

    /// Rule 12: whether it confirms a read at the ballot. It promised that one
    /// last, and durably, as it says nothing else that is not.
    pub fn confirms(&self, ballot: &Ballot) -> bool {
        self.log.promised() == *ballot && self.kept == Some(*ballot)
    }

    /// The Sync that it is fetching the log of, to install it: its ballot, and
    /// the stores that it counted.
    pub fn held_sync(&self) -> Option<(Ballot, &BTreeMap<ReplicaId, CountedStore>)> {
        match &self.taking {
            Some((Purpose::Install(sync), _)) => Some((sync.ballot, &sync.counted)),
            _ => None,
        }
    }

    /// Gives up that Sync. One that comes again is looked at anew.
    pub fn refuse_held_sync(&mut self) {
        self.taking
            .take_if(|(p, _)| matches!(p, Purpose::Install(_)));
    }

    /// The ballot whose Sync it installed last.
    pub fn label(&self) -> Ballot {
        self.log.label()
    }

    /// How many commands the log has after the domain's start, the tail with them.
    pub const fn end(&self) -> usize {
        self.kept_log.end()
    }

    /// How many of them it dropped from memory: its first ones, which it executed.
    pub const fn gone(&self) -> usize {
        self.log.log().gone()
    }

    /// The log without those.
    pub fn entries(&self) -> &[LogEntry] {
        self.kept_log.all()
    }

    /// The names of [`Machine::entries`], which the log keeps. To take one from an
    /// entry hashes its payload.
    pub fn names(&self) -> &[Entry] {
        self.log.log().entries()
    }

    /// The command that follows the first `at` of the log, if it is in memory.
    pub fn entry(&self, at: usize) -> Option<&LogEntry> {
        self.kept_log.get(at)
    }

    /// Its name.
    pub fn name(&self, at: usize) -> Option<&Entry> {
        self.names().get(at.checked_sub(self.gone())?)
    }

    /// Whether its log has come to its configuration's end (rule 13), decided or not.
    /// That is never dropped from memory, since what was executed last isn't.
    pub fn is_ended(&self) -> bool {
        self.log.is_ended()
    }

    /// How many of the log's commands are decided: what it may execute.
    pub fn decided(&self) -> usize {
        self.log.decided()
    }

    /// How many of the log's commands its journal has. The projection takes no
    /// more (rule 11).
    pub fn journaled(&self) -> usize {
        self.durable_end
    }

    /// Where a command stands in the log, if it is in memory.
    pub fn position_of(&self, command: &CommandId) -> Option<usize> {
        self.log.log().find(command)
    }

    /// How many of the log's commands are in batches given out. The voter
    /// executes no more: its journal then has the rows before the executions,
    /// whatever a crash leaves of it (rule 11).
    pub fn given(&self) -> usize {
        self.waiting.back().map_or(self.durable_end, |b| b.end)
    }

    /// Whether [`Machine::turn`] has something to give.
    pub fn has_turn(&self) -> bool {
        self.written < self.kept_log.end()
            || !self.sealed.is_empty()
            || !self.updates.is_empty()
            || !self.then.is_empty()
            || self.ack.is_some()
            || self.ahead.is_some()
            || self.has_sends()
    }

    /// Whether [`Machine::take_sends`] has something to give.
    pub fn has_sends(&self) -> bool {
        let owed = |r: &Reign| r.bound && r.announced < self.log.decided();
        self.fault.is_none() && (!self.sends.is_empty() || self.reign.as_ref().is_some_and(owed))
    }

    /// What may be said now, within a turn: what a batch released, and a
    /// leader's frontier.
    pub fn take_sends(&mut self) -> Vec<Send> {
        self.announce();
        if self.fault.is_some() {
            return Vec::new();
        }
        core::mem::take(&mut self.sends)
    }

    /// The stores that a Sync counted which this voter bound or installed since
    /// the last call. They have to be recorded before the voter hears anything
    /// more, and be in the journal before the batches of this turn: the rows do
    /// not hold them.
    pub fn take_counted(&mut self) -> BTreeMap<ReplicaId, CountedStore> {
        core::mem::take(&mut self.counted)
    }

    /// Whether it is a candidate that may still come to lead: it waits for
    /// promises, for the log that it selected or for its own journal.
    pub fn campaigning(&self) -> bool {
        self.candidacy.is_some()
            || self.reign.as_ref().is_some_and(|r| !r.bound)
            || self.wanted.is_some_and(|w| w.leader == self.domain.me)
    }

    // Normal operation.

    /// Whether a leader proposes more ([`MAX_OPEN`]).
    pub fn has_room(&self) -> bool {
        let known = self.log.decided().min(self.durable_end);
        self.kept_log.end() - known < self.domain.limits.open
    }

    /// Rules 1 and 2: the leader puts a command at the end of its log. Its frame
    /// leaves with the turn. It is refused as a gap if there is no room.
    pub fn propose(&mut self, entry: LogEntry) -> Result<usize, Refusal> {
        let name = entry.entry();
        self.propose_named(name, entry)
    }

    /// The same, for a caller that has the entry's name.
    pub(crate) fn propose_named(&mut self, name: Entry, entry: LogEntry) -> Result<usize, Refusal> {
        debug_assert_eq!(name, entry.entry());
        let ballot = self.leads().ok_or(Refusal::Leads)?;
        if !self.has_room() {
            return Err(Refusal::Gap);
        }
        let end = self.log.propose(&ballot, name)?;
        self.kept_log.push(entry);
        Ok(end)
    }

    /// Rule 5: a fast-set follower takes a command before its frame. Its vote
    /// leaves once the turn's rows are durable.
    pub fn take_ahead(&mut self, entry: LogEntry) -> Result<usize, Refusal> {
        let name = entry.entry();
        self.take_ahead_named(name, entry)
    }

    /// The same, for a caller that has the entry's name.
    pub(crate) fn take_ahead_named(
        &mut self,
        name: Entry,
        entry: LogEntry,
    ) -> Result<usize, Refusal> {
        debug_assert_eq!(name, entry.entry());
        let label = self.log.label();
        if label.leader == self.domain.me {
            return Err(Refusal::Leads);
        }
        let fast = self.domain.configuration(&label);
        if !fast.is_some_and(|c| c.fast_set().contains(&self.domain.me)) {
            return Err(Refusal::Ballot);
        }
        // What is decided was accepted, so this bounds the tail as well.
        if self.kept_log.end() - self.log.decided() >= self.domain.limits.open {
            return Err(Refusal::Gap);
        }
        let (end, _) = self.log.pre_accept(&label, name)?;
        // A cut earlier in the turn may have left the log shorter than it was.
        let from = self.kept_log.end();
        self.ahead = Some(self.ahead.map_or(from, |a| a.min(from)));
        self.kept_log.push(entry);
        Ok(end)
    }

    /// Asks for the voters' promises of a ballot of its own, above any that it
    /// promised. Not while it is on its way: that is the voter's that it was.
    pub fn campaign(&mut self, ballot: Ballot) {
        if self.is_crossing() {
            return;
        }
        if ballot.leader == self.domain.me && is_above(&ballot, &self.log.promised()) {
            self.promise(ballot, true);
        }
    }

    /// What another voter says, over a link that says who and which incarnation
    /// it is.
    pub fn receive(&mut self, from: ReplicaId, incarnation: ReplicaIncarnation, say: Say) {
        if from == self.domain.me || !self.voters.contains(&from) {
            return;
        }
        let message = match say {
            Say::Campaign(ballot) => {
                // While it is on its way its store is not this machine's to
                // promise with.
                if ballot.leader == from && !self.is_crossing() {
                    self.on_campaign(ballot);
                }
                return;
            }
            Say::Frame(message) => message,
            Say::ByCommand(_) => return,
        };
        if !message.is_well_formed() || self.is_crossing() && !self.is_of_the_crossing(&message) {
            return;
        }
        match message {
            FrameMessage::Frame {
                ballot,
                after,
                entries,
            } if ballot.leader == from => self.on_frame(ballot, after, entries),
            FrameMessage::Accepted {
                ballot,
                replica,
                through,
            } if replica == from => self.on_accepted(ballot, from, through),
            FrameMessage::Ahead {
                ballot,
                replica,
                first,
                digests,
            } if replica == from => self.on_ahead(ballot, from, first, &digests),
            // The frontier of a log that starts elsewhere says nothing of this one. It
            // comes from a ballot before this voter's step into its own, or from one
            // whose Sync it hasn't heard.
            FrameMessage::Decided {
                ballot,
                start,
                through,
            } if ballot.leader == from
                && ballot.epoch == self.log.label().epoch
                && start == self.domain.start.position =>
            {
                self.on_decided(ballot, through);
            }
            FrameMessage::Report {
                ballot,
                replica,
                store,
                label,
                log,
                ..
            } if replica == from => {
                let counted = CountedStore { incarnation, store };
                match log {
                    Some(log) => self.on_report(ballot, from, counted, label, log),
                    None => self.on_report_from_elsewhere(ballot, from, counted, label),
                }
            }
            FrameMessage::Sync {
                ballot,
                start,
                through,
                counted,
                ..
            } if ballot.leader == from => {
                self.on_sync(Sync { ballot, counted }, start, through);
            }
            FrameMessage::PartRequest { after, log } => self.on_part_request(from, after, log),
            FrameMessage::Part {
                log,
                after,
                decided,
                entries,
            } => self.on_part(from, (log, after), decided, entries),
            // Of somebody else's ballot, or in another's name.
            _ => {}
        }
    }

    /// Whether a voter that is on its way takes the message: only what brings it to
    /// the ballot that it promised. What is decided there it learns after that.
    pub(super) fn is_of_the_crossing(&self, message: &FrameMessage) -> bool {
        match message {
            FrameMessage::Sync { ballot, .. } | FrameMessage::Report { ballot, .. } => {
                *ballot == self.log.promised()
            }
            FrameMessage::Part { .. } => true,
            _ => false,
        }
    }

    /// The names of entries that come at `from`. What the voter has there already,
    /// byte for byte, has the name that it had.
    fn names_from(&self, from: usize, entries: &[LogEntry]) -> Vec<Entry> {
        let name = |(at, entry): (usize, &LogEntry)| {
            let held = self.entry(at).filter(|held| *held == entry);
            let name = held.and_then(|_| self.name(at));
            name.copied().unwrap_or_else(|| entry.entry())
        };
        (from..).zip(entries).map(name).collect()
    }

    fn on_frame(&mut self, ballot: Ballot, after: Place, frame: Vec<LogEntry>) {
        self.take_frame(ballot, after, frame);
        while let Some((ballot, after, frame)) = self.early.next(self.log.accepted()) {
            self.take_frame(ballot, after, frame);
        }
    }

    fn take_frame(&mut self, ballot: Ballot, after: Place, frame: Vec<LogEntry>) {
        // A restarted leader still follows its ballot, but takes nothing of it.
        if ballot.leader == self.domain.me || !self.log.follows(&ballot) {
            return;
        }
        let Some(from) = self.index(after.position) else {
            return;
        };
        self.flush();
        let had = self.log.accepted();
        let entries = self.names_from(from, &frame);
        let same = self.shared(from, &entries);
        match self.log.take_frame(&ballot, from, &after.digest, &entries) {
            Ok(end) => {
                if same < frame.len() {
                    self.keep(from, same, frame, Some(ballot));
                } else if self.log.accepted() > had {
                    self.room(ROW, 1);
                    self.write_log_row();
                }
                self.acknowledge(ballot, end);
            }
            // It overtook the one before it. If it can't be kept it has to come again,
            // and where the voter is says so.
            Err(Refusal::Gap) => {
                let most = EARLY * self.domain.limits.frame;
                let kept = from > had && self.early.keep(from, (ballot, after, frame), most);
                if !kept {
                    self.acknowledge(ballot, had);
                }
            }
            // It learned what a higher ballot decided.
            Err(_) => {}
        }
    }

    fn on_accepted(&mut self, ballot: Ballot, from: ReplicaId, through: Place) {
        let Some(end) = self.index(through.position) else {
            return;
        };
        // What this leader dropped is decided, so a vote for it is not needed. It says
        // where the voter is, all the same.
        let votes = end >= self.gone();
        if votes && self.log.log().digest_at(end) != Some(through.digest) {
            return;
        }
        let voter = self.number(&from);
        let Some(reign) = self.reign_of(&ballot) else {
            return;
        };
        let Some(peer) = reign.peers.get_mut(&from) else {
            return;
        };
        if Some(end) > peer.acked {
            peer.heard(end);
        } else if Some(end) == peer.acked && end < peer.sent && Some(end) > peer.again {
            // It says so twice, as it dropped a frame.
            peer.go_back();
        }
        if votes {
            reign.votes.accept(voter, end);
        }
        self.stream(from);
        self.advance();
    }

    fn on_ahead(
        &mut self,
        ballot: Ballot,
        from: ReplicaId,
        first: ExecutionPosition,
        digests: &[Digest32],
    ) {
        let (Some(first), voter) = (self.index(first), self.number(&from)) else {
            return;
        };
        let Some(reign) = self.reign_of(&ballot) else {
            return;
        };
        for (i, digest) in digests.iter().enumerate() {
            reign.votes.vote(voter, first + i, *digest);
        }
        self.advance();
    }

    /// Rule 6, at the leader: learns what the votes decide.
    fn advance(&mut self) {
        let known = self.log.decided();
        let Some(reign) = self.reign.as_mut().filter(|r| r.bound) else {
            return;
        };
        let end = reign.votes.frontier(self.log.log(), known);
        if end > known
            && let Some(digest) = self.log.log().digest_at(end)
        {
            reign.votes.settle(end);
            self.in_use = true;
            self.learn(end, &digest, Vec::new());
        }
    }

    fn on_decided(&mut self, ballot: Ballot, through: Place) {
        let Some(end) = self.index(through.position).filter(|n| *n >= self.gone()) else {
            return;
        };
        // Only votes of the ballot decide what came after its Sync.
        self.in_use |= self.log.follows(&ballot) && end > self.sync_end;
        let ours = self.log.log().digest_at(end);
        if ours == Some(through.digest) {
            self.learn(end, &through.digest, Vec::new());
        } else if end <= self.log.decided() {
            self.stop(Fault::Decided);
        } else if self.log.follows(&ballot) {
            // The frames are still on their way. What it has of that leader's log is
            // before the end, so it is decided too.
            let has = self.log.accepted();
            if has < end
                && let Some(digest) = self.log.log().digest_at(has)
            {
                self.learn(has, &digest, Vec::new());
            }
        } else {
            let from = ballot.leader;
            // What is being fetched is not given up for a longer log: under load
            // that comes sooner than any part does.
            if self.further.is_none_or(|(_, known, _)| known < end) {
                self.further = Some((from, end, through.digest));
            }
            match &mut self.learning {
                // Whoever says it last is up, and has what is before it too.
                Some(fetch) if fetch.end <= end && fetch.holder != from => {
                    fetch.holder = from;
                    self.ask(false, true);
                }
                Some(_) => {}
                None => self.fetch_further(),
            }
        }
    }

    /// Fetches the longest log that is known to be decided, unless the voter has
    /// it by now.
    fn fetch_further(&mut self) {
        self.learning = None;
        let Some((holder, end, digest)) = self.further.take() else {
            return;
        };
        if self.log.log().digest_at(end) == Some(digest) {
            self.learn(end, &digest, Vec::new());
        } else if end > self.log.decided() {
            self.learning = self.fetch(holder, end, digest);
            self.ask(false, true);
        }
    }

    /// Rule 6: the log is decided through `entries`, which follow the first
    /// `from`. It is so through any of them, so they are learned a row at a time,
    /// and each step fits a batch.
    fn learn(&mut self, from: usize, before: &Digest32, entries: Vec<LogEntry>) {
        self.flush();
        let (mut at, mut before) = (from, *before);
        let mut rest = entries.into_iter();
        loop {
            let count = portion(rest.as_slice(), self.domain.limits.frame);
            let part: Vec<LogEntry> = rest.by_ref().take(count).collect();
            let list = names(&part);
            let same = self.shared(at, &list);
            match self.log.learn(at, &before, &list) {
                Ok(true) => {}
                Ok(false) => {
                    if same < part.len() {
                        self.keep(at, same, part, None);
                    } else {
                        self.room(ROW, 1);
                    }
                    self.write_log_row();
                    // Others decided what this leader did not have.
                    self.reign = None;
                }
                Err(Refusal::Decided) => return self.stop(Fault::Decided),
                Err(_) => return,
            }
            at += count;
            if rest.as_slice().is_empty() {
                return;
            }
            let Some(digest) = self.log.log().digest_at(at) else {
                return;
            };
            before = digest;
        }
    }

    // Taking over.

    fn on_campaign(&mut self, ballot: Ballot) {
        let promised = self.log.promised();
        if is_above(&ballot, &promised) {
            self.promise(ballot, true);
        } else if ballot == promised && self.log.label() != ballot {
            // The report was lost, or the candidate asks again too soon.
            if let Some(report) = self.reported.as_ref().map(|r| r.said.clone()) {
                self.after(ballot.leader, report);
            }
        }
    }

    /// Rule 7. A leader whose log is not durable yet promises once it is, and
    /// proposes nothing until then.
    fn promise(&mut self, ballot: Ballot, tell: bool) {
        self.flush();
        match self.log.promise(&ballot) {
            Ok(report) => {
                self.wanted = None;
                self.reign = None;
                self.candidacy = None;
                self.taking = None;
                self.early = Early::default();
                self.room(ROW, 1);
                self.write_promise();
                self.then.push(Then::Promised(ballot));
                self.reported = None;
                if ballot.leader == self.domain.me {
                    self.start_candidacy(ballot);
                    self.then.push(Then::Heard(ballot, report));
                    for to in self.others() {
                        let say = Say::Campaign(ballot);
                        self.then.push(Then::Say(Send { to, say }));
                    }
                } else {
                    self.keep_report(ballot, &report);
                    if tell && let Some(report) = self.reported.as_ref().map(|r| r.said.clone()) {
                        self.after(ballot.leader, report);
                    }
                }
            }
            Err(Refusal::NotDurable) => {
                if self.wanted.is_none_or(|w| is_above(&ballot, &w)) {
                    self.wanted = Some(ballot);
                }
            }
            Err(_) => {}
        }
    }

    fn start_candidacy(&mut self, ballot: Ballot) {
        self.candidacy = Some(Candidacy {
            ballot,
            said: Vec::new(),
            elsewhere: BTreeSet::new(),
            counted: BTreeMap::new(),
            selected: None,
        });
    }

    fn keep_report(&mut self, ballot: Ballot, report: &Report) {
        let (Some(accepted), Some(executed)) =
            (self.place(report.accepted), self.place(self.log.decided()))
        else {
            return self.stop(Fault::Full);
        };
        let to = PeerId {
            replica: ballot.leader,
            incarnation: ReplicaIncarnation::ZERO,
        };
        let by_command = self.report_by_command(ballot, executed.position);
        self.reported = Some(Reported {
            ballot,
            said: FrameMessage::Report {
                ballot,
                replica: self.domain.me,
                store: self.domain.store,
                label: report.label,
                executed: executed.position,
                // A candidate that counts it goes by its log, which has what is decided.
                heard: executed.position,
                log: Some(LogReport {
                    start: self.domain.start,
                    accepted,
                    tail: report.tail.clone(),
                }),
            },
            pages: ServedReport::new(to, &by_command, self.domain.store),
        });
    }

    fn on_report(
        &mut self,
        ballot: Ballot,
        from: ReplicaId,
        counted: CountedStore,
        label: Ballot,
        log: LogReport,
    ) {
        if log.start != self.domain.start {
            return self.on_report_from_elsewhere(ballot, from, counted, label);
        }
        let Some(accepted) = self.index(log.accepted.position) else {
            return;
        };
        let report = Report {
            label,
            accepted,
            digest: log.accepted.digest,
            tail: log.tail,
        };
        self.hear(ballot, from, counted, report);
    }

    /// The report of a voter that has nothing of this log: its label is a per-command
    /// ballot, or a frame ballot whose log starts elsewhere.
    fn on_report_from_elsewhere(
        &mut self,
        ballot: Ballot,
        from: ReplicaId,
        counted: CountedStore,
        label: Ballot,
    ) {
        let report = Report {
            label,
            accepted: 0,
            digest: self.domain.start.digest,
            tail: Vec::new(),
        };
        let voter = self.number(&from);
        if let Some(candidacy) = self.candidacy.as_mut().filter(|c| c.ballot == ballot) {
            candidacy.elsewhere.insert(voter);
        }
        self.hear(ballot, from, counted, report);
    }

    fn hear(&mut self, ballot: Ballot, from: ReplicaId, counted: CountedStore, report: Report) {
        let voter = self.number(&from);
        let Some(candidacy) = self.candidacy.as_mut().filter(|c| c.ballot == ballot) else {
            return;
        };
        if candidacy.said.iter().any(|s| s.voter == voter) {
            return;
        }
        candidacy.said.push(Said { voter, report });
        candidacy.counted.insert(from, counted);
        self.select();
    }

    /// Rule 8, once a majority has reported. Whether it asks for the selection.
    fn select(&mut self) -> bool {
        let Some(candidacy) = self.candidacy.as_mut().filter(|c| c.selected.is_none()) else {
            return false;
        };
        let Some(best) = top(&candidacy.said, self.voters.len()) else {
            return false;
        };
        if candidacy.elsewhere.contains(&candidacy.said[best].voter) {
            // The newest label is a ballot that this log is not of. So no majority
            // installed the frame ballots before it, and nothing was decided in them.
            // What was, this voter does not read here: one that can has to stand.
            self.candidacy = None;
            return false;
        }
        let label = candidacy.said[best].report.label;
        let Some(of) = self.domain.configuration(&label) else {
            return false;
        };
        let fast: Vec<bool> = self
            .voters
            .iter()
            .map(|v| of.fast_set().contains(v))
            .collect();
        let found = select(&candidacy.said, best, &fast);
        let holder = self.voters[candidacy.said[found.holder].voter];
        candidacy.selected = Some(candidacy.counted.clone());
        if self.log.log().digest_at(found.end) == Some(found.digest) {
            self.bind(label, found.end, &found.digest, Vec::new());
        } else if let Some(fetch) = self
            .fetch(holder, found.end, found.digest)
            .filter(|_| holder != self.domain.me)
        {
            self.taking = Some((Purpose::Bind(label), fetch));
            self.ask(true, false);
            return true;
        } else {
            // It denies what this voter knows to be decided.
            self.candidacy = None;
        }
        false
    }

    /// Rule 9: who holds the selection gave nothing between two ticks. The
    /// candidate drops its report and selects again from who it still hears.
    /// Whether it asks for that.
    fn reselect(&mut self) -> bool {
        let Some((Purpose::Bind(_), fetch)) = &mut self.taking else {
            return false;
        };
        if !fetch.stalls() {
            return false;
        }
        let holder = fetch.holder;
        self.taking = None;
        self.pass_over(holder)
    }

    fn pass_over(&mut self, holder: ReplicaId) -> bool {
        let voter = self.number(&holder);
        if let Some(candidacy) = &mut self.candidacy {
            candidacy.said.retain(|s| s.voter != voter);
            candidacy.counted.remove(&holder);
            candidacy.selected = None;
        }
        self.select()
    }

    /// Rule 9, with every byte of the selection in hand.
    fn bind(&mut self, label: Ballot, from: usize, before: &Digest32, entries: Vec<LogEntry>) {
        let Some(candidacy) = self.candidacy.take() else {
            return;
        };
        let counted = candidacy.selected.unwrap_or_default();
        self.bind_with(candidacy.ballot, counted, label, from, before, entries);
    }

    fn bind_with(
        &mut self,
        ballot: Ballot,
        counted: BTreeMap<ReplicaId, CountedStore>,
        label: Ballot,
        from: usize,
        before: &Digest32,
        entries: Vec<LogEntry>,
    ) {
        self.flush();
        let list = names(&entries);
        let same = self.shared(from, &list);
        // A majority went on without it, or it promised a higher ballot.
        let Ok(end) = self.log.bind(&ballot, from, before, &list) else {
            return;
        };
        self.sync_end = end;
        self.installed(from, same, entries);
        self.counted.extend(&counted);
        let Some(through) = self.place(end) else {
            return self.stop(Fault::Full);
        };
        let sync = FrameMessage::Sync {
            ballot,
            source: label,
            start: self.domain.start,
            through,
            counted,
        };
        self.reign = self.new_reign(ballot, Some(sync));
        self.then.push(Then::Journaled(ballot, end));
        self.then.push(Then::Bound(ballot));
    }

    fn on_sync(&mut self, sync: Sync, start: Place, through: Place) {
        let ballot = sync.ballot;
        if start != self.domain.start || ballot.leader == self.domain.me {
            return;
        }
        let Some(end) = self.index(through.position) else {
            return;
        };
        let has = self.log.log().digest_at(end) == Some(through.digest);
        if self.log.follows(&ballot) {
            // The acknowledgement was lost. It is for the Sync's end, whatever
            // else this voter knows: the leader may know no more.
            if has && end <= self.log.accepted() {
                self.acknowledge(ballot, end);
            } else if end < self.gone() {
                // A ballot has one Sync, and this voter installed it.
                self.acknowledge_at(ballot, end, through);
            }
            return;
        }
        if is_above(&ballot, &self.log.promised()) {
            // It heard nothing of the candidate. A majority promised, so nobody
            // needs its report.
            self.promise(ballot, false);
        }
        if self.log.promised() != ballot {
            return;
        }
        if has {
            self.install(sync, end, &through.digest, Vec::new());
        } else if !matches!(&self.taking, Some((Purpose::Install(s), _)) if s.ballot == ballot)
            && let Some(fetch) = self.fetch(ballot.leader, end, through.digest)
        {
            self.taking = Some((Purpose::Install(sync), fetch));
            self.ask(true, false);
        }
    }

    /// Rule 10, with every byte of the Sync in hand.
    fn install(&mut self, sync: Sync, from: usize, before: &Digest32, entries: Vec<LogEntry>) {
        self.flush();
        let list = names(&entries);
        let same = self.shared(from, &list);
        // A late candidate's Sync is no fault.
        if let Ok(end) = self.log.install(&sync.ballot, from, before, &list) {
            self.sync_end = end;
            self.installed(from, same, entries);
            self.counted.extend(&sync.counted);
            self.acknowledge(sync.ballot, end);
        }
    }

    /// The step just taken made the log its first `from + same` commands, and what
    /// else there is of `entries`. That is durable in one step (rule 10): one
    /// batch, or the log row that switches staged rows in.
    fn installed(&mut self, from: usize, same: usize, mut entries: Vec<LogEntry>) {
        self.reign = None;
        self.taking = None;
        self.reported = None;
        // What it knows to be decided may go on past the Sync.
        let keep = if same < entries.len() {
            from + same
        } else {
            self.log.log().len()
        };
        let mut more = entries.split_off(same);
        let mut keep = keep;
        let before = self.crossing.take();
        if before.is_some() {
            // None of the log is in a row yet.
            self.kept_log.cut(keep);
            self.kept_log.extend(more);
            more = self.kept_log.take();
            keep = 0;
        }
        let (bytes, updates) = self.cost(keep, &more);
        if bytes <= self.domain.limits.batch && updates <= BATCH_UPDATES {
            self.room(bytes, updates);
            self.replace(keep, more, None);
            self.write_log_row();
            self.write_promise();
            self.forget(before.unwrap_or_default());
            return;
        }
        let ballot = self.log.label();
        self.cut(keep);
        self.kept_log.extend(more);
        debug_assert!(self.named(keep));
        let mut staged = Vec::new();
        let mut at = keep;
        while at < self.kept_log.end() {
            let end = at + portion(self.kept_log.since(at), self.domain.limits.frame);
            self.room(weight(self.kept_log.between(at, end)), 1);
            let Some((after, row)) = self.row(at, end, None) else {
                return;
            };
            self.write(staged_update(&ballot, after, &row));
            staged.push((at, end));
            at = end;
        }
        // The step.
        let stale = self.rows.split_off(&keep).into_keys().collect();
        self.room(self.crossing(keep) + 2 * ROW, 3);
        self.shorten(keep);
        self.staged = Some(keep);
        self.write_log_row();
        self.write_promise();
        self.move_staged(stale, staged);
        self.forget(before.unwrap_or_default());
    }

    /// Deletes the entries rows of another log, which follow positions before the
    /// start of this one.
    fn forget(&mut self, before: Vec<ExecutionPosition>) {
        let epoch = self.log.label().epoch;
        for after in before {
            self.delete(entries_key(epoch, after));
        }
    }

    /// Deletes the entries rows that a staged log left behind, and moves the
    /// staged rows, given by where each starts and ends, to entries rows. The log
    /// is the same after each batch.
    fn move_staged(&mut self, stale: Vec<usize>, staged: Vec<(usize, usize)>) {
        let ballot = self.log.label();
        for after in stale {
            if let Some(position) = self.position(after) {
                self.delete(entries_key(ballot.epoch, position));
            }
        }
        for (from, end) in staged {
            self.room(weight(self.kept_log.between(from, end)) + 2 * ROW, 3);
            self.write_row(from, end, None);
            self.written = end;
            if let Some(position) = self.position(from) {
                self.update(staged_key(&ballot, position), None);
            }
            self.staged = (end < self.kept_log.end()).then_some(end);
            self.write_log_row();
        }
        if self.staged.take().is_some() {
            // Nothing was staged: only rows past the log had to go.
            self.room(ROW, 1);
            self.write_log_row();
        }
    }

    // Catching up.

    /// What to ask for the log that ends at `end`: what follows the decided part.
    /// Nothing if it denies that.
    fn fetch(&self, holder: ReplicaId, end: usize, digest: Digest32) -> Option<Fetch> {
        let from = self.log.decided();
        let before = self.log.log().digest_at(from)?;
        (end > from).then_some(Fetch {
            holder,
            end,
            digest,
            from,
            before,
            at: before,
            held: Vec::new(),
            decided: None,
            ticked: None,
        })
    }

    /// Asks for the next part of the Sync or the selection that is being fetched,
    /// and of the decided log.
    fn ask(&mut self, taking: bool, learning: bool) {
        let takes = self.taking.iter().map(|(_, f)| f).filter(|_| taking);
        let asks: Vec<_> = takes
            .chain(self.learning.iter().filter(|_| learning))
            .map(|f| (f.holder, f.from + f.held.len(), f.end, f.digest))
            .collect();
        for (holder, after, end, digest) in asks {
            let (Some(after), Some(position)) = (self.position(after), self.position(end)) else {
                continue;
            };
            let log = Place { position, digest };
            self.say(holder, FrameMessage::PartRequest { after, log });
        }
    }

    fn on_part_request(&mut self, from: ReplicaId, after: ExecutionPosition, log: Place) {
        if let Some(part) = self.part(after, log) {
            self.say(from, part);
        } else if let (Some(after), Some(end)) = (self.index(after), self.index(log.position))
            && after < end.min(self.gone())
            && (end < self.gone() || self.log.log().digest_at(end) == Some(log.digest))
        {
            self.want_older(from, after, Lacks::Part(log));
        }
    }

    /// The next part of the log that ends at `log`, if this one has it in memory.
    pub(crate) fn part(&self, after: ExecutionPosition, log: Place) -> Option<FrameMessage> {
        let (after, end) = (self.index(after)?, self.index(log.position)?);
        if self.log.log().digest_at(end) != Some(log.digest) {
            return None;
        }
        let place = self.place(after).filter(|_| after <= end)?;
        let rest = self.kept_log.between(after, end);
        let entries = rest[..portion(rest, self.domain.limits.frame)].to_vec();
        Some(FrameMessage::Part {
            log,
            after: place,
            decided: self.in_use && after + entries.len() <= self.log.decided(),
            entries,
        })
    }

    // What is in the store alone.

    /// Drops from memory what the voter executed, but for the last of it
    /// ([`Limits::keep`]), and returns the names of what went. `executed` is how many
    /// of the log's commands it executed. The store has their rows: it serves who still
    /// lacks them ([`Machine::serve_older`]).
    ///
    /// Not before the log is in use. Until then the voter may have to leave it for one
    /// that starts elsewhere, which takes every row's place, and may answer for its
    /// commands to a candidate by command ([`Machine::report_by_command`]). Nor while rows
    /// are on their way to where the log row says that they are.
    pub fn drop_executed(&mut self, executed: usize) -> Vec<Entry> {
        let Limits {
            keep, keep_bytes, ..
        } = self.domain.limits;
        let keep = keep.max(1);
        let gone = self.gone();
        let most = executed.min(self.durable_end);
        if most.saturating_sub(gone) < and_more(keep) && self.kept_log.bytes() < self.drop_at
            || !self.in_use
            || self.staged.is_some()
            || self.is_crossing()
        {
            return Vec::new();
        }
        let mut bytes = 0;
        let last = self.kept_log.between(gone, most).iter().rev();
        let last = last.take(keep).take_while(|entry| {
            bytes += size(entry);
            bytes <= keep_bytes
        });
        // Never the last one that it executed: its successor names it.
        let mut first = most.saturating_sub(last.count().max(1));
        // What is being fetched goes on from there.
        let taking = self.taking.iter().map(|(_, fetch)| fetch);
        for fetch in taking.chain(&self.learning) {
            first = first.min(fetch.from);
        }
        // A cut writes again the row that it goes through, so rows stay whole.
        let row = self.rows.range(..=first).next_back();
        let first = row.map_or(gone, |(from, _)| *from);
        let mut names = Vec::new();
        if first > gone {
            // The log row says how much was accepted, so the rows go before it.
            self.flush();
            names.extend_from_slice(&self.names()[..first - gone]);
            if !self.log.drop_first(first) {
                return Vec::new();
            }
            self.kept_log.drop_first(first);
            self.rows = self.rows.split_off(&first);
            // The store moves their rows when it has this one.
            self.room(ROW, 1);
            self.write_log_row();
        }
        self.drop_at = and_more(keep_bytes.max(self.kept_log.bytes()));
        names
    }

    fn want_older(&mut self, to: ReplicaId, after: usize, what: Lacks) {
        // A voter asks again for what it was not given.
        let alike = |a: &Lacks, b: &Lacks| core::mem::discriminant(a) == core::mem::discriminant(b);
        self.older.retain(|o| o.to != to || !alike(&o.what, &what));
        self.older.push(Older { to, after, what });
    }

    /// Whether others lack what only the store has.
    pub const fn owes_older(&self) -> bool {
        !self.older.is_empty()
    }

    /// Says to them what `read` finds: the entries row that has the command after a
    /// position, with the position that the row follows. What it doesn't find they ask
    /// for again, as they do for the rest once they have this.
    pub fn serve_older(
        &mut self,
        mut read: impl FnMut(ExecutionPosition) -> Option<(ExecutionPosition, EntriesRowV1)>,
    ) {
        for Older { to, after, what } in core::mem::take(&mut self.older) {
            let mut rows = OLDER_ROWS;
            match what {
                // Unless it is elsewhere by now.
                Lacks::Frames(ballot, frames)
                    if self.leads() == Some(ballot) && self.sent_to(&to) == Some(after) =>
                {
                    let mut at = after;
                    for _ in 0..frames {
                        let end = self.gone();
                        let Some((after, entries)) = self.older(at, end, &mut rows, &mut read)
                        else {
                            break;
                        };
                        at += entries.len();
                        let bytes = sizes(&entries);
                        let frame = FrameMessage::Frame {
                            ballot,
                            after,
                            entries,
                        };
                        self.say(to, frame);
                        self.flies(to, at, bytes);
                    }
                }
                Lacks::Frames(..) => {}
                Lacks::Part(log) => {
                    let Some(end) = self.index(log.position) else {
                        continue;
                    };
                    if end < self.gone() && self.older_place(end, &mut read) != Some(log) {
                        continue;
                    }
                    let end = end.min(self.gone());
                    let part = self.older(after, end, &mut rows, &mut read);
                    if let Some((after, entries)) = part {
                        // What it dropped it had executed.
                        let part = FrameMessage::Part {
                            log,
                            after,
                            decided: true,
                            entries,
                        };
                        self.say(to, part);
                    }
                }
            }
        }
    }

    /// How far a voter that has this leader's Sync was sent the log.
    fn sent_to(&self, to: &ReplicaId) -> Option<usize> {
        let peer = self.reign.as_ref()?.peers.get(to)?;
        peer.acked.and(Some(peer.sent))
    }

    /// The commands after the first `from`, as many as a frame takes and none past the
    /// first `end`, and the place that they follow. It reads `rows` rows at most, and
    /// takes them off.
    fn older(
        &self,
        from: usize,
        end: usize,
        rows: &mut usize,
        read: &mut impl FnMut(ExecutionPosition) -> Option<(ExecutionPosition, EntriesRowV1)>,
    ) -> Option<(Place, Vec<LogEntry>)> {
        let most = self.domain.limits.frame;
        let (mut place, mut entries, mut bytes) = (None, Vec::new(), 0);
        while from + entries.len() < end && bytes <= most && *rows > 0 {
            *rows -= 1;
            let at = from + entries.len();
            let Some((before, mut rest)) = self.rest_of_row(at, read) else {
                break;
            };
            rest.truncate(end - at);
            place.get_or_insert(before);
            bytes += rest.iter().map(size).sum::<usize>();
            entries.append(&mut rest);
        }
        entries.truncate(portion(&entries, most));
        Some((place?, entries))
    }

    /// The place after the first `at` commands, which are in the store.
    fn older_place(
        &self,
        at: usize,
        read: &mut impl FnMut(ExecutionPosition) -> Option<(ExecutionPosition, EntriesRowV1)>,
    ) -> Option<Place> {
        match at.checked_sub(1) {
            Some(before) => {
                let (before, rest) = self.rest_of_row(before, read)?;
                before.after(rest.get(..1)?)
            }
            None => Some(self.domain.start),
        }
    }

    /// The row in the store that has the command after the first `at`, from there on, and
    /// the place there.
    fn rest_of_row(
        &self,
        at: usize,
        read: &mut impl FnMut(ExecutionPosition) -> Option<(ExecutionPosition, EntriesRowV1)>,
    ) -> Option<(Place, Vec<LogEntry>)> {
        let position = self.position(at)?;
        let (follows, mut row) = read(position)?;
        let skip = usize::try_from(position.get().checked_sub(follows.get())?).ok()?;
        if skip >= row.entries.len() {
            return None;
        }
        let rest = row.entries.split_off(skip);
        let start = Place {
            position: follows,
            digest: row.before,
        };
        Some((start.after(&row.entries)?, rest))
    }

    /// What a report says of its log, once all of that is durable.
    pub(crate) fn log_report(&self) -> Option<LogReport> {
        let report = self.log.report().ok()?;
        Some(LogReport {
            start: self.domain.start,
            accepted: self.place(report.accepted)?,
            tail: report.tail,
        })
    }

    /// Whether its promise is durable, and its log is in entries rows, as it is.
    pub(crate) fn is_settled(&self) -> bool {
        self.kept == Some(self.log.promised())
            && self.wanted.is_none()
            && self.staged.is_none()
            && self.written == self.kept_log.end()
            && self.waiting.is_empty()
            && !self.has_turn()
    }

    /// Its entries rows: what each follows, how many commands it has, and the ballot
    /// that it was accepted at. A voter that leaves the log deletes them, so it did not
    /// drop any: the log was never in use.
    pub(crate) fn entries_rows(
        &self,
    ) -> impl Iterator<Item = (ExecutionPosition, usize, Option<Ballot>)> + '_ {
        debug_assert_eq!(self.gone(), 0);
        let rows = self.rows.iter();
        rows.filter_map(|(from, (count, ballot))| Some((self.position(*from)?, *count, *ballot)))
    }

    /// A candidate by command counts this voter, and its label isn't the newest. Nothing
    /// was decided in its log, but a command there may have been decided before, by
    /// votes that rest on the payload that this voter has. Without that payload in some
    /// report the candidate could decide it as nothing (task-d121). So it reports what it
    /// did not execute, as a voter by command has what it took in and no more.
    ///
    /// The end of the configuration stays in its log. Only a frame ballot orders one, so
    /// it was not decided before either, and a ballot by command would execute it among
    /// others (rule 13).
    pub(crate) fn report_by_command(
        &self,
        ballot: Ballot,
        executed: ExecutionPosition,
    ) -> RecoveryReport {
        let from = self
            .index(executed)
            .unwrap_or(0)
            .saturating_sub(self.gone());
        let entries = self.entries().iter().zip(self.names()).skip(from);
        let entry = |(entry, name): (&LogEntry, &Entry)| {
            let goes = matches!(entry, LogEntry::Command(_)) && !name.is_end();
            goes.then(|| ReportEntry {
                command: name.command,
                phase: Phase::PreAccept,
                deps: Vec::new(),
                path: Digest32([0; 32]),
                paths: Vec::new(),
                seqnum: 0,
                keys: alloc::vec![CONSERVATIVE_KEY.to_vec()],
                payload_present: true,
                admission: Some(name.admission),
            })
        };
        RecoveryReport {
            replica: self.domain.me,
            ballot,
            committed_ballot: self.log.label(),
            entries: entries.filter_map(entry).collect(),
        }
    }

    /// The payloads of its log after `executed` that a voter takes along when it goes on
    /// by command: those of the commands that it reports then.
    pub(crate) fn payloads_after(&self, executed: ExecutionPosition) -> Vec<PayloadRecordV1> {
        let from = self
            .index(executed)
            .unwrap_or(0)
            .saturating_sub(self.gone());
        let entries = self.entries().iter().zip(self.names()).skip(from);
        let payload = |(entry, name): (&LogEntry, &Entry)| match entry {
            LogEntry::Command(payload) if !name.is_end() => Some(payload.clone()),
            _ => None,
        };
        entries.filter_map(payload).collect()
    }

    /// The payload of a command in its log.
    pub(crate) fn payload(&self, command: &CommandId) -> Option<&PayloadRecordV1> {
        match self.entry(self.position_of(command)?)? {
            LogEntry::Command(payload) => Some(payload),
            LogEntry::Nothing(_) => None,
        }
    }

    /// A candidate by command asks for the pages of that report. They are as it was at the
    /// promise, though the voter can learn more of its log since: pages of two reports
    /// don't go together.
    pub(crate) fn on_page_request(&mut self, from: ReplicaId, ballot: Ballot, asked: &[u32]) {
        for page in self.reported_pages(from, ballot, asked).unwrap_or_default() {
            self.say_by_command(from, ProtocolMessage::ReportPage(page));
        }
    }

    /// The pages of the report that it gave for `ballot`, if it gave one.
    pub(crate) fn reported_pages(
        &self,
        from: ReplicaId,
        ballot: Ballot,
        asked: &[u32],
    ) -> Option<Vec<ReportPage>> {
        let reported = self.reported.as_ref().filter(|r| r.ballot == ballot)?;
        Some(reported.pages.answer(from, ballot, asked))
    }

    /// It asks for payloads that the report has.
    pub(crate) fn on_payload_request(&mut self, from: ReplicaId, commands: &[CommandId]) {
        let leader = self.reported.as_ref().map(|r| r.ballot.leader);
        if leader != Some(from) {
            return;
        }
        let held = |c: &CommandId| {
            Some(ProtocolMessage::PayloadResponse {
                command: *c,
                payload: self.payload(c)?.clone(),
            })
        };
        let held = commands.iter().filter_map(held).take(MAX_PAYLOAD_TRANSFER);
        for payload in held.collect::<Vec<_>>() {
            self.say_by_command(from, payload);
        }
    }

    fn on_part(
        &mut self,
        from: ReplicaId,
        (log, after): (Place, Place),
        decided: bool,
        entries: Vec<LogEntry>,
    ) {
        let (Some(end), Some(start)) = (self.index(log.position), self.index(after.position))
        else {
            return;
        };
        let fits = |f: &Fetch| {
            f.holder == from
                && f.end == end
                && f.digest == log.digest
                && start == f.from + f.held.len()
        };
        let (mut takes, mut learns) = (false, false);
        // A voter on its way writes nothing before its step, so it holds all of it.
        let decided = decided && !self.is_crossing();
        if let Some((purpose, mut fetch)) = self.taking.take_if(|(_, f)| fits(f)) {
            self.learn_held(&mut fetch, &after);
            match fetch.take(&after, decided, entries.clone()) {
                Some(true) => match purpose {
                    Purpose::Install(sync) => {
                        self.install(sync, fetch.from, &fetch.before, fetch.held);
                    }
                    Purpose::Bind(label) => {
                        self.bind(label, fetch.from, &fetch.before, fetch.held);
                    }
                },
                Some(false) => {
                    self.taking = Some((purpose, fetch));
                    takes = true;
                }
                // Another log than was asked for, or one that denies what is
                // decided.
                None => {
                    if matches!(purpose, Purpose::Bind(_)) {
                        self.pass_over(from);
                    }
                }
            }
        }
        if let Some(mut fetch) = self.learning.take_if(|f| fits(f)) {
            self.learn_held(&mut fetch, &after);
            match fetch.take(&after, decided, entries) {
                Some(true) => {
                    self.learn(fetch.from, &fetch.before, fetch.held);
                    self.fetch_further();
                }
                Some(false) => {
                    self.learning = Some(fetch);
                    learns = true;
                }
                None => self.fetch_further(),
            }
        }
        self.ask(takes, learns);
    }

    /// Rule 6 for what is held of a log, as far as its holder said that it is decided. So
    /// a voter that lacks much of the log doesn't have it all in memory at once. The part
    /// that comes after what is held names its digest, so it has every byte of it.
    fn learn_held(&mut self, fetch: &mut Fetch, after: &Place) {
        let Some((count, end)) = fetch.decided.take_if(|_| after.digest == fetch.at) else {
            return;
        };
        let rest = fetch.held.split_off(count);
        let held = core::mem::replace(&mut fetch.held, rest);
        self.in_use = true;
        self.learn(fetch.from, &fetch.before, held);
        (fetch.from, fetch.before) = (fetch.from + count, end);
    }

    /// Says again what seems lost. Whoever calls this waits longer than a round
    /// trip between two calls.
    pub fn tick(&mut self) {
        let asked = self.reselect();
        if let Some(candidacy) = &self.candidacy {
            let ballot = candidacy.ballot;
            let said: Vec<usize> = candidacy.said.iter().map(|s| s.voter).collect();
            for to in self.others() {
                // Only once the voter itself has promised durably.
                if !said.is_empty() && !said.contains(&self.number(&to)) {
                    let say = Say::Campaign(ballot);
                    self.sends.push(Send { to, say });
                }
            }
        }
        self.ask(!asked, false);
        // Who has the decided log gave nothing between two ticks. Whoever says
        // next how far it goes is asked instead.
        if self.learning.as_mut().is_some_and(Fetch::stalls) {
            self.fetch_further();
        } else {
            self.ask(false, true);
        }
        let Some(reign) = self.reign.as_mut().filter(|r| r.bound) else {
            return;
        };
        let sync = reign.sync.clone();
        let mut unsynced = Vec::new();
        for (to, peer) in &mut reign.peers {
            if peer.acked.is_none() {
                unsynced.push(*to);
                continue;
            }
            peer.silent += u32::from(!peer.flying.is_empty());
            if peer.refused || peer.silent >= peer.patience {
                // What was refused took nothing of the link, so it may go at each tick.
                peer.patience = if peer.refused {
                    SILENT
                } else {
                    MOST_SILENT.min(2 * peer.patience)
                };
                peer.refused = false;
                peer.asking = true;
                peer.go_back();
            }
        }
        reign.announced = 0;
        if let Some(sync) = sync {
            for to in unsynced {
                self.say(to, sync.clone());
            }
        }
        for to in self.synced() {
            self.stream(to);
        }
    }

    /// There is a new link to the voter. What was on its way over the last one is lost,
    /// and so is what either said there.
    pub fn linked(&mut self, to: ReplicaId) {
        if let Some(peer) = self.reign.as_mut().and_then(|r| r.peers.get_mut(&to)) {
            if peer.acked.is_some() {
                peer.refused = false;
                peer.asking = false;
                peer.go_back();
                self.stream(to);
            }
        } else {
            let label = self.log.label();
            if label.leader == to && self.log.follows(&label) && !self.is_crossing() {
                self.acknowledge(label, self.log.accepted());
            }
        }
    }

    /// A message to the voter was not sent. If that was a frame, those behind it are of
    /// no use there, so nothing goes until the next tick.
    pub fn unsent(&mut self, to: ReplicaId) {
        if let Some(peer) = self.reign.as_mut().and_then(|r| r.peers.get_mut(&to)) {
            peer.refused = true;
        }
    }

    // The turn.

    /// The batch is durable, and all before it.
    pub fn durable(&mut self, id: u64) {
        while self.waiting.front().is_some_and(|w| w.id <= id) {
            let Some(batch) = self.waiting.pop_front() else {
                break;
            };
            self.done = batch.id;
            self.durable_end = batch.end;
            for then in batch.then {
                self.carry_out(then);
            }
        }
        if let Some(ballot) = self.wanted.take() {
            self.promise(ballot, true);
        }
        self.advance();
    }

    fn carry_out(&mut self, then: Then) {
        match then {
            Then::Say(send) => self.sends.push(send),
            Then::Promised(ballot) => self.kept = Some(ballot),
            Then::Heard(ballot, report) => {
                let counted = CountedStore {
                    incarnation: self.domain.incarnation,
                    store: self.domain.store,
                };
                self.hear(ballot, self.domain.me, counted, report);
            }
            Then::Journaled(ballot, end) => {
                if self.log.leads() && self.log.label() == ballot && self.log.journaled(end) {
                    let me = self.number(&self.domain.me);
                    if let Some(reign) = self.reign_of(&ballot) {
                        reign.votes.accept(me, end);
                    }
                }
            }
            Then::Bound(ballot) => {
                if let Some(reign) = self.reign_of(&ballot) {
                    reign.bound = true;
                    if let Some(sync) = reign.sync.clone() {
                        for to in self.others() {
                            self.say(to, sync.clone());
                        }
                    }
                }
            }
        }
    }

    /// Ends the turn: what to write, and what to send now.
    pub fn turn(&mut self) -> Turn {
        if self.fault.is_some() {
            return Turn::default();
        }
        loop {
            self.flush();
            self.vote_ahead();
            if let Some((ballot, _, through)) = self.ack.take() {
                let message = FrameMessage::Accepted {
                    ballot,
                    replica: self.domain.me,
                    through,
                };
                self.after(ballot.leader, message);
            }
            if !self.updates.is_empty() || self.then.is_empty() {
                break;
            }
            let then = core::mem::take(&mut self.then);
            let sealed = self.sealed.last_mut().map(|b| &mut b.then);
            if let Some(last) = sealed.or(self.waiting.back_mut().map(|b| &mut b.then)) {
                last.extend(then);
                break;
            }
            // All that it waits for is durable.
            for then in then {
                self.carry_out(then);
            }
            self.advance();
        }
        self.announce();
        if self.fault.is_some() {
            return Turn::default();
        }
        self.seal();
        let mut batches = Vec::new();
        for Sealed { updates, end, then } in core::mem::take(&mut self.sealed) {
            self.last += 1;
            let id = self.last;
            self.waiting.push_back(Waiting { id, end, then });
            let update = |((collection, key), value)| StoreUpdate {
                collection,
                key,
                value,
            };
            let updates = updates.into_iter().map(update).collect();
            batches.push(Batch { id, updates });
        }
        Turn {
            batches,
            sends: core::mem::take(&mut self.sends),
        }
    }

    /// Ends the batch: what comes next goes in another.
    fn seal(&mut self) {
        if !self.updates.is_empty() {
            self.pending = 0;
            self.sealed.push(Sealed {
                updates: core::mem::take(&mut self.updates),
                end: self.written,
                then: core::mem::take(&mut self.then),
            });
        }
    }

    /// Before a step that writes so much, and has to be in one batch.
    fn room(&mut self, bytes: usize, updates: usize) {
        if self.pending + bytes > self.domain.limits.batch
            || self.updates.len() + updates > BATCH_UPDATES
        {
            self.seal();
        }
    }

    /// Rule 6: the leader tells the others its frontier.
    fn announce(&mut self) {
        let end = self.log.decided();
        let Some(through) = self.place(end) else {
            return;
        };
        let Some(reign) = self.reign.as_mut().filter(|r| r.bound && r.announced < end) else {
            return;
        };
        reign.announced = end;
        let ballot = reign.ballot;
        let start = self.domain.start.position;
        for to in self.synced() {
            let decided = FrameMessage::Decided {
                ballot,
                start,
                through,
            };
            self.say(to, decided);
        }
    }

    /// Writes what the turn added to the log. A leader's frames leave at once.
    fn flush(&mut self) {
        while self.written < self.kept_log.end() {
            let from = self.written;
            let label = self.log.label();
            let leads = self.log.leads();
            let end = from + portion(self.kept_log.since(from), self.domain.limits.frame);
            self.room(weight(self.kept_log.between(from, end)), 1);
            self.write_row(from, end, leads.then_some(label));
            self.written = end;
            if leads {
                for to in self.synced() {
                    self.stream(to);
                }
                self.then.push(Then::Journaled(label, end));
            }
        }
    }

    /// Rule 5: votes for the commands taken ahead in this turn that are still in
    /// the tail. One that went, or was accepted, or that a promise followed,
    /// needs no vote any more.
    fn vote_ahead(&mut self) {
        let Some(from) = self.ahead.take() else {
            return;
        };
        let label = self.log.label();
        let from = from.max(self.log.accepted());
        if from >= self.kept_log.end() || !self.log.follows(&label) {
            return;
        }
        let log = self.log.log();
        let ends = from + 1..=self.kept_log.end();
        let digests = ends.filter_map(|n| log.digest_at(n)).collect();
        let Some(first) = self.position(from + 1) else {
            return self.stop(Fault::Full);
        };
        let message = FrameMessage::Ahead {
            ballot: label,
            replica: self.domain.me,
            first,
            digests,
        };
        self.after(label.leader, message);
    }

    // The log and its rows.

    /// How many of `entries` the log has where they stand, after `from`. It can't tell of
    /// those that it dropped. They are decided, so a step that takes `entries` agrees with
    /// them, and no other uses this.
    fn shared(&self, from: usize, entries: &[Entry]) -> usize {
        let dropped = self.gone().saturating_sub(from).min(entries.len());
        let from = (from + dropped).checked_sub(self.gone());
        let ours = from.and_then(|from| self.names().get(from..));
        let ours = ours.unwrap_or_default().iter().zip(&entries[dropped..]);
        dropped + ours.take_while(|(a, b)| a == b).count()
    }

    /// The step just taken left of the log what `entries` agree with, `same` of
    /// them after `from`, and put the others there.
    /// There is room after it for the log row.
    fn keep(&mut self, from: usize, same: usize, mut entries: Vec<LogEntry>, by: Option<Ballot>) {
        entries.drain(..same);
        let (bytes, updates) = self.cost(from + same, &entries);
        self.room(bytes, updates);
        self.replace(from + same, entries, by);
    }

    /// What a cut after the first `keep` commands takes at most, with `more` after
    /// it, the log row and the promise.
    fn cost(&self, keep: usize, more: &[LogEntry]) -> (usize, usize) {
        let cut = self.rows.range(keep..).count();
        let bytes = self.crossing(keep) + weight(more) + (cut + 2) * ROW;
        (bytes, cut + more.len() + 3)
    }

    /// The row that goes on past the first `keep` commands: where it starts, and
    /// who accepted it.
    fn over(&self, keep: usize) -> Option<(usize, Option<Ballot>)> {
        let (&after, &(count, accepted)) = self.rows.range(..keep).next_back()?;
        (after + count > keep).then_some((after, accepted))
    }

    /// What writing that row again takes at most.
    fn crossing(&self, keep: usize) -> usize {
        let row = self.over(keep);
        row.map_or(0, |(after, _)| weight(self.kept_log.between(after, keep)))
    }

    /// Writes that row again, as far as it is kept.
    fn shorten(&mut self, keep: usize) {
        if let Some((after, accepted)) = self.over(keep) {
            self.write_row(after, keep, accepted);
        }
    }

    /// The log's bytes are its first `keep` commands.
    fn cut(&mut self, keep: usize) {
        if keep < self.kept_log.end() {
            self.kept_log.cut(keep);
            // It no longer has what this turn would have acknowledged.
            if self.ack.is_some_and(|(_, end, _)| end > keep) {
                self.ack = None;
            }
            self.durable_end = self.durable_end.min(keep);
            for batch in &mut self.waiting {
                batch.end = batch.end.min(keep);
            }
            for batch in &mut self.sealed {
                batch.end = batch.end.min(keep);
            }
        }
        self.written = keep;
    }

    /// The log's bytes and rows are its first `keep` commands and `more`.
    fn replace(&mut self, keep: usize, more: Vec<LogEntry>, by: Option<Ballot>) {
        let epoch = self.log.label().epoch;
        for (after, _) in self.rows.split_off(&keep) {
            if let Some(position) = self.position(after) {
                self.update(entries_key(epoch, position), None);
            }
        }
        self.shorten(keep);
        self.cut(keep);
        self.kept_log.extend(more);
        while self.written < self.kept_log.end() {
            let rest = self.kept_log.since(self.written);
            let end = self.written + portion(rest, self.domain.limits.frame);
            self.write_row(self.written, end, by);
            self.written = end;
        }
        debug_assert!(self.named(keep));
    }

    /// Whether the log's names are its entries' own, from `from` on.
    fn named(&self, from: usize) -> bool {
        let own = self.kept_log.since(from).iter().map(LogEntry::entry);
        let names = &self.names()[from - self.gone()..];
        self.names().len() == self.entries().len() && own.eq(names.iter().copied())
    }

    /// The entries row of what follows the first `from`, through `end`.
    fn write_row(&mut self, from: usize, end: usize, accepted: Option<Ballot>) {
        if let Some((after, row)) = self.row(from, end, accepted) {
            self.rows.insert(from, (end - from, accepted));
            self.write(entries_update(self.log.label().epoch, after, &row));
        }
    }

    /// What such a row holds, and the position that it follows.
    fn row(
        &mut self,
        from: usize,
        end: usize,
        accepted: Option<Ballot>,
    ) -> Option<(ExecutionPosition, EntriesRowV1)> {
        let (Some(after), Some(_)) = (self.place(from), self.position(end)) else {
            self.stop(Fault::Full);
            return None;
        };
        let row = EntriesRowV1 {
            before: after.digest,
            accepted,
            entries: self.kept_log.between(from, end).to_vec(),
        };
        Some((after.position, row))
    }

    fn write_log_row(&mut self) {
        let staged = self.staged.map(|from| self.place(from));
        let places = (self.place(self.gone()), self.place(self.log.accepted()));
        let ((Some(from), Some(accepted)), None | Some(Some(_))) = (places, staged) else {
            return self.stop(Fault::Full);
        };
        let row = LogRowV1 {
            label: self.log.label(),
            start: self.domain.start,
            from,
            accepted,
            staged: staged.flatten(),
        };
        self.write(log_update(row.label.epoch, &row));
    }

    fn write_promise(&mut self) {
        let row = PromiseRecordV1 {
            promised: self.log.promised(),
            synced: self.log.label(),
        };
        self.write(promise_update(row.promised.epoch, &row));
    }

    fn write(&mut self, update: Result<StoreUpdate, EngineError>) {
        match update {
            Ok(update) => self.update(update.key, update.value),
            Err(error) => self.stop(Fault::Row(error)),
        }
    }

    /// Deletes a row that is not of the log.
    fn delete(&mut self, key: Vec<u8>) {
        self.room(ROW, 1);
        self.update(key, None);
    }

    fn update(&mut self, key: Vec<u8>, value: Option<Vec<u8>>) {
        self.update_in(Collection::ProtocolV1.id(), key, value);
    }

    fn update_in(&mut self, collection: CollectionId, key: Vec<u8>, value: Option<Vec<u8>>) {
        let takes = |value: &Option<Vec<u8>>| value.as_ref().map_or(0, Vec::len);
        self.pending += key.len() + takes(&value);
        let key_bytes = key.len();
        if let Some(old) = self.updates.insert((collection, key), value) {
            self.pending -= key_bytes + takes(&old);
        }
    }

    fn stop(&mut self, fault: Fault) {
        self.fault.get_or_insert(fault);
    }

    // Small things.

    fn new_reign(&self, ballot: Ballot, sync: Option<FrameMessage>) -> Option<Reign> {
        let of = self.domain.configuration(&ballot)?;
        let fast = self.voters.iter().map(|v| of.fast_set().contains(v));
        // A domain's voters all start with the first ballot's empty Sync.
        let peer = Peer::new(if sync.is_some() { None } else { Some(0) });
        Some(Reign {
            ballot,
            votes: VoteCount::new(self.number(&self.domain.me), fast.collect())?,
            peers: self
                .others()
                .into_iter()
                .map(|v| (v, peer.clone()))
                .collect(),
            sync,
            bound: false,
            announced: 0,
        })
    }

    fn reign_of(&mut self, ballot: &Ballot) -> Option<&mut Reign> {
        self.reign.as_mut().filter(|r| r.ballot == *ballot)
    }

    /// The end of a frame that this follower accepted at the ballot.
    fn acknowledge(&mut self, ballot: Ballot, end: usize) {
        match self.place(end) {
            Some(place) => self.acknowledge_at(ballot, end, place),
            None => self.stop(Fault::Full),
        }
    }

    fn acknowledge_at(&mut self, ballot: Ballot, end: usize, place: Place) {
        match &self.ack {
            Some((of, before, _)) if *of == ballot && *before >= end => {}
            _ => self.ack = Some((ballot, end, place)),
        }
    }

    /// Sends the voter what it was not sent yet, while there is room for more on the
    /// way to it. The rest goes as it acknowledges.
    fn stream(&mut self, to: ReplicaId) {
        let (frame, written) = (self.domain.limits.frame, self.written);
        loop {
            let reign = self.reign.as_ref().filter(|r| r.bound);
            let peer = reign.and_then(|r| r.peers.get(&to));
            let Some(peer) = peer.filter(|p| p.acked.is_some() && !p.refused) else {
                return;
            };
            let (from, flies) = (peer.sent, !peer.flying.is_empty());
            if from >= written || flies && peer.asking {
                return;
            }
            if from < self.gone() {
                // So much is read from the store once for what was read last.
                if !flies {
                    let frames = if peer.asking { 1 } else { FLYING };
                    let ballot = self.log.label();
                    self.want_older(to, from, Lacks::Frames(ballot, frames));
                }
                return;
            }
            let rest = self.kept_log.between(from, written);
            let end = from + portion(rest, frame);
            let bytes = sizes(self.kept_log.between(from, end));
            if flies && peer.bytes + bytes > FLYING * frame {
                return;
            }
            self.send_frame(to, from, end);
            self.flies(to, end, bytes);
        }
    }

    /// The voter was sent a frame that ends there.
    fn flies(&mut self, to: ReplicaId, end: usize, bytes: usize) {
        if let Some(peer) = self.reign.as_mut().and_then(|r| r.peers.get_mut(&to)) {
            peer.fly(end, bytes);
        }
    }

    fn send_frame(&mut self, to: ReplicaId, from: usize, end: usize) {
        let (Some(after), ballot) = (self.place(from), self.log.label()) else {
            return self.stop(Fault::Full);
        };
        let entries = self.kept_log.between(from, end).to_vec();
        self.say(
            to,
            FrameMessage::Frame {
                ballot,
                after,
                entries,
            },
        );
    }

    fn say(&mut self, to: ReplicaId, message: FrameMessage) {
        let say = Say::Frame(message);
        self.sends.push(Send { to, say });
    }

    fn say_by_command(&mut self, to: ReplicaId, message: ProtocolMessage) {
        let say = Say::ByCommand(Box::new(message));
        self.sends.push(Send { to, say });
    }

    /// Says it once this turn's rows are durable.
    fn after(&mut self, to: ReplicaId, message: FrameMessage) {
        let say = Say::Frame(message);
        self.then.push(Then::Say(Send { to, say }));
    }

    fn others(&self) -> Vec<ReplicaId> {
        let me = self.domain.me;
        self.voters.iter().copied().filter(|v| *v != me).collect()
    }

    /// The voters that have this leader's Sync.
    fn synced(&self) -> Vec<ReplicaId> {
        let Some(reign) = self.reign.as_ref().filter(|r| r.bound) else {
            return Vec::new();
        };
        let peers = reign.peers.iter();
        peers
            .filter(|(_, p)| p.acked.is_some())
            .map(|(v, _)| *v)
            .collect()
    }

    /// A voter's number, or one past them all.
    fn number(&self, voter: &ReplicaId) -> usize {
        self.voters
            .binary_search(voter)
            .unwrap_or(self.voters.len())
    }

    fn position(&self, n: usize) -> Option<ExecutionPosition> {
        let n = u64::try_from(n).ok()?;
        let position = self.domain.start.position.get().checked_add(n)?;
        ExecutionPosition::new(position).ok()
    }

    fn place(&self, n: usize) -> Option<Place> {
        Some(Place {
            position: self.position(n)?,
            digest: self.log.log().digest_at(n)?,
        })
    }

    fn index(&self, position: ExecutionPosition) -> Option<usize> {
        let n = position
            .get()
            .checked_sub(self.domain.start.position.get())?;
        usize::try_from(n).ok()
    }
}

impl Fetch {
    /// Whether nothing came between the last tick and this one.
    fn stalls(&mut self) -> bool {
        let held = Some(self.from + self.held.len());
        let stalls = self.ticked == held;
        self.ticked = held;
        stalls
    }

    /// Takes the next part. Returns whether that was the last, or nothing if it
    /// is not of the log that was asked for.
    fn take(&mut self, after: &Place, decided: bool, entries: Vec<LogEntry>) -> Option<bool> {
        if after.digest != self.at {
            return None;
        }
        let part = after.after(&entries)?;
        self.at = part.digest;
        self.held.extend(entries);
        if decided {
            self.decided = Some((self.held.len(), self.at));
        }
        match (self.from + self.held.len()).cmp(&self.end) {
            core::cmp::Ordering::Less => Some(false),
            core::cmp::Ordering::Equal if self.at == self.digest => Some(true),
            _ => None,
        }
    }
}
