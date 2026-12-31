//! Bringing a lagging voter up from a peer's executed history (task-d08):
//! the two runtime halves the protocol machine does not hold.
//!
//! The donor half answers a [`coord_consensus::ProtocolMessage::CatchUpRequest`]
//! from its own durable rows. Its store keys `execution_v1` and
//! `payload_v1` by position (task-d113, step 2), so a page is one range of
//! the executed rows and a read of each command's payload and dependency
//! row: no order of the whole table is held in memory, as it was while
//! the table was keyed by command.
//!
//! The requester half, [`Pacer`], decides when a voter asks and whom. A
//! voter that has held work it is not executing for [`STILL_FOR`], and
//! whose frontier has not moved in that time (by less than a page, if it
//! holds a page or more), asks the
//! leader; one that is not answered asks the other voters in turn. A
//! voter asks after it starts, whatever it holds, since a restart can
//! leave it behind holding nothing -- it probes -- and goes on asking
//! until a donor answers (#312 finding 3). A donor with nothing past the
//! ask says so, with its frontier and no command, so silence is always
//! an ask or an answer lost: after a round of every voter with no answer
//! the probe goes on every [`PROBE_RETRY`], and never ends on silence.
//! Before, a donor with nothing to give answered nothing, so a round
//! with no page read as nothing to fetch and ended the probe, and a voter
//! whose probes were all lost stayed behind in a quiet domain (#98, Codex
//! on the carry; #312 finding 3). A voter probes again when a link to
//! another voter comes back ([`Pacer::reconnected`]), since it heard
//! nothing while the link was down, and once every [`LEVEL_CHECK`] while
//! it is level and holds nothing. A voter whose chain of asks is open --
//! a donor said it had more than the voter executed -- asks on after a
//! round with no page too, every [`CHAIN_RETRY`] (task-d25 review). An
//! ask the machine would not send is not counted (#312 finding 3). The
//! machine asks again at once when a full page is executed, so the pacer
//! is the floor for an ask nobody answered, not the rate a voter catches
//! up at.
//!
//! "Less than a page", not "not at all" (task-d94): a voter restarted
//! behind, holding pre-acceptances the others decided long ago, executes
//! one each time the leader's re-send lets it decide one, every 250 ms.
//! Its frontier never stays put for a second, so a pacer that waited for
//! a still frontier never asked, and the voter crept through hundreds of
//! commands at the re-send's pace where a page would have taken 64 at a
//! time.
//!
//! Only for a voter holding a page or more (#189 review): one with a few
//! commands always in flight, on a slow link or under overlapping load,
//! holds work on every turn and executes fewer than a page a window, and
//! is not behind. It keeps the rule it had, any movement starting the
//! window over, and asks only when its frontier stands still. What a
//! voter holds is counted by a scan of its table, so the pacer counts it
//! only on a turn that may ask; every other turn reads the frontier
//! alone.

use std::time::{Duration, Instant};

use coord_consensus::frames::wire::LogEntry;
use coord_consensus::{CatchUpEntry, CommandRecord, MAX_CATCH_UP_BYTES, MAX_CATCH_UP_COMMANDS};
use coord_storage::views::ViewBudget;
use coord_storage::{Applier, Persistence};
use coord_types::CommandId;
use coord_types::ids::{ConfigurationEpoch, ExecutionPosition, ReplicaId};

/// How long a voter holding work it does not execute waits, with its
/// frontier moving by less than a page ([`MAX_CATCH_UP_COMMANDS`]),
/// before it asks a peer for what it is missing.
pub const STILL_FOR: Duration = Duration::from_secs(1);

/// How long an ask goes unanswered before the next one, to the next
/// donor.
pub const UNANSWERED: Duration = Duration::from_secs(1);

/// How many unanswered asks go to the leader before the other voters are
/// asked in turn.
pub const LEADER_ASKS: u32 = 2;

/// How often a voter whose catch-up chain is open asks once a round of
/// every voter brought no page (task-d25 review). A donor with nothing
/// past an ask answers nothing, so such a round reads as nobody having
/// more; but an open chain says a donor had more than this voter has
/// executed, so the round was lost, not empty. Before, the voter gave the
/// chain up there and, in a domain with no traffic for it, stayed behind
/// until some arrived. It asks on at this period until a page reaches a
/// frontier or it executes as far as the chain was owed.
pub const CHAIN_RETRY: Duration = Duration::from_secs(10);

/// How often a voter probing with nothing held asks once a round of every
/// voter brought no answer (#312 finding 3): [`CHAIN_RETRY`]'s period.
/// Silence is an ask or an answer lost, never a donor with nothing past
/// the ask, which says so, so the probe goes on at this period until an
/// answer comes.
pub const PROBE_RETRY: Duration = CHAIN_RETRY;

/// How long a voter level with a donor, holding nothing, waits before it
/// probes again (#312 finding 3). A voter can fall behind with no sign it
/// can see -- the leader's frames to it lost, with no link going down and
/// nothing left in the leader's table for it -- and in a domain with no
/// writes nothing else would show it. One ask a minute, answered with a
/// few bytes, bounds how long that lasts.
pub const LEVEL_CHECK: Duration = Duration::from_secs(60);

/// What a voter holds at the start of a window, at least, to count as
/// behind while it moves (#98, 6807495802): two pages. A follower keeping
/// up holds a few commands in flight; one a thousand behind executing the
/// live stream holds its whole gap.
///
/// What it holds is what a donor could give it: decided work it has not
/// executed (`Machine::decided_unexecuted_held`), never work still in
/// flight. A follower at full load holds hundreds of commands not yet
/// committed, and counted, they made it look behind (#236 review).
pub const BEHIND_HELD: usize = 2 * MAX_CATCH_UP_COMMANDS;

/// How many windows in a row have to find a voter moving without closing
/// its gap before it counts as behind (#236 review): two. One window's
/// reading is a moment of a load that comes and goes.
pub const BEHIND_WINDOWS: u8 = 2;

/// The page a donor sends for `after` (task-d08): the commands it
/// executed after `after` and through `through`, read from its durable
/// rows, contiguous, at most [`MAX_CATCH_UP_COMMANDS`] of them and at most
/// [`MAX_CATCH_UP_BYTES`] beyond the first.
///
/// The commands are one range of `execution_v1` (task-d113, step 2).
/// Stops at a gap in the positions, and at the first command whose
/// payload it cannot read: the page is a prefix of what the donor can
/// show, never a page with a hole.
///
/// An empty page says why ([`NoPage`]), which the donor counts (task-d106
/// step 0).
pub fn page<P: Persistence>(
    applier: &Applier<P>,
    epoch: ConfigurationEpoch,
    after: ExecutionPosition,
    through: ExecutionPosition,
) -> Result<Vec<CatchUpEntry>, NoPage> {
    let Ok(gated) = applier.store().reader().snapshot() else {
        return Err(NoPage::Snapshot);
    };
    let Ok(rows) = coord_storage::protocol::executed_between(
        gated.view(),
        after,
        through,
        MAX_CATCH_UP_COMMANDS,
        ViewBudget::default(),
    ) else {
        return Err(NoPage::FirstRow);
    };
    // A store with no row at the position after `after` -- one that
    // forgot a prefix -- cannot start a contiguous page.
    if rows
        .first()
        .is_none_or(|(position, _)| position.get() != after.get().saturating_add(1))
    {
        return Err(NoPage::OrderAbove);
    }
    let mut entries = Vec::new();
    let mut bytes = 0usize;
    let mut next = after.get().saturating_add(1);
    for (position, row) in rows {
        if position.get() != next {
            break;
        }
        next = next.saturating_add(1);
        let Ok(Some(entry)) =
            coord_storage::protocol::catch_up_entry_at(&gated, epoch, &row.command, row.executed)
        else {
            break;
        };
        let len = entry.encoded_len();
        if !entries.is_empty() && bytes.saturating_add(len) > MAX_CATCH_UP_BYTES {
            break;
        }
        bytes = bytes.saturating_add(len);
        entries.push(entry);
    }
    if entries.is_empty() {
        return Err(NoPage::FirstRow);
    }
    Ok(entries)
}

/// What this voter executed after `after` through `through`, as entries of a frame
/// log. `None` if its store doesn't show all of it.
pub fn executed_log<P: Persistence>(
    applier: &Applier<P>,
    epoch: ConfigurationEpoch,
    after: ExecutionPosition,
    through: ExecutionPosition,
) -> Option<Vec<LogEntry>> {
    let mut log = Vec::new();
    let mut at = after;
    while at < through {
        for entry in page(applier, epoch, at, through).ok()? {
            at = entry.position;
            log.push(match entry.payload {
                Some(payload) => LogEntry::Command(payload),
                None => LogEntry::Nothing(entry.command),
            });
        }
    }
    Some(log)
}

/// Why a donor had no page for an ask (task-d106 step 0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoPage {
    /// It holds no executed row at the position after the one asked: a
    /// store that forgot a prefix.
    OrderAbove,
    /// No snapshot of its store could be taken.
    Snapshot,
    /// The executed rows could not be read, or the first command's
    /// payload could not.
    FirstRow,
}

/// The dependency rows of commands this node executed and its machine
/// forgot, which a campaign waits on (task-d77), read as a page is: each
/// command's decided record from catch-up's entry, or none where the store
/// keeps no executed row, payload or dependency row for it, or cannot be
/// read. A campaign given none for a command is refused.
pub fn executed_rows<P: Persistence>(
    applier: &Applier<P>,
    epoch: ConfigurationEpoch,
    wanted: Vec<CommandId>,
) -> Vec<(CommandId, Option<CommandRecord>)> {
    let gated = applier.store().reader().snapshot().ok();
    wanted
        .into_iter()
        .map(|command| {
            let decided = gated.as_ref().and_then(|g| {
                coord_storage::protocol::catch_up_entry(g, epoch, &command)
                    .ok()
                    .flatten()
                    .and_then(|entry| entry.decided)
            });
            (command, decided)
        })
        .collect()
}

/// The stop a catch-up divergence is (task-d08), in the form every
/// divergence stop takes (task-d17): the donor's execution on the
/// release side, this node's on its own.
///
/// Where this node had executed the command already, before the position
/// the donor names, its own side is its executed row of it, read
/// from `applier`; one that cannot be read shows position zero.
pub fn mismatch<P: Persistence>(
    applier: &Applier<P>,
    divergence: &coord_consensus::CatchUpDivergence,
    epoch: ConfigurationEpoch,
) -> coord_collector::Mismatch {
    use coord_collector::{Differs, Mismatch, MismatchCheck, ReleaseOrigin, Said};
    let donor = divergence.donor;
    let release = Said {
        release: Some(ReleaseOrigin {
            sender: donor.donor,
            epoch,
            ballot: donor.ballot,
            speculative: false,
        }),
        position: donor.position,
        revision: donor.revision,
        result_digest: donor.result_digest,
        response_len: 0,
    };
    let own = match divergence.own {
        Some(own) => Said {
            release: None,
            position: own.position,
            revision: own.revision,
            result_digest: own.result_digest,
            response_len: own.response_len,
        },
        None => {
            let record = executed_record(applier, &divergence.command);
            Said {
                release: None,
                position: record.map_or(ExecutionPosition::ZERO, |r| r.position),
                revision: record.and_then(|r| r.revision),
                result_digest: record.map_or(coord_types::identity::Digest32([0; 32]), |r| {
                    r.result_digest
                }),
                response_len: 0,
            }
        }
    };
    Mismatch {
        command: divergence.command,
        check: MismatchCheck::CatchUpAgainstDonor,
        differs: Differs {
            position: release.position != own.position,
            revision: release.revision != own.revision,
            result_digest: release.result_digest != own.result_digest,
            response: false,
        },
        release,
        own,
    }
}

/// This node's executed row of `command`, if it has one: through the
/// index's executed part, at its position (task-d113, step 2).
fn executed_record<P: Persistence>(
    applier: &Applier<P>,
    command: &CommandId,
) -> Option<coord_storage::codecs::ExecutedRecordV1> {
    let gated = applier.store().reader().snapshot().ok()?;
    coord_storage::protocol::executed_record(&gated, command)
        .ok()
        .flatten()
}

/// What a voter's catch-up looks like to the pacer on one turn.
///
/// `B` counts the work it holds. Counting was a scan of the command
/// table, and is a count the table keeps now (task-d107) except in debug
/// builds, which check it by a scan; the pacer still calls it only on a
/// turn that may ask, once a window has run, and once a page of progress
/// (#98, 6807495802), not on every pass of the loop (#189 review).
#[derive(Clone, Copy)]
pub struct Standing<B: Fn() -> usize> {
    /// What it executed through.
    pub executed: ExecutionPosition,
    /// Whether it holds work it has not executed.
    pub holds: bool,
    /// How much decided work it holds and has not executed
    /// (`Machine::decided_unexecuted_held`), what a donor could give it: a
    /// voter behind holds hundreds, a healthy one a handful, however much
    /// it holds in flight (#236 review).
    pub backlog: B,
    /// Whether a page is in hand.
    pub busy: bool,
    /// Whether its catch-up chain is owed more
    /// (`Machine::catch_up_chain_open`): the last page stopped short of
    /// its donor's frontier, and none has reached one since (#226 review).
    pub chain: bool,
    /// Catch-up pages taken since the machine started
    /// (`Machine::catch_up_counts`).
    pub pages: u64,
    /// Answers to its asks since the node started, through every role
    /// (`Node::catch_up_answers_since_start`): pages taken, and donors'
    /// word that they have nothing past the ask (#312 finding 3). One
    /// more is an ask answered.
    pub answers: u64,
    /// Whether an ask made now would be sent (`Machine::can_ask_catch_up`):
    /// one that would not is neither made nor counted (#312 finding 3).
    pub can_ask: bool,
    /// Whether it leads: a leader has nobody to catch up from.
    pub leads: bool,
}

/// When a voter asks a peer for what it is missing, and whom (task-d08).
#[derive(Clone, Debug, Default)]
pub struct Pacer {
    /// Where the frontier stood when this voter last began to hold work
    /// with no page in hand, and when: the window a page's worth of
    /// progress has to fill to count as catching up.
    still: Option<(ExecutionPosition, Instant)>,
    /// What the voter held when the window began, where it was read: a
    /// window begun by a page's progress reads it. A voter that held
    /// [`BEHIND_HELD`] or more then, and holds no less than a page fewer
    /// once it has moved a page, is moving without closing its gap.
    held_at: usize,
    /// Whether [`BEHIND_WINDOWS`] windows in a row found the voter moving
    /// without closing its gap (#98, 6807495802): its progress no longer
    /// resets the window.
    moving_behind: bool,
    /// How many windows in a row, each ended by a page's progress, found
    /// the voter moving without closing its gap (#236 review).
    behind_windows: u8,
    /// When the last ask went, if one is outstanding, or when the last
    /// turn that would have asked could not ([`Standing::can_ask`]).
    asked: Option<Instant>,
    /// Whether `asked` is a turn that could not ask: the next ask does not
    /// count it as unanswered (#312 finding 3).
    declined: bool,
    /// Asks gone unanswered since the window last began.
    unanswered: u32,
    /// Whether the last turn found a voter that may have to ask: one
    /// that holds work (or has not asked since it started), does not
    /// lead, and has no page in hand. Only such a voter has a deadline
    /// ([`Pacer::next_deadline`]), the level check's apart.
    wanting: bool,
    /// Whether this voter has positive evidence that it is level with a
    /// donor (#312 finding 3): an answer to its probe, a page or a donor's
    /// word that it has nothing past where the voter asked from, with no
    /// chain left open. Until then it probes: it asks whatever it holds.
    ///
    /// A voter restarted behind can hold nothing at all -- its catch-up
    /// state is not durable, and a page's command the donor kept no row of
    /// leaves no row here either until it executes -- so it asks whatever
    /// it holds. Before, a donor with nothing past an ask answered
    /// nothing, so a lost ask or page and a donor level with the voter
    /// looked the same, and the probe ended once every voter had been
    /// asked with nothing coming back: a voter whose probes were all lost
    /// stayed behind in a quiet domain until a write came (#98, then #312
    /// finding 3). Now the probe ends only on an answer.
    probed: bool,
    /// The answers the voter had when the probe's first ask went
    /// ([`Standing::answers`]): a different count later is an answer.
    probe_answers: Option<u64>,
    /// The answers the voter had when a round of every voter went
    /// unanswered while it probed: from then on, holding nothing, it asks
    /// once every [`PROBE_RETRY`] rather than every [`UNANSWERED`], until
    /// an answer comes.
    probe_silent: Option<u64>,
    /// When the probe last ended on an answer: [`LEVEL_CHECK`] later, a
    /// voter holding nothing probes again.
    level_at: Option<Instant>,
    /// When the level check is next due, as the last turn saw it: only for
    /// a probed voter that does not lead and has no page in hand.
    level_due: Option<Instant>,
    /// The pages taken when a round of every voter went unanswered while
    /// the chain was open: from then on the open chain asks once every
    /// [`CHAIN_RETRY`] rather than every [`UNANSWERED`], until a page
    /// arrives.
    chain_given_up: Option<u64>,
    /// Whether the last turn found the voter asking at the longer period,
    /// [`CHAIN_RETRY`]'s or [`PROBE_RETRY`]'s: its deadline is that far
    /// from its last ask.
    retrying: bool,
    /// The frontier as the last turn saw it, and when it last moved:
    /// task-d08's still frontier, for a voter holding less than a page.
    seen: Option<ExecutionPosition>,
    moved: Option<Instant>,
    /// Asks made (diagnostic): asks that went, not turns that could not
    /// ask.
    pub asks: u64,
}

impl Pacer {
    /// Whether to ask now, and whom: the leader first, the other voters
    /// in turn once the leader has not answered [`LEADER_ASKS`] times.
    /// `voters` is the configuration's, in a fixed order; `me` and
    /// `leader` are this voter and the ballot's leader.
    pub fn due<B: Fn() -> usize>(
        &mut self,
        now: Instant,
        standing: Standing<B>,
        me: ReplicaId,
        leader: ReplicaId,
        voters: &[ReplicaId],
    ) -> Option<ReplicaId> {
        // The probe is answered by an answer that leaves no chain open:
        // a page that reached its donor's frontier, or a donor's word
        // that it has nothing past the ask (#312 finding 3). Not by the
        // first page: a chain's later ask or page lost in a quiet domain
        // left a voter holding nothing that never asked again (#226
        // review). So while the chain is open the voter asks as one
        // holding work, until a page reaches a frontier or a round of
        // every voter brings none; then at [`CHAIN_RETRY`]'s period.
        if !self.probed
            && !standing.busy
            && !standing.chain
            && self
                .probe_answers
                .is_some_and(|answers| answers != standing.answers)
        {
            self.probed = true;
            self.probe_answers = None;
            self.probe_silent = None;
            self.level_at = Some(now);
        }
        // Level for [`LEVEL_CHECK`] with nothing held: it probes again, in
        // case it fell behind without a sign this voter could see.
        if self.probed
            && !standing.holds
            && !standing.busy
            && !standing.leads
            && !standing.chain
            && self
                .level_at
                .is_some_and(|at| now.saturating_duration_since(at) >= LEVEL_CHECK)
        {
            self.probed = false;
            self.level_at = None;
        }
        self.level_due = if self.probed && !standing.busy && !standing.leads {
            self.level_at.map(|at| at + LEVEL_CHECK)
        } else {
            None
        };
        let chain = standing.chain && self.chain_given_up != Some(standing.pages);
        // An open chain a round brought no page for still owes this voter
        // what a donor had: it asks on, at a longer period (task-d25
        // review). So does a probe a round brought no answer for.
        let retrying = !standing.holds
            && ((standing.chain && !chain && self.probed)
                || (!self.probed && self.probe_silent == Some(standing.answers)));
        let holds = standing.holds || !self.probed || chain || retrying;
        self.wanting = holds && !standing.leads && !standing.busy;
        self.retrying = retrying;
        if self.seen != Some(standing.executed) {
            self.seen = Some(standing.executed);
            self.moved = Some(now);
        }
        // The window starts over when the voter is catching up anyway,
        // and when there is nothing to catch up for: it held nothing on
        // this turn, or it leads. Catching up is a page's worth executed
        // in the window: one that creeps through its backlog a command
        // per re-send asks (task-d94).
        //
        // Not a voter that moves without closing its gap, though (#98,
        // 6807495802): one that stood 1,000 behind after a heal and
        // executed the live stream at the domain's pace made a page's
        // progress in every window and never asked. So a page's progress
        // reads what it holds, once a page, and counts as catching up only
        // if that is under [`BEHIND_HELD`] or fell by a page in the window,
        // in one of the last [`BEHIND_WINDOWS`] windows.
        let moved_a_page = self.still.is_some_and(|(at, _)| {
            standing.executed >= at
                && standing.executed.get() - at.get() >= MAX_CATCH_UP_COMMANDS as u64
        });
        let mut held_now = None;
        if moved_a_page
            && standing.holds
            && !standing.busy
            && !standing.leads
            && !self.moving_behind
        {
            let held = (standing.backlog)();
            held_now = Some(held);
            let behind = self.held_at >= BEHIND_HELD
                && held.saturating_add(MAX_CATCH_UP_COMMANDS) > self.held_at;
            self.behind_windows = if behind {
                self.behind_windows.saturating_add(1)
            } else {
                0
            };
            self.moving_behind = self.behind_windows >= BEHIND_WINDOWS;
        }
        let caught_up = self.still.is_none_or(|(at, _)| standing.executed < at)
            || (moved_a_page && !self.moving_behind);
        if caught_up || standing.busy || standing.leads || !holds {
            self.still = Some((standing.executed, now));
            self.held_at = held_now.unwrap_or(0);
            // A window begun by anything but a page's progress breaks the
            // run of windows found behind.
            if held_now.is_none() {
                self.behind_windows = 0;
            }
            self.moving_behind = false;
            self.asked = None;
            self.declined = false;
            self.unanswered = 0;
            return None;
        }
        let since = self.still.map_or(now, |(_, since)| since);
        if now.saturating_duration_since(since) < STILL_FOR {
            return None;
        }
        let period = if retrying { CHAIN_RETRY } else { UNANSWERED };
        if self
            .asked
            .is_some_and(|at| now.saturating_duration_since(at) < period)
        {
            return None;
        }
        // A turn that may ask, and only such a turn, counts what the
        // voter holds. With less than a page held, after a probe, any
        // movement is catching up, as task-d08 had it: a follower with a
        // few commands always in flight asks only once its frontier has
        // stood still for the window, which then starts at its last move.
        if self.probed && !self.moving_behind && (standing.backlog)() < MAX_CATCH_UP_COMMANDS {
            let moved = self.moved.unwrap_or(since);
            if now.saturating_duration_since(moved) < STILL_FOR {
                self.still = Some((standing.executed, moved));
                self.asked = None;
                self.declined = false;
                self.unanswered = 0;
                return None;
            }
        }
        // An ask the machine would not send -- it is not synchronized at
        // its ballot while an election runs, say -- is not made, and not
        // counted (#312 finding 3): counted, it went unanswered, and a
        // round of them ended the probe. The deadline moves on all the
        // same, so the loop does not spin on it.
        if !standing.can_ask {
            self.asked = Some(now);
            self.declined = true;
            return None;
        }
        if self.asked.is_some() && !self.declined {
            self.unanswered = self.unanswered.saturating_add(1);
        }
        self.declined = false;
        // Moved on before anything else, so the deadline moves past this
        // turn whether or not there is anyone to ask.
        self.asked = Some(now);
        let others: Vec<ReplicaId> = voters.iter().copied().filter(|v| *v != me).collect();
        let donor = if self.unanswered < LEADER_ASKS && leader != me {
            leader
        } else {
            let turn = (self.unanswered.saturating_sub(LEADER_ASKS)) as usize;
            *others.get(turn % others.len().max(1))?
        };
        self.asks += 1;
        // This ask finishes a round of every voter (the leader
        // [`LEADER_ASKS`] times, then each of the others) with no answer.
        let round = self.unanswered as usize + 1 >= LEADER_ASKS as usize + others.len();
        if !self.probed {
            // A probe: done once an answer comes, however long that takes.
            // A round with none slows it down, never ends it.
            self.probe_answers.get_or_insert(standing.answers);
            if round {
                self.probe_silent = Some(standing.answers);
            }
        }
        if round && chain && !standing.holds {
            self.chain_given_up = Some(standing.pages);
        }
        // A voter that holds nothing, is level and owes its chain nothing
        // has no more reason to wake for this one. One whose open chain or
        // probe a round brought nothing for wakes at the longer period.
        self.retrying = !standing.holds
            && ((standing.chain && self.probed && self.chain_given_up == Some(standing.pages))
                || (!self.probed && self.probe_silent == Some(standing.answers)));
        self.wanting = standing.holds || !self.probed || standing.chain;
        Some(donor)
    }

    /// A link to another voter came back (#312 finding 3): what this voter
    /// knew of its standing may be out of date, since it heard nothing
    /// while the link was down. It probes again, whatever it holds, until
    /// a donor answers. Before, a voter cut off and healed asked again only
    /// if it held work it could not execute, and one that crept through
    /// the leader's re-sends a few commands at a time counted as keeping
    /// up.
    ///
    /// A return can bring an ask forward, never push one back (Astra on
    /// #409): a peer whose link comes back every half second must not hold
    /// off this voter's ask of a stable leader. So the window, the last
    /// ask and the donors' turn are kept as they stand. A probe already
    /// running is left alone, but for one slowed to [`PROBE_RETRY`] or an
    /// open chain slowed to [`CHAIN_RETRY`], which go back to
    /// [`UNANSWERED`]'s period from their last ask. A voter level with a
    /// donor probes again as soon as its window has run: at once, if it
    /// held nothing on its last turn a second or more ago.
    pub fn reconnected(&mut self, now: Instant) {
        if self.probed {
            self.probed = false;
            self.probe_answers = None;
            self.level_at = None;
            self.level_due = None;
        }
        self.probe_silent = None;
        self.chain_given_up = None;
        self.retrying = false;
        if self.still.is_none()
            && let Some(at) = self.seen
        {
            self.still = Some((at, now));
        }
        self.wanting = true;
    }

    /// When the loop has to give this voter a turn even if nothing
    /// arrives: the moment a still frontier has been still long enough to
    /// ask, or an ask has gone unanswered long enough to ask again, or,
    /// for a voter level with nothing to ask for, its next level check.
    /// `None` for a voter with a page in hand, or one that has never been
    /// level and has nothing to ask for.
    ///
    /// A follower with held work and no traffic is exactly the voter this
    /// is for: nothing else wakes an idle loop, and a healthy follower has
    /// no election deadline either.
    pub fn next_deadline(&self) -> Option<Instant> {
        if !self.wanting {
            return self.level_due;
        }
        let period = if self.retrying {
            CHAIN_RETRY
        } else {
            UNANSWERED
        };
        match (self.asked, self.still) {
            (Some(at), _) => Some(at + period),
            (None, Some((_, since))) => Some(since + STILL_FOR),
            (None, None) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(n: u64) -> ExecutionPosition {
        ExecutionPosition::new(n).expect("position")
    }

    fn r(n: u8) -> ReplicaId {
        ReplicaId([n; 16])
    }

    /// A voter's standing, holding a backlog of a page or more when it
    /// holds work at all: the voter behind that the pacer is for.
    fn standing(executed: u64, holds: bool) -> Standing<impl Fn() -> usize + Copy> {
        held(executed, if holds { MAX_CATCH_UP_COMMANDS } else { 0 })
    }

    /// A voter's standing, holding `backlog` unexecuted.
    fn held(executed: u64, backlog: usize) -> Standing<impl Fn() -> usize + Copy> {
        Standing {
            executed: p(executed),
            holds: backlog > 0,
            backlog: move || backlog,
            busy: false,
            chain: false,
            pages: 0,
            answers: 0,
            can_ask: true,
            leads: false,
        }
    }

    #[test]
    fn a_voter_asks_the_leader_once_still_and_then_the_others_in_turn() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let mut pacer = Pacer::default();
        assert_eq!(pacer.due(t0, standing(5, true), r(3), r(1), &voters), None);
        let t = t0 + STILL_FOR;
        assert_eq!(
            pacer.due(t, standing(5, true), r(3), r(1), &voters),
            Some(r(1))
        );
        // One ask outstanding: nothing more until it goes unanswered.
        assert_eq!(pacer.due(t, standing(5, true), r(3), r(1), &voters), None);
        let t = t + UNANSWERED;
        assert_eq!(
            pacer.due(t, standing(5, true), r(3), r(1), &voters),
            Some(r(1))
        );
        let t = t + UNANSWERED;
        assert_eq!(
            pacer.due(t, standing(5, true), r(3), r(1), &voters),
            Some(r(1))
        );
        let t = t + UNANSWERED;
        assert_eq!(
            pacer.due(t, standing(5, true), r(3), r(1), &voters),
            Some(r(2))
        );
        // A page's worth of progress starts over with the leader.
        let page = 5 + MAX_CATCH_UP_COMMANDS as u64;
        let t = t + UNANSWERED;
        assert_eq!(
            pacer.due(t, standing(page, true), r(3), r(1), &voters),
            None
        );
        let t = t + STILL_FOR;
        assert_eq!(
            pacer.due(t, standing(page, true), r(3), r(1), &voters),
            Some(r(1))
        );
    }

    /// A voter that creeps -- one command each time the leader's re-send
    /// lets it decide one -- is behind, and asks; one that moves a page a
    /// window is catching up, and doesn't (task-d94). Before this a
    /// frontier that moved at all was never still, and a voter restarted
    /// behind crept through its backlog for minutes without asking.
    #[test]
    fn a_voter_whose_frontier_creeps_asks_for_a_page() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let tick = Duration::from_millis(250);

        // One command every 250 ms for 60 s, holding work throughout.
        let mut creeping = Pacer::default();
        let mut asked = 0;
        for i in 0..240u64 {
            let at = t0 + tick * i as u32;
            if creeping
                .due(at, standing(5 + i, true), r(3), r(1), &voters)
                .is_some()
            {
                asked += 1;
            }
        }
        assert!(asked >= 50, "a creeping voter asked {asked} times in 60 s");

        // The probe after start is made even while the frontier creeps.
        let mut started = Pacer::default();
        let first = (0..8u64).find_map(|i| {
            started.due(
                t0 + tick * i as u32,
                standing(5 + i, false),
                r(3),
                r(1),
                &voters,
            )
        });
        assert_eq!(first, Some(r(1)), "the probe after start was never made");

        // A page a window is catching up: no ask.
        // Probed already, so only held work makes it ask.
        let mut fast = Pacer {
            probed: true,
            ..Pacer::default()
        };
        for i in 0..240u64 {
            let at = t0 + tick * i as u32;
            let executed = 5 + i * MAX_CATCH_UP_COMMANDS as u64 / 3;
            assert_eq!(
                fast.due(at, standing(executed, true), r(3), r(1), &voters),
                None
            );
        }

        // A healthy follower at low load empties between commands, and
        // doesn't ask either.
        let mut healthy = Pacer {
            probed: true,
            ..Pacer::default()
        };
        for i in 0..240u64 {
            let at = t0 + tick * i as u32;
            let holds = i % 2 == 0;
            assert_eq!(
                healthy.due(at, standing(5 + i / 2, holds), r(3), r(1), &voters),
                None
            );
        }
    }

    /// A follower with a few commands always in flight holds work on
    /// every turn and executes fewer than a page a window. It is not
    /// behind, and doesn't ask; a voter holding the same few and stuck
    /// still asks once its frontier has stood still (#189 review).
    #[test]
    fn a_follower_with_a_few_commands_in_flight_does_not_ask() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let tick = Duration::from_millis(20);
        // 50 commands a second for 60 s, three held on every turn.
        let mut steady = Pacer {
            probed: true,
            ..Pacer::default()
        };
        for i in 0..3000u64 {
            let at = t0 + tick * i as u32;
            assert_eq!(
                steady.due(at, held(5 + i, 3), r(3), r(1), &voters),
                None,
                "a steady follower asked at {i}"
            );
        }
        // The same three held and the frontier still: it asks, as before.
        let mut stuck = Pacer {
            probed: true,
            ..Pacer::default()
        };
        assert_eq!(stuck.due(t0, held(5, 3), r(3), r(1), &voters), None);
        assert_eq!(
            stuck.due(t0 + STILL_FOR, held(5, 3), r(3), r(1), &voters),
            Some(r(1))
        );
        // A page held and the same 50 a second: behind, so it asks.
        let mut behind = Pacer {
            probed: true,
            ..Pacer::default()
        };
        let asked = (0..3000u64)
            .filter(|i| {
                behind
                    .due(
                        t0 + tick * *i as u32,
                        held(5 + i, MAX_CATCH_UP_COMMANDS),
                        r(3),
                        r(1),
                        &voters,
                    )
                    .is_some()
            })
            .count();
        assert!(asked >= 20, "a voter behind asked {asked} times in 60 s");
    }

    /// The pacer counts the backlog only on a turn that may ask and once a
    /// page of progress, not on every pass (#189 review): a follower
    /// moving 50 commands a second with three held, over 60 s of 20 ms
    /// turns, counts about once a window and once a page, not 3,000
    /// times.
    #[test]
    fn the_backlog_is_counted_once_a_window_not_every_turn() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let tick = Duration::from_millis(20);
        let counted = std::cell::Cell::new(0u32);
        let mut steady = Pacer {
            probed: true,
            ..Pacer::default()
        };
        for i in 0..3000u64 {
            let standing = Standing {
                executed: p(5 + i),
                holds: true,
                backlog: || {
                    counted.set(counted.get() + 1);
                    3
                },
                busy: false,
                chain: false,
                pages: 0,
                answers: 0,
                can_ask: true,
                leads: false,
            };
            assert_eq!(
                steady.due(t0 + tick * i as u32, standing, r(3), r(1), &voters),
                None
            );
        }
        let windows = (tick * 3000).as_secs_f64() / STILL_FOR.as_secs_f64();
        let pages = 3000.0 / MAX_CATCH_UP_COMMANDS as f64;
        assert!(
            f64::from(counted.get()) <= windows + pages + 1.0,
            "counted {} times in {windows} windows and {pages} pages",
            counted.get()
        );
        assert!(counted.get() >= 1, "never counted");
    }

    /// A voter a thousand behind that executes the live stream at the
    /// domain's pace moves a page in every window without closing its gap
    /// (#98, 6807495802: n2 and n3 after a heal, 30-40 s behind with no
    /// ask). It asks once a window has shown that. One closing its gap as
    /// it moves, and a follower keeping up, do not.
    #[test]
    fn a_voter_behind_but_moving_asks() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let tick = Duration::from_millis(20);
        // 2,000 commands a second, a thousand held throughout.
        let mut behind = Pacer {
            probed: true,
            ..Pacer::default()
        };
        let asked = (0..500u64).find_map(|i| {
            let at = t0 + tick * i as u32;
            behind
                .due(at, held(5 + 40 * i, 1000), r(3), r(1), &voters)
                .map(|donor| (i, donor))
        });
        let (i, donor) = asked.expect("a voter moving a thousand behind never asked");
        assert_eq!(donor, r(1), "the leader first");
        assert!(
            tick * i as u32 <= 3 * STILL_FOR,
            "asked only after {:?}",
            tick * i as u32
        );
        // The same pace draining its gap, a page fewer held for each page
        // executed, as once the load stops: catching up.
        let mut closing = Pacer {
            probed: true,
            ..Pacer::default()
        };
        for i in 0..70u64 {
            let at = t0 + tick * i as u32;
            let held_now = 3000usize.saturating_sub(40 * i as usize).max(1);
            assert_eq!(
                closing.due(at, held(5 + 40 * i, held_now), r(3), r(1), &voters),
                None,
                "a voter closing its gap asked at {i}"
            );
        }
        // A follower keeping up at the same pace, a few in flight.
        let mut keeping_up = Pacer {
            probed: true,
            ..Pacer::default()
        };
        for i in 0..500u64 {
            let at = t0 + tick * i as u32;
            assert_eq!(
                keeping_up.due(at, held(5 + 40 * i, 30), r(3), r(1), &voters),
                None,
                "a follower keeping up asked at {i}"
            );
        }
    }

    /// A voter at full load holding 700 in flight asks nothing (#236
    /// review): what the pacer reads is the decided work a donor could
    /// give, a handful here, not the 700 still undecided. Read as before,
    /// the 700 were two pages and more held while it moved, and it asked
    /// as one behind.
    #[test]
    fn a_voter_at_full_load_holding_700_in_flight_asks_nothing() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let tick = Duration::from_millis(20);
        // 2,000 commands a second for 60 s, 700 in flight throughout and
        // up to 30 of them decided and waiting for the next pass.
        let mut at_load = Pacer {
            probed: true,
            ..Pacer::default()
        };
        for i in 0..3000u64 {
            let at = t0 + tick * i as u32;
            let decided = 5 + (i as usize * 7) % 26;
            assert_eq!(
                at_load.due(at, held(5 + 40 * i, decided), r(3), r(1), &voters),
                None,
                "a voter at full load asked at {i}"
            );
        }
        // Its 700 in flight counted, as the pacer did before: it asks.
        let mut as_before = Pacer {
            probed: true,
            ..Pacer::default()
        };
        assert!(
            (0..3000u64).any(|i| as_before
                .due(
                    t0 + tick * i as u32,
                    held(5 + 40 * i, 700),
                    r(3),
                    r(1),
                    &voters
                )
                .is_some()),
            "700 counted never asked: the test shows nothing"
        );
    }

    /// One window that finds a voter moving without closing its gap is not
    /// enough (#236 review): it asks only once two windows in a row have.
    /// Here what it holds swings between a thousand and a handful every
    /// two pages, so no two windows in a row find it behind, and it never
    /// asks. Read from one window, it asked within its first second.
    #[test]
    fn a_voter_behind_for_one_window_at_a_time_asks_nothing() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let tick = Duration::from_millis(20);
        let mut swinging = Pacer {
            probed: true,
            ..Pacer::default()
        };
        // 40 commands a tick: a page every 3 to 4 ticks, so two pages in
        // 7 ticks.
        for i in 0..3000u64 {
            let at = t0 + tick * i as u32;
            let held_now = if (i / 7) % 2 == 0 { 1000 } else { 10 };
            assert_eq!(
                swinging.due(at, held(5 + 40 * i, held_now), r(3), r(1), &voters),
                None,
                "a voter behind one window at a time asked at {i}"
            );
        }
    }

    /// The pacer registers when it next has to look, so an idle loop
    /// wakes for it, and the deadline moves on once the turn it woke has
    /// asked (task-d08).
    #[test]
    fn the_pacer_says_when_it_next_has_to_look() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let mut pacer = Pacer::default();
        assert_eq!(pacer.next_deadline(), None);
        pacer.due(t0, standing(5, true), r(3), r(1), &voters);
        assert_eq!(pacer.next_deadline(), Some(t0 + STILL_FOR));
        let t = t0 + STILL_FOR;
        assert_eq!(
            pacer.due(t, standing(5, true), r(3), r(1), &voters),
            Some(r(1))
        );
        assert_eq!(pacer.next_deadline(), Some(t + UNANSWERED));
        // Answered, nothing held: nothing to wake for before the level
        // check.
        let answered = Standing {
            answers: 1,
            ..standing(5, false)
        };
        pacer.due(t, answered, r(3), r(1), &voters);
        assert_eq!(pacer.next_deadline(), Some(t + LEVEL_CHECK));
        // A page in hand makes progress by execution, not by the clock.
        let busy = Standing {
            busy: true,
            answers: 1,
            ..standing(5, true)
        };
        pacer.due(t, busy, r(3), r(1), &voters);
        assert_eq!(pacer.next_deadline(), None);
        // Alone, with nobody to ask, the deadline still moves on.
        let mut alone = Pacer::default();
        alone.due(t0, standing(5, true), r(3), r(3), &[r(3)]);
        let t = t0 + STILL_FOR;
        assert_eq!(alone.due(t, standing(5, true), r(3), r(3), &[r(3)]), None);
        assert_eq!(alone.next_deadline(), Some(t + UNANSWERED));
    }

    /// A voter asks after it starts, whatever it holds, since a restart
    /// can leave it behind holding nothing (task-d08), until a donor
    /// answers: an ask or page lost leaves the probe owed (#98, Codex on
    /// the carry). Then it asks only when it holds work, or at the level
    /// check.
    #[test]
    fn a_started_voter_asks_whatever_it_holds_until_a_donor_answers() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let mut pacer = Pacer::default();
        pacer.due(t0, standing(5, false), r(3), r(1), &voters);
        assert_eq!(pacer.next_deadline(), Some(t0 + STILL_FOR));
        let t = t0 + STILL_FOR;
        assert_eq!(
            pacer.due(t, standing(5, false), r(3), r(1), &voters),
            Some(r(1))
        );
        // Unanswered: it asks again, as an ask of a voter holding work
        // does.
        assert_eq!(pacer.next_deadline(), Some(t + UNANSWERED));
        let t = t + UNANSWERED;
        assert_eq!(
            pacer.due(t, standing(5, false), r(3), r(1), &voters),
            Some(r(1))
        );
        // A page arrives: the probe is answered, and a voter holding
        // nothing has nothing more to ask for until the level check.
        let answered = Standing {
            pages: 1,
            answers: 1,
            ..standing(5, false)
        };
        let t = t + UNANSWERED;
        assert_eq!(pacer.due(t, answered, r(3), r(1), &voters), None);
        let level = t;
        assert_eq!(pacer.next_deadline(), Some(level + LEVEL_CHECK));
        let t = t + UNANSWERED * 3;
        assert_eq!(pacer.due(t, answered, r(3), r(1), &voters), None);
        // At the level check it probes again, the leader first, and a
        // donor's word that it has nothing past the ask ends that probe.
        let t = level + LEVEL_CHECK;
        assert_eq!(pacer.due(t, answered, r(3), r(1), &voters), Some(r(1)));
        assert_eq!(pacer.next_deadline(), Some(t + UNANSWERED));
        let level_again = Standing {
            answers: 2,
            ..answered
        };
        let t = t + UNANSWERED / 10;
        assert_eq!(pacer.due(t, level_again, r(3), r(1), &voters), None);
        assert_eq!(pacer.next_deadline(), Some(t + LEVEL_CHECK));
    }

    /// A page that leaves the chain open does not end the probe, and an
    /// open chain is asked for like held work (#226 review): an ask or a
    /// page of the chain lost in a quiet domain left a voter holding
    /// nothing that never asked again. It asks until a page reaches a
    /// donor's frontier, every [`UNANSWERED`] for a round of every voter,
    /// and then every [`CHAIN_RETRY`] (task-d25 review): a round lost
    /// whole left the voter behind until traffic arrived.
    #[test]
    fn an_open_chain_is_asked_for_until_a_page_reaches_a_frontier() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let mut pacer = Pacer::default();
        pacer.due(t0, standing(5, false), r(3), r(1), &voters);
        let t = t0 + STILL_FOR;
        assert_eq!(
            pacer.due(t, standing(5, false), r(3), r(1), &voters),
            Some(r(1))
        );
        // The first page arrives full, and the chain's next ask is lost:
        // nothing held, nothing in hand, the chain open.
        let open = Standing {
            pages: 1,
            answers: 1,
            chain: true,
            ..standing(130, false)
        };
        let t = t + UNANSWERED;
        assert_eq!(pacer.due(t, open, r(3), r(1), &voters), None);
        assert!(
            pacer.next_deadline().is_some(),
            "an open chain has a deadline"
        );
        let mut t = t + STILL_FOR;
        let mut asked = Vec::new();
        for _ in 0..10 {
            if let Some(donor) = pacer.due(t, open, r(3), r(1), &voters) {
                asked.push(donor);
            }
            t += UNANSWERED;
        }
        // A round of every voter, then the longer period.
        assert_eq!(asked, vec![r(1), r(1), r(1), r(2)]);
        let last = t - UNANSWERED * 7;
        assert_eq!(pacer.next_deadline(), Some(last + CHAIN_RETRY));
        assert_eq!(
            pacer.due(last + CHAIN_RETRY - UNANSWERED, open, r(3), r(1), &voters),
            None
        );
        let t = last + CHAIN_RETRY;
        assert!(pacer.due(t, open, r(3), r(1), &voters).is_some());
        assert_eq!(pacer.next_deadline(), Some(t + CHAIN_RETRY));
        // A page reaches a frontier: closed, and nothing more is asked.
        let closed = Standing {
            pages: 2,
            answers: 2,
            ..standing(140, false)
        };
        assert_eq!(pacer.due(t, closed, r(3), r(1), &voters), None);
        assert_eq!(pacer.next_deadline(), Some(t + LEVEL_CHECK));
        // A page that arrives with the chain still open asks again.
        let reopened = Standing {
            pages: 3,
            answers: 3,
            chain: true,
            ..standing(265, false)
        };
        let t = t + UNANSWERED;
        assert_eq!(pacer.due(t, reopened, r(3), r(1), &voters), None);
        assert_eq!(
            pacer.due(t + STILL_FOR, reopened, r(3), r(1), &voters),
            Some(r(1))
        );
    }

    /// A probe nobody answers is never taken for a voter level with the
    /// others (#312 finding 3): a donor with nothing past the ask says
    /// so, so silence is an ask or an answer lost. After a round of every
    /// voter, the leader first, it asks on every [`PROBE_RETRY`], turn by
    /// turn, until an answer comes. Before, the round ended the probe and
    /// the voter, holding nothing, had no deadline and asked no more.
    #[test]
    fn a_probe_nobody_answers_goes_on_at_the_retry_period() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let mut pacer = Pacer::default();
        pacer.due(t0, standing(5, false), r(3), r(1), &voters);
        let mut t = t0 + STILL_FOR;
        let mut asked = Vec::new();
        for _ in 0..40 {
            if let Some(donor) = pacer.due(t, standing(5, false), r(3), r(1), &voters) {
                asked.push((t - t0, donor));
            }
            t += UNANSWERED;
        }
        let s = |n: u64| Duration::from_secs(n);
        assert_eq!(
            asked,
            vec![
                (s(1), r(1)),
                (s(2), r(1)),
                (s(3), r(1)),
                (s(4), r(2)),
                (s(14), r(1)),
                (s(24), r(2)),
                (s(34), r(1)),
            ],
            "a round, then one ask every {PROBE_RETRY:?}"
        );
        let last = t0 + s(34);
        assert_eq!(pacer.next_deadline(), Some(last + PROBE_RETRY));
        // An answer, from the last donor asked, that it has nothing past
        // the ask: the probe is done.
        let answered = Standing {
            answers: 1,
            ..standing(5, false)
        };
        assert_eq!(pacer.due(t, answered, r(3), r(1), &voters), None);
        assert_eq!(pacer.next_deadline(), Some(t + LEVEL_CHECK));
        assert_eq!(
            pacer.due(t + PROBE_RETRY, answered, r(3), r(1), &voters),
            None
        );
    }

    /// An ask the machine would not send -- not synchronized at its
    /// ballot while an election runs -- is neither made nor counted (#312
    /// finding 3), and its deadline moves on so the loop does not spin.
    /// Counted, a round of them went unanswered, and the leader, once
    /// the voter could ask again, was skipped for the others.
    #[test]
    fn an_ask_the_machine_cannot_send_is_not_counted() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let mut pacer = Pacer::default();
        let unsynced = Standing {
            can_ask: false,
            ..standing(5, false)
        };
        pacer.due(t0, unsynced, r(3), r(1), &voters);
        let mut t = t0 + STILL_FOR;
        for _ in 0..8 {
            assert_eq!(pacer.due(t, unsynced, r(3), r(1), &voters), None);
            assert_eq!(pacer.next_deadline(), Some(t + UNANSWERED));
            t += UNANSWERED;
        }
        assert_eq!(pacer.asks, 0);
        // Synchronized again: the leader first, twice, then the others,
        // at the probe's first period.
        let mut asked = Vec::new();
        for _ in 0..4 {
            asked.extend(pacer.due(t, standing(5, false), r(3), r(1), &voters));
            t += UNANSWERED;
        }
        assert_eq!(asked, vec![r(1), r(1), r(1), r(2)]);
        assert_eq!(pacer.asks, 4);
    }

    /// A link that comes back reopens the probe (#312 finding 3): a voter
    /// level and holding nothing, or creeping through the leader's
    /// re-sends with a few commands held, asks the leader a second after
    /// the link returns, and goes on until a donor answers. Before, it
    /// asked only if it held work it could not execute and its frontier
    /// stood still: run 47479902317's n4 asked once after the heal, got
    /// no answer, and crept to the leader's position over 105 s.
    #[test]
    fn a_link_that_comes_back_reopens_the_probe() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        // Level, holding nothing.
        let mut level = Pacer::default();
        level.due(t0, standing(5, false), r(3), r(1), &voters);
        assert_eq!(
            level.due(t0 + STILL_FOR, standing(5, false), r(3), r(1), &voters),
            Some(r(1))
        );
        let answered = Standing {
            answers: 1,
            ..standing(5, false)
        };
        let t = t0 + STILL_FOR * 2;
        assert_eq!(level.due(t, answered, r(3), r(1), &voters), None);
        assert_eq!(level.next_deadline(), Some(t + LEVEL_CHECK));
        // Its window began at its last turn, five seconds before the
        // link came back: the deadline is past, and it asks at once.
        let back = t + Duration::from_secs(5);
        level.reconnected(back);
        assert_eq!(level.next_deadline(), Some(t + STILL_FOR));
        assert_eq!(level.due(back, answered, r(3), r(1), &voters), Some(r(1)));
        // Unanswered: again, until an answer.
        assert_eq!(level.next_deadline(), Some(back + UNANSWERED));
        assert_eq!(
            level.due(back + STILL_FOR, answered, r(3), r(1), &voters),
            Some(r(1))
        );
        let again = Standing {
            answers: 2,
            ..answered
        };
        let t = back + STILL_FOR * 3;
        assert_eq!(level.due(t, again, r(3), r(1), &voters), None);
        assert_eq!(level.next_deadline(), Some(t + LEVEL_CHECK));

        // Creeping on re-sends, a command every 250 ms with three held:
        // a follower keeping up, to the pacer, which never asks.
        let tick = Duration::from_millis(250);
        let mut creeping = Pacer {
            probed: true,
            ..Pacer::default()
        };
        let creep = |i: u64| Standing {
            answers: 1,
            ..held(5 + i, 3)
        };
        for i in 0..40u64 {
            assert_eq!(
                creeping.due(t0 + tick * i as u32, creep(i), r(3), r(1), &voters),
                None
            );
        }
        // The link comes back: it asks within the second, and again each
        // second until a donor answers.
        let back = t0 + tick * 40;
        creeping.reconnected(back);
        let asked: Vec<_> = (40..60u64)
            .filter_map(|i| {
                creeping
                    .due(t0 + tick * i as u32, creep(i), r(3), r(1), &voters)
                    .map(|donor| (i, donor))
            })
            .collect();
        assert!(
            asked
                .first()
                .is_some_and(|(i, donor)| *i <= 44 && *donor == r(1)),
            "{asked:?}"
        );
        assert!(asked.len() >= 4, "{asked:?}");
        let answered = |i: u64| Standing {
            answers: 2,
            ..held(5 + i, 3)
        };
        for i in 60..120u64 {
            assert_eq!(
                creeping.due(t0 + tick * i as u32, answered(i), r(3), r(1), &voters),
                None,
                "asked again at {i} after an answer"
            );
        }
    }

    /// Links that keep coming back never hold an ask off (Astra on #409):
    /// a peer whose link returns every 250 ms, for a voter probing a
    /// stable leader, neither moves the first ask back nor restarts the
    /// donors' turn. Before, every return started the one-second window
    /// over, and the voter asked nothing for as long as the returns came.
    /// A return to a probe slowed to [`PROBE_RETRY`] brings its next ask
    /// forward to [`UNANSWERED`]'s period.
    #[test]
    fn links_that_keep_coming_back_never_hold_an_ask_off() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let tick = Duration::from_millis(250);
        let mut pacer = Pacer::default();
        let mut asked = Vec::new();
        for i in 0..24u32 {
            let at = t0 + tick * i;
            pacer.reconnected(at);
            if let Some(donor) = pacer.due(at, standing(5, false), r(3), r(1), &voters) {
                asked.push((i, donor));
            }
            pacer.reconnected(at + tick / 2);
        }
        // An ask a second, from one second in, the leader first and then
        // the others in turn, returns or not.
        assert_eq!(
            asked,
            vec![(4, r(1)), (8, r(1)), (12, r(1)), (16, r(2)), (20, r(1))],
            "{asked:?}"
        );
        // Past its round the probe holding nothing would slow to
        // `PROBE_RETRY`, but each return brought its next ask back to a
        // second after its last. With no return, it slows.
        assert_eq!(pacer.next_deadline(), Some(t0 + tick * 20 + UNANSWERED));
        let last = t0 + tick * 24;
        assert_eq!(
            pacer.due(last, standing(5, false), r(3), r(1), &voters),
            Some(r(2))
        );
        assert_eq!(pacer.next_deadline(), Some(last + PROBE_RETRY));
        // A return brings the next ask to a second from the last.
        pacer.reconnected(last + tick);
        assert_eq!(pacer.next_deadline(), Some(last + UNANSWERED));
        assert!(
            pacer
                .due(last + UNANSWERED, standing(5, false), r(3), r(1), &voters)
                .is_some()
        );
    }

    #[test]
    fn a_voter_with_nothing_held_or_that_leads_does_not_ask() {
        let voters = [r(1), r(2), r(3)];
        let t0 = Instant::now();
        let mut pacer = Pacer::default();
        // The probe after start, answered and out of the way.
        pacer.due(t0, standing(5, false), r(3), r(1), &voters);
        pacer.due(t0 + STILL_FOR, standing(5, false), r(3), r(1), &voters);
        let answered = Standing {
            pages: 1,
            answers: 1,
            ..standing(5, false)
        };
        let t = t0 + STILL_FOR * 3;
        assert_eq!(pacer.due(t, answered, r(3), r(1), &voters), None);
        let leads = Standing {
            leads: true,
            ..standing(5, true)
        };
        assert_eq!(pacer.due(t, leads, r(1), r(1), &voters), None);
        let busy = Standing {
            busy: true,
            ..standing(5, true)
        };
        assert_eq!(pacer.due(t, busy, r(3), r(1), &voters), None);
    }
}
