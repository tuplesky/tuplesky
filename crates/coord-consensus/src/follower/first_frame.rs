//! A per-command candidate's way to a frame ballot (TIP-0003, Section 7).
//!
//! It asks for promises as any candidate does. Besides its report's pages, each
//! voter says how far it executed, or what it has of a frame log. What the newest
//! label is decides: a frame ballot's, and the candidate goes by that log; a
//! per-command ballot's, and it executes as far as every voter it counts, selects
//! by today's rules, and lays the selection out as the log of the first frame
//! ballot. It binds neither itself: whoever runs it takes the step
//! ([`Follower::take_frame_step`]) and makes the frame machine.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::{BootId, Effect, PeerId};
use coord_core::outbox::PendingSend;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ExecutionPosition, LocalJournalSeq, ReplicaId, ReplicaIncarnation};

use super::{Follower, FollowerRejection};
use crate::campaign::Campaign;
use crate::commands::{CommandTable, NOTHING_ADMISSION};
use crate::frames::machine::Limits;
use crate::frames::replica::ReplicaConfig;
use crate::frames::voter::is_above;
use crate::frames::wire::{FrameMessage, LogEntry, Place};
use crate::leader::{NoLayout, first_log};
use crate::messages::ProtocolMessage;
use crate::phase::Phase;
use crate::recovery::{CountedStore, RecoveryReport, SyncDecision};
use crate::role::publish_all;
use crate::rows::PayloadRecordV1;
use crate::summary::ServedReport;

/// What a candidate's frame ballot starts from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameStep {
    /// The domain's first frame ballot, which the candidate can bind: it executed
    /// to `start` and no further.
    First {
        /// Its ballot.
        ballot: Ballot,
        /// The newest label that it selected from.
        source: Ballot,
        /// Where the log starts.
        start: ExecutionPosition,
        /// The log.
        entries: Vec<LogEntry>,
        /// The stores of the voters that it counted.
        counted: BTreeMap<ReplicaId, CountedStore>,
    },
    /// The newest label is a frame ballot's. The candidate has executed to that
    /// log's start, and selects by rule 8 from these reports.
    Follow {
        /// Its ballot.
        ballot: Ballot,
        /// Where the log starts.
        start: Place,
        /// What the others reported, and from which incarnation.
        reports: Vec<(ReplicaId, ReplicaIncarnation, FrameMessage)>,
    },
    /// Another voter bound the ballot, which this one promised. It has executed to
    /// the log's start.
    Install {
        /// The ballot, and its leader.
        ballot: Ballot,
        /// Where the log starts.
        start: Place,
        /// The leader's incarnation.
        from: ReplicaIncarnation,
        /// Its Sync.
        sync: FrameMessage,
    },
}

impl FrameStep {
    /// The ballot to bind or install.
    pub const fn ballot(&self) -> Ballot {
        match self {
            FrameStep::First { ballot, .. }
            | FrameStep::Follow { ballot, .. }
            | FrameStep::Install { ballot, .. } => *ballot,
        }
    }

    /// The stores that the Sync to install counted.
    pub const fn sync_counted(&self) -> Option<&BTreeMap<ReplicaId, CountedStore>> {
        match self {
            FrameStep::Install {
                sync: FrameMessage::Sync { counted, .. },
                ..
            } => Some(counted),
            _ => None,
        }
    }

    /// The position before the log's first command.
    pub const fn start(&self) -> ExecutionPosition {
        match self {
            FrameStep::First { start, .. } => *start,
            FrameStep::Follow { start, .. } | FrameStep::Install { start, .. } => start.position,
        }
    }
}

/// What a follower has of frame ballots.
#[derive(Debug, Default)]
pub(super) struct FrameStart {
    /// Every voter reads a frame ballot's messages, so its reports say how far it
    /// executed.
    tells: bool,
    /// It leads by frame.
    leads: bool,
    /// What the others reported to its campaign beside their pages.
    reports: BTreeMap<ReplicaId, (ReplicaIncarnation, FrameMessage)>,
    /// What the campaign came to.
    step: Option<FrameStep>,
    /// The Sync of the frame ballot that it promised, until it has executed to that
    /// log's start.
    sync: Option<FrameStep>,
}

impl FrameStart {
    /// Whether its campaign may wait for what it executes.
    pub(super) fn is_on(&self) -> bool {
        self.leads || !self.reports.is_empty()
    }
}

/// Where a campaign that may come to a frame ballot stands.
pub(super) enum Way {
    /// Today's selection goes on.
    Clear,
    /// It waits to hear or to execute more.
    Wait,
    /// It goes by a frame log.
    Log,
}

/// How far the voter of a report executed, its label, and where its log starts.
const fn said(report: &FrameMessage) -> Option<(ExecutionPosition, Ballot, Option<Place>)> {
    match report {
        FrameMessage::Report {
            executed,
            label,
            log,
            ..
        } => Some((
            *executed,
            *label,
            match log {
                Some(log) => Some(log.start),
                None => None,
            },
        )),
        _ => None,
    }
}

impl Follower {
    /// Whether every configured voter reads a frame ballot's messages. Then this
    /// replica's reports say how far it executed.
    pub const fn set_frame_reports(&mut self, on: bool) {
        self.first_frame.tells = on;
    }

    /// Whether its campaigns lead by frame.
    pub const fn set_leads_by_frame(&mut self, on: bool) {
        self.first_frame.leads = on;
    }

    /// The frame ballot that it can step into, once: its campaign came to it, or
    /// it has executed to where the log of the Sync that it holds starts. The driver
    /// makes a [`crate::frames::crossing::Crossing`] of it.
    pub fn take_frame_step(&mut self) -> Option<FrameStep> {
        let promised = self.ballots.promised();
        if let Some(step) = self.first_frame.step.take() {
            return (promised == step.ballot()).then_some(step);
        }
        let held = self.first_frame.sync.as_ref()?;
        if held.ballot() != promised {
            self.first_frame.sync = None;
            return None;
        }
        // What it has in hand it executes first: the step counts what was executed.
        if self.learner.executed_through().get() < held.start().get()
            || self.next_executable().is_some()
            || !self.catch_up.running.is_empty()
        {
            return None;
        }
        self.first_frame.sync.take()
    }

    /// The Sync of a frame ballot that it holds until it has executed enough.
    pub const fn held_frame_sync(&self) -> Option<&FrameStep> {
        self.first_frame.sync.as_ref()
    }

    /// Gives that Sync up: it names another store than its leader's.
    pub fn refuse_frame_sync(&mut self) {
        self.first_frame.sync = None;
    }

    /// What a frame machine in this replica's place is made with.
    pub(crate) fn as_replica(
        &self,
        start: ExecutionPosition,
        limits: Limits,
    ) -> Option<(BootId, ReplicaConfig)> {
        let config = ReplicaConfig {
            identity: self.config.identity.clone(),
            frontend: self.config.frontend,
            capacity: self.config.capacity,
            start,
            limits,
        };
        Some((self.boot?, config))
    }

    /// Every command executed here, with the admission that it was executed under
    /// if a record still says it.
    pub(crate) fn executed_commands(&self) -> Vec<(CommandId, Option<Digest32>)> {
        let admission = |command: &CommandId| {
            if self.table.decided_nothing(command) {
                return Some(NOTHING_ADMISSION);
            }
            let record = self.table.record(command);
            let record = record.or_else(|| self.history.ledger.record(command));
            record.and_then(|r| r.payload)
        };
        let commands = self.table.executed_commands();
        commands.map(|c| (*c, admission(c))).collect()
    }

    /// What has rows of this replica's and was not executed here: the frame ballot's
    /// log has whatever of it can still be decided.
    pub(crate) fn unexecuted_rows(&self) -> BTreeSet<CommandId> {
        let table = self.table.records().map(|(c, _)| c);
        let ledger = self.history.ledger.records().map(|(c, _)| c);
        let staged = self.history.ledger.in_flight_records().into_keys();
        let known = table.chain(ledger).chain(self.history.payloads.keys());
        known
            .copied()
            .chain(staged)
            .filter(|c| self.table.phase_of(c) != Some(Phase::Executed) && !self.table.retired(c))
            .collect()
    }

    /// A campaign begins: what was said to an earlier one is not for it.
    pub(super) fn begin_first_frame(&mut self) {
        self.first_frame.reports.clear();
        self.first_frame.step = None;
    }

    /// Whether a campaign takes catch-up pages: one that may come to a frame
    /// ballot has to execute as far as the voters that it counts.
    pub(super) fn campaigns_without_pages(&self) -> bool {
        self.campaign.is_some() && !self.may_come_to_frames()
    }

    fn may_come_to_frames(&self) -> bool {
        let of_log = |(_, report): &(_, FrameMessage)| said(report).is_some_and(|s| s.2.is_some());
        self.first_frame.leads || self.first_frame.reports.values().any(of_log)
    }

    /// Say to the candidate `to` how far this replica executed.
    pub(super) fn tell_executed(&mut self, to: PeerId, ballot: Ballot) {
        let Some(boot) = self.boot.filter(|_| self.first_frame.tells) else {
            return;
        };
        let report = FrameMessage::Report {
            ballot,
            replica: self.config.identity.replica,
            store: self.ballots.identity().store,
            label: self.ballots.synced(),
            executed: self.learner.executed_through(),
            log: None,
        };
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let send = PendingSend {
            context,
            requires: Vec::new(),
            to,
            frame: ProtocolMessage::FrameLog(report).encode(),
        };
        publish_all(self.outbox.as_mut(), [send]);
    }

    /// What a voter says of frame ballots: its report beside its pages, or its Sync.
    pub(super) fn on_frame_message(&mut self, from: PeerId, message: FrameMessage) -> Vec<Effect> {
        if matches!(message, FrameMessage::Sync { .. }) {
            return self.on_frame_sync(from, message);
        }
        let FrameMessage::Report {
            ballot,
            replica,
            store,
            label,
            ref log,
            ..
        } = message
        else {
            return Vec::new();
        };
        let me = self.config.identity.replica;
        if replica != from.replica
            || replica == me
            || !self.config.identity.voters.contains(&replica)
            || !message.is_well_formed()
        {
            return Vec::new();
        }
        let Some(campaign) = self.campaign.as_mut().filter(|c| c.ballot() == ballot) else {
            return Vec::new();
        };
        if log.is_some() {
            // It is its promise too. To today's selection it is a report with
            // nothing in it: what it executed the candidate executes as well, and
            // nothing else in its log was decided there, or its label is the newest.
            campaign.promise_from(from, store);
            let nothing = RecoveryReport {
                replica,
                ballot,
                committed_ballot: label,
                entries: Vec::new(),
            };
            for page in ServedReport::new(from, &nothing, store).pages {
                if let Err(e) = campaign.page(page) {
                    self.rejections.push(FollowerRejection::Page(e));
                    return Vec::new();
                }
            }
        }
        self.first_frame
            .reports
            .insert(replica, (from.incarnation, message));
        let mut effects = self.advance_campaign();
        effects.extend(self.pull_for_first_frame());
        effects
    }

    /// A frame ballot's Sync, which its leader says again until it is acknowledged.
    fn on_frame_sync(&mut self, from: PeerId, sync: FrameMessage) -> Vec<Effect> {
        if let Some(campaign) = unheard_campaign(from.replica, &sync, &self.ballots.promised()) {
            // It heard nothing of the candidate. It promises first, and takes the
            // Sync when that comes again.
            return self.on_peer(from, &campaign);
        }
        let FrameMessage::Sync { ballot, start, .. } = sync else {
            return Vec::new();
        };
        if ballot.leader != from.replica
            || ballot.leader == self.config.identity.replica
            || ballot != self.ballots.promised()
            || !is_above(&ballot, &self.ballots.synced())
            || !sync.is_well_formed()
        {
            return Vec::new();
        }
        self.first_frame.sync = Some(FrameStep::Install {
            ballot,
            start,
            from: from.incarnation,
            sync,
        });
        self.pull_for_first_frame()
    }

    /// The leader of the Sync that it holds, if it hasn't executed to that log's
    /// start.
    fn before_the_log(&self) -> Option<ReplicaId> {
        let sync = self.first_frame.sync.as_ref()?;
        let behind = self.learner.executed_through().get() < sync.start().get();
        (behind && sync.ballot() == self.ballots.promised()).then_some(sync.ballot().leader)
    }

    /// The voter furthest ahead of those that reported, if it is ahead of this one.
    fn furthest(&self) -> Option<(ReplicaId, ExecutionPosition)> {
        let own = self.learner.executed_through();
        let reports = self.first_frame.reports.iter();
        let far = reports.filter_map(|(r, (_, report))| Some((*r, said(report)?.0)));
        far.filter(|(_, at)| at.get() > own.get())
            .max_by_key(|(_, at)| at.get())
    }

    /// Asks the voter furthest ahead for what it executed. Said again on an
    /// interval: a page can be lost.
    pub(super) fn pull_for_first_frame(&mut self) -> Vec<Effect> {
        if let Some(leader) = self.before_the_log() {
            return if self.catching_up() {
                Vec::new()
            } else {
                self.request_catch_up(leader)
            };
        }
        if self.campaign.is_none() || !self.may_come_to_frames() {
            return Vec::new();
        }
        match self.furthest() {
            Some((donor, _)) if !self.catching_up() => self.request_catch_up(donor),
            _ => Vec::new(),
        }
    }

    /// The voters that promised and haven't said how far they executed.
    pub(super) fn silent_on_executed(&self) -> Vec<ReplicaId> {
        let Some(campaign) = self.campaign.as_ref().filter(|_| self.first_frame.leads) else {
            return Vec::new();
        };
        let me = self.config.identity.replica;
        let promised = campaign.promised().iter().copied();
        promised
            .filter(|r| *r != me && !self.first_frame.reports.contains_key(r))
            .collect()
    }

    /// Where the campaign stands before today's selection is made.
    pub(super) fn way_to_first_frame(&mut self) -> Way {
        if !self.may_come_to_frames() {
            return Way::Clear;
        }
        let Some(campaign) = self.campaign.as_ref() else {
            return Way::Clear;
        };
        let majority = self.config.identity.voters.len() / 2 + 1;
        if campaign.own().is_none() || self.first_frame.reports.len() + 1 < majority {
            return Way::Wait;
        }
        let mut newest = (self.ballots.synced(), None);
        for (_, report) in self.first_frame.reports.values() {
            if let Some((_, label, start)) = said(report)
                && is_above(&label, &newest.0)
            {
                newest = (label, start);
            }
        }
        let own = self.learner.executed_through();
        let pulled = self.catch_up.running.is_empty();
        if let Some(start) = newest.1 {
            if !pulled || own.get() < start.position.get() {
                return Way::Wait;
            }
            self.first_frame.step = Some(FrameStep::Follow {
                ballot: campaign.ballot(),
                start,
                reports: self
                    .first_frame
                    .reports
                    .iter()
                    .map(|(r, (incarnation, report))| (*r, *incarnation, report.clone()))
                    .collect(),
            });
            return Way::Log;
        }
        if !pulled || self.furthest().is_some() {
            return Way::Wait;
        }
        Way::Clear
    }

    /// The selection stands, and nothing of it is lacking here. If the campaign
    /// leads by frame, whether it goes no further by command.
    pub(super) fn lays_out(&mut self) -> bool {
        if !self.first_frame.leads {
            return false;
        }
        let Some(decision) = self.campaign.as_ref().and_then(Campaign::decision) else {
            return true;
        };
        let me = self.config.identity.replica;
        let heard = |r: &ReplicaId| *r == me || self.first_frame.reports.contains_key(r);
        if !decision.counted.keys().all(heard) {
            return true;
        }
        match log_of(decision, &self.table, &self.history.payloads) {
            Ok(entries) => {
                self.first_frame.step = Some(FrameStep::First {
                    ballot: decision.ballot,
                    source: decision.source_ballot,
                    start: self.learner.executed_through(),
                    entries,
                    counted: decision.counted.clone(),
                });
            }
            // It executes that first.
            Err(NoLayout::Waiting(_)) => {}
            Err(why) => {
                self.rejections.push(FollowerRejection::NoLayout(why));
                self.campaign = None;
            }
        }
        true
    }

    /// Whether the campaign has come to a frame ballot already.
    pub(super) const fn has_frame_step(&self) -> bool {
        self.first_frame.step.is_some()
    }
}

/// The campaign of a frame ballot whose Sync comes to a voter that never promised
/// it: the candidate's question, as that would have asked it.
pub(crate) fn unheard_campaign(
    from: ReplicaId,
    sync: &FrameMessage,
    promised: &Ballot,
) -> Option<Vec<u8>> {
    let FrameMessage::Sync {
        ballot,
        start,
        counted,
        ..
    } = sync
    else {
        return None;
    };
    let own = counted.get(&from).filter(|_| ballot.leader == from)?;
    is_above(ballot, promised).then(|| {
        ProtocolMessage::NewLeader {
            ballot: *ballot,
            executed: start.position,
            store: own.store,
        }
        .encode()
    })
}

/// The log of the selection, with every command's bytes.
fn log_of(
    decision: &SyncDecision,
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
) -> Result<Vec<LogEntry>, NoLayout> {
    let log = first_log(decision, table)?;
    let entry = |entry: crate::frames::Entry| {
        if entry.admission == NOTHING_ADMISSION {
            return Ok(LogEntry::Nothing(entry.command));
        }
        let payload = payloads.get(&entry.command);
        let payload = payload.filter(|p| p.admission_digest() == entry.admission);
        let payload = payload.ok_or(NoLayout::Unnamed(entry.command))?;
        Ok(LogEntry::Command(payload.clone()))
    };
    log.into_iter().map(entry).collect()
}
