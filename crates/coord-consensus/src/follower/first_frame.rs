//! A per-command candidate's way to a frame ballot (TIP-0003, Section 7).
//!
//! It asks for promises as any candidate does. Besides its report's pages, each
//! voter says how far it executed, or what it has of a frame log. What the newest
//! label is decides: a frame ballot's, and the candidate goes by that log; a
//! per-command ballot's, and it executes as far as every voter it counts, selects
//! by today's rules, and lays the selection out as the log of the first frame
//! ballot. It binds neither itself: whoever runs it takes the step
//! ([`Follower::take_frame_step`]) and makes the frame machine.
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use coord_core::effect::{Effect, PeerId};
use coord_core::outbox::PendingSend;
use coord_types::CommandId;
use coord_types::ids::{Ballot, ExecutionPosition, LocalJournalSeq, ReplicaId, ReplicaIncarnation};

use super::{Follower, FollowerRejection};
use crate::campaign::Campaign;
use crate::commands::{CommandTable, NOTHING_ADMISSION};
use crate::frames::voter::is_above;
use crate::frames::wire::{FrameMessage, LogEntry, Place};
use crate::leader::{NoLayout, first_log};
use crate::messages::ProtocolMessage;
use crate::recovery::{CountedStore, SyncDecision};
use crate::role::publish_all;
use crate::rows::PayloadRecordV1;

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
        /// What the others reported, and from which incarnation: the newest label
        /// first, which is this log's, and none that is newer.
        reports: Vec<(ReplicaId, ReplicaIncarnation, FrameMessage)>,
    },
}

impl FrameStep {
    /// The ballot to bind.
    pub const fn ballot(&self) -> Ballot {
        match self {
            FrameStep::First { ballot, .. } | FrameStep::Follow { ballot, .. } => *ballot,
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
    /// That was taken: the campaign goes no further here.
    taken: bool,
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

    /// The frame ballot that its campaign came to, once. A campaign that ended before
    /// that takes its step with it: this replica is a follower again, and takes pages.
    pub fn take_frame_step(&mut self) -> Option<FrameStep> {
        let campaigns = self.campaign.as_ref().map(Campaign::ballot);
        self.first_frame
            .step
            .take_if(|step| campaigns != Some(step.ballot()));
        self.lay_out_again();
        let step = self.first_frame.step.take()?;
        self.first_frame.taken = true;
        (self.ballots.promised() == step.ballot()).then_some(step)
    }

    /// A log starts after all that its candidate executed. One laid out before it
    /// executed more is laid out again.
    fn lay_out_again(&mut self) {
        let executed = self.learner.executed_through();
        if let Some(FrameStep::First { start, .. }) = &self.first_frame.step
            && *start != executed
        {
            self.first_frame.step = None;
            self.lays_out();
        }
    }

    /// A campaign begins: what was said to an earlier one is not for it.
    pub(super) fn begin_first_frame(&mut self) {
        self.first_frame.reports.clear();
        self.first_frame.step = None;
        self.first_frame.taken = false;
    }

    /// Whether a campaign takes catch-up pages: one that may come to a frame
    /// ballot has to execute as far as the voters that it counts. It takes none once it
    /// came to its step or binds its Sync: the role changes next, and what a page is
    /// still to be compared with would be lost.
    pub(super) fn campaigns_without_pages(&self) -> bool {
        self.campaign.as_ref().is_some_and(|c| {
            !self.may_come_to_frames()
                || self.has_frame_step()
                || c.binding().is_some()
                || c.is_durable()
        })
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

    /// A voter's report beside its pages.
    pub(super) fn on_frame_message(&mut self, from: PeerId, message: FrameMessage) -> Vec<Effect> {
        let FrameMessage::Report {
            ballot,
            replica,
            store,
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
        let mut asks = false;
        if log.is_some() {
            // It is its promise too. Today's selection counts it by the pages of its
            // report, which it gives only when it is asked: it can't tell how this
            // candidate leads. The timer asks again.
            campaign.promise_from(from, store);
            let missing = campaign.missing_pages();
            let missing = missing.iter().any(|(r, p)| *r == replica && p.is_empty());
            asks = missing && !self.first_frame.reports.contains_key(&replica);
        }
        self.first_frame
            .reports
            .insert(replica, (from.incarnation, message));
        if asks && let Some(boot) = self.boot {
            let pages = Vec::new();
            let send = PendingSend {
                context: self.ballots.context(boot, ballot, LocalJournalSeq::ZERO),
                requires: Vec::new(),
                to: from,
                frame: ProtocolMessage::ReportPageRequest { ballot, pages }.encode(),
            };
            publish_all(self.outbox.as_mut(), [send]);
        }
        let mut effects = self.advance_campaign();
        effects.extend(self.pull_for_first_frame());
        effects.extend(self.release());
        effects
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
        if self.campaign.is_none() || self.campaigns_without_pages() {
            return Vec::new();
        }
        match self.furthest() {
            Some((donor, _)) if !self.catching_up() => self.request_catch_up(donor),
            _ => Vec::new(),
        }
    }

    /// The voters that promised and haven't said how far they executed.
    pub(super) fn silent_on_executed(&self) -> Vec<ReplicaId> {
        let Some(campaign) = self.campaign.as_ref().filter(|_| self.may_come_to_frames()) else {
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
        let majority = campaign.config().slow_size();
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
        if let Some(start) = newest.1 {
            return self.goes_by_log(newest.0, start);
        }
        if !self.catch_up.running.is_empty() || self.furthest().is_some() {
            return Way::Wait;
        }
        Way::Clear
    }

    /// The candidate goes by the log of the frame ballot `label`, once it has executed
    /// to where that starts. The newer labels it heard of are left out: a majority
    /// without them is as if they had said nothing.
    fn goes_by_log(&mut self, label: Ballot, start: Place) -> Way {
        let Some(campaign) = self.campaign.as_ref() else {
            return Way::Clear;
        };
        if !self.catch_up.running.is_empty()
            || self.learner.executed_through().get() < start.position.get()
        {
            return Way::Wait;
        }
        let of = |report: &FrameMessage| said(report).map(|(_, label, _)| label);
        let mut reports: Vec<(ReplicaId, ReplicaIncarnation, FrameMessage)> = self
            .first_frame
            .reports
            .iter()
            .filter(|(_, (_, report))| of(report).is_some_and(|l| !is_above(&l, &label)))
            .map(|(r, (incarnation, report))| (*r, *incarnation, report.clone()))
            .collect();
        // The frame machine selects as soon as a majority has reported, itself one of
        // them. So who has the newest label comes first.
        reports.sort_by_key(|(_, _, report)| of(report) != Some(label));
        if reports.len() + 1 < campaign.config().slow_size() {
            return Way::Wait;
        }
        self.first_frame.step = Some(FrameStep::Follow {
            ballot: campaign.ballot(),
            start,
            reports,
        });
        Way::Log
    }

    /// Today's selection was made from a frame ballot: that is the newest label of the
    /// voters that it counted, whatever another one said of its own. To that selection
    /// a frame voter's report has the payloads of its log and nothing of what was decided
    /// there. The candidate goes by the log instead.
    pub(super) fn selected_from_a_log(&mut self) -> bool {
        let decision = self.campaign.as_ref().and_then(Campaign::decision);
        let Some(source) = decision.map(|d| d.source_ballot) else {
            return false;
        };
        let mut said = self.first_frame.reports.values().map(|(_, r)| said(r));
        let of_log = said.find_map(|s| {
            let (_, label, start) = s?;
            start.filter(|_| label == source)
        });
        let Some(start) = of_log else {
            return false;
        };
        self.goes_by_log(source, start);
        true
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
        self.first_frame.step.is_some() || self.first_frame.taken
    }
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
