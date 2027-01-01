//! A per-command candidate's way to a frame ballot (TIP-0003, Section 7).
//!
//! It asks for promises as any candidate does. Besides its report's pages, each
//! voter says how far it executed, or what it has of a frame log. What the newest
//! label is decides: a frame ballot's, and the candidate goes by that log; a
//! per-command ballot's, and it executes as far as every voter it counts, selects
//! by today's rules, and lays the selection out as the log of the first frame
//! ballot. It binds neither itself: whoever runs it takes the step
//! ([`Follower::take_frame_step`]) and makes the frame machine.
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::{BarrierId, BootId, Effect, PeerId, PersistBatch, StoreUpdate};
use coord_core::outbox::{Outbox, PendingSend};
use coord_store_api::registry::Collection;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ExecutionPosition, LocalJournalSeq, ReplicaId, ReplicaIncarnation};

use super::{Follower, FollowerRejection};
use crate::campaign::Campaign;
use crate::commands::{CommandTable, NOTHING_ADMISSION};
use crate::frames::machine::{BATCH_UPDATES, Limits};
use crate::frames::replica::{Replica, ReplicaConfig};
use crate::frames::rows::{entries_key, log_key};
use crate::frames::voter::is_above;
use crate::frames::wire::{FrameMessage, LogEntry, Place, transition_of};
use crate::leader::{NoLayout, first_log};
use crate::messages::ProtocolMessage;
use crate::phase::Phase;
use crate::recovery::{CountedStore, SyncDecision};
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
        /// What the others reported, and from which incarnation: the newest label
        /// first, which is this log's, and none that is newer.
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
    /// It takes part in frame ballots: its reports say how far it executed, and it
    /// takes a frame ballot's Sync.
    takes_part: bool,
    /// It leads by frame.
    leads: bool,
    /// What the others reported to its campaign beside their pages.
    reports: BTreeMap<ReplicaId, (ReplicaIncarnation, FrameMessage)>,
    /// What the campaign came to.
    step: Option<FrameStep>,
    /// The Sync of the frame ballot that it promised, until it has executed to that
    /// log's start.
    sync: Option<FrameStep>,
    /// The voter that it was in the frame ballot of its label, whose log it reports
    /// until it installs another ballot.
    parked: Option<Box<Replica>>,
    /// Rows of a frame log that it left before it started, in the order in which
    /// they go.
    left: Vec<Vec<u8>>,
    /// The last batch that deletes such rows, until it is durable.
    leaving: Option<BarrierId>,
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
    /// Whether it takes part in frame ballots, which it does once its own store is
    /// closed to a build that can't. Its reports say how far it executed, and it takes a
    /// frame ballot's Sync. Until then it is as a voter of such a build.
    pub const fn set_takes_part_by_frame(&mut self, on: bool) {
        self.first_frame.takes_part = on;
    }

    /// The same. One with a frame log of its own does whatever it was told.
    const fn takes_part_by_frame(&self) -> bool {
        self.first_frame.takes_part || self.first_frame.parked.is_some()
    }

    /// Whether its campaigns lead by frame.
    pub const fn set_leads_by_frame(&mut self, on: bool) {
        self.first_frame.leads = on;
    }

    /// The highest ballot that it promised, durably or not yet. A step writes the
    /// promise row, so it is for this ballot or for none: after a newer promise in the
    /// journal it would take that one back.
    pub fn promising(&self) -> Ballot {
        self.ballots.promising()
    }

    /// The frame ballot that it can step into, once: its campaign came to it, or
    /// it has executed to where the log of the Sync that it holds starts. The driver
    /// makes a [`crate::frames::crossing::Crossing`] of it. A campaign that ended before
    /// that takes its step with it: this replica is a follower again, and takes pages.
    pub fn take_frame_step(&mut self) -> Option<FrameStep> {
        let promised = self.promising();
        let campaigns = self.campaign.as_ref().map(Campaign::ballot);
        self.first_frame
            .step
            .take_if(|step| campaigns != Some(step.ballot()));
        self.lay_out_again();
        if let Some(step) = self.first_frame.step.take() {
            self.first_frame.taken = true;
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

    /// Takes the place of `replica`, a voter in a frame ballot that has to install
    /// one by command or one whose log starts elsewhere ([`Replica::steps_aside`]).
    /// This follower was made from that voter's store. It has its label and its
    /// promise, reports its log and serves the log's parts until it installs another
    /// ballot. It doesn't campaign: a voter that restarts here is that voter again,
    /// and that one can.
    ///
    /// The batches it returns go before any other of its own.
    ///
    /// # Errors
    ///
    /// It gives the replica back if this is not the voter that it was.
    pub fn take_place(&mut self, mut replica: Box<Replica>) -> Result<Vec<Effect>, Box<Replica>> {
        let same = self.boot.is_none()
            && self.ballots.synced() == replica.machine().label()
            && self.ballots.promised() == replica.promised()
            && self.learner.executed_through() >= replica.executed_through();
        let Some((boot, alloc)) = same.then(|| replica.hand_over()).flatten() else {
            return Err(replica);
        };
        self.boot = Some(boot);
        self.alloc = Some(alloc);
        self.outbox = Some(Outbox::new(boot));
        let payloads = replica.unexecuted_payloads();
        self.first_frame.parked = Some(replica);
        Ok(self.keep_payloads(payloads))
    }

    /// The step into the frame ballot moved this voter's payloads into its log, and the
    /// log goes once another ballot is installed. A command there may have been decided
    /// before, by votes that rest on this voter's copy, so they are rows of their own
    /// first, as a payload that comes after a higher promise is: without a vote.
    fn keep_payloads(&mut self, payloads: Vec<PayloadRecordV1>) -> Vec<Effect> {
        let mut effects = Vec::new();
        for payload in payloads {
            effects.extend(self.on_request(
                payload.retry_key,
                payload.logical,
                payload.admission,
                payload.ack_through,
            ));
        }
        self.admitted = None;
        effects
    }

    /// Whether the ballot it is in is that of the log that it left. It votes in it no
    /// more.
    pub(super) fn left_its_ballot(&self) -> bool {
        let ballot = self.config.quorum.ballot();
        let parked = self.first_frame.parked.as_ref();
        parked.is_some_and(|p| p.machine().label() == ballot)
    }

    /// The pages of its report for a candidate by command: those that it gave before it
    /// left the log, or else from the log, which grows no more.
    pub(super) fn answer_pages_from_log(&mut self, to: PeerId, ballot: Ballot, asked: &[u32]) {
        let (Some(parked), Some(boot)) = (self.first_frame.parked.as_ref(), self.boot) else {
            return;
        };
        let machine = parked.machine();
        let gave = machine.reported_pages(to.replica, ballot, asked);
        let pages = gave.unwrap_or_else(|| {
            let report = machine.report_by_command(ballot, parked.executed_through());
            let served = ServedReport::new(to, &report, self.ballots.identity().store);
            served.answer(to.replica, ballot, asked)
        });
        let context = self.ballots.context(boot, ballot, LocalJournalSeq::ZERO);
        let send = |page| PendingSend {
            context,
            requires: Vec::new(),
            to,
            frame: ProtocolMessage::ReportPage(page).encode(),
        };
        publish_all(self.outbox.as_mut(), pages.into_iter().map(send));
    }

    /// Hears what the voter in whose place it is heard and couldn't take.
    pub fn hear(&mut self, from: PeerId, message: &ProtocolMessage) -> Vec<Effect> {
        self.on_peer(from, &message.encode())
    }

    /// The rows of a frame log that it left before it started, in the order in which
    /// they go ([`Follower::drop_parked`]).
    pub fn set_left_rows(&mut self, keys: Vec<Vec<u8>>) {
        self.first_frame.left = keys;
    }

    /// Whether it still has the log of a frame ballot that it was in.
    pub const fn is_parked(&self) -> bool {
        self.first_frame.parked.is_some()
    }

    /// Whether rows of a frame log that it left may still be in its store. A batch
    /// that is definitely not in the journal then has to stop it: the deletions rest
    /// on the new label, and a later log on the deletions.
    pub fn is_leaving_a_log(&self) -> bool {
        self.is_parked() || !self.first_frame.left.is_empty() || self.first_frame.leaving.is_some()
    }

    /// The deletions are durable.
    pub(super) fn left_the_log(&mut self, barrier: BarrierId) {
        self.first_frame.leaving.take_if(|last| *last == barrier);
    }

    /// Once it installed another ballot, by command, that log goes: a batch deletes
    /// its rows, after the one that has the new label. Its driver asks after each
    /// step. The step into a frame ballot takes the rows with it.
    ///
    /// The new label has to be durable. Until then it can be taken back, and that log
    /// is what this voter has to report.
    pub fn drop_parked(&mut self) -> Vec<Effect> {
        if self.sync_barrier.is_some() {
            return Vec::new();
        }
        let synced = self.ballots.synced();
        let parked = &mut self.first_frame.parked;
        if let Some(parked) = parked.take_if(|p| p.machine().label() != synced) {
            let epoch = self.config.identity.epoch;
            // The log row goes last. While it is there a restart finds the others by
            // it, and its label says that they are of a ballot that this voter left.
            let rows = parked.machine().entries_rows();
            let rows = rows.map(|(after, ..)| entries_key(epoch, after));
            self.first_frame.left = rows.chain([log_key(epoch)]).collect();
        }
        let Some(alloc) = self.alloc.as_mut() else {
            return Vec::new();
        };
        let keys = core::mem::take(&mut self.first_frame.left);
        let leaving = &mut self.first_frame.leaving;
        let batch = |keys: &[Vec<u8>]| {
            let barrier = alloc.allocate();
            *leaving = Some(barrier);
            Effect::Persist(PersistBatch {
                barrier,
                base: None,
                updates: keys
                    .iter()
                    .map(|key| StoreUpdate {
                        collection: Collection::ProtocolV1.id(),
                        key: key.clone(),
                        value: None,
                    })
                    .collect(),
            })
        };
        keys.chunks(BATCH_UPDATES).map(batch).collect()
    }

    /// The entries rows of the log that it left, which a step into another log has
    /// to replace.
    pub(crate) fn parked_rows(&self) -> Vec<(ExecutionPosition, usize, Option<Ballot>)> {
        let parked = self.first_frame.parked.as_ref();
        parked.map_or_else(Vec::new, |p| p.machine().entries_rows().collect())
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
            let parked = self.first_frame.parked.as_ref();
            record
                .and_then(|r| r.payload)
                .or_else(|| parked?.admission(command))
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
        let takes_part = self.takes_part_by_frame();
        let Some(boot) = self.boot.filter(|_| takes_part) else {
            return;
        };
        let (label, log) = match self.first_frame.parked.as_ref() {
            // Its label is a frame ballot, so without the log it would say that
            // nothing of that ballot is here. A newer label isn't durable yet.
            Some(parked) => match parked.machine().log_report() {
                Some(log) => (parked.machine().label(), Some(log)),
                None => return,
            },
            None => (self.ballots.synced(), None),
        };
        let executed = self.learner.executed_through();
        let report = FrameMessage::Report {
            ballot,
            replica: self.config.identity.replica,
            store: self.ballots.identity().store,
            label,
            executed,
            heard: self.behind_voters.map_or(executed, |at| at.max(executed)),
            log,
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
        match message {
            FrameMessage::Sync { .. } => return self.on_frame_sync(from, message),
            FrameMessage::PartRequest { after, log } => {
                return self.answer_part(from, after, log);
            }
            _ => {}
        }
        let FrameMessage::Report {
            ballot,
            replica,
            store,
            heard,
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
        // That stays so when this campaign is over, and whoever this voter promises next
        // may never hear from the one that executed it.
        self.hear_executed(heard);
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

    /// A voter executed through `executed`: it said so, or another that heard it did.
    fn hear_executed(&mut self, executed: ExecutionPosition) {
        if executed > self.learner.executed_through() {
            let ahead = self.behind_voters.map_or(executed, |at| at.max(executed));
            self.behind_voters = Some(ahead);
        }
    }

    /// A candidate goes by the log that this voter was in, and asks for its parts.
    fn answer_part(&mut self, to: PeerId, after: ExecutionPosition, log: Place) -> Vec<Effect> {
        let parked = self.first_frame.parked.as_ref();
        let part = parked.and_then(|p| p.machine().part(after, log));
        let (Some(part), Some(boot)) = (part, self.boot) else {
            return Vec::new();
        };
        let ballot = self.ballots.promised();
        let send = PendingSend {
            context: self.ballots.context(boot, ballot, LocalJournalSeq::ZERO),
            requires: Vec::new(),
            to,
            frame: ProtocolMessage::FrameLog(part).encode(),
        };
        publish_all(self.outbox.as_mut(), [send]);
        self.release()
    }

    /// A frame ballot's Sync, which its leader says again until it is acknowledged.
    fn on_frame_sync(&mut self, from: PeerId, sync: FrameMessage) -> Vec<Effect> {
        if !self.takes_part_by_frame() {
            // It writes no row of a frame log. The leader sends the Sync again.
            self.rejections.push(FollowerRejection::NotPrepared);
            return Vec::new();
        }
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
        // Its leader executed that far.
        self.hear_executed(start.position);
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

    /// Whether only what others executed takes it to a frame ballot: to the start of the
    /// log whose Sync it holds, or as far as those that its campaign counts.
    pub(super) fn pulls_for_first_frame(&self) -> bool {
        self.before_the_log().is_some() || self.awaits_executed().is_some()
    }

    /// How far a voter that its open campaign counts executed, if it waits for that.
    pub(super) fn awaits_executed(&self) -> Option<ExecutionPosition> {
        self.campaign.as_ref()?;
        if self.campaigns_without_pages() {
            return None;
        }
        self.furthest().map(|(_, at)| at)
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
            if !self.takes_part_by_frame() {
                // Its store may have no row of a frame log, and a selection by command
                // would leave out what that ballot decided. Another voter has to lead.
                return Way::Wait;
            }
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
                let start = self.learner.executed_through();
                let end = start.get().saturating_add(entries.len() as u64);
                if let Ok(known) = ExecutionPosition::new(end)
                    && let Some(executed) = self.behind_voters.filter(|at| *at > known)
                {
                    self.rejections
                        .push(FollowerRejection::LacksExecuted { known, executed });
                    self.campaign = None;
                    return true;
                }
                self.first_frame.step = Some(FrameStep::First {
                    ballot: decision.ballot,
                    source: decision.source_ballot,
                    start,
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
///
/// It has no end of a configuration (rule 13). A frame ballot's leader puts one last in
/// its own log, and here it would stand among the others.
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
        if transition_of(payload).is_some() {
            return Err(NoLayout::End(entry.command));
        }
        Ok(LogEntry::Command(payload.clone()))
    };
    log.into_iter().map(entry).collect()
}

#[cfg(test)]
mod tests {
    use coord_types::ids::{ConfigurationEpoch, NamespaceId, RequestSequence};
    use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};

    use super::*;
    use crate::leader::CONSERVATIVE_KEY;

    fn epoch(n: u64) -> ConfigurationEpoch {
        ConfigurationEpoch::new(n).unwrap()
    }

    /// The first log of a selection with one command that has the payload.
    fn first(operation: CanonicalOperation) -> (CommandId, Result<Vec<LogEntry>, NoLayout>) {
        let mut logical = LogicalRequest::new(NamespaceId([5; 16]), operation);
        logical.canonicalize();
        let payload = PayloadRecordV1 {
            retry_key: coord_types::RetryKey {
                cluster_id: coord_types::ids::ClusterId([1; 16]),
                domain_id: coord_types::ids::DomainId([2; 16]),
                session_id: coord_types::ids::SessionId([0; 16]),
                client_instance_id: coord_types::ids::ClientInstanceId([0; 16]),
                request_sequence: RequestSequence::new(1).unwrap(),
            },
            logical: logical.canonical_bytes().unwrap(),
            admission: None,
            ack_through: 0,
        };
        let command = CommandId::from_canonical(&payload.retry_key, &payload.logical);
        let mut table = CommandTable::with_capacity(4);
        let keys = alloc::vec![CONSERVATIVE_KEY.to_vec()];
        table
            .initialize(command, payload.admission_digest(), keys)
            .unwrap();
        let ballot = Ballot {
            epoch: epoch(1),
            number: 1,
            leader: ReplicaId([1; 16]),
        };
        let decision = SyncDecision {
            ballot,
            source_ballot: ballot,
            entries: BTreeMap::new(),
            reproposed: BTreeSet::from([command]),
            counted: BTreeMap::new(),
            nothing: BTreeSet::new(),
        };
        let payloads = BTreeMap::from([(command, payload)]);
        (command, log_of(&decision, &table, &payloads))
    }

    /// No voter takes one along from a log that it left, and none comes by command.
    #[test]
    fn a_first_log_has_no_end_of_a_configuration() {
        let put = CanonicalOperation::Put(PutOp {
            key: b"k".to_vec(),
            value: Vec::new(),
            lease: None,
            prev_kv: false,
        });
        assert_eq!(first(put).1.map(|log| log.len()), Ok(1));
        let (end, log) = first(CanonicalOperation::EndConfiguration {
            from: epoch(1),
            to: epoch(2),
            subject: Digest32([7; 32]),
        });
        assert_eq!(log, Err(NoLayout::End(end)));
    }
}
