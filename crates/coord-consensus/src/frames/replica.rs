//! A voter in frame ballots as a runtime drives it (TIP-0003 phase F3,
//! `docs/tip-0003-perf2.md`): events in, effects out, as `Leader` and `Follower`
//! have them. [`Machine`] decides; here are admission, execution and results.
//!
//! **A turn is the runtime's.** Everything that a voter took since the last
//! [`Replica::cut`] is in as few batches as it fits. So the runtime has to lower
//! in groups.
//!
//! **What executes** is decided and in a batch given out already. The store's
//! journal takes batches in order, so it has a command's row before its
//! execution, whatever a crash leaves of it (rule 11).

use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;

use coord_core::capability::{
    EstablishError, EstablishedResult, EstablishmentEvidence, ReleasedResult,
};
use coord_core::effect::{BootId, Effect, EffectContext, PeerId, PersistBatch};
use coord_core::event::{AuthenticatedPeerMessage, Event, StorageError, StorageEvent};
use coord_core::outbox::BarrierAllocator;
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::{
    Ballot, DomainId, ExecutionPosition, LocalJournalSeq, ReplicaId, ReplicaIncarnation,
};
use coord_types::wire_v1::{MessageV1, RequestV1, decode_stream};
use coord_types::{CommandId, RetryKey};

use super::Entry;
use super::machine::{Domain, Fault, Limits, Machine, NotAVoter, Say, Send};
use super::rows::{EntriesRowV1, LogRowV1, NotALog, restore};
use super::voter::is_above;
use super::wire::{FrameMessage, LogEntry, Place, transition_of};
use crate::ballot::ConfigurationIdentity;
use crate::commands::NOTHING_ADMISSION;
use crate::digest::{self, DigestSet};
use crate::follower::FollowerConfig;
use crate::leader::is_service_request;
use crate::learner::AppliedOutcome;
use crate::messages::{ProtocolMessage, SubmissionRefusal};
use crate::quorum::BallotConfiguration;
use crate::recovery::CountedStore;
use crate::rows::PayloadRecordV1;

/// Who the voter is, and its limits.
#[derive(Clone, Debug)]
pub struct ReplicaConfig {
    /// Its configuration.
    pub identity: ConfigurationIdentity,
    /// The trusted frontend beside it.
    pub frontend: PeerId,
    /// How many commands may wait to be executed. A leader proposes no more.
    pub capacity: usize,
    /// The position before the log's first command.
    pub start: ExecutionPosition,
    /// The bounds of its messages, batches and open commands.
    pub limits: Limits,
}

/// Where the log of a domain starts. Its digest says the domain and the position
/// and nothing else, so voters that start at one place agree.
pub fn start_of(domain: &DomainId, position: ExecutionPosition) -> Place {
    Place {
        position,
        digest: HashDomain::FrameLog.digest(&[&domain.0, &position.to_be_bytes()]),
    }
}

/// Why the voter cannot go on. It stops, and starts again from its store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stopped {
    /// The machine's reason.
    Machine(Fault),
    /// One of its batches will never be durable.
    Batch,
}

/// Why a voter does not start from its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotRestored {
    /// They are not a log.
    Log(NotALog),
    /// They are not this voter's.
    Voter(NotAVoter),
}

/// An input that led to nothing, for the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameRejection {
    /// A request that is not one.
    MalformedRequest,
    /// Too many commands wait to be executed, decided or journaled.
    Backpressure,
    /// The command was admitted before under other facts.
    OtherFacts(CommandId),
    /// The log has come to its configuration's end, and takes nothing more.
    Ended,
}

/// Why an outcome is not the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotNext {
    /// The log has another command there, or none that is decided.
    Command(CommandId),
    /// It was applied at another position.
    Position(ExecutionPosition),
    /// It is no result.
    Result(EstablishError),
}

/// One voter in frame ballots.
#[derive(Debug)]
pub struct Replica {
    config: ReplicaConfig,
    machine: Machine,
    /// The configuration of the machine's label.
    quorum: BallotConfiguration,
    boot: Option<(BootId, BarrierAllocator)>,
    /// The batches on their way: the barrier's sequence, and the machine's number.
    batches: VecDeque<(u64, u64)>,
    /// How many of the log's commands were executed.
    executed: usize,
    /// The command that the last admitted request became.
    admitted: Option<CommandId>,
    /// Commands that this voter proposed for clients.
    entered: u64,
    /// The next admitted request came to this voter alone.
    relayed: bool,
    release_again: Vec<(CommandId, RetryKey, Digest32)>,
    /// What was executed and is not in the machine's log: from before the log's first
    /// command, or dropped from memory. A client may ask for it again, and it has its
    /// place already.
    before: DigestSet<CommandId>,
    /// The Sync of a ballot that this machine can't install.
    elsewhere: Option<(PeerId, ProtocolMessage)>,
    /// The admission of those whose records still say it.
    admissions: BTreeMap<CommandId, Digest32>,
    rejections: Vec<FrameRejection>,
    failed: bool,
}

impl Replica {
    /// A voter of a new domain that starts in frame ballots, at `first`. `fresh`
    /// says that the store was never used: only then does the first ballot's
    /// leader lead.
    pub fn new(config: ReplicaConfig, first: Ballot, fresh: bool) -> Result<Self, NotAVoter> {
        let machine = Machine::new(domain(&config), first, fresh)?;
        Self::over(config, machine, 0)
    }

    /// A voter from its store's rows, given with the position that each follows,
    /// in key order. It had executed through `executed`. The log starts where they
    /// say, whatever `config` has.
    pub fn restore(
        config: ReplicaConfig,
        (promised, executed): (Ballot, ExecutionPosition),
        row: &LogRowV1,
        rows: Vec<(ExecutionPosition, EntriesRowV1)>,
        staged: Vec<(Ballot, ExecutionPosition, EntriesRowV1)>,
    ) -> Result<Self, NotRestored> {
        let parts: Vec<_> = rows
            .iter()
            .map(|(after, part)| (*after, part.entries.len(), part.accepted))
            .collect();
        let keys: Vec<_> = staged.iter().map(|(b, after, _)| (*b, *after)).collect();
        // Those of another ballot are of a Sync that was never switched in.
        let of_label = staged.into_iter().filter(|(b, ..)| *b == row.label);
        let of_label = of_label.map(|(_, after, part)| (after, part));
        let restored = restore(row, rows, of_label).map_err(NotRestored::Log)?;
        let config = ReplicaConfig {
            start: restored.start.position,
            ..config
        };
        let start = config.start.get();
        let done = executed.get().checked_sub(start);
        let done = done.and_then(|n| usize::try_from(n).ok());
        let done = done.ok_or(NotRestored::Voter(NotAVoter::State))?;
        Machine::resume(domain(&config), promised, executed, restored, parts, keys)
            .and_then(|machine| Self::over(config, machine, done))
            .map_err(NotRestored::Voter)
    }

    pub(super) fn over(
        config: ReplicaConfig,
        machine: Machine,
        executed: usize,
    ) -> Result<Self, NotAVoter> {
        let quorum = configuration(&config, machine.label()).ok_or(NotAVoter::Voters)?;
        Ok(Replica {
            config,
            machine,
            quorum,
            boot: None,
            batches: VecDeque::new(),
            executed,
            admitted: None,
            entered: 0,
            relayed: false,
            release_again: Vec::new(),
            before: digest::set(),
            elsewhere: None,
            admissions: BTreeMap::new(),
            rejections: Vec::new(),
            failed: false,
        })
    }

    /// Boots it with the allocator of the voter that it was, whose boot goes on.
    pub(super) fn boot_with(&mut self, boot_id: BootId, alloc: BarrierAllocator) {
        self.boot = Some((boot_id, alloc));
    }

    /// Learns what this voter executed before the log's first command, with the
    /// admission that each was executed under, where a record still says it.
    pub fn remember(&mut self, executed: impl IntoIterator<Item = (CommandId, Option<Digest32>)>) {
        for (command, admission) in executed {
            if self.machine.position_of(&command).is_none() {
                self.before.insert(command);
                if let Some(admission) = admission {
                    self.admissions.insert(command, admission);
                }
            }
        }
    }

    /// Deletes the per-command rows of commands that this voter had and did not
    /// execute. No frame ballot reads them, and were it to go back to per-command
    /// ballots, it would report them at a label that they aren't of. A crash can
    /// come between the step and this, so a restarted voter does it again.
    pub fn drop_unexecuted(&mut self, commands: impl IntoIterator<Item = CommandId>) {
        self.machine.drop_commands(commands);
    }

    pub(super) const fn machine_mut(&mut self) -> &mut Machine {
        &mut self.machine
    }

    /// Takes one event. What a submission or a message leads to comes with the
    /// next [`Replica::cut`], but for a refusal.
    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        match event {
            Event::Boot {
                boot_id,
                incarnation,
            } => {
                self.boot = Some((boot_id, BarrierAllocator::new(incarnation, boot_id)));
                Vec::new()
            }
            Event::Admitted(request) => self.on_admitted(&request.frame, request.receipt.facts()),
            Event::Peer(message) => {
                self.on_peer(&message);
                Vec::new()
            }
            Event::Storage(event) => self.on_storage(&[event]),
            _ => Vec::new(),
        }
    }

    // A turn.

    /// Ends the turn: its batches, in their order, and what may be said at once.
    pub fn cut(&mut self) -> Vec<Effect> {
        self.forget_executed();
        let Some((_, alloc)) = self.boot.as_mut() else {
            return Vec::new();
        };
        let turn = self.machine.turn();
        let mut effects = Vec::with_capacity(turn.sends.len() + turn.batches.len());
        for batch in turn.batches {
            let barrier = alloc.allocate();
            self.batches.push_back((barrier.sequence, batch.id));
            effects.push(Effect::Persist(PersistBatch {
                barrier,
                base: None,
                updates: batch.updates,
            }));
        }
        self.follow_label();
        self.send(turn.sends, &mut effects);
        effects
    }

    /// Commands that were executed go from memory, but for the last ones and for all
    /// their names ([`Machine::drop_executed`]). Whoever asks for the payload of one is
    /// served from the store, or answered from the node's records.
    fn forget_executed(&mut self) {
        for name in self.machine.drop_executed(self.executed) {
            self.before.insert(name.command);
            if name.admission == NOTHING_ADMISSION {
                self.admissions.insert(name.command, name.admission);
            }
        }
    }

    /// Whether other voters lack what this one has in its store alone.
    pub const fn owes_older(&self) -> bool {
        self.boot.is_some() && self.machine.owes_older()
    }

    /// Answers them from the store ([`Machine::serve_older`]). It goes with the next
    /// [`Replica::cut`] or [`Replica::sends`].
    pub fn serve_older(
        &mut self,
        read: impl FnMut(ExecutionPosition) -> Option<(ExecutionPosition, EntriesRowV1)>,
    ) {
        self.machine.serve_older(read);
    }

    /// Whether a turn is owed.
    pub fn owes_cut(&self) -> bool {
        self.boot.is_some() && self.machine.has_turn()
    }

    /// What may be said within a turn: a leader's frontier among it.
    pub fn sends(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        if self.boot.is_some() && self.machine.has_sends() {
            let sends = self.machine.take_sends();
            self.send(sends, &mut effects);
        }
        effects
    }

    /// Batches of this voter became durable, or never will.
    pub fn on_storage(&mut self, events: &[StorageEvent]) -> Vec<Effect> {
        let mut through = None;
        for event in events {
            match event {
                StorageEvent::JournalDurable { barrier_id, .. }
                | StorageEvent::Materialized { barrier_id, .. } => {
                    let reached = |(sequence, _): &(u64, u64)| *sequence <= barrier_id.sequence;
                    // Another part's barrier says nothing of these.
                    if self.batches.iter().any(|b| b.0 == barrier_id.sequence) {
                        while self.batches.front().is_some_and(reached) {
                            through = self.batches.pop_front().map(|(_, id)| id);
                        }
                    }
                }
                StorageEvent::Failed { barrier_id, error } => {
                    self.failed |= *error != StorageError::Indeterminate
                        && self.batches.iter().any(|b| b.0 == barrier_id.sequence);
                }
                StorageEvent::LocalCheckpointPublished { .. } => {}
            }
        }
        if let Some(id) = through {
            self.machine.durable(id);
            self.follow_label();
        }
        self.sends()
    }

    /// The stores counted by a Sync that the voter installed or bound since the
    /// last call, and its leader. They have to be recorded before the voter hears
    /// anything more, and be in the journal before the next [`Replica::cut`]'s
    /// batches.
    pub fn take_counted(&mut self) -> Option<(ReplicaId, BTreeMap<ReplicaId, CountedStore>)> {
        let counted = self.machine.take_counted();
        (!counted.is_empty()).then(|| (self.machine.label().leader, counted))
    }

    fn send(&self, sends: Vec<Send>, effects: &mut Vec<Effect>) {
        let Some((boot_id, _)) = &self.boot else {
            return;
        };
        let context = self.context(*boot_id);
        // A frame goes to each follower, and is encoded once.
        let mut last: Option<(Say, Vec<u8>)> = None;
        for Send { to, say } in sends {
            let frame = match &last {
                Some((said, frame)) if *said == say => frame.clone(),
                _ => {
                    let frame = self.message(&say).encode();
                    last = Some((say, frame.clone()));
                    frame
                }
            };
            effects.push(Effect::SendWhenDurable {
                context,
                // The machine held it back for as long as it had to.
                requires: Vec::new(),
                to: PeerId {
                    replica: to,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                frame,
            });
        }
    }

    fn context(&self, boot_id: BootId) -> EffectContext {
        EffectContext {
            domain: self.config.identity.domain,
            replica_incarnation: self.config.identity.incarnation,
            boot_id,
            configuration: self.config.identity.epoch,
            ballot: self.machine.promised(),
            required_journal_seq: LocalJournalSeq::ZERO,
        }
    }

    fn message(&self, say: &Say) -> ProtocolMessage {
        match say {
            Say::Campaign(ballot) => ProtocolMessage::NewLeader {
                ballot: *ballot,
                executed: self.executed_through(),
                store: self.config.identity.store,
            },
            Say::Frame(message) => ProtocolMessage::FrameLog(message.clone()),
            Say::ByCommand(message) => (**message).clone(),
        }
    }

    pub(super) fn follow_label(&mut self) {
        let label = self.machine.label();
        if label != self.quorum.ballot()
            && let Some(quorum) = configuration(&self.config, label)
        {
            self.quorum = quorum;
        }
    }

    // What comes in.

    fn on_peer(&mut self, message: &AuthenticatedPeerMessage) {
        let provenance = message.provenance();
        if provenance.is_voter()
            && let Ok(said) = ProtocolMessage::decode(message.frame())
        {
            self.hear(provenance.from(), provenance.incarnation(), said);
        }
    }

    /// What another voter says. Messages of per-command ballots are passed over, but for
    /// what a candidate by command asks of the voter's report.
    pub fn hear(
        &mut self,
        from: ReplicaId,
        incarnation: ReplicaIncarnation,
        message: ProtocolMessage,
    ) {
        let message = match self.meet_elsewhere(from, incarnation, message) {
            Some(message) => message,
            None => return,
        };
        let say = match message {
            ProtocolMessage::NewLeader { ballot, .. } => Say::Campaign(ballot),
            ProtocolMessage::FrameLog(message) => Say::Frame(message),
            ProtocolMessage::ReportPageRequest { ballot, pages } if self.boot.is_some() => {
                return self.machine.on_page_request(from, ballot, &pages);
            }
            ProtocolMessage::PayloadRequest { commands } if self.boot.is_some() => {
                return self.machine.on_payload_request(from, &commands);
            }
            _ => return,
        };
        if self.boot.is_some() {
            self.machine.receive(from, incarnation, say);
            self.follow_label();
        }
    }

    /// The Sync of a ballot above its label whose log starts elsewhere, or that is a
    /// ballot by command. So no majority installed this voter's own ballot. It is
    /// promised first, as after its candidate's campaign, and kept for whom this
    /// voter steps aside for ([`Replica::steps_aside`]). Anything else is given back.
    fn meet_elsewhere(
        &mut self,
        from: ReplicaId,
        incarnation: ReplicaIncarnation,
        message: ProtocolMessage,
    ) -> Option<ProtocolMessage> {
        let ballot = match &message {
            ProtocolMessage::Sync(decision) => decision.ballot,
            ProtocolMessage::FrameLog(FrameMessage::Sync { ballot, start, .. })
                if *start != self.machine.start() && !self.machine.is_crossing() =>
            {
                *ballot
            }
            _ => return Some(message),
        };
        if self.boot.is_none() || ballot.leader != from || !is_above(&ballot, &self.machine.label())
        {
            return None;
        }
        if is_above(&ballot, &self.machine.promised()) {
            self.machine
                .receive(from, incarnation, Say::Campaign(ballot));
        }
        if self.machine.promised() == ballot {
            let from = PeerId {
                replica: from,
                incarnation,
            };
            self.elsewhere = Some((from, message));
        }
        None
    }

    /// The Sync that this voter can only install as a voter by command, once its
    /// store has all that it wrote. Whoever runs it then makes that voter from the
    /// store, which takes this one along ([`Follower::take_place`]).
    pub fn steps_aside(&mut self) -> Option<(PeerId, ProtocolMessage)> {
        let ballot = match &self.elsewhere.as_ref()?.1 {
            ProtocolMessage::Sync(decision) => decision.ballot,
            ProtocolMessage::FrameLog(FrameMessage::Sync { ballot, .. }) => *ballot,
            _ => return None,
        };
        if ballot != self.machine.promised() {
            self.elsewhere = None;
            return None;
        }
        if !self.machine.is_settled() || !self.batches.is_empty() || self.stopped().is_some() {
            return None;
        }
        self.elsewhere.clone()
    }

    /// Gives that Sync up: it names another store than its leader's.
    pub fn refuse_to_step_aside(&mut self) {
        self.elsewhere = None;
    }

    /// The configuration of a voter by command in its place.
    pub fn follower_config(&self) -> FollowerConfig {
        FollowerConfig {
            identity: self.config.identity.clone(),
            quorum: self.quorum.clone(),
            genesis: self.machine.label(),
            frontend: self.config.frontend,
            capacity: self.config.capacity,
        }
    }

    /// The boot of the voter that takes its place.
    pub(crate) fn hand_over(&mut self) -> Option<(BootId, BarrierAllocator)> {
        self.boot.take()
    }

    /// The admission that a command of its log, or from before it, has.
    pub(crate) fn admission(&self, command: &CommandId) -> Option<Digest32> {
        let at = self.machine.position_of(command);
        let name = at.and_then(|at| self.machine.name(at));
        name.map(|name| name.admission)
            .or_else(|| self.admissions.get(command).copied())
    }

    /// Says again what seems lost.
    pub fn tick(&mut self) {
        if self.boot.is_some() {
            self.machine.tick();
            self.follow_label();
        }
    }

    /// There is a new link to another voter.
    pub fn linked(&mut self, to: ReplicaId) {
        if self.boot.is_some() {
            self.machine.linked(to);
        }
    }

    /// A message to another voter was not sent.
    pub fn unsent(&mut self, to: ReplicaId) {
        self.machine.unsent(to);
    }

    /// Campaigns for a ballot of its own.
    pub fn campaign(&mut self, ballot: Ballot) {
        if self.boot.is_some() {
            self.machine.campaign(ballot);
        }
    }

    // Submissions.

    fn on_admitted(
        &mut self,
        frame: &[u8],
        facts: coord_core::capability::AdmissionFacts,
    ) -> Vec<Effect> {
        let relayed = core::mem::take(&mut self.relayed);
        self.admitted = None;
        if self.boot.is_none() {
            return Vec::new();
        }
        let Some(payload) = payload_of(frame, Some(facts)) else {
            self.rejections.push(FrameRejection::MalformedRequest);
            return Vec::new();
        };
        self.propose(payload, true, relayed)
    }

    /// Proposes one of the service's own commands, as [`crate::Leader`] does. A follower
    /// takes none ahead: it's the leader that has them ordered. Only a frame ballot's
    /// leader ends a configuration (rule 13), and only its own. An end acknowledges no
    /// request: its entry doesn't say what it would, and all who have the entry have to
    /// have the same bytes.
    pub fn propose_service(&mut self, frame: &[u8]) -> Vec<Effect> {
        let epoch = self.quorum.epoch();
        let is_ours = |payload: &PayloadRecordV1| match transition_of(payload) {
            Some(end) => end.from == epoch && end.to > epoch && payload.ack_through == 0,
            None => is_service_request(frame),
        };
        match payload_of(frame, None).filter(is_ours) {
            Some(payload) if self.boot.is_some() && self.leads() => {
                self.propose(payload, false, false)
            }
            Some(_) => Vec::new(),
            None => {
                self.rejections.push(FrameRejection::MalformedRequest);
                Vec::new()
            }
        }
    }

    fn propose(&mut self, payload: PayloadRecordV1, client: bool, relayed: bool) -> Vec<Effect> {
        let retry_key = payload.retry_key;
        let entry = LogEntry::Command(payload);
        let name = entry.entry();
        let command = name.command;
        if client {
            self.admitted = Some(command);
        }
        let leads = self.leads();
        if relayed && !leads {
            // Whatever it knows of the command, it answers for none.
            return self.refuse(command, SubmissionRefusal::NotLeading);
        }
        if let Some(at) = self.machine.position_of(&command) {
            return if leads && client {
                self.present_again(at, retry_key, name.admission)
            } else {
                Vec::new()
            };
        }
        if self.before.contains(&command) {
            return if leads && client {
                self.present_older(command, retry_key, name.admission)
            } else {
                Vec::new()
            };
        }
        if !leads {
            // Rule 5. It votes only from the fast set, and only below a bound.
            let _ = self.machine.take_ahead_named(name, entry);
            return Vec::new();
        }
        if self.machine.is_ended() {
            self.rejections.push(FrameRejection::Ended);
        } else if self.unexecuted() >= self.config.capacity || !self.machine.has_room() {
            self.rejections.push(FrameRejection::Backpressure);
        } else if self.machine.propose_named(name, entry).is_ok() && client {
            self.entered += 1;
        }
        Vec::new()
    }

    /// The log has the command. A client that asks again may have missed its
    /// answer.
    fn present_again(&mut self, at: usize, key: RetryKey, admission: Digest32) -> Vec<Effect> {
        let held = self.machine.entry(at);
        let Some((held, name)) = held.zip(self.machine.name(at).copied()) else {
            return Vec::new();
        };
        if matches!(held, LogEntry::Nothing(_)) {
            if at < self.machine.decided() {
                return self.refuse(name.command, SubmissionRefusal::DecidedNothing);
            }
        } else if name.admission != admission {
            return self.refuse_facts(name.command, name.admission);
        } else if at < self.executed {
            self.release_again.push((name.command, key, admission));
        }
        // Else its release is still to come.
        Vec::new()
    }

    /// The command was executed, and is not in the machine's log.
    fn present_older(
        &mut self,
        command: CommandId,
        key: RetryKey,
        admission: Digest32,
    ) -> Vec<Effect> {
        match self.admissions.get(&command) {
            Some(held) if *held == NOTHING_ADMISSION => {
                return self.refuse(command, SubmissionRefusal::DecidedNothing);
            }
            Some(held) if *held != admission => return self.refuse_facts(command, *held),
            Some(_) => self.release_again.push((command, key, admission)),
            // It is history. Its collector answers from its own node's record, as
            // it does for a leader by command that forgot it.
            None => {}
        }
        Vec::new()
    }

    fn refuse_facts(&mut self, command: CommandId, accepted: Digest32) -> Vec<Effect> {
        self.rejections.push(FrameRejection::OtherFacts(command));
        self.refuse(command, SubmissionRefusal::OtherFacts { accepted })
    }

    fn refuse(&self, command: CommandId, refusal: SubmissionRefusal) -> Vec<Effect> {
        let Some((boot_id, _)) = &self.boot else {
            return Vec::new();
        };
        let ballot = self.machine.label();
        alloc::vec![Effect::SendWhenDurable {
            context: self.context(*boot_id),
            requires: Vec::new(),
            to: self.config.frontend,
            frame: ProtocolMessage::Refused {
                ballot,
                command,
                refusal,
            }
            .encode(),
        }]
    }

    /// Whether the log has come to its configuration's end, decided or not (rule 13).
    /// A leader answers no read then: once the end is decided the next configuration
    /// may go on, and this one doesn't hear of it.
    pub fn is_ended(&self) -> bool {
        self.machine.is_ended()
    }

    // Execution.

    /// The next command to execute.
    pub fn next_executable(&self) -> Option<CommandId> {
        self.next().map(|name| name.command)
    }

    /// Nothing, once the voter has to stop.
    fn next(&self) -> Option<Entry> {
        if self.stopped().is_some() {
            return None;
        }
        let ready = self.machine.decided().min(self.machine.given());
        let next = (self.executed < ready).then_some(self.executed)?;
        self.machine.name(next).copied()
    }

    /// The payload of a command of the log.
    pub fn payload(&self, command: &CommandId) -> Option<&PayloadRecordV1> {
        match self.entry(command)? {
            LogEntry::Command(payload) => Some(payload),
            LogEntry::Nothing(_) => None,
        }
    }

    /// Whether the command was decided as nothing.
    pub fn is_nothing(&self, command: &CommandId) -> bool {
        matches!(self.entry(command), Some(LogEntry::Nothing(_)))
    }

    fn entry(&self, command: &CommandId) -> Option<&LogEntry> {
        self.machine.entry(self.machine.position_of(command)?)
    }

    /// The next command was executed. A leader releases its result.
    pub fn applied(
        &mut self,
        command: CommandId,
        outcome: &AppliedOutcome,
    ) -> Result<Vec<Effect>, NotNext> {
        let next = self.next();
        let entry = next
            .filter(|e| e.command == command)
            .ok_or(NotNext::Command(command))?;
        let position = self
            .position(self.executed + 1)
            .filter(|p| *p == outcome.position)
            .ok_or(NotNext::Position(outcome.position))?;
        let before = self.executed.checked_sub(1);
        let before = before.and_then(|n| self.machine.name(n));
        let result = EstablishedResult::establish(EstablishmentEvidence {
            command,
            epoch: self.quorum.epoch(),
            ballot: self.quorum.ballot(),
            position,
            closed_predecessors: before.map(|e| e.command).into_iter().collect(),
            result_digest: outcome.result_digest,
            revision: outcome.revision,
            fast_path: false,
        })
        .map_err(NotNext::Result)?;
        self.executed += 1;
        let mut effects = alloc::vec![Effect::Established(result.clone())];
        if self.leads() {
            let released = ReleasedResult::from_gate(result, outcome.response.clone(), false);
            effects.push(Effect::Released(released.with_admission(entry.admission)));
        }
        Ok(effects)
    }

    // What the runtime reads.

    /// Whether it leads: it may propose, and answers.
    pub fn leads(&self) -> bool {
        self.boot.is_some() && self.machine.leads().is_some()
    }

    /// Whether it is a candidate that may still come to lead.
    pub fn campaigning(&self) -> bool {
        self.machine.campaigning()
    }

    /// Why it has to stop, if it has.
    pub fn stopped(&self) -> Option<Stopped> {
        let machine = self.machine.fault().cloned().map(Stopped::Machine);
        machine.or_else(|| self.failed.then_some(Stopped::Batch))
    }

    /// The ballot it promised last.
    pub fn promised(&self) -> Ballot {
        self.machine.promised()
    }

    /// Rule 12: whether it confirms a read at the ballot.
    pub fn confirms(&self, ballot: &Ballot) -> bool {
        self.machine.confirms(ballot)
    }

    /// The configuration at the ballot whose Sync it installed last.
    pub const fn quorum(&self) -> &BallotConfiguration {
        &self.quorum
    }

    /// Its configuration.
    pub const fn identity(&self) -> &ConfigurationIdentity {
        &self.config.identity
    }

    /// How many commands its log has: what a read that comes now waits for.
    pub fn log_end(&self) -> u64 {
        self.machine.end() as u64
    }

    /// Whether it executed so many of its log's commands.
    pub fn executed_count(&self, count: u64) -> bool {
        self.executed as u64 >= count
    }

    /// The payloads of its log that it did not execute.
    pub(crate) fn unexecuted_payloads(&self) -> Vec<PayloadRecordV1> {
        self.machine.payloads_after(self.executed_through())
    }

    /// The position it executed through.
    pub fn executed_through(&self) -> ExecutionPosition {
        self.position(self.executed).unwrap_or(self.config.start)
    }

    fn position(&self, n: usize) -> Option<ExecutionPosition> {
        let position = self.config.start.get().checked_add(n as u64)?;
        ExecutionPosition::new(position).ok()
    }

    /// Commands of its log that it has not executed.
    pub fn unexecuted(&self) -> usize {
        self.machine.end() - self.executed
    }

    /// Those of them that it knows to be decided.
    pub fn decided_unexecuted(&self) -> usize {
        self.machine.decided() - self.executed
    }

    /// Whether its log has the command, or it was executed before that.
    pub fn knows(&self, command: &CommandId) -> bool {
        self.machine.position_of(command).is_some() || self.before.contains(command)
    }

    /// Its machine.
    pub const fn machine(&self) -> &Machine {
        &self.machine
    }

    /// The command that the last admitted request became.
    pub const fn admitted(&self) -> Option<CommandId> {
        self.admitted
    }

    /// How many commands it proposed for clients.
    pub const fn entered(&self) -> u64 {
        self.entered
    }

    /// Whether it was booted: it takes nothing before that.
    pub const fn booted(&self) -> bool {
        self.boot.is_some()
    }

    /// The Sync that it is fetching the log of ([`Machine::held_sync`]).
    pub fn held_sync(&self) -> Option<(Ballot, &BTreeMap<ReplicaId, CountedStore>)> {
        self.machine.held_sync()
    }

    /// Gives up that Sync: it names another store than its leader's.
    pub fn refuse_held_sync(&mut self) {
        self.machine.refuse_held_sync();
    }

    /// The next admitted request came to this voter alone, so it is refused if
    /// the voter does not lead.
    pub const fn mark_next_relayed(&mut self) {
        self.relayed = true;
    }

    /// Executed commands that were presented again: the daemon answers them from
    /// its records.
    pub fn take_release_again(&mut self) -> Vec<(CommandId, RetryKey, Digest32)> {
        core::mem::take(&mut self.release_again)
    }

    /// The inputs that led to nothing since the last call.
    pub fn take_rejections(&mut self) -> Vec<FrameRejection> {
        core::mem::take(&mut self.rejections)
    }
}

pub(super) fn domain(config: &ReplicaConfig) -> Domain {
    let identity = &config.identity;
    Domain {
        me: identity.replica,
        store: identity.store,
        incarnation: identity.incarnation,
        voters: identity.voters.clone(),
        start: start_of(&identity.domain, config.start),
        limits: config.limits,
    }
}

fn configuration(config: &ReplicaConfig, ballot: Ballot) -> Option<BallotConfiguration> {
    let voters = config.identity.voters.clone();
    BallotConfiguration::c2_default(ballot.epoch, ballot, voters).ok()
}

/// The payload of a frame with one request. Its logical bytes are the canonical
/// encoding of what they decode to, so the command's name comes from them.
fn payload_of(
    frame: &[u8],
    admission: Option<coord_core::capability::AdmissionFacts>,
) -> Option<PayloadRecordV1> {
    let mut messages = decode_stream(frame).ok()?;
    let (1, Some(MessageV1::Request(request))) = (messages.len(), messages.pop()) else {
        return None;
    };
    request.logical().ok()?;
    let RequestV1 {
        retry_key,
        logical,
        ack_through,
        ..
    } = request;
    Some(PayloadRecordV1 {
        retry_key,
        logical: logical.into_inner(),
        admission,
        ack_through,
    })
}
