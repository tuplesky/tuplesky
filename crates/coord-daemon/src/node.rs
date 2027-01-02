//! Driving one voter: events in, effects carried out (design Sections
//! 3.1, 17.3, 22.1).
//!
//! The protocol machines are pure. They take an [`Event`] and return
//! [`Effect`]s, and they touch neither disk nor socket -- which is what
//! lets the simulator replay them and the model checker reason about
//! them, and it means a real process has to do everything they describe.
//! That work is this module.
//!
//! Three of the rules it keeps are not visible in a machine's own code,
//! because the machine states them by *describing* a send rather than
//! performing one:
//!
//! * A send waits for every barrier it named to be durable. A vote or a
//!   promise that reaches a peer before the record behind it survives a
//!   crash is a vote this replica cannot honour afterwards, which is the
//!   one thing the protocol may never do.
//! * A send from a previous boot is dropped rather than transmitted. A
//!   frame prepared before a crash describes a state this process no
//!   longer has; the boot fence is what stops it being sent on as though
//!   it did.
//! * Effects beget effects. A persisted batch produces storage facts,
//!   which the machine turns into more effects, and a driver that carried
//!   out only the first round would stall a replica that had already
//!   decided what to do next.
//!
//! [`Outbox`] holds the first two; this module holds the third, and
//! routes what is left: peer frames to peers, evidence and releases to
//! the trusted collector, timers and entropy to the runtime that owns
//! real time and real randomness.

mod owed;

use coord_collector::frontend_frame;
use coord_consensus::FrameStep;
use coord_consensus::frames::crossing::Crossing;
use coord_consensus::{AppliedOutcome, Follower, Leader, PayloadRecordV1, SyncDecision};
use coord_core::effect::{Effect, PeerId, PersistBatch, TimerId};
use coord_core::event::{Event, StorageError, StorageEvent};
use coord_core::machine::DeterministicMachine;
use coord_core::outbox::{Outbox, PendingSend};
use coord_storage::journaled::TransitionKind;
use coord_storage::{Applier, Persistence, Refused};
use coord_types::CommandId;
use coord_types::ids::{Ballot, ExecutionPosition};

use self::owed::Owed;
use crate::metrics::{Recorder, Stage};

/// A voter's protocol machine in its current role.
///
/// Leader and follower are the same replica at different ballots, not
/// different processes: a campaign replaces one with the other in place,
/// and everything around it -- store, outbox, connections -- carries on.
#[derive(Debug)]
pub enum Machine {
    /// Leader of the current ballot.
    Leader(Box<Leader>),
    /// Follower of the current ballot.
    Follower(Box<Follower>),
    /// This voter in a domain that decides by frame (TIP-0003). One machine
    /// for every role: which one it has is the machine's to say.
    Frame(Box<coord_consensus::frames::replica::Replica>),
}

impl Machine {
    /// The command table this machine holds, in either role.
    ///
    /// A voter in frame ballots has none: its log is what it knows.
    pub fn table(&self) -> Option<&coord_consensus::CommandTable> {
        match self {
            Machine::Leader(m) => Some(m.table()),
            Machine::Follower(m) => Some(m.table()),
            Machine::Frame(_) => None,
        }
    }

    /// The commands this machine holds below EXECUTE: every one it may
    /// still execute, learned or not.
    fn unexecuted(&self) -> std::collections::BTreeSet<CommandId> {
        self.table()
            .into_iter()
            .flat_map(coord_consensus::CommandTable::records)
            .filter(|(_, record)| record.phase < coord_consensus::Phase::Executed)
            .map(|(command, _)| *command)
            .collect()
    }

    /// Feed one event and take the effects it produced.
    pub fn step(&mut self, event: Event) -> Vec<Effect> {
        match self {
            Machine::Leader(m) => m.step(event),
            Machine::Follower(m) => m.step(event),
            Machine::Frame(m) => m.step(event),
        }
    }

    /// Feed a step of storage events, in order, and take the effects
    /// they produced: what one journal group, or one apply, made known.
    /// A follower learns once the step where an event changes nothing a
    /// learning pass would commit (lever 2, step 1).
    pub fn step_storage(&mut self, events: Vec<StorageEvent>) -> Vec<Effect> {
        match self {
            Machine::Leader(m) => events
                .into_iter()
                .flat_map(|event| m.step(Event::Storage(event)))
                .collect(),
            Machine::Follower(m) => m.step_storage(events),
            Machine::Frame(m) => m.on_storage(&events),
        }
    }

    /// Take what this machine refused since the last call, rendered.
    ///
    /// A machine records a refusal and carries on; nothing in the
    /// protocol is owed to a frame it would not accept. But a refusal
    /// that nobody reads is two problems: a list that grows for as long
    /// as the process runs, and a caller whose stream is held for an
    /// answer that was decided against and never sent. The driver
    /// drains this every turn, so the list stays bounded and the reason
    /// reaches the node's log.
    ///
    /// Rendered here rather than returned as two different enums,
    /// because the two roles refuse different things and a caller of
    /// this wants to say what happened, not to match on it.
    pub fn take_rejections(&mut self) -> Vec<String> {
        self.take_rejections_counted().0
    }

    /// [`Self::take_rejections`], and how many of them were
    /// `Backpressure`: the machine's table had no room. Counted from the
    /// enums, before they are rendered, so the count does not depend on
    /// how a reason reads.
    pub fn take_rejections_counted(&mut self) -> (Vec<String>, u64) {
        let mut backpressure = 0;
        let rendered = match self {
            Machine::Leader(m) => m
                .take_rejections()
                .into_iter()
                .map(|r| {
                    backpressure +=
                        u64::from(matches!(r, coord_consensus::Rejection::Backpressure));
                    format!("{r:?}")
                })
                .collect(),
            Machine::Follower(m) => m
                .take_rejections()
                .into_iter()
                .map(|r| {
                    backpressure += u64::from(matches!(
                        r,
                        coord_consensus::FollowerRejection::Backpressure
                    ));
                    format!("{r:?}")
                })
                .collect(),
            Machine::Frame(m) => m
                .take_rejections()
                .into_iter()
                .map(|r| {
                    backpressure += u64::from(matches!(
                        r,
                        coord_consensus::frames::replica::FrameRejection::Backpressure
                    ));
                    format!("{r:?}")
                })
                .collect(),
        };
        (rendered, backpressure)
    }

    /// Propose one of the service's own commands, where this replica
    /// leads. A follower proposes nothing: leading is what the ballot
    /// says, and a replica that does not lead has no order to offer.
    pub fn propose_service(&mut self, frame: &[u8]) -> Vec<Effect> {
        match self {
            Machine::Leader(m) => m.propose_service(frame),
            Machine::Follower(_) => Vec::new(),
            Machine::Frame(m) => m.propose_service(frame),
        }
    }

    /// Whether an admitted request reaches the derivation of its command
    /// in this machine (task-d60, step 3).
    pub fn takes_admission(&self) -> bool {
        match self {
            Machine::Leader(l) => l.takes_admission(),
            Machine::Follower(f) => f.takes_admission(),
            Machine::Frame(m) => m.booted(),
        }
    }

    /// The command the last admitted request became, if this machine
    /// derived it.
    pub fn admitted(&self) -> Option<CommandId> {
        match self {
            Machine::Leader(l) => l.admitted(),
            Machine::Follower(f) => f.admitted(),
            Machine::Frame(m) => m.admitted(),
        }
    }

    /// Commands this machine proposed from submissions since it began
    /// leading (task-d170); a follower proposes none.
    pub fn entered(&self) -> u64 {
        match self {
            Machine::Leader(l) => l.entered(),
            Machine::Follower(_) => 0,
            Machine::Frame(m) => m.entered(),
        }
    }

    /// Mark the command the next admitted request becomes as answered by
    /// its collector on the leader's release alone (task-d100, step A),
    /// once the machine derives it; see `Leader::mark_next_admitted`.
    ///
    /// The mark lives in this role's machine and goes with it: a
    /// campaign replaces the machine, and the collector voids every
    /// entry the ballot change reaches for its node's record
    /// (`Collector::reconfigure`, task-d22), so no entry waits on a mark
    /// the new machine lacks.
    pub fn mark_next_admitted(&mut self) {
        match self {
            Machine::Leader(l) => l.mark_next_admitted(),
            Machine::Follower(f) => f.mark_next_admitted(),
            Machine::Frame(_) => {}
        }
    }

    /// Mark the next admitted request as relayed to this voter alone as
    /// its ballot's leader (task-d102, task-d100's step B): a leader
    /// proposes it with its payload, and a voter that isn't leading
    /// refuses it.
    pub fn mark_next_relayed(&mut self) {
        match self {
            Machine::Leader(l) => l.mark_next_relayed(),
            Machine::Follower(f) => f.mark_next_relayed(),
            Machine::Frame(m) => m.mark_next_relayed(),
        }
    }

    /// Send each follower the proposals a leader queued this turn, in one
    /// frame (task-d102, [`Leader::cut_frames`]). A follower queues
    /// nothing.
    pub fn cut_frames(&mut self) -> Vec<Effect> {
        match self {
            Machine::Leader(l) => l.cut_frames(),
            Machine::Follower(_) => Vec::new(),
            Machine::Frame(m) => m.cut(),
        }
    }

    /// Whether a leader holds proposals for [`Machine::cut_frames`].
    pub fn frames_queued(&self) -> bool {
        match self {
            Machine::Leader(l) => l.frames_queued(),
            Machine::Follower(_) => false,
            Machine::Frame(m) => m.owes_cut(),
        }
    }

    /// Announce a leader's commit frontier if it moved since it was last
    /// announced ([`Leader::announce_advanced`]). A follower has none.
    pub fn announce_advanced(&mut self) -> Vec<Effect> {
        match self {
            Machine::Leader(l) => l.announce_advanced(),
            Machine::Follower(_) => Vec::new(),
            Machine::Frame(m) => m.sends(),
        }
    }

    /// Whether a leader's commit frontier moved since it was last
    /// announced, and waits for the end of the turn
    /// ([`Leader::set_frontier_at_turn_end`]).
    pub fn frontier_owed(&self) -> bool {
        match self {
            Machine::Leader(l) => l.frontier_owed(),
            Machine::Follower(_) => false,
            Machine::Frame(_) => false,
        }
    }

    /// Whether `command` is marked as answered on the release alone.
    pub fn answers_on_release(&self, command: &CommandId) -> bool {
        match self {
            Machine::Leader(l) => l.answers_on_release(command),
            Machine::Follower(f) => f.answers_on_release(command),
            Machine::Frame(m) => m.knows(command),
        }
    }

    /// Whether this replica is holding a command it knows by identity
    /// and not by content.
    pub fn wants_payloads(&self) -> bool {
        self.missing_payloads() > 0
    }

    /// How many commands this replica knows by identity and not by
    /// content, counted to [`MAX_PAYLOAD_TRANSFER`], the most one ask is
    /// for, and no further (task-d109): the runtime asks on every turn,
    /// and needs no more than whether any are missing and how many to ask
    /// for.
    ///
    /// [`MAX_PAYLOAD_TRANSFER`]: coord_consensus::messages::MAX_PAYLOAD_TRANSFER
    pub fn missing_payloads(&self) -> usize {
        match self {
            Machine::Leader(_) => 0,
            Machine::Follower(m) => {
                m.missing_payload_count(coord_consensus::messages::MAX_PAYLOAD_TRANSFER)
            }
            Machine::Frame(_) => 0,
        }
    }

    /// How many payload requests this replica sent, its campaign's own
    /// included: zero for a leader, which asks for none.
    pub const fn payload_asks(&self) -> u64 {
        match self {
            Machine::Leader(_) => 0,
            Machine::Follower(m) => m.payload_asks(),
            Machine::Frame(_) => 0,
        }
    }

    /// How many payload transfers a peer has answered this replica
    /// with.
    ///
    /// What paces a replica catching up. The missing count cannot: it
    /// moves because new commands arrive by identity as well as because
    /// old ones were answered, so under load it is never still and a
    /// replica that asked again whenever it moved would ask on every
    /// turn. This moves only when a peer replied, which is exactly the
    /// condition for the next ask to go at once rather than on the
    /// retry floor.
    pub const fn payloads_answered(&self) -> u64 {
        match self {
            Machine::Leader(_) => 0,
            Machine::Follower(m) => m.payloads_answered(),
            Machine::Frame(_) => 0,
        }
    }

    /// What the leader's re-sends did since the last call (task-d49);
    /// nothing for a follower, which re-sends nothing.
    pub fn take_resend_counts(&mut self) -> coord_consensus::ResendCounts {
        match self {
            Machine::Leader(m) => m.take_resend_counts(),
            Machine::Follower(_) => coord_consensus::ResendCounts::default(),
            Machine::Frame(_) => coord_consensus::ResendCounts::default(),
        }
    }

    /// What the fast path did since the last call (task-d62): the
    /// acknowledgements a follower sent. The reasons a command missed the
    /// fast path are taken one by one ([`Machine::take_missed_fast`]).
    pub fn take_fast_path_counts(&mut self) -> coord_consensus::FastPathCounts {
        match self {
            Machine::Leader(_) => coord_consensus::FastPathCounts::default(),
            Machine::Follower(m) => m.take_fast_path_counts(),
            Machine::Frame(_) => coord_consensus::FastPathCounts::default(),
        }
    }

    /// What the fast path did since [`Machine::take_fast_path_counts`]
    /// was last called (task-d62).
    pub fn fast_path_counts(&self) -> coord_consensus::FastPathCounts {
        match self {
            Machine::Leader(_) => coord_consensus::FastPathCounts::default(),
            Machine::Follower(m) => m.fast_path_counts(),
            Machine::Frame(_) => coord_consensus::FastPathCounts::default(),
        }
    }

    /// Why `command`, established on the slow path, missed the fast one
    /// (task-d62), taken; None when the role holds no reason for it.
    pub fn take_missed_fast(&mut self, command: &CommandId) -> Option<coord_consensus::MissedFast> {
        match self {
            Machine::Leader(m) => m.take_missed_fast(command),
            Machine::Follower(m) => m.take_missed_fast(command),
            Machine::Frame(_) => None,
        }
    }

    /// Keep what a leader commits for [`Machine::take_learned`]
    /// (task-d62); a follower commits nothing from its own leading.
    pub fn observe_learning(&mut self) {
        if let Machine::Leader(m) = self {
            m.observe_learning();
        }
    }

    /// Count executions durable only as the node reports them
    /// (task-d90). The command table carries it across a role change.
    fn track_execution_durability(&mut self) {
        match self {
            Machine::Leader(m) => m.track_execution_durability(),
            Machine::Follower(m) => m.track_execution_durability(),
            Machine::Frame(_) => {}
        }
    }

    /// The journal holds this replica's executions through `position`
    /// (task-d90).
    fn executions_durable_through(&mut self, position: ExecutionPosition) {
        match self {
            Machine::Leader(m) => m.executions_durable_through(position),
            Machine::Follower(m) => m.executions_durable_through(position),
            Machine::Frame(_) => {}
        }
    }

    /// The marked commands a leader was sent again after executing them,
    /// whose release the voter publishes again (task-d100, step A).
    pub fn take_release_again(
        &mut self,
    ) -> Vec<(
        CommandId,
        coord_types::RetryKey,
        coord_types::identity::Digest32,
    )> {
        match self {
            Machine::Leader(m) => m.take_release_again(),
            Machine::Follower(_) => Vec::new(),
            Machine::Frame(m) => m.take_release_again(),
        }
    }

    /// What a leader committed since the last call (task-d62).
    pub fn take_learned(&mut self) -> Vec<CommandId> {
        match self {
            Machine::Leader(m) => m.take_learned(),
            Machine::Follower(_) => Vec::new(),
            Machine::Frame(_) => Vec::new(),
        }
    }

    /// The pre-acceptances this replica holds that the leader has not
    /// ordered, and those it has ordered a later command past, which are
    /// set aside (task-d62, task-d67). None for a leader, which orders
    /// what it pre-accepts.
    pub fn unordered(&self) -> (usize, std::collections::BTreeSet<CommandId>) {
        match self {
            Machine::Leader(_) => (0, std::collections::BTreeSet::new()),
            Machine::Follower(m) => m.table().unordered(),
            Machine::Frame(_) => (0, std::collections::BTreeSet::new()),
        }
    }

    /// The durable command records this replica holds, in either role
    /// (task-d110).
    pub fn ledger(&self) -> Option<&coord_consensus::DurableLedger> {
        match self {
            Machine::Leader(m) => Some(m.ledger()),
            Machine::Follower(m) => Some(m.ledger()),
            Machine::Frame(_) => None,
        }
    }

    /// The table's size and its oldest unexecuted record's wait, and the
    /// pulled commands a follower's catch-up window holds (task-d25).
    pub fn table_waits(&self) -> Option<(coord_consensus::TableWaits, usize)> {
        match self {
            Machine::Leader(m) => Some((m.table_waits(), 0)),
            Machine::Follower(m) => Some(m.table_waits()),
            Machine::Frame(_) => None,
        }
    }

    /// What this replica keeps of its history beside the ledger, map by
    /// map, in either role (#221 review).
    pub fn history_maps(&self) -> coord_consensus::HistoryMaps {
        match self {
            Machine::Leader(m) => m.history_maps(),
            Machine::Follower(m) => m.history_maps(),
            Machine::Frame(_) => coord_consensus::HistoryMaps::default(),
        }
    }

    /// For a leader, the commands its own path logs hold pending: none, as
    /// it synchronizes each proposal as it makes it (task-d68); nothing
    /// for a follower.
    pub fn leader_log_pending(&self) -> usize {
        match self {
            Machine::Leader(m) => m.table().pending_in_logs(),
            Machine::Follower(_) => 0,
            Machine::Frame(_) => 0,
        }
    }

    /// Send the voters, again, the proposals they have not voted on
    /// (task-d07), and the commit frontier (task-d09). Only a leader has
    /// proposals to send or a frontier to announce.
    pub fn resend_unvoted(&mut self, per_voter: usize) -> Vec<Effect> {
        match self {
            Machine::Leader(m) => {
                let mut effects = m.resend_unvoted(per_voter);
                effects.extend(m.announce_committed());
                effects
            }
            Machine::Follower(_) => Vec::new(),
            Machine::Frame(m) => {
                m.tick();
                Vec::new()
            }
        }
    }

    /// There is a new link to another voter, or its link refused a message. A
    /// frame ballot's leader goes by it ([`coord_consensus::frames::machine`]).
    fn link(&mut self, to: coord_types::ids::ReplicaId, new: bool) {
        match self {
            Machine::Leader(_) | Machine::Follower(_) => {}
            Machine::Frame(m) if new => m.linked(to),
            Machine::Frame(m) => m.unsent(to),
        }
    }

    /// Ask `from` for the payloads this replica lacks. Only a follower
    /// lacks one: a leader holds every payload it proposed.
    pub fn request_payloads(&mut self, from: coord_types::ids::ReplicaId) -> Vec<Effect> {
        match self {
            Machine::Leader(_) => Vec::new(),
            Machine::Follower(m) => m.request_payloads(from),
            Machine::Frame(_) => Vec::new(),
        }
    }

    /// Ask the voters that promised this replica's campaign for the report
    /// pages that have not arrived (task-d28). Only a follower campaigns.
    pub fn request_report_pages(&mut self) -> Vec<Effect> {
        match self {
            Machine::Leader(_) => Vec::new(),
            Machine::Follower(m) => m.request_report_pages(),
            Machine::Frame(_) => Vec::new(),
        }
    }

    /// The ballot of this replica's campaign while it waits for the
    /// reports it hasn't read before giving up as `Behind`, and the
    /// dependency it would give up on (task-d120).
    pub fn report_wait(&self) -> Option<(Ballot, coord_types::CommandId)> {
        match self {
            Machine::Leader(_) => None,
            Machine::Follower(m) => m.report_wait(),
            Machine::Frame(_) => None,
        }
    }

    /// The bound on that wait passed (task-d120).
    pub fn end_report_wait(&mut self) -> Vec<Effect> {
        match self {
            Machine::Leader(_) => Vec::new(),
            Machine::Follower(m) => m.end_report_wait(),
            Machine::Frame(_) => Vec::new(),
        }
    }

    /// What this replica executed through.
    pub fn executed_through(&self) -> coord_types::ids::ExecutionPosition {
        match self {
            Machine::Leader(m) => m.executed_through(),
            Machine::Follower(m) => m.executed_through(),
            Machine::Frame(m) => m.executed_through(),
        }
    }

    /// The command this replica holds two decisions of (task-d14): other
    /// admission facts than it committed or executed it under. Only a
    /// follower finds one, at installation or in its own selection.
    pub const fn halted(&self) -> Option<CommandId> {
        match self {
            Machine::Leader(_) => None,
            Machine::Follower(m) => m.halted(),
            Machine::Frame(_) => None,
        }
    }

    /// The selected entries no order keeps, when this replica's selection
    /// held a dependency cycle (task-d21): an invariant violation it
    /// halted on. A candidate finds it before binding; a leader handed
    /// one anyway leads nothing.
    pub fn recovery_cycle(&self) -> Option<&[CommandId]> {
        match self {
            Machine::Leader(m) => m.recovery_cycle(),
            Machine::Follower(m) => m.recovery_cycle(),
            Machine::Frame(_) => None,
        }
    }

    /// A pulled command whose execution here disagreed with its donor's
    /// (task-d08). Only a follower catches up.
    pub fn catch_up_divergence(&self) -> Option<&coord_consensus::CatchUpDivergence> {
        match self {
            Machine::Leader(_) => None,
            Machine::Follower(m) => m.catch_up_divergence(),
            Machine::Frame(_) => None,
        }
    }

    /// Whether this replica holds work it has not executed (task-d08).
    pub fn holds_unexecuted(&self) -> bool {
        match self {
            Machine::Leader(_) => false,
            Machine::Follower(m) => m.holds_unexecuted(),
            Machine::Frame(m) => m.decided_unexecuted() > 0,
        }
    }

    /// How much unexecuted work this replica holds (task-d94): none for
    /// a leader.
    pub fn unexecuted_held(&self) -> usize {
        match self {
            Machine::Leader(_) => 0,
            Machine::Follower(m) => m.unexecuted_held(),
            Machine::Frame(m) => m.unexecuted(),
        }
    }

    /// How much decided work this replica holds and has not executed
    /// (#236 review): what a donor could give it. None for a leader.
    pub fn decided_unexecuted_held(&self) -> usize {
        match self {
            Machine::Leader(_) => 0,
            Machine::Follower(m) => m.decided_unexecuted_held(),
            Machine::Frame(m) => m.decided_unexecuted(),
        }
    }

    /// Whether a catch-up page is in hand (task-d08).
    pub fn catching_up(&self) -> bool {
        match self {
            Machine::Leader(_) => false,
            Machine::Follower(m) => m.catching_up(),
            Machine::Frame(_) => false,
        }
    }

    /// Whether an ask for catch-up made now would be published (#312
    /// finding 3). A leader asks for nothing.
    pub fn can_ask_catch_up(&self) -> bool {
        match self {
            Machine::Leader(_) => false,
            Machine::Follower(m) => m.can_ask_catch_up(),
            Machine::Frame(_) => false,
        }
    }

    /// Whether this replica's catch-up chain is owed more (#226 review).
    /// A leader asks for nothing.
    pub fn catch_up_chain_open(&self) -> bool {
        match self {
            Machine::Leader(_) => false,
            Machine::Follower(m) => m.catch_up_chain_open(),
            Machine::Frame(_) => false,
        }
    }

    /// What this replica did with relayed payloads (#224 review). A
    /// leader takes none.
    pub const fn relay_taken(&self) -> coord_consensus::RelayTaken {
        match self {
            Machine::Leader(_) | Machine::Frame(_) => coord_consensus::RelayTaken {
                frames: 0,
                taken: 0,
                known: 0,
                not_taken: 0,
                kept: 0,
                kept_taken: 0,
                frame_batches: 0,
                frame_adoptions: 0,
            },
            Machine::Follower(m) => m.relay_taken(),
        }
    }

    /// Catch-up pages taken and pulled commands executed (task-d08).
    pub const fn catch_up_counts(&self) -> (u64, u64) {
        match self {
            Machine::Leader(_) => (0, 0),
            Machine::Follower(m) => m.catch_up_counts(),
            Machine::Frame(_) => (0, 0),
        }
    }

    /// How this replica's catch-up asks and pages went, by path
    /// (task-d106 step 0). A leader asks for none.
    pub fn catch_up_paths(&self) -> coord_consensus::CatchUpPaths {
        match self {
            Machine::Leader(_) => coord_consensus::CatchUpPaths::default(),
            Machine::Follower(m) => m.catch_up_paths(),
            Machine::Frame(_) => coord_consensus::CatchUpPaths::default(),
        }
    }

    /// Ask `donor` for the commands it executed after this replica's
    /// frontier (task-d08). A leader has nobody to ask.
    pub fn request_catch_up(&mut self, donor: coord_types::ids::ReplicaId) -> Vec<Effect> {
        match self {
            Machine::Leader(_) => Vec::new(),
            Machine::Follower(m) => m.request_catch_up(donor),
            Machine::Frame(_) => Vec::new(),
        }
    }

    /// The configuration this replica votes in.
    pub const fn identity(&self) -> &coord_consensus::ConfigurationIdentity {
        match self {
            Machine::Leader(m) => m.ballots().identity(),
            Machine::Follower(m) => m.ballots().identity(),
            Machine::Frame(m) => m.identity(),
        }
    }

    /// The ballot of the selection this replica is synchronized to and the
    /// stores its Sync counted (task-d121, C1): a leader's own selection,
    /// or a follower's once its Sync row is journal-durable, activated or
    /// not -- a Sync whose row lands after a higher promise's is kept as
    /// the synchronized selection without being activated, and what it
    /// counted is as true. `None` while there is no such selection. Never
    /// read from the projection, which a pipelined materializer leaves
    /// behind the journal.
    pub fn synced_counted(
        &self,
    ) -> Option<(
        Ballot,
        &std::collections::BTreeMap<
            coord_types::ids::ReplicaId,
            coord_consensus::recovery::CountedStore,
        >,
    )> {
        let selection = match self {
            Machine::Leader(m) => m.selection().filter(|d| d.ballot == m.quorum().ballot()),
            Machine::Follower(m) => m.synced_selection(),
            // Learned as it is installed (`Node::hear_frame`).
            Machine::Frame(_) => None,
        }?;
        Some((selection.ballot, &selection.counted))
    }

    /// The stores each Sync whose row became durable since the last call
    /// counted, a superseded one's included (task-d121, C1); none for a
    /// leader, whose own selection [`Machine::synced_counted`] names.
    pub fn take_durable_counted(
        &mut self,
    ) -> Vec<(
        Ballot,
        std::collections::BTreeMap<
            coord_types::ids::ReplicaId,
            coord_consensus::recovery::CountedStore,
        >,
    )> {
        match self {
            Machine::Leader(_) => Vec::new(),
            Machine::Follower(m) => m.take_durable_counted(),
            Machine::Frame(_) => Vec::new(),
        }
    }

    /// The ballot configuration this replica works under: the one it
    /// leads, or the one it follows or campaigns in.
    pub fn configuration(&self) -> &coord_consensus::BallotConfiguration {
        match self {
            Machine::Leader(m) => m.quorum(),
            Machine::Follower(m) => m.quorum(),
            Machine::Frame(m) => m.quorum(),
        }
    }

    /// Whether this replica is synchronized at `ballot`: it leads it, or
    /// it follows it and installed its Sync (task-d08).
    pub fn synchronized_at(&self, ballot: &Ballot) -> bool {
        match self {
            Machine::Leader(m) => m.config_quorum().ballot() == *ballot,
            Machine::Follower(m) => {
                m.quorum().ballot() == *ballot && m.ballots().synced() == *ballot
            }
            Machine::Frame(m) => m.promised() == *ballot && m.quorum().ballot() == *ballot,
        }
    }

    /// Whether this replica serves a voter's ask, made at `ballot`, for
    /// the history it executed: at any ballot of its own epoch, whichever
    /// it is synchronized at (task-d81).
    ///
    /// What a replica executed is a prefix of the one executed order:
    /// each command in it is decided, a decision is the same at every
    /// voter, and the dependency chain is total (task-d06), so the command
    /// at each position is too. A page from that prefix is valid at the
    /// requester's ballot whatever ballot its donor is at; that the donor
    /// executed everything decided at the requester's ballot is what a
    /// whole history needs, not a prefix of one. The requester installs
    /// each pulled command under the Sync-entry rules (task-d14), so a
    /// second decision still stops it.
    ///
    /// A donor used to serve only while synchronized at the asker's
    /// ballot or a later one (task-d33). A voter that alone executed the
    /// newest positions but missed the ballot the others installed then
    /// served none of them, while its campaign's frontier held them back
    /// from campaigning until they had executed that far (12/5/148,
    /// 2/3/281).
    pub fn serves_catch_up_at(&self, ballot: &Ballot) -> bool {
        let own = match self {
            Machine::Leader(m) => m.config_quorum().ballot(),
            Machine::Follower(m) => m.quorum().ballot(),
            Machine::Frame(m) => m.quorum().ballot(),
        };
        own.epoch == ballot.epoch
    }

    /// The highest ballot this replica refused to a candidate as behind
    /// (task-d10), which its own next campaign has to go above.
    pub fn outranked(&self) -> Option<Ballot> {
        match self {
            Machine::Leader(m) => m.ballots().outranked(),
            Machine::Follower(m) => m.ballots().outranked(),
            Machine::Frame(_) => None,
        }
    }

    /// The highest ballot this replica has promised, counting a promise
    /// whose row is not durable yet (task-d01).
    ///
    /// Counting the one in flight is the point. The store stamps what it
    /// records with the ballot the voter holds, and a promise row stamped
    /// with the ballot before it is a promise recorded under a ballot the
    /// replica had already left -- which a fence at the new ballot then
    /// refuses as obsolete.
    pub fn promised(&self) -> Ballot {
        let ballots = match self {
            Machine::Leader(m) => m.ballots(),
            Machine::Follower(m) => m.ballots(),
            Machine::Frame(m) => return m.promised(),
        };
        ballots.promising()
    }

    /// The ballot this replica votes and counts in: the one whose Sync it
    /// adopted, which a promise to a higher ballot does not change until
    /// that ballot's Sync arrives.
    pub fn active(&self) -> Ballot {
        match self {
            Machine::Leader(m) => m.config_quorum().ballot(),
            Machine::Follower(m) => m.quorum().ballot(),
            Machine::Frame(m) => m.quorum().ballot(),
        }
    }

    /// Whether this replica currently leads.
    pub fn leads(&self) -> bool {
        match self {
            Machine::Leader(_) => true,
            Machine::Follower(_) => false,
            Machine::Frame(m) => m.leads(),
        }
    }

    /// Whether this replica has a campaign of its own under way: still
    /// collecting promises or reports, or bound and not yet active.
    pub fn campaigning(&self) -> bool {
        match self {
            Machine::Leader(_) => false,
            Machine::Follower(m) => m.campaign_state().is_some(),
            Machine::Frame(m) => m.campaigning(),
        }
    }

    /// The next command whose turn it is to be applied, if any.
    pub fn next_executable(&self) -> Option<CommandId> {
        match self {
            Machine::Leader(m) => m.next_executable(),
            Machine::Follower(m) => m.next_executable(),
            Machine::Frame(m) => m.next_executable(),
        }
    }

    /// Whether this replica holds the payload of `command`.
    pub fn holds_payload(&self, command: &CommandId) -> bool {
        match self {
            Machine::Leader(m) => m.payload(command).is_some(),
            Machine::Follower(m) => m.payload(command).is_some(),
            Machine::Frame(m) => m.payload(command).is_some(),
        }
    }

    /// Whether `command` executes as a decided nothing (task-d121).
    pub fn executes_as_nothing(&self, command: &CommandId) -> bool {
        match self {
            Machine::Leader(m) => m.executes_as_nothing(command),
            Machine::Follower(m) => m.executes_as_nothing(command),
            Machine::Frame(m) => m.is_nothing(command),
        }
    }

    /// The payload of a command this replica has learned.
    pub fn payload(&self, command: &CommandId) -> Option<PayloadRecordV1> {
        match self {
            Machine::Leader(m) => m.payload(command).cloned(),
            Machine::Follower(m) => m.payload(command).cloned(),
            Machine::Frame(m) => m.payload(command).cloned(),
        }
    }

    /// Whether this replica knows `command`, so that a submission of it is no
    /// new work: [`crate::voter::known_to`], or in its log.
    pub fn knows(&self, command: &CommandId) -> bool {
        match self {
            Machine::Frame(m) => m.knows(command),
            _ => self
                .table()
                .is_some_and(|table| crate::voter::known_to(table, command)),
        }
    }

    /// Whether everything that a read taken at `index` waits for has executed at
    /// this leader.
    pub fn executed_below(&self, index: u64) -> bool {
        match self {
            Machine::Leader(m) => m.executed_below(index),
            Machine::Follower(_) => false,
            Machine::Frame(m) => m.executed_count(index),
        }
    }

    /// Whether this voter confirms a leader's read at `ballot`.
    pub fn confirms_read(&self, ballot: &Ballot) -> bool {
        match self {
            Machine::Leader(_) => false,
            Machine::Follower(f) => {
                f.ballots().promised() == *ballot
                    && f.ballots().in_flight().is_none()
                    && f.quorum().ballot() == *ballot
            }
            Machine::Frame(m) => m.confirms(ballot),
        }
    }

    /// Whether the machine wants [`Machine::resend_unvoted`] now and then: a
    /// leader does, and in frame ballots every voter.
    pub fn resends(&self) -> bool {
        self.leads() || matches!(self, Machine::Frame(_))
    }

    /// Report what applying `command` produced.
    fn applied(
        &mut self,
        command: CommandId,
        outcome: &AppliedOutcome,
    ) -> Result<Vec<Effect>, DriveError> {
        let reported = match self {
            Machine::Leader(m) => m.applied(command, outcome),
            Machine::Follower(m) => m.applied(command, outcome),
            Machine::Frame(m) => {
                let applied = m.applied(command, outcome);
                return applied.map_err(|e| DriveError::Submit(format!("{e:?}")));
            }
        };
        reported.map_err(|e| DriveError::Submit(format!("{e:?}")))
    }
}

/// What a round of effects asks the runtime to do.
///
/// Everything here is already permitted: a peer frame in `peer` has had
/// its barriers made durable and its boot checked, and a frame that did
/// not pass either is simply not in it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outbound {
    /// Frames to transmit, each to one peer.
    pub peer: Vec<(PeerId, Vec<u8>)>,
    /// Frames for the trusted collector: evidence and released results.
    pub frontend: Vec<Vec<u8>>,
    /// Timers to arm, as (timer, ticks from now).
    pub arm: Vec<(TimerId, u64)>,
    /// Timers to cancel: every generation at or below each one.
    pub cancel: Vec<TimerId>,
    /// Read views the machine asked for and the driver could not build
    /// here, as (correlation, base) -- the runtime answers them with
    /// [`Event::ViewReady`].
    pub views: Vec<coord_core::effect::ReadViewRequest>,
    /// Entropy requests, answered with [`Event::Entropy`].
    pub entropy: Vec<u64>,
    /// Answers to reads the leader read barrier held, each an encoded
    /// `ReadAnswerV1` frame for the collector that sent the read
    /// (task-d50), and to freshness asks, each a `FreshnessAnswerV1`
    /// frame for the frontend that asked (#320).
    pub reads: Vec<(crate::voter::Origin, Vec<u8>)>,
}

impl Outbound {
    /// Fold another round's requests into this one, keeping order.
    pub fn absorb(&mut self, other: Outbound) {
        self.peer.extend(other.peer);
        self.frontend.extend(other.frontend);
        self.arm.extend(other.arm);
        self.cancel.extend(other.cancel);
        self.views.extend(other.views);
        self.entropy.extend(other.entropy);
        self.reads.extend(other.reads);
    }

    /// Whether the round asked for nothing.
    pub fn is_empty(&self) -> bool {
        self.peer.is_empty()
            && self.frontend.is_empty()
            && self.arm.is_empty()
            && self.cancel.is_empty()
            && self.views.is_empty()
            && self.entropy.is_empty()
            && self.reads.is_empty()
    }
}

/// Why a round could not be carried out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DriveError {
    /// A batch the machine asked to persist was refused before it reached
    /// the engine (an ordering guard, a bound).
    Submit(String),
    /// The engine failed. The caller quarantines: a replica that cannot
    /// make its own transitions durable must stop, not carry on from
    /// memory.
    Engine(String),
    /// This voter's store is fenced at a promise above the ballot a
    /// transition was stamped with, and the voter cannot serve on: a
    /// leader's own work, or a committed command's apply, refused by the
    /// fence (task-d01). The fence is held in memory only, so a restart
    /// resumes at the promised ballot, as a follower that campaigns.
    Fenced(String),
    /// A frame the collector is owed could not be encoded. The round is
    /// refused rather than the frame dropped: evidence that is silently
    /// lost looks exactly like a voter that did not answer.
    Encode(String),
}

impl core::fmt::Display for DriveError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            DriveError::Submit(e) => write!(f, "batch refused: {e}"),
            DriveError::Engine(e) => write!(f, "engine failed: {e}"),
            DriveError::Fenced(e) => write!(f, "fenced at a newer promise: {e}"),
            DriveError::Encode(e) => write!(f, "frame not encodable: {e}"),
        }
    }
}

impl core::error::Error for DriveError {}

/// Catch-up asks a donor answered with nothing, by why (task-d106
/// step 0). Each is silent at the requester, which only stops getting
/// pages, so a donor says it here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Unserved {
    /// From this node itself, or from a peer that is not a voter.
    pub sender: u64,
    /// At a ballot this node does not serve at (`serves_catch_up_at`).
    pub ballot: u64,
    /// While this node is halted or diverged.
    pub stopped: u64,
    /// After this node's own frontier: nothing executed past it. Since
    /// #312 finding 3 these are answered, with no command and this node's
    /// frontier, rather than left silent; still counted here, as asks
    /// served no page.
    pub nothing_after: u64,
    /// With no executed order readable from this node's rows. No longer
    /// counted since task-d113's step 2, which reads a range of the rows
    /// by position: kept, at zero, for the metrics line's readers.
    pub no_order: u64,
    /// With no executed row at the position after the one asked.
    pub order_above: u64,
    /// With no snapshot of this node's store.
    pub no_snapshot: u64,
    /// With the executed rows unreadable, or the first command's payload.
    pub first_row: u64,
}

/// One voter: its machine, its store and the sends it is holding.
///
/// `P` is where this replica's batches become durable. A voter on the
/// journal-first profile and one on the reference profile differ in that
/// and in nothing else the driver can see, which is why it is a
/// parameter rather than two drivers.
pub struct Node<P: Persistence> {
    /// Always `Some` outside [`Node::change_role`], which takes it for the
    /// length of a role conversion: the machines convert by value.
    machine: Option<Machine>,
    applier: Applier<P>,
    outbox: Outbox,
    frontend: PeerId,
    /// Rounds of effects carried out since boot (diagnostic).
    pub rounds: u64,
    /// Commands applied since boot (diagnostic).
    pub executed: u64,
    /// Protocol transitions the store refused at submit because it is
    /// fenced at a newer promise (diagnostic, task-d01).
    pub fenced: u64,
    withheld: u64,
    withheld_evidence: u64,
    /// Where the journal and materialization stages are recorded
    /// (task-61), when the process keeps a recorder.
    recorder: Option<std::sync::Arc<Recorder>>,
    /// The command execution is waiting for a payload for, if any.
    awaiting: Option<CommandId>,
    /// The selection this replica won its ballot with, while it leads
    /// that ballot (task-d01). A voter that was away when it was
    /// published is sent it again when it promises the ballot.
    won: Option<SyncDecision>,
    /// Catch-up pages this node served (diagnostic, task-d08).
    pub pages_served: u64,
    /// The catch-up counts of the follower roles this node has left:
    /// pages taken, pulled commands executed, and paths.
    catch_up_before: (u64, u64, coord_consensus::CatchUpPaths),
    /// The domain loop's time reading and encoding those pages, in all
    /// and the longest (diagnostic, task-d25): a page of 125 commands is
    /// read in one step of the donor's loop, which does nothing else
    /// meanwhile.
    pub serve_time: (std::time::Duration, std::time::Duration),
    /// Catch-up asks this node answered with nothing, by why
    /// (diagnostic, task-d106 step 0).
    pub unserved: Unserved,
    /// Storage facts reached the outbox outside a round, so it may hold
    /// sends they released that no round has handed out yet.
    unreleased: bool,
    /// The forgetting floor this voter agrees with its peers, when it
    /// takes part (task-d27).
    floor: Option<crate::floor::Floor>,
    /// Whether this node lowers in groups (task-d47): a round leaves what
    /// it persisted queued for [`Node::flush`], and execution applies the
    /// commands whose turn has come as groups.
    grouped: bool,
    /// Whether a [`Node::flush`] is running: its rounds lower what they
    /// persist rather than leave it queued.
    flushing: bool,
    /// What the commands of a staged execution group led to besides
    /// batches, carried out once [`Node::finish`] has materialized the
    /// group (task-d47).
    staged: Vec<Effect>,
    /// What groups handed to a pipelined store led to, until it may go out.
    owed: Owed<Effect>,
    /// What this replica's re-sends did, over every ballot it led since
    /// boot (task-d49).
    resends: coord_consensus::ResendCounts,
    /// Times this node's machine found its table full (`Backpressure`),
    /// over every role it held since boot: counted as the driver drains
    /// them, exactly, where the log says them only at each doubling. Not
    /// door refusals alone: see [`crate::metrics::Cost::table_full`].
    table_full: u64,
    /// Campaigns this node's followers refused as `Behind` because their
    /// selection only re-proposed a dependency of a COMMIT entry
    /// (task-d125), over the followers it was before its current role:
    /// a follower's own count starts again at zero when it leads.
    reproposed_commit_dependency_refusals: u64,
    /// Whether a leader of this node sends its proposal before its batch
    /// is durable, where it may (task-d98). The node's, not the role's:
    /// every leader this node becomes is given it.
    early_proposal: bool,
    /// The followers each leader of this node may send early to: those
    /// known to hold `EarlyProposal`'s activation (task-d99). `None` reads
    /// every follower as holding it.
    early_holders: Option<std::collections::BTreeSet<coord_types::ids::ReplicaId>>,
    /// Whether this node is the build made for task-d98's local reading
    /// alone, which sends early without an activation.
    early_without_activation: bool,
    /// This voter's part in activating features (task-d99).
    features: Option<crate::feature::Features>,
    /// The store each peer voter spoke from (task-d121, C1).
    peer_stores: Option<crate::peer_store::PeerStores>,
    /// What [`Machine::take_durable_counted`] gave up at a role change,
    /// for the voter to learn (task-d121, C1): the follower that held it
    /// is gone by the time the voter looks.
    durable_counted: Vec<(
        Ballot,
        std::collections::BTreeMap<
            coord_types::ids::ReplicaId,
            coord_consensus::recovery::CountedStore,
        >,
    )>,
    /// Whether this node reads `Feature::AnswerOnRelease` active
    /// (task-d100, step A): the collector beside it marks its
    /// submissions as answered on the leader's release alone.
    answer_on_release: bool,
    /// Whether `Feature::BatchedRound` is active (task-d102): the
    /// collector beside it may relay its submissions to the leader alone.
    batched_round: bool,
    /// What the fresh proposals and the frontier of the leaders this node
    /// left cost, by kind (task-d102).
    sent_bytes: coord_consensus::SentBytes,
    /// Commands this replica established, by the path that decided them
    /// (task-d50).
    pub established: Established,
    /// What the fast path did since boot (task-d62): why each command
    /// established on the slow path missed it, counted as its
    /// establishment is, and the acknowledgements of every role this
    /// replica left.
    fast_path: coord_consensus::FastPathCounts,
    /// What the follower roles this node has left did with relayed
    /// payloads (#224 review).
    relay_before: coord_consensus::RelayTaken,
    /// From learned to released, per command this replica led (task-d62).
    release: crate::learned::ReleaseTiming,
    /// Whether a leader's result goes out as its command executes rather
    /// than at its execution group's `JournalDurable` (task-d90). Off
    /// until the domain activates it as a replicated feature (task-d99):
    /// the rule rests on every voter's build casting its votes on durable
    /// payload rows and forgetting only what its journal holds, and an
    /// older build in the domain does neither.
    release_at_execution: bool,
    /// What this voter's followers do about frame ballots (TIP-0003, Section 7).
    frames: FrameRules,
    /// A step to a frame ballot that waits for what this voter executed to be
    /// readable from its store.
    frame_step: Option<FrameStep>,
    /// The frame machine that will take the follower's place.
    crossing: Option<Box<Crossing>>,
    /// Whether the domain has `DecidedNothing` active (task-d121): with
    /// `release_at_execution`, it turns on the selection rule that decides
    /// as nothing a command whose payload no report holds.
    decided_nothing: bool,
    /// The commands this node held unexecuted when the rule was switched
    /// on. They keep the group's release: one may have been learned over
    /// a vote an older build cast before its voter upgraded.
    release_held: std::collections::BTreeSet<CommandId>,
    /// When each pre-acceptance the leader ordered a later command past
    /// was first seen (task-d62).
    unordered_since: std::collections::BTreeMap<CommandId, std::time::Instant>,
}

/// The leader of a Sync of either kind, and the store that it counted for itself.
pub(crate) fn own_store(
    sync: &coord_consensus::ProtocolMessage,
) -> Option<(
    coord_types::ids::ReplicaId,
    coord_consensus::recovery::CountedStore,
)> {
    use coord_consensus::ProtocolMessage;
    use coord_consensus::frames::wire::FrameMessage;
    let (ballot, counted) = match sync {
        ProtocolMessage::Sync(decision) => (&decision.ballot, &decision.counted),
        ProtocolMessage::FrameLog(FrameMessage::Sync {
            ballot, counted, ..
        }) => (ballot, counted),
        _ => return None,
    };
    Some((ballot.leader, *counted.get(&ballot.leader)?))
}

/// What a voter that isn't in a frame ballot does about them (TIP-0003,
/// Section 7).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameRules {
    /// It takes part in them: its reports say how far it executed, and it takes
    /// their Syncs. So its store has `Feature::FrameLogPrepared` or the feature.
    pub takes_part: bool,
    /// Its campaigns lead by frame: its store has `Feature::FrameLog` active.
    pub leads: bool,
}

/// The pre-acceptances a replica holds that the leader has not ordered
/// (task-d62), as last observed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Unordered {
    /// Pre-acceptances the leader has not ordered.
    pub pending: u64,
    /// Of them, those it has ordered a later command past.
    pub reordered: u64,
    /// How long the oldest of those has been seen, at the observation's
    /// resolution.
    pub oldest: std::time::Duration,
    /// For a leader, the commands its own path log holds pending
    /// (task-d68).
    pub leader_log: u64,
}

/// Commands a replica established since boot, by the learning path that
/// decided them (task-d50).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Established {
    /// Decided by a fast quorum's matching dependency paths.
    pub fast: u64,
    /// Decided by a majority of adoptions.
    pub slow: u64,
}

/// Most commands one execution group applies before it is lowered
/// (task-d47). An eighth of the journal group's 256 records, so the
/// protocol's batches queued with them still fit beside them in one append.
const GROUP_COMMANDS: usize = 32;

/// Queued batches past which execution lowers what is queued before it
/// applies more (task-d47): half of `JournalLimits`' default 256 per
/// domain.
const GROUP_QUEUE_ROOM: usize = 128;

/// Durable records a pipelined store may owe its projection before
/// execution waits for the materializer (task-d52). Past it the learner is
/// held, not dropped: the domain thread waits for the commit out, and the
/// next group is planned over what it committed.
///
/// It bounds memory, and is not meant to bind while the projection keeps
/// up, because the domain thread serves nobody while it waits. So it is
/// many commits (`projection_commit_records` is 128): a durable commit on a
/// slow disk can take a tenth of a second, and a voter journals about three
/// records a command meanwhile.
const PIPELINE_RECORDS: usize = 4096;

/// The bytes of those records, for commands with large values.
const PIPELINE_BYTES: usize = 32 << 20;

impl<P: Persistence> Node<P> {
    /// A node over `machine` and `applier`, publishing to `frontend`.
    pub fn new(machine: Machine, mut applier: Applier<P>, frontend: PeerId) -> Self {
        // The machine shares the applier's store: what the applier's
        // lowerings make durable for the machine's batches is handed back.
        applier.share_foreign();
        let boot = applier.store().boot();
        let mut node = Node {
            machine: Some(machine),
            applier,
            outbox: Outbox::new(boot),
            frontend,
            rounds: 0,
            executed: 0,
            fenced: 0,
            withheld: 0,
            withheld_evidence: 0,
            recorder: None,
            awaiting: None,
            won: None,
            pages_served: 0,
            catch_up_before: (0, 0, coord_consensus::CatchUpPaths::default()),
            serve_time: (std::time::Duration::ZERO, std::time::Duration::ZERO),
            unserved: Unserved::default(),
            unreleased: false,
            floor: None,
            grouped: false,
            flushing: false,
            staged: Vec::new(),
            owed: Owed::new(),
            resends: coord_consensus::ResendCounts::default(),
            table_full: 0,
            reproposed_commit_dependency_refusals: 0,
            early_proposal: false,
            early_holders: None,
            early_without_activation: false,
            features: None,
            peer_stores: None,
            durable_counted: Vec::new(),
            answer_on_release: false,
            batched_round: false,
            sent_bytes: coord_consensus::SentBytes::default(),
            established: Established::default(),
            fast_path: coord_consensus::FastPathCounts::default(),
            relay_before: coord_consensus::RelayTaken::default(),
            release: crate::learned::ReleaseTiming::default(),
            release_at_execution: false,
            frames: FrameRules::default(),
            frame_step: None,
            crossing: None,
            decided_nothing: false,
            release_held: std::collections::BTreeSet::new(),
            unordered_since: std::collections::BTreeMap::new(),
        };
        node.machine_mut().observe_learning();
        // A group's outcomes are taken before it is journaled, so what
        // the machine may forget waits for the journal (task-d90).
        node.machine_mut().track_execution_durability();
        if node.by_frame() {
            // A frame machine's turn is this node's.
            node.lower_in_groups();
        }
        node
    }

    /// The ballot whose Sync this voter has. That is the one it is in, or the frame ballot
    /// that it promised, whose Sync it can't install yet: it still executes to where that
    /// log starts, or fetches what the log has (TIP-0003). By command a voter is in a
    /// ballot once it has the Sync, and executes later. Either way the ballot has a leader,
    /// and this voter needs no other.
    pub fn synchronized(&self) -> Ballot {
        let promised = self.machine().promised();
        let holds = match self.machine() {
            Machine::Leader(_) => false,
            Machine::Follower(follower) => {
                let steps = follower.held_frame_sync().into_iter();
                let mut steps = steps.chain(self.frame_step.as_ref());
                let crossing = self.crossing.as_ref().and_then(|c| c.held_sync());
                steps.any(|s| s.ballot() == promised && s.sync_counted().is_some())
                    || crossing.is_some_and(|(ballot, _)| ballot == promised)
            }
            Machine::Frame(m) => m.held_sync().is_some_and(|(b, _)| b == promised),
        };
        if holds {
            promised
        } else {
            self.machine().active()
        }
    }

    /// Whether the domain decides by frame (TIP-0003).
    pub fn by_frame(&self) -> bool {
        matches!(self.machine.as_ref(), Some(Machine::Frame(_)))
    }

    /// Whether what it writes rests on every batch before, whoever's that is: in a
    /// frame ballot, and by command until the rows of one that it left are gone.
    fn rests_on_every_batch(&self) -> bool {
        match self.machine.as_ref() {
            Some(Machine::Frame(_)) => true,
            Some(Machine::Follower(follower)) => follower.is_leaving_a_log(),
            _ => false,
        }
    }

    /// Sets what this voter does about frame ballots while it is in none.
    pub fn set_frame_rules(&mut self, rules: FrameRules) {
        self.frames = rules;
        if let Machine::Follower(f) = self.machine_mut() {
            f.set_takes_part_by_frame(rules.takes_part);
            f.set_leads_by_frame(rules.leads);
        }
    }

    /// What this voter does about frame ballots while it is in none.
    pub const fn frame_rules(&self) -> FrameRules {
        self.frames
    }

    /// Whether this voter leads by command and is to lead by frame: its store has the
    /// feature active since it won. It campaigns once more ([`crate::Voter::follow_machine`]).
    pub fn is_to_lead_by_frame(&self) -> bool {
        self.frames.leads && matches!(self.machine.as_ref(), Some(Machine::Leader(_)))
    }

    /// Whether this voter is on its way to a frame ballot.
    pub const fn is_crossing(&self) -> bool {
        self.crossing.is_some()
    }

    /// Whether a message is for the machine on its way there, and not for the voter.
    pub fn crossing_takes(&self, message: &coord_consensus::ProtocolMessage) -> bool {
        self.crossing.as_ref().is_some_and(|c| c.takes(message))
    }

    /// Whether the voter wants [`Node::resend_proposals`] now and then.
    pub fn resends(&self) -> bool {
        self.is_crossing() || self.machine().resends()
    }

    /// Hands what a voter said of a frame log to the machine that is on its way
    /// there. [`Node::change_role`] sees what it came to.
    pub fn hear_crossing(
        &mut self,
        from: coord_types::ids::ReplicaId,
        incarnation: coord_types::ids::ReplicaIncarnation,
        message: coord_consensus::ProtocolMessage,
    ) {
        if let Some(crossing) = self.crossing.as_mut() {
            crossing.hear(from, incarnation, message);
        }
    }

    /// Whether this voter left a frame ballot that no majority installed, and has
    /// not installed another. It can't campaign as it is.
    pub fn is_parked(&self) -> bool {
        matches!(self.machine.as_ref(), Some(Machine::Follower(f)) if f.is_parked())
    }

    /// A voter in a frame ballot has to install a ballot by command, or one whose
    /// log starts elsewhere. It becomes a follower, made from its store, that keeps
    /// the log until then. And a follower that has installed one lets the log go.
    fn leave_the_log(&mut self, at: &Ballot) -> Result<Option<Outbound>, DriveError> {
        if let Some(Machine::Follower(follower)) = self.machine.as_mut() {
            let left = follower.drop_parked();
            return if left.is_empty() {
                Ok(None)
            } else {
                self.carry_out(left, at).map(Some)
            };
        }
        let Some(Machine::Frame(replica)) = self.machine.as_mut() else {
            return Ok(None);
        };
        let Some((from, sync)) = replica.steps_aside() else {
            return Ok(None);
        };
        // The Sync was checked as it arrived, and may have waited since. A row
        // recorded meanwhile can name another store for its leader (task-d121, C4).
        if let Some((leader, counted)) = own_store(&sync)
            && self.refuses_leader_store(
                leader,
                counted.incarnation,
                counted.store,
                crate::peer_store::Named::SyncLeader,
            )?
        {
            if let Machine::Frame(replica) = self.machine_mut() {
                replica.refuse_to_step_aside();
            }
            return Ok(None);
        }
        let Some(Machine::Frame(replica)) = self.machine.as_mut() else {
            unreachable!("checked above");
        };
        let epoch = replica.identity().epoch;
        let label = replica.machine().label();
        let recovered = self
            .applier
            .store()
            .recovered(epoch, coord_storage::views::ViewBudget::default())
            .map_err(|e| DriveError::Engine(format!("{e:?}")))?;
        let promise = coord_consensus::PromiseRecordV1 {
            promised: replica.promised(),
            synced: label,
        };
        // It may have executed more than this voter says, which then is what its log
        // lacks: it stopped on its way to another one ([`crate::frame_voter`]).
        let executed = recovered.frontier;
        if recovered.promise != Some(promise)
            || executed < replica.executed_through()
            || recovered
                .identities
                .last()
                .is_some_and(|last| last.1 != executed)
        {
            // The store doesn't show all of it yet.
            return Ok(None);
        }
        let config = replica.follower_config();
        let mode = coord_consensus::LearningMode::Full;
        let mut follower = coord_storage::protocol::recover_follower(config, recovered, executed);
        follower.set_learning(mode);
        follower.set_selection_rules(self.selection_rules());
        follower.set_takes_part_by_frame(self.frames.takes_part);
        follower.set_leads_by_frame(self.frames.leads);
        self.leave_role();
        let Some(Machine::Frame(replica)) = self.machine.take() else {
            unreachable!("checked above");
        };
        let mut effects = match follower.take_place(replica) {
            Ok(effects) => effects,
            Err(replica) => {
                self.machine = Some(Machine::Frame(replica));
                return Ok(None);
            }
        };
        self.machine = Some(Machine::Follower(Box::new(follower)));
        self.machine_mut().observe_learning();
        self.machine_mut().track_execution_durability();
        if let Machine::Follower(follower) = self.machine_mut() {
            effects.extend(follower.hear(from, &sync));
        }
        self.carry_out(effects, at).map(Some)
    }

    /// Takes a follower toward the frame ballot that it can step into, and over to
    /// the frame machine once that has taken the step. The turn's end has the
    /// step's batch.
    fn go_on_by_frame(&mut self, at: &Ballot) -> Result<Option<Outbound>, DriveError> {
        let Some(Machine::Follower(follower)) = self.machine.as_mut() else {
            (self.frame_step, self.crossing) = (None, None);
            return Ok(None);
        };
        if self.crossing.as_ref().is_some_and(|c| !c.stands(follower)) {
            self.crossing = None;
        }
        if let Some(step) = follower.take_frame_step() {
            (self.frame_step, self.crossing) = (Some(step), None);
        }
        if let Some(step) = self.frame_step.take()
            && step.ballot() == follower.promising()
        {
            let epoch = follower.ballots().identity().epoch;
            let (from, to) = (step.start(), follower.executed_through());
            let Some(past) = crate::catch_up::executed_log(&self.applier, epoch, from, to) else {
                // A pipelined store may not show it yet.
                self.frame_step = Some(step);
                return Ok(None);
            };
            let limits = coord_consensus::frames::machine::Limits::default();
            match Crossing::new(follower, limits, step, past) {
                Ok(crossing) => self.crossing = Some(Box::new(crossing)),
                Err(why) => eprintln!("this voter takes no step to a frame ballot: {why:?}"),
            }
        }
        let Some(mut crossing) = self.crossing.take() else {
            return Ok(None);
        };
        if !crossing.arrived() {
            let asks = crossing.sends();
            self.crossing = Some(crossing);
            return if asks.is_empty() {
                Ok(None)
            } else {
                self.carry_out(asks, at).map(Some)
            };
        }
        self.leave_role();
        let Some(Machine::Follower(follower)) = self.machine.take() else {
            unreachable!("checked above");
        };
        let refusals = follower.reproposed_commit_dependency_refusals();
        self.machine = Some(match crossing.over(follower) {
            Ok(replica) => {
                self.reproposed_commit_dependency_refusals = self
                    .reproposed_commit_dependency_refusals
                    .saturating_add(refusals);
                self.won = None;
                Machine::Frame(replica)
            }
            Err(follower) => Machine::Follower(follower),
        });
        if self.by_frame() {
            // A frame machine's turn is this node's.
            self.lower_in_groups();
        }
        // The stores that the Sync counted, before the voter hears of another store
        // from their owner.
        self.learn_counted(at).map(Some)
    }

    /// Hands what a voter said to a machine in frame ballots. What it leads to
    /// comes with the turn's end, but for the stores that a Sync counted: they are
    /// recorded at once, before the voter hears of another store from their owner.
    pub fn hear_frame(
        &mut self,
        from: coord_types::ids::ReplicaId,
        incarnation: coord_types::ids::ReplicaIncarnation,
        message: coord_consensus::ProtocolMessage,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        if let Machine::Frame(m) = self.machine_mut() {
            m.hear(from, incarnation, message);
        }
        self.check_frame()?;
        self.learn_counted(ballot)
    }

    /// Records the stores that a frame Sync counted which this voter installed or
    /// bound ([`Self::learn_peer_stores`]). Their batches go before the turn's.
    fn learn_counted(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let counted = match self.machine_mut() {
            Machine::Frame(m) => m.take_counted(),
            _ => None,
        };
        match counted {
            Some((leader, counted)) => self.learn_peer_stores(leader, &counted, ballot),
            None => Ok(Outbound::default()),
        }
    }

    /// A machine in frame ballots that has stopped takes no further step: two
    /// decisions differ, or its journal will not have what it holds.
    fn check_frame(&self) -> Result<(), DriveError> {
        match self.machine() {
            Machine::Frame(m) => match m.stopped() {
                Some(why) => Err(DriveError::Engine(format!(
                    "the frame log stopped: {why:?}"
                ))),
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }

    /// Ends the machine's turn ([`Machine::cut_frames`]). The stores that a frame
    /// Sync counted go to the store before the batch that installs it: a voter
    /// at that label then knows them, whatever a crash leaves.
    fn cut_turn(&mut self, ballot: &Ballot, out: &mut Outbound) -> Result<Vec<Effect>, DriveError> {
        let effects = self.machine_mut().cut_frames();
        self.check_frame()?;
        out.absorb(self.learn_counted(ballot)?);
        Ok(effects)
    }

    /// Whether a command's turn has come and this replica can apply it:
    /// it holds the command's payload, or the command is a decided
    /// nothing (task-d121), which has none to wait for. Whether
    /// [`Node::execute`] would apply something now, and so whether the
    /// runtime owes a flush (Astra on #328).
    pub fn can_execute(&self) -> bool {
        let machine = self.machine();
        machine.next_executable().is_some_and(|command| {
            machine.holds_payload(&command) || machine.executes_as_nothing(&command)
        })
    }

    /// Whether this node lowers in groups ([`Node::lower_in_groups`]).
    pub const fn lowers_in_groups(&self) -> bool {
        self.grouped
    }

    /// Lower in groups (task-d47, design Section 17.3.3).
    ///
    /// A round then submits what its machine persisted and leaves it
    /// queued: [`Node::flush`] lowers everything queued as one group,
    /// one journal write and one projection transaction, and releases the
    /// sends that waited on it. The runtime flushes once it has no more
    /// events ready, or after a bounded number of them. Execution applies
    /// the commands whose turn has come as groups of up to
    /// `GROUP_COMMANDS` and lowers each group once
    /// ([`Applier::begin_group`]).
    ///
    /// Nothing is released earlier than before: a send still waits on the
    /// barrier it names, and a group's results are handed out only once
    /// the group has materialized. Things are released later, by up to the
    /// rest of the group.
    pub fn lower_in_groups(&mut self) {
        self.grouped = true;
        self.apply_turn_settings();
    }

    /// Read `Feature::BatchedRound` as active, or not, without the
    /// feature's activation: what [`Node::follow_features`] sets once the
    /// domain activates it, for a test or a local reading's build alone.
    pub fn set_batched_round(&mut self, on: bool) {
        self.batched_round = on;
        self.apply_turn_settings();
    }

    /// Whether this node's leaders hold a turn's fresh proposals for one
    /// frame to each follower (task-d102): while `Feature::BatchedRound`
    /// is active and the node lowers in groups, since a frame is cut
    /// where the loop lowers its group.
    pub const fn batch_frames(&self) -> bool {
        self.batched_round && self.grouped
    }

    /// What a leader holds for the end of the turn: its fresh proposals
    /// while [`Node::batch_frames`], and its commit frontier while the
    /// node lowers in groups, since a turn ends where the loop lowers its
    /// group ([`Leader::set_frontier_at_turn_end`]).
    fn apply_turn_settings(&mut self) {
        let on = self.batch_frames();
        let grouped = self.grouped;
        if let Some(Machine::Leader(l)) = self.machine.as_mut() {
            l.set_batch_frames(on);
            l.set_frontier_at_turn_end(grouped);
        }
    }

    /// What this node's leaders sent of their fresh proposals and their
    /// frontier, by kind, since boot (task-d102).
    pub fn sent_bytes(&self) -> coord_consensus::SentBytes {
        let mut sent = self.sent_bytes;
        if let Some(Machine::Leader(l)) = self.machine.as_ref() {
            sent.add(&l.sent_bytes());
        }
        sent
    }

    /// Lower everything queued as one group and hand what that made
    /// durable to the outbox and the machine (task-d47).
    ///
    /// What the machine does in answer is carried out at once, its own
    /// batches lowered with it, so a flush leaves nothing it produced
    /// queued.
    ///
    /// Lowering in groups, a flush journals and does not materialize: a
    /// send waits on its batch's journal durability and on nothing else,
    /// and the projection takes what the flush journaled with the next
    /// execution group, which materializes anyway. When no command is
    /// ready to execute, the flush materializes it itself, so the
    /// projection never waits on execution that is not coming.
    ///
    /// The turn ends here: a leader's commit frontier, if it moved,
    /// goes to each voter once, after what the flush made durable
    /// ([`Node::announce_frontier`]).
    pub fn flush(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let was = core::mem::replace(&mut self.flushing, true);
        let flushed = self.flush_queued(ballot);
        self.flushing = was;
        let mut out = flushed?;
        out.absorb(self.announce_frontier(ballot)?);
        Ok(out)
    }

    /// Announce a leader's commit frontier if it moved since it was last
    /// announced (#242 follow-up). Lowering in groups, the leader holds
    /// what its steps move for this, once a turn
    /// ([`Leader::set_frontier_at_turn_end`]): a flush, and the take-back
    /// of an append ([`Node::settle`]), which is the other place a batch
    /// turns durable. What a step moves after that is owed a flush
    /// ([`Machine::frontier_owed`]).
    fn announce_frontier(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let effects = self.machine_mut().announce_advanced();
        if effects.is_empty() {
            return Ok(Outbound::default());
        }
        self.carry_out(effects, ballot)
    }

    fn flush_queued(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        // The turn ends here: a leader's proposals of it leave in one
        // frame to each follower (task-d102), published before the group
        // that makes their batches durable is lowered.
        let mut out = Outbound::default();
        let mut next = self.cut_turn(ballot, &mut out)?;
        self.lower_queued(&mut next)?;
        // A round releases what became durable, even with nothing more
        // to carry out.
        self.unreleased = true;
        out.absorb(self.carry_out(next, ballot)?);
        if self.applier.pipelined() {
            // The projection follows the journal from the materializer's
            // thread: what this flush journaled is handed to it, and what
            // it has committed is released (task-d52).
            if !self.applier.in_group() {
                out.absorb(self.settle(ballot)?);
            }
            return Ok(out);
        }
        if self.grouped
            && !self.applier.in_group()
            && self.applier.store().unmaterialized() > 0
            && !self.can_execute()
        {
            let mut next = Vec::new();
            self.lower_once(&mut next, Lowering::Lower)?;
            out.absorb(self.carry_out(next, ballot)?);
        }
        Ok(out)
    }

    /// Lower until nothing is queued, or a lowering moves nothing.
    ///
    /// One lowering takes everything queued that fits one journal group.
    /// The bound is the queue's own depth when this started, and a
    /// lowering that moves nothing -- an append still out on the
    /// appender's thread (task-d54), an uncertain head -- ends the loop
    /// rather than spinning; the next round lowers again. Lowering in
    /// groups, it journals only ([`Node::flush`]).
    fn lower_queued(&mut self, next: &mut Vec<Effect>) -> Result<(), DriveError> {
        let mut attempts = self.applier.store().queued() + 1;
        while self.applier.store().queued() > 0 && attempts > 0 {
            let before = self.applier.store().queued();
            let lowering = if self.grouped {
                Lowering::Journal
            } else {
                Lowering::Lower
            };
            self.lower_once(next, lowering)?;
            if self.applier.store().queued() >= before {
                break;
            }
            attempts -= 1;
        }
        Ok(())
    }

    /// Take part in agreeing a forgetting floor (task-d27).
    pub fn keep_floor(&mut self, floor: crate::floor::Floor) {
        self.floor = Some(floor);
    }

    /// The forgetting floor, when this voter takes part.
    pub const fn floor(&self) -> Option<&crate::floor::Floor> {
        self.floor.as_ref()
    }

    /// A peer's promise about a floor boundary, over its own link: its
    /// row, and the floor it may activate, are journaled.
    pub fn hear_floor(
        &mut self,
        from: coord_types::ids::ReplicaId,
        readiness: &[u8],
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let Some(floor) = self.floor.as_mut() else {
            return Ok(Outbound::default());
        };
        let Ok(gated) = self.applier.store().reader().snapshot() else {
            return Ok(Outbound::default());
        };
        let Some(updates) = floor.hear(gated.view(), from, readiness) else {
            return Ok(Outbound::default());
        };
        drop(gated);
        let effects = floor_effects(floor, updates, None, ballot);
        self.carry_out(effects, ballot)
    }

    /// Answer a campaign waiting on the rows of commands this node
    /// executed and forgot (task-d77) from its durable rows, which the
    /// machine does not hold, as catch-up is served from them (task-d08):
    /// each command's dependency row, or none where the store keeps no
    /// executed row, payload or dependency row for it, or cannot be read.
    fn read_executed_rows(&mut self) -> Vec<Effect> {
        let Machine::Follower(follower) = self.machine() else {
            return Vec::new();
        };
        let wanted = follower.executed_rows_wanted();
        if wanted.is_empty() {
            return Vec::new();
        }
        let epoch = self.machine().identity().epoch;
        let rows = crate::catch_up::executed_rows(&self.applier, epoch, wanted);
        let Machine::Follower(follower) = self.machine_mut() else {
            return Vec::new();
        };
        follower.executed_rows(rows)
    }

    /// What other voters lack of a frame ballot's log, where this voter has it in its
    /// store alone.
    fn read_older_rows(&mut self) -> Vec<Effect> {
        let Machine::Frame(replica) = self.machine() else {
            return Vec::new();
        };
        if !replica.owes_older() {
            return Vec::new();
        }
        let epoch = replica.identity().epoch;
        let gated = self.applier.store().reader().snapshot().ok();
        let Machine::Frame(replica) = self.machine_mut() else {
            return Vec::new();
        };
        // A row that can't be read is as one that isn't there: they ask again.
        replica.serve_older(|position| {
            let view = gated.as_ref()?.view();
            coord_storage::protocol::frame_log_row(view, epoch, position).ok()?
        });
        replica.sends()
    }

    /// Hand the floor what became of its batches, so it reclaims the
    /// images superseded by one that is durable, and only then.
    /// The batch to journal when this voter's own promise, now durable,
    /// activates a floor with the promises heard while it was in flight.
    fn settle_floor(&mut self, ballot: &Ballot) -> Vec<Effect> {
        let Some(floor) = self.floor.as_mut() else {
            return Vec::new();
        };
        let outbox = &self.outbox;
        match floor.settle(|b| outbox.is_durable(b), |b| outbox.is_failed(b)) {
            Some(updates) => floor_effects(floor, updates, None, ballot),
            None => Vec::new(),
        }
    }

    /// Export, keep and promise the checkpoint at the boundary this
    /// node just applied.
    fn floor_boundary(
        &mut self,
        position: coord_types::ids::ExecutionPosition,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let Some(floor) = self.floor.as_mut() else {
            return Ok(Outbound::default());
        };
        let gated = match self.applier.store().reader().snapshot() {
            Ok(gated) => gated,
            Err(e) => {
                floor.refuse(crate::floor::FloorRefusal::Export(format!("{e:?}")));
                return Ok(Outbound::default());
            }
        };
        let Some(promised) = floor.boundary(gated.view(), position) else {
            return Ok(Outbound::default());
        };
        drop(gated);
        let effects = floor_effects(floor, promised.updates, Some(promised.readiness), ballot);
        self.carry_out(effects, ballot)
    }

    /// Record this node's journal and materialization work in
    /// `recorder` (task-61).
    ///
    /// The points are here because this is where the work happens: a
    /// flush of the round's protocol transitions is the
    /// [`Stage::Journal`], and applying one executable command is the
    /// [`Stage::Materialization`]. Counting them anywhere else would be a
    /// second accounting of the same work, one step removed from it.
    pub fn record_into(&mut self, recorder: std::sync::Arc<Recorder>) {
        self.recorder = Some(recorder);
    }

    /// Time `work` as one pass through `stage`: entered before it runs,
    /// then completed with its duration or refused on an error.
    fn measured<T, E>(
        recorder: Option<&Recorder>,
        stage: Stage,
        work: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let Some(recorder) = recorder else {
            return work();
        };
        recorder.entered(stage);
        let started = std::time::Instant::now();
        let result = work();
        match &result {
            Ok(_) => recorder.completed(stage, started.elapsed()),
            Err(_) => recorder.refused(stage),
        }
        result
    }

    /// The machine.
    pub fn machine(&self) -> &Machine {
        self.machine
            .as_ref()
            .expect("a node always holds a machine")
    }

    /// Mark the command the next admitted request becomes as answered on
    /// the leader's release alone (task-d100, step A; see
    /// [`Machine::mark_next_admitted`]).
    pub fn mark_next_admitted(&mut self) {
        self.machine_mut().mark_next_admitted();
    }

    /// See [`Machine::mark_next_relayed`] (task-d102).
    pub fn mark_next_relayed(&mut self) {
        self.machine_mut().mark_next_relayed();
    }

    /// The marked commands whose release the voter publishes again
    /// (task-d100, step A; see [`Machine::take_release_again`]).
    pub fn take_release_again(
        &mut self,
    ) -> Vec<(
        CommandId,
        coord_types::RetryKey,
        coord_types::identity::Digest32,
    )> {
        self.machine_mut().take_release_again()
    }

    fn machine_mut(&mut self) -> &mut Machine {
        self.machine
            .as_mut()
            .expect("a node always holds a machine")
    }

    /// Start a campaign for `ballot`, which names this replica as its
    /// leader, and carry out what that produced (task-d01).
    ///
    /// Only a follower campaigns: a leader already leads, and its ballot
    /// is the one a campaign would be trying to replace. The caller moves
    /// the voter's ballot to `ballot` first, so the promise this replica
    /// makes itself is stamped with the ballot it promises.
    pub fn campaign(&mut self, ballot: Ballot, at: &Ballot) -> Result<Outbound, DriveError> {
        let effects = match self.machine_mut() {
            Machine::Follower(f) => f.campaign(ballot),
            Machine::Leader(_) => Vec::new(),
            Machine::Frame(m) => {
                m.campaign(ballot);
                Vec::new()
            }
        };
        self.carry_out(effects, at)
    }

    /// Publish a selection this replica bound durably before it last
    /// stopped, and carry out what that produced.
    ///
    /// A campaign that bound its Sync and then crashed must publish that
    /// Sync and no other at its ballot (task-26); this is how a restart
    /// finishes it rather than leaving the bound selection unpublished.
    pub fn resume_campaign(
        &mut self,
        decision: SyncDecision,
        at: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let effects = match self.machine_mut() {
            Machine::Follower(f) => f.resume_campaign(decision),
            // One in frame ballots campaigns again, at a ballot of its own.
            Machine::Leader(_) | Machine::Frame(_) => Vec::new(),
        };
        self.carry_out(effects, at)
    }

    /// Change role when the machine says so, and carry out what the
    /// change produced; `None` when nothing changed (task-d01).
    ///
    /// The machines decide and never convert themselves: a follower that
    /// won its campaign reports it (`won`), and a leader that promised a
    /// higher ballot reports that it is `deposed`. The conversion is the
    /// driver's, and it happens here, in place, with the store, the outbox
    /// and every connection carrying on -- the same replica at a different
    /// ballot, which is what [`Machine`] says a role is. A deposed leader
    /// that already holds the new leader's Sync replays it into the
    /// follower it becomes, so the selection is adopted rather than lost.
    pub fn change_role(&mut self, at: &Ballot) -> Result<Option<Outbound>, DriveError> {
        if let Some(out) = self.leave_the_log(at)? {
            return Ok(Some(out));
        }
        if let Some(out) = self.go_on_by_frame(at)? {
            return Ok(Some(out));
        }
        let change = match self.machine() {
            Machine::Follower(f) => f.won().is_some(),
            Machine::Leader(l) => l.deposed(),
            // It has one machine for every role.
            Machine::Frame(_) => false,
        };
        if !change {
            return Ok(None);
        }
        // A deposed leader's saved Sync (`Leader::pending_sync`) passed the
        // leader-store check as it arrived, but a row recorded since can
        // name another store for its leader (task-d121, C4; #332 review).
        // It is checked again before the follower this leader becomes
        // replays it, and a disagreement is refused as an arriving Sync
        // would be: logged, counted as `refused_syncs`, and dropped.
        let pending_leader = match self.machine() {
            Machine::Leader(l) => l.pending_sync().and_then(|(_, decision)| {
                let leader = decision.ballot.leader;
                decision
                    .counted
                    .get(&leader)
                    .map(|own| (leader, own.incarnation, own.store))
            }),
            Machine::Follower(_) | Machine::Frame(_) => None,
        };
        let refuse_pending = match pending_leader {
            Some((leader, incarnation, store)) => self.refuses_leader_store(
                leader,
                incarnation,
                store,
                crate::peer_store::Named::SyncLeader,
            )?,
            None => false,
        };
        let counts = self.machine_mut().take_resend_counts();
        self.resends.add(&counts);
        if let Machine::Leader(l) = self.machine() {
            let sent = l.sent_bytes();
            self.sent_bytes.add(&sent);
        }
        self.leave_role();
        let machine = self.machine.take().expect("a node always holds a machine");
        let (machine, effects) = match machine {
            Machine::Follower(f) => {
                self.reproposed_commit_dependency_refusals = self
                    .reproposed_commit_dependency_refusals
                    .saturating_add(f.reproposed_commit_dependency_refusals());
                let decision = f.won().cloned().expect("checked above");
                let quorum = f.quorum().clone();
                let (mut leader, effects) =
                    Leader::from_recovered(f.into_recovered(), quorum, &decision);
                leader.set_early_proposal(self.early_proposal);
                leader.set_early_holders(self.early_holders.clone());
                leader.set_batch_frames(self.batched_round && self.grouped);
                leader.set_frontier_at_turn_end(self.grouped);
                self.won = Some(decision);
                (Machine::Leader(Box::new(leader)), effects)
            }
            Machine::Leader(l) => {
                let quorum = l.config_quorum();
                let pending = l.pending_sync().cloned().filter(|_| !refuse_pending);
                let mut follower = Follower::from_recovered(l.into_recovered(), quorum);
                follower.set_selection_rules(self.selection_rules());
                follower.set_takes_part_by_frame(self.frames.takes_part);
                follower.set_leads_by_frame(self.frames.leads);
                self.won = None;
                let effects = match pending {
                    Some((from, decision)) => follower.on_sync(from, decision),
                    None => Vec::new(),
                };
                (Machine::Follower(Box::new(follower)), effects)
            }
            Machine::Frame(_) => unreachable!("it changes no role here"),
        };
        self.machine = Some(machine);
        self.machine_mut().observe_learning();
        self.carry_out(effects, at).map(Some)
    }

    /// Keep what the role about to be replaced counted (task-d62). The
    /// commands it had learned and not released are not timed: the role
    /// that would release them is going.
    fn leave_role(&mut self) {
        let counted = self.machine_mut().take_durable_counted();
        self.durable_counted.extend(counted);
        let counts = self.machine_mut().take_fast_path_counts();
        self.fast_path.add(&counts);
        // A follower's catch-up counts start again with the role: kept
        // here, so the metrics line counts since the node started (#98,
        // 6807495802: a voter's line read 0 after a heal).
        let (pages, pulled) = self.machine().catch_up_counts();
        let paths = self.machine().catch_up_paths();
        self.catch_up_before.0 += pages;
        self.catch_up_before.1 += pulled;
        self.catch_up_before.2.add(&paths);
        // A follower's relay counts start again with the role: kept here,
        // so the metrics line counts since the node started.
        let relay = self.machine().relay_taken();
        self.relay_before.add(&relay);
        self.release.clear();
    }

    /// Catch-up pages taken, pulled commands executed, and how its asks
    /// and pages went, since this node started, through every role it
    /// held (task-d08, task-d106 step 0).
    pub fn catch_up_since_start(&self) -> (u64, u64, coord_consensus::CatchUpPaths) {
        let (pages, pulled) = self.machine().catch_up_counts();
        let mut paths = self.catch_up_before.2;
        paths.add(&self.machine().catch_up_paths());
        (
            self.catch_up_before.0 + pages,
            self.catch_up_before.1 + pulled,
            paths,
        )
    }

    /// Answers to this node's catch-up asks since it started, through
    /// every role it held (#312 finding 3): the pages it took and the
    /// answers that a donor had nothing past where it asked from. The
    /// pacer ends a probe on a change in this count, never on silence.
    ///
    /// Read on every pass of the loop, so it adds the two counts it needs
    /// rather than every path.
    pub fn catch_up_answers_since_start(&self) -> u64 {
        let machine = self.machine();
        self.catch_up_before.0
            + self.catch_up_before.2.level
            + machine.catch_up_counts().0
            + machine.catch_up_paths().level
    }

    /// What this node did with relayed payloads since it started, through
    /// every follower role it held (task-d102, #224 review).
    pub fn relay_taken_since_start(&self) -> coord_consensus::RelayTaken {
        let mut counts = self.relay_before;
        counts.add(&self.machine().relay_taken());
        counts
    }

    /// What the fast path did since boot (task-d62).
    pub fn fast_path_counts(&self) -> coord_consensus::FastPathCounts {
        let mut counts = self.fast_path;
        counts.add(&self.machine().fast_path_counts());
        counts
    }

    /// Whether the domain has `DecidedNothing` active (task-d121). The
    /// selection rule it gates is on only where release at execution is
    /// too ([`Node::selection_rules`]).
    pub fn set_decided_nothing(&mut self, on: bool) {
        if on == self.decided_nothing {
            return;
        }
        self.decided_nothing = on;
        let rules = self.selection_rules();
        if let Machine::Follower(f) = self.machine_mut() {
            f.set_selection_rules(rules);
        }
    }

    /// Release a leader's results as their commands execute, rather than
    /// at their execution group's `JournalDurable` (task-d90, design
    /// Section 4.5): for a domain that activated it, which every voter's
    /// build supports (task-d99). The commands this node holds unexecuted
    /// when it is switched on keep the group's release.
    pub fn set_release_at_execution(&mut self, on: bool) {
        if on == self.release_at_execution {
            return;
        }
        self.release_at_execution = on;
        self.applier.release_at_execution(on);
        self.release_held = if on {
            self.machine().unexecuted()
        } else {
            std::collections::BTreeSet::new()
        };
        let rules = self.selection_rules();
        if let Machine::Follower(f) = self.machine_mut() {
            f.set_selection_rules(rules);
        }
    }

    /// The rules this node's campaigns select under: under the release
    /// rule's activation, a re-proposal no reporter holds a payload row for
    /// is left out (`SelectionRules::leave_out_unheld`, #197 review), since
    /// it rests on what the release does, point 4 at every voter. Under
    /// both that and `DecidedNothing`, a selection may decide a nothing
    /// (`SelectionRules::decide_nothing`, task-d121): the rule rests on
    /// the same premise.
    pub const fn selection_rules(&self) -> coord_consensus::SelectionRules {
        coord_consensus::SelectionRules {
            leave_out_unheld: self.release_at_execution,
            decide_nothing: self.release_at_execution && self.decided_nothing,
        }
    }

    /// Whether this node releases at execution (see
    /// [`Node::set_release_at_execution`]).
    pub const fn release_at_execution(&self) -> bool {
        self.release_at_execution
    }

    /// From learned to released, over the commands this replica led
    /// (task-d62).
    pub const fn release_split(&self) -> crate::learned::ReleaseSplit {
        self.release.split()
    }

    /// Look at the pre-acceptances this replica holds that the leader
    /// has not ordered, at `now` (task-d62). The age of one set aside
    /// (task-d67) runs from the first observation that saw it, so it is as
    /// fine as the observations are frequent.
    pub fn observe_unordered(&mut self, now: std::time::Instant) -> Unordered {
        let (pending, reordered) = self.machine().unordered();
        self.unordered_since.retain(|c, _| reordered.contains(c));
        for command in &reordered {
            self.unordered_since.entry(*command).or_insert(now);
        }
        Unordered {
            leader_log: self.machine().leader_log_pending() as u64,
            pending: pending as u64,
            reordered: reordered.len() as u64,
            oldest: self
                .unordered_since
                .values()
                .min()
                .map_or(std::time::Duration::ZERO, |since| {
                    now.saturating_duration_since(*since)
                }),
        }
    }

    /// `command` was submitted to this replica at `now`: stamped while it
    /// leads, the start of the round [`crate::learned`] times to learned
    /// (task-d97). A follower stamps nothing: it learns nothing to end it.
    pub fn stamp_submitted(&mut self, command: CommandId, now: std::time::Instant) {
        if matches!(self.machine(), Machine::Leader(_)) {
            self.release.submitted(command, now);
        }
    }

    /// Stamp what the leader committed since the last stamp (task-d62).
    fn stamp_learned(&mut self) {
        let learned = self.machine_mut().take_learned();
        if !learned.is_empty() {
            self.release.learned(learned, std::time::Instant::now());
        }
    }

    /// Give up the lead without having been deposed, so that this replica
    /// can campaign above a ballot it refused as behind (task-d10).
    ///
    /// The conversion is the one a deposed leader makes in
    /// [`Node::change_role`]: the same replica at the same ballot, as a
    /// follower, with its promises, table and outbox carried over. What
    /// the leader had proposed and not decided is recovered by the
    /// campaign that follows, as after any change of leader. A follower
    /// is left as it is.
    pub fn step_down(&mut self, at: &Ballot) -> Result<Outbound, DriveError> {
        if !matches!(self.machine(), Machine::Leader(_)) {
            return Ok(Outbound::default());
        }
        let counts = self.machine_mut().take_resend_counts();
        self.resends.add(&counts);
        if let Machine::Leader(l) = self.machine() {
            let sent = l.sent_bytes();
            self.sent_bytes.add(&sent);
        }
        self.leave_role();
        let Some(Machine::Leader(l)) = self.machine.take() else {
            unreachable!("checked above")
        };
        let quorum = l.config_quorum();
        let mut follower = Follower::from_recovered(l.into_recovered(), quorum);
        follower.set_selection_rules(self.selection_rules());
        follower.set_takes_part_by_frame(self.frames.takes_part);
        follower.set_leads_by_frame(self.frames.leads);
        self.won = None;
        self.machine = Some(Machine::Follower(Box::new(follower)));
        self.carry_out(Vec::new(), at)
    }

    /// The selection this replica won the ballot it leads with; `None`
    /// for a leader of the genesis ballot, which nobody campaigned for.
    pub const fn won(&self) -> Option<&SyncDecision> {
        self.won.as_ref()
    }

    /// Have every leader of this node send its proposal before its batch
    /// is durable, to the followers that cannot make a fast quorum from it
    /// (task-d98): the one it holds now and every one it becomes. Only for
    /// a domain that activated `EarlyProposal`.
    pub fn set_early_proposal(&mut self, on: bool) {
        self.early_proposal = on;
        if let Machine::Leader(l) = self.machine_mut() {
            l.set_early_proposal(on);
        }
    }

    /// Whether this node's leaders send early (see
    /// [`Node::set_early_proposal`]).
    pub const fn early_proposal(&self) -> bool {
        self.early_proposal
    }

    /// Mark this node as the build made for task-d98's local reading
    /// alone: its leaders send early without an activation, to every
    /// follower that cannot make a fast quorum from the proposal.
    /// The release rule stays off in this build (`follow_features` returns
    /// before its switch, and takes only the rules for frame ballots), so a local pair meant to measure both levers
    /// runs the activated path instead (#199 review).
    pub fn send_early_without_activation(&mut self) {
        self.early_without_activation = true;
        self.set_early_holders(None);
        self.set_early_proposal(true);
    }

    fn set_early_holders(
        &mut self,
        holders: Option<std::collections::BTreeSet<coord_types::ids::ReplicaId>>,
    ) {
        if self.early_holders == holders {
            return;
        }
        self.early_holders = holders.clone();
        if let Machine::Leader(l) = self.machine_mut() {
            l.set_early_holders(holders);
        }
    }

    /// Take part in activating features (task-d99). From here on, this
    /// node's own durable activation record is its switch, for early sends
    /// and for the release rule (task-d90), and its leaders send early only
    /// to the followers known to hold it.
    pub fn keep_features(&mut self, features: crate::feature::Features) {
        self.features = Some(features);
        self.follow_features();
    }

    /// This voter's feature driver, when it takes part.
    pub const fn features(&self) -> Option<&crate::feature::Features> {
        self.features.as_ref()
    }

    /// The switches and the window, from what the feature driver holds now:
    /// early sends on once this node's own activation row is durable, and
    /// only toward the followers that said they hold it; release at
    /// execution on once its row for `ReleaseAtExecution` is.
    fn follow_features(&mut self) {
        let Some(features) = self.features.as_mut() else {
            return;
        };
        if !features.take_changed() {
            return;
        }
        let on = features
            .active()
            .contains(&coord_types::formats::Feature::EarlyProposal);
        let holders = features.holders(coord_types::formats::Feature::EarlyProposal);
        let release = features
            .active()
            .contains(&coord_types::formats::Feature::ReleaseAtExecution);
        let answer_on_release = features
            .active()
            .contains(&coord_types::formats::Feature::AnswerOnRelease);
        let batched_round = features
            .active()
            .contains(&coord_types::formats::Feature::BatchedRound);
        let decided_nothing = features
            .active()
            .contains(&coord_types::formats::Feature::DecidedNothing);
        let frames = FrameRules {
            takes_part: features.is_prepared(coord_types::formats::Feature::FrameLog),
            leads: features
                .active()
                .contains(&coord_types::formats::Feature::FrameLog),
        };
        self.set_frame_rules(frames);
        if self.early_without_activation {
            return;
        }
        self.set_early_holders(Some(holders));
        if on != self.early_proposal {
            self.set_early_proposal(on);
        }
        self.set_release_at_execution(release);
        self.set_decided_nothing(decided_nothing);
        self.answer_on_release = answer_on_release;
        self.batched_round = answer_on_release && batched_round;
        self.apply_turn_settings();
    }

    /// Whether this node reads `Feature::AnswerOnRelease` active
    /// (task-d100, step A).
    ///
    /// Frame ballots have no votes for a collector to count, so there it is.
    pub fn answer_on_release(&self) -> bool {
        self.answer_on_release || self.by_frame()
    }

    /// Whether this node reads `Feature::BatchedRound` active (task-d102,
    /// task-d100's step B): a collector here may relay its submissions to
    /// the leader alone. Read only beside `AnswerOnRelease`, which its
    /// activation requires, and in frame ballots.
    pub fn batched_round(&self) -> bool {
        self.batched_round || self.by_frame()
    }

    fn standing(&self, ballot: &Ballot) -> crate::feature::Standing {
        crate::feature::Standing {
            ballot: *ballot,
            leading: self.machine().leads(),
        }
    }

    /// The batches a feature step journals, each under its own barrier,
    /// and its messages, which go now.
    fn feature_effects(
        &mut self,
        step: crate::feature::FeatureStep,
        out: &mut Outbound,
    ) -> Vec<Effect> {
        for (to, message) in step.sends {
            out.peer.push((
                PeerId {
                    replica: to,
                    incarnation: coord_types::ids::ReplicaIncarnation::ZERO,
                },
                message.encode(),
            ));
        }
        step.batches
            .into_iter()
            .map(|(barrier, updates)| {
                Effect::Persist(PersistBatch {
                    barrier,
                    base: None,
                    updates,
                })
            })
            .collect()
    }

    /// Carry out a feature step.
    fn carry_feature(
        &mut self,
        step: crate::feature::FeatureStep,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let mut out = Outbound::default();
        let effects = self.feature_effects(step, &mut out);
        out.absorb(self.carry_out(effects, ballot)?);
        self.follow_features();
        Ok(out)
    }

    /// A peer's feature message, over its own link (task-d99).
    pub fn hear_feature(
        &mut self,
        from: coord_types::ids::ReplicaId,
        message: &coord_consensus::ProtocolMessage,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let standing = self.standing(ballot);
        let Some(features) = self.features.as_mut() else {
            return Ok(Outbound::default());
        };
        let mut step = features.observe(standing);
        step.absorb(features.hear(from, message));
        self.carry_feature(step, ballot)
    }

    /// What this voter says at start (task-d99): its advertisement to
    /// every peer, and what it holds to its leader.
    pub fn feature_start(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let standing = self.standing(ballot);
        let Some(features) = self.features.as_mut() else {
            return Ok(Outbound::default());
        };
        let step = features.start(standing);
        self.carry_feature(step, ballot)
    }

    /// A new link with `peer` came up: a frame ballot goes on from what that voter
    /// has.
    pub fn linked(
        &mut self,
        peer: coord_types::ids::ReplicaId,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        self.machine_mut().link(peer, true);
        let mut out = self.carry_out(Vec::new(), ballot)?;
        out.absorb(self.feature_linked(peer, ballot)?);
        Ok(out)
    }

    /// The link with `peer` refused a message. What that leaves to do is done at the
    /// next [`Node::resend_proposals`].
    pub fn unsent(&mut self, peer: coord_types::ids::ReplicaId) {
        self.machine_mut().link(peer, false);
    }

    /// A new link with `peer` came up (task-d99).
    fn feature_linked(
        &mut self,
        peer: coord_types::ids::ReplicaId,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let standing = self.standing(ballot);
        let Some(features) = self.features.as_mut() else {
            return Ok(Outbound::default());
        };
        let mut step = features.observe(standing);
        step.absorb(features.linked(peer));
        self.carry_feature(step, ballot)
    }

    /// The leader's paced re-send of prepares and activations (task-d99).
    pub fn feature_resend(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let standing = self.standing(ballot);
        let Some(features) = self.features.as_mut() else {
            return Ok(Outbound::default());
        };
        let mut step = features.observe(standing);
        step.absorb(features.resend());
        self.carry_feature(step, ballot)
    }

    /// An operator's request to activate `feature` (task-d99).
    pub fn activate_feature(
        &mut self,
        feature: coord_types::formats::Feature,
        ballot: &Ballot,
    ) -> Result<
        Result<(crate::feature::Activation, Outbound), crate::feature::ActivateRefusal>,
        DriveError,
    > {
        let standing = self.standing(ballot);
        let Some(features) = self.features.as_mut() else {
            return Ok(Err(crate::feature::ActivateRefusal::NotActivatable(
                feature,
            )));
        };
        let observed = features.observe(standing);
        let result = features.activate(feature);
        let mut out = self.carry_feature(observed, ballot)?;
        match result {
            Ok((activation, step)) => {
                out.absorb(self.carry_feature(step, ballot)?);
                Ok(Ok((activation, out)))
            }
            Err(refusal) => Ok(Err(refusal)),
        }
    }

    /// Hand the feature driver what became of its batches, and what the
    /// ones now durable lead to.
    fn settle_features(&mut self, ballot: &Ballot, out: &mut Outbound) -> Vec<Effect> {
        let standing = self.standing(ballot);
        let Some(features) = self.features.as_mut() else {
            return Vec::new();
        };
        let outbox = &self.outbox;
        let mut step = features.observe(standing);
        step.absorb(features.settle(|b| outbox.is_durable(b), |b| outbox.is_failed(b)));
        let effects = self.feature_effects(step, out);
        self.follow_features();
        effects
    }

    /// What this replica's re-sends did since boot (task-d49).
    pub fn resend_counts(&self) -> coord_consensus::ResendCounts {
        let mut counts = self.resends;
        if let Machine::Leader(m) = self.machine() {
            counts.add(&m.resend_counts());
        }
        counts
    }

    /// Take what the machine refused since the last call, rendered, and
    /// the promises and reports the peer store check refused.
    pub fn take_rejections(&mut self) -> Vec<String> {
        let (mut rendered, table_full) = self.machine_mut().take_rejections_counted();
        self.table_full += table_full;
        if let Some(stores) = self.peer_stores.as_mut() {
            rendered.extend(stores.take_rejections());
        }
        rendered
    }

    /// Check the store each peer voter speaks from (task-d121, C1).
    pub fn keep_peer_stores(&mut self, stores: crate::peer_store::PeerStores) {
        self.peer_stores = Some(stores);
    }

    /// This voter's peer store check, when it keeps one.
    pub const fn peer_stores(&self) -> Option<&crate::peer_store::PeerStores> {
        self.peer_stores.as_ref()
    }

    /// Check a peer's promise or report page naming `store`, journaling
    /// the peer's row where it is the first. `None` where this node keeps
    /// no check: the message goes on as before.
    pub fn check_peer_store(
        &mut self,
        voter: coord_types::ids::ReplicaId,
        incarnation: coord_types::ids::ReplicaIncarnation,
        store: coord_types::ids::StoreInstanceId,
        ballot: &Ballot,
    ) -> Result<Option<(crate::peer_store::Check, Outbound)>, DriveError> {
        let Some(stores) = self.peer_stores.as_mut() else {
            return Ok(None);
        };
        let applier = &self.applier;
        let check = stores
            .check(voter, incarnation, store, || {
                durable_peer_store(applier, &voter, incarnation)
            })
            .map_err(DriveError::Engine)?;
        if matches!(check, crate::peer_store::Check::Record { .. }) {
            self.refuse_held_syncs()?;
        }
        let out = match &check {
            crate::peer_store::Check::Record { barrier, updates } => self.carry_out(
                vec![Effect::Persist(PersistBatch {
                    barrier: *barrier,
                    base: None,
                    updates: updates.clone(),
                })],
                ballot,
            )?,
            _ => Outbound::default(),
        };
        Ok(Some((check, out)))
    }

    /// Whether a candidate's `NewLeader`, or a Sync counting its own
    /// leader's store, that names `store` for `leader` under `incarnation`
    /// is refused because this voter recorded another store for it
    /// (task-d121, C4). Nothing is recorded. False where this node keeps
    /// no check.
    pub fn refuses_leader_store(
        &mut self,
        leader: coord_types::ids::ReplicaId,
        incarnation: coord_types::ids::ReplicaIncarnation,
        store: coord_types::ids::StoreInstanceId,
        named: crate::peer_store::Named,
    ) -> Result<bool, DriveError> {
        let Some(stores) = self.peer_stores.as_mut() else {
            return Ok(false);
        };
        let applier = &self.applier;
        let refused = stores
            .check_leader(leader, incarnation, store, named, || {
                durable_peer_store(applier, &leader, incarnation)
            })
            .map_err(DriveError::Engine)?;
        Ok(refused.is_some())
    }

    /// The stores each Sync whose row became durable here counted, a
    /// superseded one's included, since the last call (task-d121, C1).
    pub fn take_durable_counted(
        &mut self,
    ) -> Vec<(
        Ballot,
        std::collections::BTreeMap<
            coord_types::ids::ReplicaId,
            coord_consensus::recovery::CountedStore,
        >,
    )> {
        let mut out = core::mem::take(&mut self.durable_counted);
        out.extend(self.machine_mut().take_durable_counted());
        out
    }

    /// Record the stores an installed Sync from `leader` counted
    /// (task-d121, C1), but this voter's own: a row for each voter with
    /// none, and a disagreement with a row logged and counted.
    pub fn learn_peer_stores(
        &mut self,
        leader: coord_types::ids::ReplicaId,
        counted: &std::collections::BTreeMap<
            coord_types::ids::ReplicaId,
            coord_consensus::recovery::CountedStore,
        >,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let me = self.machine().identity().replica;
        // A Sync names only the epoch's voters; any other entry is
        // skipped unread, so a Sync costs at most one row per voter
        // (#326 review).
        let voters = self.machine().configuration().voters().clone();
        let applier = &self.applier;
        let Some(stores) = self.peer_stores.as_mut() else {
            return Ok(Outbound::default());
        };
        let mut effects = Vec::new();
        for (voter, counted) in counted {
            if *voter == me || !voters.contains(voter) {
                continue;
            }
            if let Some((barrier, updates)) = stores
                .learn(leader, *voter, counted.incarnation, counted.store, || {
                    durable_peer_store(applier, voter, counted.incarnation)
                })
                .map_err(DriveError::Engine)?
            {
                effects.push(Effect::Persist(PersistBatch {
                    barrier,
                    base: None,
                    updates,
                }));
            }
        }
        if effects.is_empty() {
            return Ok(Outbound::default());
        }
        self.refuse_held_syncs()?;
        self.carry_out(effects, ballot)
    }

    /// Check again the leader store of each Sync the follower holds to
    /// install later, once this voter records a peer's store (task-d121,
    /// C4; #332 review). Each was checked as it arrived, but one installed
    /// later (once its promise is durable, every higher promise failed, or
    /// the rows ahead of it are written) is installed by the machine
    /// without a frame, and a row recorded since could name another
    /// store for its leader. That Sync is refused as one arriving would
    /// be, logged and counted, and dropped. It runs before the row's
    /// batch is carried out, since carrying it out can install the Sync.
    /// A leader's saved Sync is checked when it steps down, before the
    /// follower it becomes replays it (`change_role`).
    fn refuse_held_syncs(&mut self) -> Result<(), DriveError> {
        let Some(stores) = self.peer_stores.as_mut() else {
            return Ok(());
        };
        let leader_store = |(ballot, counted): (Ballot, &std::collections::BTreeMap<_, _>)| {
            let own: &coord_consensus::CountedStore = counted.get(&ballot.leader)?;
            Some((ballot, ballot.leader, own.incarnation, own.store))
        };
        let held: Vec<_> = match self.machine.as_ref() {
            Some(Machine::Follower(follower)) => {
                // A frame ballot's is the follower's, or this node's, or is with the
                // machine that is on its way there.
                let steps = follower.held_frame_sync().into_iter();
                let steps = steps.chain(self.frame_step.as_ref());
                let steps = steps.filter_map(|s| Some((s.ballot(), s.sync_counted()?)));
                let crossing = self.crossing.as_ref().and_then(|c| c.held_sync());
                follower
                    .held_syncs()
                    .map(|decision| (decision.ballot, &decision.counted))
                    .chain(steps)
                    .chain(crossing)
                    .filter_map(leader_store)
                    .collect()
            }
            // One whose log is still on its way.
            Some(Machine::Frame(m)) => m.held_sync().and_then(leader_store).into_iter().collect(),
            _ => return Ok(()),
        };
        let applier = &self.applier;
        for (ballot, leader, incarnation, store) in held {
            let refused = stores
                .check_leader(
                    leader,
                    incarnation,
                    store,
                    crate::peer_store::Named::SyncLeader,
                    || durable_peer_store(applier, &leader, incarnation),
                )
                .map_err(DriveError::Engine)?;
            if refused.is_some() {
                match self.machine.as_mut() {
                    Some(Machine::Follower(follower)) => {
                        follower.refuse_held_sync(ballot);
                        if follower.ballots().promised() == ballot {
                            follower.refuse_frame_sync();
                            (self.frame_step, self.crossing) = (None, None);
                        }
                    }
                    Some(Machine::Frame(m)) => m.refuse_held_sync(),
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Count a promise or report the voter did not hold behind its
    /// peer's store row: a duplicate, or one past the bounds.
    pub fn count_unheld(&mut self, held: crate::peer_store::Held) {
        if let Some(stores) = self.peer_stores.as_mut() {
            stores.count_unheld(held);
        }
    }

    /// What became of the peer store rows' batches since the last call.
    pub fn settle_peer_stores(&mut self) -> crate::peer_store::Settled {
        let Some(stores) = self.peer_stores.as_mut() else {
            return crate::peer_store::Settled::default();
        };
        let outbox = &self.outbox;
        stores.settle(|b| outbox.is_durable(b), |b| outbox.is_failed(b))
    }

    /// Times this node's machine found its table full, since boot, as of
    /// the last [`Self::take_rejections`]: a submission or a payload
    /// answer refused, or at a follower a proposal or a relayed payload
    /// held for want of room.
    pub const fn table_full(&self) -> u64 {
        self.table_full
    }

    /// Selections this node's campaigns refused as `Behind` because they
    /// only re-proposed a dependency of a COMMIT entry (task-d125), since
    /// boot, over every follower it has been: each refusal counted, the
    /// ones a campaign then waits on among them. The log's `Behind` line
    /// is the same for task-d05's give-up on a dependency no report holds;
    /// a count that keeps rising while the domain has no leader is
    /// task-d125's stall.
    pub fn reproposed_commit_dependency_refusals(&self) -> u64 {
        let current = match self.machine() {
            Machine::Follower(f) => f.reproposed_commit_dependency_refusals(),
            Machine::Leader(_) | Machine::Frame(_) => 0,
        };
        self.reproposed_commit_dependency_refusals
            .saturating_add(current)
    }

    /// The command this replica cannot execute because it does not hold
    /// the payload, if execution is waiting on one.
    pub const fn awaiting(&self) -> Option<CommandId> {
        self.awaiting
    }

    /// Propose one of the service's own commands and carry out what that
    /// produced.
    pub fn propose_service(
        &mut self,
        frame: &[u8],
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let effects = self.machine_mut().propose_service(frame);
        self.carry_out(effects, ballot)
    }

    /// Whether this replica is holding a command it knows by identity
    /// and not by content.
    pub fn wants_payloads(&self) -> bool {
        self.machine().wants_payloads()
    }

    /// How many commands this replica knows by identity and not by
    /// content, counted to the most one ask is for (task-d109).
    pub fn missing_payloads(&self) -> usize {
        self.machine().missing_payloads()
    }

    /// How many payload transfers a peer has answered this replica
    /// with.
    pub fn payloads_answered(&self) -> u64 {
        self.machine().payloads_answered()
    }

    /// How many payload requests this node's machine sent
    /// ([`Machine::payload_asks`]).
    pub fn payload_asks(&self) -> u64 {
        self.machine().payload_asks()
    }

    /// Send the voters, again, the proposals they have not voted on
    /// (task-d07), and the commit frontier (task-d09).
    pub fn resend_proposals(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        if let Some(crossing) = self.crossing.as_mut() {
            crossing.tick();
        }
        let effects = self
            .machine_mut()
            .resend_unvoted(coord_consensus::RESEND_PER_VOTER);
        self.carry_out(effects, ballot)
    }

    /// Ask `from` for the payloads this replica lacks.
    pub fn request_payloads(
        &mut self,
        from: coord_types::ids::ReplicaId,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let effects = self.machine_mut().request_payloads(from);
        self.carry_out(effects, ballot)
    }

    /// Ask the voters that promised this replica's campaign for the report
    /// pages that have not arrived (task-d28).
    pub fn request_report_pages(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let effects = self.machine_mut().request_report_pages();
        self.carry_out(effects, ballot)
    }

    /// End this replica's campaign's wait for the reports it hasn't read
    /// (task-d120): the runtime's bound passed.
    pub fn end_report_wait(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let effects = self.machine_mut().end_report_wait();
        self.carry_out(effects, ballot)
    }

    /// Ask `donor` for the commands it executed after this replica's
    /// frontier (task-d08).
    pub fn request_catch_up(
        &mut self,
        donor: coord_types::ids::ReplicaId,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let effects = self.machine_mut().request_catch_up(donor);
        self.carry_out(effects, ballot)
    }

    /// Answer `from`'s ask for what this node executed after `after`, at
    /// `ballot` (task-d08).
    ///
    /// An ask at or past this node's frontier is answered with no command
    /// and that frontier (#312 finding 3), so that the requester has
    /// evidence of a donor with nothing more rather than silence.
    ///
    /// Answered only to a voter of this configuration other than this
    /// one, at a ballot of this node's epoch, by a donor that has not
    /// itself stopped (`Machine::serves_catch_up_at`, task-d81): a page
    /// from anyone else would be dropped by the requester anyway. The page
    /// is tagged with the ballot asked at, which the requester checks
    /// against its own. What is served is what this node executed and
    /// holds durable rows for, no further than its own frontier.
    pub fn serve_catch_up(
        &mut self,
        from: coord_types::ids::ReplicaId,
        ballot: Ballot,
        after: coord_types::ids::ExecutionPosition,
    ) -> Outbound {
        let mut out = Outbound::default();
        let machine = self.machine();
        let identity = machine.identity();
        if from == identity.replica || !identity.voters.contains(&from) {
            self.unserved.sender += 1;
            return out;
        }
        if !machine.serves_catch_up_at(&ballot) {
            self.unserved.ballot += 1;
            return out;
        }
        if machine.halted().is_some() || machine.catch_up_divergence().is_some() {
            self.unserved.stopped += 1;
            return out;
        }
        let epoch = identity.epoch;
        let through = machine.executed_through();
        if after >= through {
            // Nothing past the ask: said, with this node's frontier and no
            // command (#312 finding 3). Silent, as before, it read the same
            // at the requester as an ask or a page lost, and a probe nobody
            // answered was taken for one nobody had more for.
            self.unserved.nothing_after += 1;
            out.peer.push((
                PeerId {
                    replica: from,
                    incarnation: coord_types::ids::ReplicaIncarnation::ZERO,
                },
                coord_consensus::ProtocolMessage::CatchUpPage {
                    ballot,
                    after,
                    through,
                    entries: Vec::new(),
                }
                .encode(),
            ));
            return out;
        }
        let started = std::time::Instant::now();
        let entries = match crate::catch_up::page(&self.applier, epoch, after, through) {
            Ok(entries) => entries,
            Err(why) => {
                let count = match why {
                    crate::catch_up::NoPage::OrderAbove => &mut self.unserved.order_above,
                    crate::catch_up::NoPage::Snapshot => &mut self.unserved.no_snapshot,
                    crate::catch_up::NoPage::FirstRow => &mut self.unserved.first_row,
                };
                *count += 1;
                return out;
            }
        };
        self.pages_served += 1;
        let page = coord_consensus::ProtocolMessage::CatchUpPage {
            ballot,
            after,
            through,
            entries,
        }
        .encode();
        let took = started.elapsed();
        self.serve_time.0 += took;
        self.serve_time.1 = self.serve_time.1.max(took);
        out.peer.push((
            PeerId {
                replica: from,
                incarnation: coord_types::ids::ReplicaIncarnation::ZERO,
            },
            page,
        ));
        out
    }

    /// Give the applier back; this node's boot ends where it stands
    /// (harnesses that end a boot at a chosen point and reopen its store).
    pub fn into_applier(self) -> Applier<P> {
        self.applier
    }

    /// The applier (watch hub, reader, store).
    pub const fn applier(&self) -> &Applier<P> {
        &self.applier
    }

    /// The applier, mutably.
    pub const fn applier_mut(&mut self) -> &mut Applier<P> {
        &mut self.applier
    }

    /// Sends waiting on a barrier that is not durable yet.
    pub fn held(&self) -> usize {
        self.outbox.held()
    }

    /// How many sends this node has ever had to hold back, and how many
    /// of those were evidence for the collector.
    ///
    /// A send that was described before its record landed and went out
    /// anyway is indistinguishable, afterwards, from one that waited: the
    /// bytes are the same and the peer received them either way. The
    /// difference only exists while the round is running, so it is
    /// counted while it is observable.
    ///
    /// The evidence count is the one an operator wants. A voter whose
    /// disk is slow holds its votes, and from the collector's side that
    /// is indistinguishable from a voter that is partitioned or gone;
    /// this is what tells the two apart.
    pub const fn held_at_least_once(&self) -> (u64, u64) {
        (self.withheld, self.withheld_evidence)
    }

    /// Feed one event and carry out everything it produced.
    ///
    /// `ballot` is the ballot the replica is at now: a held send whose
    /// context names an older one is dropped when it is finally released,
    /// because the state it described has been superseded.
    pub fn on_event(&mut self, event: Event, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let effects = self.machine_mut().step(event);
        self.carry_out(effects, ballot)
    }

    /// Carry out `effects`, and everything they lead to.
    fn carry_out(&mut self, effects: Vec<Effect>, ballot: &Ballot) -> Result<Outbound, DriveError> {
        self.check_frame()?;
        self.stamp_learned();
        let mut out = Outbound::default();
        let mut queue = effects;
        self.absorb_foreign(&mut queue)?;
        // A round releases what became durable, so one runs even with
        // nothing to carry out when the facts arrived outside a round.
        let mut release = core::mem::take(&mut self.unreleased);
        // A bound on rounds, not on work: every round must make progress
        // through storage, and a machine that answered its own storage
        // facts with more storage facts for ever would otherwise spin
        // here rather than be visible as a fault.
        for _ in 0..MAX_ROUNDS {
            if queue.is_empty() && !release {
                queue = self.settle_floor(ballot);
                if queue.is_empty() {
                    queue = self.settle_features(ballot, &mut out);
                }
                if queue.is_empty() {
                    queue = self.read_executed_rows();
                }
                if queue.is_empty() {
                    queue = self.read_older_rows();
                }
                if queue.is_empty() {
                    return Ok(out);
                }
                continue;
            }
            release = false;
            self.rounds += 1;
            self.stamp_learned();
            let (round, next) = self.one_round(queue, ballot)?;
            out.absorb(round);
            queue = next;
        }
        Err(DriveError::Engine(format!(
            "storage did not settle in {MAX_ROUNDS} rounds"
        )))
    }

    /// One pass over `effects`: returns what the runtime must do and the
    /// effects the storage facts of this pass produced.
    fn one_round(
        &mut self,
        effects: Vec<Effect>,
        ballot: &Ballot,
    ) -> Result<(Outbound, Vec<Effect>), DriveError> {
        let mut out = Outbound::default();
        let mut persisted = false;
        let mut refused = Vec::new();
        let mut next = Vec::new();
        for effect in effects {
            // A released result is the leader's release-gate output. It
            // is not a `SendWhenDurable` and rests on no barrier of its
            // own: the release rule has already decided it may be
            // disclosed, so it goes to the collector now.
            //
            // Evidence does *not* take this path, although it is also the
            // collector's. Evidence is a vote -- "I have this and I will
            // not forget it" -- and a vote that reaches the collector
            // before the record behind it is durable is a promise this
            // replica cannot honour after a crash. It goes through the
            // outbox with every other send, and becomes a frame only when
            // that send is released.
            if matches!(effect, Effect::Released(_))
                && let Some(frame) = frontend_frame(&effect, self.frontend)
            {
                out.frontend
                    .push(frame.map_err(|e| DriveError::Encode(format!("{e:?}")))?);
                continue;
            }
            match effect {
                Effect::Persist(batch) => {
                    // Everything a protocol machine asks to persist is a
                    // protocol transition: a ballot, a promise, a vote, a
                    // bound selection. None of them carries an
                    // application base or moves the execution frontier,
                    // and the execution redo is not one of them -- that
                    // comes from applying a command, which is where its
                    // position, revision and result are known.
                    let barrier_id = batch.barrier;
                    self.make_room(&batch, &mut next)?;
                    match self
                        .applier
                        .store_mut()
                        .submit(batch, TransitionKind::Protocol)
                    {
                        Ok(()) => persisted = true,
                        // The store is fenced at a promise above the ballot
                        // this is stamped with: the voter's promise did not
                        // become durable and it went back to the ballot it
                        // had, and the fence did not (`Voter::follow_machine`).
                        // The transition will never be durable here, which
                        // is what the fence says of the work it refuses from
                        // the queue, and it is said the same way: the
                        // barrier fails and the machine hears so. A refusal
                        // the voter expects is not a reason to stop serving.
                        // A leader does not serve on from here. Every batch
                        // it makes is stamped below the fence and refused
                        // the same way, so it would stop proposing while
                        // still leading, and neither it nor the voters that
                        // hold its links would campaign: the domain would
                        // stall. Ended instead, it restarts as a follower
                        // of its ballot and campaigns.
                        Err(Refused::Fenced)
                            if self.machine().leads() || self.rests_on_every_batch() =>
                        {
                            return Err(DriveError::Fenced(
                                "a transition this voter made while leading, or in a frame log"
                                    .into(),
                            ));
                        }
                        Err(Refused::Fenced) => {
                            self.fenced += 1;
                            refused.push(StorageEvent::Failed {
                                barrier_id,
                                error: StorageError::DefinitelyNotCommitted,
                            });
                        }
                        Err(e) => return Err(DriveError::Submit(e.to_string())),
                    }
                }
                Effect::SendWhenDurable {
                    context,
                    requires,
                    to,
                    frame,
                } => {
                    // Not sent here, even when nothing is required: the
                    // outbox is what checks the boot fence, and a send
                    // that skipped it would be the one send that could
                    // cross a crash.
                    self.outbox.publish(PendingSend {
                        context,
                        requires,
                        to,
                        frame,
                    });
                }
                Effect::ArmTimer { id, after_ticks } => out.arm.push((id, after_ticks)),
                Effect::CancelTimer { id } => out.cancel.push(id),
                Effect::ReadView(request) => out.views.push(request),
                Effect::RequestEntropy { request } => out.entropy.push(request),
                // An established result is the leader's own record that a
                // command is decided. The collector learns of it through
                // the release, which carries the response; publishing the
                // establishment too would disclose an outcome before the
                // release rule had admitted it.
                Effect::Established(result) => {
                    let command = result.command();
                    // Held with the group's results until the group is in
                    // the journal (task-d63), so the execution is durable
                    // here, and the machine may forget it in its turn
                    // (task-d90).
                    self.machine_mut()
                        .executions_durable_through(result.position());
                    if result.fast_path() {
                        self.established.fast += 1;
                    } else {
                        self.established.slow += 1;
                        let reason = self.machine_mut().take_missed_fast(&command);
                        self.fast_path.missed(reason);
                    }
                    self.release.released(&command, std::time::Instant::now());
                }
                Effect::Released(_) => unreachable!("routed to the collector above"),
                #[expect(
                    unreachable_patterns,
                    reason = "every variant is named above; this is the guard against a new one"
                )]
                other => {
                    return Err(DriveError::Submit(format!("unhandled effect {other:?}")));
                }
            }
        }

        for event in refused {
            self.outbox.observe(&event);
            next.extend(self.machine_mut().step(Event::Storage(event)));
        }
        // Lowered here, everything this round submitted: nothing comes
        // back for a queued batch on its own, so whatever was left queued
        // would never become durable unless something else was persisted
        // after it, and the vote it carried would never be released.
        //
        // Lowering in groups (task-d47), the round leaves it queued
        // instead, and the runtime's `Node::flush` lowers it with
        // whatever the events after this one queue.
        if persisted && (!self.grouped || self.flushing) {
            self.lower_queued(&mut next)?;
        }
        self.withheld += self.outbox.held() as u64;
        self.withheld_evidence += self.outbox.held_to(&self.frontend) as u64;
        // Whatever became durable in this round releases the sends that
        // were waiting on it -- including sends published in this very
        // round, which is why the release happens after the flush.
        for effect in self.outbox.release(ballot) {
            let Effect::SendWhenDurable { to, .. } = &effect else {
                unreachable!("the outbox releases only sends: {effect:?}");
            };
            // A frame for the collector is never also a peer's: it is
            // published to the trusted boundary and to nowhere else.
            if *to == self.frontend {
                let frame = frontend_frame(&effect, self.frontend)
                    .expect("a send to the frontend is a frontend frame")
                    .map_err(|e| DriveError::Encode(format!("{e:?}")))?;
                out.frontend.push(frame);
                continue;
            }
            let Effect::SendWhenDurable { to, frame, .. } = effect else {
                unreachable!("checked above")
            };
            out.peer.push((to, frame));
        }
        Ok((out, next))
    }

    /// Lower one group and hand what it made durable to the outbox and
    /// the machine; the machine's answers join `next`. How it lowers is
    /// `lowering`'s.
    fn lower_once(&mut self, next: &mut Vec<Effect>, lowering: Lowering) -> Result<(), DriveError> {
        let store = self.applier.store_mut();
        let mut outcome = Self::measured(
            self.recorder.as_deref(),
            Stage::Journal,
            || match lowering {
                Lowering::Lower => store.lower(),
                Lowering::Journal => store.journal(),
                Lowering::TakeBack => store.take_back(),
                Lowering::Await => store.finish_append(),
            },
        )
        .map_err(|e| DriveError::Engine(format!("{e:?}")))?;
        // Indeterminate is not "failed": the group's outcome is unknown,
        // and what settles it is the store's own record, read back by a
        // reconcile, never an assumption either way. It is settled here,
        // as the applier settles its own. Left for later, the store
        // refused every protocol batch after it as not ready, and the
        // only reconcile that ran was the applier's, when a command next
        // executed: on a replica whose next command waits on the very
        // votes that batch carried, never.
        if outcome.indeterminate {
            let settled = self
                .applier
                .store_mut()
                .reconcile()
                .map_err(|e| DriveError::Engine(format!("{e:?}")))?;
            outcome.events.extend(settled.events);
            outcome.indeterminate = settled.indeterminate;
        }
        // The machine takes the group's protocol events as one step, in
        // order, so a follower learns once the step (lever 2, step 1).
        let mut protocol = Vec::with_capacity(outcome.events.len());
        for event in outcome.events {
            // A staged execution group's batches are journaled with the
            // protocol's (task-d47); they are the applier's to complete,
            // and none of the machine's. One definitely not journaled is
            // a command reported applied that will not be.
            if event
                .barrier()
                .is_some_and(|barrier| coord_core::outbox::is_application(&barrier))
            {
                // What it made durable may release the group's results
                // (task-d63).
                self.applier.note_journaled(&event);
                if matches!(
                    event,
                    StorageEvent::Failed {
                        error: coord_core::event::StorageError::DefinitelyNotCommitted,
                        ..
                    }
                ) {
                    next.extend(self.machine_mut().step_storage(protocol));
                    return Err(DriveError::Engine(
                        "an execution group was definitely not journaled".into(),
                    ));
                }
                continue;
            }
            self.outbox.observe(&event);
            protocol.push(event);
        }
        if !protocol.is_empty() {
            let lost = self.frame_row_lost(&protocol);
            next.extend(self.machine_mut().step_storage(protocol));
            lost?;
        }
        // Still unknown after a reconcile: an engine failure, so it
        // cannot be mistaken for a clean round.
        if outcome.indeterminate {
            return Err(DriveError::Engine("group outcome indeterminate".into()));
        }
        Ok(())
    }

    /// Hand the storage facts the applier met about other batches to the
    /// outbox and the machine; the machine's answers join `next`.
    ///
    /// Applying a command lowers whatever the store had queued, and
    /// reconciling settles whatever was uncertain, the protocol's
    /// batches with the application's. The facts about those batches are
    /// this node's to deliver, and the sends they release go out with
    /// the next round.
    fn absorb_foreign(&mut self, next: &mut Vec<Effect>) -> Result<(), DriveError> {
        let foreign = self.applier.take_foreign();
        if foreign.is_empty() {
            return Ok(());
        }
        self.unreleased = true;
        for event in &foreign {
            self.outbox.observe(event);
        }
        let lost = self.frame_row_lost(&foreign);
        next.extend(self.machine_mut().step_storage(foreign));
        lost
    }

    /// In frame ballots a voter stops at the first batch that is definitely not
    /// in its journal, whoever's it is. Those after it rest on it, and none names
    /// it: the log row on the rows of the turn's other batches, and a Sync's
    /// label on the stores it counted. The store drops what is queued behind a
    /// failed one, so nothing gets there unless this voter goes on. The same holds by
    /// command until the rows of a frame log that it left are gone.
    fn frame_row_lost(&self, events: &[StorageEvent]) -> Result<(), DriveError> {
        let lost = |event: &StorageEvent| {
            matches!(
                event,
                StorageEvent::Failed {
                    error: StorageError::DefinitelyNotCommitted,
                    ..
                }
            )
        };
        if self.rests_on_every_batch() && events.iter().any(lost) {
            return Err(DriveError::Engine(
                "a batch of a voter in frame ballots was definitely not journaled".into(),
            ));
        }
        Ok(())
    }

    /// Lower what is queued until the store has room for `batch`.
    ///
    /// One step of a machine can ask for more batches than the queue
    /// holds. Installing a Sync writes a row per selected command and a
    /// new leader re-proposes each of them, and a selection names what
    /// every reporter still holds, which on a domain that has served for
    /// a while is far more than the queue's depth. Refused as full, the
    /// voter stopped -- the new leader, or the follower installing its
    /// Sync, exactly when the domain was electing one -- and it met the
    /// same selection when it came back. The queue drains by lowering,
    /// which the end of the round does anyway; it happens here as well,
    /// as often as the batch needs. A lowering that moves nothing leaves
    /// the refusal to `submit`, as before.
    fn make_room(
        &mut self,
        batch: &PersistBatch,
        next: &mut Vec<Effect>,
    ) -> Result<(), DriveError> {
        while !self.applier.store().has_room(batch) {
            let before = self.applier.store().queued();
            if before == 0 {
                break;
            }
            // With the journal's appends on the appender's thread
            // (task-d54), the room is made by lending the next group, as
            // a flush would: this thread waits for the append out, if one
            // is, and not for the next group's sync as well.
            if self.applier.store().journal_pipelined() {
                if self.applier.store().appending() {
                    self.lower_once(next, Lowering::Await)?;
                }
                // Executions' records held for the next acceptance's
                // group are what takes the room.
                self.applier.store_mut().request_append();
                self.lower_once(next, Lowering::Journal)?;
            } else {
                self.lower_once(next, Lowering::Lower)?;
            }
            if self.applier.store().queued() >= before {
                break;
            }
        }
        Ok(())
    }

    /// Apply every command whose turn has come, in order.
    ///
    /// Materialization is ordered and it is not optional: a command the
    /// replica has learned but not applied holds up every command after
    /// it, so this runs to exhaustion rather than a batch at a time. Each
    /// outcome goes back to the machine, which is how execution advances
    /// and how a result becomes releasable.
    ///
    /// Speculative execution (task-29) is the leader's separate path and
    /// is not driven here. Without it a result is released on the final
    /// path rather than the early one -- slower, never wrong -- which is
    /// the preview's behaviour and not the architecture's.
    pub fn execute(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        self.run_executions(ballot, false)
    }

    /// Apply the commands whose turn has come, as [`Node::execute`] does,
    /// but leave the last group staged: submitted, not lowered, and its
    /// results held (task-d47). A [`Node::flush`] then journals it with
    /// the protocol's batches in one append, and [`Node::finish`]
    /// materializes it and hands out its results.
    pub fn stage(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        self.run_executions(ballot, true)
    }

    /// Materialize the staged execution group, if there is one, and carry
    /// out what its commands led to (task-d47).
    pub fn finish(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        if !self.applier.in_group() {
            return Ok(Outbound::default());
        }
        let mut held = core::mem::take(&mut self.staged);
        self.close_group(&mut held, ballot)
    }

    fn run_executions(&mut self, ballot: &Ballot, stage: bool) -> Result<Outbound, DriveError> {
        let mut out = Outbound::default();
        // What the commands of an open group led to besides batches:
        // carried out once the group has materialized, never before
        // (task-d47).
        let mut held: Vec<Effect> = core::mem::take(&mut self.staged);
        loop {
            let Some(command) = self.machine().next_executable() else {
                if self.applier.in_group() {
                    if stage {
                        self.staged = held;
                        break;
                    }
                    // What the group led to may let more commands execute.
                    out.absorb(self.close_group(&mut held, ballot)?);
                    continue;
                }
                break;
            };
            // A decided nothing (task-d121) has no payload to wait for: it
            // executes as its canonical refusal.
            let nothing = self.machine().executes_as_nothing(&command);
            // A command whose turn has come but whose payload this
            // replica does not hold is not something to skip past: the
            // order is the whole of the guarantee, and going on would
            // apply a later command first.
            let payload = if nothing {
                None
            } else if let Some(payload) = self.machine().payload(&command) {
                Some(payload)
            } else {
                // Not something to skip past -- the order is the whole
                // of the guarantee -- and not a fault either. A replica
                // learns a command's identity from evidence and its
                // content from a submission or a peer, and the two can
                // arrive in either order; a command the leader proposed
                // out of its own scheduler has no submission coming at
                // all. So execution stops here, the command is named,
                // and the runtime asks for what it is missing.
                self.awaiting = Some(command);
                if self.applier.in_group() {
                    if stage {
                        self.staged = held;
                    } else {
                        out.absorb(self.close_group(&mut held, ballot)?);
                    }
                }
                return Ok(out);
            };
            self.awaiting = None;
            if self.applier.grouped() >= GROUP_COMMANDS {
                out.absorb(self.close_group(&mut held, ballot)?);
            }
            // The protocol's batches a runtime lowering in groups left
            // queued go first when they fill half the store's queue, so an
            // application batch is never refused as the queue is full.
            if self.grouped && self.applier.store().queued() >= GROUP_QUEUE_ROOM {
                out.absorb(self.close_group(&mut held, ballot)?);
                self.applier.store_mut().request_append();
                out.absorb(self.flush(ballot)?);
            }
            let grouping = self.grouped && self.applier.begin_group();
            let applier = &mut self.applier;
            let outcome =
                match Self::measured(self.recorder.as_deref(), Stage::Materialization, || {
                    match &payload {
                        Some(payload) => applier.apply(command, payload),
                        None => applier.apply_nothing(command),
                    }
                }) {
                    // The group and the protocol's queued batches leave no
                    // room for this command's batch: lower them, and apply
                    // the same command again (task-d47). Nothing of it was
                    // submitted.
                    Err(coord_storage::ApplyError::GroupFull) => {
                        out.absorb(self.close_group(&mut held, ballot)?);
                        self.applier.store_mut().request_append();
                        out.absorb(self.flush(ballot)?);
                        continue;
                    }
                    applied => applied.map_err(|e| Self::apply_error(&command, &e))?,
                };
            self.executed += 1;
            // What the apply's lowerings made durable for other batches
            // is delivered by `carry_out`, after the command's own
            // outcome. This order is an observation, not a mechanism.
            // `applied` depends on none of those facts, so taking the
            // outcome first is safe. Delivered before it, under load a
            // lagging voter's callers went unanswered
            // (`a_replica_that_falls_behind_...`: 18 of 24 runs four at a
            // time on four cores, against 3 of 16 on the base and 4 of 24
            // delivered here), and why is not established. The likeliest
            // loss is `Leader::applied`, which releases a result only
            // while leading and never retries a release it skipped; that
            // gap, and the base's 3 of 16, are open in the notes ("A
            // result the leader executed while not leading").
            //
            // Within a group the machine hears the outcome now, which is
            // what lets it name the next command, and what it answers is
            // held for the group (task-d47): its establishment until the
            // group is in the journal (task-d63), a send and everything
            // else until it has materialized. Where the domain activated
            // the release rule, a released result is not held: it goes
            // out now (task-d90, below). Nor is a batch.
            let mut effects = self.machine_mut().applied(command, &outcome)?;
            if grouping {
                // The batches go to the store in the order the machine
                // makes them, this command's own before them. Held with the
                // rest, one was journaled behind those of later steps
                // (#469 review):
                // - an adoption of a kept proposal, behind the marker of a
                //   newer ballot's Sync that had taken it back. The next
                //   report gave it as that ballot's acceptance.
                // - the marker of a Sync held behind the execution, behind
                //   the row of a newer promise. The marker's batch has the
                //   promise as it was before, so it took the newer one back.
                let (batches, rest) = split_batches(effects);
                effects = rest;
                if !batches.is_empty() {
                    out.absorb(self.carry_out(batches, ballot)?);
                }
            }
            if grouping && (self.release_at_execution || self.by_frame()) {
                Self::release_executed(&mut effects, &mut out, self.frontend, &self.release_held)?;
            }
            // A command held to its group's release is one no read may see
            // before then either.
            if self.release_held.remove(&command) {
                self.applier.withhold_group();
            }
            self.release.applied(&command, std::time::Instant::now());
            self.stamp_learned();
            // At a floor boundary the view is exactly the command's: the
            // apply returned once its batch was readable, and only a
            // command moves the frontier (task-d27). A retry answered from
            // the record carries its original position, behind the
            // frontier, and is no boundary. A group ends at the boundary,
            // so it too is read with nothing after it applied.
            let frontier = self.machine().executed_through();
            let boundary = self
                .floor
                .as_ref()
                .is_some_and(|floor| floor.due(outcome.position, frontier));
            if grouping {
                held.extend(effects);
                if boundary {
                    out.absorb(self.close_group_waiting(&mut held, ballot)?);
                }
            } else {
                out.absorb(self.carry_out(effects, ballot)?);
            }
            if boundary {
                out.absorb(self.floor_boundary(outcome.position, ballot)?);
            }
        }
        Ok(out)
    }

    /// Send the results `effects` releases to the collector now, and leave
    /// the rest (task-d90, design Section 4.5).
    ///
    /// A result is released once the leader has learned the command and
    /// every predecessor, and has executed it in memory, which is where
    /// this is called: its execution group's `JournalDurable` is no longer
    /// awaited. What the release rests on instead is recovery reproducing
    /// every decision and its inputs. Every vote that counts rests on a
    /// payload row durable at its voter (point 4), a voter forgets only
    /// what its journal holds (point 2, which is why the establishment
    /// still waits for the group), and no local fault becomes an outcome
    /// (point 3). Watch events, signatures and external calls still wait
    /// for the projection's commit, and a retry or a resolve at this node
    /// waits for the projection through the command's position.
    ///
    /// Only where the domain activated the rule
    /// ([`Node::set_release_at_execution`]), and never for a command in
    /// `held`, which this node held unexecuted when the rule was switched
    /// on: its result waits for its group, as it would have.
    fn release_executed(
        effects: &mut Vec<Effect>,
        out: &mut Outbound,
        frontend: PeerId,
        held: &std::collections::BTreeSet<CommandId>,
    ) -> Result<(), DriveError> {
        let mut rest = Vec::with_capacity(effects.len());
        for effect in effects.drain(..) {
            match (&effect, frontend_frame(&effect, frontend)) {
                (Effect::Released(released), Some(frame))
                    if !held.contains(&released.established().command()) =>
                {
                    out.frontend
                        .push(frame.map_err(|e| DriveError::Encode(format!("{e:?}")))?);
                }
                _ => rest.push(effect),
            }
        }
        *effects = rest;
        Ok(())
    }

    /// Close the open execution group and carry out what its commands led
    /// to once it has materialized (task-d47).
    ///
    /// On a pipelined store (task-d52) the group is journaled and its
    /// projection commit handed to the materializer. Its results and
    /// establishments are held until it is in the journal, and go out
    /// then (task-d63): a voter forgets only executions its journal holds
    /// (task-d90, point 2). Where the domain activated the release rule,
    /// its results have gone out already, as each command executed
    /// ([`Node::release_executed`]). The batches it led to went to the
    /// store as each command executed. Everything else it led to is held
    /// until the projection has committed through it ([`Node::settle`]). Execution
    /// goes on meanwhile, planning over the groups in flight. Past
    /// `PIPELINE_RECORDS` or `PIPELINE_BYTES` owed it waits for the commit
    /// out.
    fn close_group(
        &mut self,
        held: &mut Vec<Effect>,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        self.stamp_closed(held);
        if !self.applier.pipelined() {
            return self.close_group_waiting(held, ballot);
        }
        let applier = &mut self.applier;
        let position = Self::measured(self.recorder.as_deref(), Stage::Journal, || {
            applier.hand_off_group()
        })
        .map_err(Self::group_error)?;
        let effects = core::mem::take(held);
        let mut out = match position {
            Some(position) => {
                let (results, rest) = split_results(effects);
                // What the group led to beyond its results goes out once
                // its commit is back, so that commit is not held for a
                // larger one (task-d86).
                if !rest.is_empty() {
                    self.applier.store_mut().request_projection_commit();
                }
                self.owed.hand_off(position, results, rest);
                Outbound::default()
            }
            None if self.owed.groups() == 0 => self.carry_out(effects, ballot)?,
            // Nothing of its own in flight, but what it led to still comes
            // after what the groups before it led to. Its results wait
            // with that group's, or go now if that group's have gone.
            None => {
                let (results, rest) = split_results(effects);
                if !rest.is_empty() {
                    self.applier.store_mut().request_projection_commit();
                }
                let now = self.owed.follow(results, rest);
                if now.is_empty() {
                    Outbound::default()
                } else {
                    self.carry_out(now, ballot)?
                }
            }
        };
        out.absorb(self.release_through_settled(ballot)?);
        out.absorb(self.release_journaled(ballot)?);
        while self.projection_behind() {
            let applier = &mut self.applier;
            let (through, taken) =
                Self::measured(self.recorder.as_deref(), Stage::Materialization, || {
                    applier.await_commit()
                })
                .map_err(Self::group_error)?;
            out.absorb(self.release_through(through, ballot)?);
            // The projection refuses its commits. Every group is waited
            // for, which fails if they do not materialize.
            if taken == 0 {
                out.absorb(self.drain(ballot)?);
                break;
            }
        }
        Ok(out)
    }

    /// Whether the projection is owed more than execution goes on over.
    fn projection_behind(&self) -> bool {
        let store = self.applier.store();
        store.unmaterialized() > PIPELINE_RECORDS || store.unmaterialized_bytes() > PIPELINE_BYTES
    }

    /// Take back what a pipelined store's materializer has committed and
    /// carry out what the groups it completed led to (task-d52).
    ///
    /// The runtime calls this when the materializer says a commit has
    /// finished, and a flush calls it too. A send or a watch event of a
    /// group goes out here and never before the projection has committed
    /// the group: the same rule as a group materialized on this thread,
    /// kept across the hand-off.
    ///
    /// A group's results go out earlier, once the group is in the journal
    /// (task-d63, design Section 4.5): from here, from a flush that
    /// journaled it, or when it is handed off.
    ///
    /// A journal append out on the appender's thread (task-d54) is taken
    /// back here as well, once it has finished: what it made durable
    /// releases the sends that waited on it, the results of the groups it
    /// journaled, and its facts go to the machine. What was queued meanwhile is not lent here: the runtime's
    /// next flush lends it, once the events that arrived during the sync
    /// have been taken in, so the group holds all of them -- as a sync on
    /// this thread left them all to the flush after it.
    pub fn settle(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let mut out = Outbound::default();
        if self.applier.store().appending() {
            let mut next = Vec::new();
            self.lower_once(&mut next, Lowering::TakeBack)?;
            self.unreleased = true;
            out.absorb(self.carry_out(next, ballot)?);
        }
        if self.applier.pipelined() {
            out.absorb(self.release_through_settled(ballot)?);
            out.absorb(self.release_journaled(ballot)?);
        }
        out.absorb(self.announce_frontier(ballot)?);
        Ok(out)
    }

    /// Flush, then wait on this thread until no journal append is out
    /// (task-d54): each append out is taken back, what it made durable is
    /// carried out, and what that queued is flushed in turn. What was
    /// queued when this was called is journaled when it returns, as a
    /// flush that appends on this thread leaves it, unless a lowering
    /// moved nothing.
    ///
    /// For a caller about to act on what the journal holds rather than on
    /// what it will: a fence tests what is queued against the frontier
    /// the journal reaches, and a group out is in no frontier until it is
    /// taken back.
    pub fn flush_journaled(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        // Executions held for a larger append are queued too.
        self.applier.store_mut().request_append();
        let mut out = self.flush(ballot)?;
        while self.applier.store().appending() {
            let mut next = Vec::new();
            self.lower_once(&mut next, Lowering::Await)?;
            self.unreleased = true;
            out.absorb(self.carry_out(next, ballot)?);
            self.applier.store_mut().request_append();
            out.absorb(self.flush(ballot)?);
        }
        if self.applier.pipelined() {
            out.absorb(self.release_journaled(ballot)?);
        }
        Ok(out)
    }

    /// Wait for every group handed off to materialize, and carry out what
    /// they led to (task-d52).
    pub fn drain(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        if !self.applier.pipelined() {
            return Ok(Outbound::default());
        }
        let applier = &mut self.applier;
        let through = Self::measured(self.recorder.as_deref(), Stage::Materialization, || {
            applier.drain()
        })
        .map_err(Self::group_error)?;
        self.release_through(through, ballot)
    }

    /// Groups handed off whose results are still held (task-d52).
    pub fn awaiting_materialization(&self) -> usize {
        self.owed.groups()
    }

    fn release_through_settled(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let through = self.applier.settle().map_err(Self::group_error)?;
        self.release_through(through, ballot)
    }

    /// Release the results of the groups handed off that are now in the
    /// journal, oldest first (task-d63). What else they led to still waits
    /// for their projection commit.
    fn release_journaled(&mut self, ballot: &Ballot) -> Result<Outbound, DriveError> {
        let Some(through) = self.applier.journaled_through() else {
            return Ok(Outbound::default());
        };
        let effects = self.owed.journaled(through);
        if effects.is_empty() {
            return Ok(Outbound::default());
        }
        self.carry_out(effects, ballot)
    }

    /// Carry out what the groups handed off through `through` led to, in
    /// the order they were handed off: their results first, where they
    /// are still held, since a committed group is in the journal.
    fn release_through(
        &mut self,
        through: ExecutionPosition,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let effects = self.owed.committed(through);
        // Run even with nothing released: the materializer's facts about
        // the protocol's batches are this node's to deliver.
        self.carry_out(effects, ballot)
    }

    fn group_error(e: coord_storage::ApplyError) -> DriveError {
        match e {
            // Its commands were reported applied and their results are
            // held here, unreleased. The journal is the record, so the
            // replica restarts from it rather than plan them again.
            coord_storage::ApplyError::GroupLost => {
                DriveError::Engine("an execution group was definitely not journaled".into())
            }
            coord_storage::ApplyError::AfterGroupLost => {
                DriveError::Engine("the applier was used after an execution group was lost".into())
            }
            other => DriveError::Engine(format!("{other:?}")),
        }
    }

    /// Lower the open execution group until it has materialized, then
    /// carry out what its commands led to (task-d47). On a pipelined
    /// store what the groups in flight before it led to is carried out
    /// first.
    fn close_group_waiting(
        &mut self,
        held: &mut Vec<Effect>,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        self.stamp_closed(held);
        let applier = &mut self.applier;
        Self::measured(self.recorder.as_deref(), Stage::Journal, || {
            applier.finish_group()
        })
        .map_err(Self::group_error)?;
        let mut out = Outbound::default();
        if self.owed.groups() > 0 {
            let through = self.applier.drain().map_err(Self::group_error)?;
            out.absorb(self.release_through(through, ballot)?);
        }
        let effects = core::mem::take(held);
        out.absorb(self.carry_out(effects, ballot)?);
        Ok(out)
    }

    /// The group whose commands established `held` closes now (task-d62).
    fn stamp_closed(&mut self, held: &[Effect]) {
        let now = std::time::Instant::now();
        for effect in held {
            if let Effect::Established(result) = effect {
                self.release.closed(&result.command(), now);
            }
        }
    }

    /// The driver's account of an apply that failed.
    fn apply_error(command: &CommandId, e: &coord_storage::ApplyError) -> DriveError {
        // A committed command has to be applied at its position,
        // so a refused apply cannot be failed and forgotten the
        // way a protocol transition is. Nothing but a promise at
        // or above the fence moves it, and this voter does not
        // make one on its own; a restart does.
        if matches!(e, coord_storage::ApplyError::Engine(engine) if coord_storage::materialize::is_fenced(engine))
        {
            let id: String = command.0.0[..4]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            DriveError::Fenced(format!("the apply of command {id}"))
        } else {
            DriveError::Engine(format!("{e:?}"))
        }
    }

    /// Storage facts the runtime observed outside a round (a reconcile, a
    /// late completion), fed back the same way.
    pub fn on_storage(
        &mut self,
        event: StorageEvent,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        self.outbox.observe(&event);
        let effects = self.machine_mut().step(Event::Storage(event));
        self.carry_out(effects, ballot)
    }

    /// Hand the batches a fence refused to whoever made them (#349
    /// follow-up).
    ///
    /// The protocol's go to the machine, as any storage fact does. An
    /// execution group's are the applier's, never the machine's: a batch
    /// of one definitely not journaled is a command reported applied that
    /// will not be, met here as [`Node::lower_once`] meets it on a
    /// lowering. The applier is told ([`Applier::note_journaled`]), so it
    /// refuses every later use, and the node stops; the replica restarts
    /// from its journal. Handed to the machine instead, the refusal named
    /// a barrier it never made, the applier kept the group as still to be
    /// journaled, and the voter served on over executions no batch of
    /// its would hold.
    ///
    /// `Voter::fence` journals what is queued before it fences, so this
    /// is not expected to find one: only what a lowering left queued
    /// (an uncertain head) can be refused here. The machine hears the
    /// protocol's refusals before the node stops.
    pub fn on_fence_refused(
        &mut self,
        refused: Vec<StorageEvent>,
        ballot: &Ballot,
    ) -> Result<Outbound, DriveError> {
        let (application, protocol): (Vec<_>, Vec<_>) = refused.into_iter().partition(|event| {
            event
                .barrier()
                .is_some_and(|barrier| coord_core::outbox::is_application(&barrier))
        });
        let mut out = Outbound::default();
        for event in protocol {
            out.absorb(self.on_storage(event, ballot)?);
        }
        if application.is_empty() {
            return Ok(out);
        }
        for event in &application {
            self.applier.note_journaled(event);
        }
        Err(DriveError::Engine(
            "the fence refused an execution group's batch: it was definitely not journaled".into(),
        ))
    }

    /// Sends the outbox dropped rather than transmitted, and why.
    ///
    /// A dropped send is not a silent loss: it is a frame the protocol
    /// prepared under a boot or a ballot that no longer holds, and the
    /// count of them is how an operator sees a replica that is being
    /// fenced rather than one that is merely quiet.
    pub fn dropped(&mut self) -> Vec<(PendingSend, coord_core::outbox::ReleaseError)> {
        self.outbox.take_dropped()
    }
}

/// How many times storage facts may produce further effects within one
/// event before the driver calls it a fault.
const MAX_ROUNDS: usize = 32;

/// A group's results -- its releases, and the leader's record that each
/// was established -- apart from everything else it led to, each in its
/// order (task-d63).
fn split_results(effects: Vec<Effect>) -> (Vec<Effect>, Vec<Effect>) {
    effects
        .into_iter()
        .partition(|effect| matches!(effect, Effect::Released(_) | Effect::Established(_)))
}

/// The batches among what an execution led to, apart from everything else,
/// each in its order.
fn split_batches(effects: Vec<Effect>) -> (Vec<Effect>, Vec<Effect>) {
    effects
        .into_iter()
        .partition(|effect| matches!(effect, Effect::Persist(_)))
}

/// The batch that journals a floor's rows under its own barrier, and,
/// for this voter's own promise, the sends to its peers that wait on it.
fn floor_effects(
    floor: &mut crate::floor::Floor,
    updates: Vec<coord_core::effect::StoreUpdate>,
    readiness: Option<Vec<u8>>,
    ballot: &Ballot,
) -> Vec<Effect> {
    let barrier = floor.barrier();
    let mut effects = vec![Effect::Persist(PersistBatch {
        barrier,
        base: None,
        updates,
    })];
    if let Some(readiness) = readiness {
        let (incarnation, boot_id) = floor.stamp();
        let context = coord_core::effect::EffectContext {
            domain: floor.origin().domain,
            replica_incarnation: incarnation,
            boot_id,
            configuration: floor.voters().epoch(),
            ballot: *ballot,
            required_journal_seq: coord_types::ids::LocalJournalSeq::ZERO,
        };
        let frame = coord_consensus::ProtocolMessage::FloorReadiness { readiness }.encode();
        for peer in floor.peers() {
            effects.push(Effect::SendWhenDurable {
                context,
                requires: vec![barrier],
                to: PeerId {
                    replica: peer,
                    incarnation: coord_types::ids::ReplicaIncarnation::ZERO,
                },
                frame: frame.clone(),
            });
        }
    }
    effects
}

/// How [`Node::lower_once`] lowers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lowering {
    /// Journal and materialize ([`Persistence::lower`]).
    Lower,
    /// Journal only ([`Persistence::journal`], task-d47).
    Journal,
    /// Take back a journal append that has finished, and lend nothing
    /// ([`Persistence::take_back`], task-d54).
    TakeBack,
    /// Wait for the journal append out, take it back, and lend nothing
    /// ([`Persistence::finish_append`], task-d54).
    Await,
}

/// The store this node durably recorded for `voter` under `incarnation`
/// (task-d121, C1), read by the row's key.
fn durable_peer_store<P: Persistence>(
    applier: &Applier<P>,
    voter: &coord_types::ids::ReplicaId,
    incarnation: coord_types::ids::ReplicaIncarnation,
) -> Result<Option<coord_types::ids::StoreInstanceId>, String> {
    let gated = applier
        .store()
        .reader()
        .snapshot()
        .map_err(|e| format!("the peer store row cannot be read: {e:?}"))?;
    coord_checkpoint::peer_store::read_peer_store(gated.view(), voter, incarnation)
        .map(|row| row.map(|row| row.store))
        .map_err(|e| format!("the peer store row cannot be read: {e:?}"))
}
