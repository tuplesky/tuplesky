//! A voter on its way from per-command ballots to a frame ballot (TIP-0003,
//! Section 7).
//!
//! Until the step the store is the per-command voter's, so that voter goes on:
//! it promises, serves catch-up and answers for what it executed. A [`Crossing`]
//! stands beside it, takes what brings it to the frame ballot that the voter
//! promised, and gives nothing to write. When it has taken the step
//! ([`Crossing::arrived`]) it goes over to it ([`Crossing::over`]): the voter's
//! rows that no frame ballot reads go after the step in the journal. If the voter
//! promises another ballot, or executes more, the crossing is dropped and nothing
//! happened.
use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use coord_core::effect::Effect;
use coord_core::outbox::BarrierAllocator;
use coord_types::ids::{Ballot, ExecutionPosition, ReplicaId, ReplicaIncarnation};

use super::machine::{Limits, Machine, NotAVoter};
use super::replica::{Replica, domain};
use super::wire::LogEntry;
use crate::follower::{Follower, FrameStep};
use crate::messages::ProtocolMessage;
use crate::recovery::CountedStore;

/// The frame machine of a voter that hasn't taken the step yet.
#[derive(Debug)]
pub struct Crossing {
    replica: Box<Replica>,
    executed: ExecutionPosition,
}

impl Crossing {
    /// Begins `step`, which the follower gave. `past` is what it executed after
    /// [`FrameStep::start`], in order. A first frame ballot is bound at once.
    pub fn new(
        follower: &Follower,
        limits: Limits,
        step: FrameStep,
        past: Vec<LogEntry>,
    ) -> Result<Self, NotAVoter> {
        let executed = follower.executed_through();
        let count = past.len();
        let reached = step.start().get().checked_add(count as u64);
        let ballots = follower.ballots();
        if reached != Some(executed.get())
            || follower.promising() != step.ballot()
            || follower.catching_up()
        {
            return Err(NotAVoter::State);
        }
        let config = follower.as_replica(step.start(), limits);
        let (boot, config) = config.ok_or(NotAVoter::State)?;
        let incarnation = config.identity.incarnation;
        // The rows of a log that it left, if it came from another frame ballot.
        let rows = follower.parked_rows();
        let machine = Machine::cross(
            domain(&config),
            ballots.synced(),
            step.ballot(),
            past,
            rows,
            [],
        )?;
        let mut replica = Box::new(Replica::over(config, machine, count)?);
        // It allocates no barrier with this one: it has nothing to write yet.
        replica.boot_with(boot, BarrierAllocator::new(incarnation, boot));
        let machine = replica.machine_mut();
        match step {
            FrameStep::First {
                source,
                entries,
                counted,
                ..
            } => {
                if !machine.bind_first(source, entries, counted) {
                    return Err(NotAVoter::State);
                }
            }
            FrameStep::Follow { reports, .. } => {
                machine.stand();
                for (from, incarnation, report) in reports {
                    replica.hear(from, incarnation, ProtocolMessage::FrameLog(report));
                }
            }
            FrameStep::Install {
                ballot, from, sync, ..
            } => replica.hear(ballot.leader, from, ProtocolMessage::FrameLog(sync)),
        }
        replica.follow_label();
        Ok(Crossing { replica, executed })
    }

    /// Whether the voter is still the one that it began with. If not it is dropped.
    /// A voter whose campaign ended takes pages again, and the step would lose what
    /// they are to be compared with.
    pub fn stands(&self, follower: &Follower) -> bool {
        self.replica.promised() == follower.promising()
            && self.executed == follower.executed_through()
            && !follower.catching_up()
            && self.replica.stopped().is_none()
    }

    /// The Sync that it is fetching the log of ([`Replica::held_sync`]).
    pub fn held_sync(&self) -> Option<(Ballot, &BTreeMap<ReplicaId, CountedStore>)> {
        self.replica.held_sync()
    }

    /// Whether a message is for it and not for the voter: what brings it to its ballot.
    /// The Sync of a newer one is the voter's, which may have heard of no campaign,
    /// and so is who asks for the log that the voter left.
    pub fn takes(&self, message: &ProtocolMessage) -> bool {
        match message {
            ProtocolMessage::FrameLog(said) => self.replica.machine().is_of_the_crossing(said),
            _ => false,
        }
    }

    /// What another voter says.
    pub fn hear(
        &mut self,
        from: ReplicaId,
        incarnation: ReplicaIncarnation,
        message: ProtocolMessage,
    ) {
        self.replica.hear(from, incarnation, message);
    }

    /// Says again what seems lost.
    pub fn tick(&mut self) {
        self.replica.tick();
    }

    /// What it asks the others. Not after the step: that says it with its batches.
    pub fn sends(&mut self) -> Vec<Effect> {
        if self.arrived() {
            return Vec::new();
        }
        self.replica.sends()
    }

    /// Whether it took the step.
    pub fn arrived(&self) -> bool {
        !self.replica.machine().is_crossing()
    }

    /// The voter from the step on. The next [`Replica::cut`] has the step.
    ///
    /// # Errors
    ///
    /// It gives the follower back if it can't go over: it hasn't arrived, or no
    /// longer [`Crossing::stands`].
    pub fn over(self, follower: Box<Follower>) -> Result<Box<Replica>, Box<Follower>> {
        if !self.arrived() || !self.stands(&follower) {
            return Err(follower);
        }
        let left = follower.unexecuted_rows();
        let executed = follower.executed_commands();
        let state = follower.into_recovered();
        let mut replica = self.replica;
        if let (Some(boot), Some(alloc)) = (state.boot, state.alloc) {
            replica.boot_with(boot, alloc);
        }
        replica.remember(executed);
        replica.drop_unexecuted(left);
        Ok(replica)
    }
}
