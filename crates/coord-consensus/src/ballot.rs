//! Durable promises under a configuration identity (task-20; design
//! Sections 4.1, 4.7-4.8, 5.1, 18.1; prototype `handleNewLeader`,
//! `MNewLeaderAckN.Cballot`).
//!
//! A promise is a vote-producing transition: the replica persists the new
//! promise row first and publishes its reply through the logical outbox
//! requiring that row *and* every batch submitted before the cut, so the
//! reply summarizes complete durable state. While a promise is in flight
//! no lower or equal ballot is admitted, and once durable the promised
//! ballot only grows. After a restart the promise is recovered from the row
//! and an old `NewLeader` cannot lower it.
//!
//! Guards that never vote: an epoch other than the configuration's, a
//! sender that is not a voter of the epoch, a ballot whose leader is not
//! the sender, and a replica whose role is not `Voter`.
use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use coord_core::effect::{
    BarrierId, BootId, Effect, EffectContext, PeerId, PersistBatch, StoreUpdate,
};
use coord_core::event::StorageEvent;
use coord_core::outbox::{BarrierAllocator, PendingSend};
use coord_types::ids::{
    Ballot, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition, LocalJournalSeq, ReplicaId,
    ReplicaIncarnation, StoreInstanceId,
};
use serde::{Deserialize, Serialize};

use crate::handoff::Transition;
use crate::messages::ProtocolMessage;
use crate::rows::{PromiseRecordV1, SealRecordV1, promise_update, seal_update};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// The role a replica holds in a configuration epoch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReplicaRole {
    /// Votes and may lead.
    Voter,
    /// Replicates established history; never votes.
    Observer,
    /// Catching up toward a role; never votes.
    Learner,
}

/// What this replica is in this epoch: the identity every vote binds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigurationIdentity {
    /// Cluster.
    pub cluster: ClusterId,
    /// Domain.
    pub domain: DomainId,
    /// Configuration epoch (exact voters).
    pub epoch: ConfigurationEpoch,
    /// Voters of the epoch.
    pub voters: BTreeSet<ReplicaId>,
    /// This replica.
    pub replica: ReplicaId,
    /// This replica's incarnation.
    pub incarnation: ReplicaIncarnation,
    /// This replica's store, the random identity `init` pinned beside the
    /// genesis digest (task-d121). Its promises and reports carry it, so a
    /// peer can tell this store from one initialized again under the same
    /// replica and incarnation.
    pub store: StoreInstanceId,
    /// This replica's role.
    pub role: ReplicaRole,
}

/// Why a `NewLeader` produced no vote.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PromiseRejection {
    /// The ballot's epoch is not this configuration.
    WrongEpoch {
        /// Configured epoch.
        expected: ConfigurationEpoch,
        /// Epoch received.
        got: ConfigurationEpoch,
    },
    /// The sender is not a voter of the epoch.
    NotAVoter {
        /// Sender.
        from: ReplicaId,
    },
    /// The ballot names a leader other than the sender.
    LeaderMismatch {
        /// Ballot leader.
        leader: ReplicaId,
        /// Sender.
        from: ReplicaId,
    },
    /// This replica does not vote in this epoch.
    NotVoting {
        /// Role.
        role: ReplicaRole,
    },
    /// The ballot is not higher than the promised (or in-flight) ballot.
    NotHigher {
        /// The ballot that bounds it.
        promised: Ballot,
    },
    /// This configuration is sealed. Ordinary voting is over for every
    /// ballot of it, including ones nobody has proposed yet, and the
    /// recorded transition is what has to be finished. A higher ballot
    /// is not an exception to a seal -- it is exactly what a seal is
    /// for (task-55).
    Sealed {
        /// The transition this replica sealed for.
        transition: Transition,
    },
    /// The candidate is more than a table behind what this replica
    /// executed (task-d10). A leader that far behind wins and then cannot
    /// serve: what it lacks was executed and retired by the voters that
    /// would have to send it, and a leader asks nobody for payloads. The
    /// refusal is sent back naming `own`, and the candidate does not
    /// campaign again until it has executed past it.
    CandidateBehind {
        /// What the candidate said it executed.
        candidate: ExecutionPosition,
        /// What this replica executed.
        own: ExecutionPosition,
    },
}

/// Why a seal was not written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SealRejection {
    /// The transition leaves another configuration than this one.
    WrongEpoch {
        /// Configured epoch.
        expected: ConfigurationEpoch,
        /// The transition's.
        got: ConfigurationEpoch,
    },
    /// This replica does not vote in this epoch, so it fences nothing.
    NotVoting {
        /// Role.
        role: ReplicaRole,
    },
    /// This replica is already sealed for another transition. A seal is
    /// irreversible and the recorded transition is the one that must be
    /// finished; a competing initiator does not get a second one.
    AlreadySealed {
        /// The transition it sealed for.
        held: Transition,
    },
}

/// A promise persisted but not yet durable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromiseInFlight {
    /// Ballot being promised.
    pub ballot: Ballot,
    /// Barrier of the promise row.
    pub barrier: BarrierId,
    /// Candidate (at its authenticated incarnation) the reply goes to.
    pub to: PeerId,
}

/// Why a synchronization was not recorded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncRejection {
    /// The ballot's epoch is not this configuration.
    WrongEpoch {
        /// Configured epoch.
        expected: ConfigurationEpoch,
        /// Epoch received.
        got: ConfigurationEpoch,
    },
    /// The ballot precedes the highest synchronized ballot (a delayed
    /// Sync of an older ballot): the record never regresses.
    Regression {
        /// Highest synchronized ballot.
        synced: Ballot,
        /// Ballot received.
        got: Ballot,
    },
}

/// The effects of accepting a `NewLeader`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromiseEffects {
    /// Persist the promise row.
    pub persist: Effect,
    /// The reply, to publish on the logical outbox; it requires the promise
    /// row and every batch submitted before the cut.
    pub reply: PendingSend,
}

/// What a storage event did to the promise state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromiseOutcome {
    /// The promise is durable: the promised ballot advanced.
    Promised(Ballot),
    /// The promise row failed; the earlier promise stands.
    Failed(Ballot),
    /// The seal row is durable: ordinary voting is over here.
    Sealed(Transition),
    /// The seal row failed. This replica is *not* sealed and says so;
    /// the initiator may ask again. It is not evidence that the
    /// transition was cancelled, and nothing here turns it into any
    /// (task-55).
    SealFailed(Transition),
}

/// The effects of sealing.
#[derive(Clone, Debug)]
pub struct SealEffects {
    /// Persist the seal row.
    pub persist: Effect,
    /// The seal report, to publish on the logical outbox. Like a
    /// promise reply it requires the row *and* every batch submitted
    /// before the cut, so what it reports is complete durable state:
    /// work this replica learned immediately before sealing is inside
    /// it even if the response is delayed.
    pub report: PendingSend,
}

/// The promise state of one replica in one epoch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct BallotState {
    identity: ConfigurationIdentity,
    promised: Ballot,
    synced: Ballot,
    /// Every promise persisted and not yet durable, in ascending ballot
    /// order. Each completes independently: a durable row advances the
    /// promise to its ballot (if higher), a failed row is forgotten while
    /// the others stay tracked, so no accepted promise is ever lost.
    in_flight: Vec<PromiseInFlight>,
    elections: u64,
    /// The durable seal, once it exists. Nothing in this type clears it.
    sealed: Option<SealRecordV1>,
    /// Every seal row persisted and not yet durable, with its barrier.
    /// Retries of one transition are kept side by side like promises in
    /// flight rather than replacing each other: each row is the same
    /// record, whichever lands first seals the replica, and a later
    /// failure of another copy can neither hide that nor undo it.
    sealing: Vec<(BarrierId, SealRecordV1)>,
    /// The highest ballot this replica refused as behind (task-d10).
    /// Its candidate promised itself that ballot and hears nothing below
    /// it, so the next ballot this replica campaigns for has to be above
    /// it, or the refused candidate could never follow the domain it has
    /// to catch up from. Not durable: after a restart only the ballots
    /// seen since count.
    outranked: Option<Ballot>,
}

/// The effect that writes one row behind `barrier`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Effect::Persist(batch) && batch.barrier == barrier && batch.base is None
            && batch.updates@ == seq![update],
))]
fn persist(barrier: BarrierId, update: StoreUpdate) -> Effect {
    Effect::Persist(PersistBatch {
        barrier,
        base: None,
        updates: alloc::vec![update],
    })
}

/// `outstanding`, and then `barrier`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == outstanding@.push(barrier)))]
fn with_barrier(outstanding: &[BarrierId], barrier: BarrierId) -> Vec<BarrierId> {
    let mut requires = Vec::with_capacity(outstanding.len().saturating_add(1));
    requires.extend_from_slice(outstanding);
    requires.push(barrier);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(requires@ =~= outstanding@.push(barrier));
    }
    requires
}

/// Whether `ballot` is a later ballot of the epoch than `than`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == higher(*ballot, *than)))]
fn is_higher(ballot: &Ballot, than: &Ballot) -> bool {
    matches!(
        ballot.compare_same_epoch(than),
        Some(core::cmp::Ordering::Greater)
    )
}

/// The reply that promises what `record` says.
fn promise_frame(identity: &ConfigurationIdentity, record: &PromiseRecordV1) -> Vec<u8> {
    ProtocolMessage::Promise {
        ballot: record.promised,
        synced: record.synced,
        replica: identity.replica,
        store: identity.store,
    }
    .encode()
}

/// What binds the decisions below to the barriers, the row codecs and the
/// frames, which Verus does not read.
impl BallotState {
    /// Seal this configuration for `transition`.
    ///
    /// The row is persisted and the report published through the
    /// logical outbox requiring it and `outstanding`, exactly as a
    /// promise reply is: a seal that was reported before its own row
    /// was durable would let an initiator count a fence that a crash
    /// then removed, and a report built before the outstanding batches
    /// resolved would omit work this replica had already learned.
    ///
    /// Sealing again for the same transition is the same seal, which is
    /// what makes a retry after a lost report safe. Sealing for another
    /// one is refused: the recorded transition is the one that must be
    /// finished.
    ///
    /// `to` is the coordinator that asked, at its authenticated
    /// incarnation, so a stale incarnation of it never receives the
    /// report -- the same rule a promise reply follows.
    pub fn seal(
        &mut self,
        transition: Transition,
        to: PeerId,
        boot: BootId,
        alloc: &mut BarrierAllocator,
        outstanding: &[BarrierId],
    ) -> Result<SealEffects, SealRejection> {
        let epoch = self.identity.epoch;
        self.seal_with(
            transition,
            to,
            boot,
            outstanding,
            |record| {
                let barrier = alloc.allocate();
                Some((barrier, seal_update(epoch, record).ok()?))
            },
            |identity, record| {
                ProtocolMessage::Sealed {
                    transition: record.transition,
                    at: record.at,
                    replica: identity.replica,
                }
                .encode()
            },
        )
    }

    /// The reply refusing `ballot` to the candidate `to` as behind,
    /// naming what this replica executed through (task-d10). It needs no
    /// barrier: nothing was promised or written.
    pub fn refusal(
        &self,
        to: PeerId,
        ballot: Ballot,
        boot: BootId,
        executed: ExecutionPosition,
    ) -> PendingSend {
        PendingSend {
            context: self.context(boot, ballot, LocalJournalSeq::ZERO),
            requires: Vec::new(),
            to,
            frame: ProtocolMessage::PromiseRefused {
                ballot,
                replica: self.identity.replica,
                executed,
            }
            .encode(),
        }
    }

    /// The promise of `ballot` again, for the candidate `to` that asks for
    /// it once more (task-d33): this replica promised it and has not
    /// synchronized to it, so the Sync that answered the promise may have
    /// been lost, and the leader asks until this replica follows. The row
    /// is durable already, so the reply requires nothing. Not while a
    /// higher promise is in flight: that promise voids this one.
    pub fn promise_again(&self, to: PeerId, ballot: Ballot, boot: BootId) -> Option<PendingSend> {
        (self.stands_unsynced(ballot) && ballot.leader == to.replica).then(|| PendingSend {
            context: self.context(boot, ballot, LocalJournalSeq::ZERO),
            requires: Vec::new(),
            to,
            frame: promise_frame(
                &self.identity,
                &PromiseRecordV1 {
                    promised: ballot,
                    synced: self.synced,
                },
            ),
        })
    }

    /// Handle `NewLeader { ballot }` from the candidate `from` (its
    /// authenticated replica and incarnation, which the reply is addressed
    /// to so a stale incarnation of the candidate never receives it). On
    /// acceptance the promise row is persisted and the reply is published
    /// requiring it and `outstanding` (every barrier submitted before this
    /// cut and not yet complete).
    pub fn on_new_leader(
        &mut self,
        from: PeerId,
        ballot: Ballot,
        boot: BootId,
        alloc: &mut BarrierAllocator,
        outstanding: &[BarrierId],
    ) -> Result<PromiseEffects, PromiseRejection> {
        let epoch = self.identity.epoch;
        self.promise_with(
            from,
            ballot,
            boot,
            outstanding,
            |record| {
                let barrier = alloc.allocate();
                Some((barrier, promise_update(epoch, record).ok()?))
            },
            promise_frame,
        )
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BallotState {
    /// Recover from the durable promise row (`None` before any promise:
    /// the genesis ballot of the configuration is promised implicitly).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&identity.voters),
        ensures
            r@ == Promises::recovered(identity, genesis, durable, None),
            r@.inv(),
    ))]
    pub fn recover(
        identity: ConfigurationIdentity,
        genesis: Ballot,
        durable: Option<PromiseRecordV1>,
    ) -> Self {
        Self::recover_sealed(identity, genesis, durable, None)
    }

    /// Recover from the durable promise row and the durable seal row.
    ///
    /// A replica whose seal row is there comes back sealed, and that is
    /// the whole of "restart cannot resume old service": it is not a
    /// decision this type makes on recovery, it is a row it reads. The
    /// absence of the row means this replica has no seal -- never that
    /// the transition was cancelled, which is a quorum's fact and not
    /// one replica's (task-55).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&identity.voters),
        ensures
            r@ == Promises::recovered(identity, genesis, durable, seal),
            r@.inv(),
    ))]
    pub fn recover_sealed(
        identity: ConfigurationIdentity,
        genesis: Ballot,
        durable: Option<PromiseRecordV1>,
        seal: Option<SealRecordV1>,
    ) -> Self {
        let (promised, synced) = match durable {
            Some(r) => (r.promised, r.synced),
            None => (genesis, genesis),
        };
        BallotState {
            identity,
            promised,
            synced,
            in_flight: Vec::new(),
            elections: 0,
            sealed: seal,
            sealing: Vec::new(),
            outranked: None,
        }
    }

    /// The durable seal, if this replica has one.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (match self@.sealed {
            Some(record) => Some(&record),
            None => None,
        }),
    ))]
    pub const fn sealed(&self) -> Option<&SealRecordV1> {
        self.sealed.as_ref()
    }

    /// Whether the seal row is durable here.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (self@.sealed is Some)))]
    pub const fn is_sealed(&self) -> bool {
        self.sealed.is_some()
    }

    /// The transition this replica is sealed for or sealing for: the
    /// durable seal, or else a seal row still in flight.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (match self@.seal() {
            Some(record) => Some(record.transition),
            None => None,
        }),
    ))]
    pub fn seal_held(&self) -> Option<Transition> {
        let record = self.seal_record()?;
        Some(record.transition)
    }

    /// The seal of this replica: the durable one, or else the one whose
    /// rows are in flight, which all say the same.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.seal()))]
    fn seal_record(&self) -> Option<SealRecordV1> {
        if let Some(record) = self.sealed {
            Some(record)
        } else if self.sealing.is_empty() {
            None
        } else {
            Some(self.sealing[0].1)
        }
    }

    /// Whether ordinary voting is over here: the seal is durable, or a
    /// seal row is in flight.
    ///
    /// The fence starts at the cut, not at durability. The seal report
    /// was built over the batches outstanding when the seal was asked
    /// for, so a vote cast after that and before the row lands is one
    /// the report does not cover, and an initiator counting the report
    /// would count a fence this replica had already voted past. If the
    /// row fails nothing was fenced, and voting resumes with it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (self@.seal() is Some)))]
    pub fn is_fenced(&self) -> bool {
        self.sealed.is_some() || !self.sealing.is_empty()
    }

    /// [`BallotState::seal`], given how to number and write its row (`row`)
    /// and how to say so (`frame`), which it asks for once each and only
    /// for a seal that is not refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self)@.inv(),
            forall|record: &SealRecordV1| #[trigger] row.requires((record,)),
            forall|identity: &ConfigurationIdentity, record: &SealRecordV1|
                #[trigger] frame.requires((identity, record)),
        ensures
            final(self)@.inv(),
            old(self)@.stands(final(self)@),
            old(self)@.seal_refusal(transition) matches Some(why) ==> r == Err::<SealEffects, _>(why),
            match r {
                Ok(effects) => {
                    let record = old(self)@.seal_record(transition);
                    effects.persist matches Effect::Persist(batch) && {
                        &&& batch.base is None
                        &&& batch.updates.len() == 1
                        &&& row.ensures((&record,), Some((batch.barrier, batch.updates[0])))
                        &&& final(self)@ == (Promises {
                            sealing: old(self)@.sealing.push((batch.barrier, record)),
                            ..old(self)@
                        })
                        &&& effects.report.requires@ == outstanding@.push(batch.barrier)
                        &&& effects.report.to == to
                        &&& old(self)@.binds(effects.report.context, boot, old(self)@.promised)
                        &&& frame.ensures((&old(self)@.identity, &record), effects.report.frame)
                    }
                },
                Err(_) => final(self)@ == old(self)@,
            },
    ))]
    fn seal_with(
        &mut self,
        transition: Transition,
        to: PeerId,
        boot: BootId,
        outstanding: &[BarrierId],
        row: impl FnOnce(&SealRecordV1) -> Option<(BarrierId, StoreUpdate)>,
        frame: impl FnOnce(&ConfigurationIdentity, &SealRecordV1) -> Vec<u8>,
    ) -> Result<SealEffects, SealRejection> {
        if transition.from != self.identity.epoch {
            return Err(SealRejection::WrongEpoch {
                expected: self.identity.epoch,
                got: transition.from,
            });
        }
        if self.identity.role != ReplicaRole::Voter {
            return Err(SealRejection::NotVoting {
                role: self.identity.role,
            });
        }
        // A retry of the recorded transition writes the recorded row
        // again, not a new one: a promise that advanced in between must
        // not give the same seal two different cuts on disk.
        let record = match self.seal_record() {
            Some(held) => {
                if held.transition != transition {
                    return Err(SealRejection::AlreadySealed {
                        held: held.transition,
                    });
                }
                held
            }
            None => SealRecordV1 {
                transition,
                at: self.promised,
            },
        };
        let Some((barrier, update)) = row(&record) else {
            return Err(SealRejection::WrongEpoch {
                expected: self.identity.epoch,
                got: transition.from,
            });
        };
        let report = PendingSend {
            context: self.context(boot, self.promised, LocalJournalSeq::ZERO),
            requires: with_barrier(outstanding, barrier),
            to,
            frame: frame(&self.identity, &record),
        };
        self.sealing.push((barrier, record));
        Ok(SealEffects {
            persist: persist(barrier, update),
            report,
        })
    }

    /// Configuration identity.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures *r == self@.identity))]
    pub const fn identity(&self) -> &ConfigurationIdentity {
        &self.identity
    }

    /// Highest durably promised ballot: the ballot voting transitions are
    /// admitted under, and the bound the outbox fences against.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.promised))]
    pub const fn promised(&self) -> Ballot {
        self.promised
    }

    /// Highest synchronized ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.synced))]
    pub const fn synced(&self) -> Ballot {
        self.synced
    }

    /// The highest promise in flight, if any (the bound new ballots must
    /// exceed).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (if self@.in_flight.len() > 0 {
            Some(&self@.in_flight.last())
        } else {
            None
        }),
    ))]
    pub fn in_flight(&self) -> Option<&PromiseInFlight> {
        self.in_flight.last()
    }

    /// The highest ballot promised, durably or not yet.
    pub fn promising(&self) -> Ballot {
        let promised = self.promised();
        match self.in_flight() {
            Some(pending)
                if pending.ballot.compare_same_epoch(&promised)
                    == Some(core::cmp::Ordering::Greater) =>
            {
                pending.ballot
            }
            _ => promised,
        }
    }

    /// Every promise in flight, in ascending ballot order.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.in_flight))]
    pub fn promises_in_flight(&self) -> &[PromiseInFlight] {
        &self.in_flight
    }

    /// Number of durable promise advances since recovery (same-boot
    /// elections).
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.elections))]
    pub const fn elections(&self) -> u64 {
        self.elections
    }

    /// The context every effect of this replica binds: domain, incarnation,
    /// boot, epoch and the ballot it was produced under.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.required_journal_seq == required_journal_seq,
            required_journal_seq@ == 0 ==> self@.binds(r, boot, ballot),
    ))]
    pub fn context(
        &self,
        boot: BootId,
        ballot: Ballot,
        required_journal_seq: LocalJournalSeq,
    ) -> EffectContext {
        EffectContext {
            domain: self.identity.domain,
            replica_incarnation: self.identity.incarnation,
            boot_id: boot,
            configuration: self.identity.epoch,
            ballot,
            required_journal_seq,
        }
    }

    /// The checks every `NewLeader` must pass before this replica
    /// promises or refuses anything: no seal, this epoch, a voter naming
    /// itself as the ballot's leader, this replica a voter, and a ballot
    /// above everything promised or in flight and above the highest ballot
    /// refused as behind.
    ///
    /// The last is what makes a refusal stick (task-d10). The refused
    /// candidate promised itself that ballot and hears nothing below it;
    /// a lower ballot promised here could win without it, and then it
    /// could never follow the leader it has to catch up from. Refusing
    /// those as `NotHigher` makes the next winning ballot go above it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self@.inv(),
        ensures r == (match self@.refusal(from, ballot) {
            Some(why) => Err(why),
            None => Ok(()),
        }),
    ))]
    fn check_candidate(&self, from: ReplicaId, ballot: Ballot) -> Result<(), PromiseRejection> {
        // The seal comes first. A higher ballot is not an exception to
        // a fence; it is the thing a fence exists to stop. A seal row in
        // flight already binds: the report's cut is taken, and a promise
        // made after it is one the report does not show.
        if let Some(transition) = self.seal_held() {
            return Err(PromiseRejection::Sealed { transition });
        }
        if ballot.epoch != self.identity.epoch {
            return Err(PromiseRejection::WrongEpoch {
                expected: self.identity.epoch,
                got: ballot.epoch,
            });
        }
        if !self.identity.voters.contains(&from) {
            return Err(PromiseRejection::NotAVoter { from });
        }
        if ballot.leader != from {
            return Err(PromiseRejection::LeaderMismatch {
                leader: ballot.leader,
                from,
            });
        }
        if self.identity.role != ReplicaRole::Voter {
            return Err(PromiseRejection::NotVoting {
                role: self.identity.role,
            });
        }
        let queued = self.highest_queued();
        let bound = match self.outranked {
            Some(refused) if is_higher(&refused, &queued) => refused,
            _ => queued,
        };
        if !is_higher(&ballot, &bound) {
            return Err(PromiseRejection::NotHigher { promised: bound });
        }
        Ok(())
    }

    /// Whether to refuse `NewLeader { ballot }` from `from` because the
    /// candidate, which executed through `candidate`, is more than
    /// `window` commands behind this replica's `own` (task-d10).
    ///
    /// Only a `NewLeader` that would otherwise be promised is refused
    /// this way; any other rejection is [`BallotState::on_new_leader`]'s
    /// to give. A refused ballot is remembered as outranked: the next
    /// campaign here goes above it. A ballot promised here is held to the
    /// same rule once more when its report is cut
    /// ([`crate::role::PendingReport::behind`], task-d119).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self)@.inv(),
        ensures
            final(self)@.inv(),
            old(self)@.stands(final(self)@),
            match r {
                Some(why) => {
                    &&& old(self)@.refusal(from, ballot) is None
                    &&& own@ > candidate@ + window
                    &&& why == (PromiseRejection::CandidateBehind { candidate, own })
                    &&& final(self)@ == (Promises { outranked: Some(ballot), ..old(self)@ })
                },
                None => {
                    &&& final(self)@ == old(self)@
                    &&& old(self)@.refusal(from, ballot) is Some || own@ <= candidate@ + window
                },
            },
    ))]
    pub fn refuses_behind(
        &mut self,
        from: ReplicaId,
        ballot: Ballot,
        candidate: ExecutionPosition,
        own: ExecutionPosition,
        window: u64,
    ) -> Option<PromiseRejection> {
        if self.check_candidate(from, ballot).is_err()
            || own.get() <= candidate.get().saturating_add(window)
        {
            return None;
        }
        // Above the one refused before, which bounds a candidate too.
        self.outranked = Some(ballot);
        Some(PromiseRejection::CandidateBehind { candidate, own })
    }

    /// Whether `ballot` is this replica's durable promise, no row of a
    /// higher one is queued, and it has not synchronized to it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (ballot == self@.promised && ballot == self@.queued()
            && ballot != self@.synced),
    ))]
    fn stands_unsynced(&self, ballot: Ballot) -> bool {
        self.promised == ballot && self.highest_queued() == ballot && self.synced != ballot
    }

    /// The highest ballot refused as behind, which this replica's next
    /// campaign has to go above.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.outranked))]
    pub const fn outranked(&self) -> Option<Ballot> {
        self.outranked
    }

    /// [`BallotState::on_new_leader`], given how to number and write its
    /// row (`row`) and how to reply (`frame`), which it asks for once each
    /// and only for a promise it makes.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self)@.inv(),
            forall|record: &PromiseRecordV1| #[trigger] row.requires((record,)),
            forall|identity: &ConfigurationIdentity, record: &PromiseRecordV1|
                #[trigger] frame.requires((identity, record)),
        ensures
            final(self)@.inv(),
            old(self)@.stands(final(self)@),
            old(self)@.refusal(from.replica, ballot) matches Some(why)
                ==> r == Err::<PromiseEffects, _>(why),
            match r {
                Ok(effects) => {
                    let record = PromiseRecordV1 { promised: ballot, synced: old(self)@.synced };
                    effects.persist matches Effect::Persist(batch) && {
                        &&& batch.base is None
                        &&& batch.updates.len() == 1
                        &&& row.ensures((&record,), Some((batch.barrier, batch.updates[0])))
                        &&& final(self)@ == (Promises {
                            in_flight: old(self)@.in_flight.push(
                                PromiseInFlight { ballot, barrier: batch.barrier, to: from },
                            ),
                            ..old(self)@
                        })
                        &&& effects.reply.requires@ == outstanding@.push(batch.barrier)
                        &&& effects.reply.to == from
                        &&& old(self)@.binds(effects.reply.context, boot, ballot)
                        &&& frame.ensures((&old(self)@.identity, &record), effects.reply.frame)
                    }
                },
                Err(_) => final(self)@ == old(self)@,
            },
    ))]
    fn promise_with(
        &mut self,
        from: PeerId,
        ballot: Ballot,
        boot: BootId,
        outstanding: &[BarrierId],
        row: impl FnOnce(&PromiseRecordV1) -> Option<(BarrierId, StoreUpdate)>,
        frame: impl FnOnce(&ConfigurationIdentity, &PromiseRecordV1) -> Vec<u8>,
    ) -> Result<PromiseEffects, PromiseRejection> {
        self.check_candidate(from.replica, ballot)?;
        let record = PromiseRecordV1 {
            promised: ballot,
            synced: self.synced,
        };
        let Some((barrier, update)) = row(&record) else {
            return Err(PromiseRejection::NotHigher {
                promised: self.highest_queued(),
            });
        };
        let reply = PendingSend {
            context: self.context(boot, ballot, LocalJournalSeq::ZERO),
            requires: with_barrier(outstanding, barrier),
            to: from,
            frame: frame(&self.identity, &record),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            theorem_admitted_is_above(self@, from.replica, ballot);
        }
        self.in_flight.push(PromiseInFlight {
            ballot,
            barrier,
            to: from,
        });
        Ok(PromiseEffects {
            persist: persist(barrier, update),
            reply,
        })
    }

    /// Observe a storage fact about one in-flight promise: a durable row
    /// advances the promised ballot to its ballot (rows of several promises
    /// may complete in any order; the promise never moves backward), a
    /// failed one is dropped while the earlier promise, and every other
    /// promise in flight, stay in force.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self)@.inv(),
        ensures
            final(self)@.inv(),
            old(self)@.stands(final(self)@),
            (final(self)@, r) == old(self)@.stored(*event),
    ))]
    pub fn on_storage(&mut self, event: &StorageEvent) -> Option<PromiseOutcome> {
        let (barrier, durable) = match event {
            StorageEvent::JournalDurable { barrier_id, .. } => (*barrier_id, true),
            StorageEvent::Failed { barrier_id, .. } => (*barrier_id, false),
            StorageEvent::Materialized { .. } | StorageEvent::LocalCheckpointPublished { .. } => {
                return None;
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_stored(self@, *event);
        }
        if let Some(index) = self.seal_row(barrier) {
            let (_, record) = self.sealing.remove(index);
            if durable {
                // The first durable copy seals; a later one is the same
                // record and changes nothing.
                let sealed = match self.sealed {
                    Some(sealed) => sealed,
                    None => record,
                };
                self.sealed = Some(sealed);
                return Some(PromiseOutcome::Sealed(sealed.transition));
            }
            // One failed copy is a failed seal only when no other copy is
            // durable or still in flight: a retry's row failing says
            // nothing about a row that already landed, and must not report
            // this replica unfenced.
            if self.is_fenced() {
                return None;
            }
            return Some(PromiseOutcome::SealFailed(record.transition));
        }
        let index = self.promise_row(barrier)?;
        let ballot = self.in_flight.remove(index).ballot;
        if !durable {
            return Some(PromiseOutcome::Failed(ballot));
        }
        if is_higher(&ballot, &self.promised) {
            self.promised = ballot;
        }
        self.elections = self.elections.saturating_add(1);
        Some(PromiseOutcome::Promised(ballot))
    }

    /// Which seal row in flight is behind `barrier`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            self@.seal_barriers().index_of_first(barrier) == (match r {
                Some(i) => Some(i as int),
                None => None,
            }),
            r matches Some(i) ==> i < self@.sealing.len(),
    ))]
    fn seal_row(&self, barrier: BarrierId) -> Option<usize> {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.sealing.len(),
                forall|j: int| 0 <= j < i ==> self@.seal_barriers()[j] != barrier,
            decreases
                self.sealing.len() - i,
        ))]
        while i < self.sealing.len() {
            if self.sealing[i].0 == barrier {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_first(self@.seal_barriers(), barrier, i as int);
                }
                return Some(i);
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self@.seal_barriers().index_of_first_ensures(barrier);
        }
        None
    }

    /// Which promise in flight is behind `barrier`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            self@.promise_barriers().index_of_first(barrier) == (match r {
                Some(i) => Some(i as int),
                None => None,
            }),
            r matches Some(i) ==> i < self@.in_flight.len(),
    ))]
    fn promise_row(&self, barrier: BarrierId) -> Option<usize> {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.in_flight.len(),
                forall|j: int| 0 <= j < i ==> self@.promise_barriers()[j] != barrier,
            decreases
                self.in_flight.len() - i,
        ))]
        while i < self.in_flight.len() {
            if self.in_flight[i].barrier == barrier {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_first(self@.promise_barriers(), barrier, i as int);
                }
                return Some(i);
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self@.promise_barriers().index_of_first_ensures(barrier);
        }
        None
    }

    /// Record that this replica synchronized to `ballot` (adopted a Sync);
    /// the caller persists the row. The ballot must belong to this
    /// configuration and not precede the highest synchronized ballot: a
    /// delayed Sync of an older ballot changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self)@.inv(),
        ensures
            final(self)@.inv(),
            old(self)@.stands(final(self)@),
            match r {
                Ok(record) => {
                    &&& ballot.epoch == old(self)@.epoch()
                    &&& !higher(old(self)@.synced, ballot)
                    &&& record.promised == old(self)@.queued()
                    &&& record.synced == ballot
                    &&& final(self)@ == (Promises { synced: ballot, ..old(self)@ })
                },
                Err(SyncRejection::WrongEpoch { expected, got }) => {
                    &&& expected == old(self)@.epoch() && got == ballot.epoch && got != expected
                    &&& final(self)@ == old(self)@
                },
                Err(SyncRejection::Regression { synced, got }) => {
                    &&& synced == old(self)@.synced && got == ballot && higher(synced, got)
                    &&& final(self)@ == old(self)@
                },
            },
    ))]
    pub fn mark_synced(&mut self, ballot: Ballot) -> Result<PromiseRecordV1, SyncRejection> {
        if ballot.epoch != self.identity.epoch {
            return Err(SyncRejection::WrongEpoch {
                expected: self.identity.epoch,
                got: ballot.epoch,
            });
        }
        if is_higher(&self.synced, &ballot) {
            return Err(SyncRejection::Regression {
                synced: self.synced,
                got: ballot,
            });
        }
        self.synced = ballot;
        Ok(PromiseRecordV1 {
            promised: self.highest_queued(),
            synced: self.synced,
        })
    }

    /// The marker of `ballot` failed (#197 review): nothing of it is
    /// durable, so the synchronized ballot goes back to `previous`, unless
    /// another marker has taken its place since. Left at `ballot`, a
    /// report labelled the older rows with it, and a promise row written
    /// after made that durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self)@.inv(),
        ensures
            final(self)@.inv(),
            old(self)@.stands(final(self)@),
            final(self)@ == (Promises {
                synced: if old(self)@.synced == ballot { previous } else { old(self)@.synced },
                ..old(self)@
            }),
    ))]
    pub fn unmark_synced(&mut self, ballot: Ballot, previous: Ballot) {
        if self.synced == ballot {
            self.synced = previous;
        }
    }

    /// The highest promise already queued for disk: the durable promise or
    /// the highest promise in flight, whichever is higher.
    ///
    /// Every write of the promise row carries it (task-d18). The journal
    /// applies rows in the order they were queued, so a row carrying less
    /// than a row queued before it would lower the durable promise below
    /// one this replica may already have published. A promise row from
    /// [`BallotState::on_new_leader`] carries a ballot above this bound by
    /// construction; a Sync's row carries this bound, so it can never fall
    /// below a promise in flight. (The seal writes its own row, not this
    /// one.)
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.queued()))]
    pub fn highest_queued(&self) -> Ballot {
        match self.in_flight.last() {
            Some(last) if is_higher(&last.ballot, &self.promised) => last.ballot,
            _ => self.promised,
        }
    }
}
