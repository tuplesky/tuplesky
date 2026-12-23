//! What a replica may promise, and that a promise and a seal stand
//! (task-d138; design Sections 4.7-4.8).
//!
//! [`Promises`] is the state as a specification says it. Every function that
//! changes the state keeps [`Promises::stands`]: the durable promise and the
//! seal of before are still there.
#![allow(missing_docs)]

use core::cmp::Ordering;

use vstd::laws_cmp::{
    obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_partial_cmp_spec_properties,
};
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_set_inv;
use vstd::std_specs::cmp::OrdSpec;

use super::*;

coord_types::verus_serde!(ReplicaRole);
coord_types::verus_eq!(ReplicaRole);

verus! {

broadcast use laws;

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    coord_types::ids::proof::configuration_epoch::lemma_ordered,
}

#[verifier::external_type_specification]
pub struct ExConfigurationIdentity(ConfigurationIdentity);

#[verifier::external_type_specification]
pub struct ExPromiseRejection(PromiseRejection);

#[verifier::external_type_specification]
pub struct ExSealRejection(SealRejection);

#[verifier::external_type_specification]
pub struct ExSyncRejection(SyncRejection);

#[verifier::external_type_specification]
pub struct ExPromiseInFlight(PromiseInFlight);

#[verifier::external_type_specification]
pub struct ExPromiseEffects(PromiseEffects);

#[verifier::external_type_specification]
pub struct ExPromiseOutcome(PromiseOutcome);

#[verifier::external_type_specification]
pub struct ExSealEffects(SealEffects);

#[verifier::external_type_specification]
pub struct ExPromiseRecordV1(PromiseRecordV1);

#[verifier::external_type_specification]
pub struct ExSealRecordV1(SealRecordV1);

/// `a` is a later ballot of the epoch than `b`.
pub open spec fn higher(a: Ballot, b: Ballot) -> bool {
    a.same_epoch_order(b) == Some(Ordering::Greater)
}

/// What a replica promised and sealed.
pub struct Promises {
    pub identity: ConfigurationIdentity,
    pub promised: Ballot,
    pub synced: Ballot,
    pub in_flight: Seq<PromiseInFlight>,
    pub elections: u64,
    pub sealed: Option<SealRecordV1>,
    pub sealing: Seq<(BarrierId, SealRecordV1)>,
    pub outranked: Option<Ballot>,
}

impl Promises {
    pub open spec fn recovered(
        identity: ConfigurationIdentity,
        genesis: Ballot,
        durable: Option<PromiseRecordV1>,
        seal: Option<SealRecordV1>,
    ) -> Promises {
        Promises {
            identity,
            promised: match durable {
                Some(record) => record.promised,
                None => genesis,
            },
            synced: match durable {
                Some(record) => record.synced,
                None => genesis,
            },
            in_flight: Seq::empty(),
            elections: 0,
            sealed: seal,
            sealing: Seq::empty(),
            outranked: None,
        }
    }

    pub open spec fn epoch(self) -> ConfigurationEpoch {
        self.identity.epoch
    }

    /// Whether a ballot was admitted since the replica recovered: it was of
    /// the epoch, and above the one recovered, which is then of it too.
    pub open spec fn admitted(self) -> bool {
        self.in_flight.len() > 0 || self.outranked is Some
    }

    /// The promises in flight ascend, and every seal row there is says the
    /// same.
    pub open spec fn inv(self) -> bool {
        &&& btree_set_inv(&self.identity.voters)
        &&& self.admitted() ==> self.promised.epoch == self.epoch()
        &&& self.outranked matches Some(refused) ==> refused.epoch == self.epoch()
        &&& forall|i: int|
            0 <= i < self.in_flight.len() ==> (#[trigger] self.in_flight[i]).ballot.epoch
                == self.epoch()
        &&& forall|i: int, j: int|
            0 <= i < j < self.in_flight.len() ==> higher(
                (#[trigger] self.in_flight[j]).ballot,
                (#[trigger] self.in_flight[i]).ballot,
            )
        &&& forall|i: int|
            0 <= i < self.sealing.len() ==> Some((#[trigger] self.sealing[i]).1) == self.seal()
    }

    /// The seal of this replica: the durable one, or the one whose rows are
    /// in flight.
    pub open spec fn seal(self) -> Option<SealRecordV1> {
        if self.sealed is Some {
            self.sealed
        } else if self.sealing.len() > 0 {
            Some(self.sealing[0].1)
        } else {
            None
        }
    }

    /// The highest promise there is a row of.
    pub open spec fn queued(self) -> Ballot {
        if self.in_flight.len() > 0 && higher(self.in_flight.last().ballot, self.promised) {
            self.in_flight.last().ballot
        } else {
            self.promised
        }
    }

    /// What a ballot has to be above.
    pub open spec fn bound(self) -> Ballot {
        match self.outranked {
            Some(refused) if higher(refused, self.queued()) => refused,
            _ => self.queued(),
        }
    }

    /// Why `ballot` of the candidate `from` is refused, if it is.
    pub open spec fn refusal(self, from: ReplicaId, ballot: Ballot) -> Option<PromiseRejection> {
        if self.seal() is Some {
            Some(PromiseRejection::Sealed { transition: self.seal()->0.transition })
        } else if ballot.epoch != self.epoch() {
            Some(PromiseRejection::WrongEpoch { expected: self.epoch(), got: ballot.epoch })
        } else if !self.identity.voters@.contains(from) {
            Some(PromiseRejection::NotAVoter { from })
        } else if ballot.leader != from {
            Some(PromiseRejection::LeaderMismatch { leader: ballot.leader, from })
        } else if self.identity.role != ReplicaRole::Voter {
            Some(PromiseRejection::NotVoting { role: self.identity.role })
        } else if !higher(ballot, self.bound()) {
            Some(PromiseRejection::NotHigher { promised: self.bound() })
        } else {
            None
        }
    }

    /// Why a seal for `transition` is refused, if it is.
    pub open spec fn seal_refusal(self, transition: Transition) -> Option<SealRejection> {
        if transition.from != self.epoch() {
            Some(SealRejection::WrongEpoch { expected: self.epoch(), got: transition.from })
        } else if self.identity.role != ReplicaRole::Voter {
            Some(SealRejection::NotVoting { role: self.identity.role })
        } else if self.seal() is Some && self.seal()->0.transition != transition {
            Some(SealRejection::AlreadySealed { held: self.seal()->0.transition })
        } else {
            None
        }
    }

    /// What a seal for `transition` writes: what it wrote before, if it did.
    pub open spec fn seal_record(self, transition: Transition) -> SealRecordV1 {
        match self.seal() {
            Some(record) => record,
            None => SealRecordV1 { transition, at: self.promised },
        }
    }

    /// `context` is of this replica, this boot and `ballot`, and asks for
    /// nothing of the journal.
    pub open spec fn binds(self, context: EffectContext, boot: BootId, ballot: Ballot) -> bool {
        &&& context.domain == self.identity.domain
        &&& context.replica_incarnation == self.identity.incarnation
        &&& context.boot_id == boot
        &&& context.configuration == self.epoch()
        &&& context.ballot == ballot
        &&& context.required_journal_seq@ == 0
    }

    /// The barriers of the seal rows in flight.
    pub open spec fn seal_barriers(self) -> Seq<BarrierId> {
        self.sealing.map_values(|row: (BarrierId, SealRecordV1)| row.0)
    }

    /// The barriers of the promises in flight.
    pub open spec fn promise_barriers(self) -> Seq<BarrierId> {
        self.in_flight.map_values(|promise: PromiseInFlight| promise.barrier)
    }

    /// What the state is once the row behind `barrier` is durable.
    pub open spec fn durable(self, barrier: BarrierId) -> (Promises, Option<PromiseOutcome>) {
        if let Some(i) = self.seal_barriers().index_of_first(barrier) {
            let sealed = if self.sealed is Some {
                self.sealed
            } else {
                Some(self.sealing[i].1)
            };
            (
                Promises { sealed, sealing: self.sealing.remove(i), ..self },
                Some(PromiseOutcome::Sealed(sealed->0.transition)),
            )
        } else if let Some(i) = self.promise_barriers().index_of_first(barrier) {
            let ballot = self.in_flight[i].ballot;
            (
                Promises {
                    promised: if higher(ballot, self.promised) {
                        ballot
                    } else {
                        self.promised
                    },
                    in_flight: self.in_flight.remove(i),
                    elections: if self.elections < u64::MAX {
                        (self.elections + 1) as u64
                    } else {
                        u64::MAX
                    },
                    ..self
                },
                Some(PromiseOutcome::Promised(ballot)),
            )
        } else {
            (self, None)
        }
    }

    /// What the state is once the row behind `barrier` failed.
    pub open spec fn failed(self, barrier: BarrierId) -> (Promises, Option<PromiseOutcome>) {
        if let Some(i) = self.seal_barriers().index_of_first(barrier) {
            let left = Promises { sealing: self.sealing.remove(i), ..self };
            (
                left,
                if left.seal() is Some {
                    None
                } else {
                    Some(PromiseOutcome::SealFailed(self.sealing[i].1.transition))
                },
            )
        } else if let Some(i) = self.promise_barriers().index_of_first(barrier) {
            (
                Promises { in_flight: self.in_flight.remove(i), ..self },
                Some(PromiseOutcome::Failed(self.in_flight[i].ballot)),
            )
        } else {
            (self, None)
        }
    }

    /// What a storage event makes of the state.
    pub open spec fn stored(self, event: StorageEvent) -> (Promises, Option<PromiseOutcome>) {
        match event {
            StorageEvent::JournalDurable { barrier_id, .. } => self.durable(barrier_id),
            StorageEvent::Failed { barrier_id, .. } => self.failed(barrier_id),
            StorageEvent::Materialized { .. } => (self, None),
            StorageEvent::LocalCheckpointPublished { .. } => (self, None),
        }
    }

    /// What was promised and sealed is still promised and sealed.
    pub open spec fn stands(self, now: Promises) -> bool {
        &&& now.identity == self.identity
        &&& now.promised == self.promised || higher(now.promised, self.promised)
        &&& self.sealed is Some ==> now.sealed == self.sealed
    }
}

impl View for BallotState {
    type V = Promises;

    open(in crate::ballot) spec fn view(&self) -> Promises {
        Promises {
            identity: self.identity,
            promised: self.promised,
            synced: self.synced,
            in_flight: self.in_flight@,
            elections: self.elections,
            sealed: self.sealed,
            sealing: self.sealing@,
            outranked: self.outranked,
        }
    }
}

/// The epoch's order of ballots goes on.
pub proof fn lemma_higher(a: Ballot, b: Ballot, c: Ballot)
    ensures
        higher(a, b) && higher(b, c) ==> higher(a, c),
        a.epoch == b.epoch ==> higher(a, b) || higher(b, a) || a == b,
        !(higher(a, b) && higher(b, a)),
{
    assert(obeys_cmp::<ReplicaId>());
    assert(obeys_cmp_concrete_eq::<ReplicaId>());
    reveal(obeys_cmp_ord);
    reveal(obeys_partial_cmp_spec_properties);
    assert(forall|x: ReplicaId, y: ReplicaId| #[trigger]
        x.cmp_spec(&y) == x.order_key().cmp_spec(&y.order_key()));
    assert(a.leader.cmp_spec(&b.leader) is Greater <==> b.leader.cmp_spec(&a.leader) is Less);
    assert(b.leader.cmp_spec(&c.leader) is Greater <==> c.leader.cmp_spec(&b.leader) is Less);
    assert(a.leader.cmp_spec(&c.leader) is Greater <==> c.leader.cmp_spec(&a.leader) is Less);
    assert(a.leader.cmp_spec(&c.leader) is Greater || !(a.leader.cmp_spec(&b.leader) is Greater)
        || !(b.leader.cmp_spec(&c.leader) is Greater));
}

/// `barrier` is first at `i` when nothing before is it.
pub proof fn lemma_first(barriers: Seq<BarrierId>, barrier: BarrierId, i: int)
    requires
        0 <= i < barriers.len(),
        barriers[i] == barrier,
        forall|j: int| 0 <= j < i ==> barriers[j] != barrier,
    ensures
        barriers.index_of_first(barrier) == Some(i),
{
    barriers.index_of_first_ensures(barrier);
}

/// No promise in flight is above the highest one queued.
proof fn lemma_queued(state: Promises)
    requires
        state.inv(),
    ensures
        state.queued() == state.promised || higher(state.queued(), state.promised),
        state.admitted() ==> state.queued().epoch == state.epoch(),
        forall|i: int|
            0 <= i < state.in_flight.len() ==> (#[trigger] state.in_flight[i]).ballot
                == state.queued() || higher(state.queued(), state.in_flight[i].ballot),
{
    assert forall|i: int| 0 <= i < state.in_flight.len() implies (
    #[trigger] state.in_flight[i]).ballot == state.queued() || higher(
        state.queued(),
        state.in_flight[i].ballot,
    ) by {
        let last = state.in_flight[state.in_flight.len() - 1].ballot;
        lemma_higher(last, state.promised, state.in_flight[i].ballot);
        lemma_higher(state.promised, last, state.in_flight[i].ballot);
    }
}

/// A ballot that is not refused is above every promise this replica made or
/// has a row of, and above every ballot it refused as behind.
pub proof fn theorem_admitted_is_above(state: Promises, from: ReplicaId, ballot: Ballot)
    requires
        state.inv(),
        state.refusal(from, ballot) is None,
    ensures
        higher(ballot, state.promised),
        state.promised.epoch == state.epoch(),
        forall|i: int|
            0 <= i < state.in_flight.len() ==> higher(
                ballot,
                (#[trigger] state.in_flight[i]).ballot,
            ),
        state.outranked matches Some(refused) ==> higher(ballot, refused),
{
    lemma_queued(state);
    lemma_higher(ballot, state.bound(), state.queued());
    lemma_higher(ballot, state.queued(), state.promised);
    if let Some(refused) = state.outranked {
        lemma_higher(refused, state.queued(), refused);
        lemma_higher(ballot, state.queued(), refused);
    }
    assert forall|i: int| 0 <= i < state.in_flight.len() implies higher(
        ballot,
        (#[trigger] state.in_flight[i]).ballot,
    ) by {
        lemma_higher(ballot, state.queued(), state.in_flight[i].ballot);
    }
}

/// A sealed replica, or one with a seal row in flight, admits no ballot.
pub proof fn theorem_fenced_admits_nothing(state: Promises, from: ReplicaId, ballot: Ballot)
    requires
        state.seal() is Some,
    ensures
        state.refusal(from, ballot) is Some,
{
}

/// A row that is durable or failed keeps the rest.
pub proof fn lemma_stored(state: Promises, event: StorageEvent)
    requires
        state.inv(),
    ensures
        state.stored(event).0.inv(),
        state.stands(state.stored(event).0),
{
    let now = state.stored(event).0;
    if let Some(barrier) = barrier_of(event) {
        state.seal_barriers().index_of_first_ensures(barrier);
        state.promise_barriers().index_of_first_ensures(barrier);
        if let Some(i) = state.seal_barriers().index_of_first(barrier) {
            assert(Some(state.sealing[i].1) == state.seal());
            assert forall|j: int| 0 <= j < now.sealing.len() implies Some(
                (#[trigger] now.sealing[j]).1,
            ) == now.seal() by {
                let was = if j < i {
                    j
                } else {
                    j + 1
                };
                assert(now.sealing[j] == state.sealing[was]);
                let first = if 0 < i {
                    0
                } else {
                    1int
                };
                assert(now.sealing[0] == state.sealing[first]);
            }
        }
    }
}

pub open spec fn barrier_of(event: StorageEvent) -> Option<BarrierId> {
    match event {
        StorageEvent::JournalDurable { barrier_id, .. } => Some(barrier_id),
        StorageEvent::Failed { barrier_id, .. } => Some(barrier_id),
        _ => None,
    }
}

/// `stands` holds over any run: what was once promised and sealed is still.
pub proof fn theorem_promises_stand(run: Seq<Promises>)
    requires
        run.len() > 0,
        forall|i: int| 0 <= i < run.len() - 1 ==> (#[trigger] run[i]).stands(run[i + 1]),
    ensures
        run[0].stands(run.last()),
    decreases run.len(),
{
    if run.len() > 1 {
        let before = run.drop_last();
        assert forall|i: int| 0 <= i < before.len() - 1 implies (#[trigger] before[i]).stands(
            before[i + 1],
        ) by {
            assert(run[i].stands(run[i + 1]));
        }
        theorem_promises_stand(before);
        assert(run[run.len() - 2].stands(run[run.len() - 1]));
        lemma_higher(run.last().promised, before.last().promised, run[0].promised);
    }
}

} // verus!
