//! task-20 acceptance, what the proofs leave to it: the promise and the
//! seal as rows and frames, which wait for complete durable state, and a
//! same-boot election that fences obsolete vote callbacks while their
//! bookkeeping still completes. The rest is proved (`proofs/README.md`,
//! "What is proved of ballots" and "of the command table"), and
//! `proofs/retired.toml` lists the tests that checked it here.

use coord_consensus::{
    BallotState, ConfigurationIdentity, PromiseOutcome, PromiseRejection, ProtocolMessage,
    ReplicaRole, promise_key,
};
use coord_core::effect::{BarrierId, BootId, Effect, PeerId};
use coord_core::event::{StorageError, StorageEvent};
use coord_core::outbox::{BarrierAllocator, Outbox, PendingSend, ReleaseError};
use coord_store_api::registry::Collection;
use coord_types::identity::Digest32;
use coord_types::ids::*;

fn peer(i: u8) -> PeerId {
    PeerId {
        replica: r(i),
        incarnation: ReplicaIncarnation::new(3).unwrap(),
    }
}

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn epoch(n: u64) -> ConfigurationEpoch {
    ConfigurationEpoch::new(n).unwrap()
}

fn ballot(e: u64, number: u64, leader: u8) -> Ballot {
    Ballot {
        epoch: epoch(e),
        number,
        leader: r(leader),
    }
}

fn identity(role: ReplicaRole) -> ConfigurationIdentity {
    ConfigurationIdentity {
        cluster: ClusterId([1; 16]),
        domain: DomainId([2; 16]),
        epoch: epoch(1),
        voters: (0..3).map(r).collect(),
        replica: r(1),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
        store: coord_types::ids::StoreInstanceId(r(1).0),
        role,
    }
}

fn boot(i: u8) -> BootId {
    BootId([i; 16])
}

fn alloc(b: BootId) -> BarrierAllocator {
    BarrierAllocator::new(ReplicaIncarnation::new(1).unwrap(), b)
}

fn durable(barrier: BarrierId, seq: u64) -> StorageEvent {
    StorageEvent::JournalDurable {
        barrier_id: barrier,
        journal_seq: LocalJournalSeq::new(seq).unwrap(),
    }
}

/// A voter in epoch 1 with genesis ballot (1, 0, leader r0).
fn voter() -> BallotState {
    BallotState::recover(identity(ReplicaRole::Voter), ballot(1, 0, 0), None)
}

#[test]
fn promise_reply_waits_for_the_row_and_every_batch_before_the_cut() {
    let b = boot(1);
    let mut a = alloc(b);
    let mut outbox = Outbox::new(b);
    let mut state = voter();
    // Two batches submitted before the election, not yet durable.
    let pending = [a.allocate(), a.allocate()];
    let effects = state
        .on_new_leader(peer(2), ballot(1, 1, 2), b, &mut a, &pending)
        .unwrap();
    let Effect::Persist(batch) = &effects.persist else {
        panic!("promise must persist first")
    };
    assert_eq!(
        batch.base, None,
        "a protocol row carries no application base"
    );
    assert_eq!(batch.updates.len(), 1);
    assert_eq!(batch.updates[0].collection, Collection::ProtocolV1.id());
    assert_eq!(batch.updates[0].key, promise_key(epoch(1)));
    let promise = batch.barrier;
    assert_eq!(
        effects.reply.requires,
        vec![pending[0], pending[1], promise]
    );
    assert_eq!(effects.reply.context.ballot, ballot(1, 1, 2));
    assert_eq!(effects.reply.context.boot_id, b);
    assert_eq!(effects.reply.context.configuration, epoch(1));
    assert_eq!(
        ProtocolMessage::decode(&effects.reply.frame).unwrap(),
        ProtocolMessage::Promise {
            ballot: ballot(1, 1, 2),
            synced: ballot(1, 0, 0),
            replica: r(1),
            store: coord_types::ids::StoreInstanceId(r(1).0),
        }
    );
    outbox.publish(effects.reply.clone());
    // The row alone is not enough; the earlier batches must complete too.
    outbox.observe(&durable(promise, 3));
    assert_eq!(
        state.on_storage(&durable(promise, 3)),
        Some(PromiseOutcome::Promised(ballot(1, 1, 2)))
    );
    assert_eq!(state.promised(), ballot(1, 1, 2));
    assert!(outbox.release(&state.promised()).is_empty());
    outbox.observe(&durable(pending[0], 1));
    assert!(outbox.release(&state.promised()).is_empty());
    outbox.observe(&durable(pending[1], 2));
    let released = outbox.release(&state.promised());
    assert_eq!(released.len(), 1);
    assert!(matches!(
        &released[0],
        Effect::SendWhenDurable { to, .. } if to.replica == r(2)
    ));
    // While a promise is in flight no lower or equal ballot is admitted,
    // and after it is durable the promise only grows.
    let mut state = voter();
    let e = state
        .on_new_leader(peer(2), ballot(1, 5, 2), b, &mut a, &[])
        .unwrap();
    assert_eq!(
        state.on_new_leader(peer(0), ballot(1, 4, 0), b, &mut a, &[]),
        Err(PromiseRejection::NotHigher {
            promised: ballot(1, 5, 2)
        })
    );
    assert_eq!(
        state.on_new_leader(peer(2), ballot(1, 5, 2), b, &mut a, &[]),
        Err(PromiseRejection::NotHigher {
            promised: ballot(1, 5, 2)
        })
    );
    let Effect::Persist(batch) = &e.persist else {
        panic!()
    };
    // A failed row leaves the earlier promise in force.
    assert_eq!(
        state.on_storage(&StorageEvent::Failed {
            barrier_id: batch.barrier,
            error: StorageError::NoSpace
        }),
        Some(PromiseOutcome::Failed(ballot(1, 5, 2)))
    );
    assert_eq!(state.promised(), ballot(1, 0, 0));
    assert_eq!(state.in_flight(), None);
}

#[test]
fn a_same_boot_election_fences_obsolete_vote_callbacks() {
    let b = boot(1);
    let mut a = alloc(b);
    let mut outbox = Outbox::new(b);
    let mut state = voter();
    // A vote produced under the genesis ballot, persisted but not yet
    // durable: its send waits on barrier `vote`.
    let vote = a.allocate();
    let send = PendingSend {
        context: state.context(b, ballot(1, 0, 0), LocalJournalSeq::ZERO),
        requires: vec![vote],
        to: PeerId {
            replica: r(0),
            incarnation: ReplicaIncarnation::ZERO,
        },
        frame: b"fast-ack".to_vec(),
    };
    outbox.publish(send);
    // An election for ballot (1, 1, r2) completes in the same boot.
    let e = state
        .on_new_leader(peer(2), ballot(1, 1, 2), b, &mut a, &[vote])
        .unwrap();
    let Effect::Persist(batch) = &e.persist else {
        panic!()
    };
    outbox.publish(e.reply.clone());
    outbox.observe(&durable(batch.barrier, 2));
    state.on_storage(&durable(batch.barrier, 2));
    assert_eq!(state.elections(), 1);
    // The old vote's storage completes late: bookkeeping is updated, but
    // the vote is dropped as obsolete instead of being sent; the promise
    // reply, which required that batch too, is now released.
    assert!(outbox.observe(&durable(vote, 1)));
    assert!(outbox.is_durable(&vote));
    let released = outbox.release(&state.promised());
    assert_eq!(released.len(), 1);
    assert!(matches!(&released[0], Effect::SendWhenDurable { frame, .. } if frame != b"fast-ack"));
    let dropped = outbox.take_dropped();
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].1, ReleaseError::ObsoleteBallot);
    assert_eq!(dropped[0].0.frame, b"fast-ack".to_vec());
}

/// A promise is repeated for a leader that asks again only while no
/// higher promise is in flight (task-d33, #130 review): that promise
/// voids the lower one, and repeating it would tell the lower leader this
/// replica still follows it.
#[test]
fn a_promise_is_not_repeated_below_one_in_flight() {
    let b = boot(1);
    let mut a = alloc(b);
    let mut state = voter();
    let low = ballot(1, 5, 2);
    let e5 = state.on_new_leader(peer(2), low, b, &mut a, &[]).unwrap();
    let barrier = match &e5.persist {
        Effect::Persist(batch) => batch.barrier,
        other => panic!("{other:?}"),
    };
    state.on_storage(&durable(barrier, 1));
    assert_eq!(state.promised(), low);
    assert!(state.promise_again(peer(2), low, b).is_some());
    state
        .on_new_leader(peer(0), ballot(1, 10, 0), b, &mut a, &[])
        .unwrap();
    assert!(state.promise_again(peer(2), low, b).is_none());
}

#[test]
fn every_in_flight_promise_completes_independently() {
    let b = boot(1);
    let mut a = alloc(b);
    let mut state = voter();
    // Ballot 5 is promised and still in flight when ballot 10 arrives: the
    // higher ballot is admitted (10 > 5) and both promises stay tracked.
    let e5 = state
        .on_new_leader(peer(2), ballot(1, 5, 2), b, &mut a, &[])
        .unwrap();
    let e10 = state
        .on_new_leader(peer(0), ballot(1, 10, 0), b, &mut a, &[])
        .unwrap();
    let barrier = |e: &coord_consensus::PromiseEffects| match &e.persist {
        Effect::Persist(batch) => batch.barrier,
        other => panic!("{other:?}"),
    };
    assert_eq!(state.promises_in_flight().len(), 2);
    assert_eq!(state.in_flight().unwrap().ballot, ballot(1, 10, 0));
    // Replies are addressed to the candidate's authenticated incarnation.
    assert_eq!(e5.reply.to, peer(2));
    assert_eq!(e10.reply.to, peer(0));
    assert_eq!(state.promises_in_flight()[0].to, peer(2));
    // Ballot 5's row becomes durable first: the promise advances to 5 and
    // ballot 10 stays in flight.
    assert_eq!(
        state.on_storage(&durable(barrier(&e5), 1)),
        Some(PromiseOutcome::Promised(ballot(1, 5, 2)))
    );
    assert_eq!(state.promised(), ballot(1, 5, 2));
    assert_eq!(state.promises_in_flight().len(), 1);
    // Ballot 10's row fails: the durable promise is 5, not the genesis
    // ballot, so a later ballot below 5 is still refused.
    assert_eq!(
        state.on_storage(&StorageEvent::Failed {
            barrier_id: barrier(&e10),
            error: StorageError::NoSpace
        }),
        Some(PromiseOutcome::Failed(ballot(1, 10, 0)))
    );
    assert_eq!(state.promised(), ballot(1, 5, 2));
    assert_eq!(state.in_flight(), None);
    assert_eq!(
        state.on_new_leader(peer(0), ballot(1, 4, 0), b, &mut a, &[]),
        Err(PromiseRejection::NotHigher {
            promised: ballot(1, 5, 2)
        })
    );
    // Rows completing out of order never move the promise backward.
    let e6 = state
        .on_new_leader(peer(0), ballot(1, 6, 0), b, &mut a, &[])
        .unwrap();
    let e7 = state
        .on_new_leader(peer(2), ballot(1, 7, 2), b, &mut a, &[])
        .unwrap();
    state.on_storage(&durable(barrier(&e7), 2));
    assert_eq!(state.promised(), ballot(1, 7, 2));
    state.on_storage(&durable(barrier(&e6), 3));
    assert_eq!(state.promised(), ballot(1, 7, 2));
    assert_eq!(state.elections(), 3);
    assert_eq!(state.in_flight(), None);
}

/// The highest promise bounds a new ballot, not the last one in flight
/// (task-d138): with ballot 7 durable before ballot 6, a row for a ballot
/// between them would lower the promise on disk, and this replica would
/// have promised 7 and then less.
#[test]
fn a_promise_durable_out_of_order_still_bounds_a_new_ballot() {
    let b = boot(1);
    let mut a = alloc(b);
    let mut state = voter();
    state
        .on_new_leader(peer(0), ballot(1, 6, 0), b, &mut a, &[])
        .unwrap();
    let e7 = state
        .on_new_leader(peer(2), ballot(1, 7, 2), b, &mut a, &[])
        .unwrap();
    let Effect::Persist(row) = &e7.persist else {
        panic!("{:?}", e7.persist);
    };
    state.on_storage(&durable(row.barrier, 2));
    assert_eq!(state.in_flight().unwrap().ballot, ballot(1, 6, 0));
    assert_eq!(
        state.on_new_leader(peer(2), ballot(1, 6, 2), b, &mut a, &[]),
        Err(PromiseRejection::NotHigher {
            promised: ballot(1, 7, 2)
        })
    );
    assert!(state.promise_again(peer(2), ballot(1, 7, 2), b).is_some());
}

// ---------------------------------------------------------------------
// task-55: the durable old-configuration seal.
// ---------------------------------------------------------------------

fn transition() -> coord_consensus::handoff::Transition {
    coord_consensus::handoff::Transition {
        from: epoch(1),
        to: epoch(2),
        subject: Digest32([0xa1; 32]),
    }
}

/// The seal report waits for the row and for every batch before the cut.
///
/// The same rule a promise reply follows, and for the same reason twice
/// over: a seal reported before its own row was durable would let an
/// initiator count a fence a crash then removed, and a report built
/// before the outstanding batches resolved would omit work this replica
/// had already learned. "Work learned immediately before sealing
/// survives even with a delayed response" is exactly this.
#[test]
fn the_seal_report_waits_for_the_row_and_every_batch_before_the_cut() {
    let b = boot(1);
    let mut a = alloc(b);
    let mut outbox = Outbox::new(b);
    let mut state = voter();
    let learned = [a.allocate(), a.allocate()];
    let effects = state
        .seal(transition(), peer(2), b, &mut a, &learned)
        .unwrap();
    let Effect::Persist(batch) = &effects.persist else {
        panic!("a seal persists first")
    };
    assert_eq!(batch.base, None);
    assert_eq!(batch.updates.len(), 1);
    assert_eq!(batch.updates[0].collection, Collection::ProtocolV1.id());
    assert_eq!(
        batch.updates[0].key,
        coord_consensus::seal_key(epoch(1)),
        "the seal is the epoch's row, not a command's"
    );
    let seal = batch.barrier;
    assert_eq!(effects.report.requires, vec![learned[0], learned[1], seal]);
    assert_eq!(
        ProtocolMessage::decode(&effects.report.frame).unwrap(),
        ProtocolMessage::Sealed {
            transition: transition(),
            at: ballot(1, 0, 0),
            replica: r(1),
        }
    );
    outbox.publish(effects.report.clone());

    // Not sealed until the row is durable: an initiator that counted
    // the request would be counting a fence that does not exist.
    assert!(!state.is_sealed());
    outbox.observe(&durable(seal, 9));
    assert_eq!(
        state.on_storage(&durable(seal, 9)),
        Some(PromiseOutcome::Sealed(transition()))
    );
    assert!(state.is_sealed());
    assert_eq!(state.sealed().map(|s| s.transition), Some(transition()));

    // And the report still waits for the work learned before the cut.
    assert!(outbox.release(&state.promised()).is_empty());
    outbox.observe(&durable(learned[0], 7));
    assert!(outbox.release(&state.promised()).is_empty());
    outbox.observe(&durable(learned[1], 8));
    let released = outbox.release(&state.promised());
    assert_eq!(released.len(), 1);
    assert!(matches!(
        &released[0],
        Effect::SendWhenDurable { to, .. } if to.replica == r(2)
    ));
}

/// A retry of the same seal while the first row is still in flight is the
/// same seal, whatever order the two rows resolve in.
///
/// The sequence this exists for: the report of the first request is lost,
/// the initiator asks again before the first row lands, the first row
/// becomes durable and the second fails. The replica is sealed -- the row
/// is on disk -- and a failure of the redundant copy must neither hide
/// that nor report the replica unfenced. The other order, first copy
/// failing while the retry is still in flight, is not a failed seal
/// either until the retry has also resolved.
#[test]
fn a_seal_retried_before_its_row_lands_is_the_same_seal() {
    let b = boot(1);
    let failed = |barrier| StorageEvent::Failed {
        barrier_id: barrier,
        error: StorageError::DefinitelyNotCommitted,
    };
    let barrier_of = |effects: &coord_consensus::SealEffects| {
        let Effect::Persist(batch) = &effects.persist else {
            panic!("a seal persists first")
        };
        (batch.barrier, batch.updates.clone())
    };

    // First durable, retry failed.
    let mut a = alloc(b);
    let mut state = voter();
    let (first, first_rows) =
        barrier_of(&state.seal(transition(), peer(2), b, &mut a, &[]).unwrap());
    let (retry, retry_rows) = barrier_of(
        &state
            .seal(transition(), peer(2), b, &mut a, &[])
            .expect("the same seal again, while in flight"),
    );
    assert_ne!(first, retry);
    assert_eq!(first_rows, retry_rows, "the same row, not a second seal");
    assert!(state.is_fenced(), "the cut is taken: voting has stopped");
    assert_eq!(
        state.on_storage(&durable(first, 1)),
        Some(PromiseOutcome::Sealed(transition()))
    );
    assert_eq!(
        state.on_storage(&failed(retry)),
        None,
        "a redundant copy failing is not a failed seal"
    );
    assert!(state.is_sealed());
    assert_eq!(
        state.on_new_leader(peer(2), ballot(1, 1, 2), b, &mut a, &[]),
        Err(PromiseRejection::Sealed {
            transition: transition()
        })
    );

    // First failed while the retry is in flight, then the retry lands.
    let mut a = alloc(b);
    let mut state = voter();
    let (first, _) = barrier_of(&state.seal(transition(), peer(2), b, &mut a, &[]).unwrap());
    let (retry, _) = barrier_of(&state.seal(transition(), peer(2), b, &mut a, &[]).unwrap());
    assert_eq!(
        state.on_storage(&failed(first)),
        None,
        "another copy is still in flight"
    );
    assert!(state.is_fenced());
    assert_eq!(
        state.on_new_leader(peer(2), ballot(1, 1, 2), b, &mut a, &[]),
        Err(PromiseRejection::Sealed {
            transition: transition()
        }),
        "a row in flight already binds"
    );
    assert_eq!(
        state.on_storage(&durable(retry, 2)),
        Some(PromiseOutcome::Sealed(transition()))
    );
    assert!(state.is_sealed());

    // Both fail: only then is the replica unsealed, and it says so once.
    let mut a = alloc(b);
    let mut state = voter();
    let (first, _) = barrier_of(&state.seal(transition(), peer(2), b, &mut a, &[]).unwrap());
    let (retry, _) = barrier_of(&state.seal(transition(), peer(2), b, &mut a, &[]).unwrap());
    assert_eq!(state.on_storage(&failed(first)), None);
    assert_eq!(
        state.on_storage(&failed(retry)),
        Some(PromiseOutcome::SealFailed(transition()))
    );
    assert!(!state.is_sealed());
    assert!(!state.is_fenced());
}
