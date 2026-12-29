//! task-j03 acceptance: the journal-first pipeline composed end to end.
//!
//! The model journal and the model engine make the scheduling explicit
//! (scripted append and commit outcomes, exact append counts, the whole
//! durable image of the projection for comparison); `journaled_real.rs`
//! runs the same composition over the pinned raft-engine journal and a real
//! redb projection. Neither file is the composed fault qualification, which
//! is task-j05.

use std::collections::{BTreeMap, BTreeSet};

use coord_consensus::rows::{
    PromiseRecordV1, SealRecordV1, dependency_update, payload_update, promise_update, seal_update,
};
use coord_consensus::{CommandRecord, PayloadRecordV1, Phase};
use coord_core::effect::{
    ApplyBase, BarrierId, BootId, EffectContext, PeerId, PersistBatch, StoreUpdate,
};
use coord_core::event::{StorageError, StorageEvent};
use coord_core::outbox::{BarrierAllocator, Outbox, PendingSend, ReleaseError};
use coord_journal_api::engine::ReadBudget;
use coord_journal_api::failure::JournalFailure;
use coord_journal_api::frontier::CheckpointPointerV1;
use coord_journal_api::group::GroupLimits;
use coord_journal_api::record::{
    GroupOutcomeV1, JOURNAL_RECORD_FORMAT_GROUPS, JournalRecordV1, LifecycleRecordV1, RecordBody,
    RecordDraft, RecordError, RecordOrigin,
};
use coord_journal_api::stream::ShardId;
use coord_storage::journaled::{
    CutError, DomainStatus, JournalLimits, JournaledError, JournaledStore, Submission,
    SubmitRefused, TransitionKind,
};
use coord_storage::protocol::read_protocol;
use coord_storage::views::ViewBudget;
use coord_store_api::engine::OrderedRead;
use coord_store_testkit::journal::{AppendScript, ModelJournal};
use coord_store_testkit::model::{CommitScript, ModelEngine};
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::{CommandId, RetryKey};

const CLUSTER: ClusterId = ClusterId([0x11; 16]);
const REPLICA: ReplicaId = ReplicaId([0x22; 16]);
const A: DomainId = DomainId([0xa1; 16]);
const B: DomainId = DomainId([0xb2; 16]);
const C: DomainId = DomainId([0xc3; 16]);
const BOOT: BootId = BootId([0x77; 16]);

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn ballot(number: u64) -> Ballot {
    Ballot {
        epoch: epoch(),
        number,
        leader: REPLICA,
    }
}

fn seq(n: u64) -> LocalJournalSeq {
    LocalJournalSeq::new(n).unwrap()
}

fn position(n: u64) -> ExecutionPosition {
    ExecutionPosition::new(n).unwrap()
}

fn command(tag: u8) -> CommandId {
    CommandId(Digest32([tag; 32]))
}

fn shard() -> ShardId {
    ShardId::new(0).unwrap()
}

/// One node: a shared model journal and one model projection per domain.
struct World {
    store: JournaledStore<ModelJournal, ModelEngine>,
    barriers: BarrierAllocator,
}

impl World {
    fn with_domains(domains: &[DomainId]) -> Self {
        World::with_limits(domains, JournalLimits::default())
    }

    fn with_limits(domains: &[DomainId], limits: JournalLimits) -> Self {
        let mut store =
            JournaledStore::open(ModelJournal::new(), CLUSTER, REPLICA, inc(), BOOT, limits)
                .unwrap();
        for domain in domains {
            store.attach(*domain, shard(), ModelEngine::new()).unwrap();
        }
        World {
            store,
            barriers: BarrierAllocator::new(inc(), BOOT),
        }
    }

    fn new() -> Self {
        World::with_domains(&[A])
    }

    fn protocol(
        &mut self,
        domain: DomainId,
        ballot: Ballot,
        updates: Vec<StoreUpdate>,
    ) -> BarrierId {
        let barrier = self.barriers.allocate();
        self.store
            .submit(Submission {
                domain,
                ballot,
                kind: TransitionKind::Protocol,
                batch: PersistBatch {
                    barrier,
                    base: None,
                    updates,
                },
            })
            .unwrap();
        barrier
    }

    /// An application outcome. Its ballot is in the epoch of the base it
    /// extends: the record binds base configuration, context epoch and
    /// ballot epoch to one value, and a projection that has never executed
    /// a command is still at the initial configuration.
    fn application(
        &mut self,
        domain: DomainId,
        number: u64,
        position: ExecutionPosition,
        updates: Vec<StoreUpdate>,
    ) -> BarrierId {
        let barrier = self.barriers.allocate();
        let base = self.store.application_base(domain).unwrap();
        self.store
            .submit(Submission {
                domain,
                ballot: Ballot {
                    epoch: base.configuration,
                    number,
                    leader: REPLICA,
                },
                kind: TransitionKind::Application {
                    position,
                    revision: None,
                    result_digest: Digest32([position.get() as u8; 32]),
                },
                batch: PersistBatch {
                    barrier,
                    base: Some(base),
                    updates,
                },
            })
            .unwrap();
        barrier
    }
}

fn promise(number: u64) -> Vec<StoreUpdate> {
    vec![
        promise_update(
            epoch(),
            &PromiseRecordV1 {
                promised: ballot(number),
                synced: ballot(number),
            },
        )
        .unwrap(),
    ]
}

fn retry_key(sequence: u64) -> RetryKey {
    RetryKey {
        cluster_id: CLUSTER,
        domain_id: A,
        session_id: SessionId([0x5; 16]),
        client_instance_id: ClientInstanceId([0x6; 16]),
        request_sequence: RequestSequence::new(sequence).unwrap(),
    }
}

/// A canonical request whose identity a recovering reader can rederive.
/// The payload row is only this command's payload if it rehashes to this
/// key, so a test that writes one writes a real request, not a tag.
fn request_of(sequence: u64) -> coord_types::logical_v1::LogicalRequest {
    use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
    let mut r = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: sequence.to_be_bytes().to_vec(),
            value: vec![7],
            lease: None,
            prev_kv: false,
        }),
    );
    r.canonicalize();
    r
}

fn payload_of(sequence: u64) -> PayloadRecordV1 {
    PayloadRecordV1 {
        ack_through: 0,
        retry_key: retry_key(sequence),
        logical: postcard::to_allocvec(&request_of(sequence)).unwrap(),
        admission: None,
    }
}

/// The identity the recovering reader derives for [`payload_of`].
fn derived_command(sequence: u64) -> CommandId {
    CommandId::derive(&retry_key(sequence), &request_of(sequence)).unwrap()
}

fn kv_update(key: &[u8], value: &[u8]) -> StoreUpdate {
    StoreUpdate {
        collection: coord_store_api::registry::Collection::KvCurrentV1.id(),
        key: key.to_vec(),
        value: Some(value.to_vec()),
    }
}

#[test]
fn journal_durability_and_materialization_are_separate_facts_and_visibility_follows_the_second() {
    let mut world = World::new();
    // Attaching writes the stream's genesis and this boot's lifecycle
    // record, so the first transition of the domain takes sequence three.
    assert_eq!(world.store.frontiers(A).unwrap().durable(), seq(2));
    assert_eq!(world.store.frontiers(A).unwrap().materialized(), seq(2));

    let barrier = world.protocol(A, ballot(7), promise(7));
    let appended = world.store.append_pending().unwrap();
    assert_eq!(appended.journaled, 1);
    assert_eq!(appended.materialized, 0);
    assert_eq!(
        appended.events,
        vec![StorageEvent::JournalDurable {
            barrier_id: barrier,
            journal_seq: seq(3),
        }]
    );
    assert!(
        appended.written.is_some(),
        "the engine byte count is evidence"
    );

    // The record is durable in the journal and still invisible: the gated
    // view proves the materialized frontier, not the journal's.
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    assert_eq!(
        coord_storage::protocol::read_promise(gated.view(), epoch()).unwrap(),
        None
    );
    assert_eq!(gated.store_seq().journal_seq(), seq(2));
    assert_eq!(world.store.frontiers(A).unwrap().durable(), seq(3));
    assert_eq!(world.store.frontiers(A).unwrap().materialized(), seq(2));
    assert_eq!(world.store.unmaterialized(A), 1);

    let applied = world.store.materialize().unwrap();
    assert_eq!(
        applied.events,
        vec![StorageEvent::Materialized {
            barrier_id: barrier,
            journal_seq: seq(3),
        }]
    );
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    assert_eq!(
        coord_storage::protocol::read_promise(gated.view(), epoch())
            .unwrap()
            .unwrap()
            .promised,
        ballot(7)
    );
    assert_eq!(gated.store_seq().journal_seq(), seq(3));
    assert_eq!(world.store.frontiers(A).unwrap().materialized(), seq(3));
}

#[test]
fn one_synced_group_write_carries_every_queued_batch_of_each_stream() {
    let mut world = World::with_domains(&[A, B, C]);
    let before = world.store.journal().appends();
    let first = world.protocol(A, ballot(1), promise(1));
    let second = world.protocol(A, ballot(2), promise(2));
    let other = world.protocol(B, ballot(1), promise(1));
    let third = world.protocol(C, ballot(1), promise(1));

    let report = world.store.append_pending().unwrap();
    assert_eq!(
        report.appends, 1,
        "one grouped engine write for three streams"
    );
    assert_eq!(world.store.journal().appends() - before, 1);
    assert_eq!(report.journaled, 4);
    // Each batch keeps its own barrier and its own sequence: A's two
    // records are one entry, completed once, and reported twice
    // (task-d47).
    let durable: Vec<(BarrierId, LocalJournalSeq)> = report
        .events
        .iter()
        .filter_map(|event| match event {
            StorageEvent::JournalDurable {
                barrier_id,
                journal_seq,
            } => Some((*barrier_id, *journal_seq)),
            _ => None,
        })
        .collect();
    assert_eq!(
        durable,
        vec![
            (first, seq(3)),
            (second, seq(4)),
            (other, seq(3)),
            (third, seq(3))
        ]
    );
    for domain in [A, B, C] {
        assert_eq!(world.store.queued(domain), 0);
    }
    assert_eq!(world.store.append_pending().unwrap().appends, 0);
    // Every stream keeps its own sequence space; nothing is derived from
    // the engine's byte count. One projection transaction per domain
    // takes everything that domain journaled.
    let report = world.store.materialize().unwrap();
    assert_eq!(report.commits, 3);
    assert_eq!(report.materialized, 4);
    for domain in [A, B, C] {
        assert_eq!(
            world.store.frontiers(domain).unwrap().materialized(),
            world.store.frontiers(domain).unwrap().durable()
        );
    }
    assert_eq!(world.store.frontiers(A).unwrap().durable(), seq(4));
    assert_eq!(world.store.frontiers(B).unwrap().durable(), seq(3));
}

/// While an append is out a domain's queue fills, to its bound at most, and
/// the next group carries all of it: how many share a sync follows the load.
#[test]
fn a_full_queue_goes_in_one_group() {
    let mut world = World::new();
    let full = JournalLimits::default().max_queued_per_domain;
    for n in 0..full {
        world.protocol(A, ballot(1), promise(1 + n as u64));
    }
    let report = world.store.append_pending().unwrap();
    assert_eq!((report.appends, report.journaled), (1, full));
    assert_eq!(world.store.queued(A), 0);
}

#[test]
fn a_group_takes_what_its_bounds_allow_and_leaves_the_rest_queued() {
    let limit = 64;
    let mut world = World::with_limits(
        &[A],
        JournalLimits {
            group: GroupLimits {
                max_records: limit,
                ..GroupLimits::DEFAULT
            },
            ..JournalLimits::default()
        },
    );
    let barriers: Vec<BarrierId> = (0..limit + 6)
        .map(|n| world.protocol(A, ballot(1), promise(1 + n as u64)))
        .collect();

    let report = world.store.append_pending().unwrap();
    assert_eq!(report.appends, 1);
    assert_eq!(report.journaled, limit);
    assert_eq!(world.store.queued(A), 6);
    let report = world.store.append_pending().unwrap();
    assert_eq!(report.journaled, 6);
    assert_eq!(world.store.queued(A), 0);
    // In submission order, at consecutive sequences, across the two
    // groups.
    assert_eq!(
        report.events.last(),
        Some(&StorageEvent::JournalDurable {
            barrier_id: *barriers.last().unwrap(),
            journal_seq: seq(2 + (limit + 6) as u64),
        })
    );
    world.store.materialize().unwrap();
    let cut = world.store.recovery_cut(A).unwrap();
    assert_eq!(
        read_protocol(&cut, epoch(), ViewBudget::default())
            .unwrap()
            .promise
            .unwrap()
            .promised,
        ballot(1 + (limit + 5) as u64)
    );
}

#[test]
fn a_record_over_the_group_budget_takes_the_bounded_large_record_path_alone() {
    let mut world = World::with_domains(&[A, B]);
    let big = vec![kv_update(
        b"big",
        &vec![0x5a; GroupLimits::DEFAULT.max_bytes],
    )];
    let large = world.protocol(A, ballot(1), big);
    let small = world.protocol(B, ballot(1), promise(1));
    let report = world.store.append_pending().unwrap();
    assert_eq!(report.appends, 1);
    assert_eq!(report.journaled, 1);
    assert_eq!(
        report.events,
        vec![StorageEvent::JournalDurable {
            barrier_id: large,
            journal_seq: seq(3),
        }],
        "the oversized record is admitted alone, never split"
    );
    let report = world.store.append_pending().unwrap();
    assert_eq!(report.journaled, 1);
    assert_eq!(report.events[0].barrier(), Some(small));
}

#[test]
fn an_ambiguous_append_is_reconciled_from_the_actual_durable_head_and_never_blind_retried() {
    for applied in [true, false] {
        let mut world = World::new();
        let barrier = world.protocol(A, ballot(1), promise(1));
        world
            .store
            .journal_mut()
            .unwrap()
            .script_append(AppendScript::Indeterminate { applied });
        let report = world.store.append_pending().unwrap();
        assert!(report.indeterminate);
        assert!(
            report.events.is_empty(),
            "an unknown outcome completes nothing and fails nothing"
        );
        assert_eq!(world.store.status(A), Some(DomainStatus::JournalUncertain));

        // Nothing new is admitted and no cut may be taken while submitted
        // work is unresolved: a timeout never proves absence.
        let next = world.barriers.allocate();
        assert_eq!(
            world.store.submit(Submission {
                domain: A,
                ballot: ballot(2),
                kind: TransitionKind::Protocol,
                batch: PersistBatch {
                    barrier: next,
                    base: None,
                    updates: promise(2),
                },
            }),
            Err(SubmitRefused::NotReady(DomainStatus::JournalUncertain))
        );
        assert!(matches!(
            world.store.recovery_cut(A),
            Err(CutError::WorkOutstanding { .. })
        ));

        let appends = world.store.journal().appends();
        let report = world.store.reconcile(A).unwrap();
        assert_eq!(
            world.store.journal().appends(),
            appends,
            "reconciliation reads the durable head; it never rewrites the batch"
        );
        if applied {
            assert_eq!(
                report.events,
                vec![StorageEvent::JournalDurable {
                    barrier_id: barrier,
                    journal_seq: seq(3),
                }]
            );
            assert_eq!(world.store.frontiers(A).unwrap().durable(), seq(3));
        } else {
            assert_eq!(
                report.events,
                vec![StorageEvent::Failed {
                    barrier_id: barrier,
                    error: StorageError::DefinitelyNotCommitted,
                }],
                "an append that did not happen fails its barrier"
            );
            assert_eq!(world.store.frontiers(A).unwrap().durable(), seq(2));
        }
        assert_eq!(world.store.status(A), Some(DomainStatus::Ready));
    }
}

#[test]
fn an_ambiguous_projection_commit_is_resolved_from_the_stamp_not_by_retrying_the_batch() {
    for applied in [true, false] {
        let mut world = World::new();
        let barrier = world.protocol(A, ballot(1), promise(1));
        world.store.append_pending().unwrap();
        world
            .store
            .projection(A)
            .unwrap()
            .script_commit(CommitScript::Indeterminate { applied });
        let report = world.store.materialize().unwrap();
        assert!(report.indeterminate);
        assert!(report.events.is_empty());
        assert_eq!(
            world.store.status(A),
            Some(DomainStatus::MaterializationUncertain)
        );
        // Native visibility may run ahead of the completion callback; the
        // gate holds such a view instead of publishing it.
        let held = world.store.reader(A).unwrap().snapshot();
        match held {
            Ok(gated) => assert_eq!(gated.store_seq().journal_seq(), seq(2)),
            Err(e) => assert!(
                matches!(e, coord_storage::ViewError::AheadOfCompletion { .. }),
                "unexpected view error: {e:?}"
            ),
        }

        let report = world.store.reconcile(A).unwrap();
        assert_eq!(
            report.events,
            vec![StorageEvent::Materialized {
                barrier_id: barrier,
                journal_seq: seq(3),
            }],
            "present or absent, the durable record is materialized exactly once"
        );
        assert_eq!(world.store.status(A), Some(DomainStatus::Ready));
        assert_eq!(world.store.frontiers(A).unwrap().materialized(), seq(3));
    }
}

#[test]
fn a_recovery_cut_held_behind_materialization_still_summarizes_every_voting_obligation() {
    let mut world = World::new();
    // Sequence 3: a promise that materializes normally.
    world.protocol(A, ballot(7), promise(7));
    world.store.flush().unwrap();
    // Sequence 4: a vote that is durable in the journal but deliberately
    // left unmaterialized, exactly the Section 4.8 counterexample.
    let vote = derived_command(1);
    let record = CommandRecord {
        phase: Phase::Accept,
        deps: Vec::new(),
        keys: vec![b"k".to_vec()],
        payload: Some(Digest32([0x5; 32])),
        paths: Vec::new(),
        path: Digest32([0x6; 32]),
        synced_seq: None,
    };
    world.protocol(
        A,
        ballot(7),
        vec![
            dependency_update(epoch(), &vote, &record).unwrap(),
            payload_update(&vote, &payload_of(1)).unwrap(),
        ],
    );
    world.store.append_pending().unwrap();
    assert_eq!(world.store.frontiers(A).unwrap().materialized(), seq(3));
    assert_eq!(world.store.frontiers(A).unwrap().durable(), seq(4));

    // The projection alone omits the obligation.
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    let materialized = read_protocol(gated.view(), epoch(), ViewBudget::default()).unwrap();
    assert!(materialized.records.is_empty());
    assert_eq!(materialized.promise.unwrap().promised, ballot(7));

    // The authoritative cut includes it without waiting for the projection.
    let cut = world.store.recovery_cut(A).unwrap();
    assert_eq!(cut.materialized(), seq(3));
    assert_eq!(cut.durable(), seq(4));
    let summary = read_protocol(&cut, epoch(), ViewBudget::default()).unwrap();
    assert_eq!(
        summary.promise.as_ref().map(|p| p.promised),
        Some(ballot(7))
    );
    assert_eq!(summary.records, vec![(vote, record)]);

    // Materializing the suffix produces exactly the same summary: the cut
    // anticipated the state, it did not invent any.
    world.store.materialize().unwrap();
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    assert_eq!(
        read_protocol(gated.view(), epoch(), ViewBudget::default()).unwrap(),
        summary
    );
}

#[test]
fn a_late_old_ballot_completion_updates_bookkeeping_but_never_authorizes_a_new_vote() {
    let mut world = World::new();
    // Over the ordinary group budget, so it is appended alone and the
    // transition behind it stays queued (task-d47 groups the rest).
    let mut large = promise(7);
    large.push(kv_update(
        b"big",
        &vec![0x5a; GroupLimits::DEFAULT.max_bytes],
    ));
    let old = world.protocol(A, ballot(7), large);
    // A second old-ballot transition is queued but not submitted yet.
    let queued = world.protocol(A, ballot(7), promise(7));
    // The first append is submitted and its outcome is unknown when the
    // replica promises a higher ballot.
    world
        .store
        .journal_mut()
        .unwrap()
        .script_append(AppendScript::Indeterminate { applied: true });
    let report = world.store.append_pending().unwrap();
    assert!(report.indeterminate);

    let mut outbox = Outbox::new(BOOT);
    outbox.publish(PendingSend {
        context: EffectContext {
            domain: A,
            replica_incarnation: inc(),
            boot_id: BOOT,
            configuration: epoch(),
            ballot: ballot(7),
            required_journal_seq: seq(3),
        },
        requires: vec![old],
        to: PeerId {
            replica: ReplicaId([0x33; 16]),
            incarnation: inc(),
        },
        frame: vec![1, 2, 3],
    });

    // Admission of the obsolete ballot closes. Queued old-ballot work is
    // refused explicitly, so no barrier is left waiting; the append already
    // submitted is left to its own outcome.
    let refused = world.store.fence(A, ballot(9)).unwrap();
    assert_eq!(
        refused,
        vec![StorageEvent::Failed {
            barrier_id: queued,
            error: StorageError::DefinitelyNotCommitted,
        }]
    );

    // The late completion of the already-submitted append arrives.
    let report = world.store.reconcile(A).unwrap();
    assert_eq!(
        report.events,
        vec![StorageEvent::JournalDurable {
            barrier_id: old,
            journal_seq: seq(3),
        }]
    );
    for event in &report.events {
        assert!(outbox.observe(event), "durability bookkeeping is updated");
    }
    assert!(outbox.is_durable(&old));
    // It authorizes nothing new: the vote is dropped as obsolete.
    assert!(outbox.release(&ballot(9)).is_empty());
    let dropped = outbox.take_dropped();
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].1, ReleaseError::ObsoleteBallot);

    // A newly submitted old-ballot transition is refused outright.
    let another = world.barriers.allocate();
    assert_eq!(
        world.store.submit(Submission {
            domain: A,
            ballot: ballot(7),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier: another,
                base: None,
                updates: promise(7),
            },
        }),
        Err(SubmitRefused::ObsoleteBallot {
            promised: ballot(9)
        })
    );

    // The obligation is nonetheless part of the domain's durable cut.
    world.store.materialize().unwrap();
    let cut = world.store.recovery_cut(A).unwrap();
    assert_eq!(
        read_protocol(&cut, epoch(), ViewBudget::default())
            .unwrap()
            .promise
            .unwrap()
            .promised,
        ballot(7)
    );
}

#[test]
fn fencing_refuses_a_retained_application_whose_base_names_a_refused_position() {
    let mut world = World::new();
    world.protocol(A, ballot(1), promise(1));
    world.store.flush().unwrap();
    // An old-ballot application is queued, and a newer-ballot successor
    // is planned against the position it would establish.
    let obsolete = world.application(A, 1, position(1), vec![kv_update(b"k", b"v1")]);
    let successor = world.application(A, 2, position(2), vec![kv_update(b"k", b"v2")]);
    let before = world.store.application_base(A).unwrap();
    assert_eq!(before.execution_position, position(2));

    // Fencing refuses the obsolete application. Its position is gone
    // from the history the stream will hold, so the successor, which
    // named that position as its base, no longer extends anything: kept,
    // it would be journaled and then quarantine the domain at
    // materialization. It is refused too, so it is replanned. The promise
    // is in the applications' own epoch, so the successor is refused for
    // its base alone, not as obsolete.
    let promised = Ballot {
        epoch: before.configuration,
        number: 2,
        leader: REPLICA,
    };
    let refused = world.store.fence(A, promised).unwrap();
    let failed: BTreeSet<BarrierId> = refused
        .iter()
        .map(|e| match e {
            StorageEvent::Failed {
                barrier_id,
                error: StorageError::DefinitelyNotCommitted,
            } => *barrier_id,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(failed, BTreeSet::from([obsolete, successor]));
    assert_eq!(world.store.queued(A), 0);
    assert_eq!(world.store.queued_bytes(A), 0);
    // The base the domain reports is the journaled one, and a command
    // replanned from it goes through the whole pipeline.
    let base = world.store.application_base(A).unwrap();
    assert_eq!(base.execution_position, ExecutionPosition::ZERO);
    let replanned = world.application(A, 2, position(1), vec![kv_update(b"k", b"v1")]);
    let report = world.store.flush().unwrap();
    assert_eq!(world.store.status(A), Some(DomainStatus::Ready));
    assert!(
        report.events.iter().any(|e| matches!(
            e,
            StorageEvent::Materialized { barrier_id, .. } if *barrier_id == replanned
        )),
        "{:?}",
        report.events
    );
    assert_eq!(
        world.store.application_base(A).unwrap().execution_position,
        position(1)
    );
}

#[test]
fn a_boot_record_that_is_definitely_not_written_leaves_the_domain_detached() {
    // The domain was inserted before its boot record was appended and
    // stayed attached and ready when the append definitely failed: the
    // caller got an error, a retry got `AlreadyAttached`, and readers and
    // submissions served a boot the stream never recorded.
    let mut journal = ModelJournal::new();
    journal.script_append(AppendScript::DefinitelyNotCommitted);
    let mut store = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    assert!(matches!(
        store.attach(A, shard(), ModelEngine::new()),
        Err(JournaledError::Journal(JournalFailure::Definite(_)))
    ));
    assert_eq!(store.status(A), None, "nothing serves an unrecorded boot");
    assert!(store.reader(A).is_none());
    assert!(store.attached().is_empty());

    // The retry attaches afresh and records the boot.
    let stream = store.attach(A, shard(), ModelEngine::new()).unwrap();
    assert_eq!(store.status(A), Some(DomainStatus::Ready));
    assert_eq!(
        store.journal().records(stream).len(),
        2,
        "genesis and boot are durable"
    );
}

#[test]
fn fencing_one_domain_never_drains_packets_or_blocks_another_domain() {
    let mut world = World::with_domains(&[A, B]);
    // B keeps proposing while A is fenced; the two share one journal and
    // one grouped write, and nothing waits for a cross-domain barrier.
    let fenced = world.store.fence(A, ballot(9)).unwrap();
    assert!(fenced.is_empty());
    assert_eq!(world.store.fenced_at(A), Some(ballot(9)));
    assert_eq!(world.store.fenced_at(B), None);

    let old = world.barriers.allocate();
    assert!(matches!(
        world.store.submit(Submission {
            domain: A,
            ballot: ballot(1),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier: old,
                base: None,
                updates: promise(1),
            },
        }),
        Err(SubmitRefused::ObsoleteBallot { .. })
    ));
    let fresh = world.protocol(A, ballot(9), promise(9));
    let unrelated = world.protocol(B, ballot(1), promise(1));
    let report = world.store.flush().unwrap();
    assert_eq!(report.appends, 1, "one group still serves both domains");
    assert_eq!(report.journaled, 2);
    assert_eq!(report.materialized, 2);
    let completed: BTreeSet<BarrierId> = report
        .events
        .iter()
        .filter_map(StorageEvent::barrier)
        .collect();
    assert_eq!(completed, BTreeSet::from([fresh, unrelated]));

    // A's cut is available while B has work of its own queued: no global
    // drain and no cross-domain election barrier.
    world.protocol(B, ballot(1), promise(2));
    assert!(world.store.recovery_cut(A).is_ok());
    assert_eq!(world.store.queued(B), 1);
}

#[test]
fn replay_restores_the_exact_state_results_and_events_from_the_records_alone() {
    // Two identical runs. The reference materializes as it goes; the
    // replayed one crashes with the journal ahead of the projection and
    // recovers at attach from the durable records only.
    let reference = run_workload(true);
    let replayed = run_workload(false);
    assert_eq!(reference, replayed);
    assert!(
        reference.iter().any(|(collection, ..)| *collection
            == coord_store_api::registry::Collection::EventsV1.id().0),
        "the workload writes revision events"
    );
}

/// The journaled store's open builds the key index it publishes (task-d105;
/// #245 review): a restarted voter reads past revisions through it, and
/// without the build it would find no key there. Event rows materialized
/// before the restart, and those of records replayed at the attach when
/// the projection was left behind, are in the index after it, as the
/// projection holds them.
#[test]
fn the_journaled_stores_open_builds_the_key_index_from_the_projection() {
    for materialize_inline in [true, false] {
        let next = workload_store(materialize_inline);
        let view = next.reader(A).unwrap().recovery_snapshot().unwrap();
        let live = view
            .with_kv_index(coord_storage::kv_index::KvIndex::clone)
            .unwrap();
        assert_eq!(
            live.versions(),
            4,
            "inline {materialize_inline}: the four event rows of the workload"
        );
        assert_eq!(
            live,
            coord_storage::kv_index::KvIndex::build(view.view()).unwrap(),
            "inline {materialize_inline}"
        );
    }
}

/// Journal a fixed workload of protocol transitions and application
/// outcomes. When `materialize_inline` is false the projection is left
/// behind and the pipeline is reopened, which replays `(M, J]`.
fn run_workload(materialize_inline: bool) -> Vec<(u16, Vec<u8>, Vec<u8>)> {
    let store = workload_store(materialize_inline);
    let mut rows = store.projection(A).unwrap().durable_rows();
    rows.extend(event_rows(&store));
    rows
}

/// The event rows of `A`, which the store keeps in its log and reads through
/// its views (task-d117, step 4). This workload compacts nothing, so the
/// projection has none.
fn event_rows(store: &JournaledStore<ModelJournal, ModelEngine>) -> Vec<(u16, Vec<u8>, Vec<u8>)> {
    let events = coord_store_api::registry::Collection::EventsV1.id();
    let all = coord_store_api::engine::ScanRequest::all(1000, 1 << 24);
    let projection = store.reader(A).unwrap().projection_snapshot().unwrap();
    let there = projection.view().scan_page(events, &all).unwrap();
    assert!(there.rows.is_empty(), "an event row in the projection");
    let view = store.reader(A).unwrap().snapshot().unwrap();
    let page = view.view().scan_page(events, &all).unwrap();
    assert!(page.exhausted);
    let rows = page.rows.into_iter();
    rows.map(|row| (events.0, row.key, row.value)).collect()
}

/// [`run_workload`]'s store, reopened and attached after the boot ends.
fn workload_store(materialize_inline: bool) -> JournaledStore<ModelJournal, ModelEngine> {
    let mut world = World::new();
    let events = coord_store_api::registry::Collection::EventsV1.id();
    for step in 1..=4u64 {
        world.protocol(A, ballot(step), promise(step));
        if materialize_inline {
            world.store.flush().unwrap();
        } else {
            world.store.append_pending().unwrap();
        }
        world.application(
            A,
            step,
            position(step),
            vec![
                kv_update(format!("key-{step}").as_bytes(), b"value"),
                // A real event row: lowering reads each one into the key
                // index (task-d105).
                StoreUpdate {
                    collection: events,
                    key: coord_storage::codecs::event_key(KvRevision::new(step).unwrap(), 0),
                    value: Some(
                        coord_storage::codecs::encode_event(
                            &coord_storage::codecs::EventRecordV1 {
                                kind: coord_state::KvEventKind::Put,
                                namespace: NamespaceId([0; 16]),
                                key: format!("key-{step}").into_bytes(),
                                entry: Some(coord_state::KvEntry {
                                    value: b"value".to_vec(),
                                    create_revision: KvRevision::new(step).unwrap(),
                                    mod_revision: KvRevision::new(step).unwrap(),
                                    version: 1,
                                    lease: None,
                                    lease_generation: None,
                                }),
                                prev: None,
                            },
                        )
                        .unwrap(),
                    ),
                },
                // Its payload, then its executed row, which moves the
                // payload to the position (task-d113, step 2).
                StoreUpdate {
                    collection: coord_store_api::registry::Collection::PayloadV1.id(),
                    key: command(step as u8).as_bytes().to_vec(),
                    value: Some(vec![step as u8; 16]),
                },
                coord_storage::retry::executed_update(
                    &command(step as u8),
                    position(step),
                    None,
                    coord_types::identity::Digest32([step as u8; 32]),
                )
                .unwrap(),
            ],
        );
        if materialize_inline {
            world.store.flush().unwrap();
        } else {
            world.store.append_pending().unwrap();
        }
    }
    let frontiers = world.store.frontiers(A).unwrap();
    if materialize_inline {
        assert_eq!(frontiers.materialized(), frontiers.durable());
    } else {
        assert!(frontiers.materialized() < frontiers.durable());
    }
    // The boot ends. The next one recovers from what is actually durable.
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x88; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    next.attach(A, shard(), engine).unwrap();
    let recovered = next.frontiers(A).unwrap();
    assert_eq!(recovered.materialized(), recovered.durable());
    assert_eq!(next.status(A), Some(DomainStatus::Ready));
    next
}

/// The four application updates of [`workload_store`]'s step `step`: a
/// put, its event row, the payload and the executed row that moves it.
fn workload_updates(step: u64) -> Vec<StoreUpdate> {
    let events = coord_store_api::registry::Collection::EventsV1.id();
    vec![
        kv_update(format!("key-{step}").as_bytes(), b"value"),
        StoreUpdate {
            collection: events,
            key: coord_storage::codecs::event_key(KvRevision::new(step).unwrap(), 0),
            value: Some(
                coord_storage::codecs::encode_event(&coord_storage::codecs::EventRecordV1 {
                    kind: coord_state::KvEventKind::Put,
                    namespace: NamespaceId([0; 16]),
                    key: format!("key-{step}").into_bytes(),
                    entry: Some(coord_state::KvEntry {
                        value: b"value".to_vec(),
                        create_revision: KvRevision::new(step).unwrap(),
                        mod_revision: KvRevision::new(step).unwrap(),
                        version: 1,
                        lease: None,
                        lease_generation: None,
                    }),
                    prev: None,
                })
                .unwrap(),
            ),
        },
        StoreUpdate {
            collection: coord_store_api::registry::Collection::PayloadV1.id(),
            key: command(step as u8).as_bytes().to_vec(),
            value: Some(vec![step as u8; 16]),
        },
        coord_storage::retry::executed_update(
            &command(step as u8),
            position(step),
            None,
            Digest32([step as u8; 32]),
        )
        .unwrap(),
    ]
}

/// How [`regrouped`] rewrites the run of application records.
#[derive(Clone, Copy, Debug)]
enum Form {
    /// The next `n` outcomes as one group record.
    Group(usize),
    /// The next outcome as its own record, as it was written.
    Single,
}

/// Four promises, then four application outcomes in a row, journaled and
/// left unmaterialized, so the next boot replays every outcome. Returns
/// the journal, the projection, and how many records precede the
/// outcomes.
fn outcomes_unmaterialized() -> (ModelJournal, ModelEngine, usize) {
    let mut world = World::new();
    for step in 1..=4u64 {
        world.protocol(A, ballot(step), promise(step));
        world.store.append_pending().unwrap();
    }
    for step in 1..=4u64 {
        world.application(A, 4, position(step), workload_updates(step));
        world.store.append_pending().unwrap();
    }
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;
    let stream = journal_stream(&journal);
    let records = journal.records(stream);
    let prefix = records.len() - 4;
    assert!(
        records[prefix..]
            .iter()
            .all(|r| matches!(r.body(), RecordBody::ApplicationOutcome { .. })),
        "the last four records are the outcomes"
    );
    (journal, engine, prefix)
}

fn journal_stream(journal: &ModelJournal) -> coord_journal_api::stream::StorageStreamId {
    // One domain, one stream: the one the boot record names.
    let mut streams = BTreeSet::new();
    for id in 0..64 {
        if let Ok(stream) = coord_journal_api::stream::StorageStreamId::from_durable(id)
            && !journal.records(stream).is_empty()
        {
            streams.insert(stream);
        }
    }
    assert_eq!(streams.len(), 1, "one stream");
    streams.into_iter().next().unwrap()
}

/// The journal of [`outcomes_unmaterialized`] with its outcomes rewritten
/// in the given forms, sealed at [`JOURNAL_RECORD_FORMAT_GROUPS`]: what the
/// writer of groups (step 1b) would have left.
fn regrouped(journal: &mut ModelJournal, prefix: usize, forms: &[Form]) {
    let stream = journal_stream(journal);
    let records = journal.records(stream).to_vec();
    let mut outcomes = records[prefix..].iter();
    let mut last = records[prefix - 1].clone();
    journal.truncate_records(stream, prefix);
    let mut place = |body: RecordBody, last: &mut JournalRecordV1| {
        let record = JournalRecordV1::seal_as(
            JOURNAL_RECORD_FORMAT_GROUPS,
            RecordDraft {
                origin: *last.origin(),
                seq: last.seq().checked_next().unwrap(),
                predecessor: last.digest(),
                body,
            },
        )
        .unwrap();
        journal.inject_record(stream, record.clone());
        *last = record;
    };
    for form in forms {
        match *form {
            Form::Single => place(outcomes.next().unwrap().body().clone(), &mut last),
            Form::Group(n) => {
                let (mut context, mut base) = (None, None);
                let (mut group, mut updates) = (Vec::new(), Vec::new());
                for record in outcomes.by_ref().take(n) {
                    let RecordBody::ApplicationOutcome {
                        context: c,
                        base: b,
                        position,
                        revision,
                        result_digest,
                        updates: u,
                    } = record.body()
                    else {
                        panic!("an outcome")
                    };
                    assert_eq!(*context.get_or_insert(*c), *c, "one context a group");
                    base.get_or_insert(*b);
                    group.push(GroupOutcomeV1 {
                        position: *position,
                        revision: *revision,
                        result_digest: *result_digest,
                        updates: u.len() as u32,
                    });
                    updates.extend(u.iter().cloned());
                }
                assert_eq!(group.len(), n);
                place(
                    RecordBody::ApplicationGroup {
                        context: context.unwrap(),
                        base: base.unwrap(),
                        outcomes: group,
                        updates,
                    },
                    &mut last,
                );
            }
        }
    }
    assert!(outcomes.next().is_none(), "every outcome placed");
}

/// The projection's rows but its stamp, which names the last record by
/// its sequence and digest, and the tails' coverage, which is that sequence
/// (task-d116): those differ between the two forms, and nothing else
/// may.
fn rows_but_the_stamp(
    store: &JournaledStore<ModelJournal, ModelEngine>,
) -> Vec<(u16, Vec<u8>, Vec<u8>)> {
    let meta = coord_store_api::registry::Collection::MetaV1.id().0;
    let projection = store.projection(A).unwrap().durable_rows();
    projection
        .into_iter()
        .chain(event_rows(store))
        .filter(|(c, k, _)| {
            !(*c == meta
                && (k.as_slice() == coord_store_api::registry::meta_fields::APPLIED_STAMP
                    || k.as_slice() == coord_store_api::registry::meta_fields::TAILS_THROUGH))
        })
        .collect()
}

/// Reopen over `journal`, replay, then run a fifth command on the frontier
/// the replay leaves.
fn replay_and_continue(
    journal: ModelJournal,
    engine: ModelEngine,
) -> JournaledStore<ModelJournal, ModelEngine> {
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x88; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    next.attach(A, shard(), engine).unwrap();
    let recovered = next.frontiers(A).unwrap();
    assert_eq!(recovered.materialized(), recovered.durable());
    assert_eq!(next.status(A), Some(DomainStatus::Ready));
    // The outcomes extend the initial configuration (`World::application`),
    // and comparing the rows holds a grouped journal's frontier to the
    // per-command one's configuration as well.
    assert_eq!(
        next.application_base(A).map(|base| base.execution_position),
        Some(position(4)),
        "the replay leaves the frontier at the last outcome's position"
    );
    let mut world = World {
        store: next,
        barriers: BarrierAllocator::new(inc(), BootId([0x88; 16])),
    };
    world.application(A, 4, position(5), workload_updates(5));
    world.store.flush().unwrap();
    let frontiers = world.store.frontiers(A).unwrap();
    assert_eq!(frontiers.materialized(), frontiers.durable());
    world.store
}

/// A journal holding groups of application outcomes replays to the same
/// state as one holding a record a command, and the store goes on from
/// there (the batching-rule doc's 10.7, step 1a). This build writes no
/// group; the journals here are rewritten as its successor would write
/// them: one group of four, groups of one, and groups beside per-command
/// records.
#[test]
fn a_journal_of_grouped_outcomes_replays_to_the_state_of_per_command_records() {
    let (journal, engine, _) = outcomes_unmaterialized();
    let reference = replay_and_continue(journal, engine);
    let expected = rows_but_the_stamp(&reference);
    assert!(
        expected
            .iter()
            .any(|(c, ..)| *c == coord_store_api::registry::Collection::EventsV1.id().0),
        "the workload writes revision events"
    );
    for forms in [
        &[Form::Group(4)][..],
        &[
            Form::Group(1),
            Form::Group(1),
            Form::Group(1),
            Form::Group(1),
        ],
        &[Form::Group(2), Form::Single, Form::Single],
        &[Form::Single, Form::Group(3)],
        &[Form::Single, Form::Group(2), Form::Single],
    ] {
        let (mut journal, engine, prefix) = outcomes_unmaterialized();
        regrouped(&mut journal, prefix, forms);
        assert_eq!(
            journal.records(journal_stream(&journal)).len(),
            prefix + forms.len(),
            "{forms:?}: a record a form"
        );
        let store = replay_and_continue(journal, engine);
        assert_eq!(rows_but_the_stamp(&store), expected, "{forms:?}");
    }
}

/// The stream a voter leaves when it goes back from its successor to
/// this build: genesis and promises at format 1, the outcomes at 2 as its
/// successor wrote them, and this build's next command at 1 again. It
/// opens, and opens again after that, each time with the frontier at the
/// fifth command and the per-command journal's rows, but for the stamp
/// (the batching-rule doc's 10.7, step 1a; review's scratch test on #286).
#[test]
fn a_stream_of_formats_one_two_one_opens_and_opens_again() {
    fn reopen(
        journal: ModelJournal,
        engine: ModelEngine,
    ) -> JournaledStore<ModelJournal, ModelEngine> {
        let mut next = JournaledStore::open(
            journal,
            CLUSTER,
            REPLICA,
            inc(),
            BootId([0x99; 16]),
            JournalLimits::default(),
        )
        .unwrap();
        next.attach(A, shard(), engine).unwrap();
        let f = next.frontiers(A).unwrap();
        assert_eq!(f.materialized(), f.durable());
        assert_eq!(next.status(A), Some(DomainStatus::Ready));
        assert_eq!(
            next.application_base(A).map(|b| b.execution_position),
            Some(position(5))
        );
        next
    }
    let (journal, engine, _) = outcomes_unmaterialized();
    let (j, mut e) = replay_and_continue(journal, engine).into_parts();
    let reference = reopen(j, e.pop().unwrap().1);
    let expected = rows_but_the_stamp(&reference);
    for forms in [
        &[Form::Group(4)][..],
        &[Form::Single, Form::Group(2), Form::Single],
    ] {
        let (mut journal, engine, prefix) = outcomes_unmaterialized();
        regrouped(&mut journal, prefix, forms);
        let (j, mut e) = replay_and_continue(journal, engine).into_parts();
        let formats: Vec<u16> = j
            .records(journal_stream(&j))
            .iter()
            .map(|r| r.format())
            .collect();
        assert_eq!(formats[0], 1, "{formats:?}");
        assert!(formats.contains(&2), "{formats:?}");
        assert_eq!(
            *formats.last().unwrap(),
            1,
            "{formats:?}: this build writes 1"
        );
        let again = reopen(j, e.pop().unwrap().1);
        assert_eq!(rows_but_the_stamp(&again), expected, "{forms:?}");
        let (j, mut e) = again.into_parts();
        let third = reopen(j, e.pop().unwrap().1);
        assert_eq!(rows_but_the_stamp(&third), expected, "{forms:?}");
    }
}

/// A group whose base isn't the projection's frontier is refused at
/// replay, as a per-command outcome's would be: the record checks its
/// outcomes against one another, and the materializer checks the group
/// against what the projection holds.
#[test]
fn a_group_that_does_not_extend_the_projection_is_refused_at_replay() {
    let (mut journal, engine, prefix) = outcomes_unmaterialized();
    // The first outcome dropped: the group of the other three names a
    // base the projection never reached.
    let stream = journal_stream(&journal);
    let records = journal.records(stream).to_vec();
    journal.truncate_records(stream, prefix);
    let last = &records[prefix - 1];
    let RecordBody::ApplicationOutcome { context, base, .. } = records[prefix + 1].body() else {
        panic!("an outcome")
    };
    let mut group = Vec::new();
    let mut updates = Vec::new();
    for record in &records[prefix + 1..] {
        let RecordBody::ApplicationOutcome {
            position,
            revision,
            result_digest,
            updates: u,
            ..
        } = record.body()
        else {
            panic!("an outcome")
        };
        group.push(GroupOutcomeV1 {
            position: *position,
            revision: *revision,
            result_digest: *result_digest,
            updates: u.len() as u32,
        });
        updates.extend(u.iter().cloned());
    }
    let record = JournalRecordV1::seal_as(
        JOURNAL_RECORD_FORMAT_GROUPS,
        RecordDraft {
            origin: *last.origin(),
            seq: last.seq().checked_next().unwrap(),
            predecessor: last.digest(),
            body: RecordBody::ApplicationGroup {
                context: *context,
                base: *base,
                outcomes: group,
                updates,
            },
        },
    )
    .unwrap();
    journal.inject_record(stream, record);
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x88; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    let attached = next.attach(A, shard(), engine);
    let refused = matches!(
        attached,
        Err(JournaledError::Quarantined(what)) if what.contains("does not extend")
    ) || next.status(A) == Some(DomainStatus::Quarantined);
    assert!(
        refused,
        "a group past a gap is not replayed: {:?}",
        attached.err()
    );
}

#[test]
fn a_projection_ahead_of_the_journal_is_refused_rather_than_repaired() {
    let mut world = World::new();
    world.protocol(A, ballot(1), promise(1));
    world.store.flush().unwrap();
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;
    // A fresh journal with the same identity has no records at all, so the
    // surviving projection is ahead of it.
    let mut next = JournaledStore::open(
        ModelJournal::new(),
        CLUSTER,
        REPLICA,
        inc(),
        BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    assert!(matches!(
        next.attach(A, shard(), engine),
        Err(JournaledError::Quarantined(_))
    ));
    drop(journal);
}

/// Publish a checkpoint representing everything materialized in `A`,
/// journal three more transitions on top of it and end the boot. Returns
/// the pointer, the journal, the projection and the durable head as the
/// ending boot saw it.
fn end_a_boot_with_a_baseline() -> (
    CheckpointPointerV1,
    coord_storage::journaled::RecoveryImage,
    ModelJournal,
    ModelEngine,
    LocalJournalSeq,
) {
    let mut world = World::new();
    for step in 1..=3u64 {
        world.protocol(A, ballot(step), promise(step));
    }
    world.store.flush().unwrap();
    // The image is the caller's business; the store only needs the
    // pointer to be durable in its own stream.
    let represented = world.store.frontiers(A).unwrap().materialized();
    let pointer = CheckpointPointerV1 {
        origin: world.store.origin(A).unwrap(),
        represented,
        format: coord_journal_api::frontier::LOCAL_CHECKPOINT_FORMAT_V1,
        manifest_digest: Digest32([0x5a; 32]),
        checkpoint_id: Digest32([0x5b; 32]),
    };
    let image = world.store.recovery_image(A).expect("taken back");
    world.store.publish_checkpoint(A, &pointer).unwrap();
    for step in 4..=6u64 {
        world.protocol(A, ballot(step), promise(step));
    }
    world.store.flush().unwrap();
    let durable = world.store.frontiers(A).unwrap().durable();
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;
    (pointer, image, journal, engine, durable)
}

#[test]
fn attaching_with_the_recovered_baseline_counts_only_the_records_past_it() {
    let (pointer, image, journal, engine, durable) = end_a_boot_with_a_baseline();
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x88; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    let baseline = next
        .recovery_baseline(A)
        .unwrap()
        .expect("the published pointer selects");
    assert_eq!(baseline, pointer);
    assert_eq!(image.represented(), baseline.represented);
    next.attach_with_image(A, shard(), engine, image).unwrap();
    let recovered = next.frontiers(A).unwrap();
    assert_eq!(next.status(A), Some(DomainStatus::Ready));
    assert_eq!(
        recovered.checkpoint(),
        pointer.represented,
        "C survived the boot"
    );
    // Attaching appended this boot's lifecycle record, so `J` is one past
    // what the ending boot saw; what the baseline does not represent is
    // `J - N`, not the whole retained stream.
    assert_eq!(recovered.durable().get(), durable.get() + 1);
    assert_eq!(
        recovered.durable().get() - recovered.checkpoint().get(),
        durable.get() + 1 - pointer.represented.get()
    );
}

/// A baseline the projection has not applied is refused at attach: the
/// prefix through it may already be gone, and a replay from `M` could
/// not cross it.
#[test]
fn a_baseline_past_the_projection_is_refused_at_attach() {
    let (_pointer, _image, journal, engine, durable) = end_a_boot_with_a_baseline();
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x88; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    assert!(matches!(
        next.attach_with_image(A, shard(), engine, image_at(seq(durable.get() + 10))),
        Err(JournaledError::Frontier(_))
    ));
    assert_eq!(next.frontiers(A), None, "nothing was attached");
}

/// A recovery image at `at` holding nothing: what a pointer of a test's
/// own names, where the image itself is beside the point.
fn image_at(at: LocalJournalSeq) -> coord_storage::journaled::RecoveryImage {
    coord_storage::journaled::RecoveryImage {
        stamp: coord_store_api::envelope::AppliedStamp::new(
            coord_store_api::seq::StoreSeq::from_journal(at),
            Digest32([0; 32]),
        ),
        frontier: coord_storage::lowering::ExecutionFrontier::INITIAL,
        map: coord_storage::recovery_map::RecoveryMap::at(at.get()),
    }
}

/// Steps of the atomic-initialization exploration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// Read the conflict lookup and submit the initialization.
    Propose(usize),
    /// Write the journal group.
    Journal,
    /// Apply durable records to the projection.
    Materialize,
}

/// The conflict lookup a proposer performs: the commands installed at the
/// view that touch any of `keys`. A placeholder (a dependency row with no
/// bound payload) is never a processed command and never appears here.
fn conflict_lookup<V: OrderedRead>(view: &V, keys: &[Vec<u8>]) -> Vec<CommandId> {
    let recovered = read_protocol(view, epoch(), ViewBudget::default())
        .expect("installed state is complete at every yield point");
    recovered
        .records
        .iter()
        .filter(|(_, r)| r.payload.is_some() && r.keys.iter().any(|k| keys.contains(k)))
        .map(|(id, _)| *id)
        .collect()
}

/// Run one schedule of two conflicting proposals over the journal-first
/// pipeline, checking the invariants after every step. `split_install`
/// deliberately writes the dependency row and the payload row in two
/// separate transitions, which the checker must catch.
fn run_schedule(
    schedule: &[Step],
    split_install: bool,
) -> Result<BTreeMap<usize, Vec<CommandId>>, String> {
    let mut world = World::new();
    let keys = vec![b"k".to_vec()];
    let mut deps: BTreeMap<usize, Vec<CommandId>> = BTreeMap::new();
    let mut half: BTreeMap<usize, StoreUpdate> = BTreeMap::new();
    let mut journaled: BTreeSet<CommandId> = BTreeSet::new();
    let mut proposed: BTreeSet<usize> = BTreeSet::new();
    let mut steps: Vec<Step> = schedule.to_vec();
    // Drive to completion after the scripted prefix so every schedule ends
    // in the same terminal state.
    for _ in 0..8 {
        steps.extend([
            Step::Propose(0),
            Step::Propose(1),
            Step::Journal,
            Step::Materialize,
        ]);
    }
    for step in steps {
        match step {
            Step::Propose(i) => {
                if proposed.contains(&i) && !half.contains_key(&i) {
                    continue;
                }
                // A serial domain actor proposes only when its previous
                // transition is durable and applied.
                if world.store.queued(A) > 0 || world.store.unmaterialized(A) > 0 {
                    continue;
                }
                let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
                if let Some(payload) = half.remove(&i) {
                    drop(gated);
                    world.protocol(A, ballot(1), vec![payload]);
                    continue;
                }
                let id = derived_command(i as u64 + 1);
                let found = conflict_lookup(gated.view(), &keys);
                drop(gated);
                let record = CommandRecord {
                    phase: Phase::PreAccept,
                    deps: found.clone(),
                    keys: keys.clone(),
                    payload: Some(Digest32([i as u8; 32])),
                    paths: Vec::new(),
                    path: Digest32([0x9; 32]),
                    synced_seq: None,
                };
                let dependency = dependency_update(epoch(), &id, &record).unwrap();
                let payload = payload_update(&id, &payload_of(i as u64 + 1)).unwrap();
                deps.insert(i, found);
                proposed.insert(i);
                journaled.insert(id);
                if split_install {
                    half.insert(i, payload);
                    world.protocol(A, ballot(1), vec![dependency]);
                } else {
                    world.protocol(A, ballot(1), vec![dependency, payload]);
                }
            }
            Step::Journal => {
                world.store.append_pending().unwrap();
            }
            Step::Materialize => {
                world.store.materialize().unwrap();
            }
        }
        let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
        match read_protocol(gated.view(), epoch(), ViewBudget::default()) {
            Ok(recovered) => {
                for (id, _) in &recovered.records {
                    if !journaled.contains(id) {
                        return Err(format!("{id:?} is visible without a durable record"));
                    }
                }
            }
            Err(e) => return Err(format!("half-installed state is visible: {e}")),
        }
    }
    Ok(deps)
}

/// Every distinct arrangement of the multiset of steps.
fn arrangements(items: &[Step]) -> Vec<Vec<Step>> {
    if items.is_empty() {
        return vec![Vec::new()];
    }
    let mut out = Vec::new();
    let mut used: Vec<Step> = Vec::new();
    for (i, item) in items.iter().enumerate() {
        if used.contains(item) {
            continue;
        }
        used.push(*item);
        let mut rest = items.to_vec();
        rest.remove(i);
        for mut tail in arrangements(&rest) {
            let mut one = vec![*item];
            one.append(&mut tail);
            out.push(one);
        }
    }
    out
}

#[test]
fn atomic_initialization_and_conflict_lookup_hold_under_every_yielding_schedule() {
    let prefix = [
        Step::Propose(0),
        Step::Propose(1),
        Step::Journal,
        Step::Journal,
        Step::Materialize,
        Step::Materialize,
    ];
    let schedules = arrangements(&prefix);
    assert_eq!(schedules.len(), 180, "every interleaving is explored");
    for schedule in &schedules {
        let deps = run_schedule(schedule, false).unwrap_or_else(|e| panic!("{schedule:?}: {e}"));
        let first = deps.get(&0).cloned().unwrap_or_default();
        let second = deps.get(&1).cloned().unwrap_or_default();
        let a_on_b = first.contains(&derived_command(2));
        let b_on_a = second.contains(&derived_command(1));
        assert!(
            a_on_b ^ b_on_a,
            "{schedule:?}: conflicting proposals must be ordered exactly one way"
        );
    }
}

#[test]
fn a_split_installation_is_detected_by_the_same_checker() {
    let prefix = [
        Step::Propose(0),
        Step::Propose(1),
        Step::Journal,
        Step::Journal,
        Step::Materialize,
        Step::Materialize,
    ];
    let caught = arrangements(&prefix)
        .iter()
        .filter(|schedule| run_schedule(schedule, true).is_err())
        .count();
    assert!(
        caught > 0,
        "splitting the installation must be visible to the invariant checker"
    );
}

#[test]
fn a_stale_application_base_is_refused_before_anything_is_journaled() {
    let mut world = World::new();
    world.application(A, 1, position(1), vec![kv_update(b"a", b"1")]);
    world.store.flush().unwrap();
    let barrier = world.barriers.allocate();
    let stale = ApplyBase {
        configuration: ConfigurationEpoch::ZERO,
        execution_position: ExecutionPosition::ZERO,
    };
    let appends = world.store.journal().appends();
    assert_eq!(
        world.store.submit(Submission {
            domain: A,
            ballot: Ballot {
                epoch: ConfigurationEpoch::ZERO,
                number: 1,
                leader: REPLICA,
            },
            kind: TransitionKind::Application {
                position: position(2),
                revision: None,
                result_digest: Digest32([2; 32]),
            },
            batch: PersistBatch {
                barrier,
                base: Some(stale),
                updates: vec![kv_update(b"a", b"2")],
            },
        }),
        Err(SubmitRefused::StaleBase {
            expected: ApplyBase {
                configuration: ConfigurationEpoch::ZERO,
                execution_position: position(1),
            }
        })
    );
    assert_eq!(world.store.journal().appends(), appends);
    // A batch from another boot is refused just as definitely.
    assert_eq!(
        world.store.submit(Submission {
            domain: A,
            ballot: ballot(1),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier: BarrierId {
                    node_generation: inc(),
                    boot_id: BootId([0xee; 16]),
                    sequence: 9,
                },
                base: None,
                updates: promise(1),
            },
        }),
        Err(SubmitRefused::WrongBoot)
    );
}

#[test]
fn the_pipeline_never_reports_a_store_sequence_that_is_not_the_materialized_record() {
    let mut world = World::new();
    world.protocol(A, ballot(1), promise(1));
    world.store.flush().unwrap();
    let applied = world.store.applied(A).unwrap();
    assert_eq!(applied.materialized, seq(3));
    assert_eq!(
        applied.store_seq().journal_seq(),
        world.store.frontiers(A).unwrap().materialized()
    );
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    assert_eq!(gated.meta().stamp.journal_seq(), seq(3));
    assert_eq!(gated.meta().stamp.last_batch_digest(), applied.last_digest);
}

#[test]
fn a_projection_that_refuses_a_materialization_holds_the_durable_record_and_retries_it() {
    let mut world = World::new();
    let barrier = world.protocol(A, ballot(1), promise(1));
    world.store.append_pending().unwrap();
    world
        .store
        .projection(A)
        .unwrap()
        .script_commit(CommitScript::DefinitelyNotCommitted);
    let report = world.store.materialize().unwrap();
    assert_eq!(report.materialized, 0);
    assert!(
        report.events.is_empty(),
        "a durable journal record is never reported as a failed batch"
    );
    assert_eq!(
        world.store.status(A),
        Some(DomainStatus::MaterializationDeferred)
    );
    assert_eq!(world.store.unmaterialized(A), 1);
    // No new work is admitted while the projection is behind.
    let blocked = world.barriers.allocate();
    assert_eq!(
        world.store.submit(Submission {
            domain: A,
            ballot: ballot(2),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier: blocked,
                base: None,
                updates: promise(2),
            },
        }),
        Err(SubmitRefused::NotReady(
            DomainStatus::MaterializationDeferred
        ))
    );
    // The held record is applied as soon as the projection accepts it.
    let report = world.store.materialize().unwrap();
    assert_eq!(
        report.events,
        vec![StorageEvent::Materialized {
            barrier_id: barrier,
            journal_seq: seq(3),
        }]
    );
    assert_eq!(world.store.status(A), Some(DomainStatus::Ready));
}

#[test]
fn queued_bytes_bound_admission_and_accepted_work_is_never_evicted() {
    let mut world = World::new();
    let big = vec![kv_update(b"wide", &vec![0x11; 200 * 1024])];
    let first = world.protocol(A, ballot(1), big.clone());
    assert!(world.store.queued_bytes(A) > 200 * 1024);
    // A second batch of the same size passes the count bound but not the
    // byte bound of a deliberately small budget.
    let small = JournalLimits {
        max_queued_bytes_per_domain: 256 * 1024,
        ..JournalLimits::default()
    };
    let mut tight =
        JournaledStore::open(ModelJournal::new(), CLUSTER, REPLICA, inc(), BOOT, small).unwrap();
    tight.attach(A, shard(), ModelEngine::new()).unwrap();
    let mut barriers = BarrierAllocator::new(inc(), BOOT);
    tight
        .submit(Submission {
            domain: A,
            ballot: ballot(1),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier: barriers.allocate(),
                base: None,
                updates: big.clone(),
            },
        })
        .unwrap();
    assert_eq!(
        tight.submit(Submission {
            domain: A,
            ballot: ballot(1),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier: barriers.allocate(),
                base: None,
                updates: big,
            },
        }),
        Err(SubmitRefused::QueueFull)
    );
    // The already accepted transition is untouched and still completes.
    assert_eq!(tight.queued(A), 1);
    let report = tight.flush().unwrap();
    assert_eq!(report.journaled, 1);
    assert_eq!(report.materialized, 1);
    assert_eq!(world.store.queued(A), 1);
    let report = world.store.flush().unwrap();
    assert_eq!(report.events[0].barrier(), Some(first));
}

#[test]
fn a_batch_that_could_never_become_a_valid_record_is_refused_at_submission() {
    let mut world = World::new();
    let barrier = world.barriers.allocate();
    assert_eq!(
        world.store.submit(Submission {
            domain: A,
            ballot: ballot(1),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier,
                base: None,
                updates: vec![kv_update(b"huge", &vec![0x7; 5 * 1024 * 1024])],
            },
        }),
        Err(SubmitRefused::Record(RecordError::ValueTooLong))
    );
    let many: Vec<StoreUpdate> = (0..40u32)
        .map(|i| kv_update(&i.to_be_bytes(), &vec![0x7; 128 * 1024]))
        .collect();
    assert_eq!(
        world.store.submit(Submission {
            domain: A,
            ballot: ballot(1),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier,
                base: None,
                updates: many,
            },
        }),
        Err(SubmitRefused::Record(RecordError::TooLarge))
    );
    assert_eq!(world.store.queued(A), 0);
}

#[test]
fn a_projection_error_never_loses_durable_redo_or_its_completions() {
    // The pending list is the only in-memory record of what the
    // projection still owes for records that are already durable in the
    // journal. Taking it and then failing a pre-commit step dropped that
    // responsibility while the domain stayed ready, so a later record
    // could stamp the projection past a record it had never applied, and
    // a restart would replay only what followed the stamp.
    for fault in ["begin_write", "lower_update", "meta_write"] {
        let mut world = World::new();
        // J1 is durable but not yet materialized. It carries a row of
        // its own, so a record that is skipped leaves a hole that a
        // later record cannot paper over.
        let mut first_batch = promise(1);
        first_batch.push(kv_update(b"row-from-j1", b"v"));
        let first = world.protocol(A, ballot(1), first_batch);
        let report = world.store.append_pending().unwrap();
        assert!(
            report.events.iter().any(|e| matches!(
                e,
                StorageEvent::JournalDurable { barrier_id, .. } if *barrier_id == first
            )),
            "{fault}: the record is durable"
        );

        let engine = world.store.projection(A).unwrap();
        match fault {
            "begin_write" => engine.inject_begin_write_error(),
            // The first write of the transaction is the first lowered
            // update; the projection metadata is written last.
            "lower_update" => engine.inject_write_error_at(1),
            // Two updates are lowered, then the metadata is written.
            _ => engine.inject_write_error_at(3),
        }
        let failed = world.store.materialize();
        assert!(failed.is_err(), "{fault}: the projection failed");

        // The redo is still owed, and the domain has not silently moved
        // on: the same records are applied when the fault clears.
        world.store.projection(A).unwrap().clear_injected_faults();
        let before = world.store.frontiers(A).unwrap();
        assert!(
            before.materialized() < before.durable(),
            "{fault}: nothing was materialized"
        );

        // A later record must not be stamped over the unapplied one.
        let mut second_batch = promise(2);
        second_batch.push(kv_update(b"row-from-j2", b"v"));
        world.protocol(A, ballot(2), second_batch);
        world.store.flush().unwrap();
        let after = world.store.frontiers(A).unwrap();
        assert_eq!(
            after.materialized(),
            after.durable(),
            "{fault}: both records were applied, in order"
        );
        // Both barriers completed, the first one included: its journal
        // completion was produced before the failing stage and is not
        // discarded with the error.
        let rows = world.store.projection(A).unwrap().durable_rows();
        for expected in [b"row-from-j1".as_slice(), b"row-from-j2".as_slice()] {
            assert!(
                rows.iter().any(|(_, key, _)| key.as_slice() == expected),
                "{fault}: {} was applied, not dropped",
                String::from_utf8_lossy(expected)
            );
        }
    }
}

#[test]
fn a_command_after_replay_continues_from_the_recovered_position() {
    // attach() set the application frontiers from the projection as it
    // was found, and replay never moved them. Recovered rows looked
    // right while the store still expected the pre-crash base: the next
    // correctly planned command was refused as stale, and a command
    // planned from application_base() carried a base the journal record
    // could no longer extend.
    let mut world = World::new();
    world.protocol(A, ballot(1), promise(1));
    world.store.flush().unwrap();
    // An application outcome is journaled but the projection never
    // commits it: the ordinary crash cut.
    world.application(A, 1, position(1), vec![kv_update(b"k", b"v1")]);
    world.store.append_pending().unwrap();
    let frontiers = world.store.frontiers(A).unwrap();
    assert!(frontiers.materialized() < frontiers.durable());

    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x88; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    next.attach(A, shard(), engine).unwrap();
    assert_eq!(next.status(A), Some(DomainStatus::Ready));

    // The recovered history, not the projection as it was found.
    let base = next.application_base(A).expect("attached");
    assert_eq!(
        base.execution_position,
        position(1),
        "the replayed outcome is the base the next command extends"
    );

    // And the next command actually succeeds at the next position.
    let barrier = BarrierId {
        node_generation: inc(),
        boot_id: BootId([0x88; 16]),
        sequence: 9,
    };
    next.submit(Submission {
        domain: A,
        ballot: Ballot {
            epoch: base.configuration,
            number: 2,
            leader: REPLICA,
        },
        kind: TransitionKind::Application {
            position: position(2),
            revision: None,
            result_digest: Digest32([2; 32]),
        },
        batch: PersistBatch {
            barrier,
            base: Some(base),
            updates: vec![kv_update(b"k", b"v2")],
        },
    })
    .expect("the command extends the recovered history");
    let report = next.flush().unwrap();
    assert!(
        report.events.iter().any(|e| matches!(
            e,
            StorageEvent::Materialized { barrier_id, .. } if *barrier_id == barrier
        )),
        "{:?}",
        report.events
    );
    assert_eq!(
        next.application_base(A).unwrap().execution_position,
        position(2)
    );
}

/// The seal of a configuration is recovered from its row, and the
/// authoritative cut sees it before the projection does (task-55).
///
/// This is what makes "a restart cannot resume old service" a property
/// of the store rather than of anything a process remembers: the seal
/// travels the same path as a promise -- durable in the journal, then
/// materialized -- and a recovery read at the cut includes it while the
/// projection still lags. A replica that read only the projection would
/// come back unsealed with a durable fence in its own journal.
#[test]
fn a_seal_is_recovered_from_its_row_and_the_cut_sees_it_before_the_projection() {
    let mut world = World::new();
    world.protocol(A, ballot(7), promise(7));
    world.store.flush().unwrap();

    let transition = coord_consensus::handoff::Transition {
        from: epoch(),
        to: ConfigurationEpoch::new(epoch().get() + 1).unwrap(),
        subject: Digest32([0xa1; 32]),
    };
    let record = SealRecordV1 {
        transition,
        at: ballot(7),
    };
    world.protocol(A, ballot(7), vec![seal_update(epoch(), &record).unwrap()]);
    world.store.append_pending().unwrap();

    // Durable, unmaterialized: the projection has not seen the fence.
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    assert_eq!(
        read_protocol(gated.view(), epoch(), ViewBudget::default())
            .unwrap()
            .seal,
        None
    );
    // The cut has.
    let cut = world.store.recovery_cut(A).unwrap();
    assert_eq!(
        read_protocol(&cut, epoch(), ViewBudget::default())
            .unwrap()
            .seal,
        Some(record)
    );

    // And materializing the suffix produces the same answer.
    world.store.materialize().unwrap();
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    let recovered = read_protocol(gated.view(), epoch(), ViewBudget::default()).unwrap();
    assert_eq!(recovered.seal, Some(record));
    assert_eq!(
        recovered.promise.as_ref().map(|p| p.promised),
        Some(ballot(7)),
        "a seal does not disturb the promise it was written beside"
    );

    // A replica that recovers it refuses every ballot of the epoch.
    let identity = coord_consensus::ConfigurationIdentity {
        cluster: ClusterId([1; 16]),
        domain: A,
        epoch: epoch(),
        voters: (0..3).map(|i| ReplicaId([i; 16])).collect(),
        replica: ReplicaId([0; 16]),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
        store: coord_types::ids::StoreInstanceId(ReplicaId([0; 16]).0),
        role: coord_consensus::ReplicaRole::Voter,
    };
    let mut state = coord_consensus::BallotState::recover_sealed(
        identity,
        ballot(0),
        recovered.promise.clone(),
        recovered.seal,
    );
    assert!(state.is_sealed());
    let mut alloc = BarrierAllocator::new(ReplicaIncarnation::new(1).unwrap(), BootId([9; 16]));
    assert_eq!(
        state.on_new_leader(
            coord_core::effect::PeerId {
                replica: ReplicaId([2; 16]),
                incarnation: ReplicaIncarnation::new(1).unwrap(),
            },
            ballot(9),
            BootId([9; 16]),
            &mut alloc,
            &[],
        ),
        Err(coord_consensus::PromiseRejection::Sealed { transition })
    );
}

/// An authorized replacement carries the stream forward, and the suffix
/// the previous generation wrote replays into the projection under the
/// new one (task-58; design Sections 10.4, 20.4).
///
/// The generation that wrote a record is provenance carried on the
/// record, not a property of the stream: the prefix below the cut keeps
/// the generation that wrote it and everything after the adoption
/// carries the new one. A replay that insisted on one value for the
/// whole stream would reject this node's own history, and the node would
/// come back having lost exactly what the replacement was meant to
/// preserve.
#[test]
fn a_replaced_node_replays_the_suffix_its_previous_generation_wrote() {
    let mut world = World::new();
    // Durable in the journal, deliberately not materialized: this is the
    // suffix `(M, J]` the next boot owes.
    for step in 1..=3u64 {
        world.protocol(A, ballot(1), promise(step));
        world.store.append_pending().unwrap();
    }
    let before = world.store.frontiers(A).unwrap();
    assert!(
        before.materialized() < before.durable(),
        "nothing was owed, so this test would prove nothing"
    );

    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;

    // The node's key was replaced. Its durable state -- projection and
    // journal alike -- is the same state.
    let replaced = ReplicaIncarnation::new(inc().get() + 1).unwrap();
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        replaced,
        BootId([0x89; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    assert!(
        next.adopt_stream(A, inc()).unwrap().is_some(),
        "the replacement did not carry this domain's stream forward"
    );
    next.attach(A, shard(), engine).unwrap();
    let recovered = next.frontiers(A).unwrap();
    assert!(
        recovered.materialized() >= before.durable(),
        "the suffix the previous generation wrote was not replayed: {:?} < {:?}",
        recovered.materialized(),
        before.durable()
    );
    assert!(
        recovered.materialized() > before.materialized(),
        "nothing was replayed at all"
    );
    assert_eq!(next.status(A), Some(DomainStatus::Ready));

    // Idempotent, and never backwards: a second boot at the same
    // generation carries nothing, and the generation that was replaced
    // cannot take the stream back.
    assert_eq!(next.adopt_stream(A, inc()).unwrap(), None);
}

/// A carried stream's generation never goes back (task-58).
///
/// The prefix an earlier generation wrote is this node's own history,
/// so replay accepts a record below the generation the mapping serves.
/// It may not accept one below the record *before* it: a generation only
/// advances, and a record at an older generation after a newer one is
/// what a fenced generation writing past its replacement looks like.
/// The journal catches that within a page, where each page seeds from
/// its first record; across a page boundary it is the store's to refuse,
/// so the same suffix is replayed one record per page as well.
/// The two may stand on either side of what the projection holds: with
/// `materialized`, the newer one is in the projection, read for the
/// recovery map alone, and the older one is the first to replay into it.
fn a_carried_stream_that_goes_back_a_generation_is_refused(
    limits: JournalLimits,
    materialized: bool,
) {
    let world = World::new();
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;

    // The node's key was replaced and the replacement wrote a suffix,
    // durable and not materialized unless the case asks for it.
    let replaced = ReplicaIncarnation::new(inc().get() + 1).unwrap();
    let boot = BootId([0x89; 16]);
    let mut next = JournaledStore::open(journal, CLUSTER, REPLICA, replaced, boot, limits).unwrap();
    let stream = next
        .adopt_stream(A, inc())
        .unwrap()
        .expect("the replacement did not carry this domain's stream forward");
    next.attach(A, shard(), engine).unwrap();
    let barrier = BarrierAllocator::new(replaced, boot).allocate();
    next.submit(Submission {
        domain: A,
        ballot: ballot(1),
        kind: TransitionKind::Protocol,
        batch: PersistBatch {
            barrier,
            base: None,
            updates: promise(1),
        },
    })
    .unwrap();
    next.append_pending().unwrap();
    if materialized {
        next.materialize().unwrap();
    }
    let frontiers = next.frontiers(A).unwrap();
    assert_eq!(
        frontiers.materialized() == frontiers.durable(),
        materialized,
        "the suffix is on the wrong side, so this test would prove nothing"
    );

    // Then a record at the replaced generation, chained onto the newer
    // one. The writer would never accept it; the reader must not either.
    let (mut journal, mut engines) = next.into_parts();
    let engine = engines.pop().expect("one domain").1;
    let last = journal
        .records(stream)
        .last()
        .expect("a durable suffix")
        .clone();
    assert_eq!(last.origin().incarnation, replaced);
    let stale = JournalRecordV1::seal(RecordDraft {
        origin: RecordOrigin {
            incarnation: inc(),
            ..*last.origin()
        },
        seq: last.seq().checked_next().unwrap(),
        predecessor: last.digest(),
        body: RecordBody::Lifecycle(LifecycleRecordV1::Boot {
            boot: BootId([0x1f; 16]),
        }),
    })
    .unwrap();
    journal.inject_record(stream, stale);

    let mut again = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        replaced,
        BootId([0x9a; 16]),
        limits,
    )
    .unwrap();
    assert_eq!(again.adopt_stream(A, inc()).unwrap(), None);
    let err = again.attach(A, shard(), engine).unwrap_err();
    assert!(
        matches!(
            err,
            JournaledError::Record(RecordError::IncarnationMismatch)
        ),
        "the regression was replayed: {err:?}"
    );
}

#[test]
fn a_carried_stream_that_goes_back_a_generation_is_refused_within_a_page() {
    a_carried_stream_that_goes_back_a_generation_is_refused(JournalLimits::default(), false);
}

#[test]
fn a_carried_stream_that_goes_back_a_generation_is_refused_across_pages() {
    a_carried_stream_that_goes_back_a_generation_is_refused(
        JournalLimits {
            read: ReadBudget::new(1, 1024 * 1024),
            ..JournalLimits::default()
        },
        false,
    );
}

#[test]
fn a_carried_stream_that_goes_back_a_generation_is_refused_past_the_projection() {
    a_carried_stream_that_goes_back_a_generation_is_refused(JournalLimits::default(), true);
}

/// An entry of several records whose append ended uncertain is settled
/// whole by a reconcile: every record durable or none, never a prefix
/// (task-d47).
#[test]
fn an_uncertain_entry_of_several_records_reconciles_all_or_none() {
    for applied in [true, false] {
        let mut world = World::new();
        let barriers: Vec<BarrierId> = (1..=3)
            .map(|n| world.protocol(A, ballot(1), promise(n)))
            .collect();
        world
            .store
            .journal_mut()
            .unwrap()
            .script_append(AppendScript::Indeterminate { applied });
        assert!(world.store.append_pending().unwrap().indeterminate);
        assert_eq!(world.store.status(A), Some(DomainStatus::JournalUncertain));

        let report = world.store.reconcile(A).unwrap();
        let settled: Vec<BarrierId> = report
            .events
            .iter()
            .filter_map(StorageEvent::barrier)
            .collect();
        assert_eq!(
            settled, barriers,
            "every barrier settled, applied = {applied}"
        );
        let durable = report
            .events
            .iter()
            .filter(|e| matches!(e, StorageEvent::JournalDurable { .. }))
            .count();
        assert_eq!(
            durable,
            if applied { 3 } else { 0 },
            "durable facts for an entry that applied = {applied}"
        );
        assert_eq!(world.store.status(A), Some(DomainStatus::Ready));
        assert_eq!(
            world.store.frontiers(A).unwrap().durable(),
            seq(if applied { 5 } else { 2 })
        );
    }
}

/// The event row of a put of `key-<step>` at revision `step` (task-d105).
fn event_row(step: u64) -> StoreUpdate {
    let at = KvRevision::new(step).unwrap();
    StoreUpdate {
        collection: coord_store_api::registry::Collection::EventsV1.id(),
        key: coord_storage::codecs::event_key(at, 0),
        value: Some(
            coord_storage::codecs::encode_event(&coord_storage::codecs::EventRecordV1 {
                kind: coord_state::KvEventKind::Put,
                namespace: NamespaceId([0; 16]),
                key: format!("key-{step}").into_bytes(),
                entry: Some(coord_state::KvEntry {
                    value: b"value".to_vec(),
                    create_revision: at,
                    mod_revision: at,
                    version: 1,
                    lease: None,
                    lease_generation: None,
                }),
                prev: None,
            })
            .unwrap(),
        ),
    }
}

/// The commits the journaled store's materializer makes keep the key
/// index it publishes (task-d105) as the projection has it (#244 review):
/// each event row lowered is observed, a deleted one through the rows of
/// its own commit. Steps 2 and 3 go in one commit, and step 3 deletes
/// step 2's event row, which only that commit holds, and step 1's, which
/// the store holds. Not observed, the published index stays as the open
/// built it, without any of them.
#[test]
fn the_materializers_commits_keep_the_published_key_index_as_the_projection_has_it() {
    let mut world = World::new();
    let events = coord_store_api::registry::Collection::EventsV1.id();
    let step = |world: &mut World, step: u64, mut updates: Vec<StoreUpdate>| {
        world.protocol(A, ballot(step), promise(step));
        updates.extend([
            StoreUpdate {
                collection: coord_store_api::registry::Collection::PayloadV1.id(),
                key: command(step as u8).as_bytes().to_vec(),
                value: Some(vec![step as u8; 16]),
            },
            coord_storage::retry::executed_update(
                &command(step as u8),
                position(step),
                None,
                coord_types::identity::Digest32([step as u8; 32]),
            )
            .unwrap(),
        ]);
        world.application(A, step, position(step), updates);
    };
    let published = |world: &World| {
        let view = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
        let live = view
            .with_kv_index(coord_storage::kv_index::KvIndex::clone)
            .unwrap();
        let rebuilt = coord_storage::kv_index::KvIndex::build(view.view()).unwrap();
        (live, rebuilt)
    };
    step(&mut world, 1, vec![event_row(1)]);
    world.store.flush().unwrap();
    let (live, rebuilt) = published(&world);
    assert_eq!(live.versions(), 1, "step 1's event row is in the index");
    assert_eq!(live, rebuilt);

    step(&mut world, 2, vec![event_row(2)]);
    let delete = |revision: u64| StoreUpdate {
        collection: events,
        key: coord_storage::codecs::event_key(KvRevision::new(revision).unwrap(), 0),
        value: None,
    };
    step(&mut world, 3, vec![event_row(3), delete(2), delete(1)]);
    world.store.flush().unwrap();
    let (live, rebuilt) = published(&world);
    assert_eq!(live.versions(), 1, "only step 3's event row is left");
    assert_eq!(live, rebuilt);
}

/// Each `meta_v1` key is written once a commit, with the value its last
/// command put, not once a command (task-d117 step 1, design Section
/// 17.17 point 5). Three commands put the key revision, two the retention
/// floor and two the lease authority. Taken in one commit, the projection
/// holds what one commit a command leaves, and so does a projection the
/// attach rebuilds from the journal alone after a crash that loses every
/// commit. The key index the store publishes after the restart is the one
/// the projection builds.
#[test]
fn a_commit_writes_each_meta_key_once_with_its_last_value() {
    use coord_store_api::registry::{Collection, meta_fields};
    let meta = Collection::MetaV1.id();
    let counter = |n: u64| coord_storage::codecs::encode_counter(n).unwrap();
    let meta_row = |key: &[u8], n: u64| StoreUpdate {
        collection: meta,
        key: key.to_vec(),
        value: Some(counter(n)),
    };
    let step = |world: &mut World, step: u64| {
        world.protocol(A, ballot(step), promise(step));
        let mut updates = vec![
            kv_update(format!("key-{step}").as_bytes(), b"value"),
            event_row(step),
            StoreUpdate {
                collection: Collection::PayloadV1.id(),
                key: command(step as u8).as_bytes().to_vec(),
                value: Some(vec![step as u8; 16]),
            },
            coord_storage::retry::executed_update(
                &command(step as u8),
                position(step),
                None,
                Digest32([step as u8; 32]),
            )
            .unwrap(),
            meta_row(meta_fields::KV_REVISION, step),
        ];
        if step >= 2 {
            updates.push(meta_row(meta_fields::RETENTION_FLOOR, step - 1));
            updates.push(meta_row(meta_fields::LEASE_AUTHORITY, 10 + step));
        }
        world.application(A, step, position(step), updates);
    };
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Run {
        CommitEach,
        OneCommit,
        Replayed,
    }
    let run = |how: Run| {
        let mut world = World::new();
        for s in 1..=3 {
            step(&mut world, s);
            match how {
                Run::CommitEach => {
                    world.store.flush().unwrap();
                }
                Run::OneCommit => {}
                Run::Replayed => {
                    world.store.append_pending().unwrap();
                }
            }
        }
        let before = world.store.projection(A).unwrap().writes_to(meta);
        match how {
            Run::CommitEach => {}
            Run::OneCommit => {
                world.store.flush().unwrap();
            }
            Run::Replayed => {
                let frontiers = world.store.frontiers(A).unwrap();
                assert!(frontiers.materialized() < frontiers.durable());
            }
        }
        let one_commit = world.store.projection(A).unwrap().writes_to(meta) - before;
        if how != Run::Replayed {
            // The key index the commits kept is the one their rows build:
            // it saw every revision and floor the meta rows carried.
            let view = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
            let live = view
                .with_kv_index(coord_storage::kv_index::KvIndex::clone)
                .unwrap();
            assert_eq!(
                live,
                coord_storage::kv_index::KvIndex::build(view.view()).unwrap(),
                "{how:?}, before the restart"
            );
        }
        // The boot ends, so every run's journal holds the same records. The
        // replayed one's projection loses every commit to a crash, and the
        // attach rebuilds it from the journal.
        let (journal, mut engines) = world.store.into_parts();
        let mut engine = engines.pop().expect("one domain").1;
        if how == Run::Replayed {
            engine.crash_and_reopen();
        }
        let mut store = JournaledStore::open(
            journal,
            CLUSTER,
            REPLICA,
            inc(),
            BootId([0x89; 16]),
            JournalLimits::default(),
        )
        .unwrap();
        store.attach(A, shard(), engine).unwrap();
        let frontiers = store.frontiers(A).unwrap();
        assert_eq!(frontiers.materialized(), frontiers.durable(), "{how:?}");
        let view = store.reader(A).unwrap().recovery_snapshot().unwrap();
        let live = view
            .with_kv_index(coord_storage::kv_index::KvIndex::clone)
            .unwrap();
        assert_eq!(
            live,
            coord_storage::kv_index::KvIndex::build(view.view()).unwrap(),
            "{how:?}"
        );
        drop(view);
        (store.projection(A).unwrap().durable_rows(), one_commit)
    };
    let (each, _) = run(Run::CommitEach);
    let (one, meta_writes) = run(Run::OneCommit);
    let (replayed, _) = run(Run::Replayed);
    let value_of = |rows: &[(u16, Vec<u8>, Vec<u8>)], key: &[u8]| {
        rows.iter()
            .find(|(c, k, _)| *c == meta.0 && k.as_slice() == key)
            .map(|(.., v)| v.clone())
    };
    assert_eq!(value_of(&each, meta_fields::KV_REVISION), Some(counter(3)));
    assert_eq!(
        value_of(&each, meta_fields::RETENTION_FLOOR),
        Some(counter(2))
    );
    assert_eq!(
        value_of(&each, meta_fields::LEASE_AUTHORITY),
        Some(counter(13))
    );
    assert_eq!(one, each, "one commit leaves what a commit a command does");
    assert_eq!(replayed, each, "replay leaves what a commit a command does");
    // The three keys once each, and the stamp, the frontier and the
    // tails' coverage (task-d116).
    assert_eq!(meta_writes, 3 + 3, "meta rows written by the one commit");
}

/// The retry window (task-d117, step 3): a journaled store writes no
/// `retry_v1` or `retry_floor_v1` row to its projection. Every view the
/// gate hands out reads them from the recovery map at its stamp, and the
/// next boot rebuilds them from the journal.
#[test]
fn the_retry_window_is_kept_in_the_map_and_rebuilt_at_attach() {
    use coord_core::effect::CollectionId;
    use coord_store_api::engine::{LocalEngine, OrderedRead, ScanRequest, SnapshotSource};
    use coord_store_api::registry::Collection;
    let retry = Collection::RetryV1.id();
    let floor = Collection::RetryFloorV1.id();
    let mut world = World::new();
    world.protocol(A, ballot(1), promise(1));
    world.store.flush().unwrap();
    for step in 1..=3u64 {
        let mut updates = workload_updates(step);
        updates.push(StoreUpdate {
            collection: retry,
            key: vec![b'r', step as u8],
            value: Some(vec![step as u8; 8]),
        });
        updates.push(StoreUpdate {
            collection: floor,
            key: b"client".to_vec(),
            value: Some(vec![step as u8; 4]),
        });
        // The second step's result is retired by the third.
        if step == 3 {
            updates.push(StoreUpdate {
                collection: retry,
                key: vec![b'r', 2],
                value: None,
            });
        }
        world.application(A, step, position(step), updates);
        world.store.flush().unwrap();
    }
    let rows = |view: &dyn Fn(CollectionId) -> Vec<(Vec<u8>, Vec<u8>)>| (view(retry), view(floor));
    let expected = (
        vec![(vec![b'r', 1], vec![1; 8]), (vec![b'r', 3], vec![3; 8])],
        vec![(b"client".to_vec(), vec![3; 4])],
    );
    let check = |store: &JournaledStore<ModelJournal, ModelEngine>, what: &str| {
        let raw = store.projection(A).unwrap().reader().snapshot().unwrap();
        for collection in [retry, floor] {
            let page = raw
                .scan_page(collection, &ScanRequest::all(100, 1 << 20))
                .unwrap();
            assert!(
                page.rows.is_empty(),
                "{what}: the projection holds {collection:?}"
            );
        }
        let gated = store.reader(A).unwrap().snapshot().unwrap();
        let scan = |collection| {
            gated
                .view()
                .scan_page(collection, &ScanRequest::all(100, 1 << 20))
                .unwrap()
                .rows
                .into_iter()
                .map(|row| (row.key, row.value))
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(&scan), expected, "{what}: the view's retry window");
        assert_eq!(
            gated.view().get(retry, &[b'r', 3]).unwrap(),
            Some(vec![3; 8]),
            "{what}"
        );
    };
    check(&world.store, "while it runs");
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x89; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    next.attach(A, shard(), engine).unwrap();
    check(&next, "after the attach");
}

/// A restore (task-59) writes the backup's retry window into the
/// projection at the initial stamp, the one writer of those rows into a
/// journaled store's projection (task-d117, step 3). With no image
/// published, the attach takes them as the map at the initial stamp, and
/// every later boot replays the journal onto them again.
#[test]
fn a_restored_retry_window_is_the_map_at_the_initial_stamp() {
    use coord_store_api::engine::{LocalEngine, OrderedRead, WriteTxn};
    use coord_store_api::registry::Collection;
    let retry = Collection::RetryV1.id();
    let mut engine = ModelEngine::new();
    let mut tx = engine.begin_write().unwrap();
    tx.put(retry, b"restored-1", b"one").unwrap();
    tx.put(retry, b"restored-2", b"two").unwrap();
    tx.commit_durable().unwrap();
    let mut store = JournaledStore::open(
        ModelJournal::new(),
        CLUSTER,
        REPLICA,
        inc(),
        BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    store.attach(A, shard(), engine).unwrap();
    let read = |store: &JournaledStore<ModelJournal, ModelEngine>, key: &[u8]| {
        let gated = store.reader(A).unwrap().snapshot().unwrap();
        gated.view().get(retry, key).unwrap()
    };
    assert_eq!(read(&store, b"restored-1"), Some(b"one".to_vec()));
    // A later command retires one of them, through the journal.
    let mut world = World {
        store,
        barriers: BarrierAllocator::new(inc(), BOOT),
    };
    world.protocol(A, ballot(1), promise(1));
    let mut updates = workload_updates(1);
    updates.push(StoreUpdate {
        collection: retry,
        key: b"restored-1".to_vec(),
        value: None,
    });
    world.application(A, 1, position(1), updates);
    world.store.flush().unwrap();
    assert_eq!(read(&world.store, b"restored-1"), None);
    assert_eq!(read(&world.store, b"restored-2"), Some(b"two".to_vec()));
    // The next boot takes the restored rows again and replays the
    // retirement onto them.
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().expect("one domain").1;
    let mut next = JournaledStore::open(
        journal,
        CLUSTER,
        REPLICA,
        inc(),
        BootId([0x8a; 16]),
        JournalLimits::default(),
    )
    .unwrap();
    next.attach(A, shard(), engine).unwrap();
    assert_eq!(read(&next, b"restored-1"), None);
    assert_eq!(read(&next, b"restored-2"), Some(b"two".to_vec()));
}

/// Every row of a recovery map: its collection, key and value.
fn map_rows(
    map: &coord_storage::recovery_map::RecoveryMap,
) -> Vec<(coord_core::effect::CollectionId, Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    for collection in coord_storage::recovery_map::diverted_collections() {
        let page = map
            .scan_page(
                collection.id(),
                &coord_store_api::ScanRequest::all(10_000, 1 << 24),
            )
            .unwrap();
        assert!(page.exhausted);
        let id = collection.id();
        rows.extend(page.rows.into_iter().map(|row| (id, row.key, row.value)));
    }
    rows
}

/// Each key's tails in the recovery map (task-d116; design Section 17.18,
/// point 2), across attaches: kept by the lowering and carried by the
/// local image, rebuilt from `decided_v1` only when the image has none (an
/// alpha build's) or a record the lowering could not follow came after
/// the image's last rebuild, and carried rebuilt by the next image.
#[test]
fn each_keys_tails_are_rebuilt_at_attach_only_when_the_image_does_not_keep_them() {
    use coord_storage::journaled::RecoveryImage;
    use coord_storage::recovery_map::RecoveryMap;
    use coord_storage::tails;

    // The commands 1 to 4 of one key, each depending on the one before,
    // taken in and executed one by one.
    fn record(step: u64) -> CommandRecord {
        CommandRecord {
            phase: Phase::Commit,
            deps: if step > 1 {
                vec![command(step as u8 - 1)]
            } else {
                Vec::new()
            },
            keys: vec![b"k".to_vec()],
            payload: Some(Digest32([0x5; 32])),
            paths: Vec::new(),
            path: Digest32([step as u8; 32]),
            synced_seq: None,
        }
    }
    fn take_in_and_execute(world: &mut World, step: u64) {
        world.protocol(
            A,
            ballot(step),
            vec![dependency_update(epoch(), &command(step as u8), &record(step)).unwrap()],
        );
        world.application(A, 4, position(step), workload_updates(step));
        world.store.flush().unwrap();
    }
    fn reopen(
        journal: ModelJournal,
        engine: ModelEngine,
        image: RecoveryImage,
    ) -> JournaledStore<ModelJournal, ModelEngine> {
        let mut next = JournaledStore::open(
            journal,
            CLUSTER,
            REPLICA,
            inc(),
            BootId([0x99; 16]),
            JournalLimits::default(),
        )
        .unwrap();
        next.attach_with_image(A, shard(), engine, image).unwrap();
        assert_eq!(next.status(A), Some(DomainStatus::Ready));
        next
    }
    /// The store's tails are kept, they are the fold of its decided
    /// records, and the key's are the commands `tails`.
    fn check(store: &JournaledStore<ModelJournal, ModelEngine>, tails: &[u8]) {
        let gated = store.reader(A).unwrap().recovery_snapshot().unwrap();
        let (projection, map) = (gated.view().view(), gated.view().map());
        assert!(tails::kept(map, projection).unwrap());
        let held: BTreeMap<Vec<u8>, Vec<u8>> = tails::kept_rows(map)
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        assert_eq!(&held, tails::Fold::of_view(gated.view()).unwrap().rows());
        let row = map
            .row(
                coord_store_api::registry::Collection::ProtocolV1.id(),
                &tails::tails_key(epoch().to_be_bytes(), b"k"),
            )
            .unwrap();
        let named: Vec<CommandId> = tails::decode_tails(row)
            .unwrap()
            .into_iter()
            .map(|t| t.command)
            .collect();
        assert_eq!(named, tails.iter().map(|t| command(*t)).collect::<Vec<_>>());
    }
    /// Publish a pointer to what `store` has materialized; its image.
    fn publish(store: &mut JournaledStore<ModelJournal, ModelEngine>) -> RecoveryImage {
        let represented = store.frontiers(A).unwrap().materialized();
        let pointer = CheckpointPointerV1 {
            origin: store.origin(A).unwrap(),
            represented,
            format: coord_journal_api::frontier::LOCAL_CHECKPOINT_FORMAT_V1,
            manifest_digest: Digest32([0x5a; 32]),
            checkpoint_id: Digest32([0x5b; 32]),
        };
        let image = store.recovery_image(A).expect("taken back");
        store.publish_checkpoint(A, &pointer).unwrap();
        image
    }

    /// A boot that executes the commands 1 to 4, with an image published
    /// after the third.
    fn first_boot() -> (RecoveryImage, ModelJournal, ModelEngine) {
        let mut world = World::new();
        for step in 1..=3 {
            take_in_and_execute(&mut world, step);
        }
        check(&world.store, &[3]);
        let image = publish(&mut world.store);
        take_in_and_execute(&mut world, 4);
        let (journal, mut engines) = world.store.into_parts();
        (image, journal, engines.pop().unwrap().1)
    }

    // Kept in the image, and the records above it lowered into them: no
    // rebuild.
    let (image, journal, engine) = first_boot();
    let mut next = reopen(journal, engine, image.clone());
    assert_eq!(next.replayed(A).unwrap().tails_rebuilt, None);
    check(&next, &[4]);

    // An image without them, as an alpha build published it: rebuilt from
    // the decided records, with no wipe.
    let alpha = RecoveryImage {
        map: RecoveryMap::from_rows(
            image.map.stamp(),
            map_rows(&image.map)
                .into_iter()
                .filter(|(_, key, _)| !tails::in_region(key)),
        )
        .unwrap(),
        ..image.clone()
    };
    let (_, journal, engine) = first_boot();
    let upgraded = reopen(journal, engine, alpha);
    assert_eq!(
        upgraded.replayed(A).unwrap().tails_rebuilt,
        Some(2),
        "the key's tails row and its tail's record"
    );
    check(&upgraded, &[4]);
    drop(upgraded);

    // A record the lowering can't follow (the second command's record
    // deleted after it executed) marks them stale: the next attach from
    // the same image rebuilds them, and the image after it carries them
    // rebuilt, kept past that record.
    let mut barriers = BarrierAllocator::new(inc(), BootId([0x99; 16]));
    let barrier = barriers.allocate();
    next.submit(Submission {
        domain: A,
        ballot: ballot(9),
        kind: TransitionKind::Protocol,
        batch: PersistBatch {
            barrier,
            base: None,
            updates: vec![coord_consensus::rows::dependency_delete(
                epoch(),
                &command(2),
            )],
        },
    })
    .unwrap();
    next.flush().unwrap();
    let stale = next.frontiers(A).unwrap().materialized().get();
    let (journal, mut engines) = next.into_parts();
    let engine = engines.pop().unwrap().1;
    let mut rebuilt = reopen(journal, engine, image);
    // With the second's record gone, nothing decided depends on the first:
    // it is a tail again, as the full read finds it.
    assert_eq!(rebuilt.replayed(A).unwrap().tails_rebuilt, Some(3));
    check(&rebuilt, &[1, 4]);
    let carried = publish(&mut rebuilt);
    assert_eq!(
        carried
            .map
            .row(
                coord_store_api::registry::Collection::ProtocolV1.id(),
                &tails::kept_key()
            )
            .map(|v| tails::decode_kept(v).unwrap().0),
        Some(stale),
        "the next image carries them kept past the stale record"
    );

    // A rollback to a build that doesn't keep them, then this build again
    // (review on #417). That build carries the region's rows as they are,
    // mark included, and keeps nothing: neither the tails, nor a stale
    // record in the projection, nor the projection's coverage.
    //
    // Its image: published after the fourth command, the tails still the
    // third's. The mark covers the third's stamp, not the image's: rebuilt.
    let mut world = World::new();
    for step in 1..=3 {
        take_in_and_execute(&mut world, step);
    }
    let third = publish(&mut world.store);
    take_in_and_execute(&mut world, 4);
    let fourth = publish(&mut world.store);
    let (journal, mut engines) = world.store.into_parts();
    let engine = engines.pop().unwrap().1;
    let older = RecoveryImage {
        map: RecoveryMap::from_rows(
            fourth.map.stamp(),
            map_rows(&fourth.map)
                .into_iter()
                .filter(|(_, key, _)| !tails::in_region(key))
                .chain(
                    map_rows(&third.map)
                        .into_iter()
                        .filter(|(_, key, _)| tails::in_region(key)),
                ),
        )
        .unwrap(),
        ..fourth.clone()
    };
    {
        let protocol = coord_store_api::registry::Collection::ProtocolV1.id();
        let named = |map: &RecoveryMap| {
            tails::decode_tails(
                map.row(protocol, &tails::tails_key(epoch().to_be_bytes(), b"k"))
                    .unwrap(),
            )
            .unwrap()
            .into_iter()
            .map(|t| t.command)
            .collect::<Vec<_>>()
        };
        assert_eq!(
            named(&older.map),
            vec![command(3)],
            "the older build's image"
        );
    }
    let upgraded = reopen(journal, engine, older);
    assert!(upgraded.replayed(A).unwrap().tails_rebuilt.is_some());
    check(&upgraded, &[4]);
    drop(upgraded);

    // The older build materialized a record this build's tails can't
    // follow (the second's delete) and published nothing: the image is
    // this build's, the projection's stale record and coverage are not.
    let mut world = World::new();
    for step in 1..=3 {
        take_in_and_execute(&mut world, step);
    }
    let image = publish(&mut world.store);
    take_in_and_execute(&mut world, 4);
    let barrier = world.barriers.allocate();
    world
        .store
        .submit(Submission {
            domain: A,
            ballot: ballot(9),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier,
                base: None,
                updates: vec![coord_consensus::rows::dependency_delete(
                    epoch(),
                    &command(2),
                )],
            },
        })
        .unwrap();
    world.store.flush().unwrap();
    let (journal, mut engines) = world.store.into_parts();
    let mut engine = engines.pop().unwrap().1;
    {
        use coord_store_api::engine::{LocalEngine, WriteTxn};
        use coord_store_api::registry::{Collection, meta_fields};
        let mut tx = engine.begin_write().unwrap();
        tx.delete(Collection::MetaV1.id(), meta_fields::TAILS_STALE_AT)
            .unwrap();
        tx.put(
            Collection::MetaV1.id(),
            meta_fields::TAILS_THROUGH,
            &image.map.stamp().to_be_bytes(),
        )
        .unwrap();
        tx.commit_durable().unwrap();
    }
    let mut upgraded = reopen(journal, engine, image.clone());
    assert!(upgraded.replayed(A).unwrap().tails_rebuilt.is_some());
    check(&upgraded, &[1, 4]);

    // Then one commit of this build, which moves the coverage mark past
    // the gap, and another attach from the same image, with no image
    // published between (review on #417, round 2): the gap was written
    // as a stale record in that commit, so the image's tails, kept below
    // it, are rebuilt again.
    let mut barriers = BarrierAllocator::new(inc(), BootId([0x99; 16]));
    let barrier = barriers.allocate();
    upgraded
        .submit(Submission {
            domain: A,
            ballot: ballot(10),
            kind: TransitionKind::Protocol,
            batch: PersistBatch {
                barrier,
                base: None,
                updates: promise(10),
            },
        })
        .unwrap();
    upgraded.flush().unwrap();
    check(&upgraded, &[1, 4]);
    let (journal, mut engines) = upgraded.into_parts();
    let again = reopen(journal, engines.pop().unwrap().1, image);
    assert!(
        again.replayed(A).unwrap().tails_rebuilt.is_some(),
        "the gap outlives the commit that moved the coverage past it"
    );
    check(&again, &[1, 4]);
}

/// The rows of a frame log (TIP-0003 phase F2) go through the journal and the
/// projection as any row does, and what today's protocol recovers beside them
/// is what it recovers without them.
#[test]
fn a_frame_logs_rows_come_back_and_todays_recovery_passes_them_by() {
    use coord_consensus::frames::rows::{
        EntriesRowV1, LogRowV1, decode_entries, decode_log, entries_key, entries_update, log_key,
        log_update, staged_key, staged_update,
    };
    use coord_consensus::frames::wire::{LogEntry, Place};
    use coord_store_api::Collection;
    let mut world = World::new();
    world.protocol(A, ballot(7), promise(7));
    let start = Place {
        position: ExecutionPosition::ZERO,
        digest: Digest32([1; 32]),
    };
    let log = LogRowV1 {
        label: ballot(7),
        start,
        from: start,
        accepted: start,
        staged: Some(start),
    };
    let row = EntriesRowV1 {
        before: start.digest,
        accepted: Some(ballot(7)),
        entries: vec![LogEntry::Nothing(CommandId(Digest32([2; 32])))],
    };
    world.protocol(
        A,
        ballot(7),
        vec![
            log_update(epoch(), &log).unwrap(),
            entries_update(epoch(), start.position, &row).unwrap(),
            staged_update(&ballot(7), start.position, &row).unwrap(),
        ],
    );
    world.store.append_pending().unwrap();

    fn check<V: OrderedRead>(view: &V, log: &LogRowV1, row: &EntriesRowV1) {
        let protocol = Collection::ProtocolV1.id();
        let read = |key: Vec<u8>| view.get(protocol, &key).unwrap().unwrap();
        assert_eq!(decode_log(&read(log_key(epoch()))).as_ref(), Ok(log));
        let key = entries_key(epoch(), log.start.position);
        assert_eq!(decode_entries(&read(key)).as_ref(), Ok(row));
        let key = staged_key(&ballot(7), log.start.position);
        assert_eq!(decode_entries(&read(key)).as_ref(), Ok(row));
        let recovered = read_protocol(view, epoch(), ViewBudget::default()).unwrap();
        assert_eq!(recovered.promise.map(|p| p.promised), Some(ballot(7)));
        assert!(recovered.records.is_empty() && recovered.syncs.is_empty());
    }
    // Durable in the journal alone, and then in the projection.
    check(&world.store.recovery_cut(A).unwrap(), &log, &row);
    world.store.materialize().unwrap();
    let gated = world.store.reader(A).unwrap().recovery_snapshot().unwrap();
    check(gated.view(), &log, &row);
}
