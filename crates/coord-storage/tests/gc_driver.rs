//! The GC driver on a journal with its projection, as a node runs it
//! (task-d114, design Section 17.5.1): its batches ride the commits of
//! the records that follow them, the key index loses exactly what the
//! batches delete, and every read at or above the floor answers as it did
//! before the collection.

mod support;

use coord_consensus::PayloadRecordV1;
use coord_core::effect::{BootId, PersistBatch};
use coord_core::outbox::BarrierAllocator;
use coord_journal_api::stream::ShardId;
use coord_state::policy::{Action, KeyInterval, PolicyRule};
use coord_state::{Outcome, PlanLimits, plan};
use coord_storage::compaction::{GcBudget, GcDriver, GcTurn};
use coord_storage::journaled::{JournalLimits, JournaledStore, TransitionKind};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_storage::{Applier, JournaledDomain, Persistence, ViewBudget, build_read_view};
use coord_store_api::engine::{OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_store_testkit::journal::ModelJournal;
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::*;
use coord_types::{CommandId, RetryKey};
use support::Staged;

const NS: NamespaceId = NamespaceId([5; 16]);
const SESSION: SessionId = SessionId([3; 16]);
const CLIENT: ClientInstanceId = ClientInstanceId([4; 16]);
const ALICE: PrincipalId = PrincipalId([0xa; 16]);
const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
const REPLICA: ReplicaId = ReplicaId([7; 16]);
const BOOT: BootId = BootId([1; 16]);

type Domain = Applier<JournaledDomain<ModelJournal, ModelEngine>>;

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn rev(n: u64) -> KvRevision {
    KvRevision::new(n).unwrap()
}

fn bootstrap() -> Vec<coord_core::effect::StoreUpdate> {
    let mut updates = bootstrap_session(&SESSION, ALICE, 1 << 20, true).unwrap();
    for (i, action) in Action::ALL.iter().enumerate() {
        updates.push(
            rule_update(
                &PolicyRuleId([i as u8 + 1; 16]),
                &PolicyRule {
                    principal: ALICE,
                    action: *action,
                    namespace: NS,
                    interval: KeyInterval::all(),
                },
            )
            .unwrap(),
        );
    }
    updates
}

fn journaled() -> Domain {
    journaled_with(None)
}

fn journaled_with(materializer: Option<coord_storage::ManualMaterializer<ModelEngine>>) -> Domain {
    let mut store = JournaledStore::open(
        ModelJournal::new(),
        CLUSTER,
        REPLICA,
        inc(),
        BOOT,
        JournalLimits::default(),
    )
    .unwrap();
    store
        .attach(DOMAIN, ShardId::new(0).unwrap(), ModelEngine::new())
        .unwrap();
    if let Some(materializer) = materializer {
        store.pipeline(Box::new(materializer)).unwrap();
    }
    let base = store.application_base(DOMAIN).unwrap();
    let mut domain = JournaledDomain::new(
        store,
        DOMAIN,
        Ballot {
            epoch: base.configuration,
            number: 0,
            leader: REPLICA,
        },
    )
    .expect("attached");
    let mut alloc = BarrierAllocator::new(inc(), BOOT);
    domain
        .submit(
            PersistBatch {
                barrier: alloc.allocate(),
                base: Some(base),
                updates: bootstrap(),
            },
            TransitionKind::Application {
                position: base.execution_position.checked_next().unwrap(),
                revision: None,
                result_digest: Digest32([0; 32]),
            },
        )
        .unwrap();
    domain.lower().unwrap();
    Applier::new(domain, alloc).unwrap()
}

struct Client {
    seq: u64,
}

impl Client {
    fn command(&mut self, op: CanonicalOperation) -> (CommandId, PayloadRecordV1) {
        self.seq += 1;
        let key = RetryKey {
            cluster_id: CLUSTER,
            domain_id: DOMAIN,
            session_id: SESSION,
            client_instance_id: CLIENT,
            request_sequence: RequestSequence::new(self.seq).unwrap(),
        };
        let mut request = LogicalRequest::new(NS, op);
        request.canonicalize();
        (
            CommandId::derive(&key, &request).unwrap(),
            support::payload_of(key, &request),
        )
    }

    fn put(&mut self, domain: &mut Domain, key: &[u8], value: &[u8]) {
        let (id, payload) = self.command(CanonicalOperation::Put(PutOp {
            key: key.to_vec(),
            value: value.to_vec(),
            lease: None,
            prev_kv: false,
        }));
        domain.apply_staged(id, &payload).unwrap();
    }

    fn compact(&mut self, domain: &mut Domain, at: u64) {
        let (id, payload) = self.command(CanonicalOperation::Compact { revision: rev(at) });
        domain.apply_staged(id, &payload).unwrap();
    }
}

/// What a range read of every key finds at `at`, read as a node reads:
/// the outcome, without the header's current revision.
fn read_at(domain: &Domain, at: u64) -> Outcome {
    let request = LogicalRequest::new(
        NS,
        CanonicalOperation::Range(RangeOp {
            range: KeyRange::interval(b"a".to_vec(), b"z".to_vec()),
            revision: Some(rev(at)),
            limit: 0,
            keys_only: false,
            count_only: false,
        }),
    );
    let gated = domain.store().reader().snapshot().unwrap();
    let view = build_read_view(&gated, NS, ALICE, &request, ViewBudget::default()).unwrap();
    plan(&request, &view, &PlanLimits::default())
        .unwrap()
        .response
        .outcome
}

/// The revisions of the event rows the projection holds.
fn event_revisions(domain: &Domain) -> Vec<u64> {
    let gated = domain.store().reader().snapshot().unwrap();
    let mut out = Vec::new();
    let mut request = ScanRequest::all(1000, 1 << 24);
    loop {
        let page = gated
            .view()
            .scan_page(Collection::EventsV1.id(), &request)
            .unwrap();
        for row in &page.rows {
            let (revision, _) = coord_storage::codecs::decode_event_key(&row.key).unwrap();
            out.push(revision.get());
        }
        if page.exhausted {
            break;
        }
        request.resume_after = Some(page.rows.last().unwrap().key.clone());
    }
    out.dedup();
    out
}

#[test]
fn the_driver_collects_below_a_raised_floor_on_the_commits_of_later_records() {
    let mut domain = journaled();
    let mut client = Client { seq: 0 };
    let mut driver = GcDriver::new(GcBudget {
        max_examined: 4,
        max_deletes: 3,
        max_revisions: 5,
        ..GcBudget::default()
    });

    // At boot the floor is zero: one pass finds nothing, then it sleeps.
    assert_eq!(
        driver.turn(domain.store_mut()).unwrap(),
        GcTurn::Done(KvRevision::ZERO)
    );
    assert_eq!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Idle);

    // Thirty versions of one key, interleaved with a key written once.
    for i in 0..30u32 {
        client.put(&mut domain, b"hot", &i.to_be_bytes());
        if i == 3 {
            client.put(&mut domain, b"cold", b"once");
        }
    }
    let top = domain.kv_revision().unwrap().get();
    assert_eq!(top, 31);
    let before: Vec<Outcome> = (20..=top).map(|at| read_at(&domain, at)).collect();
    assert_eq!(event_revisions(&domain), (1..=top).collect::<Vec<_>>());

    // Nothing to do until the floor rises: no pass reads anything.
    assert_eq!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Idle);
    client.compact(&mut domain, 20);
    let (floor, collected) = domain.store().reader().kv_floors();
    assert_eq!((floor.get(), collected.get()), (20, 0));

    // Each turn queues at most one batch; it waits for a record to ride.
    let mut turns = 0u32;
    loop {
        turns += 1;
        assert!(turns < 100, "the collection never finished");
        match driver.turn(domain.store_mut()).unwrap() {
            GcTurn::Queued(deleted) => {
                assert!(deleted <= 3);
                assert_eq!(
                    driver.turn(domain.store_mut()).unwrap(),
                    GcTurn::Idle,
                    "a second batch planned before the first was published"
                );
            }
            GcTurn::Done(at) => {
                assert_eq!(at, rev(20));
                break;
            }
            GcTurn::Idle => {}
            GcTurn::Off => panic!("a journaled store takes batches"),
        }
        client.put(&mut domain, b"rider", &turns.to_be_bytes());
    }
    assert!(driver.batches > 1, "the budget split the collection");

    // Below the floor only the cold key's write (5) and the hot key's
    // newest at the floor (20) remain.
    let kept: Vec<u64> = event_revisions(&domain)
        .into_iter()
        .filter(|r| *r < 20)
        .collect();
    assert_eq!(kept, vec![5]);
    assert!(event_revisions(&domain).contains(&20));
    assert_eq!(driver.rows_deleted, 18);
    let (_, collected) = domain.store().reader().kv_floors();
    assert_eq!(collected, rev(20), "the index took the batches' removals");
    let after: Vec<Outcome> = (20..=top).map(|at| read_at(&domain, at)).collect();
    assert_eq!(
        after, before,
        "a read at or above the floor answers as before"
    );
    assert_eq!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Idle);
}

#[test]
fn a_pass_on_a_snapshot_before_the_compact_is_published_does_not_spend_the_wake() {
    let (materializer, handle) = coord_storage::ManualMaterializer::new();
    let mut domain = journaled_with(Some(materializer));
    let mut client = Client { seq: 0 };
    let mut driver = GcDriver::default();
    let run_all = |handle: &coord_storage::ManualHandle<ModelEngine>| while handle.run() {};
    for i in 0..10u32 {
        client.put(&mut domain, b"hot", &i.to_be_bytes());
        run_all(&handle);
    }
    domain.store_mut().drain().unwrap();

    // The compact executes and its commit is out, not yet run: a pass now
    // sees the old floor and finishes it.
    let (id, payload) = client.command(CanonicalOperation::Compact { revision: rev(8) });
    support::stage(domain.store_mut(), &id, &payload);
    assert!(domain.begin_group());
    domain.apply(id, &payload).unwrap();
    assert!(domain.hand_off_group().unwrap().is_some());
    assert_eq!(handle.waiting(), 1, "the compact's commit is out");
    assert_eq!(domain.store().reader().kv_floors().0, KvRevision::ZERO);
    assert_eq!(
        driver.turn(domain.store_mut()).unwrap(),
        GcTurn::Done(KvRevision::ZERO)
    );
    for _ in 0..3 {
        assert_eq!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Idle);
    }

    // Its commit is published: the next turn collects under it, and the
    // batch waits for a record, one at a time, over several turns.
    run_all(&handle);
    domain.store_mut().drain().unwrap();
    assert_eq!(domain.store().reader().kv_floors().0, rev(8));
    assert!(matches!(
        driver.turn(domain.store_mut()).unwrap(),
        GcTurn::Queued(7)
    ));
    for _ in 0..3 {
        assert_eq!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Idle);
    }
    assert_eq!(driver.batches, 1);
    client.put(&mut domain, b"rider", b"1");
    run_all(&handle);
    domain.store_mut().drain().unwrap();
    assert!(!domain.store().maintenance_out());
    assert_eq!(domain.store().reader().kv_floors().1, rev(8));
    assert_eq!(
        driver.done_at(),
        Some(KvRevision::ZERO),
        "the batch's commit has landed, and no pass has found it done yet"
    );
    assert_eq!(
        driver.turn(domain.store_mut()).unwrap(),
        GcTurn::Done(rev(8))
    );
    assert_eq!(driver.done_at(), Some(rev(8)));
    assert_eq!(
        event_revisions(&domain)
            .into_iter()
            .filter(|r| *r < 8)
            .count(),
        0
    );
}

/// Review on #414: a failed pass never reads as a completed collection.
/// It doesn't move `done_at`, and the driver tries again once the floor
/// rises.
#[test]
fn a_failed_pass_does_not_read_as_done() {
    let mut domain = journaled();
    let mut client = Client { seq: 0 };
    let mut driver = GcDriver::new(GcBudget {
        max_examined: 4,
        max_deletes: 4,
        max_revisions: 1,
        ..GcBudget::default()
    });
    assert_eq!(
        driver.turn(domain.store_mut()).unwrap(),
        GcTurn::Done(KvRevision::ZERO)
    );
    for i in 0..5u32 {
        client.put(&mut domain, b"hot", &i.to_be_bytes());
    }
    client.compact(&mut domain, 5);
    assert!(matches!(
        driver.turn(domain.store_mut()).unwrap(),
        GcTurn::Queued(1)
    ));
    client.put(&mut domain, b"rider", b"1");
    assert!(!domain.store().maintenance_out());

    // The next pass fails: no completion, and no pass until the floor
    // rises. (At its snapshot: the rows it scans are the event log's, in
    // memory here.)
    domain
        .store()
        .store()
        .projection(DOMAIN)
        .unwrap()
        .inject_snapshot_error(coord_store_api::engine::ErrorClass::Io);
    assert!(driver.turn(domain.store_mut()).is_err());
    assert_eq!(driver.done_at(), Some(KvRevision::ZERO));
    assert_eq!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Idle);
    assert_eq!(driver.done_at(), Some(KvRevision::ZERO));
    assert!(
        event_revisions(&domain).contains(&2),
        "rows below the floor remain"
    );

    // A higher floor: the collection resumes from its cursors and ends.
    client.compact(&mut domain, 6);
    let mut turns = 0u32;
    while driver.turn(domain.store_mut()).unwrap() != GcTurn::Done(rev(6)) {
        turns += 1;
        assert!(turns < 50, "the collection never finished");
        client.put(&mut domain, b"rider", &turns.to_be_bytes());
    }
    assert_eq!(driver.done_at(), Some(rev(6)));
    assert!(event_revisions(&domain).iter().all(|r| *r >= 5));
}

/// Review on #414: a snapshot's engine error keeps its class. A busy
/// reader is tried again on the next turn; a storage error holds off the
/// passes, and the log, until the floor rises.
#[test]
fn a_busy_snapshot_is_tried_again_and_a_storage_error_is_not() {
    use coord_store_api::engine::ErrorClass;
    let mut domain = journaled();
    let mut client = Client { seq: 0 };
    let mut driver = GcDriver::default();
    for i in 0..5u32 {
        client.put(&mut domain, b"hot", &i.to_be_bytes());
    }
    client.compact(&mut domain, 3);
    let inject = |domain: &Domain, class| {
        domain
            .store()
            .store()
            .projection(DOMAIN)
            .unwrap()
            .inject_snapshot_error(class);
    };

    inject(&domain, ErrorClass::Busy);
    let busy = driver.turn(domain.store_mut()).unwrap_err();
    assert_eq!(busy.class, ErrorClass::Busy);
    assert!(
        matches!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Queued(_)),
        "a busy snapshot is tried again on the next turn"
    );
    client.put(&mut domain, b"rider", b"1");

    // Floor 4, and the snapshot fails on storage: one attempt, then the
    // driver waits for a higher floor.
    client.compact(&mut domain, 4);
    inject(&domain, ErrorClass::Io);
    let io = driver.turn(domain.store_mut()).unwrap_err();
    assert_eq!(io.class, ErrorClass::Io, "the engine's class is kept");
    let taken = domain
        .store()
        .store()
        .projection(DOMAIN)
        .unwrap()
        .snapshots();
    for _ in 0..3 {
        assert_eq!(driver.turn(domain.store_mut()).unwrap(), GcTurn::Idle);
    }
    assert_eq!(
        domain
            .store()
            .store()
            .projection(DOMAIN)
            .unwrap()
            .snapshots(),
        taken,
        "a pass was tried at the floor that failed"
    );
    assert_ne!(driver.done_at(), Some(rev(4)));
}
