//! Acceptance for the applying path (task-24): a command chosen to execute
//! always reaches a terminal, retry-resolvable result, and every durable
//! revision reaches the watch hub exactly once and in order, including one
//! established by reconciliation after an indeterminate acknowledgement.

mod support;

use coord_consensus::PayloadRecordV1;
use coord_core::effect::PersistBatch;
use coord_core::outbox::BarrierAllocator;
use coord_state::policy::{Action, KeyInterval, PolicyRule};
use coord_state::{ApplyPlan, Mutation, Outcome, PlanLimits, RejectionReason, Response, plan};
use coord_storage::codecs;
use coord_storage::facts::{Answer, Facts, facts_of, plan_of, puts_of};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_storage::{
    Applier, GroupLimits, Overlay, SpeculationLimits, SpeculationRefused, StoreWorker, ViewBudget,
    WatchItem, WatchSpec, build_authorized_view, speculate,
};
use coord_store_api::engine::OrderedRead;
use coord_store_api::registry::Collection;
use coord_store_testkit::model::{CommitScript, ModelEngine};
use coord_types::ids::*;
use coord_types::logical_v1::*;
use coord_types::{CommandId, RetryKey};
use support::Staged;

const NS: NamespaceId = NamespaceId([5; 16]);
const SESSION: SessionId = SessionId([3; 16]);
const CLIENT: ClientInstanceId = ClientInstanceId([4; 16]);
const ALICE: PrincipalId = PrincipalId([0xa; 16]);

fn retry_key(seq: u64) -> RetryKey {
    RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SESSION,
        client_instance_id: CLIENT,
        request_sequence: RequestSequence::new(seq).unwrap(),
    }
}

/// A payload record for `request` under sequence `seq`, as the consensus
/// layer would have made durable.
fn payload(seq: u64, request: &LogicalRequest) -> (CommandId, PayloadRecordV1) {
    let command = CommandId::derive(&retry_key(seq), request).unwrap();
    (
        command,
        PayloadRecordV1 {
            ack_through: 0,
            retry_key: retry_key(seq),
            logical: postcard::to_allocvec(request).unwrap(),
            admission: None,
        },
    )
}

fn req(op: CanonicalOperation) -> LogicalRequest {
    let mut r = LogicalRequest::new(NS, op);
    r.canonicalize();
    r
}

fn put(key: &[u8], value: &[u8]) -> LogicalRequest {
    req(CanonicalOperation::Put(PutOp {
        key: key.to_vec(),
        value: value.to_vec(),
        lease: None,
        prev_kv: false,
    }))
}

/// An applier over a model engine with Alice's session and full policy.
fn applier(engine: ModelEngine) -> Applier<StoreWorker<ModelEngine>> {
    let boot = coord_core::effect::BootId([1; 16]);
    let inc = ReplicaIncarnation::new(1).unwrap();
    let mut worker = StoreWorker::open(engine, boot, inc, GroupLimits::default()).unwrap();
    let mut alloc = BarrierAllocator::new(inc, boot);
    // A wide retry window: the seeding below spends thousands of
    // sequence numbers before the interesting command.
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
    worker
        .submit(PersistBatch {
            barrier: alloc.allocate(),
            base: Some(worker.application_base()),
            updates,
        })
        .unwrap();
    worker.flush().unwrap();
    Applier::new(worker, alloc).unwrap()
}

#[test]
fn a_terminal_semantic_rejection_is_a_result_and_never_blocks_successors() {
    let mut applier = applier(ModelEngine::new());
    // Seed more keys than one range delete may remove. The view budget
    // admits them; the planner's delete limit does not.
    let limit = PlanLimitsProbe::max_delete_keys();
    seed_keys(&mut applier, limit + 1);
    let before = applier.kv_revision().unwrap();
    // The oversized delete was already chosen to execute: it cannot be
    // left unexecuted, so it takes its position and records a rejection.
    let doomed = req(CanonicalOperation::DeleteRange(DeleteRangeOp {
        range: KeyRange::interval(vec![0], vec![0xff, 0xff, 0xff, 0xff]),
        prev_kv: false,
    }));
    let (command, record) = payload(1, &doomed);
    let outcome = applier.apply_staged(command, &record).unwrap();
    assert_eq!(outcome.revision, None, "nothing was written");
    assert_eq!(applier.kv_revision().unwrap(), before);
    // It is retry-resolvable: the same identity returns the same result at
    // the same position, and does not execute again.
    let again = applier.apply_staged(command, &record).unwrap();
    assert_eq!(again.position, outcome.position);
    assert_eq!(again.result_digest, outcome.result_digest);
    // The recorded result names the rejection.
    let gated = applier.store().reader().snapshot().unwrap();
    let stored = coord_storage::retry::lookup(gated.view(), &retry_key(1))
        .unwrap()
        .expect("retained");
    drop(gated);
    let response: Response = postcard::from_bytes(&stored.response).unwrap();
    assert_eq!(
        response.outcome,
        Outcome::ErrRejected {
            reason: RejectionReason::TooManyDeletes
        }
    );
    // A valid write after it proceeds: nothing is wedged.
    let (command, record) = payload(2, &put(b"after", b"1"));
    let outcome = applier.apply_staged(command, &record).unwrap();
    assert!(outcome.revision.is_some());
    assert_eq!(
        outcome.position.get(),
        again.position.get() + 1,
        "the rejection occupied exactly one position"
    );
}

/// Write `count` current entries directly, in one administrative batch:
/// the planner counts them, and seeding them one command at a time would
/// spend thousands of executions on setup.
fn seed_keys(applier: &mut Applier<StoreWorker<ModelEngine>>, count: u32) {
    let entry = coord_state::KvEntry {
        value: b"v".to_vec(),
        create_revision: KvRevision::new(1).unwrap(),
        mod_revision: KvRevision::new(1).unwrap(),
        version: 1,
        lease: None,
        lease_generation: None,
    };
    let updates: Vec<_> = (0..count)
        .map(|i| coord_core::effect::StoreUpdate {
            collection: coord_store_api::registry::Collection::KvCurrentV1.id(),
            key: coord_storage::codecs::current_key(&NS, &i.to_be_bytes()),
            value: Some(coord_storage::codecs::encode_current(&entry).unwrap()),
        })
        .collect();
    let base = applier.store().application_base();
    let barrier = applier.alloc().allocate();
    applier
        .store_mut()
        .submit(PersistBatch {
            barrier,
            base: Some(base),
            updates,
        })
        .unwrap();
    applier.store_mut().flush().unwrap();
}

/// The planner's delete limit, read from its defaults.
struct PlanLimitsProbe;
impl PlanLimitsProbe {
    fn max_delete_keys() -> u32 {
        u32::try_from(coord_state::PlanLimits::default().max_delete_keys).unwrap()
    }
}

#[test]
fn a_commit_established_by_reconciliation_still_reaches_open_watches() {
    let engine = ModelEngine::new();
    let mut applier = applier(engine);
    let registration = applier
        .hub()
        .register(WatchSpec {
            namespace: NS,
            key: vec![],
            range_end: Some(vec![0xff]),
            start_revision: None,
            prev_kv: false,
            progress_notify: false,
            queue_capacity: 64,
        })
        .unwrap();
    applier.hub().replay_complete(registration.id).unwrap();
    // A write whose commit takes effect but is acknowledged as unknown.
    applier
        .store_mut()
        .engine_mut()
        .script_commit(CommitScript::Indeterminate { applied: true });
    let (command, record) = payload(1, &put(b"a", b"1"));
    let first = applier.apply_staged(command, &record).unwrap();
    let r1 = first.revision.expect("the commit took effect");
    // A following ordinary write.
    let (command, record) = payload(2, &put(b"b", b"2"));
    let second = applier.apply_staged(command, &record).unwrap();
    let r2 = second.revision.expect("applied");
    assert_eq!(r2.get(), r1.get() + 1);
    // The watch saw both revisions, in order and once each: the hub never
    // fell behind, so nothing later was refused as a gap.
    let mut seen = Vec::new();
    while let Some(item) = applier.hub().next(registration.id, |_| true) {
        match item {
            WatchItem::Batch(b) => seen.push(b.revision),
            WatchItem::Progress(_) => {}
            WatchItem::Closed { reason, .. } => panic!("{reason:?}"),
        }
    }
    assert_eq!(seen, vec![r1, r2], "each revision once, in order");
    assert_eq!(applier.hub().published(), r2);
}

#[test]
fn a_view_too_large_to_build_is_a_rejection_and_never_blocks_successors() {
    // The view is built before the planner runs, so a request whose
    // touched interval exceeds the schema's view budget never reached the
    // terminal-rejection path: it returned an error with no executed
    // identity and no position advance, and every successor waited behind
    // a command that would fail again on every retry.
    let mut applier = applier(ModelEngine::new());
    let rows = ViewBudget::SCHEMA.max_rows + 1;
    seed_keys(&mut applier, rows);
    let before = applier.kv_revision().unwrap();
    // A range delete loads every key of its interval (a read loads only
    // its page, #390), and this one holds more than the view's budget.
    let doomed = req(CanonicalOperation::DeleteRange(DeleteRangeOp {
        range: KeyRange::interval(vec![0], vec![0xff, 0xff, 0xff, 0xff]),
        prev_kv: false,
    }));
    let (command, record) = payload(1, &doomed);
    let outcome = applier
        .apply_staged(command, &record)
        .expect("a result, not an error");
    assert_eq!(outcome.revision, None, "a refusal writes nothing");
    assert_eq!(applier.kv_revision().unwrap(), before);
    // Retry-resolvable at the same position, with the same result.
    let again = applier.apply_staged(command, &record).unwrap();
    assert_eq!(again.position, outcome.position);
    assert_eq!(again.result_digest, outcome.result_digest);
    let gated = applier.store().reader().snapshot().unwrap();
    let stored = coord_storage::retry::lookup(gated.view(), &retry_key(1))
        .unwrap()
        .expect("retained");
    drop(gated);
    let response: Response = postcard::from_bytes(&stored.response).unwrap();
    assert_eq!(
        response.outcome,
        Outcome::ErrRejected {
            reason: RejectionReason::ViewTooLarge
        }
    );
    // The write behind it proceeds.
    let (command, record) = payload(2, &put(b"after", b"1"));
    let outcome = applier.apply_staged(command, &record).unwrap();
    assert!(outcome.revision.is_some());
    assert_eq!(
        outcome.position.get(),
        again.position.get() + 1,
        "the rejection occupied exactly one position"
    );
}

/// A range read over `count` seeded keys: it mutates nothing and
/// publishes no event, so only its response has any size.
fn range_all() -> LogicalRequest {
    req(CanonicalOperation::Range(RangeOp {
        range: KeyRange::interval(vec![0u8], vec![0xffu8]),
        revision: None,
        limit: 0,
        count_only: false,
        keys_only: false,
    }))
}

#[test]
fn the_overlay_bound_is_checked_against_the_plan_it_would_hold() {
    // The byte bound is on what the overlay holds *after* admitting a
    // plan. Checking only what it held before let a single plan of any
    // size in, and a range read — no mutations, no events — was charged
    // nothing at all while its response carried every value it returned.
    let mut applier = applier(ModelEngine::new());
    seed_keys(&mut applier, 64);
    let request = range_all();
    let (command, record) = payload(1, &request);
    let ask = coord_consensus::SpeculationRequest {
        command,
        prefix: vec![],
        position: ExecutionPosition::new(
            applier.store().application_base().execution_position.get() + 1,
        )
        .unwrap(),
    };
    // Generous bound: the read is speculated, and the overlay is charged
    // the response it holds, not zero.
    let mut overlay = Overlay::new();
    let outcome = speculate(
        applier.store(),
        &mut overlay,
        &SpeculationLimits {
            max_commands: 8,
            max_bytes: 1 << 20,
        },
        &ask,
        &record,
    )
    .expect("speculated");
    assert!(
        outcome.response.len() > 64,
        "the read returned the seeded rows: {} bytes",
        outcome.response.len()
    );
    let charged = overlay.bytes();
    assert!(
        charged >= outcome.response.len(),
        "the response is charged: {charged} < {}",
        outcome.response.len()
    );
    // The same read under a bound smaller than its own response is
    // refused, even though the overlay was empty.
    let mut tight = Overlay::new();
    let refused = speculate(
        applier.store(),
        &mut tight,
        &SpeculationLimits {
            max_commands: 8,
            max_bytes: charged - 1,
        },
        &ask,
        &record,
    );
    assert!(
        matches!(refused, Err(SpeculationRefused::OverBudget)),
        "{refused:?}"
    );
    assert_eq!(tight.bytes(), 0, "a refusal leaves the overlay unchanged");
    assert!(tight.is_empty());
    // Retiring the plan returns exactly what admitting it took.
    overlay.retire(&command);
    assert_eq!(overlay.bytes(), 0);
}

/// Put the domain's revision counter at `revision`.
///
/// Fixture construction: it lets the obsolete versions below be written
/// at revisions genuinely below the current one, as a replica that has
/// been running for a while would hold them.
fn set_kv_revision(applier: &mut Applier<StoreWorker<ModelEngine>>, revision: u64) {
    let base = applier.store().application_base();
    let barrier = applier.alloc().allocate();
    applier
        .store_mut()
        .submit(PersistBatch {
            barrier,
            base: Some(base),
            updates: vec![coord_core::effect::StoreUpdate {
                collection: coord_store_api::registry::Collection::MetaV1.id(),
                key: coord_store_api::registry::meta_fields::KV_REVISION.to_vec(),
                value: Some(coord_storage::codecs::encode_counter(revision).unwrap()),
            }],
        })
        .unwrap();
    applier.store_mut().flush().unwrap();
}

/// Seed `versions` obsolete stored versions of `key`, every one strictly
/// below `current`.
///
/// This is what a replica that has not collected them holds on disk; a
/// replica that has collected them holds only the current entry. Nothing
/// logical distinguishes the two.
fn seed_obsolete_versions(
    applier: &mut Applier<StoreWorker<ModelEngine>>,
    key: &[u8],
    versions: u32,
    current: u64,
) {
    assert!(
        current > u64::from(versions),
        "the versions must be below it"
    );
    let updates: Vec<_> = (1..=versions)
        .map(|v| {
            let revision =
                KvRevision::new(current - u64::from(versions) + u64::from(v) - 1).unwrap();
            let entry = coord_state::KvEntry {
                value: format!("obsolete-{v}").into_bytes(),
                create_revision: KvRevision::new(1).unwrap(),
                mod_revision: revision,
                version: u64::from(v),
                lease: None,
                lease_generation: None,
            };
            coord_core::effect::StoreUpdate {
                collection: coord_store_api::registry::Collection::KvHistoryV1.id(),
                key: coord_storage::codecs::history_key(&NS, key, revision),
                value: Some(
                    coord_storage::codecs::encode_history(
                        &coord_storage::codecs::HistoryRecordV1 { entry: Some(entry) },
                    )
                    .unwrap(),
                ),
            }
        })
        .collect();
    let base = applier.store().application_base();
    let barrier = applier.alloc().allocate();
    applier
        .store_mut()
        .submit(PersistBatch {
            barrier,
            base: Some(base),
            updates,
        })
        .unwrap();
    applier.store_mut().flush().unwrap();
}

#[test]
fn local_garbage_collection_progress_never_changes_a_replicated_outcome() {
    // The view budget was charged against physical rows scanned, and a
    // historical read scans every stored version of the keys it covers.
    // Garbage collection runs at its own pace on each replica, so two
    // replicas holding the same logical state at the same compaction
    // floor could disagree about the same chosen command: the collected
    // one answered the read, the uncollected one exceeded the budget and
    // durably recorded a rejection. That is a mutation on one replica
    // and a rejection on another, not merely different timing.
    let versions = ViewBudget::SCHEMA.max_rows + 16;
    let start = u64::from(versions) + 1;
    let mut churned = applier(ModelEngine::new());
    let mut collected = applier(ModelEngine::new());
    // Both reach the same logical state at the same revision.
    for a in [&mut churned, &mut collected] {
        set_kv_revision(a, start);
        let (command, record) = payload(1, &put(b"hot", b"final"));
        a.apply_staged(command, &record).unwrap();
    }
    let revision = churned.kv_revision().unwrap();
    assert_eq!(revision, collected.kv_revision().unwrap());
    // One replica still holds every obsolete version below the current
    // entry; the other has collected them. Nothing logical distinguishes
    // the two, and their compaction floors are the same.
    seed_obsolete_versions(&mut churned, b"hot", versions, revision.get());

    let historical = req(CanonicalOperation::Range(RangeOp {
        range: KeyRange::interval(b"h".to_vec(), b"i".to_vec()),
        revision: Some(revision),
        limit: 0,
        count_only: false,
        keys_only: false,
    }));
    let (command, record) = payload(2, &historical);
    let churned_outcome = churned
        .apply_staged(command, &record)
        .expect("a result, not a local failure");
    let collected_outcome = collected.apply_staged(command, &record).expect("a result");

    let stored_response = |a: &mut Applier<StoreWorker<ModelEngine>>| {
        let gated = a.store().reader().snapshot().unwrap();
        let record = coord_storage::retry::lookup(gated.view(), &retry_key(2))
            .unwrap()
            .expect("retained");
        drop(gated);
        postcard::from_bytes::<Response>(&record.response).unwrap()
    };
    let churned_response = stored_response(&mut churned);
    let collected_response = stored_response(&mut collected);
    assert!(
        !matches!(
            churned_response.outcome,
            Outcome::ErrRejected {
                reason: RejectionReason::ViewTooLarge
            }
        ),
        "uncollected history is not a reason to reject: {:?}",
        churned_response.outcome
    );
    // The same command against the same logical state gives the same
    // answer, whatever each replica happens to have collected.
    assert_eq!(
        churned_response.outcome, collected_response.outcome,
        "the outcome is the logical state's, not local cleanup progress"
    );
    assert_eq!(
        churned_outcome.result_digest,
        collected_outcome.result_digest
    );
    assert!(churned_outcome.revision.is_none() && collected_outcome.revision.is_none());
}

#[test]
fn an_admission_refusal_finishes_the_command_it_refuses() {
    // Retry admission could refuse a chosen command with no terminal
    // outcome and no position advance: it failed again on every retry
    // and every successor waited behind it for ever.
    let mut applier = applier(ModelEngine::new());
    // A request whose sequence is far beyond the session's window.
    let beyond = 1u64 << 40;
    let (command, record) = payload(beyond, &put(b"k", b"v"));
    let outcome = applier
        .apply_staged(command, &record)
        .expect("a result, not an error");
    assert_eq!(outcome.revision, None, "a refusal writes nothing");
    let gated = applier.store().reader().snapshot().unwrap();
    // The refusal writes no retry record: the key it names is not bound
    // to it, so no other command's result can be overwritten.
    assert!(
        coord_storage::retry::lookup(gated.view(), &retry_key(beyond))
            .unwrap()
            .is_none(),
        "an out-of-window sequence binds nothing"
    );
    drop(gated);
    // The command behind it proceeds at the next position.
    let (next, next_record) = payload(1, &put(b"after", b"1"));
    let after = applier.apply_staged(next, &next_record).unwrap();
    assert!(after.revision.is_some());
    assert_eq!(
        after.position.get(),
        outcome.position.get() + 1,
        "the refusal occupied exactly one position"
    );
}

#[test]
fn a_refused_command_is_recorded_as_executed() {
    // A refusal took its position and left no executed row, so a restart
    // read the command back as unexecuted and executed it again at the
    // next free position. Positions after it shifted on that voter only,
    // and a new leader it became chained after the stale command (the
    // d12-11 divergence, task-d12).
    let mut applier = applier(ModelEngine::new());
    let (first, first_record) = payload(1, &put(b"before", b"1"));
    applier.apply_staged(first, &first_record).unwrap();
    // An out-of-window sequence: refused at admission.
    let beyond = 1u64 << 40;
    let (window, window_record) = payload(beyond, &put(b"k", b"v"));
    let refused_window = applier.apply_staged(window, &window_record).unwrap();
    // The establishing operation with no admission: refused before any
    // admission is consulted.
    let (mismatch, mut mismatch_record) = payload(2, &req(CanonicalOperation::ConsumeAdmission));
    mismatch_record.admission = None;
    let refused_mismatch = applier.apply_staged(mismatch, &mismatch_record).unwrap();
    let gated = applier.store().reader().snapshot().unwrap();
    use coord_store_api::engine::OrderedRead as _;
    for (command, outcome) in [(window, &refused_window), (mismatch, &refused_mismatch)] {
        // Keyed by its position, naming the command (task-d113, step 2).
        let bytes = gated
            .view()
            .get(
                coord_store_api::registry::Collection::ExecutionV1.id(),
                &coord_storage::codecs::position_key(outcome.position),
            )
            .unwrap()
            .expect("a refused command executed");
        let execution = coord_storage::codecs::decode_execution(&bytes).unwrap();
        assert_eq!(execution.command, command);
        let row = execution.executed;
        assert_eq!(row.position, outcome.position);
        assert_eq!(row.revision, None);
        assert_eq!(row.result_digest, outcome.result_digest);
    }
    // Still nothing under the refused command's retry key.
    assert!(
        coord_storage::retry::lookup(gated.view(), &retry_key(beyond))
            .unwrap()
            .is_none()
    );
    // What a restart replays: every executed command, in the order it
    // executed.
    let recovered = coord_storage::protocol::read_protocol(
        gated.view(),
        ConfigurationEpoch::new(1).unwrap(),
        ViewBudget::default(),
    )
    .unwrap();
    assert_eq!(recovered.history, vec![first, window, mismatch]);
    // A refusal is no nothing's execution: its digest covers the
    // revision it ran at (#328's item 6).
    assert!(recovered.nothing_history.is_empty());
}

#[test]
fn a_planner_valid_response_always_fits_its_retry_record() {
    // The planner allowed responses four times larger than the envelope
    // that stores the retained result, so a response could plan and then
    // fail to persist, leaving the chosen command unresolved. The limits
    // are aligned now; this holds the behaviour at the boundary.
    let mut applier = applier(ModelEngine::new());
    // Three large values: comfortably inside the view budget, and over
    // the retry envelope had the planner still allowed 8 MiB.
    let value = vec![b'x'; 768 * 1024];
    for (i, key) in [b"big-1", b"big-2", b"big-3"].iter().enumerate() {
        let (command, record) = payload(i as u64 + 1, &put(key.as_slice(), &value));
        applier.apply_staged(command, &record).unwrap();
    }
    let (command, record) = payload(10, &range_all());
    let outcome = applier
        .apply_staged(command, &record)
        .expect("a result, not a storage error");
    let gated = applier.store().reader().snapshot().unwrap();
    let stored = coord_storage::retry::lookup(gated.view(), &retry_key(10))
        .unwrap()
        .expect("the result is retained, whatever it is");
    drop(gated);
    let response: Response = postcard::from_bytes(&stored.response).unwrap();
    // Either the values came back or the size was refused in an ordered
    // way; what must not happen is an unresolved command.
    match response.outcome {
        Outcome::Range { .. } => {}
        Outcome::ErrRejected {
            reason: RejectionReason::ResponseTooLarge,
        } => {}
        other => panic!("{other:?}"),
    }
    // And the command behind it proceeds.
    let (next, next_record) = payload(11, &put(b"after", b"1"));
    let after = applier.apply_staged(next, &next_record).unwrap();
    assert_eq!(after.position.get(), outcome.position.get() + 1);
}

/// A command decided as nothing (task-d121) executes as its canonical
/// refusal: it takes the next position, changes no key and no revision,
/// binds nothing under a retry key, and its executed row holds the one
/// digest a decided nothing's row holds, with no payload at its position.
#[test]
fn a_decided_nothing_executes_as_its_canonical_refusal() {
    use coord_consensus::commands::NOTHING_ADMISSION;
    use coord_store_api::engine::OrderedRead as _;
    use coord_store_api::registry::Collection;
    let mut applier = applier(ModelEngine::new());
    let (first, first_record) = payload(1, &put(b"before", b"1"));
    let before = applier.apply_staged(first, &first_record).unwrap();
    let nothing = CommandId(coord_types::identity::Digest32([0x4e; 32]));
    support::stage_record(applier.store_mut(), &nothing, NOTHING_ADMISSION);
    let outcome = applier.apply_nothing(nothing).unwrap();
    assert_eq!(outcome.position.get(), before.position.get() + 1);
    assert_eq!(outcome.revision, None);
    assert_eq!(
        outcome.response,
        coord_storage::retry::decided_nothing_response()
    );
    assert_eq!(
        outcome.result_digest,
        coord_storage::retry::decided_nothing_digest()
    );
    let response: Response = postcard::from_bytes(&outcome.response).unwrap();
    assert_eq!(response, Response::decided_nothing());

    let gated = applier.store().reader().snapshot().unwrap();
    let at = coord_storage::codecs::position_key(outcome.position);
    let bytes = gated
        .view()
        .get(Collection::ExecutionV1.id(), &at)
        .unwrap()
        .expect("the nothing executed");
    let execution = coord_storage::codecs::decode_execution(&bytes).unwrap();
    assert_eq!(execution.command, nothing);
    assert_eq!(execution.executed.revision, None);
    assert_eq!(
        execution.executed.result_digest,
        coord_storage::retry::decided_nothing_digest()
    );
    assert!(
        gated
            .view()
            .get(Collection::PayloadV1.id(), &at)
            .unwrap()
            .is_none(),
        "no payload at a nothing's position"
    );
    let recovered = coord_storage::protocol::read_protocol(
        gated.view(),
        ConfigurationEpoch::new(1).unwrap(),
        ViewBudget::default(),
    )
    .unwrap();
    // Its decided record comes back as a nothing, executed at its
    // position, with no payload to recover.
    assert!(
        recovered
            .records
            .iter()
            .any(|(c, r)| *c == nothing && r.is_nothing())
    );
    assert!(recovered.executed.contains(&(nothing, outcome.position)));
    assert!(recovered.payloads.iter().all(|(c, _)| *c != nothing));
    // Its record answers for it, so it is no history to read as nothing.
    assert!(recovered.nothing_history.is_empty());
    // Read under a later epoch, whose decided records these aren't, both
    // commands are history, and the executed row alone says which one
    // was a decided nothing (#328's item 6): the tombstone a restart
    // rebuilds once the record is gone.
    let later = coord_storage::protocol::read_protocol(
        gated.view(),
        ConfigurationEpoch::new(2).unwrap(),
        ViewBudget::default(),
    )
    .unwrap();
    assert_eq!(later.history, vec![first, nothing]);
    assert_eq!(later.nothing_history, vec![nothing]);
    // A donor serves it in a catch-up page with no payload, on its decided
    // record and the canonical digest together. The write before it comes
    // with its payload.
    let epoch = ConfigurationEpoch::new(1).unwrap();
    let entry = coord_storage::protocol::catch_up_entry(&gated, epoch, &nothing)
        .unwrap()
        .expect("a donor serves an executed nothing");
    assert_eq!(entry.payload, None);
    assert!(entry.decided.as_ref().is_some_and(|r| r.is_nothing()));
    assert_eq!(entry.position, outcome.position);
    assert_eq!(
        entry.result_digest,
        coord_storage::retry::decided_nothing_digest()
    );
    assert_eq!(entry.admission(), Some(NOTHING_ADMISSION));
    // Short of the canonical digest, the same decided record is no
    // nothing's to serve without a payload (#328 review).
    let executed = coord_storage::protocol::executed_record(&gated, &nothing)
        .unwrap()
        .expect("executed");
    let other = coord_storage::codecs::ExecutedRecordV1 {
        result_digest: coord_types::identity::Digest32([0x11; 32]),
        ..executed
    };
    assert!(
        coord_storage::protocol::catch_up_entry_at(&gated, epoch, &nothing, other)
            .unwrap()
            .is_none()
    );
    let ordinary = coord_storage::protocol::catch_up_entry(&gated, epoch, &first)
        .unwrap()
        .expect("served");
    assert!(ordinary.payload.is_some());
    drop(gated);

    // The revision did not move: the next write takes the one after the
    // write before the nothing.
    let (next, next_record) = payload(2, &put(b"after", b"1"));
    let after = applier.apply_staged(next, &next_record).unwrap();
    assert_eq!(after.position.get(), outcome.position.get() + 1);
    assert_eq!(
        after.revision.map(|r| r.get()),
        before.revision.map(|r| r.get() + 1)
    );
}

/// A restart reads a decided nothing's record back with no payload row
/// (task-d121), and refuses one that has a payload row beside it: two
/// values of one command. The negative control is the plain record, whose
/// missing payload row is still corrupt.
#[test]
fn a_restart_reads_a_nothing_without_a_payload_and_refuses_one_with() {
    use coord_consensus::commands::NOTHING_ADMISSION;
    use coord_storage::Persistence as _;
    let read = |applier: &Applier<StoreWorker<ModelEngine>>| {
        let gated = applier.store().reader().snapshot().unwrap();
        coord_storage::protocol::read_protocol(
            gated.view(),
            ConfigurationEpoch::new(1).unwrap(),
            ViewBudget::default(),
        )
    };
    let mut applier = applier(ModelEngine::new());
    let nothing = CommandId(coord_types::identity::Digest32([0x4e; 32]));
    support::stage_record(applier.store_mut(), &nothing, NOTHING_ADMISSION);
    applier.store_mut().lower().unwrap();
    let recovered = read(&applier).unwrap();
    assert!(
        recovered
            .records
            .iter()
            .any(|(c, r)| *c == nothing && r.is_nothing())
    );
    assert!(recovered.payloads.iter().all(|(c, _)| *c != nothing));

    // A payload put before the nothing's record, and never deleted.
    let mut applier = applier_fresh();
    let (with, with_payload) = payload(3, &put(b"k", b"v"));
    support::stage(applier.store_mut(), &with, &with_payload);
    support::stage_record(applier.store_mut(), &with, NOTHING_ADMISSION);
    applier.store_mut().lower().unwrap();
    let err = read(&applier).unwrap_err();
    assert!(format!("{err:?}").contains("decided nothing"), "{err:?}");

    // Under facts, a record without its payload row is corrupt.
    let mut applier = applier_fresh();
    let plain = CommandId(coord_types::identity::Digest32([0x50; 32]));
    support::stage_record(
        applier.store_mut(),
        &plain,
        coord_types::identity::Digest32([7; 32]),
    );
    applier.store_mut().lower().unwrap();
    let err = read(&applier).unwrap_err();
    assert!(
        format!("{err:?}").contains("without its payload row"),
        "{err:?}"
    );
}

fn applier_fresh() -> Applier<StoreWorker<ModelEngine>> {
    applier(ModelEngine::new())
}

/// What the applier answered command `seq`, from its retained response.
fn answered(applier: &mut Applier<StoreWorker<ModelEngine>>, seq: u64) -> Outcome {
    let gated = applier.store().reader().snapshot().unwrap();
    let stored = coord_storage::retry::lookup(gated.view(), &retry_key(seq))
        .unwrap()
        .expect("retained");
    drop(gated);
    postcard::from_bytes::<Response>(&stored.response)
        .unwrap()
        .outcome
}

fn range(lower: &[u8], upper: &[u8], limit: u32, count_only: bool) -> RangeOp {
    RangeOp {
        range: KeyRange::interval(lower.to_vec(), upper.to_vec()),
        revision: None,
        limit,
        count_only,
        keys_only: false,
    }
}

#[test]
fn a_range_past_the_view_budget_returns_its_page_and_counts_the_rest() {
    // Found by T5 (#394): every read of a range holding more live keys
    // than the view's budget was refused as too large, a page of 500 and
    // a count alike, because the view loaded the whole range before the
    // planner paged it. It loads the page now and counts the rest.
    let mut applier = applier(ModelEngine::new());
    let total = ViewBudget::SCHEMA.max_rows + 5;
    seed_keys(&mut applier, total);
    let all = (&[0u8][..], &[0xffu8, 0xff, 0xff, 0xff][..]);
    let key = |i: u32| i.to_be_bytes().to_vec();
    let cases = [
        (500, false, 500),
        // Zero is the schema's largest page, the whole budget's rows.
        (0, false, ViewBudget::SCHEMA.max_rows as usize),
        (0, true, 0),
    ];
    for (seq, (limit, count_only, rows)) in (1u64..).zip(cases) {
        let read = req(CanonicalOperation::Range(range(
            all.0, all.1, limit, count_only,
        )));
        let (command, record) = payload(seq, &read);
        applier.apply_staged(command, &record).unwrap();
        let Outcome::Range { items, count, more } = answered(&mut applier, seq) else {
            panic!("limit {limit}, count_only {count_only}: not a range result");
        };
        assert_eq!(count, u64::from(total), "every live key is counted");
        assert_eq!(more, !count_only, "the page is not the whole range");
        assert_eq!(items.len(), rows);
        for (i, item) in (0u32..).zip(&items) {
            assert_eq!(item.key, key(i), "the page is the range's first keys");
        }
    }
    // The next page starts after the last key of the first: the last
    // page of the range is what the rest held.
    let next = req(CanonicalOperation::Range(range(
        &key(ViewBudget::SCHEMA.max_rows),
        all.1,
        0,
        false,
    )));
    let (command, record) = payload(4, &next);
    applier.apply_staged(command, &record).unwrap();
    let Outcome::Range { items, count, more } = answered(&mut applier, 4) else {
        panic!("not a range result");
    };
    assert_eq!((count, more, items.len()), (5, false, 5));
    assert_eq!(items[4].key, key(total - 1));
}

#[test]
fn a_transaction_counts_its_own_writes_in_a_paged_range() {
    let mut applier = applier(ModelEngine::new());
    let total = ViewBudget::SCHEMA.max_rows + 5;
    seed_keys(&mut applier, total);
    let all = (&[0u8][..], &[0xffu8, 0xff, 0xff, 0xff][..]);
    let write = |key: Vec<u8>| {
        BranchOp::Put(PutOp {
            key,
            value: b"w".to_vec(),
            lease: None,
            prev_kv: false,
        })
    };
    // A new key before the first page's keys, and a key the range already
    // holds, past the page: the count gains one, and the page starts at
    // the new key.
    let txn = req(CanonicalOperation::Txn(TxnOp {
        compares: Vec::new(),
        success: vec![
            write(vec![0, 0, 0]),
            write((total - 1).to_be_bytes().to_vec()),
            BranchOp::Range(range(all.0, all.1, 3, false)),
            BranchOp::Range(range(all.0, all.1, 0, true)),
        ],
        failure: Vec::new(),
    }));
    let (command, record) = payload(1, &txn);
    applier.apply_staged(command, &record).unwrap();
    let Outcome::Txn { results, .. } = answered(&mut applier, 1) else {
        panic!("not a transaction result");
    };
    let Outcome::Range { items, count, more } = &results[2] else {
        panic!("not a range result: {:?}", results[2]);
    };
    assert_eq!((*count, *more), (u64::from(total) + 1, true));
    let keys: Vec<_> = items.iter().map(|i| i.key.clone()).collect();
    assert_eq!(
        keys,
        vec![
            vec![0, 0, 0],
            0u32.to_be_bytes().to_vec(),
            1u32.to_be_bytes().to_vec()
        ]
    );
    let Outcome::Range { count, items, .. } = &results[3] else {
        panic!("not a range result: {:?}", results[3]);
    };
    assert_eq!((*count, items.len()), (u64::from(total) + 1, 0));
}

#[test]
fn a_read_at_a_revision_loads_its_page_and_counts_the_rest() {
    // A small budget stands in for the schema's: a read at revision R
    // keeps only the keys its page returns, counts the rest at R, and is
    // no longer charged for the keys live now as well.
    let mut applier = applier(ModelEngine::new());
    let key = |i: u32| format!("k{i:02}").into_bytes();
    let mut seq = 0u64;
    let mut apply = |applier: &mut Applier<StoreWorker<ModelEngine>>, request: &LogicalRequest| {
        seq += 1;
        let (command, record) = payload(seq, request);
        applier.apply_staged(command, &record).unwrap();
    };
    for i in 0..30 {
        apply(&mut applier, &put(&key(i), b"old"));
    }
    let at = applier.kv_revision().unwrap();
    // After R: ten more keys, and the first five rewritten.
    for i in 30..40 {
        apply(&mut applier, &put(&key(i), b"new"));
    }
    for i in 0..5 {
        apply(&mut applier, &put(&key(i), b"new"));
    }
    let budget = ViewBudget {
        max_rows: 8,
        max_bytes: ViewBudget::SCHEMA.max_bytes,
    };
    let read = |revision: Option<KvRevision>, limit: u32, count_only: bool| {
        let mut r = range(b"k", b"l", limit, count_only);
        r.revision = revision;
        req(CanonicalOperation::Range(r))
    };
    let gated = applier.store().reader().snapshot().unwrap();
    let outcome = |request: &LogicalRequest| {
        let view = coord_storage::build_read_view(&gated, NS, ALICE, request, budget)
            .expect("the page fits the budget");
        coord_state::plan(request, &view, &coord_state::PlanLimits::default())
            .unwrap()
            .response
            .outcome
    };
    for (revision, total, value) in [(Some(at), 30, &b"old"[..]), (None, 40, &b"new"[..])] {
        let Outcome::Range { items, count, more } = outcome(&read(revision, 5, false)) else {
            panic!("not a range result");
        };
        assert_eq!((count, more), (total, true), "at {revision:?}");
        let keys: Vec<_> = items.iter().map(|i| i.key.clone()).collect();
        assert_eq!(keys, (0..5).map(key).collect::<Vec<_>>());
        assert!(
            items.iter().all(|i| i.entry.value == value),
            "at {revision:?}"
        );
        let Outcome::Range { items, count, more } = outcome(&read(revision, 0, true)) else {
            panic!("not a range result");
        };
        assert_eq!(
            (count, more, items.len()),
            (total, false, 0),
            "at {revision:?}"
        );
    }
    // A page larger than the budget is still refused by it.
    assert_eq!(
        coord_storage::build_read_view(&gated, NS, ALICE, &read(Some(at), 9, false), budget),
        Err(coord_storage::ViewBuildError::BudgetExceeded)
    );
}

/// A small random number generator: the tests below want the same commands on
/// each run.
struct Dice(u64);

impl Dice {
    /// A number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn key(&mut self) -> Vec<u8> {
        format!("k{}", self.below(6)).into_bytes()
    }

    /// Few values, so that a command often has one twice.
    fn value(&mut self) -> Vec<u8> {
        let byte = self.below(3) as u8;
        vec![byte; [0, 3, 300][self.below(3) as usize]]
    }

    fn lease(&mut self) -> LeaseId {
        LeaseId([self.below(3) as u8 + 1; 16])
    }

    fn put(&mut self) -> PutOp {
        PutOp {
            key: self.key(),
            value: self.value(),
            lease: self.one_in(8).then(|| self.lease()),
            prev_kv: self.one_in(6),
        }
    }

    fn branch(&mut self) -> Vec<BranchOp> {
        let ops = self.below(4);
        (0..ops)
            .map(|_| match self.below(8) {
                0 => BranchOp::DeleteRange(DeleteRangeOp {
                    range: KeyRange::exact(self.key()),
                    prev_kv: self.one_in(2),
                }),
                1 => BranchOp::Range(range(b"k0", b"k9", 3, false)),
                _ => BranchOp::Put(self.put()),
            })
            .collect()
    }

    /// Any operation on keys or leases. `expected` is a revision that an
    /// update or a comparison may go by, mostly the key's own.
    fn operation(&mut self, seq: u64, key: Vec<u8>, expected: u64) -> CanonicalOperation {
        let ttl_seconds = if self.one_in(5) { 30 } else { 0 };
        let binding = (ttl_seconds > 0).then(|| {
            let mut id = [9; 16];
            id[..8].copy_from_slice(&seq.to_be_bytes());
            LeaseId(id)
        });
        let expected_mod_revision = KvRevision::new(expected).unwrap();
        match self.below(20) {
            0..=3 => CanonicalOperation::Put(self.put()),
            4..=8 => CanonicalOperation::Txn(TxnOp {
                compares: vec![Compare {
                    key,
                    target: CompareTarget::ModRevision,
                    result: CompareResult::Equal,
                    operand: CompareOperand::Counter(expected),
                }],
                success: self.branch(),
                failure: self.branch(),
            }),
            9 | 10 => CanonicalOperation::KineCreate(KineCreateOp {
                key,
                value: self.value(),
                ttl_seconds,
                binding,
            }),
            11..=15 => CanonicalOperation::KineUpdate(KineUpdateOp {
                key,
                value: self.value(),
                expected_mod_revision,
                ttl_seconds,
                binding,
            }),
            16 => CanonicalOperation::KineDelete(KineDeleteOp {
                key,
                expected_mod_revision: None,
            }),
            17 => CanonicalOperation::LeaseGrant {
                lease_id: self.lease(),
                ttl_seconds: 60,
            },
            18 => CanonicalOperation::LeaseRevoke {
                lease_id: self.lease(),
            },
            _ => CanonicalOperation::Range(range(b"k0", b"k9", 0, false)),
        }
    }
}

/// What `request` would do if it executed next, and the event rows then.
fn planned(
    applier: &Applier<StoreWorker<ModelEngine>>,
    request: &LogicalRequest,
) -> Option<ApplyPlan> {
    let gated = applier.store().reader().snapshot().unwrap();
    let view = build_authorized_view(&gated, NS, &SESSION, request, ViewBudget::SCHEMA).unwrap();
    plan(request, &view, &PlanLimits::default()).ok()
}

/// The plan that a journal's record of `facts` gives back for `request`.
fn given_back(
    plan: &ApplyPlan,
    facts: &Facts<&Response>,
    request: &LogicalRequest,
) -> Option<ApplyPlan> {
    let facts = postcard::from_bytes(&postcard::to_allocvec(facts).unwrap()).unwrap();
    let replaced = |key: &[u8], at: KvRevision| {
        let replaced = plan.events.iter().filter(|event| event.key == key);
        let mut replaced = replaced.filter_map(|event| event.prev.clone());
        Ok::<_, ()>(replaced.find(|entry| entry.mod_revision == at))
    };
    let puts = puts_of(&request.operation);
    plan_of(
        facts,
        plan.base,
        plan.position,
        plan.revision,
        &puts,
        replaced,
    )
    .unwrap()
}

/// Every command that only puts keys, without a lease before or after, and
/// every one that changes nothing comes back whole from its facts (TIP-0003,
/// phase F7). The others have none. Here the applier checks the same of each
/// command it executes, as in every test, with what the event rows say.
#[test]
fn random_commands_come_back_from_their_facts() {
    let (mut wrote, mut answered, mut nothing, mut rows) = (0, 0, 0, 0);
    for seed in 1..=4u64 {
        let mut dice = Dice(0x9e37_79b9_7f4a_7c15u64.wrapping_mul(seed) | 1);
        let mut applier = applier(ModelEngine::new());
        for seq in 1..=300u64 {
            let key = dice.key();
            let gated = applier.store().reader().snapshot().unwrap();
            let current = codecs::current_key(&NS, &key);
            let current = gated.view().get(Collection::KvCurrentV1.id(), &current);
            let own = current.unwrap().map_or(1, |row| {
                let entry = codecs::decode_current(&row).unwrap();
                entry.mod_revision.get()
            });
            drop(gated);
            let expected = if dice.one_in(4) { own + 1 } else { own };
            let request = req(dice.operation(seq, key, expected));
            // Some transactions write a key twice, which none may.
            if CommandId::derive(&retry_key(seq), &request).is_err() {
                continue;
            }
            if let Some(plan) = planned(&applier, &request) {
                let puts_only = plan
                    .mutations
                    .iter()
                    .all(|m| matches!(m, Mutation::Write { entry, .. } if entry.lease.is_none()));
                let facts = facts_of(&plan, &puts_of(&request.operation));
                assert_eq!(facts.is_some(), puts_only, "{request:?}: {plan:?}");
                match &facts {
                    None => rows += 1,
                    Some(facts) => {
                        assert_eq!(given_back(&plan, facts, &request).as_ref(), Some(&plan));
                        match facts.answer {
                            Answer::Updated => answered += 1,
                            Answer::Given(_) if facts.writes.is_empty() => nothing += 1,
                            Answer::Given(_) => wrote += 1,
                        }
                    }
                }
            }
            let (command, record) = payload(seq, &request);
            applier.apply_staged(command, &record).unwrap();
        }
    }
    let seen = [wrote, answered, nothing, rows];
    assert!(seen.iter().all(|n| *n > 60), "{seen:?}");
}

/// The facts of an update say nothing of its key, its value or the value
/// that it replaced. With another command, or without the version that it
/// replaced, they give nothing back.
#[test]
fn facts_are_small_and_go_with_one_command() {
    let mut applier = applier(ModelEngine::new());
    let (command, record) = payload(1, &put(b"key", &[1; 4096]));
    let created = applier.apply_staged(command, &record).unwrap();
    let update = req(CanonicalOperation::KineUpdate(KineUpdateOp {
        key: b"key".to_vec(),
        value: vec![2; 4096],
        expected_mod_revision: created.revision.unwrap(),
        ttl_seconds: 0,
        binding: None,
    }));
    let plan = planned(&applier, &update).unwrap();
    let puts = puts_of(&update.operation);
    let facts = facts_of(&plan, &puts).unwrap();
    assert_eq!(facts.answer, Answer::Updated);
    assert!(postcard::to_allocvec(&facts).unwrap().len() <= 16);
    assert_eq!(given_back(&plan, &facts, &update), Some(plan.clone()));

    let read = req(CanonicalOperation::Range(range(b"k", b"l", 0, false)));
    assert_eq!(given_back(&plan, &facts, &read), None);
    let mut without = plan.clone();
    without.events[0].prev = None;
    assert_eq!(given_back(&without, &facts, &update), None);
    // And no facts are taken with another command's puts.
    let other = put(b"key", &[3; 4096]);
    assert_eq!(facts_of(&plan, &puts_of(&other.operation)), None);
}
