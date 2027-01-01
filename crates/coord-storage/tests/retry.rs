//! task-12: lost responses return the same result, changed payloads
//! conflict, a crash between materialization and notification never
//! duplicates, retired/unknown sessions and retired sequences never execute
//! as new work, and floors bound retention.

mod support;

use coord_core::effect::{BootId, PersistBatch};
use coord_core::outbox::BarrierAllocator;
use coord_redb_faultkit::{FaultBackend, FaultPlan, Tail};
use coord_state::{Outcome, PlanLimits, plan};
use coord_storage::retry::{self, Admission, Resolution, RetryBinding};
use coord_storage::{
    ApplyOutcome, GroupLimits, StoreWorker, ViewBudget, apply_plan, build_read_view,
};
use coord_storage_redb::RedbEngine;
use coord_store_api::engine::{LocalEngine, OrderedRead};
use coord_store_api::registry::Collection;
use coord_store_testkit::model::ModelEngine;
use coord_types::ids::*;
use coord_types::logical_v1::*;
use coord_types::{CommandId, RetryKey};

const NS: NamespaceId = NamespaceId([0x11; 16]);
const SESSION: SessionId = SessionId([0x51; 16]);
const CLIENT: ClientInstanceId = ClientInstanceId([0xc1; 16]);

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn key(seq: u64) -> RetryKey {
    RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SESSION,
        client_instance_id: CLIENT,
        request_sequence: RequestSequence::new(seq).unwrap(),
    }
}

fn put(k: &[u8], v: &[u8]) -> LogicalRequest {
    let mut r = LogicalRequest::new(
        NS,
        CanonicalOperation::Put(PutOp {
            key: k.to_vec(),
            value: v.to_vec(),
            lease: None,
            prev_kv: true,
        }),
    );
    r.canonicalize();
    r
}

fn binding(seq: u64, request: &LogicalRequest) -> RetryBinding {
    RetryBinding {
        retires: None,
        retry_key: key(seq),
        command_id: CommandId::derive(&key(seq), request).unwrap(),
    }
}

struct Domain<E: LocalEngine> {
    worker: StoreWorker<E>,
    alloc: BarrierAllocator,
}

impl<E: LocalEngine> Domain<E> {
    fn new(engine: E) -> Self {
        let boot = BootId([1; 16]);
        Domain {
            worker: StoreWorker::open(engine, boot, inc(), GroupLimits::default()).unwrap(),
            alloc: BarrierAllocator::new(inc(), boot),
        }
    }

    /// Persist admission rows as an ordered application batch at the
    /// current frontier (session and floor changes are execution steps).
    fn admin(&mut self, updates: Vec<coord_core::effect::StoreUpdate>) {
        self.worker
            .submit(PersistBatch {
                barrier: self.alloc.allocate(),
                base: Some(self.worker.application_base()),
                updates,
            })
            .unwrap();
        assert_eq!(self.worker.flush().unwrap().committed, 1);
    }

    fn activate_session(&mut self, window: u32) {
        let update = coord_storage::policy::bootstrap_session(
            &SESSION,
            PrincipalId([0xaa; 16]),
            window,
            true,
        )
        .unwrap();
        self.admin(update);
    }

    /// Full path: admit -> (plan -> apply) or retained result.
    fn submit(
        &mut self,
        seq: u64,
        request: &LogicalRequest,
    ) -> (Admission, Option<coord_state::Response>) {
        let b = binding(seq, request);
        let gated = self.worker.reader().snapshot().unwrap();
        let admission = retry::admit(gated.view(), &b, |_| Ok(true)).unwrap();
        if admission != Admission::New {
            return (admission, None);
        }
        let view = build_read_view(
            &gated,
            NS,
            PrincipalId([0xaa; 16]),
            request,
            ViewBudget::default(),
        )
        .unwrap();
        let planned = plan(request, &view, &PlanLimits::default()).unwrap();
        drop(gated);
        support::stage_bound(&mut self.worker, Some(&b), request);
        match apply_plan(
            &mut self.worker,
            self.alloc.allocate(),
            NS,
            &planned,
            Some(&b),
        )
        .unwrap()
        {
            ApplyOutcome::Applied(_) => (admission, Some(planned.response)),
            other => panic!("unexpected {other:?}"),
        }
    }

    fn resolve(&self, seq: u64, request: &LogicalRequest, authorized: bool) -> Resolution {
        let gated = self.worker.reader().snapshot().unwrap();
        retry::resolve(gated.view(), &binding(seq, request), |_| Ok(authorized)).unwrap()
    }

    fn retire_through(&mut self, seq: u64) {
        let gated = self.worker.reader().snapshot().unwrap();
        let updates = retry::retire_updates(
            gated.view(),
            &SESSION,
            &CLIENT,
            RequestSequence::new(seq).unwrap(),
        )
        .unwrap();
        drop(gated);
        self.admin(updates);
    }

    /// The whole path a client's request takes, acknowledging the floor
    /// its frame carries: the retirement is resolved against the view
    /// the plan is built on, before admission so the window is measured
    /// from the floor it establishes, and applied in the same batch,
    /// which is exactly what `Applier::apply_bound` does.
    fn submit_acking(
        &mut self,
        seq: u64,
        request: &LogicalRequest,
        ack_through: u64,
    ) -> (Admission, Option<coord_state::Response>) {
        let mut b = binding(seq, request);
        let gated = self.worker.reader().snapshot().unwrap();
        b.retires = retry::retirement(gated.view(), &b.retry_key, ack_through).unwrap();
        let admission = retry::admit(gated.view(), &b, |_| Ok(true)).unwrap();
        if admission != Admission::New {
            return (admission, None);
        }
        let view = build_read_view(
            &gated,
            NS,
            PrincipalId([0xaa; 16]),
            request,
            ViewBudget::default(),
        )
        .unwrap();
        let planned = plan(request, &view, &PlanLimits::default()).unwrap();
        drop(gated);
        support::stage_bound(&mut self.worker, Some(&b), request);
        match apply_plan(
            &mut self.worker,
            self.alloc.allocate(),
            NS,
            &planned,
            Some(&b),
        )
        .unwrap()
        {
            ApplyOutcome::Applied(_) => (admission, Some(planned.response)),
            other => panic!("unexpected {other:?}"),
        }
    }

    fn floor(&self) -> u64 {
        let gated = self.worker.reader().snapshot().unwrap();
        retry::floor(gated.view(), &SESSION, &CLIENT, 0)
            .unwrap()
            .floor
            .get()
    }

    fn retained(&self, seq: u64) -> bool {
        let gated = self.worker.reader().snapshot().unwrap();
        retry::lookup(gated.view(), &key(seq)).unwrap().is_some()
    }

    fn kv_revision(&self) -> u64 {
        let gated = self.worker.reader().snapshot().unwrap();
        coord_storage::codecs::read_kv_revision(gated.view())
            .unwrap()
            .get()
    }
}

#[test]
fn lost_response_with_the_same_identity_returns_the_same_result() {
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(8);
    let request = put(b"k", b"v");
    let (admission, response) = d.submit(1, &request);
    assert_eq!(admission, Admission::New);
    let response = response.unwrap();
    assert_eq!(response.revision, KvRevision::new(1).unwrap());
    // The response was lost; the client retries with the same identity.
    let (admission, again) = d.submit(1, &request);
    let Admission::Retry(record) = admission else {
        panic!("{admission:?}")
    };
    assert!(again.is_none(), "no re-execution");
    assert_eq!(d.kv_revision(), 1, "no new revision");
    let stored: coord_state::Response = postcard::from_bytes(&record.response).unwrap();
    assert_eq!(stored, response);
    // Session activation is an ordered step, so the command is position 2.
    let position = record.position;
    assert_eq!(record.position.get(), 2);
    // Resolution returns the same record only under current authorization.
    assert_eq!(d.resolve(1, &request, true), Resolution::Result(record));
    assert_eq!(d.resolve(1, &request, false), Resolution::Unauthorized);
    // The executed identity is recorded, at its position (task-d113,
    // step 2).
    let gated = d.worker.reader().snapshot().unwrap();
    let executed = gated
        .view()
        .get(
            Collection::ExecutionV1.id(),
            &coord_storage::codecs::position_key(position),
        )
        .unwrap()
        .expect("an executed row");
    assert_eq!(
        coord_storage::codecs::decode_execution(&executed)
            .unwrap()
            .command,
        binding(1, &request).command_id
    );
}

#[test]
fn changed_payload_under_the_same_retry_key_is_rejected() {
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(8);
    let first = put(b"k", b"v1");
    let second = put(b"k", b"v2");
    d.submit(1, &first);
    let (admission, response) = d.submit(1, &second);
    let expected = binding(1, &first).command_id;
    assert_eq!(admission, Admission::Conflict { bound: expected });
    assert!(response.is_none());
    assert_eq!(d.kv_revision(), 1);
    assert_eq!(
        d.resolve(1, &second, true),
        Resolution::Conflict { bound: expected }
    );
    // The first identity still resolves normally.
    assert!(matches!(d.resolve(1, &first, true), Resolution::Result(_)));
}

#[test]
fn retired_or_unknown_sessions_and_retired_sequences_never_execute() {
    let mut d = Domain::new(ModelEngine::new());
    let request = put(b"k", b"v");
    // Unknown session.
    assert_eq!(d.submit(1, &request).0, Admission::UnknownSession);
    assert_eq!(d.resolve(1, &request, true), Resolution::NoSession);
    assert_eq!(d.kv_revision(), 0);
    d.activate_session(4);
    assert_eq!(d.submit(1, &request).0, Admission::New);
    assert_eq!(d.submit(2, &put(b"k", b"v2")).0, Admission::New);
    // Pending: inside the window, not executed.
    assert_eq!(d.resolve(3, &request, true), Resolution::Pending);
    // Beyond the window.
    assert_eq!(
        d.submit(7, &request).0,
        Admission::OutOfWindow {
            floor: RequestSequence::ZERO,
            width: 4
        }
    );
    // Retire through 2: records are gone, sequences 1 and 2 are TooOld.
    d.retire_through(2);
    assert_eq!(
        d.submit(1, &request).0,
        Admission::TooOld {
            floor: RequestSequence::new(2).unwrap()
        }
    );
    assert_eq!(
        d.submit(2, &request).0,
        Admission::TooOld {
            floor: RequestSequence::new(2).unwrap()
        }
    );
    assert_eq!(
        d.resolve(1, &request, true),
        Resolution::Retired {
            floor: RequestSequence::new(2).unwrap()
        }
    );
    let gated = d.worker.reader().snapshot().unwrap();
    assert!(
        retry::lookup(gated.view(), &key(1)).unwrap().is_none(),
        "retired records are deleted: no infinite retention"
    );
    assert!(retry::lookup(gated.view(), &key(2)).unwrap().is_none());
    drop(gated);
    // The window slides with the floor.
    assert_eq!(d.submit(6, &put(b"k", b"v6")).0, Admission::New);
    assert_eq!(
        d.submit(7, &put(b"k", b"v7")).0,
        Admission::OutOfWindow {
            floor: RequestSequence::new(2).unwrap(),
            width: 4
        }
    );
    assert_eq!(d.kv_revision(), 3);
    // Retire the session: nothing executes, retries are not served.
    let update =
        coord_storage::policy::bootstrap_session(&SESSION, PrincipalId([0xaa; 16]), 4, false)
            .unwrap();
    d.admin(update);
    assert_eq!(d.submit(5, &request).0, Admission::SessionRetired);
    assert_eq!(d.submit(6, &put(b"k", b"v6")).0, Admission::SessionRetired);
    assert_eq!(d.resolve(6, &put(b"k", b"v6"), true), Resolution::NoSession);
    assert_eq!(d.kv_revision(), 3);
}

#[test]
fn retry_state_is_independent_of_epoch_and_endpoint() {
    // The same record is found from a view whose base names another epoch;
    // nothing about the record depends on envelope context.
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(8);
    let request = put(b"k", b"v");
    d.submit(1, &request);
    let gated = d.worker.reader().snapshot().unwrap();
    let record = retry::lookup(gated.view(), &key(1)).unwrap().unwrap();
    let bytes = coord_storage::codecs::encode_retry(&record).unwrap();
    assert_eq!(
        coord_storage::codecs::decode_retry(&bytes).unwrap(),
        record,
        "exact replay of the record"
    );
    assert_eq!(coord_storage::codecs::retry_key(&key(1)).len(), 40);
}

#[test]
fn crash_between_materialization_and_notification_never_duplicates() {
    let request = put(b"k", &[7; 400]);
    // Baseline op counts with the session activated.
    let (backend, shared) = FaultBackend::new(Vec::new(), FaultPlan::default());
    let mut d = Domain::new(RedbEngine::create_on_backend(backend, 4 << 20).unwrap());
    d.activate_session(8);
    let setup = shared.ops();
    assert_eq!(d.submit(1, &request).0, Admission::New);
    let total = shared.ops() - setup;
    drop(d);
    for k in 1..=total {
        for tail in [Tail::None, Tail::All, Tail::Seeded(k)] {
            let (backend, shared) = FaultBackend::new(Vec::new(), FaultPlan::default());
            let mut d = Domain::new(RedbEngine::create_on_backend(backend, 4 << 20).unwrap());
            d.activate_session(8);
            shared.set_plan(FaultPlan {
                crash_after: Some(setup + k),
                tail,
                ..FaultPlan::default()
            });
            // The submission may or may not have been acknowledged; either
            // way the client never learned the outcome.
            let b = binding(1, &request);
            let gated = d.worker.reader().snapshot().unwrap();
            let view = build_read_view(
                &gated,
                NS,
                PrincipalId([0xaa; 16]),
                &request,
                ViewBudget::default(),
            )
            .unwrap();
            let planned = plan(&request, &view, &PlanLimits::default()).unwrap();
            drop(gated);
            support::stage_bound(&mut d.worker, Some(&b), &request);
            let _ = apply_plan(&mut d.worker, d.alloc.allocate(), NS, &planned, Some(&b));
            assert!(shared.is_frozen());
            let image = shared.crash_image(tail);
            drop(d);
            // Next boot: the retry presents the same identity.
            let (backend, _) = FaultBackend::new(image, FaultPlan::default());
            let mut d = Domain::new(RedbEngine::from_backend(backend, 4 << 20).unwrap());
            let before = d.kv_revision();
            let (admission, response) = d.submit(1, &request);
            match admission {
                Admission::New => {
                    assert_eq!(
                        before, 0,
                        "k={k} tail={tail:?}: admitted as new although the mutation had been applied"
                    );
                    assert!(response.is_some());
                    assert_eq!(d.kv_revision(), 1);
                }
                Admission::Retry(record) => {
                    assert_eq!(
                        before, 1,
                        "k={k} tail={tail:?}: retained result without the mutation"
                    );
                    assert_eq!(record.revision, Some(KvRevision::new(1).unwrap()));
                    assert_eq!(d.kv_revision(), 1, "no duplicate execution");
                }
                other => panic!("k={k} tail={tail:?}: {other:?}"),
            }
            // In every branch exactly one execution exists.
            let gated = d.worker.reader().snapshot().unwrap();
            let v = gated
                .view()
                .get(
                    Collection::KvCurrentV1.id(),
                    &coord_storage::codecs::current_key(&NS, b"k"),
                )
                .unwrap()
                .unwrap();
            let entry = coord_storage::codecs::decode_current(&v).unwrap();
            assert_eq!(entry.version, 1, "k={k} tail={tail:?}: executed twice");
            let Outcome::Put { prev } = postcard::from_bytes::<coord_state::Response>(
                &retry::lookup(gated.view(), &key(1))
                    .unwrap()
                    .unwrap()
                    .response,
            )
            .unwrap()
            .outcome
            else {
                panic!()
            };
            assert!(prev.is_none());
        }
    }
}

#[test]
fn admission_rows_change_only_in_execution_order() {
    use coord_storage::SubmitError;
    let mut d = Domain::new(ModelEngine::new());
    let update =
        coord_storage::policy::bootstrap_session(&SESSION, PrincipalId([0xaa; 16]), 4, true)
            .unwrap();
    assert_eq!(
        d.worker.submit(PersistBatch {
            barrier: d.alloc.allocate(),
            base: None,
            updates: update,
        }),
        Err(SubmitError::AdmissionRowsRequireOrdering)
    );
    assert_eq!(d.worker.queued(), 0);
}

#[test]
fn admission_is_revalidated_atomically_with_the_application_batch() {
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(8);
    let request = put(b"k", b"v");
    let b = binding(1, &request);
    // Admit and plan from one snapshot.
    let gated = d.worker.reader().snapshot().unwrap();
    assert_eq!(
        retry::admit(gated.view(), &b, |_| Ok(true)).unwrap(),
        Admission::New
    );
    let view = build_read_view(
        &gated,
        NS,
        PrincipalId([0xaa; 16]),
        &request,
        ViewBudget::default(),
    )
    .unwrap();
    let planned = plan(&request, &view, &PlanLimits::default()).unwrap();
    drop(gated);
    // A session retirement is ordered in between.
    let update =
        coord_storage::policy::bootstrap_session(&SESSION, PrincipalId([0xaa; 16]), 8, false)
            .unwrap();
    d.admin(update);
    // The bound command's batch carries the base its admission was checked
    // at, so it is rejected instead of executing under a retired session.
    support::stage_bound(&mut d.worker, Some(&b), &request);
    let outcome = apply_plan(&mut d.worker, d.alloc.allocate(), NS, &planned, Some(&b)).unwrap();
    assert_eq!(outcome, ApplyOutcome::Replan);
    assert_eq!(d.kv_revision(), 0);
    assert_eq!(d.submit(1, &request).0, Admission::SessionRetired);
}

#[test]
fn a_stale_retirement_never_lowers_the_floor() {
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(8);
    for seq in 1..=6u64 {
        assert_eq!(d.submit(seq, &put(b"k", &[seq as u8])).0, Admission::New);
    }
    // Two acknowledgements computed from the same snapshot.
    let gated = d.worker.reader().snapshot().unwrap();
    let base = d.worker.application_base();
    let through_2 = retry::retire_updates(
        gated.view(),
        &SESSION,
        &CLIENT,
        RequestSequence::new(2).unwrap(),
    )
    .unwrap();
    let through_5 = retry::retire_updates(
        gated.view(),
        &SESSION,
        &CLIENT,
        RequestSequence::new(5).unwrap(),
    )
    .unwrap();
    drop(gated);
    // The later one is applied first.
    d.worker
        .submit(PersistBatch {
            barrier: d.alloc.allocate(),
            base: Some(base),
            updates: through_5,
        })
        .unwrap();
    assert_eq!(d.worker.flush().unwrap().committed, 1);
    // The stale one is based at the old frontier: rejected, floor stays 5.
    d.worker
        .submit(PersistBatch {
            barrier: d.alloc.allocate(),
            base: Some(base),
            updates: through_2,
        })
        .unwrap();
    let o = d.worker.flush().unwrap();
    assert_eq!(o.committed, 0);
    assert_eq!(o.rejected, 1);
    let gated = d.worker.reader().snapshot().unwrap();
    assert_eq!(
        retry::floor(gated.view(), &SESSION, &CLIENT, 8)
            .unwrap()
            .floor,
        RequestSequence::new(5).unwrap()
    );
    // Sequences 3..=5 stay retired: never admitted as new work again.
    drop(gated);
    assert_eq!(
        d.submit(4, &put(b"k", b"again")).0,
        Admission::TooOld {
            floor: RequestSequence::new(5).unwrap()
        }
    );
}

#[test]
fn acknowledgements_beyond_the_active_window_are_rejected() {
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(4);
    let gated = d.worker.reader().snapshot().unwrap();
    // Floor 0, width 4: through 5 names a sequence that was never admitted.
    let err = retry::retire_updates(
        gated.view(),
        &SESSION,
        &CLIENT,
        RequestSequence::new(5).unwrap(),
    )
    .unwrap_err();
    assert_eq!(err.class, coord_store_api::engine::ErrorClass::Unsupported);
    // Exactly the window edge is fine.
    assert!(
        retry::retire_updates(
            gated.view(),
            &SESSION,
            &CLIENT,
            RequestSequence::new(4).unwrap()
        )
        .is_ok()
    );
}

/// A client that says what it has received keeps serving past its
/// window; one that says nothing is refused at the window and stays
/// refused.
///
/// The floor is the only thing that moves the outstanding window, and
/// nothing but a client's own acknowledgement moves the floor. Before
/// the acknowledgement rode on the request, nothing in the serving path
/// called `retire_updates` at all, so every client instance was refused
/// for ever after exactly `window` invocations -- a Kubernetes API
/// server's storage edge, which funnels every operation through one
/// instance, died in under a minute.
#[test]
fn a_client_that_acknowledges_keeps_its_window_and_one_that_does_not_loses_it() {
    const WINDOW: u32 = 4;
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(WINDOW);
    // Four times the window, acknowledging the previous sequence each
    // time, which is what a client with one request in flight sends.
    for seq in 1..=u64::from(WINDOW) * 4 {
        let request = put(format!("k{seq}").as_bytes(), b"v");
        let (admission, response) = d.submit_acking(seq, &request, seq - 1);
        assert_eq!(admission, Admission::New, "sequence {seq}");
        assert!(response.is_some(), "sequence {seq}");
        // The floor tracks the acknowledgement exactly: a command
        // retires the prefix its frame named and nothing beyond it.
        assert_eq!(d.floor(), seq - 1, "floor after {seq}");
        // And what it retired is gone, so retention stays bounded.
        if seq > 1 {
            assert!(!d.retained(seq - 1), "result of {} kept", seq - 1);
        }
        assert!(d.retained(seq), "result of {seq} not kept");
    }

    // The negative control, on a second instance of the same session
    // that acknowledges nothing.
    let mut quiet = Domain::new(ModelEngine::new());
    quiet.activate_session(WINDOW);
    for seq in 1..=u64::from(WINDOW) {
        let request = put(format!("q{seq}").as_bytes(), b"v");
        let (admission, _) = quiet.submit_acking(seq, &request, 0);
        assert_eq!(admission, Admission::New, "sequence {seq}");
    }
    assert_eq!(quiet.floor(), 0);
    let beyond = u64::from(WINDOW) + 1;
    let request = put(b"qx", b"v");
    let (admission, _) = quiet.submit_acking(beyond, &request, 0);
    assert_eq!(
        admission,
        Admission::OutOfWindow {
            floor: RequestSequence::ZERO,
            width: WINDOW,
        }
    );
}

/// An acknowledgement is bounded by what a client can possibly have
/// received, whatever it claims.
#[test]
fn an_acknowledgement_never_retires_more_than_the_client_can_have_received() {
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(1024);
    let request = put(b"k", b"v");
    d.submit_acking(1, &request, 0);
    // A command cannot acknowledge itself: it has no result yet.
    let gated = d.worker.reader().snapshot().unwrap();
    assert_eq!(
        retry::retirement(gated.view(), &key(2), 2).unwrap(),
        retry::retirement(gated.view(), &key(2), 1).unwrap(),
        "acknowledging its own sequence is capped at the one below"
    );
    // Nor anything after itself.
    assert_eq!(
        retry::retirement(gated.view(), &key(2), u64::MAX)
            .unwrap()
            .map(|r| r.through.get()),
        Some(1)
    );
    // And one command retires a bounded prefix however far the client
    // has run ahead, so a batch stays a batch.
    assert_eq!(
        retry::retirement(gated.view(), &key(10_000), u64::MAX)
            .unwrap()
            .map(|r| r.through.get()),
        Some(retry::MAX_RETIRE_PER_COMMAND)
    );
    // Acknowledging nothing, or what is already retired, retires
    // nothing rather than rewriting the row.
    assert_eq!(retry::retirement(gated.view(), &key(5), 0).unwrap(), None);
}

/// A client that fills its whole window before any result comes back
/// acknowledges nothing on those frames, because it has received
/// nothing; the first frame past the window is the one that acknowledges
/// them all. That frame is admitted, since the floor it establishes is
/// the one its window is measured from. Measured from the floor it
/// found instead, it would be refused as out of window, and so would
/// every frame after it: the window can only be reopened by an admitted
/// request, so a client with a window's worth of concurrency would be
/// shut out for the life of its instance the first time it used it.
#[test]
fn a_filled_window_is_reopened_by_the_frame_that_first_crosses_it() {
    const WINDOW: u32 = 4;
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(WINDOW);
    // A window's worth in flight at once, none of them able to
    // acknowledge anything yet.
    for seq in 1..=u64::from(WINDOW) {
        let request = put(format!("k{seq}").as_bytes(), b"v");
        let (admission, _) = d.submit_acking(seq, &request, 0);
        assert_eq!(admission, Admission::New, "sequence {seq}");
    }
    assert_eq!(d.floor(), 0);

    // Every result is back; the next frame says so.
    let beyond = u64::from(WINDOW) + 1;
    let request = put(b"kx", b"v");
    let (admission, response) = d.submit_acking(beyond, &request, u64::from(WINDOW));
    assert_eq!(admission, Admission::New, "the acknowledging frame");
    assert!(response.is_some());
    assert_eq!(d.floor(), u64::from(WINDOW));
    for seq in 1..=u64::from(WINDOW) {
        assert!(!d.retained(seq), "result of {seq} kept");
    }
    assert!(d.retained(beyond));

    // And the window is a window still: a frame that acknowledges the
    // same floor but stands more than a window past it is refused.
    let too_far = u64::from(WINDOW) * 2 + 2;
    let request = put(b"ky", b"v");
    let (admission, _) = d.submit_acking(too_far, &request, u64::from(WINDOW));
    assert_eq!(
        admission,
        Admission::OutOfWindow {
            floor: RequestSequence::new(u64::from(WINDOW)).unwrap(),
            width: WINDOW,
        }
    );
    assert_eq!(d.floor(), u64::from(WINDOW), "a refusal moves nothing");
}

/// What a command's authorization context answers for its admission
/// ([`retry::retire_and_admit`], as `Applier::apply_bound` takes it) and
/// what its rows answer read one by one ([`retry::retirement`], then
/// [`retry::admit`] with that retirement), which must be the same.
fn admitted<E: LocalEngine>(
    d: &Domain<E>,
    seq: u64,
    request: &LogicalRequest,
    ack_through: u64,
    authorized: bool,
) -> (Option<retry::Retirement>, Admission) {
    let b = binding(seq, request);
    let gated = d.worker.reader().snapshot().unwrap();
    let context =
        coord_storage::load_authorization(gated.view(), NS, &SESSION, ViewBudget::SCHEMA).unwrap();
    let standing = context
        .session
        .as_ref()
        .map(|record| (record, context.valid_session().is_some()));
    let from_context =
        retry::retire_and_admit(gated.view(), &b, ack_through, standing, |_| Ok(authorized))
            .unwrap();
    let retires = retry::retirement(gated.view(), &b.retry_key, ack_through).unwrap();
    let read = retry::admit(gated.view(), &RetryBinding { retires, ..b }, |_| {
        Ok(authorized)
    })
    .unwrap();
    assert_eq!(
        from_context,
        (retires, read),
        "sequence {seq}, acknowledging {ack_through}"
    );
    from_context
}

#[test]
fn admission_from_the_sessions_context_answers_as_its_rows_do() {
    let trust_rule = |enabled: bool, generation: u64| {
        let rule = TrustRuleId(*SESSION.as_bytes());
        vec![coord_core::effect::StoreUpdate {
            collection: Collection::PolicyV1.id(),
            key: coord_storage::codecs::trust_rule_key(&rule),
            value: Some(
                coord_storage::codecs::encode_trust_rule(&coord_state::policy::TrustRule {
                    enabled,
                    generation,
                })
                .unwrap(),
            ),
        }]
    };
    let mut d = Domain::new(ModelEngine::new());
    let mut kinds = Vec::new();
    let mut note = |admission: &Admission| {
        let kind = std::mem::discriminant(admission);
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    };
    let request = put(b"k", b"v");

    // No session: nothing retired, whatever the frame acknowledges.
    for ack in [0, 3] {
        let (retires, admission) = admitted(&d, 1, &request, ack, true);
        assert_eq!((retires, &admission), (None, &Admission::UnknownSession));
        note(&admission);
    }
    d.activate_session(4);
    let (_, admission) = admitted(&d, 1, &request, 0, true);
    assert_eq!(admission, Admission::New);
    note(&admission);
    assert_eq!(d.submit_acking(1, &request, 0).0, Admission::New);

    // Executed: its record answers a retry, or refuses it.
    for (authorized, expected) in [(true, "Retry"), (false, "Unauthorized")] {
        let (_, admission) = admitted(&d, 1, &request, 0, authorized);
        assert!(
            format!("{admission:?}").starts_with(expected),
            "{admission:?}"
        );
        note(&admission);
    }
    let (_, admission) = admitted(&d, 1, &put(b"k", b"other"), 0, true);
    assert!(matches!(admission, Admission::Conflict { .. }));
    note(&admission);

    // The window, measured from the floor this frame's acknowledgement
    // establishes.
    let (retires, admission) = admitted(&d, 5, &request, 0, true);
    assert_eq!(retires, None);
    assert!(matches!(admission, Admission::OutOfWindow { .. }));
    note(&admission);
    let (retires, admission) = admitted(&d, 5, &request, 1, true);
    assert_eq!(retires.map(|r| r.through.get()), Some(1));
    assert_eq!(admission, Admission::New);

    // Below the floor; and an acknowledgement at it, or past this frame.
    d.retire_through(2);
    for seq in [1, 2] {
        let (_, admission) = admitted(&d, seq, &request, 0, true);
        assert!(matches!(admission, Admission::TooOld { .. }));
        note(&admission);
    }
    assert_eq!(admitted(&d, 3, &request, 2, true), (None, Admission::New));
    let (retires, admission) = admitted(&d, 6, &request, 100, true);
    assert_eq!(
        retires.map(|r| (r.from.get(), r.through.get())),
        Some((2, 5))
    );
    assert_eq!(admission, Admission::New);

    // A session that may not execute: its trust rule disabled, regenerated
    // or gone, or the session itself retired. Its acknowledgement still
    // resolves, as the rows resolve it.
    let missing_rule = vec![coord_core::effect::StoreUpdate {
        collection: Collection::PolicyV1.id(),
        key: coord_storage::codecs::trust_rule_key(&TrustRuleId(*SESSION.as_bytes())),
        value: None,
    }];
    let retired =
        coord_storage::policy::bootstrap_session(&SESSION, PrincipalId([0xaa; 16]), 4, false)
            .unwrap();
    for updates in [
        trust_rule(false, 1),
        trust_rule(true, 2),
        missing_rule,
        trust_rule(true, 1).into_iter().chain(retired).collect(),
    ] {
        d.admin(updates);
        for ack in [0, 3] {
            let (retires, admission) = admitted(&d, 4, &request, ack, true);
            assert_eq!(admission, Admission::SessionRetired);
            assert_eq!(retires.is_some(), ack == 3);
            note(&admission);
        }
    }
    assert_eq!(kinds.len(), 8, "every kind of admission is compared");
}

/// A contended transaction touches its key three times: the compare, the
/// success put and the failure branch. The key is read once, with a point
/// read, but each touch is charged as the one-row scan it replaces was
/// charged, since the budget's refusal is a replicated outcome. The
/// failure branch then touches a key that isn't there.
#[test]
fn an_exact_key_is_read_once_and_charged_on_every_touch_as_its_scans_were() {
    use coord_storage::ViewBuildError;
    let mut d = Domain::new(ModelEngine::new());
    d.activate_session(8);
    assert_eq!(d.submit(1, &put(b"k", &[7; 100])).0, Admission::New);
    let gated = d.worker.reader().snapshot().unwrap();
    let row_key = coord_storage::codecs::current_key(&NS, b"k");
    let row = gated
        .view()
        .get(Collection::KvCurrentV1.id(), &row_key)
        .unwrap()
        .unwrap();
    let cost = u32::try_from(row_key.len() + row.len()).unwrap();
    let txn = {
        let mut r = LogicalRequest::new(
            NS,
            CanonicalOperation::Txn(TxnOp {
                compares: vec![Compare {
                    key: b"k".to_vec(),
                    target: CompareTarget::Version,
                    result: CompareResult::Equal,
                    operand: CompareOperand::Counter(1),
                }],
                success: vec![BranchOp::Put(PutOp {
                    key: b"k".to_vec(),
                    value: b"next".to_vec(),
                    lease: None,
                    prev_kv: false,
                })],
                failure: vec![
                    BranchOp::Range(RangeOp {
                        range: KeyRange::exact(b"k".to_vec()),
                        revision: None,
                        limit: 0,
                        keys_only: false,
                        count_only: false,
                    }),
                    BranchOp::Range(RangeOp {
                        range: KeyRange::exact(b"absent".to_vec()),
                        revision: None,
                        limit: 0,
                        keys_only: false,
                        count_only: false,
                    }),
                ],
            }),
        );
        r.canonicalize();
        r
    };
    let build = |max_rows, max_bytes| {
        build_read_view(
            &gated,
            NS,
            PrincipalId([0xaa; 16]),
            &txn,
            ViewBudget {
                max_rows,
                max_bytes,
            },
        )
    };
    let view = build(3, 3 * cost + 1).unwrap();
    assert_eq!(
        view.current.keys().cloned().collect::<Vec<_>>(),
        vec![b"k".to_vec()]
    );
    assert_eq!(view.current[&b"k".to_vec()].value, vec![7; 100]);
    // A row a touch: three, not one.
    assert!(matches!(
        build(2, 3 * cost + 1),
        Err(ViewBuildError::BudgetExceeded)
    ));
    // No bytes left for the absent key's touch: refused before it reads.
    assert!(matches!(
        build(3, 3 * cost),
        Err(ViewBuildError::BudgetExceeded)
    ));
    // Bytes for two touches: the third's row is past the bytes left, and
    // the budget refuses it, as `scan_all`'s page (at least its floor)
    // returns the row for the budget to refuse.
    assert!(matches!(
        build(3, 3 * cost - 1),
        Err(ViewBuildError::BudgetExceeded)
    ));
}

/// A decided nothing's response is one constant (task-d121): revision zero
/// and the reason no planner produces. Its digest differs from every other
/// refusal's at the same revision, so an executed row with it can be read
/// as the nothing's execution and as nothing else.
#[test]
fn a_decided_nothings_result_digest_is_one_constant() {
    use coord_state::{RejectionReason, Response};
    let bytes = retry::decided_nothing_response();
    // Revision 0, outcome `ErrRejected` (35), reason `DecidedNothing` (14).
    assert_eq!(bytes, [0x00, 0x23, 0x0e]);
    assert_eq!(
        retry::decided_nothing_digest(),
        retry::result_digest(&bytes)
    );
    let others = [
        RejectionReason::Invalid,
        RejectionReason::NamespaceMismatch,
        RejectionReason::ResponseTooLarge,
        RejectionReason::TooManyEvents,
        RejectionReason::TooManyDeletes,
        RejectionReason::CounterOverflow,
        RejectionReason::Unsupported,
        RejectionReason::ViewTooLarge,
        RejectionReason::RetryConflict,
        RejectionReason::RetryTooOld,
        RejectionReason::RetryOutOfWindow,
        RejectionReason::SessionInvalid,
        RejectionReason::RetryUnauthorized,
        RejectionReason::AdmissionMismatch,
    ];
    for reason in others {
        let other = postcard::to_allocvec(&Response {
            revision: KvRevision::ZERO,
            outcome: Outcome::ErrRejected { reason },
        })
        .unwrap();
        assert_ne!(
            retry::result_digest(&other),
            retry::decided_nothing_digest()
        );
    }
}

/// What the Kine edge does about a client that is refused for good, against
/// the code's own window (spec/tla's ClientWindow finds the history).
///
/// No outage is needed. One slow request holds the acknowledged prefix while
/// the client's others go on. Once it has sent more of them than a window
/// and one retirement, it is refused whatever it acknowledges, since a
/// refusal moves nothing. Another instance of the session has a floor of its
/// own, so it is admitted.
#[test]
fn a_client_refused_for_good_goes_on_as_another_instance() {
    for (others, locked) in [(1086u64, false), (1087, true)] {
        let mut d = Domain::new(ModelEngine::new());
        d.activate_session(retry::DEFAULT_WINDOW);
        let request = put(b"k", b"v");
        // Sequence 1 is slow. The others have nothing to acknowledge.
        for seq in 2..=1 + others {
            d.submit_acking(seq, &request, 0);
        }
        assert_eq!(d.submit_acking(1, &request, 0).0, Admission::New);
        // The client has an answer to everything it sent, and says so.
        let mut next = 2 + others;
        let mut refused = 0;
        while refused < 200 && d.submit_acking(next, &request, next - 1).0 != Admission::New {
            next += 1;
            refused += 1;
        }
        assert_eq!(refused, if locked { 200 } else { 0 }, "{others} others");
        if !locked {
            continue;
        }

        let renewed = RetryKey {
            client_instance_id: ClientInstanceId([0xc2; 16]),
            ..key(1)
        };
        let first = RetryBinding {
            retires: None,
            retry_key: renewed,
            command_id: CommandId::derive(&renewed, &request).unwrap(),
        };
        let gated = d.worker.reader().snapshot().unwrap();
        assert_eq!(
            retry::admit(gated.view(), &first, |_| Ok(true)).unwrap(),
            Admission::New
        );
    }
}
