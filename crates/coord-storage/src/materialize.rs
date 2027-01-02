//! Lowering an `ApplyPlan` into one atomic batch and applying it through
//! the worker (design Section 17.4).

use coord_core::effect::{BarrierId, PersistBatch, StoreUpdate};
use coord_core::event::{StorageError, StorageEvent};
use coord_state::{ApplyPlan, Mutation};
use coord_store_api::engine::EngineError;
use coord_store_api::registry::{Collection, meta_fields};
use coord_types::identity::Digest32;
use coord_types::ids::{ExecutionPosition, KvRevision, NamespaceId};

use crate::retry::RetryBinding;

use crate::codecs;
use crate::facts::record::JournalFacts;
use crate::journaled::TransitionKind;
use crate::persistence::{Persistence, Refused};

/// Lower a plan into the immutable batch materialization will apply:
/// current rows, complete events (each mutated key's version, task-d105) of the revision, lease
/// records and reverse-index rows, the KV revision frontier, the retention floor and, when the
/// command has a stable invocation identity, its retry record and executed
/// identity. The batch carries the plan's base so the worker rechecks it in
/// the transaction.
pub fn plan_to_batch(
    barrier: BarrierId,
    namespace: NamespaceId,
    plan: &ApplyPlan,
    binding: Option<&RetryBinding>,
) -> Result<PersistBatch, EngineError> {
    Ok(PersistBatch {
        barrier,
        base: Some(plan.base),
        updates: rows_of(namespace, plan, binding)?,
    })
}

/// The rows of [`plan_to_batch`], in order.
///
/// A start makes them again from a record of facts (TIP-0003, phase F7),
/// which an older release may have written. So the same plan has to give the
/// same rows in every release. The record's checksum holds it to that.
pub(crate) fn rows_of(
    namespace: NamespaceId,
    plan: &ApplyPlan,
    binding: Option<&RetryBinding>,
) -> Result<Vec<StoreUpdate>, EngineError> {
    let mut updates = Vec::new();
    if let Some(binding) = binding {
        let response = postcard::to_allocvec(&plan.response).map_err(|_| {
            EngineError::new(
                coord_store_api::engine::ErrorClass::Limit,
                "response encode",
            )
        })?;
        updates.extend(crate::retry::binding_updates(
            binding,
            plan.position,
            plan.revision,
            response,
        )?);
    }
    let revision = plan.revision;
    for m in &plan.mutations {
        match m {
            // A write's or a delete's version is its revision's event row
            // (task-d105): no history row is written.
            Mutation::Write { key, entry } => {
                debug_assert!(revision.is_some(), "a write implies a revision");
                updates.push(StoreUpdate {
                    collection: Collection::KvCurrentV1.id(),
                    key: codecs::current_key(&namespace, key),
                    value: Some(codecs::encode_current(entry)?),
                });
            }
            Mutation::Delete { key, .. } => {
                debug_assert!(revision.is_some(), "a delete implies a revision");
                updates.push(StoreUpdate {
                    collection: Collection::KvCurrentV1.id(),
                    key: codecs::current_key(&namespace, key),
                    value: None,
                });
            }
            Mutation::LeaseAttach {
                lease,
                key,
                generation,
                mod_revision,
            } => {
                updates.push(StoreUpdate {
                    collection: Collection::LeaseKeysV1.id(),
                    key: codecs::lease_key(lease, &namespace, key),
                    value: Some(codecs::encode_lease_key(&codecs::LeaseKeyRecordV1 {
                        generation: *generation,
                        mod_revision: *mod_revision,
                    })?),
                });
            }
            Mutation::LeaseWrite { lease, record } => {
                updates.push(StoreUpdate {
                    collection: Collection::LeaseV1.id(),
                    key: codecs::lease_row_key(lease),
                    value: Some(codecs::encode_lease(record)?),
                });
            }
            Mutation::LeaseDetach { lease, key } => {
                updates.push(StoreUpdate {
                    collection: Collection::LeaseKeysV1.id(),
                    key: codecs::lease_key(lease, &namespace, key),
                    value: None,
                });
            }
            Mutation::SessionWrite { session, record } => {
                updates.push(StoreUpdate {
                    collection: Collection::SessionV1.id(),
                    key: codecs::session_key(session),
                    value: record.as_ref().map(codecs::encode_session).transpose()?,
                });
            }
            Mutation::GrantWrite { commitment, record } => {
                updates.push(StoreUpdate {
                    collection: Collection::AuthGrantV1.id(),
                    key: codecs::grant_key(commitment),
                    value: Some(codecs::encode_grant(record)?),
                });
            }
            Mutation::PolicyRuleWrite {
                principal,
                rule,
                record,
            } => {
                updates.push(StoreUpdate {
                    collection: Collection::PolicyV1.id(),
                    key: codecs::policy_rule_key(principal, rule),
                    value: record
                        .as_ref()
                        .map(codecs::encode_policy_rule)
                        .transpose()?,
                });
            }
            Mutation::TrustRuleWrite { rule, record } => {
                updates.push(StoreUpdate {
                    collection: Collection::PolicyV1.id(),
                    key: codecs::trust_rule_key(rule),
                    value: Some(codecs::encode_trust_rule(record)?),
                });
            }
            Mutation::LeaseAuthority { epoch } => {
                updates.push(StoreUpdate {
                    collection: Collection::MetaV1.id(),
                    key: meta_fields::LEASE_AUTHORITY.to_vec(),
                    value: Some(codecs::encode_counter(epoch.get())?),
                });
            }
            Mutation::CompactTo { revision } => {
                updates.push(StoreUpdate {
                    collection: Collection::MetaV1.id(),
                    key: meta_fields::RETENTION_FLOOR.to_vec(),
                    value: Some(codecs::encode_counter(revision.get())?),
                });
            }
        }
    }
    if let Some(rev) = revision {
        for (ordinal, event) in plan.events.iter().enumerate() {
            let ordinal = u32::try_from(ordinal).map_err(|_| {
                EngineError::new(
                    coord_store_api::engine::ErrorClass::Limit,
                    "too many events",
                )
            })?;
            updates.push(StoreUpdate {
                collection: Collection::EventsV1.id(),
                key: codecs::event_key(rev, ordinal),
                value: Some(codecs::encode_event(&codecs::event_record(
                    namespace, event,
                ))?),
            });
        }
        updates.push(codecs::kv_revision_update(rev)?);
    }
    Ok(updates)
}

/// Outcome of applying one plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// Durably applied; the storage facts to feed the machine.
    Applied(Vec<StorageEvent>),
    /// The plan's base no longer matches the durable frontier: rebuild the
    /// view and plan again.
    Replan,
    /// The commit outcome is unknown; reconcile before anything else.
    Indeterminate,
}

/// An application that has been planned and submitted, and is waiting
/// for its own record to be materialized.
///
/// It exists because submitting is not applying. On the journal-first
/// path the record reaches the journal first and the projection
/// afterwards, so between those two moments the command is decided and
/// durable but has not happened to the state anyone can read. What the
/// caller is owed -- the outcome, and the events to publish -- is held
/// here until it has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pending {
    /// The barrier whose materialization completes this application, and
    /// the only one that does.
    pub barrier: BarrierId,
    /// Execution position the command took.
    pub position: ExecutionPosition,
    /// KV revision it produced, if it mutated KV.
    pub revision: Option<KvRevision>,
    /// Digest of the exact result bytes it returned.
    pub result_digest: Digest32,
}

impl Pending {
    /// The outcome this application reports once it has materialized.
    pub const fn outcome(&self) -> crate::apply::AppliedOutcomeParts {
        crate::apply::AppliedOutcomeParts {
            position: self.position,
            revision: self.revision,
            result_digest: self.result_digest,
        }
    }
}

/// The transition a plan records.
///
/// It is derived from the plan and not from the batch: the journal's
/// record of *what happened* is the execution's own account of itself --
/// the position it took, the revision it produced and the digest of the
/// exact result it returned -- and reading that back out of the rows the
/// batch happens to contain would make the journal's meaning depend on
/// the shape of a row.
fn transition_of(plan: &ApplyPlan) -> Result<(TransitionKind, Digest32), EngineError> {
    let response = postcard::to_allocvec(&plan.response).map_err(|e| {
        EngineError::new(
            coord_store_api::engine::ErrorClass::Limit,
            format!("response not encodable: {e:?}"),
        )
    })?;
    let result_digest = crate::retry::result_digest(&response);
    Ok((
        TransitionKind::Application {
            position: plan.position,
            revision: plan.revision,
            result_digest,
        },
        result_digest,
    ))
}

/// Turn `plan` into the exact immutable batch that will be recorded, and
/// the transition it is recorded as.
///
/// This is the boundary both drivers share. Planning, admission and
/// lowering happen once, here; what differs between the reference and
/// journal-first paths is only where the batch then goes, which is why
/// neither of them re-plans.
pub fn prepare(
    barrier: BarrierId,
    namespace: NamespaceId,
    plan: &ApplyPlan,
    binding: Option<&RetryBinding>,
) -> Result<(PersistBatch, TransitionKind, Pending), EngineError> {
    let batch = plan_to_batch(barrier, namespace, plan, binding)?;
    let (kind, result_digest) = transition_of(plan)?;
    Ok((
        batch,
        kind,
        Pending {
            barrier,
            position: plan.position,
            revision: plan.revision,
            result_digest,
        },
    ))
}

/// The diagnostic of an apply the store refused because it is fenced at
/// a newer promise than the ballot the batch is stamped with.
pub const FENCED_APPLY: &str =
    "an apply was refused: this voter's ballot is below its store's fence";

/// Whether `error` is an apply the store refused as fenced (see
/// [`submit`]). The fence is held in memory only, so a restart resumes at
/// the promised ballot and heals it.
pub fn is_fenced(error: &EngineError) -> bool {
    error.diagnostic == FENCED_APPLY
}

/// Offer a prepared batch for durability.
pub fn submit<P: Persistence>(
    store: &mut P,
    batch: PersistBatch,
    kind: TransitionKind,
) -> Result<Submitted, EngineError> {
    submit_with_facts(store, batch, kind, None)
}

/// [`submit`], to be journaled by `facts`, if there are any, in place of the
/// batch's rows ([`Persistence::submit_with_facts`]).
pub(crate) fn submit_with_facts<P: Persistence>(
    store: &mut P,
    batch: PersistBatch,
    kind: TransitionKind,
    facts: Option<JournalFacts>,
) -> Result<Submitted, EngineError> {
    match store.submit_with_facts(batch, kind, facts) {
        Ok(()) => Ok(Submitted::Accepted),
        Err(Refused::NotReady(_)) => Ok(Submitted::Indeterminate),
        // The frontier moved between planning and submitting. The
        // command would take a position that is no longer its own, so
        // the plan is rebuilt rather than the batch retried.
        Err(Refused::StaleBase) => Ok(Submitted::Replan),
        // Refused by the store's own fence: the voter's ballot fell back
        // below a promise that did not become durable, and the fence did
        // not. Not an engine fault, and said as what it is (`is_fenced`).
        Err(Refused::Fenced) => Err(EngineError::new(
            coord_store_api::engine::ErrorClass::Limit,
            FENCED_APPLY.to_owned(),
        )),
        Err(e) => Err(EngineError::new(
            coord_store_api::engine::ErrorClass::Limit,
            format!("submit refused: {e}"),
        )),
    }
}

/// What offering a batch produced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Submitted {
    /// Taken; it now awaits its own materialization.
    Accepted,
    /// The base has moved: plan again.
    Replan,
    /// The outcome of earlier work is unknown; reconcile first.
    Indeterminate,
}

/// How many lowerings one application may wait through.
///
/// A projection that keeps refusing is a real condition, not a bug to
/// spin on: the record is durable either way, so the caller is told to
/// reconcile rather than held here indefinitely. The bound is generous
/// because a shared pipeline legitimately lowers other groups first.
const LOWERINGS: usize = 64;

/// Lower until `pending` has materialized, or is known not to have.
///
/// The completion rule is the matching barrier's own `Materialized`
/// event and nothing else. Three weaker rules are each wrong here and
/// each look right: a successful submission says only that the batch was
/// taken; a flush that did not fail says only that *something* was
/// lowered; and any event naming the barrier includes `JournalDurable`,
/// which on the journal-first path means the record is safe but the
/// state nobody can read yet. Reporting an outcome on any of those
/// publishes a revision the next reader will not find.
///
/// A group on a pipelined store discloses its results earlier, at the
/// group's `JournalDurable` (task-d63, design Section 4.5), because a
/// result needs only its record; what this waits for is what an outcome
/// reported here publishes as well, its revision to readers and
/// watches.
pub fn complete<P: Persistence>(
    store: &mut P,
    pending: &Pending,
) -> Result<ApplyOutcome, EngineError> {
    complete_sharing(store, pending, None)
}

/// [`complete`], handing every event that is not `pending`'s own to
/// `others` when it is given, whatever the outcome.
///
/// A lowering moves whatever the store had queued, and on a replica that
/// is the protocol's batches as well as this one: a vote, a promise, an
/// adoption. Their `JournalDurable` is what releases the sends waiting on
/// them, and it comes out of this lowering or out of none. Dropped here,
/// the send it gated waited until a new ballot or a restart.
pub(crate) fn complete_sharing<P: Persistence>(
    store: &mut P,
    pending: &Pending,
    mut others: Option<&mut Vec<StorageEvent>>,
) -> Result<ApplyOutcome, EngineError> {
    let mut events = Vec::new();
    for _ in 0..LOWERINGS {
        let lowered = store.lower()?;
        let produced = lowered.events.len();
        let mut materialized = false;
        let mut definitely_not = false;
        let mut uncertain = false;
        for event in &lowered.events {
            if event.barrier() != Some(pending.barrier) {
                continue;
            }
            match event {
                StorageEvent::Materialized { .. } => materialized = true,
                StorageEvent::Failed {
                    error: StorageError::DefinitelyNotCommitted,
                    ..
                } => definitely_not = true,
                // A record that is durable in the journal and whose
                // projection attempt failed has not failed: the
                // materialization is still owed, and reconciliation is
                // what establishes which. Treating it as a failure here
                // would replace a command that already happened.
                StorageEvent::Failed { .. } => uncertain = true,
                _ => {}
            }
        }
        for event in lowered.events {
            match others.as_deref_mut() {
                Some(others) if event.barrier() != Some(pending.barrier) => others.push(event),
                _ => events.push(event),
            }
        }
        if materialized {
            return Ok(ApplyOutcome::Applied(events));
        }
        if definitely_not {
            return Ok(ApplyOutcome::Replan);
        }
        if uncertain || lowered.indeterminate {
            return Ok(ApplyOutcome::Indeterminate);
        }
        // Nothing of ours, and nothing moved. A record the projection
        // still owes will come; one that is owed by nobody will not.
        if produced == 0 && store.queued() == 0 && store.unmaterialized() == 0 {
            return Err(EngineError::new(
                coord_store_api::engine::ErrorClass::Corrupt,
                "the application's barrier was neither materialized nor rejected",
            ));
        }
    }
    // The record is durable and the projection has not taken it within
    // the bound. That is not a failure and not a command to plan again:
    // reconciliation is what settles which, and it settles it in favour
    // of the record that already exists.
    Ok(ApplyOutcome::Indeterminate)
}

/// Apply one plan through `store` as its own bounded group.
///
/// Prepare, submit, complete -- the composed form, for a caller that has
/// nothing else to do while the plan lands.
pub fn apply_plan<P: Persistence>(
    store: &mut P,
    barrier: BarrierId,
    namespace: NamespaceId,
    plan: &ApplyPlan,
    binding: Option<&RetryBinding>,
) -> Result<ApplyOutcome, EngineError> {
    apply_plan_sharing(store, barrier, namespace, plan, binding, None)
}

/// [`apply_plan`], handing the events that are not the plan's own to
/// `others` ([`complete_sharing`]).
pub(crate) fn apply_plan_sharing<P: Persistence>(
    store: &mut P,
    barrier: BarrierId,
    namespace: NamespaceId,
    plan: &ApplyPlan,
    binding: Option<&RetryBinding>,
    others: Option<&mut Vec<StorageEvent>>,
) -> Result<ApplyOutcome, EngineError> {
    let (batch, kind, pending) = prepare(barrier, namespace, plan, binding)?;
    land_prepared_sharing(store, batch, kind, None, &pending, others)
}

/// Submit a batch [`prepare`] made, with the `facts` to journal it by if it has
/// any, and complete it, handing the events that are not its own to `others`
/// ([`complete_sharing`]).
pub(crate) fn land_prepared_sharing<P: Persistence>(
    store: &mut P,
    batch: PersistBatch,
    kind: TransitionKind,
    facts: Option<JournalFacts>,
    pending: &Pending,
    others: Option<&mut Vec<StorageEvent>>,
) -> Result<ApplyOutcome, EngineError> {
    match submit_with_facts(store, batch, kind, facts)? {
        Submitted::Accepted => complete_sharing(store, pending, others),
        Submitted::Replan => Ok(ApplyOutcome::Replan),
        Submitted::Indeterminate => Ok(ApplyOutcome::Indeterminate),
    }
}

/// Apply `plan` as `command`'s refusal: its position and whatever the plan
/// carries, with `command`'s executed identity and nothing under a retry
/// key.
///
/// A refused command executed like any other. Without its executed row a
/// restart would find it unexecuted and execute it again, at a position
/// after everything this voter executed since, which is not where the
/// other voters executed it (task-d12).
pub fn apply_refused_plan<P: Persistence>(
    store: &mut P,
    barrier: BarrierId,
    namespace: NamespaceId,
    plan: &ApplyPlan,
    command: &coord_types::CommandId,
) -> Result<ApplyOutcome, EngineError> {
    apply_refused_plan_sharing(store, barrier, namespace, plan, command, None)
}

/// [`apply_refused_plan`], handing the events that are not the plan's own
/// to `others` ([`complete_sharing`]).
pub(crate) fn apply_refused_plan_sharing<P: Persistence>(
    store: &mut P,
    barrier: BarrierId,
    namespace: NamespaceId,
    plan: &ApplyPlan,
    command: &coord_types::CommandId,
    others: Option<&mut Vec<StorageEvent>>,
) -> Result<ApplyOutcome, EngineError> {
    let (mut batch, kind, pending) = prepare(barrier, namespace, plan, None)?;
    batch.updates.push(crate::retry::executed_update(
        command,
        plan.position,
        plan.revision,
        pending.result_digest,
    )?);
    land_prepared_sharing(store, batch, kind, None, &pending, others)
}
