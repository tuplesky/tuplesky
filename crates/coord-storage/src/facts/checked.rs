//! In debug builds, each command that executes is worked out again from its
//! facts, as a start would do it, and compared.
use coord_state::{ApplyPlan, Response};
use coord_store_api::engine::OrderedRead;
use coord_types::ids::NamespaceId;
use coord_types::logical_v1::CanonicalOperation;

use super::record::written_at;
use super::{Facts, facts_of, plan_of, puts_of};

/// Panics if the facts of `plan`, which is `operation`'s against `view`,
/// don't give it back.
pub(crate) fn command<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    operation: &CanonicalOperation,
    plan: &ApplyPlan,
) {
    let puts = puts_of(operation);
    let Some(facts) = facts_of(plan, &puts) else {
        return;
    };
    // As a journal would hold them.
    let row = postcard::to_allocvec(&facts).expect("facts are encoded");
    let facts: Facts<Response> = postcard::from_bytes(&row).expect("facts are decoded");
    let back = plan_of(
        facts,
        plan.base,
        plan.position,
        plan.revision,
        &puts,
        |key, revision| written_at(view, namespace, key, revision),
    );
    // If the store fails here, it fails the next step too, which handles it.
    if let Ok(back) = back {
        assert_eq!(back.as_ref(), Some(plan), "the facts of {operation:?}");
    }
}
