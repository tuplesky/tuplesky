//! In debug builds, each command that executes is worked out again from its
//! facts, as a start would do it, and compared.
use std::num::NonZeroU32;
use std::ops::Bound;

use coord_state::{ApplyPlan, KvEntry, Response};
use coord_store_api::engine::{Direction, EngineError, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_types::ids::{KvRevision, NamespaceId};
use coord_types::logical_v1::CanonicalOperation;

use super::{Facts, facts_of, plan_of, puts_of};
use crate::codecs;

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

/// The version of `key` written at `revision`, from its event row. A revision
/// is one command's, so it has few. Some may be gone: compaction keeps only
/// each key's newest.
fn written_at<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    key: &[u8],
    revision: KvRevision,
) -> Result<Option<KvEntry>, EngineError> {
    let page = view.scan_page(
        Collection::EventsV1.id(),
        &ScanRequest {
            lower: Bound::Included(codecs::event_key(revision, 0)),
            upper: Bound::Included(codecs::event_key(revision, u32::MAX)),
            direction: Direction::Forward,
            resume_after: None,
            max_rows: NonZeroU32::MAX,
            max_bytes: NonZeroU32::MAX,
        },
    )?;
    for row in &page.rows {
        let event = codecs::decode_event(&row.value)?;
        if event.namespace == namespace && event.key == key {
            return Ok(event.entry);
        }
    }
    Ok(None)
}
