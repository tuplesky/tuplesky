//! Owned read views.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::ApplyBase;
use coord_types::identity::Digest32;
use coord_types::ids::{
    KvRevision, LeaseAuthorityEpoch, LeaseGeneration, LeaseId, NamespaceId, PrincipalId, SessionId,
    TrustRuleId,
};
use coord_types::logical_v1::{BranchOp, CanonicalOperation, KeyRange, RangeOp, limits};

use crate::lease::LeaseRecord;
use crate::policy::{Authorization, GrantRecord, SessionRecord, TrustRule};
use serde::{Deserialize, Serialize};

/// A stored key's entry.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct KvEntry {
    /// Value.
    #[serde(with = "coord_types::byte_string")]
    pub value: Vec<u8>,
    /// Creation revision.
    pub create_revision: KvRevision,
    /// Last modification revision.
    pub mod_revision: KvRevision,
    /// Version counter (1 at creation).
    pub version: u64,
    /// Attached lease, if any.
    pub lease: Option<LeaseId>,
    /// Generation of the attached lease.
    pub lease_generation: Option<LeaseGeneration>,
}

/// A historical snapshot of a key interval at one revision: greatest version
/// of each key at or below the revision, tombstones excluded. Built by
/// common storage (Section 17.2); the planner only paginates it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoricalView {
    /// Revision of the snapshot.
    pub revision: KvRevision,
    /// Entries in key order.
    pub entries: BTreeMap<Vec<u8>, KvEntry>,
}

/// Owned, bounded view at an established predecessor.
///
/// `current` must contain every entry the request can touch (the exact key
/// or the whole interval, and every compared key); the builder is
/// responsible for that coverage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadView {
    /// Base this view reflects.
    pub base: ApplyBase,
    /// Namespace of the request.
    pub namespace: NamespaceId,
    /// Principal the request executes as (from its admitted session).
    pub principal: PrincipalId,
    /// Current domain revision.
    pub kv_revision: KvRevision,
    /// Compaction floor: history strictly below it is unavailable.
    pub compact_floor: KvRevision,
    /// Replicated lease expiry authority epoch (`ZERO`: none established).
    pub lease_authority: LeaseAuthorityEpoch,
    /// Current entries covering the request's keys.
    pub current: BTreeMap<Vec<u8>, KvEntry>,
    /// Historical snapshots, one per explicit revision the request reads
    /// (a transaction may read several); see [`historical_revisions`].
    pub historical: Vec<HistoricalView>,
    /// Lease records the request may touch: every lease named by the
    /// request plus every lease attached to a loaded current entry.
    /// Absent means the lease does not exist.
    pub leases: BTreeMap<LeaseId, LeaseRecord>,
    /// Attached keys of the leases the request revokes or inspects, whose
    /// current entries are also in `current`.
    pub lease_keys: BTreeMap<LeaseId, BTreeSet<Vec<u8>>>,
    /// Authorization context: `Some` for a client request executing under a
    /// session (deny by default), `None` for a trusted internal view.
    pub authorization: Option<Authorization>,
    /// Session records an internal command touches.
    pub sessions: BTreeMap<SessionId, SessionRecord>,
    /// Grant commitments an internal command touches.
    pub grants: BTreeMap<Digest32, GrantRecord>,
    /// Trust rules an internal command touches.
    pub trust_rules: BTreeMap<TrustRuleId, TrustRule>,
    /// Interval reads the builder loaded only in part: the rows their
    /// pages return, and a count of the rest (see [`paged_ranges`]). An
    /// interval read without one has its whole interval loaded.
    #[serde(default)]
    pub windows: Vec<RangeWindow>,
}

/// An interval read loaded only as far as its page reaches (#390).
///
/// Every live key of the range below `rest` is in the view (`current`, or
/// the historical snapshot at `revision`); `rest` and the keys after it
/// are counted, not loaded. A window exists only when the range holds more
/// live keys than its page needs, so `count` is always more than the rows
/// loaded for it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeWindow {
    /// The revision the range reads (`None`: the current state).
    pub revision: Option<KvRevision>,
    /// The range, as the request names it.
    pub range: KeyRange,
    /// The first live key of the range the view does not carry.
    #[serde(with = "coord_types::byte_string")]
    pub rest: Vec<u8>,
    /// Live keys in the whole range, at the view's base or at `revision`.
    pub count: u64,
}

impl ReadView {
    /// Empty view at a base.
    pub fn empty(
        base: ApplyBase,
        namespace: NamespaceId,
        principal: PrincipalId,
        kv_revision: KvRevision,
    ) -> Self {
        ReadView {
            base,
            namespace,
            principal,
            kv_revision,
            compact_floor: KvRevision::ZERO,
            lease_authority: LeaseAuthorityEpoch::ZERO,
            current: BTreeMap::new(),
            historical: Vec::new(),
            leases: BTreeMap::new(),
            lease_keys: BTreeMap::new(),
            authorization: None,
            sessions: BTreeMap::new(),
            grants: BTreeMap::new(),
            trust_rules: BTreeMap::new(),
            windows: Vec::new(),
        }
    }

    /// The window the builder loaded for a read of `range` at `revision`,
    /// if it loaded the range only in part.
    pub fn window(&self, revision: Option<KvRevision>, range: &KeyRange) -> Option<&RangeWindow> {
        self.windows
            .iter()
            .find(|w| w.revision == revision && &w.range == range)
    }

    /// The snapshot for `revision`, if the view carries it.
    pub fn historical_at(&self, revision: KvRevision) -> Option<&HistoricalView> {
        self.historical.iter().find(|h| h.revision == revision)
    }
}

/// How many rows a range read's page returns: none for a count, the
/// schema's largest page for a limit of zero (`RangeOp` contract), its
/// limit otherwise.
pub fn page_rows(r: &RangeOp) -> u32 {
    if r.count_only {
        0
    } else if r.limit == 0 {
        limits::MAX_PAGE_LIMIT
    } else {
        r.limit
    }
}

/// The interval reads of `op` whose view may hold only their page, with
/// the rows that page needs (the most any read of that range and revision
/// asks for). The builder loads at least that many of each range's live
/// keys, in key order, and counts the rest; the planner answers from them
/// and the count (#390).
///
/// None when `op` deletes a range: a delete earlier in a transaction can
/// remove keys a later read's page would hold, and its page would then
/// reach past the rows loaded for it. Such a request loads every range
/// whole, as a delete must. Nothing else in a request removes a key; a
/// put only adds one, and a put's key is always loaded.
pub fn paged_ranges(op: &CanonicalOperation) -> BTreeMap<(Option<KvRevision>, KeyRange), u32> {
    let mut out: BTreeMap<(Option<KvRevision>, KeyRange), u32> = BTreeMap::new();
    let mut add = |r: &RangeOp| {
        if r.range.range_end.is_none() {
            return;
        }
        let rows = page_rows(r);
        let entry = out.entry((r.revision, r.range.clone())).or_insert(rows);
        *entry = (*entry).max(rows);
    };
    match op {
        CanonicalOperation::Range(r) => add(r),
        CanonicalOperation::Txn(t) => {
            let branches = || t.success.iter().chain(&t.failure);
            if branches().any(|b| matches!(b, BranchOp::DeleteRange(_))) {
                return BTreeMap::new();
            }
            for b in branches() {
                if let BranchOp::Range(r) = b {
                    add(r);
                }
            }
        }
        _ => {}
    }
    out
}

/// Every explicit revision `op` reads, top level or inside either transaction
/// branch, in ascending order. The view builder must supply a snapshot for
/// each one (those at or above the compaction floor and at or below the
/// current revision); the planner reports `ViewIncomplete` otherwise.
pub fn historical_revisions(op: &CanonicalOperation) -> Vec<KvRevision> {
    let mut out: BTreeSet<KvRevision> = BTreeSet::new();
    match op {
        CanonicalOperation::Range(r) => {
            out.extend(r.revision);
        }
        CanonicalOperation::Txn(t) => {
            for branch in [&t.success, &t.failure] {
                for b in branch {
                    if let BranchOp::Range(r) = b {
                        out.extend(r.revision);
                    }
                }
            }
        }
        _ => {}
    }
    out.into_iter().collect()
}

#[cfg(test)]
mod encoding {
    use super::*;

    /// [`KvEntry`] as serde's derive alone encodes it, its value a
    /// sequence of `u8`: the encoding every row written so far has.
    #[derive(Serialize, Deserialize)]
    struct Derived {
        value: Vec<u8>,
        create_revision: KvRevision,
        mod_revision: KvRevision,
        version: u64,
        lease: Option<LeaseId>,
        lease_generation: Option<LeaseGeneration>,
    }

    #[test]
    fn an_entry_keeps_its_encoding() {
        for len in [0usize, 1, 127, 128, 300, 20_000] {
            let value: Vec<u8> = (0..len).map(|i| (i * 7) as u8).collect();
            let revision = KvRevision::new(9).unwrap();
            let entry = KvEntry {
                value: value.clone(),
                create_revision: revision,
                mod_revision: revision,
                version: 300,
                lease: None,
                lease_generation: None,
            };
            let derived = Derived {
                value,
                create_revision: revision,
                mod_revision: revision,
                version: 300,
                lease: None,
                lease_generation: None,
            };
            let bytes = postcard::to_allocvec(&derived).unwrap();
            assert_eq!(postcard::to_allocvec(&entry).unwrap(), bytes);
            assert_eq!(postcard::from_bytes::<KvEntry>(&bytes).unwrap(), entry);
        }
    }
}
