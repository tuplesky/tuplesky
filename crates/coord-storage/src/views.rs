//! Building the planner's owned `ReadView` and bounded pages from a gated
//! snapshot (design Sections 17.2 and 17.4).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::ops::Bound;

use coord_state::lease::{LeaseRecord, LeaseStatus};
use coord_state::policy::Authorization;
use coord_state::view::{HistoricalView, KvEntry, RangeWindow, ReadView};
use coord_state::{InternalCommand, KvEvent, SessionRecord};
use coord_store_api::engine::{Direction, EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_types::ids::{KvRevision, LeaseId, NamespaceId, PrincipalId, SessionId};
use coord_types::logical_v1::{BranchOp, CanonicalOperation, KeyRange, LogicalRequest, RangeOp};
use coord_types::ordered_key;

use crate::codecs;
use crate::view::GatedView;

/// Bounds on how much a view may load.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ViewBudget {
    /// Maximum rows loaded.
    pub max_rows: u32,
    /// Maximum bytes loaded.
    pub max_bytes: u32,
}

impl ViewBudget {
    /// The budget the execution path uses. It is part of the schema, the
    /// same on every replica and every build, because a command that
    /// overruns it is rejected as a replicated result: a locally tunable
    /// number here would make one node's resource setting another node's
    /// history.
    pub const SCHEMA: ViewBudget = ViewBudget {
        max_rows: 10_000,
        max_bytes: 16 * 1024 * 1024,
    };
}

// A revoke or an expiry loads all of its lease's attachments into one view:
// each attached key's reverse-index row and its current row, whose value is
// the previous value the command deletes. A key is stored escaped, at most
// twice its length and a terminator, so the two rows hold at most four
// copies of the key, the value, and the ids and encodings (well under 512
// bytes). That's less than the key's `attachment_cost` (seven copies, the
// value and 512 bytes), so a lease within `MAX_LEASE_BYTES` loads less than
// that. This keeps such a view inside the schema budget, with room for the
// lease's own row, so a lease at its quota is revoked or expires rather than
// being refused as `ViewTooLarge`. (Its attachments, at most
// `max_lease_attachments`, 128, are 256 rows, inside `max_rows`.)
const _: () =
    assert!(coord_state::MAX_LEASE_BYTES + 64 * 1024 <= ViewBudget::SCHEMA.max_bytes as u64);

impl Default for ViewBudget {
    fn default() -> Self {
        ViewBudget::SCHEMA
    }
}

/// Why a view could not be built.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewBuildError {
    /// Engine failure.
    Engine(EngineError),
    /// The request touches more rows/bytes than the budget allows.
    BudgetExceeded,
}

impl From<EngineError> for ViewBuildError {
    fn from(e: EngineError) -> Self {
        ViewBuildError::Engine(e)
    }
}

/// Raw `(key, value)` rows.
type RawRows = Vec<(Vec<u8>, Vec<u8>)>;

/// One owned page of current entries and whether the interval is exhausted.
pub type CurrentPage = (Vec<(Vec<u8>, KvEntry)>, bool);

/// A selector the request touches.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Touch {
    Exact(Vec<u8>),
    Interval(Vec<u8>, Vec<u8>),
}

/// The selectors of the current state `op` touches. A read at an explicit
/// revision reads its historical snapshot alone (`historical_touches`), so
/// it touches nothing here: loading the range's live rows as well charged
/// it for keys it never returns (#390).
fn touches(op: &CanonicalOperation) -> Vec<Touch> {
    fn of_range(r: &KeyRange) -> Touch {
        match &r.range_end {
            None => Touch::Exact(r.key.clone()),
            Some(end) => Touch::Interval(r.key.clone(), end.clone()),
        }
    }
    let mut out = Vec::new();
    match op {
        CanonicalOperation::Range(r) => {
            if r.revision.is_none() {
                out.push(of_range(&r.range));
            }
        }
        CanonicalOperation::Put(p) => out.push(Touch::Exact(p.key.clone())),
        CanonicalOperation::KineCreate(c) => out.push(Touch::Exact(c.key.clone())),
        CanonicalOperation::KineUpdate(u) => out.push(Touch::Exact(u.key.clone())),
        CanonicalOperation::KineDelete(d) => out.push(Touch::Exact(d.key.clone())),
        CanonicalOperation::DeleteRange(d) => out.push(of_range(&d.range)),
        CanonicalOperation::Txn(t) => {
            for c in &t.compares {
                out.push(Touch::Exact(c.key.clone()));
            }
            for b in t.success.iter().chain(&t.failure) {
                match b {
                    BranchOp::Range(r) => {
                        if r.revision.is_none() {
                            out.push(of_range(&r.range));
                        }
                    }
                    BranchOp::Put(p) => out.push(Touch::Exact(p.key.clone())),
                    BranchOp::DeleteRange(d) => out.push(of_range(&d.range)),
                }
            }
        }
        _ => {}
    }
    out
}

/// Leases a request names directly.
fn named_leases(op: &CanonicalOperation) -> Vec<LeaseId> {
    let mut out = Vec::new();
    match op {
        CanonicalOperation::Put(p) => out.extend(p.lease),
        CanonicalOperation::KineCreate(c) => out.extend(c.binding),
        CanonicalOperation::KineUpdate(u) => out.extend(u.binding),
        CanonicalOperation::Txn(t) => {
            for b in t.success.iter().chain(&t.failure) {
                if let BranchOp::Put(p) = b {
                    out.extend(p.lease);
                }
            }
        }
        CanonicalOperation::LeaseGrant { lease_id, .. }
        | CanonicalOperation::LeaseKeepAlive { lease_id }
        | CanonicalOperation::LeaseRevoke { lease_id }
        | CanonicalOperation::LeaseTimeToLive { lease_id, .. }
        // An expiry names the lease it is a candidate for, and every
        // condition it carries is checked against that record.
        | CanonicalOperation::ExpireLease { lease_id, .. } => out.push(*lease_id),
        CanonicalOperation::Range(_)
        | CanonicalOperation::DeleteRange(_)
        | CanonicalOperation::KineDelete(_)
        | CanonicalOperation::ConsumeAdmission
        | CanonicalOperation::EstablishLeaseAuthority { .. }
        | CanonicalOperation::RetireSession { .. }
        | CanonicalOperation::EndConfiguration { .. }
        | CanonicalOperation::Compact { .. } => {}
    }
    out
}

/// The lease whose attached keys the request needs, if any.
fn needs_attachments(op: &CanonicalOperation) -> Option<LeaseId> {
    match op {
        CanonicalOperation::LeaseRevoke { lease_id } => Some(*lease_id),
        CanonicalOperation::LeaseTimeToLive {
            lease_id,
            keys: true,
        } => Some(*lease_id),
        // An expiry that applies deletes every key attached to the
        // lease in one revision, so the view it plans against has to
        // carry them; loading them is what bounds that deletion.
        CanonicalOperation::ExpireLease { lease_id, .. } => Some(*lease_id),
        _ => None,
    }
}

/// Exclusive upper bound of every key starting with `prefix`.
fn prefix_upper(prefix: &[u8]) -> Bound<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last != 0xff {
            upper.push(last + 1);
            return Bound::Excluded(upper);
        }
    }
    Bound::Unbounded
}

struct Budget {
    rows: u32,
    bytes: u32,
}

/// The fewest bytes a budgeted page asks for: more than any row a view
/// reads, which is a key at its limit as it is stored (escaped, with its
/// collection's ids and terminator) and an envelope at its limit with its
/// header.
///
/// An engine refuses a page whose first row is larger than the page
/// (`ErrorClass::Limit`, [`OrderedRead::scan_page`]). Were a page to ask
/// for no more than the bytes the budget has left, a row that doesn't fit
/// them would come back as that engine error, and a command whose view
/// overruns the budget would stop the voter instead of being refused, at
/// every voter and again on replay. Asking for at least a whole row leaves
/// the refusal to [`Budget::charge`], which every replica makes the same
/// way.
const PAGE_BYTES_FLOOR: u32 = {
    let floor = coord_store_api::envelope::MAX_ENVELOPE_PAYLOAD + 64 * 1024;
    assert!(floor <= u32::MAX as usize);
    floor as u32
};

// A row key holds the request's key escaped (`ordered_key` writes each zero
// byte as two), so a key at its limit is stored in up to twice its length.
// The 64 covers the rest of the longest row key and its value's header: a
// reverse-index row's two ids (the lease and the namespace, 32 bytes), the
// key's terminator (2) and the envelope's header (`HEADER_MAX`, 16).
const _: () = assert!(
    2 * coord_types::logical_v1::limits::MAX_KEY_BYTES + 64 < 64 * 1024,
    "a key at its limit, escaped, with its row's ids, its terminator and an envelope's header \
     fits the floor's margin"
);

/// The byte limit for the next page of a budgeted scan: what the budget
/// has left, and never less than [`PAGE_BYTES_FLOOR`]. A budget with no
/// bytes left is refused before anything is read.
fn page_bytes(budget: &Budget) -> Result<NonZeroU32, ViewBuildError> {
    if budget.bytes == 0 {
        return Err(ViewBuildError::BudgetExceeded);
    }
    Ok(NonZeroU32::new(budget.bytes.max(PAGE_BYTES_FLOOR)).expect("nonzero"))
}

impl Budget {
    fn charge(&mut self, rows: usize, bytes: usize) -> Result<(), ViewBuildError> {
        let rows = u32::try_from(rows).map_err(|_| ViewBuildError::BudgetExceeded)?;
        let bytes = u32::try_from(bytes).map_err(|_| ViewBuildError::BudgetExceeded)?;
        self.rows = self
            .rows
            .checked_sub(rows)
            .ok_or(ViewBuildError::BudgetExceeded)?;
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or(ViewBuildError::BudgetExceeded)?;
        Ok(())
    }
}

/// Scan every row of `collection` in `[lower, upper)` within the budget.
fn scan_all<V: OrderedRead>(
    view: &V,
    collection: Collection,
    lower: Vec<u8>,
    upper: Bound<Vec<u8>>,
    budget: &mut Budget,
) -> Result<RawRows, ViewBuildError> {
    let mut out = Vec::new();
    let mut request = ScanRequest {
        lower: Bound::Included(lower),
        upper,
        direction: Direction::Forward,
        resume_after: None,
        max_rows: NonZeroU32::new(256).expect("nonzero"),
        max_bytes: page_bytes(budget)?,
    };
    loop {
        request.max_bytes = page_bytes(budget)?;
        let page = view.scan_page(collection.id(), &request)?;
        // A page may hold rows past the budget; the first of them is
        // refused here.
        for row in &page.rows {
            budget.charge(1, row.key.len() + row.value.len())?;
        }
        let last = page.rows.last().map(|r| r.key.clone());
        out.extend(page.rows.into_iter().map(|r| (r.key, r.value)));
        if page.exhausted {
            return Ok(out);
        }
        request.resume_after = last;
    }
}

/// Scan `[lower, upper)` of `kv_current` in `namespace`, keeping and
/// charging its first `keep` live rows and counting the rest without
/// keeping or charging them (#390). Returns the rows kept and, when the
/// range holds more than that, the first key left out with the count of
/// every live row.
///
/// The count reads every row of the range a page at a time, so it costs
/// the range's size in reads, but only a page in memory, and nothing it
/// reads is charged: what is charged is what is kept, and that is the
/// same on every replica holding the same state.
#[allow(clippy::type_complexity)]
fn scan_window<V: OrderedRead>(
    view: &V,
    namespace: &NamespaceId,
    lower: Vec<u8>,
    upper: Bound<Vec<u8>>,
    keep: u32,
    budget: &mut Budget,
) -> Result<(Vec<(Vec<u8>, KvEntry)>, Option<(Vec<u8>, u64)>), ViewBuildError> {
    let mut kept = Vec::new();
    let mut rest: Option<Vec<u8>> = None;
    let mut count: u64 = 0;
    let mut request = ScanRequest {
        lower: Bound::Included(lower),
        upper,
        direction: Direction::Forward,
        resume_after: None,
        max_rows: NonZeroU32::new(256).expect("nonzero"),
        max_bytes: NonZeroU32::new(PAGE_BYTES_FLOOR).expect("nonzero"),
    };
    loop {
        // While keeping, the page is the budget's, as `scan_all`'s is;
        // once only counting, a fixed page that holds any row.
        request.max_bytes = if rest.is_none() {
            page_bytes(budget)?
        } else {
            NonZeroU32::new(PAGE_BYTES_FLOOR).expect("nonzero")
        };
        let page = view.scan_page(Collection::KvCurrentV1.id(), &request)?;
        for row in &page.rows {
            let decoded = ordered_key::decode_current(&row.key)
                .map_err(|_| EngineError::new(ErrorClass::Corrupt, "kv_current key"))?;
            if decoded.namespace != *namespace {
                continue;
            }
            count += 1;
            if rest.is_some() {
                continue;
            }
            if kept.len() < keep as usize {
                budget.charge(1, row.key.len() + row.value.len())?;
                kept.push((decoded.key, codecs::decode_current(&row.value)?));
            } else {
                rest = Some(decoded.key);
            }
        }
        request.resume_after = page.rows.last().map(|r| r.key.clone());
        if page.exhausted {
            let window = rest.map(|rest| (rest, count));
            return Ok((kept, window));
        }
    }
}

fn current_bounds(namespace: &NamespaceId, touch: &Touch) -> (Vec<u8>, Bound<Vec<u8>>) {
    match touch {
        Touch::Exact(k) => {
            let key = codecs::current_key(namespace, k);
            (key.clone(), Bound::Included(key))
        }
        Touch::Interval(lo, hi) => (
            codecs::current_key(namespace, lo),
            Bound::Excluded(codecs::current_key(namespace, hi)),
        ),
    }
}

/// Load the reverse index of `lease` in `namespace` and the current entries
/// it points at into `read_view`.
fn load_attachments<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    lease: LeaseId,
    read_view: &mut ReadView,
    budget: &mut Budget,
) -> Result<(), ViewBuildError> {
    let prefix = codecs::lease_key_prefix(&lease, &namespace);
    let upper = prefix_upper(&prefix);
    let mut keys = BTreeSet::new();
    for (row_key, _) in scan_all(view, Collection::LeaseKeysV1, prefix, upper, budget)? {
        let (_, ns, key) = codecs::decode_lease_key_row(&row_key)?;
        if ns != namespace {
            continue;
        }
        if !read_view.current.contains_key(&key) {
            let current = codecs::current_key(&namespace, &key);
            if let Some(value) = view.get(Collection::KvCurrentV1.id(), &current)? {
                budget.charge(1, current.len() + value.len())?;
                read_view
                    .current
                    .insert(key.clone(), codecs::decode_current(&value)?);
            }
        }
        keys.insert(key);
    }
    read_view.lease_keys.insert(lease, keys);
    Ok(())
}

/// Load the records of `lease_ids` that exist into `read_view`.
fn load_leases<V: OrderedRead>(
    view: &V,
    lease_ids: impl IntoIterator<Item = LeaseId>,
    read_view: &mut ReadView,
    budget: &mut Budget,
) -> Result<(), ViewBuildError> {
    for id in lease_ids {
        let row = codecs::lease_row_key(&id);
        if let Some(value) = view.get(Collection::LeaseV1.id(), &row)? {
            budget.charge(1, row.len() + value.len())?;
            read_view.leases.insert(id, codecs::decode_lease(&value)?);
        }
    }
    Ok(())
}

/// Load the authorization context of `session` in `namespace`: the session
/// record, its trust rule and every permission rule of its principal.
pub fn load_authorization<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    session: &SessionId,
    budget: ViewBudget,
) -> Result<Authorization, ViewBuildError> {
    let mut budget = Budget {
        rows: budget.max_rows,
        bytes: budget.max_bytes,
    };
    let mut out = Authorization {
        session: None,
        trust_rule: None,
        rules: Vec::new(),
    };
    let key = codecs::session_key(session);
    let Some(bytes) = view.get(Collection::SessionV1.id(), &key)? else {
        return Ok(out);
    };
    budget.charge(1, key.len() + bytes.len())?;
    let record = codecs::decode_session(&bytes)?;
    let rule_key = codecs::trust_rule_key(&record.trust_rule);
    if let Some(bytes) = view.get(Collection::PolicyV1.id(), &rule_key)? {
        budget.charge(1, rule_key.len() + bytes.len())?;
        out.trust_rule = Some(codecs::decode_trust_rule(&bytes)?);
    }
    let prefix = codecs::policy_rule_prefix(&record.principal);
    let upper = prefix_upper(&prefix);
    for (_, value) in scan_all(view, Collection::PolicyV1, prefix, upper, &mut budget)? {
        let rule = codecs::decode_policy_rule(&value)?;
        if rule.namespace == namespace {
            out.rules.push(rule);
        }
    }
    out.session = Some(record);
    Ok(out)
}

/// Build the view a client request executing under `session` needs: the
/// same as [`build_read_view`] plus the authorization context, with the
/// principal taken from the session record (deny by default when absent).
pub fn build_authorized_view<V: OrderedRead>(
    gated: &GatedView<V>,
    namespace: NamespaceId,
    session: &SessionId,
    request: &LogicalRequest,
    budget: ViewBudget,
) -> Result<ReadView, ViewBuildError> {
    let authorization = load_authorization(gated.view(), namespace, session, budget)?;
    build_view_under(gated, namespace, authorization, request, budget)
}

/// [`build_authorized_view`] with the authorization context already
/// loaded, from this view or one that reads the same rows.
pub fn build_view_under<V: OrderedRead>(
    gated: &GatedView<V>,
    namespace: NamespaceId,
    authorization: Authorization,
    request: &LogicalRequest,
    budget: ViewBudget,
) -> Result<ReadView, ViewBuildError> {
    let principal = authorization
        .session
        .as_ref()
        .map_or(PrincipalId([0; 16]), |s| s.principal);
    let mut read_view = build_read_view(gated, namespace, principal, request, budget)?;
    read_view.authorization = Some(authorization);
    Ok(read_view)
}

/// Build the view an internal command needs: the authority epoch and, for
/// an expiration, the lease record, its reverse index and the entries it
/// points at.
pub fn build_internal_view<V: OrderedRead>(
    gated: &GatedView<V>,
    command: &InternalCommand,
    budget: ViewBudget,
) -> Result<ReadView, ViewBuildError> {
    let view = gated.view();
    let mut budget = Budget {
        rows: budget.max_rows,
        bytes: budget.max_bytes,
    };
    let namespace = command.namespace();
    let kv_revision = codecs::read_kv_revision(view)?;
    let mut read_view = ReadView::empty(
        gated.meta().frontier.as_base(),
        namespace,
        PrincipalId([0; 16]),
        kv_revision,
    );
    read_view.compact_floor = codecs::read_retention_floor(view)?;
    read_view.lease_authority = codecs::read_lease_authority(view)?;
    if let Some(lease) = command.lease() {
        load_attachments(view, namespace, lease, &mut read_view, &mut budget)?;
        let mut ids: BTreeSet<LeaseId> = BTreeSet::from([lease]);
        ids.extend(read_view.current.values().filter_map(|e| e.lease));
        load_leases(view, ids, &mut read_view, &mut budget)?;
    }
    for rule in command.trust_rules() {
        let key = codecs::trust_rule_key(&rule);
        if let Some(bytes) = view.get(Collection::PolicyV1.id(), &key)? {
            budget.charge(1, key.len() + bytes.len())?;
            read_view
                .trust_rules
                .insert(rule, codecs::decode_trust_rule(&bytes)?);
        }
    }
    let mut sessions: BTreeSet<SessionId> = command.sessions().into_iter().collect();
    for commitment in command.grants() {
        let key = codecs::grant_key(&commitment);
        if let Some(bytes) = view.get(Collection::AuthGrantV1.id(), &key)? {
            budget.charge(1, key.len() + bytes.len())?;
            let record = codecs::decode_grant(&bytes)?;
            sessions.extend(record.session);
            read_view.grants.insert(commitment, record);
        }
    }
    for session in sessions {
        let key = codecs::session_key(&session);
        if let Some(bytes) = view.get(Collection::SessionV1.id(), &key)? {
            budget.charge(1, key.len() + bytes.len())?;
            read_view
                .sessions
                .insert(session, codecs::decode_session(&bytes)?);
        }
    }
    Ok(read_view)
}

/// One page of the active-lease recovery scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveLeasePage {
    /// Active records found on this page, in lease id order.
    pub leases: Vec<(LeaseId, LeaseRecord)>,
    /// Last lease row examined (active or tombstone); pass it back as
    /// `after` to continue. `None` when the collection is exhausted.
    pub next: Option<LeaseId>,
}

/// One page of the active leases a recovering scheduler arms: every
/// `lease_v1` row after `after`, in lease id order, examined within
/// `budget`, keeping the active ones. Revoked and expired leases remain as
/// tombstones and count against the budget, so a page may carry few or no
/// active leases while still advancing; the caller continues from `next`
/// until it is `None`. The budget bounds one page, never the recovery, so
/// a lease table of any size is recovered in bounded steps.
pub fn active_leases_page<V: OrderedRead>(
    view: &V,
    after: Option<LeaseId>,
    budget: ViewBudget,
) -> Result<ActiveLeasePage, ViewBuildError> {
    let mut budget = Budget {
        rows: budget.max_rows,
        bytes: budget.max_bytes,
    };
    let mut request = ScanRequest {
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
        direction: Direction::Forward,
        resume_after: after.map(|id| codecs::lease_row_key(&id)),
        max_rows: NonZeroU32::new(256).expect("nonzero"),
        max_bytes: page_bytes(&budget)?,
    };
    let mut leases = Vec::new();
    let mut last: Option<LeaseId> = None;
    loop {
        request.max_rows =
            NonZeroU32::new(budget.rows.min(256)).ok_or(ViewBuildError::BudgetExceeded)?;
        // At least a whole row, so a row past the bytes left ends the page
        // below rather than failing the scan ([`PAGE_BYTES_FLOOR`]).
        request.max_bytes = page_bytes(&budget)?;
        let page = view.scan_page(Collection::LeaseV1.id(), &request)?;
        for row in &page.rows {
            if budget.charge(1, row.key.len() + row.value.len()).is_err() {
                // The page is full: stop before this row, which the next
                // page examines first.
                return match last {
                    Some(_) => Ok(ActiveLeasePage { leases, next: last }),
                    None => Err(ViewBuildError::BudgetExceeded),
                };
            }
            let id = LeaseId::from_slice(&row.key)
                .map_err(|_| EngineError::new(ErrorClass::Corrupt, "lease row key"))?;
            let record = codecs::decode_lease(&row.value)?;
            if record.status == LeaseStatus::Active {
                leases.push((id, record));
            }
            last = Some(id);
        }
        if page.exhausted {
            return Ok(ActiveLeasePage { leases, next: None });
        }
        if budget.rows == 0 || budget.bytes == 0 {
            return match last {
                Some(_) => Ok(ActiveLeasePage { leases, next: last }),
                None => Err(ViewBuildError::BudgetExceeded),
            };
        }
        request.resume_after = last.map(|id| codecs::lease_row_key(&id));
    }
}

/// Every active lease record (what a recovering scheduler arms), in lease
/// id order, collected page by page with `budget` bounding each page (see
/// [`active_leases_page`]). The result holds only the active records; the
/// tombstones the scan passes over are not retained.
pub fn active_leases<V: OrderedRead>(
    view: &V,
    budget: ViewBudget,
) -> Result<Vec<(LeaseId, LeaseRecord)>, ViewBuildError> {
    let mut out = Vec::new();
    let mut after = None;
    loop {
        let page = active_leases_page(view, after, budget)?;
        out.extend(page.leases);
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(out),
        }
    }
}

/// `session`'s record, or `None` when there is none.
pub fn session_record<V: OrderedRead>(
    view: &V,
    session: &SessionId,
) -> Result<Option<SessionRecord>, EngineError> {
    view.get(Collection::SessionV1.id(), &codecs::session_key(session))?
        .map(|bytes| codecs::decode_session(&bytes))
        .transpose()
}

/// One page of the active sessions, in session order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActiveSessionPage {
    /// The sessions, with their records.
    pub sessions: Vec<(SessionId, SessionRecord)>,
    /// Where the next page starts after; `None` once every session was
    /// looked at.
    pub next: Option<SessionId>,
}

/// Up to `limit` active sessions after `after`. A retired session keeps
/// its row, which is passed over.
pub fn active_sessions_page<V: OrderedRead>(
    view: &V,
    after: Option<SessionId>,
    limit: usize,
) -> Result<ActiveSessionPage, ViewBuildError> {
    let mut sessions = Vec::new();
    let mut last = after;
    loop {
        let page = view.scan_page(
            Collection::SessionV1.id(),
            &ScanRequest {
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
                direction: Direction::Forward,
                resume_after: last.map(|id| codecs::session_key(&id)),
                max_rows: NonZeroU32::new(256).expect("nonzero"),
                max_bytes: NonZeroU32::new(1 << 20).expect("nonzero"),
            },
        )?;
        for row in &page.rows {
            let id = SessionId::from_slice(&row.key)
                .map_err(|_| EngineError::new(ErrorClass::Corrupt, "session row key"))?;
            let record = codecs::decode_session(&row.value)?;
            if record.active {
                if sessions.len() == limit {
                    return Ok(ActiveSessionPage {
                        sessions,
                        next: last,
                    });
                }
                sessions.push((id, record));
            }
            last = Some(id);
        }
        if page.exhausted || page.rows.is_empty() {
            return Ok(ActiveSessionPage {
                sessions,
                next: None,
            });
        }
    }
}

/// Build the owned view a request needs from a gated snapshot.
///
/// Current entries cover every touched key/interval. When the request reads
/// an explicit revision `R` at or above the retention floor and at or below
/// the current revision, a historical snapshot is built by scanning every
/// version in the interval and choosing, per key, the greatest version at
/// or below `R`, excluding tombstones, before any limit applies. Lease
/// records are loaded for every lease the request names and every lease a
/// loaded entry references; a revocation or key-listing inspection also
/// loads the lease's reverse index and the entries it points at.
pub fn build_read_view<V: OrderedRead>(
    gated: &GatedView<V>,
    namespace: NamespaceId,
    principal: PrincipalId,
    request: &LogicalRequest,
    budget: ViewBudget,
) -> Result<ReadView, ViewBuildError> {
    let view = gated.view();
    let mut budget = Budget {
        rows: budget.max_rows,
        bytes: budget.max_bytes,
    };
    let kv_revision = codecs::read_kv_revision(view)?;
    let compact_floor = codecs::read_retention_floor(view)?;
    let mut read_view = ReadView::empty(
        gated.meta().frontier.as_base(),
        namespace,
        principal,
        kv_revision,
    );
    read_view.compact_floor = compact_floor;
    read_view.lease_authority = codecs::read_lease_authority(view)?;
    let touched = touches(&request.operation);
    // Interval reads that load only their page and count the rest (#390).
    let paged = coord_state::paged_ranges(&request.operation);
    let mut windows: BTreeMap<(Option<KvRevision>, KeyRange), RangeWindow> = BTreeMap::new();
    let mut seen: BTreeSet<Vec<u8>> = BTreeSet::new();
    // An exact key's row, by the bytes it is charged: read with one point
    // read, once however often the request touches the key (a contended
    // transaction's compare, success put and failure put touch one key
    // three times).
    let mut exact: BTreeMap<&[u8], Option<usize>> = BTreeMap::new();
    for touch in &touched {
        if let Touch::Exact(key) = touch {
            // Each touch is charged as the one-row scan it replaces
            // (`scan_all`) charged it, because the budget's refusal is a
            // replicated outcome: a touch with no bytes left is refused
            // before it reads, a row larger than the bytes left is refused
            // by the budget (`BudgetExceeded`), and a row is charged on
            // every touch that finds it. A row larger than the page itself
            // is the page's `Limit` error, as `scan_page` gives it; the
            // page's floor is larger than any row a view reads.
            let page = page_bytes(&budget)?;
            let (cost, value) = match exact.get(key.as_slice()) {
                Some(cost) => (*cost, None),
                None => {
                    let row_key = codecs::current_key(&namespace, key);
                    let value = view.get(Collection::KvCurrentV1.id(), &row_key)?;
                    let cost = value.as_ref().map(|value| row_key.len() + value.len());
                    exact.insert(key, cost);
                    (cost, value)
                }
            };
            if let Some(cost) = cost {
                if cost > page.get() as usize {
                    return Err(EngineError::new(
                        ErrorClass::Limit,
                        "row larger than the page byte budget",
                    )
                    .into());
                }
                budget.charge(1, cost)?;
            }
            if let Some(value) = value
                && seen.insert(key.clone())
            {
                read_view
                    .current
                    .insert(key.clone(), codecs::decode_current(&value)?);
            }
            continue;
        }
        let (lower, upper) = current_bounds(&namespace, touch);
        if let Touch::Interval(lo, hi) = touch {
            let range = KeyRange::interval(lo.clone(), hi.clone());
            if let Some(&keep) = paged.get(&(None, range.clone())) {
                let (kept, window) =
                    scan_window(view, &namespace, lower, upper, keep, &mut budget)?;
                for (key, entry) in kept {
                    if seen.insert(key.clone()) {
                        read_view.current.insert(key, entry);
                    }
                }
                if let Some((rest, count)) = window {
                    windows.insert(
                        (None, range),
                        RangeWindow {
                            revision: None,
                            range: KeyRange::interval(lo.clone(), hi.clone()),
                            rest,
                            count,
                        },
                    );
                }
                continue;
            }
        }
        for (row_key, value) in scan_all(view, Collection::KvCurrentV1, lower, upper, &mut budget)?
        {
            let decoded = ordered_key::decode_current(&row_key)
                .map_err(|_| EngineError::new(ErrorClass::Corrupt, "kv_current key"))?;
            if decoded.namespace != namespace {
                continue;
            }
            if seen.insert(decoded.key.clone()) {
                read_view
                    .current
                    .insert(decoded.key, codecs::decode_current(&value)?);
            }
        }
    }
    // Attached keys of a lease the request revokes or lists, and their
    // current entries (so a revocation deletes exactly what is attached).
    if let Some(lease) = needs_attachments(&request.operation) {
        load_attachments(view, namespace, lease, &mut read_view, &mut budget)?;
    }
    // Lease records: named by the request or referenced by loaded entries.
    let mut lease_ids: BTreeSet<LeaseId> = named_leases(&request.operation).into_iter().collect();
    lease_ids.extend(read_view.current.values().filter_map(|e| e.lease));
    load_leases(view, lease_ids, &mut read_view, &mut budget)?;
    // One historical snapshot per explicit revision the request reads, top
    // level or inside a transaction branch, covering every range that reads
    // that revision. Revisions outside the retained window get no snapshot:
    // the planner answers those as compacted or future.
    for r in coord_state::historical_revisions(&request.operation) {
        if r > kv_revision || r < compact_floor {
            continue;
        }
        let mut entries: BTreeMap<Vec<u8>, KvEntry> = BTreeMap::new();
        // A key's version at R, once the scan has moved past the key: the
        // one the request reads, charged as it is kept (task-d26). Rows
        // arrive in (key, revision) order, so the last version at or below
        // R for a key wins, and a key is final when the next one starts.
        // A key two ranges share is kept and charged once, as the same
        // version, so the charge is the same on every replica whatever
        // each has collected.
        let mut settle = |entries: &mut BTreeMap<Vec<u8>, KvEntry>,
                          key: Vec<u8>,
                          entry: Option<KvEntry>|
         -> Result<(), ViewBuildError> {
            if let Some(entry) = entry
                && !entries.contains_key(&key)
            {
                budget.charge(1, key.len() + entry.value.len())?;
                entries.insert(key, entry);
            }
            Ok(())
        };
        for touch in historical_touches(&request.operation, r) {
            // Physical versions are not charged to the replicated budget.
            // How many obsolete versions of a key are still on disk is a
            // local matter: garbage collection runs at its own pace on
            // each replica, so charging them made the budget, and the
            // durable rejection that follows it, depend on local cleanup
            // progress. Two replicas holding the same logical state at
            // the same compaction floor could then disagree about the
            // same chosen command, one executing it and one recording a
            // rejection. The selection below is charged instead, and it
            // is the same everywhere.
            //
            // Each key's version at R comes from the key index and the
            // event row it names (task-d105), not from a scan of every
            // version on disk.
            let (lower, upper) = match &touch {
                Touch::Exact(k) => (k.clone(), Bound::Included(k.as_slice())),
                Touch::Interval(lo, hi) => (lo.clone(), Bound::Excluded(hi.as_slice())),
            };
            let page = match &touch {
                Touch::Interval(lo, hi) => {
                    let range = KeyRange::interval(lo.clone(), hi.clone());
                    paged
                        .get(&(Some(r), range.clone()))
                        .map(|&keep| (range, keep))
                }
                Touch::Exact(_) => None,
            };
            let Some((range, keep)) = page else {
                // Each version is read as it is settled, so the budget
                // stops the read, not only what it keeps.
                kv_versions_at(gated, namespace, &lower, upper, r, |key, chosen| {
                    settle(&mut entries, key, chosen)?;
                    Ok(true)
                })?;
                continue;
            };
            // A paged read keeps its page's keys and counts the rest
            // without keeping or charging them (#390); a key another
            // range already kept is its own as well, charged once.
            let mut kept: u32 = 0;
            let mut count: u64 = 0;
            let mut rest: Option<Vec<u8>> = None;
            kv_versions_at(gated, namespace, &lower, upper, r, |key, chosen| {
                if chosen.is_none() {
                    return Ok(true);
                }
                count += 1;
                if rest.is_none() {
                    if kept < keep {
                        settle(&mut entries, key, chosen)?;
                        kept += 1;
                    } else {
                        rest = Some(key);
                    }
                }
                Ok(true)
            })?;
            if let Some(rest) = rest {
                windows.insert(
                    (Some(r), range.clone()),
                    RangeWindow {
                        revision: Some(r),
                        range,
                        rest,
                        count,
                    },
                );
            }
        }
        read_view.historical.push(HistoricalView {
            revision: r,
            entries,
        });
    }
    read_view.windows = windows.into_values().collect();
    Ok(read_view)
}

/// Hand each key of `namespace` in `[lower, upper)` with what it holds at
/// `at` to `each`, in key order, through the published key index and the
/// view's own event rows above it (task-d105). A view with no gate reads
/// every event row.
fn kv_versions_at<V: OrderedRead>(
    gated: &GatedView<V>,
    namespace: NamespaceId,
    lower: &[u8],
    upper: Bound<&[u8]>,
    at: KvRevision,
    each: impl FnMut(Vec<u8>, Option<KvEntry>) -> Result<bool, ViewBuildError>,
) -> Result<(), ViewBuildError> {
    match gated.gate() {
        Some(gate) => crate::kv_index::versions_at(
            || gate.kv_index(),
            gated.view(),
            namespace,
            lower,
            upper,
            at,
            each,
        ),
        None => {
            let empty = crate::kv_index::KvIndex::default();
            crate::kv_index::versions_at(|| &empty, gated.view(), namespace, lower, upper, at, each)
        }
    }
}

/// The ranges of `op` that read revision `r`.
fn historical_touches(op: &CanonicalOperation, r: KvRevision) -> Vec<Touch> {
    fn of_range(range: &RangeOp) -> Touch {
        match &range.range.range_end {
            None => Touch::Exact(range.range.key.clone()),
            Some(end) => Touch::Interval(range.range.key.clone(), end.clone()),
        }
    }
    let mut out = Vec::new();
    match op {
        CanonicalOperation::Range(range) if range.revision == Some(r) => out.push(of_range(range)),
        CanonicalOperation::Txn(t) => {
            for b in t.success.iter().chain(&t.failure) {
                if let BranchOp::Range(range) = b
                    && range.revision == Some(r)
                {
                    out.push(of_range(range));
                }
            }
        }
        _ => {}
    }
    out
}

/// One bounded page of current entries in `namespace` over `[lower, upper)`
/// (`upper` `None` for an open end), in either direction, resuming after an
/// exclusive cursor. Owned rows; never a live iterator.
pub fn scan_current_page<V: OrderedRead>(
    view: &V,
    namespace: &NamespaceId,
    lower: &[u8],
    upper: Option<&[u8]>,
    direction: Direction,
    resume_after: Option<&[u8]>,
    max_rows: u32,
) -> Result<CurrentPage, EngineError> {
    let upper_bound = match upper {
        Some(u) => Bound::Excluded(codecs::current_key(namespace, u)),
        None => {
            // End of this namespace: the next namespace prefix.
            let mut next = namespace.0;
            let mut carry = true;
            for b in next.iter_mut().rev() {
                if carry {
                    let (v, c) = b.overflowing_add(1);
                    *b = v;
                    carry = c;
                }
            }
            if carry {
                Bound::Unbounded
            } else {
                Bound::Excluded(next.to_vec())
            }
        }
    };
    let request = ScanRequest {
        lower: Bound::Included(codecs::current_key(namespace, lower)),
        upper: upper_bound,
        direction,
        resume_after: resume_after.map(|k| codecs::current_key(namespace, k)),
        max_rows: NonZeroU32::new(max_rows.max(1)).expect("nonzero"),
        max_bytes: NonZeroU32::new(8 * 1024 * 1024).expect("nonzero"),
    };
    let page = view.scan_page(Collection::KvCurrentV1.id(), &request)?;
    let mut rows = Vec::with_capacity(page.rows.len());
    for row in page.rows {
        let decoded = ordered_key::decode_current(&row.key)
            .map_err(|_| EngineError::new(ErrorClass::Corrupt, "kv_current key"))?;
        rows.push((decoded.key, codecs::decode_current(&row.value)?));
    }
    Ok((rows, page.exhausted))
}

/// One stored event with the namespace it was written in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredEvent {
    /// Namespace of the key.
    pub namespace: NamespaceId,
    /// The event.
    pub event: KvEvent,
}

/// The complete event set of one revision, in ordinal order. `None` when
/// the revision produced no events (or was never applied).
pub fn events_at<V: OrderedRead>(
    view: &V,
    revision: KvRevision,
) -> Result<Option<Vec<KvEvent>>, EngineError> {
    Ok(stored_events_at(view, revision)?
        .map(|events| events.into_iter().map(|e| e.event).collect()))
}

/// [`events_at`] keeping each event's namespace, for consumers that filter
/// by namespace (watch replay must not relabel a batch with the watch's
/// namespace: a revision may carry keys of several namespaces).
pub fn stored_events_at<V: OrderedRead>(
    view: &V,
    revision: KvRevision,
) -> Result<Option<Vec<StoredEvent>>, EngineError> {
    let request = ScanRequest {
        lower: Bound::Included(codecs::event_key(revision, 0)),
        upper: Bound::Included(codecs::event_key(revision, u32::MAX)),
        direction: Direction::Forward,
        resume_after: None,
        max_rows: NonZeroU32::new(u32::MAX).expect("nonzero"),
        max_bytes: NonZeroU32::new(u32::MAX).expect("nonzero"),
    };
    let page = view.scan_page(Collection::EventsV1.id(), &request)?;
    if page.rows.is_empty() {
        return Ok(None);
    }
    let mut events = Vec::with_capacity(page.rows.len());
    for (expected, row) in page.rows.iter().enumerate() {
        let (rev, ordinal) = codecs::decode_event_key(&row.key)?;
        if rev != revision || ordinal as usize != expected {
            return Err(EngineError::new(
                ErrorClass::Corrupt,
                "event ordinals not contiguous",
            ));
        }
        let record = codecs::decode_event(&row.value)?;
        events.push(StoredEvent {
            namespace: record.namespace,
            event: KvEvent {
                kind: record.kind,
                key: record.key,
                entry: record.entry,
                prev: record.prev,
            },
        });
    }
    Ok(Some(events))
}
