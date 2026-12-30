//! Source-required protocol rows of `protocol_v1` (design Sections 5.2,
//! 17.1): the promise record of an epoch. Values are `StoreEnvelopeV1`
//! payloads; keys are epoch-prefixed so an epoch's rows are contiguous.

use alloc::vec::Vec;

use coord_core::capability::{AdmissionFacts, admission_digest};
use coord_core::effect::StoreUpdate;
use coord_store_api::engine::{EngineError, ErrorClass};
use coord_store_api::envelope::StoreEnvelopeV1;
use coord_store_api::registry::Collection;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ConfigurationEpoch};
use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::CommandRecord;
use crate::recovery::SyncDecision;
use serde::{Deserialize, Serialize};

/// Record kind of the promise row.
pub const PROMISE_KIND: u16 = 0x0001;
/// Record kind of a command dependency row.
pub const DEPENDENCY_KIND: u16 = 0x0002;
/// Key tag of the promise row within an epoch.
const PROMISE_TAG: u8 = 0x00;
/// Key tag of command dependency rows within an epoch.
pub const DEPENDENCY_TAG: u8 = 0x01;
/// Record kind of a leader proposal row.
pub const PROPOSAL_KIND: u16 = 0x0003;
/// Key tag of leader proposal rows within an epoch.
pub const PROPOSAL_TAG: u8 = 0x02;
/// Record kind of a payload row in `payload_v1`.
pub const PAYLOAD_KIND: u16 = 0x0001;
/// Record kind of a bound Sync selection row.
pub const SYNC_KIND: u16 = 0x0004;
/// Key tag of Sync rows within an epoch.
pub const SYNC_TAG: u8 = 0x03;
/// Record kind of the old-configuration seal row (task-55).
pub const SEAL_KIND: u16 = 0x0005;
/// Key tag of the seal row within an epoch.
///
/// After the Sync tag on purpose: trimming surveys an epoch's rows up to
/// and excluding this tag, so a seal is outside every trim step's range
/// by construction rather than by a rule someone has to remember.
pub const SEAL_TAG: u8 = 0x04;

/// The durable promise of one replica in one epoch: the highest ballot it
/// promised (no lower ballot is voted after it) and the ballot it last
/// synchronized (`cballot`, the source of state it reports in recovery).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PromiseRecordV1 {
    /// Highest promised ballot.
    pub promised: Ballot,
    /// Highest synchronized ballot.
    pub synced: Ballot,
}

/// The update that writes a row, which fits its envelope.
///
/// A row that doesn't is refused as it is encoded. No machine makes one:
/// a payload is at most the largest request with its admission, a
/// dependency or a proposal row names no more commands than a table and a
/// selection hold, and a promise is of one size
/// (`the_largest_rows_fit_their_envelopes`). Were one made all the same,
/// the replica could neither write it nor go on without it, so it stops.
///
/// # Panics
///
/// If the row doesn't fit.
pub(crate) fn fitting(update: Result<StoreUpdate, EngineError>) -> StoreUpdate {
    update.expect("a row over its bound")
}

/// `protocol_v1` key of the epoch's promise row.
pub fn promise_key(epoch: ConfigurationEpoch) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.push(PROMISE_TAG);
    out
}

/// Encode the promise row.
pub fn encode_promise(record: &PromiseRecordV1) -> Result<Vec<u8>, EngineError> {
    envelope(PROMISE_KIND, record, "promise encode")
}

/// Decode the promise row.
pub fn decode_promise(bytes: &[u8]) -> Result<PromiseRecordV1, EngineError> {
    let env = StoreEnvelopeV1::decode(bytes)?;
    if env.record_kind != PROMISE_KIND || env.schema_version != 1 {
        return Err(EngineError::new(ErrorClass::Corrupt, "promise record"));
    }
    let (record, rest): (PromiseRecordV1, &[u8]) = postcard::take_from_bytes(&env.payload)
        .map_err(|_| EngineError::new(ErrorClass::Corrupt, "promise record"))?;
    if !rest.is_empty() {
        return Err(EngineError::new(ErrorClass::Corrupt, "promise record"));
    }
    Ok(record)
}

/// The update writing the epoch's promise row.
pub fn promise_update(
    epoch: ConfigurationEpoch,
    record: &PromiseRecordV1,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: promise_key(epoch),
        value: Some(encode_promise(record)?),
    })
}

/// `protocol_v1` key of a command's dependency row in an epoch.
pub fn dependency_key(epoch: ConfigurationEpoch, command: &CommandId) -> Vec<u8> {
    let mut out = Vec::with_capacity(41);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.push(DEPENDENCY_TAG);
    out.extend_from_slice(command.as_bytes());
    out
}

/// Encode a command's required dependency state (phase, dependencies,
/// payload binding and path evidence).
pub fn encode_dependency(record: &CommandRecord) -> Result<Vec<u8>, EngineError> {
    envelope(DEPENDENCY_KIND, record, "dependency encode")
}

/// Decode a dependency row.
pub fn decode_dependency(bytes: &[u8]) -> Result<CommandRecord, EngineError> {
    let env = StoreEnvelopeV1::decode(bytes)?;
    if env.record_kind != DEPENDENCY_KIND || env.schema_version != 1 {
        return Err(EngineError::new(ErrorClass::Corrupt, "dependency record"));
    }
    let (record, rest): (CommandRecord, &[u8]) = postcard::take_from_bytes(&env.payload)
        .map_err(|_| EngineError::new(ErrorClass::Corrupt, "dependency record"))?;
    if !rest.is_empty() {
        return Err(EngineError::new(ErrorClass::Corrupt, "dependency record"));
    }
    Ok(record)
}

/// The update persisting a command's dependency row.
pub fn dependency_update(
    epoch: ConfigurationEpoch,
    command: &CommandId,
    record: &CommandRecord,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: dependency_key(epoch, command),
        value: Some(encode_dependency(record)?),
    })
}

/// The update deleting a command's dependency row in an epoch
/// (task-d08): a command pulled from a peer without the peer's decided
/// record goes to history, and the record this replica had of it must
/// not come back after a restart to be reported as that decision.
pub fn dependency_delete(epoch: ConfigurationEpoch, command: &CommandId) -> StoreUpdate {
    StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: dependency_key(epoch, command),
        value: None,
    }
}

/// The immutable canonical command in `payload_v1`, keyed by command
/// identity: retry key, canonical logical bytes (rehashed on read), and
/// the admission the command was accepted under.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PayloadRecordV1 {
    /// Stable invocation identity.
    pub retry_key: RetryKey,
    /// Canonical `LogicalRequest` encoding.
    #[serde(with = "coord_core::byte_string")]
    pub logical: Vec<u8>,
    /// What the admitting verifier attested, as part of what this
    /// command durably *is*.
    ///
    /// Travelling beside the payload is not enough. Execution reads the
    /// principal, the trust rule and the ceiling from here, so a
    /// command whose admission were merely ambient would mean different
    /// things to a replica that executed it now, a replica that
    /// recovered its payload from a peer, and a replica that replayed
    /// it from the journal. Recording it with the payload is what makes
    /// those the same command.
    ///
    /// A fresh receipt presented on a retry does not replace it: the
    /// record is written once, when the command is first accepted, and
    /// a later presentation that disagrees is a conflict rather than an
    /// update.
    ///
    /// `None` only for a record written before this field existed, and
    /// for the protocol's own internal commands, which no verifier
    /// admitted.
    #[serde(default)]
    pub admission: Option<AdmissionFacts>,
    /// The client's acknowledged floor, as the accepted request carried
    /// it: the highest sequence of this client instance whose result it
    /// has received. Executing the command retires the invocation
    /// identities at or below it, which is what lets the client's
    /// outstanding window move forward.
    ///
    /// It is recorded here for the same reason the admission is. The
    /// floor a command retires is state, so a replica that recovered
    /// this payload from a peer and a replica that replayed it from the
    /// journal must retire the same prefix as the replica that executed
    /// it first. Carried beside the payload rather than in it, two
    /// replicas could retire different prefixes of one client's
    /// sequences and then disagree about whether a later invocation is
    /// new work or already retired.
    ///
    /// Zero -- acknowledging nothing -- for a client that has completed
    /// nothing, for the protocol's own internal commands, and for a
    /// record written before this field existed.
    #[serde(default)]
    pub ack_through: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PayloadRecordV1 {
    /// The digest that binds this command's admission into what the
    /// command is.
    ///
    /// Distinct from the command identity, deliberately. Identity is
    /// the retry key and the canonical request, so a retry keeps it and
    /// a credential rotation does not change it. This is what replicas
    /// compare to be sure they accepted the *same* command, and it is
    /// what a payload transfer is checked against.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == crate::trusted::admitted_under(self.admission, self.ack_through),
    ))]
    pub fn admission_digest(&self) -> Digest32 {
        admission_digest(self.admission.as_ref(), self.ack_through)
    }
}

/// `payload_v1` key: the command identity.
pub fn payload_key(command: &CommandId) -> Vec<u8> {
    command.as_bytes().to_vec()
}

/// `StoreEnvelopeV1 { record_kind, schema_version, payload }` with
/// `value` as its payload, in one allocation
/// ([`StoreEnvelopeV1::encode_value`]). The bytes are the envelope's
/// (`envelope_is_the_envelopes_encoding`).
fn envelope_at<T: Serialize>(
    kind: u16,
    schema_version: u16,
    value: &T,
    what: &'static str,
) -> Result<Vec<u8>, EngineError> {
    StoreEnvelopeV1::encode_value(kind, schema_version, value, what)
}

pub(crate) fn envelope<T: Serialize>(
    kind: u16,
    value: &T,
    what: &'static str,
) -> Result<Vec<u8>, EngineError> {
    envelope_at(kind, 1, value, what)
}

/// Open an envelope of `kind`, returning its schema version and payload.
/// The payload layout of a schema version is fixed once written, so a
/// reader decides by version which decoder to run rather than guessing.
fn open(kind: u16, bytes: &[u8], what: &'static str) -> Result<(u16, Vec<u8>), EngineError> {
    let env = StoreEnvelopeV1::decode(bytes)?;
    if env.record_kind != kind {
        return Err(EngineError::new(ErrorClass::Corrupt, what));
    }
    Ok((env.schema_version, env.payload))
}

fn decode_exact<T: for<'de> Deserialize<'de>>(
    payload: &[u8],
    what: &'static str,
) -> Result<T, EngineError> {
    let (value, rest): (T, &[u8]) = postcard::take_from_bytes(payload)
        .map_err(|_| EngineError::new(ErrorClass::Corrupt, what))?;
    if !rest.is_empty() {
        return Err(EngineError::new(ErrorClass::Corrupt, what));
    }
    Ok(value)
}

pub(crate) fn unwrap<T: for<'de> Deserialize<'de>>(
    kind: u16,
    bytes: &[u8],
    what: &'static str,
) -> Result<T, EngineError> {
    let (version, payload) = open(kind, bytes, what)?;
    if version != 1 {
        return Err(EngineError::new(ErrorClass::Corrupt, what));
    }
    decode_exact(&payload, what)
}

/// Encode a payload row.
pub fn encode_payload(record: &PayloadRecordV1) -> Result<Vec<u8>, EngineError> {
    envelope(PAYLOAD_KIND, record, "payload encode")
}

/// Decode a payload row.
pub fn decode_payload(bytes: &[u8]) -> Result<PayloadRecordV1, EngineError> {
    unwrap(PAYLOAD_KIND, bytes, "payload record")
}

/// The update persisting a command's payload.
pub fn payload_update(
    command: &CommandId,
    record: &PayloadRecordV1,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::PayloadV1.id(),
        key: payload_key(command),
        value: Some(encode_payload(record)?),
    })
}

/// The update deleting a command's payload row (task-d24): a record a
/// Sync released goes with its payload, so the replica is as if it never
/// held the command, and a later proposal of it fetches the payload as
/// any missing one is fetched, before and after a restart.
pub fn payload_delete(command: &CommandId) -> StoreUpdate {
    StoreUpdate {
        collection: Collection::PayloadV1.id(),
        key: payload_key(command),
        value: None,
    }
}

/// The deletion of `command`'s payload row, for every batch that writes
/// the dependency row of a nothing (task-d121). A nothing has no payload,
/// and the record under facts it replaced below COMMIT may have left its
/// payload row on disk. Every such batch carries the deletion, not only
/// the first: that batch can fail, and the one that writes the row again
/// (a Sync's installation resumed, a stale record's, a carried one's)
/// left the payload row beside the nothing, which a restart recovers
/// (#327 review). The leader's batches carry it too: a voter that took a
/// nothing as a follower and won keeps its record (#327 review, A1).
/// Deleting a row that is not there changes nothing.
pub fn nothing_purge(command: &CommandId, record: &CommandRecord) -> Option<StoreUpdate> {
    record.is_nothing().then(|| payload_delete(command))
}

/// The leader's recoverable proposal state for a command.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProposalRecordV1 {
    /// Ballot the proposal was made under.
    pub ballot: Ballot,
    /// Leader sequence number.
    pub seqnum: u64,
    /// Ordered dependencies.
    pub deps: Vec<CommandId>,
    /// Dependency-path evidence.
    pub path: Digest32,
}

/// `protocol_v1` key of a command's proposal row in an epoch.
pub fn proposal_key(epoch: ConfigurationEpoch, command: &CommandId) -> Vec<u8> {
    let mut out = Vec::with_capacity(41);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.push(PROPOSAL_TAG);
    out.extend_from_slice(command.as_bytes());
    out
}

/// Encode a proposal row.
pub fn encode_proposal(record: &ProposalRecordV1) -> Result<Vec<u8>, EngineError> {
    envelope(PROPOSAL_KIND, record, "proposal encode")
}

/// Decode a proposal row.
pub fn decode_proposal(bytes: &[u8]) -> Result<ProposalRecordV1, EngineError> {
    unwrap(PROPOSAL_KIND, bytes, "proposal record")
}

/// The update persisting a leader proposal.
pub fn proposal_update(
    epoch: ConfigurationEpoch,
    command: &CommandId,
    record: &ProposalRecordV1,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: proposal_key(epoch, command),
        value: Some(encode_proposal(record)?),
    })
}

/// The Sync result a candidate selected for a ballot, bound durably before
/// publication (Section 4.9): after a crash it is reused, never reselected.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncRecordV1 {
    /// The selection.
    pub decision: SyncDecision,
}

/// `protocol_v1` key of the Sync row of a ballot in an epoch.
pub fn sync_key(epoch: ConfigurationEpoch, ballot: &Ballot) -> Vec<u8> {
    let mut out = Vec::with_capacity(33);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.push(SYNC_TAG);
    out.extend_from_slice(&ballot.number.to_be_bytes());
    out.extend_from_slice(ballot.leader.as_bytes());
    out
}

/// Schema version of the Sync row. Version 1 carried no path evidence in
/// its entries; version 2 (task-28) added the combined digest, the
/// per-key digests and the leader sequence number they were synchronized
/// at; version 3 (task-d14) adds the admission digest each entry was
/// accepted under; version 4 (task-d121) adds the store of each voter the
/// selection counted; version 5 (task-d121, C2) adds the re-proposals
/// carried as nothing.
pub const SYNC_SCHEMA_VERSION: u16 = 5;

/// A version 4 Sync row's selection: version 5's without the nothing
/// re-proposals (task-d121, C2).
#[derive(Deserialize)]
struct SyncDecisionV4 {
    ballot: Ballot,
    source_ballot: Ballot,
    entries: alloc::collections::BTreeMap<coord_types::CommandId, crate::recovery::SyncEntry>,
    reproposed: alloc::collections::BTreeSet<coord_types::CommandId>,
    counted:
        alloc::collections::BTreeMap<coord_types::ids::ReplicaId, crate::recovery::CountedStore>,
}

#[derive(Deserialize)]
struct SyncRecordV4 {
    decision: SyncDecisionV4,
}

/// A version 3 Sync row's selection: version 4's without the counted
/// stores (task-d121).
#[derive(Deserialize)]
struct SyncDecisionV3 {
    ballot: Ballot,
    source_ballot: Ballot,
    entries: alloc::collections::BTreeMap<coord_types::CommandId, crate::recovery::SyncEntry>,
    reproposed: alloc::collections::BTreeSet<coord_types::CommandId>,
}

#[derive(Deserialize)]
struct SyncRecordV3 {
    decision: SyncDecisionV3,
}

/// The durable seal of one replica on one configuration (design
/// Section 10.3.2).
///
/// Written once, never rewritten and never removed. While it is there
/// this replica admits no ordinary voting transition of that
/// configuration under any ballot: not a promise for a higher ballot,
/// not a vote, not an adoption. Terminal recovery of what the
/// configuration already did stays possible -- that is the point of
/// sealing rather than shutting down -- and it is the only thing that
/// does.
///
/// `at` is the ballot this replica had promised when it sealed. It is
/// evidence for the report, never an authorization: a seal fences every
/// ballot of the configuration, including ones nobody has proposed yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SealRecordV1 {
    /// The transition this replica sealed for.
    pub transition: crate::handoff::Transition,
    /// The ballot promised when the seal was written.
    pub at: Ballot,
}

/// `protocol_v1` key of the seal row of an epoch.
pub fn seal_key(epoch: ConfigurationEpoch) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.push(SEAL_TAG);
    out
}

/// Encode the seal row.
pub fn encode_seal(record: &SealRecordV1) -> Result<Vec<u8>, EngineError> {
    envelope(SEAL_KIND, record, "seal encode")
}

/// Decode the seal row.
pub fn decode_seal(bytes: &[u8]) -> Result<SealRecordV1, EngineError> {
    unwrap(SEAL_KIND, bytes, "seal record")
}

/// The update writing this replica's seal.
pub fn seal_update(
    epoch: ConfigurationEpoch,
    record: &SealRecordV1,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: seal_key(epoch),
        value: Some(encode_seal(record)?),
    })
}

/// Encode a Sync row.
pub fn encode_sync(record: &SyncRecordV1) -> Result<Vec<u8>, EngineError> {
    envelope_at(SYNC_KIND, SYNC_SCHEMA_VERSION, record, "sync encode")
}

/// Decode a Sync row.
///
/// The current layout and versions 4 and 3 are read. A row of a version before 3
/// names no admission facts, and reading it as a selection without them
/// would let the replica install and execute its entries under whichever
/// facts it happens to hold, which is the divergence version 3 exists to
/// prevent (task-d14). It is refused as corrupt, loudly, and the store has
/// to be started fresh.
///
/// A version 4 row is read with no nothing re-proposals (task-d121, C2):
/// none was decided before version 5.
///
/// A version 3 row is read with no counted stores (task-d121): what it
/// selected is whole, and the stores only teach the voter that installs
/// it, which learns them from the next Sync instead.
pub fn decode_sync(bytes: &[u8]) -> Result<SyncRecordV1, EngineError> {
    let (version, payload) = open(SYNC_KIND, bytes, "sync record")?;
    match version {
        SYNC_SCHEMA_VERSION => decode_exact(&payload, "sync record"),
        4 => {
            let SyncRecordV4 { decision } = decode_exact(&payload, "sync record")?;
            Ok(SyncRecordV1 {
                decision: SyncDecision {
                    ballot: decision.ballot,
                    source_ballot: decision.source_ballot,
                    entries: decision.entries,
                    reproposed: decision.reproposed,
                    counted: decision.counted,
                    nothing: alloc::collections::BTreeSet::new(),
                },
            })
        }
        3 => {
            let SyncRecordV3 { decision } = decode_exact(&payload, "sync record")?;
            Ok(SyncRecordV1 {
                decision: SyncDecision {
                    ballot: decision.ballot,
                    source_ballot: decision.source_ballot,
                    entries: decision.entries,
                    reproposed: decision.reproposed,
                    counted: alloc::collections::BTreeMap::new(),
                    nothing: alloc::collections::BTreeSet::new(),
                },
            })
        }
        1 | 2 => Err(EngineError::new(
            ErrorClass::Corrupt,
            "sync record of a layout without admission facts (before task-d14)",
        )),
        _ => Err(EngineError::new(
            ErrorClass::Corrupt,
            "sync record of an unsupported schema version",
        )),
    }
}

/// The update binding `decision`, if its Sync fits both the row it is
/// written in and the frame it is published in (task-d20); otherwise the
/// named refusal, with its size.
///
/// A Sync is written as one row by the candidate and by every voter that
/// installs it, and a write that did not fit ended the process in the
/// middle of an election.
pub fn bounded_sync_update(
    epoch: ConfigurationEpoch,
    decision: &crate::recovery::SyncDecision,
) -> Result<StoreUpdate, crate::recovery::RecoveryError> {
    let frame_limit = coord_types::wire_v1::KindRange::ProtocolEvidence.max_frame_length() as usize;
    let limit = coord_store_api::envelope::MAX_ENVELOPE_PAYLOAD.min(frame_limit);
    let too_large = |bytes: usize| crate::recovery::RecoveryError::SyncTooLarge {
        entries: decision.entries.len(),
        bytes,
        limit,
    };
    // Encoded once (task-d26): the frame is the Sync's tag before these
    // bytes, and the row's payload is these bytes, a record of one field
    // encoding as that field. Encoding the message and the record apart
    // held two copies of the largest structure an election builds beside
    // their two encodings.
    let body = postcard::to_allocvec(decision).map_err(|_| too_large(usize::MAX))?;
    let frame = sync_frame_overhead(decision.ballot) + body.len();
    if frame > frame_limit {
        return Err(too_large(frame));
    }
    // A row that does not fit is reported with the row's own size, not
    // the frame's that fitted.
    let row = body.len();
    let value = StoreEnvelopeV1 {
        record_kind: SYNC_KIND,
        schema_version: SYNC_SCHEMA_VERSION,
        payload: body,
    }
    .encode()
    .map_err(|_| too_large(row))?;
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: sync_key(epoch, &decision.ballot),
        value: Some(value),
    })
}

/// The bytes a Sync frame carries before its selection's encoding.
fn sync_frame_overhead(ballot: Ballot) -> usize {
    let empty = crate::recovery::SyncDecision {
        ballot,
        source_ballot: ballot,
        entries: alloc::collections::BTreeMap::new(),
        reproposed: alloc::collections::BTreeSet::new(),
        counted: Default::default(),
        nothing: Default::default(),
    };
    let body = postcard::to_allocvec(&empty).map_or(0, |b| b.len());
    crate::messages::ProtocolMessage::Sync(empty).encode().len() - body
}

/// The update persisting a bound Sync selection.
pub fn sync_update(
    epoch: ConfigurationEpoch,
    record: &SyncRecordV1,
) -> Result<StoreUpdate, EngineError> {
    Ok(StoreUpdate {
        collection: Collection::ProtocolV1.id(),
        key: sync_key(epoch, &record.decision.ballot),
        value: Some(encode_sync(record)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recovery::MAX_REPORT_ENTRIES;
    use coord_core::capability::{AttestedAdmission, AttestedEstablishment, CredentialDeadline};
    use coord_store_api::envelope::MAX_ENVELOPE_PAYLOAD;
    use coord_types::ids::{
        ClientInstanceId, ClusterId, DomainId, KvRevision, LeaseId, NamespaceId, PrincipalId,
        ReplicaId, ReplicaIncarnation, RequestSequence, SessionId, StoreInstanceId, TrustRuleId,
    };
    use coord_types::logical_v1::{
        BranchOp, CanonicalOperation, KeyRange, LogicalRequest, PutOp, RangeOp, TxnOp, limits,
    };

    fn retry_key(seq: u64) -> RetryKey {
        RetryKey {
            cluster_id: ClusterId([1; 16]),
            domain_id: DomainId([2; 16]),
            session_id: SessionId([3; 16]),
            client_instance_id: ClientInstanceId([4; 16]),
            request_sequence: RequestSequence::new(seq).unwrap(),
        }
    }

    /// Lengths either side of each varint width a byte string's length
    /// takes, and the bench's request size.
    const LENGTHS: [usize; 9] = [0, 1, 127, 128, 2500, 16_383, 16_384, 70_000, 2_097_151];

    fn payload(len: usize) -> PayloadRecordV1 {
        PayloadRecordV1 {
            retry_key: retry_key(len as u64 + 1),
            logical: (0..len).map(|i| (i % 251) as u8).collect(),
            admission: None,
            ack_through: len as u64,
        }
    }

    /// The payload record as it was before its logical bytes were a byte
    /// string: a `Vec<u8>` serde takes as a sequence.
    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct PayloadAsItWas {
        retry_key: RetryKey,
        logical: Vec<u8>,
        #[serde(default)]
        admission: Option<AdmissionFacts>,
        #[serde(default)]
        ack_through: u64,
    }

    impl From<&PayloadRecordV1> for PayloadAsItWas {
        fn from(p: &PayloadRecordV1) -> Self {
            PayloadAsItWas {
                retry_key: p.retry_key,
                logical: p.logical.clone(),
                admission: p.admission,
                ack_through: p.ack_through,
            }
        }
    }

    /// What `envelope_at` replaced: the value encoded on its own, then
    /// the envelope around it.
    fn as_it_was<T: Serialize>(kind: u16, schema_version: u16, value: &T) -> Vec<u8> {
        StoreEnvelopeV1 {
            record_kind: kind,
            schema_version,
            payload: postcard::to_allocvec(value).unwrap(),
        }
        .encode()
        .unwrap()
    }

    #[test]
    fn a_byte_string_is_encoded_as_the_sequence_was() {
        for len in LENGTHS {
            let record = payload(len);
            let before = PayloadAsItWas::from(&record);
            let bytes = postcard::to_allocvec(&record).unwrap();
            assert_eq!(bytes, postcard::to_allocvec(&before).unwrap(), "{len}");
            // A row written before reads as it did, and one written now
            // reads with the record as it was.
            assert_eq!(
                postcard::from_bytes::<PayloadRecordV1>(&bytes).unwrap(),
                record
            );
            assert_eq!(
                postcard::from_bytes::<PayloadAsItWas>(&bytes).unwrap(),
                before
            );
            // A format without byte strings (JSON, a sequence of numbers)
            // reads the field as it always did.
            if len <= 2500 {
                let json = serde_json::to_string(&before).unwrap();
                assert_eq!(serde_json::to_string(&record).unwrap(), json);
                assert_eq!(
                    serde_json::from_str::<PayloadRecordV1>(&json).unwrap(),
                    record
                );
            }
        }
        // The length is still checked against the bytes there are.
        let mut short = postcard::to_allocvec(&payload(2500)).unwrap();
        short.truncate(short.len() - 9);
        assert!(postcard::from_bytes::<PayloadRecordV1>(&short).is_err());
    }

    #[test]
    fn envelope_is_the_envelopes_encoding() {
        for len in LENGTHS {
            let record = payload(len);
            let row = encode_payload(&record).unwrap();
            assert_eq!(row, as_it_was(PAYLOAD_KIND, 1, &record), "{len}");
            assert_eq!(decode_payload(&row).unwrap(), record);
        }
        let ballot = Ballot {
            epoch: ConfigurationEpoch::new(7).unwrap(),
            number: 300,
            leader: ReplicaId([9; 16]),
        };
        let promise = PromiseRecordV1 {
            promised: ballot,
            synced: ballot,
        };
        assert_eq!(
            encode_promise(&promise).unwrap(),
            as_it_was(PROMISE_KIND, 1, &promise)
        );
        assert_eq!(
            decode_promise(&encode_promise(&promise).unwrap()).unwrap(),
            promise
        );
        for deps in [0, 1, 200] {
            let proposal = ProposalRecordV1 {
                ballot,
                seqnum: 1 << 40,
                deps: (0..deps)
                    .map(|i| CommandId::from_canonical(&retry_key(i + 1), &[i as u8]))
                    .collect(),
                path: Digest32([3; 32]),
            };
            assert_eq!(
                encode_proposal(&proposal).unwrap(),
                as_it_was(PROPOSAL_KIND, 1, &proposal)
            );
        }
        // An envelope over the limit is refused as it was.
        let over = PayloadRecordV1 {
            logical: alloc::vec![0; MAX_ENVELOPE_PAYLOAD],
            ..payload(0)
        };
        let refused = encode_payload(&over).unwrap_err();
        assert_eq!(refused.class, ErrorClass::Limit);
        assert!(
            StoreEnvelopeV1 {
                record_kind: PAYLOAD_KIND,
                schema_version: 1,
                payload: postcard::to_allocvec(&over).unwrap(),
            }
            .encode()
            .is_err()
        );
    }

    /// Every field, key and table of a row the updates write, and what a
    /// reader refuses. The proofs take rows as they are given (task-d143):
    /// that a proposal, a seal and a Sync come back as they were written
    /// is this test's to show.
    #[test]
    fn a_proposal_a_seal_and_a_sync_come_back_as_they_were_written() {
        let epoch = ConfigurationEpoch::new(7).unwrap();
        let ballot = |number, leader| Ballot {
            epoch,
            number,
            leader: ReplicaId([leader; 16]),
        };
        let command = |i| CommandId::from_canonical(&retry_key(i), &[]);
        // An epoch's rows: the epoch, the row's tag, and what names the row
        // among those of its tag.
        let keyed = |tag: u8, rest: &[&[u8]]| {
            let mut key = alloc::vec![0, 0, 0, 0, 0, 0, 0, 7, tag];
            rest.iter().for_each(|part| key.extend_from_slice(part));
            key
        };
        // The value under a key of `protocol_v1`.
        let written = |update: StoreUpdate, key: Vec<u8>| {
            assert_eq!(update.collection, Collection::ProtocolV1.id());
            assert_eq!(update.key, key);
            update.value.expect("a row")
        };
        let corrupt = |refused: EngineError| assert_eq!(refused.class, ErrorClass::Corrupt);
        // A row of another kind or version, or with bytes after its record.
        let altered = |row: &[u8], alter: fn(&mut StoreEnvelopeV1)| {
            let mut envelope = StoreEnvelopeV1::decode(row).unwrap();
            alter(&mut envelope);
            envelope.encode().unwrap()
        };
        let alterations: [fn(&mut StoreEnvelopeV1); 3] = [
            |row| row.record_kind = PAYLOAD_KIND,
            |row| row.schema_version = SYNC_SCHEMA_VERSION + 1,
            |row| row.payload.push(0),
        ];

        let proposal = ProposalRecordV1 {
            ballot: ballot(3, 9),
            seqnum: 11,
            deps: alloc::vec![command(2), command(1)],
            path: Digest32([5; 32]),
        };
        let row = written(
            proposal_update(epoch, &command(4), &proposal).unwrap(),
            keyed(PROPOSAL_TAG, &[command(4).as_bytes()]),
        );
        assert_eq!(decode_proposal(&row).unwrap(), proposal);
        for alter in alterations {
            corrupt(decode_proposal(&altered(&row, alter)).unwrap_err());
        }

        let seal = SealRecordV1 {
            transition: crate::handoff::Transition {
                from: epoch,
                to: ConfigurationEpoch::new(8).unwrap(),
                subject: Digest32([6; 32]),
            },
            at: ballot(4, 8),
        };
        let row = written(seal_update(epoch, &seal).unwrap(), keyed(SEAL_TAG, &[]));
        assert_eq!(decode_seal(&row).unwrap(), seal);
        for alter in alterations {
            corrupt(decode_seal(&altered(&row, alter)).unwrap_err());
        }

        let entry = |i, phase, admission| crate::recovery::SyncEntry {
            command: command(i),
            phase,
            deps: alloc::vec![command(i + 1)],
            path: Digest32([7; 32]),
            paths: alloc::vec![(alloc::vec![1, 2], Digest32([8; 32]))],
            seqnum: i,
            admission,
        };
        let accepted = entry(5, crate::phase::Phase::Accept, None);
        let committed = entry(6, crate::phase::Phase::Commit, Some(Digest32([9; 32])));
        let sync = SyncRecordV1 {
            decision: SyncDecision {
                ballot: ballot(0x0102, 3),
                source_ballot: ballot(2, 1),
                entries: [accepted, committed].map(|e| (e.command, e)).into(),
                reproposed: [command(8), command(9)].into(),
                counted: [(
                    ReplicaId([3; 16]),
                    crate::recovery::CountedStore {
                        incarnation: ReplicaIncarnation::new(2).unwrap(),
                        store: StoreInstanceId([4; 16]),
                    },
                )]
                .into(),
                nothing: [command(9)].into(),
            },
        };
        let update = sync_update(epoch, &sync).unwrap();
        // What a candidate binds is the same row.
        assert_eq!(bounded_sync_update(epoch, &sync.decision).unwrap(), update);
        let row = written(
            update,
            keyed(SYNC_TAG, &[&[0, 0, 0, 0, 0, 0, 1, 2], &[3; 16]]),
        );
        assert_eq!(decode_sync(&row).unwrap(), sync);
        for alter in alterations {
            corrupt(decode_sync(&altered(&row, alter)).unwrap_err());
        }
    }

    /// Transactions of as many operations as one may have, whose keys,
    /// values and range ends come to exactly the most a request may carry.
    /// Their lengths take as many bytes as they can: two for a key of 128
    /// bytes or more, three for a value of 16,384 or more.
    fn largest_requests() -> [LogicalRequest; 2] {
        const WORK: usize = limits::MAX_TXN_WORK;
        const EACH: usize = limits::MAX_REQUEST_BYTES / WORK;
        let key = |at: usize, len: usize, last: u8| {
            let mut key = alloc::vec![0xff; len];
            key[0] = at as u8;
            key[len - 1] = last;
            key
        };
        // The keys take the room of one value.
        let puts = (0..WORK).map(|at| {
            BranchOp::Put(PutOp {
                key: key(at, 128, 0),
                value: alloc::vec![7; if at < WORK - 2 { EACH } else { EACH / 2 }],
                lease: Some(LeaseId([9; 16])),
                prev_kv: true,
            })
        });
        let ranges = (0..WORK).map(|at| {
            BranchOp::Range(RangeOp {
                range: KeyRange::interval(key(at, EACH / 2, 0), key(at, EACH / 2, 1)),
                revision: Some(KvRevision::new(u64::MAX >> 1).unwrap()),
                limit: limits::MAX_PAGE_LIMIT,
                keys_only: true,
                count_only: true,
            })
        });
        [puts.collect(), ranges.collect()].map(|success| {
            let txn = TxnOp {
                compares: Vec::new(),
                success,
                failure: Vec::new(),
            };
            LogicalRequest::new(NamespaceId([5; 16]), CanonicalOperation::Txn(txn))
        })
    }

    /// What [`fitting`] rests on. A payload row holds a request of
    /// as many bytes and operations as one may have, under every fact an
    /// admission can attest. The rows that name commands hold ten times as
    /// many as a selection may carry, and so more than a table and a
    /// selection hold together.
    #[test]
    fn the_largest_rows_fit_their_envelopes() {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let command = CommandId::from_canonical(&retry_key(1), &[1]);
        let admission = AdmissionFacts {
            attested: AttestedAdmission {
                cluster: ClusterId([1; 16]),
                domain: DomainId([2; 16]),
                session: SessionId([3; 16]),
                rule_generation: u64::MAX,
                scope_ceiling: u32::MAX,
                receipt_id: Digest32([4; 32]),
                admitted_at_ticks: u64::MAX,
            },
            establishing: Some(AttestedEstablishment {
                principal: PrincipalId([5; 16]),
                trust_rule: TrustRuleId([6; 16]),
                credential_valid_until: CredentialDeadline(u64::MAX),
            }),
        };
        let mut beyond = Vec::new();
        for request in largest_requests() {
            assert_eq!(request.cost(), Ok(limits::MAX_REQUEST_BYTES));
            let logical = request.canonical_bytes().unwrap();
            // What the encoding adds to the bytes that the cost counts.
            beyond.push(logical.len() - limits::MAX_REQUEST_BYTES);
            let record = PayloadRecordV1 {
                retry_key: retry_key(u64::MAX >> 1),
                logical,
                admission: Some(admission),
                ack_through: u64::MAX,
            };
            fitting(payload_update(&command, &record));
            // Alone in a row of the frame log (TIP-0003).
            let alone = crate::frames::rows::EntriesRowV1 {
                before: Digest32([9; 32]),
                accepted: Some(Ballot {
                    epoch: ConfigurationEpoch::MAX,
                    number: u64::MAX,
                    leader: ReplicaId([7; 16]),
                }),
                entries: alloc::vec![crate::frames::wire::LogEntry::Command(record)],
            };
            let after = coord_types::ids::ExecutionPosition::ZERO;
            fitting(crate::frames::rows::entries_update(epoch, after, &alone));
        }
        assert_eq!(beyond, [3_092, 2_582]);

        let deps: Vec<CommandId> = (0..10 * MAX_REPORT_ENTRIES)
            .map(|i| CommandId::from_canonical(&retry_key(i as u64 + 1), &[]))
            .collect();
        let ballot = Ballot {
            epoch,
            number: u64::MAX,
            leader: ReplicaId([7; 16]),
        };
        let path = Digest32([8; 32]);
        let key = crate::leader::CONSERVATIVE_KEY.to_vec();
        let record = CommandRecord {
            phase: crate::phase::Phase::Executed,
            deps: deps.clone(),
            keys: alloc::vec![key.clone()],
            payload: Some(path),
            paths: alloc::vec![(key, path)],
            synced_seq: Some(u64::MAX),
            path,
        };
        fitting(dependency_update(epoch, &command, &record));
        let proposal = ProposalRecordV1 {
            ballot,
            seqnum: u64::MAX,
            deps,
            path,
        };
        fitting(proposal_update(epoch, &command, &proposal));
        let promise = PromiseRecordV1 {
            promised: ballot,
            synced: ballot,
        };
        fitting(promise_update(epoch, &promise));
    }

    /// A payload past the bound is not written cut short: the update isn't
    /// made at all.
    #[test]
    #[should_panic(expected = "a row over its bound")]
    fn a_row_that_does_not_fit_stops_the_replica() {
        let command = CommandId::from_canonical(&retry_key(1), &[1]);
        fitting(payload_update(&command, &payload(MAX_ENVELOPE_PAYLOAD)));
    }
}
