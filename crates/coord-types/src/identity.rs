//! Stable invocation identity and domain-separated digests (design Sections
//! 4.4 and 10.5.1).
//!
//! ```text
//! retry_key  = (cluster_id, domain_id, session_id, client_instance_id, request_sequence)
//! command_id = H(protocol_domain, retry_key, canonical_operation)
//! ```
//!
//! Tokens, endpoint generations, membership epochs, ballots, connection and
//! stream identifiers are [`AdmissionContext`], never part of the hash, so a
//! retry after any of them changes keeps the same identity. A different
//! canonical payload under the same retry key is a
//! [`IdentityError::RequestIdentityConflict`].
use core::fmt;

use blake3::hazmat::{ContextKey, HasherExt as _};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::error::{IdentityError, ValidationError};
use crate::ids::{
    Ballot, ClientInstanceId, ClusterId, ConfigurationEpoch, DomainId, EndpointGeneration, LeaseId,
    RequestSequence, SessionId,
};
use crate::logical_v1::LogicalRequest;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use crate::laws::group_bytes;

} // verus!
/// A 32-byte BLAKE3 output.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Digest32(pub [u8; 32]);

#[cfg(verus_keep_ghost)]
crate::verus_serde!(Digest32);

impl fmt::Debug for Digest32 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Digest32(")?;
        for b in &self.0 {
            write!(f, "{b:02x}")?;
        }
        f.write_str(")")
    }
}

/// Hash domains. Each purpose uses a distinct BLAKE3 derive-key context, so
/// a command identity can never collide with a checkpoint root or result
/// digest even for identical input bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HashDomain {
    /// Command identity: retry key plus canonical logical request.
    CommandId,
    /// Digest of an established command result.
    CommandResult,
    /// Digest of a persisted batch (journal record) and its guard context.
    JournalBatch,
    /// Root of a `SharedCheckpointV1` canonical traversal.
    SharedCheckpointRoot,
    /// Root of a `LocalRecoveryCheckpointV1`.
    LocalCheckpointRoot,
    /// Digest of one encoded `SharedCheckpointV1` chunk (task-49).
    SharedCheckpointChunk,
    /// Chain digest of a finalized frame (task-o01).
    FinalizedFrame,
    /// One-time grant/code commitments stored in `auth_grant_v1`.
    AuthGrantCommitment,
    /// Dependency-path chain digests of per-key conflict logs (task-21).
    DependencyPath,
    /// Admission receipt identities minted at the trusted boundary (task-33).
    AdmissionReceipt,
    /// Hidden private TTL binding identities of Kine writes, derived by the
    /// trusted collector from the stable retry key (task-46; Section 6.6).
    KineBinding,
    /// Certificate hash of a `GroupConfigurationV1` record (task-m01).
    ConfigurationRecord,
    /// Message an old quorum or the genesis admin signs to activate a
    /// configuration (task-m01).
    ConfigurationActivation,
    /// Message the voters sign to bind a ballot's leader and fast set
    /// (task-m01).
    ConfigurationBallot,
    /// Message a voter signs to attest an endpoint or observer catalog
    /// (task-m01).
    ConfigurationCatalog,
    /// Identity of a permission rule derived from what it permits, so a
    /// rule a domain's genesis grants is the same row on every replica
    /// (task-j09).
    PolicyRuleIdentity,
    /// The subject of a checkpoint floor: what every signer of a
    /// quorum-certified floor must have agreed on exactly (task-53).
    CheckpointFloorSubject,
    /// The terminal root of a membership handoff: the whole of what a
    /// successor inherits (task-56).
    HandoffTerminalRoot,
    /// The closure evidence a terminal certificate binds: the
    /// source-defined selection over the reports at the seal cut
    /// (task-56).
    HandoffClosure,
    /// Root of a backup manifest: which snapshot was taken, from which
    /// cluster and domain, at which boundary and when (task-59).
    BackupManifest,
    /// The subject of an operator's fencing attestation: the cluster
    /// being abandoned, the cluster replacing it and the backup the
    /// restore is from (task-59).
    FencingAttestation,
    /// The admission a command decided as nothing holds in place of
    /// attested facts (task-d121). No admission receipt is under this
    /// domain, so no presentation can equal it.
    DecidedNothing,
    /// Chain digest of a domain's frame log at a position (TIP-0003, rule 1).
    FrameLog,
    /// Digest of a block, or of the index, of a segment of executed
    /// history (task-d117).
    HistorySegment,
}

/// What BLAKE3 makes of each of [`HashDomain::context`]'s strings.
mod keys {
    use blake3::hazmat::ContextKey;

    const fn hex(digits: &[u8; 64]) -> ContextKey {
        const fn value(digit: u8) -> u8 {
            match digit {
                b'0'..=b'9' => digit - b'0',
                b'a'..=b'f' => digit - b'a' + 10,
                _ => panic!("not a digit"),
            }
        }
        let mut key = [0; 32];
        let mut at = 0;
        while at < key.len() {
            key[at] = value(digits[2 * at]) << 4 | value(digits[2 * at + 1]);
            at += 1;
        }
        key
    }

    pub(super) static COMMAND_ID: ContextKey =
        hex(b"67ae643723bd4fdd8c52158be859331deff04f564b8f0eff587881489e4e85c6");
    pub(super) static COMMAND_RESULT: ContextKey =
        hex(b"8795f38765f67b49694740f289d1ebf7835a517cf2b494d47398e285e6e4ca85");
    pub(super) static JOURNAL_BATCH: ContextKey =
        hex(b"b19349a57e616f4b375dc10d6f5fee9221d86b7e13275b4a277b6a41ddc7272d");
    pub(super) static SHARED_CHECKPOINT_ROOT: ContextKey =
        hex(b"e5561ac87e6d2edc93514b37e1195beca65e338c82e3c02321908f16699d3f78");
    pub(super) static LOCAL_CHECKPOINT_ROOT: ContextKey =
        hex(b"ac221b6c8340c416e87179cc7a02882f1064eee1538d3a09543d862aabe8dedd");
    pub(super) static SHARED_CHECKPOINT_CHUNK: ContextKey =
        hex(b"25ec387114f8582164dfa4d21ee57e45c6a15f140b153199634b0a6511b67832");
    pub(super) static FINALIZED_FRAME: ContextKey =
        hex(b"d9864a68d3ad7fd74fddf902a5b2273b09aab142d41f20a3d077458762959449");
    pub(super) static AUTH_GRANT_COMMITMENT: ContextKey =
        hex(b"71db1593ac509e9e262fa27d48f3a4be61f360c0dcceedf53d00012f3313d323");
    pub(super) static DEPENDENCY_PATH: ContextKey =
        hex(b"f6a7ad92a8d28478a337ac180bfd9af0f0aa6f9a68e55c54b10d237db2fb1caf");
    pub(super) static ADMISSION_RECEIPT: ContextKey =
        hex(b"50a74645c56f907ac2222f454cb2f3e22fa3f2a464722dec86881f2c38eaec20");
    pub(super) static KINE_BINDING: ContextKey =
        hex(b"6ef33df5fa5aeee7bd6d3b8f63420c49b55084716ab4126dd42513721dffc622");
    pub(super) static CONFIGURATION_RECORD: ContextKey =
        hex(b"ecc4b0ca210654dba67d577aa61203dd4e96b75e0df8109970ebd33262f35755");
    pub(super) static POLICY_RULE_IDENTITY: ContextKey =
        hex(b"6e66a9b94301733b67d61f976707265c6ce1aa2cc1d4929ed765b59f2debb652");
    pub(super) static CHECKPOINT_FLOOR_SUBJECT: ContextKey =
        hex(b"16b2e9c1faa54c1656fd00d2d0758064e0c939308b85d343304a3172b0b88ed2");
    pub(super) static HANDOFF_TERMINAL_ROOT: ContextKey =
        hex(b"1b98ce87e4d50abf5b5dc7aa6e29ab5950381c0e07c7e8882f755b0bd5fe7e54");
    pub(super) static HANDOFF_CLOSURE: ContextKey =
        hex(b"eaabe4a139d77c74770fd8f694eb95ea55edfd936dd1f8afb824f96936031b93");
    pub(super) static BACKUP_MANIFEST: ContextKey =
        hex(b"4f8b198b20f87aacba14074a6cbb65e411434079f139935f4c80ed393f0b993b");
    pub(super) static FENCING_ATTESTATION: ContextKey =
        hex(b"e3850f4c898361a2021b55584253b1152d09afcbedbe9dccfb9d67f3efdb98f7");
    pub(super) static CONFIGURATION_ACTIVATION: ContextKey =
        hex(b"7ac408489ed8f3787692b50d59e43a135c1e7323c18d38f545ac9bdf2385d45c");
    pub(super) static CONFIGURATION_BALLOT: ContextKey =
        hex(b"616605874a77052c1989c165d84c90fb98ac8aac489a06663950bcd6047392a1");
    pub(super) static CONFIGURATION_CATALOG: ContextKey =
        hex(b"a87e4d13003077f99b39e4c4d6d01d20799e137c63c2fec675e3e142a7171b5b");
    pub(super) static DECIDED_NOTHING: ContextKey =
        hex(b"b7a094a01c353324fe692458c8a3e25b22797611d9c8cea221a53445c7cf2edd");
    pub(super) static FRAME_LOG: ContextKey =
        hex(b"05752a36024d73685e6f88b26c1c284dc7b3a650762265f2baecda598b41ab03");
    pub(super) static HISTORY_SEGMENT: ContextKey =
        hex(b"27110fabea9280fa6163438b4ba0e12e13a8a45b80ae394bbf5db6ff2ca05df7");
}

impl HashDomain {
    /// The derive-key context string. These strings are frozen.
    pub const fn context(self) -> &'static str {
        match self {
            HashDomain::CommandId => "tuplesky coord.v1 2026-09 command-id",
            HashDomain::CommandResult => "tuplesky coord.v1 2026-09 command-result",
            HashDomain::JournalBatch => "tuplesky coord.v1 2026-09 journal-batch",
            HashDomain::SharedCheckpointRoot => "tuplesky coord.v1 2026-09 shared-checkpoint-root",
            HashDomain::LocalCheckpointRoot => "tuplesky coord.v1 2026-09 local-checkpoint-root",
            HashDomain::SharedCheckpointChunk => {
                "tuplesky coord.v1 2026-09 shared-checkpoint-chunk"
            }
            HashDomain::FinalizedFrame => "tuplesky coord.v1 2026-09 finalized-frame",
            HashDomain::AuthGrantCommitment => "tuplesky coord.v1 2026-09 auth-grant-commitment",
            HashDomain::DependencyPath => "tuplesky coord.v1 2026-09 dependency-path",
            HashDomain::AdmissionReceipt => "tuplesky coord.v1 2026-09 admission-receipt",
            HashDomain::KineBinding => "tuplesky coord.v1 2026-09 kine-binding",
            HashDomain::ConfigurationRecord => "tuplesky coord.v1 2026-09 configuration-record",
            HashDomain::PolicyRuleIdentity => "tuplesky coord.v1 2026-09 policy-rule-identity",
            HashDomain::CheckpointFloorSubject => {
                "tuplesky coord.v1 2026-09 checkpoint-floor-subject"
            }
            HashDomain::HandoffTerminalRoot => "tuplesky coord.v1 2026-09 handoff-terminal-root",
            HashDomain::HandoffClosure => "tuplesky coord.v1 2026-09 handoff-closure",
            HashDomain::BackupManifest => "tuplesky coord.v1 2026-09 backup-manifest",
            HashDomain::FencingAttestation => "tuplesky coord.v1 2026-09 fencing-attestation",
            HashDomain::ConfigurationActivation => {
                "tuplesky coord.v1 2026-09 configuration-activation"
            }
            HashDomain::ConfigurationBallot => "tuplesky coord.v1 2026-09 configuration-ballot",
            HashDomain::ConfigurationCatalog => "tuplesky coord.v1 2026-09 configuration-catalog",
            HashDomain::DecidedNothing => "tuplesky coord.v1 2026-11 decided-nothing",
            HashDomain::FrameLog => "tuplesky coord.v1 2026-12 frame-log",
            HashDomain::HistorySegment => "tuplesky coord.v1 2026-12 history-segment",
        }
    }

    /// BLAKE3's key for [`HashDomain::context`]. Making it hashes the context, which
    /// takes as long as a short input does, and the contexts are frozen.
    fn context_key(self) -> &'static ContextKey {
        match self {
            HashDomain::CommandId => &keys::COMMAND_ID,
            HashDomain::CommandResult => &keys::COMMAND_RESULT,
            HashDomain::JournalBatch => &keys::JOURNAL_BATCH,
            HashDomain::SharedCheckpointRoot => &keys::SHARED_CHECKPOINT_ROOT,
            HashDomain::LocalCheckpointRoot => &keys::LOCAL_CHECKPOINT_ROOT,
            HashDomain::SharedCheckpointChunk => &keys::SHARED_CHECKPOINT_CHUNK,
            HashDomain::FinalizedFrame => &keys::FINALIZED_FRAME,
            HashDomain::AuthGrantCommitment => &keys::AUTH_GRANT_COMMITMENT,
            HashDomain::DependencyPath => &keys::DEPENDENCY_PATH,
            HashDomain::AdmissionReceipt => &keys::ADMISSION_RECEIPT,
            HashDomain::KineBinding => &keys::KINE_BINDING,
            HashDomain::ConfigurationRecord => &keys::CONFIGURATION_RECORD,
            HashDomain::PolicyRuleIdentity => &keys::POLICY_RULE_IDENTITY,
            HashDomain::CheckpointFloorSubject => &keys::CHECKPOINT_FLOOR_SUBJECT,
            HashDomain::HandoffTerminalRoot => &keys::HANDOFF_TERMINAL_ROOT,
            HashDomain::HandoffClosure => &keys::HANDOFF_CLOSURE,
            HashDomain::BackupManifest => &keys::BACKUP_MANIFEST,
            HashDomain::FencingAttestation => &keys::FENCING_ATTESTATION,
            HashDomain::ConfigurationActivation => &keys::CONFIGURATION_ACTIVATION,
            HashDomain::ConfigurationBallot => &keys::CONFIGURATION_BALLOT,
            HashDomain::ConfigurationCatalog => &keys::CONFIGURATION_CATALOG,
            HashDomain::DecidedNothing => &keys::DECIDED_NOTHING,
            HashDomain::FrameLog => &keys::FRAME_LOG,
            HashDomain::HistorySegment => &keys::HISTORY_SEGMENT,
        }
    }

    /// Hash length-prefixed parts under this domain. Length prefixes keep
    /// `["ab","c"]` and `["a","bc"]` distinct.
    pub fn digest(self, parts: &[&[u8]]) -> Digest32 {
        debug_assert_eq!(
            *self.context_key(),
            blake3::hazmat::hash_derive_key_context(self.context())
        );
        let mut hasher = blake3::Hasher::new_from_context_key(self.context_key());
        for part in parts {
            hasher.update(&(part.len() as u64).to_be_bytes());
            hasher.update(part);
        }
        Digest32(*hasher.finalize().as_bytes())
    }
}

/// The stable retry key of one client invocation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetryKey {
    /// Cluster/restore identity.
    pub cluster_id: ClusterId,
    /// Domain.
    pub domain_id: DomainId,
    /// Replicated session.
    pub session_id: SessionId,
    /// Client process instance.
    pub client_instance_id: ClientInstanceId,
    /// Per-instance request sequence.
    pub request_sequence: RequestSequence,
}

#[cfg(verus_keep_ghost)]
crate::verus_serde!(RetryKey);

impl RetryKey {
    /// Fixed 72-byte canonical encoding: four 16-byte IDs then the big-endian
    /// sequence.
    pub fn canonical_bytes(&self) -> [u8; 72] {
        let mut out = [0u8; 72];
        out[0..16].copy_from_slice(self.cluster_id.as_bytes());
        out[16..32].copy_from_slice(self.domain_id.as_bytes());
        out[32..48].copy_from_slice(self.session_id.as_bytes());
        out[48..64].copy_from_slice(self.client_instance_id.as_bytes());
        out[64..72].copy_from_slice(&self.request_sequence.to_be_bytes());
        out
    }
}

/// Command identity: a domain-separated digest of retry key and canonical
/// logical request.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CommandId(pub Digest32);

#[cfg(verus_keep_ghost)]
crate::verus_serde!(CommandId);

impl fmt::Debug for CommandId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CommandId{:?}", self.0)
    }
}

impl CommandId {
    /// Derive the identity. The request must be valid and canonical.
    pub fn derive(retry_key: &RetryKey, request: &LogicalRequest) -> Result<Self, ValidationError> {
        let payload = request.canonical_bytes()?;
        Ok(Self::from_canonical(retry_key, &payload))
    }

    /// Derive the identity from a request's canonical bytes, already
    /// checked to be canonical (as `RequestV1::logical` checks them): what
    /// [`CommandId::derive`] computes, without encoding the request again.
    pub fn from_canonical(retry_key: &RetryKey, canonical: &[u8]) -> Self {
        CommandId(HashDomain::CommandId.digest(&[&retry_key.canonical_bytes(), canonical]))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandId {
    /// Borrow the raw digest bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures *r == self.0.0))]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0.0
    }
}

/// The hidden private TTL binding identity of a Kine create/update: the
/// first sixteen bytes of the [`HashDomain::KineBinding`] digest of the
/// retry key's canonical bytes. Every invocation therefore names a fresh
/// binding (identities are never reused, Section 6.6), a transport retry
/// of the same invocation reproduces the same one, and the request payload
/// (which carries the binding) never feeds back into its own derivation.
pub fn kine_binding_id(retry_key: &RetryKey) -> LeaseId {
    let digest = HashDomain::KineBinding.digest(&[&retry_key.canonical_bytes()]);
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest.0[..16]);
    LeaseId(out)
}

/// Envelope/admission context that accompanies a request but is **not** part
/// of its identity. Changing any field is a retry of the same request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AdmissionContext {
    /// Membership epoch the collector believed current.
    pub epoch: ConfigurationEpoch,
    /// Ballot the collector targeted, if known.
    pub ballot: Option<Ballot>,
    /// Endpoint/routing generation.
    pub endpoint_generation: EndpointGeneration,
    /// Opaque handle of the admitted credential (never the token itself).
    pub credential_handle: u64,
    /// Transport connection identifier (diagnostic only).
    pub connection_id: u64,
    /// Transport stream identifier (diagnostic only).
    pub stream_id: u64,
}

/// Outcome of presenting a command identity under a retry key that may
/// already be bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityCheck {
    /// First presentation of this retry key: bind it.
    New,
    /// Same identity as previously bound: a retry of the same request.
    Retry,
}

/// The rule of Section 4.4: at most the first payload under a retry key is
/// accepted; a different payload is a conflict.
pub fn check_identity(
    bound: Option<&CommandId>,
    presented: &CommandId,
) -> Result<IdentityCheck, IdentityError> {
    match bound {
        None => Ok(IdentityCheck::New),
        Some(existing) if existing == presented => Ok(IdentityCheck::Retry),
        Some(_) => Err(IdentityError::RequestIdentityConflict),
    }
}

/// Bounded outstanding window for request sequences of one client instance
/// (Section 6.5): requests at or below the retired floor are `TooOld`, and a
/// sequence cannot jump beyond the window above the floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SequenceWindow {
    /// Highest retired sequence; everything at or below is never new work.
    pub floor: RequestSequence,
    /// Maximum number of sequences above the floor that may be outstanding.
    pub width: u32,
}

impl SequenceWindow {
    /// Classify a presented sequence.
    pub fn admit(&self, sequence: RequestSequence) -> Result<(), IdentityError> {
        if sequence <= self.floor {
            return Err(IdentityError::SequenceTooOld);
        }
        let distance = sequence.get() - self.floor.get();
        if distance > u64::from(self.width) {
            return Err(IdentityError::SequenceOutOfWindow);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_context_key_is_its_contexts() {
        use HashDomain::*;
        let all = [
            CommandId,
            CommandResult,
            JournalBatch,
            SharedCheckpointRoot,
            LocalCheckpointRoot,
            SharedCheckpointChunk,
            FinalizedFrame,
            AuthGrantCommitment,
            DependencyPath,
            AdmissionReceipt,
            KineBinding,
            ConfigurationRecord,
            PolicyRuleIdentity,
            CheckpointFloorSubject,
            HandoffTerminalRoot,
            HandoffClosure,
            BackupManifest,
            FencingAttestation,
            ConfigurationActivation,
            ConfigurationBallot,
            ConfigurationCatalog,
            DecidedNothing,
            FrameLog,
            HistorySegment,
        ];
        for domain in all {
            let mut hasher = blake3::Hasher::new_derive_key(domain.context());
            hasher.update(&3u64.to_be_bytes());
            hasher.update(b"abc");
            assert_eq!(domain.digest(&[b"abc"]).0, *hasher.finalize().as_bytes());
        }
    }

    #[test]
    fn sequence_window_rules() {
        let w = SequenceWindow {
            floor: RequestSequence::new(10).unwrap(),
            width: 4,
        };
        assert_eq!(
            w.admit(RequestSequence::new(10).unwrap()),
            Err(IdentityError::SequenceTooOld)
        );
        assert_eq!(
            w.admit(RequestSequence::new(3).unwrap()),
            Err(IdentityError::SequenceTooOld)
        );
        assert_eq!(w.admit(RequestSequence::new(11).unwrap()), Ok(()));
        assert_eq!(w.admit(RequestSequence::new(14).unwrap()), Ok(()));
        assert_eq!(
            w.admit(RequestSequence::new(15).unwrap()),
            Err(IdentityError::SequenceOutOfWindow)
        );
    }

    #[test]
    fn hash_domains_are_separated_and_length_prefixed() {
        let a = HashDomain::CommandId.digest(&[b"ab", b"c"]);
        let b = HashDomain::CommandId.digest(&[b"a", b"bc"]);
        let c = HashDomain::CommandResult.digest(&[b"ab", b"c"]);
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_eq!(a, HashDomain::CommandId.digest(&[b"ab", b"c"]));
    }
}
