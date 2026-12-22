//! Sealed capabilities: values that can only be constructed by the code that
//! validated the evidence behind them (design Sections 3, 9.3, 18.1).
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::{
    Ballot, ClusterId, ConfigurationEpoch, DomainId, ExecutionPosition, KvRevision, PrincipalId,
    SessionId, TrustRuleId,
};
use serde::{Deserialize, Serialize};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// Evidence presented to [`EstablishedResult::establish`]. Constructing this
/// struct is not establishment; the learning predicate (task-24/task-28)
/// assembles it from durable, quorum-checked state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EstablishmentEvidence {
    /// Command established.
    pub command: CommandId,
    /// Epoch and ballot the learning evidence belongs to.
    pub epoch: ConfigurationEpoch,
    /// Ballot.
    pub ballot: Ballot,
    /// Execution position assigned.
    pub position: ExecutionPosition,
    /// Every predecessor the command's closure depends on, all executed.
    pub closed_predecessors: Vec<CommandId>,
    /// Digest of the exact result.
    pub result_digest: Digest32,
    /// KV revision produced, if any.
    pub revision: Option<KvRevision>,
    /// Whether the learning path was the fast path (measurement only).
    pub fast_path: bool,
}

/// Why evidence was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EstablishError {
    /// Ballot epoch differs from the stated epoch.
    EpochMismatch,
    /// Predecessor list contains the command itself or duplicates.
    InconsistentClosure,
    /// Position zero is never an established command.
    ZeroPosition,
}

impl EstablishError {
    /// Stable description.
    pub const fn as_str(self) -> &'static str {
        match self {
            EstablishError::EpochMismatch => "ballot epoch differs from the stated epoch",
            EstablishError::InconsistentClosure => "closure lists the command itself or duplicates",
            EstablishError::ZeroPosition => "position zero is never established",
        }
    }
}

/// A result whose command, order, authorization and digest were established
/// by the learning predicate. Fields are private; the only constructor is
/// [`EstablishedResult::establish`]. Deserialization decodes an untrusted
/// [`EstablishedRecord`] and re-runs the structural checks, so bytes cannot
/// produce a value `establish` would have refused.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize))]
#[derive(Debug, PartialEq, Eq)]
pub struct EstablishedResult {
    command: CommandId,
    epoch: ConfigurationEpoch,
    ballot: Ballot,
    position: ExecutionPosition,
    result_digest: Digest32,
    revision: Option<KvRevision>,
    fast_path: bool,
}

/// Written out, and not derived, so that Verus can see that the copy keeps
/// what the original was sealed with.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Clone for EstablishedResult {
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == *self))]
    fn clone(&self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        EstablishedResult {
            command: self.command,
            epoch: self.epoch,
            ballot: self.ballot,
            position: self.position,
            result_digest: self.result_digest,
            revision: self.revision,
            fast_path: self.fast_path,
        }
    }
}

/// The serialized shape of an [`EstablishedResult`]: plain data with no
/// establishment meaning. It is what storage or the wire carries; turning it
/// back into a capability goes through [`EstablishedResult::restore`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EstablishedRecord {
    /// Established command.
    pub command: CommandId,
    /// Epoch.
    pub epoch: ConfigurationEpoch,
    /// Ballot.
    pub ballot: Ballot,
    /// Execution position.
    pub position: ExecutionPosition,
    /// Result digest.
    pub result_digest: Digest32,
    /// KV revision, if any.
    pub revision: Option<KvRevision>,
    /// Fast-path marker.
    pub fast_path: bool,
}

impl<'de> Deserialize<'de> for EstablishedResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let record = EstablishedRecord::deserialize(deserializer)?;
        EstablishedResult::restore(record).map_err(|e| serde::de::Error::custom(e.as_str()))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EstablishedResult {
    /// Structural validation of evidence. This binds the fields; it does not
    /// prove the quorum predicate, which is the caller's obligation.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            match r {
                Ok(result) => result@ == claimed(evidence)
                    && refusal(claimed(evidence)) is None
                    && closes(evidence.command, evidence.closed_predecessors@),
                Err(EstablishError::InconsistentClosure) => refusal(claimed(evidence)) is None
                    && !closes(evidence.command, evidence.closed_predecessors@),
                Err(error) => refusal(claimed(evidence)) == Some(error),
            },
    ))]
    pub fn establish(evidence: EstablishmentEvidence) -> Result<Self, EstablishError> {
        if evidence.ballot.epoch != evidence.epoch {
            return Err(EstablishError::EpochMismatch);
        }
        if evidence.position == ExecutionPosition::ZERO {
            return Err(EstablishError::ZeroPosition);
        }
        let mut seen = alloc::collections::BTreeSet::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == evidence.closed_predecessors@,
                refusal(claimed(evidence)) is None,
                btree_set_inv(&seen),
                forall|p: CommandId| #[trigger] seen@.contains(&p)
                    <==> evidence.closed_predecessors@.take(iter.index()).contains(p),
                closes(evidence.command, evidence.closed_predecessors@.take(iter.index())),
        ))]
        for p in &evidence.closed_predecessors {
            #[cfg(verus_keep_ghost)]
            proof! {
                next_predecessor(evidence.command, evidence.closed_predecessors@, iter.index());
            }
            if *p == evidence.command || !seen.insert(p) {
                return Err(EstablishError::InconsistentClosure);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let all = evidence.closed_predecessors@;
            assert(all.take(all.len() as int) =~= all);
        }
        Ok(EstablishedResult {
            command: evidence.command,
            epoch: evidence.epoch,
            ballot: evidence.ballot,
            position: evidence.position,
            result_digest: evidence.result_digest,
            revision: evidence.revision,
            fast_path: evidence.fast_path,
        })
    }

    /// Rebuild a capability from its serialized record, re-checking the
    /// structural invariants `establish` enforces (epoch consistency and a
    /// nonzero position). The closure was validated when the record was
    /// produced and is not carried.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            match r {
                Ok(result) => result@ == record && refusal(record) is None,
                Err(error) => refusal(record) == Some(error),
            },
    ))]
    pub fn restore(record: EstablishedRecord) -> Result<Self, EstablishError> {
        if record.ballot.epoch != record.epoch {
            return Err(EstablishError::EpochMismatch);
        }
        if record.position == ExecutionPosition::ZERO {
            return Err(EstablishError::ZeroPosition);
        }
        Ok(EstablishedResult {
            command: record.command,
            epoch: record.epoch,
            ballot: record.ballot,
            position: record.position,
            result_digest: record.result_digest,
            revision: record.revision,
            fast_path: record.fast_path,
        })
    }

    /// The plain record of this capability.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == self@,
            sealed(r),
    ))]
    pub const fn record(&self) -> EstablishedRecord {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        EstablishedRecord {
            command: self.command,
            epoch: self.epoch,
            ballot: self.ballot,
            position: self.position,
            result_digest: self.result_digest,
            revision: self.revision,
            fast_path: self.fast_path,
        }
    }

    /// Established command.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.command))]
    pub const fn command(&self) -> CommandId {
        self.command
    }
    /// Epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.epoch))]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.epoch
    }
    /// Ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.ballot))]
    pub const fn ballot(&self) -> Ballot {
        self.ballot
    }
    /// Execution position.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.position))]
    pub const fn position(&self) -> ExecutionPosition {
        self.position
    }
    /// Result digest.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.result_digest))]
    pub const fn result_digest(&self) -> Digest32 {
        self.result_digest
    }
    /// KV revision, if the command mutated KV.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.revision))]
    pub const fn revision(&self) -> Option<KvRevision> {
        self.revision
    }
    /// Whether the fast path established it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.fast_path))]
    pub const fn fast_path(&self) -> bool {
        self.fast_path
    }
}

/// A result released to the trusted boundary (task-29; design Sections
/// 4.5, 17.4): an established result together with the exact encoded
/// response. It carries no events, credentials or tokens: those await
/// irrevocable application whatever path released the result. A
/// speculative release is produced by the release gate only when the
/// complete learning predicate has determined the command, its closed
/// predecessor order, its authorization and the exact result from durable
/// evidence; a final release follows materialization.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReleasedResult {
    established: EstablishedResult,
    response: Vec<u8>,
    speculative: bool,
    /// The admission digest of the payload the leader decided, for a
    /// command its collector answers on the release alone (task-d100,
    /// step A). Not part of this type's serialized form: it rides a
    /// release frame of its own version, so a version-1 release encodes
    /// as it always has.
    #[cfg_attr(not(verus_keep_ghost), serde(skip))]
    admission: Option<Digest32>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReleasedResult {
    /// Construct at the release gate (learning validation code). The
    /// established result is the sealed evidence; `response` is the exact
    /// encoding the client receives and `speculative` says whether it
    /// precedes materialization.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == (Release { established, response: response@, speculative, admission: None }),
    ))]
    pub const fn from_gate(
        established: EstablishedResult,
        response: Vec<u8>,
        speculative: bool,
    ) -> Self {
        ReleasedResult {
            established,
            response,
            speculative,
            admission: None,
        }
    }

    /// The same release, carrying the admission digest of the payload
    /// the leader decided (task-d100, step A).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == (Release { admission: Some(admission), ..self@ }),
    ))]
    #[must_use]
    pub const fn with_admission(mut self, admission: Digest32) -> Self {
        self.admission = Some(admission);
        self
    }

    /// The admission digest of the decided payload, where the release
    /// carries one (task-d100, step A).
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.admission))]
    pub const fn admission(&self) -> Option<Digest32> {
        self.admission
    }

    /// The established result.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures *r == self@.established))]
    pub const fn established(&self) -> &EstablishedResult {
        &self.established
    }
    /// The exact encoded response.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.response))]
    pub fn response(&self) -> &[u8] {
        &self.response
    }
    /// Whether the release preceded materialization.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.speculative))]
    pub const fn speculative(&self) -> bool {
        self.speculative
    }
}

/// What a receipt authorizes its holder to do.
///
/// A receipt attests an authentication. It does not follow that every
/// authentication may create a session: a collector relaying a client's
/// work under a session the cluster already agreed on is doing
/// something different from a broker asserting that a credential it
/// verified maps to a principal. Collapsing the two would make every
/// principal that can submit an identity issuer.
///
/// So the purpose is part of what the verifier attests, it is checked
/// against the authority of the ingress the receipt arrived on, and it
/// is part of what consensus binds to the command.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AdmissionPurpose {
    /// Submit work under a session that already exists. The session's
    /// own record decides what the work may do; this receipt asserts
    /// only that the caller presenting it is bound to that session.
    Submit,
    /// Establish the session this receipt names, from a credential the
    /// verifier checked against configured trust. Only an ingress with
    /// session-establishment authority may originate one.
    Establish,
}

/// The instant a verified credential stops admitting new work: whole
/// seconds of the issuer's clock, the scale a token's `exp` uses.
///
/// It is an *admission* constraint and never a replica's branch. It is
/// checked once, at the authentication boundary, under that boundary's
/// configured clock-health assumptions; a replica applying the command
/// does not consult a clock, and recovery does not revalidate an
/// already accepted command against today's. A command admitted before
/// the deadline may therefore finish after it, which is correct: what
/// denies execution later is an ordered session retirement or a trust
/// rule revocation at its own position, not the passage of time.
///
/// Distinct from the boundary's own monotonic admission tick, which is
/// not comparable across processes and is not a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CredentialDeadline(pub u64);

/// What every receipt attests, whatever it is for.
///
/// The cluster and domain are the verifier's own, so a receipt minted
/// for one domain cannot admit work in another; the session is what the
/// receipt is about; the generation and ceiling are what the binding or
/// the credential allowed. None of it may be taken from a command
/// payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AttestedAdmission {
    /// Cluster the verifier belongs to.
    pub cluster: ClusterId,
    /// Domain the session lives in.
    pub domain: DomainId,
    /// Session the receipt is about: the one being established, or the
    /// one the caller is already bound to.
    pub session: SessionId,
    /// Rule/issuer generation the admission relied on.
    pub rule_generation: u64,
    /// Ceiling the credential and rule allow; execution can only narrow
    /// it further.
    pub scope_ceiling: u32,
    /// Unique receipt identity (single use).
    pub receipt_id: Digest32,
    /// The boundary's own monotonic tick at admission.
    pub admitted_at_ticks: u64,
}

/// What a verifier attests *in addition* when a credential is to
/// establish the session it names.
///
/// Separate from [`AttestedAdmission`] on purpose, and not a pair of
/// optional fields on it. A submission receipt must not be *able* to
/// carry a principal or a trust rule: if it could, every principal that
/// may submit would be one field away from being an identity issuer,
/// and the check that stops it would be a runtime condition rather than
/// a type.
///
/// Every field is a verified fact. The principal is the configured
/// mapping of the credential that was checked, the trust rule
/// identifies the rule actually used, and the deadline is that
/// credential's own. A replica still rechecks the rule and its
/// generation against current replicated policy before it creates
/// anything: this says who was authenticated, not what exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AttestedEstablishment {
    /// Principal the verified credential maps to under configured trust.
    pub principal: PrincipalId,
    /// The trust rule actually used.
    pub trust_rule: TrustRuleId,
    /// When the verified credential stops admitting new work.
    pub credential_valid_until: CredentialDeadline,
}

/// Everything a verifier attested, as data rather than as a capability.
///
/// The one shape for these facts: it is what a receipt holds, what
/// crosses the wire in a collector's `Submit`, and what the accepted
/// command's durable record binds. A second shape for any of the three
/// would be a second thing to get out of step, and the one that
/// mattered would be whichever the security check happened to read.
///
/// It is ordinary deserializable data, and that is not a weakness: the
/// capability is [`AdmissionReceipt`], which is not deserializable, and
/// decoding facts is exactly what must *not* be enough to produce one.
/// A boundary reconstructs the capability from these facts only after
/// establishing that the ingress they arrived on had the authority they
/// call for.
///
/// Field and variant order are frozen (`spec/wire-v1.md`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AdmissionFacts {
    /// What every receipt attests.
    pub attested: AttestedAdmission,
    /// What was attested in addition to establish a session. Its
    /// presence is what says the purpose is
    /// [`AdmissionPurpose::Establish`]: there is no separate purpose
    /// field to disagree with it.
    pub establishing: Option<AttestedEstablishment>,
}

impl AdmissionFacts {
    /// Byte length of [`AdmissionFacts::canonical_bytes`].
    pub const CANONICAL_LEN: usize = 141;

    /// What these facts authorize.
    pub const fn purpose(&self) -> AdmissionPurpose {
        match self.establishing {
            Some(_) => AdmissionPurpose::Establish,
            None => AdmissionPurpose::Submit,
        }
    }

    /// Fixed 141-byte canonical encoding, frozen (`spec/wire-v1.md`).
    ///
    /// Written out rather than derived from the serialization format
    /// because it is what replicas compare to agree on what a command
    /// is. A digest over an encoder's output would change meaning if
    /// the encoder ever did, and a purpose whose absence is spelled by
    /// an omitted field would hash the same as one spelled by a
    /// zero-filled one. Here the purpose has its own byte, and the
    /// establishment fields are present either way: zero-filled when
    /// there is no establishment, which the purpose byte already
    /// distinguishes from an establishment that happened to be zero.
    pub fn canonical_bytes(&self) -> [u8; Self::CANONICAL_LEN] {
        let mut out = [0u8; Self::CANONICAL_LEN];
        let a = &self.attested;
        out[0..16].copy_from_slice(a.cluster.as_bytes());
        out[16..32].copy_from_slice(a.domain.as_bytes());
        out[32..48].copy_from_slice(a.session.as_bytes());
        out[48..80].copy_from_slice(&a.receipt_id.0);
        out[80..88].copy_from_slice(&a.rule_generation.to_be_bytes());
        out[88..92].copy_from_slice(&a.scope_ceiling.to_be_bytes());
        out[92..100].copy_from_slice(&a.admitted_at_ticks.to_be_bytes());
        if let Some(e) = &self.establishing {
            out[100] = 1;
            out[101..117].copy_from_slice(e.principal.as_bytes());
            out[117..133].copy_from_slice(e.trust_rule.as_bytes());
            out[133..141].copy_from_slice(&e.credential_valid_until.0.to_be_bytes());
        }
        out
    }
}

/// The digest that binds an admission into what a command *is*.
///
/// Deliberately separate from the command identity. Identity is the
/// retry key and the canonical request, so a retry keeps it and a
/// credential rotation does not change it. This is what voters compare
/// to be sure they accepted the same command: two replicas that
/// acknowledge one command under different attested facts would execute
/// it as two different session-creation facts, and the acknowledgement
/// is where that has to be caught -- after it, each replica is simply
/// applying what it agreed to.
///
/// `None` -- a command no verifier admitted, such as the protocol's own
/// internal work -- has its own digest rather than a zero, so "no
/// admission" is a value that must be agreed on too.
///
/// `ack_through` is the other thing a command carries beside its
/// identity: the client's acknowledged floor, which retires invocation
/// identities when the command executes. It is here for exactly the
/// reason the admission is. Two replicas that accepted one command
/// under different acknowledged floors would retire different prefixes
/// of the same client's sequences, and a later invocation would then be
/// `TooOld` on one replica and new work on another. Like the admission
/// it is not identity -- a retry acknowledging the same floor is the
/// same command -- and like the admission it has to be agreed before
/// anyone acts on it.
pub fn admission_digest(facts: Option<&AdmissionFacts>, ack_through: u64) -> Digest32 {
    let ack = ack_through.to_be_bytes();
    match facts {
        Some(f) => HashDomain::AdmissionReceipt.digest(&[&f.canonical_bytes(), &ack]),
        None => HashDomain::AdmissionReceipt.digest(&[&[], &ack]),
    }
}

/// Canonical trusted admission receipt (design Section 9.3): identity and
/// relevant claims verified outside replicated execution, never a raw token.
/// Only a verifier at the trusted boundary constructs it, through
/// [`AdmissionReceipt::submitting`] or [`AdmissionReceipt::establishing`]
/// with a [`VerifierToken`]. It is deliberately not deserializable: a
/// receipt is minted per admission by the verifier and never restored
/// from bytes.
///
/// # What it is evidence of, and what it is not
///
/// It is evidence that a credential was authenticated, under a named
/// trust rule at a named generation, within named limits. It is *not*
/// evidence that the session exists, that session creation committed,
/// or that an operation is still authorized. Those remain the
/// replicated state machine's to decide at the command's own position:
/// current rules, the consumption state of this receipt, the session's
/// own record and its retirement all outrank anything attested here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AdmissionReceipt {
    facts: AdmissionFacts,
}

/// Proof that a verifier ran. It has no public constructor other than
/// [`VerifierToken::for_boundary`], which only the verifier boundary crates
/// may call: `cargo xtask check-deps` scans every non-test crate for the
/// constructor and rejects any crate outside the reviewed allow list, so a
/// state machine or storage crate cannot label unverified input as admitted.
#[derive(Debug)]
pub struct VerifierToken(());

impl VerifierToken {
    /// Mint a token. Callable only by boundary code that just verified
    /// external credentials; the dependency-policy check enforces the
    /// allow list of crates that may contain this call.
    pub const fn for_boundary() -> Self {
        VerifierToken(())
    }
}

impl AdmissionReceipt {
    /// Mint a receipt for work under a session that already exists.
    ///
    /// It attests only that the caller presenting it is bound to that
    /// session at that generation and ceiling. What the work may do is
    /// the session record's answer at the command's position, not this
    /// receipt's.
    pub const fn submitting(_token: VerifierToken, attested: AttestedAdmission) -> Self {
        AdmissionReceipt {
            facts: AdmissionFacts {
                attested,
                establishing: None,
            },
        }
    }

    /// Mint a receipt for establishing the session it names.
    ///
    /// Only a verifier with session-establishment authority calls this,
    /// and only from a credential it checked against configured trust.
    /// The replica still decides whether the session exists.
    pub const fn establishing(
        _token: VerifierToken,
        attested: AttestedAdmission,
        establishing: AttestedEstablishment,
    ) -> Self {
        AdmissionReceipt {
            facts: AdmissionFacts {
                attested,
                establishing: Some(establishing),
            },
        }
    }

    /// Mint a receipt from facts an authorized ingress vouched for.
    ///
    /// The one way a receipt is reconstructed from data, and the reason
    /// it takes a [`VerifierToken`]: decoding the facts is not proof of
    /// where they came from, so only a boundary that has established
    /// the ingress's authority may call this.
    pub const fn attesting(_token: VerifierToken, facts: AdmissionFacts) -> Self {
        AdmissionReceipt { facts }
    }

    /// Everything attested, as data.
    pub const fn facts(&self) -> AdmissionFacts {
        self.facts
    }

    /// What this receipt authorizes.
    pub const fn purpose(&self) -> AdmissionPurpose {
        self.facts.purpose()
    }

    /// Everything every receipt attests.
    pub const fn attested(&self) -> AttestedAdmission {
        self.facts.attested
    }

    /// What was attested for establishing a session, where that is what
    /// this receipt is for.
    pub const fn establishment(&self) -> Option<AttestedEstablishment> {
        self.facts.establishing
    }

    /// Cluster the verifier belongs to.
    pub const fn cluster(&self) -> ClusterId {
        self.facts.attested.cluster
    }
    /// Domain the session lives in.
    pub const fn domain(&self) -> DomainId {
        self.facts.attested.domain
    }

    /// Session.
    pub const fn session(&self) -> SessionId {
        self.facts.attested.session
    }
    /// Rule/issuer generation the admission relied on.
    pub const fn rule_generation(&self) -> u64 {
        self.facts.attested.rule_generation
    }
    /// Scope ceiling; policy at execution can only narrow it.
    pub const fn scope_ceiling(&self) -> u32 {
        self.facts.attested.scope_ceiling
    }
    /// Unique receipt identity (single use).
    pub const fn receipt_id(&self) -> Digest32 {
        self.facts.attested.receipt_id
    }
    /// Admission tick.
    pub const fn admitted_at_ticks(&self) -> u64 {
        self.facts.attested.admitted_at_ticks
    }
}
