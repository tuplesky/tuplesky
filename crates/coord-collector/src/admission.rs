//! The admission interface (design Sections 4.4, 9.3, 19.4): a request
//! enters the trusted boundary only through here. The caller's identity
//! was verified by the session binding of the connection (task-37 binds
//! it to the transport; here it is the [`Caller`] the runtime presents);
//! the request must be canonical, name this cluster and domain and the
//! caller's own session, and stay inside the caller's pending bound. The
//! receipt is minted with the verifier token because this *is* the
//! verifier code; state machines never mint one. Raw tokens never appear.

use std::collections::{BTreeMap, BTreeSet};

use coord_core::capability::{AdmissionReceipt, VerifierToken};
use coord_core::event::AdmittedRequest;
use coord_types::RetryKey;
use coord_types::identity::HashDomain;
use coord_types::ids::{ClusterId, DomainId, SessionId};
use coord_types::wire_v1::{MessageV1, PeerRole, RequestV1};

/// The verified caller of one API connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Caller {
    /// Role bound at negotiation.
    pub role: PeerRole,
    /// Replicated session the connection is bound to.
    pub session: SessionId,
    /// Rule/issuer generation the binding relied on.
    pub rule_generation: u64,
    /// Scope ceiling; execution policy can only narrow it.
    pub scope_ceiling: u32,
}

/// An admitted request and whether this presentation took the session's
/// slot.
///
/// A retry of a request the session still has outstanding is that
/// request again: it neither needs a slot nor takes one, and a refusal
/// of it must not free the slot the original holds.
pub struct Admitted {
    /// What goes to the collector.
    pub request: AdmittedRequest,
    /// Whether this presentation acquired the slot.
    pub reserved: bool,
}

/// Bounds of admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmissionLimits {
    /// Requests one session may have pending at this frontend.
    pub max_pending_per_session: usize,
    /// The largest logical request this frontend admits, as the protocol
    /// counts one ([`coord_types::logical_v1::LogicalRequest::cost`]): the
    /// bytes of the keys, values and range ends it carries. At the
    /// default, the protocol's own bound, no request that validates is
    /// refused for its size.
    pub max_request_bytes: usize,
    /// New requests this frontend admits a second, with a second's worth
    /// as a burst (task-d26); `None` admits at any rate. A retry of a
    /// request still outstanding is not a new one and takes nothing.
    ///
    /// Bounded below the rate at which a voter catching up executes
    /// (task-d25), so that a voter returning behind closes its gap in a
    /// time bounded by the gap: it gains on the domain by the
    /// difference.
    pub max_admitted_per_second: Option<u32>,
}

impl Default for AdmissionLimits {
    fn default() -> Self {
        AdmissionLimits {
            max_pending_per_session: 256,
            max_request_bytes: coord_types::logical_v1::limits::MAX_REQUEST_BYTES,
            max_admitted_per_second: None,
        }
    }
}

/// Why a request was not admitted. Nothing was submitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionRefusal {
    /// Only native clients submit through the frontend; peer and
    /// collector roles have no request path here.
    RoleNotAdmitted(PeerRole),
    /// The request or its logical payload is not canonical.
    Malformed,
    /// The retry key names another cluster.
    WrongCluster,
    /// The retry key names another domain.
    WrongDomain,
    /// The retry key names a session other than the caller's.
    SessionMismatch,
    /// The session is at its pending bound.
    SessionBusy {
        /// Requests pending for the session.
        pending: usize,
    },
    /// New requests are arriving faster than this frontend admits them
    /// (task-d26). Nothing was taken; the same request is admitted once
    /// the rate allows.
    RateLimited {
        /// The bound, in new requests a second.
        per_second: u32,
    },
    /// The request is larger than this frontend admits.
    RequestTooLarge {
        /// What the request costs, as the protocol counts it.
        bytes: usize,
        /// What this frontend admits: `max_request_bytes`.
        limit: usize,
    },
}

/// The admission gate of one frontend for one domain.
#[derive(Debug)]
pub struct Admission {
    cluster: ClusterId,
    domain: DomainId,
    limits: AdmissionLimits,
    /// Unresolved requests per session, by identity. The bound counts
    /// distinct requests, not admissions: a retry of a request that is
    /// still unresolved is the same request, so it takes no second slot
    /// and, since a request is settled once, cannot leak one either.
    pending: BTreeMap<SessionId, BTreeSet<RetryKey>>,
    minted: u64,
    /// Thousandths of an admission available now, and the reading they
    /// were counted at: a token bucket of `max_admitted_per_second`.
    tokens: u64,
    counted_at: Option<crate::clock::MonotonicMillis>,
    refusals: AdmissionRefusals,
}

/// Requests a gate refused, by why, since it started. Cumulative.
///
/// The two `BACKPRESSURE` refusals are apart: a session at its pending
/// bound is the caller's own window, while the admission rate is this
/// frontend's bound on the domain (task-d26). A load generator that sees
/// only the code cannot tell them apart.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AdmissionRefusals {
    /// Refused by the admission rate (`RateLimited`).
    pub rate_limited: u64,
    /// Refused because the session was at its pending bound
    /// (`SessionBusy`).
    pub session_busy: u64,
    /// Refused for any other reason: malformed, too large, or not
    /// admitted here.
    pub other: u64,
    /// Admitted here, then refused `BACKPRESSURE` by the collector's own
    /// bound: the domain's pending commands at this frontend, or the
    /// bytes it still owes its destinations (#228 review). Not the gate's
    /// decision, but the same answer to the caller, so counted beside it.
    pub collection_bound: u64,
}

impl AdmissionRefusals {
    fn count(&mut self, refusal: &AdmissionRefusal) {
        let n = match refusal {
            AdmissionRefusal::RateLimited { .. } => &mut self.rate_limited,
            AdmissionRefusal::SessionBusy { .. } => &mut self.session_busy,
            AdmissionRefusal::RoleNotAdmitted(_)
            | AdmissionRefusal::Malformed
            | AdmissionRefusal::WrongCluster
            | AdmissionRefusal::WrongDomain
            | AdmissionRefusal::SessionMismatch
            | AdmissionRefusal::RequestTooLarge { .. } => &mut self.other,
        };
        *n += 1;
    }

    /// Every refusal counted.
    pub const fn total(&self) -> u64 {
        self.rate_limited + self.session_busy + self.other + self.collection_bound
    }
}

impl Admission {
    /// A gate for `cluster`/`domain`.
    pub const fn new(cluster: ClusterId, domain: DomainId, limits: AdmissionLimits) -> Self {
        Admission {
            cluster,
            domain,
            limits,
            pending: BTreeMap::new(),
            minted: 0,
            tokens: 0,
            counted_at: None,
            refusals: AdmissionRefusals {
                rate_limited: 0,
                session_busy: 0,
                other: 0,
                collection_bound: 0,
            },
        }
    }

    /// Take one new admission from the rate bound at `now`, if the bound
    /// allows one.
    fn take_rate(&mut self, now: crate::clock::MonotonicMillis) -> Result<(), AdmissionRefusal> {
        let Some(per_second) = self.limits.max_admitted_per_second else {
            return Ok(());
        };
        let full = u64::from(per_second) * 1000;
        self.tokens = match self.counted_at {
            // A second's worth to start with.
            None => full,
            Some(at) => self
                .tokens
                .saturating_add(
                    now.get()
                        .saturating_sub(at.get())
                        .saturating_mul(u64::from(per_second)),
                )
                .min(full),
        };
        self.counted_at = Some(now);
        if self.tokens < 1000 {
            return Err(AdmissionRefusal::RateLimited { per_second });
        }
        self.tokens -= 1000;
        Ok(())
    }

    /// [`Admission::admit`] under the rate bound, read at `now`.
    pub fn admit_at(
        &mut self,
        now_ticks: u64,
        now: crate::clock::MonotonicMillis,
        caller: &Caller,
        request: &RequestV1,
    ) -> Result<Admitted, AdmissionRefusal> {
        self.admit_inner(now_ticks, Some(now), caller, request)
    }

    /// Admit `request` from `caller` at `now_ticks`, minting its receipt.
    /// No rate bound applies: [`Admission::admit_at`] is what reads one.
    pub fn admit(
        &mut self,
        now_ticks: u64,
        caller: &Caller,
        request: &RequestV1,
    ) -> Result<Admitted, AdmissionRefusal> {
        self.admit_inner(now_ticks, None, caller, request)
    }

    fn admit_inner(
        &mut self,
        now_ticks: u64,
        now: Option<crate::clock::MonotonicMillis>,
        caller: &Caller,
        request: &RequestV1,
    ) -> Result<Admitted, AdmissionRefusal> {
        let decided = self.decide(now_ticks, now, caller, request);
        if let Err(refusal) = &decided {
            self.refusals.count(refusal);
        }
        decided
    }

    /// Count a request this gate admitted and the collector then refused
    /// at its own bound (`SubmitRefusal::Backpressure`).
    pub fn refused_at_collection_bound(&mut self) {
        self.refusals.collection_bound += 1;
    }

    /// What this gate has refused since it started.
    pub const fn refusals(&self) -> AdmissionRefusals {
        self.refusals
    }

    /// The limits this gate admits under.
    pub const fn limits(&self) -> &AdmissionLimits {
        &self.limits
    }

    fn decide(
        &mut self,
        now_ticks: u64,
        now: Option<crate::clock::MonotonicMillis>,
        caller: &Caller,
        request: &RequestV1,
    ) -> Result<Admitted, AdmissionRefusal> {
        if caller.role != PeerRole::Client {
            return Err(AdmissionRefusal::RoleNotAdmitted(caller.role));
        }
        let logical = request.logical().map_err(|_| AdmissionRefusal::Malformed)?;
        // Refused before any voter sees them, and not at their execution as
        // the service's other operations are: a voter of an older build can't
        // decode these (task-d157).
        if matches!(
            logical.operation,
            coord_types::logical_v1::CanonicalOperation::RetireSession { .. }
                | coord_types::logical_v1::CanonicalOperation::EndConfiguration { .. }
        ) {
            return Err(AdmissionRefusal::RoleNotAdmitted(caller.role));
        }
        let cost = logical.cost().map_err(|_| AdmissionRefusal::Malformed)?;
        // Before any slot is taken or any byte is budgeted: a request this
        // frontend will never admit costs it nothing, and is refused the
        // same way on every retry.
        if cost > self.limits.max_request_bytes {
            return Err(AdmissionRefusal::RequestTooLarge {
                bytes: cost,
                limit: self.limits.max_request_bytes,
            });
        }
        let key = &request.retry_key;
        if key.cluster_id != self.cluster {
            return Err(AdmissionRefusal::WrongCluster);
        }
        if key.domain_id != self.domain {
            return Err(AdmissionRefusal::WrongDomain);
        }
        if key.session_id != caller.session {
            return Err(AdmissionRefusal::SessionMismatch);
        }
        let pending = self.pending.entry(caller.session).or_default();
        // A retry of a request this session still has outstanding is that
        // request again, not another one: it neither needs a free slot
        // nor takes one. Counting every admission instead would refuse a
        // client's first retry under a bound of one, and leave a session
        // permanently busy once repeated retries outnumbered the single
        // release that settles them.
        let held = pending.contains(key);
        if !held && pending.len() >= self.limits.max_pending_per_session {
            return Err(AdmissionRefusal::SessionBusy {
                pending: pending.len(),
            });
        }
        if !held && let Some(now) = now {
            self.take_rate(now)?;
        }
        let pending = self.pending.entry(caller.session).or_default();
        pending.insert(*key);
        // Whether this presentation is what took the slot. A refusal of
        // a re-presentation must not release it: the request that holds
        // it is still outstanding, and freeing its reservation would let
        // the session exceed its bound.
        let reserved = !held;
        self.minted += 1;
        let receipt_id = HashDomain::AdmissionReceipt.digest(&[
            &key.canonical_bytes(),
            &caller.rule_generation.to_be_bytes(),
            &now_ticks.to_be_bytes(),
            &self.minted.to_be_bytes(),
        ]);
        // A submission under a session the cluster already agreed on.
        // Nothing here attests a principal or a trust rule: this
        // boundary verified a *binding*, not a credential, and a
        // receipt that could carry an identity would make every
        // frontend an identity issuer by accident.
        let receipt = AdmissionReceipt::submitting(
            VerifierToken::for_boundary(),
            coord_core::AttestedAdmission {
                cluster: self.cluster,
                domain: self.domain,
                session: caller.session,
                rule_generation: caller.rule_generation,
                scope_ceiling: caller.scope_ceiling,
                receipt_id,
                admitted_at_ticks: now_ticks,
            },
        );
        let frame = MessageV1::Request(request.clone())
            .encode()
            .map_err(|_| AdmissionRefusal::Malformed)?;
        Ok(Admitted {
            request: AdmittedRequest { receipt, frame },
            reserved,
        })
    }

    /// Release `key`'s slot, but only when `reserved` says this
    /// presentation is the one that took it.
    pub fn settled_reservation(&mut self, key: &RetryKey, reserved: bool) {
        if reserved {
            self.settled(key);
        }
    }

    /// A request settled (released, refused after admission or
    /// resolved): its slot is free again. Settling by identity is
    /// idempotent, so a duplicate settlement cannot free someone else's
    /// slot.
    pub fn settled(&mut self, key: &RetryKey) {
        if let Some(keys) = self.pending.get_mut(&key.session_id) {
            keys.remove(key);
            if keys.is_empty() {
                self.pending.remove(&key.session_id);
            }
        }
    }

    /// Distinct unresolved requests of `session`.
    pub fn pending(&self, session: &SessionId) -> usize {
        self.pending.get(session).map_or(0, BTreeSet::len)
    }
}
