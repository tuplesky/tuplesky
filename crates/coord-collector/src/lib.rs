//! Trusted frontend collector and native dispatch (task-33; design
//! Sections 3, 3.2, 3.3, 4.3, 4.4, 19.4).
//!
//! The native SDK never talks to voters: it speaks to a trusted frontend
//! that admits the request, canonicalizes it, fans the canonical command
//! out to *every* voter in parallel, collects the acknowledgements as
//! source-exact SwiftPaxos evidence counted by voter identity, and
//! releases a result only when its own learning predicate holds *and* the
//! leader's release gate published the exact response. A leader result
//! alone, a loosely counted majority, or votes mixed across ballots,
//! epochs, commands or connections never establish success.
//!
//! * [`admission`]: the admission interface at the boundary: a caller's
//!   verified session, the canonical request, cluster/domain/session
//!   checks and per-session bounds, minting a sealed
//!   [`coord_core::capability::AdmissionReceipt`].
//! * [`collector`]: the collector contract (frozen in
//!   `spec/collector-v1.md` for the authorized Go collector): fan-out plan,
//!   evidence intake through [`coord_consensus::VoteSet`], the release
//!   rule, cancellation that preserves identity and outcome resolution,
//!   per-domain bounds and the golden event trace.
//! * [`wire`]: the collector frames (`Submit`, `Evidence`, `Release`)
//!   registered in `spec/wire-v1.md`.
//! * [`ingress`]: the voter side: a `Submit` from an authorized collector
//!   role becomes an admitted request; frames from any other role never
//!   do, and nothing arriving on an API-class connection is ever a vote.
//! * [`dispatch`]: native unary dispatch (requests, resolution) and
//!   finalized watch dispatch over the storage watch hub, which publishes
//!   applied revisions only: tentative values never reach a watch.
//!
//! The crate holds no sockets and no runtime: the transport hands it
//! frames with bound identities and takes back frames and fan-out plans,
//! so the same code composes in the deterministic test harness and in
//! the daemon (task-43). No production listener exists here.
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]

pub mod admission;
pub mod clock;
pub mod codes;
pub mod collector;
pub mod dispatch;
pub mod ingress;
pub mod outcome;
pub mod trace;
pub mod wire;

pub use admission::{Admission, AdmissionLimits, AdmissionRefusal, AdmissionRefusals, Caller};
pub use clock::MonotonicMillis;
pub use collector::{
    Collector, CollectorConfig, Differs, EvidenceError, Expired, FanOut, HoldReason, Mismatch,
    MismatchCheck, OFFER_CEILING_MILLIS, OfferOutcome, Offered, Progress, RELAY_FALLBACK_MILLIS,
    Release, ReleaseOrigin, Resolution, SOLICIT_AFTER_MILLIS, SOLICIT_LEADER_AFTER_MILLIS,
    SUBMIT_ENVELOPE_ALLOWANCE, Said, SettleError, SubmitRefusal, Submitted, undelivered_budget,
};
pub use dispatch::{
    Action, BatchVerdict, Delivery, Dispatcher, READ_FALLBACK_MILLIS, ReadPlan, ReadResolution,
    servable,
};
pub use ingress::{IngressError, admitted_from_submit, frontend_frame};
pub use trace::CollectorEvent;
pub use wire::{
    CollectorWireError, FreshnessAnswerV1, FreshnessAskV1, FreshnessOutcomeV1, KIND_EVIDENCE,
    KIND_FRESHNESS, KIND_FRESHNESS_ANSWER, KIND_READ, KIND_READ_ANSWER, KIND_RELEASE, KIND_SUBMIT,
    ProgressV1, ReadAnswerV1, ReadOutcomeV1, ReadRefusal, ReadV1, ReleaseV2, SubmitV1,
    VERSION_ANSWER_ON_RELEASE, VERSION_PROGRESS, VERSION_RELAYED, decode_evidence,
    decode_freshness, decode_freshness_answer, decode_progress, decode_read, decode_read_answer,
    decode_release, decode_submit, decode_submit_marked, evidence_frame, evidence_frame_from_bytes,
    freshness_answer_frame, freshness_frame, progress_frame, read_answer_frame, read_frame,
    release_frame, submit_frame, submit_frame_answer_on_release, submit_frame_relayed,
};

/// Crate role marker used by the dependency-policy check.
pub const CRATE_ROLE: &str = "production";
