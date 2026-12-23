//! Bounded speculative execution and result-release gating (task-29;
//! design Sections 4.3, 4.5, 17.4, 18.1).
//!
//! The leader may compute a *tentative* result for a proposal over a
//! disposable overlay of the durable state plus the tentative effects of
//! every earlier proposal in its order (the materializer's speculation
//! companion in common storage builds it; this module only tracks the
//! outcomes). A tentative result is exactly the final one whenever the
//! leader's order of the whole prefix is learned unchanged, which is the
//! only case the [`ReleaseGate`] releases it: the command and every
//! earlier proposal are committed by the learning predicate (fast or
//! slow), so command, closed predecessor order, authorization (the view
//! the plan was authorized on, unchanged by the prefix) and the exact
//! result are determined by durable evidence. Overlays are bounded and
//! discarded whenever the role changes; nothing tentative survives a
//! deposition, and no event or credential is ever released here.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::capability::{
    EstablishError, EstablishedResult, EstablishmentEvidence, ReleasedResult,
};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition, KvRevision};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// Default number of unexecuted proposals the leader speculates ahead.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DEFAULT_SPECULATION_BOUND: usize = 64;

/// What the leader asks the speculation companion to compute: the command
/// at the position it would occupy if every earlier unexecuted proposal
/// (the prefix, in the leader's order) executes first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpeculationRequest {
    /// Command to plan.
    pub command: CommandId,
    /// Earlier unexecuted proposals, in order; each already has a
    /// tentative outcome in the overlay.
    pub prefix: Vec<CommandId>,
    /// Execution position the command takes after the prefix.
    pub position: ExecutionPosition,
}

/// A tentative outcome computed over the overlay.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TentativeOutcome {
    /// Command.
    pub command: CommandId,
    /// Position it was planned at.
    pub position: ExecutionPosition,
    /// KV revision it would produce, if any.
    pub revision: Option<KvRevision>,
    /// Digest of the exact response.
    pub result_digest: Digest32,
    /// The exact encoded response.
    pub response: Vec<u8>,
    /// The prefix it was planned after.
    pub prefix: Vec<CommandId>,
}

/// Why a released speculative result and the materialized outcome
/// disagree: a fail-closed condition (the replica halts rather than
/// serving two answers for one command).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpeculationMismatch {
    /// Command.
    pub command: CommandId,
    /// Tentative position and digest.
    pub tentative: (ExecutionPosition, Digest32),
    /// Materialized position and digest.
    pub materialized: (ExecutionPosition, Digest32),
}

/// Tentative outcomes of one leader ballot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, Default)]
pub struct Speculation {
    outcomes: BTreeMap<CommandId, TentativeOutcome>,
    /// Commands the companion refused (not speculable, or over budget):
    /// the chain stops there until they execute.
    declined: BTreeSet<CommandId>,
    released: BTreeSet<CommandId>,
    bound: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Speculation {
    /// Empty state with the default bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Tentative::none(DEFAULT_SPECULATION_BOUND),
    ))]
    pub fn new() -> Self {
        Speculation::empty(DEFAULT_SPECULATION_BOUND)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Tentative::none(bound),
    ))]
    fn empty(bound: usize) -> Self {
        Speculation {
            outcomes: BTreeMap::new(),
            declined: BTreeSet::new(),
            released: BTreeSet::new(),
            bound,
        }
    }

    /// Set the bound (zero disables speculation).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Tentative { bound, ..old(self)@ }),
    ))]
    pub const fn set_bound(&mut self, bound: usize) {
        self.bound = bound;
    }

    /// The bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.bound))]
    pub const fn bound(&self) -> usize {
        self.bound
    }

    /// Outcomes held (bound accounting).
    pub fn outstanding(&self) -> usize {
        self.outcomes.len()
    }

    /// The tentative outcome of a command, if computed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures match r {
            Some(outcome) => self@.outcomes.contains_key(*command)
                && *outcome == self@.outcomes[*command],
            None => !self@.outcomes.contains_key(*command),
        },
    ))]
    pub fn outcome(&self, command: &CommandId) -> Option<&TentativeOutcome> {
        self.outcomes.get(command)
    }

    /// Whether the companion declined the command.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.declined.contains(*command),
    ))]
    pub fn declined(&self, command: &CommandId) -> bool {
        self.declined.contains(command)
    }

    /// Whether the command's result was released speculatively.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.released.contains(*command),
    ))]
    pub fn released(&self, command: &CommandId) -> bool {
        self.released.contains(command)
    }

    /// The next request along the leader's order (`proposals`: unexecuted
    /// proposals in sequence order): the first proposal without an
    /// outcome, provided every earlier one has one and the bound allows.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            r matches Some(request) ==> self@.asks(proposals@, executed_through, request),
            r is None ==> !self@.may_ask(proposals@, executed_through),
    ))]
    pub fn next_request(
        &self,
        proposals: &[CommandId],
        executed_through: ExecutionPosition,
    ) -> Option<SpeculationRequest> {
        let mut prefix = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq().unref() == proposals@,
                prefix@ == proposals@.take(iter.index()),
                forall|i: int| 0 <= i < iter.index()
                    ==> self@.outcomes.contains_key(#[trigger] proposals@[i]),
        ))]
        for c in proposals {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_push(proposals@, iter.index());
                assert(proposals@[iter.index()] == *c);
            }
            if self.outcomes.contains_key(c) {
                prefix.push(*c);
                continue;
            }
            if self.declined.contains(c) || prefix.len() >= self.bound {
                return None;
            }
            let position = executed_through
                .get()
                .checked_add(prefix.len() as u64 + 1)?;
            let Ok(position) = ExecutionPosition::new(position) else {
                return None;
            };
            return Some(SpeculationRequest {
                command: *c,
                prefix,
                position,
            });
        }
        None
    }

    /// Record a computed outcome. Once a command's outcome was released it
    /// stays: what left the replica is what [`Speculation::reconcile`] must
    /// compare with what the command came to.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.recording(outcome),
    ))]
    pub fn record(&mut self, outcome: TentativeOutcome) {
        if self.released.contains(&outcome.command) {
            return;
        }
        self.declined.remove(&outcome.command);
        self.outcomes.insert(outcome.command, outcome);
    }

    /// Record a refusal.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Tentative {
                declined: old(self)@.declined.insert(command),
                ..old(self)@
            }),
    ))]
    pub fn decline(&mut self, command: CommandId) {
        self.declined.insert(command);
    }

    /// Forget a command (executed, or its proposal gone).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.forgetting(*command),
            r == (if old(self)@.outcomes.contains_key(*command) {
                Some(old(self)@.outcomes[*command])
            } else {
                None
            }),
    ))]
    pub fn forget(&mut self, command: &CommandId) -> Option<TentativeOutcome> {
        self.declined.remove(command);
        self.released.remove(command);
        self.outcomes.remove(command)
    }

    /// Discard everything (role change: nothing tentative survives).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).inv(),
            final(self)@ == Tentative::none(old(self)@.bound),
    ))]
    pub fn clear(&mut self) {
        *self = Speculation::empty(self.bound);
    }

    /// Check a materialized outcome against the tentative one, forgetting
    /// it either way.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.forgetting(command),
            r is Ok <==> !old(self)@.contradicts(command, position, result_digest),
    ))]
    pub fn reconcile(
        &mut self,
        command: CommandId,
        position: ExecutionPosition,
        result_digest: Digest32,
    ) -> Result<(), SpeculationMismatch> {
        let released = self.released.contains(&command);
        let Some(t) = self.forget(&command) else {
            return Ok(());
        };
        if released && (t.position != position || t.result_digest != result_digest) {
            return Err(SpeculationMismatch {
                command,
                tentative: (t.position, t.result_digest),
                materialized: (position, result_digest),
            });
        }
        Ok(())
    }
}

/// The release gate: what the learner must show before a tentative
/// result leaves the replica.
pub struct ReleaseGate<'a> {
    /// Epoch.
    pub epoch: ConfigurationEpoch,
    /// Ballot the evidence belongs to.
    pub ballot: Ballot,
    /// Whether a command is committed by the learning predicate.
    pub committed: &'a dyn Fn(&CommandId) -> bool,
    /// Whether a command was learned by the fast predicate (measurement).
    pub fast: &'a dyn Fn(&CommandId) -> bool,
}

impl ReleaseGate<'_> {
    /// Release every tentative result whose command and whole prefix are
    /// committed, along the leader's order (`proposals`: unexecuted
    /// proposals in sequence order). Stops at the first proposal that is
    /// not committed or has no outcome: a later command's tentative result
    /// depends on the whole prefix.
    ///
    /// `proposals` is walked lazily, so a caller that passes an iterator
    /// pays for the proposals up to where the walk stops, not for all of
    /// them (task-d111's cut (e)).
    pub fn release(
        &self,
        speculation: &mut Speculation,
        proposals: impl IntoIterator<Item = CommandId>,
    ) -> Result<Vec<ReleasedResult>, EstablishError> {
        release(
            speculation,
            (self.epoch, self.ballot),
            proposals.into_iter(),
            self.committed,
            self.fast,
        )
    }
}

/// [`ReleaseGate::release`]'s walk. A walk that fails releases nothing: what
/// it had marked is unmarked, since its caller never gets those results.
// Verus wants to see a `for` loop's iterator end, and no contract of this one
// says that it does.
#[allow(clippy::while_let_loop, clippy::while_let_on_iterator)]
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause, verus_spec(r =>
    requires
        old(speculation).inv(),
        proposals.obeys_prophetic_iter_laws(),
        forall|c: &CommandId| #[trigger] committed.requires((c,)),
        forall|c: &CommandId| #[trigger] fast.requires((c,)),
    ensures
        final(speculation).inv(),
        r is Err ==> final(speculation)@ == old(speculation)@,
        r is Ok ==> went(
            proposals,
            committed,
            old(speculation)@,
            final(speculation)@,
            ballot,
            r->Ok_0@,
        ),
        r is Ok ==> marked(old(speculation)@, final(speculation)@, r->Ok_0@),
        r is Ok ==> each_once(r->Ok_0@),
))]
fn release<C: Fn(&CommandId) -> bool, F: Fn(&CommandId) -> bool>(
    speculation: &mut Speculation,
    ballot: (ConfigurationEpoch, Ballot),
    proposals: impl Iterator<Item = CommandId>,
    committed: C,
    fast: F,
) -> Result<Vec<ReleasedResult>, EstablishError> {
    let mut out: Vec<ReleasedResult> = Vec::new();
    let mut rest = proposals;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost mut walked: Seq<CommandId> = Seq::empty();
        let ghost all = proposals.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_no_commands(out@);
        assert(old(speculation)@.released.union(Set::empty()) =~= old(speculation)@.released);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            old(speculation).inv(),
            speculation.inv(),
            forall|c: &CommandId| #[trigger] committed.requires((c,)),
            forall|c: &CommandId| #[trigger] fast.requires((c,)),
            rest.obeys_prophetic_iter_laws(),
            all == proposals.remaining(),
            all == walked + rest.remaining(),
            all_committed(committed, walked),
            all_released(old(speculation)@, ballot, walked, out@),
            marked(old(speculation)@, speculation@, out@),
            all_marked(speculation@, walked),
            each_once(out@),
        ensures
            rest.remaining().len() == 0,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost left = rest.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(walked =~= all.take(walked.len() as int));
            assert(stops_at(committed, old(speculation)@, all, walked.len() as int)
                ==> went(proposals, committed, old(speculation)@, speculation@, ballot, out@));
        }
        let Some(c) = rest.next() else {
            break;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(left =~= seq![c] + rest.remaining());
            assert(all[walked.len() as int] == c);
        }
        if !committed(&c) {
            return Ok(out);
        }
        let Some(t) = speculation.outcomes.get(&c) else {
            return Ok(out);
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_walked(old(speculation)@, ballot, walked, c, out@);
            lemma_all_committed(committed, walked, c);
            walked = walked.push(c);
            assert(all =~= walked + rest.remaining());
        }
        if speculation.released.contains(&c) {
            continue;
        }
        let established = match EstablishedResult::establish(EstablishmentEvidence {
            command: c,
            epoch: ballot.0,
            ballot: ballot.1,
            position: t.position,
            closed_predecessors: t.prefix.clone(),
            result_digest: t.result_digest,
            revision: t.revision,
            fast_path: fast(&c),
        }) {
            Ok(established) => established,
            Err(e) => {
                unmark(speculation, &out);
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_unmarked(old(speculation)@, ballot, walked, out@);
                }
                return Err(e);
            }
        };
        let response = t.response.clone();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(response@ =~= t.response@);
            assert(walked[walked.len() - 1] == c);
        }
        let result = ReleasedResult::from_gate(established, response, true);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_once_more(old(speculation)@, speculation@, out@, result);
            lemma_marked_next(old(speculation)@, speculation@, out@, result);
        }
        out.push(result);
        speculation.released.insert(c);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(walked =~= all.take(walked.len() as int));
        assert(all_released(old(speculation)@, ballot, walked, out@));
        assert(went(proposals, committed, old(speculation)@, speculation@, ballot, out@));
    }
    Ok(out)
}

/// Take back the marks of `out`, which nobody receives.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(speculation).inv(),
    ensures
        final(speculation).inv(),
        final(speculation)@ == (Tentative {
            released: old(speculation)@.released.difference(commands(out@).to_set()),
            ..old(speculation)@
        }),
))]
fn unmark(speculation: &mut Speculation, out: &[ReleasedResult]) {
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_no_commands(out@.take(0));
        assert(speculation@.released.difference(Set::empty()) =~= speculation@.released);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == out@,
            speculation.inv(),
            speculation@ == (Tentative {
                released: old(speculation)@.released.difference(
                    commands(out@.take(iter.index())).to_set(),
                ),
                ..old(speculation)@
            }),
    ))]
    for result in out {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_commands_next(out@, iter.index());
        }
        speculation.released.remove(&result.established().command());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(speculation@.released =~= old(speculation)@.released.difference(
                commands(out@.take(iter.index() + 1)).to_set(),
            ));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@.take(out@.len() as int) =~= out@);
    }
}
