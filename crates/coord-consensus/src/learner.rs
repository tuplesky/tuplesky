//! Conservative slow learner and ordered execution (task-24; design
//! Sections 4.3-4.5, 17.4, 18.3; prototype `getFastAndSlowAcksHandler`
//! with the slow set, `deliver`).
//!
//! A command is learned when its slow predicate holds (the leader's order
//! adopted by a majority including the leader) or, with full learning
//! (task-28), when the fast predicate holds (the leader's proposal and the
//! path evidence of every other member of the ballot's fixed fast set
//! equal to the leader's), and every dependency is committed; it executes
//! when every dependency has executed, in the
//! leader's sequence order, at the next execution position. Application
//! itself happens through the common materializer outside this crate; the
//! learner turns the materializer's outcome into the sealed
//! [`EstablishedResult`] and only then does the machine emit
//! `Effect::Established`. A leader reply, or any single response, can
//! never establish anything here.
use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use coord_core::capability::{EstablishError, EstablishedResult, EstablishmentEvidence};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition, KvRevision};
use serde::{Deserialize, Serialize};

use crate::commands::CommandTable;
use crate::graph::ClosureProgress;
use crate::index::CommandMap;
use crate::phase::{GuardViolation, Phase, guard_execute};
use crate::vote::{LearnedBy, VoteSet};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {laws, crate::commands::proof::lemma_agrees};

} // verus!
/// Which learning predicates a replica applies (design Section 18.3:
/// the slow path is the reference; fast learning is the measured
/// optimization with the same evidence structures).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LearningMode {
    /// Fast and slow predicates.
    Full,
    /// The slow predicate only (forced slow path).
    SlowOnly,
}

/// What the common materializer reports after applying a command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedOutcome {
    /// Execution position the application took.
    pub position: ExecutionPosition,
    /// KV revision produced, if any.
    pub revision: Option<KvRevision>,
    /// Digest of the exact result.
    pub result_digest: Digest32,
    /// The exact encoded result.
    ///
    /// The digest seals it; this is the bytes themselves, which the
    /// leader needs to release a result that was never speculated. A
    /// command the speculation companion declined -- one that is not
    /// speculable, one over the overlay's budget, one whose view could
    /// not be built -- has no tentative outcome to release, and without
    /// this its caller would wait on a disclosure that could never be
    /// assembled.
    pub response: Vec<u8>,
}

/// Why an application outcome could not be established.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LearnError {
    /// The command is not committed with every dependency executed.
    NotExecutable(CommandId),
    /// The materializer's position disagrees with the learner's order.
    PositionMismatch {
        /// Expected.
        expected: ExecutionPosition,
        /// Reported.
        got: ExecutionPosition,
    },
    /// A guard failed.
    Guard(GuardViolation),
    /// The evidence did not seal.
    Establish(EstablishError),
    /// The execution position cannot advance.
    Overflow,
    /// A speculatively released result disagrees with the materialized
    /// outcome (task-29): the replica must stop rather than serve two
    /// answers.
    Speculation(crate::speculation::SpeculationMismatch),
}

/// The learner of one replica: the execution frontier, the learning mode
/// and which committed commands the fast predicate learned (measurement
/// evidence carried into the established result).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct Learner {
    executed_through: ExecutionPosition,
    mode: LearningMode,
    fast: BTreeSet<CommandId>,
}

/// What learned the command `votes` are for, by the predicates `mode`
/// applies.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires votes.inv(),
    ensures r == learned_in(mode, votes@),
))]
fn learned_in_mode(mode: LearningMode, votes: &VoteSet) -> Option<LearnedBy> {
    match mode {
        LearningMode::Full => votes.learned_by(),
        LearningMode::SlowOnly => votes.learned_slow_by(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Learner {
    /// A learner whose durable execution frontier is `executed_through`,
    /// with full learning.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Learning::from(executed_through, LearningMode::Full),
    ))]
    pub const fn new(executed_through: ExecutionPosition) -> Self {
        Self::with_mode(executed_through, LearningMode::Full)
    }

    /// A learner with an explicit learning mode.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Learning::from(executed_through, mode),
    ))]
    pub const fn with_mode(executed_through: ExecutionPosition, mode: LearningMode) -> Self {
        Learner {
            executed_through,
            mode,
            fast: BTreeSet::new(),
        }
    }

    /// The learning mode.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.mode))]
    pub const fn mode(&self) -> LearningMode {
        self.mode
    }

    /// Change the learning mode (a forced slow path for comparison runs).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Learning { mode, ..old(self)@ }),
    ))]
    pub const fn set_mode(&mut self, mode: LearningMode) {
        self.mode = mode;
    }

    /// Highest executed position.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.executed_through))]
    pub const fn executed_through(&self) -> ExecutionPosition {
        self.executed_through
    }

    /// Whether `command` was committed by the fast predicate here.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.fast.contains(*command),
    ))]
    pub fn learned_fast(&self, command: &CommandId) -> bool {
        self.fast.contains(command)
    }

    /// The position the next command executes at, if the materializer
    /// executed at it (`got`).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures match r {
            Ok(position) => position == got && self@.is_next(position),
            Err(LearnError::PositionMismatch { expected, got: said }) => {
                said == got && got != expected && self@.is_next(expected)
            },
            Err(LearnError::Overflow) => self@.executed_through@ == u64::MAX,
            Err(_) => false,
        },
    ))]
    fn next_position(&self, got: ExecutionPosition) -> Result<ExecutionPosition, LearnError> {
        let Ok(expected) = self.executed_through.checked_next() else {
            return Err(LearnError::Overflow);
        };
        if got != expected {
            return Err(LearnError::PositionMismatch { expected, got });
        }
        Ok(expected)
    }

    /// Take `command`'s turn at `position`, the next one, and seal what it
    /// came to there.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.is_next(position),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.executing(command, position),
            r matches Ok(result) ==> {
                &&& result@.command == command
                &&& result@.epoch == under.0
                &&& result@.ballot == under.1
                &&& result@.position == position
                &&& result@.result_digest == outcome.result_digest
                &&& result@.revision == outcome.revision
                &&& result@.fast_path == old(self)@.fast.contains(command)
                &&& closes(command, closed@)
            },
            r is Err ==> under.0 != under.1.epoch || !closes(command, closed@),
    ))]
    fn execute(
        &mut self,
        command: CommandId,
        under: (ConfigurationEpoch, Ballot),
        position: ExecutionPosition,
        closed: Vec<CommandId>,
        outcome: &AppliedOutcome,
    ) -> Result<EstablishedResult, EstablishError> {
        self.executed_through = position;
        let fast_path = self.fast.remove(&command);
        EstablishedResult::establish(EstablishmentEvidence {
            command,
            epoch: under.0,
            ballot: under.1,
            position,
            closed_predecessors: closed,
            result_digest: outcome.result_digest,
            revision: outcome.revision,
            fast_path,
        })
    }
}

/// What the learner commits.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Learner {
    /// Whether the votes counted for `command` decide it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires are_sets(votes@),
        ensures r == (learned_as(self@.mode, votes@, *command) is Some),
    ))]
    pub(crate) fn has_learned(&self, votes: &CommandMap<VoteSet>, command: &CommandId) -> bool {
        match votes.get(command) {
            Some(set) => learned_in_mode(self.mode, set).is_some(),
            None => false,
        }
    }

    /// Commit every accepted command whose learning predicate holds and
    /// whose dependencies are committed; repeat while progress is made.
    /// Returns the commands committed. Fast and slow learning yield the
    /// same dependencies (the leader's); only the evidence differs.
    ///
    /// Looks at the commands of `among` only, or at every accepted one:
    /// see [`Learner::commit_learned_where`].
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(table).inv(),
            are_sets(votes@),
        ensures
            final(self).inv(),
            final(table).inv(),
            commits_all(old(table)@, final(table)@, r@),
            final(self)@ == (Learning { fast: final(self)@.fast, ..old(self)@ }),
            notes_fast(old(self)@, votes@, r@, final(self)@.fast),
            forall|i: int| 0 <= i < r@.len()
                ==> learned_as(old(self)@.mode, votes@, #[trigger] r@[i]) is Some,
            forall|c: CommandId| #[trigger] final(table)@.committable(c) && looked_at(among, c)
                ==> learned_as(old(self)@.mode, votes@, c) is None,
    ))]
    pub(crate) fn commit_learned(
        &mut self,
        table: &mut CommandTable,
        votes: &CommandMap<VoteSet>,
        among: Option<&[CommandId]>,
    ) -> Vec<CommandId> {
        self.commit_learned_where(
            table,
            votes,
            #[cfg_attr(verus_keep_ghost, verus_spec(r: bool => ensures r))]
            |_c: &CommandId| true,
            among,
        )
    }

    /// [`Learner::commit_learned`], over the accepted commands `eligible`
    /// admits only. A leader commits its fresh proposal only once its
    /// proposal batch is durable, since its own fast vote is that
    /// proposal (task-d89): a follower's acknowledgement can arrive
    /// before it, and a fast quorum counted over a volatile proposal is
    /// one a restarted leader's report would deny.
    ///
    /// A caller that knows which accepted commands are learned and wait
    /// only on a dependency passes them as `among`, and the pass costs
    /// those rather than all that is in flight. What it commits is
    /// checked the same either way, each command's evidence and its
    /// dependencies, so a list that misses one leaves that one for a pass
    /// over every command (`None`) and commits nothing it should not.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(table).inv(),
            are_sets(votes@),
            forall|c: CommandId| #[trigger] eligible.requires((&c,)),
        ensures
            final(self).inv(),
            final(table).inv(),
            commits_all(old(table)@, final(table)@, r@),
            final(self)@ == (Learning { fast: final(self)@.fast, ..old(self)@ }),
            notes_fast(old(self)@, votes@, r@, final(self)@.fast),
            forall|i: int| 0 <= i < r@.len()
                ==> eligible.ensures((&#[trigger] r@[i],), true)
                    && learned_as(old(self)@.mode, votes@, r@[i]) is Some,
            forall|c: CommandId| #[trigger] final(table)@.committable(c) && looked_at(among, c)
                ==> eligible.ensures((&c,), false)
                    || learned_as(old(self)@.mode, votes@, c) is None,
    ))]
    pub(crate) fn commit_learned_where<E: Fn(&CommandId) -> bool>(
        &mut self,
        table: &mut CommandTable,
        votes: &CommandMap<VoteSet>,
        eligible: E,
        among: Option<&[CommandId]>,
    ) -> Vec<CommandId> {
        let mut committed: Vec<CommandId> = Vec::new();
        // The commands at ACCEPT, not every vote set held: executed ones
        // keep theirs until the history sweep, and a pass over them costs
        // the history rather than the change (task-d46). Taken once: a
        // commit takes a command out of ACCEPT and brings none in.
        let every: Vec<CommandId>;
        let candidates: &[CommandId] = match among {
            Some(listed) => listed,
            None => {
                every = table.in_accept();
                every.as_slice()
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(commits_all(table@, table@, committed@));
            assert forall|c: CommandId| accepted(table@).contains(c) && looked_at(among, c)
                implies #[trigger] candidates@.contains(c) by {}
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                old(self).inv(),
                self.inv(),
                table.inv(),
                are_sets(votes@),
                forall|c: CommandId| #[trigger] eligible.requires((&c,)),
                commits_all(old(table)@, table@, committed@),
                self@ == (Learning { fast: self@.fast, ..old(self)@ }),
                notes_fast(old(self)@, votes@, committed@, self@.fast),
                forall|i: int| 0 <= i < committed@.len()
                    ==> eligible.ensures((&#[trigger] committed@[i],), true)
                        && learned_as(old(self)@.mode, votes@, committed@[i]) is Some,
                forall|c: CommandId| accepted(table@).contains(c) && looked_at(among, c)
                    ==> #[trigger] candidates@.contains(c),
            decreases accepted(table@).len(),
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost began = table@;
            }
            let mut progressed = false;
            #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                invariant
                    iter.seq().unref() == candidates@,
                    old(self).inv(),
                    self.inv(),
                    table.inv(),
                    are_sets(votes@),
                    forall|c: CommandId| #[trigger] eligible.requires((&c,)),
                    commits_all(old(table)@, table@, committed@),
                    self@ == (Learning { fast: self@.fast, ..old(self)@ }),
                    notes_fast(old(self)@, votes@, committed@, self@.fast),
                    forall|i: int| 0 <= i < committed@.len()
                        ==> eligible.ensures((&#[trigger] committed@[i],), true)
                            && learned_as(old(self)@.mode, votes@, committed@[i]) is Some,
                    accepted(table@).subset_of(accepted(began)),
                    progressed ==> accepted(table@).len() < accepted(began).len(),
                    !progressed ==> table@ == began,
                    !progressed ==> forall|i: int| 0 <= i < iter.index()
                        ==> !began.committable(#[trigger] candidates@[i])
                            || eligible.ensures((&candidates@[i],), false)
                            || learned_as(old(self)@.mode, votes@, candidates@[i]) is None,
            ))]
            for candidate in candidates {
                if !eligible(candidate) {
                    continue;
                }
                let learned = match votes.get(candidate) {
                    Some(set) => learned_in_mode(self.mode, set),
                    None => None,
                };
                let by = match learned {
                    Some(by) => by,
                    None => continue,
                };
                // A listed command may have left ACCEPT since: committed
                // in this pass, or by a frontier or a Sync.
                if !matches!(table.phase_of(candidate), Some(Phase::Accept)) {
                    continue;
                }
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost before = table@;
                    let ghost held = self@.fast;
                    let ghost done = committed@;
                }
                if table.commit_accepted(*candidate) {
                    if matches!(by, LearnedBy::Fast) {
                        self.fast.insert(*candidate);
                    }
                    committed.push(*candidate);
                    progressed = true;
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        lemma_commits_one_more(
                            old(table)@, before, table@, done, *candidate,
                        );
                        lemma_notes_one_more(
                            old(self)@, votes@, done, held, *candidate, self@.fast,
                        );
                    }
                }
            }
            if !progressed {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|c: CommandId| #[trigger] table@.committable(c)
                        && looked_at(among, c) implies
                        eligible.ensures((&c,), false)
                            || learned_as(old(self)@.mode, votes@, c) is None by {
                        assert(accepted(table@).contains(c));
                        assert(candidates@.contains(c));
                    }
                }
                return committed;
            }
        }
    }
}

/// What the learner does with the command table, which is Ring 2's to prove
/// (task-d139).
impl Learner {
    /// The next command to execute: committed, every dependency executed,
    /// lowest leader sequence number (then identity).
    pub fn next_executable(
        &self,
        table: &CommandTable,
        seqnum_of: impl Fn(&CommandId) -> Option<u64>,
    ) -> Option<CommandId> {
        // The ready records only (task-d107): a record blocked on a
        // dependency is not looked at until that dependency executes. The
        // choice among them stays here, since the sequence numbers are
        // the caller's.
        table
            .ready()
            .map(|c| (seqnum_of(c).unwrap_or(u64::MAX), *c))
            .min()
            .map(|(_, c)| c)
    }

    /// Seal the materializer's outcome for `command` into an established
    /// result, marking the command executed at the next position.
    pub fn established(
        &mut self,
        table: &mut CommandTable,
        command: CommandId,
        epoch: ConfigurationEpoch,
        ballot: Ballot,
        outcome: &AppliedOutcome,
    ) -> Result<EstablishedResult, LearnError> {
        let record = table
            .record(&command)
            .ok_or(LearnError::NotExecutable(command))?;
        if record.phase != Phase::Commit {
            return Err(LearnError::NotExecutable(command));
        }
        guard_execute(&record.deps.clone(), |d| table.phase_of(d)).map_err(LearnError::Guard)?;
        let position = self.next_position(outcome.position)?;
        let cursor = table.closure_start(command).map_err(LearnError::Guard)?;
        // Stop at what already executed: its predecessors were
        // established then (task-d53).
        let closed = match table
            .unexecuted_closure_step(cursor, usize::MAX)
            .map_err(LearnError::Guard)?
        {
            ClosureProgress::Complete(c) => c.members.into_iter().collect(),
            ClosureProgress::Continue(_) => Vec::new(),
        };
        table.execute(command).map_err(LearnError::Guard)?;
        self.execute(command, (epoch, ballot), position, closed, outcome)
            .map_err(LearnError::Establish)
    }
}
