//! Acknowledgements and learning predicates (design Sections 4.1, 4.3;
//! prototype `MFastAck`, `MLightSlowAck`, `replica/mset.go`,
//! `swift/client.go`).
//!
//! A vote set collects one ballot's acknowledgements for one command. It
//! rejects votes from non-voters (observers), fast acknowledgements from
//! outside the ballot's fast quorum, duplicates, wrong ballots and votes
//! under other admission facts, and binds the leader's proposal. Learning
//! needs the proposal, and then (`spec/collector-v1.md`, *Evidence*):
//!
//! * fast: fast acknowledgements from voters the ballot's fast quorum may
//!   hold (the fixed fast set under C2, any voter under C1) whose
//!   dependency path digest and dependency set both equal the leader's,
//!   `fast_size` in total including the leader. The prototype client's
//!   `accept` compares the path alone (checksum equality). The set is
//!   compared too (`[EXT: stricter]`, task-d34): a follower that recorded
//!   the leader's path before its payload arrived acknowledges that path
//!   beside its own local dependencies;
//! * slow: `slow_size` adoption acknowledgements, each a durable ACCEPT
//!   copy at the ballot, from any voters, which may include the leader. Only adoptions count (task-d19).
//!   The prototype's `acceptFastAndSlowAck` also counts a fast
//!   acknowledgement whose dependency set equals the leader's; that is
//!   stricter here (`[EXT: stricter]` in the source mapping). At five
//!   voters a slow decision counting a fast-set member's fast
//!   acknowledgement is not always visible to recovery: a recovering
//!   majority can hold two fast-set pre-accepts of one command with
//!   different dependencies and neither the leader nor an ACCEPT copy, and
//!   then cannot tell which of them was decided.
//!
//!   The leader is not counted for its proposal either. Its proposal row
//!   is PRE-ACCEPT and its acceptance is a separate batch, which a crash
//!   can lose after the followers' adoptions made a majority with it: the
//!   restarted leader then reports the command at PRE-ACCEPT, and a
//!   recovering majority of it and the non-adopters holds no ACCEPT copy
//!   (task-d19, Codex review). So the leader acknowledges its own order
//!   like any adopter, with a slow acknowledgement published once its
//!   acceptance row is durable (`[EXT]` in the source mapping). A slow
//!   decision is then `slow_size` durable ACCEPT copies at its ballot,
//!   every majority of reports holds one, and selection keeps ACCEPT at
//!   the source ballot.
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ReplicaId};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::quorum::BallotConfiguration;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// A fast acknowledgement (`MFastAck`): the sender's local dependencies and
/// its dependency-path digest for the command's keys. The leader's fast
/// acknowledgement is the leader proposal and carries the sequence number.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FastAck {
    /// Sender.
    pub replica: ReplicaId,
    /// Ballot.
    pub ballot: Ballot,
    /// Command.
    pub command: CommandId,
    /// Direct dependencies as the sender ordered them.
    pub deps: Vec<CommandId>,
    /// Path digest through the command per key it touches, in key order.
    /// The combined `path` is one-way and cannot be taken apart, so the
    /// anchors a receiver needs to align its own logs travel beside it.
    pub paths: Vec<(Vec<u8>, Digest32)>,
    /// Combined digest of the conflict path the sender saw.
    pub path: Digest32,
    /// Digest of the admission this sender accepted the command under
    /// ([`coord_core::capability::admission_digest`]).
    ///
    /// The command identity says which request this is; it deliberately
    /// says nothing about the credential that admitted it, so a retry
    /// under a rotated credential stays the same command. That leaves
    /// the attested facts -- who was authenticated, under which trust
    /// rule, within what limits -- outside the identity, and they
    /// decide what execution does. So they are bound here instead: a
    /// quorum cannot form across senders that accepted one command as
    /// different facts.
    pub admission: Digest32,
    /// Leader sequence number (leader proposal only).
    pub seqnum: Option<u64>,
}

/// A slow acknowledgement (`MLightSlowAck`): adoption of the leader's order.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SlowAck {
    /// Sender.
    pub replica: ReplicaId,
    /// Ballot.
    pub ballot: Ballot,
    /// Command.
    pub command: CommandId,
    /// Digest of the admission this sender accepted the command under
    /// (see [`FastAck::admission`]). Adopting the leader's order is
    /// still accepting a command, and a replica that adopted it as
    /// different facts would execute different facts.
    pub admission: Digest32,
}

/// One acknowledgement.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Vote {
    /// Fast acknowledgement or leader proposal.
    Fast(FastAck),
    /// Adoption acknowledgement.
    Slow(SlowAck),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Vote {
    /// Sender.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == sender(*self)))]
    pub const fn replica(&self) -> ReplicaId {
        match self {
            Vote::Fast(f) => f.replica,
            Vote::Slow(s) => s.replica,
        }
    }

    /// Ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == ballot_of(*self)))]
    pub const fn ballot(&self) -> Ballot {
        match self {
            Vote::Fast(f) => f.ballot,
            Vote::Slow(s) => s.ballot,
        }
    }

    /// Command.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == command_of(*self)))]
    pub const fn command(&self) -> CommandId {
        match self {
            Vote::Fast(f) => f.command,
            Vote::Slow(s) => s.command,
        }
    }

    /// Admission the sender accepted the command under.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == admission_of(*self)))]
    pub const fn admission(&self) -> Digest32 {
        match self {
            Vote::Fast(f) => f.admission,
            Vote::Slow(s) => s.admission,
        }
    }
}

/// Why a vote was rejected. Nothing was counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VoteError {
    /// The sender is not a voter of the epoch (an observer, or a stranger).
    NotAVoter,
    /// A fast acknowledgement from a voter outside the ballot's fast set.
    NotInFastSet,
    /// The vote names another ballot.
    WrongBallot,
    /// The vote names another command.
    WrongCommand,
    /// The sender already voted for this command in this ballot.
    Duplicate,
    /// A non-leader vote carried a leader sequence number.
    ForgedProposal,
    /// The leader proposal carried no sequence number; the leader assigns
    /// the order, so nothing can be learned from it.
    MissingSequence,
    /// The sender accepted this command under a different admission than
    /// the votes already counted. Nothing is counted: the two are not
    /// acknowledgements of the same thing, whatever identity they share.
    AdmissionConflict {
        /// What the counted votes accepted.
        counted: Digest32,
    },
}

/// Which learning predicate holds over a vote set: [`Learned`] without
/// the dependencies, for a caller that needs only the path (task-d60,
/// step 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LearnedBy {
    /// The fast predicate.
    Fast,
    /// The slow predicate, and not the fast one.
    Slow,
}

/// A learned decision for the command.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Learned {
    /// Fast path: the leader's order confirmed by dependency paths.
    Fast {
        /// Dependencies (the leader's).
        deps: Vec<CommandId>,
    },
    /// Slow path: the leader's order adopted by a majority.
    Slow {
        /// Dependencies (the leader's).
        deps: Vec<CommandId>,
    },
}

impl Learned {
    /// The learned dependencies.
    pub fn deps(&self) -> &[CommandId] {
        match self {
            Learned::Fast { deps } | Learned::Slow { deps } => deps,
        }
    }
}

/// One ballot's acknowledgements for one command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct VoteSet {
    config: BallotConfiguration,
    command: CommandId,
    leader: Option<FastAck>,
    fast: BTreeMap<ReplicaId, FastAck>,
    slow: BTreeSet<ReplicaId>,
    admission: Option<Digest32>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VoteSet {
    /// An empty vote set for `command` under `config`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == empty(config@, command) && r.inv()))]
    pub const fn new(config: BallotConfiguration, command: CommandId) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            config.lemma_valid();
        }
        VoteSet {
            config,
            command,
            leader: None,
            fast: BTreeMap::new(),
            slow: BTreeSet::new(),
            admission: None,
        }
    }

    /// The admission every counted vote accepted this command under,
    /// once anything has been counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.admission))]
    pub const fn admission(&self) -> Option<Digest32> {
        self.admission
    }

    /// The leader proposal, once received.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            (r is Some) == (self@.proposal is Some),
            r is Some ==> *r->0 == self@.proposal->0,
    ))]
    pub const fn proposal(&self) -> Option<&FastAck> {
        self.leader.as_ref()
    }

    /// Voters whose acknowledgement was counted (leader included).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            forall|v: ReplicaId| #[trigger] r@.contains(v)
                <==> self@.acked.contains_key(v) || self@.adopted.contains(v)
                || (self@.proposal is Some && v == self@.policy.ballot.leader),
    ))]
    pub fn voted(&self) -> BTreeSet<ReplicaId> {
        let mut out = self.slow.clone();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                btree_set_inv(&out),
                iter.seq().unref().to_set() == self.fast@.dom(),
                out@ == self.slow@.union(iter.seq().unref().take(iter.index()).to_set()),
                iter.index() == iter.seq().len() ==> out@ == self.slow@.union(self.fast@.dom()),
        ))]
        for replica in self.fast.keys() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_next(iter.seq().unref(), iter.index());
            }
            out.insert(*replica);
        }
        if let Some(leader) = &self.leader {
            out.insert(leader.replica);
        }
        out
    }

    /// Count a vote, or reject it with the reason. A replica may contribute
    /// one fast acknowledgement and one adoption acknowledgement (the
    /// prototype keeps them in separate sets); a second of the same kind
    /// is a duplicate.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == after(old(self)@, vote),
            match r {
                Ok(()) => refusal(old(self)@, vote) is None,
                Err(error) => refusal(old(self)@, vote) == Some(error),
            },
    ))]
    pub fn add(&mut self, vote: Vote) -> Result<(), VoteError> {
        if let Some(refused) = self.refuses(&vote) {
            return Err(refused);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_counted_valid(self@, vote);
        }
        self.admission = Some(vote.admission());
        match vote {
            Vote::Fast(ack) => {
                if ack.replica == self.config.leader() {
                    self.leader = Some(ack);
                } else {
                    self.fast.insert(ack.replica, ack);
                }
            }
            Vote::Slow(ack) => {
                self.slow.insert(ack.replica);
            }
        }
        Ok(())
    }

    /// Why `vote` cannot be counted, if it cannot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => requires self.inv(), ensures r == refusal(self@, *vote)))]
    fn refuses(&self, vote: &Vote) -> Option<VoteError> {
        if vote.command() != self.command {
            return Some(VoteError::WrongCommand);
        }
        if vote.ballot() != self.config.ballot() {
            return Some(VoteError::WrongBallot);
        }
        let replica = vote.replica();
        if !self.config.is_voter(&replica) {
            return Some(VoteError::NotAVoter);
        }
        // One command is one set of attested facts. A vote for the same
        // identity under other facts is not a second opinion about this
        // command; it is a vote about a different one, and counting it
        // would let a quorum form for a command no quorum agreed on.
        match self.admission {
            Some(counted) if counted != vote.admission() => {
                return Some(VoteError::AdmissionConflict { counted });
            }
            _ => {}
        }
        match vote {
            Vote::Fast(ack) if replica == self.config.leader() => {
                if ack.seqnum.is_none() {
                    return Some(VoteError::MissingSequence);
                }
                if self.leader.is_some() {
                    return Some(VoteError::Duplicate);
                }
            }
            Vote::Fast(ack) => {
                if ack.seqnum.is_some() {
                    return Some(VoteError::ForgedProposal);
                }
                if !self.config.fast_eligible(&replica) {
                    return Some(VoteError::NotInFastSet);
                }
                if self.fast.contains_key(&replica) {
                    return Some(VoteError::Duplicate);
                }
            }
            // The leader's own adoption counts like anyone's: it says the
            // leader's acceptance row is durable, which its proposal does
            // not (task-d19).
            Vote::Slow(_) => {
                if self.slow.contains(&replica) {
                    return Some(VoteError::Duplicate);
                }
            }
        }
        None
    }

    /// The conservative slow predicate only (task-24 learner): the leader
    /// proposal adopted by a majority.
    ///
    /// Only adoption acknowledgements count toward that majority, never a
    /// fast acknowledgement, whatever dependencies it carries, and never
    /// the leader's proposal by itself (task-d19): an adoption is a
    /// durable ACCEPT copy at this ballot, which any later majority of
    /// recovery reports holds and selection keeps, and neither a fast-set
    /// member's PRE-ACCEPT nor the leader's proposal row is. The leader
    /// counts once its own adoption, published when its acceptance row is
    /// durable, has arrived.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            (r is Some) == self@.learned_slow(),
            r is Some ==> r->0 is Slow && deps_of(r->0)@ == self@.proposal->0.deps@,
    ))]
    pub fn learned_slow(&self) -> Option<Learned> {
        let leader = self.leader.as_ref()?;
        self.learned_slow_by()?;
        Some(Learned::Slow {
            deps: leader.deps.clone(),
        })
    }

    /// [`VoteSet::learned_slow`]'s path, without cloning the
    /// dependencies.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (if self@.learned_slow() { Some(LearnedBy::Slow) } else { None })))]
    pub fn learned_slow_by(&self) -> Option<LearnedBy> {
        self.leader.as_ref()?;
        if self.slow.len() < self.config.slow_size() {
            return None;
        }
        Some(LearnedBy::Slow)
    }

    /// Whether `replica` has acknowledged the leader's proposal of this
    /// command: an adoption acknowledgement, which a follower publishes
    /// only once it holds the proposal.
    ///
    /// A fast acknowledgement does not say as much. A follower publishes
    /// it when the payload arrives, with no sequence number, before and
    /// independently of any proposal, so it is no evidence that the
    /// proposal ever reached that follower (task-d07).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.adopted.contains(*replica),
    ))]
    pub fn adopted_by(&self, replica: &ReplicaId) -> bool {
        self.slow.contains(replica)
    }

    /// The learning predicate over the counted votes. Fast learning is
    /// preferred when both hold; both need the leader proposal.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            (r is Some) == (self@.learned() is Some),
            r is Some ==> (r->0 is Fast) == self@.learned_fast(),
            r is Some ==> deps_of(r->0)@ == self@.proposal->0.deps@,
    ))]
    pub fn learned(&self) -> Option<Learned> {
        let by = self.learned_by()?;
        let deps = self.leader.as_ref()?.deps.clone();
        Some(match by {
            LearnedBy::Fast => Learned::Fast { deps },
            LearnedBy::Slow => Learned::Slow { deps },
        })
    }

    /// [`VoteSet::learned`]'s path, without cloning the dependencies:
    /// what the learner asks of every command at ACCEPT on each pass.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.learned(),
    ))]
    pub fn learned_by(&self) -> Option<LearnedBy> {
        let leader = self.leader.as_ref()?;
        let mut agreeing = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self@.proposal == Some(*leader),
                iter.seq().len() == self.fast.len(),
                counts(self@, iter.seq(), iter.index(), agreeing as int),
        ))]
        for (_replica, ack) in self.fast.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_counts_next(self@, iter.seq(), iter.index(), agreeing as int);
            }
            if ack.path == leader.path && same_set(&ack.deps, &leader.deps) {
                agreeing += 1;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_fast_size(self@.policy);
        }
        // The leader's proposal is the acknowledgement that is left.
        if agreeing >= self.config.fast_size() - 1 {
            return Some(LearnedBy::Fast);
        }
        self.learned_slow_by()
    }
}

impl VoteSet {
    /// Why the fast predicate fails over the votes counted so far
    /// (task-d62), or `None` with no leader proposal to compare with.
    ///
    /// Read when a command decided on the slow path executes, it says
    /// what the fast path lacked by then, which is later than the slow
    /// decision: acknowledgements that agreed and arrived after it make
    /// [`MissedFast::SlowFirst`], since the predicate then holds. The
    /// others look at the fast set less the leader. When too few of its
    /// acknowledgements are absent for them to make up the quorum, a
    /// disagreeing one decided it: [`MissedFast::Path`] if any differed
    /// in its path, else [`MissedFast::Deps`]. Otherwise an absent one
    /// did: [`MissedFast::Missing`].
    pub fn missed_fast(&self) -> Option<MissedFast> {
        let leader = self.leader.as_ref()?;
        if matches!(self.learned(), Some(Learned::Fast { .. })) {
            return Some(MissedFast::SlowFirst);
        }
        let (mut agree, mut absent, mut path) = (0usize, 0usize, 0usize);
        for replica in self.config.fast_set() {
            if *replica == leader.replica {
                continue;
            }
            match self.fast.get(replica) {
                None => absent += 1,
                Some(a) if a.path != leader.path => path += 1,
                Some(a) if !same_set(&a.deps, &leader.deps) => {}
                Some(_) => agree += 1,
            }
        }
        let needed = self.config.fast_size().saturating_sub(1);
        Some(if agree + absent >= needed {
            MissedFast::Missing
        } else if path > 0 {
            MissedFast::Path
        } else {
            MissedFast::Deps
        })
    }
}

/// Why a command was not decided on the fast path (task-d62).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MissedFast {
    /// A fast-set acknowledgement saw another conflict path than the
    /// leader's.
    Path,
    /// A fast-set acknowledgement saw the leader's path but other direct
    /// dependencies.
    Deps,
    /// A fast-set acknowledgement the quorum needed had not arrived when
    /// the command executed.
    Missing,
    /// The fast quorum formed after the slow one had decided.
    SlowFirst,
}

/// What a voter's fast path did (task-d62), counted since its role
/// began; the role hands them over and starts again.
///
/// The `missed_*` counts classify every command the voter established
/// on the slow path, so they add up to those commands; a command whose
/// votes this voter did not count, or a run forced onto the slow path,
/// is [`FastPathCounts::missed_unclassified`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FastPathCounts {
    /// [`MissedFast::Path`].
    pub missed_path: u64,
    /// [`MissedFast::Deps`].
    pub missed_deps: u64,
    /// [`MissedFast::Missing`].
    pub missed_missing: u64,
    /// [`MissedFast::SlowFirst`].
    pub missed_slow_first: u64,
    /// Established on the slow path with no reason this voter could read.
    pub missed_unclassified: u64,
    /// Fast acknowledgements this voter sent as a fast-set follower.
    pub acks: u64,
    /// Of them, those sent while task-d34's `reordered` marker held this
    /// voter's path off every leader path. The marker is gone (task-d67),
    /// so this stays zero; it is kept so a reading keeps its shape.
    pub acks_reordered: u64,
}

impl FastPathCounts {
    /// Count a command established on the slow path, for `reason`.
    pub const fn missed(&mut self, reason: Option<MissedFast>) {
        match reason {
            Some(MissedFast::Path) => self.missed_path += 1,
            Some(MissedFast::Deps) => self.missed_deps += 1,
            Some(MissedFast::Missing) => self.missed_missing += 1,
            Some(MissedFast::SlowFirst) => self.missed_slow_first += 1,
            None => self.missed_unclassified += 1,
        }
    }

    /// Add `other`'s counts to these.
    pub const fn add(&mut self, other: &FastPathCounts) {
        self.missed_path += other.missed_path;
        self.missed_deps += other.missed_deps;
        self.missed_missing += other.missed_missing;
        self.missed_slow_first += other.missed_slow_first;
        self.missed_unclassified += other.missed_unclassified;
        self.acks += other.acks;
        self.acks_reordered += other.acks_reordered;
    }
}

/// The reasons of commands established on the slow path, held from the
/// role's execution of each until its driver counts the establishment
/// (task-d62): a driver holding a group's establishments until the group
/// materializes counts one when it carries it out, and the reason waits
/// here for it.
///
/// Bounded: past `bound` the oldest is dropped, and its command, if its
/// establishment is ever carried out, counts as unclassified.
#[derive(Clone, Debug, Default)]
pub struct MissedLog {
    held: VecDeque<(CommandId, Option<MissedFast>)>,
}

impl MissedLog {
    /// Hold `reason` for `command`, established on the slow path.
    pub fn note(&mut self, command: CommandId, reason: Option<MissedFast>, bound: usize) {
        while self.held.len() >= bound.max(1) {
            self.held.pop_front();
        }
        self.held.push_back((command, reason));
    }

    /// The reason held for `command`, taken. Establishments are carried
    /// out in the order they were made, so it is near the front.
    pub fn take(&mut self, command: &CommandId) -> Option<MissedFast> {
        let at = self.held.iter().position(|(c, _)| c == command)?;
        self.held.remove(at).and_then(|(_, reason)| reason)
    }
}

/// Dependency sets compare as sets (prototype `Dep.Equals`).
///
/// Two lists in the same order are the same set without building either,
/// which is the common case: every voter derives a command's dependencies
/// the same way. Short lists are compared by membership both ways, which
/// allocates nothing; only long ones in another order are built into sets
/// (task-d60, step 4: the learner compares every fast acknowledgement's
/// dependencies with the leader's on each pass).
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (a@.to_set() == b@.to_set())))]
pub fn same_set(a: &[CommandId], b: &[CommandId]) -> bool {
    if a == b {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(a@ =~= b@);
        }
        return true;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(a@.to_set() == b@.to_set() <==> a@.to_set().subset_of(b@.to_set())
            && b@.to_set().subset_of(a@.to_set())) by {
            if a@.to_set().subset_of(b@.to_set()) && b@.to_set().subset_of(a@.to_set()) {
                assert(a@.to_set() =~= b@.to_set());
            }
        }
    }
    within(a, b) && within(b, a)
}

/// Whether every command of `a` is in `b`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == a@.to_set().subset_of(b@.to_set())))]
fn within(a: &[CommandId], b: &[CommandId]) -> bool {
    if b.len() <= 16 {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == a@,
                forall|i: int| 0 <= i < iter.index() ==> b@.contains(#[trigger] a@[i]),
        ))]
        for x in a {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(a@[iter.index()] == *x);
                assert(a@.to_set().contains(*x));
            }
            if !b.contains(x) {
                return false;
            }
        }
        return true;
    }
    let mut known: BTreeSet<&CommandId> = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == b@,
            btree_set_inv(&known),
            forall|y: &CommandId| #[trigger] known@.contains(y)
                <==> b@.take(iter.index()).to_set().contains(*y),
    ))]
    for y in b {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(b@, iter.index());
            assert(b@[iter.index()] == *y);
        }
        known.insert(y);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(b@.take(b@.len() as int) =~= b@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == a@,
            btree_set_inv(&known),
            forall|y: &CommandId| #[trigger] known@.contains(y) <==> b@.contains(*y),
            forall|i: int| 0 <= i < iter.index() ==> b@.contains(#[trigger] a@[i]),
    ))]
    for x in a {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(a@[iter.index()] == *x);
            assert(a@.to_set().contains(*x));
        }
        if !known.contains(&x) {
            return false;
        }
    }
    true
}
