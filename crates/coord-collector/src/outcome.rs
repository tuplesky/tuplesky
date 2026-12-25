//! What settles a command at its collector, and by what (`spec/collector-v1.md`,
//! *Release*).
//!
//! There are four ways. A command ends with the leader's release once this
//! collector learned it from the votes, or with a final release alone where
//! the voters send no votes for it (task-d100) or where the release says that
//! it was decided as nothing. It ends with this node's own record of its
//! execution once a vote, a release or a voter's refusal speaks for that
//! (task-c02, task-d22). And it ends as nothing once a voter says that it was
//! decided so (task-d121).
//!
//! All four say what one execution produced, so what comes later is compared
//! with what was answered, and what contradicts it is reported.
use coord_consensus::same_key as same_bytes;
use coord_consensus::{BallotConfiguration, LearnedBy, Vote, VoteError, VoteSet};
use coord_core::capability::ReleasedResult;
use coord_storage::retry::{decided_nothing_digest, decided_nothing_response};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ConfigurationEpoch, ExecutionPosition, KvRevision, ReplicaId};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
mod trusted;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// What a release still waits for.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldReason {
    /// The learning predicate does not hold over counted votes.
    AwaitingVotes,
    /// The leader's release-gate result has not arrived.
    AwaitingRelease,
    /// A voter refused the submission in a way only the command's
    /// durable record can answer: it holds the command under other
    /// admission facts, or executed it long ago and forgot its payload
    /// (task-d22). The entry is settled from this node's record.
    AwaitingRecord,
    /// A command answered on the release alone holds a release it may
    /// not be answered on (task-d100, step A): a speculative one, or one
    /// naming another admission than the one it was submitted under. It
    /// is settled from this node's record against that release, or by a
    /// voter's refusal, as one holding a release without learning is.
    ReleaseNotAnswerable,
}

/// What one side of a [`Mismatch`](crate::Mismatch) says the command produced.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Said {
    /// The release it came from; `None` for this node's own record of the
    /// command, which nobody released.
    pub release: Option<ReleaseOrigin>,
    /// Execution position.
    pub position: ExecutionPosition,
    /// KV revision.
    pub revision: Option<KvRevision>,
    /// Result digest.
    pub result_digest: Digest32,
    /// Length in bytes of the response it carries.
    pub response_len: usize,
}

/// Where a released result came from.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReleaseOrigin {
    /// The replica that sent the release.
    pub sender: ReplicaId,
    /// Its configuration epoch.
    pub epoch: ConfigurationEpoch,
    /// Its ballot.
    pub ballot: Ballot,
    /// Whether it preceded materialization.
    pub speculative: bool,
}

/// Which compared fields of a [`Mismatch`](crate::Mismatch) differ. The
/// release's sender, epoch, ballot and speculative flag are shown, not
/// compared.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Differs {
    /// The execution positions.
    pub position: bool,
    /// The KV revisions.
    pub revision: bool,
    /// The result digests.
    pub result_digest: bool,
    /// The response bytes.
    pub response: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Differs {
    /// Whether any compared field differs.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.is_any()))]
    pub const fn any(&self) -> bool {
        self.position || self.revision || self.result_digest || self.response
    }
}

impl Differs {
    /// The names of the fields that differ, in a fixed order.
    pub fn names(&self) -> Vec<&'static str> {
        [
            (self.position, "position"),
            (self.revision, "revision"),
            (self.result_digest, "result digest"),
            (self.response, "response"),
        ]
        .into_iter()
        .filter_map(|(differs, name)| differs.then_some(name))
        .collect()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Said {
    /// What `released`, which `sender` sent, says.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.produced() == released_as(released@),
            r.response_len == released@.response.len(),
    ))]
    pub fn released(sender: ReplicaId, released: &ReleasedResult) -> Self {
        let established = released.established();
        Said {
            release: Some(ReleaseOrigin {
                sender,
                epoch: established.epoch(),
                ballot: established.ballot(),
                speculative: released.speculative(),
            }),
            position: established.position(),
            revision: established.revision(),
            result_digest: established.result_digest(),
            response_len: released.response().len(),
        }
    }

    /// The canonical refusal of a decided nothing (task-d121) at
    /// `position`: what a voter's `DecidedNothing` says, compared at the
    /// position a release names, since the refusal names none.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r.produced() == nothing_at(position),
    ))]
    pub fn decided_nothing(position: ExecutionPosition) -> Self {
        Said {
            release: None,
            position,
            revision: None,
            result_digest: decided_nothing_digest(),
            response_len: decided_nothing_response().len(),
        }
    }

    /// The fields of `self` and `other` that differ. `Said` carries only
    /// the length of a response, so the caller compares the bytes and says
    /// whether they are the `same`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.response == !same,
            r.is_any() <==> !(same && self.produced() == other.produced()),
    ))]
    pub fn differs(&self, other: &Said, same: bool) -> Differs {
        Differs {
            position: self.position != other.position,
            revision: self.revision != other.revision,
            result_digest: self.result_digest != other.result_digest,
            response: !same,
        }
    }
}

/// What a pending command holds: the votes counted for it and the leader's
/// release, under the configuration of one ballot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub struct Held {
    /// Digest of the admission this collector submitted the command
    /// with. Evidence counted for the command must agree with it: a
    /// voter that acknowledged the same identity under other attested
    /// facts did not acknowledge this request.
    admission: Digest32,
    votes: VoteSet,
    /// The leader's release, with the replica it came from.
    released: Option<(ReplicaId, ReleasedResult)>,
    /// Whether this node's durable record of the command may settle it
    /// with nothing of the collector's own to corroborate it: a voter
    /// refused it in a way only the record answers, it was asked for
    /// more than once, or a ballot change voided what it held (task-d22).
    from_record: bool,
    /// Whether it was submitted as answered on the leader's release
    /// alone (task-d100, step A): the voters send this frontend no
    /// evidence for it, so it is answered on a final release whose
    /// admission is the one it was submitted under.
    marked: bool,
}

/// What a pending command holds allows.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ruling {
    /// It waits.
    Hold(HoldReason),
    /// It is answered with the release held.
    Answer {
        /// Whether the release preceded materialization.
        speculative: bool,
        /// Whether the collector, or else the leader, learned it on the
        /// fast path.
        fast: bool,
        /// Whether this collector learned it, and not the leader alone.
        learned: bool,
    },
}

/// What speaks for this node's record of a command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Corroboration {
    /// A release held, which says the same.
    Release,
    /// The votes counted.
    Votes,
    /// Nothing but the record, which may settle it alone.
    Record,
}

/// What became of the record of a pending command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordRuling {
    /// The command is answered with the record.
    Answer {
        /// What speaks for it.
        by: Corroboration,
        /// Whether the collector learned it on the fast path.
        fast: bool,
    },
    /// Nothing speaks for it.
    Uncorroborated,
    /// The release held says otherwise.
    Contradicted {
        /// What the release says.
        release: Said,
        /// Where they differ.
        differs: Differs,
    },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Held {
    /// Nothing yet, for `command` submitted under `admission`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Case::new(quorum@, command, admission, marked),
    ))]
    pub fn new(
        quorum: BallotConfiguration,
        command: CommandId,
        admission: Digest32,
        marked: bool,
    ) -> Self {
        Held {
            admission,
            votes: VoteSet::new(quorum, command),
            released: None,
            from_record: false,
            marked,
        }
    }

    /// The admission the command was submitted under.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.admission))]
    pub fn admission(&self) -> Digest32 {
        self.admission
    }

    /// Whether it was submitted as answered on the release alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.marked))]
    pub fn marked(&self) -> bool {
        self.marked
    }

    /// The votes counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.votes))]
    pub fn votes(&self) -> &VoteSet {
        &self.votes
    }

    /// The release held, and who sent it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            (r is Some) == (self@.release is Some),
            r matches Some(held) ==> self@.release == Some(held.1@),
    ))]
    pub fn release(&self) -> Option<&(ReplicaId, ReleasedResult)> {
        self.released.as_ref()
    }

    /// Whether nothing that could answer the command arrived: no release,
    /// and not the votes that it takes.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == (self@.release is None && !self@.is_learned()),
    ))]
    pub fn waits_for_both(&self) -> bool {
        self.released.is_none() && self.votes.learned_by().is_none()
    }

    /// Whether to look for this node's record: one half of what answers the
    /// command arrived and not the other, or the record may settle it alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == (self@.from_record || self@.is_learned() != (self@.release is Some)),
    ))]
    pub fn may_settle_from_record(&self) -> bool {
        self.from_record || self.votes.learned_by().is_some() != self.released.is_some()
    }

    /// Count `vote`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Case { votes: final(self)@.votes, ..old(self)@ }),
            r is Ok ==> final(self)@.votes == counted(old(self)@.votes, vote)
                && refusal(old(self)@.votes, vote) is None,
            r matches Err(error) ==> final(self)@.votes == old(self)@.votes
                && refusal(old(self)@.votes, vote) == Some(error),
    ))]
    pub fn count(&mut self, vote: Vote) -> Result<(), VoteError> {
        self.votes.add(vote)
    }

    /// Hold `released` too, which the leader sent: whether it says what the
    /// one already held does. A final release is kept over a speculative
    /// one, and one that names another admission changes which is held, for
    /// a marked command to be answered on.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            r == old(self)@.agrees(released@),
            final(self)@ == (if r { old(self)@.hears(released@) } else { old(self)@ }),
    ))]
    pub fn hear(&mut self, sender: ReplicaId, released: ReleasedResult) -> bool {
        if let Some((_, held)) = &self.released {
            let same = same_bytes(held.response(), released.response());
            let differs =
                Said::released(sender, held).differs(&Said::released(sender, &released), same);
            if differs.any() {
                return false;
            }
            if released.speculative() && !held.speculative() {
                return true;
            }
        }
        self.released = Some((sender, released));
        true
    }

    /// Whether the command may be answered with the release held.
    ///
    /// Both the collector's learning predicate and the leader's release must
    /// hold. For a marked command (task-d100, step A), the leader's release
    /// alone, once it is final and names the admission the command was
    /// submitted under: the leader released it only after learning it over
    /// the same acknowledgements.
    ///
    /// So is a decided nothing's final release (task-d121, #325): the answer
    /// to a submission voters held while the command was a nothing below
    /// COMMIT. They never voted for it, so no learning predicate holds, and
    /// the release names the marker rather than the admission it was
    /// submitted under. Its response is the canonical refusal, which no other
    /// execution produces: it is definite from the leader alone, as one
    /// voter's `DecidedNothing` is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.ruling(),
    ))]
    pub fn ruling(&self) -> Ruling {
        let learned = self.votes.learned_by();
        let Some((_, released)) = &self.released else {
            return Ruling::Hold(match learned {
                None if !self.marked => HoldReason::AwaitingVotes,
                _ => HoldReason::AwaitingRelease,
            });
        };
        if let Some(by) = learned {
            return Ruling::Answer {
                speculative: released.speculative(),
                fast: matches!(by, LearnedBy::Fast),
                learned: true,
            };
        }
        if releases_a_nothing(released)
            || (self.marked
                && !released.speculative()
                && names_admission(released, &self.admission))
        {
            Ruling::Answer {
                speculative: false,
                fast: released.established().fast_path(),
                learned: false,
            }
        } else if self.marked {
            Ruling::Hold(HoldReason::ReleaseNotAnswerable)
        } else {
            Ruling::Hold(HoldReason::AwaitingVotes)
        }
    }

    /// Whether the command may be answered with this node's own record of
    /// its execution, which says `own` with the bytes `response`.
    ///
    /// When a release is held, the record must agree with it, and then it
    /// confirms what the missing votes would have: the command executed. When
    /// the learning predicate holds, the record supplies the response the
    /// missing release would have carried. With neither, the record settles
    /// only what [`Held::ask_the_record`] said it may.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures self@.rules_on_record(own.produced(), response@, r),
    ))]
    pub fn rule_on_record(&self, own: &Said, response: &[u8]) -> RecordRuling {
        let learned = self.votes.learned_by();
        let fast = matches!(learned, Some(LearnedBy::Fast));
        if let Some((sender, released)) = &self.released {
            let release = Said::released(*sender, released);
            let differs = release.differs(own, same_bytes(released.response(), response));
            if differs.any() {
                return RecordRuling::Contradicted { release, differs };
            }
            RecordRuling::Answer {
                by: Corroboration::Release,
                fast,
            }
        } else if learned.is_some() {
            RecordRuling::Answer {
                by: Corroboration::Votes,
                fast,
            }
        } else if self.from_record {
            RecordRuling::Answer {
                by: Corroboration::Record,
                fast,
            }
        } else {
            RecordRuling::Uncorroborated
        }
    }

    /// What contradicts a voter's word that the command was decided as
    /// nothing, if something held does: a final release of anything else,
    /// what it says and what the voter's word says at its position.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            (r is None) == !self@.denies_nothing(),
            r matches Some((release, own, differs)) ==> {
                &&& release.produced() == released_as(self@.release->0)
                &&& own.produced() == nothing_at(release.position)
                &&& differs.is_any()
            },
    ))]
    pub fn denies_nothing(&self) -> Option<(Said, Said, Differs)> {
        let Some((sender, released)) = &self.released else {
            return None;
        };
        if released.speculative() || releases_a_nothing(released) {
            return None;
        }
        let release = Said::released(*sender, released);
        let own = Said::decided_nothing(release.position);
        let same = same_bytes(released.response(), &decided_nothing_response());
        let differs = release.differs(&own, same);
        Some((release, own, differs))
    }

    /// This node's record may settle the command with nothing else to speak
    /// for it (task-d22).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Case { from_record: true, ..old(self)@ }),
    ))]
    pub fn ask_the_record(&mut self) {
        self.from_record = true;
    }

    /// Whether the record may.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.from_record))]
    pub fn asks_the_record(&self) -> bool {
        self.from_record
    }

    /// The ballot changed: what is held is void. A command that executed
    /// under the old ballot produces no evidence under the new one, so the
    /// record may settle it (task-d22).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).inv(),
            final(self)@ == (Case {
                votes: empty(quorum@, command),
                release: None,
                from_record: true,
                ..old(self)@
            }),
    ))]
    pub fn void(&mut self, quorum: BallotConfiguration, command: CommandId) {
        self.votes = VoteSet::new(quorum, command);
        self.released = None;
        self.from_record = true;
    }
}

/// What was answered, for what comes after it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Answered {
    /// The execution it was answered from. `None` for a decided nothing
    /// settled from one voter's `DecidedNothing` (task-d121): its canonical
    /// refusal names no position, and nothing here learned one.
    said: Option<Said>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Answered {
    /// Answered with what `said` says.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == Some(said.produced())))]
    pub fn with(said: Said) -> Self {
        Answered { said: Some(said) }
    }

    /// Answered with a voter's word that the command was decided as nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ is None))]
    pub fn nothing() -> Self {
        Answered { said: None }
    }

    /// Compare a release that says `release`, and gives the answer that was
    /// given if `same`. What it contradicts, if anything.
    ///
    /// A decided nothing answered from one voter named no position. So the
    /// release is compared with the canonical refusal at the position it
    /// names, and the first final one that agrees fixes that position for
    /// every later one (Astra on #328).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            (r is None) == (same && agrees_with(old(self)@, release.produced())),
            final(self)@ == (if r is None && is_final {
                Some(release.produced())
            } else {
                old(self)@
            }),
            r matches Some((own, differs)) ==> {
                &&& own.produced() == at_position(old(self)@, release.position)
                &&& differs.is_any()
            },
    ))]
    pub fn hear(&mut self, release: &Said, is_final: bool, same: bool) -> Option<(Said, Differs)> {
        let own = match self.said {
            Some(said) => said,
            None => Said::decided_nothing(release.position),
        };
        let differs = release.differs(&own, same);
        if differs.any() {
            return Some((own, differs));
        }
        if is_final {
            self.said = Some(own);
        }
        None
    }

    /// Compare a voter's word that the command was decided as nothing. What
    /// it contradicts, if anything: what was answered, and what the word
    /// says at its position.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            (r is None) == (self@ matches Some(said) ==> said == nothing_at(said.position)),
            r matches Some((said, own, differs)) ==> {
                &&& self@ == Some(said.produced())
                &&& own.produced() == nothing_at(said.position)
                &&& differs.is_any()
            },
    ))]
    pub fn denies_nothing(&self) -> Option<(Said, Said, Differs)> {
        let said = self.said?;
        let own = Said::decided_nothing(said.position);
        let differs = said.differs(&own, true);
        if differs.any() {
            Some((said, own, differs))
        } else {
            None
        }
    }
}

/// Whether `released` is a decided nothing's final release (task-d121):
/// the canonical refusal's bytes under its digest, which no other
/// execution's result reaches, and no revision, since it writes nothing. So
/// it says what a voter's `DecidedNothing` does ([`Said::decided_nothing`]).
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == is_nothing(released@)))]
fn releases_a_nothing(released: &ReleasedResult) -> bool {
    !released.speculative()
        && released.established().result_digest() == decided_nothing_digest()
        && released.established().revision().is_none()
        && same_bytes(released.response(), &decided_nothing_response())
}

/// Whether `released` names `admission`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == (released@.admission == Some(*admission)),
))]
fn names_admission(released: &ReleasedResult, admission: &Digest32) -> bool {
    match released.admission() {
        Some(named) => named == *admission,
        None => false,
    }
}
