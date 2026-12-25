//! That what a caller is answered is what the command's execution produced
//! (task-d140; TIP-0002, S5).
#![allow(missing_docs)]

use coord_consensus::quorum::proof::Policy;
pub use coord_consensus::vote::proof::{Count, counted, empty, refusal};
use coord_core::capability::proof::Release;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{ExecutionPosition, KvRevision};
use vstd::prelude::*;

pub use super::trusted::{nothing_digest, nothing_response};
use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    coord_types::ids::proof::digest32::lemma_ordered,
}

/// What an execution of a command produced, its response aside.
pub ghost struct Produced {
    pub position: ExecutionPosition,
    pub revision: Option<KvRevision>,
    pub digest: Digest32,
}

pub open spec fn released_as(release: Release) -> Produced {
    Produced {
        position: release.established@.position,
        revision: release.established@.revision,
        digest: release.established@.result_digest,
    }
}

pub open spec fn nothing_at(position: ExecutionPosition) -> Produced {
    Produced { position, revision: None, digest: nothing_digest() }
}

/// A final release of a command that was decided as nothing.
pub open spec fn is_nothing(release: Release) -> bool {
    &&& !release.speculative
    &&& released_as(release) == nothing_at(release.established@.position)
    &&& release.response == nothing_response()
}

impl Said {
    pub open spec fn produced(self) -> Produced {
        Produced { position: self.position, revision: self.revision, digest: self.result_digest }
    }
}

impl Differs {
    pub open spec fn is_any(self) -> bool {
        self.position || self.revision || self.result_digest || self.response
    }
}

/// What a pending command holds.
pub ghost struct Case {
    pub admission: Digest32,
    pub votes: Count,
    pub release: Option<Release>,
    pub from_record: bool,
    pub marked: bool,
}

impl View for Held {
    type V = Case;

    open(in crate::outcome) spec fn view(&self) -> Case {
        Case {
            admission: self.admission,
            votes: self.votes@,
            release: match self.released {
                Some(held) => Some(held.1@),
                None => None,
            },
            from_record: self.from_record,
            marked: self.marked,
        }
    }
}

impl Held {
    pub open(in crate::outcome) spec fn inv(self) -> bool {
        self.votes.inv()
    }
}

impl Case {
    pub open spec fn new(
        policy: Policy,
        command: CommandId,
        admission: Digest32,
        marked: bool,
    ) -> Case {
        Case { admission, votes: empty(policy, command), release: None, from_record: false, marked }
    }

    pub open spec fn is_learned(self) -> bool {
        self.votes.learned() is Some
    }

    /// `release` says what the one held does.
    pub open spec fn agrees(self, release: Release) -> bool {
        self.release matches Some(held) ==> released_as(held) == released_as(release)
            && held.response == release.response
    }

    pub open spec fn hears(self, release: Release) -> Case {
        if self.release is Some && release.speculative && !self.release->0.speculative {
            self
        } else {
            Case { release: Some(release), ..self }
        }
    }

    /// Whether a final release alone answers the command.
    pub open spec fn rests_on(self, release: Release) -> bool {
        is_nothing(release) || (self.marked && !release.speculative && release.admission == Some(
            self.admission,
        ))
    }

    pub open spec fn ruling(self) -> Ruling {
        match self.release {
            None => if self.is_learned() || self.marked {
                Ruling::Hold(HoldReason::AwaitingRelease)
            } else {
                Ruling::Hold(HoldReason::AwaitingVotes)
            },
            Some(release) => if self.is_learned() {
                Ruling::Answer {
                    speculative: release.speculative,
                    fast: self.votes.learned() == Some(LearnedBy::Fast),
                    learned: true,
                }
            } else if self.rests_on(release) {
                Ruling::Answer {
                    speculative: false,
                    fast: release.established@.fast_path,
                    learned: false,
                }
            } else if self.marked {
                Ruling::Hold(HoldReason::ReleaseNotAnswerable)
            } else {
                Ruling::Hold(HoldReason::AwaitingVotes)
            },
        }
    }

    /// What `ruling` says of a record of `own` with the bytes `response`.
    pub open spec fn rules_on_record(
        self,
        own: Produced,
        response: Seq<u8>,
        ruling: RecordRuling,
    ) -> bool {
        let fast = self.votes.learned() == Some(LearnedBy::Fast);
        match self.release {
            Some(release) => if released_as(release) == own && release.response == response {
                ruling == RecordRuling::Answer { by: Corroboration::Release, fast }
            } else {
                ruling matches RecordRuling::Contradicted { release: said, differs }
                    && said.produced() == released_as(release) && differs.is_any()
            },
            None => if self.is_learned() {
                ruling == RecordRuling::Answer { by: Corroboration::Votes, fast }
            } else if self.from_record {
                ruling == RecordRuling::Answer { by: Corroboration::Record, fast }
            } else {
                ruling is Uncorroborated
            },
        }
    }

    /// Whether a final release is held of anything but a nothing.
    pub open spec fn denies_nothing(self) -> bool {
        self.release matches Some(release) && !release.speculative && !is_nothing(release)
    }
}

// ---- What was answered ----
impl View for Answered {
    type V = Option<Produced>;

    open(in crate::outcome) spec fn view(&self) -> Option<Produced> {
        match self.said {
            Some(said) => Some(said.produced()),
            None => None,
        }
    }
}

/// What was answered, as an execution at `position` if it names none.
pub open spec fn at_position(answered: Option<Produced>, position: ExecutionPosition) -> Produced {
    match answered {
        Some(produced) => produced,
        None => nothing_at(position),
    }
}

/// `produced` is what was answered.
pub open spec fn agrees_with(answered: Option<Produced>, produced: Produced) -> bool {
    at_position(answered, produced.position) == produced
}

// ---- A command's history at one ballot ----
/// What the collector hears of a command.
pub ghost enum Heard {
    Vote(Vote),
    /// A release of the leader's.
    Release(Release),
    /// This node's record of its execution.
    Record { own: Produced, response: Seq<u8> },
    /// A voter says that it was decided as nothing.
    Nothing,
    /// The record may settle it alone.
    AskRecord,
}

/// Where a command stands at its collector.
pub ghost enum Standing {
    Pending(Case),
    /// Answered, by what execution if one is known.
    Answered(Option<Produced>),
}

/// Says what an execution of the command produced, for certain: a release
/// that follows it, this node's record of it, or a voter that says that it
/// was decided as nothing, which names no position.
pub open spec fn testifies(heard: Heard) -> Option<Option<Produced>> {
    match heard {
        Heard::Release(release) => if release.speculative {
            None
        } else {
            Some(Some(released_as(release)))
        },
        Heard::Record { own, .. } => Some(Some(own)),
        Heard::Nothing => Some(None),
        _ => None,
    }
}

/// Two testimonies that one execution can give.
pub open spec fn compatible(a: Option<Produced>, b: Option<Produced>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a == b,
        (Some(a), None) => a == nothing_at(a.position),
        (None, Some(b)) => b == nothing_at(b.position),
        (None, None) => true,
    }
}

/// Once what is held answers the command, it is answered.
pub open spec fn settled(case: Case) -> Standing {
    if case.ruling() is Answer {
        Standing::Answered(Some(released_as(case.release->0)))
    } else {
        Standing::Pending(case)
    }
}

/// Where `heard` takes a command, or `None` where the collector takes
/// nothing from it: what contradicts what it has, which it reports, a vote
/// that doesn't count, and a record that nothing speaks for.
pub open spec fn taken(standing: Standing, heard: Heard) -> Option<Standing> {
    match (standing, heard) {
        (Standing::Pending(case), Heard::Vote(vote)) => if refusal(case.votes, vote) is None {
            Some(settled(Case { votes: counted(case.votes, vote), ..case }))
        } else {
            None
        },
        (Standing::Pending(case), Heard::Release(release)) => if case.agrees(release) {
            Some(settled(case.hears(release)))
        } else {
            None
        },
        (Standing::Pending(case), Heard::Record { own, response }) => if exists|
            ruling: RecordRuling,
        | #[trigger]
            case.rules_on_record(own, response, ruling) && ruling is Answer {
            Some(Standing::Answered(Some(own)))
        } else {
            None
        },
        (Standing::Pending(case), Heard::Nothing) => if case.denies_nothing() {
            None
        } else {
            Some(Standing::Answered(None))
        },
        (Standing::Pending(case), Heard::AskRecord) => Some(
            Standing::Pending(Case { from_record: true, ..case }),
        ),
        (Standing::Answered(said), Heard::Release(release)) => if agrees_with(
            said,
            released_as(release),
        ) {
            Some(
                Standing::Answered(
                    if release.speculative {
                        said
                    } else {
                        Some(released_as(release))
                    },
                ),
            )
        } else {
            None
        },
        (Standing::Answered(said), Heard::Nothing) => if compatible(said, None) {
            Some(standing)
        } else {
            None
        },
        // Neither is read of a command that was answered.
        (Standing::Answered(_), _) => None,
    }
}

/// Where a command stands after `all`, each of which was taken.
pub open spec fn after(first: Case, all: Seq<Heard>) -> Option<Standing>
    decreases all.len(),
{
    if all.len() == 0 {
        Some(Standing::Pending(first))
    } else {
        match after(first, all.drop_last()) {
            Some(standing) => taken(standing, all.last()),
            None => None,
        }
    }
}

/// What a command's standing says of its execution agrees with every
/// testimony taken.
pub open spec fn accounts(standing: Standing, all: Seq<Heard>) -> bool {
    forall|i: int|
        0 <= i < all.len() && testifies(#[trigger] all[i]) is Some ==> match standing {
            Standing::Pending(case) => case.release is Some && testifies(all[i])->0 == Some(
                released_as(case.release->0),
            ),
            Standing::Answered(said) => compatible(said, testifies(all[i])->0) && (said is None
                ==> testifies(all[i])->0 is None),
        }
}

pub proof fn lemma_accounts(first: Case, all: Seq<Heard>)
    requires
        after(first, all) is Some,
        first.release is None,
    ensures
        accounts(after(first, all)->0, all),
        after(first, all)->0 matches Standing::Pending(case) ==> {
            &&& case.release matches Some(release) ==> !is_nothing(release)
            &&& case.release matches Some(release) ==> release.speculative ==> forall|i: int|
                0 <= i < all.len() ==> testifies(#[trigger] all[i]) is None
        },
    decreases all.len(),
{
    if all.len() > 0 {
        let before = all.drop_last();
        lemma_accounts(first, before);
        assert forall|i: int| 0 <= i < before.len() implies before[i] == all[i] by {}
        let was = after(first, before)->0;
        let now = after(first, all)->0;
        assert(taken(was, all.last()) == Some(now));
        assert forall|i: int| 0 <= i < all.len() && testifies(#[trigger] all[i]) is Some implies {
            i < before.len() || all[i] == all.last()
        } by {}
    }
}

/// Whatever a collector takes about a command in one ballot, and in whatever
/// order, says one thing of its execution: any two final releases, records
/// and voters' words for a nothing agree with each other, and with what was
/// answered. One that would not is not taken, but reported.
pub proof fn theorem_one_outcome(first: Case, all: Seq<Heard>, i: int, j: int)
    requires
        after(first, all) is Some,
        first.release is None,
        0 <= i < all.len(),
        0 <= j < all.len(),
        testifies(all[i]) is Some,
        testifies(all[j]) is Some,
    ensures
        compatible(testifies(all[i])->0, testifies(all[j])->0),
        after(first, all)->0 matches Standing::Answered(said) ==> compatible(
            said,
            testifies(all[i])->0,
        ),
{
    lemma_accounts(first, all);
}

/// `heard` says what `outcome` says of the command's execution, if it says
/// anything of it.
pub open spec fn says_so(heard: Heard, outcome: Produced) -> bool {
    match heard {
        Heard::Release(release) => released_as(release) == outcome,
        Heard::Record { own, .. } => own == outcome,
        Heard::Nothing => outcome == nothing_at(outcome.position),
        _ => true,
    }
}

/// So a caller is answered with the outcome of the command, if every source
/// the collector took anything from says that outcome.
pub proof fn theorem_the_answer_is_the_outcome(first: Case, all: Seq<Heard>, outcome: Produced)
    requires
        after(first, all) is Some,
        first.release is None,
        forall|i: int| 0 <= i < all.len() ==> says_so(#[trigger] all[i], outcome),
    ensures
        match after(first, all)->0 {
            Standing::Pending(case) => case.release matches Some(release) ==> released_as(release)
                == outcome,
            Standing::Answered(said) => compatible(said, Some(outcome)),
        },
    decreases all.len(),
{
    if all.len() > 0 {
        let before = all.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies says_so(
            #[trigger] before[i],
            outcome,
        ) by {
            assert(before[i] == all[i]);
        }
        theorem_the_answer_is_the_outcome(first, before, outcome);
        assert(says_so(all[all.len() - 1], outcome));
    }
}

} // verus!
