//! That one floor is certified at a position, and that recovery finds the
//! highest (task-d138; design Sections 5.3, 23 G5).
#![allow(missing_docs)]

pub use coord_types::ids::proof::{configuration_epoch, digest32, execution_position, replica_id};
pub use coord_types::laws::lemma_take_next;
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;
pub use vstd::std_specs::btree::btree_set_inv;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
pub use crate::quorum::proof::{is_majority, majority_of, theorem_majorities_meet};

coord_types::verus_serde!(FloorCandidate);
coord_types::verus_serde!(Readiness);
coord_types::verus_serde!(ReadinessLedger, Serialize);
coord_types::verus_serde!(ActivatedFloor, Serialize);
coord_types::verus_serde!(Discovered, Serialize);
coord_types::verus_serde!(FloorLedger, Serialize);
coord_types::verus_eq!(Readiness);
coord_types::verus_eq!(ReadinessLedger);
coord_types::verus_partial_eq!(ActivatedFloor);
coord_types::verus_partial_eq!(Discovered);
coord_types::verus_partial_eq!(FloorLedger);
coord_types::verus_ord!(
    FloorCandidate,
    floor_candidate,
    |floor| -> (ConfigurationEpoch, ExecutionPosition, Digest32) {
        (floor.epoch, floor.position, floor.subject)
    },
    [
        broadcast use {
            configuration_epoch::lemma_ordered,
            execution_position::lemma_ordered,
            digest32::lemma_ordered,
        };
        lemma_candidate_key();
    ]
);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    configuration_epoch::lemma_ordered,
    execution_position::lemma_ordered,
    ExecutionPosition::lemma_number,
    digest32::lemma_ordered,
    replica_id::lemma_ordered,
}

#[verifier::external_type_specification]
pub struct ExReadinessError(ReadinessError);

#[verifier::external_type_specification]
pub struct ExActivationError(ActivationError);

#[verifier::external_type_specification]
pub struct ExFenceVerdict(FenceVerdict);

#[verifier::external_type_specification]
pub struct ExFloorConflict(FloorConflict);

#[verifier::external_type_specification]
pub struct ExFloorInstall(FloorInstall);

/// The order of a candidate's fields tells two candidates apart.
proof fn lemma_candidate_key()
    ensures
        obeys_cmp_concrete_eq::<(ConfigurationEpoch, ExecutionPosition, Digest32)>(),
{
    broadcast use {
        configuration_epoch::lemma_ordered,
        execution_position::lemma_ordered,
        digest32::lemma_ordered,
    };

    assert(obeys_cmp::<ConfigurationEpoch>());
    assert(obeys_cmp::<ExecutionPosition>());
    assert(obeys_cmp::<Digest32>());
}

/// What one voter promised never to vote from below.
pub struct Promise {
    pub voter: ReplicaId,
    pub epoch: ConfigurationEpoch,
    pub held: Option<FloorCandidate>,
}

/// `now` stands where `then` did or higher, and at one position names the same
/// checkpoint.
pub open spec fn stands(then: Option<FloorCandidate>, now: Option<FloorCandidate>) -> bool {
    then matches Some(was) ==> {
        &&& now matches Some(is)
        &&& is == was || is.position@ > was.position@
    }
}

impl Promise {
    pub open spec fn floor(self) -> int {
        match self.held {
            Some(candidate) => candidate.position@ as int,
            None => 0,
        }
    }

    /// The promise is still kept in `now`.
    pub open spec fn keeps(self, now: Promise) -> bool {
        &&& now.voter == self.voter
        &&& now.epoch == self.epoch
        &&& stands(self.held, now.held)
    }
}

impl View for ReadinessLedger {
    type V = Promise;

    open(in crate::floor) spec fn view(&self) -> Promise {
        Promise { voter: self.voter, epoch: self.epoch, held: self.held }
    }
}

/// A floor, and who promised to stand on it.
pub struct Certified {
    pub candidate: FloorCandidate,
    pub signers: Set<ReplicaId>,
}

impl View for ActivatedFloor {
    type V = Certified;

    open(in crate::floor) spec fn view(&self) -> Certified {
        Certified { candidate: self.candidate, signers: self.signers@ }
    }
}

/// The floor a replica holds.
pub struct Held {
    pub epoch: ConfigurationEpoch,
    pub floor: Option<ActivatedFloor>,
}

impl Held {
    pub open spec fn position(self) -> int {
        match self.floor {
            Some(floor) => floor@.candidate.position@ as int,
            None => 0,
        }
    }
}

impl View for FloorLedger {
    type V = Held;

    open(in crate::floor) spec fn view(&self) -> Held {
        Held { epoch: self.epoch, floor: self.held }
    }
}

/// Who signed any of `ready`.
pub open spec fn signers_of(ready: Seq<Readiness>) -> Set<ReplicaId> {
    ready.map_values(|r: Readiness| r.voter).to_set()
}

pub proof fn lemma_signers_next(ready: Seq<Readiness>, read: int)
    requires
        0 <= read < ready.len(),
    ensures
        signers_of(ready.take(read + 1)) == signers_of(ready.take(read)).insert(ready[read].voter),
{
    let voters = ready.map_values(|r: Readiness| r.voter);
    assert(ready.take(read + 1).map_values(|r: Readiness| r.voter) =~= voters.take(read + 1));
    assert(ready.take(read).map_values(|r: Readiness| r.voter) =~= voters.take(read));
    lemma_take_next(voters, read);
}

/// Where all of `ready` is for one candidate, whoever signed is ready for it.
pub proof fn lemma_signed(ready: Seq<Readiness>, candidate: FloorCandidate)
    requires
        forall|i: int| 0 <= i < ready.len() ==> (#[trigger] ready[i]).candidate == candidate,
    ensures
        forall|signer: ReplicaId| #[trigger]
            signers_of(ready).contains(signer) <==> ready.contains(
                Readiness { voter: signer, candidate },
            ),
{
    let voters = ready.map_values(|r: Readiness| r.voter);
    assert forall|signer: ReplicaId| #[trigger]
        signers_of(ready).contains(signer) implies ready.contains(
        Readiness { voter: signer, candidate },
    ) by {
        let i = choose|i: int| 0 <= i < voters.len() && voters[i] == signer;
        assert(ready[i] == Readiness { voter: signer, candidate });
    }
    assert forall|signer: ReplicaId|
        ready.contains(Readiness { voter: signer, candidate }) implies #[trigger] signers_of(
        ready,
    ).contains(signer) by {
        let i = choose|i: int|
            0 <= i < ready.len() && ready[i] == (Readiness { voter: signer, candidate });
        assert(voters[i] == signer);
    }
}

/// Who among `reports` is ready for `subject`.
pub open spec fn ready_among(reports: Seq<Readiness>, subject: Digest32) -> Set<ReplicaId> {
    signers_of(reports.filter(|r: Readiness| r.candidate.subject == subject))
}

pub proof fn lemma_ready_next(reports: Seq<Readiness>, read: int, subject: Digest32)
    requires
        0 <= read < reports.len(),
    ensures
        ready_among(reports.take(read + 1), subject) == if reports[read].candidate.subject
            == subject {
            ready_among(reports.take(read), subject).insert(reports[read].voter)
        } else {
            ready_among(reports.take(read), subject)
        },
{
    let of = |r: Readiness| r.candidate.subject == subject;
    let before = reports.take(read).filter(of);
    assert(reports.take(read + 1).drop_last() =~= reports.take(read));
    reveal(Seq::filter);
    if of(reports[read]) {
        let now = before.push(reports[read]);
        assert(reports.take(read + 1).filter(of) == now);
        assert(now.take(before.len() as int) =~= before);
        assert(now.take(before.len() as int + 1) =~= now);
        lemma_signers_next(now, before.len() as int);
    }
}

impl Discovered {
    /// Its evidence is every one of `reports` at its position, and its
    /// subjects are theirs.
    pub open spec fn holds(self, reports: Seq<Readiness>) -> bool {
        &&& self.evidence@ == reports.filter(|r: Readiness| r.candidate.position == self.position)
        &&& self.subjects@ == self.evidence@.map_values(|r: Readiness| r.candidate.subject).to_set()
    }

    /// It is what `reports` say of the highest position in them.
    pub open spec fn is_of(self, reports: Seq<Readiness>) -> bool {
        &&& self.holds(reports)
        &&& exists|i: int|
            0 <= i < reports.len() && (#[trigger] reports[i]).candidate.position == self.position
        &&& forall|i: int|
            0 <= i < reports.len() ==> (#[trigger] reports[i]).candidate.position@ <= self.position@
    }
}

pub proof fn lemma_found_next(found: Discovered, reports: Seq<Readiness>, read: int)
    requires
        0 <= read < reports.len(),
        found.holds(reports.take(read)),
    ensures
        ({
            let at = |r: Readiness| r.candidate.position == found.position;
            let now = reports.take(read + 1).filter(at);
            let subject = |r: Readiness| r.candidate.subject;
            if at(reports[read]) {
                &&& now == found.evidence@.push(reports[read])
                &&& now.map_values(subject).to_set() == found.subjects@.insert(
                    reports[read].candidate.subject,
                )
            } else {
                now == found.evidence@
            }
        }),
{
    let at = |r: Readiness| r.candidate.position == found.position;
    let subject = |r: Readiness| r.candidate.subject;
    assert(reports.take(read + 1).drop_last() =~= reports.take(read));
    reveal(Seq::filter);
    if at(reports[read]) {
        let was = found.evidence@.map_values(subject);
        let now = found.evidence@.push(reports[read]).map_values(subject);
        assert(now =~= was.push(subject(reports[read])));
        assert(now.take(was.len() as int) =~= was);
        assert(now.take(was.len() as int + 1) =~= now);
        lemma_take_next(now, was.len() as int);
    }
}

pub proof fn lemma_found_none(found: Discovered, reports: Seq<Readiness>)
    requires
        found.evidence@.len() == 0,
        found.subjects@.is_empty(),
    ensures
        found.holds(reports.take(0)),
{
    let at = |r: Readiness| r.candidate.position == found.position;
    let subject = |r: Readiness| r.candidate.subject;
    reports.take(0).lemma_filter_len(at);
    assert(reports.take(0).filter(at) =~= found.evidence@);
    assert(found.evidence@.map_values(subject).to_set() =~= found.subjects@);
}

/// The member of a set of one, which `all` lists.
pub proof fn lemma_only_member(set: Set<Digest32>, all: Seq<Digest32>)
    requires
        set.len() == 1,
        all.len() == 1,
        all.to_set() == set,
    ensures
        set == set![all[0]],
{
    assert(all.to_set() =~= set![all[0]]) by {
        assert(all.contains(all[0]));
    }
}

/// What one voter held, from its first row on.
pub open spec fn kept(rows: Seq<Option<FloorCandidate>>) -> bool {
    forall|i: int, j: int|
        0 <= i <= j < rows.len() ==> stands(#[trigger] rows[i], #[trigger] rows[j])
}

/// Rows that each stand on the one before make such a history: `record` is the
/// only way from one to the next.
pub proof fn theorem_history(rows: Seq<Option<FloorCandidate>>)
    requires
        forall|i: int| 0 <= i < rows.len() - 1 ==> stands(#[trigger] rows[i], rows[i + 1]),
    ensures
        kept(rows),
{
    assert forall|i: int, j: int| 0 <= i <= j < rows.len() implies stands(
        #[trigger] rows[i],
        #[trigger] rows[j],
    ) by {
        lemma_stands(rows, i, j);
    }
}

proof fn lemma_stands(rows: Seq<Option<FloorCandidate>>, i: int, j: int)
    requires
        0 <= i <= j < rows.len(),
        forall|k: int| 0 <= k < rows.len() - 1 ==> stands(#[trigger] rows[k], rows[k + 1]),
    ensures
        stands(rows[i], rows[j]),
    decreases j - i,
{
    if i < j {
        lemma_stands(rows, i, j - 1);
        assert(stands(rows[j - 1], rows[j - 1 + 1]));
    }
}

/// Every signer of `floor` was ready for it at some time.
pub open spec fn signed(
    floor: Certified,
    history: spec_fn(ReplicaId) -> Seq<Option<FloorCandidate>>,
) -> bool {
    forall|signer: ReplicaId| #[trigger]
        floor.signers.contains(signer) ==> history(signer).contains(Some(floor.candidate))
}

/// Two floors that majorities of one voter set certified at one position are
/// one: no two states are ever certified for an executed prefix.
pub proof fn theorem_one_floor(
    voters: Set<ReplicaId>,
    history: spec_fn(ReplicaId) -> Seq<Option<FloorCandidate>>,
    a: Certified,
    b: Certified,
)
    requires
        forall|voter: ReplicaId| kept(#[trigger] history(voter)),
        is_majority(voters, a.signers),
        is_majority(voters, b.signers),
        signed(a, history),
        signed(b, history),
        a.candidate.position == b.candidate.position,
    ensures
        a.candidate == b.candidate,
{
    let both = theorem_majorities_meet(voters, a.signers, b.signers);
    let rows = history(both);
    let i = choose|i: int| 0 <= i < rows.len() && rows[i] == Some(a.candidate);
    let j = choose|j: int| 0 <= j < rows.len() && rows[j] == Some(b.candidate);
    if i <= j {
        assert(stands(rows[i], rows[j]));
    } else {
        assert(stands(rows[j], rows[i]));
    }
}

/// `reports` is what a majority of the voters answered with: for each, a row
/// it held once it had signed whatever it signed of `floor`.
pub open spec fn read_after(
    readers: Set<ReplicaId>,
    reports: Seq<Readiness>,
    floor: Certified,
) -> bool {
    forall|reader: ReplicaId| #[trigger]
        readers.contains(reader) && floor.signers.contains(reader) ==> exists|i: int|
            {
                &&& 0 <= i < reports.len()
                &&& (#[trigger] reports[i]).voter == reader
                &&& stands(Some(floor.candidate), Some(reports[i].candidate))
            }
}

/// A recovery that reads a majority discovers a position no lower than any
/// certified floor, and at that floor's own position it has its subject.
pub proof fn theorem_discovery_reaches_every_floor(
    voters: Set<ReplicaId>,
    readers: Set<ReplicaId>,
    reports: Seq<Readiness>,
    found: Discovered,
    floor: Certified,
)
    requires
        is_majority(voters, floor.signers),
        is_majority(voters, readers),
        read_after(readers, reports, floor),
        found.is_of(reports),
    ensures
        found.position@ >= floor.candidate.position@,
        found.position == floor.candidate.position ==> found.subjects@.contains(
            floor.candidate.subject,
        ),
{
    let reader = theorem_majorities_meet(voters, readers, floor.signers);
    let i = choose|i: int|
        {
            &&& 0 <= i < reports.len()
            &&& (#[trigger] reports[i]).voter == reader
            &&& stands(Some(floor.candidate), Some(reports[i].candidate))
        };
    if found.position == floor.candidate.position {
        let at = |r: Readiness| r.candidate.position == found.position;
        assert(at(reports[i]));
        reports.lemma_filter_contains(at, i);
        let k = choose|k: int| 0 <= k < found.evidence@.len() && found.evidence@[k] == reports[i];
        assert(found.evidence@.map_values(|r: Readiness| r.candidate.subject)[k]
            == floor.candidate.subject);
    }
}

/// How many of the first `read` of `ready` vote.
pub open spec fn voters_in(ready: Seq<ReplicaId>, read: int, voters: Set<ReplicaId>) -> nat {
    ready.take(read).to_set().intersect(voters).len()
}

pub proof fn lemma_none_votes(voters: Set<ReplicaId>)
    ensures
        forall|ready: Seq<ReplicaId>| #[trigger] voters_in(ready, 0, voters) == 0,
        forall|ready: Seq<ReplicaId>|
            ready.len() == 0 ==> #[trigger] ready.to_set().intersect(voters).len() == 0,
{
    assert forall|ready: Seq<ReplicaId>| #[trigger] voters_in(ready, 0, voters) == 0 by {
        assert(ready.take(0).to_set().intersect(voters) =~= Set::empty());
    }
    assert forall|ready: Seq<ReplicaId>|
        ready.len() == 0 implies #[trigger] ready.to_set().intersect(voters).len() == 0 by {
        assert(ready.to_set().intersect(voters) =~= Set::empty());
    }
}

/// One more read of `ready` is one more that votes, if it is a voter.
pub proof fn lemma_one_more_votes(ready: Seq<ReplicaId>, read: int, voters: Set<ReplicaId>)
    requires
        0 <= read < ready.len(),
        ready.no_duplicates(),
    ensures
        voters_in(ready, read + 1, voters) == voters_in(ready, read, voters) + if voters.contains(
            ready[read],
        ) {
            1int
        } else {
            0
        },
        read + 1 == ready.len() ==> ready.take(read + 1) == ready,
{
    let next = ready[read];
    let before = ready.take(read).to_set().intersect(voters);
    let after = ready.take(read + 1).to_set().intersect(voters);
    lemma_take_next(ready, read);
    assert(!ready.take(read).contains(next));
    if voters.contains(next) {
        assert(after =~= before.insert(next));
    } else {
        assert(after =~= before);
    }
}

} // verus!
