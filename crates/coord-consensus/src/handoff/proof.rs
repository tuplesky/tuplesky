//! That a transition is sealed or cancelled and never both, that it has one
//! terminal state, and that recovery resumes where records say (task-d138;
//! design Sections 4.8, 10.3.2, 23 G5).
#![allow(missing_docs)]

pub use coord_types::ids::proof::{configuration_epoch, digest32, replica_id};
pub use coord_types::laws::lemma_take_next;
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;
pub use vstd::set_lib::lemma_subset_equality;
pub use vstd::std_specs::btree::btree_set_inv;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
pub use crate::feature::proof::{kept_so_far, lemma_kept_next, lemma_kept_none, lemma_pushed};
pub use crate::quorum::proof::{is_majority, majority_of, theorem_majorities_meet};

coord_types::verus_serde!(Transition);
coord_types::verus_serde!(Stance);
coord_types::verus_serde!(StanceRecord);
coord_types::verus_serde!(TerminalReport);
coord_types::verus_serde!(InstallRecord);
coord_types::verus_serde!(StanceLedger, Serialize);
coord_types::verus_serde!(SealCertificate, Serialize);
coord_types::verus_serde!(CancellationCertificate, Serialize);
coord_types::verus_serde!(TerminalCertificate, Serialize);
coord_types::verus_serde!(ActivationCertificate, Serialize);
coord_types::verus_eq!(Stance);
coord_types::verus_eq!(StanceRecord);
coord_types::verus_eq!(TerminalReport);
coord_types::verus_eq!(InstallRecord);
coord_types::verus_partial_eq!(StanceLedger);
coord_types::verus_partial_eq!(SealCertificate);
coord_types::verus_partial_eq!(CancellationCertificate);
coord_types::verus_partial_eq!(TerminalCertificate);
coord_types::verus_partial_eq!(ActivationCertificate);
coord_types::verus_ord!(
    Transition,
    transition,
    |transition| -> (ConfigurationEpoch, ConfigurationEpoch, Digest32) {
        (transition.from, transition.to, transition.subject)
    },
    [
        broadcast use {configuration_epoch::lemma_ordered, digest32::lemma_ordered};
        lemma_transition_key();
    ]
);
verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    configuration_epoch::lemma_ordered,
    digest32::lemma_ordered,
    replica_id::lemma_ordered,
    lemma_kept_none,
}

#[verifier::external_type_specification]
pub struct ExStanceError(StanceError);

#[verifier::external_type_specification]
pub struct ExTerminalReportError(TerminalReportError);

#[verifier::external_type_specification]
pub struct ExHandoffError(HandoffError);

#[verifier::external_type_specification]
pub struct ExEvidence<'a>(Evidence<'a>);

#[verifier::external_type_specification]
pub struct ExStage(Stage);

/// The order of a transition's fields tells two transitions apart.
proof fn lemma_transition_key()
    ensures
        obeys_cmp_concrete_eq::<(ConfigurationEpoch, ConfigurationEpoch, Digest32)>(),
{
    broadcast use {configuration_epoch::lemma_ordered, digest32::lemma_ordered};

    assert(obeys_cmp::<ConfigurationEpoch>());
    assert(obeys_cmp::<Digest32>());
}

/// The law of [`Transition`]'s order, for a function that keeps a set of
/// them: in `laws` it would reach the derives it is about.
pub proof fn lemma_transitions_ordered()
    ensures
        obeys_cmp::<Transition>(),
        obeys_cmp_concrete_eq::<Transition>(),
{
    broadcast use transition::lemma_ordered;

}

/// What one old voter recorded.
pub struct Row {
    pub voter: ReplicaId,
    pub epoch: ConfigurationEpoch,
    pub held: Option<StanceRecord>,
    pub cancelled: Set<Transition>,
    pub terminal: Option<TerminalReport>,
}

pub open spec fn sealed_by(voter: ReplicaId, transition: Transition) -> StanceRecord {
    StanceRecord { voter, transition, stance: Stance::Sealed }
}

pub open spec fn cancelled_by(voter: ReplicaId, transition: Transition) -> StanceRecord {
    StanceRecord { voter, transition, stance: Stance::Cancelled }
}

impl Row {
    pub open spec fn empty(voter: ReplicaId, epoch: ConfigurationEpoch) -> Row {
        Row { voter, epoch, held: None, cancelled: Set::empty(), terminal: None }
    }

    /// The voter took this stance, now or before.
    pub open spec fn says(self, record: StanceRecord) -> bool {
        self.held == Some(record) || (self.cancelled.contains(record.transition) && record
            == cancelled_by(self.voter, record.transition))
    }

    pub open spec fn fenced(self) -> bool {
        self.held matches Some(held) && held.stance == Stance::Sealed
    }

    /// What [`StanceLedger::record`] and [`StanceLedger::report_terminal`]
    /// write: its own stances, one for each transition, and a report only of
    /// the one it sealed.
    pub open spec fn sound(self) -> bool {
        &&& self.held matches Some(held) ==> held.voter == self.voter && !self.cancelled.contains(
            held.transition,
        )
        &&& self.terminal matches Some(report) ==> report.voter == self.voter && self.held == Some(
            sealed_by(self.voter, report.transition),
        )
    }

    /// Everything said is still said, a fence stays, and so does a report.
    pub open spec fn stands(self, now: Row) -> bool {
        &&& now.voter == self.voter
        &&& now.epoch == self.epoch
        &&& forall|record: StanceRecord| #[trigger] self.says(record) ==> now.says(record)
        &&& self.fenced() ==> now.held == self.held
        &&& self.terminal is Some ==> now.terminal == self.terminal
    }
}

impl StanceLedger {
    pub open(in crate::handoff) spec fn inv(self) -> bool {
        btree_set_inv(&self.cancelled)
    }
}

impl View for StanceLedger {
    type V = Row;

    open(in crate::handoff) spec fn view(&self) -> Row {
        Row {
            voter: self.voter,
            epoch: self.epoch,
            held: self.held,
            cancelled: self.cancelled@,
            terminal: self.terminal,
        }
    }
}

/// `records` are `voter`'s refusals of `transitions`.
pub open spec fn refusals(
    records: Seq<StanceRecord>,
    voter: ReplicaId,
    transitions: Set<Transition>,
) -> bool {
    forall|record: StanceRecord| #[trigger]
        records.contains(record) <==> transitions.contains(record.transition) && record
            == cancelled_by(voter, record.transition)
}

pub proof fn lemma_refusal(
    records: Seq<StanceRecord>,
    voter: ReplicaId,
    transitions: Set<Transition>,
    next: Transition,
)
    ensures
        refusals(records, voter, transitions) ==> refusals(
            records.push(cancelled_by(voter, next)),
            voter,
            transitions.insert(next),
        ),
{
    lemma_pushed(records, cancelled_by(voter, next));
}

/// `stances` is everything any of `ledgers` says.
pub open spec fn all_said(ledgers: Seq<StanceLedger>, stances: Seq<StanceRecord>) -> bool {
    forall|record: StanceRecord| #[trigger]
        stances.contains(record) <==> exists|i: int|
            0 <= i < ledgers.len() && (#[trigger] ledgers[i])@.says(record)
}

pub proof fn lemma_said_next(
    ledgers: Seq<StanceLedger>,
    read: int,
    stances: Seq<StanceRecord>,
    records: Seq<StanceRecord>,
)
    requires
        0 <= read < ledgers.len(),
        all_said(ledgers.take(read), stances),
        forall|record: StanceRecord| #[trigger]
            records.contains(record) <==> ledgers[read]@.says(record),
    ensures
        all_said(ledgers.take(read + 1), stances + records),
{
    let now = ledgers.take(read + 1);
    let all = stances + records;
    assert forall|record: StanceRecord| #[trigger]
        all.contains(record) <==> exists|i: int|
            0 <= i < now.len() && (#[trigger] now[i])@.says(record) by {
        if all.contains(record) {
            let k = choose|k: int| 0 <= k < all.len() && all[k] == record;
            if k < stances.len() {
                assert(stances[k] == record);
                assert(stances.contains(record));
                let i = choose|i: int|
                    0 <= i < read && (#[trigger] ledgers.take(read)[i])@.says(record);
                assert(now[i]@.says(record));
            } else {
                assert(records[k - stances.len()] == record);
                assert(records.contains(record));
                assert(now[read]@.says(record));
            }
        }
        if exists|i: int| 0 <= i < now.len() && (#[trigger] now[i])@.says(record) {
            let i = choose|i: int| 0 <= i < now.len() && (#[trigger] now[i])@.says(record);
            if i < read {
                assert(ledgers.take(read)[i]@.says(record));
                assert(stances.contains(record));
                let k = choose|k: int| 0 <= k < stances.len() && stances[k] == record;
                assert(all[k] == record);
            } else {
                assert(records.contains(record));
                let k = choose|k: int| 0 <= k < records.len() && records[k] == record;
                assert(all[stances.len() + k] == record);
            }
        }
    }
}

/// A majority of the old voters, and what they recorded.
pub struct Signed {
    pub transition: Transition,
    pub signers: Set<ReplicaId>,
}

/// The state a majority of the old voters reported.
pub struct Terminal {
    pub transition: Transition,
    pub terminal_root: Digest32,
    pub successor: Set<ReplicaId>,
    pub signers: Set<ReplicaId>,
}

/// The successors that installed it.
pub struct Activation {
    pub transition: Transition,
    pub terminal_root: Digest32,
    pub installers: Set<ReplicaId>,
}

impl SealCertificate {
    #[verifier::type_invariant]
    pub open(in crate::handoff) spec fn whole(self) -> bool {
        btree_set_inv(&self.signers)
    }
}

impl TerminalCertificate {
    #[verifier::type_invariant]
    pub open(in crate::handoff) spec fn whole(self) -> bool {
        btree_set_inv(&self.signers) && btree_set_inv(&self.successor)
    }
}

impl View for SealCertificate {
    type V = Signed;

    open(in crate::handoff) spec fn view(&self) -> Signed {
        Signed { transition: self.transition, signers: self.signers@ }
    }
}

impl View for CancellationCertificate {
    type V = Signed;

    open(in crate::handoff) spec fn view(&self) -> Signed {
        Signed { transition: self.transition, signers: self.signers@ }
    }
}

impl View for TerminalCertificate {
    type V = Terminal;

    open(in crate::handoff) spec fn view(&self) -> Terminal {
        Terminal {
            transition: self.transition,
            terminal_root: self.terminal_root,
            successor: self.successor@,
            signers: self.signers@,
        }
    }
}

impl View for ActivationCertificate {
    type V = Activation;

    open(in crate::handoff) spec fn view(&self) -> Activation {
        Activation {
            transition: self.transition,
            terminal_root: self.terminal_root,
            installers: self.installers@,
        }
    }
}

/// `signers` are those whose `stance` about `transition` is in `stances`.
pub open spec fn took(
    stances: Seq<StanceRecord>,
    transition: Transition,
    stance: Stance,
    signers: Set<ReplicaId>,
) -> bool {
    forall|voter: ReplicaId| #[trigger]
        signers.contains(voter) <==> stances.contains(StanceRecord { voter, transition, stance })
}

pub open spec fn all_about(
    stances: Seq<StanceRecord>,
    transition: Transition,
    voters: Set<ReplicaId>,
) -> bool {
    forall|i: int|
        0 <= i < stances.len() ==> (#[trigger] stances[i]).transition == transition
            && voters.contains(stances[i].voter)
}

/// A majority of `voters` took `stance`.
pub open spec fn certifies(
    voters: Set<ReplicaId>,
    stances: Seq<StanceRecord>,
    transition: Transition,
    stance: Stance,
) -> bool {
    exists|signers: Set<ReplicaId>|
        is_majority(voters, signers) && #[trigger] took(stances, transition, stance, signers)
}

/// Every stance about `transition` is of one of `voters`.
pub open spec fn theirs(
    stances: Seq<StanceRecord>,
    transition: Transition,
    voters: Set<ReplicaId>,
) -> bool {
    forall|i: int|
        0 <= i < stances.len() && (#[trigger] stances[i]).transition == transition
            ==> voters.contains(stances[i].voter)
}

/// Some voter fenced the old configuration for `transition`.
pub open spec fn fenced_by(stances: Seq<StanceRecord>, transition: Transition) -> bool {
    exists|i: int|
        0 <= i < stances.len() && (#[trigger] stances[i]).transition == transition
            && stances[i].stance == Stance::Sealed
}

/// One more read of a sequence, as what it contains.
proof fn lemma_contains_next<T>(all: Seq<T>, read: int)
    requires
        0 <= read < all.len(),
    ensures
        forall|x: T| #[trigger]
            all.take(read + 1).contains(x) <==> all.take(read).contains(x) || x == all[read],
{
    assert(all.take(read + 1) =~= all.take(read).push(all[read]));
    lemma_pushed(all.take(read), all[read]);
}

pub proof fn lemma_took_next(
    stances: Seq<StanceRecord>,
    read: int,
    transition: Transition,
    stance: Stance,
    signers: Set<ReplicaId>,
)
    requires
        0 <= read < stances.len(),
        took(stances.take(read), transition, stance, signers),
    ensures
        took(
            stances.take(read + 1),
            transition,
            stance,
            if stances[read].transition == transition && stances[read].stance == stance {
                signers.insert(stances[read].voter)
            } else {
                signers
            },
        ),
{
    lemma_contains_next(stances, read);
}

/// Only one set is of those that took it.
pub proof fn lemma_took_one(
    stances: Seq<StanceRecord>,
    transition: Transition,
    stance: Stance,
    signers: Set<ReplicaId>,
)
    requires
        took(stances, transition, stance, signers),
    ensures
        forall|others: Set<ReplicaId>| #[trigger]
            took(stances, transition, stance, others) ==> others == signers,
{
    assert forall|others: Set<ReplicaId>| #[trigger]
        took(stances, transition, stance, others) implies others == signers by {
        assert(others =~= signers);
    }
}

pub proof fn lemma_sealed_is_fenced(
    voters: Set<ReplicaId>,
    stances: Seq<StanceRecord>,
    transition: Transition,
    signers: Set<ReplicaId>,
)
    requires
        is_majority(voters, signers),
        took(stances, transition, Stance::Sealed, signers),
    ensures
        fenced_by(stances, transition),
{
    let voter = theorem_majorities_meet(voters, signers, signers);
    let i = choose|i: int| 0 <= i < stances.len() && stances[i] == sealed_by(voter, transition);
    assert(stances[i].stance == Stance::Sealed);
}

/// `signers` are those who reported `terminal_root` in `reports`.
pub open spec fn told(
    reports: Seq<TerminalReport>,
    transition: Transition,
    terminal_root: Digest32,
    signers: Set<ReplicaId>,
) -> bool {
    forall|voter: ReplicaId| #[trigger]
        signers.contains(voter) <==> reports.contains(
            TerminalReport { voter, transition, terminal_root },
        )
}

pub proof fn lemma_told_next(
    reports: Seq<TerminalReport>,
    read: int,
    transition: Transition,
    terminal_root: Digest32,
    signers: Set<ReplicaId>,
)
    requires
        0 <= read < reports.len(),
    ensures
        ({
            let next = reports[read];
            told(reports.take(read), transition, terminal_root, signers) && next == (
            TerminalReport { voter: next.voter, transition, terminal_root }) ==> told(
                reports.take(read + 1),
                transition,
                terminal_root,
                signers.insert(next.voter),
            )
        }),
        read == 0 && signers.is_empty() ==> told(
            reports.take(0),
            transition,
            terminal_root,
            signers,
        ),
{
    lemma_contains_next(reports, read);
}

/// `installers` are those who installed `terminal_root` in `installs`.
pub open spec fn installed(
    installs: Seq<InstallRecord>,
    transition: Transition,
    terminal_root: Digest32,
    installers: Set<ReplicaId>,
) -> bool {
    forall|replica: ReplicaId| #[trigger]
        installers.contains(replica) <==> installs.contains(
            InstallRecord { replica, transition, terminal_root },
        )
}

/// A majority of the successor installed `terminal_root`.
pub open spec fn majority_installed(
    successor: Set<ReplicaId>,
    installs: Seq<InstallRecord>,
    transition: Transition,
    terminal_root: Digest32,
) -> bool {
    exists|installers: Set<ReplicaId>|
        is_majority(successor, installers) && #[trigger] installed(
            installs,
            transition,
            terminal_root,
            installers,
        )
}

/// The records name one set of installers.
pub proof fn lemma_one_set_installed(
    successor: Set<ReplicaId>,
    installs: Seq<InstallRecord>,
    transition: Transition,
    terminal_root: Digest32,
    installers: Set<ReplicaId>,
)
    requires
        installed(installs, transition, terminal_root, installers),
    ensures
        majority_installed(successor, installs, transition, terminal_root) == is_majority(
            successor,
            installers,
        ),
{
    assert forall|other: Set<ReplicaId>| #[trigger]
        installed(installs, transition, terminal_root, other) implies other == installers by {
        assert(other =~= installers);
    }
}

pub proof fn lemma_installed_next(
    installs: Seq<InstallRecord>,
    read: int,
    transition: Transition,
    terminal_root: Digest32,
    installers: Set<ReplicaId>,
)
    requires
        0 <= read < installs.len(),
        installed(installs.take(read), transition, terminal_root, installers),
    ensures
        ({
            let next = installs[read];
            next == (InstallRecord { replica: next.replica, transition, terminal_root })
                ==> installed(
                installs.take(read + 1),
                transition,
                terminal_root,
                installers.insert(next.replica),
            )
        }),
{
    lemma_contains_next(installs, read);
}

/// `mine` are those of `stances` about `transition`.
pub proof fn lemma_about(
    stances: Seq<StanceRecord>,
    mine: Seq<StanceRecord>,
    transition: Transition,
    voters: Set<ReplicaId>,
)
    requires
        forall|record: StanceRecord| #[trigger]
            mine.contains(record) <==> stances.contains(record) && record.transition == transition,
    ensures
        fenced_by(mine, transition) == fenced_by(stances, transition),
        theirs(stances, transition, voters) ==> all_about(mine, transition, voters),
        forall|stance: Stance, signers: Set<ReplicaId>| #[trigger]
            took(mine, transition, stance, signers) == took(stances, transition, stance, signers),
        forall|stance: Stance| #[trigger]
            certifies(voters, mine, transition, stance) == certifies(
                voters,
                stances,
                transition,
                stance,
            ),
{
    assert forall|stance: Stance, signers: Set<ReplicaId>| #[trigger]
        took(mine, transition, stance, signers) == took(stances, transition, stance, signers) by {
        assert forall|voter: ReplicaId| #[trigger]
            stances.contains(StanceRecord { voter, transition, stance }) == mine.contains(
                StanceRecord { voter, transition, stance },
            ) by {}
    }
    assert forall|stance: Stance| #[trigger]
        certifies(voters, mine, transition, stance) == certifies(
            voters,
            stances,
            transition,
            stance,
        ) by {
        if certifies(voters, stances, transition, stance) {
            let signers = choose|signers: Set<ReplicaId>|
                is_majority(voters, signers) && #[trigger] took(
                    stances,
                    transition,
                    stance,
                    signers,
                );
            assert(took(mine, transition, stance, signers));
        }
    }
    if fenced_by(mine, transition) {
        let i = choose|i: int|
            0 <= i < mine.len() && (#[trigger] mine[i]).transition == transition && mine[i].stance
                == Stance::Sealed;
        assert(mine.contains(mine[i]));
        let k = choose|k: int| 0 <= k < stances.len() && stances[k] == mine[i];
        assert(stances[k].transition == transition);
    }
    if fenced_by(stances, transition) {
        let i = choose|i: int|
            0 <= i < stances.len() && (#[trigger] stances[i]).transition == transition
                && stances[i].stance == Stance::Sealed;
        assert(stances.contains(stances[i]));
        assert(mine.contains(stances[i]));
        let k = choose|k: int| 0 <= k < mine.len() && mine[k] == stances[i];
        assert(mine[k].transition == transition);
    }
    if theirs(stances, transition, voters) {
        assert forall|i: int| 0 <= i < mine.len() implies (#[trigger] mine[i]).transition
            == transition && voters.contains(mine[i].voter) by {
            assert(mine.contains(mine[i]));
            let k = choose|k: int| 0 <= k < stances.len() && stances[k] == mine[i];
            assert(voters.contains(stances[k].voter));
        }
    }
}

/// What the records must show for a coordinator to resume at `stage`. No two
/// stages are justified by the same records (`theorem_one_stage`) if every
/// stance about the transition is an old voter's. `seal` and `cancel` refuse
/// the records if one is not, and then a coordinator may be told `Sealing`
/// though a majority sealed, or `Preparing` though a majority cancelled.
pub open spec fn justified(
    stage: Stage,
    old: Set<ReplicaId>,
    successor: Set<ReplicaId>,
    transition: Transition,
    evidence: Evidence<'_>,
) -> bool {
    let stances = evidence.stances@;
    let sealed = certifies(old, stances, transition, Stance::Sealed);
    let cancelled = certifies(old, stances, transition, Stance::Cancelled);
    let theirs = theirs(stances, transition, old);
    let no_fence = forall|i: int|
        0 <= i < stances.len() ==> (#[trigger] stances[i]).stance != Stance::Sealed;
    let undecided = evidence.terminal is None && evidence.activation is None;
    match stage {
        Stage::Stable => undecided && no_fence && (cancelled || !evidence.authorized),
        Stage::Preparing => undecided && no_fence && evidence.authorized && (theirs ==> !cancelled),
        Stage::Sealing => undecided && fenced_by(stances, transition) && (theirs ==> !sealed),
        Stage::TerminalRecovery => undecided && sealed,
        Stage::Installing => owed(successor, transition, evidence, false),
        Stage::Activating => owed(successor, transition, evidence, true),
        Stage::Served => evidence.activation matches Some(activation) && activation@.transition
            == transition,
    }
}

/// The terminal state is selected and not activated, and a majority of the
/// successor `has_it` installed or does not.
pub open spec fn owed(
    successor: Set<ReplicaId>,
    transition: Transition,
    evidence: Evidence<'_>,
    has_it: bool,
) -> bool {
    &&& evidence.activation is None
    &&& evidence.terminal matches Some(certificate)
    &&& certificate@.transition == transition
    &&& certificate@.successor == successor
    &&& has_it == majority_installed(
        successor,
        evidence.installs@,
        transition,
        certificate@.terminal_root,
    )
}

/// A coordinator that reads the same records again resumes where it did.
pub proof fn theorem_one_stage(
    a: Stage,
    b: Stage,
    old: Set<ReplicaId>,
    successor: Set<ReplicaId>,
    transition: Transition,
    evidence: Evidence<'_>,
)
    requires
        theirs(evidence.stances@, transition, old),
        justified(a, old, successor, transition, evidence),
        justified(b, old, successor, transition, evidence),
    ensures
        a == b,
{
    let stances = evidence.stances@;
    if certifies(old, stances, transition, Stance::Sealed) {
        let signers = choose|signers: Set<ReplicaId>|
            is_majority(old, signers) && #[trigger] took(
                stances,
                transition,
                Stance::Sealed,
                signers,
            );
        lemma_sealed_is_fenced(old, stances, transition, signers);
    }
}

/// What one voter's rows were, from its first on.
pub open spec fn kept(rows: Seq<Row>) -> bool {
    &&& forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]).sound()
    &&& forall|i: int, j: int|
        0 <= i <= j < rows.len() ==> (#[trigger] rows[i]).stands(#[trigger] rows[j])
}

/// Rows that each stand on the one before, from an empty one, make such a
/// history: nothing but `record` and `report_terminal` leads from one to the
/// next.
pub proof fn theorem_history(rows: Seq<Row>)
    requires
        forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]).sound(),
        forall|i: int| 0 <= i < rows.len() - 1 ==> (#[trigger] rows[i]).stands(rows[i + 1]),
    ensures
        kept(rows),
{
    assert forall|i: int, j: int| 0 <= i <= j < rows.len() implies (#[trigger] rows[i]).stands(
        #[trigger] rows[j],
    ) by {
        lemma_stands(rows, i, j);
    }
}

proof fn lemma_stands(rows: Seq<Row>, i: int, j: int)
    requires
        0 <= i <= j < rows.len(),
        forall|k: int| 0 <= k < rows.len() - 1 ==> (#[trigger] rows[k]).stands(rows[k + 1]),
    ensures
        rows[i].stands(rows[j]),
    decreases j - i,
{
    if i < j {
        lemma_stands(rows, i, j - 1);
        assert(rows[j - 1].stands(rows[j - 1 + 1]));
    }
}

/// `voter` recorded `record` at some time.
pub open spec fn once_said(rows: Seq<Row>, record: StanceRecord) -> bool {
    exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).says(record)
}

/// Whatever a voter said at two times, it says at the later.
proof fn lemma_both_said(rows: Seq<Row>, a: StanceRecord, b: StanceRecord) -> (last: int)
    requires
        kept(rows),
        once_said(rows, a),
        once_said(rows, b),
    ensures
        0 <= last < rows.len(),
        rows[last].says(a),
        rows[last].says(b),
{
    let i = choose|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).says(a);
    let j = choose|j: int| 0 <= j < rows.len() && (#[trigger] rows[j]).says(b);
    if i <= j {
        assert(rows[i].stands(rows[j]));
        j
    } else {
        assert(rows[j].stands(rows[i]));
        i
    }
}

/// Every signer took `stance` about the certificate's transition at some time.
pub open spec fn signed(
    certificate: Signed,
    stance: Stance,
    history: spec_fn(ReplicaId) -> Seq<Row>,
) -> bool {
    forall|voter: ReplicaId| #[trigger]
        certificate.signers.contains(voter) ==> once_said(
            history(voter),
            StanceRecord { voter, transition: certificate.transition, stance },
        )
}

/// A transition is never both sealed and cancelled.
pub proof fn theorem_seal_or_cancel(
    voters: Set<ReplicaId>,
    history: spec_fn(ReplicaId) -> Seq<Row>,
    seal: Signed,
    cancellation: Signed,
)
    requires
        forall|voter: ReplicaId| kept(#[trigger] history(voter)),
        is_majority(voters, seal.signers),
        is_majority(voters, cancellation.signers),
        signed(seal, Stance::Sealed, history),
        signed(cancellation, Stance::Cancelled, history),
    ensures
        seal.transition != cancellation.transition,
{
    let both = theorem_majorities_meet(voters, seal.signers, cancellation.signers);
    let last = lemma_both_said(
        history(both),
        sealed_by(both, seal.transition),
        cancelled_by(both, cancellation.transition),
    );
    assert(history(both)[last].sound());
}

/// One configuration is sealed for one transition.
pub proof fn theorem_one_seal(
    voters: Set<ReplicaId>,
    history: spec_fn(ReplicaId) -> Seq<Row>,
    a: Signed,
    b: Signed,
)
    requires
        forall|voter: ReplicaId| kept(#[trigger] history(voter)),
        is_majority(voters, a.signers),
        is_majority(voters, b.signers),
        signed(a, Stance::Sealed, history),
        signed(b, Stance::Sealed, history),
    ensures
        a.transition == b.transition,
{
    let both = theorem_majorities_meet(voters, a.signers, b.signers);
    let last = lemma_both_said(
        history(both),
        sealed_by(both, a.transition),
        sealed_by(both, b.transition),
    );
    assert(history(both)[last].held == Some(sealed_by(both, a.transition)));
}

/// Every signer reported the certificate's root at some time.
pub open spec fn reported(certificate: Terminal, history: spec_fn(ReplicaId) -> Seq<Row>) -> bool {
    forall|voter: ReplicaId| #[trigger]
        certificate.signers.contains(voter) ==> once_reported(
            history(voter),
            TerminalReport {
                voter,
                transition: certificate.transition,
                terminal_root: certificate.terminal_root,
            },
        )
}

pub open spec fn once_reported(rows: Seq<Row>, report: TerminalReport) -> bool {
    exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).terminal == Some(report)
}

/// Two terminal certificates of one configuration are of one transition and
/// one state, so that whichever a successor installs is the only one.
pub proof fn theorem_one_terminal(
    voters: Set<ReplicaId>,
    history: spec_fn(ReplicaId) -> Seq<Row>,
    a: Terminal,
    b: Terminal,
)
    requires
        forall|voter: ReplicaId| kept(#[trigger] history(voter)),
        is_majority(voters, a.signers),
        is_majority(voters, b.signers),
        reported(a, history),
        reported(b, history),
    ensures
        a.transition == b.transition,
        a.terminal_root == b.terminal_root,
{
    let both = theorem_majorities_meet(voters, a.signers, b.signers);
    let rows = history(both);
    let i = choose|i: int|
        0 <= i < rows.len() && (#[trigger] rows[i]).terminal == Some(
            TerminalReport {
                voter: both,
                transition: a.transition,
                terminal_root: a.terminal_root,
            },
        );
    let j = choose|j: int|
        0 <= j < rows.len() && (#[trigger] rows[j]).terminal == Some(
            TerminalReport {
                voter: both,
                transition: b.transition,
                terminal_root: b.terminal_root,
            },
        );
    if i <= j {
        assert(rows[i].stands(rows[j]));
    } else {
        assert(rows[j].stands(rows[i]));
    }
}

} // verus!
