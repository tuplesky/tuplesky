//! What it takes to activate a feature (task-d138; design Sections 13, 17.7).
#![allow(missing_docs)]

pub use coord_types::formats::proof::{every_feature, lemma_every_feature};
pub use coord_types::laws::lemma_take_next;
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;

coord_types::verus_partial_eq!(ActiveFeatures);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    coord_types::ids::proof::configuration_epoch::lemma_ordered,
    coord_types::formats::proof::feature::lemma_ordered,
    lemma_kept_none,
}

#[verifier::external_type_specification]
pub struct ExSupport(Support);

#[verifier::external_type_specification]
pub struct ExSupportError(SupportError);

#[verifier::external_type_specification]
pub struct ExActivationError(ActivationError);

/// What the voters of one configuration reported.
pub struct Ledger {
    pub epoch: ConfigurationEpoch,
    pub voters: Set<ReplicaId>,
    pub reported: Map<ReplicaId, Set<Feature>>,
}

impl Ledger {
    pub open spec fn new(voters: EpochVoters) -> Ledger {
        Ledger { epoch: voters.of_epoch(), voters: voters@, reported: Map::empty() }
    }

    /// `voter` reported that it supports `feature`.
    pub open spec fn supports(self, voter: ReplicaId, feature: Feature) -> bool {
        self.reported.contains_key(voter) && self.reported[voter].contains(feature)
    }

    /// Every voter did.
    pub open spec fn unanimous(self, feature: Feature) -> bool {
        forall|voter: ReplicaId| #[trigger]
            self.voters.contains(voter) ==> self.supports(voter, feature)
    }

    /// Nothing reported is taken back.
    pub open spec fn goes_on(self, now: Ledger) -> bool {
        &&& now.epoch == self.epoch
        &&& now.voters == self.voters
        &&& forall|voter: ReplicaId, feature: Feature| #[trigger]
            self.supports(voter, feature) ==> now.supports(voter, feature)
    }
}

impl SupportLedger {
    pub open(in crate::feature) spec fn inv(self) -> bool {
        &&& btree_map_inv(&self.reported)
        &&& self.epoch == self.voters.of_epoch()
        &&& forall|voter: ReplicaId| #[trigger]
            self.reported@.contains_key(voter) ==> btree_set_inv(&self.reported@[voter])
    }
}

impl View for SupportLedger {
    type V = Ledger;

    open(in crate::feature) spec fn view(&self) -> Ledger {
        Ledger {
            epoch: self.epoch,
            voters: self.voters@,
            reported: self.reported@.map_values(|features: BTreeSet<Feature>| features@),
        }
    }
}

impl ActiveFeatures {
    pub open(in crate::feature) spec fn inv(self) -> bool {
        btree_set_inv(&self.active)
    }
}

impl View for ActiveFeatures {
    type V = Set<Feature>;

    open(in crate::feature) spec fn view(&self) -> Set<Feature> {
        self.active@
    }
}

/// One of `reports`, of `epoch`, says that `voter` supports `feature`.
pub open spec fn reported_in(
    reports: Seq<Support>,
    epoch: ConfigurationEpoch,
    voter: ReplicaId,
    feature: Feature,
) -> bool {
    exists|i: int|
        0 <= i < reports.len() && (#[trigger] reports[i]).epoch == epoch && reports[i].voter
            == voter && reports[i].features@.contains(feature)
}

/// `kept` holds those of the first `count` members that `keep` says to, and
/// of all of them at the end.
#[verifier::prophetic]
pub open spec fn kept_so_far<T>(
    members: Seq<&T>,
    count: int,
    kept: Seq<T>,
    keep: spec_fn(T) -> bool,
) -> bool {
    &&& forall|x: T| #[trigger]
        kept.contains(x) <==> members.unref().take(count).contains(x) && keep(x)
    &&& count == members.len() ==> forall|x: T| #[trigger]
        kept.contains(x) <==> members.unref().to_set().contains(x) && keep(x)
}

pub broadcast proof fn lemma_kept_none<T>(members: Seq<&T>, keep: spec_fn(T) -> bool)
    ensures
        #[trigger] kept_so_far(members, 0, Seq::empty(), keep),
{
    if members.len() == 0 {
        assert(members.unref().take(0) =~= members.unref());
    }
}

pub proof fn lemma_kept_next<T>(
    members: Seq<&T>,
    count: int,
    kept: Seq<T>,
    keep: spec_fn(T) -> bool,
)
    requires
        0 <= count < members.len(),
        kept_so_far(members, count, kept, keep),
    ensures
        kept_so_far(
            members,
            count + 1,
            if keep(*members[count]) {
                kept.push(*members[count])
            } else {
                kept
            },
            keep,
        ),
{
    let all = members.unref();
    lemma_take_next(all, count);
    lemma_pushed(kept, all[count]);
    assert forall|x: T| #[trigger]
        all.take(count + 1).contains(x) <==> all.take(count).contains(x) || x == all[count] by {
        assert(all.take(count + 1).to_set().contains(x) <==> all.take(count + 1).contains(x));
        assert(all.take(count).to_set().contains(x) <==> all.take(count).contains(x));
    }
}

pub proof fn lemma_pushed<T>(all: Seq<T>, last: T)
    ensures
        forall|x: T| #[trigger] all.push(last).contains(x) <==> all.contains(x) || x == last,
{
    let now = all.push(last);
    assert(now[all.len() as int] == last);
    assert forall|x: T| #[trigger] now.contains(x) <==> all.contains(x) || x == last by {
        if all.contains(x) {
            let i = choose|i: int| 0 <= i < all.len() && all[i] == x;
            assert(now[i] == x);
        }
        if now.contains(x) {
            let i = choose|i: int| 0 <= i < now.len() && now[i] == x;
            if i < all.len() {
                assert(all[i] == x);
            }
        }
    }
}

/// Nobody is missing when everybody supports the feature.
pub proof fn lemma_none_missing(ledger: Ledger, missing: Seq<ReplicaId>, feature: Feature)
    requires
        forall|voter: ReplicaId| #[trigger]
            missing.contains(voter) <==> ledger.voters.contains(voter) && !ledger.supports(
                voter,
                feature,
            ),
    ensures
        missing.len() == 0 <==> ledger.unanimous(feature),
{
    if missing.len() > 0 {
        assert(missing.contains(missing[0]));
    }
    if missing.len() == 0 {
        assert forall|voter: ReplicaId| #[trigger]
            ledger.voters.contains(voter) implies ledger.supports(voter, feature) by {
            assert(!missing.contains(voter));
        }
    }
}

pub proof fn lemma_none_lacking(held: Set<Feature>, features: Set<Feature>, lacking: Seq<Feature>)
    requires
        forall|feature: Feature| #[trigger]
            lacking.contains(feature) <==> held.contains(feature) && !features.contains(feature),
    ensures
        lacking.len() == 0 <==> held.subset_of(features),
{
    if lacking.len() > 0 {
        assert(lacking.contains(lacking[0]));
    }
    if lacking.len() == 0 {
        assert forall|feature: Feature| held.contains(feature) implies features.contains(
            feature,
        ) by {
            assert(!lacking.contains(feature));
        }
    }
}

/// A feature that was activated is supported by every voter there was, and
/// still is after whatever they report next.
pub proof fn theorem_active_is_supported(then: Ledger, now: Ledger, feature: Feature)
    requires
        then.unanimous(feature),
        then.goes_on(now),
    ensures
        now.unanimous(feature),
{
    assert forall|voter: ReplicaId| #[trigger] now.voters.contains(voter) implies now.supports(
        voter,
        feature,
    ) by {
        assert(then.supports(voter, feature));
    }
}

} // verus!
