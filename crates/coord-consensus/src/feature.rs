//! Replicated feature activation (task-60; design Sections 13, 17.7).
//!
//! A format is a local decision: a binary either reads some bytes or it
//! does not, and [`coord_types::formats::Format`] says which. A feature
//! is not. A feature changes replicated behaviour or writes durable
//! state every voter must be able to interpret, so activating one while
//! a voter cannot take part would produce a cluster where some replicas
//! understand the state and others silently do not -- which is the one
//! failure mode no amount of later care recovers from.
//!
//! So the rule here is **unanimity of the configured voters**, not a
//! majority. A majority is the right rule for deciding something (a
//! floor, a handoff) because the minority can be caught up afterwards
//! from what the majority holds. It is the wrong rule for activating a
//! capability, because the minority is not behind: it *cannot* do the
//! thing, and no amount of catching up changes that. The same asymmetry
//! is why [`crate::floor`] certifies with a majority and why
//! `coord_checkpoint::trim` requires every voter: a decision about
//! state and a decision about capability are not the same shape.
//!
//! Activation is one-way. There is no deactivation and no downgrade:
//! once a cluster has written state under a feature, a binary that
//! cannot read that state refuses to serve rather than operating on
//! what it half understands. Rolling back before activation is running
//! the old binary; rolling back after it is a restore (task-59).
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::formats::Feature;
use coord_types::ids::{ConfigurationEpoch, ReplicaId};

use crate::quorum::EpochVoters;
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
/// One voter's report of what its binary can take part in.
///
/// A report is a fact about a build, not a vote: a voter that reports
/// less than it supports delays an activation, which is harmless, and
/// one that reports more activates something it cannot do, which is
/// why the report is derived from the registry rather than configured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Support {
    /// The reporting voter.
    pub voter: ReplicaId,
    /// The configuration it reported under.
    pub epoch: ConfigurationEpoch,
    /// The features its binary supports.
    pub features: BTreeSet<Feature>,
}

/// Why a report was not recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SupportError {
    /// The report is for another configuration.
    EpochMismatch,
    /// The reporter is not a voter of this configuration.
    NotAVoter,
    /// A voter withdrew support for a feature it had already reported.
    ///
    /// Refused because the only honest way to stop supporting a feature
    /// is to stop being a voter: a cluster that let a report shrink
    /// could activate a feature and then find a voter claiming it never
    /// had it.
    Withdrawn {
        /// The feature it had reported.
        feature: Feature,
    },
}

/// What the voters of one configuration have reported.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct SupportLedger {
    epoch: ConfigurationEpoch,
    voters: EpochVoters,
    reported: BTreeMap<ReplicaId, BTreeSet<Feature>>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SupportLedger {
    /// An empty ledger for `voters`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Ledger::new(voters),
    ))]
    pub fn new(voters: EpochVoters) -> Self {
        let ledger = SupportLedger {
            epoch: voters.epoch(),
            voters,
            reported: BTreeMap::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ledger@.reported =~= Map::empty());
        }
        ledger
    }

    /// A ledger rebuilt from durable reports.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            forall|i: int| 0 <= i < reports.len() ==> btree_set_inv(&(#[trigger] reports[i]).features),
        ensures
            r.inv(),
            r@.voters == voters@,
            r@.epoch == voters.of_epoch(),
            forall|voter: ReplicaId, feature: Feature| #[trigger] r@.supports(voter, feature)
                ==> reported_in(reports@, r@.epoch, voter, feature),
    ))]
    pub fn recovered(voters: EpochVoters, reports: &[Support]) -> Self {
        let mut ledger = SupportLedger::new(voters);
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == reports@,
                forall|i: int| 0 <= i < reports.len()
                    ==> btree_set_inv(&(#[trigger] reports[i]).features),
                ledger.inv(),
                ledger@.voters == voters@,
                ledger@.epoch == voters.of_epoch(),
                forall|voter: ReplicaId, feature: Feature| #[trigger] ledger@.supports(voter, feature)
                    ==> reported_in(reports@, ledger@.epoch, voter, feature),
        ))]
        for report in reports {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(reports@[iter.index()] == *report);
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = ledger@;
            }
            let _ = ledger.record(report);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|voter: ReplicaId, feature: Feature| #[trigger] ledger@.supports(voter, feature)
                    implies reported_in(reports@, ledger@.epoch, voter, feature) by {
                    if !before.supports(voter, feature) {
                        assert(reports@[iter.index()].features@.contains(feature));
                    }
                }
            }
        }
        ledger
    }

    /// The configuration this ledger is for.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.epoch))]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.epoch
    }

    /// What `voter` reported, if anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            r matches Some(features) ==> self@.reported.contains_key(*voter)
                && features@ == self@.reported[*voter],
            r is None ==> !self@.reported.contains_key(*voter),
    ))]
    pub fn reported(&self, voter: &ReplicaId) -> Option<&BTreeSet<Feature>> {
        self.reported.get(voter)
    }

    /// Record one report.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            btree_set_inv(&report.features),
        ensures
            final(self).inv(),
            old(self)@.goes_on(final(self)@),
            match r {
                Ok(()) => {
                    &&& report.epoch == old(self)@.epoch
                    &&& old(self)@.voters.contains(report.voter)
                    &&& final(self)@ == (Ledger {
                        reported: old(self)@.reported.insert(report.voter, report.features@),
                        ..old(self)@
                    })
                },
                Err(why) => {
                    &&& final(self)@ == old(self)@
                    &&& match why {
                        SupportError::EpochMismatch => report.epoch != old(self)@.epoch,
                        SupportError::NotAVoter => !old(self)@.voters.contains(report.voter),
                        SupportError::Withdrawn { feature } => {
                            &&& old(self)@.supports(report.voter, feature)
                            &&& !report.features@.contains(feature)
                        },
                    }
                },
            },
    ))]
    pub fn record(&mut self, report: &Support) -> Result<(), SupportError> {
        if report.epoch != self.epoch {
            return Err(SupportError::EpochMismatch);
        }
        if !self.voters.is_voter(&report.voter) {
            return Err(SupportError::NotAVoter);
        }
        if let Some(held) = self.reported.get(&report.voter) {
            let missing = lacking(held, &report.features);
            if let Some(feature) = missing.first() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(missing@.contains(missing@[0]));
                }
                return Err(SupportError::Withdrawn { feature: *feature });
            }
        }
        self.reported.insert(report.voter, report.features.clone());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.reported
                =~= old(self)@.reported.insert(report.voter, report.features@));
        }
        Ok(())
    }

    /// The features every configured voter has reported.
    ///
    /// A voter that has not reported at all supports nothing as far as
    /// this is concerned: silence is never assent, because the silent
    /// voter is exactly the one that might be an old binary.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            btree_set_inv(&r),
            forall|feature: Feature| #[trigger] r@.contains(feature) <==> self@.unanimous(feature),
    ))]
    pub fn unanimous(&self) -> BTreeSet<Feature> {
        let mut out = BTreeSet::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == every_feature(),
                self.inv(),
                btree_set_inv(&out),
                forall|feature: Feature| #[trigger] out@.contains(feature)
                    <==> every_feature().take(iter.index()).to_set().contains(feature)
                        && self@.unanimous(feature),
        ))]
        for feature in Feature::ALL {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_next(every_feature(), iter.index());
            }
            if self.missing(feature).is_empty() {
                out.insert(feature);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(every_feature().take(every_feature().len() as int) =~= every_feature());
            assert forall|feature: Feature| #[trigger] out@.contains(feature)
                <==> self@.unanimous(feature) by {
                lemma_every_feature(feature);
            }
        }
        out
    }

    /// Which voters have not reported `feature`, in identifier order.
    ///
    /// The operator-facing half: "why is this not active yet" has to
    /// name the nodes, because the answer is always that somebody has
    /// not been upgraded.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            forall|voter: ReplicaId| #[trigger] r@.contains(voter)
                <==> self@.voters.contains(voter) && !self@.supports(voter, feature),
            r@.len() == 0 <==> self@.unanimous(feature),
    ))]
    pub fn missing(&self, feature: Feature) -> Vec<ReplicaId> {
        let mut missing = Vec::new();
        let voters = self.voters.voters();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                iter.seq().unref().to_set() == self@.voters,
                kept_so_far(
                    iter.seq(),
                    iter.index(),
                    missing@,
                    |voter: ReplicaId| !self@.supports(voter, feature),
                ),
        ))]
        for voter in voters.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_kept_next(
                    iter.seq(),
                    iter.index(),
                    missing@,
                    |voter: ReplicaId| !self@.supports(voter, feature),
                );
            }
            let supports = match self.reported.get(voter) {
                Some(features) => features.contains(&feature),
                None => false,
            };
            if !supports {
                missing.push(*voter);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_none_missing(self@, missing@, feature);
        }
        missing
    }
}

/// What `held` has that `features` lacks, in identifier order.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(held),
        btree_set_inv(features),
    ensures
        forall|feature: Feature| #[trigger] r@.contains(feature)
            <==> held@.contains(feature) && !features@.contains(feature),
        r@.len() == 0 <==> held@.subset_of(features@),
))]
fn lacking(held: &BTreeSet<Feature>, features: &BTreeSet<Feature>) -> Vec<Feature> {
    let mut lacking = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            btree_set_inv(features),
            iter.seq().unref().to_set() == held@,
            kept_so_far(
                iter.seq(),
                iter.index(),
                lacking@,
                |feature: Feature| !features@.contains(feature),
            ),
    ))]
    for feature in held.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_kept_next(
                iter.seq(),
                iter.index(),
                lacking@,
                |feature: Feature| !features@.contains(feature),
            );
        }
        if !features.contains(feature) {
            lacking.push(*feature);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_none_lacking(held@, features@, lacking@);
    }
    lacking
}

/// Why an activation was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActivationError {
    /// The request is for another configuration.
    EpochMismatch,
    /// At least one configured voter has not reported support.
    NotUnanimous {
        /// The feature.
        feature: Feature,
        /// Voters that have not reported it.
        missing: Vec<ReplicaId>,
    },
    /// The feature is already active; activation is idempotent but the
    /// caller is told, because a second activation is usually a second
    /// operator.
    AlreadyActive,
}

/// The features a cluster has activated, and under which configuration.
///
/// Monotone: activating adds, and nothing removes. A configuration
/// handoff carries the set forward, because the state written under a
/// feature does not stop existing when the voters change.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq))]
#[derive(Clone, Debug, Default)]
pub struct ActiveFeatures {
    active: BTreeSet<Feature>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ActiveFeatures {
    /// Nothing active: a cluster at genesis.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Set::<Feature>::empty(),
    ))]
    pub fn new() -> Self {
        ActiveFeatures {
            active: BTreeSet::new(),
        }
    }

    /// Rebuilt from a durable record.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires btree_set_inv(&active),
        ensures
            r.inv(),
            r@ == active@,
    ))]
    pub fn recovered(active: BTreeSet<Feature>) -> Self {
        ActiveFeatures { active }
    }

    /// Whether `feature` is active.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.contains(feature),
    ))]
    pub fn is_active(&self, feature: Feature) -> bool {
        self.active.contains(&feature)
    }

    /// The active set, in identifier order.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@))]
    pub const fn active(&self) -> &BTreeSet<Feature> {
        &self.active
    }

    /// Activate `feature`, given what the voters have reported.
    ///
    /// The ledger is the evidence and the only evidence: there is no
    /// argument by which a caller asserts that the voters are ready.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            ledger.inv(),
        ensures
            final(self).inv(),
            old(self)@.subset_of(final(self)@),
            match r {
                Ok(()) => {
                    &&& epoch == ledger@.epoch
                    &&& ledger@.unanimous(feature)
                    &&& final(self)@ == old(self)@.insert(feature)
                },
                Err(why) => {
                    &&& final(self)@ == old(self)@
                    &&& match why {
                        ActivationError::EpochMismatch => epoch != ledger@.epoch,
                        ActivationError::AlreadyActive => old(self)@.contains(feature),
                        ActivationError::NotUnanimous { feature: refused, missing } => {
                            &&& refused == feature
                            &&& missing@.len() > 0
                            &&& forall|voter: ReplicaId| #[trigger] missing@.contains(voter)
                                <==> ledger@.voters.contains(voter)
                                    && !ledger@.supports(voter, feature)
                        },
                    }
                },
            },
    ))]
    pub fn activate(
        &mut self,
        feature: Feature,
        ledger: &SupportLedger,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ActivationError> {
        if ledger.epoch() != epoch {
            return Err(ActivationError::EpochMismatch);
        }
        if self.active.contains(&feature) {
            return Err(ActivationError::AlreadyActive);
        }
        let missing = ledger.missing(feature);
        if !missing.is_empty() {
            return Err(ActivationError::NotUnanimous { feature, missing });
        }
        self.active.insert(feature);
        Ok(())
    }

    /// Whether a binary supporting `supported` may serve a cluster with
    /// this active set.
    ///
    /// Every active feature must be one the binary supports. This is
    /// the rollback guard: an old binary started against a cluster that
    /// has moved on refuses rather than operating on state it cannot
    /// fully interpret, and it names what it is missing so the answer
    /// is "this node is too old for this cluster" rather than a
    /// puzzling failure later.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(supported),
        ensures match r {
            Ok(()) => self@.subset_of(supported@),
            Err(missing) => {
                &&& missing@.len() > 0
                &&& forall|feature: Feature| #[trigger] missing@.contains(feature)
                    <==> self@.contains(feature) && !supported@.contains(feature)
            },
        },
    ))]
    pub fn admits(&self, supported: &BTreeSet<Feature>) -> Result<(), Vec<Feature>> {
        let missing = lacking(&self.active, supported);
        if missing.is_empty() {
            Ok(())
        } else {
            Err(missing)
        }
    }
}
