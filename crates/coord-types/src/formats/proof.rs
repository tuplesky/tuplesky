//! The laws of a feature (task-d138).
#![allow(missing_docs)]

use vstd::prelude::*;

use super::*;

crate::verus_serde!(Feature);
crate::verus_ord!(Feature, feature, |feature| -> u16 { feature.number() }, []);

verus! {

impl Feature {
    /// The identifier, which is what the order compares.
    pub open spec fn number(self) -> u16 {
        match self {
            Feature::CheckpointFloor => 1,
            Feature::SealedHandoff => 2,
            Feature::LocalCheckpoint => 3,
            Feature::EarlyProposal => 4,
            Feature::EarlyProposalPrepared => 5,
            Feature::ReleaseAtExecution => 6,
            Feature::ReleaseAtExecutionPrepared => 7,
            Feature::AnswerOnRelease => 8,
            Feature::AnswerOnReleasePrepared => 9,
            Feature::BatchedRound => 10,
            Feature::BatchedRoundPrepared => 11,
            Feature::DecidedNothing => 12,
            Feature::DecidedNothingPrepared => 13,
            Feature::SessionRetirement => 14,
            Feature::SessionRetirementPrepared => 15,
            Feature::FrameLog => 16,
            Feature::FrameLogPrepared => 17,
        }
    }
}

pub open spec fn every_feature() -> Seq<Feature> {
    seq![
        Feature::CheckpointFloor,
        Feature::SealedHandoff,
        Feature::LocalCheckpoint,
        Feature::EarlyProposal,
        Feature::EarlyProposalPrepared,
        Feature::ReleaseAtExecution,
        Feature::ReleaseAtExecutionPrepared,
        Feature::AnswerOnRelease,
        Feature::AnswerOnReleasePrepared,
        Feature::BatchedRound,
        Feature::BatchedRoundPrepared,
        Feature::DecidedNothing,
        Feature::DecidedNothingPrepared,
        Feature::SessionRetirement,
        Feature::SessionRetirementPrepared,
        Feature::FrameLog,
        Feature::FrameLogPrepared,
    ]
}

/// The list leaves no feature out.
pub proof fn lemma_every_feature(feature: Feature)
    ensures
        every_feature().contains(feature),
{
    assert(every_feature()[feature.number() - 1] == feature);
}

} // verus!
