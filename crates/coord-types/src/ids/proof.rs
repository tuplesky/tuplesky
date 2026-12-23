//! The laws of the identifiers and the counters.
#![allow(missing_docs)]

use core::cmp::Ordering;

use vstd::prelude::*;
use vstd::std_specs::cmp::OrdSpec;

use super::*;
use crate::error::{CounterOverflow, DecodeError};
use crate::identity::{CommandId, Digest32, RetryKey};
use crate::laws::trusted::axiom_bytes_ordered;

verus! {

#[verifier::external_type_specification]
pub struct ExCounterOverflow(CounterOverflow);

#[verifier::external_type_specification]
pub struct ExDecodeError(DecodeError);

impl Ballot {
    /// The order of two ballots of one epoch: the number, then the leader.
    pub open spec fn same_epoch_order(self, other: Ballot) -> Option<Ordering> {
        if self.epoch != other.epoch {
            None
        } else {
            match self.number.cmp_spec(&other.number) {
                Ordering::Equal => Some(
                    self.leader.order_key().cmp_spec(&other.leader.order_key()),
                ),
                order => Some(order),
            }
        }
    }
}

} // verus!
crate::verus_eq!(Ballot);

/// An identifier is ordered by its bytes.
macro_rules! id {
    ($name:ident, $module:ident) => {
        crate::verus_ord!($name, $module, |id| -> [u8; 16] { id.0 }, [broadcast use axiom_bytes_ordered;]);
    };
}

id!(ClusterId, cluster_id);
id!(DomainId, domain_id);
id!(NamespaceId, namespace_id);
id!(SessionId, session_id);
id!(ClientInstanceId, client_instance_id);
id!(ReplicaId, replica_id);
id!(LeaseId, lease_id);
id!(ReadFenceId, read_fence_id);
id!(PrincipalId, principal_id);
id!(TrustRuleId, trust_rule_id);
id!(PolicyRuleId, policy_rule_id);
id!(StoreInstanceId, store_instance_id);

crate::verus_ord!(Digest32, digest32, |digest| -> [u8; 32] { digest.0 }, [broadcast use axiom_bytes_ordered;]);
crate::verus_ord!(CommandId, command_id, |id| -> Digest32 { id.0 }, [broadcast use digest32::lemma_ordered;]);
crate::verus_ord!(
    RetryKey,
    retry_key,
    |key| -> (ClusterId, DomainId, SessionId, ClientInstanceId, RequestSequence) {
        (key.cluster_id, key.domain_id, key.session_id, key.client_instance_id, key.request_sequence)
    },
    [
        broadcast use {
            cluster_id::lemma_ordered, domain_id::lemma_ordered, session_id::lemma_ordered,
            client_instance_id::lemma_ordered, request_sequence::lemma_ordered,
        };
        lemma_retry_key();
    ]
);

verus! {

/// The order of a retry key's fields tells two keys apart.
proof fn lemma_retry_key()
    ensures
        vstd::laws_cmp::obeys_cmp_concrete_eq::<
            (ClusterId, DomainId, SessionId, ClientInstanceId, RequestSequence),
        >(),
{
    broadcast use {
        cluster_id::lemma_ordered,
        domain_id::lemma_ordered,
        session_id::lemma_ordered,
        client_instance_id::lemma_ordered,
        request_sequence::lemma_ordered,
    };

    assert(vstd::laws_cmp::obeys_cmp::<ClusterId>());
    assert(vstd::laws_cmp::obeys_cmp::<DomainId>());
    assert(vstd::laws_cmp::obeys_cmp::<SessionId>());
    assert(vstd::laws_cmp::obeys_cmp::<ClientInstanceId>());
    assert(vstd::laws_cmp::obeys_cmp::<RequestSequence>());
}

} // verus!
/// A counter is ordered by its number, which `@` is, and which never passes
/// `last`.
macro_rules! counter {
    ($name:ident, $module:ident, $last:expr) => {
        verus! {

        impl View for $name {
            type V = u64;

            open(in crate::ids) spec fn view(&self) -> u64 {
                self.0
            }
        }

        impl $name {
            pub open spec fn last() -> u64 {
                $last
            }

            pub broadcast proof fn lemma_number(a: $name, b: $name)
                ensures
                    #[trigger] a@ == #[trigger] b@ ==> a == b,
            {
            }
        }

        } // verus!
        crate::verus_ord!($name, $module, |counter| -> u64 { counter.view() }, []);
    };
}

counter!(KvRevision, kv_revision, KV_REVISION_MAX);
counter!(ExecutionPosition, execution_position, u64::MAX);
counter!(ConfigurationEpoch, configuration_epoch, u64::MAX);
counter!(EndpointGeneration, endpoint_generation, u64::MAX);
counter!(CatalogGeneration, catalog_generation, u64::MAX);
counter!(LocalJournalSeq, local_journal_seq, u64::MAX);
counter!(FinalizedFrameSeq, finalized_frame_seq, u64::MAX);
counter!(RequestSequence, request_sequence, u64::MAX);
counter!(LeaseGeneration, lease_generation, u64::MAX);
counter!(ReplicaIncarnation, replica_incarnation, u64::MAX);
counter!(LeaseAuthorityEpoch, lease_authority_epoch, u64::MAX);
