//! That a plan comes back whole from its facts and its command.
//!
//! [`lemma_comes_back`] is what it is for. A journal record that holds
//! [`Facts`] in place of a command's rows gives a start the same rows, since
//! they are made from the plan.
#![allow(missing_docs)]

use coord_core::effect::ApplyBase;
use coord_state::{
    ApplyPlan, KineKv, KvEntry, KvEvent, KvEventKind, Mutation, Outcome, RangeItem,
    RejectionReason, Response,
};
use coord_types::ids::{ExecutionPosition, KvRevision};
use vstd::prelude::*;

use super::*;

coord_types::verus_serde!(Facts<&Response>, Serialize);
coord_types::verus_serde!(Facts<Response>, Deserialize);

verus! {

#[verifier::external_type_specification]
pub struct ExKvEntry(KvEntry);

#[verifier::external_type_specification]
pub struct ExKvEvent(KvEvent);

#[verifier::external_type_specification]
pub struct ExKvEventKind(KvEventKind);

#[verifier::external_type_specification]
pub struct ExMutation(Mutation);

#[verifier::external_type_specification]
pub struct ExApplyPlan(ApplyPlan);

#[verifier::external_type_specification]
pub struct ExResponse(Response);

#[verifier::external_type_specification]
pub struct ExOutcome(Outcome);

#[verifier::external_type_specification]
pub struct ExRangeItem(RangeItem);

#[verifier::external_type_specification]
pub struct ExKineKv(KineKv);

#[verifier::external_type_specification]
pub struct ExRejectionReason(RejectionReason);

/// Two revisions of one number are one revision.
pub broadcast group laws {
    KvRevision::lemma_number,
}

/// Two entries of the same bytes and numbers.
pub open spec fn same_entry(a: KvEntry, b: KvEntry) -> bool {
    &&& a.value@ == b.value@
    &&& a.create_revision == b.create_revision
    &&& a.mod_revision == b.mod_revision
    &&& a.version == b.version
    &&& a.lease == b.lease
    &&& a.lease_generation == b.lease_generation
}

pub open spec fn same_version(a: Option<KvEntry>, b: Option<KvEntry>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => same_entry(a, b),
        (None, None) => true,
        _ => false,
    }
}

pub open spec fn same_event(a: KvEvent, b: KvEvent) -> bool {
    &&& a.kind == b.kind
    &&& a.key@ == b.key@
    &&& same_version(a.entry, b.entry)
    &&& same_version(a.prev, b.prev)
}

/// Two writes of the same entry to the same key. Of other mutations it says
/// nothing but that they are one, since no plan here has any.
pub open spec fn same_mutation(a: Mutation, b: Mutation) -> bool {
    match (a, b) {
        (Mutation::Write { key: k, entry: e }, Mutation::Write { key: l, entry: f }) => k@ == l@
            && same_entry(e, f),
        _ => a == b,
    }
}

/// Two responses that say the same.
pub open spec fn same_response(a: Response, b: Response) -> bool {
    ||| a == b
    ||| {
        &&& a.revision == b.revision
        &&& a.outcome matches Outcome::KineUpdated { updated: true, current: Some(x) }
        &&& b.outcome matches Outcome::KineUpdated { updated: true, current: Some(y) }
        &&& x.key@ == y.key@
        &&& x.value@ == y.value@
        &&& x.create_revision == y.create_revision
        &&& x.mod_revision == y.mod_revision
        &&& x.version == y.version
        &&& x.ttl_seconds == y.ttl_seconds
    }
}

/// Two plans that no row tells apart: every field is the same, to the byte.
pub open spec fn same_plan(a: ApplyPlan, b: ApplyPlan) -> bool {
    &&& a.base == b.base
    &&& a.position == b.position
    &&& a.revision == b.revision
    &&& a.mutations@.len() == b.mutations@.len()
    &&& forall|i: int|
        0 <= i < a.mutations@.len() ==> #[trigger] same_mutation(a.mutations@[i], b.mutations@[i])
    &&& a.events@.len() == b.events@.len()
    &&& forall|i: int|
        0 <= i < a.events@.len() ==> #[trigger] same_event(a.events@[i], b.events@[i])
    &&& same_response(a.response, b.response)
}

pub open spec fn writes(put: Put<'_>, key: Seq<u8>, value: Seq<u8>) -> bool {
    put.key@ == key && put.value@ == value
}

pub open spec fn is_plain(entry: KvEntry, revision: KvRevision) -> bool {
    &&& entry.lease is None
    &&& entry.lease_generation is None
    &&& entry.mod_revision@ == revision@
}

/// `entry` is what `put` writes at `revision`, with what `write` says.
pub open spec fn is_entry(
    entry: KvEntry,
    put: Put<'_>,
    write: WriteFacts,
    revision: KvRevision,
) -> bool {
    &&& entry.value@ == put.value@
    &&& entry.create_revision == write.create_revision
    &&& entry.version == write.version
    &&& entry.mod_revision == revision
    &&& entry.lease is None
    &&& entry.lease_generation is None
}

/// `mutation` and `event` are the write of `put` that `write` tells of.
pub open spec fn is_write(
    write: WriteFacts,
    puts: Seq<Put<'_>>,
    revision: KvRevision,
    mutation: Mutation,
    event: KvEvent,
) -> bool {
    &&& write.put < puts.len()
    &&& mutation matches Mutation::Write { key, entry }
    &&& key@ == puts[write.put as int].key@
    &&& is_entry(entry, puts[write.put as int], write, revision)
    &&& event.kind == KvEventKind::Put
    &&& event.key@ == key@
    &&& event.entry matches Some(written)
    &&& is_entry(written, puts[write.put as int], write, revision)
}

/// [`is_write`], and `write` names the version that it replaced, which an
/// earlier command wrote.
pub open spec fn wrote(
    write: WriteFacts,
    puts: Seq<Put<'_>>,
    revision: KvRevision,
    mutation: Mutation,
    event: KvEvent,
) -> bool {
    &&& is_write(write, puts, revision, mutation, event)
    &&& match event.prev {
        Some(prev) => write.replaces == Some(prev.mod_revision) && prev.mod_revision@ < revision@,
        None => write.replaces is None,
    }
}

/// `response` says that `entry` was written to `key`, and no more.
pub open spec fn is_updated(response: Response, key: Seq<u8>, entry: KvEntry) -> bool {
    &&& response.revision == entry.mod_revision
    &&& response.outcome matches Outcome::KineUpdated { updated: true, current: Some(current) }
    &&& current.key@ == key
    &&& current.value@ == entry.value@
    &&& current.create_revision == entry.create_revision
    &&& current.mod_revision == entry.mod_revision
    &&& current.version == entry.version
    &&& current.ttl_seconds == 0
}

/// `facts` say of `plan` all that a command with these `puts` doesn't.
pub open spec fn says(facts: Facts<&Response>, plan: ApplyPlan, puts: Seq<Put<'_>>) -> bool {
    &&& plan.mutations@.len() == facts.writes@.len()
    &&& plan.events@.len() == facts.writes@.len()
    &&& facts.writes@.len() > 0 ==> plan.revision is Some
    &&& forall|i: int|
        0 <= i < facts.writes@.len() ==> #[trigger] wrote(
            facts.writes@[i],
            puts,
            plan.revision->0,
            plan.mutations@[i],
            plan.events@[i],
        )
    &&& match facts.answer {
        Answer::Given(response) => *response == plan.response,
        Answer::Updated => {
            &&& plan.mutations@.len() == 1
            &&& plan.mutations@[0] matches Mutation::Write { key, entry }
            &&& is_updated(plan.response, key@, entry)
        },
    }
}

/// [`is_write`], and the version that it replaced is the one that `replaced`
/// read.
#[verifier::prophetic]
pub open spec fn remade<E, L>(
    write: WriteFacts,
    puts: Seq<Put<'_>>,
    revision: KvRevision,
    replaced: L,
    mutation: Mutation,
    event: KvEvent,
) -> bool where L: Fn(&[u8], KvRevision) -> Result<Option<KvEntry>, E> {
    &&& is_write(write, puts, revision, mutation, event)
    &&& match write.replaces {
        Some(at) => event.prev is Some && replaced.ensures(
            (puts[write.put as int].key, at),
            Ok(event.prev),
        ),
        None => event.prev is None,
    }
}

/// Some write or the answer doesn't go with the command, or a version that a
/// write replaced is not there.
#[verifier::prophetic]
pub open spec fn misfit<E, L>(
    facts: Facts<Response>,
    revision: Option<KvRevision>,
    puts: Seq<Put<'_>>,
    replaced: L,
) -> bool where L: Fn(&[u8], KvRevision) -> Result<Option<KvEntry>, E> {
    ||| revision is None && facts.writes@.len() > 0
    ||| exists|i: int|
        0 <= i < facts.writes@.len() && (#[trigger] facts.writes@[i]).put >= puts.len()
    ||| exists|i: int|
        0 <= i < facts.writes@.len() && {
            let write = #[trigger] facts.writes@[i];
            write.put < puts.len() && write.replaces is Some && replaced.ensures(
                (puts[write.put as int].key, write.replaces->0),
                Ok(None),
            )
        }
    ||| facts.answer is Updated && (revision is None || facts.writes@.len() != 1)
}

/// `plan` is what `facts` and the command make, or they go together with
/// nothing.
#[verifier::prophetic]
pub open spec fn gives_back<E, L>(
    facts: Facts<Response>,
    base: ApplyBase,
    position: ExecutionPosition,
    revision: Option<KvRevision>,
    puts: Seq<Put<'_>>,
    replaced: L,
    plan: Option<ApplyPlan>,
) -> bool where L: Fn(&[u8], KvRevision) -> Result<Option<KvEntry>, E> {
    match plan {
        None => misfit(facts, revision, puts, replaced),
        Some(plan) => {
            &&& plan.base == base
            &&& plan.position == position
            &&& plan.revision == revision
            &&& plan.mutations@.len() == facts.writes@.len()
            &&& plan.events@.len() == facts.writes@.len()
            &&& facts.writes@.len() > 0 ==> revision is Some
            &&& forall|i: int|
                0 <= i < facts.writes@.len() ==> #[trigger] remade(
                    facts.writes@[i],
                    puts,
                    revision->0,
                    replaced,
                    plan.mutations@[i],
                    plan.events@[i],
                )
            &&& match facts.answer {
                Answer::Given(response) => plan.response == response,
                Answer::Updated => {
                    &&& plan.mutations@.len() == 1
                    &&& plan.mutations@[0] matches Mutation::Write { key, entry }
                    &&& is_updated(plan.response, key@, entry)
                },
            }
        },
    }
}

/// `read` are the facts that a record held for `written`.
pub open spec fn held(written: Facts<&Response>, read: Facts<Response>) -> bool {
    &&& read.writes@ == written.writes@
    &&& match (written.answer, read.answer) {
        (Answer::Given(a), Answer::Given(b)) => *a == b,
        (Answer::Updated, Answer::Updated) => true,
        _ => false,
    }
}

/// `replaced` reads each version that `plan` replaced, as it was then.
#[verifier::prophetic]
pub open spec fn reads_back<E, L>(
    replaced: L,
    facts: Facts<&Response>,
    plan: ApplyPlan,
    puts: Seq<Put<'_>>,
) -> bool where L: Fn(&[u8], KvRevision) -> Result<Option<KvEntry>, E> {
    forall|i: int, version: Option<KvEntry>|
        #![trigger facts.writes@[i], same_version(version, plan.events@[i].prev)]
        0 <= i < facts.writes@.len() && facts.writes@[i].replaces is Some && replaced.ensures(
            (puts[facts.writes@[i].put as int].key, facts.writes@[i].replaces->0),
            Ok(version),
        ) ==> same_version(version, plan.events@[i].prev)
}

/// **The plan comes back whole.** Facts were taken out of `plan`, and a
/// record held them. What [`plan_of`] gives back from them, from the same
/// command, and from the versions that it replaced is a plan, and the same
/// one.
pub proof fn lemma_comes_back<E, L>(
    plan: ApplyPlan,
    puts: Seq<Put<'_>>,
    written: Facts<&Response>,
    read: Facts<Response>,
    replaced: L,
    back: Option<ApplyPlan>,
) where L: Fn(&[u8], KvRevision) -> Result<Option<KvEntry>, E>
    requires
        says(written, plan, puts),
        held(written, read),
        reads_back(replaced, written, plan, puts),
        gives_back(read, plan.base, plan.position, plan.revision, puts, replaced, back),
    ensures
        back matches Some(back) && same_plan(back, plan),
{
    assert forall|i: int| 0 <= i < written.writes@.len() implies wrote(
        #[trigger] written.writes@[i],
        puts,
        plan.revision->0,
        plan.mutations@[i],
        plan.events@[i],
    ) by {}
    if back is None {
        if read.answer is Updated {
            assert(written.writes@[0].put < puts.len());
        }
        let i = choose|i: int|
            0 <= i < read.writes@.len() && {
                let write = #[trigger] read.writes@[i];
                write.put < puts.len() && write.replaces is Some && replaced.ensures(
                    (puts[write.put as int].key, write.replaces->0),
                    Ok(None),
                )
            };
        assert(written.writes@[i].put < puts.len());
        assert(same_version(None, plan.events@[i].prev));
        assert(false);
    }
    let back = back->0;
    assert forall|i: int| 0 <= i < back.events@.len() implies #[trigger] same_event(
        back.events@[i],
        plan.events@[i],
    ) && same_mutation(back.mutations@[i], plan.mutations@[i]) by {
        let write = written.writes@[i];
        assert(remade(
            read.writes@[i],
            puts,
            plan.revision->0,
            replaced,
            back.mutations@[i],
            back.events@[i],
        ));
        if write.replaces is Some {
            assert(same_version(back.events@[i].prev, plan.events@[i].prev));
        }
    }
    assert forall|i: int| 0 <= i < back.mutations@.len() implies #[trigger] same_mutation(
        back.mutations@[i],
        plan.mutations@[i],
    ) by {
        assert(same_event(back.events@[i], plan.events@[i]));
    }
    if read.answer is Updated {
        assert(same_mutation(back.mutations@[0], plan.mutations@[0]));
    }
}

} // verus!
