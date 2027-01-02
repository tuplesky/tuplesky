//! What execution decided, without the rows it wrote (TIP-0003, phase F7).
//!
//! A command's rows follow from its plan, and most of a plan is in the
//! command: the keys and the values. [`facts_of`] takes the rest out of a
//! plan, and [`plan_of`] gives the plan back from it, from the command and
//! from the versions that the command replaced. `proof.rs` shows that the
//! plan is the same one, for every plan that [`facts_of`] accepts.
//!
//! It accepts puts without a lease, and commands that changed nothing.
use coord_core::effect::ApplyBase;
use coord_state::{ApplyPlan, KineKv, KvEntry, KvEvent, KvEventKind, Mutation, Outcome, Response};
use coord_types::ids::{ExecutionPosition, KvRevision};
use coord_types::logical_v1::{BranchOp, CanonicalOperation};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(debug_assertions)]
pub(crate) mod checked;
#[cfg(verus_keep_ghost)]
pub mod proof;
pub mod record;
mod trusted;
#[cfg(verus_keep_ghost)]
use proof::*;
use trusted::{copy, same};

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// A put that a command names.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub struct Put<'a> {
    /// Its key.
    pub key: &'a [u8],
    /// The value it writes.
    pub value: &'a [u8],
}

/// What execution decided of one write.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteFacts {
    /// Which of the command's puts it is.
    pub put: u16,
    /// The revision at which the key was created.
    pub create_revision: KvRevision,
    /// The key's version after the write.
    pub version: u64,
    /// The revision of the version that it replaced, if the key had one.
    pub replaces: Option<KvRevision>,
}

/// What a command answered.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer<R> {
    /// This response.
    Given(R),
    /// Kine's answer to an update that it made: the entry as written.
    Updated,
}

/// What execution decided, beside the command and what a journal record says
/// of any execution: its base, its position and its revision.
///
/// `R` is a `&Response` where a record is written and a `Response` where one
/// is read.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Facts<R> {
    /// The command's writes, in order.
    pub writes: Vec<WriteFacts>,
    /// Its answer.
    pub answer: Answer<R>,
}

/// The puts that `operation` names, in order, whichever branch they are in.
pub fn puts_of(operation: &CanonicalOperation) -> Vec<Put<'_>> {
    match operation {
        CanonicalOperation::Put(put) => vec![Put {
            key: &put.key,
            value: &put.value,
        }],
        CanonicalOperation::Txn(txn) => txn
            .success
            .iter()
            .chain(&txn.failure)
            .filter_map(|op| match op {
                BranchOp::Put(put) => Some(Put {
                    key: &put.key,
                    value: &put.value,
                }),
                BranchOp::Range(_) | BranchOp::DeleteRange(_) => None,
            })
            .collect(),
        CanonicalOperation::KineCreate(create) => vec![Put {
            key: &create.key,
            value: &create.value,
        }],
        CanonicalOperation::KineUpdate(update) => vec![Put {
            key: &update.key,
            value: &update.value,
        }],
        _ => Vec::new(),
    }
}

/// The first put at or past `from` that writes `value` to `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Some(at) ==> from <= at < puts@.len() && writes(puts@[at as int], key@, value@),
))]
fn put_at(puts: &[Put<'_>], from: usize, key: &[u8], value: &[u8]) -> Option<usize> {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant from <= at,
        decreases puts@.len() - at,
    ))]
    while at < puts.len() {
        if same(puts[at].key, key) && same(puts[at].value, value) {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// Whether `entry` was written at `revision`, without a lease.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == is_plain(*entry, revision)))]
fn plain(entry: &KvEntry, revision: KvRevision) -> bool {
    entry.lease.is_none()
        && entry.lease_generation.is_none()
        && entry.mod_revision.get() == revision.get()
}

/// What is to be said of the write that `mutation` and `event` are, if it is
/// of `revision` and of one of the `puts` from `from` on.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Some(write) ==> {
            &&& from <= write.put
            &&& wrote(write, puts@, revision, *mutation, *event)
        },
))]
fn write_of(
    mutation: &Mutation,
    event: &KvEvent,
    revision: KvRevision,
    puts: &[Put<'_>],
    from: usize,
) -> Option<WriteFacts> {
    let Mutation::Write { key, entry } = mutation else {
        return None;
    };
    let (KvEventKind::Put, Some(written)) = (event.kind, &event.entry) else {
        return None;
    };
    if !plain(entry, revision) || !plain(written, revision) {
        return None;
    }
    if !same(&event.key, key)
        || !same(&written.value, &entry.value)
        || written.create_revision.get() != entry.create_revision.get()
        || written.version != entry.version
    {
        return None;
    }
    let replaces = match &event.prev {
        // Another write of this command: it is in no event row yet.
        Some(prev) if prev.mod_revision.get() >= revision.get() => return None,
        Some(prev) => Some(prev.mod_revision),
        None => None,
    };
    let put = put_at(puts, from, key, &entry.value)?;
    if put > u16::MAX as usize {
        return None;
    }
    Some(WriteFacts {
        put: put as u16,
        create_revision: entry.create_revision,
        version: entry.version,
        replaces,
    })
}

/// Whether `response` says no more than that `mutation` was made.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r ==> (mutation matches Mutation::Write { key, entry } && is_updated(*response, key@, *entry)),
))]
fn updated(response: &Response, mutation: &Mutation) -> bool {
    match (&response.outcome, mutation) {
        (
            Outcome::KineUpdated {
                updated: true,
                current: Some(current),
            },
            Mutation::Write { key, entry },
        ) => {
            response.revision.get() == entry.mod_revision.get()
                && current.ttl_seconds == 0
                && current.version == entry.version
                && current.create_revision.get() == entry.create_revision.get()
                && current.mod_revision.get() == entry.mod_revision.get()
                && same(&current.key, key)
                && same(&current.value, &entry.value)
        }
        _ => false,
    }
}

/// What execution decided in `plan`, if the plan follows from that and from
/// the command, whose puts are `puts`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Some(facts) ==> says(facts, *plan, puts@),
))]
pub fn facts_of<'a>(plan: &'a ApplyPlan, puts: &[Put<'_>]) -> Option<Facts<&'a Response>> {
    if plan.mutations.len() != plan.events.len() {
        return None;
    }
    let mut writes: Vec<WriteFacts> = Vec::with_capacity(plan.events.len());
    let mut from = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            plan.mutations@.len() == plan.events@.len(),
            writes@.len() <= plan.events@.len(),
            writes@.len() > 0 ==> plan.revision is Some,
            forall|i: int| 0 <= i < writes@.len() ==> #[trigger] wrote(
                writes@[i],
                puts@,
                plan.revision->0,
                plan.mutations@[i],
                plan.events@[i],
            ),
        decreases plan.events@.len() - writes@.len(),
    ))]
    while writes.len() < plan.events.len() {
        let i = writes.len();
        let write = write_of(
            &plan.mutations[i],
            &plan.events[i],
            plan.revision?,
            puts,
            from,
        )?;
        from = write.put as usize + 1;
        writes.push(write);
    }
    let answer = if writes.len() == 1 && updated(&plan.response, &plan.mutations[0]) {
        Answer::Updated
    } else {
        Answer::Given(&plan.response)
    };
    Some(Facts { writes, answer })
}

/// The entry that `put` writes, as `write` says.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures is_entry(r, *put, *write, revision)))]
fn entry_of(put: &Put<'_>, write: &WriteFacts, revision: KvRevision) -> KvEntry {
    KvEntry {
        value: copy(put.value),
        create_revision: write.create_revision,
        mod_revision: revision,
        version: write.version,
        lease: None,
        lease_generation: None,
    }
}

/// The plan that `facts` were taken out of, whose base, position and
/// revision the record has. `puts` are its command's, and `replaced` reads
/// the version of a key that was written at a revision.
///
/// There is none if the facts don't go with the command, or if a version
/// that a write replaced is not there.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        forall|key: &[u8], at: KvRevision| #[trigger] replaced.requires((key, at)),
    ensures
        r matches Ok(plan) ==> gives_back(facts, base, position, revision, puts@, replaced, plan),
))]
pub fn plan_of<E, L>(
    facts: Facts<Response>,
    base: ApplyBase,
    position: ExecutionPosition,
    revision: Option<KvRevision>,
    puts: &[Put<'_>],
    replaced: L,
) -> Result<Option<ApplyPlan>, E>
where
    L: Fn(&[u8], KvRevision) -> Result<Option<KvEntry>, E>,
{
    let mut mutations: Vec<Mutation> = Vec::with_capacity(facts.writes.len());
    let mut events: Vec<KvEvent> = Vec::with_capacity(facts.writes.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|key: &[u8], at: KvRevision| #[trigger] replaced.requires((key, at)),
            mutations@.len() == events@.len(),
            events@.len() <= facts.writes@.len(),
            events@.len() > 0 ==> revision is Some,
            forall|i: int| 0 <= i < events@.len() ==> #[trigger] remade(
                facts.writes@[i],
                puts@,
                revision->0,
                replaced,
                mutations@[i],
                events@[i],
            ),
        decreases facts.writes@.len() - events@.len(),
    ))]
    while events.len() < facts.writes.len() {
        let write = &facts.writes[events.len()];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(*write == facts.writes@[events@.len() as int]);
        }
        let (Some(revision), true) = (revision, (write.put as usize) < puts.len()) else {
            return Ok(None);
        };
        let put = &puts[write.put as usize];
        let prev = match write.replaces {
            Some(at) => match replaced(put.key, at)? {
                Some(entry) => Some(entry),
                None => return Ok(None),
            },
            None => None,
        };
        mutations.push(Mutation::Write {
            key: copy(put.key),
            entry: entry_of(put, write, revision),
        });
        events.push(KvEvent {
            kind: KvEventKind::Put,
            key: copy(put.key),
            entry: Some(entry_of(put, write, revision)),
            prev,
        });
    }
    let response = match facts.answer {
        Answer::Given(response) => response,
        Answer::Updated => {
            let (Some(revision), 1) = (revision, facts.writes.len()) else {
                return Ok(None);
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(remade(facts.writes@[0], puts@, revision, replaced, mutations@[0], events@[0]));
            }
            let write = &facts.writes[0];
            let put = &puts[write.put as usize];
            Response {
                revision,
                outcome: Outcome::KineUpdated {
                    updated: true,
                    current: Some(KineKv {
                        key: copy(put.key),
                        value: copy(put.value),
                        create_revision: write.create_revision,
                        mod_revision: revision,
                        version: write.version,
                        ttl_seconds: 0,
                    }),
                },
            }
        }
    };
    Ok(Some(ApplyPlan {
        base,
        position,
        revision,
        mutations,
        events,
        response,
    }))
}
