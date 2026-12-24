//! What a follower's adoptions are, and what it commits of them (task-d139;
//! design Sections 4.7 and 4.8).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use vstd::prelude::*;
pub use vstd::std_specs::iter::IteratorSpec;

pub use super::super::install::proof::{Payloads, lemma_once};
use super::*;
use crate::commands::NOTHING_ADMISSION;
use crate::commands::proof::accepting;
pub use crate::commands::proof::{Step, Table, lemma_step_keeps, steps};
pub use crate::commands::proof::{lemma_listed_push, same_paths};
pub use crate::forgetting::proof::*;
pub use crate::leader::proposals::proof::lemma_ascending;
pub use crate::nothing::proof::{replaces_facts, takes_nothing};
use crate::phase::GuardViolation;
use crate::phase::proof::rank;

pub mod ballot;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};
// ---- What was adopted ----

pub open spec fn restored() -> Adoption {
    Adoption { seqnum: None, waits: None }
}

/// What a follower adopted, and which of it is offered to the leader's
/// frontier.
pub struct Adopted {
    pub held: Map<CommandId, Adoption>,
    pub ready: Set<(u64, CommandId)>,
}

impl Adoptions {
    /// What is offered to the frontier is durable, under its number.
    pub open(in crate::follower::adoption) spec fn inv(self) -> bool {
        &&& btree_set_inv(&self.ready)
        &&& forall|key: (u64, CommandId)| #[trigger]
            self.ready@.contains(key) ==> self.by_command@.contains_key(key.1)
                && self.by_command@[key.1] == (Adoption { seqnum: Some(key.0), waits: None })
    }
}

impl View for Adoptions {
    type V = Adopted;

    open(in crate::follower::adoption) spec fn view(&self) -> Adopted {
        Adopted { held: self.by_command@, ready: self.ready@ }
    }
}

impl Adopted {
    pub open spec fn none() -> Adopted {
        Adopted { held: Map::empty(), ready: Set::empty() }
    }

    /// `c`'s adoption is offered no more.
    pub open spec fn withdrawn(self, c: CommandId) -> Set<(u64, CommandId)> {
        if self.held.contains_key(c) && self.held[c].seqnum is Some {
            self.ready.remove((self.held[c].seqnum->0, c))
        } else {
            self.ready
        }
    }

    pub open spec fn take(self, c: CommandId, adoption: Adoption) -> Adopted {
        Adopted { held: self.held.insert(c, adoption), ready: self.withdrawn(c) }
    }

    pub open spec fn written(self, c: CommandId, barrier: BarrierId) -> Adopted {
        let adoption = self.held[c];
        if self.held.contains_key(c) && adoption.waits == Some(barrier) {
            Adopted {
                held: self.held.insert(c, Adoption { waits: None, ..adoption }),
                ready: match adoption.seqnum {
                    Some(seqnum) => self.ready.insert((seqnum, c)),
                    None => self.ready,
                },
            }
        } else {
            self
        }
    }

    pub open spec fn forget(self, c: CommandId) -> Adopted {
        Adopted { held: self.held.remove(c), ready: self.withdrawn(c) }
    }

    pub open spec fn sweep(self, table: Table) -> Adopted {
        let held = unforgotten(table, self.held);
        Adopted { held, ready: self.ready.filter(|key: (u64, CommandId)| held.contains_key(key.1)) }
    }

    /// The adoption of `c` is durable, under a number up to `through`.
    pub open spec fn is_due(self, c: CommandId, through: u64) -> bool {
        &&& self.held.contains_key(c)
        &&& self.held[c].waits is None
        &&& self.held[c].seqnum is Some
        &&& self.held[c].seqnum->0 <= through
    }

    /// Every durable adoption with a number whose command isn't decided here
    /// is offered.
    pub open spec fn offers(self, table: Table) -> bool {
        forall|c: CommandId| #[trigger]
            self.held.contains_key(c) && self.held[c].waits is None && self.held[c].seqnum is Some
                && !table.has_reached(c, Phase::Commit) ==> self.ready.contains(
                (self.held[c].seqnum->0, c),
            )
    }

    /// The frontier has nothing left to commit in `table`.
    pub open spec fn none_due(self, through: u64, table: Table) -> bool {
        forall|c: CommandId| #[trigger] self.is_due(c, through) ==> !table.committable(c)
    }
}

/// `listed` is all that is offered up to `through`.
pub open spec fn lists_due(adopted: Adopted, through: u64, listed: Seq<(u64, CommandId)>) -> bool {
    forall|key: (u64, CommandId)| #[trigger]
        listed.contains(key) <==> adopted.ready.contains(key) && key.0 <= through
}

/// `gone` were committed from ACCEPT, one after the other.
pub open spec fn commits_all(before: Table, after: Table, gone: Seq<CommandId>) -> bool
    decreases gone.len(),
{
    if gone.len() == 0 {
        after == before
    } else {
        exists|between: Table| #[trigger]
            commits_one(between, after, gone.last()) && commits_all(
                before,
                between,
                gone.drop_last(),
            )
    }
}

pub open spec fn commits_one(before: Table, after: Table, c: CommandId) -> bool {
    &&& before.records.contains_key(c)
    &&& before.records[c].phase == Phase::Accept
    &&& steps(before, Step::Commit { c, result: Ok(()) }, after)
}

/// The table goes from `before` to `after` by commits of commands whose
/// adoptions are due, and by nothing else.
pub open spec fn commits_due(adopted: Adopted, through: u64, before: Table, after: Table) -> bool {
    exists|gone: Seq<CommandId>| #[trigger]
        commits_all(before, after, gone) && forall|i: int|
            0 <= i < gone.len() ==> adopted.is_due(#[trigger] gone[i], through)
}

pub(in crate::follower::adoption) proof fn lemma_commits_none(
    adopted: Adopted,
    through: u64,
    table: Table,
)
    ensures
        commits_due(adopted, through, table, table),
{
    assert(commits_all(table, table, Seq::empty()));
}

pub(in crate::follower::adoption) proof fn lemma_commits_next(
    adopted: Adopted,
    through: u64,
    first: Table,
    before: Table,
    after: Table,
    c: CommandId,
)
    requires
        commits_due(adopted, through, first, before),
        commits_one(before, after, c),
        adopted.is_due(c, through),
    ensures
        commits_due(adopted, through, first, after),
{
    let gone = choose|gone: Seq<CommandId>| #[trigger]
        commits_all(first, before, gone) && forall|i: int|
            0 <= i < gone.len() ==> adopted.is_due(#[trigger] gone[i], through);
    let more = gone.push(c);
    assert(more.drop_last() =~= gone);
    assert(more.last() == c);
    assert(commits_all(first, after, more));
    assert forall|i: int| 0 <= i < more.len() implies adopted.is_due(
        #[trigger] more[i],
        through,
    ) by {
        if i < gone.len() {
            assert(more[i] == gone[i]);
        }
    }
}

/// Past the key `c` of the index: it is out of it only if `c` is decided.
pub(in crate::follower::adoption) proof fn lemma_offers_on(
    before: Adopted,
    stood: Table,
    after: Adopted,
    table: Table,
    c: CommandId,
    seqnum: u64,
)
    requires
        before.offers(stood),
        after.held == before.held,
        after.ready == before.ready || after.ready == before.ready.remove((seqnum, c))
            && table.has_reached(c, Phase::Commit),
        forall|d: CommandId| #[trigger]
            stood.has_reached(d, Phase::Commit) ==> table.has_reached(d, Phase::Commit),
    ensures
        after.offers(table),
{
}

pub(in crate::follower::adoption) proof fn lemma_none_due(
    adopted: Adopted,
    through: u64,
    table: Table,
    listed: Seq<(u64, CommandId)>,
)
    requires
        adopted.offers(table),
        lists_due(adopted, through, listed),
        forall|i: int| 0 <= i < listed.len() ==> !table.committable((#[trigger] listed[i]).1),
    ensures
        adopted.none_due(through, table),
{
    assert forall|c: CommandId| #[trigger] adopted.is_due(c, through) implies !table.committable(
        c,
    ) by {
        if table.committable(c) {
            let key = (adopted.held[c].seqnum->0, c);
            assert(adopted.ready.contains(key));
            assert(listed.contains(key));
            let i = choose|i: int| 0 <= i < listed.len() && listed[i] == key;
            assert(!table.committable(listed[i].1));
        }
    }
}

/// The first `i` of an index, up to the end or the first past `through`.
pub(in crate::follower::adoption) proof fn lemma_listed_until(
    ready: Set<(u64, CommandId)>,
    through: u64,
    all: Seq<&(u64, CommandId)>,
    i: int,
    due: Seq<(u64, CommandId)>,
)
    requires
        0 <= i <= all.len(),
        all.unref().to_set() == ready,
        forall|j: int, k: int|
            0 <= j < k < all.len() ==> (#[trigger] all[j]).0 <= (#[trigger] all[k]).0,
        due == all.unref().take(i),
        forall|j: int| 0 <= j < due.len() ==> (#[trigger] due[j]).0 <= through,
        i < all.len() ==> all[i].0 > through,
    ensures
        forall|key: (u64, CommandId)| #[trigger]
            due.contains(key) <==> ready.contains(key) && key.0 <= through,
{
    let keys = all.unref();
    assert forall|key: (u64, CommandId)| #[trigger]
        due.contains(key) <==> ready.contains(key) && key.0 <= through by {
        if due.contains(key) {
            let j = choose|j: int| 0 <= j < due.len() && due[j] == key;
            assert(keys[j] == key);
            assert(keys.to_set().contains(key));
        }
        if ready.contains(key) && key.0 <= through {
            assert(keys.to_set().contains(key));
            let j = choose|j: int| 0 <= j < keys.len() && keys[j] == key;
            assert(*all[j] == key);
            if j >= i {
                assert(all[i].0 <= all[j].0);
            }
            assert(due[j] == key);
        }
    }
}

// ---- When a proposal arrives ----
/// `c` executed here, and has no record any more.
pub open spec fn is_retired_in(table: Table, c: CommandId) -> bool {
    !table.records.contains_key(c) && table.executed(c)
}

/// One of the two facts is a nothing, and the other isn't.
pub open spec fn contradict(held: Digest32, proposed: Digest32) -> bool {
    held != proposed && (held == NOTHING_ADMISSION || proposed == NOTHING_ADMISSION)
}

/// What the proposal `p` meets.
pub open spec fn arrival(
    table: Table,
    adopted: Adopted,
    p: FastAck,
    named: bool,
    retired: RetiredFacts,
) -> Arrival {
    let c = p.command;
    let held = table.records[c].payload;
    if table.initialized(c) && table.has_reached(c, Phase::Commit) && contradict(
        held->0,
        p.admission,
    ) {
        Arrival::Contradicts(held->0)
    } else if is_retired_in(table, c) {
        let known = adopted.held.contains_key(c);
        match retired {
            RetiredFacts::Unread => Arrival::Unread,
            RetiredFacts::Under(facts) if contradict(facts, p.admission) => Arrival::Contradicts(
                facts,
            ),
            _ => if known {
                Arrival::Adopted
            } else {
                Arrival::Decided
            },
        }
    } else if adopted.held.contains_key(c) {
        Arrival::Adopted
    } else if !table.initialized(c) || held == Some(p.admission) || p.admission
        == NOTHING_ADMISSION {
        Arrival::Held { replaces: None }
    } else if table.records[c].phase == Phase::PreAccept || table.records[c].phase == Phase::Accept
        && named {
        Arrival::Held { replaces: held }
    } else {
        Arrival::Conflicts(held->0)
    }
}

/// A proposal is held only where it can be adopted later: its command isn't
/// retired, and what is held under other facts can be replaced, by the
/// leader's payload or at once by a nothing.
pub proof fn theorem_what_is_held_can_be_adopted(
    table: Table,
    adopted: Adopted,
    p: FastAck,
    named: bool,
    retired: RetiredFacts,
)
    requires
        table.is_sound(),
        arrival(table, adopted, p, named, retired) is Held,
    ensures
        !is_retired_in(table, p.command),
        arrival(table, adopted, p, named, retired) == (Arrival::Held { replaces: None })
            <==> !rebinds(table, p),
        table.has_reached(p.command, Phase::Commit) ==> table.records[p.command].payload == Some(
            p.admission,
        ),
{
}

/// What the command of a proposal was decided under here, as far as it is
/// known: by its record, or by what was read of it once it was retired.
pub open spec fn decided_under(table: Table, c: CommandId, retired: RetiredFacts) -> Option<
    Digest32,
> {
    if table.initialized(c) && table.has_reached(c, Phase::Commit) {
        table.records[c].payload
    } else {
        match retired {
            RetiredFacts::Under(facts) if is_retired_in(table, c) => Some(facts),
            _ => None,
        }
    }
}

/// A nothing against facts, either way round, stops the replica whenever the
/// command is decided here, whether or not it is adopted, and retired or not.
/// Where what a retired command was decided under is still to be read, the
/// proposal waits for that.
pub proof fn theorem_a_second_decision_stops(
    table: Table,
    adopted: Adopted,
    p: FastAck,
    named: bool,
    retired: RetiredFacts,
)
    requires
        table.is_sound(),
    ensures
        ({
            let met = arrival(table, adopted, p, named, retired);
            let held = decided_under(table, p.command, retired);
            &&& held is Some && contradict(held->0, p.admission) ==> met == Arrival::Contradicts(
                held->0,
            )
            &&& is_retired_in(table, p.command) && retired is Unread ==> met is Unread
        }),
{
}

/// A proposal against what this replica acknowledged or decided is never
/// held, nor answered as one adopted before.
pub proof fn theorem_other_facts_are_refused(
    table: Table,
    adopted: Adopted,
    p: FastAck,
    named: bool,
    retired: RetiredFacts,
)
    requires
        table.is_sound(),
        !adopted.held.contains_key(p.command),
        table.initialized(p.command),
        table.records[p.command].payload != Some(p.admission),
        table.has_reached(p.command, Phase::Commit) || table.has_reached(p.command, Phase::Accept)
            && !named && p.admission != NOTHING_ADMISSION,
    ensures
        ({
            let held = table.records[p.command].payload->0;
            ||| arrival(table, adopted, p, named, retired) == Arrival::Conflicts(held)
            ||| arrival(table, adopted, p, named, retired) == Arrival::Contradicts(held)
        }),
{
}

// ---- When a held proposal is adopted ----
/// The command of `p` is held under other facts than the proposal's, and
/// isn't decided.
pub open spec fn rebinds(table: Table, p: FastAck) -> bool {
    &&& p.admission != NOTHING_ADMISSION
    &&& table.initialized(p.command)
    &&& rank(table.records[p.command].phase) < rank(Phase::Commit)
    &&& table.records[p.command].payload != Some(p.admission)
}

/// What the proposal needs of its own command is here: the payload, and a
/// record under the proposal's facts or a decided one. A nothing needs none.
pub open spec fn has_its_facts(table: Table, payloads: Payloads, p: FastAck) -> bool {
    p.admission == NOTHING_ADMISSION || {
        &&& table.initialized(p.command)
        &&& !rebinds(table, p)
        &&& payloads.contains_key(p.command)
    }
}

/// `p` can be adopted now.
pub open spec fn may_adopt(table: Table, payloads: Payloads, p: FastAck) -> bool {
    has_its_facts(table, payloads, p) && table.all_reached(p.deps@, Phase::Accept)
}

/// `p` cannot be adopted before `on` moves: its own command, or a dependency
/// that isn't accepted here.
pub open spec fn waits_on(table: Table, payloads: Payloads, p: FastAck, on: CommandId) -> bool {
    if has_its_facts(table, payloads, p) {
        p.deps@.contains(on) && !table.has_reached(on, Phase::Accept)
    } else {
        on == p.command
    }
}

pub type Held = Map<CommandId, HeldProposal>;

/// Each proposal is held under its command.
pub open spec fn each_its_own(held: Held) -> bool {
    forall|c: CommandId| #[trigger] held.contains_key(c) ==> held[c].proposal.command == c
}

/// `c` waits on `on`.
pub open spec fn is_under(
    waiters: Map<CommandId, BTreeSet<CommandId>>,
    on: CommandId,
    c: CommandId,
) -> bool {
    waiters.contains_key(on) && waiters[on]@.contains(c)
}

/// No held proposal is overlooked: each is in `check`, to be looked at, or is
/// under what it waits on, or was before that `moved`.
pub open spec fn attended(
    table: Table,
    payloads: Payloads,
    held: Held,
    moved: Set<CommandId>,
    check: Set<CommandId>,
    waiters: Map<CommandId, BTreeSet<CommandId>>,
) -> bool {
    forall|c: CommandId| #[trigger]
        held.contains_key(c) ==> check.contains(c) || exists|on: CommandId| #[trigger]
            is_under(waiters, on, c) && (moved.contains(on) || waits_on(
                table,
                payloads,
                held[c].proposal,
                on,
            ))
}

/// Of the held proposals in `looked`, those that can be adopted are in
/// `found`, and each other one waits on what it needs.
pub(in crate::follower) open spec fn sorted(
    table: Table,
    payloads: Payloads,
    held: Held,
    looked: Set<CommandId>,
    before: Waiters,
    after: Waiters,
    found: Seq<CommandId>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        found.contains(c) <==> looked.contains(c) && held.contains_key(c) && may_adopt(
            table,
            payloads,
            held[c].proposal,
        )
    &&& forall|on: CommandId, c: CommandId| #[trigger] before.holds(on, c) ==> after.holds(on, c)
    &&& forall|c: CommandId| #[trigger]
        looked.contains(c) && held.contains_key(c) && !found.contains(c) ==> exists|on: CommandId|
         #[trigger]
            after.holds(on, c) && waits_on(table, payloads, held[c].proposal, on)
}

pub(in crate::follower) proof fn lemma_sorted_next(
    table: Table,
    payloads: Payloads,
    held: Held,
    looked: Set<CommandId>,
    c: CommandId,
    first: Waiters,
    before: Waiters,
    after: Waiters,
    found: Seq<CommandId>,
    now: Seq<CommandId>,
)
    requires
        sorted(table, payloads, held, looked, first, before, found),
        !looked.contains(c),
        if held.contains_key(c) && may_adopt(table, payloads, held[c].proposal) {
            now == found.push(c) && after == before
        } else {
            &&& now == found
            &&& if held.contains_key(c) {
                exists|on: CommandId|
                    {
                        &&& waits_on(table, payloads, held[c].proposal, on)
                        &&& forall|b: CommandId, d: CommandId| #[trigger]
                            after.holds(b, d) <==> before.holds(b, d) || b == on && d == c
                    }
            } else {
                after == before
            }
        },
    ensures
        sorted(table, payloads, held, looked.insert(c), first, after, now),
{
    lemma_listed_push(found, c);
    let more = looked.insert(c);
    if held.contains_key(c) && !may_adopt(table, payloads, held[c].proposal) {
        let on = choose|on: CommandId|
            {
                &&& waits_on(table, payloads, held[c].proposal, on)
                &&& forall|b: CommandId, d: CommandId| #[trigger]
                    after.holds(b, d) <==> before.holds(b, d) || b == on && d == c
            };
        assert(after.holds(on, c));
    }
    assert forall|d: CommandId| #[trigger]
        more.contains(d) && held.contains_key(d) && !now.contains(d) implies exists|on: CommandId|
     #[trigger]
        after.holds(on, d) && waits_on(table, payloads, held[d].proposal, on) by {
        if d != c {
            assert(looked.contains(d));
            assert(!found.contains(d));
            let on = choose|on: CommandId| #[trigger]
                before.holds(on, d) && waits_on(table, payloads, held[d].proposal, on);
            assert(after.holds(on, d));
        }
    }
}

pub(in crate::follower) proof fn lemma_attended(
    table: Table,
    payloads: Payloads,
    held: Held,
    moved: Set<CommandId>,
    check: Set<CommandId>,
    looked: Set<CommandId>,
    first: Waiters,
    woken: Waiters,
    after: Waiters,
    found: Seq<CommandId>,
)
    requires
        forall|c: CommandId| #[trigger]
            looked.contains(c) <==> check.contains(c) || first.is_raised(held, moved, c),
        forall|on: CommandId, c: CommandId| #[trigger]
            woken.holds(on, c) <==> first.holds(on, c) && !moved.contains(on),
        sorted(table, payloads, held, looked, woken, after, found),
        attended(table, payloads, held, moved, check, first.under@),
    ensures
        forall|c: CommandId| #[trigger]
            held.contains_key(c) && may_adopt(table, payloads, held[c].proposal) ==> found.contains(
                c,
            ),
        attended(table, payloads, held, Set::empty(), found.to_set(), after.under@),
{
    assert forall|c: CommandId| #[trigger] held.contains_key(c) implies found.contains(c) || (
    exists|on: CommandId| #[trigger]
        is_under(after.under@, on, c) && waits_on(table, payloads, held[c].proposal, on)) by {
        if looked.contains(c) {
            if !found.contains(c) {
                let on = choose|on: CommandId| #[trigger]
                    after.holds(on, c) && waits_on(table, payloads, held[c].proposal, on);
                assert(is_under(after.under@, on, c));
            }
        } else {
            let on = choose|on: CommandId| #[trigger]
                is_under(first.under@, on, c) && (moved.contains(on) || waits_on(
                    table,
                    payloads,
                    held[c].proposal,
                    on,
                ));
            assert(first.holds(on, c));
            assert(woken.holds(on, c));
            assert(after.holds(on, c));
            assert(is_under(after.under@, on, c));
        }
    }
}

// ---- What an adoption makes of the table ----
/// `p`'s command is held as nothing, if `p` proposes that.
pub open spec fn values_for(before: Table, after: Table, p: FastAck, key: Seq<u8>) -> bool {
    if p.admission == NOTHING_ADMISSION {
        takes_nothing(before, after, p.command, key)
    } else {
        after == before
    }
}

pub open spec fn orders_as(before: Table, after: Table, p: FastAck) -> bool {
    steps(
        before,
        Step::RecordLeaderPath {
            c: p.command,
            seq: p.seqnum->0,
            numbered_in: Some(p.ballot),
            paths: p.paths@,
        },
        after,
    )
}

pub open spec fn accepts_as(
    before: Table,
    after: Table,
    p: FastAck,
    result: Result<(), GuardViolation>,
) -> bool {
    steps(
        before,
        Step::Adopt { c: p.command, deps: p.deps@, paths: Some(p.paths@), path: p.path, result },
        after,
    )
}

/// The steps that adopting `p` takes: its value, its place in the order of
/// each of its keys, and its order, unless the command is decided here.
pub open spec fn adopts_by_steps(before: Table, after: Table, p: FastAck, key: Seq<u8>) -> bool {
    exists|valued: Table, ordered: Table|
        {
            &&& #[trigger] values_for(before, valued, p, key)
            &&& #[trigger] orders_as(valued, ordered, p)
            &&& if before.has_reached(p.command, Phase::Commit) {
                after == ordered
            } else {
                accepts_as(ordered, after, p, Ok(()))
            }
        }
}

/// The command of `p` is here under the proposal's facts, and at ACCEPT as
/// proposed, unless it was decided before, which stays.
pub open spec fn holds_as(before: Table, after: Table, p: FastAck) -> bool {
    let c = p.command;
    let record = after.records[c];
    &&& after.records.contains_key(c)
    &&& record.payload == Some(p.admission)
    &&& if before.has_reached(c, Phase::Commit) {
        &&& before.records.contains_key(c)
        &&& record.phase == before.records[c].phase
        &&& record.deps == before.records[c].deps
    } else {
        &&& record.phase == Phase::Accept
        &&& record.deps@ == p.deps@
        &&& record.path == p.path
        &&& same_paths(p.paths@, record.paths@)
        &&& after.all_reached(p.deps@, Phase::Accept)
    }
}

/// Every record but that of `c` is as it was, or its command executed and was
/// retired.
pub open spec fn leaves_others(before: Table, after: Table, c: CommandId) -> bool {
    forall|d: CommandId| #[trigger]
        before.records.contains_key(d) && d != c ==> if after.records.contains_key(d) {
            after.records[d] == before.records[d]
        } else {
            before.executed(d)
        }
}

/// What came of adopting `p`.
pub open spec fn adopts_it(
    before: Table,
    after: Table,
    p: FastAck,
    key: Seq<u8>,
    result: Taken,
) -> bool {
    let c = p.command;
    match result {
        Taken::Waits => after == before,
        Taken::Conflicts(accepted) => {
            &&& after == before
            &&& before.records.contains_key(c)
            &&& before.records[c].payload == Some(accepted)
            &&& accepted != p.admission
            &&& p.admission == NOTHING_ADMISSION ==> before.has_reached(c, Phase::Commit)
        },
        Taken::Yes { replaced } => {
            &&& replaced == (p.admission == NOTHING_ADMISSION && replaces_facts(before, c))
            &&& adopts_by_steps(before, after, p, key)
            &&& holds_as(before, after, p)
            &&& leaves_others(before, after, c)
            &&& forall|d: CommandId| d != c ==> #[trigger] after.phase_of(d) == before.phase_of(d)
        },
    }
}

/// Only the command of `p` has another record, and only a nothing one.
pub(in crate::follower::adoption) proof fn lemma_valued_for(
    before: Table,
    valued: Table,
    p: FastAck,
    key: Seq<u8>,
)
    requires
        before.is_sound(),
        values_for(before, valued, p, key),
    ensures
        forall|d: CommandId| d != p.command ==> #[trigger] valued.phase_of(d) == before.phase_of(d),
        before.has_reached(p.command, Phase::Commit) ==> valued == before,
        !before.has_reached(p.command, Phase::Commit) ==> !valued.has_reached(
            p.command,
            Phase::Commit,
        ),
        p.admission == NOTHING_ADMISSION && !before.has_reached(p.command, Phase::Commit)
            ==> valued.initialized(p.command) && valued.records[p.command].payload == Some(
            NOTHING_ADMISSION,
        ),
{
}

pub(in crate::follower::adoption) proof fn lemma_takes_order(
    before: Table,
    valued: Table,
    ordered: Table,
    after: Table,
    p: FastAck,
    key: Seq<u8>,
    result: Result<(), GuardViolation>,
)
    requires
        before.is_sound(),
        values_for(before, valued, p, key),
        !valued.has_reached(p.command, Phase::Commit),
        valued.initialized(p.command),
        before.all_reached(p.deps@, Phase::Accept),
        orders_as(valued, ordered, p),
        accepts_as(ordered, after, p, result),
    ensures
        accepts_as(ordered, after, p, Ok(())),
{
    assert forall|d: CommandId| #[trigger] p.deps@.contains(d) implies ordered.has_reached(
        d,
        Phase::Accept,
    ) by {
        assert(before.has_reached(d, Phase::Accept));
        assert(valued.phase_of(d) == before.phase_of(d));
        assert(ordered.phase_of(d) == valued.phase_of(d));
    }
    assert(ordered.initialized(p.command));
    assert(ordered.phase_of(p.command) == valued.phase_of(p.command));
    assert(ordered.all_reached(p.deps@, Phase::Accept));
    assert(result is Ok) by {
        let accepted = choose|accepted: Table| #[trigger]
            accepting(ordered, accepted, p.command, p.deps@, result);
        assert(accepting(ordered, accepted, p.command, p.deps@, result));
    }
    match result {
        Ok(unit) => assert(unit == ()),
        Err(_) => {},
    }
}

pub(in crate::follower::adoption) proof fn lemma_adopts_it(
    before: Table,
    valued: Table,
    ordered: Table,
    after: Table,
    p: FastAck,
    key: Seq<u8>,
)
    requires
        before.is_sound(),
        values_for(before, valued, p, key),
        orders_as(valued, ordered, p),
        valued.records.contains_key(p.command),
        valued.records[p.command].payload == Some(p.admission),
        if before.has_reached(p.command, Phase::Commit) {
            after == ordered
        } else {
            accepts_as(ordered, after, p, Ok(()))
        },
    ensures
        adopts_by_steps(before, after, p, key),
        holds_as(before, after, p),
        leaves_others(before, after, p.command),
        forall|d: CommandId| d != p.command ==> #[trigger] after.phase_of(d) == before.phase_of(d),
{
}

} // verus!
