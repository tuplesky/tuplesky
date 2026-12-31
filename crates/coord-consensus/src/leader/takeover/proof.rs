//! A new leader proposes all of its selection, each command once and after
//! what it depends on, and all of it in one order (task-d139; design Section
//! 4.9).
#![allow(missing_docs)]

use coord_types::CommandId;
use vstd::prelude::*;

use super::*;
use crate::commands::proof::Table;
pub use crate::commands::proof::lemma_listed_push;
pub use crate::forgetting::proof::{lemma_take_one, machine_laws};
pub use crate::graph::proof::{
    Graph, follows, is_walk, lemma_reach_first, lemma_reach_on, reachable,
};
pub use crate::nothing::proof::{Attested, Step, replaces_facts, steps, takes_nothing};
pub use crate::phase::proof::rank;
pub use crate::recovery::order::proof::{ascending, later_than, lemma_ascending, lemma_later};
pub use crate::recovery::proof::{Entries, btree_map_inv, btree_set_inv, is_order, needs};
use vstd::std_specs::cmp::{OrdSpec, PartialOrdSpec};
pub use vstd::std_specs::iter::IteratorSpec;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

pub open spec fn selection_inv(decision: SyncDecision) -> bool {
    &&& btree_map_inv(&decision.entries)
    &&& btree_set_inv(&decision.reproposed)
    &&& btree_set_inv(&decision.nothing)
}

/// The value that a selection gives `c`.
pub(in crate::leader) open spec fn selected(decision: SyncDecision, c: CommandId) -> Selected {
    let entries = decision.entries@;
    if decision.nothing@.contains(c) || entries.contains_key(c) && entries[c].admission == Some(
        NOTHING_ADMISSION,
    ) {
        Selected::Nothing
    } else if entries.contains_key(c) && entries[c].admission is Some {
        Selected::Facts(entries[c].admission->0)
    } else {
        Selected::Held
    }
}

/// A selection, and what the replica that leads with it holds.
pub ghost struct Taking {
    pub decision: SyncDecision,
    pub table: Table,
    /// The key that every command names.
    pub key: Seq<u8>,
    /// What it took in after it cut its own report.
    pub arrived: Set<CommandId>,
}

/// What the new leader reads of the entries, whatever arrived.
pub open spec fn on(decision: SyncDecision, table: Table) -> Taking {
    Taking { decision, table, key: Seq::empty(), arrived: Set::empty() }
}

impl Taking {
    pub open spec fn entries(self) -> Entries {
        self.decision.entries@
    }

    pub open spec fn decided(self, c: CommandId) -> bool {
        self.table.has_reached(c, Phase::Commit)
    }

    /// `c` is committed here with nothing after it, or executed here last.
    pub open spec fn is_last(self, c: CommandId) -> bool {
        self.table.is_committed_tail(self.key, c) || self.table.last == Some(c)
    }

    /// `c` is proposed afresh, if there is anything to propose it from.
    pub open spec fn held_back(self, c: CommandId) -> bool {
        !self.entries().contains_key(c) && self.decision.reproposed@.contains(c) && !self.decided(c)
    }

    /// The entry `c` has nothing left to decide.
    pub open spec fn is_done(self, c: CommandId) -> bool {
        rank(self.entries()[c].phase) >= rank(Phase::Commit) && self.table.executed(c)
    }

    /// `c` is proposed, and is no entry: the selection proposes it again,
    /// and it is here or is given the value nothing, or it arrived since.
    pub open spec fn afresh(self, c: CommandId) -> bool {
        ||| self.held_back(c) && (self.table.phase_of(c) is Some || self.decision.nothing@.contains(
            c,
        ))
        ||| self.arrived.contains(c) && !self.entries().contains_key(c)
            && !self.decision.reproposed@.contains(c) && self.table.phase_of(c) == Some(
            Phase::PreAccept,
        )
    }

    /// What the new leader proposes.
    pub open spec fn proposes(self, c: CommandId) -> bool {
        if self.entries().contains_key(c) {
            !self.is_done(c)
        } else {
            self.afresh(c)
        }
    }

    /// Nothing is both an entry and to be proposed again, but what is decided
    /// here.
    pub open spec fn apart(self) -> bool {
        forall|c: CommandId| #[trigger]
            self.entries().contains_key(c) && self.decision.reproposed@.contains(c)
                ==> self.decided(c)
    }

    /// The selection has no gap: a dependency of an entry is an entry, is
    /// proposed again or is decided here, and is as far along here as the
    /// entry, if that is decided. And what the replica holds as committed or
    /// executed last is decided.
    pub open spec fn whole(self) -> bool {
        &&& forall|c: CommandId| #[trigger] self.is_last(c) ==> self.decided(c)
        &&& forall|c: CommandId, d: CommandId|
            #![trigger self.entries().contains_key(c), self.table.phase_of(d)]
            self.entries().contains_key(c) && self.entries()[c].deps@.contains(d) ==> {
                &&& self.entries().contains_key(d) || self.decision.reproposed@.contains(d)
                    || self.decided(d)
                &&& self.decided(c) ==> self.decided(d)
                &&& self.table.executed(c) ==> self.table.executed(d)
            }
    }

    /// Every command to be proposed again can be: it is here, or is given
    /// the value nothing.
    pub open spec fn knows_all(self) -> bool {
        forall|c: CommandId| #[trigger] self.held_back(c) ==> self.afresh(c)
    }

    /// Of the entries `a` and `b`, one comes after the other.
    pub open spec fn are_ordered(self, a: CommandId, b: CommandId) -> bool {
        ||| reachable(graph(self.entries()), self.entries()[a].deps@, b)
        ||| reachable(graph(self.entries()), self.entries()[b].deps@, a)
    }

    /// Of any two entries that are not executed here, and whose last
    /// re-proposed command is the same or that follow none, one comes after
    /// the other. Nothing is asked of two that follow different ones: those
    /// may name nothing in common, and the new leader's chain orders them.
    pub open spec fn in_one_order(self) -> bool {
        forall|after: Map<CommandId, CommandId>, a: CommandId, b: CommandId|
            #![trigger follow_alike(after, a, b), self.is_after(self.entries().dom(), after)]
            self.is_after(self.entries().dom(), after) && follow_alike(after, a, b)
                && self.entries().contains_key(a) && self.entries().contains_key(b) && a != b
                && !self.table.executed(a) && !self.table.executed(b) ==> self.are_ordered(a, b)
    }

    // ---- What an entry waits for ----
    /// The last re-proposed command that a dependency brings.
    pub open spec fn brings(self, after: Map<CommandId, CommandId>, d: CommandId) -> Option<
        CommandId,
    > {
        if self.entries().contains_key(d) {
            if after.contains_key(d) {
                Some(after[d])
            } else {
                None
            }
        } else if self.held_back(d) {
            Some(d)
        } else {
            None
        }
    }

    /// `after` holds, of each command of `read`, the last re-proposed command
    /// that it follows, if any.
    pub open spec fn is_after(
        self,
        read: Set<CommandId>,
        after: Map<CommandId, CommandId>,
    ) -> bool {
        &&& forall|c: CommandId| #[trigger] after.contains_key(c) ==> read.contains(c)
        &&& forall|c: CommandId| #[trigger]
            read.contains(c) ==> self.entries().contains_key(c) && comes_after(
                self,
                self.entries()[c].deps@,
                after,
                if after.contains_key(c) {
                    Some(after[c])
                } else {
                    None
                },
            )
    }

    // ---- What is proposed ----
    /// The proposal is the selection's: an entry has the dependencies it was
    /// selected with.
    pub(in crate::leader) open spec fn gives(self, made: Reproposal) -> bool {
        &&& self.proposes(made.command)
        &&& made.value == selected(self.decision, made.command)
        &&& self.entries().contains_key(made.command) ==> made.deps@
            == self.entries()[made.command].deps@
    }

    pub(in crate::leader) open spec fn is_fresh(self, made: Reproposal) -> bool {
        !self.entries().contains_key(made.command)
    }

    /// What everything proposed afresh follows: what is decided here with
    /// nothing after it, and the last entry that is not executed here and
    /// follows nothing proposed afresh.
    pub(in crate::leader) open spec fn comes_first(
        self,
        entries: Seq<Reproposal>,
        c: CommandId,
    ) -> bool {
        ||| self.is_last(c)
        ||| exists|i: int| #[trigger]
            is_tail(self.table, commands(entries), i) && entries[i].command == c
    }
}

/// `a` and `b` follow the same re-proposed command last, or none.
pub open spec fn follow_alike(
    after: Map<CommandId, CommandId>,
    a: CommandId,
    b: CommandId,
) -> bool {
    &&& after.contains_key(a) == after.contains_key(b)
    &&& after.contains_key(a) ==> after[a] == after[b]
}

/// `i` is the last of `listed` that is not executed.
pub open spec fn is_tail(table: Table, listed: Seq<CommandId>, i: int) -> bool {
    &&& 0 <= i < listed.len()
    &&& !table.executed(listed[i])
    &&& forall|j: int| i < j < listed.len() ==> table.executed(#[trigger] listed[j])
}

/// `last` is the last of what `deps` bring.
pub open spec fn comes_after(
    on: Taking,
    deps: Seq<CommandId>,
    after: Map<CommandId, CommandId>,
    last: Option<CommandId>,
) -> bool {
    &&& last is Some ==> exists|d: CommandId| #[trigger]
        deps.contains(d) && on.brings(after, d) == last
    &&& forall|d: CommandId| #[trigger]
        deps.contains(d) && on.brings(after, d) is Some ==> last is Some && !later_than(
            on.brings(after, d)->0,
            last->0,
        )
}

pub proof fn lemma_compared(a: CommandId, b: CommandId)
    ensures
        a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)),
{
    use vstd::laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_partial_cmp_spec_properties};

    assert(obeys_cmp::<CommandId>());
    reveal(obeys_cmp_ord);
    reveal(obeys_partial_cmp_spec_properties);
}

pub open spec fn later_of(a: Option<CommandId>, b: Option<CommandId>) -> Option<CommandId> {
    match (a, b) {
        (Some(a), Some(b)) => Some(
            if later_than(b, a) {
                b
            } else {
                a
            },
        ),
        (Some(a), None) => Some(a),
        (None, b) => b,
    }
}

pub(in crate::leader) open spec fn commands(made: Seq<Reproposal>) -> Seq<CommandId> {
    made.map_values(|one: Reproposal| one.command)
}

pub open spec fn graph(entries: Entries) -> Graph {
    |c: CommandId|
        if entries.contains_key(c) {
            Some(entries[c].deps@)
        } else {
            None
        }
}

/// What each entry, and each command proposed afresh, depends on.
pub(in crate::leader) open spec fn order_of(entries: Entries, chain: Seq<Reproposal>) -> Graph {
    |c: CommandId|
        if entries.contains_key(c) {
            Some(entries[c].deps@)
        } else if commands(chain).contains(c) {
            Some(chain[commands(chain).index_of(c)].deps@)
        } else {
            None
        }
}

/// `deps` are after all that comes first and after the first `count` of
/// `chain`.
pub(in crate::leader) open spec fn are_after(
    on: Taking,
    entries: Seq<Reproposal>,
    chain: Seq<Reproposal>,
    deps: Seq<CommandId>,
    count: int,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        on.comes_first(entries, c) ==> reachable(order_of(on.entries(), chain), deps, c)
    &&& forall|j: int|
        0 <= j < count ==> reachable(
            order_of(on.entries(), chain),
            deps,
            (#[trigger] chain[j]).command,
        )
}

/// Each of `deps` that is proposed is among the first `count` of `made`.
pub(in crate::leader) open spec fn proposed_before(
    on: Taking,
    made: Seq<Reproposal>,
    deps: Seq<CommandId>,
    count: int,
) -> bool {
    forall|d: CommandId| #[trigger]
        deps.contains(d) && on.proposes(d) ==> commands(made).take(count).contains(d)
}

/// `deps` are of what comes first and of the first `count` of `chain`.
pub(in crate::leader) open spec fn are_of(
    on: Taking,
    entries: Seq<Reproposal>,
    chain: Seq<Reproposal>,
    deps: Seq<CommandId>,
    count: int,
) -> bool {
    forall|d: CommandId| #[trigger]
        deps.contains(d) ==> on.comes_first(entries, d) || commands(chain).take(count).contains(d)
}

/// Each entry of `chain` comes after what is proposed afresh before it.
pub(in crate::leader) open spec fn follow_fresh(on: Taking, chain: Seq<Reproposal>) -> bool {
    forall|i: int, j: int|
        #![trigger chain[i], chain[j]]
        0 <= i < j < chain.len() && on.is_fresh(chain[i]) ==> reachable(
            order_of(on.entries(), chain),
            chain[j].deps@,
            chain[i].command,
        )
}

/// `chain[k]` is proposed afresh, and is the last such before `j`.
pub(in crate::leader) open spec fn is_last_fresh(
    on: Taking,
    chain: Seq<Reproposal>,
    k: int,
    j: int,
) -> bool {
    &&& 0 <= k < j
    &&& on.is_fresh(chain[k])
    &&& forall|m: int| k < m < j ==> !on.is_fresh(#[trigger] chain[m])
}

/// Each entry of `chain` is proposed after the re-proposed command that it
/// follows last, with no other proposed afresh in between.
pub(in crate::leader) open spec fn follow_their_last(
    on: Taking,
    after: Map<CommandId, CommandId>,
    chain: Seq<Reproposal>,
) -> bool {
    forall|j: int|
        0 <= j < chain.len() && !on.is_fresh(#[trigger] chain[j]) ==> after.contains_key(
            chain[j].command,
        ) && exists|k: int| #[trigger]
            is_last_fresh(on, chain, k, j) && chain[k].command == after[chain[j].command]
}

/// `after` holds the last re-proposed command that each entry follows, and
/// `made` proposes the entries by it.
pub(in crate::leader) open spec fn groups(
    on: Taking,
    after: Map<CommandId, CommandId>,
    made: TakeOver,
) -> bool {
    &&& on.is_after(on.entries().dom(), after)
    &&& forall|i: int|
        0 <= i < made.entries@.len() ==> !after.contains_key((#[trigger] made.entries@[i]).command)
    &&& on.knows_all() ==> follow_their_last(on, after, made.chain@)
}

impl TakeOver {
    pub(in crate::leader) open spec fn made(self) -> Seq<Reproposal> {
        self.entries@ + self.chain@
    }

    /// All that a new leader's proposals are.
    pub(in crate::leader) open spec fn takes(self, on: Taking) -> bool {
        &&& commands(self.made()).no_duplicates()
        &&& forall|c: CommandId| #[trigger] commands(self.made()).contains(c) <==> on.proposes(c)
        &&& forall|i: int| 0 <= i < self.made().len() ==> on.gives(#[trigger] self.made()[i])
        &&& forall|i: int|
            0 <= i < self.entries@.len() ==> !on.is_fresh(#[trigger] self.entries@[i])
        &&& forall|i: int|
            0 <= i < self.chain@.len() && on.is_fresh(#[trigger] self.chain@[i]) ==> are_after(
                on,
                self.entries@,
                self.chain@,
                self.chain@[i].deps@,
                i,
            )
        &&& are_after(on, self.entries@, self.chain@, self.tails@, self.chain@.len() as int)
        &&& on.knows_all() ==> follow_fresh(on, self.chain@)
        &&& exists|after: Map<CommandId, CommandId>| #[trigger] groups(on, after, self)
        &&& on.whole() ==> {
            &&& forall|i: int|
                0 <= i < self.made().len() ==> proposed_before(
                    on,
                    self.made(),
                    (#[trigger] self.made()[i]).deps@,
                    i,
                )
            &&& forall|i: int|
                0 <= i < self.chain@.len() && on.is_fresh(#[trigger] self.chain@[i]) ==> are_of(
                    on,
                    self.entries@,
                    self.chain@,
                    self.chain@[i].deps@,
                    i,
                )
            &&& are_of(on, self.entries@, self.chain@, self.tails@, self.chain@.len() as int)
        }
    }
}

// ---- Reading the entries ----
pub proof fn lemma_comes_after_next(
    on: Taking,
    deps: Seq<CommandId>,
    i: int,
    after: Map<CommandId, CommandId>,
    before: Option<CommandId>,
    brought: Option<CommandId>,
    last: Option<CommandId>,
)
    requires
        0 <= i < deps.len(),
        comes_after(on, deps.take(i), after, before),
        brought == on.brings(after, deps[i]),
        last == later_of(before, brought),
    ensures
        comes_after(on, deps.take(i + 1), after, last),
{
    let (fewer, more) = (deps.take(i), deps.take(i + 1));
    assert(more =~= fewer.push(deps[i]));
    assert(more[i] == deps[i]);
    assert forall|d: CommandId| #[trigger] more.contains(d) implies fewer.contains(d) || d
        == deps[i] by {
        let k = choose|k: int| 0 <= k < more.len() && more[k] == d;
        if k < i {
            assert(fewer[k] == d);
        }
    }
    if before is Some {
        let d = choose|d: CommandId| #[trigger] fewer.contains(d) && on.brings(after, d) == before;
        let k = choose|k: int| 0 <= k < fewer.len() && fewer[k] == d;
        assert(more[k] == d);
        assert(more.contains(d));
    }
    assert(more.contains(deps[i]));
    if let (Some(a), Some(b)) = (before, brought) {
        lemma_later(a, b);
        lemma_later(b, a);
    }
    if let Some(b) = brought {
        lemma_later(b, b);
    }
}

/// What `read` says of the entries in `seen`, of each of which `after` holds
/// the last re-proposed command that it follows.
pub(in crate::leader) open spec fn is_read_of(
    on: Taking,
    seen: Set<CommandId>,
    after: Map<CommandId, CommandId>,
    read: Read,
) -> bool {
    &&& on.is_after(seen, after)
    &&& forall|c: CommandId| #[trigger] after.contains_key(c) ==> on.held_back(after[c])
    &&& forall|c: CommandId| #[trigger] seen.contains(c) ==> needs(on.entries(), c).subset_of(seen)
    &&& reads_at_once(on, seen, after, read.at_once@, read.tail)
    &&& reads_waiting(on, seen, after, read.waiting@)
}

pub(in crate::leader) open spec fn is_read(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
) -> bool {
    is_read_of(on, on.entries().dom(), after, read)
}

pub(in crate::leader) open spec fn reads_at_once(
    on: Taking,
    seen: Set<CommandId>,
    after: Map<CommandId, CommandId>,
    at_once: Seq<Reproposal>,
    tail: Option<CommandId>,
) -> bool {
    &&& commands(at_once).no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        commands(at_once).contains(c) <==> seen.contains(c) && !after.contains_key(c)
            && !on.is_done(c)
    &&& forall|i: int| 0 <= i < at_once.len() ==> on.gives(#[trigger] at_once[i])
    &&& forall|i: int, d: CommandId|
        #![trigger at_once[i], needs(on.entries(), at_once[i].command).contains(d)]
        0 <= i < at_once.len() && needs(on.entries(), at_once[i].command).contains(d)
            && on.proposes(d) ==> commands(at_once).take(i).contains(d)
    &&& match tail {
        Some(tail) => exists|i: int| #[trigger]
            is_tail(on.table, commands(at_once), i) && at_once[i].command == tail,
        None => forall|i: int|
            0 <= i < at_once.len() ==> on.table.executed((#[trigger] at_once[i]).command),
    }
}

pub open spec fn reads_waiting(
    on: Taking,
    seen: Set<CommandId>,
    after: Map<CommandId, CommandId>,
    waiting: Map<CommandId, Vec<CommandId>>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) ==> waiting.contains_key(after[c]) && waiting[after[c]]@.contains(c)
    &&& forall|l: CommandId, c: CommandId|
        #![trigger waiting[l]@.contains(c)]
        waiting.contains_key(l) && waiting[l]@.contains(c) ==> after.contains_key(c) && after[c]
            == l
    &&& forall|l: CommandId| #[trigger]
        waiting.contains_key(l) ==> waits_in_order(on, after, l, waiting[l]@)
}

/// Each of `listed`, once, comes after those of its dependencies that wait
/// for `l` too.
pub open spec fn waits_in_order(
    on: Taking,
    after: Map<CommandId, CommandId>,
    l: CommandId,
    listed: Seq<CommandId>,
) -> bool {
    &&& listed.no_duplicates()
    &&& forall|i: int, d: CommandId|
        #![trigger listed[i], needs(on.entries(), listed[i]).contains(d)]
        0 <= i < listed.len() && needs(on.entries(), listed[i]).contains(d) && after.contains_key(d)
            && after[d] == l ==> listed.take(i).contains(d)
}

pub proof fn lemma_in_order(on: Taking, order: Seq<CommandId>, i: int)
    requires
        is_order(on.entries(), order),
        0 <= i < order.len(),
    ensures
        on.entries().contains_key(order[i]),
        needs(on.entries(), order[i]).subset_of(order.take(i).to_set()),
        !order.take(i).to_set().contains(order[i]),
        order.take(i + 1).to_set() == order.take(i).to_set().insert(order[i]),
{
    assert(order.contains(order[i]));
    assert(order.to_set().contains(order[i]));
    lemma_take_one(order, i);
}

/// Reading one more entry moves no other.
pub proof fn lemma_after_one_more(
    on: Taking,
    seen: Set<CommandId>,
    before: Map<CommandId, CommandId>,
    c: CommandId,
    last: Option<CommandId>,
    after: Map<CommandId, CommandId>,
)
    requires
        on.is_after(seen, before),
        forall|x: CommandId| #[trigger] seen.contains(x) ==> needs(on.entries(), x).subset_of(seen),
        !seen.contains(c),
        on.entries().contains_key(c),
        needs(on.entries(), c).subset_of(seen),
        comes_after(on, on.entries()[c].deps@, before, last),
        after == match last {
            Some(last) => before.insert(c, last),
            None => before,
        },
    ensures
        on.is_after(seen.insert(c), after),
        last is Some ==> on.held_back(last->0) || exists|d: CommandId| #[trigger]
            before.contains_key(d) && before[d] == last->0,
{
    assert forall|x: CommandId| #[trigger] seen.insert(c).contains(x) implies comes_after(
        on,
        on.entries()[x].deps@,
        after,
        if after.contains_key(x) {
            Some(after[x])
        } else {
            None
        },
    ) by {
        let deps = on.entries()[x].deps@;
        assert forall|d: CommandId| #[trigger] deps.contains(d) implies on.brings(after, d)
            == on.brings(before, d) by {
            if on.entries().contains_key(d) {
                assert(deps.to_set().contains(d));
                assert(needs(on.entries(), x).contains(d));
                assert(d != c);
            }
        }
        let was = if x == c {
            last
        } else {
            assert(seen.contains(x));
            if before.contains_key(x) {
                Some(before[x])
            } else {
                None
            }
        };
        assert(comes_after(on, deps, before, was));
        assert(!before.contains_key(c));
        if was is Some {
            let d = choose|d: CommandId| #[trigger] deps.contains(d) && on.brings(before, d) == was;
            assert(deps.contains(d) && on.brings(after, d) == was);
        }
    }
    if last is Some {
        let d = choose|d: CommandId| #[trigger]
            on.entries()[c].deps@.contains(d) && on.brings(before, d) == last;
        if on.entries().contains_key(d) {
            assert(before.contains_key(d) && before[d] == last->0);
        }
    }
}

pub(in crate::leader) proof fn lemma_waits(
    on: Taking,
    seen: Set<CommandId>,
    before: Map<CommandId, CommandId>,
    was: Read,
    c: CommandId,
    last: CommandId,
    read: Read,
)
    requires
        is_read_of(on, seen, before, was),
        !seen.contains(c),
        on.entries().contains_key(c),
        needs(on.entries(), c).subset_of(seen),
        comes_after(on, on.entries()[c].deps@, before, Some(last)),
        read.at_once@ == was.at_once@,
        read.tail == was.tail,
        read.waiting@.dom() == was.waiting@.dom().insert(last),
        read.waiting@[last]@ =~= if was.waiting@.contains_key(last) {
            was.waiting@[last]@.push(c)
        } else {
            seq![c]
        },
        forall|l: CommandId| #[trigger]
            was.waiting@.contains_key(l) && l != last ==> read.waiting@[l] == was.waiting@[l],
    ensures
        is_read_of(on, seen.insert(c), before.insert(c, last), read),
{
    let after = before.insert(c, last);
    lemma_after_one_more(on, seen, before, c, Some(last), after);
    let before_it = if was.waiting@.contains_key(last) {
        was.waiting@[last]@
    } else {
        Seq::empty()
    };
    let listed = read.waiting@[last]@;
    assert(listed =~= before_it.push(c));
    lemma_listed_push(before_it, c);
    assert(!before.contains_key(c));
    assert(!before_it.contains(c));
    assert(waits_in_order(on, after, last, listed)) by {
        assert forall|i: int, d: CommandId|
            #![trigger listed[i], needs(on.entries(), listed[i]).contains(d)]
            0 <= i < listed.len() && needs(on.entries(), listed[i]).contains(d)
                && after.contains_key(d) && after[d] == last implies listed.take(i).contains(d) by {
            if i < before_it.len() {
                assert(listed[i] == before_it[i]);
                assert(before_it.contains(before_it[i]));
                assert(seen.contains(before_it[i]));
                assert(d != c);
                assert(before_it.take(i).contains(d));
                assert(listed.take(i) =~= before_it.take(i));
            } else {
                assert(d != c);
                assert(before.contains_key(d));
                assert(before_it.contains(d));
                assert(listed.take(i) =~= before_it);
            }
        }
    }
    assert forall|l: CommandId| #[trigger] read.waiting@.contains_key(l) implies waits_in_order(
        on,
        after,
        l,
        read.waiting@[l]@,
    ) by {
        if l != last {
            assert(was.waiting@.contains_key(l));
            assert(waits_in_order(on, before, l, was.waiting@[l]@));
            let listed = read.waiting@[l]@;
            assert forall|i: int, d: CommandId|
                #![trigger listed[i], needs(on.entries(), listed[i]).contains(d)]
                0 <= i < listed.len() && needs(on.entries(), listed[i]).contains(d)
                    && after.contains_key(d) && after[d] == l implies listed.take(i).contains(
                d,
            ) by {
                assert(d != c);
            }
        }
    }
    assert forall|x: CommandId| #[trigger] after.contains_key(x) implies read.waiting@.contains_key(
        after[x],
    ) && read.waiting@[after[x]]@.contains(x) by {
        if x != c {
            assert(before.contains_key(x));
            assert(was.waiting@.contains_key(before[x]));
            assert(was.waiting@[before[x]]@.contains(x));
        }
    }
    assert forall|l: CommandId, x: CommandId|
        #![trigger read.waiting@[l]@.contains(x)]
        read.waiting@.contains_key(l) && read.waiting@[l]@.contains(x) implies after.contains_key(x)
        && after[x] == l by {
        if l != last {
            assert(was.waiting@.contains_key(l));
            assert(was.waiting@[l]@.contains(x));
        } else if x != c {
            assert(before_it.contains(x));
        }
    }
    assert(reads_at_once(on, seen.insert(c), after, read.at_once@, read.tail));
}

pub(in crate::leader) proof fn lemma_at_once(
    on: Taking,
    seen: Set<CommandId>,
    after: Map<CommandId, CommandId>,
    was: Read,
    c: CommandId,
    read: Read,
)
    requires
        is_read_of(on, seen, after, was),
        !seen.contains(c),
        on.entries().contains_key(c),
        needs(on.entries(), c).subset_of(seen),
        comes_after(on, on.entries()[c].deps@, after, None),
        read.waiting == was.waiting,
        read.tail == if on.table.executed(c) {
            was.tail
        } else {
            Some(c)
        },
        if on.is_done(c) {
            read.at_once@ == was.at_once@
        } else {
            read.at_once@.len() == was.at_once@.len() + 1 && read.at_once@.drop_last()
                =~= was.at_once@ && read.at_once@.last().command == c && on.gives(
                read.at_once@.last(),
            )
        },
    ensures
        is_read_of(on, seen.insert(c), after, read),
{
    lemma_after_one_more(on, seen, after, c, None, after);
    assert(!after.contains_key(c));
    let (old, new) = (was.at_once@, read.at_once@);
    if on.is_done(c) {
        assert(reads_at_once(on, seen.insert(c), after, new, read.tail));
    } else {
        assert(new =~= old.push(new.last()));
        assert(commands(new) =~= commands(old).push(c));
        lemma_listed_push(commands(old), c);
        assert(!commands(old).contains(c));
        assert forall|i: int, d: CommandId|
            #![trigger new[i], needs(on.entries(), new[i].command).contains(d)]
            0 <= i < new.len() && needs(on.entries(), new[i].command).contains(d) && on.proposes(
                d,
            ) implies commands(new).take(i).contains(d) by {
            if i < old.len() {
                assert(new[i] == old[i]);
                assert(commands(old).take(i).contains(d));
                assert(commands(new).take(i) =~= commands(old).take(i));
            } else {
                assert(commands(new).take(i) =~= commands(old));
                assert(on.entries()[c].deps@.to_set().contains(d));
                assert(on.entries()[c].deps@.contains(d));
                assert(on.brings(after, d) is None);
                assert(seen.contains(d));
                assert(commands(old).contains(d));
            }
        }
        if on.table.executed(c) {
            match was.tail {
                Some(tail) => {
                    let i = choose|i: int| #[trigger]
                        is_tail(on.table, commands(old), i) && old[i].command == tail;
                    assert forall|j: int| i < j < commands(new).len() implies on.table.executed(
                        #[trigger] commands(new)[j],
                    ) by {
                        if j < old.len() {
                            assert(commands(old)[j] == commands(new)[j]);
                        }
                    }
                    assert(commands(new)[i] == commands(old)[i]);
                    assert(is_tail(on.table, commands(new), i) && new[i].command == tail);
                },
                None => {
                    assert forall|i: int| 0 <= i < new.len() implies on.table.executed(
                        (#[trigger] new[i]).command,
                    ) by {
                        if i < old.len() {
                            assert(new[i] == old[i]);
                        }
                    }
                },
            }
        } else {
            let i = old.len() as int;
            assert(commands(new)[i] == c);
            assert(is_tail(on.table, commands(new), i) && new[i].command == c);
        }
        assert(reads_at_once(on, seen.insert(c), after, new, read.tail));
    }
}

/// What arrived since changes nothing of what is read of the entries.
pub(in crate::leader) proof fn lemma_read_on(
    decision: SyncDecision,
    table: Table,
    to: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
)
    requires
        to.decision == decision,
        to.table == table,
        is_read(on(decision, table), after, read),
    ensures
        is_read(to, after, read),
{
    let with = on(decision, table);
    assert(to.entries() == with.entries());
    assert forall|c: CommandId| to.held_back(c) == #[trigger] with.held_back(c) by {}
    assert forall|d: CommandId| to.brings(after, d) == #[trigger] with.brings(after, d) by {}
    assert forall|c: CommandId| #[trigger] to.entries().contains_key(c) implies comes_after(
        to,
        to.entries()[c].deps@,
        after,
        if after.contains_key(c) {
            Some(after[c])
        } else {
            None
        },
    ) by {
        let last = if after.contains_key(c) {
            Some(after[c])
        } else {
            None
        };
        let deps = to.entries()[c].deps@;
        assert(with.entries().dom().contains(c));
        assert(comes_after(with, deps, after, last));
        if last is Some {
            let d = choose|d: CommandId| #[trigger]
                deps.contains(d) && with.brings(after, d) == last;
            assert(deps.contains(d) && to.brings(after, d) == last);
        }
    }
    let made = read.at_once@;
    assert forall|i: int| 0 <= i < made.len() implies to.gives(#[trigger] made[i]) by {
        assert(with.gives(made[i]));
        assert(commands(made)[i] == made[i].command);
        assert(commands(made).contains(made[i].command));
    }
    assert(reads_at_once(to, to.entries().dom(), after, made, read.tail));
    assert forall|l: CommandId| #[trigger] read.waiting@.contains_key(l) implies waits_in_order(
        to,
        after,
        l,
        read.waiting@[l]@,
    ) by {
        assert(waits_in_order(with, after, l, read.waiting@[l]@));
    }
}

// ---- The tails of the order ----
/// One of `listed` is an entry that depends on `d`.
pub open spec fn is_depended(entries: Entries, listed: Seq<CommandId>, d: CommandId) -> bool {
    exists|c: CommandId| #[trigger]
        listed.contains(c) && entries.contains_key(c) && entries[c].deps@.contains(d)
}

pub open spec fn are_tails(
    entries: Entries,
    last: Seq<CommandId>,
    ready: Seq<CommandId>,
    tails: Seq<CommandId>,
) -> bool {
    &&& tails.no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        tails.contains(c) <==> (last.contains(c) || ready.contains(c)) && !is_depended(
            entries,
            last,
            c,
        ) && !is_depended(entries, ready, c)
}

pub proof fn lemma_depended_next(entries: Entries, listed: Seq<CommandId>, i: int)
    requires
        0 <= i < listed.len(),
    ensures
        forall|d: CommandId| #[trigger]
            is_depended(entries, listed.take(i + 1), d) <==> is_depended(entries, listed.take(i), d)
                || entries.contains_key(listed[i]) && entries[listed[i]].deps@.to_set().contains(d),
{
    lemma_take_one(listed, i);
    assert forall|d: CommandId| #[trigger]
        is_depended(entries, listed.take(i + 1), d) <==> (is_depended(entries, listed.take(i), d)
            || entries.contains_key(listed[i]) && entries[listed[i]].deps@.to_set().contains(
            d,
        )) by {
        if is_depended(entries, listed.take(i), d) {
            let c = choose|c: CommandId| #[trigger]
                listed.take(i).contains(c) && entries.contains_key(c) && entries[c].deps@.contains(
                    d,
                );
            assert(listed.take(i + 1).contains(c));
        }
        assert(listed.take(i + 1).contains(listed[i]));
    }
}

/// Whatever the tails left out, one of them comes after.
pub proof fn lemma_tails_reach(
    entries: Entries,
    order: Seq<CommandId>,
    last: Seq<CommandId>,
    ready: Seq<CommandId>,
    tails: Seq<CommandId>,
    over: Graph,
    c: CommandId,
)
    requires
        is_order(entries, order),
        are_tails(entries, last, ready, tails),
        extends(graph(entries), over),
        last.contains(c) || ready.contains(c),
    ensures
        reachable(over, tails, c),
    decreases
            if entries.contains_key(c) {
                (order.len() - order.index_of(c)) as int
            } else {
                (order.len() + 1) as int
            },
{
    if tails.contains(c) {
        lemma_reach_first(over, tails, c);
    } else {
        let listed = if is_depended(entries, last, c) {
            last
        } else {
            ready
        };
        let by = choose|by: CommandId| #[trigger]
            listed.contains(by) && entries.contains_key(by) && entries[by].deps@.contains(c);
        assert(order.to_set().contains(by));
        let k = order.index_of(by);
        assert(order[k] == by);
        if entries.contains_key(c) {
            assert(entries[by].deps@.to_set().contains(c));
            assert(needs(entries, order[k]).contains(c));
            assert(order.take(k).to_set().contains(c));
            let j = choose|j: int| 0 <= j < k && order.take(k)[j] == c;
            assert(order[j] == c);
            assert(order.index_of(c) == j);
        }
        lemma_tails_reach(entries, order, last, ready, tails, over, by);
        assert(over(by) == Some(entries[by].deps@)) by {
            assert(graph(entries)(by) is Some);
        }
        lemma_reach_on(over, tails, by, c);
    }
}

// ---- Reaching ----
pub open spec fn extends(less: Graph, more: Graph) -> bool {
    forall|c: CommandId| #[trigger] less(c) is Some ==> more(c) == less(c)
}

pub proof fn lemma_reach_more(less: Graph, more: Graph, deps: Seq<CommandId>, c: CommandId)
    requires
        extends(less, more),
        reachable(less, deps, c),
    ensures
        reachable(more, deps, c),
{
    let walk = choose|walk: Seq<CommandId>| #[trigger]
        is_walk(less, deps, walk) && walk.last() == c;
    assert forall|i: int| 0 < i < walk.len() implies #[trigger] follows(more, walk, i) by {
        assert(follows(less, walk, i));
    }
    assert(is_walk(more, deps, walk));
}

/// What `deps` reach, those that reach all of `deps` do too.
pub proof fn lemma_reach_past(over: Graph, deps: Seq<CommandId>, on: Seq<CommandId>, c: CommandId)
    requires
        forall|d: CommandId| #[trigger] deps.contains(d) ==> reachable(over, on, d),
        reachable(over, deps, c),
    ensures
        reachable(over, on, c),
{
    let walk = choose|walk: Seq<CommandId>| #[trigger]
        is_walk(over, deps, walk) && walk.last() == c;
    lemma_reach_along(over, deps, on, walk, walk.len() - 1);
}

proof fn lemma_reach_along(
    over: Graph,
    deps: Seq<CommandId>,
    on: Seq<CommandId>,
    walk: Seq<CommandId>,
    i: int,
)
    requires
        forall|d: CommandId| #[trigger] deps.contains(d) ==> reachable(over, on, d),
        is_walk(over, deps, walk),
        0 <= i < walk.len(),
    ensures
        reachable(over, on, walk[i]),
    decreases i,
{
    if i > 0 {
        lemma_reach_along(over, deps, on, walk, i - 1);
        assert(follows(over, walk, i));
        lemma_reach_on(over, on, walk[i - 1], walk[i]);
    }
}

pub(in crate::leader) proof fn lemma_order_grows(
    entries: Entries,
    chain: Seq<Reproposal>,
    more: Seq<Reproposal>,
)
    requires
        chain.len() <= more.len(),
        chain == more.take(chain.len() as int),
        commands(more).no_duplicates(),
    ensures
        extends(order_of(entries, chain), order_of(entries, more)),
        extends(graph(entries), order_of(entries, more)),
{
    assert forall|c: CommandId| #[trigger] order_of(entries, chain)(c) is Some implies order_of(
        entries,
        more,
    )(c) == order_of(entries, chain)(c) by {
        if !entries.contains_key(c) {
            let i = commands(chain).index_of(c);
            assert(commands(chain)[i] == c);
            assert(commands(more)[i] == chain[i].command);
            assert(commands(more).contains(c));
            assert(commands(more).index_of(c) == i);
        }
    }
    assert forall|c: CommandId| #[trigger] graph(entries)(c) is Some implies order_of(
        entries,
        more,
    )(c) == graph(entries)(c) by {}
}

// ---- The chain ----
impl Taking {
    /// What is proposed afresh of the re-proposed commands in `read`.
    pub open spec fn reproposed_of(self, read: Set<CommandId>) -> Set<CommandId> {
        read.filter(
            |c: CommandId|
                self.decision.reproposed@.contains(c) && self.held_back(c) && self.afresh(c),
        )
    }

    /// What is proposed of the commands in `read`, which arrived since.
    pub open spec fn arrived_of(self, read: Set<CommandId>) -> Set<CommandId> {
        read.filter(
            |c: CommandId|
                self.arrived.contains(c) && !self.decision.reproposed@.contains(c) && self.afresh(
                    c,
                ),
        )
    }
}

/// `more` is `chain`, and then the proposals of the entries `ready` that have
/// something left to decide, in that order.
pub(in crate::leader) open spec fn adds(
    on: Taking,
    chain: Seq<Reproposal>,
    ready: Seq<CommandId>,
    more: Seq<Reproposal>,
) -> bool {
    let added = commands(more).skip(chain.len() as int);
    &&& chain.len() <= more.len()
    &&& chain == more.take(chain.len() as int)
    &&& added == ready.filter(|c: CommandId| !on.is_done(c))
    &&& forall|i: int| chain.len() <= i < more.len() ==> on.gives(#[trigger] more[i])
}

pub(in crate::leader) proof fn lemma_adds_next(
    on: Taking,
    chain: Seq<Reproposal>,
    ready: Seq<CommandId>,
    i: int,
    before: Seq<Reproposal>,
    more: Seq<Reproposal>,
)
    requires
        0 <= i < ready.len(),
        adds(on, chain, ready.take(i), before),
        if on.is_done(ready[i]) {
            more == before
        } else {
            more.len() == before.len() + 1 && more.drop_last() =~= before && more.last().command
                == ready[i] && on.gives(more.last())
        },
    ensures
        adds(on, chain, ready.take(i + 1), more),
{
    let open = |c: CommandId| !on.is_done(c);
    assert(ready.take(i + 1) =~= ready.take(i).push(ready[i]));
    reveal(Seq::filter);
    assert(ready.take(i + 1).drop_last() =~= ready.take(i));
    let n = chain.len() as int;
    if !on.is_done(ready[i]) {
        assert(more =~= before.push(more.last()));
        assert(more.take(n) =~= before.take(n));
        assert(commands(more).skip(n) =~= commands(before).skip(n).push(ready[i]));
    }
}

/// `chain` so far: the commands `fresh`, and the entries that wait for one of
/// `settled`. What comes next follows `last`.
pub(in crate::leader) open spec fn is_chain(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
) -> bool {
    let made = read.at_once@ + chain;
    let at = read.at_once@.len() as int;
    &&& commands(made).no_duplicates()
    &&& last.no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        commands(chain).contains(c) <==> fresh.contains(c) || waited(on, after, settled, c)
    &&& forall|c: CommandId| #[trigger]
        fresh.contains(c) ==> on.afresh(c) && !on.entries().contains_key(c)
    &&& forall|i: int| 0 <= i < chain.len() ==> on.gives(#[trigger] chain[i])
    &&& forall|i: int|
        0 <= i < chain.len() && on.is_fresh(#[trigger] chain[i]) ==> are_after(
            on,
            read.at_once@,
            chain,
            chain[i].deps@,
            i,
        )
    &&& are_after(on, read.at_once@, chain, last, chain.len() as int)
    &&& on.knows_all() ==> follow_fresh(on, chain) && follow_their_last(on, after, chain)
    &&& on.whole() ==> {
        &&& forall|i: int|
            0 <= i < chain.len() ==> proposed_before(on, made, (#[trigger] chain[i]).deps@, at + i)
        &&& forall|i: int|
            0 <= i < chain.len() && on.is_fresh(#[trigger] chain[i]) ==> are_of(
                on,
                read.at_once@,
                chain,
                chain[i].deps@,
                i,
            )
        &&& are_of(on, read.at_once@, chain, last, chain.len() as int)
    }
}

/// The entry `c` waits for one of `settled`.
pub open spec fn waited(
    on: Taking,
    after: Map<CommandId, CommandId>,
    settled: Set<CommandId>,
    c: CommandId,
) -> bool {
    on.entries().contains_key(c) && after.contains_key(c) && settled.contains(after[c])
        && !on.is_done(c)
}

/// What comes first is decided here, or is the tail of what is proposed at
/// once.
pub(in crate::leader) proof fn lemma_first_is_proposed(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    d: CommandId,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        on.whole(),
        on.comes_first(read.at_once@, d),
        on.proposes(d),
    ensures
        commands(read.at_once@).contains(d),
{
    if exists|i: int| #[trigger]
        is_tail(on.table, commands(read.at_once@), i) && read.at_once@[i].command == d {
        let i = choose|i: int| #[trigger]
            is_tail(on.table, commands(read.at_once@), i) && read.at_once@[i].command == d;
        assert(commands(read.at_once@)[i] == d);
    } else {
        assert(on.decided(d));
        assert(on.entries().contains_key(d));
        lemma_decided_waits_for_none(on, after, read, order, order.index_of(d));
        assert(order.to_set().contains(d));
    }
}

/// An entry that is decided here follows nothing proposed afresh.
pub(in crate::leader) proof fn lemma_decided_waits_for_none(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    i: int,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        on.whole(),
        0 <= i < order.len(),
        on.decided(order[i]),
    ensures
        !after.contains_key(order[i]),
    decreases i,
{
    let c = order[i];
    lemma_in_order(on, order, i);
    if after.contains_key(c) {
        let deps = on.entries()[c].deps@;
        assert(on.entries().dom().contains(c));
        assert(comes_after(on, deps, after, Some(after[c])));
        let d = choose|d: CommandId| #[trigger]
            deps.contains(d) && on.brings(after, d) == Some(after[c]);
        assert(on.table.phase_of(d) is Some);
        if on.entries().contains_key(d) {
            assert(deps.to_set().contains(d));
            assert(needs(on.entries(), c).contains(d));
            assert(order.take(i).to_set().contains(d));
            let j = choose|j: int| 0 <= j < i && order.take(i)[j] == d;
            assert(order[j] == d);
            lemma_decided_waits_for_none(on, after, read, order, j);
        }
    }
}

pub(in crate::leader) proof fn lemma_chain_starts(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    last: Seq<CommandId>,
)
    requires
        is_read(on, after, read),
        last.no_duplicates(),
        forall|c: CommandId| #[trigger] last.contains(c) <==> read.tail == Some(c) || on.is_last(c),
    ensures
        is_chain(on, after, read, Seq::empty(), last, Set::empty(), Set::empty()),
{
    let (at_once, none) = (read.at_once@, Seq::<Reproposal>::empty());
    let over = order_of(on.entries(), none);
    assert(at_once + none =~= at_once);
    assert forall|c: CommandId| #[trigger] on.comes_first(at_once, c) <==> last.contains(c) by {
        if exists|i: int| #[trigger]
            is_tail(on.table, commands(at_once), i) && at_once[i].command == c {
            let i = choose|i: int| #[trigger]
                is_tail(on.table, commands(at_once), i) && at_once[i].command == c;
            assert(!on.table.executed(commands(at_once)[i]));
            assert(!on.table.executed(at_once[i].command));
            let tail = read.tail->0;
            let j = choose|j: int| #[trigger]
                is_tail(on.table, commands(at_once), j) && at_once[j].command == tail;
            assert(commands(at_once)[i] == c && commands(at_once)[j] == tail);
        }
    }
    assert forall|c: CommandId| #[trigger] on.comes_first(at_once, c) implies reachable(
        over,
        last,
        c,
    ) by {
        lemma_reach_first(over, last, c);
    }
}

/// `lemma_chain_fresh` where the selection is whole.
proof fn lemma_chain_fresh_whole(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
    made: Reproposal,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        is_chain(on, after, read, chain, last, fresh, settled),
        on.gives(made),
        on.is_fresh(made),
        !fresh.contains(made.command),
        made.deps@ == last,
        on.whole(),
    ensures
        ({
            let (more, at) = (chain.push(made), read.at_once@.len() as int);
            &&& forall|i: int|
                0 <= i < more.len() ==> proposed_before(
                    on,
                    read.at_once@ + more,
                    (#[trigger] more[i]).deps@,
                    at + i,
                )
            &&& forall|i: int|
                0 <= i < more.len() && on.is_fresh(#[trigger] more[i]) ==> are_of(
                    on,
                    read.at_once@,
                    more,
                    more[i].deps@,
                    i,
                )
            &&& are_of(on, read.at_once@, more, seq![made.command], more.len() as int)
        }),
{
    let c = made.command;
    let (more, next) = (chain.push(made), seq![c]);
    let (at_once, at, n) = (read.at_once@, read.at_once@.len() as int, chain.len() as int);
    let (all, before) = (at_once + more, at_once + chain);
    assert(commands(more) =~= commands(chain).push(c));
    assert(commands(all) =~= commands(before).push(c));
    lemma_listed_push(commands(chain), c);
    lemma_contains_both(at_once, chain);
    assert(commands(more)[n] == c);
    assert forall|i: int| 0 <= i < more.len() implies proposed_before(
        on,
        all,
        (#[trigger] more[i]).deps@,
        at + i,
    ) by {
        if i < n {
            assert(more[i] == chain[i]);
            assert(commands(all).take(at + i) =~= commands(before).take(at + i));
            assert(proposed_before(on, before, chain[i].deps@, at + i));
        } else {
            assert(commands(all).take(at + n) =~= commands(before));
            assert forall|d: CommandId| #[trigger]
                last.contains(d) && on.proposes(d) implies commands(before).contains(d) by {
                if on.comes_first(at_once, d) {
                    lemma_first_is_proposed(on, after, read, order, d);
                } else {
                    assert(commands(chain).take(n) =~= commands(chain));
                }
            }
        }
    }
    assert forall|i: int| 0 <= i < more.len() && on.is_fresh(#[trigger] more[i]) implies are_of(
        on,
        at_once,
        more,
        more[i].deps@,
        i,
    ) by {
        assert(commands(more).take(i) =~= commands(chain).take(i));
        if i < n {
            assert(more[i] == chain[i]);
            assert(are_of(on, at_once, chain, chain[i].deps@, i));
        }
    }
    assert(commands(more).take(n + 1) =~= commands(more));
    assert(are_of(on, at_once, more, next, n + 1));
}

pub(in crate::leader) proof fn lemma_chain_fresh(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
    made: Reproposal,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        is_chain(on, after, read, chain, last, fresh, settled),
        on.gives(made),
        on.is_fresh(made),
        !fresh.contains(made.command),
        made.deps@ == last,
    ensures
        is_chain(
            on,
            after,
            read,
            chain.push(made),
            seq![made.command],
            fresh.insert(made.command),
            settled,
        ),
{
    let c = made.command;
    let (more, next) = (chain.push(made), seq![c]);
    let (at_once, at, n) = (read.at_once@, read.at_once@.len() as int, chain.len() as int);
    let (all, before) = (at_once + more, at_once + chain);
    let entries = on.entries();
    assert(commands(more) =~= commands(chain).push(c));
    lemma_listed_push(commands(chain), c);
    assert(commands(all) =~= commands(before).push(c));
    lemma_listed_push(commands(before), c);
    lemma_contains_both(at_once, chain);
    assert(!commands(before).contains(c));
    assert(more.take(n) =~= chain);
    assert(commands(more).no_duplicates()) by {
        lemma_no_duplicates_after(at_once, more);
    }
    lemma_order_grows(entries, chain, more);
    let (less, over) = (order_of(entries, chain), order_of(entries, more));
    assert(commands(more)[n] == c);
    assert(commands(more).index_of(c) == n);
    assert(over(c) == Some(last));
    assert(next.contains(c)) by {
        assert(next[0] == c);
    }
    lemma_reach_first(over, next, c);
    assert forall|d: CommandId| #[trigger] last.contains(d) implies reachable(over, next, d) by {
        lemma_reach_on(over, next, c, d);
    }
    assert forall|deps: Seq<CommandId>, count: int|
        count <= n && are_after(on, at_once, chain, deps, count) implies #[trigger] are_after(
        on,
        at_once,
        more,
        deps,
        count,
    ) by {
        lemma_are_after_more(on, at_once, chain, more, deps, count);
    }
    assert(are_after(on, at_once, more, last, n));
    assert forall|x: CommandId| #[trigger] on.comes_first(at_once, x) implies reachable(
        over,
        next,
        x,
    ) by {
        lemma_reach_past(over, last, next, x);
    }
    assert forall|j: int| 0 <= j < n + 1 implies reachable(
        over,
        next,
        (#[trigger] more[j]).command,
    ) by {
        if j < n {
            assert(more[j] == chain[j]);
            lemma_reach_past(over, last, next, more[j].command);
        }
    }
    assert forall|i: int| 0 <= i < more.len() && on.is_fresh(#[trigger] more[i]) implies are_after(
        on,
        at_once,
        more,
        more[i].deps@,
        i,
    ) by {
        if i < n {
            assert(more[i] == chain[i]);
            assert(are_after(on, at_once, chain, chain[i].deps@, i));
        }
    }
    assert forall|i: int| 0 <= i < more.len() implies on.gives(#[trigger] more[i]) by {
        if i < n {
            assert(more[i] == chain[i]);
        }
    }
    if on.knows_all() {
        assert forall|i: int, j: int|
            #![trigger more[i], more[j]]
            0 <= i < j < more.len() && on.is_fresh(more[i]) implies reachable(
            over,
            more[j].deps@,
            more[i].command,
        ) by {
            assert(more[i] == chain[i]);
            if j < n {
                assert(more[j] == chain[j]);
                lemma_reach_more(less, over, chain[j].deps@, chain[i].command);
            }
        }
        lemma_their_last_kept(on, after, chain, more);
    }
    if on.whole() {
        lemma_chain_fresh_whole(on, after, read, order, chain, last, fresh, settled, made);
    }
}

pub(in crate::leader) proof fn lemma_contains_both(a: Seq<Reproposal>, b: Seq<Reproposal>)
    ensures
        commands(a + b) == commands(a) + commands(b),
        forall|c: CommandId| #[trigger]
            commands(a + b).contains(c) <==> commands(a).contains(c) || commands(b).contains(c),
{
    let (x, y) = (commands(a), commands(b));
    assert(commands(a + b) =~= x + y);
    assert forall|c: CommandId| #[trigger]
        commands(a + b).contains(c) <==> (x.contains(c) || y.contains(c)) by {
        if x.contains(c) {
            let i = x.index_of(c);
            assert((x + y)[i] == c);
        }
        if y.contains(c) {
            let i = y.index_of(c);
            assert((x + y)[x.len() + i] == c);
        }
        if (x + y).contains(c) {
            let i = (x + y).index_of(c);
            if i < x.len() {
                assert(x[i] == c);
            } else {
                assert(y[i - x.len()] == c);
            }
        }
    }
}

proof fn lemma_no_duplicates_after(a: Seq<Reproposal>, b: Seq<Reproposal>)
    requires
        commands(a + b).no_duplicates(),
    ensures
        commands(b).no_duplicates(),
{
    let all = commands(a + b);
    assert forall|i: int, j: int| 0 <= i < b.len() && 0 <= j < b.len() && i != j implies commands(
        b,
    )[i] != commands(b)[j] by {
        assert(all[a.len() + i] == commands(b)[i] && all[a.len() + j] == commands(b)[j]);
    }
}

proof fn lemma_are_after_more(
    on: Taking,
    at_once: Seq<Reproposal>,
    chain: Seq<Reproposal>,
    more: Seq<Reproposal>,
    deps: Seq<CommandId>,
    count: int,
)
    requires
        are_after(on, at_once, chain, deps, count),
        count <= chain.len() <= more.len(),
        chain == more.take(chain.len() as int),
        commands(more).no_duplicates(),
    ensures
        are_after(on, at_once, more, deps, count),
{
    let entries = on.entries();
    lemma_order_grows(entries, chain, more);
    let (less, over) = (order_of(entries, chain), order_of(entries, more));
    assert forall|x: CommandId| #[trigger] on.comes_first(at_once, x) implies reachable(
        over,
        deps,
        x,
    ) by {
        lemma_reach_more(less, over, deps, x);
    }
    assert forall|j: int| 0 <= j < count implies reachable(
        over,
        deps,
        (#[trigger] more[j]).command,
    ) by {
        assert(more[j] == chain[j]);
        lemma_reach_more(less, over, deps, chain[j].command);
    }
}

pub(in crate::leader) proof fn lemma_kept(
    listed: Seq<CommandId>,
    keep: spec_fn(CommandId) -> bool,
    c: CommandId,
)
    ensures
        listed.filter(keep).contains(c) <==> listed.contains(c) && keep(c),
    decreases listed.len(),
{
    reveal(Seq::filter);
    if listed.len() > 0 {
        let less = listed.drop_last();
        lemma_kept(less, keep, c);
        assert(listed =~= less.push(listed.last()));
        lemma_listed_push(less, listed.last());
        lemma_listed_push(less.filter(keep), listed.last());
    }
}

pub(in crate::leader) proof fn lemma_kept_once(
    listed: Seq<CommandId>,
    keep: spec_fn(CommandId) -> bool,
)
    requires
        listed.no_duplicates(),
    ensures
        listed.filter(keep).no_duplicates(),
    decreases listed.len(),
{
    reveal(Seq::filter);
    if listed.len() > 0 {
        let less = listed.drop_last();
        lemma_kept_once(less, keep);
        lemma_kept(less, keep, listed.last());
        lemma_listed_push(less.filter(keep), listed.last());
        assert(!less.contains(listed.last()));
    }
}

/// The one at `k` of those kept comes after what was kept of the listed
/// before it.
pub(in crate::leader) proof fn lemma_filtered(
    listed: Seq<CommandId>,
    keep: spec_fn(CommandId) -> bool,
    k: int,
) -> (m: int)
    requires
        0 <= k < listed.filter(keep).len(),
    ensures
        0 <= m < listed.len(),
        listed[m] == listed.filter(keep)[k],
        keep(listed[m]),
        listed.filter(keep).take(k) == listed.take(m).filter(keep),
    decreases listed.len(),
{
    reveal(Seq::filter);
    let less = listed.drop_last();
    let kept = less.filter(keep);
    if k < kept.len() {
        let m = lemma_filtered(less, keep, k);
        assert(listed.filter(keep).take(k) =~= kept.take(k));
        assert(listed.take(m) =~= less.take(m));
        m
    } else {
        let m = listed.len() - 1;
        assert(listed.filter(keep).take(k) =~= kept);
        assert(listed.take(m) =~= less);
        m
    }
}

/// What is proposed once the entries `ready` are.
proof fn lemma_ready_named(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
    l: CommandId,
    more: Seq<Reproposal>,
    tails: Seq<CommandId>,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        is_chain(on, after, read, chain, last, fresh, settled),
        !settled.contains(l),
        forall|x: CommandId| #[trigger]
            on.decision.reproposed@.contains(x) && later_than(l, x) ==> settled.contains(x),
        forall|x: CommandId| #[trigger]
            on.held_back(x) && !later_than(x, l) && on.afresh(x) ==> fresh.contains(x),
        read.waiting@.contains_key(l),
        on.held_back(l) && on.afresh(l) ==> last == seq![l],
        adds(on, chain, read.waiting@[l]@, more),
        are_tails(on.entries(), last, read.waiting@[l]@, tails),
    ensures
        commands(more) == commands(chain) + read.waiting@[l]@.filter(|c: CommandId| !on.is_done(c)),
        commands(read.at_once@ + more).no_duplicates(),
        commands(more).no_duplicates(),
        forall|c: CommandId| #[trigger]
            commands(more).contains(c) <==> fresh.contains(c) || waited(
                on,
                after,
                settled.insert(l),
                c,
            ),
        forall|i: int|
            chain.len() <= i < more.len() ==> read.waiting@[l]@.contains(
                (#[trigger] more[i]).command,
            ) && !on.is_fresh(more[i]),
        forall|i: int| 0 <= i < more.len() ==> on.gives(#[trigger] more[i]),
{
    let ready = read.waiting@[l]@;
    let open = |c: CommandId| !on.is_done(c);
    let added = ready.filter(open);
    let (at_once, at, n) = (read.at_once@, read.at_once@.len() as int, chain.len() as int);
    let (all, before) = (at_once + more, at_once + chain);
    let entries = on.entries();
    assert(waits_in_order(on, after, l, ready));
    assert(commands(more) =~= commands(chain) + added) by {
        assert(commands(more).take(n) =~= commands(chain)) by {
            assert forall|i: int| 0 <= i < n implies commands(more)[i] == commands(chain)[i] by {
                assert(more.take(n)[i] == more[i]);
            }
        }
        assert(commands(more) =~= commands(more).take(n) + commands(more).skip(n));
    }
    assert forall|c: CommandId| #[trigger]
        added.contains(c) <==> (ready.contains(c) && !on.is_done(c)) by {
        lemma_kept(ready, open, c);
    }
    assert(added.no_duplicates()) by {
        lemma_kept_once(ready, open);
    }
    lemma_contains_both(at_once, chain);
    lemma_contains_both(at_once, more);
    assert(commands(all) =~= commands(before) + added);
    assert forall|c: CommandId| #[trigger] added.contains(c) implies !commands(before).contains(
        c,
    ) by {
        assert(ready.contains(c));
        assert(after.contains_key(c) && after[c] == l);
    }
    assert(commands(all).no_duplicates()) by {
        assert forall|i: int, j: int| 0 <= i < j < commands(all).len() implies commands(all)[i]
            != commands(all)[j] by {
            let k = commands(before).len();
            if i < k && j >= k {
                assert(commands(before).contains(commands(before)[i]));
                assert(added.contains(added[j - k]));
            }
        }
    }
    assert forall|c: CommandId| #[trigger]
        commands(more).contains(c) <==> (fresh.contains(c) || waited(
            on,
            after,
            settled.insert(l),
            c,
        )) by {
        lemma_contains_joined(commands(chain), added, c);
        if after.contains_key(c) && after[c] == l {
            assert(read.waiting@[after[c]]@.contains(c));
        }
        if ready.contains(c) {
            assert(after.contains_key(c) && after[c] == l);
            assert(entries.dom().contains(c));
        }
    }
    assert(commands(more).no_duplicates()) by {
        lemma_no_duplicates_after(at_once, more);
    }
    assert forall|i: int| 0 <= i < more.len() implies on.gives(#[trigger] more[i]) by {
        if i < n {
            assert(more[i] == more.take(n)[i]);
        }
    }
    assert forall|i: int| n <= i < more.len() implies ready.contains((#[trigger] more[i]).command)
        && !on.is_fresh(more[i]) by {
        assert(commands(more)[i] == added[i - n]);
        assert(added.contains(added[i - n]));
        assert(entries.dom().contains(more[i].command));
    }
}

/// Without a gap, the entries that waited come after what they depend on.
proof fn lemma_ready_whole(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
    l: CommandId,
    more: Seq<Reproposal>,
    tails: Seq<CommandId>,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        is_chain(on, after, read, chain, last, fresh, settled),
        !settled.contains(l),
        forall|x: CommandId| #[trigger]
            on.decision.reproposed@.contains(x) && later_than(l, x) ==> settled.contains(x),
        forall|x: CommandId| #[trigger]
            on.held_back(x) && !later_than(x, l) && on.afresh(x) ==> fresh.contains(x),
        read.waiting@.contains_key(l),
        on.held_back(l) && on.afresh(l) ==> last == seq![l],
        adds(on, chain, read.waiting@[l]@, more),
        are_tails(on.entries(), last, read.waiting@[l]@, tails),
        on.whole(),
        commands(more) == commands(chain) + read.waiting@[l]@.filter(|c: CommandId| !on.is_done(c)),
        commands(read.at_once@ + more).no_duplicates(),
        commands(more).no_duplicates(),
        forall|c: CommandId| #[trigger]
            commands(more).contains(c) <==> fresh.contains(c) || waited(
                on,
                after,
                settled.insert(l),
                c,
            ),
        forall|i: int|
            chain.len() <= i < more.len() ==> read.waiting@[l]@.contains(
                (#[trigger] more[i]).command,
            ) && !on.is_fresh(more[i]),
        forall|i: int| 0 <= i < more.len() ==> on.gives(#[trigger] more[i]),
    ensures
        forall|i: int|
            0 <= i < more.len() ==> proposed_before(
                on,
                read.at_once@ + more,
                (#[trigger] more[i]).deps@,
                read.at_once@.len() + i,
            ),
        forall|i: int|
            0 <= i < more.len() && on.is_fresh(#[trigger] more[i]) ==> are_of(
                on,
                read.at_once@,
                more,
                more[i].deps@,
                i,
            ),
        are_of(on, read.at_once@, more, tails, more.len() as int),
{
    let ready = read.waiting@[l]@;
    let open = |c: CommandId| !on.is_done(c);
    let added = ready.filter(open);
    let (at_once, at, n) = (read.at_once@, read.at_once@.len() as int, chain.len() as int);
    let (all, before) = (at_once + more, at_once + chain);
    let entries = on.entries();
    assert forall|i: int| 0 <= i < more.len() implies proposed_before(
        on,
        all,
        (#[trigger] more[i]).deps@,
        at + i,
    ) by {
        if i < n {
            assert(more[i] == more.take(n)[i]);
            assert(commands(all).take(at + i) =~= commands(before).take(at + i));
            assert(proposed_before(on, before, chain[i].deps@, at + i));
        } else {
            lemma_ready_in_order(on, after, read, chain, last, fresh, settled, l, more, i);
        }
    }
    assert forall|i: int| 0 <= i < more.len() && on.is_fresh(#[trigger] more[i]) implies are_of(
        on,
        at_once,
        more,
        more[i].deps@,
        i,
    ) by {
        assert(more[i] == more.take(n)[i]);
        assert(commands(more).take(i) =~= commands(chain).take(i));
        assert(are_of(on, at_once, chain, chain[i].deps@, i));
    }
    assert(commands(more).take(more.len() as int) =~= commands(more));
    assert(commands(chain).take(n) =~= commands(chain));
    assert forall|d: CommandId| #[trigger] tails.contains(d) implies on.comes_first(at_once, d)
        || commands(more).contains(d) by {
        lemma_contains_joined(commands(chain), added, d);
        if !last.contains(d) {
            assert(ready.contains(d));
            assert(after.contains_key(d) && entries.dom().contains(d));
            assert(order.to_set().contains(d));
            if on.is_done(d) {
                lemma_decided_waits_for_none(on, after, read, order, order.index_of(d));
            }
        }
    }
    assert(are_of(on, at_once, more, tails, more.len() as int));
}

pub(in crate::leader) proof fn lemma_chain_ready(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
    l: CommandId,
    more: Seq<Reproposal>,
    tails: Seq<CommandId>,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        is_chain(on, after, read, chain, last, fresh, settled),
        !settled.contains(l),
        forall|x: CommandId| #[trigger]
            on.decision.reproposed@.contains(x) && later_than(l, x) ==> settled.contains(x),
        forall|x: CommandId| #[trigger]
            on.held_back(x) && !later_than(x, l) && on.afresh(x) ==> fresh.contains(x),
        read.waiting@.contains_key(l),
        on.held_back(l) && on.afresh(l) ==> last == seq![l],
        on.held_back(l) && on.afresh(l) ==> chain.len() > 0 && chain.last().command == l,
        adds(on, chain, read.waiting@[l]@, more),
        are_tails(on.entries(), last, read.waiting@[l]@, tails),
    ensures
        is_chain(on, after, read, more, tails, fresh, settled.insert(l)),
{
    let ready = read.waiting@[l]@;
    let open = |c: CommandId| !on.is_done(c);
    let added = ready.filter(open);
    let (at_once, at, n) = (read.at_once@, read.at_once@.len() as int, chain.len() as int);
    let (all, before) = (at_once + more, at_once + chain);
    let entries = on.entries();
    lemma_ready_named(on, after, read, order, chain, last, fresh, settled, l, more, tails);
    lemma_order_grows(entries, chain, more);
    let over = order_of(entries, more);
    assert forall|i: int| 0 <= i < more.len() && on.is_fresh(#[trigger] more[i]) implies are_after(
        on,
        at_once,
        more,
        more[i].deps@,
        i,
    ) by {
        assert(more[i] == more.take(n)[i]);
        lemma_are_after_more(on, at_once, chain, more, chain[i].deps@, i);
    }
    lemma_are_after_more(on, at_once, chain, more, last, n);
    assert forall|d: CommandId| #[trigger] last.contains(d) implies reachable(over, tails, d) by {
        lemma_tails_reach(entries, order, last, ready, tails, over, d);
    }
    assert forall|x: CommandId| #[trigger] on.comes_first(at_once, x) implies reachable(
        over,
        tails,
        x,
    ) by {
        lemma_reach_past(over, last, tails, x);
    }
    assert forall|j: int| 0 <= j < more.len() implies reachable(
        over,
        tails,
        (#[trigger] more[j]).command,
    ) by {
        if j < n {
            assert(reachable(over, last, more[j].command));
            lemma_reach_past(over, last, tails, more[j].command);
        } else {
            lemma_tails_reach(entries, order, last, ready, tails, over, more[j].command);
        }
    }
    if on.knows_all() {
        lemma_ready_follow_fresh(on, after, read, order, chain, last, l, more);
        lemma_ready_follow_their_last(on, after, read, chain, l, more);
    }
    if on.whole() {
        lemma_ready_whole(on, after, read, order, chain, last, fresh, settled, l, more, tails);
    }
}

/// What is proposed later changes nothing of what an entry follows last.
proof fn lemma_their_last_kept(
    on: Taking,
    after: Map<CommandId, CommandId>,
    chain: Seq<Reproposal>,
    more: Seq<Reproposal>,
)
    requires
        follow_their_last(on, after, chain),
        chain.len() <= more.len(),
        chain == more.take(chain.len() as int),
    ensures
        forall|j: int|
            0 <= j < chain.len() && !on.is_fresh(#[trigger] more[j]) ==> after.contains_key(
                more[j].command,
            ) && exists|k: int| #[trigger]
                is_last_fresh(on, more, k, j) && more[k].command == after[more[j].command],
{
    assert forall|j: int| 0 <= j < chain.len() implies #[trigger] more[j] == chain[j] by {
        assert(more.take(chain.len() as int)[j] == more[j]);
    }
    assert forall|j: int|
        0 <= j < chain.len() && !on.is_fresh(#[trigger] more[j]) implies after.contains_key(
        more[j].command,
    ) && exists|k: int| #[trigger]
        is_last_fresh(on, more, k, j) && more[k].command == after[more[j].command] by {
        assert(!on.is_fresh(chain[j]));
        let k = choose|k: int| #[trigger]
            is_last_fresh(on, chain, k, j) && chain[k].command == after[chain[j].command];
        assert(is_last_fresh(on, more, k, j));
    }
}

/// The entries that waited for `l` are proposed after it, and nothing afresh
/// in between.
proof fn lemma_ready_follow_their_last(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    chain: Seq<Reproposal>,
    l: CommandId,
    more: Seq<Reproposal>,
)
    requires
        on.knows_all(),
        follow_their_last(on, after, chain),
        forall|c: CommandId| #[trigger] after.contains_key(c) ==> on.held_back(after[c]),
        on.held_back(l) && on.afresh(l) ==> chain.len() > 0 && chain.last().command == l,
        forall|c: CommandId| #[trigger]
            read.waiting@[l]@.contains(c) ==> after.contains_key(c) && after[c] == l,
        chain.len() <= more.len(),
        chain == more.take(chain.len() as int),
        forall|i: int|
            chain.len() <= i < more.len() ==> read.waiting@[l]@.contains(
                (#[trigger] more[i]).command,
            ) && !on.is_fresh(more[i]),
    ensures
        follow_their_last(on, after, more),
{
    let n = chain.len() as int;
    lemma_their_last_kept(on, after, chain, more);
    assert forall|j: int|
        0 <= j < more.len() && !on.is_fresh(#[trigger] more[j]) implies after.contains_key(
        more[j].command,
    ) && exists|k: int| #[trigger]
        is_last_fresh(on, more, k, j) && more[k].command == after[more[j].command] by {
        if j >= n {
            let e = more[j].command;
            assert(read.waiting@[l]@.contains(e));
            assert(after.contains_key(e) && after[e] == l);
            assert(on.held_back(after[e]));
            assert(more[n - 1] == more.take(n)[n - 1]);
            assert(is_last_fresh(on, more, n - 1, j));
        }
    }
}

/// The entries that waited for `l` come after what was proposed afresh up to
/// it.
proof fn lemma_ready_follow_fresh(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    l: CommandId,
    more: Seq<Reproposal>,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        on.knows_all(),
        follow_fresh(on, chain),
        on.held_back(l) && on.afresh(l) ==> last == seq![l],
        forall|c: CommandId| #[trigger]
            read.waiting@[l]@.contains(c) ==> after.contains_key(c) && after[c] == l,
        chain.len() <= more.len(),
        chain == more.take(chain.len() as int),
        commands(more).no_duplicates(),
        forall|i: int|
            chain.len() <= i < more.len() ==> read.waiting@[l]@.contains(
                (#[trigger] more[i]).command,
            ) && !on.is_fresh(more[i]) && on.gives(more[i]),
        are_after(on, read.at_once@, more, last, chain.len() as int),
    ensures
        follow_fresh(on, more),
{
    let entries = on.entries();
    let n = chain.len() as int;
    let (less, over) = (order_of(entries, chain), order_of(entries, more));
    lemma_order_grows(entries, chain, more);
    assert forall|i: int, j: int|
        #![trigger more[i], more[j]]
        0 <= i < j < more.len() && on.is_fresh(more[i]) implies reachable(
        over,
        more[j].deps@,
        more[i].command,
    ) by {
        assert(more[i] == more.take(n)[i]);
        if j < n {
            assert(more[j] == more.take(n)[j]);
            lemma_reach_more(less, over, chain[j].deps@, chain[i].command);
        } else {
            let e = more[j].command;
            assert(read.waiting@[l]@.contains(e));
            assert(after.contains_key(e) && after[e] == l);
            assert(on.held_back(after[e]));
            assert(entries.dom().contains(e));
            assert(order.to_set().contains(e));
            lemma_reaches_what_it_follows(on, after, read, order, order.index_of(e));
            lemma_reach_more(graph(entries), over, more[j].deps@, l);
            lemma_reach_past(over, last, more[j].deps@, more[i].command);
        }
    }
}

proof fn lemma_contains_joined(a: Seq<CommandId>, b: Seq<CommandId>, c: CommandId)
    ensures
        (a + b).contains(c) <==> a.contains(c) || b.contains(c),
{
    if a.contains(c) {
        assert((a + b)[a.index_of(c)] == c);
    }
    if b.contains(c) {
        assert((a + b)[a.len() + b.index_of(c)] == c);
    }
}

/// An entry that waited comes after what it depends on.
proof fn lemma_ready_in_order(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
    l: CommandId,
    more: Seq<Reproposal>,
    i: int,
)
    requires
        is_read(on, after, read),
        is_chain(on, after, read, chain, last, fresh, settled),
        on.whole(),
        forall|x: CommandId| #[trigger]
            on.decision.reproposed@.contains(x) && later_than(l, x) ==> settled.contains(x),
        forall|x: CommandId| #[trigger]
            on.held_back(x) && !later_than(x, l) && on.afresh(x) ==> fresh.contains(x),
        read.waiting@.contains_key(l),
        adds(on, chain, read.waiting@[l]@, more),
        commands(more) == commands(chain) + read.waiting@[l]@.filter(|c: CommandId| !on.is_done(c)),
        chain.len() <= i < more.len(),
    ensures
        proposed_before(on, read.at_once@ + more, more[i].deps@, read.at_once@.len() + i),
{
    let ready = read.waiting@[l]@;
    let open = |c: CommandId| !on.is_done(c);
    let added = ready.filter(open);
    let (at_once, at, n) = (read.at_once@, read.at_once@.len() as int, chain.len() as int);
    let e = more[i].command;
    let m = lemma_filtered(ready, open, i - n);
    assert(commands(more)[i] == e);
    assert(ready[m] == e);
    assert(ready.contains(e));
    assert(after.contains_key(e) && after[e] == l);
    assert(on.entries().dom().contains(e));
    let deps = on.entries()[e].deps@;
    assert(on.gives(more[i]));
    assert(comes_after(on, deps, after, Some(l)));
    let so_far = commands(at_once + more).take(at + i);
    assert(so_far =~= commands(at_once) + commands(chain) + added.take(i - n)) by {
        lemma_contains_both(at_once, more);
    }
    assert forall|d: CommandId| #[trigger]
        deps.contains(d) && on.proposes(d) implies so_far.contains(d) by {
        lemma_contains_joined(commands(at_once) + commands(chain), added.take(i - n), d);
        lemma_contains_joined(commands(at_once), commands(chain), d);
        assert(on.entries().contains_key(e));
        assert(on.table.phase_of(d) == on.table.phase_of(d));
        if on.entries().contains_key(d) {
            assert(on.entries().dom().contains(d));
            if after.contains_key(d) {
                let r = after[d];
                assert(on.brings(after, d) == Some(r));
                lemma_later(l, r);
                assert(on.held_back(r));
                if r == l {
                    assert(deps.to_set().contains(d));
                    assert(needs(on.entries(), ready[m]).contains(d));
                    assert(waits_in_order(on, after, l, ready));
                    assert(ready.take(m).contains(d));
                    lemma_kept(ready.take(m), open, d);
                } else {
                    assert(waited(on, after, settled, d));
                }
            }
        } else {
            assert(on.held_back(d));
            assert(on.brings(after, d) == Some(d));
        }
    }
}

pub(in crate::leader) proof fn lemma_chain_settles(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    chain: Seq<Reproposal>,
    last: Seq<CommandId>,
    fresh: Set<CommandId>,
    settled: Set<CommandId>,
    l: CommandId,
)
    requires
        is_read(on, after, read),
        is_chain(on, after, read, chain, last, fresh, settled),
        !read.waiting@.contains_key(l),
    ensures
        is_chain(on, after, read, chain, last, fresh, settled.insert(l)),
{
    assert forall|c: CommandId| #[trigger]
        waited(on, after, settled.insert(l), c) == waited(on, after, settled, c) by {}
}

pub(in crate::leader) proof fn lemma_waiting_are_entries(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    l: CommandId,
)
    requires
        is_read(on, after, read),
        read.waiting@.contains_key(l),
    ensures
        forall|c: CommandId| #[trigger]
            read.waiting@[l]@.contains(c) ==> on.entries().contains_key(c),
{
    assert forall|c: CommandId| #[trigger]
        read.waiting@[l]@.contains(c) implies on.entries().contains_key(c) by {
        assert(after.contains_key(c));
        assert(on.entries().dom().contains(c));
    }
}

pub(in crate::leader) proof fn lemma_adds_on(
    decision: SyncDecision,
    table: Table,
    to: Taking,
    chain: Seq<Reproposal>,
    ready: Seq<CommandId>,
    more: Seq<Reproposal>,
)
    requires
        to.decision == decision,
        to.table == table,
        forall|c: CommandId| #[trigger] ready.contains(c) ==> to.entries().contains_key(c),
        adds(on(decision, table), chain, ready, more),
    ensures
        adds(to, chain, ready, more),
{
    let with = on(decision, table);
    let (a, b) = (|c: CommandId| !to.is_done(c), |c: CommandId| !with.is_done(c));
    assert(a =~= b);
    let n = chain.len() as int;
    let added = commands(more).skip(n);
    assert forall|i: int| n <= i < more.len() implies to.gives(#[trigger] more[i]) by {
        assert(with.gives(more[i]));
        assert(added[i - n] == more[i].command);
        assert(added.contains(more[i].command));
        let m = lemma_filtered(ready, b, i - n);
        assert(ready.contains(ready[m]));
    }
}

pub(in crate::leader) proof fn lemma_reproposed_none(on: Taking)
    ensures
        on.reproposed_of(Set::empty()) == Set::<CommandId>::empty(),
{
    assert(on.reproposed_of(Set::empty()) =~= Set::<CommandId>::empty());
}

pub(in crate::leader) proof fn lemma_arrived_none(on: Taking)
    ensures
        forall|fresh: Set<CommandId>| #[trigger] fresh.union(on.arrived_of(Set::empty())) == fresh,
{
    assert forall|fresh: Set<CommandId>| #[trigger]
        fresh.union(on.arrived_of(Set::empty())) == fresh by {
        assert(fresh.union(on.arrived_of(Set::empty())) =~= fresh);
    }
}

pub(in crate::leader) proof fn lemma_next_reproposed(on: Taking, all: Seq<CommandId>, i: int)
    requires
        ascending(all),
        all.to_set() == on.decision.reproposed@,
        0 <= i < all.len(),
    ensures
        on.decision.reproposed@.contains(all[i]),
        !all.take(i).to_set().contains(all[i]),
        all.take(i + 1).to_set() == all.take(i).to_set().insert(all[i]),
        forall|x: CommandId| #[trigger]
            on.decision.reproposed@.contains(x) && later_than(all[i], x) ==> all.take(
                i,
            ).to_set().contains(x),
        forall|x: CommandId| #[trigger]
            on.held_back(x) && !later_than(x, all[i]) && on.afresh(x) ==> on.reproposed_of(
                all.take(i + 1).to_set(),
            ).contains(x),
        on.reproposed_of(all.take(i + 1).to_set()) == if on.held_back(all[i]) && on.afresh(all[i]) {
            on.reproposed_of(all.take(i).to_set()).insert(all[i])
        } else {
            on.reproposed_of(all.take(i).to_set())
        },
{
    let c = all[i];
    lemma_take_one(all, i);
    lemma_later(c, c);
    assert(all.to_set().contains(c));
    let (seen, next) = (all.take(i).to_set(), all.take(i + 1).to_set());
    assert(!seen.contains(c)) by {
        if all.take(i).contains(c) {
            let j = all.take(i).index_of(c);
            assert(all[j] == c);
            assert(later_than(all[i], all[j]));
        }
    }
    assert forall|x: CommandId| #[trigger]
        on.decision.reproposed@.contains(x) && !later_than(x, c) implies next.contains(x) by {
        assert(all.to_set().contains(x));
        let j = all.index_of(x);
        assert(all[j] == x);
        if j > i {
            assert(later_than(all[j], all[i]));
        } else {
            assert(all.take(i + 1)[j] == x);
        }
    }
    assert forall|x: CommandId| #[trigger]
        on.decision.reproposed@.contains(x) && later_than(c, x) implies seen.contains(x) by {
        lemma_later(c, x);
        assert(next.contains(x));
    }
    assert(on.reproposed_of(next) =~= if on.held_back(c) && on.afresh(c) {
        on.reproposed_of(seen).insert(c)
    } else {
        on.reproposed_of(seen)
    });
}

pub(in crate::leader) proof fn lemma_next_arrived(on: Taking, all: Seq<CommandId>, i: int)
    requires
        ascending(all),
        all.to_set() == on.arrived,
        0 <= i < all.len(),
    ensures
        on.arrived.contains(all[i]),
        forall|fresh: Set<CommandId>| #[trigger]
            fresh.union(on.arrived_of(all.take(i + 1).to_set())) == if on.afresh(all[i])
                && !on.decision.reproposed@.contains(all[i]) {
                fresh.union(on.arrived_of(all.take(i).to_set())).insert(all[i])
            } else {
                fresh.union(on.arrived_of(all.take(i).to_set()))
            },
        !on.arrived_of(all.take(i).to_set()).contains(all[i]),
{
    let c = all[i];
    lemma_take_one(all, i);
    lemma_later(c, c);
    assert(all.to_set().contains(c));
    let (seen, next) = (all.take(i).to_set(), all.take(i + 1).to_set());
    assert(!seen.contains(c)) by {
        if all.take(i).contains(c) {
            let j = all.take(i).index_of(c);
            assert(all[j] == c);
            assert(later_than(all[i], all[j]));
        }
    }
    let takes = on.afresh(c) && !on.decision.reproposed@.contains(c);
    assert(on.arrived_of(next) =~= if takes {
        on.arrived_of(seen).insert(c)
    } else {
        on.arrived_of(seen)
    });
    assert forall|fresh: Set<CommandId>| #[trigger]
        fresh.union(on.arrived_of(next)) == if takes {
            fresh.union(on.arrived_of(seen)).insert(c)
        } else {
            fresh.union(on.arrived_of(seen))
        } by {
        if takes {
            assert(fresh.union(on.arrived_of(next)) =~= fresh.union(on.arrived_of(seen)).insert(c));
        }
    }
}

pub(in crate::leader) proof fn lemma_takes(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    made: TakeOver,
)
    requires
        is_read(on, after, read),
        made.entries@ == read.at_once@,
        is_chain(
            on,
            after,
            read,
            made.chain@,
            made.tails@,
            on.reproposed_of(on.decision.reproposed@).union(on.arrived_of(on.arrived)),
            on.decision.reproposed@,
        ),
    ensures
        made.takes(on),
{
    let (at_once, chain, all) = (made.entries@, made.chain@, made.made());
    let at = at_once.len() as int;
    lemma_contains_both(at_once, chain);
    assert forall|c: CommandId| #[trigger] commands(all).contains(c) <==> on.proposes(c) by {
        if on.entries().contains_key(c) {
            assert(on.entries().dom().contains(c));
            if after.contains_key(c) {
                assert(on.held_back(after[c]));
            }
        }
    }
    assert forall|i: int| 0 <= i < all.len() implies on.gives(#[trigger] all[i]) by {
        if i < at {
            assert(all[i] == at_once[i]);
        } else {
            assert(all[i] == chain[i - at]);
        }
    }
    assert forall|i: int| 0 <= i < at_once.len() implies !on.is_fresh(#[trigger] at_once[i]) by {
        assert(commands(at_once)[i] == at_once[i].command);
        assert(commands(at_once).contains(at_once[i].command));
        assert(on.entries().dom().contains(at_once[i].command));
    }
    assert(groups(on, after, made)) by {
        assert forall|i: int| 0 <= i < at_once.len() implies !after.contains_key(
            (#[trigger] at_once[i]).command,
        ) by {
            assert(commands(at_once)[i] == at_once[i].command);
            assert(commands(at_once).contains(at_once[i].command));
        }
    }
    if on.whole() {
        assert forall|i: int| 0 <= i < all.len() implies proposed_before(
            on,
            all,
            (#[trigger] all[i]).deps@,
            i,
        ) by {
            if i < at {
                assert(all[i] == at_once[i]);
                lemma_at_once_in_order(on, after, read, i);
                assert(commands(all).take(i) =~= commands(at_once).take(i));
            } else {
                assert(all[i] == chain[i - at]);
                assert(proposed_before(on, all, chain[i - at].deps@, at + (i - at)));
            }
        }
    }
}

/// An entry that is proposed at once comes after what it depends on.
proof fn lemma_at_once_in_order(on: Taking, after: Map<CommandId, CommandId>, read: Read, i: int)
    requires
        is_read(on, after, read),
        on.whole(),
        0 <= i < read.at_once@.len(),
    ensures
        proposed_before(on, read.at_once@, read.at_once@[i].deps@, i),
{
    let at_once = read.at_once@;
    let c = at_once[i].command;
    assert(commands(at_once)[i] == c);
    assert(commands(at_once).contains(c));
    assert(on.entries().dom().contains(c));
    assert(on.gives(at_once[i]));
    let deps = on.entries()[c].deps@;
    assert(comes_after(on, deps, after, None));
    assert forall|d: CommandId| #[trigger] deps.contains(d) && on.proposes(d) implies commands(
        at_once,
    ).take(i).contains(d) by {
        assert(on.brings(after, d) is None);
        assert(on.entries().contains_key(c));
        assert(on.table.phase_of(d) == on.table.phase_of(d));
        if on.entries().contains_key(d) {
            assert(deps.to_set().contains(d));
            assert(needs(on.entries(), c).contains(d));
        }
    }
}

/// An entry comes after the re-proposed command that it waits for.
proof fn lemma_reaches_what_it_follows(
    on: Taking,
    after: Map<CommandId, CommandId>,
    read: Read,
    order: Seq<CommandId>,
    i: int,
)
    requires
        is_read(on, after, read),
        is_order(on.entries(), order),
        0 <= i < order.len(),
        after.contains_key(order[i]),
    ensures
        reachable(graph(on.entries()), on.entries()[order[i]].deps@, after[order[i]]),
    decreases i,
{
    let c = order[i];
    let (over, deps) = (graph(on.entries()), on.entries()[c].deps@);
    lemma_in_order(on, order, i);
    assert(on.entries().dom().contains(c));
    assert(comes_after(on, deps, after, Some(after[c])));
    let d = choose|d: CommandId| #[trigger]
        deps.contains(d) && on.brings(after, d) == Some(after[c]);
    lemma_reach_first(over, deps, d);
    if on.entries().contains_key(d) {
        assert(deps.to_set().contains(d));
        assert(needs(on.entries(), c).contains(d));
        assert(order.take(i).to_set().contains(d));
        let j = choose|j: int| 0 <= j < i && order.take(i)[j] == d;
        assert(order[j] == d);
        lemma_reaches_what_it_follows(on, after, read, order, j);
        assert forall|x: CommandId| #[trigger] on.entries()[d].deps@.contains(x) implies reachable(
            over,
            deps,
            x,
        ) by {
            lemma_reach_on(over, deps, d, x);
        }
        lemma_reach_past(over, on.entries()[d].deps@, deps, after[d]);
    }
}

// ---- All of it in one order ----
/// Whatever is proposed comes after the entries it reaches.
proof fn lemma_comes_after_those_it_reaches(
    on: Taking,
    made: TakeOver,
    j: int,
    walk: Seq<CommandId>,
    k: int,
)
    requires
        made.takes(on),
        on.whole(),
        0 <= j < made.made().len(),
        on.entries().contains_key(made.made()[j].command),
        is_walk(graph(on.entries()), on.entries()[made.made()[j].command].deps@, walk),
        on.entries().contains_key(walk.last()),
        !on.table.executed(walk.last()),
        0 <= k < walk.len(),
    ensures
        commands(made.made()).take(j).contains(walk[k]),
    decreases k,
{
    let all = commands(made.made());
    let over = graph(on.entries());
    lemma_walks_unexecuted(on, walk, k);
    if k + 1 < walk.len() {
        assert(follows(over, walk, k + 1));
    }
    let d = walk[k];
    assert(on.entries().contains_key(d));
    assert(on.proposes(d));
    if k == 0 {
        assert(on.gives(made.made()[j]));
        assert(proposed_before(on, made.made(), made.made()[j].deps@, j));
    } else {
        lemma_comes_after_those_it_reaches(on, made, j, walk, k - 1);
        let i = all.take(j).index_of(walk[k - 1]);
        assert(all[i] == walk[k - 1]);
        assert(made.made()[i].command == walk[k - 1]);
        assert(on.gives(made.made()[i]));
        assert(follows(over, walk, k));
        assert(proposed_before(on, made.made(), made.made()[i].deps@, i));
        assert(all.take(i).contains(d));
        let h = all.take(i).index_of(d);
        assert(all.take(j)[h] == d);
    }
}

/// What is executed here depends on nothing that is not.
pub(in crate::leader) proof fn lemma_walks_unexecuted(on: Taking, walk: Seq<CommandId>, k: int)
    requires
        on.whole(),
        forall|i: int| 0 < i < walk.len() ==> #[trigger] follows(graph(on.entries()), walk, i),
        !on.table.executed(walk.last()),
        0 <= k < walk.len(),
    ensures
        !on.table.executed(walk[k]),
    decreases walk.len() - k,
{
    if k + 1 < walk.len() {
        lemma_walks_unexecuted(on, walk, k + 1);
        assert(follows(graph(on.entries()), walk, k + 1));
        assert(on.entries().contains_key(walk[k]));
        assert(on.table.phase_of(walk[k + 1]) == on.table.phase_of(walk[k + 1]));
    }
}

/// Of two entries proposed that are ordered, the later comes after the
/// earlier.
pub(in crate::leader) proof fn lemma_entries_in_one_order(
    on: Taking,
    made: TakeOver,
    i: int,
    j: int,
)
    requires
        made.takes(on),
        on.whole(),
        on.are_ordered(made.made()[i].command, made.made()[j].command),
        0 <= i < j < made.made().len(),
        on.entries().contains_key(made.made()[i].command),
        on.entries().contains_key(made.made()[j].command),
        !on.table.executed(made.made()[i].command),
        !on.table.executed(made.made()[j].command),
    ensures
        reachable(
            graph(on.entries()),
            on.entries()[made.made()[j].command].deps@,
            made.made()[i].command,
        ),
{
    let all = commands(made.made());
    let over = graph(on.entries());
    let (a, b) = (made.made()[i].command, made.made()[j].command);
    assert(all[i] == a && all[j] == b);
    if !reachable(over, on.entries()[b].deps@, a) {
        assert(reachable(over, on.entries()[a].deps@, b));
        let walk = choose|walk: Seq<CommandId>| #[trigger]
            is_walk(over, on.entries()[a].deps@, walk) && walk.last() == b;
        lemma_comes_after_those_it_reaches(on, made, i, walk, walk.len() - 1);
        let h = all.take(i).index_of(b);
        assert(all[h] == b);
    }
}

/// The last of `listed` that is not executed, one of which is at `i`.
proof fn lemma_has_tail(table: Table, listed: Seq<CommandId>, i: int) -> (tail: int)
    requires
        0 <= i < listed.len(),
        !table.executed(listed[i]),
    ensures
        i <= tail,
        is_tail(table, listed, tail),
    decreases listed.len(),
{
    let end = listed.len() - 1;
    if !table.executed(listed[end]) {
        end
    } else {
        let less = listed.drop_last();
        let tail = lemma_has_tail(table, less, i);
        assert forall|j: int| tail < j < listed.len() implies table.executed(
            #[trigger] listed[j],
        ) by {
            if j < end {
                assert(less[j] == listed[j]);
            }
        }
        tail
    }
}

/// What comes after all that comes first comes after every entry that is
/// proposed at once.
proof fn lemma_after_the_entries(
    on: Taking,
    made: TakeOver,
    deps: Seq<CommandId>,
    count: int,
    i: int,
)
    requires
        made.takes(on),
        on.whole(),
        on.in_one_order(),
        are_after(on, made.entries@, made.chain@, deps, count),
        0 <= i < made.entries@.len(),
        !on.table.executed(made.entries@[i].command),
    ensures
        reachable(order_of(on.entries(), made.chain@), deps, made.entries@[i].command),
{
    let listed = commands(made.entries@);
    let over = order_of(on.entries(), made.chain@);
    let c = made.entries@[i].command;
    assert(listed[i] == c);
    let t = lemma_has_tail(on.table, listed, i);
    let tail = made.entries@[t].command;
    assert(listed[t] == tail);
    assert(on.comes_first(made.entries@, tail));
    assert(reachable(over, deps, tail));
    if t != i {
        assert(made.made()[i] == made.entries@[i] && made.made()[t] == made.entries@[t]);
        assert(!on.is_fresh(made.entries@[i]) && !on.is_fresh(made.entries@[t]));
        assert(made.entries@[i].command != tail) by {
            lemma_contains_both(made.entries@, made.chain@);
            assert(commands(made.made())[i] == c && commands(made.made())[t] == tail);
        }
        let after = choose|after: Map<CommandId, CommandId>| #[trigger] groups(on, after, made);
        assert(follow_alike(after, c, tail));
        assert(on.are_ordered(c, tail));
        lemma_entries_in_one_order(on, made, i, t);
        let further = on.entries()[tail].deps@;
        assert(extends(graph(on.entries()), over));
        lemma_reach_more(graph(on.entries()), over, further, c);
        assert forall|x: CommandId| #[trigger] further.contains(x) implies reachable(
            over,
            deps,
            x,
        ) by {
            lemma_reach_on(over, deps, tail, x);
        }
        lemma_reach_past(over, further, deps, c);
    }
}

/// Of two entries that follow different re-proposed commands last, the later
/// comes after the one that it follows, which comes after the earlier.
proof fn lemma_after_through_the_chain(
    on: Taking,
    made: TakeOver,
    after: Map<CommandId, CommandId>,
    i: int,
    j: int,
)
    requires
        made.takes(on),
        groups(on, after, made),
        on.whole(),
        on.knows_all(),
        on.in_one_order(),
        0 <= i < j < made.made().len(),
        on.entries().contains_key(made.made()[i].command),
        on.entries().contains_key(made.made()[j].command),
        !on.table.executed(made.made()[i].command),
        !follow_alike(after, made.made()[i].command, made.made()[j].command),
    ensures
        reachable(
            order_of(on.entries(), made.chain@),
            made.made()[j].deps@,
            made.made()[i].command,
        ),
{
    let (all, chain) = (made.made(), made.chain@);
    let at = made.entries@.len() as int;
    let over = order_of(on.entries(), chain);
    let (a, b) = (all[i].command, all[j].command);
    if j < at {
        assert(all[i] == made.entries@[i] && all[j] == made.entries@[j]);
        assert(false);
    }
    assert(all[j] == chain[j - at]);
    let k = choose|k: int| #[trigger]
        is_last_fresh(on, chain, k, j - at) && chain[k].command == after[chain[j - at].command];
    let r = chain[k].command;
    let further = chain[k].deps@;
    assert(are_after(on, made.entries@, chain, further, k));
    if i < at {
        assert(all[i] == made.entries@[i]);
        lemma_after_the_entries(on, made, further, k, i);
    } else {
        assert(all[i] == chain[i - at]);
        let h = choose|h: int| #[trigger]
            is_last_fresh(on, chain, h, i - at) && chain[h].command == after[chain[i - at].command];
        if i - at > k {
            // Both follow the last proposed afresh before the earlier.
            assert(h != k);
            assert(h < k ==> on.is_fresh(chain[k]));
            assert(false);
        }
        assert(i - at != k);
    }
    assert(reachable(over, further, a));
    assert(over(r) == Some(further)) by {
        lemma_no_duplicates_after(made.entries@, chain);
        assert(commands(chain)[k] == r);
        assert(commands(chain).contains(r));
    }
    assert(reachable(over, all[j].deps@, r));
    assert forall|x: CommandId| #[trigger] further.contains(x) implies reachable(
        over,
        all[j].deps@,
        x,
    ) by {
        lemma_reach_on(over, all[j].deps@, r, x);
    }
    lemma_reach_past(over, further, all[j].deps@, a);
}

/// Two entries that name nothing in common, each after a command that the
/// selection proposes again, are in the order that the theorem below asks for:
/// `tests/activation.rs` leads with them.
proof fn example_two_that_follow_different_reproposals(
    on: Taking,
    d: CommandId,
    e: CommandId,
    x: CommandId,
    y: CommandId,
)
    requires
        on.entries().dom() == Set::empty().insert(x).insert(y),
        on.entries()[x].deps@ == seq![d],
        on.entries()[y].deps@ == seq![e],
        on.held_back(d),
        on.held_back(e),
        d != e,
    ensures
        on.in_one_order(),
{
    assert forall|after: Map<CommandId, CommandId>, a: CommandId, b: CommandId|
        #![trigger follow_alike(after, a, b), on.is_after(on.entries().dom(), after)]
        on.is_after(on.entries().dom(), after) && follow_alike(after, a, b)
            && on.entries().contains_key(a) && on.entries().contains_key(b) && a != b
            && !on.table.executed(a) && !on.table.executed(b) implies on.are_ordered(a, b) by {
        assert(on.entries().dom().contains(x) && on.entries().dom().contains(y));
        assert(seq![d][0] == d && seq![e][0] == e);
        assert(on.brings(after, d) == Some(d) && on.brings(after, e) == Some(e));
        assert(on.entries()[x].deps@.contains(d) && on.entries()[y].deps@.contains(e));
        assert(after[x] == d && after[y] == e);
        assert(false);
    }
}

/// Of any two commands that a new leader proposes and has not executed, the
/// one proposed later comes after the other, and what it admits next comes
/// after both. For that, the entries it won with have no gap, those of them
/// that follow the same re-proposed command last are in one order, and it can
/// propose every command that is to be proposed again.
pub(in crate::leader) proof fn theorem_proposes_in_one_order(on: Taking, made: TakeOver)
    requires
        made.takes(on),
        on.whole(),
        on.knows_all(),
        on.in_one_order(),
    ensures
        forall|i: int, j: int|
            #![trigger made.made()[i], made.made()[j]]
            0 <= i < j < made.made().len() && !on.table.executed(made.made()[i].command)
                && !on.table.executed(made.made()[j].command) ==> reachable(
                order_of(on.entries(), made.chain@),
                made.made()[j].deps@,
                made.made()[i].command,
            ),
        forall|i: int|
            0 <= i < made.made().len() && !on.table.executed((#[trigger] made.made()[i]).command)
                ==> reachable(
                order_of(on.entries(), made.chain@),
                made.tails@,
                made.made()[i].command,
            ),
        forall|c: CommandId| #[trigger]
            on.is_last(c) ==> reachable(order_of(on.entries(), made.chain@), made.tails@, c),
{
    let (all, chain) = (made.made(), made.chain@);
    let at = made.entries@.len() as int;
    let over = order_of(on.entries(), chain);
    assert(extends(graph(on.entries()), over));
    assert forall|i: int, j: int|
        #![trigger all[i], all[j]]
        0 <= i < j < all.len() && !on.table.executed(all[i].command) && !on.table.executed(
            all[j].command,
        ) implies reachable(over, all[j].deps@, all[i].command) by {
        assert(on.gives(all[j]));
        if j >= at {
            assert(all[j] == chain[j - at]);
        }
        if i >= at {
            assert(all[i] == chain[i - at]);
        } else {
            assert(all[i] == made.entries@[i]);
            assert(!on.is_fresh(made.entries@[i]));
        }
        if on.is_fresh(all[j]) {
            if j < at {
                assert(all[j] == made.entries@[j]);
            }
            assert(are_after(on, made.entries@, chain, all[j].deps@, j - at));
            if i < at {
                lemma_after_the_entries(on, made, all[j].deps@, j - at, i);
            }
        } else if on.is_fresh(all[i]) {
            assert(i >= at);
        } else {
            let after = choose|after: Map<CommandId, CommandId>| #[trigger] groups(on, after, made);
            let (a, b) = (all[i].command, all[j].command);
            assert(commands(all)[i] == a && commands(all)[j] == b);
            if follow_alike(after, a, b) {
                assert(on.are_ordered(a, b));
                lemma_entries_in_one_order(on, made, i, j);
                lemma_reach_more(graph(on.entries()), over, all[j].deps@, a);
            } else {
                lemma_after_through_the_chain(on, made, after, i, j);
            }
        }
    }
    assert forall|i: int|
        0 <= i < all.len() && !on.table.executed((#[trigger] all[i]).command) implies reachable(
        over,
        made.tails@,
        all[i].command,
    ) by {
        if i < at {
            assert(all[i] == made.entries@[i]);
            lemma_after_the_entries(on, made, made.tails@, chain.len() as int, i);
        } else {
            assert(all[i] == chain[i - at]);
        }
    }
    assert forall|c: CommandId| #[trigger] on.is_last(c) implies reachable(
        over,
        made.tails@,
        c,
    ) by {
        assert(on.comes_first(made.entries@, c));
    }
}

// ---- Taking the value and the order ----
impl History {
    pub(in crate::leader) open spec fn attested(self) -> Attested {
        Attested {
            payloads: self.payloads@,
            bindings: self.bindings@,
            served: self.served_payloads@,
        }
    }
}

/// What a leader holds of the commands it proposes.
pub ghost struct Holding {
    pub table: Table,
    pub attested: Attested,
}

pub(in crate::leader) open spec fn facts_of(value: Selected) -> Option<Digest32> {
    match value {
        Selected::Facts(digest) => Some(digest),
        _ => None,
    }
}

/// The selection names facts for a command that is held as nothing.
pub(in crate::leader) open spec fn replaces_nothing(table: Table, made: Reproposal) -> bool {
    let c = made.command;
    made.value is Facts && !table.has_reached(c, Phase::Commit) && table.records.contains_key(c)
        && table.records[c].payload == Some(NOTHING_ADMISSION)
}

/// The value of the record is the one that the selection gives.
pub(in crate::leader) open spec fn takes_value(
    before: Table,
    after: Table,
    made: Reproposal,
    key: Seq<u8>,
) -> bool {
    if made.value is Nothing {
        takes_nothing(before, after, made.command, key)
    } else if replaces_nothing(before, made) {
        steps(
            before,
            Step::Rebind { c: made.command, payload: facts_of(made.value)->0, done: true },
            after,
        )
    } else {
        after == before
    }
}

/// The record holds the value and the order that are proposed, if it is short
/// of COMMIT, and else is as it was, and holds the value already. Where nothing
/// is proposed, nothing changes.
pub(in crate::leader) open spec fn takes(
    before: Holding,
    after: Holding,
    made: Reproposal,
    key: Seq<u8>,
    answer: Takes,
) -> bool {
    let c = made.command;
    let decided = before.table.has_reached(c, Phase::Commit);
    if answer is Yes {
        &&& after.table.initialized(c)
        &&& made.value is Nothing ==> after.table.records[c].payload == Some(NOTHING_ADMISSION)
        &&& made.value is Facts ==> after.table.records[c].payload == facts_of(made.value)
        &&& made.value is Held ==> after.table.records[c].payload == before.table.records[c].payload
        &&& decided ==> after == before
        &&& !decided ==> {
            &&& exists|valued: Table| #[trigger]
                takes_value(before.table, valued, made, key) && steps(
                    valued,
                    Step::Accept { c, deps: made.deps@, result: Ok(()) },
                    after.table,
                )
            &&& after.table.records[c].phase == Phase::Accept
            &&& after.table.records[c].deps@ == made.deps@
            &&& after.attested == before.attested.without(
                c,
                made.value is Nothing && replaces_facts(before.table, c),
            )
        }
    } else {
        after == before
    }
}

/// The payload held for the command is of the facts that the selection names.
#[verifier::prophetic]
pub(in crate::leader) open spec fn has_payload<F: Fn(&PayloadRecordV1) -> Digest32>(
    payloads: Map<CommandId, PayloadRecordV1>,
    made: Reproposal,
    admission_of: F,
) -> bool {
    payloads.contains_key(made.command) && admission_of.ensures(
        (&payloads[made.command],),
        facts_of(made.value)->0,
    )
}

} // verus!
