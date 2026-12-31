//! The first frame ballot's log holds what its candidate won with and has not
//! executed, each command once and after what it was selected with, and what
//! was decided with all that it goes after comes first in it (TIP-0003, Section
//! 7).
#![allow(missing_docs)]

use coord_types::CommandId;
use vstd::prelude::*;

use super::super::proof::*;
use super::*;
use crate::commands::proof::Table;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

/// What the candidate won with, and nothing that arrived since.
pub open spec fn won(decision: SyncDecision, table: Table, key: Seq<u8>) -> Taking {
    Taking { decision, table, key, arrived: Set::empty() }
}

pub(in crate::leader) open spec fn admission_of(table: Table, made: Reproposal) -> Option<
    Digest32,
> {
    match made.value {
        Selected::Nothing => Some(NOTHING_ADMISSION),
        Selected::Facts(facts) => Some(facts),
        Selected::Held => if table.records.contains_key(made.command) {
            table.records[made.command].payload
        } else {
            None
        },
    }
}

/// Each of `deps` was executed or is in `placed`.
pub open spec fn all_before(table: Table, deps: Seq<CommandId>, placed: Set<CommandId>) -> bool {
    forall|d: CommandId| #[trigger] deps.contains(d) ==> table.executed(d) || placed.contains(d)
}

pub open spec fn names(log: Seq<Entry>) -> Seq<CommandId> {
    log.map_values(|e: Entry| e.command)
}

/// The start does not cover it.
pub open spec fn remains(table: Table) -> spec_fn(CommandId) -> bool {
    |c: CommandId| !table.executed(c)
}

/// The log's entry is of a proposal of `made`, under its admission.
pub(in crate::leader) open spec fn is_of(table: Table, made: Seq<Reproposal>, e: Entry) -> bool {
    exists|k: int|
        0 <= k < made.len() && (#[trigger] made[k]).command == e.command && admission_of(
            table,
            made[k],
        ) == Some(e.admission)
}

/// The entry at `i` comes after all that it was selected with.
pub open spec fn keeps_after(on: Taking, log: Seq<Entry>, i: int) -> bool {
    on.entries().contains_key(log[i].command) ==> all_before(
        on.table,
        on.entries()[log[i].command].deps@,
        names(log).take(i).to_set(),
    )
}

/// `log` lays out the proposals `made`.
pub(in crate::leader) open spec fn lays_out(
    on: Taking,
    made: Seq<Reproposal>,
    log: Seq<Entry>,
) -> bool {
    &&& names(log) == commands(made).filter(remains(on.table))
    &&& forall|i: int| 0 <= i < log.len() ==> is_of(on.table, made, #[trigger] log[i])
    &&& forall|i: int| #![trigger log[i]] 0 <= i < log.len() ==> keeps_after(on, log, i)
}

/// `log` is what follows the start in the first frame ballot of the candidate
/// that won with `on`.
pub(in crate::leader) open spec fn is_layout(on: Taking, log: Seq<Entry>) -> bool {
    &&& exists|made: TakeOver| #[trigger] made.takes(on) && lays_out(on, made.made(), log)
    &&& forall|c: CommandId| #[trigger]
        on.decision.reproposed@.contains(c) ==> on.table.executed(c) || names(log).contains(c)
    &&& forall|c: CommandId| #[trigger] on.table.committed(c) ==> names(log).contains(c)
}

pub proof fn lemma_names(log: Seq<Entry>, e: Entry)
    ensures
        names(log.push(e)) == names(log).push(e.command),
        names(log.push(e)).to_set() == names(log).to_set().insert(e.command),
{
    assert(names(log.push(e)) =~= names(log).push(e.command));
    assert forall|c: CommandId| #[trigger]
        names(log).push(e.command).contains(c) <==> names(log).to_set().insert(e.command).contains(
            c,
        ) by {
        lemma_listed_push(names(log), e.command);
    }
    assert(names(log.push(e)).to_set() =~= names(log).to_set().insert(e.command));
}

/// The next proposal, left out or put at the end.
pub(in crate::leader) proof fn lemma_next(
    on: Taking,
    made: Seq<Reproposal>,
    i: int,
    log: Seq<Entry>,
    more: Seq<Entry>,
)
    requires
        0 <= i < made.len(),
        lays_out(on, made.take(i), log),
        on.table.executed(made[i].command) ==> more == log,
        !on.table.executed(made[i].command) ==> {
            &&& more.len() == log.len() + 1
            &&& more == log.push(more.last())
            &&& more.last().command == made[i].command
            &&& admission_of(on.table, made[i]) == Some(more.last().admission)
            &&& on.entries().contains_key(made[i].command) ==> all_before(
                on.table,
                on.entries()[made[i].command].deps@,
                names(log).to_set(),
            )
        },
    ensures
        lays_out(on, made.take(i + 1), more),
{
    let (less, all) = (made.take(i), made.take(i + 1));
    let keep = remains(on.table);
    let c = made[i].command;
    assert(all =~= less.push(made[i]));
    assert(commands(all) =~= commands(less).push(c));
    reveal(Seq::filter);
    assert(commands(all).drop_last() =~= commands(less));
    assert(commands(all).last() == c);
    if !on.table.executed(c) {
        lemma_names(log, more.last());
    }
    assert(names(more) =~= commands(all).filter(keep));
    assert forall|k: int| 0 <= k < more.len() implies is_of(on.table, all, #[trigger] more[k]) by {
        if k < log.len() {
            assert(more[k] == log[k]);
            assert(is_of(on.table, less, log[k]));
            let m = choose|m: int|
                0 <= m < less.len() && (#[trigger] less[m]).command == log[k].command
                    && admission_of(on.table, less[m]) == Some(log[k].admission);
            assert(all[m] == less[m]);
        } else {
            assert(all[i] == made[i]);
        }
    }
    assert forall|k: int| #![trigger more[k]] 0 <= k < more.len() implies keeps_after(
        on,
        more,
        k,
    ) by {
        if k < log.len() {
            assert(more[k] == log[k]);
            assert(keeps_after(on, log, k));
            assert(names(more).take(k) =~= names(log).take(k));
        } else {
            assert(names(more).take(k) =~= names(log));
        }
    }
}

pub(in crate::leader) proof fn lemma_none(on: Taking, made: Seq<Reproposal>)
    ensures
        lays_out(on, made.take(0), Seq::empty()),
{
    reveal(Seq::filter);
    assert(names(Seq::empty()) =~= Seq::empty());
    assert(commands(made.take(0)) =~= Seq::empty());
    assert(commands(made.take(0)).filter(remains(on.table)) =~= Seq::empty());
}

/// Everything won with that the start does not cover is in the log once, and
/// nothing else is.
pub(in crate::leader) proof fn theorem_holds_the_selection(on: Taking, log: Seq<Entry>)
    requires
        is_layout(on, log),
        on.arrived == Set::<CommandId>::empty(),
    ensures
        names(log).no_duplicates(),
        forall|c: CommandId| #[trigger]
            names(log).contains(c) <==> !on.table.executed(c) && (on.entries().contains_key(c)
                || on.decision.reproposed@.contains(c)),
{
    let made = choose|made: TakeOver| #[trigger] made.takes(on) && lays_out(on, made.made(), log);
    let all = commands(made.made());
    lemma_kept_once(all, remains(on.table));
    assert forall|c: CommandId| #[trigger]
        names(log).contains(c) <==> !on.table.executed(c) && (on.entries().contains_key(c)
            || on.decision.reproposed@.contains(c)) by {
        lemma_kept(all, remains(on.table), c);
        assert(all.contains(c) <==> on.proposes(c));
    }
}

/// `decided` are entries that the start does not cover, and so is what they
/// were selected with, or the start covers it.
pub open spec fn is_closed(on: Taking, decided: Set<CommandId>) -> bool {
    forall|c: CommandId| #[trigger]
        decided.contains(c) ==> on.entries().contains_key(c) && !on.table.executed(c) && all_before(
            on.table,
            on.entries()[c].deps@,
            decided,
        )
}

/// Nothing that was decided, or that the start covers, waits for a command
/// that is proposed again.
proof fn lemma_waits_for_none(
    on: Taking,
    order: Seq<CommandId>,
    after: Map<CommandId, CommandId>,
    decided: Set<CommandId>,
    i: int,
)
    requires
        is_order(on.entries(), order),
        on.is_after(on.entries().dom(), after),
        on.whole(),
        is_closed(on, decided),
        0 <= i < order.len(),
        decided.contains(order[i]) || on.table.executed(order[i]),
    ensures
        !after.contains_key(order[i]),
    decreases i,
{
    let c = order[i];
    if after.contains_key(c) {
        lemma_in_order(on, order, i);
        assert(on.entries().dom().contains(c));
        let deps = on.entries()[c].deps@;
        assert(comes_after(on, deps, after, Some(after[c])));
        let d = choose|d: CommandId| #[trigger]
            deps.contains(d) && on.brings(after, d) == Some(after[c]);
        assert(on.table.phase_of(d) == on.table.phase_of(d));
        assert(on.table.executed(d) || decided.contains(d));
        if on.entries().contains_key(d) {
            assert(deps.to_set().contains(d));
            assert(needs(on.entries(), c).contains(d));
            assert(order.take(i).to_set().contains(d));
            let j = choose|j: int| 0 <= j < i && order.take(i)[j] == d;
            assert(order[j] == d);
            lemma_waits_for_none(on, order, after, decided, j);
        } else {
            assert(on.held_back(d));
            assert(false);
        }
    }
}

/// What was decided reaches nothing else that is not executed.
proof fn lemma_reaches_the_decided(
    on: Taking,
    decided: Set<CommandId>,
    c: CommandId,
    walk: Seq<CommandId>,
    k: int,
)
    requires
        on.whole(),
        is_closed(on, decided),
        decided.contains(c),
        is_walk(graph(on.entries()), on.entries()[c].deps@, walk),
        !on.table.executed(walk.last()),
        0 <= k < walk.len(),
    ensures
        decided.contains(walk[k]),
    decreases k,
{
    lemma_walks_unexecuted(on, walk, k);
    if k > 0 {
        lemma_reaches_the_decided(on, decided, c, walk, k - 1);
        assert(follows(graph(on.entries()), walk, k));
    }
}

/// What was decided comes first, where that is a set with all that its commands
/// go after: the part of a `grounded` history (`system/invariant.rs`) that
/// nobody in the candidate's majority executed. It stands right after the start,
/// before all else. So a command that some voter could execute has in the log the
/// position at which it is executed there.
///
/// That is less than all that a quorum chose. A fast quorum can choose a command
/// before the one that it depends on, which then stands before it here, decided or
/// not. Nobody can learn the later one as committed before the earlier.
///
/// The premises are those of [`theorem_proposes_in_one_order`]. A majority that
/// can still win meets them, since every decision is an entry with what it
/// comes after. The candidate need not: its log is then of no use to it, and
/// refused by whoever executed another.
pub(in crate::leader) proof fn theorem_decided_comes_first(
    on: Taking,
    order: Seq<CommandId>,
    log: Seq<Entry>,
    decided: Set<CommandId>,
)
    requires
        is_layout(on, log),
        on.arrived == Set::<CommandId>::empty(),
        is_order(on.entries(), order),
        on.whole(),
        on.in_one_order(),
        is_closed(on, decided),
    ensures
        forall|c: CommandId| #[trigger] decided.contains(c) ==> names(log).contains(c),
        forall|i: int, j: int|
            #![trigger names(log)[i], names(log)[j]]
            0 <= i < j < log.len() && decided.contains(names(log)[j]) ==> decided.contains(
                names(log)[i],
            ),
{
    theorem_holds_the_selection(on, log);
    let made = choose|made: TakeOver| #[trigger] made.takes(on) && lays_out(on, made.made(), log);
    let all = commands(made.made());
    let keep = remains(on.table);
    assert forall|c: CommandId| #[trigger] on.held_back(c) implies on.afresh(c) by {
        assert(names(log).contains(c));
        lemma_kept(all, keep, c);
        assert(on.proposes(c));
    }
    assert(on.knows_all());
    let after = choose|after: Map<CommandId, CommandId>| #[trigger] groups(on, after, made);
    let at = made.entries@.len() as int;
    assert forall|i: int, j: int|
        #![trigger names(log)[i], names(log)[j]]
        0 <= i < j < log.len() && decided.contains(names(log)[j]) implies decided.contains(
        names(log)[i],
    ) by {
        let (a, b) = (names(log)[i], names(log)[j]);
        let n = lemma_filtered(all, keep, j);
        assert(names(log).take(j)[i] == a);
        assert(names(log).take(j).contains(a));
        lemma_kept(all.take(n), keep, a);
        let m = all.take(n).index_of(a);
        assert(all[m] == a && all[n] == b);
        assert(made.made()[m].command == a && made.made()[n].command == b);
        // `b` waits for nothing that is proposed again, and so is proposed
        // before all that does.
        assert(on.entries().contains_key(b));
        assert(order.to_set().contains(b));
        let k = choose|k: int| 0 <= k < order.len() && order[k] == b;
        lemma_waits_for_none(on, order, after, decided, k);
        if n >= at {
            assert(made.made()[n] == made.chain@[n - at]);
            assert(!on.is_fresh(made.chain@[n - at]));
            assert(after.contains_key(b));
        }
        assert(made.made()[m] == made.entries@[m]);
        assert(!on.is_fresh(made.entries@[m]));
        assert(!after.contains_key(a));
        if !decided.contains(a) {
            assert(follow_alike(after, a, b));
            assert(on.are_ordered(a, b));
            lemma_entries_in_one_order(on, made, m, n);
            let over = graph(on.entries());
            let walk = choose|walk: Seq<CommandId>| #[trigger]
                is_walk(over, on.entries()[b].deps@, walk) && walk.last() == a;
            lemma_reaches_the_decided(on, decided, b, walk, walk.len() - 1);
        }
    }
}

} // verus!
