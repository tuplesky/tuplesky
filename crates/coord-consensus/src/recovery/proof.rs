//! What a selection's entries are put in order by (task-d138; design
//! Section 4.9).
//!
//! An order places each entry after every dependency of it that is an entry.
//! There is one exactly when no entry waits on itself, through however many
//! others: [`theorem_an_order_unless_a_cycle`].
#![allow(missing_docs)]

pub use coord_types::laws::{lemma_push_to_set, lemma_take_next, lemma_take_push};
use vstd::laws_cmp::{
    obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_partial_cmp_spec_properties,
};
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv, increasing_seq};
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;
use vstd::std_specs::slice::{cmp_le, sorted_by_le};

use super::*;
pub use crate::graph::proof::{increasing, laws};

verus! {

broadcast use laws;

#[verifier::external_type_specification]
pub struct ExSyncEntry(SyncEntry);

#[verifier::external_type_specification]
pub struct ExCountedStore(CountedStore);

#[verifier::external_type_specification]
pub struct ExSyncDecision(SyncDecision);

#[verifier::external_type_specification]
pub struct ExReportEntry(ReportEntry);

#[verifier::external_type_specification]
pub struct ExRecoveryReport(RecoveryReport);

#[verifier::external_type_specification]
pub struct ExRecoveryError(RecoveryError);

#[verifier::external_type_specification]
pub struct ExSelectionRules(SelectionRules);

#[verifier::external_type_specification]
pub struct ExSelectable(Selectable);

#[verifier::external_type_specification]
pub struct ExFastCandidates<'a>(FastCandidates<'a>);

#[verifier::external_type_specification]
pub struct ExCommandRecord(CommandRecord);

#[verifier::external_type_specification]
pub struct ExExecutedFacts(ExecutedFacts);

pub type Entries = Map<CommandId, SyncEntry>;

/// The entries that `command`, an entry, waits on.
pub open spec fn needs(entries: Entries, command: CommandId) -> Set<CommandId> {
    entries[command].deps@.to_set().intersect(entries.dom())
}

/// Every command comes after the entries it waits on.
pub open spec fn each_after(entries: Entries, order: Seq<CommandId>) -> bool {
    forall|i: int|
        0 <= i < order.len() ==> needs(entries, #[trigger] order[i]).subset_of(
            order.take(i).to_set(),
        )
}

/// `order` holds `commands`, each once and after the entries it waits on.
pub open spec fn orders(entries: Entries, commands: Set<CommandId>, order: Seq<CommandId>) -> bool {
    &&& order.no_duplicates()
    &&& order.to_set() == commands
    &&& each_after(entries, order)
}

pub open spec fn is_order(entries: Entries, order: Seq<CommandId>) -> bool {
    orders(entries, entries.dom(), order)
}

/// `command` waits on one of `commands`.
pub open spec fn held_up(entries: Entries, command: CommandId, commands: Set<CommandId>) -> bool {
    exists|d: CommandId| #[trigger] needs(entries, command).contains(d) && commands.contains(d)
}

pub open spec fn has_order(entries: Entries, commands: Set<CommandId>) -> bool {
    exists|order: Seq<CommandId>| orders(entries, commands, order)
}

/// `stuck` is what no order can hold, by identity: each of its commands waits
/// on another of them, and all the other entries have an order.
pub open spec fn is_stuck(entries: Entries, stuck: Seq<CommandId>) -> bool {
    &&& stuck.len() > 0
    &&& increasing(stuck)
    &&& stuck.to_set().subset_of(entries.dom())
    &&& forall|c: CommandId|
        stuck.to_set().contains(c) ==> #[trigger] held_up(entries, c, stuck.to_set())
    &&& has_order(entries, entries.dom().difference(stuck.to_set()))
}

pub open spec fn next_in(cycle: Seq<CommandId>, i: int) -> CommandId {
    if i + 1 < cycle.len() {
        cycle[i + 1]
    } else {
        cycle[0]
    }
}

/// Each entry of `cycle` waits on the next one, and the last on the first.
pub open spec fn is_cycle(entries: Entries, cycle: Seq<CommandId>) -> bool {
    &&& cycle.len() > 0
    &&& forall|i: int|
        0 <= i < cycle.len() ==> entries.contains_key(#[trigger] cycle[i]) && needs(
            entries,
            cycle[i],
        ).contains(next_in(cycle, i))
}

// ---- Reading the entries ----
/// What a walk of a map lists.
pub open spec fn listing<V>(map: Map<CommandId, V>, listed: Seq<(&CommandId, &V)>) -> bool {
    &&& listed.len() == map.dom().len()
    &&& increasing(names(listed))
    &&& names(listed).to_set() == map.dom()
    &&& forall|i: int| 0 <= i < listed.len() ==> map[*(#[trigger] listed[i]).0] == *listed[i].1
}

pub open spec fn names<V>(listed: Seq<(&CommandId, &V)>) -> Seq<CommandId> {
    listed.map_values(|kv: (&CommandId, &V)| *kv.0)
}

pub open spec fn listed_under(dependents: Map<CommandId, Vec<CommandId>>, d: CommandId) -> Seq<
    CommandId,
> {
    if dependents.contains_key(d) {
        dependents[d]@
    } else {
        Seq::empty()
    }
}

/// Each command of `read` is listed once under each entry it waits on, and
/// `c` is under those of `some`.
pub open spec fn lists_and(
    entries: Entries,
    read: Set<CommandId>,
    c: CommandId,
    some: Set<CommandId>,
    dependents: Map<CommandId, Vec<CommandId>>,
) -> bool {
    &&& forall|d: CommandId| (#[trigger] listed_under(dependents, d)).no_duplicates()
    &&& forall|d: CommandId, x: CommandId| #[trigger]
        listed_under(dependents, d).contains(x) <==> {
            ||| read.contains(x) && needs(entries, x).contains(d)
            ||| x == c && some.contains(d)
        }
}

pub open spec fn lists(
    entries: Entries,
    read: Set<CommandId>,
    dependents: Map<CommandId, Vec<CommandId>>,
) -> bool {
    &&& forall|d: CommandId| (#[trigger] listed_under(dependents, d)).no_duplicates()
    &&& forall|d: CommandId, x: CommandId| #[trigger]
        listed_under(dependents, d).contains(x) <==> read.contains(x) && needs(entries, x).contains(
            d,
        )
}

/// The entries of `read` are counted: how many entries each waits on, which
/// wait on none, and which wait on each.
pub open spec fn counted(
    entries: Entries,
    read: Set<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
) -> bool {
    &&& unplaced.dom() == read
    &&& forall|c: CommandId| #[trigger] read.contains(c) ==> unplaced[c] == needs(entries, c).len()
    &&& ready.no_duplicates()
    &&& forall|c: CommandId| #[trigger] ready.contains(c) <==> read.contains(c) && unplaced[c] == 0
    &&& lists(entries, read, dependents)
}

// ---- Placing them ----
pub open spec fn left(entries: Entries, c: CommandId, placed: Set<CommandId>) -> Set<CommandId> {
    needs(entries, c).difference(placed)
}

pub open spec fn pass_of(pass: Map<CommandId, usize>, c: CommandId) -> usize {
    if pass.contains_key(c) {
        pass[c]
    } else {
        1
    }
}

/// The first pass that `c`, which waits on `d` of pass `at`, can go in.
pub open spec fn after(at: usize, d: CommandId, c: CommandId) -> int {
    if d.cmp_spec(&c) is Less {
        at as int
    } else {
        at + 1
    }
}

/// `c` goes in a pass that comes after `d` in it.
pub open spec fn passed(pass: Map<CommandId, usize>, d: CommandId, c: CommandId) -> bool {
    pass.contains_key(c) && after(pass_of(pass, d), d, c) <= pass[c]
}

pub open spec fn passes(
    entries: Entries,
    placed: Seq<CommandId>,
    pass: Map<CommandId, usize>,
) -> bool {
    &&& pass.dom().subset_of(entries.dom())
    &&& placed.to_set().subset_of(pass.dom())
    &&& forall|c: CommandId| #[trigger] pass.contains_key(c) ==> 1 <= pass[c] <= placed.len() + 1
}

/// `placed` is in an order, and the rest is counted with it gone.
pub open spec fn placing(
    entries: Entries,
    placed: Seq<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
    pass: Map<CommandId, usize>,
) -> bool {
    &&& placed.no_duplicates()
    &&& placed.to_set().subset_of(entries.dom())
    &&& each_after(entries, placed)
    &&& unplaced.dom() == entries.dom()
    &&& forall|c: CommandId| #[trigger]
        entries.contains_key(c) ==> unplaced[c] == left(entries, c, placed.to_set()).len()
    &&& ready.no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        ready.contains(c) <==> entries.contains_key(c) && unplaced[c] == 0 && !placed.contains(c)
    &&& listed_still(entries, placed, dependents)
    &&& passes(entries, placed, pass)
    &&& forall|c: CommandId, d: CommandId|
        #![trigger needs(entries, c).contains(d)]
        entries.contains_key(c) && placed.contains(d) && needs(entries, c).contains(d) ==> passed(
            pass,
            d,
            c,
        )
}

/// Each entry not placed still lists what waits on it.
pub open spec fn listed_still(
    entries: Entries,
    placed: Seq<CommandId>,
    dependents: Map<CommandId, Vec<CommandId>>,
) -> bool {
    &&& forall|d: CommandId|
        !placed.contains(d) ==> (#[trigger] listed_under(dependents, d)).no_duplicates()
    &&& forall|d: CommandId, x: CommandId|
        !placed.contains(d) ==> (#[trigger] listed_under(dependents, d).contains(x)
            <==> entries.contains_key(x) && needs(entries, x).contains(d))
}

/// [`placing`], where `d` was placed after `before`, and only `some` of what
/// waits on it has been told.
pub open spec fn placing_one(
    entries: Entries,
    before: Seq<CommandId>,
    d: CommandId,
    some: Set<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
    pass: Map<CommandId, usize>,
) -> bool {
    let placed = before.push(d);
    &&& placed.no_duplicates()
    &&& placed.to_set().subset_of(entries.dom())
    &&& each_after(entries, placed)
    &&& unplaced.dom() == entries.dom()
    &&& forall|c: CommandId| #[trigger]
        entries.contains_key(c) ==> unplaced[c] == left(
            entries,
            c,
            if some.contains(c) {
                placed.to_set()
            } else {
                before.to_set()
            },
        ).len()
    &&& ready.no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        ready.contains(c) <==> entries.contains_key(c) && unplaced[c] == 0 && !placed.contains(c)
    &&& listed_still(entries, placed, dependents)
    &&& passes(entries, placed, pass)
    &&& forall|c: CommandId, x: CommandId|
        #![trigger needs(entries, c).contains(x)]
        entries.contains_key(c) && needs(entries, c).contains(x) && (before.contains(x) || x == d
            && some.contains(c)) ==> passed(pass, x, c)
}

// ---- Lemmas ----
/// What `iter` says of a map.
pub proof fn lemma_listing<V>(map: Map<CommandId, V>, listed: Seq<(&CommandId, &V)>)
    requires
        listed.len() == map.dom().len(),
        forall|i: int|
            0 <= i < listed.len() ==> map.contains_key(*(#[trigger] listed[i]).0)
                && map[*listed[i].0] == *listed[i].1,
        forall|c: CommandId| #[trigger] map.contains_key(c) ==> listed.contains((&c, &map[c])),
        increasing_seq(listed.map_values(|kv: (&CommandId, &V)| *kv.0)),
    ensures
        listing(map, listed),
{
    let order = names(listed);
    assert(order =~= listed.map_values(|kv: (&CommandId, &V)| *kv.0));
    assert(obeys_cmp::<CommandId>());
    assert(increasing(order));
    assert forall|c: CommandId|
        order.to_set().contains(c) <==> #[trigger] map.dom().contains(c) by {
        if order.contains(c) {
            let i = choose|i: int| 0 <= i < order.len() && order[i] == c;
            assert(map.contains_key(*listed[i].0));
        }
        if map.contains_key(c) {
            let i = choose|i: int| 0 <= i < listed.len() && listed[i] == (&c, &map[c]);
            assert(order[i] == c);
        }
    }
    assert(order.to_set() =~= map.dom());
}

pub proof fn lemma_increasing(order: Seq<CommandId>)
    requires
        increasing(order),
    ensures
        order.no_duplicates(),
{
    assert(obeys_cmp_concrete_eq::<CommandId>());
    reveal(obeys_cmp_ord);
    assert forall|i: int, j: int| 0 <= i < j < order.len() implies order[i] != order[j] by {
        assert(order[i].cmp_spec(&order[j]) is Less);
    }
}

/// The next entry read.
pub proof fn lemma_named_next<V>(map: Map<CommandId, V>, listed: Seq<(&CommandId, &V)>, i: int)
    requires
        listing(map, listed),
        0 <= i < listed.len(),
    ensures
        ({
            let read = names(listed.take(i)).to_set();
            let c = *listed[i].0;
            &&& map.contains_key(c)
            &&& map[c] == *listed[i].1
            &&& !read.contains(c)
            &&& names(listed.take(i + 1)).to_set() == read.insert(c)
            &&& i + 1 == listed.len() ==> names(listed.take(i + 1)).to_set() == map.dom()
        }),
{
    let all = names(listed);
    lemma_increasing(all);
    assert(names(listed.take(i)) =~= all.take(i));
    assert(names(listed.take(i + 1)) =~= all.take(i + 1));
    assert(all[i] == *listed[i].0);
    assert(all.to_set().contains(all[i]));
    lemma_take_next(all, i);
}

/// No entry is read yet.
pub proof fn lemma_nothing_read(entries: Entries, listed: Seq<(&CommandId, &SyncEntry)>)
    requires
        listing(entries, listed),
    ensures
        counted(entries, names(listed.take(0)).to_set(), Map::empty(), Map::empty(), Seq::empty()),
        listed.len() == 0 ==> names(listed.take(0)).to_set() == entries.dom(),
{
    let read = names(listed.take(0)).to_set();
    assert(names(listed.take(0)) =~= Seq::empty());
    assert(read =~= Set::empty());
    assert(Map::<CommandId, usize>::empty().dom() =~= read);
    if listed.len() == 0 {
        assert(listed.take(0) =~= listed);
    }
}

pub proof fn lemma_no_duplicates_len(s: Seq<CommandId>)
    requires
        s.no_duplicates(),
    ensures
        s.to_set().len() == s.len(),
{
    s.unique_seq_to_set();
}

pub proof fn lemma_push_fresh(s: Seq<CommandId>, c: CommandId)
    requires
        s.no_duplicates(),
        !s.contains(c),
    ensures
        s.push(c).no_duplicates(),
        forall|x: CommandId| #[trigger] s.push(c).contains(x) <==> s.contains(x) || x == c,
{
    lemma_push_contains(s, c);
}

pub proof fn lemma_push_contains<T>(s: Seq<T>, c: T)
    ensures
        forall|x: T| #[trigger] s.push(c).contains(x) <==> s.contains(x) || x == c,
{
    lemma_push_to_set(s, c);
    assert forall|x: T| #[trigger] s.push(c).contains(x) <==> s.contains(x) || x == c by {
        assert(s.push(c).to_set().contains(x) <==> s.to_set().insert(c).contains(x));
    }
}

pub proof fn lemma_listed_one_more(
    entries: Entries,
    read: Set<CommandId>,
    c: CommandId,
    some: Set<CommandId>,
    d: CommandId,
    before: Map<CommandId, Vec<CommandId>>,
    dependents: Map<CommandId, Vec<CommandId>>,
)
    requires
        lists_and(entries, read, c, some, before),
        !read.contains(c),
        !some.contains(d),
        listed_under(dependents, d) == listed_under(before, d).push(c),
        forall|x: CommandId|
            x != d ==> #[trigger] listed_under(dependents, x) == listed_under(before, x),
    ensures
        lists_and(entries, read, c, some.insert(d), dependents),
{
    assert(!listed_under(before, d).contains(c));
    lemma_push_fresh(listed_under(before, d), c);
}

/// `c` is counted once it is under every entry it waits on.
pub proof fn lemma_one_more_counted(
    entries: Entries,
    read: Set<CommandId>,
    c: CommandId,
    count: usize,
    unplaced: Map<CommandId, usize>,
    before: Map<CommandId, Vec<CommandId>>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
)
    requires
        counted(entries, read, unplaced, before, ready),
        !read.contains(c),
        count == needs(entries, c).len(),
        lists_and(entries, read, c, needs(entries, c), dependents),
    ensures
        counted(
            entries,
            read.insert(c),
            unplaced.insert(c, count),
            dependents,
            if count == 0 {
                ready.push(c)
            } else {
                ready
            },
        ),
{
    assert(!ready.contains(c));
    lemma_push_fresh(ready, c);
    assert(unplaced.insert(c, count).dom() =~= read.insert(c));
}

pub proof fn lemma_nothing_placed(
    entries: Entries,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
)
    requires
        counted(entries, entries.dom(), unplaced, dependents, ready),
    ensures
        placing(entries, Seq::empty(), unplaced, dependents, ready, Map::empty()),
{
    let placed = Seq::<CommandId>::empty();
    assert(placed.to_set() =~= Set::empty());
    assert forall|c: CommandId| #[trigger] entries.contains_key(c) implies unplaced[c] == left(
        entries,
        c,
        placed.to_set(),
    ).len() by {
        assert(left(entries, c, placed.to_set()) =~= needs(entries, c));
    }
}

/// An entry that waits on nothing unplaced goes next.
pub proof fn lemma_place(
    entries: Entries,
    before: Seq<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
    pass: Map<CommandId, usize>,
)
    requires
        placing(entries, before, unplaced, dependents, ready, pass),
        ready.len() > 0,
    ensures
        ({
            let d = ready.last();
            let at = pass_of(pass, d);
            &&& before.len() < entries.dom().len()
            &&& 1 <= at <= before.len() + 1
            &&& !before.contains(d)
            &&& listed_under(dependents, d).no_duplicates()
            &&& forall|c: CommandId| #[trigger]
                listed_under(dependents, d).contains(c) <==> entries.contains_key(c) && needs(
                    entries,
                    c,
                ).contains(d)
            &&& placing_one(
                entries,
                before,
                d,
                Set::empty(),
                unplaced,
                dependents.remove(d),
                ready.drop_last(),
                pass.insert(d, at),
            )
        }),
{
    let d = ready.last();
    let at = pass_of(pass, d);
    let placed = before.push(d);
    let rest = ready.drop_last();
    let now = pass.insert(d, at);
    assert(ready.contains(d));
    lemma_push_fresh(before, d);
    lemma_push_to_set(before, d);
    lemma_no_duplicates_len(before);
    lemma_no_duplicates_len(placed);
    vstd::set_lib::lemma_len_subset(placed.to_set(), entries.dom());
    assert(left(entries, d, before.to_set()).len() == 0);
    assert(left(entries, d, before.to_set()) =~= Set::empty());
    assert(each_after(entries, placed)) by {
        assert forall|i: int| 0 <= i < placed.len() implies needs(
            entries,
            #[trigger] placed[i],
        ).subset_of(placed.take(i).to_set()) by {
            assert(placed.take(i) =~= before.take(i));
            if i == before.len() {
                assert(before.take(i) =~= before);
                assert forall|x: CommandId| #[trigger]
                    needs(entries, d).contains(x) implies before.to_set().contains(x) by {
                    assert(!left(entries, d, before.to_set()).contains(x));
                }
            } else {
                assert(before[i] == placed[i]);
            }
        }
    }
    assert forall|c: CommandId| #[trigger]
        rest.contains(c) <==> entries.contains_key(c) && unplaced[c] == 0 && !placed.contains(
            c,
        ) by {
        assert(ready =~= rest.push(d));
        lemma_push_contains(rest, d);
        assert(ready.contains(c) <==> rest.contains(c) || c == d);
        if rest.contains(d) {
            let i = choose|i: int| 0 <= i < rest.len() && rest[i] == d;
            assert(ready[i] == ready[ready.len() - 1]);
        }
    }
    assert forall|x: CommandId| !placed.contains(x) implies #[trigger] listed_under(
        dependents.remove(d),
        x,
    ) == listed_under(dependents, x) by {
        assert(x != d);
    }
    assert forall|c: CommandId, x: CommandId|
        #![trigger needs(entries, c).contains(x)]
        entries.contains_key(c) && needs(entries, c).contains(x) && before.contains(
            x,
        ) implies passed(now, x, c) by {
        assert(passed(pass, x, c));
        assert(x != d);
    }
}

/// An entry still to be told that `d` is placed is not placed itself.
pub proof fn lemma_one_left(
    entries: Entries,
    before: Seq<CommandId>,
    d: CommandId,
    some: Set<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
    pass: Map<CommandId, usize>,
    c: CommandId,
)
    requires
        placing_one(entries, before, d, some, unplaced, dependents, ready, pass),
        entries.contains_key(c),
        needs(entries, c).contains(d),
        !some.contains(c),
    ensures
        !before.push(d).contains(c),
        before.len() + 1 < entries.dom().len(),
        unplaced.contains_key(c),
        unplaced[c] >= 1,
        !ready.contains(c),
        unplaced[c] - 1 == left(entries, c, before.push(d).to_set()).len(),
{
    let placed = before.push(d);
    lemma_push_fresh_of(before, d);
    if placed.contains(c) {
        let i = choose|i: int| 0 <= i < placed.len() && placed[i] == c;
        assert(needs(entries, placed[i]).subset_of(placed.take(i).to_set()));
        assert(placed.take(i).to_set().contains(d));
        let j = choose|j: int| 0 <= j < i && placed.take(i)[j] == d;
        assert(placed[j] == placed[placed.len() - 1]);
    }
    lemma_no_duplicates_len(placed);
    let more = placed.to_set().insert(c);
    vstd::set_lib::lemma_len_subset(more, entries.dom());
    let was = left(entries, c, before.to_set());
    lemma_push_to_set(before, d);
    assert(was.contains(d));
    assert(left(entries, c, placed.to_set()) =~= was.remove(d));
}

pub proof fn lemma_push_fresh_of(before: Seq<CommandId>, d: CommandId)
    requires
        before.push(d).no_duplicates(),
    ensures
        before.no_duplicates(),
        !before.contains(d),
        forall|x: CommandId| #[trigger]
            before.push(d).contains(x) <==> before.contains(x) || x == d,
{
    let placed = before.push(d);
    assert forall|i: int, j: int| 0 <= i < j < before.len() implies before[i] != before[j] by {
        assert(placed[i] != placed[j]);
    }
    if before.contains(d) {
        let i = choose|i: int| 0 <= i < before.len() && before[i] == d;
        assert(placed[i] == placed[before.len() as int]);
    }
    lemma_push_contains(before, d);
}

pub proof fn lemma_one_told(
    entries: Entries,
    before: Seq<CommandId>,
    d: CommandId,
    some: Set<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
    pass: Map<CommandId, usize>,
    c: CommandId,
    fewer: usize,
    more: Seq<CommandId>,
    p: usize,
)
    requires
        placing_one(entries, before, d, some, unplaced, dependents, ready, pass),
        entries.contains_key(c),
        needs(entries, c).contains(d),
        !some.contains(c),
        fewer == unplaced[c] - 1,
        more == if fewer == 0 {
            ready.push(c)
        } else {
            ready
        },
        p >= after(pass_of(pass, d), d, c),
        p >= pass_of(pass, c),
        p <= before.len() + 2,
    ensures
        placing_one(
            entries,
            before,
            d,
            some.insert(c),
            unplaced.insert(c, fewer),
            dependents,
            more,
            pass.insert(c, p),
        ),
{
    let placed = before.push(d);
    let now = pass.insert(c, p);
    lemma_one_left(entries, before, d, some, unplaced, dependents, ready, pass, c);
    lemma_push_fresh(ready, c);
    lemma_push_fresh_of(before, d);
    assert(unplaced.insert(c, fewer).dom() =~= entries.dom());
    assert forall|e: CommandId, x: CommandId|
        #![trigger needs(entries, e).contains(x)]
        entries.contains_key(e) && needs(entries, e).contains(x) && (before.contains(x) || x == d
            && some.insert(c).contains(e)) implies passed(now, x, e) by {
        assert(placed.contains(x));
        assert(x != c);
        if x != d || e != c {
            assert(passed(pass, x, e));
        }
    }
}

pub proof fn lemma_all_told(
    entries: Entries,
    before: Seq<CommandId>,
    d: CommandId,
    told: Set<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    ready: Seq<CommandId>,
    pass: Map<CommandId, usize>,
)
    requires
        placing_one(entries, before, d, told, unplaced, dependents, ready, pass),
        forall|c: CommandId| #[trigger]
            told.contains(c) <==> entries.contains_key(c) && needs(entries, c).contains(d),
    ensures
        placing(entries, before.push(d), unplaced, dependents, ready, pass),
{
    let placed = before.push(d);
    lemma_push_contains(before, d);
    lemma_push_to_set(before, d);
    assert forall|c: CommandId| #[trigger] entries.contains_key(c) implies unplaced[c] == left(
        entries,
        c,
        placed.to_set(),
    ).len() by {
        if !told.contains(c) {
            assert(left(entries, c, placed.to_set()) =~= left(entries, c, before.to_set()));
        }
    }
}

/// The entries of the first `i` listed that still wait on something.
pub open spec fn still_unplaced(
    unplaced: Map<CommandId, usize>,
    names: Seq<CommandId>,
    i: int,
    stuck: Seq<CommandId>,
) -> bool {
    &&& increasing(stuck)
    &&& forall|c: CommandId| #[trigger]
        stuck.contains(c) <==> names.take(i).contains(c) && unplaced[c] > 0
}

pub proof fn lemma_one_more_stuck(
    unplaced: Map<CommandId, usize>,
    names: Seq<CommandId>,
    i: int,
    stuck: Seq<CommandId>,
)
    requires
        increasing(names),
        0 <= i < names.len(),
        still_unplaced(unplaced, names, i, stuck),
    ensures
        still_unplaced(
            unplaced,
            names,
            i + 1,
            if unplaced[names[i]] > 0 {
                stuck.push(names[i])
            } else {
                stuck
            },
        ),
        i + 1 == names.len() ==> names.take(i + 1) == names,
{
    let c = names[i];
    assert(names.take(i + 1) =~= names.take(i).push(c));
    lemma_push_contains(names.take(i), c);
    lemma_push_contains(stuck, c);
    let more = stuck.push(c);
    assert forall|a: int, b: int|
        #![trigger more[a], more[b]]
        0 <= a < b < more.len() implies more[a].cmp_spec(&more[b]) is Less by {
        if b == stuck.len() {
            assert(stuck.contains(stuck[a]));
            let k = choose|k: int| 0 <= k < i && names.take(i)[k] == stuck[a];
            assert(names[k].cmp_spec(&names[i]) is Less);
        } else {
            assert(more[a] == stuck[a] && more[b] == stuck[b]);
        }
    }
}

pub proof fn lemma_stuck(
    entries: Entries,
    placed: Seq<CommandId>,
    unplaced: Map<CommandId, usize>,
    dependents: Map<CommandId, Vec<CommandId>>,
    pass: Map<CommandId, usize>,
    stuck: Seq<CommandId>,
)
    requires
        placing(entries, placed, unplaced, dependents, Seq::empty(), pass),
        increasing(stuck),
        forall|c: CommandId| #[trigger]
            stuck.contains(c) <==> entries.contains_key(c) && unplaced[c] > 0,
    ensures
        stuck.len() > 0 ==> is_stuck(entries, stuck),
        stuck.len() == 0 ==> orders(entries, entries.dom(), placed),
{
    let none = Seq::<CommandId>::empty();
    assert forall|c: CommandId| #[trigger] entries.contains_key(c) implies (stuck.contains(c)
        <==> !placed.contains(c)) by {
        assert(!none.contains(c));
        if placed.contains(c) {
            let i = choose|i: int| 0 <= i < placed.len() && placed[i] == c;
            assert(needs(entries, placed[i]).subset_of(placed.take(i).to_set()));
            assert(left(entries, c, placed.to_set()) =~= Set::empty()) by {
                assert forall|x: CommandId| #[trigger]
                    needs(entries, c).contains(x) implies placed.to_set().contains(x) by {
                    assert(placed.take(i).to_set().contains(x));
                    let j = choose|j: int| 0 <= j < i && placed.take(i)[j] == x;
                    assert(placed[j] == x);
                }
            }
        }
    }
    assert(placed.to_set() =~= entries.dom().difference(stuck.to_set()));
    assert(orders(entries, entries.dom().difference(stuck.to_set()), placed));
    if stuck.len() == 0 {
        assert(entries.dom().difference(stuck.to_set()) =~= entries.dom());
    }
    assert forall|c: CommandId| stuck.to_set().contains(c) implies #[trigger] held_up(
        entries,
        c,
        stuck.to_set(),
    ) by {
        assert(stuck.contains(c));
        assert(entries.contains_key(c));
        let rest = left(entries, c, placed.to_set());
        assert(rest.len() > 0);
        let x = rest.choose();
        assert(rest.contains(x)) by {
            if rest =~= Set::empty() {
            }
        }
        assert(needs(entries, c).contains(x));
        assert(entries.contains_key(x));
        assert(stuck.contains(x));
    }
}

/// What a walk of the passes collects.
pub open spec fn collected(pass: Map<CommandId, usize>, order: Seq<(usize, CommandId)>) -> bool {
    &&& order.no_duplicates()
    &&& forall|p: usize, c: CommandId| #[trigger]
        order.contains((p, c)) <==> pass.contains_key(c) && pass[c] == p
}

pub open spec fn commands_of(order: Seq<(usize, CommandId)>) -> Seq<CommandId> {
    order.map_values(|pc: (usize, CommandId)| pc.1)
}

pub proof fn lemma_collected(
    pass: Map<CommandId, usize>,
    listed: Seq<(&CommandId, &usize)>,
    order: Seq<(usize, CommandId)>,
)
    requires
        listing(pass, listed),
        order == listed.map_values(|cp: (&CommandId, &usize)| (*cp.1, *cp.0)),
    ensures
        collected(pass, order),
{
    let all = names(listed);
    lemma_increasing(all);
    assert forall|i: int, j: int| 0 <= i < j < order.len() implies order[i] != order[j] by {
        assert(all[i] != all[j]);
    }
    assert forall|p: usize, c: CommandId| #[trigger]
        order.contains((p, c)) <==> pass.contains_key(c) && pass[c] == p by {
        if order.contains((p, c)) {
            let i = choose|i: int| 0 <= i < order.len() && order[i] == (p, c);
            assert(all[i] == c);
            assert(all.to_set().contains(c));
            assert(pass[*listed[i].0] == *listed[i].1);
        }
        if pass.contains_key(c) && pass[c] == p {
            assert(all.to_set().contains(c));
            let i = choose|i: int| 0 <= i < all.len() && all[i] == c;
            assert(pass[*listed[i].0] == *listed[i].1);
            assert(order[i] == (p, c));
        }
    }
}

/// Pass after pass, and by identity in each, is an order.
pub proof fn lemma_sorted_is_order(
    entries: Entries,
    placed: Seq<CommandId>,
    pass: Map<CommandId, usize>,
    collected_in: Seq<(usize, CommandId)>,
    order: Seq<(usize, CommandId)>,
)
    requires
        orders(entries, entries.dom(), placed),
        passes(entries, placed, pass),
        forall|c: CommandId, d: CommandId|
            #![trigger needs(entries, c).contains(d)]
            entries.contains_key(c) && placed.contains(d) && needs(entries, c).contains(d)
                ==> passed(pass, d, c),
        collected(pass, collected_in),
        order.to_multiset() == collected_in.to_multiset(),
        sorted_by_le(order, |a: (usize, CommandId), b: (usize, CommandId)| cmp_le(a, b)),
    ensures
        is_order(entries, commands_of(order)),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;

    let all = commands_of(order);
    collected_in.lemma_multiset_has_no_duplicates();
    order.lemma_multiset_has_no_duplicates_conv();
    assert(pass.dom() =~= entries.dom()) by {
        assert(placed.to_set() == entries.dom());
    }
    assert forall|p: usize, c: CommandId| #[trigger]
        order.contains((p, c)) <==> pass.contains_key(c) && pass[c] == p by {
        order.to_multiset_ensures();
        collected_in.to_multiset_ensures();
        assert(order.contains((p, c)) <==> order.to_multiset().count((p, c)) > 0);
        assert(collected_in.contains((p, c)) <==> collected_in.to_multiset().count((p, c)) > 0);
    }
    assert forall|i: int| 0 <= i < order.len() implies pass.contains_key(#[trigger] all[i])
        && pass[all[i]] == order[i].0 by {
        assert(order.contains((order[i].0, order[i].1)));
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies all[i] != all[j] by {
        assert(pass[all[i]] == order[i].0 && pass[all[j]] == order[j].0);
        assert(order[i] != order[j]);
    }
    assert forall|c: CommandId| #[trigger] pass.contains_key(c) implies all.contains(c) by {
        assert(order.contains((pass[c], c)));
        let i = choose|i: int| 0 <= i < order.len() && order[i] == (pass[c], c);
        assert(all[i] == c);
    }
    assert(all.to_set() =~= entries.dom());
    assert(obeys_cmp::<CommandId>());
    assert(obeys_cmp_concrete_eq::<CommandId>());
    reveal(obeys_cmp_ord);
    reveal(obeys_partial_cmp_spec_properties);
    assert forall|i: int| 0 <= i < all.len() implies needs(entries, #[trigger] all[i]).subset_of(
        all.take(i).to_set(),
    ) by {
        let c = all[i];
        assert forall|d: CommandId| #[trigger] needs(entries, c).contains(d) implies all.take(
            i,
        ).to_set().contains(d) by {
            assert(pass.contains_key(d));
            assert(placed.to_set().contains(d));
            assert(passed(pass, d, c));
            let j = choose|j: int| 0 <= j < all.len() && all[j] == d;
            assert(pass[all[j]] == order[j].0 && pass[all[i]] == order[i].0);
            if j >= i {
                if j > i {
                    assert(cmp_le(order[i], order[j]));
                }
                assert(c.cmp_spec(&d) is Greater <==> d.cmp_spec(&c) is Less);
                assert(false);
            }
            assert(all.take(i)[j] == d);
        }
    }
}

// ---- Theorems ----
/// Nothing in an order waits on itself, through however many others.
proof fn lemma_no_cycle_in_an_order(entries: Entries, order: Seq<CommandId>, cycle: Seq<CommandId>)
    requires
        is_order(entries, order),
        is_cycle(entries, cycle),
    ensures
        false,
{
    // The place of each command of the cycle, which only goes down along it.
    assert forall|i: int| 0 <= i < cycle.len() implies order.contains(#[trigger] cycle[i]) by {
        assert(entries.dom().contains(cycle[i]));
        assert(order.to_set().contains(cycle[i]));
    }
    lemma_down_a_cycle(entries, order, cycle, cycle.len() - 1);
    let last = cycle.len() - 1;
    lemma_a_step_down(entries, order, cycle[last], cycle[0]);
    assert(next_in(cycle, last) == cycle[0]);
}

proof fn lemma_a_step_down(entries: Entries, order: Seq<CommandId>, c: CommandId, d: CommandId)
    requires
        is_order(entries, order),
        order.contains(c),
        needs(entries, c).contains(d),
    ensures
        order.contains(d),
        order.index_of(d) < order.index_of(c),
{
    let i = order.index_of(c);
    assert(order[i] == c);
    assert(order.take(i).to_set().contains(d));
    let j = choose|j: int| 0 <= j < i && order.take(i)[j] == d;
    assert(order[j] == d);
    assert(order[order.index_of(d)] == d);
}

proof fn lemma_down_a_cycle(entries: Entries, order: Seq<CommandId>, cycle: Seq<CommandId>, n: int)
    requires
        is_order(entries, order),
        is_cycle(entries, cycle),
        0 <= n < cycle.len(),
        order.contains(cycle[0]),
    ensures
        order.contains(cycle[n]),
        order.index_of(cycle[n]) <= order.index_of(cycle[0]),
    decreases n,
{
    if n > 0 {
        lemma_down_a_cycle(entries, order, cycle, n - 1);
        assert(next_in(cycle, n - 1) == cycle[n]);
        assert(needs(entries, cycle[n - 1]).contains(next_in(cycle, n - 1)));
        lemma_a_step_down(entries, order, cycle[n - 1], cycle[n]);
    }
}

/// `n` steps from `c`, each to an entry of `stuck` that the last waits on.
spec fn walk(entries: Entries, stuck: Set<CommandId>, c: CommandId, n: nat) -> Seq<CommandId>
    decreases n,
{
    if n == 0 {
        seq![c]
    } else {
        let before = walk(entries, stuck, c, (n - 1) as nat);
        before.push(
            choose|d: CommandId| #[trigger]
                needs(entries, before.last()).contains(d) && stuck.contains(d),
        )
    }
}

proof fn lemma_walk(entries: Entries, stuck: Set<CommandId>, c: CommandId, n: nat)
    requires
        stuck.contains(c),
        forall|x: CommandId| stuck.contains(x) ==> #[trigger] held_up(entries, x, stuck),
    ensures
        ({
            let steps = walk(entries, stuck, c, n);
            &&& steps.len() == n + 1
            &&& forall|i: int| 0 <= i <= n ==> stuck.contains(#[trigger] steps[i])
            &&& forall|i: int, j: int|
                0 <= i < n && j == i + 1 ==> needs(entries, #[trigger] steps[i]).contains(
                    #[trigger] steps[j],
                )
        }),
    decreases n,
{
    if n > 0 {
        lemma_walk(entries, stuck, c, (n - 1) as nat);
        let before = walk(entries, stuck, c, (n - 1) as nat);
        assert(stuck.contains(before[n - 1]));
        assert(held_up(entries, before.last(), stuck));
    }
}

/// Whatever holds itself up holds a cycle.
proof fn lemma_a_cycle_in(entries: Entries, stuck: Set<CommandId>, c: CommandId) -> (cycle: Seq<
    CommandId,
>)
    requires
        stuck.contains(c),
        stuck.subset_of(entries.dom()),
        forall|x: CommandId| stuck.contains(x) ==> #[trigger] held_up(entries, x, stuck),
    ensures
        is_cycle(entries, cycle),
        cycle.to_set().subset_of(stuck),
{
    let n = stuck.len();
    let steps = walk(entries, stuck, c, n);
    lemma_walk(entries, stuck, c, n);
    if steps.no_duplicates() {
        lemma_no_duplicates_len(steps);
        assert(steps.to_set().subset_of(stuck));
        vstd::set_lib::lemma_len_subset(steps.to_set(), stuck);
    }
    let (i, j) = choose|i: int, j: int|
        0 <= i < j < steps.len() && #[trigger] steps[i] == #[trigger] steps[j];
    let cycle = steps.subrange(i, j);
    assert forall|k: int| 0 <= k < cycle.len() implies entries.contains_key(#[trigger] cycle[k])
        && needs(entries, cycle[k]).contains(next_in(cycle, k)) by {
        assert(stuck.contains(steps[i + k]));
        assert(needs(entries, steps[i + k]).contains(steps[i + k + 1]));
    }
    cycle
}

/// A selection's entries have an order unless some of them wait on each other
/// in a cycle, and then no order holds any command that is stuck (S4).
pub proof fn theorem_an_order_unless_a_cycle(
    entries: Entries,
    order: Seq<CommandId>,
    stuck: Seq<CommandId>,
)
    ensures
        is_order(entries, order) ==> !exists|cycle: Seq<CommandId>| is_cycle(entries, cycle),
        is_stuck(entries, stuck) ==> exists|cycle: Seq<CommandId>|
            is_cycle(entries, cycle) && #[trigger] cycle.to_set().subset_of(stuck.to_set()),
{
    if is_order(entries, order) {
        assert forall|cycle: Seq<CommandId>| !is_cycle(entries, cycle) by {
            if is_cycle(entries, cycle) {
                lemma_no_cycle_in_an_order(entries, order, cycle);
            }
        }
    }
    if is_stuck(entries, stuck) {
        assert(stuck.to_set().contains(stuck[0]));
        let cycle = lemma_a_cycle_in(entries, stuck.to_set(), stuck[0]);
        assert(cycle.to_set().subset_of(stuck.to_set()));
    }
}

} // verus!
