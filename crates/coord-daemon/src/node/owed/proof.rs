//! That nothing a group led to goes out before the group is where it has to
//! be (task-d140; S7 and S8 of TIP-0002).
#![allow(missing_docs)]

use coord_types::ids::ExecutionPosition;
use vstd::prelude::*;

use super::*;

verus! {

/// What one or more groups led to, under the position they wait for.
pub type Entry<E> = (u64, Seq<E>);

pub ghost struct Ledger<E> {
    pub results: Seq<Entry<E>>,
    pub rest: Seq<Entry<E>>,
}

pub open spec fn entries_of<E>(entries: Seq<(ExecutionPosition, Vec<E>)>) -> Seq<Entry<E>> {
    entries.map_values(|entry: (ExecutionPosition, Vec<E>)| (entry.0@, entry.1@))
}

impl<E> View for Owed<E> {
    type V = Ledger<E>;

    open(in crate::node::owed) spec fn view(&self) -> Ledger<E> {
        Ledger { results: entries_of(self.results@), rest: entries_of(self.rest@) }
    }
}

/// `effects`, each with the position it waits for.
pub open spec fn under<E>(position: u64, effects: Seq<E>) -> Seq<(u64, E)> {
    effects.map_values(|effect: E| (position, effect))
}

pub open spec fn effects<E>(listed: Seq<(u64, E)>) -> Seq<E> {
    listed.map_values(|one: (u64, E)| one.1)
}

/// All of `entries`.
pub open spec fn listed<E>(entries: Seq<Entry<E>>) -> Seq<(u64, E)>
    decreases entries.len(),
{
    if entries.len() == 0 {
        Seq::empty()
    } else {
        under(entries[0].0, entries[0].1) + listed(entries.skip(1))
    }
}

/// What of `entries` goes out at `through`.
pub open spec fn gone<E>(entries: Seq<Entry<E>>, through: u64) -> Seq<(u64, E)>
    decreases entries.len(),
{
    if entries.len() == 0 || entries[0].0 > through {
        Seq::empty()
    } else {
        under(entries[0].0, entries[0].1) + gone(entries.skip(1), through)
    }
}

/// What of `entries` stays at `through`.
pub open spec fn left<E>(entries: Seq<Entry<E>>, through: u64) -> Seq<Entry<E>>
    decreases entries.len(),
{
    if entries.len() == 0 || entries[0].0 > through {
        entries
    } else {
        left(entries.skip(1), through)
    }
}

/// `entries` with `effects` added to the last of them.
pub open spec fn joined<E>(entries: Seq<Entry<E>>, effects: Seq<E>) -> Seq<Entry<E>> {
    entries.update(entries.len() - 1, (entries.last().0, entries.last().1 + effects))
}

impl<E> Ledger<E> {
    pub open spec fn empty() -> Ledger<E> {
        Ledger { results: Seq::empty(), rest: Seq::empty() }
    }

    pub open spec fn hands_off(self, position: u64, results: Seq<E>, rest: Seq<E>) -> Ledger<E> {
        Ledger {
            results: self.results.push((position, results)),
            rest: self.rest.push((position, rest)),
        }
    }

    /// The results of the last group are held still.
    pub open spec fn last_waits(self) -> bool {
        self.results.len() > 0 && self.results.last().0 == self.rest.last().0
    }

    pub open spec fn follows(self, results: Seq<E>, rest: Seq<E>) -> Ledger<E> {
        Ledger {
            results: if self.last_waits() {
                joined(self.results, results)
            } else {
                self.results
            },
            rest: joined(self.rest, rest),
        }
    }
}

pub proof fn lemma_effects<E>(position: u64, some: Seq<E>, more: Seq<(u64, E)>)
    ensures
        effects(under(position, some) + more) == some + effects(more),
{
    assert(effects(under(position, some) + more) =~= some + effects(more));
}

// ---- Over time ----
/// What a node holds and what it let out, each effect with the position of the
/// group it came from.
pub ghost struct Told<E> {
    pub owed: Ledger<E>,
    /// Results, and everything else, as they went out.
    pub results: Seq<(u64, E)>,
    pub rest: Seq<(u64, E)>,
    /// All that groups led to, as they closed.
    pub all_results: Seq<(u64, E)>,
    pub all_rest: Seq<(u64, E)>,
    /// How far the groups were said to be in the journal, and committed.
    pub journaled: Option<u64>,
    pub committed: Option<u64>,
}

pub ghost enum Move<E> {
    HandOff { position: u64, results: Seq<E>, rest: Seq<E> },
    Follow { results: Seq<E>, rest: Seq<E> },
    Journaled(u64),
    /// The projection has committed through here. A committed group is in the
    /// journal.
    Committed(u64),
}

pub open spec fn at_most(position: u64, through: Option<u64>) -> bool {
    match through {
        Some(through) => position <= through,
        None => false,
    }
}

pub open spec fn further(seen: Option<u64>, through: u64) -> Option<u64> {
    if at_most(through, seen) {
        seen
    } else {
        Some(through)
    }
}

impl<E> Told<E> {
    pub open spec fn begins() -> Told<E> {
        Told {
            owed: Ledger::empty(),
            results: Seq::empty(),
            rest: Seq::empty(),
            all_results: Seq::empty(),
            all_rest: Seq::empty(),
            journaled: None,
            committed: None,
        }
    }

    pub open spec fn may(self, m: Move<E>) -> bool {
        m is Follow ==> self.owed.rest.len() > 0
    }

    pub open spec fn moved(self, m: Move<E>) -> Told<E> {
        match m {
            Move::HandOff { position, results, rest } => Told {
                owed: self.owed.hands_off(position, results, rest),
                all_results: self.all_results + under(position, results),
                all_rest: self.all_rest + under(position, rest),
                ..self
            },
            Move::Follow { results, rest } => {
                let position = self.owed.rest.last().0;
                Told {
                    owed: self.owed.follows(results, rest),
                    results: if self.owed.last_waits() {
                        self.results
                    } else {
                        self.results + under(position, results)
                    },
                    all_results: self.all_results + under(position, results),
                    all_rest: self.all_rest + under(position, rest),
                    ..self
                }
            },
            Move::Journaled(through) => Told {
                owed: Ledger { results: left(self.owed.results, through), ..self.owed },
                results: self.results + gone(self.owed.results, through),
                journaled: further(self.journaled, through),
                ..self
            },
            Move::Committed(through) => Told {
                owed: Ledger {
                    results: left(self.owed.results, through),
                    rest: left(self.owed.rest, through),
                },
                results: self.results + gone(self.owed.results, through),
                rest: self.rest + gone(self.owed.rest, through),
                journaled: further(self.journaled, through),
                committed: further(self.committed, through),
                ..self
            },
        }
    }

    /// Every result that went out is of a group that was in the journal, and
    /// all else that did of one that was committed. What went out and what is
    /// held is what the groups led to, each once and in their order.
    pub open spec fn holds(self) -> bool {
        &&& forall|i: int|
            0 <= i < self.results.len() ==> at_most((#[trigger] self.results[i]).0, self.journaled)
        &&& forall|i: int|
            0 <= i < self.rest.len() ==> at_most((#[trigger] self.rest[i]).0, self.committed)
        &&& self.all_results == self.results + listed(self.owed.results)
        &&& self.all_rest == self.rest + listed(self.owed.rest)
        &&& self.owed.rest.len() > 0 && !self.owed.last_waits() ==> self.owed.results.len() == 0
            && at_most(self.owed.rest.last().0, self.journaled)
    }
}

pub open spec fn run<E>(moves: Seq<Move<E>>) -> Option<Told<E>>
    decreases moves.len(),
{
    if moves.len() == 0 {
        Some(Told::begins())
    } else {
        match run(moves.drop_last()) {
            Some(now) if now.may(moves.last()) => Some(now.moved(moves.last())),
            _ => None,
        }
    }
}

proof fn lemma_gone<E>(entries: Seq<Entry<E>>, through: u64)
    ensures
        listed(entries) == gone(entries, through) + listed(left(entries, through)),
        forall|i: int|
            0 <= i < gone(entries, through).len() ==> (#[trigger] gone(entries, through)[i]).0
                <= through,
        left(entries, through).len() <= entries.len(),
        left(entries, through).len() > 0 ==> left(entries, through).last() == entries.last(),
        left(entries, through).len() == 0 && entries.len() > 0 ==> entries.last().0 <= through,
    decreases entries.len(),
{
    if entries.len() > 0 && entries[0].0 <= through {
        let more = entries.skip(1);
        lemma_gone(more, through);
        if more.len() > 0 {
            assert(more.last() == entries.last());
        }
    }
    assert(listed(entries) =~= gone(entries, through) + listed(left(entries, through)));
}

proof fn lemma_listed_push<E>(entries: Seq<Entry<E>>, new: Entry<E>)
    ensures
        listed(entries.push(new)) == listed(entries) + under(new.0, new.1),
    decreases entries.len(),
{
    let all = entries.push(new);
    if entries.len() > 0 {
        lemma_listed_push(entries.skip(1), new);
        assert(all.skip(1) =~= entries.skip(1).push(new));
    } else {
        assert(all.skip(1) =~= Seq::empty());
        assert(listed(all.skip(1)) =~= Seq::empty());
        assert(listed(entries) =~= Seq::empty());
    }
    assert(listed(all) =~= listed(entries) + under(new.0, new.1));
}

proof fn lemma_joined<E>(entries: Seq<Entry<E>>, more: Seq<E>)
    requires
        entries.len() > 0,
    ensures
        listed(joined(entries, more)) == listed(entries) + under(entries.last().0, more),
{
    let first = entries.drop_last();
    let last = entries.last();
    lemma_listed_push(first, last);
    lemma_listed_push(first, (last.0, last.1 + more));
    assert(first.push(last) =~= entries);
    assert(first.push((last.0, last.1 + more)) =~= joined(entries, more));
    assert(listed(joined(entries, more)) =~= listed(entries) + under(last.0, more));
}

proof fn lemma_moved<E>(now: Told<E>, m: Move<E>)
    requires
        now.holds(),
        now.may(m),
    ensures
        now.moved(m).holds(),
{
    let next = now.moved(m);
    match m {
        Move::HandOff { position, results, rest } => {
            lemma_listed_push(now.owed.results, (position, results));
            lemma_listed_push(now.owed.rest, (position, rest));
        },
        Move::Follow { results, rest } => {
            lemma_joined(now.owed.rest, rest);
            if now.owed.last_waits() {
                lemma_joined(now.owed.results, results);
            } else {
                assert(listed(now.owed.results) == Seq::<(u64, E)>::empty());
            }
        },
        Move::Journaled(through) => {
            lemma_gone(now.owed.results, through);
        },
        Move::Committed(through) => {
            lemma_gone(now.owed.results, through);
            lemma_gone(now.owed.rest, through);
        },
    }
    assert(next.all_results =~= next.results + listed(next.owed.results));
    assert(next.all_rest =~= next.rest + listed(next.owed.rest));
}

/// Whatever groups close, and whatever is said of the journal and the
/// projection: a result goes out only once its group is in the journal,
/// anything else only once its group is committed, and what groups led to goes
/// out once and in their order.
pub proof fn theorem_nothing_goes_out_early<E>(moves: Seq<Move<E>>)
    requires
        run(moves) is Some,
    ensures
        run(moves)->0.holds(),
    decreases moves.len(),
{
    if moves.len() > 0 {
        theorem_nothing_goes_out_early(moves.drop_last());
        lemma_moved(run(moves.drop_last())->0, moves.last());
    } else {
        assert(Told::<E>::begins().holds()) by {
            assert(Seq::<(u64, E)>::empty() + listed(Seq::<Entry<E>>::empty()) =~= Seq::empty());
        }
    }
}

} // verus!
