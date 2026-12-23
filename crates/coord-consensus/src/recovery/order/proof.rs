//! What the order check of the possible fast decisions reads, and what it
//! drops none of (task-d138; design Section 4.9).
#![allow(missing_docs)]

use vstd::laws_cmp::{
    obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord,
    obeys_partial_cmp_spec_properties,
};
use vstd::prelude::*;
use vstd::std_specs::cmp::{OrdSpec, PartialOrdSpec};

use super::super::proof::*;
use super::super::selection::*;
use super::super::*;
use super::{Orders, Through};
pub use crate::graph::proof::{
    Graph, Root, follows, is_walk, lemma_reach_first, lemma_reach_on, reachable,
};

verus! {

broadcast use laws;

pub type Records<'a> = Map<CommandId, &'a ReportEntry>;

/// What the order check reads.
pub ghost struct Board<'a> {
    /// The selection's entries, before any candidate.
    pub entries: Entries,
    /// Those whose path evidence is a below-source report's.
    pub from_below: Set<CommandId>,
    /// Each report's records.
    pub records: Seq<Records<'a>>,
    /// The candidates, each with a member's record and the member's report.
    pub candidates: Map<CommandId, (&'a ReportEntry, int)>,
    /// The commands reported that the candidate did not decide.
    pub undecided: Set<CommandId>,
}

impl<'a> Board<'a> {
    /// A report holds `c` below COMMIT, and the candidate did not decide it.
    pub open spec fn held(self, c: CommandId) -> bool {
        held_in(self.records, self.undecided, self.records.len() as int, c)
    }

    /// The selection re-proposes `c` for all the member of report `m` knows.
    pub open spec fn reproposes(self, m: int, c: CommandId) -> bool {
        &&& self.undecided.contains(c)
        &&& if self.records[m].contains_key(c) {
            !committed(self.records[m][c].phase)
        } else {
            self.held(c)
        }
    }

    pub open spec fn selected(self, kept: Set<CommandId>, c: CommandId) -> bool {
        self.entries.contains_key(c) || kept.contains(c) && self.candidates.contains_key(c)
    }

    /// The dependencies the selection gives a command, with the candidates
    /// `kept`.
    pub open spec fn selection(self, kept: Set<CommandId>) -> Graph {
        |c: CommandId|
            if self.entries.contains_key(c) {
                Some(self.entries[c].deps@)
            } else if kept.contains(c) && self.candidates.contains_key(c) {
                Some(self.candidates[c].0.deps@)
            } else {
                None
            }
    }

    /// The order the paths of the member of report `m` digest: its records,
    /// up to a command decided, and through an acceptance whose path it holds
    /// the acceptance's dependencies.
    pub open spec fn member(self, m: int) -> Graph {
        |c: CommandId|
            if !self.records[m].contains_key(c) {
                None
            } else if self.entries.contains_key(c) && self.entries[c].phase == Phase::Commit {
                None
            } else if self.entries.contains_key(c) && self.entries[c].path
                == self.records[m][c].path {
                Some(self.entries[c].deps@)
            } else {
                Some(self.records[m][c].deps@)
            }
    }

    /// The order that member's records and the selection execute in.
    pub open spec fn executed(self, kept: Set<CommandId>, m: int) -> Graph {
        |c: CommandId|
            if self.entries.contains_key(c) {
                Some(self.entries[c].deps@)
            } else if self.records[m].contains_key(c) && (accepted(self.records[m][c].phase)
                || kept.contains(c) || self.undecided.contains(c)) {
                Some(self.records[m][c].deps@)
            } else {
                None
            }
    }

    /// The selection, and past it the member's records of what is proposed
    /// again.
    pub open spec fn awaited(self, kept: Set<CommandId>, m: int) -> Graph {
        |c: CommandId|
            if self.selected(kept, c) {
                self.selection(kept)(c)
            } else if self.reproposes(m, c) && self.records[m].contains_key(c) {
                Some(self.records[m][c].deps@)
            } else {
                None
            }
    }

    /// The selection, and past it the member's records of what no ballot
    /// decided and no Sync demoted.
    pub open spec fn behind(self, kept: Set<CommandId>, m: int) -> Graph {
        |c: CommandId|
            if self.selected(kept, c) {
                self.selection(kept)(c)
            } else if self.undecided.contains(c) && self.records[m].contains_key(c)
                && self.records[m][c].path != Root::Demoted.digest() {
                Some(self.records[m][c].deps@)
            } else {
                None
            }
    }

    /// `c` is ordered before `x`: the selection gives `x` dependencies that
    /// reach `c`.
    pub open spec fn before(self, kept: Set<CommandId>, c: CommandId, x: CommandId) -> bool {
        self.selected(kept, x) && reachable(self.selection(kept), self.selection(kept)(x)->0, c)
    }

    /// The selection proposes `d` again.
    pub open spec fn again(self, kept: Set<CommandId>, d: CommandId) -> bool {
        !self.selected(kept, d) && self.held(d)
    }

    /// A command that the member of report `m` holds with the dependencies
    /// `deps` waits on `d`, which this selection proposes again.
    pub open spec fn awaited_by(
        self,
        kept: Set<CommandId>,
        m: int,
        deps: Seq<CommandId>,
        d: CommandId,
    ) -> bool {
        &&& reachable(self.awaited(kept, m), deps, d)
        &&& !self.selected(kept, d)
        &&& self.reproposes(m, d)
    }

    /// The candidate `c` waits on `d`, which this selection proposes again.
    pub open spec fn awaits(self, kept: Set<CommandId>, c: CommandId, d: CommandId) -> bool {
        self.awaited_by(kept, self.candidates[c].1, self.candidates[c].0.deps@, d)
    }

    /// The selection orders `x` after `d`, which it proposes again.
    pub open spec fn waits_on(self, kept: Set<CommandId>, x: CommandId, d: CommandId) -> bool {
        self.before(kept, d, x) && self.again(kept, d)
    }

    /// The selection orders `x` after one of `on`.
    pub open spec fn waits_for(
        self,
        kept: Set<CommandId>,
        x: CommandId,
        on: Seq<CommandId>,
    ) -> bool {
        exists|d: CommandId| #[trigger] on.contains(d) && self.before(kept, d, x)
    }

    /// `d` is the last, by identity, that `x` waits on.
    pub open spec fn waits_last(self, kept: Set<CommandId>, x: CommandId, d: CommandId) -> bool {
        &&& self.waits_on(kept, x, d)
        &&& forall|later: CommandId| #[trigger]
            self.waits_on(kept, x, later) ==> !later_than(later, d)
    }

    /// The member's order put `a` before the candidate `c`: its records lead
    /// there, or to a command it executed and forgot that the selection or
    /// the new leader's own execution puts after `a`.
    #[verifier::prophetic]
    pub open spec fn put_before<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        a: CommandId,
        c: CommandId,
        sure: bool,
    ) -> bool {
        let (e, m) = self.candidates[c];
        let order = self.executed(kept, m);
        ||| reachable(order, e.deps@, a)
        ||| exists|d: CommandId| #[trigger]
            reachable(order, e.deps@, d) && !self.records[m].contains_key(d)
                && self.entries.contains_key(d) && self.before(kept, a, d)
        ||| exists|d: CommandId| #[trigger]
            reachable(order, e.deps@, d) && executes_before(who, a, d, sure)
    }

    /// The entry `a` and the candidate `c`, which waits on what this selection
    /// proposes again, are ordered: `a` is before `c`, or what the selection
    /// proposes again is between them, or they do not conflict.
    pub open spec fn beside(self, kept: Set<CommandId>, a: CommandId, c: CommandId) -> bool {
        ||| self.before(kept, a, c)
        ||| !exists|d: CommandId| #[trigger]
            self.waits_last(kept, a, d) && self.waits_last(kept, c, d)
        ||| never_conflicts_with(self.entries[a], self.candidates[c].0.keys@)
    }

    /// The entry `a` says nothing against the candidate `c`: the selection
    /// orders it after `c`, or the member's order put it before `c`, or no
    /// replica executed `c` before what this selection proposes again, or
    /// they do not conflict.
    #[verifier::prophetic]
    pub open spec fn agrees<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        a: CommandId,
        c: CommandId,
        sure: bool,
    ) -> bool {
        let (e, m) = self.candidates[c];
        ||| self.before(kept, c, a)
        ||| if exists|d: CommandId| self.awaits(kept, c, d) {
            self.beside(kept, a, c)
        } else if self.records[m].contains_key(a) {
            ||| !shares_key(e.keys@, self.records[m][a].keys@)
            ||| self.put_before(who, kept, a, c, sure)
        } else {
            ||| self.from_below.contains(a)
            ||| never_conflicts_with(self.entries[a], e.keys@)
            ||| self.put_before(who, kept, a, c, sure)
        }
    }

    /// The path of the member of report `m` for a command with the
    /// dependencies `deps` may digest `d`: it may have been decided before
    /// that command, or proposed before it by the leader.
    pub open spec fn accounts_for(
        self,
        kept: Set<CommandId>,
        m: int,
        deps: Seq<CommandId>,
        d: CommandId,
    ) -> bool {
        ||| self.selected(kept, d)
        ||| self.awaited_by(kept, m, deps, d)
        ||| !self.records[m].contains_key(d)
        ||| self.records[m][d].path == Root::Demoted.digest()
    }

    /// Nothing says that the member's order of the candidate `c` was not its
    /// ballot's: `sure` if that is so however the new leader answers, which
    /// nothing here says that it does twice alike.
    #[verifier::prophetic]
    pub open spec fn passes<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        c: CommandId,
        sure: bool,
    ) -> bool {
        let (e, m) = self.candidates[c];
        &&& !self.before(kept, c, c)
        &&& forall|a: CommandId| #[trigger]
            self.entries.contains_key(a) ==> self.agrees(who, kept, a, c, sure)
        &&& forall|d: CommandId| #[trigger]
            reachable(self.member(m), e.deps@, d) ==> self.accounts_for(kept, m, e.deps@, d)
    }

    /// A pass over the candidates `kept` may find that `failing` fail.
    #[verifier::prophetic]
    pub open spec fn fails<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        failing: Set<CommandId>,
    ) -> bool {
        &&& failing.subset_of(kept)
        &&& forall|c: CommandId| #[trigger]
            kept.contains(c) ==> if failing.contains(c) {
                !self.passes(who, kept, c, true)
            } else {
                self.passes(who, kept, c, false)
            }
    }

    /// `c` fails, and follows no other command that does.
    pub open spec fn settled(
        self,
        kept: Set<CommandId>,
        failing: Set<CommandId>,
        c: CommandId,
    ) -> bool {
        &&& failing.contains(c)
        &&& !exists|x: CommandId| #[trigger]
            failing.contains(x) && x != c && self.before(kept, x, c)
    }

    /// That pass drops `c`: one settled, or with none settled, any that fails.
    pub open spec fn drops(
        self,
        kept: Set<CommandId>,
        failing: Set<CommandId>,
        c: CommandId,
    ) -> bool {
        &&& failing.contains(c)
        &&& (exists|x: CommandId| self.settled(kept, failing, x)) ==> self.settled(kept, failing, c)
    }

    /// No pass drops one of `decided` while it keeps them all, whatever other
    /// candidates it keeps.
    #[verifier::prophetic]
    pub open spec fn never_drops<D: CandidateDecisions>(
        self,
        who: &D,
        decided: Set<CommandId>,
    ) -> bool {
        &&& decided.subset_of(self.candidates.dom())
        &&& forall|kept: Set<CommandId>, failing: Set<CommandId>, c: CommandId|
            #![trigger self.fails(who, kept, failing), decided.contains(c)]
            decided.subset_of(kept) && kept.subset_of(self.candidates.dom()) && self.fails(
                who,
                kept,
                failing,
            ) && decided.contains(c) ==> !self.drops(kept, failing, c)
    }

    /// `kept` is what the check leaves of the candidates: every command that
    /// no pass drops, and none that would wait on itself.
    #[verifier::prophetic]
    pub open spec fn leaves<D: CandidateDecisions>(self, who: &D, kept: Set<CommandId>) -> bool {
        &&& kept.subset_of(self.candidates.dom())
        &&& forall|c: CommandId| #[trigger] kept.contains(c) ==> !self.before(kept, c, c)
        &&& forall|decided: Set<CommandId>| #[trigger]
            self.never_drops(who, decided) ==> decided.subset_of(kept)
    }

    /// The candidate answered so when asked what it decided.
    #[verifier::prophetic]
    pub open spec fn told_by<D: CandidateDecisions>(self, who: &D) -> bool {
        answered(who, self.records, self.records.len() as int, self.undecided)
    }

    /// Only one is the last.
    pub proof fn lemma_one_last(
        self,
        kept: Set<CommandId>,
        x: CommandId,
        a: CommandId,
        b: CommandId,
    )
        requires
            self.waits_last(kept, x, a),
            self.waits_last(kept, x, b),
        ensures
            a == b,
    {
        lemma_later(a, b);
        assert(self.waits_on(kept, x, a) && self.waits_on(kept, x, b));
        assert(!later_than(a, b) && !later_than(b, a));
    }

    pub proof fn lemma_waits_for_one(self, kept: Set<CommandId>, on: CommandId, one: Seq<CommandId>)
        requires
            one == seq![on],
        ensures
            forall|u: CommandId| #[trigger]
                self.waits_for(kept, u, one) <==> self.before(kept, on, u),
    {
        assert(one[0] == on);
        assert(one.contains(on));
    }
}

/// `a` is after `b` by identity.
pub open spec fn later_than(a: CommandId, b: CommandId) -> bool {
    a.cmp_spec(&b) is Greater
}

pub proof fn lemma_later(a: CommandId, b: CommandId)
    ensures
        !later_than(a, a),
        a == b || later_than(a, b) || later_than(b, a),
        later_than(a, b) ==> !later_than(b, a),
        forall|c: CommandId|
            #![trigger later_than(c, a)]
            #![trigger later_than(c, b)]
            !later_than(c, b) && !later_than(b, a) ==> !later_than(c, a),
{
    assert(obeys_cmp::<CommandId>());
    assert(obeys_cmp_concrete_eq::<CommandId>());
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_partial_cmp_spec_properties);
    assert forall|c: CommandId|
        #![trigger later_than(c, a)]
        #![trigger later_than(c, b)]
        !later_than(c, b) && !later_than(b, a) implies !later_than(c, a) by {
        assert(a.partial_cmp_spec(&c) == Some(a.cmp_spec(&c)));
        assert(b.partial_cmp_spec(&c) == Some(b.cmp_spec(&c)));
        assert(c.partial_cmp_spec(&a) == Some(c.cmp_spec(&a)));
        assert(c.partial_cmp_spec(&b) == Some(c.cmp_spec(&b)));
    }
    assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
    assert(b.partial_cmp_spec(&a) == Some(b.cmp_spec(&a)));
}

pub open spec fn records_of<'a>(maps: Seq<BTreeMap<CommandId, &'a ReportEntry>>) -> Seq<
    Records<'a>,
> {
    maps.map_values(|m: BTreeMap<CommandId, &'a ReportEntry>| m@)
}

/// One of the first `count` reports has a record of `c`.
pub open spec fn reported_in(records: Seq<Records<'_>>, count: int, c: CommandId) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] records[i]).contains_key(c)
}

pub proof fn lemma_reported_next(records: Seq<Records<'_>>, count: int)
    requires
        0 <= count < records.len(),
    ensures
        forall|c: CommandId| #[trigger]
            reported_in(records, count + 1, c) <==> reported_in(records, count, c)
                || records[count].contains_key(c),
{
}

pub open spec fn holds_undecided(
    records: Records<'_>,
    undecided: Set<CommandId>,
    c: CommandId,
) -> bool {
    records.contains_key(c) && !committed(records[c].phase) && undecided.contains(c)
}

/// One of the first `count` reports holds `c` below COMMIT, and the candidate
/// did not decide it.
pub open spec fn held_in(
    records: Seq<Records<'_>>,
    undecided: Set<CommandId>,
    count: int,
    c: CommandId,
) -> bool {
    exists|i: int| 0 <= i < count && holds_undecided(#[trigger] records[i], undecided, c)
}

pub proof fn lemma_held_next(records: Seq<Records<'_>>, undecided: Set<CommandId>, count: int)
    requires
        0 <= count < records.len(),
    ensures
        forall|c: CommandId| #[trigger]
            held_in(records, undecided, count + 1, c) <==> held_in(records, undecided, count, c)
                || holds_undecided(records[count], undecided, c),
{
}

/// The candidate was asked of `asked`, and did not decide `undecided`.
#[verifier::prophetic]
pub open spec fn asked_all<D: CandidateDecisions>(
    who: &D,
    asked: Set<CommandId>,
    undecided: Set<CommandId>,
) -> bool {
    &&& undecided.subset_of(asked)
    &&& forall|c: CommandId| #[trigger]
        asked.contains(c) ==> if undecided.contains(c) {
            denies(who, c)
        } else {
            call_ensures(D::decided, (who, &c), true)
        }
}

/// Asked of what the first `count` reports have a record of, the candidate
/// did not decide `undecided`.
#[verifier::prophetic]
pub open spec fn answered<D: CandidateDecisions>(
    who: &D,
    records: Seq<Records<'_>>,
    count: int,
    undecided: Set<CommandId>,
) -> bool {
    forall|c: CommandId| #[trigger]
        reported_in(records, count, c) ==> if undecided.contains(c) {
            denies(who, c)
        } else {
            call_ensures(D::decided, (who, &c), true)
        }
}

/// Asked, the candidate says that it executed `a` before `d`: `sure` if it
/// can say nothing else.
#[verifier::prophetic]
pub open spec fn executes_before<D: CandidateDecisions>(
    who: &D,
    a: CommandId,
    d: CommandId,
    sure: bool,
) -> bool {
    if sure {
        !call_ensures(D::executed_before, (who, &a, &d), false)
    } else {
        call_ensures(D::executed_before, (who, &a, &d), true)
    }
}

/// A key is in both.
pub open spec fn shares_key(a: Seq<Vec<u8>>, b: Seq<Vec<u8>>) -> bool {
    exists|i: int, j: int|
        0 <= i < a.len() && 0 <= j < b.len() && #[trigger] a[i]@ == #[trigger] b[j]@
}

/// The entry names its keys, and none of them is one of `keys`.
pub open spec fn never_conflicts_with(entry: SyncEntry, keys: Seq<Vec<u8>>) -> bool {
    &&& entry.paths@.len() > 0
    &&& !exists|i: int, j: int|
        0 <= i < entry.paths@.len() && 0 <= j < keys.len() && #[trigger] entry.paths@[i].0@
            == #[trigger] keys[j]@
}

/// The board of a selection that holds `entries` before its candidates.
pub(crate) open spec fn board<'a>(
    entries: Entries,
    from_below: Set<CommandId>,
    fast: FastCandidates<'a>,
    undecided: Set<CommandId>,
) -> Board<'a> {
    Board {
        entries,
        from_below,
        records: records_of(fast.by_report@),
        candidates: fast.candidates@.map_values(
            |of: (&'a ReportEntry, usize)| (of.0, fast.reporters@[of.1 as int] as int),
        ),
        undecided,
    }
}

/// The candidates' members and maps can be read.
pub(crate) open spec fn is_read(fast: FastCandidates<'_>) -> bool {
    &&& btree_map_inv(&fast.candidates)
    &&& forall|i: int|
        #![trigger fast.by_report@[i]]
        0 <= i < fast.by_report@.len() ==> btree_map_inv(&fast.by_report@[i])
    &&& forall|c: CommandId| #[trigger]
        fast.candidates@.contains_key(c) ==> {
            let at = fast.candidates@[c].1;
            at < fast.reporters@.len() && fast.reporters@[at as int] < fast.by_report@.len()
        }
}

/// `kept` is what the order check leaves of the candidates, however the
/// candidate answered.
#[verifier::prophetic]
pub(crate) open spec fn left_by_order<D: CandidateDecisions>(
    who: &D,
    entries: Entries,
    from_below: Set<CommandId>,
    fast: FastCandidates<'_>,
    kept: Set<CommandId>,
) -> bool {
    exists|undecided: Set<CommandId>|
        {
            let board = #[trigger] board(entries, from_below, fast, undecided);
            board.told_by(who) && board.leaves(who, kept)
        }
}

/// Every command that no pass drops is still in `kept`.
#[verifier::prophetic]
pub open spec fn keeps<D: CandidateDecisions>(
    board: Board<'_>,
    who: &D,
    kept: Set<CommandId>,
) -> bool {
    forall|decided: Set<CommandId>| #[trigger]
        board.never_drops(who, decided) ==> decided.subset_of(kept)
}

// ---- The commands that depend on each ----
/// The dependencies of each entry and candidate.
pub(crate) open spec fn all_deps(entries: Entries, fast: FastCandidates<'_>) -> Graph {
    |c: CommandId|
        if entries.contains_key(c) {
            Some(entries[c].deps@)
        } else if fast.candidates@.contains_key(c) {
            Some(fast.candidates@[c].0.deps@)
        } else {
            None
        }
}

/// `dependents` has under each command those of `read` that depend on it.
pub open spec fn under(
    deps: Graph,
    read: Set<CommandId>,
    dependents: Map<CommandId, Vec<CommandId>>,
) -> bool {
    forall|d: CommandId, u: CommandId| #[trigger]
        listed_under(dependents, d).contains(u) <==> read.contains(u) && deps(u) is Some && deps(
            u,
        )->0.contains(d)
}

/// `after` lists `u` under each of `deps` too.
pub open spec fn lists_too(
    before: Map<CommandId, Vec<CommandId>>,
    u: CommandId,
    deps: Seq<CommandId>,
    after: Map<CommandId, Vec<CommandId>>,
) -> bool {
    forall|d: CommandId, x: CommandId| #[trigger]
        listed_under(after, d).contains(x) <==> listed_under(before, d).contains(x) || x == u
            && deps.contains(d)
}

pub proof fn lemma_lists_one(
    before: Map<CommandId, Vec<CommandId>>,
    u: CommandId,
    deps: Seq<CommandId>,
    i: int,
    so_far: Map<CommandId, Vec<CommandId>>,
    after: Map<CommandId, Vec<CommandId>>,
)
    requires
        0 <= i < deps.len(),
        lists_too(before, u, deps.take(i), so_far),
        listed_under(after, deps[i]) == listed_under(so_far, deps[i]).push(u),
        forall|d: CommandId|
            d != deps[i] ==> #[trigger] listed_under(after, d) == listed_under(so_far, d),
    ensures
        lists_too(before, u, deps.take(i + 1), after),
{
    lemma_take_next(deps, i);
    lemma_push_contains(listed_under(so_far, deps[i]), u);
    assert forall|d: CommandId| #[trigger]
        deps.take(i + 1).contains(d) <==> deps.take(i).contains(d) || d == deps[i] by {
        assert(deps.take(i + 1).to_set().contains(d) <==> deps.take(i).to_set().insert(
            deps[i],
        ).contains(d));
    }
}

pub proof fn lemma_under_next(
    all: Graph,
    read: Set<CommandId>,
    u: CommandId,
    deps: Seq<CommandId>,
    before: Map<CommandId, Vec<CommandId>>,
    after: Map<CommandId, Vec<CommandId>>,
)
    requires
        under(all, read, before),
        !read.contains(u),
        all(u) == Some(deps),
        lists_too(before, u, deps, after),
    ensures
        under(all, read.insert(u), after),
{
}

impl<'a> Orders<'a> {
    pub(super) open spec fn on(self) -> Board<'a> {
        board(self.entries@, self.from_below@, *self.fast, self.undecided@)
    }

    pub(super) open spec fn reads(
        self,
        entries: Entries,
        from_below: Set<CommandId>,
        fast: FastCandidates<'a>,
    ) -> bool {
        self.on() == board(entries, from_below, fast, self.undecided@)
    }

    /// What depends on a command of the selection.
    pub(super) open spec fn back(self, kept: Set<CommandId>) -> Graph {
        |c: CommandId|
            if self.on().selected(kept, c) && self.dependents@.contains_key(c) {
                Some(self.dependents@[c]@)
            } else {
                None
            }
    }

    /// What a walk follows.
    pub(super) open spec fn graph(self, kept: Set<CommandId>, through: Through) -> Graph {
        match through {
            Through::Selection => self.on().selection(kept),
            Through::Dependents => self.back(kept),
            Through::Member(m) => self.on().member(m as int),
            Through::Executed(m) => self.on().executed(kept, m as int),
            Through::Awaited(m) => self.on().awaited(kept, m as int),
            Through::Behind(m) => self.on().behind(kept, m as int),
        }
    }

    /// Every command a walk may go on from.
    pub(super) open spec fn domain(self, through: Through) -> Set<CommandId> {
        let selected = self.entries@.dom().union(self.fast.candidates@.dom());
        match through {
            Through::Selection | Through::Dependents => selected,
            Through::Member(m)
            | Through::Executed(m)
            | Through::Awaited(m)
            | Through::Behind(m) => selected.union(self.fast.by_report@[m as int]@.dom()),
        }
    }

    pub(super) open spec fn within(self, through: Through) -> bool {
        match through {
            Through::Selection | Through::Dependents => true,
            Through::Member(m)
            | Through::Executed(m)
            | Through::Awaited(m)
            | Through::Behind(m) => m < self.fast.by_report@.len(),
        }
    }

    pub(super) open spec fn inv(self) -> bool {
        &&& btree_map_inv(self.entries)
        &&& btree_set_inv(self.from_below)
        &&& is_read(*self.fast)
        &&& btree_set_inv(&self.undecided)
        &&& btree_set_inv(&self.held)
        &&& btree_map_inv(&self.dependents)
        &&& forall|c: CommandId| #[trigger] self.held@.contains(c) <==> self.on().held(c)
        &&& forall|c: CommandId| #[trigger]
            self.fast.candidates@.contains_key(c) ==> !self.entries@.contains_key(c)
        &&& under(
            all_deps(self.entries@, *self.fast),
            self.entries@.dom().union(self.fast.candidates@.dom()),
            self.dependents@,
        )
    }

    /// Each command waited on last that was asked for has its answer.
    pub(super) open spec fn found_last(
        self,
        kept: Set<CommandId>,
        last: Map<CommandId, BTreeSet<CommandId>>,
    ) -> bool {
        forall|on: CommandId| #[trigger]
            last.contains_key(on) ==> btree_set_inv(&last[on]) && forall|u: CommandId| #[trigger]
                self.on().selected(kept, u) ==> (last[on]@.contains(u) <==> self.on().waits_last(
                    kept,
                    u,
                    on,
                ))
    }

    /// `d` is one of `read` that the member of report `m` forgot, and an entry
    /// that depends on `x`.
    pub(super) open spec fn leads_there(self, m: int, read: Set<CommandId>, x: CommandId) -> bool {
        exists|d: CommandId| #[trigger] read.contains(d) && self.forgot(m, d, x)
    }

    pub(super) open spec fn forgot(self, m: int, d: CommandId, x: CommandId) -> bool {
        &&& !self.on().records[m].contains_key(d)
        &&& self.entries@.contains_key(d)
        &&& self.entries@[d].deps@.contains(x)
    }

    /// `found` has what the selection orders before the entries of `executed`
    /// that the member of report `m` forgot.
    pub(super) open spec fn is_before_forgotten(
        self,
        kept: Set<CommandId>,
        m: int,
        executed: Set<CommandId>,
        found: Set<CommandId>,
    ) -> bool {
        forall|a: CommandId| #[trigger]
            found.contains(a) <==> exists|d: CommandId| #[trigger]
                executed.contains(d) && !self.on().records[m].contains_key(d)
                    && self.entries@.contains_key(d) && self.on().before(kept, a, d)
    }

    /// `u` is listed under one of `on`.
    pub(super) open spec fn under_one(self, on: Seq<CommandId>, u: CommandId) -> bool {
        exists|d: CommandId| #[trigger]
            on.contains(d) && listed_under(self.dependents@, d).contains(u)
    }

    pub(super) proof fn lemma_candidate(self, c: CommandId)
        requires
            self.inv(),
            self.fast.candidates@.contains_key(c),
        ensures
            self.on().candidates.contains_key(c),
            self.on().candidates[c] == (
                self.fast.candidates@[c].0,
                self.fast.reporters@[self.fast.candidates@[c].1 as int] as int,
            ),
            self.fast.reporters@[self.fast.candidates@[c].1 as int] < self.on().records.len(),
            self.fast.candidates@[c].1 < self.fast.reporters@.len(),
    {
    }

    pub(super) proof fn lemma_selects(self, kept: Set<CommandId>, c: CommandId)
        requires
            self.inv(),
            self.on().selected(kept, c),
        ensures
            self.on().selection(kept)(c) == Some(
                if self.entries@.contains_key(c) {
                    self.entries@[c].deps@
                } else {
                    self.on().candidates[c].0.deps@
                },
            ),
            self.on().candidates.contains_key(c) ==> !self.entries@.contains_key(c),
    {
    }

    /// One further step of a walk.
    pub(super) proof fn lemma_one_further(
        self,
        kept: Set<CommandId>,
        through: Through,
        from: Seq<CommandId>,
        seen: Set<CommandId>,
        rest: Seq<CommandId>,
        d: CommandId,
    )
        requires
            self.inv(),
            self.within(through),
            walking(self.graph(kept, through), from, seen, rest.push(d)),
        ensures
            ({
                let graph = self.graph(kept, through);
                let more = if graph(d) is Some {
                    graph(d)->0
                } else {
                    Seq::empty()
                };
                &&& seen.contains(d) ==> walking(graph, from, seen.insert(d), rest) && seen.insert(
                    d,
                ) == seen
                &&& !seen.contains(d) ==> walking(graph, from, seen.insert(d), rest + more)
                &&& self.domain(through).difference(seen.insert(d)).len() <= self.domain(
                    through,
                ).difference(seen).len()
                &&& !seen.contains(d) && graph(d) is Some ==> self.domain(through).difference(
                    seen.insert(d),
                ).len() < self.domain(through).difference(seen).len()
                &&& rest + Seq::<CommandId>::empty() == rest
            }),
    {
        let graph = self.graph(kept, through);
        let more = if graph(d) is Some {
            graph(d)->0
        } else {
            Seq::empty()
        };
        lemma_walk_on(
            graph,
            from,
            seen,
            rest,
            d,
            if seen.contains(d) {
                rest
            } else {
                rest + more
            },
        );
        assert(rest + Seq::<CommandId>::empty() =~= rest);
        if seen.contains(d) {
            assert(seen.insert(d) =~= seen);
        }
        let all = self.domain(through);
        assert(all.difference(seen.insert(d)) =~= all.difference(seen).remove(d));
        if graph(d) is Some {
            assert(all.contains(d));
        }
    }

    /// The next of the commands waited on is read.
    pub(super) proof fn lemma_under_next(self, on: Seq<CommandId>, i: int, from: Seq<CommandId>)
        requires
            0 <= i < on.len(),
            forall|u: CommandId| #[trigger] from.contains(u) <==> self.under_one(on.take(i), u),
        ensures
            forall|u: CommandId| #[trigger]
                (from + listed_under(self.dependents@, on[i])).contains(u) <==> self.under_one(
                    on.take(i + 1),
                    u,
                ),
            forall|u: CommandId| #[trigger]
                self.under_one(on.take(i + 1), u) <==> from.contains(u) || listed_under(
                    self.dependents@,
                    on[i],
                ).contains(u),
    {
        let under = listed_under(self.dependents@, on[i]);
        let more = on.take(i + 1);
        assert(more =~= on.take(i).push(on[i]));
        lemma_push_contains(on.take(i), on[i]);
        assert forall|u: CommandId| #[trigger]
            self.under_one(more, u) <==> from.contains(u) || under.contains(u) by {
            if from.contains(u) {
                let d = choose|d: CommandId| #[trigger]
                    on.take(i).contains(d) && listed_under(self.dependents@, d).contains(u);
                assert(more.contains(d));
            }
            if under.contains(u) {
                assert(more.contains(on[i]));
            }
        }
        assert forall|u: CommandId| #[trigger]
            (from + under).contains(u) <==> self.under_one(more, u) by {
            lemma_joined(from, under, u);
        }
    }

    /// The walk back from the commands under `on` comes to what waits on them.
    pub(super) proof fn lemma_waiting(
        self,
        kept: Set<CommandId>,
        on: Seq<CommandId>,
        from: Seq<CommandId>,
    )
        requires
            self.inv(),
            forall|u: CommandId| #[trigger] from.contains(u) <==> self.under_one(on, u),
        ensures
            forall|u: CommandId| #[trigger]
                self.on().selected(kept, u) ==> (reachable(
                    self.graph(kept, Through::Dependents),
                    from,
                    u,
                ) <==> self.on().waits_for(kept, u, on)),
    {
        let selection = self.on().selection(kept);
        let back = self.back(kept);
        let all = all_deps(self.entries@, *self.fast);
        assert(goes_back(selection, back)) by {
            assert forall|x: CommandId, y: CommandId|
                #![trigger leads(back, x, y)]
                #![trigger leads(selection, y, x)]
                selection(x) is Some && selection(y) is Some implies (leads(back, x, y) <==> leads(
                selection,
                y,
                x,
            )) by {
                assert(all(y) == selection(y));
                assert(listed_under(self.dependents@, x).contains(y) <==> leads(selection, y, x));
            }
        }
        assert(starts_back(selection, on, from)) by {
            assert forall|x: CommandId| selection(x) is Some implies (#[trigger] from.contains(x)
                <==> exists|d: CommandId| #[trigger] on.contains(d) && leads(selection, x, d)) by {
                assert(all(x) == selection(x));
                if from.contains(x) {
                    let d = choose|d: CommandId| #[trigger]
                        on.contains(d) && listed_under(self.dependents@, d).contains(x);
                    assert(leads(selection, x, d));
                }
                if exists|d: CommandId| #[trigger] on.contains(d) && leads(selection, x, d) {
                    let d = choose|d: CommandId| #[trigger]
                        on.contains(d) && leads(selection, x, d);
                    assert(listed_under(self.dependents@, d).contains(x));
                    assert(self.under_one(on, x));
                }
            }
        }
        assert forall|u: CommandId| #[trigger] self.on().selected(kept, u) implies (reachable(
            back,
            from,
            u,
        ) <==> self.on().waits_for(kept, u, on)) by {
            lemma_walk_back(selection, back, from, on, u);
        }
    }

    pub(super) proof fn lemma_leads_next(
        self,
        m: int,
        read: Set<CommandId>,
        d: CommandId,
        from: Seq<CommandId>,
    )
        requires
            forall|x: CommandId| #[trigger] from.contains(x) <==> self.leads_there(m, read, x),
        ensures
            forall|x: CommandId| #[trigger]
                self.leads_there(m, read.insert(d), x) <==> from.contains(x) || self.forgot(
                    m,
                    d,
                    x,
                ),
            forall|x: CommandId| #[trigger]
                (from + self.entries@[d].deps@).contains(x) <==> from.contains(x)
                    || self.entries@[d].deps@.contains(x),
    {
        assert forall|x: CommandId| #[trigger]
            self.leads_there(m, read.insert(d), x) <==> from.contains(x) || self.forgot(
                m,
                d,
                x,
            ) by {
            if from.contains(x) {
                let y = choose|y: CommandId| #[trigger] read.contains(y) && self.forgot(m, y, x);
                assert(read.insert(d).contains(y));
            }
            if self.forgot(m, d, x) {
                assert(read.insert(d).contains(d));
            }
            if self.leads_there(m, read.insert(d), x) {
                let y = choose|y: CommandId| #[trigger]
                    read.insert(d).contains(y) && self.forgot(m, y, x);
                assert(y == d || read.contains(y));
            }
        }
        assert forall|x: CommandId| #[trigger]
            (from + self.entries@[d].deps@).contains(x) <==> from.contains(x)
                || self.entries@[d].deps@.contains(x) by {
            lemma_joined(from, self.entries@[d].deps@, x);
        }
    }

    pub(super) proof fn lemma_before_forgotten(
        self,
        kept: Set<CommandId>,
        m: int,
        executed: Set<CommandId>,
        from: Seq<CommandId>,
        found: Set<CommandId>,
    )
        requires
            self.inv(),
            forall|x: CommandId| #[trigger] from.contains(x) <==> self.leads_there(m, executed, x),
            forall|c: CommandId| #[trigger]
                found.contains(c) <==> reachable(self.graph(kept, Through::Selection), from, c),
        ensures
            self.is_before_forgotten(kept, m, executed, found),
    {
        let selection = self.on().selection(kept);
        assert forall|a: CommandId| #[trigger]
            found.contains(a) <==> exists|d: CommandId| #[trigger]
                executed.contains(d) && !self.on().records[m].contains_key(d)
                    && self.entries@.contains_key(d) && self.on().before(kept, a, d) by {
            if exists|d: CommandId| #[trigger]
                executed.contains(d) && !self.on().records[m].contains_key(d)
                    && self.entries@.contains_key(d) && self.on().before(kept, a, d) {
                let d = choose|d: CommandId| #[trigger]
                    executed.contains(d) && !self.on().records[m].contains_key(d)
                        && self.entries@.contains_key(d) && self.on().before(kept, a, d);
                let deps = self.entries@[d].deps@;
                assert forall|x: CommandId| #[trigger] deps.contains(x) implies from.contains(
                    x,
                ) by {
                    assert(self.forgot(m, d, x));
                }
                lemma_reach_from_more(selection, deps, from, a);
            }
            if found.contains(a) {
                let walk = choose|walk: Seq<CommandId>| #[trigger]
                    is_walk(selection, from, walk) && walk.last() == a;
                assert(from.contains(walk[0]));
                let d = choose|d: CommandId| #[trigger]
                    executed.contains(d) && self.forgot(m, d, walk[0]);
                assert(is_walk(selection, self.entries@[d].deps@, walk));
                assert(self.on().before(kept, a, d));
            }
        }
    }

    pub(super) proof fn lemma_waiting_last(
        self,
        kept: Set<CommandId>,
        on: CommandId,
        later: Seq<CommandId>,
        from: Set<CommandId>,
        past: Set<CommandId>,
        waiting: Set<CommandId>,
    )
        requires
            self.on().again(kept, on),
            forall|d: CommandId| #[trigger]
                later.contains(d) <==> later_than(d, on) && self.on().again(kept, d),
            forall|u: CommandId| #[trigger]
                self.on().selected(kept, u) ==> (from.contains(u) <==> self.on().before(
                    kept,
                    on,
                    u,
                )),
            forall|u: CommandId| #[trigger]
                self.on().selected(kept, u) ==> (past.contains(u) <==> self.on().waits_for(
                    kept,
                    u,
                    later,
                )),
            forall|u: CommandId| #[trigger]
                waiting.contains(u) <==> !past.contains(u) && from.contains(u),
        ensures
            forall|u: CommandId| #[trigger]
                self.on().selected(kept, u) ==> (waiting.contains(u) <==> self.on().waits_last(
                    kept,
                    u,
                    on,
                )),
    {
        assert forall|u: CommandId| #[trigger] self.on().selected(kept, u) implies (
        waiting.contains(u) <==> self.on().waits_last(kept, u, on)) by {
            if self.on().waits_for(kept, u, later) {
                let d = choose|d: CommandId| #[trigger]
                    later.contains(d) && self.on().before(kept, d, u);
                assert(self.on().waits_on(kept, u, d));
            }
            if !self.on().waits_for(kept, u, later) {
                assert forall|d: CommandId| #[trigger]
                    self.on().waits_on(kept, u, d) implies !later_than(d, on) by {
                    if later_than(d, on) {
                        assert(later.contains(d));
                    }
                }
            }
        }
    }
}

/// Every command `kept` holds may be kept, so this is what the check leaves.
pub(super) proof fn lemma_left_by_order<'a, D: CandidateDecisions>(
    orders: Orders<'a>,
    who: &D,
    entries: Entries,
    from_below: Set<CommandId>,
    fast: FastCandidates<'a>,
    kept: Set<CommandId>,
)
    requires
        orders.reads(entries, from_below, fast),
        orders.on().told_by(who),
        kept.subset_of(fast.candidates@.dom()),
        forall|c: CommandId| #[trigger] kept.contains(c) ==> !orders.on().before(kept, c, c),
        keeps(orders.on(), who, kept),
    ensures
        left_by_order(who, entries, from_below, fast, kept),
{
    let board = board(entries, from_below, fast, orders.undecided@);
    assert(board.candidates.dom() =~= fast.candidates@.dom());
    assert(board.told_by(who) && board.leaves(who, kept));
}

/// Dropping some of `kept` leaves fewer.
pub proof fn lemma_fewer(kept: Set<CommandId>, dropped: Seq<CommandId>)
    requires
        dropped.len() > 0,
        dropped.to_set().subset_of(kept),
    ensures
        kept.difference(dropped.to_set()).len() < kept.len(),
        forall|c: CommandId| #[trigger]
            kept.difference(dropped.to_set()).contains(c) <==> kept.contains(c)
                && !dropped.contains(c),
{
    let c = dropped[0];
    assert(dropped.to_set().contains(c));
    vstd::set_lib::lemma_len_subset(kept.difference(dropped.to_set()), kept.remove(c));
}

/// The next command of a set is read.
pub proof fn lemma_read_next(listed: Seq<CommandId>, i: int)
    requires
        0 <= i < listed.len(),
    ensures
        listed.to_set().contains(listed[i]),
        listed.take(i + 1).to_set() == listed.take(i).to_set().insert(listed[i]),
        i + 1 == listed.len() ==> listed.take(i + 1).to_set() == listed.to_set(),
{
    lemma_take_next(listed, i);
    if i + 1 == listed.len() {
        assert(listed.take(i + 1) =~= listed);
    }
}

// ---- Walks ----
/// A walk from `from` over `graph` has come to `seen`, and `stack` is left.
pub open spec fn walking(
    graph: Graph,
    from: Seq<CommandId>,
    seen: Set<CommandId>,
    stack: Seq<CommandId>,
) -> bool {
    &&& forall|c: CommandId|
        #![trigger seen.contains(c)]
        #![trigger stack.contains(c)]
        seen.contains(c) || stack.contains(c) ==> reachable(graph, from, c)
    &&& forall|c: CommandId| #[trigger] from.contains(c) ==> seen.contains(c) || stack.contains(c)
    &&& forall|c: CommandId, d: CommandId|
        #![trigger seen.contains(c), seen.contains(d)]
        #![trigger seen.contains(c), stack.contains(d)]
        seen.contains(c) && graph(c) is Some && graph(c)->0.contains(d) ==> seen.contains(d)
            || stack.contains(d)
}

pub proof fn lemma_walk_starts(graph: Graph, from: Seq<CommandId>)
    ensures
        walking(graph, from, Set::empty(), from),
{
    assert forall|c: CommandId| #[trigger] from.contains(c) implies reachable(graph, from, c) by {
        lemma_reach_first(graph, from, c);
    }
}

/// `d` came off the stack, and what it leads to is on it.
pub proof fn lemma_walk_on(
    graph: Graph,
    from: Seq<CommandId>,
    seen: Set<CommandId>,
    before: Seq<CommandId>,
    d: CommandId,
    after: Seq<CommandId>,
)
    requires
        walking(graph, from, seen, before.push(d)),
        seen.contains(d) ==> after == before,
        !seen.contains(d) ==> after == before + (if graph(d) is Some {
            graph(d)->0
        } else {
            Seq::empty()
        }),
    ensures
        walking(graph, from, seen.insert(d), after),
{
    let more = if !seen.contains(d) && graph(d) is Some {
        graph(d)->0
    } else {
        Seq::empty()
    };
    let old = before.push(d);
    lemma_push_contains(before, d);
    assert(old.contains(d));
    assert(after =~= before + more);
    assert forall|c: CommandId| #[trigger]
        after.contains(c) <==> before.contains(c) || more.contains(c) by {
        lemma_joined(before, more, c);
    }
    assert(reachable(graph, from, d));
    assert forall|c: CommandId| #[trigger] more.contains(c) implies reachable(graph, from, c) by {
        lemma_reach_on(graph, from, d, c);
    }
    let now = seen.insert(d);
    assert forall|c: CommandId|
        #![trigger now.contains(c)]
        #![trigger after.contains(c)]
        now.contains(c) || after.contains(c) implies reachable(graph, from, c) by {
        assert(c == d || seen.contains(c) || old.contains(c) || more.contains(c));
    }
    assert forall|c: CommandId| #[trigger] from.contains(c) implies now.contains(c)
        || after.contains(c) by {
        assert(seen.contains(c) || old.contains(c));
    }
    assert forall|x: CommandId, y: CommandId|
        #![trigger now.contains(x), now.contains(y)]
        #![trigger now.contains(x), after.contains(y)]
        now.contains(x) && graph(x) is Some && graph(x)->0.contains(y) implies now.contains(y)
        || after.contains(y) by {
        if x != d || seen.contains(d) {
            assert(seen.contains(x));
            assert(seen.contains(y) || old.contains(y));
        }
    }
}

pub proof fn lemma_joined(a: Seq<CommandId>, b: Seq<CommandId>, c: CommandId)
    ensures
        (a + b).contains(c) <==> a.contains(c) || b.contains(c),
{
    if a.contains(c) {
        let i = choose|i: int| 0 <= i < a.len() && a[i] == c;
        assert((a + b)[i] == c);
    }
    if b.contains(c) {
        let i = choose|i: int| 0 <= i < b.len() && b[i] == c;
        assert((a + b)[a.len() + i] == c);
    }
}

/// A walk with nothing left has come to all it can.
pub proof fn lemma_walk_ends(graph: Graph, from: Seq<CommandId>, seen: Set<CommandId>)
    requires
        walking(graph, from, seen, Seq::empty()),
    ensures
        forall|c: CommandId| #[trigger] seen.contains(c) <==> reachable(graph, from, c),
{
    assert forall|c: CommandId| reachable(graph, from, c) implies #[trigger] seen.contains(c) by {
        let walk = choose|walk: Seq<CommandId>| #[trigger]
            is_walk(graph, from, walk) && walk.last() == c;
        lemma_all_seen(graph, from, seen, walk, walk.len() - 1);
    }
}

proof fn lemma_all_seen(
    graph: Graph,
    from: Seq<CommandId>,
    seen: Set<CommandId>,
    walk: Seq<CommandId>,
    i: int,
)
    requires
        walking(graph, from, seen, Seq::empty()),
        is_walk(graph, from, walk),
        0 <= i < walk.len(),
    ensures
        seen.contains(walk[i]),
    decreases i,
{
    if i == 0 {
        assert(from.contains(walk[0]));
    } else {
        lemma_all_seen(graph, from, seen, walk, i - 1);
        assert(follows(graph, walk, i));
        assert(seen.contains(walk[i]) || Seq::<CommandId>::empty().contains(walk[i]));
    }
}

/// What is reachable from a command is reachable from what leads to it.
pub proof fn lemma_reach_before(graph: Graph, deps: Seq<CommandId>, by: CommandId, c: CommandId)
    requires
        deps.contains(by),
        graph(by) is Some,
        reachable(graph, graph(by)->0, c),
    ensures
        reachable(graph, deps, c),
{
    let walk = choose|walk: Seq<CommandId>| #[trigger]
        is_walk(graph, graph(by)->0, walk) && walk.last() == c;
    let longer = seq![by] + walk;
    assert(longer[0] == by);
    assert forall|i: int| 0 < i < longer.len() implies #[trigger] follows(graph, longer, i) by {
        assert(longer[i] == walk[i - 1]);
        if i > 1 {
            assert(follows(graph, walk, i - 1));
            assert(longer[i - 1] == walk[i - 2]);
        }
    }
    assert(is_walk(graph, deps, longer));
    assert(longer.last() == c);
}

pub proof fn lemma_reach_from_more(
    graph: Graph,
    deps: Seq<CommandId>,
    more: Seq<CommandId>,
    c: CommandId,
)
    requires
        reachable(graph, deps, c),
        forall|x: CommandId| #[trigger] deps.contains(x) ==> more.contains(x),
    ensures
        reachable(graph, more, c),
{
    let walk = choose|walk: Seq<CommandId>| #[trigger]
        is_walk(graph, deps, walk) && walk.last() == c;
    assert(is_walk(graph, more, walk));
}

/// `y` is a direct dependency of `x`.
pub open spec fn leads(graph: Graph, x: CommandId, y: CommandId) -> bool {
    graph(x) is Some && graph(x)->0.contains(y)
}

/// `back` has the edges of `selection` the other way, between commands of the
/// selection.
pub open spec fn goes_back(selection: Graph, back: Graph) -> bool {
    &&& forall|x: CommandId| #[trigger] back(x) is Some ==> selection(x) is Some
    &&& forall|x: CommandId, y: CommandId|
        #![trigger leads(back, x, y)]
        #![trigger leads(selection, y, x)]
        selection(x) is Some && selection(y) is Some ==> (leads(back, x, y) <==> leads(
            selection,
            y,
            x,
        ))
}

/// `first` has the commands of the selection that depend on one of `on`.
pub open spec fn starts_back(selection: Graph, on: Seq<CommandId>, first: Seq<CommandId>) -> bool {
    forall|x: CommandId| #[trigger]
        selection(x) is Some ==> (first.contains(x) <==> exists|d: CommandId| #[trigger]
            on.contains(d) && leads(selection, x, d))
}

/// A walk back from what depends on one of `on` comes to every command that
/// one of them is before.
pub proof fn lemma_walk_back(
    selection: Graph,
    back: Graph,
    first: Seq<CommandId>,
    on: Seq<CommandId>,
    u: CommandId,
)
    requires
        goes_back(selection, back),
        starts_back(selection, on, first),
        selection(u) is Some,
    ensures
        reachable(back, first, u) <==> exists|d: CommandId| #[trigger]
            on.contains(d) && reachable(selection, selection(u)->0, d),
{
    if reachable(back, first, u) {
        let walk = choose|walk: Seq<CommandId>| #[trigger]
            is_walk(back, first, walk) && walk.last() == u;
        lemma_back(selection, back, first, on, walk, walk.len() - 1);
    }
    if exists|d: CommandId| #[trigger] on.contains(d) && reachable(selection, selection(u)->0, d) {
        let d = choose|d: CommandId| #[trigger]
            on.contains(d) && reachable(selection, selection(u)->0, d);
        let walk = choose|walk: Seq<CommandId>| #[trigger]
            is_walk(selection, selection(u)->0, walk) && walk.last() == d;
        assert(leads(selection, u, walk[0]));
        if walk.len() == 1 {
            assert(first.contains(u));
            lemma_reach_first(back, first, u);
        } else {
            lemma_forth(selection, back, first, on, u, walk, 0);
            assert(leads(back, walk[0], u));
            lemma_reach_on(back, first, walk[0], u);
        }
    }
}

proof fn lemma_back(
    selection: Graph,
    back: Graph,
    first: Seq<CommandId>,
    on: Seq<CommandId>,
    walk: Seq<CommandId>,
    i: int,
)
    requires
        goes_back(selection, back),
        starts_back(selection, on, first),
        is_walk(back, first, walk),
        0 <= i < walk.len(),
        selection(walk[i]) is Some,
    ensures
        exists|d: CommandId| #[trigger]
            on.contains(d) && reachable(selection, selection(walk[i])->0, d),
    decreases i,
{
    let u = walk[i];
    if i == 0 {
        assert(first.contains(u));
        let d = choose|d: CommandId| #[trigger] on.contains(d) && leads(selection, u, d);
        lemma_reach_first(selection, selection(u)->0, d);
    } else {
        assert(follows(back, walk, i));
        let by = walk[i - 1];
        assert(back(by) is Some);
        assert(leads(back, by, u));
        lemma_back(selection, back, first, on, walk, i - 1);
        let d = choose|d: CommandId| #[trigger]
            on.contains(d) && reachable(selection, selection(by)->0, d);
        lemma_reach_before(selection, selection(u)->0, by, d);
    }
}

/// Before its last, every command of a walk to one of `on` is come to on the
/// way back.
proof fn lemma_forth(
    selection: Graph,
    back: Graph,
    first: Seq<CommandId>,
    on: Seq<CommandId>,
    u: CommandId,
    walk: Seq<CommandId>,
    i: int,
)
    requires
        goes_back(selection, back),
        starts_back(selection, on, first),
        selection(u) is Some,
        is_walk(selection, selection(u)->0, walk),
        on.contains(walk.last()),
        0 <= i < walk.len() - 1,
    ensures
        selection(walk[i]) is Some,
        reachable(back, first, walk[i]),
    decreases walk.len() - i,
{
    let x = walk[i];
    assert(follows(selection, walk, i + 1));
    assert(leads(selection, x, walk[i + 1]));
    if i + 1 == walk.len() - 1 {
        assert(first.contains(x));
        lemma_reach_first(back, first, x);
    } else {
        lemma_forth(selection, back, first, on, u, walk, i + 1);
        assert(leads(back, walk[i + 1], x));
        lemma_reach_on(back, first, walk[i + 1], x);
    }
}

} // verus!
