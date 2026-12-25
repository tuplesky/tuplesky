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

    /// The order that the records of the member of report `m` and the selection
    /// execute in.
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
        &&& !self.before(kept, c, c)
        &&& forall|a: CommandId| #[trigger]
            self.entries.contains_key(a) ==> self.agrees(who, kept, a, c, sure)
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

    /// ... of the passes that keep `kept`, and beside them only `others`.
    #[verifier::prophetic]
    pub open spec fn keeps_through<D: CandidateDecisions>(
        self,
        who: &D,
        decided: Set<CommandId>,
        kept: Set<CommandId>,
        others: Set<CommandId>,
    ) -> bool {
        forall|now: Set<CommandId>, failing: Set<CommandId>, c: CommandId|
            #![trigger self.fails(who, now, failing), decided.contains(c)]
            kept.subset_of(now) && now.subset_of(kept.union(others)) && self.fails(
                who,
                now,
                failing,
            ) && decided.contains(c) ==> !self.drops(now, failing, c)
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
}

/// The candidate answers one question in one way.
#[verifier::prophetic]
pub open spec fn one_word<D: CandidateDecisions>(who: &D) -> bool {
    &&& forall|c: CommandId| #[trigger] call_ensures(D::decided, (who, &c), true) != denies(who, c)
    &&& forall|a: CommandId, d: CommandId|
        #![trigger executes_before(who, a, d, true)]
        #![trigger executes_before(who, a, d, false)]
        executes_before(who, a, d, true) == executes_before(who, a, d, false)
    &&& forall|c: CommandId, x: Executed, y: Executed| #[trigger]
        says(who, c, x) && #[trigger] says(who, c, y) ==> x == y
}

/// Then a pass finds one thing.
pub(super) proof fn lemma_one_pass<D: CandidateDecisions>(
    board: Board<'_>,
    who: &D,
    decided: Set<CommandId>,
    kept: Set<CommandId>,
    failing: Set<CommandId>,
)
    requires
        one_word(who),
        board.fails(who, kept, failing),
        decided.subset_of(kept),
    ensures
        board.keeps_through(who, decided, kept, Set::empty()) == forall|c: CommandId| #[trigger]
            decided.contains(c) ==> !board.drops(kept, failing, c),
{
    assert forall|c: CommandId| #[trigger] kept.contains(c) implies board.passes(who, kept, c, true)
        == board.passes(who, kept, c, false) by {
        assert forall|a: CommandId| #[trigger] board.entries.contains_key(a) implies board.agrees(
            who,
            kept,
            a,
            c,
            true,
        ) == board.agrees(who, kept, a, c, false) by {}
    }
    assert forall|now: Set<CommandId>, other: Set<CommandId>|
        kept.subset_of(now) && now.subset_of(kept.union(Set::empty())) && #[trigger] board.fails(
            who,
            now,
            other,
        ) implies now == kept && other == failing by {
        assert(now =~= kept);
        assert forall|c: CommandId| other.contains(c) == failing.contains(c) by {
            if kept.contains(c) {
                assert(board.passes(who, kept, c, true) == board.passes(who, kept, c, false));
            }
        }
        assert(other =~= failing);
    }
}

/// The passes keep the first of `others`, or they don't.
pub(super) proof fn lemma_one_other<D: CandidateDecisions>(
    board: Board<'_>,
    who: &D,
    decided: Set<CommandId>,
    kept: Set<CommandId>,
    others: Seq<CommandId>,
)
    requires
        others.len() > 0,
    ensures
        others.to_set().contains(others[0]),
        others.drop_first().to_set().subset_of(others.to_set()),
        board.keeps_through(who, decided, kept, others.to_set()) == (board.keeps_through(
            who,
            decided,
            kept.insert(others[0]),
            others.drop_first().to_set(),
        ) && board.keeps_through(who, decided, kept, others.drop_first().to_set())),
{
    let (one, rest) = (others[0], others.drop_first());
    assert(others =~= seq![one] + rest);
    assert forall|c: CommandId| #[trigger]
        others.to_set().contains(c) <==> c == one || rest.to_set().contains(c) by {
        if others.contains(c) {
            let i = choose|i: int| 0 <= i < others.len() && others[i] == c;
            if i > 0 {
                assert(rest[i - 1] == c);
            }
        }
        if rest.contains(c) {
            let i = choose|i: int| 0 <= i < rest.len() && rest[i] == c;
            assert(others[i + 1] == c);
        }
    }
    assert(others.contains(one));
    let apart = board.keeps_through(who, decided, kept.insert(one), rest.to_set())
        && board.keeps_through(who, decided, kept, rest.to_set());
    if apart {
        assert forall|now: Set<CommandId>, failing: Set<CommandId>, c: CommandId|
            #![trigger board.fails(who, now, failing), decided.contains(c)]
            kept.subset_of(now) && now.subset_of(kept.union(others.to_set())) && board.fails(
                who,
                now,
                failing,
            ) && decided.contains(c) implies !board.drops(now, failing, c) by {
            if now.contains(one) {
                assert(kept.insert(one).subset_of(now));
                assert(now.subset_of(kept.insert(one).union(rest.to_set())));
            } else {
                assert(now.subset_of(kept.union(rest.to_set())));
            }
        }
    }
    if board.keeps_through(who, decided, kept, others.to_set()) {
        assert forall|now: Set<CommandId>|
            now.subset_of(kept.insert(one).union(rest.to_set())) implies #[trigger] now.subset_of(
            kept.union(others.to_set()),
        ) by {}
        assert forall|now: Set<CommandId>|
            now.subset_of(kept.union(rest.to_set())) implies #[trigger] now.subset_of(
            kept.union(others.to_set()),
        ) by {}
    }
}

pub(super) proof fn lemma_push_fresh_set(s: Seq<CommandId>, c: CommandId)
    ensures
        s.push(c).to_set() == s.to_set().insert(c),
{
    lemma_push_contains(s, c);
    assert(s.push(c).to_set() =~= s.to_set().insert(c));
}

/// All that is wanted is there if as many of it are.
pub(super) proof fn lemma_all_wanted(all: Set<CommandId>, wanted: Set<CommandId>)
    ensures
        all.intersect(wanted).len() == wanted.len() <==> wanted.subset_of(all),
        wanted.subset_of(all) ==> all.intersect(wanted) == wanted,
{
    let both = all.intersect(wanted);
    if wanted.subset_of(all) {
        assert(both =~= wanted);
    } else if both.len() == wanted.len() {
        assert(both.subset_of(wanted));
        vstd::set_lib::lemma_subset_equality(both, wanted);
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
    pub(crate) open(super) spec fn on(self) -> Board<'a> {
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
            Through::Executed(m) | Through::Awaited(m) | Through::Behind(m) => selected.union(
                self.fast.by_report@[m as int]@.dom(),
            ),
        }
    }

    pub(super) open spec fn within(self, through: Through) -> bool {
        match through {
            Through::Selection | Through::Dependents => true,
            Through::Executed(m) | Through::Awaited(m) | Through::Behind(m) => m
                < self.fast.by_report@.len(),
        }
    }

    pub(crate) open(super) spec fn inv(self) -> bool {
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

    /// `last` names the last re-proposal of each, once asked for.
    pub(super) open spec fn found_last(
        self,
        kept: Set<CommandId>,
        last: Option<BTreeMap<CommandId, CommandId>>,
    ) -> bool {
        last matches Some(last) ==> btree_map_inv(&last) && self.names_last(kept, last@)
    }

    /// `last` names the last re-proposal that each command of the selection
    /// waits on.
    pub(super) open spec fn names_last(
        self,
        kept: Set<CommandId>,
        last: Map<CommandId, CommandId>,
    ) -> bool {
        &&& forall|u: CommandId| #[trigger]
            last.contains_key(u) ==> self.on().waits_last(kept, u, last[u])
        &&& forall|u: CommandId, d: CommandId| #[trigger]
            self.on().waits_on(kept, u, d) ==> last.contains_key(u)
    }

    /// `last` names the last of `read` that each command waits on.
    pub(super) open spec fn names_last_of(
        self,
        kept: Set<CommandId>,
        last: Map<CommandId, CommandId>,
        read: Seq<CommandId>,
    ) -> bool {
        &&& forall|u: CommandId| #[trigger]
            last.contains_key(u) ==> read.contains(last[u]) && self.on().before(kept, last[u], u)
        &&& forall|u: CommandId, d: CommandId|
            #![trigger self.on().before(kept, d, u), read.contains(d)]
            read.contains(d) && self.on().before(kept, d, u) ==> last.contains_key(u)
                && !later_than(d, last[u])
    }

    /// `last` is `before` with `d` named for some that wait on it, and `stack`
    /// has the rest of what depends on `d` and on those.
    pub(super) open spec fn naming(
        self,
        kept: Set<CommandId>,
        before: Map<CommandId, CommandId>,
        last: Map<CommandId, CommandId>,
        d: CommandId,
        stack: Seq<CommandId>,
    ) -> bool {
        &&& forall|u: CommandId| #[trigger]
            before.contains_key(u) ==> last.contains_key(u) && last[u] == before[u]
        &&& forall|u: CommandId| #[trigger]
            last.contains_key(u) && !before.contains_key(u) ==> last[u] == d && self.on().before(
                kept,
                d,
                u,
            )
        &&& forall|u: CommandId| #[trigger]
            stack.contains(u) && self.on().selected(kept, u) ==> self.on().before(kept, d, u)
        &&& forall|x: CommandId, y: CommandId| #[trigger]
            listed_under(self.dependents@, x).contains(y) && self.on().selected(kept, y) && (x == d
                || last.contains_key(x) && !before.contains_key(x)) ==> last.contains_key(y)
                || stack.contains(y)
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

    /// A command of the selection is listed under what it depends on.
    pub(super) proof fn lemma_under(self, kept: Set<CommandId>, d: CommandId, u: CommandId)
        requires
            self.inv(),
            self.on().selected(kept, u),
        ensures
            listed_under(self.dependents@, d).contains(u) <==> leads(
                self.on().selection(kept),
                u,
                d,
            ),
    {
        let all = all_deps(self.entries@, *self.fast);
        assert(all(u) == self.on().selection(kept)(u));
        assert(listed_under(self.dependents@, d).contains(u) <==> all(u) is Some && all(
            u,
        )->0.contains(d));
    }

    /// The walk back from the commands under `on` comes to what waits on it.
    pub(super) proof fn lemma_waiting(self, kept: Set<CommandId>, on: CommandId)
        requires
            self.inv(),
        ensures
            forall|u: CommandId| #[trigger]
                self.on().selected(kept, u) ==> (reachable(
                    self.graph(kept, Through::Dependents),
                    listed_under(self.dependents@, on),
                    u,
                ) <==> self.on().before(kept, on, u)),
            !self.dependents@.contains_key(on) ==> forall|u: CommandId| #[trigger]
                self.on().selected(kept, u) ==> !self.on().before(kept, on, u),
    {
        let selection = self.on().selection(kept);
        let back = self.back(kept);
        let first = listed_under(self.dependents@, on);
        let one = seq![on];
        assert(one[0] == on);
        assert(goes_back(selection, back)) by {
            assert forall|x: CommandId, y: CommandId|
                #![trigger leads(back, x, y)]
                #![trigger leads(selection, y, x)]
                selection(x) is Some && selection(y) is Some implies (leads(back, x, y) <==> leads(
                selection,
                y,
                x,
            )) by {
                self.lemma_under(kept, x, y);
            }
        }
        assert(starts_back(selection, one, first)) by {
            assert forall|x: CommandId| selection(x) is Some implies (#[trigger] first.contains(x)
                <==> exists|d: CommandId| #[trigger] one.contains(d) && leads(selection, x, d)) by {
                self.lemma_under(kept, on, x);
                assert(one.contains(on));
            }
        }
        assert forall|u: CommandId| #[trigger] self.on().selected(kept, u) implies (reachable(
            back,
            first,
            u,
        ) <==> self.on().before(kept, on, u)) && (!self.dependents@.contains_key(on)
            ==> !self.on().before(kept, on, u)) by {
            lemma_walk_back(selection, back, first, one, u);
            assert(one.contains(on));
            if !self.dependents@.contains_key(on) && reachable(back, first, u) {
                let walk = choose|walk: Seq<CommandId>| #[trigger]
                    is_walk(back, first, walk) && walk.last() == u;
                assert(first.contains(walk[0]));
            }
        }
    }

    pub(super) proof fn lemma_naming_starts(
        self,
        kept: Set<CommandId>,
        before: Map<CommandId, CommandId>,
        d: CommandId,
    )
        requires
            self.inv(),
        ensures
            self.naming(kept, before, before, d, listed_under(self.dependents@, d)),
    {
        let selection = self.on().selection(kept);
        assert forall|u: CommandId| #[trigger]
            listed_under(self.dependents@, d).contains(u) && self.on().selected(
                kept,
                u,
            ) implies self.on().before(kept, d, u) by {
            self.lemma_under(kept, d, u);
            lemma_reach_first(selection, selection(u)->0, d);
        }
    }

    /// `u` came off the stack: it is passed over, or named, with what depends
    /// on it on the stack.
    pub(super) proof fn lemma_naming_next(
        self,
        kept: Set<CommandId>,
        before: Map<CommandId, CommandId>,
        last: Map<CommandId, CommandId>,
        d: CommandId,
        rest: Seq<CommandId>,
        u: CommandId,
    )
        requires
            self.inv(),
            self.naming(kept, before, last, d, rest.push(u)),
        ensures
            last.contains_key(u) || !self.on().selected(kept, u) ==> self.naming(
                kept,
                before,
                last,
                d,
                rest,
            ),
            !last.contains_key(u) && self.on().selected(kept, u) ==> self.naming(
                kept,
                before,
                last.insert(u, d),
                d,
                rest + listed_under(self.dependents@, u),
            ) && self.domain(Through::Dependents).difference(last.insert(u, d).dom()).len()
                < self.domain(Through::Dependents).difference(last.dom()).len(),
            rest + Seq::<CommandId>::empty() == rest,
    {
        lemma_push_contains(rest, u);
        assert(rest + Seq::<CommandId>::empty() =~= rest);
        assert forall|x: CommandId| #[trigger]
            rest.contains(x) && self.on().selected(kept, x) implies self.on().before(
            kept,
            d,
            x,
        ) by {
            assert(rest.push(u).contains(x));
        }
        assert forall|x: CommandId, y: CommandId| #[trigger]
            listed_under(self.dependents@, x).contains(y) && self.on().selected(kept, y) && (x == d
                || last.contains_key(x) && !before.contains_key(x)) implies last.contains_key(y)
            || rest.contains(y) || y == u by {
            assert(rest.push(u).contains(y) || last.contains_key(y));
        }
        if !last.contains_key(u) && self.on().selected(kept, u) {
            let selection = self.on().selection(kept);
            let under = listed_under(self.dependents@, u);
            let next = last.insert(u, d);
            assert forall|x: CommandId| #[trigger]
                (rest + under).contains(x) <==> rest.contains(x) || under.contains(x) by {
                lemma_joined(rest, under, x);
            }
            assert forall|x: CommandId| #[trigger]
                (rest + under).contains(x) && self.on().selected(kept, x) implies self.on().before(
                kept,
                d,
                x,
            ) by {
                if under.contains(x) {
                    assert(rest.push(u).contains(u));
                    self.lemma_under(kept, u, x);
                    lemma_reach_before(selection, selection(x)->0, u, d);
                }
            }
            assert forall|x: CommandId, y: CommandId| #[trigger]
                listed_under(self.dependents@, x).contains(y) && self.on().selected(kept, y) && (x
                    == d || next.contains_key(x) && !before.contains_key(
                    x,
                )) implies next.contains_key(y) || (rest + under).contains(y) by {
                assert((rest + under).contains(y) <==> rest.contains(y) || under.contains(y));
            }
            assert(rest.push(u).contains(u));
            assert(self.on().before(kept, d, u));
            assert(self.naming(kept, before, next, d, rest + under));
            let all = self.domain(Through::Dependents);
            assert(all.contains(u));
            assert(all.difference(next.dom()) =~= all.difference(last.dom()).remove(u));
        }
    }

    pub(super) proof fn lemma_naming_ends(
        self,
        kept: Set<CommandId>,
        before: Map<CommandId, CommandId>,
        last: Map<CommandId, CommandId>,
        d: CommandId,
        read: Seq<CommandId>,
    )
        requires
            self.inv(),
            self.names_last_of(kept, before, read),
            self.naming(kept, before, last, d, Seq::empty()),
            forall|x: CommandId| #[trigger] read.contains(x) ==> later_than(x, d),
        ensures
            self.names_last_of(kept, last, read.push(d)),
    {
        let selection = self.on().selection(kept);
        lemma_push_contains(read, d);
        // Whatever depends on one that is named is named.
        assert forall|x: CommandId, y: CommandId| #[trigger]
            leads(selection, y, x) && (x == d || last.contains_key(x)) implies last.contains_key(
            y,
        ) by {
            self.lemma_under(kept, x, y);
            if x != d && before.contains_key(x) {
                let by = before[x];
                lemma_reach_before(selection, selection(y)->0, x, by);
                assert(self.on().before(kept, by, y));
            }
        }
        assert forall|u: CommandId, x: CommandId|
            #![trigger self.on().before(kept, x, u), read.push(d).contains(x)]
            read.push(d).contains(x) && self.on().before(kept, x, u) implies last.contains_key(u)
            && !later_than(x, last[u]) by {
            if read.contains(x) {
                assert(before.contains_key(u));
            } else {
                let walk = choose|walk: Seq<CommandId>| #[trigger]
                    is_walk(selection, selection(u)->0, walk) && walk.last() == d;
                lemma_all_named(selection, last.dom(), d, u, walk);
                lemma_later(d, last[u]);
                lemma_later(last[u], d);
            }
        }
    }

    pub(super) proof fn lemma_named_last(
        self,
        kept: Set<CommandId>,
        last: Map<CommandId, CommandId>,
        read: Seq<CommandId>,
    )
        requires
            self.names_last_of(kept, last, read),
            forall|d: CommandId|
                #![trigger read.contains(d)]
                #![trigger self.on().again(kept, d)]
                self.on().again(kept, d) <==> read.contains(d),
        ensures
            self.names_last(kept, last),
    {
        assert forall|u: CommandId| #[trigger] last.contains_key(u) implies self.on().waits_last(
            kept,
            u,
            last[u],
        ) by {
            assert(read.contains(last[u]));
            assert forall|d: CommandId| #[trigger]
                self.on().waits_on(kept, u, d) implies !later_than(d, last[u]) by {
                assert(read.contains(d));
            }
        }
        assert forall|u: CommandId, d: CommandId| #[trigger]
            self.on().waits_on(kept, u, d) implies last.contains_key(u) by {
            assert(read.contains(d));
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

/// Each is later than those before it.
pub open spec fn ascending(listed: Seq<CommandId>) -> bool {
    forall|i: int, j: int|
        #![trigger listed[i], listed[j]]
        0 <= i < j < listed.len() ==> later_than(listed[j], listed[i])
}

/// What `iter` says of a set.
pub proof fn lemma_ascending(listed: Seq<&CommandId>)
    requires
        increasing_seq(listed),
    ensures
        ascending(listed.unref()),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;

    assert(obeys_cmp::<CommandId>());
    assert(obeys_cmp::<&CommandId>());
    let all = listed.unref();
    assert forall|i: int, j: int|
        #![trigger all[i], all[j]]
        0 <= i < j < all.len() implies later_than(all[j], all[i]) by {
        assert(<&CommandId as OrdSpec>::cmp_spec(&listed[i], &listed[j]) is Less);
        assert(<CommandId as OrdSpec>::cmp_spec(listed[i], listed[j]) is Less);
        lemma_later(all[i], all[j]);
    }
}

/// The next of `listed` is later than some of those before it.
pub proof fn lemma_ascending_next(listed: Seq<CommandId>, i: int, some: Seq<CommandId>)
    requires
        0 <= i < listed.len(),
        ascending(listed),
        ascending(some),
        forall|c: CommandId| #[trigger] some.contains(c) ==> listed.take(i).to_set().contains(c),
    ensures
        ascending(some.push(listed[i])),
{
    let more = some.push(listed[i]);
    assert forall|a: int, b: int|
        #![trigger more[a], more[b]]
        0 <= a < b < more.len() implies later_than(more[b], more[a]) by {
        assert(more[a] == some[a]);
        if b < some.len() {
            assert(more[b] == some[b]);
        } else {
            assert(some.contains(some[a]));
            assert(listed.take(i).contains(some[a]));
            let k = choose|k: int| 0 <= k < i && listed.take(i)[k] == some[a];
            assert(listed[k] == some[a]);
        }
    }
}

/// The last is later than the rest.
pub proof fn lemma_ascending_last(rest: Seq<CommandId>, last: CommandId)
    requires
        ascending(rest.push(last)),
    ensures
        ascending(rest),
        forall|c: CommandId| #[trigger] rest.contains(c) ==> later_than(last, c),
{
    let all = rest.push(last);
    assert forall|i: int, j: int|
        #![trigger rest[i], rest[j]]
        0 <= i < j < rest.len() implies later_than(rest[j], rest[i]) by {
        assert(all[i] == rest[i] && all[j] == rest[j]);
    }
    assert forall|c: CommandId| #[trigger] rest.contains(c) implies later_than(last, c) by {
        let i = choose|i: int| 0 <= i < rest.len() && rest[i] == c;
        assert(all[i] == c && all[rest.len() as int] == last);
    }
}

/// Where whatever depends on `d` or on one of `named` is one of them, so is
/// each that a walk leads from to `d`.
proof fn lemma_all_named(
    selection: Graph,
    named: Set<CommandId>,
    d: CommandId,
    u: CommandId,
    walk: Seq<CommandId>,
)
    requires
        selection(u) is Some,
        is_walk(selection, selection(u)->0, walk),
        walk.last() == d,
        forall|x: CommandId, y: CommandId| #[trigger]
            leads(selection, y, x) && (x == d || named.contains(x)) ==> named.contains(y),
    ensures
        named.contains(u),
    decreases walk.len(),
{
    let x = walk[0];
    assert(leads(selection, u, x));
    if walk.len() > 1 {
        let rest = walk.skip(1);
        assert(follows(selection, walk, 1));
        assert forall|i: int| 0 < i < rest.len() implies #[trigger] follows(selection, rest, i) by {
            assert(follows(selection, walk, i + 1));
        }
        assert(is_walk(selection, selection(x)->0, rest));
        lemma_all_named(selection, named, d, x, rest);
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
