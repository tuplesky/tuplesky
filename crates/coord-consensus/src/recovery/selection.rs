//! What a selection carries, and why no slow decision is lost in one
//! (task-d138; design Section 4.9).
#![allow(missing_docs)]

use vstd::laws_cmp::{
    obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord,
    obeys_partial_cmp_spec_properties,
};
use vstd::prelude::*;
use vstd::std_specs::cmp::{OrdSpec, PartialOrdSpec};
use vstd::std_specs::slice::sorted_by_le;

use super::fast::*;
use super::proof::*;
use super::*;
pub use crate::phase::proof::rank;
pub use crate::quorum::proof::{Policy, is_majority, majority_of, theorem_majorities_meet};

verus! {

broadcast use laws;
// ---- The copies the reports hold ----

/// A copy of a command: an entry of a report, with the report.
pub type Copy = (RecoveryReport, ReportEntry);

/// The first `count` copies of a report.
pub open spec fn row(report: RecoveryReport, count: int) -> Seq<Copy> {
    report.entries@.take(count).map_values(|e: ReportEntry| (report, e))
}

pub open spec fn copies(reports: Seq<RecoveryReport>) -> Seq<Copy>
    decreases reports.len(),
{
    if reports.len() == 0 {
        Seq::empty()
    } else {
        copies(reports.drop_last()) + row(reports.last(), reports.last().entries@.len() as int)
    }
}

pub open spec fn reported(reports: Seq<RecoveryReport>, copy: Copy) -> bool {
    reports.contains(copy.0) && copy.0.entries@.contains(copy.1)
}

/// The copies read before the entry `j` of the report `i`.
pub open spec fn read_to(reports: Seq<RecoveryReport>, i: int, j: int) -> Seq<Copy> {
    copies(reports.take(i)) + row(reports[i], j)
}

pub proof fn lemma_copies(reports: Seq<RecoveryReport>)
    ensures
        forall|copy: Copy| #[trigger] copies(reports).contains(copy) <==> reported(reports, copy),
    decreases reports.len(),
{
    if reports.len() > 0 {
        let before = reports.drop_last();
        let last = reports.last();
        lemma_copies(before);
        assert(last.entries@.take(last.entries@.len() as int) =~= last.entries@);
        let held = row(last, last.entries@.len() as int);
        assert forall|copy: Copy| #[trigger]
            copies(reports).contains(copy) <==> reported(reports, copy) by {
            if copies(reports).contains(copy) {
                let k = choose|k: int| 0 <= k < copies(reports).len() && copies(reports)[k] == copy;
                if k < copies(before).len() {
                    assert(copies(before)[k] == copy);
                    assert(copies(before).contains(copy));
                    let i = choose|i: int| 0 <= i < before.len() && before[i] == copy.0;
                    assert(reports[i] == copy.0);
                } else {
                    let j = k - copies(before).len();
                    assert(held[j] == copy);
                    assert(last.entries@[j] == copy.1);
                    assert(reports[reports.len() - 1] == copy.0);
                }
            }
            if reported(reports, copy) {
                let i = choose|i: int| 0 <= i < reports.len() && reports[i] == copy.0;
                if i < before.len() {
                    assert(before[i] == copy.0);
                    assert(copies(before).contains(copy));
                    let k = choose|k: int|
                        0 <= k < copies(before).len() && copies(before)[k] == copy;
                    assert(copies(reports)[k] == copy);
                } else {
                    let j = choose|j: int|
                        0 <= j < last.entries@.len() && last.entries@[j] == copy.1;
                    assert(held[j] == copy);
                    assert(copies(reports)[copies(before).len() + j] == copy);
                }
            }
        }
    }
}

pub proof fn lemma_read_none(reports: Seq<RecoveryReport>, i: int)
    requires
        0 <= i <= reports.len(),
    ensures
        i == 0 ==> copies(reports.take(i)) == Seq::<Copy>::empty(),
        i < reports.len() ==> read_to(reports, i, 0) == copies(reports.take(i)),
{
    if i < reports.len() {
        assert(read_to(reports, i, 0) =~= copies(reports.take(i)));
    }
}

/// One more copy is read.
pub proof fn lemma_read_one(reports: Seq<RecoveryReport>, i: int, j: int)
    requires
        0 <= i < reports.len(),
        0 <= j < reports[i].entries@.len(),
    ensures
        ({
            let copy = (reports[i], reports[i].entries@[j]);
            let before = read_to(reports, i, j);
            let read = read_to(reports, i, j + 1);
            &&& reported(reports, copy)
            &&& read == before.push(copy)
            &&& read.contains(copy)
            &&& forall|other: Copy| #[trigger]
                read.contains(other) <==> before.contains(other) || other == copy
        }),
{
    let r = reports[i];
    let copy = (r, r.entries@[j]);
    let before = read_to(reports, i, j);
    assert(reports.contains(r));
    assert(r.entries@.take(j + 1) =~= r.entries@.take(j).push(r.entries@[j]));
    assert(read_to(reports, i, j + 1) =~= before.push(copy));
    lemma_push_contains(before, copy);
}

/// A whole report is read.
pub proof fn lemma_read_report(reports: Seq<RecoveryReport>, i: int)
    requires
        0 <= i < reports.len(),
    ensures
        read_to(reports, i, reports[i].entries@.len() as int) == copies(reports.take(i + 1)),
        i + 1 == reports.len() ==> copies(reports.take(i + 1)) == copies(reports),
{
    let more = reports.take(i + 1);
    assert(more.drop_last() =~= reports.take(i));
    assert(more.last() == reports[i]);
    if i + 1 == reports.len() {
        assert(more =~= reports);
    }
}

/// Reports in another order hold the same copies.
pub proof fn lemma_same_copies(
    reports: Seq<RecoveryReport>,
    unsorted: Seq<&RecoveryReport>,
    sorted: Seq<&RecoveryReport>,
)
    requires
        unsorted.unref() == reports,
        sorted.to_multiset() == unsorted.to_multiset(),
    ensures
        forall|copy: Copy| #[trigger]
            copies(sorted.unref()).contains(copy) <==> copies(reports).contains(copy),
{
    lemma_copies(reports);
    lemma_copies(sorted.unref());
    unsorted.to_multiset_ensures();
    sorted.to_multiset_ensures();
    assert forall|r: RecoveryReport| #[trigger]
        sorted.unref().contains(r) <==> reports.contains(r) by {
        assert(sorted.contains(&r) <==> sorted.to_multiset().count(&r) > 0);
        assert(unsorted.contains(&r) <==> unsorted.to_multiset().count(&r) > 0);
        if sorted.unref().contains(r) {
            let i = choose|i: int| 0 <= i < sorted.len() && sorted.unref()[i] == r;
            assert(sorted[i] == &r);
            let j = choose|j: int| 0 <= j < unsorted.len() && unsorted[j] == &r;
            assert(reports[j] == r);
        }
        if reports.contains(r) {
            let i = choose|i: int| 0 <= i < reports.len() && reports[i] == r;
            assert(unsorted.unref()[i] == r);
            assert(unsorted[i] == &r);
            let j = choose|j: int| 0 <= j < sorted.len() && sorted[j] == &r;
            assert(sorted.unref()[j] == r);
        }
    }
}

pub proof fn lemma_reporter(reports: Seq<RecoveryReport>, replica: ReplicaId) -> (r: RecoveryReport)
    requires
        reporters(reports).contains(replica),
    ensures
        reports.contains(r),
        r.replica == replica,
{
    let all = reports.map_values(|r: RecoveryReport| r.replica);
    let i = choose|i: int| 0 <= i < all.len() && all[i] == replica;
    reports[i]
}

/// One more report's reporter.
pub proof fn lemma_reporters_next(reports: Seq<RecoveryReport>, i: int)
    requires
        0 <= i < reports.len(),
    ensures
        reporters(reports.take(i + 1)) == reporters(reports.take(i)).insert(reports[i].replica),
        i == 0 ==> reporters(reports.take(i)) == Set::<ReplicaId>::empty(),
{
    let of = |r: RecoveryReport| r.replica;
    let all = reports.map_values(of);
    assert(reports.take(i).map_values(of) =~= all.take(i));
    assert(reports.take(i + 1).map_values(of) =~= all.take(i + 1));
    lemma_take_next(all, i);
    if i == 0 {
        assert(all.take(0).to_set() =~= Set::empty());
    }
}

pub proof fn lemma_source_next(reports: Seq<RecoveryReport>, i: int, source: Option<Ballot>)
    requires
        0 <= i < reports.len(),
        source matches Some(source) ==> is_source(reports.take(i), source),
        source is None ==> i == 0,
    ensures
        ({
            let next = reports[i].committed_ballot;
            &&& source is None ==> is_source(reports.take(i + 1), next)
            &&& source matches Some(source) ==> {
                &&& at_most(next, source) ==> is_source(reports.take(i + 1), source)
                &&& at_most(source, next) ==> is_source(reports.take(i + 1), next)
            }
            &&& source matches Some(source) ==> match next.same_epoch_order(source) {
                Some(Ordering::Greater) => at_most(source, next),
                Some(_) => at_most(next, source),
                None => true,
            }
        }),
{
    let next = reports[i].committed_ballot;
    let before = reports.take(i);
    let more = reports.take(i + 1);
    assert(more =~= before.push(reports[i]));
    lemma_push_contains(before, reports[i]);
    lemma_ballots(next, next, next);
    if source is Some {
        let source = source->0;
        lemma_ballots(next, source, next);
        assert forall|r: RecoveryReport| #[trigger] before.contains(r) implies at_most(
            r.committed_ballot,
            source,
        ) && (at_most(source, next) ==> at_most(r.committed_ballot, next)) by {
            lemma_ballots(r.committed_ballot, source, next);
        }
        if at_most(next, source) {
            assert(more.contains(top(before, source)));
        }
        if at_most(source, next) {
            assert(more.contains(reports[i]));
        }
        assert(at_most(next, source) ==> is_source(more, source));
        assert(at_most(source, next) ==> is_source(more, next));
        assert(next.same_epoch_order(source) == Some(Ordering::Greater) ==> at_most(source, next));
        assert(next.same_epoch_order(source) == Some(Ordering::Equal) ==> at_most(next, source));
        assert(next.same_epoch_order(source) == Some(Ordering::Less) ==> at_most(next, source));
    } else {
        assert(more.contains(reports[i]));
        assert(is_source(more, next));
    }
}

/// `waited` is what the entries of `read` wait on.
pub open spec fn waits(
    entries: Entries,
    committed_only: bool,
    read: Set<CommandId>,
    waited: Set<CommandId>,
) -> bool {
    forall|d: CommandId| #[trigger]
        waited.contains(d) <==> exists|c: CommandId| #[trigger]
            read.contains(c) && (committed_only ==> committed(entries[c].phase))
                && entries[c].deps@.contains(d)
}

/// An entry that is not asked for.
pub proof fn lemma_waits_not(
    entries: Entries,
    read: Set<CommandId>,
    c: CommandId,
    before: Set<CommandId>,
)
    requires
        waits(entries, true, read, before),
        !committed(entries[c].phase),
    ensures
        waits(entries, true, read.insert(c), before),
{
    assert forall|d: CommandId| #[trigger]
        before.contains(d) <==> exists|x: CommandId| #[trigger]
            read.insert(c).contains(x) && committed(entries[x].phase) && entries[x].deps@.contains(
                d,
            ) by {
        if before.contains(d) {
            let x = choose|x: CommandId| #[trigger]
                read.contains(x) && committed(entries[x].phase) && entries[x].deps@.contains(d);
            assert(read.insert(c).contains(x));
        }
    }
}

pub proof fn lemma_waits_next(
    entries: Entries,
    committed_only: bool,
    read: Set<CommandId>,
    c: CommandId,
    before: Set<CommandId>,
    after: Set<CommandId>,
)
    requires
        waits(entries, committed_only, read, before),
        committed_only ==> committed(entries[c].phase),
        after == before.union(entries[c].deps@.to_set()),
    ensures
        waits(entries, committed_only, read.insert(c), after),
{
    assert forall|d: CommandId| #[trigger]
        after.contains(d) <==> exists|x: CommandId| #[trigger]
            read.insert(c).contains(x) && (committed_only ==> committed(entries[x].phase))
                && entries[x].deps@.contains(d) by {
        if before.contains(d) {
            let x = choose|x: CommandId| #[trigger]
                read.contains(x) && (committed_only ==> committed(entries[x].phase))
                    && entries[x].deps@.contains(d);
            assert(read.insert(c).contains(x));
        }
        if entries[c].deps@.contains(d) {
            assert(read.insert(c).contains(c));
        }
    }
}

pub open spec fn accepted(phase: Phase) -> bool {
    rank(phase) >= 2
}

pub open spec fn committed(phase: Phase) -> bool {
    rank(phase) >= 3
}

pub open spec fn takes(e: ReportEntry, at_source: bool) -> bool {
    committed(e.phase) || at_source && accepted(e.phase)
}

/// The selection takes its command from `copy`.
pub open spec fn binds(copy: Copy, source: Ballot) -> bool {
    takes(copy.1, copy.0.committed_ballot == source)
}

// ---- What the steps of a selection leave ----
/// The facts named are those of the copies the selection takes.
pub open spec fn names_facts(
    read: Seq<Copy>,
    source: Option<Ballot>,
    named: Map<CommandId, Digest32>,
) -> bool {
    &&& forall|copy: Copy|
        #![trigger read.contains(copy)]
        read.contains(copy) && takes(copy.1, Some(copy.0.committed_ballot) == source)
            && copy.1.admission is Some ==> named.contains_key(copy.1.command)
            && named[copy.1.command] == copy.1.admission->0
    &&& forall|c: CommandId| #[trigger]
        named.contains_key(c) ==> exists|copy: Copy| #[trigger]
            read.contains(copy) && takes(copy.1, Some(copy.0.committed_ballot) == source)
                && copy.1.command == c && copy.1.admission == Some(named[c])
}

/// One more copy leaves the facts as they are, or names its own.
pub proof fn lemma_names_next(
    before: Seq<Copy>,
    copy: Copy,
    source: Option<Ballot>,
    named: Map<CommandId, Digest32>,
)
    requires
        names_facts(before, source, named),
    ensures
        ({
            let read = before.push(copy);
            let c = copy.1.command;
            let facts = copy.1.admission;
            if !takes(copy.1, Some(copy.0.committed_ballot) == source) || facts is None {
                names_facts(read, source, named)
            } else if named.contains_key(c) {
                named[c] == facts->0 ==> names_facts(read, source, named)
            } else {
                names_facts(read, source, named.insert(c, facts->0))
            }
        }),
{
    let read = before.push(copy);
    let c = copy.1.command;
    lemma_push_contains(before, copy);
    let with = if takes(copy.1, Some(copy.0.committed_ballot) == source) && copy.1.admission is Some
        && !named.contains_key(c) {
        named.insert(c, copy.1.admission->0)
    } else {
        named
    };
    assert forall|x: CommandId| #[trigger] with.contains_key(x) implies exists|other: Copy|
     #[trigger]
        read.contains(other) && takes(other.1, Some(other.0.committed_ballot) == source)
            && other.1.command == x && other.1.admission == Some(with[x]) by {
        if named.contains_key(x) {
            let other = choose|other: Copy| #[trigger]
                before.contains(other) && takes(other.1, Some(other.0.committed_ballot) == source)
                    && other.1.command == x && other.1.admission == Some(named[x]);
            assert(read.contains(other));
        } else {
            assert(read.contains(copy));
        }
    }
}

/// A payload row counts for its command, under the facts named if any are.
pub open spec fn supplies(copy: Copy, named: Map<CommandId, Digest32>) -> bool {
    &&& copy.1.payload_present
    &&& named.contains_key(copy.1.command) ==> copy.1.admission == Some(named[copy.1.command])
}

pub open spec fn all_supplied(
    read: Seq<Copy>,
    named: Map<CommandId, Digest32>,
    reported: Set<CommandId>,
) -> bool {
    forall|copy: Copy| #[trigger]
        read.contains(copy) && supplies(copy, named) ==> reported.contains(copy.1.command)
}

/// `entry` carries what `e` holds.
pub open spec fn carries(entry: SyncEntry, e: ReportEntry) -> bool {
    &&& entry.deps@.to_set() == e.deps@.to_set()
    &&& e.admission is Some ==> entry.admission == e.admission
    &&& committed(e.phase) ==> entry.phase == Phase::Commit
}

/// `entry` is the command of a copy the selection takes, and holds nothing
/// that no such copy does.
pub open spec fn from_copies(
    read: Seq<Copy>,
    source: Ballot,
    c: CommandId,
    entry: SyncEntry,
) -> bool {
    &&& exists|copy: Copy| #[trigger]
        read.contains(copy) && binds(copy, source) && copy.1.command == c && entry.deps@.to_set()
            == copy.1.deps@.to_set()
    &&& entry.admission is Some ==> exists|copy: Copy| #[trigger]
        read.contains(copy) && binds(copy, source) && copy.1.command == c && copy.1.admission
            == entry.admission
    &&& entry.phase == Phase::Accept || entry.phase == Phase::Commit
    &&& entry.phase == Phase::Commit ==> exists|copy: Copy| #[trigger]
        read.contains(copy) && copy.1.command == c && committed(copy.1.phase)
}

/// Some copy is of the command.
pub open spec fn has_copy(read: Seq<Copy>, c: CommandId) -> bool {
    exists|copy: Copy| #[trigger] read.contains(copy) && copy.1.command == c
}

/// The selection takes the command from no copy.
pub open spec fn unbound(read: Seq<Copy>, source: Ballot, c: CommandId) -> bool {
    forall|copy: Copy| #[trigger]
        read.contains(copy) && copy.1.command == c ==> !binds(copy, source)
}

/// The source rule.
pub open spec fn sourced(
    read: Seq<Copy>,
    source: Ballot,
    entries: Entries,
    reproposed: Set<CommandId>,
) -> bool {
    &&& forall|copy: Copy| #[trigger]
        read.contains(copy) && binds(copy, source) ==> entries.contains_key(copy.1.command)
            && carries(entries[copy.1.command], copy.1)
    &&& forall|copy: Copy| #[trigger]
        read.contains(copy) && !binds(copy, source) ==> reproposed.contains(copy.1.command)
    &&& forall|c: CommandId| #[trigger] reproposed.contains(c) ==> has_copy(read, c)
    &&& forall|c: CommandId| #[trigger]
        entries.contains_key(c) ==> entries[c].command == c && from_copies(
            read,
            source,
            c,
            entries[c],
        )
}

/// What the next copy does to the entries: it is one of them now, or in
/// one, or is proposed again.
pub open spec fn merged(source: Ballot, entries: Entries, copy: Copy, entry: SyncEntry) -> bool {
    let e = copy.1;
    let phase = if committed(e.phase) {
        Phase::Commit
    } else {
        Phase::Accept
    };
    if entries.contains_key(e.command) {
        let was = entries[e.command];
        &&& was.deps@.to_set() == e.deps@.to_set()
        &&& was.admission is Some && e.admission is Some ==> was.admission == e.admission
        &&& entry.command == was.command
        &&& entry.deps == was.deps
        &&& entry.admission == if was.admission is Some {
            was.admission
        } else {
            e.admission
        }
        &&& entry.phase == if committed(phase) {
            phase
        } else {
            was.phase
        }
    } else {
        &&& entry.command == e.command
        &&& entry.deps@.to_set() == e.deps@.to_set()
        &&& entry.admission == e.admission
        &&& entry.phase == phase
    }
}

pub proof fn lemma_sourced_next(
    before: Seq<Copy>,
    copy: Copy,
    source: Ballot,
    entries: Entries,
    reproposed: Set<CommandId>,
)
    requires
        sourced(before, source, entries, reproposed),
    ensures
        !binds(copy, source) ==> sourced(
            before.push(copy),
            source,
            entries,
            reproposed.insert(copy.1.command),
        ),
        forall|entry: SyncEntry| #[trigger]
            merged(source, entries, copy, entry) && binds(copy, source) ==> sourced(
                before.push(copy),
                source,
                entries.insert(copy.1.command, entry),
                reproposed,
            ),
{
    let read = before.push(copy);
    let c = copy.1.command;
    lemma_push_contains(before, copy);
    assert(read.contains(copy));
    assert forall|x: CommandId| #[trigger] has_copy(before, x) implies has_copy(read, x) by {
        let other = choose|other: Copy| #[trigger] before.contains(other) && other.1.command == x;
        assert(read.contains(other));
    }
    assert(has_copy(read, c));
    assert forall|x: CommandId, entry: SyncEntry| #[trigger]
        from_copies(before, source, x, entry) implies from_copies(read, source, x, entry) by {
        lemma_from_more_copies(before, copy, source, x, entry);
    }
    assert forall|entry: SyncEntry| #[trigger]
        merged(source, entries, copy, entry) && binds(copy, source) implies sourced(
        read,
        source,
        entries.insert(c, entry),
        reproposed,
    ) by {
        let after = entries.insert(c, entry);
        assert(from_copies(read, source, c, entry)) by {
            if entries.contains_key(c) {
                assert(from_copies(before, source, c, entries[c]));
                assert(from_copies(read, source, c, entries[c]));
            }
        }
        assert forall|x: CommandId| #[trigger] after.contains_key(x) implies after[x].command == x
            && from_copies(read, source, x, after[x]) by {
            if x != c {
                assert(entries.contains_key(x));
                assert(from_copies(before, source, x, entries[x]));
            }
        }
    }
}

pub proof fn lemma_from_more_copies(
    before: Seq<Copy>,
    copy: Copy,
    source: Ballot,
    c: CommandId,
    entry: SyncEntry,
)
    requires
        from_copies(before, source, c, entry),
    ensures
        from_copies(before.push(copy), source, c, entry),
{
    let read = before.push(copy);
    lemma_push_contains(before, copy);
    let a = choose|a: Copy| #[trigger]
        before.contains(a) && binds(a, source) && a.1.command == c && entry.deps@.to_set()
            == a.1.deps@.to_set();
    assert(read.contains(a));
    if entry.admission is Some {
        let a = choose|a: Copy| #[trigger]
            before.contains(a) && binds(a, source) && a.1.command == c && a.1.admission
                == entry.admission;
        assert(read.contains(a));
    }
    if entry.phase == Phase::Commit {
        let a = choose|a: Copy| #[trigger]
            before.contains(a) && a.1.command == c && committed(a.1.phase);
        assert(read.contains(a));
    }
}

// ---- What the candidate says ----
/// What a candidate knows of a command it may have executed
/// ([`ExecutedFacts`]), its record told by the dependencies and the admission
/// it was executed with.
pub ghost enum Executed {
    No,
    With { deps: Set<CommandId>, admission: Option<Digest32> },
    Unread,
    WithoutRow,
}

pub open spec fn told(facts: ExecutedFacts) -> Executed {
    match facts {
        ExecutedFacts::No => Executed::No,
        ExecutedFacts::With(record) => Executed::With {
            deps: record.deps@.to_set(),
            admission: record.payload,
        },
        ExecutedFacts::Unread => Executed::Unread,
        ExecutedFacts::WithoutRow => Executed::WithoutRow,
    }
}

/// Asked for `c`, the candidate may say this of its execution. Nothing here
/// says that it answers twice alike.
#[verifier::prophetic]
pub open spec fn says<D: CandidateDecisions>(who: &D, c: CommandId, executed: Executed) -> bool {
    exists|facts: ExecutedFacts| #[trigger]
        call_ensures(D::executed, (who, &c), facts) && told(facts) == executed
}

/// An `error` that waits for rows names one command at least, each of which
/// the candidate says that it executed and has not read the row of.
#[verifier::prophetic]
pub open spec fn names_rows<D: CandidateDecisions>(who: &D, error: RecoveryError) -> bool {
    error matches RecoveryError::ExecutedRowsUnread { commands } ==> {
        &&& commands@.len() > 0
        &&& all_unread(who, commands@)
    }
}

#[verifier::prophetic]
pub open spec fn all_unread<D: CandidateDecisions>(who: &D, commands: Seq<CommandId>) -> bool {
    forall|i: int| 0 <= i < commands.len() ==> says(who, #[trigger] commands[i], Executed::Unread)
}

/// The candidate may say that it did not decide `c`.
#[verifier::prophetic]
pub open spec fn denies<D: CandidateDecisions>(who: &D, c: CommandId) -> bool {
    call_ensures(D::decided, (who, &c), false)
}

/// `entry` is the candidate's own execution.
#[verifier::prophetic]
pub open spec fn from_execution<D: CandidateDecisions>(
    who: &D,
    c: CommandId,
    entry: SyncEntry,
) -> bool {
    &&& entry.phase == Phase::Commit
    &&& says(who, c, Executed::With { deps: entry.deps@.to_set(), admission: entry.admission })
}

/// `after` is `before`, with what the candidate executed of the first `i` of
/// `asked`.
#[verifier::prophetic]
pub open spec fn executions_carried<D: CandidateDecisions>(
    who: &D,
    before: Entries,
    asked: Set<CommandId>,
    after: Entries,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        before.contains_key(c) ==> after.contains_key(c) && after[c] == before[c]
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) && !before.contains_key(c) ==> asked.contains(c) && after[c].command
            == c && from_execution(who, c, after[c])
}

/// Of what is asked, all that is no entry was not executed here, unless its
/// row is unread.
#[verifier::prophetic]
pub open spec fn the_rest_not_executed<D: CandidateDecisions>(
    who: &D,
    asked: Set<CommandId>,
    after: Entries,
    unread: Seq<CommandId>,
) -> bool {
    forall|c: CommandId| #[trigger]
        asked.contains(c) && !after.contains_key(c) ==> says(who, c, Executed::No) || unread.len()
            > 0
}

/// A member of the fast set may have voted for a fast decision with `e`.
pub open spec fn votes_fast(e: ReportEntry) -> bool {
    &&& e.phase == Phase::PreAccept
    &&& e.payload_present
    &&& e.path != crate::graph::proof::Root::Demoted.digest()
}

/// A candidate of the possible-fast rule.
#[verifier::prophetic]
pub open spec fn is_candidate<D: CandidateDecisions>(
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    entries: Entries,
    c: CommandId,
    e: ReportEntry,
) -> bool {
    &&& e.command == c
    &&& votes_fast(e)
    &&& !entries.contains_key(c)
    &&& denies(who, c)
    &&& exists|r: RecoveryReport| #[trigger]
        reported(reports, (r, e)) && r.committed_ballot == source
}

pub open spec fn as_adopted(c: CommandId, e: ReportEntry, entry: SyncEntry) -> bool {
    &&& entry.command == c
    &&& entry.phase == Phase::Accept
    &&& entry.deps@.to_set() == e.deps@.to_set()
    &&& entry.admission == e.admission
}

/// Report `at` is of the source ballot.
pub open spec fn reports_at(reports: Seq<RecoveryReport>, source: Ballot, at: usize) -> bool {
    at < reports.len() && reports[at as int].committed_ballot == source
}

/// `other` counts with `e` toward one fast decision.
pub open spec fn votes_alike(e: ReportEntry, other: ReportEntry) -> bool {
    &&& other.phase == Phase::PreAccept
    &&& other.path == e.path
    &&& other.deps@.to_set() == e.deps@.to_set()
    &&& other.payload_present
    &&& other.admission == e.admission
}

/// `after` is `before` with those of `candidates` that are `kept`.
pub open spec fn adopted(
    before: Entries,
    candidates: Map<CommandId, &ReportEntry>,
    kept: Set<CommandId>,
    after: Entries,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        before.contains_key(c) ==> after.contains_key(c) && (!candidates.contains_key(c)
            ==> after[c] == before[c])
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) ==> before.contains_key(c) && after[c] == before[c]
            || candidates.contains_key(c) && kept.contains(c) && as_adopted(
            c,
            *candidates[c],
            after[c],
        )
    &&& forall|c: CommandId| #[trigger]
        kept.contains(c) && candidates.contains_key(c) ==> after.contains_key(c) && as_adopted(
            c,
            *candidates[c],
            after[c],
        )
}

/// The candidate knows of no decision or payload of `c`.
#[verifier::prophetic]
pub open spec fn unknown_to<D: CandidateDecisions>(
    who: &D,
    c: CommandId,
    facts: Option<Digest32>,
) -> bool {
    &&& denies(who, c)
    &&& call_ensures(D::holds_payload, (who, &c, facts), false)
    &&& says(who, c, Executed::No)
}

pub open spec fn some_waits_on(entries: Entries, committed_only: bool, d: CommandId) -> bool {
    exists|c: CommandId| #[trigger]
        entries.contains_key(c) && (committed_only ==> committed(entries[c].phase))
            && entries[c].deps@.contains(d)
}

/// No report holds a payload of `entry`'s command that goes with its facts.
pub open spec fn no_payload(read: Seq<Copy>, entry: SyncEntry) -> bool {
    forall|copy: Copy| #[trigger]
        read.contains(copy) && copy.1.command == entry.command && copy.1.payload_present
            ==> entry.admission is Some && copy.1.admission != entry.admission
}

pub open spec fn as_nothing(entry: SyncEntry) -> SyncEntry {
    SyncEntry { admission: Some(NOTHING_ADMISSION), ..entry }
}

/// `after` is `entry`, or the nothing in its place: no report holds a
/// payload of the command that goes with its facts, and the candidate knows
/// of none, nor of a decision.
#[verifier::prophetic]
pub open spec fn may_be_nothing<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    entry: SyncEntry,
    after: SyncEntry,
) -> bool {
    ||| after == entry
    ||| {
        &&& after == as_nothing(entry)
        &&& !committed(entry.phase)
        &&& no_payload(read, entry)
        &&& unknown_to(who, entry.command, entry.admission)
    }
}

/// `entry` is a possible fast decision: a pre-acceptance at the source of a
/// command the selection takes from no copy.
#[verifier::prophetic]
pub open spec fn from_fast<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    source: Ballot,
    c: CommandId,
    entry: SyncEntry,
) -> bool {
    &&& denies(who, c)
    &&& forall|copy: Copy| #[trigger]
        read.contains(copy) && copy.1.command == c ==> !binds(copy, source)
    &&& exists|copy: Copy| #[trigger]
        read.contains(copy) && copy.0.committed_ballot == source && copy.1.command == c
            && votes_fast(copy.1) && as_adopted(c, copy.1, entry)
}

/// Where an entry may come from, before a nothing takes its place.
#[verifier::prophetic]
pub open spec fn has_origin<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    source: Ballot,
    c: CommandId,
    entry: SyncEntry,
) -> bool {
    ||| from_copies(read, source, c, entry)
    ||| from_execution(who, c, entry)
    ||| from_fast(who, read, source, c, entry)
}

/// `a` is no higher than `b`, of one epoch.
pub open spec fn at_most(a: Ballot, b: Ballot) -> bool {
    a.same_epoch_order(b) == Some(Ordering::Less) || a == b
}

/// A report synchronized to `ballot`.
pub open spec fn top(reports: Seq<RecoveryReport>, ballot: Ballot) -> RecoveryReport {
    choose|r: RecoveryReport| #[trigger] reports.contains(r) && r.committed_ballot == ballot
}

/// The source ballot: the highest that a report is synchronized to.
pub open spec fn is_source(reports: Seq<RecoveryReport>, source: Ballot) -> bool {
    &&& exists|r: RecoveryReport| #[trigger] reports.contains(r) && r.committed_ballot == source
    &&& forall|r: RecoveryReport| #[trigger]
        reports.contains(r) ==> at_most(r.committed_ballot, source)
}

/// What a selection takes from the reports and the candidate, before its
/// nothings.
#[verifier::prophetic]
pub open spec fn taken<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    source: Ballot,
    entries: Entries,
) -> bool {
    &&& forall|copy: Copy| #[trigger]
        read.contains(copy) && binds(copy, source) ==> entries.contains_key(copy.1.command)
            && carries(entries[copy.1.command], copy.1)
    &&& forall|c: CommandId| #[trigger]
        entries.contains_key(c) ==> entries[c].command == c && has_origin(
            who,
            read,
            source,
            c,
            entries[c],
        )
}

/// Before the possible fast decisions, each entry is a copy's or the
/// candidate's execution of a command that some copy is of, and none binds.
#[verifier::prophetic]
pub open spec fn carries_no_votes<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    source: Ballot,
    carried: Entries,
) -> bool {
    forall|c: CommandId| #[trigger]
        carried.contains_key(c) ==> from_copies(read, source, c, carried[c]) || from_execution(
            who,
            c,
            carried[c],
        ) && has_copy(read, c) && unbound(read, source, c)
}

/// They hold every copy that binds, and every other command reported that the
/// candidate executed.
#[verifier::prophetic]
pub open spec fn carries_all<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    source: Ballot,
    carried: Entries,
) -> bool {
    forall|copy: Copy| #[trigger]
        read.contains(copy) ==> if binds(copy, source) {
            carried.contains_key(copy.1.command) && carries(carried[copy.1.command], copy.1)
        } else {
            carried.contains_key(copy.1.command) || says(who, copy.1.command, Executed::No)
        }
}

/// `after` is `before` with nothings in the place of some entries.
#[verifier::prophetic]
pub open spec fn some_nothings<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    before: Entries,
    after: Entries,
) -> bool {
    &&& after.dom() == before.dom()
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) ==> may_be_nothing(who, read, before[c], after[c])
}

/// No report holds a payload of `c`, under any facts.
pub open spec fn unheld(read: Seq<Copy>, c: CommandId) -> bool {
    forall|copy: Copy| #[trigger]
        read.contains(copy) && copy.1.command == c ==> !copy.1.payload_present
}

/// Each command that a report holds a payload of is an entry, or proposed
/// again.
pub open spec fn held_are_placed(
    read: Seq<Copy>,
    entries: Entries,
    reproposed: Set<CommandId>,
) -> bool {
    forall|copy: Copy| #[trigger]
        read.contains(copy) && copy.1.payload_present ==> entries.contains_key(copy.1.command)
            || reproposed.contains(copy.1.command)
}

/// `c`, which is no entry, may be decided as nothing.
#[verifier::prophetic]
pub open spec fn may_be_no_entry<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    entries: Entries,
    c: CommandId,
) -> bool {
    &&& unknown_to(who, c, None)
    &&& unheld(read, c)
    &&& !some_waits_on(entries, true, c)
}

/// What is proposed again is no entry, and the candidate did not execute it.
/// What is proposed as nothing, no report holds a payload of, the candidate
/// knows of no decision or payload of, and no entry at COMMIT waits on.
#[verifier::prophetic]
pub open spec fn may_repropose<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    entries: Entries,
    reproposed: Set<CommandId>,
    nothing: Set<CommandId>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        reproposed.contains(c) ==> !entries.contains_key(c) && says(who, c, Executed::No)
    &&& nothing.subset_of(reproposed)
    &&& forall|c: CommandId| #[trigger]
        nothing.contains(c) ==> may_be_no_entry(who, read, entries, c)
}

/// What the steps before the nothings leave: `first` by the source rule,
/// `carried` with the candidate's executions, `after` with some possible fast
/// decisions.
pub proof fn lemma_taken<D: CandidateDecisions>(
    who: &D,
    reports: Seq<RecoveryReport>,
    read: Seq<Copy>,
    source: Ballot,
    named: Map<CommandId, Digest32>,
    supplied: Set<CommandId>,
    first: Entries,
    reproposed: Set<CommandId>,
    carried: Entries,
    candidates: Map<CommandId, &ReportEntry>,
    kept: Set<CommandId>,
    after: Entries,
)
    requires
        forall|copy: Copy| #[trigger] read.contains(copy) <==> copies(reports).contains(copy),
        names_facts(read, Some(source), named),
        all_supplied(read, named, supplied),
        sourced(read, source, first, reproposed),
        executions_carried(who, first, reproposed, carried),
        the_rest_not_executed(who, reproposed, carried, Seq::empty()),
        forall|c: CommandId| #[trigger]
            candidates.contains_key(c) ==> is_candidate(
                who,
                reports,
                source,
                carried,
                c,
                *candidates[c],
            ),
        adopted(carried, candidates, kept, after),
    ensures
        taken(who, copies(reports), source, after),
        may_repropose(
            who,
            copies(reports),
            after,
            reproposed.difference(after.dom()),
            Set::empty(),
        ),
        held_are_placed(copies(reports), after, reproposed.difference(after.dom())),
        carries_no_votes(who, copies(reports), source, carried),
        carries_all(who, copies(reports), source, carried),
        forall|c: CommandId| #[trigger]
            after.contains_key(c) ==> after[c].command == c && (!supplied.contains(c)
                ==> no_payload(copies(reports), after[c])),
{
    let all = copies(reports);
    lemma_copies(reports);
    // What a copy gives stays: neither step replaces an entry.
    assert forall|c: CommandId| #[trigger] first.contains_key(c) implies after.contains_key(c)
        && after[c] == first[c] by {
        assert(carried.contains_key(c));
        assert(!candidates.contains_key(c));
    }
    assert forall|copy: Copy| #[trigger] all.contains(copy) implies if binds(copy, source) {
        carried.contains_key(copy.1.command) && carries(carried[copy.1.command], copy.1)
    } else {
        carried.contains_key(copy.1.command) || says(who, copy.1.command, Executed::No)
    } by {
        assert(read.contains(copy));
        if binds(copy, source) {
            assert(first.contains_key(copy.1.command));
        }
    }
    assert forall|c: CommandId| #[trigger] carried.contains_key(c) implies from_copies(
        all,
        source,
        c,
        carried[c],
    ) || from_execution(who, c, carried[c]) && has_copy(all, c) && unbound(all, source, c) by {
        if first.contains_key(c) {
            assert(from_copies(read, source, c, first[c]));
            lemma_from_same_copies(read, all, source, c, first[c]);
        } else {
            assert(unbound(all, source, c)) by {
                assert forall|copy: Copy| #[trigger]
                    all.contains(copy) && copy.1.command == c implies !binds(copy, source) by {
                    assert(read.contains(copy));
                }
            }
            assert(has_copy(read, c));
            let copy = choose|copy: Copy| #[trigger] read.contains(copy) && copy.1.command == c;
            assert(all.contains(copy));
        }
    }
    assert forall|copy: Copy| #[trigger]
        all.contains(copy) && binds(copy, source) implies after.contains_key(copy.1.command)
        && carries(after[copy.1.command], copy.1) by {
        assert(read.contains(copy));
        assert(first.contains_key(copy.1.command));
    }
    assert forall|c: CommandId| #[trigger] after.contains_key(c) implies after[c].command == c
        && has_origin(who, all, source, c, after[c]) by {
        if first.contains_key(c) {
            assert(from_copies(read, source, c, first[c]));
            lemma_from_same_copies(read, all, source, c, first[c]);
        } else if carried.contains_key(c) {
            assert(!candidates.contains_key(c));
        } else {
            let e = *candidates[c];
            assert(is_candidate(who, reports, source, carried, c, e));
            let r = choose|r: RecoveryReport| #[trigger]
                reported(reports, (r, e)) && r.committed_ballot == source;
            assert(all.contains((r, e)));
            assert forall|copy: Copy| #[trigger]
                all.contains(copy) && copy.1.command == c implies !binds(copy, source) by {
                assert(read.contains(copy));
                assert(!first.contains_key(c));
            }
        }
    }
    assert forall|c: CommandId| #[trigger]
        after.contains_key(c) && !supplied.contains(c) implies no_payload(all, after[c]) by {
        assert(after[c].command == c);
        assert forall|copy: Copy| #[trigger]
            all.contains(copy) && copy.1.command == c
                && copy.1.payload_present implies after[c].admission is Some && copy.1.admission
            != after[c].admission by {
            assert(read.contains(copy));
            assert(!supplies(copy, named));
            assert(named.contains_key(c));
            let facts = choose|other: Copy| #[trigger]
                read.contains(other) && takes(
                    other.1,
                    Some(other.0.committed_ballot) == Some(source),
                ) && other.1.command == c && other.1.admission == Some(named[c]);
            assert(binds(facts, source));
            assert(first.contains_key(c));
        }
    }
    assert forall|copy: Copy| #[trigger]
        all.contains(copy) && copy.1.payload_present implies after.contains_key(copy.1.command)
        || reproposed.difference(after.dom()).contains(copy.1.command) by {
        assert(read.contains(copy));
    }
    assert forall|c: CommandId| #[trigger]
        reproposed.difference(after.dom()).contains(c) implies !after.contains_key(c) && says(
        who,
        c,
        Executed::No,
    ) by {
        assert(!carried.contains_key(c));
    }
}

pub proof fn lemma_from_same_copies(
    read: Seq<Copy>,
    all: Seq<Copy>,
    source: Ballot,
    c: CommandId,
    entry: SyncEntry,
)
    requires
        forall|copy: Copy| #[trigger] read.contains(copy) <==> all.contains(copy),
        from_copies(read, source, c, entry),
    ensures
        from_copies(all, source, c, entry),
{
    let a = choose|a: Copy| #[trigger]
        read.contains(a) && binds(a, source) && a.1.command == c && entry.deps@.to_set()
            == a.1.deps@.to_set();
    assert(all.contains(a));
    if entry.admission is Some {
        let a = choose|a: Copy| #[trigger]
            read.contains(a) && binds(a, source) && a.1.command == c && a.1.admission
                == entry.admission;
        assert(all.contains(a));
    }
    if entry.phase == Phase::Commit {
        let a = choose|a: Copy| #[trigger]
            read.contains(a) && a.1.command == c && committed(a.1.phase);
        assert(all.contains(a));
    }
}

pub proof fn lemma_no_nothings<D: CandidateDecisions>(who: &D, read: Seq<Copy>, entries: Entries)
    ensures
        some_nothings(who, read, entries, entries),
{
}

/// A nothing keeps the dependencies and the phase of the entry it stands for.
pub proof fn lemma_still_waited_on<D: CandidateDecisions>(
    who: &D,
    read: Seq<Copy>,
    before: Entries,
    after: Entries,
)
    requires
        some_nothings(who, read, before, after),
    ensures
        forall|d: CommandId|
            #![trigger some_waits_on(after, true, d)]
            some_waits_on(after, true, d) == some_waits_on(before, true, d),
{
    assert forall|d: CommandId|
        #![trigger some_waits_on(after, true, d)]
        some_waits_on(after, true, d) == some_waits_on(before, true, d) by {
        if some_waits_on(after, true, d) {
            let c = choose|c: CommandId| #[trigger]
                after.contains_key(c) && committed(after[c].phase) && after[c].deps@.contains(d);
            assert(before.contains_key(c));
        }
        if some_waits_on(before, true, d) {
            let c = choose|c: CommandId| #[trigger]
                before.contains_key(c) && committed(before[c].phase) && before[c].deps@.contains(d);
            assert(after.contains_key(c));
        }
    }
}

/// The selection is what the reports and the candidate's executions give,
/// `carried`, with the possible fast decisions `rule` keeps, `before`, with its
/// nothings.
#[verifier::prophetic]
pub open spec fn selects<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    before: Entries,
    decision: SyncDecision,
) -> bool {
    &&& is_source(reports, decision.source_ballot)
    &&& carries_no_votes(who, copies(reports), decision.source_ballot, carried)
    &&& carries_all(who, copies(reports), decision.source_ballot, carried)
    &&& rule.adds(who, policy, reports, decision.source_ballot, carried, before)
    &&& taken(who, copies(reports), decision.source_ballot, before)
    &&& some_nothings(who, copies(reports), before, decision.entries@)
    &&& may_repropose(
        who,
        copies(reports),
        decision.entries@,
        decision.reproposed@,
        decision.nothing@,
    )
}

pub open spec fn reporters(reports: Seq<RecoveryReport>) -> Set<ReplicaId> {
    reports.map_values(|r: RecoveryReport| r.replica).to_set()
}

/// What `select_counted` returns.
#[verifier::prophetic]
pub open spec fn selected<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    decision: SyncDecision,
) -> bool {
    &&& policy.slow_quorum(reporters(reports))
    &&& decision.ballot == policy.ballot
    &&& exists|carried: Entries, rule: FastRule<'_>, before: Entries|
        selects(who, policy, reports, carried, rule, before, decision)
}

/// The selection decides no command as nothing: every nothing that it carries
/// is one that a copy already named.
#[verifier::prophetic]
pub open spec fn decides_no_nothing<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    decision: SyncDecision,
) -> bool {
    &&& decision.nothing@ == Set::<CommandId>::empty()
    &&& exists|carried: Entries, rule: FastRule<'_>| #[trigger]
        selects(who, policy, reports, carried, rule, decision.entries@, decision)
}

// ---- A slow decision ----
/// A decision that a majority's adoptions made: `voted` hold `command` at
/// ACCEPT at `ballot`, each on a durable payload row.
pub ghost struct SlowDecision {
    pub command: CommandId,
    pub deps: Set<CommandId>,
    pub facts: Digest32,
    pub ballot: Ballot,
    pub voted: Set<ReplicaId>,
}

impl SlowDecision {
    /// These are the decision's own dependencies, and its facts if any are
    /// named: a replica names none where the Sync that gave it the command
    /// named none and no payload has arrived.
    pub open spec fn holds(self, deps: Seq<CommandId>, admission: Option<Digest32>) -> bool {
        &&& deps.to_set() == self.deps
        &&& admission is Some ==> admission == Some(self.facts)
    }

    pub open spec fn held_by(self, report: RecoveryReport) -> bool {
        exists|e: ReportEntry| #[trigger]
            report.entries@.contains(e) && e.command == self.command && accepted(e.phase)
    }

    /// Held, with the payload row its adoption rests on. A nothing has none.
    pub open spec fn backed_by(self, report: RecoveryReport) -> bool {
        exists|e: ReportEntry| #[trigger]
            report.entries@.contains(e) && e.command == self.command && accepted(e.phase)
                && e.admission == Some(self.facts) && (e.payload_present || self.facts
                == NOTHING_ADMISSION)
    }

    /// The report has the payload row that an adoption rests on, whatever its
    /// voter's record is by now. A nothing has none.
    pub open spec fn paid_by(self, report: RecoveryReport) -> bool {
        exists|e: ReportEntry| #[trigger]
            report.entries@.contains(e) && e.command == self.command && e.admission == Some(
                self.facts,
            ) && (e.payload_present || self.facts == NOTHING_ADMISSION)
    }

    /// A copy that the selection takes names the facts.
    pub open spec fn named_in(self, reports: Seq<RecoveryReport>, source: Ballot) -> bool {
        exists|copy: Copy| #[trigger]
            reported(reports, copy) && binds(copy, source) && copy.1.command == self.command
                && copy.1.admission is Some
    }

    /// The candidate executed the command.
    #[verifier::prophetic]
    pub open spec fn executed_by<D: CandidateDecisions>(self, who: &D) -> bool {
        !says(who, self.command, Executed::No)
    }

    /// The reports still show it: each of its voters that reports has its
    /// payload, and each report from the source holds the command, if that is
    /// a later ballot than the decision's or the voter is one of its own.
    pub open spec fn shown(self, reports: Seq<RecoveryReport>, source: Ballot) -> bool {
        forall|r: RecoveryReport| #[trigger]
            reports.contains(r) ==> {
                &&& self.voted.contains(r.replica) ==> self.paid_by(r)
                &&& r.committed_ballot == source && (self.ballot != source || self.voted.contains(
                    r.replica,
                )) ==> self.held_by(r)
            }
    }

    /// A reporter holds it decided.
    pub open spec fn committed_in(self, reports: Seq<RecoveryReport>) -> bool {
        exists|copy: Copy| #[trigger]
            reported(reports, copy) && copy.1.command == self.command && committed(copy.1.phase)
    }

    /// The Sync of the source ballot left the command out: nothing at that
    /// ballot accepted it or may have voted for it, and a reporter holds a
    /// commit that waits on it.
    pub open spec fn left_out(self, reports: Seq<RecoveryReport>, source: Ballot) -> bool {
        &&& exists|copy: Copy| #[trigger]
            reported(reports, copy) && committed(copy.1.phase) && copy.1.deps@.contains(
                self.command,
            )
        &&& forall|copy: Copy| #[trigger]
            reported(reports, copy) && copy.1.command == self.command && copy.0.committed_ballot
                == source ==> committed(copy.1.phase) || !accepted(copy.1.phase) && !votes_fast(
                copy.1,
            )
    }

    /// `H(reports)` for this decision: what the replicas leave in the reports
    /// of a command they decided, by design Section 4.9.
    #[verifier::prophetic]
    pub open spec fn recorded<D: CandidateDecisions>(
        self,
        who: &D,
        reports: Seq<RecoveryReport>,
        source: Ballot,
    ) -> bool {
        // A voter of the decision was synchronized to its ballot.
        &&& forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && self.voted.contains(r.replica) ==> at_most(
                self.ballot,
                r.committed_ballot,
            )
        // One ballot proposes a command once, and each later one keeps it: what
        // the selection takes of it is this decision.
        &&& forall|copy: Copy| #[trigger]
            reported(reports, copy) && copy.1.command == self.command && binds(copy, source)
                ==> self.holds(
                copy.1.deps@,
                copy.1.admission,
            )
        // Whoever executes it executes this decision.
        &&& forall|deps: Set<CommandId>, admission: Option<Digest32>|
            #![trigger says(who, self.command, Executed::With { deps, admission })]
            says(who, self.command, Executed::With { deps, admission }) ==> deps == self.deps
                && admission == Some(self.facts)
        &&& self.executed_by(who) ==> !denies(
            who,
            self.command,
        )
        // Case 1, case 2, and the link that `Follower::selection_gap` checks.
        &&& self.executed_by(who) || self.committed_in(reports) || self.shown(reports, source)
            || self.left_out(reports, source)
    }
}

pub proof fn lemma_ballots(a: Ballot, b: Ballot, c: Ballot)
    ensures
        at_most(a, b) && at_most(b, c) ==> at_most(a, c),
        at_most(a, b) && at_most(b, a) ==> a == b,
        at_most(a, a),
        a.epoch == b.epoch ==> at_most(a, b) || at_most(b, a),
        a.same_epoch_order(b) == Some(Ordering::Greater) <==> at_most(b, a) && a != b,
        a.same_epoch_order(b) == Some(Ordering::Equal) <==> a == b,
{
    assert(obeys_cmp::<ReplicaId>());
    assert(obeys_cmp_concrete_eq::<ReplicaId>());
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_partial_cmp_spec_properties);
    let (x, y, z) = (a.leader, b.leader, c.leader);
    assert(x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)));
    assert(y.partial_cmp_spec(&x) == Some(y.cmp_spec(&x)));
    assert(y.partial_cmp_spec(&z) == Some(y.cmp_spec(&z)));
    assert(x.partial_cmp_spec(&z) == Some(x.cmp_spec(&z)));
}

/// A slow decision survives a selection (S2). It is never decided as nothing.
/// If the selection carries the command, it carries this decision of it, and
/// names its facts wherever a copy that the selection takes does. If
/// not, whether or not the selection proposes the command again, the candidate
/// executed it, or an entry at COMMIT waits on it and the candidate, holding
/// no decision of it, is refused as behind (`Follower::selection_gap`). What
/// the candidate executed is not proposed again.
pub proof fn theorem_a_slow_decision_survives<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    decision: SyncDecision,
    slow: SlowDecision,
)
    requires
        selected(who, policy, reports, decision),
        policy.slow_quorum(slow.voted),
        slow.recorded(who, reports, decision.source_ballot),
    ensures
        slow.executed_by(who) ==> !decision.reproposed@.contains(slow.command),
        !decision.nothing@.contains(slow.command),
        decision.entries@.contains_key(slow.command) ==> slow.holds(
            decision.entries@[slow.command].deps@,
            decision.entries@[slow.command].admission,
        ),
        slow.named_in(reports, decision.source_ballot) ==> decision.entries@.contains_key(
            slow.command,
        ) && decision.entries@[slow.command].admission == Some(slow.facts),
        decision.entries@.contains_key(slow.command) || slow.executed_by(who) || some_waits_on(
            decision.entries@,
            true,
            slow.command,
        ),
{
    let source = decision.source_ballot;
    let read = copies(reports);
    let c = slow.command;
    let (carried, rule, before) = choose|carried: Entries, rule: FastRule<'_>, before: Entries|
        selects(who, policy, reports, carried, rule, before, decision);
    let entries = decision.entries@;
    lemma_copies(reports);
    let voter = theorem_majorities_meet(policy.voters, slow.voted, reporters(reports));
    let met = lemma_reporter(reports, voter);
    let top = top(reports, source);
    lemma_ballots(slow.ballot, met.committed_ballot, source);
    lemma_ballots(met.committed_ballot, source, slow.ballot);
    assert(at_most(slow.ballot, source));
    // What the selection takes from a copy is this decision.
    assert forall|copy: Copy| #[trigger]
        read.contains(copy) && binds(copy, source) && copy.1.command == c implies slow.holds(
        copy.1.deps@,
        copy.1.admission,
    ) by {
        assert(reported(reports, copy));
    }
    if slow.committed_in(reports) {
        let copy = choose|copy: Copy| #[trigger]
            reported(reports, copy) && copy.1.command == c && committed(copy.1.phase);
        assert(read.contains(copy) && binds(copy, source));
        assert(before.contains_key(c));
        assert(entries.contains_key(c));
    } else if !slow.executed_by(who) && slow.shown(reports, source) {
        let held = if met.committed_ballot == source {
            met
        } else {
            lemma_ballots(source, met.committed_ballot, source);
            top
        };
        let e = choose|e: ReportEntry| #[trigger]
            held.entries@.contains(e) && e.command == c && accepted(e.phase);
        assert(slow.held_by(held));
        assert(reported(reports, (held, e)));
        assert(read.contains((held, e)));
        assert(binds((held, e), source));
        assert(before.contains_key(c));
        assert(entries.contains_key(c));
        let row = choose|e: ReportEntry| #[trigger]
            met.entries@.contains(e) && e.command == c && e.admission == Some(slow.facts) && (
            e.payload_present || slow.facts == NOTHING_ADMISSION);
        assert(read.contains((met, row)));
        assert(may_be_nothing(who, read, before[c], entries[c]));
    }
    if !slow.executed_by(who) && slow.left_out(reports, source) {
        let copy = choose|copy: Copy| #[trigger]
            reported(reports, copy) && committed(copy.1.phase) && copy.1.deps@.contains(c);
        let waits = copy.1.command;
        assert(read.contains(copy) && binds(copy, source));
        assert(before.contains_key(waits));
        assert(before[waits].deps@.to_set().contains(c));
        assert(entries.contains_key(waits));
        assert(entries[waits].deps@.contains(c));
        assert(some_waits_on(entries, true, c));
    }
    if entries.contains_key(c) {
        assert(before.contains_key(c));
        assert(has_origin(who, read, source, c, before[c]));
        assert(may_be_nothing(who, read, before[c], entries[c]));
    }
    if slow.named_in(reports, source) {
        let copy = choose|copy: Copy| #[trigger]
            reported(reports, copy) && binds(copy, source) && copy.1.command == c
                && copy.1.admission is Some;
        assert(read.contains(copy));
        assert(carries(before[c], copy.1));
        assert(may_be_nothing(who, read, before[c], entries[c]));
    }
}

} // verus!
