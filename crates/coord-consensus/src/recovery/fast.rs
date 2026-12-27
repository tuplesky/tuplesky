//! What a selection keeps of the possible fast decisions, and why it orders
//! what it carries (task-d138; design Sections 4.2 and 4.9).
#![allow(missing_docs)]

use vstd::prelude::*;

use super::order::proof::*;
use super::proof::*;
use super::selection::*;
use super::*;
use crate::quorum::proof::wrapped;

verus! {

broadcast use laws;
// ---- What the reports hold of the fast path ----

/// `records` has of each report a record of every command it lists.
pub open spec fn reads_records(reports: Seq<RecoveryReport>, records: Seq<Records<'_>>) -> bool {
    &&& records.len() == reports.len()
    &&& forall|i: int, c: CommandId|
        #![trigger records[i].contains_key(c)]
        0 <= i < records.len() ==> (records[i].contains_key(c) <==> lists(reports[i], c)) && (
        records[i].contains_key(c) ==> records[i][c].command == c && reports[i].entries@.contains(
            *records[i][c],
        ))
}

pub open spec fn lists(report: RecoveryReport, c: CommandId) -> bool {
    exists|e: ReportEntry| #[trigger] report.entries@.contains(e) && e.command == c
}

/// A configuration of the source ballot, of the voters of `policy`.
pub open spec fn is_of_source(policy: Policy, source: Ballot, at: Policy) -> bool {
    &&& at.valid()
    &&& at.ballot == source
    &&& at.voters == policy.voters
}

/// The report is of a member of the fast set, synchronized to the source.
pub open spec fn may_have_voted(at: Policy, source: Ballot, report: RecoveryReport) -> bool {
    report.committed_ballot == source && at.fast_set.contains(report.replica)
}

/// A vote for a fast decision: what each member that cast it holds.
pub ghost struct FastVote {
    pub command: CommandId,
    pub deps: Set<CommandId>,
    pub facts: Digest32,
    pub path: Digest32,
}

impl FastVote {
    pub open spec fn is(self, e: ReportEntry) -> bool {
        &&& e.command == self.command
        &&& votes_fast(e)
        &&& e.deps@.to_set() == self.deps
        &&& e.admission == Some(self.facts)
        &&& e.path == self.path
    }

    /// The report holds the command, and only by this vote.
    pub open spec fn cast_in(self, report: RecoveryReport) -> bool {
        &&& lists(report, self.command)
        &&& forall|e: ReportEntry| #[trigger]
            report.entries@.contains(e) && e.command == self.command ==> self.is(e)
    }

    /// Every member of the fast set that reports at the source cast it.
    pub open spec fn cast(self, reports: Seq<RecoveryReport>, source: Ballot, at: Policy) -> bool {
        forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && may_have_voted(at, source, r) ==> self.cast_in(r)
    }
}

/// The candidate may say that it decided `c`.
#[verifier::prophetic]
pub open spec fn affirms<D: CandidateDecisions>(who: &D, c: CommandId) -> bool {
    call_ensures(D::decided, (who, &c), true)
}

/// The board's candidates are all that may have been decided fast: under C2,
/// the class of every ballot a voter runs, each vote that all the reporting
/// members of the fast set cast is one, unless it is an entry or the new
/// leader decided it.
#[verifier::prophetic]
pub open spec fn finds_votes<D: CandidateDecisions>(
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    entries: Entries,
    candidates: Map<CommandId, &ReportEntry>,
) -> bool {
    forall|vote: FastVote| #[trigger]
        vote.cast(reports, source, at) && at.class == FastQuorumClass::C2 && !entries.contains_key(
            vote.command,
        ) ==> affirms(who, vote.command) || candidates.contains_key(vote.command) && vote.is(
            *candidates[vote.command],
        )
}

/// The command of a candidate, an entry of report `m`, was voted for by each
/// reporting member of the fast set, alike: `m` is of one of them.
pub open spec fn is_voted(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    records: Seq<Records<'_>>,
    c: CommandId,
    of: (&ReportEntry, int),
) -> bool {
    let (e, m) = of;
    &&& 0 <= m < reports.len()
    &&& may_have_voted(at, source, reports[m])
    &&& reports[m].entries@.contains(*e)
    &&& e.command == c
    &&& votes_fast(*e)
    &&& at.class == FastQuorumClass::C2 ==> forall|i: int|
        0 <= i < reports.len() && may_have_voted(at, source, #[trigger] reports[i])
            ==> records[i].contains_key(c) && votes_alike(*e, *records[i][c])
}

/// Each candidate is.
pub open spec fn all_voted(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    records: Seq<Records<'_>>,
    candidates: Map<CommandId, (&ReportEntry, int)>,
) -> bool {
    forall|c: CommandId| #[trigger]
        candidates.contains_key(c) ==> is_voted(reports, source, at, records, c, candidates[c])
}

/// All candidates are of one report.
pub open spec fn of_one_report(candidates: Map<CommandId, (&ReportEntry, int)>) -> bool {
    forall|a: CommandId, b: CommandId| #[trigger]
        candidates.contains_key(a) && #[trigger] candidates.contains_key(b) ==> candidates[a].1
            == candidates[b].1
}

/// ... named by its place among `reporters`: the first, where all of them must
/// have voted alike.
pub open spec fn found_voted(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    reporters: Seq<usize>,
    records: Seq<Records<'_>>,
    candidates: Map<CommandId, (&ReportEntry, usize)>,
) -> bool {
    forall|c: CommandId| #[trigger]
        candidates.contains_key(c) ==> candidates[c].1 < reporters.len() && (at.class
            == FastQuorumClass::C2 ==> candidates[c].1 == 0) && is_voted(
            reports,
            source,
            at,
            records,
            c,
            (candidates[c].0, reporters[candidates[c].1 as int] as int),
        )
}

/// What a selection does of the possible fast decisions.
pub ghost enum FastRule<'a> {
    /// The source ballot has no configuration among these voters.
    NoSource,
    /// No member of its fast set reported at the source.
    NoReport { at: Policy },
    /// `kept` is what the order check leaves of the board's candidates.
    Checked { at: Policy, board: Board<'a>, kept: Set<CommandId> },
}

pub open spec fn entries_of<'a>(candidates: Map<CommandId, (&'a ReportEntry, int)>) -> Map<
    CommandId,
    &'a ReportEntry,
> {
    candidates.map_values(|of: (&'a ReportEntry, int)| of.0)
}

impl<'a> FastRule<'a> {
    /// The configuration of the source ballot that the rule read.
    pub open spec fn source(self) -> Option<Policy> {
        match self {
            FastRule::NoSource => None,
            FastRule::NoReport { at } => Some(at),
            FastRule::Checked { at, .. } => Some(at),
        }
    }

    /// The rule takes the selection from `carried` to `before`.
    #[verifier::prophetic]
    pub open spec fn adds<D: CandidateDecisions>(
        self,
        who: &D,
        policy: Policy,
        reports: Seq<RecoveryReport>,
        source: Ballot,
        carried: Entries,
        before: Entries,
    ) -> bool {
        match self {
            FastRule::NoSource => {
                &&& !policy.voters.contains(source.leader) || source.epoch != policy.epoch
                &&& before == carried
            },
            FastRule::NoReport { at } => {
                &&& is_of_source(policy, source, at)
                &&& forall|r: RecoveryReport| #[trigger]
                    reports.contains(r) ==> !may_have_voted(at, source, r)
                &&& before == carried
            },
            FastRule::Checked { at, board, kept } => {
                &&& is_of_source(policy, source, at)
                &&& board.entries == carried
                &&& reads_records(reports, board.records)
                &&& board.told_by(who)
                &&& board.leaves(who, kept)
                &&& finds_votes(who, reports, source, at, carried, entries_of(board.candidates))
                &&& all_voted(reports, source, at, board.records, board.candidates)
                &&& at.class == FastQuorumClass::C2 ==> of_one_report(board.candidates)
                &&& forall|c: CommandId| #[trigger]
                    board.candidates.contains_key(c) ==> !carried.contains_key(c) && denies(who, c)
                &&& adopted(carried, entries_of(board.candidates), kept, before)
            },
        }
    }
}

#[verifier::prophetic]
pub open spec fn some_rule_adds<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    carried: Entries,
    before: Entries,
) -> bool {
    exists|rule: FastRule<'_>| #[trigger] rule.adds(who, policy, reports, source, carried, before)
}

/// The first `count` reports that may have voted have their place.
pub open spec fn placed(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    count: int,
    reporters: Seq<usize>,
) -> bool {
    &&& forall|j: int|
        0 <= j < reporters.len() ==> is_member(reports, source, at, #[trigger] reporters[j])
    &&& forall|i: int|
        0 <= i < count && may_have_voted(at, source, #[trigger] reports[i]) ==> has_place(
            reporters,
            i,
        )
}

/// ... among `reporters`.
pub open spec fn has_place(reporters: Seq<usize>, i: int) -> bool {
    exists|j: int| 0 <= j < reporters.len() && #[trigger] reporters[j] == i
}

/// Report `i` is of a member that may have voted.
pub open spec fn is_member(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    i: usize,
) -> bool {
    i < reports.len() && may_have_voted(at, source, reports[i as int])
}

/// Each candidate is an entry of the report it names.
pub open spec fn of_members(
    reports: Seq<RecoveryReport>,
    reporters: Seq<usize>,
    candidates: Map<CommandId, (&ReportEntry, usize)>,
) -> bool {
    forall|c: CommandId| #[trigger]
        candidates.contains_key(c) ==> {
            let (e, at) = candidates[c];
            &&& e.command == c
            &&& at < reporters.len()
            &&& reports[reporters[at as int] as int].entries@.contains(*e)
        }
}

pub open spec fn entries_found<'a>(candidates: Map<CommandId, (&'a ReportEntry, usize)>) -> Map<
    CommandId,
    &'a ReportEntry,
> {
    candidates.map_values(|of: (&'a ReportEntry, usize)| of.0)
}

/// Of the votes that all cast, those for a command of `read` are found.
#[verifier::prophetic]
pub open spec fn finds_read<D: CandidateDecisions>(
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    entries: Entries,
    read: Seq<ReportEntry>,
    candidates: Map<CommandId, &ReportEntry>,
) -> bool {
    forall|vote: FastVote, e: ReportEntry|
        #![trigger vote.cast(reports, source, at), read.contains(e)]
        vote.cast(reports, source, at) && at.class == FastQuorumClass::C2 && !entries.contains_key(
            vote.command,
        ) && read.contains(e) && e.command == vote.command ==> affirms(who, vote.command)
            || candidates.contains_key(vote.command) && vote.is(*candidates[vote.command])
}

/// The record at the place `j` counts with `e`.
pub open spec fn alike_at(
    reporters: Seq<usize>,
    records: Seq<Records<'_>>,
    e: ReportEntry,
    j: int,
) -> bool {
    let held = records[reporters[j] as int];
    held.contains_key(e.command) && votes_alike(e, *held[e.command])
}

/// `members` are the places of those that count with `e`: all places if all of
/// them do, and else fewer.
pub open spec fn all_places(
    reporters: Seq<usize>,
    records: Seq<Records<'_>>,
    e: ReportEntry,
    count: int,
    members: Seq<usize>,
) -> bool {
    &&& (forall|j: int| 0 <= j < count ==> #[trigger] alike_at(reporters, records, e, j))
        ==> members == Seq::new(count as nat, |j: int| j as usize)
    &&& members.len() <= count
    &&& members.len() == count ==> forall|j: int|
        0 <= j < count ==> #[trigger] alike_at(reporters, records, e, j)
}

pub proof fn lemma_places_next(
    reporters: Seq<usize>,
    records: Seq<Records<'_>>,
    e: ReportEntry,
    count: int,
    members: Seq<usize>,
)
    requires
        0 <= count < reporters.len() <= usize::MAX,
        all_places(reporters, records, e, count, members),
    ensures
        if alike_at(reporters, records, e, count) {
            all_places(reporters, records, e, count + 1, members.push(count as usize))
        } else {
            all_places(reporters, records, e, count + 1, members)
        },
{
    if forall|j: int| 0 <= j < count + 1 ==> #[trigger] alike_at(reporters, records, e, j) {
        assert(members.push(count as usize) =~= Seq::new((count + 1) as nat, |j: int| j as usize));
    }
}

/// `records` has one of `read` for each command it names.
pub open spec fn records_read(read: Seq<ReportEntry>, records: Records<'_>) -> bool {
    &&& forall|c: CommandId| #[trigger]
        records.contains_key(c) ==> records[c].command == c && read.contains(*records[c])
    &&& forall|e: ReportEntry| #[trigger] read.contains(e) ==> records.contains_key(e.command)
}

/// One more report, whose place is added if its member may have voted.
pub proof fn lemma_placed_next(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    count: int,
    reporters: Seq<usize>,
)
    requires
        0 <= count < reports.len() <= usize::MAX,
        placed(reports, source, at, count, reporters),
    ensures
        if may_have_voted(at, source, reports[count]) {
            placed(reports, source, at, count + 1, reporters.push(count as usize))
        } else {
            placed(reports, source, at, count + 1, reporters)
        },
{
    let more = reporters.push(count as usize);
    assert(more[reporters.len() as int] == count);
    assert forall|i: int| #[trigger] has_place(reporters, i) implies has_place(more, i) by {
        let j = choose|j: int| 0 <= j < reporters.len() && #[trigger] reporters[j] == i;
        assert(more[j] == i);
    }
}

/// What all places count with, each member that may have voted does.
pub proof fn lemma_all_voted(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    reporters: Seq<usize>,
    records: Seq<Records<'_>>,
    e: ReportEntry,
    all: bool,
)
    requires
        placed(reports, source, at, reports.len() as int, reporters),
        all ==> forall|j: int|
            0 <= j < reporters.len() ==> #[trigger] alike_at(reporters, records, e, j),
    ensures
        all ==> forall|i: int|
            0 <= i < reports.len() && may_have_voted(at, source, #[trigger] reports[i])
                ==> records[i].contains_key(e.command) && votes_alike(e, *records[i][e.command]),
{
    assert forall|i: int|
        all && 0 <= i < reports.len() && may_have_voted(
            at,
            source,
            #[trigger] reports[i],
        ) implies records[i].contains_key(e.command) && votes_alike(e, *records[i][e.command]) by {
        assert(has_place(reporters, i));
        let j = choose|j: int| 0 <= j < reporters.len() && #[trigger] reporters[j] == i;
        assert(alike_at(reporters, records, e, j));
    }
}

/// A member's report holds a vote that all cast alike.
pub proof fn lemma_all_alike(
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    reporters: Seq<usize>,
    records: Seq<Records<'_>>,
    vote: FastVote,
    e: ReportEntry,
)
    requires
        vote.cast(reports, source, at),
        vote.is(e),
        reads_records(reports, records),
        forall|j: int|
            0 <= j < reporters.len() ==> is_member(reports, source, at, #[trigger] reporters[j]),
    ensures
        forall|j: int| 0 <= j < reporters.len() ==> #[trigger] alike_at(reporters, records, e, j),
{
    assert forall|j: int| 0 <= j < reporters.len() implies #[trigger] alike_at(
        reporters,
        records,
        e,
        j,
    ) by {
        assert(is_member(reports, source, at, reporters[j]));
        let report = reports[reporters[j] as int];
        assert(reports.contains(report));
        assert(vote.cast_in(report));
        assert(records[reporters[j] as int].contains_key(e.command));
    }
}

/// The entry `e` of the first member is read: the vote it may be is found.
pub proof fn lemma_found_next<D: CandidateDecisions>(
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    entries: Entries,
    reporters: Seq<usize>,
    read: Seq<ReportEntry>,
    e: ReportEntry,
    before: Map<CommandId, (&ReportEntry, usize)>,
    after: Map<CommandId, (&ReportEntry, usize)>,
)
    requires
        finds_read(who, reports, source, at, entries, read, entries_found(before)),
        of_members(reports, reporters, before),
        forall|j: int|
            0 <= j < reporters.len() ==> is_member(reports, source, at, #[trigger] reporters[j]),
        after == before || !before.contains_key(e.command) && after.contains_key(e.command)
            && *after[e.command].0 == e && forall|c: CommandId| #[trigger]
            before.contains_key(c) ==> after.contains_key(c) && after[c] == before[c],
        reporters.len() > 0,
        reports[reporters[0] as int].entries@.contains(e),
        forall|vote: FastVote| #[trigger]
            vote.cast(reports, source, at) && at.class == FastQuorumClass::C2 && vote.is(e)
                ==> entries.contains_key(e.command) || affirms(who, e.command)
                || after.contains_key(e.command),
    ensures
        finds_read(who, reports, source, at, entries, read.push(e), entries_found(after)),
{
    lemma_push_contains(read, e);
    assert forall|vote: FastVote, x: ReportEntry|
        #![trigger vote.cast(reports, source, at), read.push(e).contains(x)]
        vote.cast(reports, source, at) && at.class == FastQuorumClass::C2 && !entries.contains_key(
            vote.command,
        ) && read.push(e).contains(x) && x.command == vote.command implies affirms(
        who,
        vote.command,
    ) || entries_found(after).contains_key(vote.command) && vote.is(
        *entries_found(after)[vote.command],
    ) by {
        if read.contains(x) {
            assert(affirms(who, vote.command) || entries_found(before).contains_key(vote.command));
        } else {
            let first = reports[reporters[0] as int];
            assert(is_member(reports, source, at, reporters[0]));
            assert(reports.contains(first));
            assert(vote.cast_in(first));
            assert(vote.is(e));
            if before.contains_key(e.command) {
                let (held, place) = before[e.command];
                let report = reports[reporters[place as int] as int];
                assert(is_member(reports, source, at, reporters[place as int]));
                assert(reports.contains(report));
                assert(vote.cast_in(report));
                assert(report.entries@.contains(*held));
            }
        }
    }
}

/// The first member's report is read.
pub proof fn lemma_found_all<D: CandidateDecisions>(
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    at: Policy,
    entries: Entries,
    first: usize,
    candidates: Map<CommandId, &ReportEntry>,
)
    requires
        is_member(reports, source, at, first),
        finds_read(who, reports, source, at, entries, reports[first as int].entries@, candidates),
    ensures
        finds_votes(who, reports, source, at, entries, candidates),
{
    let report = reports[first as int];
    assert(reports.contains(report));
    assert forall|vote: FastVote| #[trigger]
        vote.cast(reports, source, at) && at.class == FastQuorumClass::C2 && !entries.contains_key(
            vote.command,
        ) implies affirms(who, vote.command) || candidates.contains_key(vote.command) && vote.is(
        *candidates[vote.command],
    ) by {
        assert(vote.cast_in(report));
        let e = choose|e: ReportEntry| #[trigger]
            report.entries@.contains(e) && e.command == vote.command;
        assert(report.entries@.contains(e));
    }
}

/// What the board says of the candidates is what was found.
pub(crate) proof fn lemma_board_of(
    entries: Entries,
    from_below: Set<CommandId>,
    fast: FastCandidates<'_>,
    undecided: Set<CommandId>,
)
    ensures
        entries_of(board(entries, from_below, fast, undecided).candidates) == entries_found(
            fast.candidates@,
        ),
        board(entries, from_below, fast, undecided).candidates.dom() == fast.candidates@.dom(),
{
    assert(entries_of(board(entries, from_below, fast, undecided).candidates) =~= entries_found(
        fast.candidates@,
    ));
    assert(board(entries, from_below, fast, undecided).candidates.dom() =~= fast.candidates@.dom());
}

// ---- A selection has no cycle ----
/// If what a selection carries from the reports and the new leader has no
/// cycle, neither has the selection: no possible fast decision it keeps is on
/// one, and a nothing keeps the dependencies of the entry it stands for (S4).
/// So no entry is stuck, and `entry_order` returns an order.
pub proof fn theorem_a_selection_has_no_cycle<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    before: Entries,
    decision: SyncDecision,
)
    requires
        selects(who, policy, reports, carried, rule, before, decision),
        !exists|cycle: Seq<CommandId>| is_cycle(carried, cycle),
    ensures
        !exists|cycle: Seq<CommandId>| is_cycle(decision.entries@, cycle),
        forall|stuck: Seq<CommandId>| !#[trigger] is_stuck(decision.entries@, stuck),
{
    let entries = decision.entries@;
    if exists|cycle: Seq<CommandId>| is_cycle(entries, cycle) {
        let cycle = choose|cycle: Seq<CommandId>| is_cycle(entries, cycle);
        assert forall|i: int| 0 <= i < cycle.len() implies {
            &&& before.contains_key(#[trigger] cycle[i])
            &&& before.contains_key(next_in(cycle, i))
            &&& before[cycle[i]].deps@.contains(next_in(cycle, i))
        } by {
            assert(may_be_nothing(who, copies(reports), before[cycle[i]], entries[cycle[i]]));
        }
        match rule {
            FastRule::Checked { at, board, kept } => {
                if exists|i: int|
                    0 <= i < cycle.len() && !carried.contains_key(#[trigger] cycle[i]) {
                    let i = choose|i: int|
                        0 <= i < cycle.len() && !carried.contains_key(#[trigger] cycle[i]);
                    lemma_selected_deps(board, kept, before);
                    assert forall|k: int| 0 <= k < cycle.len() implies #[trigger] goes_round(
                        board.selection(kept),
                        cycle,
                        k,
                    ) by {
                        assert(before.contains_key(cycle[k]));
                    }
                    lemma_round(board.selection(kept), cycle, i, cycle.len() as int);
                    assert(board.before(kept, cycle[i], cycle[i]));
                    assert(kept.contains(cycle[i]));
                }
            },
            _ => {},
        }
        assert forall|i: int| 0 <= i < cycle.len() implies carried.contains_key(#[trigger] cycle[i])
            && needs(carried, cycle[i]).contains(next_in(cycle, i)) by {
            assert(carried.contains_key(next_in(cycle, i)));
        }
        assert(is_cycle(carried, cycle));
    }
    assert forall|stuck: Seq<CommandId>| !#[trigger] is_stuck(entries, stuck) by {
        theorem_an_order_unless_a_cycle(entries, Seq::empty(), stuck);
    }
}

/// The selection the order check read is the one that is kept.
pub proof fn lemma_selected_deps(board: Board<'_>, kept: Set<CommandId>, before: Entries)
    requires
        adopted(board.entries, entries_of(board.candidates), kept, before),
        kept.subset_of(board.candidates.dom()),
        forall|c: CommandId| #[trigger]
            board.candidates.contains_key(c) ==> !board.entries.contains_key(c),
    ensures
        forall|c: CommandId| #[trigger]
            before.contains_key(c) ==> board.selection(kept)(c) is Some && forall|d: CommandId|
             #[trigger]
                before[c].deps@.contains(d) ==> board.selection(kept)(c)->0.contains(d),
        forall|c: CommandId| #[trigger]
            before.contains_key(c) && !board.entries.contains_key(c) ==> kept.contains(c),
{
    assert forall|c: CommandId| #[trigger] before.contains_key(c) implies board.selection(kept)(
        c,
    ) is Some && forall|d: CommandId| #[trigger]
        before[c].deps@.contains(d) ==> board.selection(kept)(c)->0.contains(d) by {
        if !board.entries.contains_key(c) {
            let e = *board.candidates[c].0;
            assert(as_adopted(c, e, before[c]));
            assert forall|d: CommandId| #[trigger]
                before[c].deps@.contains(d) implies e.deps@.contains(d) by {
                assert(before[c].deps@.to_set().contains(d));
                assert(e.deps@.to_set().contains(d));
            }
        }
    }
}

/// The command at `i` of the cycle leads to the next.
pub open spec fn goes_round(graph: Graph, cycle: Seq<CommandId>, i: int) -> bool {
    leads(graph, cycle[i], next_in(cycle, i))
}

/// The command `steps` after `i` on a cycle is reachable from `i`.
proof fn lemma_round(graph: Graph, cycle: Seq<CommandId>, i: int, steps: int)
    requires
        0 <= i < cycle.len(),
        1 <= steps <= cycle.len(),
        forall|k: int| 0 <= k < cycle.len() ==> #[trigger] goes_round(graph, cycle, k),
    ensures
        reachable(graph, graph(cycle[i])->0, cycle[wrapped(i, steps, cycle.len() as int)]),
    decreases steps,
{
    if steps == 1 {
        assert(goes_round(graph, cycle, i));
        lemma_reach_first(graph, graph(cycle[i])->0, next_in(cycle, i));
    } else {
        lemma_round(graph, cycle, i, steps - 1);
        let at = wrapped(i, steps - 1, cycle.len() as int);
        assert(goes_round(graph, cycle, at));
        lemma_reach_on(graph, graph(cycle[i])->0, cycle[at], next_in(cycle, at));
    }
}

// ---- A fast decision ----
/// A decision that a fast quorum's votes made at `ballot`: `voted` acknowledged
/// one proposal alike, each on a durable payload row.
pub ghost struct FastDecision {
    pub vote: FastVote,
    pub ballot: Ballot,
    pub voted: Set<ReplicaId>,
}

impl FastDecision {
    /// The same decision, as one that later ballots carry at ACCEPT.
    pub open spec fn carried_on(self) -> SlowDecision {
        SlowDecision {
            command: self.vote.command,
            deps: self.vote.deps,
            facts: self.vote.facts,
            ballot: self.ballot,
            voted: self.voted,
        }
    }

    /// The report holds the payload the vote rests on.
    pub open spec fn paid_in(self, report: RecoveryReport) -> bool {
        exists|e: ReportEntry| #[trigger]
            report.entries@.contains(e) && e.command == self.vote.command && e.payload_present
                && e.admission == Some(self.vote.facts)
    }

    /// The report holds the command by the vote, or accepted.
    pub open spec fn voted_in(self, report: RecoveryReport) -> bool {
        &&& lists(report, self.vote.command)
        &&& forall|e: ReportEntry| #[trigger]
            report.entries@.contains(e) && e.command == self.vote.command ==> self.vote.is(e)
                || accepted(e.phase)
    }

    /// The reports still show it: each voter that reports holds its payload
    /// row, and the vote if the source ballot is the decision's own, and else
    /// each report at the source holds the command as its Sync carried it.
    pub open spec fn shown(self, reports: Seq<RecoveryReport>, source: Ballot) -> bool {
        &&& forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && self.voted.contains(r.replica) ==> self.paid_in(r) && (
            self.ballot == source ==> self.voted_in(r))
        &&& self.ballot != source ==> forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && r.committed_ballot == source ==> self.carried_on().held_by(r)
    }

    /// The selection takes the command from a copy.
    pub open spec fn copied_in(self, reports: Seq<RecoveryReport>, source: Ballot) -> bool {
        exists|copy: Copy| #[trigger]
            reported(reports, copy) && binds(copy, source) && copy.1.command == self.vote.command
    }

    /// The order the member voted for it in goes with what the selection
    /// holds: no pass of the order check drops it, with the other fast
    /// decisions it is decided among.
    #[verifier::prophetic]
    pub open spec fn in_order<D: CandidateDecisions>(self, who: &D, rule: FastRule<'_>) -> bool {
        rule matches FastRule::Checked { board, .. } ==> board.candidates.contains_key(
            self.vote.command,
        ) ==> exists|decided: Set<CommandId>| #[trigger]
            decided.contains(self.vote.command) && board.never_drops(who, decided)
    }

    /// `H(reports)` for this decision: what the replicas leave in the reports
    /// of a command they decided fast, by design Section 4.9.
    #[verifier::prophetic]
    pub open spec fn recorded<D: CandidateDecisions>(
        self,
        who: &D,
        reports: Seq<RecoveryReport>,
        source: Ballot,
    ) -> bool {
        let slow = self.carried_on();
        let c = self.vote.command;
        // A voter of the decision was synchronized to its ballot.
        &&& forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && self.voted.contains(r.replica) ==> at_most(
                self.ballot,
                r.committed_ballot,
            )
        // One ballot proposes a command once, and each later one keeps it: what
        // the selection takes of it is this decision.
        &&& forall|copy: Copy| #[trigger]
            reported(reports, copy) && copy.1.command == c && binds(copy, source) ==> slow.holds(
                copy.1.deps@,
                copy.1.admission,
            )
        // Whoever executes it executes this decision.
        &&& forall|deps: Set<CommandId>, admission: Option<Digest32>|
            #![trigger says(who, c, Executed::With { deps, admission })]
            says(who, c, Executed::With { deps, admission }) ==> deps == self.vote.deps && admission
                == Some(self.vote.facts)
        &&& slow.executed_by(who) ==> !denies(
            who,
            c,
        )
        // What the new leader decided it executed, or its own report shows.
        &&& affirms(who, c) ==> slow.executed_by(who) || slow.committed_in(reports)
        &&& slow.executed_by(who) || slow.committed_in(reports) || self.shown(reports, source)
            || slow.left_out(reports, source)
    }
}

/// A fast decision survives a selection (S2), as a slow one does
/// (`theorem_a_slow_decision_survives`), where the reports show it and its
/// voters' order goes with the selection's.
pub proof fn theorem_a_fast_decision_survives<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    before: Entries,
    decision: SyncDecision,
    at: Policy,
    fast: FastDecision,
)
    requires
        policy.slow_quorum(reporters(reports)),
        selects(who, policy, reports, carried, rule, before, decision),
        policy.slow_quorum(fast.voted),
        fast.ballot == decision.source_ballot ==> rule.source() == Some(at) && at.class
            == FastQuorumClass::C2 && at.fast_quorum(fast.voted),
        fast.recorded(who, reports, decision.source_ballot),
        fast.in_order(who, rule),
    ensures
        fast.carried_on().executed_by(who) ==> !decision.reproposed@.contains(fast.vote.command),
        !decision.nothing@.contains(fast.vote.command),
        decision.entries@.contains_key(fast.vote.command) ==> fast.carried_on().holds(
            decision.entries@[fast.vote.command].deps@,
            decision.entries@[fast.vote.command].admission,
        ),
        // Only an entry made of copies that name no facts names none.
        fast.carried_on().named_in(reports, decision.source_ballot)
            ==> decision.entries@.contains_key(fast.vote.command),
        decision.entries@.contains_key(fast.vote.command) && (fast.carried_on().named_in(
            reports,
            decision.source_ballot,
        ) || !fast.copied_in(reports, decision.source_ballot))
            ==> decision.entries@[fast.vote.command].admission == Some(fast.vote.facts),
        decision.entries@.contains_key(fast.vote.command) || fast.carried_on().executed_by(who)
            || some_waits_on(decision.entries@, true, fast.vote.command),
{
    let source = decision.source_ballot;
    let read = copies(reports);
    let c = fast.vote.command;
    let slow = fast.carried_on();
    let entries = decision.entries@;
    lemma_copies(reports);
    let voter = theorem_majorities_meet(policy.voters, fast.voted, reporters(reports));
    let met = lemma_reporter(reports, voter);
    lemma_ballots(fast.ballot, met.committed_ballot, source);
    lemma_ballots(met.committed_ballot, source, fast.ballot);
    assert(at_most(fast.ballot, source));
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
    } else if !slow.executed_by(who) && fast.shown(reports, source) {
        if fast.ballot == source {
            lemma_vote_taken(who, policy, reports, carried, rule, before, source, at, fast, met);
        } else {
            let held = top(reports, source);
            assert(slow.held_by(held));
            let e = choose|e: ReportEntry| #[trigger]
                held.entries@.contains(e) && e.command == c && accepted(e.phase);
            assert(reported(reports, (held, e)));
            assert(read.contains((held, e)));
            assert(binds((held, e), source));
        }
        assert(before.contains_key(c));
        assert(fast.paid_in(met));
        let row = choose|e: ReportEntry| #[trigger]
            met.entries@.contains(e) && e.command == c && e.payload_present && e.admission == Some(
                fast.vote.facts,
            );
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
        if from_copies(read, source, c, before[c]) {
            let copy = choose|copy: Copy| #[trigger]
                read.contains(copy) && binds(copy, source) && copy.1.command == c
                    && before[c].deps@.to_set() == copy.1.deps@.to_set();
            assert(reported(reports, copy));
        }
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

/// An entry the selection does not take from a vote is this decision.
proof fn lemma_holds_carried<D: CandidateDecisions>(
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    fast: FastDecision,
    entry: SyncEntry,
)
    requires
        from_copies(copies(reports), source, fast.vote.command, entry) || from_execution(
            who,
            fast.vote.command,
            entry,
        ),
        fast.ballot == source,
        fast.recorded(who, reports, source),
    ensures
        fast.carried_on().holds(entry.deps@, entry.admission),
{
    let read = copies(reports);
    let c = fast.vote.command;
    lemma_copies(reports);
    lemma_ballots(source, source, source);
    if from_copies(read, source, c, entry) {
        let a = choose|a: Copy| #[trigger]
            read.contains(a) && binds(a, source) && a.1.command == c && entry.deps@.to_set()
                == a.1.deps@.to_set();
        assert(reported(reports, a));
        if entry.admission is Some {
            let a = choose|a: Copy| #[trigger]
                read.contains(a) && binds(a, source) && a.1.command == c && a.1.admission
                    == entry.admission;
            assert(reported(reports, a));
        }
    }
}

/// At its own ballot, a fast decision is an entry the source rule takes, or
/// one the possible-fast rule adds.
proof fn lemma_vote_taken<D: CandidateDecisions>(
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    before: Entries,
    source: Ballot,
    at: Policy,
    fast: FastDecision,
    met: RecoveryReport,
)
    requires
        rule.adds(who, policy, reports, source, carried, before),
        taken(who, copies(reports), source, before),
        carries_no_votes(who, copies(reports), source, carried),
        is_source(reports, source),
        rule.source() == Some(at),
        at.class == FastQuorumClass::C2,
        at.fast_quorum(fast.voted),
        fast.ballot == source,
        fast.recorded(who, reports, source),
        fast.shown(reports, source),
        fast.in_order(who, rule),
        !fast.carried_on().executed_by(who),
        !fast.carried_on().committed_in(reports),
        reports.contains(met),
        fast.voted.contains(met.replica),
    ensures
        before.contains_key(fast.vote.command),
        fast.carried_on().holds(
            before[fast.vote.command].deps@,
            before[fast.vote.command].admission,
        ),
        !fast.copied_in(reports, source) ==> before[fast.vote.command].admission == Some(
            fast.vote.facts,
        ),
{
    let read = copies(reports);
    let c = fast.vote.command;
    let slow = fast.carried_on();
    lemma_copies(reports);
    lemma_ballots(source, met.committed_ballot, source);
    vstd::set_lib::lemma_len_subset(fast.voted, at.fast_set);
    vstd::set_lib::lemma_subset_equality(fast.voted, at.fast_set);
    if exists|copy: Copy| #[trigger]
        reported(reports, copy) && binds(copy, source) && copy.1.command == c {
        let copy = choose|copy: Copy| #[trigger]
            reported(reports, copy) && binds(copy, source) && copy.1.command == c;
        assert(read.contains(copy));
        assert(before.contains_key(c));
        assert(!from_fast(who, read, source, c, before[c]));
        lemma_holds_carried(who, reports, source, fast, before[c]);
    } else {
        assert(fast.vote.cast(reports, source, at)) by {
            assert forall|r: RecoveryReport| #[trigger]
                reports.contains(r) && may_have_voted(at, source, r) implies fast.vote.cast_in(
                r,
            ) by {
                assert(fast.voted.contains(r.replica));
                assert(fast.voted_in(r));
                assert forall|e: ReportEntry| #[trigger]
                    r.entries@.contains(e) && e.command == c implies fast.vote.is(e) by {
                    assert(reported(reports, (r, e)));
                }
            }
        }
        assert(may_have_voted(at, source, met));
        if carried.contains_key(c) {
            assert(before.contains_key(c));
            lemma_holds_carried(who, reports, source, fast, carried[c]);
        }
    }
}

} // verus!
