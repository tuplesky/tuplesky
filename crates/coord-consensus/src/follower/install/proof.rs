//! A follower installs the selection a new leader sends it: it takes back what
//! the selection leaves out, keeps what it holds decided, and commits what the
//! selection commits (task-d139; design Section 4.9).
#![allow(missing_docs)]

use coord_types::{CommandId, RetryKey};
use vstd::prelude::*;

pub use super::super::restart::proof::*;
use super::*;
use crate::ballot::proof::Promises;
pub use crate::ballot::proof::higher;
pub use crate::commands::proof::{is_placeholder, lemma_listed_push, same_paths};
use crate::graph::proof::Root;
pub use crate::nothing::proof::{Attested, Step, replaces_facts, steps, takes_nothing};
use crate::phase::GuardViolation;
pub use crate::recovery::proof::{has_order, is_order, is_stuck, theorem_an_order_unless_a_cycle};
use crate::vote::VoteSet;

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

/// The commands that a list of references names, each once.
pub proof fn lemma_once(listed: Seq<&CommandId>)
    requires
        listed.no_duplicates(),
    ensures
        listed.unref().no_duplicates(),
{
    let all = listed.unref();
    assert forall|i: int, j: int| 0 <= i < all.len() && 0 <= j < all.len() && i != j implies all[i]
        != all[j] by {
        assert(*listed[i] == all[i] && *listed[j] == all[j]);
        assert(listed[i] != listed[j]);
    }
}

// ---- Whether to take it ----
/// A promise in flight is of a later ballot than `ballot`.
pub open spec fn promises_past(ballots: Promises, ballot: Ballot) -> bool {
    exists|i: int|
        0 <= i < ballots.in_flight.len() && higher((#[trigger] ballots.in_flight[i]).ballot, ballot)
}

pub(in crate::follower) open spec fn stands(
    ballots: Promises,
    here: Here,
    from: ReplicaId,
    decision: SyncDecision,
    standing: Standing,
) -> bool {
    let ballot = decision.ballot;
    let synced = ballots.synced == ballot && here.unwritten != Some(ballot);
    if from == ballot.leader && higher(ballot, ballots.promised) {
        standing == Standing::Early
    } else if ballot != ballots.promised || from != ballot.leader {
        standing == Standing::Refused
    } else if !has_order(decision.entries@, decision.entries@.dom()) {
        standing matches Standing::Cyclic(cycle) && is_stuck(decision.entries@, cycle@)
    } else {
        standing == if synced && here.active == ballot {
            Standing::Active
        } else if synced && here.writing == Some(ballot) {
            Standing::Writing
        } else if promises_past(ballots, ballot) {
            Standing::BehindPromise
        } else if synced {
            Standing::Synchronized
        } else {
            Standing::New
        }
    }
}

/// What can't be ordered in full has no order.
pub proof fn lemma_stuck_has_no_order(entries: Entries, stuck: Seq<CommandId>)
    requires
        is_stuck(entries, stuck),
    ensures
        !has_order(entries, entries.dom()),
{
    theorem_an_order_unless_a_cycle(entries, Seq::empty(), stuck);
    if has_order(entries, entries.dom()) {
        let order = choose|order: Seq<CommandId>|
            crate::recovery::proof::orders(entries, entries.dom(), order);
        theorem_an_order_unless_a_cycle(entries, order, stuck);
    }
}

/// The entry of `c` depends on `d`, which the selection leaves out and which
/// has not reached `phase` here. One at ACCEPT may depend on what the selection
/// proposes again. One at COMMIT may not, since `d` was decided before `c`.
pub open spec fn names_left_out(
    decision: SyncDecision,
    table: Table,
    phase: Phase,
    c: CommandId,
    d: CommandId,
) -> bool {
    let entries = decision.entries@;
    &&& entries.contains_key(c)
    &&& entries[c].deps@.contains(d)
    &&& !entries.contains_key(d)
    &&& crate::recovery::selection::committed(entries[c].phase) || !decision.reproposed@.contains(d)
    &&& !table.has_reached(d, phase)
}

pub open spec fn is_left_out(
    decision: SyncDecision,
    table: Table,
    phase: Phase,
    d: CommandId,
) -> bool {
    exists|c: CommandId| #[trigger] names_left_out(decision, table, phase, c, d)
}

// ---- What this replica holds committed ----
/// `now` is `given` and, of `read`, each pending COMMIT entry that `given`
/// leaves out, which `carried` lists.
pub open spec fn carries_pending(
    given: Entries,
    pending: Entries,
    read: Set<CommandId>,
    carried: Seq<CommandId>,
    now: Entries,
) -> bool {
    &&& carried.no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        carried.contains(c) <==> read.contains(c) && pending[c].phase == Phase::Commit
            && !given.contains_key(c)
    &&& forall|c: CommandId| #[trigger]
        now.contains_key(c) <==> given.contains_key(c) || carried.contains(c)
    &&& forall|c: CommandId| #[trigger] given.contains_key(c) ==> now[c] == given[c]
    &&& forall|c: CommandId| #[trigger] carried.contains(c) ==> same_entry(pending[c], now[c])
}

/// `entry` is the decision of `c`, held here as `record`.
pub open spec fn is_committed_entry(c: CommandId, record: CommandRecord, entry: SyncEntry) -> bool {
    &&& entry.command == c
    &&& entry.phase == Phase::Commit
    &&& entry.deps@ == record.deps@
    &&& entry.path == record.path
    &&& same_paths(record.paths@, entry.paths@)
    &&& entry.seqnum == match record.synced_seq {
        Some(seqnum) => seqnum,
        None => 0,
    }
    &&& entry.admission == record.payload
}

/// `now` is `given` and, of `read`, each record committed here that `given`
/// leaves out, which `carried` lists.
pub open spec fn carries_held(
    given: Entries,
    table: Table,
    read: Set<CommandId>,
    carried: Seq<CommandId>,
    now: Entries,
) -> bool {
    &&& carried.no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        carried.contains(c) <==> read.contains(c) && !given.contains_key(c)
    &&& forall|c: CommandId| #[trigger]
        now.contains_key(c) <==> given.contains_key(c) || carried.contains(c)
    &&& forall|c: CommandId| #[trigger] given.contains_key(c) ==> now[c] == given[c]
    &&& forall|c: CommandId| #[trigger]
        carried.contains(c) ==> is_committed_entry(c, table.records[c], now[c])
}

/// Every record committed here.
pub open spec fn committed_in(table: Table) -> Set<CommandId> {
    table.records.dom().filter(|c: CommandId| table.committed(c))
}

/// `now` is the selection `given`, and what this replica holds committed that
/// it leaves out: first its pending COMMIT entries, then its records.
pub(in crate::follower) open spec fn carries(
    given: Entries,
    pending: Entries,
    table: Table,
    carried: Carried,
    now: Entries,
) -> bool {
    exists|between: Entries| #[trigger]
        carries_pending(given, pending, pending.dom(), carried.pending@, between) && carries_held(
            between,
            table,
            committed_in(table),
            carried.held@,
            now,
        )
}

/// No command decided here is left out. What the selection leaves out is
/// carried as it was decided. What it names stays as it names it, even at ACCEPT
/// where a pending entry is at COMMIT: `theorem_carries_every_decision` says what
/// that asks of the selection.
pub(in crate::follower) proof fn theorem_carries_every_commit(
    given: Entries,
    pending: Entries,
    table: Table,
    carried: Carried,
    now: Entries,
)
    requires
        carries(given, pending, table, carried, now),
    ensures
        forall|c: CommandId| #[trigger]
            given.contains_key(c) ==> now.contains_key(c) && now[c] == given[c],
        forall|c: CommandId| #[trigger]
            pending.contains_key(c) && pending[c].phase == Phase::Commit ==> now.contains_key(c)
                && (given.contains_key(c) || same_entry(pending[c], now[c])),
        forall|c: CommandId| #[trigger]
            table.committed(c) ==> now.contains_key(c) && (given.contains_key(c)
                || pending.contains_key(c) && pending[c].phase == Phase::Commit
                || is_committed_entry(c, table.records[c], now[c])),
        forall|c: CommandId| #[trigger]
            now.contains_key(c) ==> given.contains_key(c) || now[c].phase == Phase::Commit,
{
    let between = choose|between: Entries| #[trigger]
        carries_pending(given, pending, pending.dom(), carried.pending@, between) && carries_held(
            between,
            table,
            committed_in(table),
            carried.held@,
            now,
        );
    assert forall|c: CommandId| #[trigger] given.contains_key(c) implies now.contains_key(c)
        && now[c] == given[c] by {
        assert(between.contains_key(c));
    }
    assert forall|c: CommandId| #[trigger]
        pending.contains_key(c) && pending[c].phase == Phase::Commit implies now.contains_key(c)
        && (given.contains_key(c) || same_entry(pending[c], now[c])) by {
        assert(carried.pending@.contains(c) || given.contains_key(c));
        assert(between.contains_key(c));
    }
    assert forall|c: CommandId| #[trigger] table.committed(c) implies now.contains_key(c) && (
    given.contains_key(c) || pending.contains_key(c) && pending[c].phase == Phase::Commit
        || is_committed_entry(c, table.records[c], now[c])) by {
        assert(between.contains_key(c) || carried.held@.contains(c));
        assert(between.contains_key(c) ==> given.contains_key(c) || carried.pending@.contains(c));
    }
    assert forall|c: CommandId| #[trigger] now.contains_key(c) implies given.contains_key(c)
        || now[c].phase == Phase::Commit by {
        assert(between.contains_key(c) || carried.held@.contains(c));
        assert(between.contains_key(c) ==> given.contains_key(c) || carried.pending@.contains(c));
    }
}

/// `entry` has the dependencies `deps` and names the facts `admission`: one that
/// names none where they are known has lost them.
pub open spec fn has_decision(
    entry: SyncEntry,
    deps: Seq<CommandId>,
    admission: Option<Digest32>,
) -> bool {
    &&& entry.deps@ == deps
    &&& entry.admission == admission
}

/// What the selection `given` names of what is committed here, as a pending
/// entry or as a record, it gives the dependencies and the facts that it was
/// committed with. And a pending COMMIT entry is as its record is, if that is
/// committed.
pub open spec fn keeps_decisions(given: Entries, pending: Entries, table: Table) -> bool {
    &&& forall|c: CommandId| #[trigger]
        given.contains_key(c) && pending.contains_key(c) && pending[c].phase == Phase::Commit
            ==> has_decision(given[c], pending[c].deps@, pending[c].admission)
    &&& forall|c: CommandId| #[trigger]
        given.contains_key(c) && table.committed(c) ==> has_decision(
            given[c],
            table.records[c].deps@,
            table.records[c].payload,
        )
    &&& forall|c: CommandId| #[trigger]
        pending.contains_key(c) && pending[c].phase == Phase::Commit && table.committed(c)
            ==> has_decision(pending[c], table.records[c].deps@, table.records[c].payload)
}

/// If the selection keeps the decisions made here, so does the Sync that this
/// replica writes, of each of them. That a selection does is the system proof's.
pub(in crate::follower) proof fn theorem_carries_every_decision(
    given: Entries,
    pending: Entries,
    table: Table,
    carried: Carried,
    now: Entries,
)
    requires
        carries(given, pending, table, carried, now),
        keeps_decisions(given, pending, table),
    ensures
        forall|c: CommandId| #[trigger]
            pending.contains_key(c) && pending[c].phase == Phase::Commit ==> now.contains_key(c)
                && has_decision(now[c], pending[c].deps@, pending[c].admission),
        forall|c: CommandId| #[trigger]
            table.committed(c) ==> now.contains_key(c) && has_decision(
                now[c],
                table.records[c].deps@,
                table.records[c].payload,
            ),
{
    theorem_carries_every_commit(given, pending, table, carried, now);
}

/// A selection that names no facts for a command at COMMIT here, whose facts are
/// known, doesn't keep that decision.
proof fn example_a_selection_that_drops_the_facts(
    given: Entries,
    pending: Entries,
    table: Table,
    c: CommandId,
    facts: Digest32,
)
    requires
        pending.contains_key(c),
        pending[c].phase == Phase::Commit,
        pending[c].admission == Some(facts),
        given.contains_key(c),
        given[c].deps@ == pending[c].deps@,
        given[c].admission is None,
    ensures
        !keeps_decisions(given, pending, table),
{
}

pub open spec fn durably_committed(ledger: Ledger, c: CommandId) -> bool {
    ledger.record(c) matches Some(record) && record.phase == Phase::Commit
}

/// The marker neither releases nor demotes `d`, or `d` is durably decided.
pub open spec fn is_protected(
    entries: Entries,
    table: Table,
    ledger: Ledger,
    d: CommandId,
) -> bool {
    ||| table.phase_of(d) is None
    ||| table.executed(d)
    ||| durably_committed(ledger, d)
    ||| entries.contains_key(d)
}

/// `c`, committed here, is so durably, and what it depends on is protected.
pub open spec fn needs_no_carrying(
    entries: Entries,
    table: Table,
    ledger: Ledger,
    c: CommandId,
) -> bool {
    &&& durably_committed(ledger, c)
    &&& forall|d: CommandId| #[trigger]
        table.records[c].deps@.contains(d) ==> is_protected(entries, table, ledger, d)
}

pub open spec fn leaves_out(
    before: Entries,
    table: Table,
    ledger: Ledger,
    held: Seq<CommandId>,
    after: Entries,
) -> bool {
    after == before.remove_keys(
        held.to_set().filter(|c: CommandId| needs_no_carrying(before, table, ledger, c)),
    )
}

/// What is left out is durably decided, over dependencies that are still
/// protected without it.
pub proof fn theorem_left_out_is_durable(
    before: Entries,
    table: Table,
    ledger: Ledger,
    held: Seq<CommandId>,
    after: Entries,
    c: CommandId,
)
    requires
        leaves_out(before, table, ledger, held, after),
        before.contains_key(c),
        !after.contains_key(c),
    ensures
        durably_committed(ledger, c),
        held.contains(c),
        forall|d: CommandId| #[trigger]
            table.records[c].deps@.contains(d) ==> is_protected(after, table, ledger, d),
{
    assert forall|d: CommandId| #[trigger] table.records[c].deps@.contains(d) implies is_protected(
        after,
        table,
        ledger,
        d,
    ) by {
        assert(is_protected(before, table, ledger, d));
        if before.contains_key(d) && !after.contains_key(d) {
            assert(needs_no_carrying(before, table, ledger, d));
        }
    }
}

pub(in crate::follower) open spec fn has_row_to_write(
    history: History,
    table: Table,
    c: CommandId,
) -> bool {
    &&& table.records.contains_key(c)
    &&& table.records[c].phase == Phase::Commit
    &&& table.records[c].payload is None || table.records[c].payload == Some(NOTHING_ADMISSION)
        || history.served_payloads@.contains(c) || history.payloads@.contains_key(c)
    &&& !durably_committed(history.ledger@, c)
}

// ---- What its marker takes back ----
/// An entry of `read` is of `c`, or depends on it.
pub open spec fn is_named_by(entries: Entries, read: Set<CommandId>, c: CommandId) -> bool {
    read.contains(c) || exists|e: CommandId| #[trigger]
        read.contains(e) && entries[e].deps@.contains(c)
}

pub open spec fn is_named(decision: SyncDecision, c: CommandId) -> bool {
    is_named_by(decision.entries@, decision.entries@.dom(), c) || decision.reproposed@.contains(c)
}

pub proof fn lemma_named_by_next(
    entries: Entries,
    read: Set<CommandId>,
    next: CommandId,
    before: Set<CommandId>,
    now: Set<CommandId>,
)
    requires
        forall|c: CommandId| #[trigger] before.contains(c) <==> is_named_by(entries, read, c),
        now == before.insert(next).union(entries[next].deps@.to_set()),
    ensures
        forall|c: CommandId| #[trigger]
            now.contains(c) <==> is_named_by(entries, read.insert(next), c),
{
    let more = read.insert(next);
    assert forall|c: CommandId| #[trigger] now.contains(c) <==> is_named_by(entries, more, c) by {
        assert(before.contains(c) <==> is_named_by(entries, read, c));
        if now.contains(c) && !more.contains(c) {
            if entries[next].deps@.contains(c) {
                assert(more.contains(next));
            } else {
                let e = choose|e: CommandId| #[trigger]
                    read.contains(e) && entries[e].deps@.contains(c);
                assert(more.contains(e));
            }
        }
        if is_named_by(entries, more, c) && !more.contains(c) {
            let e = choose|e: CommandId| #[trigger]
                more.contains(e) && entries[e].deps@.contains(c);
            if e != next {
                assert(read.contains(e));
            }
        }
    }
}

/// Held here and not decided.
pub open spec fn is_undecided(table: Table, c: CommandId) -> bool {
    table.records.contains_key(c) && rank(table.records[c].phase) < rank(Phase::Commit)
}

/// Reported to the leader, not decided here, and not named by its selection.
pub open spec fn is_released(
    decision: SyncDecision,
    table: Table,
    cut: Set<CommandId>,
    c: CommandId,
) -> bool {
    cut.contains(c) && is_undecided(table, c) && !is_named(decision, c)
}

/// What a report would name as this replica's vote or acceptance: any but a
/// record that was demoted already.
pub open spec fn is_vote(record: CommandRecord) -> bool {
    record.payload is Some && (record.phase == Phase::Accept || record.phase == Phase::PreAccept
        && record.path != Root::Demoted.digest())
}

/// The selection has `c` accepted under the dependencies it has here.
pub open spec fn is_carried(entries: Entries, record: CommandRecord, c: CommandId) -> bool {
    &&& record.phase == Phase::Accept
    &&& entries.contains_key(c)
    &&& entries[c].deps@.to_set() == record.deps@.to_set()
}

pub open spec fn is_demoted(
    entries: Entries,
    table: Table,
    released: Seq<CommandId>,
    c: CommandId,
) -> bool {
    &&& table.records.contains_key(c)
    &&& is_vote(table.records[c])
    &&& !is_carried(entries, table.records[c], c)
    &&& !released.contains(c)
}

pub open spec fn firsts(listed: Seq<(CommandId, CommandRecord)>) -> Seq<CommandId> {
    listed.map_values(|item: (CommandId, CommandRecord)| item.0)
}

/// `after` is `before` as a demotion leaves it.
pub open spec fn demoted_copy(before: CommandRecord, after: CommandRecord) -> bool {
    crate::commands::proof::same_record(
        CommandRecord { phase: Phase::PreAccept, path: Root::Demoted.digest(), ..before },
        after,
    )
}

/// `demoted` lists those of `read` that are demoted, each once and as it then
/// is.
pub open spec fn demotes_of(
    entries: Entries,
    table: Table,
    released: Seq<CommandId>,
    read: Seq<CommandId>,
    demoted: Seq<(CommandId, CommandRecord)>,
) -> bool {
    &&& firsts(demoted).no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        firsts(demoted).contains(c) <==> read.contains(c) && is_demoted(entries, table, released, c)
    &&& forall|i: int|
        0 <= i < demoted.len() ==> demoted_copy(
            table.records[(#[trigger] demoted[i]).0],
            demoted[i].1,
        )
}

pub open spec fn demotes(
    entries: Entries,
    table: Table,
    released: Seq<CommandId>,
    demoted: Seq<(CommandId, CommandRecord)>,
) -> bool {
    &&& firsts(demoted).no_duplicates()
    &&& forall|c: CommandId| #[trigger]
        firsts(demoted).contains(c) <==> is_demoted(entries, table, released, c)
    &&& forall|i: int|
        0 <= i < demoted.len() ==> demoted_copy(
            table.records[(#[trigger] demoted[i]).0],
            demoted[i].1,
        )
}

pub proof fn lemma_demotes_next(
    entries: Entries,
    table: Table,
    released: Seq<CommandId>,
    all: Seq<CommandId>,
    i: int,
    before: Seq<(CommandId, CommandRecord)>,
    now: Seq<(CommandId, CommandRecord)>,
)
    requires
        0 <= i < all.len(),
        all.no_duplicates(),
        demotes_of(entries, table, released, all.take(i), before),
        if is_demoted(entries, table, released, all[i]) {
            &&& now.len() == before.len() + 1
            &&& now.drop_last() =~= before
            &&& now.last().0 == all[i]
            &&& demoted_copy(table.records[all[i]], now.last().1)
        } else {
            now == before
        },
    ensures
        demotes_of(entries, table, released, all.take(i + 1), now),
{
    lemma_take_one(all, i);
    if is_demoted(entries, table, released, all[i]) {
        assert(now =~= before.push(now.last()));
        assert(firsts(now) =~= firsts(before).push(all[i]));
        lemma_listed_push(firsts(before), all[i]);
    }
}

/// The records with those of `demoted` that are not decided demoted.
pub open spec fn demoted_all(
    records: Map<CommandId, CommandRecord>,
    demoted: Seq<CommandId>,
) -> Map<CommandId, CommandRecord> {
    Map::new(
        records.dom(),
        |c: CommandId|
            if demoted.contains(c) && records[c].payload is Some && (records[c].phase
                == Phase::PreAccept || records[c].phase == Phase::Accept) {
                CommandRecord {
                    phase: Phase::PreAccept,
                    path: Root::Demoted.digest(),
                    ..records[c]
                }
            } else {
                records[c]
            },
    )
}

pub open spec fn demotes_all(before: Table, after: Table, demoted: Seq<CommandId>) -> bool {
    after == Table { records: demoted_all(before.records, demoted), ..before }
}

/// `gone` are released, one after the other.
pub open spec fn releases_all(before: Table, after: Table, gone: Seq<CommandId>) -> bool
    decreases gone.len(),
{
    if gone.len() == 0 {
        after == before
    } else {
        exists|between: Table| #[trigger]
            releases_one(between, after, gone.last()) && releases_all(
                before,
                between,
                gone.drop_last(),
            )
    }
}

pub open spec fn releases_one(before: Table, after: Table, c: CommandId) -> bool {
    steps(before, Step::Release { c }, after)
}

/// Only the released records go, and only the order on the keys is repaired.
pub proof fn lemma_released_records(before: Table, after: Table, gone: Seq<CommandId>)
    requires
        releases_all(before, after, gone),
    ensures
        after == (Table {
            records: before.records.remove_keys(gone.to_set()),
            keys: after.keys,
            ..before
        }),
        after.keys.dom() == before.keys.dom(),
    decreases gone.len(),
{
    if gone.len() == 0 {
        assert(before.records.remove_keys(gone.to_set()) =~= before.records);
    } else {
        let between = choose|between: Table| #[trigger]
            releases_one(between, after, gone.last()) && releases_all(
                before,
                between,
                gone.drop_last(),
            );
        lemma_released_records(before, between, gone.drop_last());
        assert(gone =~= gone.drop_last().push(gone.last()));
        lemma_listed_push(gone.drop_last(), gone.last());
        assert(before.records.remove_keys(gone.to_set()) =~= before.records.remove_keys(
            gone.drop_last().to_set(),
        ).remove(gone.last()));
    }
}

/// `demoted` are demoted, and then `released` are released, but for what was
/// decided.
pub open spec fn takes_back(
    before: Table,
    after: Table,
    demoted: Seq<CommandId>,
    released: Seq<CommandId>,
) -> bool {
    exists|between: Table, gone: Seq<CommandId>| #[trigger]
        demotes_all(before, between, demoted) && #[trigger] releases_all(between, after, gone)
            && gone.no_duplicates() && forall|c: CommandId| #[trigger]
            gone.contains(c) <==> released.contains(c) && is_undecided(before, c)
}

/// What is a vote `now` was one `then`, in the same phase and over the same
/// dependencies. Its facts may be others: a payload that a pending entry waits
/// for may come while the marker is being written.
pub open spec fn no_new_vote(then: Table, now: Table) -> bool {
    forall|c: CommandId| #[trigger]
        now.records.contains_key(c) && is_vote(now.records[c]) ==> {
            &&& then.records.contains_key(c)
            &&& is_vote(then.records[c])
            &&& then.records[c].phase == now.records[c].phase
            &&& then.records[c].deps@ == now.records[c].deps@
        }
}

/// Binding a command to other facts makes no vote.
proof fn lemma_a_rebind_is_no_vote(
    then: Table,
    now: Table,
    after: Table,
    c: CommandId,
    payload: Digest32,
    done: bool,
)
    requires
        no_new_vote(then, now),
        steps(now, Step::Rebind { c, payload, done }, after),
    ensures
        no_new_vote(then, after),
{
}

/// Once the marker is durable, no acceptance is left here but those that the
/// selection has under the same dependencies, and no path but those: what this
/// replica reports next, at the new ballot, is the new ballot's.
///
/// `then` is what the table held when the marker's batch was issued. A replica
/// that promised a ballot votes in none before it, so what is a vote of its
/// `now` was one `then`.
pub proof fn theorem_only_the_selection_is_accepted(
    decision: SyncDecision,
    cut: Set<CommandId>,
    then: Table,
    now: Table,
    after: Table,
    released: Seq<CommandId>,
    demoted: Seq<(CommandId, CommandRecord)>,
)
    requires
        forall|c: CommandId| #[trigger]
            released.contains(c) <==> is_released(decision, then, cut, c),
        demotes(decision.entries@, then, released, demoted),
        takes_back(now, after, firsts(demoted), released),
        no_new_vote(then, now),
    ensures
        forall|c: CommandId| #[trigger]
            after.records.contains_key(c) && is_vote(after.records[c]) ==> is_carried(
                decision.entries@,
                after.records[c],
                c,
            ),
        forall|c: CommandId| #[trigger]
            after.records.contains_key(c) && is_undecided(after, c) ==> !cut.contains(c)
                || is_named(decision, c) || !is_undecided(then, c),
        forall|c: CommandId| #[trigger]
            now.records.contains_key(c) && !is_undecided(now, c) ==> after.records.contains_key(c)
                && after.records[c] == now.records[c],
{
    let (between, gone) = choose|between: Table, gone: Seq<CommandId>| #[trigger]
        demotes_all(now, between, firsts(demoted)) && #[trigger] releases_all(between, after, gone)
            && gone.no_duplicates() && forall|c: CommandId| #[trigger]
            gone.contains(c) <==> released.contains(c) && is_undecided(now, c);
    lemma_released_records(between, after, gone);
    assert forall|c: CommandId| #[trigger]
        after.records.contains_key(c) && is_vote(after.records[c]) implies is_carried(
        decision.entries@,
        after.records[c],
        c,
    ) by {
        assert(!gone.contains(c));
        assert(now.records.contains_key(c));
        assert(is_vote(now.records[c]));
        assert(is_undecided(now, c));
        if !is_carried(decision.entries@, now.records[c], c) {
            assert(is_demoted(decision.entries@, then, released, c));
            assert(firsts(demoted).contains(c));
        }
    }
    assert forall|c: CommandId| #[trigger]
        after.records.contains_key(c) && is_undecided(after, c) implies !cut.contains(c)
        || is_named(decision, c) || !is_undecided(then, c) by {
        assert(!gone.contains(c));
        assert(is_undecided(now, c));
        assert(!released.contains(c));
    }
    assert forall|c: CommandId| #[trigger]
        now.records.contains_key(c) && !is_undecided(now, c) implies after.records.contains_key(c)
        && after.records[c] == now.records[c] by {
        assert(!gone.contains(c));
    }
}

/// What a follower keeps about the commands it holds.
pub ghost struct Kept {
    pub payloads: Payloads,
    pub bindings: Map<RetryKey, CommandId>,
    pub served: Set<CommandId>,
    pub ledger: Ledger,
    pub votes: Map<CommandId, VoteSet>,
    pub adopted: Adopted,
    pub adopted_lacking: Set<CommandId>,
}

impl Kept {
    /// Nothing of `c`, and all of the rest: a retry key that was bound to
    /// another command since is still bound to it.
    pub open spec fn dropped(self, c: CommandId) -> Kept {
        let bindings = if self.payloads.contains_key(c) {
            unbound(self.bindings, self.payloads[c].retry_key, c)
        } else {
            self.bindings
        };
        Kept {
            payloads: self.payloads.remove(c),
            bindings: if self.ledger.bare.contains_key(c) {
                unbound(bindings, self.ledger.bare[c], c)
            } else {
                bindings
            },
            served: self.served.remove(c),
            ledger: Ledger { bare: self.ledger.bare.remove(c), ..self.ledger },
            votes: self.votes.remove(c),
            adopted: self.adopted.forget(c),
            adopted_lacking: if self.adopted.held.contains_key(c) {
                self.adopted_lacking.remove(c)
            } else {
                self.adopted_lacking
            },
        }
    }
}

pub open spec fn dropped_all(kept: Kept, gone: Seq<CommandId>) -> Kept
    decreases gone.len(),
{
    if gone.len() == 0 {
        kept
    } else {
        dropped_all(kept, gone.drop_last()).dropped(gone.last())
    }
}

impl History {
    pub(in crate::follower) open spec fn held_of(self) -> Kept {
        Kept {
            payloads: self.payloads@,
            bindings: self.bindings@,
            served: self.served_payloads@,
            ledger: self.ledger@,
            votes: self.votes@,
            adopted: self.adopted@,
            adopted_lacking: self.adopted_lacking@,
        }
    }

    pub(in crate::follower) open spec fn attested(self) -> Attested {
        Attested {
            payloads: self.payloads@,
            bindings: self.bindings@,
            served: self.served_payloads@,
        }
    }
}

// ---- What it leaves to install ----
/// `copy` is `entries`.
pub open spec fn same_entries(entries: Entries, copy: Entries) -> bool {
    &&& copy.dom() == entries.dom()
    &&& forall|c: CommandId| #[trigger] copy.contains_key(c) ==> same_entry(entries[c], copy[c])
}

/// The record of `c` is a placeholder that nothing waits for: `c` was pending,
/// and it is neither selected now nor held.
pub open spec fn is_left(
    before: Table,
    pending: Set<CommandId>,
    selected: Set<CommandId>,
    held: Set<CommandId>,
    c: CommandId,
) -> bool {
    &&& pending.contains(c)
    &&& !selected.contains(c)
    &&& !held.contains(c)
    &&& before.records[c].payload is None
    &&& before.records[c].phase == Phase::Start
}

pub open spec fn drops_placeholders(
    before: Table,
    after: Table,
    pending: Set<CommandId>,
    selected: Set<CommandId>,
    held: Set<CommandId>,
) -> bool {
    &&& after == Table { records: after.records, ..before }
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) <==> before.records.contains_key(c) && !is_left(
            before,
            pending,
            selected,
            held,
            c,
        )
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) ==> after.records[c] == before.records[c]
}

/// The placeholders nothing waits for any more go, and every command selected
/// that was not known has one.
pub open spec fn makes_room(
    before: Table,
    after: Table,
    pending: Set<CommandId>,
    selected: Set<CommandId>,
    held: Set<CommandId>,
) -> bool {
    &&& after == Table { records: after.records, ..before }
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) <==> {
            ||| before.records.contains_key(c) && !is_left(before, pending, selected, held, c)
            ||| selected.contains(c) && !before.history.contains(c)
        }
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) ==> if before.records.contains_key(c) {
            after.records[c] == before.records[c]
        } else {
            is_placeholder(after.records[c])
        }
}

pub proof fn lemma_makes_room(
    before: Table,
    cleared: Table,
    after: Table,
    pending: Set<CommandId>,
    selected: Set<CommandId>,
    held: Set<CommandId>,
)
    requires
        before.is_sound(),
        drops_placeholders(before, cleared, pending, selected, held),
        expects(cleared, after, selected),
    ensures
        makes_room(before, after, pending, selected, held),
{
    assert forall|c: CommandId| #[trigger]
        after.records.contains_key(c) <==> {
            ||| before.records.contains_key(c) && !is_left(before, pending, selected, held, c)
            ||| selected.contains(c) && !before.history.contains(c)
        } by {
        assert(cleared.records.contains_key(c) ==> after.records.contains_key(c));
        assert(selected.contains(c) ==> after.records.contains_key(c) || cleared.history.contains(
            c,
        ));
    }
    assert forall|c: CommandId| #[trigger] after.records.contains_key(c) implies (
    if before.records.contains_key(c) {
        after.records[c] == before.records[c]
    } else {
        is_placeholder(after.records[c])
    }) by {
        assert(cleared.records.contains_key(c) <==> before.records.contains_key(c) && !is_left(
            before,
            pending,
            selected,
            held,
            c,
        ));
    }
}

/// `held`, if it is known and is not what was `selected`.
pub open spec fn differing(selected: Option<Digest32>, held: Option<Digest32>) -> Option<Digest32> {
    if selected is Some && held is Some && selected != held {
        held
    } else {
        None
    }
}

pub open spec fn held_otherwise(table: Table, c: CommandId, entry: SyncEntry) -> Option<Digest32> {
    differing(
        entry.admission,
        if table.records.contains_key(c) {
            table.records[c].payload
        } else {
            None
        },
    )
}

pub open spec fn is_nothing_in(entry: SyncEntry) -> bool {
    entry.admission == Some(NOTHING_ADMISSION)
}

/// The selection commits `d`, and it is pending still.
pub open spec fn commits_first(pending: Entries, table: Table, d: CommandId) -> bool {
    pending.contains_key(d) && pending[d].phase == Phase::Commit && !table.has_reached(
        d,
        Phase::Commit,
    )
}

/// The entry of `c` can be installed.
pub open spec fn is_installable(table: Table, c: CommandId, entry: SyncEntry) -> bool {
    &&& is_nothing_in(entry) || table.phase_of(c) is Some
    &&& table.has_reached(c, Phase::Commit) || table.all_reached(entry.deps@, Phase::Accept)
}

/// All that is left for the entry of `c` to wait on is what it depends on.
pub(in crate::follower) open spec fn waits_on_order(
    table: Table,
    c: CommandId,
    entry: SyncEntry,
    awaited: Awaited,
) -> bool {
    &&& entry.admission is None || !awaited.row
    &&& !table.has_reached(c, Phase::Commit) || held_otherwise(table, c, entry) is None
    &&& is_nothing_in(entry) || table.phase_of(c) is Some && !awaited.facts
}

/// What the pending entry of `c` waits on.
pub(in crate::follower) open spec fn waits(
    pending: Entries,
    table: Table,
    c: CommandId,
    entry: SyncEntry,
    awaited: Awaited,
    on: Option<CommandId>,
) -> bool {
    let decided = table.has_reached(c, Phase::Commit);
    if entry.admission is Some && awaited.row {
        on == Some(c)
    } else if decided && held_otherwise(table, c, entry) is Some {
        on is None
    } else if !is_nothing_in(entry) && (table.phase_of(c) is None || awaited.facts) {
        on == Some(c)
    } else {
        let commits = entry.phase == Phase::Commit && !decided;
        match on {
            Some(d) => entry.deps@.contains(d) && (!table.has_reached(d, Phase::Accept) || commits
                && table.all_reached(entry.deps@, Phase::Accept) && commits_first(
                pending,
                table,
                d,
            )),
            None => table.all_reached(entry.deps@, Phase::Accept) && (commits ==> forall|
                d: CommandId,
            | #[trigger]
                entry.deps@.contains(d) ==> !commits_first(pending, table, d)),
        }
    }
}

/// `entry` of `c`, which is not decided here, is installed: its value first,
/// then its place in the order of each of its keys, then its order and path,
/// and then its commit.
pub open spec fn installs_undecided(
    before: Table,
    after: Table,
    c: CommandId,
    entry: SyncEntry,
    key: Seq<u8>,
) -> bool {
    exists|valued: Table, ordered: Table, adopted: Table|
        {
            &&& #[trigger] values(before, valued, c, entry, key)
            &&& #[trigger] orders_at(valued, ordered, c, entry)
            &&& #[trigger] adopts_order(ordered, adopted, c, entry)
            &&& commits_entry(adopted, after, c, entry)
        }
}

pub open spec fn values(
    before: Table,
    after: Table,
    c: CommandId,
    entry: SyncEntry,
    key: Seq<u8>,
) -> bool {
    if is_nothing_in(entry) {
        takes_nothing(before, after, c, key)
    } else {
        after == before
    }
}

pub open spec fn orders_at(before: Table, after: Table, c: CommandId, entry: SyncEntry) -> bool {
    steps(
        before,
        Step::RecordLeaderPath { c, seq: entry.seqnum, numbered_in: None, paths: entry.paths@ },
        after,
    )
}

pub open spec fn adopts_order(before: Table, after: Table, c: CommandId, entry: SyncEntry) -> bool {
    steps(
        before,
        Step::Adopt {
            c,
            deps: entry.deps@,
            paths: Some(entry.paths@),
            path: entry.path,
            result: Ok(()),
        },
        after,
    )
}

pub open spec fn commits_entry(
    before: Table,
    after: Table,
    c: CommandId,
    entry: SyncEntry,
) -> bool {
    if entry.phase == Phase::Commit {
        exists|result: Result<(), GuardViolation>| #[trigger]
            steps(before, Step::Commit { c, result }, after)
    } else {
        after == before
    }
}

/// `c` has the value, the order and the path that `entry` gives it, and is
/// committed if the entry is and what it depends on is committed here.
pub open spec fn is_installed(before: Table, after: Table, c: CommandId, entry: SyncEntry) -> bool {
    &&& after.records.contains_key(c)
    &&& after.records[c].payload is Some
    &&& entry.admission is Some ==> after.records[c].payload == entry.admission
    &&& after.records[c].deps@ == entry.deps@
    &&& after.records[c].path == entry.path
    &&& same_paths(entry.paths@, after.records[c].paths@)
    &&& after.records[c].phase == if entry.phase == Phase::Commit && before.all_reached(
        entry.deps@,
        Phase::Commit,
    ) {
        Phase::Commit
    } else {
        Phase::Accept
    }
}

/// What came of installing `entry` of `c`.
pub(in crate::follower) open spec fn installs(
    before: Table,
    after: Table,
    c: CommandId,
    entry: SyncEntry,
    key: Seq<u8>,
    result: Installed,
) -> bool {
    let decided = before.has_reached(c, Phase::Commit);
    if !is_installable(before, c, entry) {
        result == Installed::Skipped && after == before
    } else if decided && !before.records.contains_key(c) {
        result == Installed::Retired && after == before
    } else if (decided || !is_nothing_in(entry)) && held_otherwise(before, c, entry) is Some {
        result == Installed::Contradicts(held_otherwise(before, c, entry)->0) && after == before
    } else {
        &&& result == Installed::Yes { replaced: is_nothing_in(entry) && replaces_facts(before, c) }
        &&& if decided {
            orders_at(before, after, c, entry)
        } else {
            &&& installs_undecided(before, after, c, entry, key)
            &&& is_installed(before, after, c, entry)
            &&& forall|d: CommandId| d != c ==> #[trigger] after.phase_of(d) == before.phase_of(d)
        }
    }
}

pub proof fn lemma_valued(
    before: Table,
    valued: Table,
    c: CommandId,
    entry: SyncEntry,
    key: Seq<u8>,
)
    requires
        before.is_sound(),
        !before.has_reached(c, Phase::Commit),
        is_installable(before, c, entry),
        is_nothing_in(entry) || held_otherwise(before, c, entry) is None,
        values(before, valued, c, entry, key),
    ensures
        valued.records.contains_key(c),
        valued.records[c].payload is Some,
        entry.admission is Some ==> valued.records[c].payload == entry.admission,
        rank(valued.records[c].phase) <= rank(Phase::Accept),
        before.phase_of(c) is Some ==> valued.phase_of(c) == before.phase_of(c),
        forall|d: CommandId| d != c ==> #[trigger] valued.phase_of(d) == before.phase_of(d),
{
}

pub proof fn lemma_is_installed(
    before: Table,
    valued: Table,
    ordered: Table,
    adopted: Table,
    after: Table,
    c: CommandId,
    entry: SyncEntry,
    key: Seq<u8>,
    replaced: bool,
)
    requires
        before.is_sound(),
        !before.has_reached(c, Phase::Commit),
        is_installable(before, c, entry),
        is_nothing_in(entry) || held_otherwise(before, c, entry) is None,
        values(before, valued, c, entry, key),
        orders_at(valued, ordered, c, entry),
        exists|result: Result<(), GuardViolation>| #[trigger]
            steps(
                ordered,
                Step::Adopt {
                    c,
                    deps: entry.deps@,
                    paths: Some(entry.paths@),
                    path: entry.path,
                    result,
                },
                adopted,
            ),
        commits_entry(adopted, after, c, entry),
    ensures
        installs_undecided(before, after, c, entry, key),
        is_installed(before, after, c, entry),
        forall|d: CommandId| d != c ==> #[trigger] after.phase_of(d) == before.phase_of(d),
{
    lemma_valued(before, valued, c, entry, key);
    let result = choose|result: Result<(), GuardViolation>| #[trigger]
        steps(
            ordered,
            Step::Adopt {
                c,
                deps: entry.deps@,
                paths: Some(entry.paths@),
                path: entry.path,
                result,
            },
            adopted,
        );
    assert(ordered.records.contains_key(c));
    assert forall|d: CommandId| #[trigger] ordered.phase_of(d) == valued.phase_of(d) by {
        assert(ordered.records.contains_key(d) == valued.records.contains_key(d));
    }
    assert forall|d: CommandId| #[trigger] entry.deps@.contains(d) implies ordered.has_reached(
        d,
        Phase::Accept,
    ) by {
        assert(before.has_reached(d, Phase::Accept));
        assert(ordered.phase_of(d) == valued.phase_of(d));
    }
    assert(result is Ok);
    assert(result->Ok_0 =~= ());
    assert(adopts_order(ordered, adopted, c, entry));
    assert forall|d: CommandId| d != c implies #[trigger] after.phase_of(d) == before.phase_of(
        d,
    ) by {
        assert(adopted.phase_of(d) == ordered.phase_of(d));
        assert(ordered.phase_of(d) == valued.phase_of(d));
    }
}

// ---- A selection installed ----
/// Where the installation of a selection stands: each entry is pending as the
/// selection has it, or is in the table, committed if the selection commits it.
pub open spec fn installing(entries: Entries, pending: Entries, table: Table) -> bool {
    &&& forall|c: CommandId| #[trigger]
        pending.contains_key(c) ==> entries.contains_key(c) && same_entry(entries[c], pending[c])
    &&& forall|c: CommandId| #[trigger]
        entries.contains_key(c) ==> pending.contains_key(c) || if entries[c].phase
            == Phase::Commit {
            table.has_reached(c, Phase::Commit)
        } else {
            table.has_reached(c, Phase::Accept)
        }
}

/// What an entry depends on is an entry, or this replica has it accepted.
pub open spec fn lacks_nothing(entries: Entries, table: Table) -> bool {
    forall|c: CommandId, d: CommandId|
        #![trigger entries[c].deps@.contains(d)]
        entries.contains_key(c) && entries[c].deps@.contains(d) ==> entries.contains_key(d)
            || table.has_reached(d, Phase::Accept)
}

/// And what a COMMIT entry depends on is a COMMIT entry, or this replica has
/// it committed.
pub open spec fn is_closed(entries: Entries, table: Table) -> bool {
    &&& lacks_nothing(entries, table)
    &&& forall|c: CommandId, d: CommandId|
        #![trigger entries[c].deps@.contains(d)]
        entries.contains_key(c) && entries[c].deps@.contains(d) && entries[c].phase == Phase::Commit
            ==> {
            ||| entries.contains_key(d) && entries[d].phase == Phase::Commit
            ||| table.has_reached(d, Phase::Commit)
        }
}

/// An entry that waits for nothing is installed as the selection has it: what
/// the selection commits is committed here, whatever order the payloads come
/// in.
pub(in crate::follower) proof fn theorem_a_commit_is_installed_as_one(
    entries: Entries,
    pending: Entries,
    before: Table,
    after: Table,
    c: CommandId,
    awaited: Awaited,
    key: Seq<u8>,
    result: Installed,
)
    requires
        before.is_sound(),
        installing(entries, pending, before),
        is_closed(entries, before),
        pending.contains_key(c),
        waits(pending, before, c, pending[c], awaited, None),
        installs(before, after, c, pending[c], key, result),
        !(result is Contradicts),
    ensures
        installing(entries, pending.remove(c), after),
        is_closed(entries, after),
        entries[c].phase == Phase::Commit ==> after.has_reached(c, Phase::Commit),
        after.has_reached(c, Phase::Accept),
{
    let entry = pending[c];
    let decided = before.has_reached(c, Phase::Commit);
    assert(is_installable(before, c, entry));
    assert forall|d: CommandId| d != c implies #[trigger] after.phase_of(d) == before.phase_of(
        d,
    ) by {
        if decided && result is Yes {
            assert(after.records.contains_key(d) == before.records.contains_key(d));
        }
    }
    if decided {
        if result is Yes {
            assert(after.records.contains_key(c) == before.records.contains_key(c));
        }
    } else if entry.phase == Phase::Commit {
        assert forall|d: CommandId| #[trigger] entry.deps@.contains(d) implies before.has_reached(
            d,
            Phase::Commit,
        ) by {
            assert(entries[c].deps@.contains(d));
            assert(!commits_first(pending, before, d));
            if entries.contains_key(d) && pending.contains_key(d) {
                assert(same_entry(entries[d], pending[d]));
            }
        }
    }
    assert forall|d: CommandId, phase: Phase| #[trigger]
        before.has_reached(d, phase) && (phase == Phase::Accept || phase
            == Phase::Commit) implies after.has_reached(d, phase) by {
        if d != c {
            assert(after.phase_of(d) == before.phase_of(d));
        }
    }
}

/// As long as an entry is pending, one of them waits for nothing but its own
/// payload or facts: no two wait for each other.
pub(in crate::follower) proof fn theorem_installing_goes_on(
    entries: Entries,
    pending: Entries,
    table: Table,
    order: Seq<CommandId>,
) -> (c: CommandId)
    requires
        installing(entries, pending, table),
        lacks_nothing(entries, table),
        is_order(entries, order),
        pending.dom() != Set::<CommandId>::empty(),
    ensures
        pending.contains_key(c),
        exists|on: Option<CommandId>| #[trigger]
            waits(pending, table, c, pending[c], Awaited { row: false, facts: false }, on) && (
            on is None || on == Some(c)),
{
    let some = choose|c: CommandId| pending.dom().contains(c);
    assert(pending.dom() =~= Set::empty() || pending.dom().contains(some));
    assert(order.to_set().contains(some));
    let at = choose|i: int| 0 <= i < order.len() && order[i] == some;
    let i = lemma_first_pending(order, pending, at);
    let c = order[i];
    let entry = pending[c];
    assert forall|d: CommandId| #[trigger] entry.deps@.contains(d) implies table.has_reached(
        d,
        Phase::Accept,
    ) && !commits_first(pending, table, d) by {
        assert(entries[c].deps@.contains(d));
        if entries.contains_key(d) {
            assert(crate::recovery::proof::needs(entries, c).contains(d));
            assert(order.take(i).to_set().contains(d));
            let j = choose|j: int| 0 <= j < i && order.take(i)[j] == d;
            assert(order[j] == d);
            assert(!pending.contains_key(d));
        }
    }
    let awaited = Awaited { row: false, facts: false };
    let on = if !is_nothing_in(entry) && table.phase_of(c) is None {
        Some(c)
    } else {
        None
    };
    assert(waits(pending, table, c, entry, awaited, on));
    c
}

pub proof fn lemma_first_pending(order: Seq<CommandId>, pending: Entries, at: int) -> (i: int)
    requires
        0 <= at < order.len(),
        pending.contains_key(order[at]),
    ensures
        0 <= i <= at,
        pending.contains_key(order[i]),
        forall|j: int| 0 <= j < i ==> !pending.contains_key(#[trigger] order[j]),
    decreases at,
{
    if exists|j: int| 0 <= j < at && pending.contains_key(#[trigger] order[j]) {
        let j = choose|j: int| 0 <= j < at && pending.contains_key(#[trigger] order[j]);
        lemma_first_pending(order, pending, j)
    } else {
        at
    }
}

// ---- What each entry waits on ----
impl Waiters {
    pub(in crate::follower) open spec fn inv(self) -> bool {
        sets_inv(&self.under)
    }

    pub(in crate::follower) open spec fn examines_all(self) -> bool {
        self.all
    }

    /// `c` waits for `blocker` to move.
    pub(in crate::follower) open spec fn holds(self, blocker: CommandId, c: CommandId) -> bool {
        self.under@.contains_key(blocker) && self.under@[blocker]@.contains(c)
    }

    pub(in crate::follower) open spec fn examines_none(self) -> bool {
        !self.examines_all() && forall|b: CommandId, c: CommandId| !#[trigger] self.holds(b, c)
    }

    /// `c` waits on one of `raised`, or is one that is pending.
    pub(in crate::follower) open spec fn is_raised<V>(
        self,
        pending: Map<CommandId, V>,
        raised: Set<CommandId>,
        c: CommandId,
    ) -> bool {
        ||| raised.contains(c) && pending.contains_key(c)
        ||| exists|b: CommandId| raised.contains(b) && #[trigger] self.holds(b, c)
    }

    /// Every pending entry is to be examined, or waits.
    pub(in crate::follower) open spec fn tracks(self, pending: Entries) -> bool {
        self.examines_all() || forall|c: CommandId| #[trigger]
            pending.contains_key(c) ==> exists|b: CommandId| #[trigger] self.holds(b, c)
    }
}

pub(in crate::follower) proof fn lemma_raised_next<V>(
    first: Waiters,
    before: Waiters,
    after: Waiters,
    pending: Map<CommandId, V>,
    all: Seq<CommandId>,
    i: int,
    examined: Set<CommandId>,
    now: Set<CommandId>,
)
    requires
        0 <= i < all.len(),
        all.no_duplicates(),
        forall|c: CommandId| #[trigger]
            examined.contains(c) <==> first.is_raised(pending, all.take(i).to_set(), c),
        forall|b: CommandId, c: CommandId| #[trigger]
            before.holds(b, c) <==> first.holds(b, c) && !all.take(i).to_set().contains(b),
        forall|b: CommandId, c: CommandId| #[trigger]
            after.holds(b, c) <==> before.holds(b, c) && b != all[i],
        forall|c: CommandId| #[trigger]
            now.contains(c) <==> examined.contains(c) || before.holds(all[i], c) || c == all[i]
                && pending.contains_key(c),
    ensures
        forall|c: CommandId| #[trigger]
            now.contains(c) <==> first.is_raised(pending, all.take(i + 1).to_set(), c),
        forall|b: CommandId, c: CommandId| #[trigger]
            after.holds(b, c) <==> first.holds(b, c) && !all.take(i + 1).to_set().contains(b),
{
    lemma_take_one(all, i);
    let read = all.take(i).to_set();
    let more = all.take(i + 1).to_set();
    assert forall|c: CommandId| #[trigger]
        now.contains(c) <==> first.is_raised(pending, more, c) by {
        assert(examined.contains(c) <==> first.is_raised(pending, read, c));
        assert(before.holds(all[i], c) <==> first.holds(all[i], c));
        if first.is_raised(pending, more, c) && !(more.contains(c) && pending.contains_key(c)) {
            let b = choose|b: CommandId| more.contains(b) && #[trigger] first.holds(b, c);
            assert(read.contains(b) || b == all[i]);
        }
    }
}

} // verus!
