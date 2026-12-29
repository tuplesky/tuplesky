//! What is durable when an acknowledgement leaves: the rows of its command,
//! and of everything that they name (task-d139).
#![allow(missing_docs)]

use coord_core::effect::BarrierId;
use coord_core::outbox::PendingSend;
use coord_core::outbox::proof::prerequisites_hold;
use coord_types::{CommandId, LocalJournalSeq};
use vstd::prelude::*;
use vstd::std_specs::cmp::OrdSpec;

use super::*;
use crate::commands::CommandRecord;
use crate::summary::proof::{
    Completion, Writes, completes, last_of, later, lemma_all_written, record_writes,
    removal_writes, step_completes, step_writes, theorem_newest_completion_wins,
};

verus! {

broadcast use {machine_laws, crate::phase::proof::phase::comparisons};
// ---- What a batch leaves settled ----

/// A batch that writes no more after `b`'s was given its barrier.
pub open spec fn is_newest_batch(ledger: Ledger, b: BarrierId) -> bool {
    forall|other: BarrierId| #[trigger]
        ledger.staged.contains_key(other) ==> other == b || other.cmp_spec(&b) is Less
}

/// `after` is `here` with the rows of `command` and of `carried` in the batch
/// `b`, as `stage` leaves it while a marker takes back `demoting`.
pub open spec fn writes_in(
    here: Here,
    b: BarrierId,
    demoting: Set<CommandId>,
    own: (CommandId, CommandRecord),
    with_payload: bool,
    carried: Seq<CommandId>,
    after: Here,
) -> bool {
    &&& after == Here { ledger: after.ledger, writing: after.writing, ..here }
    &&& stages(here.ledger, b, here.table, demoting, carried, own, after.ledger)
    &&& after.writing == queued_all(
        here.writing,
        b,
        if with_payload {
            carried.push(own.0)
        } else {
            carried
        },
    )
}

proof fn lemma_last_write_joined(batch: Batch, rows: Batch, c: CommandId)
    ensures
        last_write(batch + rows, c) == match last_write(rows, c) {
            Some(record) => Some(record),
            None => last_write(batch, c),
        },
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(batch + rows =~= batch);
    } else {
        assert((batch + rows).drop_last() =~= batch + rows.drop_last());
        assert((batch + rows).last() == rows.last());
        lemma_last_write_joined(batch, rows.drop_last(), c);
    }
}

/// A command written once in `rows` is written as it is there.
proof fn lemma_written_once(rows: Batch, i: int)
    requires
        0 <= i < rows.len(),
        forall|j: int, k: int|
            0 <= j < rows.len() && 0 <= k < rows.len() && j != k ==> (#[trigger] rows[j]).0 != (
            #[trigger] rows[k]).0,
    ensures
        last_write(rows, rows[i].0) == Some(rows[i].1),
    decreases rows.len(),
{
    if i < rows.len() - 1 {
        let before = rows.drop_last();
        assert(rows[i].0 != rows[rows.len() - 1].0);
        assert(before[i] == rows[i]);
        assert forall|j: int, k: int|
            0 <= j < before.len() && 0 <= k < before.len() && j != k implies (
        #[trigger] before[j]).0 != (#[trigger] before[k]).0 by {
            assert(before[j] == rows[j] && before[k] == rows[k]);
        }
        lemma_written_once(before, i);
    }
}

proof fn lemma_not_written(rows: Batch, c: CommandId)
    requires
        forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]).0 != c,
    ensures
        last_write(rows, c) is None,
    decreases rows.len(),
{
    if rows.len() > 0 {
        let before = rows.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies (#[trigger] before[i]).0 != c by {
            assert(before[i] == rows[i]);
        }
        lemma_not_written(before, c);
    }
}

/// What the newest row of each command is once `b`, the newest batch, writes
/// `rows` too.
proof fn lemma_newest_after(ledger: Ledger, b: BarrierId, rows: Batch, c: CommandId)
    requires
        rows.len() > 0,
        is_newest_batch(ledger, b),
    ensures
        last_write(rows, c) is Some ==> staged_all(ledger, b, rows).is_newest(
            c,
            last_write(rows, c),
        ) && staged_all(ledger, b, rows).is_written(c),
        last_write(rows, c) is None ==> {
            &&& staged_all(ledger, b, rows).is_written(c) == ledger.is_written(c)
            &&& forall|record: Option<CommandRecord>| #[trigger]
                ledger.is_newest(c, record) ==> staged_all(ledger, b, rows).is_newest(c, record)
        },
{
    let after = staged_all(ledger, b, rows);
    lemma_last_write_joined(ledger.batch(b), rows, c);
    if last_write(rows, c) is Some {
        let record = last_write(rows, c)->Some_0;
        assert(after.staged.contains_key(b));
        assert forall|other: BarrierId| #[trigger]
            after.staged.contains_key(other) && last_write(
                after.staged[other],
                c,
            ) is Some implies other == b || other.cmp_spec(&b) is Less by {
            assert(other == b || ledger.staged.contains_key(other));
        }
        assert(stages_newest(after.staged, c, b, record));
    } else {
        assert forall|other: BarrierId| #[trigger] after.staged.contains_key(other) implies (
        last_write(after.staged[other], c) == if ledger.staged.contains_key(other) {
            last_write(ledger.staged[other], c)
        } else {
            None
        }) by {}
        if ledger.is_staged(c) {
            let other = choose|other: BarrierId| #[trigger]
                ledger.staged.contains_key(other) && last_write(ledger.staged[other], c) is Some;
            assert(after.staged.contains_key(other));
        }
        if after.is_staged(c) {
            let other = choose|other: BarrierId| #[trigger]
                after.staged.contains_key(other) && last_write(after.staged[other], c) is Some;
            assert(ledger.staged.contains_key(other));
        }
        assert forall|record: Option<CommandRecord>| #[trigger]
            ledger.is_newest(c, record) implies after.is_newest(c, record) by {
            if record is Some && newest_staged(ledger.staged, c, record) {
                let at = choose|at: BarrierId| #[trigger]
                    stages_newest(ledger.staged, c, at, record->Some_0);
                assert(ledger.staged.contains_key(at));
                assert(after.staged.contains_key(at));
                assert(stages_newest(after.staged, c, at, record->Some_0));
            } else {
                assert forall|other: BarrierId| #[trigger]
                    after.staged.contains_key(other) implies last_write(
                    after.staged[other],
                    c,
                ) is None by {
                    assert(ledger.staged.contains_key(other) || other == b);
                }
            }
        }
    }
}

/// What a vote's batch leaves: the rows of its command and of all it carries
/// are settled, what was settled still is, and so nothing is owed of what the
/// command or one it carries depends on. The premises: the batch's barrier is
/// the newest given, it did not fail, `own` holds the dependencies and the
/// facts of the command's record, and the batch writes the payload row unless
/// one is durable or in flight already.
pub proof fn theorem_a_batch_settles_what_it_names(
    here: Here,
    b: BarrierId,
    demoting: Set<CommandId>,
    own: (CommandId, CommandRecord),
    with_payload: bool,
    carried: Seq<CommandId>,
    after: Here,
)
    requires
        carries(here, own.0, own.1.deps@, carried),
        writes_in(here, b, demoting, own, with_payload, carried, after),
        is_newest_batch(here.ledger, b),
        !here.failed.contains(b),
        here.table.records.contains_key(own.0),
        holds_as(own.1, here.table.records[own.0]),
        here.has_payload_row(own.0) || with_payload && here.payloads.contains(own.0),
    ensures
        after.is_settled(own.0) && after.is_current(own.0),
        after.ledger.is_newest(own.0, Some(own.1)),
        forall|c: CommandId| #[trigger]
            carried.contains(c) ==> after.is_settled(c) && after.is_current(c),
        forall|c: CommandId| #[trigger] here.is_settled(c) ==> after.is_settled(c),
        forall|c: CommandId| #[trigger]
            is_named(here, own.1.deps@, carried, c) ==> after.is_covered(c),
{
    let copied = choose|rows: Batch| #[trigger]
        copies(here.table, demoting, carried, rows) && after.ledger == staged_all(
            here.ledger,
            b,
            rows.push(own),
        );
    let rows = copied.push(own);
    let listed = if with_payload {
        carried.push(own.0)
    } else {
        carried
    };
    lemma_queued_all(here.writing, b, listed);
    lemma_listed_push(carried, own.0);
    assert forall|j: int, k: int| 0 <= j < rows.len() && 0 <= k < rows.len() && j != k implies (
    #[trigger] rows[j]).0 != (#[trigger] rows[k]).0 by {
        assert(j < carried.len() ==> rows[j] == copied[j] && carried.contains(carried[j]));
        assert(k < carried.len() ==> rows[k] == copied[k] && carried.contains(carried[k]));
    }
    assert forall|c: CommandId, w: BarrierId| #[trigger] here.writes(w, c) implies after.writes(
        w,
        c,
    ) by {}
    assert forall|c: CommandId| #[trigger] here.has_payload_row(c) implies after.has_payload_row(
        c,
    ) by {
        if !here.payload_stands(c) {
            let w = choose|w: BarrierId| #[trigger] here.writes(w, c);
            assert(after.writes(w, c));
        }
    }
    assert forall|i: int| 0 <= i < rows.len() implies after.is_settled((#[trigger] rows[i]).0)
        && after.is_current(rows[i].0) && after.ledger.is_newest(rows[i].0, Some(rows[i].1)) by {
        let c = rows[i].0;
        lemma_written_once(rows, i);
        lemma_newest_after(here.ledger, b, rows, c);
        assert(after.ledger.is_newest(c, Some(rows[i].1)));
        if i < carried.len() {
            assert(rows[i] == copied[i]);
            assert(c == carried[i]);
            assert(here.is_writable(carried[i]));
            assert(holds_as(rows[i].1, here.table.records[c]));
            assert(listed.contains(c)) by {
                assert(carried.contains(c));
            }
            if !here.is_nothing(c) {
                assert(after.writes(b, c));
            }
        } else if !here.has_payload_row(c) {
            assert(listed.contains(c));
            assert(after.writes(b, c));
        }
    }
    assert(rows[carried.len() as int] == own);
    assert forall|c: CommandId| #[trigger] carried.contains(c) implies after.is_settled(c)
        && after.is_current(c) by {
        let i = choose|i: int| 0 <= i < carried.len() && carried[i] == c;
        assert(rows[i] == copied[i]);
        assert(rows[i].0 == c);
    }
    assert forall|c: CommandId| #[trigger] here.is_settled(c) implies after.is_settled(c) by {
        if exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == c {
            let i = choose|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == c;
            assert(after.is_settled(rows[i].0));
        } else {
            lemma_not_written(rows, c);
            lemma_newest_after(here.ledger, b, rows, c);
            if here.is_current(c) && here.table.records.contains_key(c) {
                let row = choose|row: CommandRecord| #[trigger]
                    here.ledger.is_newest(c, Some(row)) && holds_as(row, here.table.records[c]);
                assert(after.ledger.is_newest(c, Some(row)));
            }
        }
    }
    assert forall|c: CommandId| #[trigger]
        is_named(here, own.1.deps@, carried, c) implies after.is_covered(c) by {
        if c != own.0 && !carried.contains(c) {
            assert(here.is_covered(c));
        }
    }
}

// ---- What an acknowledgement leaves over ----
/// `x` comes before `c` by the newest rows written here: `c` itself, or what
/// the row of one that does names and this replica can write.
pub open spec fn comes_before(
    here: Here,
    chain: Seq<CommandId>,
    c: CommandId,
    x: CommandId,
) -> bool {
    &&& chain.len() > 0
    &&& chain[0] == c
    &&& chain.last() == x
    &&& forall|i: int| 0 < i < chain.len() ==> #[trigger] is_link(here, chain, i)
}

pub open spec fn is_link(here: Here, chain: Seq<CommandId>, i: int) -> bool {
    &&& here.is_writable(chain[i])
    &&& exists|row: CommandRecord| #[trigger]
        here.ledger.is_newest(chain[i - 1], Some(row)) && row.deps@.contains(chain[i])
}

/// Nothing is owed of what a row written here names.
pub open spec fn is_closed(here: Here) -> bool {
    forall|c: CommandId, row: CommandRecord, d: CommandId|
        #![trigger here.ledger.is_newest(c, Some(row)), row.deps@.contains(d)]
        here.ledger.is_newest(c, Some(row)) && row.deps@.contains(d) ==> here.is_covered(d)
}

/// A vote's batch keeps it so.
pub proof fn theorem_a_batch_leaves_nothing_owed(
    here: Here,
    b: BarrierId,
    demoting: Set<CommandId>,
    own: (CommandId, CommandRecord),
    with_payload: bool,
    carried: Seq<CommandId>,
    after: Here,
)
    requires
        is_closed(here),
        carries(here, own.0, own.1.deps@, carried),
        writes_in(here, b, demoting, own, with_payload, carried, after),
        is_newest_batch(here.ledger, b),
        !here.failed.contains(b),
        here.table.records.contains_key(own.0),
        holds_as(own.1, here.table.records[own.0]),
        here.has_payload_row(own.0) || with_payload && here.payloads.contains(own.0),
    ensures
        is_closed(after),
{
    theorem_a_batch_settles_what_it_names(here, b, demoting, own, with_payload, carried, after);
    let copied = choose|rows: Batch| #[trigger]
        copies(here.table, demoting, carried, rows) && after.ledger == staged_all(
            here.ledger,
            b,
            rows.push(own),
        );
    let rows = copied.push(own);
    assert forall|j: int, k: int| 0 <= j < rows.len() && 0 <= k < rows.len() && j != k implies (
    #[trigger] rows[j]).0 != (#[trigger] rows[k]).0 by {
        assert(j < carried.len() ==> rows[j] == copied[j] && carried.contains(carried[j]));
        assert(k < carried.len() ==> rows[k] == copied[k] && carried.contains(carried[k]));
    }
    assert forall|c: CommandId, row: CommandRecord, d: CommandId|
        #![trigger after.ledger.is_newest(c, Some(row)), row.deps@.contains(d)]
        after.ledger.is_newest(c, Some(row)) && row.deps@.contains(d) implies after.is_covered(
        d,
    ) by {
        lemma_newest_after(here.ledger, b, rows, c);
        lemma_newest_is_one(after.ledger, c, Some(row));
        if exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == c {
            let i = choose|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == c;
            lemma_written_once(rows, i);
            assert(row == rows[i].1);
            if i < carried.len() {
                assert(rows[i] == copied[i]);
                assert(here.table.records[carried[i]].deps@.contains(d));
            } else {
                assert(rows[i] == own);
            }
            assert(is_named(here, own.1.deps@, carried, d));
        } else {
            lemma_not_written(rows, c);
            lemma_a_newest(here.ledger, c);
            let old = choose|old: Option<CommandRecord>| here.ledger.is_newest(c, old);
            assert(after.ledger.is_newest(c, old));
            assert(old == Some(row));
            assert(here.is_covered(d));
            assert(here.is_settled(d) ==> after.is_settled(d));
        }
    }
}

/// Every command has a newest row, or none.
proof fn lemma_a_newest(ledger: Ledger, c: CommandId)
    ensures
        exists|newest: Option<CommandRecord>| ledger.is_newest(c, newest),
{
    let writers = ledger.staged.dom().filter(
        |b: BarrierId| last_write(ledger.staged[b], c) is Some,
    );
    if writers.len() == 0 {
        assert forall|b: BarrierId| #[trigger] ledger.staged.contains_key(b) implies last_write(
            ledger.staged[b],
            c,
        ) is None by {
            assert(!writers.contains(b));
        }
        assert(ledger.is_newest(c, ledger.record(c)));
    } else {
        let b = lemma_greatest(writers);
        assert(writers.contains(b));
        let record = last_write(ledger.staged[b], c)->Some_0;
        assert forall|other: BarrierId| #[trigger]
            ledger.staged.contains_key(other) && last_write(
                ledger.staged[other],
                c,
            ) is Some implies other == b || other.cmp_spec(&b) is Less by {
            assert(writers.contains(other));
        }
        assert(stages_newest(ledger.staged, c, b, record));
        assert(ledger.is_newest(c, Some(record)));
    }
}

proof fn lemma_greatest(barriers: Set<BarrierId>) -> (greatest: BarrierId)
    requires
        barriers.len() > 0,
    ensures
        barriers.contains(greatest),
        forall|b: BarrierId| #[trigger]
            barriers.contains(b) ==> b == greatest || b.cmp_spec(&greatest) is Less,
    decreases barriers.len(),
{
    let one = barriers.choose();
    let rest = barriers.remove(one);
    if rest.len() == 0 {
        assert forall|b: BarrierId| #[trigger] barriers.contains(b) implies b == one by {
            assert(b != one ==> rest.contains(b));
        }
        one
    } else {
        let other = lemma_greatest(rest);
        lemma_barriers(one, other, other);
        assert forall|b: BarrierId| #[trigger] barriers.contains(b) && b != one implies b == other
            || b.cmp_spec(&other) is Less by {
            assert(rest.contains(b));
        }
        if one.cmp_spec(&other) is Less {
            other
        } else {
            assert forall|b: BarrierId| #[trigger] barriers.contains(b) implies b == one
                || b.cmp_spec(&one) is Less by {
                lemma_barriers(b, other, one);
            }
            one
        }
    }
}

/// Of two barriers one is less, and what is less than the less is less.
proof fn lemma_barriers(a: BarrierId, b: BarrierId, c: BarrierId)
    ensures
        a.cmp_spec(&b) is Less && b.cmp_spec(&c) is Less ==> a.cmp_spec(&c) is Less,
        a == b || a.cmp_spec(&b) is Less || b.cmp_spec(&a) is Less,
{
    assert(vstd::laws_cmp::obeys_cmp::<BarrierId>());
    assert(vstd::laws_cmp::obeys_cmp_concrete_eq::<BarrierId>());
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
}

/// Where in the run after an acknowledgement was published each batch it waits
/// for became durable, and at which place of the journal.
pub struct Landed {
    pub at: Map<BarrierId, int>,
    pub sequence: Map<BarrierId, LocalJournalSeq>,
}

/// `run` is the ledger from the moment an acknowledgement was published to the
/// moment it left, as far as `x` goes. The premises, on the journal and on what
/// is written since: the batches that write `x` are in the journal in the order
/// of their barriers and after the row of `x` that was durable, none of those
/// in flight removes `x`, and nothing written since writes it. A batch still
/// open when the acknowledgement was published, as a frame's is, takes the rows
/// of other commands after that ([`lands_as`]).
pub open spec fn lands(
    here: Here,
    seen: Set<BarrierId>,
    run: Seq<Ledger>,
    steps: Seq<Option<Completion>>,
    landed: Landed,
    x: CommandId,
) -> bool {
    &&& completes(run, steps, x)
    &&& run[0] == here.ledger
    &&& forall|b: BarrierId| #[trigger]
        here.ledger.outstanding(b) && seen.contains(b) ==> landed.at.contains_key(b) && 0
            <= landed.at[b] < steps.len() && lands_as(
            steps[landed.at[b]],
            here.ledger.writes(b),
            landed.sequence[b],
            x,
        )
    &&& forall|b: BarrierId| #[trigger]
        here.ledger.outstanding(b) ==> !here.ledger.removed(b).contains(x)
    &&& forall|b: BarrierId| #[trigger]
        stages_it(here.ledger, b, x) ==> !later(here.ledger.row_of(x), landed.sequence[b])
    &&& forall|a: BarrierId, b: BarrierId| #[trigger]
        stages_it(here.ledger, a, x) && #[trigger] stages_it(here.ledger, b, x) && a.cmp_spec(
            &b,
        ) is Less ==> landed.sequence[a]@ < landed.sequence[b]@
    &&& forall|i: int|
        0 <= i < steps.len() && #[trigger] step_writes(steps, i, x) ==> exists|b: BarrierId|
         #[trigger]
            stages_it(here.ledger, b, x) && landed.at[b] == i
}

/// The step completes a batch at `sequence`, and what the batch makes of `x` is
/// what `writes` did, whatever it writes of other commands.
pub open spec fn lands_as(
    step: Option<Completion>,
    writes: Writes,
    sequence: LocalJournalSeq,
    x: CommandId,
) -> bool {
    &&& step is Some
    &&& step->Some_0.sequence == sequence
    &&& last_of(step->Some_0.writes, x) == last_of(writes, x)
}

pub open spec fn stages_it(ledger: Ledger, b: BarrierId, x: CommandId) -> bool {
    ledger.staged.contains_key(b) && last_write(ledger.staged[b], x) is Some
}

/// When an acknowledgement leaves, every row it claims is durable: of each
/// command `x` that was settled when it was published, the durable row is the
/// newest that was written then, so it holds the dependencies and the facts of
/// the record if that row did, and the payload row is durable, unless `x` is
/// nothing and has none.
pub proof fn theorem_an_acknowledgement_leaves_over_durable_rows(
    here: Here,
    send: PendingSend,
    seen: Set<BarrierId>,
    through: LocalJournalSeq,
    run: Seq<Ledger>,
    steps: Seq<Option<Completion>>,
    landed: Landed,
    x: CommandId,
)
    requires
        forall|b: BarrierId| #[trigger] here.in_flight(b) ==> send.requires@.contains(b),
        prerequisites_hold(send, seen, through),
        lands(here, seen, run, steps, landed, x),
        here.is_settled(x),
    ensures
        run.last().record(x) is Some,
        here.ledger.is_newest(x, run.last().record(x)),
        here.is_current(x) && here.table.records.contains_key(x) ==> holds_as(
            run.last().record(x)->Some_0,
            here.table.records[x],
        ),
        here.is_nothing(x) || here.served.contains(x) || exists|b: BarrierId| #[trigger]
            here.writes(b, x) && seen.contains(b),
{
    let ledger = here.ledger;
    assert forall|b: BarrierId| #[trigger] here.in_flight(b) implies seen.contains(b) by {
        let i = choose|i: int| 0 <= i < send.requires@.len() && send.requires@[i] == b;
        assert(seen.contains(send.requires@[i]));
    }
    lemma_a_newest(ledger, x);
    let newest = choose|newest: Option<CommandRecord>| ledger.is_newest(x, newest);
    if newest is Some && newest_staged(ledger.staged, x, newest) {
        let b = choose|b: BarrierId| #[trigger] stages_newest(ledger.staged, x, b, newest->Some_0);
        assert(ledger.outstanding(b));
        assert(here.in_flight(b));
        assert(stages_it(ledger, b, x));
        let at = landed.at[b];
        lemma_last_of(ledger, b, x);
        assert(step_writes(steps, at, x));
        assert forall|i: int|
            0 <= i < steps.len() && i != at && #[trigger] step_writes(
                steps,
                i,
                x,
            ) implies steps[i]->Some_0.sequence@ < steps[at]->Some_0.sequence@ by {
            let other = choose|other: BarrierId| #[trigger]
                stages_it(ledger, other, x) && landed.at[other] == i;
            assert(ledger.outstanding(other));
            assert(here.in_flight(other));
            assert(ledger.staged.contains_key(other));
        }
        theorem_newest_completion_wins(run, steps, x, at);
    } else {
        assert forall|i: int| 0 <= i < steps.len() implies !#[trigger] step_writes(steps, i, x) by {
            if step_writes(steps, i, x) {
                let other = choose|other: BarrierId| #[trigger]
                    stages_it(ledger, other, x) && landed.at[other] == i;
                assert(ledger.staged.contains_key(other));
            }
        }
        lemma_as_it_was(run, steps, x, steps.len() as int);
        assert(!ledger.is_staged(x));
    }
    if here.is_current(x) && here.table.records.contains_key(x) {
        lemma_newest_is_one(ledger, x, run.last().record(x));
    }
    if !here.payload_stands(x) {
        let b = choose|b: BarrierId| #[trigger] here.writes(b, x);
        assert(here.in_flight(b));
    }
}

/// The same of every command that comes before `c`, if nothing is owed of what
/// the rows name.
pub proof fn theorem_what_comes_before_is_settled(
    here: Here,
    chain: Seq<CommandId>,
    c: CommandId,
    x: CommandId,
)
    requires
        is_closed(here),
        here.is_settled(c),
        comes_before(here, chain, c, x),
    ensures
        here.is_settled(x),
    decreases chain.len(),
{
    if chain.len() > 1 {
        let last = chain.len() - 1;
        let before = chain.drop_last();
        assert(is_link(here, chain, last));
        assert forall|i: int| 0 < i < before.len() implies #[trigger] is_link(here, before, i) by {
            assert(is_link(here, chain, i));
            assert(before[i] == chain[i] && before[i - 1] == chain[i - 1]);
        }
        assert(before.last() == chain[last - 1]);
        theorem_what_comes_before_is_settled(here, before, c, before.last());
        let row = choose|row: CommandRecord| #[trigger]
            here.ledger.is_newest(chain[last - 1], Some(row)) && row.deps@.contains(chain[last]);
        assert(here.is_covered(x));
    }
}

/// What a batch in flight that doesn't remove `x` makes of it.
proof fn lemma_last_of(ledger: Ledger, b: BarrierId, x: CommandId)
    requires
        !ledger.removed(b).contains(x),
    ensures
        last_of(ledger.writes(b), x) == match last_write(ledger.batch(b), x) {
            Some(record) => Some(Some(record)),
            None => None,
        },
{
    lemma_last_of_records(removal_writes(ledger.removed(b)), ledger.batch(b), x);
    lemma_last_of_removals(ledger.removed(b), x);
    assert(ledger.writes(b) =~= removal_writes(ledger.removed(b)) + record_writes(ledger.batch(b)));
}

proof fn lemma_last_of_removals(removed: Seq<CommandId>, x: CommandId)
    requires
        !removed.contains(x),
    ensures
        last_of(removal_writes(removed), x) is None,
    decreases removed.len(),
{
    if removed.len() > 0 {
        let rest = removed.drop_last();
        assert(removed.contains(removed.last()));
        assert forall|c: CommandId| #[trigger] rest.contains(c) implies removed.contains(c) by {
            let i = choose|i: int| 0 <= i < rest.len() && rest[i] == c;
            assert(removed[i] == c);
        }
        assert(removal_writes(removed).drop_last() =~= removal_writes(rest));
        lemma_last_of_removals(rest, x);
    }
}

proof fn lemma_last_of_records(
    before: Seq<(CommandId, Option<CommandRecord>)>,
    batch: Batch,
    x: CommandId,
)
    ensures
        last_of(before + record_writes(batch), x) == match last_write(batch, x) {
            Some(record) => Some(Some(record)),
            None => last_of(before, x),
        },
    decreases batch.len(),
{
    let all = before + record_writes(batch);
    if batch.len() == 0 {
        assert(all =~= before);
    } else {
        assert(all.drop_last() =~= before + record_writes(batch.drop_last()));
        assert(all.last() == (batch.last().0, Some(batch.last().1)));
        lemma_last_of_records(before, batch.drop_last(), x);
    }
}

/// A run in which nothing writes `x` leaves its row.
proof fn lemma_as_it_was(run: Seq<Ledger>, steps: Seq<Option<Completion>>, x: CommandId, n: int)
    requires
        completes(run, steps, x),
        0 <= n <= steps.len(),
        forall|i: int| 0 <= i < steps.len() ==> !#[trigger] step_writes(steps, i, x),
    ensures
        run[n].row_of(x) == run[0].row_of(x),
    decreases n,
{
    if n > 0 {
        lemma_as_it_was(run, steps, x, n - 1);
        assert(step_completes(run, steps, n - 1, x));
        assert(!step_writes(steps, n - 1, x));
        if let Some(done) = steps[n - 1] {
            lemma_all_written(run[n - 1].rows, done.writes, done.sequence, x);
        }
    }
}

} // verus!
