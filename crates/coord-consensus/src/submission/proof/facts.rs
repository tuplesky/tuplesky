//! That a payload held here is of the facts its command was taken under, and
//! of the facts it was decided under once it is decided, whatever comes
//! (task-d139).
#![allow(missing_docs)]

use coord_types::identity::Digest32;
use coord_types::{CommandId, RetryKey};
use vstd::prelude::*;

use super::*;
use crate::catch_up::proof::installs;
use crate::commands::CommandRecord;
use crate::commands::proof::retiring;
use crate::nothing::proof::{is_alone, made_nothing, replaces_facts, takes_nothing};

verus! {

broadcast use crate::phase::proof::phase::comparisons;

/// `c` has a record that is decided.
pub open spec fn is_decided(table: Table, c: CommandId) -> bool {
    table.initialized(c) && rank(table.records[c].phase) >= rank(Phase::Commit)
}

/// What a replica keeps, and the facts that each command was decided under
/// here, which the table forgets with the record.
pub ghost struct Known {
    pub kept: Kept,
    pub decided: Map<CommandId, Digest32>,
}

impl Known {
    /// The payload held of `c` is of the facts of its record, and of those it
    /// was decided under. It is held where `c` is initialized or executed here.
    pub open spec fn holds_for(self, c: CommandId) -> bool {
        let table = self.kept.table;
        &&& self.kept.payloads.contains_key(c) ==> {
            let facts = facts_of(self.kept.payloads[c]);
            &&& table.initialized(c) || table.history.contains(c)
            &&& table.initialized(c) ==> table.records[c].payload == Some(facts)
            &&& self.decided.contains_key(c) ==> self.decided[c] == facts
        }
        &&& is_decided(table, c) ==> self.decided.contains_key(c) && table.records[c].payload
            == Some(self.decided[c])
        &&& self.decided.contains_key(c) ==> is_decided(table, c) || table.history.contains(c)
    }

    pub open spec fn holds_its_facts(self) -> bool {
        forall|c: CommandId| #[trigger] self.holds_for(c)
    }
}

/// `after` are the facts of what is decided in `table` or was `before`.
pub open spec fn decides(
    before: Map<CommandId, Digest32>,
    table: Table,
    after: Map<CommandId, Digest32>,
) -> bool {
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) <==> before.contains_key(c) || is_decided(table, c)
    &&& forall|c: CommandId| #[trigger] before.contains_key(c) ==> after[c] == before[c]
    &&& forall|c: CommandId| #[trigger]
        after.contains_key(c) && !before.contains_key(c) ==> table.records[c].payload == Some(
            after[c],
        )
}

/// What a replica does to the table, or to the payloads beside it.
#[allow(inconsistent_fields)]
pub(crate) enum Turn {
    /// A submission that was presented first ([`enter`]).
    Enters { submitted: Submitted, keys: Seq<Vec<u8>>, entered: Entered },
    /// A payload that came with its proposal ([`enter_relayed`]).
    Relays { submitted: Submitted, keys: Seq<Vec<u8>>, took: bool },
    /// A payload that its record lacks ([`Transferred::Binds`]).
    Binds { c: CommandId, payload: PayloadRecordV1 },
    /// A payload in place of another ([`rebind`]).
    Rebinds { c: CommandId, payload: PayloadRecordV1, done: bool },
    /// A command carried as nothing ([`crate::nothing::take_nothing`]).
    TakesNothing { c: CommandId, key: Seq<u8> },
    /// A command that a peer executed, with its payload unless it is nothing.
    Installs {
        c: CommandId,
        digest: Digest32,
        decided: CommandRecord,
        keys: Seq<Vec<u8>>,
        payload: Option<PayloadRecordV1>,
    },
    /// Payloads and bindings are dropped.
    Drops,
    /// A Sync releases a command that isn't decided.
    Releases { c: CommandId },
    /// Any other step of the table.
    Steps { step: Step },
}

/// Only a [`Turn`] of its own does what `step` does to a record's facts.
pub open spec fn leaves_the_facts(step: Step) -> bool {
    match step {
        Step::Initialize { result, .. } => result is Err,
        Step::Rebind { .. } | Step::Release { .. } => false,
        _ => true,
    }
}

pub(crate) open spec fn turns(before: Kept, turn: Turn, after: Kept) -> bool {
    match turn {
        Turn::Enters { submitted, keys, entered } => {
            &&& !before.table.history.contains(submitted.command)
            &&& entering(before, after, submitted, keys, entered)
        },
        Turn::Relays { submitted, keys, took } => relaying(before, after, submitted, keys, took),
        Turn::Binds { c, payload } => {
            &&& before.table.initialized(c)
            &&& before.table.records[c].payload == Some(facts_of(payload))
            &&& after == bound_to(before, c, payload)
        },
        Turn::Rebinds { c, payload, done } => rebinding_to(before, after, c, payload, done),
        Turn::TakesNothing { c, key } => {
            let replaced = replaces_facts(before.table, c);
            &&& takes_nothing(before.table, after.table, c, key)
            &&& after.payloads == if replaced {
                before.payloads.remove(c)
            } else {
                before.payloads
            }
        },
        Turn::Installs { c, digest, decided, keys, payload } => {
            &&& !before.table.executed(c)
            &&& installs(before.table, after.table, c, digest, decided, keys)
            &&& match payload {
                Some(payload) => {
                    &&& facts_of(payload) == digest
                    &&& after.payloads == before.payloads.insert(c, payload)
                },
                None => {
                    &&& before.table.initialized(c) ==> before.table.records[c].payload == Some(
                        digest,
                    )
                    &&& after.payloads == before.payloads
                },
            }
        },
        Turn::Drops => {
            &&& after.table == before.table
            &&& after.payloads.submap_of(before.payloads)
        },
        Turn::Releases { c } => {
            &&& steps(before.table, Step::Release { c }, after.table)
            &&& after.payloads == before.payloads.remove(c)
        },
        Turn::Steps { step } => {
            &&& leaves_the_facts(step)
            &&& steps(before.table, step, after.table)
            &&& after.payloads == before.payloads
        },
    }
}

pub(crate) open spec fn turned_at(run: Seq<Known>, taken: Seq<Turn>, i: int) -> bool {
    &&& turns(run[i].kept, taken[i], run[i + 1].kept)
    &&& decides(run[i].decided, run[i + 1].kept.table, run[i + 1].decided)
    &&& run[i + 1].kept.table.is_sound()
}

/// `run` is what the turns `taken` make of a replica whose payloads are of the
/// facts of their records.
pub(crate) open spec fn is_a_run(run: Seq<Known>, taken: Seq<Turn>) -> bool {
    &&& run.len() == taken.len() + 1
    &&& run[0].kept.table.is_sound()
    &&& run[0].holds_its_facts()
    &&& forall|i: int| 0 <= i < taken.len() ==> #[trigger] turned_at(run, taken, i)
}

/// The records after a step are those before, under the same facts and decided
/// if they were, or are history. What is new has no payload yet.
proof fn lemma_step_leaves_the_facts(before: Table, step: Step, after: Table)
    requires
        before.is_sound(),
        after.is_sound(),
        leaves_the_facts(step),
        steps(before, step, after),
    ensures
        leaves_others(before, after, None),
{
}

/// Every command, but the one named, is under the facts it was under, decided
/// if it was, or history.
pub open spec fn leaves_others(before: Table, after: Table, but: Option<CommandId>) -> bool {
    &&& forall|d: CommandId| #[trigger]
        after.initialized(d) && but != Some(d) ==> before.initialized(d) && after.records[d].payload
            == before.records[d].payload
    &&& forall|d: CommandId| #[trigger]
        before.initialized(d) && but != Some(d) ==> after.initialized(d) || after.history.contains(
            d,
        )
    &&& forall|d: CommandId| #[trigger]
        is_decided(before, d) && but != Some(d) ==> is_decided(after, d) || after.history.contains(
            d,
        )
    &&& forall|d: CommandId| #[trigger]
        before.history.contains(d) && but != Some(d) ==> after.history.contains(d)
}

/// `c`, which was new, is initialized under the facts of the step.
proof fn lemma_first_step(before: Table, step: Step, after: Table)
    requires
        before.is_sound(),
        after.is_sound(),
        step matches Step::Initialize { result: Ok(_), .. },
        steps(before, step, after),
    ensures
        step matches Step::Initialize { c, payload, .. } && {
            &&& leaves_others(before, after, Some(c))
            &&& !before.initialized(c)
            &&& after.initialized(c)
            &&& after.records[c].payload == Some(payload)
            &&& after.records[c].phase == Phase::PreAccept
        },
{
    match step {
        Step::Initialize { c, payload, keys, logged, result: Ok(made), .. } => {
            let kept = choose|kept: Table| #[trigger]
                retiring(before, kept) && crate::commands::proof::followed_all(
                    kept,
                    after,
                    c,
                    payload,
                    keys,
                    logged,
                    made,
                );
            assert forall|d: CommandId| #[trigger]
                before.initialized(d) && d != c implies after.initialized(d)
                || after.history.contains(d) by {
                assert(kept.records.contains_key(d) || kept.history.contains(d));
            }
        },
        _ => {},
    }
}

proof fn lemma_installed(
    before: Table,
    after: Table,
    c: CommandId,
    digest: Digest32,
    decided: CommandRecord,
    keys: Seq<Vec<u8>>,
)
    requires
        before.is_sound(),
        after.is_sound(),
        !before.executed(c),
        installs(before, after, c, digest, decided, keys),
    ensures
        leaves_others(before, after, Some(c)),
        is_decided(after, c),
        after.records[c].payload == Some(digest),
        is_decided(before, c) ==> before.records[c].payload == Some(digest),
{
    assert forall|d: CommandId| #[trigger] before.initialized(d) && d != c implies (
    after.initialized(d) || after.history.contains(d)) && (is_decided(before, d) ==> is_decided(
        after,
        d,
    ) || after.history.contains(d)) by {
        assert(after.phase_of(d) == before.phase_of(d));
        assert(after.records.contains_key(d) || !after.records.contains_key(d));
    }
    assert forall|d: CommandId| #[trigger]
        before.history.contains(d) && d != c implies after.history.contains(d) by {
        assert(after.phase_of(d) == before.phase_of(d));
        assert(!before.records.contains_key(d));
    }
}

/// What is known of every command but the one named still holds.
proof fn lemma_others_hold(before: Known, after: Known, but: Option<CommandId>)
    requires
        before.kept.table.is_sound(),
        after.kept.table.is_sound(),
        before.holds_its_facts(),
        decides(before.decided, after.kept.table, after.decided),
        leaves_others(before.kept.table, after.kept.table, but),
        forall|d: CommandId| #[trigger]
            after.kept.payloads.contains_key(d) && but != Some(d)
                ==> before.kept.payloads.contains_key(d) && after.kept.payloads[d]
                == before.kept.payloads[d],
    ensures
        forall|d: CommandId| but != Some(d) ==> #[trigger] after.holds_for(d),
{
    let (old, new) = (before.kept.table, after.kept.table);
    assert forall|d: CommandId| but != Some(d) implies #[trigger] after.holds_for(d) by {
        assert(before.holds_for(d));
        assert(new.initialized(d) ==> old.initialized(d));
        assert(old.initialized(d) ==> new.initialized(d) || new.history.contains(d));
        assert(is_decided(old, d) ==> is_decided(new, d) || new.history.contains(d));
        assert(old.history.contains(d) ==> new.history.contains(d));
        assert(after.decided.contains_key(d) <==> before.decided.contains_key(d) || is_decided(
            new,
            d,
        ));
    }
}

/// The command that a turn is about, if it is about one.
pub(crate) open spec fn about(turn: Turn) -> Option<CommandId> {
    match turn {
        Turn::Enters { submitted, .. } | Turn::Relays { submitted, .. } => Some(submitted.command),
        Turn::Binds { c, .. }
        | Turn::Rebinds { c, .. }
        | Turn::TakesNothing { c, .. }
        | Turn::Installs { c, .. }
        | Turn::Releases { c } => Some(c),
        Turn::Drops | Turn::Steps { .. } => None,
    }
}

/// `c`, which was new, is initialized under `facts`.
pub open spec fn is_new(before: Table, after: Table, c: CommandId, facts: Digest32) -> bool {
    &&& !before.initialized(c)
    &&& after.initialized(c)
    &&& after.records[c].payload == Some(facts)
    &&& after.records[c].phase == Phase::PreAccept
}

/// What a turn makes of the record of the command it is about, where that
/// isn't plain from [`turns`].
pub(crate) open spec fn settles(before: Table, turn: Turn, after: Table) -> bool {
    match turn {
        Turn::Enters { submitted, entered: Entered::Took(_), .. }
        | Turn::Relays { submitted, took: true, .. } => is_new(
            before,
            after,
            submitted.command,
            facts_of(submitted.payload),
        ),
        Turn::TakesNothing { c, .. } => before.phase_of(c) is None ==> is_new(
            before,
            after,
            c,
            NOTHING_ADMISSION,
        ),
        Turn::Installs { c, digest, .. } => {
            &&& is_decided(after, c)
            &&& after.records[c].payload == Some(digest)
            &&& is_decided(before, c) ==> before.records[c].payload == Some(digest)
        },
        Turn::Binds { .. } | Turn::Rebinds { .. } | Turn::Releases { .. } => true,
        _ => leaves_others(before, after, None),
    }
}

proof fn lemma_turn_settles(before: Kept, turn: Turn, after: Kept)
    requires
        before.table.is_sound(),
        after.table.is_sound(),
        turns(before, turn, after),
    ensures
        leaves_others(before.table, after.table, about(turn)),
        settles(before.table, turn, after.table),
{
    let (old, new) = (before.table, after.table);
    match turn {
        Turn::Enters { submitted, keys, entered } => {
            match entered {
                Entered::Took(made) => {
                    lemma_first_step(old, first_step(submitted, keys, true, Ok(made)), new);
                },
                Entered::Full => {
                    lemma_step_leaves_the_facts(
                        old,
                        first_step(submitted, keys, true, Err(InitError::Backpressure)),
                        new,
                    );
                },
                _ => {},
            }
        },
        Turn::Relays { submitted, keys, took } => {
            if took {
                let (between, made) = choose|between: Table, made: Initialized| #[trigger]
                    relayed_through(old, between, new, submitted, keys, made);
                assert(between.is_sound());
                lemma_first_step(old, first_step(submitted, keys, false, Ok(made)), between);
            } else {
                lemma_step_leaves_the_facts(
                    old,
                    first_step(submitted, keys, false, Err(InitError::Backpressure)),
                    new,
                );
            }
        },
        Turn::TakesNothing { c, key } => {
            if old.phase_of(c) is None {
                let (keys, made) = choose|keys: Seq<Vec<u8>>, made: Initialized|
                    is_alone(keys, key) && #[trigger] steps(old, made_nothing(c, keys, made), new);
                lemma_first_step(old, made_nothing(c, keys, made), new);
            }
        },
        Turn::Installs { c, digest, decided, keys, .. } => {
            lemma_installed(old, new, c, digest, decided, keys);
        },
        Turn::Steps { step } => {
            lemma_step_leaves_the_facts(old, step, new);
        },
        _ => {},
    }
}

/// What a turn leaves is of the facts that it was, or of those that the turn
/// brings.
proof fn lemma_turn_keeps(before: Known, turn: Turn, after: Known)
    requires
        before.kept.table.is_sound(),
        after.kept.table.is_sound(),
        before.holds_its_facts(),
        turns(before.kept, turn, after.kept),
        decides(before.decided, after.kept.table, after.decided),
    ensures
        after.holds_its_facts(),
{
    let new = after.kept.table;
    lemma_turn_settles(before.kept, turn, after.kept);
    if turn is Drops {
        assert forall|d: CommandId| #[trigger]
            after.kept.payloads.contains_key(d) implies before.kept.payloads.contains_key(d)
            && after.kept.payloads[d] == before.kept.payloads[d] by {
            assert(after.kept.payloads.submap_of(before.kept.payloads));
            assert(after.kept.payloads.dom().contains(d));
            assert(before.kept.payloads.dom().contains(d));
        }
    }
    lemma_others_hold(before, after, about(turn));
    assert forall|d: CommandId| #[trigger] after.holds_for(d) by {
        if about(turn) == Some(d) {
            assert(before.holds_for(d));
            assert(after.decided.contains_key(d) <==> before.decided.contains_key(d) || is_decided(
                new,
                d,
            ));
        }
    }
}

/// A payload held is always of the facts of its command's record.
pub(crate) proof fn theorem_a_payload_is_of_its_facts(run: Seq<Known>, taken: Seq<Turn>, i: int)
    requires
        is_a_run(run, taken),
        0 <= i < run.len(),
    ensures
        run[i].kept.table.is_sound(),
        run[i].holds_its_facts(),
    decreases i,
{
    if i > 0 {
        theorem_a_payload_is_of_its_facts(run, taken, i - 1);
        assert(turned_at(run, taken, i - 1));
        lemma_turn_keeps(run[i - 1], taken[i - 1], run[i]);
    }
}

proof fn lemma_decided_for_good(run: Seq<Known>, taken: Seq<Turn>, i: int, j: int, c: CommandId)
    requires
        is_a_run(run, taken),
        0 <= i <= j < run.len(),
        run[i].decided.contains_key(c),
    ensures
        run[j].decided.contains_key(c),
        run[j].decided[c] == run[i].decided[c],
    decreases j,
{
    if i < j {
        lemma_decided_for_good(run, taken, i, j - 1, c);
        assert(turned_at(run, taken, j - 1));
    }
}

/// Once a command is decided here, its record until it is history, and every
/// payload held of it ever after, are of the facts it was decided under. So it
/// is executed under those, and read under them by a peer.
pub(crate) proof fn theorem_what_is_decided_keeps_its_facts(
    run: Seq<Known>,
    taken: Seq<Turn>,
    i: int,
    j: int,
    c: CommandId,
)
    requires
        is_a_run(run, taken),
        0 <= i <= j < run.len(),
        is_decided(run[i].kept.table, c),
    ensures
        ({
            let facts = run[i].kept.table.records[c].payload;
            let then = run[j].kept;
            &&& is_decided(then.table, c) || then.table.history.contains(c)
            &&& then.table.initialized(c) ==> then.table.records[c].payload == facts
            &&& then.payloads.contains_key(c) ==> Some(facts_of(then.payloads[c])) == facts
        }),
{
    theorem_a_payload_is_of_its_facts(run, taken, i);
    theorem_a_payload_is_of_its_facts(run, taken, j);
    assert(run[i].holds_for(c));
    lemma_decided_for_good(run, taken, i, j, c);
    assert(run[j].holds_for(c));
}

/// `turn` initializes `c`, a command that is new here.
pub(crate) open spec fn takes(turn: Turn, c: CommandId) -> bool {
    match turn {
        Turn::Enters { submitted, entered, .. } => submitted.command == c && entered is Took,
        Turn::Relays { submitted, took, .. } => submitted.command == c && took,
        _ => false,
    }
}

proof fn lemma_stays_taken(run: Seq<Known>, taken: Seq<Turn>, i: int, j: int, c: CommandId)
    requires
        is_a_run(run, taken),
        0 <= i < j < run.len(),
        takes(taken[i], c),
        forall|k: int| i < k < j ==> (#[trigger] taken[k]) != (Turn::Releases { c }),
    ensures
        run[j].kept.table.initialized(c) || run[j].kept.table.history.contains(c),
    decreases j,
{
    theorem_a_payload_is_of_its_facts(run, taken, j - 1);
    assert(turned_at(run, taken, j - 1));
    assert(run[j - 1].holds_for(c));
    let (before, turn, after) = (run[j - 1], taken[j - 1], run[j]);
    theorem_a_payload_is_of_its_facts(run, taken, j);
    assert(after.holds_for(c));
    if i < j - 1 {
        lemma_stays_taken(run, taken, i, j - 1, c);
        lemma_turn_settles(before.kept, turn, after.kept);
    } else {
        assert(after.kept.payloads.contains_key(c));
    }
}

/// A command is initialized here once, whatever submissions, copies of its
/// proposal and payloads come for it, unless a Sync released it in between: no
/// second submission or relayed payload is taken as that of a new command. Its
/// facts can still change below COMMIT ([`Turn::Rebinds`]). From when it is
/// decided they are fixed ([`theorem_what_is_decided_keeps_its_facts`]).
pub(crate) proof fn theorem_a_command_is_taken_once(
    run: Seq<Known>,
    taken: Seq<Turn>,
    i: int,
    j: int,
    c: CommandId,
)
    requires
        is_a_run(run, taken),
        0 <= i < j < taken.len(),
        takes(taken[i], c),
        takes(taken[j], c),
    ensures
        exists|k: int| i < k < j && (#[trigger] taken[k]) == (Turn::Releases { c }),
{
    if forall|k: int| i < k < j ==> (#[trigger] taken[k]) != (Turn::Releases { c }) {
        lemma_stays_taken(run, taken, i, j, c);
        theorem_a_payload_is_of_its_facts(run, taken, j);
        assert(turned_at(run, taken, j));
        assert(turned_at(run, taken, j - 1));
        lemma_takes_the_new(run[j].kept, taken[j], run[j + 1].kept, c);
    }
}

proof fn lemma_takes_the_new(before: Kept, turn: Turn, after: Kept, c: CommandId)
    requires
        before.table.is_sound(),
        after.table.is_sound(),
        turns(before, turn, after),
        takes(turn, c),
    ensures
        !before.table.initialized(c),
        !before.table.history.contains(c),
{
}

/// What [`presented`] says of a submission is so, if `served` are commands
/// whose payload rows are durable, which is the caller's to give. It is a duplicate only under the very
/// facts of the payload held, and refused for its facts only where its command
/// is held under those that the refusal names. It is refused for its key only
/// where another command has it, and the caller is told so only if that
/// command's payload row is durable. It is to be initialized only if its key is
/// bound to nothing and its command isn't retired: there may be a record of it
/// all the same, which [`enter`] finds.
pub(crate) proof fn theorem_what_an_answer_says(
    known: Known,
    served: Set<CommandId>,
    key: RetryKey,
    c: CommandId,
    facts: Digest32,
)
    requires
        known.kept.table.is_sound(),
        known.holds_its_facts(),
    ensures
        ({
            let Kept { table, payloads, bindings } = known.kept;
            let is_held_under = |held: Digest32|
                {
                    &&& payloads.contains_key(c) && facts_of(payloads[c]) == held
                    &&& table.initialized(c) ==> table.records[c].payload == Some(held)
                    &&& known.decided.contains_key(c) ==> known.decided[c] == held
                };
            match presented(table, Attested { payloads, bindings, served }, key, c, facts) {
                Presented::First => !bindings.contains_key(key) && !table.history.contains(c),
                Presented::DecidedNothing => table.decided_nothing(c),
                Presented::OverNothing => !is_decided(table, c) && !table.executed(c),
                Presented::OtherCommand { bound, durable } => bindings[key] == bound && bound != c
                    && (durable ==> served.contains(bound)),
                Presented::Again => is_held_under(facts),
                Presented::OtherFacts { accepted } => accepted != facts && is_held_under(accepted),
                Presented::Gone => table.history.contains(c) || !payloads.contains_key(c),
            }
        }),
{
    assert(known.holds_for(c));
}

/// A payload sent for a command is held only beside a record of its own facts,
/// and replaces others only below COMMIT, for a selection or a proposal that
/// names its facts. Nothing is taken under facts that a selection rules out.
pub(crate) proof fn theorem_a_payload_sent_is_taken_as_sought(
    kept: Kept,
    key: RetryKey,
    c: CommandId,
    facts: Digest32,
    sought: Sought,
)
    ensures
        ({
            let Kept { table, payloads, bindings } = kept;
            let taken = transferred(table, payloads, bindings, key, c, facts, sought);
            &&& !(taken is Unwanted) ==> sought.named is None || sought.named == Some(facts)
            &&& taken is Submits ==> !table.initialized(c)
            &&& taken is Binds ==> table.initialized(c) && table.records[c].payload == Some(facts)
            &&& taken is Rebinds ==> {
                &&& table.initialized(c)
                &&& !is_decided(table, c)
                &&& sought.named == Some(facts) || sought.proposed == Some(facts)
            }
        }),
{
}

} // verus!
