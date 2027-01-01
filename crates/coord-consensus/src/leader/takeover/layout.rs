//! The log of a domain's first frame ballot (TIP-0003, Section 7): what its
//! candidate won with, after all that it executed.
#![cfg_attr(
    not(test),
    allow(dead_code, reason = "the machine that binds it comes next (F4)")
)]

use super::*;
use crate::commands::CommandRecord;
use crate::frames::Entry;
use crate::index::CommandSet;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

} // verus!
/// Why a selection has no layout. The candidate gives its ballot up.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoLayout {
    /// The entry depends on a command that is neither executed here nor
    /// before it.
    Early(CommandId),
    /// The command is to be proposed again, and nothing here says what it is.
    Missing(CommandId),
    /// The command was committed here since the report was cut, and waits to
    /// be executed. What catch-up brings is executed before the layout.
    Waiting(CommandId),
    /// So many entries name each other: no order has them all.
    Unordered(usize),
    /// Neither the selection nor this replica has the command's admission.
    Unnamed(CommandId),
    /// The command ends the configuration, which only a frame ballot orders (rule 13).
    End(CommandId),
}

/// The admission of what `made` proposes.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == admission_of(table@, *made),
))]
fn admission(table: &CommandTable, made: &Reproposal) -> Option<Digest32> {
    match made.value {
        Selected::Nothing => Some(crate::commands::NOTHING_ADMISSION),
        Selected::Facts(facts) => Some(facts),
        Selected::Held => match table.record(&made.command) {
            Some(record) => record.payload,
            None => None,
        },
    }
}

/// Whether each of `deps` was executed here or is in `placed`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == all_before(table@, deps@, placed@),
))]
fn comes_after_all(table: &CommandTable, deps: &[CommandId], placed: &CommandSet) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            table.inv(),
            i <= deps@.len(),
            forall|k: int| 0 <= k < i ==> table@.executed(#[trigger] deps@[k]) || placed@.contains(deps@[k]),
        decreases
            deps@.len() - i,
    ))]
    while i < deps.len() {
        if !executed_here(table, &deps[i]) && !placed.contains(&deps[i]) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(deps@.contains(deps@[i as int]));
            }
            return false;
        }
        i += 1;
    }
    true
}

/// What the log has after its start, if the candidate starts it where it
/// executed to: the entries and the re-proposed commands of `decision`, in the
/// order in which [`plan`] proposes them, without what it executed.
///
/// `order` is that of the entries, and `key` the one that every command names.
/// Of what arrived after the candidate cut its report, the selection may have a
/// part, from the others' reports. What it doesn't have isn't in here: the
/// leader proposes it in its frames.
///
/// The caller has executed as far as every reporter it counts: nothing here
/// tells how far they were.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        selection_inv(*decision),
        table.inv(),
        is_order(decision.entries@, order@),
        won(*decision, table@, key@).apart(),
    ensures
        r matches Ok(log) ==> is_layout(won(*decision, table@, key@), log@),
))]
pub(in crate::leader) fn lay_out(
    decision: &SyncDecision,
    order: &[CommandId],
    table: &CommandTable,
    key: &[u8],
) -> Result<Vec<Entry>, NoLayout> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost on = won(*decision, table@, key@);
    }
    let arrived = BTreeSet::new();
    let planned = plan(decision, order, &arrived, table, key);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost whole = planned;
    }
    let TakeOver {
        entries: mut made,
        mut chain,
        tails: _,
    } = planned;
    made.append(&mut chain);
    let mut log: Vec<Entry> = Vec::new();
    let mut placed = CommandSet::new();
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(made@ =~= whole.made());
        lemma_none(on, made@);
        assert(names(log@).to_set() =~= placed@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            table.inv(),
            selection_inv(*decision),
            on == won(*decision, table@, key@),
            i <= made@.len(),
            lays_out(on, made@.take(i as int), log@),
            placed@ == names(log@).to_set(),
        decreases
            made@.len() - i,
    ))]
    while i < made.len() {
        let one = &made[i];
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = log@;
        }
        if !executed_here(table, &one.command) {
            // An entry's place is after what it was selected with. Today's
            // order keeps to that wherever the selection has no gap, which a
            // late candidate's may have.
            if let Some(entry) = decision.entries.get(&one.command) {
                if !comes_after_all(table, &entry.deps, &placed) {
                    return Err(NoLayout::Early(one.command));
                }
            }
            let Some(admission) = admission(table, one) else {
                return Err(NoLayout::Unnamed(one.command));
            };
            log.push(Entry {
                command: one.command,
                admission,
            });
            placed.insert(one.command);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_names(before, log@.last());
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_next(on, made@, i as int, before, log@);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(made@.take(i as int) =~= whole.made());
    }
    // Before the commands to be proposed again, one of which it may be.
    let committed = table.commands_where(specified!(
        (r: bool => ensures r == (record.payload is Some && record.phase == Phase::Commit))
        |record: &CommandRecord| -> bool {
            record.payload.is_some() && record.phase == Phase::Commit
        }
    ));
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            table.inv(),
            on == won(*decision, table@, key@),
            i <= committed@.len(),
            placed@ == names(log@).to_set(),
            forall|k: int| 0 <= k < i ==> table@.executed(#[trigger] committed@[k])
                || names(log@).contains(committed@[k]),
        decreases
            committed@.len() - i,
    ))]
    while i < committed.len() {
        if !executed_here(table, &committed[i]) && !placed.contains(&committed[i]) {
            return Err(NoLayout::Waiting(committed[i]));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|c: CommandId| #[trigger] on.table.committed(c) implies
            names(log@).contains(c) by {
            assert(table@.records.contains_key(c));
            assert(committed@.contains(c));
            let k = committed@.index_of(c);
            assert(committed@[k] == c);
        }
    }
    let listed = decision.reproposed.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_ascending(listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == all,
            table.inv(),
            on == won(*decision, table@, key@),
            placed@ == names(log@).to_set(),
            forall|k: int| 0 <= k < iter.index() ==> table@.executed(#[trigger] all[k])
                || names(log@).contains(all[k]),
    ))]
    for command in listed {
        if !executed_here(table, command) && !placed.contains(command) {
            return Err(NoLayout::Missing(*command));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|c: CommandId| #[trigger] on.decision.reproposed@.contains(c) implies
            on.table.executed(c) || names(log@).contains(c) by {
            assert(all.to_set().contains(c));
        }
        assert(whole.takes(on) && lays_out(on, whole.made(), log@));
    }
    Ok(log)
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use coord_types::ids::{Ballot, ConfigurationEpoch, ReplicaId};

    use super::*;
    use crate::commands::NOTHING_ADMISSION;
    use crate::recovery::entry_order;

    const KEY: &[u8] = b"k";

    fn id(n: u8) -> CommandId {
        CommandId(Digest32([n; 32]))
    }

    /// The facts that the command is admitted under.
    fn facts(n: u8) -> Digest32 {
        Digest32([n + 100; 32])
    }

    fn entry(n: u8, after: &[u8]) -> (CommandId, SyncEntry) {
        let entry = SyncEntry {
            command: id(n),
            phase: Phase::Accept,
            deps: after.iter().copied().map(id).collect(),
            path: Digest32([0; 32]),
            paths: Vec::new(),
            seqnum: 1,
            admission: Some(facts(n)),
        };
        (id(n), entry)
    }

    fn won(entries: Vec<(CommandId, SyncEntry)>, again: &[u8], nothing: &[u8]) -> SyncDecision {
        let ballot = Ballot {
            epoch: ConfigurationEpoch::new(1).unwrap(),
            number: 1,
            leader: ReplicaId([1; 16]),
        };
        SyncDecision {
            ballot,
            source_ballot: ballot,
            entries: entries.into_iter().collect(),
            reproposed: again.iter().copied().map(id).collect(),
            counted: BTreeMap::new(),
            nothing: nothing.iter().copied().map(id).collect(),
        }
    }

    /// It holds the first `held` commands, and executed the first `executed`.
    fn table(held: u8, executed: u8) -> CommandTable {
        let mut table = CommandTable::with_capacity(16);
        for n in 1..=held {
            table
                .initialize(id(n), facts(n), vec![KEY.to_vec()])
                .unwrap();
            if n <= executed {
                let deps = (n > 1).then(|| id(n - 1)).into_iter().collect();
                table.accept(id(n), deps).unwrap();
                table.commit(id(n)).unwrap();
                table.execute(id(n)).unwrap();
            }
        }
        table
    }

    fn laid(decision: &SyncDecision, table: &CommandTable) -> Result<Vec<Entry>, NoLayout> {
        lay_out(decision, &entry_order(decision).unwrap(), table, KEY)
    }

    fn log(of: &[u8]) -> Vec<Entry> {
        let entry = |&n: &u8| Entry {
            command: id(n),
            admission: facts(n),
        };
        of.iter().map(entry).collect()
    }

    #[test]
    fn the_log_goes_on_from_wherever_the_candidate_executed_to() {
        let entries = (1..=5).map(|n| match n {
            1 => entry(1, &[]),
            n => entry(n, &[n - 1]),
        });
        let decision = won(entries.collect(), &[], &[]);
        for executed in 0..=5 {
            let mut table = table(5, executed);
            let rest: Vec<u8> = (executed + 1..=5).collect();
            assert_eq!(laid(&decision, &table), Ok(log(&rest)));
            // It knows what it executed by name after it dropped the records.
            table.reclaim();
            assert_eq!(laid(&decision, &table), Ok(log(&rest)));
        }
    }

    #[test]
    fn an_entry_comes_after_the_command_proposed_again_that_it_depends_on() {
        // 5 is proposed again, and 2 was selected after it.
        let decision = won(vec![entry(2, &[5]), entry(3, &[1])], &[4, 5], &[]);
        assert_eq!(laid(&decision, &table(5, 1)), Ok(log(&[3, 4, 5, 2])));
    }

    #[test]
    fn a_command_selected_as_nothing_has_a_place() {
        let decision = won(vec![entry(2, &[1])], &[7], &[7]);
        let nothing = Entry {
            command: id(7),
            admission: NOTHING_ADMISSION,
        };
        let expected = [log(&[2]), vec![nothing]].concat();
        assert_eq!(laid(&decision, &table(2, 1)), Ok(expected));
    }

    #[test]
    fn an_entry_after_what_nobody_reported_has_no_place() {
        let decision = won(vec![entry(3, &[2])], &[], &[]);
        assert_eq!(laid(&decision, &table(3, 1)), Err(NoLayout::Early(id(3))));
    }

    #[test]
    fn a_commit_that_came_during_the_campaign_is_executed_first() {
        let decision = won(Vec::new(), &[2], &[]);
        let mut table = table(2, 1);
        table.accept(id(2), vec![id(1)]).unwrap();
        table.commit(id(2)).unwrap();
        assert_eq!(laid(&decision, &table), Err(NoLayout::Waiting(id(2))));
        // Nor does it go by the selection alone, which need not name it.
        let without = won(Vec::new(), &[], &[]);
        assert_eq!(laid(&without, &table), Err(NoLayout::Waiting(id(2))));
        table.execute(id(2)).unwrap();
        assert_eq!(laid(&decision, &table), Ok(Vec::new()));
    }

    #[test]
    fn a_command_that_nobody_has_the_facts_of_has_no_place() {
        let mut unnamed = entry(2, &[1]);
        unnamed.1.admission = None;
        let decision = won(vec![unnamed], &[], &[]);
        assert_eq!(laid(&decision, &table(2, 1)), Ok(log(&[2])));
        assert_eq!(laid(&decision, &table(1, 1)), Err(NoLayout::Unnamed(id(2))));
        let unknown = won(Vec::new(), &[9], &[]);
        assert_eq!(laid(&unknown, &table(1, 1)), Err(NoLayout::Missing(id(9))));
    }
}
