//! What a voter says of its commands in a recovery report (design Section
//! 4.9; task-d05, task-d14, task-d30, task-d33, task-d34, task-d90).
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::{CommandRecord, CommandTable, copied_deps, copied_keys, copied_paths};
use crate::phase::Phase;
use crate::recovery::{RecoveryReport, ReportEntry, SyncEntry};
use crate::summary::DurableLedger;
use crate::vote::same_set;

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
/// What a report is made of: the durable records, the table, and the commands
/// with a durable payload row here.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub struct Kept<'a> {
    pub ledger: &'a DurableLedger,
    pub table: &'a CommandTable,
    pub served: &'a BTreeSet<CommandId>,
}

/// A follower's report: `rows`, what its ledger reports, and any Sync
/// selection it accepted durably and has not finished installing.
///
/// A Sync this replica accepted durably but has not finished
/// installing is part of what it knows, and the report is taken at
/// the synchronized ballot that Sync established. Reporting that
/// ballot while omitting its selected commands said this replica
/// had authoritative state for the ballot and that those commands
/// were never accepted: a candidate reading it as the source could
/// drop a selected command entirely. The entries are reported for
/// what they are — selected, with their order, payload still
/// outstanding — so the selection preserves them.
///
/// The whole synchronized selection, not only the commands the
/// ledger names: an entry whose late payload let it install has
/// left the pending set, and until its row is durable the ledger
/// does not name it either (task-d34, protocol_sim row 10, three
/// voters, seed 58). Left out, a candidate reading the report
/// re-proposed a command its own synchronized selection held at
/// ACCEPT. What this replica executed and forgot is left out.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        kept.inv(),
        reports_rows(kept.ledger@.rows, rows.entries@),
        btree_map_inv(pending),
        selection matches Some(entries) ==> btree_map_inv(entries),
    ensures
        r.replica == rows.replica,
        r.ballot == rows.ballot,
        r.committed_ballot == rows.committed_ballot,
        increasing(reported(r.entries@)),
        forall|c: CommandId, newest: Option<CommandRecord>| #[trigger]
            newest_staged(kept.ledger@.staged, c, newest)
                ==> said_in(r.entries@, c) == kept@.follower_says(
                    pending@, entries_of(selection), newest, c,
                ),
))]
pub fn follower_report(
    rows: RecoveryReport,
    kept: Kept<'_>,
    pending: &BTreeMap<CommandId, SyncEntry>,
    selection: Option<&BTreeMap<CommandId, SyncEntry>>,
) -> RecoveryReport {
    let mut out = of_rows(rows.entries, kept.served);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|c: CommandId| #[trigger] says(out@, c) == kept@.row_says(c) by {
            lemma_rows_said(kept@, rows.entries@, c);
        }
    }
    add_executed_in_flight(&mut out, kept);
    let undecided = Some(kept.table);
    overlay_selected(&mut out, pending, undecided);
    if let Some(entries) = selection {
        overlay_selected(&mut out, entries, undecided);
    }
    RecoveryReport {
        entries: in_order(out, kept.table),
        ..rows
    }
}

/// A leader's report: `rows`, what its ledger reports, and the selection it
/// leads from.
///
/// The report is labelled with the ballot this leader synchronized
/// to, and its selection is that ballot's state, whether or not its
/// re-proposal batches are durable yet, or were made at all for an
/// entry whose payload it lacks (task-d34). Reported from the rows
/// alone, a command it selected at ACCEPT read as this replica's
/// older PRE-ACCEPT, or as never accepted, at the source ballot,
/// and the next selection re-proposed a command another voter had
/// executed.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        kept.inv(),
        reports_rows(kept.ledger@.rows, rows.entries@),
        selection matches Some(entries) ==> btree_map_inv(entries),
    ensures
        r.replica == rows.replica,
        r.ballot == rows.ballot,
        r.committed_ballot == rows.committed_ballot,
        increasing(reported(r.entries@)),
        forall|c: CommandId| #[trigger] said_in(r.entries@, c)
            == kept@.leader_says(entries_of(selection), c),
))]
pub fn leader_report(
    rows: RecoveryReport,
    kept: Kept<'_>,
    selection: Option<&BTreeMap<CommandId, SyncEntry>>,
) -> RecoveryReport {
    let mut out = of_rows(rows.entries, kept.served);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|c: CommandId| #[trigger] says(out@, c) == kept@.row_says(c) by {
            lemma_rows_said(kept@, rows.entries@, c);
        }
    }
    if let Some(entries) = selection {
        overlay_selected(&mut out, entries, None);
    }
    RecoveryReport {
        entries: in_order(out, kept.table),
        ..rows
    }
}

/// What the durable rows say, by command.
///
/// A payload is named present only where its row is durable here
/// (task-d90, design Section 4.5, point 4): `served` is what this replica
/// holds durable payload rows of. The ledger reports from dependency rows,
/// and a dependency row can be durable without its payload's: adopted over
/// a record a Sync installed, or restored without a payload row. Claimed
/// present, the replica counted as a supplier of a payload it cannot
/// serve, and as a holder of a fast pre-acceptance no recovery could
/// re-execute from.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(served),
        increasing(reported(entries@)),
    ensures
        btree_map_inv(&r),
        by_command(r@),
        forall|c: CommandId| #[trigger] says(r@, c)
            == if_served(served@, c, said_in(entries@, c)),
))]
fn of_rows(
    entries: Vec<ReportEntry>,
    served: &BTreeSet<CommandId>,
) -> BTreeMap<CommandId, ReportEntry> {
    let mut out = BTreeMap::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == entries@,
            btree_set_inv(served),
            btree_map_inv(&out),
            by_command(out@),
            increasing(reported(entries@)),
            forall|c: CommandId| #[trigger] says(out@, c)
                == if_served(served@, c, said_in(entries@.take(iter.index()), c)),
    ))]
    for entry in entries {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_said_next(entries@, iter.index());
        }
        let command = entry.command;
        let payload_present = entry.payload_present && served.contains(&command);
        let entry = ReportEntry {
            payload_present,
            ..entry
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_put(out@, command, entry);
        }
        out.insert(command, entry);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries@.take(entries@.len() as int) =~= entries@);
    }
    out
}

/// Report a command that this replica executed and retired as the batch in
/// flight has it.
///
/// A command executed and retired here while the batch writing its
/// newest row is still in flight: execution runs ahead of the
/// journal (task-d90), so the table can let the record go before
/// that row is durable. The durable row is then an older one -- a
/// pre-acceptance from before the Sync that committed the command,
/// say -- and reported as committed below, it named dependencies
/// the decision never had, which a selection found beside the
/// decision's own (protocol_sim row 22 with early proposals, five
/// voters, seed 120, without catch-up). The row in flight is the
/// record as this replica executed it, and the one a restart
/// restores beside the execution, which the journal makes durable
/// after it.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(out)),
        by_command(old(out)@),
        kept.inv(),
    ensures
        btree_map_inv(final(out)),
        by_command(final(out)@),
        forall|c: CommandId, newest: Option<CommandRecord>| #[trigger]
            newest_staged(kept.ledger@.staged, c, newest)
                ==> says(final(out)@, c) == kept@.or_in_flight(newest, c, says(old(out)@, c)),
))]
fn add_executed_in_flight(out: &mut BTreeMap<CommandId, ReportEntry>, kept: Kept<'_>) {
    let flying = kept.ledger.in_flight_records();
    let listed = flying.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = out@;
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(flying@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(flying@, all),
            kept.inv(),
            btree_map_inv(out),
            by_command(out@),
            forall|c: CommandId| #[trigger] says(out@, c)
                == if read_of(all, iter.index()).contains(c) {
                    kept@.or_in_flight(looked_up(flying@, c), c, says(before, c))
                } else {
                    says(before, c)
                },
    ))]
    for (command, record) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(flying@, all, iter.index());
        }
        let retired = kept.table.record(command).is_none();
        if retired && record.payload.is_some() && is_executed(kept.table, command) {
            let present = kept.served.contains(command);
            let entry = entry_of_record(command, record, present);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_put(out@, *command, entry);
            }
            out.insert(*command, entry);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(flying@, all);
        assert forall|c: CommandId, newest: Option<CommandRecord>| #[trigger]
            newest_staged(kept.ledger@.staged, c, newest)
            implies says(out@, c) == kept@.or_in_flight(newest, c, says(before, c)) by {
            assert(newest_staged(kept.ledger@.staged, c, looked_up(flying@, c)));
            lemma_staged_one(kept.ledger@.staged, c, newest, looked_up(flying@, c));
        }
    }
}

/// What a report says of `command` where its row is `record`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r.command == *command,
        said(r) == of_record(*record, present),
))]
fn entry_of_record(command: &CommandId, record: &CommandRecord, present: bool) -> ReportEntry {
    let paths = copied_paths(&record.paths);
    let keys = copied_keys(&record.keys);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_same_paths(record.paths@, paths@);
        lemma_same_keys(record.keys@, keys@);
    }
    ReportEntry {
        command: *command,
        phase: record.phase,
        deps: copied_deps(&record.deps),
        path: record.path,
        paths,
        seqnum: record.synced_seq.unwrap_or(0),
        keys,
        payload_present: present,
        admission: record.payload,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == table@.executed(*command),
))]
fn is_executed(table: &CommandTable, command: &CommandId) -> bool {
    match table.phase_of(command) {
        Some(phase) => phase == Phase::Executed,
        None => false,
    }
}

/// Report each selected entry in its record's place: the selected phase,
/// order and facts supersede a record at or below them, and an entry with
/// no record here is reported as selected with its payload outstanding
/// (task-d30, task-d34). A follower overlays the Sync it is installing; a
/// leader overlays the selection it leads from, whose entries it may not
/// have proposed.
///
/// With `undecided`, not over a decision taken here since: a command this
/// replica committed -- a later ballot's decision it pulled, whose
/// dependencies can differ from the acceptance its own selection
/// held -- is reported as committed, under the dependencies it was
/// decided with (task-d33, protocol_sim row 5, three voters, seed
/// 39). Overlaid, the report presented the selection's acceptance
/// as this replica's commit, and the next selection found two
/// decisions of one command.
///
/// Only over another decision, though: a command committed from
/// the selection itself keeps its ledger record until the
/// installation writes its own row, so the ledger can still hold
/// the pre-acceptance from before the Sync (task-d33, row 2, three
/// voters, seed 12). Left out of the overlay, a deposed candidate
/// reported that stale record at the ballot its own selection
/// established, and the next selection re-proposed commands it had
/// committed.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(out)),
        by_command(old(out)@),
        btree_map_inv(entries),
        undecided matches Some(table) ==> table.inv(),
    ensures
        btree_map_inv(final(out)),
        by_command(final(out)@),
        forall|c: CommandId| #[trigger] says(final(out)@, c)
            == overlaid(table_of(undecided), entries@, c, says(old(out)@, c)),
))]
fn overlay_selected(
    out: &mut BTreeMap<CommandId, ReportEntry>,
    entries: &BTreeMap<CommandId, SyncEntry>,
    undecided: Option<&CommandTable>,
) {
    let listed = entries.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = out@;
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(entries@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(entries@, all),
            undecided matches Some(table) ==> table.inv(),
            btree_map_inv(out),
            by_command(out@),
            forall|c: CommandId| #[trigger] says(out@, c)
                == if read_of(all, iter.index()).contains(c) {
                    overlaid(table_of(undecided), entries@, c, says(before, c))
                } else {
                    says(before, c)
                },
    ))]
    for (command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(entries@, all, iter.index());
        }
        let speaks = match undecided {
            Some(table) => speaks_for(table, command, entry),
            None => true,
        };
        if speaks {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost was = out@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(says(was, *command) == says(before, *command));
            }
            let held = out.remove(command);
            let entry = selected_over(command, entry, held);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_put(was, *command, entry);
                assert(out@.insert(*command, entry) =~= was.insert(*command, entry));
            }
            out.insert(*command, entry);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(entries@, all);
    }
}

/// Whether the selected `entry` speaks for `command` here: nothing is decided
/// of it, or what is has the entry's dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == speaks(table@, *command, *entry),
))]
fn speaks_for(table: &CommandTable, command: &CommandId, entry: &SyncEntry) -> bool {
    let decided = match table.phase_of(command) {
        Some(phase) => phase >= Phase::Commit,
        None => false,
    };
    if !decided {
        return true;
    }
    match table.record(command) {
        Some(record) => same_set(&record.deps, &entry.deps),
        None => false,
    }
}

/// What a report says of `command` where the selection has `entry`, and the
/// report had `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        held matches Some(e) ==> e.command == *command,
    ensures
        r.command == *command,
        said(r) == over(said_of(held), *entry),
))]
fn selected_over(command: &CommandId, entry: &SyncEntry, held: Option<ReportEntry>) -> ReportEntry {
    let paths = copied_paths(&entry.paths);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_same_paths(entry.paths@, paths@);
    }
    let Some(held) = held else {
        return ReportEntry {
            command: *command,
            phase: entry.phase,
            deps: copied_deps(&entry.deps),
            path: entry.path,
            // The conflict keys come from the payload, which is
            // exactly what has not arrived. The per-key digests the
            // selection installed name the keys the selected order
            // was recorded against, which is what a reader of this
            // entry can rely on.
            keys: keys_of(&paths),
            paths,
            seqnum: entry.seqnum,
            payload_present: false,
            // The facts the selection named: the payload that arrives
            // has to be the one under them (task-d14).
            admission: entry.admission,
        };
    };
    // Known here at or below the selection, or with another
    // order: a record older than the Sync, which the report
    // must not present as this ballot's state. The selected
    // entry is what this replica durably accepted at the
    // synchronized ballot (a restart resumes installing it
    // from the row), so it is reported in the record's place
    // (task-d30), whatever the record agrees with it on.
    if held.phase > entry.phase && same_set(&held.deps, &entry.deps) {
        return held;
    }
    // Selected under other facts than the record's: the
    // payload held here is another presentation's, and
    // the selected one is still to be fetched and rebound
    // (task-d14). Claiming it present would count this
    // replica as a supplier of a payload it cannot serve.
    let (admission, payload_present) = match entry.admission {
        Some(named) => {
            let same = match held.admission {
                Some(admission) => admission == named,
                None => false,
            };
            (Some(named), held.payload_present && same)
        }
        None => (held.admission, held.payload_present),
    };
    ReportEntry {
        command: *command,
        phase: entry.phase,
        deps: copied_deps(&entry.deps),
        path: entry.path,
        paths,
        seqnum: entry.seqnum,
        keys: held.keys,
        payload_present,
        admission,
    }
}

/// The keys that `paths` name.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures bytes(r@) == keys_named(digests(paths@)),
))]
fn keys_of(paths: &[(Vec<u8>, Digest32)]) -> Vec<Vec<u8>> {
    let mut keys: Vec<Vec<u8>> = Vec::with_capacity(paths.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == paths@,
            keys@.len() == iter.index(),
            forall|i: int| 0 <= i < iter.index() ==> (#[trigger] keys@[i])@ == paths@[i].0@,
    ))]
    for (key, _) in paths {
        let mut copy = Vec::with_capacity(key.len());
        copy.extend_from_slice(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(copy@ =~= key@);
        }
        keys.push(copy);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes(keys@) =~= keys_named(digests(paths@)));
    }
    keys
}

/// The entries of a report, by identity, of the commands that this replica
/// has not forgotten, those it executed as committed.
///
/// History is left out: a command this replica executed and keeps
/// nothing else about. Every command a report names is one the
/// candidate may need to install or fetch, and reporting the whole
/// history made a report, and the Sync selected from reports, grow
/// without bound (task-d05).
///
/// A commit is not written as a row, so a durable record says ACCEPT for
/// a command long executed. Reported as ACCEPT, the selection had the new
/// leader propose it again and wait for votes -- from voters that had
/// executed and retired it and had no record left to vote from. Executing
/// a command means it was committed, under the dependencies its record
/// holds, so that is what the report says, and the selection installs it
/// as committed wherever it goes (task-d05).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&out),
        by_command(out@),
        table.inv(),
    ensures
        increasing(reported(r@)),
        forall|c: CommandId| #[trigger] said_in(r@, c) == finished(table@, c, says(out@, c)),
))]
fn in_order(out: BTreeMap<CommandId, ReportEntry>, table: &CommandTable) -> Vec<ReportEntry> {
    let mut out = out;
    let commands = commands_of(&out);
    let mut entries: Vec<ReportEntry> = Vec::with_capacity(commands.len());
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = out@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_increasing(commands@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == commands@,
            increasing(commands@),
            commands@.no_duplicates(),
            commands@.to_set() == all.dom(),
            table.inv(),
            btree_map_inv(&out),
            by_command(all),
            forall|i: int| iter.index() <= i < commands@.len()
                ==> out@.contains_key(#[trigger] commands@[i]) && out@[commands@[i]] == all[commands@[i]],
            increasing(reported(entries@)),
            forall|c: CommandId| #[trigger] reported(entries@).contains(c)
                ==> commands@.take(iter.index()).contains(c),
            forall|c: CommandId| #[trigger] said_in(entries@, c)
                == if commands@.take(iter.index()).contains(c) {
                    finished(table@, c, says(all, c))
                } else {
                    None
                },
    ))]
    for command in &commands {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(commands@, iter.index());
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = entries@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(out@.contains_key(commands@[iter.index()]));
            assert(all.contains_key(*command));
        }
        let entry = out.remove(command);
        if let Some(entry) = entry {
            if !table.forgotten(command) {
                let phase = if entry.phase < Phase::Commit && is_executed(table, command) {
                    Phase::Commit
                } else {
                    entry.phase
                };
                entries.push(ReportEntry { phase, ..entry });
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_written(before, entries@.last(), commands@, iter.index());
                    assert(entries@ =~= before.push(entries@.last()));
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(commands@);
        assert forall|c: CommandId| #[trigger] all.contains_key(c) <==> commands@.contains(c) by {
            assert(commands@.to_set().contains(c) <==> commands@.contains(c));
        }
    }
    entries
}

/// The commands of `out`, by identity.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires btree_map_inv(out),
    ensures
        increasing(r@),
        r@.to_set() == out@.dom(),
))]
fn commands_of(out: &BTreeMap<CommandId, ReportEntry>) -> Vec<CommandId> {
    let mut commands = Vec::with_capacity(out.len());
    let listed = out.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(out@, all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(out@, all),
            commands@ == names(all.take(iter.index())),
    ))]
    for (command, _entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(names(all.take(iter.index() + 1))
                =~= names(all.take(iter.index())).push(*all[iter.index()].0));
        }
        commands.push(*command);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
    }
    commands
}
