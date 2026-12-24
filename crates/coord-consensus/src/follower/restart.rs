//! What a follower rebuilds from its durable rows when it starts again
//! (design Section 5.2; task-d05, task-d21, task-d109).
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::identity::Digest32;
use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::HeldProposal;
use super::adoption::Adoptions;
use super::history::{History, Waiting};
use crate::commands::{CommandRecord, CommandTable, copied_deps, copied_paths};
use crate::index::keep_in_map;
use crate::phase::Phase;
use crate::recovery::{SyncDecision, SyncEntry};
use crate::rows::PayloadRecordV1;
use crate::summary::DurableLedger;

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
/// How far along `command` is here: nothing of it, or its phase. A plain
/// number, for the proofs to compare.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == reached(table@, *command),
))]
fn reached_here(table: &CommandTable, command: &CommandId) -> u8 {
    match table.phase_of(command) {
        None => 0,
        Some(Phase::Start) => 1,
        Some(Phase::PreAccept) => 2,
        Some(Phase::Accept) => 3,
        Some(Phase::Commit) => 4,
        Some(Phase::Executed) => 5,
    }
}

/// The retry-key bindings a restart restores from the payload rows
/// (task-d33), of the keys in `only` if there is one.
///
/// A replica can hold two payload rows under one retry key: the payload
/// fetched for a leader's proposal, a Sync entry or its own selection
/// takes the binding over from a presentation this replica took first,
/// and a pulled decision is written beside one it holds. The binding goes
/// to the command the table holds furthest along. A tie is left unbound:
/// the next exact presentation of either command binds it again
/// (`on_request`, `AlreadyInitialized`). Collected in identity order, the
/// binding went to whichever command sorted last, and a restart could
/// restore the presentation the leader's had displaced and refuse exact
/// retries of the leader's command as another command's.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        only is Some ==> btree_set_inv(only->0),
    ensures
        btree_map_inv(&r),
        binds_furthest(table@, payloads@, asked(only), r@),
))]
fn furthest_bindings(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    only: Option<&BTreeSet<RetryKey>>,
) -> BTreeMap<RetryKey, CommandId> {
    let mut furthest: BTreeMap<RetryKey, u8> = BTreeMap::new();
    let mut bindings: BTreeMap<RetryKey, CommandId> = BTreeMap::new();
    let listed = payloads.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(payloads@, all);
        lemma_read_none(all);
        lemma_no_payload_read(table@, payloads@, asked(only));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(payloads@, all),
            table.inv(),
            only is Some ==> btree_set_inv(only->0),
            btree_map_inv(&furthest),
            btree_map_inv(&bindings),
            binds_so_far(
                table@, payloads@, read_of(all, iter.index()), asked(only), furthest@, bindings@,
            ),
    ))]
    for (command, payload) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(payloads@, all, iter.index());
            lemma_payload_read(
                table@,
                payloads@,
                read_of(all, iter.index()),
                *command,
                asked(only),
                furthest@,
                bindings@,
            );
        }
        let key = payload.retry_key;
        let asked = match only {
            Some(only) => only.contains(&key),
            None => true,
        };
        if asked {
            let here = reached_here(table, command);
            let before = furthest.get(&key).copied();
            match before {
                Some(before) if before > here => {}
                Some(before) if before == here => {
                    bindings.remove(&key);
                }
                _ => {
                    furthest.insert(key, here);
                    bindings.insert(key, *command);
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(payloads@, all);
        reveal(binds_so_far);
    }
    bindings
}

/// What a follower keeps of each command, from its rows: the durable
/// records and payloads, the bindings the payloads name, and as adopted
/// every command at ACCEPT or past it. Nothing is in flight, held or
/// voted for.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        ledger.inv(),
        btree_map_inv(&payloads),
        table.inv(),
    ensures
        r.inv(),
        r.is_restored(ledger@, payloads@, table@),
))]
pub(super) fn restored_history(
    ledger: DurableLedger,
    payloads: BTreeMap<CommandId, PayloadRecordV1>,
    table: &CommandTable,
) -> History {
    let mut history = History::new();
    history.ledger = ledger;
    history.bindings = furthest_bindings(table, &payloads, None);
    history.payloads = payloads;
    history.serve_payloads();
    history.adopt_accepted(table);
    history.adopted_lacking = history.adopted_without_payload(table);
    history
}

/// `commands`, by identity.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        btree_set_inv(&r),
        r@ == commands@.to_set(),
))]
fn by_identity(commands: &[CommandId]) -> BTreeSet<CommandId> {
    let mut set = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == commands@,
            btree_set_inv(&set),
            set@ == commands@.take(iter.index()).to_set(),
    ))]
    for command in commands {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(commands@, iter.index());
        }
        set.insert(*command);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(commands@);
    }
    set
}

/// The commands that the report of a promise not yet synchronized named,
/// which the Sync of its ballot is owed (task-d24). The report went with
/// the process, but nothing is admitted or adopted after a promise, so
/// the undecided durable records are the ones it named.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
    ensures
        btree_set_inv(&r),
        forall|c: CommandId| #[trigger] r@.contains(c) <==> table@.records.contains_key(c)
            && rank(table@.records[c].phase) < rank(Phase::Commit),
))]
pub(super) fn undecided_records(table: &CommandTable) -> BTreeSet<CommandId> {
    let undecided = table.commands_where(specified!(
        (r: bool => ensures r == (rank(record.phase) < rank(Phase::Commit)))
        |record: &CommandRecord| -> bool { record.phase < Phase::Commit }
    ));
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(undecided@);
    }
    by_identity(&undecided)
}

/// The commands committed here and not executed: what this replica
/// executes from here on that a donor's executions are compared with
/// (task-d25).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
    ensures
        btree_set_inv(&r),
        forall|c: CommandId| #[trigger] r@.contains(c) <==> table@.committed(c),
))]
pub(super) fn committed_records(table: &CommandTable) -> BTreeSet<CommandId> {
    let committed = table.commands_where(specified!(
        (r: bool => ensures r == (record.payload is Some && record.phase == Phase::Commit))
        |record: &CommandRecord| -> bool {
            record.payload.is_some() && record.phase == Phase::Commit
        }
    ));
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(committed@);
    }
    by_identity(&committed)
}

/// A copy of `entry`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures same_entry(*entry, r)))]
pub(super) fn copied_entry(entry: &SyncEntry) -> SyncEntry {
    SyncEntry {
        command: entry.command,
        phase: entry.phase,
        deps: copied_deps(&entry.deps),
        path: entry.path,
        paths: copied_paths(&entry.paths),
        seqnum: entry.seqnum,
        admission: entry.admission,
    }
}

/// The admission digest a selection names for each of its entries.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
    ensures
        btree_map_inv(&r),
        facts_named(decision.entries@, decision.entries@.dom(), r@),
))]
pub(super) fn named_facts(decision: &SyncDecision) -> BTreeMap<CommandId, Digest32> {
    let mut facts = BTreeMap::new();
    let listed = decision.entries.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(decision.entries@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(decision.entries@, all),
            btree_map_inv(&facts),
            facts_named(decision.entries@, read_of(all, iter.index()), facts@),
    ))]
    for (command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(decision.entries@, all, iter.index());
        }
        if let Some(admission) = entry.admission {
            facts.insert(*command, admission);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(decision.entries@, all);
    }
    facts
}

/// Whether `command` is short of COMMIT here.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == !table@.has_reached(*command, Phase::Commit),
))]
fn undecided_here(table: &CommandTable, command: &CommandId) -> bool {
    match table.phase_of(command) {
        Some(phase) => phase < Phase::Commit,
        None => true,
    }
}

/// The entries of a resumed selection that this replica has not
/// installed yet: those short of COMMIT here. One this replica has no
/// record of gets a placeholder.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        btree_map_inv(&decision.entries),
        old(table)@.records.len() + decision.entries@.len() <= u32::MAX,
    ensures
        final(table).inv(),
        btree_map_inv(&r),
        expects(old(table)@, final(table)@, decision.entries@.dom()),
        still_to_install(old(table)@, decision.entries@, decision.entries@.dom(), r@),
))]
pub(super) fn entries_to_install(
    table: &mut CommandTable,
    decision: &SyncDecision,
) -> BTreeMap<CommandId, SyncEntry> {
    let mut pending = BTreeMap::new();
    let listed = decision.entries.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining();
        let ghost before = table@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(decision.entries@, all);
        lemma_read_none(all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            listing(decision.entries@, all),
            before == old(table)@,
            before.records.len() + all.len() <= u32::MAX,
            table.inv(),
            table@.records.len() <= before.records.len() + iter.index(),
            btree_map_inv(&pending),
            expects(before, table@, read_of(all, iter.index())),
            still_to_install(before, decision.entries@, read_of(all, iter.index()), pending@),
    ))]
    for (command, entry) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(decision.entries@, all, iter.index());
        }
        if table.phase_of(command).is_none() {
            table.expect_beyond_capacity(*command);
        }
        if undecided_here(table, command) {
            pending.insert(*command, copied_entry(entry));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_all(decision.entries@, all);
    }
    pending
}

/// Mark the commands of `executed` executed, in that order, and as
/// adopted those the table has a record of.
///
/// An identity whose record is gone (deleted at its execution, or by a
/// trim, or left out of a bounded read) is history, not an adoption:
/// adopted, it was read as lacking its payload and asked of peers, whose
/// answer is refused as a duplicate, for good (#420 review).
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(table).inv(),
        old(adopted).inv(),
    ensures
        final(table).inv(),
        executes(old(table)@, final(table)@, executed@),
        final(adopted).inv(),
        final(adopted)@.held == adopts(old(adopted)@.held, old(table)@, executed@),
        final(adopted)@.ready == old(adopted)@.ready,
))]
fn mark_executed(table: &mut CommandTable, adopted: &mut Adoptions, executed: &[CommandId]) {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(executed@.take(0) =~= Seq::empty());
        lemma_executes_none(table@);
        assert(adopted@.held =~= adopts(adopted@.held, table@, executed@.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == executed@,
            old(table)@.is_sound(),
            table.inv(),
            executes(old(table)@, table@, executed@.take(iter.index())),
            adopted.inv(),
            adopted@.held == adopts(old(adopted)@.held, old(table)@, executed@.take(iter.index())),
            adopted@.ready == old(adopted)@.ready,
    ))]
    for command in executed {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = table@;
        }
        table.restore_executed(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_executes_next(old(table)@, before, table@, executed@, iter.index());
        }
        if table.record(command).is_some() && !adopted.contains(command) {
            adopted.restore(*command);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(executed@, iter.index());
            assert(adopted@.held =~= adopts(
                old(adopted)@.held, old(table)@, executed@.take(iter.index() + 1),
            ));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(executed@.take(executed@.len() as int) =~= executed@);
    }
}

/// Retire the commands of `executed`, in that order, which all executed.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(table).inv(),
        forall|c: CommandId| #[trigger] executed@.contains(c) ==> old(table)@.executed(c),
    ensures
        final(table).inv(),
        retiring(old(table)@, final(table)@),
        retires(old(table)@, final(table)@, executed@),
))]
fn retire_in_order(table: &mut CommandTable, executed: &[CommandId]) {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == executed@,
            forall|c: CommandId| #[trigger] executed@.contains(c) ==> old(table)@.executed(c),
            table.inv(),
            retiring(old(table)@, table@),
            retires(old(table)@, table@, executed@.take(iter.index())),
    ))]
    for command in executed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(executed@, iter.index());
            assert(table@.phase_of(*command) == old(table)@.phase_of(*command));
        }
        let _ = table.retire(command);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(executed@.take(executed@.len() as int) =~= executed@);
    }
}

/// Queue what of `executed` the table has not forgotten, for its history
/// to be dropped as the table forgets it, as if it had executed after the
/// restart (task-d111's cut (d)).
///
/// What the sweep just dropped is not queued: queued, the whole history
/// would wait at the front for the first execution to let all but the
/// queue's bound go, unforgotten as far as the queue knows, and owed to a
/// sweep (#221 review).
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(ledger).inv(),
        table.inv(),
    ensures
        final(ledger).inv(),
        final(ledger)@ == (Ledger {
            queue: old(ledger)@.queue + executed@.filter(
                |c: CommandId| !table@.is_forgotten(c)),
            ..old(ledger)@
        }),
))]
fn queue_unforgotten(ledger: &mut DurableLedger, table: &CommandTable, executed: &[CommandId]) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost kept = |c: CommandId| !table@.is_forgotten(c);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(Seq::filter);
        assert(ledger@.queue + executed@.take(0).filter(kept) =~= ledger@.queue);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == executed@,
            table.inv(),
            ledger.inv(),
            kept == (|c: CommandId| !table@.is_forgotten(c)),
            ledger@ == (Ledger {
                queue: old(ledger)@.queue + executed@.take(iter.index()).filter(kept),
                ..old(ledger)@
            }),
    ))]
    for command in executed {
        #[cfg(verus_keep_ghost)]
        proof! {
            let ghost read = executed@.take(iter.index() + 1);
            assert(read.drop_last() =~= executed@.take(iter.index()));
            reveal(Seq::filter);
            assert(old(ledger)@.queue + executed@.take(iter.index()).filter(kept).push(*command)
                =~= (old(ledger)@.queue + executed@.take(iter.index()).filter(kept)).push(*command));
        }
        if !table.forgotten(command) {
            ledger.queue(*command);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(executed@.take(executed@.len() as int) =~= executed@);
    }
}

/// Mark the commands of `executed`, whose executed rows exist, executed,
/// in that order, then retire them in it, and sweep what that leaves
/// forgotten (task-d05). Every durable dependency row comes back as a
/// record, so a voter restarted after a long history held all of it as
/// live records, and reported all of it to the first candidate that
/// asked, which after a kill is straight away.
///
/// All are marked before any is retired, since a command marked last
/// would read as executed before the others, and forgotten too soon.
///
/// A resumed selection queued what the table did not hold then
/// ([`entries_to_install`]). A bounded read (task-d116) leaves out the
/// records of commands executed below its window, so an entry naming one
/// was queued, and would keep asking for a payload the sweep forgets.
/// Executed now, it is dropped, as a read of the whole history never
/// queued it.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(table).inv(),
        old(history).inv(),
        btree_map_inv(old(sync_pending)),
        btree_map_inv(held),
        btree_map_inv(kept),
        btree_map_inv(named_facts),
    ensures
        final(table).inv(),
        final(history).inv(),
        btree_map_inv(final(sync_pending)),
        executions_restored(old(table)@, final(table)@, executed@),
        undecided_entries(final(table)@, old(sync_pending)@, final(sync_pending)@),
        final(history).restores_executions(
            *old(history),
            old(table)@,
            Waiting { table: final(table), held, kept, sync_pending: final(sync_pending), named_facts },
            executed@,
        ),
))]
pub(super) fn restore_executions(
    table: &mut CommandTable,
    history: &mut History,
    sync_pending: &mut BTreeMap<CommandId, SyncEntry>,
    held: &BTreeMap<CommandId, HeldProposal>,
    kept: &BTreeMap<CommandId, (u64, PayloadRecordV1)>,
    named_facts: &BTreeMap<CommandId, Digest32>,
    executed: &[CommandId],
) {
    mark_executed(table, &mut history.adopted, executed);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost marked = table@;
        let ghost adopted = *history;
    }
    retire_in_order(table, executed);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_executions_restored(old(table)@, marked, table@, executed@);
    }
    keep_in_map(
        sync_pending,
        specified!((r: bool => ensures r == !table@.has_reached(*c, Phase::Commit))
            |c: &CommandId, _e: &SyncEntry| -> bool { undecided_here(table, c) }),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(sync_pending@ =~= old(sync_pending)@.restrict(
            old(sync_pending)@.dom().filter(
                |c: CommandId| !table@.has_reached(c, Phase::Commit))));
    }
    let waiting = Waiting {
        table,
        held,
        kept,
        sync_pending,
        named_facts,
    };
    history.sweep(&waiting);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost swept = *history;
    }
    queue_unforgotten(&mut history.ledger, table, executed);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_executions_queued(
            *old(history), adopted, swept, *history, old(table)@, waiting, executed@,
        );
    }
}

/// The decided nothings among the executions restored (task-d121): read
/// from their executed rows, since their dependency rows are gone.
///
/// Restored as executed and still in the window, one was adopted and read
/// as lacking its payload; a decided nothing has none to lack
/// (task-d116's test found the index left stale).
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(table).inv(),
        old(history).inv(),
        btree_map_inv(sync_pending),
        btree_map_inv(held),
        btree_map_inv(kept),
        btree_map_inv(named_facts),
    ensures
        final(table).inv(),
        final(history).inv(),
        final(table)@ == nothings_noted(old(table)@, nothings@),
        final(history)@ == old(history)@,
        old(history).indexes_lacking(
            Waiting { table: old(table), held, kept, sync_pending, named_facts },
        ) ==> final(history).indexes_lacking(
            Waiting { table: final(table), held, kept, sync_pending, named_facts },
        ),
))]
pub(super) fn restore_nothings(
    table: &mut CommandTable,
    history: &mut History,
    sync_pending: &BTreeMap<CommandId, SyncEntry>,
    held: &BTreeMap<CommandId, HeldProposal>,
    kept: &BTreeMap<CommandId, (u64, PayloadRecordV1)>,
    named_facts: &BTreeMap<CommandId, Digest32>,
    nothings: &[CommandId],
) {
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_nothings_none(table@, nothings@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == nothings@,
            table.inv(),
            history.inv(),
            btree_map_inv(sync_pending),
            btree_map_inv(held),
            btree_map_inv(kept),
            btree_map_inv(named_facts),
            table@ == nothings_noted(old(table)@, nothings@.take(iter.index())),
            history@ == old(history)@,
            old(history).indexes_lacking(
                Waiting { table: old(table), held, kept, sync_pending, named_facts },
            ) ==> history.indexes_lacking(
                Waiting { table, held, kept, sync_pending, named_facts },
            ),
    ))]
    for command in nothings {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(nothings@, iter.index());
        }
        table.restore_retired_nothing(command);
        let waiting = Waiting {
            table,
            held,
            kept,
            sync_pending,
            named_facts,
        };
        history.note_lacking(*command, &waiting);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(table@.nothings =~= nothings_noted(
                old(table)@, nothings@.take(iter.index() + 1),
            ).nothings);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(nothings@.take(nothings@.len() as int) =~= nothings@);
    }
}

/// Take in the durable payloads of recovered commands, and bind their
/// retry keys again. A command the table knows nothing of is passed over.
///
/// So is a forgotten one: history stays swept. [`restore_executions`] has
/// just forgotten it, and reloading it here would hold a payload per
/// command ever executed until the next sweep (task-d05), and a binding
/// per command ever executed for good (task-d26).
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(history).inv(),
        waiting.inv(),
    ensures
        final(history).inv(),
        final(history).restores_payloads(*old(history), *waiting, payloads@),
))]
pub(super) fn restore_payloads(
    history: &mut History,
    waiting: &Waiting,
    payloads: Vec<(CommandId, PayloadRecordV1)>,
) {
    let mut touched: BTreeSet<RetryKey> = BTreeSet::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost rows = payloads@;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == rows,
            history.inv(),
            waiting.inv(),
            btree_set_inv(&touched),
            history.takes_payloads(
                *old(history), *waiting, rows.take(iter.index()), touched@,
            ),
    ))]
    for (command, payload) in payloads {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *history;
            let ghost keys = touched@;
        }
        if waiting.table.phase_of(&command).is_some() && !waiting.table.forgotten(&command) {
            touched.insert(payload.retry_key);
            if let Some(replaced) = history.payloads.insert(command, payload) {
                touched.insert(replaced.retry_key);
            }
            history.served_payloads.insert(command);
            history.note_lacking(command, waiting);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            before.lemma_payload_taken(
                *old(history), *waiting, rows, iter.index(), keys, *history, touched@,
            );
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost taken = *history;
    }
    let restored = furthest_bindings(waiting.table, &history.payloads, Some(&touched));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(asked(Some(&touched)) =~= (|key: RetryKey| touched@.contains(key)));
    }
    let keys = touched.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost listed = keys.remaining().unref();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(listed.take(0) =~= Seq::empty());
        assert(history.bindings@ =~= rebound(taken.bindings@, restored@, listed.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == listed,
            btree_map_inv(&restored),
            history.inv(),
            *history == (History { bindings: history.bindings, ..taken }),
            history.bindings@ == rebound(taken.bindings@, restored@, listed.take(iter.index())),
    ))]
    for key in keys {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = history.bindings@;
        }
        match restored.get(key) {
            Some(command) => {
                history.bindings.insert(*key, *command);
            }
            None => {
                history.bindings.remove(key);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(listed, iter.index());
            assert(history.bindings@ =~= rebound(
                taken.bindings@, restored@, listed.take(iter.index() + 1),
            ));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(listed);
        assert(rows.take(rows.len() as int) =~= rows);
        taken.lemma_payloads_bound(
            *old(history), *waiting, rows, touched@, restored@, *history,
        );
    }
}
