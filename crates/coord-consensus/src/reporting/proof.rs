//! What a recovery report says of each command, and that it keeps what the
//! voter accepted, decided and executed (task-d139; design Section 4.9).
#![allow(missing_docs)]

use coord_types::CommandId;
use coord_types::identity::Digest32;
use vstd::laws_cmp::obeys_cmp;
use vstd::prelude::*;
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
use crate::commands::NOTHING_ADMISSION;
pub use crate::commands::proof::{Table, same_keys, same_paths};
pub use crate::forgetting::proof::{
    btree_map_inv, btree_set_inv, lemma_read_all, lemma_read_next, lemma_read_none, lemma_take_one,
    lemma_took_all, machine_laws, read_of,
};
pub use crate::phase::proof::rank;
pub use crate::recovery::proof::{lemma_increasing, lemma_listing, listing, names};
use crate::recovery::selection::{SlowDecision, accepted, committed};
pub use crate::summary::proof::{
    Ledger, increasing, lemma_staged_one, looked_up, newest_staged, reportable, reported,
    reports_rows, row,
};

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

pub type Entries = Map<CommandId, SyncEntry>;

// ---- What an entry says ----
/// What a report says of a command.
pub ghost struct Said {
    pub phase: Phase,
    pub deps: Seq<CommandId>,
    pub path: Digest32,
    pub paths: Seq<(Seq<u8>, Digest32)>,
    pub seqnum: u64,
    pub keys: Seq<Seq<u8>>,
    pub present: bool,
    pub admission: Option<Digest32>,
}

pub open spec fn digests(paths: Seq<(Vec<u8>, Digest32)>) -> Seq<(Seq<u8>, Digest32)> {
    paths.map_values(|kv: (Vec<u8>, Digest32)| (kv.0@, kv.1))
}

pub open spec fn bytes(keys: Seq<Vec<u8>>) -> Seq<Seq<u8>> {
    keys.map_values(|k: Vec<u8>| k@)
}

pub open spec fn keys_named(paths: Seq<(Seq<u8>, Digest32)>) -> Seq<Seq<u8>> {
    paths.map_values(|kv: (Seq<u8>, Digest32)| kv.0)
}

pub open spec fn said(entry: ReportEntry) -> Said {
    Said {
        phase: entry.phase,
        deps: entry.deps@,
        path: entry.path,
        paths: digests(entry.paths@),
        seqnum: entry.seqnum,
        keys: bytes(entry.keys@),
        present: entry.payload_present,
        admission: entry.admission,
    }
}

pub open spec fn said_of(entry: Option<ReportEntry>) -> Option<Said> {
    match entry {
        Some(entry) => Some(said(entry)),
        None => None,
    }
}

/// What is said of `c` where each command is under its own identity.
pub open spec fn says(out: Map<CommandId, ReportEntry>, c: CommandId) -> Option<Said> {
    if out.contains_key(c) {
        Some(said(out[c]))
    } else {
        None
    }
}

pub open spec fn by_command(out: Map<CommandId, ReportEntry>) -> bool {
    forall|c: CommandId| #[trigger] out.contains_key(c) ==> out[c].command == c
}

/// What the entries of a report say of `c`.
pub open spec fn said_in(entries: Seq<ReportEntry>, c: CommandId) -> Option<Said> {
    if reported(entries).contains(c) {
        Some(said(entries[reported(entries).index_of(c)]))
    } else {
        None
    }
}

// ---- What a report is made of ----
/// What a voter keeps that its report is made of.
pub ghost struct Voter {
    pub ledger: Ledger,
    pub table: Table,
    pub served: Set<CommandId>,
}

impl<'a> View for Kept<'a> {
    type V = Voter;

    open spec fn view(&self) -> Voter {
        Voter { ledger: self.ledger@, table: self.table@, served: self.served@ }
    }
}

impl<'a> Kept<'a> {
    pub open spec fn inv(self) -> bool {
        &&& self.ledger.inv()
        &&& self.table.inv()
        &&& btree_set_inv(self.served)
    }
}

pub open spec fn entries_of(selection: Option<&BTreeMap<CommandId, SyncEntry>>) -> Entries {
    match selection {
        Some(entries) => entries@,
        None => Map::empty(),
    }
}

pub open spec fn table_of(table: Option<&CommandTable>) -> Option<Table> {
    match table {
        Some(table) => Some(table@),
        None => None,
    }
}

pub open spec fn of_record(record: CommandRecord, present: bool) -> Said {
    Said {
        phase: record.phase,
        deps: record.deps@,
        path: record.path,
        paths: digests(record.paths@),
        seqnum: match record.synced_seq {
            Some(seqnum) => seqnum,
            None => 0,
        },
        keys: bytes(record.keys@),
        present,
        admission: record.payload,
    }
}

/// `said`, with a payload present only if its row is durable here.
pub open spec fn if_served(served: Set<CommandId>, c: CommandId, said: Option<Said>) -> Option<
    Said,
> {
    match said {
        Some(said) => Some(Said { present: said.present && served.contains(c), ..said }),
        None => None,
    }
}

/// The selected `entry` speaks for `c`: nothing is decided of it here, or what
/// is has the entry's dependencies.
pub open spec fn speaks(table: Table, c: CommandId, entry: SyncEntry) -> bool {
    table.has_reached(c, Phase::Commit) ==> table.records.contains_key(c)
        && table.records[c].deps@.to_set() == entry.deps@.to_set()
}

/// The selected `entry` in the place of what was said. What the replica holds
/// beyond the selection, with the same dependencies, stays.
pub open spec fn over(said: Option<Said>, entry: SyncEntry) -> Said {
    let selected = Said {
        phase: entry.phase,
        deps: entry.deps@,
        path: entry.path,
        paths: digests(entry.paths@),
        seqnum: entry.seqnum,
        keys: keys_named(digests(entry.paths@)),
        present: false,
        admission: entry.admission,
    };
    match said {
        None => selected,
        Some(held) => if rank(held.phase) > rank(entry.phase) && held.deps.to_set()
            == entry.deps@.to_set() {
            held
        } else if entry.admission is None {
            Said { keys: held.keys, present: held.present, admission: held.admission, ..selected }
        } else {
            Said {
                keys: held.keys,
                present: held.present && held.admission == entry.admission,
                ..selected
            }
        },
    }
}

/// With a table, an entry does not go over another decision taken there.
pub open spec fn overlaid(
    undecided: Option<Table>,
    entries: Entries,
    c: CommandId,
    said: Option<Said>,
) -> Option<Said> {
    if entries.contains_key(c) && (undecided is Some ==> speaks(undecided->0, c, entries[c])) {
        Some(over(said, entries[c]))
    } else {
        said
    }
}

/// Nothing is said of a command that is forgotten, and one that executed is
/// said to be committed.
pub open spec fn finished(table: Table, c: CommandId, said: Option<Said>) -> Option<Said> {
    match said {
        Some(said) => if table.is_forgotten(c) {
            None
        } else if rank(said.phase) < rank(Phase::Commit) && table.executed(c) {
            Some(Said { phase: Phase::Commit, ..said })
        } else {
            Some(said)
        },
        None => None,
    }
}

impl Voter {
    /// What the durable row of `c` says.
    pub open spec fn row_says(self, c: CommandId) -> Option<Said> {
        if reportable(self.ledger.rows, c) {
            Some(of_record(row(self.ledger.rows, c).record->0, self.served.contains(c)))
        } else {
            None
        }
    }

    /// `c` executed and was retired while the batch with `newest`, its newest
    /// row, was in flight.
    pub open spec fn ran_ahead(self, newest: Option<CommandRecord>, c: CommandId) -> bool {
        newest is Some && newest->0.payload is Some && !self.table.records.contains_key(c)
            && self.table.executed(c)
    }

    pub open spec fn or_in_flight(
        self,
        newest: Option<CommandRecord>,
        c: CommandId,
        said: Option<Said>,
    ) -> Option<Said> {
        if self.ran_ahead(newest, c) {
            Some(of_record(newest->0, self.served.contains(c)))
        } else {
            said
        }
    }

    /// The record that a report of `c` starts from: the one in flight,
    /// `newest`, or the durable one.
    pub open spec fn kept_of(self, newest: Option<CommandRecord>, c: CommandId) -> Option<
        CommandRecord,
    > {
        if self.ran_ahead(newest, c) {
            newest
        } else if reportable(self.ledger.rows, c) {
            row(self.ledger.rows, c).record
        } else {
            None
        }
    }

    /// What a follower says of `c`, whose newest row in flight is `newest`.
    pub open spec fn follower_says(
        self,
        pending: Entries,
        selection: Entries,
        newest: Option<CommandRecord>,
        c: CommandId,
    ) -> Option<Said> {
        let table = Some(self.table);
        let held = self.or_in_flight(newest, c, self.row_says(c));
        finished(self.table, c, overlaid(table, selection, c, overlaid(table, pending, c, held)))
    }

    pub open spec fn leader_says(self, selection: Entries, c: CommandId) -> Option<Said> {
        finished(self.table, c, overlaid(None, selection, c, self.row_says(c)))
    }
}

// ---- Lemmas ----
pub proof fn lemma_same_paths(paths: Seq<(Vec<u8>, Digest32)>, copy: Seq<(Vec<u8>, Digest32)>)
    requires
        same_paths(paths, copy),
    ensures
        digests(copy) == digests(paths),
{
    assert(digests(copy) =~= digests(paths));
}

pub proof fn lemma_same_keys(keys: Seq<Vec<u8>>, copy: Seq<Vec<u8>>)
    requires
        same_keys(keys, copy),
    ensures
        bytes(copy) == bytes(keys),
{
    assert(bytes(copy) =~= bytes(keys));
}

/// With an entry put under its command.
pub proof fn lemma_put(out: Map<CommandId, ReportEntry>, command: CommandId, entry: ReportEntry)
    ensures
        forall|c: CommandId| #[trigger]
            says(out.insert(command, entry), c) == if c == command {
                Some(said(entry))
            } else {
                says(out, c)
            },
{
}

/// What entry `i` says is what the entries say of its command.
pub proof fn lemma_said_at(entries: Seq<ReportEntry>, i: int)
    requires
        increasing(reported(entries)),
        0 <= i < entries.len(),
    ensures
        said_in(entries, entries[i].command) == Some(said(entries[i])),
{
    let commands = reported(entries);
    lemma_increasing(commands);
    assert(commands[i] == entries[i].command);
    assert(commands.contains(commands[i]));
    let at = commands.index_of(commands[i]);
    assert(commands[at] == commands[i]);
}

/// One more entry, of a command after the others.
pub proof fn lemma_said_one_more(entries: Seq<ReportEntry>, entry: ReportEntry)
    requires
        increasing(reported(entries.push(entry))),
    ensures
        increasing(reported(entries)),
        !reported(entries).contains(entry.command),
        forall|c: CommandId| #[trigger]
            reported(entries.push(entry)).contains(c) <==> reported(entries).contains(c) || c
                == entry.command,
        forall|c: CommandId| #[trigger]
            said_in(entries.push(entry), c) == if c == entry.command {
                Some(said(entry))
            } else {
                said_in(entries, c)
            },
{
    let more = entries.push(entry);
    let commands = reported(more);
    assert(commands =~= reported(entries).push(entry.command));
    lemma_increasing(commands);
    assert(increasing(reported(entries))) by {
        assert forall|i: int, j: int|
            #![trigger reported(entries)[i], reported(entries)[j]]
            0 <= i < j < reported(entries).len() implies reported(entries)[i].cmp_spec(
            &reported(entries)[j],
        ) is Less by {
            assert(commands[i].cmp_spec(&commands[j]) is Less);
        }
    }
    if reported(entries).contains(entry.command) {
        let i = reported(entries).index_of(entry.command);
        assert(commands[i] == commands[entries.len() as int]);
    }
    assert forall|c: CommandId| #[trigger]
        reported(more).contains(c) <==> reported(entries).contains(c) || c == entry.command by {
        assert(commands[entries.len() as int] == entry.command);
        if reported(entries).contains(c) {
            let i = reported(entries).index_of(c);
            assert(commands[i] == c);
        }
        if commands.contains(c) && c != entry.command {
            let i = commands.index_of(c);
            assert(reported(entries)[i] == c);
        }
    }
    assert forall|c: CommandId| #[trigger]
        said_in(more, c) == if c == entry.command {
            Some(said(entry))
        } else {
            said_in(entries, c)
        } by {
        if c == entry.command {
            lemma_said_at(more, entries.len() as int);
        } else if reported(entries).contains(c) {
            let i = reported(entries).index_of(c);
            assert(more[i] == entries[i]);
            lemma_said_at(more, i);
            lemma_said_at(entries, i);
        }
    }
}

/// The next entry read.
pub proof fn lemma_said_next(entries: Seq<ReportEntry>, i: int)
    requires
        increasing(reported(entries)),
        0 <= i < entries.len(),
    ensures
        forall|c: CommandId| #[trigger]
            said_in(entries.take(i + 1), c) == if c == entries[i].command {
                Some(said(entries[i]))
            } else {
                said_in(entries.take(i), c)
            },
{
    let read = entries.take(i);
    assert(entries.take(i + 1) =~= read.push(entries[i]));
    assert(reported(read.push(entries[i])) =~= reported(entries).take(i + 1));
    lemma_said_one_more(read, entries[i]);
}

/// An entry written for the next of `commands`.
pub proof fn lemma_written(
    entries: Seq<ReportEntry>,
    entry: ReportEntry,
    commands: Seq<CommandId>,
    i: int,
)
    requires
        increasing(commands),
        0 <= i < commands.len(),
        entry.command == commands[i],
        increasing(reported(entries)),
        forall|c: CommandId| #[trigger]
            reported(entries).contains(c) ==> commands.take(i).contains(c),
    ensures
        increasing(reported(entries.push(entry))),
        forall|c: CommandId| #[trigger]
            reported(entries.push(entry)).contains(c) ==> commands.take(i + 1).contains(c),
        forall|c: CommandId| #[trigger]
            said_in(entries.push(entry), c) == if c == entry.command {
                Some(said(entry))
            } else {
                said_in(entries, c)
            },
{
    let more = reported(entries.push(entry));
    assert(more =~= reported(entries).push(entry.command));
    assert forall|a: int, b: int|
        #![trigger more[a], more[b]]
        0 <= a < b < more.len() implies more[a].cmp_spec(&more[b]) is Less by {
        assert(more[a] == reported(entries)[a]);
        if b < entries.len() {
            assert(more[b] == reported(entries)[b]);
        } else {
            assert(reported(entries).contains(more[a]));
            let k = commands.take(i).index_of(more[a]);
            assert(commands[k] == more[a]);
        }
    }
    lemma_said_one_more(entries, entry);
    lemma_take_one(commands, i);
}

/// What the ledger's report says is what the durable rows say.
pub proof fn lemma_rows_said(voter: Voter, entries: Seq<ReportEntry>, c: CommandId)
    requires
        reports_rows(voter.ledger.rows, entries),
    ensures
        if_served(voter.served, c, said_in(entries, c)) == voter.row_says(c),
{
    if reported(entries).contains(c) {
        let i = reported(entries).index_of(c);
        let record = row(voter.ledger.rows, c).record->0;
        assert(entries[i].command == c);
        lemma_same_paths(record.paths@, entries[i].paths@);
        lemma_same_keys(record.keys@, entries[i].keys@);
    }
}

// ---- What a report keeps ----
/// A report's parts for one command: `newest`, its record in flight, and what
/// lies over it. A leader has no `pending`, and puts its selection also over
/// what it decided since.
pub ghost struct Parts {
    pub voter: Voter,
    pub newest: Option<CommandRecord>,
    pub pending: Entries,
    pub selection: Entries,
    pub leads: bool,
}

impl Parts {
    pub open spec fn says(self, c: CommandId) -> Option<Said> {
        if self.leads {
            self.voter.leader_says(self.selection, c)
        } else {
            self.voter.follower_says(self.pending, self.selection, self.newest, c)
        }
    }

    pub open spec fn record(self, c: CommandId) -> Option<CommandRecord> {
        self.voter.kept_of(
            if self.leads {
                None
            } else {
                self.newest
            },
            c,
        )
    }

    /// One of the entries over the record has `c` as `is` says.
    pub open spec fn some_over(self, c: CommandId, is: spec_fn(SyncEntry) -> bool) -> bool {
        ||| !self.leads && self.pending.contains_key(c) && is(self.pending[c])
        ||| self.selection.contains_key(c) && is(self.selection[c])
    }

    /// Not `slow`'s decision, or no facts named over a record of others.
    pub open spec fn unlike(self, slow: SlowDecision) -> spec_fn(SyncEntry) -> bool {
        |e: SyncEntry|
            !slow.holds(e.deps@, e.admission) || e.admission is None && (self.record(
                slow.command,
            ) matches Some(record) && record.payload != Some(slow.facts))
    }

    /// The record of `slow`'s command is of that decision, and so is each
    /// entry over it.
    pub open spec fn of_decision(self, slow: SlowDecision) -> bool {
        let c = slow.command;
        let other = |e: SyncEntry| !accepted(e.phase) || !slow.holds(e.deps@, e.admission);
        &&& self.record(c) matches Some(record) && record.payload == Some(slow.facts)
            && record.deps@.to_set() == slow.deps && (accepted(record.phase)
            || self.voter.table.executed(c))
        &&& !self.some_over(c, other)
    }
}

/// What a voter accepted, its report shows: a durable acceptance of a decided
/// command, with its payload row, as `SlowDecision::shown` asks.
pub proof fn theorem_an_acceptance_is_reported(
    parts: Parts,
    slow: SlowDecision,
    report: RecoveryReport,
)
    requires
        said_in(report.entries@, slow.command) == parts.says(slow.command),
        parts.of_decision(slow),
        parts.voter.served.contains(slow.command) || slow.facts == NOTHING_ADMISSION,
        !parts.voter.table.is_forgotten(slow.command),
    ensures
        slow.backed_by(report),
{
    let c = slow.command;
    let other = |e: SyncEntry| !accepted(e.phase) || !slow.holds(e.deps@, e.admission);
    assert(!parts.some_over(c, other));
    assert(!parts.leads && parts.pending.contains_key(c) ==> !other(parts.pending[c]));
    assert(parts.selection.contains_key(c) ==> !other(parts.selection[c]));
    assert(parts.says(c) is Some);
    let i = reported(report.entries@).index_of(c);
    let e = report.entries@[i];
    assert(said(e) == parts.says(c)->0);
    assert(report.entries@.contains(e));
}

/// What a report says at ACCEPT or later of a decided command is the decision,
/// as `SlowDecision::recorded` asks. The voter's record is of the decision if
/// it is at ACCEPT or later or the command executed, and so is each selected
/// entry. Where an entry names no facts, the record's are the decision's.
pub proof fn theorem_a_report_holds_the_decision(parts: Parts, slow: SlowDecision)
    requires
        ({
            let c = slow.command;
            &&& parts.record(c) matches Some(record) ==> (accepted(record.phase)
                || parts.voter.table.executed(c)) ==> slow.holds(record.deps@, record.payload)
            &&& !parts.some_over(c, parts.unlike(slow))
        }),
    ensures
        parts.says(slow.command) matches Some(said) ==> accepted(said.phase) ==> slow.holds(
            said.deps,
            said.admission,
        ),
{
    let c = slow.command;
    let unlike = parts.unlike(slow);
    assert(!parts.leads && parts.pending.contains_key(c) ==> !unlike(parts.pending[c]));
    assert(parts.selection.contains_key(c) ==> !unlike(parts.selection[c]));
}

/// A decision that the voter's own selection has is reported whatever row lies
/// under it. The row can be of an earlier ballot, while the one that installs
/// the selection is in flight: then what is said is the selection's.
pub proof fn theorem_a_selected_decision_is_reported(parts: Parts, slow: SlowDecision)
    requires
        ({
            let c = slow.command;
            let e = parts.selection[c];
            let record = parts.record(c);
            &&& parts.selection.contains_key(c) && committed(e.phase)
            &&& e.deps@.to_set() == slow.deps
            &&& e.admission == Some(slow.facts) || e.admission is None && record is Some
                && record->0.payload == Some(
                slow.facts,
            )
            // A follower installed it, and took no other decision since.
            &&& parts.leads || !parts.pending.contains_key(c) && speaks(parts.voter.table, c, e)
            &&& record is Some ==> rank(record->0.phase) <= rank(Phase::Commit)
            &&& !parts.voter.table.is_forgotten(c)
        }),
    ensures
        parts.says(slow.command) matches Some(said) && committed(said.phase) && said.deps.to_set()
            == slow.deps && said.admission == Some(slow.facts),
{
}

/// What a voter decided is not said otherwise by a selection it accepted
/// before: only a follower installs one over what it decided.
pub proof fn theorem_a_decision_stands(parts: Parts, slow: SlowDecision)
    requires
        ({
            let c = slow.command;
            let table = parts.voter.table;
            &&& !parts.leads
            &&& table.has_reached(c, Phase::Commit)
            &&& table.records.contains_key(c) ==> table.records[c].deps@.to_set() == slow.deps
            &&& !table.is_forgotten(c)
            &&& parts.record(c) matches Some(record) && record.deps@.to_set() == slow.deps && (
            accepted(record.phase) || table.executed(c))
        }),
    ensures
        parts.says(slow.command) matches Some(said) && accepted(said.phase) && said.deps.to_set()
            == slow.deps && (parts.voter.table.executed(slow.command) ==> committed(said.phase)),
{
}

/// A report makes nothing up. What it says has a record or an accepted
/// selection behind it, a payload said to be present is one of `served`, under
/// the facts of the record, and what is said to be committed was decided or executed.
pub proof fn theorem_nothing_is_made_up(parts: Parts, c: CommandId)
    ensures
        parts.says(c) matches Some(said) ==> {
            let table = parts.voter.table;
            let record = parts.record(c);
            &&& !table.is_forgotten(c)
            &&& record is Some && record->0.deps@ == said.deps || parts.some_over(
                c,
                |e: SyncEntry| e.deps@ == said.deps,
            )
            &&& said.present ==> parts.voter.served.contains(c) && record is Some
                && record->0.payload == said.admission
            &&& committed(said.phase) ==> table.executed(c) || record is Some && committed(
                record->0.phase,
            ) || parts.some_over(c, |e: SyncEntry| committed(e.phase))
            &&& accepted(said.phase) ==> table.executed(c) || record is Some && accepted(
                record->0.phase,
            ) || parts.some_over(c, |e: SyncEntry| accepted(e.phase))
        },
{
    if let Some(said) = parts.says(c) {
        let deps = |e: SyncEntry| e.deps@ == said.deps;
        let commit = |e: SyncEntry| committed(e.phase);
        let accept = |e: SyncEntry| accepted(e.phase);
        if !parts.leads && parts.pending.contains_key(c) {
            let e = parts.pending[c];
            assert(deps(e) == (e.deps@ == said.deps) && commit(e) == committed(e.phase) && accept(e)
                == accepted(e.phase));
        }
        if parts.selection.contains_key(c) {
            let e = parts.selection[c];
            assert(deps(e) == (e.deps@ == said.deps) && commit(e) == committed(e.phase) && accept(e)
                == accepted(e.phase));
        }
    }
}

} // verus!
