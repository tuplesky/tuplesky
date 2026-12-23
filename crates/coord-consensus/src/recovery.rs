//! Recovery reports and Sync selection (design Sections 4.8-4.9; prototype
//! `swift/recovery.go`: `fillNewLeaderAckN`, `handleNewLeaderAckNs`,
//! `handleSync`).
//!
//! A report summarizes one replica's protocol state at its durable cut for
//! the new ballot: the ballot it last synchronized (`cballot`) and, per
//! command, phase and dependencies. The new leader selects, among a
//! majority of reports, those with the highest synchronized ballot and
//! adopts every ACCEPT/COMMIT command they carry (source rule). Selection
//! is a function of the set of reports, never of their arrival order, and
//! it never merges by highest phase across ballots. Eligible accepted
//! candidates must agree; an incompatible pair stops recovery with the
//! evidence. Commands only pre-accepted are re-proposed, never fabricated
//! as accepted no-ops.
//!
//! Possible fast decisions (task-28; design Sections 4.2, 4.9): with the
//! fixed C2 fast set of the source ballot, a fast decision needs every
//! member's path evidence to equal the leader's. Any majority of reports
//! contains a member of that set, so when the source leader is not among
//! the reports, a command every reporting fast-set member pre-accepted
//! with the same path may have been learned fast; it is adopted with that
//! order (and its prefix must be consistent with it), never re-proposed
//! with a different one. A fast-set member that never saw the command, or
//! saw a different path, proves no fast decision happened. This is the
//! Fast Paxos recovery rule instantiated for C2 (intersection of one
//! member), not a generic phase priority.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use core::cell::Cell;
use core::cmp::Ordering;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ReplicaId, ReplicaIncarnation, StoreInstanceId};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::{CommandRecord, NOTHING_ADMISSION, is_nothing};
use crate::phase::Phase;
use crate::quorum::{BallotConfiguration, FastQuorumClass};
use crate::vote::same_set;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;
#[cfg(verus_keep_ghost)]
pub mod selection;
#[cfg(verus_keep_ghost)]
use selection::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// One command in a recovery report.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ReportEntry {
    /// Command.
    pub command: CommandId,
    /// Phase at the cut.
    pub phase: Phase,
    /// Dependencies at the cut.
    pub deps: Vec<CommandId>,
    /// Path evidence at the cut: the replica's own for a pre-accepted
    /// command, the leader's once adopted (task-28 possible-fast-decision
    /// recovery compares them).
    pub path: Digest32,
    /// Per-key path digests at the cut, the components the combined
    /// `path` is built from. A Sync installs these, not only the combined
    /// digest, so a replica adopting the selected order realigns its own
    /// per-key logs to it and later commands derive their dependencies
    /// from the selected tail.
    pub paths: Vec<(Vec<u8>, Digest32)>,
    /// Leader sequence number the per-key digests were synchronized at
    /// (zero when no leader order has been recorded for the command).
    pub seqnum: u64,
    /// Conflict keys of the payload.
    pub keys: Vec<Vec<u8>>,
    /// Whether the payload is durably known (a placeholder is not).
    pub payload_present: bool,
    /// The admission digest the reporter holds the command under: its
    /// record's, or, for a selected entry whose payload has not arrived,
    /// the one its Sync named (task-d14). `None` only for a Sync entry
    /// that named none.
    pub admission: Option<Digest32>,
}

/// A replica's report for a new ballot (`MNewLeaderAckN`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RecoveryReport {
    /// Reporting replica.
    pub replica: ReplicaId,
    /// The new ballot being promised.
    pub ballot: Ballot,
    /// Ballot last synchronized by the replica (`cballot`).
    pub committed_ballot: Ballot,
    /// Commands at the cut.
    pub entries: Vec<ReportEntry>,
}

/// One command of a Sync decision.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SyncEntry {
    /// Command.
    pub command: CommandId,
    /// ACCEPT or COMMIT.
    pub phase: Phase,
    /// Dependencies.
    pub deps: Vec<CommandId>,
    /// The leader's path evidence for the command (installed with it so
    /// a later recovery compares against the same evidence).
    pub path: Digest32,
    /// The per-key digests the combined `path` is built from: adopting
    /// the entry installs these into the record and synchronizes the
    /// per-key logs, so the replica's derived tails follow the selected
    /// order rather than its own pre-accept one.
    pub paths: Vec<(Vec<u8>, Digest32)>,
    /// Leader sequence number the per-key digests were synchronized at.
    pub seqnum: u64,
    /// The admission digest the command was accepted under (task-d14).
    ///
    /// One command is one set of attested facts: a vote under another
    /// digest than the ones counted is refused, so a decision has one.
    /// Each presentation of a request mints its own receipt, though, and
    /// a voter may hold the command under a presentation other than the
    /// one a quorum accepted. The selection names the accepted one, so
    /// the candidate re-proposes under it and every voter installs and
    /// executes under it. `None` when no reporter named any, which only
    /// a Sync entry without a digest can cause.
    pub admission: Option<Digest32>,
}

/// The store a counted voter's promise came from, under the incarnation
/// it promised as (task-d121).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CountedStore {
    /// The voter's incarnation.
    pub incarnation: ReplicaIncarnation,
    /// The store its promise came from.
    pub store: StoreInstanceId,
}

/// The selected recovery result (`MSync`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SyncDecision {
    /// New ballot.
    pub ballot: Ballot,
    /// Highest synchronized ballot among the reports (the source of state).
    pub source_ballot: Ballot,
    /// Adopted commands, keyed by identity.
    pub entries: BTreeMap<CommandId, SyncEntry>,
    /// Commands seen only below ACCEPT or only in lower-ballot reports:
    /// re-proposed under the new ballot, as many as fit beside the
    /// entries within [`MAX_REPORT_ENTRIES`] (task-d24).
    pub reproposed: BTreeSet<CommandId>,
    /// The store of each voter whose promise and report the selection
    /// counted, the candidate's own among them (task-d121). A voter that
    /// installs the Sync records each one it has no record of, so it
    /// learns the stores of voters whose promises it never received.
    /// Empty in a Sync selected before the campaign counted it, and in
    /// one read from a version 3 row.
    pub counted: BTreeMap<ReplicaId, CountedStore>,
    /// The re-proposals its leader proposes as nothing, never under
    /// facts (task-d121): a subset of `reproposed`. A voter that installs
    /// the Sync keeps such a command's record demoted, with its payload
    /// row, until the proposal replaces it. Empty until a selection
    /// decides a nothing, and in a Sync read from a row of version 4 or 3.
    pub nothing: BTreeSet<CommandId>,
}

/// Why no Sync was selected.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecoveryError {
    /// A report from a non-voter.
    NotAVoter {
        /// Reporter.
        replica: ReplicaId,
    },
    /// Two reports from one replica.
    DuplicateReport {
        /// Reporter.
        replica: ReplicaId,
    },
    /// A report for another ballot.
    WrongBallot {
        /// Reporter.
        replica: ReplicaId,
    },
    /// A synchronized ballot from another epoch.
    EpochMismatch {
        /// Reporter.
        replica: ReplicaId,
    },
    /// Fewer than a majority of reports.
    InsufficientReports {
        /// Reports.
        have: usize,
        /// Majority.
        need: usize,
    },
    /// An ACCEPT/COMMIT entry without a durable payload.
    HalfInitialized {
        /// Reporter.
        replica: ReplicaId,
        /// Command.
        command: CommandId,
    },
    /// Two eligible accepted (or committed) candidates disagree.
    IncompatibleAccepted {
        /// Command.
        command: CommandId,
        /// One candidate's dependencies.
        first: Vec<CommandId>,
        /// The other's.
        second: Vec<CommandId>,
    },
    /// Two eligible accepted (or committed) candidates name different
    /// admission facts for one command: a second decision, never merged
    /// (task-d14).
    IncompatibleAdmission {
        /// Command.
        command: CommandId,
        /// One candidate's admission digest.
        first: Digest32,
        /// The other's.
        second: Digest32,
    },
    /// A report carrying more entries than [`max_report_entries`] allows
    /// (task-d20). Another voter's is set aside while a majority remains
    /// without it; this is the campaign's failure when it is the
    /// candidate's own, or when every voter reported and too few fit.
    ReportTooLarge {
        /// Reporter.
        replica: ReplicaId,
        /// Entries it carried.
        entries: usize,
        /// The most a report may carry.
        limit: usize,
    },
    /// A report announcing more pages than a report of
    /// [`MAX_REPORT_ENTRIES`] takes, and one more (task-d24 review). It is
    /// past the bound however its pages come out, so it is set aside as
    /// one too large is, and it is the campaign's failure, by name, when
    /// every voter answered and too few fit. Before, each of its pages was
    /// refused and the campaign waited for the election's ceiling.
    ReportPastPages {
        /// Reporter.
        replica: ReplicaId,
        /// Pages it announced.
        pages: u32,
        /// The most a report may announce.
        limit: u32,
    },
    /// The candidate executed and forgot commands the selection would
    /// otherwise re-propose, and has not read their durable dependency
    /// rows yet (task-d77): the campaign waits for them, as it waits for a
    /// payload, and the runtime reads them.
    ExecutedRowsUnread {
        /// The commands whose rows the selection waits on.
        commands: Vec<CommandId>,
    },
    /// The candidate executed a command the selection would otherwise
    /// re-propose, and keeps no dependency row of it (task-d77): it cannot
    /// say what the command was decided with, and a re-proposal would
    /// decide it again under whatever a voter behind holds, so the
    /// campaign is refused.
    ExecutedWithoutRow {
        /// The command.
        command: CommandId,
    },
    /// A selection whose Sync does not fit the row it is bound in or the
    /// frame it is published in (task-d20): the campaign is refused
    /// rather than the process ended mid-election.
    SyncTooLarge {
        /// Entries selected.
        entries: usize,
        /// Encoded size of the Sync.
        bytes: usize,
        /// The smaller of the row and frame limits.
        limit: usize,
    },
}

/// The most entries a recovery report may carry from a replica whose
/// command table holds `capacity` records (task-d20): its live records
/// and its retirement window, each at most the capacity.
pub const fn max_report_entries(capacity: usize) -> usize {
    capacity.saturating_mul(2)
}

/// The largest command table a voter may be configured with (task-d20):
/// five disjoint reports of [`max_report_entries`] at this capacity give a
/// Sync that fits its row (`coord_daemon`'s
/// `the_largest_table_gives_a_sync_that_fits_a_row_and_a_frame`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_TABLE_CAPACITY: usize = 1000;

/// The most entries a campaign takes a report with (task-d20).
///
/// The bound is the domain's, not the reporter's own table: voters of one
/// domain may be configured with different capacities, and a follower
/// with a small table legitimately holds more than twice it when a leader
/// with a larger one orders commands past its limit (Codex review). A
/// voter that holds more -- far behind, with a large selection still to
/// install -- reports it all; its report is set aside rather than
/// selected over.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_REPORT_ENTRIES: usize = 2 * MAX_TABLE_CAPACITY;
const _: () = assert!(MAX_REPORT_ENTRIES == max_report_entries(MAX_TABLE_CAPACITY));

/// The order a new leader re-proposes a selection's entries in: each
/// command after every dependency that is itself an entry (task-d21).
///
/// A cycle among the entries is not reachable (see
/// `docs/tuplesky-impl-notes.md`, "A recovery cycle is an invariant
/// violation"): every entry is an acceptance or commit whose dependencies
/// were at least accepted where it was, a commit's only at commit, and
/// every acceptance at the source ballot carries its leader's order. So a
/// cycle means an invariant the protocol rests on was broken, and it is
/// returned as `Err` with every entry that could not be ordered, the
/// cycle and whatever depends on it, in identity order. Nothing is
/// guessed: no order of a cycle keeps every member's dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&decision.entries),
    ensures
        match r {
            Ok(order) => is_order(decision.entries@, order@),
            Err(stuck) => is_stuck(decision.entries@, stuck@),
        },
))]
pub fn entry_order(decision: &SyncDecision) -> Result<Vec<CommandId>, Vec<CommandId>> {
    // The order is that of placing, pass after pass in identity order,
    // every entry whose entry dependencies are placed: an entry goes in
    // the pass after its latest dependency's, or in the same one when
    // that dependency comes first by identity. Computed here in one walk
    // of the dependency graph rather than one scan of every entry per
    // pass (review): a candidate asks this again at each step of its
    // payload fetches, and a selection of a few thousand entries in long
    // chains made that quadratic per step.
    let entries = &decision.entries;
    let mut unplaced: BTreeMap<CommandId, usize> = BTreeMap::new();
    let mut dependents: BTreeMap<CommandId, Vec<CommandId>> = BTreeMap::new();
    let mut ready: Vec<CommandId> = Vec::new();
    let listed = entries.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(entries@, listed.remaining());
        lemma_nothing_read(entries@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            btree_map_inv(entries),
            listing(entries@, iter.seq()),
            btree_map_inv(&unplaced),
            btree_map_inv(&dependents),
            counted(
                entries@, names(iter.seq().take(iter.index())).to_set(), unplaced@, dependents@, ready@,
            ),
            iter.index() == iter.seq().len()
                ==> counted(entries@, entries@.dom(), unplaced@, dependents@, ready@),
    ))]
    for (c, e) in listed {
        let deps = entry_dependencies(entries, &e.deps);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost read = names(iter.seq().take(iter.index())).to_set();
            let ghost (counts, under, waiting_on_none) = (unplaced@, dependents@, ready@);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(entries@, iter.seq(), iter.index());
        }
        if deps.is_empty() {
            ready.push(*c);
        }
        unplaced.insert(*c, deps.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == needs(entries@, *c),
                iter.seq().unref().no_duplicates(),
                btree_map_inv(&dependents),
                !read.contains(*c),
                lists_and(
                    entries@, read, *c, iter.seq().unref().take(iter.index()).to_set(), dependents@,
                ),
                iter.index() == iter.seq().len()
                    ==> lists_and(entries@, read, *c, needs(entries@, *c), dependents@),
        ))]
        for d in deps.iter() {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = dependents@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_next(iter.seq().unref(), iter.index());
            }
            if let Some(waiting) = dependents.get_mut(d) {
                waiting.push(*c);
            } else {
                dependents.insert(*d, alloc::vec![*c]);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(listed_under(dependents@, *d) =~= listed_under(before, *d).push(*c));
                lemma_listed_one_more(
                    entries@,
                    read,
                    *c,
                    iter.seq().unref().take(iter.index()).to_set(),
                    *d,
                    before,
                    dependents@,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_one_more_counted(
                entries@, read, *c, unplaced@[*c], counts, under, dependents@, waiting_on_none,
            );
            assert(counts.insert(*c, unplaced@[*c]) =~= unplaced@);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost mut placed: Seq<CommandId> = Seq::empty();
    }
    let mut pass: BTreeMap<CommandId, usize> = BTreeMap::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_nothing_placed(entries@, unplaced@, dependents@, ready@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            btree_map_inv(&unplaced),
            btree_map_inv(&dependents),
            btree_map_inv(&pass),
            entries@.dom().len() <= usize::MAX,
            placing(entries@, placed, unplaced@, dependents@, ready@, pass@),
            ready@.len() > 0 ==> ready@ =~= ready@.drop_last().push(ready@.last()),
        ensures
            ready@.len() == 0,
        decreases
            entries@.dom().len() - placed.len(),
    ))]
    while let Some(d) = ready.pop() {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = placed;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_place(entries@, placed, unplaced@, dependents@, ready@.push(d), pass@);
            assert(ready@.push(d).drop_last() =~= ready@);
            placed = placed.push(d);
        }
        let at = match pass.get(&d) {
            Some(at) => *at,
            None => 1,
        };
        pass.insert(d, at);
        let after_it = dependents.remove(&d).unwrap_or_default();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == after_it@,
                after_it@.no_duplicates(),
                btree_map_inv(&unplaced),
                btree_map_inv(&pass),
                entries@.dom().len() <= usize::MAX,
                1 <= at <= before.len() + 1,
                at == pass_of(pass@, d),
                placed == before.push(d),
                placing_one(
                    entries@, before, d, after_it@.take(iter.index()).to_set(),
                    unplaced@, dependents@, ready@, pass@,
                ),
                forall|c: CommandId| #[trigger] after_it@.contains(c)
                    <==> entries@.contains_key(c) && needs(entries@, c).contains(d),
        ))]
        for c in &after_it {
            let c = *c;
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                    let ghost some = after_it@.take(iter.index()).to_set();
                    let ghost (unplaced0, ready0, pass0) = (unplaced@, ready@, pass@);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                    assert(after_it@.contains(c));
                    lemma_take_next(after_it@, iter.index());
                    lemma_one_left(entries@, before, d, some, unplaced@, dependents@, ready@, pass@, c);
            }
            let after = if d < c { at } else { at + 1 };
            let so_far = match pass.get(&c) {
                Some(so_far) => *so_far,
                None => 1,
            };
            pass.insert(c, if so_far < after { after } else { so_far });
            if let Some(left) = unplaced.get_mut(&c) {
                *left -= 1;
                if *left == 0 {
                    ready.push(c);
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_one_told(
                    entries@, before, d, some, unplaced0, dependents@, ready0, pass0, c,
                    unplaced@[c], ready@, pass@[c],
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(after_it@.take(after_it@.len() as int) =~= after_it@);
            lemma_all_told(entries@, before, d, after_it@.to_set(), unplaced@, dependents@, ready@, pass@);
        }
    }
    let mut stuck: Vec<CommandId> = Vec::new();
    let listed = unplaced.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(unplaced@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            listing(unplaced@, iter.seq()),
            still_unplaced(unplaced@, names(iter.seq()), iter.index(), stuck@),
            iter.index() == iter.seq().len() ==> forall|c: CommandId| #[trigger] stuck@.contains(c)
                <==> unplaced@.contains_key(c) && unplaced@[c] > 0,
    ))]
    for (c, left) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(unplaced@, iter.seq(), iter.index());
            lemma_one_more_stuck(unplaced@, names(iter.seq()), iter.index(), stuck@);
            assert(unplaced@.contains_key(*c));
        }
        if *left > 0 {
            stuck.push(*c);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ready@ =~= Seq::empty());
        lemma_stuck(entries@, placed, unplaced@, dependents@, pass@, stuck@);
    }
    if !stuck.is_empty() {
        return Err(stuck);
    }
    let mut passes: Vec<(usize, CommandId)> = Vec::with_capacity(pass.len());
    let listed = pass.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(pass@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            listing(pass@, iter.seq()),
            passes@ =~= iter.seq().take(iter.index()).map_values(|cp: (&CommandId, &usize)| (*cp.1, *cp.0)),
            iter.index() == iter.seq().len() ==> collected(pass@, passes@),
    ))]
    for (c, p) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            if iter.index() + 1 == iter.seq().len() {
                assert(iter.seq().take(iter.index() + 1) =~= iter.seq());
                lemma_collected(
                    pass@,
                    iter.seq(),
                    iter.seq().map_values(|cp: (&CommandId, &usize)| (*cp.1, *cp.0)),
                );
                assert(passes@.push((*p, *c)) =~= iter.seq().map_values(
                    |cp: (&CommandId, &usize)| (*cp.1, *cp.0),
                ));
            }
        }
        passes.push((*p, *c));
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost unsorted = passes@;
    }
    passes.sort_unstable();
    let mut order = Vec::with_capacity(passes.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == passes@,
            order@ =~= commands_of(passes@.take(iter.index())),
    ))]
    for (_, c) in &passes {
        order.push(*c);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(passes@.take(passes@.len() as int) =~= passes@);
        lemma_sorted_is_order(entries@, placed, pass@, unsorted, passes@);
    }
    Ok(order)
}

/// The dependencies in `deps` that are entries themselves, each once.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(entries),
    ensures
        btree_set_inv(&r),
        r@ == deps@.to_set().intersect(entries@.dom()),
))]
fn entry_dependencies(
    entries: &BTreeMap<CommandId, SyncEntry>,
    deps: &[CommandId],
) -> BTreeSet<CommandId> {
    let mut known = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == deps@,
            btree_map_inv(entries),
            btree_set_inv(&known),
            known@ == deps@.take(iter.index()).to_set().intersect(entries@.dom()),
    ))]
    for d in deps {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(deps@, iter.index());
        }
        if entries.contains_key(d) {
            known.insert(*d);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(known@ =~= deps@.take(iter.index() + 1).to_set().intersect(entries@.dom()));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(deps@.take(deps@.len() as int) =~= deps@);
    }
    known
}

/// Select the Sync result from `reports` for the ballot of `config`.
pub fn select(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
) -> Result<SyncDecision, RecoveryError> {
    select_with(config, reports, |_, _| false)
}

/// [`select`], where `supplied` names the commands the candidate can
/// supply itself beyond what its report says: it holds their payloads, or
/// executed them (task-d12). A report leaves out what its replica executed
/// long ago, the candidate's own included, so a behind voter's acceptance
/// of such a command otherwise reads as one nobody can supply. The
/// candidate that executed it knows it was decided; the selection carries
/// it, and the candidate marks it committed before binding
/// ([`crate::Campaign::commit_executed`]).
///
/// `supplied` is asked with the admission digest the reporters name for
/// the command, if any: a payload held under other facts supplies nothing
/// the selection can install (task-d14).
pub fn select_with(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
    supplied: impl Fn(&CommandId, Option<Digest32>) -> bool,
) -> Result<SyncDecision, RecoveryError> {
    select_from(config, reports, supplied, |_| None)
}

/// [`select_with`], where `source` gives the configuration the source
/// ballot ran under, if the candidate knows it (task-d31). Its fast set
/// is the one a fast decision of the source ballot was made by, so the
/// possible-fast rule is applied to it; a ballot whose configuration is
/// not known ran under the default fast set, as every production path
/// builds (`BallotConfiguration::c2_default`).
pub fn select_from(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
    supplied: impl Fn(&CommandId, Option<Digest32>) -> bool,
    source_configuration: impl Fn(&Ballot) -> Option<BallotConfiguration>,
) -> Result<SyncDecision, RecoveryError> {
    select_decided(
        config,
        reports,
        supplied,
        source_configuration,
        &|_: &CommandId| false,
    )
}

/// What a candidate knows of its own decisions, beside the reports
/// (task-d71).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait CandidateDecisions {
    /// Whether the candidate committed or executed `command`, retired and
    /// forgotten included.
    fn decided(&self, command: &CommandId) -> bool;

    /// Whether the candidate executed `first` before `then`. Execution is
    /// one order at every voter, so this is the order every voter executes
    /// the two in. False when the candidate does not know both positions.
    fn executed_before(&self, first: &CommandId, then: &CommandId) -> bool {
        let _ = (first, then);
        false
    }

    /// What the candidate executed `command` with, if it executed it
    /// (task-d77). The selection asks it of every command it would
    /// re-propose: one the candidate executed is never re-proposed, and is
    /// carried at COMMIT under these facts instead.
    fn executed(&self, command: &CommandId) -> ExecutedFacts {
        let _ = command;
        ExecutedFacts::No
    }

    /// Whether the candidate holds a payload of `command`, in memory or
    /// durable, under `facts`, or under any facts where `facts` is none
    /// (task-d121's condition 3). A record whose admission matches is not
    /// enough: a candidate holding `command`'s record without its payload
    /// supplies nothing, and reading it as a supplier would keep the rule
    /// off for ever. None, by default: the candidate's own report holds
    /// what its table holds.
    fn holds_payload(&self, command: &CommandId, facts: Option<Digest32>) -> bool {
        let _ = (command, facts);
        false
    }
}

/// What a candidate knows of a command it may have executed (task-d77).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutedFacts {
    /// Not executed here, as far as the candidate knows.
    No,
    /// Executed, with the record it was decided and executed with: its
    /// own while the candidate holds one, its durable dependency row once
    /// it has forgotten it.
    With(CommandRecord),
    /// Executed and forgotten, its dependency row not read yet.
    Unread,
    /// Executed, and no dependency row is kept for it.
    WithoutRow,
}

impl<F: Fn(&CommandId) -> bool> CandidateDecisions for F {
    fn decided(&self, command: &CommandId) -> bool {
        self(command)
    }
}

/// [`select_from`], where `decided` names the commands the candidate
/// itself committed or executed, retired and forgotten ones included
/// (task-d71). Reports leave out what their replica executed long ago,
/// so a voter behind can report its own pre-acceptance of a command the
/// candidate executed far back, and the selection re-proposes it. The
/// new leader does not chain such a re-proposal after the recovered
/// order (`Leader::from_recovered`): it was decided, with other
/// dependencies. So the possible-fast rule does not count a candidate
/// that follows one as ordered after the recovered order, as it counts
/// one that follows a command no ballot decided (protocol_sim row 12,
/// three voters, seed 387, without catch-up).
pub fn select_decided(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
    supplied: impl Fn(&CommandId, Option<Digest32>) -> bool,
    source_configuration: impl Fn(&Ballot) -> Option<BallotConfiguration>,
    decided: &impl CandidateDecisions,
) -> Result<SyncDecision, RecoveryError> {
    select_ruled(
        config,
        reports,
        supplied,
        source_configuration,
        decided,
        SelectionRules::default(),
    )
}

/// The rules a selection applies beyond task-29's, each resting on
/// something every voter's build must do (task-d90). The default applies
/// none of them, which is the selection a domain made before it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SelectionRules {
    /// Leave out a re-proposal no reporter holds a payload row for and no
    /// selected entry waits on ([`select_ruled`]). It rests on every vote
    /// resting on a payload row durable at the voter (point 4, #195): a
    /// build from before that can acknowledge a command whose payload row
    /// it never made durable, and come back holding the record alone, so a
    /// command decided over such a vote can reach a candidate with no
    /// reporter holding its payload. Left out, that decision would be
    /// lost; re-proposed, the campaign waits until a supplier is back.
    /// So it holds only in a domain whose voters all run point 4: one that
    /// activated `ReleaseAtExecution` (task-d99), whose activation every
    /// voter prepared durably on such a build and cannot roll back from.
    pub leave_out_unheld: bool,
    /// Decide as nothing a command whose payload no report holds, once
    /// every voter that held it is gone for good (task-d121, design
    /// Section 4.9). On only where `leave_out_unheld` is: the rule rests
    /// on the same premise, and on a domain that activated
    /// `DecidedNothing` as well.
    ///
    /// On, a selection also counts a payload row at any phase as
    /// supplying a command, and fails as `HalfInitialized` only on what it
    /// carries, after the possible-fast rule (task-d121's C5). Whether the
    /// rule may decide a nothing now is the campaign's: only once
    /// task-d120's wait has passed (`select_counted`'s `fire`).
    /// [`select_ruled`] decides at once.
    pub decide_nothing: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SelectionRules {
    /// Whether task-d121's rule is on: `decide_nothing`, with the
    /// `leave_out_unheld` it rests on. The one reading of it the
    /// selection, the campaign and the follower share (#335 review).
    #[must_use]
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (self.decide_nothing && self.leave_out_unheld),
    ))]
    pub const fn ruled(self) -> bool {
        self.decide_nothing && self.leave_out_unheld
    }
}

/// [`select_decided`] under `rules`.
pub fn select_ruled(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
    supplied: impl Fn(&CommandId, Option<Digest32>) -> bool,
    source_configuration: impl Fn(&Ballot) -> Option<BallotConfiguration>,
    decided: &impl CandidateDecisions,
    rules: SelectionRules,
) -> Result<SyncDecision, RecoveryError> {
    select_counted(
        config,
        reports,
        supplied,
        source_configuration,
        decided,
        rules,
        rules.decide_nothing,
        &SelectionCounts::default(),
    )
}

/// What a selection counts besides what it selects.
#[derive(Debug, Default)]
pub(crate) struct SelectionCounts {
    /// A step for every record, dependency and order fact the selection
    /// reads (task-d108): what the tests bound its cost by.
    pub(crate) work: Cell<u64>,
    /// Possible-fast candidates the order check dropped whose
    /// dependencies reach, through the selection and the member's report,
    /// a command no report holds (task-d119). The walk doesn't follow a
    /// record a Sync demoted: what it names is no order the source
    /// ballot's leader gave.
    pub(crate) unreported: Cell<u64>,
    /// Of those, the ones where that command is one the candidate doesn't
    /// hold decided either. Where the candidate holds it decided, it
    /// executed it and forgot it, and the drop is right.
    pub(crate) unreported_undecided: Cell<u64>,
    /// Commands the selection decided as nothing (task-d121): entries
    /// whose admission it replaced with the marker, and re-proposals it
    /// put in [`SyncDecision::nothing`]. Not the nothings it carried.
    pub(crate) decided_nothing: Cell<u64>,
    /// Selections the rule would have decided a nothing in, kept off
    /// because the order check counted a drop in `unreported_undecided`
    /// (task-d121's condition 5).
    pub(crate) kept_by_drop: Cell<u64>,
    /// Possible-fast candidates the order check dropped on the path check
    /// alone (`prefix_decided`), ordered after every adopted command and
    /// closing no cycle (task-d123): those whose member's walk read its own
    /// record of a command the selection holds at ACCEPT under another
    /// path, and the rest. The first is what the one-key premise leaves
    /// to the member's order.
    pub(crate) prefix_other_path: Cell<u64>,
    /// The rest of those: the walk read no such record.
    pub(crate) prefix_same_path: Cell<u64>,
}

/// What a selection does beside selecting, and the two order checks its
/// proof does not read yet: what is proved of a selection holds whatever
/// these answer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Checks {
    /// One more step.
    fn step(&self);

    /// How often [`SelectionCounts::unreported_undecided`] counted.
    fn undecided(&self) -> u64;

    /// The rule was kept off a nothing it would have decided.
    fn kept(&self);

    /// Nothings decided: entries, re-proposals and gaps.
    fn nothings(&self, entries: usize, reproposals: usize, gaps: usize);

    /// [`possible_fast_decisions`].
    fn possible_fast<D: CandidateDecisions>(
        &self,
        reports: &[RecoveryReport],
        entries: &BTreeMap<CommandId, SyncEntry>,
        from_below: &BTreeSet<CommandId>,
        decided: &D,
        fast: &FastCandidates<'_>,
    ) -> BTreeSet<CommandId>;

    /// [`unordered_after`].
    fn unordered(
        &self,
        entries: &BTreeMap<CommandId, SyncEntry>,
        reproposed: &BTreeSet<CommandId>,
        gaps: &[CommandId],
    ) -> bool;

    /// [`decided_without_a_payload`].
    fn no_payload_lost<S, D>(
        &self,
        entries: &BTreeMap<CommandId, SyncEntry>,
        reported_payload: &BTreeSet<CommandId>,
        supplied: &S,
        decided: &D,
    ) where
        S: Fn(&CommandId, Option<Digest32>) -> bool,
        D: CandidateDecisions;
}

impl Checks for SelectionCounts {
    fn step(&self) {
        self.work.set(self.work.get().saturating_add(1));
    }

    fn undecided(&self) -> u64 {
        self.unreported_undecided.get()
    }

    fn kept(&self) {
        self.kept_by_drop.set(self.kept_by_drop.get() + 1);
    }

    fn nothings(&self, entries: usize, reproposals: usize, gaps: usize) {
        self.decided_nothing
            .set(self.decided_nothing.get() + (entries + reproposals + gaps) as u64);
    }

    fn possible_fast<D: CandidateDecisions>(
        &self,
        reports: &[RecoveryReport],
        entries: &BTreeMap<CommandId, SyncEntry>,
        from_below: &BTreeSet<CommandId>,
        decided: &D,
        fast: &FastCandidates<'_>,
    ) -> BTreeSet<CommandId> {
        possible_fast_decisions(reports, entries, from_below, decided, fast, self)
    }

    fn unordered(
        &self,
        entries: &BTreeMap<CommandId, SyncEntry>,
        reproposed: &BTreeSet<CommandId>,
        gaps: &[CommandId],
    ) -> bool {
        unordered_after(entries, reproposed, gaps, self)
    }

    fn no_payload_lost<S, D>(
        &self,
        entries: &BTreeMap<CommandId, SyncEntry>,
        reported_payload: &BTreeSet<CommandId>,
        supplied: &S,
        decided: &D,
    ) where
        S: Fn(&CommandId, Option<Digest32>) -> bool,
        D: CandidateDecisions,
    {
        #[cfg(debug_assertions)]
        decided_without_a_payload(entries, reported_payload, supplied, decided);
        #[cfg(not(debug_assertions))]
        let _ = (entries, reported_payload, supplied, decided);
    }
}

/// The highest synchronized ballot of `reports`, the selection's source;
/// `None` without a report. Refuses reports of more than one epoch, whose
/// ballots have no order: [`select_counted`] has refused them already, by
/// the configuration's.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Ok(Some(source)) ==> is_source(reports@, source),
))]
fn source_ballot(reports: &[RecoveryReport]) -> Result<Option<Ballot>, RecoveryError> {
    let mut source: Option<Ballot> = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            source matches Some(source) ==> is_source(reports@.take(iter.index()), source),
            source is None ==> iter.index() == 0,
    ))]
    for r in reports {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_source_next(reports@, iter.index(), source);
        }
        source = match source {
            None => Some(r.committed_ballot),
            Some(highest) => match r.committed_ballot.compare_same_epoch(&highest) {
                Some(Ordering::Greater) => Some(r.committed_ballot),
                Some(_) => Some(highest),
                None => return Err(RecoveryError::EpochMismatch { replica: r.replica }),
            },
        };
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(reports@.take(reports@.len() as int) =~= reports@);
    }
    Ok(source)
}

/// Refuses reports that are not one each of some voters, for the ballot of
/// `config` and at synchronized ballots of its epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r is Ok ==> {
            &&& reporters(reports@).subset_of(config@.voters)
            &&& reporters(reports@).len() == reports@.len()
            &&& forall|report: RecoveryReport| #[trigger] reports@.contains(report)
                ==> report.committed_ballot.epoch == config@.epoch
        },
))]
fn check_reports(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
) -> Result<(), RecoveryError> {
    let mut seen: BTreeSet<ReplicaId> = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            btree_set_inv(&seen),
            seen@ == reporters(reports@.take(iter.index())),
            seen@.len() == iter.index(),
            seen@.subset_of(config@.voters),
            forall|i: int| 0 <= i < iter.index()
                ==> (#[trigger] reports@[i]).committed_ballot.epoch == config@.epoch,
    ))]
    for r in reports {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_reporters_next(reports@, iter.index());
        }
        if !config.is_voter(&r.replica) {
            return Err(RecoveryError::NotAVoter { replica: r.replica });
        }
        if !seen.insert(r.replica) {
            return Err(RecoveryError::DuplicateReport { replica: r.replica });
        }
        if r.ballot != config.ballot() {
            return Err(RecoveryError::WrongBallot { replica: r.replica });
        }
        if r.committed_ballot.epoch != config.epoch() {
            return Err(RecoveryError::EpochMismatch { replica: r.replica });
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(reports@.take(reports@.len() as int) =~= reports@);
    }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(replica => ensures replica == r.replica))]
fn reporter(r: &&RecoveryReport) -> ReplicaId {
    r.replica
}

/// The reports in the order of their reporters, so that which pair of
/// copies an error names doesn't depend on the order they arrived in. What
/// is selected does not depend on it anyway: merging is by phase class with
/// an agreement check, not by last writer.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r@.len() == reports@.len(),
        forall|copy: Copy| #[trigger] copies(r@.unref()).contains(copy)
            <==> copies(reports@).contains(copy),
))]
fn by_replica(reports: &[RecoveryReport]) -> Vec<&RecoveryReport> {
    let mut sorted: Vec<&RecoveryReport> = Vec::with_capacity(reports.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            sorted@ == iter.seq().take(iter.index()),
    ))]
    for r in reports {
        sorted.push(r);
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost unsorted = sorted@;
    }
    sorted.sort_by_key(reporter);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(unsorted.unref() =~= reports@);
        lemma_same_copies(reports@, unsorted, sorted@);
    }
    sorted
}

/// Whether a selection takes the command from the copy `e`, of a report at
/// the source ballot if `at_source`: only the reports at the highest
/// synchronized ballot supply state (prototype `handleNewLeaderAckNs`: `U`,
/// `maxCbal`), except their commits. A commit is a quorum's acceptance of
/// one dependency set, final whatever ballot it was reached in; the source
/// rule chooses among acceptances and never discards a decision (task-d12).
/// A report below the source ballot supplies its entries at COMMIT,
/// executed-as-committed ones included; the rest of it is re-proposed.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == takes(*e, at_source)))]
fn eligible(e: &ReportEntry, at_source: bool) -> bool {
    e.phase >= Phase::Commit || (at_source && e.phase >= Phase::Accept)
}

/// Whether `admission` is the marker of a nothing (task-d121).
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (admission == Some(NOTHING_ADMISSION))))]
fn names_nothing(admission: Option<Digest32>) -> bool {
    match admission {
        Some(admission) => is_nothing(&admission),
        None => false,
    }
}

/// The commands some report holds at ACCEPT or above, and the facts the
/// selection will name for a command. Those come from the copies it selects
/// from: an acceptance at the source ballot, or a commit at any. An
/// acceptance below the source is re-proposed and names nothing (task-d14).
///
/// Two eligible copies under different facts are two decisions, whichever
/// of them has a payload: stopped here, before the payload check could set
/// one of the reports aside as half-initialized and leave the other to be
/// bound.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Ok((accepted, named)) ==> {
            &&& btree_set_inv(&accepted)
            &&& accepted@.len() > 0 ==> reports@.len() > 0
            &&& btree_map_inv(&named)
            &&& names_facts(copies(reports@.unref()), source, named@)
        },
))]
fn accepted_and_named(
    reports: &[&RecoveryReport],
    source: Option<Ballot>,
) -> Result<(BTreeSet<CommandId>, BTreeMap<CommandId, Digest32>), RecoveryError> {
    let mut accepted: BTreeSet<CommandId> = BTreeSet::new();
    let mut named: BTreeMap<CommandId, Digest32> = BTreeMap::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_none(reports@.unref(), 0);
        if reports@.unref().len() == 0 {
            assert(reports@.unref().take(0) =~= reports@.unref());
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            btree_set_inv(&accepted),
            reports@.len() == 0 ==> accepted@ == Set::<CommandId>::empty(),
            btree_map_inv(&named),
            names_facts(copies(reports@.unref().take(iter.index())), source, named@),
            iter.index() == iter.seq().len() ==> names_facts(copies(reports@.unref()), source, named@),
    ))]
    for r in reports {
        let at_source = Some(r.committed_ballot) == source;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = iter.index();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_none(reports@.unref(), at);
            lemma_read_report(reports@.unref(), at);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                0 <= at < reports@.unref().len(),
                reports@.unref()[at] == *r,
                iter.seq().unref() == r.entries@,
                btree_set_inv(&accepted),
                btree_map_inv(&named),
                at_source == (Some(r.committed_ballot) == source),
                names_facts(read_to(reports@.unref(), at, iter.index()), source, named@),
                iter.index() == iter.seq().len() ==> names_facts(read_to(reports@.unref(), at, r.entries@.len() as int), source, named@),
        ))]
        for e in &r.entries {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_one(reports@.unref(), at, iter.index());
                lemma_names_next(read_to(reports@.unref(), at, iter.index()), (**r, *e), source, named@);
            }
            if e.phase >= Phase::Accept {
                accepted.insert(e.command);
            }
            if !eligible(e, at_source) {
                continue;
            }
            let Some(d) = e.admission else {
                continue;
            };
            match named.get(&e.command) {
                Some(first) => {
                    if *first != d {
                        return Err(RecoveryError::IncompatibleAdmission {
                            command: e.command,
                            first: *first,
                            second: d,
                        });
                    }
                }
                None => {
                    named.insert(e.command, d);
                }
            }
        }
    }
    Ok((accepted, named))
}

/// The commands a reporter holds the payload row of, and those the reports
/// supply: under the facts `named` for them, if any.
///
/// A payload supplies the command only under the facts the reporters
/// name for it: one under other facts is another presentation, and
/// fetching it would not let the candidate bind (task-d14). A nothing
/// supplies itself: it has no payload to fetch (task-d121).
///
/// Under task-d121's rule, `ruled`, a payload row at any phase supplies the
/// command too: the campaign fetches it, and the selection carries the
/// command with it. Otherwise a payload held only at a pre-acceptance
/// failed the selection as `HalfInitialized` while the rule's first
/// condition kept it off (protocol_sim row 21, five voters, seed 518).
/// The first set is what the rule's first condition reads: a
/// reporter's payload row under the facts named, at any phase.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(named),
    ensures
        btree_set_inv(&r.0),
        btree_set_inv(&r.1),
        all_supplied(copies(reports@.unref()), named@, r.0@),
))]
fn payloads(
    reports: &[&RecoveryReport],
    named: &BTreeMap<CommandId, Digest32>,
    ruled: bool,
) -> (BTreeSet<CommandId>, BTreeSet<CommandId>) {
    let mut reported: BTreeSet<CommandId> = BTreeSet::new();
    let mut supplied: BTreeSet<CommandId> = BTreeSet::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_none(reports@.unref(), 0);
        if reports@.unref().len() == 0 {
            assert(reports@.unref().take(0) =~= reports@.unref());
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            btree_map_inv(named),
            btree_set_inv(&reported),
            btree_set_inv(&supplied),
            all_supplied(copies(reports@.unref().take(iter.index())), named@, reported@),
            iter.index() == iter.seq().len() ==> all_supplied(copies(reports@.unref()), named@, reported@),
    ))]
    for r in reports {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = iter.index();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_none(reports@.unref(), at);
            lemma_read_report(reports@.unref(), at);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                0 <= at < reports@.unref().len(),
                reports@.unref()[at] == *r,
                iter.seq().unref() == r.entries@,
                btree_map_inv(named),
                btree_set_inv(&reported),
                btree_set_inv(&supplied),
                all_supplied(read_to(reports@.unref(), at, iter.index()), named@, reported@),
                iter.index() == iter.seq().len() ==> all_supplied(read_to(reports@.unref(), at, r.entries@.len() as int), named@, reported@),
        ))]
        for e in &r.entries {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_one(reports@.unref(), at, iter.index());
            }
            let other_facts = match named.get(&e.command) {
                Some(d) => e.admission != Some(*d),
                None => false,
            };
            if other_facts {
                continue;
            }
            if e.payload_present {
                reported.insert(e.command);
                if ruled || e.phase >= Phase::Accept {
                    supplied.insert(e.command);
                }
            } else if e.phase >= Phase::Accept && names_nothing(e.admission) {
                supplied.insert(e.command);
            }
        }
    }
    (reported, supplied)
}

/// The failure of a selection over `command`, accepted at the cut, whose
/// payload no reporter holds: the selection would order state nobody can
/// execute. The check is per command across the whole set rather than per
/// report, because a replica that holds a durable selection while its
/// payload transfer is still in flight reports the selection honestly, and
/// another reporter usually has the payload. Failing the campaign on
/// that one report would stop recovery exactly when it is needed;
/// omitting the entry would lose the selected command.
///
/// It names the reporter that holds the acceptance without its payload, not
/// merely the first that names the command: a campaign sets that
/// report aside and selects again. Named by a reporter that held the
/// command's payload at a pre-acceptance, the campaign set aside the
/// reports that could supply it, one by one, and never selected; a
/// leader that crashed between its Sync row and its payload rows held
/// the acceptance (protocol_sim row 21, five voters, seed 518).
#[cfg_attr(verus_keep_ghost, verus_spec(requires reports@.len() > 0))]
fn half_initialized(reports: &[RecoveryReport], command: &CommandId) -> RecoveryError {
    let mut named: Option<ReplicaId> = None;
    for r in reports {
        for e in &r.entries {
            if e.command != *command {
                continue;
            }
            if e.phase >= Phase::Accept && !e.payload_present {
                return RecoveryError::HalfInitialized {
                    replica: r.replica,
                    command: *command,
                };
            }
            if named.is_none() {
                named = Some(r.replica);
            }
        }
    }
    RecoveryError::HalfInitialized {
        replica: named.unwrap_or(reports[0].replica),
        command: *command,
    }
}

/// What the reports give a selection to carry, before what the candidate
/// executed and the possible fast decisions.
struct Selectable {
    /// The commands of the eligible copies.
    entries: BTreeMap<CommandId, SyncEntry>,
    /// The commands of the other copies.
    reproposed: BTreeSet<CommandId>,
    /// Entries whose path evidence is a below-source report's: an
    /// at-source copy's replaces it, since sequence numbers and paths are a
    /// ballot's own and only the source ballot's are the leader's order.
    from_below: BTreeSet<CommandId>,
}

/// The source rule ([`eligible`]).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Ok(taken) ==> {
            &&& btree_map_inv(&taken.entries)
            &&& btree_set_inv(&taken.reproposed)
            &&& btree_set_inv(&taken.from_below)
            &&& sourced(copies(reports@.unref()), source_ballot, taken.entries@, taken.reproposed@)
        },
))]
fn selectable(
    reports: &[&RecoveryReport],
    source_ballot: Ballot,
) -> Result<Selectable, RecoveryError> {
    let mut entries: BTreeMap<CommandId, SyncEntry> = BTreeMap::new();
    let mut reproposed: BTreeSet<CommandId> = BTreeSet::new();
    let mut from_below: BTreeSet<CommandId> = BTreeSet::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_read_none(reports@.unref(), 0);
        if reports@.unref().len() == 0 {
            assert(reports@.unref().take(0) =~= reports@.unref());
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            btree_map_inv(&entries),
            btree_set_inv(&reproposed),
            btree_set_inv(&from_below),
            sourced(copies(reports@.unref().take(iter.index())), source_ballot, entries@, reproposed@),
            iter.index() == iter.seq().len() ==> sourced(copies(reports@.unref()), source_ballot, entries@, reproposed@),
    ))]
    for r in reports {
        let at_source = r.committed_ballot == source_ballot;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = iter.index();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_none(reports@.unref(), at);
            lemma_read_report(reports@.unref(), at);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                0 <= at < reports@.unref().len(),
                reports@.unref()[at] == *r,
                iter.seq().unref() == r.entries@,
                btree_map_inv(&entries),
                btree_set_inv(&reproposed),
                btree_set_inv(&from_below),
                at_source == (r.committed_ballot == source_ballot),
                sourced(read_to(reports@.unref(), at, iter.index()), source_ballot, entries@, reproposed@),
                iter.index() == iter.seq().len() ==> sourced(read_to(reports@.unref(), at, r.entries@.len() as int), source_ballot, entries@, reproposed@),
        ))]
        for e in &r.entries {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_one(reports@.unref(), at, iter.index());
                lemma_sourced_next(
                    read_to(reports@.unref(), at, iter.index()),
                    (**r, *e),
                    source_ballot,
                    entries@,
                    reproposed@,
                );
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = entries@;
            }
            if !eligible(e, at_source) {
                reproposed.insert(e.command);
                continue;
            }
            let phase = if e.phase >= Phase::Commit {
                Phase::Commit
            } else {
                Phase::Accept
            };
            let Some(existing) = entries.get_mut(&e.command) else {
                if !at_source {
                    from_below.insert(e.command);
                }
                entries.insert(
                    e.command,
                    SyncEntry {
                        command: e.command,
                        phase,
                        deps: e.deps.clone(),
                        path: e.path,
                        paths: e.paths.clone(),
                        seqnum: e.seqnum,
                        admission: e.admission,
                    },
                );
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(entries@ == before.insert(e.command, entries@[e.command]));
                    assert(merged(source_ballot, before, (**r, *e), entries@[e.command]));
                }
                continue;
            };
            if !same_set(&existing.deps, &e.deps) {
                return Err(RecoveryError::IncompatibleAccepted {
                    command: e.command,
                    first: existing.deps.clone(),
                    second: e.deps.clone(),
                });
            }
            match (existing.admission, e.admission) {
                (Some(first), Some(second)) => {
                    if first != second {
                        return Err(RecoveryError::IncompatibleAdmission {
                            command: e.command,
                            first,
                            second,
                        });
                    }
                }
                (None, Some(named)) => existing.admission = Some(named),
                _ => {}
            }
            if phase > existing.phase {
                existing.phase = phase;
            }
            // The reporters of one source ballot adopted one
            // leader order, so their per-key digests agree; take
            // the most recently synchronized copy, which is a
            // maximum and therefore independent of report order.
            // An at-source copy outranks a below-source one.
            let existing_below = from_below.contains(&e.command);
            let replaces = match (at_source, existing_below) {
                (true, true) => true,
                (false, false) => false,
                _ => e.seqnum > existing.seqnum,
            };
            if at_source {
                from_below.remove(&e.command);
            }
            if replaces {
                existing.seqnum = e.seqnum;
                existing.paths = e.paths.clone();
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(entries@ =~= before.insert(e.command, entries@[e.command]));
                assert(merged(source_ballot, before, (**r, *e), entries@[e.command]));
            }
        }
    }
    Ok(Selectable {
        entries,
        reproposed,
        from_below,
    })
}

/// Adds to `entries` each command of `reproposed` that the candidate
/// executed: never re-propose what the candidate executed (task-d77).
///
/// A report leaves out what its replica executed and forgot, so a voter behind
/// can be the only reporter of a command the candidate executed long
/// ago, at PRE-ACCEPT or at an ACCEPT below the source; re-proposed,
/// the command was decided again, under the dependencies that voter
/// holds or the new leader gives it, and executed there in another
/// order than the candidate executed it in (protocol_sim row 9, three
/// voters, seeds 362, 550, 633 and 863, with peer acknowledgements
/// lost). The candidate's execution is its commit, under the facts it
/// executed with, so the Sync carries it at COMMIT under them, and
/// every later selection keeps it by the commit exception above. It is
/// a decision of an earlier ballot, as a below-source report's is, to
/// the possible-fast rule: the rule skips what the candidate decided,
/// and execution is one order at every voter, so what the candidate
/// executed precedes every command that rule keeps, at a fast-set
/// member that executed it and forgot it too (#169 review).
///
/// A nothing the selection carries is held against the candidate's own
/// executions (task-d121): one it executed under facts is a second
/// decision of one command, and the selection stops; one whose row it
/// has not read yet waits for the read, so no nothing is carried past
/// an execution the candidate hasn't read. Its execution of the
/// nothing itself passes, and so does one it keeps no row of, which
/// can't tell: the check is on the premises, not part of the argument.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(old(entries)),
        btree_set_inv(reproposed),
        btree_set_inv(old(from_below)),
    ensures
        r is Ok ==> {
            &&& btree_map_inv(final(entries))
            &&& btree_set_inv(final(from_below))
            &&& executions_carried(decided, old(entries)@, reproposed@, final(entries)@)
            &&& the_rest_not_executed(decided, reproposed@, final(entries)@, Seq::empty())
        },
))]
fn carry_executed(
    entries: &mut BTreeMap<CommandId, SyncEntry>,
    reproposed: &BTreeSet<CommandId>,
    from_below: &mut BTreeSet<CommandId>,
    decided: &impl CandidateDecisions,
) -> Result<(), RecoveryError> {
    let mut unread: Vec<CommandId> = Vec::new();
    for (command, entry) in entries.iter() {
        if !names_nothing(entry.admission) {
            continue;
        }
        match decided.executed(command) {
            ExecutedFacts::No | ExecutedFacts::WithoutRow => {}
            ExecutedFacts::Unread => unread.push(*command),
            ExecutedFacts::With(record) => {
                if let Some(facts) = record.facts() {
                    return Err(RecoveryError::IncompatibleAdmission {
                        command: *command,
                        first: NOTHING_ADMISSION,
                        second: facts,
                    });
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = entries@;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            before == old(entries)@,
            iter.seq().unref().to_set() == reproposed@,
            btree_map_inv(entries),
            btree_set_inv(from_below),
            executions_carried(decided, before, iter.seq().unref().take(iter.index()).to_set(), entries@),
            the_rest_not_executed(decided, iter.seq().unref().take(iter.index()).to_set(), entries@, unread@),
            iter.index() == iter.seq().len()
                ==> iter.seq().unref().take(iter.index()).to_set() == reproposed@,
    ))]
    for command in reproposed.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(iter.seq().unref(), iter.index());
        }
        if entries.contains_key(command) {
            continue;
        }
        match decided.executed(command) {
            ExecutedFacts::No => {}
            ExecutedFacts::Unread => unread.push(*command),
            ExecutedFacts::WithoutRow => {
                return Err(RecoveryError::ExecutedWithoutRow { command: *command });
            }
            ExecutedFacts::With(record) => {
                from_below.insert(*command);
                let seqnum = record.synced_seq.unwrap_or(0);
                entries.insert(
                    *command,
                    SyncEntry {
                        command: *command,
                        phase: Phase::Commit,
                        deps: record.deps,
                        path: record.path,
                        paths: record.paths,
                        seqnum,
                        admission: record.payload,
                    },
                );
            }
        }
    }
    if !unread.is_empty() {
        return Err(RecoveryError::ExecutedRowsUnread { commands: unread });
    }
    Ok(())
}

/// The commands of `from` that are no entry.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(from),
        btree_map_inv(entries),
    ensures
        btree_set_inv(&r),
        r@ == from@.difference(entries@.dom()),
))]
fn no_entries(
    from: &BTreeSet<CommandId>,
    entries: &BTreeMap<CommandId, SyncEntry>,
) -> BTreeSet<CommandId> {
    let mut left = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref().to_set() == from@,
            btree_map_inv(entries),
            btree_set_inv(&left),
            left@ == iter.seq().unref().take(iter.index()).to_set().difference(entries@.dom()),
            iter.index() == iter.seq().len()
                ==> iter.seq().unref().take(iter.index()).to_set() == from@,
    ))]
    for c in from.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(iter.seq().unref(), iter.index());
        }
        if !entries.contains_key(c) {
            left.insert(*c);
        }
    }
    left
}

/// The commands of both sets.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(a),
        btree_set_inv(b),
    ensures
        btree_set_inv(&r),
        r@ == a@.intersect(b@),
))]
fn both(a: &BTreeSet<CommandId>, b: &BTreeSet<CommandId>) -> BTreeSet<CommandId> {
    let mut of_both = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref().to_set() == a@,
            btree_set_inv(b),
            btree_set_inv(&of_both),
            of_both@ == iter.seq().unref().take(iter.index()).to_set().intersect(b@),
            iter.index() == iter.seq().len()
                ==> iter.seq().unref().take(iter.index()).to_set() == a@,
    ))]
    for c in a.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(iter.seq().unref(), iter.index());
        }
        if b.contains(c) {
            of_both.insert(*c);
        }
    }
    of_both
}

/// Every command an entry depends on, or with `committed`, an entry at
/// COMMIT.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(entries),
    ensures
        btree_set_inv(&r),
        forall|d: CommandId| #[trigger] r@.contains(d) <==> some_waits_on(entries@, committed, d),
))]
fn waited_on(entries: &BTreeMap<CommandId, SyncEntry>, committed: bool) -> BTreeSet<CommandId> {
    let mut waited_on = BTreeSet::new();
    let listed = entries.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(entries@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            listing(entries@, iter.seq()),
            btree_set_inv(&waited_on),
            waits(entries@, committed, names(iter.seq().take(iter.index())).to_set(), waited_on@),
            iter.index() == iter.seq().len()
                ==> waits(entries@, committed, entries@.dom(), waited_on@),
    ))]
    for (_, e) in listed {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost c = *iter.seq()[iter.index()].0;
            let ghost read = names(iter.seq().take(iter.index())).to_set();
            let ghost before = waited_on@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(entries@, iter.seq(), iter.index());
        }
        if committed && e.phase < Phase::Commit {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_waits_not(entries@, read, c, before);
            }
            continue;
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == e.deps@,
                btree_set_inv(&waited_on),
                waited_on@ == before.union(e.deps@.take(iter.index()).to_set()),
        ))]
        for d in &e.deps {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_next(e.deps@, iter.index());
                assert(before.union(e.deps@.take(iter.index() + 1).to_set())
                    =~= before.union(e.deps@.take(iter.index()).to_set()).insert(*d));
            }
            waited_on.insert(*d);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(e.deps@.take(e.deps@.len() as int) =~= e.deps@);
            lemma_waits_next(entries@, committed, read, c, before, waited_on@);
        }
    }
    waited_on
}

/// The commands some reporter holds a payload row of, under any facts.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        btree_set_inv(&r),
        forall|c: CommandId| !#[trigger] r@.contains(c) ==> unheld(copies(reports@), c),
))]
fn held_anywhere(reports: &[RecoveryReport]) -> BTreeSet<CommandId> {
    let mut held: BTreeSet<CommandId> = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            btree_set_inv(&held),
            forall|i: int, j: int| 0 <= i < iter.index() && 0 <= j < reports@[i].entries@.len()
                && (#[trigger] reports@[i].entries@[j]).payload_present
                ==> held@.contains(reports@[i].entries@[j].command),
    ))]
    for r in reports {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = iter.index();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == reports@[at].entries@,
                btree_set_inv(&held),
                forall|i: int, j: int| 0 <= i < at && 0 <= j < reports@[i].entries@.len()
                    && (#[trigger] reports@[i].entries@[j]).payload_present
                    ==> held@.contains(reports@[i].entries@[j].command),
                forall|j: int| 0 <= j < iter.index()
                    && (#[trigger] reports@[at].entries@[j]).payload_present
                    ==> held@.contains(reports@[at].entries@[j].command),
        ))]
        for e in &r.entries {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*e == reports@[at].entries@[iter.index()]);
            }
            if e.payload_present {
                held.insert(e.command);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_copies(reports@);
        assert forall|c: CommandId| !#[trigger] held@.contains(c) implies unheld(
            copies(reports@),
            c,
        ) by {
            assert forall|copy: Copy| #[trigger]
                copies(reports@).contains(copy) && copy.1.command == c
                    implies !copy.1.payload_present by {
                assert(reported(reports@, copy));
                let i = choose|i: int| 0 <= i < reports@.len() && reports@[i] == copy.0;
                let j = choose|j: int| 0 <= j < copy.0.entries@.len() && copy.0.entries@[j] == copy.1;
                assert(reports@[i].entries@[j] == copy.1);
            }
        }
    }
    held
}

/// [`select_ruled`], adding to `counts` (task-d108, task-d119), and
/// deciding a nothing only with `fire` (task-d121): the campaign sets it
/// once task-d120's wait has passed, and it counts only where `rules`
/// turns the rule on.
#[expect(
    clippy::too_many_arguments,
    reason = "the selection's inputs, when it may decide, and what it counts"
)]
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
        forall|b: &Ballot| #[trigger] source_configuration.requires((b,)),
    ensures
        r matches Ok(decision) ==> selected(decided, config@, reports@, decision),
))]
pub(crate) fn select_counted(
    config: &BallotConfiguration,
    reports: &[RecoveryReport],
    supplied: impl Fn(&CommandId, Option<Digest32>) -> bool,
    source_configuration: impl Fn(&Ballot) -> Option<BallotConfiguration>,
    decided: &impl CandidateDecisions,
    rules: SelectionRules,
    fire: bool,
    counts: &impl Checks,
) -> Result<SyncDecision, RecoveryError> {
    // Behind the feature: the move and narrowing of the
    // `HalfInitialized` check, and a payload row at any phase supplying a
    // command. Deciding a nothing needs `fire` as well.
    let ruled = rules.ruled();
    let fire = fire && ruled;
    let undecided_before = counts.undecided();
    check_reports(config, reports)?;
    let source = source_ballot(reports)?;
    let sorted = by_replica(reports);
    let (accepted, named) = accepted_and_named(&sorted, source)?;
    let (reported_payload, mut with_payload) = payloads(&sorted, &named, ruled);
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            btree_set_inv(&with_payload),
            btree_map_inv(&named),
            forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
    ))]
    for c in accepted.iter() {
        if !with_payload.contains(c) && supplied(c, named.get(c).copied()) {
            with_payload.insert(*c);
        }
    }
    // Under task-d121's rule the check moves after the possible-fast rule
    // and the rule, and fails only on what the selection carries (below).
    if !ruled {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                btree_set_inv(&with_payload),
                iter.seq().unref().to_set() == accepted@,
                iter.seq().no_duplicates(),
                accepted@.len() > 0 ==> reports@.len() > 0,
        ))]
        for command in accepted.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref()[iter.index()] == *command);
                assert(accepted@.contains(*command));
            }
            if !with_payload.contains(command) {
                return Err(half_initialized(reports, command));
            }
        }
    }
    if reports.len() < config.slow_size() {
        return Err(RecoveryError::InsufficientReports {
            have: reports.len(),
            need: config.slow_size(),
        });
    }
    // At least one report is a slow quorum's least, so there is a source.
    let Some(source_ballot) = source else {
        return Err(RecoveryError::InsufficientReports {
            have: reports.len(),
            need: config.slow_size(),
        });
    };
    let Selectable {
        mut entries,
        reproposed,
        mut from_below,
    } = selectable(&sorted, source_ballot)?;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost read = copies(sorted@.unref());
        let ghost first = entries@;
        let ghost asked = reproposed@;
    }
    carry_executed(&mut entries, &reproposed, &mut from_below, decided)?;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost carried = entries@;
    }
    let source_config = match source_configuration(&source_ballot) {
        Some(c)
            if c.ballot() == source_ballot
                && c.epoch() == config.epoch()
                && c.voters() == config.voters() =>
        {
            Some(c)
        }
        _ => None,
    };
    if let Some(fast) = fast_candidates(
        config,
        source_ballot,
        source_config,
        reports,
        &entries,
        decided,
        counts,
    ) {
        let kept = counts.possible_fast(reports, &entries, &from_below, decided, &fast);
        adopt(&mut entries, &fast.candidates, &kept);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_taken(
                decided, reports@, read, source_ballot, named@, reported_payload@, first, asked,
                carried, fast.candidates@, entries@,
            );
        }
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_taken(
                decided, reports@, read, source_ballot, named@, reported_payload@, first, asked,
                carried, Map::empty(), entries@,
            );
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = entries@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_no_nothings(decided, copies(reports@), before);
    }
    let mut reproposed = no_entries(&reproposed, &entries);
    // Nor, under `rules.leave_out_unheld`, a command no reporter holds a
    // payload row for, the candidate's own report among them, and no
    // selected entry waits on (task-d90, point 4). Every vote rests on a payload row durable at the voter, so a
    // slow decision of it would be an acceptance in some report and a
    // fast one a pre-acceptance with its payload at a reporting member of
    // the fast quorum: it was never decided, and is left out as a command
    // no reporter held is. Re-proposed, the candidate waited for a
    // payload no voter it asks has, and never bound: a voter's
    // pre-acceptance whose payload batch failed, its record durable from
    // a later batch without the payload row (protocol_sim row 21, five
    // voters, seed 2). A candidate holding its record without the
    // payload is no supplier: re-proposed, its own vote rested on no
    // payload row (row 21, three voters, seed 4). One an entry was
    // decided after is still re-proposed, for the entry to execute after
    // it (task-d33).
    if rules.leave_out_unheld {
        let mut needed = held_anywhere(reports);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost held = needed@;
        }
        let waited_on = waited_on(&entries, false);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                btree_set_inv(&needed),
                held.subset_of(needed@),
        ))]
        for d in waited_on.iter() {
            needed.insert(*d);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|copy: Copy| #[trigger] copies(reports@).contains(copy)
                && copy.1.payload_present implies needed@.contains(copy.1.command) by {
                if !held.contains(copy.1.command) {
                    assert(unheld(copies(reports@), copy.1.command));
                }
            }
        }
        reproposed = both(&reproposed, &needed);
    }
    let mut nothing: BTreeSet<CommandId> = BTreeSet::new();
    if fire {
        counts.no_payload_lost(&entries, &reported_payload, &supplied, decided);
        decide_nothing(
            &mut entries,
            &mut reproposed,
            &mut nothing,
            reports,
            &reported_payload,
            &supplied,
            decided,
            counts.undecided() > undecided_before,
            counts,
        )?;
    }
    let reproposed = within_bound(&entries, reproposed, MAX_REPORT_ENTRIES);
    let nothing = both(&nothing, &reproposed);
    if ruled {
        // What the selection carries without a payload anywhere: an entry
        // under facts, or a re-proposal not decided as nothing. An
        // acceptance the selection re-proposes and leaves out is no
        // reason to wait.
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                btree_set_inv(&with_payload),
                btree_set_inv(&reproposed),
                btree_set_inv(&nothing),
                btree_map_inv(&entries),
                reports@.len() > 0,
        ))]
        for command in accepted.iter() {
            let carried = match entries.get(command) {
                Some(e) => !names_nothing(e.admission),
                None => reproposed.contains(command) && !nothing.contains(command),
            };
            if carried && !with_payload.contains(command) {
                return Err(half_initialized(reports, command));
            }
        }
    }
    let decision = SyncDecision {
        ballot: config.ballot(),
        source_ballot,
        entries,
        reproposed,
        counted: BTreeMap::new(),
        nothing,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(selects(decided, reports@, before, decision));
    }
    Ok(decision)
}

/// task-d121's rule (design Section 4.9): decide as nothing each command
/// `D` the selection must carry whose payload no report holds, where
/// `D` is
/// - an entry under facts below COMMIT whose payload no reporter holds
///   under those facts at any phase (the payload shape): its admission is
///   replaced with the marker, and its dependencies, paths and sequence
///   number are kept, so every ordering decision is the one the selection
///   makes with `D`'s payload supplied;
/// - a re-proposal an entry waits on, whose payload no reporter holds
///   under any facts (the re-proposal shape), put in `nothing`;
/// - a dependency of an entry that no report holds at all (the `Behind`
///   shape), added to the re-proposals and to `nothing`.
///
/// Conditions 1 and 2 are those: no reporter's payload row under the
/// facts named, and no copy at COMMIT or executed, since an entry with
/// one is selected at COMMIT. Condition 3 is the candidate's: it neither
/// committed `D`, nor executed it, nor holds its payload under those
/// facts ([`CandidateDecisions::holds_payload`]), nor can supply it under
/// them by the selector's `supplied`, the evidence the payload check
/// before the rule reads (#335 review). An execution whose row it hasn't
/// read is waited for ([`RecoveryError::ExecutedRowsUnread`]).
/// Condition 4, task-d120's wait, is the campaign's: it is why this runs
/// at all. Condition 5: where the order check counted a drop in
/// `unreported_undecided`, `dropped`, no fast decision behind `D` can be
/// ruled out, and the selection is left as it is without the rule.
#[expect(
    clippy::too_many_arguments,
    reason = "the selection's state the rule rewrites, and what it reads"
)]
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(old(entries)),
        btree_set_inv(old(reproposed)),
        btree_set_inv(old(nothing)),
        btree_set_inv(reported_payload),
        old(nothing)@ == Set::<CommandId>::empty(),
        forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
        forall|c: CommandId| #[trigger] old(entries)@.contains_key(c) ==> old(entries)@[c].command == c,
        forall|c: CommandId| #[trigger] old(entries)@.contains_key(c) && !reported_payload@.contains(c)
            ==> no_payload(copies(reports@), old(entries)@[c]),
        may_repropose(decided, copies(reports@), old(entries)@, old(reproposed)@, Set::empty()),
        held_are_placed(copies(reports@), old(entries)@, old(reproposed)@),
    ensures
        btree_map_inv(final(entries)),
        btree_set_inv(final(reproposed)),
        btree_set_inv(final(nothing)),
        r is Ok ==> {
            &&& some_nothings(decided, copies(reports@), old(entries)@, final(entries)@)
            &&& may_repropose(
                decided, copies(reports@), final(entries)@, final(reproposed)@, final(nothing)@)
        },
))]
fn decide_nothing(
    entries: &mut BTreeMap<CommandId, SyncEntry>,
    reproposed: &mut BTreeSet<CommandId>,
    nothing: &mut BTreeSet<CommandId>,
    reports: &[RecoveryReport],
    reported_payload: &BTreeSet<CommandId>,
    supplied: &impl Fn(&CommandId, Option<Digest32>) -> bool,
    decided: &impl CandidateDecisions,
    dropped: bool,
    counts: &impl Checks,
) -> Result<(), RecoveryError> {
    // Re-proposals and dependencies have no copy to name facts from, so a
    // payload row under any facts holds them.
    let held_anywhere = held_anywhere(reports);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost read = copies(reports@);
        let ghost before = entries@;
        let ghost asked = reproposed@;
    }
    let mut unread: Vec<CommandId> = Vec::new();
    let mut as_entries: Vec<CommandId> = Vec::new();
    let listed = entries.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(entries@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            before == entries@,
            read == copies(reports@),
            listing(entries@, iter.seq()),
            btree_set_inv(reported_payload),
            forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
            forall|c: CommandId| #[trigger] before.contains_key(c) ==> before[c].command == c,
            forall|c: CommandId| #[trigger] before.contains_key(c) && !reported_payload@.contains(c)
                ==> no_payload(read, before[c]),
            forall|c: CommandId| #[trigger] as_entries@.contains(c) ==> before.contains_key(c)
                && may_be_nothing(decided, read, before[c], as_nothing(before[c])),
    ))]
    for (c, e) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(entries@, iter.seq(), iter.index());
        }
        if e.phase < Phase::Commit
            && !names_nothing(e.admission)
            && !reported_payload.contains(c)
            && free(c, e.admission, supplied, decided, &mut unread)
        {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_push_contains(as_entries@, *c);
            }
            as_entries.push(*c);
        }
    }
    let waited_on_at_all = waited_on(entries, false);
    // A dependency of an entry at COMMIT was decided with it: it is never
    // decided as nothing, and a selection that can't carry it is refused
    // as `Behind` (`Follower::selection_gap`, task-d125).
    let committed_deps = waited_on(entries, true);
    let mut as_reproposals: Vec<CommandId> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            before == entries@,
            asked == reproposed@,
            read == copies(reports@),
            forall|c: CommandId| !#[trigger] held_anywhere@.contains(c) ==> unheld(read, c),
            iter.seq().unref().to_set() == reproposed@,
            btree_set_inv(&waited_on_at_all),
            btree_set_inv(&held_anywhere),
            btree_set_inv(&committed_deps),
            forall|d: CommandId| #[trigger] committed_deps@.contains(d) <==> some_waits_on(before, true, d),
            forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
            forall|c: CommandId| #[trigger] as_reproposals@.contains(c) ==> asked.contains(c)
                && may_be_no_entry(decided, read, before, c),
    ))]
    for c in reproposed.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(iter.seq().unref()[iter.index()] == *c);
            assert(reproposed@.contains(*c));
            lemma_push_contains(as_reproposals@, *c);
        }
        if waited_on_at_all.contains(c)
            && !held_anywhere.contains(c)
            && !committed_deps.contains(c)
            && free(c, None, supplied, decided, &mut unread)
        {
            as_reproposals.push(*c);
        }
    }
    let mut gaps: Vec<CommandId> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            before == entries@,
            asked == reproposed@,
            held_are_placed(read, before, asked),
            btree_map_inv(entries),
            btree_set_inv(reproposed),
            btree_set_inv(&committed_deps),
            forall|d: CommandId| #[trigger] committed_deps@.contains(d) <==> some_waits_on(before, true, d),
            forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
            forall|c: CommandId| #[trigger] gaps@.contains(c) ==> !before.contains_key(c)
                && may_be_no_entry(decided, read, before, c),
    ))]
    for d in waited_on_at_all.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_push_contains(gaps@, *d);
            // A payload that a report held would have placed it.
            assert(!before.contains_key(*d) && !asked.contains(*d) ==> unheld(read, *d));
        }
        if !entries.contains_key(d)
            && !reproposed.contains(d)
            && !committed_deps.contains(d)
            && free(d, None, supplied, decided, &mut unread)
        {
            gaps.push(*d);
        }
    }
    let found = !as_entries.is_empty() || !as_reproposals.is_empty() || !gaps.is_empty();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_no_nothings(decided, read, before);
    }
    if found && dropped {
        counts.kept();
        return Ok(());
    }
    if !unread.is_empty() {
        return Err(RecoveryError::ExecutedRowsUnread { commands: unread });
    }
    // A gap re-proposed orders the entries that wait on it after it, and
    // the order check never saw it (#335 review, A2): it labels what each
    // entry waits on from the commands reports hold. Where two
    // conflicting entries would then wait last on the same gap with no
    // path between them, `Leader::from_recovered` proposes them beside
    // each other, unordered. With the gap held undecided, the order check
    // drops the candidate of such a pair; with it unreported, that drop
    // is behind a command no report holds, which condition 5 keeps the
    // rule off for. So the rule is kept off here too, as for a drop.
    if found && counts.unordered(entries, reproposed, &gaps) {
        counts.kept();
        return Ok(());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            btree_map_inv(entries),
            iter.seq().unref() == as_entries@,
            some_nothings(decided, read, before, entries@),
            forall|c: CommandId| #[trigger] as_entries@.contains(c) ==> before.contains_key(c)
                && may_be_nothing(decided, read, before[c], as_nothing(before[c])),
    ))]
    for c in &as_entries {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost now = entries@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(as_entries@.contains(*c));
        }
        if let Some(e) = entries.get_mut(c) {
            e.admission = Some(NOTHING_ADMISSION);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before.contains_key(*c));
            assert(now.contains_key(*c));
            assert(entries@ =~= now.insert(*c, as_nothing(before[*c])));
            assert(entries@.dom() =~= before.dom());
            assert forall|x: CommandId| #[trigger] entries@.contains_key(x)
                implies may_be_nothing(decided, read, before[x], entries@[x]) by {
                assert(now.contains_key(x));
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_still_waited_on(decided, read, before, entries@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == as_reproposals@,
            btree_set_inv(nothing),
            forall|c: CommandId| #[trigger] as_reproposals@.contains(c) ==> asked.contains(c)
                && may_be_no_entry(decided, read, before, c),
            forall|c: CommandId| #[trigger] nothing@.contains(c) ==> asked.contains(c)
                && may_be_no_entry(decided, read, before, c),
    ))]
    for c in &as_reproposals {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(as_reproposals@.contains(*c));
        }
        nothing.insert(*c);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == gaps@,
            btree_set_inv(nothing),
            btree_set_inv(reproposed),
            may_repropose(decided, read, before, asked, Set::empty()),
            forall|c: CommandId| #[trigger] gaps@.contains(c) ==> !before.contains_key(c)
                && may_be_no_entry(decided, read, before, c),
            may_repropose(decided, read, before, reproposed@, nothing@),
    ))]
    for c in &gaps {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(gaps@.contains(*c));
        }
        reproposed.insert(*c);
        nothing.insert(*c);
    }
    counts.nothings(as_entries.len(), as_reproposals.len(), gaps.len());
    Ok(())
}

/// Condition 3 of [`decide_nothing`]: the candidate neither decided
/// `command` nor can supply it under `facts`. One it executed whose row it
/// hasn't read goes in `unread`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        forall|c: &CommandId, f: Option<Digest32>| #[trigger] supplied.requires((c, f)),
    ensures
        r ==> unknown_to(decided, *command, facts),
))]
fn free(
    command: &CommandId,
    facts: Option<Digest32>,
    supplied: &impl Fn(&CommandId, Option<Digest32>) -> bool,
    decided: &impl CandidateDecisions,
    unread: &mut Vec<CommandId>,
) -> bool {
    if decided.decided(command) || decided.holds_payload(command, facts) || supplied(command, facts)
    {
        return false;
    }
    match decided.executed(command) {
        ExecutedFacts::No => true,
        ExecutedFacts::Unread => {
            unread.push(*command);
            false
        }
        ExecutedFacts::With(_) | ExecutedFacts::WithoutRow => false,
    }
}

/// The tripwire before the rule (task-d121): a decision under facts with
/// no payload at any reporter breaks the premise the rule rests on (a
/// deciding quorum meets the reports' and holds the payload, point 4).
/// The rule leaves such an entry (condition 2), and the campaign keeps
/// today's wait. Apart from [`decide_nothing`], so that a test of the
/// condition reaches it in a debug build (#335 review).
#[cfg(debug_assertions)]
fn decided_without_a_payload(
    entries: &BTreeMap<CommandId, SyncEntry>,
    reported_payload: &BTreeSet<CommandId>,
    supplied: &impl Fn(&CommandId, Option<Digest32>) -> bool,
    decided: &impl CandidateDecisions,
) {
    for e in entries.values() {
        debug_assert!(
            e.phase < Phase::Commit
                || e.admission.as_ref().is_none_or(is_nothing)
                || reported_payload.contains(&e.command)
                || decided.decided(&e.command)
                || decided.holds_payload(&e.command, e.admission)
                || supplied(&e.command, e.admission)
                || !matches!(decided.executed(&e.command), ExecutedFacts::No),
            "decided under facts with no payload at any reporter: {:?}",
            e.command
        );
    }
}

/// Whether re-proposing `gaps` as well as `reproposed` leaves two
/// conflicting entries waiting last on the same gap, with no path between
/// them through the entries' dependencies (#335 review, A2).
///
/// `Leader::from_recovered` proposes each entry right after the last
/// re-proposal, in identity order, it waits on through the entries it
/// names, with its own dependencies: two entries waiting last on one
/// re-proposal are proposed beside each other. An entry whose last is a
/// re-proposal already in `reproposed` waits last on it with the gaps
/// added too, unless a later gap is reached, so only the entries waiting
/// last on a gap can make a pair the order check didn't judge.
fn unordered_after(
    entries: &BTreeMap<CommandId, SyncEntry>,
    reproposed: &BTreeSet<CommandId>,
    gaps: &[CommandId],
    counts: &SelectionCounts,
) -> bool {
    if gaps.is_empty() {
        return false;
    }
    let work = &counts.work;
    let tick = || work.set(work.get().saturating_add(1));
    // The entries by position, and the dependencies among them.
    let ids: Vec<CommandId> = entries.keys().copied().collect();
    let deps: Vec<Vec<usize>> = entries
        .values()
        .map(|e| {
            e.deps
                .iter()
                .filter_map(|d| {
                    tick();
                    ids.binary_search(d).ok()
                })
                .collect()
        })
        .collect();
    let mut dependents: Vec<Vec<usize>> = alloc::vec![Vec::new(); ids.len()];
    for (u, ds) in deps.iter().enumerate() {
        for d in ds {
            dependents[*d].push(u);
        }
    }
    // Each entry's last re-proposal, labelled from the last one down by
    // walking the entries that wait on it, as the order check labels: an
    // entry labelled already waits on one at least as late, and so does
    // every entry that waits on it.
    let waited: BTreeSet<CommandId> = reproposed.iter().chain(gaps).copied().collect();
    let mut waiting: BTreeMap<CommandId, Vec<usize>> = BTreeMap::new();
    for (u, e) in entries.values().enumerate() {
        for d in &e.deps {
            if waited.contains(d) {
                waiting.entry(*d).or_default().push(u);
            }
        }
    }
    let mut last: Vec<Option<CommandId>> = alloc::vec![None; ids.len()];
    for (r, waiters) in waiting.iter().rev() {
        let mut stack = waiters.clone();
        while let Some(u) = stack.pop() {
            tick();
            if last[u].is_some() {
                continue;
            }
            last[u] = Some(*r);
            stack.extend(dependents[u].iter().filter(|w| last[**w].is_none()));
        }
    }
    let gaps: BTreeSet<&CommandId> = gaps.iter().collect();
    // The entries waiting last on a gap, by gap and key.
    let mut beside: BTreeMap<(CommandId, &Vec<u8>), Vec<usize>> = BTreeMap::new();
    for (u, e) in entries.values().enumerate() {
        if let Some(gap) = last[u].filter(|l| gaps.contains(l)) {
            for (k, _) in &e.paths {
                tick();
                beside.entry((gap, k)).or_default().push(u);
            }
        }
    }
    if beside.values().all(|on| on.len() < 2) {
        return false;
    }
    // The entries' strongly connected components, numbered so that a
    // dependency's is never above its dependent's (Tarjan's order).
    let component = components(&deps, &tick);
    // The entries on one key waiting last on one gap are ordered when
    // they form a chain: sorted by component, each reaches the one before
    // it. Two in one component reach each other. Two that don't fail
    // already as a pair: the earlier reaches no component above its own.
    // A walk from the later stays among the components between the two,
    // since none below the earlier's reaches it, so a chain of entries
    // one after another costs a step each, not a walk of the graph per
    // pair (#335 review).
    let mut seen: Vec<usize> = alloc::vec![usize::MAX; ids.len()];
    let mut walk = 0usize;
    for on in beside.values_mut().filter(|on| on.len() > 1) {
        on.sort_by_key(|u| (component[*u], *u));
        for pair in on.windows(2) {
            let (earlier, later) = (pair[0], pair[1]);
            if component[earlier] == component[later] {
                continue;
            }
            walk += 1;
            let floor = component[earlier];
            let mut stack = alloc::vec![later];
            let mut reached = false;
            while let Some(u) = stack.pop() {
                tick();
                if u == earlier {
                    reached = true;
                    break;
                }
                if seen[u] == walk {
                    continue;
                }
                seen[u] = walk;
                stack.extend(
                    deps[u]
                        .iter()
                        .filter(|d| component[**d] >= floor && seen[**d] != walk),
                );
            }
            if !reached {
                return true;
            }
        }
    }
    false
}

/// The strongly connected components of the graph whose edges `deps`
/// lists, by node: Tarjan's, iterative, numbering each component once
/// every one it reaches is numbered, so a node's dependencies are in
/// components numbered no higher than its own.
fn components(deps: &[Vec<usize>], tick: &impl Fn()) -> Vec<usize> {
    let n = deps.len();
    let unseen = usize::MAX;
    let (mut number, mut low) = (alloc::vec![unseen; n], alloc::vec![0usize; n]);
    let mut component = alloc::vec![unseen; n];
    let mut on_stack = alloc::vec![false; n];
    let mut stack: Vec<usize> = Vec::new();
    let (mut next, mut numbered) = (0usize, 0usize);
    for root in 0..n {
        if number[root] != unseen {
            continue;
        }
        number[root] = next;
        low[root] = next;
        next += 1;
        stack.push(root);
        on_stack[root] = true;
        let mut calls: Vec<(usize, usize)> = alloc::vec![(root, 0)];
        while let Some(top) = calls.last_mut() {
            let v = top.0;
            if let Some(&w) = deps[v].get(top.1) {
                top.1 += 1;
                tick();
                if number[w] == unseen {
                    number[w] = next;
                    low[w] = next;
                    next += 1;
                    stack.push(w);
                    on_stack[w] = true;
                    calls.push((w, 0));
                } else if on_stack[w] {
                    low[v] = low[v].min(number[w]);
                }
                continue;
            }
            calls.pop();
            if let Some(&(parent, _)) = calls.last() {
                low[parent] = low[parent].min(low[v]);
            }
            if low[v] == number[v] {
                while let Some(w) = stack.pop() {
                    on_stack[w] = false;
                    component[w] = numbered;
                    if w == v {
                        break;
                    }
                }
                numbered += 1;
            }
        }
    }
    component
}

/// The re-proposals a Sync carries (task-d24, from the review of
/// task-d20): every kept entry, then re-proposals until the Sync holds
/// `limit` commands, so a voter that installs it and takes its
/// re-proposals reports no more than a campaign accepts.
///
/// A re-proposal a kept entry depends on goes first, whatever its place:
/// the new leader re-proposes such an entry right after it, and left out
/// the entry would wait for a proposal nobody makes. The rest follow in
/// identity order (the order of the re-proposed set), which is
/// deterministic, not the order the leader proposes them in. What does
/// not fit was
/// decided nowhere, as every re-proposal was not: the installers release
/// it, as they release any record the Sync neither selects nor
/// re-proposes, and the collector offers it again.
///
/// Kept entries are never cut, since one may be decided, so a selection
/// whose kept entries alone pass `limit` carries them all; the notes
/// argue they stay within twice the table.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(entries),
        btree_set_inv(&reproposed),
    ensures
        btree_set_inv(&r),
        r@.subset_of(reproposed@),
        forall|c: CommandId| #[trigger]
            reproposed@.contains(c) && some_waits_on(entries@, false, c) ==> r@.contains(c),
))]
fn within_bound(
    entries: &BTreeMap<CommandId, SyncEntry>,
    reproposed: BTreeSet<CommandId>,
    limit: usize,
) -> BTreeSet<CommandId> {
    if entries.len().saturating_add(reproposed.len()) <= limit {
        return reproposed;
    }
    let waited_on = waited_on(entries, false);
    let mut kept = both(&reproposed, &waited_on);
    let mut room = limit.saturating_sub(entries.len().saturating_add(kept.len()));
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref().to_set() == reproposed@,
            btree_set_inv(&kept),
            kept@.subset_of(reproposed@),
            forall|c: CommandId| #[trigger]
                reproposed@.contains(c) && some_waits_on(entries@, false, c) ==> kept@.contains(c),
    ))]
    for c in reproposed.iter() {
        if room == 0 {
            break;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(iter.seq().unref()[iter.index()] == *c);
            assert(reproposed@.contains(*c));
        }
        if kept.insert(*c) {
            room -= 1;
        }
    }
    kept
}

/// What the reports hold of the fast path at the source ballot.
pub(crate) struct FastCandidates<'a> {
    /// The reports of the source ballot's fast set at that ballot, by
    /// index.
    pub(crate) reporters: Vec<usize>,
    /// Each report's records by command, the first a report lists of each
    /// winning, as a scan for it would find (task-d108). Every check
    /// asks a member's record of a command; scanned for, one selection over
    /// three reports of 2,000 commits took over a second.
    pub(crate) by_report: Vec<BTreeMap<CommandId, &'a ReportEntry>>,
    /// The commands pre-accepted alike (the same path, dependencies and
    /// admission) by enough of `reporters`, and not already adopted; each
    /// with the first of those members, whose records the order checks
    /// read. Under C2 that member is the first reporting member of the fast
    /// set.
    pub(crate) candidates: BTreeMap<CommandId, (&'a ReportEntry, usize)>,
}

/// A report's records by command, the first it lists of each.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures btree_map_inv(&r)))]
#[expect(clippy::map_entry, reason = "vstd has no contract for a map's `entry`")]
fn first_records<'a>(
    report: &'a RecoveryReport,
    counts: &impl Checks,
) -> BTreeMap<CommandId, &'a ReportEntry> {
    let mut by_command: BTreeMap<CommandId, &'a ReportEntry> = BTreeMap::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant btree_map_inv(&by_command)))]
    for e in &report.entries {
        counts.step();
        if !by_command.contains_key(&e.command) {
            by_command.insert(e.command, e);
        }
    }
    by_command
}

/// How many reporting members must hold a pre-acceptance alike for a
/// fast quorum to have decided it. C2 has one fast set, and every
/// reporting member of it is in it: all of them, `reporting`. C1 decides
/// with any `fast_size` voters that include the leader (task-d31, Codex
/// review on #127): the voters that did not report may all have been in it,
/// so the reporting members that agree need only make up the rest,
/// and a reporting member that holds nothing may have been outside
/// it. Two different pre-acceptances cannot both reach that count,
/// since two fast quorums and a majority of reports intersect.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures reporting > 0 ==> r > 0))]
fn needed_alike(source_config: &BallotConfiguration, reports: usize, reporting: usize) -> usize {
    if source_config.class() != FastQuorumClass::C1 {
        return reporting;
    }
    let unreported = source_config.voter_count().saturating_sub(reports);
    let needed = source_config.fast_size().saturating_sub(unreported);
    if needed == 0 { 1 } else { needed }
}

/// Whether `e` can be the pre-acceptance a fast quorum decided: it has its
/// payload, and a path of this ballot. A record a Sync demoted was
/// pre-accepted in an earlier ballot: no evidence of a fast decision in
/// this one (task-d11).
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == votes_fast(*e)))]
fn fast_evidence(e: &ReportEntry) -> bool {
    e.phase == Phase::PreAccept && e.payload_present && e.path != crate::graph::demoted_path()
}

/// Whether two members' pre-acceptances count together. A fast decision
/// counted one digest (task-d14): members holding the command under
/// different facts never decided it together.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == votes_alike(*e, *other)))]
fn alike(e: &ReportEntry, other: &ReportEntry) -> bool {
    other.phase == Phase::PreAccept
        && other.path == e.path
        && same_set(&other.deps, &e.deps)
        && other.payload_present
        && other.admission == e.admission
}

/// The commands that may have been learned fast under the source ballot
/// (module documentation), before the order checks
/// ([`possible_fast_decisions`]). `entries` already holds the ACCEPT and
/// COMMIT state of the source reports. `None` if no member of the source's
/// fast set reported at that ballot.
///
/// The fast set is the one of `source_config`, the source ballot's own
/// configuration, where the candidate knows it (task-d31), else of the
/// default rule every production path builds.
///
/// Nor is a command the candidate decided itself one: it was decided with
/// the dependencies the candidate committed it with, and a member behind can
/// still hold a pre-acceptance of it under others (protocol_sim row 10,
/// three voters, seed 884, without catch-up). The candidate holds one it has
/// not retired in its own report, so this is one it executed and forgot.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(entries),
    ensures
        r matches Some(fast) ==> {
            &&& btree_map_inv(&fast.candidates)
            &&& forall|c: CommandId| #[trigger] fast.candidates@.contains_key(c) ==> is_candidate(
                decided, reports@, source_ballot, entries@, c, *fast.candidates@[c].0)
        },
))]
fn fast_candidates<'a>(
    config: &BallotConfiguration,
    source_ballot: Ballot,
    source_config: Option<BallotConfiguration>,
    reports: &'a [RecoveryReport],
    entries: &BTreeMap<CommandId, SyncEntry>,
    decided: &impl CandidateDecisions,
    counts: &impl Checks,
) -> Option<FastCandidates<'a>> {
    let source_config = match source_config {
        Some(source_config) => source_config,
        None => {
            match BallotConfiguration::c2_default(
                config.epoch(),
                source_ballot,
                config.voters().clone(),
            ) {
                Ok(source_config) => source_config,
                Err(_) => return None,
            }
        }
    };
    let mut reporters: Vec<usize> = Vec::new();
    // The source leader's place among them.
    let mut leader_at: Option<usize> = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().len() == reports@.len(),
            forall|k: int| 0 <= k < reports@.len()
                ==> #[trigger] iter.seq()[k] == (k as usize, &reports@[k]),
            forall|j: int| 0 <= j < reporters@.len()
                ==> reports_at(reports@, source_ballot, #[trigger] reporters@[j]),
    ))]
    for (i, r) in reports.iter().enumerate() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(iter.seq()[iter.index()] == (i, r));
        }
        if r.committed_ballot == source_ballot && source_config.fast_set().contains(&r.replica) {
            if r.replica == source_ballot.leader {
                leader_at = Some(reporters.len());
            }
            reporters.push(i);
        }
    }
    if reporters.is_empty() {
        return None;
    }
    let mut by_report: Vec<BTreeMap<CommandId, &'a ReportEntry>> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().len() == reports@.len(),
            by_report@.len() == iter.index(),
            forall|i: int| #![trigger by_report@[i]]
                0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
    ))]
    for r in reports {
        by_report.push(first_records(r, counts));
    }
    let c1 = source_config.class() == FastQuorumClass::C1;
    let needed = needed_alike(&source_config, reports.len(), reporters.len());
    let mut candidates: BTreeMap<CommandId, (&'a ReportEntry, usize)> = BTreeMap::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().len() == reporters@.len(),
            forall|k: int| 0 <= k < reporters@.len()
                ==> #[trigger] iter.seq()[k] == (k as usize, &reporters@[k]),
            needed > 0,
            by_report@.len() == reports@.len(),
            btree_map_inv(entries),
            btree_map_inv(&candidates),
            forall|j: int| 0 <= j < reporters@.len()
                ==> reports_at(reports@, source_ballot, #[trigger] reporters@[j]),
            forall|i: int| #![trigger by_report@[i]]
                0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
            forall|c: CommandId| #[trigger] candidates@.contains_key(c) ==> is_candidate(
                decided, reports@, source_ballot, entries@, c, *candidates@[c].0),
    ))]
    for (index, reporter) in reporters.iter().enumerate() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(iter.seq()[iter.index()] == (index, reporter));
            assert(reports_at(reports@, source_ballot, reporters@[iter.index()]));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == reports@[*reporter as int].entries@,
                reports_at(reports@, source_ballot, *reporter),
                needed > 0,
                by_report@.len() == reports@.len(),
                btree_map_inv(entries),
                btree_map_inv(&candidates),
                forall|j: int| 0 <= j < reporters@.len()
                    ==> reports_at(reports@, source_ballot, #[trigger] reporters@[j]),
                forall|i: int| #![trigger by_report@[i]]
                    0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
                forall|c: CommandId| #[trigger] candidates@.contains_key(c) ==> is_candidate(
                    decided, reports@, source_ballot, entries@, c, *candidates@[c].0),
        ))]
        for e in &reports[*reporter].entries {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(iter.seq().unref()[iter.index()] == *e);
                assert(reported(reports@, (reports@[*reporter as int], *e)));
            }
            counts.step();
            if !fast_evidence(e)
                || entries.contains_key(&e.command)
                || candidates.contains_key(&e.command)
                || decided.decided(&e.command)
            {
                continue;
            }
            let members = members_alike(&reporters, &by_report, e, counts);
            // The source leader is in every fast quorum.
            let leader_agrees = match leader_at {
                Some(at) => !c1 || members.contains(&at),
                None => true,
            };
            if members.len() >= needed && leader_agrees && members[0] == index {
                candidates.insert(e.command, (e, index));
            }
        }
    }
    Some(FastCandidates {
        reporters,
        by_report,
        candidates,
    })
}

/// The places in `reporters` of the members whose record of `e`'s command
/// is a pre-acceptance [`alike`].
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        forall|i: int| 0 <= i < reporters@.len() ==> (#[trigger] reporters@[i]) < by_report@.len(),
        forall|i: int| #![trigger by_report@[i]]
            0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
))]
fn members_alike(
    reporters: &[usize],
    by_report: &[BTreeMap<CommandId, &ReportEntry>],
    e: &ReportEntry,
    counts: &impl Checks,
) -> Vec<usize> {
    let mut members: Vec<usize> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().len() == reporters@.len(),
            forall|k: int| 0 <= k < reporters@.len()
                ==> #[trigger] iter.seq()[k] == (k as usize, &reporters@[k]),
            forall|i: int| 0 <= i < reporters@.len()
                ==> (#[trigger] reporters@[i]) < by_report@.len(),
            forall|i: int| #![trigger by_report@[i]]
                0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
    ))]
    for (at, reporter) in reporters.iter().enumerate() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(*reporter == reporters@[iter.index()]);
        }
        counts.step();
        match by_report[*reporter].get(&e.command) {
            Some(other) if alike(e, other) => members.push(at),
            _ => {}
        }
    }
    members
}

/// Adds each candidate of `kept` to `entries`, with its member's
/// dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(entries)),
        btree_map_inv(candidates),
    ensures
        btree_map_inv(final(entries)),
        adopted(old(entries)@, candidates@, final(entries)@),
))]
fn adopt(
    entries: &mut BTreeMap<CommandId, SyncEntry>,
    candidates: &BTreeMap<CommandId, (&ReportEntry, usize)>,
    kept: &BTreeSet<CommandId>,
) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = entries@;
    }
    let listed = candidates.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(candidates@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            listing(candidates@, iter.seq()),
            btree_map_inv(entries),
            before == old(entries)@,
            adopted(before, candidates@, entries@),
    ))]
    for (c, (e, _)) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(candidates@, iter.seq(), iter.index());
        }
        if kept.contains(c) {
            entries.insert(
                *c,
                SyncEntry {
                    command: *c,
                    phase: Phase::Accept,
                    deps: e.deps.clone(),
                    path: e.path,
                    paths: e.paths.clone(),
                    seqnum: e.seqnum,
                    admission: e.admission,
                },
            );
        }
    }
}

/// The candidates of `fast` that may have been learned fast, whose path
/// evidence is the source leader's.
///
/// One is adopted, with its member's order, when that
/// order is consistent with everything the
/// leader is known to have ordered: every adopted command conflicting
/// with `c` precedes it in the member's dependency closure with the
/// leader's path (a learned command the leader ordered after `c` would
/// have carried `c` as an accepted dependency, so `c` would not be a
/// candidate), and every unadopted command in that closure is itself a
/// candidate. Anything else proves the member's path differs from the
/// leader's, so no fast decision was possible and the command is
/// re-proposed.
///
/// A command no ballot decided that `c`'s own dependencies reach is the
/// exception (task-d33): the selection re-proposes it, after the recovered
/// order, and `c` after it, so it may stand in `c`'s closure, and `c` is
/// ordered after every adopted command that waits on no re-proposal. So is
/// a command the member no longer holds, which it executed and retired.
fn possible_fast_decisions<D: CandidateDecisions>(
    reports: &[RecoveryReport],
    entries: &BTreeMap<CommandId, SyncEntry>,
    from_below: &BTreeSet<CommandId>,
    decided: &D,
    fast: &FastCandidates<'_>,
    counts: &SelectionCounts,
) -> BTreeSet<CommandId> {
    let work = &counts.work;
    let tick = || work.set(work.get().saturating_add(1));
    let FastCandidates {
        reporters: fast_reporters,
        by_report,
        candidates,
    } = fast;
    let mut candidates = candidates.clone();
    let record = |m: usize, c: &CommandId| -> Option<&ReportEntry> {
        tick();
        by_report[m].get(c).copied()
    };
    #[cfg(not(debug_assertions))]
    let _ = reports;
    // A member's dependency closure of a command (over its own records),
    // stopped at a command the selection holds decided (task-d78). The
    // member's record of such a command can be its own pre-acceptance,
    // which a leader synchronization since re-based its log past: the
    // record keeps the dependencies it was pre-accepted with, while the
    // decision ordered the command after others. What the record names
    // behind it was never in the leader's order before `c`, so it says
    // nothing of the member's path for `c`. Walked through, it reached a
    // command no ballot decided and dropped a fast decision of `c`, which
    // was re-proposed under other dependencies (protocol_sim row 4, three
    // voters, seed 720, with half the acknowledgements to followers lost
    // and catch-up on). `executed_closure` reads the same record the same
    // way for the order check (task-d71).
    //
    // Through a command the selection holds at ACCEPT, the walk follows
    // the acceptance's dependencies where the member's record of the
    // command carries the acceptance's path (task-d123). The walk reads
    // the member's records as evidence of the chain `c`'s path digests,
    // not of their dependency sets: a path digests a key's synchronized
    // digest chained with command identities, never dependencies, and a
    // member can hold the leader's path for a command under dependencies
    // of its own (task-d34). The acceptance is the leader's order, since a
    // ballot proposes a command once (Section 4.8, condition 3). With the
    // same path, the member's chain through the command is the leader's,
    // and what its record adds names the key's latest command as the
    // member then held it, kept on a command set aside or never appended.
    // The leader orders such a command after this one or never (Section
    // 4.7), and where before `c`, `c`'s own dependencies reach it through
    // the selection (`awaited`). Walked through, the record reached a
    // candidate the order check dropped, and dropped `c` after it, which
    // a fast quorum had learned: `c` was re-proposed under other
    // dependencies (protocol_sim row 5, three voters, seed 771, with every
    // acknowledgement to followers lost; row 21, three voters, seed 469,
    // with three in four lost, catch-up off; both found with task-d121's
    // rule on, and both selections the same with it off). A record under
    // another path is the member's own order there, and is still walked.
    //
    // This rests on one conflict key per domain, which every machine
    // runs (`CONSERVATIVE_KEY`). Under a finer conflict predicate a
    // record's path can differ on a key `c` does not share, and the check
    // must be re-derived per key (`known_gap_` in `tests/model.rs`).
    //
    // A record a Sync demoted is walked like any other: the prefix check
    // below passes the demoted command itself, and reads what its record
    // names behind it. The selection can also hold that command at ACCEPT
    // under the demoted path, where a plain acceptance kept the path of
    // the demoted record it was taken over. The arm above then follows the
    // acceptance's dependencies, not the record's, and that is the
    // intended reading:
    // - A demoted record is "a pre-acceptance of an earlier ballot, and no
    //   order the source ballot's leader gave" (the prefix check's
    //   comment below), which is why that check does not walk through it.
    // - An acceptance's dependencies are an order a ballot's leader gave,
    //   whatever path it kept, since a ballot proposes a command once
    //   (Section 4.8, condition 3).
    // - Read through the acceptance, the walk can only keep more. A wrong
    //   keep is caught by the order and cycle checks the candidate still
    //   passes; a wrong drop is not.
    // Pinned by
    // `an_acceptance_and_a_record_both_demoted_are_read_through_the_acceptance`.
    let closure = |m: usize, c: &CommandId| -> BTreeSet<CommandId> {
        let mut seen = BTreeSet::new();
        let mut stack: Vec<CommandId> = record(m, c).map(|e| e.deps.clone()).unwrap_or_default();
        while let Some(d) = stack.pop() {
            tick();
            if !seen.insert(d) {
                continue;
            }
            let Some(e) = record(m, &d) else {
                continue;
            };
            match entries.get(&d) {
                Some(selected) if selected.phase == Phase::Commit => {}
                Some(selected) if selected.path == e.path => {
                    stack.extend(selected.deps.iter().copied());
                }
                _ => stack.extend(e.deps.iter().copied()),
            }
        }
        seen
    };
    // Whether `closure` from `c` reads the member's own record of a
    // command the selection holds at ACCEPT under another path: the
    // record it still walks by the member's dependencies. Read only for a
    // candidate dropped on the path check alone, for the counts.
    let through_other_path = |m: usize, c: &CommandId| -> bool {
        let mut seen = BTreeSet::new();
        let mut stack: Vec<CommandId> = record(m, c).map(|e| e.deps.clone()).unwrap_or_default();
        while let Some(d) = stack.pop() {
            tick();
            if !seen.insert(d) {
                continue;
            }
            let Some(e) = record(m, &d) else {
                continue;
            };
            match entries.get(&d) {
                Some(selected) if selected.phase == Phase::Commit => {}
                Some(selected) if selected.path == e.path => {
                    stack.extend(selected.deps.iter().copied());
                }
                Some(_) => return true,
                None => stack.extend(e.deps.iter().copied()),
            }
        }
        false
    };
    // The same closure, followed through what the selection holds by the
    // dependencies the selection gives it. It is what the member's order
    // says the selection executes before a command. The member's record
    // of a command the selection holds can be stale -- a pre-acceptance
    // the command was since decided past, under other dependencies -- and
    // the order it gives never executes (task-d33, protocol_sim row 10,
    // five voters, seed 67): read through it, an adopted command passed as
    // ordered before the candidate while the selection ordered both after
    // the same command. The member's own closure stays the evidence of its
    // path (`prefix_decided`).
    //
    // Past the selection's entries, a member's record is followed only
    // where it is an order the selection executes: one at ACCEPT or
    // above (a leader's), a candidate the selection keeps (alike at every
    // member), or a command the selection re-proposes (chained after the
    // recovered order). A pre-acceptance of a command the candidate
    // decided is none of these: the decision is not the record, and what
    // the walk reached through it alone the candidate need not follow, so
    // the candidate's executed order over it says nothing (task-d71, #158
    // review). The command itself stays in the closure.
    let executed_closure = |m: usize,
                            c: &CommandId,
                            candidates: &BTreeMap<CommandId, (&ReportEntry, usize)>|
     -> BTreeSet<CommandId> {
        let mut seen = BTreeSet::new();
        let mut stack: Vec<CommandId> = record(m, c).map(|e| e.deps.clone()).unwrap_or_default();
        while let Some(d) = stack.pop() {
            tick();
            if !seen.insert(d) {
                continue;
            }
            if let Some(e) = entries.get(&d) {
                stack.extend(e.deps.iter().copied());
            } else if let Some(e) = record(m, &d)
                && (e.phase >= Phase::Accept || candidates.contains_key(&d) || !decided.decided(&d))
            {
                stack.extend(e.deps.iter().copied());
            }
        }
        seen
    };
    let conflicts = |a: &[Vec<u8>], b: &[Vec<u8>]| a.iter().any(|k| b.contains(k));
    // The commands each command is a dependency of, over the selected
    // entries and every candidate. A pass reads it through the entries and
    // the candidates it still keeps.
    let mut dependents: BTreeMap<CommandId, Vec<CommandId>> = BTreeMap::new();
    for (u, deps) in entries
        .iter()
        .map(|(u, e)| (u, &e.deps))
        .chain(candidates.iter().map(|(u, (e, _))| (u, &e.deps)))
    {
        for d in deps {
            tick();
            dependents.entry(*d).or_default().push(*u);
        }
    }
    // Whether a report holds `d` below COMMIT, the first record of it the
    // report lists read, as `record` reads it.
    let held_undecided: BTreeSet<CommandId> = by_report
        .iter()
        .flat_map(|by_command| by_command.values())
        .filter(|e| e.phase < Phase::Commit)
        .map(|e| e.command)
        .collect();
    #[cfg(debug_assertions)]
    {
        let mut scanned = BTreeSet::new();
        for r in reports {
            let mut seen = BTreeSet::new();
            for e in &r.entries {
                if seen.insert(e.command) && e.phase < Phase::Commit {
                    scanned.insert(e.command);
                }
            }
        }
        debug_assert_eq!(held_undecided, scanned, "held below COMMIT, scanned");
    }
    // Whether the selection orders `x` after `c`: `c` is in `x`'s closure
    // over the dependencies of the selected entries and of the candidates
    // still kept. A kept candidate is selected with the dependencies it
    // was reported with, and every pass judges each candidate against the
    // candidates that pass keeps, so the order read through one is the
    // order the selection ends with (#130 review). Read through the
    // entries alone, a command adopted after a candidate that follows
    // another was not seen to follow that other one.
    //
    // Walked from `x` for every adopted command and every candidate, it
    // cost a walk of the selection per pair. `ordered_after` is the same
    // set read from `c`'s side: every command whose closure reaches `c`,
    // found once per candidate by walking `dependents` back from it
    // (task-d108).
    let ordered_after = |candidates: &BTreeMap<CommandId, (&ReportEntry, usize)>,
                         c: &CommandId|
     -> BTreeSet<CommandId> {
        let mut seen = BTreeSet::new();
        let mut stack = alloc::vec![*c];
        while let Some(x) = stack.pop() {
            tick();
            for u in dependents.get(&x).into_iter().flatten() {
                if (entries.contains_key(u) || candidates.contains_key(u)) && seen.insert(*u) {
                    stack.push(*u);
                }
            }
        }
        seen
    };
    // Every command the closures of `from` reach, over the same
    // dependencies: `after(x, a)` holds for some `x` in `from` exactly when
    // `a` is in it.
    let reached_from = |candidates: &BTreeMap<CommandId, (&ReportEntry, usize)>,
                        from: &mut dyn Iterator<Item = CommandId>|
     -> BTreeSet<CommandId> {
        let deps_of = |d: &CommandId| -> Option<&Vec<CommandId>> {
            entries
                .get(d)
                .map(|e| &e.deps)
                .or_else(|| candidates.get(d).map(|(e, _)| &e.deps))
        };
        let mut seen = BTreeSet::new();
        let mut stack: Vec<CommandId> = Vec::new();
        for x in from {
            stack.extend(deps_of(&x).into_iter().flatten().copied());
        }
        while let Some(d) = stack.pop() {
            tick();
            if seen.insert(d)
                && let Some(deps) = deps_of(&d)
            {
                stack.extend(deps.iter().copied());
            }
        }
        seen
    };
    // The walk `ordered_after` and `reached_from` stand for, kept to check
    // them against in debug builds over a small selection.
    #[cfg(debug_assertions)]
    let after = |candidates: &BTreeMap<CommandId, (&ReportEntry, usize)>,
                 x: &CommandId,
                 c: &CommandId|
     -> bool {
        let deps_of = |d: &CommandId| -> Option<&Vec<CommandId>> {
            entries
                .get(d)
                .map(|e| &e.deps)
                .or_else(|| candidates.get(d).map(|(e, _)| &e.deps))
        };
        let mut seen = BTreeSet::new();
        let mut stack: Vec<CommandId> = deps_of(x).cloned().unwrap_or_default();
        while let Some(d) = stack.pop() {
            if d == *c {
                return true;
            }
            if seen.insert(d)
                && let Some(deps) = deps_of(&d)
            {
                stack.extend(deps.iter().copied());
            }
        }
        false
    };
    // The commands `deps` reach, followed through the selection and the
    // candidates, that neither holds and a report holds undecided (or,
    // with `member`, that member holds undecided), and the candidate did
    // not decide itself: the ones the selection re-proposes and the new
    // leader chains after the recovered order (task-d71).
    //
    // With `member`, a command it holds no record of counts too when
    // another report holds it undecided (seed 147, row 10, three voters,
    // no catch-up, loss 750000). The member's acceptance that names it is
    // the leader's -- here the entry of a durable Sync whose installation
    // waits for it, after the member refused its re-proposal while its
    // promise was in flight -- so the member's never holding it says
    // nothing of an execution there. The selection re-proposes it, and
    // the candidate follows it as it follows any re-proposal. Left out,
    // the member's closure stopped at it, the order check dropped the
    // candidate a fast quorum had decided, and the candidate was
    // re-proposed under other dependencies.
    let undecided_reached = |deps: &[CommandId],
                             candidates: &BTreeMap<CommandId, (&ReportEntry, usize)>,
                             member: Option<usize>|
     -> BTreeSet<CommandId> {
        let mut seen = BTreeSet::new();
        let mut found = BTreeSet::new();
        let mut stack: Vec<CommandId> = deps.to_vec();
        while let Some(d) = stack.pop() {
            tick();
            if !seen.insert(d) {
                continue;
            }
            if let Some(e) = entries.get(&d) {
                stack.extend(e.deps.iter().copied());
            } else if let Some((e, _)) = candidates.get(&d) {
                stack.extend(e.deps.iter().copied());
            } else if !decided.decided(&d)
                && match member {
                    Some(m) => record(m, &d)
                        .map_or_else(|| held_undecided.contains(&d), |r| r.phase < Phase::Commit),
                    None => held_undecided.contains(&d),
                }
            {
                found.insert(d);
                if let Some(m) = member
                    && let Some(r) = record(m, &d)
                {
                    stack.extend(r.deps.iter().copied());
                }
            }
        }
        found
    };
    // The last (in identity order) of the commands `undecided_reached`
    // finds from each selected entry's and kept candidate's dependencies,
    // with no member: all the order check reads of it. A walk per adopted
    // command and candidate cost a walk of the selection per pair; here
    // each command is labelled once a pass, from the last re-proposal
    // down, by walking `dependents` back from it. A command labelled
    // already reaches one at least as late, and so does every command
    // that reaches it, so the walk stops there (task-d108).
    let last_undecided =
        |candidates: &BTreeMap<CommandId, (&ReportEntry, usize)>| -> BTreeMap<CommandId, CommandId> {
            let present = |u: &CommandId| entries.contains_key(u) || candidates.contains_key(u);
            let mut waiting: BTreeMap<CommandId, Vec<CommandId>> = BTreeMap::new();
            for (u, deps) in entries
                .iter()
                .map(|(u, e)| (u, &e.deps))
                .chain(candidates.iter().map(|(u, (e, _))| (u, &e.deps)))
            {
                for d in deps {
                    tick();
                    if !present(d) && held_undecided.contains(d) && !decided.decided(d) {
                        waiting.entry(*d).or_default().push(*u);
                    }
                }
            }
            let mut last = BTreeMap::new();
            for (undecided, waiters) in waiting.iter().rev() {
                let mut stack = waiters.clone();
                while let Some(u) = stack.pop() {
                    tick();
                    if last.contains_key(&u) {
                        continue;
                    }
                    last.insert(u, *undecided);
                    stack.extend(
                        dependents
                            .get(&u)
                            .into_iter()
                            .flatten()
                            .filter(|w| present(w) && !last.contains_key(*w)),
                    );
                }
            }
            last
        };
    // Each pass judges every candidate against the same set, and drops
    // first the failing ones that follow no other failing candidate. A
    // candidate that follows one judged against a set still holding it
    // is judged again once that one is gone: dropped, it is a command the
    // selection re-proposes, and a candidate after it may then pass
    // (task-d33). Dropped in the order the identities sort, the result
    // depended on which of the two came first.
    #[cfg(debug_assertions)]
    let checked = entries.len().saturating_add(candidates.len()) <= CHECKED_SELECTION;
    loop {
        let keys: Vec<CommandId> = candidates.keys().copied().collect();
        let mut failing: BTreeSet<CommandId> = BTreeSet::new();
        // Failing on the path check alone, this pass (task-d123's counts).
        let mut prefix_only: BTreeSet<CommandId> = BTreeSet::new();
        // Labelled on the first candidate that waits on a re-proposal.
        let mut lasts: Option<BTreeMap<CommandId, CommandId>> = None;
        for c in keys {
            let (entry, member) = candidates[&c];
            let first = fast_reporters[member];
            let prefix = closure(first, &c);
            let ordered = executed_closure(first, &c, &candidates);
            let after_c = ordered_after(&candidates, &c);
            // What `forgotten_before` reads of the selection's order:
            // every command the closure of a command in `ordered` reaches
            // that the member no longer holds and the selection does.
            // Found once per candidate, on the first adopted command that
            // asks.
            let mut before_forgotten: Option<BTreeSet<CommandId>> = None;
            // Whether the member's order put `a` before `c`, whose closure
            // over the member's records is `ordered`: `a` is in it, or is
            // decided before a command in it that the member no longer
            // holds. Such a command was executed there, after everything
            // the selection orders before it, and retiring it cut the
            // member's own closure short.
            let mut forgotten_before = |a: &CommandId| -> bool {
                if ordered.contains(a) {
                    return true;
                }
                let reached = before_forgotten.get_or_insert_with(|| {
                    reached_from(
                        &candidates,
                        &mut ordered
                            .iter()
                            .filter(|d| record(first, d).is_none() && entries.contains_key(*d))
                            .copied(),
                    )
                });
                // Checked below against the walk it replaces, but only
                // ever on its false case (task-d108 review). The
                // simulator builds no C1 configuration, and no test
                // reaches a forgotten order that puts `a` before `c`
                // past `ordered`: `executed_closure` already follows the
                // selected entries through what the member retired, so
                // the walk adds a command only on a path through a
                // candidate the member does not hold.
                #[cfg(debug_assertions)]
                if checked {
                    // Not counted: the walks the counted steps replace.
                    let counted = work.get();
                    let walked = ordered.iter().any(|d| {
                        record(first, d).is_none()
                            && entries.contains_key(d)
                            && after(&candidates, d, a)
                    });
                    debug_assert_eq!(reached.contains(a), walked, "forgotten order of {a:?}");
                    work.set(counted);
                }
                reached.contains(a)
                    || ordered.iter().any(|d| {
                        tick();
                        decided.executed_before(a, d)
                    })
            };
            // The commands no ballot decided that `c` follows, which this
            // selection re-proposes: its own dependencies, followed
            // through what the selection keeps, reach them. The
            // re-proposals are chained after the recovered order and `c`
            // after them (task-d34). Only the selection's dependencies
            // count as a way in: an undecided command reached through the
            // member's records alone orders nothing.
            let awaited = undecided_reached(&entry.deps, &candidates, Some(first));
            let awaits_reproposal = !awaited.is_empty();
            if awaits_reproposal && lasts.is_none() {
                lasts = Some(last_undecided(&candidates));
            }
            let lasts = if awaits_reproposal {
                lasts.as_ref()
            } else {
                None
            };
            // What `c`'s own dependencies reach through what the
            // selection keeps.
            let selected_before = {
                let mut seen = BTreeSet::new();
                let mut stack: Vec<CommandId> = entry.deps.clone();
                while let Some(d) = stack.pop() {
                    tick();
                    if !seen.insert(d) {
                        continue;
                    }
                    if let Some(e) = entries.get(&d) {
                        stack.extend(e.deps.iter().copied());
                    } else if let Some((e, _)) = candidates.get(&d) {
                        stack.extend(e.deps.iter().copied());
                    }
                }
                seen
            };
            let ordered_after_adopted = entries.values().all(|adopted| {
                tick();
                // Ordered after `c` by the selection itself: nothing it
                // says constrains the member's order before `c`.
                #[cfg(debug_assertions)]
                if checked {
                    // Not counted: the walks the counted steps replace.
                    let counted = work.get();
                    debug_assert_eq!(
                        after_c.contains(&adopted.command),
                        after(&candidates, &adopted.command, &c),
                        "order of {:?} after {c:?}",
                        adopted.command,
                    );
                    work.set(counted);
                }
                if after_c.contains(&adopted.command) {
                    return true;
                }
                // Before the re-proposals `c` follows, whatever the
                // member's records of the undecided commands say: the
                // command follows no re-proposal, so the chain goes on
                // after it. Those records can be stale: the leader that
                // decided `c` fast may have accepted such a command after
                // this one, while the member kept its own pre-acceptance
                // of it, and the member's closure then misses this command
                // (task-d33, protocol_sim row 10, three voters, seed 31).
                // An adopted command that waits on a re-proposal too is
                // not ordered against `c` that way (row 2, seed 3).
                if let Some(lasts) = lasts {
                    let waits_last = lasts.get(&adopted.command);
                    let own_last = lasts.get(&c);
                    #[cfg(debug_assertions)]
                    if checked {
                        // Not counted: the walks the counted steps replace.
                        let counted = work.get();
                        debug_assert_eq!(
                            waits_last,
                            undecided_reached(&adopted.deps, &candidates, None).last(),
                            "last re-proposal {:?} waits on",
                            adopted.command,
                        );
                        debug_assert_eq!(
                            own_last,
                            undecided_reached(&entry.deps, &candidates, None).last(),
                            "last re-proposal {c:?} waits on",
                        );
                        work.set(counted);
                    }
                    if waits_last.is_none() || selected_before.contains(&adopted.command) {
                        return true;
                    }
                    // It waits on a re-proposal too. Neither command can
                    // have executed anywhere, since each follows a command
                    // no ballot decided, so the only order either will
                    // execute in is the one this selection's re-proposals
                    // give them, and the member's records of the undecided
                    // commands, which the re-proposals replace, are no
                    // evidence of it either way (task-d71). The new leader
                    // re-proposes the undecided commands one after another
                    // in identity order, and an entry right after the last
                    // one it waits on (`Leader::from_recovered`), so two
                    // entries whose last differs are chained by the
                    // re-proposals between them, in whichever order: the
                    // drop that order was read for re-proposed `c` under
                    // other dependencies than a fast quorum may have
                    // learned it with (protocol_sim row 5, three voters,
                    // seed 822). Two entries waiting last on the same one
                    // are re-proposed beside each other with their own
                    // dependencies and no edge between them (row 2, seed
                    // 3), so only a command with no conflict is exempt.
                    if waits_last != own_last {
                        return true;
                    }
                    let keys: Vec<Vec<u8>> = adopted.paths.iter().map(|(k, _)| k.clone()).collect();
                    return !keys.is_empty() && !conflicts(&entry.keys, &keys);
                }
                match record(first, &adopted.command) {
                    // Held by the member: before `c` in its order, or no
                    // conflict. Its own path for it is no evidence either
                    // way (task-d33): a leader synchronization re-bases
                    // the member's log after it, while its record keeps
                    // the path it was pre-accepted with, so a member
                    // whose path for `c` is the leader's -- and whose
                    // fast acknowledgement of `c` decided it -- can hold
                    // an ancestor under another. Nor is a closure the
                    // member cut short by retiring a command it executed:
                    // what the selection orders before that command was
                    // executed there before it, so before `c`.
                    Some(a) => {
                        !conflicts(&entry.keys, &a.keys) || forgotten_before(&adopted.command)
                    }
                    // A decision of an earlier ballot precedes everything
                    // the source ballot ordered; the member may simply
                    // have executed it and forgotten it.
                    None if from_below.contains(&adopted.command) => true,
                    // Absent from the member's records, but its order put
                    // it before `c`: `c`'s own dependencies name it, or a
                    // command they name that the member no longer holds
                    // was decided after it. The member executed and
                    // retired it, and an ancestor it held is no evidence
                    // against the member's path (task-d34, #118 item 5).
                    None if forgotten_before(&adopted.command) => true,
                    // Accepted at the source ballot and before `c` there,
                    // yet absent from the member's records and from what
                    // its order put before `c`: the member's order never
                    // placed it, so its path for `c` is not the leader's,
                    // whatever it says (task-d30). Only a command with no
                    // conflict keys at all is exempt.
                    None => {
                        let keys: Vec<Vec<u8>> =
                            adopted.paths.iter().map(|(k, _)| k.clone()).collect();
                        !keys.is_empty() && !conflicts(&entry.keys, &keys)
                    }
                }
            });
            // Nor is a dependency no ballot decided (task-d33). The
            // leader proposes `c` with the dependencies it knows, decided
            // or not, and a fast quorum decides `c` with them: a command
            // the source leader re-proposed and a Sync demoted, or one
            // only the leader accepted, can be named by a fast decision
            // while it is still undecided. This selection re-proposes it
            // and, when `c`'s dependencies reach it (`awaited`), orders
            // `c` after it (task-d34). Requiring `c`'s whole closure to be
            // decided dropped such a `c`, and re-proposed it under other
            // dependencies than the ones it was learned with.
            //
            // Nor is one the member no longer holds (task-d33, row 12,
            // three voters, seed 9). A member at the source ballot has
            // released nothing -- only a later Sync releases -- and a
            // pre-acceptance names only commands it held with a payload,
            // so the member executed it and retired it past the window
            // its report names. What it executed precedes `c`.
            let prefix_decided = prefix.iter().all(|d| {
                tick();
                entries.contains_key(d)
                    || candidates.contains_key(d)
                    || awaited.contains(d)
                    || record(first, d).is_none_or(|r| r.path == crate::graph::demoted_path())
            });
            // Nor one whose own dependencies, through what the selection
            // keeps, come back to it: a command the selection orders after
            // `c` is also before it, a cycle no decision holds, so `c` was
            // not decided with these dependencies (row 10, three voters,
            // seed 884, where a committed command depended on `c`).
            let closes_cycle = after_c.contains(&c);
            #[cfg(debug_assertions)]
            if checked {
                // Not counted: the walks the counted steps replace.
                let counted = work.get();
                debug_assert_eq!(
                    closes_cycle,
                    after(&candidates, &c, &c),
                    "cycle through {c:?}"
                );
                work.set(counted);
            }
            if !ordered_after_adopted || !prefix_decided || closes_cycle {
                failing.insert(c);
                if ordered_after_adopted && !closes_cycle {
                    prefix_only.insert(c);
                }
            }
        }
        if failing.is_empty() {
            break;
        }
        let follows_failing = |c: &CommandId| -> bool {
            let mut seen = BTreeSet::new();
            let mut stack: Vec<CommandId> = candidates[c].0.deps.clone();
            while let Some(d) = stack.pop() {
                tick();
                if d == *c || !seen.insert(d) {
                    continue;
                }
                if failing.contains(&d) {
                    return true;
                }
                if let Some(e) = entries.get(&d) {
                    stack.extend(e.deps.iter().copied());
                } else if let Some((e, _)) = candidates.get(&d) {
                    stack.extend(e.deps.iter().copied());
                }
            }
            false
        };
        let settled: Vec<CommandId> = failing
            .iter()
            .copied()
            .filter(|c| !follows_failing(c))
            .collect();
        // Failing candidates that all follow one another: a cycle, with
        // none settled first. They go together.
        let dropped: Vec<CommandId> = if settled.is_empty() {
            failing.into_iter().collect()
        } else {
            settled
        };
        for c in dropped {
            // What the dropped candidate's dependencies reach that no
            // report holds (task-d119). Read for the counts, not the
            // selection, and counted as its work all the same, so the
            // work bound covers everything a selection does.
            let (e, member) = &candidates[&c];
            let first = fast_reporters[*member];
            let (mut unreported, mut undecided) = (false, false);
            let mut seen = BTreeSet::new();
            let mut stack: Vec<CommandId> = e.deps.clone();
            while let Some(d) = stack.pop() {
                tick();
                if !seen.insert(d) {
                    continue;
                }
                let reported = || by_report.iter().any(|b| b.contains_key(&d));
                if let Some(x) = entries.get(&d) {
                    stack.extend(x.deps.iter().copied());
                } else if let Some((x, _)) = candidates.get(&d) {
                    stack.extend(x.deps.iter().copied());
                } else if decided.decided(&d) {
                    unreported |= !reported();
                } else if let Some(r) = by_report[first].get(&d) {
                    // Not through a record a Sync demoted: a pre-acceptance
                    // of an earlier ballot, and no order the source
                    // ballot's leader gave. A fast decision at the source
                    // counted the leader's record of `c`, and the leader
                    // ordered `d` by its own re-proposal of it, so what the
                    // demoted record names was never part of that decision.
                    // The prefix check above passes the demoted command
                    // itself, while `closure` still walks what its record
                    // names behind it.
                    if r.path != crate::graph::demoted_path() {
                        stack.extend(r.deps.iter().copied());
                    }
                } else if !reported() {
                    unreported = true;
                    undecided = true;
                }
            }
            let add = |cell: &Cell<u64>, yes: bool| cell.set(cell.get() + u64::from(yes));
            add(&counts.unreported, unreported);
            add(&counts.unreported_undecided, undecided);
            if prefix_only.contains(&c) {
                let other = through_other_path(first, &c);
                add(&counts.prefix_other_path, other);
                add(&counts.prefix_same_path, !other);
            }
            candidates.remove(&c);
        }
    }
    candidates.into_keys().collect()
}

/// The largest selection, entries and candidates together, whose
/// possible-fast checks are checked against the walks they replace in
/// debug builds (task-d108). Over a larger one the walks are the cost the
/// replacement removes.
#[cfg(debug_assertions)]
const CHECKED_SELECTION: usize = 512;

#[cfg(test)]
mod tests {
    use super::*;
    use coord_types::ids::ConfigurationEpoch;

    fn r(i: u8) -> ReplicaId {
        ReplicaId([i; 16])
    }

    fn ballot(number: u64, leader: u8) -> Ballot {
        Ballot {
            epoch: ConfigurationEpoch::new(1).unwrap(),
            number,
            leader: r(leader),
        }
    }

    fn id(n: u64) -> CommandId {
        let mut d = [0u8; 32];
        d[..8].copy_from_slice(&n.to_be_bytes());
        d[8] = 7;
        CommandId(Digest32(d))
    }

    fn entry(n: u64, phase: Phase, deps: Vec<CommandId>, path: u8) -> ReportEntry {
        let key = alloc::vec![(n % 5) as u8];
        ReportEntry {
            command: id(n),
            phase,
            deps,
            path: Digest32([path; 32]),
            paths: alloc::vec![(key.clone(), Digest32([path; 32]))],
            seqnum: n + 1,
            keys: alloc::vec![key],
            payload_present: true,
            admission: None,
        }
    }

    /// The source is the highest synchronized ballot, by number and then by
    /// leader, and ballots of two epochs, which have no order, have none.
    #[test]
    fn the_source_is_the_highest_synchronized_ballot() {
        let report = |replica: u8, committed_ballot: Ballot| RecoveryReport {
            replica: r(replica),
            ballot: ballot(9, 1),
            committed_ballot,
            entries: Vec::new(),
        };
        assert_eq!(source_ballot(&[]), Ok(None));
        let reports = [
            report(1, ballot(2, 1)),
            report(2, ballot(3, 1)),
            report(3, ballot(3, 2)),
            report(4, ballot(1, 5)),
        ];
        assert_eq!(source_ballot(&reports), Ok(Some(ballot(3, 2))));
        let later = Ballot {
            epoch: ConfigurationEpoch::new(2).unwrap(),
            ..ballot(1, 1)
        };
        assert_eq!(
            source_ballot(&[report(1, ballot(2, 1)), report(2, later)]),
            Err(RecoveryError::EpochMismatch { replica: r(2) })
        );
    }

    /// task-d123 under task-d121's rule (#312 verdict, test 8): the seed
    /// 771 shape and the relayed-latest shape decide no nothing, and keep
    /// the fast decision with no drop counted behind a command no report
    /// holds. Where the acceptance names a command no report holds, the
    /// rule decides that command as nothing, and the fast decision after
    /// the acceptance is still kept: before task-d123 the walk dropped it
    /// through the member's record, counted the drop behind that command,
    /// and condition 5 kept the rule off.
    #[test]
    fn a_fast_decision_after_an_acceptance_is_kept_under_the_rule() {
        let star = || alloc::vec![b"*".to_vec()];
        let record = |n: u64, phase: Phase, deps: &[u64], path: Digest32| ReportEntry {
            command: id(n),
            phase,
            deps: deps.iter().map(|d| id(*d)).collect(),
            path,
            paths: alloc::vec![(b"*".to_vec(), path)],
            seqnum: 0,
            keys: star(),
            payload_present: true,
            admission: None,
        };
        let p = |b: u8| Digest32([b; 32]);
        let (b, u, z, f, x, g) = (1, 2, 3, 4, 5, 9);
        let config = BallotConfiguration::c2_default(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(1, 2),
            (0..3).map(r).collect(),
        )
        .unwrap();
        let rules = SelectionRules {
            leave_out_unheld: true,
            decide_nothing: true,
        };
        let run = |member: Vec<ReportEntry>, f_deps: &[u64]| {
            let reports = alloc::vec![
                RecoveryReport {
                    replica: r(1),
                    ballot: ballot(1, 2),
                    committed_ballot: ballot(0, 0),
                    entries: member,
                },
                RecoveryReport {
                    replica: r(2),
                    ballot: ballot(1, 2),
                    committed_ballot: ballot(0, 0),
                    entries: alloc::vec![
                        record(b, Phase::Commit, &[], p(1)),
                        record(f, Phase::Accept, f_deps, p(6)),
                    ],
                },
            ];
            let counts = SelectionCounts::default();
            let decision = select_counted(
                &config,
                &reports,
                |_, _| false,
                |_| None,
                &|_: &CommandId| false,
                rules,
                true,
                &counts,
            )
            .unwrap();
            assert_eq!(
                decision
                    .entries
                    .get(&id(x))
                    .map(|e| (e.phase, e.deps.clone())),
                Some((Phase::Accept, alloc::vec![id(f)])),
                "reproposed {:?}",
                decision.reproposed
            );
            assert_eq!(counts.kept_by_drop.get(), 0);
            assert_eq!(counts.unreported_undecided.get(), 0);
            decision.nothing
        };
        // Seed 771's shape: r1's record of f names u, a candidate the
        // order check drops.
        let seed = alloc::vec![
            record(b, Phase::Commit, &[], p(1)),
            record(u, Phase::PreAccept, &[b], p(4)),
            record(f, Phase::PreAccept, &[u], p(6)),
            record(x, Phase::PreAccept, &[f], p(7)),
        ];
        assert!(run(seed.clone(), &[b]).is_empty());
        // The relayed-latest shape: through z, a record a Sync demoted.
        let relayed = alloc::vec![
            record(b, Phase::Commit, &[], p(1)),
            record(u, Phase::PreAccept, &[b], p(4)),
            record(z, Phase::PreAccept, &[u], crate::graph::demoted_path()),
            record(f, Phase::PreAccept, &[z], p(6)),
            record(x, Phase::PreAccept, &[f], p(7)),
        ];
        assert!(run(relayed, &[b]).is_empty());
        // The acceptance names g, which no report holds.
        assert_eq!(run(seed, &[b, g]), BTreeSet::from([id(g)]));
    }

    /// The takeover the review measured (#98): three voters reporting the
    /// same `commits` at COMMIT over five keys, each after the last on its
    /// key, and `pre_accepted` more pre-accepted alike at every voter,
    /// each after the last commit on its key. With `undecided`, the first
    /// voter alone pre-accepted one more command, which every
    /// pre-acceptance and every other commit follows as well: the
    /// selection re-proposes it, each candidate awaits it, and the order
    /// check reads what each adopted command waits on.
    fn reports(commits: u64, pre_accepted: u64, undecided: bool) -> Vec<RecoveryReport> {
        const REPROPOSED: u64 = 1 << 40;
        let reproposed = id(REPROPOSED);
        let mut entries = Vec::new();
        let mut last: [Option<CommandId>; 5] = [None; 5];
        for n in 0..commits + pre_accepted {
            let k = (n % 5) as usize;
            let mut deps: Vec<CommandId> = last[k].into_iter().collect();
            if undecided && (n >= commits || n % 2 == 1) {
                deps.push(reproposed);
            }
            if n < commits {
                entries.push(entry(n, Phase::Commit, deps, 1));
                last[k] = Some(id(n));
            } else {
                entries.push(entry(n, Phase::PreAccept, deps, 3));
            }
        }
        (0..3)
            .map(|v| {
                let mut entries = entries.clone();
                if undecided && v == 0 {
                    entries.push(entry(REPROPOSED, Phase::PreAccept, Vec::new(), 4));
                }
                RecoveryReport {
                    replica: r(v),
                    ballot: ballot(1, 1),
                    committed_ballot: ballot(0, 0),
                    entries,
                }
            })
            .collect()
    }

    /// The steps one selection takes over `reports`, and how many of the
    /// pre-acceptances it adopted.
    fn work(reports: &[RecoveryReport]) -> (u64, usize) {
        let config = BallotConfiguration::c2_default(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(1, 1),
            (0..3).map(r).collect(),
        )
        .unwrap();
        let counts = SelectionCounts::default();
        let decision = select_counted(
            &config,
            reports,
            |_, _| false,
            |_| None,
            &|_: &CommandId| false,
            SelectionRules::default(),
            false,
            &counts,
        )
        .unwrap();
        let adopted = decision
            .entries
            .values()
            .filter(|e| e.phase == Phase::Accept)
            .count();
        (counts.work.get(), adopted)
    }

    /// Each step is a record, dependency or order fact read. Walked per
    /// adopted command and candidate, as before task-d108, the steps grew
    /// with the square of the commits: 1.4 s over 2,000 at the review's
    /// measure (#98), four times that over twice as many.
    #[test]
    fn a_takeover_selects_in_steps_linear_in_the_commits_reported() {
        const PRE_ACCEPTED: u64 = 30;
        for undecided in [false, true] {
            let mut before = None;
            for commits in [250, 500, 1_000, 2_000] {
                let (steps, adopted) = work(&reports(commits, PRE_ACCEPTED, undecided));
                assert_eq!(
                    adopted as u64, PRE_ACCEPTED,
                    "every pre-acceptance is adopted"
                );
                // A few walks of the selection for each candidate.
                let bound = 4 * (PRE_ACCEPTED + 1) * (commits + PRE_ACCEPTED);
                assert!(
                    steps <= bound,
                    "{steps} steps over {commits} commits (undecided {undecided}), bound {bound}"
                );
                if let Some(half) = before {
                    assert!(
                        steps * 10 <= half * 21,
                        "{steps} steps over {commits} commits, {half} over half as many"
                    );
                }
                before = Some(steps);
            }
        }
    }

    /// A report listing a command twice is read at its first record, as
    /// the scan before task-d108 read it: the selection is the one taken
    /// without the later record. No report builder here lists a command
    /// twice, so this is the one case where the index's check (which
    /// record of a command it holds) can find a difference.
    #[test]
    fn a_report_listing_a_command_twice_is_read_at_its_first_record() {
        let config = BallotConfiguration::c2_default(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(1, 1),
            (0..3).map(r).collect(),
        )
        .unwrap();
        let select = |reports: &[RecoveryReport]| {
            select_counted(
                &config,
                reports,
                |_, _| false,
                |_| None,
                &|_: &CommandId| false,
                SelectionRules::default(),
                false,
                &SelectionCounts::default(),
            )
            .unwrap()
        };
        let once = reports(20, 6, true);
        let mut twice = once.clone();
        // A commit listed again below COMMIT, and a pre-acceptance listed
        // again under other dependencies and another path. (A later
        // record at COMMIT is a decision wherever it is listed, and the
        // selection takes it: not a case of which record is read.)
        twice[0]
            .entries
            .push(entry(2, Phase::PreAccept, alloc::vec![id(21)], 9));
        twice[0]
            .entries
            .push(entry(22, Phase::PreAccept, alloc::vec![id(2)], 9));
        assert_eq!(select(&twice), select(&once));
    }

    /// Seed 147's shape (protocol_sim row 10, three voters, no catch-up,
    /// three in four acknowledgements to a follower lost). The source
    /// leader r0 ordered A, D, X, C on one key, each after the one before.
    /// The fast-set member restarted and refused D's re-proposal while its
    /// promise was in flight, and was never sent it again. It took r0's
    /// Sync, which keeps X at ACCEPT naming D, and whose installation of X
    /// waits for D; and it pre-accepted C after X. So it reports A and X at
    /// ACCEPT and C pre-accepted, and no record of D. A fast quorum of r0
    /// and the member decided C with the dependency {X}. The other reporter
    /// holds A and X, and D at an old pre-acceptance (`other_holds_d`) or
    /// not at all.
    fn a_fast_candidate_behind_an_unheld_dependency(
        other_holds_d: bool,
        decided: &impl CandidateDecisions,
        counts: &SelectionCounts,
    ) -> SyncDecision {
        ruled_fast_candidate_behind_an_unheld_dependency(
            other_holds_d,
            decided,
            SelectionRules::default(),
            counts,
        )
    }

    /// [`a_fast_candidate_behind_an_unheld_dependency`] under `rules`, the
    /// rule deciding where they turn it on.
    fn ruled_fast_candidate_behind_an_unheld_dependency(
        other_holds_d: bool,
        decided: &impl CandidateDecisions,
        rules: SelectionRules,
        counts: &SelectionCounts,
    ) -> SyncDecision {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let source =
            BallotConfiguration::c2_default(epoch, ballot(0, 0), (0..3).map(r).collect()).unwrap();
        let member = (1u8..3)
            .find(|v| source.fast_set().contains(&r(*v)))
            .unwrap();
        let other = 3 - member;
        let config =
            BallotConfiguration::c2_default(epoch, ballot(1, other), (0..3).map(r).collect())
                .unwrap();
        // All on one key.
        let (a, d, x, c) = (0u64, 5, 10, 15);
        let held = alloc::vec![
            entry(a, Phase::Accept, Vec::new(), 1),
            entry(x, Phase::Accept, alloc::vec![id(d)], 1),
        ];
        let mut of_member = held.clone();
        of_member.push(entry(c, Phase::PreAccept, alloc::vec![id(x)], 1));
        let mut of_other = held;
        if other_holds_d {
            of_other.push(entry(d, Phase::PreAccept, Vec::new(), 4));
        }
        let report = |replica: u8, entries: Vec<ReportEntry>| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, other),
            committed_ballot: ballot(0, 0),
            entries,
        };
        select_counted(
            &config,
            &[report(member, of_member), report(other, of_other)],
            |_, _| false,
            |_| None,
            decided,
            rules,
            rules.decide_nothing,
            counts,
        )
        .unwrap()
    }

    /// Seed 147 (row 10, three voters, no catch-up, loss 750000): a fast
    /// candidate whose member's closure stops at a command the member
    /// never held, which another report holds undecided. The selection
    /// re-proposes that command and keeps the candidate with the
    /// dependencies it was learned with, after it. Before, the member's
    /// cut closure was read as an order that left A out, the candidate was
    /// re-proposed, and a voter executed it under other dependencies than
    /// the frontend learned.
    #[test]
    fn a_fast_candidate_behind_a_dependency_its_member_never_held_is_kept() {
        let counts = SelectionCounts::default();
        let decision =
            a_fast_candidate_behind_an_unheld_dependency(true, &|_: &CommandId| false, &counts);
        let kept = decision.entries.get(&id(15)).map(|e| e.deps.clone());
        assert_eq!(kept, Some(alloc::vec![id(10)]), "C kept with {{X}}");
        assert!(!decision.reproposed.contains(&id(15)), "C not re-proposed");
        assert!(decision.reproposed.contains(&id(5)), "D re-proposed");
        // Nothing dropped, so nothing counted (task-d119).
        assert_eq!(
            (counts.unreported.get(), counts.unreported_undecided.get()),
            (0, 0)
        );
    }

    /// KNOWN GAP in the selection, which the candidate closes. This pins
    /// today's selection, which the no-report note under task-d119 (the
    /// plan) keeps.
    ///
    /// The same shape with no report holding D at all. The member's
    /// closure stops at D, the order check reads that as an order that
    /// leaves A out, and C is re-proposed. A fast quorum decided C with
    /// {X}, so a voter given C's re-proposal could execute it under other
    /// dependencies than the frontend learned, seed 147's failure. None is
    /// given it: X is selected naming D, which the selection neither
    /// carries nor re-proposes, so a candidate that does not hold D
    /// committed refuses to bind it and gives its campaign up as `Behind`
    /// (`Follower::selection_gap`, task-d05; the activation test
    /// `a_selection_naming_a_dependency_no_report_holds_is_given_up_as_behind`).
    /// The cost is a stall, not a fork. A candidate that holds D decided
    /// does bind it, and there the drop is right: it executed everything D
    /// reaches, so an adopted A it has not executed runs after D at every
    /// voter, and one it executed before D is read by `executed_before`
    /// (the two tests after this one). task-d71's model test
    /// `a_candidate_after_a_command_executed_after_an_adopted_one_is_kept`
    /// re-proposes in the same shape ("nothing known, nothing kept") though
    /// its own story says c was decided fast. A rule that keeps C here must
    /// show it cannot leave C unordered against A when the member executed
    /// and forgot D before A (the test below).
    #[test]
    fn known_gap_a_fast_candidate_behind_a_dependency_no_report_holds_is_reproposed() {
        let counts = SelectionCounts::default();
        let decision =
            a_fast_candidate_behind_an_unheld_dependency(false, &|_: &CommandId| false, &counts);
        assert!(decision.reproposed.contains(&id(15)), "C re-proposed");
        assert!(!decision.entries.contains_key(&id(15)), "C not kept");
        assert!(!decision.reproposed.contains(&id(5)), "D held by no report");
        assert!(decision.entries[&id(10)].deps.contains(&id(5)), "X names D");
        // The drop the simulator counts (task-d119): C, behind D, which no
        // report holds and the candidate does not hold decided.
        assert_eq!(
            (counts.unreported.get(), counts.unreported_undecided.get()),
            (1, 1)
        );
    }

    /// The known gap under task-d121's rule: the order check dropped C
    /// behind D, which no report holds and the candidate doesn't hold
    /// decided, so condition 5 keeps the rule off. D is not decided as
    /// nothing, the selection is the one it is without the rule, and the
    /// candidate still gives up as `Behind` on D. Deciding D as nothing
    /// here would bind C's re-proposal beside the fast decision `{r0, m}`
    /// may have made with `{X}`.
    #[test]
    fn known_gap_under_the_rule_decides_nothing_and_counts_the_selection_kept_off() {
        let rules = SelectionRules {
            leave_out_unheld: true,
            decide_nothing: true,
        };
        let counts = SelectionCounts::default();
        let ruled = ruled_fast_candidate_behind_an_unheld_dependency(
            false,
            &|_: &CommandId| false,
            rules,
            &counts,
        );
        assert!(ruled.nothing.is_empty(), "{ruled:?}");
        assert!(!ruled.reproposed.contains(&id(5)), "D left a gap");
        assert_eq!(counts.unreported_undecided.get(), 1);
        assert_eq!(
            (counts.kept_by_drop.get(), counts.decided_nothing.get()),
            (1, 0)
        );
        let plain = a_fast_candidate_behind_an_unheld_dependency(
            false,
            &|_: &CommandId| false,
            &SelectionCounts::default(),
        );
        assert_eq!(ruled.entries, plain.entries);
        assert_eq!(ruled.reproposed, plain.reproposed);
        // Control: where the candidate holds D decided, the drop is
        // counted apart and the rule has no D to decide.
        let counts = SelectionCounts::default();
        let decided = ruled_fast_candidate_behind_an_unheld_dependency(
            false,
            &ExecutedInOrder(alloc::vec![id(5)]),
            rules,
            &counts,
        );
        assert!(decided.nothing.is_empty());
        assert_eq!(
            (counts.kept_by_drop.get(), counts.decided_nothing.get()),
            (0, 0)
        );
    }

    /// Conflicting entries `Leader::from_recovered` proposes beside each
    /// other, right after the same re-proposal, with their own
    /// dependencies and no path between them (#335 review, A2): it
    /// proposes an entry right after the last re-proposal, in identity
    /// order, it waits on through the entries it names.
    fn unordered_beside_a_reproposal(decision: &SyncDecision) -> Vec<(CommandId, CommandId)> {
        let entries = &decision.entries;
        let reached = |from: &CommandId| -> BTreeSet<CommandId> {
            let mut seen = BTreeSet::new();
            let mut stack: Vec<CommandId> = entries[from].deps.clone();
            while let Some(c) = stack.pop() {
                if seen.insert(c)
                    && let Some(e) = entries.get(&c)
                {
                    stack.extend(e.deps.iter().copied());
                }
            }
            seen
        };
        let last = |c: &CommandId| {
            reached(c)
                .into_iter()
                .filter(|d| decision.reproposed.contains(d))
                .max()
        };
        let keys = |c: &CommandId| -> Vec<Vec<u8>> {
            entries[c].paths.iter().map(|(k, _)| k.clone()).collect()
        };
        let mut out = Vec::new();
        for a in entries.keys() {
            for b in entries.keys().filter(|b| *b > a) {
                let (la, lb) = (last(a), last(b));
                if la.is_some()
                    && la == lb
                    && keys(a).iter().any(|k| keys(b).contains(k))
                    && !reached(a).contains(b)
                    && !reached(b).contains(a)
                {
                    out.push((*a, *b));
                }
            }
        }
        out
    }

    /// A2's shape (#335 review): adopted X1 and X2, each naming D, X1 on
    /// C's key (`conflict`) or on another; R held undecided by the other
    /// reporter, R before D in identity order; and C pre-accepted with its
    /// payload at the fast-set member, naming R and X2. D is held by no
    /// report (`d_held` false) or held undecided by the other reporter.
    fn a_fast_candidate_beside_a_gap(
        d_held: bool,
        conflict: bool,
        rules: SelectionRules,
        counts: &SelectionCounts,
    ) -> SyncDecision {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let source =
            BallotConfiguration::c2_default(epoch, ballot(0, 0), (0..3).map(r).collect()).unwrap();
        let member = (1u8..3)
            .find(|v| source.fast_set().contains(&r(*v)))
            .unwrap();
        let other = 3 - member;
        let config =
            BallotConfiguration::c2_default(epoch, ballot(1, other), (0..3).map(r).collect())
                .unwrap();
        // Keys are `n % 5`: C on key 1, X1 on it or on key 4.
        let (rr, d, x2, c) = (3u64, 5, 12, 16);
        let x1 = if conflict { 11 } else { 14 };
        let held = alloc::vec![
            entry(x1, Phase::Accept, alloc::vec![id(d)], 1),
            entry(x2, Phase::Accept, alloc::vec![id(d)], 1),
        ];
        let mut of_member = held.clone();
        of_member.push(entry(c, Phase::PreAccept, alloc::vec![id(rr), id(x2)], 1));
        let mut of_other = held;
        of_other.push(entry(rr, Phase::PreAccept, Vec::new(), 4));
        if d_held {
            of_other.push(entry(d, Phase::PreAccept, Vec::new(), 4));
        }
        let report = |replica: u8, entries: Vec<ReportEntry>| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, other),
            committed_ballot: ballot(0, 0),
            entries,
        };
        select_counted(
            &config,
            &[report(member, of_member), report(other, of_other)],
            |_, _| false,
            |_| None,
            &|_: &CommandId| false,
            rules,
            rules.decide_nothing,
            counts,
        )
        .unwrap()
    }

    /// A2 (#335 review): a gap D the rule would re-propose, which the
    /// order check never saw. Adopted X1 and X2 wait on D, and C, kept as
    /// a fast candidate, waits on R and, through X2, on D, so with D
    /// re-proposed both X1 and C wait last on it and would be proposed
    /// beside each other, and they conflict with no path between them.
    /// With D held undecided, the order check drops C for exactly that; with
    /// D unreported, such a drop would be behind a command no report holds,
    /// which condition 5 keeps the rule off for. So the rule is kept off:
    /// the selection is the one without it, and the candidate gives up as
    /// `Behind` on D, a stall and no fork. Controls: with X1 on another
    /// key the rule decides D as nothing, and with D held the order check
    /// drops C.
    #[test]
    fn a_gap_that_would_leave_two_conflicting_entries_unordered_keeps_the_rule_off() {
        let rules = SelectionRules {
            leave_out_unheld: true,
            decide_nothing: true,
        };
        let (x1, c, d) = (id(11), id(16), id(5));
        let counts = SelectionCounts::default();
        let ruled = a_fast_candidate_beside_a_gap(false, true, rules, &counts);
        assert!(ruled.entries.contains_key(&c), "C kept: {ruled:?}");
        assert!(ruled.entries[&x1].deps.contains(&d));
        assert!(ruled.nothing.is_empty(), "{ruled:?}");
        assert!(!ruled.reproposed.contains(&d), "D left a gap");
        assert!(unordered_beside_a_reproposal(&ruled).is_empty());
        assert_eq!(
            (counts.kept_by_drop.get(), counts.decided_nothing.get()),
            (1, 0)
        );
        let plain = a_fast_candidate_beside_a_gap(
            false,
            true,
            SelectionRules::default(),
            &SelectionCounts::default(),
        );
        assert_eq!(ruled.entries, plain.entries);
        assert_eq!(ruled.reproposed, plain.reproposed);
        // Control: no conflict, nothing left unordered, the rule decides.
        let counts = SelectionCounts::default();
        let apart = a_fast_candidate_beside_a_gap(false, false, rules, &counts);
        assert!(apart.entries.contains_key(&c), "C kept: {apart:?}");
        assert!(
            apart.nothing.contains(&d) && apart.reproposed.contains(&d),
            "{apart:?}"
        );
        assert!(unordered_beside_a_reproposal(&apart).is_empty());
        assert_eq!(
            (counts.kept_by_drop.get(), counts.decided_nothing.get()),
            (0, 1)
        );
        // Control: D held undecided, the order check drops C.
        let held = a_fast_candidate_beside_a_gap(true, true, rules, &SelectionCounts::default());
        assert!(held.reproposed.contains(&c), "C re-proposed: {held:?}");
        assert!(!held.entries.contains_key(&c));
        assert!(unordered_beside_a_reproposal(&held).is_empty());
    }

    /// What the candidate executed, in order, for the known gap's bound
    /// half (#308 review).
    struct ExecutedInOrder(Vec<CommandId>);

    impl CandidateDecisions for ExecutedInOrder {
        fn decided(&self, command: &CommandId) -> bool {
            self.0.contains(command)
        }

        fn executed_before(&self, first: &CommandId, then: &CommandId) -> bool {
            let at = |c: &CommandId| self.0.iter().position(|e| e == c);
            matches!((at(first), at(then)), (Some(a), Some(b)) if a < b)
        }
    }

    /// A chain of `len` acceptances on one key, each after the one
    /// before, the first after a dependency `D` no report holds, as two
    /// reporters at the source hold them, selected under the rule.
    fn a_chain_behind_a_gap(len: u64, counts: &SelectionCounts) -> SyncDecision {
        let config = BallotConfiguration::c2_default(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(1, 1),
            (0..3).map(r).collect(),
        )
        .unwrap();
        let chain: Vec<ReportEntry> = (0..len)
            .map(|i| entry(10 + 5 * i, Phase::Accept, alloc::vec![id(5 + 5 * i)], 1))
            .collect();
        let report = |replica: u8| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, 1),
            committed_ballot: ballot(0, 0),
            entries: chain.clone(),
        };
        select_counted(
            &config,
            &[report(1), report(2)],
            |_, _| false,
            |_| None,
            &|_: &CommandId| false,
            SelectionRules {
                leave_out_unheld: true,
                decide_nothing: true,
            },
            true,
            counts,
        )
        .unwrap()
    }

    /// The check that a gap leaves no conflicting entries unordered costs
    /// steps linear in the entries waiting on it (#335 review): every
    /// entry of a chain on one key waits last on the gap, and a walk per
    /// pair of them, as the check first made, took about 27 s over 1,000.
    /// The chain is ordered, so `D` is a nothing.
    #[test]
    fn a_gap_with_a_chain_behind_it_is_checked_in_steps_linear_in_the_chain() {
        let mut before = None;
        for len in [250, 500, 1_000, 2_000] {
            let counts = SelectionCounts::default();
            let decision = a_chain_behind_a_gap(len, &counts);
            assert!(decision.nothing.contains(&id(5)), "{len}");
            assert_eq!(
                (counts.kept_by_drop.get(), counts.decided_nothing.get()),
                (0, 1)
            );
            let steps = counts.work.get();
            let bound = 64 * len;
            assert!(steps <= bound, "{steps} steps over {len}, bound {bound}");
            if let Some(half) = before {
                assert!(
                    steps * 10 <= half * 21,
                    "{steps} steps over {len}, {half} over half as many"
                );
            }
            before = Some(steps);
        }
    }

    /// A candidate that holds the payloads of `held` and decided none.
    struct HoldsPayloads(Vec<CommandId>);

    impl CandidateDecisions for HoldsPayloads {
        fn decided(&self, _: &CommandId) -> bool {
            false
        }

        fn holds_payload(&self, command: &CommandId, _: Option<Digest32>) -> bool {
            self.0.contains(command)
        }
    }

    /// What the rule could decide beside the known gap's shape, on a key
    /// of its own (#335 review): an acceptance at the member whose payload
    /// no report holds (the payload shape), or a pre-acceptance at the
    /// other reporter without its payload that an acceptance at both waits
    /// on (the re-proposal shape).
    #[derive(Clone, Copy)]
    enum Beside {
        Payload,
        Reproposal,
    }

    impl Beside {
        /// The command the rule would decide as nothing.
        const fn command(self) -> u64 {
            match self {
                Beside::Payload => 31,
                Beside::Reproposal => 21,
            }
        }

        /// Whether `decision` decided it as nothing.
        fn decided_nothing(self, decision: &SyncDecision) -> bool {
            let c = id(self.command());
            match self {
                Beside::Payload => decision.entries[&c].admission == Some(NOTHING_ADMISSION),
                Beside::Reproposal => decision.nothing.contains(&c),
            }
        }
    }

    /// The known gap's shape with `beside` added, under the rule. Where
    /// `dropped`, no report holds D and the candidate holds its payload,
    /// undecided: the order check drops C behind D, and D is no gap the
    /// rule could decide. Otherwise the other reporter holds D and nothing
    /// is dropped.
    fn the_known_gap_beside(
        beside: Beside,
        dropped: bool,
        counts: &SelectionCounts,
    ) -> Result<SyncDecision, RecoveryError> {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let source =
            BallotConfiguration::c2_default(epoch, ballot(0, 0), (0..3).map(r).collect()).unwrap();
        let member = (1u8..3)
            .find(|v| source.fast_set().contains(&r(*v)))
            .unwrap();
        let other = 3 - member;
        let config =
            BallotConfiguration::c2_default(epoch, ballot(1, other), (0..3).map(r).collect())
                .unwrap();
        let (a, d, x, c) = (0u64, 5, 10, 15);
        let mut held = alloc::vec![
            entry(a, Phase::Accept, Vec::new(), 1),
            entry(x, Phase::Accept, alloc::vec![id(d)], 1),
        ];
        let without_payload = |e: ReportEntry| ReportEntry {
            payload_present: false,
            ..e
        };
        if let Beside::Reproposal = beside {
            held.push(entry(26, Phase::Accept, alloc::vec![id(21)], 2));
        }
        let mut of_member = held.clone();
        of_member.push(entry(c, Phase::PreAccept, alloc::vec![id(x)], 1));
        let mut of_other = held;
        if !dropped {
            of_other.push(entry(d, Phase::PreAccept, Vec::new(), 4));
        }
        match beside {
            Beside::Payload => {
                of_member.push(without_payload(entry(31, Phase::Accept, Vec::new(), 3)));
            }
            Beside::Reproposal => {
                of_other.push(without_payload(entry(21, Phase::PreAccept, Vec::new(), 3)));
            }
        }
        let report = |replica: u8, entries: Vec<ReportEntry>| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, other),
            committed_ballot: ballot(0, 0),
            entries,
        };
        select_counted(
            &config,
            &[report(member, of_member), report(other, of_other)],
            |_, _| false,
            |_| None,
            &HoldsPayloads(alloc::vec![id(d)]),
            SelectionRules {
                leave_out_unheld: true,
                decide_nothing: true,
            },
            true,
            counts,
        )
    }

    /// Condition 5 outside the gap shape (#335 review): where the order
    /// check dropped C behind D, which no report holds and the candidate
    /// holds undecided, the rule decides nothing in the payload or the
    /// re-proposal shape either, and the selection kept off is counted:
    /// the payload shape fails as `HalfInitialized`, as it does without
    /// the rule, and the re-proposal goes out with no value decided.
    /// With D held by a report nothing is dropped, and the same command is
    /// decided as nothing: the control. The drop is read from this
    /// selection's own count, not the total the counts carry in: with
    /// earlier drops counted, the control decides as before.
    #[test]
    fn a_drop_behind_an_unreported_command_keeps_the_rule_off_in_every_shape() {
        for beside in [Beside::Payload, Beside::Reproposal] {
            let counts = SelectionCounts::default();
            match (beside, the_known_gap_beside(beside, true, &counts)) {
                (Beside::Payload, Err(RecoveryError::HalfInitialized { command, .. })) => {
                    assert_eq!(command, id(beside.command()));
                }
                (Beside::Reproposal, Ok(kept)) => {
                    assert!(!beside.decided_nothing(&kept), "{kept:?}");
                    assert!(kept.reproposed.contains(&id(beside.command())));
                    assert!(kept.nothing.is_empty(), "{kept:?}");
                }
                (_, other) => panic!("{other:?}"),
            }
            assert_eq!(counts.unreported_undecided.get(), 1);
            assert_eq!(
                (counts.kept_by_drop.get(), counts.decided_nothing.get()),
                (1, 0)
            );
            let counts = SelectionCounts::default();
            let decided = the_known_gap_beside(beside, false, &counts).expect("selected");
            assert!(beside.decided_nothing(&decided), "{decided:?}");
            assert_eq!(
                (counts.kept_by_drop.get(), counts.decided_nothing.get()),
                (0, 1)
            );
            let counts = SelectionCounts::default();
            counts.unreported_undecided.set(3);
            let decided = the_known_gap_beside(beside, false, &counts).expect("selected");
            assert!(beside.decided_nothing(&decided), "{decided:?}");
            assert_eq!(counts.unreported_undecided.get(), 3);
            assert_eq!(
                (counts.kept_by_drop.get(), counts.decided_nothing.get()),
                (0, 1)
            );
        }
    }

    /// Condition 2 (#335 review): an entry at COMMIT or executed is never
    /// decided as nothing, whatever the reports hold of its payload. The
    /// selection never gets here with one whose payload no report holds:
    /// the tripwire stops a debug build first, so the rule is called on
    /// the entry directly. The same entry at ACCEPT is decided as
    /// nothing: the control.
    #[test]
    fn an_entry_at_commit_or_executed_is_never_decided_as_nothing() {
        let d = id(5);
        let config = BallotConfiguration::c2_default(
            ConfigurationEpoch::new(1).unwrap(),
            ballot(1, 0),
            (0..3).map(r).collect(),
        )
        .unwrap();
        let report = |replica: u8| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, 0),
            committed_ballot: ballot(0, 0),
            entries: alloc::vec![entry(5, Phase::Accept, Vec::new(), 1)],
        };
        let selected = select_counted(
            &config,
            &[report(0), report(1)],
            |_, _| false,
            |_| None,
            &|_: &CommandId| false,
            SelectionRules::default(),
            false,
            &SelectionCounts::default(),
        )
        .unwrap();
        let facts = Some(Digest32([0x5a; 32]));
        for (phase, nothing) in [
            (Phase::Accept, true),
            (Phase::Commit, false),
            (Phase::Executed, false),
        ] {
            let mut entries = selected.entries.clone();
            let e = entries.get_mut(&d).expect("selected");
            e.phase = phase;
            e.admission = facts;
            let counts = SelectionCounts::default();
            decide_nothing(
                &mut entries,
                &mut BTreeSet::new(),
                &mut BTreeSet::new(),
                &[],
                &BTreeSet::new(),
                &|_: &CommandId, _| false,
                &|_: &CommandId| false,
                false,
                &counts,
            )
            .unwrap();
            assert_eq!(
                entries[&d].admission == Some(NOTHING_ADMISSION),
                nothing,
                "{phase:?}"
            );
            assert_eq!(counts.decided_nothing.get(), u64::from(nothing));
        }
    }

    /// task-d125: the rule never decides a COMMIT entry's dependency as
    /// nothing, re-proposed (seed 19/3/507's shape) or a gap no report
    /// holds. It was decided with the entry, so deciding it as nothing
    /// would decide it twice; the selection is left as it is, and the
    /// candidate refuses it as `Behind` (`Follower::selection_gap`). The
    /// same dependency of an ACCEPT entry is decided as nothing: the
    /// control.
    #[test]
    fn a_dependency_of_a_commit_entry_is_never_decided_as_nothing() {
        let (x, y) = (id(5), id(9));
        for (phase, nothing) in [
            (Phase::Accept, true),
            (Phase::Commit, false),
            (Phase::Executed, false),
        ] {
            for reproposal in [true, false] {
                let mut entries: BTreeMap<CommandId, SyncEntry> = [(
                    y,
                    SyncEntry {
                        command: y,
                        phase,
                        deps: alloc::vec![x],
                        path: Digest32([3; 32]),
                        paths: alloc::vec![(alloc::vec![2], Digest32([3; 32]))],
                        seqnum: 2,
                        admission: None,
                    },
                )]
                .into();
                let before = entries.clone();
                let mut reproposed: BTreeSet<CommandId> = BTreeSet::new();
                if reproposal {
                    reproposed.insert(x);
                }
                let mut decided = BTreeSet::new();
                let counts = SelectionCounts::default();
                // A report holds the entry's own payload: only `x` is in
                // question.
                decide_nothing(
                    &mut entries,
                    &mut reproposed,
                    &mut decided,
                    &[],
                    &BTreeSet::from([y]),
                    &|_: &CommandId, _| false,
                    &|_: &CommandId| false,
                    false,
                    &counts,
                )
                .unwrap();
                let shape = if reproposal { "re-proposal" } else { "gap" };
                assert_eq!(decided.contains(&x), nothing, "{phase:?}, {shape}");
                assert_eq!(
                    reproposed.contains(&x),
                    nothing || reproposal,
                    "{phase:?}, {shape}"
                );
                assert_eq!(counts.decided_nothing.get(), u64::from(nothing));
                assert_eq!(entries, before, "{phase:?}, {shape}");
            }
        }
    }

    /// The known gap's shape where the candidate executed and forgot D
    /// and holds nothing else decided: the selection is bound (D is
    /// committed at the candidate), and C is re-proposed. Rightly: the
    /// candidate executed everything D reaches, and not A, so A runs after
    /// D at every voter, and C with {X} does not reach A through D.
    #[test]
    fn a_fast_candidate_behind_a_dependency_only_the_candidate_decided_is_reproposed() {
        let counts = SelectionCounts::default();
        let decision = a_fast_candidate_behind_an_unheld_dependency(
            false,
            &ExecutedInOrder(alloc::vec![id(5)]),
            &counts,
        );
        assert!(decision.reproposed.contains(&id(15)), "C re-proposed");
        assert!(!decision.entries.contains_key(&id(15)), "C not kept");
        // No report holds D, and the candidate holds it decided.
        assert_eq!(
            (counts.unreported.get(), counts.unreported_undecided.get()),
            (1, 0)
        );
    }

    /// The same, where the candidate also executed A, before D: its own
    /// order says A ran before D, so C with {X} follows A through D, and
    /// C is kept with the dependencies it was learned with.
    #[test]
    fn a_fast_candidate_behind_a_dependency_the_candidate_executed_after_a_is_kept() {
        let counts = SelectionCounts::default();
        let decision = a_fast_candidate_behind_an_unheld_dependency(
            false,
            &ExecutedInOrder(alloc::vec![id(0), id(5)]),
            &counts,
        );
        let kept = decision.entries.get(&id(15)).map(|e| e.deps.clone());
        assert_eq!(kept, Some(alloc::vec![id(10)]), "C kept with {{X}}");
        assert_eq!(
            (counts.unreported.get(), counts.unreported_undecided.get()),
            (0, 0)
        );
    }

    /// What any rule that closes the gap above must still do. No report
    /// holds D, and A follows X as well: the source leader ordered D, X,
    /// A, C, and the member pre-accepted C after X before it took A. Every
    /// reporter may have executed and forgotten D, so D orders nothing
    /// between A and C, and kept with {X}, C would be unordered against A.
    /// So C is re-proposed after the recovered order, A included.
    #[test]
    fn a_candidate_beside_an_adopted_command_that_follows_the_same_unheld_dependency_is_reproposed()
    {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let source =
            BallotConfiguration::c2_default(epoch, ballot(0, 0), (0..3).map(r).collect()).unwrap();
        let member = (1u8..3)
            .find(|v| source.fast_set().contains(&r(*v)))
            .unwrap();
        let other = 3 - member;
        let config =
            BallotConfiguration::c2_default(epoch, ballot(1, other), (0..3).map(r).collect())
                .unwrap();
        // All on one key.
        let (a, d, x, c) = (0u64, 5, 10, 15);
        let held = alloc::vec![
            entry(x, Phase::Accept, alloc::vec![id(d)], 1),
            entry(a, Phase::Accept, alloc::vec![id(x)], 1),
        ];
        let mut of_member = held.clone();
        of_member.push(entry(c, Phase::PreAccept, alloc::vec![id(x)], 1));
        let report = |replica: u8, entries: Vec<ReportEntry>| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, other),
            committed_ballot: ballot(0, 0),
            entries,
        };
        let decision = select_counted(
            &config,
            &[report(member, of_member), report(other, held)],
            |_, _| false,
            |_| None,
            &|_: &CommandId| false,
            SelectionRules::default(),
            false,
            &SelectionCounts::default(),
        )
        .unwrap();
        assert!(!decision.entries.contains_key(&id(15)), "C not kept");
        assert!(decision.reproposed.contains(&id(15)), "C re-proposed");
        assert!(decision.entries.contains_key(&id(0)), "A adopted");
    }

    /// How the order check settles the known gap's candidate C in
    /// [`beside_a_nothing`], each by a walk that counts no undecided
    /// drop (task-d121's "the rule changes no drop").
    #[derive(Clone, Copy, Debug)]
    enum Walk {
        /// The other reporter holds D undecided, so C waits on D's
        /// re-proposal and is judged on the `lasts` branch. Y, at ACCEPT
        /// at both after D, conflicts with C and waits last on D too, so
        /// C is dropped, and its walk stops at D, which a report holds.
        Lasts,
        /// No report holds D, and the candidate executed it: the walk
        /// stops at a command the candidate holds decided. Where it also
        /// executed A before D, `executed_before` keeps C.
        ExecutedBefore { a_first: bool },
        /// No report holds D, and the candidate holds it undecided: the
        /// drop condition 5 reads.
        Unreported,
    }

    /// The known gap's shape, C settled by `walk`, with D2 beside it on
    /// a key of its own: an acceptance at the member whose payload no
    /// report holds (the payload shape), which the rule decides as
    /// nothing unless `supply` supplies its payload.
    fn beside_a_nothing(
        walk: Walk,
        supply: bool,
        rules: SelectionRules,
        counts: &SelectionCounts,
    ) -> Result<SyncDecision, RecoveryError> {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let source =
            BallotConfiguration::c2_default(epoch, ballot(0, 0), (0..3).map(r).collect()).unwrap();
        let member = (1u8..3)
            .find(|v| source.fast_set().contains(&r(*v)))
            .unwrap();
        let other = 3 - member;
        let config =
            BallotConfiguration::c2_default(epoch, ballot(1, other), (0..3).map(r).collect())
                .unwrap();
        // A, D, X, C and Y on one key; D2 on another.
        let (a, d, x, c, y, d2) = (0u64, 5, 10, 15, 20, 31);
        let mut held = alloc::vec![
            entry(a, Phase::Accept, Vec::new(), 1),
            entry(x, Phase::Accept, alloc::vec![id(d)], 1),
        ];
        if let Walk::Lasts = walk {
            held.push(entry(y, Phase::Accept, alloc::vec![id(d)], 1));
        }
        let mut of_member = held.clone();
        of_member.push(entry(c, Phase::PreAccept, alloc::vec![id(x)], 1));
        of_member.push(ReportEntry {
            payload_present: false,
            ..entry(d2, Phase::Accept, Vec::new(), 3)
        });
        let mut of_other = held;
        if let Walk::Lasts = walk {
            of_other.push(entry(d, Phase::PreAccept, Vec::new(), 4));
        }
        let executed = match walk {
            Walk::ExecutedBefore { a_first: true } => alloc::vec![id(a), id(d)],
            Walk::ExecutedBefore { a_first: false } => alloc::vec![id(d)],
            Walk::Lasts | Walk::Unreported => Vec::new(),
        };
        let report = |replica: u8, entries: Vec<ReportEntry>| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, other),
            committed_ballot: ballot(0, 0),
            entries,
        };
        select_counted(
            &config,
            &[report(member, of_member), report(other, of_other)],
            |command, _| supply && *command == id(d2),
            |_| None,
            &ExecutedInOrder(executed),
            rules,
            rules.decide_nothing,
            counts,
        )
    }

    /// The rule changes no drop (task-d121, C5b). Where the rule decides
    /// D2 as nothing while the order check settles C by a walk that
    /// counts no undecided drop, the selection drops and keeps the same
    /// candidates, with the same dependencies, as the same reports with
    /// D2's payload supplied, which the rule leaves alone: C dropped on
    /// the `lasts` branch, dropped behind a command the candidate holds
    /// decided, and kept by `executed_before`. Only D2's admission
    /// differs. The rule runs after the order check, and these pin that
    /// it leaves what the check decided as it was.
    #[test]
    fn the_rule_changes_no_drop_of_the_order_check() {
        let rules = SelectionRules {
            leave_out_unheld: true,
            decide_nothing: true,
        };
        let (c, d2) = (id(15), id(31));
        for (walk, kept) in [
            (Walk::Lasts, false),
            (Walk::ExecutedBefore { a_first: false }, false),
            (Walk::ExecutedBefore { a_first: true }, true),
        ] {
            let counts = SelectionCounts::default();
            let ruled = beside_a_nothing(walk, false, rules, &counts)
                .unwrap_or_else(|e| panic!("{walk:?}: {e:?}"));
            assert_eq!(
                ruled.entries[&d2].admission,
                Some(NOTHING_ADMISSION),
                "{walk:?}: D2 not decided as nothing"
            );
            assert_eq!(
                (
                    counts.unreported_undecided.get(),
                    counts.kept_by_drop.get(),
                    counts.decided_nothing.get()
                ),
                (0, 0, 1),
                "{walk:?}"
            );
            assert_eq!(
                ruled.entries.get(&c).map(|e| e.deps.clone()),
                kept.then(|| alloc::vec![id(10)]),
                "{walk:?}: C"
            );
            assert_eq!(ruled.reproposed.contains(&c), !kept, "{walk:?}: C");
            let supplied_counts = SelectionCounts::default();
            let supplied = beside_a_nothing(walk, true, rules, &supplied_counts)
                .unwrap_or_else(|e| panic!("{walk:?}, supplied: {e:?}"));
            assert_ne!(
                supplied.entries[&d2].admission,
                Some(NOTHING_ADMISSION),
                "{walk:?}: D2 decided as nothing with its payload supplied"
            );
            assert_eq!(supplied_counts.decided_nothing.get(), 0, "{walk:?}");
            assert_eq!(
                (
                    supplied_counts.unreported.get(),
                    supplied_counts.unreported_undecided.get()
                ),
                (counts.unreported.get(), counts.unreported_undecided.get()),
                "{walk:?}: the drops counted"
            );
            let mut as_supplied = ruled.entries.clone();
            as_supplied.get_mut(&d2).expect("D2 selected").admission =
                supplied.entries[&d2].admission;
            assert_eq!(as_supplied, supplied.entries, "{walk:?}: the entries");
            assert_eq!(ruled.reproposed, supplied.reproposed, "{walk:?}");
            assert_eq!(ruled.nothing, supplied.nothing, "{walk:?}");
        }
    }

    /// What condition 5 reads is there because the rule moves the
    /// `HalfInitialized` check after the order check (task-d121). Where
    /// it stands without the rule, the known gap's selection with D2's
    /// payload held by no report fails before the order check runs, and
    /// counts no drop. With the rule it fails as well, condition 5
    /// keeping the rule off, but only once the drop is counted.
    #[test]
    fn the_half_initialized_check_where_it_stood_counts_no_drop() {
        let d2 = id(31);
        for (rules, counted) in [
            (
                SelectionRules {
                    leave_out_unheld: true,
                    decide_nothing: false,
                },
                (0, 0),
            ),
            (
                SelectionRules {
                    leave_out_unheld: true,
                    decide_nothing: true,
                },
                (1, 1),
            ),
        ] {
            let counts = SelectionCounts::default();
            match beside_a_nothing(Walk::Unreported, false, rules, &counts) {
                Err(RecoveryError::HalfInitialized { command, .. }) => assert_eq!(command, d2),
                other => panic!("{rules:?}: {other:?}"),
            }
            assert_eq!(
                (counts.unreported_undecided.get(), counts.kept_by_drop.get()),
                counted,
                "{rules:?}"
            );
            assert_eq!(counts.decided_nothing.get(), 0, "{rules:?}");
        }
    }

    /// A takeover whose candidates are all dropped, the counting walk's
    /// worst shape (#309 review): `accepted` commands at ACCEPT chained on
    /// one key, X at ACCEPT after all but the last of them and naming a D
    /// no report holds, and `dropped` candidates the fast-set member alone
    /// pre-accepted after X. Each candidate's closure misses the last
    /// accepted command, so the order check drops it, and the counting
    /// walk reads the whole chain from it (task-d119). The steps the
    /// selection takes, the candidates it re-proposed, and the ones the
    /// walk counted behind D.
    fn dropped_work(accepted: u64, dropped: u64) -> (u64, usize, u64) {
        let epoch = ConfigurationEpoch::new(1).unwrap();
        let source =
            BallotConfiguration::c2_default(epoch, ballot(0, 0), (0..3).map(r).collect()).unwrap();
        let member = (1u8..3)
            .find(|v| source.fast_set().contains(&r(*v)))
            .unwrap();
        let other = 3 - member;
        let config =
            BallotConfiguration::c2_default(epoch, ballot(1, other), (0..3).map(r).collect())
                .unwrap();
        // Every command on key 0.
        let on_key = |i: u64| 5 * i;
        let (d, x) = (on_key(accepted), on_key(accepted + 1));
        let mut held: Vec<ReportEntry> = (0..accepted)
            .map(|i| {
                let deps = (i > 0).then(|| id(on_key(i - 1))).into_iter().collect();
                entry(on_key(i), Phase::Accept, deps, 1)
            })
            .collect();
        held.push(entry(
            x,
            Phase::Accept,
            alloc::vec![id(d), id(on_key(accepted - 2))],
            1,
        ));
        let mut of_member = held.clone();
        let candidates: Vec<u64> = (0..dropped).map(|j| on_key(accepted + 2 + j)).collect();
        for c in &candidates {
            of_member.push(entry(*c, Phase::PreAccept, alloc::vec![id(x)], 1));
        }
        let report = |replica: u8, entries: Vec<ReportEntry>| RecoveryReport {
            replica: r(replica),
            ballot: ballot(1, other),
            committed_ballot: ballot(0, 0),
            entries,
        };
        let counts = SelectionCounts::default();
        let decision = select_counted(
            &config,
            &[report(member, of_member), report(other, held)],
            |_, _| false,
            |_| None,
            &|_: &CommandId| false,
            SelectionRules::default(),
            false,
            &counts,
        )
        .unwrap();
        let reproposed = candidates
            .iter()
            .filter(|c| decision.reproposed.contains(&id(**c)))
            .count();
        (
            counts.work.get(),
            reproposed,
            counts.unreported_undecided.get(),
        )
    }

    /// The counting walk's steps are the selection's work (#309 review).
    /// In its worst shape the walk reads the whole chain once a dropped
    /// candidate, `accepted + 1` steps; the order check already reads it
    /// about eleven times a candidate there (84,074 steps at 250 accepted
    /// and 30 dropped without the walk, 91,604 with it). The steps grow
    /// linearly in the commands reported, under a bound of sixteen walks
    /// of the selection a candidate. (At 2,000 accepted the selection
    /// passes [`MAX_REPORT_ENTRIES`] and re-proposes none of them.)
    #[test]
    fn a_takeover_that_drops_its_candidates_counts_their_walks_as_work() {
        const DROPPED: u64 = 30;
        let mut before = None;
        for accepted in [125, 250, 500, 1_000] {
            let (steps, reproposed, behind_d) = dropped_work(accepted, DROPPED);
            assert_eq!(reproposed as u64, DROPPED, "every candidate dropped");
            assert_eq!(behind_d, DROPPED, "every walk reached D");
            let bound = 16 * DROPPED * (accepted + DROPPED);
            assert!(
                steps <= bound,
                "{steps} steps over {accepted} accepted, bound {bound}"
            );
            // The walk's own steps, pinned (#310 review): the order check
            // takes 84,074 here, and each dropped candidate's walk reads
            // the chain once, `accepted + 1` steps. Left uncounted, the
            // bounds above still hold.
            if accepted == 250 {
                assert_eq!(
                    steps,
                    84_074 + DROPPED * (accepted + 1),
                    "the counting walk's steps over {accepted} accepted"
                );
            }
            if let Some(half) = before {
                assert!(
                    steps * 10 <= half * 21,
                    "{steps} steps over {accepted} accepted, {half} over half as many"
                );
            }
            before = Some(steps);
        }
    }

    /// The cost a pass still has (task-d108 review): each pass judges every
    /// candidate against the selection, so the steps grow with candidates
    /// times entries. Pinned so: at a fixed 500 commits, doubling the
    /// pre-acceptances about doubles the steps, and never more than a few
    /// walks of the selection per candidate.
    #[test]
    fn a_takeover_selects_in_steps_linear_in_the_candidates_times_the_entries() {
        const COMMITS: u64 = 500;
        for undecided in [false, true] {
            let mut before = None;
            for pre_accepted in [30u64, 60, 120, 240] {
                let (steps, adopted) = work(&reports(COMMITS, pre_accepted, undecided));
                assert_eq!(
                    adopted as u64, pre_accepted,
                    "every pre-acceptance is adopted"
                );
                let bound = 4 * (pre_accepted + 1) * (COMMITS + pre_accepted);
                assert!(
                    steps <= bound,
                    "{steps} steps at {pre_accepted} pre-acceptances (undecided {undecided}), bound {bound}"
                );
                if let Some(half) = before {
                    assert!(
                        steps * 10 <= half * 21,
                        "{steps} steps at {pre_accepted} pre-acceptances, {half} at half as many"
                    );
                }
                before = Some(steps);
            }
        }
    }
}
