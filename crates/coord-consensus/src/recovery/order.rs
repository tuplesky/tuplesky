//! Which possible fast decisions a selection keeps (design Section 4.9): the
//! order each was voted for in, against the order of what the selection holds
//! already.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::CommandId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{CandidateDecisions, Checks, FastCandidates, ReportEntry, SyncEntry};
use crate::graph::demoted_path;
use crate::phase::Phase;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use super::proof::*;
#[cfg(verus_keep_ghost)]
use super::selection::*;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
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
///
/// Each pass judges every candidate against the same set, and drops
/// first the failing ones that follow no other failing candidate. A
/// candidate that follows one judged against a set still holding it
/// is judged again once that one is gone: dropped, it is a command the
/// selection re-proposes, and a candidate after it may then pass
/// (task-d33). Dropped in the order the identities sort, the result
/// depended on which of the two came first.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(entries),
        btree_set_inv(from_below),
        is_read(*fast),
        forall|c: CommandId| #[trigger] fast.candidates@.contains_key(c) ==> !entries@.contains_key(c),
    ensures
        btree_set_inv(&r),
        left_by_order(decided, entries@, from_below@, *fast, r@),
))]
pub(super) fn possible_fast_decisions(
    entries: &BTreeMap<CommandId, SyncEntry>,
    from_below: &BTreeSet<CommandId>,
    decided: &impl CandidateDecisions,
    fast: &FastCandidates<'_>,
    counts: &impl Checks,
) -> BTreeSet<CommandId> {
    let undecided = not_decided(&fast.by_report, decided);
    let orders = Orders {
        entries,
        from_below,
        fast,
        held: held_undecided(&fast.by_report, &undecided),
        undecided,
        dependents: dependents(entries, fast, counts),
    };
    let mut kept = all_candidates(fast);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            orders.inv(),
            orders.reads(entries@, from_below@, *fast),
            orders.on().told_by(decided),
            btree_set_inv(&kept),
            kept@.subset_of(fast.candidates@.dom()),
            keeps(orders.on(), decided, kept@),
        decreases kept@.len(),
    ))]
    loop {
        let (failing, path_only) = orders.failing(&kept, decided, counts);
        if failing.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_left_by_order(orders, decided, entries@, from_below@, *fast, kept@);
            }
            return kept;
        }
        let dropped = orders.dropped_first(&kept, &failing, counts);
        orders.count_dropped(&kept, &dropped, &path_only, decided, counts);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_fewer(kept@, dropped@);
            assert forall|others: Set<CommandId>| #[trigger]
                orders.on().never_drops(decided, others) implies others.subset_of(
                kept@.difference(dropped@.to_set()),
            ) by {
                assert forall|c: CommandId| #[trigger] others.contains(c) implies kept@.contains(c)
                    && !dropped@.contains(c) by {
                    assert(orders.on().fails(decided, kept@, failing@));
                }
            }
        }
        kept = without(kept, &dropped);
    }
}

/// The commands of the candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(&fast.candidates),
    ensures
        btree_set_inv(&r),
        r@ == fast.candidates@.dom(),
))]
fn all_candidates(fast: &FastCandidates<'_>) -> BTreeSet<CommandId> {
    let mut kept: BTreeSet<CommandId> = BTreeSet::new();
    let listed = fast.candidates.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(fast.candidates@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            listing(fast.candidates@, iter.seq()),
            btree_set_inv(&kept),
            kept@ == names(iter.seq().take(iter.index())).to_set(),
            iter.index() == iter.seq().len() ==> kept@ == fast.candidates@.dom(),
    ))]
    for (c, _) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(fast.candidates@, iter.seq(), iter.index());
        }
        kept.insert(*c);
    }
    kept
}

/// `kept`, without `dropped`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(&kept),
    ensures
        btree_set_inv(&r),
        r@ == kept@.difference(dropped@.to_set()),
))]
fn without(kept: BTreeSet<CommandId>, dropped: &[CommandId]) -> BTreeSet<CommandId> {
    let mut left = kept;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == dropped@,
            btree_set_inv(&left),
            left@ == kept@.difference(dropped@.take(iter.index()).to_set()),
    ))]
    for c in dropped {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(dropped@, iter.index());
            assert(kept@.difference(dropped@.take(iter.index() + 1).to_set())
                =~= kept@.difference(dropped@.take(iter.index()).to_set()).remove(*c));
        }
        left.remove(c);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(dropped@.take(dropped@.len() as int) =~= dropped@);
    }
    left
}

/// The commands some report has a record of that the candidate did not
/// decide.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        forall|i: int| #![trigger by_report@[i]]
            0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
    ensures
        btree_set_inv(&r),
        answered(decided, records_of(by_report@), by_report@.len() as int, r@),
))]
fn not_decided(
    by_report: &[BTreeMap<CommandId, &ReportEntry>],
    decided: &impl CandidateDecisions,
) -> BTreeSet<CommandId> {
    let mut asked: BTreeSet<CommandId> = BTreeSet::new();
    let mut undecided: BTreeSet<CommandId> = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == by_report@,
            btree_set_inv(&asked),
            btree_set_inv(&undecided),
            forall|i: int| #![trigger by_report@[i]]
                0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
            asked_all(decided, asked@, undecided@),
            forall|c: CommandId|
                #![trigger asked@.contains(c)]
                #![trigger reported_in(records_of(by_report@), iter.index(), c)]
                asked@.contains(c) <==> reported_in(records_of(by_report@), iter.index(), c),
    ))]
    for records in by_report {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(*records == by_report@[iter.index()]);
            lemma_reported_next(records_of(by_report@), iter.index());
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = asked@;
        }
        let listed = records.iter();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listing(records@, listed.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                listing(records@, iter.seq()),
                btree_set_inv(&asked),
                btree_set_inv(&undecided),
                asked_all(decided, asked@, undecided@),
                asked@ == before.union(names(iter.seq().take(iter.index())).to_set()),
                iter.index() == iter.seq().len() ==> asked@ == before.union(records@.dom()),
        ))]
        for (c, _) in listed {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_named_next(records@, iter.seq(), iter.index());
            }
            if asked.insert(*c) && !decided.decided(c) {
                undecided.insert(*c);
            }
        }
    }
    undecided
}

/// Those of `undecided` that a report holds below COMMIT, the first record of
/// each that the report lists read.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        forall|i: int| #![trigger by_report@[i]]
            0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
        btree_set_inv(undecided),
    ensures
        btree_set_inv(&r),
        forall|c: CommandId| #[trigger] r@.contains(c)
            <==> held_in(records_of(by_report@), undecided@, by_report@.len() as int, c),
))]
fn held_undecided(
    by_report: &[BTreeMap<CommandId, &ReportEntry>],
    undecided: &BTreeSet<CommandId>,
) -> BTreeSet<CommandId> {
    let mut held: BTreeSet<CommandId> = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == by_report@,
            btree_set_inv(&held),
            btree_set_inv(undecided),
            forall|i: int| #![trigger by_report@[i]]
                0 <= i < by_report@.len() ==> btree_map_inv(&by_report@[i]),
            forall|c: CommandId| #[trigger] held@.contains(c)
                <==> held_in(records_of(by_report@), undecided@, iter.index(), c),
    ))]
    for records in by_report {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(*records == by_report@[iter.index()]);
            lemma_held_next(records_of(by_report@), undecided@, iter.index());
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = held@;
        }
        let listed = records.iter();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listing(records@, listed.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                listing(records@, iter.seq()),
                btree_set_inv(&held),
                btree_set_inv(undecided),
                forall|c: CommandId| #[trigger] held@.contains(c) <==> before.contains(c)
                    || names(iter.seq().take(iter.index())).to_set().contains(c)
                        && holds_undecided(records@, undecided@, c),
                iter.index() == iter.seq().len() ==> forall|c: CommandId| #[trigger]
                    held@.contains(c) <==> before.contains(c)
                        || holds_undecided(records@, undecided@, c),
        ))]
        for (c, e) in listed {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_named_next(records@, iter.seq(), iter.index());
            }
            if e.phase < Phase::Commit && undecided.contains(c) {
                held.insert(*c);
            }
        }
    }
    held
}

/// The commands each command is a dependency of, over the selected
/// entries and every candidate. A pass reads it through the entries and
/// the candidates it still keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_map_inv(entries),
        btree_map_inv(&fast.candidates),
        forall|c: CommandId| #[trigger] fast.candidates@.contains_key(c) ==> !entries@.contains_key(c),
    ensures
        btree_map_inv(&r),
        under(
            all_deps(entries@, *fast),
            entries@.dom().union(fast.candidates@.dom()),
            r@,
        ),
))]
fn dependents(
    entries: &BTreeMap<CommandId, SyncEntry>,
    fast: &FastCandidates<'_>,
    counts: &impl Checks,
) -> BTreeMap<CommandId, Vec<CommandId>> {
    let mut dependents: BTreeMap<CommandId, Vec<CommandId>> = BTreeMap::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost deps = all_deps(entries@, *fast);
    }
    let listed = entries.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(entries@, listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            listing(entries@, iter.seq()),
            deps == all_deps(entries@, *fast),
            btree_map_inv(&dependents),
            under(deps, names(iter.seq().take(iter.index())).to_set(), dependents@),
            iter.index() == iter.seq().len() ==> under(deps, entries@.dom(), dependents@),
    ))]
    for (u, e) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(entries@, iter.seq(), iter.index());
        }
        depend(&mut dependents, *u, &e.deps, counts);
    }
    let listed = fast.candidates.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listing(fast.candidates@, listed.remaining());
        assert(entries@.dom().union(names(listed.remaining().take(0)).to_set()) =~= entries@.dom());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            listing(fast.candidates@, iter.seq()),
            deps == all_deps(entries@, *fast),
            forall|c: CommandId| #[trigger] fast.candidates@.contains_key(c)
                ==> !entries@.contains_key(c),
            btree_map_inv(&dependents),
            under(
                deps,
                entries@.dom().union(names(iter.seq().take(iter.index())).to_set()),
                dependents@,
            ),
            iter.index() == iter.seq().len() ==> names(iter.seq().take(iter.index())).to_set()
                == fast.candidates@.dom(),
    ))]
    for (u, (e, _)) in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_named_next(fast.candidates@, iter.seq(), iter.index());
            let read = names(iter.seq().take(iter.index())).to_set();
            assert(entries@.dom().union(read.insert(*u)) =~= entries@.dom().union(read).insert(*u));
        }
        depend(&mut dependents, *u, &e.deps, counts);
    }
    dependents
}

/// Lists `u` under each of `deps`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(dependents)),
    ensures
        btree_map_inv(final(dependents)),
        forall|read: Set<CommandId>, all: Graph| #[trigger] under(all, read, old(dependents)@)
            && !read.contains(u) && all(u) == Some(deps@)
            ==> under(all, read.insert(u), final(dependents)@),
))]
fn depend(
    dependents: &mut BTreeMap<CommandId, Vec<CommandId>>,
    u: CommandId,
    deps: &[CommandId],
    counts: &impl Checks,
) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = dependents@;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == deps@,
            btree_map_inv(dependents),
            lists_too(before, u, deps@.take(iter.index()), dependents@),
    ))]
    for d in deps {
        counts.step();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost so_far = dependents@;
        }
        let mut under = dependents.remove(d).unwrap_or_default();
        under.push(u);
        dependents.insert(*d, under);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_lists_one(before, u, deps@, iter.index(), so_far, dependents@);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(deps@.take(deps@.len() as int) =~= deps@);
        assert forall|read: Set<CommandId>, all: Graph| #[trigger] under(all, read, before)
            && !read.contains(u) && all(u) == Some(deps@) implies under(
            all,
            read.insert(u),
            dependents@,
        ) by {
            lemma_under_next(all, read, u, deps@, before, dependents@);
        }
    }
}

/// What a walk follows from a command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
enum Through {
    /// The dependencies the selection gives it, as an entry or as a
    /// candidate still kept. A kept candidate is selected with the
    /// dependencies it was reported with, and every pass judges each
    /// candidate against the candidates that pass keeps, so the order read
    /// through one is the order the selection ends with (#130 review). Read
    /// through the entries alone, a command adopted after a candidate that
    /// follows another was not seen to follow that other one.
    Selection,
    /// The commands of the selection that depend on it.
    Dependents,
    /// The member's own record: its order, which a path digests.
    ///
    /// The walk stops at a command the selection holds decided (task-d78).
    /// The member's record of such a command can be its own pre-acceptance,
    /// which a leader synchronization since re-based its log past: the
    /// record keeps the dependencies it was pre-accepted with, while the
    /// decision ordered the command after others. What the record names
    /// behind it was never in the leader's order before the candidate, so it
    /// says nothing of the member's path for that. Walked through, it reached
    /// a command no ballot decided and dropped a fast decision, which was
    /// re-proposed under other dependencies (protocol_sim row 4, three
    /// voters, seed 720, with half the acknowledgements to followers lost
    /// and catch-up on). [`Through::Executed`] reads the same record the same
    /// way for the order check (task-d71).
    ///
    /// Through a command the selection holds at ACCEPT, the walk follows
    /// the acceptance's dependencies where the member's record of the
    /// command carries the acceptance's path (task-d123). The walk reads
    /// the member's records as evidence of the chain the candidate's path
    /// digests, not of their dependency sets: a path digests a key's
    /// synchronized digest chained with command identities, never
    /// dependencies, and a member can hold the leader's path for a command
    /// under dependencies of its own (task-d34). The acceptance is the
    /// leader's order, since a ballot proposes a command once (Section 4.8,
    /// condition 3). With the same path, the member's chain through the
    /// command is the leader's, and what its record adds names the key's
    /// latest command as the member then held it, kept on a command set
    /// aside or never appended. The leader orders such a command after this
    /// one or never (Section 4.7), and where before the candidate, the
    /// candidate's own dependencies reach it through the selection
    /// ([`Through::Awaited`]). Walked through, the record reached a
    /// candidate the order check dropped, and dropped the one after it,
    /// which a fast quorum had learned: it was re-proposed under other
    /// dependencies (protocol_sim row 5, three voters, seed 771, with every
    /// acknowledgement to followers lost; row 21, three voters, seed 469,
    /// with three in four lost, catch-up off; both found with task-d121's
    /// rule on, and both selections the same with it off). A record under
    /// another path is the member's own order there, and is still walked.
    ///
    /// This rests on one conflict key per domain, which every machine
    /// runs (`CONSERVATIVE_KEY`). Under a finer conflict predicate a
    /// record's path can differ on a key the candidate does not share, and
    /// the check must be re-derived per key (`known_gap_` in
    /// `tests/model.rs`).
    ///
    /// A record a Sync demoted is walked like any other: the path check
    /// passes the demoted command itself, and reads what its record
    /// names behind it. The selection can also hold that command at ACCEPT
    /// under the demoted path, where a plain acceptance kept the path of
    /// the demoted record it was taken over. The walk then follows the
    /// acceptance's dependencies, not the record's, and that is the
    /// intended reading:
    /// - A demoted record is "a pre-acceptance of an earlier ballot, and no
    ///   order the source ballot's leader gave" ([`Through::Behind`]), which
    ///   is why that walk does not go through it.
    /// - An acceptance's dependencies are an order a ballot's leader gave,
    ///   whatever path it kept, since a ballot proposes a command once
    ///   (Section 4.8, condition 3).
    /// - Read through the acceptance, the walk can only keep more. A wrong
    ///   keep is caught by the order and cycle checks the candidate still
    ///   passes; a wrong drop is not.
    ///
    /// Pinned by
    /// `an_acceptance_and_a_record_both_demoted_are_read_through_the_acceptance`.
    Member(usize),
    /// The member's own record, but through what the selection holds, the
    /// dependencies the selection gives it. It is what the member's order
    /// says the selection executes before a command. The member's record
    /// of a command the selection holds can be stale -- a pre-acceptance
    /// the command was since decided past, under other dependencies -- and
    /// the order it gives never executes (task-d33, protocol_sim row 10,
    /// five voters, seed 67): read through it, an adopted command passed as
    /// ordered before the candidate while the selection ordered both after
    /// the same command. The member's own order stays the evidence of its
    /// path ([`Through::Member`]).
    ///
    /// Past the selection's entries, a member's record is followed only
    /// where it is an order the selection executes: one at ACCEPT or
    /// above (a leader's), a candidate the selection keeps (alike at every
    /// member), or a command the selection re-proposes (chained after the
    /// recovered order). A pre-acceptance of a command the candidate
    /// decided is none of these: the decision is not the record, and what
    /// the walk reached through it alone the candidate need not follow, so
    /// the candidate's executed order over it says nothing (task-d71, #158
    /// review). The command itself is still reached.
    Executed(usize),
    /// The selection, and past it the records of the member of the commands
    /// the selection re-proposes ([`Orders::proposes_again`]).
    Awaited(usize),
    /// The selection, and past it the member's records of commands no ballot
    /// decided, for what a dropped candidate waited on (task-d119).
    ///
    /// Not through a record a Sync demoted: a pre-acceptance of an earlier
    /// ballot, and no order the source ballot's leader gave. A fast decision
    /// at the source counted the leader's record of the candidate, and the
    /// leader ordered the demoted command by its own re-proposal of it, so
    /// what the demoted record names was never part of that decision. The
    /// path check passes the demoted command itself, while
    /// [`Through::Member`] still walks what its record names behind it.
    Behind(usize),
}

/// What [`Orders::judge`] says of a candidate.
#[cfg_attr(verus_keep_ghost, verus_verify)]
struct Verdict {
    /// Every entry goes with the member's order of the candidate.
    ordered: bool,
    /// Everything the member's path digests may have been decided.
    path: bool,
    /// The selection would order the candidate after itself.
    cycle: bool,
}

/// What the order checks read.
#[cfg_attr(verus_keep_ghost, verus_verify)]
struct Orders<'a> {
    /// The selection's entries, before any candidate.
    entries: &'a BTreeMap<CommandId, SyncEntry>,
    /// The entries whose path evidence is a below-source report's.
    from_below: &'a BTreeSet<CommandId>,
    fast: &'a FastCandidates<'a>,
    /// The commands some report has a record of that the candidate did not
    /// decide.
    undecided: BTreeSet<CommandId>,
    /// Those a report holds below COMMIT.
    held: BTreeSet<CommandId>,
    /// Which entries and candidates depend on each command.
    dependents: BTreeMap<CommandId, Vec<CommandId>>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Orders<'a> {
    /// The candidates of `kept` that fail a check, and those of them that
    /// fail the path check alone (task-d123's counts).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            self.on().told_by(decided),
            btree_set_inv(kept),
            kept@.subset_of(self.on().candidates.dom()),
        ensures
            btree_set_inv(&r.0),
            btree_set_inv(&r.1),
            self.on().fails(decided, kept@, r.0@),
    ))]
    fn failing(
        &self,
        kept: &BTreeSet<CommandId>,
        decided: &impl CandidateDecisions,
        counts: &impl Checks,
    ) -> (BTreeSet<CommandId>, BTreeSet<CommandId>) {
        let mut failing: BTreeSet<CommandId> = BTreeSet::new();
        let mut path_only: BTreeSet<CommandId> = BTreeSet::new();
        // The last re-proposal each waits on, found once a pass.
        let mut last: Option<BTreeMap<CommandId, CommandId>> = None;
        let listed = self.fast.candidates.iter();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listing(self.fast.candidates@, listed.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                listing(self.fast.candidates@, iter.seq()),
                self.inv(),
                self.on().told_by(decided),
                btree_set_inv(kept),
                btree_set_inv(&failing),
                btree_set_inv(&path_only),
                self.found_last(kept@, last),
                failing@.subset_of(kept@),
                forall|c: CommandId| #[trigger]
                    names(iter.seq().take(iter.index())).to_set().contains(c) && kept@.contains(c)
                        && !failing@.contains(c) ==> self.on().passes(decided, kept@, c, false),
                forall|c: CommandId| #[trigger] failing@.contains(c)
                    ==> !self.on().passes(decided, kept@, c, true),
                iter.index() == iter.seq().len()
                    ==> names(iter.seq().take(iter.index())).to_set() == self.fast.candidates@.dom(),
        ))]
        for (c, (e, at)) in listed {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_named_next(self.fast.candidates@, iter.seq(), iter.index());
                self.lemma_candidate(*c);
            }
            if !kept.contains(c) {
                continue;
            }
            let member = self.fast.reporters[*at];
            let verdict = self.judge(kept, c, e, member, &mut last, decided, counts);
            if verdict.ordered && verdict.path && !verdict.cycle {
                continue;
            }
            failing.insert(*c);
            if verdict.ordered && !verdict.cycle {
                path_only.insert(*c);
            }
        }
        (failing, path_only)
    }

    /// The failing candidates to drop first: those that follow no other, or
    /// all of them. Failing candidates that all follow one another are a
    /// cycle, with none settled first. They go together.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            btree_set_inv(failing),
            failing@.len() > 0,
            failing@.subset_of(kept@),
            kept@.subset_of(self.on().candidates.dom()),
        ensures
            r@.len() > 0,
            forall|c: CommandId| #[trigger] r@.contains(c)
                <==> self.on().drops(kept@, failing@, c),
    ))]
    fn dropped_first(
        &self,
        kept: &BTreeSet<CommandId>,
        failing: &BTreeSet<CommandId>,
        counts: &impl Checks,
    ) -> Vec<CommandId> {
        let mut settled: Vec<CommandId> = Vec::new();
        let mut all: Vec<CommandId> = Vec::new();
        let listed = self.fast.candidates.iter();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listing(self.fast.candidates@, listed.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                listing(self.fast.candidates@, iter.seq()),
                self.inv(),
                btree_set_inv(kept),
                btree_set_inv(failing),
                failing@.subset_of(kept@),
                all@.to_set() == names(iter.seq().take(iter.index())).to_set().intersect(failing@),
                forall|c: CommandId| #[trigger] settled@.contains(c)
                    <==> all@.contains(c) && self.on().settled(kept@, failing@, c),
                iter.index() == iter.seq().len()
                    ==> all@.to_set() == self.fast.candidates@.dom().intersect(failing@),
        ))]
        for (c, (e, _)) in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost read = names(iter.seq().take(iter.index())).to_set();
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_named_next(self.fast.candidates@, iter.seq(), iter.index());
                lemma_push_to_set(all@, *c);
                lemma_push_contains(all@, *c);
                lemma_push_contains(settled@, *c);
                self.lemma_candidate(*c);
                if failing@.contains(*c) {
                    self.lemma_selects(kept@, *c);
                }
                assert(read.insert(*c).intersect(failing@) =~= if failing@.contains(*c) {
                    read.intersect(failing@).insert(*c)
                } else {
                    read.intersect(failing@)
                });
            }
            if !failing.contains(c) {
                continue;
            }
            all.push(*c);
            let before = self.reached(kept, Through::Selection, &e.deps, counts);
            if !share_another(failing, c, &before, counts) {
                settled.push(*c);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.fast.candidates@.dom().intersect(failing@) =~= failing@);
            if all@.len() == 0 {
                assert(all@.to_set() =~= Set::empty());
            }
            assert forall|c: CommandId| #[trigger] all@.contains(c) <==> failing@.contains(c) by {
                assert(all@.to_set().contains(c) <==> failing@.contains(c));
            }
            if settled@.len() == 0 {
                assert forall|c: CommandId| !self.on().settled(kept@, failing@, c) by {
                    assert(!settled@.contains(c));
                }
            } else {
                assert(settled@.contains(settled@[0]));
            }
        }
        if settled.is_empty() { all } else { settled }
    }

    /// Counts what the `dropped` candidates waited on. Read for the counts,
    /// not the selection, and counted as its work all the same, so the
    /// work bound covers everything a selection does (task-d119).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            self.inv(),
            btree_set_inv(kept),
            btree_set_inv(path_only),
    ))]
    fn count_dropped(
        &self,
        kept: &BTreeSet<CommandId>,
        dropped: &[CommandId],
        path_only: &BTreeSet<CommandId>,
        decided: &impl CandidateDecisions,
        counts: &impl Checks,
    ) {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                btree_set_inv(kept),
                btree_set_inv(path_only),
        ))]
        for c in dropped {
            let Some((e, at)) = self.fast.candidates.get(c) else {
                continue;
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                self.lemma_candidate(*c);
            }
            let member = self.fast.reporters[*at];
            let behind = self.reached(kept, Through::Behind(member), &e.deps, counts);
            let (mut unreported, mut undecided) = (false, false);
            #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                invariant
                    self.inv(),
                    btree_set_inv(kept),
            ))]
            for d in behind.iter() {
                if self.selects(kept, d) || self.is_reported(d) {
                    continue;
                }
                unreported = true;
                if !decided.decided(d) {
                    undecided = true;
                }
            }
            counts.dropped(unreported, undecided);
            if path_only.contains(c) {
                counts.dropped_on_its_path(self.reads_another_path(member, e, counts));
            }
        }
    }

    /// Whether the member's order of the candidate `e` reads its own record
    /// of a command the selection holds at ACCEPT under another path: the
    /// record it still walks by the member's dependencies.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            self.inv(),
            member < self.on().records.len(),
    ))]
    fn reads_another_path(&self, member: usize, e: &ReportEntry, counts: &impl Checks) -> bool {
        let none = BTreeSet::new();
        let walked = self.reached(&none, Through::Member(member), &e.deps, counts);
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                self.inv(),
                member < self.on().records.len(),
        ))]
        for d in walked.iter() {
            if let Some(selected) = self.entries.get(d) {
                match self.record(member, d, counts) {
                    Some(own) if selected.phase != Phase::Commit && selected.path != own.path => {
                        return true;
                    }
                    _ => {}
                }
            }
        }
        false
    }

    /// Whether some report has a record of `c`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            self.inv(),
    ))]
    fn is_reported(&self, c: &CommandId) -> bool {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.fast.by_report@,
                self.inv(),
        ))]
        for records in &self.fast.by_report {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*records == self.fast.by_report@[iter.index()]);
            }
            if records.contains_key(c) {
                return true;
            }
        }
        false
    }

    /// Checks the candidate `c`, which the member of the report `member`
    /// holds as `e`, against the selection with `kept`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the candidate, what it is checked against, and what is counted"
    )]
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            self.on().told_by(decided),
            kept@.contains(*c),
            self.found_last(kept@, *old(last)),
            self.on().candidates.contains_key(*c),
            self.on().candidates[*c] == (e, member as int),
            member < self.on().records.len(),
        ensures
            self.found_last(kept@, *final(last)),
            self.on().before(kept@, *c, *c) ==> r.cycle,
            self.on().passes(decided, kept@, *c, true) ==> r.ordered && r.path && !r.cycle,
            r.ordered && r.path && !r.cycle ==> self.on().passes(decided, kept@, *c, false),
    ))]
    fn judge(
        &self,
        kept: &BTreeSet<CommandId>,
        c: &CommandId,
        e: &ReportEntry,
        member: usize,
        last: &mut Option<BTreeMap<CommandId, CommandId>>,
        decided: &impl CandidateDecisions,
        counts: &impl Checks,
    ) -> Verdict {
        // What `c`'s own dependencies reach through what the selection
        // keeps. A command the selection orders after `c` that is also
        // before it is a cycle no decision holds, so `c` was not decided
        // with these dependencies (row 10, three voters, seed 884, where a
        // committed command depended on `c`).
        let before = self.reached(kept, Through::Selection, &e.deps, counts);
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_selects(kept@, *c);
        }
        let awaited = self.awaited(kept, member, e, counts);
        #[cfg(verus_keep_ghost)]
        proof! {
            if exists|d: CommandId| self.on().awaits(kept@, *c, d) {
                let d = choose|d: CommandId| self.on().awaits(kept@, *c, d);
                assert(awaited@.contains(d));
            } else {
                assert forall|d: CommandId| !awaited@.contains(d) by {
                    assert(!self.on().awaits(kept@, *c, d));
                }
                assert(awaited@ =~= Set::empty());
            }
        }
        let path = self.accounted_for(kept, member, e, &awaited, counts);
        let ordered = if awaited.is_empty() {
            self.after_the_entries(kept, c, e, member, decided, counts)
        } else {
            self.beside_the_reproposals(kept, c, e, &before, last, counts)
        };
        Verdict {
            ordered,
            path,
            cycle: before.contains(c),
        }
    }

    /// The commands no ballot decided that the candidate `e` follows, which
    /// this selection re-proposes: its own dependencies, followed
    /// through what the selection keeps, reach them. The
    /// re-proposals are chained after the recovered order and the candidate
    /// after them (task-d34). Only the selection's dependencies
    /// count as a way in: an undecided command reached through the
    /// member's records alone orders nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            member < self.on().records.len(),
        ensures
            btree_set_inv(&r),
            forall|d: CommandId| #[trigger] r@.contains(d) <==> self.on().awaited_by(kept@, member as int, e.deps@, d),
    ))]
    fn awaited(
        &self,
        kept: &BTreeSet<CommandId>,
        member: usize,
        e: &ReportEntry,
        counts: &impl Checks,
    ) -> BTreeSet<CommandId> {
        let mut awaited: BTreeSet<CommandId> = BTreeSet::new();
        let walked = self.reached(kept, Through::Awaited(member), &e.deps, counts);
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == walked@,
                self.inv(),
                btree_set_inv(kept),
                btree_set_inv(&awaited),
                member < self.on().records.len(),
                forall|d: CommandId| #[trigger] awaited@.contains(d) <==> {
                    &&& iter.seq().unref().take(iter.index()).to_set().contains(d)
                    &&& !self.on().selected(kept@, d)
                    &&& self.on().reproposes(member as int, d)
                },
                iter.index() == iter.seq().len()
                    ==> iter.seq().unref().take(iter.index()).to_set() == walked@,
        ))]
        for d in walked.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_next(iter.seq().unref(), iter.index());
            }
            if !self.selects(kept, d) && self.proposes_again(member, d, counts) {
                awaited.insert(*d);
            }
        }
        awaited
    }

    /// Whether everything the member's path for the candidate `e` digests may
    /// have been decided.
    ///
    /// Nor does a dependency no ballot decided say otherwise (task-d33). The
    /// leader proposes the candidate with the dependencies it knows, decided
    /// or not, and a fast quorum decides it with them: a command
    /// the source leader re-proposed and a Sync demoted, or one
    /// only the leader accepted, can be named by a fast decision
    /// while it is still undecided. This selection re-proposes it
    /// and, when the candidate's dependencies reach it (`awaited`), orders
    /// the candidate after it (task-d34). Requiring its whole closure to be
    /// decided dropped such a candidate, and re-proposed it under other
    /// dependencies than the ones it was learned with.
    ///
    /// Nor one the member no longer holds (task-d33, row 12,
    /// three voters, seed 9). A member at the source ballot has
    /// released nothing -- only a later Sync releases -- and a
    /// pre-acceptance names only commands it held with a payload,
    /// so the member executed it and retired it past the window
    /// its report names. What it executed precedes the candidate.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            member < self.on().records.len(),
            btree_set_inv(awaited),
            forall|d: CommandId| #[trigger] awaited@.contains(d) <==> self.on().awaited_by(kept@, member as int, e.deps@, d),
        ensures
            r <==> forall|d: CommandId| #[trigger]
                reachable(self.on().member(member as int), e.deps@, d)
                    ==> self.on().accounts_for(kept@, member as int, e.deps@, d),
    ))]
    fn accounted_for(
        &self,
        kept: &BTreeSet<CommandId>,
        member: usize,
        e: &ReportEntry,
        awaited: &BTreeSet<CommandId>,
        counts: &impl Checks,
    ) -> bool {
        let walked = self.reached(kept, Through::Member(member), &e.deps, counts);
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == walked@,
                self.inv(),
                btree_set_inv(kept),
                btree_set_inv(awaited),
                member < self.on().records.len(),
                forall|d: CommandId|
                    #![trigger walked@.contains(d)]
                    #![trigger reachable(self.on().member(member as int), e.deps@, d)]
                    walked@.contains(d)
                        <==> reachable(self.on().member(member as int), e.deps@, d),
                forall|d: CommandId| #[trigger] awaited@.contains(d)
                    <==> self.on().awaited_by(kept@, member as int, e.deps@, d),
                forall|d: CommandId| #[trigger]
                    iter.seq().unref().take(iter.index()).to_set().contains(d)
                        ==> self.on().accounts_for(kept@, member as int, e.deps@, d),
                iter.index() == iter.seq().len()
                    ==> iter.seq().unref().take(iter.index()).to_set() == walked@,
        ))]
        for d in walked.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_next(iter.seq().unref(), iter.index());
            }
            if self.selects(kept, d) || awaited.contains(d) {
                continue;
            }
            match self.record(member, d, counts) {
                Some(own) if own.path != demoted_path() => return false,
                _ => {}
            }
        }
        true
    }

    /// Whether the member's order put every entry before the candidate `c`
    /// that the selection does not order after it, for a candidate that waits
    /// on no re-proposal.
    ///
    /// An entry the selection orders after `c` says nothing that constrains
    /// the member's order before `c`. The others are before it in that order,
    /// or do not conflict with it:
    /// - One the member holds. Its own path for it is no evidence either way
    ///   (task-d33): a leader synchronization re-bases the member's log after
    ///   it, while its record keeps the path it was pre-accepted with, so a
    ///   member whose path for `c` is the leader's -- and whose fast
    ///   acknowledgement of `c` decided it -- can hold an ancestor under
    ///   another. Nor is a closure the member cut short by retiring a command
    ///   it executed: what the selection orders before that command was
    ///   executed there before it, so before `c`.
    /// - A decision of an earlier ballot, which precedes everything the source
    ///   ballot ordered; the member may simply have executed it and forgotten
    ///   it.
    /// - One absent from the member's records that its order put before `c`:
    ///   `c`'s own dependencies name it, or a command they name that the
    ///   member no longer holds was decided after it. The member executed and
    ///   retired it, and an ancestor it held is no evidence against the
    ///   member's path (task-d34, #118 item 5).
    ///
    /// One accepted at the source ballot and before `c` there, yet absent from
    /// the member's records and from what its order put before `c`, is evidence:
    /// the member's order never placed it, so its path for `c` is not the
    /// leader's, whatever it says (task-d30).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            self.on().candidates.contains_key(*c),
            self.on().candidates[*c] == (e, member as int),
            member < self.on().records.len(),
            kept@.contains(*c),
            !exists|d: CommandId| self.on().awaits(kept@, *c, d),
        ensures
            (forall|a: CommandId| #[trigger] self.on().entries.contains_key(a)
                ==> self.on().agrees(decided, kept@, a, *c, true)) ==> r,
            r ==> forall|a: CommandId| #[trigger] self.on().entries.contains_key(a)
                ==> self.on().agrees(decided, kept@, a, *c, false),
    ))]
    fn after_the_entries(
        &self,
        kept: &BTreeSet<CommandId>,
        c: &CommandId,
        e: &ReportEntry,
        member: usize,
        decided: &impl CandidateDecisions,
        counts: &impl Checks,
    ) -> bool {
        let following = self.waiting_on(kept, c, counts);
        let executed = self.reached(kept, Through::Executed(member), &e.deps, counts);
        // Found on the first entry that asks.
        let mut forgotten: Option<BTreeSet<CommandId>> = None;
        let listed = self.entries.iter();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listing(self.entries@, listed.remaining());
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_selects(kept@, *c);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                listing(self.entries@, iter.seq()),
                self.inv(),
                btree_set_inv(kept),
                btree_set_inv(&following),
                btree_set_inv(&executed),
                member < self.on().records.len(),
                self.on().candidates[*c] == (e, member as int),
                !exists|d: CommandId| self.on().awaits(kept@, *c, d),
                forall|u: CommandId| #[trigger] self.on().selected(kept@, u)
                    ==> (following@.contains(u) <==> self.on().before(kept@, *c, u)),
                forall|d: CommandId| #[trigger] executed@.contains(d)
                    <==> reachable(self.on().executed(kept@, member as int), e.deps@, d),
                forgotten matches Some(found) ==> btree_set_inv(&found)
                    && self.is_before_forgotten(kept@, member as int, executed@, found@),
                forall|a: CommandId| #[trigger]
                    names(iter.seq().take(iter.index())).to_set().contains(a)
                        ==> self.on().agrees(decided, kept@, a, *c, false),
                iter.index() == iter.seq().len()
                    ==> names(iter.seq().take(iter.index())).to_set() == self.entries@.dom(),
        ))]
        for (a, entry) in listed {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_named_next(self.entries@, iter.seq(), iter.index());
                self.lemma_selects(kept@, *a);
            }
            counts.step();
            if following.contains(a) || executed.contains(a) {
                continue;
            }
            let exempt = match self.record(member, a, counts) {
                Some(own) => !conflict(&e.keys, &own.keys),
                None => self.from_below.contains(a) || never_conflicts(entry, &e.keys),
            };
            if exempt {
                continue;
            }
            let found = match forgotten {
                Some(found) => found,
                None => self.before_forgotten(kept, member, &executed, counts),
            };
            let before = found.contains(a) || executed_after(&executed, a, decided, counts);
            forgotten = Some(found);
            if !before {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let order = self.on().executed(kept@, member as int);
                    assert(self.on().entries.contains_key(*a));
                    assert forall|d: CommandId| #[trigger] reachable(order, e.deps@, d) implies {
                        &&& !executes_before(decided, *a, d, true)
                        &&& !self.on().records[member as int].contains_key(d)
                            && self.on().entries.contains_key(d)
                            ==> !self.on().before(kept@, *a, d)
                    } by {
                        assert(executed@.contains(d));
                    }
                    assert(!self.on().agrees(decided, kept@, *a, *c, true));
                }
                return false;
            }
        }
        true
    }

    /// What the selection orders before the commands of `executed` that it
    /// holds and the member does not: the member executed and retired them,
    /// which cut its own closure short, and everything the selection orders
    /// before them was executed there before.
    ///
    /// The simulator builds no C1 configuration, and no test reaches an entry
    /// that this alone puts before a candidate: [`Through::Executed`] already
    /// follows the entries through what the member retired, so this adds a
    /// command only on a path through a candidate the member does not hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            btree_set_inv(executed),
            member < self.on().records.len(),
        ensures
            btree_set_inv(&r),
            self.is_before_forgotten(kept@, member as int, executed@, r@),
    ))]
    fn before_forgotten(
        &self,
        kept: &BTreeSet<CommandId>,
        member: usize,
        executed: &BTreeSet<CommandId>,
        counts: &impl Checks,
    ) -> BTreeSet<CommandId> {
        let mut from: Vec<CommandId> = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == executed@,
                self.inv(),
                member < self.on().records.len(),
                forall|x: CommandId| #[trigger] from@.contains(x) <==> self.leads_there(
                    member as int, iter.seq().unref().take(iter.index()).to_set(), x),
                iter.index() == iter.seq().len()
                    ==> iter.seq().unref().take(iter.index()).to_set() == executed@,
        ))]
        for d in executed.iter() {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost so_far = from@;
                let ghost read = iter.seq().unref().take(iter.index()).to_set();
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_next(iter.seq().unref(), iter.index());
                self.lemma_leads_next(member as int, read, *d, so_far);
            }
            if self.record(member, d, counts).is_some() {
                continue;
            }
            if let Some(entry) = self.entries.get(d) {
                from.extend_from_slice(&entry.deps);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(from@ =~= so_far + entry.deps@);
                }
            }
        }
        let found = self.reached(kept, Through::Selection, &from, counts);
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_before_forgotten(kept@, member as int, executed@, from@, found@);
        }
        found
    }

    /// Whether the selection orders every entry against the candidate `c`,
    /// which waits on a re-proposal, whatever the member's records of the
    /// undecided commands say. Those records can be stale: the leader that
    /// decided `c` fast may have accepted such a command after an entry,
    /// while the member kept its own pre-acceptance of it, and the member's
    /// closure then misses the entry (task-d33, protocol_sim row 10, three
    /// voters, seed 31).
    ///
    /// An entry that waits on no re-proposal is before them: the chain goes on
    /// after it. One that waits on a re-proposal too can have executed nowhere,
    /// as `c` cannot, since each follows a command no ballot decided. So the
    /// only order either will execute in is the one this selection's
    /// re-proposals give them, and the member's records of the undecided
    /// commands, which the re-proposals replace, are no evidence of it either
    /// way (task-d71). The new leader re-proposes the undecided commands one
    /// after another in identity order, and an entry right after the last one
    /// it waits on (`Leader::from_recovered`), so two entries whose last
    /// differs are chained by the re-proposals between them, in whichever
    /// order: the drop that order was read for re-proposed `c` under other
    /// dependencies than a fast quorum may have learned it with (protocol_sim
    /// row 5, three voters, seed 822). Two entries waiting last on the same
    /// one are re-proposed beside each other with their own dependencies and
    /// no edge between them (row 2, seed 3), so only a command with no
    /// conflict is exempt.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            self.on().candidates.contains_key(*c),
            self.on().candidates[*c].0 == e,
            kept@.contains(*c),
            exists|d: CommandId| self.on().awaits(kept@, *c, d),
            btree_set_inv(before),
            forall|d: CommandId|
                #![trigger before@.contains(d)]
                #![trigger self.on().before(kept@, d, *c)]
                before@.contains(d) <==> self.on().before(kept@, d, *c),
            self.found_last(kept@, *old(last)),
        ensures
            self.found_last(kept@, *final(last)),
            (forall|a: CommandId| #[trigger] self.on().entries.contains_key(a)
                ==> self.on().before(kept@, *c, a) || self.on().beside(kept@, a, *c)) <==> r,
    ))]
    fn beside_the_reproposals(
        &self,
        kept: &BTreeSet<CommandId>,
        c: &CommandId,
        e: &ReportEntry,
        before: &BTreeSet<CommandId>,
        last: &mut Option<BTreeMap<CommandId, CommandId>>,
        counts: &impl Checks,
    ) -> bool {
        if last.is_none() {
            *last = Some(self.last_ones(kept, counts));
        }
        let Some(last_of) = last.as_ref() else {
            return true;
        };
        let Some(on) = last_of.get(c) else {
            return true;
        };
        let following = self.waiting_on(kept, c, counts);
        let listed = self.entries.iter();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listing(self.entries@, listed.remaining());
            self.lemma_selects(kept@, *c);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                listing(self.entries@, iter.seq()),
                self.inv(),
                btree_map_inv(last_of),
                self.names_last(kept@, last_of@),
                self.found_last(kept@, *last),
                btree_set_inv(&following),
                btree_set_inv(before),
                exists|d: CommandId| self.on().awaits(kept@, *c, d),
                self.on().waits_last(kept@, *c, *on),
                self.on().candidates[*c].0 == e,
                forall|u: CommandId| #[trigger] self.on().selected(kept@, u)
                    ==> (following@.contains(u) <==> self.on().before(kept@, *c, u)),
                forall|d: CommandId| #[trigger] before@.contains(d)
                    <==> self.on().before(kept@, d, *c),
                forall|a: CommandId| #[trigger]
                    names(iter.seq().take(iter.index())).to_set().contains(a)
                        ==> self.on().before(kept@, *c, a) || self.on().beside(kept@, a, *c),
                iter.index() == iter.seq().len()
                    ==> names(iter.seq().take(iter.index())).to_set() == self.entries@.dom(),
        ))]
        for (a, entry) in listed {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_named_next(self.entries@, iter.seq(), iter.index());
                self.lemma_selects(kept@, *a);
                assert(self.on().selected(kept@, *a));
                assert(self.on().entries[*a] == *entry);
                assert forall|d: CommandId| #[trigger] self.on().waits_last(kept@, *a, d)
                    && self.on().waits_last(kept@, *c, d) implies last_of@.contains_key(*a)
                        && last_of@[*a] == *on by {
                    self.on().lemma_one_last(kept@, *c, d, *on);
                    assert(self.on().waits_on(kept@, *a, d));
                    self.on().lemma_one_last(kept@, *a, d, last_of@[*a]);
                }
            }
            counts.step();
            let beside = match last_of.get(a) {
                Some(other) => other == on,
                None => false,
            };
            if beside
                && !following.contains(a)
                && !before.contains(a)
                && !never_conflicts(entry, &e.keys)
            {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self.on().entries.contains_key(*a));
                    assert(self.on().selected(kept@, *a));
                    assert(self.on().waits_last(kept@, *a, *on));
                    assert(!self.on().beside(kept@, *a, *c));
                }
                return false;
            }
        }
        true
    }

    /// The last, by identity, of the re-proposals that each command of the
    /// selection waits on. Read back from them, the last first, each command
    /// named once: one walk for all of the selection. Walked from each entry
    /// for every candidate, it cost a walk of the selection per pair
    /// (task-d108).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
        ensures
            btree_map_inv(&r),
            self.names_last(kept@, r@),
    ))]
    fn last_ones(
        &self,
        kept: &BTreeSet<CommandId>,
        counts: &impl Checks,
    ) -> BTreeMap<CommandId, CommandId> {
        let mut again: Vec<CommandId> = Vec::new();
        let held = self.held.iter();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_ascending(held.remaining());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == self.held@,
                ascending(iter.seq().unref()),
                self.inv(),
                btree_set_inv(kept),
                forall|d: CommandId| #[trigger] again@.contains(d) <==> {
                    &&& iter.seq().unref().take(iter.index()).to_set().contains(d)
                    &&& self.on().again(kept@, d)
                },
                ascending(again@),
                iter.index() == iter.seq().len()
                    ==> iter.seq().unref().take(iter.index()).to_set() == self.held@,
        ))]
        for d in held {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_read_next(iter.seq().unref(), iter.index());
                lemma_push_contains(again@, *d);
                lemma_ascending_next(iter.seq().unref(), iter.index(), again@);
            }
            counts.step();
            if !self.selects(kept, d) {
                again.push(*d);
            }
        }
        let mut last: BTreeMap<CommandId, CommandId> = BTreeMap::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost mut read: Seq<CommandId> = Seq::empty();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                btree_set_inv(kept),
                btree_map_inv(&last),
                ascending(again@),
                forall|d: CommandId|
                    #![trigger again@.contains(d)]
                    #![trigger read.contains(d)]
                    #![trigger self.on().again(kept@, d)]
                    self.on().again(kept@, d) <==> again@.contains(d) || read.contains(d),
                forall|d: CommandId, x: CommandId| #[trigger] again@.contains(d)
                    && #[trigger] read.contains(x) ==> later_than(x, d),
                self.names_last_of(kept@, last@, read),
                again@.len() > 0 ==> again@ =~= again@.drop_last().push(again@.last()),
            ensures
                again@.len() == 0,
            decreases again@.len(),
        ))]
        while let Some(d) = again.pop() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(again@.push(d).drop_last() =~= again@);
                lemma_ascending_last(again@, d);
                lemma_push_contains(again@, d);
                lemma_push_contains(read, d);
                assert(again@.push(d).contains(d));
            }
            self.name_waiting(kept, &d, &mut last, counts);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|c: CommandId, x: CommandId| #[trigger] again@.contains(c)
                    && #[trigger] read.push(d).contains(x) implies later_than(x, c) by {
                    assert(again@.push(d).contains(c));
                }
                read = read.push(d);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_named_last(kept@, last@, read);
        }
        last
    }

    /// Names the re-proposal `d` as the last of each command of the selection
    /// that waits on it and is not named yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            self.inv(),
            btree_set_inv(kept),
            btree_map_inv(old(last)),
        ensures
            btree_map_inv(final(last)),
            forall|read: Seq<CommandId>| #[trigger] self.names_last_of(kept@, old(last)@, read)
                && (forall|x: CommandId| #[trigger] read.contains(x) ==> later_than(x, *d))
                ==> self.names_last_of(kept@, final(last)@, read.push(*d)),
    ))]
    fn name_waiting(
        &self,
        kept: &BTreeSet<CommandId>,
        d: &CommandId,
        last: &mut BTreeMap<CommandId, CommandId>,
        counts: &impl Checks,
    ) {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = last@;
        }
        let mut stack: Vec<CommandId> = Vec::new();
        if let Some(under) = self.dependents.get(d) {
            stack.extend_from_slice(under);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(stack@ =~= listed_under(self.dependents@, *d));
            self.lemma_naming_starts(kept@, before, *d);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                btree_set_inv(kept),
                btree_map_inv(last),
                self.naming(kept@, before, last@, *d, stack@),
                stack@.len() > 0 ==> stack@ =~= stack@.drop_last().push(stack@.last()),
            ensures
                stack@.len() == 0,
            decreases self.domain(Through::Dependents).difference(last@.dom()).len(), stack@.len(),
        ))]
        while let Some(u) = stack.pop() {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost named = last@;
                let ghost rest = stack@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rest.push(u).drop_last() =~= rest);
                self.lemma_naming_next(kept@, before, named, *d, rest, u);
            }
            counts.step();
            if last.contains_key(&u) || !self.selects(kept, &u) {
                continue;
            }
            last.insert(u, *d);
            if let Some(under) = self.dependents.get(&u) {
                stack.extend_from_slice(under);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(stack@ =~= rest + listed_under(self.dependents@, u));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(stack@ =~= Seq::empty());
            assert forall|read: Seq<CommandId>| #[trigger] self.names_last_of(kept@, before, read)
                && (forall|x: CommandId| #[trigger] read.contains(x) ==> later_than(x, *d))
                implies self.names_last_of(kept@, last@, read.push(*d)) by {
                self.lemma_naming_ends(kept@, before, last@, *d, read);
            }
        }
    }

    /// Every command of the selection that waits on `on`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
        ensures
            btree_set_inv(&r),
            forall|u: CommandId| #[trigger] self.on().selected(kept@, u)
                ==> (r@.contains(u) <==> self.on().before(kept@, *on, u)),
    ))]
    fn waiting_on(
        &self,
        kept: &BTreeSet<CommandId>,
        on: &CommandId,
        counts: &impl Checks,
    ) -> BTreeSet<CommandId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            self.lemma_waiting(kept@, *on);
        }
        match self.dependents.get(on) {
            Some(under) => self.reached(kept, Through::Dependents, under, counts),
            None => BTreeSet::new(),
        }
    }

    /// Every command a walk from `from` comes to.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            self.within(through),
        ensures
            btree_set_inv(&r),
            forall|c: CommandId|
                #![trigger r@.contains(c)]
                #![trigger reachable(self.graph(kept@, through), from@, c)]
                r@.contains(c) <==> reachable(self.graph(kept@, through), from@, c),
    ))]
    fn reached(
        &self,
        kept: &BTreeSet<CommandId>,
        through: Through,
        from: &[CommandId],
        counts: &impl Checks,
    ) -> BTreeSet<CommandId> {
        let mut seen: BTreeSet<CommandId> = BTreeSet::new();
        let mut stack: Vec<CommandId> = Vec::new();
        stack.extend_from_slice(from);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_walk_starts(self.graph(kept@, through), from@);
            assert(stack@ =~= from@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                btree_set_inv(kept),
                btree_set_inv(&seen),
                self.within(through),
                walking(self.graph(kept@, through), from@, seen@, stack@),
                stack@.len() > 0 ==> stack@ =~= stack@.drop_last().push(stack@.last()),
            ensures
                stack@.len() == 0,
            decreases self.domain(through).difference(seen@).len(), stack@.len(),
        ))]
        while let Some(d) = stack.pop() {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = seen@;
                let ghost rest = stack@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rest.push(d).drop_last() =~= rest);
                self.lemma_one_further(kept@, through, from@, before, rest, d);
            }
            counts.step();
            if !seen.insert(d) {
                continue;
            }
            if let Some(next) = self.next(kept, through, &d, counts) {
                stack.extend_from_slice(next);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(stack@ =~= rest + next@);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(stack@ =~= Seq::empty());
            lemma_walk_ends(self.graph(kept@, through), from@, seen@);
        }
        seen
    }

    /// The commands a walk goes on to from `c`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
            self.within(through),
        ensures
            r is Some <==> self.graph(kept@, through)(*c) is Some,
            r matches Some(deps) ==> self.graph(kept@, through)(*c) == Some(deps@),
    ))]
    fn next(
        &self,
        kept: &BTreeSet<CommandId>,
        through: Through,
        c: &CommandId,
        counts: &impl Checks,
    ) -> Option<&Vec<CommandId>> {
        match through {
            Through::Selection => self.selected(kept, c),
            Through::Dependents => {
                if self.selects(kept, c) {
                    self.dependents.get(c)
                } else {
                    None
                }
            }
            Through::Member(member) => match self.record(member, c, counts) {
                None => None,
                Some(own) => match self.entries.get(c) {
                    Some(entry) if entry.phase == Phase::Commit => None,
                    Some(entry) if entry.path == own.path => Some(&entry.deps),
                    _ => Some(&own.deps),
                },
            },
            Through::Executed(member) => match self.entries.get(c) {
                Some(entry) => Some(&entry.deps),
                None => match self.record(member, c, counts) {
                    Some(own)
                        if own.phase >= Phase::Accept
                            || kept.contains(c)
                            || self.undecided.contains(c) =>
                    {
                        Some(&own.deps)
                    }
                    _ => None,
                },
            },
            Through::Awaited(member) => match self.selected(kept, c) {
                Some(deps) => Some(deps),
                None if self.proposes_again(member, c, counts) => {
                    match self.record(member, c, counts) {
                        Some(own) => Some(&own.deps),
                        None => None,
                    }
                }
                None => None,
            },
            Through::Behind(member) => match self.selected(kept, c) {
                Some(deps) => Some(deps),
                None if self.undecided.contains(c) => match self.record(member, c, counts) {
                    Some(own) if own.path != demoted_path() => Some(&own.deps),
                    _ => None,
                },
                None => None,
            },
        }
    }

    /// Report `member`'s record of `c`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            member < self.on().records.len(),
        ensures
            r is Some <==> self.on().records[member as int].contains_key(*c),
            r matches Some(own) ==> self.on().records[member as int][*c] == own,
    ))]
    fn record(
        &self,
        member: usize,
        c: &CommandId,
        counts: &impl Checks,
    ) -> Option<&'a ReportEntry> {
        counts.step();
        match self.fast.by_report[member].get(c) {
            Some(own) => Some(*own),
            None => None,
        }
    }

    /// The dependencies the selection gives `c`, with `kept`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
        ensures
            r is Some <==> self.on().selection(kept@)(*c) is Some,
            r matches Some(deps) ==> self.on().selection(kept@)(*c) == Some(deps@),
    ))]
    fn selected(&self, kept: &BTreeSet<CommandId>, c: &CommandId) -> Option<&Vec<CommandId>> {
        match self.entries.get(c) {
            Some(entry) => Some(&entry.deps),
            None if kept.contains(c) => match self.fast.candidates.get(c) {
                Some((e, _)) => Some(&e.deps),
                None => None,
            },
            None => None,
        }
    }

    /// Whether `c` is an entry or one of `kept`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            btree_set_inv(kept),
        ensures
            r == self.on().selected(kept@, *c),
    ))]
    fn selects(&self, kept: &BTreeSet<CommandId>, c: &CommandId) -> bool {
        self.entries.contains_key(c) || kept.contains(c) && self.fast.candidates.contains_key(c)
    }

    /// Whether the selection re-proposes `c`, neither an entry nor a
    /// candidate, for all the member of report `member` knows: that member
    /// holds it undecided, and the new leader chains it after the recovered
    /// order (task-d71).
    ///
    /// A command the member holds no record of counts too when
    /// another report holds it undecided (seed 147, row 10, three voters,
    /// no catch-up, loss 750000). The member's acceptance that names it is
    /// the leader's -- here the entry of a durable Sync whose installation
    /// waits for it, after the member refused its re-proposal while its
    /// promise was in flight -- so the member's never holding it says
    /// nothing of an execution there. The selection re-proposes it, and
    /// the candidate follows it as it follows any re-proposal. Left out,
    /// the member's closure stopped at it, the order check dropped the
    /// candidate a fast quorum had decided, and the candidate was
    /// re-proposed under other dependencies.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            member < self.on().records.len(),
        ensures
            r == self.on().reproposes(member as int, *c),
    ))]
    fn proposes_again(&self, member: usize, c: &CommandId, counts: &impl Checks) -> bool {
        self.undecided.contains(c)
            && match self.record(member, c, counts) {
                Some(own) => own.phase < Phase::Commit,
                None => self.held.contains(c),
            }
    }
}

/// Whether `a` and `b` share a command other than `c`. Reads the smaller one,
/// so that few of many are not looked up many times over.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(a),
        btree_set_inv(b),
    ensures
        r <==> exists|d: CommandId| #[trigger] a@.contains(d) && d != *c && b@.contains(d),
))]
fn share_another(
    a: &BTreeSet<CommandId>,
    c: &CommandId,
    b: &BTreeSet<CommandId>,
    counts: &impl Checks,
) -> bool {
    let (few, many) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref().to_set() == few@,
            btree_set_inv(many),
            few@ == a@ && many@ == b@ || few@ == b@ && many@ == a@,
            forall|d: CommandId| #[trigger] iter.seq().unref().take(iter.index()).to_set().contains(d)
                ==> d == *c || !many@.contains(d),
            iter.index() == iter.seq().len()
                ==> iter.seq().unref().take(iter.index()).to_set() == few@,
    ))]
    for d in few.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(iter.seq().unref(), iter.index());
        }
        counts.step();
        if d != c && many.contains(d) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(a@.contains(*d) && b@.contains(*d));
            }
            return true;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|d: CommandId| #[trigger] a@.contains(d) && d != *c implies !b@.contains(d) by {
            assert(few@.contains(d) || !b@.contains(d));
        }
    }
    false
}

/// Whether the candidate executed `a` before one of `executed`, which the
/// member had executed before a candidate of the selection.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(executed),
    ensures
        !r ==> forall|d: CommandId| #[trigger] executed@.contains(d)
            ==> !executes_before(decided, *a, d, true),
        r ==> exists|d: CommandId| #[trigger] executed@.contains(d)
            && executes_before(decided, *a, d, false),
))]
fn executed_after(
    executed: &BTreeSet<CommandId>,
    a: &CommandId,
    decided: &impl CandidateDecisions,
    counts: &impl Checks,
) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref().to_set() == executed@,
            forall|d: CommandId| #[trigger] iter.seq().unref().take(iter.index()).to_set().contains(d)
                ==> !executes_before(decided, *a, d, true),
            iter.index() == iter.seq().len()
                ==> iter.seq().unref().take(iter.index()).to_set() == executed@,
    ))]
    for d in executed.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_read_next(iter.seq().unref(), iter.index());
        }
        counts.step();
        if decided.executed_before(a, d) {
            return true;
        }
    }
    false
}

/// Whether a key is in both.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == shares_key(a@, b@)))]
fn conflict(a: &[Vec<u8>], b: &[Vec<u8>]) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == a@,
            forall|i: int, j: int| 0 <= i < iter.index() && 0 <= j < b@.len()
                ==> #[trigger] a@[i]@ != #[trigger] b@[j]@,
    ))]
    for x in a {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = iter.index();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == b@,
                0 <= at < a@.len(),
                *x == a@[at],
                forall|j: int| 0 <= j < iter.index() ==> x@ != #[trigger] b@[j]@,
        ))]
        for y in b {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*y == b@[iter.index()]);
            }
            if x == y {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(a@[at]@ == b@[iter.index()]@);
                }
                return true;
            }
        }
    }
    false
}

/// Whether the entry names its keys, and none of them is one of `keys`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == never_conflicts_with(*entry, keys@)))]
fn never_conflicts(entry: &SyncEntry, keys: &[Vec<u8>]) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == entry.paths@,
            forall|i: int, j: int| 0 <= i < iter.index() && 0 <= j < keys@.len()
                ==> #[trigger] entry.paths@[i].0@ != #[trigger] keys@[j]@,
    ))]
    for (x, _) in &entry.paths {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = iter.index();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == keys@,
                0 <= at < entry.paths@.len(),
                *x == entry.paths@[at].0,
                forall|j: int| 0 <= j < iter.index() ==> x@ != #[trigger] keys@[j]@,
        ))]
        for y in keys {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*y == keys@[iter.index()]);
            }
            if x == y {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(entry.paths@[at].0@ == keys@[iter.index()]@);
                }
                return false;
            }
        }
    }
    !entry.paths.is_empty()
}
