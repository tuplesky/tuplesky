//! What a follower makes of its leader's proposals: which it holds, when it
//! adopts one, and what it commits up to the leader's frontier (design
//! Sections 4.7 and 4.8; task-d09, task-d34, task-d46, task-d121).
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::HeldProposal;
use super::history::History;
use super::install::{RetiredFacts, Waiters, add_all, has_reached};
#[cfg(verus_keep_ghost)]
use crate::commands::NOTHING_ADMISSION;
use crate::commands::{CommandTable, copied_deps, is_nothing};
use crate::forgetting::keep_unforgotten_indexed;
use crate::index::{CommandMap, keep_in_set};
use crate::nothing::take_nothing;
use crate::phase::Phase;
use crate::rows::PayloadRecordV1;
use crate::vote::FastAck;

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
// ---- What was adopted ----
/// A command this replica adopted from its leader's proposal, or holds
/// accepted from before a restart.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Adoption {
    /// The proposal's number in this ballot. None is known of an adoption
    /// restored from its row: the row names no ballot, and each ballot
    /// numbers its proposals from zero.
    pub seqnum: Option<u64>,
    /// The batch that writes the adoption, until it is durable.
    pub waits: Option<BarrierId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Adoption {
    /// One read from a row at ACCEPT or past it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == restored()))]
    const fn restored() -> Self {
        Adoption {
            seqnum: None,
            waits: None,
        }
    }
}

/// The adopted commands, and which of them the leader's commit frontier may
/// commit.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug)]
pub(super) struct Adoptions {
    by_command: CommandMap<Adoption>,
    /// The durable adoptions with a number, by that number: what
    /// [`Adoptions::commit_through`] reads instead of every accepted
    /// command (lever 2, step 1). An entry goes when the frontier passes
    /// its command committed, and with the adoption it names, whether or
    /// not a frontier comes (Codex on #269). One whose command is below
    /// ACCEPT stays. So it is never larger than `by_command`, which
    /// forgetting bounds.
    ready: BTreeSet<(u64, CommandId)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Adoptions {
    /// Nothing is adopted.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Adopted::none(),
    ))]
    pub(super) fn new() -> Self {
        let none = Adoptions {
            by_command: CommandMap::new(),
            ready: BTreeSet::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(none@.ready =~= Set::empty());
        }
        none
    }

    /// Whether `command` is adopted.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.held.contains_key(*command)))]
    pub(super) fn contains(&self, command: &CommandId) -> bool {
        self.by_command.contains_key(command)
    }

    /// How many commands are adopted.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.held.len()))]
    pub(super) fn len(&self) -> usize {
        self.by_command.len()
    }

    /// The adopted commands, each once, in no order that means anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@.no_duplicates(),
            r@.to_set() == self@.held.dom(),
    ))]
    pub(super) fn commands(&self) -> Vec<CommandId> {
        self.by_command.commands()
    }

    /// `command` is adopted under `seqnum`, in the batch `barrier`, in place
    /// of an earlier adoption of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.take(
                command, Adoption { seqnum: Some(seqnum), waits: Some(barrier) },
            ),
    ))]
    pub(super) fn take(&mut self, command: CommandId, seqnum: u64, barrier: BarrierId) {
        self.enter(
            command,
            Adoption {
                seqnum: Some(seqnum),
                waits: Some(barrier),
            },
        );
    }

    /// `command`'s row was read at ACCEPT or past it after a restart: it is
    /// adopted and durable, with no number of a ballot's.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.take(command, restored()),
    ))]
    pub(super) fn restore(&mut self, command: CommandId) {
        self.enter(command, Adoption::restored());
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            adoption.seqnum is None || adoption.waits is Some,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.take(command, adoption),
    ))]
    fn enter(&mut self, command: CommandId, adoption: Adoption) {
        self.forget(&command);
        self.by_command.insert(command, adoption);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.take(command, adoption).held);
            assert(self@.ready =~= old(self)@.take(command, adoption).ready);
        }
    }

    /// The batch `barrier` is durable: if it wrote `command`'s adoption, the
    /// leader's frontier may commit the command. The batch of an earlier
    /// adoption, of a ballot left since perhaps, says nothing of this one.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.written(command, barrier),
    ))]
    pub(super) fn written(&mut self, command: CommandId, barrier: BarrierId) {
        let mut number = None;
        if let Some(adoption) = self.by_command.get_mut(&command) {
            let its_own = match &adoption.waits {
                Some(waits) => *waits == barrier,
                None => false,
            };
            if its_own {
                adoption.waits = None;
                number = adoption.seqnum;
            }
        }
        if let Some(seqnum) = number {
            self.ready.insert((seqnum, command));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.written(command, barrier).held);
            assert(self@.ready =~= old(self)@.written(command, barrier).ready);
        }
    }

    /// `command` is no longer adopted. Returns whether it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            r == old(self)@.held.contains_key(*command),
            final(self)@ == old(self)@.forget(*command),
    ))]
    pub(super) fn forget(&mut self, command: &CommandId) -> bool {
        let dropped = self.by_command.remove(command);
        if let Some(adoption) = &dropped {
            if let Some(seqnum) = adoption.seqnum {
                self.ready.remove(&(seqnum, *command));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.forget(*command).held);
            assert(self@.ready =~= old(self)@.forget(*command).ready);
        }
        dropped.is_some()
    }

    /// Drop the adoptions of the commands that `table` has forgotten.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            table.inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.sweep(table@),
    ))]
    pub(super) fn sweep(&mut self, table: &CommandTable) {
        keep_unforgotten_indexed(&mut self.by_command, table);
        let kept = &self.by_command;
        keep_in_set(
            &mut self.ready,
            specified!((r: bool => ensures r == kept@.contains_key(named.1))
                |named: &(u64, CommandId)| -> bool { kept.contains_key(&named.1) }),
        );
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.held =~= old(self)@.sweep(table@).held);
            assert(self@.ready =~= old(self)@.sweep(table@).ready);
        }
    }

    /// Whether the leader's frontier `through` covers `command`'s adoption,
    /// which is durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self@.is_due(*command, through),
    ))]
    pub(super) fn is_due(&self, command: &CommandId, through: u64) -> bool {
        match self.by_command.get(command) {
            Some(adoption) => match adoption.seqnum {
                Some(seqnum) => adoption.waits.is_none() && seqnum <= through,
                None => false,
            },
            None => false,
        }
    }

    /// Commit the accepted commands that were adopted from this ballot's
    /// leader up to its commit frontier `through` (task-d09), in the order of
    /// their numbers. Returns whether any was.
    ///
    /// The leader's commit is a decision under the crash-fault model, and an
    /// adoption here took the dependencies of the proposal that the leader
    /// committed under that number. Only a durable adoption counts, as only a
    /// durable one counts as this replica's vote. One restored from before a
    /// restart has no number, so it waits for the proposal to be sent again.
    /// In order, because a dependency is proposed first and has to be
    /// committed first.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(table).inv(),
            old(self)@.offers(old(table)@),
        ensures
            final(self).inv(),
            final(table).inv(),
            final(self)@.offers(final(table)@),
            final(self)@.held == old(self)@.held,
            commits_due(old(self)@, through, old(table)@, final(table)@),
            !r ==> final(table)@ == old(table)@
                && old(self)@.none_due(through, final(table)@),
    ))]
    pub(super) fn commit_through(&mut self, through: u64, table: &mut CommandTable) -> bool {
        let mut progressed = false;
        let due = self.due(through);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_commits_none(old(self)@, through, table@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == due@,
                old(self).inv(),
                lists_due(old(self)@, through, due@),
                self.inv(),
                table.inv(),
                self@.offers(table@),
                self@.held == old(self)@.held,
                commits_due(old(self)@, through, old(table)@, table@),
                !progressed ==> table@ == old(table)@,
                !progressed ==> forall|i: int| 0 <= i < iter.index()
                    ==> !table@.committable((#[trigger] due@[i]).1),
        ))]
        for (seqnum, command) in &due {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self@;
                let ghost stood = table@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(due@.contains(due@[iter.index()]));
            }
            let mut passed = match table.phase_of(command) {
                Some(phase) => phase > Phase::Accept,
                None => false,
            };
            if !passed && matches!(table.phase_of(command), Some(Phase::Accept)) {
                if table.commit_accepted(*command) {
                    passed = true;
                    progressed = true;
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        lemma_commits_next(
                            old(self)@, through, old(table)@, stood, table@, *command,
                        );
                    }
                }
            }
            if passed {
                self.ready.remove(&(*seqnum, *command));
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.held =~= before.held);
                lemma_offers_on(before, stood, self@, table@, *command, *seqnum);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if !progressed {
                lemma_none_due(old(self)@, through, table@, due@);
            }
        }
        progressed
    }

    /// What the frontier `through` may commit, in the order of the numbers.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures lists_due(self@, through, r@),
    ))]
    fn due(&self, through: u64) -> Vec<(u64, CommandId)> {
        let mut due = Vec::new();
        let listed = self.ready.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = listed.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_ascending(all);
            assert(due@ =~= all.unref().take(0));
            if all.len() == 0 {
                lemma_listed_until(self@.ready, through, all, 0, due@);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                all.unref().to_set() == self@.ready,
                forall|i: int, j: int| 0 <= i < j < all.len()
                    ==> (#[trigger] all[i]).0 <= (#[trigger] all[j]).0,
            invariant_except_break
                due@ == all.unref().take(iter.index()),
                forall|i: int| 0 <= i < due@.len() ==> (#[trigger] due@[i]).0 <= through,
                iter.index() == all.len() ==> lists_due(self@, through, due@),
            ensures
                lists_due(self@, through, due@),
        ))]
        for key in listed {
            if key.0 > through {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_listed_until(self@.ready, through, all, iter.index(), due@);
                }
                break;
            }
            due.push(*key);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all.unref()[iter.index()] == *key);
                assert(due@ =~= all.unref().take(iter.index() + 1));
                if iter.index() + 1 == all.len() {
                    lemma_listed_until(self@.ready, through, all, iter.index() + 1, due@);
                }
            }
        }
        due
    }
}

/// Reads of the adoptions for what is kept, asked for, and checked.
impl Adoptions {
    /// The number `command` was adopted under, if one of this ballot.
    pub(super) fn number_of(&self, command: &CommandId) -> Option<u64> {
        self.by_command.get(command).and_then(|a| a.seqnum)
    }

    /// Every adoption, in no order that means anything.
    pub(super) fn iter(&self) -> impl Iterator<Item = (&CommandId, &Adoption)> {
        self.by_command.iter()
    }

    /// How many adoptions the leader's frontier may commit.
    pub(super) fn offered(&self) -> usize {
        self.ready.len()
    }

    /// The adoptions by command, for the checks of what is kept.
    #[cfg(debug_assertions)]
    pub(super) const fn by_command(&self) -> &CommandMap<Adoption> {
        &self.by_command
    }

    /// Whether the index names durable adoptions held here only, so that
    /// forgetting bounds it as it bounds them (Codex on #269).
    #[cfg(debug_assertions)]
    pub(super) fn index_agrees(&self) -> bool {
        self.ready.iter().all(|(seqnum, c)| {
            self.by_command.get(c)
                == Some(&Adoption {
                    seqnum: Some(*seqnum),
                    waits: None,
                })
        })
    }
}

// ---- When a proposal arrives ----
/// What a proposal of this ballot's leader meets here when it arrives, and is
/// not held already.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrival {
    /// The command was decided here under these facts, and the proposal
    /// decides it again: one of the two is a nothing, and the other isn't
    /// (task-d121). This replica stops.
    Contradicts(Digest32),
    /// The command is adopted: what was answered then is answered again.
    Adopted,
    /// The command was executed and retired here, and what it was executed
    /// under is still to be read. The proposal is taken again after that.
    Unread,
    /// The command was executed and retired here: there is no record to adopt
    /// the order into and nothing left to decide. Held, the proposal would
    /// wait for ever for an adoption that cannot happen (task-d05).
    Decided,
    /// This replica acknowledged, or decided, the command under these other
    /// facts, and the proposal is refused.
    Conflicts(Digest32),
    /// The proposal is held until it can be adopted.
    Held {
        /// The facts that the leader's payload is to replace first: only a
        /// presentation that this replica took before the leader's, or an
        /// acceptance that is not a decision, where the Sync names the
        /// proposal's facts (task-d14).
        replaces: Option<Digest32>,
    },
}

/// What `proposal` meets here. `named` says that this ballot's Sync selected
/// the command under the proposal's facts, and `retired` what the command was
/// executed under, if it was executed and retired here.
///
/// A proposal asserts something about a command, including the attested facts
/// it was admitted under. Where this replica accepted the command under other
/// facts, adopting the proposal would execute facts this replica never
/// admitted.
///
/// Past PRE-ACCEPT the record's facts are the ones this replica acknowledged,
/// so nothing is held or counted. Below it they are only a presentation this
/// replica took first -- each presentation mints its own receipt, so a
/// submitter's second one routinely differs from the one the leader proposed
/// -- and the proposal is held while the leader's payload is fetched and bound
/// in its place ([`awaits_rebind`], task-d09). Dropped, the command sat at
/// PRE-ACCEPT here for ever, and with the chain total, so did everything after
/// it.
///
/// A proposal of a nothing (task-d121) replaces what this replica holds below
/// COMMIT at adoption, payload and all: Paxos lets a ballot's proposal replace
/// an acceptance at a lower one. At COMMIT or executed, a nothing against
/// facts either way round is a second decision of one command, and it is seen
/// before anything is acknowledged again, a duplicate of an adoption included:
/// replayed, the acknowledgement reported the old facts and the replica went
/// on executing them (Astra on #327).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
    ensures
        r == arrival(table@, adopted@, *proposal, named, retired),
))]
pub(super) fn arrive(
    table: &CommandTable,
    adopted: &Adoptions,
    proposal: &FastAck,
    named: bool,
    retired: RetiredFacts,
) -> Arrival {
    let command = proposal.command;
    let nothing = is_nothing(&proposal.admission);
    let accepted = match table.record(&command) {
        Some(record) => record.payload,
        None => None,
    };
    if let Some(accepted) = accepted {
        if accepted != proposal.admission
            && (nothing || is_nothing(&accepted))
            && has_reached(table, &command, Phase::Commit)
        {
            return Arrival::Contradicts(accepted);
        }
    }
    if adopted.contains(&command) {
        return Arrival::Adopted;
    }
    if is_retired(table, &command) {
        return match retired {
            RetiredFacts::Unread => Arrival::Unread,
            RetiredFacts::Under(held)
                if held != proposal.admission && (nothing || is_nothing(&held)) =>
            {
                Arrival::Contradicts(held)
            }
            RetiredFacts::Under(_) | RetiredFacts::WithoutRow => Arrival::Decided,
        };
    }
    match accepted {
        Some(accepted) if accepted != proposal.admission && !nothing => {
            let replaceable = match table.phase_of(&command) {
                Some(Phase::PreAccept) => true,
                Some(Phase::Accept) => named,
                _ => false,
            };
            if replaceable {
                Arrival::Held {
                    replaces: Some(accepted),
                }
            } else {
                Arrival::Conflicts(accepted)
            }
        }
        _ => Arrival::Held { replaces: None },
    }
}

/// Whether `command` was executed here and has no record any more.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == is_retired_in(table@, *command),
))]
pub(super) fn is_retired(table: &CommandTable, command: &CommandId) -> bool {
    table.record(command).is_none() && matches!(table.phase_of(command), Some(Phase::Executed))
}

// ---- When a held proposal is adopted ----
/// Whether the command of `proposal` is held under an admission other than the
/// proposal's, and can still be rebound to that (task-d09).
///
/// Every presentation of a command mints its own admission receipt, so a
/// voter that took another presentation first holds the leader's proposal
/// under facts it did not accept. Refused, that voter never adopted the
/// command, and with the chain total, nothing after it. The proposal is kept,
/// the leader's payload is asked for as missing, and the record is rebound to
/// it while nothing is decided over it.
///
/// Never for a proposal of a nothing (task-d121): it has no payload to fetch,
/// and it replaces the record at adoption.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires table.inv(),
    ensures r == rebinds(table@, *proposal),
))]
pub(super) fn awaits_rebind(table: &CommandTable, proposal: &FastAck) -> bool {
    if is_nothing(&proposal.admission) {
        return false;
    }
    match table.record(&proposal.command) {
        Some(record) if record.phase < Phase::Commit => match &record.payload {
            Some(accepted) => *accepted != proposal.admission,
            None => false,
        },
        _ => false,
    }
}

/// What `proposal` waits on before it can be adopted, or `None` if it can be
/// adopted now: its own command while the record is not initialized or awaits
/// a rebind, else its first dependency below ACCEPT.
///
/// Initialized, not merely known. A proposal that arrived before the payload
/// leaves a placeholder, and a placeholder cannot be accepted: there is
/// nothing to accept an order *for* yet. It stays held until the payload
/// arrives, from the submission or from the leader that proposed it. Nor
/// under other facts than the proposal's: that one waits for the leader's
/// payload to be bound.
///
/// Nor with the admission digest alone (task-d90): a record that a Sync
/// installed, or that was restored from a dependency row whose payload row was
/// never written, is initialized with no payload here, and adopted it was a
/// slow vote no recovery could re-execute from.
///
/// A proposal of a nothing (task-d121) waits on neither: it has no payload,
/// and adoption makes or replaces its record.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
    ensures
        match r {
            None => may_adopt(table@, payloads@, *proposal),
            Some(b) => waits_on(table@, payloads@, *proposal, b),
        },
))]
pub(super) fn blocker(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    proposal: &FastAck,
) -> Option<CommandId> {
    let command = proposal.command;
    if !is_nothing(&proposal.admission) {
        if !table.is_initialized(&command)
            || awaits_rebind(table, proposal)
            || !payloads.contains_key(&command)
        {
            return Some(command);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == proposal.deps@,
            table.inv(),
            has_its_facts(table@, payloads@, *proposal),
            forall|i: int| 0 <= i < iter.index()
                ==> table@.has_reached(#[trigger] proposal.deps@[i], Phase::Accept),
    ))]
    for d in &proposal.deps {
        if !has_reached(table, d, Phase::Accept) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(proposal.deps@.contains(*d));
            }
            return Some(*d);
        }
    }
    None
}

/// The held proposals that can be adopted now, in identity order (task-d46):
/// of those in `check`, held since the last call, and those that wait on a
/// command that the table noted a change for, which are `moved`. Each that
/// cannot be waits again, under what it waits on now.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        btree_map_inv(held),
        btree_set_inv(&moved),
        btree_set_inv(old(check)),
        sets_inv(old(waiters)),
        each_its_own(held@),
    ensures
        btree_set_inv(final(check)),
        sets_inv(final(waiters)),
        final(check)@ == Set::<CommandId>::empty(),
        r@.no_duplicates(),
        forall|c: CommandId| #[trigger] r@.contains(c)
            ==> held@.contains_key(c) && may_adopt(table@, payloads@, held@[c].proposal),
        attended(table@, payloads@, held@, moved@, old(check)@, old(waiters)@) ==> {
            &&& forall|c: CommandId| #[trigger] held@.contains_key(c)
                && may_adopt(table@, payloads@, held@[c].proposal) ==> r@.contains(c)
            &&& attended(
                table@, payloads@, held@, Set::empty(), r@.to_set(), final(waiters)@,
            )
        },
))]
pub(super) fn ready(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    held: &BTreeMap<CommandId, HeldProposal>,
    moved: BTreeSet<CommandId>,
    check: &mut BTreeSet<CommandId>,
    waiters: &mut BTreeMap<CommandId, BTreeSet<CommandId>>,
) -> Vec<CommandId> {
    let mut waiting = Waiters::none();
    core::mem::swap(&mut waiting.under, waiters);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost first = waiting;
        let ghost raised = moved@;
    }
    let mut looked = waiting.take_candidates(held, moved);
    add_all(check, &mut looked);
    *check = BTreeSet::new();
    let mut ready = Vec::new();
    let listed = looked.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = listed.remaining().unref();
        let ghost woken = waiting;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_once(listed.remaining());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == all,
            all.no_duplicates(),
            all.to_set() == looked@,
            table.inv(),
            btree_map_inv(payloads),
            btree_map_inv(held),
            each_its_own(held@),
            waiting.inv(),
            !waiting.examines_all(),
            ready@.no_duplicates(),
            sorted(
                table@, payloads@, held@, all.take(iter.index()).to_set(),
                woken, waiting, ready@,
            ),
    ))]
    for command in listed {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = waiting;
            let ghost found = ready@;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_one(all, iter.index());
        }
        if let Some(proposal) = held.get(command) {
            match blocker(table, payloads, &proposal.proposal) {
                None => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        lemma_listed_push(ready@, *command);
                    }
                    ready.push(*command);
                }
                Some(on) => waiting.wait(on, *command),
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_sorted_next(
                table@, payloads@, held@, all.take(iter.index()).to_set(), *command,
                woken, before, waiting, found, ready@,
            );
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_took_all(all);
        if attended(table@, payloads@, held@, raised, old(check)@, old(waiters)@) {
            lemma_attended(
                table@, payloads@, held@, raised, old(check)@, looked@,
                first, woken, waiting, ready@,
            );
        }
    }
    core::mem::swap(waiters, &mut waiting.under);
    ready
}

/// What becomes of a held proposal that is adopted.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Taken {
    /// The record has the proposal's order, or was decided already.
    Yes {
        /// It was held under facts, which a nothing replaced.
        replaced: bool,
    },
    /// It waits for something: it was not ready.
    Waits,
    /// This replica acknowledged, or decided, the command under these other
    /// facts.
    Conflicts(Digest32),
}

/// Take `proposal` as this replica's own order of the command.
///
/// A nothing replaces what is held below COMMIT, as a Sync's entry does
/// (task-d121, #327 review A3): only where the adoption then takes.
///
/// The proposal asserts the admission it was ordered under. Adopted under
/// other attested facts, this replica would execute a command the quorum
/// never admitted as such, once committed, from the leader's frontier or from
/// its peers' acknowledgements, which match the leader's (task-d09). Below
/// ACCEPT such a proposal is not ready ([`awaits_rebind`]); this is a record
/// past it, whose facts this replica acknowledged, and the proposal is
/// refused.
///
/// The logs follow the leader's from here (task-d34, F7), as a Sync's
/// installation aligns them. A command already learned or executed (installed
/// from a Sync, or durable across a restart) keeps its phase: the proposal
/// only supplies the new ballot's order.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        old(table)@.has_room(),
        old(history).inv(),
        proposal.seqnum is Some,
    ensures
        final(table).inv(),
        final(history).inv(),
        *final(history) == (History {
            payloads: final(history).payloads,
            bindings: final(history).bindings,
            served_payloads: final(history).served_payloads,
            ..*old(history)
        }),
        adopts_it(old(table)@, final(table)@, *proposal, key@, r),
        final(history).attested() == old(history).attested().without(
            proposal.command,
            r == (Taken::Yes { replaced: true }),
        ),
        may_adopt(old(table)@, old(history).payloads@, *proposal)
            && !old(table)@.history.contains(proposal.command) ==> r != Taken::Waits,
))]
pub(super) fn adopt(
    table: &mut CommandTable,
    history: &mut History,
    proposal: &FastAck,
    key: &[u8],
) -> Taken {
    let command = proposal.command;
    if !table.accepts(&command, &proposal.deps) {
        return Taken::Waits;
    }
    let mut replaced = false;
    if is_nothing(&proposal.admission) {
        replaced = take_nothing(
            table,
            &mut history.payloads,
            &mut history.bindings,
            &mut history.served_payloads,
            command,
            key,
        );
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost valued = table@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_valued_for(old(table)@, valued, *proposal, key@);
    }
    let accepted = match table.record(&command) {
        Some(record) => record.payload,
        None => None,
    };
    match accepted {
        Some(accepted) => {
            if accepted != proposal.admission {
                return Taken::Conflicts(accepted);
            }
        }
        None => return Taken::Waits,
    }
    if let Some(number) = proposal.seqnum {
        table.record_leader_path(command, number, Some(proposal.ballot), &proposal.paths);
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost ordered = table@;
    }
    if !has_reached(table, &command, Phase::Commit) {
        let deps = copied_deps(&proposal.deps);
        let _taken = table.adopt(command, deps, Some(&proposal.paths), proposal.path);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_takes_order(old(table)@, valued, ordered, table@, *proposal, key@, _taken);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_adopts_it(old(table)@, valued, ordered, table@, *proposal, key@);
    }
    Taken::Yes { replaced }
}

#[cfg(test)]
mod tests {
    use coord_core::effect::BootId;
    use coord_types::ids::ReplicaIncarnation;

    use super::*;

    const fn batch(sequence: u64) -> BarrierId {
        BarrierId {
            node_generation: ReplicaIncarnation::ZERO,
            boot_id: BootId([1; 16]),
            sequence,
        }
    }

    /// A ballot's adoption whose batch is still in flight says nothing of the
    /// adoption that the next ballot puts in its place. Counted as durable by
    /// it, the later one was committed up to the new leader's frontier before
    /// its own row was on disk (task-d139).
    #[test]
    fn an_adoption_is_durable_only_by_its_own_batch() {
        let command = CommandId(Digest32([7; 32]));
        let mut adopted = Adoptions::new();
        adopted.take(command, 9, batch(1));
        adopted.take(command, 2, batch(2));

        adopted.written(command, batch(1));
        assert!(!adopted.is_due(&command, 9));
        assert_eq!(adopted.offered(), 0);

        adopted.written(command, batch(2));
        assert!(adopted.is_due(&command, 2));
        assert!(!adopted.is_due(&command, 1));
        assert_eq!(adopted.due(9), [(2, command)]);
    }
}
