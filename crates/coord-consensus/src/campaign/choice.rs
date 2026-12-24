//! What a candidate decided, and how far its binding and publication have
//! come (task-26, task-d120, task-d121).
//!
//! Until the decision is submitted for binding it may be dropped and made
//! again. From then on it never changes, and it is published only once its
//! binding is durable.
#![expect(clippy::collapsible_if, reason = "Verus reads no let chain")]
use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use coord_core::effect::BarrierId;
use coord_types::CommandId;

#[cfg(verus_keep_ghost)]
use super::proof::*;
use crate::phase::Phase;
use crate::recovery::SyncDecision;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {laws, crate::phase::proof::phase::comparisons};

} // verus!
/// The decision of one ballot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub(super) struct Choice {
    pub(super) decision: Option<SyncDecision>,
    /// The barrier it was submitted for binding under.
    pub(super) bound: Option<BarrierId>,
    /// The binding is durable.
    pub(super) durable: bool,
    /// The Sync was published.
    pub(super) published: bool,
    /// What the selection waits for before it is bound: the commands
    /// [`crate::follower::Follower`]'s selection read named missing when
    /// the decision was checked, less those supplied since. `None` until
    /// the decision is checked, which is once per decision: the
    /// whole-selection checks and this read ran again on every payload
    /// frame, and a candidate behind by 836 commands spent 12 s of its
    /// domain thread in them before it led (#98, the takeover gap).
    pub(super) awaited: Option<BTreeSet<CommandId>>,
    /// The dependency a selection was refused as `Behind` on while a
    /// voter's report was still unread (task-d120): the campaign waits
    /// for the reports it hasn't read and selects again as each one
    /// completes.
    pub(super) report_wait: Option<CommandId>,
    /// Whether that wait has ended: the runtime's bound passed, and the
    /// next refusal gives the campaign up.
    pub(super) report_wait_over: bool,
    /// Whether this campaign has waited so at all.
    pub(super) waited: bool,
    /// Something the selection may wait on arrived since it was last
    /// tried (task-d33).
    pub(super) supply_moved: bool,
    /// How many times something did while the campaign had not selected
    /// (diagnostic, task-d33).
    pub(super) supply_moves: u64,
}

/// Whether two lists name the same dependencies in the same order.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (a@ == b@)))]
fn same_deps(a: &[CommandId], b: &[CommandId]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= a@.len(),
            a@.len() == b@.len(),
            a@.take(i as int) == b@.take(i as int),
        decreases a@.len() - i,
    ))]
    while i < a.len() {
        if a[i] != b[i] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(a@[i as int] != b@[i as int]);
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(a@.take(i + 1) =~= a@.take(i as int).push(a@[i as int]));
            assert(b@.take(i + 1) =~= b@.take(i as int).push(b@[i as int]));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(a@.take(i as int) =~= a@);
        assert(b@.take(i as int) =~= b@);
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Choice {
    /// Nothing decided.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r == undecided(),
    ))]
    pub(super) const fn new() -> Self {
        Choice {
            decision: None,
            bound: None,
            durable: false,
            published: false,
            awaited: None,
            report_wait: None,
            report_wait_over: false,
            waited: false,
            supply_moved: false,
            supply_moves: 0,
        }
    }

    /// What was bound durably before a crash.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r == (Choice { decision: Some(decision), durable: true, ..undecided() }),
    ))]
    pub(super) fn resumed(decision: SyncDecision) -> Self {
        let mut choice = Choice::new();
        choice.decision = Some(decision);
        choice.durable = true;
        choice
    }

    /// Whether the decision is submitted for binding: from then on it stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.is_settled()))]
    pub(super) const fn settled(&self) -> bool {
        self.bound.is_some() || self.durable
    }

    /// `decision` is selected, where none is. Refused as `Behind`, it waits
    /// again.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            old(self).decision is None ==> *final(self) == (Choice {
                decision: Some(decision),
                report_wait: None,
                ..*old(self)
            }),
            old(self).decision is Some ==> *final(self) == *old(self),
    ))]
    pub(super) fn select(&mut self, decision: SyncDecision) {
        if self.decision.is_none() {
            self.decision = Some(decision);
            self.report_wait = None;
        }
    }

    /// Drop the decision, to select again.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            !old(self).is_settled(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            *final(self) == (Choice { decision: None, awaited: None, ..*old(self) }),
    ))]
    fn drop_decision(&mut self) {
        self.decision = None;
        self.awaited = None;
    }

    /// Something the selection may wait on arrived.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            final(self).supply_moved,
            final(self).same_but_supply(*old(self)),
            final(self).supply_moves == if old(self).decision is None {
                one_more(old(self).supply_moves)
            } else {
                old(self).supply_moves
            },
    ))]
    pub(super) const fn supply_moved(&mut self) {
        self.supply_moved = true;
        if self.decision.is_none() {
            self.supply_moves = self.supply_moves.saturating_add(1);
        }
    }

    /// The selection just tried waits for the other voters, on `command`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            !old(self).is_settled(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            *final(self) == (Choice {
                report_wait: Some(command),
                waited: true,
                ..*old(self)
            }),
    ))]
    pub(super) const fn waits_on(&mut self, command: CommandId) {
        self.report_wait = Some(command);
        self.waited = true;
    }

    /// The wait has passed: every voter answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            *final(self) == (Choice { report_wait_over: true, ..*old(self) }),
    ))]
    pub(super) const fn passed(&mut self) {
        self.report_wait_over = true;
    }

    /// Wait for the reports not read yet, on `missing`, and drop the
    /// decision ([`super::Campaign::wait_for_reports`]). `false`, and
    /// nothing changes, once `everyone` answered or the wait has ended, or
    /// once the decision is settled.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            r == (!everyone && !old(self).report_wait_over && !old(self).is_settled()),
            r ==> *final(self) == (Choice {
                decision: None,
                awaited: None,
                report_wait: Some(missing),
                waited: true,
                ..*old(self)
            }),
            !r ==> *final(self) == *old(self),
    ))]
    pub(super) fn wait_for_reports(&mut self, missing: CommandId, everyone: bool) -> bool {
        if self.report_wait_over || self.settled() || everyone {
            return false;
        }
        self.waits_on(missing);
        self.drop_decision();
        true
    }

    /// Wait for the voters that could send `missing`, keeping the decision
    /// ([`super::Campaign::wait_for_payload_holders`]). `false`, and nothing
    /// changes, where the wait has passed or runs already, or the decision
    /// is settled.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            r == (!old(self).report_wait_over && old(self).report_wait is None
                && !old(self).is_settled()),
            r ==> *final(self) == (Choice {
                report_wait: Some(missing),
                waited: true,
                ..*old(self)
            }),
            !r ==> *final(self) == *old(self),
    ))]
    pub(super) fn wait_for_payload_holders(&mut self, missing: CommandId) -> bool {
        if self.report_wait_over || self.report_wait.is_some() || self.settled() {
            return false;
        }
        self.waits_on(missing);
        true
    }

    /// End the wait: its bound passed. Whether it was waiting: with no wait
    /// running nothing changes ([`super::Campaign::end_report_wait`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            r == old(self).report_wait is Some,
            r ==> *final(self) == (Choice {
                decision: None,
                awaited: None,
                report_wait: None,
                report_wait_over: true,
                supply_moved: true,
                supply_moves: if old(self).report_wait_over {
                    old(self).supply_moves
                } else {
                    one_more(old(self).supply_moves)
                },
                ..*old(self)
            }),
            !r ==> *final(self) == *old(self),
    ))]
    pub(super) fn end_report_wait(&mut self) -> bool {
        if self.report_wait.is_none() {
            return false;
        }
        // The wait ends once, and the selection made after it may cost
        // one more assembly.
        if !self.report_wait_over {
            self.supply_moves = self.supply_moves.saturating_add(1);
        }
        self.report_wait = None;
        self.report_wait_over = true;
        self.supply_moved = true;
        self.drop_decision();
        true
    }

    /// End the wait at once, running or not, and drop the decision
    /// ([`super::Campaign::pass_report_wait`]). `false`, and nothing
    /// changes, where the wait has passed already or the decision is
    /// settled.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            r == (!old(self).report_wait_over && !old(self).is_settled()),
            r ==> *final(self) == (Choice {
                decision: None,
                awaited: None,
                report_wait: None,
                report_wait_over: true,
                supply_moved: true,
                supply_moves: one_more(old(self).supply_moves),
                ..*old(self)
            }),
            !r ==> *final(self) == *old(self),
    ))]
    pub(super) fn pass_report_wait(&mut self) -> bool {
        if self.report_wait_over || self.settled() {
            return false;
        }
        self.report_wait_over = true;
        self.report_wait = None;
        self.supply_moved = true;
        // The wait ends once, and the selection made again costs one
        // more assembly.
        self.supply_moves = self.supply_moves.saturating_add(1);
        self.drop_decision();
        true
    }

    /// The decision is submitted for durable binding under `barrier`:
    /// it waits for no report or payload holder any more (task-d121).
    /// Nothing changes where there is none, or it is settled already.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            *final(self) == if old(self).decision is Some && !old(self).is_settled() {
                Choice { bound: Some(barrier), report_wait: None, ..*old(self) }
            } else {
                *old(self)
            },
    ))]
    pub(super) fn bind(&mut self, barrier: BarrierId) {
        if self.decision.is_some() && !self.settled() {
            self.bound = Some(barrier);
            self.report_wait = None;
        }
    }

    /// `barrier` is durable. Whether the decision is durably bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            r == (old(self).durable || old(self).bound == Some(barrier)),
            *final(self) == (Choice { durable: r, ..*old(self) }),
    ))]
    pub(super) fn on_durable(&mut self, barrier: BarrierId) -> bool {
        if let Some(bound) = self.bound {
            if bound == barrier {
                self.durable = true;
            }
        }
        self.durable
    }

    /// The Sync is published. Nothing changes where its binding isn't
    /// durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            *final(self) == (Choice {
                published: old(self).published || old(self).durable,
                ..*old(self)
            }),
    ))]
    pub(super) const fn publish(&mut self) {
        if self.durable {
            self.published = true;
        }
    }

    /// Mark committed every entry selected that `executed` answers for with
    /// the dependencies selected, or with none kept
    /// ([`super::Campaign::commit_executed`]). A decision that is settled
    /// stays as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            forall|c: &CommandId| #[trigger] executed.requires((c,)),
            old(self).decision is Some ==> btree_map_inv(&old(self).decision->0.entries),
        ensures
            final(self).inv(),
            old(self).leads_to(*final(self)),
            match old(self).decision {
                Some(before) if !old(self).is_settled() => {
                    &&& final(self).decision matches Some(after)
                        && btree_map_inv(&after.entries)
                        && commits_executed(executed, before, after)
                    &&& *final(self) == (Choice {
                        decision: final(self).decision,
                        ..*old(self)
                    })
                },
                _ => *final(self) == *old(self),
            },
    ))]
    pub(super) fn commit_executed<E>(&mut self, executed: E)
    where
        E: Fn(&CommandId) -> Option<Option<Vec<CommandId>>>,
    {
        if self.settled() {
            return;
        }
        let Some(mut decision) = self.decision.take() else {
            return;
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = decision;
        }
        let mut commit: Vec<CommandId> = Vec::new();
        let listed = decision.entries.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = listed.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            crate::recovery::proof::lemma_listing(decision.entries@, all);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                decision == before,
                listing(before.entries@, all),
                forall|c: &CommandId| #[trigger] executed.requires((c,)),
                chosen(executed, all.take(iter.index()), commit@),
        ))]
        for (command, entry) in listed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost so_far = commit@;
            }
            let mut says = false;
            if entry.phase < Phase::Commit {
                let answer = executed(command);
                says = match &answer {
                    None => false,
                    Some(None) => true,
                    Some(Some(deps)) => same_deps(deps, &entry.deps),
                };
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(says_so(executed, *command, *entry, answer, says));
                }
            }
            if says {
                commit.push(*command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(all[iter.index()] == (command, entry));
                lemma_chosen_next(executed, before.entries@, all, iter.index(), so_far, commit@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(all.len() as int) =~= all);
        }
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= commit@.len(),
                btree_map_inv(&decision.entries),
                decision == (SyncDecision { entries: decision.entries, ..before }),
                listing(before.entries@, all),
                chosen(executed, all, commit@),
                raised(before.entries@, commit@.take(i as int), decision.entries@),
            decreases commit@.len() - i,
        ))]
        while i < commit.len() {
            let command = commit[i];
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost entries = decision.entries@;
            }
            if let Some(mut entry) = decision.entries.remove(&command) {
                entry.phase = Phase::Commit;
                decision.entries.insert(command, entry);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(decision.entries@ =~= entries.insert(command, entry));
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_raised_next(
                    executed, before.entries@, all, commit@, i as int, entries, decision.entries@,
                );
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(commit@.take(i as int) =~= commit@);
            lemma_commits(executed, before, all, commit@, decision);
        }
        self.decision = Some(decision);
    }
}
