//! Sealed membership handoff (task-54; design Sections 4.8, 10.3.2,
//! 23 G5).
//!
//! Membership is a stop-and-transfer extension, deliberately not an
//! ordinary KV write and deliberately not joint consensus. The
//! lifecycle is `Stable -> Preparing -> Sealing -> TerminalRecovery ->
//! Installing -> Activating -> Stable`, with a cancellation back to
//! `Stable` that is only available before sealing -- and this module is
//! the vocabulary, the certificates and, above all, the rule for
//! choosing where a recovering coordinator resumes.
//!
//! That last part is the whole of it. A coordinator dies at some point
//! in the transition and another one takes over; what it must *not* do
//! is believe a label. The lifecycle name the dead coordinator was
//! holding is not evidence, a missing local record is not evidence, and
//! a timeout is not evidence. [`resume`] takes only durable records
//! that some replica made -- stances, certificates, installations --
//! and every stage it returns is justified by one of them.
//!
//! The certificates and what each requires:
//!
//! * [`SealCertificate`]: a majority of the *old* voters have durably
//!   fenced ordinary voting for the whole old configuration, across
//!   ballots. Handoff-only recovery stays possible; nothing else does.
//! * [`CancellationCertificate`]: a majority of the old voters have
//!   durably refused the transition instead, and none of them sealed.
//!   A voter records one stance per transition and never reverses it
//!   ([`StanceLedger`]), so two majorities cannot form and a seal and a
//!   cancellation can never both authorize a continuation; and a single
//!   fence refuses the certificate outright, because cancellation is
//!   what happens before the seal and nothing else.
//! * [`TerminalCertificate`]: after the seal, a majority of the old
//!   voters report the same terminal root. Each sealed voter reports
//!   once and never reports another root ([`StanceLedger::report_terminal`]),
//!   so two majorities cannot certify two roots. Mixed roots are refused
//!   rather than merged, and there is no selection without a seal -- an
//!   applied KV view or a closed frontend defines no terminal state.
//! * [`ActivationCertificate`]: a majority of the *successor* set have
//!   durably installed that exact terminal root. A new majority formed
//!   without old authority is disaster recovery, not handoff, and this
//!   module has no way to express it.
//!
//! Three things are structurally impossible here rather than checked
//! for: a fence cleared by a retry (a stance never reverses, and a
//! cancelled transition stays cancelled after another one replaces it),
//! a second terminal root (one report per sealed voter, selected by an
//! old majority after the seal), and a return to `Stable` once any
//! voter has sealed ([`resume`] has no path to it).
//!
//! The successor is not in that list. The transition's subject binds
//! it, but as a digest this module cannot open, and a terminal report
//! carries only the root; so [`select_terminal`] names whatever
//! successor its caller passes. Binding the successor to what the old
//! majority reported is the caller's obligation: the caller derives it
//! from the reported terminal state and makes the root cover it
//! (task-56 hashes the successor set into the terminal root), so racing
//! successor sets become mixed roots and are refused here.
//!
//! The module is pure: no I/O, no clock, no row encoding. Where the
//! stances live, what the terminal root is computed over and how a
//! successor is staged are the implementing tasks' (task-55, task-56,
//! task-57).
use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use coord_types::identity::Digest32;
use coord_types::ids::{ConfigurationEpoch, ReplicaId};
use serde::{Deserialize, Serialize};

use crate::quorum::EpochVoters;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {laws, configuration_epoch::comparisons, transition::comparisons};

} // verus!
/// One membership transition's identity.
///
/// `subject` binds the domain, both epochs and the exact successor
/// incarnations. Carried as a digest because this module decides
/// nothing about the bytes -- only that everyone who records anything
/// about a transition recorded it about the same one. Two transitions
/// differing in any of those are different transitions, and a stale
/// attempt is therefore a different subject rather than an older
/// version of this one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Transition {
    /// The configuration being left.
    pub from: ConfigurationEpoch,
    /// The configuration being entered.
    pub to: ConfigurationEpoch,
    /// Digest binding the domain, both epochs and the successor.
    pub subject: Digest32,
}

/// What one old voter durably decided about one transition.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Stance {
    /// Ordinary voting is fenced for the whole old configuration,
    /// across every ballot of it. Irreversible.
    Sealed,
    /// This transition is refused. Available only while nothing has
    /// sealed.
    Cancelled,
}

/// One old voter's durable record about one transition.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StanceRecord {
    /// The recording voter.
    pub voter: ReplicaId,
    /// The transition it is about.
    pub transition: Transition,
    /// What it decided.
    pub stance: Stance,
}

/// Why a voter could not record a stance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum StanceError {
    /// This replica does not vote in the old configuration.
    NotAVoter,
    /// The transition leaves another configuration than this voter's.
    EpochMismatch,
    /// The opposite stance for the transition this voter already
    /// decided. A voter that could reverse itself would let a seal and
    /// a cancellation both certify, and a retry would clear a fence.
    Reversal {
        /// What it already holds.
        held: Stance,
    },
    /// This voter has sealed, so the old configuration is fenced and
    /// the recorded transition is the one that must be finished.
    /// Another transition is not an alternative to it.
    Sealed {
        /// The transition it sealed.
        held: Transition,
    },
}

/// Why a voter could not report a terminal root.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum TerminalReportError {
    /// This voter has not durably sealed the transition. Before its own
    /// fence it can still accept work, so what it would report is not
    /// terminal.
    NotSealed,
    /// This voter already reported another root. One voter in two
    /// majorities for two roots is exactly how two terminal certificates
    /// would form, so the first report is the only one.
    Conflicting {
        /// The root it already reported.
        held: Digest32,
    },
}

/// One old voter's durable stance row.
///
/// Besides the current stance it keeps every transition this voter
/// cancelled in the epoch, and once it has sealed, the one terminal root
/// it reported. A cancellation is not released by being replaced: a
/// delayed seal request for a cancelled transition names the same
/// subject, and a voter that had forgotten its refusal would record both
/// stances for it. The tombstones grow by one per cancelled transition
/// and are dropped with the epoch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Clone, Debug)]
pub struct StanceLedger {
    voter: ReplicaId,
    epoch: ConfigurationEpoch,
    held: Option<StanceRecord>,
    cancelled: BTreeSet<Transition>,
    terminal: Option<TerminalReport>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StanceLedger {
    /// An empty ledger for `voter` of `epoch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@.sound(),
            r@ == Row::empty(voter, epoch),
    ))]
    pub const fn new(voter: ReplicaId, epoch: ConfigurationEpoch) -> Self {
        StanceLedger {
            voter,
            epoch,
            held: None,
            cancelled: BTreeSet::new(),
            terminal: None,
        }
    }

    /// Rebuild from a durable row: the current stance, the transitions
    /// cancelled earlier in the epoch, and the terminal report if one
    /// was made.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires btree_set_inv(&cancelled),
        ensures
            r.inv(),
            r@ == (Row { voter, epoch, held, cancelled: cancelled@, terminal }),
    ))]
    pub const fn recovered(
        voter: ReplicaId,
        epoch: ConfigurationEpoch,
        held: Option<StanceRecord>,
        cancelled: BTreeSet<Transition>,
        terminal: Option<TerminalReport>,
    ) -> Self {
        StanceLedger {
            voter,
            epoch,
            held,
            cancelled,
            terminal,
        }
    }

    /// What this voter holds, if anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.held))]
    pub const fn held(&self) -> Option<StanceRecord> {
        self.held
    }

    /// Transitions this voter cancelled before the one it holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.cancelled))]
    pub const fn cancelled(&self) -> &BTreeSet<Transition> {
        &self.cancelled
    }

    /// The terminal report this voter made, if any.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.terminal))]
    pub const fn terminal(&self) -> Option<TerminalReport> {
        self.terminal
    }

    /// Every stance this voter has recorded in the epoch: the retained
    /// cancellations and the current stance.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures self@.sound() ==> forall|record: StanceRecord|
            #[trigger] r@.contains(record) <==> self@.says(record),
    ))]
    pub fn records(&self) -> Vec<StanceRecord> {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_transitions_ordered();
        }
        let mut records = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref().to_set() == self@.cancelled,
                self@.sound() ==> refusals(
                    records@,
                    self@.voter,
                    iter.seq().unref().take(iter.index()).to_set(),
                ),
                iter.index() == iter.seq().len() && self@.sound()
                    ==> refusals(records@, self@.voter, self@.cancelled),
        ))]
        for transition in self.cancelled.iter() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_next(iter.seq().unref(), iter.index());
                assert(iter.seq().unref()[iter.index()] == *transition);
                assert(iter.seq().unref().contains(*transition));
                lemma_refusal(
                    records@,
                    self@.voter,
                    iter.seq().unref().take(iter.index()).to_set(),
                    *transition,
                );
            }
            // Never so in a ledger that `record` wrote.
            let held = match self.held {
                Some(held) => held.transition == *transition,
                None => false,
            };
            if held {
                continue;
            }
            records.push(StanceRecord {
                voter: self.voter,
                transition: *transition,
                stance: Stance::Cancelled,
            });
        }
        if let Some(held) = self.held {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_pushed(records@, held);
            }
            records.push(held);
        }
        records
    }

    /// Whether this voter's ordinary voting is fenced.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.fenced()))]
    pub fn fenced(&self) -> bool {
        matches!(
            self.held,
            Some(StanceRecord {
                stance: Stance::Sealed,
                ..
            })
        )
    }

    /// Record `stance` about `transition`.
    ///
    /// Repeating what is already recorded succeeds and changes nothing,
    /// which is what makes a retry after a lost reply safe. Everything
    /// else that would change a decision is refused: the fence is the
    /// one thing in the lifecycle that nothing may undo, and the reason
    /// a seal and a cancellation cannot both certify is that this
    /// refusal happens in one voter, once -- including for a transition
    /// it cancelled before the one it holds now.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(),
        ensures
            final(self).inv(),
            old(self)@.sound() ==> final(self)@.sound() && old(self)@.stands(final(self)@),
            final(self)@.terminal == old(self)@.terminal,
            match r {
                Ok(record) => {
                    &&& record == (StanceRecord { voter: old(self)@.voter, transition, stance })
                    &&& voters@.contains(record.voter)
                    &&& transition.from == old(self)@.epoch
                    &&& voters.of_epoch() == old(self)@.epoch
                    &&& final(self)@.says(record)
                },
                Err(why) => {
                    &&& final(self)@ == old(self)@
                    &&& match why {
                        StanceError::NotAVoter => !voters@.contains(old(self)@.voter),
                        StanceError::EpochMismatch => transition.from != old(self)@.epoch
                            || voters.of_epoch() != old(self)@.epoch,
                        StanceError::Reversal { held } => old(self)@.sound() ==> {
                            &&& held != stance
                            &&& old(self)@.says(
                                StanceRecord { voter: old(self)@.voter, transition, stance: held },
                            )
                        },
                        StanceError::Sealed { held } => {
                            &&& old(self)@.fenced()
                            &&& old(self)@.held->0.transition == held
                            &&& held != transition
                        },
                    }
                },
            },
    ))]
    pub fn record(
        &mut self,
        voters: &EpochVoters,
        transition: Transition,
        stance: Stance,
    ) -> Result<StanceRecord, StanceError> {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_transitions_ordered();
        }
        if !voters.is_voter(&self.voter) {
            return Err(StanceError::NotAVoter);
        }
        if transition.from != self.epoch || voters.epoch() != self.epoch {
            return Err(StanceError::EpochMismatch);
        }
        let record = StanceRecord {
            voter: self.voter,
            transition,
            stance,
        };
        if let Some(held) = self.held {
            if held == record {
                return Ok(record);
            }
            if held.transition == transition {
                return Err(StanceError::Reversal { held: held.stance });
            }
        }
        // A transition cancelled earlier stays cancelled. Its tombstone
        // answers a repeated refusal and refuses a late seal, which is
        // the same subject arriving after another transition replaced
        // it, not a new attempt.
        if self.cancelled.contains(&transition) {
            return match stance {
                Stance::Cancelled => Ok(record),
                Stance::Sealed => Err(StanceError::Reversal {
                    held: Stance::Cancelled,
                }),
            };
        }
        match self.held {
            Some(held) if held.stance == Stance::Sealed => {
                return Err(StanceError::Sealed {
                    held: held.transition,
                });
            }
            // A cancelled transition released the domain, so another one
            // may start. Its cancellation moves to the tombstones rather
            // than being overwritten.
            Some(held) => {
                self.cancelled.insert(held.transition);
            }
            None => {}
        }
        self.held = Some(record);
        Ok(record)
    }

    /// Report `terminal_root` as the terminal state of `transition`,
    /// which this voter must have durably sealed.
    ///
    /// Once only. Repeating the same root succeeds and changes nothing,
    /// for the same retry reason as [`StanceLedger::record`]; any other
    /// root is refused. That refusal is what [`select_terminal`]'s
    /// intersection argument rests on: a voter that could report two
    /// roots would sit in one majority for each, and two coordinators
    /// could select two terminal certificates for one transition.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires old(self).inv(),
        ensures
            final(self).inv(),
            old(self)@.sound() ==> final(self)@.sound() && old(self)@.stands(final(self)@),
            match r {
                Ok(report) => {
                    &&& report == (TerminalReport {
                        voter: old(self)@.voter,
                        transition,
                        terminal_root,
                    })
                    &&& old(self)@.held == Some(sealed_by(old(self)@.voter, transition))
                    &&& final(self)@ == (Row { terminal: Some(report), ..old(self)@ })
                },
                Err(why) => {
                    &&& final(self)@ == old(self)@
                    &&& match why {
                        TerminalReportError::NotSealed => old(self)@.held
                            != Some(sealed_by(old(self)@.voter, transition)),
                        TerminalReportError::Conflicting { held } => {
                            &&& old(self)@.terminal matches Some(report)
                            &&& report.terminal_root == held
                            &&& old(self)@.sound() ==> held != terminal_root
                        },
                    }
                },
            },
    ))]
    pub fn report_terminal(
        &mut self,
        transition: Transition,
        terminal_root: Digest32,
    ) -> Result<TerminalReport, TerminalReportError> {
        let sealed = StanceRecord {
            voter: self.voter,
            transition,
            stance: Stance::Sealed,
        };
        match self.held {
            Some(held) if held == sealed => {}
            _ => return Err(TerminalReportError::NotSealed),
        }
        let report = TerminalReport {
            voter: self.voter,
            transition,
            terminal_root,
        };
        match self.terminal {
            Some(held) if held == report => Ok(report),
            Some(held) => Err(TerminalReportError::Conflicting {
                held: held.terminal_root,
            }),
            None => {
                self.terminal = Some(report);
                Ok(report)
            }
        }
    }
}

/// Why a certificate could not be formed, or a stage could not be
/// chosen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum HandoffError {
    /// A record came from a replica that does not vote where it must.
    NotAVoter {
        /// The sender.
        replica: ReplicaId,
    },
    /// A record is about another transition.
    WrongTransition,
    /// The voter set offered is not the configuration the transition
    /// leaves, or the successor offered is not the one it enters. A
    /// majority is a majority of that exact configuration; counted over
    /// some other set it is not a weaker certificate, it is none.
    EpochMismatch,
    /// The successor configuration offered for activation is not the
    /// one the terminal certificate names. The certificate was selected
    /// by the old majority for that successor and no other.
    WrongSuccessor,
    /// A cancellation was asked for after some voter sealed the
    /// transition. Cancellation is a pre-seal outcome: one fence is
    /// already irreversible, so the transition continues or blocks, and
    /// the refusals arrived too late to be a certificate.
    Fenced {
        /// A voter that sealed.
        by: ReplicaId,
    },
    /// Fewer than a majority.
    NoQuorum {
        /// Distinct replicas offered.
        have: usize,
        /// A majority of the configuration.
        need: usize,
    },
    /// Terminal reports of one transition disagree about the state or
    /// the successor. Merged they would be a history nobody agreed on,
    /// so they are refused.
    MixedTerminal,
    /// A terminal certificate was asked for without a durable seal. An
    /// applied KV view, a closed frontend or a vanished client is not a
    /// fence and defines no terminal state.
    NotSealed,
    /// An installation names a terminal root other than the
    /// certificate's.
    WrongTerminalRoot,
    /// A terminal report came from a voter that is not among the seal's
    /// signers. Its own fence is not in evidence, so it may still be
    /// accepting work and what it calls terminal is not; counted, it
    /// could complete a majority that omits a command chosen by it and a
    /// sealed voter. A voter that sealed after the certificate was
    /// formed counts once the seal is certified again over its record.
    ReporterNotSealed {
        /// The reporter.
        replica: ReplicaId,
    },
    /// A seal and a cancellation both certified one transition. The
    /// stance rules make this unreachable, so finding it is a reason to
    /// stop rather than to choose.
    SealedAndCancelled,
    /// Some voter is fenced by a different transition. The domain
    /// permits one at a time and a fence belongs to the configuration,
    /// not to whoever started it, so the recorded transition is the one
    /// that must be finished -- this one has nothing to resume.
    FencedByAnother {
        /// The transition that fenced it.
        held: Transition,
    },
}

/// A majority of the old voters have durably fenced the old
/// configuration.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Debug)]
pub struct SealCertificate {
    transition: Transition,
    signers: BTreeSet<ReplicaId>,
}

// A derive cannot show that the copy's set is one the standard library made.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Clone for SealCertificate {
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@))]
    fn clone(&self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        SealCertificate {
            transition: self.transition,
            signers: self.signers.clone(),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SealCertificate {
    /// The transition it seals.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.transition))]
    pub const fn transition(&self) -> Transition {
        self.transition
    }

    /// The voters that fenced.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == self@.signers,
            btree_set_inv(r),
    ))]
    pub const fn signers(&self) -> &BTreeSet<ReplicaId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        &self.signers
    }
}

/// A majority of the old voters have durably refused the transition.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Clone, Debug)]
pub struct CancellationCertificate {
    transition: Transition,
    signers: BTreeSet<ReplicaId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CancellationCertificate {
    /// The transition it cancels.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.transition))]
    pub const fn transition(&self) -> Transition {
        self.transition
    }

    /// The voters that refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.signers))]
    pub const fn signers(&self) -> &BTreeSet<ReplicaId> {
        &self.signers
    }
}

/// The voters that recorded `wanted` about `transition`, if they are a majority.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Ok(signers) => {
            &&& btree_set_inv(&signers)
            &&& voters.of_epoch() == transition.from
            &&& is_majority(voters@, signers@)
            &&& took(stances@, transition, wanted, signers@)
        },
        Err(why) => {
            &&& voters.of_epoch() == transition.from && all_about(stances@, transition, voters@)
                ==> !certifies(voters@, stances@, transition, wanted)
            &&& !(why is SealedAndCancelled)
        },
    },
))]
fn certify(
    voters: &EpochVoters,
    transition: Transition,
    stances: &[StanceRecord],
    wanted: Stance,
) -> Result<BTreeSet<ReplicaId>, HandoffError> {
    // The majority is of the configuration being left. Counted over
    // another epoch's voters the signers could be a majority of a set
    // that never fenced anything.
    if voters.epoch() != transition.from {
        return Err(HandoffError::EpochMismatch);
    }
    let mut signers = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == stances@,
            btree_set_inv(&signers),
            signers@.subset_of(voters@),
            took(stances@.take(iter.index()), transition, wanted, signers@),
    ))]
    for record in stances {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(stances@[iter.index()] == *record);
            lemma_took_next(stances@, iter.index(), transition, wanted, signers@);
        }
        if !voters.is_voter(&record.voter) {
            return Err(HandoffError::NotAVoter {
                replica: record.voter,
            });
        }
        if record.transition != transition {
            return Err(HandoffError::WrongTransition);
        }
        if record.stance == wanted {
            signers.insert(record.voter);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(stances@.take(stances.len() as int) =~= stances@);
        lemma_took_one(stances@, transition, wanted, signers@);
    }
    let need = voters.majority();
    if signers.len() < need {
        return Err(HandoffError::NoQuorum {
            have: signers.len(),
            need,
        });
    }
    Ok(signers)
}

/// Certify that the old configuration is fenced.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Ok(certificate) => {
            &&& certificate@.transition == transition
            &&& voters.of_epoch() == transition.from
            &&& is_majority(voters@, certificate@.signers)
            &&& took(stances@, transition, Stance::Sealed, certificate@.signers)
            &&& fenced_by(stances@, transition)
        },
        Err(why) => {
            &&& voters.of_epoch() == transition.from && all_about(stances@, transition, voters@)
                ==> !certifies(voters@, stances@, transition, Stance::Sealed)
            &&& !(why is SealedAndCancelled)
        },
    },
))]
pub fn seal(
    voters: &EpochVoters,
    transition: Transition,
    stances: &[StanceRecord],
) -> Result<SealCertificate, HandoffError> {
    let signers = certify(voters, transition, stances, Stance::Sealed)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_sealed_is_fenced(voters@, stances@, transition, signers@);
    }
    Ok(SealCertificate {
        transition,
        signers,
    })
}

/// Certify that the transition was refused before it sealed.
///
/// A single fence forbids it. A voter that sealed will not vote in the
/// old configuration again whatever the others decided, so a
/// cancellation formed beside it would authorize a return to `Stable`
/// that the fence has already made impossible.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Ok(certificate) => {
            &&& certificate@.transition == transition
            &&& voters.of_epoch() == transition.from
            &&& is_majority(voters@, certificate@.signers)
            &&& took(stances@, transition, Stance::Cancelled, certificate@.signers)
            &&& !fenced_by(stances@, transition)
        },
        Err(why) => {
            &&& voters.of_epoch() == transition.from && all_about(stances@, transition, voters@)
                && !fenced_by(stances@, transition)
                ==> !certifies(voters@, stances@, transition, Stance::Cancelled)
            &&& !(why is SealedAndCancelled)
        },
    },
))]
pub fn cancel(
    voters: &EpochVoters,
    transition: Transition,
    stances: &[StanceRecord],
) -> Result<CancellationCertificate, HandoffError> {
    if let Some(fence) = fence(stances, transition, true) {
        return Err(HandoffError::Fenced { by: fence.voter });
    }
    Ok(CancellationCertificate {
        transition,
        signers: certify(voters, transition, stances, Stance::Cancelled)?,
    })
}

/// The first fence that `transition` left (`its_own`), or that another did.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Some(fence) => {
            &&& stances@.contains(fence)
            &&& fence.stance == Stance::Sealed
            &&& (fence.transition == transition) == its_own
        },
        None => forall|i: int| 0 <= i < stances.len()
            && (#[trigger] stances[i]).stance == Stance::Sealed
            ==> (stances[i].transition == transition) != its_own,
    },
))]
fn fence(stances: &[StanceRecord], transition: Transition, its_own: bool) -> Option<StanceRecord> {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == stances@,
            forall|i: int| 0 <= i < iter.index()
                && (#[trigger] stances[i]).stance == Stance::Sealed
                ==> (stances[i].transition == transition) != its_own,
    ))]
    for record in stances {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(stances@[iter.index()] == *record);
        }
        if record.stance == Stance::Sealed && (record.transition == transition) == its_own {
            return Some(*record);
        }
    }
    None
}

/// One old voter's report of the terminal state, made after its own
/// seal is durable and at most once per voter
/// ([`StanceLedger::report_terminal`]).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalReport {
    /// The reporting voter.
    pub voter: ReplicaId,
    /// The transition it is about.
    pub transition: Transition,
    /// Root binding the final common state, history, execution and
    /// revision boundaries, retries, floors, leases, sessions, policy
    /// and checkpoint lineage.
    pub terminal_root: Digest32,
}

/// The one terminal state and successor of a sealed transition.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Debug)]
pub struct TerminalCertificate {
    transition: Transition,
    terminal_root: Digest32,
    successor: BTreeSet<ReplicaId>,
    signers: BTreeSet<ReplicaId>,
}

// As for `SealCertificate`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Clone for TerminalCertificate {
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@))]
    fn clone(&self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        TerminalCertificate {
            transition: self.transition,
            terminal_root: self.terminal_root,
            successor: self.successor.clone(),
            signers: self.signers.clone(),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TerminalCertificate {
    /// Rehydrate a certificate from a record this node made durable.
    ///
    /// Not a way to certify: the only thing that certifies is
    /// [`select_terminal`], and what makes this safe is that the record
    /// being read back was written from one of its results. Naming it
    /// `recovered` rather than `new` is the point -- it reconstructs a
    /// conclusion, it does not reach one.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            btree_set_inv(&successor),
            btree_set_inv(&signers),
        ensures r@ == (Terminal {
            transition,
            terminal_root,
            successor: successor@,
            signers: signers@,
        }),
    ))]
    pub const fn recovered(
        transition: Transition,
        terminal_root: Digest32,
        successor: BTreeSet<ReplicaId>,
        signers: BTreeSet<ReplicaId>,
    ) -> Self {
        TerminalCertificate {
            transition,
            terminal_root,
            successor,
            signers,
        }
    }

    /// The transition it settles.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.transition))]
    pub const fn transition(&self) -> Transition {
        self.transition
    }

    /// The terminal state the successor must install.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.terminal_root))]
    pub const fn terminal_root(&self) -> Digest32 {
        self.terminal_root
    }

    /// The exact successor.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == self@.successor,
            btree_set_inv(r),
    ))]
    pub const fn successor(&self) -> &BTreeSet<ReplicaId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        &self.successor
    }

    /// The old voters that reported it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r@ == self@.signers,
            btree_set_inv(r),
    ))]
    pub const fn signers(&self) -> &BTreeSet<ReplicaId> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
        }
        &self.signers
    }
}

/// Select the terminal certificate of a sealed transition.
///
/// There is no selection without `seal`, and the reason is the whole
/// reason sealing exists: before the fence, an old voter can still
/// accept work, so what it reports as terminal is not terminal. After
/// it, a majority reporting the same root is the terminal state, and
/// any majority a later attempt reads intersects this one in a voter
/// that reported once and will report nothing else -- so a coordinator
/// that dies here is replaced by one that selects the same certificate
/// rather than a competing destination. Reports are counted as given;
/// that each came from its voter's [`StanceLedger::report_terminal`] is
/// what makes them one per voter.
///
/// "After the fence" is about each reporter, not only about the
/// configuration: every report must come from one of `seal`'s signers.
/// A majority sealing does not fence the rest, and a voter outside the
/// signers can still accept a command after reporting, so a certificate
/// it helped prove could omit a command chosen by it together with a
/// sealed voter -- the latent old completion the certificate exists to
/// keep. A voter that sealed late is counted by certifying the seal
/// again with its record among the stances.
///
/// `successor` is copied into the certificate unchecked, because
/// nothing here can compare it with the transition's opaque subject.
/// The caller derives it from the reported terminal state, whose root
/// must cover it, so a different successor is a different root.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires btree_set_inv(successor),
    ensures match r {
        Ok(certificate) => {
            &&& certificate@.transition == seal@.transition
            &&& voters.of_epoch() == seal@.transition.from
            &&& certificate@.successor == successor@
            &&& is_majority(voters@, certificate@.signers)
            &&& certificate@.signers.subset_of(seal@.signers)
            &&& told(
                reports@,
                certificate@.transition,
                certificate@.terminal_root,
                certificate@.signers,
            )
            &&& forall|i: int| 0 <= i < reports.len()
                ==> (#[trigger] reports[i]).terminal_root == certificate@.terminal_root
        },
        Err(HandoffError::MixedTerminal) => exists|i: int, j: int| 0 <= i < reports.len()
            && 0 <= j < reports.len()
            && (#[trigger] reports[i]).terminal_root != (#[trigger] reports[j]).terminal_root,
        Err(HandoffError::ReporterNotSealed { replica }) => !seal@.signers.contains(replica),
        Err(HandoffError::NoQuorum { have, need }) => have < need && need == majority_of(voters@),
        Err(_) => true,
    },
))]
pub fn select_terminal(
    voters: &EpochVoters,
    seal: &SealCertificate,
    successor: &BTreeSet<ReplicaId>,
    reports: &[TerminalReport],
) -> Result<TerminalCertificate, HandoffError> {
    let transition = seal.transition();
    if voters.epoch() != transition.from {
        return Err(HandoffError::EpochMismatch);
    }
    // The first root reported, and whether another was.
    let mut root: Option<Digest32> = None;
    let mut mixed = false;
    let mut signers = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == reports@,
            transition == seal@.transition,
            btree_set_inv(&signers),
            signers@.subset_of(voters@),
            signers@.subset_of(seal@.signers),
            match root {
                None => iter.index() == 0 && signers@.is_empty() && !mixed,
                Some(root) => {
                    &&& reports.len() > 0
                    &&& root == reports[0].terminal_root
                    &&& mixed ==> exists|i: int| 0 <= i < reports.len()
                        && (#[trigger] reports[i]).terminal_root != root
                    &&& !mixed ==> forall|i: int| 0 <= i < iter.index()
                        ==> (#[trigger] reports[i]).terminal_root == root
                    &&& !mixed ==> told(reports@.take(iter.index()), transition, root, signers@)
                },
            },
    ))]
    for report in reports {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(reports@[iter.index()] == *report);
            lemma_told_next(reports@, iter.index(), transition, report.terminal_root, signers@);
        }
        if !voters.is_voter(&report.voter) {
            return Err(HandoffError::NotAVoter {
                replica: report.voter,
            });
        }
        if report.transition != transition {
            return Err(HandoffError::WrongTransition);
        }
        if !seal.signers().contains(&report.voter) {
            return Err(HandoffError::ReporterNotSealed {
                replica: report.voter,
            });
        }
        match root {
            Some(root) => mixed = mixed || root != report.terminal_root,
            None => root = Some(report.terminal_root),
        }
        signers.insert(report.voter);
    }
    if mixed {
        return Err(HandoffError::MixedTerminal);
    }
    let need = voters.majority();
    let Some(terminal_root) = root else {
        return Err(HandoffError::NoQuorum { have: 0, need });
    };
    if signers.len() < need {
        return Err(HandoffError::NoQuorum {
            have: signers.len(),
            need,
        });
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(reports@.take(reports.len() as int) =~= reports@);
    }
    Ok(TerminalCertificate {
        transition,
        terminal_root,
        successor: successor.clone(),
        signers,
    })
}

/// One successor replica's durable installation of the terminal state.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstallRecord {
    /// The installing replica.
    pub replica: ReplicaId,
    /// The transition it is about.
    pub transition: Transition,
    /// The terminal root it installed.
    pub terminal_root: Digest32,
}

/// The successor is authorized to serve.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize))]
#[derive(Clone, Debug)]
pub struct ActivationCertificate {
    transition: Transition,
    terminal_root: Digest32,
    installers: BTreeSet<ReplicaId>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ActivationCertificate {
    /// Rehydrate an activation from a record this node made durable.
    /// See [`TerminalCertificate::recovered`]: it reconstructs a
    /// conclusion, it does not reach one.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r@ == (Activation { transition, terminal_root, installers: installers@ }),
    ))]
    pub const fn recovered(
        transition: Transition,
        terminal_root: Digest32,
        installers: BTreeSet<ReplicaId>,
    ) -> Self {
        ActivationCertificate {
            transition,
            terminal_root,
            installers,
        }
    }

    /// The transition it completes.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.transition))]
    pub const fn transition(&self) -> Transition {
        self.transition
    }

    /// The terminal state the successor installed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.terminal_root))]
    pub const fn terminal_root(&self) -> Digest32 {
        self.terminal_root
    }

    /// The successor replicas that installed it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.installers))]
    pub const fn installers(&self) -> &BTreeSet<ReplicaId> {
        &self.installers
    }
}

/// Activate the successor of `certificate`.
///
/// A majority of the successor set must have durably installed that
/// exact terminal root. Installing something else is not a weaker
/// installation, it is another history, and it is refused rather than
/// counted. The successor set is the certificate's, not the caller's:
/// a majority of some other set holding the root is a set the old
/// majority never selected.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Ok(activation) => {
            &&& activation@.transition == certificate@.transition
            &&& activation@.terminal_root == certificate@.terminal_root
            &&& successor.of_epoch() == certificate@.transition.to
            &&& successor@ == certificate@.successor
            &&& is_majority(successor@, activation@.installers)
            &&& installed(
                installs@,
                activation@.transition,
                activation@.terminal_root,
                activation@.installers,
            )
        },
        Err(HandoffError::WrongSuccessor) => successor@ != certificate@.successor,
        Err(HandoffError::NoQuorum { have, need }) => have < need
            && need == majority_of(successor@)
            && successor@ == certificate@.successor
            && !majority_installed(
                successor@,
                installs@,
                certificate@.transition,
                certificate@.terminal_root,
            ),
        Err(why) => !(why is SealedAndCancelled),
    },
))]
pub fn activate(
    successor: &EpochVoters,
    certificate: &TerminalCertificate,
    installs: &[InstallRecord],
) -> Result<ActivationCertificate, HandoffError> {
    if successor.epoch() != certificate.transition().to {
        return Err(HandoffError::EpochMismatch);
    }
    if !same(successor.voters(), certificate.successor()) {
        return Err(HandoffError::WrongSuccessor);
    }
    let mut installers = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == installs@,
            btree_set_inv(&installers),
            installers@.subset_of(successor@),
            installed(
                installs@.take(iter.index()),
                certificate@.transition,
                certificate@.terminal_root,
                installers@,
            ),
    ))]
    for record in installs {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(installs@[iter.index()] == *record);
            lemma_installed_next(
                installs@,
                iter.index(),
                certificate@.transition,
                certificate@.terminal_root,
                installers@,
            );
        }
        if !successor.is_voter(&record.replica) {
            return Err(HandoffError::NotAVoter {
                replica: record.replica,
            });
        }
        if record.transition != certificate.transition() {
            return Err(HandoffError::WrongTransition);
        }
        if record.terminal_root != certificate.terminal_root() {
            return Err(HandoffError::WrongTerminalRoot);
        }
        installers.insert(record.replica);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(installs@.take(installs.len() as int) =~= installs@);
        lemma_one_set_installed(
            successor@,
            installs@,
            certificate@.transition,
            certificate@.terminal_root,
            installers@,
        );
    }
    let need = successor.majority();
    if installers.len() < need {
        return Err(HandoffError::NoQuorum {
            have: installers.len(),
            need,
        });
    }
    Ok(ActivationCertificate {
        transition: certificate.transition(),
        terminal_root: certificate.terminal_root(),
        installers,
    })
}

/// Whether two sets have the same members.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        btree_set_inv(a),
        btree_set_inv(b),
    ensures r == (a@ == b@),
))]
fn same(a: &BTreeSet<ReplicaId>, b: &BTreeSet<ReplicaId>) -> bool {
    if a.len() != b.len() {
        return false;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            btree_set_inv(b),
            iter.seq().unref().to_set() == a@,
            a@.len() == b@.len(),
            iter.seq().unref().take(iter.index()).to_set().subset_of(b@),
            iter.index() == iter.seq().len() ==> a@.subset_of(b@),
    ))]
    for member in a.iter() {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(iter.seq().unref(), iter.index());
            assert(iter.seq().unref()[iter.index()] == *member);
            assert(iter.seq().unref().contains(*member));
        }
        if !b.contains(member) {
            return false;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_subset_equality(a@, b@);
    }
    true
}

/// Everything durable about one transition that a recovering
/// coordinator can read.
///
/// Every field is a record some replica made durable. There is no
/// lifecycle label here, and deliberately no place to put one: the last
/// stage a dead coordinator believed it was in is exactly the thing
/// [`resume`] must not consult.
#[derive(Clone, Copy, Debug)]
pub struct Evidence<'a> {
    /// Whether the transition was authorized at all. Durable, because
    /// an unauthorized transition has no records and an authorized one
    /// that produced none is still not `Stable` by accident.
    pub authorized: bool,
    /// Every old-voter stance that was recovered, about any
    /// transition. Passing only this transition's would hide a fence
    /// another one left, and the fence is the configuration's, not the
    /// transition's.
    pub stances: &'a [StanceRecord],
    /// Terminal reports recovered from the old voters.
    pub reports: &'a [TerminalReport],
    /// The selected terminal certificate, if one was made durable.
    pub terminal: Option<&'a TerminalCertificate>,
    /// Installations recovered from the successor.
    pub installs: &'a [InstallRecord],
    /// The activation, if one was made durable.
    pub activation: Option<&'a ActivationCertificate>,
}

/// Where a recovering coordinator resumes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Stage {
    /// Nothing is in flight, or the transition was certifiably
    /// cancelled before anything sealed.
    Stable,
    /// Authorized and staging; sealing has not started and cancellation
    /// is still available.
    Preparing,
    /// Some voter has fenced. The seal is the point of no return, so
    /// there is no path from here back to `Stable`: the authorized
    /// sealing procedure continues, or it blocks.
    Sealing,
    /// The old configuration is fenced; the terminal certificate is not
    /// selected yet.
    TerminalRecovery,
    /// The terminal certificate exists; the successor has not installed
    /// it.
    Installing,
    /// A majority of the successor has installed; activation is owed.
    Activating,
    /// The successor is activated and serving. Reused, never
    /// recomputed.
    Served,
}

/// Choose where to resume from durable evidence alone.
///
/// The order is by how far the transition demonstrably got, highest
/// first, because every later record implies the earlier ones happened
/// and the opposite is never true. A stage is returned only when a
/// record justifies it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r matches Ok(stage) ==> {
            &&& old.of_epoch() == transition.from
            &&& successor.of_epoch() == transition.to
            &&& justified(stage, old@, successor@, transition, evidence)
        },
        !(r matches Err(HandoffError::SealedAndCancelled)),
))]
pub fn resume(
    old: &EpochVoters,
    successor: &EpochVoters,
    transition: Transition,
    evidence: Evidence<'_>,
) -> Result<Stage, HandoffError> {
    // The configurations are the transition's. Certifying over any
    // other pair would count majorities of sets the records are not
    // about, and a stage justified that way is justified by nothing.
    if old.epoch() != transition.from || successor.epoch() != transition.to {
        return Err(HandoffError::EpochMismatch);
    }
    // An activation that exists is the answer. Reuse it rather than
    // recomputing an outcome that could differ from the one the
    // successor is already serving under.
    if let Some(activation) = evidence.activation {
        if activation.transition() != transition {
            return Err(HandoffError::WrongTransition);
        }
        return Ok(Stage::Served);
    }
    // A fence another transition left is still a fence. The domain
    // permits one transition at a time, so finding one means this one
    // is not what the configuration is in the middle of.
    if let Some(elsewhere) = fence(evidence.stances, transition, false) {
        return Err(HandoffError::FencedByAnother {
            held: elsewhere.transition,
        });
    }
    // Every other stance is a refusal of another transition.
    let mine = about(evidence.stances, transition);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_about(evidence.stances@, mine@, transition, old@);
    }
    let sealed = seal(old, transition, &mine);
    let cancelled = cancel(old, transition, &mine);
    if sealed.is_ok() && cancelled.is_ok() {
        return Err(HandoffError::SealedAndCancelled);
    }
    if let Some(certificate) = evidence.terminal {
        if certificate.transition() != transition {
            return Err(HandoffError::WrongTransition);
        }
        return match activate(successor, certificate, evidence.installs) {
            Ok(_) => Ok(Stage::Activating),
            Err(HandoffError::NoQuorum { .. }) => Ok(Stage::Installing),
            Err(e) => Err(e),
        };
    }
    if let Ok(certificate) = sealed {
        // Sealed, and the certificate may already be selectable from
        // what was recovered -- but it is not durable, so the stage is
        // still the one that selects it.
        let _ = certificate;
        return Ok(Stage::TerminalRecovery);
    }
    // Any fence at all, even one voter's, forbids `Stable`. A partial
    // seal is reconciled by continuing, never by clearing a fence: the
    // voters that sealed will not vote in the old configuration again
    // whatever a coordinator decides.
    if fence(&mine, transition, true).is_some() {
        return Ok(Stage::Sealing);
    }
    if cancelled.is_ok() {
        return Ok(Stage::Stable);
    }
    if evidence.authorized {
        return Ok(Stage::Preparing);
    }
    Ok(Stage::Stable)
}

/// The stances about `transition`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures forall|record: StanceRecord| #[trigger] r@.contains(record)
        <==> stances@.contains(record) && record.transition == transition,
))]
fn about(stances: &[StanceRecord], transition: Transition) -> Vec<StanceRecord> {
    let mut mine = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == stances@,
            kept_so_far(
                iter.seq(),
                iter.index(),
                mine@,
                |record: StanceRecord| record.transition == transition,
            ),
    ))]
    for record in stances {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_kept_next(
                iter.seq(),
                iter.index(),
                mine@,
                |record: StanceRecord| record.transition == transition,
            );
        }
        if record.transition == transition {
            mine.push(*record);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|record: StanceRecord| #[trigger] mine@.contains(record)
            <==> stances@.contains(record) && record.transition == transition by {
            assert(stances@.to_set().contains(record) == stances@.contains(record));
        }
    }
    mine
}

/// Every stance a set of ledgers holds, retained cancellations
/// included, for a coordinator assembling evidence.
///
/// Deliberately unfiltered. A coordinator that collected only its own
/// transition's stances would hand [`resume`] evidence that cannot show
/// it a fence another transition left, and that fence is the whole
/// reason its transition has nothing to resume.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires forall|i: int| 0 <= i < ledgers.len() ==> (#[trigger] ledgers[i]).inv(),
    ensures
        (forall|i: int| 0 <= i < ledgers.len() ==> (#[trigger] ledgers[i])@.sound())
            ==> all_said(ledgers@, r@),
))]
pub fn stances_of(ledgers: &[StanceLedger]) -> Vec<StanceRecord> {
    let mut stances = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == ledgers@,
            forall|i: int| 0 <= i < ledgers.len() ==> (#[trigger] ledgers[i]).inv(),
            (forall|i: int| 0 <= i < ledgers.len() ==> (#[trigger] ledgers[i])@.sound())
                ==> all_said(ledgers@.take(iter.index()), stances@),
    ))]
    for ledger in ledgers {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ledgers@[iter.index()] == *ledger);
        }
        let mut records = ledger.records();
        #[cfg(verus_keep_ghost)]
        proof! {
            if (forall|i: int| 0 <= i < ledgers.len() ==> (#[trigger] ledgers[i])@.sound()) {
                lemma_said_next(ledgers@, iter.index(), stances@, records@);
            }
        }
        stances.append(&mut records);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ledgers@.take(ledgers.len() as int) =~= ledgers@);
    }
    stances
}
