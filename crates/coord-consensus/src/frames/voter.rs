//! What a voter holds of its domain's log, and what each rule's step makes of
//! it (TIP-0003, rules 2 to 7, 10 and 11).
//!
//! A step here is the state once its row is durable: a voter says nothing of it
//! before. The leader's own log is the exception, since its frames leave first
//! (rule 2), so it knows how much of it is durable. Who leads a ballot and who
//! is in its fast set are the caller's to check.
use alloc::vec::Vec;

use coord_types::identity::Digest32;
use coord_types::ids::Ballot;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{Entry, FrameLog, chain};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use super::proof::laws;

} // verus!
/// Why a voter took nothing of what it was given. It is as it was.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// It follows another ballot, or promised one.
    Ballot,
    /// What it was given starts past the end of its log, or has no end.
    Gap,
    /// The two logs differ at the last position that both have.
    Differs,
    /// Its log has the command, under these admission facts or others.
    Known,
    /// Its log has come to its configuration's end (rule 13).
    Ended,
    /// Its journal does not have all of its log yet.
    NotDurable,
    /// The step is a leader's and it leads nothing, or a follower's and it
    /// leads.
    Leads,
    /// The Sync or the selection differs from what this voter knows to be
    /// decided, or a selection ends before it. That is no fault: a majority
    /// went on to a higher ballot, and this one decides nothing.
    Behind,
    /// Two decisions differ. The voter must stop. Only `learn` says it.
    Decided,
}

/// What a voter says with its promise (rule 7): its label, where its accepted
/// log ends and the digest there, and the digest after each entry of its tail.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct Report {
    /// The ballot whose Sync it installed last.
    pub label: Ballot,
    /// Where its accepted log ends.
    pub accepted: usize,
    /// Its digest there.
    pub digest: Digest32,
    /// Its digest after each entry of the tail.
    pub tail: Vec<Digest32>,
}

/// A voter's log: accepted, and past that a tail of commands it took before
/// their frame.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct VoterLog {
    promised: Ballot,
    label: Ballot,
    /// It leads that ballot. Then it has no tail.
    leads: bool,
    /// The accepted log and the tail.
    log: FrameLog,
    /// Where the accepted log ends.
    accepted: usize,
    /// How far that is durable: all of it, unless it leads.
    durable: usize,
    /// How far it is known to be decided.
    decided: usize,
}

/// Whether the ballot is above the other. Ballots of two epochs are not ordered.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == above(*ballot, *other)))]
pub fn is_above(ballot: &Ballot, other: &Ballot) -> bool {
    matches!(
        ballot.compare_same_epoch(other),
        Some(core::cmp::Ordering::Greater)
    )
}

/// The digest after the first `n` of a log's `entries`, from the one `before`
/// them.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        n <= entries@.len(),
    ensures
        r == super::proof::through(*before, entries@.take(n as int)),
))]
fn digest_after(before: &Digest32, entries: &[Entry], n: usize) -> Digest32 {
    let mut digest = *before;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= n <= entries@.len(),
            digest == super::proof::through(*before, entries@.take(i as int)),
        decreases
            n - i,
    ))]
    while i < n {
        #[cfg(verus_keep_ghost)]
        proof! {
            super::proof::lemma_push(*before, entries@.take(i as int), entries@[i as int]);
            assert(entries@.take(i + 1) =~= entries@.take(i as int).push(entries@[i as int]));
        }
        digest = chain(&digest, &entries[i]);
        i += 1;
    }
    digest
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VoterLog {
    /// A voter of a new domain, at the ballot whose Sync is empty, and whether
    /// it leads that.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r.root() == start,
            r@ == (Held {
                promised: first, label: first, leads, acc: Seq::empty(), durable: 0,
                tail: Seq::empty(), com: Seq::empty(),
            }),
    ))]
    pub fn new(start: Digest32, first: Ballot, leads: bool) -> Self {
        let r = VoterLog {
            promised: first,
            label: first,
            leads,
            log: FrameLog::new(start),
            accepted: 0,
            durable: 0,
            decided: 0,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@.acc =~= Seq::empty());
            assert(r@.tail =~= Seq::empty());
            assert(r@.com =~= Seq::empty());
        }
        r
    }

    /// Rule 11: a voter from what its journal has: the ballots, the log with its
    /// tail, how much of it was accepted, and how far it had executed. It leads
    /// nothing. Nothing if those cannot be one voter's, or it had not executed what the
    /// log dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            log.inv(),
        ensures
            r is Some == (log.dropped() <= executed <= accepted <= log@.len()
                && (promised == label || above(promised, label))),
            r is Some ==> r->0.inv() && r->0.root() == log.root() && r->0@ == (Held {
                promised, label, leads: false, acc: log@.take(accepted as int),
                durable: accepted as nat, tail: log@.skip(accepted as int),
                com: log@.take(executed as int),
            }),
    ))]
    pub fn resume(
        promised: Ballot,
        label: Ballot,
        log: FrameLog,
        accepted: usize,
        executed: usize,
    ) -> Option<Self> {
        if executed < log.gone() || executed > accepted || accepted > log.len() {
            return None;
        }
        if promised != label && !is_above(&promised, &label) {
            return None;
        }
        Some(VoterLog {
            promised,
            label,
            leads: false,
            log,
            accepted,
            durable: accepted,
            decided: executed,
        })
    }

    /// Drops the first `n` commands of its log, if they are decided and durable. It is
    /// the voter that it was, but it can't compare those with anything again.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            final(self)@ == old(self)@,
            r == (old(self).dropped() <= n <= old(self)@.com.len() && n <= old(self)@.durable),
            final(self).dropped() == if r { n as nat } else { old(self).dropped() },
    ))]
    pub fn drop_first(&mut self, n: usize) -> bool {
        if n < self.log.gone() || n > self.decided || n > self.durable {
            return false;
        }
        self.log.drop_first(n);
        true
    }

    /// The ballot it promised last.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.promised))]
    pub const fn promised(&self) -> Ballot {
        self.promised
    }

    /// The ballot whose Sync it installed last.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.label))]
    pub const fn label(&self) -> Ballot {
        self.label
    }

    /// How much of its accepted log is durable, as far as this knows: all of it
    /// but for a leader's.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.durable))]
    pub const fn durable(&self) -> usize {
        self.durable
    }

    /// Whether it follows the ballot: it installed it and promised no other.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.follows(*ballot)))]
    pub fn follows(&self, ballot: &Ballot) -> bool {
        self.label == *ballot && self.promised == *ballot
    }

    /// Whether it leads its label's ballot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.leads))]
    pub const fn leads(&self) -> bool {
        self.leads
    }

    /// Where its accepted log ends.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => requires self.inv(), ensures r == self@.acc.len()))]
    pub const fn accepted(&self) -> usize {
        self.accepted
    }

    /// How far it may execute.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => requires self.inv(), ensures r == self@.com.len()))]
    pub const fn decided(&self) -> usize {
        self.decided
    }

    /// The accepted log and the tail.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r@ == self@.full(),
            r.inv(),
            r.root() == self.root(),
    ))]
    pub const fn log(&self) -> &FrameLog {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
        }
        &self.log
    }

    /// Whether its log, with the tail, has come to its configuration's end (rule 13).
    /// The caller has to know that the log didn't drop that.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == super::proof::ended(self.known()),
    ))]
    pub fn is_ended(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
        }
        self.log.is_ended()
    }

    /// Rules 1 and 2: the leader of `ballot` puts a command at the end of its
    /// log. Returns where it stands. The caller has to know that the log dropped neither
    /// the command nor the configuration's end.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            match r {
                Ok(end) => {
                    &&& old(self)@.follows(*ballot)
                    &&& old(self)@.leads
                    &&& !super::proof::has(old(self).known(), entry.command)
                    &&& !super::proof::ended(old(self).known())
                    &&& final(self)@ == old(self)@.proposed(entry)
                    &&& end == final(self)@.acc.len()
                },
                Err(_) => final(self)@ == old(self)@,
            },
    ))]
    pub fn propose(&mut self, ballot: &Ballot, entry: Entry) -> Result<usize, Refusal> {
        if !self.follows(ballot) {
            return Err(Refusal::Ballot);
        }
        if !self.leads {
            return Err(Refusal::Leads);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.acc =~= self.log@);
        }
        if self.log.has(&entry.command) {
            return Err(Refusal::Known);
        }
        if self.log.is_ended() {
            return Err(Refusal::Ended);
        }
        if self.log.len() == usize::MAX {
            return Err(Refusal::Gap);
        }
        self.log.push(entry);
        self.accepted = self.log.len();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.acc =~= old(self)@.acc.push(entry));
            assert(self@.tail =~= old(self)@.tail);
            assert(self@.com =~= old(self)@.com);
        }
        Ok(self.accepted)
    }

    /// Rule 2: the leader's journal has its log through `end`. Its own vote is
    /// for that much. False if it leads nothing, or that is less than it had, or
    /// more than there is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            r == (old(self)@.leads && old(self)@.durable <= end <= old(self)@.acc.len()),
            final(self)@ == if r { old(self)@.journaled(end as nat) } else { old(self)@ },
    ))]
    pub fn journaled(&mut self, end: usize) -> bool {
        if !self.leads || end < self.durable || end > self.accepted {
            return false;
        }
        self.durable = end;
        true
    }

    /// Rules 3 and 4: a follower takes a frame of `ballot`'s leader, which
    /// starts after `from` entries, where the leader's digest is `before`.
    /// Returns the end it acknowledges.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            r is Err ==> final(self)@ == old(self)@,
            forall|p: Seq<Entry>| #[trigger] is_frame(old(self).root(), p, from as nat, *before, frame@) ==> match r {
                Ok(end) => {
                    &&& old(self)@.follows(*ballot)
                    &&& !old(self)@.leads
                    &&& end == from + frame@.len()
                    &&& (agree(old(self)@.acc, p.take(end as int)) && final(self)@ == old(self)@.accepted(p.take(end as int)))
                        || clash(old(self).root(), old(self)@.acc, p)
                },
                Err(Refusal::Differs) => !agree(old(self)@.acc, p.take(from + frame@.len())),
                Err(_) => true,
            },
    ))]
    pub fn take_frame(
        &mut self,
        ballot: &Ballot,
        from: usize,
        before: &Digest32,
        frame: &[Entry],
    ) -> Result<usize, Refusal> {
        if !self.follows(ballot) {
            return Err(Refusal::Ballot);
        }
        if self.leads {
            return Err(Refusal::Leads);
        }
        if from > self.accepted || frame.len() > usize::MAX - from {
            return Err(Refusal::Gap);
        }
        let end = from + frame.len();
        let both = if end < self.accepted {
            end
        } else {
            self.accepted
        };
        let theirs = digest_after(before, frame, both - from);
        let Some(ours) = self.log.digest_at(both) else {
            return Err(Refusal::Gap);
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Seq<Entry>| #[trigger] is_frame(old(self).root(), p, from as nat, *before, frame@) implies {
                &&& theirs == ours ==> agree(self@.acc, p.take(end as int)) || clash(self.root(), self@.acc, p)
                &&& theirs != ours ==> !agree(self@.acc, p.take(end as int))
            } by {
                assert(self.log@.take(both as int) =~= self@.acc.take(both as int));
                lemma_after(old(self).root(), p, from as nat, *before, frame@, both - from);
                lemma_overlap(self.root(), self@.acc, p, both as int, end as int);
            }
        }
        if theirs != ours {
            return Err(Refusal::Differs);
        }
        if end <= self.accepted {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|p: Seq<Entry>| #[trigger] is_frame(old(self).root(), p, from as nat, *before, frame@)
                    && agree(self@.acc, p.take(end as int)) implies self@ == old(self)@.accepted(p.take(end as int)) by {
                    lemma_within(old(self)@, p.take(end as int));
                }
            }
            return Ok(end);
        }
        // How far the tail goes on with the frame.
        let mut same = self.accepted;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.log.inv(),
                self.log.dropped() <= self.accepted,
                from <= self.accepted <= same <= end,
                same <= self.log@.len(),
                end == from + frame@.len(),
                forall|j: int| self.accepted <= j < same ==> #[trigger] self.log@[j] == frame@[j - from],
            ensures
                same < end && same < self.log@.len() ==> self.log@[same as int] != frame@[same - from],
                same == end || same < self.log@.len() || same == self.log@.len(),
            decreases
                end - same,
        ))]
        while same < end && same < self.log.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.log.kept()[same - self.log.dropped()] == self.log@[same as int]);
            }
            if self.log.entries()[same - self.log.gone()] != frame[same - from] {
                break;
            }
            same += 1;
        }
        if same < end {
            self.log.cut(same);
            self.log.append(frame, same - from);
        }
        self.accepted = end;
        self.durable = end;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Seq<Entry>| #[trigger] is_frame(old(self).root(), p, from as nat, *before, frame@)
                && agree(old(self)@.acc, p.take(end as int)) implies self@ == old(self)@.accepted(p.take(end as int)) by {
                let f = p.take(end as int);
                assert forall|j: int| from <= j < end implies #[trigger] f[j] == frame@[j - from] by {
                    assert(p.subrange(from as int, end as int)[j - from] == p[j]);
                }
                assert(self@.acc =~= f);
                assert(old(self)@.full() =~= old(self).log@);
                assert(self@.com =~= old(self)@.com);
                if same == end {
                    assert(starts(f, old(self)@.full()));
                    assert(self@.tail =~= old(self)@.full().skip(end as int));
                } else {
                    assert(self@.tail =~= Seq::empty());
                    if starts(f, old(self)@.full()) {
                        assert(f[same as int] == old(self)@.full()[same as int]);
                    }
                }
            }
            assert(self@.com =~= old(self)@.com);
        }
        Ok(end)
    }

    /// Rule 5: a fast-set follower of `ballot` takes a command before its
    /// frame. The caller has to know that the log dropped neither the command nor the
    /// configuration's end. Returns its vote: where the command stands, and the digest
    /// there.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            match r {
                Ok((end, digest)) => {
                    &&& old(self)@.follows(*ballot)
                    &&& !old(self)@.leads
                    &&& !super::proof::has(old(self).known(), entry.command)
                    &&& !super::proof::ended(old(self).known())
                    &&& final(self)@ == old(self)@.pre_accepted(entry)
                    &&& end == final(self)@.full().len()
                    &&& digest == super::proof::through(old(self).root(), old(self)@.full().push(entry))
                },
                Err(_) => final(self)@ == old(self)@,
            },
    ))]
    pub fn pre_accept(
        &mut self,
        ballot: &Ballot,
        entry: Entry,
    ) -> Result<(usize, Digest32), Refusal> {
        if !self.follows(ballot) {
            return Err(Refusal::Ballot);
        }
        if self.leads {
            return Err(Refusal::Leads);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
        }
        if self.log.has(&entry.command) {
            return Err(Refusal::Known);
        }
        if self.log.is_ended() {
            return Err(Refusal::Ended);
        }
        if self.log.len() == usize::MAX {
            return Err(Refusal::Gap);
        }
        self.log.push(entry);
        let end = self.log.len();
        let Some(digest) = self.log.digest_at(end) else {
            // It has as many entries as it has.
            return Err(Refusal::Gap);
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.log@.take(end as int) =~= self.log@);
            assert(self@.acc =~= old(self)@.acc);
            assert(self@.tail =~= old(self)@.tail.push(entry));
            assert(self@.com =~= old(self)@.com);
            assert(self@.full() =~= self.log@);
        }
        Ok((end, digest))
    }

    /// Whether a log can replace this one from `from` on: it is `before` there,
    /// goes on with `entries`, and does not deny what is decided.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r != Err::<(), _>(Refusal::Decided),
            r is Ok ==> self.dropped() <= from <= self@.full().len()
                && from + entries@.len() <= usize::MAX,
            forall|p: Seq<Entry>| #[trigger] is_whole(self.root(), p, from as nat, *before, entries@) ==> match r {
                Ok(()) => (agree(self@.com, p) && self@.full().take(from as int) == p.take(from as int))
                    || clash(self.root(), self@.full(), p),
                Err(Refusal::Behind) => !agree(self@.com, p),
                Err(_) => true,
            },
    ))]
    fn fits(&self, from: usize, before: &Digest32, entries: &[Entry]) -> Result<(), Refusal> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
        }
        if entries.len() > usize::MAX - from {
            return Err(Refusal::Gap);
        }
        let end = from + entries.len();
        let Some(ours) = self.log.digest_at(from) else {
            return Err(Refusal::Gap);
        };
        if ours != *before {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|p: Seq<Entry>| #[trigger] is_whole(self.root(), p, from as nat, *before, entries@)
                    && from <= self.decided implies !agree(self@.com, p) by {
                    if agree(self@.com, p) {
                        assert(self.log@.take(from as int) =~= p.take(from as int)) by {
                            assert forall|i: int| 0 <= i < from implies #[trigger] self.log@[i] == p[i] by {
                                assert(self@.com[i] == self.log@[i]);
                            }
                        }
                    }
                }
            }
            return Err(if from <= self.decided {
                Refusal::Behind
            } else {
                Refusal::Differs
            });
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Seq<Entry>| #[trigger] is_whole(self.root(), p, from as nat, *before, entries@) implies
                self@.full().take(from as int) == p.take(from as int) || clash(self.root(), self@.full(), p) by {
                super::proof::theorem_digest_is_the_log(self.root(), self.log@.take(from as int), p.take(from as int));
            }
        }
        if from < self.decided {
            let both = if end < self.decided {
                end
            } else {
                self.decided
            };
            let theirs = digest_after(before, entries, both - from);
            let Some(known) = self.log.digest_at(both) else {
                return Err(Refusal::Gap);
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|p: Seq<Entry>| #[trigger] is_whole(self.root(), p, from as nat, *before, entries@) implies {
                    &&& theirs == known ==> agree(self@.com, p) || clash(self.root(), self@.full(), p)
                    &&& theirs != known ==> !agree(self@.com, p)
                } by {
                    lemma_after(self.root(), p, from as nat, *before, entries@, both - from);
                    assert(self.log@.take(both as int) =~= self@.com.take(both as int));
                    assert(p.take(end as int) =~= p);
                    lemma_overlap(self.root(), self@.com, p, both as int, end as int);
                    if clash(self.root(), self@.com, p) {
                        lemma_clash_longer(self.root(), self@.com, self@.full(), p);
                    }
                }
            }
            if theirs != known {
                return Err(Refusal::Behind);
            }
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|p: Seq<Entry>| #[trigger] is_whole(self.root(), p, from as nat, *before, entries@)
                    && self@.full().take(from as int) == p.take(from as int) implies agree(self@.com, p) by {
                    assert forall|i: int| 0 <= i < self@.com.len() implies #[trigger] self@.com[i] == p[i] by {
                        assert(self@.full().take(from as int)[i] == p.take(from as int)[i]);
                    }
                }
            }
        }
        Ok(())
    }

    /// Rule 6: a log is decided. It has the digest `before` after `from`
    /// entries, and ends after `entries`. A frontier alone has none of them.
    /// Returns whether the accepted log had it. If not, the voter leads nothing
    /// any more. `Differs` asks for the decision from further back.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            r != Err::<bool, _>(Refusal::Behind),
            r is Err ==> final(self)@ == old(self)@,
            forall|g: Seq<Entry>| #[trigger] is_whole(old(self).root(), g, from as nat, *before, entries@) ==> match r {
                Ok(had) => clash(old(self).root(), old(self)@.full(), g) || {
                    &&& agree(old(self)@.com, g)
                    &&& had == starts(g, old(self)@.acc)
                    &&& final(self)@ == old(self)@.learned(g)
                },
                Err(Refusal::Decided) => !agree(old(self)@.com, g),
                Err(_) => true,
            },
    ))]
    pub fn learn(
        &mut self,
        from: usize,
        before: &Digest32,
        entries: &[Entry],
    ) -> Result<bool, Refusal> {
        if from > self.log.len() || entries.len() > usize::MAX - from {
            return Err(Refusal::Gap);
        }
        let end = from + entries.len();
        let both = if end < self.log.len() {
            end
        } else {
            self.log.len()
        };
        let theirs = digest_after(before, entries, both - from);
        let Some(ours) = self.log.digest_at(both) else {
            return Err(Refusal::Gap);
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
            assert forall|g: Seq<Entry>| #[trigger] is_whole(self.root(), g, from as nat, *before, entries@) implies {
                &&& theirs == ours ==> agree(self@.full(), g) || clash(self.root(), self@.full(), g)
                &&& theirs != ours ==> !agree(self@.full(), g)
            } by {
                lemma_after(self.root(), g, from as nat, *before, entries@, both - from);
                assert(g.take(end as int) =~= g);
                lemma_overlap(self.root(), self@.full(), g, both as int, end as int);
            }
        }
        if theirs == ours {
            let had = end <= self.accepted;
            if end > self.decided {
                self.log.append(entries, both - from);
                if !had {
                    self.accepted = end;
                    self.durable = end;
                    self.leads = false;
                }
                self.decided = end;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|g: Seq<Entry>| #[trigger] is_whole(old(self).root(), g, from as nat, *before, entries@)
                    && agree(old(self)@.full(), g) implies {
                    &&& agree(old(self)@.com, g)
                    &&& had == starts(g, old(self)@.acc)
                    &&& self@ == old(self)@.learned(g)
                } by {
                    lemma_learned_on(*old(self), *self, g, from as nat, *before, entries@);
                }
            }
            return Ok(had);
        }
        if let Err(refusal) = self.fits(from, before, entries) {
            // This log is decided too, so the two decisions differ.
            return Err(match refusal {
                Refusal::Behind => Refusal::Decided,
                other => other,
            });
        }
        // Without a decision it fits, but holds less than is decided: only a
        // collision can make that.
        if end < self.decided {
            return Err(Refusal::Differs);
        }
        self.log.cut(from);
        self.log.append(entries, 0);
        self.accepted = end;
        self.durable = end;
        self.decided = end;
        self.leads = false;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|g: Seq<Entry>| #[trigger] is_whole(old(self).root(), g, from as nat, *before, entries@)
                && agree(old(self)@.com, g) && old(self)@.full().take(from as int) == g.take(from as int)
                && !agree(old(self)@.full(), g) implies !starts(g, old(self)@.acc)
                && self@ == old(self)@.learned(g) by {
                lemma_learned_over(*old(self), *self, g, from as nat, *before, entries@);
            }
        }
        Ok(false)
    }

    /// Rule 7: what it reports, once all it wrote is durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r is Ok ==> self@.durable == self@.acc.len() && reports(self.root(), r->Ok_0, self@),
    ))]
    pub fn report(&self) -> Result<Report, Refusal> {
        if self.durable != self.accepted {
            return Err(Refusal::NotDurable);
        }
        let Some(digest) = self.log.digest_at(self.accepted) else {
            return Err(Refusal::Gap);
        };
        let mut tail = Vec::new();
        let mut at = self.accepted;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                self.accepted <= at <= self.log@.len(),
                tail@.len() == at - self.accepted,
                forall|i: int| 0 <= i < tail@.len() ==> #[trigger] tail@[i]
                    == super::proof::through(self.root(), self.log@.take(self.accepted + i + 1)),
            decreases
                self.log@.len() - at,
        ))]
        while at < self.log.len() {
            at += 1;
            if let Some(next) = self.log.digest_at(at) {
                tail.push(next);
            } else {
                return Err(Refusal::Gap);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
        }
        Ok(Report {
            label: self.label,
            accepted: self.accepted,
            digest,
            tail,
        })
    }

    /// Rule 7: promises a ballot, and reports. It votes at no lower one again,
    /// and leads nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            match r {
                Ok(report) => {
                    &&& above(*ballot, old(self)@.promised)
                    &&& old(self)@.durable == old(self)@.acc.len()
                    &&& reports(old(self).root(), report, old(self)@)
                    &&& final(self)@ == (Held { promised: *ballot, leads: false, ..old(self)@ })
                },
                Err(_) => final(self)@ == old(self)@,
            },
    ))]
    pub fn promise(&mut self, ballot: &Ballot) -> Result<Report, Refusal> {
        if !is_above(ballot, &self.promised) {
            return Err(Refusal::Ballot);
        }
        let report = self.report()?;
        self.promised = *ballot;
        self.leads = false;
        Ok(report)
    }

    /// Rule 10: installs the Sync of the ballot it promised last, which has the
    /// digest `before` after `from` entries and ends after `entries`. What it
    /// knows to be decided stays. Returns the end it acknowledges, the Sync's.
    /// `Differs` asks for the Sync from further back. `Behind` refuses a late
    /// candidate's: the voter goes on as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            r != Err::<usize, _>(Refusal::Decided),
            r is Err ==> final(self)@ == old(self)@,
            r is Ok ==> old(self)@.promised == *ballot && above(*ballot, old(self)@.label)
                && r->Ok_0 == from + entries@.len() && final(self)@.tail.len() == 0,
            forall|p: Seq<Entry>| #[trigger] is_whole(old(self).root(), p, from as nat, *before, entries@) ==> match r {
                Ok(_) => clash(old(self).root(), old(self)@.full(), p) || {
                    &&& agree(old(self)@.com, p)
                    &&& final(self)@ == old(self)@.installed(*ballot, p)
                },
                Err(Refusal::Behind) => !agree(old(self)@.com, p),
                Err(_) => true,
            },
    ))]
    pub fn install(
        &mut self,
        ballot: &Ballot,
        from: usize,
        before: &Digest32,
        entries: &[Entry],
    ) -> Result<usize, Refusal> {
        if self.promised != *ballot || !is_above(ballot, &self.label) {
            return Err(Refusal::Ballot);
        }
        self.fits(from, before, entries)?;
        let end = from + entries.len();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
        }
        if end < self.decided {
            self.log.cut(self.decided);
        } else {
            self.log.cut(from);
            self.log.append(entries, 0);
        }
        self.label = *ballot;
        self.leads = false;
        self.accepted = self.log.len();
        self.durable = self.accepted;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Seq<Entry>| #[trigger] is_whole(old(self).root(), p, from as nat, *before, entries@)
                && agree(old(self)@.com, p) && old(self)@.full().take(from as int) == p.take(from as int)
                implies self@ == old(self)@.installed(*ballot, p) by {
                assert(entries@.skip(0) =~= entries@);
                assert(p =~= p.take(from as int) + entries@);
                assert(self@.acc =~= self.log@);
                assert(self@.tail =~= Seq::empty());
                assert(self@.com =~= old(self)@.com);
            }
        }
        Ok(end)
    }

    /// Rule 9: the candidate installs its own selection, once it is bound
    /// durably, and leads. It gives up (`Behind`) if it knows of a decision that
    /// the selection lacks.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            r != Err::<usize, _>(Refusal::Decided),
            r is Err ==> final(self)@ == old(self)@,
            r is Ok ==> old(self)@.promised == *ballot && above(*ballot, old(self)@.label)
                && r->Ok_0 == from + entries@.len(),
            forall|p: Seq<Entry>| #[trigger] is_whole(old(self).root(), p, from as nat, *before, entries@) ==> match r {
                Ok(_) => clash(old(self).root(), old(self)@.full(), p) || {
                    &&& starts(old(self)@.com, p)
                    &&& final(self)@ == (Held { leads: true, ..old(self)@.installed(*ballot, p) })
                },
                Err(Refusal::Behind) => !starts(old(self)@.com, p),
                Err(_) => true,
            },
    ))]
    pub fn bind(
        &mut self,
        ballot: &Ballot,
        from: usize,
        before: &Digest32,
        entries: &[Entry],
    ) -> Result<usize, Refusal> {
        if from < self.decided && entries.len() < self.decided - from {
            return Err(Refusal::Behind);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Seq<Entry>| p.len() == from + entries@.len() && #[trigger] agree(self@.com, p)
                implies starts(self@.com, p) by {
                if starts(p, self@.com) {
                    assert(self@.com =~= p);
                }
            }
        }
        let end = self.install(ballot, from, before, entries)?;
        self.leads = true;
        Ok(end)
    }

    /// Rule 11: a restarted voter has what its journal has, and the first
    /// `executed` of what it knew to be decided. False if those are more than
    /// its journal has, or than it knew, or fewer than it dropped. It leads nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            r == (old(self).dropped() <= executed <= old(self)@.com.len()
                && executed <= old(self)@.durable),
            final(self)@ == if r { old(self)@.restarted(executed as nat) } else { old(self)@ },
    ))]
    pub fn restart(&mut self, executed: usize) -> bool {
        if executed < self.log.gone() || executed > self.decided || executed > self.durable {
            return false;
        }
        if self.durable < self.accepted {
            self.log.cut(self.durable);
        }
        self.accepted = self.durable;
        self.decided = executed;
        self.leads = false;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.acc =~= old(self)@.acc.take(old(self)@.durable as int));
            assert(self@.tail =~= old(self)@.tail);
            assert(self@.com =~= old(self)@.com.take(executed as int));
        }
        true
    }
}
