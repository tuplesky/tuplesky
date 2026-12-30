//! What a voter holds of its domain's log, and what each rule's step makes of
//! it (TIP-0003, rules 2 to 7, 10 and 11).
//!
//! A step here is the state once its row is durable: a voter says nothing of it
//! before. The leader's own log is the exception, since its frames leave first
//! (rule 2), so it knows how much of it is durable. Who leads a ballot and who
//! is in its fast set are the caller's to check.
use alloc::vec::Vec;

use coord_types::CommandId;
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
    /// The frame starts past the end of its accepted log.
    Gap,
    /// The two logs differ at the last position that both have.
    Differs,
    /// Its log has the command, under these admission facts or others.
    Known,
    /// Its journal does not have all of its log yet.
    NotDurable,
    /// It is not what the step is for: a leader has no tail.
    Tail,
    /// Two decisions differ, or a length that no log has. The voter must stop.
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
    /// The accepted log and the tail.
    log: FrameLog,
    /// Where the accepted log ends.
    accepted: usize,
    /// How far that is durable.
    durable: usize,
    /// How far it is known to be decided.
    decided: usize,
}

/// Whether the ballot is above the other. Ballots of two epochs are not ordered.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == above(*ballot, *other)))]
pub fn is_above(ballot: &Ballot, other: &Ballot) -> bool {
    ballot.epoch == other.epoch
        && (ballot.number > other.number
            || (ballot.number == other.number && ballot.leader > other.leader))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VoterLog {
    /// A voter of a new domain, at the ballot whose Sync is empty.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r.root() == start,
            r@ == (Held {
                promised: first, label: first, acc: Seq::empty(), durable: 0,
                tail: Seq::empty(), com: Seq::empty(),
            }),
    ))]
    pub fn new(start: Digest32, first: Ballot) -> Self {
        let r = VoterLog {
            promised: first,
            label: first,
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

    /// Whether it follows the ballot: it installed it and promised no other.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.follows(*ballot)))]
    pub fn follows(&self, ballot: &Ballot) -> bool {
        self.label == *ballot && self.promised == *ballot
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

    /// Rules 1 and 2: the leader of `ballot` puts a command at the end of its
    /// log. Returns where it stands.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            match r {
                Ok(end) => {
                    &&& old(self)@.follows(*ballot)
                    &&& old(self)@.tail.len() == 0
                    &&& !super::proof::has(old(self)@.acc, entry.command)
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
        if self.log.len() != self.accepted {
            return Err(Refusal::Tail);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.acc =~= self.log@);
        }
        if self.log.has(&entry.command) {
            return Err(Refusal::Known);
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
    /// for that much. False if that is less than it had, or more than there is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            r == (old(self)@.durable <= end <= old(self)@.acc.len()),
            final(self)@ == if r { old(self)@.journaled(end as nat) } else { old(self)@ },
    ))]
    pub fn journaled(&mut self, end: usize) -> bool {
        if end < self.durable || end > self.accepted {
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
        if self.durable != self.accepted {
            return Err(Refusal::NotDurable);
        }
        if from > self.accepted || frame.len() > usize::MAX - from {
            return Err(Refusal::Gap);
        }
        let end = from + frame.len();
        let both = if end < self.accepted { end } else { self.accepted };
        // The leader's digest at the last position that both logs have.
        let mut theirs = *before;
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                from <= both <= from + frame@.len(),
                i <= both - from,
                forall|p: Seq<Entry>| #[trigger] is_frame(old(self).root(), p, from as nat, *before, frame@)
                    ==> theirs == super::proof::through(old(self).root(), p.take(from + i)),
            decreases
                both - from - i,
        ))]
        while i < both - from {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|p: Seq<Entry>| #[trigger] is_frame(old(self).root(), p, from as nat, *before, frame@)
                    implies super::proof::link(theirs, frame@[i as int])
                    == super::proof::through(old(self).root(), p.take(from + i + 1)) by {
                    lemma_frame_entry(old(self).root(), p, from as nat, *before, frame@, i as int);
                }
            }
            theirs = chain(&theirs, &frame[i]);
            i += 1;
        }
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
            if self.log.entries()[same] != frame[same - from] {
                break;
            }
            same += 1;
        }
        if same < end {
            self.log.cut(same);
            let mut k = same;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    from <= old(self).accepted <= same <= k <= end,
                    same <= old(self).log@.len(),
                    old(self).inv(),
                    end == from + frame@.len(),
                    self.log.inv(),
                    self.log.root() == old(self).log.root(),
                    self.promised == old(self).promised,
                    self.label == old(self).label,
                    self.accepted == old(self).accepted,
                    self.durable == old(self).durable,
                    self.decided == old(self).decided,
                    self.log@ == old(self).log@.take(same as int) + frame@.subrange(same - from, k - from),
                decreases
                    end - k,
            ))]
            while k < end {
                self.log.push(frame[k - from]);
                k += 1;
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self.log@ =~= old(self).log@.take(same as int) + frame@.subrange(same - from, k - from));
                }
            }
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
    /// frame. Returns its vote: where the command stands, and the digest there.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).root() == old(self).root(),
            match r {
                Ok((end, digest)) => {
                    &&& old(self)@.follows(*ballot)
                    &&& !super::proof::has(old(self)@.full(), entry.command)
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
        if self.durable != self.accepted {
            return Err(Refusal::NotDurable);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.full() =~= self.log@);
        }
        if self.log.has(&entry.command) {
            return Err(Refusal::Known);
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
}
