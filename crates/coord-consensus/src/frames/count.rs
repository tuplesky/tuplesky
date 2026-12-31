//! The votes of one ballot, and how far they decide its leader's log
//! (TIP-0003, rule 6).
//!
//! Whoever holds the leader's log may count: the leader, or a voter that the
//! others tell. A voter here is its place in the configuration's order. The
//! caller checks who sent a vote and that it is of this ballot.
use alloc::vec::Vec;

use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::FrameLog;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use super::proof::laws;

} // verus!
/// The fast votes of one voter for positions in a row: `digests[i]` is its vote
/// at `first + i`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
struct Run {
    first: usize,
    digests: Vec<Digest32>,
}

/// The votes of one ballot.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct VoteCount {
    leader: usize,
    /// Whether each voter is in the ballot's fast set.
    fast: Vec<bool>,
    /// How far each voter acknowledged the leader's log as accepted.
    accepted: Vec<usize>,
    /// What each voter took before its frame.
    votes: Vec<Run>,
    /// How much is decided, so that votes there are not needed.
    settled: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VoteCount {
    /// No votes, at a ballot of this leader and fast set. Nothing if the fast
    /// set lacks the leader or is no majority: a smaller one could decide what
    /// a later leader never hears of, and an empty one everything.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r is Some == (leader < fast@.len() && fast@[leader as int] && is_majority(fast@)),
            r is Some ==> r->0.inv() && r->0@ == no_votes(leader as nat, fast@),
    ))]
    pub fn new(leader: usize, fast: Vec<bool>) -> Option<Self> {
        if leader >= fast.len() || !fast[leader] {
            return None;
        }
        let mut members = 0;
        let mut m = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_at_least_next(ones(fast@), 1, 0);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                m <= fast@.len(),
                members <= m,
                members == at_least(ones(fast@), 1, m as nat).len(),
            decreases
                fast@.len() - m,
        ))]
        while m < fast.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_at_least_next(ones(fast@), 1, m as nat);
            }
            if fast[m] {
                members += 1;
            }
            m += 1;
        }
        if members <= fast.len() - members {
            return None;
        }
        let mut accepted: Vec<usize> = Vec::new();
        let mut votes: Vec<Run> = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                accepted@.len() == votes@.len(),
                votes@.len() <= fast@.len(),
                forall|m: int| 0 <= m < accepted@.len() ==> #[trigger] accepted@[m] == 0,
                forall|m: int| 0 <= m < votes@.len() ==> (#[trigger] votes@[m]).digests@.len() == 0,
                forall|m: int| 0 <= m < votes@.len() ==> (#[trigger] votes@[m]).first == 1,
            decreases
                fast@.len() - votes@.len(),
        ))]
        while votes.len() < fast.len() {
            accepted.push(0);
            votes.push(Run {
                first: 1,
                digests: Vec::new(),
            });
        }
        let r = VoteCount {
            leader,
            fast,
            accepted,
            votes,
            settled: 0,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@.accepted =~= no_votes(leader as nat, r.fast@).accepted);
            assert forall|m: int| 0 <= m < r@.votes.len() implies #[trigger] r@.votes[m]
                == no_votes(leader as nat, r.fast@).votes[m] by {
                assert(r.votes@[m].digests@ =~= Seq::empty());
            }
            assert(r@.votes =~= no_votes(leader as nat, r.fast@).votes);
        }
        Some(r)
    }

    /// The voter acknowledged the leader's log through `end` as accepted. The
    /// leader's own vote is what its journal has.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.accept(voter as nat, end as nat),
    ))]
    pub fn accept(&mut self, voter: usize, end: usize) {
        if voter < self.accepted.len() && self.accepted[voter] < end {
            self.accepted[voter] = end;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.accepted =~= old(self)@.accept(voter as nat, end as nat).accepted);
            assert(self@.votes =~= old(self)@.votes);
        }
    }

    /// A voter of the fast set took a command before its frame, at `end`, where
    /// its log has this digest. Only its votes at positions in a row are kept.
    /// To lose one is safe: an acceptance follows it. One that comes late, at or
    /// below what the voter accepted or what is decided, changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@.same_but_votes(old(self)@),
            final(self)@.settled == old(self)@.settled,
            forall|m: nat, n: nat| (#[trigger] final(self)@.vote(m, n)) is Some ==>
                final(self)@.vote(m, n) == old(self)@.vote(m, n)
                    || (m == voter && n == end && final(self)@.vote(m, n) == Some(digest)),
            voter < old(self)@.fast.len() ==> if end > old(self)@.settled && end > old(self)@.accepted[voter as int] {
                final(self)@.vote(voter as nat, end as nat) == Some(digest)
            } else {
                final(self)@ == old(self)@
            },
    ))]
    pub fn vote(&mut self, voter: usize, end: usize, digest: Digest32) {
        if voter >= self.votes.len() || end <= self.settled || end <= self.accepted[voter] {
            return;
        }
        let run = &mut self.votes[voter];
        if end >= run.first && end - run.first <= run.digests.len() {
            let at = end - run.first;
            if at < run.digests.len() && run.digests[at] == digest {
                return;
            }
            run.digests.truncate(at);
            run.digests.push(digest);
        } else {
            run.first = end;
            run.digests.clear();
            run.digests.push(digest);
        }
    }

    /// Whether a majority acknowledged the first `n`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == self@.slow(n as nat),
    ))]
    fn majority_at(&self, n: usize) -> bool {
        let mut have = 0;
        let mut m = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_at_least_next(self@.accepted, n as nat, 0);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                m <= self.accepted@.len(),
                have <= m,
                have == at_least(self@.accepted, n as nat, m as nat).len(),
            decreases
                self.accepted@.len() - m,
        ))]
        while m < self.accepted.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_at_least_next(self@.accepted, n as nat, m as nat);
            }
            if self.accepted[m] >= n {
                have += 1;
            }
            m += 1;
        }
        have > self.accepted.len() - have
    }

    /// Whether every member of the fast set voted for the first `n` of the
    /// leader's log, whose digest there this is. The leader's vote is what its
    /// journal has.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == self@.fast_at(n as nat, digest),
    ))]
    fn fast_at(&self, n: usize, digest: Digest32) -> bool {
        let mut m = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                m <= self.fast@.len(),
                forall|k: nat| k < m && #[trigger] self@.fast[k as int] ==> self@.holds(k, n as nat, digest),
            decreases
                self.fast@.len() - m,
        ))]
        while m < self.fast.len() {
            if self.fast[m] && self.accepted[m] < n {
                let run = &self.votes[m];
                let voted = m != self.leader
                    && n >= run.first
                    && n - run.first < run.digests.len()
                    && run.digests[n - run.first] == digest;
                if !voted {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(self@.fast[m as int] && !self@.holds(m as nat, n as nat, digest));
                    }
                    return false;
                }
            }
            m += 1;
        }
        true
    }

    /// The furthest that any member of the fast set lets a fast decision go.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r <= limit,
            forall|n: nat, digest: Digest32| r < n <= limit ==> !#[trigger] self@.fast_at(n, digest),
    ))]
    fn fast_limit(&self, limit: usize) -> usize {
        let mut least = limit;
        let mut m = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                m <= self.fast@.len(),
                least <= limit,
                forall|n: nat, digest: Digest32| least < n <= limit ==> !#[trigger] self@.fast_at(n, digest),
            decreases
                self.fast@.len() - m,
        ))]
        while m < self.fast.len() {
            if self.fast[m] {
                let run = &self.votes[m];
                let mut far = self.accepted[m];
                if m != self.leader && !run.digests.is_empty() {
                    // Its first vote is at 1 or later.
                    let before = run.first - 1;
                    let last = if run.digests.len() > limit {
                        limit
                    } else {
                        run.digests.len()
                    };
                    let end = if before > limit - last {
                        limit
                    } else {
                        before + last
                    };
                    if end > far {
                        far = end;
                    }
                }
                if far < least {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|n: nat, digest: Digest32| far < n <= limit implies !#[trigger] self@.fast_at(n, digest) by {
                            assert(self@.fast[m as int] && !self@.holds(m as nat, n, digest));
                        }
                    }
                    least = far;
                }
            }
            m += 1;
        }
        least
    }

    /// How far the votes decide the leader's log, `log`, of which the first
    /// `known` are known to be decided. Not less than that.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            log.inv(),
            log.dropped() <= known <= log@.len(),
        ensures
            known <= r <= log@.len(),
            r > known ==> self@.decides(log.root(), log@, r as nat),
            forall|n: nat| r < n <= log@.len() ==> !#[trigger] self@.decides(log.root(), log@, n),
    ))]
    pub fn frontier(&self, log: &FrameLog, known: usize) -> usize {
        // A majority's furthest is where one of its voters stopped.
        let mut slow = known;
        let mut m = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                log.inv(),
                m <= self.accepted@.len(),
                known <= slow <= log@.len(),
                slow > known ==> self@.slow(slow as nat),
                forall|k: int| 0 <= k < m ==> (#[trigger] self@.accepted[k] <= slow
                    || !self@.slow(self@.accepted[k])
                    || slow == log@.len()),
            decreases
                self.accepted@.len() - m,
        ))]
        while m < self.accepted.len() {
            let at = if self.accepted[m] > log.len() {
                log.len()
            } else {
                self.accepted[m]
            };
            if at > slow && self.majority_at(at) {
                slow = at;
            } else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    if self@.accepted[m as int] > log@.len() && self@.slow(self@.accepted[m as int]) {
                        lemma_slow_below(self@, self@.accepted[m as int], log@.len());
                    }
                }
            }
            m += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: nat| slow < n <= log@.len() implies !#[trigger] self@.slow(n) by {
                if self@.slow(n) {
                    let k = lemma_slow_stops(self@, n);
                    assert(self@.accepted[k] >= n);
                }
            }
        }
        let mut n = self.fast_limit(log.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                log.inv(),
                log.dropped() <= known,
                n <= log@.len(),
                known <= slow <= log@.len(),
                slow > known ==> self@.slow(slow as nat),
                forall|k: nat| slow < k <= log@.len() ==> !#[trigger] self@.slow(k),
                forall|k: nat| n < k <= log@.len() ==> !#[trigger] self@.fast_at(k, super::proof::through(log.root(), log@.take(k as int))),
            ensures
                n <= slow,
            decreases
                n,
        ))]
        while n > slow {
            let voted = match log.digest_at(n) {
                Some(digest) => self.fast_at(n, digest),
                None => false,
            };
            if voted {
                return n;
            }
            n -= 1;
        }
        slow
    }

    /// The first `n` are decided: votes there are not needed again.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@.same_but_votes(old(self)@),
            final(self)@.settled == if n > old(self)@.settled { n as nat } else { old(self)@.settled },
            forall|m: nat, k: nat| (#[trigger] final(self)@.vote(m, k)) is Some ==>
                final(self)@.vote(m, k) == old(self)@.vote(m, k),
            forall|m: nat, k: nat| k > n ==> #[trigger] final(self)@.vote(m, k) == old(self)@.vote(m, k),
    ))]
    pub fn settle(&mut self, n: usize) {
        if n > self.settled {
            self.settled = n;
        }
        let mut m = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.inv(),
                m <= self.votes@.len(),
                self.votes@.len() == old(self).votes@.len(),
                self@.same_but_votes(old(self)@),
                self.settled == if n > old(self).settled { n } else { old(self).settled },
                forall|v: nat, k: nat| (#[trigger] self@.vote(v, k)) is Some ==>
                    self@.vote(v, k) == old(self)@.vote(v, k),
                forall|v: nat, k: nat| k > n ==> #[trigger] self@.vote(v, k) == old(self)@.vote(v, k),
            decreases
                self.votes@.len() - m,
        ))]
        while m < self.votes.len() {
            let first = self.votes[m].first;
            let len = self.votes[m].digests.len();
            // Moves what stays only when it is less than what goes.
            if first <= n && n - first >= len / 2 && len > 0 {
                let gone = if n - first >= len { len } else { n - first + 1 };
                let mut stays: Vec<Digest32> = Vec::new();
                let mut i = gone;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        m < self.votes@.len(),
                        self.votes@[m as int].digests@.len() == len,
                        gone <= i <= len,
                        stays@ =~= self.votes@[m as int].digests@.subrange(gone as int, i as int),
                    decreases
                        len - i,
                ))]
                while i < len {
                    stays.push(self.votes[m].digests[i]);
                    i += 1;
                }
                let next = if stays.is_empty() { 1 } else { first + gone };
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost was = *self;
                }
                self.votes[m] = Run {
                    first: next,
                    digests: stays,
                };
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self@.accepted =~= was@.accepted);
                    assert forall|v: nat, k: nat| {
                        &&& (#[trigger] self@.vote(v, k)) is Some ==> self@.vote(v, k) == was@.vote(v, k)
                        &&& k > n ==> self@.vote(v, k) == was@.vote(v, k)
                    } by {
                        assert(v != m && v < self@.votes.len() ==> self@.votes[v as int] == was@.votes[v as int]);
                    }
                }
            }
            m += 1;
        }
    }
}
