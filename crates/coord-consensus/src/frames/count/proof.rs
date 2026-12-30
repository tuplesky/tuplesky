//! What a count holds, and when its votes decide.
#![allow(missing_docs)]

use vstd::prelude::*;
use vstd::set_lib::set_int_range;

use super::super::Entry;
use super::super::proof::through;
use super::*;

verus! {

/// The votes heard. A voter is its place.
pub ghost struct Votes {
    pub leader: nat,
    pub fast: Seq<bool>,
    pub accepted: Seq<nat>,
    /// The first position, and the digests from there on.
    pub votes: Seq<(nat, Seq<Digest32>)>,
    /// How much is decided.
    pub settled: nat,
}

pub open spec fn no_votes(leader: nat, fast: Seq<bool>) -> Votes {
    Votes {
        leader,
        fast,
        accepted: Seq::new(fast.len(), |m: int| 0nat),
        votes: Seq::new(fast.len(), |m: int| (1nat, Seq::<Digest32>::empty())),
        settled: 0,
    }
}

/// One for each member.
pub open spec fn ones(members: Seq<bool>) -> Seq<nat> {
    members.map_values(
        |member: bool|
            if member {
                1nat
            } else {
                0
            },
    )
}

pub open spec fn is_majority(members: Seq<bool>) -> bool {
    2 * at_least(ones(members), 1, members.len()).len() > members.len()
}

/// Those of the first `m` voters that acknowledged the first `n`.
pub open spec fn at_least(accepted: Seq<nat>, n: nat, m: nat) -> Set<nat> {
    set_int_range(0, m as int).filter(|k: int| accepted[k] >= n).map(|k: int| k as nat)
}

impl Votes {
    pub open spec fn accept(self, voter: nat, end: nat) -> Votes {
        if voter < self.accepted.len() && self.accepted[voter as int] < end {
            Votes { accepted: self.accepted.update(voter as int, end), ..self }
        } else {
            self
        }
    }

    pub open spec fn same_but_votes(self, other: Votes) -> bool {
        self.leader == other.leader && self.fast == other.fast && self.accepted == other.accepted
    }

    pub open spec fn vote(self, m: nat, n: nat) -> Option<Digest32> {
        let (first, digests) = self.votes[m as int];
        if m < self.votes.len() && first <= n < first + digests.len() {
            Some(digests[n - first])
        } else {
            None
        }
    }

    pub open spec fn slow(self, n: nat) -> bool {
        2 * at_least(self.accepted, n, self.accepted.len()).len() > self.accepted.len()
    }

    pub open spec fn holds(self, m: nat, n: nat, digest: Digest32) -> bool {
        self.accepted[m as int] >= n || (m != self.leader && self.vote(m, n) == Some(digest))
    }

    pub open spec fn fast_at(self, n: nat, digest: Digest32) -> bool {
        forall|m: nat|
            m < self.fast.len() && #[trigger] self.fast[m as int] ==> self.holds(m, n, digest)
    }

    /// Rule 6. A majority acknowledged the first `n` of the leader's log, or
    /// the whole fast set did, or voted for its digest there.
    pub open spec fn decides(self, root: Digest32, log: Seq<Entry>, n: nat) -> bool {
        self.slow(n) || self.fast_at(n, through(root, log.take(n as int)))
    }
}

impl View for VoteCount {
    type V = Votes;

    open(in crate::frames::count) spec fn view(&self) -> Votes {
        Votes {
            leader: self.leader as nat,
            fast: self.fast@,
            accepted: self.accepted@.map_values(|n: usize| n as nat),
            votes: self.votes@.map_values(|run: Run| (run.first as nat, run.digests@)),
            settled: self.settled as nat,
        }
    }
}

impl VoteCount {
    pub open(in crate::frames::count) spec fn inv(&self) -> bool {
        &&& self.leader < self.fast@.len()
        &&& self.accepted@.len() == self.fast@.len()
        &&& self.votes@.len() == self.fast@.len()
        &&& forall|m: int|
            0 <= m < self.votes@.len() ==> (#[trigger] self.votes@[m]).first >= 1
                && self.votes@[m].first + self.votes@[m].digests@.len() <= usize::MAX + 1
    }
}

pub proof fn lemma_at_least(accepted: Seq<nat>, n: nat, m: nat)
    ensures
        forall|k: nat| #[trigger]
            at_least(accepted, n, m).contains(k) <==> k < m && accepted[k as int] >= n,
{
    let these = set_int_range(0, m as int).filter(|k: int| accepted[k] >= n);
    assert forall|k: nat| k < m && accepted[k as int] >= n implies #[trigger] at_least(
        accepted,
        n,
        m,
    ).contains(k) by {
        assert(these.contains(k as int));
    }
}

pub proof fn lemma_at_least_next(accepted: Seq<nat>, n: nat, m: nat)
    ensures
        at_least(accepted, n, 0).len() == 0,
        at_least(accepted, n, m + 1).len() == at_least(accepted, n, m).len() + if accepted[m as int]
            >= n {
            1nat
        } else {
            0
        },
{
    lemma_at_least(accepted, n, 0);
    lemma_at_least(accepted, n, m);
    lemma_at_least(accepted, n, m + 1);
    assert(at_least(accepted, n, 0) =~= Set::empty());
    if accepted[m as int] >= n {
        assert(at_least(accepted, n, m + 1) =~= at_least(accepted, n, m).insert(m));
    } else {
        assert(at_least(accepted, n, m + 1) =~= at_least(accepted, n, m));
    }
}

/// A majority for a longer start is one for a shorter.
pub proof fn lemma_slow_below(votes: Votes, n: nat, below: nat)
    requires
        votes.slow(n),
        below <= n,
    ensures
        votes.slow(below),
{
    let all = votes.accepted.len();
    lemma_at_least(votes.accepted, n, all);
    lemma_at_least(votes.accepted, below, all);
    vstd::set_lib::lemma_len_subset(
        at_least(votes.accepted, n, all),
        at_least(votes.accepted, below, all),
    );
}

/// The voter of a majority that acknowledged least: the majority goes as far.
pub proof fn lemma_slow_stops(votes: Votes, n: nat) -> (k: int)
    requires
        votes.slow(n),
    ensures
        0 <= k < votes.accepted.len(),
        votes.accepted[k] >= n,
        votes.slow(votes.accepted[k]),
{
    let all = votes.accepted.len();
    let these = at_least(votes.accepted, n, all);
    lemma_at_least(votes.accepted, n, all);
    let least = lemma_least(votes.accepted, these);
    lemma_at_least(votes.accepted, votes.accepted[least as int], all);
    vstd::set_lib::lemma_len_subset(
        these,
        at_least(votes.accepted, votes.accepted[least as int], all),
    );
    least as int
}

proof fn lemma_least(accepted: Seq<nat>, these: Set<nat>) -> (least: nat)
    requires
        these.len() > 0,
    ensures
        these.contains(least),
        forall|k: nat| #[trigger]
            these.contains(k) ==> accepted[k as int] >= accepted[least as int],
    decreases these.len(),
{
    let one = these.choose();
    let rest = these.remove(one);
    if rest.len() == 0 {
        assert(rest =~= Set::empty());
        assert forall|k: nat| #[trigger] these.contains(k) implies k == one by {
            assert(!rest.contains(k));
        }
        one
    } else {
        let next = lemma_least(accepted, rest);
        assert forall|k: nat| #[trigger] these.contains(k) implies k == one || rest.contains(
            k,
        ) by {}
        if accepted[one as int] < accepted[next as int] {
            one
        } else {
            next
        }
    }
}

} // verus!
