//! What a confirmed round shows: that a slow quorum still held the leader's
//! ballot after it started (task-d140; design Section 6.3).
#![allow(missing_docs)]

use coord_types::ids::{Ballot, ReplicaId};
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
}

broadcast use laws;
// ---- The rounds ----

/// A round that is out.
pub ghost struct Asked {
    pub ballot: Ballot,
    pub started: u64,
    pub by: Set<ReplicaId>,
}

/// The rounds of a leader.
pub ghost struct Board {
    pub next: u64,
    pub out: Map<u64, Asked>,
    pub confirmed: Option<(Ballot, u64)>,
}

impl View for Round {
    type V = Asked;

    open(super) spec fn view(&self) -> Asked {
        Asked { ballot: self.ballot, started: self.started@, by: self.confirmed_by@ }
    }
}

impl View for Rounds {
    type V = Board;

    open(super) spec fn view(&self) -> Board {
        Board {
            next: self.next,
            out: self.out@.map_values(|r: Round| r@),
            confirmed: self.confirmed,
        }
    }
}

impl Rounds {
    pub open(super) spec fn inv(self) -> bool {
        &&& btree_map_inv(&self.out)
        &&& forall|n: u64| #[trigger]
            self.out@.contains_key(n) ==> n < self.next && btree_set_inv(&self.out@[n].confirmed_by)
    }
}

/// `all` names every round that is out.
pub(super) open spec fn lists(out: Map<u64, Round>, all: Seq<(&u64, &Round)>) -> bool {
    &&& forall|i: int|
        0 <= i < all.len() ==> out.contains_key(*(#[trigger] all[i]).0) && out[*all[i].0]
            == *all[i].1
    &&& forall|n: u64| #[trigger]
        out.contains_key(n) ==> exists|i: int| 0 <= i < all.len() && *(#[trigger] all[i]).0 == n
}

impl Asked {
    /// Of `ballot`, and started within `spacing` milliseconds.
    pub open spec fn is_recent(self, ballot: Ballot, now: u64, spacing: u64) -> bool {
        self.ballot == ballot && since(now, self.started) < spacing
    }

    /// Of the ballot the leader leads, and no older than `wait`.
    pub open spec fn stays(self, leads: Option<Ballot>, now: u64, wait: u64) -> bool {
        leads == Some(self.ballot) && since(now, self.started) <= wait
    }
}

/// `at` is a time, and `then` is no later.
pub open spec fn no_later(then: u64, at: Option<MonotonicMillis>) -> bool {
    match at {
        Some(t) => then <= t@,
        None => false,
    }
}

/// The milliseconds from `then` to `now`, or none if `then` is later.
pub open spec fn since(now: u64, then: u64) -> int {
    if now >= then {
        now - then
    } else {
        0
    }
}

impl Board {
    pub open spec fn covers(self, ballot: Ballot, after: u64) -> bool {
        self.confirmed matches Some((of, round)) && of == ballot && round >= after
    }

    pub open spec fn may_start(self, ballot: Ballot, now: u64, spacing: u64) -> bool {
        forall|n: u64| #[trigger]
            self.out.contains_key(n) ==> !self.out[n].is_recent(ballot, now, spacing)
    }

    /// `at` is when the youngest round of `ballot` that is out started, if
    /// one is.
    pub open spec fn youngest(self, ballot: Ballot, at: Option<MonotonicMillis>) -> bool {
        &&& forall|n: u64| #[trigger]
            self.out.contains_key(n) && self.out[n].ballot == ballot ==> no_later(
                self.out[n].started,
                at,
            )
        &&& at matches Some(t) ==> exists|n: u64|
            self.out.contains_key(n) && (#[trigger] self.out[n]).ballot == ballot
                && self.out[n].started == t@
    }

    pub open spec fn started(self, ballot: Ballot, slow_size: usize, now: u64) -> Board {
        let next = (self.next + 1) as u64;
        if slow_size <= 1 {
            Board { next, confirmed: Some((ballot, self.next)), ..self }
        } else {
            let asked = Asked { ballot, started: now, by: Set::empty() };
            Board { next, out: self.out.insert(self.next, asked), ..self }
        }
    }

    /// Whether an answer to `round` counts: it is out, of that ballot, and
    /// the answer isn't the leader's own.
    pub open spec fn counts(self, from: ReplicaId, ballot: Ballot, round: u64) -> bool {
        self.out.contains_key(round) && self.out[round].ballot == ballot && from != ballot.leader
    }

    pub open spec fn answered(
        self,
        from: ReplicaId,
        ballot: Ballot,
        round: u64,
        slow_size: usize,
    ) -> Board {
        let asked = self.out[round];
        let by = asked.by.insert(from);
        if !self.counts(from, ballot, round) {
            self
        } else if by.len() + 1 < slow_size {
            Board { out: self.out.insert(round, Asked { by, ..asked }), ..self }
        } else {
            Board {
                out: self.out.restrict(self.out.dom().filter(|n: u64| n > round)),
                confirmed: if self.confirmed matches Some((of, at)) && of == ballot && at >= round {
                    self.confirmed
                } else {
                    Some((ballot, round))
                },
                ..self
            }
        }
    }

    pub open spec fn aged(self, leads: Option<Ballot>, now: u64, wait: u64) -> Board {
        Board {
            out: self.out.restrict(
                self.out.dom().filter(|n: u64| self.out[n].stays(leads, now, wait)),
            ),
            ..self
        }
    }
}

// ---- A history of rounds ----
/// What happens to a leader's rounds.
pub ghost enum Move {
    Start { ballot: Ballot, slow_size: usize, now: u64 },
    Answer { from: ReplicaId, ballot: Ballot, round: u64, slow_size: usize },
    Forget { leads: Option<Ballot>, now: u64, wait: u64 },
}

impl Move {
    /// An answer of `voter` to `round` of `ballot`.
    pub open spec fn is_from(self, voter: ReplicaId, ballot: Ballot, round: u64) -> bool {
        match self {
            Move::Answer { from, ballot: of, round: r, .. } => from == voter && of == ballot && r
                == round,
            _ => false,
        }
    }
}

impl Board {
    pub open spec fn moved(self, m: Move) -> Board {
        match m {
            Move::Start { ballot, slow_size, now } => self.started(ballot, slow_size, now),
            Move::Answer { from, ballot, round, slow_size } => self.answered(
                from,
                ballot,
                round,
                slow_size,
            ),
            Move::Forget { leads, now, wait } => self.aged(leads, now, wait),
        }
    }

    pub open spec fn empty() -> Board {
        Board { next: 0, out: Map::empty(), confirmed: None }
    }

    /// The rounds after `moves`, from none.
    pub open spec fn after(moves: Seq<Move>) -> Board
        decreases moves.len(),
    {
        if moves.len() == 0 {
            Board::empty()
        } else {
            Board::after(moves.drop_last()).moved(moves.last())
        }
    }
}

/// `moves[i]` started `round` at `ballot`.
pub open spec fn starts(moves: Seq<Move>, i: int, ballot: Ballot, round: u64) -> bool {
    &&& 0 <= i < moves.len()
    &&& moves[i] matches Move::Start { ballot: of, .. } && of == ballot
    &&& Board::after(moves.take(i)).next == round
}

/// `voter` answered `round` of `ballot` in `moves` after its move `i`.
pub open spec fn answers(
    moves: Seq<Move>,
    i: int,
    voter: ReplicaId,
    ballot: Ballot,
    round: u64,
) -> bool {
    exists|j: int| i < j < moves.len() && (#[trigger] moves[j]).is_from(voter, ballot, round)
}

/// The voters of `by`, none of them the leader, answered the round that move
/// `i` started.
pub open spec fn all_answered(
    moves: Seq<Move>,
    i: int,
    by: Set<ReplicaId>,
    ballot: Ballot,
    round: u64,
) -> bool {
    &&& starts(moves, i, ballot, round)
    &&& !by.contains(ballot.leader)
    &&& forall|voter: ReplicaId| #[trigger]
        by.contains(voter) ==> answers(moves, i, voter, ballot, round)
}

/// A move named `slow_size` as the size of a slow quorum.
pub open spec fn sized(m: Move, slow_size: usize) -> bool {
    match m {
        Move::Start { slow_size: size, .. } => size == slow_size,
        Move::Answer { slow_size: size, .. } => size == slow_size,
        Move::Forget { .. } => true,
    }
}

/// `round` started at `ballot` as move `i`, and with the leader a slow quorum
/// held the ballot after that.
pub open spec fn confirmed_after(
    moves: Seq<Move>,
    slow_size: usize,
    i: int,
    ballot: Ballot,
    round: u64,
) -> bool {
    exists|by: Set<ReplicaId>| #[trigger]
        all_answered(moves, i, by, ballot, round) && by.len() + 1 >= slow_size
}

pub proof fn lemma_one_more(moves: Seq<Move>, m: Move)
    ensures
        forall|i: int, ballot: Ballot, round: u64| #[trigger]
            starts(moves, i, ballot, round) ==> starts(moves.push(m), i, ballot, round),
        forall|i: int, voter: ReplicaId, ballot: Ballot, round: u64| #[trigger]
            answers(moves, i, voter, ballot, round) ==> answers(
                moves.push(m),
                i,
                voter,
                ballot,
                round,
            ),
        forall|i: int, by: Set<ReplicaId>, ballot: Ballot, round: u64| #[trigger]
            all_answered(moves, i, by, ballot, round) ==> all_answered(
                moves.push(m),
                i,
                by,
                ballot,
                round,
            ),
{
    let more = moves.push(m);
    assert forall|i: int, ballot: Ballot, round: u64| #[trigger]
        starts(moves, i, ballot, round) implies starts(more, i, ballot, round) by {
        assert(more.take(i) =~= moves.take(i));
        assert(more[i] == moves[i]);
    }
    assert forall|i: int, voter: ReplicaId, ballot: Ballot, round: u64| #[trigger]
        answers(moves, i, voter, ballot, round) implies answers(more, i, voter, ballot, round) by {
        let j = choose|j: int|
            i < j < moves.len() && (#[trigger] moves[j]).is_from(voter, ballot, round);
        assert(more[j] == moves[j]);
    }
}

/// The last round that confirmed.
pub open spec fn round_confirmed(moves: Seq<Move>) -> u64 {
    match Board::after(moves).confirmed {
        Some((_, round)) => round,
        None => 0,
    }
}

/// Round `n` was started in `moves`, and those `asked` counts answered it
/// after that.
pub open spec fn was_answered(moves: Seq<Move>, asked: Asked, n: u64) -> bool {
    exists|i: int| #[trigger] all_answered(moves, i, asked.by, asked.ballot, n)
}

/// What every history of rounds keeps.
pub open spec fn accounted(moves: Seq<Move>, slow_size: usize) -> bool {
    let board = Board::after(moves);
    &&& forall|n: u64| #[trigger]
        board.out.contains_key(n) ==> n < board.next && was_answered(moves, board.out[n], n)
    &&& board.confirmed matches Some((ballot, round)) ==> round < board.next && exists|i: int|
     #[trigger]
        confirmed_after(moves, slow_size, i, ballot, round)
}

pub proof fn lemma_accounted(moves: Seq<Move>, slow_size: usize)
    requires
        forall|i: int| 0 <= i < moves.len() ==> sized(#[trigger] moves[i], slow_size),
        moves.len() < u64::MAX,
    ensures
        accounted(moves, slow_size),
        Board::after(moves).next <= moves.len(),
    decreases moves.len(),
{
    if moves.len() > 0 {
        let before = moves.drop_last();
        let m = moves.last();
        assert forall|i: int| 0 <= i < before.len() implies sized(
            #[trigger] before[i],
            slow_size,
        ) by {
            assert(before[i] == moves[i]);
        }
        lemma_accounted(before, slow_size);
        lemma_one_more(before, m);
        assert(moves =~= before.push(m));
        let was = Board::after(before);
        let board = Board::after(moves);
        let last = moves.len() - 1;
        assert(moves[last] == m);
        assert(moves.take(last) =~= before);
        assert(sized(m, slow_size));
        assert forall|n: u64| #[trigger] board.out.contains_key(n) implies n < board.next
            && was_answered(moves, board.out[n], n) by {
            assert(n < board.next);
            if was.out.contains_key(n) {
                let asked = was.out[n];
                assert(was_answered(before, asked, n));
                let i = choose|i: int| #[trigger]
                    all_answered(before, i, asked.by, asked.ballot, n);
                assert(all_answered(moves, i, asked.by, asked.ballot, n));
                if board.out[n] != asked {
                    assert(m is Answer);
                    if let Move::Answer { from, ballot, .. } = m {
                        assert(moves[last].is_from(from, ballot, n));
                        assert(answers(moves, i, from, ballot, n));
                        assert(all_answered(moves, i, asked.by.insert(from), ballot, n));
                        assert(board.out[n].by == asked.by.insert(from));
                        assert(board.out[n].ballot == ballot);
                    }
                }
            } else {
                assert(starts(moves, last, board.out[n].ballot, n));
                assert(all_answered(moves, last, Set::empty(), board.out[n].ballot, n));
                assert(board.out[n].by == Set::<ReplicaId>::empty());
            }
        }
        if let Some((ballot, round)) = board.confirmed {
            if board.confirmed == was.confirmed && !(m is Start) {
                let i = choose|i: int| #[trigger]
                    confirmed_after(before, slow_size, i, ballot, round);
                let by = choose|by: Set<ReplicaId>| #[trigger]
                    all_answered(before, i, by, ballot, round) && by.len() + 1 >= slow_size;
                assert(all_answered(moves, i, by, ballot, round));
                assert(confirmed_after(moves, slow_size, i, ballot, round));
            } else if m is Start {
                if slow_size <= 1 {
                    assert(starts(moves, last, ballot, round));
                    assert(all_answered(moves, last, Set::empty(), ballot, round));
                    assert(confirmed_after(moves, slow_size, last, ballot, round));
                } else {
                    let i = choose|i: int| #[trigger]
                        confirmed_after(before, slow_size, i, ballot, round);
                    let by = choose|by: Set<ReplicaId>| #[trigger]
                        all_answered(before, i, by, ballot, round) && by.len() + 1 >= slow_size;
                    assert(all_answered(moves, i, by, ballot, round));
                    assert(confirmed_after(moves, slow_size, i, ballot, round));
                }
            } else if let Move::Answer { from, .. } = m {
                assert(was_answered(before, was.out[round], round));
                let i = choose|i: int| #[trigger]
                    all_answered(before, i, was.out[round].by, ballot, round);
                assert(moves[last].is_from(from, ballot, round));
                let by = was.out[round].by.insert(from);
                assert(all_answered(moves, i, was.out[round].by, ballot, round));
                assert(answers(moves, i, from, ballot, round));
                assert(all_answered(moves, i, by, ballot, round));
                assert(confirmed_after(moves, slow_size, i, ballot, round));
            }
        }
    }
}

/// The number of the next round never falls.
pub proof fn lemma_next_grows(moves: Seq<Move>, i: int, j: int)
    requires
        0 <= i <= j <= moves.len() < u64::MAX,
    ensures
        Board::after(moves.take(i)).next <= Board::after(moves.take(j)).next <= j,
    decreases j,
{
    if j == 0 {
        assert(moves.take(0).len() == 0);
    } else {
        assert(moves.take(j).drop_last() =~= moves.take(j - 1));
        if i < j {
            lemma_next_grows(moves, i, j - 1);
        } else {
            lemma_next_grows(moves, j - 1, j - 1);
        }
    }
}

/// What arrived after `arrived` moves, when the next round was `after`, is
/// covered only once a round started later, at the same ballot, and a slow
/// quorum said after that that it still held the ballot, the leader counted
/// as one of them.
pub proof fn theorem_what_is_covered_was_confirmed_after_it_arrived(
    moves: Seq<Move>,
    slow_size: usize,
    arrived: int,
    ballot: Ballot,
) -> (i: int)
    requires
        forall|i: int| 0 <= i < moves.len() ==> sized(#[trigger] moves[i], slow_size),
        0 <= arrived <= moves.len() < u64::MAX,
        Board::after(moves).covers(ballot, Board::after(moves.take(arrived)).next),
    ensures
        arrived <= i < moves.len(),
        confirmed_after(moves, slow_size, i, ballot, round_confirmed(moves)),
{
    lemma_accounted(moves, slow_size);
    let round = round_confirmed(moves);
    let i = choose|i: int| #[trigger] confirmed_after(moves, slow_size, i, ballot, round);
    if i < arrived {
        lemma_next_grows(moves, i + 1, arrived);
        assert(moves.take(i + 1).drop_last() =~= moves.take(i));
        assert(moves.take(i + 1).last() == moves[i]);
        lemma_next_grows(moves, i, i);
    }
    i
}

} // verus!
