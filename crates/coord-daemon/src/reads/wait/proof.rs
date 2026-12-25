//! What an answer of the read barrier shows (task-d140; design Section 6.3).
#![allow(missing_docs)]

use coord_types::ids::{Ballot, ExecutionPosition};
use vstd::prelude::*;

use super::*;
use crate::reads::rounds::proof::{
    Board, Move, confirmed_after, lemma_one_more, round_confirmed, since, sized,
    theorem_what_is_covered_was_confirmed_after_it_arrived,
};

verus! {

/// What a read or an ask waits for, and what it has seen.
pub ghost struct Ticket {
    pub ballot: Ballot,
    pub index: u64,
    pub after_round: u64,
    pub arrived: u64,
    pub confirmed: bool,
    pub required: Option<ExecutionPosition>,
}

/// What a pump of the leader knows. `executed`: everything it had proposed
/// below the ticket's index has executed.
pub ghost struct Pump {
    pub leads: Option<Ballot>,
    pub now: u64,
    pub limit: u64,
    pub executed: bool,
    pub through: ExecutionPosition,
}

impl View for Wait {
    type V = Ticket;

    open(in crate::reads::wait) spec fn view(&self) -> Ticket {
        Ticket {
            ballot: self.ballot,
            index: self.index,
            after_round: self.after_round,
            arrived: self.arrived@,
            confirmed: self.confirmed_at is Some,
            required: self.required,
        }
    }
}

impl Ticket {
    pub open spec fn new(ballot: Ballot, index: u64, next: u64, now: u64) -> Ticket {
        Ticket { ballot, index, after_round: next, arrived: now, confirmed: false, required: None }
    }

    pub open spec fn lapses(self, leads: Option<Ballot>, now: u64, limit: u64) -> Option<Lapse> {
        if leads != Some(self.ballot) {
            Some(Lapse::NotLeading)
        } else if since(now, self.arrived) > limit {
            Some(Lapse::Expired)
        } else {
            None
        }
    }

    /// Whether a round confirmed that started after it arrived, now or
    /// before.
    pub open spec fn is_covered(self, board: Board) -> bool {
        self.confirmed || board.covers(self.ballot, self.after_round)
    }

    /// Whether a pump asks if everything below its index has executed.
    pub open spec fn asks(self, board: Board, pump: Pump) -> bool {
        &&& self.lapses(pump.leads, pump.now, pump.limit) is None
        &&& self.required is None
        &&& self.is_covered(board)
    }

    /// `pump` moves it to `after`, where it stands at `standing`, and
    /// `executed_below` says what the pump knows, where it asks.
    #[verifier::prophetic]
    pub open spec fn advanced<F: Fn(u64) -> bool>(
        self,
        board: Board,
        pump: Pump,
        executed_below: F,
        after: Ticket,
        standing: Standing,
    ) -> bool {
        &&& (after, standing) == self.pumped(board, pump)
        &&& self.asks(board, pump) ==> executed_below.ensures((self.index,), pump.executed)
    }

    pub open spec fn pumped(self, board: Board, pump: Pump) -> (Ticket, Standing) {
        let confirmed = self.is_covered(board);
        if let Some(lapse) = self.lapses(pump.leads, pump.now, pump.limit) {
            (self, Standing::Lapsed(lapse))
        } else if let Some(at) = self.required {
            (Ticket { confirmed, ..self }, Standing::Due(at))
        } else if confirmed && pump.executed {
            (
                Ticket { confirmed, required: Some(pump.through), ..self },
                Standing::Due(pump.through),
            )
        } else {
            (Ticket { confirmed, ..self }, Standing::Waits)
        }
    }
}

// ---- A ticket's history ----
/// A pump, and how many moves the rounds had made by then.
pub ghost struct Turn {
    pub at: int,
    pub pump: Pump,
}

/// The turns after a ticket arrived, in order.
pub open spec fn in_turn(moves: Seq<Move>, turns: Seq<Turn>, arrived: int) -> bool {
    &&& 0 <= arrived <= moves.len()
    &&& forall|k: int| 0 <= k < turns.len() ==> arrived <= (#[trigger] turns[k]).at <= moves.len()
    &&& forall|j: int, k: int|
        0 <= j <= k < turns.len() ==> (#[trigger] turns[j]).at <= (#[trigger] turns[k]).at
}

/// `ticket` after `turns`.
pub open spec fn after_turns(ticket: Ticket, moves: Seq<Move>, turns: Seq<Turn>) -> Ticket
    decreases turns.len(),
{
    if turns.len() == 0 {
        ticket
    } else {
        let turn = turns.last();
        after_turns(ticket, moves, turns.drop_last()).pumped(
            Board::after(moves.take(turn.at)),
            turn.pump,
        ).0
    }
}

/// Some round started at `ballot` after the first `arrived` moves, and with
/// the leader a slow quorum held that ballot after that, all within the
/// first `by` moves.
pub open spec fn held_since(
    moves: Seq<Move>,
    slow_size: usize,
    arrived: int,
    by: int,
    ballot: Ballot,
) -> bool {
    exists|i: int, round: u64|
        arrived <= i < by && #[trigger] confirmed_after(moves.take(by), slow_size, i, ballot, round)
}

/// At turn `k` everything below the ticket's index had executed, the leader
/// had executed through `through`, and before that a slow quorum held the
/// ballot after the ticket arrived.
pub open spec fn answered_at(
    moves: Seq<Move>,
    turns: Seq<Turn>,
    slow_size: usize,
    arrived: int,
    ballot: Ballot,
    through: ExecutionPosition,
    k: int,
) -> bool {
    &&& 0 <= k < turns.len()
    &&& turns[k].pump.executed
    &&& turns[k].pump.through == through
    &&& turns[k].pump.leads == Some(ballot)
    &&& held_since(moves, slow_size, arrived, turns[k].at, ballot)
}

proof fn lemma_held_longer(
    moves: Seq<Move>,
    slow_size: usize,
    arrived: int,
    by: int,
    later: int,
    ballot: Ballot,
)
    requires
        held_since(moves, slow_size, arrived, by, ballot),
        0 <= by <= later <= moves.len(),
    ensures
        held_since(moves, slow_size, arrived, later, ballot),
    decreases later - by,
{
    if by < later {
        lemma_held_longer(moves, slow_size, arrived, by, later - 1, ballot);
        let (i, round) = choose|i: int, round: u64|
            arrived <= i < later - 1 && #[trigger] confirmed_after(
                moves.take(later - 1),
                slow_size,
                i,
                ballot,
                round,
            );
        lemma_one_more(moves.take(later - 1), moves[later - 1]);
        assert(moves.take(later - 1).push(moves[later - 1]) =~= moves.take(later));
        assert(confirmed_after(moves.take(later), slow_size, i, ballot, round));
    }
}

proof fn lemma_turns(
    moves: Seq<Move>,
    turns: Seq<Turn>,
    slow_size: usize,
    arrived: int,
    ticket: Ticket,
)
    requires
        forall|i: int| 0 <= i < moves.len() ==> sized(#[trigger] moves[i], slow_size),
        moves.len() < u64::MAX,
        in_turn(moves, turns, arrived),
        !ticket.confirmed,
        ticket.required is None,
        ticket.after_round == Board::after(moves.take(arrived)).next,
    ensures
        ({
            let now = after_turns(ticket, moves, turns);
            &&& now.ballot == ticket.ballot
            &&& now.index == ticket.index
            &&& now.after_round == ticket.after_round
            &&& now.confirmed ==> turns.len() > 0 && held_since(
                moves,
                slow_size,
                arrived,
                turns.last().at,
                ticket.ballot,
            )
            &&& now.required matches Some(through) ==> exists|k: int| #[trigger]
                answered_at(moves, turns, slow_size, arrived, ticket.ballot, through, k)
        }),
    decreases turns.len(),
{
    if turns.len() > 0 {
        let before = turns.drop_last();
        let last = turns.len() - 1;
        let turn = turns[last];
        assert forall|k: int| 0 <= k < before.len() implies before[k] == turns[k] by {}
        lemma_turns(moves, before, slow_size, arrived, ticket);
        let was = after_turns(ticket, moves, before);
        let now = after_turns(ticket, moves, turns);
        let seen = moves.take(turn.at);
        let board = Board::after(seen);
        if was.confirmed {
            assert(before[last - 1] == turns[last - 1]);
            lemma_held_longer(
                moves,
                slow_size,
                arrived,
                turns[last - 1].at,
                turn.at,
                ticket.ballot,
            );
        } else if now.confirmed {
            assert forall|i: int| 0 <= i < seen.len() implies sized(
                #[trigger] seen[i],
                slow_size,
            ) by {
                assert(seen[i] == moves[i]);
            }
            assert(seen.take(arrived) =~= moves.take(arrived));
            let i = theorem_what_is_covered_was_confirmed_after_it_arrived(
                seen,
                slow_size,
                arrived,
                ticket.ballot,
            );
            assert(confirmed_after(seen, slow_size, i, ticket.ballot, round_confirmed(seen)));
        }
        if let Some(through) = was.required {
            let k = choose|k: int| #[trigger]
                answered_at(moves, before, slow_size, arrived, ticket.ballot, through, k);
            assert(answered_at(moves, turns, slow_size, arrived, ticket.ballot, through, k));
        } else if let Some(through) = now.required {
            assert(answered_at(moves, turns, slow_size, arrived, ticket.ballot, through, last));
        }
    }
}

/// A read or an ask is answered at a position the leader had executed
/// through at some pump, at which everything it had proposed before the read
/// arrived had executed, and by which a slow quorum, the leader counted, had
/// said that it held the leader's ballot, asked by a round that started after
/// the read arrived.
pub proof fn theorem_an_answer_is_current(
    moves: Seq<Move>,
    turns: Seq<Turn>,
    slow_size: usize,
    arrived: int,
    ballot: Ballot,
    index: u64,
    now: u64,
) -> (k: int)
    requires
        forall|i: int| 0 <= i < moves.len() ==> sized(#[trigger] moves[i], slow_size),
        moves.len() < u64::MAX,
        in_turn(moves, turns, arrived),
        after_turns(
            Ticket::new(ballot, index, Board::after(moves.take(arrived)).next, now),
            moves,
            turns,
        ).required is Some,
    ensures
        answered_at(
            moves,
            turns,
            slow_size,
            arrived,
            ballot,
            after_turns(
                Ticket::new(ballot, index, Board::after(moves.take(arrived)).next, now),
                moves,
                turns,
            ).required->0,
            k,
        ),
{
    let ticket = Ticket::new(ballot, index, Board::after(moves.take(arrived)).next, now);
    lemma_turns(moves, turns, slow_size, arrived, ticket);
    let through = after_turns(ticket, moves, turns).required->0;
    choose|k: int| #[trigger] answered_at(moves, turns, slow_size, arrived, ballot, through, k)
}

} // verus!
