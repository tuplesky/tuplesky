//! The whole system, as steps of its voters and ballots, and the proof that it
//! decides each command once and executes one order (task-d142; TIP-0002 V3d;
//! design Sections 4.2, 4.3, 4.6, 4.9 and 5.4).
//!
//! Only Verus reads this. Every other proof of this crate is about one call of
//! one function. This one is about any number of voters taking any number of
//! steps, in any order: [`model`] says what the steps are, [`invariant`] what
//! holds after each, [`select`] proves that every step keeps it, and [`runs`]
//! what follows for any run.
//!
//! The model follows `spec/tla/Recovery.tla`, whose steps the simulator's
//! traces are checked against, with no bound on the voters, the ballots or the
//! commands. What it leaves out is in `proofs/README.md`.
//!
//! # Why it holds
//!
//! The leader of a ballot orders its commands one after the other: each
//! depends on the one before, and on nothing that is not before it. So a ballot
//! has an *order*, and of all that may follow the first `n` commands of it
//! only one depends on nothing else: the next one. Two orders that have the same
//! commands, each decided one way, are then the same order as far as both go
//! ([`facts::theorem_one_order`]), and nothing needs to be said of places.
//!
//! What a new ballot selects has two parts: what it takes over as an order, its
//! *base*, and entries that wait on a command it proposes again. The proof
//! keeps, for any two ballots, that the selection of the higher one has whatever
//! may still be decided at the lower one ([`invariant::pair_ok`]).
//!
//! - A majority's reports show whatever a majority accepted. What the fast set
//!   voted for, each of its reporters voted for, and the order check keeps it:
//!   where something the selection has speaks against it, that speaks against
//!   another candidate below it, which the check drops first ([`kept`]).
//! - A report leaves out what its voter executed long ago. The candidate
//!   executed that too, as no voter promises a candidate that is more than a
//!   table behind it (task-d10). So a base can have a *gap*, which only its
//!   leader's executions fill, and what comes after a gap is another or a
//!   commit.
//! - A leader may learn more between its selection and its first proposal. What
//!   it learned a higher ballot decided stands in that one's order together with
//!   all that this ballot's selection has, so there is one order of both to
//!   start from ([`takeover`]).
//!
//! A ballot that something was already decided above may be bound late, from
//! reports of long ago. Its selection can be anything: a majority promised a
//! higher ballot, so nothing is ever decided there ([`invariant::World::dead`]).
//!
//! # Why a crash changes nothing
//!
//! A voter goes on before its journal has what it did, and a crash loses the
//! end of that. [`stored`] gives each voter a queue of steps for its journal,
//! and [`memory`] proves that what the journals hold still goes through the
//! steps of [`model`] and no others, so all of the above holds of it.
//!
//! - What the others did since a voter took a step doesn't stand in its way
//!   once the journal has it ([`delay`]). Only a promise can come too late.
//! - A leader's proposal leaves before its journal has it, ahead of the steps
//!   that wait. None of them reads what a proposal changes, once the ballot's
//!   Sync is durable.
//! - A voter learns from acceptances that were sent, so what it executed in
//!   memory was decided, and stays decided when a crash takes it back.
//!
//! # Why a read is not stale
//!
//! A leader answers a read after a majority said, once the read had come, that
//! they follow it. So no higher ballot had decided anything when the read came.
//! What was decided by then is in the leader's own order, and it executed that
//! order as far as it went ([`reads`]).
pub(crate) mod bind;
pub(crate) mod check;
pub(crate) mod delay;
pub(crate) mod evidence;
pub(crate) mod facts;
pub(crate) mod frame;
pub(crate) mod growth;
pub(crate) mod install;
pub(crate) mod invariant;
pub(crate) mod kept;
pub(crate) mod local;
pub(crate) mod memory;
pub(crate) mod model;
pub(crate) mod orders;
pub(crate) mod reads;
pub(crate) mod runs;
pub(crate) mod select;
pub(crate) mod shown;
pub(crate) mod stored;
pub(crate) mod takeover;
pub(crate) mod witness;
