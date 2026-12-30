//! The frame log's recovery, as steps of its voters and ballots, and the proof
//! that it decides one log (TIP-0003, `docs/tip-0003-perf2.md`, whose rules the
//! steps are named after).
//!
//! Only Verus reads this. The code is [`frames`](super::frames), which is proved
//! to take these steps. [`model`] says
//! what the steps are, [`invariant`] what holds after each, [`keeps`] and
//! [`takeover`] that every step keeps it, [`votes`] that a voter's log still has
//! what it voted for, and [`reads`] and [`once`] what
//! follows for clients. [`witness`] is a run, so that the steps are known to be
//! possible. `spec/tla/FrameLog.tla` has the same steps, searched to the end
//! within bounds.
//!
//! # Why it holds
//!
//! A domain has one log. A voter holds the start of its leader's log, with the
//! ballot of the last Sync it installed as the log's label, and past that a tail
//! of commands it took before its leader's frame came. A vote names a whole log
//! by its chain digest.
//!
//! What a ballot may still decide is known from the votes cast and those that
//! voters may still cast ([`invariant::may`]). It only shrinks. A later ballot's
//! Sync starts with all of it: a majority reports, no reporter voted above the
//! newest label among them, and at that label the longest accepted log has every
//! slow decision, and any fast-set reporter's tail every fast one
//! ([`takeover::lemma_selects`]). There is nothing per command to argue about,
//! which is why this is so much shorter than [`system`](super::system).
//!
//! A candidate may bind its ballot late, when a majority has gone on to a higher
//! one. A reporter may then have learned what that ballot decided and hold it
//! under its older label, so nothing is claimed here of such a selection, and
//! nothing rests on it: that majority will never install it
//! ([`invariant::blocked`]).
pub(crate) mod invariant;
pub(crate) mod keeps;
pub(crate) mod model;
pub(crate) mod once;
pub(crate) mod reads;
pub(crate) mod takeover;
pub(crate) mod votes;
pub(crate) mod witness;
