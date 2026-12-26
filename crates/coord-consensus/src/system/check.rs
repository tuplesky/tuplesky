//! What the order check leaves of the commands that may have been decided
//! fast, as the code's own contract has it (`Board::never_drops` of
//! `recovery/order/proof.rs`).
//!
//! The check goes over the candidates that it keeps, over and over, and in each
//! pass drops one that fails, if any does: one that goes after no other that
//! fails, if there is one.
use super::model::*;
use vstd::prelude::*;

verus! {

/// What the check reads.
#[verifier::ext_equal]
pub ghost struct Board {
    /// What the selection has: its entries.
    pub entries: spec_fn(Cmd) -> Option<Entry>,
    /// The commands that it has whatever the check says.
    pub carried: spec_fn(Cmd) -> bool,
    /// Those that the candidate decided.
    pub known: spec_fn(Cmd) -> bool,
    /// Those that some report has.
    pub held: spec_fn(Cmd) -> bool,
    /// Those that every report from the source's fast set has pre-accepted.
    pub waiting: spec_fn(Cmd) -> bool,
    /// ... and voted for as this: the candidates.
    pub voted: spec_fn(Cmd, What) -> bool,
    /// The candidates that all of them have on the same path.
    pub alike: spec_fn(Cmd) -> bool,
    /// What the candidate for the ballot executed, in order.
    pub rows: Seq<Item>,
    /// What the reports say of the command speaks against nothing.
    pub excused: spec_fn(Cmd) -> bool,
}

/// What the check of a selection reads. `excused` is whatever the code finds.
pub open spec fn board(
    cfg: Config,
    t: World,
    r: Reading,
    s: Selection,
    excused: spec_fn(Cmd) -> bool,
) -> Board {
    Board {
        entries: s.entries,
        carried: |c: Cmd| r.carries(c),
        known: |c: Cmd| r.who.has(c),
        held: |c: Cmd| r.held(c),
        waiting: |c: Cmd| forall|v: Voter| #[trigger] r.voter(cfg, v) ==> (r.of(v).ph)(c) is Pre,
        voted: |c: Cmd, what: What| r.candidate(cfg, c, what),
        alike: |c: Cmd| r.candidates(cfg, c) && same_path(cfg, t.b(r.source), r, c),
        rows: r.who.rows,
        excused,
    }
}

/// Every report from the source's fast set has the command on one path.
pub open spec fn same_path(cfg: Config, src: BallotState, r: Reading, c: Cmd) -> bool {
    exists|p: int| #[trigger] all_on(cfg, src, r, c, p)
}

/// ... on this one.
pub open spec fn all_on(cfg: Config, src: BallotState, r: Reading, c: Cmd, p: int) -> bool {
    forall|v: Voter| #[trigger]
        r.voter(cfg, v) ==> (src.vote)(v, c) is Some && (src.path)(v, c) == p
}

impl Reading {
    /// Nothing but the votes says that the command was decided, or is to be
    /// taken over: it may have been decided fast, as `what`.
    pub open spec fn candidate(self, cfg: Config, c: Cmd, what: What) -> bool {
        !self.carries(c) && !self.who.has(c) && self.voted(cfg, c, what)
    }

    /// ... as anything.
    pub open spec fn candidates(self, cfg: Config, c: Cmd) -> bool {
        exists|what: What| #[trigger] self.candidate(cfg, c, what)
    }
}

impl Board {
    /// The selection has the command, if the check keeps `kept`.
    pub open spec fn selected(self, kept: Set<Cmd>, c: Cmd) -> bool {
        (self.carried)(c) || kept.contains(c)
    }

    /// ... and has it wait on `d`.
    pub open spec fn leads(self, kept: Set<Cmd>, c: Cmd, d: Cmd) -> bool {
        if (self.carried)(c) {
            (self.entries)(c)->Some_0.what.deps.contains(d)
        } else {
            kept.contains(c) && exists|what: What| #[trigger]
                (self.voted)(c, what) && what.deps.contains(d)
        }
    }

    /// `c` leads to `d` in `n` more steps than one.
    pub open spec fn reaches(self, kept: Set<Cmd>, c: Cmd, d: Cmd, n: nat) -> bool
        decreases n,
    {
        if n == 0 {
            self.leads(kept, c, d)
        } else {
            exists|e: Cmd|
                self.reaches(kept, c, e, (n - 1) as nat) && #[trigger] self.leads(kept, e, d)
        }
    }

    /// The selection has `d` before `c`.
    pub open spec fn before(self, kept: Set<Cmd>, d: Cmd, c: Cmd) -> bool {
        exists|n: nat| #[trigger] self.reaches(kept, c, d, n)
    }

    /// `c` waits on `d`, which the selection has proposed again.
    pub open spec fn waits(self, kept: Set<Cmd>, c: Cmd, d: Cmd) -> bool {
        &&& self.before(kept, d, c)
        &&& !self.selected(kept, d) && (self.held)(d) && !(self.known)(d)
    }

    /// The candidate for the ballot executed `a`, and `d` later.
    pub open spec fn executed_before(self, a: Cmd, d: Cmd) -> bool {
        exists|i: int, j: int|
            0 <= i < j < self.rows.len() && (#[trigger] self.rows[i]).cmd == a && (
            #[trigger] self.rows[j]).cmd == d
    }

    /// The re-proposals set the two apart: `c` waits on one that every
    /// reporter holds, and `a` on none of those that `c` does.
    pub open spec fn set_apart(self, kept: Set<Cmd>, a: Cmd, c: Cmd) -> bool {
        &&& exists|d: Cmd| #[trigger] self.waits(kept, c, d) && (self.waiting)(d)
        &&& !exists|d: Cmd| #[trigger] self.waits(kept, c, d) && self.waits(kept, a, d)
    }

    /// `c` goes after nothing but what the selection has or the candidate for
    /// the ballot decided.
    pub open spec fn rests(self, kept: Set<Cmd>, c: Cmd) -> bool {
        forall|d: Cmd| #[trigger]
            self.before(kept, d, c) && !self.selected(kept, d) ==> (self.known)(d)
    }

    /// The candidate for the ballot executed `a` before something that `c`
    /// goes after.
    pub open spec fn long_done(self, kept: Set<Cmd>, a: Cmd, c: Cmd) -> bool {
        exists|d: Cmd| #[trigger] self.before(kept, d, c) && self.executed_before(a, d)
    }

    /// What the selection has of `a` says nothing against `c`: so the code
    /// finds in any case, or, if not `sure`, it may.
    pub open spec fn agrees(self, kept: Set<Cmd>, a: Cmd, c: Cmd, sure: bool) -> bool {
        ||| self.before(kept, c, a)
        ||| self.before(kept, a, c)
        ||| if self.rests(kept, c) {
            (self.excused)(a) || self.long_done(kept, a, c)
        } else {
            sure ==> self.set_apart(kept, a, c)
        }
    }

    /// Nothing says anything against `c`, likewise.
    pub open spec fn passes(self, kept: Set<Cmd>, c: Cmd, sure: bool) -> bool {
        &&& !self.before(kept, c, c)
        &&& forall|a: Cmd| #[trigger] (self.carried)(a) ==> self.agrees(kept, a, c, sure)
    }

    /// A pass over the candidates `kept` may find that `failing` fail.
    pub open spec fn fails(self, kept: Set<Cmd>, failing: Set<Cmd>) -> bool {
        &&& failing.subset_of(kept)
        &&& forall|c: Cmd| #[trigger]
            kept.contains(c) ==> if failing.contains(c) {
                !self.passes(kept, c, true)
            } else {
                self.passes(kept, c, false)
            }
    }

    /// `c` fails, and goes after no other command that does.
    pub open spec fn settled(self, kept: Set<Cmd>, failing: Set<Cmd>, c: Cmd) -> bool {
        &&& failing.contains(c)
        &&& !exists|x: Cmd| #[trigger] failing.contains(x) && x != c && self.before(kept, x, c)
    }

    /// That pass may drop `c`: one settled, or with none settled, any that
    /// fails.
    pub open spec fn drops(self, kept: Set<Cmd>, failing: Set<Cmd>, c: Cmd) -> bool {
        &&& failing.contains(c)
        &&& (exists|x: Cmd| self.settled(kept, failing, x)) ==> self.settled(kept, failing, c)
    }

    /// No pass drops one of `all` while it keeps them all, whatever other
    /// candidates it keeps.
    pub open spec fn never_drops(self, all: Set<Cmd>) -> bool {
        &&& forall|c: Cmd| #[trigger] all.contains(c) ==> (self.alike)(c)
        &&& forall|kept: Set<Cmd>, failing: Set<Cmd>, c: Cmd|
            #![trigger self.fails(kept, failing), all.contains(c)]
            all.subset_of(kept) && self.among(kept) && self.fails(kept, failing) && all.contains(c)
                ==> !self.drops(kept, failing, c)
    }

    /// All of these are candidates.
    pub open spec fn among(self, kept: Set<Cmd>) -> bool {
        forall|c: Cmd| #[trigger]
            kept.contains(c) ==> exists|what: What| #[trigger] (self.voted)(c, what)
    }

    /// The selection has every command that the check never drops.
    pub open spec fn left(self) -> bool {
        forall|all: Set<Cmd>, c: Cmd| #[trigger]
            self.never_drops(all) && #[trigger] all.contains(c) ==> (self.entries)(c) is Some
    }
}

} // verus!
