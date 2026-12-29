//! That the executable premises say what the premises do (task-d142).
#![allow(missing_docs)]

use vstd::prelude::*;

use super::super::fast::*;
use super::super::order::proof::*;
use super::super::proof::*;
use super::super::selection::*;
use super::super::*;
use super::{Decision, Seen};

verus! {

broadcast use laws;

/// One of them is `p`.
pub open spec fn some<T>(all: Seq<T>, p: spec_fn(T) -> bool) -> bool {
    exists|x: T| #[trigger] all.contains(x) && p(x)
}

pub proof fn lemma_none<T>(all: Seq<T>)
    ensures
        forall|p: spec_fn(T) -> bool| !#[trigger] some(all.take(0), p),
        all.len() == 0 ==> all.take(0) == all,
{
    assert(all.take(0) =~= Seq::empty());
    if all.len() == 0 {
        assert(all.take(0) =~= all);
    }
}

pub proof fn lemma_some_next<T>(all: Seq<T>, i: int, p: spec_fn(T) -> bool)
    requires
        0 <= i < all.len(),
    ensures
        some(all.take(i + 1), p) == (some(all.take(i), p) || p(all[i])),
        i + 1 == all.len() ==> all.take(i + 1) == all,
        !some(all.take(0), p),
{
    let (now, next) = (all.take(i), all.take(i + 1));
    assert(next =~= now.push(all[i]));
    assert(next.contains(all[i])) by {
        assert(next[i] == all[i]);
    }
    assert forall|x: T| now.contains(x) implies #[trigger] next.contains(x) by {
        let j = choose|j: int| 0 <= j < now.len() && now[j] == x;
        assert(next[j] == x);
    }
    if some(now, p) {
        let x = choose|x: T| #[trigger] now.contains(x) && p(x);
        assert(next.contains(x));
    }
    if some(next, p) {
        let x = choose|x: T| #[trigger] next.contains(x) && p(x);
        let j = choose|j: int| 0 <= j < next.len() && next[j] == x;
        if j < i {
            assert(now[j] == x);
            assert(now.contains(x));
        }
    }
    if i + 1 == all.len() {
        assert(next =~= all);
    }
}

impl Decision {
    pub open spec fn slow(self) -> SlowDecision {
        SlowDecision {
            command: self.command,
            deps: self.deps@.to_set(),
            facts: self.facts,
            ballot: self.ballot,
            voted: self.voted@,
        }
    }

    pub open spec fn fast(self, path: Digest32) -> FastDecision {
        FastDecision {
            vote: FastVote {
                command: self.command,
                deps: self.deps@.to_set(),
                facts: self.facts,
                path,
            },
            ballot: self.ballot,
            voted: self.voted@,
        }
    }

    /// `H(reports)` for the decision.
    #[verifier::prophetic]
    pub open spec fn is_recorded<D: CandidateDecisions>(
        self,
        who: &D,
        reports: Seq<RecoveryReport>,
        source: Ballot,
    ) -> bool {
        match self.path {
            None => self.slow().recorded(who, reports, source),
            Some(path) => self.fast(path).recorded(who, reports, source),
        }
    }

    pub open spec fn is_shown(self, reports: Seq<RecoveryReport>, source: Ballot) -> bool {
        match self.path {
            None => self.slow().shown(reports, source),
            Some(path) => self.fast(path).shown(reports, source),
        }
    }

    pub open spec fn is_vote(self, e: ReportEntry) -> bool {
        self.path matches Some(path) && self.fast(path).vote.is(e)
    }

    // ---- What an entry says of it ----
    pub open spec fn held(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry| e.command == self.command && accepted(e.phase)
    }

    pub open spec fn backed(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry|
            e.command == self.command && e.admission == Some(self.facts) && (e.payload_present
                || self.facts == NOTHING_ADMISSION)
    }

    pub open spec fn committed(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry| e.command == self.command && committed(e.phase)
    }

    pub open spec fn differs(self, at_source: bool) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry|
            e.command == self.command && takes(e, at_source) && !self.slow().holds(
                e.deps@,
                e.admission,
            )
    }

    pub open spec fn waited_on(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry| committed(e.phase) && e.deps@.contains(self.command)
    }

    pub open spec fn stays(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry|
            e.command == self.command && !committed(e.phase) && (accepted(e.phase) || votes_fast(e))
    }

    pub open spec fn paid(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry|
            e.command == self.command && e.payload_present && e.admission == Some(self.facts)
    }

    pub open spec fn listed(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry| e.command == self.command
    }

    pub open spec fn strays(self) -> spec_fn(ReportEntry) -> bool {
        |e: ReportEntry| e.command == self.command && !self.is_vote(e) && !accepted(e.phase)
    }

    pub(super) open spec fn seen_in(
        self,
        seen: Seen,
        all: Seq<ReportEntry>,
        at_source: bool,
    ) -> bool {
        &&& seen.held == some(all, self.held())
        &&& seen.backed == some(all, self.backed())
        &&& seen.committed == some(all, self.committed())
        &&& seen.differs == some(all, self.differs(at_source))
        &&& seen.waited_on == some(all, self.waited_on())
        &&& seen.stays == some(all, self.stays())
        &&& seen.paid == some(all, self.paid())
        &&& seen.listed == some(all, self.listed())
        &&& seen.strays == some(all, self.strays())
    }

    pub(super) proof fn lemma_seen_next(self, all: Seq<ReportEntry>, i: int, at_source: bool)
        requires
            0 <= i < all.len(),
        ensures
            i + 1 == all.len() ==> all.take(i + 1) == all,
            ({
                let (now, next, e) = (all.take(i), all.take(i + 1), all[i]);
                &&& some(next, self.held()) == (some(now, self.held()) || self.held()(e))
                &&& some(next, self.backed()) == (some(now, self.backed()) || self.backed()(e))
                &&& some(next, self.committed()) == (some(now, self.committed())
                    || self.committed()(e))
                &&& some(next, self.differs(at_source)) == (some(now, self.differs(at_source))
                    || self.differs(at_source)(e))
                &&& some(next, self.waited_on()) == (some(now, self.waited_on())
                    || self.waited_on()(e))
                &&& some(next, self.stays()) == (some(now, self.stays()) || self.stays()(e))
                &&& some(next, self.paid()) == (some(now, self.paid()) || self.paid()(e))
                &&& some(next, self.listed()) == (some(now, self.listed()) || self.listed()(e))
                &&& some(next, self.strays()) == (some(now, self.strays()) || self.strays()(e))
            }),
    {
        lemma_some_next(all, i, self.held());
        lemma_some_next(all, i, self.backed());
        lemma_some_next(all, i, self.committed());
        lemma_some_next(all, i, self.differs(at_source));
        lemma_some_next(all, i, self.waited_on());
        lemma_some_next(all, i, self.stays());
        lemma_some_next(all, i, self.paid());
        lemma_some_next(all, i, self.listed());
        lemma_some_next(all, i, self.strays());
    }

    // ---- What a report says of it ----
    /// A voter of the decision was not synchronized to its ballot.
    pub open spec fn late(self) -> spec_fn(RecoveryReport) -> bool {
        |r: RecoveryReport|
            self.voted@.contains(r.replica) && !at_most(self.ballot, r.committed_ballot)
    }

    pub open spec fn has(self, p: spec_fn(ReportEntry) -> bool) -> spec_fn(RecoveryReport) -> bool {
        |r: RecoveryReport| some(r.entries@, p)
    }

    pub open spec fn has_other(self, source: Ballot) -> spec_fn(RecoveryReport) -> bool {
        |r: RecoveryReport| some(r.entries@, self.differs(r.committed_ballot == source))
    }

    pub open spec fn has_at_source(self, source: Ballot) -> spec_fn(RecoveryReport) -> bool {
        |r: RecoveryReport| r.committed_ballot == source && some(r.entries@, self.stays())
    }

    pub open spec fn unshown_by(self, r: RecoveryReport, source: Ballot) -> bool {
        match self.path {
            None => {
                ||| self.voted@.contains(r.replica) && !self.slow().paid_by(r)
                ||| r.committed_ballot == source && (self.ballot != source || self.voted@.contains(
                    r.replica,
                )) && !self.slow().held_by(r)
            },
            Some(path) => {
                ||| self.voted@.contains(r.replica) && !(self.fast(path).paid_in(r) && (self.ballot
                    == source ==> self.fast(path).voted_in(r)))
                ||| self.ballot != source && r.committed_ballot == source && !self.slow().held_by(r)
            },
        }
    }

    pub open spec fn unshown_at(self, source: Ballot) -> spec_fn(RecoveryReport) -> bool {
        |r: RecoveryReport| self.unshown_by(r, source)
    }

    pub open spec fn told(
        self,
        all: Seq<RecoveryReport>,
        source: Ballot,
        so: (bool, bool, bool, bool, bool, bool),
    ) -> bool {
        &&& so.0 == some(all, self.late())
        &&& so.1 == some(all, self.has_other(source))
        &&& so.2 == some(all, self.has(self.committed()))
        &&& so.3 == some(all, self.has(self.waited_on()))
        &&& so.4 == some(all, self.has_at_source(source))
        &&& so.5 == some(all, self.unshown_at(source))
    }

    pub proof fn lemma_told_next(self, all: Seq<RecoveryReport>, i: int, source: Ballot)
        requires
            0 <= i < all.len(),
        ensures
            i + 1 == all.len() ==> all.take(i + 1) == all,
            ({
                let (now, next, r) = (all.take(i), all.take(i + 1), all[i]);
                &&& some(next, self.late()) == (some(now, self.late()) || self.late()(r))
                &&& some(next, self.has_other(source)) == (some(now, self.has_other(source))
                    || self.has_other(source)(r))
                &&& some(next, self.has(self.committed())) == (some(now, self.has(self.committed()))
                    || self.has(self.committed())(r))
                &&& some(next, self.has(self.waited_on())) == (some(now, self.has(self.waited_on()))
                    || self.has(self.waited_on())(r))
                &&& some(next, self.has_at_source(source)) == (some(now, self.has_at_source(source))
                    || self.has_at_source(source)(r))
                &&& some(next, self.unshown_at(source)) == (some(now, self.unshown_at(source))
                    || self.unshown_at(source)(r))
            }),
    {
        lemma_some_next(all, i, self.late());
        lemma_some_next(all, i, self.has_other(source));
        lemma_some_next(all, i, self.has(self.committed()));
        lemma_some_next(all, i, self.has(self.waited_on()));
        lemma_some_next(all, i, self.has_at_source(source));
        lemma_some_next(all, i, self.unshown_at(source));
    }

    /// What all the reports say, and the candidate, is what `H(reports)` asks.
    pub proof fn lemma_recorded<D: CandidateDecisions>(
        self,
        who: &D,
        reports: Seq<RecoveryReport>,
        source: Ballot,
    )
        ensures
            some(reports, self.has(self.committed())) == self.slow().committed_in(reports),
            !some(reports, self.unshown_at(source)) == self.is_shown(reports, source),
            (some(reports, self.has(self.waited_on())) && !some(
                reports,
                self.has_at_source(source),
            )) == self.slow().left_out(reports, source),
            !some(reports, self.late()) <==> forall|r: RecoveryReport| #[trigger]
                reports.contains(r) && self.voted@.contains(r.replica) ==> at_most(
                    self.ballot,
                    r.committed_ballot,
                ),
            !some(reports, self.has_other(source)) <==> forall|copy: Copy| #[trigger]
                reported(reports, copy) && copy.1.command == self.command && binds(copy, source)
                    ==> self.slow().holds(copy.1.deps@, copy.1.admission),
    {
        let (left, stays) = (self.waited_on(), self.stays());
        if self.slow().committed_in(reports) {
            let copy = choose|copy: Copy| #[trigger]
                reported(reports, copy) && copy.1.command == self.command && committed(
                    copy.1.phase,
                );
            assert(some(copy.0.entries@, self.committed()));
            assert(self.has(self.committed())(copy.0));
        }
        if some(reports, self.has(self.committed())) {
            let r = choose|r: RecoveryReport| #[trigger]
                reports.contains(r) && self.has(self.committed())(r);
            let e = choose|e: ReportEntry| #[trigger] r.entries@.contains(e) && self.committed()(e);
            assert(reported(reports, (r, e)));
        }
        if exists|copy: Copy| #[trigger]
            reported(reports, copy) && committed(copy.1.phase) && copy.1.deps@.contains(
                self.command,
            ) {
            let copy = choose|copy: Copy| #[trigger]
                reported(reports, copy) && committed(copy.1.phase) && copy.1.deps@.contains(
                    self.command,
                );
            assert(some(copy.0.entries@, left));
            assert(self.has(left)(copy.0));
        }
        if some(reports, self.has(left)) {
            let r = choose|r: RecoveryReport| #[trigger] reports.contains(r) && self.has(left)(r);
            let e = choose|e: ReportEntry| #[trigger] r.entries@.contains(e) && left(e);
            assert(reported(reports, (r, e)));
        }
        if some(reports, self.has_at_source(source)) {
            let r = choose|r: RecoveryReport| #[trigger]
                reports.contains(r) && self.has_at_source(source)(r);
            let e = choose|e: ReportEntry| #[trigger] r.entries@.contains(e) && stays(e);
            assert(reported(reports, (r, e)));
        } else {
            assert forall|copy: Copy| #[trigger]
                reported(reports, copy) && copy.1.command == self.command && copy.0.committed_ballot
                    == source implies committed(copy.1.phase) || !accepted(copy.1.phase)
                && !votes_fast(copy.1) by {
                if stays(copy.1) {
                    assert(some(copy.0.entries@, stays));
                    assert(self.has_at_source(source)(copy.0));
                }
            }
        }
        if some(reports, self.has_other(source)) {
            let r = choose|r: RecoveryReport| #[trigger]
                reports.contains(r) && self.has_other(source)(r);
            let at_source = r.committed_ballot == source;
            let e = choose|e: ReportEntry| #[trigger]
                r.entries@.contains(e) && self.differs(at_source)(e);
            assert(reported(reports, (r, e)));
        } else {
            assert forall|copy: Copy| #[trigger]
                reported(reports, copy) && copy.1.command == self.command && binds(
                    copy,
                    source,
                ) implies self.slow().holds(copy.1.deps@, copy.1.admission) by {
                let at_source = copy.0.committed_ballot == source;
                if self.differs(at_source)(copy.1) {
                    assert(some(copy.0.entries@, self.differs(at_source)));
                    assert(self.has_other(source)(copy.0));
                }
            }
        }
    }
}

} // verus!
