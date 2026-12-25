//! What the model of the whole system ([`crate::system`]) says of the code's
//! own reports (task-d142).
//!
//! The model proves what the reports that a candidate reads show of whatever
//! was decided. The theorems on a selection ([`crate::recovery`]) ask the same
//! of the reports that the code reads, as `H(reports)`. Here is what it means
//! that a real report stands for one of the model's ([`Names::report`]), and a
//! real candidate for the model's ([`Names::knows`]). Reports that do meet
//! what the theorems ask ([`theorem_a_slow_decision_is_recorded`],
//! [`theorem_a_fast_decision_is_recorded`]).
//!
//! That the reports of real voters do stand for the model's is not proved: the
//! contracts of `reporting.rs` say it one report at a time.
use alloc::vec::Vec;
use coord_types::{Ballot, CommandId, Digest32, ReplicaId};
use vstd::prelude::*;

use crate::commands::NOTHING_ADMISSION;
use crate::phase::Phase;
use crate::recovery::fast::{FastDecision, affirms};
use crate::recovery::order::proof::{executes_before, one_word};
use crate::recovery::selection::*;
use crate::recovery::*;
use crate::system::bind::*;
use crate::system::evidence::evidence;
use crate::system::facts::*;
use crate::system::invariant::*;
use crate::system::model as m;
use crate::system::shown::*;

#[cfg(verus_keep_ghost)]
pub mod order;
#[cfg(verus_keep_ghost)]
pub mod step;

verus! {

broadcast use crate::recovery::proof::laws;
// ---- What stands for what ----

/// Which of the model's voters, ballots and commands the real ones are.
pub ghost struct Names {
    pub command: spec_fn(CommandId) -> m::Cmd,
    pub replica: spec_fn(ReplicaId) -> m::Voter,
    pub ballot: spec_fn(Ballot) -> m::Ballot,
    pub facts: spec_fn(Digest32) -> int,
    /// The digest that the model has as a number.
    pub path: spec_fn(int) -> Digest32,
    /// The key that they are all on.
    pub key: Seq<u8>,
}

impl Names {
    /// No two are the same one, and the ballots of an epoch are in order.
    pub open spec fn tell_apart(self) -> bool {
        &&& forall|a: CommandId, b: CommandId| #[trigger]
            (self.command)(a) == #[trigger] (self.command)(b) ==> a == b
        &&& forall|a: Digest32, b: Digest32| #[trigger]
            (self.facts)(a) == #[trigger] (self.facts)(b) ==> a == b
        &&& forall|a: Ballot, b: Ballot|
            #![trigger (self.ballot)(a), (self.ballot)(b)]
            a.epoch == b.epoch ==> (at_most(a, b) <==> (self.ballot)(a) <= (self.ballot)(b))
    }

    /// These commands are those.
    pub open spec fn commands(self, ids: Set<CommandId>, all: Set<m::Cmd>) -> bool {
        &&& forall|d: CommandId| #[trigger] ids.contains(d) <==> all.contains((self.command)(d))
        &&& forall|k: m::Cmd| #[trigger]
            all.contains(k) ==> exists|d: CommandId| #[trigger]
                ids.contains(d) && (self.command)(d) == k
    }

    /// A decision or a proposal with these dependencies and facts is that.
    pub open spec fn is(self, deps: Set<CommandId>, facts: Digest32, what: m::What) -> bool {
        self.commands(deps, what.deps) && (self.facts)(facts) == what.facts
    }

    /// What an entry of a report says of its command is what the model's
    /// report does; `path` is the one of its vote.
    pub open spec fn entry(self, e: ReportEntry, r: m::Report, path: int) -> bool {
        let c = (self.command)(e.command);
        &&& !(e.phase is Start)
        &&& (r.ph)(c) == match e.phase {
            Phase::Start => m::Ph::None,
            Phase::PreAccept => m::Ph::Pre,
            Phase::Accept => m::Ph::Accept,
            _ => m::Ph::Commit,
        }
        &&& votes_fast(e) == (r.vote)(c)
        &&& accepted(e.phase) || votes_fast(e) ==> {
            &&& self.commands(e.deps@.to_set(), (r.what)(c).deps)
            &&& e.admission matches Some(facts) ==> (self.facts)(facts) == (r.what)(c).facts
        }
        &&& votes_fast(e) ==> {
            &&& e.admission is Some && e.path == (self.path)(path)
            &&& only_key(e.keys@, self.key)
        }
    }

    /// The report says what the model's does: `at` is the ballot that its
    /// voter is synchronized to.
    pub open spec fn report(self, said: RecoveryReport, r: m::Report, at: m::BallotState) -> bool {
        &&& (self.ballot)(said.committed_ballot) == r.sync
        &&& forall|e: ReportEntry| #[trigger]
            said.entries@.contains(e) ==> self.entry(
                e,
                r,
                (at.path)((self.replica)(said.replica), (self.command)(e.command)),
            )
        &&& forall|k: m::Cmd|
            !((#[trigger] (r.ph)(k)) is None) ==> exists|e: ReportEntry| #[trigger]
                said.entries@.contains(e) && (self.command)(e.command) == k
    }

    /// The candidate reads the reports that the model's does.
    pub open spec fn reads(
        self,
        t: m::World,
        reports: Seq<RecoveryReport>,
        source: Ballot,
        r: m::Reading,
    ) -> bool {
        &&& (self.ballot)(source) == r.source
        &&& is_source(reports, source)
        &&& forall|of: RecoveryReport| #[trigger]
            reports.contains(of) ==> {
                let v = (self.replica)(of.replica);
                r.q.contains(v) && self.report(of, r.of(v), t.b(r.of(v).sync))
            }
        &&& forall|v: m::Voter| #[trigger]
            r.q.contains(v) ==> exists|of: RecoveryReport| #[trigger]
                reports.contains(of) && (self.replica)(of.replica) == v
    }

    /// The candidate says what the model's knows. A commit that it holds no
    /// payload of, it leaves to its own report.
    #[verifier::prophetic]
    pub open spec fn knows<D: CandidateDecisions>(self, who: &D, r: m::Reading) -> bool {
        &&& one_word(who)
        &&& forall|c: CommandId| #[trigger] denies(who, c) == !r.who.has((self.command)(c))
        &&& forall|c: CommandId|
            says(who, c, Executed::No) ==> !r.who.has(#[trigger] (self.command)(c)) || r.committed(
                (self.command)(c),
            )
        &&& forall|c: CommandId|
            !r.who.has(#[trigger] (self.command)(c)) ==> says(who, c, Executed::No)
        &&& forall|c: CommandId, deps: Set<CommandId>, admission: Option<Digest32>|
            #![trigger says(who, c, Executed::With { deps, admission })]
            says(who, c, Executed::With { deps, admission }) ==> admission is Some && exists|
                what: m::What,
            | #[trigger]
                r.own((self.command)(c), what) && self.is(
                    deps,
                    admission->0,
                    what,
                )
            // It executed what it has the decided records of, in their order.
        &&& forall|a: CommandId, d: CommandId|
            #![trigger executes_before(who, a, d, true)]
            in_turn(r.who.rows, (self.command)(a), (self.command)(d)) == executes_before(
                who,
                a,
                d,
                true,
            )
    }

    /// Whoever took part in the decision and has not forgotten the command
    /// reports the payload it did so on. A nothing has none.
    pub open spec fn paid(
        self,
        cfg: m::Config,
        t: m::World,
        reports: Seq<RecoveryReport>,
        r: m::Reading,
        low: m::Ballot,
        c: CommandId,
        facts: Digest32,
    ) -> bool {
        forall|of: RecoveryReport| #[trigger]
            reports.contains(of) ==> {
                let v = (self.replica)(of.replica);
                let k = (self.command)(c);
                took_part(t, low, k, v) && !m::forgot(r.of(v).exec, cfg.window, k) ==> exists|
                    e: ReportEntry,
                | #[trigger]
                    of.entries@.contains(e) && e.command == c && e.admission == Some(facts) && (
                    e.payload_present || facts == NOTHING_ADMISSION)
            }
    }

    /// The real reports and candidate are those of a selection in the model.
    #[verifier::prophetic]
    pub open spec fn asks<D: CandidateDecisions>(
        self,
        cfg: m::Config,
        t: m::World,
        x: Choice,
        who: &D,
        reports: Seq<RecoveryReport>,
        source: Ballot,
    ) -> bool {
        &&& self.tell_apart()
        &&& x.asks(cfg, t)
        &&& evidence(cfg, t)
        &&& self.reads(t, reports, source, x.r)
        &&& self.knows(who, x.r)
    }

    /// Two sets that stand for one are the same.
    proof fn lemma_one_set(self, a: Set<CommandId>, b: Set<CommandId>, all: Set<m::Cmd>)
        requires
            self.commands(a, all),
            self.commands(b, all),
        ensures
            a == b,
    {
        assert forall|d: CommandId| a.contains(d) == b.contains(d) by {
            assert(a.contains(d) <==> all.contains((self.command)(d)));
            assert(b.contains(d) <==> all.contains((self.command)(d)));
        }
        assert(a =~= b);
    }
}

/// The keys are this one.
pub open spec fn only_key(keys: Seq<Vec<u8>>, key: Seq<u8>) -> bool {
    keys.len() > 0 && forall|i: int| 0 <= i < keys.len() ==> #[trigger] keys[i]@ == key
}

/// One command is before the other.
pub open spec fn in_turn(o: Seq<m::Item>, a: m::Cmd, d: m::Cmd) -> bool {
    exists|i: int, j: int|
        0 <= i < j < o.len() && (#[trigger] o[i]).cmd == a && (#[trigger] o[j]).cmd == d
}

/// What the reports show of a decided command, in the model's terms and in the
/// code's, for either kind of decision.
proof fn lemma_as_decided<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    slow: SlowDecision,
    i: m::Item,
)
    requires
        n.asks(cfg, t, x, who, reports, source),
        slow.ballot.epoch == source.epoch,
        i.cmd == (n.command)(slow.command),
        n.is(slow.deps, slow.facts, i.what),
        shown(t, x.r, (n.ballot)(slow.ballot), i),
        forall|v: ReplicaId| #[trigger]
            slow.voted.contains(v) ==> took_part(t, (n.ballot)(slow.ballot), i.cmd, (n.replica)(v)),
    ensures
        forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && slow.voted.contains(r.replica) ==> at_most(
                slow.ballot,
                r.committed_ballot,
            ),
        forall|copy: Copy| #[trigger]
            reported(reports, copy) && copy.1.command == slow.command && binds(copy, source)
                ==> slow.holds(copy.1.deps@, copy.1.admission),
        forall|deps: Set<CommandId>, admission: Option<Digest32>|
            #![trigger says(who, slow.command, Executed::With { deps, admission })]
            says(who, slow.command, Executed::With { deps, admission }) ==> deps == slow.deps
                && admission == Some(slow.facts),
        slow.executed_by(who) ==> !denies(who, slow.command),
        x.r.knows(i.cmd) ==> slow.executed_by(who) || slow.committed_in(reports),
{
    let c = slow.command;
    let k = i.cmd;
    let low = (n.ballot)(slow.ballot);
    assert forall|r: RecoveryReport| #[trigger]
        reports.contains(r) && slow.voted.contains(r.replica) implies at_most(
        slow.ballot,
        r.committed_ballot,
    ) by {
        let v = (n.replica)(r.replica);
        assert(x.r.q.contains(v) && took_part(t, low, k, v));
        assert(at_most(r.committed_ballot, source));
    }
    assert forall|copy: Copy| #[trigger]
        reported(reports, copy) && copy.1.command == c && binds(copy, source) implies slow.holds(
        copy.1.deps@,
        copy.1.admission,
    ) by {
        let (r, e) = copy;
        let v = (n.replica)(r.replica);
        assert(reports.contains(r) && r.entries@.contains(e));
        assert(n.entry(e, x.r.of(v), (t.b(x.r.of(v).sync).path)(v, k)));
        assert(x.r.commit_copy(v, k) || x.r.accept_copy(v, k));
        n.lemma_one_set(slow.deps, e.deps@.to_set(), i.what.deps);
    }
    assert forall|deps: Set<CommandId>, admission: Option<Digest32>|
        #![trigger says(who, c, Executed::With { deps, admission })]
        says(who, c, Executed::With { deps, admission }) implies deps == slow.deps && admission
        == Some(slow.facts) by {
        let what = choose|what: m::What| #[trigger]
            x.r.own(k, what) && n.is(deps, admission->0, what);
        assert(x.r.who.has(k)) by {
            if !x.r.who.has(k) {
                assert(says(who, c, Executed::No));
            }
        }
        n.lemma_one_set(slow.deps, deps, i.what.deps);
    }
    if slow.executed_by(who) {
        assert(x.r.who.has((n.command)(c)));
        assert(denies(who, c) == !x.r.who.has((n.command)(c)));
    } else if x.r.knows(k) {
        assert(says(who, c, Executed::No));
        assert(x.r.committed((n.command)(c)));
        let v = choose|v: m::Voter| #[trigger] x.r.commit_copy(v, k);
        let r = choose|r: RecoveryReport| #[trigger]
            reports.contains(r) && (n.replica)(r.replica) == v;
        let e = choose|e: ReportEntry| #[trigger]
            r.entries@.contains(e) && (n.command)(e.command) == k;
        assert(n.entry(e, x.r.of(v), (t.b(x.r.of(v).sync).path)(v, k)));
        assert(reported(reports, (r, e)));
    }
}

/// A report that shows the command accepted holds it.
proof fn lemma_held(
    n: Names,
    t: m::World,
    x: Choice,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    slow: SlowDecision,
    r: RecoveryReport,
)
    requires
        n.tell_apart(),
        n.reads(t, reports, source, x.r),
        reports.contains(r),
        (x.r.of((n.replica)(r.replica)).ph)((n.command)(slow.command)).accepted(),
    ensures
        slow.held_by(r),
{
    let v = (n.replica)(r.replica);
    let k = (n.command)(slow.command);
    let e = choose|e: ReportEntry| #[trigger] r.entries@.contains(e) && (n.command)(e.command) == k;
    assert(n.entry(e, x.r.of(v), (t.b(x.r.of(v).sync).path)(v, k)));
}

/// What a majority accepted at a ballot, the reports that a later candidate
/// reads show as `theorem_a_slow_decision_survives` asks.
pub proof fn theorem_a_slow_decision_is_recorded<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    slow: SlowDecision,
    what: m::What,
)
    requires
        n.asks(cfg, t, x, who, reports, source),
        slow.ballot.epoch == source.epoch,
        n.is(slow.deps, slow.facts, what),
        t.decided_at(
            cfg,
            (n.ballot)(slow.ballot),
            m::Item { cmd: (n.command)(slow.command), what },
        ),
        forall|v: ReplicaId| #[trigger]
            slow.voted.contains(v) ==> (t.b((n.ballot)(slow.ballot)).acc)(
                (n.command)(slow.command),
            ).contains((n.replica)(v)),
        n.paid(cfg, t, reports, x.r, (n.ballot)(slow.ballot), slow.command, slow.facts),
    ensures
        slow.recorded(who, reports, source),
{
    let k = (n.command)(slow.command);
    let i = m::Item { cmd: k, what };
    let low = (n.ballot)(slow.ballot);
    theorem_reports_show(cfg, t, x, low, i);
    lemma_as_decided(n, cfg, t, x, who, reports, source, slow, i);
    if !x.r.knows(k) {
        assert forall|r: RecoveryReport| #[trigger] reports.contains(r) implies {
            &&& slow.voted.contains(r.replica) ==> slow.paid_by(r)
            &&& r.committed_ballot == source && (slow.ballot != source || slow.voted.contains(
                r.replica,
            )) ==> slow.held_by(r)
        } by {
            let v = (n.replica)(r.replica);
            if slow.voted.contains(r.replica) {
                assert(took_part(t, low, k, v));
                lemma_not_forgotten(cfg, t, x, v, k);
            }
            if r.committed_ballot == source && (slow.ballot != source || slow.voted.contains(
                r.replica,
            )) {
                assert(x.r.at_source(v));
                lemma_ballots(slow.ballot, source, slow.ballot);
                lemma_held(n, t, x, reports, source, slow, r);
            }
        }
    }
}

/// What the candidate doesn't know of, no reporter forgot.
proof fn lemma_not_forgotten(cfg: m::Config, t: m::World, x: Choice, v: m::Voter, k: m::Cmd)
    requires
        x.asks(cfg, t),
        x.r.q.contains(v),
        !x.r.knows(k),
    ensures
        !m::forgot(x.r.of(v).exec, cfg.window, k),
{
    if m::forgot(x.r.of(v).exec, cfg.window, k) {
        let at = lemma_forgot_known(cfg, t, x, v, k);
    }
}

/// The fast set of `b` voted for `c` on `path`: the leader too, unless it
/// accepted its proposal.
pub open spec fn votes_on(cfg: m::Config, t: m::World, b: m::Ballot, c: m::Cmd, path: int) -> bool {
    let leader = (cfg.leader)(b);
    t.all_on(cfg, b, c, path) && ((t.b(b).acc)(c).contains(leader) || (t.b(b).path)(leader, c)
        == path)
}

/// What the fast set of a ballot voted for alike, the reports show as
/// `theorem_a_fast_decision_survives` asks.
pub proof fn theorem_a_fast_decision_is_recorded<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    reports: Seq<RecoveryReport>,
    source: Ballot,
    fast: FastDecision,
    what: m::What,
    path: int,
)
    requires
        n.asks(cfg, t, x, who, reports, source),
        fast.ballot.epoch == source.epoch,
        n.is(fast.vote.deps, fast.vote.facts, what),
        fast.vote.facts != NOTHING_ADMISSION,
        t.chosen_fast(cfg, (n.ballot)(fast.ballot), (n.command)(fast.vote.command)),
        (t.b((n.ballot)(fast.ballot)).prop)((n.command)(fast.vote.command)) == Some(what),
        votes_on(cfg, t, (n.ballot)(fast.ballot), (n.command)(fast.vote.command), path),
        fast.vote.path == (n.path)(path),
        forall|v: ReplicaId| #[trigger]
            fast.voted.contains(v) ==> (cfg.fast)((n.ballot)(fast.ballot)).contains((n.replica)(v)),
        n.paid(cfg, t, reports, x.r, (n.ballot)(fast.ballot), fast.vote.command, fast.vote.facts),
    ensures
        fast.recorded(who, reports, source),
{
    let c = fast.vote.command;
    let k = (n.command)(c);
    let i = m::Item { cmd: k, what };
    let low = (n.ballot)(fast.ballot);
    let slow = fast.carried_on();
    let s = t.b(low);
    let leader = (cfg.leader)(low);
    theorem_reports_show(cfg, t, x, low, i);
    assert forall|v: ReplicaId| #[trigger] slow.voted.contains(v) implies took_part(
        t,
        low,
        k,
        (n.replica)(v),
    ) by {
        assert((cfg.fast)(low).contains((n.replica)(v)));
    }
    lemma_as_decided(n, cfg, t, x, who, reports, source, slow, i);
    assert(affirms(who, c) ==> x.r.knows(k)) by {
        assert(denies(who, c) == !x.r.who.has((n.command)(c)));
    }
    if !x.r.knows(k) {
        lemma_source(cfg, t, x);
        assert forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && fast.voted.contains(r.replica) implies fast.paid_in(r) && (
        fast.ballot == source ==> fast.voted_in(r)) by {
            let v = (n.replica)(r.replica);
            assert(took_part(t, low, k, v));
            lemma_not_forgotten(cfg, t, x, v, k);
            if fast.ballot == source {
                lemma_ballots(source, r.committed_ballot, source);
                assert(x.r.at_source(v));
                assert(!((x.r.of(v).ph)(k) is None));
                assert forall|e: ReportEntry| #[trigger]
                    r.entries@.contains(e) && e.command == c implies fast.vote.is(e) || accepted(
                    e.phase,
                ) by {
                    assert(n.entry(e, x.r.of(v), (s.path)(v, k)));
                    if !accepted(e.phase) {
                        if v == leader {
                            assert(!(s.acc)(k).contains(v));
                        }
                        assert((s.vote)(v, k) is Some && (s.path)(v, k) == path);
                        n.lemma_one_set(fast.vote.deps, e.deps@.to_set(), what.deps);
                    }
                }
            }
        }
        assert forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && r.committed_ballot == source && fast.ballot
                != source implies slow.held_by(r) by {
            assert(x.r.at_source((n.replica)(r.replica)));
            lemma_ballots(fast.ballot, source, fast.ballot);
            lemma_held(n, t, x, reports, source, slow, r);
        }
    }
}

} // verus!
