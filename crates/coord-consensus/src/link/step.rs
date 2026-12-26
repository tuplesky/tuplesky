//! That what the code selects is a selection that the model allows.
use coord_types::{Ballot, CommandId, ReplicaId};
use vstd::prelude::*;

use super::order::*;
use super::*;
use crate::commands::NOTHING_ADMISSION;
use crate::quorum::proof::Policy;
use crate::recovery::fast::*;
use crate::recovery::proof::*;
use crate::system::check::board;
use crate::system::kept::nothing_excused;

verus! {

broadcast use {crate::recovery::proof::laws, Set::lemma_map_contains};

impl Names {
    /// The selection of the model says what the code's does.
    pub open spec fn selection(self, decision: SyncDecision, s: m::Selection) -> bool {
        &&& forall|c: CommandId| #[trigger]
            decision.entries@.contains_key(c) ==> self.selects(
                decision.entries@[c],
                (s.entries)((self.command)(c)),
            )
        &&& forall|k: m::Cmd|
            (#[trigger] (s.entries)(k)) is Some ==> exists|c: CommandId| #[trigger]
                decision.entries@.contains_key(c) && (self.command)(c) == k
        &&& self.marks(decision.reproposed@, s.again)
        &&& self.marks(decision.nothing@, s.nothing)
    }

    /// The entry says what the model's does.
    pub open spec fn selects(self, entry: SyncEntry, e: Option<m::Entry>) -> bool {
        &&& e is Some
        &&& e->Some_0.commit == (entry.phase == Phase::Commit)
        &&& self.commands(entry.deps@.to_set(), e->Some_0.what.deps)
        &&& entry.admission matches Some(facts) ==> (self.facts)(facts) == e->Some_0.what.facts
    }

    /// These commands are the ones marked.
    pub open spec fn marks(self, ids: Set<CommandId>, marked: spec_fn(m::Cmd) -> bool) -> bool {
        forall|k: m::Cmd| #[trigger]
            marked(k) <==> exists|c: CommandId| #[trigger] ids.contains(c) && (self.command)(c) == k
    }
}

/// Each dependency of an entry is an entry, or the new leader decided it, or
/// the entry is at ACCEPT and it is proposed again. The candidate refuses to
/// bind any other selection (`selection_gap` in `follower/binding.rs`).
#[verifier::prophetic]
pub open spec fn has_no_gap<D: CandidateDecisions>(who: &D, decision: SyncDecision) -> bool {
    forall|c: CommandId, d: CommandId|
        #![trigger decision.entries@.contains_key(c), denies(who, d)]
        decision.entries@.contains_key(c) && decision.entries@[c].deps@.contains(d)
            ==> decision.entries@.contains_key(d) || !denies(who, d) || !(decision.entries@[c].phase
            == Phase::Commit) && decision.reproposed@.contains(d)
}

/// The model's selection that says what the code's does.
pub open spec fn stands_for(
    n: Names,
    cfg: m::Config,
    r: m::Reading,
    decision: SyncDecision,
) -> m::Selection {
    m::Selection {
        entries: |k: m::Cmd|
            if r.carries(k) {
                (picked(cfg, r).entries)(k)
            } else if exists|c: CommandId| #[trigger]
                decision.entries@.contains_key(c) && (n.command)(c) == k {
                Some(
                    m::Entry {
                        commit: false,
                        what: choose|what: m::What| #[trigger] r.candidate(cfg, k, what),
                    },
                )
            } else {
                None
            },
        again: |k: m::Cmd|
            exists|c: CommandId| #[trigger] decision.reproposed@.contains(c) && (n.command)(c) == k,
        nothing: |k: m::Cmd|
            exists|c: CommandId| #[trigger] decision.nothing@.contains(c) && (n.command)(c) == k,
    }
}

/// What the code has of the reports before any vote counts.
proof fn lemma_reads<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    decision: SyncDecision,
) -> (reads: Reads)
    requires
        n.asks(cfg, t, x, who, reports, decision.source_ballot),
        selects(who, policy, reports, carried, rule, decision.entries@, decision),
        x.s == stands_for(n, cfg, x.r, decision),
    ensures
        reads == (Reads {
            n,
            cfg,
            t,
            x,
            reports,
            source: decision.source_ballot,
            entries: carried,
        }),
        reads.ok(who),
        forall|c: CommandId| #[trigger]
            carried.contains_key(c) ==> decision.entries@.contains_key(c) && decision.entries@[c]
                == carried[c],
{
    let source = decision.source_ballot;
    if let FastRule::Checked { board, .. } = rule {
        assert forall|c: CommandId| #[trigger]
            carried.contains_key(c) implies decision.entries@.contains_key(c)
            && decision.entries@[c] == carried[c] by {
            assert(!entries_of(board.candidates).contains_key(c)) by {
                if board.candidates.contains_key(c) {
                    assert(!carried.contains_key(c));
                }
            }
        }
    }
    Reads { n, cfg, t, x, reports, source, entries: carried }
}

/// An entry says what the model's does, and the reports give it.
proof fn lemma_entry_stands<D: CandidateDecisions>(
    who: &D,
    reads: Reads,
    policy: Policy,
    rule: FastRule<'_>,
    decision: SyncDecision,
    c: CommandId,
)
    requires
        reads.ok(who),
        reads.x.s == stands_for(reads.n, reads.cfg, reads.x.r, decision),
        selects(who, policy, reads.reports, reads.entries, rule, decision.entries@, decision),
        reads.source == decision.source_ballot,
        reads.n.reads_fast_set(reads.cfg, rule, reads.x.r.source),
        decision.entries@.contains_key(c),
        reads.entries.contains_key(c) ==> decision.entries@[c] == reads.entries[c],
    ensures
        reads.n.selects(decision.entries@[c], (reads.x.s.entries)(reads.cmd(c))),
        reads.x.r.entry(reads.cfg, reads.cmd(c), (reads.x.s.entries)(reads.cmd(c))),
{
    let Reads { n, cfg, t, x, reports, source, entries } = reads;
    let k = reads.cmd(c);
    reads.lemma_entries(who, c);
    if entries.contains_key(c) {
        lemma_picked(cfg, x, k);
        reads.lemma_same(who, c);
    } else if let FastRule::Checked { at, board, kept } = rule {
        let checks = OrderCheck { n, cfg, t, x, reports, source, at, board };
        assert(checks.reads() == reads);
        assert(entries_of(board.candidates).contains_key(c));
        assert(board.candidates.contains_key(c));
        checks.lemma_candidate(who, c);
        assert(x.r.candidate(cfg, k, checks.voted_as(c)));
        checks.lemma_facts(who, c);
    }
}

/// Whatever the model's check never drops is in the selection.
proof fn lemma_left<D: CandidateDecisions>(
    who: &D,
    reads: Reads,
    policy: Policy,
    rule: FastRule<'_>,
    decision: SyncDecision,
) -> (excused: spec_fn(m::Cmd) -> bool)
    requires
        reads.ok(who),
        reads.x.s == stands_for(reads.n, reads.cfg, reads.x.r, decision),
        selects(who, policy, reads.reports, reads.entries, rule, decision.entries@, decision),
        reads.source == decision.source_ballot,
        rule.source() is Some,
        reads.n.reads_fast_set(reads.cfg, rule, reads.x.r.source),
    ensures
        reads.x.read(reads.cfg, reads.t, excused).left(),
{
    let Reads { n, cfg, t, x, reports, source, entries } = reads;
    let excused = match rule {
        FastRule::Checked { at, board, .. } => OrderCheck {
            n,
            cfg,
            t,
            x,
            reports,
            source,
            at,
            board,
        }.excused(),
        _ => nothing_excused(),
    };
    let twin = x.read(cfg, t, excused);
    assert forall|all: Set<m::Cmd>, k: m::Cmd| #[trigger]
        twin.never_drops(all) && #[trigger] all.contains(k) implies (twin.entries)(k) is Some by {
        assert((twin.alike)(k));
        let v = choose|v: m::Voter| #[trigger] x.r.voter(cfg, v);
        let r = choose|r: RecoveryReport| #[trigger]
            reports.contains(r) && (n.replica)(r.replica) == v;
        let i = choose|i: int| 0 <= i < reports.len() && reports[i] == r;
        reads.lemma_at_source(who, i);
        match rule {
            FastRule::Checked { at, board, kept } => {
                let checks = OrderCheck { n, cfg, t, x, reports, source, at, board };
                assert(checks.reads() == reads);
                checks.theorem_never_drops(who, all);
                checks.lemma_found(who, all, k);
                let c = choose|c: CommandId|
                    checks.named(all).contains(c) && k == #[trigger] (n.command)(c);
                assert(kept.contains(c));
                assert(entries_of(board.candidates).contains_key(c));
                assert(decision.entries@.contains_key(c));
            },
            FastRule::NoReport { at } => {
                assert(may_have_voted(at, source, r));
            },
            FastRule::NoSource => {},
        }
    }
    excused
}

/// What the code selects is what a step of the model may, but for one thing:
/// that all it has fits in one order (`in_line`), which is asked of it here.
///
/// It is so of a selection that turns no entry into a nothing. An entry that
/// no report has the payload of can become one (task-d121), and the model has
/// no payloads.
pub proof fn theorem_a_selection_is_a_step<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    decision: SyncDecision,
)
    requires
        n.asks(cfg, t, x, who, reports, decision.source_ballot),
        selects(who, policy, reports, carried, rule, decision.entries@, decision),
        rule.source() is Some,
        n.reads_fast_set(cfg, rule, x.r.source),
        has_no_gap(who, decision),
        exists|o: Seq<m::Item>| m::in_line(stands_for(n, cfg, x.r, decision), x.r.who, o),
    ensures
        ({
            let s = stands_for(n, cfg, x.r, decision);
            &&& n.selection(decision, s)
            &&& m::select(
                cfg,
                t,
                m::selected(cfg, t, x.b, x.r.q, x.r.source, s),
                x.b,
                x.r.q,
                x.r.source,
                s,
            )
        }),
{
    let source = decision.source_ballot;
    let entries = decision.entries@;
    let s = stands_for(n, cfg, x.r, decision);
    let x = Choice { s, ..x };
    let l = (cfg.leader)(x.b);
    assert(x.r == m::Reading {
        reports: t.b(x.b).report,
        q: x.r.q,
        source: x.r.source,
        who: t.v(l),
    });
    let reads = lemma_reads(n, cfg, t, x, who, policy, reports, carried, rule, decision);
    assert forall|c: CommandId| #[trigger] entries.contains_key(c) implies n.selects(
        entries[c],
        (s.entries)((n.command)(c)),
    ) && x.r.entry(cfg, (n.command)(c), (s.entries)((n.command)(c))) by {
        lemma_entry_stands(who, reads, policy, rule, decision, c);
    }
    assert forall|k: m::Cmd|
        x.r.entry(cfg, k, #[trigger] (s.entries)(k)) && ((s.entries)(k) is Some ==> exists|
            c: CommandId,
        | #[trigger]
            entries.contains_key(c) && (n.command)(c) == k) by {
        if x.r.carries(k) {
            let c = reads.lemma_carried_named(who, k);
            assert(entries.contains_key(c));
        } else if exists|c: CommandId| #[trigger] entries.contains_key(c) && (n.command)(c) == k {
            let c = choose|c: CommandId| #[trigger] entries.contains_key(c) && (n.command)(c) == k;
            assert(n.selects(entries[c], (s.entries)((n.command)(c))));
        }
    }
    assert(n.selection(decision, s));
    assert forall|k: m::Cmd| #[trigger] (s.again)(k) implies (s.entries)(k) is None && !x.r.who.has(
        k,
    ) by {
        let c = choose|c: CommandId| #[trigger]
            decision.reproposed@.contains(c) && (n.command)(c) == k;
        assert(!entries.contains_key(c) && says(who, c, Executed::No));
        assert(!x.r.who.has((n.command)(c)) || x.r.committed((n.command)(c)));
        reads.lemma_entries(who, c);
        if (s.entries)(k) is Some {
            let d = choose|d: CommandId| #[trigger] entries.contains_key(d) && (n.command)(d) == k;
            assert((n.command)(d) == (n.command)(c));
        }
    }
    assert forall|k: m::Cmd| #[trigger] (s.nothing)(k) implies (s.again)(k) by {
        let c = choose|c: CommandId| #[trigger]
            decision.nothing@.contains(c) && (n.command)(c) == k;
        assert(decision.reproposed@.contains(c));
    }
    assert forall|k: m::Cmd, j: m::Cmd|
        (#[trigger] (s.entries)(k)) is Some && #[trigger] (s.entries)(k)->Some_0.what.deps.contains(
            j,
        ) implies m::links(s, x.r.who, (s.entries)(k)->Some_0, j) by {
        let c = choose|c: CommandId| #[trigger] entries.contains_key(c) && (n.command)(c) == k;
        let d = choose|d: CommandId| #[trigger]
            entries[c].deps@.to_set().contains(d) && (n.command)(d) == j;
        assert(entries[c].deps@.contains(d));
        assert(denies(who, d) == !x.r.who.has((n.command)(d)));
        if entries.contains_key(d) {
            assert(n.selects(entries[d], (s.entries)((n.command)(d))));
        }
    }
    let excused = lemma_left(who, reads, policy, rule, decision);
    assert(board(cfg, t, x.r, s, excused).left());
}

/// `after` is `before`, but that some entries are at COMMIT, each of a command
/// that the candidate executed. The code compares the facts too (task-d151):
/// here nothing was decided above the ballot, and then they are the same.
pub open spec fn commits_what_ran(
    n: Names,
    r: m::Reading,
    before: SyncDecision,
    after: SyncDecision,
) -> bool {
    &&& after == SyncDecision { entries: after.entries, ..before }
    &&& after.entries@.dom() == before.entries@.dom()
    &&& forall|c: CommandId| #[trigger]
        after.entries@.contains_key(c) ==> after.entries@[c] == before.entries@[c]
            || after.entries@[c] == SyncEntry { phase: Phase::Commit, ..before.entries@[c] }
            && m::runs(r.who.exec, (n.command)(c))
}

/// `s` with what `after` commits.
pub open spec fn committed_in(n: Names, after: SyncDecision, s: m::Selection) -> m::Selection {
    m::Selection {
        entries: |k: m::Cmd|
            match (s.entries)(k) {
                Some(e) => Some(
                    m::Entry {
                        commit: e.commit || exists|c: CommandId| #[trigger]
                            after.entries@.contains_key(c) && (n.command)(c) == k
                                && after.entries@[c].phase == Phase::Commit,
                        ..e
                    },
                ),
                None => None,
            },
        ..s
    }
}

/// Before the candidate binds what it selected, it commits what it executed
/// ([`crate::Campaign::commit_executed`]): binding that is a step of the model
/// too.
pub proof fn theorem_what_ran_is_committed_in_a_step<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    decision: SyncDecision,
    after: SyncDecision,
)
    requires
        n.asks(cfg, t, x, who, reports, decision.source_ballot),
        selects(who, policy, reports, carried, rule, decision.entries@, decision),
        rule.source() is Some,
        n.reads_fast_set(cfg, rule, x.r.source),
        has_no_gap(who, decision),
        exists|o: Seq<m::Item>| m::in_line(stands_for(n, cfg, x.r, decision), x.r.who, o),
        commits_what_ran(n, x.r, decision, after),
    ensures
        ({
            let u = committed_in(n, after, stands_for(n, cfg, x.r, decision));
            &&& n.selection(after, u)
            &&& m::select(
                cfg,
                t,
                m::selected(cfg, t, x.b, x.r.q, x.r.source, u),
                x.b,
                x.r.q,
                x.r.source,
                u,
            )
        }),
{
    theorem_a_selection_is_a_step(n, cfg, t, x, who, policy, reports, carried, rule, decision);
    let s = stands_for(n, cfg, x.r, decision);
    let u = committed_in(n, after, s);
    let x = Choice { s, ..x };
    let l = (cfg.leader)(x.b);
    assert(x.r == m::Reading {
        reports: t.b(x.b).report,
        q: x.r.q,
        source: x.r.source,
        who: t.v(l),
    });
    assert(commits_ran(x.r, s, u)) by {
        assert forall|k: m::Cmd| #[trigger]
            (u.entries)(k) == (s.entries)(k) || (s.entries)(k) is Some && (u.entries)(k) == Some(
                m::Entry { commit: true, ..(s.entries)(k)->Some_0 },
            ) && x.r.ran(k, (u.entries)(k)->Some_0) by {
            if (s.entries)(k) is Some && (u.entries)(k) != (s.entries)(k) {
                let c = choose|c: CommandId| #[trigger]
                    after.entries@.contains_key(c) && (n.command)(c) == k && after.entries@[c].phase
                        == Phase::Commit;
                assert(decision.entries@.contains_key(c));
                assert(n.selects(decision.entries@[c], (s.entries)((n.command)(c))));
                assert(m::runs(x.r.who.exec, k));
                let what = (s.entries)(k)->Some_0.what;
                assert(x.r.entry(cfg, k, (s.entries)(k)));
                let v = choose|v: m::Voter| #[trigger]
                    x.r.accept_copy(v, k) && (x.r.of(v).what)(k) == what;
                let j = choose|j: int|
                    0 <= j < x.r.who.exec.len() && (#[trigger] x.r.who.exec[j]).cmd == k;
                let own = m::Item { cmd: k, what: x.r.who.exec[j].what };
                assert(x.r.who.exec[j] == own);
                assert(copied(x.r, v, m::Item { cmd: k, what }));
                lemma_one_vouched(cfg, t, x, own, m::Item { cmd: k, what });
            }
        }
    }
    theorem_what_ran_can_be_committed(cfg, t, x, u);
    assert forall|c: CommandId| #[trigger] after.entries@.contains_key(c) implies n.selects(
        after.entries@[c],
        (u.entries)((n.command)(c)),
    ) by {
        assert(decision.entries@.contains_key(c));
        assert(n.selects(decision.entries@[c], (s.entries)((n.command)(c))));
        if (u.entries)((n.command)(c)) != (s.entries)((n.command)(c)) {
            let d = choose|d: CommandId| #[trigger]
                after.entries@.contains_key(d) && (n.command)(d) == (n.command)(c)
                    && after.entries@[d].phase == Phase::Commit;
            assert(d == c);
        }
    }
    assert forall|k: m::Cmd| (#[trigger] (u.entries)(k)) is Some implies exists|c: CommandId|
     #[trigger]
        after.entries@.contains_key(c) && (n.command)(c) == k by {
        assert((s.entries)(k) is Some);
        let c = choose|c: CommandId| #[trigger]
            decision.entries@.contains_key(c) && (n.command)(c) == k;
        assert(after.entries@.contains_key(c));
    }
}

/// What was decided fast, a selection of reports that say what the model's do
/// keeps: Ring 1's theorem (`theorem_a_fast_decision_survives`) with nothing
/// left to ask of the history behind the reports, or of the order check.
pub proof fn theorem_a_selection_keeps_a_fast_decision<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    before: Entries,
    decision: SyncDecision,
    fast: FastDecision,
    what: m::What,
    path: int,
)
    requires
        n.asks(cfg, t, x, who, reports, decision.source_ballot),
        policy.slow_quorum(reporters(reports)),
        selects(who, policy, reports, carried, rule, before, decision),
        rule.source() is Some,
        n.reads_fast_set(cfg, rule, x.r.source),
        // The decision is one of the model's.
        fast.ballot.epoch == decision.source_ballot.epoch,
        n.is(fast.vote.deps, fast.vote.facts, what),
        fast.vote.facts != NOTHING_ADMISSION,
        t.chosen_fast(cfg, (n.ballot)(fast.ballot), (n.command)(fast.vote.command)),
        (t.b((n.ballot)(fast.ballot)).prop)((n.command)(fast.vote.command)) == Some(what),
        votes_on(cfg, t, (n.ballot)(fast.ballot), (n.command)(fast.vote.command), path),
        fast.vote.path == (n.path)(path),
        // Its voters are a fast quorum of its ballot, and reported.
        policy.slow_quorum(fast.voted),
        fast.ballot == decision.source_ballot ==> rule.source()->Some_0.fast_quorum(fast.voted),
        forall|v: ReplicaId| #[trigger]
            fast.voted.contains(v) ==> (cfg.fast)((n.ballot)(fast.ballot)).contains((n.replica)(v)),
        n.paid(cfg, t, reports, x.r, (n.ballot)(fast.ballot), fast.vote.command, fast.vote.facts),
    ensures
        !decision.nothing@.contains(fast.vote.command),
        decision.entries@.contains_key(fast.vote.command) ==> fast.carried_on().holds(
            decision.entries@[fast.vote.command].deps@,
            decision.entries@[fast.vote.command].admission,
        ),
        decision.entries@.contains_key(fast.vote.command) || fast.carried_on().executed_by(who)
            || some_waits_on(decision.entries@, true, fast.vote.command),
{
    let source = decision.source_ballot;
    theorem_a_fast_decision_is_recorded(n, cfg, t, x, who, reports, source, fast, what, path);
    theorem_a_fast_decision_is_in_order(
        n,
        cfg,
        t,
        x,
        who,
        policy,
        reports,
        carried,
        rule,
        before,
        decision,
        fast,
        what,
    );
    theorem_a_fast_decision_survives(
        who,
        policy,
        reports,
        carried,
        rule,
        before,
        decision,
        rule.source()->Some_0,
        fast,
    );
}

} // verus!
