//! Runs that take the steps: one decides, changes the leader and decides again,
//! so that the theorems are not about a system in which nothing can happen. The
//! others each reach a case that is easy to leave out.
use super::check::*;
use super::memory::*;
use super::model::*;
use super::reads::*;
use super::runs::*;
use super::stored::*;
use vstd::prelude::*;

verus! {

/// Three voters, each ballot led by the next, which decides fast with the one
/// after it.
pub open spec fn three() -> Config {
    Config {
        voters: set![0nat, 1, 2],
        leader: |b: Ballot| b % 3,
        fast: |b: Ballot| set![b % 3, (b + 1) % 3],
        window: 8,
    }
}

/// It is a configuration.
proof fn lemma_three()
    ensures
        three().valid(),
{
    let cfg = three();
    assert forall|b: Ballot| #[trigger]
        cfg.majority((cfg.fast)(b)) && (cfg.fast)(b).contains((cfg.leader)(b)) by {
        let (x, y) = (b % 3, (b + 1) % 3);
        assert(x != y);
        assert(set![x, y].len() == 2);
        assert(set![x, y].subset_of(cfg.voters));
    }
}

/// What command 1 is proposed as.
pub open spec fn first() -> What {
    What { deps: Set::empty(), facts: 7 }
}

/// What command 2 is proposed as.
pub open spec fn second() -> What {
    What { deps: set![1nat], facts: 8 }
}

/// A selection that has command 1 at ACCEPT, and nothing else.
pub open spec fn carries() -> Selection {
    Selection {
        entries: |c: Cmd|
            if c == 1 {
                Some(Entry { what: first(), commit: false })
            } else {
                None
            },
        again: |c: Cmd| false,
        nothing: |c: Cmd| false,
    }
}

/// Reports leave out nothing.
pub open spec fn all() -> spec_fn(Cmd) -> bool {
    |c: Cmd| false
}

/// Ballot 1 bound to it.
pub open spec fn selects_first(t: World) -> World {
    selected(three(), t, 1, set![1nat, 2], 0, carries())
}

/// Ballot 0 decides command 1 fast: voter 1 had it before the leader proposed
/// it. The leader executes it.
pub open spec fn before() -> World {
    let t = pre_accepted(init(three()), 1, 0, 1, first(), 0, true);
    let t = accepted(proposed(t, 0, 1, first()), 0, 0, 1);
    executed(learned(t, 0, 1), 0, 1)
}

/// The two others change the leader. None of them learned the decision.
pub open spec fn changed() -> World {
    let t = selects_first(reported(reported(before(), 1, 1, all()), 2, 1, all()));
    synchronized(
        three(),
        synchronized(three(), t, 1, 1, set![1nat], Seq::empty()),
        2,
        1,
        Set::empty(),
        Seq::empty(),
    )
}

/// Both the new leader and voter 2 take command 1 over, and it executes.
pub open spec fn carried() -> World {
    let t = taken_over(taken_over(changed(), 1, 1), 2, 1);
    executed(learned(t, 1, 1), 1, 1)
}

/// The new leader orders command 2 after it.
pub open spec fn finished() -> World {
    let t = proposed(carried(), 1, 2, second());
    let t = accepted(accepted(t, 1, 1, 2), 2, 1, 2);
    executed(learned(t, 1, 2), 1, 2)
}

/// A run and one step more is a run.
proof fn lemma_one_more(run: Seq<World>, u: World, k: Step) -> (more: Seq<World>)
    requires
        runs_from_start(three(), run),
        step(three(), run.last(), u, k),
    ensures
        runs_from_start(three(), more),
        more.last() == u,
{
    let more = run.push(u);
    assert forall|i: int| 0 <= i < more.len() - 1 implies #[trigger] moved(three(), more, i) by {
        if i < run.len() - 1 {
            assert(moved(three(), run, i));
            let k = choose|k: Step| #[trigger] step(three(), run[i], run[i + 1], k);
            assert(step(three(), more[i], more[i + 1], k));
        } else {
            assert(step(three(), more[i], more[i + 1], k));
        }
    }
    more
}

/// The old leader decides a command with the vote of one other voter, and it
/// alone learns that.
proof fn lemma_before() -> (run: Seq<World>)
    ensures
        runs_from_start(three(), run),
        run.last() == before(),
{
    let cfg = three();
    let t0 = init(cfg);
    let t1 = pre_accepted(t0, 1, 0, 1, first(), 0, true);
    let t2 = proposed(t1, 0, 1, first());
    let t3 = accepted(t2, 0, 0, 1);
    let t4 = learned(t3, 0, 1);
    lemma_three();
    let run = lemma_one_more(
        seq![t0],
        t1,
        Step::PreAccept { v: 1, b: 0, c: 1, what: first(), path: 0, voted: true },
    );
    let run = lemma_one_more(run, t2, Step::Propose { b: 0, c: 1, what: first() });
    let run = lemma_one_more(run, t3, Step::Accept { v: 0, b: 0, c: 1 });
    assert(t3.chosen_fast(cfg, 0, 1)) by {
        assert((t3.b(0).vote)(1, 1) == Some(first()));
        assert(t3.all_on(cfg, 0, 1, 0));
    }
    let run = lemma_one_more(run, t4, Step::Learn { v: 0, c: 1 });
    lemma_one_more(run, before(), Step::Execute { v: 0, c: 1 })
}

/// The two others change the leader.
proof fn lemma_changed() -> (run: Seq<World>)
    ensures
        runs_from_start(three(), run),
        run.last() == changed(),
{
    let cfg = three();
    let run = lemma_before();
    let t0 = before();
    let t1 = reported(t0, 1, 1, all());
    let t2 = reported(t1, 2, 1, all());
    let run = lemma_one_more(run, t1, Step::Promise { v: 1, b: 1, out: all() });
    let run = lemma_one_more(run, t2, Step::Promise { v: 2, b: 1, out: all() });
    let t3 = selects_first(t2);
    lemma_selects(t2);
    let run = lemma_one_more(
        run,
        t3,
        Step::Select { b: 1, q: set![1nat, 2], source: 0, s: carries() },
    );
    let t4 = synchronized(three(), t3, 1, 1, set![1nat], Seq::empty());
    lemma_anchored(t3);
    let run = lemma_one_more(
        run,
        t4,
        Step::Install { v: 1, b: 1, anchors: set![1nat], again: Seq::empty() },
    );
    lemma_one_more(
        run,
        changed(),
        Step::Install { v: 2, b: 1, anchors: Set::empty(), again: Seq::empty() },
    )
}

/// The new leader can propose after what it took over.
proof fn lemma_anchored(t: World)
    requires
        t == selects_first(reported(reported(before(), 1, 1, all()), 2, 1, all())),
    ensures
        anchored(t.v(1), t.b(1).selection(), Seq::empty(), set![1nat]),
{
    let (s, b) = (t.v(1), t.b(1).selection());
    assert forall|c: Cmd| #[trigger] known(s, b, Seq::empty(), c) implies exists|n: nat|
        behind(s, b, Seq::empty(), set![1nat], c, n) by {
        assert(behind(s, b, Seq::empty(), set![1nat], c, 0));
    }
}

/// It selects what they reported. Nothing is accepted there, but every voter
/// that can have voted, which is voter 1, voted for the command.
proof fn lemma_selects(t: World)
    requires
        t == reported(reported(before(), 1, 1, all()), 2, 1, all()),
    ensures
        select(three(), t, selects_first(t), 1, set![1nat, 2], 0, carries()),
{
    let cfg = three();
    let q = set![1nat, 2];
    let u = selects_first(t);
    let s = u.b(1);
    let r = Reading { reports: t.b(1).report, q, source: 0, who: t.v(1) };
    let one = Item { cmd: 1, what: first() };
    let o = seq![one];
    assert(q.subset_of(cfg.voters));
    assert(q.len() == 2);
    assert(cfg.voters.len() == 3);
    assert(r.is_source()) by {
        assert(r.q.contains(1nat) && r.of(1).sync == r.source);
        assert forall|w: Voter| #[trigger] r.q.contains(w) implies (r.reports)(w) is Some && r.of(
            w,
        ).sync <= r.source by {
            assert(w == 1 || w == 2);
        }
    }
    assert(r.held(1)) by {
        assert(q.contains(1nat) && !((r.of(1).ph)(1) is None));
    }
    assert forall|w: Voter, c: Cmd| q.contains(w) implies !(#[trigger] (r.of(w).ph)(c)).accepted()
        && (c != 1 ==> (r.of(w).ph)(c) is None) by {}
    assert(r.voted(cfg, 1, first())) by {
        assert(r.voter(cfg, 1));
        assert forall|w: Voter| #[trigger] r.voter(cfg, w) implies (r.of(w).vote)(1) && (r.of(
            w,
        ).what)(1) == first() by {
            assert(w == 1);
        }
    }
    assert forall|c: Cmd| r.entry(cfg, c, #[trigger] (s.entries)(c)) by {}
    let read = board(cfg, t, r, carries(), |c: Cmd| false);
    assert(read.left()) by {
        assert forall|c: Cmd| #[trigger] r.candidates(cfg, c) implies c == 1 by {
            let what = choose|what: What| #[trigger] r.candidate(cfg, c, what);
            assert(r.voter(cfg, 1));
        }
        assert forall|all: Set<Cmd>, c: Cmd| #[trigger]
            read.never_drops(all) && #[trigger] all.contains(c) implies (carries().entries)(
            c,
        ) is Some by {
            assert((read.alike)(c));
        }
    }
    assert(t.b(0).order.take(0) =~= Seq::empty());
    assert(in_line(carries(), r.who, o)) by {
        assert(o[0] == one);
        assert(o.contains(one));
    }
}

/// They decide the command again, and the new leader executes it.
proof fn lemma_carried() -> (run: Seq<World>)
    ensures
        runs_from_start(three(), run),
        run.last() == carried(),
{
    let run = lemma_changed();
    let t0 = changed();
    let t1 = taken_over(t0, 1, 1);
    let t2 = taken_over(t1, 2, 1);
    let t3 = learned(t2, 1, 1);
    let run = lemma_one_more(run, t1, Step::InstallEntry { v: 1, c: 1 });
    let run = lemma_one_more(run, t2, Step::InstallEntry { v: 2, c: 1 });
    assert((t2.b(1).acc)(1) =~= set![1nat, 2]);
    let run = lemma_one_more(run, t3, Step::Learn { v: 1, c: 1 });
    lemma_one_more(run, carried(), Step::Execute { v: 1, c: 1 })
}

/// The guards let the system do its work: in this run a command is decided
/// fast and executed by the leader of ballot 0 alone, with no acceptance but its
/// own. The two voters that did not learn it change the leader, carry it over
/// from one vote, and decide and execute a second command after it.
pub proof fn theorem_a_decision_outlives_its_leader() -> (run: Seq<World>)
    ensures
        runs_from_start(three(), run),
        !run.last().chosen_slow(three(), 0, 1),
        run.last().chosen(three(), 0, 1),
        run.last().chosen(three(), 1, 1),
        run.last().chosen(three(), 1, 2),
        run.last().v(0).exec =~= seq![Item { cmd: 1, what: first() }],
        run.last().v(1).exec =~= seq![
            Item { cmd: 1, what: first() },
            Item { cmd: 2, what: second() },
        ],
{
    let run = lemma_carried();
    let t0 = carried();
    let t1 = proposed(t0, 1, 2, second());
    let t2 = accepted(t1, 1, 1, 2);
    let t3 = accepted(t2, 2, 1, 2);
    let t4 = learned(t3, 1, 2);
    let run = lemma_one_more(run, t1, Step::Propose { b: 1, c: 2, what: second() });
    let run = lemma_one_more(run, t2, Step::Accept { v: 1, b: 1, c: 2 });
    let run = lemma_one_more(run, t3, Step::Accept { v: 2, b: 1, c: 2 });
    assert((t3.b(1).acc)(2) =~= set![1nat, 2]);
    let run = lemma_one_more(run, t4, Step::Learn { v: 1, c: 2 });
    assert(t4.v(1).exec[0].cmd == 1);
    assert(finished().chosen_fast(three(), 0, 1)) by {
        assert((finished().b(0).vote)(1, 1) == Some(first()));
        assert(finished().all_on(three(), 0, 1, 0));
    }
    assert((finished().b(1).acc)(1) =~= set![1nat, 2]);
    lemma_one_more(run, finished(), Step::Execute { v: 1, c: 2 })
}

// ---- A leader's vote ----
/// Voter `v` has both commands as the leader of ballot 0 proposes them, and
/// votes for them.
pub open spec fn votes_both(t: World, v: Voter) -> World {
    pre_accepted(pre_accepted(t, v, 0, 1, first(), 0, true), v, 0, 2, second(), 1, true)
}

/// Both of them proposed.
pub open spec fn proposes_both() -> World {
    proposed(proposed(init(three()), 0, 1, first()), 0, 2, second())
}

/// A command can be decided fast with nobody's acceptance: here the leader has
/// its proposal in its journal and cannot accept it, as it has yet to accept the
/// command before it.
pub proof fn theorem_a_leader_votes_before_it_accepts() -> (run: Seq<World>)
    ensures
        runs_from_start(three(), run),
        run.last().chosen(three(), 0, 2),
        (run.last().b(0).acc)(2) =~= Set::empty(),
        !run.last().v(0).settled(1),
{
    let cfg = three();
    let t0 = init(cfg);
    let t1 = proposed(t0, 0, 1, first());
    let t2 = proposes_both();
    let t3 = pre_accepted(t2, 0, 0, 1, first(), 0, true);
    let t4 = votes_both(t2, 0);
    let t5 = pre_accepted(t4, 1, 0, 1, first(), 0, true);
    let t6 = votes_both(t4, 1);
    lemma_three();
    let run = lemma_one_more(seq![t0], t1, Step::Propose { b: 0, c: 1, what: first() });
    let run = lemma_one_more(run, t2, Step::Propose { b: 0, c: 2, what: second() });
    let run = lemma_one_more(
        run,
        t3,
        Step::PreAccept { v: 0, b: 0, c: 1, what: first(), path: 0, voted: true },
    );
    let run = lemma_one_more(
        run,
        t4,
        Step::PreAccept { v: 0, b: 0, c: 2, what: second(), path: 1, voted: true },
    );
    let run = lemma_one_more(
        run,
        t5,
        Step::PreAccept { v: 1, b: 0, c: 1, what: first(), path: 0, voted: true },
    );
    let run = lemma_one_more(
        run,
        t6,
        Step::PreAccept { v: 1, b: 0, c: 2, what: second(), path: 1, voted: true },
    );
    assert(t6.chosen_fast(cfg, 0, 2)) by {
        assert((t6.b(0).vote)(1, 2) == Some(second()));
        assert(t6.all_on(cfg, 0, 2, 1));
    }
    run
}

// ---- What a candidate executed since ----
/// A selection that has command 1 at COMMIT, and nothing else.
pub open spec fn commits() -> Selection {
    Selection {
        entries: |c: Cmd|
            if c == 1 {
                Some(Entry { what: first(), commit: true })
            } else {
                None
            },
        ..carries()
    }
}

/// The candidate of ballot 1 executed command 1 after it cut its report, which
/// has the command as accepted. No other report has it.
pub open spec fn executed_since() -> World {
    let t = accepted(accepted(proposed(init(three()), 0, 1, first()), 0, 0, 1), 1, 0, 1);
    let t = executed(learned(reported(t, 1, 1, all()), 1, 1), 1, 1);
    reported(t, 2, 1, all())
}

/// So no report says that the command was decided, and the selection does: the
/// candidate executed it.
pub proof fn theorem_a_candidate_commits_what_it_executed() -> (run: Seq<World>)
    ensures
        runs_from_start(three(), run),
        forall|v: Voter| #[trigger]
            (run.last().b(1).report)(v) is Some ==> !(((run.last().b(1).report)(v)->Some_0.ph)(
                1,
            ) is Commit),
        (run.last().b(1).entries)(1) == Some(Entry { what: first(), commit: true }),
{
    let cfg = three();
    let t0 = init(cfg);
    let t1 = proposed(t0, 0, 1, first());
    let t2 = accepted(t1, 0, 0, 1);
    let t3 = accepted(t2, 1, 0, 1);
    let t4 = reported(t3, 1, 1, all());
    let t5 = learned(t4, 1, 1);
    let t6 = executed(t5, 1, 1);
    let t7 = executed_since();
    lemma_three();
    let run = lemma_one_more(seq![t0], t1, Step::Propose { b: 0, c: 1, what: first() });
    let run = lemma_one_more(run, t2, Step::Accept { v: 0, b: 0, c: 1 });
    let run = lemma_one_more(run, t3, Step::Accept { v: 1, b: 0, c: 1 });
    let run = lemma_one_more(run, t4, Step::Promise { v: 1, b: 1, out: all() });
    assert((t4.b(0).acc)(1) =~= set![0nat, 1]);
    let run = lemma_one_more(run, t5, Step::Learn { v: 1, c: 1 });
    let run = lemma_one_more(run, t6, Step::Execute { v: 1, c: 1 });
    let run = lemma_one_more(run, t7, Step::Promise { v: 2, b: 1, out: all() });
    let q = set![1nat, 2];
    let u = selected(cfg, t7, 1, q, 0, commits());
    lemma_selects_executed(t7, u);
    lemma_one_more(run, u, Step::Select { b: 1, q, source: 0, s: commits() })
}

/// The selection is one of what was reported.
proof fn lemma_selects_executed(t: World, u: World)
    requires
        t == executed_since(),
        u == selected(three(), t, 1, set![1nat, 2], 0, commits()),
    ensures
        select(three(), t, u, 1, set![1nat, 2], 0, commits()),
{
    let cfg = three();
    let q = set![1nat, 2];
    let s = u.b(1);
    let r = Reading { reports: t.b(1).report, q, source: 0, who: t.v(1) };
    let one = Item { cmd: 1, what: first() };
    let o = seq![one];
    assert(q.subset_of(cfg.voters));
    assert(q.len() == 2);
    assert(cfg.voters.len() == 3);
    assert(r.is_source()) by {
        assert(r.q.contains(1nat) && r.of(1).sync == r.source);
        assert forall|w: Voter| #[trigger] r.q.contains(w) implies (r.reports)(w) is Some && r.of(
            w,
        ).sync <= r.source by {
            assert(w == 1 || w == 2);
        }
    }
    assert(r.who.exec =~= o);
    assert(r.who.rows =~= o);
    assert(r.accept_copy(1, 1));
    assert(r.ran(1, Entry { what: first(), commit: true })) by {
        assert(r.who.exec[0] == one);
    }
    assert forall|w: Voter, c: Cmd| q.contains(w) implies !((#[trigger] (r.of(w).ph)(c)) is Commit)
        && !(r.of(w).vote)(c) && (c != 1 ==> (r.of(w).ph)(c) is None) by {
        assert(w == 1 || w == 2);
    }
    assert(r.voter(cfg, 1));
    assert forall|c: Cmd| r.entry(cfg, c, #[trigger] (s.entries)(c)) by {}
    let read = board(cfg, t, r, commits(), |c: Cmd| false);
    assert(read.left()) by {
        assert forall|all: Set<Cmd>, c: Cmd| #[trigger]
            read.never_drops(all) && #[trigger] all.contains(c) implies (commits().entries)(
            c,
        ) is Some by {
            assert((read.alike)(c));
            let what = choose|what: What| #[trigger] r.candidate(cfg, c, what);
        }
    }
    assert(in_line(commits(), r.who, o)) by {
        assert(o[0] == one);
        assert(o.contains(one));
    }
}

// ---- With journals ----
/// `s` once voter `v` took `k` in memory.
pub open spec fn takes(s: Stored, v: Voter, k: Step) -> Stored {
    Stored { queue: upd(s.queue, v, (s.queue)(v).push(k)), ..s }
}

/// `s` once the first step in the queue of `v`, `k`, is in its journal.
pub open spec fn writes(s: Stored, v: Voter, k: Step) -> Stored {
    Stored { w: after(three(), s.w, k), queue: upd(s.queue, v, (s.queue)(v).skip(1)) }
}

/// A run goes on with one move.
proof fn lemma_one_move(run: Seq<Stored>, r: Stored, m: Move) -> (more: Seq<Stored>)
    requires
        stored_run(three(), run),
        moves(three(), run.last(), r, m),
    ensures
        stored_run(three(), more),
        more.last() == r,
        more == run.push(r),
{
    let more = run.push(r);
    assert forall|i: int| 0 <= i < more.len() - 1 implies #[trigger] stored_moved(
        three(),
        more,
        i,
    ) by {
        if i < run.len() - 1 {
            assert(stored_moved(three(), run, i));
            let m = choose|m: Move| #[trigger] moves(three(), run[i], run[i + 1], m);
            assert(moves(three(), more[i], more[i + 1], m));
        } else {
            assert(moves(three(), more[i], more[i + 1], m));
        }
    }
    more
}

/// A read that the leader of ballot 0 answers at the `n`th state, when all say
/// that they follow it.
pub open spec fn reads_at(n: int) -> Read {
    Read { b: 0, asked: n, follow: three().voters, when: |v: Voter| n, served: n }
}

/// A crash does take back what a voter had executed: here the leader executed
/// its one command with nothing in its journal, and comes back without it. The
/// command stays decided. Before the crash the leader can answer a read, which
/// sees the command.
pub proof fn theorem_a_crash_loses_executions() -> (run: Seq<Stored>)
    ensures
        stored_run(three(), run),
        run.len() >= 2,
        run[run.len() - 2].memory(three(), 0).v(0).exec =~= seq![Item { cmd: 1, what: first() }],
        run.last().memory(three(), 0).v(0).exec =~= Seq::<Item>::empty(),
        run.last().w.chosen(three(), 0, 1),
        barrier(three(), run, reads_at(run.len() - 2)),
{
    reveal_with_fuel(ahead, 4);
    lemma_three();
    let cfg = three();
    let propose = Step::Propose { b: 0, c: 1, what: first() };
    let own = Step::Accept { v: 0, b: 0, c: 1 };
    let accept = Step::Accept { v: 1, b: 0, c: 1 };
    let also = Step::Accept { v: 2, b: 0, c: 1 };
    let learn = Step::Learn { v: 0, c: 1 };
    let execute = Step::Execute { v: 0, c: 1 };
    let s0 = start(cfg);
    let w0 = init(cfg);
    let none = Seq::<Step>::empty();
    // The proposal goes out before the journal has it.
    let s1 = takes(s0, 0, propose);
    let run = lemma_one_move(seq![s0], s1, Move::Take { k: propose });
    let w1 = proposed(w0, 0, 1, first());
    assert(seq![propose].remove(0) =~= none);
    assert((s1.queue)(0) =~= seq![propose]);
    let s2 = Stored { w: w1, queue: upd(s1.queue, 0, none) };
    let run = lemma_one_move(run, s2, Move::Send { v: 0, i: 0 });
    // The leader accepts it in memory, and the two others in their journals.
    let s3 = takes(s2, 0, own);
    let run = lemma_one_move(run, s3, Move::Take { k: own });
    let s4 = takes(s3, 1, accept);
    let run = lemma_one_move(run, s4, Move::Take { k: accept });
    let s5 = writes(s4, 1, accept);
    let run = lemma_one_move(run, s5, Move::Write { v: 1 });
    let s6 = takes(s5, 2, also);
    let run = lemma_one_move(run, s6, Move::Take { k: also });
    let s7 = writes(s6, 2, also);
    let run = lemma_one_move(run, s7, Move::Write { v: 2 });
    assert((s7.w.b(0).acc)(1) =~= set![1nat, 2]);
    // It learns and executes the command, with nothing in its journal.
    let q = seq![own];
    assert((s7.queue)(0) =~= q);
    assert(q.skip(1) =~= none);
    let s8 = takes(s7, 0, learn);
    let run = lemma_one_move(run, s8, Move::Take { k: learn });
    let q = seq![own, learn];
    assert((s8.queue)(0) =~= q);
    assert(q.skip(1) =~= seq![learn]);
    assert(seq![learn].skip(1) =~= none);
    let s9 = takes(s8, 0, execute);
    let run = lemma_one_move(run, s9, Move::Take { k: execute });
    let q = seq![own, learn, execute];
    assert((s9.queue)(0) =~= q);
    assert(q.skip(1) =~= seq![learn, execute]);
    assert(seq![learn, execute].skip(1) =~= seq![execute]);
    assert(seq![execute].skip(1) =~= none);
    let s10 = Stored { w: back(cfg, s9.w, 0), queue: upd(s9.queue, 0, none) };
    let all = lemma_one_move(run, s10, Move::Crash { v: 0 });
    let n = all.len() - 2;
    let r = reads_at(n);
    assert(barrier(cfg, all, r)) by {
        assert(all[n] == s9);
        assert(s9.memory(cfg, 0).v(0).exec[0].cmd == 1);
        assert forall|v: Voter| #[trigger] r.follow.contains(v) implies follows(
            cfg,
            all[n],
            v,
            0,
        ) by {
            assert((s9.queue)(1) =~= none);
            assert((s9.queue)(2) =~= none);
        }
    }
    all
}

} // verus!
