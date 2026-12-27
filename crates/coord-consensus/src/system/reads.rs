//! Reads that go around the order, and what clients see (design Section 6.3).
//!
//! A leader answers a read from what it executed, without a command, once it
//! knows that no later ballot decided anything before the read came: a majority
//! still followed it after that ([`barrier`]). [`theorem_a_read_misses_nothing`]
//! says that the read sees whatever anyone had executed when it came, and
//! [`theorem_clients_see_one_history`] that commands and such reads together are
//! linearizable: each call that was answered is in one order of decided commands.
//! That order may have commands that `ops` doesn't mention.
//! [`theorem_a_history_of_every_call`] says that it has none, if `ops` has every
//! call.
use super::delay::*;
use super::evidence::*;
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::memory::*;
use super::model::*;
use super::select::*;
use super::stored::*;
use vstd::prelude::*;

verus! {

// ---- The barrier ----
/// A read that the leader of `b` answered.
pub ghost struct Read {
    pub b: Ballot,
    /// When it reached the leader.
    pub asked: int,
    /// Who then said that they still follow the leader, and when.
    pub follow: Set<Voter>,
    pub when: spec_fn(Voter) -> int,
    /// When the leader read its state for it.
    pub served: int,
}

impl Read {
    /// What the leader had executed when it read its state.
    pub open spec fn state(self, cfg: Config, run: Seq<Stored>) -> Seq<Item> {
        let l = (cfg.leader)(self.b);
        run[self.served].memory(cfg, l).v(l).exec
    }
}

/// `v` promised no ballot above `b`, as far as it knows itself.
pub open spec fn follows(cfg: Config, s: Stored, v: Voter, b: Ballot) -> bool {
    s.memory(cfg, v).v(v).prom == b
}

/// The rules that a leader answers a read by. It led when the read came. After
/// that a majority said that they promised no higher ballot. And it executed
/// what a proposal would have come after when the read came, so all that it had
/// proposed by then.
pub open spec fn barrier(cfg: Config, run: Seq<Stored>, r: Read) -> bool {
    let l = (cfg.leader)(r.b);
    let then = run[r.asked].memory(cfg, l).b(r.b);
    &&& 0 <= r.asked <= r.served < run.len()
    &&& then.led && follows(cfg, run[r.asked], l, r.b)
    &&& cfg.majority(r.follow)
    &&& forall|v: Voter| #[trigger]
        r.follow.contains(v) ==> r.asked <= (r.when)(v) <= r.served && follows(
            cfg,
            run[(r.when)(v)],
            v,
            r.b,
        )
    &&& forall|c: Cmd| #[trigger] then.tail.contains(c) ==> runs(r.state(cfg, run), c)
}

// ---- What the last proposal comes after ----
/// Whoever executed the last command of the ballot's order executed all that was
/// decided, if nothing was above it.
proof fn lemma_all_behind_the_tail(cfg: Config, t: World, b: Ballot, all: Seq<Item>, e: Seq<Item>)
    requires
        sound(cfg, t),
        t.b(b).led,
        !t.over(cfg, b),
        runs_decided(cfg, t, all),
        e.is_prefix_of(all),
        forall|c: Cmd| #[trigger] t.b(b).tail.contains(c) ==> runs(e, c),
    ensures
        e == all,
{
    let o = t.b(b).order;
    let n = all.len() as int;
    assert(ballot_ok(cfg, t, b));
    if e.len() < n {
        assert forall|k: int| 0 <= k < n implies by(cfg, t, b, #[trigger] all[k]) by {
            assert(t.decided(cfg, all[k]));
            let g = choose|g: Ballot| #[trigger] t.decided_at(cfg, g, all[k]);
            assert(t.chosen(cfg, g, all[k].cmd));
        }
        lemma_runs_in(cfg, t, all, b, n);
        let j = choose|j: int| 0 <= j < e.len() && (#[trigger] e[j]).cmd == o.last().cmd;
        assert(e[j] == all[j] && o.take(n)[j] == all[j]);
        assert(o[j].cmd != o[o.len() - 1].cmd);
    }
    assert(e =~= all);
}

// ---- Along a run ----
/// What was decided stays so in the memory of a voter.
proof fn lemma_ahead_decided(cfg: Config, t: World, q: Seq<Step>, v: Voter, e: Seq<Item>)
    requires
        sound(cfg, t),
        runnable(cfg, t, q),
        owned(cfg, v, q),
        runs_decided(cfg, t, e),
    ensures
        runs_decided(cfg, ahead(cfg, t, q), e),
    decreases q.len(),
{
    if q.len() > 0 {
        let k = redone(t, q[0]);
        let u = after(cfg, t, k);
        lemma_one_step(cfg, t, k, v);
        theorem_step_keeps(cfg, t, u, k);
        lemma_voters_accept(cfg, u);
        lemma_grows(cfg, t, u);
        lemma_ahead_decided(cfg, u, q.skip(1), v, e);
    }
}

/// A promise in the journal is not taken back.
proof fn lemma_promises_stay(cfg: Config, run: Seq<Stored>, i: int, j: int, v: Voter)
    requires
        stored_run(cfg, run),
        0 <= i <= j < run.len(),
    ensures
        run[i].w.v(v).prom <= run[j].w.v(v).prom,
    decreases j - i,
{
    if i < j {
        lemma_promises_stay(cfg, run, i, j - 1, v);
        lemma_stored(cfg, run, j - 1);
        lemma_stored(cfg, run, j);
        let (t, u) = (run[j - 1].w, run[j].w);
        if u != t {
            let k = choose|k: Step| #[trigger] step(cfg, t, u, k);
            theorem_step_keeps(cfg, t, u, k);
            assert(grows_voter(t, u, v));
        }
    }
}

/// When the read came, nothing was decided above the ballot, as the leader sees
/// it.
proof fn lemma_nothing_above(cfg: Config, run: Seq<Stored>, r: Read)
    requires
        stored_run(cfg, run),
        barrier(cfg, run, r),
    ensures
        !run[r.asked].memory(cfg, (cfg.leader)(r.b)).over(cfg, r.b),
{
    let l = (cfg.leader)(r.b);
    let s = run[r.asked];
    let m = s.memory(cfg, l);
    lemma_stored(cfg, run, r.asked);
    assert(queue_ok(cfg, s, l));
    lemma_ahead(cfg, s.w, (s.queue)(l), l);
    if m.over(cfg, r.b) {
        let (h, c) = choose|h: Ballot, c: Cmd| r.b < h && #[trigger] m.chosen(cfg, h, c);
        let q = lemma_chosen_by(cfg, m, h, c);
        let v = lemma_meet(cfg, q, r.follow);
        assert(!untouched(m, h, v, c));
        assert(acc_ok(cfg, m, h, c, v));
        assert(voter_ok(cfg, m, v));
        assert(h <= m.v(v).prom);
        let i = (r.when)(v);
        if v != l {
            assert(m.v(v) == s.w.v(v));
            lemma_promises_stay(cfg, run, r.asked, i, v);
            lemma_stored(cfg, run, i);
            assert(queue_ok(cfg, run[i], v));
            lemma_ahead(cfg, run[i].w, (run[i].queue)(v), v);
        }
    }
}

/// A read sees all that was decided, in any order that was executed, when it
/// reached the leader.
pub proof fn theorem_a_read_misses_nothing(
    cfg: Config,
    run: Seq<Stored>,
    r: Read,
    i: int,
    e: Seq<Item>,
)
    requires
        stored_run(cfg, run),
        barrier(cfg, run, r),
        0 <= i <= r.asked,
        runs_decided(cfg, run[i].w, e),
    ensures
        e.is_prefix_of(r.state(cfg, run)),
{
    let l = (cfg.leader)(r.b);
    let s = run[r.asked];
    let m = s.memory(cfg, l);
    let state = r.state(cfg, run);
    lemma_stored(cfg, run, r.asked);
    lemma_stored(cfg, run, r.served);
    lemma_stored_grows(cfg, run, i, r.asked, e);
    lemma_stored_grows(cfg, run, r.asked, r.served, e);
    lemma_memory_decided(cfg, run[r.served], l);
    if state.len() < e.len() {
        theorem_one_order(cfg, run[r.served].w, state, e);
        assert(queue_ok(cfg, s, l));
        lemma_ahead(cfg, s.w, (s.queue)(l), l);
        lemma_ahead_decided(cfg, s.w, (s.queue)(l), l, e);
        lemma_nothing_above(cfg, run, r);
        assert(ballot_ok(cfg, m, r.b));
        lemma_all_behind_the_tail(cfg, m, r.b, e, state);
    } else {
        theorem_one_order(cfg, run[r.served].w, e, state);
    }
}

// ---- What clients see ----
/// What a client asked for, when it did, and when it had the answer. One that
/// has none yet is `done` past the end of the run.
pub ghost enum Op {
    /// A command, answered once `by` had executed it.
    Command { c: Cmd, by: Voter, called: int, done: int },
    /// A read that went around the order.
    Read { r: Read, called: int, done: int },
}

impl Op {
    /// When it was asked for.
    pub open spec fn called(self) -> int {
        match self {
            Op::Command { called, .. } => called,
            Op::Read { called, .. } => called,
        }
    }

    /// When it was answered.
    pub open spec fn done(self) -> int {
        match self {
            Op::Command { done, .. } => done,
            Op::Read { done, .. } => done,
        }
    }

    /// What its answer rests on: what the voter that gave it had executed.
    pub open spec fn rests_on(self, cfg: Config, run: Seq<Stored>) -> Seq<Item> {
        match self {
            Op::Command { by, done, .. } => run[done].memory(cfg, by).v(by).exec,
            Op::Read { r, .. } => r.state(cfg, run),
        }
    }

    /// Nothing was decided of a command before a client asked for it, and its
    /// answer came after a voter executed it. A read's came by the barrier.
    pub open spec fn follows_the_rules(self, cfg: Config, run: Seq<Stored>) -> bool {
        &&& 0 <= self.called() <= self.done()
        &&& self.called() < run.len()
        &&& match self {
            Op::Command { c, by, called, done } => {
                &&& forall|x: Item| #[trigger] run[called].w.decided(cfg, x) ==> x.cmd != c
                &&& done < run.len() ==> runs(self.rests_on(cfg, run), c)
            },
            Op::Read { r, called, done } => {
                &&& done < run.len()
                &&& called <= r.asked && r.served <= done
                &&& barrier(cfg, run, r)
            },
        }
    }

    /// It has a place in the order `e`.
    pub open spec fn is_in(self, cfg: Config, run: Seq<Stored>, e: Seq<Item>) -> bool {
        match self {
            Op::Command { c, .. } => runs(e, c),
            Op::Read { .. } => self.rests_on(cfg, run).is_prefix_of(e),
        }
    }

    /// Its place there: a read is right after the last command that it sees.
    pub open spec fn place(self, cfg: Config, run: Seq<Stored>, e: Seq<Item>) -> int {
        match self {
            Op::Command { c, .. } => 2 * (choose|k: int|
                0 <= k < e.len() && (#[trigger] e[k]).cmd == c) + 1,
            Op::Read { .. } => 2 * (self.rests_on(cfg, run).len() as int),
        }
    }
}

/// `a` goes before `b` in the order `e` if `a` was answered before `b` was asked
/// for. Two reads may have one place: neither changes anything.
pub open spec fn in_real_time(cfg: Config, run: Seq<Stored>, e: Seq<Item>, a: Op, b: Op) -> bool {
    a.is_in(cfg, run, e) && b.is_in(cfg, run, e) && a.done() < b.called() ==> {
        ||| a.place(cfg, run, e) < b.place(cfg, run, e)
        ||| a is Read && b is Read && a.place(cfg, run, e) == b.place(cfg, run, e)
    }
}

/// An answer rests on commands that were decided when it was given.
proof fn lemma_answers_are_decided(cfg: Config, run: Seq<Stored>, a: Op)
    requires
        stored_run(cfg, run),
        a.follows_the_rules(cfg, run),
        a.done() < run.len(),
    ensures
        runs_decided(cfg, run[a.done()].w, a.rests_on(cfg, run)),
{
    let (at, v) = match a {
        Op::Command { by, done, .. } => (done, by),
        Op::Read { r, .. } => (r.served, (cfg.leader)(r.b)),
    };
    lemma_stored(cfg, run, at);
    lemma_memory_decided(cfg, run[at], v);
    lemma_stored_grows(cfg, run, at, a.done(), a.rests_on(cfg, run));
}

/// What was answered before another was asked for goes before it.
proof fn lemma_in_real_time(cfg: Config, run: Seq<Stored>, e: Seq<Item>, a: Op, b: Op)
    requires
        stored_run(cfg, run),
        a.follows_the_rules(cfg, run),
        b.follows_the_rules(cfg, run),
        runs_decided(cfg, run.last().w, e),
    ensures
        in_real_time(cfg, run, e, a, b),
{
    if a.is_in(cfg, run, e) && b.is_in(cfg, run, e) && a.done() < b.called() {
        let last = run.len() - 1;
        let seen = a.rests_on(cfg, run);
        lemma_answers_are_decided(cfg, run, a);
        lemma_stored_grows(cfg, run, a.done(), b.called(), seen);
        lemma_stored_grows(cfg, run, b.called(), last, seen);
        lemma_stored(cfg, run, last);
        // `b` is after all that `a` rests on.
        match b {
            Op::Command { c, called, .. } => {
                let k = choose|k: int| 0 <= k < e.len() && (#[trigger] e[k]).cmd == c;
                if k < seen.len() {
                    if e.len() <= seen.len() {
                        theorem_one_order(cfg, run[last].w, e, seen);
                    } else {
                        theorem_one_order(cfg, run[last].w, seen, e);
                    }
                    assert(run[called].w.decided(cfg, seen[k]));
                }
            },
            Op::Read { r, called, .. } => {
                lemma_stored_grows(cfg, run, a.done(), r.asked, seen);
                theorem_a_read_misses_nothing(cfg, run, r, a.done(), seen);
            },
        }
        // And `a` is not after that.
        if let Op::Command { c, .. } = a {
            let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).cmd == c;
            let k = choose|k: int| 0 <= k < e.len() && (#[trigger] e[k]).cmd == c;
            if e.len() <= seen.len() {
                theorem_one_order(cfg, run[last].w, e, seen);
            } else {
                theorem_one_order(cfg, run[last].w, seen, e);
                assert(e[i].cmd == e[k].cmd);
            }
        }
    }
}

/// Clients see one history, as if each of their commands and reads had taken
/// effect at one moment between the call and the answer: there is one order of
/// decided commands that has whatever was answered, each read right after the
/// commands that it saw, and in it nothing goes before what was answered before
/// it was asked for.
pub proof fn theorem_clients_see_one_history(cfg: Config, run: Seq<Stored>, ops: Seq<Op>) -> (e:
    Seq<Item>)
    requires
        stored_run(cfg, run),
        forall|i: int| 0 <= i < ops.len() ==> (#[trigger] ops[i]).follows_the_rules(cfg, run),
    ensures
        runs_decided(cfg, run.last().w, e),
        forall|i: int|
            0 <= i < ops.len() && (#[trigger] ops[i]).done() < run.len() ==> ops[i].is_in(
                cfg,
                run,
                e,
            ),
        forall|i: int, j: int|
            0 <= i < ops.len() && 0 <= j < ops.len() ==> #[trigger] in_real_time(
                cfg,
                run,
                e,
                ops[i],
                ops[j],
            ),
    decreases ops.len(),
{
    let last = run.len() - 1;
    let e = if ops.len() == 0 {
        Seq::empty()
    } else {
        let a = ops.last();
        let before = ops.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies (
        #[trigger] before[i]).follows_the_rules(cfg, run) by {
            assert(before[i] == ops[i]);
        }
        let e = theorem_clients_see_one_history(cfg, run, before);
        let seen = a.rests_on(cfg, run);
        assert(a == ops[ops.len() - 1]);
        if a.done() < run.len() {
            lemma_answers_are_decided(cfg, run, a);
            lemma_stored_grows(cfg, run, a.done(), last, seen);
            lemma_stored(cfg, run, last);
            if e.len() < seen.len() {
                theorem_one_order(cfg, run[last].w, e, seen);
                assert forall|i: int|
                    0 <= i < ops.len() && (#[trigger] ops[i]).done()
                        < run.len() implies ops[i].is_in(cfg, run, seen) by {
                    if i < before.len() {
                        assert(before[i] == ops[i]);
                        if let Op::Command { c, .. } = ops[i] {
                            lemma_runs_prefix(e, seen, c);
                        }
                    }
                }
                seen
            } else {
                theorem_one_order(cfg, run[last].w, seen, e);
                assert forall|i: int|
                    0 <= i < ops.len() && (#[trigger] ops[i]).done()
                        < run.len() implies ops[i].is_in(cfg, run, e) by {
                    if i < before.len() {
                        assert(before[i] == ops[i]);
                    } else if let Op::Command { c, .. } = a {
                        lemma_runs_prefix(seen, e, c);
                    }
                }
                e
            }
        } else {
            assert forall|i: int|
                0 <= i < ops.len() && (#[trigger] ops[i]).done() < run.len() implies ops[i].is_in(
                cfg,
                run,
                e,
            ) by {
                assert(before[i] == ops[i]);
            }
            e
        }
    };
    assert forall|i: int, j: int|
        0 <= i < ops.len() && 0 <= j < ops.len() implies #[trigger] in_real_time(
        cfg,
        run,
        e,
        ops[i],
        ops[j],
    ) by {
        lemma_in_real_time(cfg, run, e, ops[i], ops[j]);
    }
    e
}

/// Some client asked for the command so.
pub open spec fn asks_for(a: Op, c: Cmd) -> bool {
    match a {
        Op::Command { c: d, .. } => d == c,
        Op::Read { .. } => false,
    }
}

/// Some call of `ops` did.
pub open spec fn asked_for(ops: Seq<Op>, c: Cmd) -> bool {
    exists|i: int| 0 <= i < ops.len() && asks_for(#[trigger] ops[i], c)
}

/// `ops` has all that clients asked for: each command that was decided is there,
/// answered or not, and no command is there twice.
pub open spec fn has_every_call(cfg: Config, run: Seq<Stored>, ops: Seq<Op>) -> bool {
    &&& forall|x: Item| #[trigger] run.last().w.decided(cfg, x) ==> asked_for(ops, x.cmd)
    &&& forall|i: int, j: int, c: Cmd|
        0 <= i < ops.len() && 0 <= j < ops.len() && #[trigger] asks_for(ops[i], c)
            && #[trigger] asks_for(ops[j], c) ==> i == j
}

/// So that history has nothing that no client asked for, if `ops` leaves out no
/// call: each command of the order is one call's, and it has no effect but once.
/// The calls that it has without an answer are commands that were decided all the
/// same. Of a call in `ops` that is not there, no client got an answer.
pub proof fn theorem_a_history_of_every_call(cfg: Config, run: Seq<Stored>, ops: Seq<Op>) -> (e:
    Seq<Item>)
    requires
        stored_run(cfg, run),
        forall|i: int| 0 <= i < ops.len() ==> (#[trigger] ops[i]).follows_the_rules(cfg, run),
        has_every_call(cfg, run, ops),
    ensures
        runs_decided(cfg, run.last().w, e),
        forall|k: int| 0 <= k < e.len() ==> asked_for(ops, (#[trigger] e[k]).cmd),
        forall|k: int, m: int, i: int|
            0 <= k < e.len() && 0 <= m < e.len() && 0 <= i < ops.len() && #[trigger] asks_for(
                ops[i],
                e[k].cmd,
            ) && #[trigger] asks_for(ops[i], e[m].cmd) ==> k == m,
        forall|i: int|
            0 <= i < ops.len() && !(#[trigger] ops[i]).is_in(cfg, run, e) ==> ops[i].done()
                >= run.len(),
        forall|i: int, j: int|
            0 <= i < ops.len() && 0 <= j < ops.len() ==> #[trigger] in_real_time(
                cfg,
                run,
                e,
                ops[i],
                ops[j],
            ),
{
    let e = theorem_clients_see_one_history(cfg, run, ops);
    assert forall|k: int| 0 <= k < e.len() implies asked_for(ops, (#[trigger] e[k]).cmd) by {
        assert(run.last().w.decided(cfg, e[k]));
    }
    assert forall|k: int, m: int, i: int|
        0 <= k < e.len() && 0 <= m < e.len() && 0 <= i < ops.len() && #[trigger] asks_for(
            ops[i],
            e[k].cmd,
        ) && #[trigger] asks_for(ops[i], e[m].cmd) implies k == m by {
        assert(e[k].cmd == e[m].cmd);
        assert(distinct(e));
    }
    e
}

} // verus!
