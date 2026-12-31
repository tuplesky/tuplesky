//! What every log keeps as it grows. It holds no command twice, under the same
//! admission facts or others, so none is decided twice, at two places. And it has
//! nothing after its configuration's end, so nothing is ever decided after that,
//! and whoever executes that far has executed all.
use super::invariant::*;
use super::model::*;
use super::reads::*;
use super::takeover::*;
use vstd::prelude::*;

verus! {

/// No two places of the log hold one command.
pub open spec fn single(cfg: Config, log: Log) -> bool {
    forall|i: int, j: int|
        0 <= i < j < log.len() ==> (cfg.id)(#[trigger] log[i]) != (cfg.id)(#[trigger] log[j])
}

/// Only its last place can hold the configuration's end.
pub open spec fn end_is_last(cfg: Config, log: Log) -> bool {
    forall|i: int| 0 <= i < log.len() - 1 ==> !(cfg.ends)(#[trigger] log[i])
}

pub open spec fn sound(cfg: Config, log: Log) -> bool {
    single(cfg, log) && end_is_last(cfg, log)
}

pub open spec fn once(cfg: Config, w: World) -> bool {
    &&& forall|b: Ballot| sound(cfg, #[trigger] (w.b)(b).prop)
    &&& forall|v: Voter| sound(cfg, #[trigger] (w.v)(v).full())
    &&& forall|b: Ballot, v: Voter|
        ((w.b)(b).report)(v) is Some ==> sound(cfg, #[trigger] said(w, b, v).full())
}

pub proof fn lemma_start_once(cfg: Config, a: Log, b: Log)
    requires
        starts(a, b),
        sound(cfg, b),
    ensures
        sound(cfg, a),
{
    assert forall|i: int, j: int| 0 <= i < j < a.len() implies (cfg.id)(#[trigger] a[i]) != (
    cfg.id)(#[trigger] a[j]) by {
        assert(a[i] == b[i] && a[j] == b[j]);
    }
    assert forall|i: int| 0 <= i < a.len() - 1 implies !(cfg.ends)(#[trigger] a[i]) by {
        assert(a[i] == b[i]);
    }
}

/// A command goes at the end of a log that does not have it, and has not ended.
proof fn lemma_push_once(cfg: Config, a: Log, c: int)
    requires
        sound(cfg, a),
        !cfg.has(a, c),
        !cfg.ended(a),
    ensures
        sound(cfg, a.push(c)),
{
    let g = a.push(c);
    assert forall|i: int, j: int| 0 <= i < j < g.len() implies (cfg.id)(#[trigger] g[i]) != (
    cfg.id)(#[trigger] g[j]) by {
        assert(g[i] == a[i]);
        if j < a.len() {
            assert(g[j] == a[j]);
        }
    }
    assert forall|i: int| 0 <= i < g.len() - 1 implies !(cfg.ends)(#[trigger] g[i]) by {
        assert(g[i] == a[i]);
    }
}

pub proof fn lemma_once(cfg: Config, w: World, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        once(cfg, w),
        step(cfg, w, w2),
    ensures
        once(cfg, w2),
{
    assert forall|v: Voter| sound(cfg, #[trigger] (w2.v)(v).full()) by {
        let s = (w.v)(v);
        let t = (w2.v)(v);
        assert(sound(cfg, s.full()));
        assert(starts(s.acc, s.full()));
        lemma_start_once(cfg, s.acc, s.full());
        if t.full() =~= s.full() || t.full() =~= s.acc {
        } else {
            lemma_full_once(cfg, w, w2, v);
        }
    }
    assert forall|b: Ballot| sound(cfg, #[trigger] (w2.b)(b).prop) by {
        assert(sound(cfg, (w.b)(b).prop));
        if exists|q: Set<Voter>, top: Voter, log: Log| #[trigger] bind(cfg, w, b, q, top, log, w2) {
            let (q, top, log) = choose|q: Set<Voter>, top: Voter, log: Log| #[trigger]
                bind(cfg, w, b, q, top, log, w2);
            lemma_selected_once(cfg, w, b, q, top, log);
        }
    }
    assert forall|b: Ballot, v: Voter| ((w2.b)(b).report)(v) is Some implies sound(
        cfg,
        #[trigger] said(w2, b, v).full(),
    ) by {
        if ((w.b)(b).report)(v) is Some {
            assert(sound(cfg, said(w, b, v).full()));
        }
        assert(sound(cfg, (w.v)(v).full()));
        assert(said_ok(cfg, w, b, v));
    }
}

proof fn lemma_selected_once(cfg: Config, w: World, b: Ballot, q: Set<Voter>, top: Voter, log: Log)
    requires
        once(cfg, w),
        selects(cfg, w, b, q, top, log),
    ensures
        sound(cfg, log),
{
    let r = said(w, b, top);
    assert(((w.b)(b).report)(top) is Some);
    assert(sound(cfg, r.full()));
    assert(starts(r.acc, r.full()));
    lemma_start_once(cfg, r.acc, r.full());
    if exists|m: Voter| goes_on(cfg, w, b, q, r.label, r.acc, m) {
        let m = choose|m: Voter| #[trigger]
            goes_on(cfg, w, b, q, r.label, r.acc, m) && log == said(w, b, m).full();
        assert(((w.b)(b).report)(m) is Some);
    }
}

/// The steps that give a voter a log it did not hold.
proof fn lemma_full_once(cfg: Config, w: World, w2: World, v: Voter)
    requires
        cfg.ok(),
        inv(cfg, w),
        once(cfg, w),
        step(cfg, w, w2),
    ensures
        sound(cfg, (w2.v)(v).full()),
{
    let s = (w.v)(v);
    let t = (w2.v)(v);
    let full = s.full();
    assert(sound(cfg, full));
    assert(starts(s.acc, full));
    lemma_start_once(cfg, s.acc, full);
    if t.full() =~= full {
    } else if exists|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2) {
        let (b, c) = choose|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2);
        assert(ballot_ok(cfg, w, b));
        assert(sound(cfg, (w.b)(b).prop));
        lemma_push_once(cfg, (w.b)(b).prop, c);
        assert(t.full() =~= (w.b)(b).prop.push(c));
    } else if exists|u: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, u, b, j, w2) {
        let (u, b, j) = choose|u: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, u, b, j, w2);
        let f = (w.b)(b).prop.take(j as int);
        assert(sound(cfg, (w.b)(b).prop));
        lemma_take((w.b)(b).prop, j as int);
        lemma_start_once(cfg, f, (w.b)(b).prop);
        assert(t.full() =~= if starts(t.acc, full) {
            full
        } else {
            t.acc
        });
    } else if exists|u: Voter, b: Ballot, c: int| #[trigger] pre_accept(cfg, w, u, b, c, w2) {
        let (u, b, c) = choose|u: Voter, b: Ballot, c: int| #[trigger]
            pre_accept(cfg, w, u, b, c, w2);
        lemma_push_once(cfg, full, c);
        assert(t.full() =~= full.push(c));
    } else if exists|u: Voter, g: Log| #[trigger] learn(cfg, w, u, g, w2) {
        let (u, g) = choose|u: Voter, g: Log| #[trigger] learn(cfg, w, u, g, w2);
        lemma_known_once(cfg, w, g);
        assert(t.full() =~= if starts(g, full) {
            full
        } else {
            g
        });
    } else if exists|b: Ballot, q: Set<Voter>, top: Voter, log: Log| #[trigger]
        bind(cfg, w, b, q, top, log, w2) {
        let (b, q, top, log) = choose|b: Ballot, q: Set<Voter>, top: Voter, log: Log| #[trigger]
            bind(cfg, w, b, q, top, log, w2);
        lemma_selected_once(cfg, w, b, q, top, log);
        assert(t.full() =~= log);
    } else if exists|u: Voter, b: Ballot| #[trigger] install(cfg, w, u, b, w2) {
        let (u, b) = choose|u: Voter, b: Ballot| #[trigger] install(cfg, w, u, b, w2);
        assert(ballot_ok(cfg, w, b));
        assert(sound(cfg, (w.b)(b).prop));
        lemma_start_once(cfg, (w.b)(b).sync->0, (w.b)(b).prop);
        assert(voter_ok(cfg, w, v));
        lemma_start_once(cfg, s.com, s.acc);
        assert(t.full() =~= t.acc);
    } else if exists|u: Voter, n: nat| #[trigger] restart(cfg, w, u, n, w2) {
        assert(voter_ok(cfg, w, v));
        assert(ballot_ok(cfg, w, s.label));
        if s.durable < s.acc.len() {
            assert(s.tail.len() == 0);
            assert(starts(t.acc, s.acc));
            lemma_start_once(cfg, t.acc, s.acc);
            assert(t.full() =~= t.acc);
        } else {
            assert(s.acc.take(s.durable as int) =~= s.acc);
        }
    }
}

proof fn lemma_known_once(cfg: Config, w: World, x: Log)
    requires
        cfg.ok(),
        inv(cfg, w),
        once(cfg, w),
        known(cfg, w, x),
    ensures
        sound(cfg, x),
{
    let (b, g) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(x, g);
    lemma_decided(cfg, w, b, g);
    assert(sound(cfg, (w.b)(b).prop));
    lemma_start_once(cfg, x, (w.b)(b).prop);
}

/// No command stands at two places of what is ever decided.
pub proof fn theorem_once(cfg: Config, h: Seq<World>, i: int, x: Log)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i < h.len(),
        known(cfg, h[i], x),
    ensures
        single(cfg, x),
{
    lemma_run_once(cfg, h, i);
    theorem_run(cfg, h, i);
    lemma_known_once(cfg, h[i], x);
}

/// A log that has the start `x`, which has come to the end, is no longer than that.
proof fn lemma_end_is_whole(cfg: Config, x: Log, log: Log)
    requires
        end_is_last(cfg, log),
        starts(x, log),
        cfg.ended(x),
    ensures
        x == log,
{
    assert(log[x.len() - 1] == x.last());
    assert(x =~= log);
}

/// Rule 13. Once a configuration's end is decided, all that is ever decided is a
/// start of the log that it ends, before that and after. So voters that executed the
/// end executed one log, and hold one state.
pub proof fn theorem_end(cfg: Config, h: Seq<World>, i: int, x: Log, j: int, y: Log)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i < h.len(),
        0 <= j < h.len(),
        known(cfg, h[i], x),
        cfg.ended(x),
        known(cfg, h[j], y),
    ensures
        starts(y, x),
{
    let k = if i <= j {
        j
    } else {
        i
    };
    lemma_along(cfg, h, i, k);
    lemma_along(cfg, h, j, k);
    theorem_run(cfg, h, k);
    lemma_run_once(cfg, h, k);
    lemma_known_agree(cfg, h[k], x, y);
    lemma_known_once(cfg, h[k], y);
    if starts(x, y) {
        lemma_end_is_whole(cfg, x, y);
    }
}

/// Rule 13, for reads. A leader whose log has not ended when a read comes, and that a
/// majority confirms afterwards, misses no write of the next configuration: that one
/// starts once the end is decided, and it was not.
pub proof fn theorem_read_before_the_end(
    cfg: Config,
    h: Seq<World>,
    b: Ballot,
    q: Set<Voter>,
    when: spec_fn(Voter) -> int,
    i: int,
    j: int,
    k: int,
    x: Log,
)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= k <= i <= j < h.len(),
        (h[i].b)(b).sync is Some,
        confirmed(cfg, h, b, q, when, i, j),
        !cfg.ended((h[i].b)(b).prop),
        known(cfg, h[k], x),
    ensures
        !cfg.ended(x),
{
    if cfg.ended(x) {
        theorem_run(cfg, h, i);
        lemma_run_once(cfg, h, i);
        lemma_not_over(cfg, h, b, q, when, i, j);
        lemma_along(cfg, h, k, i);
        assert(known(cfg, h[i], x));
        lemma_place(cfg, h[i], b, x);
        lemma_end_is_whole(cfg, x, (h[i].b)(b).prop);
    }
}

proof fn lemma_run_once(cfg: Config, h: Seq<World>, i: int)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i < h.len(),
    ensures
        once(cfg, h[i]),
    decreases i,
{
    if i > 0 {
        lemma_run_once(cfg, h, i - 1);
        theorem_run(cfg, h, i - 1);
        assert(step(cfg, h[i - 1], h[i - 1 + 1]));
        lemma_once(cfg, h[i - 1], h[i]);
    }
}

} // verus!
