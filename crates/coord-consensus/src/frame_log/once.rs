//! No log holds a command twice, so none is decided twice, at two places.
use super::invariant::*;
use super::model::*;
use super::reads::*;
use super::takeover::*;
use vstd::prelude::*;

verus! {

pub open spec fn once(w: World) -> bool {
    &&& forall|b: Ballot| #[trigger] (w.b)(b).prop.no_duplicates()
    &&& forall|v: Voter| #[trigger] (w.v)(v).full().no_duplicates()
    &&& forall|b: Ballot, v: Voter|
        ((w.b)(b).report)(v) is Some ==> #[trigger] said(w, b, v).full().no_duplicates()
}

pub proof fn lemma_start_once(a: Log, b: Log)
    requires
        starts(a, b),
        b.no_duplicates(),
    ensures
        a.no_duplicates(),
{
    assert forall|i: int, j: int| 0 <= i < a.len() && 0 <= j < a.len() && i != j implies a[i]
        != a[j] by {
        assert(b[i] != b[j]);
    }
}

pub proof fn lemma_once(cfg: Config, w: World, w2: World)
    requires
        cfg.ok(),
        inv(cfg, w),
        once(w),
        step(cfg, w, w2),
    ensures
        once(w2),
{
    assert forall|v: Voter| #[trigger] (w2.v)(v).full().no_duplicates() by {
        let s = (w.v)(v);
        let t = (w2.v)(v);
        assert(s.full().no_duplicates());
        assert(starts(s.acc, s.full()));
        lemma_start_once(s.acc, s.full());
        if t.full() =~= s.full() || t.full() =~= s.acc {
        } else {
            lemma_full_once(cfg, w, w2, v);
        }
    }
    assert forall|b: Ballot| #[trigger] (w2.b)(b).prop.no_duplicates() by {
        assert((w.b)(b).prop.no_duplicates());
        if exists|q: Set<Voter>, top: Voter, log: Log| #[trigger] bind(cfg, w, b, q, top, log, w2) {
            let (q, top, log) = choose|q: Set<Voter>, top: Voter, log: Log| #[trigger]
                bind(cfg, w, b, q, top, log, w2);
            lemma_selected_once(cfg, w, b, q, top, log);
        }
    }
    assert forall|b: Ballot, v: Voter| ((w2.b)(b).report)(v) is Some implies #[trigger] said(
        w2,
        b,
        v,
    ).full().no_duplicates() by {
        if ((w.b)(b).report)(v) is Some {
            assert(said(w, b, v).full().no_duplicates());
        }
        assert((w.v)(v).full().no_duplicates());
        assert(said_ok(cfg, w, b, v));
    }
}

proof fn lemma_selected_once(cfg: Config, w: World, b: Ballot, q: Set<Voter>, top: Voter, log: Log)
    requires
        once(w),
        selects(cfg, w, b, q, top, log),
    ensures
        log.no_duplicates(),
{
    let r = said(w, b, top);
    assert(((w.b)(b).report)(top) is Some);
    assert(r.full().no_duplicates());
    assert(starts(r.acc, r.full()));
    lemma_start_once(r.acc, r.full());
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
        once(w),
        step(cfg, w, w2),
    ensures
        (w2.v)(v).full().no_duplicates(),
{
    let s = (w.v)(v);
    let t = (w2.v)(v);
    let full = s.full();
    assert(full.no_duplicates());
    assert(starts(s.acc, full));
    lemma_start_once(s.acc, full);
    if t.full() =~= full {
    } else if exists|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2) {
        let (b, c) = choose|b: Ballot, c: int| #[trigger] propose(cfg, w, b, c, w2);
        assert(ballot_ok(cfg, w, b));
        assert((w.b)(b).prop.no_duplicates());
        assert(t.full() =~= (w.b)(b).prop.push(c));
    } else if exists|u: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, u, b, j, w2) {
        let (u, b, j) = choose|u: Voter, b: Ballot, j: nat| #[trigger] accept(cfg, w, u, b, j, w2);
        let f = (w.b)(b).prop.take(j as int);
        assert((w.b)(b).prop.no_duplicates());
        lemma_take((w.b)(b).prop, j as int);
        lemma_start_once(f, (w.b)(b).prop);
        assert(t.full() =~= if starts(t.acc, full) {
            full
        } else {
            t.acc
        });
    } else if exists|u: Voter, b: Ballot, c: int| #[trigger] pre_accept(cfg, w, u, b, c, w2) {
        let (u, b, c) = choose|u: Voter, b: Ballot, c: int| #[trigger]
            pre_accept(cfg, w, u, b, c, w2);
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
        assert((w.b)(b).prop.no_duplicates());
        lemma_start_once((w.b)(b).sync->0, (w.b)(b).prop);
        assert(voter_ok(cfg, w, v));
        lemma_start_once(s.com, s.acc);
        assert(t.full() =~= t.acc);
    } else if exists|u: Voter, n: nat| #[trigger] restart(cfg, w, u, n, w2) {
        assert(voter_ok(cfg, w, v));
        assert(ballot_ok(cfg, w, s.label));
        if s.durable < s.acc.len() {
            assert(s.tail.len() == 0);
            lemma_take(s.acc, s.durable as int);
            lemma_start_once(s.acc.take(s.durable as int), s.acc);
            assert(t.full() =~= s.acc.take(s.durable as int));
        } else {
            assert(s.acc.take(s.durable as int) =~= s.acc);
        }
    }
}

proof fn lemma_known_once(cfg: Config, w: World, x: Log)
    requires
        cfg.ok(),
        inv(cfg, w),
        once(w),
        known(cfg, w, x),
    ensures
        x.no_duplicates(),
{
    let (b, g) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(x, g);
    lemma_decided(cfg, w, b, g);
    assert((w.b)(b).prop.no_duplicates());
    lemma_start_once(x, (w.b)(b).prop);
}

/// No command stands at two places of what is ever decided.
pub proof fn theorem_once(cfg: Config, h: Seq<World>, i: int, x: Log)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i < h.len(),
        known(cfg, h[i], x),
    ensures
        x.no_duplicates(),
{
    lemma_run_once(cfg, h, i);
    theorem_run(cfg, h, i);
    lemma_known_once(cfg, h[i], x);
}

proof fn lemma_run_once(cfg: Config, h: Seq<World>, i: int)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i < h.len(),
    ensures
        once(h[i]),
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
