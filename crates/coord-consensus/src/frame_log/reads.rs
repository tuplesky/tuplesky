//! What a client sees over time: what was decided stays, and a read misses
//! nothing that was executed before it came.
use super::invariant::*;
use super::keeps::*;
use super::model::*;
use super::takeover::*;
use vstd::prelude::*;

verus! {

/// Along a run, promises only rise and what was known stays known.
pub proof fn lemma_along(cfg: Config, h: Seq<World>, i: int, j: int)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i <= j < h.len(),
    ensures
        forall|v: Voter| (#[trigger] (h[i].v)(v)).prom <= (h[j].v)(v).prom,
        forall|x: Log| #[trigger] known(cfg, h[i], x) ==> known(cfg, h[j], x),
    decreases j - i,
{
    if i < j {
        lemma_along(cfg, h, i, j - 1);
        theorem_run(cfg, h, j - 1);
        assert(step(cfg, h[j - 1], h[j - 1 + 1]));
        lemma_step(cfg, h[j - 1], h[j]);
        assert forall|x: Log| #[trigger] known(cfg, h[i], x) implies known(cfg, h[j], x) by {
            lemma_known(cfg, h[j - 1], h[j], x);
        }
        assert forall|v: Voter| (#[trigger] (h[i].v)(v)).prom <= (h[j].v)(v).prom by {
            assert((h[j - 1].v)(v).prom <= (h[j].v)(v).prom);
        }
    }
}

/// Two known logs are one log.
pub proof fn lemma_known_agree(cfg: Config, w: World, x: Log, y: Log)
    requires
        cfg.ok(),
        inv(cfg, w),
        known(cfg, w, x),
        known(cfg, w, y),
    ensures
        agree(x, y),
{
    let (a, g) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(x, g);
    let (b, h) = choose|b: Ballot, g: Log| #[trigger] decided(cfg, w, b, g) && starts(y, g);
    if a <= b {
        theorem_one_log(cfg, w, a, g, b, h);
    } else {
        theorem_one_log(cfg, w, b, h, a, g);
    }
    lemma_agree(x, y, longer(g, h));
}

/// All that any two voters execute, at any two times of a run, is one order.
pub proof fn theorem_one_order_ever(cfg: Config, h: Seq<World>, i: int, u: Voter, j: int, v: Voter)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i <= j < h.len(),
    ensures
        agree((h[i].v)(u).com, (h[j].v)(v).com),
{
    let x = (h[i].v)(u).com;
    let y = (h[j].v)(v).com;
    theorem_run(cfg, h, i);
    theorem_run(cfg, h, j);
    assert(voter_ok(cfg, h[i], u) && voter_ok(cfg, h[j], v));
    if x.len() == 0 {
        assert(starts(x, y));
    } else if y.len() == 0 {
        assert(starts(y, x));
    } else {
        lemma_along(cfg, h, i, j);
        lemma_known_agree(cfg, h[j], x, y);
    }
}

/// Rule 12. A read comes to a ballot's leader at `i` and notes where the
/// leader's log ends. A majority says after that, each at its own time, that it
/// promised no higher ballot. Once some voter executed that far, at `j`, what it
/// executed starts with all that was decided by the time the read came, whoever
/// counted the votes: a voter, or a collector that answered a client. So it does
/// with all that anyone had executed by then, though every voter that did may
/// have restarted since and forgotten it.
pub proof fn theorem_read(
    cfg: Config,
    h: Seq<World>,
    b: Ballot,
    q: Set<Voter>,
    when: spec_fn(Voter) -> int,
    i: int,
    j: int,
    v: Voter,
)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i <= j < h.len(),
        (h[i].b)(b).sync is Some,
        cfg.majority(q),
        forall|m: Voter| #[trigger]
            q.contains(m) ==> i <= when(m) <= j && (h[when(m)].v)(m).prom <= b,
        (h[i].b)(b).prop.len() <= (h[j].v)(v).com.len(),
    ensures
        forall|k: int, x: Log|
            0 <= k <= i && #[trigger] known(cfg, h[k], x) ==> starts(x, (h[j].v)(v).com),
        forall|k: int, u: Voter|
            0 <= k <= i ==> starts((#[trigger] (h[k].v)(u)).com, (h[j].v)(v).com),
{
    let w = h[i];
    let y = (h[j].v)(v).com;
    theorem_run(cfg, h, i);
    theorem_run(cfg, h, j);
    assert(voter_ok(cfg, h[j], v));
    if over(cfg, w, b) {
        // Then a majority had promised more when the read came.
        let c = choose|c: Ballot| c > b && #[trigger] settled(cfg, w, c);
        let s = choose|s: Set<Voter>| #[trigger]
            cfg.majority(s) && forall|m: Voter| #[trigger] s.contains(m) ==> ((w.b)(c).inst)(m);
        let m = lemma_meet(cfg, q, s);
        assert(votes_ok(cfg, w, c, m));
        assert(voter_ok(cfg, w, m));
        lemma_along(cfg, h, i, when(m));
        assert((h[i].v)(m).prom <= (h[when(m)].v)(m).prom);
        assert(false);
    }
    assert forall|k: int, x: Log| 0 <= k <= i && #[trigger] known(cfg, h[k], x) implies starts(
        x,
        y,
    ) by {
        if x.len() > 0 {
            // Votes stay, so what was decided then still is.
            lemma_along(cfg, h, k, i);
            lemma_along(cfg, h, i, j);
            lemma_place(cfg, w, b, x);
            lemma_known_agree(cfg, h[j], x, y);
            if starts(y, x) {
                lemma_same(y, x);
            }
        }
    }
    assert forall|k: int, u: Voter| 0 <= k <= i implies starts((#[trigger] (h[k].v)(u)).com, y) by {
        theorem_run(cfg, h, k);
        assert(voter_ok(cfg, h[k], u));
        let x = (h[k].v)(u).com;
        if x.len() > 0 {
            assert(known(cfg, h[k], x));
        }
    }
}

} // verus!
