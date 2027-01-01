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

/// The voters `q` confirm a read that came at `i`: they are a majority, and each
/// says after that, at its own time, that it promised nothing above the ballot.
pub open spec fn confirmed(
    cfg: Config,
    h: Seq<World>,
    b: Ballot,
    q: Set<Voter>,
    when: spec_fn(Voter) -> int,
    i: int,
    j: int,
) -> bool {
    &&& cfg.majority(q)
    &&& forall|m: Voter| #[trigger]
        q.contains(m) ==> i <= when(m) <= j && (h[when(m)].v)(m).prom <= b
}

/// The voter executed as far at `j` as the ballot's leader's log went at `i`.
pub open spec fn far_enough(h: Seq<World>, b: Ballot, i: int, j: int, v: Voter) -> bool {
    (h[i].b)(b).prop.len() <= (h[j].v)(v).com.len()
}

/// What a confirmation says. Apart, so that a proof without it fails here.
proof fn lemma_confirms(
    cfg: Config,
    h: Seq<World>,
    b: Ballot,
    q: Set<Voter>,
    when: spec_fn(Voter) -> int,
    i: int,
    j: int,
    m: Voter,
)
    requires
        confirmed(cfg, h, b, q, when, i, j),
        q.contains(m),
    ensures
        i <= when(m) && when(m) <= j,
        (h[when(m)].v)(m).prom <= b,
{
}

/// What reading far enough says. Apart, for the same reason.
proof fn lemma_far(h: Seq<World>, b: Ballot, i: int, j: int, v: Voter)
    requires
        far_enough(h, b, i, j, v),
    ensures
        (h[j].v)(v).com.len() >= (h[i].b)(b).prop.len(),
{
}

/// Nobody had gone on to a higher ballot, as a majority, when a confirmed read
/// came.
pub proof fn lemma_not_over(
    cfg: Config,
    h: Seq<World>,
    b: Ballot,
    q: Set<Voter>,
    when: spec_fn(Voter) -> int,
    i: int,
    j: int,
)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= i <= j < h.len(),
        confirmed(cfg, h, b, q, when, i, j),
    ensures
        !over(cfg, h[i], b),
{
    let w = h[i];
    theorem_run(cfg, h, i);
    if over(cfg, w, b) {
        let c = choose|c: Ballot| c > b && #[trigger] settled(cfg, w, c);
        let s = choose|s: Set<Voter>| #[trigger]
            cfg.majority(s) && forall|m: Voter| #[trigger] s.contains(m) ==> ((w.b)(c).inst)(m);
        let m = lemma_meet(cfg, q, s);
        assert(votes_ok(cfg, w, c, m));
        assert(voter_ok(cfg, w, m));
        lemma_confirms(cfg, h, b, q, when, i, j, m);
        lemma_along(cfg, h, i, when(m));
        assert((h[i].v)(m).prom <= (h[when(m)].v)(m).prom);
    }
}

/// What was known by `k` is a start of any known log that is as long as the
/// ballot's leader's log was at `i`.
proof fn lemma_covers(cfg: Config, h: Seq<World>, b: Ballot, k: int, i: int, j: int, x: Log, y: Log)
    requires
        cfg.ok(),
        run(cfg, h),
        0 <= k <= i <= j < h.len(),
        (h[i].b)(b).sync is Some,
        !over(cfg, h[i], b),
        known(cfg, h[k], x),
        y.len() > 0 ==> known(cfg, h[j], y),
        y.len() >= (h[i].b)(b).prop.len(),
    ensures
        starts(x, y),
{
    if x.len() > 0 {
        theorem_run(cfg, h, i);
        theorem_run(cfg, h, j);
        // Votes stay, so what was decided then still is.
        lemma_along(cfg, h, k, i);
        lemma_along(cfg, h, i, j);
        lemma_place(cfg, h[i], b, x);
        assert(x.len() <= y.len());
        lemma_known_agree(cfg, h[j], x, y);
        if starts(y, x) {
            lemma_same(y, x);
        }
    }
}

/// Rule 12. A read comes to a ballot's leader at `i` and notes where the
/// leader's log ends, and a majority confirms it. Once some voter executed that
/// far, at `j`, what it executed starts with all that was decided by the time
/// the read came, whoever counted the votes: a voter, or a collector that
/// answered a client. So it does with all that anyone had executed by then,
/// though every voter that did may have restarted since and forgotten it.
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
        confirmed(cfg, h, b, q, when, i, j),
        far_enough(h, b, i, j, v),
    ensures
        forall|k: int, x: Log|
            0 <= k <= i && #[trigger] known(cfg, h[k], x) ==> starts(x, (h[j].v)(v).com),
        forall|k: int, u: Voter|
            0 <= k <= i ==> starts((#[trigger] (h[k].v)(u)).com, (h[j].v)(v).com),
{
    let y = (h[j].v)(v).com;
    theorem_run(cfg, h, j);
    assert(voter_ok(cfg, h[j], v));
    assert(y.len() > 0 ==> known(cfg, h[j], y));
    lemma_not_over(cfg, h, b, q, when, i, j);
    lemma_far(h, b, i, j, v);
    assert forall|k: int, x: Log| 0 <= k <= i && #[trigger] known(cfg, h[k], x) implies starts(
        x,
        y,
    ) by {
        lemma_covers(cfg, h, b, k, i, j, x, y);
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
