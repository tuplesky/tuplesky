//! The theorems, over any run from the start.
use super::evidence::*;
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use super::select::*;
use vstd::prelude::*;

verus! {

/// A run of the system from its start.
pub open spec fn runs_from_start(cfg: Config, run: Seq<World>) -> bool {
    &&& cfg.valid()
    &&& run.len() > 0
    &&& run[0] == init(cfg)
    &&& forall|i: int| 0 <= i < run.len() - 1 ==> #[trigger] moved(cfg, run, i)
}

/// World `i + 1` of the run is a step from world `i`.
pub open spec fn moved(cfg: Config, run: Seq<World>, i: int) -> bool {
    exists|k: Step| #[trigger] step(cfg, run[i], run[i + 1], k)
}

/// The invariant holds all along a run.
pub proof fn lemma_run(cfg: Config, run: Seq<World>, i: int)
    requires
        runs_from_start(cfg, run),
        0 <= i < run.len(),
    ensures
        sound(cfg, run[i]),
    decreases i,
{
    if i == 0 {
        lemma_sound_first(cfg);
    } else {
        lemma_run(cfg, run, i - 1);
        assert(moved(cfg, run, i - 1));
        let k = choose|k: Step| #[trigger] step(cfg, run[i - 1], run[i], k);
        theorem_step_keeps(cfg, run[i - 1], run[i], k);
    }
}

/// No step takes anything back that the invariant rests on.
pub proof fn lemma_run_grows(cfg: Config, run: Seq<World>, i: int, j: int)
    requires
        runs_from_start(cfg, run),
        0 <= i <= j < run.len(),
    ensures
        forall|x: Item| #[trigger] run[i].decided(cfg, x) ==> run[j].decided(cfg, x),
        forall|b: Ballot, c: Cmd| #[trigger] run[i].chosen(cfg, b, c) ==> run[j].chosen(cfg, b, c),
        forall|e: Seq<Item>| #[trigger]
            runs_decided(cfg, run[i], e) ==> runs_decided(cfg, run[j], e),
        forall|b: Ballot, c: Cmd|
            run[i].b(b).bound && #[trigger] (run[i].b(b).again)(c) ==> run[j].b(b).bound && (
            run[j].b(b).again)(c),
    decreases j - i,
{
    if i < j {
        lemma_run_grows(cfg, run, i, j - 1);
        lemma_run(cfg, run, j - 1);
        let (t, u) = (run[j - 1], run[j]);
        assert(moved(cfg, run, j - 1));
        let k = choose|k: Step| #[trigger] step(cfg, t, u, k);
        theorem_step_keeps(cfg, t, u, k);
        lemma_voters_accept(cfg, u);
        lemma_grows(cfg, t, u);
        assert forall|b: Ballot, c: Cmd| #[trigger] t.chosen(cfg, b, c) implies u.chosen(
            cfg,
            b,
            c,
        ) by {
            lemma_chosen_stays(cfg, t, u, b, c);
        }
    }
}

/// What a ballot decided a command as.
proof fn lemma_chosen_as(cfg: Config, t: World, b: Ballot, c: Cmd) -> (x: Item)
    requires
        t.chosen(cfg, b, c),
    ensures
        t.decided_at(cfg, b, x),
        t.decided(cfg, x),
        x.cmd == c,
{
    let x = Item { cmd: c, what: (t.b(b).prop)(c)->Some_0 };
    assert(t.decided_at(cfg, b, x));
    x
}

/// A command is decided once: by one set of dependencies and one set of facts,
/// whichever ballots decide it, and whenever.
pub proof fn theorem_a_command_is_decided_once(
    cfg: Config,
    run: Seq<World>,
    i: int,
    j: int,
    x: Item,
    y: Item,
)
    requires
        runs_from_start(cfg, run),
        0 <= i <= j < run.len(),
        run[i].decided(cfg, x),
        run[j].decided(cfg, y),
        x.cmd == y.cmd,
    ensures
        x == y,
{
    lemma_run(cfg, run, j);
    lemma_run_grows(cfg, run, i, j);
    theorem_one_decision(cfg, run[j], x, y);
}

/// Two ballots that decide a command decide it alike, whichever ballots they
/// are, and whenever.
pub proof fn theorem_two_ballots_decide_alike(
    cfg: Config,
    run: Seq<World>,
    i: int,
    j: int,
    b: Ballot,
    h: Ballot,
    c: Cmd,
)
    requires
        runs_from_start(cfg, run),
        0 <= i <= j < run.len(),
        run[i].chosen(cfg, b, c),
        run[j].chosen(cfg, h, c),
    ensures
        (run[i].b(b).prop)(c) is Some,
        (run[i].b(b).prop)(c) == (run[j].b(h).prop)(c),
{
    lemma_run(cfg, run, i);
    lemma_run(cfg, run, j);
    let x = lemma_chosen_as(cfg, run[i], b, c);
    let y = lemma_chosen_as(cfg, run[j], h, c);
    theorem_a_command_is_decided_once(cfg, run, i, j, x, y);
}

/// All voters execute one order: whatever two of them executed, at any two
/// times, one starts with the other.
pub proof fn theorem_all_execute_one_order(
    cfg: Config,
    run: Seq<World>,
    i: int,
    j: int,
    v: Voter,
    w: Voter,
)
    requires
        runs_from_start(cfg, run),
        0 <= i <= j < run.len(),
    ensures
        run[i].v(v).exec.is_prefix_of(run[j].v(w).exec) || run[j].v(w).exec.is_prefix_of(
            run[i].v(v).exec,
        ),
{
    lemma_run(cfg, run, i);
    lemma_run(cfg, run, j);
    lemma_run_grows(cfg, run, i, j);
    assert(voter_ok(cfg, run[i], v));
    assert(voter_ok(cfg, run[j], w));
    let (a, b) = (run[i].v(v).exec, run[j].v(w).exec);
    lemma_executed_rows(cfg, run[i], v);
    lemma_executed_rows(cfg, run[j], w);
    if a.len() <= b.len() {
        theorem_one_order(cfg, run[j], a, b);
    } else {
        theorem_one_order(cfg, run[j], b, a);
    }
}

/// What a voter executed was decided, with the dependencies it executed it by.
pub proof fn theorem_what_executes_was_decided(
    cfg: Config,
    run: Seq<World>,
    i: int,
    v: Voter,
    n: int,
)
    requires
        runs_from_start(cfg, run),
        0 <= i < run.len(),
        0 <= n < run[i].v(v).exec.len(),
    ensures
        run[i].decided(cfg, run[i].v(v).exec[n]),
{
    lemma_run(cfg, run, i);
    assert(voter_ok(cfg, run[i], v));
    lemma_executed_rows(cfg, run[i], v);
}

/// A selection proposes again nothing that a lower ballot decided, then or
/// later, unless nothing can ever be decided at its own ballot.
pub proof fn theorem_nothing_decided_is_proposed_again(
    cfg: Config,
    run: Seq<World>,
    i: int,
    j: int,
    b: Ballot,
    low: Ballot,
    c: Cmd,
    d: Cmd,
)
    requires
        runs_from_start(cfg, run),
        0 <= i < run.len(),
        0 <= j < run.len(),
        run[i].b(b).bound,
        (run[i].b(b).again)(c),
        low < b,
        run[j].chosen(cfg, low, c),
    ensures
        !run[j].chosen(cfg, b, d),
{
    let n = if i <= j {
        j
    } else {
        i
    };
    let t = run[n];
    lemma_run(cfg, run, n);
    lemma_run_grows(cfg, run, i, n);
    lemma_run_grows(cfg, run, j, n);
    if run[j].chosen(cfg, b, d) {
        let x = lemma_chosen_as(cfg, t, low, c);
        let y = lemma_chosen_as(cfg, t, b, d);
        lemma_decided_bound(cfg, t, low, x);
        lemma_decided_bound(cfg, t, b, y);
        assert(pair_ok(cfg, t, low, b, x));
        assert(ballot_ok(cfg, t, b));
        assert(entry_ok(cfg, t, b, c));
        let s = t.b(b);
        let base = s.order.take(s.base as int);
        let k = choose|k: int| 0 <= k < base.len() && base[k] == x;
        assert(item_ok(s, k));
    }
}

} // verus!
