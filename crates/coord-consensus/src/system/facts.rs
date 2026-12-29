//! What follows from the invariant alone: one decision, and one order.
use super::growth::*;
use super::invariant::*;
use super::model::*;
use vstd::prelude::*;

verus! {

/// What the start of an order has, the order has.
pub proof fn lemma_runs_prefix(a: Seq<Item>, b: Seq<Item>, c: Cmd)
    requires
        a.is_prefix_of(b),
    ensures
        runs(a, c) ==> runs(b, c),
{
    if runs(a, c) {
        let i = choose|i: int| 0 <= i < a.len() && (#[trigger] a[i]).cmd == c;
        assert(b[i].cmd == c);
    }
}

/// One more command executed.
pub proof fn lemma_runs_push(exec: Seq<Item>, x: Item)
    ensures
        forall|c: Cmd| #[trigger] runs(exec.push(x), c) <==> runs(exec, c) || c == x.cmd,
{
    let next = exec.push(x);
    assert(next[exec.len() as int] == x);
    assert forall|c: Cmd| #[trigger] runs(next, c) <==> runs(exec, c) || c == x.cmd by {
        if runs(exec, c) {
            let i = choose|i: int| 0 <= i < exec.len() && (#[trigger] exec[i]).cmd == c;
            assert(next[i].cmd == c);
        }
        if runs(next, c) && c != x.cmd {
            let i = choose|i: int| 0 <= i < next.len() && (#[trigger] next[i]).cmd == c;
            assert(exec[i].cmd == c);
        }
    }
}

/// In an order, the only item that can follow its first `n` directly is the
/// next one.
pub proof fn lemma_next(o: Seq<Item>, n: int, k: int)
    requires
        distinct(o),
        0 <= n <= k < o.len(),
        k > n ==> linked(o, k),
        forall|d: Cmd| #[trigger] o[k].what.deps.contains(d) ==> runs(o.take(n), d),
    ensures
        k == n,
{
    if k > n {
        let d = o[k - 1].cmd;
        assert(runs(o.take(n), d));
        let i = choose|i: int| 0 <= i < n && (#[trigger] o.take(n)[i]).cmd == d;
        assert(o[i].cmd == o[k - 1].cmd);
    }
}

/// What a ballot decided, and what its selection has, is in its order.
pub proof fn lemma_in_order(cfg: Config, t: World, h: Ballot, i: Item)
    requires
        inv(cfg, t),
        t.b(h).bound,
        !t.dead(cfg, h),
        t.decided_at(cfg, h, i) || t.b(h).holds(i),
    ensures
        t.b(h).order.contains(i),
{
    let s = t.b(h);
    assert(ballot_ok(cfg, t, h));
    assert(entry_ok(cfg, t, h, i.cmd));
    if s.order.take(s.base as int).contains(i) {
        let k = choose|k: int| 0 <= k < s.base && s.order.take(s.base as int)[k] == i;
        assert(s.order[k] == i);
    }
}

/// A ballot that decided something is bound, and in order.
pub proof fn lemma_decided_bound(cfg: Config, t: World, h: Ballot, i: Item)
    requires
        inv(cfg, t),
        t.decided_at(cfg, h, i),
    ensures
        t.b(h).bound,
        !t.dead(cfg, h),
        t.b(h).order.contains(i),
        t.could(cfg, h, i),
{
    lemma_chosen_open(cfg, t, h, i);
    let s = t.b(h);
    assert(ballot_ok(cfg, t, h));
    lemma_in_order(cfg, t, h, i);
    if !s.has_entry(i) {
        assert(entry_ok(cfg, t, h, i.cmd));
        assert forall|k: int|
            0 <= k < s.order.len() && (s.entries)(
                (#[trigger] s.order[k]).cmd,
            ) is Some implies s.order[k].what == (s.entries)(s.order[k].cmd)->Some_0.what by {
            assert(item_ok(s, k));
        }
        assert(goes_on_as(s, s.order));
    }
    assert(t.possible(h, i));
    if !t.chosen_slow(cfg, h, i.cmd) {
        assert(t.could_fast(cfg, h, i));
    }
}

/// The item was decided at `h` or below.
pub open spec fn by(cfg: Config, t: World, h: Ballot, i: Item) -> bool {
    exists|b: Ballot| b <= h && #[trigger] t.decided_at(cfg, b, i)
}

/// Whatever was decided at a ballot or below is in its order; what was decided
/// below is in its selection.
pub proof fn lemma_by(cfg: Config, t: World, h: Ballot, i: Item)
    requires
        inv(cfg, t),
        t.b(h).bound,
        !t.dead(cfg, h),
        by(cfg, t, h, i),
    ensures
        t.b(h).order.contains(i),
        t.b(h).holds(i) || t.decided_at(cfg, h, i),
{
    let b = choose|b: Ballot| b <= h && #[trigger] t.decided_at(cfg, b, i);
    lemma_decided_bound(cfg, t, b, i);
    if b < h {
        assert(pair_ok(cfg, t, b, h, i));
        lemma_in_order(cfg, t, h, i);
    }
}

/// An order of decided commands is the start of the order of a ballot, if they
/// were decided there or below.
pub proof fn lemma_runs_in(cfg: Config, t: World, e: Seq<Item>, h: Ballot, n: int)
    requires
        inv(cfg, t),
        runs_decided(cfg, t, e),
        t.b(h).bound,
        !t.dead(cfg, h),
        0 <= n <= e.len(),
        forall|k: int| 0 <= k < n ==> by(cfg, t, h, #[trigger] e[k]),
    ensures
        n <= t.b(h).order.len(),
        t.b(h).order.take(n) =~= e.take(n),
    decreases n,
{
    let o = t.b(h).order;
    if n > 0 {
        lemma_runs_in(cfg, t, e, h, n - 1);
        lemma_by(cfg, t, h, e[n - 1]);
        assert(ballot_ok(cfg, t, h));
        let k = choose|k: int| 0 <= k < o.len() && o[k] == e[n - 1];
        assert(closed(e, n - 1));
        assert(k >= n - 1) by {
            if k < n - 1 {
                assert(o.take(n - 1)[k] == e.take(n - 1)[k]);
                assert(e[k].cmd == e[n - 1].cmd);
            }
        }
        lemma_next(o, n - 1, k);
        assert forall|i: int| 0 <= i < n implies o[i] == e[i] by {
            if i < n - 1 {
                assert(o.take(n - 1)[i] == e.take(n - 1)[i]);
            }
        }
    }
}

/// The highest of the ballots that decided something of an order.
pub proof fn lemma_top(cfg: Config, t: World, e: Seq<Item>, n: int) -> (h: Ballot)
    requires
        inv(cfg, t),
        runs_decided(cfg, t, e),
        0 < n <= e.len(),
    ensures
        exists|i: Item| #[trigger] t.decided_at(cfg, h, i),
        forall|k: int| 0 <= k < n ==> by(cfg, t, h, #[trigger] e[k]),
    decreases n,
{
    assert(t.decided(cfg, e[n - 1]));
    let b = choose|b: Ballot| #[trigger] t.decided_at(cfg, b, e[n - 1]);
    if n == 1 {
        b
    } else {
        let g = lemma_top(cfg, t, e, n - 1);
        let h = if g <= b {
            b
        } else {
            g
        };
        assert forall|k: int| 0 <= k < n implies by(cfg, t, h, #[trigger] e[k]) by {
            if k < n - 1 {
                assert(by(cfg, t, g, e[k]));
                let j = choose|j: Ballot| j <= g && #[trigger] t.decided_at(cfg, j, e[k]);
                assert(t.decided_at(cfg, j, e[k]));
            }
        }
        h
    }
}

/// A lower ballot's decisions are a higher one's.
pub proof fn lemma_by_higher(cfg: Config, t: World, g: Ballot, h: Ballot, i: Item)
    requires
        by(cfg, t, g, i),
        g <= h,
    ensures
        by(cfg, t, h, i),
{
    let j = choose|j: Ballot| j <= g && #[trigger] t.decided_at(cfg, j, i);
    assert(t.decided_at(cfg, j, i));
}

/// Of two orders of decided commands, one starts with the other.
pub proof fn theorem_one_order(cfg: Config, t: World, a: Seq<Item>, b: Seq<Item>)
    requires
        inv(cfg, t),
        runs_decided(cfg, t, a),
        runs_decided(cfg, t, b),
        a.len() <= b.len(),
    ensures
        a.is_prefix_of(b),
{
    let n = a.len() as int;
    if n > 0 {
        let g = lemma_top(cfg, t, a, n);
        let j = lemma_top(cfg, t, b, n);
        let h = if g <= j {
            j
        } else {
            g
        };
        let i = choose|i: Item| #[trigger] t.decided_at(cfg, h, i);
        lemma_decided_bound(cfg, t, h, i);
        assert forall|k: int| 0 <= k < n implies by(cfg, t, h, #[trigger] a[k]) by {
            lemma_by_higher(cfg, t, g, h, a[k]);
        }
        assert forall|k: int| 0 <= k < n implies by(cfg, t, h, #[trigger] b[k]) by {
            lemma_by_higher(cfg, t, j, h, b[k]);
        }
        lemma_runs_in(cfg, t, a, h, n);
        lemma_runs_in(cfg, t, b, h, n);
        assert(a =~= a.take(n));
    }
    assert(a =~= b.take(n));
}

/// Two items that a ballot's order has of one command are one.
pub proof fn lemma_same_place(o: Seq<Item>, i: Item, x: Item)
    requires
        distinct(o),
        o.contains(i),
        o.contains(x),
        i.cmd == x.cmd,
    ensures
        i == x,
{
    let k = choose|k: int| 0 <= k < o.len() && o[k] == i;
    let j = choose|j: int| 0 <= j < o.len() && o[j] == x;
    assert(k == j) by {
        if k < j {
            assert(o[k].cmd != o[j].cmd);
        } else if j < k {
            assert(o[j].cmd != o[k].cmd);
        }
    }
}

/// A command is decided one way.
pub proof fn theorem_one_decision(cfg: Config, t: World, i: Item, x: Item)
    requires
        inv(cfg, t),
        t.decided(cfg, i),
        t.decided(cfg, x),
        i.cmd == x.cmd,
    ensures
        i == x,
{
    let b = choose|b: Ballot| #[trigger] t.decided_at(cfg, b, i);
    let g = choose|g: Ballot| #[trigger] t.decided_at(cfg, g, x);
    let h = if b <= g {
        g
    } else {
        b
    };
    lemma_decided_bound(cfg, t, b, i);
    lemma_decided_bound(cfg, t, g, x);
    assert(by(cfg, t, h, i) && by(cfg, t, h, x));
    lemma_by(cfg, t, h, i);
    lemma_by(cfg, t, h, x);
    assert(ballot_ok(cfg, t, h));
    lemma_same_place(t.b(h).order, i, x);
}

/// A decided command that goes after an order of decided ones is the next.
pub proof fn lemma_push(cfg: Config, t: World, e: Seq<Item>, x: Item)
    requires
        inv(cfg, t),
        runs_decided(cfg, t, e),
        t.decided(cfg, x),
        !runs(e, x.cmd),
        forall|d: Cmd| #[trigger] x.what.deps.contains(d) ==> runs(e, d),
    ensures
        runs_decided(cfg, t, e.push(x)),
{
    let n = e.len() as int;
    let next = e.push(x);
    let b = choose|b: Ballot| #[trigger] t.decided_at(cfg, b, x);
    let g = if n > 0 {
        lemma_top(cfg, t, e, n)
    } else {
        b
    };
    let h = if g <= b {
        b
    } else {
        g
    };
    if n > 0 {
        let i = choose|i: Item| #[trigger] t.decided_at(cfg, h, i);
        lemma_decided_bound(cfg, t, h, i);
        assert forall|k: int| 0 <= k < n implies by(cfg, t, h, #[trigger] e[k]) by {
            lemma_by_higher(cfg, t, g, h, e[k]);
        }
        lemma_runs_in(cfg, t, e, h, n);
        assert(by(cfg, t, h, x));
        lemma_by(cfg, t, h, x);
        let o = t.b(h).order;
        assert(ballot_ok(cfg, t, h));
        let k = choose|k: int| 0 <= k < o.len() && o[k] == x;
        assert(e =~= o.take(n));
        assert(k >= n) by {
            if k < n {
                assert(e[k].cmd == x.cmd);
            }
        }
        lemma_next(o, n, k);
        assert(linked(o, n));
        assert(o[n - 1] == e[n - 1]);
    }
    assert(distinct(next)) by {
        assert forall|i: int, j: int| 0 <= i < j < next.len() implies (#[trigger] next[i]).cmd != (
        #[trigger] next[j]).cmd by {
            assert(e[i].cmd == next[i].cmd);
        }
    }
    assert forall|k: int| 1 <= k < next.len() implies #[trigger] linked(next, k) by {
        if k < n {
            assert(linked(e, k));
        }
    }
    assert forall|k: int| 0 <= k < next.len() implies #[trigger] closed(next, k) by {
        assert(next.take(k) =~= e.take(k));
        if k < n {
            assert(closed(e, k));
        } else {
            assert(e.take(n) =~= e);
        }
    }
    assert forall|k: int| 0 <= k < next.len() implies t.decided(cfg, #[trigger] next[k]) by {
        if k < n {
            assert(t.decided(cfg, e[k]));
        }
    }
}

/// The start of an order of decided commands is one.
pub proof fn lemma_decided_prefix(cfg: Config, t: World, a: Seq<Item>, b: Seq<Item>)
    requires
        runs_decided(cfg, t, b),
        a.is_prefix_of(b),
    ensures
        runs_decided(cfg, t, a),
{
    assert forall|k: int| 0 <= k < a.len() implies t.decided(cfg, #[trigger] a[k]) by {
        assert(t.decided(cfg, b[k]));
    }
    assert forall|k: int| 1 <= k < a.len() implies #[trigger] linked(a, k) by {
        assert(linked(b, k));
    }
    assert forall|k: int| 0 <= k < a.len() implies #[trigger] closed(a, k) by {
        assert(closed(b, k));
        assert(a.take(k) =~= b.take(k));
    }
}

/// Some order of decided commands has all of `s`, each of which ends one.
pub proof fn lemma_longest(cfg: Config, t: World, s: Set<Cmd>, what: spec_fn(Cmd) -> What) -> (e:
    Seq<Item>)
    requires
        inv(cfg, t),
        forall|c: Cmd| #[trigger]
            s.contains(c) ==> grounded(cfg, t, Item { cmd: c, what: what(c) }),
    ensures
        runs_decided(cfg, t, e),
        forall|c: Cmd| #[trigger] s.contains(c) ==> e.contains(Item { cmd: c, what: what(c) }),
        e.len() > 0 ==> s.contains(e.last().cmd) && e.last().what == what(e.last().cmd),
    decreases s.len(),
{
    if s.is_empty() {
        assert(s =~= Set::empty());
        Seq::empty()
    } else {
        let c = s.choose();
        let x = Item { cmd: c, what: what(c) };
        let e = lemma_longest(cfg, t, s.remove(c), what);
        assert(grounded(cfg, t, x));
        let g = choose|g: Seq<Item>| #[trigger]
            runs_decided(cfg, t, g) && g.len() > 0 && g.last() == x;
        let m = if e.len() <= g.len() {
            theorem_one_order(cfg, t, e, g);
            g
        } else {
            theorem_one_order(cfg, t, g, e);
            e
        };
        assert(g[g.len() - 1] == x);
        assert(m[g.len() - 1] == x);
        assert forall|d: Cmd| #[trigger] s.contains(d) implies m.contains(
            Item { cmd: d, what: what(d) },
        ) by {
            if d != c {
                assert(s.remove(c).contains(d));
                let y = Item { cmd: d, what: what(d) };
                let k = choose|k: int| 0 <= k < e.len() && e[k] == y;
                assert(m[k] == y);
            }
        }
        m
    }
}

/// A decided command all of whose dependencies have their place has one.
pub proof fn lemma_grounded(cfg: Config, t: World, x: Item, what: spec_fn(Cmd) -> What)
    requires
        inv(cfg, t),
        t.decided(cfg, x),
        forall|d: Cmd| #[trigger]
            x.what.deps.contains(d) ==> grounded(cfg, t, Item { cmd: d, what: what(d) }),
    ensures
        grounded(cfg, t, x),
{
    let e = lemma_longest(cfg, t, x.what.deps, what);
    assert forall|d: Cmd| #[trigger] x.what.deps.contains(d) implies runs(e, d) by {
        let y = Item { cmd: d, what: what(d) };
        let k = choose|k: int| 0 <= k < e.len() && e[k] == y;
        assert(e[k].cmd == d);
    }
    if runs(e, x.cmd) {
        // The last of it is one of the command's dependencies.
        let k = choose|k: int| 0 <= k < e.len() && (#[trigger] e[k]).cmd == x.cmd;
        assert(t.decided(cfg, e[k]));
        theorem_one_decision(cfg, t, e[k], x);
        assert(closed(e, k));
        let d = e.last().cmd;
        assert(runs(e.take(k), d));
        let j = choose|j: int| 0 <= j < k && (#[trigger] e.take(k)[j]).cmd == d;
        assert(e[j].cmd == e[e.len() - 1].cmd);
    } else {
        lemma_push(cfg, t, e, x);
        assert(e.push(x).last() == x);
    }
}

/// What has its place is decided.
pub proof fn lemma_grounded_decided(cfg: Config, t: World, i: Item)
    requires
        grounded(cfg, t, i),
    ensures
        t.decided(cfg, i),
{
    let e = choose|e: Seq<Item>| #[trigger] runs_decided(cfg, t, e) && e.len() > 0 && e.last() == i;
    assert(t.decided(cfg, e[e.len() - 1]));
}

/// What a voter executed is what its decided records start with.
pub proof fn lemma_executed_rows(cfg: Config, t: World, v: Voter)
    requires
        inv(cfg, t),
    ensures
        t.v(v).exec =~= t.v(v).rows.take(t.v(v).exec.len() as int),
        runs_decided(cfg, t, t.v(v).exec),
        forall|c: Cmd| #[trigger] runs(t.v(v).exec, c) ==> runs(t.v(v).rows, c),
        forall|c: Cmd| #[trigger] runs(t.v(v).rows, c) ==> t.v(v).commits(c),
{
    let s = t.v(v);
    assert(voter_ok(cfg, t, v));
    lemma_decided_prefix(cfg, t, s.exec, s.rows);
    assert forall|c: Cmd| #[trigger] runs(s.exec, c) implies runs(s.rows, c) by {
        lemma_runs_prefix(s.exec, s.rows, c);
    }
    assert forall|c: Cmd| #[trigger] runs(s.rows, c) implies s.commits(c) by {
        let i = choose|i: int| 0 <= i < s.rows.len() && (#[trigger] s.rows[i]).cmd == c;
        assert(s.commits(s.rows[i].cmd));
    }
}

/// Every item of an order of decided commands has its place.
pub proof fn lemma_grounded_in(cfg: Config, t: World, e: Seq<Item>, k: int)
    requires
        runs_decided(cfg, t, e),
        0 <= k < e.len(),
    ensures
        grounded(cfg, t, e[k]),
{
    let a = e.take(k + 1);
    lemma_decided_prefix(cfg, t, a, e);
    assert(a.last() == e[k]);
}

} // verus!
