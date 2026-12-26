//! A system whose voters go on before their journals do takes the steps of one
//! that waits, so all that is proved of the one holds of the other; and what a
//! voter executes in memory, also if it crashes then, is in the one order.
use super::delay::*;
use super::evidence::*;
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use super::runs::{moved, runs_from_start};
use super::select::*;
use super::stored::*;
use super::takeover::lemma_commits_decided;
use vstd::prelude::*;
use vstd::set_lib::*;

verus! {

// ---- A queue ----
/// What a voter's own steps never take back.
pub open spec fn extends(t: World, u: World, v: Voter) -> bool {
    &&& t.v(v).sync <= u.v(v).sync
    &&& t.v(v).prom <= u.v(v).prom
    &&& forall|b: Ballot, c: Cmd|
        (#[trigger] (t.b(b).prop)(c)) is Some ==> (u.b(b).prop)(c) == (t.b(b).prop)(c)
}

/// What a voter's own steps leave to the others.
pub open spec fn leaves(cfg: Config, t: World, u: World, v: Voter) -> bool {
    &&& forall|x: Voter| x != v ==> #[trigger] u.v(x) == t.v(x)
    &&& forall|b: Ballot, x: Voter| x != v ==> #[trigger] (u.b(b).report)(x) == (t.b(b).report)(x)
    &&& forall|b: Ballot|
        (cfg.leader)(b) != v ==> #[trigger] u.b(b).entries == t.b(b).entries && u.b(b).bound == t.b(
            b,
        ).bound
}

/// A step of `v` adds to the world.
pub proof fn lemma_one_step(cfg: Config, t: World, k: Step, v: Voter)
    requires
        sound(cfg, t),
        can(cfg, t, k),
        owner(cfg, k) == v,
        !(k is Restart),
    ensures
        sound(cfg, after(cfg, t, k)),
        extends(t, after(cfg, t, k), v),
        leaves(cfg, t, after(cfg, t, k), v),
{
    let u = after(cfg, t, k);
    theorem_step_keeps(cfg, t, u, k);
    assert(grows_voter(t, u, v));
    assert forall|b: Ballot, c: Cmd| (#[trigger] (t.b(b).prop)(c)) is Some implies (u.b(b).prop)(c)
        == (t.b(b).prop)(c) by {
        assert(grows_ballot(t, u, b));
    }
}

/// So does its queue.
pub proof fn lemma_ahead(cfg: Config, t: World, q: Seq<Step>, v: Voter)
    requires
        sound(cfg, t),
        runnable(cfg, t, q),
        owned(cfg, v, q),
    ensures
        sound(cfg, ahead(cfg, t, q)),
        extends(t, ahead(cfg, t, q), v),
        leaves(cfg, t, ahead(cfg, t, q), v),
    decreases q.len(),
{
    if q.len() > 0 {
        let k = redone(t, q[0]);
        let u = after(cfg, t, k);
        lemma_one_step(cfg, t, k, v);
        lemma_ahead(cfg, u, q.skip(1), v);
        let n = ahead(cfg, t, q);
        assert forall|b: Ballot, c: Cmd| (#[trigger] (t.b(b).prop)(c)) is Some implies (n.b(
            b,
        ).prop)(c) == (t.b(b).prop)(c) by {
            assert((u.b(b).prop)(c) is Some);
        }
        assert forall|b: Ballot| (cfg.leader)(b) != v implies #[trigger] n.b(b).entries == t.b(
            b,
        ).entries && n.b(b).bound == t.b(b).bound by {
            assert(u.b(b).entries == t.b(b).entries);
        }
        assert forall|x: Voter| x != v implies #[trigger] n.v(x) == t.v(x) by {
            assert(u.v(x) == t.v(x));
        }
        assert forall|b: Ballot, x: Voter| x != v implies #[trigger] (n.b(b).report)(x) == (t.b(
            b,
        ).report)(x) by {
            assert((u.b(b).report)(x) == (t.b(b).report)(x));
        }
    }
}

/// One more step at the end of a queue.
proof fn lemma_append(cfg: Config, t: World, q: Seq<Step>, k: Step)
    requires
        runnable(cfg, t, q),
        can(cfg, ahead(cfg, t, q), k),
    ensures
        runnable(cfg, t, q.push(k)),
        ahead(cfg, t, q.push(k)) == after(cfg, ahead(cfg, t, q), k),
    decreases q.len(),
{
    let p = q.push(k);
    if q.len() > 0 {
        assert(p[0] == q[0]);
        assert(p.skip(1) =~= q.skip(1).push(k));
        lemma_append(cfg, after(cfg, t, redone(t, q[0])), q.skip(1), k);
    } else {
        assert(redone(t, k) == k);
        assert(p.skip(1) =~= Seq::empty());
        assert(runnable(cfg, after(cfg, t, k), p.skip(1)));
        assert(ahead(cfg, after(cfg, t, k), p.skip(1)) == after(cfg, t, k));
    }
}

// ---- A proposal sent early ----
/// `u` is `t` with the proposal of `c` made already, but for what others did.
pub open spec fn sent(
    cfg: Config,
    v: Voter,
    t: World,
    u: World,
    b: Ballot,
    c: Cmd,
    what: What,
) -> bool {
    let (s, r) = (t.b(b), u.b(b));
    &&& sound(cfg, t)
    &&& sound(cfg, u)
    &&& (cfg.leader)(b) == v
    &&& t.v(v).sync == b
    &&& (s.prop)(c) is None
    &&& grows(t, u)
    &&& u.v(v) == t.v(v)
    &&& own_at(v, t, u, b)
    &&& !s.deposed
    &&& forall|x: Voter| (#[trigger] t.v(x)).exec.is_prefix_of(u.v(x).exec)
    &&& forall|h: Ballot| h != b ==> #[trigger] sees_at(cfg, v, t, u, h)
    &&& r.bound == s.bound && r.selection() == s.selection()
    &&& r.led == s.led && r.deposed == s.deposed
    &&& r.prop == upd(s.prop, c, Some(what)) && r.tail == set![c]
    &&& r.order == s.order.push(Item { cmd: c, what }) && r.base == s.base
    &&& forall|x: Voter| (#[trigger] (s.report)(x)) is Some ==> (r.report)(x) == (s.report)(x)
    &&& (r.report)(v) == (s.report)(v)
}

/// Any other step that leaves the leader at its ballot can be taken before or
/// after its proposal.
proof fn lemma_sent_step(
    cfg: Config,
    v: Voter,
    t: World,
    u: World,
    b: Ballot,
    c: Cmd,
    what: What,
    k: Step,
)
    requires
        sent(cfg, v, t, u, b, c, what),
        t.b(b).bound,
        can(cfg, t, redone(t, k)),
        owner(cfg, k) == v,
        !(k is Restart),
        !(k is Propose),
        after(cfg, t, redone(t, k)).v(v).sync == b,
    ensures
        can(cfg, u, redone(u, k)),
        sent(cfg, v, after(cfg, t, redone(t, k)), after(cfg, u, redone(u, k)), b, c, what),
{
    let j = redone(t, k);
    let i = redone(u, k);
    let (n, m) = (after(cfg, t, j), after(cfg, u, i));
    match k {
        Step::Learn { c: d, .. } => {
            lemma_voters_accept(cfg, u);
            assert((t.b(b).prop)(d) is Some);
            lemma_chosen_stays(cfg, t, u, b, d);
        },
        Step::Select { b: h, q, source, s } => {
            assert(sees_at(cfg, v, t, u, h));
            lemma_selects_after(cfg, v, t, u, h, q, source, s);
        },
        Step::Accept { b: h, .. } => {},
        Step::Promise { b: h, .. } | Step::Late { b: h, .. } | Step::Install { b: h, .. } => {
            assert(h != b ==> sees_at(cfg, v, t, u, h));
        },
        Step::CatchUp { from, .. } => {
            assert(t.v(from).exec.is_prefix_of(u.v(from).exec));
        },
        _ => {},
    }
    assert(can(cfg, u, i));
    theorem_step_keeps(cfg, t, n, j);
    theorem_step_keeps(cfg, u, m, i);
    assert(m.v(v) == n.v(v));
    assert forall|x: Voter| (#[trigger] n.v(x)).exec.is_prefix_of(m.v(x).exec) by {
        if x != v {
            assert(t.v(x).exec.is_prefix_of(u.v(x).exec));
        }
    }
    assert forall|h: Ballot| #[trigger] own_at(v, t, u, h) by {
        assert(h != b ==> sees_at(cfg, v, t, u, h));
    }
    lemma_others_grow(cfg, v, t, u, k);
    assert forall|h: Ballot| h != b implies #[trigger] sees_at(cfg, v, n, m, h) by {
        assert(sees_at(cfg, v, t, u, h));
        assert(own_at(v, n, m, h));
    }
    assert forall|h: Ballot| #[trigger] grows_ballot(n, m, h) by {
        if h != b {
            assert(sees_at(cfg, v, t, u, h));
            lemma_ballot_grows_on(cfg, v, t, u, k, h);
        } else {
            assert(ballot_ok(cfg, t, b));
            assert(ballot_ok(cfg, u, b));
            assert(voter_ok(cfg, t, v));
        }
    }
}

/// A step after which the leader may propose `c` leaves it free to do so
/// before.
proof fn lemma_proposes_before(cfg: Config, t: World, k: Step, b: Ballot, c: Cmd, what: What)
    requires
        sound(cfg, t),
        can(cfg, t, k),
        owner(cfg, k) == (cfg.leader)(b),
        !(k is Restart),
        !(k is Propose),
        t.v((cfg.leader)(b)).sync == b,
        t.b(b).led,
        can(cfg, after(cfg, t, k), Step::Propose { b, c, what }),
    ensures
        can(cfg, t, Step::Propose { b, c, what }),
{
    let l = (cfg.leader)(b);
    assert(voter_ok(cfg, t, l));
    lemma_one_step(cfg, t, k, l);
}

/// The first proposal of a queue can go out at once, if the leader leads in its
/// journal.
proof fn lemma_sendable(cfg: Config, v: Voter, t: World, q: Seq<Step>, i: int)
    requires
        sound(cfg, t),
        runnable(cfg, t, q),
        owned(cfg, v, q),
        next_proposal(q, i),
        t.v(v).sync == q[i]->Propose_b,
        t.b(q[i]->Propose_b).led,
    ensures
        can(cfg, t, q[i]),
        i > 0 ==> after(cfg, t, redone(t, q[0])).v(v).sync == q[i]->Propose_b,
    decreases i,
{
    let b = q[i]->Propose_b;
    if i > 0 {
        let k = redone(t, q[0]);
        let u = after(cfg, t, k);
        let p = q.skip(1);
        lemma_one_step(cfg, t, k, v);
        assert(p[i - 1] == q[i]);
        assert forall|j: int| 0 <= j < i - 1 implies !((#[trigger] p[j]) is Propose) by {
            assert(p[j] == q[j + 1]);
        }
        lemma_first_sync(cfg, v, u, p, i - 1);
        lemma_sendable(cfg, v, u, p, i - 1);
        lemma_proposes_before(cfg, t, k, b, q[i]->Propose_c, q[i]->Propose_what);
    }
}

/// A leader that proposes at the end of some steps was synchronized to no
/// higher ballot before.
proof fn lemma_first_sync(cfg: Config, v: Voter, t: World, q: Seq<Step>, i: int)
    requires
        sound(cfg, t),
        runnable(cfg, t, q),
        owned(cfg, v, q),
        0 <= i < q.len(),
        q[i] is Propose,
    ensures
        t.v(v).sync <= q[i]->Propose_b,
    decreases i,
{
    let k = redone(t, q[0]);
    if i > 0 {
        lemma_one_step(cfg, t, k, v);
        assert(q.skip(1)[i - 1] == q[i]);
        lemma_first_sync(cfg, v, after(cfg, t, k), q.skip(1), i - 1);
    }
}

/// The queue without a proposal that went out leads to the same.
proof fn lemma_queue_sent(cfg: Config, v: Voter, t: World, u: World, q: Seq<Step>, i: int)
    requires
        runnable(cfg, t, q),
        owned(cfg, v, q),
        next_proposal(q, i),
        t.b(q[i]->Propose_b).led,
        sent(cfg, v, t, u, q[i]->Propose_b, q[i]->Propose_c, q[i]->Propose_what),
    ensures
        runnable(cfg, u, q.remove(i)),
        sees(cfg, v, ahead(cfg, t, q), ahead(cfg, u, q.remove(i))),
    decreases i,
{
    let (b, c, what) = (q[i]->Propose_b, q[i]->Propose_c, q[i]->Propose_what);
    let p = q.skip(1);
    let k = redone(t, q[0]);
    let n = after(cfg, t, k);
    assert(ballot_ok(cfg, t, b));
    if i == 0 {
        assert(k == q[0]);
        theorem_step_keeps(cfg, t, n, k);
        assert forall|h: Ballot| #[trigger] sees_at(cfg, v, n, u, h) by {
            if h != b {
                assert(sees_at(cfg, v, t, u, h));
            }
        }
        assert forall|x: Voter| (#[trigger] n.v(x)).exec.is_prefix_of(u.v(x).exec) by {
            assert(t.v(x).exec.is_prefix_of(u.v(x).exec));
        }
        assert(grows(n, u)) by {
            assert forall|x: Voter| #[trigger] grows_voter(n, u, x) by {
                assert(grows_voter(t, u, x));
            }
            assert forall|h: Ballot, d: Cmd| #[trigger] grows_acc(n, u, h, d) by {
                assert(grows_acc(t, u, h, d));
                assert forall|x: Voter| #[trigger]
                    (u.b(h).acc)(d).contains(x) && !(n.b(h).acc)(d).contains(x) implies n.may(
                    h,
                    d,
                    x,
                ) by {
                    assert(t.may(h, d, x));
                }
            }
            assert forall|h: Ballot, x: Voter, d: Cmd| #[trigger] grows_vote(n, u, h, x, d) by {
                assert(grows_vote(t, u, h, x, d));
            }
            assert forall|h: Ballot| #[trigger] grows_ballot(n, u, h) by {
                assert(grows_ballot(t, u, h));
                assert(ballot_ok(cfg, n, h));
            }
        }
        assert(sees(cfg, v, n, u));
        lemma_queue_after(cfg, v, n, u, p);
        assert(q.remove(0) =~= p);
    } else {
        lemma_sendable(cfg, v, t, q, i);
        lemma_sent_step(cfg, v, t, u, b, c, what, q[0]);
        assert(p[i - 1] == q[i]);
        assert forall|j: int| 0 <= j < i - 1 implies !((#[trigger] p[j]) is Propose) by {
            assert(p[j] == q[j + 1]);
        }
        lemma_queue_sent(cfg, v, n, after(cfg, u, redone(u, q[0])), p, i - 1);
        assert(q.remove(i)[0] == q[0]);
        assert(q.remove(i).skip(1) =~= p.remove(i - 1));
    }
}

// ---- What a voter knows is decided ----
/// All that `v` takes for decided in `m`, which its own steps led to from `t`,
/// is so in `t`.
pub open spec fn knows(cfg: Config, t: World, m: World, v: Voter) -> bool {
    let s = m.v(v);
    &&& forall|c: Cmd| #[trigger]
        (s.rec)(c).ph is Commit ==> t.decided(cfg, Item { cmd: c, what: (s.rec)(c).what })
    &&& forall|c: Cmd|
        (#[trigger] (s.copy)(c)) is Some && (s.copy)(c)->Some_0.commit ==> t.decided(
            cfg,
            Item { cmd: c, what: (s.copy)(c)->Some_0.what },
        )
    &&& forall|b: Ballot| (cfg.leader)(b) == v ==> #[trigger] knows_ballot(cfg, t, m.b(b), v)
}

/// ... Of a ballot that it leads: what its selection has at COMMIT, and what it
/// reported to itself.
pub open spec fn knows_ballot(cfg: Config, t: World, s: BallotState, v: Voter) -> bool {
    let r = (s.report)(v)->Some_0;
    &&& forall|c: Cmd|
        (#[trigger] (s.entries)(c)) is Some && (s.entries)(c)->Some_0.commit ==> t.decided(
            cfg,
            Item { cmd: c, what: (s.entries)(c)->Some_0.what },
        )
    &&& (s.report)(v) is Some ==> forall|c: Cmd| #[trigger]
        (r.ph)(c) is Commit ==> t.decided(cfg, Item { cmd: c, what: (r.what)(c) })
}

/// What a world has as decided is.
proof fn lemma_knows_itself(cfg: Config, t: World, v: Voter)
    requires
        sound(cfg, t),
    ensures
        knows(cfg, t, t, v),
{
    assert(voter_ok(cfg, t, v));
    assert forall|c: Cmd| #[trigger] (t.v(v).rec)(c).ph is Commit implies t.decided(
        cfg,
        Item { cmd: c, what: (t.v(v).rec)(c).what },
    ) by {
        assert(record_ok(cfg, t, v, c));
        lemma_commits_decided(cfg, t, v, c);
    }
    assert forall|c: Cmd|
        (#[trigger] (t.v(v).copy)(c)) is Some && (t.v(v).copy)(c)->Some_0.commit implies t.decided(
        cfg,
        Item { cmd: c, what: (t.v(v).copy)(c)->Some_0.what },
    ) by {
        assert(record_ok(cfg, t, v, c));
    }
    assert forall|b: Ballot| (cfg.leader)(b) == v implies #[trigger] knows_ballot(
        cfg,
        t,
        t.b(b),
        v,
    ) by {
        lemma_ballot_decided(cfg, t, b);
    }
}

/// So are the entries at COMMIT of every ballot, and what is reported so.
proof fn lemma_ballot_decided(cfg: Config, t: World, b: Ballot)
    requires
        sound(cfg, t),
    ensures
        forall|v: Voter| #[trigger] knows_ballot(cfg, t, t.b(b), v),
{
    let s = t.b(b);
    assert(ballot_ok(cfg, t, b));
    assert forall|c: Cmd|
        (#[trigger] (s.entries)(c)) is Some && (s.entries)(c)->Some_0.commit implies t.decided(
        cfg,
        Item { cmd: c, what: (s.entries)(c)->Some_0.what },
    ) by {
        assert(entry_ok(cfg, t, b, c));
    }
    assert forall|v: Voter| #[trigger] knows_ballot(cfg, t, t.b(b), v) by {
        let r = (s.report)(v)->Some_0;
        if (s.report)(v) is Some {
            assert(report_ok(cfg, t, b, v));
            assert forall|c: Cmd| #[trigger] (r.ph)(c) is Commit implies t.decided(
                cfg,
                Item { cmd: c, what: (r.what)(c) },
            ) by {
                assert(report_entry_ok(cfg, t, v, r, c));
            }
        }
    }
}

/// A step in memory adds nothing to it that is not decided.
proof fn lemma_knows_more(cfg: Config, t: World, m: World, v: Voter, k: Step)
    requires
        sound(cfg, t),
        sound(cfg, m),
        extends(t, m, v),
        leaves(cfg, t, m, v),
        knows(cfg, t, m, v),
        owner(cfg, k) == v,
        !(k is Restart),
        can(cfg, m, k),
        k is Learn ==> t.chosen(cfg, m.v(v).sync, k->Learn_c),
    ensures
        knows(cfg, t, after(cfg, m, k), v),
{
    let n = after(cfg, m, k);
    let (s, r) = (m.v(v), n.v(v));
    assert(voter_ok(cfg, m, v));
    assert forall|c: Cmd| #[trigger] (r.rec)(c).ph is Commit implies t.decided(
        cfg,
        Item { cmd: c, what: (r.rec)(c).what },
    ) by {
        if (r.rec)(c) != (s.rec)(c) {
            match k {
                Step::Learn { .. } => {
                    assert((t.b(s.sync).prop)(c) is Some);
                    assert(t.decided_at(cfg, s.sync, Item { cmd: c, what: (r.rec)(c).what }));
                },
                Step::CatchUp { from, .. } => {
                    assert(voter_ok(cfg, m, from));
                    lemma_executed_rows(cfg, t, from);
                    assert(t.decided(cfg, t.v(from).exec[s.rows.len() as int]));
                },
                Step::InstallEntry { .. } => {
                    assert(record_ok(cfg, m, v, c));
                    assert((s.copy)(c) is Some);
                },
                _ => {},
            }
        } else {
            assert((s.rec)(c).ph is Commit);
        }
    }
    assert forall|c: Cmd|
        (#[trigger] (r.copy)(c)) is Some && (r.copy)(c)->Some_0.commit implies t.decided(
        cfg,
        Item { cmd: c, what: (r.copy)(c)->Some_0.what },
    ) by {
        if let Step::Install { b, .. } = k {
            let e = (m.b(b).entries)(c);
            if e is Some {
                if (cfg.leader)(b) == v {
                    assert(knows_ballot(cfg, t, m.b(b), v));
                } else {
                    lemma_ballot_decided(cfg, t, b);
                    assert(m.b(b).entries == t.b(b).entries);
                    assert(knows_ballot(cfg, t, t.b(b), v));
                }
            } else {
                assert(merges(s, m.b(b).selection(), c));
                assert(record_ok(cfg, m, v, c));
                if (s.pending)(c) && (s.copy)(c)->Some_0.commit {
                    assert((s.copy)(c) is Some);
                } else {
                    assert((s.rec)(c).ph is Commit);
                }
            }
        } else {
            assert(r.copy == s.copy);
        }
    }
    assert forall|b: Ballot| (cfg.leader)(b) == v implies #[trigger] knows_ballot(
        cfg,
        t,
        n.b(b),
        v,
    ) by {
        assert(knows_ballot(cfg, t, m.b(b), v));
        match k {
            Step::Select { b: h, q, source, s: y } => {
                lemma_selects_decided(cfg, t, m, v, h, q, source, y);
            },
            Step::Promise { b: h, out, .. } => {
                if h == b {
                    let p = s.report(out);
                    assert((n.b(b).report)(v) == Some(p));
                    assert forall|c: Cmd| #[trigger] (p.ph)(c) is Commit implies t.decided(
                        cfg,
                        Item { cmd: c, what: (p.what)(c) },
                    ) by {
                        assert(record_ok(cfg, m, v, c));
                        lemma_executed_rows(cfg, m, v);
                        assert((s.rec)(c).ph is Commit || (s.copy)(c) is Some);
                    }
                }
            },
            _ => {},
        }
    }
}

/// What a selection has at COMMIT.
proof fn lemma_selects_decided(
    cfg: Config,
    t: World,
    m: World,
    v: Voter,
    b: Ballot,
    q: Set<Voter>,
    source: Ballot,
    s: Selection,
)
    requires
        sound(cfg, t),
        sound(cfg, m),
        leaves(cfg, t, m, v),
        knows(cfg, t, m, v),
        v == (cfg.leader)(b),
        can(cfg, m, Step::Select { b, q, source, s }),
    ensures
        forall|c: Cmd|
            (#[trigger] (s.entries)(c)) is Some && (s.entries)(c)->Some_0.commit ==> t.decided(
                cfg,
                Item { cmd: c, what: (s.entries)(c)->Some_0.what },
            ),
{
    let r = Reading { reports: m.b(b).report, q, source, who: m.v(v) };
    assert forall|c: Cmd|
        (#[trigger] (s.entries)(c)) is Some && (s.entries)(c)->Some_0.commit implies t.decided(
        cfg,
        Item { cmd: c, what: (s.entries)(c)->Some_0.what },
    ) by {
        let e = (s.entries)(c)->Some_0;
        assert(r.entry(cfg, c, (s.entries)(c)));
        if r.committed(c) {
            let x = choose|x: Voter| #[trigger] r.commit_copy(x, c) && (r.of(x).what)(c) == e.what;
            assert(r.q.contains(x));
            if x != v {
                assert((m.b(b).report)(x) == (t.b(b).report)(x));
                lemma_ballot_decided(cfg, t, b);
                assert(knows_ballot(cfg, t, t.b(b), x));
            } else {
                assert(knows_ballot(cfg, t, m.b(b), v));
            }
        } else {
            assert(voter_ok(cfg, m, v));
            if runs(r.who.exec, c) {
                let i = choose|i: int|
                    0 <= i < r.who.exec.len() && r.who.exec[i] == (Item { cmd: c, what: e.what });
                assert(r.who.rows[i] == r.who.exec[i]);
                assert((r.who.rec)(c).ph is Commit);
            }
        }
    }
}

// ---- The system with journals ----
/// What holds of it after every move.
pub open spec fn stored_ok(cfg: Config, s: Stored) -> bool {
    &&& sound(cfg, s.w)
    &&& forall|v: Voter| #[trigger] queue_ok(cfg, s, v)
}

/// What holds of the queue of `v`: its own steps, no restart, each possible
/// after the one before, and a memory that knows only what was decided.
pub open spec fn queue_ok(cfg: Config, s: Stored, v: Voter) -> bool {
    &&& owned(cfg, v, (s.queue)(v))
    &&& runnable(cfg, s.w, (s.queue)(v))
    &&& knows(cfg, s.w, s.memory(cfg, v), v)
}

/// What the journals hold went one step on, or not at all.
pub open spec fn follows_model(cfg: Config, s: Stored, r: Stored) -> bool {
    r.w == s.w || exists|k: Step| #[trigger] step(cfg, s.w, r.w, k)
}

/// What a voter knows, the others' steps leave alone.
proof fn lemma_still_knows(cfg: Config, v: Voter, t: World, u: World, m: World, n: World)
    requires
        sound(cfg, t),
        sound(cfg, u),
        grows(t, u),
        knows(cfg, t, m, v),
        n.v(v) == m.v(v),
        forall|b: Ballot| (cfg.leader)(b) == v ==> #[trigger] sees_at(cfg, v, m, n, b),
    ensures
        knows(cfg, u, n, v),
{
    lemma_voters_accept(cfg, u);
    lemma_grows(cfg, t, u);
    assert forall|b: Ballot| (cfg.leader)(b) == v implies #[trigger] knows_ballot(
        cfg,
        u,
        n.b(b),
        v,
    ) by {
        assert(sees_at(cfg, v, m, n, b));
        assert(knows_ballot(cfg, t, m.b(b), v));
        assert(n.b(b).entries == n.b(b).selection().entries);
        assert(m.b(b).entries == m.b(b).selection().entries);
    }
}

/// The queue of a voter that did not move.
proof fn lemma_queue_stays(cfg: Config, s: Stored, r: Stored, k: Step, v: Voter)
    requires
        stored_ok(cfg, s),
        step(cfg, s.w, r.w, k),
        owner(cfg, k) != v,
        (r.queue)(v) == (s.queue)(v),
    ensures
        queue_ok(cfg, r, v),
{
    let q = (s.queue)(v);
    assert(queue_ok(cfg, s, v));
    lemma_others_go_on(cfg, s.w, r.w, k, v);
    lemma_queue_after(cfg, v, s.w, r.w, q);
    theorem_step_keeps(cfg, s.w, r.w, k);
    lemma_still_knows(cfg, v, s.w, r.w, s.memory(cfg, v), r.memory(cfg, v));
}

/// Of a move, the journals see one step of the model or nothing.
pub proof fn theorem_move_is_a_step(cfg: Config, s: Stored, r: Stored, m: Move)
    requires
        stored_ok(cfg, s),
        moves(cfg, s, r, m),
    ensures
        stored_ok(cfg, r),
        follows_model(cfg, s, r),
{
    match m {
        Move::Take { k } => {
            let v = owner(cfg, k);
            let q = (s.queue)(v);
            assert(queue_ok(cfg, s, v));
            lemma_ahead(cfg, s.w, q, v);
            lemma_append(cfg, s.w, q, k);
            lemma_knows_more(cfg, s.w, s.memory(cfg, v), v, k);
            assert forall|x: Voter| #[trigger] queue_ok(cfg, r, x) by {
                assert(queue_ok(cfg, s, x));
            }
        },
        Move::Write { v } => {
            let q = (s.queue)(v);
            let k = redone(s.w, q[0]);
            assert(queue_ok(cfg, s, v));
            assert(step(cfg, s.w, r.w, k));
            theorem_step_keeps(cfg, s.w, r.w, k);
            lemma_still_knows(cfg, v, s.w, r.w, s.memory(cfg, v), r.memory(cfg, v));
            assert forall|x: Voter| #[trigger] queue_ok(cfg, r, x) by {
                if x != v {
                    lemma_queue_stays(cfg, s, r, k, x);
                }
            }
        },
        Move::Send { v, i } => {
            let q = (s.queue)(v);
            let k = q[i];
            let (b, c, what) = (k->Propose_b, k->Propose_c, k->Propose_what);
            assert(queue_ok(cfg, s, v));
            lemma_sendable(cfg, v, s.w, q, i);
            assert(step(cfg, s.w, r.w, k));
            theorem_step_keeps(cfg, s.w, r.w, k);
            assert(owner(cfg, q[i]) == v);
            assert(sent(cfg, v, s.w, r.w, b, c, what));
            lemma_queue_sent(cfg, v, s.w, r.w, q, i);
            lemma_still_knows(cfg, v, s.w, r.w, s.memory(cfg, v), r.memory(cfg, v));
            assert forall|x: Voter| #[trigger] queue_ok(cfg, r, x) by {
                if x != v {
                    lemma_queue_stays(cfg, s, r, k, x);
                }
            }
        },
        Move::Crash { v } => {
            let k = Step::Restart { v };
            assert(step(cfg, s.w, r.w, k));
            theorem_step_keeps(cfg, s.w, r.w, k);
            lemma_knows_itself(cfg, r.w, v);
            assert forall|x: Voter| #[trigger] queue_ok(cfg, r, x) by {
                if x != v {
                    lemma_queue_stays(cfg, s, r, k, x);
                }
            }
        },
    }
}

// ---- A run ----
/// A run of the system with journals from its start.
pub open spec fn stored_run(cfg: Config, run: Seq<Stored>) -> bool {
    &&& cfg.valid()
    &&& run.len() > 0
    &&& run[0] == start(cfg)
    &&& forall|i: int| 0 <= i < run.len() - 1 ==> #[trigger] stored_moved(cfg, run, i)
}

/// The `i`th move of the run is one.
pub open spec fn stored_moved(cfg: Config, run: Seq<Stored>, i: int) -> bool {
    exists|m: Move| #[trigger] moves(cfg, run[i], run[i + 1], m)
}

/// Every state of a run is in order.
pub proof fn lemma_stored(cfg: Config, run: Seq<Stored>, i: int)
    requires
        stored_run(cfg, run),
        0 <= i < run.len(),
    ensures
        stored_ok(cfg, run[i]),
        i > 0 ==> follows_model(cfg, run[i - 1], run[i]),
    decreases i,
{
    if i == 0 {
        lemma_sound_first(cfg);
        assert forall|v: Voter| #[trigger] queue_ok(cfg, run[0], v) by {
            lemma_knows_itself(cfg, init(cfg), v);
        }
    } else {
        lemma_stored(cfg, run, i - 1);
        assert(stored_moved(cfg, run, i - 1));
        let m = choose|m: Move| #[trigger] moves(cfg, run[i - 1], run[i], m);
        theorem_move_is_a_step(cfg, run[i - 1], run[i], m);
    }
}

/// What the journals hold, and the voters have seen, takes the steps of the
/// system without journals: `at[i]` is the place in `steps`, a run of it, of
/// what they hold after `i` moves. So every theorem of [`super::runs`] is one
/// about this system too.
pub proof fn theorem_journals_run_the_model(cfg: Config, run: Seq<Stored>) -> (r: (
    Seq<World>,
    Seq<int>,
))
    requires
        stored_run(cfg, run),
    ensures
        runs_from_start(cfg, r.0),
        r.1.len() == run.len(),
        forall|i: int|
            0 <= i < run.len() ==> 0 <= #[trigger] r.1[i] < r.0.len() && r.0[r.1[i]] == run[i].w,
        forall|i: int, j: int| 0 <= i <= j < run.len() ==> #[trigger] r.1[i] <= #[trigger] r.1[j],
    decreases run.len(),
{
    let n = run.len() - 1;
    lemma_stored(cfg, run, n);
    if n == 0 {
        (seq![init(cfg)], seq![0int])
    } else {
        let before = run.drop_last();
        assert forall|i: int| 0 <= i < before.len() - 1 implies #[trigger] stored_moved(
            cfg,
            before,
            i,
        ) by {
            assert(stored_moved(cfg, run, i));
            let m = choose|m: Move| #[trigger] moves(cfg, run[i], run[i + 1], m);
            assert(moves(cfg, before[i], before[i + 1], m));
        }
        let (steps, at) = theorem_journals_run_the_model(cfg, before);
        let k = at[n - 1];
        // The run up to there, and one step more if there was one.
        let short = steps.take(k + 1);
        assert forall|i: int| 0 <= i < short.len() - 1 implies #[trigger] moved(cfg, short, i) by {
            assert(moved(cfg, steps, i));
            let m = choose|m: Step| #[trigger] step(cfg, steps[i], steps[i + 1], m);
            assert(step(cfg, short[i], short[i + 1], m));
        }
        assert forall|i: int| 0 <= i < n implies at[i] <= k by {}
        if run[n].w == run[n - 1].w {
            (short, at.push(k))
        } else {
            let m = choose|m: Step| #[trigger] step(cfg, run[n - 1].w, run[n].w, m);
            let more = short.push(run[n].w);
            assert forall|i: int| 0 <= i < more.len() - 1 implies #[trigger] moved(
                cfg,
                more,
                i,
            ) by {
                if i < k {
                    assert(moved(cfg, short, i));
                    let m = choose|m: Step| #[trigger] step(cfg, short[i], short[i + 1], m);
                    assert(step(cfg, more[i], more[i + 1], m));
                } else {
                    assert(step(cfg, more[i], more[i + 1], m));
                }
            }
            (more, at.push(k + 1))
        }
    }
}

/// What a voter executed in memory is decided by what the journals hold, in
/// this order.
pub proof fn lemma_memory_decided(cfg: Config, s: Stored, v: Voter)
    requires
        stored_ok(cfg, s),
    ensures
        runs_decided(cfg, s.w, s.memory(cfg, v).v(v).exec),
{
    let m = s.memory(cfg, v);
    let exec = m.v(v).exec;
    assert(queue_ok(cfg, s, v));
    lemma_ahead(cfg, s.w, (s.queue)(v), v);
    lemma_executed_rows(cfg, m, v);
    assert(voter_ok(cfg, m, v));
    lemma_voters_accept(cfg, m);
    assert forall|i: int| 0 <= i < exec.len() implies s.w.decided(cfg, #[trigger] exec[i]) by {
        assert(m.v(v).rows[i] == exec[i]);
        assert(m.v(v).commits(m.v(v).rows[i].cmd));
    }
}

/// Once decided in some order, so for the rest of the run.
pub proof fn lemma_stored_grows(cfg: Config, run: Seq<Stored>, i: int, j: int, e: Seq<Item>)
    requires
        stored_run(cfg, run),
        0 <= i <= j < run.len(),
        runs_decided(cfg, run[i].w, e),
    ensures
        runs_decided(cfg, run[j].w, e),
    decreases j - i,
{
    if i < j {
        lemma_stored_grows(cfg, run, i, j - 1, e);
        lemma_stored(cfg, run, j - 1);
        lemma_stored(cfg, run, j);
        let (t, u) = (run[j - 1].w, run[j].w);
        if u != t {
            let k = choose|k: Step| #[trigger] step(cfg, t, u, k);
            theorem_step_keeps(cfg, t, u, k);
            lemma_voters_accept(cfg, u);
            lemma_grows(cfg, t, u);
        }
    }
}

/// All voters execute one order in memory too: whatever two of them had
/// executed, at any two times, also if a crash took it back since, one starts
/// with the other. A result may leave when its command executed, before the
/// journal has the execution (task-d90).
pub proof fn theorem_all_execute_one_order_in_memory(
    cfg: Config,
    run: Seq<Stored>,
    i: int,
    j: int,
    v: Voter,
    w: Voter,
)
    requires
        stored_run(cfg, run),
        0 <= i <= j < run.len(),
    ensures
        ({
            let a = run[i].memory(cfg, v).v(v).exec;
            let b = run[j].memory(cfg, w).v(w).exec;
            a.is_prefix_of(b) || b.is_prefix_of(a)
        }),
{
    let a = run[i].memory(cfg, v).v(v).exec;
    let b = run[j].memory(cfg, w).v(w).exec;
    lemma_stored(cfg, run, i);
    lemma_stored(cfg, run, j);
    lemma_memory_decided(cfg, run[i], v);
    lemma_memory_decided(cfg, run[j], w);
    lemma_stored_grows(cfg, run, i, j, a);
    if a.len() <= b.len() {
        theorem_one_order(cfg, run[j].w, a, b);
    } else {
        theorem_one_order(cfg, run[j].w, b, a);
    }
}

} // verus!
