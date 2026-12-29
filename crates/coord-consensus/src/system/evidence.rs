//! What a vote says of its voter, and what an acceptance says of what the
//! command depends on: the part of the invariant that the order check rests on.
use super::facts::*;
use super::growth::*;
use super::invariant::*;
use super::model::*;
use super::orders::*;
use vstd::prelude::*;

verus! {

impl BallotState {
    /// The selection took the command over, or left it out as decided.
    pub open spec fn took_over(self, c: Cmd) -> bool {
        runs(self.order.take(self.base as int), c)
    }
}

/// The voter settled all of these.
pub open spec fn all_settled(s: VoterState, deps: Set<Cmd>) -> bool {
    forall|d: Cmd| #[trigger] deps.contains(d) ==> s.settled(d)
}

/// A voter still has a record of whatever its votes at the ballot it follows
/// depend on, or executed it.
pub open spec fn had_ok(t: World, v: Voter, c: Cmd) -> bool {
    let b = t.b(t.v(v).sync);
    (b.vote)(v, c) is Some ==> forall|d: Cmd| #[trigger]
        (b.vote)(v, c)->Some_0.deps.contains(d) ==> t.v(v).had(d)
}

/// A voter settled all that an entry of its Sync depends on, once it installed
/// the entry.
pub open spec fn installed_ok(cfg: Config, t: World, v: Voter, e: Cmd) -> bool {
    let s = t.v(v);
    let b = t.b(s.sync);
    (b.entries)(e) is Some && !(s.pending)(e) ==> all_settled(s, (b.entries)(e)->Some_0.what.deps)
        || t.over(cfg, s.sync)
}

/// ... So it did of every entry once it voted there.
pub open spec fn voted_ok(cfg: Config, t: World, v: Voter, c: Cmd, e: Cmd) -> bool {
    let s = t.v(v);
    let b = t.b(s.sync);
    (b.vote)(v, c) is Some && (b.entries)(e) is Some ==> all_settled(
        s,
        (b.entries)(e)->Some_0.what.deps,
    ) || t.over(cfg, s.sync)
}

/// Who accepted what the leader of the ballot it follows proposed settled all
/// that the command depends on.
pub open spec fn accepted_ok(t: World, v: Voter, c: Cmd) -> bool {
    let s = t.v(v);
    let b = t.b(s.sync);
    (b.acc)(c).contains(v) && (b.entries)(c) is None ==> all_settled(s, (b.prop)(c)->Some_0.deps)
}

/// `f` puts each command that `v` voted for after those of its votes that the
/// vote depends on, and all of them below `n`.
pub open spec fn ranked_by(b: BallotState, v: Voter, f: spec_fn(Cmd) -> nat, n: nat) -> bool {
    &&& forall|c: Cmd| (#[trigger] (b.vote)(v, c)) is Some ==> f(c) < n
    &&& forall|c: Cmd, d: Cmd|
        (#[trigger] (b.vote)(v, c)) is Some && (#[trigger] (b.vote)(v, d)) is Some && (b.vote)(
            v,
            c,
        )->Some_0.deps.contains(d) ==> f(d) < f(c)
}

/// A voter's votes at a ballot go round in no circle.
pub open spec fn ranked(b: BallotState, v: Voter) -> bool {
    exists|f: spec_fn(Cmd) -> nat, n: nat| #[trigger] ranked_by(b, v, f, n)
}

/// A voter's record of a vote is what it voted for. A leader votes for
/// nothing but its proposals while it leads, and no voter for what the selection took over.
pub open spec fn vote_ok(cfg: Config, t: World, v: Voter, c: Cmd) -> bool {
    let h = t.v(v).sync;
    t.v(v).votes(c) ==> {
        &&& (t.b(h).vote)(v, c) == Some((t.v(v).rec)(c).what)
        &&& v == (cfg.leader)(h) ==> t.b(h).deposed || (t.b(h).vote)(v, c) == (t.b(h).prop)(c)
        &&& !t.b(h).took_over(c) || t.over(cfg, h)
    }
}

/// A voter that follows a ballot executed what its selection left out.
pub open spec fn gap_ok(cfg: Config, t: World, v: Voter, k: int) -> bool {
    let h = t.v(v).sync;
    t.b(h).is_gap(k) && v != (cfg.leader)(h) ==> runs(t.v(v).exec, t.b(h).order[k].cmd) || t.over(
        cfg,
        h,
    )
}

/// The report shows all of these.
pub open spec fn all_shown(cfg: Config, r: Report, deps: Set<Cmd>) -> bool {
    forall|d: Cmd| #[trigger] deps.contains(d) ==> r.shows(cfg.window, d)
}

/// The same, of what a report says of what its voter's votes depend on.
pub open spec fn reported_had_ok(cfg: Config, t: World, h: Ballot, v: Voter, c: Cmd) -> bool {
    let r = (t.b(h).report)(v)->Some_0;
    let b = t.b(r.sync);
    (t.b(h).report)(v) is Some && (b.vote)(v, c) is Some ==> forall|d: Cmd| #[trigger]
        (b.vote)(v, c)->Some_0.deps.contains(d) ==> r.shows(cfg.window, d) || (r.ph)(d) is Pre
}

/// ... of what the entries of the Sync that it voted under depend on.
pub open spec fn reported_voted_ok(
    cfg: Config,
    t: World,
    h: Ballot,
    v: Voter,
    c: Cmd,
    e: Cmd,
) -> bool {
    let r = (t.b(h).report)(v)->Some_0;
    let b = t.b(r.sync);
    (t.b(h).report)(v) is Some && (b.vote)(v, c) is Some && (b.entries)(e) is Some ==> all_shown(
        cfg,
        r,
        (b.entries)(e)->Some_0.what.deps,
    ) || t.over(cfg, r.sync)
}

/// ... of what the proposals that it accepted depend on.
pub open spec fn reported_accepted_ok(cfg: Config, t: World, h: Ballot, v: Voter, c: Cmd) -> bool {
    let r = (t.b(h).report)(v)->Some_0;
    let b = t.b(r.sync);
    (t.b(h).report)(v) is Some && (b.acc)(c).contains(v) && (b.entries)(c) is None ==> all_shown(
        cfg,
        r,
        (b.prop)(c)->Some_0.deps,
    )
}

/// ... and of its voter.
pub open spec fn reported_vote_ok(cfg: Config, t: World, h: Ballot, v: Voter, c: Cmd) -> bool {
    let r = (t.b(h).report)(v)->Some_0;
    (t.b(h).report)(v) is Some && (r.vote)(c) ==> {
        &&& (t.b(r.sync).vote)(v, c) == Some((r.what)(c))
        &&& v == (cfg.leader)(r.sync) ==> t.b(r.sync).deposed || (t.b(r.sync).vote)(v, c) == (t.b(
            r.sync,
        ).prop)(c)
        &&& !t.b(r.sync).took_over(c) || t.over(cfg, r.sync)
    }
}

/// ... and what the ballot it follows left out: it decided that.
pub open spec fn reported_gap_ok(cfg: Config, t: World, h: Ballot, v: Voter, k: int) -> bool {
    let r = (t.b(h).report)(v)->Some_0;
    let c = t.b(r.sync).order[k].cmd;
    (t.b(h).report)(v) is Some && t.b(r.sync).is_gap(k) ==> (r.ph)(c) is Commit || forgot(
        r.exec,
        cfg.window,
        c,
    ) || t.over(cfg, r.sync)
}

/// All of it.
pub open spec fn evidence(cfg: Config, t: World) -> bool {
    &&& forall|v: Voter, c: Cmd| #[trigger] had_ok(t, v, c)
    &&& forall|v: Voter, e: Cmd| #[trigger] installed_ok(cfg, t, v, e)
    &&& forall|v: Voter, c: Cmd, e: Cmd| #[trigger] voted_ok(cfg, t, v, c, e)
    &&& forall|v: Voter, c: Cmd| #[trigger] accepted_ok(t, v, c)
    &&& forall|b: Ballot, v: Voter| #[trigger] ranked(t.b(b), v)
    &&& forall|v: Voter, c: Cmd| #[trigger] vote_ok(cfg, t, v, c)
    &&& forall|v: Voter, k: int| #[trigger] gap_ok(cfg, t, v, k)
    &&& forall|h: Ballot, v: Voter, c: Cmd| #[trigger] reported_had_ok(cfg, t, h, v, c)
    &&& forall|h: Ballot, v: Voter, c: Cmd, e: Cmd| #[trigger] reported_voted_ok(cfg, t, h, v, c, e)
    &&& forall|h: Ballot, v: Voter, c: Cmd| #[trigger] reported_accepted_ok(cfg, t, h, v, c)
    &&& forall|h: Ballot, v: Voter, c: Cmd| #[trigger] reported_vote_ok(cfg, t, h, v, c)
    &&& forall|h: Ballot, v: Voter, k: int| #[trigger] reported_gap_ok(cfg, t, h, v, k)
}

/// The invariant with it: what every step keeps.
pub open spec fn sound(cfg: Config, t: World) -> bool {
    inv(cfg, t) && evidence(cfg, t)
}

/// What a step is given.
pub open spec fn taken_step(cfg: Config, t: World, u: World, k: Step) -> bool {
    &&& sound(cfg, t)
    &&& inv(cfg, u)
    &&& grows(t, u)
    &&& step(cfg, t, u, k)
}

/// The step is this vote.
pub open spec fn votes_now(t: World, u: World, k: Step, h: Ballot, v: Voter, c: Cmd) -> bool {
    match k {
        Step::PreAccept { v: w, b, c: d, what, path, voted } => {
            &&& w == v && b == h && d == c && voted
            &&& t.v(v).sync == h && (t.b(h).vote)(v, c) is None && may_vote_for(t.v(v), h, what)
            &&& (t.v(v).rec)(c).ph is None && !runs(t.v(v).exec, c)
            &&& (u.b(h).vote)(v, c) == Some(what) && (u.b(h).path)(v, c) == path
        },
        _ => false,
    }
}

/// Only a vote changes the votes.
proof fn lemma_votes_stay(cfg: Config, t: World, u: World, k: Step, h: Ballot, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        (u.b(h).vote)(v, c) == (t.b(h).vote)(v, c) && (u.b(h).path)(v, c) == (t.b(h).path)(v, c)
            || votes_now(t, u, k, h, v, c),
{
    match k {
        Step::PreAccept { v: w, b, c: d, .. } => {
            assert(voter_ok(cfg, t, w));
            assert(record_ok(cfg, t, w, d));
        },
        _ => {},
    }
}

/// What a voter settled stays so for as long as it follows the ballot.
proof fn lemma_settled_stays(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
        u.v(v).sync == t.v(v).sync,
        t.v(v).settled(c),
    ensures
        u.v(v).settled(c),
{
    if let Step::Execute { v: w, c: d } = k {
        if w == v {
            lemma_runs_push(t.v(v).exec, Item { cmd: d, what: (t.v(v).rec)(d).what });
        }
    }
}

/// A voter executes only more.
proof fn lemma_exec_stays(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
        runs(t.v(v).exec, c),
    ensures
        runs(u.v(v).exec, c),
{
    if let Step::Execute { v: w, c: d } = k {
        if w == v {
            lemma_runs_push(t.v(v).exec, Item { cmd: d, what: (t.v(v).rec)(d).what });
        }
    }
}

/// What a ballot took over stays.
proof fn lemma_base_stays(cfg: Config, t: World, u: World, k: Step, h: Ballot)
    requires
        taken_step(cfg, t, u, k),
        t.b(h).bound,
    ensures
        u.b(h).bound,
        u.b(h).entries == t.b(h).entries,
        u.b(h).base == t.b(h).base,
        u.b(h).order.take(u.b(h).base as int) == t.b(h).order.take(t.b(h).base as int),
        forall|c: Cmd| u.b(h).took_over(c) == #[trigger] t.b(h).took_over(c),
        forall|i: int| #[trigger] u.b(h).is_gap(i) == t.b(h).is_gap(i),
        forall|i: int| 0 <= i < t.b(h).base ==> #[trigger] u.b(h).order[i] == t.b(h).order[i],
        t.over(cfg, h) ==> u.over(cfg, h),
{
    lemma_voters_accept(cfg, u);
    lemma_grows(cfg, t, u);
    assert(grows_ballot(t, u, h));
    let (a, b) = (t.b(h).order.take(t.b(h).base as int), u.b(h).order.take(u.b(h).base as int));
    assert(ballot_ok(cfg, u, h));
    assert(a =~= b);
    assert forall|i: int| 0 <= i < t.b(h).base implies #[trigger] u.b(h).order[i] == t.b(
        h,
    ).order[i] by {
        assert(a[i] == b[i]);
    }
}

/// What a voter had it has for as long as it follows the ballot.
proof fn lemma_had_stays(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
        u.v(v).sync == t.v(v).sync,
        t.v(v).had(c),
    ensures
        u.v(v).had(c),
{
    if runs(t.v(v).exec, c) {
        lemma_exec_stays(cfg, t, u, k, v, c);
    }
}

/// So it is with all of these.
proof fn lemma_all_settled_stay(cfg: Config, t: World, u: World, k: Step, v: Voter, deps: Set<Cmd>)
    requires
        taken_step(cfg, t, u, k),
        u.v(v).sync == t.v(v).sync,
        all_settled(t.v(v), deps),
    ensures
        all_settled(u.v(v), deps),
{
    assert forall|d: Cmd| #[trigger] deps.contains(d) implies u.v(v).settled(d) by {
        lemma_settled_stays(cfg, t, u, k, v, d);
    }
}

/// A voter did nothing at a ballot before it follows it.
proof fn lemma_new_ballot(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
        u.v(v).sync != t.v(v).sync,
    ensures
        (u.b(u.v(v).sync).vote)(v, c) is None,
        !(u.b(u.v(v).sync).acc)(c).contains(v),
{
    let h = u.v(v).sync;
    assert(grows_voter(t, u, v));
    assert(acc_ok(cfg, t, h, c, v));
    lemma_votes_stay(cfg, t, u, k, h, v, c);
    assert(k is Install);
}

/// A step keeps what a voter's votes say of it.
proof fn lemma_had_votes(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        had_ok(u, v, c),
{
    let h = u.v(v).sync;
    if h != t.v(v).sync {
        lemma_new_ballot(cfg, t, u, k, v, c);
    } else if (u.b(h).vote)(v, c) is Some {
        lemma_votes_stay(cfg, t, u, k, h, v, c);
        assert(had_ok(t, v, c));
        assert forall|d: Cmd| #[trigger] (u.b(h).vote)(v, c)->Some_0.deps.contains(d) implies u.v(
            v,
        ).had(d) by {
            assert(t.v(v).had(d));
            lemma_had_stays(cfg, t, u, k, v, d);
        }
    }
}

/// What a voter committed of its Sync's entries has all it depends on
/// committed too.
proof fn lemma_committed_entry(cfg: Config, t: World, v: Voter, e: Cmd)
    requires
        inv(cfg, t),
        t.v(v).commits(e),
        (t.b(t.v(v).sync).entries)(e) is Some,
        !t.over(cfg, t.v(v).sync),
    ensures
        all_settled(t.v(v), (t.b(t.v(v).sync).entries)(e)->Some_0.what.deps),
{
    let s = t.v(v);
    let b = t.b(s.sync);
    let y = Item { cmd: e, what: (s.rec)(e).what };
    let z = Item { cmd: e, what: (b.entries)(e)->Some_0.what };
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, e));
    lemma_grounded_decided(cfg, t, y);
    lemma_decided_there(cfg, t, s.sync, y);
    assert(ballot_ok(cfg, t, s.sync));
    lemma_same_place(b.order, y, z);
    assert forall|d: Cmd| #[trigger] z.what.deps.contains(d) implies s.settled(d) by {
        assert(commits_deps(t, v, e, d));
    }
}

/// A step keeps what a voter's installed entries say of it.
proof fn lemma_installed_stay(cfg: Config, t: World, u: World, k: Step, v: Voter, e: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        installed_ok(cfg, u, v, e),
{
    let h = u.v(v).sync;
    if (u.b(h).entries)(e) is Some && !(u.v(v).pending)(e) && !u.over(cfg, h) {
        assert(voter_ok(cfg, t, v));
        assert(voter_ok(cfg, u, v));
        assert(record_ok(cfg, t, v, e));
        assert(record_ok(cfg, u, v, e));
        if u.v(v).commits(e) {
            lemma_committed_entry(cfg, u, v, e);
        } else if h == t.v(v).sync {
            let deps = (t.b(h).entries)(e)->Some_0.what.deps;
            lemma_base_stays(cfg, t, u, k, h);
            assert(installed_ok(cfg, t, v, e));
            if !(t.v(v).pending)(e) {
                lemma_all_settled_stay(cfg, t, u, k, v, deps);
            } else {
                assert(k is InstallEntry);
                assert(all_settled(t.v(v), deps));
                lemma_all_settled_stay(cfg, t, u, k, v, deps);
            }
        } else {
            assert(k is Install);
            lemma_executed_rows(cfg, u, v);
            assert(!runs(u.v(v).exec, e));
        }
    }
}

/// ... and what its votes say of the entries.
proof fn lemma_voted_stay(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd, e: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        voted_ok(cfg, u, v, c, e),
{
    let h = u.v(v).sync;
    if h != t.v(v).sync {
        lemma_new_ballot(cfg, t, u, k, v, c);
    } else if (u.b(h).vote)(v, c) is Some && (u.b(h).entries)(e) is Some && !u.over(cfg, h) {
        assert(voter_ok(cfg, t, v));
        lemma_base_stays(cfg, t, u, k, h);
        lemma_votes_stay(cfg, t, u, k, h, v, c);
        assert(voted_ok(cfg, t, v, c, e));
        assert(installed_ok(cfg, t, v, e));
        lemma_all_settled_stay(cfg, t, u, k, v, (t.b(h).entries)(e)->Some_0.what.deps);
    }
}

/// ... and what its acceptances do.
proof fn lemma_accepted_stay(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        accepted_ok(u, v, c),
{
    let h = u.v(v).sync;
    if h != t.v(v).sync {
        lemma_new_ballot(cfg, t, u, k, v, c);
    } else if (u.b(h).acc)(c).contains(v) && (u.b(h).entries)(c) is None {
        assert(voter_ok(cfg, t, v));
        lemma_base_stays(cfg, t, u, k, h);
        assert(accepted_ok(t, v, c));
        assert(acc_ok(cfg, t, h, c, v));
        assert(grows_ballot(t, u, h));
        assert(record_ok(cfg, t, v, c));
        lemma_all_settled_stay(cfg, t, u, k, v, (t.b(h).prop)(c)->Some_0.deps);
    }
}

/// A vote goes after all those before it.
proof fn lemma_ranked_stay(cfg: Config, t: World, u: World, k: Step, h: Ballot, v: Voter)
    requires
        taken_step(cfg, t, u, k),
    ensures
        ranked(u.b(h), v),
{
    let (s, r) = (t.b(h), u.b(h));
    assert(ranked(s, v));
    let (f, n) = choose|f: spec_fn(Cmd) -> nat, n: nat| #[trigger] ranked_by(s, v, f, n);
    assert forall|c: Cmd| #[trigger]
        (r.vote)(v, c) == (s.vote)(v, c) || votes_now(t, u, k, h, v, c) by {
        lemma_votes_stay(cfg, t, u, k, h, v, c);
    }
    if exists|c: Cmd| #[trigger] votes_now(t, u, k, h, v, c) {
        let c = choose|c: Cmd| #[trigger] votes_now(t, u, k, h, v, c);
        let g = upd(f, c, n);
        assert forall|e: Cmd, d: Cmd|
            (#[trigger] (r.vote)(v, e)) is Some && (#[trigger] (r.vote)(v, d)) is Some && (r.vote)(
                v,
                e,
            )->Some_0.deps.contains(d) implies g(d) < g(e) by {
            if e != c {
                assert((s.vote)(v, e) == (r.vote)(v, e));
                assert(had_ok(t, v, e));
                assert(t.v(v).had(d));
            }
        }
        assert(ranked_by(r, v, g, n + 1));
    } else {
        assert(ranked_by(r, v, f, n));
    }
}

/// ... and that it executed what its ballot's selection left out.
proof fn lemma_gaps_stay(cfg: Config, t: World, u: World, k: Step, v: Voter, i: int)
    requires
        taken_step(cfg, t, u, k),
    ensures
        gap_ok(cfg, u, v, i),
    decreases u.b(u.v(v).sync).base - i,
{
    let h = u.v(v).sync;
    let b = t.b(h);
    if u.b(h).is_gap(i) && v != (cfg.leader)(h) {
        assert(voter_ok(cfg, t, v));
        if h == t.v(v).sync {
            lemma_base_stays(cfg, t, u, k, h);
            assert(gap_ok(cfg, t, v, i));
            if runs(t.v(v).exec, b.order[i].cmd) {
                lemma_exec_stays(cfg, t, u, k, v, b.order[i].cmd);
            }
        } else {
            assert(b.bound);
            lemma_base_stays(cfg, t, u, k, h);
            lemma_gaps_stay(cfg, t, u, k, v, i + 1);
            assert(ballot_ok(cfg, t, h));
            if !u.over(cfg, h) {
                assert(k is Install);
                assert(u.v(v).exec == t.v(v).exec);
                assert(item_ok(b, i));
                assert(item_ok(b, i + 1));
                assert(linked(b.order, i + 1));
                let (c, d) = (b.order[i + 1].cmd, b.order[i].cmd);
                if (b.entries)(c) is Some {
                    assert((b.entries)(c)->Some_0.what.deps.contains(d));
                } else {
                    assert(b.is_gap(i + 1));
                    lemma_executed_before(cfg, t, v, h, i);
                }
            }
        }
    }
}

/// A voter that executed one that a ballot took over executed the one before.
proof fn lemma_executed_before(cfg: Config, t: World, v: Voter, h: Ballot, i: int)
    requires
        inv(cfg, t),
        t.b(h).bound,
        !t.over(cfg, h),
        0 <= i,
        i + 1 < t.b(h).order.len(),
        runs(t.v(v).exec, t.b(h).order[i + 1].cmd),
    ensures
        runs(t.v(v).exec, t.b(h).order[i].cmd),
{
    let e = t.v(v).exec;
    let b = t.b(h);
    let c = b.order[i + 1].cmd;
    lemma_executed_rows(cfg, t, v);
    assert(ballot_ok(cfg, t, h));
    let j = choose|j: int| 0 <= j < e.len() && (#[trigger] e[j]).cmd == c;
    assert(t.decided(cfg, e[j]));
    lemma_decided_there(cfg, t, h, e[j]);
    lemma_same_place(b.order, e[j], b.order[i + 1]);
    assert(linked(b.order, i + 1));
    assert(closed(e, j));
    let x = choose|x: int| 0 <= x < j && (#[trigger] e.take(j)[x]).cmd == b.order[i].cmd;
    assert(e[x].cmd == b.order[i].cmd);
}

/// With nothing decided above a ballot, all that is decided is in its order.
pub proof fn lemma_decided_there(cfg: Config, t: World, h: Ballot, i: Item)
    requires
        inv(cfg, t),
        t.b(h).bound,
        !t.over(cfg, h),
        t.decided(cfg, i),
    ensures
        by(cfg, t, h, i),
        t.b(h).order.contains(i),
{
    let b = choose|b: Ballot| #[trigger] t.decided_at(cfg, b, i);
    if h < b {
        assert(t.chosen(cfg, b, i.cmd));
    }
    assert(by(cfg, t, h, i));
    lemma_by(cfg, t, h, i);
}

/// ... and that its votes are for nothing that the selection took over.
proof fn lemma_votes_ok(cfg: Config, t: World, u: World, k: Step, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        vote_ok(cfg, u, v, c),
{
    let h = u.v(v).sync;
    let b = t.b(h);
    if u.v(v).votes(c) {
        assert(voter_ok(cfg, t, v));
        assert(record_ok(cfg, t, v, c));
        assert(vote_ok(cfg, t, v, c));
        assert(grows_voter(t, u, v));
        lemma_base_stays(cfg, t, u, k, t.v(v).sync);
        assert(h == t.v(v).sync);
        if !t.v(v).votes(c) && b.took_over(c) {
            assert(ballot_ok(cfg, t, h));
            let i = choose|i: int|
                0 <= i < b.base && (#[trigger] b.order.take(b.base as int)[i]).cmd == c;
            assert(b.order[i].cmd == c);
            assert(gap_ok(cfg, t, v, i));
            assert(leader_ok(cfg, t, h));
            assert(!t.v(v).holds(c));
            assert(b.is_gap(i));
        }
    }
}

/// A step after a voter's report changes nothing of what the voter did at the
/// ballot it reported from, but that it installs entries.
proof fn lemma_reported_stays(cfg: Config, t: World, u: World, k: Step, h: Ballot, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
        (u.b(h).report)(v) is Some,
        (t.b(h).report)(v) == (u.b(h).report)(v),
    ensures
        ({
            let (s, r) = (
                t.b((u.b(h).report)(v)->Some_0.sync),
                u.b((u.b(h).report)(v)->Some_0.sync),
            );
            &&& s.bound
            &&& (r.vote)(v, c) == (s.vote)(v, c)
            &&& r.entries == s.entries
            &&& (r.acc)(c).contains(v) && (r.entries)(c) is None ==> (s.acc)(c).contains(v) && (
            r.prop)(c) == (s.prop)(c)
        }),
{
    let g = (u.b(h).report)(v)->Some_0.sync;
    assert(report_ok(cfg, t, h, v));
    lemma_votes_stay(cfg, t, u, k, g, v, c);
    lemma_base_stays(cfg, t, u, k, g);
    assert(acc_ok(cfg, t, g, c, v));
    assert(grows_ballot(t, u, g));
    assert(voter_ok(cfg, t, v));
    assert(record_ok(cfg, t, v, c));
    assert(grows_acc(t, u, g, c));
}

/// A report says what its voter's votes did.
proof fn lemma_reported_had(cfg: Config, t: World, u: World, k: Step, h: Ballot, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        reported_had_ok(cfg, u, h, v, c),
{
    let r = (u.b(h).report)(v)->Some_0;
    if (u.b(h).report)(v) is Some && (u.b(r.sync).vote)(v, c) is Some {
        if (t.b(h).report)(v) == (u.b(h).report)(v) {
            lemma_reported_stays(cfg, t, u, k, h, v, c);
            assert(reported_had_ok(cfg, t, h, v, c));
        } else {
            assert(k is Promise);
            assert(had_ok(t, v, c));
            assert forall|d: Cmd| #[trigger]
                (u.b(r.sync).vote)(v, c)->Some_0.deps.contains(d) implies r.shows(cfg.window, d)
                || (r.ph)(d) is Pre by {
                assert(t.v(v).had(d));
                if t.v(v).settled(d) {
                    lemma_reports_settled(cfg, t, u, k, h, v, d);
                } else {
                    assert(voter_ok(cfg, t, v));
                    assert(record_ok(cfg, t, v, d));
                    lemma_executed_rows(cfg, t, v);
                }
            }
        }
    }
}

/// ... and what its voter's entries did.
proof fn lemma_reported_voted(
    cfg: Config,
    t: World,
    u: World,
    k: Step,
    h: Ballot,
    v: Voter,
    c: Cmd,
    e: Cmd,
)
    requires
        taken_step(cfg, t, u, k),
    ensures
        reported_voted_ok(cfg, u, h, v, c, e),
{
    let r = (u.b(h).report)(v)->Some_0;
    let b = u.b(r.sync);
    if (u.b(h).report)(v) is Some && (b.vote)(v, c) is Some && (b.entries)(e) is Some {
        if (t.b(h).report)(v) == (u.b(h).report)(v) {
            lemma_reported_stays(cfg, t, u, k, h, v, c);
            lemma_base_stays(cfg, t, u, k, r.sync);
            assert(reported_voted_ok(cfg, t, h, v, c, e));
        } else {
            assert(k is Promise);
            assert(voter_ok(cfg, t, v));
            lemma_base_stays(cfg, t, u, k, r.sync);
            assert(voted_ok(cfg, t, v, c, e));
            if !u.over(cfg, r.sync) {
                lemma_reports_all_settled(cfg, t, u, k, h, v, (b.entries)(e)->Some_0.what.deps);
            }
        }
    }
}

/// ... and what its voter's acceptances did.
proof fn lemma_reported_accepted(
    cfg: Config,
    t: World,
    u: World,
    k: Step,
    h: Ballot,
    v: Voter,
    c: Cmd,
)
    requires
        taken_step(cfg, t, u, k),
    ensures
        reported_accepted_ok(cfg, u, h, v, c),
{
    let r = (u.b(h).report)(v)->Some_0;
    let b = u.b(r.sync);
    if (u.b(h).report)(v) is Some && (b.acc)(c).contains(v) && (b.entries)(c) is None {
        if (t.b(h).report)(v) == (u.b(h).report)(v) {
            lemma_reported_stays(cfg, t, u, k, h, v, c);
            assert(reported_accepted_ok(cfg, t, h, v, c));
        } else {
            assert(k is Promise);
            assert(accepted_ok(t, v, c));
            lemma_reports_all_settled(cfg, t, u, k, h, v, (b.prop)(c)->Some_0.deps);
        }
    }
}

/// A new report shows all of these, if its voter settled them.
proof fn lemma_reports_all_settled(
    cfg: Config,
    t: World,
    u: World,
    k: Step,
    h: Ballot,
    v: Voter,
    deps: Set<Cmd>,
)
    requires
        taken_step(cfg, t, u, k),
        k matches Step::Promise { v: w, b, .. } && w == v && b == h,
        all_settled(t.v(v), deps),
    ensures
        all_shown(cfg, (u.b(h).report)(v)->Some_0, deps),
{
    assert forall|d: Cmd| #[trigger] deps.contains(d) implies (u.b(h).report)(v)->Some_0.shows(
        cfg.window,
        d,
    ) by {
        lemma_reports_settled(cfg, t, u, k, h, v, d);
    }
}

/// A new report shows what its voter settled.
proof fn lemma_reports_settled(
    cfg: Config,
    t: World,
    u: World,
    k: Step,
    h: Ballot,
    v: Voter,
    c: Cmd,
)
    requires
        taken_step(cfg, t, u, k),
        k matches Step::Promise { v: w, b, .. } && w == v && b == h,
        t.v(v).settled(c),
    ensures
        (u.b(h).report)(v)->Some_0.shows(cfg.window, c),
{
    lemma_executed_rows(cfg, t, v);
    assert(voter_ok(cfg, t, v));
}

/// ... and what its votes were for.
proof fn lemma_reported_votes(cfg: Config, t: World, u: World, k: Step, h: Ballot, v: Voter, c: Cmd)
    requires
        taken_step(cfg, t, u, k),
    ensures
        reported_vote_ok(cfg, u, h, v, c),
{
    let r = (u.b(h).report)(v)->Some_0;
    if (u.b(h).report)(v) is Some && (r.vote)(c) {
        let g = r.sync;
        if (t.b(h).report)(v) == (u.b(h).report)(v) {
            assert(report_ok(cfg, t, h, v));
            assert(reported_vote_ok(cfg, t, h, v, c));
        } else {
            assert(k is Promise);
            assert(voter_ok(cfg, t, v));
            assert(vote_ok(cfg, t, v, c));
        }
        lemma_votes_stay(cfg, t, u, k, g, v, c);
        lemma_base_stays(cfg, t, u, k, g);
    }
}

/// ... and that it decided what its ballot's selection left out.
proof fn lemma_reported_gaps(cfg: Config, t: World, u: World, k: Step, h: Ballot, v: Voter, i: int)
    requires
        taken_step(cfg, t, u, k),
    ensures
        reported_gap_ok(cfg, u, h, v, i),
{
    let r = (u.b(h).report)(v)->Some_0;
    let g = r.sync;
    if (u.b(h).report)(v) is Some && u.b(g).is_gap(i) {
        assert(report_ok(cfg, u, h, v));
        if (t.b(h).report)(v) == (u.b(h).report)(v) {
            assert(report_ok(cfg, t, h, v));
            assert(reported_gap_ok(cfg, t, h, v, i));
            lemma_base_stays(cfg, t, u, k, g);
        } else {
            let c = t.b(g).order[i].cmd;
            assert(k is Promise);
            assert(voter_ok(cfg, t, v));
            lemma_base_stays(cfg, t, u, k, g);
            assert(gap_ok(cfg, t, v, i));
            assert(leader_ok(cfg, t, g));
            assert(report_entry_ok(cfg, u, v, r, c));
            if v == (cfg.leader)(g) && !t.over(cfg, g) {
                assert(t.v(v).commits(t.v(v).rows[i].cmd));
                assert(record_ok(cfg, t, v, c));
            }
        }
    }
}

/// Every step keeps all of it.
pub proof fn lemma_evidence_stays(cfg: Config, t: World, u: World, k: Step)
    requires
        taken_step(cfg, t, u, k),
    ensures
        evidence(cfg, u),
{
    assert forall|v: Voter, c: Cmd| #[trigger] had_ok(u, v, c) by {
        lemma_had_votes(cfg, t, u, k, v, c);
    }
    assert forall|v: Voter, e: Cmd| #[trigger] installed_ok(cfg, u, v, e) by {
        lemma_installed_stay(cfg, t, u, k, v, e);
    }
    assert forall|v: Voter, c: Cmd, e: Cmd| #[trigger] voted_ok(cfg, u, v, c, e) by {
        lemma_voted_stay(cfg, t, u, k, v, c, e);
    }
    assert forall|v: Voter, c: Cmd| #[trigger] accepted_ok(u, v, c) by {
        lemma_accepted_stay(cfg, t, u, k, v, c);
    }
    assert forall|b: Ballot, v: Voter| #[trigger] ranked(u.b(b), v) by {
        lemma_ranked_stay(cfg, t, u, k, b, v);
    }
    assert forall|v: Voter, c: Cmd| #[trigger] vote_ok(cfg, u, v, c) by {
        lemma_votes_ok(cfg, t, u, k, v, c);
    }
    assert forall|v: Voter, i: int| #[trigger] gap_ok(cfg, u, v, i) by {
        lemma_gaps_stay(cfg, t, u, k, v, i);
    }
    assert forall|h: Ballot, v: Voter, c: Cmd| #[trigger] reported_had_ok(cfg, u, h, v, c) by {
        lemma_reported_had(cfg, t, u, k, h, v, c);
    }
    assert forall|h: Ballot, v: Voter, c: Cmd, e: Cmd| #[trigger]
        reported_voted_ok(cfg, u, h, v, c, e) by {
        lemma_reported_voted(cfg, t, u, k, h, v, c, e);
    }
    assert forall|h: Ballot, v: Voter, c: Cmd| #[trigger] reported_accepted_ok(cfg, u, h, v, c) by {
        lemma_reported_accepted(cfg, t, u, k, h, v, c);
    }
    assert forall|h: Ballot, v: Voter, c: Cmd| #[trigger] reported_vote_ok(cfg, u, h, v, c) by {
        lemma_reported_votes(cfg, t, u, k, h, v, c);
    }
    assert forall|h: Ballot, v: Voter, i: int| #[trigger] reported_gap_ok(cfg, u, h, v, i) by {
        lemma_reported_gaps(cfg, t, u, k, h, v, i);
    }
}

/// It holds at the start.
pub proof fn lemma_sound_first(cfg: Config)
    requires
        cfg.valid(),
    ensures
        sound(cfg, init(cfg)),
{
    lemma_init(cfg);
    let t = init(cfg);
    assert forall|b: Ballot, v: Voter| #[trigger] ranked(t.b(b), v) by {
        assert(ranked_by(t.b(b), v, |c: Cmd| 0, 0));
    }
}

} // verus!
