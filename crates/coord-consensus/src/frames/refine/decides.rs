//! That what the votes decide is decided, and that a candidate selects as the
//! model's does.
use vstd::prelude::*;

use coord_types::identity::Digest32;

use super::super::count::proof::{Votes, at_least, lemma_at_least, no_votes};
use super::super::proof::{collide, theorem_digest_is_the_log, through};
use super::super::select::proof as s;
use super::super::select::{Said, Selection};
use super::super::voter::proof::{clash, reports};
use super::*;
use crate::frame_log::keeps::{added, grows};

verus! {

/// The voters are the places below `n`.
pub open spec fn places(cfg: m::Config, n: nat) -> bool {
    &&& cfg.voters.len() == n
    &&& forall|v: m::Voter| #[trigger] cfg.voters.contains(v) <==> v < n
}

/// The flags are the ballot's fast set.
pub open spec fn is_fast_set(cfg: m::Config, b: m::Ballot, fast: Seq<bool>) -> bool {
    forall|v: m::Voter| #[trigger] (cfg.fast)(b).contains(v) <==> v < fast.len() && fast[v as int]
}

/// The voter voted at the ballot for a log whose digest this is.
pub open spec fn voted(
    names: Names,
    w: m::World,
    b: m::Ballot,
    v: m::Voter,
    root: Digest32,
    n: nat,
    digest: Digest32,
    x: Seq<Entry>,
) -> bool {
    &&& x.len() == n
    &&& through(root, x) == digest
    &&& ((w.b)(b).fast)(v).contains(names.log(x))
}

/// Every vote counted was cast.
pub open spec fn heard(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    votes: Votes,
) -> bool {
    &&& places(cfg, votes.fast.len())
    &&& is_fast_set(cfg, b, votes.fast)
    &&& votes.leader == (cfg.leader)(b)
    &&& votes.accepted.len() == votes.fast.len()
    &&& votes.votes.len() == votes.fast.len()
    &&& forall|v: m::Voter|
        v < votes.fast.len() ==> #[trigger] votes.accepted[v as int] <= ((w.b)(b).ack)(v).len()
    &&& forall|v: m::Voter, n: nat|
        (#[trigger] votes.vote(v, n)) is Some ==> exists|x: Seq<Entry>| #[trigger]
            voted(names, w, b, v, root, n, votes.vote(v, n)->0, x)
}

pub proof fn lemma_heard_none(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    fast: Seq<bool>,
)
    requires
        places(cfg, fast.len()),
        is_fast_set(cfg, b, fast),
    ensures
        heard(names, cfg, w, b, root, no_votes((cfg.leader)(b), fast)),
{
}

/// `VoteCount::accept`, of an acknowledgement that the voter made.
pub proof fn lemma_heard_accept(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    votes: Votes,
    v: m::Voter,
    end: nat,
)
    requires
        heard(names, cfg, w, b, root, votes),
        end <= ((w.b)(b).ack)(v).len(),
    ensures
        heard(names, cfg, w, b, root, votes.accept(v, end)),
{
    let after = votes.accept(v, end);
    assert forall|u: m::Voter, n: nat| (#[trigger] after.vote(u, n)) is Some implies exists|
        x: Seq<Entry>,
    | #[trigger]
        voted(names, w, b, u, root, n, after.vote(u, n)->0, x) by {
        assert(after.vote(u, n) == votes.vote(u, n));
    }
}

/// `VoteCount::settle`, which only forgets votes.
pub proof fn lemma_heard_settle(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    votes: Votes,
    after: Votes,
)
    requires
        heard(names, cfg, w, b, root, votes),
        after.same_but_votes(votes),
        after.votes.len() == votes.votes.len(),
        forall|u: nat, n: nat|
            (#[trigger] after.vote(u, n)) is Some ==> after.vote(u, n) == votes.vote(u, n),
    ensures
        heard(names, cfg, w, b, root, after),
{
}

/// `VoteCount::vote`, of a vote for `x` that the voter made.
pub proof fn lemma_heard_vote(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    votes: Votes,
    after: Votes,
    v: m::Voter,
    x: Seq<Entry>,
)
    requires
        heard(names, cfg, w, b, root, votes),
        ((w.b)(b).fast)(v).contains(names.log(x)),
        after.same_but_votes(votes),
        after.votes.len() == votes.votes.len(),
        forall|u: nat, n: nat|
            (#[trigger] after.vote(u, n)) is Some ==> after.vote(u, n) == votes.vote(u, n) || (u
                == v && n == x.len() && after.vote(u, n) == Some(through(root, x))),
    ensures
        heard(names, cfg, w, b, root, after),
{
    assert forall|u: m::Voter, n: nat| (#[trigger] after.vote(u, n)) is Some implies exists|
        y: Seq<Entry>,
    | #[trigger]
        voted(names, w, b, u, root, n, after.vote(u, n)->0, y) by {
        if after.vote(u, n) != votes.vote(u, n) {
            assert(voted(names, w, b, u, root, n, after.vote(u, n)->0, x));
        }
    }
}

/// What was cast stays cast.
pub proof fn lemma_heard_later(
    names: Names,
    cfg: m::Config,
    w: m::World,
    w2: m::World,
    b: m::Ballot,
    root: Digest32,
    votes: Votes,
)
    requires
        grows(w, w2),
        heard(names, cfg, w, b, root, votes),
    ensures
        heard(names, cfg, w2, b, root, votes),
{
    assert forall|v: m::Voter| v < votes.fast.len() implies #[trigger] votes.accepted[v as int] <= (
    (w2.b)(b).ack)(v).len() by {
        assert(added(w, w2, b, v));
    }
    assert forall|v: m::Voter, n: nat| (#[trigger] votes.vote(v, n)) is Some implies exists|
        x: Seq<Entry>,
    | #[trigger]
        voted(names, w2, b, v, root, n, votes.vote(v, n)->0, x) by {
        let x = choose|x: Seq<Entry>| #[trigger]
            voted(names, w, b, v, root, n, votes.vote(v, n)->0, x);
        assert(added(w, w2, b, v));
        assert(voted(names, w2, b, v, root, n, votes.vote(v, n)->0, x));
    }
}

/// A log that a voter voted for at the ballot has the leader's digest and is
/// not the leader's.
pub open spec fn vote_collides(
    names: Names,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    log: Seq<Entry>,
) -> bool {
    exists|v: m::Voter, x: Seq<Entry>| #[trigger]
        ((w.b)(b).fast)(v).contains(names.log(x)) && collide(root, x, log)
}

/// Rule 6, `VoteCount::frontier`: what the votes decide of the leader's log `p`
/// is decided, so any voter may learn it.
pub proof fn theorem_decides(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    votes: Votes,
    p: Seq<Entry>,
    n: nat,
)
    requires
        names.ok(cfg),
        inv(cfg, w),
        heard(names, cfg, w, b, root, votes),
        (w.b)(b).prop == names.log(p),
        n <= p.len(),
        votes.decides(root, p, n),
    ensures
        m::known(cfg, w, names.log(p.take(n as int))) || vote_collides(
            names,
            w,
            b,
            root,
            p.take(n as int),
        ),
{
    let log = p.take(n as int);
    let x = names.log(log);
    let digest = through(root, log);
    assert(m::starts(x, (w.b)(b).prop));
    assert forall|v: m::Voter|
        v < votes.fast.len() && votes.accepted[v as int] >= n implies #[trigger] m::starts(
        x,
        ((w.b)(b).ack)(v),
    ) by {
        assert(votes_ok(cfg, w, b, v));
        let ack = ((w.b)(b).ack)(v);
        assert forall|i: int| 0 <= i < x.len() implies #[trigger] x[i] == ack[i] by {
            assert(ack[i] == (w.b)(b).prop[i]);
        }
    }
    if votes.slow(n) {
        let q = at_least(votes.accepted, n, votes.accepted.len());
        lemma_at_least(votes.accepted, n, votes.accepted.len());
        assert(cfg.majority(q));
        assert(m::decided_slow(cfg, w, b, x));
        assert(m::decided(cfg, w, b, x));
    } else if !vote_collides(names, w, b, root, log) {
        assert forall|v: m::Voter| #[trigger] (cfg.fast)(b).contains(v) implies m::starts(
            x,
            ((w.b)(b).ack)(v),
        ) || (v != (cfg.leader)(b) && ((w.b)(b).fast)(v).contains(x)) by {
            assert(votes.fast[v as int]);
            assert(votes.holds(v, n, digest));
            if votes.accepted[v as int] < n {
                let y = choose|y: Seq<Entry>| #[trigger]
                    voted(names, w, b, v, root, n, votes.vote(v, n)->0, y);
                theorem_digest_is_the_log(root, y, log);
            }
        }
        assert(m::decided_fast(cfg, w, b, x));
        assert(m::decided(cfg, w, b, x));
    }
    assert(m::starts(x, x));
}

// ---- Rule 8 ----
/// Each report is what its voter held when it promised the ballot.
pub open spec fn told_by(
    names: Names,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    said: Seq<Said>,
    held: Seq<Held>,
) -> bool {
    &&& held.len() == said.len()
    &&& forall|i: int|
        0 <= i < said.len() ==> {
            &&& reports(root, (#[trigger] said[i]).report, held[i])
            &&& ((w.b)(b).report)(said[i].voter as nat) == Some(names.report(held[i]))
            &&& since(names.first, held[i].label)
            &&& held[i].full().len() <= usize::MAX
        }
}

pub open spec fn reporters(said: Seq<Said>) -> Set<m::Voter> {
    said.map_values(|r: Said| r.voter as nat).to_set()
}

proof fn lemma_reporters(cfg: m::Config, said: Seq<Said>, voters: nat)
    requires
        places(cfg, voters),
        s::majority(said, voters),
    ensures
        cfg.majority(reporters(said)),
        forall|i: int|
            0 <= i < said.len() ==> reporters(said).contains((#[trigger] said[i]).voter as nat),
        forall|v: m::Voter| #[trigger]
            reporters(said).contains(v) ==> exists|i: int|
                0 <= i < said.len() && (#[trigger] said[i]).voter == v,
{
    let who = said.map_values(|r: Said| r.voter as nat);
    assert(who.no_duplicates());
    who.unique_seq_to_set();
    assert forall|i: int| 0 <= i < said.len() implies reporters(said).contains(
        (#[trigger] said[i]).voter as nat,
    ) by {
        assert(who[i] == said[i].voter);
    }
    assert forall|v: m::Voter| #[trigger] reporters(said).contains(v) implies exists|i: int|
        0 <= i < said.len() && (#[trigger] said[i]).voter == v by {
        let i = choose|i: int| 0 <= i < who.len() && who[i] == v;
        assert(said[i].voter == v);
    }
}

/// Whether a report goes on from the longest accepted log, by its digests and
/// by its log.
proof fn lemma_goes_on(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    said: Seq<Said>,
    held: Seq<Held>,
    fast: Seq<bool>,
    top: int,
    i: int,
)
    requires
        names.ok(cfg),
        told_by(names, w, b, root, said, held),
        s::newest_longest(said, top),
        is_fast_set(cfg, (names.ballot)(said[top].report.label), fast),
        0 <= i < said.len(),
        reporters(said).contains(said[i].voter as nat),
        !clash(root, held[i].full(), held[top].acc),
    ensures
        s::goes_on(said, top, fast, i) == m::goes_on(
            cfg,
            w,
            b,
            reporters(said),
            (names.ballot)(held[top].label),
            names.log(held[top].acc),
            said[i].voter as nat,
        ),
{
    let f = held[top].acc;
    let full = held[i].full();
    let n = f.len() as int;
    assert(reports(root, said[i].report, held[i]));
    assert(reports(root, said[top].report, held[top]));
    assert(s::not_past(said[i], said[top]));
    lemma_parts(names, held[i].acc, held[i].tail, arbitrary());
    lemma_starts(names, cfg, f, full);
    lemma_starts(names, cfg, f, held[i].acc);
    if said[i].report.label == said[top].report.label && n < full.len() {
        lemma_same_label(said[i], said[top]);
        if n == held[i].acc.len() {
            assert(full.take(n) =~= held[i].acc);
        } else {
            assert(said[i].report.tail@[n - held[i].acc.len() - 1] == through(
                root,
                full.take(held[i].acc.len() + (n - held[i].acc.len() - 1) + 1),
            ));
        }
        assert(s::told(said[i].report, n) == through(root, full.take(n)));
        assert(f.take(n) =~= f);
        if through(root, full.take(n)) == through(root, f) {
            theorem_digest_is_the_log(root, full.take(n), f);
            assert(collide(root, full.take(n), f.take(n)) ==> clash(root, full, f));
            assert forall|k: int| 0 <= k < n implies #[trigger] f[k] == full[k] by {
                assert(full.take(n)[k] == f[k]);
            }
        }
        if starts(f, full) {
            assert(full.take(n) =~= f);
        }
    }
}

proof fn lemma_same_label(this: Said, that: Said)
    requires
        s::not_past(this, that),
        this.report.label == that.report.label,
    ensures
        this.report.accepted <= that.report.accepted,
{
    super::super::select::proof::lemma_not_above_itself(this.report.label);
}

/// Rule 8, `select::top` and `select::select`.
pub proof fn theorem_select(
    names: Names,
    cfg: m::Config,
    w: m::World,
    b: m::Ballot,
    root: Digest32,
    said: Seq<Said>,
    held: Seq<Held>,
    voters: nat,
    fast: Seq<bool>,
    top: int,
    found: Selection,
)
    requires
        names.ok(cfg),
        places(cfg, voters),
        told_by(names, w, b, root, said, held),
        s::majority(said, voters),
        s::newest_longest(said, top),
        is_fast_set(cfg, (names.ballot)(said[top].report.label), fast),
        s::selected(said, top, fast, found),
        // No two of the logs reported have one digest and differ.
        forall|i: int|
            0 <= i < held.len() ==> !#[trigger] clash(root, held[i].full(), held[top].acc),
    ensures
        0 <= found.holder < said.len(),
        found.end <= held[found.holder as int].full().len(),
        found.digest == through(root, held[found.holder as int].full().take(found.end as int)),
        m::selects(
            cfg,
            w,
            b,
            reporters(said),
            said[top].voter as nat,
            names.log(held[found.holder as int].full().take(found.end as int)),
        ),
{
    let q = reporters(said);
    let who = said[top].voter as nat;
    let from = (names.ballot)(held[top].label);
    let f = names.log(held[top].acc);
    let full = held[found.holder as int].full();
    lemma_reporters(cfg, said, voters);
    assert(reports(root, said[top].report, held[top]));
    assert(m::said(w, b, who) == names.report(held[top]));
    assert forall|v: m::Voter| #[trigger] q.contains(v) implies {
        &&& ((w.b)(b).report)(v) is Some
        &&& m::said(w, b, v).label <= from
        &&& m::said(w, b, v).label == from ==> m::said(w, b, v).acc.len() <= f.len()
    } by {
        let i = choose|i: int| 0 <= i < said.len() && (#[trigger] said[i]).voter == v;
        assert(reports(root, said[i].report, held[i]));
        assert(s::not_past(said[i], said[top]));
        if held[i].label == held[top].label {
            lemma_same_label(said[i], said[top]);
        }
    }
    if exists|a: int| #[trigger] s::goes_on(said, top, fast, a) {
        let i = found.holder as int;
        assert(s::goes_on(said, top, fast, i));
        lemma_goes_on(names, cfg, w, b, root, said, held, fast, top, i);
        assert(reports(root, said[i].report, held[i]));
        assert(full.take(full.len() as int) =~= full);
        lemma_parts(names, held[i].acc, held[i].tail, arbitrary());
        let v = said[i].voter as nat;
        assert(m::goes_on(cfg, w, b, q, from, f, v));
        assert(m::said(w, b, v).full() == names.log(full));
        assert(said[i].report.tail@[held[i].tail.len() - 1] == through(
            root,
            full.take(held[i].acc.len() + (held[i].tail.len() - 1) + 1),
        ));
    } else {
        assert(full.take(found.end as int) =~= held[top].acc);
        if exists|v: m::Voter| m::goes_on(cfg, w, b, q, from, f, v) {
            let v = choose|v: m::Voter| m::goes_on(cfg, w, b, q, from, f, v);
            let i = choose|i: int| 0 <= i < said.len() && (#[trigger] said[i]).voter == v;
            lemma_goes_on(names, cfg, w, b, root, said, held, fast, top, i);
            assert(s::goes_on(said, top, fast, i));
        }
    }
}

} // verus!
