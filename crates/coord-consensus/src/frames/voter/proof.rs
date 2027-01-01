//! What a voter holds, said with logs, and that each function makes the model's
//! step of it.
#![allow(missing_docs)]

use vstd::prelude::*;
use vstd::std_specs::cmp::OrdSpec;

use super::super::proof::{collide, theorem_digest_is_the_log, through};
use super::*;

coord_types::verus_eq!(Refusal);

verus! {

pub open spec fn above(a: Ballot, b: Ballot) -> bool {
    a.epoch == b.epoch && (a.number > b.number || (a.number == b.number && a.leader.cmp_spec(
        &b.leader,
    ) is Greater))
}

/// `a` is a start of `b`.
pub open spec fn starts(a: Seq<Entry>, b: Seq<Entry>) -> bool {
    &&& a.len() <= b.len()
    &&& forall|i: int| 0 <= i < a.len() ==> #[trigger] a[i] == b[i]
}

pub open spec fn agree(a: Seq<Entry>, b: Seq<Entry>) -> bool {
    starts(a, b) || starts(b, a)
}

pub open spec fn longer(a: Seq<Entry>, b: Seq<Entry>) -> Seq<Entry> {
    if a.len() >= b.len() {
        a
    } else {
        b
    }
}

/// What a voter that held `full` keeps of it past `acc`.
pub open spec fn tail_after(full: Seq<Entry>, acc: Seq<Entry>) -> Seq<Entry> {
    if starts(acc, full) {
        full.skip(acc.len() as int)
    } else {
        Seq::empty()
    }
}

/// What a voter holds: `frame_log::model::VoterState` with what the code names.
pub ghost struct Held {
    pub promised: Ballot,
    pub label: Ballot,
    pub leads: bool,
    pub acc: Seq<Entry>,
    pub durable: nat,
    pub tail: Seq<Entry>,
    pub com: Seq<Entry>,
}

impl Held {
    pub open spec fn full(self) -> Seq<Entry> {
        self.acc + self.tail
    }

    pub open spec fn follows(self, ballot: Ballot) -> bool {
        self.label == ballot && self.promised == ballot
    }

    pub open spec fn proposed(self, entry: Entry) -> Held {
        Held { acc: self.acc.push(entry), ..self }
    }

    pub open spec fn journaled(self, n: nat) -> Held {
        Held { durable: n, ..self }
    }

    pub open spec fn accepted(self, f: Seq<Entry>) -> Held {
        let acc = longer(self.acc, f);
        Held { acc, durable: acc.len(), tail: tail_after(self.full(), acc), ..self }
    }

    pub open spec fn learned(self, g: Seq<Entry>) -> Held {
        if g.len() <= self.com.len() {
            self
        } else if starts(g, self.acc) {
            Held { com: g, ..self }
        } else {
            Held {
                leads: false,
                acc: g,
                durable: g.len(),
                tail: tail_after(self.full(), g),
                com: g,
                ..self
            }
        }
    }

    pub open spec fn installed(self, ballot: Ballot, p: Seq<Entry>) -> Held {
        let acc = longer(p, self.com);
        Held { label: ballot, leads: false, acc, durable: acc.len(), tail: Seq::empty(), ..self }
    }

    pub open spec fn restarted(self, n: nat) -> Held {
        let com = self.com.take(n as int);
        let acc = longer(self.acc.take(self.durable as int), com);
        Held { acc, durable: acc.len(), com, leads: false, ..self }
    }

    pub open spec fn pre_accepted(self, entry: Entry) -> Held {
        Held { tail: self.tail.push(entry), ..self }
    }
}

/// `frame` is what the leader's log `p` has after `from`, and `before` its
/// digest there.
pub open spec fn is_frame(
    root: Digest32,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    frame: Seq<Entry>,
) -> bool {
    &&& from + frame.len() <= p.len()
    &&& before == through(root, p.take(from as int))
    &&& frame == p.subrange(from as int, (from + frame.len()) as int)
}

/// Two logs have one digest at a position and differ before it.
pub open spec fn clash(root: Digest32, a: Seq<Entry>, b: Seq<Entry>) -> bool {
    exists|n: int|
        0 <= n <= a.len() && n <= b.len() && #[trigger] collide(root, a.take(n), b.take(n))
}

/// A log told whole from `from` on.
pub open spec fn is_whole(
    root: Digest32,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    entries: Seq<Entry>,
) -> bool {
    &&& p.len() == from + entries.len()
    &&& is_frame(root, p, from, before, entries)
}

/// The report says what the voter holds.
pub open spec fn reports(root: Digest32, report: Report, held: Held) -> bool {
    &&& report.label == held.label
    &&& report.accepted == held.acc.len()
    &&& report.digest == through(root, held.acc)
    &&& report.tail@.len() == held.tail.len()
    &&& forall|i: int|
        0 <= i < held.tail.len() ==> #[trigger] report.tail@[i] == through(
            root,
            held.full().take(held.acc.len() + i + 1),
        )
}

/// Chaining a frame's entries from the digest at its start gives the log's.
pub proof fn lemma_after(
    root: Digest32,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    frame: Seq<Entry>,
    i: int,
)
    requires
        is_frame(root, p, from, before, frame),
        0 <= i <= frame.len(),
    ensures
        through(root, p.take(from + i)) == through(before, frame.take(i)),
    decreases i,
{
    if i > 0 {
        lemma_after(root, p, from, before, frame, i - 1);
        assert(p.take(from + i).drop_last() =~= p.take(from + i - 1));
        assert(frame.take(i).drop_last() =~= frame.take(i - 1));
        assert(p.subrange(from as int, (from + frame.len()) as int)[i - 1] == p[from + i - 1]);
    }
}

pub proof fn lemma_clash_longer(root: Digest32, a: Seq<Entry>, longer: Seq<Entry>, b: Seq<Entry>)
    requires
        starts(a, longer),
        clash(root, a, b),
    ensures
        clash(root, longer, b),
{
    let n = choose|n: int|
        0 <= n <= a.len() && n <= b.len() && #[trigger] collide(root, a.take(n), b.take(n));
    assert(a.take(n) =~= longer.take(n));
}

/// What a decided log that agrees with all it holds says of its parts.
pub proof fn lemma_learned_agrees(log: VoterLog, g: Seq<Entry>)
    requires
        log.inv(),
        agree(log@.full(), g),
    ensures
        agree(log@.com, g),
        agree(log@.acc, g),
        starts(g, log@.acc) == (g.len() <= log@.acc.len()),
        starts(g, log@.full()) == (g.len() <= log@.full().len()),
{
    let full = log@.full();
    assert(full =~= log.log@);
    let n = if g.len() < full.len() {
        g.len()
    } else {
        full.len()
    };
    assert forall|i: int| 0 <= i < n implies #[trigger] full[i] == g[i] by {}
    assert forall|i: int| 0 <= i < log@.com.len() && i < g.len() implies #[trigger] log@.com[i]
        == g[i] by {
        assert(full[i] == g[i]);
    }
    assert forall|i: int| 0 <= i < log@.acc.len() && i < g.len() implies #[trigger] log@.acc[i]
        == g[i] by {
        assert(full[i] == g[i]);
    }
    if g.len() <= log@.com.len() {
        assert(starts(g, log@.com));
    } else {
        assert(starts(log@.com, g));
    }
    if g.len() <= log@.acc.len() {
        assert(starts(g, log@.acc));
    } else {
        assert(starts(log@.acc, g));
    }
}

/// The digests at the last position that both logs have say whether the logs
/// agree there, but for a collision.
pub proof fn lemma_overlap(root: Digest32, acc: Seq<Entry>, p: Seq<Entry>, both: int, end: int)
    requires
        0 <= end <= p.len(),
        both == if end < acc.len() {
            end
        } else {
            acc.len() as int
        },
    ensures
        through(root, acc.take(both)) == through(root, p.take(both)) ==> agree(acc, p.take(end))
            || clash(root, acc, p),
        through(root, acc.take(both)) != through(root, p.take(both)) ==> !agree(acc, p.take(end)),
{
    let a = acc.take(both);
    let b = p.take(both);
    if through(root, a) == through(root, b) {
        theorem_digest_is_the_log(root, a, b);
        if a == b {
            assert forall|i: int| 0 <= i < both implies acc[i] == p[i] by {
                assert(a[i] == b[i]);
            }
            if end < acc.len() {
                assert(starts(p.take(end), acc));
            } else {
                assert(starts(acc, p.take(end)));
            }
        }
    } else if agree(acc, p.take(end)) {
        assert forall|i: int| 0 <= i < both implies a[i] == b[i] by {
            assert(acc[i] == p.take(end)[i]);
        }
        assert(a =~= b);
    }
}

/// A digest of a frame, or of a log told from `from` on, against the voter's
/// `log` at the last position that `part` of that and the frame both have.
pub proof fn lemma_frame_meets(
    root: Digest32,
    log: Seq<Entry>,
    part: Seq<Entry>,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    frame: Seq<Entry>,
    both: int,
)
    requires
        is_frame(root, p, from, before, frame),
        starts(part, log),
        from <= both,
        both == if from + frame.len() < part.len() {
            (from + frame.len()) as int
        } else {
            part.len() as int
        },
    ensures
        through(before, frame.take(both - from)) == through(root, log.take(both)) ==> agree(
            part,
            p.take((from + frame.len()) as int),
        ) || clash(root, part, p),
        through(before, frame.take(both - from)) != through(root, log.take(both)) ==> !agree(
            part,
            p.take((from + frame.len()) as int),
        ),
{
    lemma_after(root, p, from, before, frame, both - from);
    assert(log.take(both) =~= part.take(both));
    lemma_overlap(root, part, p, both, (from + frame.len()) as int);
}

/// `VoterLog::take_frame`, of a frame that goes on past what is accepted: the
/// tail agrees with it through `same`, and `log` is what the voter then has.
pub proof fn lemma_frame_on(
    held: Held,
    root: Digest32,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    frame: Seq<Entry>,
    same: int,
    log: Seq<Entry>,
)
    requires
        is_frame(root, p, from, before, frame),
        ({
            let end = from + frame.len();
            let full = held.full();
            &&& agree(held.acc, p.take(end as int))
            &&& from <= held.acc.len() <= same <= end
            &&& held.acc.len() < end
            &&& same <= full.len()
            &&& forall|j: int| held.acc.len() <= j < same ==> #[trigger] full[j] == frame[j - from]
            &&& same < end && same < full.len() ==> full[same] != frame[same - from]
            &&& log == if same < end {
                full.take(same) + frame.skip(same - from)
            } else {
                full
            }
        }),
    ensures
        held.accepted(p.take((from + frame.len()) as int)) == (Held {
            acc: log.take((from + frame.len()) as int),
            durable: from + frame.len(),
            tail: log.skip((from + frame.len()) as int),
            ..held
        }),
{
    let end = (from + frame.len()) as int;
    let full = held.full();
    let f = p.take(end);
    assert forall|j: int| from <= j < end implies #[trigger] f[j] == frame[j - from] by {
        assert(p.subrange(from as int, end)[j - from] == p[j]);
    }
    assert forall|j: int| 0 <= j < end implies #[trigger] log.take(end)[j] == f[j] by {
        if j < held.acc.len() {
            assert(held.acc[j] == f[j] && full[j] == held.acc[j]);
        } else if j < same {
            assert(full[j] == frame[j - from]);
        }
    }
    assert(log.take(end) =~= f);
    if same == end {
        assert(starts(f, full)) by {
            assert forall|j: int| 0 <= j < end implies #[trigger] f[j] == full[j] by {
                assert(log.take(end)[j] == full[j]);
            }
        }
        assert(log.skip(end) =~= full.skip(end));
    } else {
        assert(log.skip(end) =~= Seq::empty());
        if starts(f, full) {
            assert(f[same] == full[same]);
        }
    }
}

/// `VoterLog::fits`, where the log that comes starts: `before` is its digest
/// there.
pub proof fn lemma_fits_from(
    root: Digest32,
    full: Seq<Entry>,
    com: Seq<Entry>,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    entries: Seq<Entry>,
)
    requires
        is_whole(root, p, from, before, entries),
        starts(com, full),
        from <= full.len(),
    ensures
        before != through(root, full.take(from as int)) && from <= com.len() ==> !agree(com, p),
        before == through(root, full.take(from as int)) ==> full.take(from as int) == p.take(
            from as int,
        ) || clash(root, full, p),
{
    let ours = full.take(from as int);
    let theirs = p.take(from as int);
    if before == through(root, ours) {
        theorem_digest_is_the_log(root, ours, theirs);
        assert(collide(root, ours, theirs) ==> clash(root, full, p));
    } else if from <= com.len() && agree(com, p) {
        assert forall|i: int| 0 <= i < from implies ours[i] == theirs[i] by {
            assert(com[i] == full[i] && com[i] == p[i]);
        }
        assert(ours =~= theirs);
    }
}

/// The same, where the shorter of what is decided and the log that comes ends.
pub proof fn lemma_fits_decided(
    root: Digest32,
    full: Seq<Entry>,
    com: Seq<Entry>,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    entries: Seq<Entry>,
    both: int,
)
    requires
        is_whole(root, p, from, before, entries),
        starts(com, full),
        from <= both,
        both == if p.len() < com.len() {
            p.len()
        } else {
            com.len()
        },
    ensures
        through(before, entries.take(both - from)) == through(root, full.take(both)) ==> agree(
            com,
            p,
        ) || clash(root, full, p),
        through(before, entries.take(both - from)) != through(root, full.take(both)) ==> !agree(
            com,
            p,
        ),
{
    assert(p.take(p.len() as int) =~= p);
    lemma_frame_meets(root, full, com, p, from, before, entries, both);
    if clash(root, com, p) {
        lemma_clash_longer(root, com, full, p);
    }
}

/// The same, if the log that comes starts where nothing is decided.
pub proof fn lemma_fits_past(full: Seq<Entry>, com: Seq<Entry>, p: Seq<Entry>, from: int)
    requires
        starts(com, full),
        com.len() <= from <= full.len(),
        from <= p.len(),
        full.take(from) == p.take(from),
    ensures
        agree(com, p),
{
    assert forall|i: int| 0 <= i < com.len() implies #[trigger] com[i] == p[i] by {
        assert(com[i] == full[i]);
        assert(full.take(from)[i] == full[i]);
        assert(p.take(from)[i] == p[i]);
        assert(full.take(from)[i] == p.take(from)[i]);
    }
}

/// A frame within the log leaves it as it is.
pub proof fn lemma_within(held: Held, f: Seq<Entry>)
    requires
        agree(held.acc, f),
        f.len() <= held.acc.len(),
        held.durable == held.acc.len(),
    ensures
        held.accepted(f) == held,
{
    assert(starts(held.acc, held.full()));
    assert(held.full().skip(held.acc.len() as int) =~= held.tail);
}

/// `VoterLog::learn`, of a decision that agrees with all it holds.
pub(in crate::frames::voter) proof fn lemma_learned_on(
    old: VoterLog,
    new: VoterLog,
    g: Seq<Entry>,
    from: nat,
    before: Digest32,
    entries: Seq<Entry>,
)
    requires
        old.inv(),
        is_whole(old.root(), g, from, before, entries),
        from <= old.log@.len(),
        agree(old@.full(), g),
        new.promised == old.promised,
        new.label == old.label,
        ({
            let end = g.len();
            let both = if end < old.log@.len() {
                end
            } else {
                old.log@.len()
            };
            let had = end <= old.accepted;
            if end <= old.decided {
                new == old
            } else {
                &&& new.log@ == old.log@ + entries.skip(both - from)
                &&& new.decided == end
                &&& if had {
                    new.accepted == old.accepted && new.durable == old.durable && new.leads
                        == old.leads
                } else {
                    new.accepted == end && new.durable == end && !new.leads
                }
            }
        }),
    ensures
        agree(old@.com, g),
        starts(g, old@.acc) == (g.len() <= old.accepted),
        new@ == old@.learned(g),
{
    lemma_learned_agrees(old, g);
    let end = g.len();
    let full = old@.full();
    assert(full =~= old.log@);
    if end > old.decided {
        assert forall|i: int| from <= i < end implies #[trigger] g[i] == entries[i - from] by {
            assert(g.subrange(from as int, end as int)[i - from] == g[i]);
        }
        assert forall|i: int| 0 <= i < end implies #[trigger] new.log@[i] == g[i] by {
            if i < full.len() {
                assert(full[i] == g[i]);
            }
        }
        assert(new@.com =~= g);
        if end <= old.accepted {
            assert(new@.acc =~= old@.acc);
            assert(new@.tail =~= old@.tail);
        } else {
            assert(new@.acc =~= g);
            if end <= full.len() {
                assert(new@.tail =~= full.skip(end as int));
            } else {
                assert(new@.tail =~= Seq::empty());
            }
        }
    }
}

/// `VoterLog::learn`, of a decision that denies some of what it holds, but
/// nothing decided.
pub(in crate::frames::voter) proof fn lemma_learned_over(
    old: VoterLog,
    new: VoterLog,
    g: Seq<Entry>,
    from: nat,
    before: Digest32,
    entries: Seq<Entry>,
)
    requires
        old.inv(),
        is_whole(old.root(), g, from, before, entries),
        from <= old.log@.len(),
        old@.full().take(from as int) == g.take(from as int),
        agree(old@.com, g),
        !agree(old@.full(), g),
        new.promised == old.promised,
        new.label == old.label,
        new.log@ == old.log@.take(from as int) + entries.skip(0),
        new.accepted == g.len(),
        new.durable == g.len(),
        new.decided == g.len(),
        !new.leads,
    ensures
        !starts(g, old@.acc),
        new@ == old@.learned(g),
{
    let full = old@.full();
    assert(full =~= old.log@);
    if starts(g, old@.acc) {
        assert forall|i: int| 0 <= i < g.len() implies #[trigger] g[i] == full[i] by {
            assert(g[i] == old@.acc[i]);
        }
    }
    if g.len() <= old@.com.len() {
        assert forall|i: int| 0 <= i < g.len() implies #[trigger] g[i] == full[i] by {
            assert(old@.com[i] == g[i]);
        }
        assert(starts(g, full));
    }
    assert(entries.skip(0) =~= entries);
    assert(g =~= g.take(from as int) + entries);
    assert(new.log@ =~= g);
    assert(new@.acc =~= g);
    assert(new@.com =~= g);
    assert(new@.tail =~= Seq::empty());
}

impl View for VoterLog {
    type V = Held;

    open(in crate::frames::voter) spec fn view(&self) -> Held {
        Held {
            promised: self.promised,
            label: self.label,
            leads: self.leads,
            acc: self.log@.take(self.accepted as int),
            durable: self.durable as nat,
            tail: self.log@.skip(self.accepted as int),
            com: self.log@.take(self.decided as int),
        }
    }
}

impl VoterLog {
    /// How many commands its log dropped.
    pub open(in crate::frames::voter) spec fn dropped(&self) -> nat {
        self.log.dropped()
    }

    /// What it still knows of its log.
    pub open spec fn known(&self) -> Seq<Entry> {
        self@.full().skip(self.dropped() as int)
    }

    pub open(in crate::frames::voter) spec fn root(&self) -> Digest32 {
        self.log.root()
    }

    pub open(in crate::frames::voter) spec fn inv(&self) -> bool {
        &&& self.log.inv()
        &&& self.dropped() <= self.durable
        &&& self.dropped() <= self.decided
        &&& self.accepted <= self.log@.len()
        &&& self.durable <= self.accepted
        &&& self.decided <= self.accepted
        &&& self.durable < self.accepted ==> self.leads
        &&& self.leads ==> self.accepted == self.log@.len()
    }
}

} // verus!
