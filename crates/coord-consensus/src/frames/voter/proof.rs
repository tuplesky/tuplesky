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

pub proof fn lemma_frame_entry(
    root: Digest32,
    p: Seq<Entry>,
    from: nat,
    before: Digest32,
    frame: Seq<Entry>,
    i: int,
)
    requires
        is_frame(root, p, from, before, frame),
        0 <= i < frame.len(),
    ensures
        through(root, p.take(from + i + 1)) == super::super::proof::link(
            through(root, p.take(from + i)),
            frame[i],
        ),
{
    let next = p.take(from + i + 1);
    assert(next.drop_last() =~= p.take(from + i));
    assert(p.subrange(from as int, (from + frame.len()) as int)[i] == p[from + i]);
    assert(next.last() == frame[i]);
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

/// A frame within the log leaves it as it is.
pub proof fn lemma_within(held: Held, f: Seq<Entry>)
    requires
        agree(held.acc, f),
        f.len() <= held.acc.len(),
        held.durable == held.acc.len() || held.tail.len() == 0,
    ensures
        held.durable == held.acc.len() ==> held.accepted(f) == held,
{
    assert(starts(held.acc, held.full()));
    assert(held.full().skip(held.acc.len() as int) =~= held.tail);
}

impl View for VoterLog {
    type V = Held;

    open(in crate::frames::voter) spec fn view(&self) -> Held {
        Held {
            promised: self.promised,
            label: self.label,
            acc: self.log@.take(self.accepted as int),
            durable: self.durable as nat,
            tail: self.log@.skip(self.accepted as int),
            com: self.log@.take(self.decided as int),
        }
    }
}

impl VoterLog {
    pub open(in crate::frames::voter) spec fn root(&self) -> Digest32 {
        self.log.root()
    }

    pub open(in crate::frames::voter) spec fn inv(&self) -> bool {
        &&& self.log.inv()
        &&& self.accepted <= self.log@.len()
        &&& self.durable <= self.accepted
        &&& self.decided <= self.accepted
        &&& self.durable < self.accepted ==> self.accepted == self.log@.len()
    }
}

} // verus!
