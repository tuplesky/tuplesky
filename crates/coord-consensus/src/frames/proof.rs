//! What a log's digest says, and that the code takes the steps of
//! [`frame_log::model`](crate::frame_log::model).
#![allow(missing_docs)]

use vstd::prelude::*;

use super::*;
use crate::trusted::hash;

coord_types::verus_eq!(Entry);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::digest32::lemma_ordered,
}

broadcast use laws;

pub type Parts = Seq<Seq<u8>>;

/// What one entry's link digests.
pub open spec fn link_parts(previous: Digest32, entry: Entry) -> Parts {
    seq![previous.0@, entry.command.0.0@, entry.admission.0@]
}

pub open spec fn link(previous: Digest32, entry: Entry) -> Digest32 {
    hash(HashDomain::FrameLog, link_parts(previous, entry))
}

/// The digest of the log that has `log` after `start`.
pub open spec fn through(start: Digest32, log: Seq<Entry>) -> Digest32
    decreases log.len(),
{
    if log.len() == 0 {
        start
    } else {
        link(through(start, log.drop_last()), log.last())
    }
}

/// The log has the command, under any admission facts.
pub open spec fn has(log: Seq<Entry>, command: CommandId) -> bool {
    exists|i: int| 0 <= i < log.len() && (#[trigger] log[i]).command == command
}

/// The entry ends its configuration.
pub open spec fn ends(entry: Entry) -> bool {
    entry.admission == END_ADMISSION
}

/// The log has come to its configuration's end.
pub open spec fn ended(log: Seq<Entry>) -> bool {
    log.len() > 0 && ends(log.last())
}

/// The links of two logs at one position have one digest and differ in what
/// they digest: BLAKE3 failed, on inputs that both logs name.
pub open spec fn collide_at(start: Digest32, a: Seq<Entry>, b: Seq<Entry>, i: int) -> bool {
    let x = link_parts(through(start, a.take(i)), a[i]);
    let y = link_parts(through(start, b.take(i)), b[i]);
    &&& 0 <= i < a.len()
    &&& i < b.len()
    &&& x != y
    &&& hash(HashDomain::FrameLog, x) == hash(HashDomain::FrameLog, y)
}

pub open spec fn collide(start: Digest32, a: Seq<Entry>, b: Seq<Entry>) -> bool {
    exists|i: int| #[trigger] collide_at(start, a, b, i)
}

/// `places` has each command of `kept`, which follows `gone` entries, at the first
/// place where it stands there.
pub open spec fn places_are(places: Map<CommandId, usize>, gone: nat, kept: Seq<Entry>) -> bool {
    &&& forall|c: CommandId| #[trigger]
        places.contains_key(c) ==> gone <= places[c] < gone + kept.len() && kept[places[c]
            - gone].command == c
    &&& forall|i: int|
        0 <= i < kept.len() ==> places.contains_key((#[trigger] kept[i]).command)
            && places[kept[i].command] <= gone + i
}

/// No command stands in it twice.
pub open spec fn once(log: Seq<Entry>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < log.len() ==> (#[trigger] log[i]).command != (#[trigger] log[j]).command
}

/// Some log of `gone` entries that has this digest after `start`.
pub fn some_log(start: Digest32, gone: usize, base: Digest32) -> (r: Ghost<Seq<Entry>>)
    requires
        exists|log: Seq<Entry>| log.len() == gone && #[trigger] through(start, log) == base,
    ensures
        r@.len() == gone,
        through(start, r@) == base,
{
    Ghost(choose|log: Seq<Entry>| log.len() == gone && #[trigger] through(start, log) == base)
}

impl View for FrameLog {
    type V = Seq<Entry>;

    open(in crate::frames) spec fn view(&self) -> Seq<Entry> {
        self.dropped@ + self.entries@
    }
}

impl FrameLog {
    /// How many of its first entries it dropped.
    pub open(in crate::frames) spec fn dropped(&self) -> nat {
        self.gone as nat
    }

    /// The entries that it kept.
    pub open spec fn kept(&self) -> Seq<Entry> {
        self@.skip(self.dropped() as int)
    }

    pub open(in crate::frames) spec fn root(&self) -> Digest32 {
        self.start
    }

    pub open(in crate::frames) spec fn inv(&self) -> bool {
        &&& self.entries.inv()
        &&& self.heads.inv()
        &&& self.heads@.len() == self.entries@.len()
        &&& self.once ==> once(self.entries@)
        &&& self.dropped@.len() == self.gone
        &&& self.gone + self.entries@.len() <= usize::MAX
        &&& self.base == through(self.start, self.dropped@)
        &&& places_are(self.places@, self.gone as nat, self.entries@)
        &&& forall|i: int|
            0 <= i < self.entries@.len() ==> #[trigger] self.heads@[i] == through(
                self.start,
                self@.take(self.gone + i + 1),
            )
    }
}

pub proof fn lemma_push(start: Digest32, log: Seq<Entry>, entry: Entry)
    ensures
        through(start, log.push(entry)) == link(through(start, log), entry),
{
    assert(log.push(entry).drop_last() =~= log);
}

/// Two logs of one length and one digest are one log, or the digest collides
/// on a link of theirs.
pub proof fn theorem_digest_is_the_log(start: Digest32, a: Seq<Entry>, b: Seq<Entry>)
    requires
        a.len() == b.len(),
        through(start, a) == through(start, b),
    ensures
        a == b || collide(start, a, b),
    decreases a.len(),
{
    if a.len() == 0 {
        assert(a =~= b);
    } else {
        let n = a.len() - 1;
        let p = through(start, a.drop_last());
        let q = through(start, b.drop_last());
        assert(a.take(n) =~= a.drop_last());
        assert(b.take(n) =~= b.drop_last());
        if link_parts(p, a.last()) == link_parts(q, b.last()) {
            assert(link_parts(p, a.last())[0] == p.0@ && link_parts(q, b.last())[0] == q.0@);
            assert(link_parts(p, a.last())[1] == link_parts(q, b.last())[1]);
            assert(link_parts(p, a.last())[2] == link_parts(q, b.last())[2]);
            assert(p.0 =~= q.0);
            assert(a.last().command.0.0 =~= b.last().command.0.0);
            assert(a.last().admission.0 =~= b.last().admission.0);
            theorem_digest_is_the_log(start, a.drop_last(), b.drop_last());
            if a.drop_last() == b.drop_last() {
                assert(a =~= a.drop_last().push(a.last()));
                assert(b =~= b.drop_last().push(b.last()));
            } else {
                let i = choose|i: int| #[trigger]
                    collide_at(start, a.drop_last(), b.drop_last(), i);
                assert(a.drop_last().take(i) =~= a.take(i));
                assert(b.drop_last().take(i) =~= b.take(i));
                assert(collide_at(start, a, b, i));
            }
        } else {
            assert(collide_at(start, a, b, n));
        }
    }
}

} // verus!
