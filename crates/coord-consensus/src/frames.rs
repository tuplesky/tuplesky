//! The frame log as code (TIP-0003 phase F1, `docs/tip-0003-perf2.md`): what
//! the rules' steps do to a voter's log, how votes for it are counted, and what
//! a candidate selects. Pure, and nothing calls it yet.
//!
//! A log's digest at a position chains the entries through it, so a vote is a
//! position and a digest. Two logs with one digest are the same, or a collision
//! of the digest is in hand (`proof::theorem_digest_is_the_log`). `refine` ties
//! each function to the step of `frame_log::model` that it takes.
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::{Digest32, HashDomain};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::index::CommandMap;

pub mod count;
pub mod crossing;
mod kept;
pub mod machine;
pub mod replica;
pub mod rows;
pub mod select;
pub mod voter;
pub mod wire;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
pub mod refine;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// What stands at a position: a command as it was admitted (rule 1). The same
/// command under other admission facts is another entry (task-d14).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The command.
    pub command: CommandId,
    /// The digest of the facts it was admitted under.
    pub admission: Digest32,
}

/// The log's digest after `entry`, from the digest before it.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == link(*previous, *entry)))]
pub fn chain(previous: &Digest32, entry: &Entry) -> Digest32 {
    let parts: [&[u8]; 3] = [&previous.0, entry.command.as_bytes(), &entry.admission.0];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(parts@.map_values(|part: &[u8]| part@) =~= link_parts(*previous, *entry));
    }
    HashDomain::FrameLog.digest(&parts)
}

/// A log from its start, with its digest at every position. It can drop its first
/// entries: positions still count from the start, and it is the same log, but it
/// answers nothing of what is before the first entry that it kept.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone)]
pub struct FrameLog {
    /// The digest of the start: the domain's, and where its frames begin.
    start: Digest32,
    /// How many entries it dropped.
    gone: usize,
    /// The digest after them.
    base: Digest32,
    /// The entries that it kept.
    entries: Vec<Entry>,
    /// The digest after each of them.
    heads: Vec<Digest32>,
    /// Where each of their commands stands first among them.
    places: CommandMap<usize>,
    #[cfg(verus_keep_ghost)]
    dropped: Ghost<Seq<Entry>>,
}

impl core::fmt::Debug for FrameLog {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FrameLog")
            .field("start", &self.start)
            .field("gone", &self.gone)
            .field("entries", &self.entries)
            .finish_non_exhaustive()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameLog {
    /// A log with nothing after its start.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Seq::<Entry>::empty(),
            r.root() == start,
            r.dropped() == 0,
    ))]
    pub fn new(start: Digest32) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(Seq::<Entry>::empty().len() == 0 && through(start, Seq::<Entry>::empty()) == start);
        }
        let r = FrameLog {
            start,
            gone: 0,
            base: start,
            entries: Vec::new(),
            heads: Vec::new(),
            places: CommandMap::new(),
            #[cfg(verus_keep_ghost)]
            dropped: some_log(start, 0, start),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@ =~= Seq::<Entry>::empty());
        }
        r
    }

    /// A log that dropped its first `gone` entries, after which its digest is `base`,
    /// and kept none yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            exists|log: Seq<Entry>| log.len() == gone && #[trigger] through(start, log) == base,
        ensures
            r.inv(),
            r@.len() == gone,
            through(start, r@) == base,
            r.root() == start,
            r.dropped() == gone,
    ))]
    pub fn after(start: Digest32, gone: usize, base: Digest32) -> Self {
        let r = FrameLog {
            start,
            gone,
            base,
            entries: Vec::new(),
            heads: Vec::new(),
            places: CommandMap::new(),
            #[cfg(verus_keep_ghost)]
            dropped: some_log(start, gone, base),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@ =~= r.dropped@);
        }
        r
    }

    /// How many entries it has, with those that it dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == self@.len(),
    ))]
    pub const fn len(&self) -> usize {
        self.gone + self.entries.len()
    }

    /// Whether it has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == (self@.len() == 0),
    ))]
    pub const fn is_empty(&self) -> bool {
        self.gone == 0 && self.entries.len() == 0
    }

    /// How many of its first entries it dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == self.dropped() <= self@.len(),
    ))]
    pub const fn gone(&self) -> usize {
        self.gone
    }

    /// The entries that it kept, in order.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r@ == self.kept(),
    ))]
    pub fn entries(&self) -> &[Entry] {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.kept() =~= self.entries@);
        }
        self.entries.as_slice()
    }

    /// Its digest after the first `n` entries, if it has as many and still knows.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            (r is Some) == (self.dropped() <= n <= self@.len()),
            r is Some ==> r->0 == through(self.root(), self@.take(n as int)),
    ))]
    pub fn digest_at(&self, n: usize) -> Option<Digest32> {
        if n == self.gone {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.take(n as int) =~= self.dropped@);
            }
            return Some(self.base);
        }
        if n > self.gone && n - self.gone <= self.heads.len() {
            return Some(self.heads[n - self.gone - 1]);
        }
        None
    }

    /// Puts an entry at the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self)@.len() < usize::MAX,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.push(entry),
            final(self).root() == old(self).root(),
            final(self).dropped() == old(self).dropped(),
    ))]
    pub fn push(&mut self, entry: Entry) {
        let last = match self.heads.last() {
            Some(head) => *head,
            None => self.base,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_push(self.start, self@, entry);
            assert(self@.take(self@.len() as int) =~= self@);
            assert(self.entries@.len() == 0 ==> self@ =~= self.dropped@);
        }
        let head = chain(&last, &entry);
        if !self.places.contains_key(&entry.command) {
            self.places
                .insert(entry.command, self.gone + self.entries.len());
        }
        self.entries.push(entry);
        self.heads.push(head);
        #[cfg(verus_keep_ghost)]
        proof! {
            let whole = self@;
            assert(whole =~= old(self)@.push(entry));
            assert forall|i: int| 0 <= i < self.entries@.len() implies #[trigger] self.heads@[i]
                == through(self.start, whole.take(self.gone + i + 1)) by {
                if i + 1 < self.entries@.len() {
                    assert(whole.take(self.gone + i + 1) =~= old(self)@.take(self.gone + i + 1));
                } else {
                    assert(whole.take(self.gone + i + 1) =~= whole);
                }
            }
        }
    }

    /// Puts at the end what `entries` has after its first `skip`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            skip <= entries@.len(),
            old(self)@.len() + entries@.len() - skip <= usize::MAX,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@ + entries@.skip(skip as int),
            final(self).root() == old(self).root(),
            final(self).dropped() == old(self).dropped(),
    ))]
    pub fn append(&mut self, entries: &[Entry], skip: usize) {
        let mut k = skip;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@ + entries@.subrange(skip as int, k as int));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                skip <= k <= entries@.len(),
                old(self)@.len() + entries@.len() - skip <= usize::MAX,
                self.inv(),
                self.root() == old(self).root(),
                self.dropped() == old(self).dropped(),
                self@ == old(self)@ + entries@.subrange(skip as int, k as int),
            decreases
                entries@.len() - k,
        ))]
        while k < entries.len() {
            self.push(entries[k]);
            k += 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@ =~= old(self)@ + entries@.subrange(skip as int, k as int));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@ + entries@.skip(skip as int));
        }
    }

    /// Keeps the first `n` entries, which are no fewer than it dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self).dropped() <= n <= old(self)@.len(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.take(n as int),
            final(self).root() == old(self).root(),
            final(self).dropped() == old(self).dropped(),
    ))]
    pub fn cut(&mut self, n: usize) {
        let keep = n - self.gone;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                keep <= self.entries@.len() <= old(self).entries@.len(),
                self.gone + old(self).entries@.len() <= usize::MAX,
                self.entries@ == old(self).entries@.take(self.entries@.len() as int),
                self.heads == old(self).heads,
                self.start == old(self).start,
                self.gone == old(self).gone,
                self.base == old(self).base,
                self.dropped == old(self).dropped,
                places_are(self.places@, self.gone as nat, self.entries@),
            decreases
                self.entries@.len(),
        ))]
        while self.entries.len() > keep {
            let at = self.entries.len() - 1;
            let command = self.entries[at].command;
            self.entries.truncate(at);
            if self.places.get(&command).copied() == Some(self.gone + at) {
                self.places.remove(&command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.entries@ =~= old(self).entries@.take(at as int));
            }
        }
        self.heads.truncate(keep);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.take(n as int));
            assert forall|i: int| 0 <= i < keep implies #[trigger] self.heads@[i]
                == through(self.start, self@.take(self.gone + i + 1)) by {
                assert(self@.take(self.gone + i + 1) =~= old(self)@.take(self.gone + i + 1));
            }
        }
    }

    /// Drops the first `n` entries. It is the same log, and knows less of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self).dropped() <= n <= old(self)@.len(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
            final(self).root() == old(self).root(),
            final(self).dropped() == n,
    ))]
    pub fn drop_first(&mut self, n: usize) {
        let less = n - self.gone;
        let base = if less == 0 {
            self.base
        } else {
            self.heads[less - 1]
        };
        let mut entries: Vec<Entry> = Vec::new();
        let mut heads: Vec<Digest32> = Vec::new();
        let mut places: CommandMap<usize> = CommandMap::new();
        let mut at = less;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                less <= at <= self.entries@.len(),
                self.gone + self.entries@.len() <= usize::MAX,
                self.heads@.len() == self.entries@.len(),
                n == self.gone + less,
                entries@ == self.entries@.subrange(less as int, at as int),
                heads@ == self.heads@.subrange(less as int, at as int),
                places_are(places@, n as nat, entries@),
            decreases
                self.entries@.len() - at,
        ))]
        while at < self.entries.len() {
            let entry = self.entries[at];
            if !places.contains_key(&entry.command) {
                places.insert(entry.command, self.gone + at);
            }
            entries.push(entry);
            heads.push(self.heads[at]);
            at += 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(entries@ =~= self.entries@.subrange(less as int, at as int));
                assert(heads@ =~= self.heads@.subrange(less as int, at as int));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(base == through(self.start, self@.take(n as int))) by {
                assert(self@.take(self.gone as int) =~= self.dropped@);
            }
            self.dropped@ = self@.take(n as int);
        }
        self.gone = n;
        self.base = base;
        self.entries = entries;
        self.heads = heads;
        self.places = places;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@);
            assert forall|i: int| 0 <= i < self.entries@.len() implies #[trigger] self.heads@[i]
                == through(self.start, self@.take(self.gone + i + 1)) by {
                assert(self.heads@[i] == old(self).heads@[less + i]);
            }
        }
    }

    /// Where it has the command first, under any admission facts (rule 1). It knows
    /// nothing of those that it dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r is Some == has(self.kept(), *command),
            r is Some ==> self.dropped() <= r->0 < self@.len() && self@[r->0 as int].command == *command,
    ))]
    pub fn find(&self, command: &CommandId) -> Option<usize> {
        let found = self.places.get(command).copied();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.kept() =~= self.entries@);
        }
        found
    }

    /// Whether it kept the command, under any admission facts (rule 1).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == has(self.kept(), *command),
    ))]
    pub fn has(&self, command: &CommandId) -> bool {
        self.find(command).is_some()
    }
}
