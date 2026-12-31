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

/// A log from its start, with its digest at every position.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct FrameLog {
    /// The digest of the start: the domain's, and where its frames begin.
    start: Digest32,
    entries: Vec<Entry>,
    /// The digest after each entry.
    heads: Vec<Digest32>,
    /// Where each command stands first.
    places: CommandMap<usize>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameLog {
    /// A log with nothing after its start.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Seq::<Entry>::empty(),
            r.root() == start,
    ))]
    pub fn new(start: Digest32) -> Self {
        FrameLog {
            start,
            entries: Vec::new(),
            heads: Vec::new(),
            places: CommandMap::new(),
        }
    }

    /// How many entries it has.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.len()))]
    pub const fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether it has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (self@.len() == 0)))]
    pub const fn is_empty(&self) -> bool {
        self.entries.len() == 0
    }

    /// Its entries, in order.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@))]
    pub fn entries(&self) -> &[Entry] {
        self.entries.as_slice()
    }

    /// Its digest after the first `n` entries, if it has as many.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            (r is Some) == (n <= self@.len()),
            r is Some ==> r->0 == through(self.root(), self@.take(n as int)),
    ))]
    pub fn digest_at(&self, n: usize) -> Option<Digest32> {
        if n == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.take(0).len() == 0);
            }
            return Some(self.start);
        }
        if n <= self.heads.len() {
            return Some(self.heads[n - 1]);
        }
        None
    }

    /// Puts an entry at the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.push(entry),
            final(self).root() == old(self).root(),
    ))]
    pub fn push(&mut self, entry: Entry) {
        let last = match self.heads.last() {
            Some(head) => *head,
            None => self.start,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_push(self.start, self.entries@, entry);
            assert(self.entries@.take(self.entries@.len() as int) =~= self.entries@);
        }
        let head = chain(&last, &entry);
        if !self.places.contains_key(&entry.command) {
            self.places.insert(entry.command, self.entries.len());
        }
        self.entries.push(entry);
        self.heads.push(head);
        #[cfg(verus_keep_ghost)]
        proof! {
            let whole = self.entries@;
            assert forall|i: int| 0 <= i < whole.len() implies #[trigger] self.heads@[i]
                == through(self.start, whole.take(i + 1)) by {
                if i + 1 < whole.len() {
                    assert(whole.take(i + 1) =~= old(self).entries@.take(i + 1));
                } else {
                    assert(whole.take(i + 1) =~= whole);
                }
            }
        }
    }

    /// Puts at the end what `entries` has after its first `skip`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            skip <= entries@.len(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@ + entries@.skip(skip as int),
            final(self).root() == old(self).root(),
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
                self.inv(),
                self.root() == old(self).root(),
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

    /// Keeps the first `n` entries.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            n <= old(self)@.len(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.take(n as int),
            final(self).root() == old(self).root(),
    ))]
    pub fn cut(&mut self, n: usize) {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                n <= self.entries@.len() <= old(self).entries@.len(),
                self.entries@ == old(self).entries@.take(self.entries@.len() as int),
                self.heads == old(self).heads,
                self.start == old(self).start,
                places_are(self.places@, self.entries@),
            decreases
                self.entries@.len(),
        ))]
        while self.entries.len() > n {
            let at = self.entries.len() - 1;
            let command = self.entries[at].command;
            self.entries.truncate(at);
            if self.places.get(&command).copied() == Some(at) {
                self.places.remove(&command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.entries@ =~= old(self).entries@.take(at as int));
            }
        }
        self.heads.truncate(n);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.entries@ =~= old(self).entries@.take(n as int));
            assert forall|i: int| 0 <= i < n implies #[trigger] self.heads@[i]
                == through(self.start, self.entries@.take(i + 1)) by {
                assert(self.entries@.take(i + 1) =~= old(self).entries@.take(i + 1));
            }
        }
    }

    /// Where it has the command first, under any admission facts (rule 1).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r is Some == has(self@, *command),
            r is Some ==> r->0 < self@.len() && self@[r->0 as int].command == *command,
    ))]
    pub fn find(&self, command: &CommandId) -> Option<usize> {
        self.places.get(command).copied()
    }

    /// Whether it has the command, under any admission facts (rule 1).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == has(self@, *command),
    ))]
    pub fn has(&self, command: &CommandId) -> bool {
        self.find(command).is_some()
    }
}
