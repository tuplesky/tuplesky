//! Ordered maps and sets over a few keys, for the Kani harnesses alone
//! (task-d136, `cfg(kani)`).
//!
//! A `BTreeMap` is a tree of raw node pointers: a harness that inserts at
//! symbolic keys asks the solver to follow every shape the tree may take.
//! The outbox's harnesses check the outbox and not the standard library,
//! so under `cfg(kani)` its collections are these: one place for each of
//! the few keys a harness uses, and a mask of the places taken. They have
//! `BTreeMap`'s and `BTreeSet`'s names and answers for what the outbox
//! asks; `tests` runs both kinds over the same random operations.
//!
//! Holding a key outside the few panics, so a harness that outgrows its bound
//! fails instead of checking less than it says.

use alloc::boxed::Box;
use core::marker::PhantomData;
use core::ops::RangeInclusive;

use coord_types::ids::{LocalJournalSeq, ReplicaIncarnation};

use crate::effect::{BarrierId, BootId};

/// How many values a simple key takes: 0 to 3.
pub(crate) const VALUES: usize = 4;
/// How many keys a set may hold: a pair's.
const PLACES: usize = VALUES * VALUES;

/// The boot every barrier kept is of.
pub(crate) const BOOT: BootId = BootId([7; 16]);

/// The incarnation every barrier kept is of.
pub(crate) const GENERATION: ReplicaIncarnation = match ReplicaIncarnation::new(1) {
    Ok(i) => i,
    Err(_) => unreachable!(),
};

/// A key with a place, in the keys' order.
pub(crate) trait Place: Copy + 'static {
    /// The key of each place.
    const KEYS: &'static [Self];
    /// The key's place, or one past every place a mask has.
    fn place(&self) -> usize;
    /// The key's bit in a mask: none for a key no set may hold.
    fn bit(&self) -> u16 {
        let place = self.place();
        if place < PLACES { 1 << place } else { 0 }
    }
}

const fn seq(value: u64) -> LocalJournalSeq {
    match LocalJournalSeq::new(value) {
        Ok(seq) => seq,
        Err(_) => unreachable!(),
    }
}

/// The barrier of `sequence` that the harnesses use.
pub(crate) const fn barrier(sequence: u64) -> BarrierId {
    BarrierId {
        node_generation: GENERATION,
        boot_id: BOOT,
        sequence,
    }
}

fn simple(value: u64) -> usize {
    if value < VALUES as u64 {
        value as usize
    } else {
        PLACES
    }
}

impl Place for u64 {
    const KEYS: &'static [Self] = &[0, 1, 2, 3];
    fn place(&self) -> usize {
        simple(*self)
    }
}

impl Place for LocalJournalSeq {
    const KEYS: &'static [Self] = &[seq(0), seq(1), seq(2), seq(3)];
    fn place(&self) -> usize {
        simple(self.get())
    }
}

impl Place for BarrierId {
    const KEYS: &'static [Self] = &[barrier(0), barrier(1), barrier(2), barrier(3)];
    fn place(&self) -> usize {
        // The harnesses' other boot differs in the first byte.
        if self.boot_id.0[0] == BOOT.0[0] && self.node_generation.get() == GENERATION.get() {
            simple(self.sequence)
        } else {
            PLACES
        }
    }
}

macro_rules! pairs {
    ($first:ty, $at:expr) => {
        impl Place for ($first, u64) {
            const KEYS: &'static [Self] = &{
                let at = $at;
                let mut keys = [(at[0], 0); PLACES];
                let mut place = 0;
                while place < PLACES {
                    keys[place] = (at[place / VALUES], (place % VALUES) as u64);
                    place += 1;
                }
                keys
            };
            fn place(&self) -> usize {
                let (first, second) = (self.0.place(), self.1.place());
                if first < VALUES && second < VALUES {
                    first * VALUES + second
                } else {
                    PLACES
                }
            }
        }
    };
}
pairs!(BarrierId, [barrier(0), barrier(1), barrier(2), barrier(3)]);
pairs!(LocalJournalSeq, [seq(0), seq(1), seq(2), seq(3)]);

/// The keys of the places a mask holds, in order.
pub(crate) struct Keys<'a, K> {
    left: u16,
    of: PhantomData<&'a K>,
}

impl<'a, K: Place> Iterator for Keys<'a, K> {
    type Item = &'a K;

    fn next(&mut self) -> Option<&'a K> {
        if self.left == 0 {
            return None;
        }
        let place = self.left.trailing_zeros() as usize;
        self.left &= self.left - 1;
        Some(&K::KEYS[place])
    }
}

/// `BTreeSet`, over keys with a place.
#[derive(Debug, PartialEq)]
pub(crate) struct BTreeSet<K> {
    taken: u16,
    of: PhantomData<K>,
}

impl<K> Default for BTreeSet<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K> BTreeSet<K> {
    pub(crate) const fn new() -> Self {
        BTreeSet {
            taken: 0,
            of: PhantomData,
        }
    }
}

impl<K: Place> BTreeSet<K> {
    pub(crate) fn len(&self) -> usize {
        self.taken.count_ones() as usize
    }

    pub(crate) fn contains(&self, key: &K) -> bool {
        self.taken & key.bit() != 0
    }

    pub(crate) fn insert(&mut self, key: K) -> bool {
        let new = !self.contains(&key);
        assert!(key.bit() != 0, "a key past the harness's bound");
        self.taken |= key.bit();
        new
    }

    pub(crate) fn remove(&mut self, key: &K) -> bool {
        let held = self.contains(key);
        self.taken &= !key.bit();
        held
    }

    pub(crate) fn iter(&self) -> Keys<'_, K> {
        Keys {
            left: self.taken,
            of: PhantomData,
        }
    }

    pub(crate) fn first(&self) -> Option<&K> {
        self.iter().next()
    }

    pub(crate) fn pop_first(&mut self) -> Option<K> {
        let first = self.first().copied();
        self.taken &= self.taken.wrapping_sub(1);
        first
    }
}

impl<A: Place> BTreeSet<(A, u64)>
where
    (A, u64): Place,
{
    /// The pairs of one first key, which is the one range the outbox asks.
    pub(crate) fn range(&self, range: RangeInclusive<(A, u64)>) -> Keys<'_, (A, u64)> {
        let (first, last) = (range.start(), range.end());
        let place = first.0.place();
        assert!(place < VALUES && place == last.0.place());
        assert!(first.1 == 0 && last.1 == u64::MAX);
        Keys {
            left: self.taken & (0b1111 << (place * VALUES)),
            of: PhantomData,
        }
    }
}

impl<K: Place> IntoIterator for BTreeSet<K> {
    type Item = K;
    type IntoIter = core::iter::Copied<Keys<'static, K>>;

    fn into_iter(self) -> Self::IntoIter {
        Keys {
            left: self.taken,
            of: PhantomData,
        }
        .copied()
    }
}

/// `BTreeMap`, over simple keys.
#[derive(Debug)]
pub(crate) struct BTreeMap<K, V> {
    keys: BTreeSet<K>,
    /// Each in an object of its own: a write through a reference the
    /// solver doesn't know would otherwise touch the whole outbox.
    values: [Option<Box<V>>; VALUES],
}

impl<K: Place, V> BTreeMap<K, V> {
    pub(crate) const fn new() -> Self {
        BTreeMap {
            keys: BTreeSet::new(),
            values: [const { None }; VALUES],
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.keys.taken == 0
    }

    pub(crate) fn contains_key(&self, key: &K) -> bool {
        self.keys.contains(key)
    }

    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        // An index the solver knows costs it far less than a pointer it
        // doesn't.
        match key.place() {
            0 => self.values[0].as_deref(),
            1 => self.values[1].as_deref(),
            2 => self.values[2].as_deref(),
            3 => self.values[3].as_deref(),
            _ => None,
        }
    }

    pub(crate) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        match key.place() {
            0 => self.values[0].as_deref_mut(),
            1 => self.values[1].as_deref_mut(),
            2 => self.values[2].as_deref_mut(),
            3 => self.values[3].as_deref_mut(),
            _ => None,
        }
    }

    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.keys.insert(key);
        let value = Box::new(value);
        let before = match key.place() {
            0 => self.values[0].replace(value),
            1 => self.values[1].replace(value),
            2 => self.values[2].replace(value),
            _ => self.values[3].replace(value),
        };
        before.map(|value| *value)
    }

    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        self.keys.remove(key);
        let value = match key.place() {
            0 => self.values[0].take(),
            1 => self.values[1].take(),
            2 => self.values[2].take(),
            3 => self.values[3].take(),
            _ => None,
        };
        value.map(|value| *value)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.into_iter()
    }

    pub(crate) fn keys(&self) -> Keys<'_, K> {
        self.keys.iter()
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }
}

/// The entries of a map in key order.
pub(crate) struct Entries<'a, K, V> {
    map: &'a BTreeMap<K, V>,
    keys: Keys<'a, K>,
}

impl<'a, K: Place, V> Iterator for Entries<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        let key = self.keys.next()?;
        self.map.get(key).map(|value| (key, value))
    }
}

impl<'a, K: Place, V> IntoIterator for &'a BTreeMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = Entries<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        Entries {
            map: self,
            keys: self.keys.iter(),
        }
    }
}
