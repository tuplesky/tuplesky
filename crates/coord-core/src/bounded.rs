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

/// What a pair may start with: a key that has a place in every pair.
pub(crate) trait First: Place {
    /// The pair of each place.
    const PAIRS: &'static [(Self, u64)];
}

impl<A: First> Place for (A, u64) {
    const KEYS: &'static [Self] = A::PAIRS;
    fn place(&self) -> usize {
        let (first, second) = (self.0.place(), self.1.place());
        if first < VALUES && second < VALUES {
            first * VALUES + second
        } else {
            PLACES
        }
    }
}

macro_rules! first {
    ($first:ty, $at:expr) => {
        impl First for $first {
            const PAIRS: &'static [(Self, u64)] = &{
                let at = $at;
                let mut pairs = [(at[0], 0); PLACES];
                let mut place = 0;
                while place < PLACES {
                    pairs[place] = (at[place / VALUES], (place % VALUES) as u64);
                    place += 1;
                }
                pairs
            };
        }
    };
}
first!(BarrierId, [barrier(0), barrier(1), barrier(2), barrier(3)]);
first!(LocalJournalSeq, [seq(0), seq(1), seq(2), seq(3)]);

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

impl<A: First> BTreeSet<(A, u64)> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::collections;
    use alloc::vec::Vec;
    use core::fmt::Debug;

    /// A xorshift generator: the same operations every run.
    struct Random(u64);

    impl Random {
        fn below(&mut self, end: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 32) as usize % end
        }
    }

    const STEPS: usize = 20_000;

    fn sets_agree<K: Place + Ord + Debug>() {
        let mut random = Random(0x2545_f491_4f6c_dd1d);
        let mut ours = BTreeSet::<K>::default();
        let mut std = collections::BTreeSet::new();
        for _ in 0..STEPS {
            let key = K::KEYS[random.below(K::KEYS.len())];
            match random.below(5) {
                0 | 1 => assert_eq!(ours.insert(key), std.insert(key)),
                2 => assert_eq!(ours.remove(&key), std.remove(&key)),
                3 => assert_eq!(ours.pop_first(), std.pop_first()),
                _ => {
                    let all: BTreeSet<K> = BTreeSet {
                        taken: ours.taken,
                        of: PhantomData,
                    };
                    assert!(all.into_iter().eq(std.iter().copied()));
                }
            }
            assert_eq!(ours.contains(&key), std.contains(&key));
            assert_eq!(ours.len(), std.len());
            assert_eq!(ours.first(), std.first());
            assert!(ours.iter().eq(&std));
        }
    }

    fn ranges_agree<A: First + Ord + Debug>() {
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        let mut ours = BTreeSet::<(A, u64)>::new();
        let mut std = collections::BTreeSet::new();
        for _ in 0..STEPS {
            let pair = <(A, u64)>::KEYS[random.below(PLACES)];
            if random.below(2) == 0 {
                assert_eq!(ours.insert(pair), std.insert(pair));
            } else {
                assert_eq!(ours.remove(&pair), std.remove(&pair));
            }
            let first = A::KEYS[random.below(VALUES)];
            let range = (first, 0)..=(first, u64::MAX);
            assert!(ours.range(range.clone()).eq(std.range(range)));
        }
    }

    fn maps_agree<K: Place + Ord + Debug>() {
        let mut random = Random(0xda94_2042_e4dd_58b5);
        let mut ours = BTreeMap::<K, usize>::new();
        let mut std = collections::BTreeMap::new();
        for step in 0..STEPS {
            let key = K::KEYS[random.below(K::KEYS.len())];
            match random.below(4) {
                0 | 1 => assert_eq!(ours.insert(key, step), std.insert(key, step)),
                2 => assert_eq!(ours.remove(&key), std.remove(&key)),
                _ => {
                    let (ours, std) = (ours.get_mut(&key), std.get_mut(&key));
                    assert_eq!(ours, std);
                    if let (Some(ours), Some(std)) = (ours, std) {
                        (*ours, *std) = (step, step);
                    }
                }
            }
            assert_eq!(ours.get(&key), std.get(&key));
            assert_eq!(ours.contains_key(&key), std.contains_key(&key));
            assert_eq!((ours.len(), ours.is_empty()), (std.len(), std.is_empty()));
            assert!(ours.iter().eq(&std));
            assert!(ours.keys().eq(std.keys()));
            assert!(ours.values().eq(std.values()));
        }
    }

    #[test]
    fn a_bounded_set_answers_as_a_btree_set() {
        sets_agree::<u64>();
        sets_agree::<BarrierId>();
        sets_agree::<LocalJournalSeq>();
        sets_agree::<(BarrierId, u64)>();
        sets_agree::<(LocalJournalSeq, u64)>();
        ranges_agree::<BarrierId>();
        ranges_agree::<LocalJournalSeq>();
    }

    #[test]
    fn a_bounded_map_answers_as_a_btree_map() {
        maps_agree::<u64>();
        maps_agree::<BarrierId>();
        maps_agree::<LocalJournalSeq>();
    }

    /// Every key has the place it stands at, in the keys' order, and a key
    /// that is none of them has no bit.
    #[test]
    fn a_key_has_its_place() {
        fn places<K: Place + Ord + Debug>(outside: K) {
            assert!(K::KEYS.is_sorted());
            let places: Vec<usize> = K::KEYS.iter().map(Place::place).collect();
            assert!(places.into_iter().eq(0..K::KEYS.len()));
            assert_eq!(outside.bit(), 0);
        }
        let other = BarrierId {
            boot_id: BootId([8; 16]),
            ..barrier(1)
        };
        places(VALUES as u64);
        places(seq(VALUES as u64));
        places(barrier(VALUES as u64));
        places(other);
        places((other, 1));
        places((seq(1), VALUES as u64));
    }
}
