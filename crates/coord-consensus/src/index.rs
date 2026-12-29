//! What the replica machines look things up in (task-d139): a map and a set
//! by a command's identity, and a map by a conflict key.
//!
//! Each is one collection of [`digest`](crate::digest) or of the standard
//! library, and each method one call of it. Verus has no contract for
//! hashbrown's collections, nor for the order of `Vec<u8>`, so the
//! contracts here are assumed, and they say only that a map is a map.
#![cfg_attr(verus_keep_ghost, verus::trusted)]

use alloc::collections::btree_map;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use core::fmt;
use core::ops::Deref;

use coord_types::CommandId;
use coord_types::identity::Digest32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::IteratorSpec;

use crate::digest::{self, DigestMap, DigestSet};

/// A map by command identity.
#[cfg_attr(
    verus_keep_ghost,
    verus_verify,
    verifier::external_body,
    verifier::accept_recursive_types(V)
)]
pub struct CommandMap<V>(DigestMap<CommandId, V>);

/// A set of command identities.
#[cfg_attr(verus_keep_ghost, verus_verify, verifier::external_body)]
pub struct CommandSet(DigestSet<CommandId>);

/// A map by conflict key, ordered by it.
#[cfg_attr(
    verus_keep_ghost,
    verus_verify,
    verifier::external_body,
    verifier::accept_recursive_types(V)
)]
pub struct KeyMap<V>(BTreeMap<Vec<u8>, V>);

#[cfg(verus_keep_ghost)]
verus! {

impl<V> View for CommandMap<V> {
    type V = Map<CommandId, V>;

    uninterp spec fn view(&self) -> Map<CommandId, V>;
}

impl View for CommandSet {
    type V = Set<CommandId>;

    uninterp spec fn view(&self) -> Set<CommandId>;
}

impl<V> View for KeyMap<V> {
    type V = Map<Seq<u8>, V>;

    uninterp spec fn view(&self) -> Map<Seq<u8>, V>;
}

/// `after` is what `keep` keeps of the map `before`.
#[verifier::prophetic]
pub open spec fn sieved<K, V, F: Fn(&K, &V) -> bool>(
    before: Map<K, V>,
    after: Map<K, V>,
    keep: F,
) -> bool {
    &&& forall|k: K| #[trigger]
        after.contains_key(k) ==> before.contains_key(k) && after[k] == before[k] && keep.ensures(
            (&k, &before[k]),
            true,
        )
    &&& forall|k: K| #[trigger]
        before.contains_key(k) ==> after.contains_key(k) || keep.ensures((&k, &before[k]), false)
}

/// `after` is what `keep` keeps of the set `before`.
#[verifier::prophetic]
pub open spec fn sieved_set<T, F: Fn(&T) -> bool>(before: Set<T>, after: Set<T>, keep: F) -> bool {
    &&& forall|t: T| #[trigger]
        after.contains(t) ==> before.contains(t) && keep.ensures((&t,), true)
    &&& forall|t: T| #[trigger]
        before.contains(t) ==> after.contains(t) || keep.ensures((&t,), false)
}

} // verus!
/// Keep the entries of `map` that `keep` keeps, in one walk of it.
#[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(
    requires
        btree_map_inv(old(map)),
        forall|k: K| #[trigger] old(map)@.contains_key(k) ==> keep.requires((&k, &old(map)@[k])),
    ensures
        btree_map_inv(final(map)),
        sieved(old(map)@, final(map)@, keep),
))]
pub fn keep_in_map<K: Ord, V, F: Fn(&K, &V) -> bool>(map: &mut BTreeMap<K, V>, keep: F) {
    map.retain(|k, v| keep(k, v));
}

/// Keep the members of `set` that `keep` keeps, in one walk of it.
#[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(
    requires
        btree_set_inv(old(set)),
        forall|t: T| #[trigger] old(set)@.contains(t) ==> keep.requires((&t,)),
    ensures
        btree_set_inv(final(set)),
        sieved_set(old(set)@, final(set)@, keep),
))]
pub fn keep_in_set<T: Ord, F: Fn(&T) -> bool>(set: &mut BTreeSet<T>, keep: F) {
    set.retain(keep);
}

/// The first entry of an index by sequence number that is numbered `from`
/// or later.
#[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
    requires
        btree_set_inv(index),
    ensures
        match r {
            Some(first) => index@.contains(*first) && first.0 >= from
                && forall|key: (u64, CommandId)| #[trigger] index@.contains(key)
                    && key.0 >= from ==> key.0 >= first.0,
            None => forall|key: (u64, CommandId)| #[trigger] index@.contains(key)
                ==> key.0 < from,
        },
))]
pub fn first_from(index: &BTreeSet<(u64, CommandId)>, from: u64) -> Option<&(u64, CommandId)> {
    index.range((from, CommandId(Digest32([0; 32])))..).next()
}

/// Whether two byte strings, two conflict keys or two responses, are the
/// same.
#[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r => ensures r == (a@ == b@)))]
pub fn same_key(a: &[u8], b: &[u8]) -> bool {
    a == b
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<V> CommandMap<V> {
    /// An empty map.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r@ == Map::<CommandId, V>::empty(),
    ))]
    pub fn new() -> Self {
        CommandMap(digest::map())
    }

    /// The value of `command`.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == (if self@.contains_key(*command) { Some(&self@[*command]) } else { None }),
    ))]
    pub fn get(&self, command: &CommandId) -> Option<&V> {
        self.0.get(command)
    }

    /// The value of `command`, to change.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            match r {
                Some(value) => old(self)@.contains_key(*command)
                    && *value == old(self)@[*command]
                    && final(self)@ == old(self)@.insert(*command, *final(value)),
                None => !old(self)@.contains_key(*command) && final(self)@ == old(self)@,
            },
    ))]
    pub fn get_mut(&mut self, command: &CommandId) -> Option<&mut V> {
        self.0.get_mut(command)
    }

    /// Whether `command` has a value.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == self@.contains_key(*command),
    ))]
    pub fn contains_key(&self, command: &CommandId) -> bool {
        self.0.contains_key(command)
    }

    /// Set the value of `command`, and return the one it had.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            final(self)@ == old(self)@.insert(command, value),
            r == (if old(self)@.contains_key(command) { Some(old(self)@[command]) } else { None }),
    ))]
    pub fn insert(&mut self, command: CommandId, value: V) -> Option<V> {
        self.0.insert(command, value)
    }

    /// Take the value of `command` out.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            final(self)@ == old(self)@.remove(*command),
            r == (if old(self)@.contains_key(*command) { Some(old(self)@[*command]) } else { None }),
    ))]
    pub fn remove(&mut self, command: &CommandId) -> Option<V> {
        self.0.remove(command)
    }

    /// The commands with a value, each once, in no order that means
    /// anything.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            r@.to_set() == self@.dom(),
            r@.no_duplicates(),
    ))]
    pub fn commands(&self) -> Vec<CommandId> {
        self.0.keys().copied().collect()
    }

    /// Drop every value.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(
        ensures final(self)@ == Map::<CommandId, V>::empty(),
    ))]
    pub fn clear(&mut self) {
        self.0.clear();
    }

    /// Keep the values that `keep` keeps, in one walk of the map.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(
        requires
            forall|c: CommandId| #[trigger] old(self)@.contains_key(c)
                ==> keep.requires((&c, &old(self)@[c])),
        ensures sieved(old(self)@, final(self)@, keep),
    ))]
    pub fn keep<F: Fn(&CommandId, &V) -> bool>(&mut self, keep: F) {
        self.0.retain(|c, v| keep(c, v));
    }

    /// How many commands have a value.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == self@.len(),
    ))]
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

/// The map itself, to read, for the code that no proof covers yet.
impl<V> Deref for CommandMap<V> {
    type Target = DigestMap<CommandId, V>;

    fn deref(&self) -> &DigestMap<CommandId, V> {
        &self.0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandSet {
    /// An empty set.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r@ == Set::<CommandId>::empty(),
    ))]
    pub fn new() -> Self {
        CommandSet(digest::set())
    }

    /// Whether `command` is in the set.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == self@.contains(*command),
    ))]
    pub fn contains(&self, command: &CommandId) -> bool {
        self.0.contains(command)
    }

    /// Put `command` in the set, and say whether it was not there.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            final(self)@ == old(self)@.insert(command),
            r == !old(self)@.contains(command),
    ))]
    pub fn insert(&mut self, command: CommandId) -> bool {
        self.0.insert(command)
    }

    /// Take `command` out of the set, and say whether it was there.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            final(self)@ == old(self)@.remove(*command),
            r == old(self)@.contains(*command),
    ))]
    pub fn remove(&mut self, command: &CommandId) -> bool {
        self.0.remove(command)
    }

    /// Whether the set is empty.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == (self@.len() == 0),
    ))]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The commands in the set, each once, in no order that means anything.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            r@.to_set() == self@,
            r@.no_duplicates(),
    ))]
    pub fn to_vec(&self) -> Vec<CommandId> {
        self.0.iter().copied().collect()
    }
}

impl CommandSet {
    /// The set itself, which no proof reads.
    pub fn as_set(&self) -> &DigestSet<CommandId> {
        &self.0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<V> KeyMap<V> {
    /// An empty map.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r@ == Map::<Seq<u8>, V>::empty(),
    ))]
    pub fn new() -> Self {
        KeyMap(BTreeMap::new())
    }

    /// The value of `key`.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures r == (if self@.contains_key(key@) { Some(&self@[key@]) } else { None }),
    ))]
    pub fn get(&self, key: &[u8]) -> Option<&V> {
        self.0.get(key)
    }

    /// The value of `key`, to change.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            match r {
                Some(value) => old(self)@.contains_key(key@)
                    && *value == old(self)@[key@]
                    && final(self)@ == old(self)@.insert(key@, *final(value)),
                None => !old(self)@.contains_key(key@) && final(self)@ == old(self)@,
            },
    ))]
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.0.get_mut(key)
    }

    /// Set the value of `key`.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(
        ensures final(self)@ == old(self)@.insert(key@, value),
    ))]
    pub fn insert(&mut self, key: Vec<u8>, value: V) {
        self.0.insert(key, value);
    }

    /// Every key with its value, in the order of the keys.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            forall|i: int, j: int|
                0 <= i < j < r@.len() ==> (#[trigger] r@[i]).0@ != (#[trigger] r@[j]).0@,
            forall|i: int| 0 <= i < r@.len() ==> self@.contains_key((#[trigger] r@[i]).0@)
                && self@[r@[i].0@] == r@[i].1,
            forall|key: Seq<u8>| #[trigger] self@.contains_key(key)
                ==> exists|i: int| 0 <= i < r@.len() && (#[trigger] r@[i]).0@ == key,
    ))]
    pub fn into_entries(self) -> Vec<(Vec<u8>, V)> {
        self.0.into_iter().collect()
    }

    /// Every value, in the order of the keys.
    #[cfg_attr(verus_keep_ghost, verifier::external_body, verus_spec(r =>
        ensures
            r.remaining().unref().to_set() == self@.values(),
            r.decrease() is Some,
    ))]
    pub fn values(&self) -> btree_map::Values<'_, Vec<u8>, V> {
        self.0.values()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<V: Clone> Clone for CommandMap<V> {
    #[cfg_attr(verus_keep_ghost, verifier::external_body)]
    fn clone(&self) -> Self {
        CommandMap(self.0.clone())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Clone for CommandSet {
    #[cfg_attr(verus_keep_ghost, verifier::external_body)]
    fn clone(&self) -> Self {
        CommandSet(self.0.clone())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<V: Clone> Clone for KeyMap<V> {
    #[cfg_attr(verus_keep_ghost, verifier::external_body)]
    fn clone(&self) -> Self {
        KeyMap(self.0.clone())
    }
}

impl<V: fmt::Debug> fmt::Debug for CommandMap<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Debug for CommandSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<V: fmt::Debug> fmt::Debug for KeyMap<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
