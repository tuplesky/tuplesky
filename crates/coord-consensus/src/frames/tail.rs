//! A vector that drops items at its front for no more than those cost. A log does that
//! all the time (TIP-0003 phase F5).
use alloc::vec::Vec;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The items after the dropped ones.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub(super) struct Tail<T> {
    items: Vec<T>,
    /// How many of `items` were dropped and are still there. Never more than are kept.
    idle: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> View for Tail<T> {
    type V = Seq<T>;

    closed spec fn view(&self) -> Seq<T> {
        self.items@.skip(self.idle as int)
    }
}

impl<T> Tail<T> {
    /// The dropped items are among those that it has.
    pub closed spec fn inv(&self) -> bool {
        self.idle <= self.items@.len()
    }
}

} // verus!
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy> Tail<T> {
    /// No items.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Seq::<T>::empty(),
    ))]
    pub(super) fn new() -> Self {
        let r = Tail {
            items: Vec::new(),
            idle: 0,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@ =~= Seq::<T>::empty());
        }
        r
    }

    /// How many there are.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == self@.len(),
    ))]
    pub(super) const fn len(&self) -> usize {
        self.items.len() - self.idle
    }

    /// All of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r@ == self@,
    ))]
    pub(super) fn as_slice(&self) -> &[T] {
        let r = &self.items.as_slice()[self.idle..];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(r@ =~= self@);
        }
        r
    }

    /// One of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            i < self@.len(),
        ensures
            r == self@[i as int],
    ))]
    pub(super) fn at(&self, i: usize) -> T {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.items.len() == self.items@.len());
        }
        self.items[self.idle + i]
    }

    /// Puts one at the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.push(item),
    ))]
    pub(super) fn push(&mut self, item: T) {
        self.items.push(item);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.push(item));
        }
    }

    /// Keeps the first `n`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            n <= old(self)@.len(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.take(n as int),
    ))]
    pub(super) fn cut(&mut self, n: usize) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.items.len() == self.items@.len());
        }
        self.items.truncate(self.idle + n);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.take(n as int));
        }
    }

    /// Drops the first `n`. It moves the others once as many were dropped as there are.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            n <= old(self)@.len(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.skip(n as int),
    ))]
    pub(super) fn drop_first(&mut self, n: usize) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.items.len() == self.items@.len());
        }
        self.idle += n;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.skip(n as int));
        }
        if self.idle < self.len() {
            return;
        }
        let mut items = Vec::with_capacity(self.items.len());
        let mut at = self.idle;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.idle <= at <= self.items@.len(),
                items@ == self.items@.subrange(self.idle as int, at as int),
            decreases
                self.items@.len() - at,
        ))]
        while at < self.items.len() {
            items.push(self.items[at]);
            at += 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(items@ =~= self.items@.subrange(self.idle as int, at as int));
            }
        }
        self.items = items;
        self.idle = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.skip(n as int));
        }
    }
}
