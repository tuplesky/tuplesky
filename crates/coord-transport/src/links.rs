//! The links a node holds, by destination.
//!
//! A link is entered by a connection and left by one, in tasks of their own.
//! One that nothing holds any more is forgotten, or every client that comes
//! and goes would leave one behind. What a send finds here is what it sends
//! on, so a connection must never be in a link that is no longer here: this
//! end would read what comes in on it and could send nothing back, and the
//! other end would keep it and refuse every redial. So both happen with the
//! table locked.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

/// The links `L` by destination `K`.
///
/// What is locked in a link while the table is must never be held while the
/// table is asked for.
#[derive(Debug)]
pub(crate) struct Links<K, L>(Mutex<HashMap<K, Arc<L>>>);

impl<K: Eq + Hash, L> Links<K, L> {
    pub(crate) fn new() -> Self {
        Links(Mutex::new(HashMap::new()))
    }

    pub(crate) fn get(&self, key: &K) -> Option<Arc<L>> {
        self.0.lock().unwrap().get(key).cloned()
    }

    /// The link of `key`, `new` if there is none, for its budgets. It may be
    /// forgotten as soon as it is returned, so a connection goes in through
    /// [`Links::enter`].
    pub(crate) fn get_or(&self, key: K, new: impl FnOnce() -> L) -> Arc<L> {
        self.enter(key, new, Arc::clone)
    }

    /// Put something into the link of `key`, `new` if there is none: `into` is
    /// run while the link can't be forgotten.
    pub(crate) fn enter<T>(
        &self,
        key: K,
        new: impl FnOnce() -> L,
        into: impl FnOnce(&Arc<L>) -> T,
    ) -> T {
        let mut links = self.0.lock().unwrap();
        into(links.entry(key).or_insert_with(|| Arc::new(new())))
    }

    /// Forget `link` if it is still the one of `key` and is `idle`, which is
    /// asked while nothing can enter it.
    pub(crate) fn forget(&self, key: &K, link: &Arc<L>, idle: impl FnOnce(&L) -> bool) {
        let mut links = self.0.lock().unwrap();
        if links.get(key).is_some_and(|held| Arc::ptr_eq(held, link)) && idle(link) {
            links.remove(key);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    type Slot = Mutex<Option<&'static str>>;

    fn idle(link: &Slot) -> bool {
        link.lock().unwrap().is_none()
    }

    /// The last connection of a link leaves while another comes in, which has
    /// the link and isn't in it yet.
    #[test]
    fn a_link_is_not_forgotten_while_something_enters_it() {
        let links: Arc<Links<u8, Slot>> = Arc::new(Links::new());
        let link = links.get_or(1, || Mutex::new(None));
        let (forgotten, was_forgotten) = mpsc::channel();
        let entered = links.enter(1, Slot::default, |entering| {
            let (links, link) = (links.clone(), link.clone());
            std::thread::spawn(move || {
                links.forget(&1, &link, idle);
                forgotten.send(()).unwrap();
            });
            let early = was_forgotten.recv_timeout(Duration::from_millis(200));
            assert!(early.is_err(), "forgotten under what enters it");
            *entering.lock().unwrap() = Some("the newcomer");
            entering.clone()
        });
        was_forgotten.recv().unwrap();
        let held = links.get(&1).expect("a send finds the link");
        assert!(Arc::ptr_eq(&held, &entered));
        assert_eq!(*held.lock().unwrap(), Some("the newcomer"));
    }

    #[test]
    fn an_idle_link_is_forgotten_and_another_of_its_key_is_not() {
        let links: Links<u8, Slot> = Links::new();
        let first = links.get_or(1, Slot::default);
        links.forget(&1, &first, idle);
        assert_eq!(links.len(), 0);
        let second = links.get_or(1, Slot::default);
        links.forget(&1, &first, idle);
        assert!(Arc::ptr_eq(&second, &links.get(&1).unwrap()));
        *second.lock().unwrap() = Some("held");
        links.forget(&1, &second, idle);
        assert_eq!(links.len(), 1);
    }
}
