//! Command descriptors with atomic initialization, path evidence, bounded
//! capacity and closure traversal (tasks 20-21; design Section 4.7;
//! prototype `getCmdDescSeq`, `getDepAndHashes`, `keyInfo`,
//! `recordLeaderHash`).
//!
//! Installing a command's initialized state (payload binding, phase,
//! dependencies, per-key path digests) and exposing it through the
//! conflict index is one transition of [`CommandTable::initialize`]. A
//! descriptor created by early leader evidence ([`CommandTable::expect`])
//! is a placeholder: it is not in the conflict index and reports no
//! phase, so a conflicting command initialized meanwhile cannot see it as
//! processed state and the dependency-phase guards treat it as unknown.
//!
//! Capacity bounds new work: when the table is full, initialization is
//! refused with [`InitError::Backpressure`]; records in ACCEPT or COMMIT
//! are never evicted to make room, only executed records can be retired.
//!
//! "Only executed records can be retired" is a rule about what may be
//! forgotten, not a reason to forget nothing. A table that never retired
//! anything would make its capacity a bound on how many commands a
//! replica may execute *in its lifetime* rather than on how much
//! unresolved work it holds: the sixty-fifth command of a
//! sixty-four-record table would be refused for ever, on an otherwise
//! idle replica. So [`CommandTable::reclaim`] runs when the table is
//! full and before anything is refused, and backpressure afterwards
//! means what it says -- this much work really is outstanding.
use alloc::collections::{BTreeSet, VecDeque};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::Ballot;
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::digest::DigestSet;
use crate::graph::{ClosureCursor, ClosureProgress, PathLog, Position, combined_path};
use crate::index::{CommandMap, CommandSet, KeyMap, same_key};
use crate::phase::{GuardViolation, Phase, guard_accept, guard_commit, guard_execute};

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {laws, lemma_keys_of, crate::phase::proof::phase::comparisons};

} // verus!
/// The admission a command decided as nothing holds in place of
/// attested facts (task-d121, C2): `HashDomain::DecidedNothing` over
/// `nothing`, written out so a hot check compares bytes rather than
/// hashing (`the_nothing_admission_is_its_domains_digest` pins it).
///
/// A record holding it is initialized, and it binds as any admission
/// does: a vote, a Sync entry or a report under it differs from one
/// under attested facts, so every check that refuses two admissions of
/// one command refuses a nothing beside facts. What it never has is a
/// payload: no payload row is written, fetched or asked for under it,
/// and its execution has no effect.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const NOTHING_ADMISSION: Digest32 = Digest32([
    0xaa, 0xfe, 0x4d, 0xac, 0xfc, 0xc0, 0xc0, 0xff, 0x3b, 0x90, 0xa0, 0x30, 0xc5, 0xec, 0xda, 0x80,
    0x6f, 0xd4, 0x13, 0xfc, 0x57, 0x82, 0x08, 0xce, 0x7a, 0xba, 0xfa, 0xa8, 0xba, 0x30, 0x6c, 0x84,
]);

/// Whether `admission` is the nothing value ([`NOTHING_ADMISSION`]).
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (*admission == NOTHING_ADMISSION)))]
pub fn is_nothing(admission: &Digest32) -> bool {
    *admission == NOTHING_ADMISSION
}

/// A command as this replica knows it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CommandRecord {
    /// Phase.
    pub phase: Phase,
    /// Direct dependencies (local order until the leader's is adopted).
    pub deps: Vec<CommandId>,
    /// Conflict keys of the payload.
    pub keys: Vec<Vec<u8>>,
    /// Digest of what was bound beside the command identity: the
    /// admission this replica accepted the command under
    /// ([`coord_core::capability::admission_digest`]). `None` for a
    /// placeholder, which has bound nothing yet.
    ///
    /// The identity is already the record's key, so repeating it here
    /// would bind nothing. What is not in the identity, and must be, is
    /// the admission: a second presentation of the same command under
    /// different attested facts is a [`InitError::PayloadConflict`]
    /// rather than a silent replacement, and the digest travels in this
    /// replica's acknowledgements so no quorum can form across replicas
    /// that accepted different facts.
    pub payload: Option<Digest32>,
    /// Per-key path digests through this command: the local ones at
    /// initialization, replaced by the leader's once its order is
    /// recorded, so a record restored after a crash resumes its logs at
    /// the synchronized anchor rather than a stale local digest.
    pub paths: Vec<(Vec<u8>, Digest32)>,
    /// Leader sequence number the paths were synchronized at, if the
    /// leader's order has been recorded for this command.
    pub synced_seq: Option<u64>,
    /// Combined path evidence (what a fast acknowledgement carries).
    pub path: Digest32,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandRecord {
    /// Whether this record holds the command decided, or accepted, as
    /// nothing (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (self.payload == Some(NOTHING_ADMISSION)),
    ))]
    pub fn is_nothing(&self) -> bool {
        match &self.payload {
            Some(payload) => is_nothing(payload),
            None => false,
        }
    }

    /// The attested facts this record holds the command under: its
    /// admission, unless that is none or the nothing value, which no
    /// payload goes with.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == if self.payload == Some(NOTHING_ADMISSION) { None } else { self.payload },
    ))]
    pub fn facts(&self) -> Option<Digest32> {
        match self.payload {
            Some(p) if !is_nothing(&p) => Some(p),
            _ => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandRecord {
    /// What is held of a command known by its identity only.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures is_placeholder(r)))]
    fn placeholder() -> Self {
        CommandRecord {
            phase: Phase::Start,
            deps: Vec::new(),
            keys: Vec::new(),
            payload: None,
            paths: Vec::new(),
            synced_seq: None,
            path: crate::graph::empty_path(),
        }
    }

    /// Put each of `paths` in place of the path held for its key.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            *final(self) == (CommandRecord { paths: final(self).paths, ..*old(self) }),
            replaced(old(self).paths@, final(self).paths@, paths@),
    ))]
    fn set_paths(&mut self, paths: &[(Vec<u8>, Digest32)]) {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == paths@,
                *self == (CommandRecord { paths: self.paths, ..*old(self) }),
                replaced(old(self).paths@, self.paths@, paths@.take(iter.index())),
        ))]
        for (key, digest) in paths {
            let mut i = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    i <= self.paths@.len(),
                    forall|j: int| 0 <= j < i ==> (#[trigger] self.paths@[j]).0@ != key@,
                decreases self.paths@.len() - i,
            ))]
            while i < self.paths.len() && !same_key(&self.paths[i].0, key) {
                i += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_first_set(self.paths@, i as int, key@, *digest);
                assert(paths@.take(iter.index() + 1).drop_last() =~= paths@.take(iter.index()));
            }
            if i < self.paths.len() {
                self.paths[i].1 = *digest;
            } else {
                self.paths.push((copied(key), *digest));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(paths@.take(paths@.len() as int) =~= paths@);
        }
    }

    /// This record, demoted by a Sync that does not carry it
    /// ([`CommandTable::demote`]): PRE-ACCEPT, with no path evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            *final(self) == (CommandRecord {
                phase: Phase::PreAccept,
                path: Root::Demoted.digest(),
                ..*old(self)
            }),
    ))]
    pub(crate) fn demote(&mut self) {
        self.phase = Phase::PreAccept;
        self.path = crate::graph::demoted_path();
    }
}

/// Why initialization did not happen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitError {
    /// The command is already initialized (a duplicate or reordered
    /// message); nothing changed.
    AlreadyInitialized,
    /// A different payload was presented for an initialized command.
    PayloadConflict,
    /// The table is full; new work is refused, nothing is evicted.
    Backpressure,
}

/// Why a record was not retired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireError {
    /// Unknown command.
    Unknown,
    /// Only executed commands may be retired; unresolved acceptance is
    /// never deleted.
    NotExecuted(Phase),
}

/// What initialization produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Initialized {
    /// Local direct dependencies.
    pub deps: Vec<CommandId>,
    /// Per-key path digests.
    pub paths: Vec<(Vec<u8>, Digest32)>,
    /// Combined path evidence.
    pub path: Digest32,
    /// The payload digest that was bound (what this replica's
    /// acknowledgements carry).
    pub payload: Digest32,
}

/// Per-key conflict information (prototype `lightKeyInfo` plus `HashLog`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
struct KeyState {
    last: Option<CommandId>,
    /// Other commands the next command on the key depends on besides
    /// `last`: the other tails a new leader anchored (task-d12).
    also: Vec<CommandId>,
    log: PathLog,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyState {
    /// A key that no command touched.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Key::none(),
    ))]
    fn new() -> Self {
        KeyState {
            last: None,
            also: Vec::new(),
            log: PathLog::new(),
        }
    }

    /// Whether the next command on the key depends on `command`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.tails.contains(*command),
    ))]
    fn names(&self, command: &CommandId) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_tails(*self, *command);
        }
        self.last == Some(*command) || self.also.contains(command)
    }

    /// Append the key's tails to `out`, but for `except` and those it has.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            self.inv(),
        ensures
            forall|c: CommandId| #[trigger] final(out)@.contains(c) <==> old(out)@.contains(c)
                || self@.tails.contains(c) && Some(c) != except,
            old(out)@.no_duplicates() ==> final(out)@.no_duplicates(),
    ))]
    fn add_tails(&self, except: Option<CommandId>, out: &mut Vec<CommandId>) {
        if let Some(last) = self.last {
            add_new(last, except, out);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.also@,
                self.inv(),
                forall|c: CommandId| #[trigger] out@.contains(c) <==> old(out)@.contains(c)
                    || (self.last == Some(c) || self.also@.take(iter.index()).contains(c))
                        && Some(c) != except,
                old(out)@.no_duplicates() ==> out@.no_duplicates(),
        ))]
        for tail in &self.also {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_push(self.also@, iter.index());
                assert forall|c: CommandId| #[trigger] self.also@.take(iter.index() + 1).contains(c)
                    <==> self.also@.take(iter.index()).contains(c) || c == *tail by {
                    lemma_push_contains(self.also@.take(iter.index()), *tail, c);
                }
            }
            add_new(*tail, except, out);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.also@.take(self.also@.len() as int) =~= self.also@);
            assert forall|c: CommandId| true implies (#[trigger] self@.tails.contains(c)
                <==> self.last == Some(c) || self.also@.contains(c)) by {
                lemma_tails(*self, c);
            }
        }
    }

    /// Give the key other tails.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Key { tails: tails@, ..old(self)@ }),
    ))]
    fn set_tails(&mut self, tails: &[CommandId]) {
        self.last = tails.first().copied();
        self.also.clear();
        if tails.len() > 1 {
            self.also.extend_from_slice(&tails[1..]);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.tails =~= tails@);
        }
    }

    /// Take `command` out, whose record is gone: where it was a tail, those
    /// of its dependencies that `known` holds take its place.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            !known@.contains(*command),
        ensures
            final(self).inv(),
            final(self)@.log == old(self)@.log.releasing(*command),
            repaired(old(self)@.tails, final(self)@.tails, *command, known@),
    ))]
    fn release(&mut self, command: &CommandId, known: &[CommandId]) {
        self.log.remove(command);
        if !self.names(command) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(repaired(old(self)@.tails, self@.tails, *command, known@));
            }
            return;
        }
        let mut tails = Vec::new();
        self.add_tails(None, &mut tails);
        let mut repaired_tails: Vec<CommandId> = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == tails@,
                !known@.contains(*command),
                forall|c: CommandId| #[trigger] repaired_tails@.contains(c) <==> {
                    ||| tails@.take(iter.index()).contains(c) && c != *command
                    ||| tails@.take(iter.index()).contains(*command) && known@.contains(c)
                },
        ))]
        for tail in &tails {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_push(tails@, iter.index());
                assert forall|c: CommandId| #[trigger] tails@.take(iter.index() + 1).contains(c)
                    <==> tails@.take(iter.index()).contains(c) || c == *tail by {
                    lemma_push_contains(tails@.take(iter.index()), *tail, c);
                }
            }
            if *tail == *command {
                add_all(known, &mut repaired_tails);
            } else {
                add_new(*tail, None, &mut repaired_tails);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(tails@.take(tails@.len() as int) =~= tails@);
        }
        self.set_tails(&repaired_tails);
    }
}

/// The digest `paths` gives `key`, the first if there are more.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == first_for(paths@, key@)))]
fn path_of(paths: &[(Vec<u8>, Digest32)], key: &[u8]) -> Option<Digest32> {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == paths@,
            first_for(paths@.take(iter.index()), key@) is None,
    ))]
    for (k, digest) in paths {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(paths@.take(iter.index() + 1).drop_last() =~= paths@.take(iter.index()));
            if first_for(paths@.take(iter.index() + 1), key@) is Some {
                lemma_first_taken(paths@, iter.index() + 1, key@);
            }
        }
        if same_key(k, key) {
            return Some(*digest);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(paths@.take(paths@.len() as int) =~= paths@);
    }
    None
}

/// Where `key` resumes after a restart: at the last of `members`, its
/// commands that `records` holds, by identity among those that no other
/// depends on.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        records.inv(),
        forall|c: CommandId| #[trigger] members@.contains(c) <==> keyed(records@, key@, c),
    ensures
        r.inv(),
        resumes(records@, key@, r@),
))]
fn resumed(records: &CommandSlab, key: &[u8], members: &[CommandId]) -> KeyState {
    let mut depended: BTreeSet<CommandId> = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == members@,
            records.inv(),
            forall|c: CommandId| #[trigger] members@.contains(c) ==> records@.contains_key(c),
            btree_set_inv(&depended),
            forall|d: CommandId| #[trigger] depended@.contains(d)
                <==> is_depended(records@, members@.take(iter.index()), d),
    ))]
    for c in members {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_push(members@, iter.index());
            assert(members@.contains(*c));
            lemma_depended_push(records@, members@.take(iter.index()), *c);
        }
        if let Some(r) = records.get(c) {
            add_to(&r.deps, &mut depended);
        }
    }
    let mut last: Option<CommandId> = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == members@,
            btree_set_inv(&depended),
            match last {
                Some(last) => {
                    &&& members@.contains(last) && !depended@.contains(last)
                    &&& forall|c: CommandId| #[trigger] members@.take(iter.index()).contains(c)
                        ==> depended@.contains(c) || c == last || c.cmp_spec(&last) is Less
                },
                None => forall|c: CommandId| #[trigger] members@.take(iter.index()).contains(c)
                    ==> depended@.contains(c),
            },
    ))]
    for c in members {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_push(members@, iter.index());
            assert(members@.contains(*c));
            lemma_listed_push(members@.take(iter.index()), *c);
            if let Some(before) = last {
                lemma_less(before, *c, *c);
                assert forall|x: CommandId| x.cmp_spec(&before) is Less
                    && before.cmp_spec(c) is Less implies #[trigger] x.cmp_spec(c) is Less by {
                    lemma_less(x, before, *c);
                }
            }
        }
        let later = match &last {
            Some(last) => *last < *c,
            None => true,
        };
        if later && !depended.contains(c) {
            last = Some(*c);
        }
    }
    let mut state = KeyState::new();
    if let Some(at) = last {
        let path = match records.get(&at) {
            Some(r) => path_of(&r.paths, key),
            None => None,
        };
        if let Some(digest) = path {
            state.log = PathLog::resumed(digest);
        }
        state.last = Some(at);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(members@.take(members@.len() as int) =~= members@);
        lemma_resumes(records@, key@, members@, state@);
    }
    state
}

/// Put each of `commands` in `set`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_set_inv(old(set)),
    ensures
        btree_set_inv(final(set)),
        final(set)@ == old(set)@.union(commands@.to_set()),
))]
pub(crate) fn add_to(commands: &[CommandId], set: &mut BTreeSet<CommandId>) {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == commands@,
            btree_set_inv(set),
            set@ =~= old(set)@.union(commands@.take(iter.index()).to_set()),
    ))]
    for command in commands {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(commands@, iter.index());
        }
        set.insert(*command);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(commands@.take(commands@.len() as int) =~= commands@);
    }
}

/// Put `command` among the members of each of `keys`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        joined(old(members)@, final(members)@, command, keys@),
))]
fn add_member(members: &mut KeyMap<Vec<CommandId>>, command: CommandId, keys: &[Vec<u8>]) {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == keys@,
            joined(old(members)@, members@, command, keys@.take(iter.index())),
    ))]
    for key in keys {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = members@;
        }
        match members.get_mut(key) {
            Some(of_key) => of_key.push(command),
            None => members.insert(copied(key), alloc::vec![command]),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_joined_one_more(old(members)@, before, members@, command, keys@, iter.index());
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(keys@.take(keys@.len() as int) =~= keys@);
    }
}

/// Whether `keys` has `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == names(keys@, key@)))]
fn has_key(keys: &[Vec<u8>], key: &[u8]) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == keys@,
            forall|i: int| 0 <= i < iter.index() ==> (#[trigger] keys@[i])@ != key@,
    ))]
    for k in keys {
        if same_key(k, key) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(keys@[iter.index()]@ == key@);
            }
            return true;
        }
    }
    false
}

/// Append `command` to `out` unless it is there, or is `except`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        forall|c: CommandId| #[trigger] final(out)@.contains(c) <==> old(out)@.contains(c)
            || c == command && Some(c) != except,
        old(out)@.no_duplicates() ==> final(out)@.no_duplicates(),
))]
fn add_new(command: CommandId, except: Option<CommandId>, out: &mut Vec<CommandId>) {
    if Some(command) == except || out.contains(&command) {
        return;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|c: CommandId| #[trigger] out@.push(command).contains(c)
            <==> out@.contains(c) || c == command by {
            lemma_push_contains(out@, command, c);
        }
    }
    out.push(command);
}

/// Append each of `commands` to `out` unless it is there.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        forall|c: CommandId| #[trigger] final(out)@.contains(c) <==> old(out)@.contains(c)
            || commands@.contains(c),
        old(out)@.no_duplicates() ==> final(out)@.no_duplicates(),
))]
fn add_all(commands: &[CommandId], out: &mut Vec<CommandId>) {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == commands@,
            forall|c: CommandId| #[trigger] out@.contains(c) <==> old(out)@.contains(c)
                || commands@.take(iter.index()).contains(c),
            old(out)@.no_duplicates() ==> out@.no_duplicates(),
    ))]
    for command in commands {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_push(commands@, iter.index());
            assert forall|c: CommandId| #[trigger] commands@.take(iter.index() + 1).contains(c)
                <==> commands@.take(iter.index()).contains(c) || c == *command by {
                lemma_push_contains(commands@.take(iter.index()), *command, c);
            }
        }
        add_new(*command, None, out);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(commands@.take(commands@.len() as int) =~= commands@);
    }
}

/// A copy of `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == key@))]
pub(crate) fn copied(key: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(key.len());
    copy.extend_from_slice(key);
    copy
}

/// A copy of `record`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures same_record(*record, r)))]
pub(crate) fn copied_record(record: &CommandRecord) -> CommandRecord {
    CommandRecord {
        phase: record.phase,
        deps: copied_deps(&record.deps),
        keys: copied_keys(&record.keys),
        payload: record.payload,
        paths: copied_paths(&record.paths),
        synced_seq: record.synced_seq,
        path: record.path,
    }
}

/// A copy of `keys`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures same_keys(keys@, r@)))]
pub(crate) fn copied_keys(keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut copy = Vec::with_capacity(keys.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == keys@,
            same_keys(keys@.take(iter.index()), copy@),
    ))]
    for key in keys {
        copy.push(copied(key));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(keys@.take(keys@.len() as int) =~= keys@);
    }
    copy
}

/// A copy of `deps`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == deps@))]
pub(crate) fn copied_deps(deps: &[CommandId]) -> Vec<CommandId> {
    let mut copy = Vec::with_capacity(deps.len());
    copy.extend_from_slice(deps);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(copy@ =~= deps@);
    }
    copy
}

/// A copy of `paths`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures same_paths(paths@, r@)))]
pub(crate) fn copied_paths(paths: &[(Vec<u8>, Digest32)]) -> Vec<(Vec<u8>, Digest32)> {
    let mut copy = Vec::with_capacity(paths.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == paths@,
            same_paths(paths@.take(iter.index()), copy@),
    ))]
    for (key, digest) in paths {
        copy.push((copied(key), *digest));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(paths@.take(paths@.len() as int) =~= paths@);
    }
    copy
}

/// The state of `key`, made if no command touched it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(keys)@.contains_key(key@) ==> old(keys)@[key@].inv(),
    ensures
        r.inv(),
        r@ == if old(keys)@.contains_key(key@) { old(keys)@[key@]@ } else { Key::none() },
        final(keys)@ == old(keys)@.insert(key@, *final(r)),
))]
fn key_state<'a>(keys: &'a mut KeyMap<KeyState>, key: &[u8]) -> &'a mut KeyState {
    if keys.get(key).is_none() {
        keys.insert(copied(key), KeyState::new());
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(forall|state: KeyState| keys@.insert(key@, state) =~= old(keys)@.insert(key@, state));
    }
    keys.get_mut(key).expect("made above")
}

/// A bounded table admits new work up to its capacity less one part in
/// this many (task-d24). The rest is kept for the work that finishes or
/// recovers admitted commands: a Sync's entries and the commands catch-up
/// pulls, which enter a full table.
///
/// Recovery work does not respect the bound at all; it enters beyond
/// capacity. What the reserve is sized for is that a voter admitted to
/// seven eighths can hold one catch-up window (`MAX_CATCH_UP_COMMANDS`,
/// 125) or its placeholders and still report within twice the table: at
/// the largest table, 875 admitted, 125 recovering and 1,000 retired is
/// 2,000. A window is at most one page whatever a voter has in hand: the
/// page it asks ahead waits outside the table (task-d25), and
/// `a_window_is_one_page_when_the_first_ends_early` fails without that
/// limit. Below a table of 1,000 the reserve is smaller than a window and
/// the beyond-capacity path carries the rest; at the smallest table, 32,
/// it is 4. A Sync's entries are made to fit by the release rule and the
/// Sync's cap, not by the reserve.
///
/// The sum leaves no slack at the largest table, and that is meant: 125
/// is the page chosen as the largest the reserve holds (task-d25). It is
/// safe because the report bound is inclusive (2,000 entries are taken)
/// and is a bound on liveness, not on what is decided: a report past it
/// is set aside, never selected over, while a majority remains without it
/// (task-d20), and a candidate's own is refused by name. Other work past
/// the capacity -- a Sync's entries, the record of a held proposal whose
/// turn has come (task-d71) -- can already take a voter past it, which
/// costs that voter's report for a campaign. What the reserve keeps is
/// that a voter admitted to its limit and holding one window still
/// reports; a window of two pages would not.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const RECOVERY_RESERVE_PARTS: usize = 8;

/// How far an initialization may fill the table. For a relayed command the
/// follower decides, by the rule a submission's initialization follows
/// ([`CommandTable::initialize_relayed`], task-d102).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayRoom {
    /// New admission: up to the capacity less the recovery reserve.
    Admission,
    /// A command whose turn has come: the reserve too, and one past it.
    Reserve,
    /// Recovery work, which the largest Sync and catch-up page bound.
    Unbounded,
}

/// What holds back a table's oldest unexecuted record
/// ([`CommandTable::waits`], task-d25).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableWait {
    /// Its payload has not arrived: a placeholder.
    Payload,
    /// Not committed: at this phase.
    Uncommitted(Phase),
    /// Committed, behind its first dependency not executed: at this
    /// phase here, or `None` for one this table has no payload of and
    /// does not remember executing.
    Dependency(Option<Phase>),
    /// Ready: nothing in the table holds it. What does is its owner's (a
    /// catch-up window in hand, a row written again, the next pass).
    Ready,
}

/// A table's size and its oldest unexecuted record's wait
/// ([`CommandTable::waits`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableWaits {
    /// Records, placeholders included.
    pub records: usize,
    /// The bound, if any.
    pub capacity: Option<usize>,
    /// Records holding their payload below EXECUTED.
    pub unexecuted: usize,
    /// Of those, the ones ready to execute.
    pub ready: usize,
    /// The oldest unexecuted record, and what it waits on.
    pub oldest: Option<(CommandId, TableWait)>,
}

/// The command table's records in one vector, reached through a digest
/// index (task-d128, TIP-0001 P2a): a lookup is one probe of the index
/// and one load, where the ordered map walked a tree of 32-byte keys.
/// The vector is kept dense: a removal moves the last record into the
/// hole and re-points its index entry, so a walk costs the records held
/// now, never the most ever held. A position is local to this replica
/// and to this process: it never leaves the slab, in a frame, a record,
/// a row or an image, and nothing holds one past the call that read it.
/// Every walk a caller sees is in identity order ([`CommandSlab::iter`]),
/// so `digest.rs`'s rule holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
struct CommandSlab {
    index: CommandMap<u32>,
    slots: Vec<(CommandId, CommandRecord)>,
}

impl Default for CommandSlab {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandSlab {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Records::empty(),
    ))]
    fn new() -> Self {
        let slab = Self {
            index: CommandMap::new(),
            slots: Vec::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(slab@ =~= Records::empty());
        }
        slab
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == (if self@.contains_key(*command) { Some(&self@[*command]) } else { None }),
    ))]
    fn get(&self, command: &CommandId) -> Option<&CommandRecord> {
        let slot = *self.index.get(command)?;
        Some(&self.slots[slot as usize].1)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            match r {
                Some(record) => old(self)@.contains_key(*command)
                    && *record == old(self)@[*command]
                    && final(self)@ == old(self)@.insert(*command, *final(record)),
                None => !old(self)@.contains_key(*command) && *final(self) == *old(self),
            },
    ))]
    fn get_mut(&mut self, command: &CommandId) -> Option<&mut CommandRecord> {
        let slot = *self.index.get(command)?;
        Some(&mut self.slots[slot as usize].1)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self@.contains_key(*command),
    ))]
    fn contains_key(&self, command: &CommandId) -> bool {
        self.index.contains_key(command)
    }

    /// Append `command`'s record and index it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            !old(self)@.contains_key(command),
            old(self)@.len() <= u32::MAX,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.insert(command, record),
    ))]
    fn push(&mut self, command: CommandId, record: CommandRecord) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slab_len(*self);
        }
        let slot = u32::try_from(self.slots.len()).expect("fewer than 2^32 records");
        self.slots.push((command, record));
        self.index.insert(command, slot);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.insert(command, record));
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self)@.len() <= u32::MAX,
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.insert(command, record),
    ))]
    fn insert(&mut self, command: CommandId, record: CommandRecord) {
        match self.get_mut(&command) {
            Some(held) => *held = record,
            None => self.push(command, record),
        }
    }

    /// Remove `command`'s record: the last record takes its place.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.remove(*command),
            r == (if old(self)@.contains_key(*command) { Some(old(self)@[*command]) } else { None }),
    ))]
    fn remove(&mut self, command: &CommandId) -> Option<CommandRecord> {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slab_len(*self);
        }
        let slot = self.index.remove(command)?;
        let (_, record) = self.slots.swap_remove(slot as usize);
        if let Some((moved, _)) = self.slots.get(slot as usize) {
            self.index.insert(*moved, slot);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@ =~= old(self)@.remove(*command));
        }
        Some(record)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.len(),
    ))]
    fn len(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slab_len(*self);
        }
        self.slots.len()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == (self@.len() == 0),
    ))]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl CommandSlab {
    /// Every record in identity order, as the ordered map this slab
    /// replaced gave them: what a caller sees, or acts on in turn, is
    /// never in slot order (task-d128). A cold path's cost: one sort.
    fn iter(&self) -> impl Iterator<Item = (&CommandId, &CommandRecord)> {
        let mut sorted: Vec<(&CommandId, &CommandRecord)> = self.unordered().collect();
        sorted.sort_unstable_by_key(|(c, _)| *c);
        sorted.into_iter()
    }

    /// Every record in slot order, for a count or a minimum over a total
    /// key only: nothing that follows from it may depend on the order.
    fn unordered(&self) -> impl Iterator<Item = (&CommandId, &CommandRecord)> {
        self.slots.iter().map(|(c, r)| (c, r))
    }

    /// Every record in slot order: for counts only.
    fn values(&self) -> impl Iterator<Item = &CommandRecord> {
        self.slots.iter().map(|(_, r)| r)
    }
}

/// The command table of one replica in one domain.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub struct CommandTable {
    records: CommandSlab,
    keys: KeyMap<KeyState>,
    /// Commands retired after executing: what this replica still
    /// remembers having executed, for the dependency guards.
    executed: CommandSet,
    /// The same commands in the order they were retired, so the oldest
    /// is the one dropped when the memory reaches its bound.
    retired: VecDeque<CommandId>,
    /// Every command this replica executed and retired, however long
    /// ago: the executed answer (task-d05).
    ///
    /// The tombstones above are bounded by recency, and what they bound is
    /// what this replica still keeps *about* a command (the evidence it
    /// can replay, for one). Whether it executed the command at all is a
    /// different question, and one recovery asks of commands far older
    /// than any recency bound: a Sync names commands by identity, and a
    /// replica that answered "unknown" for one it executed long ago
    /// treated it as work still to do -- a placeholder, a payload to
    /// fetch, a table filling with history. So that answer is kept for
    /// every command, at the cost of one identity each.
    history: CommandSet,
    /// The commands of `history` whose record was a nothing when they
    /// retired (task-d121): the tombstone a submission of one is refused
    /// from as decided. Written at the retirement of an executed nothing,
    /// and at a restart from the executed rows of the history whose
    /// dependency rows are gone ([`CommandTable::restore_retired_nothing`],
    /// #328's item 6), so it says only what was decided. Like `history`,
    /// one identity each, never pruned.
    nothing_retired: CommandSet,
    /// The last `capacity` commands retired, in the order they were: the
    /// window a recovery report still names (task-d05).
    ///
    /// Not the tombstones. Those also keep every key's latest command for
    /// the guards, however old, so with commands on ever new keys they
    /// grow with the keys; a report bounded by them grew with them.
    recent: VecDeque<CommandId>,
    /// The same commands, for lookup.
    recent_set: CommandSet,
    capacity: Option<usize>,
    /// The command this replica executed last. With every command on one
    /// key, it is the tail of the order everything executed so far
    /// follows, which a new leader chains its first proposals after.
    last_executed: Option<CommandId>,
    /// The executed records not retired yet, in the order they executed:
    /// the order [`CommandTable::reclaim`] retires them in (task-d33).
    unretired: VecDeque<CommandId>,
    /// The commands whose record was created or moved since the owner
    /// last took them, while it watches ([`CommandTable::watch_raises`]):
    /// what a Sync entry waiting on one of them re-examines, instead of
    /// every entry being rescanned each time anything moved (task-d26).
    /// A set, so it holds at most the table's records and tombstones.
    raised: Option<BTreeSet<CommandId>>,
    /// The same changes, for a follower's held proposals
    /// ([`CommandTable::watch_moves`], task-d46): a proposal that cannot
    /// be adopted yet waits on one command, and a change noted here for
    /// that command is what brings it back. Kept apart from `raised`,
    /// which a Sync stops watching once it has installed everything.
    moved: Option<BTreeSet<CommandId>>,
    /// Every command whose record is at ACCEPT, and possibly some that
    /// have moved on since (task-d46): what the learner examines,
    /// instead of every vote set it holds, executed history included.
    /// Entered where a record reaches ACCEPT ([`CommandTable::accept`],
    /// [`CommandTable::restore`]); left lazily, by
    /// [`CommandTable::in_accept`].
    accepted: CommandSet,
    /// Every command whose record is at COMMIT with its payload and every
    /// dependency executed: what the next command to execute is chosen
    /// from (task-d107). Exact: entered only when a record is examined
    /// and found ready, left by [`CommandTable::execute`] and
    /// [`CommandTable::restore_executed`], the only ways out of COMMIT
    /// for a record with its payload.
    ///
    /// It replaced a set of every record at COMMIT (task-d46), each of
    /// which a call checked the dependencies of. A replica behind holds
    /// thousands of those blocked on one command it lacks, and asked
    /// every pass, that check was most of its loop (task-d106).
    ready: BTreeSet<CommandId>,
    /// The records at COMMIT with their payload that are not ready, by
    /// the one dependency each was found waiting on (task-d107): the
    /// first of its dependencies not executed when it was examined.
    /// Keyed by identity, so a record can wait on a command this table
    /// has no record of yet. When that command executes, or is restored
    /// executed, its waiters are examined again, each then ready or
    /// waiting on its next dependency not executed; nothing else looks at
    /// them. Left lazily: a waiter restored executed meanwhile is dropped
    /// when its dependency wakes it.
    waiting: CommandMap<Vec<CommandId>>,
    /// How many records hold their payload below EXECUTED (task-d107):
    /// whether this replica holds work it has not executed, without a
    /// walk of the table, whose executed records stay until reclaimed.
    unexecuted: usize,
    /// Records the next command's choice examined (task-d107), for the
    /// tests that bound it.
    #[cfg(test)]
    examined: core::cell::Cell<u64>,
    /// The order this replica executed commands in, as ordinals: one per
    /// command, retired ones included, the cost `history` already pays
    /// (task-d71). Execution is one order at every voter, so a candidate
    /// reads it for every voter's.
    execution_order: CommandMap<u64>,
    /// How many of `execution_order`'s ordinals this replica's journal
    /// holds the execution of, once its owner tracks it
    /// ([`CommandTable::track_execution_durability`], task-d90). `None`:
    /// an execution is durable when it is noted, as on a store that
    /// applies synchronously.
    ///
    /// A command is forgotten only once its execution is durable here,
    /// since a forgotten command is refused and left out of this
    /// replica's reports on the ground that its effects are in this
    /// replica's durable state. Counted in memory instead, a voter could
    /// forget a command it executed and released before its execution
    /// group was durable, and a crash of every voter would leave it in no
    /// report (design Section 4.5, "Releasing before the execution group
    /// is durable", point 2).
    durable_executions: Option<u64>,
    /// Commands executed here, the execution not yet durable, when the
    /// batch that wrote the row they executed over failed (task-d124).
    /// The execution group behind that batch is lost with it, as
    /// `coordd`'s journal drops its queue and its runtime restarts on a
    /// lost group: no execution of these may be counted durable, which
    /// [`CommandTable::executions_durable_except`] asserts. Kept in the
    /// table so the check survives a change of role.
    executed_over_failed: CommandSet,
}

impl Default for CommandTable {
    fn default() -> Self {
        CommandTable::new()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandTable {
    /// Unbounded table.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Table::none(None),
    ))]
    pub fn new() -> Self {
        CommandTable::empty(None)
    }

    /// A table admitting at most `capacity` records (placeholders included).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Table::none(Some(capacity)),
    ))]
    pub fn with_capacity(capacity: usize) -> Self {
        CommandTable::empty(Some(capacity))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Table::none(capacity),
    ))]
    fn empty(capacity: Option<usize>) -> Self {
        let table = CommandTable {
            records: CommandSlab::new(),
            keys: KeyMap::new(),
            executed: CommandSet::new(),
            retired: VecDeque::new(),
            history: CommandSet::new(),
            nothing_retired: CommandSet::new(),
            recent: VecDeque::new(),
            recent_set: CommandSet::new(),
            capacity,
            last_executed: None,
            unretired: VecDeque::new(),
            raised: None,
            moved: None,
            accepted: CommandSet::new(),
            ready: BTreeSet::new(),
            waiting: CommandMap::new(),
            unexecuted: 0,
            #[cfg(test)]
            examined: core::cell::Cell::new(0),
            execution_order: CommandMap::new(),
            durable_executions: None,
            executed_over_failed: CommandSet::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(table@.records =~= Map::empty());
            assert(table@.keys =~= Map::empty());
            assert(open_in(table@.records) =~= Set::empty());
            assert(table@.recent.to_set() =~= Set::empty());
        }
        table
    }
}

impl CommandTable {
    /// Rebuild a table from complete authoritative dependency rows
    /// (design Section 4.7: derived indexes come from the records, never
    /// from receipt order). The conflict index names, per key, the record
    /// no other record of that key depends on; path logs resume at that
    /// record's digest.
    pub fn restore(
        capacity: Option<usize>,
        records: impl IntoIterator<Item = (CommandId, CommandRecord)>,
    ) -> Self {
        CommandTable::restored(capacity, records.into_iter().collect())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandTable {
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            rows@.len() <= u32::MAX,
            forall|i: int| 0 <= i < rows@.len() ==> is_sound((#[trigger] rows@[i]).1),
        ensures
            r.inv(),
            r@.is_restored(capacity, rows@),
    ))]
    fn restored(capacity: Option<usize>, rows: Vec<(CommandId, CommandRecord)>) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_rows_held(rows@);
        }
        let mut table = CommandTable::empty(capacity);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_empty_table(table, capacity);
        }
        table.take_rows(rows);
        table.count_rows();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost counted = table;
        }
        table.index_keys();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: CommandId| table.placed(c) by {
                assert(counted.placed(c));
            }
            assert forall|c: CommandId| #[trigger] table@.records.contains_key(c)
                implies is_sound(table@.records[c]) by {
                let i = choose|i: int| 0 <= i < rows@.len()
                    && #[trigger] rows@[i] == (c, rows_held(rows@)[c]);
                assert(is_sound(rows@[i].1));
            }
        }
        table
    }

    /// Hold each of `rows`, the last of a command's.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).records.inv(),
            old(self).records@ == Records::empty(),
            rows@.len() <= u32::MAX,
        ensures
            *final(self) == (CommandTable { records: final(self).records, ..*old(self) }),
            final(self).records.inv(),
            final(self).records@ == rows_held(rows@),
    ))]
    fn take_rows(&mut self, rows: Vec<(CommandId, CommandRecord)>) {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == rows@,
                rows@.len() <= u32::MAX,
                *self == (CommandTable { records: self.records, ..*old(self) }),
                self.records.inv(),
                self.records@ == rows_held(rows@.take(iter.index())),
        ))]
        for (c, r) in rows {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rows@.take(iter.index() + 1).drop_last() =~= rows@.take(iter.index()));
                lemma_rows_held(rows@.take(iter.index()));
            }
            self.records.insert(c, r);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rows@.take(rows@.len() as int) =~= rows@);
        }
    }

    /// Fill in what is counted and looked up beside the records.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).held(),
            old(self)@.records.len() <= u32::MAX,
            old(self).accepted@ == Set::<CommandId>::empty(),
            old(self).ready@ == Set::<CommandId>::empty(),
            btree_set_inv(&old(self).ready),
            old(self).unexecuted == 0,
        ensures
            *final(self) == (CommandTable {
                accepted: final(self).accepted,
                ready: final(self).ready,
                waiting: final(self).waiting,
                unexecuted: final(self).unexecuted,
                ..*old(self)
            }),
            final(self).counts(),
            forall|c: CommandId| final(self).placed(c),
    ))]
    fn count_rows(&mut self) {
        let mut committed = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(open_in(Records::empty()) =~= Set::empty());
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.records.slots@,
                *self == (CommandTable {
                    accepted: self.accepted,
                    unexecuted: self.unexecuted,
                    ..*old(self)
                }),
                self.held(),
                self@.records.len() <= u32::MAX,
                self.unexecuted == open_in(rows_held(self.records.slots@.take(iter.index()))).len(),
                forall|c: CommandId| #[trigger] self.accepted@.contains(c)
                    <==> in_phase(rows_held(self.records.slots@.take(iter.index())), c, Phase::Accept),
                forall|c: CommandId| #[trigger] committed@.contains(c)
                    <==> in_phase(rows_held(self.records.slots@.take(iter.index())), c, Phase::Commit),
        ))]
        for (c, r) in &self.records.slots {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_slot_read(self.records, iter.index());
                let read = rows_held(self.records.slots@.take(iter.index()));
                lemma_open_insert(read, *c, *r);
                vstd::set_lib::lemma_len_subset(open_in(read), read.dom());
                lemma_listed_push(committed@, *c);
            }
            if r.phase == Phase::Accept {
                self.accepted.insert(*c);
            }
            if r.phase == Phase::Commit {
                committed.push(*c);
            }
            if r.payload.is_some() && r.phase < Phase::Executed {
                self.unexecuted += 1;
            }
        }
        // Once every record is in, so each is found ready or waiting on
        // its first dependency not executed. The executed identities the
        // boot restores next wake what waits on them.
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slots_are_rows(self.records);
            assert(committed@.skip(0) =~= committed@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == committed@,
                *self == (CommandTable {
                    accepted: self.accepted,
                    ready: self.ready,
                    waiting: self.waiting,
                    unexecuted: self.unexecuted,
                    ..*old(self)
                }),
                self.held(),
                self.unexecuted == open_in(self@.records).len(),
                forall|c: CommandId| #[trigger] self.accepted@.contains(c)
                    <==> in_phase(self@.records, c, Phase::Accept),
                btree_set_inv(&self.ready),
                forall|c: CommandId| #[trigger] self.ready@.contains(c) ==> self@.is_ready(c),
                forall|c: CommandId| #[trigger] in_phase(self@.records, c, Phase::Commit)
                    ==> self.placed(c) || committed@.skip(iter.index()).contains(c),
        ))]
        for c in committed {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_skip_next(committed@, iter.index());
            }
            self.examine(c);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: CommandId| self.placed(c) by {
                assert(self@.committed(c) ==> in_phase(self@.records, c, Phase::Commit));
            }
        }
    }

    /// The conflict index of the records held.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).held(),
            old(self).keys@ == Map::<Seq<u8>, KeyState>::empty(),
        ensures
            *final(self) == (CommandTable { keys: final(self).keys, ..*old(self) }),
            final(self).keys_hold(),
            keys_resume(final(self)@.records, final(self)@.keys),
    ))]
    fn index_keys(&mut self) {
        let mut members: KeyMap<Vec<CommandId>> = KeyMap::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.records.slots@,
                self.held(),
                *self == *old(self),
                groups(rows_held(self.records.slots@.take(iter.index())), members@),
        ))]
        for (c, r) in &self.records.slots {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_slot_read(self.records, iter.index());
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = members@;
            }
            if r.payload.is_some() {
                add_member(&mut members, *c, &r.keys);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_grouped(
                    rows_held(self.records.slots@.take(iter.index())), *c, *r, before, members@,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slots_are_rows(self.records);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost grouped = members@;
        }
        let members = members.into_entries();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_entries_group(self@.records, grouped, members@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == members@,
                *self == (CommandTable { keys: self.keys, ..*old(self) }),
                self.held(),
                self.keys_hold(),
                entries_group(self@.records, members@),
                forall|key: Seq<u8>| #[trigger] self@.keys.contains_key(key)
                    <==> entry_names(members@.take(iter.index()), key),
                forall|key: Seq<u8>| #[trigger] self@.keys.contains_key(key)
                    ==> resumes(self@.records, key, self@.keys[key]),
        ))]
        for (key, of_key) in &members {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_entry_read(self@.records, members@, iter.index());
            }
            let state = resumed(&self.records, key, of_key);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_keys_of(self.keys@, key@, state);
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost (before, resumed_at) = (self@.keys, state@);
            }
            self.keys.insert(copied(key), state);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.keys == before.insert(key@, resumed_at));
                assert(key@ == members@[iter.index()].0@);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(members@.take(members@.len() as int) =~= members@);
        }
    }

    /// Start (`true`) or stop noting the commands whose record is created
    /// or moves. Stopping forgets what was noted.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
    ))]
    pub fn watch_raises(&mut self, on: bool) {
        match (on, &self.raised) {
            (true, None) => self.raised = Some(BTreeSet::new()),
            (false, _) => self.raised = None,
            (true, Some(_)) => {}
        }
    }

    /// The commands noted since the last call, while watching.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
    ))]
    pub fn take_raised(&mut self) -> BTreeSet<CommandId> {
        match self.raised.take() {
            Some(raised) => {
                self.raised = Some(BTreeSet::new());
                raised
            }
            None => BTreeSet::new(),
        }
    }

    /// Start (`true`) or stop noting, for held proposals, the commands
    /// whose record is created or moves (task-d46). Stopping forgets what
    /// was noted.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
    ))]
    pub fn watch_moves(&mut self, on: bool) {
        match (on, &self.moved) {
            (true, None) => self.moved = Some(BTreeSet::new()),
            (false, _) => self.moved = None,
            (true, Some(_)) => {}
        }
    }

    /// The commands noted for held proposals since the last call.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
    ))]
    pub fn take_moved(&mut self) -> BTreeSet<CommandId> {
        match self.moved.take() {
            Some(moved) => {
                self.moved = Some(BTreeSet::new());
                moved
            }
            None => BTreeSet::new(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(        ensures
            *final(self) == (CommandTable {
                raised: final(self).raised,
                moved: final(self).moved,
                ..*old(self)
            }),
    ))]
    fn raise(&mut self, command: CommandId) {
        if let Some(raised) = &mut self.raised {
            raised.insert(command);
        }
        if let Some(moved) = &mut self.moved {
            moved.insert(command);
        }
    }
}

impl CommandTable {
    /// Every initialized record.
    pub fn records(&self) -> impl Iterator<Item = (&CommandId, &CommandRecord)> {
        self.records.iter().filter(|(_, r)| r.payload.is_some())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandTable {
    /// The commands whose record `wanted` takes, placeholders included,
    /// each once, in no order that means anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            forall|record: CommandRecord| #[trigger] wanted.requires((&record,)),
        ensures
            r@.no_duplicates(),
            forall|c: CommandId| #[trigger] r@.contains(c) ==> self@.records.contains_key(c)
                && wanted.ensures((&self@.records[c],), true),
            forall|c: CommandId| #[trigger] self@.records.contains_key(c)
                ==> r@.contains(c) || wanted.ensures((&self@.records[c],), false),
    ))]
    pub(crate) fn commands_where<F: Fn(&CommandRecord) -> bool>(
        &self,
        wanted: F,
    ) -> Vec<CommandId> {
        let mut found: Vec<CommandId> = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.records.slots@,
                self.records.inv(),
                forall|record: CommandRecord| #[trigger] wanted.requires((&record,)),
                found@.no_duplicates(),
                forall|c: CommandId| #[trigger] found@.contains(c) ==> {
                    let read = rows_held(self.records.slots@.take(iter.index()));
                    read.contains_key(c) && wanted.ensures((&read[c],), true)
                },
                forall|c: CommandId|
                    #[trigger] rows_held(self.records.slots@.take(iter.index())).contains_key(c)
                        ==> found@.contains(c) || wanted.ensures(
                            (&rows_held(self.records.slots@.take(iter.index()))[c],), false),
        ))]
        for (command, record) in &self.records.slots {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_slot_read(self.records, iter.index());
                lemma_listed_push(found@, *command);
            }
            if wanted(record) {
                found.push(*command);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slots_are_rows(self.records);
        }
        found
    }

    /// Whether new admission has no room left: a bounded table admits new
    /// work only up to its capacity less the share reserved for recovery
    /// and catch-up ([`RECOVERY_RESERVE_PARTS`], task-d24).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures r == self@.is_full(),
    ))]
    fn full(&self) -> bool {
        match self.capacity {
            Some(c) => self.records.len() >= c - c / RECOVERY_RESERVE_PARTS,
            None => false,
        }
    }

    /// A placeholder for a command a Sync selected, let into a full table
    /// as a pulled command is (task-d24): recovery work is what makes room
    /// again, and a placeholder refused under backpressure dropped the
    /// entry silently, so only catch-up could bring it in.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
        ensures
            final(self).inv(),
            expecting(old(self)@, final(self)@, command),
            steps(old(self)@, Step::Expect { c: command, room: RelayRoom::Unbounded }, final(self)@),
    ))]
    pub fn expect_beyond_capacity(&mut self, command: CommandId) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_nothing_retired(self@);
        }
        self.raise(command);
        self.add_placeholder(command);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
        ensures
            final(self).inv(),
            expecting(old(self)@, final(self)@, command),
    ))]
    fn add_placeholder(&mut self, command: CommandId) {
        if self.records.contains_key(&command) {
            return;
        }
        self.records.insert(command, CommandRecord::placeholder());
        #[cfg(verus_keep_ghost)]
        proof! {
            let ghost record = self@.records[command];
            assert(self@ =~= old(self)@.with(command, record));
            lemma_open_insert(old(self)@.records, command, record);
            lemma_undecided_changed(*old(self), *self, command);
        }
    }
}

impl CommandTable {
    /// The commands this table holds undecided: in START, PRE-ACCEPT or
    /// ACCEPT, placeholders included.
    pub fn undecided(&self) -> impl Iterator<Item = &CommandId> {
        self.records
            .iter()
            .filter(|(_, r)| r.phase < Phase::Commit)
            .map(|(c, _)| c)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandTable {
    /// Release an undecided record from the table (task-d24), repairing
    /// the conflict index: a key whose latest command it was takes the
    /// released command's own dependencies in its place, those still
    /// known here, so the next command on the key still follows what the
    /// released one followed. It leaves each key's path log too, so no
    /// later path is hashed through it. A decided record is never
    /// released.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            r == (old(self)@.records.contains_key(*command)
                && rank(old(self)@.records[*command].phase) < rank(Phase::Commit)),
            !r ==> final(self)@ == old(self)@,
            r ==> steps(old(self)@, Step::Release { c: *command }, final(self)@),
    ))]
    pub fn release(&mut self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) if r.phase < Phase::Commit => {}
            _ => return false,
        }
        let Some(record) = self.records.remove(command) else {
            return false;
        };
        self.accepted.remove(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_remove(old(self)@.records, *command);
        }
        if record.payload.is_some() {
            self.unexecuted -= 1;
        }
        let known = self.known_of(&record.deps);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_undecided_changed(*old(self), *self, *command);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost gone = *self;
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == record.keys@,
                *self == (CommandTable { keys: self.keys, ..gone }),
                self.keys_hold(),
                !known@.contains(*command),
                released_on(
                    old(self)@.keys, self@.keys, record.keys@.take(iter.index()), *command, known@,
                ),
        ))]
        for key in &record.keys {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self@.keys;
            }
            if let Some(state) = self.keys.get_mut(key) {
                state.release(command, &known);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_released_one_more(
                    old(self)@.keys, before, self@.keys, record.keys@, iter.index(), *command, known@,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(record.keys@.take(record.keys@.len() as int) =~= record.keys@);
        }
        true
    }

    /// Those of `commands` that the table has a record of, or executed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            forall|c: CommandId| #[trigger] r@.contains(c) <==> commands@.contains(c)
                && (self@.records.contains_key(c) || self@.history.contains(c)),
    ))]
    fn known_of(&self, commands: &[CommandId]) -> Vec<CommandId> {
        let mut known = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == commands@,
                forall|c: CommandId| #[trigger] known@.contains(c)
                    <==> commands@.take(iter.index()).contains(c)
                        && (self@.records.contains_key(c) || self@.history.contains(c)),
        ))]
        for c in commands {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_push(commands@, iter.index());
                lemma_listed_push(commands@.take(iter.index()), *c);
                lemma_listed_push(known@, *c);
            }
            if self.records.contains_key(c) || self.history.contains(c) {
                known.push(*c);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(commands@.take(commands@.len() as int) =~= commands@);
        }
        known
    }

    /// Retire every executed record, and say how many went.
    ///
    /// This is the only thing that ever makes room. Nothing unresolved is
    /// touched: a record in START, PRE-ACCEPT, ACCEPT or COMMIT is work
    /// this replica still owes, and evicting one to serve a newer command
    /// would lose an obligation rather than shed load.
    ///
    /// A live record that depended on a retired one keeps seeing it as
    /// executed through the tombstone [`CommandTable::retire`] leaves, and
    /// the tombstone goes with the last record that referenced it, so the
    /// bookkeeping stays bounded by the live set rather than by history.
    ///
    /// They go in the order they executed. The recency window a report
    /// names ([`CommandTable::forgotten`]) counts retirements, and a
    /// replica refuses a candidate only once it has executed a table's
    /// capacity of commands past it: retired in identity order, a burst
    /// of reclaimed records pushed a command executed a moment before out
    /// of that window, a report left it out while a candidate still held
    /// it undecided, and the candidate re-proposed a command this replica
    /// had executed (task-d33, protocol_sim row 3, three voters, seed 22).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Retire, final(self)@),
            none_executed(final(self)@.records),
            final(self)@.records.len() + r == old(self)@.records.len(),
    ))]
    pub fn reclaim(&mut self) -> usize {
        let executed = self.executed_in_order();
        let mut retired = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_nothing_retired(self@);
            lemma_all_live(self@.records, executed@);
            lemma_slab_len(self.records);
            assert(self.records.slots@.len() == self.records.slots.len());
            assert(executed@.skip(0) =~= executed@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == executed@,
                executed@.no_duplicates(),
                executed@.len() <= old(self)@.records.len() <= usize::MAX,
                self.inv(),
                retiring(old(self)@, self@),
                retired == iter.index(),
                self@.records.len() + retired == old(self)@.records.len(),
                forall|c: CommandId| #[trigger] in_phase(self@.records, c, Phase::Executed)
                    <==> executed@.skip(iter.index()).contains(c),
        ))]
        for command in &executed {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_skip_next(executed@, iter.index());
                lemma_skip_unique(executed@, iter.index());
                assert(in_phase(self@.records, *command, Phase::Executed));
            }
            if self.retire(command).is_ok() {
                retired += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_retired_on(old(self)@, before, self@);
                assert forall|c: CommandId| #[trigger] in_phase(self@.records, c, Phase::Executed)
                    <==> executed@.skip(iter.index() + 1).contains(c) by {
                    assert(in_phase(before.records, c, Phase::Executed)
                        <==> executed@.skip(iter.index()).contains(c));
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: CommandId| #[trigger] self@.records.contains_key(c)
                implies self@.records[c].phase != Phase::Executed by {
                assert(!in_phase(self@.records, c, Phase::Executed));
            }
        }
        // What is left was retired above.
        self.unretired.clear();
        retired
    }

    /// The executed records not retired yet, in the order they executed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.held(),
        ensures
            r@.no_duplicates(),
            forall|c: CommandId| #[trigger] r@.contains(c) <==> self@.records.contains_key(c)
                && self@.records[c].phase == Phase::Executed,
    ))]
    fn executed_in_order(&self) -> Vec<CommandId> {
        let mut ordered: BTreeSet<CommandId> = BTreeSet::new();
        let mut executed: Vec<CommandId> = Vec::new();
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.unretired@.len(),
                self.records.inv(),
                btree_set_inv(&ordered),
                executed@.no_duplicates(),
                executed@.to_set() == ordered@,
                forall|c: CommandId| #[trigger] executed@.contains(c)
                    ==> in_phase(self@.records, c, Phase::Executed),
            decreases self.unretired@.len() - i,
        ))]
        while i < self.unretired.len() {
            let c = &self.unretired[i];
            i += 1;
            let is_executed = match self.records.get(c) {
                Some(r) => r.phase == Phase::Executed,
                None => false,
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_listed_push(executed@, *c);
            }
            if is_executed && ordered.insert(*c) {
                executed.push(*c);
            }
        }
        // A record restored as executed carries no order of its own; its
        // rows are the only evidence left, and they go last.
        let mut unordered: Vec<CommandId> = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.records.slots@,
                self.records.inv(),
                btree_set_inv(&ordered),
                unordered@.no_duplicates(),
                forall|c: CommandId| #[trigger] unordered@.contains(c)
                    <==> in_phase(
                        rows_held(self.records.slots@.take(iter.index())), c, Phase::Executed,
                    ) && !ordered@.contains(c),
        ))]
        for (c, r) in &self.records.slots {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_slot_read(self.records, iter.index());
                lemma_listed_push(unordered@, *c);
            }
            if r.phase == Phase::Executed && !ordered.contains(c) {
                unordered.push(*c);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost (first, unsorted) = (executed@, unordered@);
        }
        unordered.sort_unstable();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slots_are_rows(self.records);
            lemma_same_listed(unsorted, unordered@);
            lemma_listed_append(first, unordered@);
        }
        executed.append(&mut unordered);
        executed
    }

    /// Whether the table holds more than its whole capacity, the reserve
    /// included, after reclaiming what it may.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            retiring(old(self)@, final(self)@),
            final(self)@.records.len() <= old(self)@.records.len(),
            r == final(self)@.is_over(),
            r ==> none_executed(final(self)@.records),
    ))]
    fn at_capacity_after_reclaim(&mut self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_nothing_retired(self@);
        }
        if !self.over() {
            return false;
        }
        self.reclaim();
        self.over()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures r == self@.is_over(),
    ))]
    fn over(&self) -> bool {
        match self.capacity {
            Some(c) => self.records.len() > c,
            None => false,
        }
    }

    /// Whether the table is full after reclaiming what it may.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            retiring(old(self)@, final(self)@),
            final(self)@.records.len() <= old(self)@.records.len(),
            r == final(self)@.is_full(),
            r ==> none_executed(final(self)@.records),
    ))]
    fn full_after_reclaim(&mut self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_nothing_retired(self@);
        }
        if !self.full() {
            return false;
        }
        self.reclaim();
        self.full()
    }

    /// Drop the placeholder of `command`, if that is all the table holds
    /// of it (task-d20): a record with a payload is never touched.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::ForgetPlaceholder { c: *command, done: r }, final(self)@),
    ))]
    pub fn forget_placeholder(&mut self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) if r.payload.is_none() && r.phase == Phase::Start => {}
            _ => return false,
        }
        self.records.remove(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_remove(old(self)@.records, *command);
            lemma_undecided_changed(*old(self), *self, *command);
        }
        true
    }

    /// Create a placeholder for a command known by identity only (leader
    /// evidence arrived before the payload). Idempotent; never changes an
    /// initialized record. Refused under backpressure.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
        ensures
            final(self).inv(),
            match r {
                Ok(()) => steps(
                    old(self)@,
                    Step::Expect { c: command, room: RelayRoom::Admission },
                    final(self)@,
                ),
                Err(error) => error == InitError::Backpressure
                    && !old(self)@.records.contains_key(command)
                    && steps(old(self)@, Step::Retire, final(self)@) && final(self)@.is_full()
                    && none_executed(final(self)@.records),
            },
    ))]
    pub fn expect(&mut self, command: CommandId) -> Result<(), InitError> {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_nothing_retired(self@);
        }
        if self.records.contains_key(&command) {
            return Ok(());
        }
        if self.full_after_reclaim() {
            return Err(InitError::Backpressure);
        }
        self.raise(command);
        self.add_placeholder(command);
        Ok(())
    }

    /// Bind the payload, compute the local dependencies and path digests
    /// from the conflict index and publish the command in the index,
    /// atomically. A repeated initialization with the same payload is
    /// `AlreadyInitialized` and changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
            distinct(keys@),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::Initialize { c: command, payload, keys: keys@, room: RelayRoom::Admission, logged: true, result: r },
                final(self)@,
            ),
    ))]
    pub fn initialize(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, RelayRoom::Admission, true)
    }

    /// [`CommandTable::initialize`] past the table's capacity (task-d09).
    ///
    /// For recovery work: a command a Sync selected, or one a catch-up
    /// page pulls, which the largest Sync and the largest page bound. The
    /// caller vouches for that; the table cannot tell.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
            distinct(keys@),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::Initialize { c: command, payload, keys: keys@, room: RelayRoom::Unbounded, logged: true, result: r },
                final(self)@,
            ),
    ))]
    pub fn initialize_beyond_capacity(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, RelayRoom::Unbounded, true)
    }

    /// [`CommandTable::initialize`] into the recovery reserve, and one
    /// record past the capacity (task-d71).
    ///
    /// For a command whose turn has come (task-d09): a table full for new
    /// admission holds later commands, none of which can be adopted before
    /// it, and refused it would hold them out for ever. Each such command
    /// is adopted at once and executes before everything admitted ahead of
    /// it, so its execution makes the room for the next; one record past
    /// the capacity lets one in when recovery work filled the table. Let in
    /// whenever its turn came, the chain of them was bounded only by the
    /// held proposals, eight tables' worth (protocol_sim row 3, five voters,
    /// seed 158).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
            distinct(keys@),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::Initialize { c: command, payload, keys: keys@, room: RelayRoom::Reserve, logged: true, result: r },
                final(self)@,
            ),
    ))]
    pub fn initialize_in_reserve(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, RelayRoom::Reserve, true)
    }

    /// [`CommandTable::initialize_beyond_capacity`] for a command catch-up
    /// installs already decided (task-d67): its key's latest moves to it,
    /// and its path logs do not take it. The paths it returns are the
    /// heads it was installed at, which the decision's own replace.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
            distinct(keys@),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::Initialize { c: command, payload, keys: keys@, room: RelayRoom::Unbounded, logged: false, result: r },
                final(self)@,
            ),
    ))]
    pub fn initialize_installed(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, RelayRoom::Unbounded, false)
    }

    /// [`CommandTable::initialize`] for a relayed command (task-d102,
    /// task-d100's step B): its payload arrived with the leader's
    /// proposal, and the follower adopts the leader's order at once, so
    /// the command is never pre-accepted here. Its key's latest moves to
    /// it, so the next command this replica pre-accepts on the key
    /// follows it, and its path logs don't take it: its adoption
    /// synchronizes it from outside the suffix. The record is at
    /// PRE-ACCEPT in memory only until that adoption, which writes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
            distinct(keys@),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::Initialize { c: command, payload, keys: keys@, room, logged: false, result: r },
                final(self)@,
            ),
    ))]
    pub fn initialize_relayed(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
        room: RelayRoom,
    ) -> Result<Initialized, InitError> {
        self.initialize_bounded(command, payload, keys, room, false)
    }

    /// Initialize `command` within `room`. Its keys' path logs take it if it
    /// is `logged`: a command installed decided, or relayed, is none this
    /// replica pre-accepted, so its place is not in their suffix.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self)@.has_room(),
            !old(self)@.history.contains(command),
            distinct(keys@),
        ensures
            final(self).inv(),
            initializing(old(self)@, final(self)@, command, payload, keys@, room, logged, r),
    ))]
    fn initialize_bounded(
        &mut self,
        command: CommandId,
        payload: Digest32,
        keys: Vec<Vec<u8>>,
        room: RelayRoom,
        logged: bool,
    ) -> Result<Initialized, InitError> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost mut room_made = *self;
        }
        match self.records.get(&command) {
            Some(existing) => {
                if let Some(held) = existing.payload {
                    return Err(if held == payload {
                        InitError::AlreadyInitialized
                    } else {
                        InitError::PayloadConflict
                    });
                }
                // Only a restore holds a placeholder at ACCEPT.
                self.accepted.remove(&command);
            }
            None => {
                let refused = match room {
                    RelayRoom::Admission => self.full_after_reclaim(),
                    RelayRoom::Reserve => self.at_capacity_after_reclaim(),
                    RelayRoom::Unbounded => false,
                };
                if refused {
                    return Err(InitError::Backpressure);
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    room_made = *self;
                }
            }
        }
        let (deps, paths) = self.follow_keys(command, &keys, logged);
        let path = combined_path(&paths);
        self.raise(command);
        // A record with its payload here was refused above: this one is
        // new, or a placeholder taking its payload. A placeholder at
        // COMMIT, which only a restore holds, starts again at PRE-ACCEPT
        // like any other, so its payload never makes it ready here.
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_remove(room_made@.records, command);
        }
        self.unexecuted += 1;
        self.records.insert(
            command,
            CommandRecord {
                phase: Phase::PreAccept,
                deps: copied_deps(&deps),
                keys,
                payload: Some(payload),
                paths: copied_paths(&paths),
                synced_seq: None,
                path,
            },
        );
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_insert(room_made@.records, command, self@.records[command]);
            lemma_undecided_changed(room_made, *self, command);
            lemma_nothing_retired(old(self)@);
        }
        Ok(Initialized {
            deps,
            paths,
            path,
            payload,
        })
    }

    /// Make `command` the latest on each of `keys`: what it depends on, and
    /// each key's path through it, which its log takes if it is `logged`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).keys_hold(),
            distinct(keys@),
        ensures
            final(self).keys_hold(),
            *final(self) == (CommandTable { keys: final(self).keys, ..*old(self) }),
            r.0@.no_duplicates(),
            forall|d: CommandId| #[trigger] r.0@.contains(d)
                <==> d != command && old(self)@.conflicts(keys@, d),
            followed_on(old(self)@.keys, final(self)@.keys, keys@, command, logged),
            paths_through(old(self)@, final(self)@, command, keys@, logged, r.1@),
    ))]
    fn follow_keys(
        &mut self,
        command: CommandId,
        keys: &[Vec<u8>],
        logged: bool,
    ) -> (Vec<CommandId>, Vec<(Vec<u8>, Digest32)>) {
        let mut deps = Vec::new();
        let mut paths = Vec::with_capacity(keys.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == keys@,
                distinct(keys@),
                self.keys_hold(),
                *self == (CommandTable { keys: self.keys, ..*old(self) }),
                deps@.no_duplicates(),
                forall|d: CommandId| #[trigger] deps@.contains(d)
                    <==> d != command && old(self)@.conflicts(keys@.take(iter.index()), d),
                followed_on(old(self)@.keys, self@.keys, keys@.take(iter.index()), command, logged),
                paths_through(
                    old(self)@, self@, command, keys@.take(iter.index()), logged, paths@,
                ),
        ))]
        for key in keys {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost (before, paths_before) = (self@, paths@);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_conflicts_push(old(self)@, keys@, iter.index());
                lemma_not_named_before(keys@, iter.index());
                assert([command]@ =~= seq![command]);
            }
            let state = key_state(&mut self.keys, key);
            state.add_tails(Some(command), &mut deps);
            state.set_tails(&[command]);
            let digest = if logged {
                state.log.append(command)
            } else {
                state.log.install(command)
            };
            paths.push((copied(key), digest));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(paths@.drop_last() =~= paths_before);
                lemma_followed_one_more(
                    old(self)@, before, self@, command, keys@, iter.index(), logged, paths_before, paths@,
                );
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(keys@.take(keys@.len() as int) =~= keys@);
        }
        (deps, paths)
    }

    /// Bind `payload` in place of the admission a command was initialized
    /// under, while nothing has been accepted over it (task-d09).
    ///
    /// For a follower that took its own submission under other attested
    /// facts than the ones the leader proposed: every presentation of a
    /// command mints its own admission receipt, so a submitter that
    /// presents again after a lost link reaches the voters under facts the
    /// leader never saw. At PRE-ACCEPT the record holds only this
    /// replica's local order, which adoption replaces, and its fast
    /// acknowledgement under the other facts is one no quorum counts:
    /// every learning predicate needs the leader's proposal, and a vote
    /// set counts nothing under other facts than the ones it bound.
    /// At ACCEPT the record's facts are what it acknowledged, but an
    /// acknowledgement is not a decision: a selection that names other
    /// facts for the command rebinds it too, since a decision has one
    /// digest and the selection names it (task-d14). A committed or
    /// executed record is never rebound. Returns whether the record was
    /// rebound.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Rebind { c: *command, payload, done: r }, final(self)@),
    ))]
    pub fn rebind(&mut self, command: &CommandId, payload: Digest32) -> bool {
        match self.records.get_mut(command) {
            Some(record) if record.payload.is_some() && record.phase <= Phase::Accept => {
                record.payload = Some(payload);
            }
            _ => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self@.records =~= old(self)@.records);
                }
                return false;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_insert(old(self)@.records, *command, self@.records[*command]);
            lemma_undecided_changed(*old(self), *self, *command);
        }
        self.raise(*command);
        true
    }

    /// Take back an acceptance of an earlier ballot that a Sync did not
    /// carry: the record returns to PRE-ACCEPT, keeping its payload and
    /// dependencies, which at PRE-ACCEPT decide nothing and which adoption
    /// replaces (task-d11). A pre-acceptance loses its path the same way
    /// when it was no vote in the ballot a report will label it with
    /// (task-d74). A commit is a decision and stays.
    /// Returns whether the record was demoted.
    ///
    /// The path goes too ([`crate::graph::demoted_path`]): it was evidence
    /// about the earlier ballot, and a report labels the record with the
    /// synchronized one, so kept it would let the next selection's
    /// fast-path analysis take the old order as the new ballot's.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Demote { c: *command, done: r }, final(self)@),
    ))]
    pub fn demote(&mut self, command: &CommandId) -> bool {
        match self.records.get_mut(command) {
            Some(record)
                if record.payload.is_some()
                    && (record.phase == Phase::PreAccept || record.phase == Phase::Accept) =>
            {
                record.demote();
            }
            _ => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self@.records =~= old(self)@.records);
                }
                return false;
            }
        }
        self.accepted.remove(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_insert(old(self)@.records, *command, self@.records[*command]);
            lemma_undecided_changed(*old(self), *self, *command);
        }
        true
    }

    /// The path log of `key`, if any command touched it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures match r {
            Some(log) => log.inv() && self@.keys.contains_key(key@) && log@ == self@.keys[key@].log,
            None => !self@.keys.contains_key(key@),
        },
    ))]
    pub fn log(&self, key: &[u8]) -> Option<&PathLog> {
        match self.keys.get(key) {
            Some(state) => Some(&state.log),
            None => None,
        }
    }
}

impl CommandTable {
    /// The pre-acceptances in this replica's path logs the leader has not
    /// ordered (task-d62): how many, pending or set aside, and those set
    /// aside (task-d67), whose leader ordered a later command past them.
    /// Only undecided ones count: a set-aside command decided since holds
    /// a decided order. A walk over every key's log, for a reading, not a
    /// turn.
    pub fn unordered(&self) -> (usize, BTreeSet<CommandId>) {
        let mut pending = BTreeSet::new();
        let mut set_aside = BTreeSet::new();
        for state in self.keys.values() {
            pending.extend(state.log.pending().iter().copied());
            set_aside.extend(
                state
                    .log
                    .set_aside_commands()
                    .iter()
                    .filter(|c| self.phase_of(c).is_some_and(|p| p < Phase::Commit))
                    .copied(),
            );
        }
        pending.extend(set_aside.iter().copied());
        (pending.len(), set_aside)
    }

    /// How many commands this replica's path logs hold pending, summed
    /// over keys (task-d68). A leader synchronizes each of its proposals
    /// as it makes it, so its own suffix stays empty.
    pub fn pending_in_logs(&self) -> usize {
        self.keys
            .values()
            .map(|state| state.log.pending().len())
            .sum()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandTable {
    /// The leader ordered `command` at `seqnum` with these per-key path
    /// digests: align this replica's logs so later commands' paths follow
    /// the leader's order (prototype `recordLeaderHash`/`updateLogs`).
    ///
    /// `numbered_in` is the ballot of a proposal this replica adopts, which
    /// is the ballot it holds; a Sync's entry passes none, since its number
    /// is of the ballot it was ordered in, and it never moves a log's
    /// position (task-d68, [`PathLog::sync`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::RecordLeaderPath { c: command, seq: seqnum, numbered_in, paths: paths@ },
                final(self)@,
            ),
    ))]
    pub fn record_leader_path(
        &mut self,
        command: CommandId,
        seqnum: u64,
        numbered_in: Option<Ballot>,
        paths: &[(Vec<u8>, Digest32)],
    ) {
        // Verus would need a contract for the closure of a `map`.
        #[allow(clippy::manual_map)]
        let position = match numbered_in {
            Some(ballot) => Some(Position {
                ballot,
                seq: seqnum,
            }),
            None => None,
        };
        // Initialized, the command was appended to its logs or installed
        // decided; otherwise its synchronization waits for the append.
        let initialized = self.is_initialized(&command);
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == paths@,
                *self == (CommandTable { keys: self.keys, ..*old(self) }),
                self.keys_hold(),
                old(self).keys_hold(),
                initialized == old(self)@.initialized(command),
                position == position_of(numbered_in, seqnum),
                known_on(
                    old(self)@.keys, self@.keys, paths@.take(iter.index()), command, position,
                    initialized,
                ),
        ))]
        for (key, digest) in paths {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_paths_name_push(paths@, iter.index());
                lemma_known_next(paths@, iter.index(), command, position, initialized);
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self@.keys;
            }
            let state = key_state(&mut self.keys, key);
            if initialized {
                state.log.sync(command, position, *digest);
            } else {
                state.log.hold(command, position, *digest);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self@.keys =~= before.insert(key@, self@.keys[key@]));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(paths@.take(paths@.len() as int) =~= paths@);
        }
        // Record the synchronized anchors so the durable row written when
        // the order is adopted carries them: a restored log then resumes
        // where the live one stands.
        if let Some(record) = self.records.get_mut(&command) {
            let newest = match record.synced_seq {
                Some(held) => seqnum >= held,
                None => true,
            };
            if newest {
                record.synced_seq = Some(seqnum);
                record.set_paths(paths);
            } else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(self@.records =~= old(self)@.records);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if self@.records.contains_key(command) {
                lemma_open_insert(old(self)@.records, command, self@.records[command]);
            }
            lemma_undecided_changed(*old(self), *self, command);
        }
    }

    /// A leader's own proposal of `command`, numbered `seqnum` in `ballot`,
    /// synchronizes its own logs as it is made (task-d68): the head is
    /// unchanged, the suffix stays empty, and a deposed leader carries no
    /// suffix into its follower role. The record is not touched.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::SynchronizeOwn { c: command, at: Position { ballot, seq: seqnum } },
                final(self)@,
            ),
    ))]
    pub fn synchronize_own(&mut self, command: CommandId, ballot: Ballot, seqnum: u64) {
        let Some(record) = self.records.get(&command) else {
            return;
        };
        let position = Some(Position {
            ballot,
            seq: seqnum,
        });
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == record.paths@,
                *self == (CommandTable { keys: self.keys, ..*old(self) }),
                self.keys_hold(),
                old(self).keys_hold(),
                synchronized_on(
                    old(self)@.keys, self@.keys, record.paths@.take(iter.index()), command, position,
                ),
        ))]
        for (key, digest) in &record.paths {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_known_next(record.paths@, iter.index(), command, position, true);
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self@.keys;
            }
            if let Some(state) = self.keys.get_mut(key) {
                state.log.sync(command, position, *digest);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before.contains_key(key@)
                    ==> self@.keys =~= before.insert(key@, self@.keys[key@]));
                assert(self@.keys.dom() =~= before.dom());
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(record.paths@.take(record.paths@.len() as int) =~= record.paths@);
        }
    }

    /// Current path head of a key (evidence the next command would carry).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.key(key@).log.head(),
    ))]
    pub fn path_head(&self, key: &[u8]) -> Digest32 {
        match self.keys.get(key) {
            Some(state) => state.log.head(),
            None => crate::graph::empty_path(),
        }
    }

    /// The record, placeholder included.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            r == (if self@.records.contains_key(*command) {
                Some(&self@.records[*command])
            } else {
                None
            }),
    ))]
    pub fn record(&self, command: &CommandId) -> Option<&CommandRecord> {
        self.records.get(command)
    }

    /// Phase of an initialized command; a placeholder reports none. A
    /// command this replica executed and retired reports `Executed`,
    /// however long ago it was retired.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures r == self@.phase_of(*command),
    ))]
    pub fn phase_of(&self, command: &CommandId) -> Option<Phase> {
        match self.records.get(command) {
            Some(r) if r.payload.is_some() => Some(r.phase),
            Some(_) => None,
            None if self.history.contains(command) => Some(Phase::Executed),
            None => None,
        }
    }

    /// Conflicting commands for `keys` as the index sees them now.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            forall|c: CommandId| #[trigger] r@.contains(c) <==> self@.conflicts(keys@, c),
            r@.no_duplicates(),
    ))]
    pub fn conflicts(&self, keys: &[Vec<u8>]) -> Vec<CommandId> {
        let mut out = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == keys@,
                self.inv(),
                out@.no_duplicates(),
                forall|c: CommandId| #[trigger] out@.contains(c)
                    <==> self@.conflicts(keys@.take(iter.index()), c),
        ))]
        for key in keys {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_conflicts_push(self@, keys@, iter.index());
            }
            if let Some(state) = self.keys.get(key) {
                state.add_tails(None, &mut out);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(keys@.take(keys@.len() as int) =~= keys@);
        }
        out
    }

    /// Adopt the leader's order for an initialized command (ACCEPT), under
    /// the source guard.
    ///
    /// Phases only advance: a delayed or duplicate ACCEPT for a command
    /// already committed or executed is idempotent and changes neither
    /// the phase nor the dependencies the later phase was reached with.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Accept { c: command, deps: deps@, result: r }, final(self)@),
    ))]
    pub fn accept(
        &mut self,
        command: CommandId,
        deps: Vec<CommandId>,
    ) -> Result<(), GuardViolation> {
        if self.is_decided(&command) {
            return Ok(());
        }
        self.guard(&deps, Phase::Accept)?;
        let record = self.initialized_mut(&command)?;
        record.deps = deps;
        record.phase = Phase::Accept;
        self.accepted.insert(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_insert(old(self)@.records, command, self@.records[command]);
            lemma_undecided_changed(*old(self), *self, command);
        }
        self.raise(command);
        Ok(())
    }

    /// Whether `command` is past ACCEPT here.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures r == self@.has_reached(*command, Phase::Commit),
    ))]
    fn is_decided(&self, command: &CommandId) -> bool {
        match self.phase_of(command) {
            Some(phase) => phase > Phase::Accept,
            None => false,
        }
    }

    /// The guard of `phase` over `deps`: each has reached it here.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.held(),
            rank(phase) >= rank(Phase::Accept),
        ensures
            r is Ok <==> self@.all_reached(deps@, phase),
    ))]
    fn guard(&self, deps: &[CommandId], phase: Phase) -> Result<(), GuardViolation> {
        let phase_of = specified!((r => ensures r == self@.phase_of(*c))
            |c: &CommandId| -> Option<Phase> { self.phase_of(c) });
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_guard(self@, deps@, phase_of, phase);
        }
        match phase {
            Phase::Executed => guard_execute(deps, phase_of),
            Phase::Commit => guard_commit(deps, phase_of),
            _ => guard_accept(deps, phase_of),
        }
    }
}

impl CommandTable {
    /// The commands ready to execute, in identity order (task-d107): at
    /// COMMIT with their payload, every dependency executed. The next
    /// command to execute is among them. Costs the ready records, not
    /// the ones blocked behind a dependency.
    pub fn ready(&self) -> impl Iterator<Item = &CommandId> {
        debug_assert!(
            self.records
                .iter()
                .filter(|(_, r)| r.phase == Phase::Commit && r.payload.is_some())
                .filter(|(_, r)| guard_execute(&r.deps, |d| self.phase_of(d)).is_ok())
                .map(|(c, _)| c)
                .eq(self.ready.iter()),
            "the ready set is not exactly the records the full walk finds ready"
        );
        self.ready.iter().inspect(|_| {
            #[cfg(test)]
            self.examined.set(self.examined.get() + 1);
        })
    }

    /// How many records are at COMMIT, placeholders included: decided
    /// here and not executed (#236 review). One walk of the records.
    pub fn committed_records(&self) -> usize {
        self.records
            .values()
            .filter(|r| r.phase == Phase::Commit)
            .count()
    }

    /// Whether any record holds its payload below EXECUTED (task-d107).
    pub fn holds_unexecuted(&self) -> bool {
        self.unexecuted_records() > 0
    }

    /// How many records hold their payload below EXECUTED (task-d107).
    pub fn unexecuted_records(&self) -> usize {
        debug_assert_eq!(
            self.records
                .values()
                .filter(|r| r.payload.is_some() && r.phase < Phase::Executed)
                .count(),
            self.unexecuted,
            "the unexecuted count is not the records below EXECUTED"
        );
        self.unexecuted
    }

    /// The table's size and what holds back its oldest unexecuted record
    /// (task-d25, #98): read once a metrics line, at the cost of one walk
    /// of the records.
    ///
    /// The oldest is the record below EXECUTED, its payload held or not,
    /// that is first in `order` (a leader's proposal sequence number, a
    /// follower's adoption), then by identity among those it has none for.
    /// A table full of commands that cannot execute names, here, the one
    /// they are all behind.
    pub fn waits(&self, order: impl Fn(&CommandId) -> Option<u64>) -> TableWaits {
        // A minimum over a total key (the identity breaks every tie):
        // the slab's order cannot change it.
        let oldest = self
            .records
            .unordered()
            .filter(|(_, r)| r.phase < Phase::Executed)
            .min_by_key(|(c, _)| (order(c).map_or((1, 0), |s| (0, s)), **c))
            .map(|(command, record)| {
                let wait = if record.payload.is_none() {
                    TableWait::Payload
                } else if record.phase < Phase::Commit {
                    TableWait::Uncommitted(record.phase)
                } else if self.ready.contains(command) {
                    TableWait::Ready
                } else {
                    match record
                        .deps
                        .iter()
                        .map(|d| self.phase_of(d))
                        .find(|p| *p != Some(Phase::Executed))
                    {
                        Some(phase) => TableWait::Dependency(phase),
                        None => TableWait::Ready,
                    }
                };
                (*command, wait)
            });
        TableWaits {
            records: self.records.len(),
            capacity: self.capacity,
            unexecuted: self.unexecuted,
            ready: self.ready.len(),
            oldest,
        }
    }

    /// Records the next command's choice has examined, since the last
    /// call (task-d107).
    #[cfg(test)]
    pub(crate) fn take_examined(&self) -> u64 {
        self.examined.replace(0)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandTable {
    /// Find `command` ready, or waiting on its first dependency not
    /// executed (task-d107). Nothing for a record not at COMMIT with its
    /// payload: a record reaches COMMIT through [`CommandTable::commit`]
    /// or [`CommandTable::restore`], which examine it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).held(),
            btree_set_inv(&old(self).ready),
        ensures
            examined(*old(self), *final(self), command),
    ))]
    fn examine(&mut self, command: CommandId) {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *self;
        }
        let Some(record) = self.records.get(&command) else {
            return;
        };
        if record.phase != Phase::Commit || record.payload.is_none() {
            return;
        }
        match self.first_unexecuted(&record.deps) {
            Some(dep) => {
                match self.waiting.get_mut(&dep) {
                    Some(waiters) => waiters.push(command),
                    None => {
                        self.waiting.insert(dep, alloc::vec![command]);
                    }
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_one_more_waits(before, *self, command, dep);
                }
            }
            None => {
                self.ready.insert(command);
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_one_more_ready(before, *self, command);
                }
            }
        }
    }

    /// The first of `deps` not executed here.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.held(),
        ensures
            match r {
                Some(d) => deps@.contains(d) && !self@.executed(d),
                None => self@.all_reached(deps@, Phase::Executed),
            },
    ))]
    fn first_unexecuted(&self, deps: &[CommandId]) -> Option<CommandId> {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == deps@,
                self.held(),
                forall|i: int| 0 <= i < iter.index() ==> self@.executed(#[trigger] deps@[i]),
        ))]
        for d in deps {
            match self.phase_of(d) {
                Some(Phase::Executed) => {}
                _ => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(deps@[iter.index()] == *d);
                    }
                    return Some(*d);
                }
            }
        }
        None
    }

    /// `command` executed: it is no longer ready, and what waited on it
    /// is examined again (task-d107).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).held(),
            btree_set_inv(&old(self).ready),
            old(self)@.executed(*command),
            forall|c: CommandId| #[trigger] old(self).ready@.contains(c)
                ==> c == *command || old(self)@.is_ready(c),
            forall|c: CommandId| #[trigger] old(self)@.committed(c)
                ==> old(self).ready@.contains(c) || old(self).waits_but(c, *command),
        ensures
            *final(self) == (CommandTable {
                ready: final(self).ready,
                waiting: final(self).waiting,
                ..*old(self)
            }),
            btree_set_inv(&final(self).ready),
            forall|c: CommandId| #[trigger] final(self).ready@.contains(c)
                ==> final(self)@.is_ready(c),
            forall|c: CommandId| final(self).placed(c),
    ))]
    fn executed_now(&mut self, command: &CommandId) {
        self.ready.remove(command);
        let woken = self.waiting.remove(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_to_wake(*old(self), *self, *command);
        }
        if let Some(waiters) = woken {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(waiters@.skip(0) =~= waiters@);
            }
            #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                invariant
                    iter.seq() == waiters@,
                    self.held(),
                    self@ == old(self)@,
                    *self == (CommandTable {
                        ready: self.ready,
                        waiting: self.waiting,
                        ..*old(self)
                    }),
                    btree_set_inv(&self.ready),
                    forall|c: CommandId| #[trigger] self.ready@.contains(c) ==> self@.is_ready(c),
                    forall|c: CommandId| #[trigger] self@.committed(c)
                        ==> self.placed(c) || waiters@.skip(iter.index()).contains(c),
            ))]
            for waiter in waiters {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_skip_next(waiters@, iter.index());
                }
                self.examine(waiter);
            }
        }
    }

    /// The commands at ACCEPT, in identity order (task-d46): those the
    /// learner can commit. Costs what is in flight, not the history.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            *final(self) == *old(self),
            r@.no_duplicates(),
            forall|c: CommandId| #[trigger] r@.contains(c) <==> old(self)@.records.contains_key(c)
                && old(self)@.records[c].phase == Phase::Accept,
    ))]
    pub fn in_accept(&mut self) -> Vec<CommandId> {
        // Kept exact where a record leaves ACCEPT (commit, execute,
        // restore_executed, demote, release), so a pass takes the set
        // as it stands rather than checking every member against the
        // records: that check was most of a learning pass under load,
        // since the learner asks on every vote and storage event
        // (task-d60, step 4).
        #[cfg(not(verus_keep_ghost))]
        debug_assert!(
            {
                let expected: BTreeSet<&CommandId> = self
                    .records
                    .iter()
                    .filter(|(_, r)| r.phase == Phase::Accept)
                    .map(|(c, _)| c)
                    .collect();
                let actual: BTreeSet<&CommandId> = self.accepted.as_set().iter().collect();
                expected == actual
            },
            "the learner's set is not exactly the records at ACCEPT"
        );
        let mut out: Vec<CommandId> = self.accepted.to_vec();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost unsorted = out@;
        }
        out.sort_unstable();
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_same_listed(unsorted, out@);
            assert forall|c: CommandId| #[trigger] out@.contains(c)
                <==> self.accepted@.contains(c) by {
                assert(unsorted.to_set().contains(c) <==> unsorted.contains(c));
            }
        }
        out
    }

    /// Make `command` the latest command on `key`: the next command
    /// initialized on the key depends on it.
    ///
    /// The latest command on a key is the tail of the order, the command
    /// no other command of the key depends on ([`CommandTable::restore`]
    /// rebuilds it that way). `initialize` moves it on every payload,
    /// which on a leader is its own proposal order and on a follower is
    /// arrival order. A follower that wins an election re-proposes the
    /// recovered order without initializing anything, so its latest is
    /// still whatever payload reached it last, possibly a command in the
    /// middle of that order. The new leader anchors the recovered tail
    /// here, before its first fresh proposal (task-d06).
    ///
    /// The path log is re-anchored with it ([`PathLog::anchored`]). Left
    /// as it was, it digested this replica's own appends, which need not
    /// pass through the tails: the next command's path then named another
    /// history than its dependencies, and a follower whose appends were
    /// the same reached that path over a record the leader's order had
    /// replaced (task-d34, F7: protocol_sim row 10, three voters, seed 52).
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Anchor { key: key@, tails: seq![command] }, final(self)@),
    ))]
    pub fn anchor(&mut self, key: &[u8], command: CommandId) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert([command]@ =~= seq![command]);
        }
        self.anchor_all(key, &[command]);
    }

    /// [`CommandTable::anchor`] at several commands: the next command
    /// initialized on the key depends on all of them (task-d12). For a new
    /// leader that cannot tell which of its committed tails is the last:
    /// depending on every one of them follows whichever it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Anchor { key: key@, tails: tails@ }, final(self)@),
    ))]
    pub fn anchor_all(&mut self, key: &[u8], tails: &[CommandId]) {
        let state = key_state(&mut self.keys, key);
        state.set_tails(tails);
        state.log = PathLog::anchored(tails);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.keys =~= old(self)@.keys.insert(key@, self@.keys[key@]));
        }
    }

    /// Adopt the leader's order and path evidence for a command
    /// ([`CommandTable::accept`] plus the evidence the proposal or Sync
    /// entry carried): from then on the record reports the leader's path,
    /// which a later recovery compares fast-set evidence against.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(
                old(self)@,
                Step::Adopt {
                    c: command,
                    deps: deps@,
                    paths: match paths { Some(paths) => Some(paths@), None => None },
                    path,
                    result: r,
                },
                final(self)@,
            ),
    ))]
    pub fn adopt(
        &mut self,
        command: CommandId,
        deps: Vec<CommandId>,
        paths: Option<&[(Vec<u8>, Digest32)]>,
        path: Digest32,
    ) -> Result<(), GuardViolation> {
        self.accept(command, deps)?;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost taken = *self;
        }
        let record = self.initialized_mut(&command)?;
        if let Some(paths) = paths {
            record.paths = copied_paths(paths);
        }
        record.path = path;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_insert(taken@.records, command, self@.records[command]);
            lemma_undecided_changed(taken, *self, command);
        }
        Ok(())
    }

    /// Whether [`CommandTable::accept`] of `command` under `deps` would
    /// take: the record is past ACCEPT, or every dependency is accepted
    /// here. Read before a replacement that only the acceptance after it
    /// makes durable (task-d121, #327 review A3): a nothing taken over facts
    /// in memory, with the acceptance then refused, has no row written for
    /// it, and writing one would record an acceptance no ballot made.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r == (self@.has_reached(*command, Phase::Commit)
                || self@.all_reached(deps@, Phase::Accept)),
    ))]
    pub fn accepts(&self, command: &CommandId, deps: &[CommandId]) -> bool {
        self.is_decided(command) || self.guard(deps, Phase::Accept).is_ok()
    }

    /// Mark a learned command (COMMIT), under the source guard. Idempotent
    /// for a command already committed or executed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Commit { c: command, result: r }, final(self)@),
    ))]
    pub fn commit(&mut self, command: CommandId) -> Result<(), GuardViolation> {
        let record = self.initialized(&command)?;
        if record.phase >= Phase::Commit {
            return Ok(());
        }
        self.guard(&record.deps, Phase::Commit)?;
        self.initialized_mut(&command)?.phase = Phase::Commit;
        self.accepted.remove(&command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_insert(old(self)@.records, command, self@.records[command]);
            lemma_commits(*old(self), *self, command);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost decided = *self;
        }
        self.examine(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: CommandId| #[trigger] self@.records.contains_key(c)
                implies self.placed(c) by {
                assert(decided@.records.contains_key(c));
                assert(c != command ==> decided.placed(c));
            }
        }
        self.raise(command);
        Ok(())
    }

    /// [`CommandTable::commit`] for a learning pass, whose candidates come
    /// from [`CommandTable::in_accept`]: commits `command` only if its
    /// record is at ACCEPT now, and says whether it did. The set is kept
    /// exact and checked against the records in debug builds; this keeps
    /// a release build from committing a record below ACCEPT should it
    /// ever go stale, for one lookup a candidate the votes have already
    /// learned rather than one a member (task-d60, step 4; #185 review).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            r ==> old(self)@.records.contains_key(command)
                && old(self)@.records[command].phase == Phase::Accept
                && steps(old(self)@, Step::Commit { c: command, result: Ok(()) }, final(self)@),
            !r ==> final(self)@ == old(self)@
                && !(old(self)@.committable(command)),
    ))]
    pub fn commit_accepted(&mut self, command: CommandId) -> bool {
        let at_accept = match self.records.get(&command) {
            Some(r) => r.phase == Phase::Accept,
            None => false,
        };
        #[cfg(not(verus_keep_ghost))]
        debug_assert!(at_accept, "a learning candidate is not at ACCEPT");
        at_accept && self.commit(command).is_ok()
    }

    /// Mark an executed command, under the source guard. Idempotent for a
    /// command already executed.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::Execute { c: command, result: r }, final(self)@),
    ))]
    pub fn execute(&mut self, command: CommandId) -> Result<(), GuardViolation> {
        let record = self.initialized(&command)?;
        if record.phase >= Phase::Executed {
            return Ok(());
        }
        self.guard(&record.deps, Phase::Executed)?;
        self.initialized_mut(&command)?.phase = Phase::Executed;
        self.accepted.remove(&command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_insert(old(self)@.records, command, self@.records[command]);
            lemma_executes(*old(self), *self, command);
        }
        self.unexecuted -= 1;
        self.executed_now(&command);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost woken = *self;
        }
        self.last_executed = Some(command);
        self.note_execution(command);
        self.unretired.push_back(command);
        self.raise(command);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: CommandId| self.placed(c) by {
                assert(woken.placed(c));
            }
        }
        Ok(())
    }

    /// Give `command` the next place in the order of execution, unless it
    /// has one.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).ordered(),
        ensures
            final(self).ordered(),
            *final(self) == (CommandTable {
                execution_order: final(self).execution_order,
                ..*old(self)
            }),
            final(self)@.order == old(self)@.noting(command),
    ))]
    fn note_execution(&mut self, command: CommandId) {
        if !self.execution_order.contains_key(&command) {
            let next = self.execution_order.len() as u64;
            self.execution_order.insert(command, next);
        }
    }

    /// Count an execution as durable only once its owner says it is
    /// ([`CommandTable::executions_durable_except`], task-d90). Every
    /// execution noted so far counts as durable: a table restored from
    /// rows holds only executions its journal already has.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Table {
                durable: Some(old(self)@.durable_executions() as u64),
                ..old(self)@
            }),
            steps(
                old(self)@,
                Step::Note { durable: final(self)@.durable, nothings: final(self)@.nothings },
                final(self)@,
            ),
    ))]
    pub fn track_execution_durability(&mut self) {
        if self.durable_executions.is_none() {
            self.durable_executions = Some(self.execution_order.len() as u64);
        }
    }

    /// Every execution noted is durable but the last `undurable`
    /// (task-d90). A durable execution stays durable: a smaller count
    /// than one already noted moves nothing. Nothing without tracking.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == (Table {
                durable: old(self)@.durable_but(undurable),
                ..old(self)@
            }),
            steps(
                old(self)@,
                Step::Note { durable: final(self)@.durable, nothings: final(self)@.nothings },
                final(self)@,
            ),
    ))]
    pub fn executions_durable_except(&mut self, undurable: u64) {
        let noted = self.execution_order.len() as u64;
        if let Some(durable) = self.durable_executions {
            let now = noted.saturating_sub(undurable);
            if now > durable {
                self.durable_executions = Some(now);
            }
        }
        #[cfg(not(verus_keep_ghost))]
        debug_assert!(
            self.executed_over_failed
                .as_set()
                .iter()
                .all(|c| !self.execution_durable(c)),
            "an execution went durable over a row whose batch failed (task-d124): {:?}",
            self.executed_over_failed
                .as_set()
                .iter()
                .filter(|c| self.execution_durable(c))
                .collect::<Vec<_>>()
        );
    }

    /// The batch that wrote `command`'s newest row failed (task-d124):
    /// if this replica has executed it and the execution is not yet
    /// durable, that execution is over a row the journal does not hold,
    /// and must never be counted durable until a batch writes the row
    /// again ([`CommandTable::row_written`]). Kept with debug assertions
    /// only, for the check in [`CommandTable::executions_durable_except`].
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
    ))]
    pub fn row_failed(&mut self, command: CommandId) {
        if cfg!(debug_assertions) && self.execution_undurable(&command) {
            self.executed_over_failed.insert(command);
        }
    }

    /// A batch writing a row of `command` is durable: an execution of it
    /// is over a row the journal holds again (task-d124).
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
    ))]
    pub fn row_written(&mut self, command: &CommandId) {
        self.executed_over_failed.remove(command);
    }

    /// Whether any execution here is over a row whose batch failed and
    /// was not written again (task-d124).
    pub fn executed_over_failed_any(&self) -> bool {
        !self.executed_over_failed.is_empty()
    }

    /// Whether this replica executed `command` and its runtime has not
    /// yet said the execution is durable (task-d90).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == (self@.order.contains_key(*command)
                && self@.order[*command] >= self@.durable_executions()),
    ))]
    fn execution_undurable(&self, command: &CommandId) -> bool {
        match self.execution_order.get(command) {
            Some(k) => *k >= self.durable_executions(),
            None => false,
        }
    }

    /// Whether this replica executed `command` and the execution is
    /// counted durable (task-d90).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == (self@.order.contains_key(*command)
                && self@.order[*command] < self@.durable_executions()),
    ))]
    fn execution_durable(&self, command: &CommandId) -> bool {
        match self.execution_order.get(command) {
            Some(k) => *k < self.durable_executions(),
            None => false,
        }
    }

    /// How many executions are durable: all of them without tracking.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == self@.durable_executions(),
    ))]
    fn durable_executions(&self) -> u64 {
        match self.durable_executions {
            Some(durable) => durable,
            None => self.execution_order.len() as u64,
        }
    }

    /// Whether this replica executed `first` before `then` (task-d71).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == (self@.order.contains_key(*first) && self@.order.contains_key(*then)
                && self@.order[*first] < self@.order[*then]),
    ))]
    pub fn executed_before(&self, first: &CommandId, then: &CommandId) -> bool {
        match (
            self.execution_order.get(first),
            self.execution_order.get(then),
        ) {
            (Some(a), Some(b)) => a < b,
            _ => false,
        }
    }

    /// The command this replica executed last, if it remembers one.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.last,
    ))]
    pub const fn last_executed(&self) -> Option<CommandId> {
        self.last_executed
    }

    /// The last commands on `key` this replica has committed and not yet
    /// executed: the committed records no other committed record of the
    /// key depends on (task-d12).
    ///
    /// Execution follows the dependencies, so every such command comes
    /// after [`CommandTable::last_executed`] in the key's order, and a
    /// command that must follow everything this replica holds decided
    /// follows these. There is one unless the replica lacks a command
    /// between two committed ones: then both look last, and nothing here
    /// says which one is, so a command that follows every one of them is
    /// the only safe successor.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
        ensures
            r@.no_duplicates(),
            forall|c: CommandId| #[trigger] r@.contains(c) <==> self@.is_committed_tail(key@, c),
    ))]
    pub fn committed_tails(&self, key: &[u8]) -> Vec<CommandId> {
        let mut committed: Vec<CommandId> = Vec::new();
        let mut depended: BTreeSet<CommandId> = BTreeSet::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.records.slots@,
                self.records.inv(),
                btree_set_inv(&depended),
                committed@.no_duplicates(),
                forall|c: CommandId| #[trigger] committed@.contains(c) <==> committed_on(
                    rows_held(self.records.slots@.take(iter.index())), key@, c,
                ),
                forall|d: CommandId| #[trigger] depended@.contains(d) <==> commit_depends(
                    rows_held(self.records.slots@.take(iter.index())), key@, d,
                ),
        ))]
        for (c, r) in &self.records.slots {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_slot_read(self.records, iter.index());
                lemma_listed_push(committed@, *c);
                lemma_commit_depends(
                    rows_held(self.records.slots@.take(iter.index())), key@, *c, *r,
                );
            }
            if r.phase == Phase::Commit && has_key(&r.keys, key) {
                committed.push(*c);
                add_to(&r.deps, &mut depended);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_slots_are_rows(self.records);
        }
        let mut tails: Vec<CommandId> = Vec::new();
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == committed@,
                btree_set_inv(&depended),
                committed@.no_duplicates(),
                tails@.no_duplicates(),
                forall|c: CommandId| #[trigger] tails@.contains(c)
                    <==> committed@.take(iter.index()).contains(c) && !depended@.contains(c),
        ))]
        for c in &committed {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_push(committed@, iter.index());
                lemma_not_taken(committed@, iter.index());
                lemma_listed_push(committed@.take(iter.index()), *c);
                lemma_listed_push(tails@, *c);
            }
            if !depended.contains(c) {
                tails.push(*c);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost unsorted = tails@;
        }
        tails.sort_unstable();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(committed@.take(committed@.len() as int) =~= committed@);
            lemma_same_listed(unsorted, tails@);
            lemma_committed_tails(self@, key@);
        }
        tails
    }

    /// Mark a command executed from durable evidence (its executed identity
    /// row) without consulting the guards: the materializer already applied
    /// it at its position.
    ///
    /// A command with no record here is one whose rows are gone (a trimmed
    /// prefix): it is remembered as executed, which is all there is left
    /// to say about it. So is one the table holds only a placeholder of:
    /// a durable Sync row names it and no row of its own is left. A
    /// catch-up window that ran a command with no decided record made one
    /// (#303), and no window does now (seed 73), but the execution row is
    /// the evidence whatever made the placeholder. Kept, the placeholder
    /// hid the execution -- `phase_of` answered none -- and a selection
    /// that named the command asked its payload for ever, since taking the
    /// payload of a command executed here initializes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            steps(old(self)@, Step::RestoreExecuted { c: *command }, final(self)@),
    ))]
    pub fn restore_executed(&mut self, command: &CommandId) {
        self.last_executed = Some(*command);
        self.note_execution(*command);
        self.raise(*command);
        #[cfg(verus_keep_ghost)]
        proof! {
            let ghost record = CommandRecord { phase: Phase::Executed, ..self@.records[*command] };
            lemma_open_insert(old(self)@.records, *command, record);
            lemma_open_remove(old(self)@.records, *command);
        }
        match self.records.get_mut(command) {
            Some(r) if r.payload.is_some() => {
                if r.phase != Phase::Executed {
                    r.phase = Phase::Executed;
                    self.accepted.remove(command);
                    self.unexecuted -= 1;
                    self.unretired.push_back(*command);
                }
            }
            held => {
                if held.is_some() {
                    self.records.remove(command);
                    self.accepted.remove(command);
                }
                self.history.insert(*command);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if old(self)@.executed(*command) {
                assert(self@.records =~= old(self)@.records);
            }
            assert(self@.records =~= if old(self)@.initialized(*command) {
                old(self)@.records.insert(*command, self@.records[*command])
            } else {
                old(self)@.records.remove(*command)
            });
            lemma_executes(*old(self), *self, *command);
        }
        self.executed_now(command);
    }

    /// Forget an executed command. Unresolved acceptance is never deleted
    /// for capacity. What the table keeps is a tombstone saying that it
    /// executed, so the guards can still answer for it.
    ///
    /// The conflict index keeps naming it where it is a key's latest
    /// command. It used to stop: an executed command's effects are
    /// complete, so it seemed to need no successor ordered after it. That
    /// holds on the replica that executed it and nowhere else. The table
    /// reclaims exactly when it is full, before it computes the next
    /// command's dependencies, so the first command a full leader proposed
    /// named no dependency at all. A follower still behind it -- a payload
    /// missing, its own table full -- found that command ready, with
    /// nothing ordering it after the backlog, and executed it first: the
    /// same committed set in two orders, and a frontend on that follower
    /// answering from a state the leader never had. Named, the retired
    /// command costs a replica that already executed it nothing (the
    /// tombstone answers EXECUTED) and costs a lagging one the wait until
    /// it has executed it, which is the order every replica must keep.
    ///
    /// The tombstone is unconditional, and that is the point. A
    /// dependency is named by whoever holds the evidence, and not all of
    /// that evidence is in this table: a follower holds the leader's
    /// proposals until their payloads arrive, and the dependency such a
    /// proposal names lives in the proposal, not in any record here. A
    /// table that tombstoned only what a live record already depends on
    /// would drop exactly the command the next proposal is about to name,
    /// and the guard would then read "unknown" for a command this replica
    /// executed itself -- a proposal that can never be adopted, with
    /// every later command waiting behind it for ever.
    ///
    /// What bounds the memory is recency, not reference counting: the
    /// oldest tombstone goes once there are more of them than the table
    /// has room for records -- except one that is still some key's latest
    /// command, which the next proposal on that key will name, and which
    /// the guards must go on answering for. There is at most one of those
    /// per key. A leader names as a dependency only a command live in its
    /// own table or its key's latest, so a replica that remembers its last
    /// `capacity` retirements and every key's latest remembers every
    /// command a leader can still name. An unbounded table keeps them all,
    /// which is what unbounded means.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            retired_one(old(self)@, final(self)@, *command, r),
            r is Ok ==> steps(old(self)@, Step::Retire, final(self)@),
            r is Err ==> final(self)@ == old(self)@,
    ))]
    pub fn retire(&mut self, command: &CommandId) -> Result<(), RetireError> {
        match self.records.get(command) {
            None => return Err(RetireError::Unknown),
            Some(r) if r.phase != Phase::Executed => {
                return Err(RetireError::NotExecuted(r.phase));
            }
            Some(_) => {}
        }
        let Some(record) = self.records.remove(command) else {
            return Err(RetireError::Unknown);
        };
        self.forget_unretired(command);
        self.raise(*command);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost gone = *self;
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == record.keys@,
                self.keys_hold(),
                *self == (CommandTable { keys: self.keys, ..gone }),
                forgotten_on(
                    old(self)@.keys, self@.keys, record.keys@.take(iter.index()), *command,
                ),
        ))]
        for key in &record.keys {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_forgotten_next(record.keys@, iter.index(), *command);
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self@.keys;
            }
            if let Some(state) = self.keys.get_mut(key) {
                state.log.forget(command);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before.contains_key(key@)
                    ==> self@.keys =~= before.insert(key@, self@.keys[key@]));
                assert(self@.keys.dom() =~= before.dom());
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(record.keys@.take(record.keys@.len() as int) =~= record.keys@);
        }
        self.history.insert(*command);
        if record.is_nothing() {
            self.nothing_retired.insert(*command);
        }
        self.remember_recent(*command);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before_burial = self@;
        }
        self.bury(*command);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_open_remove(old(self)@.records, *command);
            lemma_retires(*old(self), *self, *command);
            lemma_retired_last(old(self)@, before_burial, *command);
        }
        Ok(())
    }

    /// Take `command` out of the order [`CommandTable::reclaim`] retires in.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            *final(self) == (CommandTable { unretired: final(self).unretired, ..*old(self) }),
    ))]
    fn forget_unretired(&mut self, command: &CommandId) {
        // Reclaiming retires from the front and catch-up right after
        // executing, from the back; anything else is a scan of records
        // executed and not retired, which the table's capacity bounds.
        let n = self.unretired.len();
        if n == 0 {
            return;
        }
        if self.unretired[0] == *command {
            self.unretired.pop_front();
        } else if self.unretired[n - 1] == *command {
            self.unretired.pop_back();
        } else {
            let mut i = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    i <= n == self.unretired@.len(),
                    *self == *old(self),
                decreases n - i,
            ))]
            while i < n {
                if self.unretired[i] == *command {
                    self.unretired.remove(i);
                    return;
                }
                i += 1;
            }
        }
    }

    /// Put `command` last in the window a report still names, as long as
    /// the table's capacity.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).recent_set@ == old(self).recent@.to_set(),
            old(self).recent@.no_duplicates(),
            !old(self).recent@.contains(command),
        ensures
            *final(self) == (CommandTable {
                recent: final(self).recent,
                recent_set: final(self).recent_set,
                ..*old(self)
            }),
            final(self).recent_set@ == final(self).recent@.to_set(),
            final(self).recent@.no_duplicates(),
            final(self).recent@ == match old(self).capacity {
                Some(capacity) => last_of(old(self).recent@.push(command), capacity as nat),
                None => old(self).recent@,
            },
    ))]
    fn remember_recent(&mut self, command: CommandId) {
        let Some(bound) = self.capacity else {
            return;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listed_push(self.recent@, command);
        }
        if self.recent_set.insert(command) {
            self.recent.push_back(command);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = self.recent@;
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *self == (CommandTable {
                    recent: self.recent,
                    recent_set: self.recent_set,
                    ..*old(self)
                }),
                self.recent_set@ == self.recent@.to_set(),
                self.recent@.no_duplicates(),
                self.recent@.len() <= all.len(),
                self.recent@ == all.skip(all.len() - self.recent@.len()),
                self.recent@.len() < all.len() ==> self.recent@.len() >= bound,
            decreases self.recent@.len(),
        ))]
        while self.recent.len() > bound {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_first_leaves(self.recent@);
            }
            if let Some(oldest) = self.recent.pop_front() {
                self.recent_set.remove(&oldest);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.recent@ =~= all.skip(all.len() - self.recent@.len()));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(0) =~= all);
        }
    }

    /// Leave `command`'s tombstone, and drop the oldest past the capacity
    /// that is no key's latest command.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).keys_hold(),
            old(self).executed@ == old(self).retired@.to_set(),
            old(self).retired@.no_duplicates(),
            !old(self).retired@.contains(command),
        ensures
            *final(self) == (CommandTable {
                retired: final(self).retired,
                executed: final(self).executed,
                ..*old(self)
            }),
            final(self).executed@ == final(self).retired@.to_set(),
            final(self).retired@.no_duplicates(),
            final(self).retired@ == kept(old(self)@, old(self).retired@.push(command)),
    ))]
    fn bury(&mut self, command: CommandId) {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_listed_push(self.retired@, command);
        }
        if self.executed.insert(command) {
            self.retired.push_back(command);
        }
        let Some(bound) = self.capacity else {
            return;
        };
        let mut latest: Vec<CommandId> = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = self.retired@;
            let ghost mut gone: int = 0;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(0) =~= all);
            lemma_none_kept(self@, all);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.keys_hold(),
                *self == (CommandTable {
                    retired: self.retired,
                    executed: self.executed,
                    ..*old(self)
                }),
                all.no_duplicates(),
                0 <= gone <= all.len(),
                gone > 0 ==> all.len() - gone >= bound,
                self.retired@ == all.skip(gone),
                latest@ == all.take(gone).filter(tail_of(old(self)@)),
                self.executed@ == (latest@ + self.retired@).to_set(),
            ensures
                self.retired@.len() <= bound,
            decreases self.retired@.len(),
        ))]
        while self.retired.len() > bound {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_one_buried(old(self)@, all, gone);
                gone = gone + 1;
            }
            let Some(oldest) = self.retired.pop_front() else {
                break;
            };
            if self.is_a_tail(&oldest) {
                latest.push(oldest);
            } else {
                self.executed.remove(&oldest);
            }
        }
        // Kept, and kept in the queue, so each goes in its turn once a
        // newer command has taken its key.
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost whole = latest@ + self.retired@;
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *self == (CommandTable {
                    retired: self.retired,
                    executed: self.executed,
                    ..*old(self)
                }),
                latest@ + self.retired@ == whole,
                self.executed@ == whole.to_set(),
            ensures
                latest@.len() == 0,
            decreases latest@.len(),
        ))]
        while let Some(command) = latest.pop() {
            self.retired.push_front(command);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(latest@ + self.retired@ =~= whole);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.retired@ =~= whole);
            lemma_kept_once(old(self)@, all, gone);
        }
    }

    /// Whether `command` is what the next command on some key depends on.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.keys_hold(),
        ensures r == self@.is_a_tail(*command),
    ))]
    fn is_a_tail(&self, command: &CommandId) -> bool {
        let states = self.keys.values();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = states.remaining().unref();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == all,
                all.to_set() == self.keys@.values(),
                self.keys_hold(),
                forall|i: int| 0 <= i < iter.index()
                    ==> !(#[trigger] all[i])@.tails.contains(*command),
        ))]
        for state in states {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_state_of_a_key(*self, all, iter.index(), *command);
            }
            if state.names(command) {
                return true;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_no_key_names(*self, all, *command);
        }
        false
    }

    /// `command` is history here, executed as a decided nothing: its
    /// executed row says so, and its dependency row is gone (#328's item
    /// 6). A restart reads it there, so the tombstone outlasts the row the
    /// retirement wrote it from. Nothing for a command that is not
    /// history: a live record answers for itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == if old(self)@.history.contains(*command) {
                Table { nothings: old(self)@.nothings.insert(*command), ..old(self)@ }
            } else {
                old(self)@
            },
            steps(
                old(self)@,
                Step::Note { durable: final(self)@.durable, nothings: final(self)@.nothings },
                final(self)@,
            ),
    ))]
    pub fn restore_retired_nothing(&mut self, command: &CommandId) {
        if self.retired(command) {
            self.nothing_retired.insert(*command);
        }
    }
}

impl CommandTable {
    /// Commands this replica executed and retired, and still remembers
    /// having executed.
    pub fn tombstones(&self) -> &DigestSet<CommandId> {
        self.executed.as_set()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommandTable {
    /// Whether this replica executed `command` and retired its record,
    /// forgotten or still inside the window (task-d33). A command it
    /// retired is history here whatever else it holds: a submission of it
    /// again is a duplicate, never new work, even when no retry-key
    /// binding says so any more.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.history.contains(*command),
    ))]
    pub fn retired(&self, command: &CommandId) -> bool {
        !self.records.contains_key(command) && self.history.contains(command)
    }

    /// Whether `command` is decided here as nothing (task-d121, #325): its
    /// record a nothing at COMMIT or executed, or retired as one. At a
    /// leader, COMMIT is its count of a slow quorum; at a follower, the
    /// commit frontier, a Sync entry at COMMIT or a catch-up decided
    /// record. An acceptance is not a decision, whoever's it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.decided_nothing(*command),
    ))]
    pub fn decided_nothing(&self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) => r.is_nothing() && r.phase >= Phase::Commit,
            None => self.history.contains(command) && self.nothing_retired.contains(command),
        }
    }

    /// Whether `command`'s record here is a nothing below COMMIT
    /// (task-d121): accepted or demoted, and not decided. A later ballot
    /// can still recover the command's payload and commit it.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            r == (self@.records.contains_key(*command)
                && self@.records[*command].payload == Some(NOTHING_ADMISSION)
                && rank(self@.records[*command].phase) < rank(Phase::Commit)),
    ))]
    pub fn undecided_nothing(&self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) => r.is_nothing() && r.phase < Phase::Commit,
            None => false,
        }
    }

    /// Whether this replica executed `command` and retired it longer ago
    /// than its last `capacity` retirements (task-d05).
    ///
    /// Such a command is history. Every voter that reports it has
    /// executed it, and a recovery report, a Sync and the payloads a
    /// replica serves leave it out; a voter that has not executed it by
    /// then is further behind than recovery carries anyone, and catches
    /// up another way. It may still be a key's latest command, kept as a
    /// tombstone for the guards: that answers for it when a proposal
    /// names it, and needs nothing of the report. An unbounded table
    /// keeps every tombstone, and forgets only what it never held a
    /// record of.
    ///
    /// A bounded table also waits until it has executed a table's
    /// capacity of commands past it (#169 review). The window counts
    /// retirements, and a voter refuses a candidate only once it has
    /// executed that many past the candidate (task-d10): a command retired
    /// before others it executed ahead of went out of the window early,
    /// and a candidate the voter still promised could be one that never
    /// executed it. Counted in executions too, a voter that forgot a
    /// command refuses every candidate that has not executed it, which is
    /// what a selection asks of its own candidate (task-d77). A command
    /// with no ordinal executed before this boot's first, and the count
    /// is the window alone, as before.
    ///
    /// Both the command's own execution and those counted past it are
    /// durable ones (task-d90): what this replica forgets is a function
    /// of its journal, not of what it executed in memory, which a crash
    /// takes back.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.is_forgotten(*command),
    ))]
    pub fn forgotten(&self, command: &CommandId) -> bool {
        if !self.history.contains(command) {
            return false;
        }
        let durable = self.durable_executions();
        let place = self.execution_order.get(command);
        if self.execution_undurable(command) {
            return false;
        }
        match self.capacity {
            Some(bound) => {
                !self.recent_set.contains(command)
                    && match place {
                        Some(at) => durable - *at > bound as u64,
                        None => true,
                    }
            }
            None => !self.executed.contains(command),
        }
    }

    /// Start an exact closure traversal from an initialized command.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures
            r is Ok <==> self@.initialized(root),
            r matches Ok(cursor) ==> cursor.collections() && cursor@.root == root
                && cursor@.traces(self@.graph(), self@.records[root].deps@)
                && (!self@.executed(root) ==> cursor@.traces(
                    self@.unexecuted_graph(), self@.records[root].deps@)),
    ))]
    pub fn closure_start(&self, root: CommandId) -> Result<ClosureCursor, GuardViolation> {
        let record = self.initialized(&root)?;
        Ok(ClosureCursor::start(root, &record.deps))
    }

    /// The dependencies of `command`, if its payload is here.
    ///
    /// A retired executed dependency is complete: nothing beyond it is still
    /// needed for ordering. Any executed command, not only one still in the
    /// tombstone window: a restart retires everything it executed at once,
    /// and a record still live after it can reach further back than the
    /// window (task-d05).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures answers(self@.graph(), *command, r),
    ))]
    fn deps_of(&self, command: &CommandId) -> Option<Vec<CommandId>> {
        match self.records.get(command) {
            Some(r) if r.payload.is_some() => Some(copied_deps(&r.deps)),
            Some(_) => None,
            None if self.history.contains(command) => Some(Vec::new()),
            None => None,
        }
    }

    /// Advance a traversal by at most `budget` visits; a placeholder or
    /// unknown dependency stops it as `DependencyUnknown`.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            cursor.collections(),
        ensures
            forall|deps: Seq<CommandId>| #[trigger] cursor@.traces(self@.graph(), deps)
                ==> closure_stepped(self@.graph(), deps, cursor@.root, r),
    ))]
    pub fn closure_step(
        &self,
        cursor: ClosureCursor,
        budget: usize,
    ) -> Result<ClosureProgress, GuardViolation> {
        let deps_of = specified!((r => ensures answers(self@.graph(), *c, r))
            |c: &CommandId| -> Option<Vec<CommandId>> { self.deps_of(c) });
        match cursor.step(budget, deps_of) {
            Ok(progress) => Ok(progress),
            Err(dep) => Err(GuardViolation::DependencyUnknown { dep }),
        }
    }

    /// Advance a traversal that stops at executed commands: an executed
    /// dependency is a member, and nothing beyond it is visited.
    ///
    /// This is the closure an execution still needs evidence for. Every
    /// predecessor of an executed command was established when it
    /// executed, so walking through it again proves nothing new, and the
    /// full walk (`closure_step`) visits every executed record the table
    /// still holds, up to its capacity, on every execution (task-d53). A
    /// placeholder or unknown dependency stops it as `DependencyUnknown`,
    /// as there.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            cursor.collections(),
        ensures
            forall|deps: Seq<CommandId>| #[trigger] cursor@.traces(self@.unexecuted_graph(), deps)
                ==> closure_stepped(self@.unexecuted_graph(), deps, cursor@.root, r),
    ))]
    pub fn unexecuted_closure_step(
        &self,
        cursor: ClosureCursor,
        budget: usize,
    ) -> Result<ClosureProgress, GuardViolation> {
        let deps_of = specified!((r => ensures answers(self@.unexecuted_graph(), *c, r))
        |c: &CommandId| -> Option<Vec<CommandId>> {
            match self.phase_of(c) {
                Some(Phase::Executed) => Some(Vec::new()),
                _ => self.deps_of(c),
            }
        });
        match cursor.step(budget, deps_of) {
            Ok(progress) => Ok(progress),
            Err(dep) => Err(GuardViolation::DependencyUnknown { dep }),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures
            r == if self@.initialized(*command) {
                Ok::<_, GuardViolation>(&self@.records[*command])
            } else {
                Err(GuardViolation::DependencyUnknown { dep: *command })
            },
    ))]
    fn initialized(&self, command: &CommandId) -> Result<&CommandRecord, GuardViolation> {
        match self.records.get(command) {
            Some(r) if r.payload.is_some() => Ok(r),
            _ => Err(GuardViolation::DependencyUnknown { dep: *command }),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).records.inv(),
        ensures
            final(self).records.inv(),
            *final(self) == (CommandTable { records: final(self).records, ..*old(self) }),
            match r {
                Ok(record) => old(self)@.initialized(*command)
                    && *record == old(self)@.records[*command]
                    && final(self)@.records == old(self)@.records.insert(*command, *final(record)),
                Err(error) => !old(self)@.initialized(*command)
                    && error == GuardViolation::DependencyUnknown { dep: *command }
                    && *final(self) == *old(self),
            },
    ))]
    fn initialized_mut(
        &mut self,
        command: &CommandId,
    ) -> Result<&mut CommandRecord, GuardViolation> {
        if !self.is_initialized(command) {
            return Err(GuardViolation::DependencyUnknown { dep: *command });
        }
        match self.records.get_mut(command) {
            Some(record) => Ok(record),
            None => Err(GuardViolation::DependencyUnknown { dep: *command }),
        }
    }

    /// Whether this table holds `command`'s payload, not merely its
    /// identity.
    ///
    /// The difference matters wherever a record is about to be changed.
    /// A placeholder says "a command with this identity exists and I
    /// have been told about it"; only an initialized record has the
    /// dependencies, the keys and the admission that make it a command
    /// this replica can accept an order for or execute.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures r == self@.initialized(*command),
    ))]
    pub fn is_initialized(&self, command: &CommandId) -> bool {
        match self.records.get(command) {
            Some(r) => r.payload.is_some(),
            None => false,
        }
    }

    /// Number of records (placeholders included).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures r == self@.records.len(),
    ))]
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// Whether the table is empty.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.held(),
        ensures r == (self@.records.len() == 0),
    ))]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    //! The ready set (task-d107): what the next command's choice looks at,
    //! counted rather than timed, with N records blocked and one ready.

    use alloc::vec;

    use coord_types::ids::ExecutionPosition;

    use super::*;
    use crate::learner::Learner;

    /// task-d128 (#403 review): the table's slab against the ordered
    /// map it replaced, over random inserts and removals. After every
    /// step its records and their order agree, every record is reached
    /// through the index, and no slot is a hole.
    #[test]
    fn the_command_slab_answers_as_the_map_did_and_stays_dense() {
        use alloc::collections::BTreeMap;
        let placeholder = |seq: u64| CommandRecord {
            phase: Phase::Start,
            deps: Vec::new(),
            keys: Vec::new(),
            payload: None,
            paths: Vec::new(),
            synced_seq: Some(seq),
            path: crate::graph::empty_path(),
        };
        let mut slab = CommandSlab::new();
        let mut map: BTreeMap<CommandId, CommandRecord> = BTreeMap::new();
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for step in 0..20_000u64 {
            let c = id((next() % 64) as u32);
            match next() % 4 {
                0 => {
                    let r = placeholder(step);
                    slab.insert(c, r.clone());
                    map.insert(c, r);
                }
                1 => {
                    if !slab.contains_key(&c) {
                        slab.insert(c, placeholder(step));
                    }
                    slab.get_mut(&c).unwrap().synced_seq = Some(step + 1);
                    map.entry(c).or_insert_with(|| placeholder(step)).synced_seq = Some(step + 1);
                }
                _ => assert_eq!(slab.remove(&c), map.remove(&c), "step {step}"),
            }
            assert!(
                slab.iter().map(|(c, r)| (*c, r.clone())).eq(map.clone()),
                "step {step}"
            );
            assert_eq!((slab.len(), slab.index.len()), (map.len(), map.len()));
            for (at, (c, _)) in slab.slots.iter().enumerate() {
                assert_eq!(slab.index.get(c), Some(&(at as u32)), "step {step}");
            }
        }
    }

    fn id(n: u32) -> CommandId {
        let mut bytes = [0u8; 32];
        bytes[..4].copy_from_slice(&n.to_be_bytes());
        bytes[31] = 1;
        CommandId(Digest32(bytes))
    }

    fn record(phase: Phase, deps: Vec<CommandId>, payload: bool) -> CommandRecord {
        CommandRecord {
            phase,
            deps,
            keys: Vec::new(),
            payload: payload.then_some(Digest32([7; 32])),
            paths: Vec::new(),
            synced_seq: None,
            path: crate::graph::empty_path(),
        }
    }

    /// `blocked` records at COMMIT behind a root no row names, and one
    /// with nothing to wait on, which is returned with them.
    /// `in_flight` records at ACCEPT, undecided, beside
    /// [`blocked_behind_a_root`]'s `decided` (#236 review): what a
    /// follower at full load holds, most of it not yet committed.
    pub(crate) fn in_flight_beside_decided(
        in_flight: u32,
        decided: u32,
    ) -> Vec<(CommandId, CommandRecord)> {
        let (mut rows, _) = blocked_behind_a_root(decided - 1);
        let base = decided + 1;
        rows.extend(
            (base..base + in_flight).map(|n| (id(n), record(Phase::Accept, Vec::new(), true))),
        );
        rows
    }

    pub(crate) fn blocked_behind_a_root(
        blocked: u32,
    ) -> (Vec<(CommandId, CommandRecord)>, CommandId) {
        let root = id(0);
        let ready = id(1);
        let rows = (2..2 + blocked)
            .map(|n| (id(n), record(Phase::Commit, vec![root], true)))
            .chain([(ready, record(Phase::Commit, Vec::new(), true))])
            .collect();
        (rows, ready)
    }

    fn next(table: &CommandTable) -> Option<CommandId> {
        Learner::new(ExecutionPosition::ZERO).next_executable(table, |_| None)
    }

    /// N records restored at COMMIT behind a root this table has no record
    /// of, and one with nothing to wait on: a call looks at that one only,
    /// whatever N is. The full walk it replaced looked at N + 1.
    #[test]
    fn a_call_examines_the_ready_record_only_however_many_are_blocked() {
        for blocked in [10u32, 1_000, 5_000] {
            let (rows, ready) = blocked_behind_a_root(blocked);
            let table = CommandTable::restore(None, rows);
            table.take_examined();
            assert_eq!(next(&table), Some(ready));
            assert_eq!(table.take_examined(), 1, "{blocked} blocked");
            assert_eq!(table.unexecuted_records(), blocked as usize + 1);
        }
    }

    /// A placeholder restored as executed is history, not a placeholder:
    /// the execution row says the command ran here, whatever left a Sync
    /// row naming it and no row of its own (#303).
    #[test]
    fn a_placeholder_restored_as_executed_is_history() {
        let mut table = CommandTable::restore(Some(64), Vec::new());
        table.expect(id(3)).unwrap();
        // A placeholder has no phase to answer: it has bound nothing.
        assert_eq!(table.phase_of(&id(3)), None);
        assert!(table.record(&id(3)).is_some());
        table.restore_executed(&id(3));
        assert_eq!(table.phase_of(&id(3)), Some(Phase::Executed));
        assert!(table.record(&id(3)).is_none(), "the placeholder stayed");
        assert_eq!(table.undecided().count(), 0);
    }

    /// task-d139: so is a placeholder a row left past START. Kept as it
    /// was, it hid the execution: the command had no phase, and what
    /// depends on it was refused at commit and never became ready.
    #[test]
    fn a_placeholder_past_start_restored_as_executed_is_history() {
        for phase in [Phase::PreAccept, Phase::Accept, Phase::Commit] {
            let a = id(1);
            let b = id(2);
            let mut table = CommandTable::restore(
                Some(64),
                [
                    (a, record(phase, Vec::new(), false)),
                    (b, record(Phase::Accept, vec![a], true)),
                ],
            );
            assert_eq!(table.phase_of(&a), None);
            table.restore_executed(&a);
            assert_eq!(table.phase_of(&a), Some(Phase::Executed), "{phase:?}");
            assert!(table.record(&a).is_none(), "the placeholder stayed");
            assert_eq!(table.in_accept(), vec![b]);
            table.commit(b).unwrap();
            assert_eq!(next(&table), Some(b));
        }
    }

    /// task-d139: a payload that reaches a placeholder a row left at
    /// ACCEPT starts it at PRE-ACCEPT, so it is no longer among the
    /// commands at ACCEPT.
    #[test]
    fn a_payload_reaching_a_restored_accept_starts_it_again() {
        let a = id(1);
        let mut table =
            CommandTable::restore(None, [(a, record(Phase::Accept, Vec::new(), false))]);
        table
            .initialize_beyond_capacity(a, Digest32([1; 32]), Vec::new())
            .unwrap();
        assert_eq!(table.phase_of(&a), Some(Phase::PreAccept));
        assert_eq!(table.in_accept(), Vec::new());
        table.accept(a, Vec::new()).unwrap();
        assert_eq!(table.in_accept(), vec![a]);
    }

    /// #443 review: an executed row has no place in the order of the
    /// executions until its identity is restored as executed, as
    /// `Follower::restore_execution` does. Only with one does the window
    /// wait for what is durable.
    #[test]
    fn a_restored_execution_is_kept_until_later_ones_are_durable_once_replayed() {
        let (a, b, c) = (id(1), id(2), id(3));
        let run = |table: &mut CommandTable, c: CommandId| {
            table.initialize(c, Digest32([7; 32]), Vec::new()).unwrap();
            table.accept(c, Vec::new()).unwrap();
            table.commit(c).unwrap();
            table.execute(c).unwrap();
            table.retire(&c).unwrap();
        };
        for replayed in [true, false] {
            let mut table =
                CommandTable::restore(Some(1), [(a, record(Phase::Executed, Vec::new(), true))]);
            if replayed {
                table.restore_executed(&a);
            }
            table.track_execution_durability();
            table.retire(&a).unwrap();
            assert!(!table.forgotten(&a), "the last one retired");
            // `b` takes the window of one, and is not durable yet.
            run(&mut table, b);
            table.executions_durable_except(1);
            assert_eq!(table.forgotten(&a), !replayed);
            table.executions_durable_except(0);
            assert!(table.forgotten(&a));
            run(&mut table, c);
            assert!(!table.forgotten(&b), "`c` is not durable yet");
        }
    }

    /// #443 review: the tombstones are the public set type, which a caller
    /// may name and iterate.
    #[test]
    fn the_tombstones_are_a_set_a_caller_can_name() {
        let mut table = CommandTable::new();
        table.restore_executed(&id(1));
        let none: &DigestSet<CommandId> = table.tombstones();
        assert!(none.is_empty(), "history without a tombstone");
        let mut table =
            CommandTable::restore(None, [(id(1), record(Phase::Executed, Vec::new(), true))]);
        table.retire(&id(1)).unwrap();
        for c in table.tombstones() {
            assert_eq!(*c, id(1));
        }
        assert_eq!(table.tombstones().len(), 1);
    }

    /// The oldest unexecuted record is the first in its owner's order,
    /// and what holds it is named: a dependency this table has no record
    /// of, then, once that is restored executed, nothing in the table.
    #[test]
    fn the_oldest_unexecuted_record_names_what_it_waits_on() {
        let (rows, ready) = blocked_behind_a_root(3);
        let mut table = CommandTable::restore(Some(64), rows);
        // The owner's order puts the blocked records first, `ready` last.
        let order = |c: &CommandId| (2..5).position(|n| id(n) == *c).map(|p| p as u64);
        let waits = table.waits(order);
        assert_eq!(
            (waits.records, waits.capacity, waits.unexecuted, waits.ready),
            (4, Some(64), 4, 1)
        );
        assert_eq!(waits.oldest, Some((id(2), TableWait::Dependency(None))));
        table.restore_executed(&id(0));
        let waits = table.waits(order);
        assert_eq!(
            (waits.ready, waits.oldest),
            (4, Some((id(2), TableWait::Ready)))
        );
        for n in 2..5 {
            table.execute(id(n)).unwrap();
        }
        // Unordered, the one left is still found.
        assert_eq!(table.waits(order).oldest, Some((ready, TableWait::Ready)));
        table.execute(ready).unwrap();
        let waits = table.waits(order);
        assert_eq!((waits.unexecuted, waits.oldest), (0, None));
    }

    /// A record not committed waits at its phase, and a placeholder on
    /// its payload; a committed record behind one waits at that phase.
    #[test]
    fn the_oldest_waits_on_its_payload_its_commit_or_a_dependency_held_here() {
        let mut table = CommandTable::new();
        let key = || vec![b"k".to_vec()];
        let (a, b, c) = (id(1), id(2), id(3));
        table.initialize(a, Digest32([1; 32]), key()).unwrap();
        table.initialize(b, Digest32([2; 32]), key()).unwrap();
        table.expect(c).unwrap();
        let first = |first: CommandId| move |x: &CommandId| (*x == first).then_some(0);
        assert_eq!(
            table.waits(first(a)).oldest,
            Some((a, TableWait::Uncommitted(Phase::PreAccept)))
        );
        assert_eq!(table.waits(first(c)).oldest, Some((c, TableWait::Payload)));
        table.accept(a, Vec::new()).unwrap();
        table.accept(b, vec![a]).unwrap();
        table.commit(a).unwrap();
        table.commit(b).unwrap();
        assert_eq!(
            table.waits(first(b)).oldest,
            Some((b, TableWait::Dependency(Some(Phase::Commit))))
        );
    }

    /// A blocked record is looked at again when the one dependency it
    /// waits on executes, and not before: executing the ready record wakes
    /// nothing, and the root, restored executed, makes every waiter ready.
    #[test]
    fn the_dependency_a_record_waits_on_wakes_it() {
        let root = id(0);
        let ready = id(1);
        let rows = (2..12)
            .map(|n| (id(n), record(Phase::Commit, vec![ready, root], true)))
            .chain([(ready, record(Phase::Commit, Vec::new(), true))]);
        let mut table = CommandTable::restore(None, rows);
        assert_eq!(next(&table), Some(ready));
        table.execute(ready).unwrap();
        table.take_examined();
        // Each waiter moved on to its next dependency not executed, the
        // root, which no record here names yet.
        assert_eq!(next(&table), None);
        assert_eq!(table.take_examined(), 0);
        assert_eq!(table.waiting.get(&root).map(Vec::len), Some(10));
        table.restore_executed(&root);
        assert_eq!(table.ready().count(), 10);
        assert_eq!(table.waiting.len(), 0);
        assert_eq!(next(&table), Some(id(2)));
    }

    /// A record committed with every dependency executed is ready at its
    /// commit; one committed behind a dependency is ready once that
    /// executes.
    #[test]
    fn a_commit_is_ready_with_its_dependencies_executed() {
        let mut table = CommandTable::new();
        let key = || vec![b"k".to_vec()];
        let a = id(1);
        let b = id(2);
        table.initialize(a, Digest32([1; 32]), key()).unwrap();
        let deps = table.initialize(b, Digest32([2; 32]), key()).unwrap().deps;
        assert_eq!(deps, vec![a]);
        table.accept(a, Vec::new()).unwrap();
        table.accept(b, vec![a]).unwrap();
        table.commit(a).unwrap();
        table.commit(b).unwrap();
        assert_eq!(next(&table), Some(a));
        assert_eq!(table.unexecuted_records(), 2);
        table.execute(a).unwrap();
        assert_eq!(next(&table), Some(b));
        table.execute(b).unwrap();
        assert_eq!(next(&table), None);
        assert!(!table.holds_unexecuted());
        // Retired, the records leave no waiter or ready entry behind.
        assert_eq!(table.reclaim(), 2);
        assert_eq!((table.ready.len(), table.waiting.len()), (0, 0));
    }

    /// A record restored at COMMIT without its payload is not ready, and
    /// its payload starts it again at PRE-ACCEPT: it is ready only once
    /// committed again.
    #[test]
    fn a_payload_reaching_a_restored_commit_starts_it_again() {
        let a = id(1);
        let mut table =
            CommandTable::restore(None, [(a, record(Phase::Commit, Vec::new(), false))]);
        assert_eq!(next(&table), None);
        assert!(!table.holds_unexecuted());
        table
            .initialize_beyond_capacity(a, Digest32([1; 32]), Vec::new())
            .unwrap();
        assert_eq!(table.phase_of(&a), Some(Phase::PreAccept));
        assert_eq!(next(&table), None);
        assert!(table.holds_unexecuted());
        table.accept(a, Vec::new()).unwrap();
        table.commit(a).unwrap();
        assert_eq!(next(&table), Some(a));
    }

    /// The unexecuted count follows a released record and a record
    /// restored executed.
    #[test]
    fn the_unexecuted_count_follows_release_and_restored_execution() {
        let mut table = CommandTable::new();
        let a = id(1);
        let b = id(2);
        table.initialize(a, Digest32([1; 32]), Vec::new()).unwrap();
        table.initialize(b, Digest32([2; 32]), Vec::new()).unwrap();
        table.expect(id(3)).unwrap();
        assert_eq!(table.unexecuted_records(), 2);
        assert!(table.release(&a));
        assert_eq!(table.unexecuted_records(), 1);
        table.restore_executed(&b);
        assert_eq!(table.unexecuted_records(), 0);
    }
}
