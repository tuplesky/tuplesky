//! Dependency paths and closure traversal (task-21; design Sections
//! 4.1-4.3, 4.7, 18.2; prototype `swift/dpath.go` `HashLog`).
//!
//! A per-key path log is a hash chain over the commands that touched the
//! key in the order this replica processed them, anchored at the prefix
//! the leader has ordered (`sync`). Its head is the dependency-path
//! evidence a fast acknowledgement carries: two replicas with equal heads
//! saw the same ordered prefix, which is strictly stronger than equal
//! direct dependency sets. Nothing is compressed: the head is recomputed
//! over the whole pending suffix after every synchronization.
//!
//! Closure traversal is exact (every transitive dependency of an
//! initialized command) and incremental: a cursor advances by a bounded
//! number of visits per step so a turn never spends unbounded work, and a
//! placeholder or unknown dependency stops it with the identity that is
//! missing.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::{Digest32, HashDomain};
use coord_types::ids::Ballot;
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use laws;

} // verus!
/// Chain one command onto a path digest.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == link(*previous, *command)))]
pub fn chain(previous: &Digest32, command: &CommandId) -> Digest32 {
    let parts: [&[u8]; 2] = [&previous.0, command.as_bytes()];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(parts@.map_values(|part: &[u8]| part@) =~= link_parts(*previous, *command));
    }
    HashDomain::DependencyPath.digest(&parts)
}

/// The digest of an empty path.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == Root::Empty.digest()))]
pub fn empty_path() -> Digest32 {
    let parts: [&[u8]; 0] = [];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(parts@.map_values(|part: &[u8]| part@) =~= Root::Empty.parts());
    }
    HashDomain::DependencyPath.digest(&parts)
}

/// The path evidence of a record a Sync demoted (task-d11): no path at
/// all. A demoted record was pre-accepted in an earlier ballot, and the
/// path it had then is no evidence about the synchronized one, whose label
/// its report carries. Recovery counts no record with this path as a
/// fast-path candidate. No acknowledgement carries it: a follower's fast
/// acknowledgement carries the path it computed at initialization, a
/// combination of at least one key, and a single-part digest is none of
/// those (every part is length-prefixed).
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == Root::Demoted.digest()))]
pub fn demoted_path() -> Digest32 {
    let parts: [&[u8]; 1] = [b"demoted"];
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_byteslit(b"demoted");
        assert(parts[0]@ =~= demoted_part());
        assert(parts@.map_values(|part: &[u8]| part@) =~= Root::Demoted.parts());
    }
    HashDomain::DependencyPath.digest(&parts)
}

/// The head of a log re-anchored after `tails` ([`PathLog::anchored`]): a
/// digest no [`chain`] link or follower log reaches except by synchronizing
/// to a path chained from it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures r == Root::Anchored(in_order(tails@.to_set())).digest(),
))]
pub fn anchored_path(tails: &[CommandId]) -> Digest32 {
    let mut sorted: BTreeSet<&CommandId> = BTreeSet::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == tails@,
            btree_set_inv(&sorted),
            forall|c: &CommandId| #[trigger] sorted@.contains(c)
                <==> tails@.take(iter.index()).to_set().contains(*c),
    ))]
    for tail in tails {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_next(tails@, iter.index());
            assert(tails@[iter.index()] == *tail);
        }
        sorted.insert(tail);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tails@.take(tails@.len() as int) =~= tails@);
    }
    let listed = sorted.iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_listed(listed.remaining(), tails@.to_set());
    }
    let mut parts: Vec<&[u8]> = Vec::new();
    parts.push(b"anchored");
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_byteslit(b"anchored");
        assert(parts@[0]@ =~= anchored_part());
        assert(parts@.map_values(|part: &[u8]| part@)
            =~= Root::Anchored(in_order(tails@.to_set()).take(0)).parts());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref().unref() == in_order(tails@.to_set()),
            parts@.map_values(|part: &[u8]| part@)
                == Root::Anchored(in_order(tails@.to_set()).take(iter.index())).parts(),
    ))]
    for tail in listed {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_push(in_order(tails@.to_set()), iter.index());
            assert(iter.seq().unref().unref()[iter.index()] == **tail);
            let read = in_order(tails@.to_set()).take(iter.index());
            assert(Root::Anchored(read.push(**tail)).parts() =~= Root::Anchored(read).parts().push(bytes_of(**tail)));
            let before = parts@;
        }
        parts.push(tail.as_bytes());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(parts@.map_values(|part: &[u8]| part@)
                =~= Root::Anchored(in_order(tails@.to_set()).take(iter.index() + 1)).parts());
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = in_order(tails@.to_set());
        assert(all.take(all.len() as int) =~= all);
    }
    HashDomain::DependencyPath.digest(&parts)
}

/// Where a synchronization put a path log (task-d68): the ballot whose
/// leader numbered the command, and that number.
///
/// Numbers are compared within one ballot only. A proposal enters a log
/// only in the ballot its replica holds, a later activation than any
/// position the log took before, so a proposal of a different ballot is
/// above. That needs no order on ballots, which is partial across epochs.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    /// The ballot whose leader numbered the command.
    pub ballot: Ballot,
    /// Its number in that ballot.
    pub seq: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Position {
    /// Whether this position is above `other`: of another ballot, or
    /// numbered higher in the same one.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == above(*self, *other)))]
    pub fn is_above(&self, other: &Position) -> bool {
        self.ballot != other.ballot || self.seq > other.seq
    }
}

/// One key's conflict log (prototype `HashLog`; task-d34, amended by
/// task-d67 and task-d68).
///
/// Every command on the chain the head digests holds, at this replica,
/// the order a leader that ordered the chain gave it. A command leaves
/// the pending suffix at its synchronization, at a release, or by being
/// set aside: its record stays, and only the head stops digesting it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq, Serialize, Deserialize))]
#[derive(Clone, Debug)]
pub struct PathLog {
    /// Position of the synchronization the prefix digest is through.
    position: Option<Position>,
    /// Path digest through the synchronized prefix.
    synced_hash: Digest32,
    /// Commands after the synchronized prefix, in local order, each
    /// pre-accepted with the one before it as its dependency on the key.
    pending: Vec<CommandId>,
    /// Digest of the whole log.
    head: Digest32,
    /// Leader synchronizations of commands not appended here yet, held
    /// for the append.
    early: BTreeMap<CommandId, (Option<Position>, Digest32)>,
    /// Commands whose synchronization was applied, until the command table
    /// retires them: a duplicate or reordered copy of an applied
    /// synchronization is recognized instead of being taken for evidence
    /// about a command not appended yet.
    applied: BTreeSet<CommandId>,
    /// Commands set aside and not since synchronized, retired or
    /// released: pre-acceptances the leader has not ordered where this
    /// replica's log put them (task-d67). For the counts only; nothing
    /// in the log reads it.
    #[cfg_attr(not(verus_keep_ghost), serde(default))]
    set_aside: BTreeSet<CommandId>,
}

impl Default for PathLog {
    fn default() -> Self {
        PathLog::new()
    }
}

/// Where `command` is first in `commands`.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        match r {
            Some(i) => i < commands@.len() && i < usize::MAX && i == first_at(commands@, *command),
            None => !commands@.contains(*command),
        },
        r is Some ==> commands@.contains(*command),
))]
fn place_of(commands: &[CommandId], command: &CommandId) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= commands.len(),
            forall|j: int| 0 <= j < i ==> commands@[j] != *command,
        decreases
            commands.len() - i,
    ))]
    while i < commands.len() {
        if commands[i] == *command {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_first_at(commands@, *command, i as int);
            }
            return Some(i);
        }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PathLog {
    /// An empty log.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Log::resumed(Root::Empty.digest()),
    ))]
    pub fn new() -> Self {
        PathLog::resumed(empty_path())
    }

    /// A log resumed at a synchronized digest with no pending suffix (used
    /// when rebuilding from durable records). Its position is below every
    /// synchronization's.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Log::resumed(digest),
    ))]
    pub fn resumed(digest: Digest32) -> Self {
        PathLog {
            position: None,
            synced_hash: digest,
            pending: Vec::new(),
            head: digest,
            early: BTreeMap::new(),
            applied: BTreeSet::new(),
            set_aside: BTreeSet::new(),
        }
    }

    /// A log whose next command follows `tails` (task-d34, F7): a new
    /// leader anchors its first fresh proposal after the recovered order's
    /// tails, which its own appends need not have passed through, so its
    /// head digests them rather than those appends. Its paths from here
    /// are chained from [`anchored_path`], which a follower's log equals
    /// only once it synchronized to one of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.inv(),
            r@ == Log::resumed(Root::Anchored(in_order(tails@.to_set())).digest()),
    ))]
    pub fn anchored(tails: &[CommandId]) -> Self {
        PathLog::resumed(anchored_path(tails))
    }

    /// Digest of the whole log: the path evidence for the next command.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires self.inv(),
        ensures r == self@.head(),
    ))]
    pub const fn head(&self) -> Digest32 {
        self.head
    }

    /// Commands after the synchronized prefix, in local order.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.pending))]
    pub fn pending(&self) -> &[CommandId] {
        &self.pending
    }

    /// Position of the synchronization the prefix is through.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.position))]
    pub const fn position(&self) -> Option<Position> {
        self.position
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).collections(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@,
    ))]
    fn recompute(&mut self) {
        let mut head = self.synced_hash;
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.pending@,
                head == path(self.synced_hash, self.pending@.take(iter.index())),
                iter.index() == iter.seq().len() ==> head == path(self.synced_hash, self.pending@),
        ))]
        for c in &self.pending {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_push(self.pending@, iter.index());
                lemma_path_push(self.synced_hash, self.pending@.take(iter.index()), *c);
                assert(self.pending@[iter.index()] == *c);
            }
            head = chain(&head, c);
        }
        self.head = head;
    }

    /// Take `commands` out of the suffix, keeping their records.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).collections(),
        ensures
            final(self).collections(),
            final(self)@ == (Log {
                set_aside: old(self)@.set_aside.union(commands@.to_set()),
                ..old(self)@
            }),
    ))]
    fn set_aside(&mut self, commands: Vec<CommandId>) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.set_aside@.union(commands@.take(0).to_set()) =~= self.set_aside@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == commands@,
                self.collections(),
                self.set_aside@ == old(self).set_aside@.union(commands@.take(iter.index()).to_set()),
                self@ == (Log { set_aside: self.set_aside@, ..old(self)@ }),
        ))]
        for command in commands {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_next(commands@, iter.index());
            }
            self.set_aside.insert(command);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.set_aside@
                    =~= old(self).set_aside@.union(commands@.take(iter.index() + 1).to_set()));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(commands@.take(commands@.len() as int) =~= commands@);
        }
    }

    /// Append a command in local order and return the path digest through
    /// it. A synchronization of it held for the append is applied instead,
    /// and the command does not enter the suffix: every command appended
    /// before it, before or after the synchronization arrived, was
    /// pre-accepted without it (prototype `Append` with `pendingUpd`).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.appended(command),
            r == old(self)@.path_through(command),
    ))]
    pub fn append(&mut self, command: CommandId) -> Digest32 {
        if let Some((position, hash)) = self.early.remove(&command) {
            self.apply(command, position, hash);
            return hash;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.early@ =~= old(self).early@);
            lemma_path_push(self.synced_hash, self.pending@, command);
        }
        self.pending.push(command);
        self.head = chain(&self.head, &command);
        self.head
    }

    /// A command installed already decided (catch-up), which does not
    /// enter the suffix (task-d67): a synchronization held for it is
    /// applied, and the path through it is the log's head after.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.installed(command),
            r == final(self)@.head(),
    ))]
    pub fn install(&mut self, command: CommandId) -> Digest32 {
        if let Some((position, hash)) = self.early.remove(&command) {
            self.apply(command, position, hash);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(!old(self).early@.contains_key(command) ==> self.early@ =~= old(self).early@);
        }
        self.head
    }

    /// A leader ordered `command`, not appended here yet, with path digest
    /// `hash` through it: held for its append ([`PathLog::append`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.holding(command, position, hash),
    ))]
    pub fn hold(&mut self, command: CommandId, position: Option<Position>, hash: Digest32) {
        if self.applied.contains(&command) || self.early.contains_key(&command) {
            return;
        }
        self.early.insert(command, (position, hash));
    }

    /// A leader ordered `command`, initialized here, with path digest
    /// `hash` through it, at `position` when it is a proposal of this
    /// replica's ballot and at none when it is a Sync's entry (task-d67,
    /// task-d68). A duplicate changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.synchronized(command, position, hash),
    ))]
    pub fn sync(&mut self, command: CommandId, position: Option<Position>, hash: Digest32) {
        if self.applied.contains(&command) {
            return;
        }
        self.early.remove(&command);
        self.apply(command, position, hash);
    }

    /// Every suffix command pre-accepted before `command` is set aside,
    /// and the whole suffix when it is not in it (set aside, installed
    /// decided, or appended only now): this replica adopts a leader's
    /// proposals on a key in that leader's order, so a command still
    /// pending before it was not ordered before it. A position above the
    /// log's becomes the log's with `hash`, and the suffix after the
    /// command chains through it. Otherwise the rest of the suffix, which
    /// chained through it, is set aside too.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).collections(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.ordered(command, position, hash),
    ))]
    fn apply(&mut self, command: CommandId, position: Option<Position>, hash: Digest32) {
        self.applied.insert(command);
        self.set_aside.remove(&command);
        let mut pending = Vec::new();
        core::mem::swap(&mut pending, &mut self.pending);
        let after = match place_of(&pending, &command) {
            Some(i) => {
                let after = pending.split_off(i + 1);
                pending.pop();
                after
            }
            None => Vec::new(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(after@ =~= after_in(old(self).pending@, command));
            assert(pending@ =~= before_in(old(self).pending@, command));
        }
        self.set_aside(pending);
        let moves = match (&position, &self.position) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(new), Some(held)) => new.is_above(held),
        };
        if moves {
            self.position = position;
            self.synced_hash = hash;
            self.pending = after;
        } else {
            self.set_aside(after);
        }
        self.recompute();
    }

    /// Forget a retired command: its applied synchronization. One still
    /// pending is set aside, with every later suffix command: the chain is
    /// linear.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.forgetting(*command),
    ))]
    pub fn forget(&mut self, command: &CommandId) {
        self.applied.remove(command);
        self.early.remove(command);
        self.set_aside.remove(command);
        if let Some(i) = place_of(&self.pending, command) {
            let later = self.pending.split_off(i + 1);
            self.pending.pop();
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(later@ =~= after_in(old(self).pending@, *command));
                assert(self.pending@ =~= before_in(old(self).pending@, *command));
            }
            self.set_aside(later);
            self.recompute();
        }
    }

    /// Commands set aside and not since synchronized, retired or released
    /// (task-d67).
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.set_aside))]
    pub fn set_aside_commands(&self) -> &BTreeSet<CommandId> {
        &self.set_aside
    }

    /// Take a released command out of the log (task-d24): it leaves the
    /// pending suffix, and the head is recomputed without it, so the next
    /// command's path is the one a replica that never held it computes.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self)@ == old(self)@.releasing(*command),
    ))]
    pub fn remove(&mut self, command: &CommandId) {
        let mut kept = Vec::with_capacity(self.pending.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == self.pending@,
                self.collections(),
                *self == *old(self),
                kept@ == without(self.pending@.take(iter.index()), *command),
                iter.index() == iter.seq().len() ==> kept@ == without(self.pending@, *command),
        ))]
        for c in &self.pending {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_take_push(self.pending@, iter.index());
                assert(self.pending@[iter.index()] == *c);
                lemma_without_push(self.pending@.take(iter.index()), *c, *command);
            }
            if c != command {
                kept.push(*c);
            }
        }
        self.pending = kept;
        self.applied.remove(command);
        self.early.remove(command);
        self.set_aside.remove(command);
        self.recompute();
    }

    /// Commands whose synchronization is applied and not yet forgotten.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.applied))]
    pub fn applied(&self) -> &BTreeSet<CommandId> {
        &self.applied
    }
}

/// Combine per-key path digests into one evidence digest, independent of
/// the order keys are listed in.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures combines(paths@, r)))]
pub fn combined_path(paths: &[(Vec<u8>, Digest32)]) -> Digest32 {
    let sorted = by_key(paths);
    let mut parts: Vec<&[u8]> = Vec::with_capacity(sorted.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == sorted@,
            parts@.map_values(|part: &[u8]| part@)
                == combined_parts(sorted@.unref().take(iter.index())),
    ))]
    for path in &sorted {
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_take_push(sorted@.unref(), iter.index());
            assert(sorted@[iter.index()] == *path);
            let read = sorted@.unref().take(iter.index());
            assert(read.push(**path).drop_last() =~= read);
        }
        parts.push(path.0.as_slice());
        parts.push(&path.1.0);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(parts@.map_values(|part: &[u8]| part@)
                =~= combined_parts(sorted@.unref().take(iter.index() + 1)));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(sorted@.unref().take(sorted@.len() as int) =~= sorted@.unref());
    }
    HashDomain::DependencyPath.digest(&parts)
}

/// `paths` in the order of their keys.
#[cfg_attr(verus_keep_ghost, verus::trusted, verifier::external_body, verus_spec(r =>
    ensures crate::trusted::listed_by_key(paths@, r@.unref()),
))]
fn by_key<D>(paths: &[(Vec<u8>, D)]) -> Vec<&(Vec<u8>, D)> {
    let mut sorted: Vec<&(Vec<u8>, D)> = paths.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    sorted
}

/// An in-progress closure traversal.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq))]
#[derive(Clone, Debug)]
pub struct ClosureCursor {
    root: CommandId,
    frontier: Vec<CommandId>,
    visited: BTreeSet<CommandId>,
    visits: usize,
    /// The dependency list being expanded and how far it got, when a
    /// step ran out of budget in the middle of one.
    expanding: Option<(Vec<CommandId>, usize)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClosureCursor {
    /// Start a traversal at `root` with `deps` its direct dependencies.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r.collections(),
            r@.root == root,
            forall|graph: Graph|
                graph(root) is None || graph(root) == Some(deps@)
                    ==> #[trigger] r@.traces(graph, deps@),
    ))]
    pub fn start(root: CommandId, deps: &[CommandId]) -> Self {
        let mut visited = BTreeSet::new();
        visited.insert(root);
        let mut frontier = Vec::with_capacity(deps.len());
        frontier.extend_from_slice(deps);
        let cursor = ClosureCursor {
            root,
            frontier,
            visited,
            visits: 0,
            expanding: None,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(cursor.frontier@ =~= deps@);
            lemma_starts(cursor@, deps@);
        }
        cursor
    }

    /// Root.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self@.root))]
    pub const fn root(&self) -> CommandId {
        self.root
    }

    /// Commands still to visit.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r@ == self@.frontier))]
    pub fn frontier(&self) -> &[CommandId] {
        &self.frontier
    }

    /// Advance by at most `budget` units of work, where every frontier
    /// entry taken (visited or duplicate) and every dependency edge
    /// examined costs one unit, so a step's work is bounded whatever the
    /// size of a dependency list or of the frontier; an expansion cut off
    /// mid-list resumes where it stopped. `deps_of` returns the direct
    /// dependencies of an initialized command, or `None` for a placeholder
    /// or unknown identity, which stops the traversal.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.collections(),
            forall|c: &CommandId| #[trigger] deps_of.requires((c,)),
        ensures
            forall|graph: Graph, deps: Seq<CommandId>|
                #![trigger self@.traces(graph, deps)]
                reads(deps_of, graph) && self@.traces(graph, deps) ==> stepped(graph, deps, self@.root, r),
    ))]
    pub fn step(
        self,
        budget: usize,
        deps_of: impl Fn(&CommandId) -> Option<Vec<CommandId>>,
    ) -> Result<ClosureProgress, CommandId> {
        let mut cursor = self;
        let mut spent = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                spent <= budget,
                cursor.collections(),
                cursor.root == self.root,
                forall|c: &CommandId| #[trigger] deps_of.requires((c,)),
                forall|graph: Graph, deps: Seq<CommandId>|
                    #![trigger self@.traces(graph, deps)]
                    reads(deps_of, graph) && self@.traces(graph, deps) ==> cursor@.traces(graph, deps),
            decreases
                budget - spent, if cursor.expanding is Some { 1int } else { 0 },
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = cursor@;
            }
            if let Some((deps, index)) = &mut cursor.expanding {
                if *index < deps.len() {
                    if spent >= budget {
                        return Ok(ClosureProgress::Continue(cursor));
                    }
                    let d = deps[*index];
                    *index += 1;
                    spent += 1;
                    if !cursor.visited.contains(&d) {
                        cursor.frontier.push(d);
                    }
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(before.rest[0] == d);
                        assert(cursor@.rest =~= before.rest.skip(1));
                        lemma_edge(before, cursor@, d);
                        assert forall|graph: Graph, deps: Seq<CommandId>|
                            #![trigger self@.traces(graph, deps)]
                            reads(deps_of, graph) && self@.traces(graph, deps) implies cursor@.traces(graph, deps) by {
                            lemma_same_has(before, cursor@, graph, deps);
                        }
                    }
                    continue;
                }
                cursor.expanding = None;
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(cursor@.rest =~= before.rest);
                }
            }
            let Some(next) = cursor.frontier.last().copied() else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(before.rest =~= Seq::empty());
                    assert(cursor@ == before);
                    assert forall|graph: Graph, deps: Seq<CommandId>|
                        #![trigger self@.traces(graph, deps)]
                        reads(deps_of, graph) && self@.traces(graph, deps) implies exact(
                            graph,
                            deps,
                            before.root,
                            before.visited.remove(before.root),
                        ) by {
                        lemma_complete(before, graph, deps);
                    }
                }
                let mut members = cursor.visited;
                members.remove(&cursor.root);
                return Ok(ClosureProgress::Complete(Closure {
                    root: cursor.root,
                    members,
                    visits: cursor.visits,
                }));
            };
            if spent >= budget {
                return Ok(ClosureProgress::Continue(cursor));
            }
            cursor.frontier.pop();
            spent += 1;
            if !cursor.visited.insert(next) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(before.frontier =~= cursor@.frontier.push(next));
                    lemma_popped(before, cursor@, next);
                    assert forall|graph: Graph, deps: Seq<CommandId>|
                        #![trigger self@.traces(graph, deps)]
                        reads(deps_of, graph) && self@.traces(graph, deps) implies cursor@.traces(graph, deps) by {
                        lemma_same_has(before, cursor@, graph, deps);
                    }
                }
                continue;
            }
            let Some(deps) = deps_of(&next) else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(before.frontier.contains(next));
                    assert forall|graph: Graph, deps: Seq<CommandId>|
                        #![trigger self@.traces(graph, deps)]
                        reads(deps_of, graph) && self@.traces(graph, deps) implies graph(next) is None && reachable(graph, deps, next) by {
                        assert(before.has(next));
                    }
                }
                return Err(next);
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(cursor.visited.len() == cursor.visited@.len());
            }
            cursor.visits += 1;
            cursor.expanding = Some((deps, 0));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before.frontier =~= cursor@.frontier.push(next));
                assert(cursor@.rest =~= deps@);
                let found_list = deps;
                assert forall|graph: Graph, deps: Seq<CommandId>|
                    #![trigger self@.traces(graph, deps)]
                    reads(deps_of, graph) && self@.traces(graph, deps) implies cursor@.traces(graph, deps) by {
                    assert(deps_of.ensures((&next,), Some(found_list)));
                    lemma_visited(before, cursor@, next, graph, deps);
                }
            }
        }
    }
}

impl ClosureCursor {
    /// Units of work known to remain: frontier entries plus the rest of
    /// a dependency list being expanded (more may be discovered).
    pub fn remaining(&self) -> usize {
        self.frontier.len()
            + self
                .expanding
                .as_ref()
                .map_or(0, |(deps, index)| deps.len() - index)
    }
}

/// Result of one closure step.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq))]
#[derive(Clone, Debug)]
pub enum ClosureProgress {
    /// More work remains; continue from the cursor.
    Continue(ClosureCursor),
    /// The closure is complete.
    Complete(Closure),
}

/// The exact transitive dependency closure of a command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq))]
#[derive(Clone, Debug)]
pub struct Closure {
    /// Root.
    pub root: CommandId,
    /// Every transitive dependency (root excluded).
    pub members: BTreeSet<CommandId>,
    /// Commands visited (work spent).
    pub visits: usize,
}
