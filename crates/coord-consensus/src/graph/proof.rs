//! What a path digest says, and what a closure holds (task-d138; design
//! Sections 4.1 to 4.3).
//!
//! No digest is without collisions, so nothing here assumes one is. A theorem
//! that two equal digests are of the same path says that they are, or that an
//! input of the one and an input of the other differ and have one digest
//! ([`collides`]), and then BLAKE3 is what failed. That some two inputs
//! collide is true of any digest and would say nothing, so each theorem names
//! the inputs it means.
#![allow(missing_docs)]

pub use coord_types::laws::{lemma_take_next, lemma_take_push};
use vstd::laws_cmp::{
    obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_partial_cmp_spec_properties,
};
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv, increasing_seq};
use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
use crate::trusted::{distinct_keys, hash, listed_by_key, reordered};

coord_types::verus_serde!(Position);
coord_types::verus_eq!(Position);
coord_types::verus_serde!(PathLog);
coord_types::verus_partial_eq!(PathLog);
coord_types::verus_partial_eq!(ClosureCursor);
coord_types::verus_partial_eq!(Closure);
coord_types::verus_partial_eq!(ClosureProgress);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::replica_id::lemma_ordered,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::digest32::lemma_ordered,
}

broadcast use laws;

pub type Parts = Seq<Seq<u8>>;

/// Two inputs that differ have one digest.
pub open spec fn collides(a: Parts, b: Parts) -> bool {
    a != b && hash(HashDomain::DependencyPath, a) == hash(HashDomain::DependencyPath, b)
}

pub open spec fn bytes_of(command: CommandId) -> Seq<u8> {
    command.0.0@
}

pub proof fn lemma_bytes_of(a: CommandId, b: CommandId)
    requires
        bytes_of(a) == bytes_of(b),
    ensures
        a == b,
{
    assert(a.0.0 =~= b.0.0);
}

/// What one command's link digests.
pub open spec fn link_parts(previous: Digest32, command: CommandId) -> Parts {
    seq![previous.0@, bytes_of(command)]
}

pub open spec fn link(previous: Digest32, command: CommandId) -> Digest32 {
    hash(HashDomain::DependencyPath, link_parts(previous, command))
}

/// The digest of the path that goes through `commands` after `from`.
pub open spec fn path(from: Digest32, commands: Seq<CommandId>) -> Digest32
    decreases commands.len(),
{
    if commands.len() == 0 {
        from
    } else {
        link(path(from, commands.drop_last()), commands.last())
    }
}

/// Whether the digest of the path from `root` through `commands` digests
/// `parts` on the way: the root's, or one of the links'.
pub open spec fn digests(root: Root, commands: Seq<CommandId>, parts: Parts) -> bool
    decreases commands.len(),
{
    if commands.len() == 0 {
        parts == root.parts()
    } else {
        parts == link_parts(path(root.digest(), commands.drop_last()), commands.last()) || digests(
            root,
            commands.drop_last(),
            parts,
        )
    }
}

/// Two paths' digests hold a collision: an input of the first and an input of
/// the second differ and have one digest.
pub open spec fn paths_collide(
    a: Root,
    after_a: Seq<CommandId>,
    b: Root,
    after_b: Seq<CommandId>,
) -> bool {
    exists|x: Parts, y: Parts| #[trigger]
        collides(x, y) && digests(a, after_a, x) && digests(b, after_b, y)
}

/// Where a path may start.
pub enum Root {
    Empty,
    /// The evidence of a demoted record, which is of no path.
    Demoted,
    /// After the tails of a recovered order, in their order.
    Anchored(Seq<CommandId>),
}

pub open spec fn demoted_part() -> Seq<u8> {
    seq![100u8, 101u8, 109u8, 111u8, 116u8, 101u8, 100u8]
}

pub open spec fn anchored_part() -> Seq<u8> {
    seq![97u8, 110u8, 99u8, 104u8, 111u8, 114u8, 101u8, 100u8]
}

impl Root {
    pub open spec fn parts(self) -> Parts {
        match self {
            Root::Empty => seq![],
            Root::Demoted => seq![demoted_part()],
            Root::Anchored(tails) => seq![anchored_part()] + tails.map_values(
                |tail: CommandId| bytes_of(tail),
            ),
        }
    }

    pub open spec fn digest(self) -> Digest32 {
        hash(HashDomain::DependencyPath, self.parts())
    }
}

pub proof fn lemma_same_root(a: Root, b: Root)
    requires
        a.digest() == b.digest(),
    ensures
        a == b || collides(a.parts(), b.parts()),
{
    if a.parts() == b.parts() {
        match (a, b) {
            (Root::Anchored(x), Root::Anchored(y)) => {
                assert(x.len() + 1 == a.parts().len());
                assert(y.len() + 1 == b.parts().len());
                assert forall|i: int| 0 <= i < x.len() implies x[i] == y[i] by {
                    assert(a.parts()[i + 1] == bytes_of(x[i]));
                    assert(b.parts()[i + 1] == bytes_of(y[i]));
                    lemma_bytes_of(x[i], y[i]);
                }
                assert(x =~= y);
            },
            (Root::Demoted, Root::Anchored(_)) | (Root::Anchored(_), Root::Demoted) => {
                assert(a.parts()[0].len() != b.parts()[0].len());
            },
            _ => {
                assert(a.parts().len() == b.parts().len());
            },
        }
    }
}

/// No link is a root.
pub proof fn lemma_link_is_no_root(root: Root, previous: Digest32, command: CommandId)
    requires
        root.digest() == link(previous, command),
    ensures
        collides(root.parts(), link_parts(previous, command)),
{
    assert(link_parts(previous, command)[0].len() == 32);
    if root.parts() == link_parts(previous, command) {
        assert(root.parts()[0].len() == 32);
    }
}

/// Equal path digests are of the same commands in the same order after the
/// same root: the evidence a fast acknowledgement carries. Otherwise two
/// inputs collide, one of each path.
pub proof fn theorem_path_is_evidence(
    a: Root,
    after_a: Seq<CommandId>,
    b: Root,
    after_b: Seq<CommandId>,
)
    requires
        path(a.digest(), after_a) == path(b.digest(), after_b),
    ensures
        (a == b && after_a == after_b) || paths_collide(a, after_a, b, after_b),
    decreases after_a.len(),
{
    if after_a.len() == 0 && after_b.len() == 0 {
        lemma_same_root(a, b);
        assert(after_a =~= after_b);
    } else if after_a.len() == 0 {
        lemma_link_is_no_root(a, path(b.digest(), after_b.drop_last()), after_b.last());
    } else if after_b.len() == 0 {
        lemma_link_is_no_root(b, path(a.digest(), after_a.drop_last()), after_a.last());
        assert(collides(
            link_parts(path(a.digest(), after_a.drop_last()), after_a.last()),
            b.parts(),
        ));
    } else {
        let x = path(a.digest(), after_a.drop_last());
        let y = path(b.digest(), after_b.drop_last());
        if link_parts(x, after_a.last()) == link_parts(y, after_b.last()) {
            assert(link_parts(x, after_a.last())[0] == x.0@);
            assert(link_parts(y, after_b.last())[0] == y.0@);
            assert(link_parts(x, after_a.last())[1] == bytes_of(after_a.last()));
            assert(link_parts(y, after_b.last())[1] == bytes_of(after_b.last()));
            assert(x.0 =~= y.0);
            lemma_bytes_of(after_a.last(), after_b.last());
            theorem_path_is_evidence(a, after_a.drop_last(), b, after_b.drop_last());
            if after_a.drop_last() == after_b.drop_last() {
                assert(after_a =~= after_a.drop_last().push(after_a.last()));
                assert(after_b =~= after_b.drop_last().push(after_b.last()));
            }
            if paths_collide(a, after_a.drop_last(), b, after_b.drop_last()) {
                let (p, q) = choose|p: Parts, q: Parts| #[trigger]
                    collides(p, q) && digests(a, after_a.drop_last(), p) && digests(
                        b,
                        after_b.drop_last(),
                        q,
                    );
                assert(digests(a, after_a, p) && digests(b, after_b, q));
            }
        } else {
            assert(collides(link_parts(x, after_a.last()), link_parts(y, after_b.last())));
        }
    }
}

/// A path goes on from where another ends.
pub proof fn lemma_path_goes_on(from: Digest32, first: Seq<CommandId>, then: Seq<CommandId>)
    ensures
        path(path(from, first), then) == path(from, first + then),
    decreases then.len(),
{
    if then.len() == 0 {
        assert(first + then =~= first);
    } else {
        lemma_path_goes_on(from, first, then.drop_last());
        assert((first + then).drop_last() =~= first + then.drop_last());
        assert((first + then).last() == then.last());
    }
}

/// Two logs with one head hold one order, whatever each synchronized on the
/// way: `order_a` and `order_b` are any orders their heads are the paths of.
pub proof fn theorem_equal_heads_are_equal_orders(
    a: Log,
    root_a: Root,
    order_a: Seq<CommandId>,
    b: Log,
    root_b: Root,
    order_b: Seq<CommandId>,
)
    requires
        a.head() == path(root_a.digest(), order_a),
        b.head() == path(root_b.digest(), order_b),
        a.head() == b.head(),
    ensures
        (root_a == root_b && order_a == order_b) || paths_collide(root_a, order_a, root_b, order_b),
{
    theorem_path_is_evidence(root_a, order_a, root_b, order_b);
}

/// A synchronization that moves the log puts its head on the leader's path:
/// what the leader ordered through `command`, and then the suffix after it.
pub proof fn theorem_synchronized_head(
    log: Log,
    command: CommandId,
    position: Option<Position>,
    root: Root,
    order: Seq<CommandId>,
)
    requires
        !log.applied.contains(command),
        log.moves(position),
    ensures
        log.synchronized(command, position, path(root.digest(), order)).head() == path(
            root.digest(),
            order + after_in(log.pending, command),
        ),
{
    lemma_path_goes_on(root.digest(), order, after_in(log.pending, command));
}

pub open spec fn above(a: Position, b: Position) -> bool {
    a.ballot != b.ballot || a.seq > b.seq
}

/// Where `command` is first in `commands`.
pub open spec fn first_at(commands: Seq<CommandId>, command: CommandId) -> int {
    choose|i: int|
        0 <= i < commands.len() && #[trigger] commands[i] == command && forall|j: int|
            0 <= j < i ==> commands[j] != command
}

pub proof fn lemma_first_at(commands: Seq<CommandId>, command: CommandId, at: int)
    requires
        0 <= at < commands.len(),
        commands[at] == command,
        forall|j: int| 0 <= j < at ==> commands[j] != command,
    ensures
        first_at(commands, command) == at,
{
    let i = first_at(commands, command);
    assert(commands[i] == command);
    if i < at {
    } else if at < i {
        assert(commands[at] != command);
    }
}

/// The suffix up to `command`, or all of it without `command`.
pub open spec fn before_in(commands: Seq<CommandId>, command: CommandId) -> Seq<CommandId> {
    if commands.contains(command) {
        commands.take(first_at(commands, command))
    } else {
        commands
    }
}

/// The suffix after `command`, or none of it.
pub open spec fn after_in(commands: Seq<CommandId>, command: CommandId) -> Seq<CommandId> {
    if commands.contains(command) {
        commands.skip(first_at(commands, command) + 1)
    } else {
        Seq::empty()
    }
}

pub open spec fn without(commands: Seq<CommandId>, command: CommandId) -> Seq<CommandId> {
    commands.filter(|c: CommandId| c != command)
}

pub proof fn lemma_without_push(commands: Seq<CommandId>, next: CommandId, command: CommandId)
    ensures
        without(commands.push(next), command) == if next == command {
            without(commands, command)
        } else {
            without(commands, command).push(next)
        },
{
    reveal(Seq::filter);
    assert(commands.push(next).drop_last() =~= commands);
}

/// A path log.
pub struct Log {
    pub position: Option<Position>,
    /// The path through what is synchronized.
    pub synced: Digest32,
    pub pending: Seq<CommandId>,
    pub early: Map<CommandId, (Option<Position>, Digest32)>,
    pub applied: Set<CommandId>,
    pub set_aside: Set<CommandId>,
}

impl Log {
    pub open spec fn resumed(digest: Digest32) -> Log {
        Log {
            position: None,
            synced: digest,
            pending: Seq::empty(),
            early: Map::empty(),
            applied: Set::empty(),
            set_aside: Set::empty(),
        }
    }

    /// The path through the whole log.
    pub open spec fn head(self) -> Digest32 {
        path(self.synced, self.pending)
    }

    /// A synchronization at `position` is above the log's.
    pub open spec fn moves(self, position: Option<Position>) -> bool {
        position is Some && (self.position is None || above(position->0, self.position->0))
    }

    /// The order of `command` is known: what was pending before it was not
    /// ordered before it.
    pub open spec fn ordered(
        self,
        command: CommandId,
        position: Option<Position>,
        hash: Digest32,
    ) -> Log {
        let before = before_in(self.pending, command);
        let after = after_in(self.pending, command);
        let aside = self.set_aside.remove(command).union(before.to_set());
        let applied = self.applied.insert(command);
        if self.moves(position) {
            Log {
                position,
                synced: hash,
                pending: after,
                applied,
                set_aside: aside,
                early: self.early,
            }
        } else {
            Log { pending: Seq::empty(), applied, set_aside: aside.union(after.to_set()), ..self }
        }
    }

    pub open spec fn appended(self, command: CommandId) -> Log {
        if self.early.contains_key(command) {
            self.installed(command)
        } else {
            Log { pending: self.pending.push(command), ..self }
        }
    }

    /// The path an append gives: the leader's when it is known.
    pub open spec fn path_through(self, command: CommandId) -> Digest32 {
        if self.early.contains_key(command) {
            self.early[command].1
        } else {
            link(self.head(), command)
        }
    }

    pub open spec fn installed(self, command: CommandId) -> Log {
        if self.early.contains_key(command) {
            let (position, hash) = self.early[command];
            Log { early: self.early.remove(command), ..self }.ordered(command, position, hash)
        } else {
            self
        }
    }

    pub open spec fn holding(
        self,
        command: CommandId,
        position: Option<Position>,
        hash: Digest32,
    ) -> Log {
        if self.applied.contains(command) || self.early.contains_key(command) {
            self
        } else {
            Log { early: self.early.insert(command, (position, hash)), ..self }
        }
    }

    pub open spec fn synchronized(
        self,
        command: CommandId,
        position: Option<Position>,
        hash: Digest32,
    ) -> Log {
        if self.applied.contains(command) {
            self
        } else {
            Log { early: self.early.remove(command), ..self }.ordered(command, position, hash)
        }
    }

    pub open spec fn forgetting(self, command: CommandId) -> Log {
        let forgotten = Log {
            applied: self.applied.remove(command),
            early: self.early.remove(command),
            set_aside: self.set_aside.remove(command),
            ..self
        };
        if self.pending.contains(command) {
            Log {
                pending: before_in(self.pending, command),
                set_aside: forgotten.set_aside.union(after_in(self.pending, command).to_set()),
                ..forgotten
            }
        } else {
            forgotten
        }
    }

    pub open spec fn releasing(self, command: CommandId) -> Log {
        Log {
            pending: without(self.pending, command),
            applied: self.applied.remove(command),
            early: self.early.remove(command),
            set_aside: self.set_aside.remove(command),
            ..self
        }
    }
}

impl View for PathLog {
    type V = Log;

    open(in crate::graph) spec fn view(&self) -> Log {
        Log {
            position: self.position,
            synced: self.synced_hash,
            pending: self.pending@,
            early: self.early@,
            applied: self.applied@,
            set_aside: self.set_aside@,
        }
    }
}

impl PathLog {
    pub open(in crate::graph) spec fn collections(self) -> bool {
        &&& btree_map_inv(&self.early)
        &&& btree_set_inv(&self.applied)
        &&& btree_set_inv(&self.set_aside)
    }

    /// The head kept is the head: what every operation leaves.
    pub open(in crate::graph) spec fn inv(self) -> bool {
        self.collections() && self.head == self@.head()
    }
}

pub open spec fn increasing(order: Seq<CommandId>) -> bool {
    forall|i: int, j: int|
        #![trigger order[i], order[j]]
        0 <= i < j < order.len() ==> order[i].cmp_spec(&order[j]) is Less
}

/// `order` lists `commands`, each once, in the order of their identities.
pub open spec fn is_order_of(order: Seq<CommandId>, commands: Set<CommandId>) -> bool {
    &&& order.to_set() == commands
    &&& increasing(order)
}

pub open spec fn in_order(commands: Set<CommandId>) -> Seq<CommandId> {
    choose|order: Seq<CommandId>| is_order_of(order, commands)
}

/// There is one such list.
pub proof fn lemma_one_order(a: Seq<CommandId>, b: Seq<CommandId>)
    requires
        increasing(a),
        increasing(b),
        a.to_set() == b.to_set(),
    ensures
        a == b,
    decreases a.len(),
{
    assert(obeys_cmp::<CommandId>());
    assert(obeys_cmp_concrete_eq::<CommandId>());
    reveal(obeys_cmp_ord);
    reveal(obeys_partial_cmp_spec_properties);
    if a.len() == 0 {
        if b.len() > 0 {
            assert(b.to_set().contains(b[0]));
            assert(a.contains(b[0]));
        }
        assert(a =~= b);
    } else {
        assert(a.to_set().contains(a.last()));
        assert(b.contains(a.last()));
        let i = choose|i: int| 0 <= i < b.len() && b[i] == a.last();
        assert(b.to_set().contains(b.last()));
        assert(a.contains(b.last()));
        let j = choose|j: int| 0 <= j < a.len() && a[j] == b.last();
        if i < b.len() - 1 && j < a.len() - 1 {
            assert(b[i].cmp_spec(&b[b.len() - 1]) is Less);
            assert(a[j].cmp_spec(&a[a.len() - 1]) is Less);
        }
        assert(a.last() == b.last());
        let x = a.drop_last();
        let y = b.drop_last();
        assert forall|c: CommandId| #[trigger]
            x.to_set().contains(c) <==> y.to_set().contains(c) by {
            if x.contains(c) {
                let k = choose|k: int| 0 <= k < x.len() && x[k] == c;
                assert(a[k].cmp_spec(&a[a.len() - 1]) is Less);
                assert(a.to_set().contains(a[k]));
                assert(b.contains(c));
                let m = choose|m: int| 0 <= m < b.len() && b[m] == c;
                assert(c != b.last());
                assert(y[m] == c);
            }
            if y.contains(c) {
                let k = choose|k: int| 0 <= k < y.len() && y[k] == c;
                assert(b[k].cmp_spec(&b[b.len() - 1]) is Less);
                assert(b.to_set().contains(b[k]));
                assert(a.contains(c));
                let m = choose|m: int| 0 <= m < a.len() && a[m] == c;
                assert(c != a.last());
                assert(x[m] == c);
            }
        }
        assert(x.to_set() =~= y.to_set());
        lemma_one_order(x, y);
        assert(a =~= x.push(a.last()));
        assert(b =~= y.push(b.last()));
    }
}

pub proof fn lemma_in_order(order: Seq<CommandId>, commands: Set<CommandId>)
    requires
        is_order_of(order, commands),
    ensures
        in_order(commands) == order,
{
    lemma_one_order(in_order(commands), order);
}

/// What a set of `commands` lists is their order.
pub proof fn lemma_listed(listed: Seq<&&CommandId>, commands: Set<CommandId>)
    requires
        increasing_seq(listed),
        forall|c: &CommandId| #[trigger]
            listed.unref().to_set().contains(c) <==> commands.contains(*c),
    ensures
        listed.unref().unref() == in_order(commands),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;

    let order = listed.unref().unref();
    assert(obeys_cmp::<&CommandId>());
    assert(obeys_cmp::<&&CommandId>());
    assert forall|i: int, j: int|
        #![trigger order[i], order[j]]
        0 <= i < j < order.len() implies order[i].cmp_spec(&order[j]) is Less by {
        assert(<&&CommandId as OrdSpec>::cmp_spec(&listed[i], &listed[j]) is Less);
        assert(<&CommandId as OrdSpec>::cmp_spec(listed[i], listed[j]) is Less);
        assert(<CommandId as OrdSpec>::cmp_spec(*listed[i], *listed[j]) is Less);
    }
    assert forall|c: CommandId| #[trigger] order.to_set().contains(c) <==> commands.contains(c) by {
        assert(listed.unref().to_set().contains(&c) <==> commands.contains(c));
        if order.contains(c) {
            let i = choose|i: int| 0 <= i < order.len() && order[i] == c;
            assert(listed.unref()[i] == &c);
        }
        if commands.contains(c) {
            let i = choose|i: int| 0 <= i < listed.unref().len() && listed.unref()[i] == &c;
            assert(order[i] == c);
        }
    }
    assert(order.to_set() =~= commands);
    lemma_in_order(order, commands);
}

pub proof fn lemma_path_push(from: Digest32, commands: Seq<CommandId>, command: CommandId)
    ensures
        path(from, commands.push(command)) == link(path(from, commands), command),
{
    assert(commands.push(command).drop_last() =~= commands);
}

/// What each key's path is, as a list says it.
pub type KeyPaths = Seq<(Vec<u8>, Digest32)>;

/// What the combined digest is of: each key, and then its path.
pub open spec fn combined_parts(paths: KeyPaths) -> Parts
    decreases paths.len(),
{
    if paths.len() == 0 {
        Seq::empty()
    } else {
        combined_parts(paths.drop_last()).push(paths.last().0@).push(paths.last().1.0@)
    }
}

pub proof fn lemma_combined_parts(paths: KeyPaths)
    ensures
        combined_parts(paths).len() == 2 * paths.len(),
        forall|i: int|
            #![trigger paths[i]]
            0 <= i < paths.len() ==> combined_parts(paths)[2 * i] == paths[i].0@ && combined_parts(
                paths,
            )[2 * i + 1] == paths[i].1.0@,
    decreases paths.len(),
{
    if paths.len() > 0 {
        let before = paths.drop_last();
        lemma_combined_parts(before);
        assert forall|i: int| #![trigger paths[i]] 0 <= i < paths.len() implies combined_parts(
            paths,
        )[2 * i] == paths[i].0@ && combined_parts(paths)[2 * i + 1] == paths[i].1.0@ by {
            if i < before.len() {
                assert(before[i] == paths[i]);
            }
        }
    }
}

/// `paths` says that `key`'s is `path`.
pub open spec fn has_path(paths: KeyPaths, key: Seq<u8>, path: Digest32) -> bool {
    exists|i: int| 0 <= i < paths.len() && (#[trigger] paths[i]).0@ == key && paths[i].1 == path
}

/// `digest` combines `paths`: it is of them, in the order of their keys.
pub open spec fn combines(paths: KeyPaths, digest: Digest32) -> bool {
    exists|listed: KeyPaths| #[trigger]
        listed_by_key(paths, listed) && digest == hash(
            HashDomain::DependencyPath,
            combined_parts(listed),
        )
}

/// What two combined digests digest differs and has one digest.
pub open spec fn lists_collide(a: KeyPaths, b: KeyPaths) -> bool {
    exists|x: KeyPaths, y: KeyPaths| #[trigger]
        listed_by_key(a, x) && #[trigger] listed_by_key(b, y) && collides(
            combined_parts(x),
            combined_parts(y),
        )
}

/// Equal combined digests are of the same keys, each with the same path, or
/// what they digest collides.
pub proof fn theorem_combined_path_is_evidence(a: KeyPaths, b: KeyPaths, digest: Digest32)
    requires
        combines(a, digest),
        combines(b, digest),
    ensures
        (forall|key: Seq<u8>, path: Digest32| #[trigger]
            has_path(a, key, path) <==> has_path(b, key, path)) || lists_collide(a, b),
{
    let x = choose|x: KeyPaths| #[trigger]
        listed_by_key(a, x) && digest == hash(HashDomain::DependencyPath, combined_parts(x));
    let y = choose|y: KeyPaths| #[trigger]
        listed_by_key(b, y) && digest == hash(HashDomain::DependencyPath, combined_parts(y));
    if combined_parts(x) == combined_parts(y) {
        assert forall|key: Seq<u8>, path: Digest32| #[trigger]
            has_path(a, key, path) <==> has_path(b, key, path) by {
            if has_path(a, key, path) {
                lemma_same_paths(a, x, y, b, key, path);
            }
            if has_path(b, key, path) {
                lemma_same_paths(b, y, x, a, key, path);
            }
        }
    }
}

proof fn lemma_same_paths(
    a: KeyPaths,
    x: KeyPaths,
    y: KeyPaths,
    b: KeyPaths,
    key: Seq<u8>,
    path: Digest32,
)
    requires
        reordered(a, x),
        reordered(b, y),
        combined_parts(x) == combined_parts(y),
        has_path(a, key, path),
    ensures
        has_path(b, key, path),
{
    a.to_multiset_ensures();
    x.to_multiset_ensures();
    y.to_multiset_ensures();
    b.to_multiset_ensures();
    lemma_combined_parts(x);
    lemma_combined_parts(y);
    let i = choose|i: int| 0 <= i < a.len() && (#[trigger] a[i]).0@ == key && a[i].1 == path;
    assert(a.contains(a[i]));
    assert(x.to_multiset().count(a[i]) > 0);
    assert(x.contains(a[i]));
    let j = choose|j: int| 0 <= j < x.len() && x[j] == a[i];
    assert(combined_parts(y)[2 * j] == y[j].0@ && combined_parts(y)[2 * j + 1] == y[j].1.0@);
    assert(y[j].1.0 =~= path.0);
    assert(y.contains(y[j]));
    assert(b.to_multiset().count(y[j]) > 0);
    assert(b.contains(y[j]));
    let k = choose|k: int| 0 <= k < b.len() && b[k] == y[j];
}

/// The order of the list does not matter, when it names each key once.
pub proof fn theorem_combined_path_ignores_order(a: KeyPaths, b: KeyPaths, x: KeyPaths, y: KeyPaths)
    requires
        a.to_multiset() == b.to_multiset(),
        distinct_keys(a),
        distinct_keys(b),
        listed_by_key(a, x),
        listed_by_key(b, y),
    ensures
        hash(HashDomain::DependencyPath, combined_parts(x)) == hash(
            HashDomain::DependencyPath,
            combined_parts(y),
        ),
{
}

/// The direct dependencies of each command that has a record.
pub type Graph = spec_fn(CommandId) -> Option<Seq<CommandId>>;

/// `deps_of` answers from `graph`.
#[verifier::prophetic]
pub open spec fn reads<F: Fn(&CommandId) -> Option<Vec<CommandId>>>(
    deps_of: F,
    graph: Graph,
) -> bool {
    forall|c: CommandId, answer: Option<Vec<CommandId>>| #[trigger]
        deps_of.ensures((&c,), answer) ==> match answer {
            Some(deps) => graph(c) == Some(deps@),
            None => graph(c) is None,
        }
}

/// Each command of `walk` is a direct dependency of the one before it, and
/// the first of the root, whose direct ones are `deps`.
pub open spec fn is_walk(graph: Graph, deps: Seq<CommandId>, walk: Seq<CommandId>) -> bool {
    &&& walk.len() > 0
    &&& deps.contains(walk[0])
    &&& forall|i: int| 0 < i < walk.len() ==> #[trigger] follows(graph, walk, i)
}

/// The command at `i` is a direct dependency of the one before it.
pub open spec fn follows(graph: Graph, walk: Seq<CommandId>, i: int) -> bool {
    graph(walk[i - 1]) is Some && graph(walk[i - 1])->0.contains(walk[i])
}

/// `command` is a transitive dependency of a root whose direct ones are
/// `deps`.
pub open spec fn reachable(graph: Graph, deps: Seq<CommandId>, command: CommandId) -> bool {
    exists|walk: Seq<CommandId>| #[trigger] is_walk(graph, deps, walk) && walk.last() == command
}

pub proof fn lemma_reach_first(graph: Graph, deps: Seq<CommandId>, command: CommandId)
    requires
        deps.contains(command),
    ensures
        reachable(graph, deps, command),
{
    assert(is_walk(graph, deps, seq![command]));
    assert(seq![command].last() == command);
}

pub proof fn lemma_reach_on(graph: Graph, deps: Seq<CommandId>, by: CommandId, command: CommandId)
    requires
        reachable(graph, deps, by),
        graph(by) is Some,
        graph(by)->0.contains(command),
    ensures
        reachable(graph, deps, command),
{
    let walk = choose|walk: Seq<CommandId>| #[trigger]
        is_walk(graph, deps, walk) && walk.last() == by;
    let on = walk.push(command);
    assert forall|i: int| 0 < i < on.len() implies #[trigger] follows(graph, on, i) by {
        if i < walk.len() {
            assert(follows(graph, walk, i));
        }
    }
    assert(is_walk(graph, deps, on));
}

/// A traversal.
pub struct Trace {
    pub root: CommandId,
    pub frontier: Seq<CommandId>,
    pub visited: Set<CommandId>,
    /// What is left of the list being expanded.
    pub rest: Seq<CommandId>,
}

impl Trace {
    /// `command` is visited, or will be.
    pub open spec fn has(self, command: CommandId) -> bool {
        self.visited.contains(command) || self.frontier.contains(command) || self.rest.contains(
            command,
        )
    }

    /// The traversal is of the root whose direct dependencies are `deps`: it
    /// has nothing that is not among the root's transitive dependencies, and
    /// misses none that the root or a visited command names.
    pub open spec fn traces(self, graph: Graph, deps: Seq<CommandId>) -> bool {
        &&& self.visited.contains(self.root)
        &&& graph(self.root) is Some ==> graph(self.root)->0 == deps
        &&& forall|c: CommandId| #[trigger]
            self.has(c) ==> c == self.root || reachable(graph, deps, c)
        &&& forall|c: CommandId| #[trigger] deps.contains(c) ==> self.has(c)
        &&& forall|c: CommandId| #[trigger]
            self.visited.contains(c) && c != self.root ==> graph(c) is Some
        &&& forall|c: CommandId, d: CommandId|
            #![trigger self.visited.contains(c), self.has(d)]
            self.visited.contains(c) && c != self.root && graph(c)->0.contains(d) ==> self.has(d)
    }
}

/// `closure` holds exactly the root's transitive dependencies, but for the
/// root itself.
pub open spec fn exact(
    graph: Graph,
    deps: Seq<CommandId>,
    root: CommandId,
    members: Set<CommandId>,
) -> bool {
    forall|c: CommandId| #[trigger] members.contains(c) <==> c != root && reachable(graph, deps, c)
}

/// A step's answer.
pub open spec fn stepped(
    graph: Graph,
    deps: Seq<CommandId>,
    root: CommandId,
    result: Result<ClosureProgress, CommandId>,
) -> bool {
    match result {
        Ok(ClosureProgress::Continue(cursor)) => cursor.collections() && cursor@.root == root
            && cursor@.traces(graph, deps),
        Ok(ClosureProgress::Complete(closure)) => closure.root == root && exact(
            graph,
            deps,
            root,
            closure.members@,
        ),
        Err(missing) => graph(missing) is None && reachable(graph, deps, missing),
    }
}

pub proof fn lemma_starts(trace: Trace, deps: Seq<CommandId>)
    requires
        trace.visited == set![trace.root],
        trace.frontier == deps,
        trace.rest.len() == 0,
    ensures
        forall|graph: Graph|
            graph(trace.root) is None || graph(trace.root) == Some(deps)
                ==> #[trigger] trace.traces(graph, deps),
{
    assert forall|graph: Graph|
        graph(trace.root) is None || graph(trace.root) == Some(
            deps,
        ) implies #[trigger] trace.traces(graph, deps) by {
        assert forall|c: CommandId| #[trigger] trace.has(c) implies c == trace.root || reachable(
            graph,
            deps,
            c,
        ) by {
            if deps.contains(c) {
                lemma_reach_first(graph, deps, c);
            }
        }
    }
}

/// A step that only moves what is left keeps the traversal.
pub proof fn lemma_same_has(before: Trace, now: Trace, graph: Graph, deps: Seq<CommandId>)
    requires
        before.traces(graph, deps),
        now.root == before.root,
        now.visited == before.visited,
        forall|c: CommandId| #[trigger] now.has(c) <==> before.has(c),
    ensures
        now.traces(graph, deps),
{
    assert forall|c: CommandId, d: CommandId|
        #![trigger now.visited.contains(c), now.has(d)]
        now.visited.contains(c) && c != now.root && graph(c)->0.contains(d) implies now.has(d) by {
        assert(before.visited.contains(c));
        assert(before.has(d) == now.has(d));
    }
    assert forall|c: CommandId| #[trigger] now.has(c) implies c == now.root || reachable(
        graph,
        deps,
        c,
    ) by {
        assert(before.has(c));
    }
    assert forall|c: CommandId| #[trigger] deps.contains(c) implies now.has(c) by {
        assert(before.has(c));
    }
}

/// The next dependency of the list being expanded goes to the frontier,
/// unless it is visited.
pub proof fn lemma_edge(before: Trace, now: Trace, d: CommandId)
    requires
        before.rest.len() > 0,
        before.rest[0] == d,
        now.rest == before.rest.skip(1),
        now.visited == before.visited,
        now.frontier == if before.visited.contains(d) {
            before.frontier
        } else {
            before.frontier.push(d)
        },
    ensures
        forall|c: CommandId| #[trigger] now.has(c) <==> before.has(c),
{
    assert(before.rest =~= seq![d] + now.rest);
    assert forall|c: CommandId| #[trigger] now.has(c) <==> before.has(c) by {
        if before.rest.contains(c) && c != d {
            let i = choose|i: int| 0 <= i < before.rest.len() && before.rest[i] == c;
            assert(now.rest[i - 1] == c);
        }
        if now.rest.contains(c) {
            let i = choose|i: int| 0 <= i < now.rest.len() && now.rest[i] == c;
            assert(before.rest[i + 1] == c);
        }
        if before.frontier.contains(c) && !before.visited.contains(d) {
            let i = choose|i: int| 0 <= i < before.frontier.len() && before.frontier[i] == c;
            assert(now.frontier[i] == c);
        }
        if !before.visited.contains(d) {
            assert(now.frontier[before.frontier.len() as int] == d);
        }
    }
}

/// A visited command leaves the frontier.
pub proof fn lemma_popped(before: Trace, now: Trace, next: CommandId)
    requires
        before.frontier == now.frontier.push(next),
        now.visited == before.visited,
        now.rest == before.rest,
        before.visited.contains(next),
    ensures
        forall|c: CommandId| #[trigger] now.has(c) <==> before.has(c),
{
    assert forall|c: CommandId| #[trigger] now.has(c) <==> before.has(c) by {
        if now.frontier.contains(c) {
            let i = choose|i: int| 0 <= i < now.frontier.len() && now.frontier[i] == c;
            assert(before.frontier[i] == c);
        }
        if before.frontier.contains(c) && c != next {
            let i = choose|i: int| 0 <= i < before.frontier.len() && before.frontier[i] == c;
            assert(now.frontier[i] == c);
        }
    }
}

/// `next` is visited, and its dependencies are what is left.
pub proof fn lemma_visited(
    before: Trace,
    now: Trace,
    next: CommandId,
    graph: Graph,
    deps: Seq<CommandId>,
)
    requires
        before.traces(graph, deps),
        before.frontier == now.frontier.push(next),
        before.rest.len() == 0,
        !before.visited.contains(next),
        graph(next) == Some(now.rest),
        now.root == before.root,
        now.visited == before.visited.insert(next),
    ensures
        now.traces(graph, deps),
{
    assert(before.frontier[now.frontier.len() as int] == next);
    assert(before.has(next));
    assert forall|c: CommandId| before.has(c) implies #[trigger] now.has(c) by {
        if before.frontier.contains(c) && c != next {
            let i = choose|i: int| 0 <= i < before.frontier.len() && before.frontier[i] == c;
            assert(now.frontier[i] == c);
        }
    }
    assert forall|c: CommandId| #[trigger] now.has(c) implies c == now.root || reachable(
        graph,
        deps,
        c,
    ) by {
        if now.rest.contains(c) {
            lemma_reach_on(graph, deps, next, c);
        } else if now.frontier.contains(c) {
            let i = choose|i: int| 0 <= i < now.frontier.len() && now.frontier[i] == c;
            assert(before.frontier[i] == c);
            assert(before.has(c));
        } else {
            assert(before.has(c));
        }
    }
    assert forall|c: CommandId, d: CommandId|
        #![trigger now.visited.contains(c), now.has(d)]
        now.visited.contains(c) && c != now.root && graph(c)->0.contains(d) implies now.has(d) by {
        if c != next {
            assert(before.visited.contains(c));
            assert(before.has(d) ==> now.has(d));
        }
    }
}

/// A traversal with nothing left has visited all of a walk.
pub proof fn lemma_walk_is_visited(
    trace: Trace,
    graph: Graph,
    deps: Seq<CommandId>,
    walk: Seq<CommandId>,
    at: int,
)
    requires
        trace.traces(graph, deps),
        trace.frontier.len() == 0,
        trace.rest.len() == 0,
        is_walk(graph, deps, walk),
        0 <= at < walk.len(),
    ensures
        trace.visited.contains(walk[at]),
    decreases at,
{
    if at > 0 {
        lemma_walk_is_visited(trace, graph, deps, walk, at - 1);
        assert(follows(graph, walk, at));
    }
    assert(trace.has(walk[at]));
}

/// A traversal with nothing left has the closure, and nothing else.
pub proof fn lemma_complete(trace: Trace, graph: Graph, deps: Seq<CommandId>)
    requires
        trace.traces(graph, deps),
        trace.frontier.len() == 0,
        trace.rest.len() == 0,
    ensures
        exact(graph, deps, trace.root, trace.visited.remove(trace.root)),
{
    assert forall|c: CommandId| #[trigger]
        trace.visited.remove(trace.root).contains(c) <==> c != trace.root && reachable(
            graph,
            deps,
            c,
        ) by {
        if trace.visited.contains(c) {
            assert(trace.has(c));
        }
        if reachable(graph, deps, c) {
            let walk = choose|walk: Seq<CommandId>| #[trigger]
                is_walk(graph, deps, walk) && walk.last() == c;
            lemma_walk_is_visited(trace, graph, deps, walk, walk.len() - 1);
        }
    }
}

impl View for ClosureCursor {
    type V = Trace;

    open(in crate::graph) spec fn view(&self) -> Trace {
        Trace {
            root: self.root,
            frontier: self.frontier@,
            visited: self.visited@,
            rest: match self.expanding {
                Some((deps, index)) => deps@.skip(index as int),
                None => Seq::empty(),
            },
        }
    }
}

impl ClosureCursor {
    pub open(in crate::graph) spec fn collections(self) -> bool {
        &&& btree_set_inv(&self.visited)
        &&& self.visits < self.visited@.len()
        &&& match self.expanding {
            Some((deps, index)) => index <= deps@.len(),
            None => true,
        }
    }
}

} // verus!
