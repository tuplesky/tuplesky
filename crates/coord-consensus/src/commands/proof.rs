//! What the command table holds, and what each step does to it (task-d139;
//! design Sections 4.1 and 4.7).
#![allow(missing_docs)]

pub use coord_types::laws::{lemma_push_to_set, lemma_take_next, lemma_take_push};
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
pub use vstd::std_specs::cmp::OrdSpec;
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;
pub use crate::graph::proof::{Graph, Log, Root, combines, in_order, stepped};
pub use crate::phase::proof::{guarded, rank, reached, short_of};

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::digest32::lemma_ordered,
}

#[verifier::external_type_specification]
pub struct ExInitError(InitError);

#[verifier::external_type_specification]
pub struct ExRetireError(RetireError);

#[verifier::external_type_specification]
pub struct ExInitialized(Initialized);

#[verifier::external_type_specification]
pub struct ExRelayRoom(RelayRoom);

pub type Records = Map<CommandId, CommandRecord>;

impl CommandSlab {
    /// Each record is where the index says, and nowhere else.
    pub open(in crate::commands) spec fn inv(self) -> bool {
        &&& forall|c: CommandId| #[trigger]
            self.index@.contains_key(c) ==> self.index@[c] < self.slots@.len()
                && self.slots@[self.index@[c] as int].0 == c
        &&& forall|i: int|
            0 <= i < self.slots@.len() ==> self.index@.contains_key((#[trigger] self.slots@[i]).0)
                && self.index@[self.slots@[i].0] == i
    }
}

impl View for CommandSlab {
    type V = Records;

    open(in crate::commands) spec fn view(&self) -> Records {
        Map::new(self.index@.dom(), |c: CommandId| self.slots@[self.index@[c] as int].1)
    }
}

/// As many commands are held as there are records in the vector.
pub(in crate::commands) proof fn lemma_slab_len(slab: CommandSlab)
    requires
        slab.inv(),
    ensures
        slab@.len() == slab.slots@.len(),
{
    let held = slab.slots@.map_values(|slot: (CommandId, CommandRecord)| slot.0);
    assert(held.no_duplicates()) by {
        assert forall|i: int, j: int|
            0 <= i < held.len() && 0 <= j < held.len() && i != j implies held[i] != held[j] by {
            assert(slab.index@[slab.slots@[i].0] == i);
            assert(slab.index@[slab.slots@[j].0] == j);
        }
    }
    assert(held.to_set() =~= slab@.dom()) by {
        assert forall|c: CommandId| #[trigger] slab@.dom().contains(c) implies held.contains(c) by {
            assert(slab.index@.contains_key(c));
            assert(held[slab.index@[c] as int] == c);
        }
        assert forall|c: CommandId| #[trigger] held.contains(c) implies slab@.dom().contains(c) by {
            let i = choose|i: int| 0 <= i < held.len() && held[i] == c;
            assert(slab.slots@[i].0 == c);
        }
    }
    held.unique_seq_to_set();
}

/// What the table keeps of a conflict key.
pub struct Key {
    /// What the next command on the key depends on.
    pub tails: Seq<CommandId>,
    pub log: Log,
}

pub type Keys = Map<Seq<u8>, Key>;

impl Key {
    /// A key that no command touched.
    pub open spec fn none() -> Key {
        Key { tails: Seq::empty(), log: Log::resumed(Root::Empty.digest()) }
    }
}

impl KeyState {
    pub open(in crate::commands) spec fn inv(self) -> bool {
        &&& self.log.inv()
        &&& self.last is None ==> self.also@.len() == 0
    }
}

impl View for KeyState {
    type V = Key;

    open(in crate::commands) spec fn view(&self) -> Key {
        Key {
            tails: match self.last {
                Some(last) => seq![last] + self.also@,
                None => Seq::empty(),
            },
            log: self.log@,
        }
    }
}

/// `keys` has `key`.
pub open spec fn names(keys: Seq<Vec<u8>>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < keys.len() && (#[trigger] keys[i])@ == key
}

/// `paths` gives `key` the digest `digest`.
pub open spec fn gives(paths: Seq<(Vec<u8>, Digest32)>, key: Seq<u8>, digest: Digest32) -> bool {
    exists|i: int| 0 <= i < paths.len() && (#[trigger] paths[i]).0@ == key && paths[i].1 == digest
}

/// The command table: what of it any answer or any other step depends on.
pub struct Table {
    pub records: Records,
    /// Every command executed and retired.
    pub history: Set<CommandId>,
    /// Those of the history that were decided as nothing.
    pub nothings: Set<CommandId>,
    pub keys: Keys,
    pub capacity: Option<usize>,
    /// The last ones retired, up to the capacity.
    pub recent: Seq<CommandId>,
    /// The tombstones, the oldest first.
    pub tombstones: Seq<CommandId>,
    /// The place of each command in the order of execution.
    pub order: Map<CommandId, u64>,
    /// How many executions are durable, if they are counted.
    pub durable: Option<u64>,
    pub last: Option<CommandId>,
}

pub open spec fn phase_in(records: Records, history: Set<CommandId>, c: CommandId) -> Option<
    Phase,
> {
    if records.contains_key(c) {
        if records[c].payload is Some {
            Some(records[c].phase)
        } else {
            None
        }
    } else if history.contains(c) {
        Some(Phase::Executed)
    } else {
        None
    }
}

/// What executed had its payload.
pub open spec fn is_sound(record: CommandRecord) -> bool {
    record.phase == Phase::Executed ==> record.payload is Some
}

/// A record that knows its command by identity alone.
pub open spec fn is_placeholder(record: CommandRecord) -> bool {
    &&& record.phase == Phase::Start
    &&& record.deps@.len() == 0
    &&& record.keys@.len() == 0
    &&& record.payload is None
    &&& record.paths@.len() == 0
    &&& record.synced_seq is None
    &&& record.path == Root::Empty.digest()
}

impl Table {
    pub open spec fn none(capacity: Option<usize>) -> Table {
        Table {
            records: Map::empty(),
            history: Set::empty(),
            nothings: Set::empty(),
            keys: Map::empty(),
            capacity,
            recent: Seq::empty(),
            tombstones: Seq::empty(),
            order: Map::empty(),
            durable: None,
            last: None,
        }
    }

    /// Each command executed has a place of its own, and no place is free.
    pub open spec fn is_ordered(self) -> bool {
        let order = self.order;
        &&& forall|c: CommandId| #[trigger] order.contains_key(c) ==> order[c] < order.len()
        &&& forall|c: CommandId, d: CommandId| #[trigger]
            order.contains_key(c) && #[trigger] order.contains_key(d) && c != d ==> order[c]
                != order[d]
        &&& self.durable_executions() <= order.len()
    }

    /// Every command that executed has a place in the order.
    pub open spec fn places_executions(self) -> bool {
        forall|c: CommandId| #[trigger] self.executed(c) ==> self.order.contains_key(c)
    }

    /// The commands executed after `c`, and durably so.
    pub open spec fn durably_after(self, c: CommandId) -> Set<CommandId> {
        self.order.dom().filter(
            |d: CommandId|
                self.order[c] < self.order[d] && self.order[d] < self.durable_executions(),
        )
    }

    /// What is history has no record, and what executed had its payload.
    pub open spec fn is_sound(self) -> bool {
        forall|c: CommandId| #[trigger]
            self.records.contains_key(c) ==> !self.history.contains(c) && is_sound(self.records[c])
    }

    /// The command has a record with its payload.
    pub open spec fn initialized(self, c: CommandId) -> bool {
        self.records.contains_key(c) && self.records[c].payload is Some
    }

    /// The phase a guard reads: none for a placeholder.
    pub open spec fn phase_of(self, c: CommandId) -> Option<Phase> {
        phase_in(self.records, self.history, c)
    }

    pub open spec fn has_reached(self, c: CommandId, phase: Phase) -> bool {
        self.phase_of(c) is Some && rank(self.phase_of(c)->0) >= rank(phase)
    }

    pub open spec fn executed(self, c: CommandId) -> bool {
        self.phase_of(c) == Some(Phase::Executed)
    }

    /// Every one of `deps` has reached `phase`.
    pub open spec fn all_reached(self, deps: Seq<CommandId>, phase: Phase) -> bool {
        forall|d: CommandId| #[trigger] deps.contains(d) ==> self.has_reached(d, phase)
    }

    /// Accepted here, after what is all committed.
    pub open spec fn committable(self, c: CommandId) -> bool {
        &&& self.initialized(c)
        &&& self.records[c].phase == Phase::Accept
        &&& self.all_reached(self.records[c].deps@, Phase::Commit)
    }

    /// Decided here and not executed.
    pub open spec fn committed(self, c: CommandId) -> bool {
        self.phase_of(c) == Some(Phase::Commit)
    }

    /// Next to execute, or as good as next.
    pub open spec fn is_ready(self, c: CommandId) -> bool {
        self.committed(c) && self.all_reached(self.records[c].deps@, Phase::Executed)
    }

    /// Holds its payload and is not executed.
    pub open spec fn is_open(self, c: CommandId) -> bool {
        is_open(self.records, c)
    }

    pub open spec fn key(self, key: Seq<u8>) -> Key {
        key_in(self.keys, key)
    }

    /// The commands that the next one on `key` depends on.
    pub open spec fn tails(self, key: Seq<u8>) -> Seq<CommandId> {
        self.key(key).tails
    }

    /// `c` is what the next command on some key depends on.
    pub open spec fn is_a_tail(self, c: CommandId) -> bool {
        exists|key: Seq<u8>| #[trigger]
            self.keys.contains_key(key) && self.keys[key].tails.contains(c)
    }

    /// The dependencies a new command on `keys` takes.
    pub open spec fn conflicts(self, keys: Seq<Vec<u8>>, c: CommandId) -> bool {
        exists|i: int| 0 <= i < keys.len() && self.tails((#[trigger] keys[i])@).contains(c)
    }

    /// New work is refused at this size.
    pub open spec fn is_full(self) -> bool {
        self.capacity matches Some(capacity) && self.records.len() >= capacity - capacity
            / RECOVERY_RESERVE_PARTS
    }

    pub open spec fn is_over(self) -> bool {
        self.capacity matches Some(capacity) && self.records.len() > capacity
    }

    pub open spec fn durable_executions(self) -> int {
        match self.durable {
            Some(durable) => durable as int,
            None => self.order.len() as int,
        }
    }

    /// Executed here, retired, and durably so, with as many more executions
    /// durable after it as the table has room for.
    pub open spec fn is_forgotten(self, c: CommandId) -> bool {
        &&& self.history.contains(c)
        &&& self.order.contains_key(c) ==> self.order[c] < self.durable_executions()
        &&& match self.capacity {
            Some(capacity) => {
                &&& !self.recent.contains(c)
                &&& self.order.contains_key(c) ==> self.order[c] + 1 + capacity
                    <= self.durable_executions()
            },
            None => !self.tombstones.contains(c),
        }
    }

    /// The dependencies of what the table holds the payload of. What it
    /// executed and retired has none left to follow.
    pub open spec fn graph(self) -> Graph {
        |c: CommandId|
            if self.records.contains_key(c) {
                if self.records[c].payload is Some {
                    Some(self.records[c].deps@)
                } else {
                    None
                }
            } else if self.history.contains(c) {
                Some(Seq::empty())
            } else {
                None
            }
    }

    /// The same, with nothing behind an executed command.
    pub open spec fn unexecuted_graph(self) -> Graph {
        |c: CommandId|
            if self.executed(c) {
                Some(Seq::empty())
            } else {
                (self.graph())(c)
            }
    }

    pub open spec fn has_room(self) -> bool {
        self.records.len() < u32::MAX
    }
}

pub open spec fn is_open(records: Records, c: CommandId) -> bool {
    records.contains_key(c) && records[c].payload is Some && rank(records[c].phase) < rank(
        Phase::Executed,
    )
}

pub open spec fn open_in(records: Records) -> Set<CommandId> {
    records.dom().filter(|c: CommandId| is_open(records, c))
}

pub open spec fn key_in(keys: Keys, key: Seq<u8>) -> Key {
    if keys.contains_key(key) {
        keys[key]
    } else {
        Key::none()
    }
}

/// `log`, that of `key`, once `c` is forgotten by each key of `named`.
pub open spec fn forgotten_in(log: Log, named: Seq<Vec<u8>>, key: Seq<u8>, c: CommandId) -> Log
    decreases named.len(),
{
    if named.len() == 0 {
        log
    } else {
        let so_far = forgotten_in(log, named.drop_last(), key, c);
        if named.last()@ == key {
            so_far.forgetting(c)
        } else {
            so_far
        }
    }
}

pub open spec fn forgotten_on(
    before: Keys,
    after: Keys,
    named: Seq<Vec<u8>>,
    c: CommandId,
) -> bool {
    &&& after.dom() == before.dom()
    &&& forall|key: Seq<u8>| #[trigger]
        after.contains_key(key) ==> after[key] == (Key {
            log: forgotten_in(before[key].log, named, key, c),
            ..before[key]
        })
}

/// `c` is the latest command on each key of `named`, and on no other.
pub open spec fn followed_on(
    before: Keys,
    after: Keys,
    named: Seq<Vec<u8>>,
    c: CommandId,
    logged: bool,
) -> bool {
    forall|key: Seq<u8>|
        {
            &&& #[trigger] after.contains_key(key) <==> before.contains_key(key) || names(
                named,
                key,
            )
            &&& after.contains_key(key) ==> after[key] == if names(named, key) {
                followed(key_in(before, key), c, logged)
            } else {
                before[key]
            }
        }
}

impl CommandTable {
    pub open(in crate::commands) spec fn inv(self) -> bool {
        &&& self.holds()
        &&& self.counts()
        &&& forall|c: CommandId| #[trigger] self@.records.contains_key(c) ==> self.placed(c)
    }

    /// What reading a record or a phase relies on.
    pub open(in crate::commands) spec fn held(self) -> bool {
        self.records.inv()
    }

    pub open(in crate::commands) spec fn keys_hold(self) -> bool {
        forall|key: Seq<u8>| #[trigger] self.keys@.contains_key(key) ==> self.keys@[key].inv()
    }

    pub open(in crate::commands) spec fn ordered(self) -> bool {
        self@.is_ordered()
    }

    /// What the table keeps agrees with itself.
    pub open(in crate::commands) spec fn holds(self) -> bool {
        let table = self@;
        &&& self.held()
        &&& self.keys_hold()
        &&& self.ordered()
        &&& table.is_sound()
        &&& table.nothings.subset_of(table.history)
        &&& self.recent_set@ == table.recent.to_set()
        &&& table.recent.no_duplicates()
        &&& table.recent.to_set().subset_of(table.history)
        &&& match table.capacity {
            Some(capacity) => table.recent.len() <= capacity,
            None => table.recent.len() == 0,
        }
        &&& self.executed@ == table.tombstones.to_set()
        &&& table.tombstones.no_duplicates()
        &&& table.tombstones.to_set().subset_of(table.history)
    }

    /// The sets kept beside the records are what a walk of them would find.
    pub open(in crate::commands) spec fn counts(self) -> bool {
        &&& self.unexecuted == open_in(self@.records).len()
        &&& forall|c: CommandId| #[trigger]
            self.accepted@.contains(c) <==> self@.records.contains_key(c) && self@.records[c].phase
                == Phase::Accept
        &&& btree_set_inv(&self.ready)
        &&& forall|c: CommandId| #[trigger] self.ready@.contains(c) ==> self@.is_ready(c)
    }

    /// `c` waits on one of its dependencies that did not execute.
    pub open(in crate::commands) spec fn waits_on_one(self, c: CommandId) -> bool {
        waits_on_one(self.waiting@, self@.records, self@.history, c, None)
    }

    /// The same while `command` executes, whose waiters are yet to be woken.
    pub open(in crate::commands) spec fn waits_but(self, c: CommandId, command: CommandId) -> bool {
        waits_on_one(self.waiting@, self@.records, self@.history, c, Some(command))
    }

    /// A decided command that did not execute is ready, or will be looked at
    /// when the dependency it waits on executes.
    pub open(in crate::commands) spec fn placed(self, c: CommandId) -> bool {
        self@.committed(c) ==> self.ready@.contains(c) || self.waits_on_one(c)
    }
}

pub type Waiting = Map<CommandId, Vec<CommandId>>;

/// `c` waits on `d`, a dependency that did not execute, unless it is `but`.
pub open spec fn waits_on(
    waiting: Waiting,
    records: Records,
    history: Set<CommandId>,
    c: CommandId,
    d: CommandId,
    but: Option<CommandId>,
) -> bool {
    &&& waiting.contains_key(d)
    &&& waiting[d]@.contains(c)
    &&& but == Some(d) || records[c].deps@.contains(d) && phase_in(records, history, d) != Some(
        Phase::Executed,
    )
}

pub open spec fn waits_on_one(
    waiting: Waiting,
    records: Records,
    history: Set<CommandId>,
    c: CommandId,
    but: Option<CommandId>,
) -> bool {
    exists|d: CommandId| #[trigger] waits_on(waiting, records, history, c, d, but)
}

pub(in crate::commands) open spec fn keys_of(states: Map<Seq<u8>, KeyState>) -> Keys {
    states.map_values(|state: KeyState| state@)
}

pub(in crate::commands) broadcast proof fn lemma_keys_of(
    states: Map<Seq<u8>, KeyState>,
    key: Seq<u8>,
    state: KeyState,
)
    ensures
        #[trigger] keys_of(states.insert(key, state)) == keys_of(states).insert(key, state@),
{
    assert(keys_of(states.insert(key, state)) =~= keys_of(states).insert(key, state@));
}

impl View for CommandTable {
    type V = Table;

    open(in crate::commands) spec fn view(&self) -> Table {
        Table {
            records: self.records@,
            history: self.history@,
            nothings: self.nothing_retired@,
            keys: keys_of(self.keys@),
            capacity: self.capacity,
            recent: self.recent@,
            tombstones: self.retired@,
            order: self.execution_order@,
            durable: self.durable_executions,
            last: self.last_executed,
        }
    }
}

/// Of two commands one is less, and what is less than the less is less.
pub proof fn lemma_less(a: CommandId, b: CommandId, c: CommandId)
    ensures
        a.cmp_spec(&b) is Less && b.cmp_spec(&c) is Less ==> a.cmp_spec(&c) is Less,
        a == b || a.cmp_spec(&b) is Less || b.cmp_spec(&a) is Less,
{
    broadcast use laws;

    assert(vstd::laws_cmp::obeys_cmp::<CommandId>());
    assert(vstd::laws_cmp::obeys_cmp_concrete_eq::<CommandId>());
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
}

pub proof fn lemma_push_contains<T>(all: Seq<T>, next: T, x: T)
    ensures
        all.push(next).contains(x) <==> all.contains(x) || x == next,
{
    let after = all.push(next);
    assert(after[all.len() as int] == next);
    if all.contains(x) {
        let i = choose|i: int| 0 <= i < all.len() && all[i] == x;
        assert(after[i] == x);
    }
    if after.contains(x) {
        let i = choose|i: int| 0 <= i < after.len() && after[i] == x;
        assert(i < all.len() ==> all[i] == x);
    }
}

pub(in crate::commands) proof fn lemma_tails(state: KeyState, c: CommandId)
    requires
        state.inv(),
    ensures
        state@.tails.contains(c) <==> state.last == Some(c) || state.also@.contains(c),
{
    if state.last is Some {
        let tails = state@.tails;
        assert(tails == seq![state.last->0] + state.also@);
        if state.also@.contains(c) {
            let i = choose|i: int| 0 <= i < state.also@.len() && state.also@[i] == c;
            assert(tails[i + 1] == c);
        }
        if state.last == Some(c) {
            assert(tails[0] == c);
        }
        if tails.contains(c) {
            let i = choose|i: int| 0 <= i < tails.len() && tails[i] == c;
            assert(i > 0 ==> state.also@[i - 1] == c);
        }
    }
}

/// `command` is out of the tails, and where it was one, `known`, those of its
/// dependencies the table still knows, are in its place.
pub open spec fn repaired(
    before: Seq<CommandId>,
    after: Seq<CommandId>,
    command: CommandId,
    known: Seq<CommandId>,
) -> bool {
    forall|c: CommandId| #[trigger]
        after.contains(c) <==> {
            ||| before.contains(c) && c != command
            ||| before.contains(command) && known.contains(c)
        }
}

/// No key is in `keys` twice.
pub open spec fn distinct(keys: Seq<Vec<u8>>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < keys.len() ==> (#[trigger] keys[i])@ != (#[trigger] keys[j])@
}

pub open spec fn same_record(record: CommandRecord, copy: CommandRecord) -> bool {
    &&& copy.phase == record.phase
    &&& copy.deps@ == record.deps@
    &&& same_keys(record.keys@, copy.keys@)
    &&& copy.payload == record.payload
    &&& same_paths(record.paths@, copy.paths@)
    &&& copy.synced_seq == record.synced_seq
    &&& copy.path == record.path
}

/// `copy` is `keys`, byte for byte.
pub open spec fn same_keys(keys: Seq<Vec<u8>>, copy: Seq<Vec<u8>>) -> bool {
    &&& copy.len() == keys.len()
    &&& forall|i: int| 0 <= i < keys.len() ==> (#[trigger] copy[i])@ == keys[i]@
}

/// The same keys with the same digests.
pub open spec fn same_paths(
    paths: Seq<(Vec<u8>, Digest32)>,
    copy: Seq<(Vec<u8>, Digest32)>,
) -> bool {
    &&& copy.len() == paths.len()
    &&& forall|i: int|
        0 <= i < paths.len() ==> (#[trigger] copy[i]).0@ == paths[i].0@ && copy[i].1 == paths[i].1
}

pub open spec fn paths_name(paths: Seq<(Vec<u8>, Digest32)>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < paths.len() && (#[trigger] paths[i]).0@ == key
}

impl Table {
    /// The table with another record of `c`.
    pub open spec fn with(self, c: CommandId, record: CommandRecord) -> Table {
        Table { records: self.records.insert(c, record), ..self }
    }

    pub open spec fn decided_nothing(self, c: CommandId) -> bool {
        if self.records.contains_key(c) {
            self.records[c].payload == Some(NOTHING_ADMISSION) && self.has_reached(c, Phase::Commit)
        } else {
            self.nothings.contains(c)
        }
    }

    /// How many executions are durable once all but the last `undurable`
    /// are.
    pub open spec fn durable_but(self, undurable: u64) -> Option<u64> {
        match self.durable {
            Some(durable) => {
                let now = self.order.len() - undurable;
                Some(
                    if now > durable {
                        now as u64
                    } else {
                        durable
                    },
                )
            },
            None => None,
        }
    }

    /// `c` is noted as executed, after all noted before.
    pub open spec fn noting(self, c: CommandId) -> Map<CommandId, u64> {
        if self.order.contains_key(c) {
            self.order
        } else {
            self.order.insert(c, self.order.len() as u64)
        }
    }

    /// `c` is a committed command of `key` that no other committed one
    /// depends on.
    pub open spec fn is_committed_tail(self, key: Seq<u8>, c: CommandId) -> bool {
        &&& self.is_committed_of(key, c)
        &&& forall|d: CommandId| #[trigger]
            self.is_committed_of(key, d) ==> !self.records[d].deps@.contains(c)
    }

    pub open spec fn is_committed_of(self, key: Seq<u8>, c: CommandId) -> bool {
        &&& self.records.contains_key(c)
        &&& self.records[c].phase == Phase::Commit
        &&& names(self.records[c].keys@, key)
    }
}

/// What a table that agrees with itself says to who can't see its fields.
pub broadcast proof fn lemma_agrees(table: CommandTable)
    requires
        #[trigger] table.inv(),
    ensures
        table.held(),
        table@.is_sound(),
        table@.is_ordered(),
{
}

/// `c` has a record: the one it had, or a placeholder.
pub open spec fn expecting(before: Table, after: Table, c: CommandId) -> bool {
    if before.records.contains_key(c) {
        after == before
    } else {
        after == before.with(c, after.records[c]) && is_placeholder(after.records[c])
    }
}

/// `c` has a record, after as many retirements as make room for one, and what
/// it executed is not hidden by it. A record that is new was not one too many
/// for `room`.
pub open spec fn making_room_for(
    before: Table,
    after: Table,
    c: CommandId,
    room: RelayRoom,
) -> bool {
    exists|kept: Table| #[trigger]
        retiring(before, kept) && !kept.history.contains(c) && (before.records.contains_key(c)
            || !is_refused(kept, room)) && expecting(kept, after, c)
}

/// Some executed commands were retired. They are history, every phase a guard
/// reads is what it was, and so is what the next command on each key depends
/// on.
pub open spec fn retiring(before: Table, after: Table) -> bool {
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) ==> before.records.contains_key(c) && after.records[c]
            == before.records[c]
    &&& forall|c: CommandId| #[trigger]
        after.history.contains(c) <==> before.history.contains(c) || before.records.contains_key(c)
            && !after.records.contains_key(c)
    &&& forall|c: CommandId| #[trigger]
        before.records.contains_key(c) && !after.records.contains_key(c) ==> before.records[c].phase
            == Phase::Executed
    &&& forall|c: CommandId| #[trigger] after.phase_of(c) == before.phase_of(c)
    &&& forall|c: CommandId| #[trigger] after.decided_nothing(c) == before.decided_nothing(c)
    &&& forall|key: Seq<u8>| #[trigger] after.tails(key) == before.tails(key)
    &&& after.keys.dom() == before.keys.dom()
    &&& after.capacity == before.capacity
    &&& after.order == before.order
    &&& after.durable == before.durable
    &&& after.last == before.last
}

/// The last `bound` of `all`.
pub open spec fn last_of<T>(all: Seq<T>, bound: nat) -> Seq<T> {
    if all.len() <= bound {
        all
    } else {
        all.skip(all.len() - bound)
    }
}

/// The answer of `retire`: `c` is history and forgets nothing it is needed for.
pub open spec fn retired_one(
    before: Table,
    after: Table,
    c: CommandId,
    result: Result<(), RetireError>,
) -> bool {
    match result {
        Err(RetireError::Unknown) => !before.records.contains_key(c) && after == before,
        Err(RetireError::NotExecuted(phase)) => before.records.contains_key(c)
            && before.records[c].phase == phase && phase != Phase::Executed && after == before,
        Ok(()) => {
            &&& before.records.contains_key(c)
            &&& before.records[c].phase == Phase::Executed
            &&& after.records == before.records.remove(c)
            &&& retiring(before, after)
            &&& forgotten_on(before.keys, after.keys, before.records[c].keys@, c)
            &&& after.recent == match before.capacity {
                Some(capacity) => last_of(before.recent.push(c), capacity as nat),
                None => before.recent,
            }
            &&& after.tombstones == kept(before, before.tombstones.push(c))
        },
    }
}

pub open spec fn tail_of(table: Table) -> spec_fn(CommandId) -> bool {
    |c: CommandId| table.is_a_tail(c)
}

/// The tombstones that stay of `all`: the last ones, as many as the capacity,
/// and before them those of commands that are some key's latest.
pub open spec fn kept(table: Table, all: Seq<CommandId>) -> Seq<CommandId> {
    match table.capacity {
        Some(capacity) if all.len() > capacity => all.take(all.len() - capacity).filter(
            tail_of(table),
        ) + all.skip(all.len() - capacity),
        _ => all,
    }
}

/// `c` is released: it is out of every key's log, and where the next command
/// on a key was to depend on it, that one now depends on those of its
/// dependencies that the table still knows.
pub open spec fn released(before: Table, after: Table, c: CommandId) -> bool {
    let record = before.records[c];
    &&& after == (Table { records: before.records.remove(c), keys: after.keys, ..before })
    &&& after.keys.dom() == before.keys.dom()
    &&& forall|key: Seq<u8>| #[trigger]
        after.keys.contains_key(key) ==> if names(record.keys@, key) {
            &&& after.keys[key].log == before.keys[key].log.releasing(c)
            &&& forall|d: CommandId| #[trigger]
                after.keys[key].tails.contains(d) <==> {
                    ||| before.keys[key].tails.contains(d) && d != c
                    ||| before.keys[key].tails.contains(c) && record.deps@.contains(d) && d != c
                        && (before.records.contains_key(d) || before.history.contains(d))
                }
        } else {
            after.keys[key] == before.keys[key]
        }
}

/// Nothing in `records` can be retired.
pub open spec fn none_executed(records: Records) -> bool {
    forall|c: CommandId| #[trigger] records.contains_key(c) ==> records[c].phase != Phase::Executed
}

/// How much of the table `room` may take is taken.
pub open spec fn is_refused(table: Table, room: RelayRoom) -> bool {
    match room {
        RelayRoom::Admission => table.is_full(),
        RelayRoom::Reserve => table.is_over(),
        RelayRoom::Unbounded => false,
    }
}

/// What a key is once `c` is its latest command.
pub open spec fn followed(key: Key, c: CommandId, logged: bool) -> Key {
    Key {
        tails: seq![c],
        log: if logged {
            key.log.appended(c)
        } else {
            key.log.installed(c)
        },
    }
}

/// `c` is initialized over `before`: it depends on what the next command on
/// each of its keys was to depend on, all of it and nothing else, and is now
/// what the next one depends on.
pub open spec fn followed_all(
    before: Table,
    after: Table,
    c: CommandId,
    payload: Digest32,
    keys: Seq<Vec<u8>>,
    logged: bool,
    made: Initialized,
) -> bool {
    let record = after.records[c];
    &&& after == (Table { keys: after.keys, ..before.with(c, record) })
    &&& record.phase == Phase::PreAccept
    &&& record.payload == Some(payload)
    &&& record.keys@ == keys
    &&& record.synced_seq is None
    &&& record.deps@ == made.deps@
    &&& record.path == made.path
    &&& made.payload == payload
    &&& made.deps@.no_duplicates()
    &&& forall|d: CommandId| #[trigger]
        made.deps@.contains(d) <==> d != c && before.conflicts(keys, d)
    &&& followed_on(before.keys, after.keys, keys, c, logged)
    &&& paths_through(before, after, c, keys, logged, made.paths@)
    &&& paths_through(before, after, c, keys, logged, record.paths@)
    &&& combines(made.paths@, made.path)
}

/// `paths` is each key's path through `c`.
pub open spec fn paths_through(
    before: Table,
    after: Table,
    c: CommandId,
    keys: Seq<Vec<u8>>,
    logged: bool,
    paths: Seq<(Vec<u8>, Digest32)>,
) -> bool {
    &&& paths.len() == keys.len()
    &&& forall|i: int|
        0 <= i < keys.len() ==> {
            let key = (#[trigger] keys[i])@;
            &&& (#[trigger] paths[i]).0@ == key
            &&& paths[i].1 == if logged {
                before.key(key).log.path_through(c)
            } else {
                after.keys[key].log.head()
            }
        }
}

/// The answer of an initialization that may fill the table as `room` says.
pub open spec fn initializing(
    before: Table,
    after: Table,
    c: CommandId,
    payload: Digest32,
    keys: Seq<Vec<u8>>,
    room: RelayRoom,
    logged: bool,
    result: Result<Initialized, InitError>,
) -> bool {
    match result {
        Err(InitError::AlreadyInitialized) => after == before && before.initialized(c)
            && before.records[c].payload == Some(payload),
        Err(InitError::PayloadConflict) => after == before && before.initialized(c)
            && before.records[c].payload != Some(payload),
        Err(InitError::Backpressure) => {
            &&& !before.records.contains_key(c)
            &&& retiring(before, after)
            &&& is_refused(after, room)
            &&& none_executed(after.records)
        },
        Ok(made) => {
            &&& !before.initialized(c)
            &&& exists|kept: Table| #[trigger]
                retiring(before, kept) && (before.records.contains_key(c) || !is_refused(
                    kept,
                    room,
                )) && followed_all(kept, after, c, payload, keys, logged, made)
        },
    }
}

/// The answer of `accept`: the leader's order is adopted where each of `deps`
/// is accepted here, and a decided command keeps the one it was decided with.
pub open spec fn accepting(
    before: Table,
    after: Table,
    c: CommandId,
    deps: Seq<CommandId>,
    result: Result<(), GuardViolation>,
) -> bool {
    if before.has_reached(c, Phase::Commit) {
        result is Ok && after == before
    } else {
        &&& result is Ok <==> before.initialized(c) && before.all_reached(deps, Phase::Accept)
        &&& if result is Ok {
            &&& after == before.with(c, after.records[c])
            &&& after.records[c].deps@ == deps
            &&& after.records[c] == (CommandRecord {
                phase: Phase::Accept,
                deps: after.records[c].deps,
                ..before.records[c]
            })
        } else {
            after == before
        }
    }
}

/// The answer of `adopt`: `accept`, and the leader's path in the record.
pub open spec fn adopting(
    before: Table,
    after: Table,
    c: CommandId,
    deps: Seq<CommandId>,
    paths: Option<Seq<(Vec<u8>, Digest32)>>,
    path: Digest32,
    result: Result<(), GuardViolation>,
) -> bool {
    if before.has_reached(c, Phase::Commit) && !before.initialized(c) {
        result is Err && after == before
    } else {
        exists|accepted: Table| #[trigger]
            accepting(before, accepted, c, deps, result) && match result {
                Ok(()) => {
                    &&& after == accepted.with(c, after.records[c])
                    &&& after.records[c] == (CommandRecord {
                        path,
                        paths: after.records[c].paths,
                        ..accepted.records[c]
                    })
                    &&& same_paths(
                        match paths {
                            Some(paths) => paths,
                            None => accepted.records[c].paths@,
                        },
                        after.records[c].paths@,
                    )
                },
                _ => after == accepted,
            }
    }
}

/// The answer of `commit`.
pub open spec fn committing(
    before: Table,
    after: Table,
    c: CommandId,
    result: Result<(), GuardViolation>,
) -> bool {
    &&& result is Ok <==> before.initialized(c) && (before.has_reached(c, Phase::Commit)
        || before.all_reached(before.records[c].deps@, Phase::Commit))
    &&& after == if result is Ok && !before.has_reached(c, Phase::Commit) {
        before.with(c, CommandRecord { phase: Phase::Commit, ..before.records[c] })
    } else {
        before
    }
}

/// The answer of `execute`: only after all of its dependencies.
pub open spec fn executing(
    before: Table,
    after: Table,
    c: CommandId,
    result: Result<(), GuardViolation>,
) -> bool {
    &&& result is Ok <==> before.initialized(c) && (before.executed(c) || before.all_reached(
        before.records[c].deps@,
        Phase::Executed,
    ))
    &&& after == if result is Ok && !before.executed(c) {
        Table {
            order: before.noting(c),
            last: Some(c),
            ..before.with(c, CommandRecord { phase: Phase::Executed, ..before.records[c] })
        }
    } else {
        before
    }
}

/// What a durable execution of `c` leaves: executed, whatever the guards say.
pub open spec fn restoring(before: Table, after: Table, c: CommandId) -> bool {
    let noted = Table { order: before.noting(c), last: Some(c), ..before };
    after == if before.initialized(c) {
        noted.with(c, CommandRecord { phase: Phase::Executed, ..before.records[c] })
    } else {
        Table { records: before.records.remove(c), history: before.history.insert(c), ..noted }
    }
}

/// Another admission is bound to `c`, which is not decided.
pub open spec fn rebinding(
    before: Table,
    after: Table,
    c: CommandId,
    payload: Digest32,
    done: bool,
) -> bool {
    &&& done == (before.initialized(c) && rank(before.records[c].phase) <= rank(Phase::Accept))
    &&& after == if done {
        before.with(c, CommandRecord { payload: Some(payload), ..before.records[c] })
    } else {
        before
    }
}

/// `c`, which is not decided, is PRE-ACCEPT again and evidence of no path.
pub open spec fn demoting(before: Table, after: Table, c: CommandId, done: bool) -> bool {
    &&& done == (before.phase_of(c) == Some(Phase::PreAccept) || before.phase_of(c) == Some(
        Phase::Accept,
    ))
    &&& after == if done {
        before.with(
            c,
            CommandRecord {
                phase: Phase::PreAccept,
                path: Root::Demoted.digest(),
                ..before.records[c]
            },
        )
    } else {
        before
    }
}

/// The record of `c` is dropped if it is a placeholder.
pub open spec fn forgetting(before: Table, after: Table, c: CommandId, done: bool) -> bool {
    &&& done == (before.records.contains_key(c) && before.records[c].payload is None
        && before.records[c].phase == Phase::Start)
    &&& after == if done {
        Table { records: before.records.remove(c), ..before }
    } else {
        before
    }
}

/// The next command on `key` depends on all of `tails`, and its path starts
/// at a digest of them.
pub open spec fn anchoring(
    before: Table,
    after: Table,
    key: Seq<u8>,
    tails: Seq<CommandId>,
) -> bool {
    after == (Table {
        keys: before.keys.insert(
            key,
            Key { tails, log: Log::resumed(Root::Anchored(in_order(tails.to_set())).digest()) },
        ),
        ..before
    })
}

/// The digest that `paths` gives `key` first.
pub open spec fn first_for(paths: Seq<(Vec<u8>, Digest32)>, key: Seq<u8>) -> Option<Digest32>
    decreases paths.len(),
{
    if paths.len() == 0 {
        None
    } else {
        match first_for(paths.drop_last(), key) {
            Some(digest) => Some(digest),
            None => if paths.last().0@ == key {
                Some(paths.last().1)
            } else {
                None
            },
        }
    }
}

/// The digest that `paths` gives `key` last.
pub open spec fn last_for(paths: Seq<(Vec<u8>, Digest32)>, key: Seq<u8>) -> Option<Digest32>
    decreases paths.len(),
{
    if paths.len() == 0 {
        None
    } else if paths.last().0@ == key {
        Some(paths.last().1)
    } else {
        last_for(paths.drop_last(), key)
    }
}

pub open spec fn position_of(numbered_in: Option<Ballot>, seq: u64) -> Option<Position> {
    match numbered_in {
        Some(ballot) => Some(Position { ballot, seq }),
        None => None,
    }
}

/// `after` has `paths` in place of the paths it had for their keys.
pub open spec fn replaced(
    before: Seq<(Vec<u8>, Digest32)>,
    after: Seq<(Vec<u8>, Digest32)>,
    paths: Seq<(Vec<u8>, Digest32)>,
) -> bool {
    forall|key: Seq<u8>| #[trigger]
        first_for(after, key) == match last_for(paths, key) {
            Some(digest) => Some(digest),
            None => first_for(before, key),
        }
}

/// `key` once the leader's paths through `c` are known: its log is put on each
/// that is of `key`, now or once `c` is initialized.
pub open spec fn known_in(
    state: Key,
    paths: Seq<(Vec<u8>, Digest32)>,
    key: Seq<u8>,
    c: CommandId,
    position: Option<Position>,
    initialized: bool,
) -> Key
    decreases paths.len(),
{
    if paths.len() == 0 {
        state
    } else {
        let so_far = known_in(state, paths.drop_last(), key, c, position, initialized);
        let digest = paths.last().1;
        if paths.last().0@ != key {
            so_far
        } else if initialized {
            Key { log: so_far.log.synchronized(c, position, digest), ..so_far }
        } else {
            Key { log: so_far.log.holding(c, position, digest), ..so_far }
        }
    }
}

pub open spec fn known_on(
    before: Keys,
    after: Keys,
    paths: Seq<(Vec<u8>, Digest32)>,
    c: CommandId,
    position: Option<Position>,
    initialized: bool,
) -> bool {
    forall|key: Seq<u8>|
        {
            &&& #[trigger] after.contains_key(key) <==> before.contains_key(key) || paths_name(
                paths,
                key,
            )
            &&& after.contains_key(key) ==> after[key] == known_in(
                key_in(before, key),
                paths,
                key,
                c,
                position,
                initialized,
            )
        }
}

/// The same for a proposal of one's own, of the keys there are.
pub open spec fn synchronized_on(
    before: Keys,
    after: Keys,
    paths: Seq<(Vec<u8>, Digest32)>,
    c: CommandId,
    position: Option<Position>,
) -> bool {
    &&& after.dom() == before.dom()
    &&& forall|key: Seq<u8>| #[trigger]
        after.contains_key(key) ==> after[key] == known_in(
            before[key],
            paths,
            key,
            c,
            position,
            true,
        )
}

/// The leader's order of `c` is known: each key of `paths` has its log put on
/// the leader's path, now or once `c` is initialized, and the record names
/// the digests unless it has later ones. No tail moves.
pub open spec fn ordering(
    before: Table,
    after: Table,
    c: CommandId,
    seq: u64,
    numbered_in: Option<Ballot>,
    paths: Seq<(Vec<u8>, Digest32)>,
) -> bool {
    let record = before.records[c];
    &&& after == (Table { records: after.records, keys: after.keys, ..before })
    &&& known_on(
        before.keys,
        after.keys,
        paths,
        c,
        position_of(numbered_in, seq),
        before.initialized(c),
    )
    &&& if before.records.contains_key(c) && (record.synced_seq is None || seq
        >= record.synced_seq->0) {
        &&& after.records == before.records.insert(c, after.records[c])
        &&& after.records[c] == (CommandRecord {
            synced_seq: Some(seq),
            paths: after.records[c].paths,
            ..record
        })
        &&& replaced(record.paths@, after.records[c].paths@, paths)
    } else {
        after.records == before.records
    }
}

/// A leader puts its own logs on the paths of its proposal.
pub open spec fn synchronizing(before: Table, after: Table, c: CommandId, at: Position) -> bool {
    if before.records.contains_key(c) {
        &&& after == (Table { keys: after.keys, ..before })
        &&& synchronized_on(before.keys, after.keys, before.records[c].paths@, c, Some(at))
    } else {
        after == before
    }
}

/// A closure step's answer, as the table gives it.
pub open spec fn closure_stepped(
    graph: Graph,
    deps: Seq<CommandId>,
    root: CommandId,
    result: Result<ClosureProgress, GuardViolation>,
) -> bool {
    match result {
        Ok(progress) => stepped(graph, deps, root, Ok(progress)),
        Err(GuardViolation::DependencyUnknown { dep }) => stepped(graph, deps, root, Err(dep)),
        Err(_) => false,
    }
}

/// `c` is an initialized command on `key`.
pub open spec fn keyed(records: Records, key: Seq<u8>, c: CommandId) -> bool {
    &&& records.contains_key(c)
    &&& records[c].payload is Some
    &&& names(records[c].keys@, key)
}

/// `c` is one that no command on `key` depends on.
pub open spec fn keyed_last(records: Records, key: Seq<u8>, c: CommandId) -> bool {
    &&& keyed(records, key, c)
    &&& forall|d: CommandId| #[trigger] keyed(records, key, d) ==> !records[d].deps@.contains(c)
}

/// Where `key` resumes after a restart: at the last of its commands by
/// identity that no other depends on, at the path its record holds.
pub open spec fn resumes(records: Records, key: Seq<u8>, state: Key) -> bool {
    if state.tails.len() == 0 {
        &&& forall|c: CommandId| !#[trigger] keyed_last(records, key, c)
        &&& state.log == Log::resumed(Root::Empty.digest())
    } else {
        let last = state.tails[0];
        &&& state.tails.len() == 1
        &&& keyed_last(records, key, last)
        &&& forall|c: CommandId| #[trigger]
            keyed_last(records, key, c) ==> c == last || c.cmp_spec(&last) is Less
        &&& state.log == Log::resumed(
            match first_for(records[last].paths@, key) {
                Some(digest) => digest,
                None => Root::Empty.digest(),
            },
        )
    }
}

/// `rows` as a map, the last row of a command's.
pub open spec fn rows_held(rows: Seq<(CommandId, CommandRecord)>) -> Records
    decreases rows.len(),
{
    if rows.len() == 0 {
        Map::empty()
    } else {
        rows_held(rows.drop_last()).insert(rows.last().0, rows.last().1)
    }
}

/// Every key that a command names resumes, and no other is there.
pub open spec fn keys_resume(records: Records, keys: Keys) -> bool {
    forall|key: Seq<u8>|
        {
            &&& #[trigger] keys.contains_key(key) <==> exists|c: CommandId| #[trigger]
                keyed(records, key, c)
            &&& keys.contains_key(key) ==> resumes(records, key, keys[key])
        }
}

impl Table {
    /// The table that a restart makes of its dependency rows.
    pub open spec fn is_restored(
        self,
        capacity: Option<usize>,
        rows: Seq<(CommandId, CommandRecord)>,
    ) -> bool {
        &&& self == (Table { records: rows_held(rows), keys: self.keys, ..Table::none(capacity) })
        &&& keys_resume(self.records, self.keys)
    }
}

/// How many hold their payload and are not executed, with another record of
/// one.
pub proof fn lemma_open_insert(records: Records, c: CommandId, record: CommandRecord)
    ensures
        open_in(records.insert(c, record)).len() == open_in(records).len() - (if is_open(
            records,
            c,
        ) {
            1int
        } else {
            0
        }) + (if is_open(records.insert(c, record), c) {
            1int
        } else {
            0
        }),
        is_open(records, c) ==> open_in(records).len() > 0,
        open_in(records).len() <= records.len(),
{
    let after = records.insert(c, record);
    let rest = open_in(records).remove(c);
    assert(open_in(after) =~= if is_open(after, c) {
        rest.insert(c)
    } else {
        rest
    });
    vstd::set_lib::lemma_len_subset(open_in(records), records.dom());
}

pub proof fn lemma_open_remove(records: Records, c: CommandId)
    ensures
        open_in(records.remove(c)).len() == open_in(records).len() - (if is_open(records, c) {
            1int
        } else {
            0
        }),
        is_open(records, c) ==> open_in(records).len() > 0,
        open_in(records).len() <= records.len(),
{
    assert(open_in(records.remove(c)) =~= open_in(records).remove(c));
    if is_open(records, c) {
        assert(open_in(records).contains(c));
    }
    vstd::set_lib::lemma_len_subset(open_in(records), records.dom());
}

/// The ready and the waiting stay what they are where no command is decided
/// or executed.
pub(in crate::commands) proof fn lemma_index_kept(before: CommandTable, after: CommandTable)
    requires
        after.ready == before.ready,
        after.waiting == before.waiting,
        forall|c: CommandId| #[trigger] after@.executed(c) == before@.executed(c),
        forall|c: CommandId| #[trigger] after@.committed(c) == before@.committed(c),
        forall|c: CommandId| #[trigger]
            after@.committed(c) ==> after@.records[c].deps@ == before@.records[c].deps@,
        forall|c: CommandId| #[trigger] before.ready@.contains(c) ==> before@.is_ready(c),
        forall|c: CommandId| #[trigger] before@.records.contains_key(c) ==> before.placed(c),
    ensures
        forall|c: CommandId| #[trigger] after.ready@.contains(c) ==> after@.is_ready(c),
        forall|c: CommandId| #[trigger] after@.records.contains_key(c) ==> after.placed(c),
{
    assert forall|c: CommandId| #[trigger] after.ready@.contains(c) implies after@.is_ready(c) by {
        assert(before@.is_ready(c));
        assert(after@.committed(c) == before@.committed(c));
        assert forall|d: CommandId| #[trigger]
            after@.records[c].deps@.contains(d) implies after@.has_reached(d, Phase::Executed) by {
            assert(before@.has_reached(d, Phase::Executed));
            assert(before@.executed(d));
            assert(after@.executed(d) == before@.executed(d));
        }
    }
    assert forall|c: CommandId| #[trigger] after@.records.contains_key(c) implies after.placed(
        c,
    ) by {
        if after@.committed(c) {
            assert(before@.committed(c));
            assert(before@.records.contains_key(c));
            if !after.ready@.contains(c) {
                let d = choose|d: CommandId| #[trigger]
                    waits_on(before.waiting@, before@.records, before@.history, c, d, None);
                assert(after@.executed(d) == before@.executed(d));
                assert(waits_on(after.waiting@, after@.records, after@.history, c, d, None));
            }
        }
    }
}

// Reading the records.
pub open spec fn in_phase(records: Records, c: CommandId, phase: Phase) -> bool {
    records.contains_key(c) && records[c].phase == phase
}

pub proof fn lemma_rows_held(rows: Seq<(CommandId, CommandRecord)>)
    ensures
        rows_held(rows).len() <= rows.len(),
        forall|c: CommandId| #[trigger]
            rows_held(rows).contains_key(c) <==> exists|i: int|
                0 <= i < rows.len() && (#[trigger] rows[i]).0 == c,
        forall|c: CommandId| #[trigger]
            rows_held(rows).contains_key(c) ==> exists|i: int|
                0 <= i < rows.len() && #[trigger] rows[i] == (c, rows_held(rows)[c]),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let less = rows.drop_last();
        lemma_rows_held(less);
        assert forall|c: CommandId| #[trigger] rows_held(rows).contains_key(c) implies exists|
            i: int,
        |
            0 <= i < rows.len() && #[trigger] rows[i] == (c, rows_held(rows)[c]) by {
            if c == rows.last().0 {
                assert(rows[rows.len() - 1] == (c, rows_held(rows)[c]));
            } else {
                assert(rows_held(less).contains_key(c));
                let i = choose|i: int|
                    0 <= i < less.len() && #[trigger] less[i] == (c, rows_held(less)[c]);
                assert(rows[i] == (c, rows_held(rows)[c]));
            }
        }
        assert forall|c: CommandId| #[trigger]
            rows_held(rows).contains_key(c) <==> exists|i: int|
                0 <= i < rows.len() && (#[trigger] rows[i]).0 == c by {
            if rows_held(rows).contains_key(c) {
                if c == rows.last().0 {
                    assert(rows[rows.len() - 1].0 == c);
                } else {
                    let i = choose|i: int| 0 <= i < less.len() && (#[trigger] less[i]).0 == c;
                    assert(rows[i].0 == c);
                }
            }
            if exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == c {
                let i = choose|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == c;
                if i < less.len() {
                    assert(less[i].0 == c);
                }
            }
        }
    }
}

/// The next slot is of a command not read yet.
pub(in crate::commands) proof fn lemma_slot_read(slab: CommandSlab, at: int)
    requires
        slab.inv(),
        0 <= at < slab.slots@.len(),
    ensures
        rows_held(slab.slots@.take(at + 1)) == rows_held(slab.slots@.take(at)).insert(
            slab.slots@[at].0,
            slab.slots@[at].1,
        ),
        !rows_held(slab.slots@.take(at)).contains_key(slab.slots@[at].0),
        rows_held(slab.slots@.take(at)).len() <= at,
        slab.slots@.len() == slab@.len(),
{
    let read = slab.slots@.take(at);
    assert(slab.slots@.take(at + 1).drop_last() =~= read);
    lemma_rows_held(read);
    lemma_slab_len(slab);
    if rows_held(read).contains_key(slab.slots@[at].0) {
        let i = choose|i: int| 0 <= i < read.len() && (#[trigger] read[i]).0 == slab.slots@[at].0;
        assert(slab.index@[slab.slots@[i].0] == i);
        assert(slab.index@[slab.slots@[at].0] == at);
    }
}

/// All the slots read are the records.
pub(in crate::commands) proof fn lemma_slots_are_rows(slab: CommandSlab)
    requires
        slab.inv(),
    ensures
        rows_held(slab.slots@.take(slab.slots@.len() as int)) == slab@,
{
    lemma_some_slots(slab, slab.slots@.len() as int);
    let read = slab.slots@.take(slab.slots@.len() as int);
    assert forall|c: CommandId| #[trigger] slab@.contains_key(c) implies rows_held(
        read,
    ).contains_key(c) by {
        lemma_rows_held(read);
        assert(read[slab.index@[c] as int].0 == c);
    }
    assert(rows_held(read) =~= slab@);
}

proof fn lemma_some_slots(slab: CommandSlab, at: int)
    requires
        slab.inv(),
        0 <= at <= slab.slots@.len(),
    ensures
        rows_held(slab.slots@.take(at)).submap_of(slab@),
    decreases at,
{
    if at > 0 {
        lemma_some_slots(slab, at - 1);
        lemma_slot_read(slab, at - 1);
        let (c, record) = slab.slots@[at - 1];
        let read = rows_held(slab.slots@.take(at - 1));
        assert(slab.index@.contains_key(c));
        assert(slab@.contains_key(c) && slab@[c] == record);
        assert(slab.slots@.take(at - 1 + 1) == slab.slots@.take(at));
        assert(rows_held(slab.slots@.take(at)) == read.insert(c, record));
        assert forall|d: CommandId| #[trigger]
            read.insert(c, record).contains_key(d) implies slab@.contains_key(d) && slab@[d]
            == read.insert(c, record)[d] by {
            if d != c {
                assert(read.contains_key(d));
            }
        }
    } else {
        assert(rows_held(slab.slots@.take(0)) == Map::<CommandId, CommandRecord>::empty());
    }
}

// The conflict index of the records.
/// Some command of `members` depends on `d`.
pub open spec fn is_depended(records: Records, members: Seq<CommandId>, d: CommandId) -> bool {
    exists|c: CommandId| #[trigger] members.contains(c) && records[c].deps@.contains(d)
}

pub proof fn lemma_depended_push(records: Records, members: Seq<CommandId>, c: CommandId)
    ensures
        forall|d: CommandId| #[trigger]
            is_depended(records, members.push(c), d) <==> is_depended(records, members, d)
                || records[c].deps@.contains(d),
{
    let more = members.push(c);
    lemma_listed_push(members, c);
    assert forall|d: CommandId| #[trigger]
        is_depended(records, more, d) <==> is_depended(records, members, d)
            || records[c].deps@.contains(d) by {
        if is_depended(records, more, d) {
            let x = choose|x: CommandId| #[trigger]
                more.contains(x) && records[x].deps@.contains(d);
            assert(members.contains(x) || x == c);
        }
        if is_depended(records, members, d) {
            let x = choose|x: CommandId| #[trigger]
                members.contains(x) && records[x].deps@.contains(d);
            assert(more.contains(x));
        }
        assert(more.contains(c));
    }
}

/// The last of `members` that none of them depends on is where the key
/// resumes.
pub proof fn lemma_resumes(records: Records, key: Seq<u8>, members: Seq<CommandId>, state: Key)
    requires
        forall|c: CommandId| #[trigger] members.contains(c) <==> keyed(records, key, c),
        state.tails.len() <= 1,
        state.tails.len() == 0 ==> state.log == Log::resumed(Root::Empty.digest()) && forall|
            c: CommandId,
        | #[trigger]
            members.contains(c) ==> is_depended(records, members, c),
        state.tails.len() == 1 ==> {
            let last = state.tails[0];
            &&& members.contains(last) && !is_depended(records, members, last)
            &&& forall|c: CommandId| #[trigger]
                members.contains(c) ==> is_depended(records, members, c) || c == last || c.cmp_spec(
                    &last,
                ) is Less
            &&& state.log == Log::resumed(
                match first_for(records[last].paths@, key) {
                    Some(digest) => digest,
                    None => Root::Empty.digest(),
                },
            )
        },
    ensures
        resumes(records, key, state),
{
    assert forall|c: CommandId| #[trigger]
        keyed_last(records, key, c) <==> members.contains(c) && !is_depended(
            records,
            members,
            c,
        ) by {
        if keyed_last(records, key, c) {
            assert(members.contains(c));
            if is_depended(records, members, c) {
                let d = choose|d: CommandId| #[trigger]
                    members.contains(d) && records[d].deps@.contains(c);
                assert(keyed(records, key, d));
            }
        }
        if members.contains(c) && !is_depended(records, members, c) {
            assert forall|d: CommandId| #[trigger]
                keyed(records, key, d) implies !records[d].deps@.contains(c) by {
                assert(members.contains(d));
            }
        }
    }
}

pub type Members = Map<Seq<u8>, Vec<CommandId>>;

/// `c` is among the members of `key`.
pub open spec fn listed(members: Members, key: Seq<u8>, c: CommandId) -> bool {
    members.contains_key(key) && members[key]@.contains(c)
}

/// `c` is a member of each of `keys` too.
pub open spec fn joined(before: Members, after: Members, c: CommandId, keys: Seq<Vec<u8>>) -> bool {
    &&& forall|key: Seq<u8>| #[trigger]
        after.contains_key(key) <==> before.contains_key(key) || names(keys, key)
    &&& forall|key: Seq<u8>, x: CommandId| #[trigger]
        listed(after, key, x) <==> listed(before, key, x) || x == c && names(keys, key)
}

pub proof fn lemma_joined_one_more(
    first: Members,
    before: Members,
    after: Members,
    c: CommandId,
    keys: Seq<Vec<u8>>,
    at: int,
)
    requires
        0 <= at < keys.len(),
        joined(first, before, c, keys.take(at)),
        after =~= before.insert(keys[at]@, after[keys[at]@]),
        after[keys[at]@]@ =~= if before.contains_key(keys[at]@) {
            before[keys[at]@]@.push(c)
        } else {
            seq![c]
        },
    ensures
        joined(first, after, c, keys.take(at + 1)),
{
    lemma_names_push(keys, at);
    let here = keys[at]@;
    assert forall|key: Seq<u8>, x: CommandId| #[trigger]
        listed(after, key, x) <==> listed(first, key, x) || x == c && names(
            keys.take(at + 1),
            key,
        ) by {
        assert(listed(before, key, x) <==> listed(first, key, x) || x == c && names(
            keys.take(at),
            key,
        ));
        if key == here {
            if before.contains_key(here) {
                lemma_push_contains(before[here]@, c, x);
            } else {
                lemma_push_contains(Seq::empty(), c, x);
                assert(seq![c] =~= Seq::empty().push(c));
            }
        }
    }
}

/// `members` holds each key's commands, and no key without one.
pub open spec fn groups(records: Records, members: Members) -> bool {
    &&& forall|key: Seq<u8>| #[trigger] members.contains_key(key) ==> members[key]@.len() > 0
    &&& forall|key: Seq<u8>, c: CommandId| #[trigger]
        listed(members, key, c) <==> keyed(records, key, c)
}

pub proof fn lemma_grouped(
    records: Records,
    c: CommandId,
    record: CommandRecord,
    before: Members,
    after: Members,
)
    requires
        groups(records, before),
        !records.contains_key(c),
        if record.payload is Some {
            joined(before, after, c, record.keys@)
        } else {
            after == before
        },
    ensures
        groups(records.insert(c, record), after),
{
    let more = records.insert(c, record);
    assert forall|key: Seq<u8>, x: CommandId| #[trigger]
        listed(after, key, x) <==> keyed(more, key, x) by {
        assert(listed(before, key, x) <==> keyed(records, key, x));
    }
    assert forall|key: Seq<u8>| #[trigger] after.contains_key(key) implies after[key]@.len()
        > 0 by {
        if before.contains_key(key) {
            assert(before[key]@.contains(before[key]@[0]));
            assert(listed(before, key, before[key]@[0]));
            assert(listed(after, key, before[key]@[0]));
        } else {
            assert(listed(after, key, c));
        }
    }
}

pub type Entries = Seq<(Vec<u8>, Vec<CommandId>)>;

pub open spec fn entry_names(entries: Entries, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < entries.len() && (#[trigger] entries[i]).0@ == key
}

/// The same of the map's entries.
pub open spec fn entries_group(records: Records, entries: Entries) -> bool {
    &&& forall|i: int, j: int|
        0 <= i < j < entries.len() ==> (#[trigger] entries[i]).0@ != (#[trigger] entries[j]).0@
    &&& forall|i: int, c: CommandId|
        0 <= i < entries.len() ==> (#[trigger] entries[i].1@.contains(c) <==> keyed(
            records,
            entries[i].0@,
            c,
        ))
    &&& forall|key: Seq<u8>| #[trigger]
        entry_names(entries, key) <==> exists|c: CommandId| #[trigger] keyed(records, key, c)
}

pub proof fn lemma_entries_group(records: Records, members: Members, entries: Entries)
    requires
        groups(records, members),
        forall|i: int, j: int|
            0 <= i < j < entries.len() ==> (#[trigger] entries[i]).0@ != (#[trigger] entries[j]).0@,
        forall|i: int|
            0 <= i < entries.len() ==> members.contains_key((#[trigger] entries[i]).0@)
                && members[entries[i].0@] == entries[i].1,
        forall|key: Seq<u8>| #[trigger]
            members.contains_key(key) ==> exists|i: int|
                0 <= i < entries.len() && (#[trigger] entries[i]).0@ == key,
    ensures
        entries_group(records, entries),
{
    assert forall|i: int, c: CommandId| 0 <= i < entries.len() implies (
    #[trigger] entries[i].1@.contains(c) <==> keyed(records, entries[i].0@, c)) by {
        assert(members.contains_key(entries[i].0@));
        assert(listed(members, entries[i].0@, c) <==> keyed(records, entries[i].0@, c));
    }
    assert forall|key: Seq<u8>| #[trigger]
        entry_names(entries, key) <==> exists|c: CommandId| #[trigger] keyed(records, key, c) by {
        if entry_names(entries, key) {
            let i = choose|i: int| 0 <= i < entries.len() && (#[trigger] entries[i]).0@ == key;
            assert(members.contains_key(key));
            let c = members[key]@[0];
            assert(members[key]@.contains(c));
            assert(listed(members, key, c));
            assert(keyed(records, key, c));
        }
        if exists|c: CommandId| #[trigger] keyed(records, key, c) {
            let c = choose|c: CommandId| #[trigger] keyed(records, key, c);
            assert(listed(members, key, c));
        }
    }
}

pub proof fn lemma_entry_read(records: Records, entries: Entries, at: int)
    requires
        0 <= at < entries.len(),
        entries_group(records, entries),
    ensures
        forall|key: Seq<u8>| #[trigger]
            entry_names(entries.take(at + 1), key) <==> entry_names(entries.take(at), key) || key
                == entries[at].0@,
        forall|c: CommandId| #[trigger]
            entries[at].1@.contains(c) <==> keyed(records, entries[at].0@, c),
{
    let (read, more) = (entries.take(at), entries.take(at + 1));
    assert forall|key: Seq<u8>| #[trigger]
        entry_names(more, key) <==> entry_names(read, key) || key == entries[at].0@ by {
        if entry_names(more, key) {
            let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i]).0@ == key;
            assert(i < at ==> read[i].0@ == key);
        }
        if entry_names(read, key) {
            let i = choose|i: int| 0 <= i < read.len() && (#[trigger] read[i]).0@ == key;
            assert(more[i].0@ == key);
        }
        assert(more[at] == entries[at]);
    }
}

// The records of one key that are decided.
pub open spec fn committed_on(records: Records, key: Seq<u8>, c: CommandId) -> bool {
    in_phase(records, c, Phase::Commit) && names(records[c].keys@, key)
}

pub open spec fn commit_depends(records: Records, key: Seq<u8>, d: CommandId) -> bool {
    exists|c: CommandId| #[trigger] committed_on(records, key, c) && records[c].deps@.contains(d)
}

pub proof fn lemma_commit_depends(
    records: Records,
    key: Seq<u8>,
    c: CommandId,
    record: CommandRecord,
)
    requires
        !records.contains_key(c),
    ensures
        ({
            let here = record.phase == Phase::Commit && names(record.keys@, key);
            let more = records.insert(c, record);
            &&& forall|x: CommandId| #[trigger]
                committed_on(more, key, x) <==> committed_on(records, key, x) || x == c && here
            &&& forall|d: CommandId| #[trigger]
                commit_depends(more, key, d) <==> commit_depends(records, key, d) || here
                    && record.deps@.contains(d)
        }),
{
    let here = record.phase == Phase::Commit && names(record.keys@, key);
    let more = records.insert(c, record);
    assert forall|x: CommandId| #[trigger]
        committed_on(more, key, x) <==> committed_on(records, key, x) || x == c && here by {}
    assert forall|d: CommandId| #[trigger]
        commit_depends(more, key, d) <==> commit_depends(records, key, d) || here
            && record.deps@.contains(d) by {
        if commit_depends(more, key, d) {
            let x = choose|x: CommandId| #[trigger]
                committed_on(more, key, x) && more[x].deps@.contains(d);
            assert(x != c ==> committed_on(records, key, x) && records[x].deps@.contains(d));
        }
        if commit_depends(records, key, d) {
            let x = choose|x: CommandId| #[trigger]
                committed_on(records, key, x) && records[x].deps@.contains(d);
            assert(committed_on(more, key, x) && more[x].deps@.contains(d));
        }
        if here && record.deps@.contains(d) {
            assert(committed_on(more, key, c) && more[c].deps@.contains(d));
        }
    }
}

// Sequences of commands.
pub proof fn lemma_skip_next<T>(all: Seq<T>, at: int)
    requires
        0 <= at < all.len(),
    ensures
        forall|x: T| #[trigger]
            all.skip(at).contains(x) <==> x == all[at] || all.skip(at + 1).contains(x),
{
    let (now, next) = (all.skip(at), all.skip(at + 1));
    assert forall|x: T| #[trigger] now.contains(x) <==> x == all[at] || next.contains(x) by {
        if now.contains(x) {
            let i = choose|i: int| 0 <= i < now.len() && now[i] == x;
            assert(i > 0 ==> next[i - 1] == x);
        }
        if next.contains(x) {
            let i = choose|i: int| 0 <= i < next.len() && next[i] == x;
            assert(now[i + 1] == x);
        }
        assert(now[0] == all[at]);
    }
}

pub proof fn lemma_skip_unique<T>(all: Seq<T>, at: int)
    requires
        0 <= at < all.len(),
        all.no_duplicates(),
    ensures
        !all.skip(at + 1).contains(all[at]),
{
    let next = all.skip(at + 1);
    if next.contains(all[at]) {
        let i = choose|i: int| 0 <= i < next.len() && next[i] == all[at];
        assert(all[at + 1 + i] == all[at]);
    }
}

pub proof fn lemma_not_taken<T>(all: Seq<T>, at: int)
    requires
        0 <= at < all.len(),
        all.no_duplicates(),
    ensures
        !all.take(at).contains(all[at]),
{
    let read = all.take(at);
    if read.contains(all[at]) {
        let i = choose|i: int| 0 <= i < read.len() && read[i] == all[at];
        assert(all[i] == all[at]);
    }
}

pub proof fn lemma_listed_push(all: Seq<CommandId>, c: CommandId)
    ensures
        forall|x: CommandId| #[trigger] all.push(c).contains(x) <==> all.contains(x) || x == c,
        all.push(c).to_set() == all.to_set().insert(c),
        all.no_duplicates() && !all.contains(c) ==> all.push(c).no_duplicates(),
{
    assert forall|x: CommandId| #[trigger]
        all.push(c).contains(x) <==> all.contains(x) || x == c by {
        lemma_push_contains(all, c, x);
    }
    assert(all.push(c).to_set() =~= all.to_set().insert(c));
    if all.no_duplicates() && !all.contains(c) {
        let more = all.push(c);
        assert forall|i: int, j: int|
            0 <= i < more.len() && 0 <= j < more.len() && i != j implies more[i] != more[j] by {
            assert(i < all.len() ==> all.contains(more[i]));
            assert(j < all.len() ==> all.contains(more[j]));
        }
    }
}

/// A sort loses no command and makes none.
pub proof fn lemma_same_listed(before: Seq<CommandId>, after: Seq<CommandId>)
    requires
        before.to_multiset() == after.to_multiset(),
    ensures
        forall|c: CommandId| #[trigger] after.contains(c) <==> before.contains(c),
        before.no_duplicates() ==> after.no_duplicates(),
        after.to_set() == before.to_set(),
{
    broadcast use vstd::seq_lib::group_to_multiset_ensures;

    assert forall|c: CommandId| #[trigger] after.contains(c) <==> before.contains(c) by {
        assert(before.to_multiset().count(c) == after.to_multiset().count(c));
        assert(before.contains(c) <==> before.to_multiset().count(c) > 0);
    }
    assert(after.to_set() =~= before.to_set());
    if before.no_duplicates() {
        before.lemma_multiset_has_no_duplicates();
        after.lemma_multiset_has_no_duplicates_conv();
    }
}

pub proof fn lemma_listed_append(a: Seq<CommandId>, b: Seq<CommandId>)
    ensures
        forall|c: CommandId| #[trigger] (a + b).contains(c) <==> a.contains(c) || b.contains(c),
        a.no_duplicates() && b.no_duplicates() && (forall|c: CommandId| #[trigger]
            a.contains(c) ==> !b.contains(c)) ==> (a + b).no_duplicates(),
{
    let both = a + b;
    assert forall|c: CommandId| #[trigger] both.contains(c) <==> a.contains(c) || b.contains(c) by {
        if both.contains(c) {
            let i = choose|i: int| 0 <= i < both.len() && both[i] == c;
            if i < a.len() {
                assert(a[i] == c);
            } else {
                assert(b[i - a.len()] == c);
            }
        }
        if a.contains(c) {
            let i = choose|i: int| 0 <= i < a.len() && a[i] == c;
            assert(both[i] == c);
        }
        if b.contains(c) {
            let i = choose|i: int| 0 <= i < b.len() && b[i] == c;
            assert(both[a.len() + i] == c);
        }
    }
    if a.no_duplicates() && b.no_duplicates() && (forall|c: CommandId| #[trigger]
        a.contains(c) ==> !b.contains(c)) {
        assert forall|i: int, j: int|
            0 <= i < both.len() && 0 <= j < both.len() && i != j implies both[i] != both[j] by {
            assert(i < a.len() ==> a.contains(both[i]));
            assert(j < a.len() ==> a.contains(both[j]));
            assert(i >= a.len() ==> b.contains(both[i]) && b[i - a.len()] == both[i]);
            assert(j >= a.len() ==> b.contains(both[j]) && b[j - a.len()] == both[j]);
        }
    }
}

pub proof fn lemma_first_leaves(all: Seq<CommandId>)
    requires
        all.len() > 0,
        all.no_duplicates(),
    ensures
        all.skip(1).to_set() == all.to_set().remove(all[0]),
        all.skip(1).no_duplicates(),
        all.drop_first() == all.skip(1),
{
    lemma_skip_next(all, 0);
    lemma_skip_unique(all, 0);
    assert(all.skip(0) =~= all);
    assert(all.skip(1).to_set() =~= all.to_set().remove(all[0]));
    assert(all.drop_first() =~= all.skip(1));
}

// Paths by key.
pub proof fn lemma_first_taken(paths: Seq<(Vec<u8>, Digest32)>, at: int, key: Seq<u8>)
    requires
        0 <= at <= paths.len(),
        first_for(paths.take(at), key) is Some,
    ensures
        first_for(paths, key) == first_for(paths.take(at), key),
    decreases paths.len(),
{
    if at == paths.len() {
        assert(paths.take(at) =~= paths);
    } else {
        assert(paths.drop_last().take(at) =~= paths.take(at));
        lemma_first_taken(paths.drop_last(), at, key);
    }
}

proof fn lemma_first_none(paths: Seq<(Vec<u8>, Digest32)>, key: Seq<u8>)
    requires
        forall|j: int| 0 <= j < paths.len() ==> (#[trigger] paths[j]).0@ != key,
    ensures
        first_for(paths, key) is None,
    decreases paths.len(),
{
    if paths.len() > 0 {
        assert forall|j: int| 0 <= j < paths.len() - 1 implies (#[trigger] paths.drop_last()[j]).0@
            != key by {
            assert(paths[j].0@ != key);
        }
        lemma_first_none(paths.drop_last(), key);
        assert(paths[paths.len() - 1].0@ != key);
    }
}

/// The first path of `key`, at `at` or past the end, is changed.
pub proof fn lemma_first_set(
    paths: Seq<(Vec<u8>, Digest32)>,
    at: int,
    key: Seq<u8>,
    digest: Digest32,
)
    requires
        0 <= at <= paths.len(),
        forall|j: int| 0 <= j < at ==> (#[trigger] paths[j]).0@ != key,
    ensures
        at < paths.len() && paths[at].0@ == key ==> forall|other: Seq<u8>| #[trigger]
            first_for(paths.update(at, (paths[at].0, digest)), other) == if other == key {
                Some(digest)
            } else {
                first_for(paths, other)
            },
        at == paths.len() ==> forall|named: Vec<u8>, other: Seq<u8>|
            named@ == key ==> #[trigger] first_for(paths.push((named, digest)), other) == if other
                == key {
                Some(digest)
            } else {
                first_for(paths, other)
            },
    decreases paths.len(),
{
    if at == paths.len() {
        lemma_first_none(paths, key);
        assert forall|named: Vec<u8>, other: Seq<u8>| named@ == key implies #[trigger] first_for(
            paths.push((named, digest)),
            other,
        ) == if other == key {
            Some(digest)
        } else {
            first_for(paths, other)
        } by {
            assert(paths.push((named, digest)).drop_last() =~= paths);
        }
    } else if paths[at].0@ == key {
        let less = paths.drop_last();
        let after = paths.update(at, (paths[at].0, digest));
        if at == less.len() {
            lemma_first_none(less, key);
            assert(after.drop_last() =~= less);
        } else {
            assert forall|j: int| 0 <= j < at implies (#[trigger] less[j]).0@ != key by {
                assert(paths[j].0@ != key);
            }
            lemma_first_set(less, at, key, digest);
            assert(less[at] == paths[at]);
            assert(after.drop_last() =~= less.update(at, (less[at].0, digest)));
        }
        assert forall|other: Seq<u8>| #[trigger]
            first_for(after, other) == if other == key {
                Some(digest)
            } else {
                first_for(paths, other)
            } by {
            assert(first_for(after.drop_last(), other) == if other == key && at < less.len() {
                Some(digest)
            } else {
                first_for(less, other)
            });
        }
    }
}

// What a new command depends on.
/// One more key named.
pub proof fn lemma_names_push(keys: Seq<Vec<u8>>, at: int)
    requires
        0 <= at < keys.len(),
    ensures
        forall|key: Seq<u8>| #[trigger]
            names(keys.take(at + 1), key) <==> names(keys.take(at), key) || key == keys[at]@,
{
    let (read, more) = (keys.take(at), keys.take(at + 1));
    assert forall|key: Seq<u8>| #[trigger]
        names(more, key) <==> names(read, key) || key == keys[at]@ by {
        if names(more, key) {
            let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i])@ == key;
            assert(i < at ==> read[i]@ == key);
        }
        if names(read, key) {
            let i = choose|i: int| 0 <= i < read.len() && (#[trigger] read[i])@ == key;
            assert(more[i]@ == key);
        }
        assert(more[at] == keys[at]);
    }
}

proof fn lemma_nothing_known(
    state: Key,
    paths: Seq<(Vec<u8>, Digest32)>,
    key: Seq<u8>,
    c: CommandId,
    position: Option<Position>,
    initialized: bool,
)
    requires
        !paths_name(paths, key),
    ensures
        known_in(state, paths, key, c, position, initialized) == state,
    decreases paths.len(),
{
    if paths.len() > 0 {
        let less = paths.drop_last();
        assert(paths[paths.len() - 1].0@ != key);
        assert(!paths_name(less, key)) by {
            if paths_name(less, key) {
                let i = choose|i: int| 0 <= i < less.len() && (#[trigger] less[i]).0@ == key;
                assert(paths[i].0@ == key);
            }
        }
        lemma_nothing_known(state, less, key, c, position, initialized);
    }
}

/// One more path read is one more that `key` may learn.
pub proof fn lemma_known_next(
    paths: Seq<(Vec<u8>, Digest32)>,
    at: int,
    c: CommandId,
    position: Option<Position>,
    initialized: bool,
)
    requires
        0 <= at < paths.len(),
    ensures
        forall|state: Key, key: Seq<u8>| #[trigger]
            known_in(state, paths.take(at + 1), key, c, position, initialized) == if paths[at].0@
                == key {
                let so_far = known_in(state, paths.take(at), key, c, position, initialized);
                Key {
                    log: if initialized {
                        so_far.log.synchronized(c, position, paths[at].1)
                    } else {
                        so_far.log.holding(c, position, paths[at].1)
                    },
                    ..so_far
                }
            } else {
                known_in(state, paths.take(at), key, c, position, initialized)
            },
        forall|state: Key, key: Seq<u8>|
            !paths_name(paths.take(at), key) ==> #[trigger] known_in(
                state,
                paths.take(at),
                key,
                c,
                position,
                initialized,
            ) == state,
{
    assert forall|state: Key, key: Seq<u8>|
        !paths_name(paths.take(at), key) implies #[trigger] known_in(
        state,
        paths.take(at),
        key,
        c,
        position,
        initialized,
    ) == state by {
        lemma_nothing_known(state, paths.take(at), key, c, position, initialized);
    }
    assert(paths.take(at + 1).drop_last() =~= paths.take(at));
    assert(paths.take(at + 1).last() == paths[at]);
}

pub proof fn lemma_forgotten_next(named: Seq<Vec<u8>>, at: int, c: CommandId)
    requires
        0 <= at < named.len(),
    ensures
        forall|log: Log, key: Seq<u8>| #[trigger]
            forgotten_in(log, named.take(at + 1), key, c) == if named[at]@ == key {
                forgotten_in(log, named.take(at), key, c).forgetting(c)
            } else {
                forgotten_in(log, named.take(at), key, c)
            },
{
    assert(named.take(at + 1).drop_last() =~= named.take(at));
    assert(named.take(at + 1).last() == named[at]);
}

pub proof fn lemma_paths_name_push(paths: Seq<(Vec<u8>, Digest32)>, at: int)
    requires
        0 <= at < paths.len(),
    ensures
        forall|key: Seq<u8>| #[trigger]
            paths_name(paths.take(at + 1), key) <==> paths_name(paths.take(at), key) || key
                == paths[at].0@,
{
    let (read, more) = (paths.take(at), paths.take(at + 1));
    assert forall|key: Seq<u8>| #[trigger]
        paths_name(more, key) <==> paths_name(read, key) || key == paths[at].0@ by {
        if paths_name(more, key) {
            let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i]).0@ == key;
            assert(i < at ==> read[i].0@ == key);
        }
        if paths_name(read, key) {
            let i = choose|i: int| 0 <= i < read.len() && (#[trigger] read[i]).0@ == key;
            assert(more[i].0@ == key);
        }
        assert(more[at] == paths[at]);
    }
}

pub proof fn lemma_conflicts_push(table: Table, keys: Seq<Vec<u8>>, at: int)
    requires
        0 <= at < keys.len(),
    ensures
        forall|c: CommandId| #[trigger]
            table.conflicts(keys.take(at + 1), c) <==> table.conflicts(keys.take(at), c)
                || table.tails(keys[at]@).contains(c),
{
    let (read, more) = (keys.take(at), keys.take(at + 1));
    assert forall|c: CommandId| #[trigger]
        table.conflicts(more, c) <==> table.conflicts(read, c) || table.tails(keys[at]@).contains(
            c,
        ) by {
        if table.conflicts(more, c) {
            let i = choose|i: int|
                0 <= i < more.len() && table.tails((#[trigger] more[i])@).contains(c);
            assert(i < at ==> read[i] == more[i]);
        }
        if table.conflicts(read, c) {
            let i = choose|i: int|
                0 <= i < read.len() && table.tails((#[trigger] read[i])@).contains(c);
            assert(more[i] == read[i]);
        }
        assert(more[at] == keys[at]);
    }
}

pub proof fn lemma_not_named_before(keys: Seq<Vec<u8>>, at: int)
    requires
        0 <= at < keys.len(),
        distinct(keys),
    ensures
        !names(keys.take(at), keys[at]@),
{
    let read = keys.take(at);
    if names(read, keys[at]@) {
        let i = choose|i: int| 0 <= i < read.len() && (#[trigger] read[i])@ == keys[at]@;
        assert(keys[i]@ != keys[at]@);
    }
}

/// `c` is made the latest on one more key.
pub proof fn lemma_followed_one_more(
    first: Table,
    before: Table,
    after: Table,
    c: CommandId,
    keys: Seq<Vec<u8>>,
    at: int,
    logged: bool,
    paths_before: Seq<(Vec<u8>, Digest32)>,
    paths: Seq<(Vec<u8>, Digest32)>,
)
    requires
        0 <= at < keys.len(),
        distinct(keys),
        followed_on(first.keys, before.keys, keys.take(at), c, logged),
        paths_through(first, before, c, keys.take(at), logged, paths_before),
        after.keys =~= before.keys.insert(
            keys[at]@,
            followed(key_in(before.keys, keys[at]@), c, logged),
        ),
        paths.len() == at + 1,
        paths.drop_last() == paths_before,
        paths[at].0@ == keys[at]@,
        paths[at].1 == if logged {
            before.key(keys[at]@).log.path_through(c)
        } else {
            after.keys[keys[at]@].log.head()
        },
    ensures
        followed_on(first.keys, after.keys, keys.take(at + 1), c, logged),
        paths_through(first, after, c, keys.take(at + 1), logged, paths),
{
    lemma_names_push(keys, at);
    lemma_not_named_before(keys, at);
    let key = keys[at]@;
    assert(key_in(before.keys, key) == key_in(first.keys, key)) by {
        assert(before.keys.contains_key(key) <==> first.keys.contains_key(key));
    }
    assert forall|other: Seq<u8>|
        {
            &&& #[trigger] after.keys.contains_key(other) <==> first.keys.contains_key(other)
                || names(keys.take(at + 1), other)
            &&& after.keys.contains_key(other) ==> after.keys[other] == if names(
                keys.take(at + 1),
                other,
            ) {
                followed(key_in(first.keys, other), c, logged)
            } else {
                first.keys[other]
            }
        } by {
        assert(before.keys.contains_key(other) <==> first.keys.contains_key(other) || names(
            keys.take(at),
            other,
        ));
    }
    let (read, more) = (keys.take(at), keys.take(at + 1));
    assert forall|i: int| 0 <= i < more.len() implies {
        &&& (#[trigger] paths[i]).0@ == (#[trigger] more[i])@
        &&& paths[i].1 == if logged {
            first.key(more[i]@).log.path_through(c)
        } else {
            after.keys[more[i]@].log.head()
        }
    } by {
        if i < at {
            assert(read[i] == more[i]);
            assert(paths_before[i] == paths[i]);
            assert(keys[i]@ != keys[at]@);
        }
    }
}

// The guards.
/// A guard over the table's phases passes where each dependency has reached
/// the phase it asks for.
#[verifier::prophetic]
pub open spec fn reads_phases<F: Fn(&CommandId) -> Option<Phase>>(
    table: Table,
    phase_of: F,
) -> bool {
    &&& forall|c: CommandId| #[trigger] phase_of.requires((&c,))
    &&& forall|c: CommandId, phase: Option<Phase>| #[trigger]
        phase_of.ensures((&c,), phase) ==> phase == table.phase_of(c)
}

pub proof fn lemma_guard<F: Fn(&CommandId) -> Option<Phase>>(
    table: Table,
    deps: Seq<CommandId>,
    phase_of: F,
    minimum: Phase,
)
    requires
        reads_phases(table, phase_of),
        rank(minimum) >= rank(Phase::Accept),
    ensures
        crate::phase::proof::readable(deps, phase_of),
        forall|r: Result<(), GuardViolation>| #[trigger]
            guarded(deps, phase_of, minimum, r) ==> (r is Ok <==> table.all_reached(deps, minimum)),
{
    assert forall|r: Result<(), GuardViolation>| #[trigger]
        guarded(deps, phase_of, minimum, r) implies (r is Ok <==> table.all_reached(
        deps,
        minimum,
    )) by {
        match r {
            Ok(()) => {
                assert forall|d: CommandId| #[trigger] deps.contains(d) implies table.has_reached(
                    d,
                    minimum,
                ) by {
                    let i = choose|i: int| 0 <= i < deps.len() && deps[i] == d;
                    assert(reached(deps[i], phase_of, minimum));
                }
            },
            Err(GuardViolation::DependencyUnknown { dep }) => {
                assert(deps.contains(dep) && !table.has_reached(dep, minimum));
            },
            Err(error) => {
                let i = choose|i: int|
                    0 <= i < deps.len() && error == crate::phase::proof::missed(
                        minimum,
                        #[trigger] deps[i],
                    ) && short_of(deps[i], phase_of, minimum);
                assert(deps.contains(deps[i]) && !table.has_reached(deps[i], minimum));
            },
        }
    }
}

/// What `deps_of` answers of `c` in `graph`.
pub open spec fn answers(graph: Graph, c: CommandId, answer: Option<Vec<CommandId>>) -> bool {
    match answer {
        Some(deps) => graph(c) == Some(deps@),
        None => graph(c) is None,
    }
}

// The ready and the waiting.
/// `c` is looked at: it is ready, or waits, if it is decided.
pub(in crate::commands) open spec fn examined(
    before: CommandTable,
    after: CommandTable,
    c: CommandId,
) -> bool {
    &&& after == (CommandTable { ready: after.ready, waiting: after.waiting, ..before })
    &&& btree_set_inv(&after.ready)
    &&& after.placed(c)
    &&& forall|d: CommandId| #[trigger]
        after.ready@.contains(d) <==> before.ready@.contains(d) || d == c && after.ready@.contains(
            c,
        )
    &&& after.ready@.contains(c) ==> before.ready@.contains(c) || after@.is_ready(c)
    &&& forall|d: CommandId| before.placed(d) ==> #[trigger] after.placed(d)
}

// Commands that leave.
/// `c` is out of the logs and the tails of each key of `named`.
pub open spec fn released_on(
    before: Keys,
    after: Keys,
    named: Seq<Vec<u8>>,
    c: CommandId,
    known: Seq<CommandId>,
) -> bool {
    &&& after.dom() == before.dom()
    &&& forall|key: Seq<u8>| #[trigger]
        after.contains_key(key) ==> if names(named, key) {
            &&& after[key].log == before[key].log.releasing(c)
            &&& repaired(before[key].tails, after[key].tails, c, known)
        } else {
            after[key] == before[key]
        }
}

proof fn lemma_without_twice(commands: Seq<CommandId>, c: CommandId)
    ensures
        crate::graph::proof::without(crate::graph::proof::without(commands, c), c)
            == crate::graph::proof::without(commands, c),
    decreases commands.len(),
{
    use crate::graph::proof::{lemma_without_push, without};

    if commands.len() == 0 {
        reveal(Seq::filter);
    } else {
        let less = commands.drop_last();
        lemma_without_twice(less, c);
        assert(commands =~= less.push(commands.last()));
        lemma_without_push(less, commands.last(), c);
        if commands.last() != c {
            lemma_without_push(without(less, c), commands.last(), c);
        }
    }
}

pub proof fn lemma_released_one_more(
    first: Keys,
    before: Keys,
    after: Keys,
    named: Seq<Vec<u8>>,
    at: int,
    c: CommandId,
    known: Seq<CommandId>,
)
    requires
        0 <= at < named.len(),
        !known.contains(c),
        released_on(first, before, named.take(at), c, known),
        if before.contains_key(named[at]@) {
            &&& after =~= before.insert(named[at]@, after[named[at]@])
            &&& after[named[at]@].log == before[named[at]@].log.releasing(c)
            &&& repaired(before[named[at]@].tails, after[named[at]@].tails, c, known)
        } else {
            after =~= before
        },
    ensures
        released_on(first, after, named.take(at + 1), c, known),
{
    lemma_names_push(named, at);
    assert(after.dom() =~= first.dom());
    let key = named[at]@;
    if before.contains_key(key) && names(named.take(at), key) {
        lemma_without_twice(first[key].log.pending, c);
        let log = first[key].log.releasing(c);
        assert(log.releasing(c).applied =~= log.applied);
        assert(log.releasing(c).early =~= log.early);
        assert(log.releasing(c).set_aside =~= log.set_aside);
        assert(!before[key].tails.contains(c));
        assert(repaired(first[key].tails, after[key].tails, c, known));
    }
}

/// The record places its command as the other does.
pub open spec fn same_place(a: CommandRecord, b: CommandRecord) -> bool {
    &&& a.phase == b.phase
    &&& a.deps@ == b.deps@
    &&& a.payload is Some <==> b.payload is Some
}

/// Every command is where it was, but for `except`.
pub open spec fn elsewhere_same(before: Table, after: Table, except: CommandId) -> bool {
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) && c != except ==> before.records.contains_key(c)
            && same_place(before.records[c], after.records[c])
    &&& forall|c: CommandId| #[trigger]
        before.records.contains_key(c) && c != except ==> after.records.contains_key(c)
    &&& forall|c: CommandId|
        c != except ==> (#[trigger] after.history.contains(c) <==> before.history.contains(c))
}

/// The record of a command that is not decided, before or after, may change,
/// go or come, and any record that places its command where it was.
pub(in crate::commands) proof fn lemma_undecided_changed(
    before: CommandTable,
    after: CommandTable,
    c: CommandId,
)
    requires
        before.inv(),
        after.ready == before.ready,
        after.waiting == before.waiting,
        elsewhere_same(before@, after@, c),
        after@.phase_of(c) == before@.phase_of(c) || !before@.has_reached(c, Phase::Commit)
            && !after@.has_reached(c, Phase::Commit),
        after@.committed(c) ==> after@.records[c].deps@ == before@.records[c].deps@,
    ensures
        forall|x: CommandId| #[trigger] after.ready@.contains(x) ==> after@.is_ready(x),
        forall|x: CommandId| #[trigger] after@.records.contains_key(x) ==> after.placed(x),
{
    assert forall|x: CommandId| #[trigger] after@.phase_of(x) == before@.phase_of(x) || x == c by {
        assert(after@.records.contains_key(x) || !after@.records.contains_key(x));
        assert(before@.records.contains_key(x) || !before@.records.contains_key(x));
        assert(after@.history.contains(x) || !after@.history.contains(x));
    }
    lemma_index_kept(before, after);
}

/// `c` executes: whatever was ready still is, and what waited on it is yet to
/// be woken.
pub(in crate::commands) proof fn lemma_executes(
    before: CommandTable,
    after: CommandTable,
    c: CommandId,
)
    requires
        before.inv(),
        after.ready == before.ready,
        after.waiting == before.waiting,
        elsewhere_same(before@, after@, c),
        after@.executed(c),
    ensures
        forall|x: CommandId| #[trigger] after.ready@.contains(x) ==> x == c || after@.is_ready(x),
        forall|x: CommandId| #[trigger]
            after@.committed(x) ==> after.ready@.contains(x) || after.waits_but(x, c),
{
    assert forall|x: CommandId| #[trigger] after@.phase_of(x) == before@.phase_of(x) || x == c by {
        assert(after@.records.contains_key(x) || !after@.records.contains_key(x));
        assert(before@.records.contains_key(x) || !before@.records.contains_key(x));
        assert(after@.history.contains(x) || !after@.history.contains(x));
    }
    assert forall|x: CommandId| #[trigger]
        after.ready@.contains(x) && x != c implies after@.is_ready(x) by {
        assert(before@.is_ready(x));
        assert(after@.phase_of(x) == before@.phase_of(x));
        assert forall|d: CommandId| #[trigger]
            after@.records[x].deps@.contains(d) implies after@.has_reached(d, Phase::Executed) by {
            assert(before@.has_reached(d, Phase::Executed));
            assert(after@.phase_of(d) == before@.phase_of(d) || d == c);
        }
    }
    assert forall|x: CommandId| #[trigger] after@.committed(x) implies after.ready@.contains(x)
        || after.waits_but(x, c) by {
        assert(after@.phase_of(x) == before@.phase_of(x) || x == c);
        assert(before@.committed(x) && before@.records.contains_key(x));
        assert(before.placed(x));
        if before.waits_on_one(x) {
            let d = choose|d: CommandId| #[trigger]
                waits_on(before.waiting@, before@.records, before@.history, x, d, None);
            assert(after@.phase_of(d) == before@.phase_of(d) || d == c);
            assert(waits_on(after.waiting@, after@.records, after@.history, x, d, Some(c)));
        }
    }
}

pub proof fn lemma_retired_len(before: Table, after: Table)
    requires
        retiring(before, after),
    ensures
        after.records.len() <= before.records.len(),
{
    vstd::set_lib::lemma_len_subset(after.records.dom(), before.records.dom());
}

/// An empty table keeps nothing beside its records either.
pub(in crate::commands) proof fn lemma_empty_table(table: CommandTable, capacity: Option<usize>)
    requires
        table.inv(),
        table@ == Table::none(capacity),
    ensures
        table.records@ == Records::empty(),
        table.accepted@ == Set::<CommandId>::empty(),
        table.ready@ == Set::<CommandId>::empty(),
        table.unexecuted == 0,
        table.keys@ == Map::<Seq<u8>, KeyState>::empty(),
{
    assert(table.accepted@ =~= Set::empty());
    assert forall|c: CommandId| !table.ready@.contains(c) by {
        assert(table.ready@.contains(c) ==> table@.is_ready(c));
    }
    assert(table.ready@ =~= Set::empty());
    assert(open_in(table@.records) =~= Set::empty());
    assert(table.keys@.dom() =~= table@.keys.dom());
    assert(table.keys@ =~= Map::empty());
}

pub proof fn lemma_nothing_retired(table: Table)
    ensures
        retiring(table, table),
{
}

pub proof fn lemma_retired_on(first: Table, before: Table, after: Table)
    requires
        retiring(first, before),
        retiring(before, after),
    ensures
        retiring(first, after),
{
    assert forall|c: CommandId| #[trigger]
        first.records.contains_key(c) && !after.records.contains_key(
            c,
        ) implies first.records[c].phase == Phase::Executed by {
        if before.records.contains_key(c) {
            assert(before.records[c] == first.records[c]);
        }
    }
    assert forall|c: CommandId| #[trigger]
        after.history.contains(c) <==> first.history.contains(c) || first.records.contains_key(c)
            && !after.records.contains_key(c) by {
        assert(before.history.contains(c) <==> first.history.contains(c)
            || first.records.contains_key(c) && !before.records.contains_key(c));
        if after.records.contains_key(c) {
            assert(before.records.contains_key(c));
        }
    }
    assert forall|c: CommandId| #[trigger] after.phase_of(c) == first.phase_of(c) by {
        assert(before.phase_of(c) == first.phase_of(c));
    }
    assert forall|c: CommandId| #[trigger] after.decided_nothing(c) == first.decided_nothing(c) by {
        assert(before.decided_nothing(c) == first.decided_nothing(c));
    }
    assert forall|key: Seq<u8>| #[trigger] after.tails(key) == first.tails(key) by {
        assert(before.tails(key) == first.tails(key));
    }
}

pub proof fn lemma_all_live(records: Records, commands: Seq<CommandId>)
    requires
        commands.no_duplicates(),
        forall|c: CommandId| #[trigger] commands.contains(c) ==> records.contains_key(c),
    ensures
        commands.len() <= records.len(),
{
    commands.unique_seq_to_set();
    vstd::set_lib::lemma_len_subset(commands.to_set(), records.dom());
}

// The tombstones.
proof fn lemma_filtered(all: Seq<CommandId>, pred: spec_fn(CommandId) -> bool)
    ensures
        forall|c: CommandId| #[trigger] all.filter(pred).contains(c) ==> all.contains(c),
        all.no_duplicates() ==> all.filter(pred).no_duplicates(),
    decreases all.len(),
{
    reveal(Seq::filter);
    if all.len() > 0 {
        let less = all.drop_last();
        lemma_filtered(less, pred);
        assert(all =~= less.push(all.last()));
        lemma_listed_push(less, all.last());
        lemma_listed_push(less.filter(pred), all.last());
        if all.no_duplicates() {
            assert(less.no_duplicates());
            lemma_not_taken(all, all.len() - 1);
            assert(all.take(all.len() - 1) =~= less);
        }
    }
}

/// The next tombstone read is kept if its command is a tail.
pub proof fn lemma_one_buried(table: Table, all: Seq<CommandId>, gone: int)
    requires
        0 <= gone < all.len(),
        all.no_duplicates(),
    ensures
        ({
            let (kept, next) = (all.take(gone).filter(tail_of(table)), all[gone]);
            &&& all.take(gone + 1).filter(tail_of(table)) == if table.is_a_tail(next) {
                kept.push(next)
            } else {
                kept
            }
            &&& all.skip(gone)[0] == next
            &&& all.skip(gone).drop_first() == all.skip(gone + 1)
            &&& kept.push(next) + all.skip(gone + 1) == kept + all.skip(gone)
            &&& (kept + all.skip(gone + 1)).to_set() == (kept + all.skip(gone)).to_set().remove(
                next,
            )
        }),
{
    let (kept, next) = (all.take(gone).filter(tail_of(table)), all[gone]);
    lemma_take_push(all, gone);
    reveal(Seq::filter);
    assert(all.take(gone).push(next).drop_last() =~= all.take(gone));
    assert(all.skip(gone).drop_first() =~= all.skip(gone + 1));
    assert(kept.push(next) + all.skip(gone + 1) =~= kept + all.skip(gone));
    lemma_listed_append(kept, all.skip(gone + 1));
    lemma_listed_append(kept, all.skip(gone));
    lemma_skip_next(all, gone);
    lemma_skip_unique(all, gone);
    lemma_not_taken(all, gone);
    assert(!kept.contains(next)) by {
        if kept.contains(next) {
            let i = choose|i: int| 0 <= i < kept.len() && kept[i] == next;
            lemma_filtered(all.take(gone), tail_of(table));
            assert(all.take(gone).contains(kept[i]));
        }
    }
    assert((kept + all.skip(gone + 1)).to_set() =~= (kept + all.skip(gone)).to_set().remove(next));
}

pub proof fn lemma_none_kept(table: Table, all: Seq<CommandId>)
    ensures
        all.take(0).filter(tail_of(table)) == Seq::<CommandId>::empty(),
        Seq::<CommandId>::empty() + all == all,
{
    reveal(Seq::filter);
    assert(Seq::<CommandId>::empty() + all =~= all);
}

pub proof fn lemma_kept_once(table: Table, all: Seq<CommandId>, gone: int)
    requires
        all.no_duplicates(),
        table.capacity is Some,
        0 <= gone <= all.len(),
        gone > 0 ==> all.len() - gone >= table.capacity->0,
        all.len() - gone <= table.capacity->0,
    ensures
        all.take(gone).filter(tail_of(table)) + all.skip(gone) == kept(table, all),
        kept(table, all).no_duplicates(),
{
    let first = all.take(gone).filter(tail_of(table));
    if gone == 0 {
        lemma_none_kept(table, all);
        assert(all.skip(0) =~= all);
    } else {
        lemma_filtered(all.take(gone), tail_of(table));
        assert forall|c: CommandId| #[trigger] first.contains(c) implies !all.skip(gone).contains(
            c,
        ) by {
            let i = choose|i: int| 0 <= i < first.len() && first[i] == c;
            assert(all.take(gone).contains(first[i]));
            let a = choose|a: int| 0 <= a < gone && all.take(gone)[a] == c;
            if all.skip(gone).contains(c) {
                let b = choose|b: int| 0 <= b < all.len() - gone && all.skip(gone)[b] == c;
                assert(all[a] == all[gone + b]);
            }
        }
        lemma_listed_append(first, all.skip(gone));
    }
}

/// What retiring `c` leaves of the tombstones and of the last retired, where
/// `now` has the tails that `before` had.
pub proof fn lemma_retired_last(before: Table, now: Table, c: CommandId)
    requires
        now.capacity == before.capacity,
        now.keys.dom() == before.keys.dom(),
        forall|key: Seq<u8>| #[trigger]
            now.keys.contains_key(key) ==> now.keys[key].tails == before.keys[key].tails,
    ensures
        ({
            let all = before.tombstones.push(c);
            &&& kept(now, all) == kept(before, all)
            &&& forall|d: CommandId| #[trigger]
                kept(before, all).contains(d) ==> before.tombstones.contains(d) || d == c
            &&& forall|d: CommandId, bound: nat| #[trigger]
                last_of(before.recent.push(c), bound).contains(d) ==> before.recent.contains(d) || d
                    == c
        }),
{
    let all = before.tombstones.push(c);
    lemma_listed_push(before.tombstones, c);
    lemma_listed_push(before.recent, c);
    assert forall|d: CommandId| #[trigger] now.is_a_tail(d) == before.is_a_tail(d) by {
        if now.is_a_tail(d) {
            let key = choose|key: Seq<u8>| #[trigger]
                now.keys.contains_key(key) && now.keys[key].tails.contains(d);
            assert(before.keys.contains_key(key));
        }
        if before.is_a_tail(d) {
            let key = choose|key: Seq<u8>| #[trigger]
                before.keys.contains_key(key) && before.keys[key].tails.contains(d);
            assert(now.keys.contains_key(key));
        }
    }
    assert(tail_of(now) =~= tail_of(before));
    assert forall|d: CommandId| #[trigger] kept(before, all).contains(d) implies all.contains(
        d,
    ) by {
        if let Some(capacity) = before.capacity {
            if all.len() > capacity {
                let gone = all.len() - capacity;
                lemma_filtered(all.take(gone), tail_of(before));
                lemma_listed_append(all.take(gone).filter(tail_of(before)), all.skip(gone));
                lemma_part_of(all, gone, d);
            }
        }
    }
    assert forall|d: CommandId, bound: nat| #[trigger]
        last_of(before.recent.push(c), bound).contains(d) implies before.recent.contains(d) || d
        == c by {
        let recent = before.recent.push(c);
        if recent.len() > bound {
            lemma_part_of(recent, recent.len() - bound, d);
        }
    }
}

proof fn lemma_part_of(all: Seq<CommandId>, at: int, c: CommandId)
    requires
        0 <= at <= all.len(),
    ensures
        all.take(at).contains(c) || all.skip(at).contains(c) ==> all.contains(c),
{
    if all.take(at).contains(c) {
        let i = choose|i: int| 0 <= i < at && all.take(at)[i] == c;
        assert(all[i] == c);
    }
    if all.skip(at).contains(c) {
        let i = choose|i: int| 0 <= i < all.len() - at && all.skip(at)[i] == c;
        assert(all[at + i] == c);
    }
}

pub(in crate::commands) proof fn lemma_state_of_a_key(
    table: CommandTable,
    states: Seq<KeyState>,
    at: int,
    c: CommandId,
)
    requires
        table.keys_hold(),
        states.to_set() == table.keys@.values(),
        0 <= at < states.len(),
    ensures
        states[at].inv(),
        states[at]@.tails.contains(c) ==> table@.is_a_tail(c),
{
    assert(states.to_set().contains(states[at]));
    let key = choose|key: Seq<u8>| #[trigger]
        table.keys@.contains_key(key) && table.keys@[key] == states[at];
    assert(table@.keys.contains_key(key));
}

pub(in crate::commands) proof fn lemma_no_key_names(
    table: CommandTable,
    states: Seq<KeyState>,
    c: CommandId,
)
    requires
        states.to_set() == table.keys@.values(),
        forall|i: int| 0 <= i < states.len() ==> !(#[trigger] states[i])@.tails.contains(c),
    ensures
        !table@.is_a_tail(c),
{
    if table@.is_a_tail(c) {
        let key = choose|key: Seq<u8>| #[trigger]
            table@.keys.contains_key(key) && table@.keys[key].tails.contains(c);
        assert(table.keys@.contains_key(key));
        assert(table.keys@.values().contains(table.keys@[key]));
        assert(states.contains(table.keys@[key]));
        let i = choose|i: int| 0 <= i < states.len() && states[i] == table.keys@[key];
        assert(!states[i]@.tails.contains(c));
    }
}

pub(in crate::commands) proof fn lemma_one_more_waits(
    before: CommandTable,
    after: CommandTable,
    c: CommandId,
    d: CommandId,
)
    requires
        after == (CommandTable { waiting: after.waiting, ..before }),
        before@.records[c].deps@.contains(d),
        !before@.executed(d),
        after.waiting@ =~= before.waiting@.insert(d, after.waiting@[d]),
        after.waiting@[d]@ =~= if before.waiting@.contains_key(d) {
            before.waiting@[d]@.push(c)
        } else {
            seq![c]
        },
    ensures
        after.waits_on_one(c),
        forall|x: CommandId| before.placed(x) ==> #[trigger] after.placed(x),
{
    assert(after.waiting@[d]@.last() == c);
    assert(waits_on(after.waiting@, after@.records, after@.history, c, d, None));
    assert forall|x: CommandId| before.placed(x) implies #[trigger] after.placed(x) by {
        if before.waits_on_one(x) {
            let on = choose|on: CommandId| #[trigger]
                waits_on(before.waiting@, before@.records, before@.history, x, on, None);
            if on == d {
                lemma_push_contains(before.waiting@[d]@, c, x);
            }
            assert(waits_on(after.waiting@, after@.records, after@.history, x, on, None));
        }
    }
}

pub(in crate::commands) proof fn lemma_one_more_ready(
    before: CommandTable,
    after: CommandTable,
    c: CommandId,
)
    requires
        after == (CommandTable { ready: after.ready, ..before }),
        after.ready@ == before.ready@.insert(c),
    ensures
        after.placed(c),
        forall|x: CommandId| before.placed(x) ==> #[trigger] after.placed(x),
{
}

/// Of what `command` left behind, some is ready or waits on another, and the
/// rest are its waiters.
pub(in crate::commands) proof fn lemma_to_wake(
    before: CommandTable,
    after: CommandTable,
    command: CommandId,
)
    requires
        after == (CommandTable { ready: after.ready, waiting: after.waiting, ..before }),
        after.ready@ == before.ready@.remove(command),
        after.waiting@ == before.waiting@.remove(command),
        before@.executed(command),
        forall|c: CommandId| #[trigger]
            before@.committed(c) ==> before.ready@.contains(c) || before.waits_but(c, command),
    ensures
        forall|c: CommandId| #[trigger]
            after@.committed(c) ==> after.placed(c) || before.waiting@.contains_key(command)
                && before.waiting@[command]@.contains(c),
{
    assert forall|c: CommandId| #[trigger] after@.committed(c) implies after.placed(c)
        || before.waiting@.contains_key(command) && before.waiting@[command]@.contains(c) by {
        assert(before@.committed(c));
        if !before.ready@.contains(c) {
            let d = choose|d: CommandId| #[trigger]
                waits_on(before.waiting@, before@.records, before@.history, c, d, Some(command));
            if d != command {
                assert(waits_on(after.waiting@, after@.records, after@.history, c, d, None));
            }
        }
    }
}

/// `c` is decided: every other decided command is placed as it was.
pub(in crate::commands) proof fn lemma_commits(
    before: CommandTable,
    after: CommandTable,
    c: CommandId,
)
    requires
        before.inv(),
        after.ready == before.ready,
        after.waiting == before.waiting,
        elsewhere_same(before@, after@, c),
        !before@.has_reached(c, Phase::Commit),
        after@.committed(c),
    ensures
        forall|x: CommandId| #[trigger] after.ready@.contains(x) ==> after@.is_ready(x),
        forall|x: CommandId| #[trigger]
            after@.records.contains_key(x) && x != c ==> after.placed(x),
{
    assert forall|x: CommandId| #[trigger] after@.phase_of(x) == before@.phase_of(x) || x == c by {
        assert(after@.records.contains_key(x) || !after@.records.contains_key(x));
        assert(before@.records.contains_key(x) || !before@.records.contains_key(x));
        assert(after@.history.contains(x) || !after@.history.contains(x));
    }
    assert forall|x: CommandId| #[trigger] after.ready@.contains(x) implies after@.is_ready(x) by {
        assert(before@.is_ready(x));
        assert(after@.phase_of(x) == before@.phase_of(x) || x == c);
        assert forall|d: CommandId| #[trigger]
            after@.records[x].deps@.contains(d) implies after@.has_reached(d, Phase::Executed) by {
            assert(before@.has_reached(d, Phase::Executed));
            assert(after@.phase_of(d) == before@.phase_of(d) || d == c);
        }
    }
    assert forall|x: CommandId| #[trigger]
        after@.records.contains_key(x) && x != c implies after.placed(x) by {
        assert(after@.phase_of(x) == before@.phase_of(x));
        assert(before.placed(x));
        if before.waits_on_one(x) {
            let d = choose|d: CommandId| #[trigger]
                waits_on(before.waiting@, before@.records, before@.history, x, d, None);
            assert(after@.phase_of(d) == before@.phase_of(d) || d == c);
            assert(waits_on(after.waiting@, after@.records, after@.history, x, d, None));
        }
    }
}

pub proof fn lemma_committed_tails(table: Table, key: Seq<u8>)
    ensures
        forall|c: CommandId| #[trigger]
            table.is_committed_tail(key, c) <==> committed_on(table.records, key, c)
                && !commit_depends(table.records, key, c),
{
    assert forall|c: CommandId| #[trigger]
        table.is_committed_tail(key, c) <==> committed_on(table.records, key, c) && !commit_depends(
            table.records,
            key,
            c,
        ) by {
        assert forall|d: CommandId| #[trigger]
            table.is_committed_of(key, d) <==> committed_on(table.records, key, d) by {}
        if committed_on(table.records, key, c) && !commit_depends(table.records, key, c) {
            assert forall|d: CommandId| #[trigger]
                table.is_committed_of(key, d) implies !table.records[d].deps@.contains(c) by {
                assert(committed_on(table.records, key, d));
            }
        }
        if table.is_committed_tail(key, c) && commit_depends(table.records, key, c) {
            let d = choose|d: CommandId| #[trigger]
                committed_on(table.records, key, d) && table.records[d].deps@.contains(c);
            assert(table.is_committed_of(key, d));
        }
    }
}

/// An executed command is history: every phase and every tail is what it was.
pub(in crate::commands) proof fn lemma_retires(
    before: CommandTable,
    after: CommandTable,
    c: CommandId,
)
    requires
        before.inv(),
        in_phase(before@.records, c, Phase::Executed),
        after.ready == before.ready,
        after.waiting == before.waiting,
        after@.records == before@.records.remove(c),
        after@.history == before@.history.insert(c),
        after@.nothings == if before@.records[c].payload == Some(NOTHING_ADMISSION) {
            before@.nothings.insert(c)
        } else {
            before@.nothings
        },
        forgotten_on(before@.keys, after@.keys, before@.records[c].keys@, c),
        after@.capacity == before@.capacity,
        after@.order == before@.order,
        after@.durable == before@.durable,
        after@.last == before@.last,
    ensures
        retiring(before@, after@),
        forall|x: CommandId| #[trigger] after.ready@.contains(x) ==> after@.is_ready(x),
        forall|x: CommandId| #[trigger] after@.records.contains_key(x) ==> after.placed(x),
{
    assert(before@.records.contains_key(c));
    assert(!before@.history.contains(c));
    assert forall|x: CommandId| #[trigger] after@.phase_of(x) == before@.phase_of(x) by {}
    assert forall|x: CommandId| #[trigger]
        after@.decided_nothing(x) == before@.decided_nothing(x) by {}
    assert forall|key: Seq<u8>| #[trigger] after@.tails(key) == before@.tails(key) by {
        assert(after@.keys.contains_key(key) || !after@.keys.contains_key(key));
        assert(after@.keys.dom().contains(key) == before@.keys.dom().contains(key));
    }
    lemma_undecided_changed(before, after, c);
}

// What holds across the steps.
/// A step of the table: what was asked, and the answer where it matters.
#[allow(inconsistent_fields)]
pub enum Step {
    /// A placeholder, after as many retirements as make room for it.
    Expect { c: CommandId, room: RelayRoom },
    ForgetPlaceholder { c: CommandId, done: bool },
    Initialize {
        c: CommandId,
        payload: Digest32,
        keys: Seq<Vec<u8>>,
        room: RelayRoom,
        logged: bool,
        result: Result<Initialized, InitError>,
    },
    Release { c: CommandId },
    /// Retirements, one or as many as may go.
    Retire,
    Rebind { c: CommandId, payload: Digest32, done: bool },
    Demote { c: CommandId, done: bool },
    RecordLeaderPath {
        c: CommandId,
        seq: u64,
        numbered_in: Option<Ballot>,
        paths: Seq<(Vec<u8>, Digest32)>,
    },
    SynchronizeOwn { c: CommandId, at: Position },
    Accept { c: CommandId, deps: Seq<CommandId>, result: Result<(), GuardViolation> },
    Adopt {
        c: CommandId,
        deps: Seq<CommandId>,
        paths: Option<Seq<(Vec<u8>, Digest32)>>,
        path: Digest32,
        result: Result<(), GuardViolation>,
    },
    Commit { c: CommandId, result: Result<(), GuardViolation> },
    Execute { c: CommandId, result: Result<(), GuardViolation> },
    RestoreExecuted { c: CommandId },
    Anchor { key: Seq<u8>, tails: Seq<CommandId> },
    /// What only the count of the durable executions, or the nothings of the
    /// history, takes.
    Note { durable: Option<u64>, nothings: Set<CommandId> },
}

/// `after` is what `step` makes of `before`: the contract of each operation,
/// which ensures this of a step of its own, so that no operation is left out.
pub open spec fn steps(before: Table, step: Step, after: Table) -> bool {
    match step {
        Step::Expect { c, room } => making_room_for(before, after, c, room),
        Step::ForgetPlaceholder { c, done } => forgetting(before, after, c, done),
        Step::Initialize { c, payload, keys, room, logged, result } => !before.history.contains(c)
            && initializing(before, after, c, payload, keys, room, logged, result),
        Step::Release { c } => before.records.contains_key(c) && rank(before.records[c].phase)
            < rank(Phase::Commit) && released(before, after, c),
        Step::Retire => retiring(before, after),
        Step::Rebind { c, payload, done } => rebinding(before, after, c, payload, done),
        Step::Demote { c, done } => demoting(before, after, c, done),
        Step::RecordLeaderPath { c, seq, numbered_in, paths } => ordering(
            before,
            after,
            c,
            seq,
            numbered_in,
            paths,
        ),
        Step::SynchronizeOwn { c, at } => synchronizing(before, after, c, at),
        Step::Accept { c, deps, result } => accepting(before, after, c, deps, result),
        Step::Adopt { c, deps, paths, path, result } => adopting(
            before,
            after,
            c,
            deps,
            paths,
            path,
            result,
        ),
        Step::Commit { c, result } => committing(before, after, c, result),
        Step::Execute { c, result } => executing(before, after, c, result),
        Step::RestoreExecuted { c } => restoring(before, after, c),
        Step::Anchor { key, tails } => anchoring(before, after, key, tails),
        Step::Note { durable, nothings } => after == (Table { durable, nothings, ..before }),
    }
}

/// `gone` were committed from ACCEPT, one after the other.
pub open spec fn commits_all(before: Table, after: Table, gone: Seq<CommandId>) -> bool
    decreases gone.len(),
{
    if gone.len() == 0 {
        after == before
    } else {
        exists|between: Table| #[trigger]
            commits_one(between, after, gone.last()) && commits_all(
                before,
                between,
                gone.drop_last(),
            )
    }
}

pub open spec fn commits_one(before: Table, after: Table, c: CommandId) -> bool {
    &&& before.records.contains_key(c)
    &&& before.records[c].phase == Phase::Accept
    &&& steps(before, Step::Commit { c, result: Ok(()) }, after)
}

pub open spec fn stepped_at(run: Seq<Table>, taken: Seq<Step>, i: int) -> bool {
    steps(run[i], taken[i], run[i + 1])
}

/// Each table of `run` is what the step taken there makes of the one before.
pub open spec fn is_run(run: Seq<Table>, taken: Seq<Step>) -> bool {
    &&& run.len() == taken.len() + 1
    &&& forall|i: int| 0 <= i < run.len() ==> (#[trigger] run[i]).is_sound()
    &&& forall|i: int| 0 <= i < taken.len() ==> #[trigger] stepped_at(run, taken, i)
}

/// What is decided stays decided, by the same dependencies until it is
/// history, and what executed stays executed, with a place in the order if all
/// that executed before had one.
pub open spec fn keeps(before: Table, after: Table) -> bool {
    &&& forall|c: CommandId| #[trigger] before.executed(c) ==> after.executed(c)
    &&& before.places_executions() ==> after.places_executions()
    &&& forall|c: CommandId| #[trigger]
        before.committed(c) ==> after.executed(c) || after.committed(c) && after.records[c].deps@
            == before.records[c].deps@
}

/// The table that `Expect` expects its command in: `before`, with what was
/// retired to make room.
proof fn lemma_expected_after(before: Table, step: Step, after: Table) -> (kept: Table)
    requires
        step is Expect,
        steps(before, step, after),
    ensures
        retiring(before, kept),
        !kept.history.contains(step->Expect_c),
        expecting(kept, after, step->Expect_c),
{
    let c = step->Expect_c;
    choose|kept: Table| #[trigger]
        retiring(before, kept) && !kept.history.contains(c) && expecting(kept, after, c)
}

/// The table that `Initialize` initializes its command in: `before`, with what
/// was retired to make room.
proof fn lemma_initialized_after(before: Table, step: Step, after: Table) -> (kept: Table)
    requires
        step matches Step::Initialize { result, .. } && result is Ok,
        steps(before, step, after),
    ensures
        retiring(before, kept),
        step matches Step::Initialize { c, payload, keys, logged, result: Ok(made), .. }
            && followed_all(kept, after, c, payload, keys, logged, made),
{
    match step {
        Step::Initialize { c, payload, keys, logged, result: Ok(made), .. } => {
            choose|kept: Table| #[trigger]
                retiring(before, kept) && followed_all(kept, after, c, payload, keys, logged, made)
        },
        _ => before,
    }
}

proof fn lemma_step_places(before: Table, step: Step, after: Table, x: CommandId)
    requires
        before.is_sound(),
        after.is_sound(),
        before.places_executions(),
        steps(before, step, after),
        after.executed(x),
    ensures
        after.order.contains_key(x),
{
    if before.executed(x) {
        assert(before.order.contains_key(x));
    }
    match step {
        Step::Expect { c, .. } => {
            let kept = lemma_expected_after(before, step, after);
            assert(kept.phase_of(x) == before.phase_of(x));
        },
        Step::Initialize { c, payload, keys, logged, result, .. } => {
            match result {
                Ok(made) => {
                    let kept = lemma_initialized_after(before, step, after);
                    assert(kept.phase_of(x) == before.phase_of(x));
                },
                Err(InitError::Backpressure) => {
                    assert(after.phase_of(x) == before.phase_of(x));
                },
                Err(_) => {},
            }
        },
        Step::Retire => {
            assert(after.phase_of(x) == before.phase_of(x));
        },
        _ => {},
    }
}

pub proof fn lemma_step_keeps(before: Table, step: Step, after: Table)
    requires
        before.is_sound(),
        after.is_sound(),
        steps(before, step, after),
    ensures
        keeps(before, after),
{
    if before.places_executions() {
        assert forall|x: CommandId| #[trigger] after.executed(x) implies after.order.contains_key(
            x,
        ) by {
            lemma_step_places(before, step, after, x);
        }
    }
    match step {
        Step::Expect { c, .. } => {
            let kept = lemma_expected_after(before, step, after);
            lemma_retiring_keeps(before, kept);
            assert(!kept.records.contains_key(c) ==> before.phase_of(c) is None) by {
                assert(kept.phase_of(c) == before.phase_of(c));
            }
        },
        Step::Initialize { c, payload, keys, room, logged, result } => {
            match result {
                Ok(made) => {
                    let kept = lemma_initialized_after(before, step, after);
                    lemma_retiring_keeps(before, kept);
                },
                Err(InitError::Backpressure) => {
                    lemma_retiring_keeps(before, after);
                },
                Err(_) => {},
            }
        },
        Step::Retire => {
            lemma_retiring_keeps(before, after);
        },
        _ => {},
    }
}

proof fn lemma_retiring_keeps(before: Table, after: Table)
    requires
        retiring(before, after),
    ensures
        keeps(before, after),
{
    assert forall|c: CommandId| #[trigger] before.executed(c) implies after.executed(c) by {
        assert(after.phase_of(c) == before.phase_of(c));
    }
    assert forall|c: CommandId|
        before.places_executions() && #[trigger] after.executed(c) implies after.order.contains_key(
        c,
    ) by {
        assert(after.phase_of(c) == before.phase_of(c));
        assert(before.executed(c));
    }
    assert forall|c: CommandId| #[trigger] before.committed(c) implies after.committed(c)
        && after.records[c].deps@ == before.records[c].deps@ by {
        assert(after.phase_of(c) == before.phase_of(c));
        assert(before.records.contains_key(c));
        assert(after.records.contains_key(c)) by {
            if !after.records.contains_key(c) {
                assert(before.records[c].phase == Phase::Executed);
            }
        }
    }
}

/// Whatever steps are taken, what executed here stays executed, and what is
/// decided stays decided, by the same dependencies, or has executed.
pub proof fn theorem_decided_stays_decided(run: Seq<Table>, taken: Seq<Step>, i: int, j: int)
    requires
        is_run(run, taken),
        0 <= i <= j < run.len(),
    ensures
        keeps(run[i], run[j]),
    decreases j - i,
{
    if i < j {
        theorem_decided_stays_decided(run, taken, i, j - 1);
        assert(stepped_at(run, taken, j - 1));
        lemma_step_keeps(run[j - 1], taken[j - 1], run[j]);
        assert forall|c: CommandId| #[trigger] run[i].executed(c) implies run[j].executed(c) by {
            assert(run[j - 1].executed(c));
        }
        assert forall|c: CommandId| #[trigger] run[i].committed(c) implies run[j].executed(c)
            || run[j].committed(c) && run[j].records[c].deps@ == run[i].records[c].deps@ by {
            assert(run[j - 1].executed(c) || run[j - 1].committed(c));
        }
    }
}

/// The step changes what the next command on `key` depends on: it initializes
/// a command there, releases one the next was to depend on, or anchors the
/// key elsewhere.
pub open spec fn moves_tails(before: Table, step: Step, key: Seq<u8>) -> bool {
    match step {
        Step::Initialize { keys, result, .. } => result is Ok && names(keys, key),
        Step::Release { c } => before.tails(key).contains(c),
        Step::Anchor { key: anchored, .. } => anchored == key,
        _ => false,
    }
}

pub proof fn lemma_known_tails(
    state: Key,
    paths: Seq<(Vec<u8>, Digest32)>,
    key: Seq<u8>,
    c: CommandId,
    position: Option<Position>,
    initialized: bool,
)
    ensures
        known_in(state, paths, key, c, position, initialized).tails == state.tails,
    decreases paths.len(),
{
    if paths.len() > 0 {
        lemma_known_tails(state, paths.drop_last(), key, c, position, initialized);
    }
}

pub proof fn lemma_step_keeps_tails(before: Table, step: Step, after: Table, key: Seq<u8>)
    requires
        steps(before, step, after),
        !moves_tails(before, step, key),
    ensures
        forall|c: CommandId| #[trigger]
            after.tails(key).contains(c) <==> before.tails(key).contains(c),
{
    match step {
        Step::Expect { c, .. } => {
            let kept = lemma_expected_after(before, step, after);
            assert(kept.tails(key) == before.tails(key));
        },
        Step::Initialize { c, payload, keys, room, logged, result } => {
            match result {
                Ok(made) => {
                    let kept = lemma_initialized_after(before, step, after);
                    assert(kept.tails(key) == before.tails(key));
                    assert(after.keys.contains_key(key) <==> kept.keys.contains_key(key));
                },
                Err(InitError::Backpressure) => {
                    assert(after.tails(key) == before.tails(key));
                },
                Err(_) => {},
            }
        },
        Step::Retire => {
            assert(after.tails(key) == before.tails(key));
        },
        Step::Release { c } => {
            assert(after.keys.contains_key(key) <==> before.keys.contains_key(key)) by {
                assert(after.keys.dom().contains(key) == before.keys.dom().contains(key));
            }
        },
        Step::RecordLeaderPath { c, seq, numbered_in, paths } => {
            let position = position_of(numbered_in, seq);
            assert(after.keys.contains_key(key) <==> before.keys.contains_key(key) || paths_name(
                paths,
                key,
            ));
            lemma_known_tails(
                key_in(before.keys, key),
                paths,
                key,
                c,
                position,
                before.initialized(c),
            );
        },
        Step::SynchronizeOwn { c, at } => {
            if before.records.contains_key(c) {
                assert(after.keys.contains_key(key) <==> before.keys.contains_key(key)) by {
                    assert(after.keys.dom().contains(key) == before.keys.dom().contains(key));
                }
                lemma_known_tails(
                    before.keys[key],
                    before.records[c].paths@,
                    key,
                    c,
                    Some(at),
                    true,
                );
            }
        },
        _ => {},
    }
}

/// Of two commands initialized on one key, one after the other, the second
/// depends on the first, whatever happens in between: also where the first
/// executed and was retired, as a full table does before the second's turn
/// (#99). Only a release of the first, or a new leader's anchor, ends that.
pub proof fn theorem_next_on_a_key_depends_on_the_last(
    run: Seq<Table>,
    taken: Seq<Step>,
    i: int,
    j: int,
    key: Seq<u8>,
)
    requires
        is_run(run, taken),
        0 <= i < j < taken.len(),
        taken[i] matches Step::Initialize { result, keys, .. } && result is Ok && names(keys, key),
        taken[j] matches Step::Initialize { result, keys, .. } && result is Ok && names(keys, key),
        taken[i]->Initialize_c != taken[j]->Initialize_c,
        forall|m: int| i < m < j ==> !moves_tails(run[m], #[trigger] taken[m], key),
    ensures
        taken[j]->Initialize_result->Ok_0.deps@.contains(taken[i]->Initialize_c),
{
    let c = taken[i]->Initialize_c;
    lemma_tail_stays(run, taken, i, j, key);
    assert(stepped_at(run, taken, j));
    let kept = choose|kept: Table| #[trigger]
        retiring(run[j], kept) && followed_all(
            kept,
            run[j + 1],
            taken[j]->Initialize_c,
            taken[j]->Initialize_payload,
            taken[j]->Initialize_keys,
            taken[j]->Initialize_logged,
            taken[j]->Initialize_result->Ok_0,
        );
    let keys = taken[j]->Initialize_keys;
    let at = choose|at: int| 0 <= at < keys.len() && (#[trigger] keys[at])@ == key;
    assert(kept.tails(key) == run[j].tails(key));
    assert(kept.tails(keys[at]@).contains(c));
    assert(kept.conflicts(keys, c));
}

proof fn lemma_tail_stays(run: Seq<Table>, taken: Seq<Step>, i: int, j: int, key: Seq<u8>)
    requires
        is_run(run, taken),
        0 <= i < j <= taken.len(),
        taken[i] matches Step::Initialize { result, keys, .. } && result is Ok && names(keys, key),
        forall|m: int| i < m < j ==> !moves_tails(run[m], #[trigger] taken[m], key),
    ensures
        run[j].tails(key).contains(taken[i]->Initialize_c),
    decreases j - i,
{
    let c = taken[i]->Initialize_c;
    if j == i + 1 {
        assert(stepped_at(run, taken, i));
        let kept = choose|kept: Table| #[trigger]
            retiring(run[i], kept) && followed_all(
                kept,
                run[i + 1],
                c,
                taken[i]->Initialize_payload,
                taken[i]->Initialize_keys,
                taken[i]->Initialize_logged,
                taken[i]->Initialize_result->Ok_0,
            );
        assert(run[j].keys.contains_key(key));
        assert(run[j].tails(key) == seq![c]);
        assert(seq![c][0] == c);
    } else {
        lemma_tail_stays(run, taken, i, j - 1, key);
        assert(stepped_at(run, taken, j - 1));
        assert(!moves_tails(run[j - 1], taken[j - 1], key));
        lemma_step_keeps_tails(run[j - 1], taken[j - 1], run[j], key);
    }
}

/// What a report leaves out: a command this replica executed, durably, with
/// at least a table's capacity of others executed after it, durably too. So a
/// voter that forgot it is that far past any candidate that did not execute
/// it, whatever a crash takes back.
///
/// The command must have a place in the order. All that a table executes has
/// one, and [`theorem_decided_stays_decided`] says that it stays so. But the
/// executed rows a table is restored from have none until `restore_executed`
/// is called for each, as `Follower::restore_execution` does for the
/// identities it reads; without that, such a row is forgotten once it leaves
/// the window, whatever is durable by then.
pub proof fn theorem_forgotten_is_durably_past(table: Table, c: CommandId)
    requires
        table.is_ordered(),
        table.is_forgotten(c),
        table.capacity is Some,
        table.order.contains_key(c),
    ensures
        table.history.contains(c),
        table.order[c] < table.durable_executions(),
        table.durably_after(c).len() >= table.capacity->0,
{
    let place = |d: CommandId| table.order[d] as int;
    let all = table.order.dom();
    let n = all.len() as int;
    vstd::set_lib::lemma_int_range(0, n);
    let places = all.map(place);
    assert(all.injective_on(place));
    vstd::set_lib::lemma_map_size(all, places, place);
    assert(places.subset_of(vstd::set_lib::set_int_range(0, n)));
    vstd::set_lib::lemma_subset_equality(places, vstd::set_lib::set_int_range(0, n));
    let (from, to) = (table.order[c] + 1, table.durable_executions());
    let later = table.durably_after(c);
    vstd::set_lib::lemma_int_range(from, to);
    assert(later.map(place) =~= vstd::set_lib::set_int_range(from, to)) by {
        assert forall|k: int| from <= k < to implies #[trigger] later.map(place).contains(k) by {
            assert(places.contains(k));
            let d = choose|d: CommandId| #[trigger] all.contains(d) && place(d) == k;
            assert(later.contains(d));
        }
    }
    assert(later.injective_on(place));
    vstd::set_lib::lemma_map_size(later, later.map(place), place);
}

/// The ready set is every decided command whose dependencies all executed,
/// and nothing else: what a walk of the table would find.
pub(in crate::commands) proof fn theorem_ready_is_exact(table: CommandTable, c: CommandId)
    requires
        table.inv(),
    ensures
        table.ready@.contains(c) <==> table@.is_ready(c),
{
    if table@.is_ready(c) {
        assert(table@.committed(c));
        assert(table@.records.contains_key(c));
        assert(table.placed(c));
        if table.waits_on_one(c) {
            let d = choose|d: CommandId| #[trigger]
                waits_on(table.waiting@, table@.records, table@.history, c, d, None);
            assert(table@.has_reached(d, Phase::Executed));
            assert(!table@.executed(d));
        }
    }
}

} // verus!
