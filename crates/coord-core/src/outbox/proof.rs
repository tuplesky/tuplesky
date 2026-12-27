//! The outbox's specification and proofs (task-d137).
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};
use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_wf, btree_set_inv, btree_set_wf, increasing_seq};
use vstd::std_specs::cmp::{OrdSpec, PartialOrdSpec};
pub use vstd::std_specs::iter::IteratorSpec;

use super::*;

coord_types::verus_debug!(Outbox);

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::local_journal_seq::lemma_ordered,
    crate::effect::proof::barrier_id::lemma_ordered,
}

broadcast use laws;

#[verifier::external_type_specification]
pub struct ExPendingSend(PendingSend);

#[verifier::external_type_specification]
pub struct ExStorageError(StorageError);

#[verifier::external_type_specification]
pub struct ExStorageEvent(StorageEvent);

#[verifier::external_type_specification]
pub struct ExReleaseError(ReleaseError);

#[verifier::external_type_specification]
pub(super) struct ExHeld(Held);

#[verifier::external_type_specification]
pub(super) struct ExFiled(Filed);

/// The effect that sends `send`.
pub open spec fn effect_of(send: PendingSend) -> Effect {
    Effect::SendWhenDurable {
        context: send.context,
        requires: send.requires,
        to: send.to,
        frame: send.frame,
    }
}

pub open spec fn lane_start(lane: int) -> int {
    if lane <= 0 {
        1
    } else if lane == 1 {
        RUNTIME_BARRIERS as int
    } else if lane == 2 {
        PEER_STORE_BARRIERS as int
    } else if lane == 3 {
        FEATURE_BARRIERS as int
    } else {
        APPLICATION_BARRIERS as int
    }
}

pub open spec fn lane_end(lane: int) -> int {
    if lane < 4 {
        lane_start(lane + 1)
    } else {
        u64::MAX as int
    }
}

pub open spec fn lane_of(sequence: u64) -> int {
    if sequence >= lane_start(4) {
        4
    } else if sequence >= lane_start(3) {
        3
    } else if sequence >= lane_start(2) {
        2
    } else if sequence >= lane_start(1) {
        1
    } else {
        0
    }
}

pub fn nothing_seen() -> (r: Ghost<Set<BarrierId>>)
    ensures
        r@ == Set::<BarrierId>::empty(),
{
    Ghost(Set::empty())
}

impl Durable {
    pub open(super) spec fn under(self, b: BarrierId) -> bool {
        &&& self.boot == Some(b.boot_id)
        &&& self.generation == Some(b.node_generation)
        &&& lane_start(lane_of(b.sequence)) <= b.sequence < self.floors[lane_of(b.sequence)]
    }

    pub open(super) spec fn has(self, b: BarrierId) -> bool {
        if self.under(b) {
            !self.passed_failed@.contains(b)
        } else {
            self.above@.contains(b)
        }
    }

    pub open(super) spec fn inv(self, failed: Map<BarrierId, StorageError>) -> bool {
        &&& btree_set_inv(&self.above)
        &&& btree_set_inv(&self.passed_failed)
        &&& self.boot is Some
        &&& forall|l: int| 0 <= l < 5 ==> lane_start(l) <= #[trigger] self.floors[l] <= lane_end(l)
        &&& self.generation is None ==> forall|l: int|
            0 <= l < 5 ==> #[trigger] self.floors[l] == lane_start(l)
        &&& forall|b: BarrierId|
            #![trigger self.seen@.contains(b)]
            #![trigger self.has(b)]
            self.has(b) <==> self.seen@.contains(b)
        &&& forall|b: BarrierId| #[trigger] self.seen@.contains(b) ==> self.boot == Some(b.boot_id)
        &&& forall|b: BarrierId| #[trigger] self.passed_failed@.contains(b) ==> self.under(b)
        &&& forall|b: BarrierId| #[trigger]
            self.under(b) ==> self.seen@.contains(b) || failed.contains_key(b)
    }
}

/// The lanes' bounds, as numbers.
pub proof fn lane_bounds()
    ensures
        forall|lane: int| 0 <= lane ==> #[trigger] lane_start(lane) < lane_end(lane),
        lane_start(0) == 1,
        lane_start(1) == 0x4000_0000_0000_0000,
        lane_start(2) == 0x5000_0000_0000_0000,
        lane_start(3) == 0x6000_0000_0000_0000,
        lane_start(4) == 0x8000_0000_0000_0000,
{
    assert(1u64 << 63 == 0x8000_0000_0000_0000u64) by (bit_vector);
    assert(1u64 << 62 == 0x4000_0000_0000_0000u64) by (bit_vector);
    assert(1u64 << 61 == 0x2000_0000_0000_0000u64) by (bit_vector);
    assert(1u64 << 60 == 0x1000_0000_0000_0000u64) by (bit_vector);
    assert(0x4000_0000_0000_0000u64 | 0x2000_0000_0000_0000u64 == 0x6000_0000_0000_0000u64)
        by (bit_vector);
    assert(0x4000_0000_0000_0000u64 | 0x1000_0000_0000_0000u64 == 0x5000_0000_0000_0000u64)
        by (bit_vector);
}

/// One turn of `settled`'s loop: the floor moves past `next`, which
/// settled, and every answer stays what it was.
pub(super) proof fn floor_passes(
    before: Durable,
    after: Durable,
    next: BarrierId,
    failed: Map<BarrierId, StorageError>,
)
    requires
        before.inv(failed),
        before.boot == Some(next.boot_id),
        before.generation == Some(next.node_generation),
        ({
            let lane = lane_of(next.sequence);
            &&& next.sequence == before.floors[lane] < lane_end(lane)
            &&& after.floors@ == before.floors@.update(lane, (next.sequence + 1) as u64)
        }),
        after.boot == before.boot,
        after.generation == before.generation,
        after.seen == before.seen,
        btree_set_inv(&after.above),
        btree_set_inv(&after.passed_failed),
        after.above@ == before.above@.remove(next),
        if before.above@.contains(next) {
            after.passed_failed@ == before.passed_failed@
        } else {
            failed.contains_key(next) && after.passed_failed@ == before.passed_failed@.insert(next)
        },
    ensures
        after.inv(failed),
{
    broadcast use laws;

    lane_bounds();
    let lane = lane_of(next.sequence);
    assert forall|b: BarrierId| #[trigger] after.under(b) <==> before.under(b) || b == next by {}
    assert(!before.under(next));
    assert forall|b: BarrierId| #[trigger] after.has(b) <==> after.seen@.contains(b) by {
        assert(before.has(b) <==> before.seen@.contains(b));
    }
    assert forall|b: BarrierId| #[trigger] after.under(b) implies after.seen@.contains(b)
        || failed.contains_key(b) by {
        if b == next {
            assert(before.has(next) <==> before.seen@.contains(next));
        }
    }
}

/// The keys of the index sets order as `BTreeSet` needs.
pub proof fn index_keys_ordered()
    ensures
        obeys_cmp::<(BarrierId, u64)>(),
        obeys_cmp_concrete_eq::<(BarrierId, u64)>(),
        obeys_cmp::<(LocalJournalSeq, u64)>(),
        obeys_cmp_concrete_eq::<(LocalJournalSeq, u64)>(),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;

    assert(obeys_cmp::<BarrierId>());
    assert(obeys_cmp::<LocalJournalSeq>());
    assert(obeys_cmp::<u64>());
}

// What the storage events a boot saw have reported.
pub open spec fn seen_after(seen: Set<BarrierId>, boot: Option<BootId>, event: StorageEvent) -> Set<
    BarrierId,
> {
    match event {
        StorageEvent::JournalDurable { barrier_id, .. } if boot == Some(
            barrier_id.boot_id,
        ) => seen.insert(barrier_id),
        _ => seen,
    }
}

pub open spec fn failures_after(
    failures: Map<BarrierId, StorageError>,
    boot: Option<BootId>,
    event: StorageEvent,
) -> Map<BarrierId, StorageError> {
    match event {
        StorageEvent::Failed { barrier_id, error } if boot == Some(barrier_id.boot_id)
            && !failures.contains_key(barrier_id) => failures.insert(barrier_id, error),
        _ => failures,
    }
}

pub open spec fn through_after(
    through: LocalJournalSeq,
    boot: Option<BootId>,
    event: StorageEvent,
) -> LocalJournalSeq {
    match event {
        StorageEvent::JournalDurable { barrier_id, journal_seq } if boot == Some(barrier_id.boot_id)
            && journal_seq@ > through@ => journal_seq,
        _ => through,
    }
}

// The rule of Section 4.8, for one send.
pub open spec fn all_seen(barriers: Seq<BarrierId>, seen: Set<BarrierId>) -> bool {
    forall|i: int| 0 <= i < barriers.len() ==> seen.contains(#[trigger] barriers[i])
}

pub open spec fn prerequisites_hold(
    send: PendingSend,
    seen: Set<BarrierId>,
    through: LocalJournalSeq,
) -> bool {
    &&& all_seen(send.requires@, seen)
    &&& send.context.required_journal_seq@ <= through@
}

pub open spec fn is_obsolete(ballot: Ballot, current: Ballot) -> bool {
    match ballot.same_epoch_order(current) {
        Some(order) => order == core::cmp::Ordering::Less,
        None => ballot.epoch.partial_cmp_spec(&current.epoch) == Some(core::cmp::Ordering::Less),
    }
}

/// The first failed barrier from `from` on.
pub open spec fn first_failed(
    barriers: Seq<BarrierId>,
    failures: Map<BarrierId, StorageError>,
    from: int,
) -> Option<StorageError>
    decreases barriers.len() - from,
{
    if from >= barriers.len() {
        None
    } else if failures.contains_key(barriers[from]) {
        Some(failures[barriers[from]])
    } else {
        first_failed(barriers, failures, from + 1)
    }
}

pub open spec fn refusal(
    send: PendingSend,
    failures: Map<BarrierId, StorageError>,
    current: Ballot,
) -> Option<ReleaseError> {
    if is_obsolete(send.context.ballot, current) {
        Some(ReleaseError::ObsoleteBallot)
    } else {
        match first_failed(send.requires@, failures, 0) {
            Some(error) => Some(ReleaseError::BarrierFailed(error)),
            None => None,
        }
    }
}

pub proof fn none_failed(
    barriers: Seq<BarrierId>,
    failures: Map<BarrierId, StorageError>,
    from: int,
)
    requires
        failures.dom().is_empty() || failures.is_empty(),
    ensures
        first_failed(barriers, failures, from) is None,
    decreases barriers.len() - from,
{
    if from < barriers.len() {
        assert(!failures.dom().contains(barriers[from]));
        none_failed(barriers, failures, from + 1);
    }
}

/// A barrier that failed and then completed is durable, and its failure
/// still refuses every send that requires it.
pub proof fn failed_then_durable(
    boot: BootId,
    barrier: BarrierId,
    error: StorageError,
    journal_seq: LocalJournalSeq,
    send: PendingSend,
    current: Ballot,
)
    requires
        barrier.boot_id == boot,
        send.requires@.contains(barrier),
    ensures
        ({
            let failed = StorageEvent::Failed { barrier_id: barrier, error };
            let durable = StorageEvent::JournalDurable { barrier_id: barrier, journal_seq };
            let seen = seen_after(
                seen_after(Set::empty(), Some(boot), failed),
                Some(boot),
                durable,
            );
            let failures = failures_after(
                failures_after(Map::empty(), Some(boot), failed),
                Some(boot),
                durable,
            );
            &&& !seen_after(Set::empty(), Some(boot), failed).contains(barrier)
            &&& seen.contains(barrier)
            &&& refusal(send, failures, current) is Some
        }),
{
    let failures = Map::<BarrierId, StorageError>::empty().insert(barrier, error);
    let at = choose|i: int| 0 <= i < send.requires@.len() && send.requires@[i] == barrier;
    some_failed(send.requires@, failures, 0, at);
}

pub proof fn some_failed(
    barriers: Seq<BarrierId>,
    failures: Map<BarrierId, StorageError>,
    from: int,
    at: int,
)
    requires
        0 <= from <= at < barriers.len(),
        failures.contains_key(barriers[at]),
    ensures
        first_failed(barriers, failures, from) is Some,
    decreases at - from,
{
    if from < at {
        some_failed(barriers, failures, from + 1, at);
    }
}

// Checking every held send, in publication order.
pub open spec fn increasing(orders: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < orders.len() ==> orders[i] < orders[j]
}

pub open spec fn has_order(refused: Seq<(u64, ReleaseError)>, order: u64) -> bool {
    exists|k: int| 0 <= k < refused.len() && (#[trigger] refused[k]).0 == order
}

pub open spec fn refused_orders(refused: Seq<(u64, ReleaseError)>) -> Seq<u64> {
    Seq::new(refused.len(), |k: int| refused[k].0)
}

pub open spec fn effects(sends: Map<u64, PendingSend>, orders: Seq<u64>) -> Seq<Effect> {
    orders.map_values(|order: u64| effect_of(sends[order]))
}

pub open spec fn drops_of(sends: Map<u64, PendingSend>, refused: Seq<(u64, ReleaseError)>) -> Seq<
    (PendingSend, ReleaseError),
> {
    refused.map_values(|r: (u64, ReleaseError)| (sends[r.0], r.1))
}

/// The sends neither released nor refused.
pub open spec fn left(
    now: Map<u64, PendingSend>,
    sends: Map<u64, PendingSend>,
    released: Seq<u64>,
    refused: Seq<(u64, ReleaseError)>,
) -> bool {
    &&& forall|o: u64| #[trigger]
        now.contains_key(o) <==> sends.contains_key(o) && !released.contains(o) && !has_order(
            refused,
            o,
        )
    &&& forall|o: u64| #[trigger] now.contains_key(o) ==> now[o] == sends[o]
}

// Where a held send is filed.
/// The newest of the first `upto` barriers not seen durable.
pub open spec fn newest_waiting(
    barriers: Seq<BarrierId>,
    seen: Set<BarrierId>,
    upto: int,
) -> Option<BarrierId>
    decreases upto,
{
    if upto <= 0 {
        None
    } else if !seen.contains(barriers[upto - 1]) {
        Some(barriers[upto - 1])
    } else {
        newest_waiting(barriers, seen, upto - 1)
    }
}

pub(super) open spec fn filing(
    send: PendingSend,
    seen: Set<BarrierId>,
    through: LocalJournalSeq,
) -> Filed {
    match newest_waiting(send.requires@, seen, send.requires@.len() as int) {
        Some(barrier) => Filed::Barrier(barrier),
        None => if send.context.required_journal_seq@ > through@ {
            Filed::Cut(send.context.required_journal_seq)
        } else {
            Filed::Ready
        },
    }
}

pub proof fn newest_waiting_is(barriers: Seq<BarrierId>, seen: Set<BarrierId>, upto: int)
    requires
        upto <= barriers.len(),
    ensures
        match newest_waiting(barriers, seen, upto) {
            None => forall|i: int| 0 <= i < upto ==> seen.contains(#[trigger] barriers[i]),
            Some(b) => !seen.contains(b) && exists|i: int|
                0 <= i < upto && #[trigger] barriers[i] == b,
        },
    decreases upto,
{
    if upto > 0 {
        newest_waiting_is(barriers, seen, upto - 1);
    }
}

pub proof fn newest_waiting_stays(
    barriers: Seq<BarrierId>,
    seen: Set<BarrierId>,
    barrier: BarrierId,
    upto: int,
)
    requires
        newest_waiting(barriers, seen, upto) != Some(barrier),
    ensures
        newest_waiting(barriers, seen.insert(barrier), upto) == newest_waiting(
            barriers,
            seen,
            upto,
        ),
    decreases upto,
{
    if upto > 0 && seen.contains(barriers[upto - 1]) {
        newest_waiting_stays(barriers, seen, barrier, upto - 1);
    }
}

pub(super) proof fn filing_ready(send: PendingSend, seen: Set<BarrierId>, through: LocalJournalSeq)
    ensures
        filing(send, seen, through) == Filed::Ready <==> prerequisites_hold(send, seen, through),
{
    newest_waiting_is(send.requires@, seen, send.requires@.len() as int);
}

// How many held sends each destination has.
pub(super) open spec fn destinations(held: Map<u64, Held>) -> Map<u64, PeerId> {
    held.map_values(|h: Held| h.send.to)
}

pub open spec fn bound_for(destinations: Map<u64, PeerId>, to: PeerId) -> Set<u64> {
    destinations.dom().filter(|o: u64| destinations[o] == to)
}

pub open spec fn count_to(destinations: Map<u64, PeerId>, to: PeerId) -> nat {
    bound_for(destinations, to).len()
}

/// The held sends to `to`.
pub open spec fn sends_to(sends: Map<u64, PendingSend>, to: PeerId) -> Set<u64> {
    sends.dom().filter(|o: u64| sends[o].to == to)
}

pub open spec fn counted(destinations: Map<u64, PeerId>, held_to: Seq<(PeerId, usize)>) -> bool {
    &&& forall|i: int, j: int|
        0 <= i < j < held_to.len() ==> (#[trigger] held_to[i]).0 != (#[trigger] held_to[j]).0
    &&& forall|i: int|
        0 <= i < held_to.len() ==> (#[trigger] held_to[i]).1 > 0 && held_to[i].1 == count_to(
            destinations,
            held_to[i].0,
        )
    &&& forall|o: u64| #[trigger]
        destinations.contains_key(o) ==> exists|i: int|
            0 <= i < held_to.len() && (#[trigger] held_to[i]).0 == destinations[o]
}

impl Outbox {
    /// The boot being recorded, once there is one.
    pub open(super) spec fn current_boot(self) -> Option<BootId> {
        self.boot
    }

    /// The ghost set: every barrier of this boot that received
    /// `JournalDurable`.
    pub open(super) spec fn seen(self) -> Set<BarrierId> {
        self.durable.seen@
    }

    /// The barriers that failed, with the first error each reported.
    pub open(super) spec fn failures(self) -> Map<BarrierId, StorageError> {
        self.failed@
    }

    /// The journal is durable through this sequence.
    pub open(super) spec fn through(self) -> LocalJournalSeq {
        self.durable_through
    }

    /// The publication order the next send takes.
    pub open(super) spec fn next_order(self) -> u64 {
        self.next
    }

    /// Every held send, by publication order.
    pub open(super) spec fn sends(self) -> Map<u64, PendingSend> {
        self.held@.map_values(|h: Held| h.send)
    }

    /// The refused sends not yet taken by `take_dropped`.
    pub open(super) spec fn drops(self) -> Seq<(PendingSend, ReleaseError)> {
        self.dropped@
    }

    /// What the storage events reported is as in `old`.
    pub open(super) spec fn same_facts(self, old: Outbox) -> bool {
        &&& self.current_boot() == old.current_boot()
        &&& self.seen() == old.seen()
        &&& self.failures() == old.failures()
        &&& self.through() == old.through()
    }

    /// What checking every held send in order releases and refuses.
    pub open(super) spec fn walked(
        self,
        current: Ballot,
        released: Seq<u64>,
        refused: Seq<(u64, ReleaseError)>,
    ) -> bool {
        &&& increasing(released)
        &&& forall|o: u64| #[trigger]
            released.contains(o) <==> self.sends().contains_key(o) && refusal(
                self.sends()[o],
                self.failures(),
                current,
            ) is None && prerequisites_hold(self.sends()[o], self.seen(), self.through())
        &&& increasing(refused_orders(refused))
        &&& forall|k: int|
            0 <= k < refused.len() ==> self.sends().contains_key((#[trigger] refused[k]).0)
                && refusal(self.sends()[refused[k].0], self.failures(), current) == Some(
                refused[k].1,
            )
        &&& forall|o: u64| #[trigger]
            self.sends().contains_key(o) && refusal(
                self.sends()[o],
                self.failures(),
                current,
            ) is Some ==> has_order(refused, o)
    }

    pub(super) open spec fn index_wf(self) -> bool {
        &&& btree_set_inv(&self.on_barrier)
        &&& btree_set_inv(&self.on_cut)
        &&& btree_set_inv(&self.ready)
    }

    /// Everything but the three index sets is as in `old`.
    pub(super) open spec fn same_but_index(self, old: Outbox) -> bool {
        &&& self.held == old.held
        &&& self.same_rest(old)
        &&& self.held_to == old.held_to
        &&& self.dropped == old.dropped
        &&& self.fresh == old.fresh
    }

    pub(super) open spec fn same_rest(self, old: Outbox) -> bool {
        &&& self.boot == old.boot
        &&& self.durable == old.durable
        &&& self.durable_through == old.durable_through
        &&& self.failed == old.failed
        &&& self.next == old.next
        &&& self.ballot == old.ballot
        &&& self.newly_failed == old.newly_failed
    }

    /// The same sends are held, wherever they are filed.
    pub(super) open spec fn same_sends(self, old: Outbox) -> bool {
        &&& self.sends() == old.sends()
        &&& self.held@.dom() == old.held@.dom()
        &&& self.same_rest(old)
        &&& self.dropped == old.dropped
        &&& self.fresh == old.fresh
    }

    pub(super) open spec fn kept(self) -> bool {
        &&& self.boot is Some
        &&& self.durable.boot == self.boot
        &&& self.durable.inv(self.failed@)
        &&& btree_map_wf(&self.failed)
        &&& btree_map_wf(&self.held)
        &&& forall|o: u64| #[trigger]
            self.held@.contains_key(o) ==> o < self.next && self.boot == Some(
                self.held@[o].send.context.boot_id,
            )
        &&& counted(destinations(self.held@), self.held_to@)
    }

    /// The three sets hold each held send where it is filed, except the
    /// sends of `out`, which are in none.
    pub(super) open spec fn indexed_but(self, out: Set<u64>) -> bool {
        &&& forall|b: BarrierId, o: u64| #[trigger]
            self.on_barrier@.contains((b, o)) <==> self.held@.contains_key(o) && !out.contains(o)
                && self.held@[o].filed == Filed::Barrier(b)
        &&& forall|s: LocalJournalSeq, o: u64| #[trigger]
            self.on_cut@.contains((s, o)) <==> self.held@.contains_key(o) && !out.contains(o)
                && self.held@[o].filed == Filed::Cut(s)
        &&& forall|o: u64| #[trigger]
            self.ready@.contains(o) <==> self.held@.contains_key(o) && !out.contains(o)
                && self.held@[o].filed == Filed::Ready
    }

    /// A send's filing, or the cut it waited on before the cut reached it.
    pub(super) open spec fn filed_or_reached(self, o: u64) -> bool {
        let held = self.held@[o];
        let now = filing(held.send, self.durable.seen@, self.durable_through);
        held.filed == now || now == Filed::Ready && held.filed == Filed::Cut(
            held.send.context.required_journal_seq,
        )
    }

    pub(super) open spec fn filed_but(self, out: Set<u64>) -> bool {
        &&& self.index_wf()
        &&& self.kept()
        &&& self.indexed_but(out)
        &&& forall|o: u64| #[trigger]
            self.held@.contains_key(o) && !out.contains(o) ==> self.filed_or_reached(o)
    }

    /// No send waits on a cut already reached.
    pub(super) open spec fn cut_ahead(self) -> bool {
        forall|key: (LocalJournalSeq, u64)| #[trigger]
            self.on_cut@.contains(key) ==> key.0@ > self.durable_through@
    }

    /// Every held send not published since the last release passed that
    /// release's ballot and failures.
    pub(super) open spec fn gated(self) -> bool {
        &&& increasing(self.fresh@)
        &&& forall|o: u64| #[trigger] self.fresh@.contains(o) ==> self.held@.contains_key(o)
        &&& forall|o: u64| #[trigger]
            self.sends().contains_key(o) && !self.fresh@.contains(o) ==> self.ballot is Some && (
            self.newly_failed || refusal(self.sends()[o], self.failed@, self.ballot->0) is None)
    }

    /// What every operation keeps: the summary answers as the ghost set, and
    /// every held send is filed where the index looks for it.
    pub open(super) spec fn inv(self) -> bool {
        &&& self.filed_but(Set::empty())
        &&& self.cut_ahead()
        &&& self.gated()
    }

    /// `order` was taken out of the outbox and of its index.
    pub(super) open spec fn taken(self, old: Outbox, order: u64) -> bool {
        &&& self.index_wf()
        &&& btree_map_wf(&self.held)
        &&& self.held@ == old.held@.remove(order)
        &&& counted(destinations(self.held@), self.held_to@)
        &&& self.on_barrier@ == match old.held@[order].filed {
            Filed::Barrier(barrier) => old.on_barrier@.remove((barrier, order)),
            _ => old.on_barrier@,
        }
        &&& self.on_cut@ == match old.held@[order].filed {
            Filed::Cut(seq) => old.on_cut@.remove((seq, order)),
            _ => old.on_cut@,
        }
        &&& self.ready@ == match old.held@[order].filed {
            Filed::Ready => old.ready@.remove(order),
            _ => old.ready@,
        }
        &&& self.same_rest(old)
        &&& self.dropped == old.dropped
        &&& self.fresh == old.fresh
    }
}

// The counts of `held_to`.
pub(super) proof fn counted_insert(
    before: Map<u64, Held>,
    after: Map<u64, Held>,
    held_to: Seq<(PeerId, usize)>,
    order: u64,
    index: int,
)
    requires
        counted(destinations(before), held_to),
        !before.contains_key(order),
        after.contains_key(order),
        after == before.insert(order, after[order]),
        after.dom().len() <= usize::MAX,
        0 <= index <= held_to.len(),
        index < held_to.len() ==> held_to[index].0 == after[order].send.to,
        index == held_to.len() ==> forall|i: int|
            0 <= i < index ==> (#[trigger] held_to[i]).0 != after[order].send.to,
    ensures
        index < held_to.len() ==> held_to[index].1 < usize::MAX,
        counted(
            destinations(after),
            if index < held_to.len() {
                held_to.update(index, (held_to[index].0, (held_to[index].1 + 1) as usize))
            } else {
                held_to.push((after[order].send.to, 1usize))
            },
        ),
{
    let to = after[order].send.to;
    let was = destinations(before);
    let now = destinations(after);
    assert(now =~= was.insert(order, to));
    assert forall|p: PeerId| p != to implies count_to(now, p) == count_to(was, p) by {
        assert(bound_for(now, p) =~= bound_for(was, p));
    }
    assert(bound_for(now, to) =~= bound_for(was, to).insert(order));
    assert(count_to(now, to) == count_to(was, to) + 1);
    assert(bound_for(now, to).subset_of(after.dom()));
    vstd::set_lib::lemma_len_subset(bound_for(now, to), after.dom());
    let then = if index < held_to.len() {
        held_to.update(index, (held_to[index].0, (held_to[index].1 + 1) as usize))
    } else {
        held_to.push((to, 1usize))
    };
    if index == held_to.len() {
        assert(bound_for(was, to) =~= Set::empty()) by {
            assert forall|o: u64| !#[trigger] bound_for(was, to).contains(o) by {
                if bound_for(was, to).contains(o) {
                    let i = choose|i: int|
                        0 <= i < held_to.len() && (#[trigger] held_to[i]).0 == was[o];
                    assert(held_to[i].0 == to);
                }
            }
        }
    }
    assert forall|o: u64| #[trigger] now.contains_key(o) implies exists|i: int|
        0 <= i < then.len() && (#[trigger] then[i]).0 == now[o] by {
        if o == order {
            assert(then[index].0 == to);
        } else {
            assert(was.contains_key(o));
            let i = choose|i: int| 0 <= i < held_to.len() && (#[trigger] held_to[i]).0 == was[o];
            assert(then[i].0 == now[o]);
        }
    }
}

pub(super) proof fn counted_remove(
    before: Map<u64, Held>,
    held_to: Seq<(PeerId, usize)>,
    order: u64,
    index: int,
)
    requires
        counted(destinations(before), held_to),
        before.contains_key(order),
        0 <= index <= held_to.len(),
        index < held_to.len() ==> held_to[index].0 == before[order].send.to,
        index == held_to.len() ==> forall|i: int|
            0 <= i < index ==> (#[trigger] held_to[i]).0 != before[order].send.to,
    ensures
        index < held_to.len(),
        held_to[index].1 > 0,
        ({
            let less = held_to.update(index, (held_to[index].0, (held_to[index].1 - 1) as usize));
            counted(
                destinations(before.remove(order)),
                if held_to[index].1 == 1 {
                    less.update(index, less.last()).drop_last()
                } else {
                    less
                },
            )
        }),
{
    let to = before[order].send.to;
    let was = destinations(before);
    let now = destinations(before.remove(order));
    assert(was.contains_key(order));
    assert(index < held_to.len()) by {
        let i = choose|i: int| 0 <= i < held_to.len() && (#[trigger] held_to[i]).0 == was[order];
        assert(held_to[i].0 == to);
    }
    assert(now =~= was.remove(order));
    assert forall|p: PeerId| p != to implies count_to(now, p) == count_to(was, p) by {
        assert(bound_for(now, p) =~= bound_for(was, p));
    }
    assert(bound_for(now, to) =~= bound_for(was, to).remove(order));
    assert(count_to(now, to) == count_to(was, to) - 1);
    let less = held_to.update(index, (held_to[index].0, (held_to[index].1 - 1) as usize));
    let then = if held_to[index].1 == 1 {
        less.update(index, less.last()).drop_last()
    } else {
        less
    };
    assert forall|o: u64| #[trigger] now.contains_key(o) implies exists|i: int|
        0 <= i < then.len() && (#[trigger] then[i]).0 == now[o] by {
        assert(was.contains_key(o));
        let i = choose|i: int| 0 <= i < held_to.len() && (#[trigger] held_to[i]).0 == was[o];
        if held_to[index].1 == 1 {
            assert(i != index) by {
                assert(bound_for(now, to).len() == 0);
                if i == index {
                    assert(bound_for(now, to).contains(o));
                    assert(bound_for(now, to) =~= Set::empty());
                }
            }
            if i == held_to.len() - 1 {
                assert(then[index].0 == now[o]);
            } else {
                assert(then[i].0 == now[o]);
            }
        } else {
            assert(then[i].0 == now[o]);
        }
    }
}

// Publishing.
pub(super) proof fn publish_keeps(old: Outbox, new: Outbox, order: u64, send: PendingSend)
    requires
        old.inv(),
        order == old.next,
        old.next < u64::MAX,
        old.boot == Some(send.context.boot_id),
        new.held@ == old.held@.insert(
            order,
            Held { send, filed: filing(send, old.durable.seen@, old.durable_through) },
        ),
        btree_map_wf(&new.held),
        new.index_wf(),
        new.on_barrier@ == match new.held@[order].filed {
            Filed::Barrier(barrier) => old.on_barrier@.insert((barrier, order)),
            _ => old.on_barrier@,
        },
        new.on_cut@ == match new.held@[order].filed {
            Filed::Cut(seq) => old.on_cut@.insert((seq, order)),
            _ => old.on_cut@,
        },
        new.ready@ == match new.held@[order].filed {
            Filed::Ready => old.ready@.insert(order),
            _ => old.ready@,
        },
        new.next == old.next + 1,
        new.boot == old.boot,
        new.durable == old.durable,
        new.durable_through == old.durable_through,
        new.failed == old.failed,
        new.ballot == old.ballot,
        new.newly_failed == old.newly_failed,
        new.fresh@ == old.fresh@.push(order),
        counted(destinations(new.held@), new.held_to@),
    ensures
        new.inv(),
        new.sends() == old.sends().insert(order, send),
{
    assert(!old.held@.contains_key(order));
    assert(new.sends() =~= old.sends().insert(order, send));
    assert forall|o: u64| #[trigger] new.held@.contains_key(o) implies new.filed_or_reached(o) by {
        if o != order {
            assert(old.held@.contains_key(o));
            assert(old.filed_or_reached(o));
        }
    }
    assert forall|o: u64| #[trigger] new.fresh@.contains(o) implies new.held@.contains_key(o) by {
        if o != order {
            assert(old.fresh@.contains(o));
        }
    }
    assert forall|o: u64| #[trigger]
        new.sends().contains_key(o) && !new.fresh@.contains(o) implies new.ballot is Some && (
    new.newly_failed || refusal(new.sends()[o], new.failed@, new.ballot->0) is None) by {
        assert(new.fresh@.last() == order);
        assert(o != order);
        assert(old.sends().contains_key(o));
        assert(!old.fresh@.contains(o)) by {
            if old.fresh@.contains(o) {
                let i = choose|i: int| 0 <= i < old.fresh@.len() && old.fresh@[i] == o;
                assert(new.fresh@[i] == o);
            }
        }
    }
    assert(increasing(new.fresh@)) by {
        assert forall|i: int| 0 <= i < old.fresh@.len() implies #[trigger] old.fresh@[i]
            < order by {
            assert(old.fresh@.contains(old.fresh@[i]));
        }
    }
}

// Observing.
/// The sends filed under a barrier just made durable, taken out of the
/// index; every other send is filed right, or on a cut just reached.
pub(super) proof fn completion_unfiles(
    old: Outbox,
    new: Outbox,
    barrier: BarrierId,
    waiting: Seq<u64>,
)
    requires
        old.inv(),
        new.index_wf(),
        forall|key: (BarrierId, u64)| #[trigger]
            new.on_barrier@.contains(key) <==> old.on_barrier@.contains(key) && !(key.0 == barrier
                && waiting.contains(key.1)),
        forall|o: u64| #[trigger] waiting.contains(o) <==> old.on_barrier@.contains((barrier, o)),
        new.on_cut == old.on_cut,
        new.ready == old.ready,
        new.held == old.held,
        new.boot == old.boot,
        new.durable.boot == old.boot,
        new.durable.inv(old.failed@),
        new.durable.seen@ == old.durable.seen@.insert(barrier),
        new.durable_through@ >= old.durable_through@,
        new.failed == old.failed,
        new.held_to == old.held_to,
        new.next == old.next,
    ensures
        new.filed_but(waiting.to_set()),
        forall|o: u64| #[trigger] waiting.contains(o) ==> new.held@.contains_key(o),
        new.durable_through == old.durable_through ==> new.cut_ahead(),
{
    let out = waiting.to_set();
    assert forall|o: u64| #[trigger]
        new.held@.contains_key(o) && !out.contains(o) implies new.filed_or_reached(o) by {
        assert(old.filed_or_reached(o));
        assert(!waiting.contains(o));
        assert(!old.on_barrier@.contains((barrier, o)));
        let send = old.held@[o].send;
        let len = send.requires@.len() as int;
        assert(newest_waiting(send.requires@, old.durable.seen@, len) != Some(barrier)) by {
            if newest_waiting(send.requires@, old.durable.seen@, len) == Some(barrier) {
                assert(old.held@[o].filed == Filed::Barrier(barrier));
            }
        }
        newest_waiting_stays(send.requires@, old.durable.seen@, barrier, len);
    }
    assert forall|b: BarrierId, o: u64| #[trigger]
        new.on_barrier@.contains((b, o)) <==> new.held@.contains_key(o) && !out.contains(o)
            && new.held@[o].filed == Filed::Barrier(b) by {
        assert(new.on_barrier@.contains((b, o)) <==> old.on_barrier@.contains((b, o)) && !(b
            == barrier && waiting.contains(o)));
        if waiting.contains(o) {
            assert(old.on_barrier@.contains((barrier, o)));
        }
    }
    assert forall|s: LocalJournalSeq, o: u64| #[trigger]
        new.on_cut@.contains((s, o)) <==> new.held@.contains_key(o) && !out.contains(o)
            && new.held@[o].filed == Filed::Cut(s) by {
        assert(old.on_cut@.contains((s, o)) <==> old.held@.contains_key(o) && old.held@[o].filed
            == Filed::Cut(s));
        if waiting.contains(o) {
            assert(old.on_barrier@.contains((barrier, o)));
        }
    }
    assert forall|o: u64| #[trigger]
        new.ready@.contains(o) <==> new.held@.contains_key(o) && !out.contains(o)
            && new.held@[o].filed == Filed::Ready by {
        assert(old.ready@.contains(o) <==> old.held@.contains_key(o) && old.held@[o].filed
            == Filed::Ready);
        if waiting.contains(o) {
            assert(old.on_barrier@.contains((barrier, o)));
        }
    }
    assert forall|o: u64| #[trigger] waiting.contains(o) implies new.held@.contains_key(o) by {
        assert(old.on_barrier@.contains((barrier, o)));
    }
}

/// Nothing waits on a barrier already durable.
pub(super) proof fn none_waits_on_durable(outbox: Outbox, barrier: BarrierId)
    requires
        outbox.inv(),
        outbox.durable.seen@.contains(barrier),
    ensures
        forall|o: u64| !#[trigger] outbox.on_barrier@.contains((barrier, o)),
{
    assert forall|o: u64| !#[trigger] outbox.on_barrier@.contains((barrier, o)) by {
        if outbox.on_barrier@.contains((barrier, o)) {
            let send = outbox.held@[o].send;
            assert(outbox.filed_or_reached(o));
            newest_waiting_is(send.requires@, outbox.durable.seen@, send.requires@.len() as int);
        }
    }
}

/// `held_to`'s count is of the sends themselves.
pub(super) proof fn counts_sends(outbox: Outbox, to: PeerId)
    requires
        counted(destinations(outbox.held@), outbox.held_to@),
    ensures
        count_to(destinations(outbox.held@), to) == sends_to(outbox.sends(), to).len(),
        (forall|i: int| 0 <= i < outbox.held_to@.len() ==> (#[trigger] outbox.held_to@[i]).0 != to)
            ==> count_to(destinations(outbox.held@), to) == 0,
{
    let now = destinations(outbox.held@);
    let sent = bound_for(now, to);
    assert(sent =~= sends_to(outbox.sends(), to));
    if forall|i: int| 0 <= i < outbox.held_to@.len() ==> (#[trigger] outbox.held_to@[i]).0 != to {
        assert forall|o: u64| !#[trigger] sent.contains(o) by {
            if sent.contains(o) {
                assert(now.contains_key(o));
            }
        }
        assert(sent =~= Set::empty());
    }
}

/// `reached` was popped from `before`, down to `now`.
pub open spec fn popped(
    before: Set<(LocalJournalSeq, u64)>,
    now: Set<(LocalJournalSeq, u64)>,
    reached: Seq<u64>,
) -> bool {
    &&& reached.no_duplicates()
    &&& forall|key: (LocalJournalSeq, u64)| #[trigger]
        now.contains(key) <==> before.contains(key) && !reached.contains(key.1)
    &&& forall|o: u64| #[trigger]
        reached.contains(o) ==> exists|s: LocalJournalSeq| #[trigger] before.contains((s, o))
}

pub open spec fn one_seq_each(on_cut: Set<(LocalJournalSeq, u64)>) -> bool {
    forall|s: LocalJournalSeq, t: LocalJournalSeq, o: u64| #[trigger]
        on_cut.contains((s, o)) && #[trigger] on_cut.contains((t, o)) ==> s == t
}

pub proof fn pop_reached(
    before: Set<(LocalJournalSeq, u64)>,
    now: Set<(LocalJournalSeq, u64)>,
    reached: Seq<u64>,
    seq: LocalJournalSeq,
    order: u64,
)
    requires
        one_seq_each(before),
        popped(before, now, reached),
        now.contains((seq, order)),
    ensures
        popped(before, now.remove((seq, order)), reached.push(order)),
{
    let more = reached.push(order);
    let after = now.remove((seq, order));
    assert forall|o: u64| #[trigger] more.contains(o) <==> reached.contains(o) || o == order by {
        if reached.contains(o) {
            let i = choose|i: int| 0 <= i < reached.len() && reached[i] == o;
            assert(more[i] == o);
        }
        if o == order {
            assert(more[reached.len() as int] == o);
        }
    }
    assert(before.contains((seq, order)) && !reached.contains(order));
    assert forall|key: (LocalJournalSeq, u64)| #[trigger]
        after.contains(key) <==> before.contains(key) && !more.contains(key.1) by {
        assert(now.contains(key) <==> before.contains(key) && !reached.contains(key.1));
        assert(key == (key.0, key.1));
    }
}

/// The first key of `on_cut` is its least, so past the cut there all are.
pub(super) proof fn first_is_least(
    on_cut: Set<(LocalJournalSeq, u64)>,
    keys: Seq<&(LocalJournalSeq, u64)>,
)
    requires
        increasing_seq(keys),
        keys.unref().to_set() == on_cut,
        keys.len() > 0,
    ensures
        on_cut.contains(*keys[0]),
        forall|key: (LocalJournalSeq, u64)| #[trigger]
            on_cut.contains(key) ==> keys[0].0@ <= key.0@,
{
    broadcast use vstd::laws_cmp::group_laws_cmp;

    index_keys_ordered();
    assert(obeys_cmp::<&(LocalJournalSeq, u64)>());
    assert(keys.unref()[0] == *keys[0]);
    assert forall|key: (LocalJournalSeq, u64)| #[trigger] on_cut.contains(key) implies keys[0].0@
        <= key.0@ by {
        assert(keys.unref().contains(key));
        let j = choose|j: int| 0 <= j < keys.len() && keys.unref()[j] == key;
        assert(*keys[j] == key);
        if j > 0 {
            assert(<&(LocalJournalSeq, u64) as OrdSpec>::cmp_spec(&keys[0], &keys[j]) is Less);
            assert(<(LocalJournalSeq, u64) as OrdSpec>::cmp_spec(keys[0], keys[j]) is Less);
        }
    }
}

pub(super) proof fn cut_unfiles(lagging: Outbox, new: Outbox, reached: Seq<u64>)
    requires
        lagging.filed_but(Set::empty()),
        new.index_wf(),
        new.same_but_index(lagging),
        new.on_barrier == lagging.on_barrier,
        new.ready == lagging.ready,
        popped(lagging.on_cut@, new.on_cut@, reached),
    ensures
        new.filed_but(reached.to_set()),
        forall|o: u64| #[trigger] reached.contains(o) ==> new.held@.contains_key(o),
{
    let out = reached.to_set();
    assert forall|o: u64| #[trigger] reached.contains(o) implies new.held@.contains_key(o)
        && exists|s: LocalJournalSeq| new.held@[o].filed == Filed::Cut(s) by {
        let s = choose|s: LocalJournalSeq| #[trigger] lagging.on_cut@.contains((s, o));
        assert(lagging.on_cut@.contains((s, o)));
    }
    assert forall|o: u64| #[trigger]
        new.held@.contains_key(o) && !out.contains(o) implies new.filed_or_reached(o) by {
        assert(lagging.filed_or_reached(o));
    }
    assert forall|b: BarrierId, o: u64| #[trigger]
        new.on_barrier@.contains((b, o)) <==> new.held@.contains_key(o) && !out.contains(o)
            && new.held@[o].filed == Filed::Barrier(b) by {
        assert(lagging.on_barrier@.contains((b, o)) <==> lagging.held@.contains_key(o)
            && lagging.held@[o].filed == Filed::Barrier(b));
        if reached.contains(o) {
        }
    }
    assert forall|s: LocalJournalSeq, o: u64| #[trigger]
        new.on_cut@.contains((s, o)) <==> new.held@.contains_key(o) && !out.contains(o)
            && new.held@[o].filed == Filed::Cut(s) by {
        assert(lagging.on_cut@.contains((s, o)) <==> lagging.held@.contains_key(o)
            && lagging.held@[o].filed == Filed::Cut(s));
    }
    assert forall|o: u64| #[trigger]
        new.ready@.contains(o) <==> new.held@.contains_key(o) && !out.contains(o)
            && new.held@[o].filed == Filed::Ready by {
        assert(lagging.ready@.contains(o) <==> lagging.held@.contains_key(o)
            && lagging.held@[o].filed == Filed::Ready);
        if reached.contains(o) {
        }
    }
}

/// One send of `refile` filed again.
pub(super) proof fn refiled(before: Outbox, after: Outbox, out: Set<u64>, order: u64, filed: Filed)
    requires
        before.filed_but(out),
        out.contains(order),
        before.held@.contains_key(order),
        filed == filing(before.held@[order].send, before.durable.seen@, before.durable_through),
        after.index_wf(),
        btree_map_wf(&after.held),
        after.held@ == before.held@.insert(order, Held { send: before.held@[order].send, filed }),
        after.on_barrier@ == match filed {
            Filed::Barrier(barrier) => before.on_barrier@.insert((barrier, order)),
            _ => before.on_barrier@,
        },
        after.on_cut@ == match filed {
            Filed::Cut(seq) => before.on_cut@.insert((seq, order)),
            _ => before.on_cut@,
        },
        after.ready@ == match filed {
            Filed::Ready => before.ready@.insert(order),
            _ => before.ready@,
        },
        after.same_rest(before),
        after.held_to == before.held_to,
        after.dropped == before.dropped,
        after.fresh == before.fresh,
    ensures
        after.filed_but(out.remove(order)),
        after.same_sends(before),
        before.cut_ahead() ==> after.cut_ahead(),
{
    let less = out.remove(order);
    assert(after.sends() =~= before.sends());
    assert(after.held@.dom() =~= before.held@.dom());
    assert(destinations(after.held@) =~= destinations(before.held@));
    assert forall|o: u64| #[trigger]
        after.held@.contains_key(o) && !less.contains(o) implies after.filed_or_reached(o) by {
        if o != order {
            assert(before.held@.contains_key(o) && !out.contains(o));
            assert(before.filed_or_reached(o));
        }
    }
}

// Sequences.
pub proof fn skip_first(s: Seq<u64>, i: int)
    requires
        s.no_duplicates(),
        0 <= i < s.len(),
    ensures
        s.contains(s[i]),
        s.skip(i).to_set().contains(s[i]),
        s.skip(i).to_set().remove(s[i]) == s.skip(i + 1).to_set(),
{
    let (now, next) = (s.skip(i), s.skip(i + 1));
    assert(now[0] == s[i]);
    assert forall|o: u64| #[trigger]
        now.to_set().remove(s[i]).contains(o) <==> next.to_set().contains(o) by {
        if now.contains(o) && o != s[i] {
            let k = choose|k: int| 0 <= k < now.len() && now[k] == o;
            assert(next[k - 1] == o);
        }
        if next.contains(o) {
            let k = choose|k: int| 0 <= k < next.len() && next[k] == o;
            assert(now[k + 1] == o);
            assert(s[i + 1 + k] == o);
        }
    }
    assert(now.to_set().remove(s[i]) =~= next.to_set());
}

pub proof fn take_more(s: Seq<u64>, i: int)
    requires
        0 <= i < s.len(),
    ensures
        s.contains(s[i]),
        s.take(i + 1) == s.take(i).push(s[i]),
        forall|o: u64| #[trigger] s.take(i + 1).contains(o) <==> s.take(i).contains(o) || o == s[i],
{
    assert(s.take(i + 1) =~= s.take(i).push(s[i]));
    assert forall|o: u64| #[trigger]
        s.take(i + 1).contains(o) <==> s.take(i).contains(o) || o == s[i] by {
        if s.take(i).contains(o) {
            let k = choose|k: int| 0 <= k < i && s.take(i)[k] == o;
            assert(s.take(i + 1)[k] == o);
        }
        assert(s.take(i + 1)[i] == s[i]);
    }
}

/// The keys an ordered map or set yields, as numbers.
pub proof fn keys_increase(keys: Seq<&u64>)
    requires
        increasing_seq(keys),
    ensures
        increasing(keys.unref()),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;

    assert(obeys_cmp::<&u64>());
    assert forall|i: int, j: int| 0 <= i < j < keys.len() implies keys.unref()[i]
        < keys.unref()[j] by {
        assert(<&u64 as OrdSpec>::cmp_spec(&keys[i], &keys[j]) is Less);
        assert(<u64 as OrdSpec>::cmp_spec(keys[i], keys[j]) is Less);
    }
}

/// What iterating `held` yields: every entry, in order.
pub(super) proof fn entries_in_order(held: Map<u64, Held>, entries: Seq<(&u64, &Held)>)
    requires
        increasing_seq(entries.map_values(|kv: (&u64, &Held)| *kv.0)),
        forall|i: int|
            #![trigger entries[i]]
            0 <= i < entries.len() ==> held.contains_key(*entries[i].0),
        forall|o: u64| #[trigger] held.contains_key(o) ==> entries.contains((&o, &held[o])),
    ensures
        increasing(orders_of(entries)),
        forall|o: u64| #[trigger] orders_of(entries).contains(o) <==> held.contains_key(o),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;

    let orders = orders_of(entries);
    assert(orders =~= entries.map_values(|kv: (&u64, &Held)| *kv.0));
    assert(obeys_cmp::<u64>());
    assert forall|i: int, j: int| 0 <= i < j < orders.len() implies orders[i] < orders[j] by {
        assert(orders[i].cmp_spec(&orders[j]) is Less);
    }
    assert forall|o: u64| #[trigger] orders.contains(o) <==> held.contains_key(o) by {
        if held.contains_key(o) {
            let i = choose|i: int| 0 <= i < entries.len() && entries[i] == (&o, &held[o]);
            assert(orders[i] == o);
        }
        if orders.contains(o) {
            let i = choose|i: int| 0 <= i < orders.len() && orders[i] == o;
            assert(held.contains_key(*entries[i].0));
        }
    }
}

pub(super) open spec fn orders_of(entries: Seq<(&u64, &Held)>) -> Seq<u64> {
    Seq::new(entries.len(), |i: int| *entries[i].0)
}

// Releasing.
/// Every index set and count agrees after `take`.
pub(super) proof fn taken_filed(before: Outbox, after: Outbox, order: u64)
    requires
        before.filed_but(Set::empty()),
        before.held@.contains_key(order),
        after.taken(before, order),
    ensures
        after.filed_but(Set::empty()),
        before.cut_ahead() ==> after.cut_ahead(),
        after.sends() == before.sends().remove(order),
{
    assert(after.sends() =~= before.sends().remove(order));
    assert forall|o: u64| #[trigger] after.held@.contains_key(o) implies after.filed_or_reached(
        o,
    ) by {
        assert(before.held@.contains_key(o));
        assert(before.filed_or_reached(o));
    }
}

/// `release` has checked the first `index` of `candidates`.
pub(super) open spec fn refusing(
    old: Outbox,
    now: Outbox,
    current: Ballot,
    candidates: Seq<u64>,
    index: int,
    refused: Seq<(u64, ReleaseError)>,
) -> bool {
    &&& old.inv()
    &&& now.filed_but(Set::empty())
    &&& now.cut_ahead()
    &&& now.same_facts(old)
    &&& now.next == old.next
    &&& now.fresh@.len() == 0
    &&& now.ballot == Some(current)
    &&& !now.newly_failed
    &&& increasing(candidates)
    &&& forall|o: u64| #[trigger] candidates.contains(o) ==> old.sends().contains_key(o)
    &&& forall|o: u64| #[trigger]
        old.sends().contains_key(o) && refusal(old.sends()[o], old.failures(), current) is Some
            ==> candidates.contains(o)
    &&& forall|k: int|
        0 <= k < refused.len() ==> old.sends().contains_key((#[trigger] refused[k]).0) && refusal(
            old.sends()[refused[k].0],
            old.failures(),
            current,
        ) == Some(refused[k].1)
    &&& forall|k: int, j: int|
        0 <= k < refused.len() && index <= j < candidates.len() ==> (#[trigger] refused[k]).0
            < #[trigger] candidates[j]
    &&& increasing(refused_orders(refused))
    &&& forall|j: int|
        0 <= j < index && refusal(
            old.sends()[#[trigger] candidates[j]],
            old.failures(),
            current,
        ) is Some ==> has_order(refused, candidates[j])
    &&& forall|o: u64| #[trigger]
        now.sends().contains_key(o) <==> old.sends().contains_key(o) && !has_order(refused, o)
    &&& forall|o: u64| #[trigger] now.sends().contains_key(o) ==> now.sends()[o] == old.sends()[o]
    &&& now.drops() == old.drops() + drops_of(old.sends(), refused)
}

pub(super) proof fn refusing_refuses(
    old: Outbox,
    before: Outbox,
    after: Outbox,
    current: Ballot,
    candidates: Seq<u64>,
    index: int,
    refused: Seq<(u64, ReleaseError)>,
    reason: ReleaseError,
)
    requires
        refusing(old, before, current, candidates, index, refused),
        0 <= index < candidates.len(),
        refusal(old.sends()[candidates[index]], old.failures(), current) == Some(reason),
        after.filed_but(Set::empty()),
        after.cut_ahead(),
        after.same_rest(before),
        after.fresh == before.fresh,
        after.sends() == before.sends().remove(candidates[index]),
        after.drops() == before.drops().push((old.sends()[candidates[index]], reason)),
    ensures
        refusing(
            old,
            after,
            current,
            candidates,
            index + 1,
            refused.push((candidates[index], reason)),
        ),
{
    let order = candidates[index];
    let more = refused.push((order, reason));
    assert(refused_orders(more) =~= refused_orders(refused).push(order));
    assert forall|o: u64| has_order(more, o) <==> has_order(refused, o) || o == order by {
        if has_order(refused, o) {
            let k = choose|k: int| 0 <= k < refused.len() && (#[trigger] refused[k]).0 == o;
            assert(more[k].0 == o);
        }
        assert(more[refused.len() as int].0 == order);
    }
    assert(drops_of(old.sends(), more) =~= drops_of(old.sends(), refused).push(
        (old.sends()[order], reason),
    ));
    assert(after.drops() =~= old.drops() + drops_of(old.sends(), more));
    assert(candidates.contains(order));
}

/// The orders ready to release, `index` of them released.
pub(super) open spec fn releasing(
    checked: Outbox,
    now: Outbox,
    ready: Seq<u64>,
    index: int,
    released: Seq<Effect>,
) -> bool {
    &&& increasing(ready)
    &&& checked.filed_but(Set::empty())
    &&& checked.cut_ahead()
    &&& forall|o: u64| #[trigger]
        ready.contains(o) <==> checked.held@.contains_key(o) && checked.held@[o].filed
            == Filed::Ready
    &&& now.index_wf()
    &&& now.ready@ == Set::<u64>::empty()
    &&& now.on_barrier@ == checked.on_barrier@
    &&& now.on_cut@ == checked.on_cut@
    &&& now.same_rest(checked)
    &&& now.dropped == checked.dropped
    &&& now.fresh == checked.fresh
    &&& btree_map_wf(&now.held)
    &&& counted(destinations(now.held@), now.held_to@)
    &&& forall|o: u64| #[trigger]
        now.held@.contains_key(o) <==> checked.held@.contains_key(o) && !ready.take(index).contains(
            o,
        )
    &&& forall|o: u64| #[trigger] now.held@.contains_key(o) ==> now.held@[o] == checked.held@[o]
    &&& released == effects(checked.sends(), ready.take(index))
}

pub(super) proof fn releasing_releases(
    checked: Outbox,
    before: Outbox,
    after: Outbox,
    ready: Seq<u64>,
    index: int,
    released: Seq<Effect>,
)
    requires
        releasing(checked, before, ready, index, released),
        0 <= index < ready.len(),
        before.held@.contains_key(ready[index]),
        after.taken(before, ready[index]),
    ensures
        releasing(
            checked,
            after,
            ready,
            index + 1,
            released.push(effect_of(checked.sends()[ready[index]])),
        ),
{
    let order = ready[index];
    assert(ready.take(index + 1) =~= ready.take(index).push(order));
    assert(ready.contains(order));
    assert(effects(checked.sends(), ready.take(index + 1)) =~= effects(
        checked.sends(),
        ready.take(index),
    ).push(effect_of(checked.sends()[order])));
    assert forall|o: u64|
        ready.take(index + 1).contains(o) <==> ready.take(index).contains(o) || o == order by {
        if ready.take(index).contains(o) {
            let i = choose|i: int| 0 <= i < index && ready.take(index)[i] == o;
            assert(ready.take(index + 1)[i] == o);
        }
        assert(ready.take(index + 1)[index] == order);
    }
    assert(after.ready@ =~= Set::empty());
}

pub(super) proof fn release_ends(
    old: Outbox,
    checked: Outbox,
    now: Outbox,
    current: Ballot,
    candidates: Seq<u64>,
    refused: Seq<(u64, ReleaseError)>,
    ready: Seq<u64>,
    released: Seq<Effect>,
)
    requires
        refusing(old, checked, current, candidates, candidates.len() as int, refused),
        releasing(checked, now, ready, ready.len() as int, released),
    ensures
        now.inv(),
        now.same_facts(old),
        old.walked(current, ready, refused),
        released == effects(old.sends(), ready),
        now.drops() == old.drops() + drops_of(old.sends(), refused),
        left(now.sends(), old.sends(), ready, refused),
{
    assert(ready.take(ready.len() as int) =~= ready);
    // A send no longer refused is refused by nothing now.
    assert forall|o: u64| #[trigger] checked.sends().contains_key(o) implies refusal(
        old.sends()[o],
        old.failures(),
        current,
    ) is None by {
        if refusal(old.sends()[o], old.failures(), current) is Some {
            assert(candidates.contains(o));
            let j = choose|j: int| 0 <= j < candidates.len() && candidates[j] == o;
            assert(has_order(refused, candidates[j]));
        }
    }
    assert forall|o: u64| #[trigger] checked.held@.contains_key(o) implies (checked.held@[o].filed
        == Filed::Ready <==> prerequisites_hold(
        checked.held@[o].send,
        old.seen(),
        old.through(),
    )) by {
        let held = checked.held@[o];
        assert(checked.filed_or_reached(o));
        filing_ready(held.send, old.seen(), old.through());
        match held.filed {
            Filed::Cut(seq) => assert(checked.on_cut@.contains((seq, o))),
            _ => {},
        }
    }
    assert forall|o: u64| #[trigger]
        ready.contains(o) <==> old.sends().contains_key(o) && refusal(
            old.sends()[o],
            old.failures(),
            current,
        ) is None && prerequisites_hold(old.sends()[o], old.seen(), old.through()) by {
        assert(checked.sends().contains_key(o) <==> checked.held@.contains_key(o));
        if old.sends().contains_key(o) && refusal(old.sends()[o], old.failures(), current) is None {
            assert(!has_order(refused, o));
            assert(checked.sends().contains_key(o));
        }
    }
    assert forall|o: u64| #[trigger]
        old.sends().contains_key(o) && refusal(
            old.sends()[o],
            old.failures(),
            current,
        ) is Some implies has_order(refused, o) by {
        assert(!checked.sends().contains_key(o));
    }
    assert forall|i: int| 0 <= i < ready.len() implies old.sends()[#[trigger] ready[i]]
        == checked.sends()[ready[i]] by {
        assert(ready.contains(ready[i]));
        assert(checked.sends().contains_key(ready[i]));
    }
    assert(released =~= effects(old.sends(), ready));
    assert forall|o: u64| #[trigger] now.held@.contains_key(o) implies now.filed_or_reached(o) by {
        assert(checked.filed_or_reached(o));
    }
    assert forall|b: BarrierId, o: u64| #[trigger]
        now.on_barrier@.contains((b, o)) <==> now.held@.contains_key(o) && now.held@[o].filed
            == Filed::Barrier(b) by {
        assert(checked.on_barrier@.contains((b, o)) <==> checked.held@.contains_key(o)
            && checked.held@[o].filed == Filed::Barrier(b));
        assert(ready.contains(o) ==> checked.held@[o].filed == Filed::Ready);
    }
    assert forall|s: LocalJournalSeq, o: u64| #[trigger]
        now.on_cut@.contains((s, o)) <==> now.held@.contains_key(o) && now.held@[o].filed
            == Filed::Cut(s) by {
        assert(checked.on_cut@.contains((s, o)) <==> checked.held@.contains_key(o)
            && checked.held@[o].filed == Filed::Cut(s));
        assert(ready.contains(o) ==> checked.held@[o].filed == Filed::Ready);
    }
    assert forall|o: u64| #[trigger]
        now.sends().contains_key(o) implies checked.sends().contains_key(o) && now.sends()[o]
        == checked.sends()[o] by {
        assert(now.held@.contains_key(o));
    }
}

/// Two walks agree: `walked` names one answer.
pub proof fn walk_is_one(
    outbox: Outbox,
    current: Ballot,
    released: Seq<u64>,
    refused: Seq<(u64, ReleaseError)>,
    released_too: Seq<u64>,
    refused_too: Seq<(u64, ReleaseError)>,
)
    requires
        outbox.walked(current, released, refused),
        outbox.walked(current, released_too, refused_too),
    ensures
        released == released_too,
        refused == refused_too,
{
    same_increasing(released, released_too);
    let orders = refused_orders(refused);
    let orders_too = refused_orders(refused_too);
    assert forall|o: u64| orders.contains(o) <==> orders_too.contains(o) by {
        if orders.contains(o) {
            let k = choose|k: int| 0 <= k < orders.len() && orders[k] == o;
            assert(refused[k].0 == o);
            assert(has_order(refused_too, o));
            let j = choose|j: int| 0 <= j < refused_too.len() && (#[trigger] refused_too[j]).0 == o;
            assert(orders_too[j] == o);
        }
        if orders_too.contains(o) {
            let k = choose|k: int| 0 <= k < orders_too.len() && orders_too[k] == o;
            assert(refused_too[k].0 == o);
            assert(has_order(refused, o));
            let j = choose|j: int| 0 <= j < refused.len() && (#[trigger] refused[j]).0 == o;
            assert(orders[j] == o);
        }
    }
    same_increasing(orders, orders_too);
    assert forall|k: int| 0 <= k < refused.len() implies refused[k] == refused_too[k] by {
        assert(orders[k] == orders_too[k]);
        assert(refused[k].0 == refused_too[k].0);
    }
    assert(refused =~= refused_too);
}

pub proof fn same_increasing(a: Seq<u64>, b: Seq<u64>)
    requires
        increasing(a),
        increasing(b),
        forall|o: u64| a.contains(o) <==> b.contains(o),
    ensures
        a == b,
    decreases a.len(),
{
    if a.len() == 0 {
        if b.len() > 0 {
            assert(b.contains(b[0]));
        }
        assert(a =~= b);
    } else {
        assert(a.contains(a.last()));
        assert(b.len() > 0);
        assert(b.contains(b.last()));
        assert(a.last() == b.last());
        let (c, d) = (a.drop_last(), b.drop_last());
        assert forall|o: u64| c.contains(o) <==> d.contains(o) by {
            if c.contains(o) {
                let i = choose|i: int| 0 <= i < c.len() && c[i] == o;
                assert(a[i] == o);
                assert(a.contains(o));
                let j = choose|j: int| 0 <= j < b.len() && b[j] == o;
                assert(d[j] == o);
            }
            if d.contains(o) {
                let i = choose|i: int| 0 <= i < d.len() && d[i] == o;
                assert(b[i] == o);
                assert(b.contains(o));
                let j = choose|j: int| 0 <= j < a.len() && a[j] == o;
                assert(c[j] == o);
            }
        }
        same_increasing(c, d);
        assert(a =~= c.push(a.last()));
        assert(b =~= d.push(b.last()));
    }
}

impl Outbox {
    /// The walk, `upto` of `orders` into it.
    pub(super) open spec fn walked_to(
        self,
        current: Ballot,
        orders: Seq<u64>,
        upto: int,
        released: Seq<u64>,
        refused: Seq<(u64, ReleaseError)>,
    ) -> bool {
        &&& increasing(orders)
        &&& forall|o: u64| #[trigger] orders.contains(o) <==> self.sends().contains_key(o)
        &&& 0 <= upto <= orders.len()
        &&& increasing(released)
        &&& increasing(refused_orders(refused))
        &&& forall|k: int, j: int|
            0 <= k < released.len() && upto <= j < orders.len() ==> #[trigger] released[k]
                < #[trigger] orders[j]
        &&& forall|k: int, j: int|
            0 <= k < refused.len() && upto <= j < orders.len() ==> (#[trigger] refused[k]).0
                < #[trigger] orders[j]
        &&& forall|k: int|
            0 <= k < released.len() ==> self.walk_releases(current, #[trigger] released[k])
        &&& forall|k: int|
            0 <= k < refused.len() ==> self.sends().contains_key((#[trigger] refused[k]).0)
                && refusal(self.sends()[refused[k].0], self.failures(), current) == Some(
                refused[k].1,
            )
        &&& forall|j: int|
            0 <= j < upto ==> {
                &&& self.walk_releases(current, #[trigger] orders[j]) ==> released.contains(
                    orders[j],
                )
                &&& refusal(self.sends()[orders[j]], self.failures(), current) is Some
                    ==> has_order(refused, orders[j])
            }
    }

    pub(super) open spec fn walk_releases(self, current: Ballot, o: u64) -> bool {
        &&& self.sends().contains_key(o)
        &&& refusal(self.sends()[o], self.failures(), current) is None
        &&& prerequisites_hold(self.sends()[o], self.seen(), self.through())
    }
}

/// One more held send walked.
pub(super) proof fn walk_steps(
    outbox: Outbox,
    current: Ballot,
    orders: Seq<u64>,
    upto: int,
    released: Seq<u64>,
    refused: Seq<(u64, ReleaseError)>,
    released_after: Seq<u64>,
    refused_after: Seq<(u64, ReleaseError)>,
)
    requires
        outbox.walked_to(current, orders, upto, released, refused),
        upto < orders.len(),
        released_after == if outbox.walk_releases(current, orders[upto]) {
            released.push(orders[upto])
        } else {
            released
        },
        refused_after == match refusal(outbox.sends()[orders[upto]], outbox.failures(), current) {
            Some(reason) => refused.push((orders[upto], reason)),
            None => refused,
        },
    ensures
        outbox.walked_to(current, orders, upto + 1, released_after, refused_after),
{
    let order = orders[upto];
    assert(orders.contains(order));
    if refusal(outbox.sends()[order], outbox.failures(), current) is Some {
        assert(refused_orders(refused_after) =~= refused_orders(refused).push(order));
    }
    assert forall|o: u64| released.contains(o) implies released_after.contains(o) by {
        let k = choose|k: int| 0 <= k < released.len() && released[k] == o;
        assert(released_after[k] == o);
    }
    assert forall|o: u64| has_order(refused, o) implies has_order(refused_after, o) by {
        let k = choose|k: int| 0 <= k < refused.len() && (#[trigger] refused[k]).0 == o;
        assert(refused_after[k].0 == o);
    }
    if outbox.walk_releases(current, order) {
        assert(released_after[released.len() as int] == order);
    }
    if refusal(outbox.sends()[order], outbox.failures(), current) is Some {
        assert(refused_after[refused.len() as int].0 == order);
    }
}

pub(super) proof fn walk_ends(
    outbox: Outbox,
    current: Ballot,
    orders: Seq<u64>,
    released: Seq<u64>,
    refused: Seq<(u64, ReleaseError)>,
)
    requires
        outbox.walked_to(current, orders, orders.len() as int, released, refused),
    ensures
        outbox.walked(current, released, refused),
{
    assert forall|o: u64| #[trigger] released.contains(o) <==> outbox.walk_releases(current, o) by {
        if outbox.walk_releases(current, o) {
            assert(orders.contains(o));
            let j = choose|j: int| 0 <= j < orders.len() && orders[j] == o;
            assert(released.contains(orders[j]));
        }
    }
    assert forall|o: u64| #[trigger]
        outbox.sends().contains_key(o) && refusal(
            outbox.sends()[o],
            outbox.failures(),
            current,
        ) is Some implies has_order(refused, o) by {
        assert(orders.contains(o));
        let j = choose|j: int| 0 <= j < orders.len() && orders[j] == o;
        assert(has_order(refused, orders[j]));
    }
}

} // verus!
