//! Kani harnesses of the outbox (task-d136). Run by
//! `scripts/ci/check_kani.py`.

use alloc::alloc::{AllocError, Allocator, Global, Layout};
use alloc::vec;
use core::cmp::{Ordering, PartialEq as Equality};
use core::ptr::NonNull;

use coord_types::ids::{ConfigurationEpoch, DomainId, ReplicaId};

use super::*;
use crate::bounded::{BOOT, GENERATION, barrier};

fn epoch() -> ConfigurationEpoch {
    match ConfigurationEpoch::new(1) {
        Ok(e) => e,
        Err(_) => unreachable!(),
    }
}

/// `[u8; 16]`'s comparisons without a loop over the bytes, which every
/// lookup would otherwise unwind. `the_stubs_are_the_comparisons` holds
/// them to the derived ones.
fn word(bytes: &[u8; 16]) -> u128 {
    u128::from_be_bytes(*bytes)
}

fn boot_eq(a: &BootId, b: &BootId) -> bool {
    word(&a.0) == word(&b.0)
}

fn boot_cmp(a: &BootId, b: &BootId) -> Ordering {
    word(&a.0).cmp(&word(&b.0))
}

fn replica_eq(a: &ReplicaId, b: &ReplicaId) -> bool {
    word(&a.0) == word(&b.0)
}

fn replica_cmp(a: &ReplicaId, b: &ReplicaId) -> Ordering {
    word(&a.0).cmp(&word(&b.0))
}

#[kani::proof]
#[kani::unwind(17)]
fn the_stubs_are_the_comparisons() {
    let (a, b): ([u8; 16], [u8; 16]) = (kani::any(), kani::any());
    assert!((BootId(a) == BootId(b)) == boot_eq(&BootId(a), &BootId(b)));
    assert!(BootId(a).cmp(&BootId(b)) == boot_cmp(&BootId(a), &BootId(b)));
    assert!((ReplicaId(a) == ReplicaId(b)) == replica_eq(&ReplicaId(a), &ReplicaId(b)));
    assert!(ReplicaId(a).cmp(&ReplicaId(b)) == replica_cmp(&ReplicaId(a), &ReplicaId(b)));
}

/// [`lane`] without its loop.
fn lane_of(sequence: u64) -> usize {
    if sequence >= LANE_STARTS[4] {
        4
    } else if sequence >= LANE_STARTS[3] {
        3
    } else if sequence >= LANE_STARTS[2] {
        2
    } else if sequence >= LANE_STARTS[1] {
        1
    } else {
        0
    }
}

#[kani::proof]
#[kani::unwind(6)]
fn the_lane_stub_is_the_lane() {
    let sequence: u64 = kani::any();
    assert!(lane(sequence) == lane_of(sequence));
}

/// The sequences a harness's barriers take: 1 to this.
const SEQUENCES: u64 = 3;

fn any_barrier() -> u64 {
    let i: u64 = kani::any();
    kani::assume(1 <= i && i <= SEQUENCES);
    i
}

fn any_seq() -> LocalJournalSeq {
    let n: u64 = kani::any();
    kani::assume(n <= 3);
    match LocalJournalSeq::new(n) {
        Ok(s) => s,
        Err(_) => unreachable!(),
    }
}

fn any_ballot() -> Ballot {
    Ballot {
        epoch: epoch(),
        number: if kani::any() { 1 } else { 2 },
        leader: ReplicaId([1; 16]),
    }
}

fn any_error() -> StorageError {
    if kani::any() {
        StorageError::NoSpace
    } else {
        StorageError::Indeterminate
    }
}

/// A completion fed to an outbox, and what [`Outbox::observe`] said of it.
struct Fed {
    sequence: u64,
    /// `JournalDurable`, and not `Failed`.
    durable: bool,
    changed: bool,
}

/// `JournalDurable`, at `journal_seq`, or `Failed` for one of the barriers.
fn any_completion(outbox: &mut Outbox, journal_seq: LocalJournalSeq) -> Fed {
    let sequence = any_barrier();
    let durable = kani::any();
    let changed = if durable {
        outbox.observe(&StorageEvent::JournalDurable {
            barrier_id: barrier(sequence),
            journal_seq,
        })
    } else {
        outbox.observe(&StorageEvent::Failed {
            barrier_id: barrier(sequence),
            error: any_error(),
        })
    };
    Fed {
        sequence,
        durable,
        changed,
    }
}

/// The attributes every harness over histories takes, and `$stub`s beside
/// them.
macro_rules! history {
    ($(#[$attr:meta])* $name:ident, |$outbox:ident| $body:block) => {
        $(#[$attr])*
        #[kani::proof]
        #[kani::unwind(4)]
        #[kani::stub(<BootId as Equality>::eq, boot_eq)]
        #[kani::stub(<BootId as core::cmp::Ord>::cmp, boot_cmp)]
        #[kani::stub(<ReplicaId as Equality>::eq, replica_eq)]
        #[kani::stub(<ReplicaId as core::cmp::Ord>::cmp, replica_cmp)]
        fn $name() {
            let mut $outbox = Outbox::new(BOOT);
            $body;
            core::mem::forget($outbox);
        }
    };
}

history! {
    /// `is_durable` answers as the set of barriers that received
    /// `JournalDurable`, whatever failed and in whatever order. A completion
    /// is new exactly when its barrier was not in that set: the journal's cut
    /// never moves here, so `observe` answers what `Durable::insert` did.
    #[kani::stub(lane, lane_of)]
    is_durable_is_the_set_of_durable_completions, |outbox| {
        let mut fed: u64 = 0;
        macro_rules! step {
            () => {
                let event = any_completion(&mut outbox, LocalJournalSeq::ZERO);
                if event.durable {
                    assert!(event.changed == (fed & (1 << event.sequence) == 0));
                    fed |= 1 << event.sequence;
                }
                let asked = any_barrier();
                assert!(outbox.is_durable(&barrier(asked)) == (fed & (1 << asked) != 0));
            };
        }
        step!();
        step!();
        step!();
        step!();
    }
}

/// [`Durable`] as the set it answers as, one bit a sequence in the first
/// floor: what `is_durable_is_the_set_of_durable_completions` shows it is,
/// in what it holds and in what `insert` returns.
/// The release harnesses take it in `Durable`'s place, so each checks the
/// index alone.
fn set_contains(durable: &Durable, barrier: &BarrierId) -> bool {
    durable.floors[0] & (1 << (barrier.sequence & 63)) != 0
}

fn set_insert(
    durable: &mut Durable,
    barrier: BarrierId,
    _: &BTreeMap<BarrierId, StorageError>,
) -> bool {
    let inserted = !set_contains(durable, &barrier);
    durable.floors[0] |= 1 << (barrier.sequence & 63);
    inserted
}

fn set_settled(_: &mut Durable, _: BarrierId, _: &BTreeMap<BarrierId, StorageError>) {}

/// Where every send of a harness goes.
const TO: PeerId = PeerId {
    replica: ReplicaId([3; 16]),
    incarnation: GENERATION,
};

/// A send that requires two barriers, which may be the same one, under
/// either ballot and any cut.
fn any_send(requires: Vec<BarrierId>) -> PendingSend {
    PendingSend {
        context: EffectContext {
            domain: DomainId([2; 16]),
            replica_incarnation: GENERATION,
            boot_id: BOOT,
            configuration: epoch(),
            ballot: any_ballot(),
            required_journal_seq: any_seq(),
        },
        requires,
        to: TO,
        frame: Vec::new(),
    }
}

/// The most sends an arbitrary outbox holds, orders 0 and 1.
const HELD: u64 = 2;

/// Hold a send at `order`, filed where [`Outbox::filing`] says.
fn hold(outbox: &mut Outbox, order: u64, requires: Vec<BarrierId>) {
    let send = any_send(requires);
    let filed = outbox.filing(&send);
    outbox.file(order, filed);
    outbox.held.insert(order, Held { send, filed });
}

/// Any outbox [`sound`] admits that holds `held` sends, orders 0 and on:
/// any set of durable barriers, any failed ones, any cut and last ballot.
/// Also, how many of the sends were held across a release: any number, from
/// none to all of them.
fn any_outbox<const N: usize>(held: u64, requires: [[u64; N]; 2]) -> (Outbox, u64) {
    let mut outbox = Outbox::new(BOOT);
    let bits: u64 = kani::any();
    outbox.durable.floors[0] = bits & 0b1110;
    outbox.durable_through = any_seq();
    let mut i = 1;
    while i <= SEQUENCES {
        if kani::any() {
            outbox.failed.insert(barrier(i), any_error());
        }
        i += 1;
    }
    if kani::any() {
        outbox.ballot = Some(any_ballot());
    }
    outbox.newly_failed = kani::any();
    let checked: u64 = kani::any();
    kani::assume(checked <= held);
    // Room for a send more, at an address the solver knows.
    outbox.fresh = Vec::with_capacity(4);
    if held > 0 {
        hold(&mut outbox, 0, Vec::from(requires[0].map(barrier)));
        outbox.held_to = vec![(TO, held as usize)];
        if checked == 0 {
            outbox.fresh.push(0);
        }
    }
    if held > 1 {
        hold(&mut outbox, 1, Vec::from(requires[1].map(barrier)));
        if checked <= 1 {
            outbox.fresh.push(1);
        }
    }
    outbox.next = held;
    kani::assume(sound(&outbox, checked));
    (outbox, checked)
}

/// What every operation keeps, of an outbox whose sends below `checked`
/// were held across a release: each held send is filed where its filing
/// says and nowhere else, one held across a release is refused by nothing
/// that release saw, and the next release checks any other, in the order
/// they were published.
fn sound(outbox: &Outbox, checked: u64) -> bool {
    let mut index = 0;
    while index < outbox.fresh.len() {
        let follows = index == 0 || outbox.fresh[index - 1] < outbox.fresh[index];
        if !follows || outbox.fresh[index] >= outbox.next {
            return false;
        }
        index += 1;
    }
    let mut filed = 0;
    let mut order = 0;
    while order <= HELD {
        if let Some(held) = outbox.held.get(&order) {
            filed += 1;
            let there = match held.filed {
                Filed::Barrier(barrier) => outbox.on_barrier.contains(&(barrier, order)),
                Filed::Cut(seq) => outbox.on_cut.contains(&(seq, order)),
                Filed::Ready => outbox.ready.contains(&order),
            };
            if held.filed != outbox.filing(&held.send) || !there {
                return false;
            }
            if order < checked {
                let Some(ballot) = &outbox.ballot else {
                    return false;
                };
                match outbox.refusal(&held.send, ballot) {
                    None => {}
                    Some(ReleaseError::BarrierFailed(_)) if outbox.newly_failed => {}
                    Some(_) => return false,
                }
            } else if !outbox.fresh.contains(&order) {
                return false;
            }
            if order >= outbox.next {
                return false;
            }
        }
        order += 1;
    }
    outbox.held.len() == filed
        && outbox.on_barrier.len() + outbox.on_cut.len() + outbox.ready.len() == filed
        && outbox.held_to(&TO) == filed
}

/// In place of the allocator's `grow`: no harness fills a vector past
/// its first four, and the solver takes a move of an unknown length as a
/// whole array.
fn no_growth(
    _: &Global,
    _: NonNull<u8>,
    _: Layout,
    _: Layout,
) -> Result<NonNull<[u8]>, AllocError> {
    panic!("a vector grew past the harness's bound")
}

/// `Vec::swap_remove` for the one destination a harness has: the
/// general one moves memory, which the solver takes as a whole array.
fn remove_only<T, A: Allocator>(vec: &mut Vec<T, A>, index: usize) -> T {
    assert!(index == 0 && vec.len() == 1, "more than one destination");
    match vec.pop() {
        Some(value) => value,
        None => unreachable!(),
    }
}

/// One operation on any sound outbox.
macro_rules! operation {
    ($(#[$attr:meta])* $name:ident, $any:expr, |$outbox:ident, $checked:ident| $body:block) => {
        #[kani::proof]
        #[kani::unwind(4)]
        #[kani::stub(<BootId as Equality>::eq, boot_eq)]
        #[kani::stub(<BootId as core::cmp::Ord>::cmp, boot_cmp)]
        #[kani::stub(<ReplicaId as Equality>::eq, replica_eq)]
        #[kani::stub(<ReplicaId as core::cmp::Ord>::cmp, replica_cmp)]
        #[kani::stub(<Global as Allocator>::grow, no_growth)]
        #[kani::stub(Vec::swap_remove, remove_only)]
        #[kani::stub(Durable::contains, set_contains)]
        #[kani::stub(Durable::insert, set_insert)]
        #[kani::stub(Durable::settled, set_settled)]
        $(#[$attr])*
        fn $name() {
            let (mut $outbox, $checked) = $any;
            $body;
            core::mem::forget($outbox);
        }
    };
}

/// In place of [`effect`], where a harness looks at the orders released: an
/// effect of any kind. `an_effect_is_its_send` checks what it stands for.
fn no_effect(send: PendingSend) -> Effect {
    core::mem::forget(send);
    Effect::RequestEntropy { request: 0 }
}

/// The effect of a send holds its four parts. The Verus proof trusts that,
/// and shows that a release returns the effects of what is due.
#[kani::proof]
#[kani::unwind(17)]
fn an_effect_is_its_send() {
    let requires = [any_barrier(), any_barrier()];
    let frame: [u8; 2] = kani::any();
    let mut send = any_send(Vec::from(requires.map(barrier)));
    send.frame = Vec::from(frame);
    let context = send.context;
    let made = effect(send);
    let Effect::SendWhenDurable {
        context: its_context,
        requires: its_requires,
        to: its_to,
        frame: its_frame,
    } = &made
    else {
        panic!("a send becomes another effect");
    };
    assert!(*its_context == context && *its_to == TO);
    assert!(its_requires.len() == 2 && its_frame.len() == 2);
    assert!(its_requires[0] == barrier(requires[0]) && its_requires[1] == barrier(requires[1]));
    assert!(its_frame[0] == frame[0] && its_frame[1] == frame[1]);
    core::mem::forget(made);
}

operation! {
    /// What a release finds due and what it refuses are what the walk
    /// does (`release`'s own debug assertion), and every order due is held.
    /// The two sends may require the same barrier or not.
    #[kani::stub(effect, no_effect)]
    a_release_of_two_is_the_walks, any_outbox(2, [[any_barrier()], [any_barrier()]]), |outbox, _checked| {
        core::mem::forget(outbox.release(&any_ballot()));
        assert!(sound(&outbox, 2));
    }
}

operation! {
    /// The same for a send that requires two barriers.
    #[kani::stub(effect, no_effect)]
    a_release_of_two_barriers_is_the_walks, any_outbox(1, [[any_barrier(), any_barrier()], [1, 1]]), |outbox, _checked| {
        core::mem::forget(outbox.release(&any_ballot()));
        assert!(sound(&outbox, 1));
    }
}

operation! {
    /// A release loses no send and repeats none: each is released, dropped
    /// or still held.
    a_release_takes_what_is_due, any_outbox(1, [[1], [1]]), |outbox, _checked| {
        let held = outbox.held.len();
        let released = outbox.release(&any_ballot());
        assert!(released.len() + outbox.held.len() + outbox.dropped.len() == held);
        core::mem::forget(released);
    }
}

operation! {
    /// A completion files again every send it moves, and no other: the two
    /// may wait on the same barrier or each on its own.
    a_completion_moves_every_send_of_its_barrier, any_outbox(2, [[any_barrier()], [any_barrier()]]), |outbox, checked| {
        any_completion(&mut outbox, any_seq());
        assert!(sound(&outbox, checked));
    }
}

operation! {
    /// The same for a send that requires two barriers.
    a_completion_moves_a_send_to_its_other_barrier, any_outbox(1, [[any_barrier(), any_barrier()], [1, 1]]), |outbox, checked| {
        any_completion(&mut outbox, any_seq());
        assert!(sound(&outbox, checked));
    }
}

operation! {
    /// The same for sends that require no barrier and wait on the cut.
    a_completion_moves_every_send_the_cut_reached, any_outbox(2, [[], []]), |outbox, checked| {
        any_completion(&mut outbox, any_seq());
        assert!(sound(&outbox, checked));
    }
}

operation! {
    /// A published send is filed, and the next release checks it last.
    a_published_send_is_filed, any_outbox(1, [[any_barrier()], [1]]), |outbox, checked| {
        outbox.publish(any_send(vec![barrier(any_barrier()), barrier(any_barrier())]));
        assert!(sound(&outbox, checked));
    }
}

operation! {
    /// An empty outbox is one the others start from.
    a_new_outbox_is_sound, (Outbox::new(BOOT), 0), |outbox, checked| {
        assert!(sound(&outbox, checked));
    }
}

/// `BarrierAllocator::allocate`'s `expect`: a sequence below the end of the
/// allocator's half has a next one. The `assert!` before it stays: it
/// stops a node that has used up its sequences, which no harness can call
/// unreachable.
#[kani::proof]
fn a_sequence_below_the_end_has_a_next() {
    let mut barriers = BarrierAllocator {
        node_generation: GENERATION,
        boot_id: BOOT,
        next: kani::any(),
        end: kani::any(),
    };
    let next = barriers.next;
    kani::assume(next < barriers.end);
    assert!(barriers.allocate().sequence == next);
    assert!(barriers.next > next);
}
