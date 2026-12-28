//! The per-voter prerequisites for a shared proposal frame.
use alloc::vec::Vec;
use coord_core::effect::BarrierId;
use coord_types::ids::ReplicaId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A proposal waits on at most one barrier per voter. Add it only once.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        forall|b: BarrierId| #[trigger] final(waits)@.contains(b) <==>
            old(waits)@.contains(b) || b == barrier,
))]
fn include(waits: &mut Vec<BarrierId>, barrier: BarrierId) {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= waits.len(),
            *waits == *old(waits),
            forall|k: int| 0 <= k < i ==> waits@[k] != barrier,
        decreases waits.len() - i,
    ))]
    while i < waits.len() {
        if waits[i] == barrier {
            return;
        }
        i += 1;
    }
    waits.push(barrier);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|b: BarrierId| #[trigger] waits@.contains(b) <==>
            old(waits)@.contains(b) || b == barrier by {
            if waits@.contains(b) {
                let k = choose|k: int| 0 <= k < waits@.len() && waits@[k] == b;
                if k < old(waits)@.len() {
                    assert(old(waits)@[k] == b);
                }
            }
            if old(waits)@.contains(b) {
                let k = choose|k: int| 0 <= k < old(waits)@.len() && old(waits)@[k] == b;
                assert(waits@[k] == b);
            }
            assert(waits@[old(waits)@.len() as int] == barrier);
        }
    }
}

/// Combine a turn with the next proposal, preserving the exact union
/// for each recipient. Reject a different audience or an unexpected
/// shape without changing the turn.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        !ok ==> final(turn)@ == old(turn)@,
        ok ==> final(turn)@.len() == next@.len() == old(turn)@.len(),
        ok ==> forall|i: int| 0 <= i < next@.len() ==>
            (#[trigger] final(turn)@[i]).0 == old(turn)@[i].0 && old(turn)@[i].0 == next@[i].0,
        ok ==> forall|i: int, b: BarrierId| 0 <= i < next@.len() ==>
            (#[trigger] final(turn)@[i].1@.contains(b) <==>
                old(turn)@[i].1@.contains(b) || next@[i].1@.contains(b)),
))]
pub(super) fn combine(
    turn: &mut [(ReplicaId, Vec<BarrierId>)],
    next: &[(ReplicaId, Vec<BarrierId>)],
) -> bool {
    if turn.len() != next.len() {
        return false;
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= turn.len() == next.len(),
            turn@ == old(turn)@,
            forall|k: int| 0 <= k < i ==> (#[trigger] next@[k]).0 == turn@[k].0,
            forall|k: int| 0 <= k < i ==> (#[trigger] next@[k]).1@.len() <= 1,
        decreases next.len() - i,
    ))]
    while i < next.len() {
        if turn[i].0 != next[i].0 || next[i].1.len() > 1 {
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(turn@[i as int].0 == next@[i as int].0);
            assert(next@[i as int].1@.len() <= 1);
        }
        i += 1;
    }
    let mut j = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            j <= turn.len() == next.len() == old(turn).len(),
            forall|k: int| 0 <= k < next.len() ==> (#[trigger] next@[k]).0 == old(turn)@[k].0,
            forall|k: int| 0 <= k < next.len() ==> (#[trigger] turn@[k]).0 == old(turn)@[k].0,
            forall|k: int| 0 <= k < next.len() ==> (#[trigger] next@[k]).1@.len() <= 1,
            forall|k: int| j <= k < next.len() ==> #[trigger] turn@[k] == old(turn)@[k],
            forall|k: int, b: BarrierId| 0 <= k < j ==>
                (#[trigger] turn@[k].1@.contains(b) <==>
                    old(turn)@[k].1@.contains(b) || next@[k].1@.contains(b)),
        decreases next.len() - j,
    ))]
    while j < next.len() {
        if !next[j].1.is_empty() {
            include(&mut turn[j].1, next[j].1[0]);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(turn@[j as int].0 == old(turn)@[j as int].0);
            assert forall|b: BarrierId| #[trigger] turn@[j as int].1@.contains(b) <==>
                old(turn)@[j as int].1@.contains(b) || next@[j as int].1@.contains(b) by {
                let added = next@[j as int].1@;
                if added.contains(b) {
                    let k = choose|k: int| 0 <= k < added.len() && added[k] == b;
                    assert(k == 0);
                }
                if added.len() == 1 && added[0] == b {
                    assert(added.contains(b));
                }
            }
        }
        j += 1;
    }
    true
}
