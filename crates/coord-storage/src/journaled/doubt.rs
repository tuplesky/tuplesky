//! What became of an append whose outcome was unknown, by the durable head
//! that the journal recovered (design Section 17.16.2).
use coord_core::effect::BarrierId;
use coord_core::event::{StorageError, StorageEvent};
use coord_journal_api::head::{HeadError, Reconciled, StreamHead};
use coord_types::ids::LocalJournalSeq;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

/// A record that the append held, by the barrier that waits for it.
pub type Written = (Option<BarrierId>, LocalJournalSeq);

/// Settle the append in doubt at `head`, which held `written`, by the durable
/// head that the journal `recovered`: whether it landed, and what to tell
/// each barrier that waits for it. An error, with `head` as it was, if
/// `recovered` is neither what the append would have left nor what it found.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures match r {
        Ok((landed, events)) => settled(
            old(head)@,
            final(head)@,
            recovered,
            written@,
            landed,
            events@,
        ),
        Err(_) => final(head)@ == old(head)@ && !told_by(old(head)@, recovered),
    },
))]
pub fn settle(
    head: &mut StreamHead,
    recovered: LocalJournalSeq,
    written: &[Written],
) -> Result<(bool, Vec<StorageEvent>), HeadError> {
    let landed = match head.reconcile(recovered)? {
        Reconciled::Present(_) => true,
        Reconciled::Absent(_) => false,
    };
    let mut events = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= written@.len(),
            events@ == tell(written@.take(i as int), landed),
        decreases written@.len() - i,
    ))]
    while i < written.len() {
        let (barrier, seq) = written[i];
        if let Some(barrier_id) = barrier {
            events.push(if landed {
                StorageEvent::JournalDurable {
                    barrier_id,
                    journal_seq: seq,
                }
            } else {
                StorageEvent::Failed {
                    barrier_id,
                    error: StorageError::DefinitelyNotCommitted,
                }
            });
        }
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(written@.take(i as int).drop_last() =~= written@.take(i - 1));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(written@.take(i as int) =~= written@);
    }
    Ok((landed, events))
}
