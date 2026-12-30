//! What becomes of a submission: one that arrives first, again, or under
//! other facts, and a payload sent for a command that is known already
//! (design Sections 4.3, 4.5 and 4.9; task-c02, task-d09, task-d14,
//! task-d22, task-d121). The leader and the followers decide it alike.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use coord_types::identity::Digest32;
use coord_types::{CommandId, RetryKey};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::commands::{CommandTable, InitError, Initialized, RelayRoom, is_nothing};
use crate::phase::Phase;
use crate::rows::PayloadRecordV1;
use crate::summary::DurableLedger;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

} // verus!
// ---- A submission ----
/// What a submission is to a replica, by what it holds of the command and of
/// the retry key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Presented {
    /// The key is bound to nothing and the command isn't retired: it is to be
    /// initialized. [`enter`] finds a record that is here without its payload,
    /// as a restart can leave one.
    First,
    /// The command was decided as nothing (task-d121, #325). It is refused
    /// so, which its collector takes as definite.
    DecidedNothing,
    /// The command is held as nothing below COMMIT. It is neither refused
    /// nor admitted: a later ballot can still recover the payload and commit
    /// the command.
    OverNothing,
    /// The retry key is bound to another command. First presentation wins.
    OtherCommand {
        /// That command.
        bound: CommandId,
        /// Its payload row, which binds the key, is durable: only then is
        /// the caller told (task-d22). A crash can still undo the binding
        /// before that, and it is no answer about the key.
        durable: bool,
    },
    /// The same submission again. It is answered with what this replica
    /// already said of it, which its submitter may never have received.
    Again,
    /// The command was taken under other facts: another admission, or another
    /// acknowledged floor.
    OtherFacts {
        /// Their digest.
        accepted: Digest32,
    },
    /// Nothing here can vouch for the facts: the command was executed and
    /// retired, or its key is bound and its payload is not held.
    Gone,
}

/// What the submission of `command` with the retry key `key`, under `facts`,
/// is to this replica. `served` are the commands whose payload rows are
/// durable.
///
/// The same identity again is a duplicate only under the facts it was taken
/// under. The key's binding is asked before the table: a command retired is
/// forgotten with its binding (task-d26), or is inside the window with its key
/// left unbound, by a restart that found two executed presentations under it
/// (task-d33). The table then holds no record of it, and initialized, it would
/// be new.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        btree_map_inv(bindings),
        btree_set_inv(served),
    ensures
        r == presented(
            table@,
            Attested { payloads: payloads@, bindings: bindings@, served: served@ },
            *key,
            command,
            *facts,
        ),
))]
pub(crate) fn present(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &BTreeMap<RetryKey, CommandId>,
    served: &BTreeSet<CommandId>,
    key: &RetryKey,
    command: CommandId,
    facts: &Digest32,
) -> Presented {
    if table.decided_nothing(&command) {
        return Presented::DecidedNothing;
    }
    if table.undecided_nothing(&command) {
        return Presented::OverNothing;
    }
    match bindings.get(key) {
        Some(bound) if *bound != command => Presented::OtherCommand {
            bound: *bound,
            durable: served.contains(bound),
        },
        Some(_) => match payloads.get(&command) {
            Some(payload) => {
                let accepted = payload.admission_digest();
                if accepted == *facts {
                    Presented::Again
                } else {
                    Presented::OtherFacts { accepted }
                }
            }
            None => Presented::Gone,
        },
        None if table.retired(&command) => Presented::Gone,
        None => Presented::First,
    }
}

/// What came of initializing a command that was presented first.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Entered {
    /// It is initialized, with its payload and its key's binding.
    Took(Initialized),
    /// The table has no room for it.
    Full,
    /// It is initialized already, under these facts: its key was not bound,
    /// as by the rows of an earlier boot that had no payload row. The key is
    /// bound now.
    Again,
    /// It is initialized already, under other facts.
    OtherFacts {
        /// Their digest.
        accepted: Digest32,
    },
}

/// A command to initialize.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug)]
pub(crate) struct Submitted {
    pub(crate) command: CommandId,
    pub(crate) payload: PayloadRecordV1,
    /// The digest of the facts the payload was submitted under.
    pub(crate) facts: Digest32,
    /// How far it may fill the table.
    pub(crate) room: RelayRoom,
}

/// Take what is `submitted`, which was presented first: the admission binding,
/// the conservative dependencies, the path evidence and the publication in the
/// conflict index are one transition of the table.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        old(table)@.has_room(),
        !old(table)@.history.contains(submitted.command),
        btree_map_inv(old(payloads)),
        btree_map_inv(old(bindings)),
        old(ledger).inv(),
        distinct(keys@),
        submitted.facts == facts_of(submitted.payload),
    ensures
        final(table).inv(),
        btree_map_inv(final(payloads)),
        btree_map_inv(final(bindings)),
        final(ledger).inv(),
        entering(
            Kept { table: old(table)@, payloads: old(payloads)@, bindings: old(bindings)@ },
            Kept { table: final(table)@, payloads: final(payloads)@, bindings: final(bindings)@ },
            submitted, keys@, r,
        ),
        final(ledger)@ == if r is Again && !old(payloads)@.contains_key(submitted.command) {
            Ledger {
                bare: old(ledger)@.bare.insert(submitted.command, submitted.payload.retry_key),
                ..old(ledger)@
            }
        } else {
            old(ledger)@
        },
))]
pub(crate) fn enter(
    table: &mut CommandTable,
    payloads: &mut BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &mut BTreeMap<RetryKey, CommandId>,
    ledger: &mut DurableLedger,
    submitted: Submitted,
    keys: Vec<Vec<u8>>,
) -> Entered {
    let Submitted {
        command,
        payload,
        facts,
        room,
    } = submitted;
    let initialized = match room {
        RelayRoom::Admission => table.initialize(command, facts, keys),
        RelayRoom::Reserve => table.initialize_in_reserve(command, facts, keys),
        RelayRoom::Unbounded => table.initialize_beyond_capacity(command, facts, keys),
    };
    match initialized {
        Ok(made) => {
            bind(payloads, bindings, command, payload);
            Entered::Took(made)
        }
        Err(InitError::Backpressure) => Entered::Full,
        Err(InitError::AlreadyInitialized) => {
            bindings.insert(payload.retry_key, command);
            if !payloads.contains_key(&command) {
                ledger.bound_bare(command, payload.retry_key);
            }
            Entered::Again
        }
        Err(InitError::PayloadConflict) => {
            let accepted = match table.record(&command) {
                Some(record) => record.payload,
                None => None,
            };
            Entered::OtherFacts {
                accepted: accepted.expect("initialized under other facts"),
            }
        }
    }
}

/// Hold `payload` as the one `command` was taken with, and bind its retry key.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        btree_map_inv(old(payloads)),
        btree_map_inv(old(bindings)),
    ensures
        btree_map_inv(final(payloads)),
        btree_map_inv(final(bindings)),
        final(payloads)@ == old(payloads)@.insert(command, payload),
        final(bindings)@ == old(bindings)@.insert(payload.retry_key, command),
))]
pub(crate) fn bind(
    payloads: &mut BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &mut BTreeMap<RetryKey, CommandId>,
    command: CommandId,
    payload: PayloadRecordV1,
) {
    bindings.insert(payload.retry_key, command);
    payloads.insert(command, payload);
}

/// Take what came with the leader's proposal of its command (task-d102): the
/// command was never pre-accepted here, so it is evidence of no path. The
/// payload is handed back if there is no room for it.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        old(table)@.has_room(),
        old(table)@.phase_of(submitted.command) != Some(Phase::Executed),
        !old(table)@.initialized(submitted.command),
        btree_map_inv(old(payloads)),
        btree_map_inv(old(bindings)),
        distinct(keys@),
        submitted.facts == facts_of(submitted.payload),
    ensures
        final(table).inv(),
        btree_map_inv(final(payloads)),
        btree_map_inv(final(bindings)),
        relaying(
            Kept { table: old(table)@, payloads: old(payloads)@, bindings: old(bindings)@ },
            Kept { table: final(table)@, payloads: final(payloads)@, bindings: final(bindings)@ },
            submitted, keys@, r is None,
        ),
        r is None || r == Some(submitted.payload),
))]
pub(crate) fn enter_relayed(
    table: &mut CommandTable,
    payloads: &mut BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &mut BTreeMap<RetryKey, CommandId>,
    submitted: Submitted,
    keys: Vec<Vec<u8>>,
) -> Option<PayloadRecordV1> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost named = keys@;
        let ghost taken = submitted;
    }
    let Submitted {
        command,
        payload,
        facts,
        room,
    } = submitted;
    let _made = match table.initialize_relayed(command, facts, keys, room) {
        Ok(made) => made,
        Err(_) => return Some(payload),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost between = table@;
    }
    let _done = table.demote(&command);
    bind(payloads, bindings, command, payload);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(relayed_through(
            old(table)@, between, table@, taken, named, _made,
        ));
    }
    None
}

// ---- A payload sent for a command ----
/// What this replica waits for a payload of one command for.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Sought {
    /// The facts a selection names for it.
    pub(crate) named: Option<Digest32>,
    /// The facts that the proposal held for it names.
    pub(crate) proposed: Option<Digest32>,
    /// The proposal held for it, or the Sync being installed, carries it as
    /// nothing, and no later selection of this replica's needs its payload.
    pub(crate) as_nothing: bool,
    /// The Sync whose marker is being written releases it.
    pub(crate) releasing: bool,
    /// Something orders it here: a proposal held or adopted, a Sync, or this
    /// replica's campaign.
    pub(crate) ordered: bool,
}

/// What becomes of a payload sent for a command.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transferred {
    /// It isn't taken.
    Unwanted,
    /// It is a submission like another. Where something orders the command
    /// here, its retry key is freed first of the presentation that this
    /// replica took under it: first presentation wins at the leader, not here
    /// (task-d33).
    Submits {
        /// The key is bound to another command, and is to be freed.
        frees: bool,
    },
    /// The command is initialized under these facts and lacks its payload.
    Binds,
    /// The command is held below COMMIT under other facts, or as nothing, and
    /// a proposal or a selection names these: they replace what is held.
    Rebinds,
}

/// What becomes of a payload of `command`, whose identity it was found to
/// have, under `facts` and with the retry key `key`.
///
/// A selection names the facts the command was accepted under: a payload
/// under others is not the command a quorum decided (task-d14). One that the
/// Sync being written releases is not taken meanwhile, for its rows would land
/// after the batch that deletes them (task-d24 review). No payload is taken
/// under a nothing (task-d121), but over one that facts are sought for.
///
/// A payload under other facts than the record's is never held beside it: the
/// record would be executed as a presentation that nobody accepted (task-d139).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        table.inv(),
        btree_map_inv(payloads),
        btree_map_inv(bindings),
    ensures
        r == transferred(table@, payloads@, bindings@, *key, command, *facts, sought),
))]
pub(crate) fn transfer(
    table: &CommandTable,
    payloads: &BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &BTreeMap<RetryKey, CommandId>,
    key: &RetryKey,
    command: CommandId,
    facts: &Digest32,
    sought: Sought,
) -> Transferred {
    let named = match &sought.named {
        Some(named) => {
            if *named != *facts {
                return Transferred::Unwanted;
            }
            true
        }
        None => false,
    };
    if sought.releasing {
        return Transferred::Unwanted;
    }
    let record = match table.record(&command) {
        Some(record) if record.payload.is_some() => record,
        _ => {
            if sought.as_nothing || payloads.contains_key(&command) {
                return Transferred::Unwanted;
            }
            let frees = match bindings.get(key) {
                Some(bound) => sought.ordered && *bound != command,
                None => false,
            };
            return Transferred::Submits { frees };
        }
    };
    let held = record.payload.as_ref().expect("initialized");
    if sought.as_nothing && !is_nothing(held) {
        return Transferred::Unwanted;
    }
    if *held == *facts {
        return if sought.as_nothing || payloads.contains_key(&command) {
            Transferred::Unwanted
        } else {
            Transferred::Binds
        };
    }
    let proposed = match &sought.proposed {
        Some(proposed) => *proposed == *facts,
        None => false,
    };
    if (named || proposed) && record.phase < Phase::Commit {
        Transferred::Rebinds
    } else {
        Transferred::Unwanted
    }
}

/// Bind `payload` in place of what `command` was taken with (task-d09): the
/// payload row held is no longer one of its facts. Whether it was rebound: a
/// decided command never is.
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    requires
        old(table).inv(),
        btree_map_inv(old(payloads)),
        btree_map_inv(old(bindings)),
        btree_set_inv(old(served)),
        *facts == facts_of(payload),
    ensures
        final(table).inv(),
        btree_map_inv(final(payloads)),
        btree_map_inv(final(bindings)),
        btree_set_inv(final(served)),
        rebinding_to(
            Kept { table: old(table)@, payloads: old(payloads)@, bindings: old(bindings)@ },
            Kept { table: final(table)@, payloads: final(payloads)@, bindings: final(bindings)@ },
            command, payload, r,
        ),
        final(served)@ == if r { old(served)@.remove(command) } else { old(served)@ },
))]
pub(crate) fn rebind(
    table: &mut CommandTable,
    payloads: &mut BTreeMap<CommandId, PayloadRecordV1>,
    bindings: &mut BTreeMap<RetryKey, CommandId>,
    served: &mut BTreeSet<CommandId>,
    command: CommandId,
    payload: PayloadRecordV1,
    facts: &Digest32,
) -> bool {
    if !table.rebind(&command, *facts) {
        return false;
    }
    bind(payloads, bindings, command, payload);
    served.remove(&command);
    true
}
