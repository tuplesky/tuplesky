//! What a follower's adoptions come to over a ballot: what it commits up to
//! the leader's frontier, the leader committed, after the same dependencies
//! and by the same facts (task-d139; design Sections 4.7 and 4.8).
use coord_types::identity::Digest32;

use super::*;
use crate::catch_up::proof::installs;
use crate::commands::proof::{expecting, followed_all, retiring};
use crate::commands::{CommandRecord, InitError};
use crate::leader::Proposal;
use crate::leader::proposals::proof::{Led, Move, Proposed, is_reign, lemma_reign};

verus! {

broadcast use {
    machine_laws,
    crate::commands::proof::lemma_agrees,
    crate::phase::proof::phase::comparisons,
};

/// `c` is decided here, or accepted after `deps` by the facts `admission`.
pub open spec fn is_taken_as(
    table: Table,
    c: CommandId,
    deps: Seq<CommandId>,
    admission: Digest32,
) -> bool {
    table.has_reached(c, Phase::Commit) || {
        &&& table.records.contains_key(c)
        &&& table.records[c].phase == Phase::Accept
        &&& table.records[c].deps@.to_set() == deps.to_set()
        &&& table.records[c].payload == Some(admission)
    }
}

/// `step` could take an accepted `c` to other dependencies than `deps`, to
/// other facts, or from ACCEPT back.
pub open spec fn unsettles(step: Step, c: CommandId, deps: Seq<CommandId>) -> bool {
    match step {
        Step::Release { c: d } => d == c,
        Step::Rebind { c: d, .. } => d == c,
        Step::Demote { c: d, .. } => d == c,
        Step::Accept { c: d, deps: other, .. } => d == c && other.to_set() != deps.to_set(),
        Step::Adopt { c: d, deps: other, .. } => d == c && other.to_set() != deps.to_set(),
        _ => false,
    }
}

proof fn lemma_step_leaves(
    before: Table,
    step: Step,
    after: Table,
    c: CommandId,
    deps: Seq<CommandId>,
    admission: Digest32,
)
    requires
        before.is_sound(),
        after.is_sound(),
        steps(before, step, after),
        !unsettles(step, c, deps),
        is_taken_as(before, c, deps, admission),
    ensures
        is_taken_as(after, c, deps, admission),
{
    lemma_step_keeps(before, step, after);
    if before.has_reached(c, Phase::Commit) {
        assert(before.executed(c) || before.committed(c));
        assert(after.executed(c) || after.committed(c));
    } else {
        match step {
            Step::Expect { c: d, .. } => {
                let kept = choose|kept: Table| #[trigger]
                    retiring(before, kept) && !kept.history.contains(d) && expecting(
                        kept,
                        after,
                        d,
                    );
                assert(kept.phase_of(c) == before.phase_of(c));
            },
            Step::Initialize { c: d, payload, keys, logged, result, .. } => {
                match result {
                    Ok(made) => {
                        let kept = choose|kept: Table| #[trigger]
                            retiring(before, kept) && followed_all(
                                kept,
                                after,
                                d,
                                payload,
                                keys,
                                logged,
                                made,
                            );
                        assert(kept.phase_of(c) == before.phase_of(c));
                    },
                    Err(InitError::Backpressure) => {
                        assert(after.phase_of(c) == before.phase_of(c));
                    },
                    Err(_) => {},
                }
            },
            Step::Retire => {
                assert(after.phase_of(c) == before.phase_of(c));
            },
            _ => {},
        }
    }
}

/// A follower in a ballot: what it adopted of the leader's proposals, and its
/// command table. `taken` is no state of its own: it is the proposal that each
/// command was last adopted from.
pub ghost struct Following {
    pub adopted: Adopted,
    pub table: Table,
    pub taken: Map<CommandId, FastAck>,
}

/// What a follower does with its adoptions.
pub ghost enum Turn {
    /// A held proposal is adopted, in the batch `barrier`.
    Adopts { p: FastAck, key: Seq<u8>, result: Taken, barrier: BarrierId },
    /// The batch `barrier` is durable.
    Written { c: CommandId, barrier: BarrierId },
    /// The leader's frontier came.
    Commits { through: u64 },
    Forgets { c: CommandId },
    Sweeps,
    /// Catch-up installs `c`, as a peer executed it.
    Installs { c: CommandId, digest: Digest32, decided: CommandRecord, keys: Seq<Vec<u8>> },
    /// Anything else that the table does.
    Steps(Step),
}

/// The proposal `p` comes from where proposals may come from.
pub(crate) open spec fn turns(
    before: Following,
    by: Turn,
    after: Following,
    comes: spec_fn(FastAck) -> bool,
) -> bool {
    match by {
        Turn::Adopts { p, key, result, barrier } => {
            &&& comes(p)
            &&& p.seqnum is Some
            &&& result is Yes
            &&& adopts_it(before.table, after.table, p, key, result)
            &&& after.adopted == before.adopted.take(
                p.command,
                Adoption { seqnum: p.seqnum, waits: Some(barrier) },
            )
            &&& after.taken == before.taken.insert(p.command, p)
        },
        Turn::Written { c, barrier } => after == (Following {
            adopted: before.adopted.written(c, barrier),
            ..before
        }),
        Turn::Commits { through } => {
            &&& commits_due(before.adopted, through, before.table, after.table)
            &&& after.adopted.held == before.adopted.held
            &&& after.adopted.offers(after.table)
            &&& after.taken == before.taken
        },
        Turn::Forgets { c } => after == (Following { adopted: before.adopted.forget(c), ..before }),
        Turn::Sweeps => after == (Following {
            adopted: before.adopted.sweep(before.table),
            ..before
        }),
        Turn::Installs { c, digest, decided, keys } => {
            &&& after == (Following { table: after.table, ..before })
            &&& installs(before.table, after.table, c, digest, decided, keys)
        },
        Turn::Steps(step) => {
            &&& after == (Following { table: after.table, ..before })
            &&& steps(before.table, step, after.table)
            &&& forall|c: CommandId| #[trigger]
                before.is_owed(c) ==> !unsettles(step, c, before.taken[c].deps@)
        },
    }
}

impl Following {
    /// `c` was adopted under a number of this ballot, and isn't decided here.
    pub open spec fn is_owed(self, c: CommandId) -> bool {
        &&& self.adopted.held.contains_key(c)
        &&& self.adopted.held[c].seqnum is Some
        &&& !self.table.has_reached(c, Phase::Commit)
    }

    /// Each adoption with a number is of the proposal it was taken from, and
    /// the command stands as that proposed. What may be committed is offered.
    pub open spec fn holds(self, comes: spec_fn(FastAck) -> bool) -> bool {
        &&& self.adopted.offers(self.table)
        &&& forall|c: CommandId| #[trigger]
            self.adopted.held.contains_key(c) && self.adopted.held[c].seqnum is Some ==> {
                &&& self.taken.contains_key(c)
                &&& self.taken[c].command == c
                &&& self.taken[c].seqnum == self.adopted.held[c].seqnum
                &&& comes(self.taken[c])
                &&& is_taken_as(self.table, c, self.taken[c].deps@, self.taken[c].admission)
            }
    }
}

pub(crate) open spec fn turned_at(
    run: Seq<Following>,
    by: Seq<Turn>,
    i: int,
    comes: spec_fn(FastAck) -> bool,
) -> bool {
    turns(run[i], by[i], run[i + 1], comes)
}

/// The states of a follower from the start of a ballot, where it has adopted
/// nothing or what a restart restored, which has no number.
pub(crate) open spec fn is_following(
    run: Seq<Following>,
    by: Seq<Turn>,
    comes: spec_fn(FastAck) -> bool,
) -> bool {
    &&& run.len() == by.len() + 1
    &&& forall|c: CommandId| #[trigger]
        run[0].adopted.held.contains_key(c) ==> run[0].adopted.held[c].seqnum is None
    &&& forall|i: int| 0 <= i < run.len() ==> (#[trigger] run[i]).table.is_sound()
    &&& forall|i: int| 0 <= i < by.len() ==> #[trigger] turned_at(run, by, i, comes)
}

/// Commits move nothing but the phases of what they commit.
proof fn lemma_commits_all(before: Table, after: Table, gone: Seq<CommandId>, c: CommandId)
    requires
        commits_all(before, after, gone),
    ensures
        before.has_reached(c, Phase::Commit) ==> after.has_reached(c, Phase::Commit),
        after.phase_of(c) == before.phase_of(c) || {
            &&& gone.contains(c)
            &&& before.phase_of(c) == Some(Phase::Accept)
            &&& after.phase_of(c) == Some(Phase::Commit)
        },
        after.records.contains_key(c) <==> before.records.contains_key(c),
        after.records.contains_key(c) ==> after.records[c].deps == before.records[c].deps
            && after.records[c].payload == before.records[c].payload,
    decreases gone.len(),
{
    if gone.len() > 0 {
        let less = gone.drop_last();
        let between = choose|between: Table| #[trigger]
            commits_one(between, after, gone.last()) && commits_all(before, between, less);
        lemma_commits_all(before, between, less, c);
        if less.contains(c) {
            let i = choose|i: int| 0 <= i < less.len() && less[i] == c;
            assert(gone[i] == c);
        }
        assert(gone[gone.len() - 1] == gone.last());
    }
}

proof fn lemma_turn(before: Following, by: Turn, after: Following, comes: spec_fn(FastAck) -> bool)
    requires
        before.holds(comes),
        before.table.is_sound(),
        after.table.is_sound(),
        turns(before, by, after, comes),
    ensures
        after.holds(comes),
{
    match by {
        Turn::Adopts { p, .. } => lemma_adopts(before, by, after, comes),
        Turn::Commits { through } => {
            let gone = choose|gone: Seq<CommandId>| #[trigger]
                commits_all(before.table, after.table, gone) && forall|i: int|
                    0 <= i < gone.len() ==> before.adopted.is_due(#[trigger] gone[i], through);
            assert forall|c: CommandId| #[trigger]
                after.adopted.held.contains_key(c)
                    && after.adopted.held[c].seqnum is Some implies is_taken_as(
                after.table,
                c,
                after.taken[c].deps@,
                after.taken[c].admission,
            ) by {
                lemma_commits_all(before.table, after.table, gone, c);
            }
        },
        Turn::Installs { c: installed, .. } => {
            assert forall|c: CommandId| #[trigger]
                after.adopted.held.contains_key(c)
                    && after.adopted.held[c].seqnum is Some implies is_taken_as(
                after.table,
                c,
                after.taken[c].deps@,
                after.taken[c].admission,
            ) by {
                if c != installed {
                    assert(after.table.phase_of(c) == before.table.phase_of(c));
                }
            }
            assert(after.adopted.offers(after.table)) by {
                assert forall|c: CommandId| #[trigger]
                    after.adopted.held.contains_key(c) && !after.table.has_reached(
                        c,
                        Phase::Commit,
                    ) implies !before.table.has_reached(c, Phase::Commit) by {
                    if c != installed {
                        assert(after.table.phase_of(c) == before.table.phase_of(c));
                    }
                }
            }
        },
        Turn::Steps(step) => {
            assert forall|c: CommandId| #[trigger]
                after.adopted.held.contains_key(c)
                    && after.adopted.held[c].seqnum is Some implies is_taken_as(
                after.table,
                c,
                after.taken[c].deps@,
                after.taken[c].admission,
            ) by {
                if before.is_owed(c) {
                    lemma_step_leaves(
                        before.table,
                        step,
                        after.table,
                        c,
                        before.taken[c].deps@,
                        before.taken[c].admission,
                    );
                } else {
                    lemma_stays_decided(before.table, step, after.table, c);
                }
            }
            assert(after.adopted.offers(after.table)) by {
                assert forall|c: CommandId| #[trigger]
                    after.adopted.held.contains_key(c) && !after.table.has_reached(
                        c,
                        Phase::Commit,
                    ) implies !before.table.has_reached(c, Phase::Commit) by {
                    if before.table.has_reached(c, Phase::Commit) {
                        lemma_stays_decided(before.table, step, after.table, c);
                    }
                }
            }
        },
        _ => {},
    }
}

proof fn lemma_stays_decided(before: Table, step: Step, after: Table, c: CommandId)
    requires
        before.is_sound(),
        after.is_sound(),
        steps(before, step, after),
        before.has_reached(c, Phase::Commit),
    ensures
        after.has_reached(c, Phase::Commit),
{
    lemma_step_keeps(before, step, after);
    assert(before.executed(c) || before.committed(c));
    assert(after.executed(c) || after.committed(c));
}

proof fn lemma_adopts(
    before: Following,
    by: Turn,
    after: Following,
    comes: spec_fn(FastAck) -> bool,
)
    requires
        by is Adopts,
        before.holds(comes),
        before.table.is_sound(),
        after.table.is_sound(),
        turns(before, by, after, comes),
    ensures
        after.holds(comes),
{
}

proof fn lemma_following(
    run: Seq<Following>,
    by: Seq<Turn>,
    comes: spec_fn(FastAck) -> bool,
    i: int,
)
    requires
        is_following(run, by, comes),
        0 <= i < run.len(),
    ensures
        run[i].holds(comes),
    decreases i,
{
    if i > 0 {
        lemma_following(run, by, comes, i - 1);
        assert(turned_at(run, by, i - 1, comes));
        lemma_turn(run[i - 1], by[i - 1], run[i], comes);
    }
}

/// `p` is the message that proposes `proposal`.
pub open spec fn proposes(p: FastAck, proposal: Proposal) -> bool {
    &&& p.command == proposal.command
    &&& p.seqnum == Some(proposal.seqnum)
    &&& p.deps@.to_set() == proposal.deps@.to_set()
    &&& p.admission == proposal.admission
}

/// The leader made the proposal `p` at some time of its reign.
pub open spec fn is_proposed_in(reign: Seq<Led>, p: FastAck) -> bool {
    exists|i: int| #[trigger] made_at(reign, i, p)
}

pub open spec fn made_at(reign: Seq<Led>, i: int, p: FastAck) -> bool {
    &&& 0 <= i < reign.len()
    &&& reign[i].proposed.held.contains_key(p.command)
    &&& proposes(p, reign[i].proposed.held[p.command])
}

/// What the leader proposed under a number that its frontier covers was
/// decided there when it gave the frontier, whichever came here first.
proof fn lemma_covered(reign: Seq<Led>, moves: Seq<Move>, j: int, through: u64, p: FastAck)
    requires
        is_reign(reign, moves),
        0 <= j < reign.len(),
        through < reign[j].proposed.next,
        reign[j].proposed.done_below(reign[j].table, through + 1),
        is_proposed_in(reign, p),
        p.seqnum->0 <= through,
    ensures
        reign[j].table.has_reached(p.command, Phase::Commit),
{
    let i = choose|i: int| #[trigger] made_at(reign, i, p);
    if i <= j {
        lemma_reign(reign, moves, i, j);
    } else {
        lemma_reign(reign, moves, j, i);
    }
}

/// What a follower commits up to the frontier `through` that its leader gave
/// at `j`, the leader had committed. It is committed here after the
/// dependencies and by the facts that the leader proposed.
pub(crate) proof fn theorem_the_frontier_commits_what_the_leader_did(
    reign: Seq<Led>,
    moves: Seq<Move>,
    j: int,
    run: Seq<Following>,
    by: Seq<Turn>,
    k: int,
    c: CommandId,
) -> (p: FastAck)
    requires
        is_reign(reign, moves),
        is_following(run, by, |p: FastAck| is_proposed_in(reign, p)),
        0 <= k < by.len(),
        by[k] is Commits,
        0 <= j < reign.len(),
        by[k]->through < reign[j].proposed.next,
        reign[j].proposed.done_below(reign[j].table, by[k]->through + 1),
        !run[k].table.has_reached(c, Phase::Commit),
        run[k + 1].table.has_reached(c, Phase::Commit),
    ensures
        p.command == c,
        is_proposed_in(reign, p),
        reign[j].table.has_reached(c, Phase::Commit),
        run[k + 1].table.records.contains_key(c),
        run[k + 1].table.records[c].deps@.to_set() == p.deps@.to_set(),
        run[k + 1].table.records[c].payload == Some(p.admission),
{
    let comes = |p: FastAck| is_proposed_in(reign, p);
    let through = by[k]->through;
    lemma_following(run, by, comes, k);
    assert(turned_at(run, by, k, comes));
    let (before, after) = (run[k], run[k + 1]);
    let gone = choose|gone: Seq<CommandId>| #[trigger]
        commits_all(before.table, after.table, gone) && forall|i: int|
            0 <= i < gone.len() ==> before.adopted.is_due(#[trigger] gone[i], through);
    lemma_commits_all(before.table, after.table, gone, c);
    let i = choose|i: int| 0 <= i < gone.len() && gone[i] == c;
    assert(before.adopted.is_due(gone[i], through));
    let p = before.taken[c];
    lemma_covered(reign, moves, j, through, p);
    p
}

} // verus!
