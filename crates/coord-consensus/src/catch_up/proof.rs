//! What a replica executed since it booted and no donor has confirmed is kept
//! until one does (task-d138, task-d25).
#![allow(missing_docs)]

use vstd::prelude::*;
pub use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};

use super::*;
pub use crate::commands::proof::{
    Step, Table, adopting, committing, distinct, initializing, rebinding, same_paths, steps,
};
use crate::commands::proof::{accepting, followed_all, followed_on, is_refused, retiring};
use crate::commands::{InitError, Initialized, RelayRoom};
pub use crate::forgetting::proof::lemma_take_one;
use crate::phase::GuardViolation;
pub use crate::phase::proof::rank;

verus! {

pub broadcast group laws {
    coord_types::laws::group_bytes,
    coord_types::ids::proof::command_id::lemma_ordered,
    coord_types::ids::proof::execution_position::lemma_ordered,
    ExecutionPosition::lemma_number,
}

#[verifier::external_type_specification]
pub struct ExOwnExecution(OwnExecution);

#[verifier::external_type_specification]
pub(crate) struct ExSinceBoot(SinceBoot);

/// Its set and its map are ones the standard library made.
pub(crate) open spec fn is_whole(since: SinceBoot) -> bool {
    btree_set_inv(&since.expected) && btree_map_inv(&since.outcomes)
}

#[verifier::external_type_specification]
pub struct ExCatchUpEntry(CatchUpEntry);

#[verifier::external_type_specification]
pub struct ExDonorExecution(DonorExecution);

#[verifier::external_type_specification]
pub struct ExCatchUpDivergence(CatchUpDivergence);

#[verifier::external_type_specification]
pub(crate) struct ExPulledEntry(PulledEntry);

#[verifier::external_type_specification]
pub struct ExCatchUpPaths(CatchUpPaths);

#[verifier::external_type_specification]
pub(crate) struct ExCatchUp(CatchUp);

#[verifier::external_type_specification]
pub(crate) struct ExPageRefusal(PageRefusal);

#[verifier::external_type_specification]
pub(crate) struct ExPagePlace(PagePlace);

#[verifier::external_type_specification]
pub(crate) struct ExCut(Cut);

#[verifier::external_type_specification]
pub(crate) struct ExPageTaken(PageTaken);

#[verifier::external_type_specification]
pub(crate) struct ExChecked(Checked);

#[verifier::external_type_specification]
pub(crate) struct ExUnfit(Unfit);

#[verifier::external_type_specification]
pub(crate) struct ExJudged(Judged);

pub open spec fn least(a: u64, b: u64) -> u64 {
    if a <= b {
        a
    } else {
        b
    }
}

/// What a donor says it executed a pulled command as.
pub(crate) open spec fn executed_as(pulled: PulledEntry) -> DonorExecution {
    DonorExecution {
        donor: pulled.donor,
        ballot: pulled.ballot,
        position: pulled.entry.position,
        revision: pulled.entry.revision,
        result_digest: pulled.entry.result_digest,
    }
}

/// The commands of `page` are at the positions after `after`, one after the
/// other.
pub(crate) open spec fn follow(after: int, page: Seq<PulledEntry>) -> bool {
    forall|i: int| 0 <= i < page.len() ==> (#[trigger] page[i]).entry.position@ == after + 1 + i
}

/// What the entries of a page take, encoded.
pub(crate) open spec fn bytes_of(page: Seq<PulledEntry>) -> nat
    decreases page.len(),
{
    if page.len() == 0 {
        0
    } else {
        bytes_of(page.drop_last()) + page.last().bytes as nat
    }
}

/// Within what one page may hold, in commands and in bytes unless it is one
/// command.
pub(crate) open spec fn page_fits(page: Seq<PulledEntry>) -> bool {
    &&& page.len() <= MAX_CATCH_UP_COMMANDS
    &&& page.len() <= 1 || bytes_of(page) <= MAX_CATCH_UP_BYTES
}

pub(crate) proof fn lemma_bytes_push(page: Seq<PulledEntry>, pulled: PulledEntry)
    ensures
        bytes_of(page.push(pulled)) == bytes_of(page) + pulled.bytes as nat,
{
    assert(page.push(pulled).drop_last() =~= page);
}

proof fn lemma_bytes_first(page: Seq<PulledEntry>)
    requires
        page.len() > 0,
    ensures
        bytes_of(page) == page[0].bytes as nat + bytes_of(page.skip(1)),
    decreases page.len(),
{
    if page.len() == 1 {
        assert(page.drop_last() =~= Seq::empty());
        assert(page.skip(1) =~= Seq::empty());
    } else {
        lemma_bytes_first(page.drop_last());
        assert(page.drop_last().skip(1) =~= page.skip(1).drop_last());
    }
}

/// What is left of a page once its first command is gone fits too, and so
/// does any end of it.
proof fn lemma_fits_after(page: Seq<PulledEntry>, from: int)
    requires
        page_fits(page),
        0 <= from <= page.len(),
    ensures
        page_fits(page.skip(from)),
        bytes_of(page.skip(from)) <= bytes_of(page),
    decreases from,
{
    if from == 0 {
        assert(page.skip(0) =~= page);
    } else {
        lemma_fits_after(page, from - 1);
        lemma_bytes_first(page.skip(from - 1));
        assert(page.skip(from - 1).skip(1) =~= page.skip(from));
    }
}

/// `cut` is the longest prefix of `page` that follows `after`, one position
/// after the other, and fits a page here.
pub(crate) open spec fn cuts(after: ExecutionPosition, page: Seq<PulledEntry>, cut: Cut) -> bool {
    let taken = page.take(cut.len as int);
    &&& cut.len <= page.len()
    &&& cut.next@ == after@ + cut.len
    &&& follow(after@ as int, taken)
    &&& page_fits(taken)
    &&& cut.at_bytes == too_long(after, page, cut.len as int)
    &&& cut.len < page.len() ==> cut.next@ >= ExecutionPosition::last() || !follow(
        after@ as int,
        page.take(cut.len + 1),
    ) || !page_fits(page.take(cut.len + 1))
}

/// The next command of `page` after the first `taken` follows them, and
/// takes the page past the bytes one may hold.
pub(crate) open spec fn too_long(
    after: ExecutionPosition,
    page: Seq<PulledEntry>,
    taken: int,
) -> bool {
    &&& 0 < taken < page.len()
    &&& taken < MAX_CATCH_UP_COMMANDS
    &&& page[taken].entry.position@ == after@ + 1 + taken
    &&& bytes_of(page.take(taken + 1)) > MAX_CATCH_UP_BYTES
}

/// A page of `offered` commands was taken whole, but for this replica's own
/// bounds on a page.
pub(crate) open spec fn as_offered(
    after: ExecutionPosition,
    page: Seq<PulledEntry>,
    offered: usize,
    taken: int,
) -> bool {
    taken == offered || taken == MAX_CATCH_UP_COMMANDS || too_long(after, page, taken)
}

/// What of a page that follows `after` is past `executed`.
pub(crate) open spec fn past(
    after: ExecutionPosition,
    page: Seq<PulledEntry>,
    executed: ExecutionPosition,
) -> Seq<PulledEntry> {
    let below = executed@ - after@;
    page.skip(
        if below <= 0 {
            0
        } else if below >= page.len() {
            page.len() as int
        } else {
            below
        },
    )
}

/// The first position of the newest page in hand once `queued` is queued.
pub(crate) open spec fn newest_of(
    queued: Seq<PulledEntry>,
    before: Option<ExecutionPosition>,
) -> Option<ExecutionPosition> {
    if queued.len() > 0 {
        Some(queued[0].entry.position)
    } else {
        before
    }
}

pub(crate) proof fn lemma_past_push(
    after: ExecutionPosition,
    page: Seq<PulledEntry>,
    i: int,
    executed: ExecutionPosition,
)
    requires
        follow(after@ as int, page),
        0 <= i < page.len(),
    ensures
        past(after, page.take(i + 1), executed) == if page[i].entry.position@ > executed@ {
            past(after, page.take(i), executed).push(page[i])
        } else {
            past(after, page.take(i), executed)
        },
        past(after, page.take(0), executed).len() == 0,
{
    let more = past(after, page.take(i + 1), executed);
    let less = past(after, page.take(i), executed);
    assert(page[i].entry.position@ == after@ + 1 + i);
    if page[i].entry.position@ > executed@ {
        assert(more =~= less.push(page[i]));
    } else {
        assert(more =~= less);
    }
}

/// A page says something of what was executed at `position`, which is not
/// past `executed`.
pub(crate) open spec fn speaks_of(
    page: Seq<PulledEntry>,
    executed: ExecutionPosition,
    position: ExecutionPosition,
) -> bool {
    position@ <= executed@ && exists|i: int|
        0 <= i < page.len() && (#[trigger] page[i]).entry.position == position
}

/// This replica executed what the donor did at the position of `pulled`, and
/// with the same revision and result.
pub(crate) open spec fn agrees(outcome: (CommandId, OwnExecution), pulled: PulledEntry) -> bool {
    &&& outcome.0 == pulled.entry.command
    &&& outcome.1.revision == pulled.entry.revision
    &&& outcome.1.result_digest == pulled.entry.result_digest
}

/// Every execution kept here that `page` speaks of is as it says.
pub(crate) open spec fn agrees_to(
    since: SinceBoot,
    page: Seq<PulledEntry>,
    executed: ExecutionPosition,
) -> bool {
    forall|i: int|
        0 <= i < page.len() && (#[trigger] page[i]).entry.position@ <= executed@
            && since.outcomes@.contains_key(page[i].entry.position) ==> agrees(
            since.outcomes@[page[i].entry.position],
            page[i],
        )
}

pub(crate) open spec fn unspoken(
    outcomes: Map<ExecutionPosition, (CommandId, OwnExecution)>,
    page: Seq<PulledEntry>,
    executed: ExecutionPosition,
) -> Map<ExecutionPosition, (CommandId, OwnExecution)> {
    outcomes.restrict(outcomes.dom().filter(|p: ExecutionPosition| !speaks_of(page, executed, p)))
}

/// `found` is what a page that disagrees with an execution kept here says of
/// the first it disagrees with, and what this replica executed.
pub(crate) open spec fn differs(
    since: SinceBoot,
    page: Seq<PulledEntry>,
    executed: ExecutionPosition,
    found: CatchUpDivergence,
) -> bool {
    exists|i: int|
        0 <= i < page.len() && {
            let pulled = #[trigger] page[i];
            &&& pulled.entry.position@ <= executed@
            &&& since.outcomes@.contains_key(pulled.entry.position)
            &&& !agrees(since.outcomes@[pulled.entry.position], pulled)
            &&& agrees_to(since, page.take(i), executed)
            &&& found == (CatchUpDivergence {
                command: pulled.entry.command,
                donor: executed_as(pulled),
                own: Some(since.outcomes@[pulled.entry.position].1),
            })
        }
}

/// The first command that differs in the start of a page is the first in it.
pub(crate) proof fn lemma_differs_from_the_start(
    since: SinceBoot,
    page: Seq<PulledEntry>,
    len: int,
    executed: ExecutionPosition,
    found: CatchUpDivergence,
)
    requires
        0 <= len <= page.len(),
        differs(since, page.take(len), executed, found),
    ensures
        differs(since, page, executed, found),
{
    let start = page.take(len);
    let i = choose|i: int|
        0 <= i < start.len() && {
            let pulled = #[trigger] start[i];
            &&& pulled.entry.position@ <= executed@
            &&& since.outcomes@.contains_key(pulled.entry.position)
            &&& !agrees(since.outcomes@[pulled.entry.position], pulled)
            &&& agrees_to(since, start.take(i), executed)
            &&& found == (CatchUpDivergence {
                command: pulled.entry.command,
                donor: executed_as(pulled),
                own: Some(since.outcomes@[pulled.entry.position].1),
            })
        };
    assert(page[i] == start[i]);
    assert(start.take(i) =~= page.take(i));
}

/// Every execution kept here that `page` speaks of is as it says, and waits
/// for a donor no more.
pub(crate) open spec fn compares(
    before: SinceBoot,
    after: SinceBoot,
    page: Seq<PulledEntry>,
    executed: ExecutionPosition,
    found: Option<CatchUpDivergence>,
) -> bool {
    &&& after.from == before.from
    &&& after.expected == before.expected
    &&& match found {
        Some(found) => differs(before, page, executed, found),
        None => {
            &&& after.outcomes@ == unspoken(before.outcomes@, page, executed)
            &&& agrees_to(before, page, executed)
        },
    }
}

/// After a comparison with a page taken through `next`, `taken` commands of
/// it, the next one goes on from there if anything still waits for a donor.
/// A page of which nothing was taken ends the comparison.
pub(crate) open spec fn goes_on_from(
    before: SinceBoot,
    after: SinceBoot,
    taken: int,
    next: ExecutionPosition,
) -> bool {
    if before.from is None {
        after == before
    } else if taken > 0 && (!before.expected@.is_empty() || !before.outcomes@.is_empty()) {
        after == (SinceBoot { from: Some(next), ..before })
    } else {
        is_done(after)
    }
}

/// Nothing waits for a donor.
pub(crate) open spec fn is_done(since: SinceBoot) -> bool {
    &&& since.from is None
    &&& since.expected@ == Set::<CommandId>::empty()
    &&& since.outcomes@ == Map::<ExecutionPosition, (CommandId, OwnExecution)>::empty()
}

/// `after` is `since` once `command` executed as `own` outside a window:
/// kept if it is one of the commits restored at boot.
pub(crate) open spec fn notes(
    since: SinceBoot,
    after: SinceBoot,
    command: CommandId,
    own: OwnExecution,
) -> bool {
    &&& after.from == since.from
    &&& if since.from is Some && since.expected@.contains(command) {
        &&& after.expected@ == since.expected@.remove(command)
        &&& after.outcomes@ == since.outcomes@.insert(own.position, (command, own))
    } else {
        &&& after.expected@ == since.expected@
        &&& after.outcomes@ == since.outcomes@
    }
}

/// `after` is `since` once `command` executed in a window, compared: it
/// waits for nothing, and the comparison is over if nothing else does.
pub(crate) open spec fn confirms(since: SinceBoot, after: SinceBoot, command: CommandId) -> bool {
    let expected = since.expected@.remove(command);
    if since.expected@.contains(command) && expected.is_empty() && since.outcomes@.is_empty() {
        is_done(after)
    } else {
        &&& after.from == since.from
        &&& after.expected@ == expected
        &&& after.outcomes@ == since.outcomes@
    }
}

pub(crate) open spec fn has_payload(pulled: PulledEntry, c: CommandId) -> bool {
    pulled.entry.command == c && pulled.entry.payload is Some
}

impl CatchUp {
    /// What is in hand: the window, and what waits to be installed after it.
    pub(crate) open spec fn in_hand(self) -> Seq<PulledEntry> {
        self.running@ + self.queue@
    }

    /// What is in hand with `pulled`, which is off the queue and not in the
    /// window yet.
    pub(crate) open spec fn in_hand_with(self, pulled: PulledEntry) -> Seq<PulledEntry> {
        self.running@ + seq![pulled] + self.queue@
    }

    /// How much of what is in hand is not of the newest page.
    pub(crate) open spec fn older_in(self, hand: Seq<PulledEntry>) -> int {
        match self.newest_page {
            Some(newest) if hand.len() > 0 && newest@ > hand[0].entry.position@ => {
                let older = newest@ - hand[0].entry.position@;
                if older >= hand.len() {
                    hand.len() as int
                } else {
                    older
                }
            },
            _ => 0,
        }
    }

    pub(crate) open spec fn older_page(self) -> Seq<PulledEntry> {
        self.in_hand().take(self.older_in(self.in_hand()))
    }

    /// An ask from `after` may go out: from anywhere if nothing is in hand,
    /// or from the end of the one page that is.
    pub(crate) open spec fn may_ask_in(
        self,
        hand: Seq<PulledEntry>,
        after: ExecutionPosition,
    ) -> bool {
        hand.len() > 0 ==> after == hand.last().entry.position && self.older_in(hand) == 0
    }

    pub(crate) open spec fn may_ask_from(self, after: ExecutionPosition) -> bool {
        self.may_ask_in(self.in_hand(), after)
    }

    /// `hand` is at one position after the other, and is two pages at most,
    /// or one while the next is asked for.
    pub(crate) open spec fn holds(self, hand: Seq<PulledEntry>) -> bool {
        &&& is_whole(self.since_boot)
        &&& hand.len() > 0 ==> follow(hand[0].entry.position@ - 1, hand)
        &&& page_fits(hand.take(self.older_in(hand)))
        &&& page_fits(hand.skip(self.older_in(hand)))
        &&& hand.len() > 0 && self.asked_after == Some(hand.last().entry.position)
            ==> self.older_in(hand) == 0
        &&& page_fits(self.running@)
    }

    pub(crate) open spec fn inv(self) -> bool {
        self.holds(self.in_hand())
    }

    pub(crate) open spec fn inv_with(self, pulled: PulledEntry) -> bool {
        self.holds(self.in_hand_with(pulled))
    }

    /// What is in hand starts at the position after `executed`, and the
    /// comparison after a boot goes on from no later than its end.
    pub(crate) open spec fn starts_after(self, executed: ExecutionPosition) -> bool {
        &&& self.in_hand().len() > 0 ==> self.in_hand()[0].entry.position@ == executed@ + 1
        &&& self.since_boot.from is Some ==> self.since_boot.from->0@ <= executed@
            + self.in_hand().len()
    }

    /// A page after `after` answers the ask made ahead of what is in hand.
    pub(crate) open spec fn is_ahead(self, after: ExecutionPosition) -> bool {
        &&& self.in_hand().len() > 0
        &&& after == self.in_hand().last().entry.position
        &&& self.asked_after == Some(after)
        &&& self.since_boot.from is None
    }

    /// `after` is where this replica goes on: where the comparison after a
    /// boot stands, or its frontier.
    pub(crate) open spec fn is_next(
        self,
        after: ExecutionPosition,
        executed: ExecutionPosition,
    ) -> bool {
        after == match self.since_boot.from {
            Some(from) => from,
            None => executed,
        }
    }

    pub(crate) open spec fn is_stale(
        self,
        after: ExecutionPosition,
        executed: ExecutionPosition,
    ) -> bool {
        self.since_boot.from is None && after@ < executed@
    }

    /// A page after `after` may be taken, and `place` says how it stands.
    pub(crate) open spec fn takes(
        self,
        after: ExecutionPosition,
        executed: ExecutionPosition,
        place: PagePlace,
    ) -> bool {
        &&& if self.in_hand().len() > 0 {
            self.is_ahead(after)
        } else {
            self.is_next(after, executed) || self.is_stale(after, executed)
        }
        &&& place.stale == self.is_stale(after, executed)
        &&& place.ahead == self.is_ahead(after)
        &&& place.answers == (self.asked_after == Some(after))
    }

    /// The first `taken` commands of `page`, as many as follow `after` and
    /// fit a page, were taken: those up to `executed` compared, the others
    /// queued.
    pub(crate) open spec fn page_read(
        self,
        read: CatchUp,
        after: ExecutionPosition,
        page: Seq<PulledEntry>,
        executed: ExecutionPosition,
        taken: int,
    ) -> bool {
        &&& exists|cut: Cut|
            cut.len == taken && #[trigger] cuts(after, page, cut) && exists|compared: SinceBoot|
             #[trigger]
                compares(self.since_boot, compared, page.take(taken), executed, None)
                    && goes_on_from(compared, read.since_boot, taken, cut.next)
        &&& read.running == self.running
        &&& read.batch == self.batch
        &&& read.durable == self.durable
        &&& read.asked_after == self.asked_after
        &&& read.queue@ == self.queue@ + past(after, page.take(taken), executed)
        &&& read.newest_page == newest_of(past(after, page.take(taken), executed), self.newest_page)
    }

    /// What is asked next is as it was.
    pub(crate) open spec fn same_chain(self, read: CatchUp) -> bool {
        &&& read.continue_from == self.continue_from
        &&& read.chain_open == self.chain_open
        &&& read.owed_through == self.owed_through
    }

    /// A page of `donor`'s was taken through `next`, `whole` but for this
    /// replica's own bounds. The next ask goes to that donor if the page
    /// stopped short of what it executed, or of what is still to be
    /// compared. The chain is closed only by a page that reaches the
    /// furthest any donor said while it was open. A late answer to an
    /// earlier ask than the last leaves both to the page the last ask
    /// brings.
    pub(crate) open spec fn owes(
        self,
        now: CatchUp,
        donor: ReplicaId,
        next: ExecutionPosition,
        through: ExecutionPosition,
        executed: ExecutionPosition,
        place: PagePlace,
        whole: bool,
    ) -> bool {
        let late = place.stale && !place.answers;
        let short = whole && next@ < through@ || self.since_boot.from is Some && next@ < executed@;
        let owed = match self.owed_through {
            Some(said) if self.chain_open && said@ > through@ => said,
            _ => through,
        };
        now == (CatchUp {
            continue_from: if short && !late {
                Some(donor)
            } else {
                None
            },
            chain_open: if late {
                self.chain_open
            } else {
                next@ < owed@ || short
            },
            owed_through: if late {
                self.owed_through
            } else {
                Some(owed)
            },
            ..self
        })
    }

    /// What is owed after the first `taken` commands of a page of `offered`.
    pub(crate) open spec fn goes_on(
        self,
        now: CatchUp,
        donor: ReplicaId,
        after: ExecutionPosition,
        page: Seq<PulledEntry>,
        offered: usize,
        through: ExecutionPosition,
        executed: ExecutionPosition,
        place: PagePlace,
        taken: int,
    ) -> bool {
        let read = CatchUp {
            continue_from: self.continue_from,
            chain_open: self.chain_open,
            owed_through: self.owed_through,
            ..now
        };
        let whole = as_offered(after, page, offered, taken);
        exists|next: ExecutionPosition|
            next@ == after@ + taken && #[trigger] read.owes(
                now,
                donor,
                next,
                through,
                executed,
                place,
                whole,
            )
    }

    /// `command` is in the window.
    pub(crate) open spec fn runs(self, command: CommandId) -> bool {
        exists|i: int|
            0 <= i < self.running@.len() && (#[trigger] self.running@[i]).entry.command == command
    }

    pub(crate) open spec fn runs_with_payload(self, command: CommandId) -> bool {
        exists|i: int|
            0 <= i < self.running@.len() && #[trigger] has_payload(self.running@[i], command)
    }

    /// Each of `deps` executed here or is in the window.
    pub(crate) open spec fn covers(self, table: Table, deps: Seq<CommandId>) -> bool {
        forall|d: CommandId| #[trigger] deps.contains(d) ==> table.executed(d) || self.runs(d)
    }

    /// The position after the window, or after what this replica executed.
    pub(crate) open spec fn next_position(self, executed: ExecutionPosition) -> int {
        if self.running@.len() > 0 {
            self.running@.last().entry.position@ + 1
        } else {
            executed@ + 1
        }
    }

    /// What `pulled` must be to join the window.
    pub(crate) open spec fn joins(
        self,
        at: Option<Ballot>,
        executed: ExecutionPosition,
        table: Table,
        pulled: PulledEntry,
        digest: Digest32,
    ) -> bool {
        let command = pulled.entry.command;
        &&& at == Some(pulled.ballot)
        &&& pulled.entry.position@ == self.next_position(executed)
        &&& pulled.entry.position@ <= ExecutionPosition::last()
        &&& pulled.entry.decided is Some
        &&& !table.executed(command)
        &&& table.committed(command) ==> table.records[command].payload == Some(digest)
        &&& self.covers(table, runs_under(table, pulled))
        &&& self.running@.len() > 0 ==> runs_under(table, pulled).contains(
            self.running@.last().entry.command,
        )
    }

    /// The window runs in its order: each of its commands is committed under
    /// dependencies that executed or that come before it there, the one just
    /// before it among them.
    pub(crate) open spec fn in_order(self, table: Table) -> bool {
        forall|i: int|
            0 <= i < self.running@.len() ==> #[trigger] runs_after(table, self.running@, i)
    }

    /// `after` is `self` once `command` executed here as `own`.
    pub(crate) open spec fn checks(
        self,
        after: CatchUp,
        command: CommandId,
        own: OwnExecution,
        result: Checked,
    ) -> bool {
        if self.running@.len() == 0 || self.running@[0].entry.command != command {
            &&& result is NotPulled
            &&& after == (CatchUp { since_boot: after.since_boot, ..self })
            &&& notes(self.since_boot, after.since_boot, command, own)
        } else {
            let pulled = self.running@[0];
            if own.position == pulled.entry.position && agrees((command, own), pulled) {
                &&& result is Confirmed
                &&& after == (CatchUp {
                    running: after.running,
                    since_boot: after.since_boot,
                    ..self
                })
                &&& after.running@ == self.running@.skip(1)
                &&& confirms(self.since_boot, after.since_boot, command)
            } else {
                &&& result == Checked::Diverged(
                    CatchUpDivergence { command, donor: executed_as(pulled), own: Some(own) },
                )
                &&& self.abandons(after)
            }
        }
    }

    /// Nothing is in hand and nothing is owed, nor waits for a donor.
    pub(crate) open spec fn abandons(self, after: CatchUp) -> bool {
        &&& after == (CatchUp {
            queue: after.queue,
            running: after.running,
            since_boot: after.since_boot,
            continue_from: None,
            chain_open: false,
            ..self
        })
        &&& after.in_hand().len() == 0
        &&& is_done(after.since_boot)
    }

    /// Only the window is in hand and no ask is owed, and the comparison after
    /// a boot goes on from `executed` at the latest.
    pub(crate) open spec fn stops(self, after: CatchUp, executed: ExecutionPosition) -> bool {
        &&& after == (CatchUp {
            queue: after.queue,
            since_boot: SinceBoot { from: after.since_boot.from, ..self.since_boot },
            continue_from: None,
            ..self
        })
        &&& after.queue@.len() == 0
        &&& after.since_boot.from is Some <==> self.since_boot.from is Some
        &&& after.since_boot.from is Some ==> after.since_boot.from->0@ == least(
            self.since_boot.from->0@,
            executed@,
        )
    }

    pub(crate) proof fn lemma_page_queued(
        self,
        queued: CatchUp,
        after: ExecutionPosition,
        page: Seq<PulledEntry>,
        executed: ExecutionPosition,
    )
        requires
            self.inv(),
            self.starts_after(executed),
            follow(after@ as int, page),
            page_fits(page),
            self.in_hand().len() == 0 && after@ <= executed@ || self.is_ahead(after),
            queued == (CatchUp { queue: queued.queue, newest_page: queued.newest_page, ..self }),
            queued.queue@ == self.queue@ + past(after, page, executed),
            queued.newest_page == newest_of(past(after, page, executed), self.newest_page),
        ensures
            queued.inv(),
            queued.starts_after(executed),
    {
        let hand = self.in_hand();
        let new = past(after, page, executed);
        assert(queued.in_hand() =~= hand + new);
        lemma_fits_after(page, page.len() - new.len());
        if new.len() == 0 {
            assert(queued.in_hand() =~= hand);
        } else if hand.len() == 0 {
            assert(queued.in_hand() =~= new);
            assert(new.take(0) =~= Seq::empty());
            assert(new.skip(0) =~= new);
        } else {
            assert(hand.skip(0) =~= hand);
            assert(new =~= page);
            assert(hand.last().entry.position@ == hand[0].entry.position@ + hand.len() - 1);
            assert(queued.older_in(queued.in_hand()) == hand.len());
            assert(queued.in_hand().take(hand.len() as int) =~= hand);
            assert(queued.in_hand().skip(hand.len() as int) =~= new);
        }
    }

    pub(crate) proof fn lemma_first_leaves(self, left: CatchUp)
        requires
            self.inv(),
            self.running@.len() > 0,
            left == (CatchUp { running: left.running, ..self }),
            left.running@ == self.running@.skip(1),
        ensures
            left.inv(),
    {
        let hand = self.in_hand();
        let rest = left.in_hand();
        assert(rest =~= hand.skip(1));
        lemma_fits_after(self.running@, 1);
        let older = self.older_in(hand);
        if rest.len() > 0 {
            assert(rest.last() == hand.last());
            assert(rest[0].entry.position@ == hand[0].entry.position@ + 1);
            if older > 0 {
                assert(left.older_in(rest) == older - 1);
                lemma_fits_after(hand.take(older), 1);
                assert(rest.take(older - 1) =~= hand.take(older).skip(1));
                assert(rest.skip(older - 1) =~= hand.skip(older));
            } else {
                assert(left.older_in(rest) == 0);
                assert(hand.skip(0) =~= hand);
                assert(rest.skip(0) =~= rest);
                assert(rest.take(0) =~= Seq::empty());
                lemma_fits_after(hand, 1);
            }
        } else {
            assert(rest.take(0) =~= rest);
            assert(rest.skip(0) =~= rest);
        }
    }
}

impl CatchUp {
    /// The first of a window that runs in its order is next to execute.
    pub(crate) proof fn lemma_first_is_ready(self, table: Table)
        requires
            self.in_order(table),
            self.running@.len() > 0,
        ensures
            table.is_ready(self.running@[0].entry.command),
    {
        let first = self.running@[0].entry.command;
        assert(runs_after(table, self.running@, 0));
        assert forall|d: CommandId| #[trigger]
            table.records[first].deps@.contains(d) implies table.has_reached(
            d,
            Phase::Executed,
        ) by {
            assert(table.executed(d));
        }
    }

    /// None of the others is, until the one before it executed: so not even
    /// a replica that restarted, and runs them as any other commands, runs
    /// them in another order.
    pub(crate) proof fn lemma_others_wait(self, table: Table, i: int)
        requires
            self.in_order(table),
            0 < i < self.running@.len(),
        ensures
            !table.is_ready(self.running@[i].entry.command),
    {
        let command = self.running@[i].entry.command;
        let before = self.running@[i - 1].entry.command;
        assert(runs_after(table, self.running@, i));
        assert(runs_after(table, self.running@, i - 1));
        assert(table.records[command].deps@.contains(before));
        assert(!table.has_reached(before, Phase::Executed));
    }

    /// A window that runs in its order has each command once: the second
    /// would depend on the one before it, which the first can't.
    proof fn lemma_once(self, table: Table, a: int, b: int)
        requires
            self.in_order(table),
            0 <= a < b < self.running@.len(),
        ensures
            self.running@[a].entry.command != self.running@[b].entry.command,
        decreases a, 1int,
    {
        if self.running@[a].entry.command == self.running@[b].entry.command {
            self.lemma_not_named(table, a, b - 1);
            assert(runs_after(table, self.running@, b));
        }
    }

    /// Nor does a command of a window depend on itself or a later one.
    proof fn lemma_not_named(self, table: Table, a: int, b: int)
        requires
            self.in_order(table),
            0 <= a <= b < self.running@.len(),
        ensures
            !table.records[self.running@[a].entry.command].deps@.contains(
                self.running@[b].entry.command,
            ),
        decreases a, 0int,
    {
        let named = self.running@[b].entry.command;
        assert(runs_after(table, self.running@, a));
        assert(runs_after(table, self.running@, b));
        if table.records[self.running@[a].entry.command].deps@.contains(named) {
            assert(comes_before(self.running@, a, named));
            let c = choose|c: int|
                0 <= c < a && (#[trigger] self.running@[c]).entry.command == named;
            self.lemma_once(table, c, b);
        }
    }

    /// What a window owes `install_decided` before `pulled` is installed.
    pub(crate) proof fn lemma_joins_installs(
        self,
        at: Option<Ballot>,
        executed: ExecutionPosition,
        table: Table,
        pulled: PulledEntry,
        digest: Digest32,
    )
        requires
            self.in_order(table),
            self.joins(at, executed, table, pulled, digest),
        ensures
            table.all_reached(runs_under(table, pulled), Phase::Commit),
    {
        assert forall|d: CommandId| #[trigger]
            runs_under(table, pulled).contains(d) implies table.has_reached(d, Phase::Commit) by {
            if !table.executed(d) {
                let i = choose|i: int|
                    0 <= i < self.running@.len() && (#[trigger] self.running@[i]).entry.command
                        == d;
                assert(runs_after(table, self.running@, i));
            }
        }
    }

    /// A window that runs in its order does with one more command, once that
    /// joined it and was installed.
    pub(crate) proof fn theorem_joining_keeps_the_order(
        self,
        joined: CatchUp,
        at: Option<Ballot>,
        executed: ExecutionPosition,
        before: Table,
        after: Table,
        pulled: PulledEntry,
        digest: Digest32,
        keys: Seq<Vec<u8>>,
    )
        requires
            self.in_order(before),
            self.joins(at, executed, before, pulled, digest),
            installs(before, after, pulled.entry.command, digest, pulled.entry.decided->0, keys),
            joined.running@ == self.running@.push(pulled),
        ensures
            joined.in_order(after),
    {
        let command = pulled.entry.command;
        let window = self.running@;
        let more = joined.running@;
        assert(!self.runs(command)) by {
            if self.runs(command) {
                let a = choose|a: int|
                    0 <= a < window.len() && (#[trigger] window[a]).entry.command == command;
                assert(runs_after(before, window, a));
                self.lemma_not_named(before, a, window.len() - 1);
            }
        }
        assert forall|i: int| 0 <= i < more.len() implies #[trigger] runs_after(after, more, i) by {
            if i < window.len() {
                let here = window[i].entry.command;
                assert(more[i] == window[i]);
                assert(here != command);
                assert(runs_after(before, window, i));
                assert(after.phase_of(here) == before.phase_of(here));
                assert(before.records.contains_key(here) && after.records.contains_key(here));
                if i > 0 {
                    assert(more[i - 1] == window[i - 1]);
                }
                assert forall|d: CommandId| #[trigger]
                    after.records[here].deps@.contains(d) implies after.executed(d) || comes_before(
                    more,
                    i,
                    d,
                ) by {
                    if before.executed(d) {
                        assert(d != command);
                        assert(after.phase_of(d) == before.phase_of(d));
                    } else {
                        let j = choose|j: int|
                            0 <= j < i && (#[trigger] window[j]).entry.command == d;
                        assert(more[j] == window[j]);
                    }
                }
            } else {
                assert(more[i] == pulled);
                assert(after.records[command].deps@ == runs_under(before, pulled));
                if i > 0 {
                    assert(more[i - 1] == window.last());
                }
                assert forall|d: CommandId| #[trigger]
                    after.records[command].deps@.contains(d) implies after.executed(d)
                    || comes_before(more, i, d) by {
                    if before.executed(d) {
                        assert(d != command);
                        assert(after.phase_of(d) == before.phase_of(d));
                    } else {
                        let j = choose|j: int|
                            0 <= j < window.len() && (#[trigger] window[j]).entry.command == d;
                        assert(more[j] == window[j]);
                    }
                }
            }
        }
    }

    /// And so does what is left of it once its first executed.
    pub(crate) proof fn theorem_executing_keeps_the_order(
        self,
        left: CatchUp,
        before: Table,
        after: Table,
    )
        requires
            self.in_order(before),
            self.running@.len() > 0,
            left.running@ == self.running@.skip(1),
            after.executed(self.running@[0].entry.command),
            forall|c: CommandId|
                c != self.running@[0].entry.command ==> #[trigger] after.phase_of(c)
                    == before.phase_of(c),
            forall|c: CommandId| #[trigger]
                before.committed(c) && c != self.running@[0].entry.command
                    ==> after.records[c].deps@ == before.records[c].deps@,
        ensures
            left.in_order(after),
    {
        let window = self.running@;
        let rest = left.running@;
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] runs_after(after, rest, i) by {
            let here = window[i + 1].entry.command;
            self.lemma_once(before, 0, i + 1);
            assert(rest[i] == window[i + 1]);
            assert(runs_after(before, window, i + 1));
            assert(before.committed(here));
            assert(after.phase_of(here) == before.phase_of(here));
            if i > 0 {
                assert(rest[i - 1] == window[i]);
            }
            assert forall|d: CommandId| #[trigger]
                after.records[here].deps@.contains(d) implies after.executed(d) || comes_before(
                rest,
                i,
                d,
            ) by {
                assert(before.records[here].deps@.contains(d));
                if before.executed(d) {
                    if d != window[0].entry.command {
                        assert(after.phase_of(d) == before.phase_of(d));
                    }
                } else {
                    let j = choose|j: int|
                        0 <= j < i + 1 && (#[trigger] window[j]).entry.command == d;
                    if j > 0 {
                        assert(rest[j - 1] == window[j]);
                    }
                }
            }
        }
    }
}

/// What a pulled command runs under: the dependencies it is committed with
/// here, if it is, or else those it was decided with.
pub(crate) open spec fn runs_under(table: Table, pulled: PulledEntry) -> Seq<CommandId> {
    let command = pulled.entry.command;
    if table.committed(command) {
        table.records[command].deps@
    } else {
        pulled.entry.decided->0.deps@
    }
}

/// `unfit` is a reason why `pulled` can't be the first of a window.
pub(crate) open spec fn is_unfit(
    at: Option<Ballot>,
    executed: ExecutionPosition,
    table: Table,
    pulled: PulledEntry,
    digest: Digest32,
    unfit: Unfit,
) -> bool {
    let command = pulled.entry.command;
    match unfit {
        Unfit::Ballot => at != Some(pulled.ballot),
        Unfit::Stale => pulled.entry.position@ != executed@ + 1 || executed@
            >= ExecutionPosition::last(),
        Unfit::Undecided => pulled.entry.decided is None,
        Unfit::AlreadyExecuted => pulled.entry.position@ == executed@ + 1 && table.executed(
            command,
        ),
        Unfit::OtherAdmission(held) => table.committed(command) && table.records[command].payload
            == Some(held) && held != digest,
        Unfit::NotExecutable => exists|d: CommandId| #[trigger]
            runs_under(table, pulled).contains(d) && !table.executed(d),
    }
}

/// The `i`th command of a window is committed under dependencies that
/// executed or that come before it in the window, the one just before it
/// among them.
pub(crate) open spec fn runs_after(table: Table, window: Seq<PulledEntry>, i: int) -> bool {
    let command = window[i].entry.command;
    &&& table.committed(command)
    &&& i > 0 ==> table.records[command].deps@.contains(window[i - 1].entry.command)
    &&& forall|d: CommandId| #[trigger]
        table.records[command].deps@.contains(d) ==> table.executed(d) || comes_before(window, i, d)
}

pub(crate) open spec fn comes_before(window: Seq<PulledEntry>, i: int, c: CommandId) -> bool {
    exists|j: int| 0 <= j < i && (#[trigger] window[j]).entry.command == c
}

/// `command`, which had not executed, is committed under `digest`, with the
/// dependencies and paths it was decided with, or as it was committed here.
/// Nothing else changes, but for the room made for it by retiring what
/// executed, and what [`binds_over`] says of its keys.
pub(crate) open spec fn installs(
    before: Table,
    after: Table,
    command: CommandId,
    digest: Digest32,
    decided: CommandRecord,
    keys: Seq<Vec<u8>>,
) -> bool {
    &&& after.committed(command)
    &&& after.records[command].payload == Some(digest)
    &&& if before.committed(command) {
        after == before
    } else {
        &&& after.records[command].deps@ == decided.deps@
        &&& after.records[command].path == decided.path
        &&& same_paths(decided.paths@, after.records[command].paths@)
        &&& binds_to(before, after, command, keys)
    }
    &&& forall|c: CommandId| c != command ==> #[trigger] after.phase_of(c) == before.phase_of(c)
    &&& forall|c: CommandId| #[trigger]
        after.records.contains_key(c) && c != command ==> before.records.contains_key(c)
            && after.records[c] == before.records[c]
}

/// `after` is `kept` but for the record of `command`, which keeps its keys if
/// it had its payload. Otherwise it is the latest command on each of `keys`,
/// and no path log takes it.
pub(crate) open spec fn binds_over(
    kept: Table,
    after: Table,
    command: CommandId,
    keys: Seq<Vec<u8>>,
) -> bool {
    let record = after.records[command];
    &&& after == (Table { keys: after.keys, ..kept.with(command, record) })
    &&& if kept.initialized(command) {
        &&& after.keys == kept.keys
        &&& record.keys == kept.records[command].keys
        &&& record.synced_seq == kept.records[command].synced_seq
    } else {
        &&& followed_on(kept.keys, after.keys, keys, command, false)
        &&& record.keys@ == keys
        &&& record.synced_seq is None
    }
}

/// `before` is bound over once room is made, which a command that has its
/// payload doesn't need.
pub(crate) open spec fn binds_to(
    before: Table,
    after: Table,
    command: CommandId,
    keys: Seq<Vec<u8>>,
) -> bool {
    exists|kept: Table| #[trigger]
        retiring(before, kept) && (before.initialized(command) ==> kept == before) && binds_over(
            kept,
            after,
            command,
            keys,
        )
}

/// What binding `command` to `digest` made of the table.
pub(crate) open spec fn binds(
    before: Table,
    bound: Table,
    command: CommandId,
    digest: Digest32,
    keys: Seq<Vec<u8>>,
) -> bool {
    &&& binds_to(before, bound, command, keys)
    &&& bound.initialized(command)
    &&& bound.records[command].payload == Some(digest)
    &&& rank(bound.records[command].phase) < rank(Phase::Commit)
    &&& forall|c: CommandId| c != command ==> #[trigger] bound.phase_of(c) == before.phase_of(c)
    &&& forall|c: CommandId| #[trigger]
        bound.records.contains_key(c) && c != command ==> before.records.contains_key(c)
            && bound.records[c] == before.records[c]
}

pub(crate) proof fn lemma_initialized_binds(
    before: Table,
    bound: Table,
    command: CommandId,
    digest: Digest32,
    keys: Seq<Vec<u8>>,
    result: Result<Initialized, InitError>,
)
    requires
        before.phase_of(command) is None,
        initializing(before, bound, command, digest, keys, RelayRoom::Unbounded, false, result),
    ensures
        binds(before, bound, command, digest, keys),
{
    assert(!before.initialized(command));
    let made = result->Ok_0;
    let kept = choose|kept: Table| #[trigger]
        retiring(before, kept) && (before.records.contains_key(command) || !is_refused(
            kept,
            RelayRoom::Unbounded,
        )) && followed_all(kept, bound, command, digest, keys, false, made);
    assert forall|c: CommandId| c != command implies #[trigger] bound.phase_of(c)
        == before.phase_of(c) by {
        assert(kept.phase_of(c) == before.phase_of(c));
    }
    assert(kept.phase_of(command) == before.phase_of(command));
    assert(binds_over(kept, bound, command, keys));
}

pub(crate) proof fn lemma_rebound_binds(
    before: Table,
    bound: Table,
    command: CommandId,
    digest: Digest32,
    keys: Seq<Vec<u8>>,
)
    requires
        before.initialized(command),
        rebinding(before, bound, command, digest, true),
    ensures
        binds(before, bound, command, digest, keys),
{
    assert(retiring(before, before));
    assert(binds_over(before, bound, command, keys));
}

pub(crate) proof fn lemma_installs(
    before: Table,
    bound: Table,
    adopted: Table,
    after: Table,
    command: CommandId,
    digest: Digest32,
    decided: CommandRecord,
    keys: Seq<Vec<u8>>,
    deps: Seq<CommandId>,
    taken: Result<(), GuardViolation>,
    committed: Result<(), GuardViolation>,
)
    requires
        !before.has_reached(command, Phase::Commit),
        before.all_reached(decided.deps@, Phase::Commit),
        binds(before, bound, command, digest, keys),
        deps == decided.deps@,
        adopting(bound, adopted, command, deps, Some(decided.paths@), decided.path, taken),
        committing(adopted, after, command, committed),
    ensures
        installs(before, after, command, digest, decided, keys),
{
    assert forall|d: CommandId| #[trigger] deps.contains(d) implies bound.has_reached(
        d,
        Phase::Commit,
    ) && d != command by {
        assert(before.has_reached(d, Phase::Commit));
        assert(bound.phase_of(d) == before.phase_of(d));
    }
    assert(bound.all_reached(deps, Phase::Accept));
    assert(taken is Ok);
    let accepted = choose|accepted: Table| #[trigger]
        accepting(bound, accepted, command, deps, taken) && adopted == accepted.with(
            command,
            adopted.records[command],
        );
    assert(adopted.records[command].deps@ == deps);
    assert forall|c: CommandId| c != command implies #[trigger] adopted.phase_of(c)
        == bound.phase_of(c) by {}
    assert forall|d: CommandId| #[trigger] deps.contains(d) implies adopted.has_reached(
        d,
        Phase::Commit,
    ) by {
        assert(adopted.phase_of(d) == bound.phase_of(d));
    }
    assert(committed is Ok);
    assert forall|c: CommandId| c != command implies #[trigger] after.phase_of(c)
        == before.phase_of(c) by {
        assert(adopted.phase_of(c) == bound.phase_of(c));
        assert(bound.phase_of(c) == before.phase_of(c));
    }
    let kept = choose|kept: Table| #[trigger]
        retiring(before, kept) && (before.initialized(command) ==> kept == before) && binds_over(
            kept,
            bound,
            command,
            keys,
        );
    assert(after.records =~= kept.records.insert(command, after.records[command]));
    assert(binds_over(kept, after, command, keys));
}

proof fn lemma_speaks_push(page: Seq<PulledEntry>, i: int, executed: ExecutionPosition)
    requires
        0 <= i < page.len(),
        page[i].entry.position@ <= executed@,
    ensures
        forall|p: ExecutionPosition| #[trigger]
            speaks_of(page.take(i + 1), executed, p) <==> speaks_of(page.take(i), executed, p) || p
                == page[i].entry.position,
{
    assert forall|p: ExecutionPosition| #[trigger]
        speaks_of(page.take(i + 1), executed, p) <==> speaks_of(page.take(i), executed, p) || p
            == page[i].entry.position by {
        if speaks_of(page.take(i + 1), executed, p) {
            let j = choose|j: int|
                0 <= j < i + 1 && (#[trigger] page.take(i + 1)[j]).entry.position == p;
            if j < i {
                assert(page.take(i)[j] == page[j]);
            }
        }
        if speaks_of(page.take(i), executed, p) {
            let j = choose|j: int| 0 <= j < i && (#[trigger] page.take(i)[j]).entry.position == p;
            assert(page.take(i + 1)[j] == page[j]);
        }
        assert(page.take(i + 1)[i] == page[i]);
    }
}

/// One more command compared.
pub(crate) proof fn lemma_compared_push(
    since: SinceBoot,
    before: SinceBoot,
    after: SinceBoot,
    page: Seq<PulledEntry>,
    i: int,
    executed: ExecutionPosition,
    start: int,
)
    requires
        follow(start, page),
        0 <= i < page.len(),
        page[i].entry.position@ <= executed@,
        compares(since, before, page.take(i), executed, None),
        after == (SinceBoot { outcomes: after.outcomes, ..before }),
        after.outcomes@ == before.outcomes@.remove(page[i].entry.position),
        before.outcomes@.contains_key(page[i].entry.position) ==> agrees(
            before.outcomes@[page[i].entry.position],
            page[i],
        ),
    ensures
        compares(since, after, page.take(i + 1), executed, None),
{
    let more = page.take(i + 1);
    lemma_speaks_push(page, i, executed);
    assert(after.outcomes@ =~= unspoken(since.outcomes@, more, executed));
    lemma_unspoken_next(page, i, executed, start);
    assert forall|j: int|
        0 <= j < more.len() && (#[trigger] more[j]).entry.position@ <= executed@
            && since.outcomes@.contains_key(more[j].entry.position) implies agrees(
        since.outcomes@[more[j].entry.position],
        more[j],
    ) by {
        if j < i {
            assert(page.take(i)[j] == more[j]);
        }
    }
}

/// No command of a page before the `i`th speaks of its position.
pub(crate) proof fn lemma_unspoken_next(
    page: Seq<PulledEntry>,
    i: int,
    executed: ExecutionPosition,
    start: int,
)
    requires
        follow(start, page),
        0 <= i < page.len(),
    ensures
        !speaks_of(page.take(i), executed, page[i].entry.position),
{
    assert(page[i].entry.position@ == start + 1 + i);
    assert forall|j: int| 0 <= j < i implies (#[trigger] page.take(i)[j]).entry.position
        != page[i].entry.position by {
        assert(page.take(i)[j] == page[j]);
    }
}

/// The commands of a page past `executed` speak of nothing.
pub(crate) proof fn lemma_compared_all(
    since: SinceBoot,
    after: SinceBoot,
    page: Seq<PulledEntry>,
    i: int,
    executed: ExecutionPosition,
    start: int,
)
    requires
        follow(start, page),
        0 <= i <= page.len(),
        i < page.len() ==> page[i].entry.position@ > executed@,
        compares(since, after, page.take(i), executed, None),
    ensures
        compares(since, after, page, executed, None),
{
    assert forall|j: int| i <= j < page.len() implies (#[trigger] page[j]).entry.position@
        > executed@ by {
        assert(page[i].entry.position@ == start + 1 + i);
    }
    assert forall|p: ExecutionPosition| #[trigger]
        speaks_of(page, executed, p) <==> speaks_of(page.take(i), executed, p) by {
        if speaks_of(page, executed, p) {
            let j = choose|j: int| 0 <= j < page.len() && (#[trigger] page[j]).entry.position == p;
            assert(page.take(i)[j] == page[j]);
        }
        if speaks_of(page.take(i), executed, p) {
            let j = choose|j: int| 0 <= j < i && (#[trigger] page.take(i)[j]).entry.position == p;
            assert(page[j].entry.position == p);
        }
    }
    assert(unspoken(since.outcomes@, page, executed) =~= unspoken(
        since.outcomes@,
        page.take(i),
        executed,
    ));
    assert forall|j: int|
        0 <= j < page.len() && (#[trigger] page[j]).entry.position@ <= executed@
            && since.outcomes@.contains_key(page[j].entry.position) implies agrees(
        since.outcomes@[page[j].entry.position],
        page[j],
    ) by {
        assert(page.take(i)[j] == page[j]);
    }
}

} // verus!
