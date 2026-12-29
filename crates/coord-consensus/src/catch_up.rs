//! Bringing a voter that fell behind up from a peer's executed history
//! (task-d08).
//!
//! A voter cut off while the others went on comes back missing commands
//! that no peer offers it again: the leader re-sends what is in its own
//! table, and a voter behind by more than a table's worth lacks commands
//! the leader executed and retired long ago. Every peer still holds them
//! on disk -- the payload in `payload_v1`, the decided record in
//! `protocol_v1`, the execution in `execution_v1` -- and nothing trims
//! those rows while a voter has not acknowledged a floor past them.
//!
//! So the voter asks a peer synchronized at its own ballot for the
//! commands executed after its own `executed_through`, one bounded page
//! at a time ([`crate::ProtocolMessage::CatchUpRequest`]), and installs
//! each as a decided commit under the rules a Sync's COMMIT entry is
//! installed under (task-d14). The ordinary executor runs it, and its
//! position, revision and result digest are compared with the donor's; a
//! difference stops the voter ([`CatchUpDivergence`]).
//!
//! What this trusts is one peer's executed order at one ballot: the same
//! trust the voter already gives that ballot's Sync. A donor that itself
//! executed out of order is not caught here; its own divergence stops are
//! what catch that.
//!
//! A page is installed a window at a time (task-d25): as many of its
//! commands as follow one another in one batch, rather than one batch and
//! one execution per command, which left a voter pulling about a hundred
//! commands a second and never closing its gap under a domain admitting
//! more. The window executes in the donor's positions, and after a
//! restart the first ask starts at the frontier read at boot, so what the
//! voter executed since then -- a window installed before the crash
//! included -- is compared with the donor's too ([`SinceBoot`]).
#![expect(
    clippy::len_zero,
    clippy::collapsible_if,
    clippy::manual_map,
    reason = "Verus reads neither a let chain nor `Option::map`, and vstd has no contract for `VecDeque::is_empty`"
)]
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;

use coord_core::effect::BarrierId;
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ExecutionPosition, KvRevision, ReplicaId};

use crate::commands::{CommandRecord, CommandTable, copied_deps};
use crate::messages::CatchUpEntry;
use crate::phase::Phase;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
pub mod proof;
#[cfg(verus_keep_ghost)]
use proof::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {laws, crate::commands::proof::lemma_agrees, crate::phase::proof::phase::comparisons};

} // verus!
/// How many commands one [`crate::ProtocolMessage::CatchUpPage`] carries at
/// most (task-d08).
///
/// It bounds what one ask can make a donor read and send on its bulk
/// lane, and the window a voter installs into its table at once: a
/// window is at most one page, so the table's recovery reserve holds it
/// whatever else the voter has in hand (`RECOVERY_RESERVE_PARTS`). 125 is
/// the largest window that reserve fits at the largest table, 875
/// admitted and 125 recovering. A voter asks one page ahead of the one it
/// executes (task-d25), only while it holds one page, and the page asked
/// ahead waits outside the table until the window before it has run, so a
/// voter holds at most two pages beside its table: 250 commands, and
/// twice [`MAX_CATCH_UP_BYTES`] or twice its largest command.
///
/// An older build, with a page of 64, takes the first 64 commands of a
/// longer page as a page cut short: correct, but its next ask then waits
/// for its pacer, so behind a donor of this build it pulls about 64
/// commands a second (task-d25 review). No release is tagged with a page
/// of 64; a release that promises a rolling upgrade from one needs the
/// size the asker takes said in the ask or behind an activation (the plan's
/// task-d25 entry). This build and later ones go on at once from a page
/// cut at their own bounds, so a later, larger page costs them nothing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_CATCH_UP_COMMANDS: usize = 125;

/// How many payload bytes one [`crate::ProtocolMessage::CatchUpPage`] carries
/// at most, beyond its first command (task-d08).
///
/// A page always carries at least one command when the donor has one to
/// give, whatever its size: a command larger than this would otherwise
/// never be served. One command is bounded by the request frame, well
/// inside a protocol frame.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_CATCH_UP_BYTES: usize = 1024 * 1024;

/// What a donor said a pulled command executed as (task-d08).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DonorExecution {
    /// The donor.
    pub donor: ReplicaId,
    /// The ballot the donor answered at.
    pub ballot: Ballot,
    /// The position it executed the command at.
    pub position: ExecutionPosition,
    /// The KV revision it produced there.
    pub revision: Option<KvRevision>,
    /// The digest of its result there.
    pub result_digest: Digest32,
}

/// What this voter's own execution of a pulled command produced, where
/// it produced anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnExecution {
    /// The position this voter executed the command at.
    pub position: ExecutionPosition,
    /// The KV revision it produced.
    pub revision: Option<KvRevision>,
    /// The digest of its result.
    pub result_digest: Digest32,
    /// The length of the encoded result.
    pub response_len: usize,
}

/// A command pulled from a donor whose execution here disagrees with the
/// donor's (task-d08). The voter executes nothing more, and the process
/// running it stops, as on any other divergence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatchUpDivergence {
    /// The command.
    pub command: CommandId,
    /// What the donor executed it as.
    pub donor: DonorExecution,
    /// What this voter executed it as: `None` when it had executed the
    /// command already, before the position the donor names.
    pub own: Option<OwnExecution>,
}

/// A command of a page, taken: what a donor sent of it, whole.
#[derive(Clone, Debug)]
pub(crate) struct PulledEntry {
    /// The donor.
    pub(crate) donor: ReplicaId,
    /// The ballot the donor answered at.
    pub(crate) ballot: Ballot,
    /// What it sent. Kept until the command executes: what its rows are
    /// written again from if its window's batch fails.
    pub(crate) entry: CatchUpEntry,
    /// The length of its encoding.
    pub(crate) bytes: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PulledEntry {
    /// What the donor executed it as.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == executed_as(*self)))]
    pub(crate) const fn donor_execution(&self) -> DonorExecution {
        DonorExecution {
            donor: self.donor,
            ballot: self.ballot,
            position: self.entry.position,
            revision: self.entry.revision,
            result_digest: self.entry.result_digest,
        }
    }
}

/// The catch-up this follower has in hand: at most two pages, what it
/// executes and the page it asked ahead for (task-d25), and the window of
/// them that is installed and not yet executed.
///
/// Two pages, not two pages' worth of commands (task-d25 review): a page
/// is at most [`crate::MAX_CATCH_UP_COMMANDS`] commands and
/// [`crate::MAX_CATCH_UP_BYTES`] unless it is one command, both checked
/// as it is taken, and the next page is asked ahead only while one page
/// is in hand. Bounded in commands alone, a donor whose byte bound cut its pages
/// to one large command each was asked for page after page until 125 were
/// held: about 250 MiB at the largest request.
#[derive(Clone, Debug, Default)]
pub(crate) struct CatchUp {
    /// The pages' commands not yet installed, in position order. Outside
    /// the table: only a window of them is installed at a time.
    pub(crate) queue: VecDeque<PulledEntry>,
    /// The first position queued from the newest page in hand: anything
    /// in hand below it is an older page's.
    pub(crate) newest_page: Option<ExecutionPosition>,
    /// The window: pulled commands installed in one batch and not yet
    /// executed, in position order (task-d25). Only its first executes,
    /// so the window runs in the donor's positions whatever else the
    /// table holds.
    pub(crate) running: VecDeque<PulledEntry>,
    /// The batch that makes the window durable: one for the window.
    pub(crate) batch: Option<BarrierId>,
    /// Whether that batch is durable: a pulled command executes only once
    /// its decision is on disk here, as any other commit's is.
    pub(crate) durable: bool,
    /// What this replica executed since it booted and no donor has
    /// confirmed yet (task-d25).
    pub(crate) since_boot: SinceBoot,
    /// The donor the last page came from, and whether that page was full:
    /// a full page is followed by the next ask as soon as it is executed,
    /// rather than on the caller's timer.
    pub(crate) continue_from: Option<ReplicaId>,
    /// Where the last ask published asked from: the page that answers it
    /// carries the same `after`. A page that starts below this replica's
    /// frontier is taken only for what it carries past it, and goes on
    /// asking only if it answers this ask, so a late answer to an earlier
    /// one never starts a second chain beside the running one (task-d25
    /// at the bar's load).
    pub(crate) asked_after: Option<ExecutionPosition>,
    /// Whether the last page answering this replica's chain stopped short
    /// of its donor's frontier, or left executions to compare: more is
    /// owed, and the chain is open until a page reaches a donor's
    /// frontier. An ask or page of the chain lost in a quiet domain
    /// leaves nothing else to ask again, so the caller's pacer asks while
    /// this holds (#226 review).
    pub(crate) chain_open: bool,
    /// The donor's frontier the open chain is owed through: the furthest
    /// `through` a page answering it has said since it opened, whichever
    /// donor said it (#236 review). A voter that executes that far by
    /// itself, from the leader's traffic, is owed nothing more by it.
    pub(crate) owed_through: Option<ExecutionPosition>,
    /// Pages taken, for the caller's counters.
    pub(crate) pages: u64,
    /// Commands executed from pages, likewise.
    pub(crate) executed: u64,
    /// What ended each ask and page that went nowhere, by path
    /// (task-d106 step 0).
    pub(crate) paths: CatchUpPaths,
}

/// How this follower's catch-up asks and pages went, by path, since it
/// started (task-d106 step 0).
///
/// Every path counted here ends an ask or a page without a rejection or
/// a log line of its own, so a voter that stops catching up says which
/// one stopped it only through these. Diagnostic only: nothing reads
/// them back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CatchUpPaths {
    /// Asks published to a donor.
    pub asked: u64,
    /// Asks declined before booting.
    pub declined_unbooted: u64,
    /// Asks declined while a page was in hand.
    pub declined_busy: u64,
    /// Asks declined by a replica that stopped: halted or diverged.
    pub declined_stopped: u64,
    /// Asks declined by a replica not synchronized at its ballot.
    pub declined_unsynced: u64,
    /// Asks declined for the donor: this replica, or not a voter.
    pub declined_donor: u64,
    /// Pages dropped as answered at another ballot than this replica's.
    pub dropped_ballot: u64,
    /// Pages dropped by a replica not synchronized at its ballot.
    pub dropped_unsynced: u64,
    /// Pages dropped for their sender: this replica, or not a voter.
    pub dropped_sender: u64,
    /// Pages ignored while another was in hand: neither the page asked
    /// ahead nor one this replica could take after what it holds.
    pub ignored_busy: u64,
    /// Asks published ahead: from the end of the page in hand, before it
    /// has executed (task-d25).
    pub asked_ahead: u64,
    /// Pages taken after the page in hand, answering the ask made ahead.
    pub taken_ahead: u64,
    /// Pages ignored by a replica that stopped.
    pub ignored_stopped: u64,
    /// Pages ignored while a campaign of this replica's ran.
    pub ignored_campaign: u64,
    /// Pages ignored for not following where this replica asked from:
    /// past its frontier, or, after a boot, not at the boot frontier.
    pub ignored_after: u64,
    /// Pages taken that start below this replica's frontier: it executed
    /// past where it asked from while the page was on its way. Only what
    /// they carry past the frontier is installed.
    pub taken_stale: u64,
    /// Of those, the ones answering an earlier ask than the last: taken,
    /// and not followed by an ask, which the last ask's page makes.
    pub stale_unasked: u64,
    /// Pages of which nothing was taken.
    pub empty: u64,
    /// Answers to this replica's latest ask that carry no command and say
    /// the donor executed no further than where it asked from (#312
    /// finding 3): positive evidence that the donor has nothing past it,
    /// where silence was only the absence of a page.
    pub level: u64,
    /// Pages taken in part: an entry out of place or not whole ended
    /// them, or the page was past this replica's own bounds, a page's
    /// commands and bytes. Cut at those bounds, the chain goes on at once
    /// from where they cut it, as from a full page.
    pub cut_short: u64,
    /// Windows stopped for a page answered at a ballot this replica has
    /// left.
    pub stopped_ballot: u64,
    /// Windows stopped for a stale page: this replica executed past where
    /// it starts.
    pub stopped_stale: u64,
    /// Windows stopped at an entry with no decided record: its donor kept
    /// no record of the command's decision. A window ends before such an
    /// entry, which is then the next window's first and stops it, so the
    /// next ask goes to another donor (seed 73).
    pub stopped_undecided: u64,
}

impl CatchUpPaths {
    /// Add `other`'s counts to these: a follower's, when it gives up the
    /// role, to the node's since it started.
    pub fn add(&mut self, other: &Self) {
        self.asked += other.asked;
        self.declined_unbooted += other.declined_unbooted;
        self.declined_busy += other.declined_busy;
        self.declined_stopped += other.declined_stopped;
        self.declined_unsynced += other.declined_unsynced;
        self.declined_donor += other.declined_donor;
        self.dropped_ballot += other.dropped_ballot;
        self.dropped_unsynced += other.dropped_unsynced;
        self.dropped_sender += other.dropped_sender;
        self.ignored_busy += other.ignored_busy;
        self.asked_ahead += other.asked_ahead;
        self.taken_ahead += other.taken_ahead;
        self.ignored_stopped += other.ignored_stopped;
        self.ignored_campaign += other.ignored_campaign;
        self.ignored_after += other.ignored_after;
        self.taken_stale += other.taken_stale;
        self.stale_unasked += other.stale_unasked;
        self.empty += other.empty;
        self.level += other.level;
        self.cut_short += other.cut_short;
        self.stopped_ballot += other.stopped_ballot;
        self.stopped_stale += other.stopped_stale;
        self.stopped_undecided += other.stopped_undecided;
    }
}

/// Why a page this replica could take is not taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PageRefusal {
    /// Another page is in hand, and this one doesn't answer the ask made
    /// ahead of it.
    Busy,
    /// The replica has stopped.
    Stopped,
    /// A campaign of its own is running.
    Campaign,
    /// It starts past this replica's frontier, or, after a boot, not where
    /// the comparison goes on.
    After,
}

/// How a page stands to what this replica asked for and holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PagePlace {
    /// It starts below the frontier, outside the comparison after a boot:
    /// this replica executed past where it asked from while the page was
    /// on its way, from what the leader's traffic decided. What it carries
    /// past the frontier is taken; dropped whole, as before, the chain of
    /// asks broke and waited for the pacer, a second each time, which held
    /// a voter behind the domain's rate under load (#98, 6799183006).
    pub(crate) stale: bool,
    /// It answers the ask made ahead (task-d25): it follows exactly what is
    /// in hand, and is queued after it, outside the table.
    pub(crate) ahead: bool,
    /// It answers the last ask.
    pub(crate) answers: bool,
}

/// How much of a page is taken: a prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Cut {
    /// How many of its commands.
    pub(crate) len: usize,
    /// The position of the last of them, or where the page starts.
    pub(crate) next: ExecutionPosition,
    /// Whether this replica's own bound on a page's bytes cut it.
    pub(crate) at_bytes: bool,
}

/// How much of `page`, which follows `after`, is taken: its commands at the
/// positions one after the other, as many as a page holds here. A page is
/// bounded here as the donor bounds it, in commands and in bytes unless it
/// is one command, whatever the donor sent: what is in hand is two pages at
/// most, in both (task-d25 review).
#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures cuts(after, page@, r),
))]
fn cut_of(after: ExecutionPosition, page: &[PulledEntry]) -> Cut {
    let mut cut = Cut {
        len: 0,
        next: after,
        at_bytes: false,
    };
    let mut bytes = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            cut.len <= page@.len(),
            cut.len <= MAX_CATCH_UP_COMMANDS,
            !cut.at_bytes,
            cut.next@ == after@ + cut.len,
            follow(after@ as int, page@.take(cut.len as int)),
            page_fits(page@.take(cut.len as int)),
            bytes == bytes_of(page@.take(cut.len as int)),
        decreases page@.len() - cut.len,
    ))]
    while cut.len < page.len() && cut.len < MAX_CATCH_UP_COMMANDS {
        let pulled = &page[cut.len];
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_bytes_push(page@.take(cut.len as int), page@[cut.len as int]);
            assert(page@.take(cut.len + 1) =~= page@.take(cut.len as int).push(page@[cut.len as int]));
        }
        let Ok(position) = cut.next.checked_next() else {
            return cut;
        };
        if pulled.entry.position != position {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(page@.take(cut.len + 1)[cut.len as int] == page@[cut.len as int]);
            }
            return cut;
        }
        let more = bytes.saturating_add(pulled.bytes);
        if cut.len > 0 && more > MAX_CATCH_UP_BYTES {
            cut.at_bytes = true;
            return cut;
        }
        bytes = more;
        cut.next = position;
        cut.len += 1;
    }
    cut
}

/// What a page that was taken did, for the caller's counters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PageTaken {
    /// A command of it was executed here as something else.
    Diverged(CatchUpDivergence),
    /// So many of its commands were taken.
    Commands(usize),
}

/// What executing a command means for the window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Checked {
    /// It is not the window's first: it was not pulled.
    NotPulled,
    /// Executed here as the donor did.
    Confirmed,
    /// Executed here as something else.
    Diverged(CatchUpDivergence),
}

/// Why the first command of a window can't be installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unfit {
    /// The page was answered at a ballot this replica has left.
    Ballot,
    /// It isn't at this replica's next position: the page is stale.
    Stale,
    /// The donor kept no record of its decision.
    Undecided,
    /// It is executed here already, so before the position the donor
    /// executed it at.
    AlreadyExecuted,
    /// It is committed here under this other admission.
    OtherAdmission(Digest32),
    /// It depends on a command that has not executed here.
    NotExecutable,
}

/// What becomes of the next command of the pages in hand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Judged {
    /// It joins the window.
    Joins,
    /// It ends the window, and is dealt with as the first of the next.
    EndsWindow,
    /// It is the window's first, and stops the page.
    Stops(Unfit),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CatchUp {
    /// Whether a page is in hand.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (self.in_hand().len() > 0)))]
    pub(crate) fn busy(&self) -> bool {
        self.running.len() > 0 || self.queue.len() > 0
    }

    /// The first position in hand, if anything is.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r is Some <==> self.in_hand().len() > 0,
            r is Some ==> r->0 == self.in_hand()[0].entry.position,
    ))]
    pub(crate) fn head(&self) -> Option<ExecutionPosition> {
        if self.running.len() > 0 {
            Some(self.running[0].entry.position)
        } else if self.queue.len() > 0 {
            Some(self.queue[0].entry.position)
        } else {
            None
        }
    }

    /// The pages in hand, installed and not executed or not installed
    /// yet: 0, 1, or 2 for two or more.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r == 0 <==> self.in_hand().len() == 0,
            r <= 1 ==> self.older_page().len() == 0,
            r <= 2,
            r == 2 ==> self.older_page().len() > 0,
    ))]
    pub(crate) fn pages_held(&self) -> usize {
        match (self.head(), self.newest_page) {
            (None, _) => 0,
            (Some(head), Some(newest)) if head < newest => 2,
            _ => 1,
        }
    }

    /// The last position in hand, if anything is: where the next page
    /// follows on.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            r is Some <==> self.in_hand().len() > 0,
            r is Some ==> r->0 == self.in_hand().last().entry.position,
    ))]
    pub(crate) fn tail(&self) -> Option<ExecutionPosition> {
        if self.queue.len() > 0 {
            Some(self.queue[self.queue.len() - 1].entry.position)
        } else if self.running.len() > 0 {
            Some(self.running[self.running.len() - 1].entry.position)
        } else {
            None
        }
    }

    /// Whether `after` is where the last ask asked from.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == (self.asked_after == Some(after))))]
    pub(crate) fn asked_from(&self, after: ExecutionPosition) -> bool {
        match self.asked_after {
            Some(asked) => asked == after,
            None => false,
        }
    }

    /// Where a page that starts after `after` stands, for a replica that
    /// executed through `executed`, or why it is not taken.
    ///
    /// The first page after a boot starts where the comparison goes on, any
    /// other at the frontier or below it, and one that comes while a page
    /// is in hand follows that one and answers the last ask.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            self.inv(),
            self.starts_after(executed),
        ensures
            match r {
                Ok(place) => {
                    &&& self.takes(after, executed, place)
                    &&& !stopped && !campaigning
                },
                Err(PageRefusal::Busy) => self.in_hand().len() > 0
                    && !self.is_ahead(after),
                Err(PageRefusal::Stopped) => stopped,
                Err(PageRefusal::Campaign) => campaigning,
                Err(PageRefusal::After) => self.in_hand().len() == 0
                    && !self.is_next(after, executed) && !self.is_stale(after, executed),
            },
    ))]
    pub(crate) fn place(
        &self,
        after: ExecutionPosition,
        executed: ExecutionPosition,
        stopped: bool,
        campaigning: bool,
    ) -> Result<PagePlace, PageRefusal> {
        let comparing = self.since_boot.from.is_some();
        let answers = self.asked_from(after);
        let follows = match self.tail() {
            Some(tail) => tail == after,
            None => false,
        };
        let ahead = follows && answers && !comparing;
        let stale = !comparing && after < executed;
        let next = match self.since_boot.from {
            Some(from) => after == from,
            None => after == executed,
        };
        if self.busy() && !ahead {
            Err(PageRefusal::Busy)
        } else if stopped {
            Err(PageRefusal::Stopped)
        } else if campaigning {
            Err(PageRefusal::Campaign)
        } else if !next && !stale && !ahead {
            Err(PageRefusal::After)
        } else {
            Ok(PagePlace {
                stale,
                ahead,
                answers,
            })
        }
    }

    /// The answer to the latest ask came from `donor` while a window is
    /// still in hand: a late page of an earlier ask was taken, and asks
    /// nothing. Dropped with no more said, nothing would ask again once
    /// that window ran, and the chain would wait for the pacer. So the next
    /// ask goes out when the window has executed, from the frontier, as one
    /// owed by this page.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures *final(self) == (CatchUp {
            continue_from: match old(self).continue_from {
                Some(owed) => Some(owed),
                None => Some(donor),
            },
            ..*old(self)
        }),
    ))]
    pub(crate) fn owe_an_ask(&mut self, donor: ReplicaId) {
        if self.continue_from.is_none() {
            self.continue_from = Some(donor);
        }
    }

    /// Compare what `page` says of the commands this replica executed since
    /// its boot, up to `executed`, with what it executed (task-d25), and
    /// return the first that differs.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            is_whole(old(self).since_boot),
            follow(_after@ as int, page@),
        ensures
            is_whole(final(self).since_boot),
            *final(self) == (CatchUp { since_boot: final(self).since_boot, ..*old(self) }),
            compares(old(self).since_boot, final(self).since_boot, page@, executed, r),
    ))]
    fn compare_page(
        &mut self,
        _after: ExecutionPosition,
        page: &[PulledEntry],
        executed: ExecutionPosition,
    ) -> Option<CatchUpDivergence> {
        let mut i = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.since_boot.outcomes@
                =~= unspoken(self.since_boot.outcomes@, page@.take(0), executed));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= page@.len(),
                is_whole(self.since_boot),
                follow(_after@ as int, page@),
                *self == (CatchUp { since_boot: self.since_boot, ..*old(self) }),
                compares(old(self).since_boot, self.since_boot, page@.take(i as int), executed, None),
            decreases page@.len() - i,
        ))]
        while i < page.len() && page[i].entry.position <= executed {
            let pulled = &page[i];
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = self.since_boot;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_unspoken_next(page@, i as int, executed, _after@ as int);
            }
            if let Some((command, own)) = self.since_boot.outcomes.remove(&pulled.entry.position) {
                if command != pulled.entry.command
                    || own.revision != pulled.entry.revision
                    || own.result_digest != pulled.entry.result_digest
                {
                    return Some(CatchUpDivergence {
                        command: pulled.entry.command,
                        donor: pulled.donor_execution(),
                        own: Some(own),
                    });
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.since_boot.outcomes@ =~= before.outcomes@.remove(pulled.entry.position));
                lemma_compared_push(
                    old(self).since_boot, before, self.since_boot, page@, i as int, executed,
                    _after@ as int,
                );
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_compared_all(
                old(self).since_boot, self.since_boot, page@, i as int, executed, _after@ as int,
            );
        }
        None
    }

    /// Drop all that is in hand and all that is owed: this replica
    /// executes nothing more.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).inv(),
            old(self).abandons(*final(self)),
    ))]
    fn abandon(&mut self) {
        self.queue.clear();
        self.running.clear();
        self.continue_from = None;
        self.chain_open = false;
        self.since_boot.done();
    }

    /// Take `page`, the whole commands at the front of a page of `offered`
    /// that `donor`, which executed through `through`, answered after
    /// `after`. [`CatchUp::place`] said where it stands.
    ///
    /// What of it this replica executed since its boot is compared, and
    /// what is past its frontier is queued.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            old(self).starts_after(executed),
            old(self).takes(after, executed, place),
            page@.len() <= offered,
        ensures
            final(self).inv(),
            final(self).starts_after(executed),
            match r {
                PageTaken::Diverged(found) => {
                    &&& old(self).abandons(*final(self))
                    &&& differs_in_front(old(self).since_boot, after, page@, executed, found)
                },
                PageTaken::Commands(taken) => {
                    &&& old(self).page_read(*final(self), after, page@, executed, taken as int)
                    &&& taken > 0 ==> old(self).goes_on(
                        *final(self), donor, after, page@, offered, through, executed, place,
                        taken as int,
                    )
                    &&& taken == 0 ==> old(self).same_chain(*final(self))
                },
            },
    ))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn take_page(
        &mut self,
        donor: ReplicaId,
        after: ExecutionPosition,
        through: ExecutionPosition,
        executed: ExecutionPosition,
        place: PagePlace,
        page: Vec<PulledEntry>,
        offered: usize,
    ) -> PageTaken {
        let mut page = page;
        let cut = cut_of(after, &page);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = page@;
        }
        page.truncate(cut.len);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(page@ =~= all.take(cut.len as int));
        }
        if let Some(found) = self.compare_page(after, &page, executed) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(cuts(after, all, cut));
                assert(differs_in_front(old(self).since_boot, after, all, executed, found));
            }
            self.abandon();
            return PageTaken::Diverged(found);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost compared = self.since_boot;
        }
        self.queue_page(after, page, executed);
        self.compared_through(cut);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost read = *self;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(compares(
                old(self).since_boot, compared, all.take(cut.len as int), executed, None,
            ));
            assert(self.in_hand() =~= old(self).in_hand()
                + past(after, all.take(cut.len as int), executed));
            assert(self.starts_after(executed));
            assert(self.inv());
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(old(self).page_read(*self, after, all, executed, cut.len as int));
        }
        if cut.len == 0 {
            return PageTaken::Commands(0);
        }
        // Cut at this replica's own bounds and nowhere else, a page goes on
        // as a full page does, so a donor of a later build with a larger
        // page is followed at full pace rather than at the pacer's.
        let whole = cut.len == offered || cut.len == MAX_CATCH_UP_COMMANDS || cut.at_bytes;
        self.go_on(donor, cut.next, through, executed, place, whole);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(read == (CatchUp {
                continue_from: old(self).continue_from,
                chain_open: old(self).chain_open,
                owed_through: old(self).owed_through,
                ..*self
            }));
            assert(self.in_hand() =~= read.in_hand());
            assert(cuts(after, all, cut));
            assert(old(self).page_read(*self, after, all, executed, cut.len as int));
            assert(read.owes(*self, donor, cut.next, through, executed, place, whole));
            assert(whole == as_offered(after, all, offered, cut.len as int));
            assert(old(self).goes_on(
                *self, donor, after, all, offered, through, executed, place, cut.len as int,
            ));
        }
        PageTaken::Commands(cut.len)
    }

    /// Queue what of `page` is past `executed`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self).starts_after(executed),
            follow(_after@ as int, page@),
            page_fits(page@),
            old(self).in_hand().len() == 0 && _after@ <= executed@ || old(self).is_ahead(_after),
        ensures
            final(self).inv(),
            final(self).starts_after(executed),
            *final(self) == (CatchUp {
                queue: final(self).queue, newest_page: final(self).newest_page, ..*old(self)
            }),
            final(self).queue@ == old(self).queue@ + past(_after, page@, executed),
            final(self).newest_page == newest_of(past(_after, page@, executed), old(self).newest_page),
    ))]
    fn queue_page(
        &mut self,
        _after: ExecutionPosition,
        page: Vec<PulledEntry>,
        executed: ExecutionPosition,
    ) {
        let mut newest = None;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = page@;
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                follow(_after@ as int, all),
                *self == (CatchUp { queue: self.queue, ..*old(self) }),
                self.queue@ == old(self).queue@ + past(_after, all.take(iter.index()), executed),
                newest == newest_of(past(_after, all.take(iter.index()), executed), None),
        ))]
        for pulled in page {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_past_push(_after, all, iter.index(), executed);
            }
            if pulled.entry.position > executed {
                if newest.is_none() {
                    newest = Some(pulled.entry.position);
                }
                self.queue.push_back(pulled);
            }
        }
        if newest.is_some() {
            self.newest_page = newest;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(all.len() as int) =~= all);
            old(self).lemma_page_queued(*self, _after, all, executed);
        }
    }

    /// A page taken through `cut` was compared: go on from there while
    /// something still waits for a donor.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires is_whole(old(self).since_boot),
        ensures
            is_whole(final(self).since_boot),
            *final(self) == (CatchUp { since_boot: final(self).since_boot, ..*old(self) }),
            goes_on_from(old(self).since_boot, final(self).since_boot, cut.len as int, cut.next),
    ))]
    fn compared_through(&mut self, cut: Cut) {
        if self.since_boot.from.is_some() {
            if cut.len > 0 && self.since_boot.waiting() {
                // Something kept is past this page, or something expected
                // has not executed yet: the next ask goes on from where
                // this page stopped.
                self.since_boot.from = Some(cut.next);
            } else {
                // Nothing waits, or the donor cannot show those rows any
                // more, which nothing asked again would change.
                self.since_boot.done();
            }
        }
    }

    /// Say what is owed after a page of `donor`'s taken through `next`, and
    /// `whole` but for this replica's own bounds: the next ask, and whether
    /// the chain is still open.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures old(self).owes(*final(self), donor, next, through, executed, place, whole),
    ))]
    fn go_on(
        &mut self,
        donor: ReplicaId,
        next: ExecutionPosition,
        through: ExecutionPosition,
        executed: ExecutionPosition,
        place: PagePlace,
        whole: bool,
    ) {
        // A page taken whole that stops short of what the donor executed
        // -- it hit the command bound or the byte bound -- is followed by
        // the next ask as soon as it is executed: a replica thousands of
        // commands behind should not wait a timer's period per page.
        let short = whole && next < through;
        // Executions this replica has made past the page are still to be
        // compared: asked for at once, as a full page's rest is.
        let compares = self.since_boot.from.is_some() && next < executed;
        // One ask a page: only the answer to the last ask goes on. A late
        // answer to an earlier one leaves the asking to the page the last
        // ask brings.
        let late = place.stale && !place.answers;
        self.continue_from = if (short || compares) && !late {
            Some(donor)
        } else {
            None
        };
        // The page answering this replica's own chain says whether more
        // is owed: open until a page reaches its donor's frontier (#226
        // review). A late answer to an earlier ask says nothing of it.
        //
        // What it is owed through is the furthest any donor said while
        // the chain was open, not this page's own donor's: a donor that is
        // itself behind answers a chain another donor left open with a
        // page that reaches its own frontier, short of what the first said
        // (#236 review).
        if !late {
            let owed = match self.owed_through {
                Some(said) if self.chain_open && said > through => said,
                _ => through,
            };
            self.chain_open = next < owed || self.continue_from.is_some();
            self.owed_through = Some(owed);
        }
    }

    /// The next command that may join the window, off the queue. A window
    /// is at most one page, whatever is in hand: the table's recovery
    /// reserve is sized for one (`RECOVERY_RESERVE_PARTS`). `bytes` is what
    /// the window holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
            bytes == bytes_of(old(self).running@),
        ensures
            match r {
                Some(pulled) => {
                    &&& final(self).inv_with(pulled)
                    &&& final(self).in_hand_with(pulled) == old(self).in_hand()
                    &&& page_fits(old(self).running@.push(pulled))
                    &&& *final(self) == (CatchUp { queue: final(self).queue, ..*old(self) })
                },
                None => {
                    &&& *final(self) == *old(self)
                    &&& old(self).queue@.len() == 0
                        || !page_fits(old(self).running@.push(old(self).queue@[0]))
                },
            },
    ))]
    pub(crate) fn next_for_window(&mut self, bytes: usize) -> Option<PulledEntry> {
        #[cfg(verus_keep_ghost)]
        proof! {
            if self.queue@.len() > 0 {
                lemma_bytes_push(self.running@, self.queue@[0]);
            }
        }
        if self.queue.len() == 0 || self.running.len() >= MAX_CATCH_UP_COMMANDS {
            return None;
        }
        if self.running.len() > 0 && bytes.saturating_add(self.queue[0].bytes) > MAX_CATCH_UP_BYTES
        {
            return None;
        }
        let pulled = self.queue.pop_front();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.in_hand_with(pulled->0) =~= old(self).in_hand());
        }
        pulled
    }

    /// Whether `command` is in the window.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.runs(*command)))]
    fn in_window(&self, command: &CommandId) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.running@.len(),
                forall|j: int| 0 <= j < i ==> (#[trigger] self.running@[j]).entry.command != *command,
            decreases self.running@.len() - i,
        ))]
        while i < self.running.len() {
            if self.running[i].entry.command == *command {
                return true;
            }
            i += 1;
        }
        false
    }

    /// Whether every one of `deps` executed here or is in the window.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires table.inv(),
        ensures r == self.covers(table@, deps@),
    ))]
    fn all_executable(&self, table: &CommandTable, deps: &[CommandId]) -> bool {
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq().unref() == deps@,
                table.inv(),
                self.covers(table@, deps@.take(iter.index())),
        ))]
        for dep in deps {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(deps@[iter.index()] == *dep);
                assert(deps@.contains(*dep));
                lemma_take_one(deps@, iter.index());
            }
            if table.phase_of(dep) != Some(Phase::Executed) && !self.in_window(dep) {
                return false;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(deps@.take(deps@.len() as int) =~= deps@);
        }
        true
    }

    /// Whether `pulled` joins the window, at a replica that executed
    /// through `executed` and takes pages answered at `at`. `digest` is the
    /// admission it was decided under.
    ///
    /// Each command of a window is at the next position, is executed under
    /// dependencies executed here already or earlier in the window, and
    /// after the window's first names the command before it among them. That
    /// last is what makes a window a restart executes through the ordinary
    /// learner run in the donor's positions. What would stop a page ends
    /// the window instead, unless it is the window's first.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            table.inv(),
        ensures
            r is Joins <==> self.joins(at, executed, table@, *pulled, digest),
            r is EndsWindow ==> self.running@.len() > 0,
            r matches Judged::Stops(unfit) ==> self.running@.len() == 0
                && is_unfit(at, executed, table@, *pulled, digest, unfit),
    ))]
    pub(crate) fn judge(
        &self,
        at: Option<Ballot>,
        executed: ExecutionPosition,
        table: &CommandTable,
        pulled: &PulledEntry,
        digest: Digest32,
    ) -> Judged {
        match self.unfit(at, executed, table, pulled, digest) {
            None => Judged::Joins,
            Some(_) if self.running.len() > 0 => Judged::EndsWindow,
            Some(unfit) => Judged::Stops(unfit),
        }
    }

    /// Why `pulled` can't join the window.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            table.inv(),
        ensures
            r is None <==> self.joins(at, executed, table@, *pulled, digest),
            r is Some && self.running@.len() == 0
                ==> is_unfit(at, executed, table@, *pulled, digest, r->0),
    ))]
    fn unfit(
        &self,
        at: Option<Ballot>,
        executed: ExecutionPosition,
        table: &CommandTable,
        pulled: &PulledEntry,
        digest: Digest32,
    ) -> Option<Unfit> {
        let here = match at {
            Some(at) => at == pulled.ballot,
            None => false,
        };
        if !here {
            return Some(Unfit::Ballot);
        }
        let command = pulled.entry.command;
        let last = self.running.len();
        let before = if last > 0 {
            self.running[last - 1].entry.position
        } else {
            executed
        };
        let next = match before.checked_next() {
            Ok(next) => next == pulled.entry.position,
            Err(_) => false,
        };
        if !next {
            return Some(Unfit::Stale);
        }
        let Some(decided) = &pulled.entry.decided else {
            return Some(Unfit::Undecided);
        };
        let phase = table.phase_of(&command);
        if phase == Some(Phase::Executed) {
            return Some(Unfit::AlreadyExecuted);
        }
        // A command committed here already keeps the dependencies it was
        // committed with: a decision is not taken twice.
        let mut deps = &decided.deps;
        if phase == Some(Phase::Commit) {
            if let Some(record) = table.record(&command) {
                match record.payload {
                    Some(held) if held != digest => return Some(Unfit::OtherAdmission(held)),
                    _ => deps = &record.deps,
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(deps@ == runs_under(table@, *pulled));
            if last == 0 && !self.covers(table@, deps@) {
                let ghost d = choose|d: CommandId| #[trigger] deps@.contains(d)
                    && !table@.executed(d) && !self.runs(d);
                assert(runs_under(table@, *pulled).contains(d));
            }
        }
        if !self.all_executable(table, deps)
            || last > 0 && !names_command(deps, &self.running[last - 1].entry.command)
        {
            return Some(Unfit::NotExecutable);
        }
        None
    }

    /// `pulled`, off the queue, joins the window that `batch` makes durable.
    /// One batch writes a whole window, so every command of it joins under the
    /// same one, before it is durable. Only [`CatchUp::write_again`] changes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).running@.len() > 0 ==> old(self).batch == Some(batch) && !old(self).durable,
            old(self).inv_with(pulled),
            page_fits(old(self).running@.push(pulled)),
        ensures
            final(self).inv(),
            final(self).in_hand() == old(self).in_hand_with(pulled),
            *final(self) == (CatchUp {
                running: final(self).running, batch: Some(batch), durable: false, ..*old(self)
            }),
            final(self).running@ == old(self).running@.push(pulled),
    ))]
    pub(crate) fn join(&mut self, pulled: PulledEntry, batch: BarrierId) {
        self.running.push_back(pulled);
        self.batch = Some(batch);
        self.durable = false;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.in_hand() =~= old(self).in_hand_with(pulled));
        }
    }

    /// `pulled`, which ends the window, goes back on the queue.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv_with(pulled),
            page_fits(old(self).running@),
        ensures
            final(self).inv(),
            final(self).in_hand() == old(self).in_hand_with(pulled),
            *final(self) == (CatchUp { queue: final(self).queue, ..*old(self) }),
    ))]
    pub(crate) fn give_back(&mut self, pulled: PulledEntry) {
        self.queue.push_front(pulled);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.in_hand() =~= old(self).in_hand_with(pulled));
        }
    }

    /// The first command of a window can't be installed: what is in hand
    /// is dropped, and nothing asks again but the caller.
    ///
    /// The next ask starts no later than this replica's frontier. Left at
    /// the page's end, every ask after it started past the frontier, every
    /// page answered was stopped as stale, and the positions between were
    /// never asked for again (#213 review).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            is_whole(old(self).since_boot),
            old(self).running@.len() == 0,
        ensures
            final(self).inv(),
            old(self).stops(*final(self), executed),
    ))]
    pub(crate) fn stop_page(&mut self, executed: ExecutionPosition) {
        self.queue.clear();
        self.continue_from = None;
        match self.since_boot.from {
            Some(from) if from > executed => self.since_boot.from = Some(executed),
            _ => {}
        }
    }

    /// This replica executed `command` as `own`: compare it with the
    /// donor's execution if it is the window's first, which leaves the
    /// window, and keep it for a donor to confirm if it was committed here
    /// at boot.
    ///
    /// Compared here, a commit restored at boot and executed in a pulled
    /// window waits for nothing more. Left expected, it kept every later
    /// ask starting where the last page stopped rather than at this
    /// replica's frontier, and a donor with nothing past that page answers
    /// nothing that would end it (#213 review).
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            old(self).checks(*final(self), command, own, r),
    ))]
    pub(crate) fn check(&mut self, command: CommandId, own: OwnExecution) -> Checked {
        if self.running.len() == 0 || self.running[0].entry.command != command {
            self.since_boot.note(command, own);
            return Checked::NotPulled;
        }
        let Some(pulled) = self.running.pop_front() else {
            return Checked::NotPulled;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            old(self).lemma_first_leaves(*self);
        }
        if own.position != pulled.entry.position
            || own.revision != pulled.entry.revision
            || own.result_digest != pulled.entry.result_digest
        {
            self.abandon();
            return Checked::Diverged(CatchUpDivergence {
                command,
                donor: pulled.donor_execution(),
                own: Some(own),
            });
        }
        if self.since_boot.expected.remove(&command) && !self.since_boot.waiting() {
            self.since_boot.done();
        }
        Checked::Confirmed
    }

    /// A donor executed `command`, the window's first to be, and this
    /// replica executed it before the position the donor names.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures
            final(self).inv(),
            old(self).abandons(*final(self)),
            r == (CatchUpDivergence {
                command: pulled.entry.command,
                donor: executed_as(*pulled),
                own: None,
            }),
    ))]
    pub(crate) fn executed_before(&mut self, pulled: &PulledEntry) -> CatchUpDivergence {
        self.abandon();
        CatchUpDivergence {
            command: pulled.entry.command,
            donor: pulled.donor_execution(),
            own: None,
        }
    }

    /// The rows of every command in the window are written again, in `batch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).inv(),
        ensures
            final(self).inv(),
            *final(self) == (CatchUp { batch: Some(batch), durable: false, ..*old(self) }),
    ))]
    pub(crate) fn write_again(&mut self, batch: BarrierId) {
        self.batch = Some(batch);
        self.durable = false;
    }

    /// Whether `barrier` is the batch of a window in hand.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        ensures r == (self.running@.len() > 0 && self.batch == Some(barrier)),
    ))]
    pub(crate) fn waits_on(&self, barrier: BarrierId) -> bool {
        match self.batch {
            Some(batch) => self.running.len() > 0 && batch == barrier,
            None => false,
        }
    }

    /// The batch in flight that writes the rows of the window.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.window()))]
    pub(crate) const fn writing(&self) -> Option<BarrierId> {
        if self.durable { None } else { self.batch }
    }

    /// Whether `command` is in the window.
    #[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == self.runs(*command)))]
    pub(crate) fn is_running(&self, command: &CommandId) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.running@.len(),
                forall|j: int| 0 <= j < i
                    ==> (#[trigger] self.running@[j]).entry.command != *command,
            decreases self.running@.len() - i,
        ))]
        while i < self.running.len() {
            if self.running[i].entry.command == *command {
                return true;
            }
            i += 1;
        }
        false
    }

    /// The batch of `barrier` is durable. If it is the window's, every
    /// command of the window is decided here now, and its payload is on
    /// disk, to be served. A nothing has none (task-d121).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            btree_set_inv(old(served)),
        ensures
            final(self).inv(),
            btree_set_inv(final(served)),
            *final(self) == (CatchUp {
                durable: old(self).durable
                    || old(self).running@.len() > 0 && old(self).batch == Some(barrier),
                ..*old(self)
            }),
            forall|c: CommandId| #[trigger] final(served)@.contains(c) <==> old(served)@.contains(c)
                || old(self).batch == Some(barrier) && old(self).runs_with_payload(c),
    ))]
    pub(crate) fn batch_durable(&mut self, barrier: BarrierId, served: &mut BTreeSet<CommandId>) {
        if !self.waits_on(barrier) {
            return;
        }
        self.durable = true;
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.running@.len(),
                btree_set_inv(served),
                self.running == old(self).running,
                forall|c: CommandId| #[trigger] served@.contains(c) <==> old(served)@.contains(c)
                    || exists|j: int| 0 <= j < i && #[trigger] has_payload(self.running@[j], c),
            decreases self.running@.len() - i,
        ))]
        while i < self.running.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = served@;
            }
            let pulled = &self.running[i];
            if pulled.entry.payload.is_some() {
                served.insert(pulled.entry.command);
            }
            i += 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                let ghost here = self.running@[i - 1];
                assert forall|c: CommandId| #[trigger] served@.contains(c) <==>
                    old(served)@.contains(c)
                    || exists|j: int| 0 <= j < i && #[trigger] has_payload(self.running@[j], c) by {
                    assert(served@.contains(c) <==> before.contains(c) || has_payload(here, c));
                }
            }
        }
    }

    /// The ask a page left owed, if it goes now, and where from if that is
    /// ahead: from this replica's frontier once nothing is in hand, or from
    /// the end of what it holds once that is one page. So while one page
    /// executes the next is on its way, and a page costs its execution
    /// rather than its execution and a round trip. What is in hand is at
    /// most two pages, the one it holds when it asks and the one it asks
    /// for; and one ask is out: the continuation is one slot, taken once.
    ///
    /// Pages, not commands (task-d25 review): asked ahead while at most a
    /// page's worth of commands was held, a donor whose byte bound cut its
    /// pages to one large command each was asked for the next on every
    /// arrival, 126 pages in hand with nothing executed.
    ///
    /// Nothing is asked ahead after a boot while executions wait to be
    /// compared: those asks go on from where the last page stopped.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            *final(self) == (CatchUp { continue_from: final(self).continue_from, ..*old(self) }),
            match r {
                Some((donor, ahead)) => {
                    &&& old(self).continue_from == Some(donor)
                    &&& final(self).continue_from is None
                    &&& ahead is None <==> old(self).in_hand().len() == 0
                    &&& ahead is Some ==> old(self).may_ask_from(ahead->0)
                        && old(self).since_boot.from is None
                },
                None => {
                    &&& *final(self) == *old(self)
                    &&& old(self).continue_from is None || old(self).in_hand().len() > 0
                        && (old(self).since_boot.from is Some || old(self).older_page().len() > 0)
                },
            },
    ))]
    pub(crate) fn next_ask(&mut self) -> Option<(ReplicaId, Option<ExecutionPosition>)> {
        let ahead = self.tail();
        if ahead.is_some() && (self.since_boot.from.is_some() || self.pages_held() > 1) {
            return None;
        }
        match self.continue_from.take() {
            Some(donor) => Some((donor, ahead)),
            None => None,
        }
    }

    /// An ask from `after` goes out.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).inv(),
            old(self).may_ask_from(after),
        ensures
            final(self).inv(),
            *final(self) == (CatchUp { asked_after: Some(after), ..*old(self) }),
    ))]
    pub(crate) fn asks(&mut self, after: ExecutionPosition) {
        self.asked_after = Some(after);
    }
}

/// Whether `command` is one of `deps`.
#[cfg_attr(verus_keep_ghost, verus_spec(r => ensures r == deps@.contains(*command)))]
fn names_command(deps: &[CommandId], command: &CommandId) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq().unref() == deps@,
            forall|j: int| 0 <= j < iter.index() ==> #[trigger] deps@[j] != *command,
    ))]
    for dep in deps {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(deps@[iter.index()] == *dep);
        }
        if *dep == *command {
            return true;
        }
    }
    false
}

/// Install a command that joined a window ([`CatchUp::judge`]) as `decided`
/// says it, under `digest`: committed here, whatever this replica had
/// recorded below COMMIT -- an acceptance of its own, a placeholder -- so
/// nothing is ever reported as committed with other dependencies than the
/// decided ones. It is let into a full table: it is decided, and its turn
/// has come. One committed here already is left as it is. `keys` is what a
/// command new here conflicts on.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(table).inv(),
        old(table)@.has_room(),
        !old(table)@.executed(command),
        old(table)@.committed(command)
            ==> old(table)@.records[command].payload == Some(digest),
        old(table)@.all_reached(decided.deps@, Phase::Commit) || old(table)@.committed(command),
        distinct(keys@),
    ensures
        final(table).inv(),
        installs(old(table)@, final(table)@, command, digest, *decided, keys@),
))]
pub(crate) fn install_decided(
    table: &mut CommandTable,
    command: CommandId,
    digest: Digest32,
    decided: &CommandRecord,
    keys: Vec<Vec<u8>>,
) {
    match table.phase_of(&command) {
        Some(Phase::Commit) => return,
        None => {
            let _made = table.initialize_installed(command, digest, keys);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_initialized_binds(old(table)@, table@, command, digest, keys@, _made);
            }
        }
        Some(_) => {
            let _done = table.rebind(&command, digest);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_rebound_binds(old(table)@, table@, command, digest, keys@);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost bound = table@;
    }
    let deps = copied_deps(&decided.deps);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost named = deps@;
    }
    let _taken = table.adopt(command, deps, Some(&decided.paths), decided.path);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost adopted = table@;
    }
    let _committed = table.commit(command);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_installs(
            old(table)@, bound, adopted, table@, command, digest, *decided, keys@, named, _taken, _committed,
        );
    }
}

/// What a replica executed after the frontier it booted at that a donor
/// has not confirmed yet (task-d25).
///
/// A window's batch makes every command of it a durable commit, and a
/// replica that crashes in the middle of the window executes the rest
/// after its restart through the ordinary learner, with the page and the
/// donor's word gone. So the commits restored at boot and not executed
/// are expected: each one's execution is kept, by position, and the
/// first ask after a boot starts at the frontier read at boot rather than
/// at the current one. Each command of a page at a kept position is
/// compared with what this replica executed there, and asks go on from
/// where the last page stopped until nothing expected or kept is left.
/// Bounded by the restored commits, which the table bounds: an execution
/// of anything else was never pulled, and the protocol decided it.
#[derive(Clone, Debug, Default)]
pub(crate) struct SinceBoot {
    /// Where the next ask starts while something waits for a donor: the
    /// boot frontier, then the last position a page covered. `None` once
    /// nothing does.
    pub(crate) from: Option<ExecutionPosition>,
    /// Commits restored at boot and not executed yet.
    pub(crate) expected: BTreeSet<CommandId>,
    /// Executions of those, by position, not yet compared.
    pub(crate) outcomes: BTreeMap<ExecutionPosition, (CommandId, OwnExecution)>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SinceBoot {
    /// Compare the executions of `expected` after `frontier`, the one
    /// read at boot.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires btree_set_inv(&expected),
        ensures
            is_whole(r),
            r.expected@ == expected@,
            r.outcomes@ == Map::<ExecutionPosition, (CommandId, OwnExecution)>::empty(),
            r.from == (if expected@.is_empty() { None } else { Some(frontier) }),
    ))]
    pub(crate) fn at(frontier: ExecutionPosition, expected: BTreeSet<CommandId>) -> Self {
        SinceBoot {
            from: if expected.is_empty() {
                None
            } else {
                Some(frontier)
            },
            expected,
            outcomes: BTreeMap::new(),
        }
    }

    /// Keep this execution if it is one of the restored commits.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires is_whole(*old(self)),
        ensures
            is_whole(*final(self)),
            final(self).from == old(self).from,
            if old(self).from is Some && old(self).expected@.contains(command) {
                &&& final(self).expected@ == old(self).expected@.remove(command)
                &&& final(self).outcomes@ == old(self).outcomes@.insert(own.position, (command, own))
            } else {
                &&& final(self).expected@ =~= old(self).expected@
                &&& final(self).outcomes@ == old(self).outcomes@
            },
    ))]
    pub(crate) fn note(&mut self, command: CommandId, own: OwnExecution) {
        if self.from.is_some() && self.expected.remove(&command) {
            self.outcomes.insert(own.position, (command, own));
        }
    }

    /// Whether anything still waits for a donor.
    #[cfg_attr(verus_keep_ghost, verus_spec(r =>
        requires is_whole(*self),
        ensures r == (!self.expected@.is_empty() || !self.outcomes@.is_empty()),
    ))]
    pub(crate) fn waiting(&self) -> bool {
        !self.expected.is_empty() || !self.outcomes.is_empty()
    }

    /// Nothing more to compare.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            is_whole(*final(self)),
            final(self).from is None,
            final(self).expected@ == Set::<CommandId>::empty(),
            final(self).outcomes@ == Map::<ExecutionPosition, (CommandId, OwnExecution)>::empty(),
    ))]
    pub(crate) fn done(&mut self) {
        self.from = None;
        self.expected = BTreeSet::new();
        self.outcomes = BTreeMap::new();
    }
}
